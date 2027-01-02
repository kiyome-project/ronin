//! The scheduler processor: runs an evaluation end to end (spec 05 §3,
//! STS-4; scheduler plan Q35, Q38, Q40).
//!
//! [`SchedulerProcessor`] is the worker pool's [`Processor`]. It reads the
//! delivered evaluation from the state (the broker's copy may be stale);
//! for one that is `pending`, or `blocked` and released, it:
//!
//! 1. runs the scheduler ([`process`]) on the snapshot, with the job, the
//!    job's latest deployment and the documented default scheduler
//!    configuration (`nomad_defaults`, plan Q49) plus the job's node pool
//!    (the configuration is not in the state yet);
//! 2. when placements failed, writes the run's blocked evaluation on its
//!    own ([`blocked_eval`]); its ID is fixed for the run, so a rerun
//!    rewrites it (jobs HTTP API plan Q117);
//! 3. turns the plan into allocations ([`materialize`]) and, when there is
//!    something to write, submits it to a [`PlanSink`] (the leader's plan
//!    queue) and waits for the commit, which carries the evaluation;
//! 4. when the applier rejected part of the plan, waits until its state
//!    reaches the result's `refresh_index` (at most [`REFRESH_WAIT`]) and
//!    starts over, at most [`MAX_PLANS`] plans in all ([`MAX_PLANS_BATCH`]
//!    for a batch job); then it fails, and another evaluation tries again
//!    later ([`refused_eval`]);
//! 5. writes the evaluation's completion ([`eval_writes`]), naming the
//!    blocked evaluation and the job's deployment after the plan
//!    (`completion_deployment`). A run that placed everything cancels the
//!    job's blocked evaluations in the completion's write, an earlier
//!    attempt's included ([`stale_blocked`]). Follow-up evaluations go with the
//!    plan whose allocations point to them, and so do the evaluations of
//!    the jobs it preempts.
//!
//! Plans and evaluation writes carry the delivery's token: the leader takes
//! them only from the evaluation's current delivery.
//!
//! A job type no scheduler runs fails the evaluation, with the type in its
//! status description, and so does one that takes more than
//! [`ronin_scheduler::select::MAX_STEPS`] over all its runs; neither is tried
//! again. An evaluation that ended, or is gone, is left
//! alone.

use std::fmt::Debug;
use std::sync::Arc;
use std::time::Duration;

use kiyome_core::{Clock, IdGen, Rng};
use ronin_scheduler::alloc::unix_nanos;
use ronin_scheduler::constraint::Matcher;
use ronin_scheduler::generic::{EvalInput, Unsupported, process};
use ronin_scheduler::plan::{EvalStatus, FollowUp, Outcome, Plan};
use ronin_scheduler::random::Random;
use ronin_scheduler::reconcile::Later;
use ronin_scheduler::select::{SchedulerParams, nomad_defaults};
use ronin_state::{Snapshot, State, StateReader, Table, WatchSet};
use ronin_structs::{Evaluation, Job};

use crate::applier::PlanResult;
use crate::eval_writes::{
    EvalWrites, TRIGGER_ROLLING_UPDATE, blocked_eval, eval_writes, followup_evals, followup_ids,
    preemption_evals, refused_eval, stale_blocked,
};
use crate::leader::{EVAL_BLOCKED, EVAL_PENDING};
use crate::plan_request::{PlanRequest, materialize};
use crate::runtime::blocking;
use crate::view::StateView;
use crate::worker::BoxFuture;
use crate::{Delivery, LeaderHandle, ProcessError, Processor};

/// Plans submitted for one evaluation before it fails (recorded for a service job;
/// that system jobs have as many is ronin's own).
pub const MAX_PLANS: usize = 5;
/// The same for a batch job (recorded).
pub const MAX_PLANS_BATCH: usize = 2;
/// How long a worker waits for its state to reach a refresh index.
pub const REFRESH_WAIT: Duration = Duration::from_secs(5);

const DEFAULT_POOL: &str = "default";
/// Evaluation statuses a worker runs: new ones, and blocked ones released
/// by a capacity change.
const RUNNABLE: [&str; 2] = [EVAL_PENDING, EVAL_BLOCKED];

/// Plans submitted for one evaluation of a job of this type before it fails.
fn most_plans(job_type: &str) -> usize {
    if job_type == "batch" {
        MAX_PLANS_BATCH
    } else {
        MAX_PLANS
    }
}

/// Where a worker sends plans and evaluation writes: the leader.
pub trait PlanSink: Send + Sync + Debug + 'static {
    /// Submits `plan`; returns the applier's result and its commit index.
    fn submit(&self, plan: PlanRequest) -> BoxFuture<'_, Result<(PlanResult, u64), ProcessError>>;

    /// Writes `writes` for the delivery `token`; returns their commit
    /// index.
    fn write_evals<'a>(
        &'a self,
        token: &'a str,
        writes: EvalWrites,
    ) -> BoxFuture<'a, Result<u64, ProcessError>>;
}

impl PlanSink for LeaderHandle {
    fn submit(&self, plan: PlanRequest) -> BoxFuture<'_, Result<(PlanResult, u64), ProcessError>> {
        Box::pin(async move {
            self.submit_plan(plan)
                .await
                .map_err(|e| ProcessError(e.to_string()))
        })
    }

    fn write_evals<'a>(
        &'a self,
        token: &'a str,
        writes: EvalWrites,
    ) -> BoxFuture<'a, Result<u64, ProcessError>> {
        Box::pin(async move {
            LeaderHandle::write_evals(self, token, writes)
                .await
                .map_err(|e| ProcessError(e.to_string()))
        })
    }
}

/// The scheduler's randomness from the agent's.
struct AgentRandom<'a>(&'a dyn Rng);

impl Random for AgentRandom<'_> {
    fn next_u64(&self) -> u64 {
        self.0.next_u64()
    }
}

/// Runs evaluations for the worker pool. See the module docs.
#[derive(Debug, Clone)]
pub struct SchedulerProcessor {
    sink: Arc<dyn PlanSink>,
    reader: StateReader,
    ids: Arc<dyn IdGen>,
    clock: Arc<dyn Clock>,
    rng: Arc<dyn Rng>,
    region: String,
}

impl SchedulerProcessor {
    /// A processor for the servers of `region`, submitting to `sink` and
    /// reading fresh state from `reader`.
    #[must_use]
    pub fn new(
        sink: Arc<dyn PlanSink>,
        reader: StateReader,
        ids: Arc<dyn IdGen>,
        clock: Arc<dyn Clock>,
        rng: Arc<dyn Rng>,
        region: String,
    ) -> Self {
        Self {
            sink,
            reader,
            ids,
            clock,
            rng,
            region,
        }
    }

    async fn run(&self, delivery: &Delivery, mut snapshot: Snapshot) -> Result<(), ProcessError> {
        let token = delivery.token.as_str();
        // The run's one blocked evaluation: a rerun rewrites it (Q117).
        let mut blocked: Option<Evaluation> = None;
        // The first follow-up that a plan committed: a rerun makes none again.
        let mut next: Option<String> = None;
        // All runs share the steps that the evaluation may take.
        let mut matcher = Matcher::default();
        let mut refused = 0;
        loop {
            // The state's copy decides, not the broker's: the evaluation may
            // have ended while it waited.
            let Some(eval) = snapshot.eval(&delivery.eval.id).cloned() else {
                return Ok(());
            };
            if !RUNNABLE.contains(&eval.status.as_str()) {
                return Ok(());
            }
            let now = nanos(self.clock.now());
            // A job's constraints can take long (`http-api.md`, slow filters).
            let planned = blocking(|| self.plan(&eval, &snapshot, now, &mut matcher));
            let (job, plan, outcome) = match planned {
                Ok(planned) => planned,
                Err(why) => return self.fail(&eval, token, why.to_string(), now).await,
            };
            // First the blocked evaluation, on its own (Q117).
            let id = match &blocked {
                Some(b) => b.id.clone(),
                None if outcome.blocked.is_some() => self.ids.generate().to_string(),
                None => String::new(),
            };
            if let Some(b) = blocked_eval(&eval, &outcome, &id, snapshot.index(), now) {
                self.sink
                    .write_evals(
                        token,
                        EvalWrites {
                            update: None,
                            create: vec![b.clone()],
                        },
                    )
                    .await?;
                blocked = Some(b);
            }
            let followups = followup_ids(&outcome, &*self.ids);
            let mut request = materialize(
                &snapshot,
                &eval,
                job.as_ref(),
                &plan,
                &followups,
                &*self.ids,
                now,
            );
            token.clone_into(&mut request.eval_token);
            request.evals = followup_evals(&eval, &outcome, &followups, now);
            request
                .evals
                .extend(preemption_evals(&plan, &snapshot, &*self.ids, now));
            // The deployment the completion names (Q117): the one the plan
            // creates, else the job's latest.
            let deployment_id = completion_deployment(&snapshot, job.as_deref(), &request);
            // Then the plan, which commits the evaluation with it.
            if !request.is_empty() {
                let (result, _) = self.sink.submit(request).await?;
                let mut made = result.committed.evals.iter();
                let made = made.find(|e| e.previous_eval == eval.id);
                next = next.or_else(|| made.map(|e| e.id.clone()));
                if let Some(refresh) = result.refresh_index {
                    refused += 1;
                    let most = most_plans(&eval.r#type);
                    if refused == most {
                        let job = job.as_deref();
                        let deployment = completion_deployment(&snapshot, job, &result.committed);
                        let (index, next) = (snapshot.index(), next.as_deref());
                        let update =
                            eval_writes(&eval, &outcome, index, None, next, &deployment, now);
                        return self.give_up(token, update, most).await;
                    }
                    snapshot = self.fresh(refresh).await;
                    continue;
                }
            }
            // Last the completion. When it placed everything, the job's
            // blocked evaluations (an earlier attempt's included) are
            // canceled in its write (Q117).
            let needed = outcome.blocked.is_some();
            let update = eval_writes(
                &eval,
                &outcome,
                snapshot.index(),
                blocked.as_ref().filter(|_| needed).map(|b| b.id.as_str()),
                next.as_deref(),
                &deployment_id,
                now,
            );
            let create = if needed {
                Vec::new()
            } else {
                stale_blocked(&snapshot, &eval, blocked.as_ref(), now)
            };
            self.sink
                .write_evals(
                    token,
                    EvalWrites {
                        update: Some(update),
                        create,
                    },
                )
                .await?;
            return Ok(());
        }
    }

    /// Runs the scheduler for `eval` on `state`.
    fn plan(
        &self,
        eval: &Evaluation,
        state: &State,
        now: i64,
        matcher: &mut Matcher,
    ) -> Result<(Option<Arc<Job>>, Plan, Outcome), Unsupported> {
        let job = state.job(&eval.namespace, &eval.job_id).cloned();
        let (plan, mut outcome) = run_scheduler(
            state,
            &self.region,
            eval,
            job.as_deref(),
            now,
            &*self.rng,
            matcher,
        )?;
        // One that waits is enough: with two the update would be twice as fast.
        let wanted =
            |f: &FollowUp| f.reason != Later::RollingUpdate || !rolls_on(state, eval, f.at);
        outcome.followups.retain(wanted);
        Ok((job, plan, outcome))
    }

    /// Fails `eval` for good, with `why` as its status description.
    async fn fail(
        &self,
        eval: &Evaluation,
        token: &str,
        why: String,
        now: i64,
    ) -> Result<(), ProcessError> {
        let mut update = eval.clone();
        EvalStatus::Failed.as_str().clone_into(&mut update.status);
        update.status_description = why;
        update.modify_time = now;
        self.sink
            .write_evals(
                token,
                EvalWrites {
                    update: Some(update),
                    create: Vec::new(),
                },
            )
            .await
            .map(drop)
    }

    /// Fails the evaluation with its completion `update` after `plans` refused ones.
    /// Another one that tries again later is written before, on its own (as the
    /// blocked evaluation of a run, Q117).
    async fn give_up(
        &self,
        token: &str,
        mut update: Evaluation,
        plans: usize,
    ) -> Result<(), ProcessError> {
        let id = self.ids.generate().to_string();
        let again = refused_eval(&update, &id, update.snapshot_index, update.modify_time);
        let again = EvalWrites {
            update: None,
            create: vec![again],
        };
        self.sink.write_evals(token, again).await?;
        update.blocked_eval = id;
        let (why, now) = (
            format!("maximum attempts reached ({plans})"),
            update.modify_time,
        );
        self.fail(&update, token, why, now).await
    }

    /// The state at `index` or later, or the latest after [`REFRESH_WAIT`].
    async fn fresh(&self, index: u64) -> Snapshot {
        let mut set = WatchSet::new();
        for t in [
            Table::Nodes,
            Table::Jobs,
            Table::Evals,
            Table::Allocs,
            Table::Deployment,
        ] {
            set.table(t);
        }
        let mut timeout = self.clock.sleep(REFRESH_WAIT);
        loop {
            let s = self.reader.snapshot();
            if s.index() >= index {
                return s;
            }
            tokio::select! {
                () = self.reader.watch(&set, s.index()) => {}
                () = &mut timeout => return self.reader.snapshot(),
            }
        }
    }
}

impl Processor for SchedulerProcessor {
    fn process(
        &self,
        delivery: Delivery,
        snapshot: Snapshot,
    ) -> BoxFuture<'static, Result<(), ProcessError>> {
        let this = self.clone();
        Box::pin(async move { this.run(&delivery, snapshot).await })
    }
}

/// Runs the scheduler for `eval` of `job` on `state` at `now`: with the
/// job's latest deployment, the stored scheduler configuration (Nomad's
/// defaults before one is written; jobs HTTP API Q96) and the
/// job's node pool (scheduler plan Q40).
pub(crate) fn run_scheduler(
    state: &State,
    region: &str,
    eval: &Evaluation,
    job: Option<&Job>,
    now: i64,
    rng: &dyn Rng,
    matcher: &mut Matcher,
) -> Result<(Plan, Outcome), Unsupported> {
    let deployment = state
        .deployments_by_job(&eval.namespace, &eval.job_id)
        .max_by_key(|d| d.create_index);
    let pool = job.and_then(|j| {
        let name = if j.node_pool.is_empty() {
            DEFAULT_POOL
        } else {
            j.node_pool.as_str()
        };
        state.node_pool(name)
    });
    let input = EvalInput {
        eval,
        job,
        deployment: deployment.map(AsRef::as_ref),
        // The stored configuration, or Nomad's defaults before one is
        // written (plan Q96).
        params: SchedulerParams::of(
            &state
                .scheduler_config()
                .map_or_else(nomad_defaults, |c| c.as_ref().clone()),
            pool.map(AsRef::as_ref),
        ),
        now,
    };
    process(
        &StateView::new(state, region),
        &input,
        &AgentRandom(rng),
        matcher,
    )
}

/// Whether another evaluation than `eval` waits for the next batch of its job's update,
/// and no longer than to `at` (Unix nanoseconds): the `stagger` may be shorter by now.
fn rolls_on(state: &State, eval: &Evaluation, at: i64) -> bool {
    let mut evals = state.evals_by_job(&eval.namespace, &eval.job_id);
    evals.any(|e| {
        e.status == EVAL_PENDING
            && e.triggered_by == TRIGGER_ROLLING_UPDATE
            && e.id != eval.id
            && unix_nanos(&e.wait_until) <= at
    })
}

/// The deployment a completion names (jobs HTTP API plan Q117, recorded at
/// `events.json` indexes 5, 10, 23 and 30): the one `request` creates,
/// else the job's latest in `state` by `CreateIndex`, of any version,
/// terminal or not. None for a purged job (index 32; provisional: its
/// deployment counts as gone) or a job without one (15, 19).
fn completion_deployment(state: &State, job: Option<&Job>, request: &PlanRequest) -> String {
    let Some(job) = job else {
        return String::new();
    };
    request
        .deployment
        .as_ref()
        .map(|d| d.id.clone())
        .or_else(|| {
            state
                .deployments_by_job(&job.namespace, &job.id)
                .max_by_key(|d| d.create_index)
                .map(|d| d.id.clone())
        })
        .unwrap_or_default()
}

/// `t` in Unix nanoseconds.
fn nanos(t: jiff::Timestamp) -> i64 {
    i64::try_from(t.as_nanosecond()).unwrap_or(i64::MAX)
}
