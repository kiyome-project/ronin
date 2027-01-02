//! What a scheduler run writes back about its evaluation (scheduler plan
//! Q34, Q35).
//!
//! The evaluation is updated with its status, `FailedTGAllocs` (null when
//! none failed) and `QueuedAllocations`. Failed placements create a blocked
//! evaluation, as in the evaluations API sample: status `blocked`,
//! triggered by `queued-allocs`, "created to place remaining allocations",
//! with `PreviousEval` pointing back and the original's `BlockedEval`
//! pointing forward, carrying the class eligibility; both carry the
//! snapshot index the run planned on, so the blocked evaluation is
//! released only by changes after it. A run writes the blocked evaluation
//! on its own ([`blocked_eval`]) before its plan, and the completion
//! ([`eval_writes`]) last (jobs HTTP API plan Q117, recorded). Each follow-up time creates a
//! `pending` evaluation with `WaitUntil` and `PreviousEval`; these are
//! committed with the plan whose allocations point to them
//! ([`followup_evals`]), so a lost evaluation write cannot orphan them. The
//! completion names the first of them as `NextEval` (recorded, `allocs.json`).
//!
//! Each job whose allocations a plan preempts gets one `pending`
//! evaluation, committed with the plan ([`preemption_evals`]).
//!
//! What a follow-up says of why it waits is as recorded
//! (`docs/protocol/scheduler.md`), but for the provisional `rolling-update` of
//! system jobs (plan Q34).

use std::collections::HashSet;

use indexmap::IndexMap;
use kiyome_core::IdGen;
use ronin_scheduler::plan::{Outcome, Plan};
use ronin_scheduler::reconcile::Later;
pub use ronin_scheduler::reconcile::TRIGGER_ALLOC_RESCHEDULE;
use ronin_state::State;
use ronin_structs::go::GoTime;
use ronin_structs::{AllocMetric, Evaluation};
use serde::{Deserialize, Serialize};

use crate::commit::EVAL_CANCELED;
use crate::leader::{EVAL_BLOCKED, EVAL_PENDING};

/// Triggered by: allocations the scheduler could not place (docs).
pub const TRIGGER_QUEUED_ALLOCS: &str = "queued-allocs";
/// Triggered by: a client's report of a failure that may be rescheduled
/// (recorded). In the log of an earlier build also the evaluation that waits for
/// the delay.
pub const TRIGGER_ALLOC_FAILURE: &str = "alloc-failure";
/// Status description of an evaluation that waits for that end (recorded).
pub const DESC_ALLOC_RESCHEDULE: &str = "created for delayed rescheduling";
/// Triggered by: the end of the `lost_after` of an allocation whose node is away
/// (recorded).
pub const TRIGGER_MAX_DISCONNECT_TIMEOUT: &str = "max-disconnect-timeout";
/// Status description of an evaluation that waits for that end (recorded).
pub const DESC_MAX_DISCONNECT_TIMEOUT: &str = "created for delayed disconnect timeout";
/// Triggered by: a client's report of an allocation that was `unknown` (recorded).
pub const TRIGGER_RECONNECT: &str = "reconnect";
/// Triggered by: the next batch of a system job's update (provisional,
/// plan Q34).
pub const TRIGGER_ROLLING_UPDATE: &str = "rolling-update";
/// Triggered by: allocations evicted by preemption (provisional, plan
/// Q50).
pub const TRIGGER_PREEMPTION: &str = "preemption";
/// Triggered by: the end of an evaluation whose plans were refused too often
/// (recorded).
pub const TRIGGER_MAX_PLANS: &str = "max-plan-attempts";
/// Status description of such a blocked evaluation (recorded).
pub const DESC_MAX_PLANS: &str = "created due to placement conflicts";
/// The same once another evaluation has done its work (recorded).
pub const DESC_MAX_PLANS_CANCELED: &str = "canceled after more recent eval was processed";
/// Triggered by: a job registration, and a forced evaluation (recorded).
pub const TRIGGER_JOB_REGISTER: &str = "job-register";
/// Triggered by: a job's stop or purge (recorded).
pub const TRIGGER_JOB_DEREGISTER: &str = "job-deregister";
/// Triggered by: an allocation's stop (recorded).
pub const TRIGGER_ALLOC_STOP: &str = "alloc-stop";
/// Triggered by: a periodic job's launch (provisional, jobs HTTP API plan
/// Task 20).
pub const TRIGGER_PERIODIC_JOB: &str = "periodic-job";
/// Triggered by: a task group's scaling (provisional, jobs HTTP API plan
/// Q42).
pub const TRIGGER_JOB_SCALING: &str = "job-scaling";
/// Status description of a blocked evaluation (docs).
pub const DESC_BLOCKED: &str = "created to place remaining allocations";

/// Status description of a blocked evaluation canceled by its job's
/// evaluation `id`, which placed everything (recorded: `events.json`,
/// index 30). The ID is quoted as Go's `%q` quotes it.
#[must_use]
pub fn desc_successful(id: &str) -> String {
    format!("evaluation {id:?} successful")
}

const NANOS: i64 = 1_000_000_000;

/// One evaluation write of a run (jobs HTTP API plan Q117): its blocked
/// evaluation on its own (`update` is `None`), or its completion.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct EvalWrites {
    /// The run's evaluation, with its outcome.
    pub update: Option<Evaluation>,
    /// Evaluations written with it, before it: the run's blocked
    /// evaluation, or the job's blocked evaluations it no longer needs,
    /// canceled ([`stale_blocked`]).
    pub create: Vec<Evaluation>,
}

impl EvalWrites {
    /// The ID of the run's evaluation these writes belong to: the
    /// update's, else what the first created evaluation follows.
    #[must_use]
    pub fn eval_id(&self) -> Option<&str> {
        self.update
            .as_ref()
            .map(|u| u.id.as_str())
            .or_else(|| self.create.first().map(|c| c.previous_eval.as_str()))
    }
}

/// An ID for each follow-up of `outcome`, with the allocations that wait
/// on it; made before the plan, whose allocations point to them.
#[must_use]
pub fn followup_ids(outcome: &Outcome, ids: &dyn IdGen) -> Vec<(String, Vec<String>)> {
    outcome
        .followups
        .iter()
        .map(|f| (ids.generate().to_string(), f.alloc_ids.clone()))
        .collect()
}

/// The failed placements of `outcome` as an evaluation carries them: null
/// when none failed.
fn failed_tg_allocs(outcome: &Outcome) -> Option<IndexMap<String, Option<AllocMetric>>> {
    (!outcome.failed_tg_allocs.is_empty()).then(|| {
        outcome
            .failed_tg_allocs
            .iter()
            .map(|(g, m)| (g.clone(), Some(m.clone())))
            .collect()
    })
}

/// The blocked evaluation `id` of `eval` after a run with `outcome` on
/// the state at `snapshot_index`, when placements failed (recorded:
/// `events.json`, index 3): `blocked`, with the run's failed placements
/// and snapshot index, so it waits for capacity changes after it.
#[must_use]
pub fn blocked_eval(
    eval: &Evaluation,
    outcome: &Outcome,
    id: &str,
    snapshot_index: u64,
    now: i64,
) -> Option<Evaluation> {
    outcome.blocked.as_ref().map(|b| Evaluation {
        id: id.to_owned(),
        status_description: DESC_BLOCKED.to_owned(),
        failed_tg_allocs: failed_tg_allocs(outcome),
        class_eligibility: Some(b.class_eligibility.clone()),
        escaped_computed_class: b.escaped_computed_class,
        snapshot_index,
        ..child(eval, EVAL_BLOCKED, TRIGGER_QUEUED_ALLOCS, now)
    })
}

/// The blocked evaluation `id` that tries again what the plans of `eval`, the last one
/// made from the state at `snapshot_index`, were refused (recorded,
/// `docs/protocol/scheduler.md`).
#[must_use]
pub fn refused_eval(eval: &Evaluation, id: &str, snapshot_index: u64, now: i64) -> Evaluation {
    Evaluation {
        id: id.to_owned(),
        status_description: DESC_MAX_PLANS.to_owned(),
        snapshot_index,
        ..child(eval, EVAL_BLOCKED, TRIGGER_MAX_PLANS, now)
    }
}

/// The completion of `eval` after a run with `outcome` on the state at
/// `snapshot_index`: its status, failed placements, queued allocations,
/// plan annotations, snapshot index, `deployment_id` and `BlockedEval`
/// (`blocked_id`, the blocked evaluation written before it), and `NextEval`
/// (`next_id`, the follow-up its plan committed), if it has one. Recorded:
/// `events.json`, indexes 5, 10, 23, 30 and 32 (jobs HTTP API plan Q117).
#[must_use]
pub fn eval_writes(
    eval: &Evaluation,
    outcome: &Outcome,
    snapshot_index: u64,
    blocked_id: Option<&str>,
    next_id: Option<&str>,
    deployment_id: &str,
    now: i64,
) -> Evaluation {
    let mut update = eval.clone();
    outcome.status.as_str().clone_into(&mut update.status);
    update
        .status_description
        .clone_from(&outcome.status_description);
    update.failed_tg_allocs = failed_tg_allocs(outcome);
    update.queued_allocations = Some(outcome.queued.clone());
    update.plan_annotations = Some(Box::new(outcome.annotations.clone()));
    update.snapshot_index = snapshot_index;
    deployment_id.clone_into(&mut update.deployment_id);
    blocked_id
        .unwrap_or_default()
        .clone_into(&mut update.blocked_eval);
    if let Some(next) = next_id {
        next.clone_into(&mut update.next_eval);
    }
    update.modify_time = now;
    update
}

/// The blocked evaluations a run of `eval` that placed everything
/// cancels in its completion's write (recorded: `events.json`, index 30,
/// jobs HTTP API plan Q117): the job's blocked evaluations in `state` but
/// `eval` itself, and `own`, the one an earlier attempt of the run wrote,
/// when `state` does not have it yet. Each is `canceled` at `now`, naming
/// `eval` ([`desc_successful`]), but for one that waits after refused plans
/// ([`DESC_MAX_PLANS_CANCELED`]).
#[must_use]
pub fn stale_blocked(
    state: &State,
    eval: &Evaluation,
    own: Option<&Evaluation>,
    now: i64,
) -> Vec<Evaluation> {
    let mut canceled: Vec<Evaluation> = state
        .evals_by_job(&eval.namespace, &eval.job_id)
        .filter(|b| b.status == EVAL_BLOCKED && b.id != eval.id)
        .map(|b| b.as_ref().clone())
        .collect();
    if let Some(own) = own
        && !canceled.iter().any(|b| b.id == own.id)
    {
        canceled.push(own.clone());
    }
    let description = desc_successful(&eval.id);
    for b in &mut canceled {
        EVAL_CANCELED.clone_into(&mut b.status);
        if b.triggered_by == TRIGGER_MAX_PLANS {
            DESC_MAX_PLANS_CANCELED.clone_into(&mut b.status_description);
        } else {
            description.clone_into(&mut b.status_description);
        }
        b.modify_time = now;
    }
    canceled
}

/// The follow-up evaluations of `outcome` for `eval`, with the IDs from
/// [`followup_ids`]. They are committed with the plan whose allocations point to
/// them.
#[must_use]
pub fn followup_evals(
    eval: &Evaluation,
    outcome: &Outcome,
    followups: &[(String, Vec<String>)],
    now: i64,
) -> Vec<Evaluation> {
    followups
        .iter()
        .zip(&outcome.followups)
        .map(|((id, _), f)| {
            let (trigger, description) = match f.reason {
                Later::Reschedule => (TRIGGER_ALLOC_RESCHEDULE, DESC_ALLOC_RESCHEDULE),
                Later::RollingUpdate => (TRIGGER_ROLLING_UPDATE, ""),
                Later::Disconnect => (TRIGGER_MAX_DISCONNECT_TIMEOUT, DESC_MAX_DISCONNECT_TIMEOUT),
            };
            Evaluation {
                id: id.clone(),
                status_description: description.to_owned(),
                wait_until: GoTime::from_unix(
                    f.at.div_euclid(NANOS),
                    u32::try_from(f.at.rem_euclid(NANOS)).unwrap_or(0),
                ),
                ..child(eval, EVAL_PENDING, trigger, now)
            }
        })
        .collect()
}

/// One `pending` evaluation per job whose allocations `plan` preempts,
/// in the order first preempted, with the job's type and priority (plan
/// Q50). Victims or jobs `state` no longer has are skipped. They are
/// committed with the plan, so the victims' jobs place their
/// replacements when there is room.
#[must_use]
pub fn preemption_evals(plan: &Plan, state: &State, ids: &dyn IdGen, now: i64) -> Vec<Evaluation> {
    let mut seen: HashSet<(&str, &str)> = HashSet::new();
    let mut out = Vec::new();
    let victims = plan
        .place
        .iter()
        .flat_map(|p| &p.placement.preempted)
        .filter_map(|id| state.alloc(id));
    for v in victims {
        let key = (v.namespace.as_str(), v.job_id.as_str());
        if !seen.insert(key) {
            continue;
        }
        let Some(job) = state.job(key.0, key.1) else {
            continue;
        };
        out.push(Evaluation {
            id: ids.generate().to_string(),
            namespace: job.namespace.clone(),
            job_id: job.id.clone(),
            r#type: job.r#type.clone(),
            priority: job.priority,
            job_modify_index: job.job_modify_index,
            status: EVAL_PENDING.to_owned(),
            triggered_by: TRIGGER_PREEMPTION.to_owned(),
            create_time: now,
            modify_time: now,
            ..Default::default()
        });
    }
    out
}

/// A new evaluation of `eval`'s job that follows it.
fn child(eval: &Evaluation, status: &str, triggered_by: &str, now: i64) -> Evaluation {
    Evaluation {
        namespace: eval.namespace.clone(),
        job_id: eval.job_id.clone(),
        r#type: eval.r#type.clone(),
        priority: eval.priority,
        job_modify_index: eval.job_modify_index,
        status: status.to_owned(),
        triggered_by: triggered_by.to_owned(),
        previous_eval: eval.id.clone(),
        create_time: now,
        modify_time: now,
        ..Default::default()
    }
}
