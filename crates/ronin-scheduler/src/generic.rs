//! The schedulers' entry point: `service` and `batch` jobs (the generic
//! scheduler) and `system` and `sysbatch` jobs (public scheduling,
//! `nomad eval status` and `nomad job plan` docs).
//!
//! One run reconciles the job's allocations ([`crate::reconcile`], or
//! [`crate::system`] with placements pinned to their nodes and no
//! deployment), applies the stops to an
//! [`Overlay`] so their capacity is free, places what the reconciler asks
//! for (a destructive stop, and that of a failed allocation, only when the
//! replacement is placed: an update that cannot be placed keeps the old
//! allocation, but a drained one stops also without a place elsewhere), and
//! returns the [`Plan`] with the evaluation's [`Outcome`]. It is
//! pure (SCH-007): the server creates IDs and allocations and writes.
//!
//! The evaluation completes even when placements fail: they go to
//! `FailedTGAllocs`, and the outcome carries what a blocked evaluation
//! needs. A group's placements belong to a deployment when the plan
//! creates one for the group, or when the job version's active deployment
//! tracks it (the reconciler cancels only deployments of other versions or
//! of a stopped job, which places nothing).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;

use ronin_structs::{Deployment, Evaluation, Job, PlanAnnotations};

use crate::constraint::Matcher;
use crate::overlay::Overlay;
use crate::place::{Placed, json_bytes, place_all};
use crate::plan::{
    Blocked, EvalStatus, FollowUp, Outcome, Plan, PlannedAlloc, PlannedStop, alloc_stub,
    stop_description,
};
use crate::random::Random;
use crate::reconcile::{DEPLOYMENT_TERMINAL, Delayed, Later, Reconciled, StopReason, reconcile};
use crate::reschedule::SOON;
use crate::select::SchedulerParams;
use crate::steps::TEXT;
use crate::system::reconcile_system;
use crate::view::ClusterView;

/// Job types of the generic scheduler; an empty type is `service`.
const GENERIC_TYPES: [&str; 3] = ["", "service", "batch"];
/// Job types of the system schedulers.
const SYSTEM_TYPES: [&str; 2] = ["system", "sysbatch"];

/// The steps to reconcile one allocation, without the name of its group.
const RECONCILE: usize = 30;

/// What one run needs.
#[derive(Debug, Clone)]
pub struct EvalInput<'a> {
    /// The evaluation.
    pub eval: &'a Evaluation,
    /// The job; `None` once purged.
    pub job: Option<&'a Job>,
    /// The job's latest deployment.
    pub deployment: Option<&'a Deployment>,
    /// The scheduler configuration.
    pub params: SchedulerParams,
    /// Now (Unix nanoseconds).
    pub now: i64,
}

/// An evaluation this scheduler does not run to its end.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unsupported {
    /// Not a `service`, `batch`, `system` or `sysbatch` job.
    JobType(String),
    /// It takes more steps than it may ([`crate::steps`]).
    TooMuchWork {
        /// How many it may take.
        limit: u64,
    },
}

impl fmt::Display for Unsupported {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::JobType(kind) => write!(f, "no scheduler for job type \"{kind}\""),
            Self::TooMuchWork { limit } => {
                write!(f, "evaluation takes more than {limit} steps")
            }
        }
    }
}

/// Runs the evaluation in `input`. `matcher` counts the steps, those of an
/// earlier run for the same delivery included.
///
/// # Errors
/// [`Unsupported`] when the job (or, without one, the evaluation) has a
/// type no scheduler runs, or its steps are spent; the caller fails the
/// evaluation.
pub fn process<V: ClusterView>(
    view: &V,
    input: &EvalInput<'_>,
    rng: &dyn Random,
    matcher: &mut Matcher,
) -> Result<(Plan, Outcome), Unsupported> {
    let eval = input.eval;
    let limit = input.params.max_steps;
    matcher.steps.limit(limit);
    let (r, system) = reconciled(view, input, matcher)?;
    if matcher.steps.spent() {
        return Err(Unsupported::TooMuchWork { limit });
    }
    // These stops wait on their replacement.
    let replaced: HashSet<&str> = r
        .place
        .iter()
        .filter_map(|p| p.previous.as_deref())
        .collect();
    let deferred: HashSet<&str> = r
        .stop
        .iter()
        .filter(|s| {
            matches!(s.reason, StopReason::Destructive | StopReason::Failed)
                && replaced.contains(s.alloc_id.as_str())
        })
        .map(|s| s.alloc_id.as_str())
        .collect();
    let mut overlay = Overlay::new(view);
    for s in r
        .stop
        .iter()
        .filter(|s| !deferred.contains(s.alloc_id.as_str()))
    {
        overlay.stop(&s.alloc_id);
    }
    // System jobs have no deployments (plan Q25).
    let deployment = input.deployment.filter(|_| !system);
    let placed = match input.job {
        Some(job) => {
            let tracked = |group: &str| tracks(&r, job, deployment, group);
            let waits = |id: &str| deferred.contains(id);
            place_all(
                &mut overlay,
                job,
                &r.place,
                &waits,
                &tracked,
                &input.params,
                rng,
                matcher,
            )
        }
        None => Placed::default(),
    };
    if matcher.steps.spent() {
        return Err(Unsupported::TooMuchWork { limit });
    }
    let stop = planned_stops(view, eval, &r, &deferred, &placed);
    let annotations = annotations(view, &r, &placed.allocs);
    let done = replaced_by(&placed);
    let due = r.place.iter().filter(|p| p.reschedule);
    let no_place = due
        .filter_map(|p| p.previous.as_ref())
        .filter(|id| !done.contains(id.as_str()))
        .cloned()
        .collect();
    let outcome = Outcome {
        status: EvalStatus::Complete,
        status_description: String::new(),
        blocked: (!placed.failed.is_empty()).then(|| Blocked {
            class_eligibility: placed.eligibility,
            escaped_computed_class: placed.escaped,
        }),
        failed_tg_allocs: placed.failed,
        queued: placed.queued,
        followups: followups(&r),
        annotations: annotations.clone(),
    };
    let plan = Plan {
        eval_id: eval.id.clone(),
        priority: eval.priority,
        job_version: input.job.map(|j| j.version),
        all_at_once: input.job.is_some_and(|j| j.all_at_once),
        stop,
        annotations: eval.annotate_plan.then_some(annotations),
        place: placed.allocs,
        in_place: r.in_place,
        disconnect: r.disconnect,
        reconnect: r.reconnect,
        no_place,
        deployment: r.deployment,
        cancel_deployment: r.cancel_deployment,
    };
    Ok((plan, outcome))
}

/// The type whose scheduler runs `eval` of `job`. For a stopped or gone
/// job the evaluation's type picks it: a stopped system job's
/// `job-deregister` evaluation is `service` and runs the service scheduler
/// (recorded `backlog` `sy-stop-done`, `sb-stop-done`). A live job's own
/// type decides, so a `service` evaluation never runs the service
/// scheduler on a live system job (provisional, plan Q137); so does an
/// evaluation without a type.
fn scheduler_kind<'a>(job: Option<&'a Job>, eval: &'a Evaluation) -> &'a str {
    let job_type = job.map_or("", |j| j.r#type.as_str());
    let live = job.is_some_and(|j| !j.stop);
    if live || eval.r#type.is_empty() {
        job_type
    } else {
        eval.r#type.as_str()
    }
}

/// The job's reconciled allocations, and whether it is a system job.
fn reconciled<V: ClusterView>(
    view: &V,
    input: &EvalInput<'_>,
    matcher: &mut Matcher,
) -> Result<(Reconciled, bool), Unsupported> {
    let eval = input.eval;
    let job_type = input.job.map_or("", |j| j.r#type.as_str());
    let kind = scheduler_kind(input.job, eval);
    let known = |t: &str| SYSTEM_TYPES.contains(&t) || GENERIC_TYPES.contains(&t);
    if let Some(unknown) = [job_type, kind].into_iter().find(|t| !known(t)) {
        return Err(Unsupported::JobType(unknown.to_owned()));
    }
    // A stopped or gone job only stops its allocations, once each: that must
    // not fail for what the job costs.
    if let Some(job) = input.job.filter(|j| !j.stop) {
        let mut allocs = view.allocs_by_job(&eval.namespace, &eval.job_id);
        if !matcher.steps.charge(json_bytes(job) / TEXT)
            || !allocs.all(|a| {
                let name = a.task_group.len() / TEXT;
                matcher.steps.charge(RECONCILE + name)
            })
        {
            return Err(Unsupported::TooMuchWork {
                limit: input.params.max_steps,
            });
        }
    }
    let system = SYSTEM_TYPES.contains(&kind);
    let r = if system {
        reconcile_system(
            view,
            input.job,
            &eval.namespace,
            &eval.job_id,
            kind == "sysbatch",
            input.now,
            matcher,
        )
    } else {
        reconcile(
            view,
            input.job,
            eval,
            input.deployment,
            input.now,
            &mut matcher.steps,
        )
    };
    Ok((r, system))
}

/// The allocations whose replacement was placed.
fn replaced_by(placed: &Placed) -> HashSet<&str> {
    let allocs = placed.allocs.iter();
    allocs.filter_map(|a| a.place.previous.as_deref()).collect()
}

/// The reconciler's stops, without deferred ones whose replacement was
/// not placed, with their nodes.
fn planned_stops<V: ClusterView>(
    view: &V,
    eval: &Evaluation,
    r: &Reconciled,
    deferred: &HashSet<&str>,
    placed: &Placed,
) -> Vec<PlannedStop> {
    let nodes: HashMap<&str, &str> = view
        .allocs_by_job(&eval.namespace, &eval.job_id)
        .map(|a| (a.id.as_str(), a.node_id.as_str()))
        .collect();
    let done = replaced_by(placed);
    r.stop
        .iter()
        .filter(|s| !deferred.contains(s.alloc_id.as_str()) || done.contains(s.alloc_id.as_str()))
        .map(|s| PlannedStop {
            alloc_id: s.alloc_id.clone(),
            node_id: nodes
                .get(s.alloc_id.as_str())
                .copied()
                .unwrap_or_default()
                .to_owned(),
            reason: s.reason,
            lost: s.lost,
            description: stop_description(s.reason),
        })
        .collect()
}

/// Whether `group`'s placements belong to a deployment (module docs).
fn tracks(r: &Reconciled, job: &Job, deployment: Option<&Deployment>, group: &str) -> bool {
    let created = r
        .deployment
        .as_ref()
        .is_some_and(|d| d.groups.contains_key(group));
    let running = deployment.is_some_and(|d| {
        d.job_version == job.version
            && !DEPLOYMENT_TERMINAL.contains(&d.status.as_str())
            && d.task_groups
                .as_ref()
                .is_some_and(|g| g.contains_key(group))
    });
    created || running
}

/// `job plan` annotations: the reconciler's counts with each group's
/// preemptions, and the preempted allocations (plan Q52).
fn annotations<V: ClusterView>(
    view: &V,
    r: &Reconciled,
    placed: &[PlannedAlloc],
) -> PlanAnnotations {
    let mut desired = r.desired.clone();
    let mut stubs = Vec::new();
    for a in placed.iter().filter(|a| !a.placement.preempted.is_empty()) {
        let count = u64::try_from(a.placement.preempted.len()).unwrap_or(u64::MAX);
        desired
            .entry(a.place.group.clone())
            .or_default()
            .preemptions += count;
        let node_id = &a.placement.node_id;
        let node_name = view
            .node(node_id)
            .map(|n| n.name.clone())
            .unwrap_or_default();
        stubs.extend(
            view.allocs_by_node(node_id)
                .filter(|v| a.placement.preempted.contains(&v.id))
                .map(|v| alloc_stub(v, &node_name)),
        );
    }
    PlanAnnotations {
        desired_tg_updates: Some(desired.into_iter().map(|(g, d)| (g, Some(d))).collect()),
        preempted_allocs: (!stubs.is_empty()).then_some(stubs),
    }
}

/// The follow-ups in time order, one for what is due within [`SOON`] of its first: by
/// then the others are due too. Not so an end of `lost_after`, which is that time and no
/// moment before.
fn followups(r: &Reconciled) -> Vec<FollowUp> {
    let mut delayed: Vec<&Delayed> = r.delayed.iter().collect();
    delayed.sort_by_key(|d| d.at);
    let mut waiting: BTreeMap<(Later, i64), Vec<String>> = BTreeMap::new();
    for d in delayed {
        let soon = if d.reason == Later::Disconnect {
            0
        } else {
            SOON
        };
        let near = (d.reason, d.at.saturating_sub(soon))..=(d.reason, d.at);
        let first = waiting.range(near).next().map_or(d.at, |((_, at), _)| *at);
        let first = waiting.entry((d.reason, first)).or_default();
        first.push(d.alloc_id.clone());
    }
    let mut out: Vec<FollowUp> = waiting
        .into_iter()
        .map(|((reason, at), alloc_ids)| FollowUp {
            at,
            reason,
            alloc_ids,
        })
        .collect();
    out.sort_by_key(|f| f.at);
    out
}
