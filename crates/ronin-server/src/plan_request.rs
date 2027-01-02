//! Turning the scheduler's [`Plan`] into the allocations a plan commits
//! (spec 05 §3, scheduler plan Q39).
//!
//! The scheduler decides where allocations go; the server gives them IDs,
//! times, resources per task and the job. [`materialize`] builds the
//! [`PlanRequest`] a worker submits to the leader's plan queue:
//!
//! - a placement becomes a new allocation, `run`/`pending`, with the
//!   placement's metric, its deployment (the plan's new one, else the job
//!   version's latest) and, for a reschedule, the previous allocation's
//!   reschedule events plus one for this reschedule;
//! - a placement's victims (preemption) are stopped with `DesiredStatus`
//!   `evict`, the preempted description and `PreemptedByAllocation` set to
//!   the new allocation, which lists them in `PreemptedAllocations` (plan
//!   Q50);
//! - a stop is the allocation with `DesiredStatus` `stop`, its
//!   `DesiredDescription`, and `ClientStatus` `lost` when lost;
//! - an in-place update is the allocation with the new job; a disconnect
//!   sets `ClientStatus` `unknown`; a reconnect only touches `ModifyTime`;
//! - a failed allocation whose reschedule waits, and an `unknown` one, get their
//!   follow-up evaluation's ID, and one that is due and found no place a tracker that says
//!   so (recorded).
//!
//! An allocation the snapshot no longer has is left out. Times are Unix
//! nanoseconds.

use std::collections::HashSet;
use std::sync::Arc;

use indexmap::IndexMap;
use kiyome_core::IdGen;
use ronin_scheduler::alloc::is_live;
use ronin_scheduler::capacity::Capacity;
use ronin_scheduler::plan::{Plan, PlannedAlloc, stop_description};
use ronin_scheduler::reconcile::StopReason;
use ronin_scheduler::reschedule::{NO_PLACEMENT, Policy};
use ronin_scheduler::select::Placement;
use ronin_state::State;
use ronin_structs::{
    AllocDeploymentStatus, AllocatedCpuResources, AllocatedMemoryResources, AllocatedResources,
    AllocatedSharedResources, AllocatedTaskResources, Allocation, Deployment, Evaluation, Job,
    RescheduleEvent, RescheduleTracker, TaskGroup,
};
use serde::{Deserialize, Serialize};

use crate::deployments::DEPLOYMENT_RUNNING;

/// Desired status: run.
pub const DESIRED_RUN: &str = "run";
/// Desired status: stop.
pub const DESIRED_STOP: &str = "stop";
/// Desired status: evicted by preemption.
pub const DESIRED_EVICT: &str = "evict";
/// Client status: not started yet.
pub const CLIENT_PENDING: &str = "pending";
/// Client status: its node is gone.
pub const CLIENT_LOST: &str = "lost";
/// Client status: its node missed heartbeats.
pub const CLIENT_UNKNOWN: &str = "unknown";
/// Status description of a new deployment (recorded API fixture).
pub const DEPLOYMENT_DESC_RUNNING: &str = "Deployment is running";

/// What a worker asks the leader to commit for one evaluation.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct PlanRequest {
    /// The evaluation.
    pub eval_id: String,
    /// The token of the worker's delivery of it: only the current delivery
    /// may plan.
    pub eval_token: String,
    /// Its priority, for the plan queue.
    pub priority: i64,
    /// The job (`None` once purged).
    pub job: Option<Arc<Job>>,
    /// Commit all of it or nothing.
    pub all_at_once: bool,
    /// The state index the plan was made at.
    pub snapshot_index: u64,
    /// By node: new allocations, in-place updates, marks and follow-up IDs.
    pub upsert: IndexMap<String, Vec<Allocation>>,
    /// By node: stopped allocations.
    pub stop: IndexMap<String, Vec<Allocation>>,
    /// A deployment to create.
    pub deployment: Option<Deployment>,
    /// A deployment to cancel (scheduler plan Q41).
    pub cancel_deployment: Option<String>,
    /// Follow-up evaluations the plan's allocations point to.
    pub evals: Vec<Evaluation>,
}

impl PlanRequest {
    /// Whether there is nothing to commit.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.upsert.is_empty()
            && self.stop.is_empty()
            && self.deployment.is_none()
            && self.cancel_deployment.is_none()
            && self.evals.is_empty()
    }
}

/// The resources a placement of `group` gets, per task: its CPU (plus
/// `mhz_per_core` for each exclusive core, handed out in task order), its
/// memory (secrets included), its `memory_max` when the placement grants
/// oversubscription, its devices; shared: the disk and the group's ports.
#[must_use]
pub fn allocated_resources(
    group: &TaskGroup,
    placement: &Placement,
    mhz_per_core: i64,
) -> AllocatedResources {
    let oversubscribed = placement.memory_max_mb > placement.memory_mb;
    let mut cores = placement.cores.iter().copied();
    let tasks = group
        .tasks
        .iter()
        .flatten()
        .map(|task| {
            let res = task.resources.as_deref();
            let wanted = res.map_or(0, |r| usize::try_from(r.cores).unwrap_or(0));
            let mine: Vec<u16> = cores.by_ref().take(wanted).collect();
            let cores_mhz = i64::try_from(mine.len())
                .unwrap_or(i64::MAX)
                .saturating_mul(mhz_per_core);
            let memory_max = res.filter(|_| oversubscribed).map_or(0, |r| {
                if r.memory_max_mb > 0 {
                    r.memory_max_mb
                } else {
                    r.memory_mb
                }
            });
            let devices: Vec<_> = placement
                .devices
                .iter()
                .filter(|(t, _)| *t == task.name)
                .map(|(_, d)| d.clone())
                .collect();
            let resources = AllocatedTaskResources {
                cpu: AllocatedCpuResources {
                    cpu_shares: res.map_or(0, |r| r.cpu).saturating_add(cores_mhz),
                    reserved_cores: (!mine.is_empty()).then_some(mine),
                },
                memory: AllocatedMemoryResources {
                    memory_mb: res.map_or(0, |r| r.memory_mb + r.secrets_mb),
                    memory_max_mb: memory_max,
                },
                devices: (!devices.is_empty()).then_some(devices),
                ..Default::default()
            };
            (task.name.clone(), Some(resources))
        })
        .collect();
    AllocatedResources {
        tasks: Some(tasks),
        shared: AllocatedSharedResources {
            disk_mb: placement.disk_mb,
            ports: (!placement.ports.is_empty()).then(|| placement.ports.clone()),
            ..Default::default()
        },
        ..Default::default()
    }
}

/// The plan request for `plan`, made by `eval` on `state` for `job`;
/// `followups` pairs each follow-up evaluation's ID with the allocations
/// that wait on it. See the module docs.
#[must_use]
pub fn materialize(
    state: &State,
    eval: &Evaluation,
    job: Option<&Arc<Job>>,
    plan: &Plan,
    followups: &[(String, Vec<String>)],
    ids: &dyn IdGen,
    now: i64,
) -> PlanRequest {
    let mut r = PlanRequest {
        eval_id: eval.id.clone(),
        priority: plan.priority,
        job: job.cloned(),
        all_at_once: plan.all_at_once,
        snapshot_index: state.index(),
        cancel_deployment: plan.cancel_deployment.clone(),
        ..PlanRequest::default()
    };
    let existing = |id: &str| state.alloc(id).map(|a| (**a).clone());
    for s in &plan.stop {
        let Some(mut a) = existing(&s.alloc_id) else {
            continue;
        };
        DESIRED_STOP.clone_into(&mut a.desired_status);
        s.description.clone_into(&mut a.desired_description);
        if s.lost {
            CLIENT_LOST.clone_into(&mut a.client_status);
        }
        a.modify_time = now;
        r.stop.entry(a.node_id.clone()).or_default().push(a);
    }
    if let Some(job) = job {
        r.deployment = plan
            .deployment
            .as_ref()
            .map(|d| new_deployment(job, &d.groups, eval, ids, now));
        let deployment_id = r
            .deployment
            .as_ref()
            .map(|d| d.id.clone())
            .or_else(|| latest_deployment(state, job));
        for p in &plan.place {
            let mut a = new_alloc(state, eval, job, p, deployment_id.as_deref(), ids, now);
            let victims: Vec<Allocation> = p
                .placement
                .preempted
                .iter()
                .filter_map(|id| existing(id))
                .collect();
            if !victims.is_empty() {
                a.preempted_allocations = Some(victims.iter().map(|v| v.id.clone()).collect());
            }
            for mut v in victims {
                DESIRED_EVICT.clone_into(&mut v.desired_status);
                stop_description(StopReason::Preempted).clone_into(&mut v.desired_description);
                v.preempted_by_allocation.clone_from(&a.id);
                v.modify_time = now;
                r.stop.entry(v.node_id.clone()).or_default().push(v);
            }
            r.upsert.entry(a.node_id.clone()).or_default().push(a);
        }
        for id in &plan.in_place {
            if let Some(mut a) = existing(id) {
                a.job = Some(Arc::clone(job));
                a.modify_time = now;
                r.upsert.entry(a.node_id.clone()).or_default().push(a);
            }
        }
    }
    // One piece for each allocation: the apply takes a mark and the evaluation that
    // waits for its end together or not at all.
    let mut marked: IndexMap<&str, Allocation> = IndexMap::new();
    for id in plan.disconnect.iter().chain(&plan.reconnect) {
        marked.extend(existing(id).map(|a| (id.as_str(), a)));
    }
    for id in &plan.disconnect {
        if let Some(a) = marked.get_mut(id.as_str()) {
            CLIENT_UNKNOWN.clone_into(&mut a.client_status);
        }
    }
    let mut named = HashSet::new();
    let waiting = followups
        .iter()
        .flat_map(|(eval_id, ids)| ids.iter().map(move |id| (eval_id, id.as_str())));
    for (eval_id, id) in waiting {
        let Some(a) = marked.get(id).cloned().or_else(|| existing(id)) else {
            continue;
        };
        // One that runs waits for a batch of a system job's update. Of two that wait
        // for one allocation it names the first (recorded).
        if (!is_live(&a) || a.client_status == CLIENT_UNKNOWN) && named.insert(id) {
            let followup_eval_id = eval_id.clone();
            let a = Allocation {
                followup_eval_id,
                ..a
            };
            marked.insert(id, a);
        }
    }
    for mut a in marked.into_values() {
        a.modify_time = now;
        r.upsert.entry(a.node_id.clone()).or_default().push(a);
    }
    let leaves: HashSet<&String> = plan.disconnect.iter().collect();
    for id in &plan.no_place {
        // One that is away has not failed: when it does after its return, it waits for
        // its delay as any other.
        let here = |a: &Allocation| a.client_status != CLIENT_UNKNOWN && !leaves.contains(id);
        let Some(mut a) = existing(id).filter(here) else {
            continue;
        };
        let tracker = a.reschedule_tracker.get_or_insert_default();
        // Once: the evaluation that waits for room comes here again and again.
        if tracker.last_reschedule != NO_PLACEMENT {
            NO_PLACEMENT.clone_into(&mut tracker.last_reschedule);
            tracker.events.get_or_insert_default();
            // Its `ModifyTime` stays: without an end of a task its delay counts
            // from there.
            r.upsert.entry(a.node_id.clone()).or_default().push(a);
        }
    }
    r
}

fn new_deployment(
    job: &Job,
    groups: &IndexMap<String, ronin_structs::DeploymentState>,
    eval: &Evaluation,
    ids: &dyn IdGen,
    now: i64,
) -> Deployment {
    Deployment {
        id: ids.generate().to_string(),
        namespace: job.namespace.clone(),
        job_id: job.id.clone(),
        job_version: job.version,
        job_modify_index: job.job_modify_index,
        job_spec_modify_index: job.job_modify_index,
        job_create_index: job.create_index,
        eval_priority: eval.priority,
        status: DEPLOYMENT_RUNNING.to_owned(),
        status_description: DEPLOYMENT_DESC_RUNNING.to_owned(),
        task_groups: Some(
            groups
                .iter()
                .map(|(g, s)| (g.clone(), Some(s.clone())))
                .collect(),
        ),
        // `ModifyTime` stays 0 until its first status change (recorded:
        // `events.json`, index 4 against 20, 21 and 29).
        create_time: now,
        ..Default::default()
    }
}

/// The job version's latest deployment, by `CreateIndex`.
fn latest_deployment(state: &State, job: &Job) -> Option<String> {
    state
        .deployments_by_job(&job.namespace, &job.id)
        .filter(|d| d.job_version == job.version)
        .max_by_key(|d| d.create_index)
        .map(|d| d.id.clone())
}

fn new_alloc(
    state: &State,
    eval: &Evaluation,
    job: &Arc<Job>,
    p: &PlannedAlloc,
    deployment_id: Option<&str>,
    ids: &dyn IdGen,
    now: i64,
) -> Allocation {
    let id = ids.generate().to_string();
    let node = state.node(&p.placement.node_id);
    let group = job
        .task_groups
        .iter()
        .flatten()
        .find(|g| g.name == p.place.group);
    let mhz_per_core = node.map_or(0, |n| Capacity::of(n).mhz_per_core);
    let previous = p.place.previous.as_deref().and_then(|id| state.alloc(id));
    let tracker = previous
        .filter(|_| p.place.reschedule)
        .map(|prev| reschedule_tracker(job, group, prev, now));
    let joined = deployment_id.filter(|_| p.in_deployment);
    Allocation {
        id,
        eval_id: eval.id.clone(),
        name: p.place.name.clone(),
        namespace: job.namespace.clone(),
        node_id: p.placement.node_id.clone(),
        node_name: node.map(|n| n.name.clone()).unwrap_or_default(),
        job_id: job.id.clone(),
        job: Some(Arc::clone(job)),
        task_group: p.place.group.clone(),
        allocated_resources: group
            .map(|g| Box::new(allocated_resources(g, &p.placement, mhz_per_core))),
        desired_status: DESIRED_RUN.to_owned(),
        client_status: CLIENT_PENDING.to_owned(),
        deployment_id: joined.unwrap_or_default().to_owned(),
        deployment_status: joined.map(|_| {
            Box::new(AllocDeploymentStatus {
                canary: p.place.canary,
                ..Default::default()
            })
        }),
        previous_allocation: p.place.previous.clone().unwrap_or_default(),
        reschedule_tracker: tracker.map(Box::new),
        metrics: Some(Box::new(p.metric.clone())),
        create_time: now,
        modify_time: now,
        ..Default::default()
    }
}

/// The reschedule events that the replacement of `prev` takes over, plus this one,
/// whose delay is what the group's policy gives after them. Without a policy, as
/// `-force-reschedule` may find it, all of them and no delay.
fn reschedule_tracker(
    job: &Job,
    group: Option<&TaskGroup>,
    prev: &Allocation,
    now: i64,
) -> RescheduleTracker {
    let policy = group.and_then(|g| Policy::of(g, &job.r#type));
    let (mut events, delay) = if let Some(p) = policy {
        let delay = i64::try_from(p.delay_of(prev).as_nanos()).unwrap_or(i64::MAX);
        (p.events_of(prev, now), delay)
    } else {
        let tracker = prev.reschedule_tracker.as_ref();
        let events = tracker.and_then(|t| t.events.clone());
        (events.unwrap_or_default(), 0)
    };
    events.push(RescheduleEvent {
        reschedule_time: now,
        prev_alloc_id: prev.id.clone(),
        prev_node_id: prev.node_id.clone(),
        delay,
    });
    RescheduleTracker {
        events: Some(events),
        last_reschedule: "ok".to_owned(),
    }
}
