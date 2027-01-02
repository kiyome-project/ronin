//! The plan queue and the plan applier (spec 05 §3, STS-4; scheduler plan
//! Q36, Q37).
//!
//! Workers plan on snapshots without locks, so two plans can claim the
//! same room. The leader serves submitted plans from a [`PlanQueue`],
//! higher evaluation priority first, then in submission order, and
//! [`apply`] checks each against the latest state before it is committed:
//!
//! - a node that gets new allocations must exist, take new work
//!   ([`takes_new`]), and take them next to its live allocations, without those
//!   the plan stops ([`node_takes`]); a node that fails loses all its new
//!   allocations, and the result names it with the reason and carries the state
//!   index as `refresh_index`, so the worker plans again on fresher state;
//! - the evictions of a rejected node's new allocations (preemption) are
//!   dropped with them, and the stops of the allocations that they replace, but
//!   for one that is lost with its node. A dropped stop leaves its node's room
//!   taken, so that node is checked again without it, and its place under a
//!   `distinct_*` constraint: nothing new comes that may break it ([`held_by`]);
//! - with `all_at_once`, any rejection drops all new allocations in this way. What
//!   belongs to none of them applies;
//! - an allocation of a job that runs to its end, and that ended by itself since
//!   the plan was made, is not stopped, and nothing runs it again;
//! - an eviction of an allocation the latest state no longer runs (another
//!   plan evicted or stopped it) is dropped, so a victim keeps its first
//!   preemptor; a new allocation lists only the victims the plan still
//!   evicts for it, and a `preemption` evaluation is kept only while the
//!   plan still evicts an allocation of its job;
//! - stops, in-place updates and marks apply to the allocation as the
//!   latest state has it, not to the worker's older copy: a stop sets the
//!   desired status and description (and `lost` unless it has ended, and the
//!   preemptor of an eviction); an update sets the job,
//!   `unknown` on a still live allocation, a follow-up ID, and a tracker that
//!   says that there was no place. Those of
//!   allocations the state no longer has are dropped, and so are updates
//!   of allocations no longer meant to run. No node is checked for them.
//! - a job stopped since the plan was made gets no new allocations: each
//!   node that would get some is rejected with [`REJECT_JOB_STOPPED`], so
//!   the worker plans again and stops what runs.
//!
//! Each server checks the plan once more as it applies the log entry
//! ([`PlanResult::checked`]), since other entries may have come between.
//!
//! An allocation is new when its `CreateIndex` is 0: the FSM sets it when
//! the allocation is first committed.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};

use indexmap::{IndexMap, IndexSet};
use ronin_scheduler::alloc::{CLIENT_TERMINAL, is_live};
use ronin_scheduler::distinct::held_by;
use ronin_scheduler::filters::ready as takes_new;
use ronin_scheduler::reschedule::NO_PLACEMENT;
use ronin_scheduler::verify::node_takes;
use ronin_state::State;
use ronin_structs::{Allocation, Job, RescheduleTracker};
use serde::{Deserialize, Serialize};

use crate::commit::{ALLOC_COMPLETE, ALLOC_FAILED};
use crate::eval_writes::TRIGGER_PREEMPTION;
use crate::leader::{NODE_DOWN, NODE_READY};
use crate::plan_request::{CLIENT_LOST, CLIENT_UNKNOWN, DESIRED_RUN, PlanRequest};

/// Rejection reason: the node is not in the state.
pub const REJECT_NO_NODE: &str = "node not found";
/// Rejection reason: the node is not `ready`.
pub const REJECT_NOT_READY: &str = "node is not ready";
/// Rejection reason: the node is ineligible or drains.
pub const REJECT_NO_NEW: &str = "node takes no new allocations";
/// Rejection reason: an allocation stays whose stop was dropped, and a distinct
/// constraint of the job counts it.
pub const REJECT_DISTINCT: &str = "a distinct constraint still counts an allocation that stays";
/// Rejection reason: the plan's job was stopped since the plan was made.
pub const REJECT_JOB_STOPPED: &str = "job is stopped";

/// A submitted plan's place in the queue and its commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Ticket(pub u64);

/// What the applier lets through.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct PlanResult {
    /// The part of the plan to commit.
    pub committed: PlanRequest,
    /// Rejected nodes and why.
    pub rejected: Vec<(String, String)>,
    /// When something was rejected: the state index it was checked at.
    pub refresh_index: Option<u64>,
    /// Whether the entry has the meaning of this build, which also writes what
    /// follows from its allocations: the counts of deployments, the links to
    /// replacements and the description of unknown ones. Set for the log, and false
    /// in the entries of earlier builds, which apply as they did there.
    #[serde(default)]
    pub derived: bool,
    /// As in [`Write::NodesExpired`](crate::commit::Write::NodesExpired): here the
    /// `AllocStates`, and that no allocation of a node that is back becomes `unknown`.
    #[serde(default)]
    pub away: bool,
    /// Whether each server checks the plan again ([`apply`]) as it applies the entry,
    /// against the state that the entries before it left. Also whether all that it writes
    /// of an allocation moves its `AllocModifyIndex`. Set for the log, and false in the
    /// entries of earlier builds.
    #[serde(default)]
    pub checked: bool,
}

/// Checks `plan` against `state`. See the module docs.
///
/// Log entries use this at the apply ([`PlanResult::checked`]), with what it calls:
/// another answer needs a new field of the entry.
#[must_use]
pub fn apply(state: &State, mut plan: PlanRequest) -> PlanResult {
    leave_done(state, &mut plan);
    for list in plan.stop.values_mut() {
        *list = list.iter().filter_map(|a| rebase_stop(state, a)).collect();
    }
    for list in plan.upsert.values_mut() {
        *list = std::mem::take(list)
            .into_iter()
            .filter_map(|a| {
                if is_new(&a) {
                    Some(a)
                } else {
                    rebase_update(state, &a)
                }
            })
            .collect();
    }
    let (rejected, dropped) = check(state, &plan);
    if !rejected.is_empty() {
        for (node, list) in &mut plan.upsert {
            if plan.all_at_once || rejected.contains_key(node) {
                list.retain(|a| !is_new(a));
            }
        }
        for list in plan.stop.values_mut() {
            list.retain(|a| !dropped.contains(&a.id));
        }
    }
    plan.stop.retain(|_, l| !l.is_empty());
    plan.upsert.retain(|_, l| !l.is_empty());
    keep_preemptions_in_step(&mut plan);
    let refresh_index = (!rejected.is_empty()).then(|| state.index());
    PlanResult {
        committed: plan,
        rejected: rejected.into_iter().collect(),
        refresh_index,
        ..PlanResult::default()
    }
}

/// The nodes that do not take the new allocations of `plan`, each with the reason,
/// and the stops that are dropped with them.
fn check(state: &State, plan: &PlanRequest) -> (IndexMap<String, String>, HashSet<String>) {
    let job = plan.job.as_deref();
    let stops: HashMap<&str, &Allocation> = plan
        .stop
        .values()
        .flatten()
        .map(|a| (a.id.as_str(), a))
        .collect();
    // New allocation → what the plan stops for it alone.
    let mut tied: HashMap<&str, Vec<&Allocation>> = HashMap::new();
    for a in plan.upsert.values().flatten().filter(|a| is_new(a)) {
        let replaced = stops.get(a.previous_allocation.as_str());
        let replaced = replaced.filter(|s| !lost_with_node(state, s));
        tied.entry(&a.id).or_default().extend(replaced);
    }
    for a in stops.values() {
        if let Some(own) = tied.get_mut(a.preempted_by_allocation.as_str()) {
            own.push(a);
        }
    }
    let mut rejected: IndexMap<String, String> = IndexMap::new();
    let mut dropped: HashSet<String> = HashSet::new();
    // What dropped stops of the job's own live ones leave no place for ([`held_by`]).
    let mut held: HashSet<(Option<&str>, Option<&str>)> = HashSet::new();
    let mut unchecked: IndexSet<&str> = plan.upsert.keys().map(String::as_str).collect();
    // A dropped stop takes its room back, which another new allocation may have.
    while !unchecked.is_empty() {
        for node_id in std::mem::take(&mut unchecked) {
            let list = plan.upsert.get(node_id).into_iter().flatten();
            let adding: Vec<&Allocation> = list.filter(|a| is_new(a)).collect();
            if adding.is_empty() || rejected.contains_key(node_id) {
                continue;
            }
            let stays = |id: &str| !stops.contains_key(id) || dropped.contains(id);
            let taken = adding.iter().any(|a| {
                let group = Some(a.task_group.as_str());
                let keys = [(Some(node_id), None), (Some(node_id), group), (None, None)];
                keys.iter()
                    .chain([&(None, group)])
                    .any(|k| held.contains(k))
            });
            let reason = if taken {
                REJECT_DISTINCT.to_owned()
            } else if let Err(reason) = takes(state, job, node_id, &adding, stays) {
                reason
            } else {
                continue;
            };
            rejected.insert(node_id.to_owned(), reason);
            for a in adding
                .iter()
                .filter_map(|a| tied.get(a.id.as_str()))
                .flatten()
            {
                dropped.insert(a.id.clone());
                unchecked.insert(&a.node_id);
                // As the scheduler, which counts none that has ended.
                let counts = state.alloc(&a.id).is_some_and(|now| is_live(now));
                let own =
                    job.filter(|j| counts && (&j.namespace, &j.id) == (&a.namespace, &a.job_id));
                for key in own.into_iter().flat_map(|j| held_by(j, a)) {
                    if held.insert(key) && key.0.is_none() {
                        unchecked.extend(plan.upsert.keys().map(String::as_str));
                    }
                }
            }
        }
    }
    if plan.all_at_once && !rejected.is_empty() {
        dropped.extend(tied.values().flatten().map(|a| a.id.clone()));
    }
    (rejected, dropped)
}

/// Whether the node `node_id` takes `adding` of `job` beside its allocations that
/// stay, else why not.
fn takes(
    state: &State,
    job: Option<&Job>,
    node_id: &str,
    adding: &[&Allocation],
    stays: impl Fn(&str) -> bool,
) -> Result<(), String> {
    let job = job.and_then(|j| state.job(&j.namespace, &j.id));
    if job.is_some_and(|j| j.stop) {
        return Err(REJECT_JOB_STOPPED.to_owned());
    }
    let node = state.node(node_id).ok_or(REJECT_NO_NODE)?;
    if node.status != NODE_READY {
        return Err(REJECT_NOT_READY.to_owned());
    }
    if !takes_new(node) {
        return Err(REJECT_NO_NEW.to_owned());
    }
    let live = state.allocs_by_node(node_id).filter(|a| stays(&a.id));
    let live: Vec<&Allocation> = live.map(AsRef::as_ref).collect();
    node_takes(node, &live, adding)
}

/// Whether the planned `stop` says that the allocation is gone with its node: then
/// nothing of it is left to run until its replacement has a place.
fn lost_with_node(state: &State, stop: &Allocation) -> bool {
    let node = state.node(&stop.node_id);
    stop.client_status == CLIENT_LOST && node.is_none_or(|n| n.status == NODE_DOWN)
}

/// Leaves out the stops of allocations that [`stays_done`], with their replacements.
fn leave_done(state: &State, plan: &mut PlanRequest) {
    let job = plan.job.as_deref();
    let stops = plan.stop.values().flatten();
    let done: HashSet<String> = stops
        .filter(|a| stays_done(state, job, a))
        .map(|a| a.id.clone())
        .collect();
    for list in plan.stop.values_mut() {
        list.retain(|a| !done.contains(&a.id));
    }
    for list in plan.upsert.values_mut() {
        list.retain(|a| !is_new(a) || !done.contains(&a.previous_allocation));
    }
}

/// Whether the allocation that `stop` of a plan for `job` would stop has ended by
/// itself since, and its job does not run it again as it is. What a failed one of a
/// batch job waits for is made with the report of its failure.
fn stays_done(state: &State, job: Option<&Job>, stop: &Allocation) -> bool {
    let ended = |a: &Allocation| [ALLOC_COMPLETE, ALLOC_FAILED].contains(&a.client_status.as_str());
    let current = state.alloc(&stop.id);
    let current = current.filter(|a| a.desired_status == DESIRED_RUN && ended(a));
    let job = if stop.preempted_by_allocation.is_empty() {
        job
    } else {
        state.job(&stop.namespace, &stop.job_id).map(AsRef::as_ref)
    };
    let (Some(current), Some(job), false) = (current, job, ended(stop)) else {
        return false;
    };
    let same = current
        .job
        .as_ref()
        .is_none_or(|own| own.version == job.version);
    match job.r#type.as_str() {
        "sysbatch" => same,
        "batch" => same || current.client_status == ALLOC_COMPLETE,
        _ => false,
    }
}

/// Lets preemptors list, and victims' jobs be evaluated for, only the
/// evictions `plan` still commits.
fn keep_preemptions_in_step(plan: &mut PlanRequest) {
    let evictions = plan.stop.values().flatten();
    let evictions = evictions.filter(|a| !a.preempted_by_allocation.is_empty());
    let (mut pairs, mut jobs) = (HashSet::new(), HashSet::new());
    for a in evictions {
        pairs.insert((a.id.as_str(), a.preempted_by_allocation.as_str()));
        jobs.insert((a.namespace.as_str(), a.job_id.as_str()));
    }
    for a in plan.upsert.values_mut().flatten() {
        if let Some(victims) = &mut a.preempted_allocations {
            victims.retain(|v| pairs.contains(&(v.as_str(), a.id.as_str())));
            if victims.is_empty() {
                a.preempted_allocations = None;
            }
        }
    }
    plan.evals.retain(|e| {
        e.triggered_by != TRIGGER_PREEMPTION || jobs.contains(&(&*e.namespace, &*e.job_id))
    });
}

fn is_new(a: &Allocation) -> bool {
    a.create_index == 0
}

/// The latest copy of a stopped allocation with the plan's stop applied;
/// `None` when it is gone, or for an eviction when it no longer runs.
fn rebase_stop(state: &State, planned: &Allocation) -> Option<Allocation> {
    let current = state.alloc(&planned.id)?;
    if !planned.preempted_by_allocation.is_empty() && current.desired_status != DESIRED_RUN {
        return None;
    }
    let mut a = (**current).clone();
    a.desired_status.clone_from(&planned.desired_status);
    a.desired_description
        .clone_from(&planned.desired_description);
    if planned.client_status == CLIENT_LOST
        && !CLIENT_TERMINAL.contains(&current.client_status.as_str())
    {
        CLIENT_LOST.clone_into(&mut a.client_status);
    }
    a.preempted_by_allocation
        .clone_from(&planned.preempted_by_allocation);
    a.modify_time = planned.modify_time;
    Some(a)
}

/// The latest copy of an updated allocation with the plan's changes (its
/// job, a disconnect, a follow-up); `None` when it is gone or no longer
/// meant to run, or ended before its disconnect was noted: then the follow-up that
/// comes with that is not its own.
fn rebase_update(state: &State, planned: &Allocation) -> Option<Allocation> {
    let current = state.alloc(&planned.id)?;
    let unknown = planned.client_status == CLIENT_UNKNOWN;
    if current.desired_status != DESIRED_RUN || unknown && !is_live(current) {
        return None;
    }
    let mut a = (**current).clone();
    if planned.job.is_some() {
        a.job.clone_from(&planned.job);
    }
    if unknown {
        CLIENT_UNKNOWN.clone_into(&mut a.client_status);
    }
    if !planned.followup_eval_id.is_empty() {
        a.followup_eval_id.clone_from(&planned.followup_eval_id);
    }
    if let Some(tracker) = no_placement(planned) {
        a.reschedule_tracker = Some(tracker);
    }
    a.modify_time = planned.modify_time;
    Some(a)
}

/// The tracker with which a plan says that the replacement of `planned` found no
/// place; any other is the state's own, and a plan does not change it.
pub(crate) fn no_placement(planned: &Allocation) -> Option<Box<RescheduleTracker>> {
    let tracker = planned.reschedule_tracker.as_ref();
    tracker
        .filter(|t| t.last_reschedule == NO_PLACEMENT)
        .cloned()
}

/// Plans waiting for the applier. See the module docs.
#[derive(Debug, Default)]
pub struct PlanQueue {
    /// (priority, oldest first): the heap's top is served next.
    order: BinaryHeap<(i64, Reverse<Ticket>)>,
    plans: HashMap<Ticket, PlanRequest>,
    next: u64,
}

impl PlanQueue {
    /// A new ticket, for a write that does not queue (never reused, also
    /// after [`Self::clear`]).
    pub fn ticket(&mut self) -> Ticket {
        self.next += 1;
        Ticket(self.next)
    }

    /// Queues `plan`; its ticket names it until its commit.
    pub fn push(&mut self, plan: PlanRequest) -> Ticket {
        let ticket = self.ticket();
        self.order.push((plan.priority, Reverse(ticket)));
        self.plans.insert(ticket, plan);
        ticket
    }

    /// The next plan: highest priority, then oldest.
    pub fn pop(&mut self) -> Option<(Ticket, PlanRequest)> {
        let (_, Reverse(ticket)) = self.order.pop()?;
        self.plans.remove(&ticket).map(|p| (ticket, p))
    }

    /// Plans waiting.
    #[must_use]
    pub fn len(&self) -> usize {
        self.plans.len()
    }

    /// Whether no plan waits.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.plans.is_empty()
    }

    /// Whether the plan of `ticket` waits here.
    #[must_use]
    pub fn contains(&self, ticket: Ticket) -> bool {
        self.plans.contains_key(&ticket)
    }

    /// Drops every waiting plan.
    pub fn clear(&mut self) {
        self.order.clear();
        self.plans.clear();
    }
}
