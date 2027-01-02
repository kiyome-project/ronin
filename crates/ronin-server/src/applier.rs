//! The plan queue and the plan applier (spec 05 §3, STS-4; scheduler plan
//! Q36, Q37).
//!
//! Workers plan on snapshots without locks, so two plans can claim the
//! same room. The leader serves submitted plans from a [`PlanQueue`],
//! higher evaluation priority first, then in submission order, and
//! [`apply`] checks each against the latest state before it is committed:
//!
//! - a node that gets new allocations must exist, be `ready`, and take
//!   them next to its live allocations, without those the plan stops
//!   ([`node_takes`]); a node that fails loses all its new allocations,
//!   and the result names it with the reason and carries the state index
//!   as `refresh_index`, so the worker plans again on fresher state;
//! - with `all_at_once`, any rejection rejects the whole plan; otherwise
//!   the evictions of a rejected node's new allocations (preemption) are
//!   dropped with them, and the stops of failed allocations, which wait for
//!   their replacement;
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
//!   of allocations no longer meant to run. Eligibility and drains are not
//!   checked again.
//! - a job stopped since the plan was made gets no new allocations: each
//!   node that would get some is rejected with [`REJECT_JOB_STOPPED`], so
//!   the worker plans again and stops what runs.
//!
//! An allocation is new when its `CreateIndex` is 0: the FSM sets it when
//! the allocation is first committed.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};

use ronin_scheduler::alloc::{CLIENT_TERMINAL, is_live};
use ronin_scheduler::reschedule::NO_PLACEMENT;
use ronin_scheduler::verify::node_takes;
use ronin_state::State;
use ronin_structs::{Allocation, RescheduleTracker};
use serde::{Deserialize, Serialize};

use crate::commit::ALLOC_FAILED;
use crate::eval_writes::TRIGGER_PREEMPTION;
use crate::leader::NODE_READY;
use crate::plan_request::{CLIENT_LOST, CLIENT_UNKNOWN, DESIRED_RUN, PlanRequest};

/// Rejection reason: the node is not in the state.
pub const REJECT_NO_NODE: &str = "node not found";
/// Rejection reason: the node is not `ready`.
pub const REJECT_NOT_READY: &str = "node is not ready";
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
}

/// Checks `plan` against `state`. See the module docs.
#[must_use]
pub fn apply(state: &State, mut plan: PlanRequest) -> PlanResult {
    for list in plan.stop.values_mut() {
        *list = list.iter().filter_map(|a| rebase_stop(state, a)).collect();
    }
    for list in plan.upsert.values_mut() {
        *list = list
            .iter()
            .filter_map(|a| {
                if is_new(a) {
                    Some(a.clone())
                } else {
                    rebase_update(state, a)
                }
            })
            .collect();
    }
    let job_stopped = plan
        .job
        .as_ref()
        .and_then(|j| state.job(&j.namespace, &j.id))
        .is_some_and(|j| j.stop);
    let mut rejected = Vec::new();
    for (node_id, list) in &plan.upsert {
        let adding: Vec<&Allocation> = list.iter().filter(|a| is_new(a)).collect();
        if adding.is_empty() {
            continue;
        }
        let reason = match state.node(node_id) {
            _ if job_stopped => Some(REJECT_JOB_STOPPED.to_owned()),
            None => Some(REJECT_NO_NODE.to_owned()),
            Some(n) if n.status != NODE_READY => Some(REJECT_NOT_READY.to_owned()),
            Some(n) => {
                let stopping: HashSet<&str> = plan
                    .stop
                    .get(node_id)
                    .into_iter()
                    .flatten()
                    .map(|a| a.id.as_str())
                    .collect();
                let live: Vec<&Allocation> = state
                    .allocs_by_node(node_id)
                    .filter(|a| !stopping.contains(a.id.as_str()))
                    .map(AsRef::as_ref)
                    .collect();
                node_takes(n, &live, &adding).err()
            }
        };
        if let Some(reason) = reason {
            rejected.push((node_id.clone(), reason));
        }
    }
    if !rejected.is_empty() {
        if plan.all_at_once {
            plan.upsert.clear();
            plan.stop.clear();
            plan.deployment = None;
            plan.cancel_deployment = None;
            plan.evals.clear();
        } else {
            let mut dropped: HashSet<String> = HashSet::new();
            let mut unreplaced: HashSet<String> = HashSet::new();
            for (node_id, list) in &mut plan.upsert {
                if rejected.iter().any(|(n, _)| n == node_id) {
                    for a in list.iter().filter(|a| is_new(a)) {
                        dropped.insert(a.id.clone());
                        unreplaced.insert(a.previous_allocation.clone());
                    }
                    list.retain(|a| !is_new(a));
                }
            }
            // No eviction without its preemptor, no failed or migrating
            // allocation stopped without the replacement that had a place.
            let waits = |a: &Allocation| {
                let migrates = a.desired_transition.migrate == Some(true);
                (a.client_status == ALLOC_FAILED || migrates && a.client_status != CLIENT_LOST)
                    && unreplaced.contains(&a.id)
            };
            for list in plan.stop.values_mut() {
                list.retain(|a| !dropped.contains(&a.preempted_by_allocation) && !waits(a));
            }
        }
    }
    plan.stop.retain(|_, l| !l.is_empty());
    plan.upsert.retain(|_, l| !l.is_empty());
    keep_preemptions_in_step(&mut plan);
    let refresh_index = (!rejected.is_empty()).then(|| state.index());
    PlanResult {
        committed: plan,
        rejected,
        refresh_index,
        derived: false,
        away: false,
    }
}

/// Lets preemptors list, and victims' jobs be evaluated for, only the
/// evictions `plan` still commits.
fn keep_preemptions_in_step(plan: &mut PlanRequest) {
    let evictions: Vec<&Allocation> = plan
        .stop
        .values()
        .flatten()
        .filter(|a| !a.preempted_by_allocation.is_empty())
        .collect();
    for a in plan.upsert.values_mut().flatten() {
        if let Some(victims) = &mut a.preempted_allocations {
            victims.retain(|v| {
                evictions
                    .iter()
                    .any(|e| &e.id == v && e.preempted_by_allocation == a.id)
            });
            if victims.is_empty() {
                a.preempted_allocations = None;
            }
        }
    }
    plan.evals.retain(|e| {
        e.triggered_by != TRIGGER_PREEMPTION
            || evictions
                .iter()
                .any(|v| v.namespace == e.namespace && v.job_id == e.job_id)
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
/// meant to run.
fn rebase_update(state: &State, planned: &Allocation) -> Option<Allocation> {
    let current = state.alloc(&planned.id)?;
    if current.desired_status != DESIRED_RUN {
        return None;
    }
    let mut a = (**current).clone();
    if planned.job.is_some() {
        a.job.clone_from(&planned.job);
    }
    if planned.client_status == CLIENT_UNKNOWN && is_live(current) {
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
