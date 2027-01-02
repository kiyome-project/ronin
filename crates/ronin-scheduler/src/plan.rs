//! What a scheduler run produces: the plan to write and the evaluation's
//! outcome (public `nomad eval status` and `nomad job plan` docs).
//!
//! The plan is ronin's own; the server (M7) turns it into allocations,
//! deployment changes and Raft writes. The outcome carries what the
//! evaluation reports: its status, failed placements per group
//! (`FailedTGAllocs`), unplaced allocations per group
//! (`QueuedAllocations`), the data for a blocked evaluation, and the
//! follow-up evaluations for delayed reschedules.

use indexmap::IndexMap;
use ronin_structs::{AllocListStub, AllocMetric, Allocation, PlanAnnotations};

use crate::reconcile::{Later, NewDeployment, Place, StopReason};
use crate::select::Placement;

/// An allocation to create.
#[derive(Debug, Clone, PartialEq)]
pub struct PlannedAlloc {
    /// What the reconciler asked for.
    pub place: Place,
    /// Where it goes and what it gets.
    pub placement: Placement,
    /// Its placement metrics (the allocation's `Metrics`).
    pub metric: AllocMetric,
    /// Whether the job's deployment tracks it.
    pub in_deployment: bool,
}

/// An allocation to stop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedStop {
    /// The allocation.
    pub alloc_id: String,
    /// Its node.
    pub node_id: String,
    /// Why.
    pub reason: StopReason,
    /// Whether its client status becomes `lost`.
    pub lost: bool,
    /// Its `DesiredDescription`.
    pub description: &'static str,
}

/// A follow-up evaluation, for allocations to look at later.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FollowUp {
    /// When it runs (Unix nanoseconds).
    pub at: i64,
    /// What it waits for.
    pub reason: Later,
    /// The allocations that wait for it.
    pub alloc_ids: Vec<String>,
}

/// What an evaluation changes.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Plan {
    /// The evaluation.
    pub eval_id: String,
    /// The evaluation's priority.
    pub priority: i64,
    /// The job version the plan was made for; `None` once the job is gone.
    pub job_version: Option<u64>,
    /// The job's `all_at_once`.
    pub all_at_once: bool,
    /// Allocations to stop.
    pub stop: Vec<PlannedStop>,
    /// Allocations to create.
    pub place: Vec<PlannedAlloc>,
    /// Allocations to update in place.
    pub in_place: Vec<String>,
    /// Allocations whose client status becomes `unknown`.
    pub disconnect: Vec<String>,
    /// Allocations that were `unknown` and whose client has reported them.
    pub reconnect: Vec<String>,
    /// Failed allocations that are due and whose replacement found no place.
    pub no_place: Vec<String>,
    /// A deployment to create.
    pub deployment: Option<NewDeployment>,
    /// A deployment to cancel.
    pub cancel_deployment: Option<String>,
    /// `job plan` annotations, when the evaluation asks for them.
    pub annotations: Option<PlanAnnotations>,
}

impl Plan {
    /// Whether the plan writes nothing (annotations are not written).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.stop.is_empty()
            && self.place.is_empty()
            && self.in_place.is_empty()
            && self.disconnect.is_empty()
            && self.reconnect.is_empty()
            && self.no_place.is_empty()
            && self.deployment.is_none()
            && self.cancel_deployment.is_none()
    }
}

/// An evaluation's status after a scheduler run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvalStatus {
    /// Done, failed placements or not.
    Complete,
    /// The scheduler could not run.
    Failed,
}

impl EvalStatus {
    /// The wire string.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Complete => "complete",
            Self::Failed => "failed",
        }
    }
}

/// What a blocked evaluation needs to know (plan Q23).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Blocked {
    /// `ClassEligibility`: computed class → whether a node of it passed
    /// the class checks of a failed group.
    pub class_eligibility: IndexMap<String, bool>,
    /// `EscapedComputedClass`: a failed group's constraints name unique
    /// node values.
    pub escaped_computed_class: bool,
}

/// What the evaluation reports.
#[derive(Debug, Clone, PartialEq)]
pub struct Outcome {
    /// Its status.
    pub status: EvalStatus,
    /// Its status description.
    pub status_description: String,
    /// `FailedTGAllocs`: the metrics of each group's failed placements.
    pub failed_tg_allocs: IndexMap<String, AllocMetric>,
    /// `QueuedAllocations`: unplaced allocations per group.
    pub queued: IndexMap<String, i64>,
    /// Set when placements failed: a blocked evaluation waits for capacity.
    pub blocked: Option<Blocked>,
    /// Follow-up evaluations, in time order.
    pub followups: Vec<FollowUp>,
    /// `PlanAnnotations`: what the run decided per group of the job
    /// (`DesiredTGUpdates`) and the allocations it preempts. An
    /// evaluation's completion carries them whether or not the plan was
    /// asked to be annotated (recorded: `events.json`, index 5).
    pub annotations: PlanAnnotations,
}

/// The `DesiredDescription` of a stopped allocation, as recorded
/// (`docs/protocol/scheduler.md`, "When an allocation ends or its node is
/// away"); the last one is ronin's own (provisional).
#[must_use]
pub fn stop_description(reason: StopReason) -> &'static str {
    match reason {
        StopReason::JobStopped
        | StopReason::Shrink
        | StopReason::ReconnectReplaced
        | StopReason::Canceled => "alloc not needed due to job update",
        StopReason::Destructive => "alloc is being updated due to job update",
        StopReason::Migrate => "alloc is being migrated",
        StopReason::Tainted => "alloc not needed as node is tainted",
        StopReason::Lost => "alloc is lost since its node is down",
        StopReason::ReconnectLoser => "alloc not needed due to disconnected client reconnect",
        StopReason::Failed => "",
        StopReason::Reschedule => "stopped to be rescheduled",
    }
}

/// `DesiredDescription` of an allocation that gives its room to the one with the ID
/// `by` (recorded).
#[must_use]
pub fn preempted_description(by: &str) -> String {
    format!("Preempted by alloc ID {by}")
}

/// `alloc` as an `AllocListStub` (`job plan`'s `PreemptedAllocs`), on the
/// node named `node_name`.
#[must_use]
pub fn alloc_stub(alloc: &Allocation, node_name: &str) -> AllocListStub {
    AllocListStub {
        id: alloc.id.clone(),
        eval_id: alloc.eval_id.clone(),
        name: alloc.name.clone(),
        namespace: alloc.namespace.clone(),
        node_id: alloc.node_id.clone(),
        node_name: node_name.to_owned(),
        job_id: alloc.job_id.clone(),
        job_type: alloc
            .job
            .as_ref()
            .map(|j| j.r#type.clone())
            .unwrap_or_default(),
        job_version: alloc.job.as_ref().map_or(0, |j| j.version),
        task_group: alloc.task_group.clone(),
        allocated_resources: alloc.allocated_resources.clone(),
        desired_status: alloc.desired_status.clone(),
        desired_description: alloc.desired_description.clone(),
        desired_transition: alloc.desired_transition.clone(),
        client_status: alloc.client_status.clone(),
        client_description: alloc.client_description.clone(),
        task_states: alloc.task_states.clone(),
        deployment_status: alloc.deployment_status.clone(),
        followup_eval_id: alloc.followup_eval_id.clone(),
        next_allocation: alloc.next_allocation.clone(),
        reschedule_tracker: alloc.reschedule_tracker.clone(),
        preempted_allocations: alloc.preempted_allocations.clone(),
        preempted_by_allocation: alloc.preempted_by_allocation.clone(),
        create_index: alloc.create_index,
        modify_index: alloc.modify_index,
        create_time: alloc.create_time,
        modify_time: alloc.modify_time,
    }
}
