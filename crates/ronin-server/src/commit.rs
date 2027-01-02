//! What a write does to the state (spec 05 §2; jobs HTTP API plan Q23,
//! Task 18).
//!
//! Each [`Write`] is applied by [`apply`], a pure function over a state
//! transaction at the write's Raft index. The local log applies writes
//! with it today; the FSM handlers call the same function once the FSM
//! message types are documented (FSM-1). [`report`] then tells the leader
//! what was committed.
//!
//! Index stamping (from the recordings, plan Q23): every object a write
//! creates or changes gets `ModifyIndex` = the write's index; a new one
//! also gets `CreateIndex`. An allocation's `AllocModifyIndex` is set on
//! creation, with all that a plan writes of it but the link to its
//! replacement, and whenever its desired status, description or transition
//! changes; client updates leave it.
//!
//! An allocation that ended on its client stays so: nothing writes another
//! client status over `complete` or `failed`, and only its client one over
//! `lost`.

use std::sync::Arc;

use indexmap::IndexMap;
use kiyome_core::IdGen;
use ronin_jobspec::validate::multierror_texts;
use ronin_scheduler::alloc::{CLIENT_TERMINAL, is_live, unix_nanos};
use ronin_scheduler::diff::same_job;
use ronin_scheduler::reconcile::DEPLOYMENT_TERMINAL;
use ronin_scheduler::reschedule::{Policy, Reschedule, decide, has_attempt};
use ronin_state::{Object, State, Table, Txn};
use ronin_structs::go::{Bytes, GoTime};
use ronin_structs::secret::{Secret, SecretBytes};
use ronin_structs::{
    AllocDeploymentStatus, AllocNetworkStatus, AllocState, Allocation, Deployment, DeploymentState,
    DrainMetadata, DrainSpec, DrainStrategy, Evaluation, Job, JobSubmission, Namespace, Node,
    NodeEvent, NodePool, SchedulerConfiguration, TaskState,
};
use serde::{Deserialize, Serialize};

use crate::Leader;
use crate::applier::{self, PlanResult, Ticket, no_placement};
use crate::deployments::{
    DEPLOYMENT_RUNNING, DeploymentWrites, Promotion, canary, health, rolling_back,
};
use crate::dispatch::{DispatchRequest, dispatched_child};
use crate::drainer::DrainWrites;
use crate::eval_writes::EvalWrites;
use crate::eval_writes::{
    TRIGGER_ALLOC_FAILURE, TRIGGER_ALLOC_STOP, TRIGGER_JOB_DEREGISTER, TRIGGER_JOB_REGISTER,
    TRIGGER_JOB_SCALING, TRIGGER_MAX_DISCONNECT_TIMEOUT, TRIGGER_PERIODIC_JOB, TRIGGER_RECONNECT,
};
use crate::gc::{GcPlan, eval_terminal};
use crate::heartbeat::{Expired, missed_heartbeat};
use crate::identities;
use crate::leader::{EVAL_COMPLETE, EVAL_PENDING, NODE_ELIGIBLE, Outbox};
use crate::namespaces;
use crate::node_pools;
use crate::nodes::{self, NodeChanges};
use crate::periodic::Launch;
use crate::plan_request::{CLIENT_LOST, CLIENT_UNKNOWN, DESIRED_RUN};
use crate::summary::{
    JOB_DEAD, JOB_PENDING, is_parent, job_status, reconcile, refresh, refresh_summary,
    status_after_eval_delete, write_status,
};
use crate::variables;
pub use crate::variables::{VarConflict, VarOp};
use ronin_structs::autopilot::AutopilotConfig;
use ronin_structs::variable::Items;

/// Client status of an allocation whose tasks have all ended well.
pub(crate) const ALLOC_COMPLETE: &str = "complete";
/// Client status of a failed allocation.
pub(crate) const ALLOC_FAILED: &str = "failed";
/// Evaluation status: replaced by a newer one of its job.
pub const EVAL_CANCELED: &str = "canceled";
/// Evaluation status: could not be processed.
pub const EVAL_FAILED: &str = "failed";
/// Deployment status of a cancelled deployment (as the scheduler's
/// terminal statuses spell it).
pub const DEPLOYMENT_CANCELLED: &str = "cancelled";
/// Description of a deployment the scheduler cancelled while its job
/// runs (provisional; scheduler plan Q41).
pub const DESC_DEPLOYMENT_CANCELLED: &str = "Cancelled by the scheduler";
/// Description of a deployment the scheduler cancelled because its job is
/// stopped (recorded: `events.toml` step `from-stop`, `snapshot.toml`) or
/// gone (provisional).
pub const DESC_DEPLOYMENT_JOB_STOPPED: &str = "Cancelled because job is stopped";

/// How many versions of a job are kept: a write that adds one deletes the
/// oldest beyond these, with their submissions (the server configuration
/// docs' `job_tracked_versions` default; recorded, plan Q125).
pub const JOB_TRACKED_VERSIONS: usize = 6;

/// The source sent with a registration (plan Q124).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Submission {
    /// None sent: a new version carries the previous version's forward.
    Carried,
    /// One within the limit; the commit sets its `JobID`, `Namespace`,
    /// `Version` and `JobModifyIndex`.
    Sent(Box<JobSubmission>),
    /// One over the limit, discarded: a new version has none (provisional).
    Discarded,
}

/// One write: the unit the log applies at one index.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Write {
    /// An applied plan.
    Plan(Ticket, PlanResult),
    /// A scheduler run's evaluation writes.
    Evals(Ticket, EvalWrites),
    /// Blocked evaluations replaced by a newer one: written as canceled,
    /// with [`desc_duplicate`].
    Cancel(Vec<Arc<Evaluation>>),
    /// Evaluations that reached the delivery limit: written as failed.
    Failed(Vec<Arc<Evaluation>>),
    /// Expired node timers: the nodes go down or disconnect, without
    /// evaluations: in old logs, now [`Write::NodesExpired`].
    Expired(Vec<Expired>),
    /// Drain migrations and completed drains.
    Drain(DrainWrites),
    /// Periodic child jobs, each with its evaluation's ID. A launch whose
    /// parent was stopped or purged in the meantime is skipped.
    Launches(Vec<(Launch, String)>),
    /// A forced periodic launch (plan Q44), with its evaluation's ID: as a
    /// launch, but a stopped or purged parent refuses the write.
    Forced {
        /// The launch.
        launch: Launch,
        /// The evaluation's ID.
        eval_id: String,
    },
    /// Objects to delete: one part of a collection ([`GcPlan::parts`]).
    Gc(GcPlan),
    /// Deployment changes.
    Deployments(DeploymentWrites),
    /// A job registration, with its evaluation's ID (none for periodic and
    /// parameterized parents).
    Register {
        /// The canonicalized, validated job.
        job: Box<Job>,
        /// The evaluation's ID.
        eval_id: Option<String>,
        /// The submitted source (plan Q124).
        submission: Submission,
    },
    /// A node written as it is: in old logs and in tests, which have no
    /// client.
    UpsertNode(Box<Node>),
    /// A job stop, or with `purge` its removal (plan Q25), with its
    /// evaluation's ID.
    Deregister {
        /// The job's namespace.
        namespace: String,
        /// The job's ID.
        job_id: String,
        /// Whether to delete the job instead of stopping it.
        purge: bool,
        /// The evaluation's ID.
        eval_id: String,
    },
    /// A namespace, created or replaced (plan Q81).
    UpsertNamespace(Box<Namespace>),
    /// A variable's items written, or its lock set (plan Q88–Q90); `cas`
    /// is checked in the write.
    SetVariable {
        /// Its namespace.
        namespace: String,
        /// Its path.
        path: String,
        /// The items to write.
        items: Items,
        /// The `ModifyIndex` the writer saw (0: none), if it checks.
        cas: Option<u64>,
        /// What the write does.
        op: VarOp,
    },
    /// The scheduler configuration, replaced whole unless `cas` names
    /// another `ModifyIndex` (plan Q95).
    SchedulerConfig {
        /// The new configuration.
        config: Box<SchedulerConfiguration>,
        /// The `ModifyIndex` the writer saw, if it checks.
        cas: Option<u64>,
    },
    /// The autopilot configuration, replaced whole unless `cas` names
    /// another `ModifyIndex` (plan Q104).
    AutopilotConfig {
        /// The new configuration.
        config: Box<AutopilotConfig>,
        /// The `ModifyIndex` the writer saw, if it checks.
        cas: Option<u64>,
    },
    /// Lapsed variable locks, each cleared if still held (plan Q90).
    LapseLocks(Vec<variables::LockLapse>),
    /// A variable's deletion (plan Q89); a missing one deletes nothing.
    DeleteVariable {
        /// Its namespace.
        namespace: String,
        /// Its path.
        path: String,
        /// The `ModifyIndex` the writer saw, if it checks.
        cas: Option<u64>,
    },
    /// A namespace's deletion, refused for `default` or while non-terminal
    /// jobs use it (plan Q82).
    DeleteNamespace {
        /// The namespace.
        name: String,
        /// The agent's region.
        region: String,
    },
    /// A node pool, created or replaced (plan Q73).
    UpsertNodePool(Box<NodePool>),
    /// A node pool's deletion, refused while jobs or nodes use it; the
    /// region names the agent's in the refusal (plan Q73).
    DeleteNodePool {
        /// The pool.
        name: String,
        /// The agent's region.
        region: String,
    },
    /// A node's drain set or cancelled, and its eligibility restored with
    /// `mark_eligible` (plan Q74).
    NodeDrain {
        /// The node.
        node_id: String,
        /// The drain to set; `None` cancels one.
        strategy: Option<DrainSpec>,
        /// Make the node eligible.
        mark_eligible: bool,
        /// The drain's metadata.
        meta: Option<IndexMap<String, String>>,
        /// What the IDs of the evaluations are made of, if it makes the node eligible
        /// again. `None` in the entries of earlier builds, which wrote these evaluations
        /// on their own.
        #[serde(default)]
        seed: Option<String>,
    },
    /// A node's purge: it is deleted, its live allocations lost (plan Q77), and the jobs
    /// are evaluated that a node which goes `down` evaluates.
    NodePurge {
        /// The node.
        node_id: String,
        /// As in [`Write::NodeDrain`].
        #[serde(default)]
        seed: Option<String>,
    },
    /// Evaluations, written as they are: those of a node that is evaluated by hand
    /// ([`nodes::evaluated`]), and from older leaders the follow-ups of a node write.
    Evaluations(Vec<Arc<Evaluation>>),
    /// A node's scheduling eligibility (plan Q27).
    Eligibility {
        /// The node's ID.
        node_id: String,
        /// `eligible` or `ineligible`.
        eligibility: String,
        /// As in [`Write::NodeDrain`].
        #[serde(default)]
        seed: Option<String>,
    },
    /// An allocation stop (plan Q28), with its evaluation's ID.
    StopAlloc {
        /// The allocation's ID.
        alloc_id: String,
        /// The evaluation's ID.
        eval_id: String,
    },
    /// A new evaluation of a job (plan Q26).
    Evaluate {
        /// The job's namespace.
        namespace: String,
        /// The job's ID.
        job_id: String,
        /// The evaluation's ID.
        eval_id: String,
        /// Whether the job's failed allocations are rescheduled now.
        force_reschedule: bool,
    },
    /// A revert to an earlier version (plan Q39), with its evaluation's ID
    /// (unused for periodic and parameterized parents).
    Revert {
        /// The job's namespace.
        namespace: String,
        /// The job's ID.
        job_id: String,
        /// The version to revert to.
        target: VersionRef,
        /// The version the job must be at, if any.
        enforce_prior: Option<u64>,
        /// The evaluation's ID.
        eval_id: String,
    },
    /// A task group's new count (plan Q42): the job as a new version, even
    /// when the count is unchanged, without an evaluation. A scale is three
    /// writes, the job, then its [`Write::ScalingEval`], then its
    /// [`Write::ScalingEvent`] (recorded `backlog` `scale-same`,
    /// `scale-two`; plan Q134).
    Scale {
        /// The job's namespace.
        namespace: String,
        /// The job's ID.
        job_id: String,
        /// The task group.
        group: String,
        /// Its new count.
        count: i64,
        /// The `JobModifyIndex` the job must have, if any.
        enforce_index: Option<u64>,
    },
    /// A scale's `job-scaling` evaluation of the job as stored, naming its
    /// `JobModifyIndex`; none for a periodic or parameterized parent, or a
    /// job gone meanwhile (plan Q134).
    ScalingEval {
        /// The job's namespace.
        namespace: String,
        /// The job's ID.
        job_id: String,
        /// The evaluation's ID.
        eval_id: String,
    },
    /// A scale's scaling event, which ronin does not store (plan Q42): the
    /// write writes nothing and takes the index the answer names (plan
    /// Q134).
    ScalingEvent {
        /// The job's namespace.
        namespace: String,
        /// The job's ID.
        job_id: String,
    },
    /// A dispatch of a parameterized job (plan Q45), with its evaluation's
    /// ID. The child is derived from the stored parent in the write
    /// ([`crate::dispatch::dispatched_child`]), and a child with the same
    /// non-empty idempotency token is a [`CommitError::Duplicate`].
    Dispatch {
        /// The parent's namespace.
        namespace: String,
        /// The parent's ID.
        parent_id: String,
        /// The dispatch.
        request: DispatchRequest,
        /// The dispatch's time, in Unix seconds (in the child's ID).
        now_unix: i64,
        /// The child ID's suffix.
        suffix: String,
        /// The evaluation's ID.
        eval_id: String,
    },
    /// Every job's summary recomputed and written, without the jobs (plan
    /// Q127).
    ReconcileSummaries,
    /// Evaluations deleted, without their allocations. By ID it is refused
    /// with [`CommitError::NotFound`] when one is missing, and then none
    /// is deleted; by filter a missing one is skipped (provisional; plan
    /// Q128). By ID it moves the evaluations' index and refreshes the
    /// status of their jobs; by filter it moves neither (observed on the
    /// 2.0.7 reference, 2026-12-19 — `docs/protocol/http-api.md`
    /// (`DELETE /v1/evaluations`)).
    DeleteEvals {
        /// The evaluations' IDs.
        ids: Vec<String>,
        /// Whether a filter chose them.
        by_filter: bool,
    },
    /// A version's stability (plan Q40).
    Stability {
        /// The job's namespace.
        namespace: String,
        /// The job's ID.
        job_id: String,
        /// The version.
        version: u64,
        /// Whether it is stable.
        stable: bool,
    },
    /// An applied plan as the outbox writes it: an update without a job has
    /// the plan's, a stop the one in the state (raft liveness plan Q5). Those in
    /// the state have only what the plan changes of them, and all else from it;
    /// until 2027-01-01 they were whole.
    PlanJobOnce(Ticket, PlanResult),
    /// A client registers its node ([`nodes::merge`]).
    RegisterNode {
        /// What the client sent, with the class that the leader computed.
        node: Box<Node>,
        /// Whether the node's pool is created if it is missing by then.
        create_pool: bool,
        /// For the IDs of its evaluations ([`NodeChanges`]);
        /// without one it makes none.
        #[serde(default)]
        seed: Option<String>,
        /// The ID of the key that signs the identity in the answer; empty if
        /// there is none.
        #[serde(default)]
        signing_key_id: String,
        /// As in [`Write::NodesExpired`].
        #[serde(default)]
        away: bool,
        /// Whether nodes register, go and return as the reference was recorded (module
        /// docs of [`entry`](crate::raft::entry)). False in the entries of earlier builds.
        #[serde(default)]
        recorded: bool,
    },
    /// Expired node timers: the nodes go down or disconnect, and the jobs that
    /// they run are evaluated.
    NodesExpired {
        /// The timers.
        expired: Vec<Expired>,
        /// For the IDs of the evaluations.
        seed: String,
        /// Whether the entry has the meaning of this build, in which each
        /// allocation waits for a client that is away for as long as it says itself
        /// (module docs of [`entry`](crate::raft::entry)). False in the entries of
        /// earlier builds, which apply as they did there.
        #[serde(default)]
        away: bool,
        /// As in [`Write::RegisterNode`].
        #[serde(default)]
        recorded: bool,
    },
    /// A client's status of its node, which changes nothing else of it but the
    /// key of its identity.
    NodeStatus {
        /// The node.
        node_id: String,
        /// Its secret, as the leader knew it.
        secret: Secret,
        /// The status.
        status: String,
        /// For the IDs of the evaluations.
        seed: String,
        /// As in [`Write::RegisterNode`].
        #[serde(default)]
        signing_key_id: String,
        /// As in [`Write::NodesExpired`].
        #[serde(default)]
        away: bool,
        /// As in [`Write::RegisterNode`].
        #[serde(default)]
        recorded: bool,
    },
    /// What a client reports of its node's allocations. An entry for one that is
    /// unknown, of another node, or ended otherwise, is left out.
    ClientUpdates {
        /// The node.
        node_id: String,
        /// The reports, in the client's order.
        updates: Vec<ClientUpdate>,
        /// For the IDs of the evaluations.
        seed: String,
        /// As [`PlanResult::derived`]: here the counts.
        #[serde(default)]
        derived: bool,
        /// As [`DeploymentWrites::progress`].
        #[serde(default)]
        progress: bool,
        /// As in [`Write::NodesExpired`].
        #[serde(default)]
        away: bool,
    },
    /// The private key that signs the group's identities, as PKCS#8. The first
    /// one applied counts; a later one changes nothing (ADR-0018).
    SigningKey(SecretBytes),
}

/// What a client says of one allocation: all that a report changes of it.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ClientUpdate {
    /// The allocation's ID.
    pub id: String,
    /// Its client status.
    pub client_status: String,
    /// The client's words for it.
    pub client_description: String,
    /// The state of each of its tasks.
    pub task_states: Option<IndexMap<String, Option<TaskState>>>,
    /// Its network.
    pub network_status: Option<Box<AllocNetworkStatus>>,
    /// Its health in its deployment, once the client knows it.
    pub health: Option<ClientHealth>,
}

/// The health of an allocation, as its client judged it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientHealth {
    /// Whether it is healthy.
    pub healthy: bool,
    /// When that was known.
    pub timestamp: GoTime,
}

/// A job version, by number or by its tag's name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum VersionRef {
    /// The version with this number.
    Number(u64),
    /// The version whose `VersionTag.Name` is this.
    Tag(String),
}

/// What a write changed, for [`report`].
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Applied {
    /// The leader's tickets this write commits.
    pub tickets: Vec<Ticket>,
    /// The nodes that did not take the new allocations of the plan, and why.
    pub refused: Vec<(String, String)>,
    /// Evaluations written.
    pub evals: Vec<Arc<Evaluation>>,
    /// Jobs written, and the stored job of a registration that changed
    /// nothing (its answer names its `ModifyIndex`; plan Q134).
    pub jobs: Vec<Arc<Job>>,
    /// Jobs removed, as `(namespace, id)`.
    pub removed_jobs: Vec<(String, String)>,
    /// Nodes written.
    pub nodes: Vec<Arc<Node>>,
    /// Nodes the write deleted (purged, or collected): the leader forgets
    /// them (plan Q77).
    pub removed_nodes: Vec<String>,
    /// Evaluations deleted: the leader drops them (plan Q128).
    pub removed_evals: Vec<String>,
    /// The computed classes of the nodes on which an allocation ended or was
    /// stopped, each once: they may have room.
    pub freed: Vec<String>,
    /// The variable written.
    pub variable: Option<Arc<ronin_structs::variable::Variable>>,
    /// Whether a scheduler configuration write replaced it (`Some(false)`:
    /// its `cas` did not match), or the changes of deployments were all in
    /// time (`Some(false)`: one came too late and was left out).
    pub updated: Option<bool>,
}

/// A periodic parent is not evaluated: its children are (provisional
/// text).
pub const ERR_EVALUATE_PERIODIC: &str = "can't evaluate periodic job";
/// A parameterized parent is not evaluated: its dispatched children are
/// (provisional text).
pub const ERR_EVALUATE_PARAMETERIZED: &str = "can't evaluate parameterized job";

/// A forced launch whose parent stopped before its write (the text of
/// `ForceError::Stopped`).
pub const ERR_PARENT_STOPPED: &str = "job is stopped";

/// What a missing job version is called in a 404 (`job version not found`,
/// provisional, plan Q39).
pub const WHAT_JOB_VERSION: &str = "job version";
/// 400: `EnforcePriorVersion` differs from the current version (provisional
/// text, plan Q39).
pub const ERR_REVERT_PRIOR: &str = "current job version does not match EnforcePriorVersion";
/// 400: the revert target is the current version (provisional text, plan
/// Q39).
pub const ERR_REVERT_CURRENT: &str = "can't revert to the current job version";

/// 400: the job has no such task group (provisional text, plan Q42).
pub const ERR_SCALE_NO_SUCH_GROUP: &str = "task group not found in job";
/// 400: the job has an active deployment (the docs' 400; provisional text,
/// plan Q42).
pub const ERR_SCALE_DEPLOYMENT: &str = "job scaling blocked due to active deployment";
/// 400: the count is outside the group's scaling policy (provisional text,
/// plan Q42).
pub const ERR_SCALE_BOUNDS: &str = "count is outside the scaling policy's bounds";
/// 400: `EnforceIndex` with another `JobModifyIndex` (provisional text,
/// plan Q42).
pub const ERR_SCALE_INDEX: &str = "job modify index does not match";

/// Why a write could not be applied.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CommitError {
    /// The write is not allowed, for this reason.
    #[error("{0}")]
    Refused(&'static str),
    /// The request does not fit the state, for this reason (a client
    /// error, plan Q47).
    #[error("{0}")]
    Rejected(String),
    /// The request failed for this reason (a server error with its text).
    #[error("{0}")]
    Failed(String),
    /// A dispatch whose idempotency token an existing child carries: that
    /// child (plan Q45).
    #[error("job {id} was already dispatched")]
    Duplicate {
        /// The existing child's ID.
        id: String,
        /// Its `CreateIndex`.
        create_index: u64,
    },
    /// A variable write refused by its check-and-set or its lock (plan
    /// Q89, Q90); the route answers 409 with the variable it names.
    #[error("variable conflict")]
    Variable(Box<VarConflict>),
    /// The write names an object the state does not have.
    #[error("{what} {id} not found")]
    NotFound {
        /// The kind of object.
        what: &'static str,
        /// Its ID.
        id: String,
    },
}

/// Applies `write` to `txn` at its index, at `now` (Unix nanoseconds).
///
/// # Errors
/// [`CommitError`] when the write cannot be applied; the transaction must
/// then not be committed.
#[allow(clippy::too_many_lines, reason = "one arm per kind of write")]
pub fn apply(txn: &mut Txn<'_>, write: Write, now: i64) -> Result<Applied, CommitError> {
    let index = txn.index();
    // The state before the write: the parents of jobs it removes.
    let before = txn.state().clone();
    let mut applied = Applied::default();
    let mut allocs_written: Vec<(String, String)> = Vec::new();
    let of_nodes = matches!(
        write,
        Write::NodesExpired { .. } | Write::NodeStatus { .. } | Write::RegisterNode { .. }
    );
    // The only writes that place allocations or change their health.
    let (derived, progress) = match &write {
        Write::Plan(_, result) | Write::PlanJobOnce(_, result) => (result.derived, result.checked),
        Write::Deployments(writes) => (writes.derived, writes.progress),
        Write::ClientUpdates {
            derived, progress, ..
        } => (*derived, *progress),
        _ => (false, false),
    };
    match write {
        Write::Plan(ticket, result) => {
            plan(txn, result, now, &mut applied, &mut allocs_written);
            applied.tickets.push(ticket);
        }
        Write::PlanJobOnce(ticket, result) => {
            let result = with_its_jobs(txn.state(), result);
            plan(txn, result, now, &mut applied, &mut allocs_written);
            applied.tickets.push(ticket);
        }
        Write::Evals(ticket, writes) => {
            // The created (or canceled) evaluations first, as recorded
            // (`events.json`, index 30; jobs HTTP API plan Q117).
            // One the state has ended meanwhile is skipped: a stale
            // blocked one a newer blocked one replaced keeps that first
            // cancel, its description, and is written once.
            // An evaluation deleted meanwhile (plan Q128) is not written
            // back: neither the run's own nor a stale blocked one it
            // cancels. Its new follow-ups are written.
            let state = txn.state();
            let created = writes
                .create
                .into_iter()
                .filter(|e| {
                    !ended(state, &e.id) && (e.status != EVAL_CANCELED || !deleted(state, &e.id))
                })
                .collect::<Vec<_>>();
            let update = writes.update.filter(|e| !deleted(state, &e.id));
            for e in created.into_iter().chain(update) {
                applied.evals.push(eval(txn, e));
            }
            applied.tickets.push(ticket);
        }
        Write::Cancel(evals) => {
            let ended = end(txn, &evals, EVAL_CANCELED, now, |e| {
                e.status_description = desc_duplicate(&e.job_id);
            });
            applied.evals.extend(ended);
        }
        Write::Failed(evals) => {
            let ended = end(txn, &evals, EVAL_FAILED, now, |_| {});
            applied.evals.extend(ended);
        }
        Write::Expired(expired) => expire(txn, &expired, None, now, &mut applied),
        Write::NodesExpired {
            expired,
            seed,
            away,
            recorded,
        } => {
            let changes = NodeChanges::new(&seed, away, recorded);
            expire(txn, &expired, Some(changes), now, &mut applied);
        }
        Write::NodeStatus {
            node_id,
            secret,
            status,
            seed,
            signing_key_id,
            away,
            recorded,
        } => {
            let before = nodes::known(txn.state(), &node_id, &secret)?.clone();
            let status = if away {
                nodes::next_status(txn.state(), &before, &status, now)
            } else {
                &status
            };
            let mut after = with_status(before.clone(), status, now);
            if recorded && before.status == NODE_STATUS_DOWN {
                cluster_event(txn.index(), &mut after, EVENT_BACK, now);
            }
            let after = nodes::with_key(after, signing_key_id);
            let node = node(txn, after);
            let mut changes = NodeChanges::new(&seed, away, recorded);
            node_evals(txn, Some(&before), &node, &mut changes, now, &mut applied);
            applied.nodes.push(node);
        }
        Write::ClientUpdates {
            node_id,
            updates,
            seed,
            derived: _,
            progress: _,
            away,
        } => client_updates(
            txn,
            (&node_id, &seed, away),
            updates,
            now,
            &mut applied,
            &mut allocs_written,
        )?,
        Write::SigningKey(key) => txn.set_missing_signing_key(key),
        Write::Drain(drain) => drains(txn, drain, now, &mut applied, &mut allocs_written),
        Write::Launches(launches) => {
            for (launch, eval_id) in launches {
                if launch_parent(txn, &launch).is_ok() {
                    launch_child(txn, &launch, eval_id, now, &mut applied);
                }
            }
        }
        Write::Forced { launch, eval_id } => {
            launch_parent(txn, &launch)?;
            launch_child(txn, &launch, eval_id, now, &mut applied);
        }
        Write::Gc(plan) => collect(txn, &plan, &mut applied, &mut allocs_written),
        Write::ReconcileSummaries => reconcile(txn),
        Write::DeleteEvals { ids, by_filter } => {
            delete_evals(txn, &ids, by_filter, &mut applied)?;
        }
        Write::Deployments(writes) => {
            deployments(txn, writes, now, &mut applied, &mut allocs_written);
        }
        Write::UpsertNode(n) => {
            ensure_pool(txn, &n.node_pool);
            applied.nodes.push(node(txn, *n));
        }
        Write::RegisterNode {
            node,
            create_pool,
            seed,
            signing_key_id,
            away,
            recorded,
        } => {
            let before = txn.state().node(&node.id).cloned();
            let node = {
                let says = (!recorded).then(|| node.status.clone());
                register_node(txn, *node, create_pool, signing_key_id, says, now)?
            };
            if let Some(seed) = seed {
                let mut changes = NodeChanges::new(&seed, away, recorded);
                node_evals(
                    txn,
                    before.as_deref(),
                    &node,
                    &mut changes,
                    now,
                    &mut applied,
                );
            }
            applied.nodes.push(node);
        }
        Write::Register {
            job,
            eval_id,
            submission,
        } => {
            check_job_home(txn.state(), &job)?;
            let source = Source::Sent(submission);
            let r = Registration::new(*job, eval_id, TRIGGER_JOB_REGISTER, source);
            register(txn, r, now, &mut applied);
        }
        Write::Deregister {
            namespace,
            job_id,
            purge,
            eval_id,
        } => deregister(
            txn,
            (&namespace, &job_id),
            purge,
            eval_id,
            now,
            &mut applied,
        )?,
        Write::Evaluate {
            namespace,
            job_id,
            eval_id,
            force_reschedule,
        } => {
            let e = evaluate(
                txn,
                (&namespace, &job_id),
                force_reschedule,
                &mut applied,
                &mut allocs_written,
            )?;
            // It names the job's last change, its status's included
            // (recorded: `events.json` index 8, `evaluations.json`).
            let e = Evaluation {
                job_modify_index: e.modify_index,
                ..job_eval(eval_id, &e, TRIGGER_JOB_REGISTER, now)
            };
            applied.evals.push(eval(txn, e));
        }
        Write::UpsertNodePool(pool) => upsert_node_pool(txn, *pool)?,
        Write::UpsertNamespace(ns) => upsert_namespace(txn, *ns)?,
        Write::DeleteNamespace { name, region } => delete_namespace(txn, &name, &region)?,
        Write::NodeDrain {
            node_id,
            strategy,
            mark_eligible,
            meta,
            seed,
        } => {
            let was = is_eligible(txn.state(), &node_id);
            let node = set_drain(txn, node_id, strategy, mark_eligible, meta, now)?;
            eligible_evals(txn, was, &node, seed, now, &mut applied);
            applied.nodes.push(node);
        }
        Write::NodePurge { node_id, seed } => {
            let evals = seed.zip(txn.state().node(&node_id)).map(|(seed, node)| {
                let mut changes = NodeChanges::new(&seed, true, true);
                changes.whatever_changed(txn.state(), node, true, txn.index())
            });
            purge_node(txn, node_id, &mut applied, &mut allocs_written)?;
            new_evals(txn, evals.unwrap_or_default(), now, &mut applied);
        }
        Write::Evaluations(evals) => {
            for e in evals {
                applied.evals.push(eval(txn, e.as_ref().clone()));
            }
        }
        Write::DeleteNodePool { name, region } => delete_node_pool(txn, &name, &region)?,
        Write::SetVariable {
            namespace,
            path,
            items,
            cas,
            op,
        } => {
            let set = variables::Set {
                namespace,
                path,
                items,
                cas,
                op,
            };
            applied.variable = Some(variables::set(txn, set, now)?);
        }
        Write::DeleteVariable {
            namespace,
            path,
            cas,
        } => variables::delete(txn, &namespace, &path, cas)?,
        Write::LapseLocks(lapses) => variables::lapse(txn, lapses),
        Write::SchedulerConfig { config, cas } => {
            applied.updated = Some(set_scheduler_config(txn, *config, cas));
        }
        Write::AutopilotConfig { config, cas } => {
            applied.updated = Some(set_autopilot_config(txn, *config, cas));
        }
        Write::Eligibility {
            node_id,
            eligibility,
            seed,
        } => {
            let was = is_eligible(txn.state(), &node_id);
            let node = set_eligibility(txn, node_id, eligibility)?;
            eligible_evals(txn, was, &node, seed, now, &mut applied);
            applied.nodes.push(node);
        }
        Write::Revert {
            namespace,
            job_id,
            target,
            enforce_prior,
            eval_id,
        } => revert_job(
            txn,
            (&namespace, &job_id),
            &target,
            enforce_prior,
            eval_id,
            now,
            &mut applied,
        )?,
        Write::Scale {
            namespace,
            job_id,
            group,
            count,
            enforce_index,
        } => {
            let mut job = scaled(txn, (&namespace, &job_id), &group, count, enforce_index)?;
            job.version += 1;
            let source = Source::Sent(Submission::Carried);
            applied.jobs.push(register_job(txn, job, source, now));
        }
        Write::ScalingEval {
            namespace,
            job_id,
            eval_id,
        } => {
            // A separate log write: a registration since the scale makes
            // it name the newer job's JobModifyIndex, as separate Raft
            // entries would.
            let job = txn.state().job(&namespace, &job_id).cloned();
            if let Some(job) = job.filter(|j| !is_parent(j)) {
                let e = job_eval(eval_id, &job, TRIGGER_JOB_SCALING, now);
                applied.evals.push(eval(txn, e));
            }
        }
        Write::ScalingEvent { .. } => {}
        Write::Dispatch {
            namespace,
            parent_id,
            request,
            now_unix,
            suffix,
            eval_id,
        } => {
            let child = dispatchable(txn, (&namespace, &parent_id), &request, now_unix, &suffix)?;
            // A dispatched child is a new job: it has no source (plan Q124).
            let source = Source::Sent(Submission::Carried);
            let r = Registration::new(child, Some(eval_id), TRIGGER_JOB_REGISTER, source);
            register(txn, r, now, &mut applied);
        }
        Write::Stability {
            namespace,
            job_id,
            version,
            stable,
        } => stability(txn, (&namespace, &job_id), version, stable, &mut applied)?,
        Write::StopAlloc { alloc_id, eval_id } => {
            let job = stop_alloc(txn, alloc_id, &mut applied, &mut allocs_written)?;
            let e = job_eval(eval_id, &job, TRIGGER_ALLOC_STOP, now);
            applied.evals.push(eval(txn, e));
        }
    }
    debug_assert_eq!(txn.index(), index);
    if derived {
        count(txn, &before, now, progress);
    }
    refresh_touched(txn, &before, allocs_written, of_nodes, &mut applied);
    Ok(applied)
}

/// Refreshes every job whose allocations or evaluations changed, its
/// summary and status (plan Q29, Q119), then their parents, whose Children
/// count the refreshed statuses; `before` is the state before the write,
/// for the parents of removed jobs. Of a change `of_nodes` only the jobs whose
/// status it changes, or that have no summary: a new evaluation changes nothing
/// else in one, and to find that out takes all evaluations of the job.
fn refresh_touched(
    txn: &mut Txn<'_>,
    before: &State,
    allocs_written: Vec<(String, String)>,
    of_nodes: bool,
    applied: &mut Applied,
) {
    let mut touched: Vec<(String, String)> = applied
        .evals
        .iter()
        .map(|e| (e.namespace.clone(), e.job_id.clone()))
        .chain(allocs_written)
        .chain(
            applied
                .jobs
                .iter()
                .map(|j| (j.namespace.clone(), j.id.clone())),
        )
        .collect();
    touched.sort();
    touched.dedup();
    touched.retain(|(namespace, id)| {
        let state = txn.state();
        let same = |job: &Arc<Job>| job.status == job_status(state, job);
        !of_nodes
            || state.job_summary(namespace, id).is_none()
            || !state.job(namespace, id).is_some_and(same)
    });
    refresh_all(txn, &touched, applied);
    let mut parents: Vec<(String, String)> = touched
        .iter()
        .chain(&applied.removed_jobs)
        .filter_map(|(namespace, id)| {
            txn.state()
                .job(namespace, id)
                .or_else(|| before.job(namespace, id))
        })
        .filter(|j| !j.parent_id.is_empty())
        .map(|j| (j.namespace.clone(), j.parent_id.clone()))
        .collect();
    parents.sort();
    parents.dedup();
    refresh_all(txn, &parents, applied);
}

/// Refreshes the jobs `keys`; each job as refreshed replaces the one
/// written before in `applied`.
fn refresh_all(txn: &mut Txn<'_>, keys: &[(String, String)], applied: &mut Applied) {
    for (namespace, id) in keys {
        if let Some(job) = refresh(txn, namespace, id) {
            applied
                .jobs
                .retain(|j| (&j.namespace, &j.id) != (&job.namespace, &job.id));
            applied.jobs.push(job);
        }
    }
}

/// The `StatusDescription` of an evaluation that waited for an allocation which is
/// back (recorded).
const DESC_RECONNECTED: &str = "allocs reconnected";

/// The `ClientDescription` of an allocation that a server calls `unknown`
/// (recorded: `docs/protocol/scheduler.md`).
const DESC_CLIENT_UNKNOWN: &str = "alloc is unknown since its node is disconnected";

/// The allocation as it stands now with a plan's changes to it: those the
/// applier rebased it with (its desired status and description, a lost or
/// unknown client status, its preemption, job and follow-up, and that it found no
/// place). What was written since the leader checked the plan stays, the end on its client
/// too. A field that it reads of `planned` has to be in [`changes`]. `derived`:
/// [`PlanResult::derived`].
fn planned_onto(current: &Allocation, planned: Allocation, derived: bool) -> Allocation {
    let mut a = current.clone();
    if let Some(tracker) = no_placement(&planned) {
        a.reschedule_tracker = Some(tracker);
    }
    a.desired_status = planned.desired_status;
    a.desired_description = planned.desired_description;
    a.preempted_by_allocation = planned.preempted_by_allocation;
    if [CLIENT_LOST, CLIENT_UNKNOWN].contains(&planned.client_status.as_str())
        && !CLIENT_TERMINAL.contains(&current.client_status.as_str())
    {
        if derived && planned.client_status == CLIENT_UNKNOWN {
            DESC_CLIENT_UNKNOWN.clone_into(&mut a.client_description);
        }
        a.client_status = planned.client_status;
    }
    if planned.job.is_some() {
        a.job = planned.job;
    }
    if !planned.followup_eval_id.is_empty() {
        a.followup_eval_id = planned.followup_eval_id;
    }
    a.modify_time = planned.modify_time;
    a
}

/// Whether a plan calls `current` `unknown` too late: its client has reported it since,
/// or its node is not away any more. Then the evaluation that the plan makes for the
/// end of its time finds nothing to do.
fn is_late(state: &State, current: &Allocation, planned: &Allocation) -> bool {
    let away = |n: &Arc<Node>| n.status == NODE_STATUS_DISCONNECTED;
    planned.client_status == CLIENT_UNKNOWN
        && current.client_status != CLIENT_UNKNOWN
        && (!is_live(current) || !state.node(&current.node_id).is_some_and(away))
}

/// Notes in `AllocStates` of the planned `a` that it is `unknown`, or is no more; one
/// that is to stop has none (recorded). `was`: its `ClientStatus` before. Each absence has
/// its own time, also if no plan has noted the return before it.
fn note_state(a: &mut Allocation, was: &str) {
    if a.desired_status != DESIRED_RUN {
        a.alloc_states = None;
        return;
    }
    let unknown = a.client_status == CLIENT_UNKNOWN;
    let last = a.alloc_states.iter().flatten().last();
    let noted = last.is_some_and(|s| s.value == CLIENT_UNKNOWN);
    if unknown != noted || unknown && was != CLIENT_UNKNOWN {
        a.alloc_states.get_or_insert_default().push(AllocState {
            value: a.client_status.clone(),
            time: now_time(a.modify_time),
            ..AllocState::default()
        });
    }
}

fn plan(
    txn: &mut Txn<'_>,
    result: PlanResult,
    now: i64,
    applied: &mut Applied,
    allocs_written: &mut Vec<(String, String)>,
) {
    let (derived, away, checked) = (result.derived, result.away, result.checked);
    let request = if checked {
        // Other entries may have come between the leader's check and this one.
        let again = applier::apply(txn.state(), result.committed);
        applied.refused = again.rejected;
        again.committed
    } else {
        result.committed
    };
    // Previous allocation → what was really placed for it; the newest one wins.
    let placed = request.upsert.values().flatten();
    let placed = placed.filter(|a| derived && txn.state().alloc(&a.id).is_none());
    let mut links: IndexMap<String, String> = placed
        .map(|a| (a.previous_allocation.clone(), a.id.clone()))
        .collect();
    for a in request
        .upsert
        .into_values()
        .flatten()
        .chain(request.stop.into_values().flatten())
    {
        let key = (a.namespace.clone(), a.job_id.clone());
        let a = match txn.state().alloc(&a.id) {
            Some(current) if away && is_late(txn.state(), current, &a) => continue,
            Some(current) => {
                let mut a = planned_onto(current, a, derived);
                if away {
                    note_state(&mut a, &current.client_status);
                }
                if let Some(next) = links.swap_remove(&a.id) {
                    a.next_allocation = next;
                }
                a
            }
            // The same on each server: it follows from the state.
            None => {
                let mut a = Allocation {
                    signing_key_id: identities::key(txn.state())
                        .map(|key| key.key_id().to_owned())
                        .unwrap_or_default(),
                    ..a
                };
                let status = a.deployment_status.as_mut();
                if let Some(s) = status.filter(|s| checked && s.canary) {
                    // The promotion may have come after the plan was made.
                    s.canary = !promoted(txn.state(), &a.deployment_id, &a.task_group);
                }
                a
            }
        };
        allocs_written.push(key);
        write_alloc(txn, a, checked, applied);
    }
    // Those that the plan replaces and does not change otherwise.
    for (previous, next_allocation) in links {
        if let Some(a) = txn.state().alloc(&previous) {
            let a = a.as_ref().clone();
            let linked = Allocation {
                next_allocation,
                ..a
            };
            alloc(txn, linked, applied);
        }
    }
    if let Some(d) = request.deployment {
        deployment(txn, d);
    }
    if let Some(id) = request.cancel_deployment
        && let Some(d) = txn.state().deployment(&id).map(|d| d.as_ref().clone())
    {
        let stopped = txn
            .state()
            .job(&d.namespace, &d.job_id)
            .is_none_or(|j| j.stop);
        let description = if stopped {
            DESC_DEPLOYMENT_JOB_STOPPED
        } else {
            DESC_DEPLOYMENT_CANCELLED
        };
        deployment(
            txn,
            Deployment {
                status: DEPLOYMENT_CANCELLED.to_owned(),
                status_description: description.to_owned(),
                modify_time: now,
                ..d
            },
        );
    }
    for e in request.evals {
        applied.evals.push(eval(txn, e));
    }
    // The plan's evaluation, as the state has it: only its `ModifyIndex`
    // moves (jobs HTTP API plan Q117, recorded). Not reported to the
    // leader: the worker still holds it.
    if let Some(e) = txn
        .state()
        .eval(&request.eval_id)
        .map(|e| e.as_ref().clone())
    {
        eval(txn, e);
    }
}

/// [`write_alloc`] of what is news for the client only if it changes what is desired.
fn alloc(txn: &mut Txn<'_>, a: Allocation, applied: &mut Applied) {
    write_alloc(txn, a, false, applied);
}

/// Writes `a` with its indexes stamped. One that is live no more frees room on
/// its node, whatever wrote it. `news`: whether its `AllocModifyIndex` moves in any
/// case, without which its client does not fetch it.
fn write_alloc(txn: &mut Txn<'_>, mut a: Allocation, news: bool, applied: &mut Applied) {
    let index = txn.index();
    match txn.state().alloc(&a.id) {
        None => {
            a.create_index = index;
            a.alloc_modify_index = index;
        }
        Some(old) => {
            a.create_index = old.create_index;
            a.alloc_modify_index = if news || desired_changed(old, &a) {
                index
            } else {
                old.alloc_modify_index
            };
            if is_live(old)
                && !is_live(&a)
                && let Some(node) = txn.state().node(&a.node_id)
                && !applied.freed.contains(&node.computed_class)
            {
                applied.freed.push(node.computed_class.clone());
            }
        }
    }
    a.modify_index = index;
    txn.upsert_alloc(a);
}

/// Writes what the client of the node `node_id` reports of its allocations. An
/// entry for an unknown one is left out, and so is one for an allocation of
/// another node (ronin's own rule), and one that gives an ended allocation
/// another status. The table's index moves also if none is left, as recorded.
///
/// A failure that may be rescheduled evaluates its job, once in a write, with an
/// ID from `seed`. With `away` so does the return of one that was `unknown`, for
/// which nothing waits any more, whatever its client says ([`cancel_ends`]): what
/// waited for its end would pass for what waits for the delay of its failure.
fn client_updates(
    txn: &mut Txn<'_>,
    (node_id, seed, away): (&str, &str, bool),
    updates: Vec<ClientUpdate>,
    now: i64,
    applied: &mut Applied,
    allocs_written: &mut Vec<(String, String)>,
) -> Result<(), CommitError> {
    let node = txn.state().node(node_id);
    let node = node.ok_or(CommitError::Refused(nodes::ERR_PERMISSION))?;
    nodes::check_reports(node).map_err(CommitError::Rejected)?;
    if away && nodes::owes_report(node) {
        // Not a change of the node: its `ModifyIndex` stays.
        let node = Node {
            last_alloc_update_index: txn.index(),
            ..node.as_ref().clone()
        };
        txn.upsert_node(node);
    }
    txn.touch_table(Table::Allocs);
    let mut failed = IndexMap::new();
    let (mut back, mut ends) = (IndexMap::new(), IndexMap::new());
    for u in updates {
        let old = txn.state().alloc(&u.id).filter(|a| a.node_id == node_id);
        let Some(old) = old else { continue };
        let same = old.client_status == u.client_status;
        if !same && [ALLOC_COMPLETE, ALLOC_FAILED].contains(&old.client_status.as_str()) {
            continue;
        }
        let fails = !same && u.client_status == ALLOC_FAILED;
        let mut a = Allocation {
            client_status: u.client_status,
            client_description: u.client_description,
            task_states: u.task_states,
            network_status: u.network_status,
            modify_time: now,
            ..old.as_ref().clone()
        };
        let known = old.deployment_status.as_ref().and_then(|s| s.healthy);
        if let Some(h) = u.health.filter(|h| known != Some(h.healthy)) {
            set_health(&mut a, h.healthy, h.timestamp, txn.index());
        }
        let key = (a.namespace.clone(), a.job_id.clone());
        if fails
            && !failed.contains_key(&key)
            && let Some((job, policy)) = reschedules(txn.state(), &a)
            && has_attempt(&a, &policy, now)
        {
            let id = nodes::eval_id(seed, node_id, job);
            let e = job_eval(id, job, TRIGGER_ALLOC_FAILURE, now);
            failed.insert(key.clone(), e);
        }
        if away && !same && old.client_status == CLIENT_UNKNOWN {
            let job = txn.state().job(&a.namespace, &a.job_id);
            if let Some(job) = job.filter(|j| !j.stop) {
                let id = nodes::eval_id(&format!("{seed} back"), node_id, job);
                back.insert(key.clone(), job_eval(id, job, TRIGGER_RECONNECT, now));
            }
            if a.desired_status == DESIRED_RUN {
                ends.insert(std::mem::take(&mut a.followup_eval_id), key.clone());
            }
        }
        allocs_written.push(key);
        alloc(txn, a, applied);
    }
    cancel_ends(txn, ends, now, applied);
    for e in failed.into_values().chain(back.into_values()) {
        applied.evals.push(eval(txn, e));
    }
    Ok(())
}

/// Cancels the evaluations `ends`, each with its job, which waited for allocations
/// that are back: a complete one too (recorded), but none for which another
/// allocation of the job still waits. One that waits for two names only the first, so the
/// end of a `lost_after` stays as long as any is `unknown`.
fn cancel_ends(
    txn: &mut Txn<'_>,
    ends: IndexMap<String, (String, String)>,
    now: i64,
    applied: &mut Applied,
) {
    for (id, (namespace, job_id)) in ends {
        let state = txn.state();
        let Some(e) = state.eval(&id) else { continue };
        let end = e.triggered_by == TRIGGER_MAX_DISCONNECT_TIMEOUT;
        let waits = |a: &Arc<Allocation>| {
            a.followup_eval_id == id
                || end && a.desired_status == DESIRED_RUN && a.client_status == CLIENT_UNKNOWN
        };
        if !state.allocs_by_job(&namespace, &job_id).any(waits) {
            let e = Evaluation {
                status: EVAL_CANCELED.to_owned(),
                status_description: DESC_RECONNECTED.to_owned(),
                modify_time: now,
                ..e.as_ref().clone()
            };
            applied.evals.push(eval(txn, e));
        }
    }
}

/// Whether the scheduler replaces `a`, which failed, at `now` or later.
pub(crate) fn to_reschedule(state: &State, a: &Allocation, now: i64) -> bool {
    reschedules(state, a).is_some_and(|(_, p)| decide(a, &p, now) != Reschedule::Never)
}

/// The job of `a` and its group's policy, if the job still wants `a` and reschedules.
fn reschedules<'a>(state: &'a State, a: &Allocation) -> Option<(&'a Job, Policy)> {
    let job = state.job(&a.namespace, &a.job_id)?;
    let mut groups = job.task_groups.iter().flatten();
    let policy = Policy::of(groups.find(|g| g.name == a.task_group)?, &job.r#type)?;
    let wanted = a.desired_status == DESIRED_RUN && !job.stop;
    wanted.then_some((job, policy))
}

fn desired_changed(old: &Allocation, new: &Allocation) -> bool {
    old.desired_status != new.desired_status
        || old.desired_description != new.desired_description
        || old.desired_transition != new.desired_transition
}

/// Writes `e` with its indexes stamped; returns it as written.
fn eval(txn: &mut Txn<'_>, mut e: Evaluation) -> Arc<Evaluation> {
    let index = txn.index();
    e.create_index = created(txn.state().eval(&e.id).map(|o| o.create_index), index);
    e.modify_index = index;
    let e = Arc::new(e);
    txn.upsert_eval(Arc::clone(&e));
    e
}

fn deployment(txn: &mut Txn<'_>, mut d: Deployment) {
    let index = txn.index();
    d.create_index = created(txn.state().deployment(&d.id).map(|o| o.create_index), index);
    d.modify_index = index;
    txn.upsert_deployment(d);
}

/// Counts in their deployments what the write did to allocations: `before` is the
/// state before it. Each new allocation and each change of health counts once.
/// Nothing else does: a count is not taken back when an allocation stops (recorded:
/// `docs/protocol/rpc.md` §4) or is deleted.
///
/// With `progress` the first allocation of a group sets the time by which the group
/// must make progress, and each one that becomes healthy moves it (recorded).
fn count(txn: &mut Txn<'_>, before: &State, now: i64, progress: bool) {
    // Each deployment is written once, however many allocations changed.
    let mut counted: IndexMap<String, Deployment> = IndexMap::new();
    for change in txn.changes() {
        let Object::Alloc(a) = &change.object else {
            continue;
        };
        let old = before.alloc(&a.id);
        let was = old.and_then(|old| health(old));
        let is = health(a);
        if change.deleted || (old.is_some() && was == is) {
            continue;
        }
        if !counted.contains_key(&a.deployment_id)
            && let Some(d) = txn.state().deployment(&a.deployment_id)
        {
            counted.insert(d.id.clone(), d.as_ref().clone());
        }
        let d = counted.get_mut(&a.deployment_id);
        let groups = d.and_then(|d| d.task_groups.as_mut());
        let Some(Some(g)) = groups.and_then(|g| g.get_mut(&a.task_group)) else {
            continue;
        };
        if old.is_none() {
            g.placed_allocs += 1;
            if progress && g.require_progress_by == GoTime::default() {
                progressed(g, a.create_time);
            }
            if canary(a) {
                let canaries = g.placed_canaries.get_or_insert_default();
                canaries.push(a.id.clone());
            }
        }
        // Not below zero: the entries of an earlier build counted nothing.
        match was {
            Some(true) => g.healthy_allocs = (g.healthy_allocs - 1).max(0),
            Some(false) => g.unhealthy_allocs = (g.unhealthy_allocs - 1).max(0),
            None => {}
        }
        match is {
            Some(true) => {
                g.healthy_allocs += 1;
                if let Some(d) = a.deployment_status.as_deref().filter(|_| progress) {
                    progressed(g, unix_nanos(&d.timestamp));
                }
            }
            Some(false) => g.unhealthy_allocs += 1,
            None => {}
        }
    }
    for mut d in counted.into_values() {
        d.modify_time = now;
        deployment(txn, d);
    }
}

/// The group `g` made progress `at` (Unix nanoseconds), which restarts its progress
/// deadline, if it has one. One that is set to a later time stays.
fn progressed(g: &mut DeploymentState, at: i64) {
    let by = at.saturating_add(g.progress_deadline);
    if g.progress_deadline > 0 && by > unix_nanos(&g.require_progress_by) {
        g.require_progress_by = now_time(by);
    }
}

/// An object's `CreateIndex`: kept if it exists, else `index`.
fn created(existing: Option<u64>, index: u64) -> u64 {
    existing.unwrap_or(index)
}

/// Writes `evals` with `status`, as the state has them; those the state
/// has ended already (a run's completion canceled them in the meantime)
/// are skipped, so each keeps the description it ended with, and so are
/// those it no longer has (deleted, plan Q128).
fn end(
    txn: &mut Txn<'_>,
    evals: &[Arc<Evaluation>],
    status: &str,
    now: i64,
    describe: impl Fn(&mut Evaluation),
) -> Vec<Arc<Evaluation>> {
    let mut written = Vec::with_capacity(evals.len());
    for e in evals {
        // Ended meanwhile, or deleted (plan Q128): not written back.
        let Some(current) = txn.state().eval(&e.id).map(|c| c.as_ref().clone()) else {
            continue;
        };
        if ended(txn.state(), &e.id) {
            continue;
        }
        let mut e = Evaluation {
            status: status.to_owned(),
            modify_time: now,
            ..current
        };
        describe(&mut e);
        written.push(eval(txn, e));
    }
    written
}

/// Whether the state no longer has evaluation `id`: it was deleted
/// (`DELETE /v1/evaluations`, plan Q128) while a write about it was on
/// its way.
fn deleted(state: &State, id: &str) -> bool {
    state.eval(id).is_none()
}

/// Whether the state has evaluation `id` ended: complete, canceled or
/// failed.
fn ended(state: &State, id: &str) -> bool {
    state.eval(id).is_some_and(|e| {
        matches!(
            e.status.as_str(),
            EVAL_COMPLETE | EVAL_CANCELED | EVAL_FAILED
        )
    })
}

/// Status description of a blocked evaluation replaced by a newer one of
/// its job `job_id` (recorded: `events.json`, indexes 11 and 24). The ID
/// is quoted as Go's `%q` quotes it.
#[must_use]
pub fn desc_duplicate(job_id: &str) -> String {
    format!("existing blocked evaluation exists for job {job_id:?}")
}

/// Node status: gone.
pub const NODE_STATUS_DOWN: &str = "down";
/// Node status: missed heartbeats, allocations kept for a while.
pub const NODE_STATUS_DISCONNECTED: &str = "disconnected";
/// `LastDrain.Status` of a finished drain.
pub const DRAIN_COMPLETE: &str = "complete";

fn go_time(t: jiff::Timestamp) -> GoTime {
    GoTime::from_unix(
        t.as_second(),
        u32::try_from(t.subsec_nanosecond()).unwrap_or(0),
    )
}

pub(crate) fn now_time(now: i64) -> GoTime {
    GoTime::from_unix(
        now.div_euclid(NANOS),
        u32::try_from(now.rem_euclid(NANOS)).unwrap_or(0),
    )
}

const NANOS: i64 = 1_000_000_000;

/// Writes `node` with its indexes stamped and `Drain` set from its drain
/// strategy; returns it as written.
fn node(txn: &mut Txn<'_>, mut n: Node) -> Arc<Node> {
    let index = txn.index();
    // `Drain` is JSON-only: a log entry or snapshot does not carry it.
    n.drain = n.drain_strategy.is_some();
    n.create_index = created(txn.state().node(&n.id).map(|o| o.create_index), index);
    n.modify_index = index;
    let n = Arc::new(n);
    txn.upsert_node(Arc::clone(&n));
    n
}

/// The subsystem and the message of a node's first event (recorded).
const SUBSYSTEM_CLUSTER: &str = "Cluster";
const NODE_REGISTERED: &str = "Node registered";

/// The event of a node that missed its heartbeat (recorded).
pub const EVENT_MISSED: &str = "Node heartbeat missed";
/// The event of a `down` node whose client is heard from again (recorded).
pub const EVENT_BACK: &str = "Node reregistered by heartbeat";
/// The most events of a node, once it has one of these two (recorded).
pub const MAX_NODE_EVENTS: usize = 10;

/// Appends the event `message` of the cluster to `n` at `index`, and drops its oldest
/// ones over [`MAX_NODE_EVENTS`].
fn cluster_event(index: u64, n: &mut Node, message: &str, now: i64) {
    push_event(index, n, (SUBSYSTEM_CLUSTER, message), None, now);
    let events = n.events.get_or_insert_default();
    events.drain(..events.len().saturating_sub(MAX_NODE_EVENTS));
}

/// Writes what the client `sent`, merged with what the state has by now. In an entry of
/// an earlier build the node has the status that it `says`.
fn register_node(
    txn: &mut Txn<'_>,
    sent: Node,
    create_pool: bool,
    signing_key_id: String,
    says: Option<String>,
    now: i64,
) -> Result<Arc<Node>, CommitError> {
    let stored = txn.state().node(&sent.id).cloned();
    if stored.is_none() {
        nodes::full(txn.state().node_count())?;
    }
    nodes::check_pool(txn.state(), &sent.node_pool, create_pool)?;
    let mut n = nodes::with_key(nodes::merge(stored.as_deref(), sent)?, signing_key_id);
    if let Some(says) = says {
        n.status = says;
    }
    if stored.is_none() {
        // Without an index, in whole seconds, as recorded.
        n.events = Some(vec![NodeEvent {
            create_index: 0,
            details: None,
            message: NODE_REGISTERED.to_owned(),
            subsystem: SUBSYSTEM_CLUSTER.to_owned(),
            timestamp: whole_second(now),
        }]);
    }
    if stored.is_none_or(|stored| stored.status != n.status) {
        n.status_updated_at = now.div_euclid(NANOS);
    }
    ensure_pool(txn, &n.node_pool);
    Ok(node(txn, n))
}

/// `node` with `status` from `now` on, unless it has it already.
fn with_status(node: Node, status: &str, now: i64) -> Node {
    if node.status == status {
        return node;
    }
    Node {
        status: status.to_owned(),
        status_updated_at: now.div_euclid(NANOS),
        ..node
    }
}

/// Writes the evaluations that the change of a node from `before` to `after`
/// asks for ([`NodeChanges::evals`]).
fn node_evals(
    txn: &mut Txn<'_>,
    before: Option<&Node>,
    after: &Node,
    changes: &mut NodeChanges<'_>,
    now: i64,
    applied: &mut Applied,
) {
    let evals = changes.evals(txn.state(), before, after, txn.index());
    new_evals(txn, evals, now, applied);
}

/// Whether the node `id` takes new work.
fn is_eligible(state: &State, id: &str) -> bool {
    let node = state.node(id);
    node.is_some_and(|n| n.scheduling_eligibility == NODE_ELIGIBLE)
}

/// Writes the evaluations of `node` if it is eligible and `was` not before: with a `seed`,
/// whatever its status (recorded).
fn eligible_evals(
    txn: &mut Txn<'_>,
    was: bool,
    node: &Node,
    seed: Option<String>,
    now: i64,
    applied: &mut Applied,
) {
    let again = !was && node.scheduling_eligibility == NODE_ELIGIBLE;
    if let Some(seed) = seed.filter(|_| again) {
        let mut changes = NodeChanges::new(&seed, true, true);
        let evals = changes.whatever_changed(txn.state(), node, false, txn.index());
        new_evals(txn, evals, now, applied);
    }
}

/// Writes `evals` as made `now`.
fn new_evals(txn: &mut Txn<'_>, evals: Vec<Evaluation>, now: i64, applied: &mut Applied) {
    for e in evals {
        let e = Evaluation {
            create_time: now,
            modify_time: now,
            ..e
        };
        applied.evals.push(eval(txn, e));
    }
}

/// Expired timers: a missed heartbeat as [`missed_heartbeat`] decides, a
/// passed `lost_after` as down. Nodes the state no longer has are skipped. With
/// `changes` the jobs of each node are evaluated, one that is down stays so, and
/// a `lost_after` means only a node that is disconnected still.
fn expire(
    txn: &mut Txn<'_>,
    expired: &[Expired],
    mut changes: Option<NodeChanges<'_>>,
    now: i64,
    applied: &mut Applied,
) {
    let away = changes.as_ref().is_some_and(|c| c.away);
    let recorded = changes.as_ref().is_some_and(|c| c.recorded);
    for e in expired {
        let (Expired::Missed(id) | Expired::LostAfter(id)) = e;
        let Some(current) = txn.state().node(id).cloned() else {
            continue;
        };
        let ends = matches!(e, Expired::LostAfter(_));
        let void = current.status == NODE_STATUS_DOWN
            || ends && current.status != NODE_STATUS_DISCONNECTED;
        if changes.is_some() && void {
            continue;
        }
        let status = if ends {
            NODE_STATUS_DOWN
        } else {
            missed_heartbeat(txn.state(), id, away.then_some(now))
        };
        let index = if away {
            txn.index()
        } else {
            current.last_missed_heartbeat_index
        };
        let mut missed = Node {
            status: status.to_owned(),
            status_updated_at: now.div_euclid(NANOS),
            last_missed_heartbeat_index: index,
            ..current.as_ref().clone()
        };
        if recorded {
            cluster_event(txn.index(), &mut missed, EVENT_MISSED, now);
        }
        let written = node(txn, missed);
        applied.nodes.push(written.clone());
        if let Some(changes) = &mut changes {
            node_evals(txn, Some(&current), &written, changes, now, applied);
        }
    }
}

/// Drain migrations (marked `DesiredTransition.Migrate`) with their
/// evaluations, and completed drains (strategy cleared, `LastDrain`
/// complete; the node stays ineligible).
fn drains(
    txn: &mut Txn<'_>,
    drain: DrainWrites,
    now: i64,
    applied: &mut Applied,
    allocs_written: &mut Vec<(String, String)>,
) {
    for id in &drain.migrate {
        let Some(a) = txn.state().alloc(id).map(|a| a.as_ref().clone()) else {
            continue;
        };
        allocs_written.push((a.namespace.clone(), a.job_id.clone()));
        let mut marked = a;
        marked.desired_transition.migrate = Some(true);
        alloc(txn, marked, applied);
    }
    for e in drain.evals {
        applied.evals.push(eval(txn, e.as_ref().clone()));
    }
    for c in &drain.complete {
        // Only the drain judged complete: not one cancelled or set since.
        let Some(n) = txn
            .state()
            .node(&c.node_id)
            .filter(|n| {
                n.drain_strategy
                    .as_deref()
                    .is_some_and(|s| s.started_at == c.started_at)
            })
            .map(|n| n.as_ref().clone())
        else {
            continue;
        };
        let last = n.last_drain.clone().map(|b| *b).unwrap_or_default();
        let details = c
            .deadline_reached
            .then(|| IndexMap::from([("deadline_reached".to_owned(), "true".to_owned())]));
        let mut n = Node {
            drain_strategy: None,
            last_drain: Some(Box::new(DrainMetadata {
                status: DRAIN_COMPLETE.to_owned(),
                updated_at: whole_second(now),
                ..last
            })),
            ..n
        };
        push_event(
            txn.index(),
            &mut n,
            (SUBSYSTEM_DRAIN, EVENT_DRAIN_COMPLETE),
            details,
            now,
        );
        applied.nodes.push(node(txn, n));
    }
}

/// Where the submission of a newly written job version comes from (plan
/// Q124).
#[derive(Debug)]
enum Source {
    /// As the write says.
    Sent(Submission),
    /// The one of this stored version (a revert).
    Of(u64),
}

/// Registers `job` at the write's index: version stored with it, status
/// `pending`, submitted `now`, its submission from `source`; returns it as
/// written.
fn register_job(txn: &mut Txn<'_>, job: Job, source: Source, now: i64) -> Arc<Job> {
    register_job_as(txn, job, JOB_PENDING, source, now)
}

/// [`register_job`] with `status`.
fn register_job_as(
    txn: &mut Txn<'_>,
    mut job: Job,
    status: &str,
    source: Source,
    now: i64,
) -> Arc<Job> {
    let index = txn.index();
    let previous = txn.state().job(&job.namespace, &job.id).map(|j| j.version);
    job.create_index = created(
        txn.state()
            .job(&job.namespace, &job.id)
            .map(|o| o.create_index),
        index,
    );
    job.modify_index = index;
    job.job_modify_index = index;
    status.clone_into(&mut job.status);
    job.submit_time = now;
    let job = Arc::new(job);
    txn.upsert_job_version(Arc::clone(&job));
    txn.upsert_job(Arc::clone(&job));
    track_version(txn, &job, previous, source);
    job
}

/// After `job` is written over the stored version `previous` (none for a
/// new job): when it is a new version, stores its submission from `source`
/// as its own (plan Q124; a discarded one leaves it none, rather than
/// carrying the previous one forward) and deletes the versions beyond
/// [`JOB_TRACKED_VERSIONS`], oldest first, with their submissions (plan
/// Q125). An unchanged version keeps its stored submission.
fn track_version(txn: &mut Txn<'_>, job: &Job, previous: Option<u64>, source: Source) {
    if previous == Some(job.version) {
        return;
    }
    let (ns, id) = (job.namespace.as_str(), job.id.as_str());
    let stored = |txn: &Txn<'_>, v: Option<u64>| {
        v.and_then(|v| txn.state().job_submission(ns, id, v))
            .map(|s| s.as_ref().clone())
    };
    let submission = match source {
        Source::Sent(Submission::Sent(sent)) => Some(*sent),
        Source::Sent(Submission::Carried) => stored(txn, previous),
        Source::Sent(Submission::Discarded) => None,
        Source::Of(v) => stored(txn, Some(v)),
    };
    if let Some(s) = submission {
        txn.upsert_job_submission(JobSubmission {
            job_id: job.id.clone(),
            namespace: job.namespace.clone(),
            version: job.version,
            job_modify_index: job.job_modify_index,
            ..s
        });
    }
    let versions: Vec<u64> = txn
        .state()
        .job_versions(ns, id)
        .map(|j| j.version)
        .collect();
    let excess = versions.len().saturating_sub(JOB_TRACKED_VERSIONS);
    for v in versions.into_iter().take(excess) {
        txn.delete_job_version(ns, id, v);
        txn.delete_job_submission(ns, id, v);
    }
}

/// A new `pending` evaluation `id` of `job`, triggered by `trigger`.
fn job_eval(id: String, job: &Job, trigger: &str, now: i64) -> Evaluation {
    Evaluation {
        id,
        namespace: job.namespace.clone(),
        job_id: job.id.clone(),
        r#type: job.r#type.clone(),
        priority: job.priority,
        job_modify_index: job.job_modify_index,
        status: EVAL_PENDING.to_owned(),
        triggered_by: trigger.to_owned(),
        create_time: now,
        modify_time: now,
        ..Default::default()
    }
}

/// What [`register`] writes.
struct Registration {
    job: Job,
    eval_id: Option<String>,
    trigger: &'static str,
    source: Source,
}

impl Registration {
    fn new(job: Job, eval_id: Option<String>, trigger: &'static str, source: Source) -> Self {
        Self {
            job,
            eval_id,
            trigger,
            source,
        }
    }
}

/// A job registration (plan Q24): its version is the stored one when
/// nothing but registration's own fields changed, the next one when
/// something did, 0 for a new job; with `eval_id`, an evaluation
/// triggered by `trigger`.
fn register(txn: &mut Txn<'_>, r: Registration, now: i64, applied: &mut Applied) {
    let mut job = r.job;
    let stored = txn.state().job(&job.namespace, &job.id).cloned();
    let (job, unchanged) = match stored {
        // Unchanged: neither the job nor its version is written (recorded
        // `system.json`, `sj-unchanged` and `sj-versions`; `backlog`
        // `ur-read`, `ur-versions`), and the evaluation names no
        // JobModifyIndex (`backlog` `ur-again-done`; plan Q134).
        Some(stored) if same_job(&stored, &job) => (stored, true),
        stored => {
            job.version = stored.map_or(0, |s| s.version + 1);
            (register_job(txn, job, r.source, now), false)
        }
    };
    if let Some(id) = r.eval_id {
        let mut e = job_eval(id, &job, r.trigger, now);
        if unchanged {
            // Its blocked follow-ups inherit the 0 (`eval_writes::child`;
            // unrecorded, provisional).
            e.job_modify_index = 0;
        }
        applied.evals.push(eval(txn, e));
    }
    applied.jobs.push(job);
}

/// The child `request` dispatches from the stored parent `key` (plan
/// Q45), unless a child already carries its idempotency token.
fn dispatchable(
    txn: &Txn<'_>,
    key: (&str, &str),
    request: &DispatchRequest,
    now_unix: i64,
    suffix: &str,
) -> Result<Job, CommitError> {
    let parent = stored_job(txn, key)?;
    let child = dispatched_child(&parent, request, now_unix, suffix)
        .map_err(|e| CommitError::Rejected(e.to_string()))?;
    let token = &child.dispatch_idempotency_token;
    // Only a dispatch with a token looks at all the children.
    let mut children = (!token.is_empty())
        .then(|| txn.state().children(key.0, key.1))
        .into_iter()
        .flatten();
    match children.find(|c| c.dispatch_idempotency_token == *token) {
        Some(c) => Err(CommitError::Duplicate {
            id: c.id.clone(),
            create_index: c.create_index,
        }),
        None => Ok(child),
    }
}

/// The job `key` with `group` at `count` (plan Q42), if the state allows
/// the scale.
fn scaled(
    txn: &Txn<'_>,
    key: (&str, &str),
    group: &str,
    count: i64,
    enforce_index: Option<u64>,
) -> Result<Job, CommitError> {
    let mut job = stored_job(txn, key)?;
    let reject = |text: &str| Err(CommitError::Rejected(text.to_owned()));
    if enforce_index.is_some_and(|i| i != job.job_modify_index) {
        return reject(ERR_SCALE_INDEX);
    }
    let active = txn
        .state()
        .deployments_by_job(key.0, key.1)
        .any(|d| d.status == DEPLOYMENT_RUNNING);
    if active {
        return reject(ERR_SCALE_DEPLOYMENT);
    }
    let Some(g) = job
        .task_groups
        .iter_mut()
        .flatten()
        .find(|g| g.name == group)
    else {
        return reject(ERR_SCALE_NO_SUCH_GROUP);
    };
    if g.scaling
        .as_ref()
        .is_some_and(|p| count < p.min || count > p.max)
    {
        return reject(ERR_SCALE_BOUNDS);
    }
    g.count = count;
    Ok(job)
}

/// The stored job `namespace`/`id`.
fn stored_job(txn: &Txn<'_>, (namespace, id): (&str, &str)) -> Result<Job, CommitError> {
    txn.state()
        .job(namespace, id)
        .map(|j| j.as_ref().clone())
        .ok_or_else(|| CommitError::NotFound {
            what: "job",
            id: id.to_owned(),
        })
}

/// The stored version `target` of the job `key`.
fn stored_version(
    txn: &Txn<'_>,
    (namespace, id): (&str, &str),
    target: &VersionRef,
) -> Result<Job, CommitError> {
    let state = txn.state();
    let found = match target {
        VersionRef::Number(v) => state.job_version(namespace, id, *v),
        VersionRef::Tag(tag) => state
            .job_versions(namespace, id)
            .find(|j| j.version_tag.as_ref().is_some_and(|t| t.name == *tag)),
    };
    found
        .map(|j| j.as_ref().clone())
        .ok_or_else(|| CommitError::NotFound {
            what: WHAT_JOB_VERSION,
            id: id.to_owned(),
        })
}

/// A revert (plan Q39): the target's spec as the next version, with a
/// `job-register` evaluation unless the job is a parent.
fn revert_job(
    txn: &mut Txn<'_>,
    key: (&str, &str),
    target: &VersionRef,
    enforce_prior: Option<u64>,
    eval_id: String,
    now: i64,
    applied: &mut Applied,
) -> Result<(), CommitError> {
    let current = stored_job(txn, key)?;
    let old = stored_version(txn, key, target)?;
    if enforce_prior.is_some_and(|v| v != current.version) {
        return Err(CommitError::Rejected(ERR_REVERT_PRIOR.to_owned()));
    }
    if old.version == current.version {
        return Err(CommitError::Rejected(ERR_REVERT_CURRENT.to_owned()));
    }
    let old_version = old.version;
    let job = Job {
        version: current.version + 1,
        stable: false,
        version_tag: None,
        ..old
    };
    // A revert registers too: not into a namespace or pool gone since.
    check_job_home(txn.state(), &job)?;
    let job = register_job(txn, job, Source::Of(old_version), now);
    if !is_parent(&job) {
        let e = job_eval(eval_id, &job, TRIGGER_JOB_REGISTER, now);
        applied.evals.push(eval(txn, e));
    }
    applied.jobs.push(job);
    Ok(())
}

/// A version's stability (plan Q40): the version, and the job when it is
/// the current one, get `stable` and the write's `ModifyIndex`.
fn stability(
    txn: &mut Txn<'_>,
    key: (&str, &str),
    version: u64,
    stable: bool,
    applied: &mut Applied,
) -> Result<(), CommitError> {
    let current = stored_job(txn, key)?;
    let old = stored_version(txn, key, &VersionRef::Number(version))?;
    let index = txn.index();
    txn.upsert_job_version(Job {
        stable,
        modify_index: index,
        ..old
    });
    if current.version == version {
        let job = Arc::new(Job {
            stable,
            modify_index: index,
            ..current
        });
        txn.upsert_job(Arc::clone(&job));
        applied.jobs.push(job);
    }
    Ok(())
}

/// The type of a `job-deregister` evaluation, whatever the job's type
/// (recorded `system.json`, step `events-after-gc`: the stop of a batch
/// job writes a `service` evaluation; plan Q126, provisional for system
/// and sysbatch jobs).
pub const DEREGISTER_EVAL_TYPE: &str = "service";

/// A job stop (the next version, stopped) or purge (plan Q25), with its
/// `job-deregister` evaluation at the write's index.
fn deregister(
    txn: &mut Txn<'_>,
    key: (&str, &str),
    purge: bool,
    eval_id: String,
    now: i64,
    applied: &mut Applied,
) -> Result<(), CommitError> {
    let stored = stored_job(txn, key)?;
    // A periodic or parameterized parent is never scheduled itself: its
    // removal writes no evaluation (recorded `purge-job`; a stop
    // likewise, provisional).
    let parent = is_parent(&stored);
    let e = if purge {
        remove_job(txn, key, applied);
        Evaluation {
            job_modify_index: txn.index(),
            ..job_eval(eval_id, &stored, TRIGGER_JOB_DEREGISTER, now)
        }
    } else {
        // The stopped job keeps its status until its evaluation ends (plan
        // Q119, recorded `events.json` index 28); a parent, with none, is
        // dead at once (the commit's refresh).
        let status = stored.status.clone();
        let job = Job {
            version: stored.version + 1,
            stop: true,
            ..stored
        };
        let job = register_job_as(txn, job, &status, Source::Sent(Submission::Carried), now);
        let e = job_eval(eval_id, &job, TRIGGER_JOB_DEREGISTER, now);
        applied.jobs.push(job);
        e
    };
    if !parent {
        let e = Evaluation {
            r#type: DEREGISTER_EVAL_TYPE.to_owned(),
            ..e
        };
        applied.evals.push(eval(txn, e));
    }
    Ok(())
}

/// The job to evaluate (plan Q26); with `force_reschedule`, its failed
/// allocations are marked for rescheduling.
fn evaluate(
    txn: &mut Txn<'_>,
    key: (&str, &str),
    force_reschedule: bool,
    applied: &mut Applied,
    allocs_written: &mut Vec<(String, String)>,
) -> Result<Job, CommitError> {
    let job = stored_job(txn, key)?;
    if job.periodic.is_some() {
        return Err(CommitError::Refused(ERR_EVALUATE_PERIODIC));
    }
    if job.parameterized_job.is_some() && !job.dispatched {
        return Err(CommitError::Refused(ERR_EVALUATE_PARAMETERIZED));
    }
    if force_reschedule {
        let failed: Vec<Allocation> = txn
            .state()
            .allocs_by_job(key.0, key.1)
            .filter(|a| a.client_status == ALLOC_FAILED)
            .map(|a| a.as_ref().clone())
            .collect();
        for mut a in failed {
            a.desired_transition.force_reschedule = Some(true);
            allocs_written.push((a.namespace.clone(), a.job_id.clone()));
            alloc(txn, a, applied);
        }
    }
    Ok(job)
}

/// Sets the node `id`'s scheduling eligibility (plan Q27).
fn set_eligibility(
    txn: &mut Txn<'_>,
    id: String,
    eligibility: String,
) -> Result<Arc<Node>, CommitError> {
    let mut n = txn
        .state()
        .node(&id)
        .map(|n| n.as_ref().clone())
        .ok_or(CommitError::NotFound { what: "node", id })?;
    n.scheduling_eligibility = eligibility;
    Ok(node(txn, n))
}

/// Marks the allocation `id` to migrate (plan Q28); returns its job to
/// evaluate: the stored one, else the one it carries, else just its
/// namespace and ID.
fn stop_alloc(
    txn: &mut Txn<'_>,
    id: String,
    applied: &mut Applied,
    allocs_written: &mut Vec<(String, String)>,
) -> Result<Job, CommitError> {
    let mut a = txn
        .state()
        .alloc(&id)
        .map(|a| a.as_ref().clone())
        .ok_or(CommitError::NotFound { what: "alloc", id })?;
    let job = txn
        .state()
        .job(&a.namespace, &a.job_id)
        .map(|j| j.as_ref().clone())
        .or_else(|| a.job.as_deref().cloned())
        .unwrap_or_else(|| Job {
            namespace: a.namespace.clone(),
            id: a.job_id.clone(),
            ..Job::default()
        });
    a.desired_transition.migrate = Some(true);
    allocs_written.push((a.namespace.clone(), a.job_id.clone()));
    alloc(txn, a, applied);
    Ok(job)
}

/// Deletes the job `namespace`/`id` with its versions, their submissions
/// (plan Q124) and its summary.
fn remove_job(txn: &mut Txn<'_>, (namespace, id): (&str, &str), applied: &mut Applied) {
    let versions: Vec<u64> = txn
        .state()
        .job_versions(namespace, id)
        .map(|j| j.version)
        .collect();
    for v in versions {
        txn.delete_job_version(namespace, id, v);
    }
    let submitted: Vec<u64> = txn
        .state()
        .job_submissions(namespace, id)
        .map(|s| s.version)
        .collect();
    for v in submitted {
        txn.delete_job_submission(namespace, id, v);
    }
    txn.delete_job_summary(namespace, id);
    txn.delete_job(namespace, id);
    applied
        .removed_jobs
        .push((namespace.to_owned(), id.to_owned()));
}

/// A periodic child job, registered, with its evaluation.
/// Whether `launch`'s parent is still there and not stopped.
fn launch_parent(txn: &Txn<'_>, launch: &Launch) -> Result<(), CommitError> {
    let parent = stored_job(txn, (&launch.child.namespace, &launch.child.parent_id))?;
    if parent.stop {
        return Err(CommitError::Refused(ERR_PARENT_STOPPED));
    }
    Ok(())
}

fn launch_child(
    txn: &mut Txn<'_>,
    launch: &Launch,
    eval_id: String,
    now: i64,
    applied: &mut Applied,
) {
    // A periodic child is a new job: it has no source (plan Q124).
    let child = register_job(
        txn,
        launch.child.as_ref().clone(),
        Source::Sent(Submission::Carried),
        now,
    );
    let e = job_eval(eval_id, &child, TRIGGER_PERIODIC_JOB, now);
    applied.evals.push(eval(txn, e));
    applied.jobs.push(child);
}

/// Deletes the targets that are still at the `ModifyIndex` they were judged
/// at; a job goes with its versions, their submissions and its summary.
/// Evaluations and allocations go first. A job that then still has a
/// non-terminal evaluation stays: registered again unchanged since it was
/// judged, it may not have been written (plan Q126).
fn collect(
    txn: &mut Txn<'_>,
    plan: &GcPlan,
    applied: &mut Applied,
    touched: &mut Vec<(String, String)>,
) {
    for t in &plan.evals {
        let judged = txn
            .state()
            .eval(&t.id)
            .filter(|e| e.modify_index == t.modify_index);
        if let Some(key) = judged.map(|e| (e.namespace.clone(), e.job_id.clone())) {
            txn.delete_eval(&t.id);
            touched.push(key);
        }
    }
    for t in &plan.allocs {
        let judged = txn
            .state()
            .alloc(&t.id)
            .filter(|a| a.modify_index == t.modify_index);
        if let Some(key) = judged.map(|a| (a.namespace.clone(), a.job_id.clone())) {
            txn.delete_alloc(&t.id);
            touched.push(key);
        }
    }
    for t in &plan.jobs {
        let current = txn.state().job(&t.namespace, &t.id).map(|j| j.modify_index);
        let waiting = txn
            .state()
            .evals_by_job(&t.namespace, &t.id)
            .any(|e| !eval_terminal(e));
        if current == Some(t.modify_index) && !waiting {
            remove_job(txn, (&t.namespace, &t.id), applied);
        }
    }
    for t in &plan.deployments {
        if txn.state().deployment(&t.id).map(|d| d.modify_index) == Some(t.modify_index) {
            txn.delete_deployment(&t.id);
        }
    }
    for t in &plan.nodes {
        if txn.state().node(&t.id).map(|n| n.modify_index) == Some(t.modify_index) {
            txn.delete_node(&t.id);
            applied.removed_nodes.push(t.id.clone());
        }
    }
}

/// Deployment changes (each only if the deployment is still at the index
/// it was decided at, or has not ended, if that is enough, and stamped with `now` as
/// its `ModifyTime`:
/// recorded, `events.json` indexes 20, 21 and 29), allocation health, the marks of
/// failed allocations, and their evaluations. A change that comes too late is left
/// out, with the evaluation that it names.
fn deployments(
    txn: &mut Txn<'_>,
    writes: DeploymentWrites,
    now: i64,
    applied: &mut Applied,
    allocs_written: &mut Vec<(String, String)>,
) {
    let mut late = Vec::new();
    for u in writes.updates {
        let current = txn.state().deployment(&u.id);
        let ended = |d: &Deployment| DEPLOYMENT_TERMINAL.contains(&d.status.as_str());
        let current = current.filter(|d| {
            if u.unless_ended {
                !ended(d)
            } else {
                d.modify_index == u.modify_index
            }
        });
        let Some(d) = current.map(|d| d.as_ref().clone()) else {
            applied.updated = Some(false);
            late.push(u.evaluation);
            continue;
        };
        applied.updated.get_or_insert(true);
        // A deployment that ends on its own write refreshes its job's
        // status (plan Q119: an active deployment keeps the job running);
        // its creation and other updates do not (`events.json`, index 4).
        if !DEPLOYMENT_TERMINAL.contains(&d.status.as_str())
            && DEPLOYMENT_TERMINAL.contains(&u.status.as_str())
        {
            allocs_written.push((d.namespace.clone(), d.job_id.clone()));
        }
        let mut d = Deployment {
            status: u.status,
            status_description: u.status_description,
            modify_time: now,
            ..d
        };
        let promoted = u.promote.iter().map(|p| (p, true));
        for (p, promote) in promoted.chain(u.restarted.iter().map(|p| (p, false))) {
            if let Some(Some(g)) = d.task_groups.as_mut().and_then(|g| g.get_mut(&p.group)) {
                g.promoted |= promote;
                // One that is written meanwhile may be later.
                let set = &g.require_progress_by;
                let by = p.require_progress_by.map(go_time);
                let by = by.filter(|by| !u.unless_ended || unix_nanos(by) > unix_nanos(set));
                if let Some(by) = by {
                    g.require_progress_by = by;
                }
            }
        }
        if u.canaries {
            end_canaries(txn, &d.id, &u.promote, applied);
        }
        if u.stable {
            mark_stable(txn, &d, applied);
        }
        if let Some(version) = u.revert_to {
            let current = txn.state().job(&d.namespace, &d.job_id);
            let seen = |v: u64| current.is_some_and(|j| j.version == v);
            if u.seen_version.is_none_or(seen) {
                revert(txn, &d, version, applied);
            } else {
                d.status_description = d.status_description.replace(&rolling_back(version), "");
            }
        }
        deployment(txn, d);
    }
    for h in writes.alloc_health {
        let Some(mut a) = txn.state().alloc(&h.alloc_id).map(|a| a.as_ref().clone()) else {
            continue;
        };
        set_health(&mut a, h.healthy, go_time(h.at), txn.index());
        allocs_written.push((a.namespace.clone(), a.job_id.clone()));
        alloc(txn, a, applied);
    }
    for id in writes.reschedule.into_values().flatten() {
        let failed = |a: &&Arc<Allocation>| {
            a.client_status == ALLOC_FAILED && a.desired_status == DESIRED_RUN
        };
        let Some(a) = txn.state().alloc(&id).filter(failed) else {
            continue;
        };
        let mut a = a.as_ref().clone();
        a.desired_transition.reschedule = Some(true);
        allocs_written.push((a.namespace.clone(), a.job_id.clone()));
        alloc(txn, a, applied);
    }
    // The watcher's evaluations take the write's time (recorded).
    for e in writes.evals {
        if late.contains(&e.id) {
            continue;
        }
        let e = Evaluation {
            create_time: now,
            modify_time: now,
            ..e.as_ref().clone()
        };
        applied.evals.push(eval(txn, e));
    }
}

/// Sets the health of `a` in its deployment, in the write at `index`; a canary
/// stays one.
fn set_health(a: &mut Allocation, healthy: bool, timestamp: GoTime, index: u64) {
    let canary = a.deployment_status.as_ref().is_some_and(|s| s.canary);
    a.deployment_status = Some(Box::new(AllocDeploymentStatus {
        healthy: Some(healthy),
        timestamp,
        modify_index: index,
        canary,
    }));
}

/// Whether the canaries of `group` in the deployment `id` are promoted.
fn promoted(state: &State, id: &str, group: &str) -> bool {
    let groups = state.deployment(id).and_then(|d| d.task_groups.as_ref());
    let group = groups.and_then(|g| g.get(group)?.as_ref());
    group.is_some_and(|g| g.promoted)
}

/// Makes normal allocations of the live canaries of the deployment `id` in the
/// `promoted` groups.
fn end_canaries(txn: &mut Txn<'_>, id: &str, promoted: &[Promotion], applied: &mut Applied) {
    let of = |a: &Allocation| promoted.iter().any(|p| p.group == a.task_group);
    let allocs = txn.state().allocs_by_deployment(id);
    let canaries = allocs.filter(|a| is_live(a) && canary(a) && of(a));
    let canaries: Vec<Allocation> = canaries.map(|a| a.as_ref().clone()).collect();
    for a in canaries {
        let status = a.deployment_status.map(|s| {
            Box::new(AllocDeploymentStatus {
                canary: false,
                modify_index: txn.index(),
                ..*s
            })
        });
        let a = Allocation {
            deployment_status: status,
            ..a
        };
        write_alloc(txn, a, true, applied);
    }
}

/// Marks the deployment's job version stable, and the job if it still is
/// that version.
fn mark_stable(txn: &mut Txn<'_>, d: &Deployment, applied: &mut Applied) {
    if let Some(v) = txn
        .state()
        .job_version(&d.namespace, &d.job_id, d.job_version)
    {
        txn.upsert_job_version(Job {
            stable: true,
            ..v.as_ref().clone()
        });
    }
    if let Some(j) = txn
        .state()
        .job(&d.namespace, &d.job_id)
        .filter(|j| j.version == d.job_version)
        .map(|j| j.as_ref().clone())
    {
        let job = Arc::new(Job {
            stable: true,
            modify_index: txn.index(),
            ..j
        });
        txn.upsert_job(Arc::clone(&job));
        applied.jobs.push(job);
    }
}

/// Rolls the job back to `version`: a new version with its specification
/// (its status is then refreshed with the other written jobs).
fn revert(txn: &mut Txn<'_>, d: &Deployment, version: u64, applied: &mut Applied) {
    let index = txn.index();
    let (Some(old), Some(current)) = (
        txn.state().job_version(&d.namespace, &d.job_id, version),
        txn.state().job(&d.namespace, &d.job_id),
    ) else {
        return;
    };
    let previous = current.version;
    let job = Arc::new(Job {
        version: current.version + 1,
        stable: false,
        create_index: current.create_index,
        modify_index: index,
        job_modify_index: index,
        submit_time: current.submit_time,
        ..old.as_ref().clone()
    });
    txn.upsert_job_version(Arc::clone(&job));
    txn.upsert_job(Arc::clone(&job));
    track_version(txn, &job, Some(previous), Source::Of(version));
    applied.jobs.push(job);
}

/// Deletes the evaluations `ids`: by ID all or none; by filter those
/// still there, skipping the ones that vanished since the route matched
/// them (provisional; plan Q128). An ID named twice is deleted once.
///
/// As the reference does (observed on the 2.0.7 reference, 2026-12-19 —
/// `docs/protocol/http-api.md` (`DELETE /v1/evaluations`); recorded
/// `system.toml`, `del-by-id`, `del-filter`, `pv-evals-after`): a delete
/// by ID moves the evaluations' index and writes the new status of each of
/// their jobs, as if it had run ([`status_after_eval_delete`]), leaving
/// their summaries alone, but writing the summary of each parent of a
/// child whose status it changed (recorded `backlog`
/// `pj-summary-after-delete`; plan Q134); a delete by filter moves no table
/// index and writes no job.
fn delete_evals(
    txn: &mut Txn<'_>,
    ids: &[String],
    by_filter: bool,
    applied: &mut Applied,
) -> Result<(), CommitError> {
    // A filter's match that vanished since the route chose it is skipped
    // (provisional, plan Q128).
    let missing = ids.iter().find(|id| txn.state().eval(id).is_none());
    if let Some(missing) = missing.filter(|_| !by_filter) {
        return Err(CommitError::NotFound {
            what: "eval",
            id: missing.clone(),
        });
    }
    let mut jobs = Vec::new();
    for id in ids {
        let deleted = if by_filter {
            txn.delete_eval_unindexed(id)
        } else {
            txn.delete_eval(id)
        };
        if let Some(e) = deleted {
            applied.removed_evals.push(id.clone());
            jobs.push((e.namespace.clone(), e.job_id.clone()));
        }
    }
    if by_filter {
        return Ok(());
    }
    jobs.sort();
    jobs.dedup();
    let mut parents = Vec::new();
    for (namespace, id) in jobs {
        let Some(job) = txn.state().job(&namespace, &id).map(|j| j.as_ref().clone()) else {
            continue;
        };
        let status = status_after_eval_delete(txn.state(), &job);
        if job.status != status {
            if !job.parent_id.is_empty() {
                parents.push((namespace, job.parent_id.clone()));
            }
            // The changed job does not go into `applied.jobs`: that would
            // make `refresh_touched` rewrite its summary, against the
            // observed "summaries left alone", and `job_committed` only
            // feeds the periodic dispatcher, whose parents never change
            // status on a delete.
            write_status(txn, job, status);
        }
    }
    // A child's parent counts it in its summary: only that is written, at
    // the delete's index; the parent itself, its status and its
    // ModifyIndex stay (recorded `backlog` `pj-after-delete`,
    // `pj-summary-after-delete`; plan Q134).
    parents.sort();
    parents.dedup();
    for (namespace, id) in parents {
        refresh_summary(txn, &namespace, &id);
    }
    Ok(())
}

/// Tells `leader` what a write committed at `index` changed: the tickets'
/// outcomes, then the evaluations, jobs and nodes. Tickets the leader no
/// longer waits for are ignored.
pub fn report(leader: &mut Leader, applied: &Applied, index: u64) {
    for &t in &applied.tickets {
        if !applied.refused.is_empty() {
            leader.refused(t, &applied.refused, index);
        }
        leader.committed(t, index);
    }
    for e in &applied.evals {
        leader.eval_committed(Arc::clone(e), index);
    }
    for j in &applied.jobs {
        leader.job_committed(Arc::clone(j), index);
    }
    for (namespace, id) in &applied.removed_jobs {
        leader.job_removed(namespace, id, index);
    }
    for n in &applied.nodes {
        leader.node_committed(n, index);
    }
    for id in &applied.removed_nodes {
        leader.node_removed(id);
    }
    for class in &applied.freed {
        leader.unblock(class, index);
    }
    for id in &applied.removed_evals {
        leader.eval_removed(id);
    }
    if let Some(v) = &applied.variable {
        leader.variable_committed(v);
    }
}

/// The write of a worker's plan `result`, with its job once (raft liveness plan
/// Q5): without the job of a stop, which [`planned_onto`] keeps as the state has
/// it, and without the plan's own in the other allocations, which
/// [`with_its_jobs`] puts back. Any other job stays. Of an allocation that is in
/// the state it has only the [`changes`].
///
/// A plan that updates an allocation stored without a job, as a restored archive
/// may hold, stays whole: that one would get the plan's job. So its size grows
/// with all its jobs and with what clients reported, and it can be too large for
/// the log.
fn plan_write(ticket: Ticket, mut result: PlanResult) -> Write {
    result.derived = true;
    result.away = true;
    result.checked = true;
    let request = &mut result.committed;
    let mut updates = request.upsert.values().flatten();
    if request.job.is_some() && updates.any(|a| a.job.is_none()) {
        return Write::Plan(ticket, result);
    }
    for a in request.stop.values_mut().flatten() {
        a.job = None;
    }
    let same = |a: &Allocation| {
        let both = a.job.as_ref().zip(request.job.as_ref());
        both.is_some_and(|(own, plans)| Arc::ptr_eq(own, plans) || own == plans)
    };
    for a in request.upsert.values_mut().flatten() {
        if same(a) {
            a.job = None;
        }
    }
    let lists = request.upsert.values_mut().chain(request.stop.values_mut());
    for a in lists.flatten().filter(|a| a.create_index != 0) {
        *a = changes(std::mem::take(a));
    }
    Write::PlanJobOnce(ticket, result)
}

/// Of a planned allocation that is in the state: what [`with_its_jobs`], [`plan`]
/// and [`planned_onto`] read. What its client reported can have megabytes.
fn changes(planned: Allocation) -> Allocation {
    Allocation {
        reschedule_tracker: no_placement(&planned),
        id: planned.id,
        namespace: planned.namespace,
        job_id: planned.job_id,
        create_index: planned.create_index,
        desired_status: planned.desired_status,
        desired_description: planned.desired_description,
        preempted_by_allocation: planned.preempted_by_allocation,
        client_status: planned.client_status,
        job: planned.job,
        followup_eval_id: planned.followup_eval_id,
        modify_time: planned.modify_time,
        ..Allocation::default()
    }
}

/// The plan of a [`Write::PlanJobOnce`] for [`plan`]: with the job the updates
/// lack, and without the allocations deleted since the applier saw them.
fn with_its_jobs(state: &State, mut result: PlanResult) -> PlanResult {
    let request = &mut result.committed;
    for list in request.upsert.values_mut().chain(request.stop.values_mut()) {
        list.retain(|a| a.create_index == 0 || state.alloc(&a.id).is_some());
    }
    if let Some(job) = &mut request.job {
        // Here once, not for each allocation: the two are compared whole.
        if let Some(held) = state.held_job(job) {
            *job = Arc::clone(held);
        }
        for a in request.upsert.values_mut().flatten() {
            a.job.get_or_insert_with(|| Arc::clone(job));
        }
    }
    result
}

/// The most evaluations in one write. One of 50 task groups that found no node
/// among 1000 classes encodes to 146 kB.
const EVALS_PER_WRITE: usize = 100;

/// The most bytes of encoded evaluations in one write (provisional), half of
/// what an entry may have. A larger one has a write of its own, and fits: the
/// entry that brought it into the state held it too, unless a restore did.
const EVAL_BYTES_PER_WRITE: usize = 8 << 20;

/// The most expired timers in one write: its apply evaluates the jobs of each
/// node, 64 ms for 50 jobs each and 150 ms for twice as many nodes (measured).
const EXPIRED_PER_WRITE: usize = 500;

/// The most bytes of lapsed locks in one write (provisional), each counted with
/// [`LAPSE`], its names and its ID: some 500 locks, or a larger one alone. A
/// client chooses the namespace and the ID, and only the body of 1 MiB that
/// names them bounds them: 3 MiB, since a byte that is no UTF-8 becomes three.
const LAPSES_PER_WRITE: usize = 1 << 20;

/// What a lapsed lock counts beside its names and its ID: more than it encodes
/// to, since its apply copies the variable, which may have 64 KiB.
const LAPSE: usize = 2 << 10;

/// `items` in order, in lists of at most `most` in `size` each; one that is
/// larger by itself has its own.
pub(crate) fn packed<T>(
    items: impl IntoIterator<Item = T>,
    most: usize,
    size: impl Fn(&T) -> usize,
) -> Vec<Vec<T>> {
    let mut lists: Vec<Vec<T>> = Vec::new();
    let mut left = 0;
    for item in items {
        let needs = size(&item);
        match lists.last_mut() {
            Some(list) if needs <= left => {
                list.push(item);
                left -= needs;
            }
            _ => {
                lists.push(vec![item]);
                left = most.saturating_sub(needs);
            }
        }
    }
    lists
}

/// The writes of `outbox`, in the order of its fields; each expiry gets its
/// seed and each periodic launch's evaluation its ID from `ids`, and each plan
/// carries its job once. What grows with the cluster goes in several writes,
/// each complete by itself: the log may take only the first of them (raft
/// liveness plan Q5).
#[must_use]
pub fn writes_of(outbox: Outbox, ids: &dyn IdGen) -> Vec<Write> {
    let mut writes = Vec::new();
    // Each counts for its share of the number at least.
    let size = |e: &Arc<Evaluation>| {
        let bytes = kiyome_codec::to_vec(e).map_or(usize::MAX, |b| b.len());
        bytes.max(EVAL_BYTES_PER_WRITE / EVALS_PER_WRITE)
    };
    let cancel = packed(outbox.cancel, EVAL_BYTES_PER_WRITE, size);
    writes.extend(cancel.into_iter().map(Write::Cancel));
    let failed = packed(outbox.failed, EVAL_BYTES_PER_WRITE, size);
    writes.extend(failed.into_iter().map(Write::Failed));
    let expired = outbox.expired.chunks(EXPIRED_PER_WRITE);
    writes.extend(expired.map(|c| Write::NodesExpired {
        expired: c.to_vec(),
        seed: ids.generate().to_string(),
        away: true,
        recorded: true,
    }));
    writes.extend(outbox.drain.into_iter().map(Write::Drain));
    // One each: a launch holds its whole job.
    writes.extend(outbox.launches.into_iter().map(|l| {
        let eval_id = ids.generate().to_string();
        Write::Launches(vec![(l, eval_id)])
    }));
    // A collection is written in its parts, one write each (plan Q126).
    writes.extend(outbox.gc.parts().into_iter().map(Write::Gc));
    if !outbox.deployments.is_empty() {
        let parts = outbox.deployments.parts();
        writes.extend(parts.into_iter().map(Write::Deployments));
    }
    let size = |l: &variables::LockLapse| LAPSE + l.namespace.len() + l.path.len() + l.id.len();
    let lapses = packed(outbox.lapses, LAPSES_PER_WRITE, size);
    writes.extend(lapses.into_iter().map(Write::LapseLocks));
    writes.extend(outbox.plans.into_iter().map(|(t, r)| plan_write(t, r)));
    writes.extend(outbox.evals.into_iter().map(|(t, w)| Write::Evals(t, w)));
    writes
}

/// Writes `pool`, keeping the stored one's `CreateIndex`, defaulting its
/// node identity TTL and hashing it (plan Q73).
fn upsert_node_pool(txn: &mut Txn<'_>, pool: NodePool) -> Result<(), CommitError> {
    node_pools::validate(&pool).map_err(CommitError::Rejected)?;
    let index = txn.index();
    let create_index = txn
        .state()
        .node_pool(&pool.name)
        .map_or(index, |p| p.create_index);
    let mut pool = NodePool {
        create_index,
        modify_index: index,
        node_identity_ttl: if pool.node_identity_ttl == 0 {
            node_pools::DEFAULT_NODE_IDENTITY_TTL
        } else {
            pool.node_identity_ttl
        },
        ..pool
    };
    pool.hash = Some(Bytes(node_pools::pool_hash(&pool)));
    txn.upsert_node_pool(pool);
    Ok(())
}

/// Creates the pool a node names when it does not exist, as the public
/// client docs say for `node_pool` (the built-ins are never created here).
fn ensure_pool(txn: &mut Txn<'_>, name: &str) {
    let builtin = name == node_pools::POOL_ALL || name == node_pools::POOL_DEFAULT;
    if name.is_empty() || builtin || txn.state().node_pool(name).is_some() {
        return;
    }
    let index = txn.index();
    let mut pool = NodePool {
        name: name.to_owned(),
        create_index: index,
        modify_index: index,
        node_identity_ttl: node_pools::DEFAULT_NODE_IDENTITY_TTL,
        ..NodePool::default()
    };
    pool.hash = Some(Bytes(node_pools::pool_hash(&pool)));
    txn.upsert_node_pool(pool);
}

/// Deletes the pool `name` unless it is built in or non-terminal jobs or
/// nodes use it (recorded texts, plan Q73).
fn delete_node_pool(txn: &mut Txn<'_>, name: &str, region: &str) -> Result<(), CommitError> {
    if name == node_pools::POOL_ALL {
        return Err(CommitError::Failed(format!(
            "deleting node pool {name:?} is not allowed"
        )));
    }
    let state = txn.state();
    if state.node_pool(name).is_none() {
        return Err(CommitError::Failed(format!("node pool {name} not found")));
    }
    let mut in_use = Vec::new();
    if state
        .jobs()
        .any(|j| j.node_pool == name && j.status != JOB_DEAD)
    {
        in_use.push(format!(
            "node pool {name:?} has non-terminal jobs in regions: [{region}]"
        ));
    }
    if state.nodes_by_pool(name).next().is_some() {
        in_use.push(format!(
            "node pool {name:?} has nodes in regions: [{region}]"
        ));
    }
    if !in_use.is_empty() {
        return Err(CommitError::Failed(multierror_texts(&in_use)));
    }
    if name == node_pools::POOL_DEFAULT {
        // Provisional: only a `default` in use was recorded.
        return Err(CommitError::Failed(format!(
            "deleting node pool {name:?} is not allowed"
        )));
    }
    txn.delete_node_pool(name);
    Ok(())
}

/// `LastDrain.AccessorID` without ACLs (recorded).
pub const ACCESSOR_ACLS_DISABLED: &str = "token:acls-disabled";
/// `LastDrain.Status` of a running drain (recorded).
pub const DRAIN_DRAINING: &str = "draining";
/// `LastDrain.Status` of a cancelled drain (recorded with `curl`).
pub const DRAIN_CANCELED: &str = "canceled";
/// The node event of a drain set (recorded).
pub const EVENT_DRAIN_SET: &str = "Node drain strategy set";
/// The node event of a drain cancelled (recorded with `curl`).
pub const EVENT_DRAIN_DISABLED: &str = "Node drain disabled";
/// The node event of a drain completed (recorded).
pub const EVENT_DRAIN_COMPLETE: &str = "Node drain complete";
/// The subsystem of drain events (recorded).
pub const SUBSYSTEM_DRAIN: &str = "Drain";

/// `now` cut to whole seconds, as `LastDrain` keeps its times (recorded).
fn whole_second(now: i64) -> GoTime {
    now_time(now - now.rem_euclid(NANOS))
}

/// Appends the event `message` of `subsystem` to `n` at `index`.
fn push_event(
    index: u64,
    n: &mut Node,
    (subsystem, message): (&str, &str),
    details: Option<IndexMap<String, String>>,
    now: i64,
) {
    n.events.get_or_insert_with(Vec::new).push(NodeEvent {
        create_index: index,
        details,
        message: message.to_owned(),
        subsystem: subsystem.to_owned(),
        timestamp: now_time(now),
    });
}

/// Sets or cancels the node's drain and restores its eligibility with
/// `mark_eligible` (plan Q74).
fn set_drain(
    txn: &mut Txn<'_>,
    id: String,
    strategy: Option<DrainSpec>,
    mark_eligible: bool,
    meta: Option<IndexMap<String, String>>,
    now: i64,
) -> Result<Arc<Node>, CommitError> {
    let index = txn.index();
    let mut n = txn
        .state()
        .node(&id)
        .map(|n| n.as_ref().clone())
        .ok_or(CommitError::NotFound { what: "node", id })?;
    // MarkEligible applies when a drain is disabled, not set (public node
    // API docs).
    let mark_eligible = mark_eligible && strategy.is_none();
    if let Some(spec) = strategy {
        let force_deadline = if spec.deadline > 0 {
            now_time(now.saturating_add(spec.deadline))
        } else {
            GoTime::default()
        };
        "ineligible".clone_into(&mut n.scheduling_eligibility);
        n.drain_strategy = Some(Box::new(DrainStrategy {
            deadline: spec.deadline,
            force_deadline,
            ignore_system_jobs: spec.ignore_system_jobs,
            started_at: now_time(now),
        }));
        n.last_drain = Some(Box::new(DrainMetadata {
            accessor_id: ACCESSOR_ACLS_DISABLED.to_owned(),
            meta,
            started_at: whole_second(now),
            status: DRAIN_DRAINING.to_owned(),
            updated_at: whole_second(now),
        }));
        push_event(index, &mut n, (SUBSYSTEM_DRAIN, EVENT_DRAIN_SET), None, now);
    } else if n.drain_strategy.is_some() {
        n.drain_strategy = None;
        if let Some(last) = n.last_drain.as_deref_mut() {
            DRAIN_CANCELED.clone_into(&mut last.status);
            last.updated_at = whole_second(now);
        }
        push_event(
            index,
            &mut n,
            (SUBSYSTEM_DRAIN, EVENT_DRAIN_DISABLED),
            None,
            now,
        );
    }
    if mark_eligible {
        NODE_ELIGIBLE.clone_into(&mut n.scheduling_eligibility);
    }
    Ok(node(txn, n))
}

/// The client status of an allocation whose node is gone (provisional,
/// plan Q77).
pub const ALLOC_LOST: &str = "lost";

/// Deletes the node `id`, marking its live allocations lost (plan Q77).
fn purge_node(
    txn: &mut Txn<'_>,
    id: String,
    applied: &mut Applied,
    allocs_written: &mut Vec<(String, String)>,
) -> Result<(), CommitError> {
    if txn.state().node(&id).is_none() {
        return Err(CommitError::NotFound { what: "node", id });
    }
    let live: Vec<Allocation> = txn
        .state()
        .allocs_by_node(&id)
        .filter(|a| !CLIENT_TERMINAL.contains(&a.client_status.as_str()))
        .map(|a| a.as_ref().clone())
        .collect();
    for mut a in live {
        allocs_written.push((a.namespace.clone(), a.job_id.clone()));
        ALLOC_LOST.clone_into(&mut a.client_status);
        alloc(txn, a, applied);
    }
    txn.delete_node(&id);
    applied.removed_nodes.push(id);
    Ok(())
}

/// Writes `ns`, keeping the stored one's `CreateIndex` and hashing it
/// (plan Q81).
fn upsert_namespace(txn: &mut Txn<'_>, ns: Namespace) -> Result<(), CommitError> {
    namespaces::validate(&ns).map_err(CommitError::Failed)?;
    let index = txn.index();
    let create_index = txn
        .state()
        .namespace(&ns.name)
        .map_or(index, |n| n.create_index);
    let mut ns = Namespace {
        create_index,
        modify_index: index,
        ..ns
    };
    ns.hash = Some(Bytes(namespaces::namespace_hash(&ns)));
    txn.upsert_namespace(ns);
    Ok(())
}

/// Deletes the namespace `name` unless it is `default`, unknown, or
/// non-terminal jobs use it (recorded texts, plan Q82).
fn delete_namespace(txn: &mut Txn<'_>, name: &str, region: &str) -> Result<(), CommitError> {
    if name == namespaces::DEFAULT {
        return Err(CommitError::Failed(
            namespaces::ERR_DELETE_DEFAULT.to_owned(),
        ));
    }
    let state = txn.state();
    if state.namespace(name).is_none() {
        return Err(CommitError::Failed(namespaces::ERR_NOT_FOUND.to_owned()));
    }
    if state
        .jobs()
        .any(|j| j.namespace == name && j.status != JOB_DEAD)
    {
        return Err(CommitError::Failed(multierror_texts(&[format!(
            "namespace {name:?} has non-terminal jobs in regions: [{region}]"
        )])));
    }
    if state.variables(Some(name), "").next().is_some() {
        return Err(CommitError::Failed(multierror_texts(&[format!(
            "namespace {name:?} has variables associated with it in regions: [{region}]"
        )])));
    }
    txn.delete_namespace(name);
    Ok(())
}

/// Refuses a job whose namespace, then node pool, does not exist: each a
/// 500 multierror with the recorded text (plan Q83). Every write that
/// registers a job checks it in the write.
fn check_job_home(state: &State, job: &Job) -> Result<(), CommitError> {
    namespaces::check_job_namespace(state, job)
        .and_then(|()| node_pools::check_job_pool(state, job))
        .map_err(|e| CommitError::Failed(multierror_texts(&[e])))
}

/// Replaces the autopilot configuration unless `cas` names another
/// `ModifyIndex` (0 for none); keeps `CreateIndex` (plan Q104). Whether it
/// did.
fn set_autopilot_config(txn: &mut Txn<'_>, config: AutopilotConfig, cas: Option<u64>) -> bool {
    let index = txn.index();
    let current = txn.state().autopilot_config().cloned();
    let seen = current.as_ref().map_or(0, |c| c.modify_index);
    if cas.is_some_and(|c| c != seen) {
        return false;
    }
    txn.set_autopilot_config(AutopilotConfig {
        create_index: current.map_or(index, |c| c.create_index),
        modify_index: index,
        ..config
    });
    true
}

/// Replaces the scheduler configuration unless `cas` names another
/// `ModifyIndex` (0 for none); keeps `CreateIndex` (plan Q95). Whether it
/// did.
fn set_scheduler_config(
    txn: &mut Txn<'_>,
    config: SchedulerConfiguration,
    cas: Option<u64>,
) -> bool {
    let index = txn.index();
    let current = txn.state().scheduler_config().cloned();
    let seen = current.as_ref().map_or(0, |c| c.modify_index);
    if cas.is_some_and(|c| c != seen) {
        return false;
    }
    txn.set_scheduler_config(SchedulerConfiguration {
        create_index: current.map_or(index, |c| c.create_index),
        modify_index: index,
        ..config
    });
    true
}
