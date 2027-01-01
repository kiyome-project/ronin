//! Core garbage collection (spec 05 §3).
//!
//! The leader removes terminal objects from the state once they have been
//! terminal for a while, so they stay inspectable for a time and the state
//! does not grow without bound. Per the public server configuration and
//! garbage collection docs:
//!
//! - only terminal objects are collected, after a threshold: jobs after
//!   `job_gc_threshold` (4h), evaluations after `eval_gc_threshold` (1h),
//!   evaluations of batch jobs after `batch_eval_gc_threshold` (24h),
//!   deployments after `deployment_gc_threshold` (1h), nodes after
//!   `node_gc_threshold` (24h);
//! - jobs are looked at every `job_gc_interval` (5m), everything else every
//!   five minutes;
//! - allocations have no threshold of their own: they go with their
//!   evaluation, and an evaluation waits until its allocations are
//!   terminal;
//! - collecting a job also drops its remaining evaluations, deployments and
//!   allocations;
//! - the most recent evaluation of a batch job is kept;
//! - a forced collection (`nomad system gc`) ignores the thresholds; all
//!   other conditions still apply.
//!
//! Where the docs are silent, ronin chooses, and says so here:
//!
//! - "time in a terminal state" is the time since the object last changed:
//!   `ModifyTime` for evaluations, allocations and deployments,
//!   `StatusUpdatedAt` (seconds) for nodes, and for a job the latest of its
//!   `SubmitTime` and the changes of its evaluations, allocations and
//!   deployments. An object is collected when that is at least the
//!   threshold ago. A time that is not set (zero or negative) is unknown:
//!   only a forced collection takes such an object;
//! - a job is terminal when its status is `dead` and all its evaluations
//!   and allocations are terminal;
//! - an allocation is terminal when the client reports it `complete`,
//!   `failed` or `lost`: one told to stop may still run, and stays until
//!   the client says it stopped. It must also have been unchanged for the
//!   evaluation's threshold;
//! - the allocations of a batch job that still exists are kept when their
//!   evaluation is collected: they record work that is done, and without
//!   them the scheduler would run it again. Once the job is gone, they are
//!   collected on their own after the batch threshold, like any terminal
//!   allocation left without evaluation and job;
//! - a deployment stays while it is the latest of a job that still exists,
//!   or while a non-terminal allocation or evaluation refers to it;
//! - a down node is collected only when no allocation on it is
//!   non-terminal;
//! - other references to a collected object (a follow-up evaluation, a
//!   previous allocation) are left as they are.
//!
//! ACL tokens, CSI volumes and plugins, root keys and variables are not in
//! the state yet, so they are not collected yet.
//!
//! Like the other leader subsystems, the collector is synchronous and does
//! no I/O: it collects a [`GcPlan`] for the writer, which deletes. Each
//! object in the plan carries the `ModifyIndex` it was judged at; the
//! writer deletes it only if it is still at that index, so an object that
//! changed in between (a job registered again, a node back up) stays.
//! Deletes are idempotent, so a plan asked for again does no harm. A plan
//! is written in four parts ([`GcPlan::parts`]), as the reference writes a
//! forced collection (jobs HTTP API plan Q126; the timers' collections
//! likewise, provisional), and in more when it is large.
//!
//! Intervals shorter than [`MIN_INTERVAL`] are raised to it, so a zero
//! interval does not scan the state in a busy loop.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use jiff::Timestamp;
use kiyome_core::Clock;
use ronin_scheduler::alloc::CLIENT_TERMINAL;
use ronin_state::State;
use ronin_structs::{Allocation, Deployment, Evaluation, Job};
use serde::{Deserialize, Serialize};

use crate::commit::packed;

/// The shortest collection interval.
pub const MIN_INTERVAL: Duration = Duration::from_secs(1);

const EVAL_TERMINAL: [&str; 3] = ["complete", "failed", "canceled"];
const DEPLOYMENT_TERMINAL: [&str; 3] = ["successful", "failed", "cancelled"];
const JOB_DEAD: &str = "dead";
const JOB_BATCH: &str = "batch";
const NODE_DOWN: &str = "down";

/// The most objects of a kind in one part of a collection. 10,000 evaluations
/// and 10,000 allocations encode to 1.3 MB.
const PART: usize = 10_000;

/// The most bytes of the jobs' IDs and namespaces in one part (provisional): an
/// entry of the Raft log has at most 16 MiB. A dispatched job has its parent's ID
/// and a prefix in its own, 2,078 bytes at most.
const JOB_BYTES: usize = 800 * PART;

/// Garbage collection settings from the agent's `server` block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GcConfig {
    /// `job_gc_interval`.
    pub job_interval: Duration,
    /// `job_gc_threshold`.
    pub job_threshold: Duration,
    /// `eval_gc_threshold`.
    pub eval_threshold: Duration,
    /// `batch_eval_gc_threshold`.
    pub batch_eval_threshold: Duration,
    /// `deployment_gc_threshold`.
    pub deployment_threshold: Duration,
    /// `node_gc_threshold`.
    pub node_threshold: Duration,
    /// How often evaluations, deployments and nodes are looked at (not
    /// configurable in Nomad).
    pub interval: Duration,
}

impl Default for GcConfig {
    /// The documented defaults.
    fn default() -> Self {
        const MINUTE: u64 = 60;
        const HOUR: u64 = 60 * MINUTE;
        Self {
            job_interval: Duration::from_secs(5 * MINUTE),
            job_threshold: Duration::from_secs(4 * HOUR),
            eval_threshold: Duration::from_secs(HOUR),
            batch_eval_threshold: Duration::from_secs(24 * HOUR),
            deployment_threshold: Duration::from_secs(HOUR),
            node_threshold: Duration::from_secs(24 * HOUR),
            interval: Duration::from_secs(5 * MINUTE),
        }
    }
}

/// An object to delete if it is still at `modify_index`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Target {
    /// The object's ID.
    pub id: String,
    /// Its `ModifyIndex` when it was judged.
    pub modify_index: u64,
}

/// A job to delete, with its versions and summary, if it is still at
/// `modify_index`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct JobTarget {
    /// The job's namespace.
    pub namespace: String,
    /// The job's ID.
    pub id: String,
    /// Its `ModifyIndex` when it was judged.
    pub modify_index: u64,
}

/// What to delete. Every list is sorted by ID, one entry per object.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GcPlan {
    /// Jobs.
    pub jobs: Vec<JobTarget>,
    /// Evaluations.
    pub evals: Vec<Target>,
    /// Allocations.
    pub allocs: Vec<Target>,
    /// Deployments.
    pub deployments: Vec<Target>,
    /// Nodes.
    pub nodes: Vec<Target>,
}

impl GcPlan {
    /// Whether there is nothing to delete.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.jobs.is_empty()
            && self.evals.is_empty()
            && self.allocs.is_empty()
            && self.deployments.is_empty()
            && self.nodes.is_empty()
    }

    /// The plan split into the parts written one after the other, in the
    /// recorded order (jobs HTTP API plan Q126, `system.toml`): the
    /// evaluations with their allocations, the jobs, the deployments, then
    /// the nodes (provisional position). A part has at most [`PART`] objects
    /// of a kind, and [`JOB_BYTES`] of jobs. Empty parts are left out.
    ///
    /// The writing may end after any part, so an evaluation goes no earlier
    /// than its allocations: one left without it stays as long as its job.
    #[must_use]
    pub fn parts(&self) -> Vec<GcPlan> {
        let none = GcPlan::default;
        let mut allocs: Vec<_> = self.allocs.chunks(PART).collect();
        let mut evals = self.evals.chunks(PART);
        let shared = GcPlan {
            allocs: allocs.pop().unwrap_or_default().to_vec(),
            evals: evals.next().unwrap_or_default().to_vec(),
            ..none()
        };
        let allocs = allocs.into_iter().map(|c| GcPlan {
            allocs: c.to_vec(),
            ..none()
        });
        let evals = evals.map(|c| GcPlan {
            evals: c.to_vec(),
            ..none()
        });
        // Each counts for its share of the number at least.
        let size = |j: &JobTarget| (j.namespace.len() + j.id.len()).max(JOB_BYTES / PART);
        let jobs = packed(self.jobs.iter().cloned(), JOB_BYTES, size);
        let jobs = jobs.into_iter().map(|jobs| GcPlan { jobs, ..none() });
        let deployments = self.deployments.chunks(PART).map(|c| GcPlan {
            deployments: c.to_vec(),
            ..none()
        });
        let nodes = self.nodes.chunks(PART).map(|c| GcPlan {
            nodes: c.to_vec(),
            ..none()
        });
        allocs
            .chain([shared])
            .chain(evals)
            .chain(jobs)
            .chain(deployments)
            .chain(nodes)
            .filter(|p| !p.is_empty())
            .collect()
    }
}

/// Which collections to run, and how old objects must be.
#[derive(Debug, Clone, Copy)]
struct Pass<'a> {
    config: &'a GcConfig,
    now: Timestamp,
    jobs: bool,
    rest: bool,
    /// Ignore the thresholds.
    force: bool,
}

impl Pass<'_> {
    /// Whether `changed` (Unix nanoseconds) is at least `threshold` ago.
    /// An unset time is never old enough, unless forced.
    fn old(&self, changed_nanos: i64, threshold: Duration) -> bool {
        if self.force {
            return true;
        }
        if changed_nanos <= 0 {
            return false;
        }
        let threshold = i128::try_from(threshold.as_nanos()).unwrap_or(i128::MAX);
        self.now.as_nanosecond() - i128::from(changed_nanos) >= threshold
    }
}

/// Plans a collection of `state` at `now`: of jobs if `jobs`, of
/// evaluations, deployments and nodes if `rest`. `force` ignores the
/// thresholds.
#[must_use]
pub fn plan(
    state: &State,
    config: &GcConfig,
    now: Timestamp,
    jobs: bool,
    rest: bool,
    force: bool,
) -> GcPlan {
    let pass = Pass {
        config,
        now,
        jobs,
        rest,
        force,
    };
    let mut out = Sets::default();
    if pass.jobs {
        collect_jobs(state, &pass, &mut out);
    }
    if pass.rest {
        collect_evals(state, &pass, &mut out);
        collect_orphan_allocs(state, &pass, &mut out);
        collect_deployments(state, &pass, &mut out);
        collect_nodes(state, &pass, &mut out);
    }
    out.into_plan()
}

/// Object → `ModifyIndex`; a later insert of the same object wins.
#[derive(Debug, Default)]
struct Sets {
    jobs: BTreeMap<(String, String), u64>,
    evals: BTreeMap<String, u64>,
    allocs: BTreeMap<String, u64>,
    deployments: BTreeMap<String, u64>,
    nodes: BTreeMap<String, u64>,
}

fn targets(map: BTreeMap<String, u64>) -> Vec<Target> {
    map.into_iter()
        .map(|(id, modify_index)| Target { id, modify_index })
        .collect()
}

fn entries(list: Vec<Target>) -> impl Iterator<Item = (String, u64)> {
    list.into_iter().map(|t| (t.id, t.modify_index))
}

impl Sets {
    fn from_plan(plan: GcPlan) -> Self {
        Self {
            jobs: plan
                .jobs
                .into_iter()
                .map(|j| ((j.namespace, j.id), j.modify_index))
                .collect(),
            evals: entries(plan.evals).collect(),
            allocs: entries(plan.allocs).collect(),
            deployments: entries(plan.deployments).collect(),
            nodes: entries(plan.nodes).collect(),
        }
    }

    fn extend(&mut self, plan: GcPlan) {
        let more = Self::from_plan(plan);
        self.jobs.extend(more.jobs);
        self.evals.extend(more.evals);
        self.allocs.extend(more.allocs);
        self.deployments.extend(more.deployments);
        self.nodes.extend(more.nodes);
    }

    fn into_plan(self) -> GcPlan {
        GcPlan {
            jobs: self
                .jobs
                .into_iter()
                .map(|((namespace, id), modify_index)| JobTarget {
                    namespace,
                    id,
                    modify_index,
                })
                .collect(),
            evals: targets(self.evals),
            allocs: targets(self.allocs),
            deployments: targets(self.deployments),
            nodes: targets(self.nodes),
        }
    }
}

pub(crate) fn eval_terminal(eval: &Evaluation) -> bool {
    EVAL_TERMINAL.contains(&eval.status.as_str())
}

fn alloc_terminal(alloc: &Allocation) -> bool {
    CLIENT_TERMINAL.contains(&alloc.client_status.as_str())
}

fn deployment_terminal(deployment: &Deployment) -> bool {
    DEPLOYMENT_TERMINAL.contains(&deployment.status.as_str())
}

/// Dead jobs whose evaluations and allocations are all terminal, unchanged
/// for `job_gc_threshold`; with their evaluations, allocations and
/// deployments.
fn collect_jobs(state: &State, pass: &Pass<'_>, out: &mut Sets) {
    for job in state.jobs().filter(|j| j.status == JOB_DEAD) {
        let evals: Vec<&Arc<Evaluation>> = state.evals_by_job(&job.namespace, &job.id).collect();
        let allocs: Vec<&Arc<Allocation>> = state.allocs_by_job(&job.namespace, &job.id).collect();
        let deployments: Vec<&Arc<Deployment>> =
            state.deployments_by_job(&job.namespace, &job.id).collect();
        if !evals.iter().all(|e| eval_terminal(e)) || !allocs.iter().all(|a| alloc_terminal(a)) {
            continue;
        }
        let changed = evals
            .iter()
            .map(|e| e.modify_time)
            .chain(allocs.iter().map(|a| a.modify_time))
            .chain(deployments.iter().map(|d| d.modify_time))
            .fold(job.submit_time, i64::max);
        if !pass.old(changed, pass.config.job_threshold) {
            continue;
        }
        out.jobs
            .insert((job.namespace.clone(), job.id.clone()), job.modify_index);
        out.evals
            .extend(evals.iter().map(|e| (e.id.clone(), e.modify_index)));
        out.allocs
            .extend(allocs.iter().map(|a| (a.id.clone(), a.modify_index)));
        out.deployments
            .extend(deployments.iter().map(|d| (d.id.clone(), d.modify_index)));
    }
}

/// The job of `eval` if it still exists and is a live batch job.
fn live_batch_job<'a>(state: &'a State, eval: &Evaluation) -> Option<&'a Arc<Job>> {
    state
        .job(&eval.namespace, &eval.job_id)
        .filter(|j| j.r#type == JOB_BATCH && j.status != JOB_DEAD)
}

/// Terminal evaluations, unchanged for their threshold, whose allocations
/// are terminal and unchanged as long; with those allocations.
fn collect_evals(state: &State, pass: &Pass<'_>, out: &mut Sets) {
    // The most recent evaluation of each batch job is kept.
    let mut latest_batch: HashSet<&str> = HashSet::new();
    for job in state.jobs().filter(|j| j.r#type == JOB_BATCH) {
        if let Some(e) = state
            .evals_by_job(&job.namespace, &job.id)
            .max_by_key(|e| (e.create_index, &e.id))
        {
            latest_batch.insert(&e.id);
        }
    }
    for eval in state.evals().filter(|e| eval_terminal(e)) {
        if latest_batch.contains(eval.id.as_str()) {
            continue;
        }
        let threshold = if eval.r#type == JOB_BATCH {
            pass.config.batch_eval_threshold
        } else {
            pass.config.eval_threshold
        };
        if !pass.old(eval.modify_time, threshold) {
            continue;
        }
        let allocs: Vec<&Arc<Allocation>> = state.allocs_by_eval(&eval.id).collect();
        if !allocs
            .iter()
            .all(|a| alloc_terminal(a) && pass.old(a.modify_time, threshold))
        {
            continue;
        }
        out.evals.insert(eval.id.clone(), eval.modify_index);
        if live_batch_job(state, eval).is_none() {
            out.allocs
                .extend(allocs.iter().map(|a| (a.id.clone(), a.modify_index)));
        }
    }
}

/// Terminal allocations left without evaluation and job (a live batch
/// job's, once the job is purged), unchanged for their evaluation
/// threshold.
fn collect_orphan_allocs(state: &State, pass: &Pass<'_>, out: &mut Sets) {
    for alloc in state.allocs().filter(|a| alloc_terminal(a)) {
        if state.eval(&alloc.eval_id).is_some()
            || state.job(&alloc.namespace, &alloc.job_id).is_some()
        {
            continue;
        }
        let batch = alloc.job.as_deref().is_some_and(|j| j.r#type == JOB_BATCH);
        let threshold = if batch {
            pass.config.batch_eval_threshold
        } else {
            pass.config.eval_threshold
        };
        if pass.old(alloc.modify_time, threshold) {
            out.allocs.insert(alloc.id.clone(), alloc.modify_index);
        }
    }
}

/// Terminal deployments unchanged for `deployment_gc_threshold`, except
/// the latest of a job that still exists.
fn collect_deployments(state: &State, pass: &Pass<'_>, out: &mut Sets) {
    for d in state.deployments().filter(|d| deployment_terminal(d)) {
        if !pass.old(d.modify_time, pass.config.deployment_threshold) {
            continue;
        }
        let latest = state.job(&d.namespace, &d.job_id).is_some()
            && state
                .deployments_by_job(&d.namespace, &d.job_id)
                .max_by_key(|x| (x.create_index, &x.id))
                .is_some_and(|x| x.id == d.id);
        let in_use = state
            .allocs_by_deployment(&d.id)
            .any(|a| !alloc_terminal(a))
            || state
                .evals_by_job(&d.namespace, &d.job_id)
                .any(|e| e.deployment_id == d.id && !eval_terminal(e));
        if !latest && !in_use {
            out.deployments.insert(d.id.clone(), d.modify_index);
        }
    }
}

/// Down nodes unchanged for `node_gc_threshold` without a non-terminal
/// allocation.
fn collect_nodes(state: &State, pass: &Pass<'_>, out: &mut Sets) {
    for node in state.nodes().filter(|n| n.status == NODE_DOWN) {
        let changed = node.status_updated_at.saturating_mul(1_000_000_000);
        if pass.old(changed, pass.config.node_threshold)
            && state.allocs_by_node(&node.id).all(|a| alloc_terminal(a))
        {
            out.nodes.insert(node.id.clone(), node.modify_index);
        }
    }
}

/// The leader's garbage collector: runs [`plan`] on its intervals. See the
/// module docs.
#[derive(Debug)]
pub struct CoreGc {
    config: GcConfig,
    clock: Arc<dyn Clock>,
    enabled: bool,
    /// Next job collection, in monotonic clock time.
    next_jobs: Option<Duration>,
    /// Next collection of everything else, in monotonic clock time.
    next_rest: Option<Duration>,
    plan: GcPlan,
}

impl CoreGc {
    /// A disabled collector. The leader enables it on gaining leadership.
    #[must_use]
    pub fn new(config: GcConfig, clock: Arc<dyn Clock>) -> Self {
        Self {
            config,
            clock,
            enabled: false,
            next_jobs: None,
            next_rest: None,
            plan: GcPlan::default(),
        }
    }

    /// Enables or disables the collector. Enabling starts both intervals
    /// from now; disabling drops everything.
    pub fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
        self.plan = GcPlan::default();
        if enabled {
            let now = self.clock.monotonic();
            self.next_jobs = Some(now.saturating_add(self.job_interval()));
            self.next_rest = Some(now.saturating_add(self.interval()));
        } else {
            self.next_jobs = None;
            self.next_rest = None;
        }
    }

    /// Whether the collector runs.
    #[must_use]
    pub fn enabled(&self) -> bool {
        self.enabled
    }

    /// When [`CoreGc::tick`] next has work, in monotonic clock time.
    #[must_use]
    pub fn next_deadline(&self) -> Option<Duration> {
        [self.next_jobs, self.next_rest].into_iter().flatten().min()
    }

    /// Runs the collections that are due on the committed `state`.
    pub fn tick(&mut self, state: &State) {
        let now = self.clock.monotonic();
        let jobs = self.next_jobs.is_some_and(|d| d <= now);
        let rest = self.next_rest.is_some_and(|d| d <= now);
        if jobs {
            self.next_jobs = Some(now.saturating_add(self.job_interval()));
        }
        if rest {
            self.next_rest = Some(now.saturating_add(self.interval()));
        }
        if jobs || rest {
            let found = plan(state, &self.config, self.clock.now(), jobs, rest, false);
            self.merge(found);
        }
    }

    /// Collects everything terminal now, ignoring the thresholds
    /// (`nomad system gc`). Returns `false` when not leading.
    pub fn force(&mut self, state: &State) -> bool {
        if !self.enabled {
            return false;
        }
        let found = plan(state, &self.config, self.clock.now(), true, true, true);
        self.merge(found);
        true
    }

    fn job_interval(&self) -> Duration {
        self.config.job_interval.max(MIN_INTERVAL)
    }

    fn interval(&self) -> Duration {
        self.config.interval.max(MIN_INTERVAL)
    }

    /// Adds `found` to the plan not taken yet; for an object in both, the
    /// later judgement (its index) wins.
    fn merge(&mut self, found: GcPlan) {
        let mut sets = Sets::from_plan(std::mem::take(&mut self.plan));
        sets.extend(found);
        self.plan = sets.into_plan();
    }

    /// Takes the deletes collected so far.
    pub fn take(&mut self) -> GcPlan {
        std::mem::take(&mut self.plan)
    }
}
