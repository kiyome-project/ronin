//! The deployment watcher (spec 05 §3).
//!
//! A deployment rolls a new job version out, group by group, at
//! `update.max_parallel` at a time, optionally behind canaries. The
//! schedulers place the allocations; the watcher follows their health and
//! moves the deployment on. Per the public `update` block, deployment API
//! and CLI docs:
//!
//! - an allocation is healthy after `min_healthy_time`, or unhealthy after
//!   `healthy_deadline` (the client reports it; with `health_check =
//!   "manual"`, the operator does through the allocation-health API);
//! - each group must make progress: the `progress_deadline` timer starts
//!   with the group's first allocation and restarts when an allocation
//!   becomes healthy or the deployment is promoted. When it runs out, the
//!   deployment fails. With zero, the first allocation marked unhealthy
//!   fails the deployment instead; otherwise an unhealthy allocation is
//!   replaced and only the deadline counts;
//! - one that has failed is marked (`DesiredTransition.Reschedule`) with an
//!   evaluation, if its `reschedule` block replaces it: until then the schedulers
//!   leave it alone. An unhealthy one that failed and is not replaced any more
//!   fails the deployment (recorded, `allocs.json`, `again-service`, `rolling` and
//!   `exits`);
//! - marking an allocation unhealthy through the allocation-health API
//!   fails the deployment;
//! - canaries wait for promotion; with `auto_promote` on every group that
//!   has canaries, they are promoted once all are healthy. Promoting by
//!   hand needs healthy canaries too;
//! - the deployment is successful when every group has its desired number
//!   of healthy allocations (after promotion, if it has canaries). The job
//!   version is then stable;
//! - a failed deployment with `auto_revert` rolls back to the most recent
//!   stable version of the job, if its specification differs;
//! - statuses and descriptions are the documented ones: `running`,
//!   `successful`, `failed`; "Deployment is running but requires manual
//!   promotion", "Deployment completed successfully", "Failed due to
//!   unhealthy allocations", "Failed due to progress deadline", "Deployment
//!   marked as failed", each with " - rolling back to job version N" on a
//!   revert.
//!
//! Where the docs are silent, ronin chooses, and says so here:
//!
//! - health counts come from the allocations' reported health, not from the
//!   counters in the deployment, which only show what was placed and reported
//!   and never fall when an allocation stops, and only allocations still desired to
//!   run and not stopped on their client count; progress made by one that
//!   stopped since still counts for the deadline;
//! - a group whose canaries are all healthy, waiting for promotion, has no
//!   progress deadline while it waits: nothing it does can make progress;
//! - a deployment without task groups is left alone;
//! - auto-revert rolls back to a stable version older than the
//!   deployment's, and not if a newer one was registered meanwhile, also not
//!   just before the failure is applied: that one would be undone;
//! - an allocation becoming healthy creates an evaluation of the job
//!   (`deployment-watcher`, as in the docs' `eval list` sample) so the
//!   schedulers place the next batch; so do a promotion, a failure, by
//!   hand or not (recorded), and a running deployment the watcher sees for the first time
//!   with healthy allocations (as when a leader takes over, since it may
//!   have missed a change; plan Q118, provisional). An evaluation whose
//!   update turns out stale only makes the schedulers look once more;
//! - a group with no allocation yet has no progress deadline. Its first allocation
//!   sets `RequireProgressBy`, and each one that becomes healthy moves it, in the
//!   write that brings them (recorded, `snapshot.json`), never to an earlier time.
//!
//! Recorded against the 2.0.7 reference (`deployments.toml`, jobs HTTP API
//! plan Q67–Q69):
//!
//! - pausing sets `paused`, "Deployment is paused", with no evaluation;
//!   resuming sets `running`, "Deployment is running", with an evaluation
//!   in the same write. Both set every group's progress deadline
//!   (`RequireProgressBy`) from their time: recorded set from the pause on
//!   (`events.json` indexes 20, 21 and 29) where the new deployment had
//!   none (4); restarting it at each is provisional. A paused
//!   deployment does not move: [`DeploymentWatcher::update`] passes it
//!   over (provisional, after the public `deployment pause` docs);
//! - a promotion names every group with waiting canaries, or the named
//!   ones of those; other names are passed over, and promoting nothing is
//!   an update that changes only the index, with an evaluation. A
//!   promotion while paused stays paused;
//! - promote, pause, fail and set health refuse a terminal deployment
//!   (`successful`, `failed`, `cancelled`) with `can't {action} terminal
//!   deployment`; they work on a paused one.
//!
//! A deployment the watcher sees for the first time without healthy
//! allocations is not evaluated (`events.json`: none for the deployment
//! created at index 4). A watcher evaluation carries no `JobModifyIndex`
//! (zero, left out) and takes the write's time as its `CreateTime` and
//! `ModifyTime` (recorded at index 21; plan Q118).
//!
//! Unblocking multiregion deployments waits for multiregion. Cancelling a
//! deployment for a newer job version is the schedulers' part.
//!
//! The watcher keeps no deployment state of its own: [`DeploymentWatcher::update`]
//! recomputes from the committed state. Each update it asks for names the
//! deployment's `ModifyIndex`, which each count moves too; it is not asked
//! for again until the deployment changes, and the writer applies it only if the deployment is
//! still at that index, applying updates in order. A successful update
//! marks the job version stable in the same write, so a stale one does
//! not. Of what is asked by hand only a promotion depends on the index: a
//! pause, a resume and a failure apply unless the deployment has ended
//! ([`DeploymentUpdate::unless_ended`]). Each write is asked
//! for once; the writer retries a failed write. Many go in several log entries ([`DeploymentWrites::parts`]).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use indexmap::IndexMap;
use jiff::Timestamp;
use kiyome_core::{Clock, IdGen};
use ronin_scheduler::alloc::is_live;
use ronin_scheduler::reschedule::failed_at;
use ronin_state::State;
use ronin_structs::go::GoTime;
use ronin_structs::{Allocation, Deployment, DeploymentState, Evaluation, Job};
use serde::{Deserialize, Serialize};

use crate::commit::{ALLOC_FAILED, packed, to_reschedule};
use crate::leader::{EVAL_PENDING, wall_deadline};
use crate::plan_request::DESIRED_RUN;

/// Deployment status: rolling out.
pub const DEPLOYMENT_RUNNING: &str = "running";
/// Deployment status: paused by hand (recorded).
pub const DEPLOYMENT_PAUSED: &str = "paused";
/// Deployment status: done.
pub const DEPLOYMENT_SUCCESSFUL: &str = "successful";
/// Deployment status: given up.
pub const DEPLOYMENT_FAILED: &str = "failed";
/// Evaluation trigger for the deployment watcher.
pub const TRIGGER_DEPLOYMENT_WATCHER: &str = "deployment-watcher";

const DESC_NEEDS_PROMOTION: &str = "Deployment is running but requires manual promotion";
const DESC_SUCCESSFUL: &str = "Deployment completed successfully";
const DESC_UNHEALTHY: &str = "Failed due to unhealthy allocations";
const DESC_PROGRESS: &str = "Failed due to progress deadline";
const DESC_MARKED_FAILED: &str = "Deployment marked as failed";
/// The description of a paused deployment (recorded).
pub const DESC_PAUSED: &str = "Deployment is paused";
/// The description of a resumed or promoted deployment (recorded).
pub const DESC_RESUMED: &str = "Deployment is running";

/// The statuses of a deployment that has ended; any other is active (a
/// job's status counts it, plan Q119).
pub const TERMINAL: [&str; 3] = [DEPLOYMENT_SUCCESSFUL, DEPLOYMENT_FAILED, "cancelled"];

/// A change to a deployment, to apply only if it is still at `modify_index`, or
/// [`unless_ended`](Self::unless_ended).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeploymentUpdate {
    /// The deployment.
    pub id: String,
    /// Its `ModifyIndex` when the change was decided.
    pub modify_index: u64,
    /// The new status.
    pub status: String,
    /// The new status description.
    pub status_description: String,
    /// Groups to mark promoted.
    pub promote: Vec<Promotion>,
    /// Groups whose progress deadline restarts, unpromoted (a resume).
    pub restarted: Vec<Promotion>,
    /// Roll the job back to this version (a new version with its
    /// specification).
    pub revert_to: Option<u64>,
    /// Mark the deployment's job version stable.
    pub stable: bool,
    /// It does not depend on what else the deployment says: it applies at any
    /// `ModifyIndex`, unless the deployment has ended.
    #[serde(default)]
    pub unless_ended: bool,
    /// The evaluation that only makes sense with the change: it is not written if
    /// the change comes too late.
    #[serde(default)]
    pub evaluation: String,
    /// With `revert_to`: the version that the job had when the change was decided. If
    /// it has another one as the change applies, that one stays. None in the log
    /// entries of earlier builds, which roll back whatever the job has become.
    #[serde(default)]
    pub seen_version: Option<u64>,
    /// With `promote`: the canaries of the groups are none any more, which their
    /// clients learn. False in the log entries of earlier builds, which change only the
    /// deployment.
    #[serde(default)]
    pub canaries: bool,
}

/// A group to mark promoted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Promotion {
    /// The task group.
    pub group: String,
    /// Its progress deadline, restarted by the promotion (none without a
    /// `progress_deadline`).
    pub require_progress_by: Option<Timestamp>,
}

/// Health set by hand (allocation-health API).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AllocHealth {
    /// The allocation.
    pub alloc_id: String,
    /// Healthy or not.
    pub healthy: bool,
    /// When it was set.
    pub at: Timestamp,
}

/// The most reports of health in one write (provisional): 0.5 MB, and an entry
/// has at most 16 MiB. The apply of one takes 25 to 60 ms in a state of 200,000
/// allocations (measured).
const HEALTH_PER_WRITE: usize = 5_000;

/// The most changes, evaluations and groups named in changes in one write
/// (provisional). With the longest names they encode to 2 MB. A change of more
/// groups stays whole: a job has at most 1000.
const CHANGES_PER_WRITE: usize = 1_000;

/// The most allocations of a deployment that are marked at once (provisional):
/// they stay in one entry with their evaluation. The rest follows once it is
/// written.
const MARKS_PER_DEPLOYMENT: usize = 5_000;

/// Raft writes the watcher wants applied.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DeploymentWrites {
    /// Deployment changes.
    pub updates: Vec<DeploymentUpdate>,
    /// Allocation health set by hand.
    pub alloc_health: Vec<AllocHealth>,
    /// Deployment → its failed allocations to mark for rescheduling.
    #[serde(default)]
    pub reschedule: IndexMap<String, Vec<String>>,
    /// Evaluations so the schedulers move the rollouts on.
    pub evals: Vec<Arc<Evaluation>>,
    /// As [`PlanResult::derived`](crate::applier::PlanResult::derived): here the
    /// counts. Set by [`Self::parts`].
    #[serde(default)]
    pub derived: bool,
    /// Whether the progress deadlines move with the health. Set by [`Self::parts`],
    /// and false in the entries of earlier builds.
    #[serde(default)]
    pub progress: bool,
}

impl DeploymentWrites {
    /// Whether there is nothing to write.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.updates.is_empty()
            && self.alloc_health.is_empty()
            && self.reschedule.is_empty()
            && self.evals.is_empty()
    }

    /// The writes split into parts for one log entry each, at least one, even if
    /// it is empty: the health first, then each deployment's changes and marks
    /// together with its evaluations, then the other evaluations. What fits stays in one
    /// part.
    ///
    /// The writing may end after any part. The health moves the `ModifyIndex` of a
    /// deployment that it counts in, but the change that comes with it applies
    /// [`unless_ended`](DeploymentUpdate::unless_ended). A watcher that starts from
    /// the state decides on the health that is there.
    #[must_use]
    pub fn parts(self) -> Vec<Self> {
        let mut by_deployment: IndexMap<String, Self> = IndexMap::new();
        for u in self.updates {
            let own = by_deployment.entry(u.id.clone()).or_default();
            own.updates.push(u);
        }
        for (id, allocs) in self.reschedule {
            let own = by_deployment.entry(id.clone()).or_default();
            own.reschedule.insert(id, allocs);
        }
        let mut others = Vec::new();
        for e in self.evals {
            if let Some(own) = by_deployment.get_mut(&e.deployment_id) {
                own.evals.push(e);
            } else {
                others.push(Self {
                    evals: vec![e],
                    ..Self::default()
                });
            }
        }
        let units = by_deployment.into_values().chain(others);
        let changes = packed(units, CHANGES_PER_WRITE, Self::items);
        let mut changes = changes.into_iter().map(|units| {
            let mut part = Self {
                derived: true,
                progress: true,
                ..Self::default()
            };
            for unit in units {
                part.append(unit);
            }
            part
        });
        let mut health = self.alloc_health.chunks(HEALTH_PER_WRITE);
        // The last of the health goes with the first changes.
        let shared = Self {
            alloc_health: health.next_back().unwrap_or_default().to_vec(),
            derived: true,
            progress: true,
            ..changes.next().unwrap_or_default()
        };
        let health = health.map(|c| Self {
            alloc_health: c.to_vec(),
            derived: true,
            progress: true,
            ..Self::default()
        });
        health.chain([shared]).chain(changes).collect()
    }

    /// What counts for [`CHANGES_PER_WRITE`].
    fn items(&self) -> usize {
        let groups = self.updates.iter();
        let groups = groups.map(|u| u.promote.len() + u.restarted.len());
        let marks = self.reschedule.values().map(Vec::len);
        self.updates.len() + self.evals.len() + groups.sum::<usize>() + marks.sum::<usize>()
    }

    /// Adds `later` behind these.
    fn append(&mut self, later: Self) {
        self.updates.extend(later.updates);
        self.alloc_health.extend(later.alloc_health);
        for (id, allocs) in later.reschedule {
            self.reschedule.entry(id).or_default().extend(allocs);
        }
        self.evals.extend(later.evals);
    }
}

/// Why a deployment request is refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DeploymentError {
    /// This server does not lead.
    #[error("not the leader")]
    NotLeader,
    /// No such deployment.
    #[error("deployment not found")]
    NotFound,
    /// The deployment has ended (recorded texts).
    #[error("can't {action} terminal deployment")]
    Terminal {
        /// What was asked: `promote`, `pause`, `fail`, or `set health of`
        /// (provisional).
        action: &'static str,
    },
    /// A group's canaries are not all placed and healthy yet.
    #[error("task group {0:?} has canaries that are not healthy")]
    CanariesNotHealthy(String),
    /// An allocation not part of the deployment (recorded text).
    #[error("unknown alloc {0:?}")]
    UnknownAlloc(String),
    /// An allocation marked both healthy and unhealthy.
    #[error("allocation {0:?} marked both healthy and unhealthy")]
    Conflict(String),
}

/// One task group of a deployment, as the allocations show it.
#[derive(Debug)]
struct Group<'a> {
    name: &'a str,
    state: &'a DeploymentState,
    allocs: Vec<&'a Arc<Allocation>>,
}

impl Group<'_> {
    fn healthy(&self) -> usize {
        self.allocs
            .iter()
            .filter(|a| is_live(a) && health(a) == Some(true))
            .count()
    }

    fn healthy_canaries(&self) -> usize {
        self.allocs
            .iter()
            .filter(|a| is_live(a) && canary(a) && health(a) == Some(true))
            .count()
    }

    /// Fails on the first unhealthy allocation (no progress deadline).
    fn fails_unhealthy(&self) -> bool {
        self.state.progress_deadline == 0 && self.allocs.iter().any(|a| health(a) == Some(false))
    }

    /// Canaries all healthy, waiting for promotion.
    fn awaits_promotion(&self) -> bool {
        self.wants_canaries() && self.canaries_ready()
    }

    /// The group's progress deadline restarted now.
    fn restarted(&self, now: Timestamp) -> Option<Timestamp> {
        u64::try_from(self.state.progress_deadline)
            .ok()
            .filter(|n| *n > 0)
            .and_then(|n| now.checked_add(Duration::from_nanos(n)).ok())
    }

    fn wants_canaries(&self) -> bool {
        self.state.desired_canaries > 0 && !self.state.promoted
    }

    fn canaries_ready(&self) -> bool {
        usize::try_from(self.state.desired_canaries).is_ok_and(|n| self.healthy_canaries() >= n)
    }

    fn done(&self) -> bool {
        !self.wants_canaries()
            && usize::try_from(self.state.desired_total).is_ok_and(|n| self.healthy() >= n)
    }

    /// When the group must have made progress by, if it has a deadline.
    fn deadline(&self) -> Option<Timestamp> {
        let pd = u64::try_from(self.state.progress_deadline)
            .ok()
            .filter(|n| *n > 0)?;
        let pd = Duration::from_nanos(pd);
        let started = self.allocs.iter().map(|a| a.create_time).min()?;
        let progressed = self
            .allocs
            .iter()
            .filter(|a| health(a) == Some(true))
            .filter_map(|a| a.deployment_status.as_deref())
            .map(|d| go_nanos(&d.timestamp))
            .chain([started])
            .max()
            .unwrap_or(started);
        let by = nanos(progressed).checked_add(pd).ok()?;
        let set = &self.state.require_progress_by;
        if *set == GoTime::default() {
            Some(by)
        } else {
            Some(by.max(nanos(go_nanos(set))))
        }
    }
}

/// The health of `alloc` in its deployment, once it is known.
pub(crate) fn health(alloc: &Allocation) -> Option<bool> {
    alloc.deployment_status.as_deref().and_then(|d| d.healthy)
}

/// Whether `alloc` is a canary of its deployment.
pub(crate) fn canary(alloc: &Allocation) -> bool {
    alloc.deployment_status.as_deref().is_some_and(|d| d.canary)
}

/// Unix nanoseconds of a Go time, saturating.
pub(crate) fn go_nanos(t: &GoTime) -> i64 {
    t.unix_secs()
        .saturating_mul(1_000_000_000)
        .saturating_add(i64::from(t.nsec))
}

fn unix_nanos(t: Timestamp) -> i64 {
    i64::try_from(t.as_nanosecond()).unwrap_or(i64::MAX)
}

/// The failed allocations of `groups` that have no mark.
fn unmarked<'a>(groups: &[Group<'a>]) -> impl Iterator<Item = &'a Allocation> {
    let allocs = groups.iter().flat_map(|g| g.allocs.iter().copied());
    allocs.map(AsRef::as_ref).filter(|a: &&Allocation| {
        a.client_status == ALLOC_FAILED && a.desired_transition.reschedule != Some(true)
    })
}

/// Whether `alloc`, unhealthy in `d`, has failed for good: the schedulers of the
/// version of `d` do not replace it.
fn given_up(state: &State, d: &Deployment, alloc: &Allocation, now: Timestamp) -> bool {
    health(alloc) == Some(false)
        && alloc.client_status == ALLOC_FAILED
        && alloc.desired_status == DESIRED_RUN
        && state
            .job(&d.namespace, &d.job_id)
            .is_some_and(|j| !j.stop && j.version == d.job_version)
        && !to_reschedule(state, alloc, unix_nanos(now))
}

fn nanos(n: i64) -> Timestamp {
    Timestamp::from_nanosecond(i128::from(n)).unwrap_or(Timestamp::MAX)
}

/// The deployment's groups, by name.
fn groups<'a>(state: &'a State, d: &'a Deployment) -> Vec<Group<'a>> {
    let mut by_group: BTreeMap<&str, Vec<&Arc<Allocation>>> = BTreeMap::new();
    for a in state.allocs_by_deployment(&d.id) {
        by_group.entry(&a.task_group).or_default().push(a);
    }
    d.task_groups
        .iter()
        .flatten()
        .filter_map(|(name, s)| {
            Some(Group {
                name,
                state: s.as_ref()?,
                allocs: by_group.remove(name.as_str()).unwrap_or_default(),
            })
        })
        .collect()
}

/// The job without what changes between versions of the same
/// specification.
fn spec(job: &Job) -> Job {
    Job {
        version: 0,
        stable: false,
        status: String::new(),
        status_description: String::new(),
        create_index: 0,
        modify_index: 0,
        job_modify_index: 0,
        submit_time: 0,
        version_tag: None,
        ..job.clone()
    }
}

/// The version to roll back to: the most recent stable one older than the
/// deployment's, if its specification differs from the job's. None if the job has
/// a version after the deployment's: that one goes on, and has no plan yet, which
/// cancels the deployment.
fn revert_target(state: &State, d: &Deployment) -> Option<u64> {
    let current = state.job(&d.namespace, &d.job_id)?;
    if current.version != d.job_version {
        return None;
    }
    let stable = state
        .job_versions(&d.namespace, &d.job_id)
        .filter(|j| j.stable && j.version < d.job_version)
        .max_by_key(|j| j.version)?;
    (spec(stable) != spec(current)).then_some(stable.version)
}

fn failed(description: &str, revert_to: Option<u64>) -> String {
    match revert_to {
        Some(v) => format!("{description}{}", rolling_back(v)),
        None => description.to_owned(),
    }
}

/// What the description of a failed deployment ends with if its job goes back to
/// `version`.
pub(crate) fn rolling_back(version: u64) -> String {
    format!(" - rolling back to job version {version}")
}

/// No `ModifyIndex`: a request fails the deployment. It may write much health
/// first, on which the watcher would else fail the deployment before, and the
/// request would be told that it has ended.
const FAILING: u64 = u64::MAX;

/// The leader's deployment watcher. See the module docs.
#[derive(Debug)]
pub struct DeploymentWatcher {
    clock: Arc<dyn Clock>,
    ids: Arc<dyn IdGen>,
    enabled: bool,
    /// Whether the next update is the first one since then.
    new: bool,
    /// Deployment → `ModifyIndex` of the last update asked for, or [`FAILING`].
    asked: HashMap<String, u64>,
    /// Deployment → healthy allocations last seen.
    healthy_seen: HashMap<String, usize>,
    /// Failed allocations whose mark was asked for and is not in the state yet.
    marked: HashSet<String>,
    writes: DeploymentWrites,
    /// The next progress deadline.
    deadline: Option<Timestamp>,
}

impl DeploymentWatcher {
    /// A disabled watcher. The leader enables it on gaining leadership.
    #[must_use]
    pub fn new(clock: Arc<dyn Clock>, ids: Arc<dyn IdGen>) -> Self {
        Self {
            clock,
            ids,
            enabled: false,
            new: false,
            asked: HashMap::new(),
            healthy_seen: HashMap::new(),
            marked: HashSet::new(),
            writes: DeploymentWrites::default(),
            deadline: None,
        }
    }

    /// Enables or disables the watcher. Disabling drops everything.
    pub fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
        self.new = enabled;
        self.asked.clear();
        self.healthy_seen.clear();
        self.marked.clear();
        self.writes = DeploymentWrites::default();
        self.deadline = None;
    }

    /// Whether the watcher runs.
    #[must_use]
    pub fn enabled(&self) -> bool {
        self.enabled
    }

    /// When to call [`DeploymentWatcher::update`] for the next progress
    /// deadline, in monotonic clock time.
    #[must_use]
    pub fn next_deadline(&self) -> Option<Duration> {
        self.deadline
            .map(|at| wall_deadline(self.clock.as_ref(), at))
    }

    /// Takes the writes collected so far.
    pub fn take(&mut self) -> DeploymentWrites {
        std::mem::take(&mut self.writes)
    }

    /// Puts taken writes back, ahead of any collected since: a writer
    /// that could not write them (the watcher does not ask again).
    pub fn requeue(&mut self, mut writes: DeploymentWrites) {
        writes.append(std::mem::take(&mut self.writes));
        self.writes = writes;
    }

    /// Recomputes the running deployments from the committed `state` and
    /// collects the writes they need. Call it after commits that change
    /// deployments or allocations, and at [`DeploymentWatcher::next_deadline`].
    pub fn update(&mut self, state: &State) {
        if !self.enabled {
            return;
        }
        let now = self.clock.now();
        let running: Vec<&Arc<Deployment>> = state
            .deployments()
            .filter(|d| d.status == DEPLOYMENT_RUNNING)
            .collect();
        let ids: BTreeSet<&str> = running.iter().map(|d| d.id.as_str()).collect();
        // One that does not run any more may have left a failure without its mark, for
        // which the schedulers still waited: nobody would replace it. A new leader
        // knows of none that ran, so it looks at all.
        let new = std::mem::take(&mut self.new);
        let ended: Vec<&Arc<Deployment>> = state
            .deployments()
            .filter(|d| !ids.contains(d.id.as_str()))
            .filter(|d| new || self.healthy_seen.contains_key(&d.id))
            .collect();
        for d in ended {
            // As of the failure: later the attempts that it had used up count no more.
            // Its `ModifyTime` is later, as each report of the client sets it, or earlier
            // than an end by a clock that is ahead.
            let left = |a: &Allocation| {
                let at = failed_at(a).min(a.modify_time);
                a.followup_eval_id.is_empty() && to_reschedule(state, a, at)
            };
            if unmarked(&groups(state, d)).any(left) {
                self.evaluate(state, d);
            }
        }
        self.asked.retain(|id, _| ids.contains(id.as_str()));
        self.healthy_seen.retain(|id, _| ids.contains(id.as_str()));
        let mut deadline: Option<Timestamp> = None;
        let marked = std::mem::take(&mut self.marked);
        for d in running {
            let groups = groups(state, d);
            let marks = self.mark_failed(state, d, &groups, &marked, now);
            if self.healthier(d, &groups) || marks {
                self.evaluate(state, d);
            }
            let asked = self.asked.get(&d.id);
            if asked.is_some_and(|at| [d.modify_index, FAILING].contains(at)) {
                continue;
            }
            if let Some(update) = self.decide(state, d, &groups, now, &mut deadline) {
                self.ask(update);
            }
        }
        self.deadline = deadline;
    }

    /// Whether the deployment has more healthy allocations than last seen,
    /// none when it is new to the watcher (plan Q118).
    fn healthier(&mut self, d: &Deployment, groups: &[Group<'_>]) -> bool {
        let healthy: usize = groups.iter().map(Group::healthy).sum();
        let seen = self.healthy_seen.insert(d.id.clone(), healthy);
        healthy > seen.unwrap_or(0)
    }

    /// Asks for the marks of the failed allocations of `d` that are to be replaced,
    /// but for those that were `asked` for before. Whether there are any.
    fn mark_failed(
        &mut self,
        state: &State,
        d: &Deployment,
        groups: &[Group<'_>],
        asked: &HashSet<String>,
        now: Timestamp,
    ) -> bool {
        let waiting = unmarked(groups).filter(|a| to_reschedule(state, a, unix_nanos(now)));
        let waiting = waiting.map(|a| a.id.as_str());
        let (before, new): (Vec<&str>, Vec<&str>) = waiting.partition(|id| asked.contains(*id));
        // Those of before may still wait for the same entry.
        let room = MARKS_PER_DEPLOYMENT.saturating_sub(before.len());
        let new = new.iter().take(room);
        let new: Vec<String> = new.map(|id| (*id).to_owned()).collect();
        self.marked.extend(before.into_iter().map(str::to_owned));
        self.marked.extend(new.iter().cloned());
        if new.is_empty() {
            return false;
        }
        let marks = self.writes.reschedule.entry(d.id.clone()).or_default();
        marks.extend(new);
        true
    }

    /// A `deployment-watcher` evaluation of the deployment's job, without
    /// `JobModifyIndex`; the write stamps its times (recorded). Its ID.
    fn evaluate(&mut self, state: &State, d: &Deployment) -> String {
        let job = state.job(&d.namespace, &d.job_id);
        let id = self.ids.generate().to_string();
        self.writes.evals.push(Arc::new(Evaluation {
            id: id.clone(),
            namespace: d.namespace.clone(),
            job_id: d.job_id.clone(),
            deployment_id: d.id.clone(),
            priority: job.map_or(d.eval_priority, |j| j.priority),
            r#type: job.map_or_else(String::new, |j| j.r#type.clone()),
            triggered_by: TRIGGER_DEPLOYMENT_WATCHER.to_owned(),
            status: EVAL_PENDING.to_owned(),
            ..Default::default()
        }));
        id
    }

    /// What the running deployment needs now, if anything; adds its next
    /// progress deadline to `deadline`.
    fn decide(
        &mut self,
        state: &State,
        d: &Deployment,
        groups: &[Group<'_>],
        now: Timestamp,
        deadline: &mut Option<Timestamp>,
    ) -> Option<DeploymentUpdate> {
        if groups.is_empty() {
            return None;
        }
        let mut allocs = groups.iter().flat_map(|g| &g.allocs);
        if groups.iter().any(Group::fails_unhealthy) || allocs.any(|a| given_up(state, d, a, now)) {
            return Some(self.failure(state, d, groups, DESC_UNHEALTHY));
        }
        let pending: Vec<&Group<'_>> = groups.iter().filter(|g| !g.done()).collect();
        if pending.is_empty() {
            return Some(DeploymentUpdate {
                stable: true,
                ..status(d, DEPLOYMENT_SUCCESSFUL, DESC_SUCCESSFUL.to_owned())
            });
        }
        for g in pending.iter().filter(|g| !g.awaits_promotion()) {
            if let Some(by) = g.deadline() {
                if by <= now {
                    return Some(self.failure(state, d, groups, DESC_PROGRESS));
                }
                *deadline = Some(deadline.map_or(by, |x| x.min(by)));
            }
        }
        let canaries: Vec<&Group<'_>> = groups.iter().filter(|g| g.wants_canaries()).collect();
        if canaries.is_empty() || !canaries.iter().all(|g| g.canaries_ready()) {
            return None;
        }
        if canaries.iter().all(|g| g.state.auto_promote) {
            // The schedulers place the rest once the promotion is in.
            return Some(DeploymentUpdate {
                evaluation: self.evaluate(state, d),
                ..promotion(d, &canaries, now)
            });
        }
        (d.status_description != DESC_NEEDS_PROMOTION)
            .then(|| status(d, DEPLOYMENT_RUNNING, DESC_NEEDS_PROMOTION.to_owned()))
    }

    /// The deployment fails for `why`, rolling back if a group auto-reverts, with
    /// an evaluation.
    fn failure(
        &mut self,
        state: &State,
        d: &Deployment,
        groups: &[Group<'_>],
        why: &str,
    ) -> DeploymentUpdate {
        let to = groups
            .iter()
            .any(|g| g.state.auto_revert)
            .then(|| revert_target(state, d))
            .flatten();
        DeploymentUpdate {
            revert_to: to,
            seen_version: to.map(|_| d.job_version),
            evaluation: self.evaluate(state, d),
            ..status(d, DEPLOYMENT_FAILED, failed(why, to))
        }
    }

    fn ask(&mut self, update: DeploymentUpdate) {
        self.asked.insert(update.id.clone(), update.modify_index);
        self.writes.updates.push(update);
    }

    /// Asks for the failure of `d` by hand, for `why`.
    fn fail_by_hand(&mut self, state: &State, d: &Deployment, why: &str) -> DeploymentUpdate {
        let update = DeploymentUpdate {
            unless_ended: true,
            ..self.failure(state, d, &groups(state, d), why)
        };
        self.ask(update.clone());
        self.asked.insert(d.id.clone(), FAILING);
        update
    }

    /// The deployment `id`, if it has not ended; `action` names the
    /// request in the error.
    fn active<'a>(
        &self,
        state: &'a State,
        id: &str,
        action: &'static str,
    ) -> Result<&'a Arc<Deployment>, DeploymentError> {
        if !self.enabled {
            return Err(DeploymentError::NotLeader);
        }
        let d = state.deployment(id).ok_or(DeploymentError::NotFound)?;
        if TERMINAL.contains(&d.status.as_str()) {
            return Err(DeploymentError::Terminal { action });
        }
        Ok(d)
    }

    /// Promotes the canaries of `groups` (those of them with canaries
    /// waiting; other names are passed over), or of every group waiting
    /// for promotion when `None` (`deployment promote`). Promoting nothing
    /// is no error (recorded).
    ///
    /// # Errors
    /// See [`DeploymentError`].
    pub fn promote(
        &mut self,
        state: &State,
        id: &str,
        only: Option<&[String]>,
    ) -> Result<DeploymentUpdate, DeploymentError> {
        let d = self.active(state, id, "promote")?;
        let all = groups(state, d);
        let chosen: Vec<&Group<'_>> = all
            .iter()
            .filter(|g| g.wants_canaries())
            .filter(|g| only.is_none_or(|names| names.iter().any(|n| n == g.name)))
            .collect();
        if let Some(g) = chosen.iter().find(|g| !g.canaries_ready()) {
            return Err(DeploymentError::CanariesNotHealthy(g.name.to_owned()));
        }
        let update = if chosen.is_empty() {
            status(d, &d.status, d.status_description.clone())
        } else {
            promotion(d, &chosen, self.clock.now())
        };
        let update = DeploymentUpdate {
            evaluation: self.evaluate(state, d),
            ..update
        };
        self.ask(update.clone());
        Ok(update)
    }

    /// Pauses the deployment, or resumes it (`deployment pause`, recorded):
    /// both set each group's progress deadline from now; a resume also
    /// asks the schedulers to look again.
    ///
    /// # Errors
    /// See [`DeploymentError`].
    pub fn pause(
        &mut self,
        state: &State,
        id: &str,
        pause: bool,
    ) -> Result<DeploymentUpdate, DeploymentError> {
        let d = self.active(state, id, "pause")?;
        let now = self.clock.now();
        let restarted = groups(state, d)
            .iter()
            .filter_map(|g| {
                g.restarted(now).map(|by| Promotion {
                    group: g.name.to_owned(),
                    require_progress_by: Some(by),
                })
            })
            .collect();
        let to = if pause {
            status(d, DEPLOYMENT_PAUSED, DESC_PAUSED.to_owned())
        } else {
            status(d, DEPLOYMENT_RUNNING, DESC_RESUMED.to_owned())
        };
        let mut update = DeploymentUpdate {
            restarted,
            unless_ended: true,
            ..to
        };
        if !pause {
            update.evaluation = self.evaluate(state, d);
        }
        self.ask(update.clone());
        Ok(update)
    }

    /// Fails the deployment, rolling back if it auto-reverts (`deployment
    /// fail`).
    ///
    /// # Errors
    /// See [`DeploymentError`].
    pub fn fail(&mut self, state: &State, id: &str) -> Result<DeploymentUpdate, DeploymentError> {
        let d = self.active(state, id, "fail")?;
        Ok(self.fail_by_hand(state, d, DESC_MARKED_FAILED))
    }

    /// Sets the health of allocations of the deployment by hand
    /// (allocation-health API). Marking one unhealthy fails the deployment:
    /// the failure is returned.
    ///
    /// # Errors
    /// See [`DeploymentError`].
    pub fn set_alloc_health(
        &mut self,
        state: &State,
        id: &str,
        healthy: &[String],
        unhealthy: &[String],
    ) -> Result<Option<DeploymentUpdate>, DeploymentError> {
        let d = self.active(state, id, "set health of")?;
        let bad: HashSet<&String> = unhealthy.iter().collect();
        if let Some(both) = healthy.iter().find(|a| bad.contains(a)) {
            return Err(DeploymentError::Conflict(both.clone()));
        }
        let marks = healthy
            .iter()
            .map(|a| (a, true))
            .chain(unhealthy.iter().map(|a| (a, false)));
        let now = self.clock.now();
        let mut out = Vec::new();
        for (alloc_id, ok) in marks {
            if state
                .alloc(alloc_id)
                .is_none_or(|a| a.deployment_id != d.id)
            {
                return Err(DeploymentError::UnknownAlloc(alloc_id.clone()));
            }
            out.push(AllocHealth {
                alloc_id: alloc_id.clone(),
                healthy: ok,
                at: now,
            });
        }
        // The unhealthy ones first: the log may take only the first part, and good
        // health alone could end the deployment as successful.
        out.rotate_left(healthy.len());
        self.writes.alloc_health.extend(out);
        if unhealthy.is_empty() {
            return Ok(None);
        }
        Ok(Some(self.fail_by_hand(state, d, DESC_UNHEALTHY)))
    }
}

/// A change of the deployment's status only.
fn status(d: &Deployment, status: &str, description: String) -> DeploymentUpdate {
    DeploymentUpdate {
        id: d.id.clone(),
        modify_index: d.modify_index,
        status: status.to_owned(),
        status_description: description,
        ..DeploymentUpdate::default()
    }
}

/// The groups are promoted; each one's progress deadline restarts now. A
/// running deployment says "Deployment is running"; a paused one stays
/// paused (recorded).
fn promotion(d: &Deployment, groups: &[&Group<'_>], now: Timestamp) -> DeploymentUpdate {
    DeploymentUpdate {
        promote: groups
            .iter()
            .map(|g| Promotion {
                group: g.name.to_owned(),
                require_progress_by: g.restarted(now),
            })
            .collect(),
        canaries: true,
        ..if d.status == DEPLOYMENT_PAUSED {
            status(d, DEPLOYMENT_PAUSED, d.status_description.clone())
        } else {
            status(d, DEPLOYMENT_RUNNING, DESC_RESUMED.to_owned())
        }
    }
}
