//! The job reconciler: what must happen to a job's allocations (SCH-001).
//!
//! It decides, per task group, which allocations to place, stop, update in
//! place, mark disconnected or reconnected, and which failures to replace
//! now or later; it places nothing itself (the generic scheduler does that
//! with [`crate::select`]).
//!
//! An allocation whose node is away is `unknown` until its own `lost_after` is over.
//! Its replacement is a reschedule, which waits for its delay (recorded).
//!
//! Per group, in order: allocations are sorted ([`crate::classify`]); lost
//! ones are stopped and replaced, disconnected ones marked and replaced,
//! reconnect pairs settled ([`crate::reconnect`]), migrations stopped and
//! replaced, failures rescheduled ([`crate::reschedule`]; those of a running
//! deployment once its watcher has marked them). The allocations
//! that remain, with their planned replacements, are then cut to `count`
//! (highest indexes first, plan Q14) or filled up (lowest free indexes);
//! last, older versions are updated in place or destructively, paced by
//! [`crate::rollout`].

use std::collections::{HashMap, HashSet};

use indexmap::IndexMap;
use ronin_structs::{
    Allocation, Deployment, DeploymentState, DesiredUpdates, Evaluation, Job, TaskGroup,
    UpdateStrategy,
};

use crate::alloc::{is_live, lost_after, lost_at, returned, unix_nanos};
use crate::classify::classify;
use crate::names::{Indexes, alloc_index, alloc_name};
use crate::place::JobBytes;
use crate::reconnect::{Keep, keep};
use crate::reschedule::{NO_PLACEMENT, Policy, Reschedule, decide, due};
use crate::rollout::{Progress, plan};
use crate::steps::Steps;
use crate::update::{Change, Changes};
use crate::view::ClusterView;

/// The steps to ask for a canary, without its names. Nothing limits their
/// number, and all are held until they are placed: so they take less than 1 GB.
const CANARY: usize = 500;

/// An allocation to place.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Place {
    /// The task group.
    pub group: String,
    /// The allocation name.
    pub name: String,
    /// The index in the name.
    pub index: usize,
    /// Whether it is a canary.
    pub canary: bool,
    /// The allocation it replaces.
    pub previous: Option<String>,
    /// Whether it counts as a reschedule attempt.
    pub reschedule: bool,
    /// The node it must run on (system schedulers).
    pub node: Option<String>,
}

/// Why an allocation stops.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopReason {
    /// The job is stopped or gone.
    JobStopped,
    /// Above the group's count, or its group is gone.
    Shrink,
    /// Replaced by a newer version.
    Destructive,
    /// Moved off a draining node.
    Migrate,
    /// The same for a `system` or `sysbatch` job.
    Tainted,
    /// Its node is down or gone.
    Lost,
    /// A replacement whose original is back and stays.
    ReconnectLoser,
    /// An original that is back while its replacement stays.
    ReconnectReplaced,
    /// Marked to be rescheduled while it still runs.
    Reschedule,
    /// Failed; it stops once its replacement is placed.
    Failed,
    /// A canary that is not needed any more: its deployment has ended, or a
    /// newer version ends it, and it was not promoted.
    Canceled,
}

/// An allocation to stop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stop {
    /// The allocation.
    pub alloc_id: String,
    /// Why.
    pub reason: StopReason,
    /// Whether its client status becomes `lost`.
    pub lost: bool,
}

/// What an allocation that is replaced later waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Later {
    /// The delay of its `reschedule` block.
    Reschedule,
    /// The next batch of an update (system schedulers).
    RollingUpdate,
    /// The end of the `lost_after` of its group: it is lost then.
    Disconnect,
}

/// An allocation to replace later.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Delayed {
    /// The allocation.
    pub alloc_id: String,
    /// When to replace it (Unix nanoseconds).
    pub at: i64,
    /// Why not now.
    pub reason: Later,
}

/// A deployment to create for the job's current version.
#[derive(Debug, Clone, PartialEq)]
pub struct NewDeployment {
    /// The groups it tracks.
    pub groups: IndexMap<String, DeploymentState>,
}

/// What must happen to a job's allocations.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Reconciled {
    /// Allocations to place.
    pub place: Vec<Place>,
    /// Allocations to stop.
    pub stop: Vec<Stop>,
    /// Allocations to update in place.
    pub in_place: Vec<String>,
    /// Allocations whose client status becomes `unknown`.
    pub disconnect: Vec<String>,
    /// Allocations that were `unknown` and whose client has reported them.
    pub reconnect: Vec<String>,
    /// Allocations to replace later.
    pub delayed: Vec<Delayed>,
    /// A deployment to create.
    pub deployment: Option<NewDeployment>,
    /// A deployment to cancel (plan Q16: the writer sets its status).
    pub cancel_deployment: Option<String>,
    /// What was decided, per group.
    pub desired: IndexMap<String, DesiredUpdates>,
}

/// The states of an evaluation that has ended.
pub const EVAL_TERMINAL: [&str; 3] = ["complete", "failed", "canceled"];

/// Triggered by: the end of a reschedule's delay (recorded).
pub const TRIGGER_ALLOC_RESCHEDULE: &str = "alloc-reschedule";

/// The statuses of a deployment that has ended; any other is active (a job's status
/// counts it, jobs HTTP API plan Q119).
pub const DEPLOYMENT_TERMINAL: [&str; 3] = ["successful", "failed", "cancelled"];

/// Reconciles the job of `eval` (`job` is `None` once purged) with its
/// allocations, given its latest `deployment`, at `now` (Unix nanoseconds), as
/// far as `steps` allow. What `eval` waited for is over, also if the clock of this
/// server is behind.
pub fn reconcile<V: ClusterView>(
    view: &V,
    job: Option<&Job>,
    eval: &Evaluation,
    deployment: Option<&Deployment>,
    now: i64,
    steps: &mut Steps,
) -> Reconciled {
    let now = now.max(unix_nanos(&eval.wait_until));
    let mut out = Reconciled::default();
    let allocs: Vec<&Allocation> = view
        .allocs_by_job(&eval.namespace, &eval.job_id)
        .map(AsRef::as_ref)
        .collect();
    let active = deployment.filter(|d| !DEPLOYMENT_TERMINAL.contains(&d.status.as_str()));
    let Some(job) = job.filter(|j| !j.stop) else {
        // A stopped job's groups are counted, all zero but their stops
        // (recorded: `events.json`, index 30); a purged job has none
        // (index 32).
        for g in job.iter().flat_map(|j| j.task_groups.iter().flatten()) {
            out.desired_mut(&g.name);
        }
        out.cancel_deployment = active.map(|d| d.id.clone());
        for a in allocs.iter().filter(|a| is_live(a)) {
            out.stop(a, StopReason::JobStopped, false);
        }
        return out;
    };
    if let Some(d) = active.filter(|d| d.job_version != job.version) {
        out.cancel_deployment = Some(d.id.clone());
    }
    let current = deployment.filter(|d| d.job_version == job.version);
    let groups = job.task_groups.as_deref().unwrap_or_default();
    let mut new_deployment = IndexMap::new();
    let bytes = JobBytes::of(job);
    let mut changes = Changes::new(bytes.outer);
    let (by_group, gone) = by_group(groups, &allocs);
    for (group, own) in groups.iter().zip(bytes.groups) {
        let mine = by_group.get(group.name.as_str());
        let mine = mine.map_or(&[][..], Vec::as_slice);
        changes.next_group(own);
        let ctx = GroupCtx {
            job,
            group,
            eval_id: &eval.id,
            latest: deployment,
            current,
            active_current: current.filter(|d| active.is_some_and(|a| a.id == d.id)),
            now,
        };
        if let Some(state) = ctx.reconcile(view, mine, &mut out, &mut changes, steps) {
            new_deployment.insert(group.name.clone(), state);
        }
    }
    for a in gone.iter().filter(|a| is_live(a)) {
        out.stop(a, StopReason::Shrink, false);
    }
    let tracks = matches!(job.r#type.as_str(), "service" | "");
    let has_active = current.is_some_and(|d| active.is_some_and(|a| a.id == d.id));
    if tracks && !has_active && !new_deployment.is_empty() {
        out.deployment = Some(NewDeployment {
            groups: new_deployment,
        });
    }
    out
}

/// The allocations of each of `groups`, by its name, and those of none.
pub(crate) fn by_group<'a>(
    groups: &'a [TaskGroup],
    allocs: &[&'a Allocation],
) -> (HashMap<&'a str, Vec<&'a Allocation>>, Vec<&'a Allocation>) {
    let names = groups.iter().map(|g| (g.name.as_str(), Vec::new()));
    let mut by_group: HashMap<_, _> = names.collect();
    let mut gone = Vec::new();
    for a in allocs {
        by_group
            .get_mut(a.task_group.as_str())
            .unwrap_or(&mut gone)
            .push(*a);
    }
    (by_group, gone)
}

impl Reconciled {
    pub(crate) fn desired_mut(&mut self, group: &str) -> &mut DesiredUpdates {
        self.desired.entry(group.to_owned()).or_default()
    }

    pub(crate) fn stop(&mut self, alloc: &Allocation, reason: StopReason, lost: bool) {
        self.stop.push(Stop {
            alloc_id: alloc.id.clone(),
            reason,
            lost,
        });
        self.desired_mut(&alloc.task_group).stop += 1;
    }

    pub(crate) fn stop_uncounted(&mut self, alloc: &Allocation, reason: StopReason) {
        self.stop.push(Stop {
            alloc_id: alloc.id.clone(),
            reason,
            lost: false,
        });
    }
}

/// Why a replacement is placed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Why {
    Lost,
    Disconnect,
    Migrate,
    Reschedule,
}

/// What a kept allocation does once the count is settled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Role {
    /// Nothing; maybe an update.
    Running,
    /// `unknown`, or about to be, or ended and not replaced.
    Idle,
    /// Failed, or about to be `unknown`; replaced later: at this time, if an evaluation is
    /// to be made for it.
    Delayed(Option<i64>),
    /// Failed or `unknown`, of an older version: updated, not rescheduled, or stopped if it
    /// is above the count (recorded).
    Outdated,
}

enum Slot<'a> {
    Keep(&'a Allocation, Role),
    New(&'a Allocation, Why),
}

impl<'a> Slot<'a> {
    fn alloc(&self) -> &'a Allocation {
        match *self {
            Slot::Keep(a, _) | Slot::New(a, _) => a,
        }
    }

    fn name(&self) -> &'a str {
        &self.alloc().name
    }
}

/// What a group's reconciliation collects before the count is settled.
#[derive(Default)]
struct Acc<'a> {
    /// Allocations and planned replacements that count towards `count`.
    slots: Vec<Slot<'a>>,
    /// Live canaries of the running, unpromoted deployment; they never
    /// count, and lost ones are replaced by the rollout.
    canaries: Vec<&'a Allocation>,
    /// Its failed canaries: they do not count either, and are rescheduled as the
    /// others (inferred).
    failed_canaries: Vec<Slot<'a>>,
    /// Allocations already stopped as reconnect losers.
    handled: HashSet<&'a str>,
}

struct GroupCtx<'a> {
    job: &'a Job,
    group: &'a TaskGroup,
    /// The evaluation that runs.
    eval_id: &'a str,
    /// The latest deployment.
    latest: Option<&'a Deployment>,
    /// The latest deployment, if it is for the job's version.
    current: Option<&'a Deployment>,
    /// The same, if it is still running.
    active_current: Option<&'a Deployment>,
    now: i64,
}

impl GroupCtx<'_> {
    /// Reconciles one group into `out`; returns the deployment state the
    /// group needs, if a deployment should track it.
    fn reconcile<'a, V: ClusterView>(
        &self,
        view: &V,
        allocs: &[&'a Allocation],
        out: &mut Reconciled,
        changes: &mut Changes<'a>,
        steps: &mut Steps,
    ) -> Option<DeploymentState> {
        let name = &self.group.name;
        out.desired_mut(name);
        let others = out.stop.len();
        let (unneeded, allocs): (Vec<_>, Vec<_>) = allocs
            .iter()
            .copied()
            .partition(|a| self.unneeded_canary(a));
        for a in unneeded.iter().filter(|a| is_live(a)) {
            out.stop(a, StopReason::Canceled, false);
        }
        let allocs = allocs.as_slice();
        let sets = classify(view, self.job, allocs, self.now);
        let mut acc = Acc::default();

        for &a in &sets.lost {
            out.stop(a, StopReason::Lost, true);
            if !sets.replaced.contains(a.id.as_str()) && !self.waiting_canary(a) {
                acc.slots.push(Slot::New(a, Why::Lost));
            }
        }
        for &a in &sets.disconnecting {
            out.disconnect.push(a.id.clone());
            out.desired_mut(name).disconnect += 1;
            let after = lost_after(a, Some(self.job));
            out.delayed.extend(after.map(|after| Delayed {
                alloc_id: a.id.clone(),
                at: self.now.saturating_add(after),
                reason: Later::Disconnect,
            }));
            // Its replacement already counts, or the rollout replaces the canary.
            if !sets.replaced.contains(a.id.as_str()) && !self.waiting_canary(a) {
                acc.slots.push(self.disconnecting(a));
            }
        }
        self.reconnect(&sets.reconnecting, allocs, out, &mut acc);
        for &a in &sets.migrate {
            out.stop_uncounted(a, StopReason::Migrate);
            if self.waiting_canary(a) {
                out.desired_mut(name).stop += 1;
            } else {
                acc.slots.push(Slot::New(a, Why::Migrate));
            }
        }
        self.reschedule(view, &sets.failed, out, &mut acc, changes, steps);
        if self.batch() {
            acc.slots
                .extend(sets.complete.iter().map(|&a| Slot::Keep(a, Role::Idle)));
        }
        for &a in &sets.untainted {
            if acc.handled.contains(a.id.as_str()) {
                continue;
            }
            let unknown = a.client_status == "unknown";
            self.ask_end(a, out);
            if self.waiting_canary(a) {
                self.returned(a, out);
                acc.canaries.push(a);
            } else if unknown {
                // Otherwise its replacement holds the place.
                if !sets.replaced.contains(a.id.as_str()) {
                    let named = view.eval(&a.followup_eval_id).map(AsRef::as_ref);
                    let slot = self.unknown(a, named, changes, steps);
                    acc.slots.push(slot);
                }
            } else {
                acc.slots.push(Slot::Keep(a, Role::Running));
            }
        }

        let count = usize::try_from(self.group.count).unwrap_or(0);
        self.shrink(&mut acc.slots, count, others, out);
        let fill = self.fill(&acc.slots, count, out);
        self.finish(&acc, fill, out, changes, steps)
    }

    /// What becomes of `a`, whose node has just gone away: its replacement is a
    /// reschedule, and waits as one, however short its delay: the evaluation that
    /// `a` then names is what a later one goes by if this finds no place or its plan is
    /// refused. There is none if a deployment runs now, also
    /// not after that one has ended (recorded): then `a` waits for nothing but the
    /// end of its `lost_after`, which its `FollowupEvalID` says ([`Self::unknown`]).
    fn disconnecting<'a>(&self, a: &'a Allocation) -> Slot<'a> {
        let policy = Policy::of(self.group, &self.job.r#type);
        let policy = policy.filter(|_| self.replaces() && self.active_current.is_none());
        let at = policy.and_then(|p| due(a, &p, self.now, self.now));
        Slot::Keep(a, at.map_or(Role::Idle, |at| Role::Delayed(Some(at))))
    }

    /// Whether the group replaces an allocation that is away, before it is lost.
    fn replaces(&self) -> bool {
        let disconnect = self.group.disconnect.as_ref();
        disconnect.and_then(|d| d.replace).unwrap_or(true)
    }

    /// Asks for the end of `a` if it is `unknown` and no evaluation waits for it: an
    /// earlier build called it so.
    fn ask_end(&self, a: &Allocation, out: &mut Reconciled) {
        if a.client_status == "unknown" && a.followup_eval_id.is_empty() {
            let at = lost_at(a, Some(self.job));
            out.delayed.extend(at.map(|at| Delayed {
                alloc_id: a.id.clone(),
                at,
                reason: Later::Disconnect,
            }));
        }
    }

    /// What becomes of `a`, which is `unknown` and has no replacement. One is placed
    /// if `named`, the evaluation that `a` waits for, is an `alloc-reschedule` whose time is
    /// over, or is gone: collected, since its replacement found no place for long.
    /// Any evaluation does it then, as the one that waits for room.
    fn unknown<'a>(
        &self,
        a: &'a Allocation,
        named: Option<&Evaluation>,
        changes: &mut Changes<'a>,
        steps: &mut Steps,
    ) -> Slot<'a> {
        let due = match named {
            Some(e) => {
                e.triggered_by == TRIGGER_ALLOC_RESCHEDULE && unix_nanos(&e.wait_until) <= self.now
            }
            // An end of `lost_after` may have been deleted too.
            None => !a.followup_eval_id.is_empty() && self.replaces(),
        };
        if self.updates() && self.outdated(a, changes, steps) {
            Slot::Keep(a, Role::Outdated)
        } else if !self.batch() && due {
            Slot::New(a, Why::Disconnect)
        } else {
            Slot::Keep(a, Role::Idle)
        }
    }

    /// A batch job replaces an allocation only once it is lost (recorded).
    fn batch(&self) -> bool {
        self.job.r#type == "batch"
    }

    /// Notes that `a` is back, if no plan has said so yet.
    fn returned(&self, a: &Allocation, out: &mut Reconciled) {
        if returned(a) {
            out.reconnect.push(a.id.clone());
            out.desired_mut(&self.group.name).reconnect += 1;
        }
    }

    /// Settles reconnect pairs: one is kept, the other stops. The kept one may still
    /// be `unknown`: its client has not reported it yet.
    fn reconnect<'a>(
        &self,
        reconnecting: &[&'a Allocation],
        allocs: &[&'a Allocation],
        out: &mut Reconciled,
        acc: &mut Acc<'a>,
    ) {
        let strategy = self
            .group
            .disconnect
            .as_ref()
            .map_or("", |d| d.reconcile.as_str());
        let by_id: HashMap<&str, &Allocation> =
            allocs.iter().map(|a| (a.id.as_str(), *a)).collect();
        // Allocation → the first live one that replaces it, directly or
        // through a chain of replacements.
        let mut partners: HashMap<&str, &Allocation> = HashMap::new();
        for &r in allocs.iter().filter(|r| is_live(r)) {
            let mut prev = r.previous_allocation.as_str();
            // Behind one that has a partner, all have one; so a cycle ends.
            while !prev.is_empty() && !partners.contains_key(prev) {
                partners.insert(prev, r);
                prev = by_id
                    .get(prev)
                    .map_or("", |p| p.previous_allocation.as_str());
            }
        }
        for &a in reconnecting {
            let partner = partners.get(a.id.as_str()).copied();
            let kept = match partner.map(|r| (r, keep(a, r, strategy))) {
                Some((r, Keep::Original)) => {
                    out.stop(r, StopReason::ReconnectLoser, false);
                    acc.handled.insert(r.id.as_str());
                    true
                }
                Some((_, Keep::Replacement)) => {
                    out.stop(a, StopReason::ReconnectReplaced, false);
                    false
                }
                None => true,
            };
            if !kept {
                continue;
            }
            if self.waiting_canary(a) {
                self.returned(a, out);
                acc.canaries.push(a);
            } else if a.client_status == "unknown" {
                acc.slots.push(Slot::Keep(a, Role::Idle));
            } else {
                acc.slots.push(Slot::Keep(a, Role::Running));
            }
        }
    }

    /// Replaces failed allocations now or later, per the reschedule policy.
    /// Where an update may start, one of an older version is updated in its
    /// place, whatever the policy says (recorded: `allocs.json`, `reverted`).
    fn reschedule<'a, V: ClusterView>(
        &self,
        view: &V,
        failed: &[&'a Allocation],
        out: &mut Reconciled,
        acc: &mut Acc<'a>,
        changes: &mut Changes<'a>,
        steps: &mut Steps,
    ) {
        let policy = Policy::of(self.group, &self.job.r#type);
        let updates = self.updates();
        for &a in failed {
            let live = is_live(a);
            if live {
                out.stop(a, StopReason::Reschedule, false);
            }
            if updates && !live && self.outdated(a, changes, steps) {
                acc.slots.push(Slot::Keep(a, Role::Outdated));
                continue;
            }
            let decision = policy
                .as_ref()
                .filter(|_| !self.waits_for_mark(a))
                .map_or(Reschedule::Never, |p| decide(a, p, self.now));
            let tracker = a.reschedule_tracker.as_ref();
            let no_place = tracker.is_some_and(|t| t.last_reschedule == NO_PLACEMENT);
            let slot = match decision {
                Reschedule::Now => Slot::New(a, Why::Reschedule),
                // Its evaluation runs once: what it waited for is over, also if
                // the policy has changed or the clock of this server is behind. So
                // has one waited that found no place.
                Reschedule::Later(_) if live || no_place || a.followup_eval_id == self.eval_id => {
                    Slot::New(a, Why::Reschedule)
                }
                Reschedule::Later(at) => {
                    let waits = view.eval(&a.followup_eval_id).is_some_and(|e| {
                        !EVAL_TERMINAL.contains(&e.status.as_str())
                            && unix_nanos(&e.wait_until) <= at
                    });
                    Slot::Keep(a, Role::Delayed((!waits).then_some(at)))
                }
                Reschedule::Never => Slot::Keep(a, Role::Idle),
            };
            if self.waiting_canary(a) {
                acc.failed_canaries.push(slot);
            } else {
                acc.slots.push(slot);
            }
        }
    }

    /// Whether the job's version takes another allocation than `a`.
    fn outdated<'a>(
        &self,
        a: &'a Allocation,
        changes: &mut Changes<'a>,
        steps: &mut Steps,
    ) -> bool {
        let job = a.job.as_ref();
        job.is_some_and(|j| changes.of(j, self.job, self.group, steps) == Change::Destructive)
    }

    /// Whether `alloc`, which failed, is of the running deployment, whose watcher
    /// has not marked it yet: until then nothing is done (recorded). The watcher
    /// leaves a paused deployment alone, so that one is not waited for.
    fn waits_for_mark(&self, alloc: &Allocation) -> bool {
        let t = &alloc.desired_transition;
        let marked = t.reschedule == Some(true) || t.force_reschedule == Some(true);
        let running = self.active_current.filter(|d| d.status == "running");
        !marked && running.is_some_and(|d| d.id == alloc.deployment_id)
    }

    /// A canary of the latest deployment that was not promoted and cannot be any
    /// more ([`StopReason::Canceled`], recorded).
    fn unneeded_canary(&self, alloc: &Allocation) -> bool {
        alloc.deployment_status.as_ref().is_some_and(|s| s.canary)
            && self.active_current.is_none()
            && self
                .latest
                .is_some_and(|d| d.id == alloc.deployment_id && !self.promoted(d))
    }

    /// A canary of the running deployment that is not promoted yet: it
    /// does not count towards `count`.
    fn waiting_canary(&self, alloc: &Allocation) -> bool {
        alloc.deployment_status.as_ref().is_some_and(|s| s.canary)
            && self
                .active_current
                .is_some_and(|d| d.id == alloc.deployment_id && !self.promoted(d))
    }

    fn strategy(&self) -> &UpdateStrategy {
        self.group.update.as_deref().unwrap_or(&self.job.update)
    }

    /// Whether allocations of older versions may be replaced: the deployment
    /// did not fail, and waits for no canary.
    fn updates(&self) -> bool {
        let update = self.strategy();
        let promoted = || self.current.is_some_and(|d| self.promoted(d));
        update.max_parallel <= 0
            || self.current.is_none_or(|d| d.status != "failed")
                && (update.canary <= 0 || promoted())
    }

    /// An allocation of an older job version.
    fn is_old(&self, alloc: &Allocation) -> bool {
        alloc
            .job
            .as_deref()
            .is_some_and(|j| j.version != self.job.version)
    }

    fn state<'d>(&self, d: &'d Deployment) -> Option<&'d DeploymentState> {
        d.task_groups.as_ref()?.get(&self.group.name)?.as_ref()
    }

    fn promoted(&self, d: &Deployment) -> bool {
        self.state(d).is_some_and(|s| s.promoted)
    }

    /// Cuts `slots` to `count`. Slots sharing an index go first (so a
    /// rollout ends with indexes `0..count`), then the highest indexes; at
    /// the same index a planned replacement goes before an allocation that has
    /// failed, that before one of an older version, and that before one of the
    /// current version. The first
    /// `others` stops are those of other groups.
    fn shrink(&self, slots: &mut Vec<Slot<'_>>, count: usize, others: usize, out: &mut Reconciled) {
        if slots.len() <= count {
            return;
        }
        let indexes: Vec<Option<usize>> = slots.iter().map(|s| alloc_index(s.name())).collect();
        let mut order: Vec<usize> = (0..slots.len()).collect();
        let mut uses: HashMap<Option<usize>, usize> = HashMap::new();
        for index in &indexes {
            *uses.entry(*index).or_insert(0) += 1;
        }
        order.sort_by_key(|&i| {
            let index = indexes.get(i).copied().flatten();
            let shared = uses.get(&index).is_some_and(|n| *n > 1);
            let rank = match slots.get(i) {
                Some(Slot::New(..)) => 0,
                Some(Slot::Keep(a, _)) if a.client_status == "failed" => 1,
                Some(Slot::Keep(a, _)) if self.is_old(a) => 2,
                _ => 3,
            };
            (!shared, std::cmp::Reverse(index), rank, i)
        });
        let excess = slots.len() - count;
        let drop: HashSet<usize> = order.iter().copied().take(excess).collect();
        let own = out.stop.iter().skip(others);
        let stopped: HashSet<String> = own.map(|s| s.alloc_id.clone()).collect();
        for i in order.into_iter().take(excess) {
            match slots.get(i) {
                Some(&Slot::Keep(a, role))
                    if (is_live(a) || role == Role::Outdated) && !stopped.contains(&a.id) =>
                {
                    out.stop(a, StopReason::Shrink, false);
                }
                // It may still run where it is; those replaced for another reason are
                // stopped already, or have ended.
                Some(&Slot::New(a, Why::Disconnect)) => out.stop(a, StopReason::Shrink, false),
                Some(Slot::New(_, Why::Migrate)) => out.desired_mut(&self.group.name).stop += 1,
                _ => {}
            }
        }
        let kept: Vec<Slot<'_>> = std::mem::take(slots)
            .into_iter()
            .enumerate()
            .filter(|(i, _)| !drop.contains(i))
            .map(|(_, s)| s)
            .collect();
        *slots = kept;
    }

    /// Places new allocations up to `count` at the lowest free indexes;
    /// none while this version's deployment of the group failed (recorded
    /// with no allocation left, `backlog` `fd-evaluations` and `allocs.json`
    /// `failed`, and beside others, `failed-three`).
    fn fill(&self, slots: &[Slot<'_>], count: usize, out: &mut Reconciled) -> usize {
        let failed = self
            .current
            .filter(|d| d.status == "failed")
            .and_then(|d| self.state(d))
            .is_some();
        let missing = if failed {
            0
        } else {
            count.saturating_sub(slots.len())
        };
        let mut indexes = Indexes::of(slots.iter().map(Slot::name));
        for _ in 0..missing {
            let index = indexes.claim();
            out.place.push(self.place(index, false, None, false));
        }
        out.desired_mut(&self.group.name).place += u64::try_from(missing).unwrap_or(0);
        missing
    }

    fn place(&self, index: usize, canary: bool, previous: Option<&str>, reschedule: bool) -> Place {
        Place {
            group: self.group.name.clone(),
            name: alloc_name(&self.job.id, &self.group.name, index),
            index,
            canary,
            previous: previous.map(str::to_owned),
            reschedule,
            node: None,
        }
    }

    fn replacement(&self, old: &Allocation, reschedule: bool) -> Place {
        let index = alloc_index(&old.name).unwrap_or(0);
        self.place(index, self.waiting_canary(old), Some(&old.id), reschedule)
    }

    /// Emits the kept slots' actions and the rollout; returns the
    /// deployment state when a deployment should track the group.
    fn finish<'a>(
        &self,
        acc: &Acc<'a>,
        fill: usize,
        out: &mut Reconciled,
        changes: &mut Changes<'a>,
        steps: &mut Steps,
    ) -> Option<DeploymentState> {
        let name = self.group.name.clone();
        let mut old: Vec<&Allocation> = Vec::new();
        for slot in acc.slots.iter().chain(&acc.failed_canaries) {
            match *slot {
                Slot::New(a, why) => {
                    let reschedule = matches!(why, Why::Reschedule | Why::Disconnect);
                    out.place.push(self.replacement(a, reschedule));
                    // One that still runs was stopped before.
                    if why == Why::Reschedule && !is_live(a) {
                        out.stop(a, StopReason::Failed, false);
                    }
                    let d = out.desired_mut(&name);
                    match why {
                        Why::Lost | Why::Disconnect => d.place += 1,
                        Why::Migrate => d.migrate += 1,
                        Why::Reschedule => d.reschedule_now += 1,
                    }
                }
                Slot::Keep(a, Role::Running) => {
                    let version = a
                        .job
                        .as_ref()
                        .map_or(Change::None, |j| changes.of(j, self.job, self.group, steps));
                    if version != Change::Destructive {
                        self.returned(a, out);
                    }
                    match version {
                        Change::None => out.desired_mut(&name).ignore += 1,
                        Change::InPlace => {
                            out.in_place.push(a.id.clone());
                            out.desired_mut(&name).in_place_update += 1;
                        }
                        Change::Destructive => old.push(a),
                    }
                }
                Slot::Keep(a, Role::Outdated) => old.push(a),
                Slot::Keep(a, Role::Delayed(at)) => {
                    if let Some(at) = at {
                        out.delayed.push(Delayed {
                            alloc_id: a.id.clone(),
                            at,
                            reason: Later::Reschedule,
                        });
                    }
                    let d = out.desired_mut(&name);
                    d.reschedule_later += 1;
                    d.ignore += 1;
                }
                Slot::Keep(a, Role::Idle) => {
                    let counts = a.client_status != "complete";
                    out.desired_mut(&name).ignore += u64::from(counts);
                }
            }
        }
        // One that failed holds its place too: its version is not rolled out
        // further before its replacement is healthy.
        let tracked = acc.slots.iter().map(Slot::alloc);
        let tracked = tracked.chain(acc.canaries.iter().copied());
        let in_flight = tracked.filter(|a| self.in_flight(a)).count();

        let update = self.strategy();
        let state = self.current.and_then(|d| self.state(d));
        let progress = Progress {
            old: old.len(),
            in_flight,
            canaries_placed: acc.canaries.len() + acc.failed_canaries.len(),
            promoted: state.is_some_and(|s| s.promoted),
            failed: self.current.is_some_and(|d| d.status == "failed"),
            place: if acc.slots.iter().all(|s| self.is_old(s.alloc())) {
                fill
            } else {
                0
            },
        };
        let rollout = plan(Some(update), &progress);
        for (i, a) in old.iter().enumerate() {
            if i < rollout.destructive {
                out.stop_uncounted(a, StopReason::Destructive);
                out.place.push(self.replacement(a, false));
                out.desired_mut(&name).destructive_update += 1;
            } else {
                out.desired_mut(&name).ignore += 1;
            }
        }
        let canaries = acc.canaries.iter().map(|a| a.name.as_str());
        let mut taken = Indexes::of(canaries.chain(acc.failed_canaries.iter().map(Slot::name)));
        let names = self.job.id.len() + 2 * name.len();
        for _ in 0..rollout.canaries {
            if !steps.charge(CANARY + names) {
                break;
            }
            out.place.push(self.place(taken.claim(), true, None, false));
            out.desired_mut(&name).canary += 1;
        }
        rollout.needs_deployment.then(|| DeploymentState {
            auto_promote: update.auto_promote,
            auto_revert: update.auto_revert,
            desired_canaries: if old.is_empty() { 0 } else { update.canary },
            desired_total: self.group.count,
            progress_deadline: update.progress_deadline,
            ..Default::default()
        })
    }

    /// An allocation of the running deployment that is not healthy.
    fn in_flight(&self, alloc: &Allocation) -> bool {
        self.active_current
            .is_some_and(|d| d.id == alloc.deployment_id)
            && alloc.deployment_status.as_ref().and_then(|s| s.healthy) != Some(true)
    }
}
