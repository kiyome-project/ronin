//! The reconciler of `system` and `sysbatch` jobs (public schedulers,
//! `update` and `node drain` docs; plan M5).
//!
//! Such a job runs one allocation of each group "on all clients that meet
//! the job's constraints". Per group, allocations are sorted by
//! [`crate::classify`]: lost ones stop without a replacement (system jobs
//! have no rescheduling), disconnecting and returned ones are marked; what is
//! `unknown` waits for its node, and no evaluation for the end of it (recorded).
//! The live ones hold their node, also one that no longer takes the group
//! (recorded). A second one on a node stops, and one of an older
//! version is updated in place, or destructively on its node, at most
//! `max_parallel` per evaluation with the rest delayed by `stagger` (or
//! `min_healthy_time`, plan Q25); on a node that does not take the new version it
//! only stops (recorded). Nodes that are ineligible or draining
//! keep their allocations until the drainer marks them (plan Q27); a marked
//! one stops, and its node gets another one if it takes new work again.
//!
//! Every node that takes new work, passes the group's checks and holds
//! nothing of the group gets a placement pinned to it, named
//! `<job>.<group>[0]` (Q31). A `system` job replaces a failed or complete
//! allocation there; a `sysbatch` job does not run again where the job's
//! current version failed or completed (Q29). No deployment is created
//! (Q25).

use std::collections::{HashMap, HashSet};

use indexmap::IndexMap;
use ronin_structs::{Allocation, Evaluation, Job, TaskGroup};

use crate::alloc::{is_live, lost_at, returned, unix_nanos};
use crate::classify::classify;
use crate::constraint::Matcher;
use crate::feasible::Feasibility;
use crate::filters::ready;
use crate::names::alloc_name;
use crate::place::JobBytes;
use crate::plan::stop_description;
use crate::reconcile::{Delayed, Later, Place, Reconciled, StopReason, by_group};
use crate::steps::{Steps, TEXT};
use crate::update::{Change, Changes};
use crate::view::ClusterView;

/// Reconciles the `system` (or, with `sysbatch`, `sysbatch`) job of `eval`
/// (`job` is `None` once purged) with its allocations at `now`
/// (Unix nanoseconds); it stops once the steps of `matcher` are spent. What `eval`
/// waited for is over, also if the clock of this server is behind.
pub fn reconcile_system<V: ClusterView>(
    view: &V,
    job: Option<&Job>,
    eval: &Evaluation,
    sysbatch: bool,
    now: i64,
    matcher: &mut Matcher,
) -> Reconciled {
    let now = now.max(unix_nanos(&eval.wait_until));
    let mut out = Reconciled::default();
    let allocs: Vec<&Allocation> = view
        .allocs_by_job(&eval.namespace, &eval.job_id)
        .map(AsRef::as_ref)
        .collect();
    let Some(job) = job.filter(|j| !j.stop) else {
        for a in allocs.iter().filter(|a| is_live(a)) {
            out.stop(a, StopReason::JobStopped, false);
        }
        return out;
    };
    let groups = job.task_groups.as_deref().unwrap_or_default();
    let bytes = JobBytes::of(job);
    let mut changes = Changes::new(bytes.outer);
    let (by_group, gone) = by_group(groups, &allocs);
    for (group, own) in groups.iter().zip(bytes.groups) {
        let mine = by_group.get(group.name.as_str());
        let mine = mine.map_or(&[][..], Vec::as_slice);
        if group.count <= 0 {
            for a in mine.iter().filter(|a| is_live(a)) {
                out.stop(a, StopReason::Shrink, false);
            }
            continue;
        }
        // The job's constraints are read for each group, with its own.
        if !matcher.steps.charge(bytes.outer.saturating_add(own) / TEXT) {
            break;
        }
        changes.next_group(own);
        GroupRun {
            job,
            group,
            eval_id: &eval.id,
            sysbatch,
            now,
        }
        .reconcile(view, mine, &mut out, &mut changes, matcher);
    }
    for a in gone.iter().filter(|a| is_live(a)) {
        out.stop(a, StopReason::Shrink, false);
    }
    out
}

/// What [`GroupRun::keep`] needs to know of the others.
struct Kept<'a, 'c> {
    disconnecting: HashSet<&'a str>,
    /// Whether the node is `ready`.
    ready: bool,
    /// Whether the node takes the group.
    admitted: bool,
    changes: &'c mut Changes<'a>,
}

struct GroupRun<'a> {
    job: &'a Job,
    group: &'a TaskGroup,
    eval_id: &'a str,
    sysbatch: bool,
    now: i64,
}

impl GroupRun<'_> {
    fn reconcile<'a, V: ClusterView>(
        &self,
        view: &V,
        mine: &[&'a Allocation],
        out: &mut Reconciled,
        changes: &mut Changes<'a>,
        matcher: &mut Matcher,
    ) {
        let name = &self.group.name;
        let sets = classify(view, self.job, mine, self.now);
        for a in &sets.lost {
            out.stop(a, StopReason::Lost, true);
        }
        for a in &sets.migrate {
            out.stop_uncounted(a, StopReason::Tainted);
            out.desired_mut(name).migrate += 1;
        }
        let mut feasibility = Feasibility::new(view, self.job, self.group, &[], matcher);
        // Node → the live allocations it holds, best first.
        let mut held: IndexMap<&str, Vec<&Allocation>> = IndexMap::new();
        for a in sets
            .untainted
            .iter()
            .chain(&sets.disconnecting)
            .chain(&sets.reconnecting)
        {
            held.entry(a.node_id.as_str()).or_default().push(a);
        }
        let ids = |list: &[&'a Allocation]| list.iter().map(|a| a.id.as_str()).collect();
        let mut kept = Kept {
            disconnecting: ids(&sets.disconnecting),
            ready: false,
            admitted: false,
            changes,
        };
        let mut destructive = Vec::new();
        for (node_id, list) in &mut held {
            if feasibility.matcher.steps.spent() {
                return;
            }
            list.sort_by_key(|a| {
                std::cmp::Reverse((a.job.as_ref().map(|j| j.version), a.create_index))
            });
            let node = view.node(node_id);
            kept.admitted = node.is_some_and(|n| feasibility.admits(n));
            let takes_new = node.is_some_and(|n| ready(n));
            kept.ready = node.is_some_and(|n| n.status == "ready");
            for (i, a) in list.iter().enumerate() {
                if i > 0 {
                    out.stop(a, StopReason::Shrink, false);
                } else {
                    let steps = &mut feasibility.matcher.steps;
                    self.keep(a, &mut kept, takes_new, out, &mut destructive, steps);
                }
            }
        }
        self.pace(mine, &destructive, out);
        // Node → its latest allocation that ended, or that a drain or the loss of
        // its node stops or has stopped: what comes after it waits for its end
        // (recorded). A sysbatch job's that is lost has not ended.
        let mut ended: HashMap<&str, &Allocation> = HashMap::new();
        let stopped = |a: &&&Allocation| {
            a.desired_transition.migrate == Some(true)
                || a.desired_description == stop_description(StopReason::Lost)
        };
        let stopped = sets.ignore.iter().filter(stopped).chain(&sets.migrate);
        let stopped = stopped.chain(sets.lost.iter().filter(|_| !self.sysbatch));
        for a in sets.failed.iter().chain(&sets.complete).chain(stopped) {
            let latest = ended.entry(a.node_id.as_str()).or_insert(a);
            if a.create_index >= latest.create_index {
                *latest = a;
            }
        }
        for node in view.nodes() {
            if feasibility.matcher.steps.spent() {
                return;
            }
            if held.contains_key(node.id.as_str()) || feasibility.check(node).is_err() {
                continue;
            }
            let ended = ended.get(node.id.as_str());
            let done = self.sysbatch
                && ended
                    .is_some_and(|a| a.desired_status == "run" && !is_live(a) && !self.is_old(a));
            if done {
                out.desired_mut(name).ignore += 1;
                continue;
            }
            out.place.push(Place {
                group: name.clone(),
                name: alloc_name(&self.job.id, name, 0),
                index: 0,
                canary: false,
                previous: ended.map(|a| a.id.clone()),
                reschedule: false,
                node: Some(node.id.clone()),
            });
            out.desired_mut(name).place += 1;
        }
    }

    /// Settles the allocation a node holds: one of an old version stops if the node does
    /// not take the new one. Else a disconnecting one is marked and
    /// waits, as an `unknown` one does; otherwise its version is kept, updated in
    /// place, or queued in `destructive`. A node that takes no new work
    /// (`takes_new` false: ineligible, draining) keeps an old version
    /// running, since its replacement could not be placed there (final
    /// review C1).
    fn keep<'a>(
        &self,
        alloc: &'a Allocation,
        kept: &mut Kept<'a, '_>,
        takes_new: bool,
        out: &mut Reconciled,
        destructive: &mut Vec<&'a Allocation>,
        steps: &mut Steps,
    ) {
        let name = &self.group.name;
        let how = alloc.job.as_ref().map_or(Change::None, |old| {
            kept.changes.of(old, self.job, self.group, steps)
        });
        if how == Change::Destructive && !kept.admitted {
            out.stop(alloc, StopReason::Destructive, false);
            return;
        }
        if kept.disconnecting.contains(alloc.id.as_str()) {
            out.disconnect.push(alloc.id.clone());
            out.desired_mut(name).disconnect += 1;
            return;
        }
        if alloc.client_status == "unknown" {
            // Its client has not said a word of it, and no other change may come.
            if kept.ready && alloc.followup_eval_id.is_empty() {
                let at = lost_at(alloc, Some(self.job));
                out.delayed.extend(at.map(|at| Delayed {
                    alloc_id: alloc.id.clone(),
                    at,
                    reason: Later::Disconnect,
                }));
            }
            out.desired_mut(name).ignore += 1;
            return;
        }
        let replaced = how == Change::Destructive && takes_new;
        if !replaced && returned(alloc) {
            out.reconnect.push(alloc.id.clone());
            out.desired_mut(name).reconnect += 1;
        }
        match how {
            Change::InPlace => {
                out.in_place.push(alloc.id.clone());
                out.desired_mut(name).in_place_update += 1;
            }
            Change::Destructive if replaced => destructive.push(alloc),
            Change::None | Change::Destructive => out.desired_mut(name).ignore += 1,
        }
    }

    /// Replaces `max_parallel` of `destructive` on their nodes and delays
    /// the rest (plan Q25). What an earlier try of the same evaluation has replaced
    /// of `mine` counts.
    fn pace(&self, mine: &[&Allocation], destructive: &[&Allocation], out: &mut Reconciled) {
        let name = &self.group.name;
        let update = self.group.update.as_deref().unwrap_or(&self.job.update);
        let limit = usize::try_from(update.max_parallel)
            .ok()
            .filter(|n| *n > 0)
            .map_or(destructive.len(), |n| n.saturating_sub(self.replaced(mine)));
        let wait = if update.stagger > 0 {
            update.stagger
        } else {
            update.min_healthy_time
        };
        for (i, a) in destructive.iter().enumerate() {
            if i < limit {
                out.stop_uncounted(a, StopReason::Destructive);
                out.place.push(Place {
                    group: name.clone(),
                    name: alloc_name(&self.job.id, name, 0),
                    index: 0,
                    canary: false,
                    previous: Some(a.id.clone()),
                    reschedule: false,
                    node: Some(a.node_id.clone()),
                });
                out.desired_mut(name).destructive_update += 1;
            } else {
                out.delayed.push(Delayed {
                    alloc_id: a.id.clone(),
                    at: self.now.saturating_add(wait),
                    reason: Later::RollingUpdate,
                });
                out.desired_mut(name).ignore += 1;
            }
        }
    }

    /// How many of `mine` this evaluation has updated, with its plans before this one.
    fn replaced(&self, mine: &[&Allocation]) -> usize {
        let updated = stop_description(StopReason::Destructive);
        let old = mine.iter().filter(|a| a.desired_description == updated);
        let old: HashSet<&str> = old.map(|a| a.id.as_str()).collect();
        let own = mine.iter().filter(|a| a.eval_id == self.eval_id);
        own.filter(|a| old.contains(a.previous_allocation.as_str()))
            .count()
    }

    /// An allocation of an older job version.
    fn is_old(&self, alloc: &Allocation) -> bool {
        alloc
            .job
            .as_deref()
            .is_some_and(|j| j.version != self.job.version)
    }
}
