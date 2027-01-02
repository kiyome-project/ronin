//! Sorting a group's allocations into the reconciler's sets.
//!
//! The rules follow the public `disconnect`, `reschedule` and `migrate` docs, and
//! for a node that is away the recordings (`docs/protocol/scheduler.md`); the order
//! in which they apply is the plan's (Task 16).

use std::collections::{HashMap, HashSet};

use ronin_structs::{Allocation, Job};

use crate::alloc::{is_live, lost_after, lost_at};
use crate::view::ClusterView;

/// A group's allocations, each in exactly one list, in input order.
#[derive(Debug, Clone, Default)]
pub struct Sets<'a> {
    /// Running as wanted; nothing to do.
    pub untainted: Vec<&'a Allocation>,
    /// Marked for migration (a draining node).
    pub migrate: Vec<&'a Allocation>,
    /// On a node that is down or gone, lost on its client, or `unknown` for longer
    /// than its `lost_after`.
    pub lost: Vec<&'a Allocation>,
    /// Running on a node that missed its heartbeat, and to be waited for.
    pub disconnecting: Vec<&'a Allocation>,
    /// Status `unknown` on a node that is back, or back beside its replacement.
    pub reconnecting: Vec<&'a Allocation>,
    /// Failed, or marked for rescheduling.
    pub failed: Vec<&'a Allocation>,
    /// Finished successfully.
    pub complete: Vec<&'a Allocation>,
    /// Stopped, or already replaced.
    pub ignore: Vec<&'a Allocation>,
    /// The ids of allocations that a live allocation replaces, directly or
    /// through a chain of replacements (`previous_allocation`).
    pub superseded: HashSet<&'a str>,
    /// The ids of allocations that have a replacement: the `superseded` ones, and
    /// those with a link to or from one that is still wanted, ended or not. The link
    /// of one that was kept when its node came back names a stopped one, and says
    /// nothing.
    pub replaced: HashSet<&'a str>,
}

/// Sorts `allocs`, all of one group of `job`, into their sets as of `now` (Unix
/// nanoseconds).
pub fn classify<'a, V: ClusterView>(
    view: &V,
    job: &Job,
    allocs: &[&'a Allocation],
    now: i64,
) -> Sets<'a> {
    let superseded = superseded(allocs);
    let mut sets = Sets {
        replaced: replaced(allocs, &superseded),
        superseded,
        ..Sets::default()
    };
    for &alloc in allocs {
        let id = alloc.id.as_str();
        let (superseded, replaced) = (sets.superseded.contains(id), sets.replaced.contains(id));
        let node = view.node(&alloc.node_id).map(|n| n.status.as_str());
        let set = match kind(node, job, superseded, replaced, alloc, now) {
            Kind::Untainted => &mut sets.untainted,
            Kind::Migrate => &mut sets.migrate,
            Kind::Lost => &mut sets.lost,
            Kind::Disconnecting => &mut sets.disconnecting,
            Kind::Reconnecting => &mut sets.reconnecting,
            Kind::Failed => &mut sets.failed,
            Kind::Complete => &mut sets.complete,
            Kind::Ignore => &mut sets.ignore,
        };
        set.push(alloc);
    }
    sets
}

enum Kind {
    Untainted,
    Migrate,
    Lost,
    Disconnecting,
    Reconnecting,
    Failed,
    Complete,
    Ignore,
}

/// [`Sets::superseded`].
fn superseded<'a>(allocs: &[&'a Allocation]) -> HashSet<&'a str> {
    let by_id: HashMap<&str, &Allocation> = allocs.iter().map(|a| (a.id.as_str(), *a)).collect();
    let mut out = HashSet::new();
    for a in allocs.iter().filter(|a| is_live(a)) {
        let mut prev = a.previous_allocation.as_str();
        // The chain is at most as long as the list; a cycle stops there.
        for _ in 0..allocs.len() {
            if prev.is_empty() || !out.insert(prev) {
                break;
            }
            match by_id.get(prev) {
                Some(p) => prev = p.previous_allocation.as_str(),
                None => break,
            }
        }
    }
    out
}

/// [`Sets::replaced`].
fn replaced<'a>(allocs: &[&'a Allocation], superseded: &HashSet<&'a str>) -> HashSet<&'a str> {
    let wanted = || allocs.iter().filter(|a| a.desired_status == "run");
    let before = wanted().map(|a| a.previous_allocation.as_str());
    let wanted: HashSet<&str> = wanted().map(|a| a.id.as_str()).collect();
    let linked = allocs
        .iter()
        .filter(|a| wanted.contains(a.next_allocation.as_str()))
        .map(|a| a.id.as_str());
    let all = superseded.iter().copied().chain(linked);
    all.chain(before).collect()
}

/// Where `alloc` belongs, whose node has the status `node`, if there is one.
fn kind(
    node: Option<&str>,
    job: &Job,
    superseded: bool,
    replaced: bool,
    alloc: &Allocation,
    now: i64,
) -> Kind {
    if alloc.desired_status != "run" {
        return Kind::Ignore;
    }
    let client = alloc.client_status.as_str();
    if client == "complete" {
        return Kind::Complete;
    }
    let t = &alloc.desired_transition;
    if client == "failed" || t.reschedule == Some(true) || t.force_reschedule == Some(true) {
        return if replaced { Kind::Ignore } else { Kind::Failed };
    }
    let unknown = client == "unknown";
    let over = || lost_at(alloc, Some(job)).is_some_and(|at| at <= now);
    if matches!(node, None | Some("down")) || client == "lost" || unknown && over() {
        // Replaced or not, it still has to be stopped.
        return Kind::Lost;
    }
    let kind = job.r#type.as_str();
    let waits = || lost_after(alloc, Some(job)).is_some();
    if node == Some("disconnected") {
        return match client {
            // Nothing happens to it (recorded).
            _ if kind == "sysbatch" => Kind::Untainted,
            // Recorded: a system job waits for its node without `disconnect` too.
            _ if kind != "system" && !waits() => Kind::Lost,
            "running" | "pending" => Kind::Disconnecting,
            _ => Kind::Untainted,
        };
    }
    if unknown && kind == "system" && !waits() {
        return Kind::Lost;
    }
    if unknown || superseded {
        // Back while its replacement runs: whatever the client reports,
        // one of the pair has to go.
        Kind::Reconnecting
    } else if t.migrate == Some(true) {
        Kind::Migrate
    } else {
        Kind::Untainted
    }
}
