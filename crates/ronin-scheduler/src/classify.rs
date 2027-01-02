//! Sorting a group's allocations into the reconciler's sets.
//!
//! The rules follow the public `disconnect`, `reschedule` and `migrate`
//! docs; the order in which they apply is the plan's (Task 16).

use std::collections::{HashMap, HashSet};

use ronin_structs::{Allocation, TaskGroup};

use crate::alloc::is_live;

use crate::view::ClusterView;

/// A group's allocations, each in exactly one list, in input order.
#[derive(Debug, Clone, Default)]
pub struct Sets<'a> {
    /// Running as wanted; nothing to do.
    pub untainted: Vec<&'a Allocation>,
    /// Marked for migration (a draining node).
    pub migrate: Vec<&'a Allocation>,
    /// On a node that is down or gone, or lost on its client.
    pub lost: Vec<&'a Allocation>,
    /// Running on a node that missed its heartbeat, within `lost_after`.
    pub disconnecting: Vec<&'a Allocation>,
    /// Status `unknown` on a node that is back.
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
    /// those whose `next_allocation` is still wanted, ended or not. The link of one
    /// that was kept when its node came back names a stopped one, and says nothing.
    pub replaced: HashSet<&'a str>,
}

/// Whether the group keeps allocations on a disconnected node: a positive
/// `disconnect.lost_after`, else a positive `max_client_disconnect` (Q17).
#[must_use]
pub fn keeps_disconnected(group: &TaskGroup) -> bool {
    group
        .disconnect
        .as_ref()
        .map(|d| d.lost_after)
        .filter(|n| *n > 0)
        .or(group.max_client_disconnect)
        .is_some_and(|n| n > 0)
}

/// Sorts `allocs` (all of `group`) into their sets.
pub fn classify<'a, V: ClusterView>(
    view: &V,
    group: &TaskGroup,
    allocs: &[&'a Allocation],
) -> Sets<'a> {
    let superseded = superseded(allocs);
    let mut sets = Sets {
        replaced: replaced(allocs, &superseded),
        superseded,
        ..Sets::default()
    };
    let keeps = keeps_disconnected(group);
    for &alloc in allocs {
        let id = alloc.id.as_str();
        let set = match kind(
            view,
            keeps,
            sets.superseded.contains(id),
            sets.replaced.contains(id),
            alloc,
        ) {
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
    let wanted = allocs.iter().filter(|a| a.desired_status == "run");
    let wanted: HashSet<&str> = wanted.map(|a| a.id.as_str()).collect();
    let linked = allocs
        .iter()
        .filter(|a| wanted.contains(a.next_allocation.as_str()))
        .map(|a| a.id.as_str());
    superseded.iter().copied().chain(linked).collect()
}

fn kind<V: ClusterView>(
    view: &V,
    keeps: bool,
    superseded: bool,
    replaced: bool,
    alloc: &Allocation,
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
    let node = view.node(&alloc.node_id).map(|n| n.status.as_str());
    let lost = match node {
        None | Some("down") => true,
        _ => client == "lost",
    };
    if lost {
        // Replaced or not, it still has to be stopped.
        return Kind::Lost;
    }
    match (node, client) {
        // Back while its replacement runs: whatever the client reports,
        // one of the pair has to go.
        (Some("ready"), "unknown") => return Kind::Reconnecting,
        (Some("ready"), _) if superseded => return Kind::Reconnecting,
        (Some("disconnected"), _) if !keeps => return Kind::Lost,
        (Some("disconnected"), "running" | "pending") => return Kind::Disconnecting,
        (Some("disconnected"), _) => return Kind::Untainted,
        _ => {}
    }
    if t.migrate == Some(true) {
        Kind::Migrate
    } else {
        Kind::Untainted
    }
}
