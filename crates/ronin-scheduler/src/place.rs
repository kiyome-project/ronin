//! Placing the reconciler's allocations, one after another, into the
//! cluster the plan leaves (plan Task 25).
//!
//! Each placement holds its node's resources and counts for the distinct
//! constraints and spreads of the placements after it. A replacement for a
//! group with `ephemeral_disk.sticky` first tries the node of the
//! allocation it replaces ("a best-effort attempt to place the updated
//! allocation on the same machine") and falls back to every node; a
//! rescheduled allocation scores lower on the nodes it ran on.
//!
//! Replacements go first, so the capacity their old allocations free is
//! theirs. An old allocation whose stop waits on its replacement
//! (`deferred`: a destructive update, or a failed one that is rescheduled)
//! is hidden only while its replacement is placed, and shown again when that
//! fails, so an update that cannot be placed leaves the old version running.
//!
//! A place pinned to a node (system schedulers) is tried there only.
//! After a group's first failed placement its other unpinned placements
//! are not tried: they count as `CoalescedFailures` of the failed metric
//! (plan Q20); a pinned one is still tried, each node on its own, and a
//! failure adds to the same count. `queued` counts the unplaced allocations of every group of the
//! job (Q22). The class eligibility and `EscapedComputedClass` for a
//! blocked evaluation come from the failed placements only (Q23).
//!
//! A sticky attempt on the previous node never preempts: preemption comes
//! only after every node failed (Q51). The allocations a placement
//! preempts are stopped in the overlay, so
//! later placements of the plan neither use nor evict them again (Q54).

use std::collections::HashMap;
use std::sync::Arc;

use indexmap::IndexMap;
use ronin_structs::{AllocMetric, Allocation, Job, Node, TaskGroup};

use crate::constraint::Matcher;
use crate::distinct::{Planned, Proposed};
use crate::feasible::{Classes, escapes};
use crate::overlay::Overlay;
use crate::plan::PlannedAlloc;
use crate::random::Random;
use crate::reconcile::Place;
use crate::select::{Placement, Preemption, SchedulerParams, candidates, select_tracked};
use crate::steps::TEXT;
use crate::view::ClusterView;

/// The steps of a placement, without its nodes.
const PLACE: usize = 50;

/// What placing gave.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Placed {
    /// The placed allocations, in the order asked.
    pub allocs: Vec<PlannedAlloc>,
    /// Per group that failed: the metric of its first failure.
    pub failed: IndexMap<String, AllocMetric>,
    /// Per group of the job: the allocations not placed.
    pub queued: IndexMap<String, i64>,
    /// Computed class → whether a node of it passed a failed group's class
    /// checks.
    pub eligibility: IndexMap<String, bool>,
    /// Whether a failed group's constraints name unique node values.
    pub escaped: bool,
}

impl Placed {
    /// Adds a placement of `group` that failed with `metric`, having `seen`
    /// these classes.
    fn fail(&mut self, group: &str, metric: AllocMetric, seen: IndexMap<String, bool>) {
        *self.queued.entry(group.to_owned()).or_insert(0) += 1;
        for (class, ok) in seen {
            *self.eligibility.entry(class).or_insert(false) |= ok;
        }
        match self.failed.get_mut(group) {
            Some(m) => m.coalesced_failures += 1,
            None => {
                self.failed.insert(group.to_owned(), metric);
            }
        }
    }
}

/// Places `places` of `job`, replacements first, otherwise in order;
/// `deferred` tells whether an allocation's stop waits on its replacement,
/// `tracked` whether a group's placements belong to the job's deployment.
/// It stops once the steps of `matcher` are spent.
#[allow(clippy::too_many_arguments)] // the run's state
pub fn place_all<V: ClusterView>(
    view: &mut Overlay<'_, V>,
    job: &Job,
    places: &[Place],
    deferred: &dyn Fn(&str) -> bool,
    tracked: &dyn Fn(&str) -> bool,
    params: &SchedulerParams,
    rng: &dyn Random,
    matcher: &mut Matcher,
) -> Placed {
    let mut out = Placed {
        queued: job
            .task_groups
            .iter()
            .flatten()
            .map(|g| (g.name.clone(), 0))
            .collect(),
        ..Placed::default()
    };
    if places.is_empty() {
        return out;
    }
    let mut planned = Planned::default();
    let base = view.base();
    // Listed for the first placement that is not pinned to one.
    let mut nodes = None;
    let by_id: HashMap<&str, &Allocation> = base
        .allocs_by_job(&job.namespace, &job.id)
        .map(|a| (a.id.as_str(), a.as_ref()))
        .collect();
    // The first group of a name counts, so it goes in last.
    let bytes = JobBytes::of(job);
    let groups: HashMap<&str, (&TaskGroup, usize)> = job
        .task_groups
        .as_deref()
        .unwrap_or_default()
        .iter()
        .zip(&bytes.groups)
        .rev()
        .map(|(g, own)| (g.name.as_str(), (g, bytes.outer.saturating_add(*own))))
        .collect();
    // The class checks of the group at hand: only one group's are kept.
    let mut classes = Classes::new();
    let mut checked = "";
    let (replacing, fresh): (Vec<&Place>, Vec<&Place>) =
        places.iter().partition(|p| p.previous.is_some());
    for p in replacing.into_iter().chain(fresh) {
        let group = groups.get(p.group.as_str()).copied();
        // A pinned place is tried even after its group failed elsewhere.
        let skip = p.node.is_none() && out.failed.contains_key(&p.group);
        let (Some((group, bytes)), false) = (group, skip) else {
            *out.queued.entry(p.group.clone()).or_insert(0) += 1;
            if let Some(m) = out.failed.get_mut(&p.group) {
                m.coalesced_failures += 1;
            }
            continue;
        };
        // At worst it reads the group and what is outside of the groups, twice
        // for a sticky disk.
        if !matcher.steps.charge(PLACE + bytes / TEXT * 2) {
            break;
        }
        if checked != p.group {
            classes.clear();
            checked = &p.group;
        }
        let previous = p.previous.as_deref().and_then(|id| by_id.get(id).copied());
        let held = p.previous.as_deref().filter(|id| deferred(id));
        if let Some(id) = held {
            view.stop(id);
        }
        let mut seen = IndexMap::new();
        let mut metric = AllocMetric::default();
        let picked = pick(
            view,
            &mut nodes,
            job,
            group,
            &planned,
            previous,
            p.reschedule,
            p.node.as_deref(),
            params,
            rng,
            &mut metric,
            &mut seen,
            &mut classes,
            matcher,
        );
        if let Some(placement) = picked {
            // Its victims are gone for the rest of the plan (plan Q54).
            for victim in &placement.preempted {
                view.stop(victim);
            }
            let at = Proposed {
                // It was chosen among them.
                node_id: base.node(&placement.node_id).map_or("", |n| &n.id),
                task_group: &p.group,
            };
            planned.add(at, &placement.usage());
            out.allocs.push(PlannedAlloc {
                place: p.clone(),
                placement,
                metric,
                in_deployment: tracked(&p.group),
            });
        } else {
            if let Some(id) = held {
                view.unstop(id);
            }
            out.escaped |= escapes(job, group);
            out.fail(&p.group, metric, seen);
        }
    }
    out
}

/// The size of a job as JSON.
pub(crate) struct JobBytes {
    /// Without its groups.
    pub outer: usize,
    /// Of each group.
    pub groups: Vec<usize>,
}

impl JobBytes {
    pub(crate) fn of(job: &Job) -> Self {
        let groups: Vec<usize> = job.task_groups.iter().flatten().map(json_bytes).collect();
        Self {
            outer: json_bytes(job).saturating_sub(groups.iter().sum()),
            groups,
        }
    }
}

/// The size of `value` as JSON.
pub(crate) fn json_bytes<T: serde::Serialize>(value: &T) -> usize {
    serde_json::to_vec(value).map_or(usize::MAX, |json| json.len())
}

/// One placement: the previous node first for sticky disks, then every
/// node (whose metric and classes are kept).
#[allow(clippy::too_many_arguments)]
fn pick<'v, V: ClusterView>(
    view: &Overlay<'v, V>,
    nodes: &mut Option<Vec<&'v Arc<Node>>>,
    job: &Job,
    group: &TaskGroup,
    planned: &Planned<'_>,
    previous: Option<&Allocation>,
    reschedule: bool,
    pin: Option<&str>,
    params: &SchedulerParams,
    rng: &dyn Random,
    metric: &mut AllocMetric,
    seen: &mut IndexMap<String, bool>,
    classes: &mut Classes,
    matcher: &mut Matcher,
) -> Option<Placement> {
    // Only a reschedule avoids the nodes it ran on.
    let penalized = previous.filter(|_| reschedule);
    if let Some(node) = pin {
        return select_tracked(
            view,
            view.base().node(node).as_mut_slice(),
            job,
            group,
            planned,
            penalized,
            params,
            rng,
            metric,
            seen,
            classes,
            matcher,
        );
    }
    let sticky = group.ephemeral_disk.as_ref().is_some_and(|d| d.sticky);
    if let Some(prev) = previous.filter(|_| sticky) {
        // Preemption only after every node failed (plan Q51).
        let no_preemption = SchedulerParams {
            preemption: Preemption::default(),
            ..*params
        };
        let found = select_tracked(
            view,
            view.base().node(&prev.node_id).as_mut_slice(),
            job,
            group,
            planned,
            penalized,
            &no_preemption,
            rng,
            metric,
            seen,
            classes,
            matcher,
        );
        if found.is_some() {
            return found;
        }
        *metric = AllocMetric::default();
        seen.clear();
    }
    let nodes = nodes.get_or_insert_with(|| candidates(view.base(), job, matcher));
    select_tracked(
        view, nodes, job, group, planned, penalized, params, rng, metric, seen, classes, matcher,
    )
}
