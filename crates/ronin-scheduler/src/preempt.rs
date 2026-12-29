//! Preemption: which allocations to evict on a node so that an
//! allocation fits there (public preemption docs).
//!
//! Eligible are live allocations of other jobs (any namespace) whose job
//! priority is at least [`PRIORITY_DELTA`] below the placing job's; an
//! allocation without its job is not eligible (plan Q48). Evicting one
//! frees everything it holds: CPU, memory, disk, cores, ports and device
//! instances (Q53). Placements already in the plan are never evicted.
//!
//! **Provisional (plan Q1, Q47):** the docs say victims are "selected
//! starting from the lowest priority, and scored according to how closely
//! they fit the job's required capacity", but give no formula. Until a
//! protocol doc does, victims are taken one at a time, lowest job priority
//! first, then the one whose CPU, memory and disk (each as a fraction of
//! the node's capacity) lie closest to what is still missing, then the
//! newest (`CreateIndex`) and by ID; once the ask fits, every victim whose
//! return still leaves room is given back, highest priority first. Nodes
//! are ranked by [`Cost`].

use std::cmp::Ordering;
use std::collections::HashSet;

use ronin_structs::{Allocation, Job, Node};

use crate::alloc::is_live;
use crate::ask::Ask;
use crate::capacity::{Capacity, Usage, alloc_steps, capacity_steps};
use crate::constraint::Matcher;
use crate::fit::fit;
use crate::random::Random;
use crate::{devices, ports};

/// How many priority levels a victim's job must be below the placing job.
pub const PRIORITY_DELTA: i64 = 10;

/// Whether `alloc` may be evicted for an allocation of `job` (module docs).
#[must_use]
pub fn eligible(alloc: &Allocation, job: &Job) -> bool {
    let own = alloc.namespace == job.namespace && alloc.job_id == job.id;
    is_live(alloc)
        && !own
        && alloc
            .job
            .as_ref()
            .is_some_and(|j| j.priority <= job.priority.saturating_sub(PRIORITY_DELTA))
}

/// The allocations among `live` (the node's allocations) to evict so that
/// `ask` of `job` fits on `node`, next to `planned` (what the plan already
/// placed there); `rng` draws dynamic ports. Empty when it fits as it is; `None` when even evicting
/// every eligible allocation is not enough, or once the steps of `matcher` are spent. See the
/// module docs.
#[must_use]
#[allow(clippy::too_many_arguments)] // the selection's state, passed through
pub fn victims<'a>(
    node: &Node,
    live: &[&'a Allocation],
    planned: &Usage,
    ask: &Ask,
    job: &Job,
    oversubscription: bool,
    rng: &dyn Random,
    matcher: &mut Matcher,
) -> Option<Vec<&'a Allocation>> {
    node.node_resources.as_ref()?;
    let cap = Capacity::of(node);
    let used_without = |evicted: &[&Allocation]| {
        let gone: HashSet<&str> = evicted.iter().map(|a| a.id.as_str()).collect();
        let mut used = Usage::of(
            live.iter()
                .copied()
                .filter(|a| !gone.contains(a.id.as_str())),
        );
        used.add(planned);
        used
    };
    // Every round adds up all of them a few times.
    let round = capacity_steps(node) + 3 * alloc_steps(live.iter().copied()) + planned.steps();
    let mut fits_without = |evicted: &[&Allocation]| {
        matcher.steps.charge(round)
            && fits(
                node,
                &cap,
                &used_without(evicted),
                ask,
                oversubscription,
                rng,
                matcher,
            )
    };
    let mut candidates: Vec<&'a Allocation> =
        live.iter().copied().filter(|a| eligible(a, job)).collect();
    if !fits_without(&candidates) {
        return None;
    }
    let mut chosen: Vec<&'a Allocation> = Vec::new();
    // Evicting every candidate fits, so this ends with a fit; bounded, as
    // dynamic ports are drawn anew on each check.
    for _ in 0..candidates.len() {
        if fits_without(&chosen) {
            break;
        }
        let missing = shortfall(&cap, &used_without(&chosen), ask);
        let next = candidates
            .iter()
            .enumerate()
            .min_by(|(_, a), (_, b)| order(&cap, &missing, a, b))
            .map(|(i, _)| i);
        chosen.extend(next.map(|i| candidates.swap_remove(i)));
    }
    // Give back what is not needed, highest priority first.
    let mut by_priority = chosen.clone();
    by_priority.sort_by_key(|a| std::cmp::Reverse(priority(a)));
    for victim in by_priority {
        let without: Vec<&'a Allocation> = chosen
            .iter()
            .copied()
            .filter(|a| a.id != victim.id)
            .collect();
        if fits_without(&without) {
            chosen = without;
        }
    }
    (!matcher.steps.spent()).then_some(chosen)
}

/// What evicting `victims` costs on `node`, to rank nodes (module docs).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Cost {
    /// The highest job priority among the victims (0 without victims).
    pub max_priority: i64,
    /// How many victims.
    pub count: usize,
    /// CPU, memory and disk evicted, each as a fraction of the node's
    /// capacity, summed.
    pub freed: f64,
}

impl PartialOrd for Cost {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(
            self.max_priority
                .cmp(&other.max_priority)
                .then(self.count.cmp(&other.count))
                .then(self.freed.total_cmp(&other.freed)),
        )
    }
}

/// The [`Cost`] of evicting `victims` on `node`.
#[must_use]
pub fn cost(node: &Node, victims: &[&Allocation]) -> Cost {
    let cap = Capacity::of(node);
    let freed = Usage::of(victims.iter().copied());
    Cost {
        max_priority: victims.iter().map(|a| priority(a)).max().unwrap_or(0),
        count: victims.len(),
        freed: fraction(freed.cpu_mhz, cap.cpu_mhz)
            + fraction(freed.memory_mb, cap.memory_mb)
            + fraction(freed.disk_mb, cap.disk_mb),
    }
}

/// Whether `ask` fits on `node` next to `used`: resources, ports and
/// devices.
fn fits(
    node: &Node,
    cap: &Capacity,
    used: &Usage,
    ask: &Ask,
    oversubscription: bool,
    rng: &dyn Random,
    matcher: &mut Matcher,
) -> bool {
    fit(cap, used, ask, oversubscription).is_ok()
        && ports::assign(node, used, &ask.ports, rng, &mut matcher.steps).is_ok()
        && devices::assign(node, used, &ask.devices, matcher).is_ok()
}

/// CPU, memory and disk still missing for `ask`, as fractions of `cap`.
fn shortfall(cap: &Capacity, used: &Usage, ask: &Ask) -> [f64; 3] {
    let missing = |used: i64, ask: i64, cap: i64| fraction((used + ask - cap).max(0), cap);
    [
        missing(used.cpu_mhz, ask.cpu_mhz, cap.cpu_mhz),
        missing(used.memory_mb, ask.memory_mb, cap.memory_mb),
        missing(used.disk_mb, ask.disk_mb, cap.disk_mb),
    ]
}

/// Victim order: job priority, distance to `missing`, newest, ID.
fn order(cap: &Capacity, missing: &[f64; 3], a: &Allocation, b: &Allocation) -> Ordering {
    priority(a)
        .cmp(&priority(b))
        .then_with(|| distance(cap, missing, a).total_cmp(&distance(cap, missing, b)))
        .then_with(|| b.create_index.cmp(&a.create_index))
        .then_with(|| a.id.cmp(&b.id))
}

/// How far what `alloc` holds is from `missing` (Euclidean, in fractions
/// of the node's capacity).
fn distance(cap: &Capacity, missing: &[f64; 3], alloc: &Allocation) -> f64 {
    let held = Usage::of(std::iter::once(alloc));
    let held = [
        fraction(held.cpu_mhz, cap.cpu_mhz),
        fraction(held.memory_mb, cap.memory_mb),
        fraction(held.disk_mb, cap.disk_mb),
    ];
    held.iter()
        .zip(missing)
        .map(|(h, m)| (h - m).powi(2))
        .sum::<f64>()
        .sqrt()
}

fn priority(alloc: &Allocation) -> i64 {
    alloc.job.as_ref().map_or(0, |j| j.priority)
}

/// `part / whole`, 0 when there is no whole.
#[allow(clippy::cast_precision_loss)] // MHz and MB are far below 2^52
fn fraction(part: i64, whole: i64) -> f64 {
    if whole <= 0 {
        0.0
    } else {
        part as f64 / whole as f64
    }
}
