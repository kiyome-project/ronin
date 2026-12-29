//! Picking a node for one allocation (public scheduling, affinity and
//! scheduler configuration docs).
//!
//! The nodes are drawn with the injected randomness ([`draw`]) and checked
//! in that order: feasibility ([`crate::feasible`]), resources
//! ([`crate::fit`]), ports and devices. A node that is feasible but runs
//! out of something counts as exhausted, by dimension and node class.
//! Nodes that fit are scored ([`crate::score`]) until the node limit is
//! reached:
//!
//! - with affinities or spreads, the group's count, at most
//!   `NodeLimitForFeasibilityChecks` (100 by default);
//! - otherwise two for batch jobs, and for service jobs two or the log2
//!   of the nodes in the job's node pool and datacenters, whichever is
//!   more.
//!
//! The best final score wins; a tie keeps the node checked first.
//! `ScoreMetaData` lists every scored node, best first.
//!
//! A node without fingerprinted resources (`NodeResources`) is exhausted
//! (`resources`), whatever the group asks.
//!
//! Placements already in the plan hold resources: the caller passes, per
//! node, the [`Usage`] of what it has placed there
//! ([`Placement::usage`]), and they count with the node's allocations.
//!
//! The node limit with affinities or spreads is the group's count, at most
//! `NodeLimitForFeasibilityChecks`, but never less than the limit without
//! them.
//!
//! Preemption: when no node fits and the job's type may preempt
//! (`PreemptionConfig`), each feasible node that ran out of something is
//! asked for victims ([`crate::preempt`]), until the node limit of them
//! make room; the one whose victims cost least wins, then the best score
//! (plan Q47, Q51). The placement lists
//! its victims in [`Placement::preempted`]; the metric stays that of the
//! failed pass.
//!
//! Metrics: the work (nodes evaluated, filtered and exhausted, and why)
//! adds up over calls; the pool and datacenter counts and `ScoreMetaData`
//! describe the latest call.

use std::collections::HashMap;
use std::hash::BuildHasher;
use std::sync::Arc;

use indexmap::IndexMap;
use ronin_structs::{
    AllocMetric, AllocatedDeviceResource, AllocatedPortMapping, Allocation, Job, Node, NodePool,
    NodeScoreMeta, PreemptionConfig, SchedulerConfiguration, TaskGroup,
};

use crate::alloc::is_live;
use crate::ask::Ask;
use crate::capacity::{Capacity, Usage, capacity_steps, on_node_steps};
use crate::constraint::Matcher;
use crate::distinct::{Planned, Proposed, count_values};
use crate::feasible::{Classes, Feasibility};
use crate::filters::{in_datacenters, in_pool};
use crate::fit::fit;
use crate::preempt::{Cost, cost, victims};
use crate::random::{Random, draw};
use crate::score::{Algorithm, ScoreInput, Scores, score};
use crate::steps::{Steps, TEXT};
use crate::view::ClusterView;
use crate::{devices, ports};

const DEFAULT_NODE_LIMIT: usize = 100;
/// Dimension name: a node without fingerprinted resources.
pub const DIM_RESOURCES: &str = "resources";
const ALGORITHM_SPREAD: &str = "spread";
const BATCH_TYPES: [&str; 2] = ["batch", "sysbatch"];

/// The steps that one evaluation may take ([`crate::steps`]), over all runs of
/// the scheduler for one delivery. The worst input found then stays under the
/// 60 s that the broker gives a delivery, and 50 000 placements with ten
/// constraints on 5000 nodes take less than a tenth, a fifth in a cluster that
/// they fill (measured: node registration plan, Task 4).
pub const MAX_STEPS: u64 = 500_000_000;
/// The steps to score a node, without its affinities and spreads.
const SCORE: usize = 10;

/// The scheduler configuration that matters for picking nodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchedulerParams {
    /// `SchedulerAlgorithm`.
    pub algorithm: Algorithm,
    /// `MemoryOversubscriptionEnabled`.
    pub oversubscription: bool,
    /// `NodeLimitForFeasibilityChecks`.
    pub node_limit: usize,
    /// `PreemptionConfig`.
    pub preemption: Preemption,
    /// The most steps that one evaluation may take ([`MAX_STEPS`]).
    pub max_steps: u64,
}

/// Which scheduler types may preempt (`PreemptionConfig`).
#[allow(clippy::struct_excessive_bools)] // one switch per scheduler type, as on the wire
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Preemption {
    /// `SystemSchedulerEnabled`.
    pub system: bool,
    /// `SysBatchSchedulerEnabled`.
    pub sysbatch: bool,
    /// `BatchSchedulerEnabled`.
    pub batch: bool,
    /// `ServiceSchedulerEnabled`.
    pub service: bool,
}

impl Preemption {
    /// Whether jobs of `job_type` may preempt; an empty type is `service`.
    #[must_use]
    pub fn allows(&self, job_type: &str) -> bool {
        match job_type {
            "system" => self.system,
            "sysbatch" => self.sysbatch,
            "batch" => self.batch,
            "service" | "" => self.service,
            _ => false,
        }
    }
}

/// The scheduler configuration a cluster has before an operator sets one
/// (operator scheduler API docs; recorded `operator.toml` step `fresh`):
/// `binpack`, a node limit of 0 (which [`SchedulerParams::of`] reads as
/// 100), no memory oversubscription, preemption for system jobs only.
#[must_use]
pub fn nomad_defaults() -> SchedulerConfiguration {
    SchedulerConfiguration {
        scheduler_algorithm: "binpack".into(),
        preemption_config: PreemptionConfig {
            system_scheduler_enabled: true,
            sys_batch_scheduler_enabled: false,
            batch_scheduler_enabled: false,
            service_scheduler_enabled: false,
        },
        // No memory oversubscription: the default.
        ..SchedulerConfiguration::default()
    }
}

impl SchedulerParams {
    /// The cluster's configuration, with the node pool's overrides.
    #[must_use]
    pub fn of(cfg: &SchedulerConfiguration, pool: Option<&NodePool>) -> Self {
        let pool = pool.and_then(|p| p.scheduler_configuration.as_deref());
        let algorithm = pool
            .map(|p| p.scheduler_algorithm.as_str())
            .filter(|a| !a.is_empty())
            .unwrap_or(&cfg.scheduler_algorithm);
        Self {
            algorithm: if algorithm == ALGORITHM_SPREAD {
                Algorithm::Spread
            } else {
                Algorithm::Binpack
            },
            oversubscription: pool
                .and_then(|p| p.memory_oversubscription_enabled)
                .unwrap_or(cfg.memory_oversubscription_enabled),
            node_limit: usize::try_from(cfg.node_limit_for_feasibility_checks)
                .ok()
                .filter(|n| *n > 0)
                .unwrap_or(DEFAULT_NODE_LIMIT),
            preemption: Preemption {
                system: cfg.preemption_config.system_scheduler_enabled,
                sysbatch: cfg.preemption_config.sys_batch_scheduler_enabled,
                batch: cfg.preemption_config.batch_scheduler_enabled,
                service: cfg.preemption_config.service_scheduler_enabled,
            },
            max_steps: MAX_STEPS,
        }
    }
}

/// Where an allocation goes, and what it gets there.
#[derive(Debug, Clone, PartialEq)]
pub struct Placement {
    /// The node.
    pub node_id: String,
    /// CPU in MHz, exclusive cores included.
    pub cpu_mhz: i64,
    /// Memory in MB.
    pub memory_mb: i64,
    /// Disk in MB.
    pub disk_mb: i64,
    /// Exclusive cores.
    pub cores: Vec<u16>,
    /// The memory limit in MB.
    pub memory_max_mb: i64,
    /// Ports.
    pub ports: Vec<AllocatedPortMapping>,
    /// Devices, by task.
    pub devices: Vec<(String, AllocatedDeviceResource)>,
    /// Its scores.
    pub scores: Scores,
    /// The allocations it evicts (preemption), by ID; empty without.
    pub preempted: Vec<String>,
}

impl Placement {
    /// What the placement holds on its node, for later placements in the
    /// same plan.
    #[must_use]
    pub fn usage(&self) -> Usage {
        Usage {
            cpu_mhz: self.cpu_mhz,
            memory_mb: self.memory_mb,
            disk_mb: self.disk_mb,
            cores: self.cores.iter().copied().collect(),
            ports: self
                .ports
                .iter()
                .filter_map(|p| Some((p.host_ip.clone(), u16::try_from(p.value).ok()?)))
                .collect(),
            device_ids: self
                .devices
                .iter()
                .flat_map(|(_, d)| d.device_i_ds.iter().flatten().cloned())
                .collect(),
        }
    }
}

/// Picks a node for one allocation of `group`, or `None`. `proposed` are
/// the job's placements already in the plan, and `planned` what they hold
/// per node; `previous` is the allocation being rescheduled, if any. Adds
/// to `metric` (see the module docs).
#[allow(clippy::too_many_arguments)]
pub fn select<V: ClusterView, H: BuildHasher>(
    view: &V,
    job: &Job,
    group: &TaskGroup,
    proposed: &[Proposed<'_>],
    planned: &HashMap<String, Usage, H>,
    previous: Option<&Allocation>,
    params: &SchedulerParams,
    rng: &dyn Random,
    metric: &mut AllocMetric,
) -> Option<Placement> {
    let mut in_plan = Planned::default();
    for p in proposed {
        in_plan.add(*p, &Usage::default());
    }
    for (node, usage) in planned {
        in_plan.usage.insert(node, usage.clone());
    }
    select_tracked(
        view,
        &mut candidates(view, job, &mut Steps::default()),
        job,
        group,
        &in_plan,
        previous,
        params,
        rng,
        metric,
        &mut IndexMap::new(),
        &mut Classes::new(),
        &mut Matcher::default(),
    )
}

/// The nodes in the job's pool and datacenters, as far as `steps` allow.
pub fn candidates<'v, V: ClusterView>(
    view: &'v V,
    job: &Job,
    steps: &mut Steps,
) -> Vec<&'v Arc<Node>> {
    let datacenters = job.datacenters.as_deref().unwrap_or(&[]);
    let names = datacenters.iter().map(|d| 1 + d.len() / TEXT);
    let each = 2 + names.sum::<usize>();
    view.nodes()
        .take_while(|n| {
            let compared = datacenters.len().saturating_mul(n.datacenter.len() / TEXT);
            steps.charge(each.saturating_add(compared))
        })
        .filter(|n| in_pool(job, n) && in_datacenters(datacenters, &n.datacenter))
        .collect()
}

/// [`select`] among `nodes`, whose order it changes and need not be random;
/// also adds the computed classes it checked to `eligibility` (a class stays
/// eligible once a node of it passed), and to `classes` what the class checks
/// gave, which holds for the later placements of the group.
#[allow(clippy::too_many_arguments)]
pub fn select_tracked<V: ClusterView>(
    view: &V,
    nodes: &mut [&Arc<Node>],
    job: &Job,
    group: &TaskGroup,
    planned: &Planned<'_>,
    previous: Option<&Allocation>,
    params: &SchedulerParams,
    rng: &dyn Random,
    metric: &mut AllocMetric,
    eligibility: &mut IndexMap<String, bool>,
    classes: &mut Classes,
    matcher: &mut Matcher,
) -> Option<Placement> {
    let limit = node_limit(job, group, params, nodes.len());
    let ranking = Ranking {
        view,
        job,
        group,
        planned,
        params,
        rng,
        ask: Ask::of(group),
        affinities: affinities(job, group),
        spreads: Spreads::of(view, job, group, &planned.proposed, &mut matcher.steps),
        previous_nodes: previous_nodes(previous),
    };
    let mut feasible = Feasibility::new(view, job, group, &planned.proposed, matcher);
    feasible.classes = std::mem::take(classes);
    let mut ranked: Vec<(Placement, f64)> = Vec::new();
    // Feasible nodes that ran out of something, with what the plan holds
    // there: the candidates for preemption.
    let mut exhausted: Vec<(&Arc<Node>, Usage)> = Vec::new();
    for at in 0..nodes.len() {
        if ranked.len() >= limit || feasible.matcher.steps.spent() {
            break;
        }
        let Some(node) = draw(rng, nodes, at) else {
            break;
        };
        if feasible.check(node).is_err() {
            continue;
        }
        let held = planned
            .usage
            .get(node.id.as_str())
            .cloned()
            .unwrap_or_default();
        let on_node = on_node_steps(view, &node.id);
        if !feasible
            .matcher
            .steps
            .charge(on_node.saturating_add(held.steps()))
        {
            break;
        }
        let mut used = Usage::of(view.allocs_by_node(&node.id).map(AsRef::as_ref));
        used.add(&held);
        match ranking.place(node, &used, feasible.matcher) {
            Ok(ranked_node) => ranked.push(ranked_node),
            Err(dimension) => {
                metric.nodes_exhausted += 1;
                bump(&mut metric.dimension_exhausted, &dimension);
                bump(&mut metric.class_exhausted, &node.node_class);
                exhausted.push((node, held));
            }
        }
    }
    *classes = std::mem::take(&mut feasible.classes);
    merge(metric, feasible.metric());
    for (class, ok) in feasible.class_eligibility() {
        *eligibility.entry(class).or_insert(false) |= ok;
    }
    // Stable: a tie keeps the node checked first.
    ranked.sort_by(|a, b| b.1.total_cmp(&a.1));
    // Null, not empty, when no node was ranked (recorded: `events.json`
    // and `followups.json`, `FailedTGAllocs`).
    metric.score_meta_data = (!ranked.is_empty()).then(|| {
        ranked
            .iter()
            .map(|(p, total)| score_meta(p, *total))
            .collect()
    });
    let best = ranked.into_iter().next().map(|(p, _)| p);
    if best.is_some() || !params.preemption.allows(&job.r#type) {
        return best;
    }
    ranking.preempt(&exhausted, limit, feasible.matcher)
}

/// What ranking nodes for one allocation needs.
struct Ranking<'a, V> {
    view: &'a V,
    job: &'a Job,
    group: &'a TaskGroup,
    planned: &'a Planned<'a>,
    params: &'a SchedulerParams,
    rng: &'a dyn Random,
    ask: Ask,
    affinities: Vec<&'a ronin_structs::Affinity>,
    spreads: Spreads<'a>,
    previous_nodes: Vec<String>,
}

impl<V: ClusterView> Ranking<'_, V> {
    /// The placement on `node` next to `used`, with its final score, or the
    /// dimension that the node ran out of.
    fn place(
        &self,
        node: &Node,
        used: &Usage,
        matcher: &mut Matcher,
    ) -> Result<(Placement, f64), String> {
        let ask = &self.ask;
        if !matcher
            .steps
            .charge(1 + capacity_steps(node) + used.cores.len())
        {
            return Err(String::new());
        }
        if node.node_resources.is_none() {
            return Err(DIM_RESOURCES.to_owned());
        }
        let f = fit(&Capacity::of(node), used, ask, self.params.oversubscription)?;
        let steps = SCORE + self.previous_nodes.len() + used.steps();
        if !matcher.steps.charge(steps) {
            return Err(String::new());
        }
        let ports = ports::assign(node, used, &ask.ports, self.rng, &mut matcher.steps)?;
        let devices = devices::assign(node, used, &ask.devices, matcher)?;
        let scores = score(
            &ScoreInput {
                node,
                fit: &f,
                algorithm: self.params.algorithm,
                same_group_on_node: self.same_group_on_node(&node.id),
                group_count: self.group.count,
                previous_nodes: &self.previous_nodes,
                affinities: &self.affinities,
                spreads: &self.spreads.list,
                spread_counts: &self.spreads.counts,
                spread_totals: &self.spreads.totals,
                region: self.view.region(),
            },
            matcher,
        );
        let total = scores.final_score();
        Ok((
            Placement {
                node_id: node.id.clone(),
                cpu_mhz: f.cpu_mhz,
                memory_mb: ask.memory_mb,
                disk_mb: ask.disk_mb,
                cores: f.cores,
                memory_max_mb: f.memory_max_mb,
                ports,
                devices,
                scores,
                preempted: Vec::new(),
            },
            total,
        ))
    }

    /// Places on the exhausted node whose victims cost least (then the best
    /// score), evicting them, among the first `limit` nodes where victims make
    /// room; `None` when preemption helps nowhere.
    fn preempt(
        &self,
        exhausted: &[(&Arc<Node>, Usage)],
        limit: usize,
        matcher: &mut Matcher,
    ) -> Option<Placement> {
        let mut best: Option<(Cost, f64, Placement)> = None;
        let mut scored = 0;
        for (node, held) in exhausted {
            if scored >= limit || matcher.steps.spent() {
                break;
            }
            if !matcher.steps.charge(on_node_steps(self.view, &node.id)) {
                break;
            }
            let live: Vec<&Allocation> = self
                .view
                .allocs_by_node(&node.id)
                .map(AsRef::as_ref)
                .filter(|a| is_live(a))
                .collect();
            // A node whose victims make room takes the placement.
            let Some(evicted) = victims(
                node,
                &live,
                held,
                &self.ask,
                self.job,
                self.params.oversubscription,
                self.rng,
                matcher,
            ) else {
                continue;
            };
            // Each of them is compared with each victim.
            if !matcher
                .steps
                .charge(live.len().saturating_mul(evicted.len()) / 8)
            {
                break;
            }
            let mut used = Usage::of(
                live.iter()
                    .copied()
                    .filter(|a| !evicted.iter().any(|e| e.id == a.id)),
            );
            used.add(held);
            let Ok((mut placement, total)) = self.place(node, &used, matcher) else {
                continue;
            };
            scored += 1;
            let cost = cost(node, &evicted);
            let better = best.as_ref().is_none_or(|(c, t, _)| {
                cost < *c || (cost.partial_cmp(c) == Some(std::cmp::Ordering::Equal) && total > *t)
            });
            if better {
                placement.preempted = evicted.iter().map(|a| a.id.clone()).collect();
                best = Some((cost, total, placement));
            }
        }
        best.map(|(_, _, p)| p)
    }

    /// The group's live allocations and placements in the plan on `node_id`.
    fn same_group_on_node(&self, node_id: &str) -> usize {
        let (job, group) = (self.job, self.group);
        self.view
            .allocs_by_node(node_id)
            .filter(|a| {
                is_live(a)
                    && a.task_group == group.name
                    && a.job_id == job.id
                    && a.namespace == job.namespace
            })
            .count()
            + self.planned.count(Proposed {
                node_id,
                task_group: &group.name,
            })
    }
}

/// A scored node, as placement metrics show it.
fn score_meta(p: &Placement, total: f64) -> NodeScoreMeta {
    NodeScoreMeta {
        node_id: p.node_id.clone(),
        scores: Some(
            p.scores
                .0
                .iter()
                .map(|(k, v)| ((*k).to_owned(), *v))
                .collect(),
        ),
        norm_score: total,
    }
}

/// The job's and the group's spreads, with what each counts.
struct Spreads<'a> {
    list: Vec<&'a ronin_structs::Spread>,
    /// Per spread: attribute value → allocations counted.
    counts: Vec<HashMap<String, usize>>,
    /// Per spread: the count it spreads.
    totals: Vec<i64>,
}

impl<'a> Spreads<'a> {
    /// Job spreads count the job's allocations over the sum of its group
    /// counts; group spreads count the group's over its count.
    fn of<V: ClusterView>(
        view: &V,
        job: &'a Job,
        group: &'a TaskGroup,
        proposed: &[Proposed<'_>],
        steps: &mut Steps,
    ) -> Self {
        let job_spreads = job.spreads.iter().flatten().map(|s| (s, None));
        let group_spreads = group
            .spreads
            .iter()
            .flatten()
            .map(|s| (s, Some(group.name.as_str())));
        let scoped: Vec<_> = job_spreads.chain(group_spreads).collect();
        let job_total: i64 = job.task_groups.iter().flatten().map(|g| g.count).sum();
        Self {
            list: scoped.iter().map(|(s, _)| *s).collect(),
            counts: scoped
                .iter()
                .map(|(s, scope)| spread_counts(view, job, proposed, s, *scope, steps))
                .collect(),
            totals: scoped
                .iter()
                .map(|(_, scope)| {
                    if scope.is_some() {
                        group.count
                    } else {
                        job_total
                    }
                })
                .collect(),
        }
    }
}

/// How many fitting nodes to score of `candidates` (see the module docs).
fn node_limit(job: &Job, group: &TaskGroup, params: &SchedulerParams, candidates: usize) -> usize {
    let preferences = job.affinities.as_ref().is_some_and(|a| !a.is_empty())
        || job.spreads.as_ref().is_some_and(|s| !s.is_empty())
        || group.affinities.as_ref().is_some_and(|a| !a.is_empty())
        || group.spreads.as_ref().is_some_and(|s| !s.is_empty())
        || group
            .tasks
            .iter()
            .flatten()
            .any(|t| t.affinities.as_ref().is_some_and(|a| !a.is_empty()));
    let base = if BATCH_TYPES.contains(&job.r#type.as_str()) {
        2
    } else {
        // ceil(log2(n)) for n >= 2; at least two.
        let log2 = usize::try_from(candidates.saturating_sub(1).bit_width()).unwrap_or(usize::MAX);
        log2.max(2)
    };
    if preferences {
        let wanted = usize::try_from(group.count)
            .unwrap_or(0)
            .min(params.node_limit);
        base.max(wanted)
    } else {
        base
    }
}

/// Job, group and task affinities.
fn affinities<'a>(job: &'a Job, group: &'a TaskGroup) -> Vec<&'a ronin_structs::Affinity> {
    job.affinities
        .iter()
        .flatten()
        .chain(group.affinities.iter().flatten())
        .chain(
            group
                .tasks
                .iter()
                .flatten()
                .flat_map(|t| t.affinities.iter().flatten()),
        )
        .collect()
}

/// The nodes a rescheduled allocation ran on: its own and those in its
/// reschedule tracker.
fn previous_nodes(previous: Option<&Allocation>) -> Vec<String> {
    previous
        .map(|p| {
            std::iter::once(p.node_id.clone())
                .chain(
                    p.reschedule_tracker
                        .iter()
                        .flat_map(|t| t.events.iter().flatten())
                        .map(|e| e.prev_node_id.clone()),
                )
                .collect()
        })
        .unwrap_or_default()
}

/// Attribute value → the live and proposed allocations of the job, or of
/// its group `scope`, with that value.
fn spread_counts<V: ClusterView>(
    view: &V,
    job: &Job,
    proposed: &[Proposed<'_>],
    spread: &ronin_structs::Spread,
    scope: Option<&str>,
    steps: &mut Steps,
) -> HashMap<String, usize> {
    let in_scope = |group: &str| scope.is_none_or(|g| g == group);
    let nodes = view
        .allocs_by_job(&job.namespace, &job.id)
        .filter(|a| is_live(a) && in_scope(&a.task_group))
        .map(|a| a.node_id.as_str())
        .chain(
            proposed
                .iter()
                .filter(|p| in_scope(p.task_group))
                .map(|p| p.node_id),
        );
    count_values(view, &spread.attribute, nodes, steps)
}

/// Adds the feasibility work of one selection to `into`; the pool, its
/// count and the datacenter counts are this selection's.
fn merge(into: &mut AllocMetric, from: &AllocMetric) {
    into.nodes_evaluated += from.nodes_evaluated;
    into.nodes_filtered += from.nodes_filtered;
    into.node_pool.clone_from(&from.node_pool);
    into.nodes_in_pool = from.nodes_in_pool;
    into.nodes_available.clone_from(&from.nodes_available);
    for (field, from) in [
        (&mut into.class_filtered, &from.class_filtered),
        (&mut into.constraint_filtered, &from.constraint_filtered),
    ] {
        for (k, v) in from.iter().flatten() {
            *field
                .get_or_insert_with(IndexMap::new)
                .entry(k.clone())
                .or_insert(0) += v;
        }
    }
}

fn bump(map: &mut Option<IndexMap<String, i64>>, key: &str) {
    *map.get_or_insert_with(IndexMap::new)
        .entry(key.to_owned())
        .or_insert(0) += 1;
}
