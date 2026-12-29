//! The feasibility phase (public scheduling docs: "the scheduler finds
//! nodes that are feasible by filtering nodes in datacenters and node
//! pools not used by the job, unhealthy nodes, those missing necessary
//! drivers, and those failing the specified constraints").
//!
//! Checks run in this order: readiness, node pool, datacenter, drivers;
//! then the job, group and task constraints that name no unique node
//! value, cached per computed class and datacenter; then host volumes,
//! constraints on unique values, and the distinct constraints.
//!
//! The cache assumes a client's computed class covers its attributes,
//! meta, node class and pool; which node fields it covers is not in the
//! protocol docs yet. Driver health changes at runtime and is checked per
//! node; the datacenter is part of the cache key.
//!
//! Provisional: `distinct_property` and host-volume filters do not yet add to
//! `ConstraintFiltered` or `ClassFiltered`; no recording covers them.
//!
//! Task-level `distinct_*` constraints are not allowed (constraint docs)
//! and are ignored here; job validation rejects them.
//!
//! [`Feasibility::metric`] reports what was filtered in an
//! [`AllocMetric`]: the job's node pool, nodes evaluated and filtered,
//! nodes in the pool, nodes available per datacenter (an empty map, not
//! null, when there are none), nodes filtered per node class by the
//! cached checks, the drivers and `distinct_hosts`, and nodes filtered per
//! constraint, a missing driver as `missing drivers` and `distinct_hosts`
//! as itself. A node outside the
//! job's pool or datacenters is not a candidate: it is neither evaluated
//! nor filtered, nor counted in the pool (recorded: `events.json`,
//! `FailedTGAllocs.g` of a job in a pool without nodes, against a dev agent
//! whose node is in `default`: `NodePool` `"empty"`, `NodesAvailable: {}`,
//! every count 0; `fixtures/sched/recorded/pools-and-datacenters.json`:
//! the placed allocations' metrics in steps `dc1`, `dc-glob` and `all-dc2`
//! show `NodesInPool` 1, 1 and 2, only the nodes of the job's datacenters,
//! and step `dc3`, a job in `dc3` and pool `default`, has every count 0).

use std::collections::HashMap;
use std::sync::Arc;

use indexmap::IndexMap;

use ronin_structs::{AllocMetric, Constraint, Job, Node, TaskGroup};

use crate::constraint::{Matcher, constraint_key};
use crate::distinct::{Distinct, DistinctViolation, Proposed};
use crate::filters::{
    in_datacenters, in_pool, job_pool, missing_driver, missing_host_volume, pattern_steps, ready,
    undetected_driver,
};
use crate::interp::is_unique;
use crate::steps::TEXT;
use crate::view::ClusterView;

/// The `ConstraintFiltered` key of a node without a task's driver
/// (recorded: `fixtures/sched/recorded/pools-and-datacenters.json`, step
/// `edge`). A detected but unhealthy driver is counted the same way:
/// provisional, no recording shows it.
const MISSING_DRIVERS: &str = "missing drivers";

/// The `ConstraintFiltered` key of a node `distinct_hosts` rules out; it
/// counts per node class too (recorded:
/// `fixtures/sched/recorded/distinct-hosts.json`).
const DISTINCT_HOSTS: &str = "distinct_hosts";

/// The steps to look at one node, without its constraints: at worst nothing of
/// it is in the processor's caches.
const NODE: usize = 7;
/// The steps more for a node that is filtered, and for the first one of a
/// class.
const FILTERED: usize = 3;
const CLASS: usize = 8;

/// (computed class, datacenter) → the result of a group's class checks, which
/// is the same for each placement of it.
pub type Classes = HashMap<(String, String), Result<(), Filtered>>;

/// Why a node is not feasible.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Filtered {
    /// Not ready, not eligible, or draining.
    NotReady,
    /// Not in the job's node pool.
    Pool,
    /// Not in the job's datacenters.
    Datacenter,
    /// A task's driver is missing or unhealthy.
    Driver(String),
    /// A constraint fails; its key.
    Constraint(Arc<str>),
    /// A host volume is missing or read-only.
    HostVolume(String),
    /// `distinct_hosts`.
    DistinctHosts,
    /// `distinct_property`; the constraint's key.
    DistinctProperty(String),
}

/// Feasibility checks for one task group of a job. See the module docs.
#[derive(Debug)]
pub struct Feasibility<'a, V> {
    view: &'a V,
    job: &'a Job,
    group: &'a TaskGroup,
    region: String,
    /// Constraints every node of a class answers alike.
    class_constraints: Vec<&'a Constraint>,
    /// Constraints on unique node values.
    unique_constraints: Vec<&'a Constraint>,
    /// The placements already in the plan.
    proposed: &'a [Proposed<'a>],
    /// Made for the first node that passes the other checks: it reads all
    /// allocations of the job.
    distinct: Option<Distinct>,
    /// The matcher of the delivery, with its steps.
    pub(crate) matcher: &'a mut Matcher,
    /// What each node takes for the group's drivers and volumes and the job's
    /// datacenters, in steps.
    node_steps: usize,
    /// The results of the class checks so far.
    pub(crate) classes: Classes,
    /// Computed class → whether a node of it passed the class checks.
    eligibility: IndexMap<String, bool>,
    class_checks: usize,
    metric: AllocMetric,
}

impl<'a, V: ClusterView> Feasibility<'a, V> {
    /// Checks for `group` of `job`; `proposed` are the placements already
    /// in the plan.
    pub fn new(
        view: &'a V,
        job: &'a Job,
        group: &'a TaskGroup,
        proposed: &'a [Proposed<'a>],
        matcher: &'a mut Matcher,
    ) -> Self {
        let names = group.tasks.iter().flatten().map(|t| &t.driver).chain(
            group
                .volumes
                .iter()
                .flatten()
                .filter_map(|(_, v)| v.as_ref())
                .map(|v| &v.source),
        );
        let node_steps = NODE
            + names.map(|n| 1 + n.len() / TEXT).sum::<usize>()
            + pattern_steps(job.datacenters.as_deref().unwrap_or(&[]));
        let constraints = all_constraints(job, group)
            .filter(|c| !matches!(c.operand.as_str(), "distinct_hosts" | "distinct_property"));
        let (unique_constraints, class_constraints) =
            constraints.partition(|c| is_unique(&c.l_target) || is_unique(&c.r_target));
        Self {
            view,
            job,
            group,
            region: view.region().to_owned(),
            class_constraints,
            unique_constraints,
            proposed,
            distinct: None,
            matcher,
            node_steps,
            classes: Classes::new(),
            eligibility: IndexMap::new(),
            class_checks: 0,
            metric: AllocMetric {
                node_pool: job_pool(job).to_owned(),
                nodes_available: Some(IndexMap::new()),
                ..AllocMetric::default()
            },
        }
    }

    /// Charges the steps to look at `node`.
    fn visit(&mut self, node: &Node) -> bool {
        let datacenters = self.job.datacenters.as_ref().map_or(0, Vec::len);
        let texts = [&node.computed_class, &node.node_class, &node.datacenter];
        let bytes = texts.iter().map(|t| t.len()).sum::<usize>()
            + datacenters.saturating_mul(node.datacenter.len());
        self.matcher.steps.charge(self.node_steps + bytes / TEXT)
    }

    /// Whether `node` can take the group, and why not.
    ///
    /// # Errors
    /// The first check the node fails; any of them once the steps are spent.
    pub fn check(&mut self, node: &Node) -> Result<(), Filtered> {
        if !self.visit(node) {
            return Err(Filtered::Pool);
        }
        // Not a candidate: not counted (module docs).
        self.candidate(node)?;
        self.metric.nodes_evaluated += 1;
        let result = self.run(node);
        if let Err(why) = &result {
            self.matcher.steps.charge(FILTERED);
            self.metric.nodes_filtered += 1;
            match why {
                Filtered::Constraint(key) => {
                    self.matcher.steps.charge(key.len() / TEXT);
                    bump(&mut self.metric.constraint_filtered, key);
                }
                Filtered::Driver(_) => {
                    bump(&mut self.metric.constraint_filtered, MISSING_DRIVERS);
                }
                Filtered::DistinctHosts => {
                    bump(&mut self.metric.constraint_filtered, DISTINCT_HOSTS);
                    bump(&mut self.metric.class_filtered, &node.node_class);
                }
                _ => {}
            }
        }
        result
    }

    /// Whether a node that runs an allocation of the group still takes
    /// it: every check of [`Self::check`] but readiness, driver health and
    /// `distinct_*` (plan Q28, final review: a briefly unhealthy driver
    /// is not a mismatch). The metric is left alone.
    pub fn admits(&mut self, node: &Node) -> bool {
        self.visit(node) && self.candidate(node).is_ok() && self.takes(node, false).is_ok()
    }

    /// Whether `node` is in the job's pool and datacenters.
    fn candidate(&self, node: &Node) -> Result<(), Filtered> {
        if !in_pool(self.job, node) {
            return Err(Filtered::Pool);
        }
        let datacenters = self.job.datacenters.as_deref().unwrap_or(&[]);
        if !in_datacenters(datacenters, &node.datacenter) {
            return Err(Filtered::Datacenter);
        }
        Ok(())
    }

    fn run(&mut self, node: &Node) -> Result<(), Filtered> {
        if !ready(node) {
            return Err(Filtered::NotReady);
        }
        self.takes(node, true)?;
        let steps = &mut self.matcher.steps;
        let distinct = self.distinct.get_or_insert_with(|| {
            Distinct::new(self.view, self.job, self.group, self.proposed, steps)
        });
        if !steps.charge(distinct.steps(node, &self.region)) {
            return Err(Filtered::DistinctHosts);
        }
        distinct.allows(node, &self.region).map_err(|v| match v {
            DistinctViolation::Hosts => Filtered::DistinctHosts,
            DistinctViolation::Property(key) => Filtered::DistinctProperty(key),
        })
    }

    /// The checks between the datacenter and `distinct_*`. `record` (placing)
    /// adds to the metric and the class eligibility and needs drivers
    /// healthy; otherwise detected is enough.
    fn takes(&mut self, node: &Node, record: bool) -> Result<(), Filtered> {
        if record {
            self.metric.nodes_in_pool += 1;
            bump(&mut self.metric.nodes_available, &node.datacenter);
        }
        let driver = if record {
            missing_driver(self.group, node)
        } else {
            undetected_driver(self.group, node)
        };
        if let Some(driver) = driver {
            if record {
                bump(&mut self.metric.class_filtered, &node.node_class);
            }
            return Err(Filtered::Driver(driver));
        }

        let key = (node.computed_class.clone(), node.datacenter.clone());
        let class = if node.computed_class.is_empty() {
            self.class_check(node)
        } else if let Some(cached) = self.classes.get(&key) {
            cached.clone()
        } else {
            let result = self.class_check(node);
            self.classes.insert(key, result.clone());
            result
        };
        if record && !node.computed_class.is_empty() {
            *self
                .eligibility
                .entry(node.computed_class.clone())
                .or_insert(false) |= class.is_ok();
        }
        if record && class.is_err() {
            bump(&mut self.metric.class_filtered, &node.node_class);
        }
        class?;

        if let Some(volume) = missing_host_volume(self.group, node) {
            return Err(Filtered::HostVolume(volume));
        }
        self.constraints(false, node)
    }

    /// The checks every node of the class answers alike.
    fn class_check(&mut self, node: &Node) -> Result<(), Filtered> {
        self.class_checks += 1;
        self.matcher.steps.charge(CLASS);
        self.constraints(true, node)
    }

    fn constraints(&mut self, class: bool, node: &Node) -> Result<(), Filtered> {
        let list = if class {
            &self.class_constraints
        } else {
            &self.unique_constraints
        };
        match list
            .iter()
            .find(|c| !self.matcher.matches(c, node, &self.region))
        {
            Some(c) => {
                let key = constraint_key(c);
                self.matcher.steps.charge(key.len() / TEXT);
                Err(Filtered::Constraint(key.into()))
            }
            None => Ok(()),
        }
    }

    /// What was filtered so far.
    #[must_use]
    pub fn metric(&self) -> &AllocMetric {
        &self.metric
    }

    /// Per computed class the class checks ran for, in first-seen order:
    /// whether a node of the class passed them (blocked evaluations).
    #[must_use]
    pub fn class_eligibility(&self) -> IndexMap<String, bool> {
        self.eligibility.clone()
    }

    /// How often the class checks actually ran (cache misses).
    #[must_use]
    pub fn class_checks(&self) -> usize {
        self.class_checks
    }
}

/// Whether a job, group or task constraint of `group` names a unique node
/// value, so its result is not the same for every node of a class
/// (`EscapedComputedClass`).
#[must_use]
pub fn escapes(job: &Job, group: &TaskGroup) -> bool {
    all_constraints(job, group).any(|c| is_unique(&c.l_target) || is_unique(&c.r_target))
}

/// The job's, the group's and its tasks' constraints.
fn all_constraints<'a>(job: &'a Job, group: &'a TaskGroup) -> impl Iterator<Item = &'a Constraint> {
    job.constraints
        .iter()
        .flatten()
        .chain(group.constraints.iter().flatten())
        .chain(
            group
                .tasks
                .iter()
                .flatten()
                .flat_map(|t| t.constraints.iter().flatten()),
        )
}

fn bump(map: &mut Option<IndexMap<String, i64>>, key: &str) {
    let map = map.get_or_insert_with(Default::default);
    match map.get_mut(key) {
        Some(n) => *n += 1,
        None => {
            map.insert(key.to_owned(), 1);
        }
    }
}
