//! `distinct_hosts` and `distinct_property` (public `constraint` block
//! docs).
//!
//! - `distinct_hosts` keeps allocations off nodes that already run one:
//!   at job level any of the job's, at group level the group's. A value of
//!   `false` turns it off (`distinct_hosts = false`).
//! - `distinct_property` allows at most `value` (default 1) allocations
//!   per value of the property `attribute`, counted over the job at job
//!   level and over the group at group level. A value that is not an
//!   integer of at least 1 allows nothing; a node without the property is
//!   refused.
//!
//! Counted are the job's allocations desired to run and not stopped on
//! their client, plus the placements already in the plan.

use std::collections::{HashMap, HashSet};

use ronin_structs::{Constraint, Job, Node, TaskGroup};

use crate::alloc::is_live;
use crate::capacity::Usage;
use crate::constraint::constraint_key;
use crate::interp::resolve;
use crate::steps::{Steps, TEXT};
use crate::view::ClusterView;

const DISTINCT_HOSTS: &str = "distinct_hosts";
const DISTINCT_PROPERTY: &str = "distinct_property";

/// A placement already in the plan for this job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Proposed<'a> {
    /// The node.
    pub node_id: &'a str,
    /// The task group placed.
    pub task_group: &'a str,
}

/// How many constraints and spreads of `group` count the job's allocations.
pub(crate) fn counting(job: &Job, group: &TaskGroup) -> usize {
    let spreads = [&job.spreads, &group.spreads];
    let distinct = [&job.constraints, &group.constraints]
        .into_iter()
        .flatten()
        .flatten()
        .filter(|c| matches!(c.operand.as_str(), DISTINCT_HOSTS | DISTINCT_PROPERTY));
    distinct.count() + spreads.into_iter().flatten().flatten().count()
}

/// What the plan holds so far, for the placements after it.
#[derive(Debug, Default)]
pub struct Planned<'a> {
    /// The job's placements, in order.
    pub proposed: Vec<Proposed<'a>>,
    /// Node → what the plan placed there.
    pub usage: HashMap<&'a str, Usage>,
    /// The placements by node and group.
    counts: HashMap<Proposed<'a>, usize>,
}

impl<'a> Planned<'a> {
    /// Adds a placement that holds `usage`.
    pub fn add(&mut self, placed: Proposed<'a>, usage: &Usage) {
        self.proposed.push(placed);
        self.usage.entry(placed.node_id).or_default().add(usage);
        *self.counts.entry(placed).or_insert(0) += 1;
    }

    /// The placements of the group on the node that `at` names.
    #[must_use]
    pub fn count(&self, at: Proposed<'_>) -> usize {
        self.counts.get(&at).copied().unwrap_or(0)
    }
}

/// Why a node breaks a distinct constraint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DistinctViolation {
    /// It already runs an allocation that `distinct_hosts` counts.
    Hosts,
    /// Its property value is used up; the constraint's key.
    Property(String),
}

#[derive(Debug)]
struct Property {
    key: String,
    attribute: String,
    limit: Option<usize>,
    /// Property value → allocations.
    counts: HashMap<String, usize>,
}

/// The distinct constraints of a job's group, with what they count. See
/// the module docs.
#[derive(Debug)]
pub struct Distinct {
    /// Nodes `distinct_hosts` refuses, if it applies.
    taken: Option<HashSet<String>>,
    properties: Vec<Property>,
}

impl Distinct {
    /// Collects what the distinct constraints of `job` and `group` count, as
    /// far as `steps` allow.
    pub fn new<V: ClusterView>(
        view: &V,
        job: &Job,
        group: &TaskGroup,
        proposed: &[Proposed<'_>],
        steps: &mut Steps,
    ) -> Self {
        let scoped = [(true, &job.constraints), (false, &group.constraints)];
        let constraints = || {
            scoped
                .iter()
                .flat_map(|(job_level, cs)| cs.iter().flatten().map(move |c| (*job_level, c)))
                .filter(|(_, c)| matches!(c.operand.as_str(), DISTINCT_HOSTS | DISTINCT_PROPERTY))
        };
        if constraints().next().is_none() {
            return Self {
                taken: None,
                properties: Vec::new(),
            };
        }
        let live: Vec<(&str, &str)> = view
            .allocs_by_job(&job.namespace, &job.id)
            .filter(|a| is_live(a))
            .map(|a| (a.node_id.as_str(), a.task_group.as_str()))
            .chain(proposed.iter().map(|p| (p.node_id, p.task_group)))
            .collect();
        // (node, group) pairs counted by a constraint at `job_level`.
        let counted = |job_level: bool| {
            live.iter()
                .filter(move |(_, g)| job_level || *g == group.name)
                .map(|(n, _)| *n)
        };
        let taken = constraints()
            .filter(|(_, c)| c.operand == DISTINCT_HOSTS && c.r_target != "false")
            .map(|(job_level, _)| job_level)
            .max()
            .map(|job_level| counted(job_level).map(str::to_owned).collect());
        let properties = constraints()
            .filter(|(_, c)| c.operand == DISTINCT_PROPERTY)
            .map(|(job_level, c)| property(view, c, counted(job_level), steps))
            .collect();
        Self { taken, properties }
    }

    /// What [`Self::allows`] takes for `node`.
    pub(crate) fn steps(&self, node: &Node, region: &str) -> usize {
        self.properties
            .iter()
            .map(|p| {
                let value = resolve(&p.attribute, node, region).map_or(0, |v| v.len());
                2 + (p.key.len() + value) / TEXT
            })
            .sum()
    }

    /// Whether `node` (in `region`) may take one more allocation.
    ///
    /// # Errors
    /// The first distinct constraint it breaks.
    pub fn allows(&self, node: &Node, region: &str) -> Result<(), DistinctViolation> {
        if self.taken.as_ref().is_some_and(|t| t.contains(&node.id)) {
            return Err(DistinctViolation::Hosts);
        }
        for p in &self.properties {
            let ok = p.limit.is_some_and(|limit| {
                resolve(&p.attribute, node, region)
                    .is_some_and(|v| p.counts.get(v.as_ref()).copied().unwrap_or(0) < limit)
            });
            if !ok {
                return Err(DistinctViolation::Property(p.key.clone()));
            }
        }
        Ok(())
    }
}

/// The values of `attribute` → how many of `nodes` have them, as far as
/// `steps` allow: a node may be there often, and its value may be long.
pub(crate) fn count_values<'a, V: ClusterView>(
    view: &V,
    attribute: &str,
    nodes: impl Iterator<Item = &'a str>,
    steps: &mut Steps,
) -> HashMap<String, usize> {
    let mut counts = HashMap::new();
    for node in nodes.filter_map(|id| view.node(id)) {
        if let Some(v) = resolve(attribute, node, view.region()) {
            if !steps.charge((attribute.len() + v.len()) / TEXT) {
                break;
            }
            *counts.entry(v.into_owned()).or_insert(0) += 1;
        }
    }
    counts
}

fn property<'a, V: ClusterView>(
    view: &V,
    c: &Constraint,
    nodes: impl Iterator<Item = &'a str>,
    steps: &mut Steps,
) -> Property {
    let limit = if c.r_target.is_empty() {
        Some(1)
    } else {
        c.r_target.parse::<usize>().ok().filter(|n| *n >= 1)
    };
    Property {
        key: constraint_key(c),
        attribute: c.l_target.clone(),
        limit,
        counts: count_values(view, &c.l_target, nodes, steps),
    }
}
