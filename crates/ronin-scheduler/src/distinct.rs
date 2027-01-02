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

use ronin_structs::{Allocation, Constraint, Job, Node, TaskGroup};

use crate::alloc::is_live;
use crate::capacity::Usage;
use crate::constraint::constraint_key;
use crate::interp::resolve;
use crate::steps::{Steps, TEXT};
use crate::view::ClusterView;

const DISTINCT_HOSTS: &str = "distinct_hosts";
const DISTINCT_PROPERTY: &str = "distinct_property";

/// The steps to read an allocation of the job, and those to count it for a
/// constraint or a spread.
const READ: usize = 3;
const COUNT: usize = 8;
/// It takes a step more for each so many of them, up to [`FAR`]: the fewer of
/// their nodes are in the processor's caches.
const NEAR: usize = 8000;
const FAR: usize = 9;

/// A placement already in the plan for this job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Proposed<'a> {
    /// The node.
    pub node_id: &'a str,
    /// The task group placed.
    pub task_group: &'a str,
}

/// An allocation of the job: its node and its group.
pub(crate) type Counted<'a> = (&'a str, &'a str);

/// The live allocations of `job` and the placements `proposed`, as far as
/// `steps` allow.
pub(crate) fn counted<'a, V: ClusterView>(
    view: &'a V,
    job: &Job,
    proposed: &[Proposed<'a>],
    steps: &mut Steps,
) -> Vec<Counted<'a>> {
    // Those that the view leaves out are read, too.
    if !steps.charge(view.hidden().saturating_mul(READ)) {
        return Vec::new();
    }
    view.allocs_by_job(&job.namespace, &job.id)
        .take_while(|_| steps.charge(READ))
        .filter(|a| is_live(a))
        .map(|a| (a.node_id.as_str(), a.task_group.as_str()))
        .chain(proposed.iter().map(|p| (p.node_id, p.task_group)))
        .collect()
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

/// What of its job may break a distinct constraint beside `kept`, an allocation of
/// `job` that stays: on which node (`None`: any, as the property of the nodes is not
/// looked at) and of which group (`None`: any).
///
/// The apply of log entries uses this: another answer needs a new field of the entry.
#[must_use]
pub fn held_by<'a>(job: &'a Job, kept: &'a Allocation) -> Vec<(Option<&'a str>, Option<&'a str>)> {
    let mut groups = job.task_groups.iter().flatten();
    let group = groups.find(|g| g.name == kept.task_group);
    let group = group.and_then(|g| g.constraints.as_ref());
    let scoped = [
        (None, job.constraints.as_ref()),
        (Some(&*kept.task_group), group),
    ];
    let held = scoped.into_iter().flat_map(|(scope, constraints)| {
        let constraints = constraints.into_iter().flatten();
        constraints.filter(|c| is_distinct(c)).map(move |c| {
            let hosts = c.operand == DISTINCT_HOSTS;
            (hosts.then_some(&*kept.node_id), scope)
        })
    });
    held.collect()
}

/// Whether `c` is a distinct constraint that is not turned off.
fn is_distinct(c: &Constraint) -> bool {
    match c.operand.as_str() {
        DISTINCT_HOSTS => c.r_target != "false",
        operand => operand == DISTINCT_PROPERTY,
    }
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
                .filter(|(_, c)| is_distinct(c))
        };
        if constraints().next().is_none() {
            return Self {
                taken: None,
                properties: Vec::new(),
            };
        }
        let live = counted(view, job, proposed, steps);
        let scope = |job_level: bool| (!job_level).then_some(group.name.as_str());
        let taken = constraints()
            .filter(|(_, c)| c.operand == DISTINCT_HOSTS)
            .map(|(job_level, _)| job_level)
            .max()
            .map(|job_level| {
                in_scope(&live, scope(job_level), steps)
                    .map(str::to_owned)
                    .collect()
            });
        let properties = constraints()
            .filter(|(_, c)| c.operand == DISTINCT_PROPERTY)
            .map(|(job_level, c)| property(view, c, &live, scope(job_level), steps))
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

/// The nodes of the allocations among `live` that are in the group `scope`, if
/// that is given; none when the `steps` do not allow to count them.
fn in_scope<'a, 's>(
    live: &'s [Counted<'a>],
    scope: Option<&'s str>,
    steps: &mut Steps,
) -> impl Iterator<Item = &'a str> + use<'a, 's> {
    let each = COUNT + (live.len() / NEAR).min(FAR) + scope.map_or(0, str::len) / TEXT;
    let live = if steps.charge(live.len().saturating_mul(each)) {
        live
    } else {
        &[]
    };
    live.iter()
        .filter(move |(_, group)| scope.is_none_or(|g| g == *group))
        .map(|(node, _)| *node)
}

/// The values of `attribute` → how many of the allocations `live` in `scope`
/// ([`in_scope`]) are on a node with it, as far as `steps` allow: a node may be
/// there often, and its value may be long.
pub(crate) fn count_values<V: ClusterView>(
    view: &V,
    attribute: &str,
    live: &[Counted<'_>],
    scope: Option<&str>,
    steps: &mut Steps,
) -> HashMap<String, usize> {
    let mut counts = HashMap::new();
    for node in in_scope(live, scope, steps).filter_map(|id| view.node(id)) {
        if let Some(v) = resolve(attribute, node, view.region()) {
            if !steps.charge((attribute.len() + v.len()) / TEXT) {
                break;
            }
            // Most are there already, and need no copy.
            match counts.get_mut(v.as_ref()) {
                Some(n) => *n += 1,
                None => {
                    counts.insert(v.into_owned(), 1);
                }
            }
        }
    }
    counts
}

fn property<V: ClusterView>(
    view: &V,
    c: &Constraint,
    live: &[Counted<'_>],
    scope: Option<&str>,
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
        counts: count_values(view, &c.l_target, live, scope, steps),
    }
}
