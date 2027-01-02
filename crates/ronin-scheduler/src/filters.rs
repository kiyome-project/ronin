//! Node filters of the feasibility phase (public scheduling docs: nodes
//! are filtered "in datacenters and node pools not used by the job,
//! unhealthy nodes, those missing necessary drivers"; job docs for
//! `datacenters` and `node_pool`; volume docs for host volumes).

use ronin_structs::{DriverInfo, Job, Node, TaskGroup};

use crate::steps::{Steps, TEXT};

const NODE_READY: &str = "ready";
const NODE_ELIGIBLE: &str = "eligible";
const DEFAULT_POOL: &str = "default";
const ALL_POOL: &str = "all";
const VOLUME_HOST: &str = "host";
/// Bytes of a datacenter pattern that are matched in one step.
const PATTERN: usize = 16;

/// Whether the node takes new work: ready, eligible and not draining.
///
/// The apply of log entries uses this: another answer needs a new field of the entry.
#[must_use]
pub fn ready(node: &Node) -> bool {
    node.status == NODE_READY
        && node.scheduling_eligibility == NODE_ELIGIBLE
        && node.drain_strategy.is_none()
}

/// The job's node pool: `default` when unset.
#[must_use]
pub fn job_pool(job: &Job) -> &str {
    if job.node_pool.is_empty() {
        DEFAULT_POOL
    } else {
        job.node_pool.as_str()
    }
}

/// Whether the node is in the job's node pool ([`job_pool`]). The
/// built-in pool `all` takes every node (recorded: `fixtures/sched`,
/// `pools-and-datacenters` step `all-dc2` and `system-mixed`).
///
/// Log entries of the kinds 40 to 42 use this at the apply: another answer needs
/// a new kind of entry.
#[must_use]
pub fn in_pool(job: &Job, node: &Node) -> bool {
    let pool = job_pool(job);
    pool == ALL_POOL || node.node_pool == pool
}

/// Whether `datacenter` matches one of the job's `patterns`, where `*`
/// matches any run of characters. No patterns means `["*"]`. Each pattern
/// counts as it is tried; none matches once `steps` are spent.
///
/// Log entries of the kinds 40 to 42 use this at the apply, without a limit of
/// steps: another answer needs a new kind of entry, other weights do not.
#[must_use]
pub fn in_datacenters(patterns: &[String], datacenter: &str, steps: &mut Steps) -> bool {
    patterns.is_empty()
        || patterns.iter().any(|p| {
            steps.charge(1 + p.len() / PATTERN + datacenter.len() / TEXT) && glob(p, datacenter)
        })
}

/// `*`-only glob match. Log entries use it too ([`in_datacenters`]).
fn glob(pattern: &str, text: &str) -> bool {
    let Some((first, others)) = pattern.split_once('*') else {
        return pattern == text;
    };
    let Some(mut rest) = text.strip_prefix(first) else {
        return false;
    };
    let (middle, last) = others.rsplit_once('*').unwrap_or(("", others));
    for part in middle.split('*') {
        match rest.find(part) {
            Some(at) => rest = rest.get(at + part.len()..).unwrap_or_default(),
            None => return false,
        }
    }
    rest.ends_with(last)
}

/// The first driver a task of the group needs that the node does not
/// have detected and healthy; any of them once `steps` are spent.
#[must_use]
pub fn missing_driver(group: &TaskGroup, node: &Node, steps: &mut Steps) -> Option<String> {
    first_driver(group, node, steps, |d| d.detected && d.healthy)
}

/// The first driver a task of the group needs that the node does not
/// have detected (healthy or not: for allocations already running there).
#[must_use]
pub fn undetected_driver(group: &TaskGroup, node: &Node, steps: &mut Steps) -> Option<String> {
    first_driver(group, node, steps, |d| d.detected)
}

fn first_driver(
    group: &TaskGroup,
    node: &Node,
    steps: &mut Steps,
    usable: impl Fn(&DriverInfo) -> bool,
) -> Option<String> {
    group.tasks.iter().flatten().find_map(|task| {
        let ok = steps.charge(1 + task.driver.len() / TEXT)
            && node
                .drivers
                .as_ref()
                .and_then(|d| d.get(&task.driver))
                .and_then(Option::as_ref)
                .is_some_and(&usable);
        (!ok).then(|| task.driver.clone())
    })
}

/// The first host volume the group requests that the node lacks, or that
/// it needs writable while the node has it read-only; any of them once
/// `steps` are spent.
#[must_use]
pub fn missing_host_volume(group: &TaskGroup, node: &Node, steps: &mut Steps) -> Option<String> {
    group
        .volumes
        .iter()
        .flatten()
        .filter_map(|(_, v)| v.as_ref())
        .filter(|v| v.r#type == VOLUME_HOST)
        .find_map(|v| {
            let ok = steps.charge(1 + v.source.len() / TEXT)
                && node
                    .host_volumes
                    .as_ref()
                    .and_then(|h| h.get(&v.source))
                    .is_some_and(|c| v.read_only || !c.as_ref().is_some_and(|c| c.read_only));
            (!ok).then(|| v.source.clone())
        })
}
