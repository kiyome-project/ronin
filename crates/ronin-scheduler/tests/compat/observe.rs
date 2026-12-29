//! What a scheduler did in one step, in the terms SCH-004 compares
//! (scheduler plan Q43): per group the placed, stopped, preempted and
//! queued allocations, the failed groups' filter and exhaustion metrics,
//! and the names of the nodes placed on.

use std::collections::{BTreeMap, HashMap};

use indexmap::IndexMap;
use ronin_scheduler::constraint::Matcher;
use ronin_scheduler::generic::{EvalInput, process};
use ronin_scheduler::select::{SchedulerParams, nomad_defaults};
use ronin_scheduler::testing::Seeded;
use ronin_structs::{AllocMetric, Evaluation};

use super::recording::{Before, Run, Step};

/// Desired statuses that stop an allocation.
const STOPPING: [&str; 2] = ["stop", "evict"];

/// Counts of one group.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GroupCounts {
    pub placed: u64,
    pub stopped: u64,
    pub preempted: u64,
    pub queued: i64,
}

/// The compared fields of a failed group's metric (Q43): no scores, no
/// allocation time, no exhausted resources.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Metrics {
    pub nodes_evaluated: i64,
    pub nodes_filtered: i64,
    pub nodes_in_pool: i64,
    pub nodes_available: BTreeMap<String, i64>,
    pub class_filtered: BTreeMap<String, i64>,
    pub constraint_filtered: BTreeMap<String, i64>,
    pub nodes_exhausted: i64,
    pub class_exhausted: BTreeMap<String, i64>,
    pub dimension_exhausted: BTreeMap<String, i64>,
    pub quota_exhausted: Vec<String>,
    pub coalesced_failures: i64,
}

fn sorted(m: Option<&IndexMap<String, i64>>) -> BTreeMap<String, i64> {
    m.into_iter()
        .flatten()
        .map(|(k, v)| (k.clone(), *v))
        .collect()
}

impl Metrics {
    pub fn of(m: &AllocMetric) -> Self {
        Self {
            nodes_evaluated: m.nodes_evaluated,
            nodes_filtered: m.nodes_filtered,
            nodes_in_pool: m.nodes_in_pool,
            nodes_available: sorted(m.nodes_available.as_ref()),
            class_filtered: sorted(m.class_filtered.as_ref()),
            constraint_filtered: sorted(m.constraint_filtered.as_ref()),
            nodes_exhausted: m.nodes_exhausted,
            class_exhausted: sorted(m.class_exhausted.as_ref()),
            dimension_exhausted: sorted(m.dimension_exhausted.as_ref()),
            quota_exhausted: m.quota_exhausted.clone().unwrap_or_default(),
            coalesced_failures: m.coalesced_failures,
        }
    }
}

/// What one scheduler run did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Observed {
    pub groups: BTreeMap<String, GroupCounts>,
    pub failed: BTreeMap<String, Metrics>,
    /// Names of the nodes placed on, sorted.
    pub nodes: Vec<String>,
}

/// Node ID → name, from the pre-state (an unknown ID stays as it is).
fn names(before: &Before) -> HashMap<&str, &str> {
    before
        .nodes
        .iter()
        .map(|n| (n.id.as_str(), n.name.as_str()))
        .collect()
}

fn name_of(names: &HashMap<&str, &str>, id: &str) -> String {
    names.get(id).copied().unwrap_or(id).to_owned()
}

/// Queued and failed groups from an evaluation's outcome.
fn outcome(
    obs: &mut Observed,
    queued: Option<&IndexMap<String, i64>>,
    failed: impl Iterator<Item = (String, Metrics)>,
) {
    for (g, n) in queued.into_iter().flatten() {
        obs.groups.entry(g.clone()).or_default().queued = *n;
    }
    obs.failed.extend(failed);
}

/// What the reference did for `step` in `run`. Only the step's job is
/// observed, and only the placements of the step's evaluation (later
/// evaluations may have run before the recorder read the allocations).
pub fn observe_reference(step: &Step, run: &Run) -> Observed {
    let before = &step.before;
    let job = &step.job;
    let names = names(before);
    let earlier: HashMap<&str, &str> = before
        .allocations
        .iter()
        .map(|a| (a.id.as_str(), a.desired_status.as_str()))
        .collect();
    let eval_id = run.evaluation.id.as_str();
    let mut obs = Observed::default();
    for a in run
        .allocations
        .iter()
        .filter(|a| (&a.namespace, &a.job_id) == (&job.namespace, &job.id))
    {
        let counts = obs.groups.entry(a.task_group.clone()).or_default();
        match earlier.get(a.id.as_str()) {
            None if a.desired_status == "run" && (eval_id.is_empty() || a.eval_id == eval_id) => {
                counts.placed += 1;
                counts.preempted += a
                    .preempted_allocations
                    .as_ref()
                    .map_or(0, |p| p.len() as u64);
                obs.nodes.push(name_of(&names, &a.node_id));
            }
            Some(was)
                if !STOPPING.contains(was) && STOPPING.contains(&a.desired_status.as_str()) =>
            {
                counts.stopped += 1;
            }
            _ => {}
        }
    }
    let e = &run.evaluation;
    outcome(
        &mut obs,
        e.queued_allocations.as_ref(),
        e.failed_tg_allocs
            .iter()
            .flatten()
            .filter_map(|(g, m)| Some((g.clone(), Metrics::of(m.as_ref()?)))),
    );
    obs.groups.retain(|_, c| *c != GroupCounts::default());
    obs.nodes.sort();
    obs
}

/// The scheduler parameters of the recorded cluster: its configuration
/// (the documented defaults when not recorded) with the job's node pool's overrides.
fn params(step: &Step) -> SchedulerParams {
    let pool_name = if step.job.node_pool.is_empty() {
        "default"
    } else {
        step.job.node_pool.as_str()
    };
    let pool = step.before.node_pools.iter().find(|p| p.name == pool_name);
    let documented = nomad_defaults();
    SchedulerParams::of(
        step.before
            .scheduler_configuration
            .as_ref()
            .unwrap_or(&documented),
        pool,
    )
}

/// What ronin's scheduler does with `step`, seeded with `seed`.
pub fn observe_ronin(step: &Step, seed: u64) -> Result<Observed, String> {
    let job = &step.job;
    let view = step.before.view(job);
    let created = step.runs.first().map_or(0, |r| r.evaluation.create_time);
    let eval = Evaluation {
        id: "compat".into(),
        namespace: job.namespace.clone(),
        job_id: job.id.clone(),
        r#type: step.eval_type.clone(),
        priority: job.priority,
        status: "pending".into(),
        create_time: created,
        ..Default::default()
    };
    let deployment = step
        .before
        .deployments
        .iter()
        .filter(|d| (&d.namespace, &d.job_id) == (&job.namespace, &job.id))
        .max_by_key(|d| d.create_index);
    let input = EvalInput {
        eval: &eval,
        job: Some(job),
        deployment,
        params: params(step),
        now: created,
    };
    let (plan, out) = process(&view, &input, &Seeded::new(seed), &mut Matcher::default())
        .map_err(|e| format!("{e:?}"))?;
    let names = names(&step.before);
    let groups: HashMap<&str, &str> = step
        .before
        .allocations
        .iter()
        .map(|a| (a.id.as_str(), a.task_group.as_str()))
        .collect();
    let mut obs = Observed::default();
    for p in &plan.place {
        let counts = obs.groups.entry(p.place.group.clone()).or_default();
        counts.placed += 1;
        counts.preempted += p.placement.preempted.len() as u64;
        obs.nodes.push(name_of(&names, &p.placement.node_id));
    }
    for s in &plan.stop {
        let g = groups.get(s.alloc_id.as_str()).copied().unwrap_or_default();
        obs.groups.entry(g.to_owned()).or_default().stopped += 1;
    }
    outcome(
        &mut obs,
        Some(&out.queued),
        out.failed_tg_allocs
            .iter()
            .map(|(g, m)| (g.clone(), Metrics::of(m))),
    );
    obs.groups.retain(|_, c| *c != GroupCounts::default());
    obs.nodes.sort();
    Ok(obs)
}
