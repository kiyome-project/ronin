//! Placement scores (public scheduling, affinity and spread docs).
//!
//! The docs name the scores shown in placement metrics (`binpack`,
//! `job-anti-affinity`, `node-reschedule-penalty`, `node-affinity`) and
//! show a final score, but give no formulas (plan Q1). The formulas here
//! are ronin's own, each in `[-1, 1]`:
//!
//! - `binpack`: the mean of CPU and memory use after placing; with the
//!   `spread` algorithm, one minus that;
//! - `job-anti-affinity`: minus the share of the group's count already on
//!   the node;
//! - `node-reschedule-penalty`: −1 on a node the rescheduled allocation
//!   ran on before;
//! - `node-affinity`: the weights of matching affinities over all their
//!   absolute weights (ordering compares lexically, as the affinity docs
//!   say);
//! - `allocation-spread` (name not documented, plan Q11): per spread, how
//!   far the node's value is below its desired share, `(desired −
//!   current) / desired` clipped to `[-1, 1]`, weighted. The desired
//!   share comes from the target percent, from the percent left over
//!   spread evenly over the other values seen, or, without targets, from
//!   an even share over the values seen; a node without the attribute
//!   scores −1.
//!
//! The final score is the mean of the scores that are not zero, which
//! agrees with the docs' example (0.225, −0.6, 0 and 1 give 0.208).

use std::collections::{HashMap, HashSet};

use indexmap::IndexMap;
use ronin_structs::{Affinity, Node, Spread};

use crate::constraint::Matcher;
use crate::fit::Fit;
use crate::interp::resolve;
use crate::steps::TEXT;

/// Score name: bin packing (or spreading).
pub const SCORE_BINPACK: &str = "binpack";
/// Score name: the group's allocations already on the node.
pub const SCORE_JOB_ANTI_AFFINITY: &str = "job-anti-affinity";
/// Score name: the node a rescheduled allocation ran on.
pub const SCORE_RESCHEDULE_PENALTY: &str = "node-reschedule-penalty";
/// Score name: affinities.
pub const SCORE_NODE_AFFINITY: &str = "node-affinity";
/// Score name: spread blocks (plan Q11).
pub const SCORE_SPREAD: &str = "allocation-spread";

/// The scheduler algorithm (`SchedulerAlgorithm`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Algorithm {
    /// Fill nodes (`binpack`, the default).
    #[default]
    Binpack,
    /// Spread allocations over nodes (`spread`).
    Spread,
}

/// What scoring a node needs.
#[derive(Debug)]
pub struct ScoreInput<'a> {
    /// The node.
    pub node: &'a Node,
    /// How the group fits on it.
    pub fit: &'a Fit,
    /// The scheduler algorithm.
    pub algorithm: Algorithm,
    /// The group's live and proposed allocations on the node.
    pub same_group_on_node: usize,
    /// The group's count.
    pub group_count: i64,
    /// Nodes the rescheduled allocation ran on.
    pub previous_nodes: &'a [String],
    /// Job, group and task affinities.
    pub affinities: &'a [&'a Affinity],
    /// Job and group spreads.
    pub spreads: &'a [&'a Spread],
    /// Per spread: attribute value → the live and proposed allocations it
    /// counts (the group's for a group spread, the job's for a job spread).
    pub spread_counts: &'a [HashMap<String, usize>],
    /// Per spread: the count it spreads (the group's count, or the sum of
    /// the job's group counts).
    pub spread_totals: &'a [i64],
    /// The region.
    pub region: &'a str,
}

/// A node's scores, by name.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Scores(pub IndexMap<&'static str, f64>);

impl Scores {
    /// The mean of the scores that are not zero; zero when all are.
    #[must_use]
    pub fn final_score(&self) -> f64 {
        let set: Vec<f64> = self.0.values().copied().filter(|s| *s != 0.0).collect();
        if set.is_empty() {
            0.0
        } else {
            set.iter().sum::<f64>() / count(set.len())
        }
    }
}

/// Scores the node.
pub fn score(input: &ScoreInput<'_>, matcher: &mut Matcher) -> Scores {
    let used = f64::midpoint(input.fit.cpu_after, input.fit.memory_after);
    let binpack = match input.algorithm {
        Algorithm::Binpack => used,
        Algorithm::Spread => 1.0 - used,
    };
    let anti = if input.group_count > 0 {
        -(count(input.same_group_on_node) / count_i64(input.group_count))
    } else {
        0.0
    };
    let penalty = if input.previous_nodes.contains(&input.node.id) {
        -1.0
    } else {
        0.0
    };
    Scores(IndexMap::from([
        (SCORE_BINPACK, binpack.clamp(-1.0, 1.0)),
        (SCORE_JOB_ANTI_AFFINITY, anti.clamp(-1.0, 1.0)),
        (SCORE_RESCHEDULE_PENALTY, penalty),
        (SCORE_NODE_AFFINITY, affinity(input, matcher)),
        (SCORE_SPREAD, spread(input, matcher)),
    ]))
}

fn affinity(input: &ScoreInput<'_>, matcher: &mut Matcher) -> f64 {
    let total: f64 = input
        .affinities
        .iter()
        .map(|a| f64::from(a.weight).abs())
        .sum();
    if total == 0.0 {
        return 0.0;
    }
    let won: f64 = input
        .affinities
        .iter()
        .filter(|a| {
            let left = resolve(&a.l_target, input.node, input.region);
            let right = resolve(&a.r_target, input.node, input.region);
            let texts = [
                Some(&*a.l_target),
                Some(&*a.r_target),
                left.as_deref(),
                right.as_deref(),
            ];
            let bytes = texts.iter().flatten().map(|t| t.len()).sum::<usize>();
            if !matcher.steps.charge(1 + bytes / TEXT) {
                return false;
            }
            match (a.operand.as_str(), &left, &right) {
                (op @ (">" | ">=" | "<" | "<="), Some(l), Some(r)) => {
                    let o = l.as_ref().cmp(r.as_ref());
                    match op {
                        ">" => o.is_gt(),
                        ">=" => o.is_ge(),
                        "<" => o.is_lt(),
                        _ => o.is_le(),
                    }
                }
                (op, _, _) => matcher.compare(op, left.as_deref(), right.as_deref()),
            }
        })
        .map(|a| f64::from(a.weight))
        .sum();
    won / total
}

fn spread(input: &ScoreInput<'_>, matcher: &mut Matcher) -> f64 {
    let total: f64 = input.spreads.iter().map(|s| f64::from(s.weight)).sum();
    if total <= 0.0 {
        return 0.0;
    }
    let empty = HashMap::new();
    let weighted: f64 = input
        .spreads
        .iter()
        .enumerate()
        .map(|(i, s)| {
            let counts = input.spread_counts.get(i).unwrap_or(&empty);
            let total = input.spread_totals.get(i).copied().unwrap_or(0);
            f64::from(s.weight) * one_spread(input, s, counts, total, matcher)
        })
        .sum();
    (weighted / total).clamp(-1.0, 1.0)
}

fn one_spread(
    input: &ScoreInput<'_>,
    s: &Spread,
    counts: &HashMap<String, usize>,
    total: i64,
    matcher: &mut Matcher,
) -> f64 {
    let Some(value) = resolve(&s.attribute, input.node, input.region) else {
        return -1.0;
    };
    let value = value.as_ref();
    let targets = s.spread_target.as_deref().unwrap_or_default();
    let texts = targets.iter().map(|t| 1 + t.value.len() / TEXT);
    let texts = texts.sum::<usize>() + (s.attribute.len() + value.len()) / TEXT;
    if !matcher.steps.charge(3 + texts) {
        return 0.0;
    }
    let group = count_i64(total.max(0));
    // The values counted, and the node's.
    let seen = |v: &str| v == value || counts.contains_key(v);
    let all = counts.len() + usize::from(!counts.contains_key(value));
    let desired = match s.spread_target.as_deref().filter(|t| !t.is_empty()) {
        None => group / count(all),
        Some(targets) => {
            if let Some(t) = targets.iter().find(|t| t.value == value) {
                group * f64::from(t.percent) / 100.0
            } else {
                let listed: f64 = targets.iter().map(|t| f64::from(t.percent)).sum();
                let listed_seen: HashSet<&str> = targets
                    .iter()
                    .map(|t| t.value.as_str())
                    .filter(|v| seen(v))
                    .collect();
                let others = all - listed_seen.len();
                group * ((100.0 - listed).max(0.0) / 100.0) / count(others)
            }
        }
    };
    if desired <= 0.0 {
        return -1.0;
    }
    let current = count(counts.get(value).copied().unwrap_or(0));
    ((desired - current) / desired).clamp(-1.0, 1.0)
}

#[allow(clippy::cast_precision_loss)] // counts are far below 2^52
fn count(n: usize) -> f64 {
    n as f64
}

#[allow(clippy::cast_precision_loss)] // counts are far below 2^52
fn count_i64(n: i64) -> f64 {
    n as f64
}
