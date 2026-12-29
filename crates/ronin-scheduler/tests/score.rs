//! Placement scores (public scheduling, affinity and spread docs; the
//! formulas are provisional, plan Q1).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::float_cmp
)] // test-only

use std::collections::HashMap;

use indexmap::IndexMap;
use ronin_scheduler::constraint::Matcher;
use ronin_scheduler::fit::Fit;
use ronin_scheduler::score::{Algorithm, ScoreInput, Scores, score};
use ronin_structs::{Affinity, Node, Spread, SpreadTarget};

fn node() -> Node {
    Node {
        id: "n1".into(),
        datacenter: "dc1".into(),
        attributes: Some(IndexMap::from([("rack".to_string(), "r1".to_string())])),
        ..Default::default()
    }
}

fn fit(cpu: f64, memory: f64) -> Fit {
    Fit {
        cpu_mhz: 0,
        cores: vec![],
        memory_max_mb: 0,
        cpu_after: cpu,
        memory_after: memory,
    }
}

struct Case {
    algorithm: Algorithm,
    same_group_on_node: usize,
    group_count: i64,
    previous_nodes: Vec<String>,
    affinities: Vec<Affinity>,
    spreads: Vec<Spread>,
    spread_counts: Vec<HashMap<String, usize>>,
}

impl Default for Case {
    fn default() -> Self {
        Self {
            algorithm: Algorithm::Binpack,
            same_group_on_node: 0,
            group_count: 4,
            previous_nodes: vec![],
            affinities: vec![],
            spreads: vec![],
            spread_counts: vec![],
        }
    }
}

fn run(case: &Case) -> Scores {
    let n = node();
    let f = fit(0.4, 0.6);
    let affinities: Vec<&Affinity> = case.affinities.iter().collect();
    let spreads: Vec<&Spread> = case.spreads.iter().collect();
    score(
        &ScoreInput {
            node: &n,
            fit: &f,
            algorithm: case.algorithm,
            same_group_on_node: case.same_group_on_node,
            group_count: case.group_count,
            previous_nodes: &case.previous_nodes,
            affinities: &affinities,
            spreads: &spreads,
            spread_counts: &case.spread_counts,
            spread_totals: &vec![case.group_count; case.spreads.len()],
            region: "global",
        },
        &mut Matcher::default(),
    )
}

fn get(s: &Scores, name: &str) -> f64 {
    s.0[name]
}

// req: SCH-003 (ranking: bin-pack and spread)
#[test]
fn binpack_is_the_utilisation_and_spread_its_inverse() {
    let s = run(&Case::default());
    assert!((get(&s, "binpack") - 0.5).abs() < 1e-9);
    let s = run(&Case {
        algorithm: Algorithm::Spread,
        ..Case::default()
    });
    assert!((get(&s, "binpack") - 0.5).abs() < 1e-9);
    let n = node();
    let f = fit(0.9, 0.7);
    let input = |algorithm| ScoreInput {
        node: &n,
        fit: &f,
        algorithm,
        same_group_on_node: 0,
        group_count: 1,
        previous_nodes: &[],
        affinities: &[],
        spreads: &[],
        spread_counts: &[],
        spread_totals: &[],
        region: "global",
    };
    let pack = score(&input(Algorithm::Binpack), &mut Matcher::default());
    let spread = score(&input(Algorithm::Spread), &mut Matcher::default());
    assert!((get(&pack, "binpack") - 0.8).abs() < 1e-9);
    assert!((get(&spread, "binpack") - 0.2).abs() < 1e-9);
}

// req: SCH-003 (ranking: job anti-affinity)
#[test]
fn job_anti_affinity_counts_the_group_on_the_node() {
    let s = run(&Case {
        same_group_on_node: 3,
        group_count: 4,
        ..Case::default()
    });
    assert_eq!(get(&s, "job-anti-affinity"), -0.75);
    let s = run(&Case {
        same_group_on_node: 3,
        group_count: 0,
        ..Case::default()
    });
    assert_eq!(get(&s, "job-anti-affinity"), 0.0);
}

// req: SCH-003 (ranking: node reschedule penalty)
#[test]
fn previous_nodes_get_the_reschedule_penalty() {
    let s = run(&Case {
        previous_nodes: vec!["n9".into(), "n1".into()],
        ..Case::default()
    });
    assert_eq!(get(&s, "node-reschedule-penalty"), -1.0);
    assert_eq!(get(&run(&Case::default()), "node-reschedule-penalty"), 0.0);
}

fn affinity(l: &str, op: &str, r: &str, weight: i8) -> Affinity {
    Affinity {
        l_target: l.into(),
        operand: op.into(),
        r_target: r.into(),
        weight,
    }
}

// req: SCH-003 (ranking: affinities)
#[test]
fn affinities_weigh_matches_against_all_weights() {
    let s = run(&Case {
        affinities: vec![
            affinity("${node.datacenter}", "=", "dc1", 50),
            affinity("${attr.rack}", "=", "r2", 30),
            affinity("${attr.rack}", "=", "r1", -20),
        ],
        ..Case::default()
    });
    assert_eq!(get(&s, "node-affinity"), 0.3);
    // Ordering is lexical for affinities (affinity docs): "9" > "10".
    let s = run(&Case {
        affinities: vec![affinity("9", ">", "10", 100)],
        ..Case::default()
    });
    assert_eq!(get(&s, "node-affinity"), 1.0);
    // Only zero weights: no score, no division by zero.
    let s = run(&Case {
        affinities: vec![affinity("${attr.rack}", "=", "r1", 0)],
        ..Case::default()
    });
    assert_eq!(get(&s, "node-affinity"), 0.0);
}

fn spread(attribute: &str, weight: i8, targets: &[(&str, u8)]) -> Spread {
    Spread {
        attribute: attribute.into(),
        weight,
        spread_target: (!targets.is_empty()).then(|| {
            targets
                .iter()
                .map(|(v, p)| SpreadTarget {
                    value: (*v).into(),
                    percent: *p,
                })
                .collect()
        }),
    }
}

fn counts(pairs: &[(&str, usize)]) -> HashMap<String, usize> {
    pairs.iter().map(|(k, v)| ((*k).to_owned(), *v)).collect()
}

// req: SCH-003 (ranking: spread)
#[test]
fn spread_prefers_values_below_their_share() {
    // Target 50 % of 4 = 2 on dc1, 1 there: (2 - 1) / 2.
    let s = run(&Case {
        spreads: vec![spread(
            "${node.datacenter}",
            100,
            &[("dc1", 50), ("dc2", 50)],
        )],
        spread_counts: vec![counts(&[("dc1", 1)])],
        ..Case::default()
    });
    assert_eq!(get(&s, "allocation-spread"), 0.5);
    // Over its share: negative, clipped at -1.
    let s = run(&Case {
        spreads: vec![spread("${node.datacenter}", 100, &[("dc1", 25)])],
        spread_counts: vec![counts(&[("dc1", 5)])],
        ..Case::default()
    });
    assert_eq!(get(&s, "allocation-spread"), -1.0);
    // No targets: an even share over the values seen (dc1, dc2): 4 / 2 = 2.
    let s = run(&Case {
        spreads: vec![spread("${node.datacenter}", 100, &[])],
        spread_counts: vec![counts(&[("dc1", 1), ("dc2", 3)])],
        ..Case::default()
    });
    assert_eq!(get(&s, "allocation-spread"), 0.5);
    // Not a target: a share of what the targets leave, over the values seen
    // that are none (dc1, dc3): 8 * 50 % / 2 = 2.
    let s = run(&Case {
        group_count: 8,
        spreads: vec![spread(
            "${node.datacenter}",
            100,
            &[("dc2", 25), ("dc9", 25)],
        )],
        spread_counts: vec![counts(&[("dc1", 1), ("dc2", 1), ("dc3", 1)])],
        ..Case::default()
    });
    assert_eq!(get(&s, "allocation-spread"), 0.5);
    // Weighted over two spreads; a missing attribute scores -1.
    let s = run(&Case {
        spreads: vec![
            spread("${node.datacenter}", 75, &[("dc1", 100)]),
            spread("${meta.zone}", 25, &[]),
        ],
        spread_counts: vec![counts(&[]), counts(&[])],
        ..Case::default()
    });
    assert_eq!(get(&s, "allocation-spread"), 0.5);
}

// req: SCH-003 (ranking: final score)
#[test]
fn final_score_matches_the_documented_example() {
    let s = Scores(IndexMap::from([
        ("binpack", 0.225),
        ("job-anti-affinity", -0.6),
        ("node-reschedule-penalty", 0.0),
        ("node-affinity", 1.0),
    ]));
    assert!((s.final_score() - 0.208_333).abs() < 1e-5);
    assert_eq!(
        Scores(IndexMap::from([("binpack", 0.0)])).final_score(),
        0.0
    );
    assert_eq!(Scores(IndexMap::new()).final_score(), 0.0);
}

// req: SCH-003 (ranking: affinities)
#[test]
fn every_affinity_ordering_operator_is_lexical() {
    for (l, op, r, want) in [
        ("9", ">=", "10", 1.0),
        ("9", "<", "10", 0.0),
        ("9", "<=", "10", 0.0),
        ("9", ">", "10", 1.0),
        ("5", "<", "5", 0.0),
        ("5", "<=", "5", 1.0),
    ] {
        let s = run(&Case {
            affinities: vec![affinity(l, op, r, 100)],
            ..Case::default()
        });
        assert_eq!(get(&s, "node-affinity"), want, "{l} {op} {r}");
    }
}

// req: SCH-003 (ranking: spread targets)
#[test]
fn values_outside_the_targets_share_the_rest() {
    // 60 % listed for dc2: dc1 shares the other 40 % of 4 with dc3.
    let s = run(&Case {
        spreads: vec![spread("${node.datacenter}", 100, &[("dc2", 60)])],
        spread_counts: vec![counts(&[("dc3", 0)])],
        ..Case::default()
    });
    // desired = 4 * 0.4 / 2 = 0.8, current 0: 1.0.
    assert_eq!(get(&s, "allocation-spread"), 1.0);
    // With one there already: (0.8 - 1) / 0.8.
    let s = run(&Case {
        spreads: vec![spread("${node.datacenter}", 100, &[("dc2", 60)])],
        spread_counts: vec![counts(&[("dc1", 1), ("dc3", 0)])],
        ..Case::default()
    });
    assert!((get(&s, "allocation-spread") + 0.25).abs() < 1e-9);
    // Everything listed elsewhere: nothing desired here.
    let s = run(&Case {
        spreads: vec![spread("${node.datacenter}", 100, &[("dc2", 100)])],
        spread_counts: vec![counts(&[])],
        ..Case::default()
    });
    assert_eq!(get(&s, "allocation-spread"), -1.0);
    // No weight: no score.
    let s = run(&Case {
        spreads: vec![spread("${node.datacenter}", 0, &[])],
        spread_counts: vec![counts(&[])],
        ..Case::default()
    });
    assert_eq!(get(&s, "allocation-spread"), 0.0);
}
