//! `compat-sched`: recorded scheduler scenarios of the reference binary
//! replayed against ronin's scheduler (SCH-004, spec 08 §5; scheduler plan
//! M8). The harness lives in `compat/`.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names,
    clippy::assert_is_empty
)] // test-only

mod compat;

use std::path::PathBuf;
use std::sync::Arc;

use compat::chi2::{chi2_sf, homogeneity};
use compat::compare::{
    Deviation, Report, compare, histogram, load_deviations, orphaned, seeded_nodes, suite, unjudged,
};
use compat::observe::{GroupCounts, Metrics, Observed, observe_reference, observe_ronin};
use compat::recording::{Before, Run, Step, load};
use ronin_scheduler::view::ClusterView;

/// The hand-made recordings that test the harness itself.
fn data(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/data/compat")
        .join(name)
}

// req: SCH-004 (recordings: the pre-state, the job, the reference's runs)
#[test]
fn a_recording_loads() {
    let r = load(&data("binpack.json")).unwrap();
    assert_eq!(r.scenario, "binpack");
    assert!(r.deterministic);
    assert_eq!(r.runs, 1);
    let step = &r.steps[0];
    assert_eq!(step.name, "register");
    assert_eq!(step.before.nodes.len(), 2);
    assert_eq!(step.before.allocations.len(), 1);
    assert_eq!(step.job.id, "web");
    assert_eq!(step.eval_type, "service");
    assert_eq!(step.runs.len(), 1);
    assert_eq!(step.runs[0].evaluation.status, "complete");
    assert_eq!(step.runs[0].allocations.len(), 2);
}

// req: SCH-004 (a broken recording is reported with its file)
#[test]
fn a_broken_recording_names_its_file() {
    let err = load(&data("missing.json")).unwrap_err();
    assert!(err.contains("missing.json"), "{err}");
    let dir = std::env::temp_dir().join("ronin-compat-broken");
    std::fs::create_dir_all(&dir).unwrap();
    let bad = dir.join("broken.json");
    std::fs::write(&bad, "{\"scenario\": 1}").unwrap();
    let err = load(&bad).unwrap_err();
    assert!(err.contains("broken.json"), "{err}");
}

// req: SCH-004 (the scheduler runs on the recorded pre-state)
#[test]
fn the_view_holds_the_pre_state() {
    let r = load(&data("binpack.json")).unwrap();
    let step = &r.steps[0];
    let mut stale = step.job.clone();
    stale.task_groups = None;
    let mut before = step.before.clone();
    before.jobs.push(stale);
    let v = before.view(&step.job);
    assert_eq!(v.nodes().count(), 2);
    assert_eq!(v.allocs_by_node("<uuid:1>").count(), 1);
    // The submitted job, not the stored one, is what the view has.
    let job = v.job("default", "web").unwrap();
    assert!(job.task_groups.is_some());
    assert_eq!(v.region(), "global");
}

fn alloc(id: &str, node: &str, desired: &str) -> ronin_structs::Allocation {
    ronin_structs::Allocation {
        id: id.into(),
        job_id: "web".into(),
        namespace: "default".into(),
        task_group: "g".into(),
        node_id: node.into(),
        desired_status: desired.into(),
        ..Default::default()
    }
}

fn node(id: &str, name: &str) -> ronin_structs::Node {
    ronin_structs::Node {
        id: id.into(),
        name: name.into(),
        ..Default::default()
    }
}

/// A step of job `web` from `before`.
fn step(before: Before) -> Step {
    Step {
        name: "s".into(),
        before,
        job: ronin_structs::Job {
            id: "web".into(),
            namespace: "default".into(),
            ..Default::default()
        },
        eval_type: "service".into(),
        runs: vec![],
    }
}

fn counts(placed: u64, stopped: u64, queued: i64) -> GroupCounts {
    GroupCounts {
        placed,
        stopped,
        preempted: 0,
        queued,
    }
}

// req: SCH-004 (the reference's scheduler configuration is replayed)
#[test]
fn the_recorded_scheduler_configuration_is_used() {
    let r = load(&data("binpack.json")).unwrap();
    let mut s = r.steps[0].clone();
    s.before.scheduler_configuration = Some(ronin_structs::SchedulerConfiguration {
        scheduler_algorithm: "spread".into(),
        ..Default::default()
    });
    assert_eq!(observe_ronin(&s, 1).unwrap().nodes, ["n2"]);
    // A pool's own algorithm wins.
    let mut s = r.steps[0].clone();
    s.before.node_pools = vec![ronin_structs::NodePool {
        name: "default".into(),
        scheduler_configuration: Some(Box::new(ronin_structs::NodePoolSchedulerConfiguration {
            scheduler_algorithm: "spread".into(),
            ..Default::default()
        })),
        ..Default::default()
    }];
    assert_eq!(observe_ronin(&s, 1).unwrap().nodes, ["n2"]);
}

// req: SCH-004 (preempted counts; only the step's job is observed)
#[test]
fn reference_preemptions_are_counted() {
    let before = Before {
        allocations: vec![ronin_structs::Allocation {
            job_id: "other".into(),
            ..alloc("v", "i1", "run")
        }],
        ..Before::default()
    };
    let run = Run {
        evaluation: ronin_structs::Evaluation::default(),
        allocations: vec![
            ronin_structs::Allocation {
                preempted_allocations: Some(vec!["v".into(), "w".into()]),
                ..alloc("b", "i1", "run")
            },
            // The victim, stopped: another job's, not counted.
            ronin_structs::Allocation {
                job_id: "other".into(),
                ..alloc("v", "i1", "evict")
            },
        ],
    };
    let obs = observe_reference(&step(before), &run);
    assert_eq!(obs.groups["g"].preempted, 2);
    assert_eq!(obs.groups["g"].stopped, 0);
    assert_eq!(obs.groups.len(), 1);
}

// req: SCH-004 (only the step's evaluation's placements count)
#[test]
fn placements_of_later_evaluations_are_not_counted() {
    let run = Run {
        evaluation: ronin_structs::Evaluation {
            id: "e1".into(),
            ..Default::default()
        },
        allocations: vec![
            ronin_structs::Allocation {
                eval_id: "e1".into(),
                ..alloc("a", "i1", "run")
            },
            ronin_structs::Allocation {
                eval_id: "e2".into(),
                ..alloc("b", "i1", "run")
            },
        ],
    };
    assert_eq!(
        observe_reference(&step(Before::default()), &run).groups["g"].placed,
        1
    );
}

// req: SCH-004 (χ²: one observation per run, placements of a run are not independent)
#[test]
fn runs_are_one_observation_each() {
    let runs = [
        vec!["n1".to_string(), "n1".to_string()],
        vec!["n2".to_string(), "n2".to_string()],
        vec!["n1".to_string(), "n1".to_string()],
    ];
    let h = histogram(runs.iter().map(Vec::as_slice));
    assert_eq!(h, hist(&[("n1,n1", 2), ("n2,n2", 1)]));
}

// req: SCH-004 (deviations and recordings that judge nothing are reported)
#[test]
fn orphaned_deviations_and_unjudged_scenarios_are_found() {
    let gone = Deviation {
        scenario: "gone".into(),
        step: "s".into(),
        field: "nodes".into(),
        reason: "r".into(),
    };
    let here = Deviation {
        scenario: "here".into(),
        ..gone.clone()
    };
    let reports = vec![
        Report {
            scenario: "here".into(),
            passed: vec!["s".into()],
            ..Report::default()
        },
        Report {
            scenario: "shaky".into(),
            unstable: vec!["s".into()],
            ..Report::default()
        },
    ];
    assert_eq!(orphaned(&[gone.clone(), here], &reports), [gone]);
    assert_eq!(unjudged(&reports), ["shaky"]);
}

// req: SCH-004 (recordings must say how node choice is compared)
#[test]
fn recordings_are_checked_when_loaded() {
    let dir = std::env::temp_dir().join("ronin-compat-checked");
    std::fs::create_dir_all(&dir).unwrap();
    let mut v: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(data("binpack.json")).unwrap()).unwrap();
    v.as_object_mut().unwrap().remove("deterministic");
    let file = dir.join("no-deterministic.json");
    std::fs::write(&file, v.to_string()).unwrap();
    assert!(load(&file).unwrap_err().contains("deterministic"));
    // A random scenario has one step: each run restores the same state.
    let mut v: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(data("spread.json")).unwrap()).unwrap();
    let step = v["steps"][0].clone();
    v["steps"].as_array_mut().unwrap().push(step);
    let file = dir.join("random-two-steps.json");
    std::fs::write(&file, v.to_string()).unwrap();
    assert!(load(&file).unwrap_err().contains("one step"));
}

// req: SCH-004 (same counts of placed and stopped allocations per group)
#[test]
fn reference_placements_and_stops_are_counted() {
    let before = Before {
        nodes: vec![node("i1", "n1"), node("i2", "n2")],
        allocations: vec![
            alloc("a", "i1", "run"),
            alloc("c", "i1", "run"),
            alloc("d", "i1", "stop"),
        ],
        ..Before::default()
    };
    let run = Run {
        evaluation: ronin_structs::Evaluation {
            queued_allocations: Some(indexmap::IndexMap::from([("g".to_string(), 2)])),
            ..Default::default()
        },
        allocations: vec![
            alloc("a", "i1", "stop"),
            alloc("b", "i2", "run"),
            alloc("c", "i1", "run"),
            alloc("d", "i1", "stop"),
            alloc("e", "i2", "stop"),
        ],
    };
    let obs = observe_reference(&step(before), &run);
    assert_eq!(obs.groups["g"], counts(1, 1, 2));
    assert_eq!(obs.nodes, ["n2"]);
    assert!(obs.failed.is_empty());
}

// req: SCH-004 (nodes are compared by name: IDs differ between clusters)
#[test]
fn node_ids_become_names() {
    let before = Before {
        nodes: vec![node("<uuid:1>", "n1"), node("<uuid:2>", "n2")],
        ..Before::default()
    };
    let run = Run {
        evaluation: ronin_structs::Evaluation::default(),
        allocations: vec![
            alloc("x", "<uuid:2>", "run"),
            alloc("y", "<uuid:1>", "run"),
            alloc("z", "unknown", "run"),
        ],
    };
    assert_eq!(
        observe_reference(&step(before), &run).nodes,
        ["n1", "n2", "unknown"]
    );
}

// req: SCH-004 (ronin's plan in the same terms)
#[test]
fn ronin_observes_its_plan() {
    let r = load(&data("binpack.json")).unwrap();
    let step = &r.steps[0];
    let ours = observe_ronin(step, 1).unwrap();
    assert_eq!(ours.groups["g"], counts(1, 0, 0));
    assert_eq!(ours.nodes, ["n1"]);
    assert_eq!(ours, observe_reference(step, &step.runs[0]));
    let mut odd = step.clone();
    odd.eval_type = "foo".into();
    odd.job.r#type = "foo".into();
    assert!(observe_ronin(&odd, 1).is_err());
}

// req: SCH-004 (constraint-filtered counts and the other compared metrics)
#[test]
fn failed_groups_keep_the_compared_metrics_only() {
    use ronin_structs::AllocMetric;
    let base = AllocMetric {
        nodes_evaluated: 3,
        nodes_filtered: 1,
        constraint_filtered: Some(indexmap::IndexMap::from([("k".to_string(), 1)])),
        dimension_exhausted: Some(indexmap::IndexMap::from([("cpu".to_string(), 2)])),
        ..Default::default()
    };
    let noisy = AllocMetric {
        allocation_time: 12_345,
        scores: Some(indexmap::IndexMap::from([("n1.binpack".to_string(), 0.5)])),
        node_pool: "default".into(),
        class_filtered: Some(indexmap::IndexMap::new()),
        ..base.clone()
    };
    assert_eq!(Metrics::of(&base), Metrics::of(&noisy));
    assert_eq!(Metrics::of(&base).constraint_filtered["k"], 1);
    // A failed group in ronin's run: the full cluster.
    let r = load(&data("binpack.json")).unwrap();
    let mut step = r.steps[0].clone();
    step.job.task_groups.as_mut().unwrap()[0]
        .tasks
        .as_mut()
        .unwrap()[0]
        .resources
        .as_mut()
        .unwrap()
        .cpu = 5000;
    let ours: Observed = observe_ronin(&step, 1).unwrap();
    assert_eq!(ours.failed["g"].nodes_exhausted, 2);
    assert_eq!(ours.groups["g"], counts(0, 0, 1));
}

fn hist(pairs: &[(&str, u64)]) -> std::collections::BTreeMap<String, u64> {
    pairs.iter().map(|(k, v)| ((*k).to_string(), *v)).collect()
}

// req: SCH-004 (χ² distribution comparison)
#[test]
fn chi2_sf_matches_table_values() {
    let close = |a: f64, b: f64| (a - b).abs() < 1e-3;
    assert!(close(chi2_sf(3.841, 1), 0.05), "{}", chi2_sf(3.841, 1));
    assert!(close(chi2_sf(9.210, 2), 0.01), "{}", chi2_sf(9.210, 2));
    assert!(close(chi2_sf(11.070, 5), 0.05), "{}", chi2_sf(11.070, 5));
    assert!(close(chi2_sf(1.0, 10), 0.99983), "{}", chi2_sf(1.0, 10));
    assert!(close(chi2_sf(40.0, 3), 0.0), "{}", chi2_sf(40.0, 3));
    assert!((chi2_sf(0.0, 3) - 1.0).abs() < f64::EPSILON);
}

// req: SCH-004 (χ² distribution comparison)
#[test]
fn equal_histograms_are_homogeneous() {
    let a = hist(&[("n1", 500), ("n2", 300), ("n3", 200)]);
    assert!(homogeneity(&a, &a) > 0.99);
    let b = hist(&[("n1", 490), ("n2", 310), ("n3", 200)]);
    assert!(homogeneity(&a, &b) > 0.5);
}

// req: SCH-004 (χ² distribution comparison)
#[test]
fn opposite_histograms_are_not() {
    let a = hist(&[("n1", 900), ("n2", 100)]);
    let b = hist(&[("n1", 100), ("n2", 900)]);
    assert!(homogeneity(&a, &b) < 1e-6);
    // A node one side never chose.
    let c = hist(&[("n1", 1000)]);
    let d = hist(&[("n2", 1000)]);
    assert!(homogeneity(&c, &d) < 1e-6);
}

// req: SCH-004 (χ² distribution comparison)
#[test]
fn sparse_bins_are_merged() {
    let a = hist(&[("x", 100), ("y", 100), ("z", 1)]);
    let b = hist(&[("x", 100), ("y", 100), ("w", 2)]);
    let p = homogeneity(&a, &b);
    assert!(p > 0.05, "{p}");
    // Nothing to tell apart: one bin, or no runs.
    assert!((homogeneity(&hist(&[("x", 10)]), &hist(&[("x", 30)])) - 1.0).abs() < f64::EPSILON);
    assert!((homogeneity(&hist(&[]), &hist(&[])) - 1.0).abs() < f64::EPSILON);
    assert!(homogeneity(&hist(&[("x", 10)]), &hist(&[])) < f64::EPSILON);
}

// req: SCH-004 (χ² at N = 200, provisional against SCH-004's 1k runs (scheduler
// plan Q3): a 70/30 split is caught, sampling noise is not. The even side is
// idealised; a real reference histogram carries its own noise.)
#[test]
fn two_hundred_runs_tell_a_shifted_split() {
    let even = hist(&[("n1", 100), ("n2", 100)]);
    let shifted = homogeneity(&even, &hist(&[("n1", 140), ("n2", 60)]));
    assert!(shifted < 0.01, "{shifted}");
    let noise = homogeneity(&even, &hist(&[("n1", 115), ("n2", 85)]));
    assert!(noise > 0.01, "{noise}");
    // Close to the α = 0.01 boundary (about 126/74): p ≈ 0.0024 and p ≈ 0.044
    // with df = 1; a df off by one or a changed pooling would flip one of them.
    let near = homogeneity(&even, &hist(&[("n1", 130), ("n2", 70)]));
    assert!(near < 0.01, "{near}");
    let below = homogeneity(&even, &hist(&[("n1", 120), ("n2", 80)]));
    assert!(below > 0.01, "{below}");
}

// req: SCH-004 (a ronin seed that errs fails the distribution: a dropped
// seed would skew χ²)
#[test]
fn a_ronin_seed_that_errs_is_not_dropped() {
    let at = |seed: u64| Observed {
        nodes: vec![format!("n{seed}")],
        ..Observed::default()
    };
    let all = seeded_nodes(3, |seed| Ok(at(seed))).unwrap();
    assert_eq!(all, [["n1"], ["n2"], ["n3"]]);
    let err = seeded_nodes(3, |seed| {
        if seed == 2 {
            Err("boom".into())
        } else {
            Ok(at(seed))
        }
    })
    .unwrap_err();
    assert_eq!(err, "seed 2: boom");
}

fn fields(diffs: &[compat::compare::Difference]) -> Vec<&str> {
    diffs.iter().map(|d| d.field.as_str()).collect()
}

// req: SCH-004 (placement equivalence: counts, metrics, nodes, distributions)
#[test]
fn the_harness_catches_differences() {
    let binpack = load(&data("binpack.json")).unwrap();
    let spread = load(&data("spread.json")).unwrap();
    for rec in [&binpack, &spread] {
        let r = compare(rec, &[]);
        assert!(r.failed.is_empty(), "{}: {:?}", rec.scenario, r.failed);
        assert_eq!(r.passed, ["register"]);
    }

    // A count differs: the reference placed nothing.
    let mut rec = binpack.clone();
    rec.steps[0].runs[0].allocations.truncate(1);
    let r = compare(&rec, &[]);
    assert_eq!(fields(&r.failed), ["groups.g.placed", "nodes"]);
    assert!(r.passed.is_empty());

    // A metric differs: the reference reports a failed group.
    let mut rec = binpack.clone();
    rec.steps[0].runs[0].evaluation.failed_tg_allocs = Some(indexmap::IndexMap::from([(
        "g".to_string(),
        Some(ronin_structs::AllocMetric {
            nodes_evaluated: 2,
            ..Default::default()
        }),
    )]));
    assert_eq!(fields(&compare(&rec, &[]).failed), ["failed.g"]);

    // A deterministic node choice differs.
    let mut node = binpack.clone();
    node.steps[0].runs[0].allocations[1].node_id = "<uuid:2>".into();
    let r = compare(&node, &[]);
    assert_eq!(fields(&r.failed), ["nodes"]);
    assert!(r.failed[0].reference.contains("n2") && r.failed[0].ronin.contains("n1"));

    // ... unless it is a listed deviation; a listed one that no longer
    // happens is stale.
    let listed = Deviation {
        scenario: "binpack".into(),
        step: "register".into(),
        field: "nodes".into(),
        reason: "test".into(),
    };
    let r = compare(&node, std::slice::from_ref(&listed));
    assert!(r.failed.is_empty());
    assert_eq!(fields(&r.accepted), ["nodes"]);
    assert_eq!(r.passed, ["register"]);
    let r = compare(&binpack, std::slice::from_ref(&listed));
    assert_eq!(r.stale, std::slice::from_ref(&listed));

    // A skewed distribution.
    let mut skewed = spread.clone();
    for run in &mut skewed.steps[0].runs {
        run.allocations[0].node_id = "<uuid:1>".into();
    }
    let r = compare(&skewed, &[]);
    assert_eq!(fields(&r.failed), ["nodes.distribution"]);

    // A reference that disagrees with itself is not ronin's failure.
    let mut unstable = spread.clone();
    unstable.steps[0].runs[3].allocations.clear();
    let r = compare(&unstable, &[]);
    assert!(r.failed.is_empty(), "{:?}", r.failed);
    assert_eq!(r.unstable, ["register"]);

    // A job type ronin does not schedule.
    let mut odd = binpack.clone();
    odd.steps[0].job.r#type = "foo".into();
    odd.steps[0].eval_type = "foo".into();
    assert_eq!(fields(&compare(&odd, &[]).failed), ["error"]);
}

// req: SCH-004 (deterministic means proven stable: runs on other nodes are unstable)
#[test]
fn a_deterministic_step_whose_runs_disagree_on_nodes_is_unstable() {
    let mut rec = load(&data("binpack.json")).unwrap();
    let mut other = rec.steps[0].runs[0].clone();
    other.allocations[1].node_id = "<uuid:2>".into();
    rec.steps[0].runs.push(other);
    let r = compare(&rec, &[]);
    assert!(r.failed.is_empty(), "{:?}", r.failed);
    assert_eq!(r.unstable, ["register"]);
    assert!(r.passed.is_empty());
}

/// `fixtures/sched`.
fn corpus() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/sched")
}

/// The scenarios `fixtures/sched/recorded` must hold.
const SCENARIOS: [&str; 11] = [
    "binpack",
    "constraints",
    "destructive-update",
    "distinct-hosts",
    "equal-nodes",
    "full-cluster",
    "pools-and-datacenters",
    "spread-algorithm",
    "spread-preloaded",
    "sysbatch",
    "system-mixed",
];

// req: SCH-004 (the scenario corpus is recorded: no vacuous pass)
#[test]
fn the_corpus_is_recorded() {
    let recorded = corpus().join("recorded");
    let missing: Vec<&str> = SCENARIOS
        .into_iter()
        .filter(|name| !recorded.join(format!("{name}.json")).is_file())
        .collect();
    assert!(missing.is_empty(), "not recorded: {missing:?}");
}

// req: SCH-004 (spread-preloaded tells the algorithms apart: binpack fails it)
#[test]
fn spread_preloaded_fails_under_binpack() {
    let mut rec = load(&corpus().join("recorded/spread-preloaded.json")).unwrap();
    assert_eq!(compare(&rec, &[]).passed, ["register"]);
    let config = rec.steps[0].before.scheduler_configuration.as_mut();
    config.unwrap().scheduler_algorithm = "binpack".into();
    assert_eq!(fields(&compare(&rec, &[]).failed), ["nodes"]);
}

// req: SCH-004 (the scenario corpus at parity)
#[test]
fn compat_sched_corpus() {
    let root = corpus();
    let deviations = load_deviations(&root.join("deviations.toml")).unwrap();
    let reports = suite(&root.join("recorded"), &deviations).unwrap();
    let orphans = orphaned(&deviations, &reports);
    assert!(
        orphans.is_empty(),
        "deviations without a recording: {orphans:#?}"
    );
    assert!(!reports.is_empty(), "compat-sched: no recordings");
    for r in &reports {
        for s in &r.unstable {
            println!(
                "compat-sched: {}/{s}: the reference's runs disagree",
                r.scenario
            );
        }
    }
    let unjudged = unjudged(&reports);
    assert!(
        unjudged.is_empty(),
        "recordings with no judged step: {unjudged:?}"
    );
    let failed: Vec<_> = reports.iter().flat_map(|r| &r.failed).collect();
    let stale: Vec<_> = reports.iter().flat_map(|r| &r.stale).collect();
    let steps: usize = reports.iter().map(|r| r.passed.len()).sum();
    println!(
        "compat-sched: {steps} steps at parity, {} differences",
        failed.len()
    );
    assert!(failed.is_empty(), "{failed:#?}");
    assert!(
        stale.is_empty(),
        "deviations that no longer happen: {stale:#?}"
    );
}

// req: SCH-004 (the suite reads a directory of recordings and the deviations)
#[test]
fn the_suite_reads_directories() {
    let reports = suite(&data(""), &[]).unwrap();
    let names: Vec<&str> = reports.iter().map(|r| r.scenario.as_str()).collect();
    assert_eq!(names, ["binpack", "spread"]);
    assert!(suite(&data("absent"), &[]).unwrap().is_empty());
    let dir = std::env::temp_dir().join("ronin-compat-deviations");
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("deviations.toml");
    std::fs::write(
        &file,
        "[[deviation]]\nscenario = \"s\"\nstep = \"x\"\nfield = \"nodes\"\nreason = \"r\"\n",
    )
    .unwrap();
    let d = load_deviations(&file).unwrap();
    assert_eq!(d[0].field, "nodes");
    std::fs::write(&file, "[[deviation]]\nscenario = 1\n").unwrap();
    assert!(
        load_deviations(&file)
            .unwrap_err()
            .contains("deviations.toml")
    );
    assert!(load_deviations(&dir.join("none.toml")).unwrap().is_empty());
}

// req: SCH-004 (ronin's preemptions are counted like the reference's)
#[test]
fn ronin_counts_its_preemptions() {
    let r = load(&data("binpack.json")).unwrap();
    let mut s = r.steps[0].clone();
    let low = ronin_structs::Job {
        id: "low".into(),
        namespace: "default".into(),
        priority: 10,
        ..Default::default()
    };
    s.before.allocations = s
        .before
        .nodes
        .iter()
        .map(|n| ronin_structs::Allocation {
            job_id: "low".into(),
            client_status: "running".into(),
            job: Some(Arc::new(low.clone())),
            allocated_resources: Some(Box::new(ronin_structs::AllocatedResources {
                tasks: Some(indexmap::IndexMap::from([(
                    "t".to_string(),
                    Some(ronin_structs::AllocatedTaskResources {
                        cpu: ronin_structs::AllocatedCpuResources {
                            cpu_shares: 1000,
                            ..Default::default()
                        },
                        ..Default::default()
                    }),
                )])),
                ..Default::default()
            })),
            ..alloc(&format!("v-{}", n.id), &n.id, "run")
        })
        .collect();
    // Off by default for service jobs: nothing fits.
    let ours = observe_ronin(&s, 1).unwrap();
    assert_eq!(ours.groups["g"], counts(0, 0, 1));
    s.before.scheduler_configuration = Some(ronin_structs::SchedulerConfiguration {
        preemption_config: ronin_structs::PreemptionConfig {
            service_scheduler_enabled: true,
            ..Default::default()
        },
        ..Default::default()
    });
    let ours = observe_ronin(&s, 1).unwrap();
    assert_eq!(
        ours.groups["g"],
        GroupCounts {
            preempted: 1,
            ..counts(1, 0, 0)
        }
    );
}
