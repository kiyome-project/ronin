//! `job plan`: the scheduler's answer without writing (SCH-006, scheduler
//! plan Q32, Q33; recorded fixture `plan-scale-up` in
//! `fixtures/api/recorded/jobs.json`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::sync::Arc;

use indexmap::IndexMap;
use kiyome_codec::Value;
use kiyome_testkit::{SeededRng, SeqIdGen};
use ronin_server::job_plan::plan_job;
use ronin_state::{Snapshot, StateStore};
use ronin_structs::{
    Allocation, DesiredUpdates, DriverInfo, Job, Node, NodeCpuResources, NodeDiskResources,
    NodeMemoryResources, NodeResources, Resources, Task, TaskGroup,
};

const NOW: i64 = 1_767_225_600_000_000_000;

fn ids() -> SeqIdGen {
    SeqIdGen::default()
}

fn node() -> Node {
    Node {
        id: "n1".into(),
        name: "n1".into(),
        status: "ready".into(),
        scheduling_eligibility: "eligible".into(),
        node_pool: "default".into(),
        datacenter: "dc1".into(),
        computed_class: "v1:1".into(),
        drivers: Some(IndexMap::from([(
            "raw_exec".to_string(),
            Some(DriverInfo {
                detected: true,
                healthy: true,
                ..Default::default()
            }),
        )])),
        node_resources: Some(Box::new(NodeResources {
            cpu: NodeCpuResources {
                cpu_shares: 1000,
                ..Default::default()
            },
            memory: NodeMemoryResources { memory_mb: 1024 },
            disk: NodeDiskResources { disk_mb: 1024 },
            ..Default::default()
        })),
        ..Default::default()
    }
}

/// The fixture's job (`fixture-jobs`) with `count` and `cpu`.
fn job(count: i64, cpu: i64) -> Job {
    Job {
        id: "fixture-jobs".into(),
        name: "fixture-jobs".into(),
        namespace: "default".into(),
        r#type: "service".into(),
        priority: 50,
        datacenters: Some(vec!["*".into()]),
        task_groups: Some(vec![TaskGroup {
            name: "g".into(),
            count,
            tasks: Some(vec![Task {
                name: "t".into(),
                driver: "raw_exec".into(),
                resources: Some(Box::new(Resources {
                    cpu,
                    memory_mb: 32,
                    ..Default::default()
                })),
                ..Default::default()
            }]),
            ..Default::default()
        }]),
        ..Default::default()
    }
}

/// The job as registered: version 0, its indexes and status set.
fn stored() -> Job {
    Job {
        create_index: 4,
        modify_index: 5,
        job_modify_index: 5,
        status: "running".into(),
        submit_time: 1,
        ..job(1, 50)
    }
}

fn state(with_job: bool) -> Snapshot {
    let mut store = StateStore::new();
    let mut txn = store.txn(9).unwrap();
    txn.upsert_node(node());
    if with_job {
        let j = stored();
        txn.upsert_alloc(Allocation {
            id: "a0".into(),
            name: "fixture-jobs.g[0]".into(),
            namespace: "default".into(),
            job_id: "fixture-jobs".into(),
            task_group: "g".into(),
            node_id: "n1".into(),
            desired_status: "run".into(),
            client_status: "running".into(),
            job: Some(Arc::new(j.clone())),
            create_index: 6,
            ..Default::default()
        });
        txn.upsert_job(j);
    }
    txn.commit()
}

/// The recorded `Diff` of `plan-scale-up`.
fn recorded_diff() -> serde_json::Value {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/api/recorded/jobs.json"
    );
    let all: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    all["steps"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == "plan-scale-up")
        .unwrap()["response"]["body"]["Diff"]
        .clone()
}

fn updates(r: &ronin_structs::JobPlanResponse) -> DesiredUpdates {
    r.annotations
        .as_ref()
        .unwrap()
        .desired_tg_updates
        .as_ref()
        .unwrap()["g"]
        .clone()
        .unwrap()
}

// req: SCH-006 (DesiredTGUpdates match the recorded plan)
#[test]
fn the_recorded_scale_up_plan() {
    let s = state(true);
    let r = plan_job(
        &s,
        &job(2, 50),
        Some(usize::MAX),
        "global",
        NOW,
        &SeededRng::new(1),
        &ids(),
    )
    .unwrap();
    assert_eq!(
        updates(&r),
        DesiredUpdates {
            place: 1,
            in_place_update: 1,
            ..DesiredUpdates::default()
        }
    );
    let a = r.annotations.as_ref().unwrap();
    assert_eq!(a.preempted_allocs, None);
    assert_eq!(r.created_evals, None);
    assert_eq!(serde_json::to_value(&r.diff).unwrap(), recorded_diff());
    assert_eq!(r.failed_tg_allocs, None);
    // The job's, not the state's 9 (recorded `cli-job-plan`: 11 for a job
    // written at 11 with later writes).
    assert_eq!(r.index, 5);
    assert_eq!(r.job_modify_index, 5);
    assert_eq!(r.warnings, "");
}

// req: SCH-006 (planning the stored job changes nothing)
#[test]
fn an_unchanged_job_plans_nothing() {
    let s = state(true);
    // Fields registration sets do not make it a new version.
    let same = Job {
        version: 7,
        status: "pending".into(),
        status_description: "x".into(),
        stable: true,
        ..job(1, 50)
    };
    let r = plan_job(&s, &same, None, "global", NOW, &SeededRng::new(1), &ids()).unwrap();
    assert_eq!(
        updates(&r),
        DesiredUpdates {
            ignore: 1,
            ..DesiredUpdates::default()
        }
    );
}

// req: SCH-006 (a new job places its count)
#[test]
fn a_new_job_places_its_count() {
    let s = state(false);
    let r = plan_job(
        &s,
        &job(3, 50),
        None,
        "global",
        NOW,
        &SeededRng::new(1),
        &ids(),
    )
    .unwrap();
    assert_eq!(updates(&r).place, 3);
    assert_eq!((r.index, r.job_modify_index), (0, 0));
    assert_eq!(r.created_evals, None);
    assert_eq!(r.failed_tg_allocs, None);
}

// req: SCH-006 (failed placements are reported)
#[test]
fn failed_placements_are_reported() {
    let s = state(false);
    let r = plan_job(
        &s,
        &job(1, 5000),
        None,
        "global",
        NOW,
        &SeededRng::new(1),
        &ids(),
    )
    .unwrap();
    let failed = r.failed_tg_allocs.clone().unwrap();
    assert_eq!(failed["g"].as_ref().unwrap().nodes_exhausted, 1);
    assert_eq!(updates(&r).place, 1);
}

// req: SCH-006 (a plan whose placement fails names the evaluation that would
// wait for room, recorded `cli-job-plan`, fifth step: for a stored job its
// `JobModifyIndex` is the next one, for a new job it has none)
#[test]
fn a_failed_placement_would_create_a_blocked_evaluation() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/cli/recorded/cli-job-plan.json"
    );
    let all: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let body = all["steps"][4]["exchanges"][0]["body"].as_str().unwrap();
    let body: serde_json::Value = serde_json::from_str(body).unwrap();
    let want = &body["CreatedEvals"];

    let plan = |stored| {
        let s = state(stored);
        let r = plan_job(
            &s,
            &job(2, 5000),
            None,
            "global",
            NOW,
            &SeededRng::new(1),
            &ids(),
        );
        let r = r.unwrap();
        assert!(r.failed_tg_allocs.is_some());
        let evals = r.created_evals.clone().unwrap();
        assert_eq!(evals.len(), 1);
        assert_eq!(evals[0].failed_tg_allocs, r.failed_tg_allocs);
        assert_ne!(evals[0].id, evals[0].previous_eval);
        assert!(!evals[0].id.is_empty() && !evals[0].previous_eval.is_empty());
        assert_eq!((evals[0].create_time, evals[0].modify_time), (NOW, NOW));
        serde_json::to_value(&evals[0]).unwrap()
    };
    let got = plan(true);
    let keys = |v: &serde_json::Value| v.as_object().unwrap().keys().cloned().collect::<Vec<_>>();
    assert_eq!(keys(&got), keys(&want[0]));
    for key in [
        "Namespace",
        "Priority",
        "Status",
        "StatusDescription",
        "TriggeredBy",
        "Type",
    ] {
        assert_eq!(got[key], want[0][key], "{key}");
    }
    assert_eq!(got["JobID"], "fixture-jobs");
    assert_eq!(got["JobModifyIndex"], 6, "11 and 12 in the recording");
    assert_eq!(plan(false).get("JobModifyIndex"), None);
}

// req: SCH-006 (plan writes nothing; job types without a scheduler)
#[test]
fn plan_writes_nothing() {
    let s = state(true);
    let a = plan_job(
        &s,
        &job(2, 50),
        None,
        "global",
        NOW,
        &SeededRng::new(1),
        &ids(),
    )
    .unwrap();
    let b = plan_job(
        &s,
        &job(2, 50),
        None,
        "global",
        NOW,
        &SeededRng::new(1),
        &ids(),
    )
    .unwrap();
    assert_eq!(a, b);
    assert_eq!(s.index(), 9);
    assert_eq!(s.job("default", "fixture-jobs").unwrap().version, 0);
    let mut odd = job(1, 50);
    odd.r#type = "foo".into();
    assert!(plan_job(&s, &odd, None, "global", NOW, &SeededRng::new(1), &ids()).is_err());
}

// req: SCH-006 (job plan lists preemptions)
#[test]
fn job_plan_lists_preemptions() {
    let mut store = StateStore::new();
    let mut txn = store.txn(9).unwrap();
    txn.upsert_node(node());
    let low = Job {
        id: "low".into(),
        r#type: "batch".into(),
        priority: 10,
        ..job(1, 1000)
    };
    txn.upsert_alloc(Allocation {
        id: "victim".into(),
        name: "low.g[0]".into(),
        namespace: "default".into(),
        job_id: "low".into(),
        task_group: "g".into(),
        node_id: "n1".into(),
        desired_status: "run".into(),
        client_status: "running".into(),
        job: Some(Arc::new(low.clone())),
        allocated_resources: Some(Box::new(ronin_structs::AllocatedResources {
            tasks: Some(IndexMap::from([(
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
        create_index: 6,
        ..Default::default()
    });
    txn.upsert_job(low);
    let s = txn.commit();
    let sys = Job {
        r#type: "system".into(),
        ..job(1, 100)
    };
    let r = plan_job(&s, &sys, None, "global", NOW, &SeededRng::new(1), &ids()).unwrap();
    assert_eq!(updates(&r).preemptions, 1);
    let stubs = r.annotations.unwrap().preempted_allocs.unwrap();
    assert_eq!(stubs.len(), 1);
    assert_eq!(
        (
            stubs[0].id.as_str(),
            stubs[0].job_id.as_str(),
            stubs[0].node_name.as_str()
        ),
        ("victim", "low", "n1")
    );
}

// req: SCH-006 (the diff only when asked for)
#[test]
fn no_diff_unless_asked() {
    let s = state(true);
    let r = plan_job(
        &s,
        &job(2, 50),
        None,
        "global",
        NOW,
        &SeededRng::new(1),
        &ids(),
    )
    .unwrap();
    assert!(r.diff.is_none());
}

// req: SCH-006 (a new job diffs as added)
#[test]
fn a_new_job_diffs_as_added() {
    let s = state(false);
    let r = plan_job(
        &s,
        &job(3, 50),
        Some(usize::MAX),
        "global",
        NOW,
        &SeededRng::new(1),
        &ids(),
    )
    .unwrap();
    let d = r.diff.unwrap();
    assert_eq!(
        (d.r#type.as_str(), d.id.as_str()),
        ("Added", "fixture-jobs")
    );
    let g = &d.task_groups.unwrap()[0];
    assert_eq!(g.updates, Some(IndexMap::from([("create".to_string(), 3)])));
}

// req: SCH-006 (the version follows the diff: an empty map is no change)
#[test]
fn what_the_diff_ignores_keeps_the_version() {
    let s = state(true);
    let mut same = job(1, 50);
    same.meta = Some(IndexMap::new());
    let r = plan_job(
        &s,
        &same,
        Some(usize::MAX),
        "global",
        NOW,
        &SeededRng::new(1),
        &ids(),
    )
    .unwrap();
    assert_eq!(r.diff.as_ref().unwrap().r#type, "None");
    assert_eq!(
        updates(&r),
        DesiredUpdates {
            ignore: 1,
            ..DesiredUpdates::default()
        }
    );
}

// req: SCH-006 (a plan has the bound of an evaluation)
#[test]
fn a_plan_of_too_much_work_is_refused() {
    let mut n = node();
    n.attributes = Some(IndexMap::from([("long".to_string(), "x".repeat(1 << 20))]));
    let mut store = StateStore::new();
    let mut txn = store.txn(9).unwrap();
    txn.upsert_node(n);
    let state = txn.commit();
    let mut j = job(1, 50);
    j.constraints = Some(vec![ronin_structs::Constraint {
        l_target: "${attr.long}".into(),
        operand: "regexp".into(),
        r_target: r"\p{L}{3}".into(),
    }]);
    let e = plan_job(&state, &j, None, "global", NOW, &SeededRng::new(1), &ids()).unwrap_err();
    assert_eq!(e.to_string(), "evaluation takes more than 500000000 steps");
}

// req: SCH-006 (comparing the jobs counts, too: a deep job takes long)
#[test]
fn a_plan_of_a_job_that_is_long_to_compare_is_refused() {
    let mut value = Value::str("x".repeat(16 << 20).as_str());
    for _ in 0..92 {
        value = Value::Map(vec![(Value::str("a"), value)]);
    }
    let mut j = job(1, 50);
    let group = &mut j.task_groups.as_mut().unwrap()[0];
    group.tasks.as_mut().unwrap()[0].config = Some(IndexMap::from([("deep".into(), value)]));
    let state = StateStore::new().txn(9).unwrap().commit();
    let e = plan_job(&state, &j, None, "global", NOW, &SeededRng::new(1), &ids()).unwrap_err();
    assert_eq!(e.to_string(), "evaluation takes more than 500000000 steps");
}
