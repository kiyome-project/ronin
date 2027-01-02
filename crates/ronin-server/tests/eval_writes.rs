//! What a scheduler run writes back about its evaluation (scheduler plan
//! Q34, Q35; evaluations API samples).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::assert_is_empty
)] // test-only

use indexmap::IndexMap;
use kiyome_testkit::SeqIdGen;
use ronin_scheduler::plan::{Blocked, EvalStatus, FollowUp, Outcome};
use ronin_scheduler::reconcile::Later;
use ronin_server::eval_writes::{
    EvalWrites, TRIGGER_QUEUED_ALLOCS, TRIGGER_ROLLING_UPDATE, blocked_eval, eval_writes,
    followup_evals, followup_ids, stale_blocked,
};
use ronin_structs::go::GoTime;
use ronin_structs::{AllocMetric, DesiredUpdates, Evaluation, PlanAnnotations};

const NOW: i64 = 1_700_000_000_000_000_000;
const SECOND: i64 = 1_000_000_000;

fn id(n: u128) -> String {
    uuid::Uuid::from_u128(n).to_string()
}

fn evaluation() -> Evaluation {
    Evaluation {
        id: "e1".into(),
        namespace: "default".into(),
        job_id: "web".into(),
        r#type: "service".into(),
        priority: 70,
        job_modify_index: 9,
        triggered_by: "job-register".into(),
        status: "pending".into(),
        ..Default::default()
    }
}

fn complete() -> Outcome {
    Outcome {
        status: EvalStatus::Complete,
        status_description: String::new(),
        failed_tg_allocs: IndexMap::new(),
        queued: IndexMap::from([("g".to_string(), 0)]),
        blocked: None,
        followups: vec![],
        annotations: PlanAnnotations {
            desired_tg_updates: Some(IndexMap::from([(
                "g".to_string(),
                Some(DesiredUpdates {
                    place: 1,
                    ..Default::default()
                }),
            )])),
            preempted_allocs: None,
        },
    }
}

// req: SCH-001 (a run that placed everything completes its evaluation)
#[test]
fn a_complete_run_updates_only_the_evaluation() {
    assert_eq!(blocked_eval(&evaluation(), &complete(), "b", 33, NOW), None);
    let u = &eval_writes(&evaluation(), &complete(), 33, None, None, "d1", NOW);
    assert_eq!(u.id, "e1");
    assert_eq!(u.deployment_id, "d1");
    assert_eq!(u.status, "complete");
    assert_eq!(u.status_description, "");
    assert_eq!(u.failed_tg_allocs, None);
    assert_eq!(
        u.queued_allocations,
        Some(IndexMap::from([("g".to_string(), 0)]))
    );
    assert_eq!((u.blocked_eval.as_str(), u.next_eval.as_str()), ("", ""));
    // The run's annotations, asked for or not (recorded).
    assert_eq!(u.plan_annotations.as_deref(), Some(&complete().annotations));
    assert_eq!(u.modify_time, NOW);
    assert_eq!(u.triggered_by, "job-register");
}

// req: SCH-001 (blocked evaluations, evaluations API sample)
#[test]
fn failed_placements_create_a_blocked_evaluation() {
    let metric = AllocMetric {
        nodes_evaluated: 3,
        nodes_exhausted: 3,
        ..Default::default()
    };
    let outcome = Outcome {
        failed_tg_allocs: IndexMap::from([("g".to_string(), metric.clone())]),
        queued: IndexMap::from([("g".to_string(), 2)]),
        blocked: Some(Blocked {
            class_eligibility: IndexMap::from([("v1:a".to_string(), true)]),
            escaped_computed_class: true,
        }),
        ..complete()
    };
    let b = &blocked_eval(&evaluation(), &outcome, "b1", 33, NOW).unwrap();
    let u = eval_writes(&evaluation(), &outcome, 33, Some("b1"), None, "", NOW);
    assert_eq!(b.id, "b1");
    assert_eq!(u.blocked_eval, "b1");
    assert_eq!(u.status, "complete");
    let failed = Some(IndexMap::from([("g".to_string(), Some(metric))]));
    assert_eq!(u.failed_tg_allocs, failed);
    // The blocked evaluation carries the same failed placements (recorded).
    assert_eq!(b.failed_tg_allocs, failed);
    assert_eq!(u.queued_allocations.as_ref().unwrap()["g"], 2);
    assert_eq!(b.status, "blocked");
    assert_eq!(b.triggered_by, TRIGGER_QUEUED_ALLOCS);
    assert_eq!(TRIGGER_QUEUED_ALLOCS, "queued-allocs");
    assert_eq!(
        b.status_description,
        "created to place remaining allocations"
    );
    assert_eq!(b.previous_eval, "e1");
    assert_eq!(
        b.class_eligibility,
        Some(IndexMap::from([("v1:a".to_string(), true)]))
    );
    assert!(b.escaped_computed_class);
    assert_eq!(
        (b.namespace.as_str(), b.job_id.as_str(), b.r#type.as_str()),
        ("default", "web", "service")
    );
    assert_eq!((b.priority, b.job_modify_index), (70, 9));
    assert_eq!((b.create_time, b.modify_time), (NOW, NOW));
}

// req: SCH-001 (delayed reschedules: follow-up evaluations)
#[test]
fn followups_wait_until_their_time() {
    let ids = SeqIdGen::default();
    let outcome = Outcome {
        followups: vec![
            FollowUp {
                at: NOW + 30 * SECOND,
                reason: Later::Reschedule,
                alloc_ids: vec!["a1".into()],
            },
            FollowUp {
                at: NOW + 60 * SECOND + 5,
                reason: Later::Reschedule,
                alloc_ids: vec!["a2".into(), "a3".into()],
            },
        ],
        ..complete()
    };
    let followups = followup_ids(&outcome, &ids);
    assert_eq!(
        followups,
        [
            (id(1), vec!["a1".to_string()]),
            (id(2), vec!["a2".to_string(), "a3".to_string()])
        ]
    );
    let created = followup_evals(&evaluation(), &outcome, &followups, NOW);
    assert_eq!(created.len(), 2);
    let f = &created[1];
    assert_eq!(f.id, id(2));
    assert_eq!(f.status, "pending");
    // As recorded.
    assert_eq!(f.triggered_by, "alloc-reschedule");
    assert_eq!(f.status_description, "created for delayed rescheduling");
    assert_eq!(f.previous_eval, "e1");
    assert_eq!(f.r#type, "service");
    assert_eq!(f.wait_until, GoTime::from_unix(NOW / SECOND + 60, 5));
    assert_eq!(
        created[0].wait_until,
        GoTime::from_unix(NOW / SECOND + 30, 0)
    );
    assert_eq!((f.create_time, f.modify_time), (NOW, NOW));
    // The run's evaluation names the one that its plan committed.
    let u = eval_writes(&evaluation(), &outcome, 33, None, Some("n1"), "", NOW);
    assert_eq!(u.next_eval, "n1");
    // The evaluation's own writes no longer create them.
    assert_eq!(blocked_eval(&evaluation(), &outcome, "b", 33, NOW), None);
}

// req: SCH-001 (system updates in batches, plan Q25 and Q34)
#[test]
fn system_followups_are_rolling_updates() {
    let ids = SeqIdGen::default();
    let outcome = Outcome {
        followups: vec![FollowUp {
            at: NOW + 30 * SECOND,
            reason: Later::RollingUpdate,
            alloc_ids: vec!["a1".into()],
        }],
        ..complete()
    };
    let followups = followup_ids(&outcome, &ids);
    let created = followup_evals(&evaluation(), &outcome, &followups, NOW);
    assert_eq!(created[0].triggered_by, TRIGGER_ROLLING_UPDATE);
    assert_eq!(created[0].status_description, "");
    assert_eq!(TRIGGER_ROLLING_UPDATE, "rolling-update");
}

// req: SCH-001 (blocked evaluations wait for changes after their snapshot)
#[test]
fn writes_carry_the_snapshot_index() {
    let outcome = Outcome {
        blocked: Some(Blocked {
            class_eligibility: IndexMap::new(),
            escaped_computed_class: false,
        }),
        ..complete()
    };
    let u = eval_writes(&evaluation(), &outcome, 33, Some("b"), None, "", NOW);
    assert_eq!(u.snapshot_index, 33);
    let b = blocked_eval(&evaluation(), &outcome, "b", 33, NOW).unwrap();
    assert_eq!(b.snapshot_index, 33);
}

// req: SCH-001 (a write names the run's evaluation: the update's, else
// what its blocked evaluation follows; Q117)
#[test]
fn writes_name_their_evaluation() {
    let blocked = Evaluation {
        previous_eval: "e1".into(),
        ..Default::default()
    };
    let alone = EvalWrites {
        update: None,
        create: vec![blocked.clone()],
    };
    assert_eq!(alone.eval_id(), Some("e1"));
    let both = EvalWrites {
        update: Some(Evaluation {
            id: "e2".into(),
            ..Default::default()
        }),
        create: vec![blocked],
    };
    assert_eq!(both.eval_id(), Some("e2"));
    assert_eq!(EvalWrites::default().eval_id(), None);
}

// req: SCH-003 (preempted jobs are evaluated again, plan Q50)
#[test]
fn victim_jobs_get_an_evaluation() {
    use ronin_scheduler::plan::{Plan, PlannedAlloc};
    use ronin_scheduler::reconcile::Place;
    use ronin_scheduler::score::Scores;
    use ronin_scheduler::select::Placement;
    use ronin_server::eval_writes::{TRIGGER_PREEMPTION, preemption_evals};
    use ronin_structs::{Allocation, Job};

    let low = Job {
        id: "low".into(),
        namespace: "batchy".into(),
        r#type: "batch".into(),
        priority: 20,
        job_modify_index: 4,
        ..Default::default()
    };
    let victim = |id: &str, job: &str| Allocation {
        id: id.into(),
        namespace: "batchy".into(),
        job_id: job.into(),
        node_id: "n1".into(),
        desired_status: "run".into(),
        client_status: "running".into(),
        ..Default::default()
    };
    let mut store = ronin_state::StateStore::new();
    let mut txn = store.txn(5).unwrap();
    txn.upsert_job(low);
    txn.upsert_alloc(victim("v1", "low"));
    txn.upsert_alloc(victim("v2", "low"));
    // Its job is gone: nothing to evaluate.
    txn.upsert_alloc(victim("v3", "purged"));
    let s = txn.commit();
    let placing = |preempted: &[&str]| PlannedAlloc {
        place: Place {
            group: "g".into(),
            name: "web.g[0]".into(),
            index: 0,
            canary: false,
            previous: None,
            reschedule: false,
            node: None,
        },
        placement: Placement {
            node_id: "n1".into(),
            cpu_mhz: 0,
            memory_mb: 0,
            disk_mb: 0,
            cores: vec![],
            memory_max_mb: 0,
            ports: vec![],
            devices: vec![],
            scores: Scores::default(),
            preempted: preempted.iter().map(|s| (*s).to_string()).collect(),
        },
        metric: AllocMetric::default(),
        in_deployment: false,
    };
    let plan = Plan {
        place: vec![
            placing(&["v1", "v3"]),
            placing(&["v2", "gone"]),
            placing(&[]),
        ],
        ..Plan::default()
    };
    let evals = preemption_evals(&plan, &s, &SeqIdGen::default(), NOW);
    assert_eq!(
        evals,
        vec![Evaluation {
            id: id(1),
            namespace: "batchy".into(),
            job_id: "low".into(),
            r#type: "batch".into(),
            priority: 20,
            job_modify_index: 4,
            status: "pending".into(),
            triggered_by: TRIGGER_PREEMPTION.into(),
            create_time: NOW,
            modify_time: NOW,
            ..Default::default()
        }]
    );
    assert_eq!(TRIGGER_PREEMPTION, "preemption");
    assert!(preemption_evals(&Plan::default(), &s, &SeqIdGen::default(), NOW).is_empty());
}

// req: SCH-001 (a run that placed everything cancels its job's blocked
// evaluations, and the one an earlier attempt wrote, naming itself; Q117,
// recorded `events.json` index 30)
#[test]
fn a_successful_run_cancels_its_jobs_blocked_evaluations() {
    let of = |id: &str, job: &str, status: &str| Evaluation {
        id: id.into(),
        job_id: job.into(),
        status: status.into(),
        status_description: "created to place remaining allocations".into(),
        snapshot_index: 4,
        ..evaluation()
    };
    let mut store = ronin_state::StateStore::new();
    let mut txn = store.txn(5).unwrap();
    for e in [
        of("b-old", "web", "blocked"),
        of("p", "web", "pending"),
        of("done", "web", "canceled"),
        of("x", "other", "blocked"),
        // The run's own evaluation, released from blocked.
        of("e1", "web", "blocked"),
    ] {
        txn.upsert_eval(e);
    }
    let state = txn.commit();
    let run = of("e1", "web", "blocked");
    let own = of("b-own", "web", "blocked");
    let got = stale_blocked(&state, &run, Some(&own), NOW);
    let ids: Vec<&str> = got.iter().map(|e| e.id.as_str()).collect();
    assert_eq!(ids, ["b-old", "b-own"]);
    for e in &got {
        assert_eq!(
            (
                e.status.as_str(),
                e.status_description.as_str(),
                e.modify_time,
                e.snapshot_index
            ),
            ("canceled", "evaluation \"e1\" successful", NOW, 4)
        );
    }
    // One that waits because its plans were refused (recorded, `back-*`).
    let refused = Evaluation {
        triggered_by: "max-plan-attempts".into(),
        ..own
    };
    let got = stale_blocked(&state, &run, Some(&refused), NOW);
    let why = "canceled after more recent eval was processed";
    assert_eq!(got.last().unwrap().status_description, why);
    // The earlier attempt's, once the state has it, is canceled once.
    let got = stale_blocked(&state, &run, Some(&of("b-old", "web", "blocked")), NOW);
    let ids: Vec<&str> = got.iter().map(|e| e.id.as_str()).collect();
    assert_eq!(ids, ["b-old"]);
    assert!(stale_blocked(&state, &of("e1", "none", "pending"), None, NOW).is_empty());
}
