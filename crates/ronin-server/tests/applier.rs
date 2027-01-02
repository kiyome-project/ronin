//! The plan queue and the plan applier (spec 05 §3, STS-4, scheduler plan
//! Q36, Q37).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::assert_is_empty
)] // test-only

use std::sync::Arc;

use indexmap::IndexMap;
use ronin_server::applier::{PlanQueue, PlanResult, apply};
use ronin_server::plan_request::PlanRequest;
use ronin_state::{Snapshot, StateStore};
use ronin_structs::{
    AllocatedCpuResources, AllocatedResources, AllocatedTaskResources, Allocation, Evaluation, Job,
    Node, NodeCpuResources, NodeMemoryResources, NodeResources, RescheduleTracker,
};

fn node(id: &str, status: &str) -> Node {
    Node {
        id: id.into(),
        status: status.into(),
        node_resources: Some(Box::new(NodeResources {
            cpu: NodeCpuResources {
                cpu_shares: 1000,
                ..Default::default()
            },
            memory: NodeMemoryResources { memory_mb: 1000 },
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn alloc(id: &str, node: &str, cpu: i64) -> Allocation {
    Allocation {
        id: id.into(),
        node_id: node.into(),
        namespace: "default".into(),
        job_id: "web".into(),
        desired_status: "run".into(),
        client_status: "running".into(),
        allocated_resources: Some(Box::new(AllocatedResources {
            tasks: Some(IndexMap::from([(
                "t".to_string(),
                Some(AllocatedTaskResources {
                    cpu: AllocatedCpuResources {
                        cpu_shares: cpu,
                        ..Default::default()
                    },
                    ..Default::default()
                }),
            )])),
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn stopped(a: Allocation) -> Allocation {
    Allocation {
        desired_status: "stop".into(),
        ..a
    }
}

/// Nodes `n1` and `n2` (ready) and `n3` (down); `allocs` running.
fn state(allocs: Vec<Allocation>) -> Snapshot {
    let mut store = StateStore::new();
    let mut txn = store.txn(42).unwrap();
    txn.upsert_node(node("n1", "ready"));
    txn.upsert_node(node("n2", "ready"));
    txn.upsert_node(node("n3", "down"));
    for a in allocs {
        txn.upsert_alloc(a);
    }
    txn.commit()
}

fn request(upsert: Vec<Allocation>, stop: Vec<Allocation>) -> PlanRequest {
    let by_node = |list: Vec<Allocation>| {
        let mut m: IndexMap<String, Vec<Allocation>> = IndexMap::new();
        for a in list {
            m.entry(a.node_id.clone()).or_default().push(a);
        }
        m
    };
    PlanRequest {
        eval_id: "e1".into(),
        priority: 50,
        job: Some(Arc::new(Job::default())),
        snapshot_index: 40,
        upsert: by_node(upsert),
        stop: by_node(stop),
        ..PlanRequest::default()
    }
}

fn ids(m: &IndexMap<String, Vec<Allocation>>) -> Vec<&str> {
    m.values().flatten().map(|a| a.id.as_str()).collect()
}

// req: STS-4 (a plan without conflicts is committed)
#[test]
fn a_plan_that_fits_is_committed_whole() {
    let s = state(vec![alloc("a", "n1", 500)]);
    let req = request(vec![alloc("b", "n1", 400), alloc("c", "n2", 900)], vec![]);
    let r = apply(&s, req.clone());
    assert_eq!(r.committed, req);
    assert!(r.rejected.is_empty());
    assert_eq!(r.refresh_index, None);
}

// req: STS-4 (partial rejection of a plan, refresh index)
#[test]
fn a_full_node_loses_its_new_allocations() {
    let s = state(vec![alloc("a", "n1", 500)]);
    let req = request(
        vec![
            alloc("b", "n1", 400),
            alloc("c", "n1", 400),
            alloc("d", "n2", 400),
        ],
        vec![],
    );
    let r = apply(&s, req);
    assert_eq!(ids(&r.committed.upsert), ["d"]);
    assert!(!r.committed.upsert.contains_key("n1"));
    assert_eq!(r.rejected, [("n1".to_string(), "cpu".to_string())]);
    assert_eq!(r.refresh_index, Some(42));
}

// req: STS-4 (the plan's own stops free room on their node)
#[test]
fn the_plans_own_stops_free_room() {
    let s = state(vec![alloc("a", "n1", 800)]);
    let req = request(
        vec![alloc("b", "n1", 800)],
        vec![stopped(alloc("a", "n1", 800))],
    );
    let r = apply(&s, req.clone());
    assert_eq!(r.committed, req);
    assert_eq!(r.refresh_index, None);
}

// req: STS-4 (placements on nodes that are gone or down are rejected)
#[test]
fn a_node_that_is_gone_or_down_rejects() {
    let s = state(vec![]);
    let req = request(
        vec![
            alloc("b", "n3", 100),
            alloc("c", "gone", 100),
            alloc("d", "n2", 100),
        ],
        vec![],
    );
    let r = apply(&s, req);
    assert_eq!(ids(&r.committed.upsert), ["d"]);
    assert_eq!(
        r.rejected,
        [
            ("n3".to_string(), "node is not ready".to_string()),
            ("gone".to_string(), "node not found".to_string())
        ]
    );
    assert_eq!(r.refresh_index, Some(42));
}

// req: STS-4 (all_at_once plans commit whole or not at all)
#[test]
fn all_at_once_rejects_everything() {
    let s = state(vec![alloc("a", "n1", 900), alloc("x", "n2", 100)]);
    let mut req = request(
        vec![alloc("b", "n1", 400), alloc("c", "n2", 100)],
        vec![stopped(alloc("x", "n2", 100))],
    );
    req.all_at_once = true;
    let r = apply(&s, req);
    assert!(r.committed.upsert.is_empty());
    assert!(r.committed.stop.is_empty());
    assert_eq!(r.rejected, [("n1".to_string(), "cpu".to_string())]);
    assert_eq!(r.refresh_index, Some(42));
}

// req: STS-4 (updates of allocations that vanished are skipped)
#[test]
fn stops_and_updates_of_vanished_allocations_are_skipped() {
    let s = state(vec![Allocation {
        create_index: 5,
        ..alloc("a", "n1", 100)
    }]);
    // "gone" was garbage collected after the snapshot; "a" is updated in
    // place on a node that is now down: no new room is needed.
    let mut moved = alloc("a", "n3", 100);
    moved.modify_time = 7;
    // Committed allocations carry their create index; new ones have none.
    moved.create_index = 5;
    let req = request(vec![moved.clone()], vec![stopped(alloc("gone", "n2", 100))]);
    let r = apply(&s, req);
    assert!(r.committed.stop.is_empty());
    assert_eq!(ids(&r.committed.upsert), ["a"]);
    assert!(r.rejected.is_empty());
    assert_eq!(r.refresh_index, None);
}

fn result_of(r: &PlanResult) -> Vec<&str> {
    ids(&r.committed.upsert)
}

// req: spec 05 §3 (the plan queue orders by priority)
#[test]
fn the_queue_serves_priority_then_arrival() {
    let mut q = PlanQueue::default();
    let with = |id: &str, priority| PlanRequest {
        eval_id: id.into(),
        priority,
        ..PlanRequest::default()
    };
    let t1 = q.push(with("low", 10));
    let t2 = q.push(with("high-1", 90));
    let t3 = q.push(with("high-2", 90));
    assert_ne!(t1, t2);
    assert_eq!(q.len(), 3);
    let order: Vec<_> = std::iter::from_fn(|| q.pop())
        .map(|(t, p)| (t, p.eval_id))
        .collect();
    assert_eq!(
        order,
        [
            (t2, "high-1".to_string()),
            (t3, "high-2".to_string()),
            (t1, "low".to_string())
        ]
    );
    assert!(q.is_empty());
    q.push(with("x", 1));
    q.clear();
    assert_eq!(q.pop(), None);
    // Results name their allocations.
    let s = state(vec![]);
    let r = apply(&s, request(vec![alloc("b", "n1", 1)], vec![]));
    assert_eq!(result_of(&r), ["b"]);
}

// req: STS-4 (updates apply to the latest allocation, not the snapshot's)
#[test]
fn updates_rebase_on_the_latest_allocation() {
    let mut running = alloc("a", "n1", 100);
    running.create_index = 3;
    running.client_status = "running".into();
    let mut gone_quiet = alloc("b", "n1", 100);
    gone_quiet.create_index = 3;
    gone_quiet.desired_status = "stop".into();
    let mut done = alloc("c", "n2", 100);
    done.create_index = 3;
    done.client_status = "complete".into();
    let mut failed = alloc("f", "n2", 100);
    failed.create_index = 3;
    failed.client_status = "failed".into();
    let mut live = alloc("g", "n2", 100);
    live.create_index = 3;
    let mut kept = alloc("h", "n2", 100);
    kept.create_index = 3;
    let s = state(vec![running, gone_quiet, done, failed, live, kept]);
    // The worker's copies are older: pending on its snapshot.
    let copy = |id: &str, node: &str| {
        let mut a = alloc(id, node, 100);
        a.create_index = 3;
        a.client_status = "pending".into();
        a.modify_time = 9;
        a
    };
    let mut stop = copy("a", "n1");
    stop.desired_status = "stop".into();
    stop.desired_description = "why".into();
    let mut lost = copy("c", "n2");
    lost.desired_status = "stop".into();
    lost.client_status = "lost".into();
    let mut in_place = copy("b", "n1");
    in_place.job = Some(Arc::new(Job {
        version: 2,
        ..Job::default()
    }));
    let mut mark = copy("c", "n2");
    mark.client_status = "unknown".into();
    let mut followup = copy("f", "n2");
    followup.followup_eval_id = "f1".into();
    let mut disconnect = copy("g", "n2");
    disconnect.client_status = "unknown".into();
    let updated = copy("h", "n2");
    // Only the tracker that says that there was no place is the plan's.
    let tracker = |last: &str| {
        Some(Box::new(RescheduleTracker {
            last_reschedule: last.into(),
            ..Default::default()
        }))
    };
    followup.reschedule_tracker = tracker("no placement");
    disconnect.reschedule_tracker = tracker("ok");
    let r = apply(
        &s,
        request(
            vec![in_place, mark, followup, disconnect, updated],
            vec![stop, lost],
        ),
    );
    let a = &r.committed.stop["n1"][0];
    assert_eq!(
        (
            a.desired_status.as_str(),
            a.desired_description.as_str(),
            a.client_status.as_str(),
            a.modify_time
        ),
        ("stop", "why", "running", 9)
    );
    let c = &r.committed.stop["n2"][0];
    assert_eq!(c.client_status, "complete", "it ended meanwhile");
    // "b" was stopped meanwhile: its in-place update does not revive it.
    let upserts: Vec<&Allocation> = r.committed.upsert.values().flatten().collect();
    let ids: Vec<&str> = upserts.iter().map(|a| a.id.as_str()).collect();
    assert_eq!(ids, ["c", "f", "g", "h"]);
    // A live allocation is marked; one only updated keeps its status.
    assert_eq!(upserts[2].client_status, "unknown");
    assert_eq!(upserts[3].client_status, "running");
    // "c" completed: no longer marked unknown.
    assert_eq!(upserts[0].client_status, "complete");
    assert_eq!(upserts[1].followup_eval_id, "f1");
    assert_eq!(upserts[1].client_status, "failed");
    assert_eq!(upserts[1].reschedule_tracker, tracker("no placement"));
    assert_eq!(upserts[2].reschedule_tracker, None);
}

fn evicted(a: Allocation, by: &str) -> Allocation {
    Allocation {
        desired_status: "evict".into(),
        desired_description: "preempted".into(),
        preempted_by_allocation: by.into(),
        ..a
    }
}

fn preempting(a: Allocation, victims: &[&str]) -> Allocation {
    Allocation {
        preempted_allocations: Some(victims.iter().map(|v| (*v).to_string()).collect()),
        ..a
    }
}

// req: STS-4, SCH-003 (an eviction is committed with its link)
#[test]
fn an_eviction_keeps_its_preemptor() {
    let s = state(vec![alloc("v", "n1", 800)]);
    let req = request(
        vec![preempting(alloc("b", "n1", 800), &["v"])],
        vec![evicted(alloc("v", "n1", 800), "b")],
    );
    let r = apply(&s, req.clone());
    assert_eq!(r.committed, req);
    let v = &r.committed.stop["n1"][0];
    assert_eq!(
        (
            v.desired_status.as_str(),
            v.preempted_by_allocation.as_str()
        ),
        ("evict", "b")
    );
}

// req: STS-4, SCH-003 (a vanished victim: the node is checked without it)
#[test]
fn a_vanished_victim_rejects_the_node() {
    // The victim is gone, and another allocation took its room.
    let s = state(vec![alloc("racer", "n1", 800)]);
    let req = request(
        vec![preempting(alloc("b", "n1", 800), &["v"])],
        vec![evicted(alloc("v", "n1", 800), "b")],
    );
    let r = apply(&s, req);
    assert!(r.committed.upsert.is_empty());
    assert!(r.committed.stop.is_empty());
    assert_eq!(r.rejected, [("n1".to_string(), "cpu".to_string())]);
}

// req: STS-4, SCH-003 (no eviction without its preemptor)
#[test]
fn a_rejected_preemptor_evicts_nothing() {
    // The victim frees 500, but another 500 arrived since the plan was
    // made; `plain`'s stop on another node stays.
    let s = state(vec![
        alloc("v", "n1", 500),
        alloc("racer", "n1", 500),
        alloc("plain", "n2", 100),
    ]);
    let req = request(
        vec![preempting(alloc("b", "n1", 800), &["v"])],
        vec![
            evicted(alloc("v", "n1", 500), "b"),
            stopped(alloc("plain", "n2", 100)),
        ],
    );
    let r = apply(&s, req);
    assert!(r.committed.upsert.is_empty());
    assert_eq!(ids(&r.committed.stop), ["plain"]);
    assert_eq!(r.rejected, [("n1".to_string(), "cpu".to_string())]);
}

// req: STS-4 (a failed or migrating allocation with a place for its replacement
// waits for it, so its stop is dropped with that one; a lost one stops all the
// same, and one that migrates without a place)
#[test]
fn a_rejected_replacement_leaves_the_allocation() {
    let stored = |id: &str, client_status: &str| {
        let mut a = Allocation {
            client_status: client_status.into(),
            create_index: 3,
            ..alloc(id, "n2", 100)
        };
        // The lost one was on a node that drained.
        a.desired_transition.migrate = ["migrates", "lost", "alone"].contains(&id).then_some(true);
        a
    };
    let all = ["failed", "other", "migrates", "running", "lost", "alone"];
    let status = |id| if id == "other" { "failed" } else { id };
    let s = state(all.map(|id| stored(id, status(id))).to_vec());
    let replacing = |id: &str, node: &str| Allocation {
        previous_allocation: id.into(),
        ..alloc(&format!("new-{id}"), node, 100)
    };
    // `n3` is down.
    let place = |id| replacing(id, if id == "other" { "n1" } else { "n3" });
    let stop = |id| stopped(stored(id, status(id)));
    let placed = all.into_iter().filter(|id| *id != "alone").map(place);
    let plan = request(placed.collect(), all.map(stop).to_vec());
    let r = apply(&s, plan);
    assert_eq!(ids(&r.committed.upsert), ["new-other"]);
    assert_eq!(
        ids(&r.committed.stop),
        ["other", "running", "lost", "alone"]
    );
}

fn of_job(a: Allocation, namespace: &str, job: &str) -> Allocation {
    Allocation {
        namespace: namespace.into(),
        job_id: job.into(),
        ..a
    }
}

fn job_eval(namespace: &str, job: &str, triggered_by: &str) -> Evaluation {
    Evaluation {
        id: format!("{triggered_by}-{namespace}-{job}"),
        namespace: namespace.into(),
        job_id: job.into(),
        status: "pending".into(),
        triggered_by: triggered_by.into(),
        ..Default::default()
    }
}

// req: STS-4, SCH-003 (no preemption evaluation without an eviction)
#[test]
fn a_dropped_eviction_takes_its_evaluation_along() {
    // `b` is rejected on n1, so `v` of job "low" stays; `c` evicts `w` of
    // job "kept" on n2. Only "kept" (in its own namespace) is evaluated
    // again; other evaluations stay.
    let s = state(vec![
        of_job(alloc("v", "n1", 500), "default", "low"),
        alloc("racer", "n1", 500),
        of_job(alloc("w", "n2", 500), "default", "kept"),
    ]);
    let mut req = request(
        vec![
            preempting(alloc("b", "n1", 800), &["v"]),
            preempting(alloc("c", "n2", 800), &["w"]),
        ],
        vec![
            evicted(of_job(alloc("v", "n1", 500), "default", "low"), "b"),
            evicted(of_job(alloc("w", "n2", 500), "default", "kept"), "c"),
        ],
    );
    req.evals = vec![
        job_eval("default", "low", "preemption"),
        job_eval("default", "kept", "preemption"),
        job_eval("other", "kept", "preemption"),
        job_eval("default", "web", "alloc-failure"),
    ];
    let r = apply(&s, req);
    assert_eq!(ids(&r.committed.stop), ["w"]);
    let evals: Vec<&str> = r.committed.evals.iter().map(|e| e.id.as_str()).collect();
    assert_eq!(
        evals,
        ["preemption-default-kept", "alloc-failure-default-web"]
    );
}

// req: STS-4, SCH-003 (a victim is evicted once, by its first preemptor)
#[test]
fn a_victim_already_evicted_keeps_its_first_preemptor() {
    // Another plan evicted `v` for `a` after this plan was made: `b` still
    // fits, but neither evicts `v` again nor lists it.
    let s = state(vec![evicted(
        of_job(alloc("v", "n1", 800), "default", "low"),
        "a",
    )]);
    let mut req = request(
        vec![preempting(alloc("b", "n1", 800), &["v"])],
        vec![evicted(
            of_job(alloc("v", "n1", 800), "default", "low"),
            "b",
        )],
    );
    req.evals = vec![job_eval("default", "low", "preemption")];
    let r = apply(&s, req);
    assert!(r.rejected.is_empty());
    assert!(r.committed.stop.is_empty());
    assert!(r.committed.evals.is_empty());
    let b = &r.committed.upsert["n1"][0];
    assert_eq!((b.id.as_str(), &b.preempted_allocations), ("b", &None));
}

// req: STS-4, SCH-003 (a preemptor lists only the victims it evicts)
#[test]
fn a_preemptor_lists_only_the_victims_it_evicts() {
    // `x` was evicted for `a` meanwhile; `y` is still evicted for `b`.
    let s = state(vec![
        evicted(alloc("x", "n1", 400), "a"),
        alloc("y", "n1", 400),
    ]);
    let req = request(
        vec![preempting(alloc("b", "n1", 800), &["x", "y"])],
        vec![
            evicted(alloc("x", "n1", 400), "b"),
            evicted(alloc("y", "n1", 400), "b"),
        ],
    );
    let r = apply(&s, req);
    assert_eq!(ids(&r.committed.stop), ["y"]);
    assert_eq!(
        r.committed.upsert["n1"][0].preempted_allocations,
        Some(vec!["y".to_string()])
    );
}

// req: STS-4 (a job stopped since the plan was made gets no new
// allocations; its stops still apply)
#[test]
fn a_stopped_job_gets_no_new_allocations() {
    let mut store = StateStore::new();
    let mut txn = store.txn(42).unwrap();
    txn.upsert_node(node("n1", "ready"));
    txn.upsert_alloc(alloc("a", "n1", 100));
    txn.upsert_job(Job {
        namespace: "default".into(),
        id: "web".into(),
        stop: true,
        ..Job::default()
    });
    let s = txn.commit();
    let mut req = request(
        vec![alloc("b", "n1", 100)],
        vec![stopped(alloc("a", "n1", 100))],
    );
    req.job = Some(Arc::new(Job {
        namespace: "default".into(),
        id: "web".into(),
        ..Job::default()
    }));
    let r = apply(&s, req);
    assert!(r.committed.upsert.is_empty());
    assert_eq!(ids(&r.committed.stop), ["a"]);
    assert_eq!(
        r.rejected,
        [(
            "n1".to_string(),
            ronin_server::applier::REJECT_JOB_STOPPED.to_string()
        )]
    );
    assert_eq!(r.refresh_index, Some(42));
}

// req: STS-4 (an allocation that ended on its client while the plan was made keeps
// its end: a stop, a preemption and a mark write no client status over it)
#[test]
fn an_ended_allocation_keeps_its_end() {
    let running = Allocation {
        create_index: 3,
        ..alloc("a", "n1", 100)
    };
    let lost = Allocation {
        client_status: "lost".into(),
        ..stopped(running.clone())
    };
    let r = apply(&state(vec![running]), request(vec![], vec![lost.clone()]));
    assert_eq!(r.committed.stop["n1"], [lost]);
    for ended in ["complete", "failed", "lost"] {
        let ended = Allocation {
            client_status: ended.into(),
            create_index: 3,
            ..alloc("a", "n1", 100)
        };
        let s = state(vec![ended.clone()]);
        let says = |status: &str| Allocation {
            client_status: status.into(),
            ..ended.clone()
        };
        let evicted = Allocation {
            desired_status: "evict".into(),
            preempted_by_allocation: "p".into(),
            ..says("running")
        };
        for (upsert, stop, desired) in [
            (vec![], vec![stopped(says("lost"))], "stop"),
            (vec![], vec![evicted], "evict"),
            (vec![says("unknown")], vec![], "run"),
        ] {
            let r = apply(&s, request(upsert, stop));
            let lists = [r.committed.stop, r.committed.upsert];
            let got = lists.iter().flat_map(IndexMap::values).flatten().next();
            let got = got.unwrap();
            assert_eq!(got.client_status, ended.client_status);
            assert_eq!(got.desired_status, desired);
        }
    }
}
