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
    AllocatedCpuResources, AllocatedResources, AllocatedTaskResources, Allocation, Constraint,
    Evaluation, Job, Node, NodeCpuResources, NodeMemoryResources, NodeResources, RescheduleTracker,
    TaskGroup,
};

fn node(id: &str, status: &str) -> Node {
    Node {
        id: id.into(),
        status: status.into(),
        scheduling_eligibility: "eligible".into(),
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

// req: STS-4 (all_at_once plans place whole or not at all: then what would be replaced
// runs on. What nothing replaces is stopped, and a mark is written, all the same)
#[test]
fn all_at_once_places_all_or_nothing() {
    let old = |id: &str| Allocation {
        create_index: 3,
        ..alloc(id, "n2", 100)
    };
    let s = state(vec![alloc("a", "n1", 900), old("x"), old("y"), old("z")]);
    let mut req = request(
        vec![alloc("b", "n1", 400), replacing("x", "n2", 100), old("z")],
        vec![stopped(old("x")), stopped(old("y"))],
    );
    req.all_at_once = true;
    req.evals = vec![job_eval("default", "web", "alloc-reschedule")];
    let r = apply(&s, req.clone());
    assert_eq!(ids(&r.committed.upsert), ["z"]);
    assert_eq!(ids(&r.committed.stop), ["y"]);
    assert_eq!(r.committed.evals.len(), 1);
    assert_eq!(r.rejected, [("n1".to_string(), "cpu".to_string())]);
    assert_eq!(r.refresh_index, Some(42));

    // Without the one that has no room, all of it applies.
    req.upsert.shift_remove("n1");
    let r = apply(&s, req);
    assert!(r.rejected.is_empty());
    assert_eq!(ids(&r.committed.upsert), ["new-x", "z"]);
    assert_eq!(ids(&r.committed.stop), ["x", "y"]);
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
    // "b" was stopped meanwhile: its in-place update does not revive it. "c" completed:
    // it is not marked unknown.
    let upserts: Vec<&Allocation> = r.committed.upsert.values().flatten().collect();
    let ids: Vec<&str> = upserts.iter().map(|a| a.id.as_str()).collect();
    assert_eq!(ids, ["f", "g", "h"]);
    // A live allocation is marked; one only updated keeps its status.
    assert_eq!(upserts[1].client_status, "unknown");
    assert_eq!(upserts[2].client_status, "running");
    assert_eq!(upserts[0].followup_eval_id, "f1");
    assert_eq!(upserts[0].client_status, "failed");
    assert_eq!(upserts[0].reschedule_tracker, tracker("no placement"));
    assert_eq!(upserts[1].reschedule_tracker, None);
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

fn replacing(id: &str, node: &str, cpu: i64) -> Allocation {
    Allocation {
        previous_allocation: id.into(),
        ..alloc(&format!("new-{id}"), node, cpu)
    }
}

// req: STS-4 (an allocation with a place for its replacement waits for it: if that one
// is refused it is not stopped, whatever it is replaced for; one that is lost with its
// node stops all the same, and so does one without a replacement)
#[test]
fn a_rejected_replacement_leaves_the_allocation() {
    // The node, and what its client and the plan say of each.
    let all = [
        ("failed", "n2", "failed", "failed"),
        ("other", "n2", "failed", "failed"),
        ("updated", "n2", "running", "running"),
        ("late", "away", "unknown", "lost"),
        ("lost", "n3", "running", "lost"),
        ("purged", "gone", "running", "lost"),
        ("alone", "n2", "running", "running"),
    ];
    let stored = |id: &str, node: &str, client_status: &str| Allocation {
        client_status: client_status.into(),
        create_index: 3,
        ..alloc(id, node, 100)
    };
    let mut store = StateStore::new();
    let mut txn = store.txn(42).unwrap();
    for (id, status) in [
        ("n1", "ready"),
        ("n2", "ready"),
        ("n3", "down"),
        ("away", "disconnected"),
    ] {
        txn.upsert_node(node(id, status));
    }
    for (id, node, is, _) in all {
        txn.upsert_alloc(stored(id, node, is));
    }
    let s = txn.commit();
    let placed = all.iter().filter(|(id, ..)| *id != "alone");
    let placed =
        placed.map(|(id, ..)| replacing(id, if *id == "other" { "n1" } else { "n3" }, 100));
    let stop = all.map(|(id, node, _, says)| stopped(stored(id, node, says)));
    let r = apply(&s, request(placed.collect(), stop.to_vec()));
    assert_eq!(ids(&r.committed.upsert), ["new-other"]);
    assert_eq!(ids(&r.committed.stop), ["other", "alone", "lost", "purged"]);
}

// req: STS-4 (a stop that is dropped leaves its node's room taken for the same plan, in
// whatever order the nodes are looked at, and also if that refuses another one)
#[test]
fn a_dropped_stop_keeps_its_room() {
    // `b` moves from n2 to the room of `a` on n1, `a` to n3, and `c` to that of `b`.
    let s = |n3| {
        let mut store = StateStore::new();
        let mut txn = store.txn(42).unwrap();
        for (id, status) in [("n1", "ready"), ("n2", "ready"), ("n3", n3)] {
            txn.upsert_node(node(id, status));
        }
        txn.upsert_alloc(alloc("a", "n1", 800));
        txn.upsert_alloc(alloc("b", "n2", 800));
        txn.commit()
    };
    let moves = [
        replacing("a", "n3", 800),
        replacing("b", "n1", 800),
        alloc("c", "n2", 800),
    ];
    for order in [[0, 1, 2], [2, 1, 0], [1, 0, 2], [1, 2, 0]] {
        let placed = order.map(|i| moves[i].clone()).to_vec();
        let stops = [("a", "n1"), ("b", "n2")].map(|(id, node)| stopped(alloc(id, node, 800)));
        let plan = request(placed, stops.to_vec());
        let r = apply(&s("down"), plan.clone());
        assert!(r.committed.is_empty(), "{order:?}: {:?}", r.committed);
        let mut why = r.rejected;
        why.sort();
        let want = [("n1", "cpu"), ("n2", "cpu"), ("n3", "node is not ready")];
        assert_eq!(why, want.map(|(n, w)| (n.to_owned(), w.to_owned())));
        assert!(apply(&s("ready"), plan).rejected.is_empty());
    }
}

// req: STS-4, SCH-001 (ronin's own: if an allocation stays that a `distinct_*`
// constraint counts, no new one of its job comes that may break the constraint)
#[test]
fn a_dropped_stop_keeps_its_distinct_slot() {
    let distinct = |operand: &str, value: &str| Constraint {
        l_target: "${meta.rack}".into(),
        operand: operand.into(),
        r_target: value.into(),
    };
    let (hosts, property) = (
        distinct("distinct_hosts", "true"),
        distinct("distinct_property", "1"),
    );
    let off = distinct("distinct_hosts", "false");
    let in_group = |a: Allocation, group: &str| Allocation {
        task_group: group.into(),
        ..a
    };
    // `a` on n1 is to move to n3, which is down. `b` takes the node of `a`, `c` another
    // one; `b` is of another group, `c` of the same.
    let s = state(vec![in_group(alloc("a", "n1", 100), "g")]);
    let plan = |job: Vec<Constraint>, group: Vec<Constraint>| PlanRequest {
        job: Some(Arc::new(Job {
            constraints: Some(job),
            task_groups: Some(vec![
                TaskGroup {
                    name: "g".into(),
                    constraints: Some(group),
                    ..TaskGroup::default()
                },
                TaskGroup {
                    name: "other".into(),
                    ..TaskGroup::default()
                },
            ]),
            namespace: "default".into(),
            id: "web".into(),
            ..Job::default()
        })),
        ..request(
            vec![
                in_group(replacing("a", "n3", 100), "g"),
                in_group(alloc("c", "n2", 100), "g"),
                in_group(alloc("b", "n1", 100), "other"),
            ],
            vec![stopped(in_group(alloc("a", "n1", 100), "g"))],
        )
    };
    for (what, job, group, left) in [
        ("none", vec![], vec![off.clone()], vec!["c", "b"]),
        ("hosts of the job", vec![hosts.clone()], vec![], vec!["c"]),
        ("hosts of the group", vec![], vec![hosts], vec!["c", "b"]),
        (
            "property of the job",
            vec![property.clone()],
            vec![],
            vec![],
        ),
        ("property of the group", vec![], vec![property], vec!["b"]),
        ("off", vec![off], vec![], vec!["c", "b"]),
    ] {
        let r = apply(&s, plan(job, group));
        assert_eq!(ids(&r.committed.upsert), left, "{what}");
        assert!(r.committed.stop.is_empty(), "{what}");
        assert_eq!(r.rejected.len(), 3 - left.len(), "{what}");
    }
    // One that has ended is not counted, also if it stays.
    let mut ended = in_group(alloc("a", "n1", 100), "g");
    ended.client_status = "failed".into();
    for (operand, value) in [("distinct_hosts", "true"), ("distinct_property", "1")] {
        let plan = plan(vec![distinct(operand, value)], vec![]);
        let r = apply(&state(vec![ended.clone()]), plan);
        assert_eq!(ids(&r.committed.upsert), ["c", "b"], "{operand}");
        assert!(r.committed.stop.is_empty(), "{operand}");
    }
    // Two of the group on one host.
    let mut same = plan(vec![], vec![distinct("distinct_hosts", "")]);
    same.upsert = [in_group(alloc("d", "n1", 100), "g")]
        .into_iter()
        .chain(same.upsert.shift_remove("n3").unwrap())
        .map(|a| (a.node_id.clone(), vec![a]))
        .collect();
    let r = apply(&s, same);
    assert!(r.committed.upsert.is_empty());
    let why = "a distinct constraint still counts an allocation that stays";
    assert_eq!(r.rejected[1], ("n1".to_owned(), why.to_owned()));
}

// req: STS-4 (nothing new comes to a node that takes no new work any more; what is there
// is updated, marked and stopped)
#[test]
fn a_node_that_is_ineligible_or_drains_rejects() {
    let mut store = StateStore::new();
    let mut txn = store.txn(42).unwrap();
    txn.upsert_node(Node {
        scheduling_eligibility: "ineligible".into(),
        ..node("closed", "ready")
    });
    txn.upsert_node(Node {
        drain_strategy: Some(Box::default()),
        ..node("drains", "ready")
    });
    let of = |id: &str, node: &str| Allocation {
        create_index: 3,
        ..alloc(id, node, 100)
    };
    for a in [of("a", "closed"), of("b", "drains"), of("c", "drains")] {
        txn.upsert_alloc(a);
    }
    let s = txn.commit();
    let marked = Allocation {
        client_status: "unknown".into(),
        ..of("b", "drains")
    };
    let placed = vec![
        alloc("x", "closed", 100),
        of("a", "closed"),
        alloc("y", "drains", 100),
        marked,
    ];
    let r = apply(&s, request(placed, vec![stopped(of("c", "drains"))]));
    assert_eq!(ids(&r.committed.upsert), ["a", "b"]);
    assert_eq!(ids(&r.committed.stop), ["c"]);
    let why = |n: &str| (n.to_owned(), "node takes no new allocations".to_owned());
    assert_eq!(r.rejected, ["closed", "drains"].map(why));
}

// req: STS-4, SCH-001 (an allocation of a job that runs to its end, and that ended while
// the plan to stop it was made, stays done: nothing runs it again)
#[test]
fn one_that_ended_by_itself_stays_done() {
    let job = |kind: &str, version| {
        Some(Arc::new(Job {
            namespace: "default".into(),
            id: "web".into(),
            r#type: kind.into(),
            version,
            ..Job::default()
        }))
    };
    for (kind, ended, version, stays) in [
        ("sysbatch", "complete", 1, true),
        ("sysbatch", "failed", 1, true),
        // The new version is to run there.
        ("sysbatch", "complete", 0, false),
        ("batch", "complete", 1, true),
        ("batch", "complete", 0, true),
        ("batch", "failed", 1, true),
        ("batch", "failed", 0, false),
        ("sysbatch", "running", 1, false),
        ("service", "complete", 1, false),
    ] {
        let was = Allocation {
            create_index: 3,
            job: job(kind, version),
            ..alloc("a", "n1", 800)
        };
        let is = Allocation {
            client_status: ended.into(),
            ..was.clone()
        };
        let s = state(vec![is.clone()]);
        for says in ["running", "lost"] {
            let stop = Allocation {
                client_status: says.into(),
                ..stopped(was.clone())
            };
            let mut plan = request(vec![replacing("a", "n1", 800)], vec![stop]);
            plan.job = job(kind, 1);
            let r = apply(&s, plan);
            assert!(r.rejected.is_empty());
            let case = format!("{kind} {ended} {version} {says}");
            assert_eq!(r.committed.upsert.is_empty(), stays, "{case}");
            assert_eq!(r.committed.stop.is_empty(), stays, "{case}");
        }
        // One that had ended when the plan was made is stopped as planned.
        let mut plan = request(vec![], vec![stopped(is)]);
        plan.job = job(kind, 1);
        assert_eq!(ids(&apply(&s, plan).committed.stop), ["a"]);
    }
}

// req: STS-4, SCH-003 (a victim that ended by itself is not evicted, so its job is not
// evaluated to run it again)
#[test]
fn a_victim_that_ended_stays_done() {
    let done = Job {
        namespace: "default".into(),
        id: "done".into(),
        r#type: "batch".into(),
        ..Job::default()
    };
    let mut store = StateStore::new();
    let mut txn = store.txn(42).unwrap();
    txn.upsert_node(node("n1", "ready"));
    let v = of_job(alloc("v", "n1", 800), "default", "done");
    txn.upsert_alloc(Allocation {
        client_status: "complete".into(),
        job: Some(Arc::new(done.clone())),
        ..v.clone()
    });
    txn.upsert_job(done);
    let s = txn.commit();
    let mut plan = request(
        vec![preempting(alloc("b", "n1", 800), &["v"])],
        vec![evicted(v, "b")],
    );
    plan.evals = vec![job_eval("default", "done", "preemption")];
    let r = apply(&s, plan);
    assert!(r.committed.stop.is_empty() && r.committed.evals.is_empty());
    let b = &r.committed.upsert["n1"][0];
    assert_eq!((b.id.as_str(), &b.preempted_allocations), ("b", &None));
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
// its end: a stop and a preemption write no client status over it, and a mark is left
// out with the evaluation that it names)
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
        let marked = Allocation {
            followup_eval_id: "end".into(),
            ..says("unknown")
        };
        assert!(
            apply(&s, request(vec![marked], vec![]))
                .committed
                .is_empty()
        );
        for (stop, desired) in [(stopped(says("lost")), "stop"), (evicted, "evict")] {
            let r = apply(&s, request(vec![], vec![stop]));
            let got = &r.committed.stop["n1"][0];
            assert_eq!(got.client_status, ended.client_status);
            assert_eq!(got.desired_status, desired);
        }
    }
}
