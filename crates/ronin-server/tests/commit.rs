//! The commit layer: what a write does to the state (spec 05 §2, STS-4;
//! jobs HTTP API plan Q23, Task 18).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::assert_is_empty
)] // test-only

use std::sync::Arc;

use indexmap::IndexMap;
use kiyome_core::Env;
use kiyome_testkit::{FakeClock, SeededRng, SeqIdGen};
use ronin_server::applier::PlanResult;
use ronin_server::commit::{
    Applied, DESC_DEPLOYMENT_CANCELLED, DESC_DEPLOYMENT_JOB_STOPPED, EVAL_CANCELED, EVAL_FAILED,
    Write, apply, report, writes_of,
};
use ronin_server::eval_writes::EvalWrites;
use ronin_server::plan_request::PlanRequest;
use ronin_server::{Leader, LeaderConfig, Outbox};
use ronin_state::StateStore;
use ronin_structs::{Allocation, Deployment, DesiredTransition, Evaluation, Job};

const NOW: i64 = 1_767_225_600_000_000_000;

fn job() -> Job {
    Job {
        id: "web".into(),
        namespace: "default".into(),
        r#type: "service".into(),
        priority: 50,
        ..Default::default()
    }
}

fn alloc(id: &str, create: u64) -> Allocation {
    Allocation {
        id: id.into(),
        namespace: "default".into(),
        job_id: "web".into(),
        node_id: "n1".into(),
        task_group: "g".into(),
        desired_status: "run".into(),
        client_status: "pending".into(),
        job: Some(Arc::new(job())),
        create_index: create,
        modify_index: create,
        alloc_modify_index: create,
        ..Default::default()
    }
}

fn eval(id: &str, status: &str, create: u64) -> Evaluation {
    Evaluation {
        id: id.into(),
        namespace: "default".into(),
        job_id: "web".into(),
        r#type: "service".into(),
        priority: 50,
        status: status.into(),
        create_index: create,
        modify_index: create,
        ..Default::default()
    }
}

/// A store at index 3 with the job, a running allocation `a0`, an
/// evaluation `e1` and a deployment `d0`.
fn store() -> StateStore {
    let mut store = StateStore::new();
    let mut txn = store.txn(3).unwrap();
    txn.upsert_job(job());
    txn.upsert_alloc(Allocation {
        client_status: "running".into(),
        ..alloc("a0", 3)
    });
    txn.upsert_eval(eval("e1", "pending", 3));
    txn.upsert_deployment(Deployment {
        id: "d0".into(),
        namespace: "default".into(),
        job_id: "web".into(),
        status: "running".into(),
        create_index: 3,
        modify_index: 3,
        ..Default::default()
    });
    txn.commit();
    store
}

fn by_node(list: Vec<Allocation>) -> IndexMap<String, Vec<Allocation>> {
    IndexMap::from([("n1".to_string(), list)])
}

fn commit(store: &mut StateStore, write: Write) -> Applied {
    let mut txn = store.txn(10).unwrap();
    let applied = apply(&mut txn, write, NOW).unwrap();
    txn.commit();
    applied
}

fn ticket() -> ronin_server::applier::Ticket {
    let mut queue = ronin_server::applier::PlanQueue::default();
    queue.ticket()
}

// req: STS-4 (a committed plan carries its evaluation as the state has
// it, at the plan's index, without reporting it; Q117, recorded
// `events.json` index 4)
#[test]
fn a_plan_rewrites_its_evaluation() {
    let mut store = store();
    let result = PlanResult {
        committed: PlanRequest {
            eval_id: "e1".into(),
            deployment: Some(Deployment {
                id: "d1".into(),
                namespace: "default".into(),
                job_id: "web".into(),
                status: "running".into(),
                ..Default::default()
            }),
            ..Default::default()
        },
        ..Default::default()
    };
    let applied = commit(&mut store, Write::Plan(ticket(), result));
    let s = store.reader().snapshot();
    let e1 = s.eval("e1").unwrap();
    assert_eq!(
        e1.as_ref(),
        &Evaluation {
            modify_index: 10,
            ..eval("e1", "pending", 3)
        }
    );
    assert!(applied.evals.is_empty(), "{:?}", applied.evals);
    // An evaluation the state does not have is not written.
    let result = PlanResult {
        committed: PlanRequest {
            eval_id: "nope".into(),
            evals: vec![eval("f1", "pending", 0)],
            ..Default::default()
        },
        ..Default::default()
    };
    let mut txn = store.txn(11).unwrap();
    apply(&mut txn, Write::Plan(ticket(), result), NOW).unwrap();
    txn.commit();
    assert!(store.reader().snapshot().eval("nope").is_none());
}

// req: STS-4 (a committed plan places, stops and writes its deployment and
// evaluations, each stamped with the write's index)
#[test]
fn a_plan_places_and_stops() {
    let mut store = store();
    let stopped = Allocation {
        desired_status: "stop".into(),
        desired_description: "alloc not needed".into(),
        ..alloc("a0", 3)
    };
    let in_place = Allocation {
        id: "a2".into(),
        ..alloc("a2", 0)
    };
    let mut txn = store.txn(5).unwrap();
    txn.upsert_alloc(alloc("a2", 5));
    txn.commit();
    let result = PlanResult {
        committed: PlanRequest {
            upsert: by_node(vec![
                alloc("a1", 0),
                Allocation {
                    create_index: 5,
                    ..in_place
                },
            ]),
            stop: by_node(vec![stopped]),
            deployment: Some(Deployment {
                id: "d1".into(),
                namespace: "default".into(),
                job_id: "web".into(),
                status: "running".into(),
                ..Default::default()
            }),
            cancel_deployment: Some("d0".into()),
            evals: vec![eval("f1", "pending", 0)],
            ..Default::default()
        },
        ..Default::default()
    };
    let t = ticket();
    let applied = commit(&mut store, Write::Plan(t, result));
    let s = store.reader().snapshot();
    let a1 = s.alloc("a1").unwrap();
    assert_eq!(
        (a1.create_index, a1.modify_index, a1.alloc_modify_index),
        (10, 10, 10)
    );
    let a0 = s.alloc("a0").unwrap();
    assert_eq!(a0.desired_status, "stop");
    assert_eq!(
        (a0.create_index, a0.modify_index, a0.alloc_modify_index),
        (3, 10, 10)
    );
    let a2 = s.alloc("a2").unwrap();
    assert_eq!(
        (a2.create_index, a2.modify_index, a2.alloc_modify_index),
        (5, 10, 5),
        "in an old entry an in-place update keeps its AllocModifyIndex"
    );
    let d1 = s.deployment("d1").unwrap();
    assert_eq!((d1.create_index, d1.modify_index), (10, 10));
    let d0 = s.deployment("d0").unwrap();
    assert_eq!(
        (
            d0.status.as_str(),
            d0.status_description.as_str(),
            d0.modify_index
        ),
        ("cancelled", DESC_DEPLOYMENT_CANCELLED, 10)
    );
    let f1 = s.eval("f1").unwrap();
    assert_eq!((f1.create_index, f1.modify_index), (10, 10));
    assert_eq!(applied.tickets, [t]);
    assert_eq!(applied.evals.len(), 1);
    assert_eq!(s.index(), 10);
}

// req: STS-4 (a deployment cancelled because its job is stopped or gone
// says so, as recorded in `events.toml` step `from-stop` and
// `snapshot.toml`; jobs HTTP API Task 89)
#[test]
fn a_stopped_jobs_deployment_is_cancelled_as_stopped() {
    for stop in [true, false] {
        let mut store = store();
        let mut txn = store.txn(5).unwrap();
        if stop {
            txn.upsert_job(Arc::new(Job {
                stop: true,
                ..job()
            }));
        } else {
            txn.delete_job("default", "web");
        }
        txn.commit();
        let result = PlanResult {
            committed: PlanRequest {
                cancel_deployment: Some("d0".into()),
                ..Default::default()
            },
            ..Default::default()
        };
        commit(&mut store, Write::Plan(ticket(), result));
        let d0 = store.reader().snapshot().deployment("d0").unwrap().clone();
        assert_eq!(
            (d0.status.as_str(), d0.status_description.as_str()),
            ("cancelled", DESC_DEPLOYMENT_JOB_STOPPED),
            "stopped: {stop}"
        );
    }
}

// req: STS-4 (a desired transition is a desired change)
#[test]
fn a_desired_transition_moves_alloc_modify_index() {
    let mut store = store();
    commit(
        &mut store,
        Write::StopAlloc {
            alloc_id: "a0".into(),
            eval_id: "s1".into(),
        },
    );
    let a0 = store.reader().snapshot().alloc("a0").unwrap().clone();
    assert_eq!(a0.alloc_modify_index, 10);
}

// req: STS-4 (evaluation writes update one and create others; the
// created ones first, as recorded: events.json index 30, plan Q117)
#[test]
fn eval_writes_update_and_create() {
    let mut store = store();
    let writes = EvalWrites {
        update: Some(Evaluation {
            create_index: 0,
            ..eval("e1", "complete", 3)
        }),
        create: vec![eval("b1", "blocked", 0)],
    };
    let t = ticket();
    let applied = commit(&mut store, Write::Evals(t, writes));
    let s = store.reader().snapshot();
    let e1 = s.eval("e1").unwrap();
    assert_eq!(
        (e1.status.as_str(), e1.create_index, e1.modify_index),
        ("complete", 3, 10)
    );
    let b1 = s.eval("b1").unwrap();
    assert_eq!((b1.create_index, b1.modify_index), (10, 10));
    assert_eq!(applied.tickets, [t]);
    let ids: Vec<&str> = applied.evals.iter().map(|e| e.id.as_str()).collect();
    assert_eq!(ids, ["b1", "e1"]);
}

// req: STS-4 (canceled and failed evaluations)
#[test]
fn cancel_and_failed_write_their_status() {
    let mut store = store();
    let e = Arc::new(eval("e1", "blocked", 3));
    let applied = commit(&mut store, Write::Cancel(vec![Arc::clone(&e)]));
    let s = store.reader().snapshot();
    let e1 = s.eval("e1").unwrap();
    assert_eq!(
        (e1.status.as_str(), e1.modify_index, e1.modify_time),
        (EVAL_CANCELED, 10, NOW)
    );
    assert_eq!(applied.evals.len(), 1);
    // A replaced blocked evaluation says so (events.json, index 11).
    assert_eq!(
        e1.status_description,
        "existing blocked evaluation exists for job \"web\""
    );
    // A failed one keeps its description.
    let e = Arc::new(Evaluation {
        status_description: "kept".into(),
        ..eval("e2", "pending", 3)
    });
    let mut txn = store.txn(11).unwrap();
    txn.upsert_eval(e.as_ref().clone());
    apply(&mut txn, Write::Failed(vec![e]), NOW).unwrap();
    txn.commit();
    let e2 = store.reader().snapshot().eval("e2").unwrap().clone();
    assert_eq!(
        (
            e2.status.as_str(),
            e2.modify_index,
            e2.status_description.as_str()
        ),
        (EVAL_FAILED, 11, "kept")
    );
}

// req: STS-4 (an evaluation canceled twice, once by its replacement and
// once by a run's completion, keeps the first cancel: its description
// and a single write; plan Q117)
#[test]
fn a_second_cancel_of_an_ended_evaluation_is_skipped() {
    let mut store = store();
    let successful = "evaluation \"e1\" successful";
    let mut txn = store.txn(4).unwrap();
    txn.upsert_eval(Evaluation {
        status_description: successful.into(),
        ..eval("b1", EVAL_CANCELED, 4)
    });
    txn.upsert_eval(eval("b2", "blocked", 4));
    txn.commit();
    // The replacement's cancel comes second: b1 is skipped, b2 written.
    let applied = commit(
        &mut store,
        Write::Cancel(vec![
            Arc::new(eval("b1", "blocked", 4)),
            Arc::new(eval("b2", "blocked", 4)),
        ]),
    );
    let ids: Vec<&str> = applied.evals.iter().map(|e| e.id.as_str()).collect();
    assert_eq!(ids, ["b2"]);
    let s = store.reader().snapshot();
    let b1 = s.eval("b1").unwrap();
    assert_eq!(
        (b1.modify_index, b1.status_description.as_str()),
        (4, successful)
    );
    // The run's cancel comes second: b2 keeps the duplicate text, the
    // run's own evaluation and a blocked one it creates are written.
    let mut txn = store.txn(11).unwrap();
    let applied = apply(
        &mut txn,
        Write::Evals(
            ticket(),
            EvalWrites {
                update: Some(eval("e1", "complete", 3)),
                create: vec![
                    Evaluation {
                        status_description: successful.into(),
                        ..eval("b2", EVAL_CANCELED, 4)
                    },
                    eval("b3", "blocked", 0),
                ],
            },
        ),
        NOW,
    )
    .unwrap();
    txn.commit();
    let ids: Vec<&str> = applied.evals.iter().map(|e| e.id.as_str()).collect();
    assert_eq!(ids, ["b3", "e1"]);
    let s = store.reader().snapshot();
    let b2 = s.eval("b2").unwrap();
    assert_eq!(
        (b2.modify_index, b2.status_description.as_str()),
        (10, "existing blocked evaluation exists for job \"web\"")
    );
    // A pending one is ended once too: failed after complete is skipped.
    let applied = {
        let mut txn = store.txn(12).unwrap();
        let a = apply(
            &mut txn,
            Write::Failed(vec![Arc::new(eval("e1", "pending", 3))]),
            NOW,
        )
        .unwrap();
        txn.commit();
        a
    };
    assert!(applied.evals.is_empty());
    assert_eq!(
        store.reader().snapshot().eval("e1").unwrap().status,
        "complete"
    );
}

fn leader() -> Leader {
    let env = Env::new(
        Arc::new(FakeClock::new(jiff::Timestamp::UNIX_EPOCH)),
        Arc::new(SeededRng::new(1)),
        Arc::new(SeqIdGen::default()),
    );
    let mut l = Leader::new(LeaderConfig::default(), &env);
    l.establish(&StateStore::new().reader().snapshot());
    l
}

// req: STS-4 (a commit is reported to the leader: tickets, evaluations)
#[test]
fn report_tells_the_leader() {
    let mut store = store();
    let mut l = leader();
    // The plan's evaluation is delivered to a worker first.
    l.eval_committed(eval("e1", "pending", 3), 3);
    let delivery = l.broker_mut().dequeue(&["service"]).unwrap();
    let t = l
        .submit_plan(PlanRequest {
            eval_id: "e1".into(),
            eval_token: delivery.token.clone(),
            stop: by_node(vec![Allocation {
                desired_status: "stop".into(),
                ..alloc("a0", 3)
            }]),
            ..Default::default()
        })
        .unwrap();
    l.apply_plans(&store.reader().snapshot());
    let outbox = l.take_outbox();
    let writes = writes_of(outbox, &SeqIdGen::default());
    assert_eq!(writes.len(), 1);
    let mut txn = store.txn(10).unwrap();
    let mut applied = apply(&mut txn, writes.into_iter().next().unwrap(), NOW).unwrap();
    txn.commit();
    applied.evals.push(Arc::new(Evaluation {
        job_id: "other".into(),
        ..eval("p1", "pending", 10)
    }));
    report(&mut l, &applied, 10);
    assert_eq!(l.plan_outcome(t).map(|(_, i)| i), Some(10));
    assert_eq!(
        l.broker().stats().total_ready,
        1,
        "the pending evaluation is enqueued"
    );
    // A ticket the leader no longer waits for is ignored.
    report(&mut l, &applied, 11);
}

// req: STS-4 (an outbox splits into writes in the order of its fields)
#[test]
fn writes_of_keeps_the_outbox_order() {
    let outbox = Outbox {
        cancel: vec![Arc::new(eval("c", "blocked", 1))],
        failed: vec![Arc::new(eval("f", "pending", 1))],
        plans: vec![(ticket(), PlanResult::default())],
        evals: vec![(ticket(), EvalWrites::default())],
        ..Default::default()
    };
    let kinds: Vec<&str> = writes_of(outbox, &SeqIdGen::default())
        .iter()
        .map(|w| match w {
            Write::Cancel(_) => "cancel",
            Write::Failed(_) => "failed",
            Write::Plan(..) => "old plan",
            Write::PlanJobOnce(..) => "plan",
            Write::Evals(..) => "evals",
            Write::Expired(_) | Write::NodesExpired { .. } => "expired",
            Write::Drain(_) => "drain",
            Write::Launches(_) => "launches",
            Write::Gc(_) => "gc",
            Write::Deployments(_) => "deployments",
            Write::UpsertNode(_)
            | Write::RegisterNode { .. }
            | Write::SigningKey(_)
            | Write::ClientUpdates { .. }
            | Write::NodeStatus { .. } => "node",
            Write::Register { .. }
            | Write::Deregister { .. }
            | Write::Evaluate { .. }
            | Write::Eligibility { .. }
            | Write::StopAlloc { .. }
            | Write::Revert { .. }
            | Write::Scale { .. }
            | Write::ScalingEval { .. }
            | Write::ScalingEvent { .. }
            | Write::Dispatch { .. }
            | Write::Forced { .. }
            | Write::Stability { .. }
            | Write::UpsertNodePool(_)
            | Write::DeleteNodePool { .. }
            | Write::NodeDrain { .. }
            | Write::NodePurge { .. }
            | Write::UpsertNamespace(_)
            | Write::DeleteNamespace { .. }
            | Write::SetVariable { .. }
            | Write::DeleteVariable { .. }
            | Write::LapseLocks(_)
            | Write::SchedulerConfig { .. }
            | Write::AutopilotConfig { .. }
            | Write::ReconcileSummaries
            | Write::DeleteEvals { .. }
            | Write::Evaluations(_) => "request",
        })
        .collect();
    assert_eq!(kinds, ["cancel", "failed", "plan", "evals"]);
    assert!(writes_of(Outbox::default(), &SeqIdGen::default()).is_empty());
}

// req: STS-4 (edge cases: an unknown deployment to cancel, a description
// change, an evaluation the state does not have)
#[test]
fn edges_of_a_plan_and_of_ended_evaluations() {
    let mut store = store();
    let result = PlanResult {
        committed: PlanRequest {
            upsert: by_node(vec![Allocation {
                desired_description: "a new reason".into(),
                ..alloc("a0", 3)
            }]),
            cancel_deployment: Some("nope".into()),
            ..Default::default()
        },
        ..Default::default()
    };
    commit(&mut store, Write::Plan(ticket(), result));
    let s = store.reader().snapshot();
    assert_eq!(
        s.alloc("a0").unwrap().alloc_modify_index,
        10,
        "a desired change"
    );
    assert!(s.deployment("nope").is_none());
    let mut txn = store.txn(11).unwrap();
    let applied = apply(
        &mut txn,
        Write::Cancel(vec![Arc::new(eval("gone", "blocked", 2))]),
        NOW,
    )
    .unwrap();
    txn.commit();
    // One the state does not have (deleted meanwhile, plan Q128) is not
    // written back.
    assert!(store.reader().snapshot().eval("gone").is_none());
    assert!(applied.evals.is_empty());
}

// req: STS-4 (report passes jobs, removed jobs and nodes to the leader)
#[test]
fn report_passes_jobs_and_nodes() {
    let mut l = leader();
    let applied = Applied {
        jobs: vec![Arc::new(job())],
        removed_jobs: vec![("default".into(), "web".into())],
        nodes: vec![Arc::new(ronin_structs::Node {
            id: "n1".into(),
            status: "ready".into(),
            scheduling_eligibility: "eligible".into(),
            ..Default::default()
        })],
        ..Applied::default()
    };
    report(&mut l, &applied, 10);
    assert_eq!(
        l.periodic().tracked(),
        0,
        "a non-periodic job is not launched"
    );
}

mod outbox_parts {

    use super::*;
    use ronin_server::commit::{DRAIN_COMPLETE, NODE_STATUS_DOWN};
    use ronin_server::deployments::{AllocHealth, DeploymentUpdate, DeploymentWrites, Promotion};
    use ronin_server::drainer::DrainWrites;
    use ronin_server::eval_writes::TRIGGER_PERIODIC_JOB;
    use ronin_server::gc::{GcPlan, JobTarget, Target};
    use ronin_server::heartbeat::Expired;
    use ronin_server::periodic::Launch;
    use ronin_structs::{DeploymentState, DisconnectStrategy, DrainStrategy, Node, TaskGroup};

    fn node(id: &str) -> Node {
        Node {
            id: id.into(),
            status: "ready".into(),
            scheduling_eligibility: "eligible".into(),
            create_index: 3,
            modify_index: 3,
            ..Default::default()
        }
    }

    fn with(store: &mut StateStore, write: impl FnOnce(&mut ronin_state::Txn<'_>)) {
        let index = store.reader().snapshot().index() + 1;
        let mut txn = store.txn(index).unwrap();
        write(&mut txn);
        txn.commit();
    }

    // req: STS-4 (expired heartbeats write node statuses)
    #[test]
    fn expired_nodes_go_down_or_disconnect() {
        let mut store = store();
        let disconnecting = Job {
            id: "keep".into(),
            task_groups: Some(vec![TaskGroup {
                name: "g".into(),
                disconnect: Some(Box::new(DisconnectStrategy {
                    lost_after: 60_000_000_000,
                    ..Default::default()
                })),
                ..Default::default()
            }]),
            ..job()
        };
        with(&mut store, |t| {
            t.upsert_node(node("n1"));
            t.upsert_node(node("n2"));
            t.upsert_node(node("n3"));
            t.upsert_alloc(Allocation {
                id: "k".into(),
                job_id: "keep".into(),
                node_id: "n3".into(),
                client_status: "running".into(),
                job: Some(Arc::new(disconnecting)),
                ..alloc("k", 4)
            });
        });
        let applied = commit(
            &mut store,
            Write::Expired(vec![
                Expired::Missed("n1".into()),
                Expired::LostAfter("n2".into()),
                Expired::Missed("n3".into()),
                Expired::Missed("gone".into()),
            ]),
        );
        let s = store.reader().snapshot();
        for (id, status) in [
            ("n1", NODE_STATUS_DOWN),
            ("n2", NODE_STATUS_DOWN),
            ("n3", "disconnected"),
        ] {
            let n = s.node(id).unwrap();
            assert_eq!((n.status.as_str(), n.modify_index), (status, 10), "{id}");
            assert_eq!(n.status_updated_at, NOW / 1_000_000_000);
        }
        assert_eq!(applied.nodes.len(), 3);
    }

    // req: STS-4 (drain writes mark migrations and complete drains)
    #[test]
    fn drains_mark_and_complete() {
        let mut store = store();
        with(&mut store, |t| {
            t.upsert_node(Node {
                drain: true,
                scheduling_eligibility: "ineligible".into(),
                drain_strategy: Some(Box::new(DrainStrategy::default())),
                ..node("n1")
            });
        });
        let applied = commit(
            &mut store,
            Write::Drain(DrainWrites {
                migrate: vec!["a0".into(), "gone".into()],
                evals: vec![Arc::new(eval("d1", "pending", 0))],
                complete: vec![done("n1"), done("gone")],
            }),
        );
        let s = store.reader().snapshot();
        let a0 = s.alloc("a0").unwrap();
        assert_eq!(
            (a0.desired_transition.migrate, a0.alloc_modify_index),
            (Some(true), 10)
        );
        let n1 = s.node("n1").unwrap();
        assert!(n1.drain_strategy.is_none());
        assert!(!n1.drain);
        assert_eq!(n1.scheduling_eligibility, "ineligible", "stays ineligible");
        let last = n1.last_drain.as_ref().unwrap();
        assert_eq!(last.status, DRAIN_COMPLETE);
        assert_eq!(
            last.updated_at,
            ronin_structs::go::GoTime::from_unix(NOW / 1_000_000_000, 0)
        );
        assert_eq!(n1.modify_index, 10);
        assert_eq!(s.eval("d1").unwrap().create_index, 10);
        assert_eq!((applied.nodes.len(), applied.evals.len()), (1, 1));
    }

    // req: STS-4 (a periodic launch registers its child with an evaluation)
    #[test]
    fn launches_register_their_children() {
        let mut store = store();
        let child = Job {
            id: "web/periodic-1".into(),
            parent_id: "web".into(),
            task_groups: Some(vec![TaskGroup {
                name: "g".into(),
                count: 1,
                ..Default::default()
            }]),
            ..job()
        };
        let launch = Launch {
            child: Arc::new(child),
            launch_time: jiff::Timestamp::UNIX_EPOCH,
            forced: false,
        };
        let applied = commit(&mut store, Write::Launches(vec![(launch, "ev-1".into())]));
        let s = store.reader().snapshot();
        let child = s.job("default", "web/periodic-1").unwrap();
        assert_eq!(
            (
                child.version,
                child.create_index,
                child.job_modify_index,
                child.status.as_str()
            ),
            (0, 10, 10, "pending")
        );
        assert_eq!(child.submit_time, NOW);
        assert!(s.job_version("default", "web/periodic-1", 0).is_some());
        assert!(s.job_summary("default", "web/periodic-1").is_some());
        let e = s.eval("ev-1").unwrap();
        assert_eq!(
            (
                e.triggered_by.as_str(),
                e.status.as_str(),
                e.job_modify_index,
                e.r#type.as_str(),
                e.priority
            ),
            (TRIGGER_PERIODIC_JOB, "pending", 10, "service", 50)
        );
        assert_eq!((e.create_time, e.modify_time), (NOW, NOW));
        assert!(applied.jobs.iter().any(|j| j.id == "web/periodic-1"));
        assert_eq!(applied.evals.len(), 1);
    }

    // req: STS-4 (GC deletes what is still as it was judged)
    #[test]
    fn gc_deletes_targets_still_as_judged() {
        let mut store = store();
        with(&mut store, |t| {
            t.upsert_job_version(job());
            t.upsert_node(node("n1"));
            t.upsert_node(node("n2"));
            t.upsert_job(Job {
                id: "stale".into(),
                modify_index: 9,
                ..job()
            });
        });
        let target = |id: &str, modify_index: u64| Target {
            id: id.into(),
            modify_index,
        };
        let job_target = |id: &str, modify_index: u64| JobTarget {
            namespace: "default".into(),
            id: id.into(),
            modify_index,
        };
        let mut txn = store.txn(10).unwrap();
        txn.upsert_job_summary(ronin_structs::JobSummary {
            job_id: "web".into(),
            namespace: "default".into(),
            ..Default::default()
        });
        txn.commit();
        let mut txn = store.txn(11).unwrap();
        let applied = apply(
            &mut txn,
            Write::Gc(GcPlan {
                jobs: vec![job_target("web", 0), job_target("stale", 3)],
                evals: vec![target("e1", 3), target("gone", 1)],
                allocs: vec![target("a0", 3)],
                deployments: vec![target("d0", 2)],
                nodes: vec![target("n1", 3), target("n2", 1)],
            }),
            NOW,
        )
        .unwrap();
        txn.commit();
        let s = store.reader().snapshot();
        assert!(s.job("default", "web").is_none());
        assert!(s.job_version("default", "web", 0).is_none());
        assert!(s.job_summary("default", "web").is_none());
        assert!(
            s.job("default", "stale").is_some(),
            "changed since it was judged"
        );
        assert!(s.eval("e1").is_none());
        assert!(s.alloc("a0").is_none());
        assert!(s.deployment("d0").is_some(), "changed since it was judged");
        assert!(s.node("n1").is_none());
        assert!(s.node("n2").is_some());
        assert_eq!(
            applied.removed_jobs,
            [("default".to_string(), "web".to_string())]
        );
    }

    // req: STS-4 (deployment writes: updates, promotions, stability,
    // reverts, allocation health, evaluations)
    #[test]
    #[allow(clippy::too_many_lines)] // one deployment write, every part of it
    fn deployment_writes() {
        let mut store = store();
        let v0 = Job {
            version: 0,
            priority: 40,
            ..job()
        };
        let v1 = Job {
            version: 1,
            priority: 50,
            create_index: 2,
            ..job()
        };
        with(&mut store, |t| {
            t.upsert_job_version(v0);
            t.upsert_job_version(v1.clone());
            t.upsert_job(v1);
            t.upsert_deployment(Deployment {
                id: "d0".into(),
                namespace: "default".into(),
                job_id: "web".into(),
                job_version: 1,
                status: "running".into(),
                task_groups: Some(IndexMap::from([(
                    "g".to_string(),
                    Some(DeploymentState::default()),
                )])),
                create_index: 3,
                modify_index: 4,
                ..Default::default()
            });
        });
        let at = jiff::Timestamp::from_second(1_767_225_600).unwrap();
        let applied = commit(
            &mut store,
            Write::Deployments(DeploymentWrites {
                updates: vec![
                    DeploymentUpdate {
                        restarted: vec![],
                        id: "d0".into(),
                        modify_index: 4,
                        status: "failed".into(),
                        status_description: "Failed due to unhealthy allocations".into(),
                        promote: vec![Promotion {
                            group: "g".into(),
                            require_progress_by: Some(at),
                        }],
                        revert_to: Some(0),
                        stable: true,
                        ..DeploymentUpdate::default()
                    },
                    DeploymentUpdate {
                        restarted: vec![],
                        id: "d0".into(),
                        modify_index: 1,
                        status: "successful".into(),
                        status_description: "stale".into(),
                        promote: vec![],
                        revert_to: None,
                        stable: false,
                        ..DeploymentUpdate::default()
                    },
                ],
                alloc_health: vec![
                    AllocHealth {
                        alloc_id: "a0".into(),
                        healthy: true,
                        at,
                    },
                    AllocHealth {
                        alloc_id: "gone".into(),
                        healthy: false,
                        at,
                    },
                ],
                reschedule: IndexMap::new(),
                evals: vec![Arc::new(eval("w1", "pending", 0))],
                derived: true,
                progress: true,
            }),
        );
        let s = store.reader().snapshot();
        let d = s.deployment("d0").unwrap();
        assert_eq!(
            (
                d.status.as_str(),
                d.status_description.as_str(),
                d.modify_index
            ),
            ("failed", "Failed due to unhealthy allocations", 10)
        );
        let g = d.task_groups.as_ref().unwrap()["g"].clone().unwrap();
        assert!(g.promoted);
        assert_eq!(
            g.require_progress_by,
            ronin_structs::go::GoTime::from_unix(1_767_225_600, 0)
        );
        assert!(s.job_version("default", "web", 1).unwrap().stable);
        let reverted = s.job("default", "web").unwrap();
        assert_eq!(
            (
                reverted.version,
                reverted.priority,
                reverted.job_modify_index,
                reverted.stable
            ),
            (2, 40, 10, false),
            "a new version with version 0's specification"
        );
        assert!(s.job_version("default", "web", 2).is_some());
        let health = s.alloc("a0").unwrap().deployment_status.clone().unwrap();
        assert_eq!((health.healthy, health.modify_index), (Some(true), 10));
        assert_eq!(
            health.timestamp,
            ronin_structs::go::GoTime::from_unix(1_767_225_600, 0)
        );
        assert_eq!(s.eval("w1").unwrap().create_index, 10);
        assert!(applied.jobs.iter().any(|j| j.version == 2));
    }

    // req: STS-4 (the watcher's marks are written to what has failed and is not
    // replaced yet, with the evaluation)
    #[test]
    fn failed_allocations_are_marked() {
        let mut store = store();
        let of = |id: &str, client: &str, desired: &str| Allocation {
            client_status: client.into(),
            desired_status: desired.into(),
            ..alloc(id, 4)
        };
        with(&mut store, |t| {
            t.upsert_alloc(of("failed", "failed", "run"));
            t.upsert_alloc(of("replaced", "failed", "stop"));
            t.upsert_alloc(of("running", "running", "run"));
        });
        let ids = ["failed", "replaced", "running", "gone"].map(String::from);
        let writes = DeploymentWrites {
            reschedule: IndexMap::from([("d1".to_owned(), ids.to_vec())]),
            evals: vec![Arc::new(eval("w1", "pending", 0))],
            derived: true,
            ..Default::default()
        };
        commit(&mut store, Write::Deployments(writes));
        let s = store.reader().snapshot();
        for (id, mark, index) in [
            ("failed", Some(true), 10),
            ("replaced", None, 4),
            ("running", None, 4),
        ] {
            let a = s.alloc(id).unwrap();
            assert_eq!(a.desired_transition.reschedule, mark, "{id}");
            assert_eq!(a.modify_index, index, "{id}");
        }
        assert!(s.eval("w1").is_some());
    }

    // req: STS-4 (a stable mark on the current version marks the job too)
    #[test]
    fn stable_marks_the_current_job() {
        let mut store = store();
        with(&mut store, |t| {
            t.upsert_job_version(job());
            // Already running, so the refresh leaves the job's index alone.
            t.upsert_job(Job {
                status: "running".into(),
                ..job()
            });
            t.upsert_deployment(Deployment {
                id: "d1".into(),
                namespace: "default".into(),
                job_id: "web".into(),
                job_version: 0,
                status: "running".into(),
                modify_index: 4,
                ..Default::default()
            });
        });
        commit(
            &mut store,
            Write::Deployments(DeploymentWrites {
                updates: vec![DeploymentUpdate {
                    restarted: vec![],
                    id: "d1".into(),
                    modify_index: 4,
                    status: "successful".into(),
                    status_description: "Deployment completed successfully".into(),
                    promote: vec![Promotion {
                        group: "missing".into(),
                        require_progress_by: None,
                    }],
                    revert_to: Some(7),
                    stable: true,
                    ..DeploymentUpdate::default()
                }],
                ..Default::default()
            }),
        );
        let s = store.reader().snapshot();
        let j = s.job("default", "web").unwrap();
        assert!(j.stable);
        assert_eq!(j.modify_index, 10);
        assert_eq!(j.version, 0, "an unknown version to revert to is ignored");
    }

    // req: STS-4 (the other side of each rule)
    #[test]
    #[allow(clippy::too_many_lines)] // one state, every rule's other side
    fn the_other_side_of_each_rule() {
        let mut store = store();
        let started = ronin_structs::go::GoTime::from_unix(100, 0);
        with(&mut store, |t| {
            t.upsert_node(Node {
                last_drain: Some(Box::new(ronin_structs::DrainMetadata {
                    started_at: started,
                    status: "draining".into(),
                    ..Default::default()
                })),
                ..node("n1")
            });
            t.upsert_job(Job {
                id: "web/periodic-1".into(),
                create_index: 2,
                ..job()
            });
            t.upsert_deployment(Deployment {
                id: "d1".into(),
                namespace: "default".into(),
                job_id: "web".into(),
                job_version: 5,
                status: "running".into(),
                task_groups: Some(IndexMap::from([(
                    "g".to_string(),
                    Some(DeploymentState::default()),
                )])),
                modify_index: 4,
                ..Default::default()
            });
        });
        let child = Job {
            id: "web/periodic-1".into(),
            ..job()
        };
        let mut txn = store.txn(10).unwrap();
        apply(
            &mut txn,
            Write::Drain(DrainWrites {
                complete: vec![done("n1")],
                ..Default::default()
            }),
            NOW,
        )
        .unwrap();
        apply(
            &mut txn,
            Write::Launches(vec![(
                Launch {
                    child: Arc::new(child),
                    launch_time: jiff::Timestamp::UNIX_EPOCH,
                    forced: true,
                },
                "ev-2".into(),
            )]),
            NOW,
        )
        .unwrap();
        apply(
            &mut txn,
            Write::Deployments(DeploymentWrites {
                updates: vec![DeploymentUpdate {
                    restarted: vec![],
                    id: "d1".into(),
                    modify_index: 4,
                    status: "running".into(),
                    status_description: "Deployment is running".into(),
                    promote: vec![Promotion {
                        group: "g".into(),
                        require_progress_by: None,
                    }],
                    revert_to: None,
                    stable: true,
                    ..DeploymentUpdate::default()
                }],
                ..Default::default()
            }),
            NOW,
        )
        .unwrap();
        apply(
            &mut txn,
            Write::Gc(GcPlan {
                allocs: vec![Target {
                    id: "a0".into(),
                    modify_index: 1,
                }],
                deployments: vec![Target {
                    id: "d0".into(),
                    modify_index: 3,
                }],
                ..Default::default()
            }),
            NOW,
        )
        .unwrap();
        txn.commit();
        let s = store.reader().snapshot();
        let n1 = s.node("n1").unwrap();
        assert_eq!(n1.last_drain.as_ref().unwrap().started_at, started, "kept");
        assert_eq!(
            s.job("default", "web/periodic-1").unwrap().create_index,
            2,
            "kept"
        );
        let d1 = s.deployment("d1").unwrap();
        let g = d1.task_groups.as_ref().unwrap()["g"].clone().unwrap();
        assert!(g.promoted);
        assert_eq!(g.require_progress_by, ronin_structs::go::GoTime::default());
        assert!(
            !s.job("default", "web").unwrap().stable,
            "another version is current"
        );
        assert!(s.alloc("a0").is_some(), "changed since it was judged");
        assert!(s.deployment("d0").is_none());
    }

    // req: STS-4 (no stable mark unless asked; a canary keeps its mark)
    #[test]
    fn stability_only_when_asked_and_canaries_stay_canaries() {
        let mut store = store();
        with(&mut store, |t| {
            t.upsert_job_version(job());
            t.upsert_alloc(Allocation {
                deployment_status: Some(Box::new(ronin_structs::AllocDeploymentStatus {
                    canary: true,
                    ..Default::default()
                })),
                ..alloc("c1", 4)
            });
            t.upsert_deployment(Deployment {
                id: "d1".into(),
                namespace: "default".into(),
                job_id: "web".into(),
                status: "running".into(),
                modify_index: 4,
                ..Default::default()
            });
        });
        commit(
            &mut store,
            Write::Deployments(DeploymentWrites {
                updates: vec![DeploymentUpdate {
                    restarted: vec![],
                    id: "d1".into(),
                    modify_index: 4,
                    status: "running".into(),
                    status_description: String::new(),
                    promote: vec![],
                    revert_to: None,
                    stable: false,
                    ..DeploymentUpdate::default()
                }],
                alloc_health: vec![AllocHealth {
                    alloc_id: "c1".into(),
                    healthy: false,
                    at: jiff::Timestamp::UNIX_EPOCH,
                }],
                ..Default::default()
            }),
        );
        let s = store.reader().snapshot();
        assert!(!s.job_version("default", "web", 0).unwrap().stable);
        let c1 = s.alloc("c1").unwrap().deployment_status.clone().unwrap();
        assert_eq!((c1.canary, c1.healthy), (true, Some(false)));
    }

    // req: STS-4 (a revert takes the old specification, but keeps what
    // belongs to the job: its creation and submission; it is not stable and
    // its status is refreshed)
    #[test]
    fn a_revert_keeps_the_jobs_own_fields() {
        let mut store = store();
        let rev = |version: u64| Job {
            id: "rev".into(),
            version,
            ..job()
        };
        with(&mut store, |t| {
            t.upsert_job_version(Job {
                priority: 10,
                stable: true,
                status: "pending".into(),
                submit_time: 3,
                ..rev(0)
            });
            // Both pending; the revert's write refreshes the job to `dead`
            // (it had a deployment and nothing waits, plan Q137), at that
            // write's own index.
            let current = Job {
                create_index: 2,
                status: "pending".into(),
                submit_time: 7,
                ..rev(1)
            };
            t.upsert_job_version(current.clone());
            t.upsert_job(current);
            t.upsert_deployment(Deployment {
                id: "dr".into(),
                namespace: "default".into(),
                job_id: "rev".into(),
                job_version: 1,
                status: "running".into(),
                modify_index: 4,
                ..Default::default()
            });
        });
        commit(
            &mut store,
            Write::Deployments(DeploymentWrites {
                updates: vec![DeploymentUpdate {
                    restarted: vec![],
                    id: "dr".into(),
                    modify_index: 4,
                    status: "failed".into(),
                    status_description: "Failed due to progress deadline".into(),
                    promote: vec![],
                    revert_to: Some(0),
                    stable: false,
                    ..DeploymentUpdate::default()
                }],
                ..Default::default()
            }),
        );
        let j = store
            .reader()
            .snapshot()
            .job("default", "rev")
            .unwrap()
            .clone();
        assert_eq!(
            (
                j.version,
                j.priority,
                j.stable,
                j.create_index,
                j.modify_index
            ),
            (2, 10, false, 2, 10)
        );
        assert_eq!(
            (j.status.as_str(), j.submit_time),
            ("dead", 7),
            "the status is the refreshed one: nothing runs or waits, and \
             the job had a deployment (plan Q137, `fd-dead`)"
        );
    }

    // req: STS-4 (every outbox field becomes a write)
    #[test]
    fn writes_of_covers_every_field() {
        let ids = SeqIdGen::default();
        let outbox = Outbox {
            expired: vec![Expired::Missed("n1".into())],
            drain: vec![DrainWrites {
                complete: vec![done("n1")],
                ..Default::default()
            }],
            launches: vec![Launch {
                child: Arc::new(job()),
                launch_time: jiff::Timestamp::UNIX_EPOCH,
                forced: false,
            }],
            gc: GcPlan {
                evals: vec![Target {
                    id: "e".into(),
                    modify_index: 1,
                }],
                ..Default::default()
            },
            deployments: DeploymentWrites {
                evals: vec![Arc::new(eval("w", "pending", 0))],
                ..Default::default()
            },
            ..Default::default()
        };
        let writes = writes_of(outbox, &ids);
        assert_eq!(writes.len(), 5);
        let ids = SeqIdGen::default();
        let id = || kiyome_core::IdGen::generate(&ids).to_string();
        match (&writes[0], &writes[2]) {
            (Write::NodesExpired { seed, .. }, Write::Launches(l)) => {
                assert_eq!((seed, &l[0].1), (&id(), &id()));
            }
            other => panic!("{other:?}"),
        }
    }

    // req: STS-4 (raft liveness Q5: many launches, expired timers, cancelled or
    // failed evaluations go in several writes, in their order)
    #[test]
    fn writes_of_splits_what_grows_with_the_cluster() {
        let evals = |of: &str| -> Vec<_> {
            let one = |i| Arc::new(eval(&format!("{of}{i}"), "pending", 1));
            (0..201).map(one).collect()
        };
        let launch = |id: &str| Launch {
            child: Arc::new(Job {
                id: id.into(),
                ..job()
            }),
            launch_time: jiff::Timestamp::UNIX_EPOCH,
            forced: false,
        };
        let outbox = Outbox {
            cancel: evals("c"),
            failed: evals("f"),
            expired: (0..501).map(|i| Expired::Missed(i.to_string())).collect(),
            launches: vec![launch("a"), launch("b")],
            ..Default::default()
        };
        let (cancel, failed) = (outbox.cancel.clone(), outbox.failed.clone());
        let writes = writes_of(outbox, &SeqIdGen::default());
        let of = |i: usize| match &writes[i] {
            Write::Cancel(l) | Write::Failed(l) => l.clone(),
            other => panic!("{other:?}"),
        };
        assert_eq!([of(0), of(1), of(2)].concat(), cancel);
        assert_eq!([of(3), of(4), of(5)].concat(), failed);
        let expired = |i: usize| match &writes[i] {
            Write::NodesExpired { expired, seed, .. } => (expired.len(), seed),
            other => panic!("{other:?}"),
        };
        assert_eq!((expired(6).0, expired(7).0), (500, 1));
        assert_ne!(expired(6).1, expired(7).1, "a seed each");
        let launched: Vec<_> = writes[8..]
            .iter()
            .map(|w| match w {
                Write::Launches(l) if l.len() == 1 => (l[0].0.child.id.as_str(), &l[0].1),
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!([launched[0].0, launched[1].0], ["a", "b"]);
        assert_ne!(launched[0].1, launched[1].1, "an evaluation each");
    }

    /// `i` as the longest ID that a job may have: that of a dispatched one, which
    /// has its parent's ID and a prefix of 1024 bytes each in its own.
    fn longest_id(i: usize) -> String {
        let (parent, prefix) = (format!("{i:01024}"), "p".repeat(1024));
        format!("{parent}/dispatch-{prefix}-1767225600-01234567")
    }

    /// The largest entry of each kind that `outbox` makes: as the log measures it.
    fn largest_entries(outbox: Outbox) -> [usize; 4] {
        use kiyome_raft::network::frame_len;
        use ronin_server::raft::encode;

        let mut largest = [0; 4];
        for write in writes_of(outbox, &kiyome_core::RandomIdGen) {
            let kind = match &write {
                Write::Drain(_) => 0,
                Write::Deployments(_) => 1,
                Write::Gc(_) => 2,
                Write::LapseLocks(_) => 3,
                other => panic!("{other:?}"),
            };
            let bytes = frame_len(&encode(&write, NOW, None).unwrap()).unwrap();
            largest[kind] = largest[kind].max(bytes);
        }
        largest
    }

    // req: STS-4, RFT-002 (what a large cluster makes of a drain and of
    // deployments fits in the log: no entry is over its limit, with the longest
    // names that a job, a group and a namespace may have)
    #[test]
    fn a_large_cluster_makes_entries_under_the_limit() {
        use ronin_server::Drainer;
        use ronin_server::raft::log::MAX_ENTRY;

        let at = jiff::Timestamp::from_second(1_767_225_600).unwrap();
        let uuid = |i: usize| format!("{i:08}-0000-4000-8000-000000000000");
        let (namespace, name) = ("n".repeat(128), |i: usize| format!("{i:01024}"));
        // A drain with a job for each allocation: 32 MB.
        let mut store = StateStore::new();
        with(&mut store, |t| {
            t.upsert_node(Node {
                drain_strategy: Some(Box::new(DrainStrategy {
                    deadline: -1,
                    ..Default::default()
                })),
                ..node("n1")
            });
            for i in 0..13_000 {
                let job = Job {
                    id: longest_id(i),
                    namespace: namespace.clone(),
                    ..job()
                };
                t.upsert_alloc(Allocation {
                    namespace: namespace.clone(),
                    job_id: job.id.clone(),
                    job: None,
                    ..alloc(&uuid(i), 3)
                });
                t.upsert_job(job);
            }
        });
        let ids = Arc::new(kiyome_core::RandomIdGen);
        let mut drainer = Drainer::new(Arc::new(FakeClock::default()), ids.clone());
        drainer.set_enabled(true);
        drainer.update(&store.reader().snapshot());

        // As many reports of health as the plan asks for, and promotions of
        // every group of the largest jobs, each with its evaluation.
        let promotion = |d: usize| DeploymentUpdate {
            id: uuid(d),
            modify_index: u64::MAX,
            status: "running".into(),
            status_description: "Deployment is running".into(),
            promote: (0..1000)
                .map(|g| Promotion {
                    group: name(g),
                    require_progress_by: Some(at),
                })
                .collect(),
            restarted: vec![],
            revert_to: None,
            stable: false,
            ..DeploymentUpdate::default()
        };
        let of_deployment = |d: usize| {
            Arc::new(Evaluation {
                id: uuid(d),
                namespace: namespace.clone(),
                job_id: longest_id(d),
                deployment_id: uuid(d),
                triggered_by: "deployment-watcher".into(),
                ..eval("", "pending", 0)
            })
        };
        let deployments = DeploymentWrites {
            updates: (0..16).map(promotion).collect(),
            alloc_health: (0..200_000)
                .map(|i| AllocHealth {
                    alloc_id: uuid(i),
                    healthy: true,
                    at,
                })
                .collect(),
            reschedule: (0..16)
                .map(|d| (uuid(d), (0..5_000).map(uuid).collect()))
                .collect(),
            evals: (0..3_000).map(of_deployment).collect(),
            derived: true,
            progress: true,
        };
        let outbox = Outbox {
            drain: drainer.take(),
            deployments,
            ..Default::default()
        };
        let largest = largest_entries(outbox);
        assert!(largest.iter().all(|n| *n <= MAX_ENTRY), "{largest:?}");
    }

    // req: STS-4, RFT-002 (so does what names of clients make of a collection and
    // of lapsed locks)
    #[test]
    fn long_names_make_entries_under_the_limit() {
        use ronin_server::raft::log::MAX_ENTRY;
        use ronin_server::variables::LockLapse;

        // A variable's namespace and the ID of its lock are only bounded by the
        // body that names them.
        let lapse = |i: usize| {
            let (long, short) = ("n".repeat(1 << 20), "default".to_owned());
            let (namespace, id) = if i < 16 { (long, short) } else { (short, long) };
            LockLapse {
                namespace,
                path: format!("{i}{}", "p".repeat(60_000)),
                id,
                modify_index: u64::MAX,
            }
        };
        let collected = |i: usize| JobTarget {
            namespace: "n".repeat(128),
            id: longest_id(i),
            modify_index: u64::MAX,
        };
        let gc = GcPlan {
            jobs: (0..10_000).map(collected).collect(),
            ..Default::default()
        };
        let outbox = Outbox {
            gc,
            lapses: (0..32).map(lapse).collect(),
            ..Default::default()
        };
        let largest = largest_entries(outbox);
        assert!(largest.iter().all(|n| *n <= MAX_ENTRY), "{largest:?}");
    }

    // req: STS-4, RFT-002 (evaluations of jobs as large as one may be, which are
    // cancelled or failed together, go in several entries, each under the limit)
    #[test]
    fn writes_of_splits_ended_evaluations_by_their_size() {
        use kiyome_raft::network::frame_len;
        use ronin_server::raft::{encode, log::MAX_ENTRY};
        use ronin_structs::AllocMetric;

        // 1000 groups without a place, on nodes of two classes, with the longest
        // names: 3.3 MB.
        let classes = || (0..2).map(|c| (format!("{c:01024}"), 1)).collect();
        let failed = (0..1000).map(|g| {
            let metric = AllocMetric {
                class_filtered: Some(classes()),
                ..Default::default()
            };
            (format!("{g:01024}"), Some(metric))
        });
        let large = Evaluation {
            failed_tg_allocs: Some(failed.collect()),
            ..eval("", "blocked", 1)
        };
        let evals = |of: &str| -> Vec<Arc<Evaluation>> {
            let named = |i: usize| format!("{of}{i}");
            let large = (0..6).map(|i| Evaluation {
                id: named(i),
                ..large.clone()
            });
            let small = (6..256).map(|i| eval(&named(i), "blocked", 1));
            large.chain(small).map(Arc::new).collect()
        };
        let outbox = Outbox {
            cancel: evals("c"),
            failed: evals("f"),
            ..Default::default()
        };
        let want = [outbox.cancel.clone(), outbox.failed.clone()];
        let mut got = [Vec::new(), Vec::new()];
        for write in writes_of(outbox, &SeqIdGen::default()) {
            let bytes = frame_len(&encode(&write, NOW, None).unwrap()).unwrap();
            assert!(bytes <= MAX_ENTRY, "{bytes}");
            let (of, evals) = match write {
                Write::Cancel(l) => (0, l),
                Write::Failed(l) => (1, l),
                other => panic!("{other:?}"),
            };
            assert!(evals.len() <= 100, "{}", evals.len());
            got[of].extend(evals);
        }
        assert!(got == want, "each once, in order");
    }

    // req: STS-4, VAR-001 (many lapsed locks go in several writes, in order)
    #[test]
    fn writes_of_splits_lapsed_locks_by_their_size() {
        use ronin_server::variables::LockLapse;
        let lapse = |i: usize, path: usize| LockLapse {
            namespace: "default".into(),
            path: "p".repeat(path),
            id: i.to_string(),
            modify_index: 1,
        };
        let many = (0..1_100).map(|i| lapse(i, 10));
        let large = (1_100..1_103).map(|i| lapse(i, 1_000_000));
        // A client may choose the ID of a lock.
        let named = (0..3).map(|i| LockLapse {
            id: format!("{i}{}", "l".repeat(1_000_000)),
            ..lapse(i, 10)
        });
        let lapses: Vec<_> = many.chain(large).chain(named).collect();
        let outbox = Outbox {
            lapses: lapses.clone(),
            ..Default::default()
        };
        let parts: Vec<_> = writes_of(outbox, &SeqIdGen::default())
            .into_iter()
            .map(|w| match w {
                Write::LapseLocks(l) => l,
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(parts.concat(), lapses);
        let lens: Vec<_> = parts.iter().map(Vec::len).collect();
        assert_eq!(lens, [507, 507, 86, 1, 1, 1, 1, 1, 1]);
    }

    // req: STS-4 (a deployment that ends on its own write refreshes its
    // job's status; other deployment updates leave it; plan Q119)
    #[test]
    fn a_deployment_that_ends_refreshes_its_job() {
        let mut store = store();
        with(&mut store, |t| {
            // Nothing else keeps the job running: its allocation and its
            // evaluation have ended. The stale status shows a refresh.
            t.upsert_alloc(Allocation {
                client_status: "complete".into(),
                desired_status: "stop".into(),
                ..alloc("a0", 3)
            });
            t.upsert_eval(eval("e1", "complete", 3));
            t.upsert_job(Job {
                status: "pending".into(),
                ..job()
            });
        });
        let update = |status: &str, modify_index| DeploymentUpdate {
            id: "d0".into(),
            modify_index,
            status: status.into(),
            status_description: String::new(),
            promote: vec![],
            restarted: vec![],
            revert_to: None,
            stable: false,
            ..DeploymentUpdate::default()
        };
        let applied = commit(
            &mut store,
            Write::Deployments(DeploymentWrites {
                updates: vec![update("paused", 3)],
                ..Default::default()
            }),
        );
        assert!(applied.jobs.is_empty(), "a pause does not refresh the job");
        let job_status = |store: &StateStore| {
            let s = store.reader().snapshot();
            s.job("default", "web").unwrap().status.clone()
        };
        assert_eq!(job_status(&store), "pending");
        let mut txn = store.txn(11).unwrap();
        let applied = apply(
            &mut txn,
            Write::Deployments(DeploymentWrites {
                updates: vec![update("failed", 10)],
                ..Default::default()
            }),
            NOW,
        )
        .unwrap();
        txn.commit();
        assert_eq!(job_status(&store), "dead");
        assert_eq!(applied.jobs.len(), 1);
        assert_eq!(applied.jobs[0].modify_index, 11);
    }
}

mod register {
    use super::*;
    use ronin_server::eval_writes::TRIGGER_JOB_REGISTER;
    use ronin_structs::PeriodicConfig;

    fn register(store: &mut StateStore, job: Job, eval_id: Option<&str>) -> Applied {
        let index = store.reader().snapshot().index() + 1;
        let mut txn = store.txn(index).unwrap();
        // A job needs its namespace (plan Q83): the tests' own exist.
        if txn.state().namespace(&job.namespace).is_none() {
            txn.upsert_namespace(ronin_structs::Namespace {
                name: job.namespace.clone(),
                ..Default::default()
            });
        }
        let applied = apply(
            &mut txn,
            Write::Register {
                job: Box::new(job),
                eval_id: eval_id.map(String::from),
                submission: ronin_server::commit::Submission::Carried,
            },
            NOW,
        )
        .unwrap();
        txn.commit();
        applied
    }

    fn other() -> Job {
        Job {
            id: "api".into(),
            namespace: "apps".into(),
            ..job()
        }
    }

    // req: STS-4 (an unchanged registration writes neither the job nor
    // its version, and its evaluation names no JobModifyIndex: recorded
    // `system.json`, steps `sj-unchanged` and `sj-versions`; `backlog`
    // `ur-again-done`; plan Q134)
    #[test]
    fn an_unchanged_registration_only_evaluates() {
        let mut store = StateStore::new();
        register(&mut store, other(), Some("r1"));
        let before = store.reader().snapshot();
        let applied = register(&mut store, other(), Some("r2"));
        let s = store.reader().snapshot();
        assert_eq!(s.job("apps", "api"), before.job("apps", "api"));
        assert_eq!(
            s.job_version("apps", "api", 0),
            before.job_version("apps", "api", 0)
        );
        let e = s.eval("r2").unwrap();
        assert_eq!((e.create_index, e.job_modify_index), (2, 0));
        assert_eq!(applied.jobs[0].job_modify_index, 1, "the stored job");
    }

    // req: STS-4 (a registration's version and evaluation)
    #[test]
    fn versions_and_the_evaluation() {
        let mut store = StateStore::new();
        let applied = register(&mut store, other(), Some("r1"));
        let s = store.reader().snapshot();
        let j = s.job("apps", "api").unwrap();
        assert_eq!((j.version, j.create_index, j.job_modify_index), (0, 1, 1));
        let e = s.eval("r1").unwrap();
        assert_eq!(
            (
                e.namespace.as_str(),
                e.job_id.as_str(),
                e.triggered_by.as_str(),
                e.job_modify_index
            ),
            ("apps", "api", TRIGGER_JOB_REGISTER, 1)
        );
        assert_eq!((applied.jobs.len(), applied.evals.len()), (1, 1));
        register(&mut store, other(), Some("r2"));
        assert_eq!(
            store
                .reader()
                .snapshot()
                .job("apps", "api")
                .unwrap()
                .version,
            0,
            "unchanged"
        );
        register(
            &mut store,
            Job {
                priority: 70,
                ..other()
            },
            Some("r3"),
        );
        let s = store.reader().snapshot();
        let j = s.job("apps", "api").unwrap();
        assert_eq!((j.version, j.create_index, j.job_modify_index), (1, 1, 3));
        register(
            &mut store,
            Job {
                priority: 80,
                ..other()
            },
            Some("r4"),
        );
        assert_eq!(
            store
                .reader()
                .snapshot()
                .job("apps", "api")
                .unwrap()
                .version,
            2
        );
    }

    // req: STS-4 (a parent without an evaluation; the refreshed job replaces
    // the written one in what is reported)
    #[test]
    fn a_parent_is_reported_once_as_refreshed() {
        let mut store = StateStore::new();
        let parent = Job {
            periodic: Some(Box::new(PeriodicConfig::default())),
            ..other()
        };
        let applied = register(&mut store, parent, None);
        assert_eq!(applied.evals.len(), 0);
        assert_eq!(applied.jobs.len(), 1);
        assert_eq!(applied.jobs[0].status, "running");
    }

    // req: STS-4 (an unchanged parent registration writes nothing: no job,
    // no version, no evaluation; plan Q124, provisional)
    #[test]
    fn an_unchanged_parent_registration_writes_nothing() {
        let mut store = StateStore::new();
        let parent = Job {
            periodic: Some(Box::new(PeriodicConfig::default())),
            ..other()
        };
        register(&mut store, parent.clone(), None);
        let before = store.reader().snapshot();
        let applied = register(&mut store, parent, None);
        let s = store.reader().snapshot();
        assert_eq!(s.job("apps", "api"), before.job("apps", "api"));
        assert_eq!(s.job_versions("apps", "api").count(), 1);
        assert_eq!(s.evals().count(), 0);
        assert_eq!(applied.evals.len(), 0);
    }
}

mod stop_purge_evaluate {
    use super::*;
    use ronin_server::commit::CommitError;
    use ronin_server::eval_writes::{TRIGGER_JOB_DEREGISTER, TRIGGER_JOB_REGISTER};

    fn try_commit(store: &mut StateStore, write: Write) -> Result<Applied, CommitError> {
        let mut txn = store.txn(10).unwrap();
        let applied = apply(&mut txn, write, NOW)?;
        txn.commit();
        Ok(applied)
    }

    fn deregister(purge: bool, id: &str) -> Write {
        Write::Deregister {
            namespace: "default".into(),
            job_id: id.into(),
            purge,
            eval_id: "x1".into(),
        }
    }

    fn evaluate(force_reschedule: bool, id: &str) -> Write {
        Write::Evaluate {
            namespace: "default".into(),
            job_id: id.into(),
            eval_id: "x1".into(),
            force_reschedule,
        }
    }

    // req: STS-4 (a stop writes the next version, stopped, with a
    // job-deregister evaluation)
    #[test]
    fn a_stop_writes_a_stopped_version() {
        let mut store = store();
        let applied = commit(&mut store, deregister(false, "web"));
        let s = store.reader().snapshot();
        let j = s.job("default", "web").unwrap();
        assert_eq!(
            (
                j.version,
                j.stop,
                j.job_modify_index,
                j.modify_index,
                j.create_index
            ),
            (1, true, 10, 10, 0),
            "the stored CreateIndex is kept"
        );
        assert_eq!((j.status.as_str(), j.submit_time), ("dead", NOW));
        assert!(s.job_version("default", "web", 1).unwrap().stop);
        let e = s.eval("x1").unwrap();
        assert_eq!(
            (
                e.triggered_by.as_str(),
                e.status.as_str(),
                e.job_modify_index,
                e.r#type.as_str(),
                e.priority
            ),
            (TRIGGER_JOB_DEREGISTER, "pending", 10, "service", 50)
        );
        assert_eq!((applied.jobs.len(), applied.evals.len()), (1, 1));
        assert!(applied.removed_jobs.is_empty());
    }

    // req: STS-4 (a stop or purge evaluation is a service evaluation
    // whatever the job's type: recorded `system.json`, step
    // `events-after-gc`, the stop of batch job `gcj`; plan Q126)
    #[test]
    fn a_deregister_evaluation_is_a_service_evaluation() {
        for purge in [false, true] {
            let mut store = StateStore::new();
            let mut txn = store.txn(3).unwrap();
            txn.upsert_job(Job {
                r#type: "batch".into(),
                ..job()
            });
            txn.commit();
            commit(&mut store, deregister(purge, "web"));
            let s = store.reader().snapshot();
            assert_eq!(s.eval("x1").unwrap().r#type, "service", "purge {purge}");
        }
    }

    // req: STS-4 (a purge deletes the job, its versions and its summary;
    // its evaluation is job-deregister at the write's index)
    #[test]
    fn a_purge_removes_the_job() {
        let mut store = store();
        commit(&mut store, deregister(false, "web"));
        assert!(
            store
                .reader()
                .snapshot()
                .job_summary("default", "web")
                .is_some()
        );
        let mut txn = store.txn(11).unwrap();
        let applied = apply(&mut txn, deregister(true, "web"), NOW).unwrap();
        txn.commit();
        let s = store.reader().snapshot();
        assert!(s.job("default", "web").is_none());
        assert_eq!(s.job_versions("default", "web").count(), 0);
        assert!(s.job_summary("default", "web").is_none());
        let e = s.eval("x1").unwrap();
        assert_eq!(
            (
                e.triggered_by.as_str(),
                e.job_modify_index,
                e.r#type.as_str()
            ),
            (TRIGGER_JOB_DEREGISTER, 11, "service")
        );
        assert_eq!(
            applied.removed_jobs,
            vec![("default".to_string(), "web".to_string())]
        );
        assert!(applied.jobs.is_empty());
        assert_eq!(applied.evals.len(), 1);
    }

    // req: STS-4 (an evaluation of a job carries the job's ModifyIndex as
    // its JobModifyIndex, as recorded: events.json index 8, plan Q121;
    // without ForceReschedule no allocation changes)
    #[test]
    fn evaluate_writes_a_register_evaluation() {
        let mut store = store();
        let mut txn = store.txn(4).unwrap();
        txn.upsert_job(Job {
            job_modify_index: 2,
            modify_index: 4,
            ..job()
        });
        txn.upsert_alloc(Allocation {
            client_status: "failed".into(),
            ..alloc("af", 4)
        });
        txn.commit();
        let applied = commit(&mut store, evaluate(false, "web"));
        let s = store.reader().snapshot();
        let e = s.eval("x1").unwrap();
        assert_eq!(
            (e.triggered_by.as_str(), e.job_modify_index, e.create_index),
            (TRIGGER_JOB_REGISTER, 4, 10)
        );
        assert_eq!(s.alloc("af").unwrap().modify_index, 4);
        assert_eq!(applied.evals.len(), 1);
    }

    // req: STS-4 (ForceReschedule marks the job's failed allocations, and
    // only those)
    #[test]
    fn force_reschedule_marks_failed_allocations() {
        let mut store = store();
        let mut txn = store.txn(4).unwrap();
        txn.upsert_alloc(Allocation {
            client_status: "failed".into(),
            ..alloc("af", 4)
        });
        txn.upsert_alloc(Allocation {
            client_status: "failed".into(),
            job_id: "other".into(),
            ..alloc("ao", 4)
        });
        txn.commit();
        commit(&mut store, evaluate(true, "web"));
        let s = store.reader().snapshot();
        let af = s.alloc("af").unwrap();
        assert_eq!(
            (
                af.desired_transition.force_reschedule,
                af.modify_index,
                af.alloc_modify_index,
                af.create_index
            ),
            (Some(true), 10, 10, 4)
        );
        let a0 = s.alloc("a0").unwrap();
        assert_eq!(
            (a0.desired_transition.force_reschedule, a0.modify_index),
            (None, 3)
        );
        assert_eq!(s.alloc("ao").unwrap().modify_index, 4);
    }

    // req: STS-4 (a write naming a missing job is refused)
    #[test]
    fn a_missing_job_is_not_found() {
        let not_found = Err(CommitError::NotFound {
            what: "job",
            id: "nope".into(),
        });
        for write in [
            deregister(false, "nope"),
            deregister(true, "nope"),
            evaluate(false, "nope"),
        ] {
            let mut store = store();
            assert_eq!(try_commit(&mut store, write), not_found);
            assert_eq!(store.reader().snapshot().index(), 3, "nothing written");
        }
    }
}

mod eligibility_and_alloc_stop {
    use super::*;
    use ronin_server::commit::CommitError;
    use ronin_server::eval_writes::TRIGGER_ALLOC_STOP;
    use ronin_structs::Node;

    fn try_commit(store: &mut StateStore, write: Write) -> Result<Applied, CommitError> {
        let mut txn = store.txn(10).unwrap();
        let applied = apply(&mut txn, write, NOW)?;
        txn.commit();
        Ok(applied)
    }

    fn eligibility(node_id: &str, value: &str) -> Write {
        Write::Eligibility {
            node_id: node_id.into(),
            eligibility: value.into(),
            seed: None,
        }
    }

    fn stop(alloc_id: &str) -> Write {
        Write::StopAlloc {
            alloc_id: alloc_id.into(),
            eval_id: "s1".into(),
        }
    }

    // req: STS-4 (a node's eligibility is written and reported)
    #[test]
    fn eligibility_is_written() {
        let mut store = store();
        let mut txn = store.txn(4).unwrap();
        txn.upsert_node(Node {
            id: "n1".into(),
            scheduling_eligibility: "eligible".into(),
            create_index: 4,
            modify_index: 4,
            ..Default::default()
        });
        txn.commit();
        let applied = commit(&mut store, eligibility("n1", "ineligible"));
        let n = store.reader().snapshot().node("n1").unwrap().clone();
        assert_eq!(
            (
                n.scheduling_eligibility.as_str(),
                n.modify_index,
                n.create_index
            ),
            ("ineligible", 10, 4)
        );
        assert_eq!(applied.nodes, vec![n]);
        assert!(applied.evals.is_empty());
    }

    // req: STS-4 (an allocation stop marks it to migrate and evaluates its
    // job with alloc-stop)
    #[test]
    fn an_allocation_stop_marks_and_evaluates() {
        let mut store = store();
        let mut txn = store.txn(4).unwrap();
        txn.upsert_job(Job {
            job_modify_index: 2,
            priority: 70,
            ..job()
        });
        txn.commit();
        let applied = commit(&mut store, stop("a0"));
        let s = store.reader().snapshot();
        let a = s.alloc("a0").unwrap();
        assert_eq!(
            (
                a.desired_transition.migrate,
                a.modify_index,
                a.alloc_modify_index
            ),
            (Some(true), 10, 10)
        );
        let e = s.eval("s1").unwrap();
        assert_eq!(
            (
                e.triggered_by.as_str(),
                e.namespace.as_str(),
                e.job_id.as_str(),
                e.job_modify_index,
                e.priority,
                e.status.as_str()
            ),
            (TRIGGER_ALLOC_STOP, "default", "web", 2, 70, "pending")
        );
        assert_eq!(applied.evals.len(), 1);
    }

    // req: STS-4 (an allocation whose job is gone is evaluated from the
    // job it carries, or from its own namespace and job ID)
    #[test]
    fn an_allocation_stop_without_its_job() {
        for (carried, priority) in [
            (
                Some(Arc::new(Job {
                    priority: 60,
                    ..job()
                })),
                60,
            ),
            (None, 0),
        ] {
            let mut store = StateStore::new();
            let mut txn = store.txn(3).unwrap();
            txn.upsert_alloc(Allocation {
                job: carried,
                ..alloc("a0", 3)
            });
            txn.commit();
            commit(&mut store, stop("a0"));
            let s = store.reader().snapshot();
            let e = s.eval("s1").unwrap();
            assert_eq!(
                (e.namespace.as_str(), e.job_id.as_str(), e.priority),
                ("default", "web", priority)
            );
        }
    }

    // req: STS-4 (a write naming a missing node or allocation is refused)
    #[test]
    fn missing_nodes_and_allocations_are_not_found() {
        for (write, what, id) in [
            (eligibility("nope", "eligible"), "node", "nope"),
            (stop("nope"), "alloc", "nope"),
        ] {
            let mut store = store();
            assert_eq!(
                try_commit(&mut store, write),
                Err(CommitError::NotFound {
                    what,
                    id: id.into()
                })
            );
            assert_eq!(store.reader().snapshot().index(), 3);
        }
    }
}

mod review_fixes {
    use super::*;
    use ronin_server::commit::{CommitError, ERR_EVALUATE_PARAMETERIZED, ERR_EVALUATE_PERIODIC};
    use ronin_server::periodic::Launch;
    use ronin_structs::{ParameterizedJobConfig, PeriodicConfig};

    // req: STS-4 (a child's write refreshes its parent's Children)
    #[test]
    fn a_child_refreshes_its_parent() {
        let mut store = store();
        let mut txn = store.txn(4).unwrap();
        txn.upsert_job(Job {
            periodic: Some(Box::new(PeriodicConfig::default())),
            ..job()
        });
        txn.commit();
        let child = Job {
            id: "web/periodic-1".into(),
            parent_id: "web".into(),
            ..job()
        };
        let launch = Launch {
            child: Arc::new(child),
            launch_time: jiff::Timestamp::UNIX_EPOCH,
            forced: false,
        };
        commit(&mut store, Write::Launches(vec![(launch, "ev-1".into())]));
        let s = store.reader().snapshot();
        let summary = s.job_summary("default", "web").unwrap();
        let children = summary.children.as_ref().unwrap();
        assert_eq!(
            (children.pending, children.running, children.dead),
            (1, 0, 0)
        );
        assert_eq!(summary.modify_index, 10);
    }

    // req: STS-4 (a plan's copies carry only the plan's changes: what was
    // written since the plan was applied stays)
    #[test]
    fn a_plan_keeps_what_was_written_since() {
        let mut store = store();
        // As the applier saw it: a0 running, no transition; a1 running.
        let stale = |id: &str| Allocation {
            client_status: "running".into(),
            ..alloc(id, 3)
        };
        let mut txn = store.txn(4).unwrap();
        txn.upsert_alloc(stale("a1"));
        txn.upsert_alloc(Allocation {
            client_status: "lost".into(),
            ..stale("a2")
        });
        txn.commit();
        // Written since: a0 is marked to migrate, a1 failed on its client.
        let mut txn = store.txn(5).unwrap();
        txn.upsert_alloc(Allocation {
            desired_transition: DesiredTransition {
                migrate: Some(true),
                ..Default::default()
            },
            modify_index: 5,
            ..stale("a0")
        });
        txn.upsert_alloc(Allocation {
            client_status: "failed".into(),
            modify_index: 5,
            ..stale("a1")
        });
        txn.commit();
        let new_job = Job {
            priority: 70,
            ..job()
        };
        let result = PlanResult {
            committed: PlanRequest {
                upsert: by_node(vec![Allocation {
                    job: Some(Arc::new(new_job)),
                    followup_eval_id: "f1".into(),
                    ..stale("a0")
                }]),
                stop: by_node(vec![
                    Allocation {
                        desired_status: "stop".into(),
                        desired_description: "alloc not needed".into(),
                        ..stale("a1")
                    },
                    Allocation {
                        desired_status: "stop".into(),
                        client_status: "lost".into(),
                        ..stale("a2")
                    },
                ]),
                ..Default::default()
            },
            ..Default::default()
        };
        commit(&mut store, Write::Plan(ticket(), result));
        let s = store.reader().snapshot();
        let a0 = s.alloc("a0").unwrap();
        assert_eq!(a0.desired_transition.migrate, Some(true), "kept");
        assert_eq!(
            (
                a0.job.as_ref().unwrap().priority,
                a0.followup_eval_id.as_str()
            ),
            (70, "f1")
        );
        let a1 = s.alloc("a1").unwrap();
        assert_eq!(
            (
                a1.client_status.as_str(),
                a1.desired_status.as_str(),
                a1.desired_description.as_str()
            ),
            ("failed", "stop", "alloc not needed")
        );
        assert_eq!(s.alloc("a2").unwrap().client_status, "lost");
    }

    // req: STS-4 (a periodic or parameterized parent is not evaluated)
    #[test]
    fn parents_are_not_evaluated() {
        for (parent, err) in [
            (
                Job {
                    periodic: Some(Box::new(PeriodicConfig::default())),
                    ..job()
                },
                ERR_EVALUATE_PERIODIC,
            ),
            (
                Job {
                    parameterized_job: Some(Box::new(ParameterizedJobConfig::default())),
                    ..job()
                },
                ERR_EVALUATE_PARAMETERIZED,
            ),
        ] {
            let mut store = store();
            let mut txn = store.txn(4).unwrap();
            txn.upsert_job(parent);
            txn.commit();
            let mut txn = store.txn(10).unwrap();
            let got = apply(
                &mut txn,
                Write::Evaluate {
                    namespace: "default".into(),
                    job_id: "web".into(),
                    eval_id: "x1".into(),
                    force_reschedule: false,
                },
                NOW,
            );
            assert_eq!(got, Err(CommitError::Refused(err)));
        }
    }

    // req: STS-4 (a dispatched child keeps its parent's block but is
    // evaluated, stopped and evaluated again like any job, Q120)
    #[test]
    fn a_dispatched_child_is_evaluated() {
        let block = Some(Box::new(ParameterizedJobConfig::default()));
        for (child, evals) in [(true, 1), (false, 0)] {
            let mut store = store();
            let mut txn = store.txn(4).unwrap();
            txn.upsert_job(Job {
                parameterized_job: block.clone(),
                dispatched: child,
                parent_id: if child { "p".into() } else { String::new() },
                ..job()
            });
            txn.commit();
            let mut txn = store.txn(10).unwrap();
            let applied = apply(
                &mut txn,
                Write::Deregister {
                    namespace: "default".into(),
                    job_id: "web".into(),
                    purge: false,
                    eval_id: "x1".into(),
                },
                NOW,
            )
            .unwrap();
            assert_eq!(applied.evals.len(), evals, "child {child}");
        }
    }
}

mod deferred_minors {
    use super::*;
    use ronin_server::gc::{GcPlan, Target};
    use ronin_server::summary::refresh;
    use ronin_structs::TaskGroup;

    fn at(store: &mut StateStore, index: u64, write: Write) -> Applied {
        let mut txn = store.txn(index).unwrap();
        let applied = apply(&mut txn, write, NOW).unwrap();
        txn.commit();
        applied
    }

    fn grouped() -> Job {
        Job {
            task_groups: Some(vec![TaskGroup {
                name: "g".into(),
                count: 1,
                ..Default::default()
            }]),
            ..job()
        }
    }

    // req: STS-4 (GC refreshes the summaries of the jobs it collects from;
    // a job that ran stays dead once its allocations are gone)
    #[test]
    fn gc_refreshes_and_a_job_that_ran_stays_dead() {
        let mut store = StateStore::new();
        let mut txn = store.txn(3).unwrap();
        txn.upsert_job(grouped());
        txn.upsert_alloc(Allocation {
            client_status: "complete".into(),
            ..alloc("a0", 3)
        });
        txn.upsert_eval(eval("e0", "complete", 3));
        refresh(&mut txn, "default", "web");
        txn.commit();
        let s = store.reader().snapshot();
        assert_eq!(s.job("default", "web").unwrap().status, "dead");
        let complete = |s: &ronin_state::Snapshot| {
            s.job_summary("default", "web")
                .unwrap()
                .summary
                .as_ref()
                .unwrap()["g"]
                .complete
        };
        assert_eq!(complete(&s), 1);
        at(
            &mut store,
            10,
            Write::Gc(GcPlan {
                allocs: vec![Target {
                    id: "a0".into(),
                    modify_index: 3,
                }],
                evals: vec![Target {
                    id: "e0".into(),
                    modify_index: 3,
                }],
                ..Default::default()
            }),
        );
        let s = store.reader().snapshot();
        assert_eq!(complete(&s), 0, "recomputed");
        assert_eq!(s.job_summary("default", "web").unwrap().modify_index, 10);
        assert_eq!(s.job("default", "web").unwrap().status, "dead", "it ran");
    }

    // req: STS-4 (the job's current version carries its status, as the
    // recorded versions show; older versions keep theirs)
    #[test]
    fn the_current_version_follows_the_status() {
        let mut store = StateStore::new();
        let register = |job: Job| Write::Register {
            job: Box::new(job),
            eval_id: None,
            submission: ronin_server::commit::Submission::Carried,
        };
        at(&mut store, 1, register(grouped()));
        at(
            &mut store,
            2,
            register(Job {
                priority: 60,
                ..grouped()
            }),
        );
        let result = PlanResult {
            committed: PlanRequest {
                upsert: by_node(vec![alloc("a1", 0)]),
                ..Default::default()
            },
            ..Default::default()
        };
        at(&mut store, 3, Write::Plan(ticket(), result));
        let s = store.reader().snapshot();
        assert_eq!(s.job("default", "web").unwrap().status, "running");
        let v1 = s.job_version("default", "web", 1).unwrap();
        assert_eq!((v1.status.as_str(), v1.modify_index), ("running", 3));
        assert_eq!(
            s.job_version("default", "web", 0).unwrap().status,
            "pending"
        );
    }
}

mod revert_and_stability {
    use super::*;
    use ronin_server::commit::{
        CommitError, ERR_REVERT_CURRENT, ERR_REVERT_PRIOR, VersionRef, WHAT_JOB_VERSION,
    };
    use ronin_server::eval_writes::TRIGGER_JOB_REGISTER;
    use ronin_structs::{JobVersionTag, TaskGroup};

    fn sized(count: i64) -> Job {
        Job {
            task_groups: Some(vec![TaskGroup {
                name: "g".into(),
                count,
                ..Default::default()
            }]),
            ..job()
        }
    }

    fn write(store: &mut StateStore, w: Write) -> Result<Applied, CommitError> {
        let index = store.reader().snapshot().index() + 1;
        let mut txn = store.txn(index).unwrap();
        let applied = apply(&mut txn, w, NOW)?;
        txn.commit();
        Ok(applied)
    }

    fn register(store: &mut StateStore, job: Job) {
        write(
            store,
            Write::Register {
                job: Box::new(job),
                eval_id: None,
                submission: ronin_server::commit::Submission::Carried,
            },
        )
        .unwrap();
    }

    /// `web` at version 0 (count 1) and version 1 (count 3), at indexes 1
    /// and 2.
    fn two_versions() -> StateStore {
        let mut store = StateStore::new();
        register(&mut store, sized(1));
        register(&mut store, sized(3));
        store
    }

    fn revert(target: VersionRef, enforce_prior: Option<u64>) -> Write {
        Write::Revert {
            namespace: "default".into(),
            job_id: "web".into(),
            target,
            enforce_prior,
            eval_id: "rv".into(),
        }
    }

    fn count_of(j: &Job) -> i64 {
        j.task_groups.as_ref().unwrap()[0].count
    }

    // req: STS-4 (a revert registers the target version's spec as the next
    // version, not stable, with a job-register evaluation)
    #[test]
    fn revert_registers_the_target_spec_as_the_next_version() {
        let mut store = two_versions();
        let applied = write(&mut store, revert(VersionRef::Number(0), None)).unwrap();
        let s = store.reader().snapshot();
        let j = s.job("default", "web").unwrap();
        assert_eq!((j.version, count_of(j), j.stable), (2, 1, false));
        assert_eq!((j.job_modify_index, j.create_index), (3, 1));
        assert_eq!(s.job_version("default", "web", 2).unwrap().version, 2);
        let e = s.eval("rv").unwrap();
        assert_eq!(
            (e.triggered_by.as_str(), e.job_modify_index),
            (TRIGGER_JOB_REGISTER, 3)
        );
        assert_eq!((applied.jobs.len(), applied.evals.len()), (1, 1));
    }

    // req: STS-4 (EnforcePriorVersion is checked against the state the
    // write applies to: a register in between makes the revert fail)
    #[test]
    fn enforce_prior_version_is_checked_in_the_write() {
        let mut store = two_versions();
        // The route read version 1; a register lands first.
        register(&mut store, sized(5));
        let index = store.reader().snapshot().index();
        assert_eq!(
            write(&mut store, revert(VersionRef::Number(0), Some(1))).unwrap_err(),
            CommitError::Rejected(ERR_REVERT_PRIOR.to_owned())
        );
        assert_eq!(store.reader().snapshot().index(), index, "nothing written");
        write(&mut store, revert(VersionRef::Number(0), Some(2))).unwrap();
        assert_eq!(
            store
                .reader()
                .snapshot()
                .job("default", "web")
                .unwrap()
                .version,
            3
        );
    }

    // req: STS-4 (a revert by tag selects the tagged version; unknown
    // versions and tags are not found)
    #[test]
    fn revert_by_tag() {
        let mut store = StateStore::new();
        register(
            &mut store,
            Job {
                version_tag: Some(Box::new(JobVersionTag {
                    name: "golden".into(),
                    ..Default::default()
                })),
                ..sized(1)
            },
        );
        register(&mut store, sized(3));
        write(&mut store, revert(VersionRef::Tag("golden".into()), None)).unwrap();
        let s = store.reader().snapshot();
        let j = s.job("default", "web").unwrap();
        assert_eq!((j.version, count_of(j)), (2, 1));
        assert!(j.version_tag.is_none(), "the tag stays with version 0");
        for target in [VersionRef::Tag("nope".into()), VersionRef::Number(9)] {
            assert_eq!(
                write(&mut store, revert(target, None)).unwrap_err(),
                CommitError::NotFound {
                    what: WHAT_JOB_VERSION,
                    id: "web".into()
                }
            );
        }
        let missing = Write::Revert {
            namespace: "default".into(),
            job_id: "gone".into(),
            target: VersionRef::Number(0),
            enforce_prior: None,
            eval_id: "rv".into(),
        };
        assert!(matches!(
            write(&mut store, missing).unwrap_err(),
            CommitError::NotFound { what: "job", .. }
        ));
    }

    // req: STS-4 (a revert to a stable version is not stable itself)
    #[test]
    fn a_reverted_version_is_not_stable() {
        let mut store = two_versions();
        write(
            &mut store,
            Write::Stability {
                namespace: "default".into(),
                job_id: "web".into(),
                version: 0,
                stable: true,
            },
        )
        .unwrap();
        write(&mut store, revert(VersionRef::Number(0), None)).unwrap();
        let s = store.reader().snapshot();
        assert!(!s.job("default", "web").unwrap().stable);
        assert!(s.job_version("default", "web", 0).unwrap().stable);
    }

    // req: STS-4 (the current version is no revert target)
    #[test]
    fn revert_to_the_current_version_is_rejected() {
        let mut store = two_versions();
        assert_eq!(
            write(&mut store, revert(VersionRef::Number(1), None)).unwrap_err(),
            CommitError::Rejected(ERR_REVERT_CURRENT.to_owned())
        );
    }

    // req: STS-4 (a periodic parent is reverted without an evaluation)
    #[test]
    fn a_parent_reverts_without_an_evaluation() {
        let mut store = StateStore::new();
        let parent = |count| Job {
            periodic: Some(Box::new(ronin_structs::PeriodicConfig::default())),
            r#type: "batch".into(),
            ..sized(count)
        };
        register(&mut store, parent(1));
        register(&mut store, parent(2));
        let applied = write(&mut store, revert(VersionRef::Number(0), None)).unwrap();
        assert!(applied.evals.is_empty());
        assert!(store.reader().snapshot().eval("rv").is_none());
    }

    fn stability(version: u64, stable: bool) -> Write {
        Write::Stability {
            namespace: "default".into(),
            job_id: "web".into(),
            version,
            stable,
        }
    }

    // req: STS-4 (stability marks the version and, for the current one,
    // the job; the job's spec index stays)
    #[test]
    fn stability_marks_the_version_and_the_current_job() {
        let mut store = two_versions();
        write(&mut store, stability(1, true)).unwrap();
        let s = store.reader().snapshot();
        let j = s.job("default", "web").unwrap();
        assert_eq!((j.stable, j.modify_index, j.job_modify_index), (true, 3, 2));
        let v = s.job_version("default", "web", 1).unwrap();
        assert_eq!((v.stable, v.modify_index), (true, 3));
        write(&mut store, stability(1, false)).unwrap();
        assert!(
            !store
                .reader()
                .snapshot()
                .job("default", "web")
                .unwrap()
                .stable
        );
    }

    // req: STS-4 (stability of an older version leaves the job alone)
    #[test]
    fn stability_of_an_old_version_leaves_the_job() {
        let mut store = two_versions();
        write(&mut store, stability(0, true)).unwrap();
        let s = store.reader().snapshot();
        let j = s.job("default", "web").unwrap();
        assert_eq!((j.stable, j.modify_index), (false, 2));
        assert!(s.job_version("default", "web", 0).unwrap().stable);
        assert_eq!(
            write(&mut store, stability(7, true)).unwrap_err(),
            CommitError::NotFound {
                what: WHAT_JOB_VERSION,
                id: "web".into()
            }
        );
    }
}

mod scale {
    use super::*;
    use ronin_server::commit::{
        CommitError, ERR_SCALE_BOUNDS, ERR_SCALE_DEPLOYMENT, ERR_SCALE_INDEX,
        ERR_SCALE_NO_SUCH_GROUP,
    };
    use ronin_server::eval_writes::TRIGGER_JOB_SCALING;
    use ronin_structs::{ScalingPolicy, TaskGroup};

    fn sized(count: i64, scaling: Option<(i64, i64)>) -> Job {
        Job {
            task_groups: Some(vec![TaskGroup {
                name: "g".into(),
                count,
                scaling: scaling.map(|(min, max)| {
                    Box::new(ScalingPolicy {
                        min,
                        max,
                        enabled: true,
                        ..Default::default()
                    })
                }),
                ..Default::default()
            }]),
            ..job()
        }
    }

    fn write(store: &mut StateStore, w: Write) -> Result<Applied, CommitError> {
        let index = store.reader().snapshot().index() + 1;
        let mut txn = store.txn(index).unwrap();
        let applied = apply(&mut txn, w, NOW)?;
        txn.commit();
        Ok(applied)
    }

    /// `web` (count 1, version 0) at index 1.
    fn stored(scaling: Option<(i64, i64)>) -> StateStore {
        let mut store = StateStore::new();
        write(
            &mut store,
            Write::Register {
                job: Box::new(sized(1, scaling)),
                eval_id: None,
                submission: ronin_server::commit::Submission::Carried,
            },
        )
        .unwrap();
        store
    }

    fn scale(group: &str, count: i64, enforce_index: Option<u64>) -> Write {
        Write::Scale {
            namespace: "default".into(),
            job_id: "web".into(),
            group: group.into(),
            count,
            enforce_index,
        }
    }

    fn scaling_eval(job_id: &str) -> Write {
        Write::ScalingEval {
            namespace: "default".into(),
            job_id: job_id.into(),
            eval_id: "sc".into(),
        }
    }

    fn current(store: &StateStore) -> (u64, i64) {
        let s = store.reader().snapshot();
        let j = s.job("default", "web").unwrap();
        (j.version, j.task_groups.as_ref().unwrap()[0].count)
    }

    // req: STS-4 (a scale writes the job with the new count as the next
    // version, without an evaluation; its job-scaling evaluation is the
    // next write, naming the job's JobModifyIndex; a scaling event takes
    // the index after and writes nothing: recorded `backlog` `scale-two`,
    // `scale-two-done`; plan Q42, Q134)
    #[test]
    fn scale_registers_the_new_count() {
        let mut store = stored(None);
        let applied = write(&mut store, scale("g", 4, None)).unwrap();
        assert_eq!(current(&store), (1, 4));
        assert_eq!((applied.jobs.len(), applied.evals.len()), (1, 0));
        assert_eq!(store.reader().snapshot().evals().count(), 0);
        let applied = write(&mut store, scaling_eval("web")).unwrap();
        let s = store.reader().snapshot();
        let e = s.eval("sc").unwrap();
        assert_eq!(
            (
                e.triggered_by.as_str(),
                e.job_modify_index,
                e.create_index,
                e.status.as_str()
            ),
            (TRIGGER_JOB_SCALING, 2, 3, "pending")
        );
        assert_eq!((e.create_time, e.modify_time), (NOW, NOW));
        assert_eq!(applied.evals.len(), 1);
        let job = s.job("default", "web").unwrap();
        assert_eq!(
            (job.job_modify_index, job.modify_index),
            (2, 2),
            "a pending job stays as written (recorded `sc-read`)"
        );
        let before = store.reader().snapshot();
        let applied = write(
            &mut store,
            Write::ScalingEvent {
                namespace: "default".into(),
                job_id: "web".into(),
            },
        )
        .unwrap();
        assert_eq!(applied, Applied::default());
        let s = store.reader().snapshot();
        assert_eq!(s.index(), 4);
        for table in ronin_state::Table::ALL {
            assert_eq!(s.table_index(table), before.table_index(table), "{table:?}");
        }
    }

    // req: STS-4 (the same count writes a new version all the same:
    // recorded `backlog` `scale-same`, `sc-versions`; plan Q134)
    #[test]
    fn scale_to_the_same_count_writes_a_version() {
        let mut store = stored(None);
        let applied = write(&mut store, scale("g", 1, None)).unwrap();
        assert_eq!(current(&store), (1, 1));
        let s = store.reader().snapshot();
        let job = s.job("default", "web").unwrap();
        assert_eq!((job.job_modify_index, job.modify_index), (2, 2));
        assert_eq!(s.job_versions("default", "web").count(), 2);
        assert_eq!(applied.jobs[0].job_modify_index, 2);
        write(&mut store, scale("g", 1, Some(2))).unwrap();
        assert_eq!(current(&store), (2, 1), "EnforceIndex the first's");
    }

    // req: STS-4 (a scaling evaluation of a parent, or of a job gone
    // meanwhile, writes none)
    #[test]
    fn no_scaling_evaluation_without_a_job_to_evaluate() {
        let mut store = StateStore::new();
        write(
            &mut store,
            Write::Register {
                job: Box::new(Job {
                    periodic: Some(Box::default()),
                    ..sized(1, None)
                }),
                eval_id: None,
                submission: ronin_server::commit::Submission::Carried,
            },
        )
        .unwrap();
        for id in ["web", "gone"] {
            let applied = write(&mut store, scaling_eval(id)).unwrap();
            assert!(applied.evals.is_empty(), "{id}");
        }
        assert_eq!(store.reader().snapshot().evals().count(), 0);
    }

    // req: STS-4 (0 is a valid count)
    #[test]
    fn scale_to_zero() {
        let mut store = stored(None);
        write(&mut store, scale("g", 0, None)).unwrap();
        assert_eq!(current(&store), (1, 0));
    }

    // req: STS-4 (an active deployment blocks scaling; a finished one does
    // not)
    #[test]
    fn scale_is_rejected_during_a_deployment() {
        let mut store = stored(None);
        let deployment = |status: &str| Deployment {
            id: "d1".into(),
            namespace: "default".into(),
            job_id: "web".into(),
            status: status.into(),
            ..Default::default()
        };
        {
            let mut txn = store.txn(2).unwrap();
            txn.upsert_deployment(deployment("running"));
            txn.commit();
        }
        assert_eq!(
            write(&mut store, scale("g", 3, None)).unwrap_err(),
            CommitError::Rejected(ERR_SCALE_DEPLOYMENT.to_owned())
        );
        {
            let mut txn = store.txn(3).unwrap();
            txn.upsert_deployment(deployment("successful"));
            txn.commit();
        }
        write(&mut store, scale("g", 3, None)).unwrap();
        assert_eq!(current(&store), (1, 3));
    }

    // req: STS-4 (a count outside the group's scaling policy is rejected)
    #[test]
    fn scale_respects_the_policy_bounds() {
        let mut store = stored(Some((1, 3)));
        for count in [0, 4] {
            assert_eq!(
                write(&mut store, scale("g", count, None)).unwrap_err(),
                CommitError::Rejected(ERR_SCALE_BOUNDS.to_owned()),
                "{count}"
            );
        }
        write(&mut store, scale("g", 3, None)).unwrap();
        assert_eq!(current(&store), (1, 3));
        write(&mut store, scale("g", 1, None)).unwrap();
        assert_eq!(current(&store), (2, 1));
    }

    // req: STS-4 (EnforceIndex compares with the job's JobModifyIndex in
    // the write)
    #[test]
    fn enforce_index_is_checked() {
        let mut store = stored(None);
        assert_eq!(
            write(&mut store, scale("g", 2, Some(7))).unwrap_err(),
            CommitError::Rejected(ERR_SCALE_INDEX.to_owned())
        );
        write(&mut store, scale("g", 2, Some(1))).unwrap();
        assert_eq!(current(&store), (1, 2));
    }

    // req: STS-4 (a group the job does not have, and a missing job)
    #[test]
    fn an_unknown_group_is_rejected() {
        let mut store = stored(None);
        assert_eq!(
            write(&mut store, scale("nope", 2, None)).unwrap_err(),
            CommitError::Rejected(ERR_SCALE_NO_SUCH_GROUP.to_owned())
        );
        let missing = Write::Scale {
            namespace: "default".into(),
            job_id: "gone".into(),
            group: "g".into(),
            count: 1,
            enforce_index: None,
        };
        assert!(matches!(
            write(&mut store, missing).unwrap_err(),
            CommitError::NotFound { what: "job", .. }
        ));
    }
}

mod dispatch {
    use super::*;
    use ronin_server::commit::CommitError;
    use ronin_server::dispatch::DispatchRequest;
    use ronin_server::eval_writes::TRIGGER_JOB_REGISTER;
    use ronin_structs::ParameterizedJobConfig;

    fn write(store: &mut StateStore, w: Write) -> Result<Applied, CommitError> {
        let index = store.reader().snapshot().index() + 1;
        let mut txn = store.txn(index).unwrap();
        let applied = apply(&mut txn, w, NOW)?;
        txn.commit();
        Ok(applied)
    }

    fn parent() -> Job {
        Job {
            id: "param".into(),
            r#type: "batch".into(),
            parameterized_job: Some(Box::new(ParameterizedJobConfig::default())),
            ..job()
        }
    }

    /// A dispatch of `param` at second 1 with ID suffix `suffix`.
    fn dispatch(suffix: &str, token: &str) -> Write {
        Write::Dispatch {
            namespace: "default".into(),
            parent_id: "param".into(),
            request: DispatchRequest {
                idempotency_token: token.into(),
                ..DispatchRequest::default()
            },
            now_unix: 1,
            suffix: suffix.into(),
            eval_id: format!("e-{suffix}"),
        }
    }

    fn register(store: &mut StateStore, job: Job) {
        write(
            store,
            Write::Register {
                job: Box::new(job),
                eval_id: None,
                submission: ronin_server::commit::Submission::Carried,
            },
        )
        .unwrap();
    }

    /// The parameterized `param` at index 1.
    fn stored() -> StateStore {
        let mut store = StateStore::new();
        register(&mut store, parent());
        store
    }

    // req: STS-4 (a dispatch derives the child from the stored parent and
    // registers it with a job-register evaluation; the parent's summary
    // counts it)
    #[test]
    fn dispatch_registers_the_child_and_its_evaluation() {
        let mut store = stored();
        let applied = write(&mut store, dispatch("a", "")).unwrap();
        let s = store.reader().snapshot();
        let c = s.job("default", "param/dispatch-1-a").unwrap();
        assert_eq!(
            (c.version, c.create_index, c.status.as_str()),
            (0, 2, "pending")
        );
        assert!(c.dispatched);
        let e = s.eval("e-a").unwrap();
        assert_eq!(
            (e.triggered_by.as_str(), e.job_id.as_str()),
            (TRIGGER_JOB_REGISTER, "param/dispatch-1-a")
        );
        assert_eq!(applied.evals.len(), 1);
        let summary = s.job_summary("default", "param").unwrap();
        assert_eq!(summary.children.as_ref().unwrap().pending, 1);
    }

    // req: STS-4 (a second child with the same idempotency token is not
    // written; the write names the first)
    #[test]
    fn a_second_dispatch_with_the_token_is_a_duplicate() {
        let mut store = stored();
        write(&mut store, dispatch("a", "tok")).unwrap();
        let index = store.reader().snapshot().index();
        assert_eq!(
            write(&mut store, dispatch("b", "tok")).unwrap_err(),
            CommitError::Duplicate {
                id: "param/dispatch-1-a".into(),
                create_index: 2
            }
        );
        assert_eq!(store.reader().snapshot().index(), index);
        write(&mut store, dispatch("c", "other")).unwrap();
        write(&mut store, dispatch("d", "")).unwrap();
        write(&mut store, dispatch("e", "")).unwrap();
        assert_eq!(
            store
                .reader()
                .snapshot()
                .children("default", "param")
                .count(),
            4
        );
    }

    // req: STS-4 (the parent is checked in the write: stopped, no longer
    // parameterized, or gone)
    #[test]
    fn a_parent_stopped_before_the_write_is_rejected() {
        let mut store = stored();
        register(
            &mut store,
            Job {
                stop: true,
                ..parent()
            },
        );
        assert_eq!(
            write(&mut store, dispatch("a", "")).unwrap_err(),
            CommitError::Rejected("can't dispatch a stopped job".into())
        );
        register(
            &mut store,
            Job {
                parameterized_job: None,
                ..parent()
            },
        );
        assert_eq!(
            write(&mut store, dispatch("a", "")).unwrap_err(),
            CommitError::Rejected("job is not parameterized".into())
        );
        let orphan = Write::Dispatch {
            namespace: "default".into(),
            parent_id: "gone".into(),
            request: DispatchRequest::default(),
            now_unix: 1,
            suffix: "a".into(),
            eval_id: "e".into(),
        };
        assert!(matches!(
            write(&mut store, orphan).unwrap_err(),
            CommitError::NotFound { what: "job", .. }
        ));
    }

    // req: STS-4 (the stored parent's meta and payload rules apply in the
    // write: a register that adds a required key between the route's read
    // and the write refuses the dispatch)
    #[test]
    fn the_write_applies_the_stored_parents_rules() {
        let mut store = stored();
        register(
            &mut store,
            Job {
                parameterized_job: Some(Box::new(ParameterizedJobConfig {
                    meta_required: Some(vec!["k".into()]),
                    ..ParameterizedJobConfig::default()
                })),
                ..parent()
            },
        );
        assert_eq!(
            write(&mut store, dispatch("a", "")).unwrap_err(),
            CommitError::Rejected("missing required meta keys: k".into())
        );
    }
}

mod forced_launches {
    use super::*;
    use ronin_server::Launch;
    use ronin_server::commit::{CommitError, ERR_PARENT_STOPPED};
    use ronin_structs::PeriodicConfig;

    fn write(store: &mut StateStore, w: Write) -> Result<Applied, CommitError> {
        let index = store.reader().snapshot().index() + 1;
        let mut txn = store.txn(index).unwrap();
        let applied = apply(&mut txn, w, NOW)?;
        txn.commit();
        Ok(applied)
    }

    fn parent(stop: bool) -> Job {
        Job {
            id: "cron".into(),
            r#type: "batch".into(),
            periodic: Some(Box::new(PeriodicConfig::default())),
            stop,
            ..job()
        }
    }

    fn launch() -> Launch {
        Launch {
            child: Arc::new(Job {
                id: "cron/periodic-1".into(),
                parent_id: "cron".into(),
                periodic: None,
                ..parent(false)
            }),
            launch_time: jiff::Timestamp::from_second(1).unwrap(),
            forced: true,
        }
    }

    fn with_parent(stop: bool) -> StateStore {
        let mut store = StateStore::new();
        write(
            &mut store,
            Write::Register {
                job: Box::new(parent(stop)),
                eval_id: None,
                submission: ronin_server::commit::Submission::Carried,
            },
        )
        .unwrap();
        store
    }

    // req: STS-4 (an outbox launch whose parent was stopped or purged in
    // the meantime is skipped, not written and not an error)
    #[test]
    fn a_launch_of_a_stopped_or_gone_parent_is_skipped() {
        for mut store in [with_parent(true), StateStore::new()] {
            let applied =
                write(&mut store, Write::Launches(vec![(launch(), "l1".into())])).unwrap();
            assert!(applied.evals.is_empty());
            assert!(
                store
                    .reader()
                    .snapshot()
                    .job("default", "cron/periodic-1")
                    .is_none()
            );
        }
        let mut store = with_parent(false);
        write(&mut store, Write::Launches(vec![(launch(), "l1".into())])).unwrap();
        assert!(
            store
                .reader()
                .snapshot()
                .job("default", "cron/periodic-1")
                .is_some()
        );
    }

    // req: STS-4 (a forced launch re-checks its parent in the write: gone
    // is not found, stopped is refused)
    #[test]
    fn a_forced_launch_rechecks_its_parent() {
        let forced = || Write::Forced {
            launch: launch(),
            eval_id: "f1".into(),
        };
        assert!(matches!(
            write(&mut StateStore::new(), forced()).unwrap_err(),
            CommitError::NotFound { what: "job", .. }
        ));
        assert_eq!(
            write(&mut with_parent(true), forced()).unwrap_err(),
            CommitError::Refused(ERR_PARENT_STOPPED)
        );
        let mut store = with_parent(false);
        let applied = write(&mut store, forced()).unwrap();
        assert_eq!(applied.evals[0].id, "f1");
        assert!(
            store
                .reader()
                .snapshot()
                .job("default", "cron/periodic-1")
                .is_some()
        );
    }
}

/// A completion of the drain of `id` that started at the zero time.
fn done(id: &str) -> ronin_server::DrainCompletion {
    ronin_server::DrainCompletion {
        node_id: id.into(),
        started_at: ronin_structs::go::GoTime::default(),
        deadline_reached: false,
    }
}

// req: API-009 (a scheduler configuration write replaces the whole
// configuration and keeps its CreateIndex; a cas mismatch changes nothing;
// jobs HTTP API plan Q95)
#[test]
fn scheduler_config_writes() {
    use ronin_structs::SchedulerConfiguration;
    let mut store = StateStore::new();
    ronin_server::node_pools::bootstrap(&mut store);
    let spread = || {
        Box::new(SchedulerConfiguration {
            scheduler_algorithm: "spread".into(),
            ..Default::default()
        })
    };
    let mut txn = store.txn(2).unwrap();
    let a = apply(
        &mut txn,
        Write::SchedulerConfig {
            config: spread(),
            cas: Some(9),
        },
        0,
    )
    .unwrap();
    assert_eq!(a.updated, Some(false));
    assert_eq!(
        txn.state().scheduler_config().unwrap().scheduler_algorithm,
        "binpack"
    );
    let a = apply(
        &mut txn,
        Write::SchedulerConfig {
            config: spread(),
            cas: Some(1),
        },
        0,
    )
    .unwrap();
    assert_eq!(a.updated, Some(true));
    let cfg = txn.state().scheduler_config().unwrap().clone();
    assert_eq!(
        (
            cfg.scheduler_algorithm.as_str(),
            cfg.create_index,
            cfg.modify_index
        ),
        ("spread", 1, 2)
    );
    txn.commit();
    // Without a stored configuration, only cas 0 (or none) writes.
    let mut empty = StateStore::new();
    let mut txn = empty.txn(1).unwrap();
    let a = apply(
        &mut txn,
        Write::SchedulerConfig {
            config: spread(),
            cas: Some(0),
        },
        0,
    )
    .unwrap();
    assert_eq!(a.updated, Some(true));
    assert_eq!(txn.state().scheduler_config().unwrap().create_index, 1);
}

// req: API-009 (the bootstrap writes the recorded fresh autopilot
// configuration at index 1; plan Q104)
#[test]
fn the_fresh_autopilot_config_as_recorded() {
    let mut store = StateStore::new();
    ronin_server::node_pools::bootstrap(&mut store);
    let cfg = store
        .reader()
        .snapshot()
        .autopilot_config()
        .unwrap()
        .clone();
    assert_eq!(
        *cfg,
        ronin_structs::autopilot::AutopilotConfig {
            create_index: 1,
            modify_index: 1,
            ..Default::default()
        }
    );
    assert_eq!(cfg.last_contact_threshold, 200_000_000);
    assert!(cfg.cleanup_dead_servers);
    // The rest of the bootstrap sits at the same index.
    let state = store.reader().snapshot();
    let ns = state.namespace("default").unwrap();
    assert_eq!((ns.create_index, ns.modify_index), (1, 1));
}

// req: API-009 (an autopilot write replaces the whole configuration and
// keeps its CreateIndex; a cas mismatch changes nothing; plan Q104)
#[test]
fn an_autopilot_cas_mismatch_takes_an_index_and_changes_nothing() {
    use ronin_structs::autopilot::AutopilotConfig;
    let mut store = StateStore::new();
    ronin_server::node_pools::bootstrap(&mut store);
    let seven = || {
        Box::new(AutopilotConfig {
            max_trailing_logs: 7,
            cleanup_dead_servers: false,
            ..Default::default()
        })
    };
    let mut txn = store.txn(2).unwrap();
    let a = apply(
        &mut txn,
        Write::AutopilotConfig {
            config: seven(),
            cas: Some(9),
        },
        0,
    )
    .unwrap();
    assert_eq!(a.updated, Some(false));
    assert_eq!(
        txn.state().autopilot_config().unwrap().max_trailing_logs,
        250
    );
    txn.commit();
    let mut txn = store.txn(3).unwrap();
    let a = apply(
        &mut txn,
        Write::AutopilotConfig {
            config: seven(),
            cas: Some(1),
        },
        0,
    )
    .unwrap();
    assert_eq!(a.updated, Some(true));
    let cfg = txn.state().autopilot_config().unwrap().clone();
    assert_eq!(
        (cfg.max_trailing_logs, cfg.create_index, cfg.modify_index),
        (7, 1, 3)
    );
    // Without cas it always replaces; on a store without one, it creates.
    let mut fresh = StateStore::new();
    let mut txn = fresh.txn(5).unwrap();
    let a = apply(
        &mut txn,
        Write::AutopilotConfig {
            config: seven(),
            cas: None,
        },
        0,
    )
    .unwrap();
    assert_eq!(a.updated, Some(true));
    let cfg = txn.state().autopilot_config().unwrap().clone();
    assert_eq!((cfg.create_index, cfg.modify_index), (5, 5));
}

mod submissions {
    use super::*;
    use ronin_server::commit::{CommitError, JOB_TRACKED_VERSIONS, Submission, VersionRef};
    use ronin_structs::JobSubmission;

    fn sent(source: &str) -> Box<JobSubmission> {
        Box::new(JobSubmission {
            source: source.into(),
            format: "hcl2".into(),
            variables: "x = 1".into(),
            variable_flags: Some(IndexMap::from([("a".to_owned(), "1".to_owned())])),
            ..Default::default()
        })
    }

    /// `job()` at priority `priority`: each priority is another version.
    fn at_priority(priority: i64) -> Job {
        Job { priority, ..job() }
    }

    fn write(store: &mut StateStore, w: Write) -> Result<Applied, CommitError> {
        let index = store.reader().snapshot().index() + 1;
        let mut txn = store.txn(index).unwrap();
        if txn.state().namespace("default").is_none() {
            txn.upsert_namespace(ronin_structs::Namespace {
                name: "default".into(),
                ..Default::default()
            });
        }
        let applied = apply(&mut txn, w, NOW)?;
        txn.commit();
        Ok(applied)
    }

    fn register(store: &mut StateStore, job: Job, submission: Option<Box<JobSubmission>>) {
        let submission = submission.map_or(Submission::Carried, Submission::Sent);
        register_as(store, job, submission);
    }

    fn register_as(store: &mut StateStore, job: Job, submission: Submission) {
        write(
            store,
            Write::Register {
                job: Box::new(job),
                eval_id: None,
                submission,
            },
        )
        .unwrap();
    }

    fn deregister(store: &mut StateStore, purge: bool) {
        write(
            store,
            Write::Deregister {
                namespace: "default".into(),
                job_id: "web".into(),
                purge,
                eval_id: format!("dr{}", store.reader().snapshot().index()),
            },
        )
        .unwrap();
    }

    fn revert(store: &mut StateStore, version: u64) -> Result<Applied, CommitError> {
        write(
            store,
            Write::Revert {
                namespace: "default".into(),
                job_id: "web".into(),
                target: VersionRef::Number(version),
                enforce_prior: None,
                eval_id: "rv".into(),
            },
        )
    }

    /// `(Version, JobModifyIndex, Source)` of each stored submission.
    fn stored(store: &StateStore) -> Vec<(u64, u64, String)> {
        store
            .reader()
            .snapshot()
            .job_submissions("default", "web")
            .map(|s| (s.version, s.job_modify_index, s.source.clone()))
            .collect()
    }

    fn versions(store: &StateStore) -> Vec<u64> {
        store
            .reader()
            .snapshot()
            .job_versions("default", "web")
            .map(|j| j.version)
            .collect()
    }

    // req: STS-4 (a registration stores its submission as the job's
    // version, at the write's index, with the job's ID and namespace)
    #[test]
    fn a_registration_stores_its_submission() {
        let mut store = StateStore::new();
        register(&mut store, job(), Some(sent("X")));
        let s = store.reader().snapshot();
        let got = s.job_submission("default", "web", 0).unwrap();
        assert_eq!(
            got.as_ref(),
            &JobSubmission {
                job_id: "web".into(),
                namespace: "default".into(),
                version: 0,
                job_modify_index: 1,
                ..*sent("X")
            }
        );
        assert_eq!(s.table_index(ronin_state::Table::JobSubmission), 1);
    }

    // req: STS-4 (a new version written without a submission carries the
    // previous one forward as its own; recorded `system.toml` sj-v1,
    // sj-stop)
    #[test]
    fn a_new_version_carries_the_submission_forward() {
        let mut store = StateStore::new();
        register(&mut store, job(), Some(sent("X")));
        register(&mut store, at_priority(60), None);
        deregister(&mut store, false);
        assert_eq!(
            stored(&store),
            [(0, 1, "X".into()), (1, 2, "X".into()), (2, 3, "X".into())]
        );
        // One sent with a changed registration replaces it.
        register(&mut store, at_priority(70), Some(sent("Y")));
        assert_eq!(stored(&store)[3], (3, 4, "Y".into()));
    }

    // req: STS-4 (a changed registration whose source was discarded as
    // oversized stores none for its version, and carries none forward;
    // the older versions keep theirs; plan Q124, provisional)
    #[test]
    fn a_discarded_source_stores_none_for_the_new_version() {
        let mut store = StateStore::new();
        register(&mut store, job(), Some(sent("X")));
        register_as(&mut store, at_priority(60), Submission::Discarded);
        assert_eq!(versions(&store), [0, 1]);
        assert_eq!(stored(&store), [(0, 1, "X".into())]);
    }

    // req: STS-4 (a discarded source still prunes the oldest versions,
    // as any new version does; plan Q124, Q125)
    #[test]
    fn a_discarded_source_still_prunes() {
        let mut store = StateStore::new();
        for p in 50..=56 {
            register(&mut store, at_priority(p), Some(sent("X")));
        }
        register_as(&mut store, at_priority(10), Submission::Discarded);
        let tracked = JOB_TRACKED_VERSIONS as u64;
        assert_eq!(versions(&store), (2..=tracked + 1).collect::<Vec<_>>());
        let have: Vec<u64> = stored(&store).into_iter().map(|s| s.0).collect();
        assert_eq!(have, (2..=tracked).collect::<Vec<_>>());
    }

    // req: STS-4 (an unchanged registration writes no version and keeps
    // the stored submission; recorded `system.toml` sj-unchanged)
    #[test]
    fn an_unchanged_registration_keeps_the_stored_submission() {
        let mut store = StateStore::new();
        register(&mut store, job(), Some(sent("X")));
        register(&mut store, job(), Some(sent("Y")));
        assert_eq!(stored(&store), [(0, 1, "X".into())]);
    }

    // req: STS-4 (a revert copies the submission of the version it
    // reverts to; recorded `system.toml` sj-revert)
    #[test]
    fn a_revert_copies_the_reverted_version() {
        let mut store = StateStore::new();
        register(&mut store, job(), Some(sent("A")));
        register(&mut store, at_priority(60), Some(sent("B")));
        revert(&mut store, 0).unwrap();
        assert_eq!(
            stored(&store),
            [(0, 1, "A".into()), (1, 2, "B".into()), (2, 3, "A".into())]
        );
    }

    // req: STS-4 (a version without a submission carries none forward,
    // and a revert to it copies none)
    #[test]
    fn a_version_without_a_submission_has_none_to_carry() {
        let mut store = StateStore::new();
        register(&mut store, job(), None);
        register(&mut store, at_priority(60), Some(sent("B")));
        revert(&mut store, 0).unwrap();
        assert_eq!(stored(&store), [(1, 2, "B".into())]);
        register(&mut store, at_priority(70), None);
        assert_eq!(stored(&store), [(1, 2, "B".into())]);
    }

    // req: STS-4 (a purge deletes every submission of the job; recorded
    // `system.toml` sj-purged)
    #[test]
    fn a_purge_deletes_every_submission() {
        let mut store = StateStore::new();
        register(&mut store, job(), Some(sent("X")));
        register(&mut store, at_priority(60), None);
        deregister(&mut store, true);
        assert_eq!(stored(&store), []);
    }

    // req: STS-4 (a job registered again after its purge starts without
    // the old source)
    #[test]
    fn a_purged_job_registered_again_has_no_old_source() {
        let mut store = StateStore::new();
        register(&mut store, job(), Some(sent("X")));
        deregister(&mut store, true);
        register(&mut store, job(), None);
        assert_eq!(stored(&store), []);
        assert_eq!(versions(&store), [0]);
    }

    // req: STS-4 (a job keeps its six newest versions and their
    // submissions; recorded `system.toml` pv-versions, plan Q125)
    #[test]
    fn only_six_versions_are_kept() {
        assert_eq!(JOB_TRACKED_VERSIONS, 6);
        let mut store = StateStore::new();
        for v in 0..9 {
            register(
                &mut store,
                at_priority(50 + v),
                Some(sent(&format!("# {v}"))),
            );
        }
        assert_eq!(versions(&store), [3, 4, 5, 6, 7, 8]);
        let kept: Vec<u64> = stored(&store).into_iter().map(|(v, _, _)| v).collect();
        assert_eq!(kept, [3, 4, 5, 6, 7, 8]);
        assert_eq!(stored(&store)[0], (3, 4, "# 3".into()));
        // A stop prunes too.
        deregister(&mut store, false);
        assert_eq!(versions(&store), [4, 5, 6, 7, 8, 9]);
        assert_eq!(stored(&store)[5], (9, 10, "# 8".into()));
    }

    // req: STS-4 (a revert to a pruned version is refused as one to an
    // unknown version; plan Q125)
    #[test]
    fn a_revert_to_a_pruned_version_is_refused() {
        let mut store = StateStore::new();
        for v in 0..7 {
            register(&mut store, at_priority(50 + v), None);
        }
        assert_eq!(versions(&store), [1, 2, 3, 4, 5, 6]);
        assert_eq!(
            revert(&mut store, 0).unwrap_err(),
            CommitError::NotFound {
                what: ronin_server::commit::WHAT_JOB_VERSION,
                id: "web".into()
            }
        );
        revert(&mut store, 1).unwrap();
        assert_eq!(versions(&store), [2, 3, 4, 5, 6, 7]);
    }

    // req: STS-4 (a scale that writes a new version carries the
    // submission forward; plan Q124, provisional)
    #[test]
    fn a_scale_carries_the_submission_forward() {
        let grouped = Job {
            task_groups: Some(vec![ronin_structs::TaskGroup {
                name: "g".into(),
                count: 1,
                ..Default::default()
            }]),
            ..job()
        };
        let mut store = StateStore::new();
        register(&mut store, grouped, Some(sent("X")));
        write(
            &mut store,
            Write::Scale {
                namespace: "default".into(),
                job_id: "web".into(),
                group: "g".into(),
                count: 3,
                enforce_index: None,
            },
        )
        .unwrap();
        assert_eq!(stored(&store), [(0, 1, "X".into()), (1, 2, "X".into())]);
    }
}

mod system_writes {
    use super::*;
    use ronin_server::gc::{GcConfig, plan};
    use ronin_server::summary::refresh;
    use ronin_state::Table;
    use ronin_structs::{JobChildrenSummary, Namespace, PeriodicConfig, TaskGroup};

    fn at(store: &mut StateStore, index: u64, write: Write) -> Applied {
        let mut txn = store.txn(index).unwrap();
        let applied = apply(&mut txn, write, NOW).unwrap();
        txn.commit();
        applied
    }

    fn grouped(id: &str) -> Job {
        Job {
            id: id.into(),
            task_groups: Some(vec![TaskGroup {
                name: "g".into(),
                count: 2,
                ..Default::default()
            }]),
            ..job()
        }
    }

    // req: STS-4 (a job registered again between a forced collection's
    // plan and the write of its part stays, with its new evaluation; the
    // outbox writes each part as its own write, plan Q126)
    #[test]
    fn a_job_registered_again_survives_the_split_gc() {
        let mut store = StateStore::new();
        let mut txn = store.txn(3).unwrap();
        txn.upsert_namespace(Namespace {
            name: "default".into(),
            ..Default::default()
        });
        txn.upsert_job(Job {
            status: "dead".into(),
            stop: true,
            modify_index: 3,
            ..grouped("web")
        });
        txn.upsert_eval(eval("e0", "complete", 3));
        txn.commit();
        let gc = plan(
            &store.reader().snapshot(),
            &GcConfig::default(),
            jiff::Timestamp::UNIX_EPOCH,
            true,
            true,
            true,
        );
        let writes = writes_of(
            Outbox {
                gc,
                ..Outbox::default()
            },
            &SeqIdGen::default(),
        );
        let [evals, jobs] = <[Write; 2]>::try_from(writes).unwrap();
        at(&mut store, 4, evals);
        assert!(store.reader().snapshot().eval("e0").is_none());
        at(
            &mut store,
            5,
            Write::Register {
                job: Box::new(grouped("web")),
                eval_id: Some("e1".into()),
                submission: ronin_server::commit::Submission::Carried,
            },
        );
        let applied = at(&mut store, 6, jobs);
        assert!(applied.removed_jobs.is_empty());
        let s = store.reader().snapshot();
        let web = s.job("default", "web").unwrap();
        assert_eq!((web.stop, web.modify_index), (false, 5));
        assert!(s.eval("e1").is_some());
    }

    /// The dead job `web` (stopped if `stop`) at index 3 with a complete
    /// evaluation, and a forced collection's evaluations and jobs parts for
    /// it.
    fn judged(stop: bool) -> (StateStore, Write, Write) {
        let mut store = StateStore::new();
        let mut txn = store.txn(3).unwrap();
        txn.upsert_namespace(Namespace {
            name: "default".into(),
            ..Default::default()
        });
        let dead = Job {
            status: "dead".into(),
            stop,
            modify_index: 3,
            ..grouped("web")
        };
        txn.upsert_job_version(dead.clone());
        txn.upsert_job(dead);
        txn.upsert_eval(eval("e0", "complete", 3));
        txn.commit();
        let gc = plan(
            &store.reader().snapshot(),
            &GcConfig::default(),
            jiff::Timestamp::UNIX_EPOCH,
            true,
            true,
            true,
        );
        let writes = writes_of(
            Outbox {
                gc,
                ..Outbox::default()
            },
            &SeqIdGen::default(),
        );
        let [evals, jobs] = <[Write; 2]>::try_from(writes).unwrap();
        (store, evals, jobs)
    }

    /// Registers `web` again, unchanged (stopped if `stop`), at index 5
    /// with the evaluation `e1`.
    fn register_unchanged(store: &mut StateStore, stop: bool) {
        let applied = at(
            store,
            5,
            Write::Register {
                job: Box::new(Job {
                    stop,
                    ..grouped("web")
                }),
                eval_id: Some("e1".into()),
                submission: ronin_server::commit::Submission::Carried,
            },
        );
        assert_eq!(applied.evals.len(), 1);
        assert_eq!(
            store
                .reader()
                .snapshot()
                .job("default", "web")
                .unwrap()
                .version,
            0,
            "unchanged"
        );
    }

    // req: STS-4 (a stopped job registered again unchanged, still stopped,
    // between a forced collection's plan and its jobs part is not written,
    // but its new evaluation is pending: the jobs part skips a job with a
    // non-terminal evaluation; plan Q126)
    #[test]
    fn a_stopped_job_registered_again_unchanged_survives_the_split_gc() {
        let (mut store, evals, jobs) = judged(true);
        at(&mut store, 4, evals);
        register_unchanged(&mut store, true);
        let web = store.reader().snapshot().job("default", "web").cloned();
        assert_eq!(web.unwrap().modify_index, 3, "no status write");
        let applied = at(&mut store, 6, jobs);
        assert!(applied.removed_jobs.is_empty());
        let s = store.reader().snapshot();
        assert!(s.job("default", "web").is_some());
        assert_eq!(s.eval("e1").unwrap().status, "pending");
    }

    // req: STS-4 (a dead job registered again unchanged between a forced
    // collection's plan and its jobs part survives it; its status refresh
    // moves its ModifyIndex; plan Q126)
    #[test]
    fn a_job_registered_again_unchanged_survives_the_split_gc() {
        let (mut store, evals, jobs) = judged(false);
        at(&mut store, 4, evals);
        register_unchanged(&mut store, false);
        let applied = at(&mut store, 6, jobs);
        assert!(applied.removed_jobs.is_empty());
        let s = store.reader().snapshot();
        assert_eq!(s.job("default", "web").unwrap().status, "pending");
        assert_eq!(s.eval("e1").unwrap().status, "pending");
    }

    // req: STS-4 (a summary reconcile rewrites every job's summary at its
    // index: `Children` null for a plain job, counts for a periodic
    // parent, `Queued` kept, no job written; recorded `system.toml`, plan
    // Q127)
    #[test]
    fn reconcile_rewrites_every_summary() {
        let mut store = StateStore::new();
        let parent = Job {
            periodic: Some(Box::new(PeriodicConfig {
                enabled: true,
                ..Default::default()
            })),
            ..grouped("report")
        };
        let child = Job {
            parent_id: "report".into(),
            status: "pending".into(),
            ..grouped("report/periodic-1")
        };
        let mut txn = store.txn(3).unwrap();
        for j in [grouped("web"), parent, child] {
            txn.upsert_job(Job {
                modify_index: 3,
                ..j
            });
        }
        txn.upsert_eval(Evaluation {
            queued_allocations: Some(IndexMap::from([("g".to_owned(), 2)])),
            ..eval("e0", "complete", 3)
        });
        for id in ["web", "report", "report/periodic-1"] {
            refresh(&mut txn, "default", id);
        }
        txn.commit();
        let before = store.reader().snapshot();
        let applied = at(&mut store, 10, Write::ReconcileSummaries);
        assert_eq!(applied, Applied::default(), "nothing to report");
        let s = store.reader().snapshot();
        let summary = |id: &str| s.job_summary("default", id).unwrap().as_ref().clone();
        let web = summary("web");
        assert_eq!((web.create_index, web.modify_index), (3, 10));
        assert_eq!(web.children, None);
        assert_eq!(web.summary.as_ref().unwrap()["g"].queued, 2, "kept");
        assert_eq!(
            summary("report").children.as_deref(),
            Some(&JobChildrenSummary {
                pending: 1,
                ..Default::default()
            })
        );
        assert_eq!(summary("report/periodic-1").children, None);
        assert_eq!(s.table_index(Table::JobSummary), 10);
        assert_eq!(s.table_index(Table::Jobs), before.table_index(Table::Jobs));
        for id in ["web", "report", "report/periodic-1"] {
            assert_eq!(s.job("default", id), before.job("default", id), "{id}");
        }
    }

    // req: STS-4 (a reconcile without jobs still moves the summary index,
    // which `/v1/jobs` reports; recorded, plan Q127)
    #[test]
    fn reconcile_without_jobs_moves_the_summary_index() {
        let mut store = StateStore::new();
        at(&mut store, 5, Write::ReconcileSummaries);
        let s = store.reader().snapshot();
        assert_eq!(s.table_index(Table::JobSummary), 5);
        assert_eq!(s.max_index([Table::Jobs, Table::JobSummary]), 5);
    }
}

// req: STS-4 (an evaluation delete is all or nothing: a missing ID refuses
// it and deletes none; otherwise one write deletes them, without their
// allocations, and the leader drops them; plan Q128)
#[test]
fn delete_evals_is_all_or_nothing() {
    use ronin_server::commit::CommitError;
    let mut store = store();
    let mut txn = store.txn(4).unwrap();
    txn.upsert_eval(Evaluation {
        snapshot_index: 3,
        ..eval("e2", "blocked", 4)
    });
    txn.commit();
    let before = store.reader().snapshot();
    let mut txn = store.txn(10).unwrap();
    let refused = apply(
        &mut txn,
        Write::DeleteEvals {
            ids: vec!["e1".into(), "nope".into(), "e2".into()],
            by_filter: false,
        },
        NOW,
    );
    assert_eq!(
        refused,
        Err(CommitError::NotFound {
            what: "eval",
            id: "nope".into(),
        })
    );
    drop(txn);
    assert!(store.reader().snapshot().eval("e1").is_some());

    let mut l = leader();
    l.establish(&before);
    assert_eq!(l.broker().stats().total_ready, 1);
    assert_eq!(l.blocked().stats().total_blocked, 1);
    let applied = commit(
        &mut store,
        Write::DeleteEvals {
            ids: vec!["e2".into(), "e1".into(), "e2".into()],
            by_filter: false,
        },
    );
    assert_eq!(applied.removed_evals, ["e2", "e1"]);
    assert!(applied.evals.is_empty() && applied.jobs.is_empty());
    let s = store.reader().snapshot();
    assert_eq!(s.evals().count(), 0);
    assert_eq!(s.table_index(ronin_state::Table::Evals), 10);
    assert!(s.alloc("a0").is_some(), "allocations stay");
    report(&mut l, &applied, 10);
    assert_eq!(l.broker().stats().total_ready, 0);
    assert_eq!(l.blocked().stats().total_blocked, 0);
}

/// A store at index 3 with the pending service jobs `pa` and `pb`, each
/// with one pending evaluation (`ea`, `eb`) and a summary, as the probe's
/// registrations leave them.
fn pending_jobs() -> StateStore {
    let mut store = StateStore::new();
    let mut txn = store.txn(3).unwrap();
    for (id, e) in [("pa", "ea"), ("pb", "eb")] {
        let job = Job {
            id: id.into(),
            status: "pending".into(),
            create_index: 3,
            modify_index: 3,
            job_modify_index: 3,
            ..job()
        };
        txn.upsert_job_version(job.clone());
        txn.upsert_job(job);
        txn.upsert_eval(Evaluation {
            job_id: id.into(),
            ..eval(e, "pending", 3)
        });
        ronin_server::summary::refresh(&mut txn, "default", id);
    }
    txn.commit();
    store
}

// req: STS-4 (a delete by ID moves the evaluations' index and writes its
// job's new status, `dead` for a pending job left with nothing, but not
// its summary; observed on the 2.0.7 reference, 2026-12-19 —
// `docs/protocol/http-api.md` (`DELETE /v1/evaluations`), plan Q128)
#[test]
fn a_delete_by_id_refreshes_job_status() {
    use ronin_state::Table;
    let mut store = pending_jobs();
    let before = store.reader().snapshot();
    commit(
        &mut store,
        Write::DeleteEvals {
            ids: vec!["ea".into()],
            by_filter: false,
        },
    );
    let s = store.reader().snapshot();
    let pa = s.job("default", "pa").unwrap();
    assert_eq!((pa.status.as_str(), pa.modify_index), ("dead", 10));
    assert_eq!(pa.job_modify_index, 3);
    assert_eq!(s.job_version("default", "pa", 0).unwrap().status, "dead");
    assert_eq!(s.job("default", "pb"), before.job("default", "pb"));
    assert_eq!(s.table_index(Table::Evals), 10);
    assert_eq!(s.table_index(Table::Jobs), 10);
    assert_eq!(
        s.job_summary("default", "pa"),
        before.job_summary("default", "pa"),
        "the summary stays"
    );
    assert_eq!(
        s.table_index(Table::JobSummary),
        before.table_index(Table::JobSummary)
    );
}

/// A store at index 3 with the parent `parent` (as `kind` makes it) and
/// its pending child `child` with the pending evaluation `ec`, summaries
/// written.
fn parent_and_child(parent: Job, child: &str) -> StateStore {
    let mut store = StateStore::new();
    let mut txn = store.txn(3).unwrap();
    let parent = Job {
        status: "running".into(),
        r#type: "batch".into(),
        create_index: 2,
        modify_index: 2,
        job_modify_index: 2,
        ..parent
    };
    let child = Job {
        id: child.into(),
        parent_id: parent.id.clone(),
        periodic: None,
        dispatched: parent.parameterized_job.is_some(),
        status: "pending".into(),
        create_index: 3,
        modify_index: 3,
        job_modify_index: 3,
        ..parent.clone()
    };
    for j in [&parent, &child] {
        txn.upsert_job_version(j.clone());
        txn.upsert_job(j.clone());
    }
    txn.upsert_eval(Evaluation {
        job_id: child.id.clone(),
        r#type: "batch".into(),
        ..eval("ec", "pending", 3)
    });
    for id in [&child.id, &parent.id] {
        ronin_server::summary::refresh(&mut txn, "default", id);
    }
    txn.commit();
    store
}

// req: STS-4 (a delete by ID that turns a dispatched or periodic child
// `dead` refreshes its parent's summary at the delete's index, and only
// that: the parent's status and ModifyIndex stay, nothing reports it to
// the leader, whose periodic launches go on, and the write sends no
// event: recorded `backlog` `pj-summary-before-delete`,
// `child-after-delete`, `pj-after-delete`, `pj-summary-after-delete`,
// `delete-events`; plan Q134)
#[test]
fn a_delete_by_id_refreshes_the_parent_summary() {
    use ronin_server::events::{frames, tag};
    use ronin_structs::{ParameterizedJobConfig, PeriodicConfig};
    let dispatched = Job {
        id: "pj".into(),
        parameterized_job: Some(Box::new(ParameterizedJobConfig::default())),
        ..job()
    };
    let periodic = Job {
        id: "pp".into(),
        periodic: Some(Box::new(PeriodicConfig {
            enabled: true,
            spec: "0 * * * *".into(),
            spec_type: "cron".into(),
            ..Default::default()
        })),
        ..job()
    };
    for (parent, child) in [
        (dispatched, "pj/dispatch-1-0a1b2c3d"),
        (periodic, "pp/periodic-1767225600"),
    ] {
        let id = parent.id.clone();
        let mut store = parent_and_child(parent, child);
        let before = store.reader().snapshot();
        let children = |s: &ronin_state::State| {
            let summary = s.job_summary("default", &id).unwrap();
            let c = summary.children.as_deref().unwrap();
            (c.pending, c.dead, summary.modify_index)
        };
        assert_eq!(children(&before), (1, 0, 3), "{id}");
        let mut l = leader();
        l.establish(&before);
        let next = l.periodic().next_launch("default", &id);
        assert_eq!(next.is_some(), id == "pp", "{id}");

        let write = Write::DeleteEvals {
            ids: vec!["ec".into()],
            by_filter: false,
        };
        let emits = tag(&write);
        let mut txn = store.txn(10).unwrap();
        let applied = apply(&mut txn, write, NOW).unwrap();
        assert!(frames(&emits, 10, &txn.changes()).is_empty(), "{id}");
        txn.commit();
        report(&mut l, &applied, 10);

        let s = store.reader().snapshot();
        let c = s.job("default", child).unwrap();
        assert_eq!((c.status.as_str(), c.modify_index), ("dead", 10), "{id}");
        assert_eq!(children(&s), (0, 1, 10), "{id}");
        assert_eq!(s.job("default", &id), before.job("default", &id), "{id}");
        assert!(applied.jobs.is_empty(), "{id}");
        assert_eq!(l.periodic().next_launch("default", &id), next, "{id}");
    }
}

// req: STS-4 (a child whose parent is gone, purged before it, is turned
// `dead` all the same; there is no parent summary to write; plan Q134)
#[test]
fn a_delete_by_id_of_an_orphan_child() {
    use ronin_structs::ParameterizedJobConfig;
    let parent = Job {
        id: "pj".into(),
        parameterized_job: Some(Box::new(ParameterizedJobConfig::default())),
        ..job()
    };
    let mut store = parent_and_child(parent, "pj/dispatch-1-0a1b2c3d");
    let mut txn = store.txn(4).unwrap();
    txn.delete_job("default", "pj");
    txn.commit();
    commit(
        &mut store,
        Write::DeleteEvals {
            ids: vec!["ec".into()],
            by_filter: false,
        },
    );
    let s = store.reader().snapshot();
    let c = s.job("default", "pj/dispatch-1-0a1b2c3d").unwrap();
    assert_eq!(c.status, "dead");
    assert!(s.job("default", "pj").is_none());
}

// req: STS-4 (a delete by filter deletes, but moves no table index and
// writes no job; observed on the 2.0.7 reference, 2026-12-19 —
// `docs/protocol/http-api.md` (`DELETE /v1/evaluations`), plan Q128)
#[test]
fn a_delete_by_filter_moves_no_index() {
    let mut store = pending_jobs();
    let before = store.reader().snapshot();
    let applied = commit(
        &mut store,
        Write::DeleteEvals {
            ids: vec!["eb".into()],
            by_filter: true,
        },
    );
    assert_eq!(applied.removed_evals, ["eb"]);
    let s = store.reader().snapshot();
    assert!(s.eval("eb").is_none());
    assert_eq!(s.index(), 10);
    for table in ronin_state::Table::ALL {
        assert_eq!(s.table_index(table), before.table_index(table), "{table:?}");
    }
    assert_eq!(s.job("default", "pb"), before.job("default", "pb"));
}

// req: STS-4 (a delete by filter skips a match that vanished before the
// write and deletes the rest; a delete by ID stays all or nothing; plan
// Q128, provisional)
#[test]
fn a_delete_by_filter_skips_a_vanished_match() {
    let mut store = pending_jobs();
    let applied = commit(
        &mut store,
        Write::DeleteEvals {
            ids: vec!["gone".into(), "eb".into(), "ea".into()],
            by_filter: true,
        },
    );
    assert_eq!(applied.removed_evals, ["eb", "ea"]);
    assert_eq!(store.reader().snapshot().evals().count(), 0);
    // Every match vanished: nothing is deleted, and the write succeeds.
    let mut txn = store.txn(11).unwrap();
    let applied = apply(
        &mut txn,
        Write::DeleteEvals {
            ids: vec!["ea".into()],
            by_filter: true,
        },
        NOW,
    )
    .unwrap();
    assert!(applied.removed_evals.is_empty());
}

// req: STS-4 (a run's writes that arrive after its evaluation was deleted
// do not write it back: not its completion, not a cancel or failure of
// it; its new blocked follow-up is written; plan Q128)
#[test]
fn a_deleted_eval_is_not_written_back() {
    let mut store = pending_jobs();
    commit(
        &mut store,
        Write::DeleteEvals {
            ids: vec!["ea".into(), "eb".into()],
            by_filter: false,
        },
    );
    let mut txn = store.txn(11).unwrap();
    let applied = apply(
        &mut txn,
        Write::Evals(
            ticket(),
            EvalWrites {
                update: Some(eval("ea", "complete", 3)),
                create: vec![
                    Evaluation {
                        previous_eval: "ea".into(),
                        ..eval("follow", "blocked", 0)
                    },
                    eval("eb", "canceled", 3),
                ],
            },
        ),
        NOW,
    )
    .unwrap();
    txn.commit();
    let written: Vec<&str> = applied.evals.iter().map(|e| e.id.as_str()).collect();
    assert_eq!(written, ["follow"]);
    for (index, write) in [
        (12, Write::Cancel(vec![Arc::new(eval("ea", "blocked", 3))])),
        (13, Write::Failed(vec![Arc::new(eval("eb", "pending", 3))])),
    ] {
        let mut txn = store.txn(index).unwrap();
        let applied = apply(&mut txn, write, NOW).unwrap();
        txn.commit();
        assert!(applied.evals.is_empty());
    }
    let s = store.reader().snapshot();
    assert!(s.eval("ea").is_none() && s.eval("eb").is_none());
    assert!(s.eval("follow").is_some());
}

mod jobs_once {
    //! A plan's entry carries its job once (raft liveness plan Q5).

    use ronin_server::raft::log::MAX_ENTRY;
    use ronin_server::raft::{decode, encode};
    use ronin_state::StateExt as _;
    use ronin_structs::go::GoTime;
    use ronin_structs::{
        AllocMetric, AllocNetworkStatus, AllocState, Node, Task, TaskEvent, TaskState, Template,
    };

    use super::*;

    /// Version `version` of the job, with 50 KB of templates.
    fn large_job(version: u64) -> Job {
        let template = Template {
            embedded_tmpl: "x".repeat(50 << 10),
            ..Default::default()
        };
        Job {
            version,
            task_groups: Some(vec![ronin_structs::TaskGroup {
                name: "g".into(),
                tasks: Some(vec![Task {
                    name: "t".into(),
                    templates: Some(vec![template]),
                    ..Default::default()
                }]),
                ..Default::default()
            }]),
            ..job()
        }
    }

    fn of_job(id: &str, create: u64, job: &Job) -> Allocation {
        Allocation {
            job: Some(Arc::new(job.clone())),
            ..alloc(id, create)
        }
    }

    /// `a` as its client reported it, with 10 events of its task, some 3.7 KB,
    /// and with the metrics of its placement.
    fn reported(a: Allocation) -> Allocation {
        let event = TaskEvent {
            r#type: "Restarting".into(),
            display_message: "m".repeat(200),
            ..Default::default()
        };
        let state = TaskState {
            state: "running".into(),
            events: Some(vec![event; 10]),
            ..Default::default()
        };
        Allocation {
            client_description: "Tasks are running".into(),
            task_states: Some(IndexMap::from([("t".to_owned(), Some(state))])),
            network_status: Some(Box::new(AllocNetworkStatus {
                address: "127.0.0.1".into(),
                ..Default::default()
            })),
            metrics: Some(Box::new(AllocMetric {
                nodes_evaluated: 3,
                ..Default::default()
            })),
            ..a
        }
    }

    fn stopped(a: Allocation) -> Allocation {
        Allocation {
            desired_status: "stop".into(),
            desired_description: "alloc not needed".into(),
            modify_time: NOW,
            ..a
        }
    }

    fn ready_node() -> Node {
        Node {
            id: "n1".into(),
            status: "ready".into(),
            scheduling_eligibility: "eligible".into(),
            ..Node::default()
        }
    }

    /// The store of [`store`] with the node `n1` and `allocs` as well.
    fn store_with(allocs: &[Allocation]) -> StateStore {
        let mut store = store();
        let mut txn = store.txn(4).unwrap();
        txn.upsert_node(ready_node());
        for a in allocs {
            txn.upsert_alloc(a.clone());
        }
        txn.commit();
        store
    }

    /// The write `writes_of` makes of `plan`.
    fn from_outbox(plan: PlanRequest) -> Write {
        let result = PlanResult {
            committed: plan,
            ..Default::default()
        };
        let outbox = Outbox {
            plans: vec![(ticket(), result)],
            ..Default::default()
        };
        writes_of(outbox, &SeqIdGen::default()).pop().unwrap()
    }

    /// The write of `plan` in a log from before Q5: every job is in it.
    fn as_before(plan: PlanRequest) -> Write {
        let result = PlanResult {
            committed: plan,
            // Only the form is compared, not what an earlier build left out.
            derived: true,
            away: true,
            ..Default::default()
        };
        Write::Plan(ticket(), result)
    }

    /// Commits `write` as it comes out of its log entry; the bytes of the
    /// entry's payload.
    fn replay(store: &mut StateStore, write: &Write) -> usize {
        let entry = encode(write, NOW, None).unwrap();
        commit(store, decode(&entry).unwrap().unwrap());
        entry.payload.len()
    }

    fn bytes(store: &StateStore) -> Vec<u8> {
        let mut out = Vec::new();
        store.reader().snapshot().write_snapshot(&mut out).unwrap();
        out
    }

    /// `plan` leaves the same state over `allocs` as before Q5, and as in an
    /// entry of the same kind with whole allocations; its bytes before Q5 and now.
    fn same_state(allocs: &[Allocation], plan: &PlanRequest) -> (usize, usize) {
        let [mut then, mut whole, mut now] = [(); 3].map(|()| store_with(allocs));
        let (mut old, new) = (as_before(plan.clone()), from_outbox(plan.clone()));
        if let Write::Plan(_, result) = &mut old {
            result.checked = true;
        }
        let [before, after] = [replay(&mut then, &old), replay(&mut now, &new)];
        let now = bytes(&now);
        assert!(bytes(&then) == now, "{before} bytes");
        if let (Write::Plan(ticket, result), Write::PlanJobOnce(..)) = (old, new) {
            replay(&mut whole, &Write::PlanJobOnce(ticket, result));
            assert!(bytes(&whole) == now, "{before} bytes");
        }
        (before, after)
    }

    // req: RFT-002, STS-4 (raft liveness Q5: 1000 new allocations of a job
    // with 50 KB of templates, and 1000 stops of an older version of it)
    #[test]
    fn a_plan_carries_its_job_once() {
        let (old, new) = (large_job(1), large_job(2));
        let ids: Vec<String> = (0..1000).map(|i| format!("a-{i}")).collect();
        let list = |job: &Job, create: u64| -> Vec<Allocation> {
            ids.iter().map(|id| of_job(id, create, job)).collect()
        };
        let plan = PlanRequest {
            eval_id: "e1".into(),
            job: Some(Arc::new(new.clone())),
            ..Default::default()
        };
        let place = PlanRequest {
            upsert: by_node(list(&new, 0)),
            ..plan.clone()
        };
        let stop = PlanRequest {
            stop: by_node(list(&old, 4).into_iter().map(stopped).collect()),
            ..plan
        };
        for (allocs, plan) in [(vec![], place), (list(&old, 4), stop)] {
            let (before, after) = same_state(&allocs, &plan);
            assert!(before > 50_000_000, "{before}");
            assert!(after < 4 << 20, "{after}");
            println!("{before} bytes before, {after} now");
        }
        // Not only equal: the job is there.
        let mut store = store_with(&[]);
        let plan = PlanRequest {
            job: Some(Arc::new(new.clone())),
            upsert: by_node(list(&new, 0)),
            ..Default::default()
        };
        replay(&mut store, &from_outbox(plan));
        let state = store.reader().snapshot();
        for id in &ids {
            assert_eq!(state.alloc(id).unwrap().job.as_deref(), Some(&new));
        }
    }

    // req: SCH-001, STS-4 (a plan writes that a replacement found no place, and no
    // other tracker)
    #[test]
    fn a_plan_says_that_there_was_no_place() {
        let noted = |id: &str, last: &str| {
            let tracker = ronin_structs::RescheduleTracker {
                last_reschedule: last.into(),
                ..Default::default()
            };
            Allocation {
                reschedule_tracker: Some(Box::new(tracker)),
                ..alloc(id, 4)
            }
        };
        let plan = PlanRequest {
            upsert: by_node(vec![noted("a1", "no placement"), noted("a2", "ok")]),
            ..Default::default()
        };
        let allocs = [alloc("a1", 4), alloc("a2", 4)];
        same_state(&allocs, &plan);
        let mut store = store_with(&allocs);
        commit(&mut store, from_outbox(plan));
        let s = store.reader().snapshot();
        let tracker = |id: &str| s.alloc(id).unwrap().reschedule_tracker.clone();
        assert_eq!(tracker("a1").unwrap().last_reschedule, "no placement");
        assert_eq!(tracker("a2"), None);
    }

    // req: RFT-002, STS-4 (raft liveness Q5: every kind of change a plan
    // makes leaves the state it left before)
    #[test]
    fn every_kind_of_plan_leaves_the_same_state() {
        let (old, new) = (large_job(1), large_job(2));
        let other = Job {
            id: "other".into(),
            ..large_job(7)
        };
        let running: Vec<Allocation> = ["in-place", "replaced", "scaled", "away", "failed"]
            .iter()
            .map(|id| Allocation {
                client_status: "running".into(),
                ..of_job(id, 4, &old)
            })
            .chain([Allocation {
                job_id: "other".into(),
                ..of_job("victim", 4, &other)
            }])
            .map(reported)
            .collect();
        let at = |id: &str| running.iter().find(|a| a.id == id).unwrap().clone();
        let plan = PlanRequest {
            eval_id: "e1".into(),
            job: Some(Arc::new(new.clone())),
            upsert: by_node(vec![
                Allocation {
                    preempted_allocations: Some(vec!["victim".into()]),
                    ..of_job("placed", 0, &new)
                },
                Allocation {
                    job: Some(Arc::new(new.clone())),
                    modify_time: NOW,
                    ..at("in-place")
                },
                Allocation {
                    client_status: "unknown".into(),
                    followup_eval_id: "f1".into(),
                    ..at("away")
                },
                Allocation {
                    followup_eval_id: "f2".into(),
                    ..at("failed")
                },
            ]),
            stop: by_node(vec![
                stopped(at("replaced")),
                Allocation {
                    client_status: "lost".into(),
                    ..stopped(at("scaled"))
                },
                Allocation {
                    desired_status: "evict".into(),
                    preempted_by_allocation: "placed".into(),
                    ..stopped(at("victim"))
                },
            ]),
            evals: vec![eval("f1", "pending", 0), eval("f2", "pending", 0)],
            ..Default::default()
        };
        let (before, after) = same_state(&running, &plan);
        // Before: the plan's and seven more. Now: the plan's, and those of
        // the two marks, an older version the plan does not carry.
        assert!(before > 8 * (50 << 10), "{before}");
        assert!((3 * (50 << 10)..4 * (50 << 10)).contains(&after), "{after}");
        // A purged job: only stops, and no job in the plan.
        let purged = PlanRequest {
            eval_id: "e1".into(),
            stop: by_node(vec![stopped(at("in-place")), stopped(at("victim"))]),
            ..Default::default()
        };
        let (_, after) = same_state(&running, &purged);
        assert!(after < 1 << 10, "{after}");
        // Not only equal: what the clients reported is there.
        let mut store = store_with(&running);
        replay(&mut store, &from_outbox(plan));
        let state = store.reader().snapshot();
        for was in &running {
            let now = state.alloc(&was.id).unwrap();
            assert_eq!(now.task_states, was.task_states);
            assert_eq!(now.network_status, was.network_status);
            assert_eq!(now.metrics, was.metrics);
            assert_eq!(now.node_id, was.node_id);
        }
    }

    fn replacing(id: &str, previous: &str) -> Allocation {
        Allocation {
            previous_allocation: previous.into(),
            ..alloc(id, 0)
        }
    }

    // req: STS-4 (as recorded, `allocs.json`: the write that places a replacement
    // names it in the allocation before, whose `AllocModifyIndex` the link alone
    // does not move)
    #[test]
    fn a_placed_replacement_is_linked() {
        let running = ["stopped", "unknown"].map(|id| reported(alloc(id, 4)));
        let plan = PlanRequest {
            job: Some(Arc::new(job())),
            upsert: by_node(vec![
                replacing("s1", "stopped"),
                replacing("u1", "unknown"),
                replacing("g1", "gone"),
                replacing("x1", ""),
            ]),
            stop: by_node(vec![stopped(running[0].clone())]),
            ..Default::default()
        };
        let mut store = store_with(&running);
        replay(&mut store, &from_outbox(plan));
        let state = store.snapshot();
        let linked = |id: &str| {
            let a = state.alloc(id).unwrap();
            let next = a.next_allocation.clone();
            (next, a.modify_index, a.alloc_modify_index)
        };
        assert_eq!(linked("stopped"), ("s1".into(), 10, 10));
        assert_eq!(linked("unknown"), ("u1".into(), 10, 4));
        assert_eq!(linked("g1"), (String::new(), 10, 10));
        assert!(state.alloc("gone").is_none() && state.alloc("").is_none());
        let unknown = state.alloc("unknown").unwrap();
        assert_eq!(unknown.task_states, running[1].task_states);
        // A later replacement of the same one.
        let plan = PlanRequest {
            upsert: by_node(vec![replacing("u2", "unknown")]),
            ..Default::default()
        };
        let mut txn = store.txn(11).unwrap();
        apply(&mut txn, from_outbox(plan), NOW).unwrap();
        txn.commit();
        let state = store.snapshot();
        assert_eq!(state.alloc("unknown").unwrap().next_allocation, "u2");
        assert_eq!(state.alloc("stopped").unwrap().next_allocation, "s1");
    }

    // req: STS-4 (no link to a replacement that the applier refused)
    #[test]
    fn a_refused_replacement_is_not_linked() {
        let mut store = store_with(&[alloc("before", 4)]);
        let plan = PlanRequest {
            upsert: by_node(vec![replacing("after", "before")]),
            stop: by_node(vec![stopped(alloc("before", 4))]),
            ..Default::default()
        };
        at_node(&mut store, "down");
        let result = ronin_server::applier::apply(&store.snapshot(), plan);
        assert_eq!(result.rejected.len(), 1);
        replay(&mut store, &from_outbox(result.committed));
        let state = store.snapshot();
        let before = state.alloc("before").unwrap();
        assert_eq!(before.desired_status, "run");
        assert_eq!(before.next_allocation, "");
    }

    // req: STS-4, RFT-002 (each server checks a plan again as it applies the entry: what
    // the entries before it changed refuses the same as it would have at the leader, who
    // is told. An entry of an earlier build applies as it did)
    #[test]
    fn a_plan_is_checked_again_as_it_is_applied() {
        let plan = PlanRequest {
            upsert: by_node(vec![replacing("after", "before")]),
            stop: by_node(vec![
                stopped(alloc("before", 4)),
                stopped(alloc("other", 4)),
            ]),
            ..Default::default()
        };
        let stored = [alloc("before", 4), alloc("other", 4)];
        let closed = Node {
            scheduling_eligibility: "ineligible".into(),
            ..ready_node()
        };
        for (node, checked, moves) in [
            (ready_node(), true, true),
            (closed.clone(), true, false),
            (closed, false, true),
        ] {
            let mut store = store_with(&stored);
            let result = ronin_server::applier::apply(&store.snapshot(), plan.clone());
            assert!(result.rejected.is_empty());
            let mut write = from_outbox(result.committed);
            let Write::PlanJobOnce(_, result) = &mut write else {
                panic!("{write:?}");
            };
            result.checked = checked;
            let mut txn = store.txn(6).unwrap();
            txn.upsert_node(node);
            txn.commit();
            let applied = commit(&mut store, write);
            assert_eq!(applied.refused.is_empty(), moves);
            let state = store.snapshot();
            let wanted = |id| state.alloc(id).map(|a| a.desired_status.clone());
            assert_eq!(wanted("after").is_some(), moves);
            let before = if moves { "stop" } else { "run" };
            assert_eq!(wanted("before").as_deref(), Some(before));
            assert_eq!(wanted("other").as_deref(), Some("stop"));
        }
    }

    // req: STS-4 (two plans made from the same state do not both get the last room, also
    // if the leader did not know of the first one when it checked the second)
    #[test]
    fn two_plans_do_not_share_the_last_room() {
        let room = |id: &str| {
            let cpu = ronin_structs::AllocatedCpuResources {
                cpu_shares: 800,
                ..Default::default()
            };
            let task = ronin_structs::AllocatedTaskResources {
                cpu,
                ..Default::default()
            };
            let resources = ronin_structs::AllocatedResources {
                tasks: Some(IndexMap::from([("t".to_owned(), Some(task))])),
                ..Default::default()
            };
            Allocation {
                allocated_resources: Some(Box::new(resources)),
                ..alloc(id, 0)
            }
        };
        let mut store = store_with(&[]);
        let mut n1 = ready_node();
        let resources = n1.node_resources.get_or_insert_default();
        resources.cpu.cpu_shares = 1000;
        let mut txn = store.txn(5).unwrap();
        txn.upsert_node(n1);
        txn.commit();
        let same = store.snapshot();
        let writes = ["first", "second"].map(|id| {
            let plan = PlanRequest {
                upsert: by_node(vec![room(id)]),
                ..Default::default()
            };
            let result = ronin_server::applier::apply(&same, plan);
            assert!(result.rejected.is_empty());
            from_outbox(result.committed)
        });
        for (write, index) in writes.into_iter().zip([6, 7]) {
            let mut txn = store.txn(index).unwrap();
            apply(&mut txn, write, NOW).unwrap();
            txn.commit();
        }
        let state = store.snapshot();
        assert!(state.alloc("first").is_some() && state.alloc("second").is_none());
    }

    // req: STS-4 (as recorded, `allocs.json`, `back-*`: what the server says of an
    // allocation that it cannot reach; one that is lost keeps the client's words)
    #[test]
    fn an_unknown_allocation_says_why() {
        let running = ["away", "gone"].map(|id| {
            let a = reported(alloc(id, 4));
            Allocation {
                client_status: "running".into(),
                ..a
            }
        });
        let says = |i: usize, client_status: &str| Allocation {
            client_status: client_status.into(),
            ..running[i].clone()
        };
        let plan = PlanRequest {
            upsert: by_node(vec![says(0, "unknown")]),
            stop: by_node(vec![stopped(says(1, "lost"))]),
            ..Default::default()
        };
        let mut store = store_with(&running);
        at_node(&mut store, "disconnected");
        replay(&mut store, &from_outbox(plan));
        let state = store.snapshot();
        let described = |id| &*state.alloc(id).unwrap().client_description;
        let away = "alloc is unknown since its node is disconnected";
        assert_eq!(described("away"), away);
        assert_eq!(described("gone"), "Tasks are running");
    }

    /// Puts the node `n1` with `status` into `store`.
    fn at_node(store: &mut StateStore, status: &str) {
        let n1 = Node {
            id: "n1".into(),
            status: status.into(),
            ..Node::default()
        };
        let mut txn = store.next_txn();
        txn.upsert_node(n1);
        txn.commit();
    }

    /// `plan` on `a`, applied by this build, and by one from before `away`.
    fn marked(a: &Allocation, node: &str, plan: &PlanRequest) -> [Allocation; 2] {
        let now = from_outbox(plan.clone());
        let mut old = now.clone();
        match &mut old {
            Write::Plan(_, result) | Write::PlanJobOnce(_, result) => {
                result.away = false;
                result.checked = false;
            }
            other => panic!("{other:?}"),
        }
        [now, old].map(|write| {
            let mut store = store_with(std::slice::from_ref(a));
            at_node(&mut store, node);
            replay(&mut store, &write);
            store.snapshot().alloc(&a.id).unwrap().as_ref().clone()
        })
    }

    // req: SCH-001, RFT-002 (as recorded, `back-*`: `AllocStates` gets `unknown` with
    // the mark and `running` with the plan after the return, each with the plan's
    // time, and has nothing once the allocation is stopped; an old entry leaves it)
    #[test]
    fn a_plan_writes_when_an_allocation_was_away() {
        let said = |value: &str, at: i64| AllocState {
            value: value.into(),
            time: GoTime::from_unix(at, 5),
            ..AllocState::default()
        };
        let time = |at: i64| at * 1_000_000_000 + 5;
        let with = |client: &str, states: Option<Vec<AllocState>>| Allocation {
            client_status: client.into(),
            alloc_states: states,
            ..alloc("a", 4)
        };
        let upsert = |a: &Allocation, client: &str, at: i64| PlanRequest {
            upsert: by_node(vec![Allocation {
                client_status: client.into(),
                modify_time: time(at),
                ..a.clone()
            }]),
            ..Default::default()
        };

        let first = with("running", None);
        let [away, old] = marked(&first, "disconnected", &upsert(&first, "unknown", 7));
        assert_eq!(away.alloc_states, Some(vec![said("unknown", 7)]));
        assert_eq!((&*old.client_status, old.alloc_states), ("unknown", None));
        // It is so already.
        let again = upsert(&away, "unknown", 8);
        let [again, _] = marked(&away, "disconnected", &again);
        assert_eq!(again.alloc_states, away.alloc_states);

        let back = with("running", away.alloc_states.clone());
        let [now, old] = marked(&back, "ready", &upsert(&back, "running", 9));
        let both = vec![said("unknown", 7), said("running", 9)];
        assert_eq!(now.alloc_states, Some(both));
        assert_eq!(old.alloc_states, back.alloc_states);
        // Away again before a plan has noted that it was back: that has its own time.
        let [now, old] = marked(&back, "disconnected", &upsert(&back, "unknown", 9));
        let both = vec![said("unknown", 7), said("unknown", 9)];
        assert_eq!(now.alloc_states, Some(both));
        assert_eq!(old.alloc_states, back.alloc_states);

        let plan = PlanRequest {
            stop: by_node(vec![stopped(back.clone())]),
            ..Default::default()
        };
        let [now, old] = marked(&back, "ready", &plan);
        assert_eq!(now.alloc_states, None);
        assert_eq!(old.alloc_states, back.alloc_states);
    }

    // req: WIRE-001, RFT-002 (as recorded, `allocs.json` and `identity.json`: what a plan
    // writes of an allocation moves its `AllocModifyIndex`, as without that its client
    // does not fetch it, and never says that one that was `unknown` runs; an old entry
    // moves it only with what is desired)
    #[test]
    fn what_a_plan_writes_is_news_for_the_client() {
        let with = |client: &str, waits_for: &str| Allocation {
            client_status: client.into(),
            followup_eval_id: waits_for.into(),
            ..alloc("a", 4)
        };
        let back = Allocation {
            alloc_states: Some(vec![AllocState {
                value: "unknown".into(),
                ..AllocState::default()
            }]),
            ..with("running", "")
        };
        for (what, node, current, planned) in [
            (
                "away",
                "disconnected",
                with("running", ""),
                with("unknown", ""),
            ),
            ("back", "ready", back.clone(), back),
            (
                "waits for its delay",
                "ready",
                with("failed", ""),
                with("failed", "e"),
            ),
            (
                "changed in place",
                "ready",
                with("running", ""),
                with("running", ""),
            ),
        ] {
            let plan = PlanRequest {
                upsert: by_node(vec![planned]),
                ..Default::default()
            };
            let [now, old] = marked(&current, node, &plan);
            assert_eq!(
                (now.modify_index, now.alloc_modify_index),
                (10, 10),
                "{what}"
            );
            assert_eq!(
                (old.modify_index, old.alloc_modify_index),
                (10, 4),
                "{what}"
            );
        }
    }

    // req: SCH-001, RFT-002 (ronin's own: a mark that comes too late, as the node is
    // back or the allocation has ended, changes nothing, nor does an old plan put back
    // one that its client has reported; an old entry marks it)
    #[test]
    fn a_late_mark_is_left_out() {
        let marks = |a: &Allocation| PlanRequest {
            upsert: by_node(vec![Allocation {
                client_status: "unknown".into(),
                followup_eval_id: "end".into(),
                ..a.clone()
            }]),
            ..Default::default()
        };
        for (client, node) in [
            ("running", "initializing"),
            ("running", "ready"),
            ("failed", "disconnected"),
        ] {
            let a = Allocation {
                client_status: client.into(),
                ..alloc("a", 4)
            };
            let [now, old] = marked(&a, node, &marks(&a));
            assert_eq!((&*now.client_status, &*now.followup_eval_id), (client, ""));
            assert_eq!(now.modify_index, a.modify_index);
            assert_eq!(old.followup_eval_id, "end");
        }
        // One that is `unknown` still can get another evaluation to wait for.
        let a = Allocation {
            client_status: "unknown".into(),
            ..alloc("a", 4)
        };
        let [now, _] = marked(&a, "initializing", &marks(&a));
        assert_eq!(now.followup_eval_id, "end");
    }

    // req: RFT-002, STS-4 (a job can be stopped whatever its clients reported: a
    // plan carries its changes to an allocation, not the allocation)
    #[test]
    fn a_stop_does_not_carry_what_clients_reported() {
        let uuid = |i: usize| format!("{i:08}-0000-4000-8000-000000000000");
        // As many bytes as 5,000 of them have.
        let running = (0..1250).map(|i| {
            let mut a = reported(alloc(&uuid(i), 4));
            let states = a.task_states.as_mut().unwrap().values_mut().flatten();
            for e in states.flat_map(|s| s.events.as_mut().unwrap()) {
                e.display_message = "m".repeat(1200);
            }
            a
        });
        let running: Vec<_> = running.collect();
        let placed = (0..250).map(|i| replacing(&uuid(i + 5000), &uuid(i)));
        let plan = PlanRequest {
            eval_id: "e1".into(),
            job: Some(Arc::new(job())),
            stop: by_node(running.iter().cloned().map(stopped).collect()),
            // Each is linked.
            upsert: by_node(placed.collect()),
            ..Default::default()
        };
        let (before, after) = same_state(&running, &plan);
        assert!(before > MAX_ENTRY, "{before}");
        assert!(after < 1 << 20, "{after}");
        println!("{before} bytes before, {after} now");
    }

    // req: STS-4, FSM-1 (raft liveness Q5: an allocation deleted after the
    // applier saw it is not written back; an entry from before Q5 still does
    // it, so a log replays to the state it had)
    #[test]
    fn a_deleted_allocation_stays_deleted() {
        let plan = PlanRequest {
            eval_id: "e1".into(),
            job: Some(Arc::new(large_job(2))),
            upsert: by_node(vec![of_job("updated", 4, &large_job(2))]),
            stop: by_node(vec![stopped(of_job("ended", 4, &large_job(1)))]),
            ..Default::default()
        };
        let mut now = store_with(&[]);
        replay(&mut now, &from_outbox(plan.clone()));
        let mut then = store_with(&[]);
        replay(&mut then, &as_before(plan));
        for id in ["updated", "ended"] {
            assert!(now.reader().snapshot().alloc(id).is_none(), "{id}");
            let state = then.reader().snapshot();
            assert!(state.alloc(id).unwrap().job.is_some(), "{id}");
        }
    }

    // req: FSM-1, FSM-2 (raft liveness Q5: such a plan is a kind of its own, at
    // which an older server halts instead of losing the jobs)
    #[test]
    fn a_plan_from_the_outbox_has_its_own_kind() {
        let kind = |write: &Write| encode(write, NOW, None).unwrap().kind;
        assert_eq!(kind(&from_outbox(PlanRequest::default())), 38);
        assert_eq!(kind(&as_before(PlanRequest::default())), 1);
    }

    // req: STS-4 (raft liveness Q5: a stored allocation without a job, as a
    // restored archive may hold, does not get the plan's)
    #[test]
    fn a_mark_gives_no_job_to_an_allocation_without_one() {
        let jobless = Allocation {
            job: None,
            ..alloc("jobless", 4)
        };
        let plan = PlanRequest {
            eval_id: "e1".into(),
            job: Some(Arc::new(large_job(2))),
            upsert: by_node(vec![Allocation {
                followup_eval_id: "f1".into(),
                ..jobless.clone()
            }]),
            ..Default::default()
        };
        same_state(std::slice::from_ref(&jobless), &plan);
        let mut store = store_with(&[jobless]);
        replay(&mut store, &from_outbox(plan));
        let state = store.reader().snapshot();
        assert_eq!(state.alloc("jobless").unwrap().job, None);
    }

    /// The store of [`store`] with `jobs`, each its job's current version and
    /// a stored one, the last of a job the current one.
    fn store_of(jobs: &[&Arc<Job>]) -> StateStore {
        let mut store = store();
        let mut txn = store.txn(4).unwrap();
        txn.upsert_node(ready_node());
        for job in jobs {
            txn.upsert_job(Arc::clone(job));
            txn.upsert_job_version(Arc::clone(job));
        }
        txn.commit();
        store
    }

    /// Version `version` of the job as a running one has it, so that a plan
    /// does not write its status.
    fn running_job(version: u64) -> Arc<Job> {
        Arc::new(Job {
            status: "running".into(),
            ..large_job(version)
        })
    }

    /// 20 new allocations of `job`, each with a copy of it.
    fn twenty(job: &Job) -> PlanRequest {
        let list = |i| Allocation {
            eval_id: "e1".into(),
            ..of_job(&format!("a-{i}"), 0, job)
        };
        PlanRequest {
            eval_id: "e1".into(),
            job: Some(Arc::new(job.clone())),
            upsert: by_node((0..20).map(list).collect()),
            ..Default::default()
        }
    }

    /// The jobs that the allocations `a-<i>` of `state` hold.
    fn held(state: &ronin_state::State) -> Vec<Arc<Job>> {
        let jobs: Vec<_> = state
            .allocs()
            .filter(|a| a.id.starts_with("a-"))
            .map(|a| Arc::clone(a.job.as_ref().unwrap()))
            .collect();
        assert_eq!(jobs.len(), 20);
        jobs
    }

    fn restored(store: &StateStore) -> StateStore {
        let mut again = StateStore::new();
        let saved = bytes(store);
        again.restore(10, &saved).unwrap();
        assert!(bytes(&again) == saved, "a save of it is another");
        again
    }

    // req: STS-4, SNAP-001 (the allocations of a job hold the state's copy of
    // its version: after a plan, after a replay of its entry, of either kind,
    // and after a restore)
    #[test]
    fn allocations_hold_the_states_copy_of_their_job() {
        let job = running_job(2);
        for write in [from_outbox(twenty(&job)), as_before(twenty(&job))] {
            let mut planned = store_of(&[&job]);
            commit(&mut planned, write.clone());
            let mut replayed = store_of(&[&job]);
            replay(&mut replayed, &write);
            let restored = restored(&replayed);
            for (what, store) in [
                ("plan", planned),
                ("replay", replayed),
                ("restore", restored),
            ] {
                let state = store.reader().snapshot();
                let version = state.job_version("default", "web", 2).unwrap();
                assert_eq!(**version, *job, "{what}");
                assert!(
                    held(&state).iter().all(|j| Arc::ptr_eq(j, version)),
                    "{what}"
                );
            }
        }
    }

    // req: STS-4, SNAP-001 (a plan's first allocations change the status of
    // their job, and so its stored version: they keep the job as it was, one
    // copy for all)
    #[test]
    fn allocations_of_a_job_whose_status_changed_hold_one_copy() {
        let pending = Arc::new(Job {
            status: "pending".into(),
            ..large_job(2)
        });
        for write in [from_outbox(twenty(&pending)), as_before(twenty(&pending))] {
            let mut store = store_of(&[&pending]);
            replay(&mut store, &write);
            for store in [restored(&store), store] {
                let state = store.reader().snapshot();
                let version = state.job_version("default", "web", 2).unwrap();
                assert_eq!(version.status, "running");
                let jobs = held(&state);
                assert_eq!(*jobs[0], *pending);
                assert!(jobs.iter().all(|j| Arc::ptr_eq(j, &jobs[0])));
            }
        }
    }

    // req: STS-4, SNAP-001 (allocations of an older version hold the state's
    // copy of that one, also after a mark whose entry carries their job)
    #[test]
    fn allocations_of_an_older_version_hold_the_states_copy_of_it() {
        let (old, new) = (running_job(1), running_job(2));
        let mut store = store_of(&[&old, &new]);
        // No two on one node or of one evaluation.
        let mut plan = twenty(&old);
        for (i, a) in plan.upsert.values_mut().flatten().enumerate() {
            a.node_id = format!("n-{i}");
            a.eval_id = format!("e-{i}");
        }
        replay(&mut store, &from_outbox(plan.clone()));
        for a in plan.upsert.values_mut().flatten() {
            a.create_index = 10;
            a.followup_eval_id = "f1".into();
        }
        plan.job = Some(new);
        let mut txn = store.txn(11).unwrap();
        let entry = encode(&from_outbox(plan), NOW, None).unwrap();
        apply(&mut txn, decode(&entry).unwrap().unwrap(), NOW).unwrap();
        txn.commit();
        for store in [restored(&store), store] {
            let state = store.reader().snapshot();
            assert_eq!(state.alloc("a-0").unwrap().followup_eval_id, "f1");
            let version = state.job_version("default", "web", 1).unwrap();
            assert!(held(&state).iter().all(|j| Arc::ptr_eq(j, version)));
        }
    }
}

/// What a client reports of its allocations (WIRE-001; `rpc.md` §4,
/// `Node.UpdateAlloc`).
mod client_updates {
    use super::*;
    use ronin_server::commit::{ClientHealth, ClientUpdate, CommitError};
    use ronin_server::{AllocHealth, DeploymentWrites};
    use ronin_state::{Snapshot, Table};
    use ronin_structs::go::GoTime;
    use ronin_structs::{
        AllocDeploymentStatus, AllocNetworkStatus, Node, ReschedulePolicy, TaskGroup, TaskState,
    };

    /// The node `id` of the class `v1:<id>`.
    fn node(id: &str, status: &str) -> Node {
        Node {
            id: id.into(),
            status: status.into(),
            computed_class: format!("v1:{id}"),
            ..Node::default()
        }
    }

    /// The job `id`, whose group reschedules `attempts` times, after a minute.
    fn job_of(id: &str, kind: &str, attempts: i64) -> Job {
        Job {
            id: id.into(),
            r#type: kind.into(),
            job_modify_index: 2,
            task_groups: Some(vec![TaskGroup {
                name: "g".into(),
                count: 1,
                reschedule_policy: Some(Box::new(ReschedulePolicy {
                    attempts,
                    interval: 3_600_000_000_000,
                    delay: 60_000_000_000,
                    delay_function: "constant".into(),
                    ..ReschedulePolicy::default()
                })),
                ..TaskGroup::default()
            }]),
            ..job()
        }
    }

    /// An allocation of `job` on `node`.
    fn of(id: &str, job: &str, node: &str, status: &str) -> Allocation {
        Allocation {
            job_id: job.into(),
            node_id: node.into(),
            client_status: status.into(),
            job: None,
            ..alloc(id, 3)
        }
    }

    /// The nodes `n1` and `n2`, both ready, with these, at index 3.
    fn with(jobs: Vec<Job>, allocs: Vec<Allocation>) -> StateStore {
        let mut store = StateStore::new();
        let mut txn = store.txn(3).unwrap();
        for id in ["n1", "n2"] {
            txn.upsert_node(node(id, "ready"));
        }
        for job in jobs {
            txn.upsert_job(job);
        }
        for alloc in allocs {
            txn.upsert_alloc(alloc);
        }
        txn.commit();
        store
    }

    fn says(id: &str, status: &str) -> ClientUpdate {
        ClientUpdate {
            id: id.into(),
            client_status: status.into(),
            ..ClientUpdate::default()
        }
    }

    fn report_of(updates: Vec<ClientUpdate>) -> Write {
        Write::ClientUpdates {
            node_id: "n1".into(),
            updates,
            seed: "seed".into(),
            derived: true,
            progress: true,
            away: true,
        }
    }

    fn try_at(store: &mut StateStore, index: u64, write: Write) -> Result<Applied, CommitError> {
        let mut txn = store.txn(index).unwrap();
        let applied = apply(&mut txn, write, NOW)?;
        txn.commit();
        Ok(applied)
    }

    fn status(state: &Snapshot, id: &str) -> (String, u64) {
        let a = state.alloc(id).unwrap();
        (a.client_status.clone(), a.modify_index)
    }

    // req: WIRE-001 (as recorded: an update writes the client's fields, and moves
    // `ModifyIndex` but not `AllocModifyIndex`; the same one again changes nothing
    // but the index)
    #[test]
    fn a_report_changes_only_the_clients_fields() {
        let before = Allocation {
            desired_description: "kept".into(),
            followup_eval_id: "f".into(),
            deployment_status: Some(Box::new(AllocDeploymentStatus {
                canary: true,
                ..AllocDeploymentStatus::default()
            })),
            ..of("a", "web", "n1", "pending")
        };
        let mut store = with(vec![job()], vec![before.clone()]);
        let states = IndexMap::from([("t".to_owned(), Some(TaskState::default()))]);
        let network = Box::new(AllocNetworkStatus {
            address: "127.0.0.1".into(),
            ..AllocNetworkStatus::default()
        });
        let update = ClientUpdate {
            client_description: "Tasks are running".into(),
            task_states: Some(states.clone()),
            network_status: Some(network.clone()),
            ..says("a", "running")
        };
        for index in [10, 11] {
            let applied = try_at(&mut store, index, report_of(vec![update.clone()])).unwrap();
            assert_eq!((applied.evals.len(), applied.freed.len()), (0, 0));
            let want = Allocation {
                client_status: "running".into(),
                client_description: "Tasks are running".into(),
                task_states: Some(states.clone()),
                network_status: Some(network.clone()),
                modify_time: NOW,
                modify_index: index,
                ..before.clone()
            };
            assert_eq!(**store.snapshot().alloc("a").unwrap(), want);
        }
        let state = store.snapshot();
        let summary = state.job_summary("default", "web").unwrap();
        assert_eq!(summary.modify_index, 10, "not written again");
    }

    // req: WIRE-001 (health: one that the client does not know leaves what is
    // there, and so does the same health again, with another time too, as recorded;
    // else it is written with the write's index, and `Canary` stays, by the
    // deployment watcher's write too)
    #[test]
    fn a_report_of_health_keeps_the_canary() {
        for canary in [true, false] {
            let mut store = with(
                vec![job()],
                vec![Allocation {
                    deployment_status: canary.then(|| {
                        Box::new(AllocDeploymentStatus {
                            canary,
                            ..AllocDeploymentStatus::default()
                        })
                    }),
                    ..of("a", "web", "n1", "running")
                }],
            );
            let timestamp = GoTime::from_unix(77, 5);
            let known = ClientUpdate {
                health: Some(ClientHealth {
                    healthy: true,
                    timestamp,
                }),
                ..says("a", "running")
            };
            let want = |healthy, modify_index| {
                Some(Box::new(AllocDeploymentStatus {
                    canary,
                    healthy: Some(healthy),
                    modify_index,
                    timestamp,
                }))
            };
            let health = |store: &StateStore| {
                let state = store.snapshot();
                state.alloc("a").unwrap().deployment_status.clone()
            };
            try_at(&mut store, 10, report_of(vec![known])).unwrap();
            assert_eq!(health(&store), want(true, 10));
            try_at(&mut store, 11, report_of(vec![says("a", "running")])).unwrap();
            assert_eq!(health(&store), want(true, 10), "not said again");
            let reports = |healthy, timestamp| {
                report_of(vec![ClientUpdate {
                    health: Some(ClientHealth { healthy, timestamp }),
                    ..says("a", "running")
                }])
            };
            try_at(&mut store, 12, reports(true, GoTime::from_unix(78, 0))).unwrap();
            assert_eq!(health(&store), want(true, 10), "the same again");
            for (index, healthy) in [(13, false), (14, true)] {
                try_at(&mut store, index, reports(healthy, timestamp)).unwrap();
                assert_eq!(health(&store), want(healthy, index), "another one");
            }
            let watcher = Write::Deployments(DeploymentWrites {
                alloc_health: vec![AllocHealth {
                    alloc_id: "a".into(),
                    healthy: false,
                    at: jiff::Timestamp::new(77, 5).unwrap(),
                }],
                ..DeploymentWrites::default()
            });
            try_at(&mut store, 15, watcher).unwrap();
            assert_eq!(health(&store), want(false, 15));
        }
    }

    // req: WIRE-001 (plan Q5: `complete` and `failed` stay, whatever comes later;
    // from anything else each status that a client may send is taken)
    #[test]
    fn an_ended_allocation_stays_ended() {
        let taken = ["pending", "running", "complete", "failed"];
        for before in [
            "pending", "running", "complete", "failed", "lost", "unknown",
        ] {
            for sent in taken {
                let mut store = with(vec![job()], vec![of("a", "web", "n1", before)]);
                let late = ClientUpdate {
                    client_description: "late".into(),
                    ..says("a", sent)
                };
                try_at(&mut store, 10, report_of(vec![late])).unwrap();
                let state = store.snapshot();
                let ended = before == "complete" || before == "failed";
                let stays = ended && before != sent;
                let want = if stays { (before, 3) } else { (sent, 10) };
                assert_eq!(status(&state, "a"), (want.0.into(), want.1), "{before}");
                let described = &state.alloc("a").unwrap().client_description;
                assert_eq!(described.is_empty(), stays, "{before}, {sent}");
            }
        }
        // Within one update, too.
        let mut store = with(vec![job()], vec![of("a", "web", "n1", "running")]);
        let both = vec![says("a", "complete"), says("a", "running")];
        try_at(&mut store, 10, report_of(both)).unwrap();
        assert_eq!(status(&store.snapshot(), "a"), ("complete".into(), 10));
    }

    // req: WIRE-001 (plan Q4, ronin's own rule: an allocation of another node is as
    // one that does not exist. Such entries are left out and the others written; if
    // none is left the table's index moves all the same, as recorded)
    #[test]
    fn a_node_reports_only_its_own_allocations() {
        for others in [vec!["b"], vec!["nope"], vec!["b", "nope"], vec![]] {
            for own in [true, false] {
                let allocs = vec![
                    of("a", "web", "n1", "pending"),
                    of("b", "web", "n2", "pending"),
                ];
                let mut store = with(vec![job()], allocs);
                let mut updates: Vec<_> = others.iter().map(|id| says(id, "running")).collect();
                if own {
                    updates.push(says("a", "running"));
                }
                try_at(&mut store, 10, report_of(updates)).unwrap();
                let state = store.snapshot();
                let want = if own { ("running", 10) } else { ("pending", 3) };
                assert_eq!(status(&state, "a"), (want.0.into(), want.1));
                assert_eq!(status(&state, "b"), ("pending".into(), 3));
                assert_eq!(state.allocs().count(), 2);
                assert_eq!(state.table_index(Table::Allocs), 10);
            }
        }
    }

    // req: WIRE-001 (as recorded: a node that is `down` or `disconnected` may not
    // report, judged again at the apply, which then writes nothing; nor may one
    // that was purged)
    #[test]
    fn a_node_that_is_away_reports_nothing() {
        let mut store = with(vec![job()], vec![of("a", "web", "n1", "running")]);
        let report = || report_of(vec![says("a", "complete")]);
        for away in ["down", "disconnected"] {
            let mut txn = store.next_txn();
            txn.upsert_node(node("n1", away));
            txn.commit();
            let refused = try_at(&mut store, 10, report()).unwrap_err();
            let why = format!("node n1 is not allowed to update allocs while in status {away}");
            assert_eq!(refused.to_string(), why);
        }
        let mut txn = store.next_txn();
        txn.delete_node("n1");
        txn.commit();
        let refused = try_at(&mut store, 10, report()).unwrap_err();
        assert_eq!(refused.to_string(), "Permission denied");
        assert_eq!(status(&store.snapshot(), "a"), ("running".into(), 3));

        let mut txn = store.next_txn();
        txn.upsert_node(node("n1", "initializing"));
        txn.commit();
        try_at(&mut store, 10, report()).unwrap();
        assert_eq!(status(&store.snapshot(), "a"), ("complete".into(), 10));
    }

    // req: WIRE-001, STS-4 (as recorded: the summary and the status of the job
    // follow; a batch job whose last allocation is complete is dead)
    #[test]
    fn the_job_follows_its_allocations() {
        let allocs = ["a", "b"].map(|id| of(id, "sum", "n1", "running"));
        let mut store = with(vec![job_of("sum", "batch", 0)], allocs.into());
        for (index, id, want) in [(10, "a", ("running", 1, 1)), (11, "b", ("dead", 0, 2))] {
            let applied = try_at(&mut store, index, report_of(vec![says(id, "complete")])).unwrap();
            let state = store.snapshot();
            let summary = state.job_summary("default", "sum").unwrap();
            let g = summary.summary.as_ref().unwrap()["g"].clone();
            let job = state.job("default", "sum").unwrap();
            assert_eq!((&*job.status, g.running, g.complete), want);
            assert_eq!(applied.jobs.len(), 1, "its status changed");
        }
    }

    // req: STS-4 (the last allocation of a dispatched or periodic child ends: the
    // child is dead, and its parent counts it so and stays what it was)
    #[test]
    fn a_parent_follows_a_report_for_its_child() {
        for periodic in [true, false] {
            let parent = Job {
                periodic: periodic.then(Box::default),
                parameterized_job: (!periodic).then(Box::default),
                status: "running".into(),
                ..job_of("web", "batch", 0)
            };
            let child = Job {
                parent_id: "web".into(),
                status: "running".into(),
                ..job_of("web/child", "batch", 0)
            };
            let mut store = with(
                vec![parent, child],
                vec![of("a", "web/child", "n1", "pending")],
            );
            for (index, says_it, want) in [(4, "running", (0, 1, 0)), (5, "complete", (0, 0, 1))] {
                try_at(&mut store, index, report_of(vec![says("a", says_it)])).unwrap();
                let state = store.snapshot();
                let summary = state.job_summary("default", "web").unwrap();
                let c = summary.children.as_ref().unwrap();
                assert_eq!(
                    (c.pending, c.running, c.dead),
                    want,
                    "{periodic}, {says_it}"
                );
            }
            let state = store.snapshot();
            assert_eq!(state.job("default", "web/child").unwrap().status, "dead");
            assert_eq!(state.job("default", "web").unwrap().status, "running");
        }
    }

    // req: SCH-001 (an allocation that is live before a write and not after it frees
    // room on its node, whatever wrote it; each class is named once)
    #[test]
    fn what_ends_or_stops_frees_room() {
        let stop = |id: &str, node: &str| {
            let stopped = Allocation {
                desired_status: "stop".into(),
                ..of(id, "web", node, "running")
            };
            let committed = PlanRequest {
                stop: IndexMap::from([(node.to_owned(), vec![stopped])]),
                ..PlanRequest::default()
            };
            let result = PlanResult {
                committed,
                ..PlanResult::default()
            };
            Write::Plan(ticket(), result)
        };
        let placed = PlanResult {
            committed: PlanRequest {
                upsert: by_node(vec![of("new", "web", "n1", "pending")]),
                ..PlanRequest::default()
            },
            ..PlanResult::default()
        };
        let purge = Write::NodePurge {
            node_id: "n2".into(),
            seed: None,
        };
        let mark = Write::StopAlloc {
            alloc_id: "a".into(),
            eval_id: "e".into(),
        };
        let both = vec![says("a", "complete"), says("b", "failed")];
        for (write, want) in [
            (report_of(both), vec!["v1:n1"]),
            (report_of(vec![says("a", "running")]), vec![]),
            (report_of(vec![says("ended", "complete")]), vec![]),
            (report_of(vec![says("stopped", "complete")]), vec![]),
            (report_of(vec![says("c", "complete")]), vec![]),
            (stop("a", "n1"), vec!["v1:n1"]),
            (stop("c", "n2"), vec!["v1:n2"]),
            (stop("ended", "n1"), vec![]),
            (Write::Plan(ticket(), placed), vec![]),
            (purge, vec!["v1:n2"]),
            (mark, vec![]),
        ] {
            let stopped = Allocation {
                desired_status: "stop".into(),
                ..of("stopped", "web", "n1", "running")
            };
            let allocs = vec![
                of("a", "web", "n1", "running"),
                of("b", "web", "n1", "running"),
                of("c", "web", "n2", "running"),
                of("ended", "web", "n1", "complete"),
                stopped,
            ];
            let mut store = with(vec![job()], allocs);
            let what = format!("{write:?}");
            let applied = try_at(&mut store, 10, write).unwrap();
            assert_eq!(applied.freed, want, "{what}");
        }
    }

    // req: SCH-001 (the leader hears of the room: the evaluation that waits for it
    // goes to the broker)
    #[test]
    fn freed_room_releases_a_blocked_evaluation() {
        let mut l = leader();
        l.eval_committed(eval("e1", "blocked", 3), 3);
        assert_eq!(l.blocked().stats().total_blocked, 1);
        let applied = Applied {
            freed: vec!["v1:n1".into()],
            ..Applied::default()
        };
        report(&mut l, &applied, 10);
        let left = l.blocked().stats().total_blocked;
        assert_eq!((left, l.broker().stats().total_ready), (0, 1));
    }

    // req: SCH-001 (as recorded: a failure that may be rescheduled, now or later,
    // makes an `alloc-failure` evaluation in the write; none if it may not)
    #[test]
    fn a_failure_is_evaluated_if_it_may_be_rescheduled() {
        let run = || of("a", "j", "n1", "running");
        let stopped = Allocation {
            desired_status: "stop".into(),
            ..run()
        };
        let elsewhere = Allocation {
            task_group: "gone".into(),
            ..run()
        };
        let stop = Job {
            stop: true,
            ..job_of("j", "batch", 1)
        };
        let now = Allocation {
            desired_transition: DesiredTransition {
                reschedule: Some(true),
                ..DesiredTransition::default()
            },
            ..run()
        };
        let batch = || vec![job_of("j", "batch", 1)];
        for (what, jobs, alloc, sent, want) in [
            ("later", batch(), run(), "failed", 1),
            ("now", batch(), now, "failed", 1),
            (
                "service",
                vec![job_of("j", "service", 1)],
                run(),
                "failed",
                1,
            ),
            ("complete", batch(), run(), "complete", 0),
            (
                "no attempts",
                vec![job_of("j", "batch", 0)],
                run(),
                "failed",
                0,
            ),
            ("system", vec![job_of("j", "system", 1)], run(), "failed", 0),
            ("not wanted", batch(), stopped, "failed", 0),
            ("no group", batch(), elsewhere, "failed", 0),
            ("job stopped", vec![stop], run(), "failed", 0),
            ("job gone", vec![], run(), "failed", 0),
            (
                "failed before",
                batch(),
                of("a", "j", "n1", "failed"),
                "failed",
                0,
            ),
            (
                "from lost",
                batch(),
                of("a", "j", "n1", "lost"),
                "failed",
                1,
            ),
        ] {
            let mut store = with(jobs, vec![alloc]);
            let applied = try_at(&mut store, 10, report_of(vec![says("a", sent)])).unwrap();
            assert_eq!(applied.evals.len(), want, "{what}");
            if let Some(e) = applied.evals.first() {
                let kind = store.snapshot().job("default", "j").unwrap().r#type.clone();
                let want = Evaluation {
                    id: e.id.clone(),
                    job_id: "j".into(),
                    r#type: kind,
                    job_modify_index: 2,
                    triggered_by: "alloc-failure".into(),
                    create_time: NOW,
                    modify_time: NOW,
                    ..eval("", "pending", 10)
                };
                assert_eq!(**e, want, "{what}");
                assert_eq!(store.snapshot().eval(&e.id), Some(e));
            }
        }
    }

    // req: STS-4 (one evaluation for each job in a write, in the order of the
    // client's entries, with IDs that every server makes from the seed)
    #[test]
    fn a_report_evaluates_each_job_once() {
        let ids = |seed: &str| {
            let jobs = ["z", "b"].map(|id| job_of(id, "batch", 1));
            let allocs = [("1", "z"), ("2", "b"), ("3", "z"), ("4", "b")];
            let allocs = allocs.map(|(id, job)| of(id, job, "n1", "running"));
            let mut store = with(jobs.into(), allocs.into());
            let write = Write::ClientUpdates {
                node_id: "n1".into(),
                updates: ["1", "2", "3", "4"].map(|id| says(id, "failed")).into(),
                seed: seed.into(),
                derived: true,
                progress: true,
                away: true,
            };
            let applied = try_at(&mut store, 10, write).unwrap();
            let of = applied
                .evals
                .iter()
                .map(|e| (e.job_id.clone(), e.id.clone()));
            of.collect::<Vec<_>>()
        };
        let made = ids("1");
        let jobs: Vec<_> = made.iter().map(|(job, _)| job.as_str()).collect();
        assert_eq!(jobs, ["z", "b"]);
        assert_eq!(made, ids("1"));
        assert!(made.iter().all(|e| !ids("2").contains(e)));
        assert_ne!(made[0].1, made[1].1);
    }

    // req: STS-4 (what a plan or a purge says of an allocation that ended meanwhile
    // changes no client status: `complete`, `failed` and `lost` stay)
    #[test]
    fn a_plan_or_a_purge_leaves_an_ended_allocation_its_end() {
        for ended in ["complete", "failed", "lost"] {
            for (planned, stops) in [("lost", true), ("unknown", false)] {
                let allocs = vec![of("a", "web", "n1", ended), of("b", "web", "n1", "running")];
                let mut store = with(vec![job()], allocs);
                let list = ["a", "b"].map(|id| Allocation {
                    desired_status: if stops { "stop" } else { "run" }.into(),
                    ..of(id, "web", "n1", planned)
                });
                let list = by_node(list.into());
                let mut committed = PlanRequest::default();
                *(if stops {
                    &mut committed.stop
                } else {
                    &mut committed.upsert
                }) = list;
                let result = PlanResult {
                    committed,
                    ..PlanResult::default()
                };
                try_at(&mut store, 10, Write::Plan(ticket(), result)).unwrap();
                let state = store.snapshot();
                assert_eq!(status(&state, "a"), (ended.into(), 10));
                assert_eq!(status(&state, "b"), (planned.into(), 10));
                let desired = &state.alloc("a").unwrap().desired_status;
                assert_eq!(desired == "stop", stops);
            }
            let allocs = vec![of("a", "web", "n1", ended), of("b", "web", "n1", "unknown")];
            let mut store = with(vec![job()], allocs);
            let purge = Write::NodePurge {
                node_id: "n1".into(),
                seed: None,
            };
            try_at(&mut store, 10, purge).unwrap();
            let state = store.snapshot();
            assert_eq!(status(&state, "a"), (ended.into(), 3));
            assert_eq!(status(&state, "b"), ("lost".into(), 10));
        }
    }
}

/// The counts of a deployment (`rpc.md` §4, "The counts of a deployment";
/// `fixtures/api/recorded/deployments.json`, and the event streams of
/// `devenv/scripts/alloc-interop.sh`).
mod deployment_counts {
    use super::*;
    use ronin_server::commit::{ClientHealth, ClientUpdate};
    use ronin_server::deployments::Promotion;
    use ronin_server::gc::{GcPlan, Target};
    use ronin_server::{AllocHealth, DeploymentUpdate, DeploymentWrites};
    use ronin_state::StateExt;
    use ronin_structs::go::GoTime;
    use ronin_structs::{
        AllocDeploymentStatus, DeploymentState, Node, ReschedulePolicy, TaskGroup,
    };

    /// A running deployment `d1` of the groups `g` and `other`.
    fn deployment() -> Deployment {
        let group = |name: &str| (name.to_owned(), Some(DeploymentState::default()));
        Deployment {
            id: "d1".into(),
            namespace: "default".into(),
            job_id: "web".into(),
            status: "running".into(),
            task_groups: Some(IndexMap::from([group("g"), group("other")])),
            ..Default::default()
        }
    }

    /// A new allocation of `d1`.
    fn new(id: &str, canary: bool) -> Allocation {
        Allocation {
            deployment_id: "d1".into(),
            deployment_status: Some(Box::new(AllocDeploymentStatus {
                canary,
                ..Default::default()
            })),
            job: None,
            ..alloc(id, 0)
        }
    }

    fn plan(
        upsert: Vec<Allocation>,
        stop: Vec<Allocation>,
        deployment: Option<Deployment>,
    ) -> Write {
        let committed = PlanRequest {
            upsert: by_node(upsert),
            stop: by_node(stop),
            deployment,
            ..Default::default()
        };
        let result = PlanResult {
            committed,
            derived: true,
            ..Default::default()
        };
        Write::Plan(ticket(), result)
    }

    /// What the client says of these allocations' health.
    fn reports(of: &[(&str, Option<bool>)]) -> Write {
        let one = |(id, healthy): &(&str, Option<bool>)| ClientUpdate {
            id: (*id).into(),
            client_status: "running".into(),
            health: healthy.map(|healthy| ClientHealth {
                healthy,
                timestamp: GoTime::from_unix(77, 0),
            }),
            ..Default::default()
        };
        Write::ClientUpdates {
            node_id: "n1".into(),
            updates: of.iter().map(one).collect(),
            seed: "seed".into(),
            derived: true,
            progress: true,
            away: true,
        }
    }

    fn by_hand(id: &str, healthy: bool) -> AllocHealth {
        AllocHealth {
            alloc_id: id.into(),
            healthy,
            at: jiff::Timestamp::UNIX_EPOCH,
        }
    }

    /// The change of `d1`, which is at `modify_index`, to `status`.
    fn change(modify_index: u64, status: &str) -> DeploymentUpdate {
        DeploymentUpdate {
            id: "d1".into(),
            modify_index,
            status: status.into(),
            status_description: String::new(),
            promote: vec![],
            restarted: vec![],
            revert_to: None,
            stable: false,
            ..DeploymentUpdate::default()
        }
    }

    /// The node `n1` and the job, at index 3.
    fn empty() -> StateStore {
        let mut store = StateStore::new();
        let mut txn = store.txn(3).unwrap();
        txn.upsert_node(Node {
            id: "n1".into(),
            status: "ready".into(),
            scheduling_eligibility: "eligible".into(),
            ..Default::default()
        });
        txn.upsert_job(job());
        txn.commit();
        store
    }

    fn write(store: &mut StateStore, write: Write) -> Applied {
        let mut txn = store.next_txn();
        let applied = apply(&mut txn, write, NOW).unwrap();
        txn.commit();
        applied
    }

    fn group(store: &StateStore, name: &str) -> DeploymentState {
        let state = store.snapshot();
        let d = state.deployment("d1").unwrap();
        d.task_groups.as_ref().unwrap()[name].clone().unwrap()
    }

    /// Placed, healthy and unhealthy in `g`.
    fn counts(store: &StateStore) -> (i64, i64, i64) {
        let g = group(store, "g");
        (g.placed_allocs, g.healthy_allocs, g.unhealthy_allocs)
    }

    fn modified(store: &StateStore) -> u64 {
        store.snapshot().deployment("d1").unwrap().modify_index
    }

    // req: STS-4, WIRE-001 (as recorded: a placement and each change of health
    // count in the write that brings them, which moves the deployment; the same
    // report again does not)
    #[test]
    fn placements_and_health_are_counted() {
        let mut store = empty();
        let both = vec![new("a", false), new("b", false)];
        write(&mut store, plan(both, vec![], Some(deployment())));
        assert_eq!((counts(&store), modified(&store)), ((2, 0, 0), 4));
        assert_eq!(group(&store, "g").placed_canaries, None);
        assert_eq!(group(&store, "other"), DeploymentState::default());
        let state = store.snapshot();
        assert_eq!(state.deployment("d1").unwrap().modify_time, NOW);

        write(&mut store, reports(&[("a", None), ("b", None)]));
        assert_eq!((counts(&store), modified(&store)), ((2, 0, 0), 4));
        for _ in 0..2 {
            let health = [("a", Some(true)), ("b", Some(false))];
            write(&mut store, reports(&health));
            assert_eq!((counts(&store), modified(&store)), ((2, 1, 1), 6));
        }
        write(&mut store, reports(&[("a", Some(false))]));
        assert_eq!((counts(&store), modified(&store)), ((2, 0, 2), 8));
        write(&mut store, reports(&[("b", Some(true)), ("a", Some(true))]));
        assert_eq!((counts(&store), modified(&store)), ((2, 2, 0), 9));
    }

    // req: STS-4, WIRE-001 (as recorded: `RequireProgressBy` is the time of the first
    // placement plus `progress_deadline`, then that of each health that becomes good;
    // ronin's own: it never goes back. An old entry leaves it)
    #[test]
    fn the_progress_deadline_moves_with_the_progress() {
        const S: i64 = 1_000_000_000;
        let placed = |id: &str, at: i64, deployment: Option<Deployment>, checked: bool| {
            let alloc = Allocation {
                create_time: at * S,
                ..new(id, false)
            };
            let Write::Plan(ticket, mut result) = plan(vec![alloc], vec![], deployment) else {
                unreachable!()
            };
            result.checked = checked;
            Write::Plan(ticket, result)
        };
        let said = |id: &str, healthy: bool, at: i64, moves: bool| {
            let mut report = reports(&[(id, Some(healthy))]);
            let Write::ClientUpdates {
                updates, progress, ..
            } = &mut report
            else {
                unreachable!()
            };
            updates[0].health.as_mut().unwrap().timestamp = GoTime::from_unix(at, 0);
            *progress = moves;
            report
        };
        let hand = |id: &str, at: i64, progress: bool| {
            Write::Deployments(DeploymentWrites {
                alloc_health: vec![AllocHealth {
                    at: jiff::Timestamp::from_second(at).unwrap(),
                    ..by_hand(id, true)
                }],
                derived: true,
                progress,
                ..Default::default()
            })
        };
        let of = |limit: i64| {
            let mut d = deployment();
            d.task_groups.as_mut().unwrap()["g"]
                .as_mut()
                .unwrap()
                .progress_deadline = limit * S;
            Some(d)
        };
        let by = |store: &StateStore| group(store, "g").require_progress_by;
        for (limit, now, want) in [
            (600, true, [605, 605, 605, 677, 677, 690]),
            (600, false, [0; 6]),
            (0, true, [0; 6]),
        ] {
            let mut store = empty();
            let steps = [
                placed("a", 5, of(limit), now),
                placed("b", 9, None, now),
                said("a", false, 50, now),
                said("a", true, 77, now),
                said("b", true, 60, now),
                hand("c", 90, now),
            ];
            write(&mut store, placed("c", 9, of(limit), false));
            let mut txn = store.next_txn();
            txn.upsert_deployment(of(limit).unwrap());
            txn.commit();
            for (step, want) in steps.into_iter().zip(want) {
                let what = format!("{limit} {now} {want}: {step:?}");
                write(&mut store, step);
                let want = match want {
                    0 => GoTime::default(),
                    want => GoTime::from_unix(want, 0),
                };
                assert_eq!(by(&store), want, "{what}");
            }
            assert_eq!(
                group(&store, "other").require_progress_by,
                GoTime::default()
            );
        }
    }

    // req: STS-4 (ronin's own: a failure that was decided on another version of the
    // job does not undo the one that it has now; an old entry does)
    #[test]
    fn a_failure_rolls_back_only_the_version_it_saw() {
        for (seen, now, rolled_back) in [(Some(1), 1, true), (Some(1), 2, false), (None, 2, true)] {
            let mut store = empty();
            let mut txn = store.next_txn();
            for version in 0..=now {
                let job = Job { version, ..job() };
                txn.upsert_job_version(job.clone());
                txn.upsert_job(job);
            }
            txn.upsert_deployment(Deployment {
                job_version: 1,
                modify_index: 4,
                ..deployment()
            });
            txn.commit();
            let why = "Failed due to progress deadline";
            let fails = DeploymentUpdate {
                status_description: format!("{why} - rolling back to job version 0"),
                revert_to: Some(0),
                seen_version: seen,
                ..change(4, "failed")
            };
            let fails = DeploymentWrites {
                updates: vec![fails],
                derived: true,
                ..Default::default()
            };
            write(&mut store, Write::Deployments(fails.clone()));
            let state = store.snapshot();
            let version = state.job("default", "web").unwrap().version;
            let d = state.deployment("d1").unwrap();
            assert_eq!(d.status, "failed");
            let (left, says) = if rolled_back {
                (now + 1, &fails.updates[0].status_description[..])
            } else {
                (now, why)
            };
            assert_eq!((version, &d.status_description[..]), (left, says));
        }
    }

    // req: STS-4, WIRE-001 (a follower may pass the same report on twice, each time
    // with a seed of its own: its job is evaluated once and the health counts once,
    // but it is written again)
    #[test]
    fn a_report_that_comes_twice_counts_once() {
        let mut store = empty();
        let mut txn = store.next_txn();
        txn.upsert_job(Job {
            task_groups: Some(vec![TaskGroup {
                name: "g".into(),
                reschedule_policy: Some(Box::new(ReschedulePolicy {
                    unlimited: true,
                    ..ReschedulePolicy::default()
                })),
                ..TaskGroup::default()
            }]),
            ..job()
        });
        txn.commit();
        let placed = plan(vec![new("a", false)], vec![], Some(deployment()));
        write(&mut store, placed);
        for (seed, evals, index) in [("one", 1, 6), ("two", 0, 7)] {
            let mut report = reports(&[("a", Some(false))]);
            let Write::ClientUpdates {
                updates, seed: s, ..
            } = &mut report
            else {
                unreachable!()
            };
            updates[0].client_status = "failed".into();
            *s = seed.into();
            let applied = write(&mut store, report);
            assert_eq!(applied.evals.len(), evals, "{seed}");
            assert_eq!((counts(&store), modified(&store)), ((1, 0, 1), 6));
            let state = store.snapshot();
            assert_eq!(state.evals().count(), 1);
            assert_eq!(state.alloc("a").unwrap().modify_index, index);
        }
    }

    // req: STS-4 (as recorded, steps 34 to 38: a canary is named; one that an
    // operator calls unhealthy moves from one count to the other in the write that
    // fails the deployment)
    #[test]
    fn a_canary_is_named_and_its_health_by_hand_counts() {
        let mut store = empty();
        let canary = vec![new("c", true)];
        write(&mut store, plan(canary, vec![], Some(deployment())));
        write(&mut store, reports(&[("c", Some(true))]));
        let named = Some(vec!["c".to_owned()]);
        assert_eq!(group(&store, "g").placed_canaries, named);
        assert_eq!((counts(&store), modified(&store)), ((1, 1, 0), 5));
        let unhealthy = DeploymentWrites {
            updates: vec![change(5, "failed")],
            alloc_health: vec![by_hand("c", false)],
            derived: true,
            ..Default::default()
        };
        let applied = write(&mut store, Write::Deployments(unhealthy));
        assert_eq!(applied.updated, Some(true));
        assert_eq!((counts(&store), modified(&store)), ((1, 0, 1), 6));
        let state = store.snapshot();
        assert_eq!(state.deployment("d1").unwrap().status, "failed");
        assert_eq!(group(&store, "g").placed_canaries, named);
    }

    // req: STS-4 (as recorded, `again-service` and `stopped`: a replacement counts
    // as placed again, and the one before stays counted; a stop takes nothing
    // back, and a report counts after the deployment has ended too. That a
    // collected one stays counted is not recorded)
    #[test]
    fn what_was_counted_stays_counted() {
        let mut store = empty();
        write(
            &mut store,
            plan(vec![new("a", false)], vec![], Some(deployment())),
        );
        write(&mut store, reports(&[("a", Some(false))]));
        let old = Allocation {
            desired_status: "stop".into(),
            ..store.snapshot().alloc("a").unwrap().as_ref().clone()
        };
        let next = Allocation {
            previous_allocation: "a".into(),
            ..new("b", false)
        };
        write(&mut store, plan(vec![next], vec![old], None));
        assert_eq!((counts(&store), modified(&store)), ((2, 0, 1), 6));

        let ends = DeploymentWrites {
            updates: vec![change(6, "cancelled")],
            ..Default::default()
        };
        write(&mut store, Write::Deployments(ends));
        write(&mut store, reports(&[("b", Some(false))]));
        assert_eq!((counts(&store), modified(&store)), ((2, 0, 2), 8));

        let state = store.snapshot();
        let collected = GcPlan {
            allocs: vec![Target {
                id: "a".into(),
                modify_index: state.alloc("a").unwrap().modify_index,
            }],
            ..Default::default()
        };
        write(&mut store, Write::Gc(collected));
        assert!(store.snapshot().alloc("a").is_none());
        assert_eq!((counts(&store), modified(&store)), ((2, 0, 2), 8));
    }

    // req: STS-4 (an allocation whose deployment was collected, and one without a
    // deployment, count nowhere; what an earlier build did not count does not make
    // a count negative)
    #[test]
    fn nothing_is_counted_below_zero_or_without_a_deployment() {
        let mut store = empty();
        let gone = Allocation {
            deployment_id: "gone".into(),
            ..new("x", false)
        };
        let none = Allocation {
            deployment_id: String::new(),
            ..new("y", false)
        };
        write(&mut store, plan(vec![gone, none], vec![], None));
        assert_eq!(store.snapshot().deployments().count(), 0);

        let mut txn = store.next_txn();
        txn.upsert_deployment(deployment());
        for (id, healthy) in [("a", true), ("b", false)] {
            let status = AllocDeploymentStatus {
                healthy: Some(healthy),
                ..Default::default()
            };
            txn.upsert_alloc(Allocation {
                deployment_status: Some(Box::new(status)),
                ..new(id, false)
            });
        }
        txn.commit();
        write(&mut store, reports(&[("a", Some(false))]));
        assert_eq!(counts(&store), (0, 0, 1));
        let swap = [("a", Some(true)), ("b", Some(true))];
        write(&mut store, reports(&swap));
        assert_eq!(counts(&store), (0, 2, 0));
    }

    // req: STS-4, spec 05 §3 (a change by hand that depends on nothing but that the
    // deployment goes on applies whatever was written meanwhile, and leaves that as it
    // is: the counts, a promotion and the later deadline that it set)
    #[test]
    fn a_change_by_hand_applies_to_what_was_written_meanwhile() {
        let at = |s| jiff::Timestamp::from_second(s).unwrap();
        let by = |s| {
            vec![Promotion {
                group: "g".into(),
                require_progress_by: Some(at(s)),
            }]
        };
        let mut store = empty();
        let canary = vec![new("c", true)];
        write(&mut store, plan(canary, vec![], Some(deployment())));
        write(&mut store, reports(&[("c", Some(true))]));
        let all = |updates| {
            Write::Deployments(DeploymentWrites {
                updates,
                derived: true,
                ..Default::default()
            })
        };
        let promotion = DeploymentUpdate {
            promote: by(100),
            ..change(5, "running")
        };
        write(&mut store, all(vec![promotion]));
        for (deadline, status, want) in [(90, "paused", 100), (110, "running", 110)] {
            let change = DeploymentUpdate {
                restarted: by(deadline),
                unless_ended: true,
                ..change(4, status)
            };
            let applied = write(&mut store, all(vec![change]));
            assert_eq!(applied.updated, Some(true));
            let g = group(&store, "g");
            assert!(g.promoted);
            assert_eq!(g.require_progress_by, GoTime::from_unix(want, 0));
            assert_eq!((g.placed_allocs, g.healthy_allocs), (1, 1));
            let state = store.snapshot();
            assert_eq!(state.deployment("d1").unwrap().status, status);
        }
    }

    // req: STS-4, spec 05 §3 (a promotion makes normal allocations of the live canaries
    // of its groups, and their client learns of it: recorded for a healthy one, in the
    // event streams of `devenv/scripts/alloc-interop.sh`. An entry of an earlier build
    // changes only the deployment)
    #[test]
    fn a_promoted_canary_is_one_no_more() {
        let of = |id: &str, canary, group: &str, client_status: &str| Allocation {
            task_group: group.into(),
            client_status: client_status.into(),
            modify_time: 5,
            ..new(id, canary)
        };
        for canaries in [true, false] {
            let mut store = empty();
            let allocs = vec![
                of("healthy", true, "g", "running"),
                of("unhealthy", true, "g", "running"),
                of("ended", true, "g", "failed"),
                of("normal", false, "g", "running"),
                of("waits", true, "other", "running"),
            ];
            write(&mut store, plan(allocs, vec![], Some(deployment())));
            let health = [("healthy", Some(true)), ("unhealthy", Some(false))];
            write(&mut store, reports(&health));
            let before = store.snapshot();
            let promotion = DeploymentUpdate {
                promote: vec![Promotion {
                    group: "g".into(),
                    require_progress_by: None,
                }],
                canaries,
                ..change(5, "running")
            };
            let writes = DeploymentWrites {
                updates: vec![promotion],
                derived: true,
                ..Default::default()
            };
            write(&mut store, Write::Deployments(writes));
            let state = store.snapshot();
            for old in before.allocs_by_deployment("d1") {
                let mut want = old.as_ref().clone();
                if canaries && ["healthy", "unhealthy"].contains(&&*old.id) {
                    let status = want.deployment_status.as_mut().unwrap();
                    (status.canary, status.modify_index) = (false, 6);
                    (want.modify_index, want.alloc_modify_index) = (6, 6);
                }
                assert_eq!(state.alloc(&old.id).unwrap().as_ref(), &want);
            }
            let g = group(&store, "g");
            assert!(g.promoted && !group(&store, "other").promoted);
            assert_eq!(g.placed_canaries.unwrap().len(), 3);
            assert_eq!((g.healthy_allocs, g.unhealthy_allocs), (1, 1));
        }
    }

    // req: STS-4, spec 05 §3 (a canary that is placed by a plan from before the promotion
    // of its group is none any more; an entry of an earlier build places it as one)
    #[test]
    fn a_canary_that_comes_after_the_promotion_is_none() {
        for (checked, left) in [(true, vec!["other"]), (false, vec!["late", "other"])] {
            let mut store = empty();
            let mut promoted = deployment();
            let g = promoted.task_groups.as_mut().unwrap().get_mut("g");
            g.unwrap().as_mut().unwrap().promoted = true;
            write(&mut store, plan(vec![], vec![], Some(promoted)));
            let other = Allocation {
                task_group: "other".into(),
                ..new("other", true)
            };
            let mut late = plan(vec![new("late", true), other], vec![], None);
            match &mut late {
                Write::Plan(_, result) => result.checked = checked,
                other => panic!("{other:?}"),
            }
            write(&mut store, late);
            let state = store.snapshot();
            let canary = |a: &&Arc<Allocation>| a.deployment_status.as_ref().unwrap().canary;
            let canaries = state.allocs_by_deployment("d1").filter(canary);
            let mut canaries: Vec<_> = canaries.map(|a| a.id.clone()).collect();
            canaries.sort();
            assert_eq!(canaries, left);
            assert_eq!(state.allocs_by_deployment("d1").count(), 2);
            let placed = group(&store, "g").placed_canaries.unwrap_or_default();
            assert_eq!(placed.len(), left.len() - 1);
        }
    }

    // req: STS-4, spec 05 §3 (a change that comes too late writes nothing, its
    // evaluation neither; another one goes on)
    #[test]
    fn a_late_change_writes_no_evaluation() {
        for (ended, unless_ended) in [(true, true), (true, false), (false, false)] {
            let mut store = empty();
            let status = if ended { "cancelled" } else { "running" };
            let before = Deployment {
                status: status.into(),
                ..deployment()
            };
            write(&mut store, plan(vec![], vec![], Some(before)));
            let late = DeploymentUpdate {
                evaluation: "its".into(),
                revert_to: Some(0),
                unless_ended,
                ..change(3, "failed")
            };
            let writes = DeploymentWrites {
                updates: vec![late],
                evals: ["its", "other"]
                    .map(|id| Arc::new(eval(id, "pending", 0)))
                    .into(),
                derived: true,
                ..Default::default()
            };
            let applied = write(&mut store, Write::Deployments(writes));
            assert_eq!(applied.updated, Some(false));
            assert_eq!(modified(&store), 4);
            let state = store.snapshot();
            assert_eq!(state.deployment("d1").unwrap().status, status);
            assert!(state.eval("its").is_none());
            assert!(state.eval("other").is_some());
        }
    }

    // req: STS-4, spec 05 §3 (a new version of the job cancels the deployment of the
    // one before: a failure by hand that was decided earlier does not roll the new
    // version back)
    #[test]
    fn a_failure_does_not_roll_back_a_newer_version() {
        let mut store = empty();
        let versions = [0, 1, 2].map(|version| Job {
            version,
            priority: 40 + i64::try_from(version).unwrap(),
            stable: version == 0,
            ..job()
        });
        let mut txn = store.next_txn();
        for job in versions {
            txn.upsert_job_version(job.clone());
            txn.upsert_job(job);
        }
        txn.upsert_deployment(Deployment {
            job_version: 1,
            ..deployment()
        });
        txn.commit();
        let cancels = PlanResult {
            committed: PlanRequest {
                cancel_deployment: Some("d1".into()),
                ..Default::default()
            },
            ..Default::default()
        };
        write(&mut store, Write::Plan(ticket(), cancels));
        let fails = DeploymentUpdate {
            revert_to: Some(0),
            unless_ended: true,
            ..change(0, "failed")
        };
        let writes = DeploymentWrites {
            updates: vec![fails],
            derived: true,
            ..Default::default()
        };
        write(&mut store, Write::Deployments(writes));
        let state = store.snapshot();
        assert_eq!(state.deployment("d1").unwrap().status, "cancelled");
        let job = state.job("default", "web").unwrap();
        assert_eq!((job.version, job.priority), (2, 42));
    }

    // req: STS-4 (one write counts in each deployment that it touches)
    #[test]
    fn two_deployments_in_one_write_count_apart() {
        let mut store = empty();
        let mut txn = store.next_txn();
        txn.upsert_deployment(Deployment {
            id: "d2".into(),
            ..deployment()
        });
        txn.commit();
        let other = |id: &str| Allocation {
            deployment_id: "d2".into(),
            ..new(id, false)
        };
        let all = vec![new("a", false), other("x"), new("b", false), other("y")];
        write(&mut store, plan(all, vec![], Some(deployment())));
        let health = [("x", Some(false)), ("a", Some(true)), ("b", Some(true))];
        write(&mut store, reports(&health));
        assert_eq!((counts(&store), modified(&store)), ((2, 2, 0), 6));
        let state = store.snapshot();
        let d2 = state.deployment("d2").unwrap();
        let g = d2.task_groups.as_ref().unwrap()["g"].clone().unwrap();
        assert_eq!(
            (g.placed_allocs, g.healthy_allocs, g.unhealthy_allocs),
            (2, 0, 1)
        );
        assert_eq!(d2.modify_index, 6);
    }

    // req: STS-4 (as recorded for a drain; provisional for the others: the other
    // entries that write allocations place none and change no health, so they leave
    // the counts and the deployment's index)
    #[test]
    fn a_drain_and_a_purge_leave_the_counts() {
        use ronin_server::DrainWrites;
        let drain = Write::Drain(DrainWrites {
            migrate: vec!["a".into()],
            ..Default::default()
        });
        let node = Write::NodePurge {
            node_id: "n1".into(),
            seed: None,
        };
        let job = |purge| Write::Deregister {
            namespace: "default".into(),
            job_id: "web".into(),
            purge,
            eval_id: "e".into(),
        };
        let stop = Write::StopAlloc {
            alloc_id: "a".into(),
            eval_id: "e".into(),
        };
        let writes = [drain, node, job(false), job(true), stop];
        for other in writes {
            let mut store = empty();
            let both = vec![new("a", false), new("b", false)];
            write(&mut store, plan(both, vec![], Some(deployment())));
            write(&mut store, reports(&[("a", Some(true))]));
            let what = format!("{other:?}");
            write(&mut store, other);
            assert_eq!((counts(&store), modified(&store)), ((2, 1, 0), 5), "{what}");
        }
    }

    // req: STS-4, RFT-002 (the servers of a group have the same counts, whether one
    // applied all writes or started from a snapshot between them)
    #[test]
    fn a_server_from_a_snapshot_counts_alike() {
        let writes = || {
            [
                plan(
                    vec![new("a", true), new("b", false)],
                    vec![],
                    Some(deployment()),
                ),
                reports(&[("a", Some(true))]),
                plan(vec![new("c", true)], vec![], None),
                reports(&[("a", Some(false)), ("c", Some(true))]),
            ]
        };
        let mut all = empty();
        for w in writes() {
            write(&mut all, w);
        }
        assert_eq!(counts(&all), (3, 1, 1));
        let named = group(&all, "g").placed_canaries;
        assert_eq!(named, Some(vec!["a".to_owned(), "c".to_owned()]));
        for covered in 0..4 {
            let mut first = empty();
            for w in writes().into_iter().take(covered) {
                write(&mut first, w);
            }
            let mut saved = Vec::new();
            first.snapshot().write_snapshot(&mut saved).unwrap();
            let mut store = StateStore::new();
            store.restore(first.snapshot().index(), &saved).unwrap();
            for w in writes().into_iter().skip(covered) {
                write(&mut store, w);
            }
            let (a, b) = (store.snapshot(), all.snapshot());
            assert_eq!(a.deployment("d1"), b.deployment("d1"), "{covered}");
        }
    }
}
