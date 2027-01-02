//! The leader's evaluation pipeline: establish and revoke, routing committed
//! evaluations and nodes, the outbox (spec 05 §3, spec 03 §3).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names,
    clippy::assert_is_empty
)] // test-only

use std::sync::Arc;
use std::time::Duration;

use indexmap::IndexMap;
use kiyome_core::{Clock, Env};
use kiyome_testkit::{FakeClock, SeededRng, SeqIdGen};
use ronin_server::commit::{Applied, report};
use ronin_server::{BrokerConfig, Leader, LeaderConfig, Outbox};
use ronin_state::{Snapshot, StateStore, Table};
use ronin_structs::{Allocation, Evaluation, Node};

const ALL: &[&str] = &["service", "batch"];

fn env(clock: Arc<dyn Clock>) -> Env {
    Env::new(
        clock,
        Arc::new(SeededRng::new(1)),
        Arc::new(SeqIdGen::default()),
    )
}

fn leader() -> (Leader, FakeClock) {
    let clock = FakeClock::default();
    let l = Leader::new(LeaderConfig::default(), &env(Arc::new(clock.clone())));
    (l, clock)
}

fn eval(id: &str, job: &str, status: &str) -> Evaluation {
    Evaluation {
        id: id.into(),
        r#type: "service".into(),
        namespace: "default".into(),
        job_id: job.into(),
        priority: 50,
        status: status.into(),
        ..Default::default()
    }
}

fn blocked(id: &str, job: &str, snapshot: u64, class: &str) -> Evaluation {
    Evaluation {
        snapshot_index: snapshot,
        class_eligibility: Some(IndexMap::from([(class.to_owned(), true)])),
        ..eval(id, job, "blocked")
    }
}

fn node(class: &str, status: &str, eligibility: &str) -> Node {
    Node {
        id: "n1".into(),
        computed_class: class.into(),
        status: status.into(),
        scheduling_eligibility: eligibility.into(),
        ..Default::default()
    }
}

fn state(evals: Vec<Evaluation>) -> Snapshot {
    let mut store = StateStore::new();
    let mut txn = store.txn(10).unwrap();
    for e in evals {
        txn.upsert_eval(e);
    }
    txn.commit()
}

fn drain(l: &mut Leader) -> Vec<String> {
    let mut out = Vec::new();
    while let Some(d) = l.broker_mut().dequeue(ALL) {
        out.push(d.eval.id.clone());
        l.ack(&d.eval.id, &d.token).unwrap();
    }
    out
}

// req: spec 03 §3 (leadership-scoped subsystems)
#[test]
fn a_follower_ignores_commits() {
    let (mut l, _) = leader();
    assert!(!l.is_leader());
    l.eval_committed(eval("p", "web", "pending"), 11);
    l.eval_committed(blocked("b", "api", 1, "a"), 11);
    assert_eq!(l.node_committed(&node("a", "ready", "eligible"), 5), 0);
    assert_eq!(l.broker().stats().total_ready, 0);
    assert_eq!(l.blocked().stats().total_blocked, 0);
}

// req: spec 03 §3 (leadership-scoped subsystems: establish)
#[test]
fn establishing_restores_pending_and_blocked_evaluations() {
    let (mut l, _) = leader();
    let s = state(vec![
        Evaluation {
            create_index: 7,
            ..eval("late", "j1", "pending")
        },
        Evaluation {
            create_index: 3,
            ..eval("early-b", "j2", "pending")
        },
        Evaluation {
            create_index: 3,
            ..eval("early-a", "j3", "pending")
        },
        blocked("waiting", "j4", 9, "a"),
        eval("done", "j5", "complete"),
        eval("gone", "j6", "canceled"),
    ]);
    l.establish(&s);
    assert!(l.is_leader());
    assert_eq!(l.blocked().get("default", "j4").unwrap().id, "waiting");
    // Same priority: oldest first.
    assert_eq!(drain(&mut l), ["early-a", "early-b", "late"]);

    // Establishing again starts over from the state.
    l.establish(&s);
    assert_eq!(l.broker().stats().total_ready, 3);
    assert_eq!(l.blocked().stats().total_blocked, 1);
}

// req: spec 05 §3, SCH-001 (no unblock is lost with its leader: what was blocked
// before the last write to a node or an allocation runs again, once)
#[test]
fn establishing_releases_what_missed_a_change() {
    for (alloc, node_at) in [(Some(6), None), (None, Some(6)), (None, None)] {
        let mut store = StateStore::new();
        let mut txn = store.txn(5).unwrap();
        txn.upsert_eval(blocked("b", "web", 5, "a"));
        txn.commit();
        let changed = alloc.max(node_at);
        if let Some(6) = changed {
            let mut txn = store.txn(6).unwrap();
            if alloc.is_some() {
                txn.upsert_alloc(Allocation {
                    client_status: "complete".into(),
                    ..Allocation::default()
                });
            } else {
                txn.upsert_node(node("a", "ready", "eligible"));
            }
            txn.commit();
        }
        let (mut l, _) = leader();
        l.establish(&store.snapshot());
        let missed = changed == Some(6);
        assert_eq!(l.blocked().stats().total_blocked, usize::from(!missed));
        let released = drain(&mut l);
        assert_eq!(released.len(), usize::from(missed), "{changed:?}");
        if missed {
            // It found no room: it waits, here and at the next leader.
            let mut txn = store.txn(7).unwrap();
            txn.upsert_eval(blocked("b", "web", 6, "a"));
            let state = txn.commit();
            l.eval_committed(blocked("b", "web", 6, "a"), 7);
            assert_eq!(tracked(&l).as_deref(), Some("b"));
            l.establish(&state);
            assert_eq!(tracked(&l).as_deref(), Some("b"));
        }
    }
}

// req: spec 05 §3, SNAP-001 (a save may say of a table that it was written after the
// state that it makes: no evaluation would be from after that, and each would run
// again as often as it blocks)
#[test]
fn a_table_index_above_the_state_releases_nothing() {
    for table in [Table::Nodes, Table::Allocs] {
        let mut store = StateStore::new();
        let mut txn = store.txn(5).unwrap();
        txn.upsert_eval(blocked("b", "web", 5, "a"));
        txn.set_table_index(table, 100);
        txn.commit();
        let (mut l, _) = leader();
        l.establish(&store.snapshot());
        assert_eq!(tracked(&l).as_deref(), Some("b"));
        assert_eq!(l.broker().stats().total_ready, 0);
    }
}

// req: spec 05 §3 (a new leader has old blocked evaluations to run again: a job
// registered right before does not wait behind them)
#[test]
fn pending_evaluations_run_before_released_ones() {
    let (mut l, _) = leader();
    let mut store = StateStore::new();
    let mut txn = store.txn(10).unwrap();
    for (id, job, status, create_index) in [
        ("old", "j1", "blocked", 2),
        ("older", "j2", "blocked", 1),
        ("new", "j3", "pending", 9),
        ("newer", "j4", "pending", 10),
    ] {
        txn.upsert_eval(Evaluation {
            create_index,
            ..eval(id, job, status)
        });
    }
    txn.upsert_node(node("a", "ready", "eligible"));
    l.establish(&txn.commit());
    assert_eq!(drain(&mut l), ["new", "newer", "older", "old"]);
}

// req: spec 03 §3 (leadership-scoped subsystems: revoke)
#[test]
fn revoking_drops_everything() {
    let (mut l, _) = leader();
    l.establish(&state(vec![
        eval("p", "web", "pending"),
        blocked("b1", "api", 1, "a"),
    ]));
    l.eval_committed(blocked("b2", "api", 2, "a"), 11);
    l.revoke();
    assert!(!l.is_leader());
    assert_eq!(l.broker().stats().total_ready, 0);
    assert_eq!(l.blocked().stats().total_blocked, 0);
    assert_eq!(l.take_outbox(), Outbox::default());
}

// req: spec 05 §3 (blocked evals)
#[test]
fn committed_evaluations_are_routed_by_status() {
    let (mut l, _) = leader();
    l.establish(&state(vec![]));
    l.eval_committed(eval("p", "web", "pending"), 11);
    l.eval_committed(blocked("b", "api", 1, "a"), 11);
    assert_eq!(l.broker().stats().total_ready, 1);
    assert_eq!(l.blocked().get("default", "api").unwrap().id, "b");

    // Another evaluation of the job ending does not untrack it.
    l.eval_committed(eval("other", "api", "complete"), 11);
    assert!(l.blocked().get("default", "api").is_some());
    // The blocked one ending does.
    l.eval_committed(eval("b", "api", "canceled"), 11);
    assert!(l.blocked().get("default", "api").is_none());

    // A blocked evaluation that missed a change goes straight to the broker.
    l.unblock("a", 5);
    l.eval_committed(blocked("late", "db", 4, "a"), 11);
    assert!(l.blocked().get("default", "db").is_none());
    assert_eq!(drain(&mut l), ["p", "late"]);
}

// req: spec 05 §3 (unblock on node update)
#[test]
fn a_ready_eligible_node_releases_its_class() {
    let (mut l, _) = leader();
    l.establish(&state(vec![
        blocked("b1", "j1", 1, "a"),
        // Saw class a and found it ineligible.
        Evaluation {
            class_eligibility: Some(IndexMap::from([
                ("a".to_owned(), false),
                ("b".to_owned(), true),
            ])),
            ..blocked("b2", "j2", 1, "b")
        },
    ]));
    assert_eq!(l.node_committed(&node("a", "down", "eligible"), 5), 0);
    assert_eq!(l.node_committed(&node("a", "ready", "ineligible"), 6), 0);
    assert_eq!(l.node_committed(&node("a", "ready", "eligible"), 7), 1);
    assert_eq!(drain(&mut l), ["b1"]);
    assert_eq!(l.blocked().get("default", "j2").unwrap().id, "b2");

    l.job_removed("default", "j2", u64::MAX);
    assert_eq!(l.blocked().stats().total_blocked, 0);
}

// req: spec 05 §3 (dedupe per job, delivery limit)
#[test]
fn the_outbox_collects_cancels_and_failures() {
    let (mut l, clock) = leader();
    l.establish(&state(vec![blocked("old", "j1", 1, "a")]));
    l.eval_committed(blocked("new", "j1", 2, "a"), 11);
    l.eval_committed(eval("p", "web", "pending"), 11);
    for _ in 0..BrokerConfig::default().delivery_limit {
        let d = l.broker_mut().dequeue(ALL).unwrap();
        l.nack(&d.eval.id, &d.token).unwrap();
        clock.advance(Duration::from_secs(60));
    }
    let out = l.take_outbox();
    assert!(!out.is_empty());
    assert_eq!(
        out.cancel.iter().map(|e| e.id.as_str()).collect::<Vec<_>>(),
        ["old"]
    );
    assert_eq!(
        out.failed.iter().map(|e| e.id.as_str()).collect::<Vec<_>>(),
        ["p"]
    );
    assert!(l.take_outbox().is_empty());
}

// req: spec 05 §3 (no lost unblock); review: release while unacked
#[test]
fn a_release_while_a_worker_holds_the_evaluation_runs_after_the_ack() {
    let (mut l, clock) = leader();
    l.establish(&state(vec![blocked("x", "web", 1, "a")]));
    assert_eq!(l.unblock("a", 11), 1);
    let d = l.broker_mut().dequeue(ALL).unwrap();
    // The worker re-blocks it before acking; then capacity appears.
    l.eval_committed(blocked("x", "web", 12, "a"), 12);
    assert_eq!(l.unblock("a", 13), 1);
    assert!(l.broker_mut().dequeue(ALL).is_none());
    l.ack("x", &d.token).unwrap();
    // Not lost: it runs again.
    assert_eq!(drain(&mut l), ["x"]);

    // A nack redelivers with the latest state: no extra run.
    l.eval_committed(blocked("x", "web", 14, "a"), 14);
    l.unblock("a", 15);
    let d = l.broker_mut().dequeue(ALL).unwrap();
    l.eval_committed(blocked("x", "web", 15, "a"), 16);
    l.unblock("a", 17);
    l.nack("x", &d.token).unwrap();
    assert!(l.nack("x", &d.token).is_err());
    assert!(l.ack("x", &d.token).is_err());
    assert_eq!(l.broker().stats().total_waiting, 1);
    clock.advance(Duration::from_secs(1));
    // Redelivered once, and only once.
    assert_eq!(drain(&mut l), ["x"]);

    // Ending it drops a deferred release too.
    let (mut l, _) = leader();
    l.establish(&state(vec![blocked("y", "web", 1, "a")]));
    l.unblock("a", 11);
    let d = l.broker_mut().dequeue(ALL).unwrap();
    l.eval_committed(blocked("y", "web", 12, "a"), 12);
    l.unblock("a", 13);
    l.eval_committed(eval("y", "web", "complete"), 14);
    l.ack("y", &d.token).unwrap();
    assert_eq!(drain(&mut l), Vec::<String>::new());
}

// req: spec 05 §3 (delivery limit); review: release while unacked
#[test]
fn a_failed_evaluation_drops_its_deferred_release() {
    let clock = FakeClock::default();
    let mut l = Leader::new(
        LeaderConfig {
            broker: BrokerConfig {
                delivery_limit: 1,
                ..BrokerConfig::default()
            },
            ..LeaderConfig::default()
        },
        &env(Arc::new(clock.clone())),
    );
    l.establish(&state(vec![blocked("x", "web", 1, "a")]));
    l.unblock("a", 11);
    let d = l.broker_mut().dequeue(ALL).unwrap();
    l.eval_committed(blocked("x", "web", 12, "a"), 12);
    l.unblock("a", 13);
    // Never acked: the nack timeout fails it.
    clock.advance(Duration::from_secs(60));
    l.broker_mut().tick();
    assert!(l.ack("x", &d.token).is_err());
    let out = l.take_outbox();
    assert_eq!(out.failed.len(), 1);
    assert!(l.broker_mut().dequeue(ALL).is_none());
    // Run again later under the same id: the dropped release does not
    // come back after the ack.
    l.eval_committed(eval("x", "web", "pending"), 14);
    assert_eq!(drain(&mut l), ["x"]);
}

// req: spec 03 §3 (establish); review: late report
#[test]
fn reports_already_in_the_established_state_are_ignored() {
    let (mut l, _) = leader();
    l.establish(&state(vec![eval("p", "web", "pending")]));
    let d = l.broker_mut().dequeue(ALL).unwrap();
    l.ack("p", &d.token).unwrap();
    // The hook reports the commit the state already had: not run again.
    l.eval_committed(eval("p", "web", "pending"), 10);
    assert!(l.broker_mut().dequeue(ALL).is_none());
    l.eval_committed(eval("q", "web", "pending"), 11);
    assert_eq!(drain(&mut l), ["q"]);
}

// --- plans (scheduler plan Task 35) ---

mod plans {
    use super::*;
    use ronin_server::applier::Ticket;
    use ronin_server::eval_writes::EvalWrites;
    use ronin_server::leader::Refused;
    use ronin_server::plan_request::PlanRequest;
    use ronin_structs::{Allocation, NodeCpuResources, NodeResources};

    fn ready_node(id: &str) -> Node {
        Node {
            id: id.into(),
            status: "ready".into(),
            scheduling_eligibility: "eligible".into(),
            node_resources: Some(Box::new(NodeResources {
                cpu: NodeCpuResources {
                    cpu_shares: 1000,
                    ..Default::default()
                },
                ..Default::default()
            })),
            ..Default::default()
        }
    }

    fn with_nodes() -> Snapshot {
        let mut store = StateStore::new();
        let mut txn = store.txn(10).unwrap();
        txn.upsert_node(ready_node("n1"));
        txn.commit()
    }

    /// Commits and delivers a pending evaluation `id` (of job `id`);
    /// returns its delivery token.
    fn delivered(l: &mut Leader, id: &str) -> String {
        l.eval_committed(eval(id, id, "pending"), 100);
        let d = l.broker_mut().dequeue(ALL).unwrap();
        assert_eq!(d.eval.id, id);
        d.token
    }

    fn plan(l: &mut Leader, eval: &str, priority: i64, node: &str) -> PlanRequest {
        PlanRequest {
            eval_token: delivered(l, eval),
            eval_id: eval.into(),
            priority,
            upsert: IndexMap::from([(
                node.to_string(),
                vec![Allocation {
                    id: format!("{eval}-a"),
                    node_id: node.into(),
                    ..Default::default()
                }],
            )]),
            ..PlanRequest::default()
        }
    }

    fn sent(out: &Outbox) -> Vec<(Ticket, &str)> {
        out.plans
            .iter()
            .map(|(t, r)| (*t, r.committed.eval_id.as_str()))
            .collect()
    }

    // req: spec 05 §3 (plan queue: priority order, one plan at a time)
    #[test]
    fn plans_apply_one_at_a_time_in_queue_order() {
        let (mut l, _) = leader();
        let s = with_nodes();
        l.establish(&s);
        let low = {
            let p = plan(&mut l, "low", 10, "n1");
            l.submit_plan(p)
        }
        .unwrap();
        let high = {
            let p = plan(&mut l, "high", 90, "n1");
            l.submit_plan(p)
        }
        .unwrap();
        l.apply_plans(&s);
        assert_eq!(sent(&l.take_outbox()), [(high, "high")]);
        // The next waits for the first one's commit.
        l.apply_plans(&s);
        assert!(l.take_outbox().plans.is_empty());
        assert!(l.is_open(low) && l.is_open(high));
        l.committed(high, 11);
        // Committed, not taken yet: still open.
        assert!(l.is_open(high));
        let (r, index) = l.plan_outcome(high).unwrap();
        assert_eq!((r.committed.eval_id.as_str(), index), ("high", 11));
        assert!(!l.is_open(high));
        assert_eq!(l.plan_outcome(high), None);
        l.apply_plans(&s);
        assert_eq!(sent(&l.take_outbox()), [(low, "low")]);
        l.committed(low, 12);
        assert!(!l.plans_ready());
        // Nothing queued: nothing to apply.
        l.apply_plans(&s);
        assert!(l.take_outbox().is_empty());
    }

    // req: STS-4, RFT-002 (a worker learns what the servers refused of its plan as they
    // applied it, and plans again on the state of that write)
    #[test]
    fn a_plan_refused_as_it_is_applied_is_planned_again() {
        for all_at_once in [false, true] {
            let (mut l, _) = leader();
            let s = with_nodes();
            l.establish(&s);
            let p = PlanRequest {
                all_at_once,
                ..plan(&mut l, "e", 50, "n1")
            };
            let ticket = l.submit_plan(p).unwrap();
            l.apply_plans(&s);
            let why = vec![("n1".to_owned(), "node is not ready".to_owned())];
            // Another ticket is no plan that is out.
            l.refused(Ticket(999), &why, 11);
            let applied = Applied {
                tickets: vec![ticket],
                refused: why.clone(),
                ..Applied::default()
            };
            report(&mut l, &applied, 11);
            let (r, _) = l.plan_outcome(ticket).unwrap();
            assert_eq!((r.refresh_index, r.rejected), (Some(11), why.clone()));
            assert_eq!(r.committed.is_empty(), all_at_once);
            l.refused(ticket, &why, 12);
        }
    }

    // req: spec 05 §3 (a rejected plan returns without a write)
    #[test]
    fn a_committed_plan_releases_the_next() {
        let (mut l, _) = leader();
        let s = with_nodes();
        l.establish(&s);
        // Nothing of the first plan is left to write: it resolves at once
        // and the second one goes out in the same pass.
        let gone = {
            let p = plan(&mut l, "gone", 90, "missing");
            l.submit_plan(p)
        }
        .unwrap();
        let next = {
            let p = plan(&mut l, "next", 10, "n1");
            l.submit_plan(p)
        }
        .unwrap();
        l.apply_plans(&s);
        let (r, index) = l.plan_outcome(gone).unwrap();
        assert_eq!(index, 10);
        assert_eq!(r.refresh_index, Some(10));
        assert_eq!(sent(&l.take_outbox()), [(next, "next")]);
        // Committing an unknown ticket changes nothing.
        l.committed(Ticket(999), 12);
        assert!(l.is_open(next));
        assert_eq!(l.plan_outcome(next), None);
        // Evaluation writes go out at once and resolve on their commit.
        let token = delivered(&mut l, "e1");
        let w = l
            .submit_evals(
                &token,
                EvalWrites {
                    update: Some(eval("e1", "e1", "complete")),
                    create: vec![],
                },
            )
            .unwrap();
        let out = l.take_outbox();
        assert_eq!(out.evals.len(), 1);
        assert_eq!(out.evals[0].0, w);
        assert!(!out.is_empty());
        assert_eq!(l.eval_outcome(w), None);
        l.committed(w, 12);
        assert!(l.is_open(w));
        assert_eq!(l.eval_outcome(w), Some(12));
        assert!(!l.is_open(w));
        assert!(l.is_open(next));
    }

    // req: spec 05 §3 (plans of a lost term are dropped)
    #[test]
    fn revoke_drops_queued_plans() {
        let (mut l, _) = leader();
        let s = with_nodes();
        assert_eq!(
            l.submit_plan(PlanRequest::default()),
            Err(Refused::NotLeader)
        );
        assert_eq!(
            l.submit_evals(
                "t",
                EvalWrites {
                    update: Some(eval("e1", "web", "complete")),
                    create: vec![],
                }
            ),
            Err(Refused::NotLeader)
        );
        l.establish(&s);
        let a = {
            let p = plan(&mut l, "a", 50, "n1");
            l.submit_plan(p)
        }
        .unwrap();
        let b = {
            let p = plan(&mut l, "b", 50, "n1");
            l.submit_plan(p)
        }
        .unwrap();
        l.apply_plans(&s);
        l.revoke();
        assert!(!l.is_open(a) && !l.is_open(b));
        assert!(l.take_outbox().is_empty());
        l.committed(a, 11);
        assert_eq!(l.plan_outcome(a), None);
        // A new term hands out new tickets.
        l.establish(&s);
        let c = {
            let p = plan(&mut l, "c", 50, "n1");
            l.submit_plan(p)
        }
        .unwrap();
        assert!(c > b);
    }
}

mod deliveries {
    use super::*;
    use ronin_server::eval_writes::EvalWrites;
    use ronin_server::leader::Refused;
    use ronin_server::plan_request::PlanRequest;

    fn deliver(l: &mut Leader, id: &str) -> String {
        l.eval_committed(eval(id, id, "pending"), 100);
        l.broker_mut().dequeue(ALL).unwrap().token
    }

    fn plan(id: &str, token: &str) -> PlanRequest {
        PlanRequest {
            eval_id: id.into(),
            eval_token: token.into(),
            cancel_deployment: Some("d".into()),
            ..PlanRequest::default()
        }
    }

    // req: spec 05 §3 (only the evaluation's current delivery may plan)
    #[test]
    fn plans_of_a_superseded_delivery_are_refused() {
        let (mut l, _) = leader();
        let s = state(vec![]);
        l.establish(&s);
        let token = deliver(&mut l, "e1");
        assert_eq!(l.submit_plan(plan("e1", "stale")), Err(Refused::Stale));
        assert_eq!(l.submit_plan(plan("other", &token)), Err(Refused::Stale));
        let w = EvalWrites {
            update: Some(eval("e1", "e1", "complete")),
            create: vec![],
        };
        assert_eq!(l.submit_evals("stale", w.clone()), Err(Refused::Stale));
        // Queued while held, then the delivery is given up: dropped
        // before it is applied.
        let t = l.submit_plan(plan("e1", &token)).unwrap();
        l.nack("e1", &token).unwrap();
        l.apply_plans(&s);
        assert!(!l.is_open(t));
        assert!(l.take_outbox().plans.is_empty());
    }

    // req: spec 05 §3 (a write the writer could not commit is given up)
    #[test]
    fn a_failed_commit_frees_the_queue() {
        let (mut l, _) = leader();
        let s = state(vec![]);
        l.establish(&s);
        let t1 = deliver(&mut l, "e1");
        let t2 = deliver(&mut l, "e2");
        let a = l.submit_plan(plan("e1", &t1)).unwrap();
        let b = l.submit_plan(plan("e2", &t2)).unwrap();
        l.apply_plans(&s);
        assert_eq!(l.take_outbox().plans.len(), 1);
        l.failed(a);
        assert!(!l.is_open(a));
        assert_eq!(l.plan_outcome(a), None);
        l.apply_plans(&s);
        assert_eq!(l.take_outbox().plans[0].0, b);
        // Evaluation writes too.
        let w = l
            .submit_evals(
                &t2,
                EvalWrites {
                    update: Some(eval("e2", "e2", "complete")),
                    create: vec![],
                },
            )
            .unwrap();
        l.failed(w);
        assert!(!l.is_open(w));
        // An unknown ticket changes nothing.
        l.failed(Ticket(999));
        assert!(l.is_open(b));
    }

    use ronin_server::applier::Ticket;
}

// req: API-009 (the leader follows a committed `PauseEvalBroker`: paused,
// then resumed; jobs HTTP API plan Q96)
#[test]
fn the_leader_follows_pause_eval_broker() {
    let (mut l, _clock) = leader();
    let mut store = ronin_state::StateStore::new();
    ronin_server::node_pools::bootstrap(&mut store);
    l.establish(&store.reader().snapshot());
    assert!(!l.broker().paused());
    for (index, pause) in [(2, true), (3, false)] {
        let mut txn = store.txn(index).unwrap();
        txn.set_scheduler_config(ronin_structs::SchedulerConfiguration {
            pause_eval_broker: pause,
            ..ronin_scheduler::select::nomad_defaults()
        });
        let s = txn.commit();
        l.state_committed(&s);
        assert_eq!(l.broker().paused(), pause, "at {index}");
    }
}

/// The blocked evaluation `id` of a run of `parent`.
fn follows(id: &str, parent: &str, snapshot: u64) -> Evaluation {
    Evaluation {
        previous_eval: parent.into(),
        ..blocked(id, "web", snapshot, "a")
    }
}

/// A leader holding a delivery of `p`, an evaluation of `web`.
fn running_p() -> Leader {
    let (mut l, _) = leader();
    l.establish(&state(vec![]));
    l.eval_committed(eval("p", "web", "pending"), 11);
    l.broker_mut().dequeue(ALL).unwrap();
    l
}

fn tracked(l: &Leader) -> Option<String> {
    l.blocked().get("default", "web").map(|b| b.id.clone())
}

fn cancels(l: &mut Leader) -> Vec<String> {
    l.take_outbox()
        .cancel
        .iter()
        .map(|e| e.id.clone())
        .collect()
}

// req: spec 05 §3 (a run's blocked evaluation waits for the run's end, so
// the one it replaces is cancelled after the completion; Q117)
#[test]
fn a_blocked_evaluation_waits_for_its_run() {
    let mut l = running_p();
    l.eval_committed(follows("old", "q", 1), 11);
    assert_eq!(tracked(&l).as_deref(), Some("old"));
    l.eval_committed(follows("b", "p", 5), 12);
    assert_eq!(tracked(&l).as_deref(), Some("old"), "held while p runs");
    assert!(cancels(&mut l).is_empty());
    l.eval_committed(
        Evaluation {
            blocked_eval: "b".into(),
            ..eval("p", "web", "complete")
        },
        13,
    );
    assert_eq!(tracked(&l).as_deref(), Some("b"));
    assert_eq!(cancels(&mut l), ["old"]);
}

// req: spec 05 §3 (a run given up after its blocked write: the blocked
// evaluation its evaluation names is tracked, the others cancelled; Q117)
#[test]
fn the_named_blocked_evaluation_is_kept() {
    let mut l = running_p();
    l.eval_committed(follows("b1", "p", 5), 12);
    // Rewritten by a rerun of the same run: held once.
    l.eval_committed(follows("b1", "p", 6), 13);
    l.eval_committed(follows("b2", "p", 7), 14);
    l.eval_committed(
        Evaluation {
            blocked_eval: "b2".into(),
            ..eval("p", "web", "complete")
        },
        15,
    );
    assert_eq!(tracked(&l).as_deref(), Some("b2"));
    assert_eq!(cancels(&mut l), ["b1"]);
    assert_eq!(l.blocked().stats().total_blocked, 1);
}

// req: spec 05 §3 (an evaluation that ends naming none: what its runs
// blocked is tracked, the newest kept; Q117)
#[test]
fn a_run_that_names_none_tracks_what_it_blocked() {
    let mut l = running_p();
    l.eval_committed(follows("b1", "p", 5), 12);
    l.eval_committed(follows("b2", "p", 7), 13);
    l.eval_committed(eval("p", "web", "failed"), 14);
    assert_eq!(tracked(&l).as_deref(), Some("b2"));
    assert_eq!(cancels(&mut l), ["b1"]);
}

// req: spec 05 §3 (a complete evaluation that names none placed
// everything: what its runs blocked is cancelled, not tracked; Q117)
#[test]
fn a_complete_run_that_names_none_cancels_what_it_blocked() {
    let mut l = running_p();
    l.eval_committed(follows("b1", "p", 5), 12);
    l.eval_committed(follows("b2", "p", 7), 13);
    l.eval_committed(eval("p", "web", "complete"), 14);
    assert_eq!(tracked(&l), None);
    assert_eq!(cancels(&mut l), ["b1", "b2"]);
    assert_eq!(l.blocked().stats().total_blocked, 0);
}

// req: spec 05 §3 (a held blocked evaluation the completion's write
// cancels is not cancelled twice; Q117, recorded `from-stop`, index 30)
#[test]
fn a_held_blocked_evaluation_cancelled_with_the_completion_is_dropped() {
    let mut l = running_p();
    l.eval_committed(follows("b", "p", 5), 12);
    l.eval_committed(
        Evaluation {
            previous_eval: "p".into(),
            ..eval("b", "web", "canceled")
        },
        13,
    );
    l.eval_committed(eval("p", "web", "complete"), 13);
    assert_eq!(tracked(&l), None);
    assert!(cancels(&mut l).is_empty());
}

// req: spec 05 §3 (capacity released while a blocked evaluation is held:
// when its run names it, it is released at once, not tracked; no unblock
// is lost)
#[test]
fn capacity_released_while_held_releases_the_named_one() {
    let mut l = running_p();
    l.eval_committed(follows("b", "p", 5), 12);
    assert_eq!(l.unblock("a", 13), 0, "held, so nothing to release yet");
    l.eval_committed(
        Evaluation {
            blocked_eval: "b".into(),
            ..eval("p", "web", "complete")
        },
        14,
    );
    assert_eq!(tracked(&l), None);
    assert!(cancels(&mut l).is_empty());
    // In the broker, behind p's unacked delivery of the same job.
    let stats = l.broker().stats();
    assert_eq!(stats.total_ready + stats.total_pending, 1, "{stats:?}");
}

// req: spec 05 §3 (a held blocked evaluation that ends first is dropped;
// Q117)
#[test]
fn a_held_blocked_evaluation_that_ends_is_dropped() {
    let mut l = running_p();
    l.eval_committed(follows("b", "p", 5), 12);
    l.eval_committed(
        Evaluation {
            previous_eval: "p".into(),
            ..eval("b", "web", "canceled")
        },
        13,
    );
    l.eval_committed(
        Evaluation {
            blocked_eval: "b".into(),
            ..eval("p", "web", "complete")
        },
        14,
    );
    assert_eq!(tracked(&l), None);
    assert!(cancels(&mut l).is_empty());
}

// req: spec 05 §3 (a blocked evaluation whose run is over, or that follows
// nothing, is tracked at once)
#[test]
fn a_blocked_evaluation_of_no_running_evaluation_is_tracked() {
    let mut l = running_p();
    l.eval_committed(follows("b", "", 5), 12);
    assert_eq!(tracked(&l).as_deref(), Some("b"));
    l.eval_committed(follows("c", "gone", 6), 13);
    assert_eq!(tracked(&l).as_deref(), Some("c"));
}

// req: spec 03 §3 (revoke drops what is held)
#[test]
fn revoking_drops_held_blocked_evaluations() {
    let mut l = running_p();
    l.eval_committed(follows("b", "p", 5), 12);
    l.revoke();
    l.establish(&state(vec![]));
    l.eval_committed(
        Evaluation {
            blocked_eval: "b".into(),
            ..eval("p", "web", "complete")
        },
        13,
    );
    assert_eq!(tracked(&l), None);
}

// req: spec 05 §3 (a deleted evaluation leaves the broker and the tracker:
// a blocked one deleted while the broker is paused is released neither by
// the resume nor by capacity, and a deleted ready one is not delivered;
// jobs HTTP API plan Q128)
#[test]
fn a_deleted_blocked_eval_is_not_released() {
    let (mut l, _) = leader();
    l.establish(&state(vec![
        blocked("b", "j1", 1, "a"),
        eval("r", "j2", "pending"),
        eval("kept", "j3", "pending"),
    ]));
    l.broker_mut().set_paused(true);
    l.eval_removed("b");
    l.eval_removed("r");
    l.broker_mut().set_paused(false);
    assert_eq!(l.unblock("a", 20), 0);
    assert!(l.blocked().get("default", "j1").is_none());
    assert_eq!(drain(&mut l), ["kept"]);
    assert!(l.take_outbox().is_empty());
    // Deleting what the leader does not hold changes nothing.
    l.eval_removed("unknown");
    assert_eq!(l.broker().stats(), ronin_server::BrokerStats::default());
}

// req: spec 05 §3 (a deleted evaluation leaves the broker in any state:
// queued behind its job, waiting, unacked or failed; its job's next
// evaluation runs; jobs HTTP API plan Q128)
#[test]
fn a_deleted_eval_leaves_the_broker_in_any_state() {
    let (mut l, clock) = leader();
    l.establish(&state(vec![]));
    // `q2` and `q5` wait behind `q1`, which holds its job's slot.
    l.eval_committed(eval("q1", "j1", "pending"), 11);
    l.eval_committed(eval("q2", "j1", "pending"), 12);
    l.eval_committed(eval("q5", "j1", "pending"), 12);
    l.eval_removed("q2");
    assert_eq!(drain(&mut l), ["q1", "q5"]);
    assert_eq!(l.broker().stats(), ronin_server::BrokerStats::default());
    l.eval_committed(eval("q3", "j1", "pending"), 13);
    // Deleting the slot's holder passes the slot on.
    l.eval_committed(eval("q4", "j1", "pending"), 14);
    l.eval_removed("q3");
    assert_eq!(drain(&mut l), ["q4"]);
    // A waiting one never becomes ready.
    l.eval_committed(
        Evaluation {
            wait: 5_000_000_000,
            ..eval("w", "j2", "pending")
        },
        15,
    );
    l.eval_removed("w");
    assert_eq!(l.broker().next_deadline(), None);
    clock.advance(Duration::from_secs(10));
    assert!(drain(&mut l).is_empty());
    // An unacked one is no longer outstanding.
    l.eval_committed(eval("u", "j3", "pending"), 16);
    let d = l.broker_mut().dequeue(ALL).unwrap();
    l.eval_removed("u");
    assert!(l.ack(&d.eval.id, &d.token).is_err());
    assert_eq!(l.broker().stats(), ronin_server::BrokerStats::default());
    assert_eq!(l.broker().next_deadline(), None);
    // A failed one is not written back.
    l.eval_committed(eval("f", "j4", "pending"), 17);
    for _ in 0..BrokerConfig::default().delivery_limit {
        let d = l.broker_mut().dequeue(ALL).unwrap();
        l.nack(&d.eval.id, &d.token).unwrap();
        clock.advance(Duration::from_secs(60));
    }
    l.eval_removed("f");
    assert!(l.take_outbox().is_empty());
}

// req: spec 05 §3 (a deleted blocked evaluation is not cancelled as a
// duplicate, a held one is not tracked, and the blocked evaluations held
// for a deleted run are tracked; jobs HTTP API plan Q117, Q128)
#[test]
fn a_deleted_eval_leaves_the_tracker() {
    let mut l = running_p();
    // `old` is replaced by `new`: a duplicate to cancel, unless deleted.
    l.eval_committed(blocked("old", "api", 1, "a"), 11);
    l.eval_committed(blocked("new", "api", 2, "a"), 12);
    l.eval_removed("old");
    assert!(cancels(&mut l).is_empty());
    assert_eq!(l.blocked().get("default", "api").unwrap().id, "new");
    // A held one is dropped.
    l.eval_committed(follows("h1", "p", 5), 13);
    l.eval_removed("h1");
    l.eval_committed(eval("p", "web", "failed"), 14);
    assert_eq!(tracked(&l), None);
    // The run `p2` is deleted while it holds `h2`: `h2` is tracked.
    l.eval_committed(eval("p2", "other", "pending"), 15);
    let run = l.broker_mut().dequeue(ALL).unwrap();
    l.eval_committed(follows("h2", "p2", 5), 16);
    assert_eq!(tracked(&l), None, "held while p2 runs");
    l.eval_removed("p2");
    assert_eq!(tracked(&l).as_deref(), Some("h2"));
    // The deleted run's writes are refused as stale: its delivery is gone.
    let writes = ronin_server::eval_writes::EvalWrites {
        update: Some(eval("p2", "other", "complete")),
        create: Vec::new(),
    };
    assert_eq!(
        l.submit_evals(&run.token, writes),
        Err(ronin_server::leader::Refused::Stale)
    );
    // A follow-up of it committed later is tracked at once, not held for
    // a run that never ends.
    l.eval_committed(follows("h3", "p2", 6), 17);
    assert_eq!(tracked(&l).as_deref(), Some("h3"));
}

/// The evaluation that waits after the plans of `of` were refused too often.
fn refused(id: &str, of: &str, snapshot: u64, at: i64) -> Evaluation {
    Evaluation {
        triggered_by: "max-plan-attempts".into(),
        previous_eval: of.into(),
        modify_time: at,
        ..blocked(id, "j1", snapshot, "c1")
    }
}

fn nanos(clock: &FakeClock) -> i64 {
    i64::try_from(clock.now().as_nanosecond()).unwrap()
}

// req: STS-4, SCH-001 (ronin's own: what was refused too often runs again after 30 s
// and no earlier, whatever changes, also if the leader is another one then)
#[test]
fn a_plan_refused_too_often_is_tried_again_later() {
    let (mut l, clock) = leader();
    l.establish(&state(vec![]));
    let m = refused("m1", "e1", 11, nanos(&clock));
    l.eval_committed(m.clone(), 12);
    assert_eq!(l.blocked().get("default", "j1").unwrap().id, "m1");
    assert_eq!(l.node_committed(&node("c1", "ready", "eligible"), 13), 0);
    clock.advance(Duration::from_secs(29));
    assert!(l.broker_mut().dequeue(ALL).is_none());

    l.establish(&state(vec![m]));
    assert!(l.broker_mut().dequeue(ALL).is_none());
    clock.advance(Duration::from_secs(1));
    let d = l.broker_mut().dequeue(ALL).unwrap();
    assert_eq!((&*d.eval.id, &*d.eval.status), ("m1", "blocked"));

    // Refused again: the next one waits as long.
    l.eval_committed(refused("m2", "m1", 14, nanos(&clock)), 15);
    let failed = Evaluation {
        blocked_eval: "m2".into(),
        ..eval("m1", "j1", "failed")
    };
    l.eval_committed(failed, 16);
    l.ack("m1", &d.token).unwrap();
    assert_eq!(l.blocked().get("default", "j1").unwrap().id, "m2");
    clock.advance(Duration::from_secs(29));
    assert!(l.broker_mut().dequeue(ALL).is_none());
    clock.advance(Duration::from_secs(1));
    assert_eq!(l.broker_mut().dequeue(ALL).unwrap().eval.id, "m2");
}

// req: STS-4, SCH-001 (one evaluation of a job waits: the newer one)
#[test]
fn a_job_has_one_evaluation_that_waits_after_refusals() {
    let (mut l, clock) = leader();
    l.establish(&state(vec![]));
    let at = nanos(&clock);
    l.eval_committed(refused("m2", "e2", 12, at), 12);
    l.eval_committed(refused("m1", "e1", 11, at), 13);
    l.eval_committed(blocked("b", "j1", 13, "c1"), 14);
    let cancel: Vec<String> = l
        .take_outbox()
        .cancel
        .iter()
        .map(|e| e.id.clone())
        .collect();
    assert_eq!(cancel, ["m1", "m2"]);
    assert_eq!(l.blocked().get("default", "j1").unwrap().id, "b");
    // The older one never was in the broker.
    assert_eq!(l.broker().stats().total_waiting, 1);
}
