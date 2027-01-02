//! Node drain set and cancel, its completion and eligibility (jobs HTTP API
//! plan H12, Q74–Q76; recorded scenario `node_drain.toml`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::sync::Arc;

use indexmap::IndexMap;
use ronin_server::DrainWrites;
use ronin_server::commit::{Write, apply};
use ronin_server::drainer::DrainCompletion;
use ronin_state::StateStore;
use ronin_structs::go::GoTime;
use ronin_structs::{DrainMetadata, DrainSpec, DrainStrategy, Evaluation, Node};

/// Unix nanoseconds of the writes.
const NOW: i64 = 1_767_225_600_500_000_000;

fn store() -> StateStore {
    let mut store = StateStore::new();
    let mut txn = store.next_txn();
    txn.upsert_node(Node {
        id: "n1".into(),
        status: "ready".into(),
        scheduling_eligibility: "eligible".into(),
        node_pool: "default".into(),
        ..Default::default()
    });
    txn.commit();
    store
}

fn write(store: &mut StateStore, w: Write) -> u64 {
    let mut txn = store.next_txn();
    let index = txn.index();
    apply(&mut txn, w, NOW).unwrap();
    txn.commit();
    index
}

fn drain(deadline: Option<i64>, mark_eligible: bool) -> Write {
    Write::NodeDrain {
        node_id: "n1".into(),
        strategy: deadline.map(|deadline| DrainSpec {
            deadline,
            ignore_system_jobs: false,
        }),
        mark_eligible,
        meta: Some(IndexMap::from([("why".to_owned(), "test".to_owned())])),
        seed: None,
    }
}

fn n1(store: &StateStore) -> Node {
    store
        .reader()
        .snapshot()
        .node("n1")
        .unwrap()
        .as_ref()
        .clone()
}

fn messages(n: &Node) -> Vec<(String, String)> {
    n.events
        .iter()
        .flatten()
        .map(|e| (e.message.clone(), e.subsystem.clone()))
        .collect()
}

fn at(nanos: i64) -> GoTime {
    GoTime::from_unix(
        nanos.div_euclid(1_000_000_000),
        u32::try_from(nanos.rem_euclid(1_000_000_000)).unwrap(),
    )
}

// req: API-002 (setting a drain, as recorded: ineligible, the strategy with
// its ForceDeadline, LastDrain draining in whole seconds, the event; plan
// Q74)
#[test]
fn setting_a_drain_as_recorded() {
    let mut store = store();
    let index = write(&mut store, drain(Some(5_000_000_000), false));
    let n = n1(&store);
    assert!(n.drain);
    assert_eq!(n.scheduling_eligibility, "ineligible");
    assert_eq!(n.modify_index, index);
    assert_eq!(
        *n.drain_strategy.as_deref().unwrap(),
        DrainStrategy {
            deadline: 5_000_000_000,
            force_deadline: at(NOW + 5_000_000_000),
            ignore_system_jobs: false,
            started_at: at(NOW),
        }
    );
    let second = at(NOW - NOW.rem_euclid(1_000_000_000));
    assert_eq!(
        *n.last_drain.as_deref().unwrap(),
        DrainMetadata {
            accessor_id: "token:acls-disabled".into(),
            meta: Some(IndexMap::from([("why".to_owned(), "test".to_owned())])),
            started_at: second,
            status: "draining".into(),
            updated_at: second,
        }
    );
    let event = n.events.as_ref().unwrap().last().unwrap();
    assert_eq!(
        (
            event.message.as_str(),
            event.subsystem.as_str(),
            event.create_index
        ),
        ("Node drain strategy set", "Drain", index)
    );
    for deadline in [-1, 0] {
        let mut store = store_fresh();
        write(&mut store, drain(Some(deadline), false));
        let s = n1(&store).drain_strategy.unwrap();
        assert_eq!(s.force_deadline, GoTime::default(), "{deadline}");
    }
}

fn store_fresh() -> StateStore {
    store()
}

// req: API-002 (MarkEligible applies only when a drain is disabled, per
// the public node API docs; with a drain set the node stays ineligible)
#[test]
fn mark_eligible_with_a_drain_is_ignored() {
    let mut store = store();
    write(&mut store, drain(Some(0), true));
    let n = n1(&store);
    assert_eq!(
        (n.drain, n.scheduling_eligibility.as_str()),
        (true, "ineligible")
    );
}

// req: API-002 (cancelling a drain: canceled, the strategy gone, the
// event; ineligible unless MarkEligible; plan Q74)
#[test]
fn cancelling_a_drain() {
    for (mark, eligibility) in [(false, "ineligible"), (true, "eligible")] {
        let mut store = store();
        write(&mut store, drain(Some(0), false));
        write(&mut store, drain(None, mark));
        let n = n1(&store);
        assert!(!n.drain);
        assert_eq!(n.drain_strategy, None);
        assert_eq!(n.scheduling_eligibility, eligibility);
        assert_eq!(n.last_drain.as_ref().unwrap().status, "canceled");
        assert_eq!(
            messages(&n).last().unwrap().0,
            "Node drain disabled",
            "{mark}"
        );
    }
}

// req: API-002 (cancelling a drain set without LastDrain (a node written
// whole) still cancels it)
#[test]
fn cancelling_a_drain_without_last_drain() {
    let mut store = store();
    let mut n = n1(&store);
    n.drain_strategy = Some(Box::default());
    n.drain = true;
    write(&mut store, Write::UpsertNode(Box::new(n)));
    write(&mut store, drain(None, false));
    let n = n1(&store);
    assert_eq!(
        (n.drain, n.drain_strategy, n.last_drain),
        (false, None, None)
    );
}

// req: API-002 (a request without a drain to cancel changes nothing but
// the index; MarkEligible alone makes the node eligible, LastDrain and the
// events untouched; plan Q74)
#[test]
fn an_empty_drain_request_writes_nothing_visible() {
    let mut store = store();
    let before = n1(&store);
    let index = write(&mut store, drain(None, false));
    let after = n1(&store);
    assert_eq!(after.modify_index, index);
    assert_eq!(
        Node {
            modify_index: before.modify_index,
            ..after.clone()
        },
        before
    );
    write(
        &mut store,
        Write::NodeDrain {
            node_id: "n1".into(),
            strategy: None,
            mark_eligible: true,
            meta: None,
            seed: None,
        },
    );
    let n = n1(&store);
    assert_eq!(n.scheduling_eligibility, "eligible");
    assert_eq!(
        (n.last_drain.clone(), n.events.clone()),
        (before.last_drain, before.events)
    );
}

// req: API-003 (an unknown node is refused)
#[test]
fn an_unknown_node_is_refused() {
    let mut store = store();
    let mut txn = store.next_txn();
    let err = apply(
        &mut txn,
        Write::NodeDrain {
            node_id: "nope".into(),
            strategy: None,
            mark_eligible: false,
            meta: None,
            seed: None,
        },
        NOW,
    )
    .unwrap_err();
    assert_eq!(err.to_string(), "node nope not found");
}

// req: API-002 (a completed drain appends its event, with deadline_reached
// when its deadline ended it; a completion of a drain that was replaced or
// cancelled since is not applied; plan Q75)
#[test]
fn drain_completion_events() {
    for (reached, details) in [
        (false, None),
        (
            true,
            Some(IndexMap::from([(
                "deadline_reached".to_owned(),
                "true".to_owned(),
            )])),
        ),
    ] {
        let mut store = store();
        write(&mut store, drain(Some(0), false));
        let started = n1(&store).drain_strategy.unwrap().started_at;
        write(
            &mut store,
            Write::Drain(DrainWrites {
                complete: vec![DrainCompletion {
                    node_id: "n1".into(),
                    started_at: started,
                    deadline_reached: reached,
                }],
                ..Default::default()
            }),
        );
        let n = n1(&store);
        assert_eq!(n.last_drain.as_ref().unwrap().status, "complete");
        let e = n.events.as_ref().unwrap().last().unwrap();
        assert_eq!(
            (e.message.as_str(), e.details.clone()),
            ("Node drain complete", details)
        );
    }
    // A completion judged on an earlier drain does not end this one.
    let mut store = store();
    write(&mut store, drain(Some(0), false));
    write(
        &mut store,
        Write::Drain(DrainWrites {
            complete: vec![DrainCompletion {
                node_id: "n1".into(),
                started_at: GoTime::default(),
                deadline_reached: false,
            }],
            ..Default::default()
        }),
    );
    assert!(n1(&store).drain);
}

// req: API-002 (evaluations written on their own, as MarkEligible and purge
// write theirs at the next index; plan Q74, Q77)
#[test]
fn evaluations_are_written_as_given() {
    let mut store = store();
    let index = write(
        &mut store,
        Write::Evaluations(vec![Arc::new(Evaluation {
            id: "e1".into(),
            namespace: "default".into(),
            job_id: "web".into(),
            triggered_by: "node-update".into(),
            status: "pending".into(),
            ..Default::default()
        })]),
    );
    let s = store.reader().snapshot();
    let e = s.eval("e1").unwrap();
    assert_eq!((e.create_index, e.modify_index), (index, index));
}

mod purge {
    use super::*;
    use kiyome_core::Env;
    use kiyome_testkit::{FakeClock, SeededRng, SeqIdGen};
    use ronin_server::commit::report;
    use ronin_server::gc::{GcPlan, Target};
    use ronin_server::{Leader, LeaderConfig};
    use ronin_structs::Allocation;

    fn with_allocs() -> StateStore {
        let mut store = store();
        let mut txn = store.next_txn();
        for (id, client) in [("run", "running"), ("done", "complete")] {
            txn.upsert_alloc(Allocation {
                id: id.into(),
                namespace: "default".into(),
                job_id: "web".into(),
                node_id: "n1".into(),
                desired_status: "run".into(),
                client_status: client.into(),
                ..Default::default()
            });
        }
        txn.commit();
        store
    }

    fn purge(
        store: &mut StateStore,
        id: &str,
    ) -> Result<ronin_server::commit::Applied, ronin_server::commit::CommitError> {
        let mut txn = store.next_txn();
        let applied = apply(
            &mut txn,
            Write::NodePurge {
                node_id: id.into(),
                seed: None,
            },
            NOW,
        )?;
        txn.commit();
        Ok(applied)
    }

    // req: API-002 (a purge deletes the node, marks its live allocations
    // lost (provisional) and reports the node removed; plan Q77)
    #[test]
    fn purging_marks_allocations_lost() {
        let mut store = with_allocs();
        let applied = purge(&mut store, "n1").unwrap();
        let s = store.reader().snapshot();
        assert!(s.node("n1").is_none());
        assert_eq!(s.alloc("run").unwrap().client_status, "lost");
        assert_eq!(s.alloc("done").unwrap().client_status, "complete");
        assert_eq!(applied.removed_nodes, ["n1"]);
        assert_eq!(
            purge(&mut store, "n1").unwrap_err().to_string(),
            "node n1 not found"
        );
    }

    // req: spec 05 §3 (the leader forgets a purged node, and one GC
    // deleted: its heartbeat is no longer tracked; plan Q77)
    #[test]
    fn the_leader_forgets_removed_nodes() {
        for via_gc in [false, true] {
            let clock = FakeClock::default();
            let env = Env::new(
                Arc::new(clock.clone()),
                Arc::new(SeededRng::new(1)),
                Arc::new(SeqIdGen::default()),
            );
            let mut leader = Leader::new(LeaderConfig::default(), &env);
            let mut store = with_allocs();
            leader.establish(&store.reader().snapshot());
            assert_eq!(leader.heartbeats().tracked(), 1);
            let mut txn = store.next_txn();
            let index = txn.index();
            let write = if via_gc {
                let modify_index = txn.state().node("n1").unwrap().modify_index;
                Write::Gc(GcPlan {
                    nodes: vec![Target {
                        id: "n1".into(),
                        modify_index,
                    }],
                    ..Default::default()
                })
            } else {
                Write::NodePurge {
                    node_id: "n1".into(),
                    seed: None,
                }
            };
            let applied = apply(&mut txn, write, NOW).unwrap();
            txn.commit();
            assert_eq!(applied.removed_nodes, ["n1"], "gc: {via_gc}");
            report(&mut leader, &applied, index);
            assert_eq!(leader.heartbeats().tracked(), 0, "gc: {via_gc}");
        }
    }
}
