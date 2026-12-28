//! Client heartbeats: TTLs, grace, failover, disconnected clients
//! (spec 05 §3, on a fake clock).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::sync::Arc;
use std::time::Duration;

use kiyome_core::{Clock, Env};
use kiyome_testkit::{FakeClock, SeededRng, SeqIdGen};
use ronin_server::{
    Expired, HeartbeatConfig, Heartbeats, Leader, LeaderConfig, MissedHeartbeat, missed_heartbeat,
};
use ronin_state::{Snapshot, StateStore};
use ronin_structs::{Allocation, DisconnectStrategy, Job, Node, TaskGroup};

const NS: Duration = Duration::from_nanos(1);

fn secs(s: u64) -> Duration {
    Duration::from_secs(s)
}

fn tracker(config: HeartbeatConfig) -> (Heartbeats, FakeClock) {
    let clock = FakeClock::default();
    let mut h = Heartbeats::new(config, Arc::new(clock.clone()), Arc::new(SeededRng::new(7)));
    h.set_enabled(true);
    (h, clock)
}

/// Heartbeats `n` nodes `n0..n{n-1}` and returns the last TTL.
fn fill(h: &mut Heartbeats, n: usize) -> Duration {
    (0..n)
        .map(|i| h.heartbeat(&format!("n{i}")).unwrap())
        .last()
        .unwrap()
}

// req: spec 05 §3 (heartbeats: disabled outside leadership)
#[test]
fn a_disabled_tracker_keeps_no_timers() {
    let clock = FakeClock::default();
    let mut h = Heartbeats::new(
        HeartbeatConfig::default(),
        Arc::new(clock.clone()),
        Arc::new(SeededRng::new(7)),
    );
    assert!(!h.enabled());
    assert_eq!(h.heartbeat("n"), None);
    h.await_failover("n");
    assert!(!h.disconnected("n", secs(1)));
    h.await_failover_disconnected("n", secs(1));
    assert_eq!(h.tracked(), 0);
    assert_eq!(h.next_deadline(), None);

    h.set_enabled(true);
    h.heartbeat("n");
    h.await_failover_disconnected("m", secs(1));
    h.set_enabled(false);
    assert_eq!(h.tracked(), 0);
    assert_eq!(h.tick(), []);
}

// req: spec 05 §3 (heartbeats: min_heartbeat_ttl, heartbeat_grace)
#[test]
fn a_missed_heartbeat_expires_after_ttl_plus_grace() {
    let (mut h, clock) = tracker(HeartbeatConfig::default());
    let ttl = h.heartbeat("n").unwrap();
    // Small cluster: the 10s floor plus up to 2x.
    assert!(ttl >= secs(10) && ttl < secs(20), "{ttl:?}");
    let due = ttl + secs(10);
    assert_eq!(h.next_deadline(), Some(due));

    clock.advance(due.checked_sub(NS).unwrap());
    assert_eq!(h.tick(), []);
    clock.advance(NS);
    assert_eq!(h.tick(), [Expired::Missed("n".into())]);
    assert_eq!(h.tracked(), 0);
}

// req: spec 05 §3 (heartbeats: TTLs)
#[test]
fn a_heartbeat_restarts_the_timer() {
    let (mut h, clock) = tracker(HeartbeatConfig::default());
    h.heartbeat("n");
    clock.advance(secs(15));
    let ttl = h.heartbeat("n").unwrap();
    assert_eq!(h.tracked(), 1);
    assert_eq!(h.next_deadline(), Some(secs(15) + ttl + secs(10)));
    clock.advance(secs(19));
    assert_eq!(h.tick(), []);
}

// req: spec 05 §3 (heartbeats: max_heartbeats_per_second)
#[test]
fn the_ttl_grows_with_the_cluster_like_the_documented_table() {
    // Public docs, Client Heartbeats: 10 → 10-20s, 1000 → 20-40s,
    // 10000 → 200-400s at the default 50/s.
    for (nodes, low) in [(10, 10), (1000, 20), (10_000, 200)] {
        let (mut h, _) = tracker(HeartbeatConfig::default());
        let ttl = fill(&mut h, nodes);
        assert!(
            ttl >= secs(low) && ttl < secs(2 * low),
            "{nodes} nodes: {ttl:?}"
        );
    }
}

// req: spec 05 §3 (heartbeats: TTL jitter)
#[test]
fn ttls_are_spread_over_the_whole_range() {
    let (mut h, _) = tracker(HeartbeatConfig::default());
    let ttls: Vec<Duration> = (0..200)
        .map(|i| h.heartbeat(&format!("n{i}")).unwrap())
        .collect();
    assert!(ttls.iter().all(|t| *t >= secs(10) && *t < secs(20)));
    assert!(ttls.iter().any(|t| *t < secs(12)));
    assert!(ttls.iter().any(|t| *t >= secs(18)));
}

// req: spec 05 §3 (heartbeats: max_heartbeats_per_second)
#[test]
fn a_rate_that_is_not_positive_leaves_the_floor() {
    for rate in [0.0, -1.0, f64::NAN, f64::INFINITY] {
        let (mut h, _) = tracker(HeartbeatConfig {
            max_per_second: rate,
            ..HeartbeatConfig::default()
        });
        let ttl = fill(&mut h, 5000);
        assert!(ttl >= secs(10) && ttl < secs(20), "rate {rate}: {ttl:?}");
    }
    // A tiny rate saturates rather than overflowing.
    let (mut h, _) = tracker(HeartbeatConfig {
        max_per_second: f64::MIN_POSITIVE,
        ..HeartbeatConfig::default()
    });
    assert!(h.heartbeat("n").unwrap() >= Duration::MAX / 2);
}

// req: spec 05 §3 (heartbeats: rate counts heartbeating clients only)
#[test]
fn only_heartbeating_clients_count_toward_the_rate() {
    let (mut h, _) = tracker(HeartbeatConfig::default());
    for i in 0..1000 {
        h.await_failover_disconnected(&format!("d{i}"), secs(3600));
    }
    let ttl = h.heartbeat("n").unwrap();
    assert!(ttl < secs(20), "{ttl:?}");

    // Expired clients stop counting too.
    let (mut h, clock) = tracker(HeartbeatConfig::default());
    fill(&mut h, 1000);
    clock.advance(secs(3600));
    assert_eq!(h.tick().len(), 1000);
    let ttl = h.heartbeat("n").unwrap();
    assert!(ttl < secs(20), "{ttl:?}");
}

// req: spec 05 §3 (heartbeats: failover_heartbeat_ttl)
#[test]
fn after_an_election_clients_get_the_failover_ttl() {
    let (mut h, clock) = tracker(HeartbeatConfig::default());
    h.await_failover("n");
    assert_eq!(h.next_deadline(), Some(secs(300)));
    clock.advance(secs(300).checked_sub(NS).unwrap());
    assert_eq!(h.tick(), []);
    clock.advance(NS);
    assert_eq!(h.tick(), [Expired::Missed("n".into())]);
}

// req: spec 05 §3 (heartbeats: disconnected clients)
#[test]
fn a_disconnected_client_is_down_after_lost_after() {
    let (mut h, clock) = tracker(HeartbeatConfig::default());
    miss(&mut h, &clock, "d");
    assert!(h.disconnected("d", secs(60)));
    clock.advance(secs(60).checked_sub(NS).unwrap());
    assert_eq!(h.tick(), []);
    clock.advance(NS);
    assert_eq!(h.tick(), [Expired::LostAfter("d".into())]);

    // A heartbeat in time reconnects it: back on the heartbeat timer.
    miss(&mut h, &clock, "r");
    assert!(h.disconnected("r", secs(60)));
    clock.advance(secs(30));
    let ttl = h.heartbeat("r").unwrap();
    clock.advance(ttl + secs(10));
    assert_eq!(h.tick(), [Expired::Missed("r".into())]);
}

/// Lets `node` miss its heartbeat.
fn miss(h: &mut Heartbeats, clock: &FakeClock, node: &str) {
    let ttl = h.heartbeat(node).unwrap();
    clock.advance(ttl + secs(10));
    assert_eq!(h.tick(), [Expired::Missed(node.into())]);
}

// req: spec 05 §3 (heartbeats: disconnected clients); review: stale write
#[test]
fn only_a_missed_heartbeat_can_start_lost_after() {
    let fresh = || tracker(HeartbeatConfig::default());
    // Never missed.
    let (mut h, _) = fresh();
    assert!(!h.disconnected("never", secs(60)));
    h.heartbeat("live");
    assert!(!h.disconnected("live", secs(60)));
    assert_eq!(h.tracked(), 1);
    // Heartbeated again before the write: stays on its heartbeat timer.
    let (mut h, clock) = fresh();
    miss(&mut h, &clock, "back");
    let ttl = h.heartbeat("back").unwrap();
    assert!(!h.disconnected("back", secs(60)));
    assert_eq!(h.next_deadline(), Some(clock.monotonic() + ttl + secs(10)));
    // Went down or was deregistered before the write.
    let (mut h, clock) = fresh();
    miss(&mut h, &clock, "gone");
    h.forget("gone");
    assert!(!h.disconnected("gone", secs(60)));
    assert_eq!(h.tracked(), 0);
    // Only once.
    let (mut h, clock) = fresh();
    miss(&mut h, &clock, "once");
    assert!(h.disconnected("once", secs(60)));
    assert!(!h.disconnected("once", secs(60)));
    // A new term forgets what the old one missed.
    let (mut h, clock) = fresh();
    miss(&mut h, &clock, "term");
    h.set_enabled(false);
    h.set_enabled(true);
    assert!(!h.disconnected("term", secs(60)));
    assert_eq!(h.tracked(), 0);
}

// req: spec 05 §3 (heartbeats: failover_heartbeat_ttl, disconnected)
#[test]
fn after_an_election_disconnected_clients_wait_at_least_the_failover_ttl() {
    let (mut h, clock) = tracker(HeartbeatConfig::default());
    h.await_failover_disconnected("short", secs(60));
    h.await_failover_disconnected("none", Duration::ZERO);
    h.await_failover_disconnected("long", secs(600));
    clock.advance(secs(300).checked_sub(NS).unwrap());
    assert_eq!(h.tick(), []);
    clock.advance(NS);
    let mut expired = h.tick();
    expired.sort_by_key(|e| format!("{e:?}"));
    assert_eq!(
        expired,
        [
            Expired::LostAfter("none".into()),
            Expired::LostAfter("short".into())
        ]
    );
    clock.advance(secs(300));
    assert_eq!(h.tick(), [Expired::LostAfter("long".into())]);
}

// req: spec 05 §3 (heartbeats)
#[test]
fn forgotten_clients_do_not_expire() {
    let (mut h, clock) = tracker(HeartbeatConfig::default());
    h.heartbeat("a");
    h.await_failover_disconnected("b", secs(1));
    h.forget("a");
    h.forget("b");
    h.forget("never");
    assert_eq!(h.tracked(), 0);
    clock.advance(secs(3600));
    assert_eq!(h.tick(), []);
}

// --- deciding down or disconnected ---

fn group(
    name: &str,
    lost_after: Option<Duration>,
    max_client_disconnect: Option<Duration>,
) -> TaskGroup {
    TaskGroup {
        name: name.into(),
        disconnect: lost_after.map(|d| {
            Box::new(DisconnectStrategy {
                lost_after: i64::try_from(d.as_nanos()).unwrap(),
                ..Default::default()
            })
        }),
        max_client_disconnect: max_client_disconnect.map(|d| i64::try_from(d.as_nanos()).unwrap()),
        ..Default::default()
    }
}

fn alloc(id: &str, node: &str, group: &str, job: &Job) -> Allocation {
    Allocation {
        id: id.into(),
        node_id: node.into(),
        namespace: "default".into(),
        job_id: job.id.clone(),
        task_group: group.into(),
        desired_status: "run".into(),
        client_status: "running".into(),
        job: Some(Arc::new(job.clone())),
        ..Default::default()
    }
}

fn job() -> Job {
    Job {
        id: "web".into(),
        namespace: "default".into(),
        task_groups: Some(vec![
            group("plain", None, None),
            group("short", Some(secs(60)), None),
            group("long", Some(secs(600)), None),
            group("legacy", None, Some(secs(120))),
            group("zero", Some(Duration::ZERO), None),
            group("zero-legacy", Some(Duration::ZERO), Some(secs(90))),
        ]),
        ..Default::default()
    }
}

fn state(allocs: Vec<Allocation>, nodes: Vec<Node>) -> Snapshot {
    let mut store = StateStore::new();
    let mut txn = store.txn(10).unwrap();
    for a in allocs {
        txn.upsert_alloc(a);
    }
    for n in nodes {
        txn.upsert_node(n);
    }
    txn.commit()
}

// req: spec 05 §3 (heartbeats: disconnected clients)
#[test]
fn a_missed_heartbeat_disconnects_only_clients_with_lost_after() {
    let j = job();
    let s = state(
        vec![
            alloc("a1", "plain", "plain", &j),
            alloc("a2", "mixed", "short", &j),
            alloc("a3", "mixed", "long", &j),
            alloc("a4", "mixed", "plain", &j),
            alloc("a5", "legacy", "legacy", &j),
            alloc("a6", "zero", "zero", &j),
            Allocation {
                client_status: "complete".into(),
                ..alloc("a7", "done", "long", &j)
            },
            Allocation {
                desired_status: "stop".into(),
                ..alloc("a8", "stopping", "long", &j)
            },
            Allocation {
                job: None,
                ..alloc("a9", "jobless", "long", &j)
            },
            alloc("a10", "unknown-group", "missing", &j),
            alloc("a11", "zero-legacy", "zero-legacy", &j),
        ],
        vec![],
    );
    let disconnected = |secs_| MissedHeartbeat::Disconnected {
        lost_after: secs(secs_),
    };
    assert_eq!(missed_heartbeat(&s, "plain"), MissedHeartbeat::Down);
    // The longest lost_after wins.
    assert_eq!(missed_heartbeat(&s, "mixed"), disconnected(600));
    assert_eq!(missed_heartbeat(&s, "legacy"), disconnected(120));
    // A disconnect block without lost_after falls back to the older field.
    assert_eq!(missed_heartbeat(&s, "zero-legacy"), disconnected(90));
    for node in [
        "zero",
        "done",
        "stopping",
        "jobless",
        "unknown-group",
        "empty",
    ] {
        assert_eq!(missed_heartbeat(&s, node), MissedHeartbeat::Down, "{node}");
    }
}

// --- the leader ---

fn node(id: &str, status: &str) -> Node {
    Node {
        id: id.into(),
        status: status.into(),
        ..Default::default()
    }
}

fn leader() -> (Leader, FakeClock) {
    let clock = FakeClock::default();
    let clock_dyn: Arc<dyn Clock> = Arc::new(clock.clone());
    let env = Env::new(
        clock_dyn,
        Arc::new(SeededRng::new(7)),
        Arc::new(SeqIdGen::default()),
    );
    (Leader::new(LeaderConfig::default(), &env), clock)
}

// req: spec 05 §3 (heartbeats: failover_heartbeat_ttl after election)
#[test]
fn establishing_watches_every_live_node() {
    let j = job();
    let s = state(
        vec![alloc("a", "disc", "long", &j)],
        vec![
            node("ready", "ready"),
            node("init", "initializing"),
            node("down", "down"),
            node("disc", "disconnected"),
            node("disc-no-allocs", "disconnected"),
        ],
    );
    let (mut l, clock) = leader();
    assert_eq!(l.node_heartbeat("ready"), None);
    l.establish(&s);
    assert_eq!(l.heartbeats().tracked(), 4);

    // Nothing is down right after the election.
    l.tick();
    assert!(l.take_outbox().is_empty());
    // Everyone gets the failover TTL, including a disconnected node with
    // nothing to wait for.
    clock.advance(secs(300));
    l.tick();
    let mut expired = l.take_outbox().expired;
    expired.sort_by_key(|e| format!("{e:?}"));
    assert_eq!(
        expired,
        [
            Expired::LostAfter("disc-no-allocs".into()),
            Expired::Missed("init".into()),
            Expired::Missed("ready".into())
        ]
    );
    // A longer lost_after is waited out in full.
    clock.advance(secs(300));
    l.tick();
    assert_eq!(l.take_outbox().expired, [Expired::LostAfter("disc".into())]);
}

// req: spec 05 §3 (heartbeats: TTLs after re-election)
#[test]
fn establishing_again_does_not_count_nodes_twice() {
    let nodes: Vec<Node> = (0..1000).map(|i| node(&format!("n{i}"), "ready")).collect();
    let s = state(vec![], nodes);
    let (mut l, _) = leader();
    l.establish(&s);
    l.establish(&s);
    // 1001 clients at 50/s: base 20.02s, so below 40.04s; counted twice it
    // would be at least 40.02s.
    let ttl = l.node_heartbeat("new").unwrap();
    assert!(
        ttl >= secs(20) && ttl < Duration::from_millis(40_020),
        "{ttl:?}"
    );
}

// req: spec 05 §3 (heartbeats); review: stale down report
#[test]
fn a_down_report_already_in_the_state_does_not_stop_watching() {
    let (mut l, clock) = leader();
    l.establish(&state(vec![], vec![node("x", "ready")]));
    // The FSM reports an older commit the state already had (and which a
    // later commit made ready again).
    l.node_committed(&node("x", "down"), 5);
    assert_eq!(l.heartbeats().tracked(), 1);
    clock.advance(secs(300));
    l.tick();
    assert_eq!(l.take_outbox().expired, [Expired::Missed("x".into())]);
}

// req: spec 05 §3 (heartbeats: disconnected clients)
#[test]
fn a_running_allocation_without_its_job_uses_the_job_in_the_state() {
    let j = job();
    let mut store = StateStore::new();
    let mut txn = store.txn(10).unwrap();
    txn.upsert_job(j.clone());
    txn.upsert_alloc(Allocation {
        job: None,
        ..alloc("a", "n", "short", &j)
    });
    let s = txn.commit();
    assert_eq!(
        missed_heartbeat(&s, "n"),
        MissedHeartbeat::Disconnected {
            lost_after: secs(60)
        }
    );
}

// req: spec 05 §3 (heartbeats)
#[test]
fn the_leader_runs_heartbeats_and_reports_expiries() {
    let (mut l, clock) = leader();
    l.establish(&state(vec![], vec![]));
    let ttl = l.node_heartbeat("n").unwrap();
    assert_eq!(l.next_deadline(), Some(ttl + secs(10)));

    // The earlier of the broker's and the heartbeats' deadlines.
    l.eval_committed(
        ronin_structs::Evaluation {
            id: "e".into(),
            r#type: "service".into(),
            job_id: "j".into(),
            status: "pending".into(),
            wait: 1_000_000_000,
            ..Default::default()
        },
        11,
    );
    assert_eq!(l.next_deadline(), Some(secs(1)));
    clock.advance(secs(1));
    l.tick();
    assert_eq!(l.broker().stats().total_ready, 1);
    assert_eq!(l.next_deadline(), Some(ttl + secs(10)));

    clock.advance(ttl + secs(9));
    l.tick();
    let out = l.take_outbox();
    assert!(!out.is_empty());
    assert_eq!(out.expired, [Expired::Missed("n".into())]);

    // Written as disconnected: down after lost_after.
    assert!(l.node_disconnected("n", secs(30)));
    clock.advance(secs(30));
    l.tick();
    assert_eq!(l.take_outbox().expired, [Expired::LostAfter("n".into())]);
}

// req: spec 05 §3 (heartbeats)
#[test]
fn down_or_removed_nodes_are_not_watched() {
    let (mut l, clock) = leader();
    l.establish(&state(vec![], vec![]));
    l.node_heartbeat("a");
    l.node_heartbeat("b");
    l.node_heartbeat("c");
    l.node_committed(&node("a", "down"), 11);
    l.node_committed(&node("c", "ready"), 12);
    l.node_removed("b");
    assert_eq!(l.heartbeats().tracked(), 1);
    clock.advance(secs(3600));
    l.tick();
    assert_eq!(l.take_outbox().expired, [Expired::Missed("c".into())]);

    // Revoking drops the timers and unreported expiries.
    l.node_heartbeat("d");
    clock.advance(secs(3600));
    l.tick();
    l.revoke();
    assert_eq!(l.heartbeats().tracked(), 0);
    assert!(l.take_outbox().is_empty());
    assert_eq!(l.node_heartbeat("d"), None);
}
