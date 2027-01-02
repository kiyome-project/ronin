//! A node's status changes: what the entry writes, which jobs it evaluates, and
//! a heartbeat that races an expiry (WIRE-001, spec 05 §3; node registration
//! plan, Task 7).

#![allow(clippy::unwrap_used, clippy::panic, clippy::indexing_slicing)] // test-only

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use indexmap::IndexMap;
use kiyome_core::{Env, Supervisor};
use kiyome_testkit::{FakeClock, SeededRng, SeqIdGen};
use ronin_server::commit::{Applied, ClientUpdate, CommitError, Submission, VarOp, Write, apply};
use ronin_server::log::{LocalLog, Log};
use ronin_server::nodes::{ERR_PERMISSION, TRIGGER_NODE_UPDATE};
use ronin_server::scheduler::SchedulerProcessor;
use ronin_server::{Expired, Leader, LeaderConfig, LeaderHandle, Processor};
use ronin_state::{Snapshot, StateStore};
use ronin_structs::variable::VariableLock;
use ronin_structs::{
    AllocState, Allocation, DisconnectStrategy, DriverInfo, Evaluation, Job, Node,
    NodeCpuResources, NodeDiskResources, NodeMemoryResources, NodeResources,
    ParameterizedJobConfig, PeriodicConfig, ReschedulePolicy, Resources, Task, TaskGroup,
};
use tokio_util::sync::CancellationToken;

const SECRET: &str = "5ec2e700-0000-4000-8000-00000000beef";
const SECOND: i64 = 1_000_000_000;
/// 1.5 s after 1970 began.
const NOW: i64 = 1_500_000_000;
/// How long a test waits for what is about to happen.
const WAIT: Duration = Duration::from_secs(10);

fn node(id: &str, status: &str) -> Node {
    let driver = DriverInfo {
        detected: true,
        healthy: true,
        ..DriverInfo::default()
    };
    Node {
        id: id.into(),
        secret_id: SECRET.into(),
        status: status.into(),
        scheduling_eligibility: "eligible".into(),
        node_pool: "default".into(),
        datacenter: "dc1".into(),
        computed_class: "v1:a".into(),
        drivers: Some(IndexMap::from([("docker".into(), Some(driver))])),
        node_resources: Some(Box::new(NodeResources {
            cpu: NodeCpuResources {
                cpu_shares: 1000,
                ..NodeCpuResources::default()
            },
            memory: NodeMemoryResources { memory_mb: 4096 },
            disk: NodeDiskResources { disk_mb: 10_000 },
            ..NodeResources::default()
        })),
        ..Node::default()
    }
}

/// A job with one group, whose allocations outlast a disconnect for
/// `lost_after` seconds.
fn job(id: &str, kind: &str, lost_after: i64) -> Job {
    Job {
        id: id.into(),
        namespace: "default".into(),
        r#type: kind.into(),
        priority: 70,
        job_modify_index: 3,
        datacenters: Some(vec!["dc*".into()]),
        task_groups: Some(vec![TaskGroup {
            name: "g".into(),
            count: 1,
            disconnect: Some(Box::new(DisconnectStrategy {
                lost_after: lost_after * 1_000_000_000,
                ..DisconnectStrategy::default()
            })),
            tasks: Some(vec![Task {
                name: "t".into(),
                driver: "docker".into(),
                resources: Some(Box::new(Resources {
                    cpu: 10,
                    memory_mb: 10,
                    ..Resources::default()
                })),
                ..Task::default()
            }]),
            ..TaskGroup::default()
        }]),
        ..Job::default()
    }
}

fn alloc(id: &str, job: &str, node: &str, client: &str) -> Allocation {
    Allocation {
        id: id.into(),
        namespace: "default".into(),
        job_id: job.into(),
        node_id: node.into(),
        task_group: "g".into(),
        name: format!("{job}.g[0]"),
        desired_status: "run".into(),
        client_status: client.into(),
        ..Allocation::default()
    }
}

/// The state with these, at index 1.
fn store(nodes: Vec<Node>, jobs: Vec<Job>, allocs: Vec<Allocation>) -> StateStore {
    let mut store = StateStore::new();
    let mut txn = store.next_txn();
    for n in nodes {
        txn.upsert_node(n);
    }
    for j in jobs {
        txn.upsert_job(j);
    }
    for a in allocs {
        txn.upsert_alloc(a);
    }
    txn.commit();
    store
}

fn write(store: &mut StateStore, write: Write) -> Result<Applied, CommitError> {
    let mut txn = store.next_txn();
    let applied = apply(&mut txn, write, NOW)?;
    txn.commit();
    Ok(applied)
}

fn status_of(node: &str, secret: &str, status: &str) -> Write {
    Write::NodeStatus {
        node_id: node.into(),
        secret: secret.into(),
        status: status.into(),
        seed: "seed".into(),
        signing_key_id: String::new(),
        away: true,
        recorded: true,
    }
}

fn expired(expired: Vec<Expired>) -> Write {
    Write::NodesExpired {
        expired,
        seed: "another seed".into(),
        away: true,
        recorded: true,
    }
}

fn missed(node: &str) -> Write {
    expired(vec![Expired::Missed(node.into())])
}

/// The jobs that `applied` evaluates.
fn evaluated(applied: &Applied) -> Vec<&str> {
    applied.evals.iter().map(|e| e.job_id.as_str()).collect()
}

/// The jobs that a change of node `n` can be about: one that runs on it, one
/// whose allocation there has ended, one that is gone, and system jobs that
/// take the node or do not.
fn jobs() -> (Vec<Job>, Vec<Allocation>) {
    let system = |id: &str| job(id, "system", 0);
    let jobs = vec![
        job("runs", "service", 0),
        job("ended", "service", 0),
        job("elsewhere", "service", 0),
        system("sys"),
        job("sysbatch", "sysbatch", 0),
        Job {
            stop: true,
            ..system("stopped")
        },
        Job {
            datacenters: Some(vec!["eu*".into()]),
            ..system("other-dc")
        },
        Job {
            node_pool: "gpu".into(),
            ..system("other-pool")
        },
        Job {
            periodic: Some(Box::new(PeriodicConfig::default())),
            ..job("periodic", "sysbatch", 0)
        },
        Job {
            parameterized_job: Some(Box::new(ParameterizedJobConfig::default())),
            ..job("parameterized", "sysbatch", 0)
        },
    ];
    let allocs = vec![
        alloc("a1", "runs", "n", "running"),
        alloc("a2", "runs", "n", "unknown"),
        alloc("a3", "ended", "n", "complete"),
        alloc("a4", "gone", "n", "running"),
        alloc("a5", "sys", "n", "pending"),
        alloc("a6", "elsewhere", "m", "running"),
    ];
    (jobs, allocs)
}

// req: WIRE-001 (a status changes nothing else of the node, at the entry's
// time; the same one again writes no new time)
#[test]
fn a_status_changes_only_the_status() {
    let mut stored = node("n", "initializing");
    stored.scheduling_eligibility = "ineligible".into();
    stored.last_drain = Some(Box::default());
    stored.status_updated_at = 7;
    let mut store = store(vec![stored.clone()], vec![], vec![]);
    for (status, at) in [("initializing", 7), ("ready", 1)] {
        let applied = write(&mut store, status_of("n", SECRET, status)).unwrap();
        let want = Node {
            status: status.into(),
            status_updated_at: at,
            modify_index: store.snapshot().index(),
            create_index: stored.create_index,
            ..stored.clone()
        };
        assert_eq!(*applied.nodes[0], want);
        assert_eq!(*store.snapshot().node("n").unwrap(), applied.nodes[0]);
    }
}

// req: SEC-004 (plan Q6: the entry looks at the secret once more: the node may
// be another one by then, or gone; a node without a secret is nobody's)
#[test]
fn a_status_needs_the_nodes_secret() {
    let open = Node {
        secret_id: "".into(),
        ..node("open", "ready")
    };
    let mut store = store(vec![node("n", "ready"), open], vec![], vec![]);
    for (id, secret) in [
        ("n", "5ec2e700-0000-4000-8000-00000000dead"),
        ("n", ""),
        ("open", ""),
        ("gone", SECRET),
        ("gone", ""),
    ] {
        let refused = write(&mut store, status_of(id, secret, "initializing"));
        assert_eq!(refused, Err(CommitError::Refused(ERR_PERMISSION)), "{id}");
    }
    assert_eq!(store.snapshot().index(), 1);
}

/// `write` as a build from before 2027-01-02 wrote it.
fn old(mut write: Write) -> Write {
    match &mut write {
        Write::NodesExpired { away, recorded, .. }
        | Write::NodeStatus { away, recorded, .. }
        | Write::RegisterNode { away, recorded, .. } => (*away, *recorded) = (false, false),
        Write::ClientUpdates { away, .. } => *away = false,
        other => panic!("{other:?}"),
    }
    write
}

/// `write` as the builds wrote it that knew `away` and not `recorded`.
fn unrecorded(mut write: Write) -> Write {
    match &mut write {
        Write::NodesExpired { recorded, .. }
        | Write::NodeStatus { recorded, .. }
        | Write::RegisterNode { recorded, .. } => *recorded = false,
        other => panic!("{other:?}"),
    }
    write
}

fn registered_as(node: Node, seed: &str) -> Write {
    Write::RegisterNode {
        node: Box::new(node),
        create_pool: true,
        seed: Some(seed.into()),
        signing_key_id: String::new(),
        away: true,
        recorded: true,
    }
}

// req: spec 05 §3 (as recorded, `rpc.md` §4, "Which jobs are evaluated": a node that
// is ready again, eligible or not: the `service` and `batch` jobs with an allocation
// on it and each system job that takes it, but no sysbatch job. An old entry
// evaluates as it did)
#[test]
fn a_ready_node_evaluates_its_jobs_and_the_system_jobs() {
    let (mut jobs, mut allocs) = jobs();
    jobs.push(job("away", "system", 0));
    allocs.push(alloc("a7", "sysbatch", "n", "running"));
    let new: fn(Write) -> Write = |w| w;
    let want = ["runs", "away", "sys"];
    let all = ["runs", "sys", "sysbatch", "away"];
    for (entry, before, eligibility, want) in [
        (new, "initializing", "eligible", &want[..]),
        (new, "initializing", "ineligible", &want),
        (new, "down", "eligible", &want),
        (new, "ready", "eligible", &[]),
        (old, "initializing", "eligible", &all),
        (
            old,
            "disconnected",
            "ineligible",
            &["runs", "sys", "sysbatch"],
        ),
    ] {
        let node = Node {
            scheduling_eligibility: eligibility.into(),
            ..node("n", before)
        };
        let mut store = store(vec![node], jobs.clone(), allocs.clone());
        let status = |status| entry(status_of("n", SECRET, status));
        let applied = write(&mut store, status("ready")).unwrap();
        assert_eq!(evaluated(&applied), want, "{before}, {eligibility}");
        let again = write(&mut store, status("initializing")).unwrap();
        assert_eq!(evaluated(&again), [""; 0], "it takes no work");
    }
}

// req: WIRE-001, spec 05 §3 (a follower that passes a call on may do it twice: the same
// registration or heartbeat, committed again, evaluates nothing more, and of the node it
// moves only the `ModifyIndex`. Not so a registration of a node that is `down`, which
// stays so and evaluates each time, as recorded)
#[test]
fn a_call_that_is_committed_twice_changes_nothing() {
    let away = || unknown("a1", "runs", 0);
    let runs = || alloc("a1", "runs", "n", "running");
    let registers = || registered_as(node("n", "ready"), "s");
    let changed = Node {
        attributes: Some(IndexMap::from([("a".into(), "b".into())])),
        ..node("n", "ready")
    };
    let beats = || status_of("n", SECRET, "ready");
    for (before, a, sent, after, evals) in [
        (None, runs(), registers(), "ready", 1),
        (Some("ready"), runs(), registers(), "ready", 0),
        (
            Some("ready"),
            runs(),
            registered_as(changed, "s"),
            "ready",
            1,
        ),
        (Some("initializing"), runs(), beats(), "ready", 1),
        (Some("ready"), runs(), beats(), "ready", 0),
        (Some("down"), runs(), beats(), "ready", 1),
        // It owes the report of its allocation, so the second one does not make it `ready`.
        (Some("disconnected"), away(), beats(), "initializing", 1),
    ] {
        let name = format!("{before:?}, kind {}, {evals}", sent.kind());
        let nodes = before.map(|status| node("n", status)).into_iter().collect();
        let mut store = store(nodes, vec![job("runs", "service", 3600)], vec![a]);
        let once = write(&mut store, sent.clone()).unwrap();
        assert_eq!(once.nodes[0].status, after, "{name}");
        assert_eq!(once.evals.len(), evals, "{name}");
        let first = store.snapshot();
        let twice = write(&mut store, sent).unwrap();
        assert_eq!(evaluated(&twice), [""; 0], "{name}");
        let want = Node {
            modify_index: first.index() + 1,
            ..Node::clone(&once.nodes[0])
        };
        assert_eq!(*twice.nodes[0], want, "{name}");
        let second = store.snapshot();
        assert!(first.evals().eq(second.evals()), "{name}");
        assert!(first.allocs().eq(second.allocs()), "{name}");
    }
}

/// A change of a node: what it is, whether it counts, and how it is made.
type NodeChange = (&'static str, bool, Box<dyn Fn(&mut Node)>);

/// The devices of a node with one.
#[expect(clippy::unnecessary_wraps, reason = "as the field has it")]
fn devices(healthy: bool) -> Option<Vec<ronin_structs::NodeDeviceResource>> {
    use ronin_structs::{NodeDevice, NodeDeviceResource};
    Some(vec![NodeDeviceResource {
        name: "gpu".into(),
        instances: Some(vec![NodeDevice {
            id: "d".into(),
            healthy,
            ..NodeDevice::default()
        }]),
        ..NodeDeviceResource::default()
    }])
}

/// Changes of a node, each alone.
fn node_changes() -> Vec<NodeChange> {
    use ronin_structs::ClientHostVolumeConfig;
    let text = |k: &str| Some(IndexMap::from([(k.to_owned(), "x".to_owned())]));
    vec![
        ("nothing", false, Box::new(|_| ())),
        ("class", true, Box::new(|n| n.node_class = "b".into())),
        (
            "datacenter",
            true,
            Box::new(|n| n.datacenter = "dc2".into()),
        ),
        (
            "attribute",
            true,
            Box::new(move |n| n.attributes = text("unique.a")),
        ),
        (
            "metadata",
            true,
            Box::new(move |n| n.meta = text("unique.a")),
        ),
        ("driver", true, Box::new(|n| n.drivers = None)),
        (
            "health of a driver",
            true,
            Box::new(|n| {
                let driver = n.drivers.as_mut().unwrap().values_mut().next().unwrap();
                driver.as_mut().unwrap().healthy = false;
            }),
        ),
        (
            "time of a driver",
            false,
            Box::new(|n| {
                let driver = n.drivers.as_mut().unwrap().values_mut().next().unwrap();
                driver.as_mut().unwrap().update_time = ronin_structs::go::GoTime::from_unix(77, 0);
            }),
        ),
        (
            "device",
            true,
            Box::new(|n| n.node_resources.as_mut().unwrap().devices = devices(true)),
        ),
        (
            "device that is unhealthy",
            true,
            Box::new(|n| n.node_resources.as_mut().unwrap().devices = devices(false)),
        ),
        (
            "attribute of a driver",
            true,
            Box::new(move |n| {
                let driver = n.drivers.as_mut().unwrap().values_mut().next().unwrap();
                driver.as_mut().unwrap().attributes = text("driver.version");
            }),
        ),
        (
            "host volume",
            true,
            Box::new(|n| {
                let volume = Some(ClientHostVolumeConfig::default());
                n.host_volumes = Some(IndexMap::from([("v".into(), volume)]));
            }),
        ),
        (
            "memory",
            false,
            Box::new(|n| n.node_resources.as_mut().unwrap().memory.memory_mb = 1),
        ),
        (
            "CPU",
            false,
            Box::new(|n| n.node_resources.as_mut().unwrap().cpu.cpu_shares = 1),
        ),
        (
            "pool",
            false,
            Box::new(|n| (n.node_pool, n.computed_class) = ("gpu".into(), "v1:b".into())),
        ),
    ]
}

// req: spec 05 §3, WIRE-001 (as recorded, `changes`: each of these changes of a node
// evaluates the jobs on it and the system jobs that take it, each alone; the pool, CPU,
// memory and what the scheduler does not read do not)
#[test]
fn what_counts_as_a_change_of_a_node() {
    for (what, counts, change) in node_changes() {
        for (status, eligibility) in [
            ("ready", "eligible"),
            ("ready", "ineligible"),
            ("initializing", "eligible"),
            ("down", "eligible"),
        ] {
            let (jobs, allocs) = jobs();
            let mut known = Node {
                scheduling_eligibility: eligibility.into(),
                ..node("n", status)
            };
            if what == "device that is unhealthy" {
                known.node_resources.as_mut().unwrap().devices = devices(true);
            }
            let mut store = store(vec![known], jobs, allocs);
            let mut sent = node("n", "ready");
            change(&mut sent);
            let applied = write(&mut store, registered_as(sent, "1")).unwrap();
            assert_eq!(applied.nodes[0].status, status, "{what}");
            // One that is down evaluates whenever it registers, for its pool now, and
            // what it runs.
            let all = status == "down" || status == "ready" && counts;
            let want: &[_] = match (all, what) {
                (false, _) => &[],
                (true, "pool") => &["runs", "other-pool", "sys"],
                (true, _) => &["runs", "sys"],
            };
            assert_eq!(evaluated(&applied), want, "{what}, {status}, {eligibility}");
        }
    }
}

// req: spec 05 §3, WIRE-001 (as recorded, `returns`: a registration leaves a node
// `down`, without an event, and only a heartbeat brings it back, with one. An entry of
// an earlier build takes the status that the client sends, and makes no event)
#[test]
fn only_a_heartbeat_brings_a_node_back() {
    let (jobs, allocs) = jobs();
    let events = |n: &Node| -> Vec<(u64, String, String)> {
        let events = n.events.iter().flatten();
        events
            .map(|e| {
                assert_eq!(
                    e.timestamp,
                    ronin_structs::go::GoTime::from_unix(1, 500_000_000)
                );
                (e.create_index, e.subsystem.clone(), e.message.clone())
            })
            .collect()
    };
    let of = |index, message: &str| (index, "Cluster".to_owned(), message.to_owned());
    let missed_at = |index| of(index, "Node heartbeat missed");
    for says in ["ready", "initializing"] {
        let mut store = store(vec![node("n", "ready")], jobs.clone(), allocs.clone());
        let down = write(&mut store, missed("n")).unwrap();
        assert_eq!(events(&down.nodes[0]), [missed_at(2)]);
        let sent = registered_as(node("n", says), "1");
        let still = write(&mut store, sent).unwrap();
        assert_eq!(still.nodes[0].status, "down");
        assert_eq!(events(&still.nodes[0]), [missed_at(2)]);
        let back = write(&mut store, status_of("n", SECRET, says)).unwrap();
        assert_eq!(back.nodes[0].status, says);
        let both = [missed_at(2), of(4, "Node reregistered by heartbeat")];
        assert_eq!(events(&back.nodes[0]), both);
        let again = write(&mut store, status_of("n", SECRET, "ready")).unwrap();
        assert_eq!(events(&again.nodes[0]), both, "it was not down");
    }

    let mut store = store(vec![node("n", "ready")], jobs, allocs);
    for (entry, status) in [
        (missed("n"), "down"),
        (registered_as(node("n", "ready"), "1"), "ready"),
        (missed("n"), "down"),
        (status_of("n", SECRET, "ready"), "ready"),
    ] {
        let applied = write(&mut store, unrecorded(entry)).unwrap();
        assert_eq!(applied.nodes[0].status, status);
        assert_eq!(applied.nodes[0].events, None);
    }
}

// req: spec 05 §3 (as recorded: a node that stays `disconnected` has an event for each
// heartbeat that it misses, and a node keeps its ten newest; none comes of its return)
#[test]
fn a_node_keeps_its_newest_events() {
    let jobs = vec![job("keeps", "service", 60)];
    let allocs = vec![alloc("a", "keeps", "n", "running")];
    let mut store = store(vec![node("n", "ready")], jobs, allocs);
    for _ in 0..12 {
        write(&mut store, missed("n")).unwrap();
    }
    let back = write(&mut store, status_of("n", SECRET, "ready")).unwrap();
    assert_eq!(back.nodes[0].status, "initializing");
    let events = back.nodes[0].events.clone().unwrap();
    let at: Vec<u64> = events.iter().map(|e| e.create_index).collect();
    assert_eq!(at, (4..=13).collect::<Vec<_>>());
    assert!(events.iter().all(|e| e.message == "Node heartbeat missed"));
}

// req: spec 05 §3 (ronin's own: an `unknown` allocation of a `system` job that does not
// take the node any more is evaluated whenever the node is, as its client may never
// report it; one that runs is not, as recorded)
#[test]
fn an_unknown_allocation_that_the_node_left_behind_is_evaluated() {
    let allocs = |client| vec![alloc("a", "sys", "n", client)];
    let moved = |pool: &str, dc: &str| Node {
        node_pool: pool.into(),
        datacenter: dc.into(),
        ..node("n", "ready")
    };
    for (pool, dc) in [("default", "eu"), ("gpu", "dc1")] {
        for (client, want) in [("running", &[][..]), ("unknown", &["sys"])] {
            let jobs = || vec![job("sys", "system", 60)];
            let mut known = moved(pool, dc);
            // What the registration changed the node by, or the heartbeat after it.
            known.status = "initializing".into();
            let mut back = store(vec![known.clone()], jobs(), allocs(client));
            let ready = write(&mut back, status_of("n", SECRET, "initializing")).unwrap();
            assert_eq!(evaluated(&ready), [""; 0]);
            known.status = "ready".into();
            known.node_class = "before".into();
            let changed = |entry| {
                let mut store = store(vec![known.clone()], jobs(), allocs(client));
                write(&mut store, entry).unwrap()
            };
            let entry = registered_as(moved(pool, dc), "1");
            let old = changed(unrecorded(entry.clone()));
            assert_eq!(evaluated(&old), [""; 0]);
            let applied = changed(entry);
            assert_eq!(evaluated(&applied), want, "{pool}, {dc}, {client}");
        }
    }
}

// req: spec 05 §3 (an entry of an earlier build: a registration evaluates as a status
// does: when the node is new, ready again, or of another class; one from before the
// seed never)
#[test]
fn a_registration_evaluates_when_the_node_can_do_more() {
    let (jobs, _) = jobs();
    let mut store = store(vec![], jobs, vec![]);
    // `sys` has two that wait by the last one.
    let register = |class: &str, seed: Option<&str>| Write::RegisterNode {
        node: Box::new(Node {
            computed_class: class.into(),
            ..node("n", "ready")
        }),
        create_pool: false,
        seed: seed.map(Into::into),
        signing_key_id: String::new(),
        away: true,
        recorded: false,
    };
    for (entry, want) in [
        (register("v1:a", Some("1")), vec!["sys"]),
        (register("v1:a", Some("2")), vec![]),
        (register("v1:b", Some("3")), vec!["sys"]),
        (register("v1:c", None), vec![]),
        (old(register("v1:d", Some("4"))), vec!["sysbatch"]),
    ] {
        let applied = write(&mut store, entry.clone()).unwrap();
        assert_eq!(evaluated(&applied), want, "{entry:?}");
    }
}

/// `job` with an allocation `unknown` on node `n` since `at` seconds.
fn unknown(id: &str, job: &str, at: i64) -> Allocation {
    let time = ronin_structs::go::GoTime::from_unix(at, 0);
    Allocation {
        alloc_states: Some(vec![AllocState {
            value: "unknown".into(),
            time,
            ..AllocState::default()
        }]),
        ..alloc(id, job, "n", "unknown")
    }
}

/// The client of `n` reports `updates`, each an allocation and its status.
fn reported(updates: &[(&str, &str)]) -> Write {
    let of = |(id, status): &(&str, &str)| ClientUpdate {
        id: (*id).into(),
        client_status: (*status).into(),
        ..ClientUpdate::default()
    };
    Write::ClientUpdates {
        node_id: "n".into(),
        updates: updates.iter().map(of).collect(),
        seed: "reported".into(),
        derived: true,
        progress: true,
        away: true,
    }
}

// req: spec 05 §3 (as recorded, `rpc.md` §4, "What makes a node `ready` that was
// `disconnected`": the first heartbeat makes it `initializing`, whatever it says; an
// `unknown` allocation that is still to run keeps it so until the node has sent a
// report, whatever that names. Each change evaluates the jobs)
#[test]
fn a_node_that_was_away_is_ready_after_its_report() {
    for says in ["ready", "initializing"] {
        let jobs = vec![job("web", "service", 60), job("sys", "system", 0)];
        let allocs = vec![unknown("a", "web", 1)];
        let mut store = store(vec![node("n", "disconnected")], jobs, allocs);
        let mut beat = |says| {
            let applied = write(&mut store, status_of("n", SECRET, says)).unwrap();
            let status = store.snapshot().node("n").unwrap().status.clone();
            (status, evaluated(&applied).join(" "))
        };
        let same = ("initializing".to_owned(), String::new());
        assert_eq!(beat(says), (same.0.clone(), "web sys".to_owned()));
        assert_eq!(beat("initializing"), same);
        assert_eq!(beat("ready"), same);
        assert_eq!(beat("ready"), same);
        let before = store.snapshot().node("n").unwrap().clone();
        write(&mut store, reported(&[("nobody's", "running")])).unwrap();
        let after = store.snapshot().node("n").unwrap().clone();
        assert_eq!(after.modify_index, before.modify_index);
        let mut beat = |says| {
            let applied = write(&mut store, status_of("n", SECRET, says)).unwrap();
            let status = store.snapshot().node("n").unwrap().status.clone();
            (status, evaluated(&applied).join(" "))
        };
        assert_eq!(beat("ready"), ("ready".to_owned(), "web sys".to_owned()));
    }
}

// req: spec 05 §3 (what does not keep it `initializing`: an allocation that is to
// stop, that is known, whose job does not wait, or, ronin's own, whose time is over,
// so that a client that never reports does not wait for ever)
#[test]
fn a_node_without_an_allocation_to_wait_for_is_ready() {
    let stopped = Allocation {
        desired_status: "stop".into(),
        ..unknown("a", "web", 1)
    };
    for (alloc, want) in [
        (unknown("a", "web", 1), "initializing"),
        (stopped, "ready"),
        (alloc("a", "web", "n", "running"), "ready"),
        (unknown("a", "plain", 1), "ready"),
        (unknown("a", "web", -59), "ready"),
    ] {
        let jobs = vec![job("web", "service", 60), job("plain", "system", 0)];
        let mut store = store(vec![node("n", "disconnected")], jobs, vec![alloc.clone()]);
        for _ in 0..2 {
            write(&mut store, status_of("n", SECRET, "ready")).unwrap();
        }
        assert_eq!(
            store.snapshot().node("n").unwrap().status,
            want,
            "{alloc:?}"
        );
    }
}

// req: spec 05 §3 (a report from before an absence says nothing about the one after)
#[test]
fn each_absence_needs_a_report_of_its_own() {
    let jobs = vec![job("web", "service", 60)];
    let allocs = vec![unknown("a", "web", 1)];
    let mut store = store(vec![node("n", "disconnected")], jobs, allocs);
    let ready = || status_of("n", SECRET, "ready");
    write(&mut store, ready()).unwrap();
    write(&mut store, reported(&[("x", "running")])).unwrap();
    for entry in [missed("n"), ready(), ready()] {
        write(&mut store, entry).unwrap();
    }
    assert_eq!(store.snapshot().node("n").unwrap().status, "initializing");
}

// req: RFT-002 (an old entry makes a node that was away `ready` at once)
#[test]
fn an_old_status_is_written_as_it_is() {
    let jobs = vec![job("web", "service", 60)];
    let allocs = vec![unknown("a", "web", 1)];
    let mut store = store(vec![node("n", "disconnected")], jobs, allocs);
    write(&mut store, old(status_of("n", SECRET, "ready"))).unwrap();
    assert_eq!(store.snapshot().node("n").unwrap().status, "ready");
}

/// The allocation `a` of the job `web` with what waits for it, the evaluation `end`.
fn waiting(ids: &[&str], status: &str) -> StateStore {
    let allocs = ids.iter().map(|id| Allocation {
        followup_eval_id: "end".into(),
        ..unknown(id, "web", 1)
    });
    let jobs = vec![job("web", "service", 60)];
    let mut store = store(vec![node("n", "initializing")], jobs, allocs.collect());
    let mut txn = store.next_txn();
    txn.upsert_eval(Evaluation {
        id: "end".into(),
        namespace: "default".into(),
        job_id: "web".into(),
        triggered_by: "max-disconnect-timeout".into(),
        status: status.into(),
        ..Evaluation::default()
    });
    txn.commit();
    store
}

// req: SCH-001 (as recorded: the report of one that was `unknown` empties its
// `FollowupEvalID` and cancels what that named, complete or not, and makes one
// `reconnect`. Inferred: with any other status too, as what waited for its end would
// pass for what waits for its failure)
#[test]
fn a_report_cancels_what_waited_for_the_allocation() {
    for (before, says) in [
        ("pending", "running"),
        ("complete", "running"),
        ("pending", "failed"),
        ("pending", "complete"),
    ] {
        let mut store = waiting(&["a"], before);
        let applied = write(&mut store, reported(&[("a", says)])).unwrap();
        let state = store.snapshot();
        assert_eq!(state.alloc("a").unwrap().followup_eval_id, "", "{says}");
        let end = state.eval("end").unwrap();
        let why = (end.status.as_str(), end.status_description.as_str());
        assert_eq!(why, ("canceled", "allocs reconnected"));
        assert_eq!(end.modify_time, NOW);
        let made = applied.evals.iter().filter(|e| e.id != "end");
        let made: Vec<_> = made.map(|e| (&*e.triggered_by, &*e.status)).collect();
        let mut want = vec![("reconnect", "pending")];
        if says == "failed" {
            want.insert(0, ("alloc-failure", "pending"));
        }
        assert_eq!(made, want, "{says}");
        // It is known now.
        let again = write(&mut store, reported(&[("a", says)])).unwrap();
        assert_eq!(again.evals, []);
    }
}

// req: SCH-001 (ronin's own: two allocations may wait for one evaluation, which stays
// until both are back; the job gets one `reconnect` for a report)
#[test]
fn an_evaluation_stays_while_another_one_waits_for_it() {
    let status = |store: &StateStore| store.snapshot().eval("end").unwrap().status.clone();
    let mut one_by_one = waiting(&["a", "b"], "pending");
    write(&mut one_by_one, reported(&[("a", "running")])).unwrap();
    assert_eq!(status(&one_by_one), "pending");
    assert_eq!(
        one_by_one.snapshot().alloc("b").unwrap().followup_eval_id,
        "end"
    );
    write(&mut one_by_one, reported(&[("b", "running")])).unwrap();
    assert_eq!(status(&one_by_one), "canceled");

    let mut both = waiting(&["a", "b"], "pending");
    let updates = [("a", "running"), ("b", "running")];
    let applied = write(&mut both, reported(&updates)).unwrap();
    assert_eq!(status(&both), "canceled");
    assert_eq!(applied.evals.len(), 2);
}

// req: SCH-001 (one that waits for its replacement and for its own end names only the
// first: that end stays until no allocation that is wanted is `unknown`)
#[test]
fn an_end_stays_while_another_one_is_unknown() {
    for (trigger, desired, want) in [
        ("max-disconnect-timeout", "run", "pending"),
        ("max-disconnect-timeout", "stop", "canceled"),
        ("alloc-reschedule", "run", "canceled"),
    ] {
        let mut store = waiting(&["a"], "pending");
        let end = store.snapshot().eval("end").unwrap().as_ref().clone();
        let mut txn = store.next_txn();
        txn.upsert_eval(Evaluation {
            triggered_by: trigger.into(),
            ..end
        });
        txn.upsert_alloc(Allocation {
            followup_eval_id: "later".into(),
            desired_status: desired.into(),
            ..unknown("b", "web", 1)
        });
        txn.commit();
        write(&mut store, reported(&[("a", "running")])).unwrap();
        let status = &store.snapshot().eval("end").unwrap().status.clone();
        assert_eq!(status, want, "{trigger}, {desired}");
    }
}

// req: SCH-001 (one that is to stop keeps what it named; a stopped job, or one that
// is gone, is not evaluated; an evaluation that is gone is not made again)
#[test]
fn a_report_of_what_is_not_wanted_cancels_nothing() {
    let mut store = waiting(&["a"], "pending");
    let change = |store: &mut StateStore, change: &dyn Fn(&mut Allocation, &mut Job)| {
        let state = store.snapshot();
        let mut a = state.alloc("a").unwrap().as_ref().clone();
        let mut j = state.job("default", "web").unwrap().as_ref().clone();
        change(&mut a, &mut j);
        let mut txn = store.next_txn();
        txn.upsert_alloc(a);
        txn.upsert_job(j);
        txn.commit();
    };
    change(&mut store, &|a, _| a.desired_status = "stop".into());
    let applied = write(&mut store, reported(&[("a", "running")])).unwrap();
    assert_eq!(evaluated(&applied), ["web"]);
    let state = store.snapshot();
    assert_eq!(state.eval("end").unwrap().status, "pending");
    assert_eq!(state.alloc("a").unwrap().followup_eval_id, "end");

    change(&mut store, &|a, j| {
        a.client_status = "unknown".into();
        a.desired_status = "run".into();
        a.followup_eval_id = "gone".into();
        j.stop = true;
    });
    let applied = write(&mut store, reported(&[("a", "running")])).unwrap();
    assert_eq!(applied.evals, []);
    assert_eq!(store.snapshot().alloc("a").unwrap().followup_eval_id, "");
}

// req: RFT-002 (an old entry with a report evaluates and cancels nothing)
#[test]
fn an_old_report_cancels_nothing() {
    let mut store = waiting(&["a"], "pending");
    let applied = write(&mut store, old(reported(&[("a", "running")]))).unwrap();
    assert_eq!(applied.evals, []);
    let state = store.snapshot();
    assert_eq!(state.alloc("a").unwrap().followup_eval_id, "end");
    assert_eq!(state.node("n").unwrap().last_alloc_update_index, 0);
}

// req: spec 05 §3, STS-4 (a node that is lost: each job that runs on it gets
// one evaluation in the same entry, with the entry's index and time)
#[test]
fn a_down_node_evaluates_its_jobs() {
    let (jobs, allocs) = jobs();
    let mut store = store(vec![node("n", "ready"), node("m", "ready")], jobs, allocs);
    let expiry = vec![
        Expired::Missed("n".into()),
        Expired::Missed("gone".into()),
        Expired::Missed("m".into()),
    ];
    let applied = write(&mut store, expired(expiry)).unwrap();
    assert_eq!(evaluated(&applied), ["runs", "sys", "elsewhere", "sys"]);
    let state = store.snapshot();
    let first = state.eval(&applied.evals[0].id).unwrap();
    let want = Evaluation {
        id: first.id.clone(),
        namespace: "default".into(),
        job_id: "runs".into(),
        r#type: "service".into(),
        priority: 70,
        job_modify_index: 3,
        triggered_by: "node-update".into(),
        status: "pending".into(),
        node_id: "n".into(),
        node_modify_index: 2,
        create_index: 2,
        modify_index: 2,
        create_time: NOW,
        modify_time: NOW,
        ..Evaluation::default()
    };
    assert_eq!(**first, want);
    assert!(uuid::Uuid::try_parse(&first.id).is_ok_and(|id| id.get_version_num() == 4));
    assert_eq!(state.node("n").unwrap().status, "down");
}

// req: spec 05 §3 (as recorded, `late`: a node stays `disconnected` for as long as an
// allocation waits for it, each with its own time, and is `down` with the next missed
// heartbeat after that; one that is down stays so)
#[test]
fn a_node_disconnects_before_it_is_down() {
    let jobs = vec![
        job("keeps", "service", 60),
        job("plain", "service", 0),
        job("once", "sysbatch", 60),
    ];
    let allocs = vec![
        alloc("a", "keeps", "n", "running"),
        alloc("b", "plain", "n", "running"),
        alloc("c", "once", "n", "running"),
    ];
    let mut store = store(vec![node("n", "ready")], jobs, allocs);
    let miss = |store: &mut StateStore| {
        let applied = write(store, missed("n")).unwrap();
        let node = store.snapshot().node("n").unwrap().clone();
        assert_eq!(node.last_missed_heartbeat_index, node.modify_index);
        (node.status.clone(), evaluated(&applied).join(" "))
    };
    let away = |evals: &str| ("disconnected".to_owned(), evals.to_owned());
    assert_eq!(miss(&mut store), away("keeps plain"));
    // No plan has come of it yet.
    assert_eq!(miss(&mut store), away("keeps plain"));
    let set = |store: &mut StateStore, a: Allocation| {
        let mut txn = store.next_txn();
        txn.upsert_alloc(a);
        txn.commit();
    };
    // Once one has, there is nothing new to evaluate. NOW is second 1.
    set(&mut store, unknown("a", "keeps", -58));
    assert_eq!(miss(&mut store), away("plain"));
    set(&mut store, alloc("b", "plain", "n", "lost"));
    assert_eq!(miss(&mut store), away(""));
    set(&mut store, unknown("a", "keeps", -59));
    let down = ("down".to_owned(), "keeps".to_owned());
    assert_eq!(miss(&mut store), down);
    let node = store.snapshot().node("n").unwrap().clone();
    assert_eq!(write(&mut store, missed("n")).unwrap(), Applied::default());
    assert_eq!(*store.snapshot().node("n").unwrap(), node);
}

// req: spec 05 §3 (ronin's own: a `system` job with a live allocation on a node that
// it does not take any more is evaluated when that one is away or `down`, as nothing
// else would end it. One of a `sysbatch` job stays as it is, as recorded)
#[test]
fn a_node_that_goes_evaluates_what_it_no_longer_takes() {
    let moved = |id: &str, kind: &str| Job {
        datacenters: Some(vec!["eu*".into()]),
        ..job(id, kind, 60)
    };
    let jobs = vec![
        moved("sys", "system"),
        moved("stopped", "system"),
        moved("batch", "sysbatch"),
        job("web", "service", 60),
    ];
    let allocs = |web| {
        let stopped = Allocation {
            desired_status: "stop".into(),
            ..alloc("b", "stopped", "n", "running")
        };
        vec![
            alloc("a", "sys", "n", "running"),
            stopped,
            alloc("c", "batch", "n", "running"),
            alloc("d", "web", "n", web),
        ]
    };
    let mut away = store(vec![node("n", "ready")], jobs.clone(), allocs("running"));
    let applied = write(&mut away, missed("n")).unwrap();
    assert_eq!(applied.nodes[0].status, "disconnected");
    assert_eq!(evaluated(&applied), ["web", "sys"]);
    let back = write(&mut away, status_of("n", SECRET, "ready")).unwrap();
    assert_eq!(evaluated(&back), ["web"]);
    let plain = jobs.into_iter().map(|mut j| {
        j.task_groups.as_mut().unwrap()[0].disconnect = None;
        j
    });
    let mut down = store(vec![node("n", "ready")], plain.collect(), allocs("lost"));
    let applied = write(&mut down, missed("n")).unwrap();
    assert_eq!(applied.nodes[0].status, "down");
    assert_eq!(evaluated(&applied), ["sys"]);
}

// req: RFT-002 (old entries: a node waits for `max_client_disconnect` and for any
// type of job, without a look at the time; it is down with the end of the longest; the
// oldest kind evaluates nothing)
#[test]
fn an_old_expiry_keeps_its_meaning() {
    let mut legacy = job("legacy", "service", 0);
    legacy.task_groups.as_mut().unwrap()[0].max_client_disconnect = Some(SECOND);
    for (job, want) in [
        (legacy, "disconnected"),
        (job("once", "sysbatch", 60), "disconnected"),
        (job("plain", "service", 0), "down"),
    ] {
        let allocs = vec![unknown("a", &job.id, -900)];
        let mut store = store(vec![node("n", "ready")], vec![job], allocs);
        let applied = write(&mut store, old(missed("n"))).unwrap();
        assert_eq!(applied.evals.len(), 1);
        let n = store.snapshot().node("n").unwrap().clone();
        assert_eq!((&*n.status, n.last_missed_heartbeat_index), (want, 0));
    }

    let jobs = vec![job("keeps", "service", 60)];
    let allocs = vec![alloc("a", "keeps", "n", "running")];
    let mut store = store(vec![node("n", "ready")], jobs, allocs);
    write(&mut store, old(missed("n"))).unwrap();
    let lost = || old(expired(vec![Expired::LostAfter("n".into())]));
    let second = write(&mut store, lost()).unwrap();
    assert_eq!(evaluated(&second), ["keeps"]);
    let down = store.snapshot().node("n").unwrap().clone();
    assert_eq!(down.status, "down");
    for expiry in [old(missed("n")), lost()] {
        assert_eq!(write(&mut store, expiry).unwrap(), Applied::default());
        assert_eq!(*store.snapshot().node("n").unwrap(), down);
    }

    let oldest = Write::Expired(vec![Expired::Missed("n".into())]);
    let oldest = write(&mut store, oldest).unwrap();
    assert_eq!((oldest.nodes.len(), oldest.evals.len()), (1, 0));
}

// req: STS-4 (every server makes the same evaluations of an entry; another
// entry makes others)
#[test]
fn every_server_makes_the_same_evaluations() {
    let ids = |seed: &str| {
        let (jobs, allocs) = jobs();
        let mut store = store(vec![node("n", "ready"), node("m", "ready")], jobs, allocs);
        let both = ["n", "m"].map(|n| Expired::Missed(n.into()));
        let entry = Write::NodesExpired {
            expired: both.into(),
            seed: seed.into(),
            away: true,
            recorded: true,
        };
        let applied = write(&mut store, entry).unwrap();
        applied
            .evals
            .iter()
            .map(|e| e.id.clone())
            .collect::<Vec<_>>()
    };
    let (one, other) = (ids("1"), ids("2"));
    assert_eq!(one, ids("1"));
    let mut all = [one, other].concat();
    all.sort();
    all.dedup();
    assert_eq!(all.len(), 8, "each its own");
}

// req: spec 05 §3 (plan, Review Focus: a node that flaps leaves two open
// evaluations for each job and node at most; those that end, of another node or
// for another reason leave room)
#[test]
fn a_flapping_node_leaves_two_open_evaluations() {
    let jobs = vec![job("runs", "service", 0), job("sys", "system", 0)];
    let allocs = ["n", "m"].map(|n| alloc(n, "runs", n, "running"));
    let nodes = vec![node("n", "ready"), node("m", "ready")];
    let mut store = store(nodes, jobs, allocs.into());
    let mut txn = store.next_txn();
    let eval = Evaluation {
        namespace: "default".into(),
        job_id: "runs".into(),
        node_id: "n".into(),
        status: "pending".into(),
        ..Evaluation::default()
    };
    for (id, trigger, status) in [
        ("1", "job-register", "pending"),
        ("2", TRIGGER_NODE_UPDATE, "complete"),
        ("3", TRIGGER_NODE_UPDATE, "blocked"),
    ] {
        txn.upsert_eval(Evaluation {
            id: id.into(),
            triggered_by: trigger.into(),
            status: status.into(),
            ..eval.clone()
        });
    }
    txn.commit();
    for i in 0..10 {
        write(&mut store, missed("n")).unwrap();
        let mut ready = status_of("n", SECRET, "ready");
        if let Write::NodeStatus { seed, .. } = &mut ready {
            *seed = i.to_string();
        }
        write(&mut store, ready).unwrap();
    }
    write(&mut store, missed("m")).unwrap();
    let state = store.snapshot();
    let open = |job: &str, node: &str| {
        let all = state.evals_by_job("default", job);
        all.filter(|e| e.triggered_by == TRIGGER_NODE_UPDATE)
            .filter(|e| e.status == "pending" && e.node_id == node)
            .count()
    };
    assert_eq!((open("runs", "n"), open("sys", "n")), (2, 2));
    assert_eq!((open("runs", "m"), open("sys", "m")), (1, 1));
}

// req: spec 05 §3 (a job whose datacenters cost more than an
// entry may take counts as matching, and so do those after it)
#[test]
fn a_costly_datacenter_counts_as_matching() {
    let other = |id: &str, pattern: String| Job {
        datacenters: Some(vec![pattern]),
        ..job(id, "system", 0)
    };
    let jobs = vec![
        other("a", "eu".into()),
        other("b", "x".repeat(17 << 20)),
        other("c", "eu".into()),
    ];
    let mut store = store(vec![node("n", "down")], jobs, vec![]);
    let applied = write(&mut store, status_of("n", SECRET, "ready")).unwrap();
    assert_eq!(evaluated(&applied), ["b", "c"]);
}

// req: spec 05 §3 (the nodes of an entry share what matching datacenters may cost)
#[test]
fn the_nodes_of_an_entry_share_the_cost() {
    let of = |id: &str, pattern: String| Job {
        datacenters: Some(vec![pattern]),
        ..job(id, "system", 0)
    };
    let jobs = vec![of("a", "x".repeat(9 << 20)), of("b", "eu".into())];
    let nodes = ["n", "m"].map(|n| node(n, "ready"));
    let both = || expired(["n", "m"].map(|n| Expired::Missed(n.into())).into());
    let mut store = store(nodes.into(), jobs, vec![]);
    let applied = write(&mut store, both()).unwrap();
    let made = applied.evals.iter().map(|e| (&*e.node_id, &*e.job_id));
    assert_eq!(made.collect::<Vec<_>>(), [("m", "a"), ("m", "b")]);
}

// req: spec 05 §3, FSM-2 (what matching datacenters may cost in an entry is
// part of the entry's meaning: 16 for each pattern and the bytes of both, also
// behind one that matches, 16 000 000 in all. No patterns cost nothing)
#[test]
fn the_cost_of_matching_datacenters_is_fixed() {
    // Of "dc*" and of "eu", for the datacenter "dc1".
    let (first, other) = (16 + 3 + 3, 16 + 2 + 3);
    let long = 16_000_000 - 3 * other - first - (16 + 3);
    let of = |id: &str, patterns: Option<Vec<String>>| Job {
        datacenters: patterns,
        ..job(id, "system", 0)
    };
    let eu = || Some(vec!["eu".to_owned()]);
    for (more, taken) in [(0, &["a", "c", "f"][..]), (1, &["a", "c", "e", "f"])] {
        let jobs = vec![
            of("a", Some(vec!["dc*".into(), "x".repeat(long + more)])),
            of("b", eu()),
            of("c", None),
            of("d", eu()),
            // The last that the entry pays for, unless there is one byte more.
            of("e", eu()),
            of("f", eu()),
        ];
        let mut store = store(vec![node("n", "down")], jobs, vec![]);
        let applied = write(&mut store, status_of("n", SECRET, "ready")).unwrap();
        assert_eq!(evaluated(&applied), taken);
    }
}

// req: API-002, spec 05 §3, RFT-002 (as recorded: a purge evaluates as a node that goes
// `down`, also a system job without an allocation there, and no sysbatch job; ronin's own
// is the system job that left the node, and that the evaluations are of the same entry.
// One of an earlier build makes none)
#[test]
fn a_purge_evaluates_as_a_node_that_goes_down() {
    let (mut jobs, mut allocs) = jobs();
    jobs.push(job("away", "system", 0));
    allocs.extend([
        alloc("a7", "sysbatch", "n", "running"),
        alloc("a8", "other-dc", "n", "running"),
    ]);
    for (seed, want) in [
        (
            Some("1".to_owned()),
            &["runs", "away", "sys", "other-dc"][..],
        ),
        (None, &[]),
    ] {
        let mut store = store(vec![node("n", "ready")], jobs.clone(), allocs.clone());
        let purge = Write::NodePurge {
            node_id: "n".into(),
            seed,
        };
        let applied = write(&mut store, purge.clone()).unwrap();
        assert_eq!(evaluated(&applied), want);
        let state = store.snapshot();
        let index = state.index();
        for e in &applied.evals {
            assert_eq!((e.create_index, e.node_modify_index), (index, index));
            assert_eq!((&*e.node_id, &*e.triggered_by), ("n", TRIGGER_NODE_UPDATE));
        }
        for (id, want) in [
            ("a1", "lost"),
            ("a3", "complete"),
            ("a4", "lost"),
            ("a7", "lost"),
        ] {
            assert_eq!(state.alloc(id).unwrap().client_status, want, "{id}");
        }
        write(&mut store, purge).unwrap_err();
    }
}

// req: API-002, SCH-001, RFT-002 (as recorded, `node_eligibility.json`: a node that is made
// eligible again brings a system job back, and no sysbatch job, also one that runs there;
// one that is eligible already evaluates nothing. Ronin's own: all in one entry. One of an
// earlier build makes no evaluation)
#[test]
fn a_node_that_is_made_eligible_evaluates_in_its_entry() {
    let (mut jobs, mut allocs) = jobs();
    jobs.push(job("away", "system", 0));
    allocs.push(alloc("a7", "sysbatch", "n", "running"));
    let route = |eligibility: &str, seed| Write::Eligibility {
        node_id: "n".into(),
        eligibility: eligibility.into(),
        seed,
    };
    let drain = |strategy, seed| Write::NodeDrain {
        node_id: "n".into(),
        strategy,
        mark_eligible: true,
        meta: None,
        seed,
    };
    let seed = || Some("1".to_owned());
    let set = || Some(ronin_structs::DrainSpec::default());
    let all = &["runs", "away", "sys"][..];
    for (was, status, entry, want) in [
        ("ineligible", "ready", route("eligible", seed()), all),
        ("ineligible", "initializing", route("eligible", seed()), all),
        ("ineligible", "ready", drain(None, seed()), all),
        ("ineligible", "ready", route("eligible", None), &[]),
        ("ineligible", "ready", drain(None, None), &[]),
        ("ineligible", "ready", drain(set(), seed()), &[]),
        ("eligible", "ready", route("eligible", seed()), &[]),
        ("eligible", "ready", drain(None, seed()), &[]),
        ("eligible", "ready", route("ineligible", seed()), &[]),
    ] {
        let known = Node {
            scheduling_eligibility: was.into(),
            ..node("n", status)
        };
        let mut store = store(vec![known], jobs.clone(), allocs.clone());
        let applied = write(&mut store, entry.clone()).unwrap();
        assert_eq!(evaluated(&applied), want, "{was}, {entry:?}");
        let node = store.snapshot().node("n").unwrap().modify_index;
        assert!(applied.evals.iter().all(|e| e.node_modify_index == node));
    }
}

/// A leading server over `store`, whose outbox nobody writes yet.
struct Leading {
    log: Arc<LocalLog>,
    handle: LeaderHandle,
    clock: Arc<FakeClock>,
    processor: SchedulerProcessor,
    stop: CancellationToken,
}

impl Leading {
    fn new(store: StateStore) -> Self {
        let clock = Arc::new(FakeClock::default());
        let ids = Arc::new(SeqIdGen::default());
        let rng = Arc::new(SeededRng::new(1));
        let env = Env::new(clock.clone(), rng.clone(), ids.clone());
        let leader = Leader::new(LeaderConfig::default(), &env);
        let handle = LeaderHandle::new(leader, clock.clone());
        let log = LocalLog::new(store, handle.clone(), clock.clone(), ids.clone());
        handle.with(|l| l.establish(&log.reader().snapshot()));
        let sink = Arc::new(handle.clone());
        let reader = log.reader();
        let region = "global".into();
        let processor = SchedulerProcessor::new(sink, reader, ids, clock.clone(), rng, region);
        Self {
            log: Arc::new(log),
            handle,
            clock,
            processor,
            stop: CancellationToken::new(),
        }
    }

    /// Writes the outbox from now on, and applies the plans.
    fn run(&self) {
        let outbox = Arc::clone(&self.log).run_outbox(self.stop.clone());
        tokio::spawn(outbox);
        let (handle, log) = (self.handle.clone(), Arc::clone(&self.log));
        tokio::spawn(async move {
            loop {
                if handle.read(Leader::plans_ready) {
                    handle.with(|l| l.apply_plans(&log.reader().snapshot()));
                }
                tokio::task::yield_now().await;
            }
        });
    }

    fn state(&self) -> Snapshot {
        self.log.reader().snapshot()
    }

    /// The next evaluation is delivered and sees the state as it is now; `then`
    /// happens before it goes on to its end.
    async fn work(&self, then: impl AsyncFnOnce()) {
        let delivery = self
            .handle
            .dequeue(&["service", "batch"], Duration::ZERO)
            .await;
        let delivery = delivery.unwrap();
        let (id, token) = (delivery.eval.id.clone(), delivery.token.clone());
        let seen = self.state();
        then().await;
        let done = self.processor.process(delivery, seen);
        tokio::time::timeout(WAIT, done).await.unwrap().unwrap();
        self.handle.with(|l| l.ack(&id, &token)).unwrap();
    }

    fn open(&self) -> usize {
        let state = self.state();
        state.evals().filter(|e| e.status == "pending").count()
    }

    async fn write(&self, write: Write) {
        self.log.write(write).await.unwrap();
    }
}

// req: spec 05 §3 (a node that goes down while the evaluation of its `ready`
// runs: that one saw the node ready, so a second one replaces the allocation)
#[tokio::test]
async fn a_change_during_a_run_is_not_lost() {
    let jobs = vec![job("web", "service", 0)];
    let allocs = vec![alloc("a", "web", "n", "running")];
    let nodes = vec![node("n", "initializing"), node("m", "ready")];
    let server = Leading::new(store(nodes, jobs, allocs));
    server.run();
    server.write(status_of("n", SECRET, "ready")).await;
    server.work(async || server.write(missed("n")).await).await;
    while server.open() > 0 {
        server.work(async || ()).await;
    }
    let state = server.state();
    let live = state
        .allocs_by_job("default", "web")
        .filter(|a| a.desired_status == "run")
        .map(|a| a.node_id.as_str());
    assert_eq!(live.collect::<Vec<_>>(), ["m"]);
}

// req: spec 05 §3 (an ineligible node that comes back from `disconnected`: of
// its `unknown` allocation and the one that replaced it, one is stopped)
#[tokio::test]
async fn an_ineligible_node_takes_its_allocations_back() {
    let web = job("web", "service", 60);
    let original = alloc("a", "web", "n", "unknown");
    let replacement = Allocation {
        previous_allocation: "a".into(),
        ..alloc("b", "web", "m", "running")
    };
    let away = Node {
        scheduling_eligibility: "ineligible".into(),
        ..node("n", "disconnected")
    };
    let nodes = vec![away, node("m", "ready")];
    let server = Leading::new(store(nodes, vec![web], vec![original, replacement]));
    server.run();
    server.write(status_of("n", SECRET, "ready")).await;
    assert_eq!(server.open(), 1);
    server.work(async || ()).await;
    let state = server.state();
    let wanted = ["a", "b"].map(|id| state.alloc(id).unwrap().desired_status.clone());
    assert_eq!(
        wanted.iter().filter(|s| *s == "run").count(),
        1,
        "{wanted:?}"
    );
}

// req: spec 05 §3 (a node that is heard from after its timer ran out, before the
// expiry is written, stays as it is; so for both timers. Another one of the same
// batch goes down)
#[tokio::test]
async fn a_heartbeat_overtakes_the_expiry_in_the_outbox() {
    let nodes = ["heard", "silent"].map(|n| node(n, "ready"));
    let away = ["back", "away"].map(|n| node(n, "disconnected"));
    let server = Leading::new(store([nodes, away].concat(), vec![], vec![]));
    server.clock.advance(Duration::from_mins(5));
    server.handle.with(Leader::tick);
    for id in ["heard", "back"] {
        assert!(server.handle.with(|l| l.node_heartbeat(id)).is_some());
    }
    server.run();
    let down = async {
        while server.state().node("silent").unwrap().status != "down" {
            tokio::task::yield_now().await;
        }
    };
    tokio::time::timeout(WAIT, down).await.unwrap();
    let state = server.state();
    let status = |id| state.node(id).unwrap().status.as_str();
    assert_eq!((status("heard"), status("back")), ("ready", "disconnected"));
    assert_eq!(status("away"), "down");
}

// req: spec 05 §3 (the leader looks once more right before an expiry is
// written: the batch may have waited for writes before it)
#[tokio::test]
async fn an_expiry_on_its_way_loses_the_nodes_that_heartbeat() {
    let nodes = ["heard", "silent"].map(|n| node(n, "ready"));
    let server = Leading::new(store(nodes.into(), vec![], vec![]));
    server.clock.advance(Duration::from_mins(5));
    server.handle.with(Leader::tick);
    let outbox = server.handle.with(Leader::take_outbox);
    let entry = || expired(outbox.expired.clone());
    let due = |write| server.handle.still_due(write);
    assert_eq!(due(entry()), Some(entry()));
    server.handle.with(|l| l.node_heartbeat("heard"));
    assert_eq!(due(entry()), Some(missed("silent")));
    server.handle.with(|l| l.node_heartbeat("silent"));
    assert_eq!(due(entry()), None);
    assert_eq!(
        due(Write::ReconcileSummaries),
        Some(Write::ReconcileSummaries)
    );
}

/// `server` leads with its timers and writes its outbox; the flag says that its
/// majority is lost.
fn with_timers(server: &Leading, sup: &Supervisor) -> Arc<AtomicBool> {
    let lost = Arc::new(AtomicBool::new(false));
    let judged = Arc::clone(&lost);
    server
        .handle
        .judge_majority(move || judged.load(Ordering::SeqCst));
    let (handle, reader) = (server.handle.clone(), server.log.reader());
    let leads = tokio::sync::watch::Sender::new(Some(1));
    let (leadership, child) = (leads.subscribe(), sup.child("leader"));
    drop(sup.spawn(move |stop| async move {
        tokio::select! {
            () = ronin_server::run(handle, reader, leadership, child) => {}
            () = stop.cancelled() => drop(leads),
        }
    }));
    server.run();
    lost
}

/// Lets every task run until it waits.
async fn settle() {
    for _ in 0..200 {
        tokio::task::yield_now().await;
    }
}

// req: spec 05 §3 (a leader without its majority refuses heartbeats: no node goes
// down meanwhile, however long it lasts, and after it each has the time that an
// election gives it. One that an allocation waits for stays `disconnected`)
#[tokio::test]
async fn no_node_goes_down_while_the_majority_is_lost() {
    let nodes = vec![node("n", "ready"), node("away", "disconnected")];
    let jobs = vec![job("web", "service", 86_400)];
    let allocs = vec![alloc("a", "web", "away", "running")];
    let server = Leading::new(store(nodes, jobs, allocs));
    let sup = Supervisor::new("test");
    let lost = with_timers(&server, &sup);
    settle().await;
    let status = || {
        let state = server.state();
        ["n", "away"].map(|id| state.node(id).unwrap().status.clone())
    };
    let after = async |secs| {
        server.clock.advance(Duration::from_secs(secs));
        settle().await;
        status()
    };
    assert_eq!(after(299).await, ["ready", "disconnected"]);
    lost.store(true, Ordering::SeqCst);
    assert_eq!(after(10).await, ["ready", "disconnected"]);
    assert_eq!(after(3600).await, ["ready", "disconnected"]);
    server.handle.majority_back();
    lost.store(false, Ordering::SeqCst);
    settle().await;
    assert_eq!(after(299).await, ["ready", "disconnected"]);
    assert_eq!(after(2).await, ["down", "disconnected"]);
    assert_eq!(after(3600).await, ["down", "disconnected"]);
}

// req: spec 05 §3 (a majority that was lost and is back between two looks: the
// time of a node that could not be heard starts over)
#[tokio::test]
async fn a_short_loss_starts_the_timers_over() {
    let server = Leading::new(store(vec![node("n", "ready")], vec![], vec![]));
    let sup = Supervisor::new("test");
    let _lost = with_timers(&server, &sup);
    settle().await;
    server.clock.advance(Duration::from_secs(299));
    server.handle.majority_back();
    settle().await;
    server.clock.advance(Duration::from_secs(299));
    settle().await;
    assert_eq!(server.state().node("n").unwrap().status, "ready");
}

// req: spec 05 §3 (an expiry from before the loss that is not proposed yet: it is
// dropped while the majority is lost, and also once it is back)
#[tokio::test]
async fn an_expiry_is_not_proposed_without_a_majority() {
    let server = Leading::new(store(vec![node("n", "ready")], vec![], vec![]));
    let lost = Arc::new(AtomicBool::new(false));
    let judged = Arc::clone(&lost);
    server
        .handle
        .judge_majority(move || judged.load(Ordering::SeqCst));
    server.clock.advance(Duration::from_mins(5));
    server.handle.with(Leader::tick);
    let due = |write| server.handle.still_due(write);
    assert_eq!(due(missed("n")), Some(missed("n")));
    assert!(format!("{:?}", server.handle).contains("Judge"));
    lost.store(true, Ordering::SeqCst);
    assert_eq!(due(missed("n")), None);
    let other = Write::ReconcileSummaries;
    assert_eq!(due(other.clone()), Some(other));
    server.handle.majority_back();
    lost.store(false, Ordering::SeqCst);
    assert_eq!(due(missed("n")), None, "the timers have not started over");
    server.handle.with(|l| l.restart_timers(&server.state()));
    assert!(!server.handle.with(|l| l.still_due(missed("n")).is_some()));
}

// req: spec 05 §3 (the evaluation of a node's change moves the status of a job
// that waited for nothing; a job that has its status and summary is not written)
#[test]
fn a_nodes_change_moves_a_waiting_jobs_status() {
    let jobs = vec![
        Job {
            status: "dead".into(),
            ..job("ended", "system", 0)
        },
        Job {
            status: "running".into(),
            ..job("runs", "system", 0)
        },
    ];
    let allocs = vec![alloc("a", "runs", "n", "running")];
    let mut store = store(vec![node("n", "down")], jobs, allocs);
    write(&mut store, Write::ReconcileSummaries).unwrap();
    let before = store.snapshot();
    let applied = write(&mut store, status_of("n", SECRET, "ready")).unwrap();
    assert_eq!(evaluated(&applied), ["ended", "runs"]);
    let moved = applied.jobs.iter().map(|j| (&*j.id, &*j.status));
    assert_eq!(moved.collect::<Vec<_>>(), [("ended", "pending")]);
    let after = store.snapshot();
    let of = |s: &Snapshot| {
        (
            s.job("default", "runs").cloned(),
            s.job_summary("default", "runs").cloned(),
        )
    };
    assert_eq!(of(&before), of(&after));
}

// req: spec 05 §3, RFT-002 (in the log of an earlier build the end of `lost_after`
// means a node that is disconnected: one that is back stays as it is)
#[test]
fn the_end_of_lost_after_is_void_for_a_node_that_is_back() {
    let mut store = store(vec![node("n", "ready")], vec![], vec![]);
    let lost = vec![Expired::LostAfter("n".into())];
    let applied = write(&mut store, old(expired(lost.clone()))).unwrap();
    assert_eq!(applied, Applied::default());
    // As the oldest logs have it.
    let applied = write(&mut store, Write::Expired(lost)).unwrap();
    assert_eq!(applied.nodes[0].status, "down");
}

// req: spec 05 §3 (as recorded, `late`: a node stays `disconnected` as long as an
// allocation waits, misses one heartbeat after the other, and is `down` with the
// first one after the time is over; no busy loop: one write for each)
#[tokio::test]
async fn a_node_that_stays_away_is_down_in_the_end() {
    let jobs = vec![job("web", "service", 60)];
    let allocs = vec![Allocation {
        create_index: 1,
        ..alloc("a", "web", "n", "running")
    }];
    let server = Leading::new(store(vec![node("n", "ready")], jobs, allocs));
    let sup = Supervisor::new("test");
    let _lost = with_timers(&server, &sup);
    settle().await;
    server.handle.with(|l| l.node_heartbeat("n"));
    let start = server.state().index();
    let mut away = None;
    for second in 0..200 {
        server.clock.advance(Duration::from_secs(1));
        settle().await;
        let state = server.state();
        let status = &*state.node("n").unwrap().status;
        if status == "disconnected" && away.is_none() {
            away = Some(second);
            server.work(async || ()).await;
            assert_eq!(server.state().alloc("a").unwrap().client_status, "unknown");
        }
        if status == "down" {
            let passed = second - away.unwrap();
            assert!((60..=90).contains(&passed), "{passed}");
            let writes = server.state().index() - start;
            assert!(writes < 15, "{writes}");
            return;
        }
    }
    panic!("never down");
}

/// The registration of [`job`] `id` whose task takes `cpu` of a node's 1000. Its
/// allocations that fail are replaced once, at once.
fn registered(id: &str, kind: &str, cpu: i64) -> Write {
    let mut job = job(id, kind, 0);
    let group = &mut job.task_groups.as_mut().unwrap()[0];
    group.reschedule_policy = Some(Box::new(ReschedulePolicy {
        attempts: 1,
        interval: 3_600_000_000_000,
        ..ReschedulePolicy::default()
    }));
    let task = &mut group.tasks.as_mut().unwrap()[0];
    task.resources.as_mut().unwrap().cpu = cpu;
    Write::Register {
        job: Box::new(job),
        eval_id: Some(format!("eval-{id}")),
        submission: Submission::Carried,
    }
}

impl Leading {
    /// The client of node `n` reports that the allocation of `job` has `status`.
    async fn reports(&self, job: &str, status: &str) {
        let state = self.state();
        let alloc = state.allocs().find(|a| a.job_id == job).unwrap();
        let update = ClientUpdate {
            id: alloc.id.clone(),
            client_status: status.into(),
            ..ClientUpdate::default()
        };
        self.write(Write::ClientUpdates {
            node_id: "n".into(),
            updates: vec![update],
            seed: "seed".into(),
            derived: true,
            progress: true,
            away: true,
        })
        .await;
    }

    /// The jobs with an allocation, one for each, sorted.
    fn placed(&self) -> Vec<String> {
        let state = self.state();
        let mut jobs: Vec<_> = state.allocs().map(|a| a.job_id.clone()).collect();
        jobs.sort();
        jobs
    }

    /// Whether no evaluation is there to run.
    async fn is_idle(&self) -> bool {
        settle().await;
        let next = self.handle.dequeue(&["service", "batch"], Duration::ZERO);
        next.await.is_none()
    }
}

// req: SCH-001 (an allocation that ends on its client, or is stopped, makes room
// for a job that waits; of two that wait the one that finds none waits on, and its
// evaluation frees no room itself, so that it does not run again and again)
#[tokio::test]
async fn a_waiting_job_takes_the_room_that_is_freed() {
    let server = Leading::new(store(vec![node("n", "ready")], vec![], vec![]));
    server.run();
    for id in ["first", "second", "third"] {
        server.write(registered(id, "service", 800)).await;
        server.work(async || ()).await;
    }
    assert_eq!(server.placed(), ["first"], "no room for the others");
    assert!(server.is_idle().await);

    server.reports("first", "running").await;
    assert!(server.is_idle().await, "it still has its room");
    server.reports("first", "complete").await;
    for _ in 0..2 {
        server.work(async || ()).await;
    }
    // The first runs no more: nobody asked for its replacement.
    let placed = server.placed();
    assert_eq!(placed.len(), 2, "one of those that waited: {placed:?}");
    let index = server.state().index();
    assert!(server.is_idle().await, "the other one waits on");
    assert_eq!(server.state().index(), index, "and writes nothing");

    // A stop that no client reports frees room too.
    let winner = placed.iter().find(|job| *job != "first").unwrap();
    server
        .write(Write::Deregister {
            namespace: "default".into(),
            job_id: winner.clone(),
            purge: false,
            eval_id: "stop".into(),
        })
        .await;
    for _ in 0..2 {
        server.work(async || ()).await;
    }
    assert_eq!(server.placed(), ["first", "second", "third"]);
    assert!(server.is_idle().await);
}

// req: SCH-001, spec 03 §3 (the leader changes after an allocation ended and before
// the job that waits is placed: the new one places it. A second change, with nothing
// freed since, runs nothing)
#[tokio::test]
async fn freed_room_outlives_its_leader() {
    let server = Leading::new(store(vec![node("n", "ready")], vec![], vec![]));
    server.run();
    for id in ["first", "second", "third"] {
        server.write(registered(id, "service", 800)).await;
        server.work(async || ()).await;
    }
    server.reports("first", "complete").await;
    let changes = || server.handle.with(|l| l.establish(&server.state()));
    changes();
    for _ in 0..2 {
        server.work(async || ()).await;
    }
    let placed = server.placed();
    assert_eq!(placed.len(), 2, "one of those that waited: {placed:?}");
    assert!(server.is_idle().await);
    let index = server.state().index();
    changes();
    assert!(server.is_idle().await, "nothing was freed since");
    assert_eq!(server.state().index(), index);
}

// req: SCH-001 (as recorded: a batch allocation that fails and may be rescheduled
// is evaluated with the write of the report, and replaced; its replacement is not)
#[tokio::test]
async fn a_failed_allocation_is_replaced() {
    let server = Leading::new(store(vec![node("n", "ready")], vec![], vec![]));
    server.run();
    server.write(registered("job", "batch", 100)).await;
    server.work(async || ()).await;
    server.reports("job", "failed").await;
    server.work(async || ()).await;
    let state = server.state();
    let new = state.allocs().find(|a| !a.previous_allocation.is_empty());
    let new = new.unwrap();
    let old = state.alloc(&new.previous_allocation).unwrap();
    assert_eq!(old.client_status, "failed");
    assert_eq!(state.allocs().count(), 2);
    let update = ClientUpdate {
        id: new.id.clone(),
        client_status: "failed".into(),
        ..ClientUpdate::default()
    };
    server
        .write(Write::ClientUpdates {
            node_id: "n".into(),
            updates: vec![update],
            seed: "another seed".into(),
            derived: true,
            progress: true,
            away: true,
        })
        .await;
    assert!(server.is_idle().await);
    assert_eq!(server.state().allocs().count(), 2);
}

/// Takes the lock `id` of the variable `l`, which lapses after 21 s.
fn acquire(id: &str) -> Write {
    Write::SetVariable {
        namespace: "default".into(),
        path: "l".into(),
        items: std::collections::BTreeMap::new().into(),
        cas: None,
        op: VarOp::Acquire(VariableLock {
            id: id.into(),
            ttl: Duration::from_secs(10),
            lock_delay: Duration::from_secs(1),
        }),
    }
}

// req: VAR-001 (a leader without its majority refuses renewals: no lock lapses
// meanwhile, and after it each has its whole time again)
#[tokio::test]
async fn no_lock_lapses_while_the_majority_is_lost() {
    let server = Leading::new(store(vec![], vec![], vec![]));
    let sup = Supervisor::new("test");
    let lost = with_timers(&server, &sup);
    settle().await;
    server.write(acquire("a")).await;
    let after = async |secs| {
        server.clock.advance(Duration::from_secs(secs));
        settle().await;
        let state = server.state();
        state.variable("default", "l").unwrap().lock.is_some()
    };
    assert!(after(20).await);
    lost.store(true, Ordering::SeqCst);
    assert!(after(3600).await);
    server.handle.majority_back();
    lost.store(false, Ordering::SeqCst);
    assert!(after(0).await);
    assert!(after(20).await);
    assert!(!after(1).await);
}

/// A leader whose lock `a` has just lapsed, and the entry that clears it.
async fn lapsed() -> (Leading, Write) {
    let server = Leading::new(store(vec![], vec![], vec![]));
    server.write(acquire("a")).await;
    server.clock.advance(Duration::from_secs(21));
    server.handle.with(|l| l.tick_with(&server.state()));
    let lapses = server.handle.with(Leader::take_outbox).lapses;
    assert_eq!(lapses.len(), 1);
    (server, Write::LapseLocks(lapses))
}

impl Leading {
    /// The majority is back.
    fn restart(&self) {
        self.handle.with(|l| l.restart_timers(&self.state()));
    }

    fn renews(&self, id: &str) -> bool {
        self.handle.with(|l| l.renew_lock("default", "l", id))
    }

    fn holder(&self) -> Option<String> {
        let state = self.state();
        let lock = state.variable("default", "l").unwrap().lock.as_ref();
        lock.map(|l| l.id.clone())
    }
}

// req: VAR-001 (a lapse on its way loses the locks that are held anew: their
// holder may have renewed them since)
#[tokio::test]
async fn a_lapse_on_its_way_loses_the_locks_that_are_held() {
    let (server, entry) = lapsed().await;
    assert!(!server.renews("a"), "it has lapsed");
    server.restart();
    assert!(server.renews("a"));
    assert_eq!(server.handle.still_due(entry), None);
}

// req: VAR-001 (a lapse that is proposed when the majority goes can commit when
// it is back: until then its holder is told that the lock is gone)
#[tokio::test]
async fn a_proposed_lapse_is_not_renewed() {
    let (server, entry) = lapsed().await;
    assert_eq!(server.handle.still_due(entry.clone()), Some(entry.clone()));
    server.restart();
    assert!(!server.renews("a"));
    server.write(entry).await;
    assert_eq!(server.holder(), None);
    server.write(acquire("a")).await;
    server.restart();
    assert!(server.renews("a"), "taken anew with the same ID");
}

// req: VAR-001 (of lapses in several entries only the one under way counts as
// proposed: a lock of a later one that is held anew meanwhile is not cleared)
#[tokio::test]
async fn a_lapse_in_a_later_entry_is_looked_at_by_itself() {
    let (server, first) = lapsed().await;
    let Write::LapseLocks(lapses) = &first else {
        panic!("not a lapse");
    };
    let mut second = lapses.clone();
    second[0].path = "m".into();
    let Write::SetVariable {
        namespace,
        items,
        cas,
        op,
        ..
    } = acquire("a")
    else {
        panic!("not a variable");
    };
    let path = "m".into();
    let (index, _) = server
        .log
        .write(Write::SetVariable {
            namespace,
            path,
            items,
            cas,
            op,
        })
        .await
        .unwrap();
    second[0].modify_index = index;
    server.clock.advance(Duration::from_secs(21));
    server.handle.with(|l| l.tick_with(&server.state()));
    server.handle.with(Leader::take_outbox);
    let second = Write::LapseLocks(second);
    let renews = |path| server.handle.with(|l| l.renew_lock("default", path, "a"));

    assert!(server.handle.still_due(first.clone()).is_some());
    // The majority went and came back while the first one is under way.
    server.restart();
    assert!(!renews("l"), "it can commit still");
    assert!(renews("m"));
    server.write(first.clone()).await;
    assert_eq!(server.handle.still_due(second.clone()), None);

    // Without that the second one is proposed, and the first one is done.
    server.clock.advance(Duration::from_secs(21));
    server.handle.with(|l| l.tick_with(&server.state()));
    assert!(server.handle.still_due(second.clone()).is_some());
    server.write(second).await;
    server.write(acquire("a")).await;
    server.restart();
    assert!(renews("l"), "taken anew");
    assert!(!renews("m"), "cleared");
}

// req: VAR-001 (a lapse that waits behind another write until its leader lost its
// lead is not proposed: it would clear a lock that has its time again)
#[tokio::test]
async fn a_lapse_is_not_proposed_without_the_lead() {
    let (server, entry) = lapsed().await;
    server.handle.with(Leader::revoke);
    assert_eq!(server.handle.still_due(entry), None);
    server.handle.with(|l| l.establish(&server.state()));
    assert!(server.renews("a"));
}

// req: VAR-001 (a proposed lapse whose leader lost its lead may never commit: a
// server that leads and still has the lock gives it its time again)
#[tokio::test]
async fn a_lapse_that_never_commits_leaves_the_lock_its_timer() {
    let (server, entry) = lapsed().await;
    assert!(server.handle.still_due(entry.clone()).is_some());
    server.handle.with(|l| l.establish(&server.state()));
    assert!(server.renews("a"));
    server.clock.advance(Duration::from_secs(21));
    server.handle.with(|l| l.tick_with(&server.state()));
    let lapses = server.handle.with(Leader::take_outbox).lapses;
    assert_eq!(Write::LapseLocks(lapses), entry);
}

// req: VAR-001 (a lock that was written or taken anew while the lapse of the
// one before is proposed has its own time)
#[tokio::test]
async fn a_proposed_lapse_is_not_that_of_a_later_lock() {
    let op = |op| match acquire("a") {
        Write::SetVariable {
            namespace,
            path,
            items,
            cas,
            ..
        } => Write::SetVariable {
            namespace,
            path,
            items,
            cas,
            op,
        },
        other => other,
    };
    let written = vec![op(VarOp::Set {
        lock: Some("a".into()),
    })];
    let taken = vec![op(VarOp::Release { id: "a".into() }), acquire("b")];
    for (writes, holder) in [(written, "a"), (taken, "b")] {
        let (server, entry) = lapsed().await;
        assert!(server.handle.still_due(entry.clone()).is_some());
        for write in writes {
            server.write(write).await;
        }
        server.restart();
        assert!(server.renews(holder), "{holder}");
        server.write(entry).await;
        assert_eq!(server.holder().as_deref(), Some(holder));
    }
}
