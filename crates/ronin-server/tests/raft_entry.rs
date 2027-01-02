//! Raft log entries: every write round-trips, kinds are fixed (spec 05 §2,
//! FSM-1, FSM-2; ADR-0017).

#![allow(clippy::unwrap_used, clippy::expect_used)] // test-only

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use indexmap::IndexMap;
use jiff::Timestamp;
use ronin_server::applier::{PlanResult, Ticket};
use ronin_server::commit::{
    ClientHealth, ClientUpdate, Submission, VarOp, VersionRef, Write, apply,
};
use ronin_server::dispatch::DispatchRequest;
use ronin_server::eval_writes::EvalWrites;
use ronin_server::plan_request::PlanRequest;
use ronin_server::raft::{
    ArchiveBuf, ArchiveId, Entry, GROUP_KIND, Proposal, RESTORE_KIND, decode, encode,
};
use ronin_server::variables::LockLapse;
use ronin_server::{
    AllocHealth, DeploymentUpdate, DeploymentWrites, DrainCompletion, DrainWrites, Expired, GcPlan,
    JobTarget, Launch, Promotion, Target,
};
use ronin_state::{StateExt as _, StateStore};
use ronin_structs::autopilot::AutopilotConfig;
use ronin_structs::go::{GoTime, Opaque};
use ronin_structs::variable::{Items, VariableLock};
use ronin_structs::{
    AllocNetworkStatus, Allocation, Deployment, DeploymentState, DrainSpec, DrainStrategy,
    Evaluation, Job, JobSubmission, Namespace, Node, NodePool, SchedulerConfiguration, Task,
    TaskEvent, TaskGroup, TaskState,
};

fn job() -> Job {
    Job {
        id: "web".into(),
        namespace: "default".into(),
        r#type: "service".into(),
        priority: 50,
        version: 3,
        ..Default::default()
    }
}

fn eval(id: &str) -> Evaluation {
    Evaluation {
        id: id.into(),
        namespace: "default".into(),
        job_id: "web".into(),
        status: "pending".into(),
        priority: 50,
        create_index: 4,
        ..Default::default()
    }
}

fn alloc(id: &str) -> Allocation {
    Allocation {
        id: id.into(),
        namespace: "default".into(),
        job_id: "web".into(),
        node_id: "n1".into(),
        desired_status: "run".into(),
        job: Some(Arc::new(job())),
        ..Default::default()
    }
}

/// A draining node. `Drain` is JSON-only, so an entry does not carry it:
/// the apply sets it from `DrainStrategy`.
fn draining_node(drain: bool) -> Node {
    Node {
        id: s("n1"),
        name: s("node-1"),
        status: s("ready"),
        node_pool: s("default"),
        drain,
        drain_strategy: Some(Box::new(DrainStrategy {
            deadline: 60,
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn at(secs: i64) -> Timestamp {
    Timestamp::new(secs, 123).unwrap()
}

fn s(text: &str) -> String {
    text.to_owned()
}

/// One write of every variant, in declaration order, with non-default
/// fields.
#[allow(clippy::too_many_lines)] // one literal per variant
fn every_write() -> Vec<Write> {
    vec![
        Write::Plan(
            Ticket(9),
            PlanResult {
                committed: PlanRequest {
                    eval_id: s("e1"),
                    eval_token: s("t"),
                    priority: 50,
                    job: Some(Arc::new(job())),
                    all_at_once: true,
                    snapshot_index: 7,
                    upsert: IndexMap::from([(s("n1"), vec![alloc("a1")])]),
                    stop: IndexMap::from([(s("n2"), vec![alloc("a2")])]),
                    deployment: Some(Deployment {
                        id: s("d1"),
                        job_id: s("web"),
                        ..Default::default()
                    }),
                    cancel_deployment: Some(s("d0")),
                    evals: vec![eval("e2")],
                },
                rejected: vec![(s("n3"), s("node is not ready"))],
                refresh_index: Some(8),
                derived: true,
                away: true,
                checked: true,
            },
        ),
        Write::Evals(
            Ticket(10),
            EvalWrites {
                update: Some(eval("e1")),
                create: vec![eval("e2")],
            },
        ),
        Write::Cancel(vec![Arc::new(eval("e3"))]),
        Write::Failed(vec![Arc::new(eval("e4"))]),
        Write::Expired(vec![Expired::Missed(s("n1")), Expired::LostAfter(s("n2"))]),
        Write::Drain(DrainWrites {
            migrate: vec![s("a1")],
            evals: vec![Arc::new(eval("e5"))],
            complete: vec![DrainCompletion {
                node_id: s("n1"),
                started_at: GoTime::from_unix(1_767_225_600, 5),
                deadline_reached: true,
            }],
        }),
        Write::Launches(vec![(
            Launch {
                child: Arc::new(job()),
                launch_time: at(1_767_225_600),
                forced: false,
            },
            s("e6"),
        )]),
        Write::Forced {
            launch: Launch {
                child: Arc::new(job()),
                launch_time: at(1_767_225_601),
                forced: true,
            },
            eval_id: s("e7"),
        },
        Write::Gc(GcPlan {
            jobs: vec![JobTarget {
                namespace: s("default"),
                id: s("old"),
                modify_index: 3,
            }],
            evals: vec![Target {
                id: s("e8"),
                modify_index: 4,
            }],
            allocs: vec![Target {
                id: s("a3"),
                modify_index: 5,
            }],
            deployments: vec![Target {
                id: s("d2"),
                modify_index: 6,
            }],
            nodes: vec![Target {
                id: s("n4"),
                modify_index: 7,
            }],
        }),
        Write::Deployments(DeploymentWrites {
            updates: vec![DeploymentUpdate {
                id: s("d1"),
                modify_index: 8,
                status: s("running"),
                status_description: s("Deployment is running"),
                promote: vec![Promotion {
                    group: s("g"),
                    require_progress_by: Some(at(1_767_225_602)),
                }],
                restarted: vec![Promotion {
                    group: s("h"),
                    require_progress_by: None,
                }],
                revert_to: Some(2),
                stable: true,
                unless_ended: true,
                evaluation: s("e9"),
                seen_version: Some(3),
                canaries: true,
            }],
            alloc_health: vec![AllocHealth {
                alloc_id: s("a1"),
                healthy: true,
                at: at(1_767_225_603),
            }],
            reschedule: IndexMap::from([(s("d1"), vec![s("a2")])]),
            evals: vec![Arc::new(eval("e9"))],
            derived: true,
            progress: true,
        }),
        Write::Register {
            job: Box::new(job()),
            eval_id: Some(s("e10")),
            submission: Submission::Sent(Box::new(JobSubmission {
                source: s("{}"),
                format: s("json"),
                variable_flags: Some(IndexMap::from([(s("k"), s("v"))])),
                ..Default::default()
            })),
        },
        Write::UpsertNode(Box::new(draining_node(false))),
        Write::Deregister {
            namespace: s("default"),
            job_id: s("web"),
            purge: true,
            eval_id: s("e11"),
        },
        Write::UpsertNamespace(Box::new(Namespace {
            name: s("prod"),
            description: s("production"),
            ..Default::default()
        })),
        Write::SetVariable {
            namespace: s("default"),
            path: s("app/db"),
            items: Items::from(BTreeMap::from([(s("password"), s("secret"))])),
            cas: Some(0),
            op: VarOp::Acquire(VariableLock {
                id: s("l1"),
                ttl: Duration::from_millis(15_500),
                lock_delay: Duration::from_nanos(1),
            }),
        },
        Write::SchedulerConfig {
            config: Box::new(SchedulerConfiguration {
                memory_oversubscription_enabled: true,
                node_limit_for_feasibility_checks: 100,
                modify_index: 4,
                ..Default::default()
            }),
            cas: Some(4),
        },
        Write::AutopilotConfig {
            config: Box::new(AutopilotConfig {
                last_contact_threshold: -1_500_000_001,
                min_quorum: 3,
                ..AutopilotConfig::default()
            }),
            cas: None,
        },
        Write::LapseLocks(vec![LockLapse {
            namespace: s("default"),
            path: s("app/db"),
            id: s("l1"),
            modify_index: 12,
        }]),
        Write::DeleteVariable {
            namespace: s("default"),
            path: s("app/db"),
            cas: Some(13),
        },
        Write::DeleteNamespace {
            name: s("prod"),
            region: s("global"),
        },
        Write::UpsertNodePool(Box::new(NodePool {
            name: s("gpu"),
            description: s("GPUs"),
            meta: Some(IndexMap::from([(s("k"), s("v"))])),
            ..Default::default()
        })),
        Write::DeleteNodePool {
            name: s("gpu"),
            region: s("global"),
        },
        Write::NodeDrain {
            node_id: s("n1"),
            strategy: Some(DrainSpec {
                deadline: 3_600_000_000_000,
                ignore_system_jobs: true,
            }),
            mark_eligible: true,
            meta: Some(IndexMap::from([(s("message"), s("drain"))])),
            seed: Some(s("seed")),
        },
        Write::NodePurge {
            node_id: s("n1"),
            seed: Some(s("seed")),
        },
        Write::Evaluations(vec![Arc::new(eval("e12"))]),
        Write::Eligibility {
            node_id: s("n1"),
            eligibility: s("ineligible"),
            seed: Some(s("seed")),
        },
        Write::StopAlloc {
            alloc_id: s("a1"),
            eval_id: s("e13"),
        },
        Write::Evaluate {
            namespace: s("default"),
            job_id: s("web"),
            eval_id: s("e14"),
            force_reschedule: true,
        },
        Write::Revert {
            namespace: s("default"),
            job_id: s("web"),
            target: VersionRef::Tag(s("golden")),
            enforce_prior: Some(3),
            eval_id: s("e15"),
        },
        Write::Scale {
            namespace: s("default"),
            job_id: s("web"),
            group: s("g"),
            count: -1,
            enforce_index: Some(20),
        },
        Write::ScalingEval {
            namespace: s("default"),
            job_id: s("web"),
            eval_id: s("e16"),
        },
        Write::ScalingEvent {
            namespace: s("default"),
            job_id: s("web"),
        },
        Write::Dispatch {
            namespace: s("default"),
            parent_id: s("batch"),
            request: DispatchRequest {
                payload: vec![0, 1, 0xff],
                meta: BTreeMap::from([(s("k"), s("v"))]),
                id_prefix_template: s("p"),
                idempotency_token: s("tok"),
            },
            now_unix: 1_767_225_600,
            suffix: s("abcd1234"),
            eval_id: s("e17"),
        },
        Write::ReconcileSummaries,
        Write::DeleteEvals {
            ids: vec![s("e1"), s("e2")],
            by_filter: true,
        },
        Write::Stability {
            namespace: s("default"),
            job_id: s("web"),
            version: 2,
            stable: true,
        },
        Write::PlanJobOnce(Ticket(11), PlanResult::default()),
        Write::RegisterNode {
            node: Box::new(Node {
                secret_id: "made up".into(),
                ..draining_node(false)
            }),
            create_pool: true,
            seed: Some(s("seed")),
            signing_key_id: "k1".into(),
            away: true,
            recorded: true,
        },
        Write::NodesExpired {
            expired: vec![Expired::Missed(s("n1")), Expired::LostAfter(s("n2"))],
            seed: s("seed"),
            away: true,
            recorded: true,
        },
        Write::NodeStatus {
            node_id: s("n1"),
            secret: "made up".into(),
            status: s("ready"),
            seed: s("seed"),
            signing_key_id: "k1".into(),
            away: true,
            recorded: true,
        },
        Write::ClientUpdates {
            node_id: s("n1"),
            updates: vec![ClientUpdate {
                id: s("a1"),
                client_status: s("failed"),
                client_description: s("Failed tasks"),
                task_states: Some(IndexMap::from([(
                    s("t"),
                    Some(TaskState {
                        state: s("dead"),
                        failed: true,
                        finished_at: GoTime::from_unix(1_767_225_600, 5),
                        events: Some(vec![TaskEvent {
                            r#type: s("Terminated"),
                            exit_code: 1,
                            ..Default::default()
                        }]),
                        ..Default::default()
                    }),
                )])),
                network_status: Some(Box::new(AllocNetworkStatus {
                    address: s("127.0.0.1"),
                    ..Default::default()
                })),
                health: Some(ClientHealth {
                    healthy: false,
                    timestamp: GoTime::from_unix(1_767_225_600, 6),
                }),
            }],
            seed: s("seed"),
            derived: true,
            progress: true,
            away: true,
        },
        Write::SigningKey(KEY.to_vec().into()),
    ]
}

/// What stands for a private key.
const KEY: &[u8] = b"a private key";

/// Asserts that `text` has [`KEY`] in no form: not as it is, nor as numbers, in
/// hex or in base64.
fn assert_hidden(text: &str) {
    for form in [
        "private",
        "97, 32, 112",
        "61, 20, 70",
        "0x61",
        "612070",
        "YSBwcml2",
    ] {
        assert!(!text.contains(form), "{form} in {text}");
    }
}

// req: SEC-004, FSM-2 (ADR-0018: what prints a write, an entry, a state or why
// an entry is refused does not show the signing key)
#[test]
fn a_signing_key_is_printed_nowhere() {
    let write = Write::SigningKey(KEY.to_vec().into());
    assert_hidden(&format!("{write:?} {write:#?}"));
    let entry = encode(&write, 7, None).unwrap();
    assert!(entry.payload.windows(KEY.len()).any(|w| w == KEY));
    let shown = format!("{entry:?}");
    assert!(shown.starts_with("Entry { kind: 44, "), "{shown}");
    assert_hidden(&format!("{shown} {entry:#?}"));
    let mut store = StateStore::new();
    let mut txn = store.next_txn();
    apply(&mut txn, write, 7).unwrap();
    let state = txn.commit();
    assert_eq!(state.signing_key().unwrap().as_bytes(), KEY);
    assert_hidden(&format!("{state:?} {state:#?}"));
    let mut saved = Vec::new();
    state.write_raft_snapshot(&mut saved).unwrap();
    let decoded = StateStore::decode_snapshot(&saved).unwrap();
    assert_hidden(&format!("{decoded:?}"));
    let shown = format!("ArchiveBuf({} bytes)", saved.len());
    assert_eq!(format!("{:?}", ArchiveBuf::from(saved)), shown);

    let damaged = |payload: Vec<u8>| {
        let err = decode(&Entry {
            payload,
            ..entry.clone()
        });
        let err = err.unwrap_err();
        assert_hidden(&format!("{err} {err:?}"));
    };
    let text = String::from_utf8(KEY.to_vec()).unwrap();
    for other in ["Cancel", &text] {
        damaged(kiyome_codec::to_vec(&IndexMap::from([(other, &text)])).unwrap());
    }
    damaged(kiyome_codec::to_vec(&IndexMap::from([("SigningKey", [&text])])).unwrap());
    damaged(kiyome_codec::to_vec(&text).unwrap());
    damaged([entry.payload.as_slice(), KEY].concat());
    for len in 0..entry.payload.len() {
        damaged(entry.payload[..len].to_vec());
    }
}

// req: FSM-1 (an entry of kind 40 from before its seed is still read, and has
// none)
#[test]
fn a_registration_without_a_seed_is_read() {
    #[derive(serde::Serialize)]
    struct Before {
        node: Node,
        create_pool: bool,
        evals: Vec<Evaluation>,
    }
    let node = draining_node(false);
    let before = Before {
        node: node.clone(),
        create_pool: true,
        evals: vec![],
    };
    let mut entry = encode(&Write::ReconcileSummaries, 7, None).unwrap();
    entry.kind = 40;
    let named = IndexMap::from([("RegisterNode", before)]);
    entry.payload = kiyome_codec::to_vec(&named).unwrap();
    let want = Write::RegisterNode {
        node: Box::new(node),
        create_pool: true,
        seed: None,
        signing_key_id: String::new(),
        away: false,
        recorded: false,
    };
    assert_eq!(decode(&entry).unwrap(), Some(want));
}

// req: FSM-1, RFT-002 (an entry of an earlier build that purges a node, drains it or sets
// its eligibility has no seed, and so makes no evaluations)
#[test]
fn an_old_change_of_a_node_has_no_seed() {
    let drain = |seed| Write::NodeDrain {
        node_id: s("n1"),
        strategy: None,
        mark_eligible: true,
        meta: None,
        seed,
    };
    let purge = |seed| Write::NodePurge {
        node_id: s("n1"),
        seed,
    };
    let route = |seed| Write::Eligibility {
        node_id: s("n1"),
        eligibility: s("eligible"),
        seed,
    };
    for (new, want) in [
        (drain(Some(s("1"))), drain(None)),
        (purge(Some(s("1"))), purge(None)),
        (route(Some(s("1"))), route(None)),
    ] {
        assert_eq!(without(&new, &["seed"]), want);
    }
}

/// The field that says that an entry has the meaning of this build, and what came with it.
const NEW_FIELDS: [&str; 10] = [
    "derived",
    "away",
    "recorded",
    "unless_ended",
    "evaluation",
    "reschedule",
    "checked",
    "progress",
    "seen_version",
    "canaries",
];

/// `write` as an earlier build wrote it: without [`NEW_FIELDS`].
fn of_an_earlier_build(write: &Write) -> Write {
    without(write, &NEW_FIELDS)
}

/// `write` from an entry without the `fields`.
fn without(write: &Write, fields: &[&str]) -> Write {
    fn strip(value: Opaque, new: &[Vec<u8>]) -> Opaque {
        match value {
            Opaque::Map(fields) => Opaque::Map(
                fields
                    .into_iter()
                    .filter(|(name, _)| !new.contains(&kiyome_codec::to_vec(name).unwrap()))
                    .map(|(name, value)| (name, strip(value, new)))
                    .collect(),
            ),
            Opaque::Array(items) => {
                Opaque::Array(items.into_iter().map(|i| strip(i, new)).collect())
            }
            other => other,
        }
    }
    let mut entry = encode(write, 7, None).unwrap();
    let new: Vec<_> = fields
        .iter()
        .map(|f| kiyome_codec::to_vec(f).unwrap())
        .collect();
    let payload = strip(kiyome_codec::from_slice(&entry.payload).unwrap(), &new);
    let stripped = kiyome_codec::to_vec(&payload).unwrap();
    assert!(stripped.len() < entry.payload.len(), "{write:?}");
    entry.payload = stripped;
    decode(&entry).unwrap().unwrap()
}

// req: FSM-1, RFT-002 (the log of a build that did not count allocations in their
// deployment is replayed as it was applied: the change that ends a deployment, decided
// at the index that the deployment had then, is not late)
#[test]
fn the_log_of_a_build_without_counts_ends_its_deployments() {
    let version = |version, stable, priority| Job {
        version,
        stable,
        priority,
        ..job()
    };
    let placed = Allocation {
        task_group: s("g"),
        deployment_id: s("d1"),
        deployment_status: Some(Box::default()),
        create_index: 0,
        ..alloc("a1")
    };
    let group = DeploymentState {
        progress_deadline: 600,
        ..DeploymentState::default()
    };
    let group = (s("g"), Some(group));
    let plan = PlanRequest {
        upsert: IndexMap::from([(s("n1"), vec![placed])]),
        deployment: Some(Deployment {
            id: s("d1"),
            namespace: s("default"),
            job_id: s("web"),
            job_version: 1,
            status: s("running"),
            task_groups: Some(IndexMap::from([group.clone()])),
            ..Deployment::default()
        }),
        ..PlanRequest::default()
    };
    let plan = PlanResult {
        committed: plan,
        derived: true,
        checked: true,
        ..PlanResult::default()
    };
    let report = |healthy| Write::ClientUpdates {
        node_id: s("n1"),
        updates: vec![ClientUpdate {
            id: s("a1"),
            client_status: s("running"),
            health: Some(ClientHealth {
                healthy,
                timestamp: GoTime::from_unix(77, 0),
            }),
            ..ClientUpdate::default()
        }],
        seed: s("seed"),
        derived: true,
        progress: true,
        away: true,
    };
    for (healthy, status) in [(true, "successful"), (false, "failed")] {
        let ends = Write::Deployments(DeploymentWrites {
            updates: vec![DeploymentUpdate {
                id: s("d1"),
                modify_index: 4,
                status: s(status),
                stable: healthy,
                revert_to: (!healthy).then_some(0),
                // That one is refused only with the field.
                seen_version: Some(0),
                ..DeploymentUpdate::default()
            }],
            derived: true,
            ..DeploymentWrites::default()
        });
        for kind in [Write::Plan, Write::PlanJobOnce] {
            let mut store = StateStore::new();
            let mut txn = store.txn(3).unwrap();
            txn.upsert_node(draining_node(false));
            for job in [version(0, true, 40), version(1, false, 41)] {
                txn.upsert_job_version(job.clone());
                txn.upsert_job(job);
            }
            txn.commit();
            let placed = kind(Ticket(1), plan.clone());
            for write in [placed, report(healthy), ends.clone()] {
                let mut txn = store.next_txn();
                apply(&mut txn, of_an_earlier_build(&write), 7).unwrap();
                txn.commit();
            }
            let state = store.snapshot();
            let d = state.deployment("d1").unwrap();
            assert_eq!((d.status.as_str(), d.modify_index), (status, 6));
            let groups = d.task_groups.as_ref().unwrap();
            assert_eq!(groups["g"], group.1);
            let job = state.job("default", "web").unwrap();
            let want = if healthy {
                (1, 41, true)
            } else {
                (2, 40, false)
            };
            assert_eq!((job.version, job.priority, job.stable), want);
        }
    }
}

// req: FSM-1, RFT-002 (an entry of a build without the field marks no allocation)
#[test]
fn an_old_deployment_write_marks_nothing() {
    let write = Write::Deployments(DeploymentWrites {
        reschedule: IndexMap::from([(s("d1"), vec![s("a1")])]),
        derived: true,
        ..DeploymentWrites::default()
    });
    let Write::Deployments(old) = of_an_earlier_build(&write) else {
        panic!("another kind");
    };
    assert_eq!(old, DeploymentWrites::default());
}

// req: FSM-1, RFT-002 (a plan in the log of an earlier build writes only what it did
// there: what it replaces keeps its index, so a collection that names it is not late)
#[test]
fn an_old_plan_leaves_what_it_replaces() {
    let upsert = |allocs| PlanResult {
        committed: PlanRequest {
            upsert: IndexMap::from([(s("n1"), allocs)]),
            ..PlanRequest::default()
        },
        derived: true,
        ..PlanResult::default()
    };
    let new = Allocation {
        previous_allocation: s("failed"),
        create_index: 0,
        ..alloc("new")
    };
    let away = Allocation {
        client_status: s("unknown"),
        ..alloc("away")
    };
    let collected = Write::Gc(GcPlan {
        allocs: vec![Target {
            id: s("failed"),
            modify_index: 3,
        }],
        ..GcPlan::default()
    });
    for kind in [Write::Plan, Write::PlanJobOnce] {
        let mut store = StateStore::new();
        let mut txn = store.txn(3).unwrap();
        txn.upsert_node(draining_node(false));
        txn.upsert_job(job());
        for (id, status) in [("failed", "failed"), ("away", "running")] {
            txn.upsert_alloc(Allocation {
                client_status: s(status),
                modify_index: 3,
                ..alloc(id)
            });
        }
        txn.commit();
        let plan = kind(Ticket(1), upsert(vec![new.clone(), away.clone()]));
        let mut txn = store.next_txn();
        apply(&mut txn, of_an_earlier_build(&plan), 7).unwrap();
        txn.commit();
        let state = store.snapshot();
        let failed = state.alloc("failed").unwrap();
        assert_eq!(
            (failed.next_allocation.as_str(), failed.modify_index),
            ("", 3)
        );
        let away = state.alloc("away").unwrap();
        assert_eq!(away.client_status, "unknown");
        assert_eq!(away.client_description, "");
        let mut txn = store.next_txn();
        apply(&mut txn, collected.clone(), 7).unwrap();
        txn.commit();
        assert!(store.snapshot().alloc("failed").is_none());
    }
}

// req: FSM-2, SNAP-001 (the deepest job that a client's archive may hold is
// read again from an entry and from a snapshot with an allocation of it, which
// hold it deeper: else it would halt every server)
#[test]
fn the_deepest_archived_job_is_read_again() {
    let archived = |lists| {
        let config = (0..lists).fold(Opaque::Nil, |inner, _| Opaque::Array(vec![inner]));
        let task = Task {
            config: Some(IndexMap::from([(s("c"), config)])),
            ..Task::default()
        };
        let group = TaskGroup {
            tasks: Some(vec![task]),
            ..TaskGroup::default()
        };
        let job = Job {
            task_groups: Some(vec![group]),
            ..job()
        };
        let mut store = StateStore::new();
        let mut txn = store.next_txn();
        txn.upsert_job(job.clone());
        txn.commit();
        let mut saved = Vec::new();
        store.snapshot().write_snapshot(&mut saved).unwrap();
        let read = StateStore::decode_snapshot(&saved);
        read.map(|_| (store, job)).map_err(|e| e.to_string())
    };
    // The job, its groups, one, its tasks, one, its config.
    let too_deep = archived(200 - 6 + 1).map(|_| ()).unwrap_err();
    let why = ": nesting deeper than 200 levels";
    assert!(too_deep.ends_with(why), "{too_deep}");
    let (mut store, job) = archived(200 - 6).unwrap();
    let alloc = Allocation {
        job: Some(Arc::new(job.clone())),
        ..alloc("a1")
    };
    let committed = PlanRequest {
        job: Some(Arc::new(job)),
        upsert: IndexMap::from([(s("n1"), vec![alloc.clone()])]),
        ..PlanRequest::default()
    };
    let result = PlanResult {
        committed,
        ..PlanResult::default()
    };
    for write in [Write::Plan, Write::PlanJobOnce] {
        let write = write(Ticket(1), result.clone());
        let entry = encode(&write, 7, None).unwrap();
        assert_eq!(decode(&entry).unwrap(), Some(write));
    }
    let mut txn = store.next_txn();
    txn.upsert_alloc(alloc);
    txn.commit();
    let mut saved = Vec::new();
    store.snapshot().write_raft_snapshot(&mut saved).unwrap();
    StateStore::decode_accepted(&saved).unwrap();
}

#[test]
fn every_write_round_trips() {
    // req: FSM-1
    for w in every_write() {
        let entry = encode(&w, 7, None).unwrap();
        assert_eq!(entry.now, 7);
        assert_eq!(entry.kind, w.kind());
        assert!(!entry.ignore_unknown);
        assert_eq!(decode(&entry).unwrap(), Some(w.clone()), "{w:?}");
    }
    // The other variants of the enums inside a write.
    for (submission, op, target) in [
        (
            Submission::Carried,
            VarOp::Set { lock: Some(s("l")) },
            VersionRef::Number(4),
        ),
        (
            Submission::Discarded,
            VarOp::Release { id: s("l") },
            VersionRef::Number(0),
        ),
    ] {
        for w in [
            Write::Register {
                job: Box::new(job()),
                eval_id: None,
                submission: submission.clone(),
            },
            Write::SetVariable {
                namespace: s("default"),
                path: s("p"),
                items: Items::default(),
                cas: None,
                op: op.clone(),
            },
            Write::Revert {
                namespace: s("default"),
                job_id: s("web"),
                target: target.clone(),
                enforce_prior: None,
                eval_id: s("e"),
            },
        ] {
            let entry = encode(&w, 7, Some(Proposal { node: 1, seq: 2 })).unwrap();
            assert_eq!(decode(&entry).unwrap(), Some(w));
        }
    }
}

#[test]
fn kind_table_is_pinned() {
    // req: FSM-1
    let kinds: Vec<u8> = every_write().iter().map(Write::kind).collect();
    assert_eq!(
        kinds,
        (1..=36)
            .chain([38, 40, 41, 42, 43, 44])
            .collect::<Vec<u8>>()
    );
    // req: RFT-002 (the group entry's kind is no write's)
    assert!(!kinds.contains(&GROUP_KIND));
    // req: SNAP-001 (raft restore Q2: neither is the restore entry's)
    assert_eq!(RESTORE_KIND, 39);
    assert!(!kinds.contains(&RESTORE_KIND));
}

// req: SNAP-001, FSM-1 (raft restore Q2: what the restore entry carries)
#[test]
fn a_restore_payload_is_pinned() {
    let id = ArchiveId {
        sha256: [7; 32],
        size: 300,
    };
    let bytes = kiyome_codec::to_vec(&id).unwrap();
    let mut want = b"\x82\xa6sha256\xdc\x00\x20".to_vec();
    want.extend([7; 32]);
    want.extend(b"\xa4size\xcd\x01\x2c");
    assert_eq!(bytes, want);
    assert_eq!(kiyome_codec::from_slice::<ArchiveId>(&bytes).unwrap(), id);
}

#[test]
fn entry_bytes_are_pinned() {
    // req: FSM-1
    let entry = Entry {
        kind: 1,
        ignore_unknown: false,
        now: 1,
        proposer: Some(Proposal { node: 1, seq: 2 }),
        payload: vec![0xc0],
    };
    let bytes = postcard::to_stdvec(&entry).unwrap();
    // kind, false, zigzag 1, Some, node, seq, payload length, payload.
    assert_eq!(bytes, [1, 0, 2, 1, 1, 2, 1, 0xc0]);
    assert_eq!(postcard::from_bytes::<Entry>(&bytes).unwrap(), entry);
}

fn unknown(ignore_unknown: bool) -> Entry {
    Entry {
        kind: 250,
        ignore_unknown,
        now: 1,
        proposer: None,
        payload: vec![0xc0],
    }
}

#[test]
fn unknown_kinds() {
    // req: FSM-2
    assert_eq!(decode(&unknown(true)).unwrap(), None);
    let err = decode(&unknown(false)).unwrap_err();
    assert_eq!(err.to_string(), "unknown log entry kind 250");
    // 0 is reserved: no write has it.
    let zero = Entry {
        kind: 0,
        ..unknown(false)
    };
    assert!(decode(&zero).is_err());
    let last = Entry {
        kind: 37,
        ..unknown(true)
    };
    assert_eq!(decode(&last).unwrap(), None);
}

#[test]
fn a_kind_mismatch_is_an_error() {
    // req: FSM-2
    let mut entry = encode(&Write::ReconcileSummaries, 1, None).unwrap();
    entry.kind = 36;
    let err = decode(&entry).unwrap_err();
    assert_eq!(
        err.to_string(),
        "log entry of kind 36 holds a write of kind 34"
    );
    // A known kind whose payload is no write.
    entry.payload = vec![0xc1];
    assert!(decode(&entry).is_err());
}

#[test]
fn a_draining_node_stays_draining_through_an_entry() {
    // req: FSM-1
    let entry = encode(&Write::UpsertNode(Box::new(draining_node(true))), 7, None).unwrap();
    let write = decode(&entry).unwrap().unwrap();
    let mut store = StateStore::new();
    let mut txn = store.txn(1).unwrap();
    apply(&mut txn, write, 7).unwrap();
    txn.commit();
    let state = store.snapshot();
    let node = state.node("n1").unwrap();
    assert!(node.drain);
    assert!(node.drain_strategy.is_some());
}
