//! Events from committed writes: the type each write emits, and the frames
//! and payloads of its changes (H18, plan Q112, Q113; recorded in
//! `fixtures/api/recorded/events.json`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use indexmap::IndexMap;
use ronin_server::applier::{PlanResult, Ticket};
use ronin_server::commit::{VarOp, VersionRef, Write};
use ronin_server::deployments::{DeploymentUpdate, DeploymentWrites};
use ronin_server::dispatch::DispatchRequest;
use ronin_server::drainer::DrainWrites;
use ronin_server::eval_writes::EvalWrites;
use ronin_server::events::{
    BUFFER_BYTES, Event, EventBroker, Frame, Subscription, Tag, frames, tag,
};
use ronin_server::gc::GcPlan;
use ronin_server::heartbeat::Expired;
use ronin_server::periodic::Launch;
use ronin_server::variables::LockLapse;
use ronin_state::{Change, Object};
use ronin_structs::autopilot::AutopilotConfig;
use ronin_structs::go::GoTime;
use ronin_structs::variable::{Items, Variable};
use ronin_structs::{
    Allocation, Deployment, Evaluation, Job, Node, NodePool, SchedulerConfiguration,
};
use serde_json::{Value, json};

/// The topics ronin emits.
const TOPICS: [&str; 7] = [
    "Job",
    "Evaluation",
    "Allocation",
    "Deployment",
    "Node",
    "NodePool",
    "Variable",
];

fn job() -> Job {
    Job {
        id: "j".into(),
        namespace: "default".into(),
        r#type: "service".into(),
        ..Default::default()
    }
}

fn eval(deployment: &str) -> Evaluation {
    Evaluation {
        id: "e1".into(),
        namespace: "default".into(),
        job_id: "j".into(),
        deployment_id: deployment.into(),
        status: "pending".into(),
        ..Default::default()
    }
}

fn alloc() -> Allocation {
    Allocation {
        id: "a1".into(),
        namespace: "default".into(),
        job_id: "j".into(),
        deployment_id: "d1".into(),
        node_id: "n1".into(),
        client_status: "pending".into(),
        desired_status: "run".into(),
        job: Some(Arc::new(job())),
        create_index: 4,
        modify_index: 4,
        ..Default::default()
    }
}

fn deployment() -> Deployment {
    Deployment {
        id: "d1".into(),
        namespace: "default".into(),
        job_id: "j".into(),
        status: "running".into(),
        ..Default::default()
    }
}

fn node() -> Node {
    Node {
        id: "n1".into(),
        node_pool: "default".into(),
        ..Default::default()
    }
}

fn pool() -> NodePool {
    NodePool {
        name: "p".into(),
        ..Default::default()
    }
}

fn variable() -> Variable {
    let mut v = Variable {
        namespace: "default".into(),
        path: "x".into(),
        create_index: 6,
        create_time: 11,
        modify_index: 7,
        modify_time: 12,
        ..Default::default()
    };
    v.items.insert("secret".into(), "value".into());
    v
}

fn up(object: Object) -> Change {
    Change {
        object,
        deleted: false,
    }
}

fn down(object: Object) -> Change {
    Change {
        object,
        deleted: true,
    }
}

fn register() -> Write {
    Write::Register {
        job: Box::new(job()),
        eval_id: Some("e1".into()),
        submission: ronin_server::commit::Submission::Carried,
    }
}

fn value<T: serde::Serialize>(x: &T) -> Value {
    serde_json::to_value(x).unwrap()
}

/// An event as `(Topic, Type, Key)`.
type Brief = (String, String, String);

/// Each frame's index and events.
fn shape(frames: &[Frame]) -> Vec<(u64, Vec<Brief>)> {
    frames
        .iter()
        .map(|f| {
            let v = value(f);
            let events = v["Events"]
                .as_array()
                .unwrap()
                .iter()
                .map(|e| {
                    assert_eq!(e["Index"], v["Index"], "every event has the frame's index");
                    (
                        e["Topic"].as_str().unwrap().to_owned(),
                        e["Type"].as_str().unwrap().to_owned(),
                        e["Key"].as_str().unwrap().to_owned(),
                    )
                })
                .collect();
            (v["Index"].as_u64().unwrap(), events)
        })
        .collect()
}

fn ev(topic: &str, kind: &str, key: &str) -> Brief {
    (topic.to_owned(), kind.to_owned(), key.to_owned())
}

/// The one event of frames that must hold exactly one.
fn only_event(frames: &[Frame]) -> Value {
    assert_eq!(frames.len(), 1, "{frames:?}");
    let v = value(&frames[0]);
    assert_eq!(v["Events"].as_array().unwrap().len(), 1, "{v}");
    v["Events"][0].clone()
}

// req: SEC-004 (no event carries a node's secret, nor does a buffered frame
// that a panic or a log line could print)
#[test]
fn a_nodes_event_has_no_secret() {
    let secret = Node {
        secret_id: "5ec2e700-0000-4000-8000-00000000beef".into(),
        ..node()
    };
    let write = Write::UpsertNode(Box::new(secret.clone()));
    let frames = frames(&tag(&write), 9, &[up(Object::Node(Arc::new(secret)))]);
    assert_eq!(
        only_event(&frames)["Payload"],
        json!({"Node": value(&node())})
    );
    assert!(!format!("{frames:?}").contains("<secret>"), "{frames:?}");
}

// req: API-007 (a registration is the job's frame, then the evaluation's,
// at one index; recorded `from-register`)
#[test]
fn register_splits_job_and_evaluation() {
    let changes = [
        up(Object::Job(Arc::new(job()))),
        up(Object::Eval(Arc::new(eval("")))),
    ];
    let got = frames(&tag(&register()), 2, &changes);
    assert_eq!(
        shape(&got),
        [
            (2, vec![ev("Job", "JobRegistered", "j")]),
            (2, vec![ev("Evaluation", "JobRegistered", "e1")]),
        ]
    );
    // A periodic or parameterized parent has no evaluation: the job's
    // frame only.
    let got = frames(&tag(&register()), 3, &changes[..1]);
    assert_eq!(shape(&got), [(3, vec![ev("Job", "JobRegistered", "j")])]);
    // An evaluation only (no job written): its frame only.
    let got = frames(&tag(&register()), 4, &changes[1..]);
    assert_eq!(
        shape(&got),
        [(4, vec![ev("Evaluation", "JobRegistered", "e1")])]
    );
    assert!(frames(&tag(&register()), 5, &[]).is_empty(), "no changes");
}

// req: API-007 (a purge's job event carries `Deleted: true` and the job
// before the purge; recorded `from-stop`)
#[test]
fn a_purge_marks_the_job_deleted() {
    let purge = Write::Deregister {
        namespace: "default".into(),
        job_id: "j".into(),
        purge: true,
        eval_id: "e1".into(),
    };
    let changes = [
        down(Object::Job(Arc::new(job()))),
        up(Object::Eval(Arc::new(eval("")))),
    ];
    let got = frames(&tag(&purge), 30, &changes);
    assert_eq!(
        shape(&got),
        [
            (30, vec![ev("Job", "JobDeregistered", "j")]),
            (30, vec![ev("Evaluation", "JobDeregistered", "e1")]),
        ]
    );
    let payload = value(&got[0])["Events"][0]["Payload"].clone();
    assert_eq!(payload, json!({"Deleted": true, "Job": value(&job())}));
    let text = serde_json::to_string(&got[0]).unwrap();
    assert!(
        text.contains(&format!(
            r#""Payload":{{"Deleted":true,"Job":{}}}"#,
            serde_json::to_string(&job()).unwrap()
        )),
        "{text}"
    );
    // A stop writes the job: no `Deleted` key.
    let got = frames(&tag(&purge), 31, &[up(Object::Job(Arc::new(job())))]);
    assert_eq!(only_event(&got)["Payload"], json!({"Job": value(&job())}));
}

// req: API-007 (an applied plan is one frame of `PlanResult` events, in the
// order of their first write; recorded `from-register`)
#[test]
fn plan_result_in_one_frame() {
    let write = Write::Plan(Ticket(1), PlanResult::default());
    let changes = [
        up(Object::Eval(Arc::new(eval("")))),
        up(Object::Deployment(Arc::new(deployment()))),
        up(Object::Alloc(Arc::new(alloc()))),
        up(Object::Job(Arc::new(job()))),
    ];
    let got = frames(&tag(&write), 13, &changes);
    assert_eq!(
        shape(&got),
        [(
            13,
            vec![
                ev("Evaluation", "PlanResult", "e1"),
                ev("Deployment", "PlanResult", "d1"),
                ev("Allocation", "PlanResult", "a1"),
                ev("Job", "PlanResult", "j"),
            ]
        )]
    );
    let v = value(&got[0]);
    assert_eq!(
        v["Events"][0]["Payload"],
        json!({"Evaluation": value(&eval(""))})
    );
    assert_eq!(
        v["Events"][1]["Payload"],
        json!({"Deployment": value(&deployment())})
    );
    assert_eq!(v["Events"][3]["Payload"], json!({"Job": value(&job())}));
}

// req: API-007 (an allocation's payload is its API form without `Job`)
#[test]
fn allocation_payload_has_no_job() {
    let write = Write::Plan(Ticket(1), PlanResult::default());
    let a = alloc();
    let got = frames(&tag(&write), 4, &[up(Object::Alloc(Arc::new(a.clone())))]);
    let payload = only_event(&got)["Payload"].clone();
    let mut api = value(&a);
    assert!(api.get("Job").is_some(), "the API form has the job");
    api.as_object_mut().unwrap().remove("Job");
    assert_eq!(payload, json!({ "Allocation": api }));
    // Key for key and in order: the API form of the allocation without
    // its job.
    let bare = Allocation {
        job: None,
        ..a.clone()
    };
    let text = serde_json::to_string(&got[0]).unwrap();
    assert!(
        text.contains(&format!(
            r#""Payload":{{"Allocation":{}}}"#,
            serde_json::to_string(&bare).unwrap()
        )),
        "{text}"
    );
    // One without a job is its API form as is.
    let got = frames(
        &tag(&write),
        4,
        &[up(Object::Alloc(Arc::new(bare.clone())))],
    );
    assert_eq!(
        only_event(&got)["Payload"],
        json!({"Allocation": value(&bare)})
    );
}

// req: API-007 (a buffered frame does not keep an old version of a large job
// in memory: its allocations hold none; node registration plan Q2)
#[test]
fn a_frame_holds_no_job_of_an_allocation() {
    let write = Write::Plan(Ticket(1), PlanResult::default());
    let a = alloc();
    let got = frames(&tag(&write), 4, &[up(Object::Alloc(Arc::new(a.clone())))]);
    let bare = Allocation { job: None, ..a };
    assert_eq!(got[0].events[0].payload, up(Object::Alloc(Arc::new(bare))));
}

// req: API-007 (a variable's payload is its metadata and whether it was
// deleted; recorded `from-register`)
#[test]
fn variable_payload_is_metadata() {
    let write = Write::DeleteVariable {
        namespace: "default".into(),
        path: "x".into(),
        cas: None,
    };
    let metadata = r#"{"CreateIndex":6,"CreateTime":11,"ModifyIndex":7,"ModifyTime":12,"Namespace":"default","Path":"x"}"#;
    let got = frames(
        &tag(&write),
        7,
        &[up(Object::Variable(Arc::new(variable())))],
    );
    let e = only_event(&got);
    assert_eq!(
        (&e["Topic"], &e["Type"], &e["Key"], &e["Namespace"]),
        (
            &json!("Variable"),
            &json!("VariableUpdated"),
            &json!("x"),
            &json!("default")
        )
    );
    let text = serde_json::to_string(&got[0]).unwrap();
    assert!(
        text.contains(&format!(
            r#""Payload":{{"Deleted":false,"Metadata":{metadata}}}"#
        )),
        "{text}"
    );
    assert!(!text.contains("secret"), "no items: {text}");
    let got = frames(
        &tag(&write),
        8,
        &[down(Object::Variable(Arc::new(variable())))],
    );
    let text = serde_json::to_string(&got[0]).unwrap();
    assert!(
        text.contains(&format!(
            r#""Payload":{{"Deleted":true,"Metadata":{metadata}}}"#
        )),
        "{text}"
    );
}

// req: API-007 (a buffered frame does not keep a variable's items in memory,
// which its size does not count, those of a deleted one among them; node
// registration plan Q2)
#[test]
fn a_frame_holds_no_items_of_a_variable() {
    let write = Write::LapseLocks(Vec::new());
    let bare = Variable {
        items: BTreeMap::new(),
        ..variable()
    };
    for change in [up, down] {
        let written = change(Object::Variable(Arc::new(variable())));
        let got = frames(&tag(&write), 7, &[written]);
        let held = &got[0].events[0].payload;
        assert!(
            *held == change(Object::Variable(Arc::new(bare.clone()))),
            "{held:?}"
        );
    }
}

// req: API-007 (`Key`, `Namespace` and `FilterKeys` per topic; recorded
// `from-register`, `from-stop`)
#[test]
fn filter_keys_per_topic() {
    let write = Write::Plan(Ticket(1), PlanResult::default());
    let keys = |object: Object| {
        let e = only_event(&frames(&tag(&write), 9, &[up(object)]));
        (
            e["Key"].clone(),
            e["Namespace"].clone(),
            e["FilterKeys"].clone(),
        )
    };
    assert_eq!(
        keys(Object::Eval(Arc::new(eval("")))),
        (json!("e1"), json!("default"), json!(["j", ""]))
    );
    assert_eq!(
        keys(Object::Eval(Arc::new(eval("d1")))),
        (json!("e1"), json!("default"), json!(["j", "d1"]))
    );
    assert_eq!(
        keys(Object::Alloc(Arc::new(alloc()))),
        (json!("a1"), json!("default"), json!(["j", "d1"]))
    );
    assert_eq!(
        keys(Object::Deployment(Arc::new(deployment()))),
        (json!("d1"), json!("default"), json!(["j"]))
    );
    assert_eq!(
        keys(Object::Job(Arc::new(job()))),
        (json!("j"), json!("default"), Value::Null)
    );
    // Nodes and pools have no namespace.
    let write = Write::UpsertNode(Box::new(node()));
    let e = only_event(&frames(
        &tag(&write),
        9,
        &[up(Object::Node(Arc::new(node())))],
    ));
    assert_eq!(
        (&e["Key"], &e["Namespace"], &e["FilterKeys"], &e["Payload"]),
        (
            &json!("n1"),
            &json!(""),
            &Value::Null,
            &json!({"Node": value(&node())})
        )
    );
    let write = Write::UpsertNodePool(Box::new(pool()));
    let e = only_event(&frames(
        &tag(&write),
        9,
        &[up(Object::NodePool(Arc::new(pool())))],
    ));
    assert_eq!(
        (&e["Key"], &e["Namespace"], &e["FilterKeys"], &e["Payload"]),
        (
            &json!("p"),
            &json!(""),
            &Value::Null,
            &json!({"NodePool": value(&pool())})
        )
    );
    let write = Write::DeleteVariable {
        namespace: "default".into(),
        path: "x".into(),
        cas: None,
    };
    let e = only_event(&frames(
        &tag(&write),
        9,
        &[up(Object::Variable(Arc::new(variable())))],
    ));
    assert_eq!(e["FilterKeys"], Value::Null);
}

// req: API-007 (namespaces, configurations, version stability, a summary
// reconcile, an evaluation delete and a scaling event emit nothing: no
// frame at the delete's index in the recorded `backlog` `delete-events`;
// plan Q134)
#[test]
fn writes_without_events() {
    let changes = [
        up(Object::Job(Arc::new(job()))),
        down(Object::Eval(Arc::new(eval("")))),
        down(Object::Alloc(Arc::new(alloc()))),
    ];
    for write in [
        Write::Stability {
            namespace: "default".into(),
            job_id: "j".into(),
            version: 0,
            stable: true,
        },
        Write::UpsertNamespace(Box::default()),
        Write::DeleteNamespace {
            name: "other".into(),
            region: "global".into(),
        },
        Write::SchedulerConfig {
            config: Box::new(SchedulerConfiguration::default()),
            cas: None,
        },
        Write::AutopilotConfig {
            config: Box::new(AutopilotConfig::default()),
            cas: None,
        },
        Write::ReconcileSummaries,
        Write::DeleteEvals {
            ids: vec!["e".into()],
            by_filter: false,
        },
        Write::ScalingEvent {
            namespace: "default".into(),
            job_id: "j".into(),
        },
    ] {
        assert!(
            frames(&tag(&write), 9, &changes).is_empty(),
            "{write:?} emits nothing"
        );
    }
}

// req: API-007 (the frame's and the event's keys in the recorded order,
// `events.json`)
#[test]
fn event_json_key_order() {
    let got = frames(&tag(&register()), 2, &[up(Object::Job(Arc::new(job())))]);
    let text = serde_json::to_string(&got[0]).unwrap();
    let job = serde_json::to_string(&job()).unwrap();
    assert_eq!(
        text,
        format!(
            r#"{{"Events":[{{"FilterKeys":null,"Index":2,"Key":"j","Namespace":"default","Payload":{{"Job":{job}}},"Topic":"Job","Type":"JobRegistered"}}],"Index":2}}"#
        )
    );
}

/// What a write is expected to emit (Q113): the type of its events, the
/// type of its node events where that differs, and whether the job and
/// evaluation split. The match is exhaustive: a new variant fails to
/// compile until it is listed here. A collection emits job events only
/// (Q126), listed apart in [`every_write_has_a_tag`].
fn expected(write: &Write) -> (Option<&'static str>, Option<&'static str>, bool) {
    match write {
        Write::Plan(..) | Write::PlanJobOnce(..) => (Some("PlanResult"), None, false),
        Write::Evals(..)
        | Write::Cancel(_)
        | Write::Failed(_)
        | Write::Evaluations(_)
        | Write::ScalingEval { .. } => (Some("EvaluationUpdated"), None, false),
        Write::Expired(_)
        | Write::NodesExpired { .. }
        | Write::UpsertNode(_)
        | Write::RegisterNode { .. }
        | Write::NodeStatus { .. } => (Some("NodeRegistration"), None, false),
        Write::Drain(_) => (
            Some("AllocationUpdateDesiredStatus"),
            Some("NodeDrain"),
            false,
        ),
        Write::Launches(_)
        | Write::Forced { .. }
        | Write::Register { .. }
        | Write::Revert { .. }
        | Write::Scale { .. }
        | Write::Dispatch { .. } => (Some("JobRegistered"), None, true),
        Write::Deregister { .. } => (Some("JobDeregistered"), None, true),
        Write::Gc(_) => (Some("JobBatchDeregistered"), None, false),
        Write::UpsertNamespace(_)
        | Write::DeleteNamespace { .. }
        | Write::SchedulerConfig { .. }
        | Write::AutopilotConfig { .. }
        | Write::Stability { .. }
        | Write::ReconcileSummaries
        | Write::ScalingEvent { .. }
        | Write::DeleteEvals { .. }
        | Write::SigningKey(_) => (None, None, false),
        Write::ClientUpdates { .. } => (Some("AllocationUpdated"), None, false),
        Write::Deployments(_) => (Some("DeploymentStatusUpdate"), None, false),
        Write::SetVariable { .. } | Write::DeleteVariable { .. } | Write::LapseLocks(_) => {
            (Some("VariableUpdated"), None, false)
        }
        Write::UpsertNodePool(_) => (Some("NodePoolUpserted"), None, false),
        Write::DeleteNodePool { .. } => (Some("NodePoolDeleted"), None, false),
        Write::NodeDrain { .. } => (Some("EvaluationUpdated"), Some("NodeDrain"), false),
        Write::NodePurge { .. } => (Some("NodeDeregistration"), None, false),
        Write::Eligibility { .. } => (Some("EvaluationUpdated"), Some("NodeEligibility"), false),
        Write::StopAlloc { .. } | Write::Evaluate { .. } => {
            (Some("AllocationUpdateDesiredStatus"), None, false)
        }
    }
}

/// One write of every variant.
#[allow(clippy::too_many_lines, reason = "one value per variant")]
fn every_write() -> Vec<Write> {
    let s = String::new;
    let launch = Launch {
        child: Arc::new(job()),
        launch_time: jiff::Timestamp::UNIX_EPOCH,
        forced: false,
    };
    vec![
        Write::Plan(Ticket(1), PlanResult::default()),
        Write::PlanJobOnce(Ticket(1), PlanResult::default()),
        Write::Evals(Ticket(1), EvalWrites::default()),
        Write::Cancel(vec![]),
        Write::Failed(vec![]),
        Write::Expired(vec![Expired::Missed(s())]),
        Write::Drain(DrainWrites::default()),
        Write::Launches(vec![(launch.clone(), s())]),
        Write::Forced {
            launch,
            eval_id: s(),
        },
        Write::Gc(GcPlan::default()),
        Write::Deployments(DeploymentWrites::default()),
        register(),
        Write::UpsertNode(Box::new(node())),
        Write::RegisterNode {
            node: Box::new(node()),
            create_pool: false,
            seed: None,
            signing_key_id: String::new(),
            away: true,
            recorded: true,
        },
        Write::NodesExpired {
            expired: vec![Expired::Missed(s())],
            seed: s(),
            away: true,
            recorded: true,
        },
        Write::NodeStatus {
            node_id: s(),
            secret: "".into(),
            status: s(),
            seed: s(),
            signing_key_id: String::new(),
            away: true,
            recorded: true,
        },
        Write::Deregister {
            namespace: s(),
            job_id: s(),
            purge: false,
            eval_id: s(),
        },
        Write::UpsertNamespace(Box::default()),
        Write::SetVariable {
            namespace: s(),
            path: s(),
            items: Items::default(),
            cas: None,
            op: VarOp::Set { lock: None },
        },
        Write::SchedulerConfig {
            config: Box::new(SchedulerConfiguration::default()),
            cas: None,
        },
        Write::AutopilotConfig {
            config: Box::new(AutopilotConfig::default()),
            cas: None,
        },
        Write::LapseLocks(vec![LockLapse {
            namespace: s(),
            path: s(),
            id: s(),
            modify_index: 0,
        }]),
        Write::DeleteVariable {
            namespace: s(),
            path: s(),
            cas: None,
        },
        Write::DeleteNamespace {
            name: s(),
            region: s(),
        },
        Write::UpsertNodePool(Box::new(pool())),
        Write::DeleteNodePool {
            name: s(),
            region: s(),
        },
        Write::NodeDrain {
            node_id: s(),
            strategy: None,
            mark_eligible: false,
            meta: None,
            seed: None,
        },
        Write::NodePurge {
            node_id: s(),
            seed: None,
        },
        Write::Evaluations(vec![]),
        Write::Eligibility {
            node_id: s(),
            eligibility: s(),
            seed: None,
        },
        Write::StopAlloc {
            alloc_id: s(),
            eval_id: s(),
        },
        Write::Evaluate {
            namespace: s(),
            job_id: s(),
            eval_id: s(),
            force_reschedule: false,
        },
        Write::Revert {
            namespace: s(),
            job_id: s(),
            target: VersionRef::Number(0),
            enforce_prior: None,
            eval_id: s(),
        },
        Write::Scale {
            namespace: s(),
            job_id: s(),
            group: s(),
            count: 1,
            enforce_index: None,
        },
        Write::ScalingEval {
            namespace: s(),
            job_id: s(),
            eval_id: s(),
        },
        Write::ScalingEvent {
            namespace: s(),
            job_id: s(),
        },
        Write::Dispatch {
            namespace: s(),
            parent_id: s(),
            request: DispatchRequest::default(),
            now_unix: 0,
            suffix: s(),
            eval_id: s(),
        },
        Write::Stability {
            namespace: s(),
            job_id: s(),
            version: 0,
            stable: false,
        },
        Write::ReconcileSummaries,
        Write::DeleteEvals {
            ids: vec![s()],
            by_filter: false,
        },
        Write::ClientUpdates {
            node_id: s(),
            updates: vec![],
            seed: s(),
            derived: true,
            progress: true,
            away: true,
        },
        Write::SigningKey(vec![].into()),
    ]
}

// req: API-007 (every write has its Q113 type; a new write must be given
// one)
#[test]
fn every_write_has_a_tag() {
    let writes = every_write();
    let variants: HashSet<_> = writes.iter().map(std::mem::discriminant).collect();
    assert_eq!(variants.len(), 42, "one write per variant");
    for write in &writes {
        let (kind, node, split) = expected(write);
        let jobs_only = matches!(write, Write::Gc(_));
        let t: Tag = tag(write);
        for topic in TOPICS {
            let want = match topic {
                "Job" => kind,
                _ if jobs_only => None,
                "Node" if matches!(write, Write::ClientUpdates { .. }) => None,
                "Node" => node.or(kind),
                _ => kind,
            };
            assert_eq!(t.kind(topic), want, "{write:?} on {topic}");
        }
        assert_eq!((t.split, t.jobs_only), (split, jobs_only), "{write:?}");
    }
}

// req: API-007 (a forced collection: the jobs part is one frame with a
// `JobBatchDeregistered` event per job, `Deleted: true` with the job as
// it was; the evaluations and deployments parts have none; recorded
// `system.toml`, plan Q126)
#[test]
fn a_collected_job_is_one_batch_deregistered_event() {
    let mut store = ronin_state::StateStore::new();
    let stopped = Job {
        r#type: "batch".into(),
        status: "dead".into(),
        stop: true,
        create_index: 3,
        modify_index: 3,
        ..job()
    };
    let mut txn = store.txn(3).unwrap();
    txn.upsert_job(stopped.clone());
    txn.upsert_eval(Evaluation {
        status: "complete".into(),
        create_index: 3,
        modify_index: 3,
        ..eval("")
    });
    txn.upsert_deployment(Deployment {
        status: "cancelled".into(),
        create_index: 3,
        modify_index: 3,
        ..deployment()
    });
    txn.commit();
    let gc = ronin_server::gc::plan(
        &store.reader().snapshot(),
        &ronin_server::GcConfig::default(),
        jiff::Timestamp::UNIX_EPOCH,
        true,
        true,
        true,
    );
    let mut got = Vec::new();
    for (index, part) in (14..).zip(gc.parts()) {
        let write = Write::Gc(part);
        let t = tag(&write);
        let mut txn = store.txn(index).unwrap();
        ronin_server::commit::apply(&mut txn, write, 0).unwrap();
        got.extend(frames(&t, index, &txn.changes()));
        txn.commit();
    }
    assert_eq!(
        shape(&got),
        [(15, vec![ev("Job", "JobBatchDeregistered", "j")])]
    );
    assert_eq!(
        value(&got[0].events[0])["Payload"],
        json!({"Deleted": true, "Job": value(&stopped)})
    );
    let s = store.reader().snapshot();
    assert!(s.job("default", "j").is_none() && s.deployment("d1").is_none());
}

// req: API-007 (a collection emits its deleted jobs only: a job it
// writes but keeps, such as a status refresh, emits nothing, as before
// the split; plan Q126)
#[test]
fn a_collection_emits_no_event_for_a_job_it_keeps() {
    let write = Write::Gc(GcPlan::default());
    let kept = up(Object::Job(Arc::new(job())));
    let deleted = Change {
        deleted: true,
        ..up(Object::Job(Arc::new(Job {
            id: "gone".into(),
            ..job()
        })))
    };
    assert_eq!(
        shape(&frames(&tag(&write), 20, &[kept, deleted])),
        [(20, vec![ev("Job", "JobBatchDeregistered", "gone")])]
    );
}

// req: API-007 (a drain's node is `NodeDrain`, its allocations and
// evaluations `AllocationUpdateDesiredStatus`, in one frame)
#[test]
fn a_drain_types_its_node_apart() {
    let write = Write::Drain(DrainWrites::default());
    let changes = [
        up(Object::Alloc(Arc::new(alloc()))),
        up(Object::Node(Arc::new(node()))),
        up(Object::Eval(Arc::new(eval("")))),
    ];
    assert_eq!(
        shape(&frames(&tag(&write), 20, &changes)),
        [(
            20,
            vec![
                ev("Allocation", "AllocationUpdateDesiredStatus", "a1"),
                ev("Node", "NodeDrain", "n1"),
                ev("Evaluation", "AllocationUpdateDesiredStatus", "e1"),
            ]
        )]
    );
}

// req: API-007 (the marks of the deployment watcher and their evaluations are
// `AllocationUpdateDesiredStatus` as recorded, unless the write changes a deployment)
#[test]
fn the_marks_of_failed_allocations_have_their_type() {
    let marks = DeploymentWrites {
        reschedule: IndexMap::from([("d1".into(), vec!["a1".into()])]),
        ..DeploymentWrites::default()
    };
    let with_change = DeploymentWrites {
        updates: vec![DeploymentUpdate::default()],
        ..marks.clone()
    };
    let with_health = DeploymentWrites {
        alloc_health: vec![ronin_server::AllocHealth {
            alloc_id: "a2".into(),
            healthy: true,
            at: jiff::Timestamp::UNIX_EPOCH,
        }],
        ..marks.clone()
    };
    let changes = [
        up(Object::Alloc(Arc::new(alloc()))),
        up(Object::Eval(Arc::new(eval("")))),
    ];
    for (writes, kind) in [
        (marks, "AllocationUpdateDesiredStatus"),
        (with_change, "DeploymentStatusUpdate"),
        (with_health, "DeploymentStatusUpdate"),
    ] {
        let write = Write::Deployments(writes);
        let want = vec![ev("Allocation", kind, "a1"), ev("Evaluation", kind, "e1")];
        assert_eq!(shape(&frames(&tag(&write), 20, &changes)), [(20, want)]);
    }
}

// req: API-007 (a promotion, its canaries and its evaluation are `DeploymentPromotion`
// as recorded, unless the write changes something else too)
#[test]
fn a_promotion_has_its_type() {
    let promotion = DeploymentUpdate {
        promote: vec![ronin_server::Promotion {
            group: "g".into(),
            require_progress_by: None,
        }],
        ..DeploymentUpdate::default()
    };
    let only = DeploymentWrites {
        updates: vec![promotion.clone()],
        ..DeploymentWrites::default()
    };
    let with_change = DeploymentWrites {
        updates: vec![promotion, DeploymentUpdate::default()],
        ..DeploymentWrites::default()
    };
    let with_health = DeploymentWrites {
        alloc_health: vec![ronin_server::AllocHealth {
            alloc_id: "a2".into(),
            healthy: true,
            at: jiff::Timestamp::UNIX_EPOCH,
        }],
        ..only.clone()
    };
    let with_marks = DeploymentWrites {
        reschedule: IndexMap::from([("d1".into(), vec!["a2".into()])]),
        ..only.clone()
    };
    let changes = [
        up(Object::Alloc(Arc::new(alloc()))),
        up(Object::Eval(Arc::new(eval("")))),
    ];
    for (writes, kind) in [
        (only, "DeploymentPromotion"),
        (with_change, "DeploymentStatusUpdate"),
        (with_health, "DeploymentStatusUpdate"),
        (with_marks, "DeploymentStatusUpdate"),
    ] {
        let write = Write::Deployments(writes);
        let want = vec![ev("Allocation", kind, "a1"), ev("Evaluation", kind, "e1")];
        assert_eq!(shape(&frames(&tag(&write), 20, &changes)), [(20, want)]);
    }
}

// req: API-007 (a client's report sends its allocations, not the node that notes it)
#[test]
fn a_report_sends_no_node() {
    let write = Write::ClientUpdates {
        node_id: "n1".into(),
        updates: vec![],
        seed: "seed".into(),
        derived: true,
        progress: true,
        away: true,
    };
    let changes = [
        up(Object::Node(Arc::new(node()))),
        up(Object::Alloc(Arc::new(alloc()))),
    ];
    assert_eq!(
        shape(&frames(&tag(&write), 20, &changes)),
        [(20, vec![ev("Allocation", "AllocationUpdated", "a1")])]
    );
}

// The broker (Task 87, plan Q114).

/// A frame at `index` with one job event keyed `key`.
fn frame(index: u64, key: &str) -> Frame {
    Frame {
        index,
        events: vec![Event {
            topic: "Job",
            kind: "JobRegistered",
            key: key.into(),
            namespace: "default".into(),
            filter_keys: None,
            index,
            payload: up(Object::Job(Arc::new(Job {
                id: key.into(),
                ..job()
            }))),
        }],
    }
}

/// The frames `sub` yields until it would wait, as `(index, key)`.
async fn ready(sub: &mut Subscription) -> Vec<(u64, String)> {
    let mut out = Vec::new();
    while let Ok(Some(f)) =
        tokio::time::timeout(std::time::Duration::from_millis(10), sub.next()).await
    {
        out.push((f.index, f.events[0].key.clone()));
    }
    out
}

fn keyed(frames: &[(u64, &str)]) -> Vec<(u64, String)> {
    frames.iter().map(|(i, k)| (*i, (*k).to_string())).collect()
}

// req: API-007 (the stream starts at the newest frame at or below `index`)
#[tokio::test(start_paused = true)]
async fn subscribe_starts_at_the_newest_frame_at_or_below() {
    let broker = EventBroker::new(10, BUFFER_BYTES);
    broker.publish(vec![frame(10, "a")]);
    broker.publish(vec![frame(12, "b"), frame(12, "c")]);
    let all = [(10, "a"), (12, "b"), (12, "c")];
    assert_eq!(ready(&mut broker.subscribe(11)).await, keyed(&all));
    assert_eq!(ready(&mut broker.subscribe(12)).await, keyed(&all[1..]));
    assert_eq!(ready(&mut broker.subscribe(100)).await, keyed(&all[2..]));
    assert_eq!(ready(&mut broker.subscribe(0)).await, keyed(&all));
}

// req: API-007 (the broker keeps the last `capacity` frames, Q114)
#[tokio::test(start_paused = true)]
async fn old_frames_leave_the_buffer() {
    let broker = EventBroker::new(3, BUFFER_BYTES);
    for i in 1..=5 {
        broker.publish(vec![frame(i, &format!("k{i}"))]);
    }
    assert_eq!(
        ready(&mut broker.subscribe(0)).await,
        keyed(&[(3, "k3"), (4, "k4"), (5, "k5")])
    );
}

// req: API-007 (a subscriber behind the buffer goes on at the oldest frame, Q114)
#[tokio::test(start_paused = true)]
async fn a_slow_subscriber_skips_to_the_oldest() {
    let broker = EventBroker::new(3, BUFFER_BYTES);
    broker.publish(vec![frame(1, "k1")]);
    let mut sub = broker.subscribe(0);
    // Its position is the frame at 1; five more push it out.
    for i in 2..=6 {
        broker.publish(vec![frame(i, &format!("k{i}"))]);
    }
    assert_eq!(
        ready(&mut sub).await,
        keyed(&[(4, "k4"), (5, "k5"), (6, "k6")])
    );
}

/// A frame at `index` with one event keyed `key`, `bytes` long as JSON.
fn sized(index: u64, key: &str, bytes: usize) -> Frame {
    let mut frame = Frame {
        index,
        events: vec![Event {
            topic: "NodePool",
            kind: "NodePoolUpserted",
            key: key.into(),
            namespace: String::new(),
            filter_keys: None,
            index,
            payload: up(Object::NodePool(Arc::new(pool()))),
        }],
    };
    let rest = serde_json::to_vec(&frame).unwrap().len();
    frame.events[0].namespace = "n".repeat(bytes - rest);
    assert_eq!(serde_json::to_vec(&frame).unwrap().len(), bytes);
    frame
}

// req: API-007 (the broker keeps the last frames that take `bytes` together
// as JSON; node registration plan Q2)
#[tokio::test(start_paused = true)]
async fn frames_over_the_byte_bound_leave_the_buffer() {
    let broker = EventBroker::new(10, 1000);
    broker.publish(vec![sized(1, "k1", 400), sized(2, "k2", 600)]);
    assert_eq!(
        ready(&mut broker.subscribe(0)).await,
        keyed(&[(1, "k1"), (2, "k2")])
    );
    // One frame may push out several.
    broker.publish(vec![sized(3, "k3", 401)]);
    assert_eq!(ready(&mut broker.subscribe(0)).await, keyed(&[(3, "k3")]));
    // What has left counts no longer.
    broker.publish(vec![sized(4, "k4", 599)]);
    assert_eq!(
        ready(&mut broker.subscribe(0)).await,
        keyed(&[(3, "k3"), (4, "k4")])
    );
}

// req: API-007 (the newest frame stays whatever its size; Q2)
#[tokio::test(start_paused = true)]
async fn a_frame_over_the_byte_bound_stays_until_the_next() {
    let broker = EventBroker::new(10, 1000);
    broker.publish(vec![sized(1, "k1", 300), sized(2, "k2", 1001)]);
    assert_eq!(ready(&mut broker.subscribe(0)).await, keyed(&[(2, "k2")]));
    broker.publish(vec![sized(3, "k3", 300)]);
    assert_eq!(ready(&mut broker.subscribe(0)).await, keyed(&[(3, "k3")]));
}

// req: API-007 (frames that left for their bytes shift no other: a
// subscriber behind goes on at the oldest, one in the buffer keeps its
// place, and `index` finds the same frames; Q2)
#[tokio::test(start_paused = true)]
async fn places_hold_when_bytes_push_frames_out() {
    let broker = EventBroker::new(10, 1000);
    broker.publish(vec![sized(10, "a", 300)]);
    let mut behind = broker.subscribe(0);
    broker.publish(vec![sized(12, "b", 300), sized(12, "c", 300)]);
    let mut within = broker.subscribe(12);
    assert_eq!(within.next().await.unwrap().events[0].key, "b");
    broker.publish(vec![sized(14, "d", 700)]);
    let left = [(12, "c"), (14, "d")];
    assert_eq!(ready(&mut behind).await, keyed(&left));
    assert_eq!(ready(&mut within).await, keyed(&left));
    for (index, from) in [(0, 0), (12, 0), (13, 0), (14, 1), (99, 1)] {
        assert_eq!(
            ready(&mut broker.subscribe(index)).await,
            keyed(&left[from..]),
            "from {index}"
        );
    }
}

// req: API-007 (a frame that has no JSON is kept, and counts as a full
// buffer: it pushes out those before it, and leaves with the next; Q2)
#[tokio::test(start_paused = true)]
async fn a_frame_without_a_size_counts_as_a_full_buffer() {
    let broker = EventBroker::new(10, 1000);
    let mut endless = frame(2, "k2");
    endless.events[0].payload = up(Object::Eval(Arc::new(Evaluation {
        wait_until: GoTime {
            sec: i64::MAX,
            ..GoTime::default()
        },
        ..eval("")
    })));
    assert!(serde_json::to_vec(&endless).is_err());
    broker.publish(vec![sized(1, "k1", 300), endless]);
    assert_eq!(ready(&mut broker.subscribe(0)).await, keyed(&[(2, "k2")]));
    broker.publish(vec![sized(3, "k3", 300)]);
    assert_eq!(ready(&mut broker.subscribe(0)).await, keyed(&[(3, "k3")]));
}

// req: API-007 (a subscriber waits for the next frame, then ends with the broker)
#[tokio::test(start_paused = true)]
async fn next_waits_for_a_publish() {
    let broker = Arc::new(EventBroker::new(3, BUFFER_BYTES));
    let mut sub = broker.subscribe(0);
    let waiting = tokio::spawn(async move {
        let first = sub.next().await.map(|f| f.index);
        (first, sub)
    });
    tokio::time::sleep(std::time::Duration::from_secs(60)).await;
    assert!(!waiting.is_finished());
    broker.publish(vec![frame(7, "k7")]);
    let (first, mut sub) = tokio::time::timeout(std::time::Duration::from_secs(1), waiting)
        .await
        .expect("woken by the publish")
        .unwrap();
    assert_eq!(first, Some(7));
    // Nothing more: it waits again, and ends once the broker is dropped.
    assert_eq!(ready(&mut sub).await, keyed(&[]));
    drop(broker);
    assert!(sub.next().await.is_none());
}

// req: API-007 (a dropped subscription unsubscribes)
#[test]
fn subscribers_are_counted_while_alive() {
    let broker = EventBroker::new(3, BUFFER_BYTES);
    assert_eq!(broker.subscribers(), 0);
    let one = broker.subscribe(0);
    let two = broker.subscribe(0);
    assert_eq!(broker.subscribers(), 2);
    drop(one);
    drop(two);
    assert_eq!(broker.subscribers(), 0);
}

// req: API-007 (a subscriber keeps its place while old frames leave the buffer)
#[tokio::test(start_paused = true)]
async fn a_reader_keeps_its_place_as_frames_leave() {
    let broker = EventBroker::new(3, BUFFER_BYTES);
    broker.publish(vec![frame(1, "k1")]);
    let mut sub = broker.subscribe(0);
    assert_eq!(ready(&mut sub).await, keyed(&[(1, "k1")]));
    // k1 leaves; the next unread frame, k2, is still buffered.
    for i in 2..=4 {
        broker.publish(vec![frame(i, &format!("k{i}"))]);
    }
    assert_eq!(
        ready(&mut sub).await,
        keyed(&[(2, "k2"), (3, "k3"), (4, "k4")])
    );
}

// req: API-007 (closing the broker ends every subscription, a waiting one
// at once and a later one from the start, so streams end on shutdown)
#[tokio::test(start_paused = true)]
async fn close_ends_every_subscription() {
    let broker = Arc::new(EventBroker::new(3, BUFFER_BYTES));
    broker.publish(vec![frame(1, "k1")]);
    let mut waiting = broker.subscribe(0);
    assert_eq!(ready(&mut waiting).await, keyed(&[(1, "k1")]));
    let mut unread = broker.subscribe(0);
    let waiter = tokio::spawn(async move { waiting.next().await.map(|f| f.index) });
    tokio::time::sleep(std::time::Duration::from_secs(60)).await;
    assert!(!waiter.is_finished());
    broker.close();
    let ended = tokio::time::timeout(std::time::Duration::from_secs(1), waiter)
        .await
        .expect("woken by the close")
        .unwrap();
    assert_eq!(ended, None);
    // Unread frames are not sent, and nothing after the close either.
    assert!(unread.next().await.is_none());
    broker.publish(vec![frame(2, "k2")]);
    assert!(broker.subscribe(0).next().await.is_none());
    // A second close changes nothing.
    broker.close();
    assert!(unread.next().await.is_none());
}

#[path = "support/stack.rs"]
mod stack;

/// An event as `(Topic, Type, ID, Status)`.
type Rec = (String, String, String, String);

/// The run's own frames among `frames`: those of its evaluations `ids`
/// and its plans, without the job's events (Task 94 pins those); each as
/// its index and `(Topic, Type, ID, Status)`.
fn run_frames(frames: &[Value], ids: &[&str]) -> Vec<(u64, Vec<Rec>)> {
    frames
        .iter()
        .filter_map(|f| {
            let events: Vec<_> = stack::events(f)
                .into_iter()
                .filter(|(topic, kind, p)| {
                    *kind == "PlanResult"
                        || (*topic == "Evaluation" && ids.contains(&p["ID"].as_str().unwrap()))
                })
                .map(|(topic, kind, p)| {
                    let field = |k: &str| p[k].as_str().unwrap_or_default().to_owned();
                    (
                        topic.to_owned(),
                        kind.to_owned(),
                        field("ID"),
                        field("Status"),
                    )
                })
                .collect();
            (!events.is_empty()).then(|| (f["Index"].as_u64().unwrap(), events))
        })
        .collect()
}

/// Whether `frames` hold evaluation `id` with `status`.
fn has_eval(frames: &[Value], id: &str, status: &str) -> bool {
    frames
        .iter()
        .flat_map(stack::events)
        .any(|(topic, _, p)| topic == "Evaluation" && p["ID"] == id && p["Status"] == status)
}

fn rec(topic: &str, kind: &str, id: &str, status: &str) -> Rec {
    (topic.into(), kind.into(), id.into(), status.into())
}

// req: API-007 (a run that cannot place writes its blocked evaluation on
// its own, then the plan with its evaluation, then the completion; Q117,
// recorded `from-register`, indexes 3 to 5)
#[tokio::test]
async fn an_unplaceable_register_writes_as_recorded() {
    let mut s = stack::start(|sink| sink).await;
    let reg = s.register("e-reg").await;
    let frames = s.frames_until(|f| has_eval(f, "e-reg", "complete")).await;
    let completion = s.state().eval("e-reg").unwrap().clone();
    let blocked = completion.blocked_eval.clone();
    assert!(!blocked.is_empty(), "{completion:?}");
    let deployment = s
        .state()
        .deployments_by_job("default", "cf")
        .next()
        .unwrap()
        .id
        .clone();
    let after: Vec<Value> = frames
        .into_iter()
        .filter(|f| f["Index"].as_u64().unwrap() > reg)
        .collect();
    let got = run_frames(&after, &["e-reg", &blocked]);
    assert_eq!(
        got[..2],
        [
            (
                reg + 1,
                vec![rec("Evaluation", "EvaluationUpdated", &blocked, "blocked")]
            ),
            (
                reg + 2,
                vec![
                    rec("Deployment", "PlanResult", &deployment, "running"),
                    rec("Evaluation", "PlanResult", "e-reg", "pending"),
                ]
            ),
        ],
        "{after:#?}"
    );
    // The completion follows at once: the watcher does not evaluate the
    // new deployment (Q118, recorded at 5).
    assert_eq!(
        got[2],
        (
            reg + 3,
            vec![rec("Evaluation", "EvaluationUpdated", "e-reg", "complete")]
        ),
        "{after:#?}"
    );
    assert_eq!(got.len(), 3, "{got:#?}");
    // The plan's evaluation: unchanged but for its `ModifyIndex`.
    let plan = after.iter().find(|f| f["Index"] == reg + 2).unwrap();
    let planned = stack::events(plan)
        .into_iter()
        .find(|(topic, ..)| *topic == "Evaluation")
        .unwrap()
        .2
        .clone();
    assert_eq!(planned["ModifyIndex"], reg + 2);
    assert_eq!(planned["CreateIndex"], reg);
    assert!(
        planned.get("BlockedEval").is_none_or(|b| b == ""),
        "{planned}"
    );
    // The blocked evaluation, recorded at 3: on the run's snapshot, with
    // the failed placements.
    let b = s.state().eval(&blocked).unwrap().clone();
    assert_eq!((b.previous_eval.as_str(), b.snapshot_index), ("e-reg", reg));
    assert!(b.failed_tg_allocs.as_ref().unwrap().contains_key("g"));
    assert_eq!(completion.snapshot_index, reg);
    s.stop().await;
}

// req: API-007 (a plan that changes nothing writes no `PlanResult`; the
// earlier blocked evaluation is cancelled after the completion; Q117,
// recorded `from-evaluate`, indexes 8 to 11)
#[tokio::test]
async fn an_empty_plan_writes_no_plan_result() {
    let mut s = stack::start(|sink| sink).await;
    s.register("e-reg").await;
    s.settle().await;
    let earlier = s
        .handle
        .read(|l| l.blocked().get("default", "cf").map(|b| b.id.clone()))
        .unwrap();
    let at = s.evaluate("e-eval").await;
    let frames = s.frames_until(|f| has_eval(f, &earlier, "canceled")).await;
    let blocked = s.state().eval("e-eval").unwrap().blocked_eval.clone();
    let mine: Vec<Value> = frames
        .into_iter()
        .filter(|f| f["Index"].as_u64().unwrap() >= at)
        .collect();
    let got: Vec<_> = run_frames(&mine, &["e-eval", &blocked, &earlier])
        .into_iter()
        .map(|(_, events)| events)
        .collect();
    assert_eq!(
        got,
        [
            vec![rec(
                "Evaluation",
                "AllocationUpdateDesiredStatus",
                "e-eval",
                "pending"
            )],
            vec![rec("Evaluation", "EvaluationUpdated", &blocked, "blocked")],
            vec![rec("Evaluation", "EvaluationUpdated", "e-eval", "complete")],
            vec![rec("Evaluation", "EvaluationUpdated", &earlier, "canceled")],
        ]
    );
    s.stop().await;
}

/// The payload of the last event of `topic` for `id` with `status` in
/// `frames`.
fn payload(frames: &[Value], topic: &str, id: &str, status: &str) -> Value {
    frames
        .iter()
        .flat_map(stack::events)
        .filter(|(t, _, p)| *t == topic && p["ID"] == id && p["Status"] == status)
        .map(|(.., p)| p.clone())
        .next_back()
        .unwrap_or_else(|| panic!("no {topic} {id} {status}: {frames:#?}"))
}

/// The recorded `from-register` evaluation event at `index` with `status`.
fn recorded_eval(index: &str, status: &str) -> Value {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/api/recorded/events.json"
    );
    let d: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    d["steps"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|s| {
            s["response"]["body"]["stream"]
                .as_array()
                .into_iter()
                .flatten()
        })
        .filter(|f| f["Index"] == index)
        .flat_map(|f| f["Events"].as_array().into_iter().flatten())
        .map(|e| &e["Payload"]["Evaluation"])
        .find(|e| e["Status"] == status)
        .unwrap()
        .clone()
}

/// `FailedTGAllocs` without the measured `AllocationTime`.
fn failed_tg_allocs(eval: &Value) -> Value {
    let mut f = eval["FailedTGAllocs"].clone();
    for m in f.as_object_mut().unwrap().values_mut() {
        m.as_object_mut().unwrap().remove("AllocationTime");
    }
    f
}

// req: API-007 (the completion carries the plan's deployment, the run's
// annotations, the queued allocations and the snapshot index; the blocked
// evaluation the same failed placements; the new deployment has no
// `ModifyTime`; Q117, recorded `from-register`, indexes 3 to 5)
#[tokio::test]
async fn the_completion_carries_deployment_and_annotations() {
    let mut s = stack::start(|sink| sink).await;
    let reg = s.register("e-reg").await;
    let frames = s.frames_until(|f| has_eval(f, "e-reg", "complete")).await;
    let deployment = s
        .state()
        .deployments_by_job("default", "cf")
        .next()
        .unwrap()
        .as_ref()
        .clone();
    let done = payload(&frames, "Evaluation", "e-reg", "complete");
    let recorded = recorded_eval("<index:5>", "complete");
    assert_eq!(done["DeploymentID"], deployment.id.as_str());
    assert_eq!(done["PlanAnnotations"], recorded["PlanAnnotations"]);
    assert_eq!(done["QueuedAllocations"], json!({"g": 1}));
    assert_eq!(done["SnapshotIndex"], reg);
    assert_eq!(failed_tg_allocs(&done), failed_tg_allocs(&recorded));
    let blocked = done["BlockedEval"].as_str().unwrap();
    let b = payload(&frames, "Evaluation", blocked, "blocked");
    assert_eq!(failed_tg_allocs(&b), failed_tg_allocs(&done));
    // The deployment as the plan wrote it.
    let d = payload(&frames, "Deployment", &deployment.id, "running");
    assert_eq!(d["ModifyTime"], 0);
    assert!(d["CreateTime"].as_i64().unwrap() > 0);
    s.stop().await;
}

// req: API-007 (a stop's completion names the deployment its plan
// cancelled, which now has a `ModifyTime`; its groups' counts are all zero;
// Q117, recorded `from-stop`, indexes 29 and 30)
#[tokio::test]
async fn a_stop_completion_carries_the_cancelled_deployment() {
    let mut s = stack::start(|sink| sink).await;
    s.register("e-reg").await;
    s.settle().await;
    let id = s
        .state()
        .deployments_by_job("default", "cf")
        .next()
        .unwrap()
        .id
        .clone();
    s.deregister("e-stop", false).await;
    let frames = s.frames_until(|f| has_eval(f, "e-stop", "complete")).await;
    let done = payload(&frames, "Evaluation", "e-stop", "complete");
    let recorded = recorded_eval("<index:30>", "complete");
    assert_eq!(done["DeploymentID"], id.as_str());
    assert_eq!(done["PlanAnnotations"], recorded["PlanAnnotations"]);
    assert_eq!(done["QueuedAllocations"], json!({"g": 0}));
    assert!(done.get("FailedTGAllocs").is_none(), "{done}");
    let d = payload(&frames, "Deployment", &id, "cancelled");
    assert!(d["ModifyTime"].as_i64().unwrap() > 0, "{d}");
    s.stop().await;
}

// req: API-007 (a stop that places everything cancels the job's blocked
// evaluation in its completion's write, before it, naming itself; Q117,
// recorded `from-stop`, index 30)
#[tokio::test]
async fn a_stop_cancels_the_blocked_eval_with_its_completion() {
    let mut s = stack::start(|sink| sink).await;
    s.register("e-reg").await;
    s.settle().await;
    let blocked = s.evals_with("blocked");
    let [b] = blocked.as_slice() else {
        panic!("{blocked:#?}")
    };
    s.deregister("e-stop", false).await;
    let frames = s.frames_until(|f| has_eval(f, "e-stop", "complete")).await;
    let last = stack::events(frames.last().unwrap())
        .into_iter()
        .map(|(t, _, p)| (t, p["ID"].as_str().unwrap(), p["Status"].as_str().unwrap()))
        .collect::<Vec<_>>();
    assert_eq!(
        last,
        [
            ("Evaluation", b.id.as_str(), "canceled"),
            ("Evaluation", "e-stop", "complete"),
            ("Job", "cf", "dead"),
        ]
    );
    let canceled = payload(&frames, "Evaluation", &b.id, "canceled");
    let recorded = recorded_eval("<index:30>", "canceled");
    assert_eq!(
        canceled["StatusDescription"],
        "evaluation \"e-stop\" successful"
    );
    assert_eq!(
        recorded["StatusDescription"],
        "evaluation \"<uuid:12>\" successful"
    );
    s.settle().await;
    assert_eq!(s.evals_with("blocked"), []);
    assert_eq!(s.handle.read(|l| l.blocked().stats().total_blocked), 0);
    s.stop().await;
}

// req: API-007 (a purge's completion names no deployment and counts no
// group; Q117, recorded `from-stop`, index 32)
#[tokio::test]
async fn a_purge_completion_has_no_deployment() {
    let mut s = stack::start(|sink| sink).await;
    s.register("e-reg").await;
    s.settle().await;
    s.deregister("e-stop", false).await;
    s.settle().await;
    assert!(
        s.state()
            .deployments_by_job("default", "cf")
            .next()
            .is_some()
    );
    s.deregister("e-purge", true).await;
    let frames = s.frames_until(|f| has_eval(f, "e-purge", "complete")).await;
    let done = payload(&frames, "Evaluation", "e-purge", "complete");
    let recorded = recorded_eval("<index:32>", "complete");
    assert!(done.get("DeploymentID").is_none(), "{done}");
    assert!(done.get("QueuedAllocations").is_none(), "{done}");
    assert_eq!(done["PlanAnnotations"], recorded["PlanAnnotations"]);
    s.stop().await;
}

// req: API-007 (a deployment's `ModifyTime` is the time of its last status
// change: pause and resume; recorded `from-pause`, indexes 20 and 21)
#[tokio::test]
async fn a_status_change_stamps_the_deployment() {
    use ronin_server::deployments::DeploymentUpdate;
    use ronin_server::log::Log;
    let mut s = stack::start(|sink| sink).await;
    s.register("e-reg").await;
    s.settle().await;
    let d = s
        .state()
        .deployments_by_job("default", "cf")
        .next()
        .unwrap()
        .as_ref()
        .clone();
    assert_eq!(d.modify_time, 0);
    let update = DeploymentUpdate {
        id: d.id.clone(),
        modify_index: d.modify_index,
        status: "paused".into(),
        status_description: "Deployment is paused".into(),
        promote: vec![],
        restarted: vec![],
        revert_to: None,
        stable: false,
        ..DeploymentUpdate::default()
    };
    let write = Write::Deployments(DeploymentWrites {
        updates: vec![update],
        ..Default::default()
    });
    s.log.write(write).await.unwrap();
    let frames = s
        .frames_until(|f| {
            f.iter()
                .flat_map(stack::events)
                .any(|(t, _, p)| t == "Deployment" && p["Status"] == "paused")
        })
        .await;
    let paused = payload(&frames, "Deployment", &d.id, "paused");
    assert!(
        paused["ModifyTime"].as_i64().unwrap() >= d.create_time,
        "{paused}"
    );
    assert!(paused["ModifyTime"].as_i64().unwrap() > 0);
    s.stop().await;
}

/// The `deployment-watcher` evaluations in `frames`, as their payloads.
fn watcher_evals(frames: &[Value]) -> Vec<Value> {
    frames
        .iter()
        .flat_map(stack::events)
        .filter(|(t, _, p)| *t == "Evaluation" && p["TriggeredBy"] == "deployment-watcher")
        .map(|(.., p)| p.clone())
        .collect()
}

// req: API-007 (the watcher does not evaluate a deployment it sees for the
// first time without healthy allocations; Q118, recorded `from-register`:
// no watcher evaluation from index 4 on)
#[tokio::test]
async fn a_new_deployment_without_health_is_not_evaluated() {
    let mut s = stack::start(|sink| sink).await;
    s.register("e-reg").await;
    let frames = s.frames_until(|f| has_eval(f, "e-reg", "complete")).await;
    s.settle().await;
    assert!(
        s.state()
            .deployments_by_job("default", "cf")
            .next()
            .is_some()
    );
    assert_eq!(watcher_evals(&frames), [] as [Value; 0]);
    let watcher: Vec<_> = s
        .state()
        .evals()
        .filter(|e| e.triggered_by == "deployment-watcher")
        .map(|e| e.id.clone())
        .collect();
    assert_eq!(watcher, [] as [String; 0]);
    s.stop().await;
}

// req: API-007 (a resume writes the running deployment and a pending
// watcher evaluation in one write; the evaluation has the write's time,
// the deployment and no `JobModifyIndex`; Q118, recorded `from-pause`,
// index 21)
#[tokio::test]
async fn a_resumed_deployment_is_evaluated_in_its_write() {
    let mut s = stack::start(|sink| sink).await;
    s.register("e-reg").await;
    s.settle().await;
    let id = s
        .state()
        .deployments_by_job("default", "cf")
        .next()
        .unwrap()
        .id
        .clone();
    let paused = s.pause(true).await;
    let resumed = s.pause(false).await;
    assert_eq!(resumed, paused + 1);
    let frames = s
        .frames_until(|f| f.iter().any(|x| x["Index"] == resumed))
        .await;
    s.settle().await;
    let frame = frames.iter().find(|f| f["Index"] == resumed).unwrap();
    let events = stack::events(frame);
    let kinds: Vec<_> = events
        .iter()
        .map(|(t, k, p)| (*t, *k, p["Status"].as_str().unwrap()))
        .collect();
    assert_eq!(
        kinds,
        [
            ("Deployment", "DeploymentStatusUpdate", "running"),
            ("Evaluation", "DeploymentStatusUpdate", "pending"),
        ]
    );
    let d = events[0].2;
    let e = events[1].2;
    assert_eq!(e["TriggeredBy"], "deployment-watcher");
    assert_eq!(e["DeploymentID"], id.as_str());
    let at = d["ModifyTime"].as_i64().unwrap();
    assert!(at > 0, "{d}");
    assert_eq!(
        (e["CreateTime"].as_i64(), e["ModifyTime"].as_i64()),
        (Some(at), Some(at))
    );
    assert!(e.get("JobModifyIndex").is_none(), "{e}");
    // The recorded evaluation leaves the same keys out.
    let recorded = recorded_eval("<index:21>", "pending");
    let keys = |v: &Value| {
        let mut k: Vec<String> = v.as_object().unwrap().keys().cloned().collect();
        k.sort();
        k
    };
    assert_eq!(keys(e), keys(&recorded));
    // The only watcher evaluation of the run is the resume's.
    let watcher: Vec<_> = s
        .state()
        .evals()
        .filter(|e| e.triggered_by == "deployment-watcher")
        .map(|e| e.id.clone())
        .collect();
    assert_eq!(watcher, [e["ID"].as_str().unwrap().to_owned()]);
    s.stop().await;
}

/// The progress deadline of group `g` in a deployment payload.
fn require_progress_by(d: &Value) -> &Value {
    &d["TaskGroups"]["g"]["RequireProgressBy"]
}

// req: API-007 (a pause sets the group's progress deadline, which the
// resume and the stop's cancel keep set; recorded `from-pause` and
// `from-stop`, indexes 4, 20, 21 and 29)
#[tokio::test]
async fn a_pause_sets_the_progress_deadline() {
    let mut s = stack::start(|sink| sink).await;
    s.register("e-reg").await;
    s.settle().await;
    let d = s
        .state()
        .deployments_by_job("default", "cf")
        .next()
        .unwrap()
        .id
        .clone();
    let created = serde_json::to_value(s.state().deployment(&d).unwrap().as_ref()).unwrap();
    assert_eq!(*require_progress_by(&created), Value::Null);
    s.pause(true).await;
    s.pause(false).await;
    s.settle().await;
    s.deregister("e-stop", false).await;
    let frames = s.frames_until(|f| has_eval(f, "e-stop", "complete")).await;
    for status in ["paused", "running", "cancelled"] {
        let p = payload(&frames, "Deployment", &d, status);
        let by = require_progress_by(&p);
        assert!(by.is_string(), "{status}: {p}");
        assert_ne!(by, "0001-01-01T00:00:00Z", "{status}: {p}");
    }
    s.stop().await;
}
