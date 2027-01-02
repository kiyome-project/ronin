//! Turning the scheduler's plan into allocations (spec 05 §3, plan Q39).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names,
    clippy::assert_is_empty
)] // test-only

use std::sync::Arc;

use indexmap::IndexMap;
use kiyome_testkit::SeqIdGen;
use ronin_scheduler::plan::{Plan, PlannedAlloc, PlannedStop, stop_description};
use ronin_scheduler::reconcile::{NewDeployment, Place, StopReason};
use ronin_scheduler::score::Scores;
use ronin_scheduler::select::Placement;
use ronin_server::plan_request::{PlanRequest, allocated_resources, materialize};
use ronin_state::{Snapshot, StateStore};
use ronin_structs::{
    AllocMetric, AllocatedDeviceResource, AllocatedPortMapping, Allocation, DeploymentState,
    Evaluation, Job, Node, NodeCpuResources, NodeResources, RescheduleEvent, RescheduleTracker,
    Resources, Task, TaskGroup,
};

const NOW: i64 = 1_700_000_000_000_000_000;

fn id(n: u128) -> String {
    uuid::Uuid::from_u128(n).to_string()
}

fn task(name: &str, cpu: i64, cores: i64, memory: i64, memory_max: i64) -> Task {
    Task {
        name: name.into(),
        driver: "docker".into(),
        resources: Some(Box::new(Resources {
            cpu,
            cores,
            memory_mb: memory,
            memory_max_mb: memory_max,
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn job() -> Job {
    Job {
        id: "web".into(),
        namespace: "default".into(),
        r#type: "service".into(),
        version: 3,
        priority: 50,
        task_groups: Some(vec![TaskGroup {
            name: "g".into(),
            count: 1,
            tasks: Some(vec![task("t", 100, 0, 64, 0)]),
            ..Default::default()
        }]),
        ..Default::default()
    }
}

fn node(id: &str) -> Node {
    Node {
        id: id.into(),
        name: format!("node-{id}"),
        status: "ready".into(),
        node_resources: Some(Box::new(NodeResources {
            cpu: NodeCpuResources {
                cpu_shares: 4000,
                total_cpu_cores: 4,
                reservable_cpu_cores: Some(vec![0, 1, 2, 3]),
            },
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn old(id: &str, node: &str, j: &Job) -> Allocation {
    Allocation {
        id: id.into(),
        name: "web.g[0]".into(),
        namespace: "default".into(),
        job_id: "web".into(),
        task_group: "g".into(),
        node_id: node.into(),
        desired_status: "run".into(),
        client_status: "running".into(),
        job: Some(Arc::new(j.clone())),
        ..Default::default()
    }
}

fn state(allocs: Vec<Allocation>) -> Snapshot {
    let mut store = StateStore::new();
    let mut txn = store.txn(10).unwrap();
    txn.upsert_node(node("n1"));
    txn.upsert_node(node("n2"));
    for a in allocs {
        txn.upsert_alloc(a);
    }
    txn.commit()
}

fn eval() -> Evaluation {
    Evaluation {
        id: "e1".into(),
        namespace: "default".into(),
        job_id: "web".into(),
        priority: 50,
        ..Default::default()
    }
}

fn placement(node: &str, cpu: i64) -> Placement {
    Placement {
        node_id: node.into(),
        cpu_mhz: cpu,
        memory_mb: 64,
        disk_mb: 0,
        cores: vec![],
        memory_max_mb: 64,
        ports: vec![],
        devices: vec![],
        scores: Scores::default(),
        preempted: vec![],
    }
}

fn planned(node: &str) -> PlannedAlloc {
    PlannedAlloc {
        place: Place {
            group: "g".into(),
            name: "web.g[1]".into(),
            index: 1,
            canary: false,
            previous: None,
            reschedule: false,
            node: None,
        },
        placement: placement(node, 100),
        metric: AllocMetric {
            nodes_evaluated: 2,
            ..Default::default()
        },
        in_deployment: false,
    }
}

fn plan() -> Plan {
    Plan {
        eval_id: "e1".into(),
        priority: 50,
        job_version: Some(3),
        ..Plan::default()
    }
}

fn run(s: &Snapshot, j: &Job, p: &Plan, followups: &[(String, Vec<String>)]) -> PlanRequest {
    materialize(
        s,
        &eval(),
        Some(&Arc::new(j.clone())),
        p,
        followups,
        &SeqIdGen::default(),
        NOW,
    )
}

/// The upserted allocations on `node`.
fn upserts<'a>(r: &'a PlanRequest, node: &str) -> &'a [Allocation] {
    r.upsert.get(node).map_or(&[], Vec::as_slice)
}

// req: SCH-001 (placements become allocations, plan Q39)
#[test]
fn placements_become_pending_allocations() {
    let j = job();
    let s = state(vec![]);
    let mut p = plan();
    p.all_at_once = true;
    p.place.push(planned("n2"));
    let r = run(&s, &j, &p, &[]);
    assert_eq!(r.eval_id, "e1");
    assert_eq!(r.priority, 50);
    assert!(r.all_at_once);
    assert_eq!(r.snapshot_index, 10);
    assert_eq!(r.job.as_deref(), Some(&j));
    assert!(r.stop.is_empty());
    let [a] = upserts(&r, "n2") else {
        panic!("{:?}", r.upsert)
    };
    assert_eq!(a.id, id(1));
    assert_eq!(a.eval_id, "e1");
    assert_eq!(a.name, "web.g[1]");
    assert_eq!(a.namespace, "default");
    assert_eq!(a.node_id, "n2");
    assert_eq!(a.node_name, "node-n2");
    assert_eq!(a.job_id, "web");
    assert_eq!(a.job.as_deref(), Some(&j));
    assert_eq!(a.task_group, "g");
    assert_eq!(a.desired_status, "run");
    assert_eq!(a.client_status, "pending");
    assert_eq!((a.create_time, a.modify_time), (NOW, NOW));
    assert_eq!(a.metrics.as_ref().unwrap().nodes_evaluated, 2);
    assert_eq!(a.previous_allocation, "");
    assert_eq!(a.deployment_id, "");
    assert!(a.deployment_status.is_none());
    assert!(a.reschedule_tracker.is_none());
    let res = a.allocated_resources.as_ref().unwrap();
    assert_eq!(
        res.tasks.as_ref().unwrap()["t"]
            .as_ref()
            .unwrap()
            .cpu
            .cpu_shares,
        100
    );
}

// req: SCH-005 (resources per task: cores take their share of the CPU)
#[test]
fn resources_split_per_task() {
    let group = TaskGroup {
        name: "g".into(),
        tasks: Some(vec![
            task("a", 100, 0, 64, 0),
            Task {
                resources: Some(Box::new(Resources {
                    secrets_mb: 8,
                    ..*task("b", 0, 2, 32, 128).resources.unwrap()
                })),
                ..task("b", 0, 2, 32, 128)
            },
        ]),
        ..Default::default()
    };
    let p = Placement {
        node_id: "n1".into(),
        cpu_mhz: 2100,
        memory_mb: 104,
        disk_mb: 300,
        cores: vec![2, 3],
        memory_max_mb: 192,
        ports: vec![AllocatedPortMapping {
            label: "http".into(),
            value: 8080,
            host_ip: "10.0.0.1".into(),
            ..Default::default()
        }],
        devices: vec![(
            "b".into(),
            AllocatedDeviceResource {
                device_i_ds: Some(vec!["gpu-0".into()]),
                ..Default::default()
            },
        )],
        scores: Scores::default(),
        preempted: vec![],
    };
    let res = allocated_resources(&group, &p, 1000);
    let tasks = res.tasks.as_ref().unwrap();
    let a = tasks["a"].as_ref().unwrap();
    let b = tasks["b"].as_ref().unwrap();
    assert_eq!(a.cpu.cpu_shares, 100);
    assert_eq!(a.cpu.reserved_cores, None);
    assert_eq!(b.cpu.cpu_shares, 2000);
    assert_eq!(b.cpu.reserved_cores, Some(vec![2, 3]));
    assert_eq!((a.memory.memory_mb, a.memory.memory_max_mb), (64, 64));
    assert_eq!((b.memory.memory_mb, b.memory.memory_max_mb), (40, 128));
    assert_eq!(a.devices, None);
    assert_eq!(b.devices.as_ref().unwrap().len(), 1);
    assert_eq!(res.shared.disk_mb, 300);
    assert_eq!(res.shared.ports.as_ref().unwrap()[0].value, 8080);
    // Without oversubscription no task gets a limit above its memory.
    let p = Placement {
        memory_max_mb: 104,
        ..p
    };
    let res = allocated_resources(&group, &p, 1000);
    let b = res.tasks.as_ref().unwrap()["b"].clone().unwrap();
    assert_eq!(b.memory.memory_max_mb, 0);
}

// req: SCH-001 (stopped allocations carry a description, plan Q19)
#[test]
fn stops_carry_their_description_and_lost() {
    let j = job();
    let s = state(vec![old("a1", "n1", &j), old("a2", "n2", &j)]);
    let mut p = plan();
    for (id, node, reason, lost) in [
        ("a1", "n1", StopReason::Shrink, false),
        ("a2", "n2", StopReason::Lost, true),
    ] {
        p.stop.push(PlannedStop {
            alloc_id: id.into(),
            node_id: node.into(),
            reason,
            lost,
            description: stop_description(reason),
        });
    }
    let r = run(&s, &j, &p, &[]);
    let a1 = &r.stop["n1"][0];
    assert_eq!(a1.id, "a1");
    assert_eq!(a1.desired_status, "stop");
    assert_eq!(a1.desired_description, stop_description(StopReason::Shrink));
    assert_eq!(a1.client_status, "running");
    assert_eq!(a1.modify_time, NOW);
    let a2 = &r.stop["n2"][0];
    assert_eq!(a2.client_status, "lost");
    // An allocation the snapshot lacks is left out.
    p.stop[0].alloc_id = "gone".into();
    let r = run(&s, &j, &p, &[]);
    assert!(!r.stop.contains_key("n1"));
}

// req: SCH-001 (in-place updates take the new job version)
#[test]
fn in_place_updates_take_the_new_job() {
    let older = Job {
        version: 2,
        ..job()
    };
    let j = job();
    let s = state(vec![old("a1", "n1", &older)]);
    let mut p = plan();
    p.in_place.push("a1".into());
    let r = run(&s, &j, &p, &[]);
    let a = &upserts(&r, "n1")[0];
    assert_eq!(a.id, "a1");
    assert_eq!(a.job.as_ref().unwrap().version, 3);
    assert_eq!(a.desired_status, "run");
    assert_eq!(a.modify_time, NOW);
}

// req: SCH-001 (disconnect and reconnect, plan Q39)
#[test]
fn disconnects_and_reconnects_are_marked() {
    let j = job();
    let s = state(vec![old("a1", "n1", &j), old("a2", "n2", &j)]);
    let mut p = plan();
    p.disconnect.push("a1".into());
    p.reconnect.push("a2".into());
    let r = run(&s, &j, &p, &[]);
    let a1 = &upserts(&r, "n1")[0];
    assert_eq!(a1.client_status, "unknown");
    assert_eq!(a1.modify_time, NOW);
    let a2 = &upserts(&r, "n2")[0];
    assert_eq!(a2.client_status, "running");
    assert_eq!(a2.modify_time, NOW);
}

// req: SCH-001 (one that is back and whose job was changed in place meanwhile is written
// once, with the new job: the copy of the state's would undo it)
#[test]
fn one_that_is_back_takes_the_new_job() {
    let older = Job {
        version: 2,
        ..job()
    };
    let s = state(vec![old("a1", "n1", &older), old("a2", "n1", &older)]);
    let mut p = plan();
    p.reconnect = vec!["a1".into(), "a2".into()];
    p.in_place.push("a1".into());
    let r = run(&s, &job(), &p, &[]);
    let versions = upserts(&r, "n1").iter();
    let versions = versions.map(|a| (&*a.id, a.job.as_ref().unwrap().version));
    assert_eq!(versions.collect::<Vec<_>>(), [("a1", 3), ("a2", 2)]);
}

// req: SCH-001 (as recorded: the mark of an `unknown` allocation names the evaluation
// that waits for it, the first if there are two; one from an earlier build, which is
// `unknown` already, gets one too. In one piece, so that the two are written or not)
#[test]
fn a_mark_names_the_first_evaluation_that_waits() {
    let j = job();
    let unknown = Allocation {
        client_status: "unknown".into(),
        ..old("a2", "n2", &j)
    };
    let s = state(vec![old("a1", "n1", &j), unknown]);
    let mut p = plan();
    p.disconnect.push("a1".into());
    let waits = |id: &str, allocs: &[&str]| {
        let allocs = allocs.iter().map(|a| (*a).to_owned());
        (id.to_owned(), allocs.collect())
    };
    let r = run(
        &s,
        &j,
        &p,
        &[waits("f1", &["a1"]), waits("f2", &["a1", "a2"])],
    );
    let all = |node| {
        let all = upserts(&r, node).iter();
        let all = all.map(|a| (&*a.client_status, &*a.followup_eval_id, a.modify_time));
        all.collect::<Vec<_>>()
    };
    assert_eq!(all("n1"), [("unknown", "f1", NOW)]);
    assert_eq!(all("n2"), [("unknown", "f2", NOW)]);
}

// req: SCH-001 (reschedule tracking)
#[test]
fn rescheduled_allocations_extend_the_tracker() {
    let j = job();
    let first = RescheduleEvent {
        reschedule_time: 5,
        prev_alloc_id: "a0".into(),
        prev_node_id: "n2".into(),
        delay: 30_000_000_000,
    };
    let failed = Allocation {
        client_status: "failed".into(),
        reschedule_tracker: Some(Box::new(RescheduleTracker {
            events: Some(vec![first.clone()]),
            ..Default::default()
        })),
        ..old("a1", "n1", &j)
    };
    let s = state(vec![failed]);
    let mut p = plan();
    let mut a = planned("n2");
    a.place.previous = Some("a1".into());
    a.place.reschedule = true;
    p.place.push(a);
    let r = run(&s, &j, &p, &[]);
    let a = &upserts(&r, "n2")[0];
    assert_eq!(a.previous_allocation, "a1");
    let tracker = a.reschedule_tracker.as_ref().unwrap();
    assert_eq!(tracker.last_reschedule, "ok");
    let events = tracker.events.clone().unwrap();
    // Service default: 30s doubling, the second reschedule waits 60s.
    assert_eq!(
        events,
        [
            first,
            RescheduleEvent {
                reschedule_time: NOW,
                prev_alloc_id: "a1".into(),
                prev_node_id: "n1".into(),
                delay: 60_000_000_000,
            }
        ]
    );
    // A replacement that is not a reschedule keeps no tracker.
    let mut p = plan();
    let mut a = planned("n2");
    a.place.previous = Some("a1".into());
    p.place.push(a);
    let r = run(&s, &j, &p, &[]);
    assert!(upserts(&r, "n2")[0].reschedule_tracker.is_none());
}

// req: SCH-001 (delayed reschedules wait on a follow-up evaluation)
#[test]
fn delayed_allocations_get_their_followup() {
    let j = job();
    let failed = Allocation {
        client_status: "failed".into(),
        ..old("a1", "n1", &j)
    };
    let s = state(vec![failed, old("a2", "n2", &j)]);
    let r = run(
        &s,
        &j,
        &plan(),
        &[("f1".into(), vec!["a1".into(), "a2".into()])],
    );
    let a1 = &upserts(&r, "n1")[0];
    assert_eq!(a1.followup_eval_id, "f1");
    assert_eq!(a1.client_status, "failed");
    // A live allocation waiting on a rolling update is not marked.
    assert!(upserts(&r, "n2").is_empty());
}

// req: SCH-001 (as recorded: one that is due and found no place says so, once)
#[test]
fn a_replacement_without_a_place_is_noted_once() {
    let j = job();
    let failed = |id: &str, tracker: Option<RescheduleTracker>| Allocation {
        client_status: "failed".into(),
        reschedule_tracker: tracker.map(Box::new),
        ..old(id, "n1", &j)
    };
    let event = RescheduleEvent {
        reschedule_time: 5,
        ..Default::default()
    };
    let moved = RescheduleTracker {
        events: Some(vec![event.clone()]),
        last_reschedule: "ok".into(),
    };
    let s = state(vec![failed("a1", None), failed("a2", Some(moved))]);
    let p = Plan {
        no_place: vec!["a1".into(), "a2".into(), "gone".into()],
        ..plan()
    };
    let r = run(&s, &j, &p, &[]);
    let noted = upserts(&r, "n1");
    let said = |a: &Allocation| a.reschedule_tracker.as_deref().unwrap().clone();
    let want = |events| RescheduleTracker {
        events: Some(events),
        last_reschedule: "no placement".into(),
    };
    assert_eq!(noted.len(), 2);
    assert_eq!(said(&noted[0]), want(vec![]));
    assert_eq!(said(&noted[1]), want(vec![event]));
    let before = s.alloc("a1").unwrap();
    assert_eq!(noted[0].modify_time, before.modify_time);
    assert_eq!(noted[0].desired_status, "run");
    // The evaluation that waits for room finds it written.
    assert!(run(&state(noted.to_vec()), &j, &p, &[]).is_empty());
}

// req: SCH-001 (ronin's own: one that is away has not failed. Its replacement found no
// place, and it does not say so: back, it would be replaced without a delay once it fails)
#[test]
fn one_that_is_away_is_not_noted() {
    let j = job();
    let unknown = Allocation {
        client_status: "unknown".into(),
        ..old("a1", "n1", &j)
    };
    let p = Plan {
        no_place: vec!["a1".into()],
        ..plan()
    };
    assert!(run(&state(vec![unknown]), &j, &p, &[]).is_empty());
}

// req: SCH-001 (deployments track their placements)
#[test]
fn a_new_deployment_tracks_its_placements() {
    let j = Job {
        job_modify_index: 7,
        create_index: 4,
        ..job()
    };
    let s = state(vec![]);
    let mut p = plan();
    let mut tracked = planned("n1");
    tracked.in_deployment = true;
    tracked.place.canary = true;
    p.place.push(tracked);
    p.deployment = Some(NewDeployment {
        groups: IndexMap::from([(
            "g".to_string(),
            DeploymentState {
                desired_total: 1,
                ..Default::default()
            },
        )]),
    });
    p.cancel_deployment = Some("d0".into());
    let r = run(&s, &j, &p, &[]);
    let d = r.deployment.as_ref().unwrap();
    // The deployment's id comes first, the allocation's after.
    assert_eq!(d.id, id(1));
    assert_eq!(d.namespace, "default");
    assert_eq!(d.job_id, "web");
    assert_eq!(d.job_version, 3);
    assert_eq!(d.job_modify_index, 7);
    assert_eq!(d.job_spec_modify_index, 7);
    assert_eq!(d.job_create_index, 4);
    assert_eq!(d.eval_priority, 50);
    assert_eq!(d.status, "running");
    assert_eq!(d.status_description, "Deployment is running");
    // No `ModifyTime` before its first status change (recorded:
    // `events.json`, index 4).
    assert_eq!((d.create_time, d.modify_time), (NOW, 0));
    assert_eq!(
        d.task_groups.as_ref().unwrap()["g"]
            .as_ref()
            .unwrap()
            .desired_total,
        1
    );
    let a = &upserts(&r, "n1")[0];
    assert_eq!(a.id, id(2));
    assert_eq!(a.deployment_id, id(1));
    assert!(a.deployment_status.as_ref().unwrap().canary);
    assert_eq!(r.cancel_deployment.as_deref(), Some("d0"));
}

// req: SCH-001 (placements join the job version's running deployment)
#[test]
fn placements_join_the_versions_latest_deployment() {
    use ronin_structs::Deployment;
    let j = job();
    let mut store = StateStore::new();
    let mut txn = store.txn(10).unwrap();
    txn.upsert_node(node("n1"));
    for (id, version, create_index) in [("d-old", 2, 1), ("d1", 3, 2), ("d2", 3, 5)] {
        txn.upsert_deployment(Deployment {
            id: id.into(),
            namespace: "default".into(),
            job_id: "web".into(),
            job_version: version,
            create_index,
            ..Default::default()
        });
    }
    let s = txn.commit();
    let mut p = plan();
    let mut tracked = planned("n1");
    tracked.in_deployment = true;
    p.place.push(tracked);
    p.place.push(planned("n1"));
    let r = run(&s, &j, &p, &[]);
    assert!(r.deployment.is_none());
    let allocs = upserts(&r, "n1");
    assert_eq!(allocs[0].deployment_id, "d2");
    assert!(!allocs[0].deployment_status.as_ref().unwrap().canary);
    assert_eq!(allocs[1].deployment_id, "");
}

// req: SCH-001 (a plan with nothing to commit)
#[test]
fn an_empty_request_is_empty() {
    use ronin_structs::Deployment;
    assert!(PlanRequest::default().is_empty());
    let one = |a: Allocation| IndexMap::from([("n1".to_string(), vec![a])]);
    let edits: [PlanRequest; 4] = [
        PlanRequest {
            upsert: one(Allocation::default()),
            ..PlanRequest::default()
        },
        PlanRequest {
            stop: one(Allocation::default()),
            ..PlanRequest::default()
        },
        PlanRequest {
            deployment: Some(Deployment::default()),
            ..PlanRequest::default()
        },
        PlanRequest {
            cancel_deployment: Some("d".into()),
            ..PlanRequest::default()
        },
    ];
    for (i, r) in edits.iter().enumerate() {
        assert!(!r.is_empty(), "{i}");
    }
}

// req: SCH-001 (a purged job: stops only; vanished allocations are skipped)
#[test]
fn without_a_job_only_stops_and_marks_remain() {
    let j = job();
    let s = state(vec![old("a1", "n1", &j), old("a2", "n2", &j)]);
    let mut p = plan();
    p.place.push(planned("n1"));
    p.in_place.push("a1".into());
    p.in_place.push("gone".into());
    p.disconnect.push("gone".into());
    p.reconnect.push("a2".into());
    p.stop.push(PlannedStop {
        alloc_id: "a1".into(),
        node_id: "n1".into(),
        reason: StopReason::JobStopped,
        lost: false,
        description: stop_description(StopReason::JobStopped),
    });
    let r = materialize(&s, &eval(), None, &p, &[], &SeqIdGen::default(), NOW);
    assert_eq!(r.job, None);
    assert_eq!(r.stop["n1"][0].id, "a1");
    let ids: Vec<&str> = r.upsert.values().flatten().map(|a| a.id.as_str()).collect();
    assert_eq!(ids, ["a2"]);
    // With the job, the vanished in-place update is skipped too.
    let r = run(&s, &j, &p, &[]);
    let ids: Vec<&str> = r.upsert.values().flatten().map(|a| a.id.as_str()).collect();
    assert_eq!(ids.len(), 3, "{ids:?}");
}

// req: SCH-003 (preemption: victims are evicted and linked, plan Q50)
#[test]
fn victims_are_evicted_and_linked() {
    let j = job();
    let low = Job {
        id: "low".into(),
        priority: 10,
        ..job()
    };
    let victim = Allocation {
        id: "v1".into(),
        job_id: "low".into(),
        ..old("v1", "n1", &low)
    };
    let s = state(vec![victim.clone()]);
    let mut p = plan();
    let mut placed = planned("n1");
    placed.placement.preempted = vec!["v1".into(), "gone".into()];
    p.place.push(placed);
    let r = run(&s, &j, &p, &[]);
    let [a] = upserts(&r, "n1") else {
        panic!("{:?}", r.upsert)
    };
    assert_eq!(a.id, id(1));
    assert_eq!(a.preempted_allocations, Some(vec!["v1".to_string()]));
    let [v] = r.stop["n1"].as_slice() else {
        panic!("{:?}", r.stop)
    };
    assert_eq!(v.id, "v1");
    assert_eq!(v.desired_status, "evict");
    assert_eq!(
        v.desired_description,
        format!("Preempted by alloc ID {}", id(1))
    );
    assert_eq!(v.preempted_by_allocation, id(1));
    assert_eq!(v.client_status, "running");
    assert_eq!(v.modify_time, NOW);
    // A placement without victims lists none.
    let mut p = plan();
    p.place.push(planned("n2"));
    let r = run(&s, &j, &p, &[]);
    assert_eq!(upserts(&r, "n2")[0].preempted_allocations, None);
    assert!(r.stop.is_empty());
}
