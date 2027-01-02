//! The system schedulers: one allocation of each group on every node that
//! takes the job (SCH-001, public schedulers, `update` and `node drain`
//! docs; plan M5).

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
use ronin_scheduler::reconcile::{Delayed, Later, Place, Reconciled, StopReason, reconcile};
use ronin_scheduler::steps::Steps;
use ronin_scheduler::system::reconcile_system;
use ronin_scheduler::testing::MemView;
use ronin_structs::{
    AllocatedCpuResources, AllocatedResources, AllocatedTaskResources, Allocation, Constraint,
    DesiredTransition, DisconnectStrategy, DriverInfo, Job, Node, NodeCpuResources,
    NodeDiskResources, NodeMemoryResources, NodeResources, Resources, Task, TaskGroup,
    UpdateStrategy,
};

const NOW: i64 = 1_000_000_000_000;
const SECOND: i64 = 1_000_000_000;

fn node(id: &str) -> Node {
    Node {
        id: id.into(),
        name: id.into(),
        status: "ready".into(),
        scheduling_eligibility: "eligible".into(),
        node_pool: "default".into(),
        datacenter: "dc1".into(),
        node_class: "std".into(),
        computed_class: "v1:std".into(),
        attributes: Some(IndexMap::from([(
            "kernel.name".to_string(),
            "linux".to_string(),
        )])),
        drivers: Some(IndexMap::from([(
            "docker".to_string(),
            Some(DriverInfo {
                detected: true,
                healthy: true,
                ..Default::default()
            }),
        )])),
        node_resources: Some(Box::new(NodeResources {
            cpu: NodeCpuResources {
                cpu_shares: 1000,
                ..Default::default()
            },
            memory: NodeMemoryResources { memory_mb: 4096 },
            disk: NodeDiskResources { disk_mb: 10_000 },
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn group(name: &str, cpu: i64) -> TaskGroup {
    TaskGroup {
        name: name.into(),
        count: 1,
        tasks: Some(vec![Task {
            name: "t".into(),
            driver: "docker".into(),
            resources: Some(Box::new(Resources {
                cpu,
                memory_mb: 64,
                ..Default::default()
            })),
            ..Default::default()
        }]),
        ..Default::default()
    }
}

fn job(kind: &str, groups: Vec<TaskGroup>) -> Job {
    Job {
        id: "sys".into(),
        namespace: "default".into(),
        r#type: kind.into(),
        datacenters: Some(vec!["dc1".into()]),
        task_groups: Some(groups),
        ..Default::default()
    }
}

fn system() -> Job {
    job("system", vec![group("g", 100)])
}

/// An allocation `sys.g[0]` of `j` on `node` with client status `client`.
fn alloc(id: &str, j: &Job, node: &str, client: &str) -> Allocation {
    Allocation {
        id: id.into(),
        name: "sys.g[0]".into(),
        namespace: "default".into(),
        job_id: "sys".into(),
        task_group: "g".into(),
        node_id: node.into(),
        desired_status: "run".into(),
        client_status: client.into(),
        modify_time: NOW,
        job: Some(Arc::new(j.clone())),
        allocated_resources: Some(Box::new(AllocatedResources {
            tasks: Some(IndexMap::from([(
                "t".to_string(),
                Some(AllocatedTaskResources {
                    cpu: AllocatedCpuResources {
                        cpu_shares: 100,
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

fn nodes(n: usize) -> MemView {
    let mut v = MemView::new("global");
    for i in 0..n {
        v = v.with_node(node(&format!("n{i}")));
    }
    v
}

fn rec(v: &MemView, j: Option<&Job>, sysbatch: bool) -> Reconciled {
    reconcile_system(
        v,
        j,
        "default",
        "sys",
        sysbatch,
        NOW,
        &mut Matcher::default(),
    )
}

/// The nodes the places are pinned to.
fn pins(r: &Reconciled) -> Vec<&str> {
    r.place.iter().map(|p| p.node.as_deref().unwrap()).collect()
}

fn stops(r: &Reconciled) -> Vec<(&str, StopReason, bool)> {
    r.stop
        .iter()
        .map(|s| (s.alloc_id.as_str(), s.reason, s.lost))
        .collect()
}

/// `j` one version on, with `edit` applied.
fn next(j: &Job, edit: impl Fn(&mut Job)) -> Job {
    let mut n = j.clone();
    n.version = j.version + 1;
    edit(&mut n);
    n
}

// req: SCH-001 (system jobs run on every client that meets the constraints)
#[test]
fn every_ready_node_gets_one_allocation() {
    let r = rec(&nodes(3), Some(&system()), false);
    assert_eq!(pins(&r), ["n0", "n1", "n2"]);
    assert!(r.stop.is_empty());
    assert!(r.deployment.is_none());
    assert_eq!(r.desired["g"].place, 3);
    for p in &r.place {
        assert_eq!((p.index, p.canary, p.reschedule), (0, false, false));
        assert!(p.previous.is_none());
    }
}

// req: SCH-001 (system allocation names, plan Q31)
#[test]
fn allocation_names_use_index_zero() {
    let j = job("system", vec![group("cache", 100), group("log", 100)]);
    let r = rec(&nodes(2), Some(&j), false);
    let names: Vec<&str> = r.place.iter().map(|p| p.name.as_str()).collect();
    assert_eq!(
        names,
        ["sys.cache[0]", "sys.cache[0]", "sys.log[0]", "sys.log[0]"]
    );
}

// req: SCH-001 (clients joining get the system job)
#[test]
fn a_new_node_gets_the_system_job() {
    let j = system();
    let v = nodes(3)
        .with_alloc(alloc("a0", &j, "n0", "running"))
        .with_alloc(alloc("a1", &j, "n1", "pending"));
    let r = rec(&v, Some(&j), false);
    assert_eq!(pins(&r), ["n2"]);
    assert!(r.stop.is_empty());
    assert!(r.in_place.is_empty());
    assert_eq!(r.desired["g"].ignore, 2);
    assert_eq!(r.desired["g"].place, 1);
}

fn marked(a: Allocation) -> Allocation {
    Allocation {
        desired_transition: DesiredTransition {
            migrate: Some(true),
            ..Default::default()
        },
        ..a
    }
}

// req: SCH-001 (an allocation that the drainer marked stops, without a replacement while
// the node takes none; as recorded, `allocs.json`, `systems`)
#[test]
fn marked_allocations_stop() {
    for (kind, sysbatch) in [("system", false), ("sysbatch", true)] {
        let j = job(kind, vec![group("g", 100)]);
        let v = MemView::new("global")
            .with_node(Node {
                scheduling_eligibility: "ineligible".into(),
                drain_strategy: Some(Box::default()),
                ..node("n0")
            })
            .with_node(node("n1"))
            .with_alloc(marked(alloc("a0", &j, "n0", "running")))
            .with_alloc(alloc("a1", &j, "n1", "running"));
        let r = rec(&v, Some(&j), sysbatch);
        assert_eq!(stops(&r), [("a0", StopReason::Tainted, false)], "{kind}");
        assert!(r.place.is_empty(), "{kind}");
        assert_eq!((r.desired["g"].migrate, r.desired["g"].stop), (1, 0));
    }
}

// req: SCH-001, WIRE-001 (as recorded, `allocs.json`, `systems`: what comes back once the
// node is eligible again names the drained one, and so waits for its end)
#[test]
fn what_a_drain_stopped_is_the_previous_one() {
    for (kind, sysbatch) in [("system", false), ("sysbatch", true)] {
        let j = job(kind, vec![group("g", 100)]);
        for client in ["running", "complete"] {
            let v = nodes(1).with_alloc(marked(Allocation {
                desired_status: "stop".into(),
                ..alloc("a0", &j, "n0", client)
            }));
            let r = rec(&v, Some(&j), sysbatch);
            assert!(r.stop.is_empty(), "{kind} {client}");
            assert_eq!(r.place.len(), 1, "{kind} {client}");
            assert_eq!(r.place[0].previous.as_deref(), Some("a0"));
        }
    }
}

// req: SCH-001 (ronin's own: a mark that comes after the end of the task changes nothing)
#[test]
fn a_marked_sysbatch_allocation_that_is_complete_stays_done() {
    let j = job("sysbatch", vec![group("g", 100)]);
    let v = nodes(1).with_alloc(marked(alloc("a0", &j, "n0", "complete")));
    let r = rec(&v, Some(&j), true);
    assert!(r.stop.is_empty() && r.place.is_empty());
}

// req: SCH-001 (ronin's own: the node is eligible again before the marked allocation has
// stopped, or an operator stopped it: another one takes its place and waits for its end)
#[test]
fn a_marked_allocation_is_replaced_on_a_ready_node() {
    for (kind, sysbatch) in [("system", false), ("sysbatch", true)] {
        let j = job(kind, vec![group("g", 100)]);
        let v = nodes(1).with_alloc(marked(alloc("a0", &j, "n0", "running")));
        let r = rec(&v, Some(&j), sysbatch);
        assert_eq!(stops(&r), [("a0", StopReason::Tainted, false)], "{kind}");
        assert_eq!(pins(&r), ["n0"], "{kind}");
        assert_eq!(r.place[0].previous.as_deref(), Some("a0"), "{kind}");
    }
}

// req: SCH-001 (the drainer says when a system allocation goes, plan Q27)
#[test]
fn ineligible_and_draining_nodes_keep_their_allocations() {
    let j = system();
    let v = MemView::new("global")
        .with_node(Node {
            scheduling_eligibility: "ineligible".into(),
            ..node("n0")
        })
        .with_node(Node {
            drain_strategy: Some(Box::default()),
            ..node("n1")
        })
        .with_node(Node {
            scheduling_eligibility: "ineligible".into(),
            ..node("n2")
        })
        .with_alloc(alloc("a0", &j, "n0", "running"))
        .with_alloc(alloc("a1", &j, "n1", "running"));
    let r = rec(&v, Some(&j), false);
    assert!(r.stop.is_empty(), "{:?}", stops(&r));
    assert!(r.place.is_empty());
    assert_eq!(r.desired["g"].ignore, 2);
}

// req: SCH-001 (system jobs do not have rescheduling, plan Q27)
#[test]
fn down_nodes_lose_their_allocations_without_replacement() {
    let j = system();
    let v = MemView::new("global")
        .with_node(Node {
            status: "down".into(),
            ..node("n0")
        })
        .with_node(Node {
            status: "disconnected".into(),
            ..node("n1")
        })
        .with_node(node("n2"))
        .with_alloc(alloc("a0", &j, "n0", "running"))
        .with_alloc(alloc("a1", &j, "n1", "running"))
        .with_alloc(alloc("a9", &j, "gone", "running"));
    let r = rec(&v, Some(&j), false);
    assert_eq!(
        stops(&r),
        [
            ("a0", StopReason::Lost, true),
            ("a9", StopReason::Lost, true)
        ]
    );
    // That of a node that may come back is waited for (recorded).
    assert_eq!(r.disconnect, ["a1"]);
    assert_eq!(pins(&r), ["n2"]);
    assert_eq!(r.desired["g"].stop, 2);
}

// req: SCH-001 (the disconnect block keeps allocations on disconnected nodes)
#[test]
fn disconnected_nodes_follow_the_disconnect_block() {
    let mut j = system();
    j.task_groups.as_mut().unwrap()[0].disconnect = Some(Box::new(DisconnectStrategy {
        lost_after: 60 * SECOND,
        ..Default::default()
    }));
    let v = MemView::new("global")
        .with_node(Node {
            status: "disconnected".into(),
            ..node("n0")
        })
        .with_node(node("n1"))
        .with_alloc(alloc("a0", &j, "n0", "running"))
        .with_alloc(alloc("a1", &j, "n1", "unknown"));
    let r = rec(&v, Some(&j), false);
    assert!(r.stop.is_empty(), "{:?}", stops(&r));
    assert!(r.place.is_empty());
    assert_eq!(r.disconnect, ["a0"]);
    // Its client has not reported it yet.
    assert!(r.reconnect.is_empty());
    assert_eq!(r.desired["g"].disconnect, 1);
    assert_eq!(r.desired["g"].ignore, 1);
}

// req: SCH-001 (as recorded: a system job is placed only where the constraints are met,
// but nothing stops on a node that changed and meets them no more; a new version that
// the node does not take stops the allocation there, with a place elsewhere or without)
#[test]
fn a_node_that_no_longer_matches_keeps_its_allocation() {
    let mut j = system();
    j.constraints = Some(vec![Constraint {
        l_target: "${attr.kernel.name}".into(),
        operand: "=".into(),
        r_target: "linux".into(),
    }]);
    let v_nodes = || {
        let mut windows = node("n0");
        windows.computed_class = "v1:windows".into();
        windows.attributes = Some(IndexMap::from([(
            "kernel.name".to_string(),
            "windows".to_string(),
        )]));
        [windows, node("n1")]
    };
    let [windows, linux] = v_nodes();
    let v = MemView::new("global")
        .with_node(windows)
        .with_node(linux)
        .with_alloc(alloc("a0", &j, "n0", "running"))
        .with_alloc(alloc("a1", &j, "n1", "running"));
    let r = rec(&v, Some(&j), false);
    assert!(r.stop.is_empty(), "{:?}", stops(&r));
    assert!(r.place.is_empty());
    assert_eq!(r.desired["g"].ignore, 2);

    for sysbatch in [false, true] {
        let old = Job {
            constraints: None,
            ..j.clone()
        };
        let new = Job {
            version: old.version + 1,
            ..j.clone()
        };
        let mut v = MemView::new("global");
        for n in v_nodes() {
            v = v.with_node(n);
        }
        let v = v.with_alloc(alloc("a0", &old, "n0", "running"));
        let r = rec(&v, Some(&new), sysbatch);
        assert_eq!(stops(&r), [("a0", StopReason::Destructive, false)]);
        assert_eq!(r.desired["g"].stop, 1);
        let on: Vec<_> = r.place.iter().map(|p| p.node.as_deref()).collect();
        assert_eq!(on, [Some("n1")]);
    }
}

// req: SCH-001 (system jobs run on all nodes of the job's pool)
#[test]
fn nodes_outside_the_pool_or_datacenters_get_nothing() {
    let v = MemView::new("global")
        .with_node(Node {
            node_pool: "gpu".into(),
            ..node("n0")
        })
        .with_node(Node {
            datacenter: "dc2".into(),
            ..node("n1")
        })
        .with_node(node("n2"));
    let r = rec(&v, Some(&system()), false);
    assert_eq!(pins(&r), ["n2"]);
}

// req: SCH-001 (stopping or purging a system job)
#[test]
fn a_stopped_job_stops_everything() {
    let j = system();
    let v = nodes(2)
        .with_alloc(alloc("a0", &j, "n0", "running"))
        .with_alloc(alloc("a1", &j, "n1", "complete"));
    let stopped = Job {
        stop: true,
        ..j.clone()
    };
    for r in [rec(&v, Some(&stopped), false), rec(&v, None, false)] {
        assert_eq!(stops(&r), [("a0", StopReason::JobStopped, false)]);
        assert!(r.place.is_empty());
    }
}

// req: SCH-001 (a group with count 0 or a removed group, plan Q26)
#[test]
fn zero_count_groups_stop() {
    let j = system();
    let v = nodes(2)
        .with_alloc(alloc("a0", &j, "n0", "running"))
        .with_alloc(Allocation {
            task_group: "old".into(),
            ..alloc("b0", &j, "n0", "running")
        });
    let mut zero = j.clone();
    zero.task_groups.as_mut().unwrap()[0].count = 0;
    let r = rec(&v, Some(&zero), false);
    assert_eq!(
        stops(&r),
        [
            ("a0", StopReason::Shrink, false),
            ("b0", StopReason::Shrink, false)
        ]
    );
    assert!(r.place.is_empty());
}

// req: SCH-001 (one allocation per node)
#[test]
fn duplicates_on_one_node_stop() {
    let j = system();
    let v = nodes(1)
        .with_alloc(Allocation {
            create_index: 5,
            ..alloc("a0", &j, "n0", "running")
        })
        .with_alloc(Allocation {
            create_index: 9,
            ..alloc("a1", &j, "n0", "running")
        });
    let r = rec(&v, Some(&j), false);
    assert_eq!(stops(&r), [("a0", StopReason::Shrink, false)]);
    // A newer version beats a higher create index.
    let new = next(&j, |_| {});
    let v = nodes(1)
        .with_alloc(Allocation {
            create_index: 5,
            ..alloc("a0", &new, "n0", "running")
        })
        .with_alloc(Allocation {
            create_index: 9,
            ..alloc("a1", &j, "n0", "running")
        });
    let r = rec(&v, Some(&new), false);
    assert_eq!(stops(&r), [("a1", StopReason::Shrink, false)]);
}

// req: SCH-001 (update max_parallel and stagger for system jobs, plan Q25)
#[test]
fn destructive_updates_are_paced_by_max_parallel() {
    let j = system();
    let mut v = nodes(4);
    for i in 0..4 {
        v = v.with_alloc(alloc(&format!("a{i}"), &j, &format!("n{i}"), "running"));
    }
    let strategy = |stagger, min_healthy_time| {
        next(&j, move |n| {
            n.update = UpdateStrategy {
                max_parallel: 1,
                stagger,
                min_healthy_time,
                ..Default::default()
            };
            n.task_groups.as_mut().unwrap()[0] = group("g", 200);
        })
    };
    let r = rec(&v, Some(&strategy(30 * SECOND, 10 * SECOND)), false);
    assert_eq!(stops(&r), [("a0", StopReason::Destructive, false)]);
    assert_eq!(
        r.place,
        [Place {
            group: "g".into(),
            name: "sys.g[0]".into(),
            index: 0,
            canary: false,
            previous: Some("a0".into()),
            reschedule: false,
            node: Some("n0".into()),
        }]
    );
    let later = |id: &str, at| Delayed {
        alloc_id: id.into(),
        at,
        reason: Later::RollingUpdate,
    };
    let at = NOW + 30 * SECOND;
    assert_eq!(
        r.delayed,
        [later("a1", at), later("a2", at), later("a3", at)]
    );
    assert_eq!(r.desired["g"].destructive_update, 1);
    assert_eq!(r.desired["g"].ignore, 3);
    assert_eq!(r.desired["g"].stop, 0);
    // Without a stagger, the next batch waits min_healthy_time.
    let r = rec(&v, Some(&strategy(0, 10 * SECOND)), false);
    assert_eq!(r.delayed[0].at, NOW + 10 * SECOND);
    // No update block: everything at once.
    let r = rec(
        &v,
        Some(&next(&j, |n| {
            n.task_groups.as_mut().unwrap()[0] = group("g", 200);
        })),
        false,
    );
    assert_eq!(pins(&r), ["n0", "n1", "n2", "n3"]);
    assert!(r.delayed.is_empty());
}

// req: SCH-001 (in-place updates are performed all at once)
#[test]
fn in_place_updates_happen_all_at_once() {
    let j = system();
    let mut v = nodes(4);
    for i in 0..4 {
        v = v.with_alloc(alloc(&format!("a{i}"), &j, &format!("n{i}"), "running"));
    }
    let new = next(&j, |n| {
        n.update = UpdateStrategy {
            max_parallel: 1,
            ..Default::default()
        };
        n.meta = Some(IndexMap::from([("k".to_string(), "v".to_string())]));
    });
    let r = rec(&v, Some(&new), false);
    assert_eq!(r.in_place, ["a0", "a1", "a2", "a3"]);
    assert!(r.stop.is_empty() && r.place.is_empty() && r.delayed.is_empty());
    assert_eq!(r.desired["g"].in_place_update, 4);
}

// req: SCH-001 (each group is compared with its own old version, also when the
// allocations share the old job)
#[test]
fn a_change_of_one_group_is_none_of_another() {
    let old = job("system", vec![group("g", 100), group("h", 100)]);
    let new = next(&old, |j| {
        let groups = j.task_groups.as_mut().unwrap();
        groups[0].meta = Some(IndexMap::from([("k".into(), "v".into())]));
        groups[1].tasks.as_mut().unwrap()[0].driver = "exec".into();
    });
    let shared = Arc::new(old.clone());
    let v = ["g", "h"].into_iter().fold(nodes(1), |v, name| {
        v.with_alloc(Allocation {
            name: format!("sys.{name}[0]"),
            task_group: name.into(),
            job: Some(Arc::clone(&shared)),
            ..alloc(name, &old, "n0", "running")
        })
    });
    let steps = &mut Steps::default();
    for r in [
        rec(&v, Some(&new), false),
        reconcile(&v, Some(&new), &eval("system"), None, NOW, steps),
    ] {
        assert_eq!(r.in_place, ["g"]);
    }
    // One outside of the groups is one of each.
    let new = next(&new, |j| j.affinities = Some(vec![]));
    for r in [
        rec(&v, Some(&new), false),
        reconcile(&v, Some(&new), &eval("system"), None, NOW, steps),
    ] {
        assert!(r.in_place.is_empty());
    }
}

// req: SCH-001 (system allocations run on every node, plan Q29)
#[test]
fn system_replaces_failed_allocations_on_their_node() {
    let j = system();
    let v = nodes(3)
        .with_alloc(alloc("a0", &j, "n0", "failed"))
        .with_alloc(alloc("a1", &j, "n1", "complete"))
        .with_alloc(Allocation {
            next_allocation: "a2x".into(),
            ..alloc("a2", &j, "n2", "failed")
        })
        .with_alloc(Allocation {
            previous_allocation: "a2".into(),
            ..alloc("a2x", &j, "n2", "running")
        });
    let r = rec(&v, Some(&j), false);
    assert_eq!(pins(&r), ["n0", "n1"]);
    let previous: Vec<_> = r.place.iter().map(|p| p.previous.as_deref()).collect();
    assert_eq!(previous, [Some("a0"), Some("a1")]);
    assert!(r.place.iter().all(|p| !p.reschedule));
    assert!(r.stop.is_empty());
}

// req: SCH-001 (the reconciler ends at the bound of the evaluation)
#[test]
fn it_stops_once_the_steps_are_spent() {
    let j = system();
    let v = nodes(4)
        .with_alloc(alloc("a0", &j, "n0", "running"))
        .with_alloc(alloc("a1", &j, "n1", "running"));
    let rec = |limit| {
        let mut m = Matcher::default();
        m.steps.limit(limit);
        let r = reconcile_system(&v, Some(&j), "default", &j.id, false, NOW, &mut m);
        (r.place.len(), m.steps)
    };
    let (placed, all) = rec(u64::MAX);
    assert_eq!(placed, 2);
    for limit in 0..all.used() {
        let (placed, steps) = rec(limit);
        assert!(steps.spent() && placed < 2, "{limit}");
    }
}

// req: SCH-001 (the latest of a node's ended allocations is replaced)
#[test]
fn the_latest_ended_allocation_is_the_previous_one() {
    let j = system();
    for (first, second, latest) in [(5, 3, "a1"), (3, 5, "a2")] {
        let ended = |id: &str, create_index| Allocation {
            create_index,
            ..alloc(id, &j, "n0", "failed")
        };
        let v = nodes(1)
            .with_alloc(ended("a1", first))
            .with_alloc(ended("a2", second));
        let r = rec(&v, Some(&j), false);
        assert_eq!(r.place.len(), 1);
        assert_eq!(r.place[0].previous.as_deref(), Some(latest));
    }
}

// req: SCH-001 (sysbatch: a task that exits is not restarted on that client)
#[test]
fn sysbatch_does_not_rerun_completed_allocations() {
    let j = job("sysbatch", vec![group("g", 100)]);
    let v = nodes(3)
        .with_alloc(alloc("a0", &j, "n0", "complete"))
        .with_alloc(alloc("a1", &j, "n1", "failed"));
    let r = rec(&v, Some(&j), true);
    assert_eq!(pins(&r), ["n2"]);
    assert!(r.stop.is_empty());
    assert_eq!(r.desired["g"].ignore, 2);
}

// req: SCH-001 (sysbatch runs a new job version again, plan Q29)
#[test]
fn sysbatch_reruns_after_a_job_update() {
    let j = job("sysbatch", vec![group("g", 100)]);
    let v = nodes(2)
        .with_alloc(alloc("a0", &j, "n0", "complete"))
        .with_alloc(alloc("a1", &j, "n1", "failed"));
    let new = next(&j, |n| n.task_groups.as_mut().unwrap()[0] = group("g", 200));
    let r = rec(&v, Some(&new), true);
    assert_eq!(pins(&r), ["n0", "n1"]);
    let previous: Vec<_> = r.place.iter().map(|p| p.previous.as_deref()).collect();
    assert_eq!(previous, [Some("a0"), Some("a1")]);
}

// --- `process` with system jobs (plan Task 30) ---

use ronin_scheduler::constraint::Matcher;
use ronin_scheduler::generic::{EvalInput, process};
use ronin_scheduler::plan::{EvalStatus, FollowUp, Outcome, Plan};
use ronin_scheduler::score::Algorithm;
use ronin_scheduler::select::SchedulerParams;
use ronin_scheduler::testing::Seeded;
use ronin_structs::{Deployment, DeploymentState, Evaluation};

fn eval(kind: &str) -> Evaluation {
    Evaluation {
        id: "e1".into(),
        namespace: "default".into(),
        job_id: "sys".into(),
        r#type: kind.into(),
        priority: 50,
        ..Default::default()
    }
}

fn run(v: &MemView, j: &Job, seed: u64) -> (Plan, Outcome) {
    let e = eval(&j.r#type);
    let input = EvalInput {
        eval: &e,
        job: Some(j),
        deployment: None,
        params: SchedulerParams {
            max_steps: u64::MAX,
            algorithm: Algorithm::Binpack,
            oversubscription: false,
            node_limit: 100,
            preemption: ronin_scheduler::select::Preemption::default(),
        },
        now: NOW,
    };
    process(v, &input, &Seeded::new(seed), &mut Matcher::default()).unwrap()
}

fn placed(p: &Plan) -> Vec<&str> {
    p.place
        .iter()
        .map(|a| a.placement.node_id.as_str())
        .collect()
}

/// An allocation of another job holding `cpu` MHz on `node`.
fn other(id: &str, node: &str, cpu: i64) -> Allocation {
    let mut a = alloc(id, &system(), node, "running");
    a.job_id = "other".into();
    a.job = None;
    a.allocated_resources
        .as_mut()
        .unwrap()
        .tasks
        .as_mut()
        .unwrap()
        .get_mut("t")
        .unwrap()
        .as_mut()
        .unwrap()
        .cpu
        .cpu_shares = cpu;
    a
}

// req: SCH-001 (a stopped system or sysbatch job's `job-deregister`
// evaluation is of type `service` and runs the service scheduler: every
// group annotated, all zeros but its stops, and queued 0; recorded
// `backlog` `sy-stop-done`, `sb-stop-done`, plan Q126)
#[test]
fn a_service_deregister_of_a_system_job_runs_the_service_scheduler() {
    for kind in ["system", "sysbatch"] {
        let j = job(kind, vec![group("g", 100)]);
        let stopped = Job {
            stop: true,
            ..j.clone()
        };
        let e = Evaluation {
            triggered_by: "job-deregister".into(),
            ..eval("service")
        };
        let input = EvalInput {
            eval: &e,
            job: Some(&stopped),
            deployment: None,
            params: SchedulerParams {
                max_steps: u64::MAX,
                algorithm: Algorithm::Binpack,
                oversubscription: false,
                node_limit: 100,
                preemption: ronin_scheduler::select::Preemption::default(),
            },
            now: NOW,
        };
        let (p, o) = process(&nodes(2), &input, &Seeded::new(1), &mut Matcher::default()).unwrap();
        assert!(p.place.is_empty() && p.stop.is_empty(), "{kind}");
        let desired = o.annotations.desired_tg_updates.as_ref().unwrap();
        let g = desired["g"].as_ref().unwrap();
        assert_eq!((g.place, g.stop, g.ignore), (0, 0, 0), "{kind}");
        assert_eq!(o.queued.get("g"), Some(&0), "{kind}");
        assert_eq!(o.status, EvalStatus::Complete);
        // An evaluation without a type falls back to the job's: the
        // system scheduler, which annotates no group of a stopped job.
        let untyped = Evaluation {
            r#type: String::new(),
            ..e.clone()
        };
        let input = EvalInput {
            eval: &untyped,
            ..input
        };
        let (_, o) = process(&nodes(2), &input, &Seeded::new(1), &mut Matcher::default()).unwrap();
        let desired = o.annotations.desired_tg_updates.unwrap_or_default();
        assert!(!desired.contains_key("g"), "{kind}");
    }
}

// req: SCH-001 (a system job stopped and registered again before its
// `service` `job-deregister` evaluation runs is live: the system scheduler
// places it on every node, not `Count` allocations as the service
// scheduler would; plan Q137, provisional, consistent with the 2.0.7
// probe in docs/protocol/http-api.md)
#[test]
fn a_service_deregister_of_a_live_system_job_runs_the_system_scheduler() {
    for kind in ["system", "sysbatch"] {
        let j = job(kind, vec![group("g", 100)]);
        let e = Evaluation {
            triggered_by: "job-deregister".into(),
            ..eval("service")
        };
        let input = EvalInput {
            eval: &e,
            job: Some(&j),
            deployment: None,
            params: SchedulerParams {
                max_steps: u64::MAX,
                algorithm: Algorithm::Binpack,
                oversubscription: false,
                node_limit: 100,
                preemption: ronin_scheduler::select::Preemption::default(),
            },
            now: NOW,
        };
        let (p, o) = process(&nodes(3), &input, &Seeded::new(1), &mut Matcher::default()).unwrap();
        assert_eq!(placed(&p), ["n0", "n1", "n2"], "{kind}");
        assert_eq!(o.status, EvalStatus::Complete);
    }
}

// req: SCH-001 (system and sysbatch evaluations end to end)
#[test]
fn a_system_job_is_placed_on_every_node_and_complete() {
    for kind in ["system", "sysbatch"] {
        let j = job(kind, vec![group("g", 100)]);
        let (p, o) = run(&nodes(3), &j, 1);
        assert_eq!(placed(&p), ["n0", "n1", "n2"], "{kind}");
        assert_eq!(o.status, EvalStatus::Complete);
        assert!(o.failed_tg_allocs.is_empty());
        assert!(o.blocked.is_none());
        assert_eq!(o.queued, IndexMap::from([("g".to_string(), 0)]));
        assert!(p.place.iter().all(|a| !a.in_deployment));
    }
}

// req: SCH-001 (a node without room is a failed placement, plan Q30)
#[test]
fn a_full_node_is_a_failed_placement() {
    let mut j = system();
    j.constraints = Some(vec![Constraint {
        l_target: "${attr.kernel.name}".into(),
        operand: "=".into(),
        r_target: "linux".into(),
    }]);
    let mut windows = node("n3");
    windows.computed_class = "v1:windows".into();
    windows.attributes = Some(IndexMap::from([(
        "kernel.name".to_string(),
        "windows".to_string(),
    )]));
    let v = nodes(3)
        .with_node(windows)
        .with_alloc(other("x", "n1", 1000));
    let (p, o) = run(&v, &j, 1);
    assert_eq!(placed(&p), ["n0", "n2"]);
    assert_eq!(o.status, EvalStatus::Complete);
    assert_eq!(o.failed_tg_allocs.len(), 1);
    let m = &o.failed_tg_allocs["g"];
    assert_eq!(m.nodes_exhausted, 1);
    assert_eq!(m.coalesced_failures, 0);
    assert_eq!(o.queued["g"], 1);
    assert!(o.blocked.is_some());
}

// req: SCH-001 (an update that cannot be placed keeps the old allocation)
#[test]
fn an_unplaceable_system_update_keeps_the_old_allocation() {
    let j = system();
    let v = nodes(1)
        .with_alloc(alloc("a0", &j, "n0", "running"))
        .with_alloc(other("x", "n0", 850));
    let new = next(&j, |n| n.task_groups.as_mut().unwrap()[0] = group("g", 200));
    let (p, o) = run(&v, &new, 1);
    assert!(p.place.is_empty());
    assert!(p.stop.is_empty());
    assert_eq!(o.queued["g"], 1);
}

// req: SCH-001 (a destructive system update reuses its node's room)
#[test]
fn system_updates_reuse_their_node() {
    let j = system();
    let v = nodes(1)
        .with_alloc(alloc("a0", &j, "n0", "running"))
        .with_alloc(other("x", "n0", 750));
    let new = next(&j, |n| n.task_groups.as_mut().unwrap()[0] = group("g", 200));
    let (p, o) = run(&v, &new, 1);
    assert_eq!(placed(&p), ["n0"]);
    assert_eq!(p.place[0].place.previous.as_deref(), Some("a0"));
    let stopped: Vec<_> = p
        .stop
        .iter()
        .map(|s| (s.alloc_id.as_str(), s.reason))
        .collect();
    assert_eq!(stopped, [("a0", StopReason::Destructive)]);
    assert!(o.failed_tg_allocs.is_empty());
}

// req: SCH-001 (system updates in batches of max_parallel, plan Q25)
#[test]
fn paced_updates_become_a_followup() {
    let j = system();
    let mut v = nodes(3);
    for i in 0..3 {
        v = v.with_alloc(alloc(&format!("a{i}"), &j, &format!("n{i}"), "running"));
    }
    let new = next(&j, |n| {
        n.update = UpdateStrategy {
            max_parallel: 1,
            stagger: 30 * SECOND,
            ..Default::default()
        };
        n.task_groups.as_mut().unwrap()[0] = group("g", 200);
    });
    let (p, o) = run(&v, &new, 1);
    assert_eq!(placed(&p), ["n0"]);
    assert_eq!(
        o.followups,
        [FollowUp {
            at: NOW + 30 * SECOND,
            reason: Later::RollingUpdate,
            alloc_ids: vec!["a1".into(), "a2".into()],
        }]
    );
}

// req: SCH-001 (no deployments for system jobs, plan Q25)
#[test]
fn system_plans_create_no_deployment() {
    let j = Job {
        update: UpdateStrategy {
            max_parallel: 1,
            canary: 50,
            ..Default::default()
        },
        ..system()
    };
    let (p, _) = run(&nodes(2), &j, 1);
    assert!(p.deployment.is_none());
    assert!(p.cancel_deployment.is_none());
    assert_eq!(placed(&p), ["n0", "n1"]);
    assert!(p.place.iter().all(|a| !a.place.canary && !a.in_deployment));
    // A running deployment of the version does not track system placements.
    let d = Deployment {
        id: "d1".into(),
        status: "running".into(),
        job_version: j.version,
        task_groups: Some(IndexMap::from([(
            "g".to_string(),
            Some(DeploymentState::default()),
        )])),
        ..Default::default()
    };
    let e = eval("system");
    let input = EvalInput {
        eval: &e,
        job: Some(&j),
        deployment: Some(&d),
        params: SchedulerParams {
            max_steps: u64::MAX,
            algorithm: Algorithm::Binpack,
            oversubscription: false,
            node_limit: 100,
            preemption: ronin_scheduler::select::Preemption::default(),
        },
        now: NOW,
    };
    let (p, _) = process(&nodes(2), &input, &Seeded::new(1), &mut Matcher::default()).unwrap();
    assert_eq!(placed(&p), ["n0", "n1"]);
    assert!(p.place.iter().all(|a| !a.in_deployment));
}

// req: SCH-004 (the same seed gives the same system plan)
#[test]
fn same_seed_same_system_plan() {
    let j = job("system", vec![group("g", 100), group("h", 300)]);
    let v = nodes(6).with_alloc(other("x", "n2", 800));
    assert_eq!(run(&v, &j, 7), run(&v, &j, 7));
}

// req: SCH-001 (nodes that take no new work hold their old version, review C1)
#[test]
fn updates_wait_on_nodes_that_take_no_new_work() {
    let j = system();
    let mut v = MemView::new("global")
        .with_node(Node {
            scheduling_eligibility: "ineligible".into(),
            ..node("n0")
        })
        .with_node(node("n1"))
        .with_node(node("n2"));
    for i in 0..3 {
        v = v.with_alloc(alloc(&format!("a{i}"), &j, &format!("n{i}"), "running"));
    }
    let new = next(&j, |n| {
        n.update = UpdateStrategy {
            max_parallel: 1,
            stagger: 30 * SECOND,
            ..Default::default()
        };
        n.task_groups.as_mut().unwrap()[0] = group("g", 200);
    });
    let r = rec(&v, Some(&new), false);
    assert_eq!(stops(&r), [("a1", StopReason::Destructive, false)]);
    assert_eq!(pins(&r), ["n1"]);
    let delayed: Vec<&str> = r.delayed.iter().map(|d| d.alloc_id.as_str()).collect();
    assert_eq!(delayed, ["a2"]);
    assert_eq!(r.desired["g"].ignore, 2);
    let (p, o) = run(&v, &new, 1);
    assert_eq!(placed(&p), ["n1"]);
    assert!(o.failed_tg_allocs.is_empty());
    assert!(o.blocked.is_none());
}

// req: SCH-001 (an allocation is stopped or marked, never both, review I2)
#[test]
fn disconnected_allocations_on_mismatched_nodes_only_stop() {
    let mut j = system();
    j.task_groups.as_mut().unwrap()[0].disconnect = Some(Box::new(DisconnectStrategy {
        lost_after: 60 * SECOND,
        ..Default::default()
    }));
    j.constraints = Some(vec![Constraint {
        l_target: "${attr.kernel.name}".into(),
        operand: "=".into(),
        r_target: "windows".into(),
    }]);
    let old = Job {
        constraints: None,
        ..j.clone()
    };
    j.version += 1;
    let v = MemView::new("global")
        .with_node(Node {
            status: "disconnected".into(),
            ..node("n0")
        })
        .with_node(node("n1"))
        .with_alloc(alloc("a0", &old, "n0", "running"))
        .with_alloc(alloc("a1", &old, "n1", "unknown"));
    let r = rec(&v, Some(&j), false);
    assert_eq!(
        stops(&r),
        [
            ("a0", StopReason::Destructive, false),
            ("a1", StopReason::Destructive, false)
        ]
    );
    assert!(r.disconnect.is_empty());
    assert!(r.reconnect.is_empty());
    assert_eq!(r.desired["g"].disconnect, 0);
    assert_eq!(r.desired["g"].reconnect, 0);
}

// req: SCH-001 (a briefly unhealthy driver does not stop system allocations)
#[test]
fn an_unhealthy_driver_keeps_running_allocations() {
    let j = system();
    let mut sick = node("n0");
    sick.drivers.as_mut().unwrap()["docker"]
        .as_mut()
        .unwrap()
        .healthy = false;
    let v = MemView::new("global")
        .with_node(sick)
        .with_alloc(alloc("a0", &j, "n0", "running"));
    let r = rec(&v, Some(&j), false);
    assert!(r.stop.is_empty(), "{:?}", stops(&r));
    assert!(r.place.is_empty());
}

// req: SCH-001 (process runs sysbatch jobs as sysbatch)
#[test]
fn process_does_not_rerun_a_finished_sysbatch_job() {
    let j = job("sysbatch", vec![group("g", 100)]);
    let v = nodes(2).with_alloc(alloc("a0", &j, "n0", "complete"));
    let (p, _) = run(&v, &j, 1);
    assert_eq!(placed(&p), ["n1"]);
    // As a system job, the finished node would run it again.
    let s = Job {
        r#type: "system".into(),
        ..j.clone()
    };
    let (p, _) = run(&v, &s, 1);
    assert_eq!(placed(&p), ["n0", "n1"]);
}

// req: SCH-003 (preemption is on for system jobs by default)
#[test]
fn a_system_job_preempts_by_default() {
    let batch = Job {
        id: "low".into(),
        namespace: "default".into(),
        r#type: "batch".into(),
        priority: 20,
        ..Default::default()
    };
    let victim = Allocation {
        id: "victim".into(),
        name: "low.g[0]".into(),
        job_id: "low".into(),
        job: Some(Arc::new(batch)),
        allocated_resources: Some(Box::new(AllocatedResources {
            tasks: Some(IndexMap::from([(
                "t".to_string(),
                Some(AllocatedTaskResources {
                    cpu: AllocatedCpuResources {
                        cpu_shares: 1000,
                        ..Default::default()
                    },
                    ..Default::default()
                }),
            )])),
            ..Default::default()
        })),
        ..alloc("victim", &system(), "n0", "running")
    };
    let v = nodes(1).with_alloc(victim);
    let j = Job {
        priority: 50,
        ..system()
    };
    let e = eval("system");
    let input = EvalInput {
        eval: &e,
        job: Some(&j),
        deployment: None,
        params: SchedulerParams::of(&ronin_scheduler::select::nomad_defaults(), None),
        now: NOW,
    };
    let (p, o) = process(&v, &input, &Seeded::new(1), &mut Matcher::default()).unwrap();
    assert_eq!(placed(&p), ["n0"]);
    assert_eq!(p.place[0].placement.preempted, ["victim"]);
    assert!(o.failed_tg_allocs.is_empty());
    // With the Rust default (preemption off) the node stays full.
    let (p, o) = run(&v, &j, 1);
    assert!(p.place.is_empty());
    assert_eq!(o.failed_tg_allocs.len(), 1);
}
