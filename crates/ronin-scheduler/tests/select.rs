//! Node selection: feasibility, fit, scores and node limits (public
//! scheduling, affinity and scheduler configuration docs).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)] // test-only

use std::sync::Arc;

use indexmap::IndexMap;
use ronin_scheduler::score::Algorithm;
use ronin_scheduler::select::{Preemption, SchedulerParams, nomad_defaults, select};
use ronin_scheduler::testing::{MemView, Seeded};
use ronin_structs::{
    Affinity, AllocMetric, AllocatedCpuResources, AllocatedMemoryResources, AllocatedResources,
    AllocatedTaskResources, Allocation, DriverInfo, Job, NetworkResource, Node, NodeCpuResources,
    NodeDiskResources, NodeMemoryResources, NodePool, NodePoolSchedulerConfiguration,
    NodeResources, Port, PreemptionConfig, Resources, SchedulerConfiguration, Task, TaskGroup,
};

fn node(id: &str, memory: i64) -> Node {
    Node {
        id: id.into(),
        name: id.into(),
        status: "ready".into(),
        scheduling_eligibility: "eligible".into(),
        node_pool: "default".into(),
        datacenter: "dc1".into(),
        node_class: "std".into(),
        computed_class: "v1:std".into(),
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
                cpu_shares: 4000,
                ..Default::default()
            },
            memory: NodeMemoryResources { memory_mb: memory },
            disk: NodeDiskResources { disk_mb: 10_000 },
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn job(kind: &str, count: i64) -> Job {
    Job {
        id: "web".into(),
        namespace: "default".into(),
        r#type: kind.into(),
        task_groups: Some(vec![group(count)]),
        ..Default::default()
    }
}

fn group(count: i64) -> TaskGroup {
    TaskGroup {
        name: "g".into(),
        count,
        tasks: Some(vec![Task {
            name: "t".into(),
            driver: "docker".into(),
            resources: Some(Box::new(Resources {
                cpu: 100,
                memory_mb: 256,
                ..Default::default()
            })),
            ..Default::default()
        }]),
        ..Default::default()
    }
}

fn params() -> SchedulerParams {
    SchedulerParams {
        algorithm: Algorithm::Binpack,
        oversubscription: false,
        node_limit: 100,
        preemption: Preemption::default(),
        max_steps: u64::MAX,
    }
}

/// A live allocation of another job using `memory` on `node`.
fn busy(node: &str, memory: i64) -> Allocation {
    Allocation {
        id: format!("busy-{node}"),
        node_id: node.into(),
        namespace: "default".into(),
        job_id: "other".into(),
        task_group: "o".into(),
        desired_status: "run".into(),
        client_status: "running".into(),
        allocated_resources: Some(Box::new(AllocatedResources {
            tasks: Some(IndexMap::from([(
                "t".to_string(),
                Some(AllocatedTaskResources {
                    cpu: AllocatedCpuResources {
                        cpu_shares: 0,
                        ..Default::default()
                    },
                    memory: AllocatedMemoryResources {
                        memory_mb: memory,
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

fn cluster(n: usize) -> MemView {
    let mut v = MemView::new("global");
    for i in 0..n {
        v = v.with_node(node(&format!("n{i:02}"), 8192));
    }
    v
}

fn planned() -> std::collections::HashMap<String, ronin_scheduler::capacity::Usage> {
    std::collections::HashMap::new()
}

fn run(v: &MemView, j: &Job, p: &SchedulerParams, seed: u64) -> (Option<String>, AllocMetric) {
    let g = &j.task_groups.as_ref().unwrap()[0];
    let mut m = AllocMetric::default();
    let placed = select(
        v,
        j,
        g,
        &[],
        &planned(),
        None,
        p,
        &Seeded::new(seed),
        &mut m,
    );
    (placed.map(|p| p.node_id), m)
}

fn scored(m: &AllocMetric) -> usize {
    m.score_meta_data.as_ref().map_or(0, Vec::len)
}

// req: SCH-003 (ranking: bin-pack)
#[test]
fn the_best_scored_node_wins() {
    let v = MemView::new("global")
        .with_node(node("empty", 8192))
        .with_node(node("half", 8192))
        .with_alloc(busy("half", 4096));
    for seed in 0..5 {
        let (placed, m) = run(&v, &job("service", 1), &params(), seed);
        assert_eq!(placed.as_deref(), Some("half"), "seed {seed}");
        let meta = m.score_meta_data.unwrap();
        assert_eq!(meta[0].node_id, "half");
        assert!(meta[0].norm_score >= meta[1].norm_score);
        assert!(meta[0].scores.as_ref().unwrap().contains_key("binpack"));
    }
    // Spread prefers the empty one.
    let spread = SchedulerParams {
        algorithm: Algorithm::Spread,
        ..params()
    };
    assert_eq!(
        run(&v, &job("service", 1), &spread, 0).0.as_deref(),
        Some("empty")
    );
}

// req: SCH-003 (limit iterator)
#[test]
fn batch_scores_two_nodes() {
    let (placed, m) = run(&cluster(5), &job("batch", 1), &params(), 1);
    assert!(placed.is_some());
    assert_eq!(scored(&m), 2);
    assert_eq!(
        scored(&run(&cluster(5), &job("sysbatch", 1), &params(), 1).1),
        2
    );
}

// req: SCH-003 (limit iterator)
#[test]
fn service_scores_log2_nodes() {
    assert_eq!(
        scored(&run(&cluster(16), &job("service", 1), &params(), 1).1),
        4
    );
    assert_eq!(
        scored(&run(&cluster(20), &job("service", 1), &params(), 1).1),
        5
    );
    assert_eq!(
        scored(&run(&cluster(1), &job("service", 1), &params(), 1).1),
        1
    );
    assert_eq!(
        scored(&run(&cluster(3), &job("service", 1), &params(), 1).1),
        2
    );
}

// req: SCH-003 (NodeLimitForFeasibilityChecks)
#[test]
fn affinity_scores_up_to_the_group_count_and_the_limit() {
    let mut j = job("service", 6);
    j.affinities = Some(vec![Affinity {
        l_target: "${node.datacenter}".into(),
        operand: "=".into(),
        r_target: "dc1".into(),
        weight: 50,
    }]);
    // The group count, above log2(10) rounded up (4).
    assert_eq!(scored(&run(&cluster(10), &j, &params(), 1).1), 6);
    let tight = SchedulerParams {
        node_limit: 5,
        ..params()
    };
    assert_eq!(scored(&run(&cluster(10), &j, &tight, 1).1), 5);
    // Never below the limit without preferences.
    let tighter = SchedulerParams {
        node_limit: 2,
        ..params()
    };
    assert_eq!(scored(&run(&cluster(10), &j, &tighter, 1).1), 4);
    let m = run(&cluster(10), &j, &params(), 1).1;
    let first = &m.score_meta_data.unwrap()[0];
    assert_eq!(first.scores.as_ref().unwrap()["node-affinity"], 1.0);
}

// req: SCH-005 (resources: exhaustion metrics)
#[test]
fn exhaustion_is_counted_by_dimension_and_class() {
    let mut ports = job("service", 1);
    ports.task_groups.as_mut().unwrap()[0].networks = Some(vec![NetworkResource {
        reserved_ports: Some(vec![Port {
            label: "http".into(),
            value: 80,
            ..Default::default()
        }]),
        ..Default::default()
    }]);
    let v = MemView::new("global")
        .with_node(node("small", 100))
        .with_node(Node {
            node_class: "big".into(),
            computed_class: "v1:big".into(),
            ..node("noports", 8192)
        });
    let (placed, m) = run(&v, &ports, &params(), 1);
    assert_eq!(placed, None);
    assert_eq!(m.nodes_evaluated, 2);
    assert_eq!(m.nodes_exhausted, 2);
    let mut dims = m.dimension_exhausted.unwrap();
    dims.sort_keys();
    assert_eq!(
        dims,
        IndexMap::from([
            ("memory".to_string(), 1),
            ("network: host network default".to_string(), 1)
        ])
    );
    let mut classes = m.class_exhausted.unwrap();
    classes.sort_keys();
    assert_eq!(
        classes,
        IndexMap::from([("big".to_string(), 1), ("std".to_string(), 1)])
    );
}

// req: SCH-002 (feasibility metrics through selection)
#[test]
fn no_fitting_node_returns_none_with_metrics() {
    let v = MemView::new("global").with_node(Node {
        status: "down".into(),
        ..node("down", 8192)
    });
    let (placed, m) = run(&v, &job("service", 1), &params(), 1);
    assert_eq!(placed, None);
    assert_eq!((m.nodes_evaluated, m.nodes_filtered), (1, 1));
    assert_eq!(scored(&m), 0);
    assert_eq!(
        run(&MemView::new("global"), &job("service", 1), &params(), 1).0,
        None
    );
}

// req: SCH-003 (seeded randomness)
#[test]
fn the_same_seed_picks_the_same_node() {
    let v = cluster(30);
    let j = job("batch", 1);
    let picks: Vec<Option<String>> = (0..8).map(|s| run(&v, &j, &params(), s).0).collect();
    for (s, pick) in picks.iter().enumerate() {
        assert_eq!(&run(&v, &j, &params(), s as u64).0, pick);
    }
    let distinct: std::collections::BTreeSet<_> = picks.iter().collect();
    assert!(distinct.len() > 1, "seeds should spread picks: {picks:?}");
}

// req: SCH-003 (scheduler_algorithm, per node pool)
#[test]
fn params_take_pool_overrides() {
    let cfg = SchedulerConfiguration {
        scheduler_algorithm: "spread".into(),
        memory_oversubscription_enabled: true,
        node_limit_for_feasibility_checks: 0,
        preemption_config: PreemptionConfig::default(),
        ..Default::default()
    };
    let p = SchedulerParams::of(&cfg, None);
    assert_eq!(
        (p.algorithm, p.oversubscription, p.node_limit),
        (Algorithm::Spread, true, 100)
    );
    let pool = NodePool {
        name: "gpu".into(),
        scheduler_configuration: Some(Box::new(NodePoolSchedulerConfiguration {
            scheduler_algorithm: "binpack".into(),
            memory_oversubscription_enabled: Some(false),
        })),
        ..Default::default()
    };
    let p = SchedulerParams::of(&cfg, Some(&pool));
    assert_eq!(
        (p.algorithm, p.oversubscription),
        (Algorithm::Binpack, false)
    );
    let unset = NodePool {
        scheduler_configuration: Some(Box::new(NodePoolSchedulerConfiguration::default())),
        ..pool
    };
    let p = SchedulerParams::of(&SchedulerConfiguration::default(), Some(&unset));
    assert_eq!(
        (p.algorithm, p.oversubscription, p.node_limit),
        (Algorithm::Binpack, false, 100)
    );
    let limited = SchedulerConfiguration {
        node_limit_for_feasibility_checks: 7,
        ..Default::default()
    };
    assert_eq!(SchedulerParams::of(&limited, None).node_limit, 7);
}

fn reschedule_tracker(prev: &[&str]) -> ronin_structs::RescheduleTracker {
    ronin_structs::RescheduleTracker {
        events: Some(
            prev.iter()
                .map(|n| ronin_structs::RescheduleEvent {
                    prev_node_id: (*n).into(),
                    ..Default::default()
                })
                .collect(),
        ),
        ..Default::default()
    }
}

// req: SCH-003 (ranking: proposed placements, job anti-affinity, reschedule penalty)
#[test]
fn proposed_placements_and_previous_nodes_count_against_a_node() {
    use ronin_scheduler::distinct::Proposed;
    let v = cluster(2);
    let j = job("service", 4);
    let g = &j.task_groups.as_ref().unwrap()[0];
    // n00 already has three of the group proposed; n01 is preferred.
    let planned = [
        Proposed {
            node_id: "n00",
            task_group: "g",
        },
        Proposed {
            node_id: "n00",
            task_group: "g",
        },
        Proposed {
            node_id: "n00",
            task_group: "g",
        },
        Proposed {
            node_id: "n01",
            task_group: "other",
        },
    ];
    let mut m = AllocMetric::default();
    let placed = select(
        &v,
        &j,
        g,
        &planned,
        &std::collections::HashMap::new(),
        None,
        &params(),
        &Seeded::new(1),
        &mut m,
    )
    .unwrap();
    assert_eq!(placed.node_id, "n01");
    let meta = m.score_meta_data.unwrap();
    let n00 = meta.iter().find(|s| s.node_id == "n00").unwrap();
    assert_eq!(n00.scores.as_ref().unwrap()["job-anti-affinity"], -0.75);

    // The rescheduled allocation's node and its earlier nodes are penalised.
    let previous = Allocation {
        node_id: "n00".into(),
        reschedule_tracker: Some(Box::new(reschedule_tracker(&["n01"]))),
        ..Default::default()
    };
    let mut m = AllocMetric::default();
    select(
        &v,
        &j,
        g,
        &[],
        &std::collections::HashMap::new(),
        Some(&previous),
        &params(),
        &Seeded::new(1),
        &mut m,
    )
    .unwrap();
    for s in m.score_meta_data.unwrap() {
        assert_eq!(
            s.scores.unwrap()["node-reschedule-penalty"],
            -1.0,
            "{}",
            s.node_id
        );
    }
}

// req: SCH-003 (ranking: spread)
#[test]
fn group_spreads_and_task_affinities_score_and_limit() {
    let mut v = MemView::new("global");
    for (id, dc) in [("a1", "dc1"), ("a2", "dc1"), ("b1", "dc2"), ("x1", "eu1")] {
        v = v.with_node(Node {
            datacenter: dc.into(),
            ..node(id, 8192)
        });
    }
    // One allocation of the job already runs in dc1.
    v = v.with_alloc(Allocation {
        job_id: "web".into(),
        task_group: "g".into(),
        ..busy("a1", 0)
    });
    let mut j = job("service", 2);
    j.datacenters = Some(vec!["dc*".into()]);
    {
        let g = &mut j.task_groups.as_mut().unwrap()[0];
        g.spreads = Some(vec![ronin_structs::Spread {
            attribute: "${node.datacenter}".into(),
            weight: 100,
            spread_target: None,
        }]);
        g.tasks.as_mut().unwrap()[0].affinities = Some(vec![Affinity {
            l_target: "${node.datacenter}".into(),
            operand: "=".into(),
            r_target: "dc2".into(),
            weight: 10,
        }]);
    }
    let (placed, m) = run(&v, &j, &params(), 3);
    // Spread and affinity both favour dc2.
    assert_eq!(placed.as_deref(), Some("b1"));
    // With preferences: the group count (2) nodes are scored.
    assert_eq!(scored(&m), 2);
}

// req: SCH-003 (limit iterator)
#[test]
fn the_service_limit_counts_only_nodes_in_scope() {
    let mut v = cluster(4);
    for i in 0..12 {
        v = v.with_node(Node {
            node_pool: "other".into(),
            ..node(&format!("p{i:02}"), 8192)
        });
    }
    // 4 nodes in scope: log2 = 2.
    assert_eq!(scored(&run(&v, &job("service", 1), &params(), 1).1), 2);
}

/// One node per dimension, each with room for two allocations of the
/// group but not three.
fn tight_cluster() -> MemView {
    let mut cpu = node("cpu", 8192);
    cpu.node_resources.as_mut().unwrap().cpu.cpu_shares = 250;
    let memory = node("memory", 600);
    let mut disk = node("disk", 8192);
    disk.node_resources.as_mut().unwrap().disk.disk_mb = 700;
    MemView::new("global")
        .with_node(cpu)
        .with_node(memory)
        .with_node(disk)
}

fn disk_job() -> Job {
    let mut j = job("service", 3);
    j.task_groups.as_mut().unwrap()[0].ephemeral_disk =
        Some(Box::new(ronin_structs::EphemeralDisk {
            size_mb: 300,
            ..Default::default()
        }));
    j
}

// req: SCH-005 (resources: placements in the plan)
#[test]
fn placements_in_the_plan_use_up_the_node() {
    use ronin_scheduler::distinct::Proposed;
    let all = tight_cluster();
    let j = disk_job();
    let g = &j.task_groups.as_ref().unwrap()[0];
    for node in ["cpu", "memory", "disk"] {
        // Only that node, so the node limit does not stop before it.
        let only = all.nodes.iter().find(|n| n.id == node).unwrap();
        let v = MemView::new("global").with_node((**only).clone());
        let mut plan = planned();
        let mut proposed = vec![];
        let mut placed = 0;
        for _ in 0..3 {
            let mut m = AllocMetric::default();
            match select(
                &v,
                &j,
                g,
                &proposed,
                &plan,
                None,
                &params(),
                &Seeded::new(1),
                &mut m,
            ) {
                Some(p) => {
                    plan.entry(p.node_id.clone()).or_default().add(&p.usage());
                    proposed.push(Proposed {
                        node_id: node,
                        task_group: "g",
                    });
                    placed += 1;
                }
                None => assert_eq!(m.dimension_exhausted.unwrap()[node], 1, "{node}"),
            }
        }
        assert_eq!(placed, 2, "{node}");
    }
}

/// A group of `count` with a static port, two cores and a GPU.
fn exclusive_job(count: i64) -> Job {
    let mut j = job("service", count);
    let g = &mut j.task_groups.as_mut().unwrap()[0];
    g.networks = Some(vec![NetworkResource {
        reserved_ports: Some(vec![Port {
            label: "http".into(),
            value: 80,
            ..Default::default()
        }]),
        ..Default::default()
    }]);
    let res = g.tasks.as_mut().unwrap()[0].resources.as_mut().unwrap();
    res.cpu = 0;
    res.cores = 2;
    res.devices = Some(vec![ronin_structs::RequestedDevice {
        name: "gpu".into(),
        count: 1,
        ..Default::default()
    }]);
    j
}

/// A node with a network, four cores and two GPUs.
fn rich_node(cores: u16, gpus: usize) -> Node {
    let mut n = node("rich", 8192);
    let res = n.node_resources.as_mut().unwrap();
    res.cpu.total_cpu_cores = cores;
    res.cpu.reservable_cpu_cores = Some((0..cores).collect());
    res.node_networks = Some(vec![ronin_structs::NodeNetworkResource {
        addresses: Some(vec![ronin_structs::NodeNetworkAddress {
            alias: "default".into(),
            address: "10.0.0.1".into(),
            ..Default::default()
        }]),
        ..Default::default()
    }]);
    res.devices = Some(vec![ronin_structs::NodeDeviceResource {
        vendor: "nvidia".into(),
        r#type: "gpu".into(),
        name: "a100".into(),
        instances: Some(
            (0..gpus)
                .map(|i| ronin_structs::NodeDevice {
                    id: format!("g{i}"),
                    healthy: true,
                    ..Default::default()
                })
                .collect(),
        ),
        ..Default::default()
    }]);
    n
}

// req: SCH-005 (network, cores, devices: placements in the plan)
#[test]
fn a_planned_placement_holds_its_port_cores_and_devices() {
    use ronin_scheduler::distinct::Proposed;
    for (n, dimension) in [
        (rich_node(8, 4), "network: port http"),
        (rich_node(2, 4), "cores"),
        (rich_node(8, 1), "devices: gpu"),
    ] {
        let mut free = n.clone();
        if dimension != "network: port http" {
            // Without the static port, so another resource runs out.
            free.id = "rich".into();
        }
        let mut j = exclusive_job(2);
        if dimension != "network: port http" {
            j.task_groups.as_mut().unwrap()[0].networks = None;
        }
        let g = &j.task_groups.as_ref().unwrap()[0];
        let v = MemView::new("global").with_node(free);
        let mut m = AllocMetric::default();
        let first = select(
            &v,
            &j,
            g,
            &[],
            &planned(),
            None,
            &params(),
            &Seeded::new(1),
            &mut m,
        )
        .unwrap();
        let mut plan = planned();
        plan.insert(first.node_id.clone(), first.usage());
        let proposed = [Proposed {
            node_id: "rich",
            task_group: "g",
        }];
        let mut m = AllocMetric::default();
        assert!(
            select(
                &v,
                &j,
                g,
                &proposed,
                &plan,
                None,
                &params(),
                &Seeded::new(2),
                &mut m
            )
            .is_none(),
            "{dimension}"
        );
        assert_eq!(m.dimension_exhausted.unwrap()[dimension], 1);
    }
}

// req: SCH-005 (resources: cores take their MHz)
#[test]
fn reserved_cores_take_their_share_of_the_cpu() {
    let mut n = rich_node(4, 0);
    n.node_resources.as_mut().unwrap().cpu.cpu_shares = 4000;
    let mut j = exclusive_job(1);
    {
        let g = &mut j.task_groups.as_mut().unwrap()[0];
        g.networks = None;
        g.tasks.as_mut().unwrap()[0]
            .resources
            .as_mut()
            .unwrap()
            .devices = None;
    }
    let g = &j.task_groups.as_ref().unwrap()[0];
    let v = MemView::new("global").with_node(n);
    let mut m = AllocMetric::default();
    let p = select(
        &v,
        &j,
        g,
        &[],
        &planned(),
        None,
        &params(),
        &Seeded::new(1),
        &mut m,
    )
    .unwrap();
    assert_eq!(p.cpu_mhz, 2000);
    assert_eq!(p.usage().cpu_mhz, 2000);
}

// req: SCH-005 (resources: old clients)
#[test]
fn a_node_without_resources_is_never_chosen() {
    let mut j = job("service", 1);
    j.task_groups.as_mut().unwrap()[0].tasks.as_mut().unwrap()[0].resources = None;
    let v = MemView::new("global").with_node(Node {
        node_resources: None,
        ..node("old", 8192)
    });
    let (placed, m) = run(&v, &j, &params(), 1);
    assert_eq!(placed, None);
    assert_eq!(m.dimension_exhausted.unwrap()["resources"], 1);
}

// req: SCH-003 (NodeLimitForFeasibilityChecks)
#[test]
fn an_affinity_never_lowers_the_node_limit() {
    let mut v = MemView::new("global");
    for i in 0..8 {
        v = v.with_node(node(&format!("n{i}"), 8192));
    }
    v = v.with_node(Node {
        datacenter: "dc2".into(),
        ..node("wanted", 8192)
    });
    let mut j = job("service", 1);
    j.affinities = Some(vec![Affinity {
        l_target: "${node.datacenter}".into(),
        operand: "=".into(),
        r_target: "dc2".into(),
        weight: 100,
    }]);
    // log2(9) rounded up: four nodes scored, not one.
    assert_eq!(scored(&run(&v, &j, &params(), 1).1), 4);
}

// req: SCH-003 (ranking: spread per group)
#[test]
fn a_group_spread_counts_only_its_group() {
    let mut v = MemView::new("global")
        .with_node(node("a1", 8192))
        .with_node(Node {
            datacenter: "dc2".into(),
            ..node("b1", 8192)
        })
        .with_alloc(Allocation {
            job_id: "web".into(),
            task_group: "other".into(),
            ..busy("a1", 4096)
        });
    for i in 0..3 {
        v = v.with_alloc(Allocation {
            id: format!("o{i}"),
            job_id: "web".into(),
            task_group: "other".into(),
            ..busy("a1", 0)
        });
    }
    let mut j = job("service", 2);
    j.task_groups.as_mut().unwrap()[0].spreads = Some(vec![ronin_structs::Spread {
        attribute: "${node.datacenter}".into(),
        weight: 100,
        spread_target: None,
    }]);
    // The other group's allocations do not make dc1 over-target for this
    // group: the busier node wins on bin packing.
    for seed in 0..4 {
        assert_eq!(
            run(&v, &j, &params(), seed).0.as_deref(),
            Some("a1"),
            "seed {seed}"
        );
    }
}

// req: SCH-003 (ranking: job anti-affinity)
#[test]
fn anti_affinity_counts_only_the_groups_live_allocations_on_the_node() {
    let mine = |id: &str, node: &str, group: &str| Allocation {
        id: id.into(),
        job_id: "web".into(),
        task_group: group.into(),
        ..busy(node, 0)
    };
    let v = cluster(2)
        .with_alloc(mine("a", "n00", "g"))
        .with_alloc(mine("a2", "n00", "g"))
        .with_alloc(mine("b", "n00", "other"))
        .with_alloc(mine("c", "n01", "g"))
        .with_alloc(Allocation {
            desired_status: "stop".into(),
            ..mine("d", "n00", "g")
        });
    let (_, m) = run(&v, &job("service", 4), &params(), 1);
    for s in m.score_meta_data.unwrap() {
        let want = if s.node_id == "n00" { -0.5 } else { -0.25 };
        assert_eq!(
            s.scores.unwrap()["job-anti-affinity"],
            want,
            "{}",
            s.node_id
        );
    }
}

// req: SCH-003 (NodeLimitForFeasibilityChecks)
#[test]
fn any_affinity_or_spread_switches_to_the_group_count_limit() {
    let affinity = || {
        Some(vec![Affinity {
            l_target: "${node.datacenter}".into(),
            operand: "=".into(),
            r_target: "dc1".into(),
            weight: 10,
        }])
    };
    let spread = || {
        Some(vec![ronin_structs::Spread {
            attribute: "${node.datacenter}".into(),
            weight: 10,
            spread_target: None,
        }])
    };
    let base = job("service", 6);
    let variants: Vec<(&str, Job)> = vec![
        (
            "job spread",
            Job {
                spreads: spread(),
                ..base.clone()
            },
        ),
        ("group affinity", {
            let mut j = base.clone();
            j.task_groups.as_mut().unwrap()[0].affinities = affinity();
            j
        }),
        ("group spread", {
            let mut j = base.clone();
            j.task_groups.as_mut().unwrap()[0].spreads = spread();
            j
        }),
        ("task affinity", {
            let mut j = base.clone();
            j.task_groups.as_mut().unwrap()[0].tasks.as_mut().unwrap()[0].affinities = affinity();
            j
        }),
    ];
    for (name, j) in variants {
        assert_eq!(scored(&run(&cluster(10), &j, &params(), 1).1), 6, "{name}");
    }
    // Empty lists are no preferences: log2(10) rounded up.
    let mut empty = Job {
        affinities: Some(vec![]),
        spreads: Some(vec![]),
        ..base
    };
    empty.task_groups.as_mut().unwrap()[0].affinities = Some(vec![]);
    empty.task_groups.as_mut().unwrap()[0].spreads = Some(vec![]);
    empty.task_groups.as_mut().unwrap()[0]
        .tasks
        .as_mut()
        .unwrap()[0]
        .affinities = Some(vec![]);
    assert_eq!(scored(&run(&cluster(10), &empty, &params(), 1).1), 4);
}

// req: SCH-003 (ranking: spread)
#[test]
fn spread_counts_the_jobs_allocations_per_value() {
    let v = MemView::new("global")
        .with_node(node("a1", 8192))
        .with_node(Node {
            datacenter: "dc2".into(),
            ..node("b1", 8192)
        })
        // The job's other group already runs in dc1, on a busy node.
        .with_alloc(Allocation {
            job_id: "web".into(),
            task_group: "other".into(),
            ..busy("a1", 4096)
        });
    let mut j = job("service", 2);
    j.spreads = Some(vec![ronin_structs::Spread {
        attribute: "${node.datacenter}".into(),
        weight: 100,
        spread_target: None,
    }]);
    for seed in 0..4 {
        assert_eq!(
            run(&v, &j, &params(), seed).0.as_deref(),
            Some("b1"),
            "seed {seed}"
        );
    }
}

// req: SCH-002 (placement metrics across placements)
#[test]
fn metrics_add_up_work_and_keep_the_latest_cluster_view() {
    let v = cluster(3);
    let j = job("service", 2);
    let g = &j.task_groups.as_ref().unwrap()[0];
    let mut m = AllocMetric::default();
    select(
        &v,
        &j,
        g,
        &[],
        &planned(),
        None,
        &params(),
        &Seeded::new(1),
        &mut m,
    );
    let once = m.nodes_evaluated;
    let in_pool = m.nodes_in_pool;
    let scored_once = scored(&m);
    select(
        &v,
        &j,
        g,
        &[],
        &planned(),
        None,
        &params(),
        &Seeded::new(2),
        &mut m,
    );
    // Work adds up.
    assert_eq!(m.nodes_evaluated, 2 * once);
    // The pool, the datacenters and the scores describe the last placement.
    assert_eq!(m.nodes_in_pool, in_pool);
    assert_eq!(m.nodes_available.as_ref().unwrap()["dc1"], in_pool);
    assert_eq!(scored(&m), scored_once);
}

// req: SCH-003 (ranking: spread per group)
#[test]
fn a_group_spread_counts_planned_placements_and_skips_nodes_without_the_value() {
    use ronin_scheduler::distinct::Proposed;
    let v = MemView::new("global")
        // Stopped: not counted.
        .with_alloc(Allocation {
            id: "stopped".into(),
            job_id: "web".into(),
            task_group: "g".into(),
            desired_status: "stop".into(),
            ..busy("b1", 0)
        })
        .with_node(node("a1", 8192))
        .with_node(Node {
            datacenter: "dc2".into(),
            ..node("b1", 8192)
        })
        .with_alloc(Allocation {
            job_id: "web".into(),
            task_group: "g".into(),
            ..busy("a1", 0)
        });
    let mut j = job("service", 2);
    j.task_groups.as_mut().unwrap()[0].spreads = Some(vec![ronin_structs::Spread {
        attribute: "${node.datacenter}".into(),
        weight: 100,
        spread_target: None,
    }]);
    let g = &j.task_groups.as_ref().unwrap()[0];
    // dc1 has one live; dc2 one planned of this group, one of another.
    let proposed = [
        Proposed {
            node_id: "b1",
            task_group: "g",
        },
        Proposed {
            node_id: "b1",
            task_group: "other",
        },
    ];
    let mut m = AllocMetric::default();
    select(
        &v,
        &j,
        g,
        &proposed,
        &planned(),
        None,
        &params(),
        &Seeded::new(1),
        &mut m,
    )
    .unwrap();
    for s in m.score_meta_data.unwrap() {
        // desired 1 per value, one counted on each: 0 everywhere.
        assert_eq!(s.scores.unwrap()["allocation-spread"], 0.0, "{}", s.node_id);
    }
    // A spread on an attribute no node has: every node scores -1.
    let mut rack = j.clone();
    rack.task_groups.as_mut().unwrap()[0]
        .spreads
        .as_mut()
        .unwrap()[0]
        .attribute = "${meta.rack}".into();
    let g = &rack.task_groups.as_ref().unwrap()[0];
    let mut m = AllocMetric::default();
    select(
        &v,
        &rack,
        g,
        &[],
        &planned(),
        None,
        &params(),
        &Seeded::new(1),
        &mut m,
    )
    .unwrap();
    for s in m.score_meta_data.unwrap() {
        assert_eq!(
            s.scores.unwrap()["allocation-spread"],
            -1.0,
            "{}",
            s.node_id
        );
    }
}

// req: SCH-002 (placement metrics across placements)
#[test]
fn filtered_reasons_add_up_over_placements() {
    let v = cluster(2).with_node(Node {
        node_class: "win".into(),
        computed_class: "v1:win".into(),
        attributes: Some(IndexMap::from([(
            "kernel.name".to_string(),
            "windows".to_string(),
        )])),
        ..node("w1", 8192)
    });
    let mut j = job("service", 1);
    j.constraints = Some(vec![ronin_structs::Constraint {
        l_target: "${attr.kernel.name}".into(),
        operand: "!=".into(),
        r_target: "windows".into(),
    }]);
    let g = &j.task_groups.as_ref().unwrap()[0];
    let mut m = AllocMetric::default();
    for seed in 0..12 {
        select(
            &v,
            &j,
            g,
            &[],
            &planned(),
            None,
            &params(),
            &Seeded::new(seed),
            &mut m,
        );
    }
    // w1 was checked in some placements and filtered each time.
    let key = "${attr.kernel.name} != windows";
    let filtered = m.constraint_filtered.as_ref().unwrap()[key];
    assert!(filtered >= 2, "{filtered}");
    assert_eq!(m.class_filtered.as_ref().unwrap()["win"], filtered);
}

// req: SCH-002 (blocked evaluations: class eligibility through selection)
#[test]
fn select_tracked_reports_the_classes_it_saw() {
    use ronin_scheduler::distinct::Planned;
    use ronin_scheduler::select::{candidates, select_tracked};
    let mut b = node("b", 8192);
    b.node_class = "b".into();
    b.computed_class = "v1:b".into();
    let mut a = node("a", 8192);
    a.node_class = "a".into();
    a.computed_class = "v1:a".into();
    let v = MemView::new("global").with_node(a).with_node(b);
    let mut j = job("service", 1);
    j.constraints = Some(vec![ronin_structs::Constraint {
        l_target: "${node.class}".into(),
        operand: "=".into(),
        r_target: "a".into(),
    }]);
    let g = &j.task_groups.as_ref().unwrap()[0];
    let mut seen = IndexMap::new();
    let mut m = AllocMetric::default();
    let placed = select_tracked(
        &v,
        &mut candidates(&v, &j, &mut ronin_scheduler::constraint::Matcher::default()),
        &j,
        g,
        &Planned::default(),
        None,
        &params(),
        &Seeded::new(1),
        &mut m,
        &mut seen,
        &mut ronin_scheduler::feasible::Classes::new(),
        &mut ronin_scheduler::constraint::Matcher::default(),
    );
    assert_eq!(placed.unwrap().node_id, "a");
    let mut keys: Vec<(&str, bool)> = seen.iter().map(|(k, v)| (k.as_str(), *v)).collect();
    keys.sort_unstable();
    assert_eq!(keys, [("v1:a", true), ("v1:b", false)]);
    // A class seen eligible before stays eligible (OR).
    let mut seen = IndexMap::from([("v1:b".to_string(), true)]);
    let mut m = AllocMetric::default();
    select_tracked(
        &v,
        &mut candidates(&v, &j, &mut ronin_scheduler::constraint::Matcher::default()),
        &j,
        g,
        &Planned::default(),
        None,
        &params(),
        &Seeded::new(1),
        &mut m,
        &mut seen,
        &mut ronin_scheduler::feasible::Classes::new(),
        &mut ronin_scheduler::constraint::Matcher::default(),
    );
    assert!(seen["v1:b"]);
    assert!(seen["v1:a"]);
}

// req: SCH-003 (PreemptionConfig per scheduler type)
#[test]
fn preemption_follows_the_configuration() {
    let cfg = SchedulerConfiguration {
        preemption_config: PreemptionConfig {
            system_scheduler_enabled: false,
            sys_batch_scheduler_enabled: true,
            batch_scheduler_enabled: false,
            service_scheduler_enabled: true,
        },
        ..Default::default()
    };
    let p = SchedulerParams::of(&cfg, None).preemption;
    assert_eq!(
        p,
        Preemption {
            system: false,
            sysbatch: true,
            batch: false,
            service: true,
        }
    );
    assert!(!p.allows("system"));
    assert!(p.allows("sysbatch"));
    assert!(!p.allows("batch"));
    assert!(p.allows("service"));
    assert!(p.allows(""), "an empty type is service");
    assert!(!p.allows("other"));
    let only_batch = Preemption {
        batch: true,
        ..Preemption::default()
    };
    assert!(only_batch.allows("batch"));
    assert!(!only_batch.allows("service"));
    let only_system = Preemption {
        system: true,
        ..Preemption::default()
    };
    assert!(only_system.allows("system"));
    assert!(!only_system.allows("sysbatch"));
}

// req: SCH-003 (documented scheduler configuration defaults)
#[test]
fn the_documented_defaults() {
    let cfg = nomad_defaults();
    assert_eq!(cfg.scheduler_algorithm, "binpack");
    // Stored as 0, read as 100 (recorded `fresh`, plan Q93).
    assert_eq!(cfg.node_limit_for_feasibility_checks, 0);
    assert_eq!(SchedulerParams::of(&cfg, None).node_limit, 100);
    assert!(!cfg.memory_oversubscription_enabled);
    assert_eq!(
        cfg.preemption_config,
        PreemptionConfig {
            system_scheduler_enabled: true,
            sys_batch_scheduler_enabled: false,
            batch_scheduler_enabled: false,
            service_scheduler_enabled: false,
        }
    );
    let p = SchedulerParams::of(&nomad_defaults(), None);
    assert!(p.preemption.allows("system"));
    assert!(!p.preemption.allows("batch"));
    assert_eq!(p.algorithm, Algorithm::Binpack);
}

/// A live allocation of job `low-{node}` at `priority`, using `memory` on
/// `node`.
fn low(node: &str, memory: i64, priority: i64) -> Allocation {
    let mut a = busy(node, memory);
    a.id = format!("low-{node}");
    a.job_id = format!("low-{node}");
    a.job = Some(Arc::new(Job {
        id: a.job_id.clone(),
        namespace: "default".into(),
        priority,
        ..Default::default()
    }));
    a
}

fn urgent(kind: &str) -> Job {
    Job {
        priority: 50,
        ..job(kind, 1)
    }
}

fn preempting(batch: bool, service: bool) -> SchedulerParams {
    SchedulerParams {
        preemption: Preemption {
            batch,
            service,
            ..Preemption::default()
        },
        ..params()
    }
}

/// The node and victims of a placement of `j` on `v`, seeded with `seed`.
fn placed_with_victims<V: ronin_scheduler::view::ClusterView>(
    v: &V,
    j: &Job,
    p: &SchedulerParams,
    seed: u64,
) -> Option<(String, Vec<String>)> {
    let g = &j.task_groups.as_ref().unwrap()[0];
    let mut m = AllocMetric::default();
    select(
        v,
        j,
        g,
        &[],
        &planned(),
        None,
        p,
        &Seeded::new(seed),
        &mut m,
    )
    .map(|p| (p.node_id, p.preempted))
}

// req: SCH-003 (preemption when no node fits)
#[test]
fn a_full_cluster_preempts_when_enabled() {
    let v = MemView::new("global")
        .with_node(node("n1", 1024))
        .with_alloc(low("n1", 1024, 10));
    let j = urgent("batch");
    assert_eq!(
        placed_with_victims(&v, &j, &preempting(true, false), 1),
        Some(("n1".into(), vec!["low-n1".into()]))
    );
    assert_eq!(placed_with_victims(&v, &j, &params(), 1), None);
    // Without a priority delta of ten: nothing to evict.
    let near = Job {
        priority: 19,
        ..j.clone()
    };
    assert_eq!(
        placed_with_victims(&v, &near, &preempting(true, false), 1),
        None
    );
    // The placement takes what the victim held.
    let g = &j.task_groups.as_ref().unwrap()[0];
    let mut m = AllocMetric::default();
    let p = select(
        &v,
        &j,
        g,
        &[],
        &planned(),
        None,
        &preempting(true, false),
        &Seeded::new(1),
        &mut m,
    )
    .unwrap();
    assert_eq!(p.memory_mb, 256);
    assert!(p.scores.0.iter().any(|(k, _)| *k == "binpack"));
    assert_eq!(m.nodes_exhausted, 1, "the failed pass stays in the metric");
}

// req: SCH-003 (PreemptionConfig per scheduler type)
#[test]
fn preemption_is_off_by_type() {
    let v = MemView::new("global")
        .with_node(node("n1", 1024))
        .with_alloc(low("n1", 1024, 10));
    assert_eq!(
        placed_with_victims(&v, &urgent("batch"), &preempting(false, true), 1),
        None
    );
    assert_eq!(
        placed_with_victims(&v, &urgent("service"), &preempting(false, true), 1),
        Some(("n1".into(), vec!["low-n1".into()]))
    );
}

// req: SCH-003 (preemption only when nothing fits)
#[test]
fn preemption_is_a_last_resort() {
    let v = MemView::new("global")
        .with_node(node("full", 1024))
        .with_alloc(low("full", 1024, 10))
        .with_node(node("free", 1024));
    for seed in 0..8 {
        assert_eq!(
            placed_with_victims(&v, &urgent("batch"), &preempting(true, false), seed),
            Some(("free".into(), vec![])),
            "seed {seed}"
        );
    }
}

// req: SCH-003 (preemption: the node with the cheapest victims)
#[test]
fn the_cheapest_node_wins() {
    let v = MemView::new("global")
        .with_node(node("a", 1024))
        .with_alloc(low("a", 1024, 30))
        .with_node(node("b", 1024))
        .with_alloc(low("b", 1024, 10));
    for seed in 0..8 {
        assert_eq!(
            placed_with_victims(&v, &urgent("batch"), &preempting(true, false), seed),
            Some(("b".into(), vec!["low-b".into()])),
            "seed {seed}"
        );
    }
}

// req: SCH-003 (preemption for a pinned placement)
#[test]
fn pinned_placements_preempt_on_their_node() {
    let v = MemView::new("global")
        .with_node(node("a", 1024))
        .with_alloc(low("a", 1024, 10))
        .with_node(node("b", 1024));
    let j = urgent("batch");
    let placed = ronin_scheduler::select::select_tracked(
        &v,
        &mut [&v.nodes[0]],
        &j,
        &j.task_groups.as_ref().unwrap()[0],
        &ronin_scheduler::distinct::Planned::default(),
        None,
        &preempting(true, false),
        &Seeded::new(1),
        &mut AllocMetric::default(),
        &mut IndexMap::new(),
        &mut ronin_scheduler::feasible::Classes::new(),
        &mut ronin_scheduler::constraint::Matcher::default(),
    )
    .unwrap();
    assert_eq!(placed.node_id, "a");
    assert_eq!(placed.preempted, ["low-a"]);
}

// req: SCH-003 (preemption: equal costs, the better score wins)
#[test]
fn equal_preemption_costs_go_by_score() {
    // Both nodes evict the same kind of victim; on "b" a priority-45
    // allocation (not eligible) holds CPU, so binpack scores "b" higher.
    let mut held = busy("b", 0);
    held.id = "held".into();
    held.job = Some(Arc::new(Job {
        id: "other".into(),
        namespace: "default".into(),
        priority: 45,
        ..Default::default()
    }));
    held.allocated_resources
        .as_mut()
        .unwrap()
        .tasks
        .as_mut()
        .unwrap()["t"]
        .as_mut()
        .unwrap()
        .cpu
        .cpu_shares = 3000;
    let v = MemView::new("global")
        .with_node(node("a", 1024))
        .with_alloc(low("a", 1024, 10))
        .with_node(node("b", 1024))
        .with_alloc(low("b", 1024, 10))
        .with_alloc(held);
    for seed in 0..8 {
        assert_eq!(
            placed_with_victims(&v, &urgent("batch"), &preempting(true, false), seed),
            Some(("b".into(), vec!["low-b".into()])),
            "seed {seed}"
        );
    }
}

// req: SCH-003 (preemption: a full tie keeps the node checked first)
#[test]
fn a_preemption_tie_keeps_the_node_checked_first() {
    let empty = MemView::new("global")
        .with_node(node("a", 1024))
        .with_node(node("b", 1024));
    let full = empty
        .clone()
        .with_alloc(low("a", 1024, 10))
        .with_alloc(low("b", 1024, 10));
    let mut seen = std::collections::BTreeSet::new();
    for seed in 0..8 {
        // Without allocations the first node checked wins the tie too.
        let first = run(&empty, &urgent("batch"), &params(), seed).0.unwrap();
        let (node, _) =
            placed_with_victims(&full, &urgent("batch"), &preempting(true, false), seed).unwrap();
        assert_eq!(node, first, "seed {seed}");
        seen.insert(node);
    }
    assert_eq!(seen.len(), 2, "seeds should reach both nodes");
}

// req: SCH-003 (preemption scores no more nodes than the node limit)
#[test]
fn preemption_stops_at_the_node_limit() {
    // A batch job scores two nodes; "c" evicts the cheapest victim, but
    // when it is checked last the first two nodes already decide.
    let v = MemView::new("global")
        .with_node(node("a", 1024))
        .with_alloc(low("a", 1024, 30))
        .with_node(node("b", 1024))
        .with_alloc(low("b", 1024, 30))
        .with_node(node("c", 1024))
        .with_alloc(low("c", 1024, 10));
    let mut seen = std::collections::BTreeSet::new();
    for seed in 0..16 {
        let (node, _) =
            placed_with_victims(&v, &urgent("batch"), &preempting(true, false), seed).unwrap();
        seen.insert(node);
    }
    assert!(seen.contains("c"), "c wins when checked early: {seen:?}");
    assert!(seen.len() > 1, "c is not always within the limit: {seen:?}");
}
