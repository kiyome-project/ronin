//! Preemption victims on one node (public preemption docs; plan Q47, Q48,
//! Q53).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::sync::Arc;

use indexmap::IndexMap;
use ronin_scheduler::ask::{Ask, DeviceAsk, PortAsk};
use ronin_scheduler::capacity::Usage;
use ronin_scheduler::preempt::{Cost, PRIORITY_DELTA, cost, eligible, victims};
use ronin_scheduler::testing::Seeded;
use ronin_structs::{
    AllocatedCpuResources, AllocatedDeviceResource, AllocatedMemoryResources, AllocatedPortMapping,
    AllocatedResources, AllocatedSharedResources, AllocatedTaskResources, Allocation, Job, Node,
    NodeCpuResources, NodeDevice, NodeDeviceResource, NodeDiskResources, NodeMemoryResources,
    NodeNetworkAddress, NodeNetworkResource, NodeResources,
};

/// A node with `cpu` MHz, 1024 MB, 10 000 MB disk, two cores, one GPU and a
/// network on 10.0.0.1.
fn node(cpu: i64) -> Node {
    Node {
        id: "n1".into(),
        node_resources: Some(Box::new(NodeResources {
            cpu: NodeCpuResources {
                cpu_shares: cpu,
                total_cpu_cores: 2,
                reservable_cpu_cores: Some(vec![0, 1]),
            },
            memory: NodeMemoryResources { memory_mb: 1024 },
            disk: NodeDiskResources { disk_mb: 10_000 },
            node_networks: Some(vec![NodeNetworkResource {
                addresses: Some(vec![NodeNetworkAddress {
                    alias: "default".into(),
                    address: "10.0.0.1".into(),
                    ..Default::default()
                }]),
                ..Default::default()
            }]),
            devices: Some(vec![NodeDeviceResource {
                vendor: "nvidia".into(),
                r#type: "gpu".into(),
                name: "a100".into(),
                instances: Some(vec![NodeDevice {
                    id: "g0".into(),
                    healthy: true,
                    ..Default::default()
                }]),
                ..Default::default()
            }]),
            ..Default::default()
        })),
        ..Default::default()
    }
}

/// The placing job.
fn placing(priority: i64) -> Job {
    Job {
        id: "web".into(),
        namespace: "default".into(),
        priority,
        ..Default::default()
    }
}

/// A live allocation of job `job` with `priority`, using `cpu` MHz.
fn alloc(id: &str, job: &str, priority: i64, cpu: i64) -> Allocation {
    Allocation {
        id: id.into(),
        node_id: "n1".into(),
        namespace: "default".into(),
        job_id: job.into(),
        job: Some(Arc::new(Job {
            id: job.into(),
            namespace: "default".into(),
            priority,
            ..Default::default()
        })),
        desired_status: "run".into(),
        client_status: "running".into(),
        allocated_resources: Some(Box::new(AllocatedResources {
            tasks: Some(IndexMap::from([(
                "t".to_string(),
                Some(AllocatedTaskResources {
                    cpu: AllocatedCpuResources {
                        cpu_shares: cpu,
                        ..Default::default()
                    },
                    memory: AllocatedMemoryResources::default(),
                    ..Default::default()
                }),
            )])),
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn cpu_ask(cpu: i64) -> Ask {
    Ask {
        cpu_mhz: cpu,
        ..Default::default()
    }
}

fn ids(v: &[&Allocation]) -> Vec<String> {
    v.iter().map(|a| a.id.clone()).collect()
}

fn pick(
    n: &Node,
    live: &[Allocation],
    planned: &Usage,
    ask: &Ask,
    job: &Job,
) -> Option<Vec<String>> {
    let live: Vec<&Allocation> = live.iter().collect();
    victims(
        n,
        &live,
        planned,
        ask,
        job,
        false,
        &Seeded::new(1),
        &mut ronin_scheduler::constraint::Matcher::default(),
    )
    .map(|v| ids(&v))
}

// req: SCH-003 (preemption: priority delta of 10 or more)
#[test]
fn only_lower_priority_by_ten_or_more_is_eligible() {
    assert_eq!(PRIORITY_DELTA, 10);
    let j = placing(50);
    assert!(eligible(&alloc("a", "low", 40, 0), &j));
    assert!(!eligible(&alloc("a", "near", 41, 0), &j));
    assert!(!eligible(&alloc("a", "web", 10, 0), &j), "own job");
    let mut elsewhere = alloc("a", "web", 10, 0);
    elsewhere.namespace = "other".into();
    assert!(eligible(&elsewhere, &j), "same ID in another namespace");
    let mut stopped = alloc("a", "low", 10, 0);
    stopped.desired_status = "stop".into();
    assert!(!eligible(&stopped, &j));
    let mut jobless = alloc("a", "low", 10, 0);
    jobless.job = None;
    assert!(!eligible(&jobless, &j));
}

// req: SCH-003 (preemption: lowest priority first)
#[test]
fn lowest_priority_goes_first() {
    let live = [alloc("p30", "a", 30, 500), alloc("p10", "b", 10, 500)];
    assert_eq!(
        pick(
            &node(1000),
            &live,
            &Usage::default(),
            &cpu_ask(500),
            &placing(50)
        ),
        Some(vec!["p10".into()])
    );
}

// req: SCH-003 (preemption: closest fit to the required capacity)
#[test]
fn the_closest_fit_goes_first_within_a_priority() {
    let live = [
        alloc("big", "a", 10, 900),
        alloc("exact", "b", 10, 500),
        alloc("near", "c", 10, 600),
    ];
    assert_eq!(
        pick(
            &node(2000),
            &live,
            &Usage::default(),
            &cpu_ask(500),
            &placing(50)
        ),
        Some(vec!["exact".into()])
    );
    // Equal fits: the newest first.
    let mut old = alloc("old", "a", 10, 500);
    old.create_index = 1;
    let mut new = alloc("new", "b", 10, 500);
    new.create_index = 2;
    assert_eq!(
        pick(
            &node(1000),
            &[old, new],
            &Usage::default(),
            &cpu_ask(500),
            &placing(50)
        ),
        Some(vec!["new".into()])
    );
}

// req: SCH-003 (preemption: only the victims needed)
#[test]
fn unneeded_victims_are_returned() {
    let live = [alloc("small", "a", 10, 300), alloc("large", "b", 20, 700)];
    assert_eq!(
        pick(
            &node(1000),
            &live,
            &Usage::default(),
            &cpu_ask(700),
            &placing(50)
        ),
        Some(vec!["large".into()])
    );
}

// req: SCH-003 (preemption frees ports, cores and devices, plan Q53)
#[test]
fn ports_and_devices_are_freed_too() {
    let n = node(1000);
    let j = placing(50);
    let mut port = alloc("port", "a", 10, 0);
    port.allocated_resources.as_mut().unwrap().shared = AllocatedSharedResources {
        ports: Some(vec![AllocatedPortMapping {
            label: "http".into(),
            value: 80,
            host_ip: "10.0.0.1".into(),
            ..Default::default()
        }]),
        ..Default::default()
    };
    let mut gpu = alloc("gpu", "b", 10, 0);
    gpu.allocated_resources
        .as_mut()
        .unwrap()
        .tasks
        .as_mut()
        .unwrap()["t"]
        .as_mut()
        .unwrap()
        .devices = Some(vec![AllocatedDeviceResource {
        vendor: "nvidia".into(),
        r#type: "gpu".into(),
        name: "a100".into(),
        device_i_ds: Some(vec!["g0".into()]),
    }]);
    let mut cores = alloc("cores", "c", 10, 0);
    cores
        .allocated_resources
        .as_mut()
        .unwrap()
        .tasks
        .as_mut()
        .unwrap()["t"]
        .as_mut()
        .unwrap()
        .cpu
        .reserved_cores = Some(vec![0, 1]);
    // Holds nothing that matters: taken first (lowest priority), then
    // returned.
    let idle = alloc("idle", "d", 5, 0);
    let live = [idle, port, gpu, cores];
    let port_ask = Ask {
        ports: vec![PortAsk {
            label: "http".into(),
            value: Some(80),
            to: 80,
            host_network: "default".into(),
        }],
        ..Default::default()
    };
    assert_eq!(
        pick(&n, &live, &Usage::default(), &port_ask, &j),
        Some(vec!["port".into()])
    );
    let gpu_ask = Ask {
        devices: vec![DeviceAsk {
            task: "t".into(),
            name: "gpu".into(),
            count: 1,
            constraints: Vec::new(),
            affinities: Vec::new(),
        }],
        ..Default::default()
    };
    assert_eq!(
        pick(&n, &live, &Usage::default(), &gpu_ask, &j),
        Some(vec!["gpu".into()])
    );
    let core_ask = Ask {
        cores: 1,
        ..Default::default()
    };
    assert_eq!(
        pick(&n, &live, &Usage::default(), &core_ask, &j),
        Some(vec!["cores".into()])
    );
}

// req: SCH-003 (preemption: when it cannot help)
#[test]
fn not_enough_even_with_everything() {
    let n = node(1000);
    let j = placing(50);
    let live = [alloc("a", "a", 10, 500), alloc("b", "b", 45, 500)];
    // Only "a" may go: 500 MHz is not enough for 800.
    assert_eq!(pick(&n, &live, &Usage::default(), &cpu_ask(800), &j), None);
    // Room without preemption: no victims.
    assert_eq!(
        pick(&n, &[], &Usage::default(), &cpu_ask(800), &j),
        Some(vec![])
    );
    // What the plan already placed here counts and is never evicted.
    let planned = Usage {
        cpu_mhz: 600,
        ..Default::default()
    };
    assert_eq!(pick(&n, &live[..1], &planned, &cpu_ask(500), &j), None);
    assert_eq!(
        pick(&n, &live[..1], &planned, &cpu_ask(400), &j),
        Some(vec!["a".into()])
    );
    // A node without resources never fits.
    let bare = Node::default();
    assert_eq!(pick(&bare, &[], &Usage::default(), &cpu_ask(1), &j), None);
}

// req: SCH-003 (preemption: ranking nodes by what they evict, plan Q47)
#[test]
fn costs_order_nodes() {
    let n = node(1000);
    let a10 = alloc("a", "a", 10, 100);
    let b10 = alloc("b", "b", 10, 100);
    let c30 = alloc("c", "c", 30, 100);
    let big10 = alloc("big", "d", 10, 500);
    let one_high = cost(&n, &[&c30]);
    let two_low = cost(&n, &[&a10, &b10]);
    let one_low = cost(&n, &[&a10]);
    let one_big = cost(&n, &[&big10]);
    assert_eq!(
        one_high,
        Cost {
            max_priority: 30,
            count: 1,
            freed: 0.1,
        }
    );
    assert!(two_low < one_high, "the highest victim priority first");
    assert!(one_low < two_low, "then the fewest victims");
    assert!(one_low < one_big, "then the least evicted");
    assert_eq!(cost(&n, &[]).max_priority, 0);
    // A node without resources: nothing to measure against.
    assert_eq!(cost(&Node::default(), &[&a10]).freed, 0.0);
}

// req: SCH-003 (preemption: what is still missing is measured after each pick)
#[test]
fn the_shortfall_shrinks_with_each_victim() {
    // 1100 MHz, all used; 700 asked. The priority-10 victim goes first and
    // leaves 400 missing: the 400 MHz victim fits that exactly. Measured
    // against the whole ask instead, the 100 and 300 MHz ones would go.
    let live = [
        alloc("a", "a", 10, 300),
        alloc("c", "c", 20, 400),
        alloc("d", "d", 20, 100),
        alloc("e", "e", 20, 300),
    ];
    assert_eq!(
        pick(
            &node(1100),
            &live,
            &Usage::default(),
            &cpu_ask(700),
            &placing(50)
        ),
        Some(vec!["a".into(), "c".into()])
    );
}

// req: SCH-003 (preemption: cost sums CPU, memory and disk fractions)
#[test]
fn cost_counts_memory_and_disk() {
    let n = node(1000);
    let mut v = alloc("v", "a", 10, 100);
    let res = v.allocated_resources.as_mut().unwrap();
    res.shared.disk_mb = 2500;
    res.tasks.as_mut().unwrap()["t"]
        .as_mut()
        .unwrap()
        .memory
        .memory_mb = 512;
    let c = cost(&n, &[&v]);
    assert!((c.freed - (0.1 + 0.5 + 0.25)).abs() < 1e-9, "{c:?}");
}

// req: SCH-003 (preemption: give back every victim not needed)
#[test]
fn victims_are_given_back_even_when_none_fits_alone() {
    // Lowest priority first takes a, b and c; then b alone is not needed.
    let live = [
        alloc("a", "a", 10, 100),
        alloc("b", "b", 20, 100),
        alloc("c", "c", 30, 700),
    ];
    assert_eq!(
        pick(
            &node(900),
            &live,
            &Usage::default(),
            &cpu_ask(800),
            &placing(50)
        ),
        Some(vec!["a".into(), "c".into()])
    );
}
