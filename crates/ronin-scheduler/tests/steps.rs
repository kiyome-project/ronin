//! The steps of an evaluation (node registration plan, Q3): what each kind of
//! work counts, and that an evaluation ends at its bound. The weights are
//! measured in a release build; a change here needs a new measurement.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)] // test-only

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use indexmap::IndexMap;
use kiyome_codec::Value;
use ronin_scheduler::ask::{Ask, DeviceAsk, PortAsk};
use ronin_scheduler::capacity::Usage;
use ronin_scheduler::constraint::Matcher;
use ronin_scheduler::diff::diff_steps;
use ronin_scheduler::distinct::Proposed;
use ronin_scheduler::feasible::{Feasibility, Filtered};
use ronin_scheduler::fit::Fit;
use ronin_scheduler::generic::{EvalInput, Unsupported, process};
use ronin_scheduler::overlay::Overlay;
use ronin_scheduler::plan::{Outcome, Plan};
use ronin_scheduler::preempt::victims;
use ronin_scheduler::random::Random;
use ronin_scheduler::reconcile::reconcile;
use ronin_scheduler::score::{Algorithm, ScoreInput, score};
use ronin_scheduler::select::{MAX_STEPS, Preemption, SchedulerParams};
use ronin_scheduler::steps::Steps;
use ronin_scheduler::testing::{MemView, Seeded};
use ronin_scheduler::{devices, ports};
use ronin_structs::{
    Affinity, AllocatedCpuResources, AllocatedDeviceResource, AllocatedPortMapping,
    AllocatedResources, AllocatedTaskResources, Allocation, Constraint, DriverInfo, Evaluation,
    Job, NetworkResource, Node, NodeCpuResources, NodeDevice, NodeDeviceResource,
    NodeDiskResources, NodeMemoryResources, NodeNetworkAddress, NodeNetworkResource,
    NodeReservedCpuResources, NodeReservedNetworkResources, NodeReservedResources, NodeResources,
    Port, RequestedDevice, Resources, Spread, SpreadTarget, Task, TaskGroup, UpdateStrategy,
};

fn c(l: &str, op: &str, r: &str) -> Constraint {
    Constraint {
        l_target: l.into(),
        operand: op.into(),
        r_target: r.into(),
    }
}

/// A node with 1000 MHz, one core, `rack` r1 and an attribute `long` of 640
/// bytes.
fn node(id: &str) -> Node {
    Node {
        id: id.into(),
        name: id.into(),
        status: "ready".into(),
        scheduling_eligibility: "eligible".into(),
        node_pool: "default".into(),
        datacenter: "dc1".into(),
        computed_class: "v1:std".into(),
        attributes: Some(IndexMap::from([
            ("rack".to_string(), "r1".to_string()),
            ("long".to_string(), "x".repeat(640)),
            ("pattern".to_string(), "[a-z]+".to_string()),
        ])),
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
                total_cpu_cores: 1,
                reservable_cpu_cores: Some(vec![0]),
            },
            memory: NodeMemoryResources { memory_mb: 4096 },
            disk: NodeDiskResources { disk_mb: 10_000 },
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn group(count: i64, cpu: i64) -> TaskGroup {
    TaskGroup {
        name: "g".into(),
        count,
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

fn job(count: i64, cpu: i64) -> Job {
    Job {
        id: "web".into(),
        namespace: "default".into(),
        r#type: "service".into(),
        priority: 50,
        datacenters: Some(vec!["dc1".into()]),
        task_groups: Some(vec![group(count, cpu)]),
        ..Default::default()
    }
}

/// A live allocation of another job with priority 10 holding `cpu` MHz on
/// `node`, with one task: 7 steps, and 11 to find it there.
fn other(id: &str, node: &str, cpu: i64) -> Allocation {
    Allocation {
        id: id.into(),
        node_id: node.into(),
        namespace: "default".into(),
        job_id: "other".into(),
        job: Some(Arc::new(Job {
            id: "other".into(),
            namespace: "default".into(),
            priority: 10,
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
                    ..Default::default()
                }),
            )])),
            ..Default::default()
        })),
        ..Default::default()
    }
}

/// Runs an evaluation of `j` with `matcher`.
fn run_with(
    v: &MemView,
    j: &Job,
    max_steps: u64,
    matcher: &mut Matcher,
) -> Result<(Plan, Outcome), Unsupported> {
    run_eval(v, &j.r#type, Some(j), max_steps, matcher)
}

fn run_eval(
    v: &MemView,
    kind: &str,
    j: Option<&Job>,
    max_steps: u64,
    matcher: &mut Matcher,
) -> Result<(Plan, Outcome), Unsupported> {
    let eval = Evaluation {
        id: "e1".into(),
        namespace: "default".into(),
        job_id: "web".into(),
        r#type: kind.into(),
        priority: 50,
        ..Default::default()
    };
    let input = EvalInput {
        eval: &eval,
        job: j,
        deployment: None,
        params: SchedulerParams {
            algorithm: Algorithm::Binpack,
            oversubscription: false,
            node_limit: 100,
            preemption: Preemption {
                service: j.is_some_and(|j| j.priority > 50),
                ..Default::default()
            },
            max_steps,
        },
        now: 1,
    };
    process(v, &input, &Seeded::new(1), matcher)
}

/// The steps of an evaluation of `j`.
fn steps(v: &MemView, j: &Job) -> u64 {
    let mut matcher = Matcher::default();
    run_with(v, j, u64::MAX, &mut matcher).unwrap();
    matcher.steps.used()
}

/// 64 bytes of `j` are one step.
fn json(j: &Job) -> u64 {
    serde_json::to_vec(j).unwrap().len() as u64 / 64
}

fn view(nodes: &[&str]) -> MemView {
    nodes
        .iter()
        .fold(MemView::new("global"), |v, n| v.with_node(node(n)))
}

// req: SCH-001 (the bound on the work of an evaluation)
#[test]
fn steps_end_at_their_limit() {
    let mut s = Steps::default();
    assert!(s.charge(usize::MAX) && s.charge(5), "no limit");
    assert_eq!(s.used(), u64::MAX, "no overflow");
    let mut s = Steps::default();
    s.limit(5);
    assert!(s.charge(5) && !s.spent());
    assert!(!s.charge(1) && s.spent());
    assert!(!s.charge(0), "it stays spent");
    assert_eq!(s.used(), 6);
}

/// A job of version 1 with something of each kind to check.
fn costly_job() -> Job {
    let mut costly = job(3, 100);
    costly.version = 1;
    let long = "y,".repeat(64);
    costly.constraints = Some(vec![
        c("${attr.long}", "!=", &long),
        c("1.2", "version", &format!(">= 1{}", ", >= 1".repeat(64))),
        c(&format!("x,{long}"), "set_contains_any", "${attr.rack},x"),
        c("${attr.rack}", "regexp", "r"),
        c("${attr.long}", "distinct_property", "9"),
    ]);
    costly.affinities = Some(vec![Affinity {
        l_target: "${attr.rack}".into(),
        operand: "=".into(),
        r_target: "r1".into(),
        weight: 50,
    }]);
    costly.spreads = Some(vec![Spread {
        attribute: "${attr.rack}".into(),
        weight: 50,
        spread_target: None,
    }]);
    let task = &mut costly.task_groups.as_mut().unwrap()[0]
        .tasks
        .as_mut()
        .unwrap()[0];
    task.resources.as_mut().unwrap().devices = Some(vec![RequestedDevice {
        name: "gpu".into(),
        count: 1,
        ..Default::default()
    }]);
    costly.task_groups.as_mut().unwrap()[0].networks = Some(vec![NetworkResource {
        dynamic_ports: Some(vec![Port {
            label: "http".into(),
            ..Default::default()
        }]),
        ..Default::default()
    }]);
    costly
}

/// Three nodes with devices, a network and allocations of another job, and
/// some that `j` cannot use; one of version 1 still runs on two of them.
fn crowded(j: &Job) -> MemView {
    let mut v = MemView::new("global");
    for id in ["n1", "n2", "n3"] {
        let mut n = node(id);
        let resources = n.node_resources.as_mut().unwrap();
        resources.node_networks = Some(vec![NodeNetworkResource {
            addresses: Some(vec![NodeNetworkAddress {
                alias: "default".into(),
                address: "10.0.0.1".into(),
                ..Default::default()
            }]),
            ..Default::default()
        }]);
        resources.devices = Some(vec![NodeDeviceResource {
            r#type: "gpu".into(),
            instances: Some(
                (0..9)
                    .map(|i| NodeDevice {
                        id: format!("{id}-{i}"),
                        healthy: true,
                        ..Default::default()
                    })
                    .collect(),
            ),
            ..Default::default()
        }]);
        v = v.with_node(n);
        for i in 0..4 {
            v = v.with_alloc(other(&format!("{id}-{i}"), id, 200));
        }
    }
    // Without resources, and without a network and devices.
    v = v.with_node(node("n6")).with_node(Node {
        node_resources: None,
        ..node("n7")
    });
    // Of an earlier version, where the job does not run any more.
    for id in ["n8", "n9"] {
        v = v.with_node(Node {
            node_pool: "else".into(),
            attributes: None,
            ..node(id)
        });
        if j.version == 1 {
            v = v.with_alloc(Allocation {
                name: "web.g[7]".into(),
                job_id: "web".into(),
                task_group: "g".into(),
                job: Some(Arc::new(job(1, 100))),
                ..other(&format!("old-{id}"), id, 100)
            });
        }
    }
    v
}

// req: SCH-001 (an evaluation over the bound fails and plans nothing; the same
// input takes the same steps)
#[test]
fn an_evaluation_over_its_steps_fails() {
    fails_at_each_limit(&costly_job());
}

// req: SCH-001 (the same for each kind of job)
#[test]
fn each_kind_of_job_fails_over_its_steps() {
    let service = job(3, 100);
    let mut preempting = job(3, 900);
    preempting.priority = 80;
    let mut system = job(1, 100);
    system.r#type = "system".into();
    system.version = 1;
    for j in [service, preempting, system] {
        fails_at_each_limit(&j);
    }
}

/// Runs `j` with each limit below the steps that it takes.
fn fails_at_each_limit(j: &Job) {
    let v = crowded(j);
    let all = steps(&v, j);
    assert_eq!(steps(&v, j), all);
    let (plan, _) = run_with(&v, j, all, &mut Matcher::default()).unwrap();
    assert!(plan.place.len() >= 3);
    for limit in 0..all {
        let mut matcher = Matcher::default();
        let e = run_with(&v, j, limit, &mut matcher).unwrap_err();
        assert_eq!(e, Unsupported::TooMuchWork { limit });
        assert_eq!(
            e.to_string(),
            format!("evaluation takes more than {limit} steps")
        );
        // What is left to do then is to count a node as filtered.
        assert!(matcher.steps.used() <= all + 3, "{limit}");
    }
}

// req: SCH-001 (what is not placed counts no placement)
#[test]
fn what_is_not_placed_costs_little() {
    let v = view(&["n1"]);
    let mut matcher = Matcher::default();
    let e = run_eval(&v, "foo", None, 0, &mut matcher).unwrap_err();
    assert_eq!(e, Unsupported::JobType("foo".into()));
    run_eval(&v, "service", None, 0, &mut matcher).unwrap();
    assert_eq!(matcher.steps.used(), 0, "no job, no allocation");
    // A group that found no node once is not tried again.
    let (one, three) = (job(1, 5000), job(3, 5000));
    assert_eq!(json(&one), json(&three));
    assert_eq!(steps(&v, &three), steps(&v, &one));
}

// req: SCH-001 (the bound holds for all runs of a delivery together)
#[test]
fn a_matcher_counts_over_its_runs() {
    let v = view(&["n1"]);
    let j = job(1, 100);
    let once = steps(&v, &j);
    let mut matcher = Matcher::default();
    run_with(&v, &j, 2 * once, &mut matcher).unwrap();
    run_with(&v, &j, 2 * once, &mut matcher).unwrap();
    assert_eq!(
        matcher.steps.used(),
        2 * once - 1,
        "the datacenter is known"
    );
    assert!(run_with(&v, &j, 2 * once, &mut matcher).is_err());
}

// req: SCH-001 (the server's bound)
#[test]
fn the_configuration_does_not_change_the_bound() {
    let params = SchedulerParams::of(&ronin_structs::SchedulerConfiguration::default(), None);
    assert_eq!(params.max_steps, MAX_STEPS);
}

// req: SCH-001 (the weights of a placement)
#[test]
fn a_placement_counts_its_parts() {
    let j = job(1, 100);
    let text = json(&j);
    // The job, once to reconcile and twice to place it, 50 for a placement; of
    // the node 3 as a candidate with 1 for the job's datacenter, 9 to look at
    // it, 8 for its class, 1 to rank it with 1 for its core, and 10 to score it.
    let one = 3 * text + 50 + 3 + 1 + 9 + 8 + 2 + 10;
    assert_eq!(steps(&view(&["n1"]), &j), one);
    // The class is checked once.
    assert_eq!(steps(&view(&["n1", "n2"]), &j), one + 3 + 9 + 2 + 10);
    // What is on a node is added up.
    let v = view(&["n1"]).with_alloc(other("a1", "n1", 100));
    assert_eq!(steps(&v, &j), one + 18);
    let mut three = other("a1", "n1", 100);
    let tasks = three.allocated_resources.as_mut().unwrap();
    let tasks = tasks.tasks.as_mut().unwrap();
    tasks.insert("u".into(), None);
    tasks.insert("v".into(), None);
    assert_eq!(steps(&view(&["n1"]).with_alloc(three), &j), one + 16 + 6);
    // The cores held there are read three times.
    let mut core = other("a1", "n1", 0);
    let tasks = core.allocated_resources.as_mut().unwrap();
    let task = tasks.tasks.as_mut().unwrap().get_mut("t").unwrap();
    task.as_mut().unwrap().cpu.reserved_cores = Some(vec![0]);
    assert_eq!(steps(&view(&["n1"]).with_alloc(core), &j), one + 18 + 3);
    // The text of a datacenter that is tried before.
    let mut far = job(1, 100);
    far.datacenters = Some(vec!["e".repeat(128), "dc1".into(), "f".repeat(128)]);
    let more = 3 * (json(&far) - text) + 9;
    assert_eq!(steps(&view(&["n1"]), &far), one + more);
    // That of a node, when it is listed and when it is looked at.
    let mut long = node("n1");
    long.datacenter = "e".repeat(640);
    let v = MemView::new("global").with_node(long);
    far.datacenters = None;
    let more = steps(&v, &far) - steps(&view(&["n1"]), &far);
    assert_eq!(more, 10 + 10);
    // The nodes that a rescheduled allocation ran on.
    let mut again = job(1, 100);
    again.task_groups.as_mut().unwrap()[0].reschedule_policy =
        Some(Box::new(ronin_structs::ReschedulePolicy {
            unlimited: true,
            ..Default::default()
        }));
    let failed = Allocation {
        name: "web.g[0]".into(),
        job_id: "web".into(),
        task_group: "g".into(),
        client_status: "failed".into(),
        job: Some(Arc::new(again.clone())),
        ..other("a1", "gone", 100)
    };
    let v = view(&["n1"]).with_alloc(failed);
    let more = 3 * (json(&again) - text) + 30 + 1;
    assert_eq!(steps(&v, &again), one + more);
    // What a node has no room for has a name.
    let mut port = job(1, 100);
    let taken = |label: usize| {
        let p = Port {
            label: "l".repeat(label),
            host_network: "l".repeat(label),
            ..Default::default()
        };
        Some(vec![NetworkResource {
            reserved_ports: Some(vec![p]),
            ..Default::default()
        }])
    };
    let mut of = |label| {
        port.task_groups.as_mut().unwrap()[0].networks = taken(label);
        steps(&view(&["n1"]), &port) - 3 * json(&port)
    };
    // The label as it is asked for, the network in the dimension.
    assert_eq!(of(640) - of(0), 10 + 10);
    // A node that has no room is not scored.
    let v = view(&["n1"]).with_alloc(other("a1", "n1", 1000));
    assert_eq!(steps(&v, &j), one + 18 - 10);
}

// req: SCH-001 (the weights of a placement: the class checks of a group are
// kept for its next placement; the job's text counts for each)
#[test]
fn each_placement_counts() {
    let v = view(&["n1"]);
    let mut two = job(2, 100);
    two.task_groups.as_mut().unwrap()[0].count = 2;
    let one = job(1, 100);
    let next = 2 * json(&two) + 50 + 9 + 2 + 10;
    assert_eq!(steps(&v, &two), steps(&v, &one) + next);
    // Another group's are not.
    let mut b = job(1, 100);
    let mut second = group(1, 100);
    second.name = "h".into();
    b.task_groups.as_mut().unwrap().push(second);
    assert_eq!(
        steps(&v, &b),
        json(&b) + 4 * json(&one) + 3 + 1 + 2 * (50 + 9 + 8 + 2 + 10),
        "two placements, each with the text of its group"
    );
}

// req: SCH-001 (the weights of a job's allocations)
#[test]
fn the_jobs_allocations_count() {
    let mut j = job(3, 100);
    j.version = 1;
    let mine = |i: usize| Allocation {
        id: format!("a{i}"),
        name: format!("web.g[{i}]"),
        job_id: "web".into(),
        task_group: "g".into(),
        job: Some(Arc::new(j.clone())),
        ..other("", "n1", 100)
    };
    let v = |n: usize| (0..n).fold(view(&["n1"]), |v, i| v.with_alloc(mine(i)));
    // Nothing to place: 30 for each.
    assert_eq!(steps(&v(3), &j), json(&j) + 90);
    // The same with more groups.
    let mut four = j.clone();
    let groups = four.task_groups.as_mut().unwrap();
    groups[0].count = 1;
    for name in ["h", "i", "k"] {
        let mut empty = group(0, 100);
        empty.name = name.into();
        groups.push(empty);
    }
    assert_eq!(steps(&v(1), &four), json(&four) + 30);
    // A spread and a distinct constraint read them for each placement, 3 a
    // piece, and count them with those placed already, 8 a piece.
    let plain = steps(&v(1), &j);
    let v1 = v(1);
    // `distinct_hosts` with "false" is off.
    let mut counted = j.clone();
    counted.task_groups.as_mut().unwrap()[0].constraints =
        Some(vec![c("", "distinct_hosts", "false")]);
    let text = 5 * (json(&counted) - json(&j));
    let more = steps(&v1, &counted) - plain - text;
    assert_eq!(more, 0);
    let mut counted = j.clone();
    counted.spreads = Some(vec![Spread {
        attribute: "${attr.rack}".into(),
        weight: 50,
        spread_target: None,
    }]);
    let text = 5 * (json(&counted) - json(&j));
    let more = steps(&v1, &counted) - plain - text;
    assert_eq!(
        more,
        3 + 8 + 3 + 16 + 2 * 3,
        "and to score the node with it"
    );
}

// req: SCH-001 (the ports and devices that are held on a node are read, also
// where nothing has room)
#[test]
fn what_allocations_hold_counts() {
    let network = |reserved: usize, dynamic: usize| {
        let ports = |n| Some(vec![Port::default(); n]);
        Some(vec![NetworkResource {
            reserved_ports: ports(reserved),
            dynamic_ports: ports(dynamic),
            ..Default::default()
        }])
    };
    let j = job(1, 100);
    let of = |hold: &dyn Fn(&mut AllocatedResources)| {
        let mut full = other("a1", "n1", 1000);
        hold(full.allocated_resources.as_mut().unwrap());
        steps(&view(&["n1"]).with_alloc(full), &j)
    };
    let task = |held: &mut AllocatedResources, of: &dyn Fn(&mut AllocatedTaskResources)| {
        of(held.tasks.as_mut().unwrap()["t"].as_mut().unwrap());
    };
    let none = of(&|_| {});
    let shared = of(&|r| r.shared.ports = Some(vec![AllocatedPortMapping::default(); 5]));
    assert_eq!(shared - none, 10);
    let shared = of(&|r| r.shared.networks = network(1, 2));
    assert_eq!(shared - none, 6);
    let ports = of(&|r| task(r, &|t| t.networks = network(3, 4)));
    assert_eq!(ports - none, 14);
    let devices = of(&|r| {
        task(r, &|t| {
            t.devices = Some(vec![AllocatedDeviceResource {
                device_i_ds: Some(vec!["d".repeat(64); 6]),
                ..Default::default()
            }]);
        });
    });
    assert_eq!(devices - none, 18);
}

// req: SCH-001 (an allocation that the plan stops is read with its node, too)
#[test]
fn stopped_allocations_of_a_node_count() {
    let mut old = job(1, 200);
    old.version = 0;
    let mut j = job(1, 100);
    j.version = 1;
    let mine = |status: &str| Allocation {
        name: "web.g[0]".into(),
        job_id: "web".into(),
        task_group: "g".into(),
        client_status: status.into(),
        job: Some(Arc::new(old.clone())),
        ..other("a1", "n1", 200)
    };
    let replaced = steps(&view(&["n1"]).with_alloc(mine("running")), &j);
    let placed = steps(&view(&["n1"]), &j);
    // The old job's group is found, and all of both is compared.
    let compared = 2 + 2 * json(&j);
    assert_eq!(replaced - placed, 30 + compared + 16);
}

// req: SCH-001 (the weights of a system job)
#[test]
fn a_system_jobs_nodes_count() {
    let mut j = job(1, 100);
    j.r#type = "system".into();
    let one = steps(&view(&["n1"]), &j);
    let two = steps(&view(&["n1", "n2"]), &j);
    // Once to see which nodes take it, once to place it there; the class once
    // each time.
    assert_eq!(two - one, 9 + 2 * json(&j) + 50 + 9 + 2 + 10);
}

// req: SCH-001, SCH-002 (the weights of a node)
#[test]
fn a_node_counts_what_is_read_of_it() {
    let v = MemView::new("global");
    let used = |j: &Job, n: &Node, g: &TaskGroup| {
        let mut matcher = Matcher::default();
        let mut f = Feasibility::new(&v, j, g, &[], &mut matcher);
        let found = f.check(n);
        (found, matcher.steps.used())
    };
    let j = job(1, 1);
    let g = group(1, 1);
    let ok = 8 + 1 + 1 + 8;
    assert_eq!(used(&j, &node("n1"), &g), (Ok(()), ok));
    // Long names, of which the datacenter is compared with each of the job's.
    let mut n = node("n1");
    n.datacenter = "d".repeat(640);
    n.node_class = "c".repeat(64);
    let mut two = j.clone();
    two.datacenters = Some(vec!["e".repeat(128), "*".into()]);
    assert_eq!(used(&two, &n, &g), (Ok(()), ok + 9 + 31));
    // A node that is not ready.
    let mut n = node("n1");
    n.status = "down".into();
    assert_eq!(used(&j, &n, &g), (Err(Filtered::NotReady), 9 + 3));
    // A constraint, and its key.
    let mut long = g.clone();
    long.constraints = Some(vec![c("${attr.long}", "=", &"y".repeat(128))]);
    let key = format!("${{attr.long}} = {}", "y".repeat(128));
    assert_eq!(
        used(&j, &node("n1"), &long),
        (
            Err(Filtered::Constraint(key.into())),
            ok + 3 + 2 + 1 + 12 + 2 * 2
        )
    );
    // Volumes.
    let mut volume = g.clone();
    volume.volumes = Some(IndexMap::from([(
        "v".to_string(),
        Some(ronin_structs::VolumeRequest {
            r#type: "host".into(),
            source: "s".repeat(64),
            ..Default::default()
        }),
    )]));
    assert_eq!(used(&j, &node("n1"), &volume).1, ok + 3 + 2);
}

// req: SCH-001 (distinct_property: a node's value is compared)
#[test]
fn a_distinct_property_counts() {
    let v = MemView::new("global");
    let mut g = group(1, 1);
    g.constraints = Some(vec![c("${attr.long}", "distinct_property", "2")]);
    let j = job(1, 1);
    let taken: [Proposed<'_>; 0] = [];
    let mut matcher = Matcher::default();
    Feasibility::new(&v, &j, &g, &taken, &mut matcher)
        .check(&node("n1"))
        .unwrap();
    assert_eq!(matcher.steps.used(), 18 + 2 + 10);
    // The value of each allocation's node is read once.
    let v = v.with_node(node("n1")).with_alloc(Allocation {
        job_id: "web".into(),
        task_group: "g".into(),
        ..other("a1", "n1", 1)
    });
    let mut matcher = Matcher::default();
    let mut f = Feasibility::new(&v, &j, &g, &taken, &mut matcher);
    for _ in 0..2 {
        f.check(&node("n1")).unwrap();
    }
    assert_eq!(matcher.steps.used(), 30 + 3 + 8 + 10 + 21);
    // One that the plan stops is read, too, but not counted.
    let mut stopped = Overlay::new(&v);
    stopped.stop("a1");
    let mut matcher = Matcher::default();
    Feasibility::new(&stopped, &j, &g, &taken, &mut matcher)
        .check(&node("n1"))
        .unwrap();
    assert_eq!(matcher.steps.used(), 30 + 3);
}

// req: SCH-001 (the more allocations a constraint counts, the longer each takes)
#[test]
fn many_counted_allocations_count_more() {
    let v = view(&["n1"]);
    let mut g = group(1, 1);
    g.constraints = Some(vec![c("${attr.rack}", "distinct_property", "1000000")]);
    let j = job(1, 1);
    let of = |n: usize| {
        let placed = Proposed {
            node_id: "n1",
            task_group: "g",
        };
        let proposed = vec![placed; n];
        let mut matcher = Matcher::default();
        let mut f = Feasibility::new(&v, &j, &g, &proposed, &mut matcher);
        f.check(&node("n1")).unwrap();
        matcher.steps.used()
    };
    let none = of(0);
    for (n, each) in [
        (1, 8),
        (7999, 8),
        (8000, 9),
        (71_999, 16),
        (72_000, 17),
        (80_000, 17),
    ] {
        assert_eq!(of(n) - none, n as u64 * each, "{n}");
    }
}

// req: SCH-001, SCH-002 (the weights of a check)
#[test]
fn a_check_counts_its_texts() {
    let of = |op: &str, l: &str, r: &str| {
        let mut m = Matcher::default();
        m.compare(op, Some(l), Some(r));
        m.steps.used()
    };
    let x = |n: usize| "x".repeat(n);
    assert_eq!(of("=", "a", "b"), 1);
    assert_eq!(of("=", &x(64), &x(64)), 3);
    // At worst each item of one set is compared with each of the other.
    for op in ["set_contains", "set_contains_all", "set_contains_any"] {
        assert_eq!(of(op, &x(80), &x(100)), 1 + 2 + 200, "{op}");
    }
    assert_eq!(of("version", &x(768), ">= 1"), 1 + 12 + 4 + 48);
    assert_eq!(of("semver", &x(768), ">= 1"), 1 + 12 + 48);
    // A requirement is parsed once, but one behind the first 100 at each use.
    for (op, product) in [("version", 3 * 300 / 768), ("semver", 0)] {
        let mut m = Matcher::default();
        for i in 0..=100 {
            let requirement = format!("{:0300}", 1000 + i);
            m.compare(op, Some("1.2"), Some(&requirement));
        }
        for (requirement, parsed) in [(1000, 0), (1100, 50)] {
            let before = m.steps.used();
            m.compare(op, Some("1.2"), Some(&format!("{requirement:0300}")));
            assert_eq!(m.steps.used() - before, 1 + 4 + product + parsed, "{op}");
        }
    }
    // The targets themselves, then the values.
    let mut m = Matcher::default();
    m.matches(&c(&x(640), "=", &x(64)), &node("n1"), "global");
    assert_eq!(m.steps.used(), 11 + 12);
}

// req: SCH-001, SCH-002 (the weights of a pattern: the first limit that it
// fits is what a byte of the text counts)
#[test]
fn a_pattern_counts_its_size() {
    let limits = [1, 8, 64, 512, 4096, 10 << 10];
    // A pattern, which of the limits it fits, and the bytes of the text.
    for (pattern, at) in [
        ("a".to_string(), 0),
        (r"\p{L}{3}".to_string(), 3),
        (format!("(?i)n1|{}", r"\p{Any}".repeat(15)), 2),
    ] {
        let mut m = Matcher::default();
        m.compare("regexp", Some(&"b".repeat(32)), Some(&pattern));
        let tried: u64 = limits[..=at].iter().sum();
        let compile = 60 * pattern.len() as u64 * (at as u64 + 1) + 25 * tried;
        let check = 1 + (32 + pattern.len() as u64) / 64;
        assert_eq!(
            m.steps.used(),
            check + compile + 32 * limits[at],
            "{pattern}"
        );
        // It is compiled once.
        let before = m.steps.used();
        m.compare("regexp", Some(&"b".repeat(32)), Some(&pattern));
        assert_eq!(
            m.steps.used() - before,
            check + 32 * limits[at],
            "{pattern}"
        );
    }
    // One that compiles with no limit costs all of them, and no search.
    let mut m = Matcher::default();
    assert!(!m.compare("regexp", Some("("), Some("(")));
    assert_eq!(m.steps.used(), 1 + 6 * 60 + 25 * limits.iter().sum::<u64>());
}

// req: SCH-001 (once the steps are spent no work is done)
#[test]
fn a_spent_matcher_matches_nothing() {
    for (op, l, r) in [
        ("=", "a", "a"),
        ("regexp", "a", "a"),
        ("version", "1.2.3", ">= 1"),
        ("set_contains", "a", "a"),
        ("set_contains_any", "a", "a"),
    ] {
        let mut m = Matcher::default();
        assert!(m.compare(op, Some(l), Some(r)), "{op}");
        let all = m.steps.used();
        let mut m = Matcher::default();
        m.steps.limit(all - 1);
        assert!(!m.compare(op, Some(l), Some(r)), "{op}");
        // Nor when it was compiled before.
        let mut m = Matcher::default();
        m.compare(op, Some(l), Some(r));
        m.steps.limit(all);
        assert!(!m.compare(op, Some(l), Some(r)), "{op}");
    }
}

// req: SCH-001 (patterns in the attributes of nodes count too)
#[test]
fn patterns_of_nodes_count() {
    let mut j = job(1, 100);
    j.constraints = Some(vec![c("${node.unique.name}", "regexp", "${attr.pattern}")]);
    let same = view(&["n1", "n2"]);
    let mut n2 = node("n2");
    n2.attributes
        .as_mut()
        .unwrap()
        .insert("pattern".into(), "[a-y]+".into());
    let differ = view(&["n1"]).with_node(n2);
    let more = steps(&differ, &j) - steps(&same, &j);
    let mut m = Matcher::default();
    m.compare("regexp", Some(""), Some("[a-y]+"));
    assert_eq!(more, m.steps.used() - 1);
}

/// Always the smallest value.
#[derive(Debug)]
struct First;

impl Random for First {
    fn next_u64(&self) -> u64 {
        0
    }
}

// req: SCH-005 (what does not parse in the reserved ports is no range to read)
#[test]
fn only_ranges_that_parse_count() {
    let of = |ports: &str| {
        let mut n = node("n1");
        n.reserved_resources = Some(Box::new(NodeReservedResources {
            networks: NodeReservedNetworkResources {
                reserved_host_ports: ports.into(),
            },
            ..Default::default()
        }));
        let ask = PortAsk {
            label: "http".into(),
            value: Some(1),
            to: 0,
            host_network: "none".into(),
        };
        let mut s = Steps::default();
        let _ = ports::assign(&n, &Usage::default(), &[ask], &First, &mut s);
        s.used()
    };
    let text = of("1000000");
    assert_eq!(of("x-60000"), text);
    assert_eq!(of("60000-x"), text);
    assert_eq!(of("100-600"), text + 500);
}

// req: SCH-001, SCH-005 (the weights of ports)
#[test]
fn ports_count_what_is_read() {
    let mut n = node("n1");
    n.node_resources.as_mut().unwrap().node_networks = Some(vec![NodeNetworkResource {
        addresses: Some(vec![
            NodeNetworkAddress {
                alias: "a".repeat(640),
                ..Default::default()
            },
            NodeNetworkAddress {
                alias: "default".into(),
                address: "10.0.0.1".into(),
                reserved_ports: "9000-9010".into(),
                ..Default::default()
            },
        ]),
        ..Default::default()
    }]);
    n.reserved_resources = Some(Box::new(NodeReservedResources {
        networks: NodeReservedNetworkResources {
            reserved_host_ports: "22,80-82, 90 - 95  ".into(),
        },
        ..Default::default()
    }));
    let ask = |value| PortAsk {
        label: "http".into(),
        value,
        to: 0,
        host_network: "default".into(),
    };
    let of = |ports: &[u16], asks: &[PortAsk]| {
        let used = Usage {
            ports: ports.iter().map(|p| ("10.0.0.1".into(), *p)).collect(),
            cores: BTreeSet::from([0]),
            device_ids: BTreeSet::from(["d".into(), "e".into()]),
            ..Default::default()
        };
        let mut s = Steps::default();
        let ok = ports::assign(&n, &used, asks, &First, &mut s).is_ok();
        (ok, s.used())
    };
    assert_eq!(of(&[], &[]), (true, 0));
    // The core, the devices, the text and the entries of the reserved ports;
    // for each port the addresses and theirs.
    let read = 1 + 4 + 1 + 19 / 8 + 2 + 5;
    let address = 3 + (1 + 10) + 1 + 9 / 8 + 10;
    assert_eq!(of(&[], &[ask(Some(1))]), (true, read + address));
    let labelled = PortAsk {
        label: "l".repeat(640),
        ..ask(Some(1))
    };
    assert_eq!(of(&[], &[labelled]), (true, read + address + 10));
    let two = [ask(Some(1)), ask(None)];
    assert_eq!(of(&[], &two), (true, read + 2 * address));
    // The range is read when no draw is free.
    let range = 32000 - 20000;
    assert_eq!(
        of(&[20000], &[ask(None)]),
        (true, read + 2 + address + range)
    );
    for limit in [read + 1, read + 2 + address - 1, read + 2 + address] {
        let mut s = Steps::default();
        s.limit(limit);
        let used = Usage {
            ports: BTreeSet::from([("10.0.0.1".into(), 20000)]),
            cores: BTreeSet::from([0]),
            device_ids: BTreeSet::from(["d".into(), "e".into()]),
            ..Default::default()
        };
        assert!(ports::assign(&n, &used, &[ask(None)], &First, &mut s).is_err());
    }
}

// req: SCH-001, SCH-005 (the weights of devices)
#[test]
fn devices_count_what_is_read() {
    let map = Value::Map(vec![
        (Value::str("Unit"), Value::str("MHz")),
        (Value::str("Int"), Value::Int(1500)),
    ]);
    let device = |name: &str| NodeDeviceResource {
        vendor: "nvidia".into(),
        r#type: "gpu".into(),
        name: name.into(),
        instances: Some(
            (0..12)
                .map(|i| NodeDevice {
                    id: format!("{name}-{i}{}", "-".repeat(if i == 0 { 64 } else { 0 })),
                    healthy: true,
                    ..Default::default()
                })
                .collect(),
        ),
        attributes: Some(IndexMap::from([
            ("memory".to_string(), Some(Value::Int(1))),
            ("clock".to_string(), Some(map.clone())),
        ])),
    };
    let mut n = node("n1");
    n.node_resources.as_mut().unwrap().devices = Some(vec![device("a"), device("b")]);
    let of = |name: &str, constraints: Vec<Constraint>| {
        let ask = DeviceAsk {
            task: "t".into(),
            name: name.into(),
            count: 1,
            constraints,
            affinities: vec![],
        };
        let mut m = Matcher::default();
        let ok = devices::assign(&n, &Usage::default(), &[ask], &mut m).is_ok();
        (ok, m.steps.used())
    };
    // 12 instances, a long ID, a number and a quantity of two entries.
    let read = 12 + 1 + 1 + 3;
    assert_eq!(of("gpu", vec![]), (true, 3 + read));
    assert_eq!(of("fpga", vec![]), (false, 3));
    assert_eq!(of(&"g".repeat(128), vec![]), (false, 1 + 2 * 3));
    let check = c("${device.model}", "=", "b");
    assert_eq!(
        of("gpu", vec![check]),
        (true, 3 + 2 * (read + 1 + read / 4 + 1))
    );
    let mut m = Matcher::default();
    m.steps.limit(3 + read - 1);
    let ask = DeviceAsk {
        task: "t".into(),
        name: "gpu".into(),
        count: 1,
        constraints: vec![],
        affinities: vec![],
    };
    assert!(devices::assign(&n, &Usage::default(), &[ask], &mut m).is_err());
}

// req: SCH-001, SCH-003 (the weights of affinities and spreads)
#[test]
fn scores_count_their_texts() {
    let n = node("n1");
    let fit = Fit {
        cpu_mhz: 0,
        cores: vec![],
        memory_max_mb: 0,
        cpu_after: 0.5,
        memory_after: 0.5,
    };
    let of = |affinities: &[&Affinity], spreads: &[&Spread]| {
        let mut m = Matcher::default();
        score(
            &ScoreInput {
                node: &n,
                fit: &fit,
                algorithm: Algorithm::Binpack,
                same_group_on_node: 0,
                group_count: 1,
                previous_nodes: &[],
                affinities,
                spreads,
                spread_counts: &vec![HashMap::new(); spreads.len()],
                spread_totals: &vec![1; spreads.len()],
                region: "global",
            },
            &mut m,
        );
        m.steps.used()
    };
    assert_eq!(of(&[], &[]), 0);
    let affinity = |l: &str, op: &str, r: &str| Affinity {
        l_target: l.into(),
        operand: op.into(),
        r_target: r.into(),
        weight: 50,
    };
    // Its own step and that of the check.
    assert_eq!(of(&[&affinity("${attr.rack}", "=", "r1")], &[]), 2);
    // 11 + 128 bytes of targets, 640 + 128 of values.
    let long = affinity("${attr.long}", "=", &"y".repeat(128));
    assert_eq!(of(&[&long], &[]), 1 + 14 + 1 + 12);
    let spread = |attribute: &str, targets: Vec<SpreadTarget>| Spread {
        attribute: attribute.into(),
        weight: 50,
        spread_target: Some(targets),
    };
    assert_eq!(of(&[], &[&spread("${attr.rack}", vec![])]), 3);
    let target = |value: String| SpreadTarget { value, percent: 50 };
    let long = spread(
        "${attr.long}",
        vec![target("r1".into()), target("y".repeat(192))],
    );
    assert_eq!(of(&[], &[&long]), 3 + 1 + 4 + 10);
    assert_eq!(of(&[], &[&spread("${attr.none}", vec![])]), 0);
}

// req: SCH-001, SCH-003 (the weights of preemption: all of a node's
// allocations are added up in each round)
#[test]
fn preemption_counts_its_rounds() {
    let mut n = node("n1");
    n.reserved_resources = Some(Box::new(NodeReservedResources {
        cpu: NodeReservedCpuResources {
            cpu_shares: 0,
            reserved_cpu_cores: Some(vec![0]),
        },
        ..Default::default()
    }));
    let live = [
        other("a", "n1", 300),
        other("b", "n1", 300),
        other("c", "n1", 400),
    ];
    let live: Vec<&Allocation> = live.iter().collect();
    let mut j = job(1, 0);
    j.priority = 80;
    let planned = Usage {
        cores: BTreeSet::from([0, 1]),
        ..Default::default()
    };
    // The cores of the node and those reserved, the three allocations of 7
    // steps three times, and the cores of the plan.
    let round = 2 + 3 * 21 + 2;
    let of = |cpu: i64, limit: u64| {
        let ask = Ask {
            cpu_mhz: cpu,
            ..Default::default()
        };
        let mut m = Matcher::default();
        m.steps.limit(limit);
        let found = victims(
            &n,
            &live,
            &planned,
            &ask,
            &j,
            false,
            &Seeded::new(1),
            &mut m,
        );
        (found.map(|v| v.len()), m.steps.used())
    };
    // Without all of them, and as it is.
    assert_eq!(of(0, u64::MAX), (Some(0), 2 * round));
    let (found, used) = of(400, u64::MAX);
    assert_eq!(found, Some(1));
    assert_eq!(used % round, 0);
    assert!(used > 2 * round);
    assert_eq!(of(400, used).0, Some(1));
    assert_eq!(of(400, used - 1).0, None, "spent");
}

// req: SCH-001, SCH-003 (preemption counts what is on the nodes again)
#[test]
fn preempting_counts_in_an_evaluation() {
    let v = view(&["n1"]).with_alloc(other("a1", "n1", 1000));
    let j = job(1, 900);
    let mut above = j.clone();
    above.priority = 80;
    // The same work until the node has no room, then the allocation is read
    // again, the rounds of `victims`, and the node ranked once more.
    let round = 1 + 3 * 7;
    let more = steps(&v, &above) - steps(&v, &j);
    let rest = 18 + 2 + 10;
    assert_eq!((more - rest) % round, 0, "{more}");
    assert!(more > rest + round);
}

/// `n` allocations of the group `g` of version 0 of `j`, all on the node n1.
fn running(v: MemView, j: &Job, n: usize) -> MemView {
    let old = Arc::new(Job {
        version: 0,
        ..j.clone()
    });
    (0..n).fold(v, |v, i| {
        v.with_alloc(Allocation {
            name: format!("web.g[{i}]"),
            job_id: "web".into(),
            task_group: "g".into(),
            job: Some(Arc::clone(&old)),
            ..other(&format!("mine-{i}"), "n1", 1)
        })
    })
}

// req: SCH-001 (what stops a job costs no steps, whatever the job asks for: it
// could not be stopped otherwise)
#[test]
fn a_job_can_be_stopped_whatever_it_costs() {
    for kind in ["service", "batch", "system", "sysbatch"] {
        let mut j = costly_job();
        j.r#type = kind.into();
        j.datacenters = Some((0..100).map(|i| format!("dc{i}*")).collect());
        let v = running(view(&["n1", "n2"]), &j, 3);
        assert!(
            run_with(&v, &j, 5, &mut Matcher::default()).is_err(),
            "{kind}"
        );
        j.stop = true;
        // As a system job's stop runs, and without the job.
        for (eval, job) in [(kind, Some(&j)), ("service", Some(&j)), (kind, None)] {
            let mut matcher = Matcher::default();
            let (plan, _) = run_eval(&v, eval, job, 0, &mut matcher).unwrap();
            assert_eq!(plan.stop.len(), 3, "{kind}");
            assert_eq!(matcher.steps.used(), 0, "{kind}");
        }
    }
}

// req: SCH-001 (an evaluation that places nothing does not look for nodes, nor
// at what only a placement needs)
#[test]
fn what_places_nothing_looks_for_no_node() {
    // As many as wanted run already: the reconciler's steps are all.
    let mut j = job(3, 100);
    j.constraints = Some(vec![c("${attr.long}", "distinct_property", "9")]);
    let v = running(view(&["n1", "n2"]), &j, 3);
    assert_eq!(steps(&v, &j), json(&j) + 3 * 30);
    // Fewer are wanted.
    j.task_groups.as_mut().unwrap()[0].count = 1;
    assert_eq!(steps(&v, &j), json(&j) + 3 * 30);
    // A system job looks at each node, but no one takes an allocation.
    let mut j = job(1, 100);
    j.r#type = "system".into();
    let idle = |id: &str| Node {
        scheduling_eligibility: "ineligible".into(),
        ..node(id)
    };
    let v = MemView::new("global")
        .with_node(idle("n1"))
        .with_node(idle("n2"));
    let v = running(v, &j, 1);
    let plain = steps(&v, &j) - 2 * json(&j);
    j.constraints = Some(vec![c("${attr.long}", "distinct_property", "9")]);
    assert_eq!(steps(&v, &j) - 2 * json(&j), plain);
}

// req: SCH-001 (a datacenter is matched once for all groups and placements, and
// counts the patterns that are tried)
#[test]
fn a_datacenter_is_matched_once() {
    for (kind, runs) in [("system", 1), ("system", 0), ("service", 0)] {
        let of = |first: usize, last: usize| {
            let mut j = job(1, 100);
            j.r#type = kind.into();
            let more = (0..2).map(|i| TaskGroup {
                name: format!("h{i}"),
                ..group(1, 100)
            });
            j.task_groups.as_mut().unwrap().extend(more);
            let mut dcs = vec!["e1".to_string(); first];
            dcs.push("dc1".into());
            dcs.extend(vec!["e1".to_string(); last]);
            j.datacenters = Some(dcs);
            let v = view(&["n1", "n2"]);
            let v = if runs == 1 { running(v, &j, 1) } else { v };
            steps(&v, &j)
        };
        assert_eq!(of(1000, 0) - of(0, 1000), 1000, "{kind}");
    }
}

// req: SCH-001 (the drivers and volumes of a group count as they are looked up)
#[test]
fn what_is_looked_up_on_a_node_counts() {
    let v = MemView::new("global");
    let j = job(1, 1);
    let of = |drivers: &[&str], volumes: usize| {
        let mut g = group(1, 1);
        let task = g.tasks.as_ref().unwrap()[0].clone();
        let tasks = drivers.iter().map(|d| Task {
            driver: (*d).into(),
            ..task.clone()
        });
        g.tasks = Some(tasks.collect());
        let volume = |i: usize| {
            let request = ronin_structs::VolumeRequest {
                r#type: "host".into(),
                source: "v".repeat(128),
                ..Default::default()
            };
            (i.to_string(), Some(request))
        };
        g.volumes = Some((0..volumes).map(volume).collect());
        let mut m = Matcher::default();
        let _ = Feasibility::new(&v, &j, &g, &[], &mut m).check(&node("n1"));
        m.steps.used()
    };
    let none = of(&["no"], 5);
    assert_eq!(of(&["no", "docker", "docker"], 5), none);
    assert_eq!(of(&["docker", "docker", "no"], 5), none + 2);
    assert_eq!(of(&[&"n".repeat(128)], 5), none + 2);
    // The first volume is missing.
    assert_eq!(of(&["docker"], 5), of(&["docker"], 1));
    assert_eq!(of(&["docker"], 1), of(&["docker"], 0) + 3 + 3);
}

// req: SCH-001 (a name counts where it is compared or copied for an allocation)
#[test]
fn long_names_count() {
    // For each allocation of the job.
    let of = |name: &str, constraints: Vec<Constraint>, count: i64, n: usize| {
        let mut j = job(count, 100);
        j.version = 1;
        let g = &mut j.task_groups.as_mut().unwrap()[0];
        g.name = name.into();
        g.constraints = Some(constraints);
        let v = (0..n).fold(view(&["n1"]), |v, i| {
            v.with_alloc(Allocation {
                name: format!("web.g[{i}]"),
                job_id: "web".into(),
                task_group: name.into(),
                job: Some(Arc::new(j.clone())),
                ..other(&format!("a{i}"), "n1", 1)
            })
        });
        steps(&v, &j)
    };
    let long = "g".repeat(640);
    let each = |name: &str, cs: &[Constraint], more: usize| {
        let of = |n: usize| of(name, cs.to_vec(), i64::try_from(n + more).unwrap(), n);
        (of(4) - of(2)) / 2
    };
    assert_eq!(each("g", &[], 0), 30);
    assert_eq!(each(&long, &[], 0), 30 + 10);
    // Once more for each older version, to find the group in it.
    let old = |name: &str| {
        let mut j = job(1, 100);
        j.version = 1;
        j.task_groups.as_mut().unwrap()[0].name = name.into();
        let v = view(&["n1"]).with_alloc(Allocation {
            name: "web.g[0]".into(),
            job_id: "web".into(),
            task_group: name.into(),
            job: Some(Arc::new(Job {
                version: 0,
                datacenters: None,
                ..j.clone()
            })),
            ..other("a1", "n1", 1)
        });
        let mut steps = Steps::default();
        // What is outside of the group differs, so it is not compared.
        reconcile(&v, Some(&j), &web(), None, 0, &mut steps);
        steps.used()
    };
    assert_eq!(old(&long) - old("g"), 10);
    // On the node, too.
    assert_eq!(each("g", &[], 1), 30 + 18);
    assert_eq!(each(&long, &[], 1), 30 + 10 + 18 + 10);
    // And for a constraint of the group.
    let distinct = [c("${attr.rack}", "distinct_property", "99")];
    assert_eq!(each(&long, &distinct, 1), 68 + 3 + 8 + 10);
}

/// An evaluation of the job `web`.
fn web() -> Evaluation {
    Evaluation {
        namespace: "default".into(),
        job_id: "web".into(),
        ..Default::default()
    }
}

// req: SCH-001 (an old job is compared once outside of its groups, and once for
// each group; both count their texts)
#[test]
fn old_jobs_count_what_is_compared() {
    let of = |versions: usize, job_meta: usize, meta: usize| {
        let mut j = job(2, 100);
        j.constraints = Some(vec![c("", "is_not_set", &"x".repeat(job_meta))]);
        let g = &mut j.task_groups.as_mut().unwrap()[0];
        let task = &mut g.tasks.as_mut().unwrap()[0];
        task.meta = Some(IndexMap::from([("m".into(), "x".repeat(meta))]));
        j.version = 9;
        let old = |version: usize| {
            let version = version as u64;
            Arc::new(Job {
                version,
                ..j.clone()
            })
        };
        let olds: Vec<Arc<Job>> = (0..versions).map(old).collect();
        let v = (0..2).fold(view(&["n1"]), |v, i| {
            v.with_alloc(Allocation {
                name: format!("web.g[{i}]"),
                job_id: "web".into(),
                task_group: "g".into(),
                job: Some(Arc::clone(&olds[i % versions])),
                ..other(&format!("a{i}"), "n1", 1)
            })
        });
        steps(&v, &j)
    };
    // 1/64 of the job, and 1/32 for each old one that is compared.
    let plain = of(2, 0, 0);
    assert_eq!(of(2, 6400, 0) - plain, 100 + 2 * 200);
    assert_eq!(of(2, 0, 6400) - plain, 100 + 2 * 200);
    // Both allocations share it.
    assert_eq!(of(1, 0, 6400) - of(1, 0, 0), 100 + 200);
}

// req: SCH-001 (nothing is updated in place unless all of it was compared)
#[test]
fn a_spent_comparison_updates_nothing_in_place() {
    let old = job(1, 100);
    let mut new = old.clone();
    new.version = 1;
    let v = view(&["n1"]).with_alloc(Allocation {
        name: "web.g[0]".into(),
        job_id: "web".into(),
        task_group: "g".into(),
        job: Some(Arc::new(old)),
        ..other("a1", "n1", 1)
    });
    let in_place = |limit| {
        let mut s = Steps::default();
        s.limit(limit);
        let r = reconcile(&v, Some(&new), &web(), None, 0, &mut s);
        (r.in_place, s.used())
    };
    let (updated, all) = in_place(u64::MAX);
    assert_eq!(updated, ["a1"]);
    assert_eq!(in_place(all).0, ["a1"]);
    for limit in 0..all {
        assert!(in_place(limit).0.is_empty(), "{limit}");
    }
}

// req: SCH-001 (the distinct constraints of a system job count the job's
// allocations for each of its groups)
#[test]
fn a_system_jobs_distinct_constraints_count() {
    let of = |constraints: usize, allocs: usize| {
        let mut j = job(1, 100);
        j.r#type = "system".into();
        j.constraints = Some(vec![
            c("${attr.rack}", "distinct_property", "9");
            constraints
        ]);
        // n2 is refused, so nothing is placed.
        let v = running(view(&["n1", "n2"]), &j, allocs);
        steps(&v, &j)
    };
    let per_alloc = |constraints| (of(constraints, 110) - of(constraints, 10)) / 100;
    assert!(per_alloc(1000) >= per_alloc(1) + 999);
}

// req: SCH-001 (the canaries that a job asks for count before they are made:
// nothing limits their number)
#[test]
fn canaries_count() {
    let mut j = job(1, 100);
    j.version = 1;
    j.task_groups.as_mut().unwrap()[0].name = "group".into();
    j.task_groups.as_mut().unwrap()[0].tasks.as_mut().unwrap()[0].driver = "exec".into();
    let mut asks = |canary| {
        j.update = UpdateStrategy {
            max_parallel: 1,
            canary,
            ..Default::default()
        };
        let mut old = j.clone();
        old.task_groups.as_mut().unwrap()[0].tasks.as_mut().unwrap()[0].driver = "docker".into();
        let v = view(&["n1"]).with_alloc(Allocation {
            name: "web.group[0]".into(),
            job_id: "web".into(),
            task_group: "group".into(),
            job: Some(Arc::new(Job { version: 0, ..old })),
            ..other("mine", "n1", 1)
        });
        let mut matcher = Matcher::default();
        let r = run_with(&v, &j, 1_000_000, &mut matcher);
        r.map(|(plan, outcome)| {
            (
                plan.place.len(),
                outcome.queued["group"],
                matcher.steps.used(),
            )
        })
    };
    // No node has the driver, so only the first one looks for a place.
    let (_, one, few) = asks(1).unwrap();
    let (_, two, more) = asks(2).unwrap();
    assert_eq!((one, two), (1, 2));
    assert_eq!(more - few, 500 + 3 + 2 * 5);
    assert!(asks(i64::MAX).is_err());
}

// req: SCH-006 (a diff counts each byte of a job at each level around it)
#[test]
fn a_diff_counts_the_levels_of_a_job() {
    let of = |name: &str, group: &str| {
        let mut j = job(1, 100);
        j.name = name.into();
        j.task_groups.as_mut().unwrap()[0].name = group.into();
        diff_steps(&j)
    };
    let plain = of("", "");
    assert!(plain > 0);
    assert_eq!(of(&"n".repeat(300), "") - plain, 100);
    // What is quoted is no level, and the escapes count.
    assert_eq!(of(&r#"{["\"#.repeat(50), "") - plain, 100);
    assert_eq!(of(&r#""]}\"#.repeat(50), "") - plain, 100);
    // Inside the job, its list of groups, and the group.
    assert_eq!(of("", &"g".repeat(300)) - plain, 300);
}
