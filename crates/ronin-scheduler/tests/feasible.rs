//! The feasibility phase: filters in order, the computed-class cache and
//! placement metrics (public scheduling docs).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)] // test-only

use indexmap::IndexMap;
use ronin_scheduler::constraint::Matcher;
use ronin_scheduler::distinct::Proposed;
use ronin_scheduler::feasible::{Feasibility, Filtered};
use ronin_scheduler::testing::MemView;
use ronin_structs::{
    Allocation, Constraint, DriverInfo, Job, Node, Task, TaskGroup, VolumeRequest,
};

fn c(l: &str, op: &str, r: &str) -> Constraint {
    Constraint {
        l_target: l.into(),
        operand: op.into(),
        r_target: r.into(),
    }
}

fn node(id: &str) -> Node {
    Node {
        id: id.into(),
        name: id.into(),
        status: "ready".into(),
        scheduling_eligibility: "eligible".into(),
        node_pool: "default".into(),
        datacenter: "dc1".into(),
        node_class: "large".into(),
        computed_class: "v1:large".into(),
        attributes: Some(IndexMap::from([
            ("kernel.name".to_string(), "linux".to_string()),
            ("unique.hostname".to_string(), id.to_string()),
        ])),
        drivers: Some(IndexMap::from([(
            "docker".to_string(),
            Some(DriverInfo {
                detected: true,
                healthy: true,
                ..Default::default()
            }),
        )])),
        host_volumes: Some(IndexMap::from([("data".to_string(), None)])),
        ..Default::default()
    }
}

fn group() -> TaskGroup {
    TaskGroup {
        name: "web".into(),
        constraints: Some(vec![c("${attr.kernel.name}", "=", "linux")]),
        tasks: Some(vec![Task {
            name: "t".into(),
            driver: "docker".into(),
            constraints: Some(vec![c("${node.class}", "!=", "tiny")]),
            ..Default::default()
        }]),
        volumes: Some(IndexMap::from([(
            "v".to_string(),
            Some(VolumeRequest {
                r#type: "host".into(),
                source: "data".into(),
                ..Default::default()
            }),
        )])),
        ..Default::default()
    }
}

fn job(constraints: Vec<Constraint>) -> Job {
    Job {
        id: "web".into(),
        namespace: "default".into(),
        datacenters: Some(vec!["dc*".into()]),
        constraints: Some(constraints),
        ..Default::default()
    }
}

fn check(v: &MemView, job: &Job, group: &TaskGroup, n: &Node) -> Result<(), Filtered> {
    Feasibility::new(v, job, group, &[], &mut Matcher::default()).check(n)
}

// req: SCH-002 (feasibility)
#[test]
fn a_feasible_node_passes_every_check() {
    let v = MemView::new("global");
    assert_eq!(check(&v, &job(vec![]), &group(), &node("n1")), Ok(()));
}

// req: SCH-002 (feasibility)
#[test]
fn each_filter_reports_its_reason() {
    let v = MemView::new("global").with_alloc(Allocation {
        id: "a1".into(),
        node_id: "taken".into(),
        namespace: "default".into(),
        job_id: "web".into(),
        task_group: "web".into(),
        desired_status: "run".into(),
        client_status: "running".into(),
        ..Default::default()
    });
    let g = group();
    let cases: Vec<(&str, Job, TaskGroup, Node, Filtered)> = vec![
        (
            "not ready",
            job(vec![]),
            g.clone(),
            Node {
                status: "down".into(),
                ..node("n1")
            },
            Filtered::NotReady,
        ),
        (
            "pool",
            job(vec![]),
            g.clone(),
            Node {
                node_pool: "prod".into(),
                ..node("n1")
            },
            Filtered::Pool,
        ),
        (
            "datacenter",
            job(vec![]),
            g.clone(),
            Node {
                datacenter: "eu1".into(),
                ..node("n1")
            },
            Filtered::Datacenter,
        ),
        (
            "driver",
            job(vec![]),
            g.clone(),
            Node {
                drivers: None,
                ..node("n1")
            },
            Filtered::Driver("docker".into()),
        ),
        (
            "job constraint",
            job(vec![c("${attr.kernel.name}", "=", "windows")]),
            g.clone(),
            node("n1"),
            Filtered::Constraint("${attr.kernel.name} = windows".into()),
        ),
        (
            "task constraint",
            job(vec![]),
            g.clone(),
            Node {
                node_class: "tiny".into(),
                ..node("n1")
            },
            Filtered::Constraint("${node.class} != tiny".into()),
        ),
        (
            "host volume",
            job(vec![]),
            g.clone(),
            Node {
                host_volumes: None,
                ..node("n1")
            },
            Filtered::HostVolume("data".into()),
        ),
        (
            "distinct hosts",
            job(vec![c("", "distinct_hosts", "true")]),
            g.clone(),
            node("taken"),
            Filtered::DistinctHosts,
        ),
        (
            "distinct property",
            job(vec![]),
            TaskGroup {
                constraints: Some(vec![c("${meta.rack}", "distinct_property", "1")]),
                ..g.clone()
            },
            node("n1"),
            Filtered::DistinctProperty("${meta.rack} distinct_property 1".into()),
        ),
    ];
    for (name, j, g, n, want) in cases {
        assert_eq!(check(&v, &j, &g, &n), Err(want), "{name}");
    }
}

// req: SCH-002 (node class caching)
#[test]
fn class_cache_skips_repeated_class_checks() {
    let v = MemView::new("global");
    let (j, g) = (job(vec![c("${attr.kernel.name}", "=", "windows")]), group());
    let mut m = Matcher::default();
    let mut f = Feasibility::new(&v, &j, &g, &[], &mut m);
    let windows = Filtered::Constraint("${attr.kernel.name} = windows".into());
    for i in 0..100 {
        assert_eq!(f.check(&node(&format!("n{i}"))), Err(windows.clone()));
    }
    assert_eq!(f.class_checks(), 1);
    // The nodes share the text of the key, which can be long.
    let mut key = |id: &str| match f.check(&node(id)) {
        Err(Filtered::Constraint(key)) => key,
        other => panic!("{other:?}"),
    };
    assert!(std::sync::Arc::ptr_eq(&key("a"), &key("b")));
    // Another class is checked on its own; no class is never cached.
    let other = Node {
        computed_class: "v1:small".into(),
        ..node("o1")
    };
    assert_eq!(f.check(&other), Err(windows.clone()));
    for i in 0..3 {
        let classless = Node {
            computed_class: String::new(),
            ..node(&format!("c{i}"))
        };
        assert_eq!(f.check(&classless), Err(windows.clone()));
    }
    assert_eq!(f.class_checks(), 5);
}

// req: SCH-002 (node class caching)
#[test]
fn unique_constraints_bypass_the_class_cache() {
    let v = MemView::new("global");
    let j = job(vec![c("${attr.unique.hostname}", "=", "n2")]);
    let g = group();
    let mut m = Matcher::default();
    let mut f = Feasibility::new(&v, &j, &g, &[], &mut m);
    assert_eq!(
        f.check(&node("n1")),
        Err(Filtered::Constraint("${attr.unique.hostname} = n2".into()))
    );
    // Same computed class, but its own answer.
    assert_eq!(f.check(&node("n2")), Ok(()));
    let j = job(vec![c("${node.unique.id}", "!=", "n1")]);
    let mut m = Matcher::default();
    let mut f = Feasibility::new(&v, &j, &g, &[], &mut m);
    assert!(f.check(&node("n1")).is_err());
    assert_eq!(f.check(&node("n3")), Ok(()));
}

/// The metric before any check: the job's pool, no datacenter counted.
fn fresh() -> ronin_structs::AllocMetric {
    ronin_structs::AllocMetric {
        node_pool: "default".into(),
        nodes_available: Some(IndexMap::new()),
        ..Default::default()
    }
}

// req: SCH-002 (placement metrics)
#[test]
fn metrics_count_evaluated_filtered_and_reasons() {
    let v = MemView::new("global");
    let j = job(vec![c("${attr.kernel.name}", "=", "linux")]);
    let g = group();
    let proposed = [Proposed {
        node_id: "x",
        task_group: "web",
    }];
    let mut m = Matcher::default();
    let mut f = Feasibility::new(&v, &j, &g, &proposed, &mut m);
    let windows = |id: &str| Node {
        attributes: Some(IndexMap::from([(
            "kernel.name".to_string(),
            "windows".to_string(),
        )])),
        computed_class: "v1:win".into(),
        node_class: "win".into(),
        ..node(id)
    };
    let nodes = [
        node("n1"),
        Node {
            datacenter: "dc2".into(),
            ..node("n2")
        },
        windows("w1"),
        windows("w2"),
        Node {
            node_pool: "prod".into(),
            ..node("p1")
        },
        Node {
            host_volumes: None,
            ..node("h1")
        },
    ];
    let results: Vec<bool> = nodes.iter().map(|n| f.check(n).is_ok()).collect();
    assert_eq!(results, [true, true, false, false, false, false]);
    let m = f.metric();
    // The node outside the job's pool is not a candidate: not counted
    // (recorded: `events.json`, index 3).
    assert_eq!(m.nodes_evaluated, 5);
    assert_eq!(m.nodes_filtered, 3);
    assert_eq!(m.node_pool, "default");
    assert_eq!(m.nodes_in_pool, 5);
    assert_eq!(
        m.nodes_available,
        Some(IndexMap::from([
            ("dc1".to_string(), 4),
            ("dc2".to_string(), 1)
        ]))
    );
    assert_eq!(
        m.class_filtered,
        Some(IndexMap::from([("win".to_string(), 2)]))
    );
    assert_eq!(
        m.constraint_filtered,
        Some(IndexMap::from([(
            "${attr.kernel.name} = linux".to_string(),
            2
        )]))
    );
}

// req: SCH-004 (a node outside the job's datacenters is not a candidate: fixtures/sched/recorded/pools-and-datacenters.json, NodesInPool 1, 1 and 2 in steps dc1, dc-glob and all-dc2, every count 0 in step dc3)
#[test]
fn a_node_outside_the_datacenters_is_not_counted() {
    let v = MemView::new("global");
    let g = group();
    let j = Job {
        datacenters: Some(vec!["dc3".into()]),
        ..job(vec![])
    };
    let mut m = Matcher::default();
    let mut f = Feasibility::new(&v, &j, &g, &[], &mut m);
    assert_eq!(f.check(&node("n1")), Err(Filtered::Datacenter));
    assert_eq!(*f.metric(), fresh());
}

// req: SCH-004 (a missing driver counts as the constraint `missing drivers`: fixtures/sched/recorded/pools-and-datacenters.json, step edge)
#[test]
fn a_missing_driver_is_counted_as_a_constraint() {
    let v = MemView::new("global");
    let (j, g) = (job(vec![]), group());
    let mut m = Matcher::default();
    let mut f = Feasibility::new(&v, &j, &g, &[], &mut m);
    let bare = Node {
        drivers: None,
        ..node("n1")
    };
    assert_eq!(f.check(&bare), Err(Filtered::Driver("docker".into())));
    let m = f.metric();
    assert_eq!(
        m.class_filtered,
        Some(IndexMap::from([("large".to_string(), 1)]))
    );
    assert_eq!(
        m.constraint_filtered,
        Some(IndexMap::from([("missing drivers".to_string(), 1)]))
    );
}

// req: SCH-004 (distinct_hosts counts as a constraint and per class: fixtures/sched/recorded/distinct-hosts.json)
#[test]
fn distinct_hosts_is_counted_as_a_constraint_and_per_class() {
    let v = MemView::new("global");
    let (j, g) = (job(vec![c("", "distinct_hosts", "true")]), group());
    let proposed = [Proposed {
        node_id: "n1",
        task_group: "web",
    }];
    let mut m = Matcher::default();
    let mut f = Feasibility::new(&v, &j, &g, &proposed, &mut m);
    assert_eq!(f.check(&node("n1")), Err(Filtered::DistinctHosts));
    let m = f.metric();
    assert_eq!(
        m.class_filtered,
        Some(IndexMap::from([("large".to_string(), 1)]))
    );
    assert_eq!(
        m.constraint_filtered,
        Some(IndexMap::from([("distinct_hosts".to_string(), 1)]))
    );
}

// req: SCH-002 (node class caching)
#[test]
fn driver_health_is_checked_per_node() {
    let v = MemView::new("global");
    let (j, g) = (job(vec![]), group());
    let mut m = Matcher::default();
    let mut f = Feasibility::new(&v, &j, &g, &[], &mut m);
    assert_eq!(f.check(&node("n1")), Ok(()));
    // Same computed class, but its driver turned unhealthy.
    let sick = Node {
        drivers: Some(IndexMap::from([(
            "docker".to_string(),
            Some(DriverInfo {
                detected: true,
                healthy: false,
                ..Default::default()
            }),
        )])),
        ..node("n2")
    };
    assert_eq!(f.check(&sick), Err(Filtered::Driver("docker".into())));
}

// req: SCH-002 (node class caching)
#[test]
fn the_datacenter_is_part_of_the_class_key() {
    let v = MemView::new("global");
    let j = job(vec![c("${node.datacenter}", "=", "dc1")]);
    let g = group();
    let mut m = Matcher::default();
    let mut f = Feasibility::new(&v, &j, &g, &[], &mut m);
    assert_eq!(f.check(&node("n1")), Ok(()));
    let elsewhere = Node {
        datacenter: "dc2".into(),
        ..node("n2")
    };
    assert_eq!(
        f.check(&elsewhere),
        Err(Filtered::Constraint("${node.datacenter} = dc1".into()))
    );
}

// req: SCH-002 (blocked evaluations: class eligibility)
#[test]
fn class_eligibility_is_true_when_any_node_of_the_class_passes() {
    let v = MemView::new("global");
    let j = job(vec![c("${node.datacenter}", "=", "dc2")]);
    let g = group();
    let mut m = Matcher::default();
    let mut f = Feasibility::new(&v, &j, &g, &[], &mut m);
    assert!(f.class_eligibility().is_empty());
    let a = node("a");
    let mut b = node("b");
    b.datacenter = "dc2".into();
    assert!(f.check(&a).is_err());
    assert_eq!(
        f.class_eligibility(),
        IndexMap::from([("v1:large".into(), false)])
    );
    assert!(f.check(&b).is_ok());
    // The cache hit counts too.
    assert!(f.check(&a).is_err());
    assert_eq!(
        f.class_eligibility(),
        IndexMap::from([("v1:large".into(), true)])
    );
}

// req: SCH-002 (blocked evaluations: class eligibility)
#[test]
fn classes_failing_everywhere_are_ineligible() {
    let v = MemView::new("global");
    let j = job(vec![c("${node.class}", "=", "small")]);
    let g = group();
    let mut m = Matcher::default();
    let mut f = Feasibility::new(&v, &j, &g, &[], &mut m);
    let mut small = node("s");
    small.node_class = "small".into();
    small.computed_class = "v1:small".into();
    // No computed class: nothing to report for it.
    let mut bare = node("x");
    bare.computed_class = String::new();
    // Filtered before the class checks: not reported either.
    let mut down = node("d");
    down.status = "down".into();
    down.computed_class = "v1:down".into();
    for n in [&node("a"), &small, &bare, &down] {
        let _ = f.check(n);
    }
    assert_eq!(
        f.class_eligibility(),
        IndexMap::from([("v1:large".into(), false), ("v1:small".into(), true)])
    );
}

// req: SCH-002 (blocked evaluations: escaped computed class)
#[test]
fn unique_constraints_escape_the_class() {
    use ronin_scheduler::feasible::escapes;
    let g = group();
    assert!(!escapes(&job(vec![]), &g));
    let unique = c("${attr.unique.hostname}", "=", "a");
    assert!(escapes(&job(vec![unique.clone()]), &g));
    let mut g2 = group();
    g2.constraints = Some(vec![c("a", "=", "${node.unique.id}")]);
    assert!(escapes(&job(vec![]), &g2));
    let mut g3 = group();
    g3.tasks.as_mut().unwrap()[0].constraints = Some(vec![unique]);
    assert!(escapes(&job(vec![]), &g3));
}

// req: SCH-002 (a running allocation's node still takes the job, plan Q28)
#[test]
fn admits_ignores_readiness() {
    let v = MemView::new("global");
    let (j, g) = (job(vec![]), group());
    let mut m = Matcher::default();
    let mut f = Feasibility::new(&v, &j, &g, &[], &mut m);
    let ineligible = Node {
        scheduling_eligibility: "ineligible".into(),
        ..node("a")
    };
    let draining = Node {
        drain_strategy: Some(Box::default()),
        ..node("b")
    };
    let initializing = Node {
        status: "initializing".into(),
        ..node("c")
    };
    for n in [&ineligible, &draining, &initializing] {
        assert!(f.admits(n), "{}", n.id);
        assert_eq!(f.check(n), Err(Filtered::NotReady));
    }
}

// req: SCH-002 (a node outside the job's datacenters no longer takes its allocation)
#[test]
fn admits_rejects_a_node_outside_the_datacenters() {
    let v = MemView::new("global");
    let (j, g) = (job(vec![]), group());
    let mut m = Matcher::default();
    let mut f = Feasibility::new(&v, &j, &g, &[], &mut m);
    let eu = Node {
        datacenter: "eu1".into(),
        ..node("n1")
    };
    assert!(!f.admits(&eu));
    assert!(f.admits(&node("n1")));
}

// req: SCH-002 (a running allocation's node still takes the job, plan Q28)
#[test]
fn admits_rejects_a_failed_constraint() {
    let v = MemView::new("global");
    let g = group();
    let j = job(vec![c("${attr.kernel.name}", "=", "windows")]);
    assert!(!Feasibility::new(&v, &j, &g, &[], &mut Matcher::default()).admits(&node("n1")));
    let j = job(vec![c("${attr.unique.hostname}", "=", "n2")]);
    let mut m = Matcher::default();
    let mut f = Feasibility::new(&v, &j, &g, &[], &mut m);
    assert!(!f.admits(&node("n1")));
    assert!(f.admits(&node("n2")));
    let other_pool = Node {
        node_pool: "gpu".into(),
        ..node("n1")
    };
    assert!(
        !Feasibility::new(&v, &job(vec![]), &g, &[], &mut Matcher::default()).admits(&other_pool)
    );
    let no_driver = Node {
        drivers: None,
        ..node("n1")
    };
    let j = job(vec![]);
    let mut m = Matcher::default();
    let mut f = Feasibility::new(&v, &j, &g, &[], &mut m);
    assert!(!f.admits(&no_driver));
    assert_eq!(f.metric(), &fresh());
}

// req: SCH-002 (a running allocation's node still takes the job, plan Q28)
#[test]
fn admits_ignores_distinct_constraints() {
    let v = MemView::new("global");
    let g = group();
    let j = job(vec![c("", "distinct_hosts", "true")]);
    let proposed = [Proposed {
        node_id: "n1",
        task_group: "web",
    }];
    let mut m = Matcher::default();
    let mut f = Feasibility::new(&v, &j, &g, &proposed, &mut m);
    assert!(f.admits(&node("n1")));
    assert_eq!(f.check(&node("n1")), Err(Filtered::DistinctHosts));
}

// req: SCH-002 (placement metrics count only placement checks)
#[test]
fn admits_leaves_the_metric_alone() {
    let v = MemView::new("global");
    let g = group();
    let j = job(vec![c("${attr.kernel.name}", "=", "windows")]);
    let mut m = Matcher::default();
    let mut f = Feasibility::new(&v, &j, &g, &[], &mut m);
    assert!(!f.admits(&node("n1")));
    assert_eq!(f.metric(), &fresh());
}

// req: SCH-002 (driver health is a readiness matter for running allocations)
#[test]
fn admits_needs_a_detected_driver_only() {
    let v = MemView::new("global");
    let (j, g) = (job(vec![]), group());
    let mut m = Matcher::default();
    let mut f = Feasibility::new(&v, &j, &g, &[], &mut m);
    let mut sick = node("n1");
    sick.drivers.as_mut().unwrap()["docker"]
        .as_mut()
        .unwrap()
        .healthy = false;
    assert!(f.admits(&sick));
    assert_eq!(f.check(&sick), Err(Filtered::Driver("docker".into())));
    let mut gone = node("n2");
    gone.drivers.as_mut().unwrap()["docker"]
        .as_mut()
        .unwrap()
        .detected = false;
    assert!(!f.admits(&gone));
}
