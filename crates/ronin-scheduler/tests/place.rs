//! Placing the reconciler's allocations one after another (SCH-001,
//! SCH-005: placements in one plan share the cluster).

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
use ronin_scheduler::constraint::Matcher;
use ronin_scheduler::overlay::Overlay;
use ronin_scheduler::place::{Placed, place_all};
use ronin_scheduler::reconcile::Place;
use ronin_scheduler::score::Algorithm;
use ronin_scheduler::select::{Preemption, SchedulerParams};
use ronin_scheduler::testing::{MemView, Seeded};
use ronin_scheduler::view::ClusterView;
use ronin_structs::{
    AllocatedCpuResources, AllocatedResources, AllocatedTaskResources, Allocation, Constraint,
    DriverInfo, EphemeralDisk, Job, Node, NodeCpuResources, NodeDiskResources, NodeMemoryResources,
    NodeResources, Resources, Task, TaskGroup,
};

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

fn group(name: &str, count: i64, cpu: i64) -> TaskGroup {
    TaskGroup {
        name: name.into(),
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

fn job(groups: Vec<TaskGroup>) -> Job {
    Job {
        id: "web".into(),
        namespace: "default".into(),
        r#type: "service".into(),
        datacenters: Some(vec!["dc1".into()]),
        task_groups: Some(groups),
        ..Default::default()
    }
}

fn place(group: &str, index: usize) -> Place {
    Place {
        group: group.into(),
        name: format!("web.{group}[{index}]"),
        index,
        canary: false,
        previous: None,
        reschedule: false,
        node: None,
    }
}

fn replacing(group: &str, previous: &str, reschedule: bool) -> Place {
    Place {
        previous: Some(previous.into()),
        reschedule,
        ..place(group, 0)
    }
}

/// An allocation of `job_id` holding `cpu` MHz on `node`.
fn alloc(id: &str, job_id: &str, node: &str, cpu: i64, client: &str) -> Allocation {
    Allocation {
        id: id.into(),
        name: format!("{job_id}.g[0]"),
        node_id: node.into(),
        namespace: "default".into(),
        job_id: job_id.into(),
        task_group: "g".into(),
        desired_status: "run".into(),
        client_status: client.into(),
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

fn params() -> SchedulerParams {
    SchedulerParams {
        algorithm: Algorithm::Binpack,
        oversubscription: false,
        node_limit: 100,
        preemption: Preemption::default(),
        max_steps: u64::MAX,
    }
}

fn two_nodes() -> MemView {
    MemView::new("global")
        .with_node(node("n1"))
        .with_node(node("n2"))
}

fn run(view: &Overlay<'_, MemView>, j: &Job, places: &[Place], seed: u64) -> Placed {
    place_all(
        &mut view.clone(),
        j,
        places,
        &|_| false,
        &|_| false,
        &params(),
        &Seeded::new(seed),
        &mut Matcher::default(),
    )
}

fn nodes(p: &Placed) -> Vec<&str> {
    p.allocs
        .iter()
        .map(|a| a.placement.node_id.as_str())
        .collect()
}

// req: SCH-005 (placements in one plan take capacity from later ones)
#[test]
fn placements_take_capacity_from_later_ones() {
    let v = two_nodes();
    let o = Overlay::new(&v);
    let j = job(vec![group("g", 3, 600)]);
    let p = run(&o, &j, &[place("g", 0), place("g", 1), place("g", 2)], 1);
    let mut placed = nodes(&p);
    placed.sort_unstable();
    assert_eq!(placed, ["n1", "n2"]);
    assert_eq!(p.allocs[0].place.index, 0);
    assert_eq!(p.allocs[1].place.index, 1);
    assert_eq!(p.queued, IndexMap::from([("g".to_string(), 1)]));
    let failed = &p.failed["g"];
    assert_eq!(failed.coalesced_failures, 0);
    assert_eq!(failed.nodes_exhausted, 2);
    // Each placement keeps its own metric.
    assert_eq!(p.allocs[0].metric.nodes_exhausted, 0);
    assert_eq!(p.allocs[1].metric.nodes_exhausted, 1);
    // The allocation time needs a clock (plan Q24).
    assert_eq!(failed.allocation_time, 0);
}

// req: SCH-001 (failed placements coalesce per group, plan Q20 and Q22)
#[test]
fn failures_coalesce_per_group() {
    let v = two_nodes();
    let o = Overlay::new(&v);
    let j = job(vec![group("g", 4, 5000), group("h", 1, 100)]);
    let places: Vec<Place> = (0..4)
        .map(|i| place("g", i))
        .chain([place("h", 0)])
        .collect();
    let p = run(&o, &j, &places, 1);
    assert_eq!(p.failed.len(), 1);
    assert_eq!(p.failed["g"].coalesced_failures, 3);
    assert_eq!(p.failed["g"].nodes_exhausted, 2);
    assert_eq!(
        p.queued,
        IndexMap::from([("g".to_string(), 4), ("h".to_string(), 0)])
    );
    assert_eq!(nodes(&p).len(), 1);
    // A group the job lacks is queued, not placed.
    let p = run(&o, &j, &[place("x", 0)], 1);
    assert!(p.allocs.is_empty());
    assert_eq!(p.queued["x"], 1);
    assert_eq!(p.queued["g"], 0);
}

// req: SCH-002 (distinct_hosts counts placements in the plan)
#[test]
fn distinct_hosts_sees_planned_placements() {
    let v = two_nodes();
    let o = Overlay::new(&v);
    let mut g = group("g", 3, 100);
    g.constraints = Some(vec![Constraint {
        operand: "distinct_hosts".into(),
        ..Default::default()
    }]);
    let j = job(vec![g]);
    let p = run(&o, &j, &[place("g", 0), place("g", 1), place("g", 2)], 3);
    let mut placed = nodes(&p);
    placed.sort_unstable();
    assert_eq!(placed, ["n1", "n2"]);
    assert_eq!(p.queued["g"], 1);
    assert_eq!(p.failed["g"].nodes_filtered, 2);
}

fn sticky(j: &mut Job) {
    j.task_groups.as_mut().unwrap()[0].ephemeral_disk = Some(Box::new(EphemeralDisk {
        sticky: true,
        size_mb: 100,
        ..Default::default()
    }));
}

// req: SCH-001 (ephemeral_disk.sticky: best effort on the same node)
#[test]
fn sticky_disks_prefer_the_previous_node() {
    let v = two_nodes().with_alloc(alloc("old", "web", "n2", 100, "running"));
    let mut o = Overlay::new(&v);
    o.stop("old");
    let mut j = job(vec![group("g", 1, 100)]);
    sticky(&mut j);
    for seed in 0..8 {
        let p = run(&o, &j, &[replacing("g", "old", false)], seed);
        assert_eq!(nodes(&p), ["n2"], "seed {seed}");
        // The metric is the sticky attempt's.
        assert_eq!(p.allocs[0].metric.nodes_evaluated, 1);
    }
    // Without sticky disks the shuffle decides.
    let j = job(vec![group("g", 1, 100)]);
    let picked: Vec<String> = (0..8)
        .map(|s| nodes(&run(&o, &j, &[replacing("g", "old", false)], s))[0].to_owned())
        .collect();
    assert!(picked.iter().any(|n| n == "n1"));
}

// req: SCH-001 (ephemeral_disk.sticky falls back to every node)
#[test]
fn sticky_falls_back_when_the_previous_node_is_full() {
    let v = two_nodes()
        .with_alloc(alloc("old", "web", "n2", 100, "running"))
        .with_alloc(alloc("hog", "other", "n2", 1000, "running"));
    let mut o = Overlay::new(&v);
    o.stop("old");
    let mut j = job(vec![group("g", 1, 100)]);
    sticky(&mut j);
    let p = run(&o, &j, &[replacing("g", "old", false)], 1);
    assert_eq!(nodes(&p), ["n1"]);
    // The fallback's metric is kept.
    assert_eq!(p.allocs[0].metric.nodes_evaluated, 2);
    assert_eq!(p.allocs[0].metric.nodes_exhausted, 1);
    // A previous allocation that is gone: just every node.
    let p = run(&o, &j, &[replacing("g", "gone", false)], 1);
    assert_eq!(p.allocs[0].metric.nodes_evaluated, 2);
}

// req: SCH-003 (reschedule penalty on the previous node)
#[test]
fn rescheduled_allocations_avoid_their_previous_node() {
    let v = two_nodes().with_alloc(alloc("old", "web", "n1", 0, "failed"));
    let o = Overlay::new(&v);
    let j = job(vec![group("g", 1, 100)]);
    for seed in 0..8 {
        let p = run(&o, &j, &[replacing("g", "old", true)], seed);
        assert_eq!(nodes(&p), ["n2"], "seed {seed}");
    }
    // A replacement that is not a reschedule gets no penalty.
    let picked: Vec<String> = (0..8)
        .map(|s| nodes(&run(&o, &j, &[replacing("g", "old", false)], s))[0].to_owned())
        .collect();
    assert!(picked.iter().any(|n| n == "n1"));
}

// req: SCH-002 (blocked evaluations: only failed groups count, plan Q23)
#[test]
fn eligibility_comes_only_from_failed_groups() {
    let mut other = node("n3");
    other.node_class = "big".into();
    other.computed_class = "v1:big".into();
    let v = two_nodes().with_node(other);
    let o = Overlay::new(&v);
    let mut b = group("b", 1, 100);
    b.constraints = Some(vec![Constraint {
        l_target: "${node.class}".into(),
        operand: "=".into(),
        r_target: "big".into(),
    }]);
    b.tasks.as_mut().unwrap()[0].resources.as_mut().unwrap().cpu = 5000;
    let mut a = group("a", 1, 100);
    a.constraints = Some(vec![Constraint {
        l_target: "${node.class}".into(),
        operand: "=".into(),
        r_target: "std".into(),
    }]);
    let j = job(vec![a, b.clone()]);
    let p = run(&o, &j, &[place("a", 0), place("b", 0)], 1);
    assert_eq!(nodes(&p).len(), 1);
    assert_eq!(p.failed.keys().collect::<Vec<_>>(), ["b"]);
    let mut seen: Vec<(&str, bool)> = p
        .eligibility
        .iter()
        .map(|(k, v)| (k.as_str(), *v))
        .collect();
    seen.sort_unstable();
    // `a` saw `v1:big` fail and placed anyway: not reported.
    assert_eq!(seen, [("v1:big", true), ("v1:std", false)]);
    assert!(!p.escaped);
    // A failed group with a unique constraint escapes.
    b.constraints.as_mut().unwrap().push(Constraint {
        l_target: "${attr.unique.hostname}".into(),
        operand: "!=".into(),
        r_target: "x".into(),
    });
    let j = job(vec![b]);
    let p = run(&o, &j, &[place("b", 0)], 1);
    assert!(p.escaped);
    // Nothing failed: nothing to report.
    let j = job(vec![group("a", 1, 100)]);
    let p = run(&o, &j, &[place("a", 0)], 1);
    assert!(p.eligibility.is_empty());
    assert!(p.failed.is_empty());
}

// req: SCH-001 (deployments track their groups' placements)
#[test]
fn canaries_are_tracked_by_the_deployment() {
    let v = two_nodes();
    let o = Overlay::new(&v);
    let j = job(vec![group("a", 1, 100), group("b", 1, 100)]);
    let canary = Place {
        canary: true,
        ..place("a", 0)
    };
    let p = place_all(
        &mut o.clone(),
        &j,
        &[canary, place("b", 0)],
        &|_| false,
        &|g| g == "a",
        &params(),
        &Seeded::new(1),
        &mut Matcher::default(),
    );
    let tracked: Vec<(bool, bool)> = p
        .allocs
        .iter()
        .map(|a| (a.place.canary, a.in_deployment))
        .collect();
    assert_eq!(tracked, [(true, true), (false, false)]);
}

// req: SCH-001 (a deferred stop frees capacity only for its own replacement)
#[test]
fn deferred_stops_hold_until_their_replacement_is_placed() {
    let v = MemView::new("global")
        .with_node(node("n1"))
        .with_alloc(alloc("old", "web", "n1", 800, "running"));
    let j = job(vec![group("g", 2, 800)]);
    // The fresh placement is listed first; the replacement still goes first
    // and gets the capacity its old allocation frees.
    let places = [place("g", 1), replacing("g", "old", false)];
    let mut o = Overlay::new(&v);
    let p = place_all(
        &mut o,
        &j,
        &places,
        &|id| id == "old",
        &|_| false,
        &params(),
        &Seeded::new(1),
        &mut Matcher::default(),
    );
    assert_eq!(nodes(&p), ["n1"]);
    assert_eq!(p.allocs[0].place.previous.as_deref(), Some("old"));
    assert_eq!(p.queued["g"], 1);
    assert_eq!(o.allocs_by_node("n1").count(), 0);
    // A replacement that does not fit shows its old allocation again.
    let big = job(vec![group("g", 1, 2000)]);
    let mut o = Overlay::new(&v);
    let p = place_all(
        &mut o,
        &big,
        &[replacing("g", "old", false)],
        &|id| id == "old",
        &|_| false,
        &params(),
        &Seeded::new(1),
        &mut Matcher::default(),
    );
    assert!(p.allocs.is_empty());
    assert_eq!(o.allocs_by_node("n1").count(), 1);
}

fn pinned(group: &str, node: &str) -> Place {
    Place {
        node: Some(node.into()),
        ..place(group, 0)
    }
}

// req: SCH-001 (system placements go to their node, plan Task 27)
#[test]
fn pinned_places_go_to_their_node_only() {
    // Bin-packing prefers the loaded n1; the pin wins.
    let v = two_nodes().with_alloc(alloc("x", "other", "n1", 300, "running"));
    let o = Overlay::new(&v);
    let j = job(vec![group("g", 1, 100)]);
    for seed in 0..8 {
        assert_eq!(nodes(&run(&o, &j, &[place("g", 0)], seed)), ["n1"]);
        assert_eq!(nodes(&run(&o, &j, &[pinned("g", "n2")], seed)), ["n2"]);
    }
    // A full pinned node fails; no other node is tried.
    let v = two_nodes().with_alloc(alloc("x", "other", "n2", 1000, "running"));
    let o = Overlay::new(&v);
    let p = run(&o, &j, &[pinned("g", "n2")], 1);
    assert!(p.allocs.is_empty());
    assert_eq!(p.failed["g"].nodes_evaluated, 1);
}

// req: SCH-001 (one full node does not stop a system job's other nodes)
#[test]
fn a_full_node_does_not_stop_the_groups_other_nodes() {
    let v = MemView::new("global")
        .with_node(node("n1"))
        .with_node(node("n2"))
        .with_node(node("n3"))
        .with_node(node("n4"))
        .with_alloc(alloc("x", "other", "n2", 1000, "running"))
        .with_alloc(alloc("y", "other", "n4", 1000, "running"));
    let o = Overlay::new(&v);
    let j = job(vec![group("g", 1, 100)]);
    let three = [pinned("g", "n1"), pinned("g", "n2"), pinned("g", "n3")];
    let p = run(&o, &j, &three, 1);
    assert_eq!(nodes(&p), ["n1", "n3"]);
    assert_eq!(p.failed["g"].coalesced_failures, 0);
    assert_eq!(p.queued["g"], 1);
    let mut four = three.to_vec();
    four.push(pinned("g", "n4"));
    let p = run(&o, &j, &four, 1);
    assert_eq!(nodes(&p), ["n1", "n3"]);
    assert_eq!(p.failed["g"].coalesced_failures, 1);
    assert_eq!(p.queued["g"], 2);
}

/// A running allocation of job `job_id` at `priority` holding `cpu` MHz.
fn low(id: &str, job_id: &str, cpu: i64, priority: i64) -> Allocation {
    Allocation {
        job: Some(Arc::new(Job {
            id: job_id.into(),
            namespace: "default".into(),
            priority,
            ..Default::default()
        })),
        ..alloc(id, job_id, "n1", cpu, "running")
    }
}

// req: SCH-003 (preemption: each victim once per plan, plan Q54)
#[test]
fn victims_are_not_evicted_twice() {
    let v = MemView::new("global")
        .with_node(node("n1"))
        .with_alloc(low("v1", "low1", 500, 10))
        .with_alloc(low("v2", "low2", 500, 10));
    let j = Job {
        priority: 50,
        ..job(vec![group("g", 2, 500)])
    };
    let mut view = Overlay::new(&v);
    let p = place_all(
        &mut view,
        &j,
        &[place("g", 0), place("g", 1)],
        &|_| false,
        &|_| false,
        &SchedulerParams {
            preemption: Preemption {
                service: true,
                ..Preemption::default()
            },
            ..params()
        },
        &Seeded::new(1),
        &mut Matcher::default(),
    );
    assert_eq!(nodes(&p), ["n1", "n1"]);
    let mut victims: Vec<&str> = p
        .allocs
        .iter()
        .flat_map(|a| a.placement.preempted.iter().map(String::as_str))
        .collect();
    assert_eq!(p.allocs[0].placement.preempted.len(), 1);
    assert_eq!(p.allocs[1].placement.preempted.len(), 1);
    victims.sort_unstable();
    assert_eq!(victims, ["v1", "v2"]);
    // The victims are gone from the plan's view of the cluster.
    assert_eq!(view.allocs_by_node("n1").count(), 0);
    // A third placement finds nothing left to evict: the plan's own
    // placements are never victims.
    let mut view = Overlay::new(&v);
    let p = place_all(
        &mut view,
        &Job {
            task_groups: Some(vec![group("g", 3, 500)]),
            ..j.clone()
        },
        &[place("g", 0), place("g", 1), place("g", 2)],
        &|_| false,
        &|_| false,
        &SchedulerParams {
            preemption: Preemption {
                service: true,
                ..Preemption::default()
            },
            ..params()
        },
        &Seeded::new(1),
        &mut Matcher::default(),
    );
    assert_eq!(p.allocs.len(), 2);
    assert_eq!(p.queued["g"], 1);
}

// req: SCH-003 (preemption only after every node failed, plan Q51)
#[test]
fn a_sticky_replacement_does_not_preempt_while_another_node_has_room() {
    let mut g = group("g", 1, 1000);
    g.ephemeral_disk = Some(Box::new(EphemeralDisk {
        sticky: true,
        ..Default::default()
    }));
    let j = Job {
        priority: 50,
        ..job(vec![g])
    };
    let failed = alloc("old", "web", "n1", 1000, "failed");
    let v = two_nodes().with_alloc(failed).with_alloc(Allocation {
        node_id: "n1".into(),
        ..low("v1", "low1", 1000, 10)
    });
    for seed in 0..8 {
        let mut view = Overlay::new(&v);
        let p = place_all(
            &mut view,
            &j,
            &[replacing("g", "old", true)],
            &|_| false,
            &|_| false,
            &SchedulerParams {
                preemption: Preemption {
                    service: true,
                    ..Preemption::default()
                },
                ..params()
            },
            &Seeded::new(seed),
            &mut Matcher::default(),
        );
        assert_eq!(nodes(&p), ["n2"], "seed {seed}");
        assert!(p.allocs[0].placement.preempted.is_empty(), "seed {seed}");
    }
}

/// Counts the allocations that are read by their job, and the nodes that are
/// listed.
struct Counting(MemView, std::cell::Cell<usize>, std::cell::Cell<usize>);

impl ClusterView for Counting {
    fn nodes(&self) -> impl Iterator<Item = &Arc<Node>> {
        self.0.nodes().inspect(|_| self.2.set(self.2.get() + 1))
    }

    fn node(&self, id: &str) -> Option<&Arc<Node>> {
        self.0.node(id)
    }

    fn allocs_by_node(&self, node_id: &str) -> impl Iterator<Item = &Arc<Allocation>> {
        self.0.allocs_by_node(node_id)
    }

    fn allocs_by_job(
        &self,
        namespace: &str,
        job_id: &str,
    ) -> impl Iterator<Item = &Arc<Allocation>> {
        self.0
            .allocs_by_job(namespace, job_id)
            .inspect(|_| self.1.set(self.1.get() + 1))
    }

    fn job(&self, namespace: &str, id: &str) -> Option<&Arc<Job>> {
        self.0.job(namespace, id)
    }

    fn eval(&self, id: &str) -> Option<&Arc<ronin_structs::Evaluation>> {
        self.0.eval(id)
    }

    fn region(&self) -> &str {
        self.0.region()
    }
}

// req: SCH-005, ARC-6 (node registration plan, Task 4: a placement does not
// read the job's other allocations or list the nodes again)
#[test]
fn allocations_and_nodes_are_listed_once() {
    let mut v = two_nodes();
    for i in 0..10 {
        v = v.with_alloc(alloc(&format!("a{i}"), "web", "n1", 1, "running"));
    }
    let v = Counting(v, 0.into(), 0.into());
    let j = job(vec![group("g", 30, 1)]);
    let places: Vec<Place> = (0..10)
        .map(|i| place("g", i))
        .chain((0..10).map(|i| replacing("g", &format!("a{i}"), true)))
        .collect();
    let p = place_all(
        &mut Overlay::new(&v),
        &j,
        &places,
        &|_| false,
        &|_| false,
        &params(),
        &Seeded::new(1),
        &mut Matcher::default(),
    );
    assert_eq!(p.allocs.len(), 20);
    assert_eq!(v.1.get(), 10);
    assert_eq!(v.2.get(), 2);
}

// req: SCH-001 (an evaluation without placements counts no work for them)
#[test]
fn nothing_to_place_takes_no_steps() {
    let v = two_nodes();
    let j = job(vec![group("a", 2, 100)]);
    let mut matcher = Matcher::default();
    let p = place_all(
        &mut Overlay::new(&v),
        &j,
        &[],
        &|_| false,
        &|_| false,
        &params(),
        &Seeded::new(1),
        &mut matcher,
    );
    assert!(p.allocs.is_empty() && p.failed.is_empty());
    assert_eq!(p.queued, IndexMap::from([("a".to_string(), 0)]));
    assert_eq!(matcher.steps.used(), 0);
}

// req: SCH-001 (nothing is placed any more once the steps are spent)
#[test]
fn a_spent_matcher_places_nothing() {
    let v = two_nodes();
    let j = job(vec![group("a", 2, 100)]);
    let mut matcher = Matcher::default();
    matcher.steps.limit(0);
    let p = place_all(
        &mut Overlay::new(&v),
        &j,
        &[place("a", 0), place("a", 1)],
        &|_| false,
        &|_| false,
        &params(),
        &Seeded::new(1),
        &mut matcher,
    );
    assert!(p.allocs.is_empty() && p.failed.is_empty());
}
