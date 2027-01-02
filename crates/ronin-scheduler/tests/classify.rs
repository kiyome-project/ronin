//! Sorting a group's allocations into the reconciler's sets (SCH-001).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use ronin_scheduler::classify::{self, Sets};
use ronin_scheduler::testing::MemView;
use ronin_structs::{Allocation, DesiredTransition, DisconnectStrategy, Job, Node, TaskGroup};

fn node(id: &str, status: &str) -> Node {
    Node {
        id: id.into(),
        status: status.into(),
        ..Default::default()
    }
}

fn alloc(id: &str, node: &str, desired: &str, client: &str) -> Allocation {
    Allocation {
        id: id.into(),
        task_group: "g".into(),
        node_id: node.into(),
        desired_status: desired.into(),
        client_status: client.into(),
        ..Default::default()
    }
}

fn group(lost_after: Option<i64>, max_client_disconnect: Option<i64>) -> TaskGroup {
    TaskGroup {
        name: "g".into(),
        disconnect: lost_after.map(|n| {
            Box::new(DisconnectStrategy {
                lost_after: n,
                ..Default::default()
            })
        }),
        max_client_disconnect,
        ..Default::default()
    }
}

fn view() -> MemView {
    MemView::new("global")
        .with_node(node("ready", "ready"))
        .with_node(node("down", "down"))
        .with_node(node("disc", "disconnected"))
        .with_node(node("init", "initializing"))
}

/// The name of the set `id` landed in, checking it landed in exactly one.
fn set_of(sets: &Sets<'_>, id: &str) -> &'static str {
    let all: [(&'static str, &Vec<&Allocation>); 8] = [
        ("untainted", &sets.untainted),
        ("migrate", &sets.migrate),
        ("lost", &sets.lost),
        ("disconnecting", &sets.disconnecting),
        ("reconnecting", &sets.reconnecting),
        ("failed", &sets.failed),
        ("complete", &sets.complete),
        ("ignore", &sets.ignore),
    ];
    let hits: Vec<_> = all
        .iter()
        .filter(|(_, v)| v.iter().any(|a| a.id == id))
        .map(|(n, _)| *n)
        .collect();
    assert_eq!(hits.len(), 1, "{id} in {hits:?}");
    hits[0]
}

/// The allocations of `g`, the group of a service, at time 0.
fn classify<'a>(v: &MemView, g: &TaskGroup, allocs: &[&'a Allocation]) -> Sets<'a> {
    let job = Job {
        r#type: "service".into(),
        task_groups: Some(vec![g.clone()]),
        ..Default::default()
    };
    classify::classify(v, &job, allocs, 0)
}

fn one(a: &Allocation, g: &TaskGroup) -> &'static str {
    let v = view();
    let sets = classify(&v, g, &[a]);
    set_of(&sets, &a.id)
}

const SECOND: i64 = 1_000_000_000;

// req: SCH-001 (reconciler sets follow the documented allocation states)
#[test]
fn classification_follows_the_documented_states() {
    let plain = group(None, None);
    let lost_after = group(Some(60 * SECOND), None);
    let legacy = group(None, Some(60 * SECOND));
    let zero = group(Some(0), None);
    let zero_legacy = group(Some(0), Some(60 * SECOND));
    let legacy_zero = group(None, Some(0));
    let cases: &[(&str, &str, &str, &TaskGroup, &str)] = &[
        // node, desired, client, group, expected
        ("ready", "stop", "running", &plain, "ignore"),
        ("ready", "evict", "running", &plain, "ignore"),
        ("ready", "run", "complete", &plain, "complete"),
        ("ready", "run", "failed", &plain, "failed"),
        ("ready", "run", "running", &plain, "untainted"),
        ("ready", "run", "pending", &plain, "untainted"),
        ("ready", "run", "unknown", &lost_after, "reconnecting"),
        ("ready", "run", "lost", &plain, "lost"),
        ("down", "run", "running", &plain, "lost"),
        ("down", "run", "running", &lost_after, "lost"),
        ("down", "run", "unknown", &lost_after, "lost"),
        ("disc", "run", "running", &lost_after, "disconnecting"),
        ("disc", "run", "pending", &lost_after, "disconnecting"),
        ("disc", "run", "running", &legacy, "lost"),
        ("disc", "run", "unknown", &lost_after, "untainted"),
        ("disc", "run", "running", &plain, "lost"),
        ("disc", "run", "running", &zero, "lost"),
        ("disc", "run", "running", &zero_legacy, "lost"),
        ("disc", "run", "running", &legacy_zero, "lost"),
        ("disc", "run", "failed", &lost_after, "failed"),
        ("disc", "run", "lost", &lost_after, "lost"),
        ("disc", "run", "odd", &lost_after, "untainted"),
        ("init", "run", "running", &plain, "untainted"),
        ("init", "run", "unknown", &lost_after, "reconnecting"),
        // Its job has no `disconnect` any more: its client will say.
        ("init", "run", "unknown", &plain, "reconnecting"),
    ];
    for (n, desired, client, g, want) in cases {
        let a = alloc("a", n, desired, client);
        assert_eq!(
            one(&a, g),
            *want,
            "node {n}, desired {desired}, client {client}"
        );
    }
}

// req: SCH-001 (reschedule and migrate transitions)
#[test]
fn transitions_mark_failed_and_migrating_allocations() {
    let g = group(None, None);
    let mut a = alloc("a", "ready", "run", "running");
    a.desired_transition = DesiredTransition {
        reschedule: Some(true),
        ..Default::default()
    };
    assert_eq!(one(&a, &g), "failed");
    a.desired_transition = DesiredTransition {
        force_reschedule: Some(true),
        ..Default::default()
    };
    assert_eq!(one(&a, &g), "failed");
    a.desired_transition = DesiredTransition {
        migrate: Some(true),
        ..Default::default()
    };
    assert_eq!(one(&a, &g), "migrate");
    a.desired_transition = DesiredTransition {
        migrate: Some(false),
        reschedule: Some(false),
        force_reschedule: Some(false),
        ..Default::default()
    };
    assert_eq!(one(&a, &g), "untainted");
    // A disconnected allocation waiting for its node is not migrated.
    let mut w = alloc("w", "disc", "run", "unknown");
    w.desired_transition.migrate = Some(true);
    assert_eq!(one(&w, &group(Some(60 * SECOND), None)), "untainted");
    // A lost node wins over a migrate mark: the allocation is gone.
    let mut b = alloc("b", "down", "run", "running");
    b.desired_transition.migrate = Some(true);
    assert_eq!(one(&b, &g), "lost");
}

// req: SCH-001 (a replaced failure is not rescheduled again)
#[test]
fn replaced_failures_are_not_failed_again() {
    let g = group(None, None);
    let mut a = alloc("a", "ready", "run", "failed");
    a.next_allocation = "b".into();
    let kind = |next: &Allocation| {
        let cluster = view();
        set_of(&classify(&cluster, &g, &[&a, next]), "a")
    };
    // The next one is wanted, also if it has ended itself.
    assert_eq!(kind(&alloc("b", "ready", "run", "failed")), "ignore");
    // One that was stopped, or is not there any more, replaces nothing.
    assert_eq!(kind(&alloc("b", "ready", "stop", "complete")), "failed");
    assert_eq!(one(&a, &g), "failed");
    // A replaced lost allocation is still lost: it must be stopped.
    let mut l = alloc("l", "ready", "run", "lost");
    l.next_allocation = "m".into();
    assert_eq!(one(&l, &g), "lost");
}

// req: SCH-001 (allocations on garbage-collected nodes are lost)
#[test]
fn allocations_on_missing_nodes_are_lost() {
    let g = group(Some(60 * SECOND), None);
    let a = alloc("a", "gone", "run", "running");
    assert_eq!(one(&a, &g), "lost");
    let b = alloc("b", "gone", "run", "unknown");
    assert_eq!(one(&b, &g), "lost");
}

// req: SCH-001 (every allocation lands in one set, in input order)
#[test]
fn every_allocation_lands_in_one_set_in_order() {
    let grp = group(None, None);
    let cluster = view();
    let a = alloc("a", "ready", "run", "running");
    let b = alloc("b", "down", "run", "running");
    let c = alloc("c", "ready", "run", "running");
    let sets = classify(&cluster, &grp, &[&a, &b, &c]);
    let ids: Vec<_> = sets.untainted.iter().map(|a| a.id.as_str()).collect();
    assert_eq!(ids, ["a", "c"]);
    assert_eq!(sets.lost.len(), 1);
}

// req: SCH-001 (a running allocation whose replacement runs is a reconnect)
#[test]
fn allocations_with_a_running_replacement_are_reconnecting() {
    let g = group(Some(60 * SECOND), None);
    let cluster = view();
    let original = alloc("o", "ready", "run", "running");
    let mut replacement = alloc("r", "ready", "run", "running");
    replacement.previous_allocation = "o".into();
    let sets = classify(&cluster, &g, &[&original, &replacement]);
    assert_eq!(set_of(&sets, "o"), "reconnecting");
    assert_eq!(set_of(&sets, "r"), "untainted");
    // A failed allocation with a running replacement is done with.
    let mut dead = alloc("d", "ready", "run", "failed");
    let mut next = alloc("n", "ready", "run", "running");
    next.previous_allocation = "d".into();
    dead.previous_allocation = "gone".into();
    let sets = classify(&cluster, &g, &[&dead, &next]);
    assert_eq!(set_of(&sets, "d"), "ignore");
}

// req: SCH-001 (replacement chains: a replaced replacement still counts)
#[test]
fn replacement_chains_mark_the_original() {
    let g = group(Some(60 * SECOND), None);
    let cluster = view();
    let original = alloc("o", "ready", "run", "running");
    let mut dead = alloc("d", "ready", "run", "failed");
    dead.previous_allocation = "o".into();
    dead.next_allocation = "r".into();
    let mut r = alloc("r", "ready", "run", "running");
    r.previous_allocation = "d".into();
    let sets = classify(&cluster, &g, &[&original, &dead, &r]);
    assert_eq!(set_of(&sets, "o"), "reconnecting");
}
