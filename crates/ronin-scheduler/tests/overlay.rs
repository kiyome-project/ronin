//! The plan overlay: the cluster as the plan leaves it (SCH-001).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::sync::Arc;

use ronin_scheduler::overlay::Overlay;
use ronin_scheduler::testing::MemView;
use ronin_scheduler::view::ClusterView;
use ronin_structs::{Allocation, Evaluation, Job, Node};

fn node(id: &str) -> Node {
    Node {
        id: id.into(),
        ..Default::default()
    }
}

fn alloc(id: &str, node: &str) -> Allocation {
    Allocation {
        id: id.into(),
        node_id: node.into(),
        namespace: "default".into(),
        job_id: "web".into(),
        ..Default::default()
    }
}

fn view() -> MemView {
    MemView::new("global")
        .with_node(node("n1"))
        .with_node(node("n2"))
        .with_alloc(alloc("a1", "n1"))
        .with_alloc(alloc("a2", "n1"))
        .with_alloc(alloc("a3", "n2"))
        .with_job(Job {
            id: "web".into(),
            namespace: "default".into(),
            ..Default::default()
        })
}

fn ids<'a>(it: impl Iterator<Item = &'a Arc<Allocation>>) -> Vec<&'a str> {
    it.map(|a| a.id.as_str()).collect()
}

// req: SCH-001 (stopped allocations free their node within the plan)
#[test]
fn stopped_allocations_vanish_from_both_indexes() {
    let base = view();
    let mut o = Overlay::new(&base);
    assert_eq!(ids(o.allocs_by_node("n1")), ["a1", "a2"]);
    o.stop("a1");
    o.stop("unknown");
    assert_eq!(ids(o.allocs_by_node("n1")), ["a2"]);
    assert_eq!(ids(o.allocs_by_node("n2")), ["a3"]);
    assert_eq!(ids(o.allocs_by_job("default", "web")), ["a2", "a3"]);
    assert_eq!((o.hidden_by_node("n1"), o.hidden_by_node("n2")), (1, 0));
    assert_eq!(base.hidden_by_node("n1"), 0);
}

// req: SCH-001 (the overlay changes nothing else)
#[test]
fn everything_else_delegates() {
    let mut base = view();
    base.evals.push(Arc::new(Evaluation {
        id: "e1".into(),
        status: "pending".into(),
        ..Default::default()
    }));
    let o = Overlay::new(&base);
    let all: Vec<&str> = o.nodes().map(|n| n.id.as_str()).collect();
    assert_eq!(all, ["n1", "n2"]);
    assert_eq!(o.node("n2").unwrap().id, "n2");
    assert!(o.node("n3").is_none());
    assert_eq!(o.job("default", "web").unwrap().id, "web");
    assert!(o.job("other", "web").is_none());
    assert_eq!(o.region(), "global");
    assert_eq!(o.eval("e1").unwrap().status, "pending");
    assert!(o.eval("e2").is_none());
    assert_eq!(ids(o.allocs_by_job("default", "web")), ["a1", "a2", "a3"]);
}
