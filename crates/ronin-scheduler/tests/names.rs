//! Allocation names and indexes (SCH-001: placement by index).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use ronin_scheduler::names::{Indexes, alloc_index, alloc_name};

// req: SCH-001 (allocation names carry job, group and index)
#[test]
fn names_have_the_job_group_and_index() {
    assert_eq!(alloc_name("web", "frontend", 0), "web.frontend[0]");
    assert_eq!(alloc_name("a.b", "g", 12), "a.b.g[12]");
}

// req: SCH-001 (allocation names carry job, group and index)
#[test]
fn indexes_parse_back_and_garbage_does_not() {
    assert_eq!(alloc_index("web.frontend[0]"), Some(0));
    assert_eq!(alloc_index("a.b.g[12]"), Some(12));
    assert_eq!(alloc_index("web.frontend"), None);
    assert_eq!(alloc_index("web.frontend[x]"), None);
    assert_eq!(alloc_index("web.frontend[1"), None);
    assert_eq!(alloc_index("web.frontend[-1]"), None);
    assert_eq!(alloc_index("web.frontend[]"), None);
    assert_eq!(alloc_index("web.frontend[+1]"), None);
    assert_eq!(alloc_index("[3]"), Some(3));
    assert_eq!(alloc_index(""), None);
}

// req: SCH-001 (new allocations take the lowest free index)
#[test]
fn claim_fills_gaps_lowest_first() {
    let names = ["j.g[0]", "j.g[2]", "j.g[5]", "junk"];
    let mut idx = Indexes::of(names.into_iter());
    assert_eq!(idx.claim(), 1);
    assert_eq!(idx.claim(), 3);
    assert_eq!(idx.claim(), 4);
    assert_eq!(idx.claim(), 6);
    let mut empty = Indexes::of(std::iter::empty());
    assert_eq!(empty.claim(), 0);
    assert_eq!(empty.claim(), 1);
}

// req: SCH-001 (scale-down stops the highest indexes)
#[test]
fn highest_picks_the_top_indexes() {
    let names = ["j.g[0]", "j.g[2]", "j.g[5]", "j.g[1]"];
    let idx = Indexes::of(names.into_iter());
    assert_eq!(idx.highest(2), vec![5, 2]);
    assert_eq!(idx.highest(0), Vec::<usize>::new());
    assert_eq!(idx.highest(9), vec![5, 2, 1, 0]);
}

// req: SCH-001 (request limits plan, Task 2: a job may have 50 000
// allocations, and none of their claims searches from the start)
#[test]
fn many_claims_end_soon() {
    let mut used = Indexes::default();
    let start = std::time::Instant::now();
    for want in 0..50_000 {
        assert_eq!(used.claim(), want);
    }
    assert!(
        start.elapsed() < std::time::Duration::from_secs(1),
        "{:?}",
        start.elapsed()
    );
}
