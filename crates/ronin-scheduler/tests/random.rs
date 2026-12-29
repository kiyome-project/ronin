//! Injected randomness (SCH-007).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use ronin_scheduler::random::{Random, below, draw};
use ronin_scheduler::testing::Seeded;

/// Always the same value.
struct Fixed(u64);

impl Random for Fixed {
    fn next_u64(&self) -> u64 {
        self.0
    }
}

// req: SCH-007 (seeded randomness)
#[test]
fn below_stays_in_range_and_refuses_zero() {
    let rng = Seeded::new(7);
    assert_eq!(below(&rng, 0), None);
    for bound in [1, 2, 3, 10, 1000] {
        for _ in 0..100 {
            assert!(below(&rng, bound).unwrap() < bound);
        }
    }
    assert_eq!(below(&Fixed(17), 5), Some(2));
}

/// Draws every item.
fn draw_all(rng: &dyn Random, items: &mut [u32]) -> Vec<u32> {
    (0..=items.len())
        .map_while(|at| draw(rng, items, at))
        .collect()
}

// req: SCH-007 (seeded randomness)
#[test]
fn drawing_permutes_and_repeats_with_the_seed() {
    let all = |seed| draw_all(&Seeded::new(seed), &mut (0..50).collect::<Vec<_>>());
    let a = all(1);
    assert_eq!(a, all(1));
    assert_ne!(a, all(2));
    assert_ne!(a, (0..50).collect::<Vec<_>>());
    let mut sorted = a;
    sorted.sort_unstable();
    assert_eq!(sorted, (0..50).collect::<Vec<_>>());
    assert_eq!(draw::<u32>(&Seeded::new(1), &mut [], 0), None);
}

// req: SCH-007, SCH-004 (node registration plan, Task 4: each item is as
// likely at each place, also when the items stay as the last draws left them,
// which may have stopped early)
#[test]
fn each_item_is_as_likely_at_each_place() {
    const ROUNDS: u32 = 20_000;
    let rng = Seeded::new(5);
    let mut items = [0_u32, 1, 2, 3, 4];
    let mut seen = [[0_u32; 5]; 5];
    for _ in 0..ROUNDS {
        for (at, item) in draw_all(&rng, &mut items).into_iter().enumerate() {
            seen[at][item as usize] += 1;
        }
        // One that stops early.
        draw(&rng, &mut items, 0);
    }
    // 4000 of each, with a standard deviation of 57.
    for (at, items) in seen.iter().enumerate() {
        for (item, n) in items.iter().enumerate() {
            assert!((3700..4300).contains(n), "{item} at {at}: {n} times");
        }
    }
}

/// Yields the given values in turn.
struct Sequence(std::cell::Cell<usize>, Vec<u64>);

impl Random for Sequence {
    fn next_u64(&self) -> u64 {
        let i = self.0.get();
        self.0.set(i + 1);
        self.1[i]
    }
}

// req: SCH-007 (seeded randomness)
#[test]
fn values_in_the_biased_tail_are_drawn_again() {
    // u64::MAX % 10 = 5: values from u64::MAX - 5 on are rejected.
    let rng = Sequence(std::cell::Cell::new(0), vec![u64::MAX, u64::MAX - 1, 13]);
    assert_eq!(below(&rng, 10), Some(3));
}
