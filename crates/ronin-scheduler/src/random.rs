//! Randomness injected by the caller (SCH-007).
//!
//! The scheduler may not depend on `kiyome-core`, which pulls in tokio
//! (spec 03 §2), so it has its own trait; the server adapts its injected
//! generator to it.

/// A source of random numbers.
pub trait Random {
    /// The next random value.
    fn next_u64(&self) -> u64;
}

/// A uniform value in `0..bound`, or `None` when `bound` is 0 (rejection
/// sampling, no modulo bias).
pub fn below(rng: &dyn Random, bound: u64) -> Option<u64> {
    if bound == 0 {
        return None;
    }
    let zone = u64::MAX - (u64::MAX % bound);
    loop {
        let value = rng.next_u64();
        if value < zone {
            return Some(value % bound);
        }
    }
}

/// Draws one of the items from `at` on, each as likely, and swaps it to `at`;
/// `None` past the end. Drawing at 0, 1, 2 and so on visits the items in a
/// random order, whatever their order was, for the cost of those visited.
pub fn draw<T: Copy>(rng: &dyn Random, items: &mut [T], at: usize) -> Option<T> {
    let rest = items.get_mut(at..)?;
    let bound = u64::try_from(rest.len()).unwrap_or(u64::MAX);
    let i = below(rng, bound).and_then(|i| usize::try_from(i).ok())?;
    rest.swap(0, i);
    rest.first().copied()
}
