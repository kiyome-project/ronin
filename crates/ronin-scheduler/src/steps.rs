//! The work of an evaluation, counted (node registration plan, Q3).
//!
//! A step is work of about 0.1 us in a release build. It is counted, not
//! timed, so that the same input takes the same steps on every server. Steps
//! are charged before the work; once the bound is passed no more of it is
//! done, and the evaluation fails ([`crate::generic::Unsupported`]).
//!
//! The weights, here and where the work is done, are measured: the worst
//! input found for each stays at or under 0.1 us a step, and cheap work may
//! count for more than it takes.

/// Bytes of text that are read, compared or copied in one step.
pub(crate) const TEXT: usize = 64;
/// The steps to look at one allocation.
pub(crate) const ALLOC: usize = 5;

/// The steps taken, and the most that may be.
#[derive(Debug, Clone, Copy)]
pub struct Steps {
    used: u64,
    limit: u64,
}

impl Default for Steps {
    /// No limit.
    fn default() -> Self {
        Self {
            used: 0,
            limit: u64::MAX,
        }
    }
}

impl Steps {
    /// Lets at most `limit` steps be taken, those until now included.
    pub fn limit(&mut self, limit: u64) {
        self.limit = limit;
    }

    /// Counts `steps`; false when the work must not be done any more.
    pub fn charge(&mut self, steps: usize) -> bool {
        self.used = self
            .used
            .saturating_add(u64::try_from(steps).unwrap_or(u64::MAX));
        !self.spent()
    }

    /// Whether more steps were asked for than may be taken.
    #[must_use]
    pub fn spent(&self) -> bool {
        self.used > self.limit
    }

    /// The steps taken.
    #[must_use]
    pub fn used(&self) -> u64 {
        self.used
    }
}
