//! Rollout pacing for a group: canaries, `max_parallel`, deployments.
//!
//! From the public `update` block docs: at most `max_parallel` allocations
//! are updated destructively at a time; `canary` new allocations are placed
//! first, without stopping old ones, and the rest waits for promotion;
//! `max_parallel = 0` updates everything at once without a deployment; a
//! failed deployment places nothing more.

use ronin_structs::UpdateStrategy;

/// Where a group's rollout stands.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Progress {
    /// Live allocations of older versions that need a destructive update.
    pub old: usize,
    /// New-version allocations of the deployment not yet healthy; they hold
    /// `max_parallel` slots.
    pub in_flight: usize,
    /// Canaries placed in the current deployment.
    pub canaries_placed: usize,
    /// Whether the deployment's canaries are promoted.
    pub promoted: bool,
    /// Whether the current deployment failed.
    pub failed: bool,
    /// Allocations to place for the group's count (not updates), if the group
    /// has none of this version: beside others they need no deployment.
    pub place: usize,
}

/// What the group may do now.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Rollout {
    /// Canaries to place now.
    pub canaries: usize,
    /// Old allocations to replace now.
    pub destructive: usize,
    /// Whether the changes are tracked by a deployment.
    pub needs_deployment: bool,
}

/// The group's next rollout step under `update` (`None`: no update block).
#[must_use]
pub fn plan(update: Option<&UpdateStrategy>, progress: &Progress) -> Rollout {
    let max_parallel = update.map_or(0, |u| usize::try_from(u.max_parallel).unwrap_or(0));
    if max_parallel == 0 {
        return Rollout {
            canaries: 0,
            destructive: progress.old,
            needs_deployment: false,
        };
    }
    if progress.failed {
        return Rollout::default();
    }
    let canary = update.map_or(0, |u| usize::try_from(u.canary).unwrap_or(0));
    let (canaries, destructive) = if progress.old == 0 {
        (0, 0)
    } else if canary > 0 && !progress.promoted {
        (canary.saturating_sub(progress.canaries_placed), 0)
    } else {
        let free = max_parallel.saturating_sub(progress.in_flight);
        (0, progress.old.min(free))
    };
    Rollout {
        canaries,
        destructive,
        needs_deployment: progress.old > 0 || progress.place > 0,
    }
}
