//! Allocation helpers shared by the scheduler.

use ronin_structs::Allocation;

/// Client statuses of an allocation that has ended: it runs no more, holds no
/// room, and no plan writes another one over them. `complete` and `failed` are
/// what its client said, and stay. `lost` is what a server said of a node that is
/// away: the client may be back and say otherwise. `unknown` is no end: the
/// allocation may still run.
pub const CLIENT_TERMINAL: [&str; 3] = ["complete", "failed", "lost"];

/// Desired to run and not stopped on its client: it holds resources.
#[must_use]
pub fn is_live(alloc: &Allocation) -> bool {
    alloc.desired_status == "run" && !CLIENT_TERMINAL.contains(&alloc.client_status.as_str())
}
