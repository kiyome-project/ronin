//! Whether a node still takes a plan's new allocations (STS-4: the plan
//! applier re-checks a plan against the latest state before committing).
//!
//! The new allocations must fit next to the node's live allocations: no
//! core, port or device instance taken twice (by a live allocation or by
//! another new one), no core the node cannot reserve, and CPU, memory and
//! disk within the node's capacity. The public docs give one rejection
//! reason, "reserved port collision"; the others are ronin's (plan Q37).

use std::iter;

use ronin_structs::{Allocation, Node};

use crate::capacity::{Capacity, Usage};
use crate::fit::{DIM_CORES, DIM_CPU, DIM_DISK, DIM_MEMORY};

/// A port of a new allocation is already taken.
pub const PORT_COLLISION: &str = "reserved port collision";
/// A device instance of a new allocation is already taken.
pub const DEVICE_COLLISION: &str = "device collision";

/// Whether `node`, running `live`, also takes `adding`.
///
/// # Errors
/// The first problem found: a collision, then an exhausted dimension.
///
/// The apply of log entries uses this: another answer needs a new field of the entry.
pub fn node_takes(node: &Node, live: &[&Allocation], adding: &[&Allocation]) -> Result<(), String> {
    let cap = Capacity::of(node);
    let mut used = Usage::of(live.iter().copied());
    for a in adding {
        let more = Usage::of(iter::once(*a));
        let cores_ok = more
            .cores
            .iter()
            .all(|c| cap.cores.contains(c) && !used.cores.contains(c));
        if !cores_ok {
            return Err(DIM_CORES.to_owned());
        }
        if !more.ports.is_disjoint(&used.ports) {
            return Err(PORT_COLLISION.to_owned());
        }
        if !more.device_ids.is_disjoint(&used.device_ids) {
            return Err(DEVICE_COLLISION.to_owned());
        }
        used.add(&more);
    }
    if used.cpu_mhz > cap.cpu_mhz {
        return Err(DIM_CPU.to_owned());
    }
    if used.memory_mb > cap.memory_mb {
        return Err(DIM_MEMORY.to_owned());
    }
    if used.disk_mb > cap.disk_mb {
        return Err(DIM_DISK.to_owned());
    }
    Ok(())
}
