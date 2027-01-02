//! What a node offers and what its allocations already use (public
//! `resources` and client `reserved` docs).
//!
//! A node's capacity is its fingerprinted `NodeResources` minus the
//! client's `reserved` block. A node without `NodeResources` offers
//! nothing. Usage counts the `AllocatedResources` of live allocations
//! (desired to run, not stopped on the client).

use std::collections::BTreeSet;

use ronin_structs::{AllocatedResources, Allocation, NetworkResource, Node};

use crate::alloc::is_live;
use crate::steps::{ALLOC, TEXT};
use crate::view::ClusterView;

/// What a node can give to allocations.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Capacity {
    /// CPU in MHz.
    pub cpu_mhz: i64,
    /// Memory in MB.
    pub memory_mb: i64,
    /// Disk in MB.
    pub disk_mb: i64,
    /// Cores that can be reserved by a task, by ID.
    pub cores: Vec<u16>,
    /// The MHz one core stands for (`cpu_shares` over the node's cores; 0
    /// when the core count is unknown).
    pub mhz_per_core: i64,
}

impl Capacity {
    /// The node's resources minus its reservations, never below zero.
    ///
    /// The apply of log entries uses this: another answer needs a new field of the entry.
    #[must_use]
    pub fn of(node: &Node) -> Self {
        let Some(res) = node.node_resources.as_deref() else {
            return Self::default();
        };
        let reserved = node.reserved_resources.as_deref();
        let held = |f: fn(&ronin_structs::NodeReservedResources) -> i64| reserved.map_or(0, f);
        let reserved_cores: BTreeSet<u16> = reserved
            .and_then(|r| r.cpu.reserved_cpu_cores.as_ref())
            .into_iter()
            .flatten()
            .copied()
            .collect();
        Self {
            cpu_mhz: (res.cpu.cpu_shares - held(|r| r.cpu.cpu_shares)).max(0),
            memory_mb: (res.memory.memory_mb - held(|r| r.memory.memory_mb)).max(0),
            disk_mb: (res.disk.disk_mb - held(|r| r.disk.disk_mb)).max(0),
            cores: {
                let mut cores: Vec<u16> = res
                    .cpu
                    .reservable_cpu_cores
                    .iter()
                    .flatten()
                    .copied()
                    .filter(|c| !reserved_cores.contains(c))
                    .collect();
                cores.sort_unstable();
                cores
            },
            mhz_per_core: if res.cpu.total_cpu_cores == 0 {
                0
            } else {
                res.cpu.cpu_shares / i64::from(res.cpu.total_cpu_cores)
            },
        }
    }
}

/// The steps to add up what `allocs` hold.
pub(crate) fn alloc_steps<'a>(allocs: impl Iterator<Item = &'a Allocation>) -> usize {
    allocs
        .map(|a| ALLOC + a.allocated_resources.as_deref().map_or(0, held_steps))
        .sum()
}

/// The steps to add up `held`: 2 for each task, port and device, with its ID, 1
/// for a core.
fn held_steps(held: &AllocatedResources) -> usize {
    let ports = |networks: &Option<Vec<NetworkResource>>| {
        let networks = networks.iter().flatten();
        let ports = networks.flat_map(|n| n.reserved_ports.iter().chain(&n.dynamic_ports));
        ports.map(Vec::len).sum::<usize>()
    };
    let tasks = held.tasks.iter().flatten().map(|(_, task)| {
        2 + task.as_ref().map_or(0, |t| {
            let devices = t.devices.iter().flatten();
            let devices = devices.flat_map(|d| d.device_i_ds.iter().flatten());
            t.cpu.reserved_cores.as_ref().map_or(0, Vec::len)
                + 2 * ports(&t.networks)
                + devices.map(|id| 2 + id.len() / TEXT).sum::<usize>()
        })
    });
    let shared = held.shared.ports.as_ref().map_or(0, Vec::len) + ports(&held.shared.networks);
    2 * shared + tasks.sum::<usize>()
}

/// The steps to find an allocation of a node: at worst nothing of it is in the
/// processor's caches.
const FIND: usize = 11;

/// The steps to find and add up what is on the node `id`, `more` for each
/// allocation; what is hidden is found, too.
pub(crate) fn on_node_steps<V: ClusterView>(view: &V, id: &str, more: usize) -> usize {
    let visible = || view.allocs_by_node(id).map(AsRef::as_ref);
    alloc_steps(visible())
        + (FIND + more) * visible().count()
        + (FIND + ALLOC) * view.hidden_by_node(id)
}

/// The steps to read the capacity of `node`.
pub(crate) fn capacity_steps(node: &Node) -> usize {
    let cores = node
        .node_resources
        .as_ref()
        .and_then(|r| r.cpu.reservable_cpu_cores.as_ref());
    let reserved = node
        .reserved_resources
        .as_ref()
        .and_then(|r| r.cpu.reserved_cpu_cores.as_ref());
    [cores, reserved].into_iter().flatten().map(Vec::len).sum()
}

/// What a node's live allocations use.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Usage {
    /// CPU in MHz.
    pub cpu_mhz: i64,
    /// Memory in MB (the reservation, not `memory_max`).
    pub memory_mb: i64,
    /// Disk in MB.
    pub disk_mb: i64,
    /// Reserved cores.
    pub cores: BTreeSet<u16>,
    /// Ports in use, by host IP.
    pub ports: BTreeSet<(String, u16)>,
    /// Device instance IDs in use.
    pub device_ids: BTreeSet<String>,
}

impl Usage {
    /// Sums the live allocations among `allocs`.
    ///
    /// The apply of log entries uses this: another answer needs a new field of the entry.
    pub fn of<'a>(allocs: impl Iterator<Item = &'a Allocation>) -> Self {
        let mut u = Self::default();
        for res in allocs
            .filter(|a| is_live(a))
            .filter_map(|a| a.allocated_resources.as_deref())
        {
            u.disk_mb += res.shared.disk_mb;
            for p in res.shared.ports.iter().flatten() {
                u.add_port(&p.host_ip, p.value);
            }
            u.add_networks(res.shared.networks.iter().flatten());
            for task in res.tasks.iter().flatten().filter_map(|(_, t)| t.as_ref()) {
                u.cpu_mhz += task.cpu.cpu_shares;
                u.cores.extend(task.cpu.reserved_cores.iter().flatten());
                u.memory_mb += task.memory.memory_mb;
                u.add_networks(task.networks.iter().flatten());
                u.device_ids.extend(
                    task.devices
                        .iter()
                        .flatten()
                        .flat_map(|d| d.device_i_ds.iter().flatten().cloned()),
                );
            }
        }
        u
    }

    /// The steps to read or copy it.
    pub(crate) fn steps(&self) -> usize {
        self.cores.len() + 2 * (self.ports.len() + self.device_ids.len())
    }

    /// Adds `other`, for example placements already in the plan.
    pub fn add(&mut self, other: &Usage) {
        self.cpu_mhz += other.cpu_mhz;
        self.memory_mb += other.memory_mb;
        self.disk_mb += other.disk_mb;
        self.cores.extend(other.cores.iter().copied());
        self.ports.extend(other.ports.iter().cloned());
        self.device_ids.extend(other.device_ids.iter().cloned());
    }

    fn add_networks<'a>(&mut self, networks: impl Iterator<Item = &'a NetworkResource>) {
        for n in networks {
            let ports = n.reserved_ports.iter().chain(&n.dynamic_ports).flatten();
            for p in ports {
                self.add_port(&n.ip, p.value);
            }
        }
    }

    fn add_port(&mut self, ip: &str, value: i64) {
        if let Ok(port) = u16::try_from(value) {
            self.ports.insert((ip.to_owned(), port));
        }
    }
}
