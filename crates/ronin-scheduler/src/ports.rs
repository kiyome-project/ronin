//! Port assignment (public `network` block and client docs).
//!
//! A port is allocated on a host network: the node's network addresses
//! whose alias names it (an empty alias is `default`); the first such
//! address is used. Older nodes without named networks offer their plain
//! network IPs as `default`. Reserved are the client's
//! `reserved_ports` (on every address) and each address's own, as comma
//! lists with `a-b` ranges; entries that do not parse are ignored.
//!
//! A static port fails when it is used, reserved or asked for twice.
//! Static ports are assigned first. A dynamic port is drawn uniformly
//! (plan Q10) from `min_dynamic_port..=max_dynamic_port`, 20000 and 32000
//! when unset: a few draws, then a pick among the free ports.
//! `to` defaults to the allocated port. Failures name the dimension:
//! `network: port <label>` or `network: host network <name>` (plan Q7).

use std::collections::{BTreeSet, HashMap};

use ronin_structs::{AllocatedPortMapping, Node};

use crate::ask::PortAsk;
use crate::capacity::Usage;
use crate::random::{Random, below};
use crate::steps::{Steps, TEXT};

const DEFAULT_HOST_NETWORK: &str = "default";
const DEFAULT_MIN_DYNAMIC: u16 = 20000;
const DEFAULT_MAX_DYNAMIC: u16 = 32000;

/// Draws tried in the dynamic range before scanning it.
const DRAWS: usize = 16;

/// Assigns `asks` on `node`, given the ports `used` there. Static ports go
/// first, so a dynamic draw cannot take one; the result is in the order
/// asked.
///
/// # Errors
/// The exhausted dimension; an empty text once the steps are spent.
pub fn assign(
    node: &Node,
    used: &Usage,
    asks: &[PortAsk],
    rng: &dyn Random,
    steps: &mut Steps,
) -> Result<Vec<AllocatedPortMapping>, String> {
    if asks.is_empty() {
        return Ok(Vec::new());
    }
    let res = node.node_resources.as_deref();
    let reserved = node
        .reserved_resources
        .as_deref()
        .map_or(0, |r| port_steps(&r.networks.reserved_host_ports));
    if !steps.charge(used.steps().saturating_add(reserved)) {
        return Err(String::new());
    }
    let addresses = address_steps(node);
    let global = node
        .reserved_resources
        .as_deref()
        .map(|r| parse_ports(&r.networks.reserved_host_ports))
        .unwrap_or_default();
    let (min, max) = res.map_or((DEFAULT_MIN_DYNAMIC, DEFAULT_MAX_DYNAMIC), |r| {
        (
            port_or(r.min_dynamic_port, DEFAULT_MIN_DYNAMIC),
            port_or(r.max_dynamic_port, DEFAULT_MAX_DYNAMIC),
        )
    });
    // IP → ports taken there (used, then assigned here).
    let mut taken: HashMap<String, BTreeSet<u16>> = HashMap::new();
    for (ip, port) in &used.ports {
        taken.entry(ip.clone()).or_default().insert(*port);
    }
    let mut out: Vec<(usize, AllocatedPortMapping)> = Vec::with_capacity(asks.len());
    let order = asks
        .iter()
        .enumerate()
        .filter(|(_, a)| a.value.is_some())
        .chain(asks.iter().enumerate().filter(|(_, a)| a.value.is_none()));
    for (i, ask) in order {
        if !steps.charge(addresses + ask.label.len() / TEXT) {
            return Err(String::new());
        }
        let (ip, reserved) = address(node, &ask.host_network)
            .ok_or_else(|| format!("network: host network {}", ask.host_network))?;
        let on_ip = taken.entry(ip.clone()).or_default();
        let free = |p: u16, on_ip: &BTreeSet<u16>| {
            !global.contains(&p) && !reserved.contains(&p) && !on_ip.contains(&p)
        };
        let port = if let Some(p) = ask.value {
            free(p, on_ip).then_some(p)
        } else {
            dynamic(min, max, rng, steps, |p| free(p, on_ip))
        }
        .ok_or_else(|| format!("network: port {}", ask.label))?;
        on_ip.insert(port);
        out.push((
            i,
            AllocatedPortMapping {
                label: ask.label.clone(),
                value: i64::from(port),
                to: if ask.to > 0 { ask.to } else { i64::from(port) },
                host_ip: ip,
            },
        ));
    }
    // In the order asked.
    out.sort_by_key(|(i, _)| *i);
    Ok(out.into_iter().map(|(_, p)| p).collect())
}

/// A free port in `min..=max`: a few uniform draws, then a uniform pick
/// among the free ports.
fn dynamic(
    min: u16,
    max: u16,
    rng: &dyn Random,
    steps: &mut Steps,
    free: impl Fn(u16) -> bool,
) -> Option<u16> {
    if min > max {
        return None;
    }
    let span = u64::from(max - min) + 1;
    for _ in 0..DRAWS {
        let drawn = below(rng, span)
            .and_then(|i| u16::try_from(i).ok())
            .and_then(|i| min.checked_add(i))
            .filter(|p| free(*p));
        if drawn.is_some() {
            return drawn;
        }
    }
    if !steps.charge(usize::from(max - min)) {
        return None;
    }
    let candidates: Vec<u16> = (min..=max).filter(|p| free(*p)).collect();
    below(rng, candidates.len() as u64)
        .and_then(|i| usize::try_from(i).ok())
        .and_then(|i| candidates.get(i).copied())
}

/// The IP and reserved ports of the node's first address on `network`.
fn address(node: &Node, network: &str) -> Option<(String, BTreeSet<u16>)> {
    let res = node.node_resources.as_deref()?;
    let named = res
        .node_networks
        .iter()
        .flatten()
        .flat_map(|n| n.addresses.iter().flatten())
        .find(|a| {
            let alias = if a.alias.is_empty() {
                DEFAULT_HOST_NETWORK
            } else {
                a.alias.as_str()
            };
            alias == network
        })
        .map(|a| (a.address.clone(), parse_ports(&a.reserved_ports)));
    named.or_else(|| {
        (network == DEFAULT_HOST_NETWORK)
            .then(|| res.networks.iter().flatten().find(|n| !n.ip.is_empty()))
            .flatten()
            .map(|n| (n.ip.clone(), BTreeSet::new()))
    })
}

/// The steps to parse `list` ([`parse_ports`]): each port of a range is one
/// entry of the set.
fn port_steps(list: &str) -> usize {
    let ranges = list.split(',').filter_map(|part| {
        let (a, b) = part.split_once('-')?;
        let (a, b) = (a.trim().parse::<u16>().ok()?, b.trim().parse::<u16>().ok()?);
        Some(usize::from(b.saturating_sub(a)))
    });
    1 + list.len() / 8 + ranges.sum::<usize>()
}

/// The steps to look for a host network on `node`.
fn address_steps(node: &Node) -> usize {
    let networks = node
        .node_resources
        .iter()
        .flat_map(|r| r.node_networks.iter().flatten());
    let addresses = networks.flat_map(|n| n.addresses.iter().flatten());
    3 + addresses
        .map(|a| port_steps(&a.reserved_ports) + a.alias.len() / TEXT)
        .sum::<usize>()
}

fn port_or(value: i64, default: u16) -> u16 {
    if value == 0 {
        default
    } else {
        u16::try_from(value).unwrap_or(default)
    }
}

/// Parses `"22,80-82"`; entries that do not parse are skipped.
fn parse_ports(list: &str) -> BTreeSet<u16> {
    let mut out = BTreeSet::new();
    for part in list.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        match part.split_once('-') {
            Some((a, b)) => {
                if let (Ok(a), Ok(b)) = (a.trim().parse::<u16>(), b.trim().parse::<u16>()) {
                    out.extend(a..=b);
                }
            }
            None => {
                if let Ok(p) = part.parse::<u16>() {
                    out.insert(p);
                }
            }
        }
    }
    out
}
