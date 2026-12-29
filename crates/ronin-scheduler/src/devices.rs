//! Device assignment (public `device` block docs).
//!
//! A request names a device group by type (`gpu`), vendor and type
//! (`nvidia/gpu`) or vendor, type and model (`nvidia/gpu/1080ti`). The
//! first of the node's groups with that name whose constraints hold and
//! that has `count` (default 1) healthy instances not in use gives them,
//! lowest IDs first. A failure names `devices: <name>` (plan Q7).

use std::collections::BTreeSet;

use kiyome_codec::Value;
use ronin_structs::{AllocatedDeviceResource, Node, NodeDeviceResource};

use crate::ask::DeviceAsk;
use crate::capacity::Usage;
use crate::constraint::Matcher;
use crate::interp::resolve_device;
use crate::steps::TEXT;

/// Assigns device instances to `asks` on `node`, given those `used` there.
/// Returns each request's task and devices.
///
/// # Errors
/// The first request that cannot be met; an empty text once the steps are spent.
pub fn assign(
    node: &Node,
    used: &Usage,
    asks: &[DeviceAsk],
    matcher: &mut Matcher,
) -> Result<Vec<(String, AllocatedDeviceResource)>, String> {
    let groups = node
        .node_resources
        .as_deref()
        .and_then(|r| r.devices.as_deref())
        .unwrap_or_default();
    let mut taken: BTreeSet<String> = used.device_ids.clone();
    let mut out = Vec::with_capacity(asks.len());
    for ask in asks {
        let named_steps = groups.len().saturating_mul(1 + ask.name.len() / TEXT);
        if !matcher.steps.charge(1 + named_steps) {
            return Err(String::new());
        }
        let count = usize::try_from(ask.count.max(1)).unwrap_or(usize::MAX);
        let found = groups
            .iter()
            .filter(|g| named(g, &ask.name))
            .filter(|g| {
                // `${device.ids}` joins them all.
                let read = 1 + group_steps(g) / 4;
                let checks = ask.constraints.len().saturating_mul(read);
                matcher.steps.charge(group_steps(g).saturating_add(checks))
                    && ask.constraints.iter().all(|c| {
                        let left = resolve_device(&c.l_target, g);
                        let right = resolve_device(&c.r_target, g);
                        matcher.compare(&c.operand, left.as_deref(), right.as_deref())
                    })
            })
            .find_map(|g| {
                let mut free: Vec<&str> = g
                    .instances
                    .iter()
                    .flatten()
                    .filter(|i| i.healthy && !taken.contains(&i.id))
                    .map(|i| i.id.as_str())
                    .collect();
                free.sort_unstable();
                (free.len() >= count).then(|| {
                    (
                        g,
                        free.into_iter()
                            .take(count)
                            .map(str::to_owned)
                            .collect::<Vec<_>>(),
                    )
                })
            });
        let (group, ids) = found.ok_or_else(|| format!("devices: {}", ask.name))?;
        taken.extend(ids.iter().cloned());
        out.push((
            ask.task.clone(),
            AllocatedDeviceResource {
                vendor: group.vendor.clone(),
                r#type: group.r#type.clone(),
                name: group.name.clone(),
                device_i_ds: Some(ids),
            },
        ));
    }
    Ok(out)
}

/// The steps to read the instances and attributes of `group`.
fn group_steps(group: &NodeDeviceResource) -> usize {
    let entries = group
        .attributes
        .iter()
        .flat_map(|a| a.values())
        .map(|v| match v {
            Some(Value::Map(entries)) => 1 + entries.len(),
            _ => 1,
        });
    let instances = group.instances.iter().flatten();
    instances.map(|i| 1 + i.id.len() / TEXT).sum::<usize>() + entries.sum::<usize>()
}

/// Whether the group answers to `name`.
fn named(group: &NodeDeviceResource, name: &str) -> bool {
    let parts: Vec<&str> = name.split('/').take(4).collect();
    match parts.as_slice() {
        [kind] => group.r#type == *kind,
        [vendor, kind] => group.vendor == *vendor && group.r#type == *kind,
        [vendor, kind, model] => {
            group.vendor == *vendor && group.r#type == *kind && group.name == *model
        }
        _ => false,
    }
}
