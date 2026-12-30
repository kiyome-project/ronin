//! A client registers its node (`docs/protocol/rpc.md` §4; node registration
//! plan Q5, Q7, Q8).
//!
//! The leader checks what the client sent ([`check`]), sets its class
//! ([`computed_class`]) and writes it as [`Write::RegisterNode`]. [`merge`]
//! makes the node of it and what the state has: once before the write, to
//! refuse early and to see whether anything changes, and once at the apply,
//! where the state decides. The texts and limits are provisional: no recording
//! shows a registration that is refused.
//!
//! [`Write::RegisterNode`]: crate::commit::Write::RegisterNode

use std::collections::BTreeMap;
use std::io;

use indexmap::IndexMap;
use ronin_jobspec::limits::MAX_DEPTH;
use ronin_state::State;
use ronin_structs::Node;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::commit::CommitError;
use crate::leader::{NODE_ELIGIBLE, NODE_INITIALIZING, NODE_READY};
use crate::node_pools::{POOL_ALL, POOL_DEFAULT, valid_name};
use crate::raft::hex;

/// The most bytes of a node, encoded.
pub const MAX_NODE: usize = 1 << 20;
/// The most bytes of a request about a node: a node and what comes with it.
pub const MAX_BODY: usize = MAX_NODE + (64 << 10);
/// The most memory that a request about a node decodes to, twice at worst. A
/// node of [`MAX_KEYS`] keys takes a tenth of it.
const MAX_MEMORY: u64 = 16 << 20;
/// The most attributes and metadata of a node, together.
pub const MAX_KEYS: usize = 10_000;
/// The most bytes of a node's name, class, datacenter and pool, each: the
/// metrics of each failed task group name every class and datacenter.
pub const MAX_NAME: usize = 1024;
/// The most nodes a state holds. The apply reads it too: servers of one group
/// must not run with different ones.
pub const MAX_NODES: usize = 100_000;

/// Over [`MAX_BODY`].
pub const ERR_BODY: &str = "request is larger than 1 MiB and 64 KiB";
/// The ID is not a UUID as Nomad spells it.
pub const ERR_NODE_ID: &str = "node ID must be a UUID of 36 characters";
/// No secret.
pub const ERR_NO_SECRET: &str = "node has no secret ID";
/// Another secret than the node registered with.
pub const ERR_SECRET: &str = "node secret ID does not match";
/// A status that only a server sets, or none.
pub const ERR_STATUS: &str = "node status must be initializing or ready";
/// Over [`MAX_NAME`].
pub const ERR_NAMES: &str =
    "node name, class, datacenter and pool must have at most 1024 bytes each";
/// Over [`MAX_KEYS`].
pub const ERR_KEYS: &str = "node has more than 10000 attributes and metadata";
/// Over [`MAX_NODE`].
pub const ERR_NODE_SIZE: &str = "node is larger than 1 MiB";
/// [`MAX_NODES`] are there.
pub const ERR_TOO_MANY: &str = "cluster has 100000 nodes already";
/// A pool that no pool route would create.
pub const ERR_POOL_NAME: &str = "node pool name must match regex ^[a-zA-Z0-9-_]{1,128}$";
/// Every node is in `all` already.
pub const ERR_POOL_ALL: &str = "node pool \"all\" cannot be a node's own";
/// A pool that does not exist, from a node that may not create it.
pub const ERR_NO_POOL: &str = "the node's pool does not exist, and the node may not create it";
/// No read could show the node.
pub const ERR_NO_JSON: &str = "node has no JSON form";

/// Why a node cannot register. No text quotes what the client sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct NodeRefused(pub &'static str);

impl From<NodeRefused> for CommitError {
    fn from(NodeRefused(why): NodeRefused) -> Self {
        Self::Refused(why)
    }
}

/// A request about a node. The caller has looked at its size ([`MAX_BODY`]).
///
/// It has at most [`MAX_DEPTH`] levels, as a job: a log entry holds the node
/// deeper than the request does, and one that the codec does not read again
/// halts every server.
///
/// # Errors
/// Why it is malformed, too deep or takes too much memory; the text quotes none of it, as
/// a request carries the node's secret.
pub fn decode<T: DeserializeOwned>(body: &[u8]) -> Result<T, String> {
    let mut opts = kiyome_codec::Options::default();
    opts.max_bytes = Some(MAX_MEMORY);
    opts.max_depth = Some(MAX_DEPTH);
    let request = kiyome_codec::from_slice_with(body, opts);
    request.map_err(|e| ronin_state::without_content(e).to_string())
}

/// Refuses what a client may not send, whatever the state has.
///
/// # Errors
/// The first check that fails.
pub fn check(node: &Node) -> Result<(), NodeRefused> {
    let names = [
        &node.name,
        &node.node_class,
        &node.datacenter,
        &node.node_pool,
    ];
    let keys = [&node.attributes, &node.meta].into_iter().flatten();
    let refused = if !Uuid::try_parse(&node.id).is_ok_and(|id| id.to_string() == node.id) {
        ERR_NODE_ID
    } else if node.secret_id.is_empty() {
        ERR_NO_SECRET
    } else if node.status != NODE_INITIALIZING && node.status != NODE_READY {
        ERR_STATUS
    } else if names.iter().any(|name| name.len() > MAX_NAME) {
        ERR_NAMES
    } else if !valid_name(&node.node_pool) {
        ERR_POOL_NAME
    } else if node.node_pool == POOL_ALL {
        ERR_POOL_ALL
    } else if keys.map(IndexMap::len).sum::<usize>() > MAX_KEYS {
        ERR_KEYS
    } else if !kiyome_codec::to_vec(node).is_ok_and(|bytes| bytes.len() <= MAX_NODE) {
        ERR_NODE_SIZE
    } else if serde_json::to_writer(io::sink(), node).is_err() {
        ERR_NO_JSON
    } else {
        return Ok(());
    };
    Err(NodeRefused(refused))
}

/// Refuses one more node where there are `count`.
///
/// # Errors
/// [`ERR_TOO_MANY`] from [`MAX_NODES`] on.
pub fn full(count: usize) -> Result<(), NodeRefused> {
    if count < MAX_NODES {
        Ok(())
    } else {
        Err(NodeRefused(ERR_TOO_MANY))
    }
}

/// Refuses `pool` if `state` lacks it and the node may not `create` it.
///
/// # Errors
/// [`ERR_NO_POOL`].
pub fn check_pool(state: &State, pool: &str, create: bool) -> Result<(), NodeRefused> {
    if create || pool == POOL_DEFAULT || state.node_pool(pool).is_some() {
        Ok(())
    } else {
        Err(NodeRefused(ERR_NO_POOL))
    }
}

/// The node that `sent` makes of `stored`: the client's, but for what the
/// server owns. The class is the one in `sent`, where the leader put it.
///
/// # Errors
/// [`ERR_SECRET`] when `stored` has another secret.
pub fn merge(stored: Option<&Node>, sent: Node) -> Result<Node, NodeRefused> {
    if stored.is_some_and(|stored| stored.secret_id != sent.secret_id) {
        return Err(NodeRefused(ERR_SECRET));
    }
    let new = Node {
        scheduling_eligibility: NODE_ELIGIBLE.to_owned(),
        ..Node::default()
    };
    let kept = stored.unwrap_or(&new);
    // Every field by name: a new one does not compile until somebody decides
    // whose it is.
    let Node {
        // The client's.
        id,
        secret_id,
        name,
        datacenter,
        node_pool,
        node_class,
        node_max_allocs,
        status,
        status_description,
        attributes,
        meta,
        links,
        drivers,
        node_resources,
        reserved_resources,
        resources,
        reserved,
        host_volumes,
        host_networks,
        csi_controller_plugins,
        csi_node_plugins,
        cgroup_parent,
        gc_volumes_on_node_gc,
        http_addr,
        tls_enabled,
        // The leader's.
        computed_class,
        // The state's.
        create_index: _,
        modify_index: _,
        drain: _,
        drain_strategy: _,
        last_drain: _,
        events: _,
        scheduling_eligibility: _,
        last_missed_heartbeat_index: _,
        last_alloc_update_index: _,
        status_updated_at: _,
        identity_signing_key_id: _,
    } = sent;
    Ok(Node {
        id,
        secret_id,
        name,
        datacenter,
        node_pool,
        node_class,
        node_max_allocs,
        status,
        status_description,
        attributes,
        meta,
        links,
        drivers,
        node_resources,
        reserved_resources,
        resources,
        reserved,
        host_volumes,
        host_networks,
        csi_controller_plugins,
        csi_node_plugins,
        cgroup_parent,
        gc_volumes_on_node_gc,
        http_addr,
        tls_enabled,
        computed_class,
        create_index: kept.create_index,
        modify_index: kept.modify_index,
        drain: kept.drain,
        drain_strategy: kept.drain_strategy.clone(),
        last_drain: kept.last_drain.clone(),
        events: kept.events.clone(),
        scheduling_eligibility: kept.scheduling_eligibility.clone(),
        last_missed_heartbeat_index: kept.last_missed_heartbeat_index,
        last_alloc_update_index: kept.last_alloc_update_index,
        status_updated_at: kept.status_updated_at,
        identity_signing_key_id: kept.identity_signing_key_id.clone(),
    })
}

/// `map` in key order, without what is a node's own.
fn shared(map: Option<&IndexMap<String, String>>) -> BTreeMap<&String, &String> {
    let all = map.into_iter().flatten();
    all.filter(|(k, _)| !k.starts_with("unique.")).collect()
}

/// The class of `node`: `v1:` and a hash of what the scheduler may read once
/// for all nodes of a class (plan Q7; only servers compare it, the reference's
/// is unknown). Keys under `unique.` do not count, nor do IDs of devices and
/// times.
#[must_use]
pub fn computed_class(node: &Node) -> String {
    let drivers = node.drivers.iter().flatten().map(|(name, driver)| {
        let driver = driver.as_ref();
        let seen = driver.map(|d| json!([d.detected, d.healthy, shared(d.attributes.as_ref())]));
        (name, seen)
    });
    let devices = node
        .node_resources
        .iter()
        .flat_map(|r| r.devices.iter().flatten())
        .map(|d| {
            let healthy = d.instances.iter().flatten().map(|i| i.healthy);
            // `check` refused a node whose attributes have no JSON form.
            let attributes = serde_json::to_value(&d.attributes).unwrap_or_default();
            json!([
                d.vendor,
                d.r#type,
                d.name,
                attributes,
                healthy.collect::<Vec<_>>()
            ])
        });
    // JSON writes the keys of an object in order, and no two values alike.
    let seen = json!([
        node.datacenter,
        node.node_pool,
        node.node_class,
        shared(node.attributes.as_ref()),
        shared(node.meta.as_ref()),
        drivers.collect::<BTreeMap<_, _>>(),
        devices.collect::<Vec<Value>>(),
        node.host_volumes,
    ]);
    format!("v1:{}", hex(&Sha256::digest(seen.to_string()).into()))
}
