//! A client registers its node (`docs/protocol/rpc.md` §4; node registration
//! plan Q5, Q7, Q8).
//!
//! The leader checks what the client sent ([`check`]), sets its class
//! ([`computed_class`]) and writes it as [`Write::RegisterNode`]. [`merge`]
//! makes the node of it and what the state has: once before the write, to
//! refuse early and to see whether anything changes, and once at the apply,
//! where the state decides. The limits are ronin's own, and so are the texts that do
//! not say that they are recorded.
//!
//! What a change of a node means for the jobs is here too ([`evals_for_eligible`],
//! [`evals_for_purge`], and [`NodeChanges`] for those that an entry makes while it is
//! applied).
//!
//! [`Write::RegisterNode`]: crate::commit::Write::RegisterNode

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::sync::Arc;

use indexmap::IndexMap;
use kiyome_core::IdGen;
use ronin_jobspec::limits::MAX_DEPTH;
use ronin_scheduler::alloc::{CLIENT_TERMINAL, is_live};
use ronin_scheduler::filters::{in_datacenters, in_pool};
use ronin_scheduler::steps::Steps;
use ronin_state::State;
use ronin_structs::secret::Secret;
use ronin_structs::{AllocUpdateRequest, Allocation, Evaluation, Job, Node};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::commit::{
    ALLOC_COMPLETE, ALLOC_FAILED, ClientHealth, ClientUpdate, CommitError,
    NODE_STATUS_DISCONNECTED, NODE_STATUS_DOWN,
};
use crate::heartbeat::waits;
use crate::leader::{EVAL_PENDING, NODE_ELIGIBLE, NODE_INITIALIZING, NODE_READY};
use crate::node_pools::{POOL_ALL, POOL_DEFAULT, invalid_name, valid_name};
use crate::plan_request::{CLIENT_PENDING, CLIENT_UNKNOWN};
use crate::raft::hex;
use crate::summary::is_parent;

/// The status that `node` has once its client `says` this one in a heartbeat at `now`
/// (recorded: `docs/protocol/rpc.md` §4, "What makes a node `ready` that was
/// `disconnected`"): `initializing` first, and `ready` only once it owes no report of an
/// allocation that waits for it.
///
/// What ends that is the report, or the end of the allocation's `lost_after`: so a
/// client that never reports, and a node that an earlier build disconnected, do not
/// stay `initializing`.
#[must_use]
pub fn next_status<'a>(state: &State, node: &Node, says: &'a str, now: i64) -> &'a str {
    let owes = || {
        let mut allocs = state.allocs_by_node(&node.id);
        owes_report(node)
            && allocs
                .any(|a| is_live(a) && a.client_status == CLIENT_UNKNOWN && waits(state, a, now))
    };
    if node.status == NODE_STATUS_DISCONNECTED || says == NODE_READY && owes() {
        NODE_INITIALIZING
    } else {
        says
    }
}

/// Whether the client of `node`, which is `initializing`, has reported no allocation
/// since it missed its last heartbeat.
pub(crate) fn owes_report(node: &Node) -> bool {
    node.status == NODE_INITIALIZING
        && node.last_alloc_update_index <= node.last_missed_heartbeat_index
}

/// The most bytes of a node, encoded.
pub const MAX_NODE: usize = 1 << 20;
/// The most bytes of a request about a node: a node and what comes with it.
pub const MAX_BODY: usize = MAX_NODE + (64 << 10);
/// The most memory that a request about a node decodes to, twice at worst. A
/// node of [`MAX_KEYS`] keys takes a tenth of it.
const MAX_MEMORY: u64 = 16 << 20;
/// The most bytes of what a client reports of its allocations in one call
/// (provisional, like the next two).
pub const MAX_UPDATES_BODY: usize = 8 << 20;
/// The most allocations in one report.
pub const MAX_UPDATES: usize = 10_000;
/// The most memory that a report decodes to.
const MAX_UPDATES_MEMORY: u64 = 128 << 20;
/// The most bytes of a small request: it waits for no turn, so that
/// registrations hold up no heartbeat. A recorded one has under 1100.
pub const SMALL_BODY: usize = 4 << 10;
/// The most memory that a small request decodes to.
const SMALL_MEMORY: u64 = 1 << 20;
/// The most attributes and metadata of a node, together.
pub const MAX_KEYS: usize = 10_000;
/// The most bytes of a node's name, class and datacenter, each: the
/// metrics of each failed task group name every class and datacenter.
pub const MAX_NAME: usize = 1024;
/// The most nodes a state holds. The apply reads it too: servers of one group
/// must not run with different ones.
pub const MAX_NODES: usize = 100_000;

/// Over [`MAX_BODY`].
pub const ERR_BODY: &str = "request is larger than 1 MiB and 64 KiB";
/// Over [`MAX_UPDATES_BODY`].
pub const ERR_UPDATES_BODY: &str = "request is larger than 8 MiB";
/// Over [`MAX_UPDATES`].
pub const ERR_UPDATES: &str = "request has more than 10000 allocations";
/// A report that grows too much in [`client_updates`].
pub const ERR_UPDATES_GROW: &str =
    "request grows to more than 4 times its size and 64 KiB when it is written";
/// A report of nothing (recorded).
pub const ERR_NO_UPDATES: &str = "must update at least one allocation";
/// The ID has not the length of a UUID (recorded).
pub const ERR_ID_LENGTH: &str = "node lookup failed: index error: UUID must be 36 characters";
/// The ID has that length, but is no UUID in lower case with its hyphens.
pub const ERR_NODE_ID: &str = "node ID must be a UUID of 36 characters";
/// No secret (recorded).
pub const ERR_NO_SECRET: &str = "missing node secret ID for client registration";
/// No attribute (recorded).
pub const ERR_NO_ATTRIBUTES: &str = "missing attributes for client registration";
/// Another secret than the node registered with (recorded).
pub const ERR_SECRET: &str = "node secret ID does not match. Not registering node.";
/// A status that only a server sets, or none (recorded).
pub const ERR_STATUS: &str = "invalid status for node";
/// Over [`MAX_NAME`].
pub const ERR_NAMES: &str = "node name, class and datacenter must have at most 1024 bytes each";
/// Over [`MAX_KEYS`].
pub const ERR_KEYS: &str = "node has more than 10000 attributes and metadata";
/// Over [`MAX_NODE`].
pub const ERR_NODE_SIZE: &str = "node is larger than 1 MiB";
/// [`MAX_NODES`] are there.
pub const ERR_TOO_MANY: &str = "cluster has 100000 nodes already";
/// Every node is in `all` already (recorded).
pub const ERR_POOL_ALL: &str = "node is not allowed to register in node pool \"all\"";
/// A pool that does not exist, in an entry of an earlier build that may not create it.
pub const ERR_NO_POOL: &str = "the node's pool does not exist, and the node may not create it";
/// No read could show the node.
pub const ERR_NO_JSON: &str = "node has no JSON form";

/// An unknown node, or another secret than the node's (recorded for a node that
/// was purged).
pub const ERR_PERMISSION: &str = "Permission denied";

/// An identity of a node that is not there, in a heartbeat (recorded for a node
/// that was purged).
pub const ERR_NODE_GONE: &str = "node not found";

/// Why a node cannot register.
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
    decode_within(body, MAX_MEMORY)
}

/// What a client reports of its allocations: [`decode`] with more memory. The
/// caller has looked at its size ([`MAX_UPDATES_BODY`]).
///
/// # Errors
/// As [`decode`].
pub fn decode_updates(body: &[u8]) -> Result<AllocUpdateRequest, String> {
    decode_within(body, MAX_UPDATES_MEMORY)
}

/// [`decode`] into at most `memory` bytes, fewer for a small request.
fn decode_within<T: DeserializeOwned>(body: &[u8], memory: u64) -> Result<T, String> {
    let mut opts = kiyome_codec::Options::default();
    opts.max_bytes = Some(match body.len() {
        ..=SMALL_BODY => SMALL_MEMORY,
        _ => memory,
    });
    opts.max_depth = Some(MAX_DEPTH);
    let request = kiyome_codec::from_slice_with(body, opts);
    request.map_err(|e| ronin_state::without_content(e).to_string())
}

/// Refuses what a client may not send, whatever the state has.
///
/// # Errors
/// The first check that fails. Of what the client sent the text has the name of a pool
/// alone, of which it quotes 4096 characters at most.
pub fn check(node: &Node) -> Result<(), String> {
    let names = [&node.name, &node.node_class, &node.datacenter];
    let keys = [&node.attributes, &node.meta].into_iter().flatten();
    let refused = if node.id.len() != 36 {
        ERR_ID_LENGTH
    } else if !Uuid::try_parse(&node.id).is_ok_and(|id| id.to_string() == node.id) {
        ERR_NODE_ID
    } else if node.secret_id.is_empty() {
        ERR_NO_SECRET
    } else if node.attributes.as_ref().is_none_or(IndexMap::is_empty) {
        ERR_NO_ATTRIBUTES
    } else if let Err(NodeRefused(why)) = check_status(&node.status) {
        why
    } else if names.iter().any(|name| name.len() > MAX_NAME) {
        ERR_NAMES
    } else if !valid_name(&node.node_pool) {
        let name: String = node.node_pool.chars().take(4096).collect();
        return Err(format!("invalid node pool: {}", invalid_name(&name)));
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
    Err(refused.to_owned())
}

/// Refuses a status that a client may not give its node.
///
/// # Errors
/// [`ERR_STATUS`].
pub fn check_status(status: &str) -> Result<(), NodeRefused> {
    if status == NODE_INITIALIZING || status == NODE_READY {
        Ok(())
    } else {
        Err(NodeRefused(ERR_STATUS))
    }
}

/// The node `id` in `state`, for a caller with its `secret`.
///
/// # Errors
/// [`ERR_PERMISSION`], the same for an unknown node, no secret and a wrong one.
pub fn known<'a>(state: &'a State, id: &str, secret: &Secret) -> Result<&'a Node, NodeRefused> {
    let node = state.node(id).map(AsRef::as_ref);
    let node = node.filter(|n| !secret.is_empty() && n.secret_id == *secret);
    node.ok_or(NodeRefused(ERR_PERMISSION))
}

/// Refuses what a client reports of the allocations of `node` while the node is
/// away (recorded); its next heartbeat makes it `ready`.
///
/// # Errors
/// The recorded text, with the node's status.
pub fn check_reports(node: &Node) -> Result<(), String> {
    let Node { id, status, .. } = node;
    if [NODE_STATUS_DOWN, NODE_STATUS_DISCONNECTED].contains(&status.as_str()) {
        return Err(format!(
            "node {id} is not allowed to update allocs while in status {status}"
        ));
    }
    Ok(())
}

/// How many bytes of JSON may still be written.
struct Room(usize);

impl io::Write for Room {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let left = self.0.checked_sub(bytes.len());
        self.0 = left.ok_or(io::ErrorKind::FileTooLarge)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// What the entries `sent` of a client's report change of their allocations; the
/// report came in `bytes` bytes. Left out is an entry with a status that no client
/// may set (ronin's own rule: only a server says `lost` or `unknown`), and one that
/// has no JSON form, as no read could show the allocation.
///
/// # Errors
/// [`ERR_UPDATES_GROW`]: what a request leaves out is whole in the log and in the
/// state, and its JSON form is about as large as it is there.
pub fn client_updates(sent: Vec<Allocation>, bytes: usize) -> Result<Vec<ClientUpdate>, String> {
    let mut room = Room(4 * bytes + (64 << 10));
    let mut updates = Vec::new();
    for sent in sent {
        let taken = [CLIENT_PENDING, "running", ALLOC_COMPLETE, ALLOC_FAILED];
        if !taken.contains(&sent.client_status.as_str()) {
            continue;
        }
        let health = sent.deployment_status.and_then(|s| {
            Some(ClientHealth {
                healthy: s.healthy?,
                timestamp: s.timestamp,
            })
        });
        let update = ClientUpdate {
            id: sent.id,
            client_status: sent.client_status,
            client_description: sent.client_description,
            task_states: sent.task_states,
            network_status: sent.network_status,
            health,
        };
        match serde_json::to_writer(&mut room, &update) {
            Ok(()) => updates.push(update),
            Err(e) if e.is_io() => return Err(ERR_UPDATES_GROW.to_owned()),
            Err(_) => {}
        }
    }
    Ok(updates)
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

/// `node` with the ID of the key that signs its new identity, if it gets one.
#[must_use]
pub fn with_key(node: Node, signing_key_id: String) -> Node {
    if signing_key_id.is_empty() {
        return node;
    }
    Node {
        identity_signing_key_id: signing_key_id,
        ..node
    }
}

/// The node that `sent` makes of `stored`: the client's, but for what the
/// server owns. The class is the one in `sent`, where the leader put it. A node that is
/// known keeps its status, which only a heartbeat changes (recorded).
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
        status: stored.map_or(status, |stored| stored.status.clone()),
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

/// What the scheduler reads of the drivers of `node`, by name.
fn drivers(node: &Node) -> BTreeMap<&String, Option<Value>> {
    let drivers = node.drivers.iter().flatten().map(|(name, driver)| {
        let driver = driver.as_ref();
        let seen = driver.map(|d| json!([d.detected, d.healthy, shared(d.attributes.as_ref())]));
        (name, seen)
    });
    drivers.collect()
}

/// What the scheduler reads of the devices of `node`, without their IDs.
fn devices(node: &Node) -> Vec<Value> {
    let resources = node.node_resources.iter();
    let devices = resources.flat_map(|r| r.devices.iter().flatten()).map(|d| {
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
    devices.collect()
}

/// Whether the change of a node from `before` to `after` evaluates its jobs while its
/// status stays (recorded). It is not the [`computed_class`]: `unique.` counts here, and
/// the pool does not.
fn changed(before: &Node, after: &Node) -> bool {
    before.node_class != after.node_class
        || before.datacenter != after.datacenter
        || before.attributes != after.attributes
        || before.meta != after.meta
        || before.host_volumes != after.host_volumes
        || drivers(before) != drivers(after)
        || devices(before) != devices(after)
}

/// Whether the write that made `after` of the node `before` evaluates its jobs
/// (recorded: `docs/protocol/rpc.md` §4, "Which jobs are evaluated"). A node that stays
/// `down` was registered: nothing else is written of one.
#[must_use]
pub fn evaluates(before: Option<&Node>, after: &Node) -> bool {
    let back = before.is_some_and(|b| b.status == NODE_STATUS_DISCONNECTED);
    if after.status == NODE_INITIALIZING && !back {
        return false;
    }
    before.is_none_or(|before| {
        before.status != after.status || after.status == NODE_STATUS_DOWN || changed(before, after)
    })
}

/// The class of `node`: `v1:` and a hash of what the scheduler may read once
/// for all nodes of a class (plan Q7; only servers compare it, the reference's
/// is unknown). Keys under `unique.` do not count, nor do IDs of devices and
/// times.
#[must_use]
pub fn computed_class(node: &Node) -> String {
    // JSON writes the keys of an object in order, and no two values alike.
    let seen = json!([
        node.datacenter,
        node.node_pool,
        node.node_class,
        shared(node.attributes.as_ref()),
        shared(node.meta.as_ref()),
        drivers(node),
        devices(node),
        node.host_volumes,
    ]);
    format!("v1:{}", hex(&Sha256::digest(seen.to_string()).into()))
}

/// The trigger of the evaluations that a node's change asks for (recorded).
pub const TRIGGER_NODE_UPDATE: &str = "node-update";

/// The jobs with an allocation on the node `node_id` that has not ended, each
/// once, in the order of the allocations. A job that is gone is none of them:
/// its allocations stop anyway, as with the drainer.
fn jobs_on<'a>(state: &'a State, node_id: &str) -> Vec<&'a Arc<Job>> {
    let live = state
        .allocs_by_node(node_id)
        .filter(|a| !CLIENT_TERMINAL.contains(&a.client_status.as_str()));
    let jobs: IndexMap<_, _> = live.map(|a| ((&a.namespace, &a.job_id), ())).collect();
    let jobs = jobs.into_keys();
    jobs.filter_map(|(ns, id)| state.job(ns, id)).collect()
}

/// The evaluation `id` of `job` for the change of node `node_id` at `index`.
fn node_eval(id: String, job: &Job, node_id: &str, index: u64) -> Evaluation {
    Evaluation {
        id,
        namespace: job.namespace.clone(),
        job_id: job.id.clone(),
        priority: job.priority,
        r#type: job.r#type.clone(),
        triggered_by: TRIGGER_NODE_UPDATE.to_owned(),
        job_modify_index: job.job_modify_index,
        node_id: node_id.to_owned(),
        node_modify_index: index,
        status: EVAL_PENDING.to_owned(),
        ..Evaluation::default()
    }
}

/// A `node-update` evaluation with an ID from `ids` for each of `jobs`, once, after the
/// node `node_id` changed at `index`.
fn evals_of<'a>(
    jobs: impl Iterator<Item = &'a Arc<Job>>,
    node_id: &str,
    index: u64,
    ids: &dyn IdGen,
) -> Vec<Evaluation> {
    let jobs: IndexMap<_, _> = jobs.map(|j| ((&j.namespace, &j.id), j)).collect();
    let jobs = jobs.into_values();
    jobs.map(|job| node_eval(ids.generate().to_string(), job, node_id, index))
        .collect()
}

/// The `service` and `batch` jobs among [`jobs_on`].
fn own_jobs_on<'a>(state: &'a State, node_id: &str) -> impl Iterator<Item = &'a Arc<Job>> {
    let own = |job: &&Arc<Job>| !matches!(job.r#type.as_str(), "system" | "sysbatch");
    jobs_on(state, node_id).into_iter().filter(own)
}

/// The jobs with a live allocation on the node `node_id` that is as `wanted`.
fn jobs_with<'a>(
    state: &'a State,
    node_id: &str,
    wanted: impl Fn(&Allocation) -> bool,
) -> impl Iterator<Item = &'a Arc<Job>> {
    let allocs = state.allocs_by_node(node_id);
    allocs
        .filter(move |a| is_live(a) && wanted(a))
        .filter_map(|a| state.job(&a.namespace, &a.job_id))
}

/// The evaluations for the `node` that is made eligible again at `index`: for each
/// `service` and `batch` job that it runs, and for each `system` job whose pool and
/// datacenters take it, but for no `sysbatch` job (recorded, `node_eligibility.json` and
/// `nodes.json`).
#[must_use]
pub fn evals_for_eligible(
    state: &State,
    node: &Node,
    index: u64,
    ids: &dyn IdGen,
) -> Vec<Evaluation> {
    let mut cost = 0;
    let system = jobs_taking(system_jobs(state), node, &mut cost);
    let jobs: Vec<_> = own_jobs_on(state, &node.id).chain(system).collect();
    evals_of(jobs.into_iter(), &node.id, index, ids)
}

/// Those that [`evals_for_eligible`] made for the `node` at its last write, if the write
/// of them failed: a repeated call makes up for it. None if the state has one of that
/// index, nor for a job that was registered later.
///
/// shortcut: no field says when a node was made eligible, so a later write that evaluates
/// nothing, or a collection, also gives them, and they change nothing; add a field if
/// that is seen to matter.
#[must_use]
pub fn evals_missing(state: &State, node: &Node, ids: &dyn IdGen) -> Vec<Evaluation> {
    let at = node.modify_index;
    let made =
        |e: &Arc<Evaluation>| e.triggered_by == TRIGGER_NODE_UPDATE && e.node_modify_index >= at;
    if state.evals_by_node(&node.id).any(made) {
        return Vec::new();
    }
    let mut evals = evals_for_eligible(state, node, at, ids);
    evals.retain(|e| e.job_modify_index < at);
    evals
}

/// The evaluations for the `node` that is purged at `index`, from the `state` before:
/// those of a node that goes `down` ([`NodeChanges::jobs`]).
#[must_use]
pub fn evals_for_purge(state: &State, node: &Node, index: u64, ids: &dyn IdGen) -> Vec<Evaluation> {
    let mut cost = 0;
    let system = jobs_taking(system_jobs(state), node, &mut cost);
    let left = jobs_with(state, &node.id, |_| true).filter(|j| j.r#type == "system");
    let jobs: Vec<_> = own_jobs_on(state, &node.id)
        .chain(system)
        .chain(left)
        .collect();
    evals_of(jobs.into_iter(), &node.id, index, ids)
}

/// Those of [`evals_for_purge`] that are missing if the node `node_id` is gone: for each
/// job with an allocation there that is still to run, which no plan has replaced, and
/// without an evaluation that will. Not for a `sysbatch` job.
#[must_use]
pub fn evals_of_purged(
    state: &State,
    node_id: &str,
    index: u64,
    ids: &dyn IdGen,
) -> Vec<Evaluation> {
    let left = state.allocs_by_node(node_id).filter(|a| {
        a.desired_status == "run" && !["complete", "failed"].contains(&&*a.client_status)
    });
    let jobs = left.filter_map(|a| state.job(&a.namespace, &a.job_id));
    let jobs = jobs.filter(|j| j.r#type != "sysbatch");
    let mut evals = evals_of(jobs, node_id, index, ids);
    evals.retain(|e| {
        let mut open = state.evals_by_node(node_id).filter(|o| is_open(o));
        !open.any(|o| (&o.namespace, &o.job_id) == (&e.namespace, &e.job_id))
    });
    evals
}

/// Whether `eval` is for the change of a node and has not ended.
fn is_open(eval: &Evaluation) -> bool {
    eval.status == EVAL_PENDING && eval.triggered_by == TRIGGER_NODE_UPDATE
}

/// The `system` jobs that are to run.
fn system_jobs(state: &State) -> impl Iterator<Item = &Arc<Job>> {
    placed_by_node(state).filter(|job| job.r#type == "system")
}

/// The `system` and `sysbatch` jobs that are to run.
fn placed_by_node(state: &State) -> impl Iterator<Item = &Arc<Job>> {
    state.jobs().filter(|job| {
        matches!(job.r#type.as_str(), "system" | "sysbatch") && !job.stop && !is_parent(job)
    })
}

/// Those of `jobs` that take `node`, with the `cost` of matching its datacenter.
fn jobs_taking<'a>(
    jobs: impl Iterator<Item = &'a Arc<Job>>,
    node: &Node,
    cost: &mut usize,
) -> impl Iterator<Item = &'a Arc<Job>> {
    jobs.filter(move |job| in_pool(job, node) && takes(job, &node.datacenter, cost))
}

/// What a pattern of datacenters counts in an entry, beside its bytes and those
/// of the node's datacenter.
///
/// This and [`MATCH_COST`] are part of what the entries 40 to 42 mean: servers
/// that count otherwise make other evaluations of the same entry. They never
/// change without a new kind of entry, so they are not the scheduler's steps,
/// whose weights are tuned.
const PATTERN_COST: usize = 16;
/// The most that matching datacenters may cost in one entry: under 0.1 s, the
/// worst input found takes 0.06 s in a release build. Once it is spent every
/// other job counts as matching: an evaluation too many does no harm.
const MATCH_COST: usize = 16_000_000;

/// The most `pending` evaluations of one job, node and trigger `node-update`.
/// The broker runs one evaluation of a job at a time, so one of two has not
/// started and will see a further change. One alone may be running, on a state
/// from before it.
const MAX_OPEN: usize = 2;

/// The evaluations that an entry asks for as it changes nodes, as every server makes
/// them: from the state, with IDs from the entry's `seed`.
pub(crate) struct NodeChanges<'a> {
    seed: &'a str,
    /// The entry's field of this name.
    pub(crate) away: bool,
    /// The entry's field of this name.
    pub(crate) recorded: bool,
    /// The `system` jobs, once an evaluation needed them: an entry may have hundreds
    /// of nodes.
    system: Option<Vec<Arc<Job>>>,
    /// What matching their datacenters has cost, for all of its nodes together.
    cost: usize,
}

impl<'a> NodeChanges<'a> {
    pub(crate) fn new(seed: &'a str, away: bool, recorded: bool) -> Self {
        Self {
            seed,
            away,
            recorded,
            system: None,
            cost: 0,
        }
    }

    /// The jobs that the change to `node`, which was `before`, may mean something to
    /// (recorded: `docs/protocol/rpc.md` §4, "Which jobs are evaluated"): the `service`
    /// and `batch` jobs that it runs and each `system` job that takes it, whatever it
    /// became, but for an `initializing` that no absence came before. Of a node that is
    /// away or `down` also the `system` jobs that run there and do not take it any more,
    /// and of any node those with an `unknown` allocation there (ronin's own): nothing
    /// else would end their allocations.
    ///
    /// In an old entry the jobs of any type that it runs, and if it is `ready` and
    /// eligible each `system` and `sysbatch` job that takes it; none if it is
    /// `initializing`.
    fn jobs(&mut self, state: &State, before: Option<&Node>, node: &Node) -> Vec<Arc<Job>> {
        let back = before.is_some_and(|b| b.status == NODE_STATUS_DISCONNECTED);
        if node.status == NODE_INITIALIZING && !(self.away && back) {
            return Vec::new();
        }
        if self.away {
            let system = self
                .system
                .get_or_insert_with(|| system_jobs(state).cloned().collect());
            let system = jobs_taking(system.iter(), node, &mut self.cost);
            let gone = [NODE_STATUS_DOWN, NODE_STATUS_DISCONNECTED].contains(&&*node.status);
            let any = self.recorded;
            let left = jobs_with(state, &node.id, |a| {
                gone || any && a.client_status == CLIENT_UNKNOWN
            });
            let left = left.filter(|j| j.r#type == "system");
            return own_jobs_on(state, &node.id)
                .chain(system)
                .chain(left)
                .cloned()
                .collect();
        }
        let mut jobs: Vec<_> = jobs_on(state, &node.id).into_iter().cloned().collect();
        if node.status == NODE_READY && node.scheduling_eligibility == NODE_ELIGIBLE {
            jobs.extend(jobs_taking(placed_by_node(state), node, &mut 0).cloned());
        }
        jobs
    }

    /// The evaluations of the entry at `index`, which made `node` of `before`: none
    /// unless it [`evaluates`], in an old entry none if it has the same status and class.
    /// But if it missed one more heartbeat while it is `disconnected`, the jobs with an
    /// allocation there that no plan has called `unknown` yet: it came late, or its
    /// evaluation failed, and the node would wait for it for ever (ronin's own). Not those
    /// of a `sysbatch` job, which stay as they are.
    pub(crate) fn evals(
        &mut self,
        state: &State,
        before: Option<&Node>,
        node: &Node,
        index: u64,
    ) -> Vec<Evaluation> {
        let evaluates = if self.recorded {
            evaluates(before, node)
        } else {
            before.is_none_or(|before| {
                before.status != node.status || before.computed_class != node.computed_class
            })
        };
        let jobs = if evaluates {
            self.jobs(state, before, node)
        } else if self.away && node.status == NODE_STATUS_DISCONNECTED {
            jobs_with(state, &node.id, |a| a.client_status != CLIENT_UNKNOWN)
                .filter(|j| j.r#type != "sysbatch")
                .cloned()
                .collect()
        } else {
            return Vec::new();
        };
        let mut open: HashMap<_, usize> = HashMap::new();
        for e in state.evals_by_node(&node.id) {
            if is_open(e) {
                *open.entry((&e.namespace, &e.job_id)).or_default() += 1;
            }
        }
        let jobs: IndexMap<_, _> = jobs
            .iter()
            .map(|job| ((&job.namespace, &job.id), job))
            .collect();
        let room = |key| open.get(key).is_none_or(|n| *n < MAX_OPEN);
        let due = jobs.iter().filter(|(key, _)| room(*key));
        due.map(|(_, job)| {
            let id = eval_id(self.seed, &node.id, job);
            node_eval(id, job, &node.id, index)
        })
        .collect()
    }
}

/// Whether the datacenters of `job` have `datacenter`; true once the `cost` is
/// over [`MATCH_COST`]. All patterns count, also behind one that matches.
fn takes(job: &Job, datacenter: &str, cost: &mut usize) -> bool {
    let patterns = job.datacenters.as_deref().unwrap_or_default();
    if *cost <= MATCH_COST {
        let each = patterns.iter().map(String::len);
        *cost += each
            .map(|len| PATTERN_COST + len + datacenter.len())
            .sum::<usize>();
    }
    *cost > MATCH_COST || in_datacenters(patterns, datacenter, &mut Steps::default())
}

/// The ID of the evaluation of `job` for the node `node_id` in the entry with
/// `seed`: a UUID that is the same on every server.
pub(crate) fn eval_id(seed: &str, node_id: &str, job: &Job) -> String {
    let named = json!([seed, node_id, job.namespace, job.id]);
    let hash: [u8; 32] = Sha256::digest(named.to_string()).into();
    let mut id = [0; 16];
    id.copy_from_slice(&hash[..16]);
    uuid::Builder::from_random_bytes(id).into_uuid().to_string()
}
