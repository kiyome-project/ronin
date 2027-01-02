//! The node reads (public nodes API docs; jobs HTTP API plan Q12, Q14,
//! Q16, Q17).
//!
//! Nodes have no namespace. The list filters by ID prefix, by ID; a stub's
//! `Address` is the host of the node's HTTP address (as recorded), and
//! with `resources` it carries the node's resources, with `os` its OS name.
//! A node's allocations are full allocations, as recorded.

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::response::Response;
use indexmap::IndexMap;
use ronin_server::commit::{CommitError, Write};
use ronin_server::leader::NODE_ELIGIBLE;
use ronin_server::log::LogError;
use ronin_server::nodes::{evals_for_eligible, evals_for_purge, evals_missing, evals_of_purged};
use ronin_state::Table;
use ronin_structs::{Allocation, Evaluation, Node, NodeListStub};
use ronin_structs::{DrainSpec, NodeEligibilityUpdateResponse, NodeUpdateResponse};
use serde::Deserialize;
use std::sync::Arc;

use crate::Api;
use crate::blocking::{BlockingQuery, blocking, blocking_list};
use crate::listing::{Key, ListQuery, json_list, list_stubs, uuid_prefix};
use crate::query::{Os, Query, Resources, go_bool_param};

/// 500: a node read without an ID (recorded, plan Q65).
pub const ERR_NO_NODE_ID: &str = "missing node ID";

/// The lead of a node prefix's error (recorded, plan Q63).
pub const PREFIX_LEAD: &str = "node lookup failed: ";
use crate::jobs::ERR_BAD_BODY;
use crate::reads::read_index;
use crate::response::{ApiError, json_read, json_write};
use crate::writes::refused;

/// The node attribute `os=true` adds to a stub (provisional, plan Q17).
pub const ATTR_OS_NAME: &str = "os.name";

/// The query parameters of the node list.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct NodeQuery {
    /// Only nodes whose ID starts with this.
    #[serde(default)]
    pub prefix: String,
    /// Whether stubs carry the node's resources.
    #[serde(default, deserialize_with = "go_bool_param::<Resources, _>")]
    pub resources: bool,
    /// Whether stubs carry the node's OS name.
    #[serde(default, deserialize_with = "go_bool_param::<Os, _>")]
    pub os: bool,
}

/// The list stub of `node`.
#[must_use]
pub fn node_stub(node: &Node, resources: bool, os: bool) -> NodeListStub {
    let address = host(&node.http_addr);
    let os_name = node
        .attributes
        .as_ref()
        .and_then(|a| a.get(ATTR_OS_NAME))
        .filter(|_| os)
        .map(|name| IndexMap::from([(ATTR_OS_NAME.to_owned(), name.clone())]));
    NodeListStub {
        address: address.to_owned(),
        attributes: os_name,
        create_index: node.create_index,
        datacenter: node.datacenter.clone(),
        drain: node.drain,
        drivers: node.drivers.clone(),
        host_volumes: node.host_volumes.clone(),
        id: node.id.clone(),
        last_drain: node.last_drain.clone(),
        modify_index: node.modify_index,
        name: node.name.clone(),
        node_class: node.node_class.clone(),
        node_pool: node.node_pool.clone(),
        node_resources: node.node_resources.clone().filter(|_| resources),
        reserved_resources: node.reserved_resources.clone().filter(|_| resources),
        scheduling_eligibility: node.scheduling_eligibility.clone(),
        status: node.status.clone(),
        status_description: node.status_description.clone(),
        version: node
            .attributes
            .as_ref()
            .and_then(|a| a.get("nomad.version"))
            .cloned()
            .unwrap_or_default(),
    }
}

/// The host of an address: `[v6]:port` and `v4:port` lose the port (and
/// the brackets); a bare IPv6 or host name stays as it is.
fn host(addr: &str) -> &str {
    if let Some(rest) = addr.strip_prefix('[') {
        return rest.split_once(']').map_or(rest, |(h, _)| h);
    }
    match addr.split_once(':') {
        Some((h, port)) if !port.contains(':') => h,
        _ => addr,
    }
}

/// `GET /v1/nodes`: the nodes whose ID starts with `prefix`, as stubs.
///
/// # Errors
/// [`ApiError::BadRequest`] for a bad `filter` (plan Q33).
pub async fn list(
    State(api): State<Api>,
    Query(q): Query<NodeQuery>,
    Query(l): Query<ListQuery>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking_list(&api, &b, &l, &[Table::Nodes], |state, l| {
        let index = read_index(state, &[Table::Nodes]);
        let prefix = uuid_prefix(&q.prefix, PREFIX_LEAD)?;
        let nodes: Vec<(Key, &Node)> = state
            .nodes_by_prefix(&prefix)
            .map(|n| (Key::Text(vec![n.id.clone()]), n.as_ref()))
            .collect();
        let page = list_stubs(nodes, l, |n| node_stub(n, q.resources, q.os))?;
        json_list(index, api.known_leader(), page)
    })
    .await
}

/// `GET /v1/node/:node_id`: the node, at its own `ModifyIndex` (recorded
/// `backlog-client` `node`, plan Q130); a missing one at the nodes
/// table's index. Its `SecretID` is empty (recorded).
///
/// # Errors
/// [`ApiError::NotFound`] when there is none with that ID.
pub async fn read(
    State(api): State<Api>,
    Path(node_id): Path<String>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    if node_id.is_empty() {
        return Err(ApiError::Refused(ERR_NO_NODE_ID.to_owned()));
    }
    blocking(&api, &b, &[Table::Nodes], |state| {
        let index = read_index(state, &[Table::Nodes]);
        let node = state.node(&node_id).ok_or(ApiError::NotFound {
            what: "node",
            index,
            known_leader: api.known_leader(),
        })?;
        json_read(&api, node.modify_index, &node.without_secret())
    })
    .await
}

/// `GET /v1/node/:node_id/allocations`: the allocations placed on the
/// node, in full.
///
/// # Errors
/// [`ApiError::BadRequest`] for a malformed `index` or `wait` (plan Q36).
pub async fn allocations(
    State(api): State<Api>,
    Path(node_id): Path<String>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking(&api, &b, &[Table::Allocs], |state| {
        let index = read_index(state, &[Table::Allocs]);
        let allocs: Vec<&Allocation> = state.allocs_by_node(&node_id).map(AsRef::as_ref).collect();
        json_read(&api, index, &allocs)
    })
    .await
}

/// 500: a node write whose ID is not a UUID by length (recorded, plan Q78).
pub const ERR_NODE_ID_LENGTH: &str = "node lookup failed: index error: UUID must be 36 characters";
/// 500: a drain or purge of an unknown node (recorded, plan Q78).
pub const ERR_NODE_NOT_FOUND: &str = "node not found";

/// The length of a UUID as an ID spells it.
const UUID_LEN: usize = 36;

/// Refuses a node ID that is not a UUID by length (plan Q78).
///
/// # Errors
/// [`ApiError::Refused`] with [`ERR_NODE_ID_LENGTH`].
pub fn check_node_id(id: &str) -> Result<(), ApiError> {
    if id.len() == UUID_LEN {
        Ok(())
    } else {
        Err(ApiError::Refused(ERR_NODE_ID_LENGTH.to_owned()))
    }
}

/// The answer to a node write's failure: an unknown node is a 500 with
/// [`ERR_NODE_NOT_FOUND`] (recorded for drain and purge).
fn node_refused(api: &Api, e: &LogError) -> ApiError {
    match e {
        LogError::Commit(CommitError::NotFound { what: "node", .. }) => {
            ApiError::Refused(ERR_NODE_NOT_FOUND.to_owned())
        }
        other => refused(api, other),
    }
}

/// Writes `write` for a node route; its index.
async fn write_node(api: &Api, write: Write) -> Result<u64, ApiError> {
    api.log
        .write(write)
        .await
        .map(|(index, _)| index)
        .map_err(|e| node_refused(api, &e))
}

/// Whether a drain call that makes `node_id` eligible evaluates its jobs: it takes no new
/// work yet, or an earlier call owes the evaluations.
fn is_due(api: &Api, node_id: &str) -> bool {
    let state = api.reader().snapshot();
    state.node(node_id).is_some_and(|n| {
        n.scheduling_eligibility != NODE_ELIGIBLE || !evals_missing(&state, n, &*api.ids).is_empty()
    })
}

/// What [`write_evals`] answers: the index and the evaluations' IDs.
pub(crate) type Evaluated = (u64, Option<Vec<String>>);

/// The evaluations that an earlier call owes the `node`, which is eligible already
/// ([`evals_missing`]), and the index that it made the node eligible at; zeros if it owes
/// none (recorded).
pub(crate) async fn make_up(api: &Api, node: &Node) -> Result<(u64, Evaluated), ApiError> {
    let evals = evals_missing(&api.reader().snapshot(), node, &*api.ids);
    if evals.is_empty() {
        return Ok((0, (0, None)));
    }
    let index = node.modify_index;
    Ok((index, write_evals(api, evals, index, true).await?))
}

/// Evaluates the jobs of `node_id`, which the write at `index` made eligible
/// again: as [`write_evals`].
pub(crate) async fn evaluate_eligible(
    api: &Api,
    node_id: &str,
    index: u64,
) -> Result<Evaluated, ApiError> {
    let state = api.reader().snapshot();
    let node = state.node(node_id);
    let evals = node.map(|n| evals_for_eligible(&state, n, index, &*api.ids));
    let any = state.allocs_by_node(node_id).next().is_some();
    write_evals(api, evals.unwrap_or_default(), index, any).await
}

/// Writes the `node-update` evaluations `evals`, at the write after `index`. Without one
/// the answer names that index too if the state has `any` allocation of the node, and
/// else 0 (recorded).
///
/// The node write and this one are two writes, as the reference answers
/// them (`EvalCreateIndex` = index + 1). Should this one fail, the node
/// change stands and the request answers the failure; a repeated call makes up for it
/// ([`evals_missing`], [`evals_of_purged`]). For purge, the jobs
/// are read before the purge, so a write landing in between is not seen.
/// Returns the index to answer and the evaluations' IDs.
async fn write_evals(
    api: &Api,
    evals: Vec<Evaluation>,
    index: u64,
    any: bool,
) -> Result<Evaluated, ApiError> {
    if evals.is_empty() {
        return Ok((if any { index + 1 } else { 0 }, None));
    }
    let ids = evals.iter().map(|e| e.id.clone()).collect();
    let evals = evals.into_iter().map(Arc::new).collect();
    let written = write_node(api, Write::Evaluations(evals)).await?;
    Ok((written, Some(ids)))
}

/// The body of a node drain request (public API docs).
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct NodeDrainRequest {
    /// The drain to set; `null` cancels one.
    #[serde(rename = "DrainSpec")]
    pub drain_spec: Option<DrainSpec>,
    /// Make the node eligible.
    #[serde(rename = "MarkEligible")]
    pub mark_eligible: bool,
    /// The drain's metadata.
    #[serde(rename = "Meta")]
    pub meta: Option<IndexMap<String, String>>,
}

/// `POST`/`PUT /v1/node/:node_id/drain`: sets or cancels the node's drain
/// (plan Q74).
///
/// # Errors
/// 500 for a short or unknown node ID; 400 for a body that is not JSON.
pub async fn drain(
    State(api): State<Api>,
    Path(node_id): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    check_node_id(&node_id)?;
    let request: NodeDrainRequest =
        serde_json::from_slice(&body).map_err(|_| ApiError::BadRequest(ERR_BAD_BODY.to_owned()))?;
    // MarkEligible applies when a drain is disabled (public node API docs).
    let marks_eligible =
        request.mark_eligible && request.drain_spec.is_none() && is_due(&api, &node_id);
    let index = write_node(
        &api,
        Write::NodeDrain {
            node_id: node_id.clone(),
            strategy: request.drain_spec,
            mark_eligible: request.mark_eligible,
            meta: request.meta,
        },
    )
    .await?;
    let (eval_create_index, eval_i_ds) = if marks_eligible {
        evaluate_eligible(&api, &node_id, index).await?
    } else {
        (0, None)
    };
    let body = NodeEligibilityUpdateResponse {
        eval_create_index,
        eval_i_ds,
        index,
        node_modify_index: index,
    };
    Ok(json_write(index, &body))
}

/// `PUT`/`POST /v1/node/:node_id/purge`: deletes the node and evaluates the
/// jobs as if it went `down` (plan Q77). For a node that is gone it makes the evaluations
/// that are missing since an earlier call failed between its two writes.
///
/// # Errors
/// 500 for a short or unknown node ID.
pub async fn purge(
    State(api): State<Api>,
    Path(node_id): Path<String>,
) -> Result<Response, ApiError> {
    check_node_id(&node_id)?;
    // The jobs on the node before the purge marks their allocations lost.
    let before = api.reader().snapshot();
    let Some(node) = before.node(&node_id) else {
        let index = read_index(&before, &[Table::Nodes]);
        let evals = evals_of_purged(&before, &node_id, index, &*api.ids);
        if evals.is_empty() {
            return Err(ApiError::Refused(ERR_NODE_NOT_FOUND.to_owned()));
        }
        return Ok(purged(index, write_evals(&api, evals, index, true).await?));
    };
    let index = write_node(
        &api,
        Write::NodePurge {
            node_id: node_id.clone(),
            recorded: true,
        },
    )
    .await?;
    let evals = evals_for_purge(&before, node, index, &*api.ids);
    let any = before.allocs_by_node(&node_id).next().is_some();
    Ok(purged(index, write_evals(&api, evals, index, any).await?))
}

/// The answer to the purge at `index`.
fn purged(index: u64, (eval_create_index, eval_i_ds): Evaluated) -> Response {
    let body = NodeUpdateResponse {
        eval_create_index,
        eval_i_ds,
        index,
        node_modify_index: index,
        ..NodeUpdateResponse::default()
    };
    json_write(index, &body)
}
