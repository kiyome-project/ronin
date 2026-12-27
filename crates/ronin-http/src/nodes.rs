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
use ronin_server::log::LogError;
use ronin_state::Table;
use ronin_structs::{Allocation, Node, NodeListStub};
use ronin_structs::{DrainSpec, Evaluation, NodeEligibilityUpdateResponse, NodeUpdateResponse};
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
/// table's index.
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
        Ok(json_read(
            node.modify_index,
            api.known_leader(),
            node.as_ref(),
        ))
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
        Ok(json_read(index, api.known_leader(), &allocs))
    })
    .await
}

/// 500: a node write whose ID is not a UUID by length (recorded, plan Q78).
pub const ERR_NODE_ID_LENGTH: &str = "node lookup failed: index error: UUID must be 36 characters";
/// 500: a drain or purge of an unknown node (recorded, plan Q78).
pub const ERR_NODE_NOT_FOUND: &str = "node not found";
/// The trigger of the evaluations a node write asks for (recorded).
pub const TRIGGER_NODE_UPDATE: &str = "node-update";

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

/// Writes a `node-update` evaluation for every job with a non-terminal
/// allocation on `node_id`, at the write after `index` (recorded: the
/// answer names that index even when there are none, plan Q74, Q77).
///
/// The node write and this one are two writes, as the reference answers
/// them (`EvalCreateIndex` = index + 1). Should this one fail, the node
/// change stands and the request answers the failure; for purge, `state`
/// is read before the purge, so a write landing in between is not seen.
/// Both are acceptable for the dev agent's single writer.
/// Returns the index to answer and the evaluations' IDs.
async fn evaluate_jobs_on(
    api: &Api,
    state: &ronin_state::State,
    node_id: &str,
    index: u64,
) -> Result<(u64, Option<Vec<String>>), ApiError> {
    let mut jobs: IndexMap<(String, String), Arc<Evaluation>> = IndexMap::new();
    for a in state
        .allocs_by_node(node_id)
        .filter(|a| !CLIENT_TERMINAL.contains(&a.client_status.as_str()))
    {
        let key = (a.namespace.clone(), a.job_id.clone());
        // A job that is gone gets none: its allocations stop anyway (as the
        // drainer does).
        let Some(job) = state.job(&a.namespace, &a.job_id) else {
            continue;
        };
        if jobs.contains_key(&key) {
            continue;
        }
        jobs.insert(
            key,
            Arc::new(Evaluation {
                id: api.ids.generate().to_string(),
                namespace: a.namespace.clone(),
                job_id: a.job_id.clone(),
                priority: job.priority,
                r#type: job.r#type.clone(),
                triggered_by: TRIGGER_NODE_UPDATE.to_owned(),
                job_modify_index: job.job_modify_index,
                node_id: node_id.to_owned(),
                node_modify_index: index,
                status: ronin_server::leader::EVAL_PENDING.to_owned(),
                ..Default::default()
            }),
        );
    }
    if jobs.is_empty() {
        return Ok((index + 1, None));
    }
    let evals: Vec<Arc<Evaluation>> = jobs.into_values().collect();
    let ids = evals.iter().map(|e| e.id.clone()).collect();
    let written = write_node(api, Write::Evaluations(evals)).await?;
    Ok((written, Some(ids)))
}

/// The client statuses of an allocation that has stopped.
const CLIENT_TERMINAL: [&str; 3] = ["complete", "failed", "lost"];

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
    let marks_eligible = request.mark_eligible && request.drain_spec.is_none();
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
        evaluate_jobs_on(&api, &api.reader().snapshot(), &node_id, index).await?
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
/// jobs that had live allocations on it (plan Q77).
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
    let index = write_node(
        &api,
        Write::NodePurge {
            node_id: node_id.clone(),
        },
    )
    .await?;
    let (eval_create_index, eval_i_ds) = evaluate_jobs_on(&api, &before, &node_id, index).await?;
    let body = NodeUpdateResponse {
        eval_create_index,
        eval_i_ds,
        index,
        node_modify_index: index,
        ..NodeUpdateResponse::default()
    };
    Ok(json_write(index, &body))
}
