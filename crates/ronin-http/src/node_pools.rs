//! The node pool routes (public API docs
//! <https://developer.hashicorp.com/nomad/api-docs/node-pools>; recorded
//! scenario `node_pools.toml`; jobs HTTP API plan H12, Q71–Q73).
//!
//! `GET /v1/node/pools` lists by name (a plain `prefix`, name tokens);
//! `GET /v1/node/pool/:name` answers at the pool's own `ModifyIndex`, or
//! 404; `/nodes` and `/jobs` list the pool's nodes and jobs at the highest
//! index among them, 0 for none (recorded). The pool `all` has every node.
//!
//! Writes (`PUT`/`POST /v1/node/pools`, `/v1/node/pool/:name`, `DELETE
//! /v1/node/pool/:name`) answer 200 with an empty body and the write's
//! index, as recorded.

use axum::body::{Body, Bytes};
use axum::extract::{Path, State};
use axum::http::HeaderValue;
use axum::response::Response;
use ronin_server::commit::Write;
use ronin_server::node_pools::{POOL_ALL, validate};
use ronin_state::Table;
use ronin_structs::filter::fields_of;
use ronin_structs::{Job, Node, NodePool};
use serde::Deserialize;

use crate::Api;
use crate::blocking::{BlockingQuery, blocking, blocking_list};
use crate::jobs::ERR_BAD_BODY;
use crate::jobs::NAMESPACE_ANY;
use crate::listing::{Key, ListQuery, json_list, list_page, list_stubs};
use crate::nodes::node_stub;
use crate::query::Query;
use crate::reads::{job_stub, read_index};
use crate::response::{ApiError, HEADER_INDEX, default_namespace, json_read, namespace};
use crate::writes::refused;

/// The query parameters of the pool list.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct PoolQuery {
    /// Only pools whose name starts with this.
    pub prefix: String,
}

/// `GET /v1/node/pools`: the pools by name.
///
/// # Errors
/// [`ApiError::BadRequest`] for a bad `filter`, `index` or `wait`.
pub async fn list(
    State(api): State<Api>,
    Query(q): Query<PoolQuery>,
    Query(l): Query<ListQuery>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking_list(&api, &b, &l, &[Table::NodePools], |state, l| {
        let index = read_index(state, &[Table::NodePools]);
        let pools: Vec<(Key, &NodePool)> = state
            .node_pools()
            .filter(|p| p.name.starts_with(&q.prefix))
            .map(|p| (Key::Text(vec![p.name.clone()]), p.as_ref()))
            .collect();
        let page = list_page(pools, l, fields_of::<NodePool>())?;
        json_list(index, api.known_leader(), page)
    })
    .await
}

/// `GET /v1/node/pool/:name`: the pool, at its own `ModifyIndex`.
///
/// # Errors
/// [`ApiError::NotFound`] when it is missing.
pub async fn read(
    State(api): State<Api>,
    Path(name): Path<String>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking(&api, &b, &[Table::NodePools], |state| {
        let pool = state.node_pool(&name).ok_or(ApiError::NotFound {
            what: "node pool",
            index: read_index(state, &[Table::NodePools]),
            known_leader: api.known_leader(),
        })?;
        Ok(json_read(
            pool.modify_index,
            api.known_leader(),
            pool.as_ref(),
        ))
    })
    .await
}

/// `GET /v1/node/pool/:name/nodes`: the pool's nodes (every node for
/// `all`), as stubs.
///
/// # Errors
/// [`ApiError::BadRequest`] for a bad `filter`, `index` or `wait`.
pub async fn nodes(
    State(api): State<Api>,
    Path(name): Path<String>,
    Query(l): Query<ListQuery>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking_list(&api, &b, &l, &[Table::Nodes], |state, l| {
        let nodes: Vec<&Node> = if name == POOL_ALL {
            state.nodes().map(AsRef::as_ref).collect()
        } else {
            state.nodes_by_pool(&name).map(AsRef::as_ref).collect()
        };
        let index = nodes.iter().map(|n| n.modify_index).max().unwrap_or(0);
        let nodes = nodes
            .into_iter()
            .map(|n| (Key::Text(vec![n.id.clone()]), n))
            .collect();
        let page = list_stubs(nodes, l, |n| node_stub(n, false, false))?;
        json_list(index, api.known_leader(), page)
    })
    .await
}

/// The namespace of a pool's jobs.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct PoolJobsQuery {
    /// The namespace; `default` when not given, `*` for every namespace.
    #[serde(default = "default_namespace", deserialize_with = "namespace")]
    pub namespace: String,
}

/// `GET /v1/node/pool/:name/jobs`: the jobs whose pool is `name`, as
/// stubs, at the highest index among them and their summaries.
///
/// # Errors
/// [`ApiError::BadRequest`] for a bad `filter`, `index` or `wait`.
pub async fn jobs(
    State(api): State<Api>,
    Path(name): Path<String>,
    Query(q): Query<PoolJobsQuery>,
    Query(l): Query<ListQuery>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    let tables = [Table::Jobs, Table::JobSummary];
    blocking_list(&api, &b, &l, &tables, |state, l| {
        let jobs: Vec<&Job> = state
            .jobs()
            .filter(|j| j.node_pool == name)
            .filter(|j| q.namespace == NAMESPACE_ANY || j.namespace == q.namespace)
            .map(AsRef::as_ref)
            .collect();
        let mut index = 0;
        let jobs = jobs
            .into_iter()
            .map(|j| {
                let summary = state.job_summary(&j.namespace, &j.id);
                index = index
                    .max(j.modify_index)
                    .max(summary.map_or(0, |s| s.modify_index));
                (Key::Text(vec![j.namespace.clone(), j.id.clone()]), j)
            })
            .collect();
        let page = list_stubs(jobs, l, |j| job_stub(state, j, false))?;
        json_list(index, api.known_leader(), page)
    })
    .await
}

/// 400: the path names another pool than the body (recorded).
pub const ERR_PATH_MISMATCH: &str = "Node pool name does not match request path";

/// The answer of a pool or namespace write: 200, no body, the write's
/// index (recorded).
pub(crate) fn written(index: u64) -> Response {
    let mut r = Response::new(Body::empty());
    r.headers_mut()
        .insert(HEADER_INDEX, HeaderValue::from(index));
    r
}

/// Writes the pool in `body`, if it is valid.
async fn upsert(api: &Api, path: Option<&str>, body: &[u8]) -> Result<Response, ApiError> {
    let pool: NodePool =
        serde_json::from_slice(body).map_err(|_| ApiError::BadRequest(ERR_BAD_BODY.to_owned()))?;
    if path.is_some_and(|name| name != pool.name) {
        return Err(ApiError::BadRequest(ERR_PATH_MISMATCH.to_owned()));
    }
    validate(&pool).map_err(ApiError::BadRequest)?;
    let (index, _) = api
        .log
        .write(Write::UpsertNodePool(Box::new(pool)))
        .await
        .map_err(|e| refused(api, &e))?;
    Ok(written(index))
}

/// `PUT`/`POST /v1/node/pools`: creates or replaces the pool in the body.
///
/// # Errors
/// 400 for a body that is no pool or an invalid one (Q73).
pub async fn upsert_any(State(api): State<Api>, body: Bytes) -> Result<Response, ApiError> {
    upsert(&api, None, &body).await
}

/// `PUT`/`POST /v1/node/pool/:name`: as [`upsert_any`], for the pool the
/// path names.
///
/// # Errors
/// As [`upsert_any`]; 400 when the body names another pool.
pub async fn upsert_named(
    State(api): State<Api>,
    Path(name): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    upsert(&api, Some(&name), &body).await
}

/// `DELETE /v1/node/pool/:name`: deletes the pool unless it is built in or
/// in use (Q73).
///
/// # Errors
/// 500 with the recorded texts.
pub async fn delete(
    State(api): State<Api>,
    Path(name): Path<String>,
) -> Result<Response, ApiError> {
    let (index, _) = api
        .log
        .write(Write::DeleteNodePool {
            name,
            region: api.region.clone(),
        })
        .await
        .map_err(|e| refused(&api, &e))?;
    Ok(written(index))
}
