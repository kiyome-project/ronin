//! The namespace routes (public API docs
//! <https://developer.hashicorp.com/nomad/api-docs/namespaces>; recorded
//! scenario `namespaces.toml`; jobs HTTP API plan H13, Q79–Q84).
//!
//! `GET /v1/namespaces` lists by name with a plain `prefix`; `per_page` and
//! `next_token` are ignored (recorded). `GET /v1/namespace/:name` answers at
//! the namespace's own `ModifyIndex`, or 404 `Namespace not found`.
//!
//! Writes (`PUT`/`POST /v1/namespace`, `/v1/namespace/:name`, `DELETE
//! /v1/namespace/:name`) answer 200 with an empty body and the index; the
//! write checks the name and refusals (recorded 500 texts, Q81, Q82).

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::response::Response;
use ronin_server::commit::Write;
use ronin_state::Table;
use ronin_structs::Namespace;
use ronin_structs::filter::fields_of;
use serde::Deserialize;

use crate::Api;
use crate::blocking::{BlockingQuery, blocking, blocking_list};
use crate::jobs::ERR_BAD_BODY;
use crate::listing::{Key, ListQuery, json_list, list_page};
use crate::node_pools::written;
use crate::query::Query;
use crate::reads::read_index;
use crate::response::{ApiError, json_read};
use crate::writes::refused;

/// The query parameters of the namespace list.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct NamespaceQuery {
    /// Only namespaces whose name starts with this.
    pub prefix: String,
    /// A filter expression.
    pub filter: Option<String>,
}

/// `GET /v1/namespaces`: the namespaces by name, unpaged (recorded).
///
/// # Errors
/// [`ApiError::BadRequest`] for a bad `filter`, `index` or `wait`.
pub async fn list(
    State(api): State<Api>,
    Query(q): Query<NamespaceQuery>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    // Only the filter: the reference pages no namespace list.
    let l = ListQuery {
        filter: q.filter,
        ..ListQuery::default()
    };
    blocking_list(&api, &b, &l, &[Table::Namespaces], |state, l| {
        let index = read_index(state, &[Table::Namespaces]);
        let items: Vec<(Key, &Namespace)> = state
            .namespaces()
            .filter(|n| n.name.starts_with(&q.prefix))
            .map(|n| (Key::Text(vec![n.name.clone()]), n.as_ref()))
            .collect();
        let page = list_page(items, l, fields_of::<Namespace>())?;
        json_list(index, api.known_leader(), page)
    })
    .await
}

/// `GET /v1/namespace/:name`: the namespace, at its own `ModifyIndex`.
///
/// # Errors
/// [`ApiError::NotFound`] when it is missing.
pub async fn read(
    State(api): State<Api>,
    Path(name): Path<String>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking(&api, &b, &[Table::Namespaces], |state| {
        let ns = state.namespace(&name).ok_or(ApiError::NotFound {
            what: "Namespace",
            index: read_index(state, &[Table::Namespaces]),
            known_leader: api.known_leader(),
        })?;
        Ok(json_read(ns.modify_index, api.known_leader(), ns.as_ref()))
    })
    .await
}

/// 400: the path names another namespace than the body (recorded).
pub const ERR_PATH_MISMATCH: &str = "Namespace name does not match request path";

/// Writes the namespace in `body`; the write validates it.
async fn upsert(api: &Api, path: Option<&str>, body: &[u8]) -> Result<Response, ApiError> {
    let ns: Namespace =
        serde_json::from_slice(body).map_err(|_| ApiError::BadRequest(ERR_BAD_BODY.to_owned()))?;
    if path.is_some_and(|name| name != ns.name) {
        return Err(ApiError::BadRequest(ERR_PATH_MISMATCH.to_owned()));
    }
    let (index, _) = api
        .log
        .write(Write::UpsertNamespace(Box::new(ns)))
        .await
        .map_err(|e| refused(api, &e))?;
    Ok(written(index))
}

/// `PUT`/`POST /v1/namespace`: creates or replaces the namespace in the
/// body.
///
/// # Errors
/// 400 for a body that is no namespace; 500 for an invalid one (Q81).
pub async fn upsert_any(State(api): State<Api>, body: Bytes) -> Result<Response, ApiError> {
    upsert(&api, None, &body).await
}

/// `PUT`/`POST /v1/namespace/:name`: as [`upsert_any`], for the namespace
/// the path names.
///
/// # Errors
/// As [`upsert_any`]; 400 when the body names another namespace.
pub async fn upsert_named(
    State(api): State<Api>,
    Path(name): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    upsert(&api, Some(&name), &body).await
}

/// `DELETE /v1/namespace/:name`: deletes the namespace unless it is
/// `default`, unknown or in use (Q82).
///
/// # Errors
/// 500 with the recorded texts.
pub async fn delete(
    State(api): State<Api>,
    Path(name): Path<String>,
) -> Result<Response, ApiError> {
    let (index, _) = api
        .log
        .write(Write::DeleteNamespace {
            name,
            region: api.region.clone(),
        })
        .await
        .map_err(|e| refused(&api, &e))?;
    Ok(written(index))
}
