//! The evaluation reads (public evaluations API docs; jobs HTTP API plan
//! Q12, Q14–Q16).
//!
//! An evaluation is found by ID in any namespace; the list filters by the
//! query namespace (`*` for all) and the ID prefix, by ID. With `related`,
//! an evaluation lists the ones linked to it through `PreviousEval`,
//! `NextEval` and `BlockedEval`, transitively (provisional).
//!
//! `DELETE /v1/evaluations` deletes evaluations by ID or by filter (public
//! evaluations API docs; recorded `system.toml`; plan Q128). Its checks
//! come in the recorded order: the body (read as Go's decoder reads it,
//! [`kiyome_http::gojson`]), then the broker, which must be paused through the
//! scheduler configuration's `PauseEvalBroker`, then each ID in turn. A
//! filter matches evaluations in every namespace and ignores paging
//! (provisional). One write deletes them; the leader drops them from the
//! broker and the blocked tracker. A delete by ID is all or nothing; a
//! delete by filter skips a match that vanished before the write, and
//! answers as matching none when all did (provisional). A delete by ID
//! moves the evaluations' index and refreshes its jobs' status; a delete
//! by filter takes an index of its own but moves no table index (observed
//! on the 2.0.7 reference, 2026-12-19 — `docs/protocol/http-api.md`
//! (`DELETE /v1/evaluations`)). The broker check runs here only, not again
//! in the write; for a filter also once its matches are found, which can take
//! [`FILTER_WAIT`](crate::listing::FILTER_WAIT).

use std::collections::BTreeSet;

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::response::Response;
use kiyome_http::gojson::{self, Node, check_scalar, fold_eq, string_array, value_unmarshal};
use ronin_server::commit::{CommitError, Write};
use ronin_server::log::LogError;
use ronin_server::runtime;
use ronin_state::Table;
use ronin_structs::filter;
use ronin_structs::filter::fields_of;
use ronin_structs::{AllocListStub, Evaluation, EvaluationStub};
use serde::{Deserialize, Serialize};

use crate::Api;
use crate::allocs::stub;
use crate::blocking::{BlockingQuery, blocking, blocking_list};
use crate::jobs::NAMESPACE_ANY;
use crate::listing::{
    ERR_BAD_FILTER, ListQuery, Turn, count_matching, index_key, json_list, list_page, parse,
    uuid_prefix,
};
use crate::query::{Query, Related, go_bool_param};
use crate::reads::read_index;
use crate::response::{ApiError, default_namespace, json_read, json_write, namespace};
use crate::writes::refused;

/// The query parameters of the evaluation reads.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct EvalQuery {
    /// The namespace; `default` when not given, `*` for every namespace.
    #[serde(default = "default_namespace", deserialize_with = "namespace")]
    pub namespace: String,
    /// Only evaluations whose ID starts with this.
    #[serde(default)]
    pub prefix: String,
    /// Whether an evaluation lists its related ones.
    #[serde(default, deserialize_with = "go_bool_param::<Related, _>")]
    pub related: bool,
}

/// The answer of `GET /v1/evaluations/count` (as recorded).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct EvalCount {
    /// How many evaluations.
    #[serde(rename = "Count")]
    pub count: u64,
    /// The read's index.
    #[serde(rename = "Index")]
    pub index: u64,
    /// Whether a leader is known.
    #[serde(rename = "KnownLeader")]
    pub known_leader: bool,
    /// Milliseconds since the leader was last heard of.
    #[serde(rename = "LastContact")]
    pub last_contact: i64,
    /// The next page's token.
    #[serde(rename = "NextToken")]
    pub next_token: String,
}

/// The stub of `eval`.
#[must_use]
pub fn eval_stub(eval: &Evaluation) -> EvaluationStub {
    EvaluationStub {
        blocked_eval: eval.blocked_eval.clone(),
        create_index: eval.create_index,
        create_time: eval.create_time,
        deployment_id: eval.deployment_id.clone(),
        id: eval.id.clone(),
        job_id: eval.job_id.clone(),
        modify_index: eval.modify_index,
        modify_time: eval.modify_time,
        namespace: eval.namespace.clone(),
        next_eval: eval.next_eval.clone(),
        node_id: eval.node_id.clone(),
        previous_eval: eval.previous_eval.clone(),
        priority: eval.priority,
        status: eval.status.clone(),
        status_description: eval.status_description.clone(),
        triggered_by: eval.triggered_by.clone(),
        r#type: eval.r#type.clone(),
        wait_until: eval.wait_until,
    }
}

/// The evaluations linked to `eval` through `PreviousEval`, `NextEval` and
/// `BlockedEval`, transitively, without `eval` itself, by ID (plan Q15).
#[must_use]
pub fn related(state: &ronin_state::State, eval: &Evaluation) -> Vec<EvaluationStub> {
    let mut seen: BTreeSet<String> = BTreeSet::from([eval.id.clone()]);
    let mut found: Vec<&Evaluation> = Vec::new();
    let mut next: Vec<&Evaluation> = vec![eval];
    while let Some(e) = next.pop() {
        for link in [&e.previous_eval, &e.next_eval, &e.blocked_eval] {
            if link.is_empty() || !seen.insert(link.clone()) {
                continue;
            }
            if let Some(linked) = state.eval(link) {
                found.push(linked);
                next.push(linked);
            }
        }
    }
    found.sort_by(|a, b| a.id.cmp(&b.id));
    found.into_iter().map(eval_stub).collect()
}

/// `GET /v1/evaluation/:eval_id`: the evaluation, with `related` its
/// related ones, at its own `ModifyIndex` (recorded `system.json`, step
/// `pv-eval-still`: read after a later delete moved the table, it answers
/// at its own). A missing one answers at the table's index.
///
/// # Errors
/// [`ApiError::NotFound`] when there is none with that ID.
pub async fn read(
    State(api): State<Api>,
    Path(eval_id): Path<String>,
    Query(q): Query<EvalQuery>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    if eval_id.is_empty() {
        return Err(ApiError::Refused(ERR_EVAL_ID_LENGTH.to_owned()));
    }
    blocking(&api, &b, &[Table::Evals], |state| {
        let index = read_index(state, &[Table::Evals]);
        let eval = state.eval(&eval_id).ok_or(ApiError::NotFound {
            what: "eval",
            index,
            known_leader: api.known_leader(),
        })?;
        let mut eval = eval.as_ref().clone();
        if q.related {
            let list = related(state, &eval);
            eval.related_evals = (!list.is_empty()).then_some(list);
        }
        Ok(json_read(eval.modify_index, api.known_leader(), &eval))
    })
    .await
}

/// `GET /v1/evaluation/:eval_id/allocations`: the evaluation's
/// allocations, as stubs without resources.
///
/// # Errors
/// [`ApiError::BadRequest`] for a malformed `index` or `wait` (plan Q36).
pub async fn allocations(
    State(api): State<Api>,
    Path(eval_id): Path<String>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking(&api, &b, &[Table::Allocs], |state| {
        let index = read_index(state, &[Table::Allocs]);
        let stubs: Vec<AllocListStub> = state
            .allocs_by_eval(&eval_id)
            .map(|a| stub(a, false))
            .collect();
        Ok(json_read(index, api.known_leader(), &stubs))
    })
    .await
}

/// 500: an evaluation read without an ID (recorded, plan Q65; other IDs
/// that are no UUID stay a 404).
pub const ERR_EVAL_ID_LENGTH: &str =
    "failed to lookup eval: eval lookup failed: index error: UUID must be 36 characters";

/// The lead of an evaluation prefix's error (recorded, plan Q63).
pub const PREFIX_LEAD: &str = "eval lookup failed: ";

/// The evaluations a list or count covers, by `(CreateIndex, ID)` (plan
/// Q62).
///
/// # Errors
/// [`ApiError::Refused`] for a malformed UUID prefix (plan Q63).
fn listed<'a>(
    state: &'a ronin_state::State,
    q: &'a EvalQuery,
) -> Result<Vec<&'a Evaluation>, ApiError> {
    let prefix = uuid_prefix(&q.prefix, PREFIX_LEAD)?;
    let mut evals: Vec<&Evaluation> = state
        .evals_by_prefix(&prefix)
        .filter(|e| q.namespace == NAMESPACE_ANY || e.namespace == q.namespace)
        .map(AsRef::as_ref)
        .collect();
    evals.sort_by(|a, b| (a.create_index, &a.id).cmp(&(b.create_index, &b.id)));
    Ok(evals)
}

/// `GET /v1/evaluations`: the evaluations of the namespace whose ID starts
/// with `prefix`.
///
/// # Errors
/// [`ApiError::BadRequest`] for a bad `filter` (plan Q33).
pub async fn list(
    State(api): State<Api>,
    Query(q): Query<EvalQuery>,
    Query(l): Query<ListQuery>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking_list(&api, &b, &l, &[Table::Evals], |state, l| {
        let index = read_index(state, &[Table::Evals]);
        let evals = listed(state, &q)?
            .into_iter()
            .map(|e| (index_key(e.create_index, &e.id), e))
            .collect();
        let (page, next) = list_page(evals, l, fields_of::<Evaluation>())?;
        json_list(index, api.known_leader(), &page, next.as_deref())
    })
    .await
}

/// `GET /v1/evaluations/count`: how many evaluations the list would hold.
///
/// It counts what `filter` matches and ignores the page.
///
/// # Errors
/// [`ApiError::BadRequest`] for a bad `filter` (plan Q33).
pub async fn count(
    State(api): State<Api>,
    Query(q): Query<EvalQuery>,
    Query(l): Query<ListQuery>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking_list(&api, &b, &l, &[Table::Evals], |state, l| {
        let index = read_index(state, &[Table::Evals]);
        let evals = listed(state, &q)?;
        let body = EvalCount {
            count: u64::try_from(count_matching(&evals, l, fields_of::<Evaluation>())?)
                .unwrap_or(u64::MAX),
            index,
            known_leader: api.known_leader(),
            ..EvalCount::default()
        };
        Ok(json_read(index, api.known_leader(), &body))
    })
    .await
}

/// 400: a delete body names neither IDs nor a filter (recorded).
pub const ERR_DELETE_NEITHER: &str = "evals must be deleted by either ID or filter";
/// 400: a delete body names both IDs and a filter (recorded).
pub const ERR_DELETE_BOTH: &str = "evals cannot be deleted by both ID and filter";
/// 500: a delete while the broker runs (recorded).
pub const ERR_BROKER_ENABLED: &str =
    "eval broker is enabled; eval broker must be paused to delete evals";
/// 500: a delete naming an evaluation that does not exist (recorded).
pub const ERR_DELETE_NOT_FOUND: &str = "eval not found";
/// The Go type a delete body decodes into, named in the error for a body
/// that is no object (observed on the 2.0.7 reference, 2026-12-19 —
/// `docs/protocol/http-api.md` (`DELETE /v1/evaluations`)).
pub const GO_DELETE_REQUEST: &str = "structs.EvalDeleteRequest";

/// The answer of `DELETE /v1/evaluations` (recorded).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct EvalsDeleted {
    /// How many evaluations were deleted.
    #[serde(rename = "Count")]
    pub count: usize,
    /// The delete's index; 0 when nothing was deleted.
    #[serde(rename = "Index")]
    pub index: u64,
}

/// A delete body: `EvalIDs` or `Filter` (public API docs); empty means
/// not given.
#[derive(Debug, Default)]
struct DeleteBody {
    ids: Vec<String>,
    filter: String,
}

/// Reads a delete body as Go's decoder reads it: field names without
/// case, a later duplicate replacing an earlier one, `null` an empty
/// value, other fields ignored.
fn delete_body(raw: &[u8]) -> Result<DeleteBody, String> {
    let members = match gojson::decode(raw)? {
        Node::Null => return Ok(DeleteBody::default()),
        Node::Object(members) => members,
        other => {
            return Err(value_unmarshal(other.kind(), GO_DELETE_REQUEST));
        }
    };
    let mut body = DeleteBody::default();
    for (key, node) in members {
        if fold_eq(&key, "EvalIDs") {
            // Observed: `{"EvalIDs":["a",2]}` answers `.EvalIDs.1`.
            body.ids = string_array(node, "EvalIDs")?;
        } else if fold_eq(&key, "Filter") {
            check_scalar(&node, "Filter", "string")?;
            if let Node::String(f) = node {
                body.filter = f;
            }
        }
    }
    Ok(body)
}

/// Checks the IDs in order against `state`: the first that is no UUID or
/// names no evaluation answers (recorded texts).
fn checked_ids(state: &ronin_state::State, ids: Vec<String>) -> Result<Vec<String>, ApiError> {
    for id in &ids {
        if id.len() != 36 {
            return Err(ApiError::Refused(ERR_EVAL_ID_LENGTH.to_owned()));
        }
        if state.eval(id).is_none() {
            return Err(ApiError::Refused(ERR_DELETE_NOT_FOUND.to_owned()));
        }
    }
    Ok(ids)
}

/// The IDs of the evaluations `source` matches, in every namespace, by
/// `(CreateIndex, ID)`, found in `turn`.
fn matched_ids(
    state: &ronin_state::State,
    source: &str,
    turn: &Turn,
) -> Result<Vec<String>, ApiError> {
    let bad = |e: filter::FilterError| ApiError::Refused(format!("{ERR_BAD_FILTER}: {e}"));
    let filter = parse(turn, source, bad)?;
    let mut evals: Vec<&Evaluation> = state.evals().map(AsRef::as_ref).collect();
    evals.sort_by(|a, b| (a.create_index, &a.id).cmp(&(b.create_index, &b.id)));
    let mut ids = Vec::new();
    for e in evals {
        let value = serde_json::to_value(e).map_err(|_| ApiError::Internal)?;
        if turn.matches(&filter, &value, bad)? {
            ids.push(e.id.clone());
        }
    }
    Ok(ids)
}

/// Fails unless the broker is paused in `state`.
fn broker_paused(state: &ronin_state::State) -> Result<(), ApiError> {
    if state
        .scheduler_config()
        .is_some_and(|c| c.pause_eval_broker)
    {
        Ok(())
    } else {
        Err(ApiError::Refused(ERR_BROKER_ENABLED.to_owned()))
    }
}

/// `DELETE /v1/evaluations`: deletes evaluations by ID or by filter
/// (module docs).
///
/// # Errors
/// [`ApiError::BadRequest`] for a body Go cannot decode or that names
/// neither or both, or for a filter that takes too long
/// ([`ERR_FILTER_SLOW`](crate::listing::ERR_FILTER_SLOW));
/// [`ApiError::Refused`] while the broker runs, for a bad or missing ID, for a
/// filter that does not parse, or when the log refuses the write.
pub async fn delete(State(api): State<Api>, body: Bytes) -> Result<Response, ApiError> {
    let request = delete_body(&body).map_err(ApiError::BadRequest)?;
    match (request.ids.is_empty(), request.filter.is_empty()) {
        (true, true) => return Err(ApiError::BadRequest(ERR_DELETE_NEITHER.to_owned())),
        (false, false) => return Err(ApiError::BadRequest(ERR_DELETE_BOTH.to_owned())),
        _ => {}
    }
    let state = api.reader().snapshot();
    broker_paused(&state)?;
    let by_filter = !request.filter.is_empty();
    let ids = if by_filter {
        // Not held during the wait; what matches after it is deleted.
        drop(state);
        let turn = Turn::take().await?;
        let state = api.reader().snapshot();
        let ids = runtime::blocking(|| matched_ids(&state, &request.filter, &turn))?;
        // The broker may have been resumed meanwhile.
        broker_paused(&api.reader().snapshot())?;
        ids
    } else {
        checked_ids(&state, request.ids)?
    };
    if ids.is_empty() {
        return Ok(json_write(0, &EvalsDeleted::default()));
    }
    let (index, applied) = api
        .log
        .write(Write::DeleteEvals { ids, by_filter })
        .await
        .map_err(|e| match e {
            // One deleted since the check above (a delete by ID only).
            LogError::Commit(CommitError::NotFound { .. }) => {
                ApiError::Refused(ERR_DELETE_NOT_FOUND.to_owned())
            }
            e => refused(&api, &e),
        })?;
    // A filter's matches that vanished since are skipped; when all did, it
    // answers as a filter matching none (provisional, plan Q128).
    if applied.removed_evals.is_empty() {
        return Ok(json_write(0, &EvalsDeleted::default()));
    }
    let body = EvalsDeleted {
        count: applied.removed_evals.len(),
        index,
    };
    Ok(json_write(index, &body))
}
