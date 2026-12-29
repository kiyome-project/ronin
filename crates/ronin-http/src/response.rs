//! Responses and request scope shared by the routes (`docs/protocol/
//! http-api.md`, "Observed conventions").

use axum::Json;
use axum::http::header::CONTENT_TYPE;
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use ronin_jobspec::validate::{self, Problem, invalid_type};
use ronin_scheduler::generic::Unsupported;
use serde::{Deserialize, Deserializer, Serialize};
use tokio::task::JoinError;

use crate::Api;
use crate::answers::Held;

/// The namespace a request without one works in.
pub const DEFAULT_NAMESPACE: &str = "default";

/// Whether a flag query parameter such as `pretty` is on: present, with
/// any value but exactly `0` (recorded, plan Q48).
#[must_use]
pub fn pretty_flag(value: Option<&str>) -> bool {
    value.is_some_and(|v| v != "0")
}

/// The index header of reads and writes.
pub const HEADER_INDEX: &str = "x-nomad-index";
/// The leader header of reads.
pub const HEADER_KNOWN_LEADER: &str = "x-nomad-knownleader";
/// The content type of errors.
pub const TEXT_PLAIN: &str = "text/plain; charset=utf-8";

/// A write's answer: 200, JSON, `X-Nomad-Index`.
pub fn json_write<T: Serialize>(index: u64, body: &T) -> Response {
    with_index(Json(body).into_response(), index)
}

/// A read's answer: as [`json_write`], with `X-Nomad-KnownLeader` saying
/// whether a leader is known.
///
/// # Errors
/// As [`Answers::json`](crate::answers::Answers::json).
pub fn json_read<T: Serialize>(api: &Api, index: u64, body: &T) -> Result<Response, ApiError> {
    let r = with_index(api.answers.json(body)?, index);
    Ok(with_leader(r, api.known_leader()))
}

/// [`json_read`] for a body that is JSON already.
#[must_use]
pub fn json_text(index: u64, known_leader: bool, json: Held) -> Response {
    with_leader(with_index(json.into_json(), index), known_leader)
}

/// `r` at the state index `index`.
pub(crate) fn with_index(mut r: Response, index: u64) -> Response {
    r.headers_mut()
        .insert(HEADER_INDEX, HeaderValue::from(index));
    r
}

pub(crate) fn with_leader(mut r: Response, known_leader: bool) -> Response {
    r.headers_mut()
        .insert(HEADER_KNOWN_LEADER, leader_header(known_leader));
    r
}

fn leader_header(known: bool) -> HeaderValue {
    HeaderValue::from_static(if known { "true" } else { "false" })
}

/// 500: work for the request failed off the async runtime (provisional
/// text).
pub const ERR_INTERNAL: &str = "internal error";

/// Why a request failed; its `Display` is the answer's body text (ARC-5).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ApiError {
    /// 400: the request is malformed.
    #[error("{0}")]
    BadRequest(String),
    /// 400: a filter names a field the listed type does not have; the
    /// selector by part (recorded `backlog` `filter-jobs-unknown`,
    /// `variables` `list-filter-*`; plan Q132).
    #[error("{}", unknown_filter_field(.0))]
    BadFilterField(Vec<String>),
    /// 404 `{what} not found`, at the state index `index`.
    #[error("{what} not found")]
    NotFound {
        /// What was looked for (`job`, `alloc`, …).
        what: &'static str,
        /// The state index of the read.
        index: u64,
        /// Whether a leader is known.
        known_leader: bool,
    },
    /// 500: the request failed validation; the problems in Go's
    /// multierror frame ([`validate::multierror`]).
    #[error("{}", validate::multierror(.0))]
    Invalid(Vec<Problem>),
    /// 500 with this text: the request was refused.
    #[error("{0}")]
    Refused(String),
    /// 429 with this text: the job has all the children it may have.
    #[error("{0}")]
    TooMany(String),
    /// 503 with this text: the server has too much to do; nothing was written.
    #[error("{0}")]
    Busy(&'static str),
    /// 500: the server failed to answer ([`ERR_INTERNAL`]).
    #[error("{ERR_INTERNAL}")]
    Internal,
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, index) = match &self {
            Self::BadRequest(_) | Self::BadFilterField(_) => (StatusCode::BAD_REQUEST, None),
            Self::NotFound {
                index,
                known_leader,
                ..
            } => (StatusCode::NOT_FOUND, Some((*index, *known_leader))),
            Self::TooMany(_) => (StatusCode::TOO_MANY_REQUESTS, None),
            Self::Busy(_) => (StatusCode::SERVICE_UNAVAILABLE, None),
            Self::Invalid(_) | Self::Refused(_) | Self::Internal => {
                (StatusCode::INTERNAL_SERVER_ERROR, None)
            }
        };
        let mut r = (status, self.to_string()).into_response();
        let headers = r.headers_mut();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static(TEXT_PLAIN));
        if let Some((index, known_leader)) = index {
            headers.insert(HEADER_INDEX, HeaderValue::from(index));
            headers.insert(HEADER_KNOWN_LEADER, leader_header(known_leader));
        }
        r
    }
}

/// Blocking work that did not finish (it panicked or was cancelled).
impl From<JoinError> for ApiError {
    fn from(_: JoinError) -> Self {
        Self::Internal
    }
}

/// A job type no scheduler runs fails validation, as [`invalid_type`]; a plan
/// of more steps than an evaluation may take is refused.
impl From<Unsupported> for ApiError {
    fn from(u: Unsupported) -> Self {
        match u {
            Unsupported::JobType(kind) => Self::Invalid(vec![invalid_type(&kind)]),
            why @ Unsupported::TooMuchWork { .. } => Self::BadRequest(why.to_string()),
        }
    }
}

/// The reference's text for a filter whose `selector` starts with an
/// unknown field: go-bexpr finds no struct field of that name (recorded
/// `backlog` `filter-jobs-unknown`; the path of a nested selector as the
/// variables list answers it, `variables` `list-filter-*`).
#[must_use]
pub fn unknown_filter_field(selector: &[String]) -> String {
    let first = selector.first().map_or("", String::as_str);
    format!(
        "failed to read result page: error finding value in datum: /{} at part 0: couldn't find key: struct field with name \"{first}\"",
        selector.join("/")
    )
}

/// The `region` and `namespace` query parameters.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Scope {
    /// The region asked for, if any.
    pub region: Option<String>,
    /// The namespace; `default` when not given.
    #[serde(default = "default_namespace", deserialize_with = "namespace")]
    pub namespace: String,
}

/// The namespace when the query names none.
pub(crate) fn default_namespace() -> String {
    DEFAULT_NAMESPACE.to_owned()
}

/// A `namespace` query value; an empty one is the default namespace.
///
/// # Errors
/// When the value is no string.
pub(crate) fn namespace<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    let ns = String::deserialize(d)?;
    Ok(if ns.is_empty() {
        default_namespace()
    } else {
        ns
    })
}
