//! Forwarding to the leader (WIRE-004, API-003; raft operations plan Q3,
//! Q4; raft safety plan Q7, Q10).
//!
//! On a server that does not lead, [`forward`] hands a request to the
//! leader through the [`Forwarder`] when all of these hold:
//!
//! - a route takes its path and method: [`forward`] sits on the routes, so
//!   an unknown path, a refused method and the redirect of a bare prefix
//!   (`/v1/job`) are answered here and at once (recorded:
//!   `fixtures/api/probes/no-leader-paths.json`). The 307 for a `//` in a
//!   variable's path (`/v1/var/a//b`) is a handler's answer, so that request
//!   is forwarded and needs a leader;
//! - it is no stale read: a `GET` or `HEAD` with `stale` present and no Go
//!   false (`?stale` alone is a stale read); a stale write is forwarded;
//! - it is none of `/v1/agent/*`, `/v1/status/*`, `/v1/event/stream`,
//!   `/v1/operator/snapshot`, `/v1/metrics` and `/v1/regions`, which this
//!   server answers itself;
//! - it was not forwarded already: the leader marks what it answers for a
//!   follower with [`Forwarded`], which no client can send.
//!
//! Such a request, also one that was forwarded already, and
//! `/v1/status/leader` and `/v1/status/peers`, wait up to [`LEADER_WAIT`]
//! for a leader when none is known; without one they are the 500 `No cluster
//! leader` with none of the read headers (recorded:
//! `fixtures/api/probes/no-leader.json`). So do a restore and a save that is
//! not stale (`snapshot-followers.json`); what this server then needs of its
//! leader, [`snapshot`](crate::snapshot) asks for. A leader that lost its majority is
//! none (`lost-quorum.json`; raft safety plan Q7). A server without a
//! forwarder (the dev agent, its own leader) never waits.
//!
//! The leader answers it with [`Local::answer`]. The request travels
//! without `Host`, `Connection` and `Accept-Encoding`, the answer comes
//! back whole and passes this server's own conventions, which compress it as
//! the client asks. Header values that are no UTF-8 are dropped on the way.
//! A request or an answer over [`MAX_VALUE`] is the 500 [`ERR_TOO_LARGE`].
//!
//! An answer is charged to one budget at a time on each server
//! ([`crate::answers`]): on the leader to its answers until it is copied into
//! the reply, then to its replies until the session has written it; on the
//! follower to its answers once the reply is there. What is on its way counts on
//! the leader alone, so that bounds what a follower receives at once too.

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse as _, Response};
use ronin_rpc::{ERR_TOO_LARGE, HttpRequest, HttpResponse, MAX_VALUE};
use tower::ServiceExt as _;

use crate::answers::{Answers, Held};
use crate::conventions::query_value;
use crate::job_routes::ERR_NO_LEADER;
use crate::query::go_bool;
use crate::response::ApiError;
use crate::{Api, router};

/// Marks a request the leader answers for a follower: it is never
/// forwarded again. Only [`Local::answer`] inserts it; a client cannot.
#[derive(Debug, Clone, Copy)]
pub struct Forwarded;

pub use ronin_server::raft::log::LEADER_WAIT;

/// A forwarded request to a path each server answers itself (provisional).
pub const ERR_NOT_FORWARDED: &str = "this path is answered by each server, not forwarded";

/// Saves and restores (module docs).
const SNAPSHOT_PATH: &str = "/v1/operator/snapshot";

/// The paths this server answers itself.
const LOCAL: [&str; 4] = [
    "/v1/event/stream",
    SNAPSHOT_PATH,
    "/v1/metrics",
    "/v1/regions",
];
/// The prefixes of the paths this server answers itself.
const LOCAL_PREFIXES: [&str; 2] = ["/v1/agent/", "/v1/status/"];

/// How often a request waiting for a leader looks for one, and one waiting for
/// this server's state at that.
pub(crate) const LEADER_POLL: std::time::Duration = std::time::Duration::from_millis(50);

/// The paths this server answers itself that still wait for a leader, `stale`
/// or not (recorded `noleader-status`).
const LEADER_PATHS: [&str; 2] = ["/v1/status/leader", "/v1/status/peers"];

/// Whether each server answers `path` itself: it is outside `/v1/` or one
/// of [`LOCAL`] and [`LOCAL_PREFIXES`].
pub(crate) fn local_only(path: &str) -> bool {
    !path.starts_with("/v1/")
        || LOCAL.contains(&path)
        || LOCAL_PREFIXES.iter().any(|p| path.starts_with(p))
}

/// Whether a request of `method` with `query` is a stale read (module docs).
pub(crate) fn stale_read(method: &Method, query: Option<&str>) -> bool {
    matches!(*method, Method::GET | Method::HEAD)
        && query_value(query, "stale")
            .is_some_and(|v| v.is_empty() || !matches!(go_bool("stale", v), Ok(false)))
}

/// Whether a leader is known, waiting up to [`LEADER_WAIT`] for one. No
/// write has started while it waits: a client gone may drop it.
async fn leader_known(api: &Api) -> bool {
    let known = async {
        while !api.known_leader() {
            tokio::time::sleep(LEADER_POLL).await;
        }
    };
    tokio::time::timeout(LEADER_WAIT, known).await.is_ok()
}

/// Hands a request to the leader when this server does not lead, and
/// answers `No cluster leader` when there is none (module docs); every
/// other request goes on to the routes.
pub async fn forward(State(api): State<Api>, request: Request, next: Next) -> Response {
    let Some(forwarder) = &api.forwarder else {
        return next.run(request).await;
    };
    let path = request.uri().path();
    let stale = stale_read(request.method(), request.uri().query());
    let needs_leader = !local_only(path) && !stale;
    let waits = LEADER_PATHS.contains(&path) || path == SNAPSHOT_PATH && !stale;
    if !needs_leader && !waits {
        return next.run(request).await;
    }
    if !leader_known(&api).await {
        return ApiError::Refused(ERR_NO_LEADER.to_owned()).into_response();
    }
    let marked = request.extensions().get::<Forwarded>().is_some();
    if !needs_leader || marked || forwarder.leader().is_none() {
        return next.run(request).await;
    }
    let read = !may_write(&request);
    let answer = match outgoing(request).await {
        Some(req) => forwarder.forward(req).await.and_then(|r| {
            (r.body.len() <= MAX_VALUE)
                .then_some(r)
                .ok_or_else(|| ERR_TOO_LARGE.to_owned())
        }),
        None => Err(ERR_TOO_LARGE.to_owned()),
    };
    let answer = answer.map_err(ApiError::Refused);
    let answer = answer.and_then(|a| incoming(a, read.then_some(&api.answers)));
    answer.unwrap_or_else(ApiError::into_response)
}

/// Whether `request` may write: every one but the reads and the `PUT`s and
/// `POST`s that only ask. `/v1/job/plan` is the job `plan` itself.
fn may_write(request: &Request) -> bool {
    let path = request.uri().path();
    match *request.method() {
        Method::GET | Method::HEAD => false,
        Method::PUT | Method::POST => {
            let planned = path.strip_prefix("/v1/job/").unwrap_or_default();
            let asks = ["/v1/search", "/v1/search/fuzzy", "/v1/validate/job"].contains(&path)
                || planned
                    .strip_suffix("/plan")
                    .is_some_and(|id| !id.is_empty());
            !asks
        }
        _ => true,
    }
}

/// `request` as it is forwarded; `None` when its body is over
/// [`MAX_VALUE`] (or the client went away while it was read).
async fn outgoing(request: Request) -> Option<HttpRequest> {
    let (parts, body) = request.into_parts();
    let body = to_bytes(body, MAX_VALUE).await.ok()?;
    let mut headers = pairs(&parts.headers);
    headers.retain(|(k, _)| !["host", "connection", "accept-encoding"].contains(&k.as_str()));
    Some(HttpRequest {
        method: parts.method.to_string(),
        path_and_query: parts
            .uri
            .path_and_query()
            .map(ToString::to_string)
            .unwrap_or_default(),
        headers,
        body: body.to_vec(),
        // The forwarder names the leader.
        ..HttpRequest::default()
    })
}

/// The leader's answer as this server's response, charged to `answers`.
///
/// # Errors
/// As [`Answers::hold`].
fn incoming(answer: HttpResponse, answers: Option<&Answers>) -> Result<Response, ApiError> {
    let body = match answers {
        Some(answers) => answers.hold(answer.body)?,
        None => Held::from(answer.body),
    };
    let mut response = body.into_response();
    *response.status_mut() =
        StatusCode::from_u16(answer.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    response
        .headers_mut()
        .extend(answer.headers.into_iter().filter_map(|(k, v)| {
            Some((
                HeaderName::try_from(k).ok()?,
                HeaderValue::try_from(v).ok()?,
            ))
        }));
    Ok(response)
}

/// `headers` as name and value pairs, in order; values that are no UTF-8
/// are left out.
fn pairs(headers: &HeaderMap) -> Vec<(String, String)> {
    headers
        .iter()
        .filter_map(|(k, v)| Some((k.as_str().to_owned(), v.to_str().ok()?.to_owned())))
        .collect()
}

/// The leader's routes, answering forwarded requests.
#[derive(Debug, Clone)]
pub struct Local(Router);

impl Local {
    /// The routes over `api`.
    #[must_use]
    pub fn new(api: Api) -> Self {
        Self(router(api))
    }

    /// The routes' answer to `req`, which is marked forwarded so that it is
    /// never forwarded again. A request that is no HTTP request, or that
    /// names a path each server answers itself, is a 400 (an event stream
    /// would never end); an answer over [`MAX_VALUE`] is the 500
    /// [`ERR_TOO_LARGE`], read no further than that.
    pub async fn answer(self, req: HttpRequest) -> HttpResponse {
        let builder = axum::http::Request::builder()
            .method(req.method.as_str())
            .uri(req.path_and_query);
        let built = req
            .headers
            .iter()
            .fold(builder, |b, (k, v)| b.header(k, v))
            .body(Body::from(req.body));
        let mut request = match built {
            Ok(request) if local_only(request.uri().path()) => {
                return plain(400, ERR_NOT_FORWARDED);
            }
            Ok(request) => request,
            Err(e) => return plain(400, &e.to_string()),
        };
        request.extensions_mut().insert(Forwarded);
        let Ok(response) = self.0.oneshot(request).await;
        let (parts, body) = response.into_parts();
        let Ok(body) = to_bytes(body, MAX_VALUE).await else {
            return plain(500, ERR_TOO_LARGE);
        };
        HttpResponse {
            status: parts.status.as_u16(),
            headers: pairs(&parts.headers),
            body: body.to_vec(),
        }
    }
}

/// An answer of `status` with the text `body`.
fn plain(status: u16, body: &str) -> HttpResponse {
    HttpResponse {
        status,
        headers: Vec::new(),
        body: body.as_bytes().to_vec(),
    }
}
