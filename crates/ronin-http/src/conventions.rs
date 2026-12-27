//! Conventions every route shares, as the 2.0.7 reference answers them
//! (recorded scenario `conventions.toml`; jobs HTTP API plan H10, Q48–Q54).
//!
//! Outermost first: [`compress`] gzips or deflates what the client accepts
//! and marks every answer `Vary: Accept-Encoding`; [`protocol_and_methods`],
//! on matched paths only, names the HTTP version in `X-Nomad-Protocol` and
//! refuses `HEAD` and any method the path does not take with
//! [`INVALID_METHOD`] (an unknown path is axum's empty 404 without it, and
//! [`bare_method_not_allowed`] does not name the version either);
//! [`pretty`] formats a JSON body with a 4-space indent and a trailing
//! newline, keeping its key order. The middlewares buffer whole bodies.
//! Formatting and compressing run on tokio's blocking pool, so a large
//! answer does not hold up an async worker. What they make of a charged answer
//! is charged too ([`crate::answers`]). The event
//! stream (API-007) streams, so it sits outside them all and applies
//! [`compress_answer`] and [`protocol_value`] to its errors only
//! (`crate::events`).

use axum::body::{Body, Bytes, to_bytes};
use axum::extract::{Request, State};
use axum::http::header::{
    ACCEPT_ENCODING, ALLOW, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE, LOCATION, VARY,
};
use axum::http::response::Parts;
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Version};
use axum::middleware::Next;
use axum::response::{IntoResponse as _, Response};
use kiyome_http::{Coding, indent, negotiate};
use serde::de::IgnoredAny;

use crate::Api;
use crate::answers::{Answers, Charged, Held};
use crate::response::{TEXT_PLAIN, pretty_flag};

/// The value of the query parameter `key` in `query`: `Some("")` for a bare
/// key, `None` when it is absent.
#[must_use]
pub fn query_value<'a>(query: Option<&'a str>, key: &str) -> Option<&'a str> {
    query?
        .split('&')
        .map(|pair| pair.split_once('=').unwrap_or((pair, "")))
        .find(|(k, _)| *k == key)
        .map(|(_, v)| v)
}

/// Formats a JSON answer when the request asks for `pretty` (Q48, Q49).
///
/// One that would get larger than 1 MiB and 16 times its length is sent as it
/// is (ronin's own limit): the spaces before each line grow with the depth. So
/// is a charged one whose longer form has no room ([`crate::answers`]).
pub async fn pretty(State(api): State<Api>, request: Request, next: Next) -> Response {
    let wanted = pretty_flag(query_value(request.uri().query(), "pretty"));
    let response = next.run(request).await;
    let json = response
        .headers()
        .get(CONTENT_TYPE)
        .is_some_and(|t| t.as_bytes().starts_with(b"application/json"));
    if !wanted || !json {
        return response;
    }
    let (mut parts, body) = response.into_parts();
    // Answers are built in memory, so reading them back cannot fail.
    let bytes = to_bytes(body, usize::MAX).await.unwrap_or_default();
    let charge = charged(&parts).then_some(api.answers);
    let body = off_worker(move || {
        if serde_json::from_slice::<IgnoredAny>(&bytes).is_err() {
            return bytes;
        }
        let most = bytes.len().saturating_mul(16).max(1 << 20);
        match charge {
            None => indent(&bytes, most).map(Held::from),
            Some(answers) => answers.indented(&bytes, most),
        }
        .map_or(bytes, Bytes::from_owner)
    })
    .await;
    parts.headers.remove(CONTENT_LENGTH);
    Response::from_parts(parts, Body::from(body))
}

/// Whether the body of these is charged ([`crate::answers`]).
fn charged(parts: &Parts) -> bool {
    parts.extensions.get::<Charged>().is_some()
}

/// Runs `work` on tokio's blocking pool, so a large body does not hold up
/// an async worker. `work` does not panic, so it only fails to finish when
/// the runtime shuts down; the answer is then `T`'s default (empty), which
/// no client is left to read.
async fn off_worker<T: Default + Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    tokio::task::spawn_blocking(work).await.unwrap_or_default()
}

/// The coding the request's `Accept-Encoding` values ask for (Q50).
#[must_use]
pub fn accepted_coding(headers: &HeaderMap) -> Option<Coding> {
    let accept = headers
        .get_all(ACCEPT_ENCODING)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .collect::<Vec<_>>()
        .join(",");
    negotiate(&accept)
}

/// Compresses every answer the request accepts compressed, and marks every
/// answer `Vary: Accept-Encoding` (Q50).
pub async fn compress(State(api): State<Api>, request: Request, next: Next) -> Response {
    let coding = accepted_coding(request.headers());
    let response = next.run(request).await;
    compress_answer(&api.answers, coding, response).await
}

/// `response` marked `Vary: Accept-Encoding` and, with a `coding`,
/// compressed in full (what [`compress`] does to every answer). A charged one
/// is charged anew, and refused if others took its room meanwhile.
pub async fn compress_answer(
    answers: &Answers,
    coding: Option<Coding>,
    mut response: Response,
) -> Response {
    // An answer that names its own `Vary` keeps it (variables answers,
    // docs/protocol/http-api.md, Variables, `Vary`).
    response
        .headers_mut()
        .entry(VARY)
        .or_insert(HeaderValue::from_static("Accept-Encoding"));
    let Some(coding) = coding else {
        return response;
    };
    let (mut parts, body) = response.into_parts();
    // Answers are built in memory, so reading them back cannot fail.
    let bytes = to_bytes(body, usize::MAX).await.unwrap_or_default();
    // Writing to memory does not fail.
    let body = off_worker(move || coding.encode(&bytes).unwrap_or_default()).await;
    let body = if charged(&parts) {
        match answers.hold(body) {
            Ok(body) => body,
            Err(e) => {
                let vary = parts.headers.remove(VARY);
                let mut refused = e.into_response();
                refused.headers_mut().extend(vary.map(|v| (VARY, v)));
                return refused;
            }
        }
    } else {
        Held::from(body)
    };
    parts.headers.remove(CONTENT_LENGTH);
    // A gzipped snapshot loses its type (recorded `save-gzip`, plan Q100).
    if parts
        .headers
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        == Some(crate::snapshot::SNAPSHOT_TYPE)
    {
        parts.headers.remove(CONTENT_TYPE);
    }
    parts
        .headers
        .insert(CONTENT_ENCODING, HeaderValue::from_static(coding.name()));
    Response::from_parts(parts, Body::from(Bytes::from_owner(body)))
}

/// The header naming the request's HTTP version on every answer (Q53).
pub const HEADER_PROTOCOL: &str = "x-nomad-protocol";

/// The answer to a bare path prefix (`/v1/job`): 307 to the prefix with
/// `/`, the query kept. `GET` and `HEAD` carry Go's link text as
/// `text/html`, other methods nothing (recorded steps `redirect-*`, plan
/// Q65). It runs outside the route layer: no `X-Nomad-Protocol`.
pub async fn redirect(request: Request) -> Response {
    let uri = request.uri();
    let location = match uri.query() {
        Some(query) => format!("{}/?{query}", uri.path()),
        None => format!("{}/", uri.path()),
    };
    redirect_to(request.method(), &location)
}

/// A 307 to `location` as Go's mux sends it: `GET` and `HEAD` carry the
/// link text as `text/html`, other methods nothing (recorded steps
/// `redirect-*`, `path-double-slash`).
pub fn redirect_to(method: &Method, location: &str) -> Response {
    let link = matches!(*method, Method::GET | Method::HEAD);
    let mut response = if link {
        Response::new(Body::from(format!(
            "<a href=\"{}\">Temporary Redirect</a>.\n\n",
            html_escaped(location)
        )))
    } else {
        Response::new(Body::empty())
    };
    *response.status_mut() = StatusCode::TEMPORARY_REDIRECT;
    if link {
        response.headers_mut().insert(
            CONTENT_TYPE,
            HeaderValue::from_static("text/html; charset=utf-8"),
        );
    }
    // A request path and query are visible ASCII, so a valid header value.
    response.headers_mut().extend(
        HeaderValue::from_str(location)
            .ok()
            .map(|value| (LOCATION, value)),
    );
    response
}

/// `text` with `&`, `<`, `>`, `"` and `'` escaped as Go's HTML escaping
/// does.
#[must_use]
pub fn html_escaped(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&#34;"),
            '\'' => out.push_str("&#39;"),
            c => out.push(c),
        }
    }
    out
}

/// Takes away the `Allow` header axum puts on a 405: the reference
/// answers without one (recorded steps `options-jobs`, `method-refused*`).
pub async fn without_allow(request: Request, next: Next) -> Response {
    let mut response = next.run(request).await;
    response.headers_mut().remove(ALLOW);
    response
}

/// The text of a refused method's 405 (recorded).
pub const INVALID_METHOD: &str = "Invalid method";

/// The recorded 405: text/plain [`INVALID_METHOD`], no `Allow`.
#[must_use]
pub fn invalid_method() -> Response {
    let mut refused = Response::new(Body::from(INVALID_METHOD));
    *refused.status_mut() = StatusCode::METHOD_NOT_ALLOWED;
    refused
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static(TEXT_PLAIN));
    refused
}

/// The 404 `Invalid method` some operator routes answer for a method
/// they do not take, where others answer the 405 (recorded `peer-get`,
/// `autopilot-post`, `autopilot-delete`; plan Q103, Q104).
pub async fn invalid_method_not_found() -> Response {
    let mut refused = invalid_method();
    *refused.status_mut() = StatusCode::NOT_FOUND;
    refused
}

/// The bare 405 with an empty body some operator routes answer (recorded
/// `raft-configuration-put`; plan Q103).
pub async fn bare_method_not_allowed() -> Response {
    let mut refused = Response::new(Body::empty());
    *refused.status_mut() = StatusCode::METHOD_NOT_ALLOWED;
    refused.extensions_mut().insert(Deliberate);
    refused
}

/// Marks a 405 a handler answers on purpose, which
/// [`protocol_and_methods`] keeps as it is.
#[derive(Debug, Clone, Copy)]
struct Deliberate;

/// The [`HEADER_PROTOCOL`] value naming `version` (`HTTP/1.1`).
#[must_use]
pub fn protocol_value(version: Version) -> HeaderValue {
    HeaderValue::from_str(&format!("{version:?}"))
        .unwrap_or_else(|_| HeaderValue::from_static("HTTP/1.1"))
}

/// On a matched path (a route layer): adds [`HEADER_PROTOCOL`] to every
/// answer but [`bare_method_not_allowed`], and refuses `HEAD` (which axum
/// would answer from `GET`) and every method the path does not take with
/// [`invalid_method`] (Q53, Q54; recorded steps `head-*`, `options-jobs`,
/// `method-refused*`). hyper drops a HEAD answer's body and keeps its
/// length. A refused method keeps the `Vary` lines the path's own layers set
/// (the variables routes' `Origin`, recorded `list-delete`).
pub async fn protocol_and_methods(request: Request, next: Next) -> Response {
    let protocol = protocol_value(request.version());
    let mut response = if request.method() == Method::HEAD {
        invalid_method()
    } else {
        let response = next.run(request).await;
        if response.status() == StatusCode::METHOD_NOT_ALLOWED
            && response.extensions().get::<Deliberate>().is_none()
        {
            let mut refused = invalid_method();
            for vary in response.headers().get_all(VARY) {
                refused.headers_mut().append(VARY, vary.clone());
            }
            refused
        } else {
            response
        }
    };
    // The bare 405 does not name it (recorded `noleader-raft-configuration-put`).
    if response.extensions().get::<Deliberate>().is_none() {
        response.headers_mut().insert(HEADER_PROTOCOL, protocol);
    }
    response
}
