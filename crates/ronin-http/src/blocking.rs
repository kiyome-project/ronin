//! Blocking queries (BQ-1…BQ-3, STS-3; public API docs "Blocking
//! Queries"; jobs HTTP API plan Q36–Q38).
//!
//! A state read runs through [`blocking`], a list through [`blocking_list`],
//! which gives a filter its turn each time it is evaluated ([`Listing`]).
//! Without an `index` (or with 0) it answers at once. Otherwise it answers as soon as its index (Q7) is
//! greater than `index`; until then it waits for a change to the tables it
//! reads ([`ronin_state::WatchSet`]) and reads again, at most until `wait`
//! (default [`DEFAULT_WAIT`], capped at [`MAX_WAIT`]) plus a jitter below
//! `wait/16` has passed on the API's clock. Then it answers what it reads,
//! which may carry the same index. A dropped request drops its watch.
//! `stale` changes nothing here: whether a read is answered by this server
//! or by the leader is decided before, in [`crate::forward`]. Every answer,
//! 200 or 404, carries `X-Nomad-LastContact`, the milliseconds since the
//! leader last contacted this server, `0` on the leader (Q51; raft safety
//! plan Q8).

use std::time::Duration;

use axum::extract::Query;
use axum::http::HeaderValue;
use axum::response::{IntoResponse, Response};
use kiyome_core::rng::below;
use ronin_state::{Snapshot, Table, WatchSet};
use serde::Deserialize;

use crate::Api;
use crate::listing::{ListQuery, Listing};
use crate::reads::read_index;
use crate::response::{ApiError, HEADER_INDEX};

/// The header with the milliseconds since the leader last contacted the
/// answering server (public API docs), on every state read.
pub const HEADER_LAST_CONTACT: &str = "x-nomad-lastcontact";

/// 400: `index` is not a number (provisional text).
pub const ERR_BAD_INDEX: &str = "invalid index";
/// 400: `wait` is not a duration (provisional text).
pub const ERR_BAD_WAIT: &str = "invalid wait";
/// How long a blocking query waits without `wait`.
pub const DEFAULT_WAIT: Duration = Duration::from_mins(5);
/// The longest a blocking query waits.
pub const MAX_WAIT: Duration = Duration::from_mins(10);

/// The blocking parameters of a state read.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct BlockingQuery {
    /// The index the client has seen.
    pub index: Option<String>,
    /// How long to wait at most, as a Go duration.
    pub wait: Option<String>,
    /// Whether any server may answer (accepted; one server answers).
    pub stale: Option<String>,
}

/// Whether the query of `path_and_query` carries an `index`, as the routes
/// read it: also one whose key is percent-encoded.
#[must_use]
pub fn has_index(path_and_query: &str) -> bool {
    let query = |uri| Query::<BlockingQuery>::try_from_uri(&uri).ok();
    let query = path_and_query.parse().ok().and_then(query);
    query.is_some_and(|q| q.index.is_some())
}

/// `s` as a Go duration ([`ronin_structs::duration::parse_go`]); a
/// negative wait is refused.
#[must_use]
pub fn parse_wait(s: &str) -> Option<Duration> {
    ronin_structs::duration::parse_go(s)
}

/// How long a read waits that may wait for `wait`: at most [`MAX_WAIT`], and a
/// jitter below a sixteenth of it.
#[must_use]
pub fn jittered(api: &Api, wait: Duration) -> Duration {
    let wait = wait.min(MAX_WAIT);
    let bound = u64::try_from(wait.as_nanos() / 16).unwrap_or(u64::MAX);
    wait + Duration::from_nanos(below(&*api.rng, bound).unwrap_or(0))
}

/// The client's index, 0 when there is none.
fn parse_index(index: Option<&str>) -> Result<u64, ApiError> {
    match index {
        None | Some("") => Ok(0),
        // Decimal digits only (`u64::from_str` would take a leading `+`).
        Some(i) => Some(i)
            .filter(|i| !i.starts_with('+'))
            .and_then(|i| i.parse().ok())
            .ok_or_else(|| ApiError::BadRequest(ERR_BAD_INDEX.to_owned())),
    }
}

/// Answers `read` over the state, blocking per `q` on `tables` (module
/// docs).
///
/// # Errors
/// [`ApiError::BadRequest`] for a malformed `index` or `wait`; whatever
/// `read` answers.
pub async fn blocking(
    api: &Api,
    q: &BlockingQuery,
    tables: &[Table],
    read: impl Fn(&Snapshot) -> Result<Response, ApiError> + Sync,
) -> Result<Response, ApiError> {
    blocking_list(api, q, &ListQuery::default(), tables, |state, _| {
        read(state)
    })
    .await
}

/// [`blocking`] for the list `l` asks for.
///
/// # Errors
/// As [`blocking`]; [`ApiError::BadRequest`] for a filter that takes too long
/// ([`ERR_FILTER_SLOW`](crate::listing::ERR_FILTER_SLOW)).
pub async fn blocking_list(
    api: &Api,
    q: &BlockingQuery,
    l: &ListQuery,
    tables: &[Table],
    read: impl Fn(&Snapshot, &Listing<'_>) -> Result<Response, ApiError> + Sync,
) -> Result<Response, ApiError> {
    blocking_object(api, q, l, tables, |_| None, read).await
}

/// [`blocking_list`] for a read of one object, which answers at `own`, the
/// index of that object, while there is one. A change of another object in its
/// tables neither takes a turn nor makes an answer.
///
/// # Errors
/// As [`blocking_list`].
pub async fn blocking_object(
    api: &Api,
    q: &BlockingQuery,
    l: &ListQuery,
    tables: &[Table],
    own: impl Fn(&Snapshot) -> Option<u64> + Sync,
    read: impl Fn(&Snapshot, &Listing<'_>) -> Result<Response, ApiError> + Sync,
) -> Result<Response, ApiError> {
    with_last_contact(api, block(api, q, l, tables, (&own, &read)).await)
}

/// The index of the object a read answers, if it is there.
type Own<'a> = dyn Fn(&Snapshot) -> Option<u64> + Sync + 'a;

/// A read of [`blocking_list`].
type Read<'a> = dyn Fn(&Snapshot, &Listing<'_>) -> Result<Response, ApiError> + Sync + 'a;

/// The answer of `read` on the state once `l` has its turn: no request holds a
/// state while it waits for one.
async fn answer(api: &Api, l: &ListQuery, read: &Read<'_>) -> Result<Response, ApiError> {
    let l = Listing::of(l, &api.answers).await?;
    l.run(|l| read(&api.reader().snapshot(), l))
}

/// [`HEADER_LAST_CONTACT`] of this server: the milliseconds since the
/// leader last contacted it, `0` on the leader (recorded, plan Q51).
#[must_use]
pub fn last_contact(api: &Api) -> HeaderValue {
    let millis = api.cluster.last_contact().as_millis();
    HeaderValue::from(u64::try_from(millis).unwrap_or(u64::MAX))
}

/// A read's answer, 200 or 404, with [`HEADER_LAST_CONTACT`]. Other errors
/// (a malformed query) are no read and stay as they are.
fn with_last_contact(api: &Api, answer: Result<Response, ApiError>) -> Result<Response, ApiError> {
    let mut response = match answer {
        Ok(response) => response,
        Err(e @ ApiError::NotFound { .. }) => e.into_response(),
        Err(e) => return Err(e),
    };
    response
        .headers_mut()
        .insert(HEADER_LAST_CONTACT, last_contact(api));
    Ok(response)
}

/// [`blocking`], once for every route.
async fn block(
    api: &Api,
    q: &BlockingQuery,
    l: &ListQuery,
    tables: &[Table],
    (own, read): (&Own<'_>, &Read<'_>),
) -> Result<Response, ApiError> {
    let seen = parse_index(q.index.as_deref())?;
    let wait = match q.wait.as_deref() {
        None => DEFAULT_WAIT,
        Some(w) => parse_wait(w).ok_or_else(|| ApiError::BadRequest(ERR_BAD_WAIT.to_owned()))?,
    };
    let reader = api.reader();
    if seen == 0 {
        return answer(api, l, read).await;
    }
    let state = reader.snapshot();
    let mut index = state.index();
    if let Some(answer) = answer_after(state, api, l, tables, seen, (own, read)).await {
        return answer;
    }
    let mut deadline = api.clock.sleep(jittered(api, wait));
    let mut set = WatchSet::new();
    for t in tables {
        set.table(*t);
    }
    loop {
        // Wake on a change after this snapshot: a spurious wakeup only
        // reads again.
        tokio::select! {
            () = reader.watch(&set, index) => {}
            () = &mut deadline => return answer(api, l, read).await,
        }
        let state = reader.snapshot();
        index = state.index();
        if let Some(answer) = answer_after(state, api, l, tables, seen, (own, read)).await {
            return answer;
        }
    }
}

/// The answer of `read` if `state` is news to a reader that saw `seen`: its
/// tables and the object it answers (`own`) moved past it and the answer's own
/// index did too, or a snapshot restore came after it, which may have taken any
/// table back to a lower index (final review of H16).
async fn answer_after(
    state: Snapshot,
    api: &Api,
    l: &ListQuery,
    tables: &[Table],
    seen: u64,
    (own, read): (&Own<'_>, &Read<'_>),
) -> Option<Result<Response, ApiError>> {
    let restored = state.restored_at() > seen;
    let moved = read_index(&state, tables) > seen && own(&state).is_none_or(|own| own > seen);
    drop(state);
    if !restored && !moved {
        return None;
    }
    let answer = answer(api, l, read).await;
    (restored || answers_after(&answer, seen)).then_some(answer)
}

/// Whether `answer` carries an index above `seen`: a read that answers at
/// its object's own index (a variable, a namespace) waits for that object,
/// not for any change of its table (final review of H14). An answer
/// without an index counts as new.
fn answers_after(answer: &Result<Response, ApiError>, seen: u64) -> bool {
    let index = match answer {
        Ok(response) => response
            .headers()
            .get(HEADER_INDEX)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<u64>().ok()),
        Err(ApiError::NotFound { index, .. }) => Some(*index),
        Err(_) => None,
    };
    index.is_none_or(|index| index > seen)
}
