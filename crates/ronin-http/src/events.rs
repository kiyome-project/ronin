//! `GET /v1/event/stream` (API-007; public API docs
//! <https://developer.hashicorp.com/nomad/api-docs/events>; recorded
//! scenario `events.toml`; jobs HTTP API plan H18, Q111, Q115, Q116).
//!
//! A newline-delimited JSON stream: `{}` at once, then the frames of the
//! log's [`EventBroker`] that the [`EventFilter`] selects, each on its own
//! line, and a `{}` heartbeat every [`HEARTBEAT`] from the opening. The
//! answer is `200` with `Content-Type: application/json`,
//! `Cache-Control: no-cache` and `Vary: Accept-Encoding`, and neither
//! compressed nor formatted (Q111): the route sits outside the `pretty` and
//! `compress` layers, which buffer whole bodies. Its errors and refused
//! methods do follow the shared conventions (observed): compressed when
//! asked, with `X-Nomad-Protocol`.
//!
//! The stream holds the [`Subscription`]: when the client hangs up, hyper
//! drops the body, and with it the subscription. Frames are encoded here,
//! per subscriber, outside every lock.

use std::convert::Infallible;
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::extract::{Query, State};
use axum::http::header::{CACHE_CONTROL, CONTENT_TYPE, VARY};
use axum::http::{HeaderMap, HeaderValue, Method, Uri, Version};
use axum::response::{IntoResponse as _, Response};
use futures_util::StreamExt as _;
use ronin_server::events::{EventBroker, Frame, Subscription};
use tokio::time::{Instant, Interval, MissedTickBehavior};

use crate::Api;
use crate::conventions::{
    HEADER_PROTOCOL, accepted_coding, compress_answer, invalid_method, protocol_value,
};
use crate::response::{ApiError, DEFAULT_NAMESPACE};

/// How often a heartbeat `{}` is sent, counted from the opening (Q111).
pub const HEARTBEAT: Duration = Duration::from_secs(30);

/// The 400 for a `topic` with two colons; `: <topic>` follows (recorded
/// `topic-two-colons`).
pub const ERR_TOPIC: &str =
    "Invalid topic query: error parsing topics: Invalid key value pair for topic, topic";

/// The start of every `index` 400 (recorded `index-not-a-number`).
pub const ERR_INDEX: &str = "Unable to parse index";

/// The 400 for a negative `index` (Q115, provisional: the reference sends
/// a broken answer).
pub const ERR_INDEX_NEGATIVE: &str = "Unable to parse index: must not be negative";

/// The 500 of a log without an event broker (Q116, provisional).
pub const ERR_NO_BROKER: &str = "event broker is not enabled";

/// A heartbeat line, also the stream's first line.
const fn heartbeat() -> Bytes {
    Bytes::from_static(b"{}\n")
}

/// Matches every topic, key or namespace.
const ALL: &str = "*";

/// Which events a stream sends: the `topic` and `namespace` parameters
/// (Q115).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventFilter {
    /// `(topic, key)` pairs, any of which selects an event; `*` matches
    /// all. No `topic` parameter is `[("*", "*")]`.
    topics: Vec<(String, String)>,
    /// The namespace, or `*`.
    namespace: String,
}

impl EventFilter {
    /// The start index and the filter of the query `params`: the first
    /// `index` (absent or empty: 0) and `namespace` (absent or empty:
    /// `default`) decide; every `topic` adds a `Topic` or `Topic:Key`.
    /// The index is read before the topics.
    ///
    /// # Errors
    /// 400 for an `index` Go's `strconv.Atoi` refuses ([`ERR_INDEX`]), a
    /// negative one ([`ERR_INDEX_NEGATIVE`]) or a topic with two colons or
    /// more ([`ERR_TOPIC`]).
    pub fn parse(params: &[(String, String)]) -> Result<(u64, Self), ApiError> {
        let first = |key: &str| {
            params
                .iter()
                .find(|(k, _)| k == key)
                .map(|(_, v)| v.as_str())
                .filter(|v| !v.is_empty())
        };
        let index = match first("index") {
            None => 0,
            Some(text) => {
                let n =
                    atoi(text).map_err(|e| ApiError::BadRequest(format!("{ERR_INDEX}: {e}")))?;
                u64::try_from(n).map_err(|_| ApiError::BadRequest(ERR_INDEX_NEGATIVE.into()))?
            }
        };
        let mut topics = params
            .iter()
            .filter(|(k, _)| k == "topic")
            .map(|(_, t)| topic(t))
            .collect::<Result<Vec<_>, _>>()?;
        if topics.is_empty() {
            topics.push((ALL.into(), ALL.into()));
        }
        let namespace = first("namespace").unwrap_or(DEFAULT_NAMESPACE).to_owned();
        Ok((index, Self { topics, namespace }))
    }

    /// The events of `frame` the filter selects, `None` when there are
    /// none. An event passes when its namespace is `""` (nodes, pools) or
    /// the filter's, or the filter's is `*`, and a topic pair matches its
    /// `Topic` and its `Key` or one of its `FilterKeys`.
    #[must_use]
    pub fn select(&self, frame: &Frame) -> Option<Frame> {
        let events: Vec<_> = frame
            .events
            .iter()
            .filter(|e| {
                (e.namespace.is_empty() || self.namespace == ALL || e.namespace == self.namespace)
                    && self.topics.iter().any(|(topic, key)| {
                        (topic == ALL || topic == e.topic)
                            && (key == ALL
                                || *key == e.key
                                || e.filter_keys.iter().flatten().any(|k| k == key))
                    })
            })
            .cloned()
            .collect();
        (!events.is_empty()).then(|| Frame {
            index: frame.index,
            events,
        })
    }
}

/// A `topic` value: `Topic` (every key) or `Topic:Key`.
fn topic(value: &str) -> Result<(String, String), ApiError> {
    let mut parts = value.split(':');
    match (parts.next(), parts.next(), parts.next()) {
        (Some(topic), None, _) => Ok((topic.into(), ALL.into())),
        (Some(topic), Some(key), None) => Ok((topic.into(), key.into())),
        _ => Err(ApiError::BadRequest(format!("{ERR_TOPIC}: {value}"))),
    }
}

/// `s` as Go's `strconv.Atoi` reads it on 64-bit: an optional sign, then
/// decimal digits, within `i64` (Q115).
///
/// # Errors
/// Go's text, `strconv.Atoi: parsing "<s>": invalid syntax` or `…: value
/// out of range`. As observed, the digits are read as a `u64` first: past
/// `u64` they are out of range even when a bad character follows; past
/// `i64` only once every character is a digit.
fn atoi(s: &str) -> Result<i64, String> {
    let fail = |reason: &str| {
        format!(
            "strconv.Atoi: parsing {}: {reason}",
            ronin_structs::go::quote(s)
        )
    };
    let (negative, digits) = match s.as_bytes().first() {
        Some(b'-') => (true, s.get(1..).unwrap_or_default()),
        Some(b'+') => (false, s.get(1..).unwrap_or_default()),
        _ => (false, s),
    };
    if digits.is_empty() {
        return Err(fail("invalid syntax"));
    }
    let mut n = 0_u64;
    for b in digits.bytes() {
        if !b.is_ascii_digit() {
            return Err(fail("invalid syntax"));
        }
        n = n
            .checked_mul(10)
            .and_then(|n| n.checked_add(u64::from(b - b'0')))
            .ok_or_else(|| fail("value out of range"))?;
    }
    // i64 holds magnitudes up to 2^63 - 1, and 2^63 when negative.
    match (negative, i64::try_from(n)) {
        (false, Ok(n)) => Ok(n),
        (true, Ok(n)) => Ok(-n),
        (true, Err(_)) if n == 1 << 63 => Ok(i64::MIN),
        _ => Err(fail("value out of range")),
    }
}

/// `GET /v1/event/stream` (module docs). Every other method is the
/// recorded 405; the filters are read before the broker is looked for.
pub async fn stream(
    State(api): State<Api>,
    method: Method,
    version: Version,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let refused = if method == Method::GET {
        match open(&api, &uri) {
            Ok(stream) => return stream,
            Err(e) => e.into_response(),
        }
    } else {
        invalid_method()
    };
    let mut refused = compress_answer(&api.answers, accepted_coding(&headers), refused).await;
    refused
        .headers_mut()
        .insert(HEADER_PROTOCOL, protocol_value(version));
    refused
}

/// The stream `uri` asks for.
fn open(api: &Api, uri: &Uri) -> Result<Response, ApiError> {
    // Pairs of strings always decode (form decoding is lossy), so there is
    // no rejection to answer.
    let params = Query::<Vec<(String, String)>>::try_from_uri(uri)
        .map(|Query(params)| params)
        .unwrap_or_default();
    let (index, filter) = EventFilter::parse(&params)?;
    let broker = api
        .log
        .events()
        .ok_or_else(|| ApiError::Refused(ERR_NO_BROKER.into()))?;
    Ok(answer(&broker, index, filter))
}

/// The streaming answer from `index` through `filter`.
fn answer(broker: &EventBroker, index: u64, filter: EventFilter) -> Response {
    // The first `{}` goes out at once; tokio rounds a timer up to the next
    // millisecond, so an interval's first tick could come after a buffered
    // frame. Heartbeats then keep to the opening's 30-second marks, without
    // bursts after a stall.
    let mut ticks = tokio::time::interval_at(Instant::now() + HEARTBEAT, HEARTBEAT);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let feed = Feed {
        subscription: broker.subscribe(index),
        ticks,
        filter,
    };
    let opening = futures_util::stream::once(std::future::ready(Ok(heartbeat())));
    let body = Body::from_stream(opening.chain(futures_util::stream::unfold(feed, Feed::line)));
    let mut response = Response::new(body);
    let headers = response.headers_mut();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    headers.insert(VARY, HeaderValue::from_static("Accept-Encoding"));
    response
}

/// One stream's state.
struct Feed {
    subscription: Subscription,
    /// Ticks every [`HEARTBEAT`] after the opening.
    ticks: Interval,
    filter: EventFilter,
}

/// What a stream waited for.
enum Next {
    Heartbeat,
    Frame(Option<std::sync::Arc<Frame>>),
}

impl Feed {
    /// The stream's next line, `None` when the broker is gone.
    async fn line(mut self) -> Option<(Result<Bytes, Infallible>, Self)> {
        loop {
            // Both are cancel-safe. A heartbeat due goes first: frames
            // cannot hold it back.
            let next = tokio::select! {
                biased;
                _ = self.ticks.tick() => Next::Heartbeat,
                frame = self.subscription.next() => Next::Frame(frame),
            };
            let frame = match next {
                Next::Heartbeat => return Some((Ok(heartbeat()), self)),
                Next::Frame(frame) => frame?,
            };
            let Some(selected) = self.filter.select(&frame) else {
                continue;
            };
            // Encoding fails for a time past the year 9999, for one. The
            // stream then ends as if it were complete, without the frame:
            // the client sees no error. One whose filter leaves out the
            // event at fault goes on.
            let mut line = serde_json::to_vec(&selected).ok()?;
            line.push(b'\n');
            return Some((Ok(Bytes::from(line)), self));
        }
    }
}
