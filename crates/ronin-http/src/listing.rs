//! Filters and pages on the list routes (API-005, API-006; jobs HTTP API
//! plan Q33–Q35).
//!
//! A list route answers through
//! [`blocking_list`](crate::blocking::blocking_list), which gives it the
//! request as a [`Listing`]. It hands [`list_page`] its items in list order,
//! each with its position [`Key`], as the JSON objects it answers. They are
//! filtered with
//! the request's `filter` ([`ronin_structs::filter`]), reversed with
//! `reverse`, and paged: a page starts at the first item whose key is at or
//! past `next_token` in list order (at or before it, reversed), so a token
//! whose item has gone continues with the next one. The answer carries the
//! next page's first key as its token ([`json_list`]).
//!
//! Evaluations, allocations and deployments are keyed `(CreateIndex, ID)`
//! and their token is `<CreateIndex>.<ID>`, its index compared as a number
//! (recorded, plan Q62); a token of theirs that does not parse is an empty
//! page. Their `prefix` is a UUID prefix ([`uuid_prefix`], plan Q63).
//!
//! A route names the fields of the type it lists in full
//! ([`ronin_structs::filter::fields_of`]): a filter whose selector starts
//! with any other name is [`ApiError::BadFilterField`] while the list has
//! items, even when the answered stub has that key. A list of stubs
//! ([`list_stubs`]) filters the full objects and answers their stubs
//! (recorded `backlog`
//! `filter-jobs-unknown`, `backlog-client` `allocations-filter-stub-key`;
//! plan Q132, provisional for the lists other than jobs, evaluations and
//! allocations).
//!
//! A filter can take long: many slow regular expressions over many long texts.
//! So that clients cannot keep the server from its other work, Raft's heartbeats
//! first, a request parses and evaluates its filter only in its [`Turn`], off the
//! runtime's threads, for at most [`FILTER_WAIT`] (raft restore plan, Task 7). The
//! parse is limited by its work, not by time (raft hardening plan, Task 5).

use std::num::NonZero;
use std::sync::LazyLock;
use std::thread::available_parallelism;
use std::time::Duration;

use axum::http::HeaderValue;
use axum::response::Response;
use ronin_server::runtime;
use ronin_structs::filter::{self, Filter};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio::time::{Instant, timeout_at};

use crate::query::{Reverse, go_bool_param};
use crate::response::{ApiError, json_read};

/// 400: the filter does not parse or evaluate (provisional text, plan
/// Q33); the reason follows after `": "`.
pub const ERR_BAD_FILTER: &str = "invalid filter expression";

/// The compiled size limit of each regular expression of a filter, in bytes:
/// what `kiyome_bexpr::parse` has.
const REGEX_SIZE: usize = 256 * 1024;

/// How long a request may take to parse and evaluate its filter once, the wait
/// for its [`Turn`] included (provisional, not in the reference). It ends no
/// parse.
pub const FILTER_WAIT: Duration = Duration::from_secs(10);

/// 400: the filter took longer than [`FILTER_WAIT`] (provisional text, not in
/// the reference).
pub const ERR_FILTER_SLOW: &str = "filter took longer than 10s";

/// 500: the next page's token cannot be sent as a header (provisional
/// text).
pub const ERR_BAD_NEXT_TOKEN: &str = "next token is not a valid header value";

/// The header naming the next page's token (public API docs).
pub const HEADER_NEXT_TOKEN: &str = "x-nomad-nexttoken";

/// The list parameters every list route takes.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct ListQuery {
    /// A filter expression; empty filters nothing.
    pub filter: Option<String>,
    /// Items per page; absent or 0 answers everything.
    pub per_page: Option<u64>,
    /// Where the page starts.
    pub next_token: Option<String>,
    /// Lists in the opposite order.
    #[serde(deserialize_with = "go_bool_param::<Reverse, _>")]
    pub reverse: bool,
}

/// An item's position in its list. Keys of one list compare as tuples.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Key {
    /// Text segments: `[id]`, or `[namespace, id]` for jobs across
    /// namespaces; the token is the segments joined by `.` (plan Q35).
    Text(Vec<String>),
    /// `(CreateIndex, ID)`; the token is `<CreateIndex>.<ID>` (plan Q62).
    Indexed(u64, String),
}

impl From<Vec<String>> for Key {
    fn from(segments: Vec<String>) -> Self {
        Self::Text(segments)
    }
}

impl Key {
    /// The token naming this position.
    fn token(&self) -> String {
        match self {
            Self::Text(segments) => segments.join("."),
            Self::Indexed(index, id) => format!("{index}.{id}"),
        }
    }

    /// The key `token` names in a list keyed like `self`. A text token up
    /// to its first `.` is the first segment of a two-segment key
    /// (namespace names hold no `.`). An indexed token is `<u64>` or
    /// `<u64>.<rest>`; `None` when it is neither.
    fn parse(&self, token: &str) -> Option<Self> {
        match self {
            Self::Text(segments) => Some(Self::Text(match token.split_once('.') {
                Some((first, rest)) if segments.len() == 2 => {
                    vec![first.to_owned(), rest.to_owned()]
                }
                _ => vec![token.to_owned()],
            })),
            Self::Indexed(..) => {
                let (index, rest) = token.split_once('.').unwrap_or((token, ""));
                // Digits only (`u64::from_str` would take a leading `+`).
                index
                    .bytes()
                    .all(|b| b.is_ascii_digit())
                    .then(|| index.parse().ok())
                    .flatten()
                    .map(|index| Self::Indexed(index, rest.to_owned()))
            }
        }
    }
}

/// The key of an item listed by `(CreateIndex, ID)` (plan Q62).
#[must_use]
pub fn index_key(create_index: u64, id: &str) -> Key {
    Key::Indexed(create_index, id.to_owned())
}

/// 500 lead-free text: a UUID prefix with an odd number of hex digits
/// (recorded, plan Q63).
pub const ERR_PREFIX_ODD: &str = "index error: Input (without hyphens) must be even length";

/// The UUID prefix `prefix` as the IDs spell it: its hex digits, hyphens
/// dropped and put back where a UUID has them (`c-d` is `cd`,
/// `0000000000` is `00000000-00`).
///
/// # Errors
/// [`ApiError::Refused`] with `lead` and the recorded text: first for an
/// odd number of digits ([`ERR_PREFIX_ODD`]), then for the first
/// character that is no hex digit.
pub fn uuid_prefix(prefix: &str, lead: &str) -> Result<String, ApiError> {
    let digits: Vec<char> = prefix.chars().filter(|&c| c != '-').collect();
    if digits.len() % 2 == 1 {
        return Err(ApiError::Refused(format!("{lead}{ERR_PREFIX_ODD}")));
    }
    if let Some(c) = digits.iter().find(|c| !c.is_ascii_hexdigit()) {
        return Err(ApiError::Refused(format!(
            "{lead}index error: Invalid UUID: encoding/hex: invalid byte: U+{:04X} '{c}'",
            u32::from(*c)
        )));
    }
    let mut spelled = String::with_capacity(digits.len() + 4);
    for (i, c) in digits.into_iter().enumerate() {
        if matches!(i, 8 | 12 | 16 | 20) {
            spelled.push('-');
        }
        spelled.push(c);
    }
    Ok(spelled)
}

/// One for each filter that is parsed or evaluated: half the machine's cores.
static TURNS: LazyLock<Semaphore> = LazyLock::new(half_the_cores);

/// A permit for each two of the machine's cores, at least one.
pub(crate) fn half_the_cores() -> Semaphore {
    let cores = available_parallelism().map_or(1, NonZero::get);
    Semaphore::new((cores / 2).max(1))
}

/// A request's turn to parse and evaluate its filter once; the next request's
/// when it is dropped.
#[derive(Debug)]
pub struct Turn {
    until: Instant,
    _permit: SemaphorePermit<'static>,
}

impl Turn {
    /// Waits for a turn.
    ///
    /// # Errors
    /// [`ApiError::BadRequest`] ([`ERR_FILTER_SLOW`]) after [`FILTER_WAIT`].
    pub async fn take() -> Result<Self, ApiError> {
        let until = Instant::now() + FILTER_WAIT;
        match timeout_at(until, TURNS.acquire()).await {
            Ok(Ok(permit)) => Ok(Self {
                until,
                _permit: permit,
            }),
            _ => Err(too_slow()),
        }
    }

    /// Whether `filter` matches `item`; every evaluation of a filter goes
    /// through here. One search of a regular expression is not interrupted.
    ///
    /// # Errors
    /// `bad` of what [`Filter::matches`] fails with; [`ApiError::BadRequest`]
    /// ([`ERR_FILTER_SLOW`]) once the turn has lasted [`FILTER_WAIT`].
    pub(crate) fn matches(
        &self,
        filter: &Filter,
        item: &Value,
        bad: fn(filter::FilterError) -> ApiError,
    ) -> Result<bool, ApiError> {
        let matched = filter.matches_while(item, || Instant::now() < self.until);
        matched.map_err(bad)?.ok_or_else(too_slow)
    }
}

fn too_slow() -> ApiError {
    ApiError::BadRequest(ERR_FILTER_SLOW.to_owned())
}

/// The filter `source` of a client whose request has its turn; every one is
/// parsed here, off the runtime's threads.
///
/// # Errors
/// `bad` of what [`filter::parse_limited`] fails with.
pub(crate) fn parse(
    _: &Turn,
    source: &str,
    bad: fn(filter::FilterError) -> ApiError,
) -> Result<Filter, ApiError> {
    runtime::blocking(|| filter::parse_limited(source, REGEX_SIZE)).map_err(bad)
}

/// A list request while it is answered once.
#[derive(Debug)]
pub struct Listing<'a> {
    query: &'a ListQuery,
    /// Its filter, if it has a non-empty one.
    filter: Option<(&'a str, Turn)>,
}

impl<'a> Listing<'a> {
    /// `query`, once it has its turn; without a filter at once.
    ///
    /// # Errors
    /// As [`Turn::take`].
    pub async fn of(query: &'a ListQuery) -> Result<Self, ApiError> {
        let filter = match query.filter.as_deref() {
            None | Some("") => None,
            Some(filter) => Some((filter, Turn::take().await?)),
        };
        Ok(Self { query, filter })
    }

    /// Runs `answer`, with a filter off the runtime's threads.
    pub(crate) fn run<R>(&self, answer: impl FnOnce(&Self) -> R) -> R {
        if self.filter.is_some() {
            runtime::blocking(|| answer(self))
        } else {
            answer(self)
        }
    }

    /// The parsed filter over items with `fields`, and its turn.
    fn parsed(&self, fields: &'static [&'static str]) -> Result<Option<(Filter, &Turn)>, ApiError> {
        let Some((filter, turn)) = &self.filter else {
            return Ok(None);
        };
        let filter = parse(turn, filter, bad_filter)?;
        Ok(Some((filter.with_fields(fields), turn)))
    }
}

#[allow(clippy::needless_pass_by_value, reason = "used with map_err")]
fn bad_filter(e: filter::FilterError) -> ApiError {
    match e {
        filter::FilterError::UnknownField(selector) => ApiError::BadFilterField(selector),
        e => ApiError::BadRequest(format!("{ERR_BAD_FILTER}: {e}")),
    }
}

/// An answered item as JSON (the answered types always serialize).
fn to_json<T: Serialize>(item: &T) -> Value {
    serde_json::to_value(item).unwrap_or_default()
}

/// How many of `items` the filter of `l` matches; only a filter reads them.
/// The items are of a type with `fields` (module docs).
///
/// # Errors
/// [`ApiError::BadRequest`] ([`ERR_BAD_FILTER`]) when the filter does not
/// parse or evaluate, or takes too long ([`ERR_FILTER_SLOW`]);
/// [`ApiError::BadFilterField`] when it names a field not in `fields`.
pub fn count_matching<T: Serialize>(
    items: &[T],
    l: &Listing<'_>,
    fields: &'static [&'static str],
) -> Result<usize, ApiError> {
    let filter = l.parsed(fields)?;
    let matched = matching(items.len(), filter.as_ref(), &mut |i| {
        items.get(i).map(to_json)
    })?;
    Ok(matched.len())
}

/// The positions below `n` (with their JSON, when a filter read it) whose
/// item `filter` matches; `item` gives an item's JSON.
fn matching(
    n: usize,
    filter: Option<&(Filter, &Turn)>,
    item: &mut dyn FnMut(usize) -> Option<Value>,
) -> Result<Vec<(usize, Option<Value>)>, ApiError> {
    let Some((filter, turn)) = filter else {
        return Ok((0..n).map(|i| (i, None)).collect());
    };
    let mut kept = Vec::new();
    for (i, value) in (0..n).filter_map(|i| item(i).map(|v| (i, v))) {
        if turn.matches(filter, &value, bad_filter)? {
            kept.push((i, Some(value)));
        }
    }
    Ok(kept)
}

/// The page of `items` (in list order, with their position keys) that `l`
/// asks for, as JSON, and the next page's token. Only the page's items are
/// serialized, unless a filter reads them all. The items list a type with
/// `fields` (module docs).
///
/// # Errors
/// As [`count_matching`].
pub fn list_page<K: Into<Key>, T: Serialize>(
    items: Vec<(K, T)>,
    l: &Listing<'_>,
    fields: &'static [&'static str],
) -> Result<(Vec<Value>, Option<String>), ApiError> {
    let filter = l.parsed(fields)?;
    let (keys, items): (Vec<Key>, Vec<T>) = items.into_iter().map(|(k, t)| (k.into(), t)).unzip();
    page(
        keys,
        filter.as_ref(),
        l.query,
        &mut |i| items.get(i).map(to_json),
        None,
    )
}

/// [`list_page`] for a list that answers stubs: each item is its key, the
/// full object `F` and its stub. The filter runs over the full object,
/// whose fields are the known ones, and the page answers the stubs
/// (recorded `backlog-client` `allocations-filter-stub-key`, plan Q132).
/// A full object is serialized only for a filter.
///
/// # Errors
/// As [`count_matching`].
pub fn list_stubs<K: Into<Key>, F: Serialize + DeserializeOwned, T: Serialize>(
    items: Vec<(K, &F, T)>,
    l: &Listing<'_>,
) -> Result<(Vec<Value>, Option<String>), ApiError> {
    let filter = l.parsed(filter::fields_of::<F>())?;
    let mut keys = Vec::with_capacity(items.len());
    let mut full = Vec::with_capacity(items.len());
    let mut stubs = Vec::with_capacity(items.len());
    for (k, f, t) in items {
        keys.push(k.into());
        full.push(f);
        stubs.push(t);
    }
    page(
        keys,
        filter.as_ref(),
        l.query,
        &mut |i| full.get(i).map(|f| to_json(*f)),
        Some(&mut |i| stubs.get(i).map(to_json)),
    )
}

/// [`list_page`] over the items' `keys`, once for every item type: `item`
/// gives an item's JSON for the filter, and `answer` (when not `item`) the
/// JSON the page answers.
fn page(
    keys: Vec<Key>,
    filter: Option<&(Filter, &Turn)>,
    q: &ListQuery,
    item: &mut dyn FnMut(usize) -> Option<Value>,
    answer: Option<&mut dyn FnMut(usize) -> Option<Value>>,
) -> Result<(Vec<Value>, Option<String>), ApiError> {
    let shape = keys.first().cloned();
    // The matched positions ascend: pair each with its key.
    let mut matched = matching(keys.len(), filter, item)?.into_iter().peekable();
    let mut kept: Vec<(usize, Key, Option<Value>)> = keys
        .into_iter()
        .enumerate()
        .filter_map(|(i, key)| matched.next_if(|(j, _)| *j == i).map(|(_, v)| (i, key, v)))
        .collect();
    if q.reverse {
        kept.reverse();
    }
    let start = q
        .next_token
        .as_deref()
        .filter(|t| !t.is_empty())
        .map_or(0, |t| {
            // A token that names no position of this list: an empty page.
            let Some(token) = shape.as_ref().and_then(|s| s.parse(t)) else {
                return kept.len();
            };
            kept.iter()
                .position(|(_, k, _)| if q.reverse { *k <= token } else { *k >= token })
                .unwrap_or(kept.len())
        });
    let mut page = kept.split_off(start);
    let per_page = q
        .per_page
        .filter(|&n| n > 0)
        .and_then(|n| usize::try_from(n).ok())
        .unwrap_or(usize::MAX);
    // With exactly `per_page` left, nothing follows: no token.
    let next = if page.len() > per_page {
        page.split_off(per_page).first().map(|(_, k, _)| k.token())
    } else {
        None
    };
    let values = match answer {
        Some(answer) => page.into_iter().filter_map(|(i, _, _)| answer(i)).collect(),
        None => page
            .into_iter()
            .filter_map(|(i, _, value)| value.or_else(|| item(i)))
            .collect(),
    };
    Ok((values, next))
}

/// A list's answer: as [`json_read`], with [`HEADER_NEXT_TOKEN`] when
/// there is a next page.
///
/// # Errors
/// [`ApiError::Refused`] ([`ERR_BAD_NEXT_TOKEN`]) when the next token is
/// not a header value (an ID with a control character): the client would
/// take the page for the last.
pub fn json_list(
    index: u64,
    known_leader: bool,
    items: &[Value],
    next: Option<&str>,
) -> Result<Response, ApiError> {
    let mut r = json_read(index, known_leader, &items);
    if let Some(token) = next {
        let token = HeaderValue::from_str(token)
            .map_err(|_| ApiError::Refused(ERR_BAD_NEXT_TOKEN.to_owned()))?;
        r.headers_mut().insert(HEADER_NEXT_TOKEN, token);
    }
    Ok(r)
}
