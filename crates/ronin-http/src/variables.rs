//! The variable routes (public API docs
//! <https://developer.hashicorp.com/nomad/api-docs/variables>; recorded
//! scenario `variables.toml`; jobs HTTP API plan H14, Q85–Q92).
//!
//! `GET /v1/vars` lists metadata by namespace, then path, at the variables
//! table's index (at least 1, as a fresh agent answers); `per_page` tokens
//! are `<namespace>.<path>`. A `filter` that parses fails on every
//! selector while the page has entries, as the reference does (Q86).
//! `GET /v1/var/:path` answers the variable at its own `ModifyIndex`, or 404
//! `variable not found`. A path with `//` is a 307 to the path with the
//! runs of `/` collapsed (Q87).
//!
//! `PUT /v1/var/:path` reads its body as Go's decoder does
//! ([`kiyome_http::gojson`]): its texts are the reference's (Q88). The body's
//! `Namespace` wins over the query's (observed). A write answers the
//! variable at the write's index; `DELETE` answers 204. A refused
//! check-and-set is 409 with the current variable, or the zero body at
//! index 0 when there is none (Q89).

use axum::body::to_bytes;
use axum::extract::{Path, Request, State};
use axum::http::header::{CONTENT_TYPE, VARY};
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use kiyome_http::gojson::{
    self, Node, check_scalar, fold_eq, parse_uint, unmarshal, value_unmarshal,
};
use ronin_jobspec::validate::multierror_texts;
use ronin_server::LeaderHandle;
use ronin_server::commit::{CommitError, VarConflict, VarOp, Write};
use ronin_server::log::LogError;
use ronin_server::variables::{
    ERR_LOCK_DEFINITION, ERR_LOCK_TTL, ERR_LOCKED, ERR_NO_LOCK, ERR_NO_VARIABLE, ERR_RELEASE_ITEMS,
    ERR_TOO_BIG, MAX_LOCK_TTL, MIN_LOCK_TTL, check_path, check_size, new_lock,
};
use ronin_state::Table;
use ronin_structs::duration::parse_go;
use ronin_structs::filter::Expr;
use ronin_structs::go::quote;
use ronin_structs::variable::{Items, Variable, VariableLock};
use serde::Deserialize;

use crate::Api;
use crate::blocking::{BlockingQuery, blocking, blocking_list};
use crate::conventions::redirect_to;
use crate::listing::{Key, ListQuery, Turn, json_list, list_page, parse};
use crate::query::Query;
use crate::response::{ApiError, HEADER_INDEX, Scope, TEXT_PLAIN, json_read, json_write};
use crate::writes::refused;

/// 400: `GET /v1/var/` (recorded `read-no-path`).
pub const ERR_NO_PATH: &str = "missing variable path";

/// The lead of a filter that does not parse (recorded).
pub const ERR_FILTER_PARSE: &str =
    "failed to create result paginator: failed to read filter expression";

/// The namespace that lists every namespace.
const ALL_NAMESPACES: &str = "*";

/// The query parameters of the variable list.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct VarsQuery {
    /// Only variables whose path starts with this.
    pub prefix: String,
}

/// The index of a variable read: the table's, at least 1 (recorded
/// `list-empty`, `read-missing`; plan Q86).
fn index(state: &ronin_state::State) -> u64 {
    state.table_index(Table::Variables).max(1)
}

/// The leftmost selector of `expr`: the first one Go's evaluator reads.
fn first_selector(expr: &Expr) -> &[String] {
    match expr {
        Expr::And(left, _) | Expr::Or(left, _) => first_selector(left),
        Expr::Not(inner) => first_selector(inner),
        Expr::Match { selector, .. } => selector,
    }
}

/// The reference's answer to a filter over a page with entries: its
/// evaluator finds no field (recorded `list-filter-*`).
fn unreadable(selector: &[String]) -> ApiError {
    ApiError::BadFilterField(selector.to_vec())
}

/// `GET /v1/vars`: the variables' metadata (module docs).
///
/// # Errors
/// [`ApiError::BadRequest`] for a filter, `index` or `wait` (module docs), or
/// when the filter gets no [`Turn`] in time.
pub async fn list(
    State(api): State<Api>,
    Query(scope): Query<Scope>,
    Query(q): Query<VarsQuery>,
    Query(l): Query<ListQuery>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    let selector = match l.filter.as_deref() {
        None | Some("") => None,
        // The turn ends here: the read below may wait for minutes.
        Some(source) => {
            let bad = |e| ApiError::BadRequest(format!("{ERR_FILTER_PARSE}: {e}"));
            let filter = parse(&Turn::take().await?, source, bad)?;
            Some(first_selector(filter.expr()).to_vec())
        }
    };
    let namespace = (scope.namespace != ALL_NAMESPACES).then_some(scope.namespace.as_str());
    // The filter is not evaluated (`unreadable`).
    let paging = ListQuery { filter: None, ..l };
    blocking_list(&api, &b, &paging, &[Table::Variables], |state, l| {
        let items: Vec<(Key, _)> = state
            .variables(namespace, &q.prefix)
            .map(|v| {
                (
                    Key::Text(vec![v.namespace.clone(), v.path.clone()]),
                    v.metadata(),
                )
            })
            .collect();
        let page = list_page(items, l, &[])?;
        if let (Some(selector), false) = (&selector, page.is_empty()) {
            return Err(unreadable(selector));
        }
        json_list(index(state), api.known_leader(), page)
    })
    .await
}

/// The path of a `/v1/var/` request with runs of `/` collapsed, and its
/// query, when it has any `//` (plan Q87).
fn collapsed(request: &Request) -> Option<String> {
    let uri = request.uri();
    if !uri.path().contains("//") {
        return None;
    }
    let mut path = String::with_capacity(uri.path().len());
    for c in uri.path().chars() {
        if !(c == '/' && path.ends_with('/')) {
            path.push(c);
        }
    }
    Some(match uri.query() {
        Some(query) => format!("{path}?{query}"),
        None => path,
    })
}

/// `GET /v1/var/:path`: the variable, at its own `ModifyIndex`.
///
/// # Errors
/// [`ApiError::NotFound`] when it is missing.
pub async fn read(
    State(api): State<Api>,
    Path(path): Path<String>,
    Query(scope): Query<Scope>,
    Query(b): Query<BlockingQuery>,
    request: Request,
) -> Result<Response, ApiError> {
    if let Some(location) = collapsed(&request) {
        return Ok(redirect_to(request.method(), &location));
    }
    blocking(&api, &b, &[Table::Variables], |state| {
        let v: &Variable = state
            .variable(&scope.namespace, &path)
            .ok_or(ApiError::NotFound {
                what: "variable",
                index: index(state),
                known_leader: api.known_leader(),
            })?;
        json_read(&api, v.modify_index, v)
    })
    .await
}

/// `GET /v1/var/`: 400 [`ERR_NO_PATH`].
///
/// # Errors
/// Always.
pub async fn no_path() -> Result<Response, ApiError> {
    Err(ApiError::BadRequest(ERR_NO_PATH.to_owned()))
}

/// The largest variable write body read: well above the 64 KiB of items
/// (ronin's own limit; final review of H14). Any body over it is refused
/// as the item size check refuses (`ERR_TOO_BIG`), before the handler's
/// other checks: a malformed body, `namespace=*`, a `cas` that is no
/// number and the rest (provisional, plan Q135). Three answers come before
/// it, in this order: the `Path` extractor's rejection (a path that does not
/// percent-decode), the `Query` extractor's rejection (a query string that
/// does not deserialize into [`VarWriteQuery`], for example
/// `?cas=1&cas=2`), and the `//` redirect. The extractors run before the
/// handler body, so the query rejection wins over the redirect. The reference
/// reads any body and answers that for oversized items (recorded
/// `over-one-mib`, 1 MiB + 1 byte; bodies up to 256 MiB answered alike by
/// `curl`, H23 Task 114); that it would read a larger body whose items are
/// small is inferred, not observed.
pub const MAX_BODY: usize = 1024 * 1024;

/// 400: a set without items (recorded `no-items`, `empty-items`).
pub const ERR_NO_ITEMS: &str = "variable missing required Items object";

/// 400: `namespace=*` on a write (observed by `curl`).
pub const ERR_WILDCARD: &str = "can not target wildcard (\"*\")namespace";

/// 400: check-and-set with a lock operation (observed by `curl`).
pub const ERR_CAS_LOCK: &str = "CAS can't be used with lock operations";

/// The lead of the reference's errors from its RPC layer, answered at
/// index 0 (recorded `path-dot`).
const RPC_400: &str = "RPC Error:: 400,";

/// The Go type a variable body decodes into, as its type errors name it.
const GO_VARIABLE: &str = "structs.VariableDecrypted";

/// The Go type of a lock body, as its type error names it (observed).
const GO_LOCK: &str = "struct { TTL interface {}; LockDelay interface {}; *structs.Alias }";

/// A variable write's body, as far as the route reads it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct VarBody {
    /// The body's namespace, when it names one.
    namespace: Option<String>,
    /// The items; `None` when the body has none.
    items: Option<Items>,
    /// The lock object, when the body has one.
    lock: Option<LockBody>,
}

/// A body's `Lock` object (Go: `TTL` and `LockDelay` are `interface{}`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct LockBody {
    /// `TTL`, as written.
    ttl: Option<Node>,
    /// `LockDelay`, as written.
    lock_delay: Option<Node>,
    /// `ID`.
    id: String,
}

/// Reads a body's `Lock` object, its fields matched without case.
fn lock_body(members: Vec<(String, Node)>) -> LockBody {
    let mut lock = LockBody::default();
    for (key, node) in members {
        let set = |slot: &mut Option<Node>| *slot = Some(node.clone()).filter(|n| *n != Node::Null);
        if fold_eq(&key, "TTL") {
            set(&mut lock.ttl);
        } else if fold_eq(&key, "LockDelay") {
            set(&mut lock.lock_delay);
        } else if let (true, Node::String(id)) = (fold_eq(&key, "ID"), node) {
            lock.id = id;
        }
    }
    lock
}

/// Reads a variable body (module docs): Go's field names, matched without
/// case; a repeated `Items` merges into the earlier one.
fn var_body(raw: &[u8]) -> Result<VarBody, String> {
    let members = match gojson::decode(raw)? {
        Node::Null => return Ok(VarBody::default()),
        Node::Object(members) => members,
        other => {
            return Err(value_unmarshal(other.kind(), GO_VARIABLE));
        }
    };
    let mut body = VarBody::default();
    for (key, node) in members {
        let field = [
            "Namespace",
            "Path",
            "Items",
            "Lock",
            "CreateIndex",
            "ModifyIndex",
            "CreateTime",
            "ModifyTime",
        ]
        .into_iter()
        .find(|f| fold_eq(f, &key));
        match (field, node) {
            (Some("Namespace"), Node::String(ns)) => body.namespace = Some(ns),
            (Some(f @ ("Namespace" | "Path")), node) => check_scalar(&node, f, "string")?,
            (Some(f @ ("CreateIndex" | "ModifyIndex")), node) => check_scalar(&node, f, "uint64")?,
            (Some(f @ ("CreateTime" | "ModifyTime")), node) => check_scalar(&node, f, "int64")?,
            (Some("Items"), Node::Null) => body.items = None,
            (Some("Items"), Node::Object(items)) => {
                let map = body.items.get_or_insert_with(Items::default);
                for (k, v) in items {
                    let value = match v {
                        Node::String(s) => s,
                        Node::Null => String::new(),
                        other => {
                            return Err(unmarshal(other.kind(), &format!("Items.{k}"), "string"));
                        }
                    };
                    map.insert(k, value);
                }
            }
            (Some("Items"), other) => {
                return Err(unmarshal(other.kind(), "Items", "structs.VariableItems"));
            }
            (
                Some("Lock"),
                other @ (Node::Bool(_) | Node::Number(_) | Node::String(_) | Node::Array(_)),
            ) => {
                return Err(value_unmarshal(other.kind(), GO_LOCK));
            }
            (Some("Lock"), Node::Object(members)) => body.lock = Some(lock_body(members)),
            // A `null` lock is none; other fields are ignored.
            _ => {}
        }
    }
    Ok(body)
}

/// A text answer with `status`, at `index` when given.
fn text(status: StatusCode, body: String, index: Option<u64>) -> Response {
    let mut r = (status, body).into_response();
    r.headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static(TEXT_PLAIN));
    if let Some(index) = index {
        r.headers_mut()
            .insert(HEADER_INDEX, HeaderValue::from(index));
    }
    r
}

/// 400 with no index: the HTTP layer refused the request.
/// A refusal: the answer a write gives instead of writing.
struct Refusal(Box<Response>);

fn bad_request(body: impl Into<String>) -> Refusal {
    Refusal(Box::new(text(StatusCode::BAD_REQUEST, body.into(), None)))
}

/// 400 at index 0: the reference's RPC layer refused the request.
fn rpc_refused(reason: &str) -> Refusal {
    Refusal(Box::new(text(
        StatusCode::BAD_REQUEST,
        format!("{RPC_400}{reason}"),
        Some(0),
    )))
}

/// 409 with the variable a refused write names (plan Q89).
fn conflict(c: &VarConflict) -> Response {
    let (body, index) = match c {
        VarConflict::Changed(v) => (v.as_ref().clone(), Some(v.modify_index)),
        VarConflict::Missing { namespace, path } | VarConflict::Locked { namespace, path } => {
            (Variable::zero(namespace, path), Some(0))
        }
        VarConflict::Held { namespace, path } => (Variable::zero(namespace, path), None),
        VarConflict::Gone => return refused_at_zero(ERR_NO_VARIABLE),
        VarConflict::Unlocked => return refused_at_zero(ERR_NO_LOCK),
    };
    // A stored variable always serializes.
    let json = serde_json::to_string(&body).unwrap_or_default();
    text(StatusCode::CONFLICT, json, index)
}

/// 500 at index 0 (recorded `release-missing`, `release-unlocked`).
fn refused_at_zero(reason: &str) -> Response {
    text(
        StatusCode::INTERNAL_SERVER_ERROR,
        reason.to_owned(),
        Some(0),
    )
}

/// A write's failure: a conflict as 409, the rest as every route answers.
fn write_failed(api: &Api, e: &LogError) -> Refusal {
    Refusal(Box::new(match e {
        LogError::Commit(CommitError::Variable(c)) => conflict(c),
        other => refused(api, other).into_response(),
    }))
}

/// The query of a variable write.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct VarWriteQuery {
    /// The namespace, when the body names none.
    pub namespace: Option<String>,
    /// The `ModifyIndex` the writer saw.
    pub cas: Option<String>,
    /// Present: take the variable's lock.
    #[serde(rename = "lock-acquire")]
    pub lock_acquire: Option<String>,
    /// Present: renew the variable's lock.
    #[serde(rename = "lock-renew")]
    pub lock_renew: Option<String>,
    /// Present: release the variable's lock.
    #[serde(rename = "lock-release")]
    pub lock_release: Option<String>,
}

/// The `cas` parameter (Go's `strconv.ParseUint` texts, observed).
fn parse_cas(cas: Option<&str>) -> Result<Option<u64>, Refusal> {
    let Some(cas) = cas else {
        return Ok(None);
    };
    parse_uint(cas)
        .map(Some)
        .map_err(|e| bad_request(format!("can not parse cas: {e}")))
}

/// The namespace a write names: the body's, else the query's, else
/// `default`; `*` is refused (observed).
fn write_namespace(body: Option<String>, query: Option<String>) -> Result<String, Refusal> {
    let ns = body
        .filter(|ns| !ns.is_empty())
        .or(query.filter(|ns| !ns.is_empty()))
        .unwrap_or_else(|| crate::response::DEFAULT_NAMESPACE.to_owned());
    if ns == ALL_NAMESPACES {
        return Err(rpc_refused(ERR_WILDCARD));
    }
    Ok(ns)
}

/// `response` marked `Vary: Accept-Encoding` and then `Vary: Origin`, as
/// every variables answer is, errors included; the `//` redirect keeps the
/// plain `Vary: Accept-Encoding` (recorded `variables.json` and
/// `events.json`; docs/protocol/http-api.md, Variables, `Vary`).
/// [`crate::conventions::compress_answer`] keeps a `Vary` an
/// answer names.
pub async fn vary_both(mut response: Response) -> Response {
    if response.status() != StatusCode::TEMPORARY_REDIRECT {
        let headers = response.headers_mut();
        headers.insert(VARY, HeaderValue::from_static("Accept-Encoding"));
        headers.append(VARY, HeaderValue::from_static("Origin"));
    }
    response
}

/// `PUT /v1/var/:path`: writes the variable (module docs).
///
/// # Errors
/// None of its own: every refusal is an answer.
pub async fn put(
    State(api): State<Api>,
    Path(path): Path<String>,
    Query(q): Query<VarWriteQuery>,
    request: Request,
) -> Result<Response, ApiError> {
    if let Some(location) = collapsed(&request) {
        return Ok(redirect_to(request.method(), &location));
    }
    // Only a body over the limit fails to read here.
    let Ok(raw) = to_bytes(request.into_body(), MAX_BODY).await else {
        return Ok(*rpc_refused(ERR_TOO_BIG).0);
    };
    Ok(set(&api, path, q, &raw).await.unwrap_or_else(|r| *r.0))
}

/// The lock operation a write's query names, if any.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LockOp {
    Acquire,
    Renew,
    Release,
}

impl VarWriteQuery {
    fn lock_op(&self) -> Option<LockOp> {
        if self.lock_acquire.is_some() {
            Some(LockOp::Acquire)
        } else if self.lock_renew.is_some() {
            Some(LockOp::Renew)
        } else {
            self.lock_release.as_ref().map(|_| LockOp::Release)
        }
    }
}

/// A lock duration as written: a Go duration text or a number of
/// nanoseconds; `None` for none (or another JSON kind, provisional).
///
/// # Errors
/// 400 `time: invalid duration "<text>"` for text that is no duration.
fn lock_duration(node: Option<&Node>) -> Result<Option<i128>, Refusal> {
    let nanos = |d: std::time::Duration| i128::try_from(d.as_nanos()).unwrap_or(i128::MAX);
    match node {
        Some(Node::String(text)) => {
            let (sign, digits) = match text.strip_prefix('-') {
                Some(rest) => (-1, rest),
                None => (1, text.as_str()),
            };
            parse_go(digits)
                .map(|d| Some(sign * nanos(d)))
                .ok_or_else(|| bad_request(format!("time: invalid duration {}", quote(text))))
        }
        // Go reads a JSON number into `interface{}` as a float.
        #[allow(
            clippy::cast_possible_truncation,
            reason = "a float of nanoseconds, truncated as Go converts it"
        )]
        Some(Node::Number(n)) => Ok(n.parse::<f64>().ok().map(|f| f as i128)),
        _ => Ok(None),
    }
}

/// The lock an acquire asks for, its TTL checked (plan Q90).
fn acquired_lock(api: &Api, body: Option<&LockBody>) -> Result<VariableLock, Refusal> {
    let ttl = lock_duration(body.and_then(|l| l.ttl.as_ref()))?.unwrap_or(0);
    let delay = lock_duration(body.and_then(|l| l.lock_delay.as_ref()))?.unwrap_or(0);
    let as_duration = |n: i128| std::time::Duration::from_nanos(u64::try_from(n).unwrap_or(0));
    let nanos = |d: std::time::Duration| i128::try_from(d.as_nanos()).unwrap_or(i128::MAX);
    // A TTL of 0 takes the default; any other is checked as given, so one
    // beyond u64 nanoseconds is out of range (observed: `1e20`).
    let in_bounds = ttl == 0 || (nanos(MIN_LOCK_TTL)..=nanos(MAX_LOCK_TTL)).contains(&ttl);
    let lock = new_lock(String::new(), as_duration(ttl), as_duration(delay));
    if !in_bounds {
        return Err(rpc_refused(&multierror_texts(&[ERR_LOCK_TTL.to_owned()])));
    }
    Ok(VariableLock {
        id: api.ids.generate().to_string(),
        ..lock
    })
}

async fn set(api: &Api, path: String, q: VarWriteQuery, raw: &[u8]) -> Result<Response, Refusal> {
    let body = var_body(raw).map_err(bad_request)?;
    let cas = parse_cas(q.cas.as_deref())?;
    let op = q.lock_op();
    if op.is_some() && cas.is_some() {
        return Err(bad_request(ERR_CAS_LOCK));
    }
    let items = body.items.unwrap_or_default();
    if op == Some(LockOp::Renew) {
        let namespace = write_namespace(body.namespace, q.namespace)?;
        let id = body.lock.map(|l| l.id).unwrap_or_default();
        return renew(api, &namespace, &path, &id);
    }
    if op == Some(LockOp::Release) && !items.is_empty() {
        return Err(rpc_refused(ERR_RELEASE_ITEMS));
    }
    if op.is_none() && items.is_empty() {
        return Err(bad_request(ERR_NO_ITEMS));
    }
    let namespace = write_namespace(body.namespace, q.namespace)?;
    check_path(&path).map_err(|e| rpc_refused(&e))?;
    let sized = Variable {
        items: items.0,
        ..Variable::default()
    };
    check_size(&sized).map_err(rpc_refused)?;
    let lock = body.lock;
    let op = match op {
        Some(LockOp::Acquire) => VarOp::Acquire(acquired_lock(api, lock.as_ref())?),
        Some(_) => VarOp::Release {
            id: lock.map(|l| l.id).unwrap_or_default(),
        },
        None => {
            if lock
                .as_ref()
                .is_some_and(|l| l.ttl.is_some() || l.lock_delay.is_some())
            {
                return Err(rpc_refused(&format!("{RPC_400}{ERR_LOCK_DEFINITION}")));
            }
            // A lock object names its holder, or takes a new lock (observed).
            let lock = lock.map(|l| Some(l.id).filter(|id| !id.is_empty()));
            VarOp::Set {
                lock: lock.map(|id| id.unwrap_or_else(|| api.ids.generate().to_string())),
            }
        }
    };
    let released = matches!(op, VarOp::Release { .. });
    let (index, applied) = api
        .log
        .write(Write::SetVariable {
            namespace,
            path,
            items: sized.items.into(),
            cas,
            op,
        })
        .await
        .map_err(|e| write_failed(api, &e))?;
    // A set always writes its variable.
    let v = applied.variable.unwrap_or_default();
    // A release answers without the items (recorded `release`).
    let v = if released {
        v.without_items()
    } else {
        v.as_ref().clone()
    };
    Ok(json_write(index, &v))
}

/// 409 [`ERR_NO_LOCK`] without an index (recorded `renew-unlocked`).
fn no_lock() -> Refusal {
    Refusal(Box::new(text(
        StatusCode::CONFLICT,
        ERR_NO_LOCK.to_owned(),
        None,
    )))
}

/// A lock renew: no write. The variable without its items, and no index
/// (recorded `renew`); its refusals without an index too.
fn renew(api: &Api, namespace: &str, path: &str, id: &str) -> Result<Response, Refusal> {
    // The state is read and the lapse restarted under the leader's lock,
    // which every committed write reports to: the two agree (H14 minor).
    let renewed = |leader: Option<&mut ronin_server::Leader>| {
        let state = api.reader().snapshot();
        let v = state.variable(namespace, path).ok_or_else(|| {
            Refusal(Box::new(text(
                StatusCode::NOT_FOUND,
                ERR_NO_VARIABLE.to_owned(),
                None,
            )))
        })?;
        let held = v.lock.as_ref().ok_or_else(no_lock)?;
        if held.id != id {
            return Err(Refusal(Box::new(text(
                StatusCode::CONFLICT,
                ERR_LOCKED.to_owned(),
                None,
            ))));
        }
        // A lock that lapsed while its holder was refused is not gone: the
        // timers are about to start over.
        if api.leader.as_ref().is_some_and(LeaderHandle::deaf) {
            return Err(write_failed(api, &LogError::NotLeader(String::new())));
        }
        // A lock the leader found due is gone.
        if leader.is_some_and(|l| !l.renew_lock(namespace, path, id)) {
            return Err(no_lock());
        }
        Ok(v.without_items())
    };
    let v = match &api.leader {
        Some(leader) => leader.with(|l| renewed(Some(l)))?,
        None => renewed(None)?,
    };
    let mut r = json_write(0, &v);
    r.headers_mut().remove(HEADER_INDEX);
    Ok(r)
}

/// `DELETE /v1/var/:path`: deletes the variable; 204 with the index.
///
/// # Errors
/// None of its own: every refusal is an answer.
pub async fn delete(
    State(api): State<Api>,
    Path(path): Path<String>,
    Query(q): Query<VarWriteQuery>,
    request: Request,
) -> Result<Response, ApiError> {
    if let Some(location) = collapsed(&request) {
        return Ok(redirect_to(request.method(), &location));
    }
    Ok(remove(&api, path, q).await.unwrap_or_else(|r| *r.0))
}

async fn remove(api: &Api, path: String, q: VarWriteQuery) -> Result<Response, Refusal> {
    let cas = parse_cas(q.cas.as_deref())?;
    let namespace = write_namespace(None, q.namespace)?;
    check_path(&path).map_err(|e| rpc_refused(&e))?;
    let (index, _) = api
        .log
        .write(Write::DeleteVariable {
            namespace,
            path,
            cas,
        })
        .await
        .map_err(|e| write_failed(api, &e))?;
    let mut r = StatusCode::NO_CONTENT.into_response();
    r.headers_mut()
        .insert(HEADER_INDEX, HeaderValue::from(index));
    Ok(r)
}
