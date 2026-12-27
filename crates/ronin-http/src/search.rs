//! Search, `PUT|POST /v1/search` and `/v1/search/fuzzy` (public search API
//! docs <https://developer.hashicorp.com/nomad/api-docs/search>; recorded
//! `search.toml`, `docs/protocol/http-api.md` "Search"; jobs HTTP API plan
//! Q138–Q141).
//!
//! A request names a [`Context`], or `all` for every one. Its body is read
//! as Go's decoder reads it ([`kiyome_http::gojson`]): an empty body is 400
//! `Request body is empty`, a broken one 400 with Go's text
//! (`prefix-no-body`, `prefix-broken-body`). A context outside the list is
//! the 500 of [`context_error`] (`context-bogus`, `context-variables`,
//! `context-missing`).
//!
//! The namespace is the query's `namespace`, else the body's `Namespace`,
//! else `default`; `*` searches every namespace (`prefix-al-apps`,
//! `prefix-al-body-apps`, `prefix-al-any`). The query wins when both are
//! given, and under `*` an ID in two namespaces is listed twice (observed
//! on the 2.0.7 reference, 2026-12-20, `docs/protocol/http-api.md`
//! "Search"). Nodes, node pools and namespaces belong to no namespace.
//!
//! The answer's `Index` is the searched context's table index, for `all`
//! the highest of them; a context ronin does not store answers 0 (Q138).
//! `plugins`, `volumes`, `scaling_policy` and `host_volumes` always match
//! nothing (Q141).
//!
//! Prefix search ([`prefix`], Q139) matches IDs by string prefix, never as
//! a pattern (`prefix-dot-star`, `prefix-bracket`), and answers them
//! sorted, at most [`LIMIT`] per context:
//!
//! - A single context looks the prefix up and is truncated when more than
//!   [`LIMIT`] IDs match (`prefix-t`).
//! - Under `all`, a context scans its first [`LIMIT`] objects in ID order
//!   and keeps those with the prefix; it is truncated when it holds more
//!   (`prefix-t-all-late`, `prefix-x-all-late`, `prefix-g-all-late`).
//! - The UUID contexts (allocations, nodes, evaluations, deployments) read
//!   the prefix as hex digits, hyphens aside. An even number of them that
//!   are not all hex drops the context from both maps (recorded for `zz`:
//!   `prefix-zz-deployment`, `prefix-zz-all`; other such prefixes
//!   provisional). An odd number scans as under `all`, also in a single
//!   context (`g`: `prefix-g-evals-late`; for a prefix of hex digits this
//!   is provisional).
//!
//! Fuzzy search ([`fuzzy`], Q140) needs a `Text` of at least [`MIN_TERM`]
//! characters, checked before the context: a shorter one, a `null` body's
//! included, is the 500 of [`too_short`] (`fuzzy-short`, `fuzzy-bracket`).
//! It finds the text anywhere in a name, without case and never as a
//! pattern (`fuzzy-ALP`, `fuzzy-lph`, `fuzzy-dot-star`):
//!
//! - Each context scans its first [`LIMIT`] objects in ID order, as prefix
//!   search under `all` does; evaluations and deployments are looked up
//!   by an ID prefix instead. The jobs context also answers the keys
//!   `groups`, `tasks`, `services`, `commands` and `images`. A key is
//!   truncated when the next object would have matched under it
//!   (`fuzzy-t1`, `fuzzy-t0`, `fuzzy-true`). `Truncations` holds every
//!   searched context, and a derived key only when it is `true`
//!   (`fuzzy-grp`).
//! - A key's matches come by position, then length, both in characters,
//!   then by ID; equal ranks keep the scan's order (`fuzzy-ab`,
//!   `fuzzy-sleep`). How positions past the start rank is provisional.
//! - `Matches` holds the keys with matches, and always those of
//!   evaluations, deployments, volumes, scaling policies and host volumes,
//!   `[]` when nothing matches (`fuzzy-zzzz-all`, `fuzzy-alp-evals`; the
//!   last three alone are provisional). `plugins` is never there
//!   (`fuzzy-alp-plugins`).

use std::collections::BTreeMap;

use axum::body::Bytes;
use axum::extract::State;
use axum::response::Response;
use kiyome_http::gojson::{self, fold_eq, unmarshal, value_unmarshal};
use ronin_state::Table;
use ronin_structs::variable::Variable;
use ronin_structs::{Allocation, Deployment, Evaluation, Job, Namespace, Node, NodePool};
use serde::Serialize;

use crate::Api;
use crate::blocking::HEADER_LAST_CONTACT;
use crate::jobs::{GivenNamespace, NAMESPACE_ANY};
use crate::query::Query;
use crate::response::{ApiError, DEFAULT_NAMESPACE, json_read};

/// The most IDs a context answers, and the most objects a scan looks at
/// (the `search` block's documented `limit_query`; recorded `prefix-t`).
pub const LIMIT: usize = 20;

/// The shortest fuzzy search text, in characters (the documented
/// `min_term_length`).
pub const MIN_TERM: usize = 2;

/// The Go type a prefix search body decodes into, named in the error for a
/// body that is no object (observed on the 2.0.7 reference, 2026-12-20,
/// `docs/protocol/http-api.md` "Search").
pub const GO_SEARCH_REQUEST: &str = "structs.SearchRequest";

/// The Go type a fuzzy search body decodes into (observed as
/// [`GO_SEARCH_REQUEST`]).
pub const GO_FUZZY_SEARCH_REQUEST: &str = "structs.FuzzySearchRequest";

/// The Go type of a body's `Context`, named in its type error (observed as
/// [`GO_SEARCH_REQUEST`]).
pub const GO_CONTEXT: &str = "structs.Context";

/// What a search looks in (recorded, Q138).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Context {
    /// Allocations, by ID.
    Allocs,
    /// Jobs, by ID.
    Jobs,
    /// Nodes, by ID.
    Nodes,
    /// Node pools, by name.
    NodePools,
    /// Evaluations, by ID.
    Evals,
    /// Deployments, by ID.
    Deployment,
    /// CSI plugins: ronin stores none (Q141).
    Plugins,
    /// CSI volumes: ronin stores none (Q141).
    Volumes,
    /// Scaling policies: ronin stores none (Q141).
    ScalingPolicy,
    /// Variables, by path.
    Vars,
    /// Namespaces, by name.
    Namespaces,
    /// Host volumes: ronin stores none (Q141).
    HostVolumes,
}

impl Context {
    /// Every context, in the order of the error text (recorded).
    pub const ALL: [Self; 12] = [
        Self::Allocs,
        Self::Jobs,
        Self::Nodes,
        Self::NodePools,
        Self::Evals,
        Self::Deployment,
        Self::Plugins,
        Self::Volumes,
        Self::ScalingPolicy,
        Self::Vars,
        Self::Namespaces,
        Self::HostVolumes,
    ];

    /// The context's name, in requests and as the answer's key.
    #[must_use]
    pub const fn key(self) -> &'static str {
        match self {
            Self::Allocs => "allocs",
            Self::Jobs => "jobs",
            Self::Nodes => "nodes",
            Self::NodePools => "node_pools",
            Self::Evals => "evals",
            Self::Deployment => "deployment",
            Self::Plugins => "plugins",
            Self::Volumes => "volumes",
            Self::ScalingPolicy => "scaling_policy",
            Self::Vars => "vars",
            Self::Namespaces => "namespaces",
            Self::HostVolumes => "host_volumes",
        }
    }

    /// The table the context reads, if ronin stores it.
    #[must_use]
    pub const fn table(self) -> Option<Table> {
        match self {
            Self::Allocs => Some(Table::Allocs),
            Self::Jobs => Some(Table::Jobs),
            Self::Nodes => Some(Table::Nodes),
            Self::NodePools => Some(Table::NodePools),
            Self::Evals => Some(Table::Evals),
            Self::Deployment => Some(Table::Deployment),
            Self::Vars => Some(Table::Variables),
            Self::Namespaces => Some(Table::Namespaces),
            Self::Plugins | Self::Volumes | Self::ScalingPolicy | Self::HostVolumes => None,
        }
    }

    /// Whether its IDs are UUIDs, which a prefix searches as hex (Q139).
    #[must_use]
    pub const fn is_uuid(self) -> bool {
        matches!(
            self,
            Self::Allocs | Self::Nodes | Self::Evals | Self::Deployment
        )
    }
}

/// The contexts a request searches: `all` or one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Contexts {
    /// Every context (`all`).
    All,
    /// One context.
    One(Context),
}

impl Contexts {
    /// The request's `Context`.
    ///
    /// # Errors
    /// [`ApiError::Refused`] with [`context_error`] for any other name,
    /// the empty one included (recorded).
    pub fn parse(name: &str) -> Result<Self, ApiError> {
        if name == "all" {
            return Ok(Self::All);
        }
        Context::ALL
            .into_iter()
            .find(|c| c.key() == name)
            .map(Self::One)
            .ok_or_else(|| ApiError::Refused(context_error(name)))
    }

    /// The contexts, in [`Context::ALL`]'s order.
    #[must_use]
    pub fn list(self) -> Vec<Context> {
        match self {
            Self::All => Context::ALL.to_vec(),
            Self::One(c) => vec![c],
        }
    }

    /// The answer's index: the highest index of the contexts' tables, 0
    /// for those ronin does not store (Q138).
    #[must_use]
    pub fn index(self, state: &ronin_state::State) -> u64 {
        let tables: Vec<Table> = self.list().into_iter().filter_map(Context::table).collect();
        state.max_index(&tables)
    }
}

/// The 500 text for the context `got` (recorded `context-bogus`).
#[must_use]
pub fn context_error(got: &str) -> String {
    let names: Vec<&str> = Context::ALL.iter().map(|c| c.key()).collect();
    format!(
        "context must be one of [{}] or 'all' for all contexts; got {}",
        names.join(" "),
        ronin_structs::go::quote(got)
    )
}

/// The namespaces a search covers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Scope {
    /// Every namespace (`*`).
    Any,
    /// One namespace.
    Namespace(String),
}

impl Scope {
    /// The scope of a request: the query's namespace, else the body's,
    /// else `default`; `*` is every one (module docs).
    #[must_use]
    pub fn of(query: Option<&str>, body: &str) -> Self {
        let name = query
            .filter(|ns| !ns.is_empty())
            .or(Some(body).filter(|ns| !ns.is_empty()))
            .unwrap_or(DEFAULT_NAMESPACE);
        if name == NAMESPACE_ANY {
            Self::Any
        } else {
            Self::Namespace(name.to_owned())
        }
    }

    /// Whether it covers `namespace`.
    #[must_use]
    pub fn covers(&self, namespace: &str) -> bool {
        match self {
            Self::Any => true,
            Self::Namespace(ns) => ns == namespace,
        }
    }
}

/// The two search requests, as Go decodes them (observed on the 2.0.7
/// reference, 2026-12-20, `docs/protocol/http-api.md` "Search").
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// `/v1/search`: `Prefix`, `Context`, `Namespace`; a `Text` is ignored.
    Prefix,
    /// `/v1/search/fuzzy`: `Text`, and also `Prefix`, `Context`,
    /// `Namespace`.
    Fuzzy,
}

impl Kind {
    /// The Go type the body decodes into.
    #[must_use]
    pub const fn go_type(self) -> &'static str {
        match self {
            Self::Prefix => GO_SEARCH_REQUEST,
            Self::Fuzzy => GO_FUZZY_SEARCH_REQUEST,
        }
    }
}

/// A search request's body: `Prefix`, `Text` (fuzzy only), `Context` and
/// `Namespace`; empty means not given.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Request {
    /// The prefix.
    pub prefix: String,
    /// The fuzzy search text.
    pub text: String,
    /// The context's name.
    pub context: String,
    /// The namespace.
    pub namespace: String,
}

/// Reads a search body of `kind` as Go's decoder reads it: field names
/// without case, a later duplicate replacing an earlier one, `null` an
/// empty value, other fields ignored (observed, [`Kind`]).
///
/// # Errors
/// Go's text for a body it cannot decode, or a field of the wrong type.
pub fn request(raw: &[u8], kind: Kind) -> Result<Request, String> {
    let members = match gojson::decode(raw)? {
        gojson::Node::Null => return Ok(Request::default()),
        gojson::Node::Object(members) => members,
        other => return Err(value_unmarshal(other.kind(), kind.go_type())),
    };
    let mut request = Request::default();
    for (key, node) in members {
        let (field, go_type, slot) = if fold_eq(&key, "Prefix") {
            ("Prefix", "string", &mut request.prefix)
        } else if kind == Kind::Fuzzy && fold_eq(&key, "Text") {
            ("Text", "string", &mut request.text)
        } else if fold_eq(&key, "Context") {
            ("Context", GO_CONTEXT, &mut request.context)
        } else if fold_eq(&key, "Namespace") {
            ("Namespace", "string", &mut request.namespace)
        } else {
            continue;
        };
        match node {
            gojson::Node::String(s) => *slot = s,
            gojson::Node::Null => slot.clear(),
            other => return Err(unmarshal(other.kind(), field, go_type)),
        }
    }
    Ok(request)
}

/// A prefix search's result.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SearchAnswer {
    /// The answer's index (Q138).
    pub index: u64,
    /// The matching IDs by context, `None` when none match.
    pub matches: BTreeMap<&'static str, Option<Vec<String>>>,
    /// Whether a context's IDs were cut short.
    pub truncations: BTreeMap<&'static str, bool>,
}

/// An object a search looks at.
#[derive(Debug, Clone, Copy)]
enum Object<'s> {
    Job(&'s Job),
    Variable(&'s Variable),
    Alloc(&'s Allocation),
    Eval(&'s Evaluation),
    Deployment(&'s Deployment),
    Node(&'s Node),
    NodePool(&'s NodePool),
    Namespace(&'s Namespace),
}

impl<'s> Object<'s> {
    /// The ID prefix search answers and objects are ordered by.
    fn id(self) -> &'s str {
        match self {
            Object::Job(j) => &j.id,
            Object::Variable(v) => &v.path,
            Object::Alloc(a) => &a.id,
            Object::Eval(e) => &e.id,
            Object::Deployment(d) => &d.id,
            Object::Node(n) => &n.id,
            Object::NodePool(p) => &p.name,
            Object::Namespace(n) => &n.name,
        }
    }
}

/// The first `bound` objects of `context` in `scope` whose ID starts with
/// `prefix`, in ID order. Each table is read in its own order; only the
/// objects of several namespaces are merged, keeping the first `bound` by
/// ID (a duplicate in namespace order).
fn objects<'s>(
    state: &'s ronin_state::State,
    scope: &'s Scope,
    context: Context,
    prefix: &'s str,
    bound: usize,
) -> Vec<Object<'s>> {
    let first = |objects: &mut dyn Iterator<Item = Object<'s>>| objects.take(bound).collect();
    // The first `bound` by ID, kept as the objects arrive: an object goes
    // after every kept one with its ID, so a duplicate stays in namespace
    // order, as a stable sort of the whole table would leave it.
    let merged = |objects: &mut dyn Iterator<Item = Object<'s>>| {
        let mut top: Vec<Object<'s>> = Vec::with_capacity(bound);
        for object in objects {
            let at = top.partition_point(|kept| kept.id() <= object.id());
            if at < bound {
                if top.len() == bound {
                    top.pop();
                }
                top.insert(at, object);
            }
        }
        top
    };
    let named = |object: &Object<'_>| object.id().starts_with(prefix);
    match (context, scope) {
        (Context::Jobs, Scope::Namespace(ns)) => {
            first(&mut state.jobs_by_prefix(ns, prefix).map(|j| Object::Job(j)))
        }
        (Context::Jobs, Scope::Any) => {
            merged(&mut state.jobs().map(|j| Object::Job(j)).filter(named))
        }
        (Context::Vars, Scope::Namespace(ns)) => first(
            &mut state
                .variables(Some(ns), prefix)
                .map(|v| Object::Variable(v)),
        ),
        (Context::Vars, Scope::Any) => {
            merged(&mut state.variables(None, prefix).map(|v| Object::Variable(v)))
        }
        (Context::Allocs, _) => first(
            &mut state
                .allocs_by_prefix(prefix)
                .filter(|a| scope.covers(&a.namespace))
                .map(|a| Object::Alloc(a)),
        ),
        (Context::Evals, _) => first(
            &mut state
                .evals_by_prefix(prefix)
                .filter(|e| scope.covers(&e.namespace))
                .map(|e| Object::Eval(e)),
        ),
        (Context::Deployment, _) => first(
            &mut state
                .deployments_by_prefix(prefix)
                .filter(|d| scope.covers(&d.namespace))
                .map(|d| Object::Deployment(d)),
        ),
        (Context::Nodes, _) => first(&mut state.nodes_by_prefix(prefix).map(|n| Object::Node(n))),
        (Context::NodePools, _) => first(
            &mut state
                .node_pools()
                .map(|p| Object::NodePool(p))
                .filter(named),
        ),
        (Context::Namespaces, _) => first(
            &mut state
                .namespaces()
                .map(|n| Object::Namespace(n))
                .filter(named),
        ),
        (
            Context::Plugins | Context::Volumes | Context::ScalingPolicy | Context::HostVolumes,
            _,
        ) => Vec::new(),
    }
}

/// The IDs of [`objects`].
fn ordered(
    state: &ronin_state::State,
    scope: &Scope,
    context: Context,
    prefix: &str,
    bound: usize,
) -> Vec<String> {
    objects(state, scope, context, prefix, bound)
        .into_iter()
        .map(|o| o.id().to_owned())
        .collect()
}

/// How a context searches a prefix (module docs).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Way {
    /// Every ID with the prefix.
    Lookup,
    /// The first [`LIMIT`] IDs with the prefix.
    Scan,
    /// Not at all: the context leaves the answer.
    Dropped,
}

/// How `context` searches `prefix`, under `all` or alone (module docs).
fn way(context: Context, prefix: &str, all: bool) -> Way {
    if context.is_uuid() {
        let digits: Vec<char> = prefix.chars().filter(|&c| c != '-').collect();
        if digits.len() % 2 == 1 {
            return Way::Scan;
        }
        if !digits.iter().all(char::is_ascii_hexdigit) {
            return Way::Dropped;
        }
    }
    if all { Way::Scan } else { Way::Lookup }
}

/// Prefix search: the IDs of `contexts` in `scope` that start with
/// `prefix` (module docs).
#[must_use]
pub fn prefix(
    state: &ronin_state::State,
    scope: &Scope,
    prefix: &str,
    contexts: Contexts,
) -> SearchAnswer {
    let mut answer = SearchAnswer {
        index: contexts.index(state),
        ..SearchAnswer::default()
    };
    for context in contexts.list() {
        // One more than the limit tells whether there are more.
        let (mut found, truncated) = match way(context, prefix, contexts == Contexts::All) {
            Way::Dropped => continue,
            Way::Scan => {
                let first = ordered(state, scope, context, "", LIMIT + 1);
                let truncated = first.len() > LIMIT;
                let found = first
                    .into_iter()
                    .take(LIMIT)
                    .filter(|id| id.starts_with(prefix))
                    .collect();
                (found, truncated)
            }
            Way::Lookup => {
                let found = ordered(state, scope, context, prefix, LIMIT + 1);
                let truncated = found.len() > LIMIT;
                (found, truncated)
            }
        };
        found.truncate(LIMIT);
        answer
            .matches
            .insert(context.key(), (!found.is_empty()).then_some(found));
        answer.truncations.insert(context.key(), truncated);
    }
    answer
}

/// The most matches a fuzzy search key answers (the `search` block's
/// documented `limit_results`; provisional: never reached first in the
/// recording, Q140).
pub const LIMIT_RESULTS: usize = 100;

/// The 500 text for a fuzzy search text of `got` characters (recorded
/// `fuzzy-short`).
#[must_use]
pub fn too_short(got: usize) -> String {
    format!("fuzzy search query must be at least {MIN_TERM} characters, got {got}")
}

/// One fuzzy search match: an `ID` and, except for namespaces, the
/// `Scope` that places it (recorded, Q140).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FuzzyMatch {
    /// The matched name.
    #[serde(rename = "ID")]
    pub id: String,
    /// Where it is: the namespace, the job, the group, the task, as the
    /// kind of match has them.
    #[serde(rename = "Scope", skip_serializing_if = "Option::is_none")]
    pub scope: Option<Vec<String>>,
}

/// A fuzzy search's result.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FuzzySearchAnswer {
    /// The answer's index (Q138).
    pub index: u64,
    /// The matches by key: a context, or one of the keys the jobs context
    /// derives (`groups`, `tasks`, `services`, `commands`, `images`).
    pub matches: BTreeMap<&'static str, Vec<FuzzyMatch>>,
    /// Whether a key's matches were cut short: every searched context, and
    /// a derived key when it is `true`.
    pub truncations: BTreeMap<&'static str, bool>,
}

/// A name an object offers to fuzzy search: its key, the name, and the parts
/// of the match's `Scope`, none for a match without one.
type Name<'s> = (&'static str, &'s str, [Option<&'s str>; 4]);

/// The `Scope` of `parts`.
fn place<const N: usize>(parts: [&str; N]) -> [Option<&str>; 4] {
    let mut parts = parts.into_iter();
    std::array::from_fn(|_| parts.next())
}

/// Hands `each` the names of `object` that fuzzy search matches:
///
/// - a job's ID, its groups, tasks, group and task services, task commands
///   (`Config.command`) and docker images (`Config.image`); recorded
///   (`fuzzy-alp`, `fuzzy-grp`, `fuzzy-task`, `fuzzy-svc-run`,
///   `fuzzy-sleep`) and observed on the 2.0.7 reference, 2026-12-20
///   (group services, images; `docs/protocol/http-api.md` "Search");
/// - a node pool's and a namespace's name, a variable's path (recorded
///   `fuzzy-emp-node-pools`, `fuzzy-app-namespaces`, `fuzzy-app-vars`);
/// - an evaluation's and a deployment's ID, with no `Scope` (observed, as
///   above); [`fuzzy`] looks these up by prefix;
/// - a node's and an allocation's name, Scope `[node ID]` and
///   `[namespace, allocation ID]` (public search API docs
///   <https://developer.hashicorp.com/nomad/api-docs/search>; provisional,
///   no recording shows them).
///
/// Task drivers' classes are not searched (open, Q140).
fn names<'s>(object: Object<'s>, each: &mut dyn FnMut(Name<'s>)) {
    match object {
        Object::Job(job) => {
            let ns = job.namespace.as_str();
            let id = job.id.as_str();
            each(("jobs", id, place([ns, id])));
            for group in job.task_groups.iter().flatten() {
                let g = group.name.as_str();
                each(("groups", g, place([ns, id])));
                for service in group.services.iter().flatten() {
                    each(("services", &service.name, place([ns, id, g])));
                }
                for task in group.tasks.iter().flatten() {
                    let t = task.name.as_str();
                    each(("tasks", t, place([ns, id, g])));
                    for service in task.services.iter().flatten() {
                        each(("services", &service.name, place([ns, id, g, t])));
                    }
                    let config = |key: &str| {
                        task.config
                            .as_ref()
                            .and_then(|c| c.get(key))
                            .and_then(ronin_structs::go::Opaque::as_str)
                    };
                    if let Some(command) = config("command") {
                        each(("commands", command, place([ns, id, g, t])));
                    }
                    if task.driver == DOCKER
                        && let Some(image) = config("image")
                    {
                        each(("images", image, place([ns, id, g, t])));
                    }
                }
            }
        }
        Object::Variable(v) => each(("vars", &v.path, place([&v.namespace, &v.path]))),
        Object::Alloc(a) => each(("allocs", &a.name, place([&a.namespace, &a.id]))),
        Object::Node(n) => each(("nodes", &n.name, place([&n.id]))),
        Object::NodePool(p) => each(("node_pools", &p.name, place([&p.name]))),
        Object::Namespace(n) => each(("namespaces", &n.name, place([]))),
        Object::Eval(e) => each(("evals", &e.id, place([]))),
        Object::Deployment(d) => each(("deployment", &d.id, place([]))),
    }
}

/// The only driver whose `Config.image` fuzzy search reads (observed on
/// the 2.0.7 reference, 2026-12-20: docker's is searched, `raw_exec`'s is
/// not; other drivers provisional).
const DOCKER: &str = "docker";

/// Where the case-folded `text` occurs in `name` and how long `name` is,
/// both in characters of the folded name, if it occurs: matched
/// literally, never as a pattern (Q140).
fn rank(name: &str, text: &str) -> Option<(usize, usize)> {
    let folded = name.to_lowercase();
    let at = folded
        .char_indices()
        .position(|(i, _)| folded.get(i..).is_some_and(|rest| rest.starts_with(text)))?;
    Some((at, folded.chars().count()))
}

/// A match with its rank: the position, the length, the name, and the parts
/// of its `Scope`.
type Ranked<'s> = (usize, usize, &'s str, [Option<&'s str>; 4]);

/// Sorts the matches of a key and keeps the first [`LIMIT_RESULTS`]; whether
/// there were more. Stable: equal names keep the scan's order
/// (`fuzzy-sleep`), also when more are added and it is cut again. An exact
/// match is the one at 0 with the text's length, so it comes first.
fn cut(ranked: &mut Vec<Ranked<'_>>) -> bool {
    ranked.sort_by(|a, b| (a.0, a.1, a.2).cmp(&(b.0, b.1, b.2)));
    let more = ranked.len() > LIMIT_RESULTS;
    ranked.truncate(LIMIT_RESULTS);
    more
}

/// The answered form of a match: the only place that copies it.
fn copied((_, _, id, place): Ranked<'_>) -> FuzzyMatch {
    #[cfg(test)]
    tests::COPIED.with(|n| n.set(n.get() + 1));
    let place: Vec<String> = place.into_iter().flatten().map(str::to_owned).collect();
    FuzzyMatch {
        id: id.to_owned(),
        scope: (!place.is_empty()).then_some(place),
    }
}

/// The contexts whose key `Matches` always holds, `[]` when nothing
/// matches (recorded `fuzzy-zzzz-all`, `fuzzy-alp-evals`,
/// `fuzzy-alp-deployment`; for volumes, scaling policies and host volumes
/// alone provisional, Q141).
const ALWAYS_LISTED: [Context; 5] = [
    Context::Evals,
    Context::Deployment,
    Context::Volumes,
    Context::ScalingPolicy,
    Context::HostVolumes,
];

/// Fuzzy search: the names of `contexts` in `scope` that contain `text`,
/// without case (module docs).
#[must_use]
pub fn fuzzy(
    state: &ronin_state::State,
    scope: &Scope,
    text: &str,
    contexts: Contexts,
) -> FuzzySearchAnswer {
    let text = text.to_lowercase();
    let mut answer = FuzzySearchAnswer {
        index: contexts.index(state),
        ..FuzzySearchAnswer::default()
    };
    let mut found: BTreeMap<&'static str, Vec<Ranked<'_>>> = BTreeMap::new();
    for context in contexts.list() {
        answer.truncations.insert(context.key(), false);
        if ALWAYS_LISTED.contains(&context) {
            found.entry(context.key()).or_default();
        }
        // Evaluations and deployments are looked up by an ID prefix
        // (observed; that a plain string prefix decides, not prefix
        // search's hex rule, is provisional, Q140); the others scan.
        let lookup = if matches!(context, Context::Evals | Context::Deployment) {
            text.as_str()
        } else {
            ""
        };
        // One more than the scan tells which keys it cut short. The 21st
        // object counts as a whole: a key is truncated when any of its
        // names matches (provisional, Q140).
        let scanned = objects(state, scope, context, lookup, LIMIT + 1);
        for (n, object) in scanned.into_iter().enumerate() {
            names(object, &mut |(key, id, place)| {
                let Some((at, length)) = rank(id, &text) else {
                    return;
                };
                if n == LIMIT {
                    answer.truncations.insert(key, true);
                    return;
                }
                let ranked = found.entry(key).or_default();
                ranked.push((at, length, id, place));
                // Not after each match: that would sort all the time.
                if ranked.len() == 2 * LIMIT_RESULTS {
                    cut(ranked);
                    answer.truncations.insert(key, true);
                }
            });
        }
    }
    for (key, mut ranked) in found {
        if cut(&mut ranked) {
            answer.truncations.insert(key, true);
        }
        answer
            .matches
            .insert(key, ranked.into_iter().map(copied).collect());
    }
    answer
}

/// A search's answer body (recorded shape).
#[derive(Debug, Serialize)]
struct Body<'a, M: Serialize> {
    #[serde(rename = "Index")]
    index: u64,
    #[serde(rename = "KnownLeader")]
    known_leader: bool,
    #[serde(rename = "LastContact")]
    last_contact: i64,
    #[serde(rename = "Matches")]
    matches: &'a M,
    #[serde(rename = "NextToken")]
    next_token: &'static str,
    #[serde(rename = "Truncations")]
    truncations: &'a BTreeMap<&'static str, bool>,
}

/// A search's 200: the body, the read's headers and `X-Nomad-LastContact:
/// 0` (recorded).
fn reply<M: Serialize>(
    api: &Api,
    index: u64,
    matches: &M,
    truncations: &BTreeMap<&'static str, bool>,
) -> Response {
    let body = Body {
        index,
        known_leader: api.known_leader(),
        last_contact: 0,
        matches,
        next_token: "",
        truncations,
    };
    let mut r = json_read(index, api.known_leader(), &body);
    r.headers_mut()
        .insert(HEADER_LAST_CONTACT, crate::blocking::last_contact(api));
    r
}

/// `PUT|POST /v1/search`: prefix search (module docs).
///
/// # Errors
/// [`ApiError::BadRequest`] for a body Go cannot decode;
/// [`ApiError::Refused`] for an unknown context.
pub async fn prefix_search(
    State(api): State<Api>,
    Query(given): Query<GivenNamespace>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let request = request(&body, Kind::Prefix).map_err(ApiError::BadRequest)?;
    let contexts = Contexts::parse(&request.context)?;
    let scope = Scope::of(given.namespace.as_deref(), &request.namespace);
    let state = api.reader().snapshot();
    let answer = prefix(&state, &scope, &request.prefix, contexts);
    Ok(reply(
        &api,
        answer.index,
        &answer.matches,
        &answer.truncations,
    ))
}

/// `PUT|POST /v1/search/fuzzy`: fuzzy search (module docs).
///
/// # Errors
/// [`ApiError::BadRequest`] for a body Go cannot decode;
/// [`ApiError::Refused`] for a text shorter than [`MIN_TERM`] characters,
/// then for an unknown context.
pub async fn fuzzy_search(
    State(api): State<Api>,
    Query(given): Query<GivenNamespace>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let request = request(&body, Kind::Fuzzy).map_err(ApiError::BadRequest)?;
    let length = request.text.chars().count();
    if length < MIN_TERM {
        return Err(ApiError::Refused(too_short(length)));
    }
    let contexts = Contexts::parse(&request.context)?;
    let scope = Scope::of(given.namespace.as_deref(), &request.namespace);
    let state = api.reader().snapshot();
    let answer = fuzzy(&state, &scope, &request.text, contexts);
    Ok(reply(
        &api,
        answer.index,
        &answer.matches,
        &answer.truncations,
    ))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // test-only
mod tests {
    use std::cell::Cell;

    use ronin_state::StateStore;
    use ronin_structs::{Service, Task, TaskGroup};

    use super::*;

    thread_local! {
        /// How many names this thread copied into a [`FuzzyMatch`].
        pub(super) static COPIED: Cell<usize> = const { Cell::new(0) };
    }

    // req: API-002 (only the matches a key answers are copied, and they are
    // the best ones: here the last ones of the scan; equal names keep its
    // order)
    #[test]
    fn fuzzy_copies_only_the_matches_it_answers() {
        let id = "j".repeat(1024);
        let task = |n: usize| Task {
            name: format!("task{:05}", 9_999 - n),
            services: Some(vec![Service {
                name: "task-service".into(),
                ..Default::default()
            }]),
            ..Default::default()
        };
        let mut store = StateStore::new();
        let mut txn = store.txn(5).unwrap();
        txn.upsert_job(Job {
            id: id.clone(),
            namespace: "default".into(),
            task_groups: Some(vec![TaskGroup {
                name: "g".into(),
                tasks: Some((0..10_000).map(task).collect()),
                ..Default::default()
            }]),
            ..Default::default()
        });
        txn.commit();
        let state = store.reader().snapshot();
        let answer = fuzzy(&state, &Scope::Any, "task", Contexts::One(Context::Jobs));
        let copied = COPIED.with(Cell::get);
        assert_eq!(copied, 2 * LIMIT_RESULTS, "one hundred for each key");

        let of_task = |name: &str, id: &str, more: &[&str]| FuzzyMatch {
            id: name.into(),
            scope: Some(
                ["default", id, "g"]
                    .iter()
                    .chain(more)
                    .map(|&part| part.to_owned())
                    .collect(),
            ),
        };
        let name = |n: usize| format!("task{n:05}");
        let best: Vec<_> = (0..100).map(|n| of_task(&name(n), &id, &[])).collect();
        assert_eq!(answer.matches["tasks"], best);
        let first: Vec<_> = (0..100)
            .map(|n| of_task("task-service", &id, &[&name(9_999 - n)]))
            .collect();
        assert_eq!(answer.matches["services"], first);
        let cut = BTreeMap::from([("jobs", false), ("services", true), ("tasks", true)]);
        assert_eq!(answer.truncations, cut);
    }
}
