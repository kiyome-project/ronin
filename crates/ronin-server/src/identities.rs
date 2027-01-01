//! Whose token it is, and what an identity says (ACL-004; `docs/protocol/rpc.md`
//! §4, "How identities are renewed and signed").
//!
//! A client sends its node's `SecretID` or the identity that a server signed for
//! the node. [`who`] tells for every method which node that is. An identity
//! counts for the node that it names, as long as the node has the secret that it
//! was signed for: a claim of ronin's own has the secret's hash. So whoever takes
//! the ID of a purged node, with another secret, is no holder of its identities.

use std::io::Write as _;
use std::sync::{Arc, Mutex, PoisonError};

use ronin_identity::SigningKey;
use ronin_state::State;
use ronin_structs::secret::{Secret, SecretBytes};
use ronin_structs::{Allocation, Node, WorkloadIdentity};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::nodes::known;
use crate::raft::hex;

/// For how many seconds an identity counts after its end, and before its start:
/// clocks differ (ronin's own rule, provisional).
pub const GRACE: i64 = 60;
/// Who an identity is for, unless a job says otherwise.
const AUDIENCE: &str = "nomadproject.io";
/// How long a node's identity lives in a pool that does not say.
const DEFAULT_TTL: i64 = 24 * 3600 * NANOS;
const NANOS: i64 = 1_000_000_000;
/// The identity that each task has.
pub const DEFAULT: &str = "default";

/// The group's key as it was last read.
type Read = (SecretBytes, Option<Arc<SigningKey>>);

/// The signing key of `state`, read anew only when its bytes are others than the
/// last time. `None` if there is none yet, or none that can be read: then stderr
/// says so, once.
#[must_use]
pub fn key(state: &State) -> Option<Arc<SigningKey>> {
    static READ: Mutex<Option<Read>> = Mutex::new(None);
    let stored = state.signing_key()?;
    let mut read = READ.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some((bytes, key)) = &*read
        && bytes == stored
    {
        return key.clone();
    }
    let key = SigningKey::from_pkcs8(stored.as_bytes()).map(Arc::new);
    if let Err(e) = &key {
        let _ = writeln!(
            std::io::stderr().lock(),
            "ronin: {e}; no identity is signed or taken"
        );
    }
    let key = key.ok();
    *read = Some((stored.clone(), key.clone()));
    key
}

/// From when until when an identity counts, in Unix seconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Span {
    /// When it was signed.
    pub iat: i64,
    /// Its end.
    pub exp: i64,
}

/// Whose a token is.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Who<'a> {
    /// This node's: its secret, or an identity with its span.
    Node(&'a Node, Option<Span>),
    /// An identity of a node that is not in the state.
    Gone,
    /// Nobody's, as far as this state can tell.
    Nobody,
}

/// Whether `token` is an identity by its form, and no secret of a node.
#[must_use]
pub fn is_identity(token: &Secret) -> bool {
    token.as_str().split('.').count() == 3
}

/// What a node's identity says of it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeClaims {
    aud: String,
    iat: i64,
    nbf: i64,
    exp: i64,
    jti: String,
    sub: String,
    nomad_node_id: String,
    nomad_node_pool: String,
    nomad_node_datacenter: String,
    /// The hash of the node's secret.
    ronin_node_secret: String,
}

fn secret_hash(secret: &Secret) -> String {
    hex(&Sha256::digest(secret.as_bytes()).into())
}

/// Whose `token` is at `now`, in Unix seconds, by `state`. A request that names a
/// node passes its ID as `named`: any other node's token is nobody's then.
///
/// A token of a job's task is no node's. Nor is one that the state's key did not
/// sign; a server that has no key yet, or another one, has to ask its leader.
#[must_use]
pub fn who<'a>(state: &'a State, token: &Secret, now: i64, named: Option<&str>) -> Who<'a> {
    if !is_identity(token) {
        let node = match named {
            Some(id) => known(state, id, token).ok(),
            // shortcut: of two nodes with one secret only the first is found; refuse a taken secret at the registration if that turns up.
            None => state.nodes_by_secret(token).next().map(AsRef::as_ref),
        };
        let node = node.filter(|_| !token.is_empty());
        return node.map_or(Who::Nobody, |node| Who::Node(node, None));
    }
    let claims = key(state).and_then(|key| key.verify::<NodeClaims>(token.as_str()).ok());
    let Some(c) = claims.filter(|c| c.counts(now)) else {
        return Who::Nobody;
    };
    if named.is_some_and(|id| id != c.nomad_node_id) {
        return Who::Nobody;
    }
    let Some(node) = state.node(&c.nomad_node_id) else {
        return Who::Gone;
    };
    // Compared as secrets are.
    let hash = Secret::from(secret_hash(&node.secret_id));
    if node.secret_id.is_empty() || hash != Secret::from(c.ronin_node_secret) {
        return Who::Nobody;
    }
    let (iat, exp) = (c.iat, c.exp);
    Who::Node(node, Some(Span { iat, exp }))
}

impl NodeClaims {
    /// Whether these are a node's, and count at `now`.
    fn counts(&self, now: i64) -> bool {
        let soon = now.saturating_add(GRACE);
        let id = &self.nomad_node_id;
        self.aud == AUDIENCE
            && !id.is_empty()
            && self.sub.starts_with("node:")
            && self.sub.ends_with(&format!(":{id}:{DEFAULT}"))
            && self.iat <= soon
            && self.nbf <= soon
            && now <= self.exp.saturating_add(GRACE)
    }

    /// Of `node` in `region`, signed at `now`, in Unix nanoseconds, with the ID
    /// `jti`. It lives for as long as the node's pool in `state` says.
    #[must_use]
    pub fn new(state: &State, region: &str, node: &Node, now: i64, jti: String) -> Self {
        let pool = &node.node_pool;
        let ttl = state.node_pool(pool).map_or(0, |p| p.node_identity_ttl);
        let ttl = if ttl == 0 { DEFAULT_TTL } else { ttl };
        let (iat, exp) = (seconds(now), seconds(now.saturating_add(ttl)));
        Self {
            aud: AUDIENCE.to_owned(),
            iat,
            nbf: iat,
            exp,
            jti,
            sub: format!("node:{region}:{pool}:{}:{DEFAULT}", node.id),
            nomad_node_id: node.id.clone(),
            nomad_node_pool: pool.clone(),
            nomad_node_datacenter: node.datacenter.clone(),
            ronin_node_secret: secret_hash(&node.secret_id),
        }
    }
}

fn seconds(nanos: i64) -> i64 {
    nanos.div_euclid(NANOS)
}

/// Whether a node that called with a token of this `span` at `now`, in Unix
/// seconds, gets a new identity unasked: with its secret (`None`) always, with an
/// identity once less than a third of its time is left (recorded).
#[must_use]
pub fn renews(span: Option<Span>, now: i64) -> bool {
    span.is_none_or(|Span { iat, exp }| {
        exp.saturating_sub(now).saturating_mul(3) < exp.saturating_sub(iat)
    })
}

/// What the identity of a task says of it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskClaims {
    /// A text, or a list of several.
    aud: Value,
    iat: i64,
    nbf: i64,
    /// Only with a `ttl`.
    #[serde(skip_serializing_if = "Option::is_none")]
    exp: Option<i64>,
    jti: String,
    sub: String,
    nomad_allocation_id: String,
    nomad_job_id: String,
    nomad_namespace: String,
    nomad_task: String,
}

impl TaskClaims {
    /// Of the `task` of `alloc` in `region`, signed at `now`, in Unix nanoseconds,
    /// with the ID `jti`: as `identity` of the job says, or the one that each task
    /// has.
    #[must_use]
    pub fn new(
        region: &str,
        alloc: &Allocation,
        task: &str,
        identity: Option<&WorkloadIdentity>,
        now: i64,
        jti: String,
    ) -> Self {
        let Allocation {
            id,
            namespace,
            job_id,
            task_group,
            ..
        } = alloc;
        let name = identity.map_or(DEFAULT, |i| &i.name);
        let aud = match identity.and_then(|i| i.audience.as_deref()) {
            None | Some([]) => AUDIENCE.into(),
            Some([one]) => one.as_str().into(),
            Some(many) => many.into(),
        };
        let ttl = identity.map(|i| i.ttl).filter(|ttl| *ttl != 0);
        Self {
            aud,
            iat: seconds(now),
            nbf: seconds(now),
            exp: ttl.map(|ttl| seconds(now.saturating_add(ttl))),
            jti,
            sub: format!("{region}:{namespace}:{job_id}:{task_group}:{task}:{name}"),
            nomad_allocation_id: id.clone(),
            nomad_job_id: job_id.clone(),
            nomad_namespace: namespace.clone(),
            nomad_task: task.to_owned(),
        }
    }

    /// Its end, in Unix seconds.
    #[must_use]
    pub fn exp(&self) -> Option<i64> {
        self.exp
    }
}
