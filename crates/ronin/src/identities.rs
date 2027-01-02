//! Signs the identities that a client is given (ACL-004, WIRE-001;
//! `docs/protocol/rpc.md` §4, "How identities are renewed and signed"): that of
//! its node, and those of its tasks. Whose a token is, and what an identity says:
//! [`ronin_server::identities`].
//!
//! A signature takes most of a millisecond, so it is made on a blocking thread,
//! and for a caller that is still there.

use std::sync::Arc;

use indexmap::IndexMap;
use ronin_identity::{MAX_TOKEN, SigningKey};
use ronin_server::identities::{NodeClaims, TaskClaims};
use ronin_state::State;
use ronin_structs::go::GoTime;
use ronin_structs::secret::Secret;
use ronin_structs::{
    Allocation, Node, RejectedTaskIdentity, SignedTaskIdentity, Task, TaskGroup,
    TaskIdentityRequest,
};
use serde::Serialize;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

use crate::node_rpc::NodeRpc;

/// How many threads of this server sign at once for tasks, and as many again for
/// nodes (provisional).
pub(crate) const SIGNERS: usize = 4;

/// How many tokens a thread signs before it is looked whether anybody still wants
/// them.
const AT_ONCE: usize = 16;
/// How many identities one answer may have (provisional).
pub(crate) const MAX_SIGNATURES: usize = 4096;
/// Over [`MAX_SIGNATURES`].
pub(crate) const ERR_SIGNATURES: &str = "too many identities for one answer; ask for fewer";
/// There is no key yet, or none that can be read.
pub(crate) const ERR_NO_KEY: &str = "no identity can be signed now";
/// `Alloc.SignIdentities` without an entry (recorded).
pub(crate) const ERR_NO_IDENTITIES: &str = "no identities requested";

/// Why an entry of `Alloc.SignIdentities` is not signed (recorded).
pub(crate) const ERR_NO_ALLOC: &str = "allocation not found";
const ERR_NO_TASK: &str = "task not found";
const ERR_NO_IDENTITY: &str = "identity not found";
/// The same, but ronin's own: no server would take the token.
const ERR_LONG: &str = "identity is too long";

/// The tokens with `claims`, in their order. Drop the future when nobody wants
/// them any more: what is being signed is finished, and no more begun.
async fn signed<C>(
    signers: &Arc<Semaphore>,
    key: &Arc<SigningKey>,
    claims: Vec<C>,
) -> Result<Vec<Secret>, String>
where
    C: Serialize + Send + 'static,
{
    let mut tokens = Vec::with_capacity(claims.len());
    let mut claims = claims.into_iter();
    loop {
        let some: Vec<_> = claims.by_ref().take(AT_ONCE).collect();
        if some.is_empty() {
            return Ok(tokens);
        }
        let turn = Arc::clone(signers).acquire_owned().await;
        let turn = turn.map_err(|_| ERR_NO_KEY)?;
        let key = Arc::clone(key);
        let signing = tokio::task::spawn_blocking(move || {
            let _turn = turn;
            let signed = some.iter().map(|c| key.sign(c).map(Secret::from));
            signed.collect::<Result<Vec<_>, _>>()
        });
        let signed = signing.await.map_err(|_| ERR_NO_KEY)?;
        tokens.extend(signed.map_err(|e| e.to_string())?);
    }
}

/// The group of `alloc`, in the job that it carries.
pub(crate) fn group(alloc: &Allocation) -> Option<&TaskGroup> {
    let groups = alloc.job.as_ref().and_then(|job| job.task_groups.as_ref());
    groups.and_then(|all| all.iter().find(|g| g.name == alloc.task_group))
}

/// The tasks of `alloc`.
fn tasks(alloc: &Allocation) -> &[Task] {
    let tasks = group(alloc).and_then(|g| g.tasks.as_deref());
    tasks.unwrap_or_default()
}

/// Identities of tasks that are not signed yet.
pub(crate) struct Unsigned {
    key: Arc<SigningKey>,
    claims: Vec<TaskClaims>,
    /// The bytes of the tokens.
    pub(crate) size: usize,
}

impl Unsigned {
    pub(crate) fn new(key: Arc<SigningKey>) -> Self {
        Self {
            key,
            claims: Vec::new(),
            size: 0,
        }
    }

    /// Adds one; `false` if it would be too long for a token.
    fn add(&mut self, claims: TaskClaims) -> Result<bool, String> {
        let Ok(len) = self.key.token_len(&claims) else {
            return Ok(false);
        };
        if self.claims.len() == MAX_SIGNATURES {
            return Err(ERR_SIGNATURES.to_owned());
        }
        self.size += len;
        self.claims.push(claims);
        Ok(true)
    }

    pub(crate) async fn signed(self, signers: &Arc<Semaphore>) -> Result<Vec<Secret>, String> {
        signed(signers, &self.key, self.claims).await
    }
}

/// What becomes of an entry of `Alloc.SignIdentities`: signed, with its end, or why
/// not.
pub(crate) type Judged = Result<Option<i64>, &'static str>;

impl NodeRpc {
    /// The time in Unix nanoseconds.
    fn nanos(&self) -> i64 {
        let now = self.api.clock.now().as_nanosecond();
        now.try_into().unwrap_or(i64::MAX)
    }

    fn jti(&self) -> String {
        self.api.ids.generate().to_string()
    }

    /// A new identity of `node`, signed with `key`; `None` if it cannot be, or if the
    /// caller `left` before its turn.
    pub(crate) async fn node_identity(
        &self,
        state: &State,
        node: &Node,
        key: &Arc<SigningKey>,
        left: &CancellationToken,
    ) -> Option<Secret> {
        let region = &self.api.region;
        let claims = NodeClaims::new(state, region, node, self.nanos(), self.jti());
        tokio::select! {
            // Looked at each time, so also when a thread is free.
            biased;
            () = left.cancelled() => None,
            tokens = signed(&self.node_signers, key, vec![claims]) => tokens.ok()?.pop(),
        }
    }

    /// Adds the identity `default` of each task of `alloc` to `all`; the names of
    /// the tasks. One whose token would be too long has none.
    pub(crate) fn defaults(
        &self,
        alloc: &Allocation,
        all: &mut Unsigned,
    ) -> Result<Vec<String>, String> {
        let mut names = Vec::new();
        for task in tasks(alloc) {
            let (name, region) = (&task.name, &self.api.region);
            let claims = TaskClaims::new(region, alloc, name, None, self.nanos(), self.jti());
            if all.add(claims)? {
                names.push(name.clone());
            }
        }
        Ok(names)
    }

    /// Adds to `all` what `entry` asks for of `alloc`.
    pub(crate) fn asked_for(
        &self,
        entry: &TaskIdentityRequest,
        alloc: &Allocation,
        all: &mut Unsigned,
    ) -> Result<Judged, String> {
        let name = &entry.workload_identifier;
        let Some(task) = tasks(alloc).iter().find(|t| &t.name == name) else {
            return Ok(Err(ERR_NO_TASK));
        };
        // 0 is a task. `default` comes with the allocation, and is not in the list.
        let mut identities = task.identities.iter().flatten();
        let identity = identities.find(|i| i.name == entry.identity_name);
        let Some(identity) = identity.filter(|_| entry.workload_type == 0) else {
            return Ok(Err(ERR_NO_IDENTITY));
        };
        // Only the job's size bounds the audience, and each entry would copy it; the
        // other texts are in the request, or names with a limit. In JSON each text has
        // 3 bytes more.
        let audience = identity.audience.iter().flatten();
        let bytes = audience.take(MAX_TOKEN).map(|text| text.len() + 3);
        if bytes.sum::<usize>() > MAX_TOKEN {
            return Ok(Err(ERR_LONG));
        }
        let (region, identity) = (&self.api.region, Some(identity));
        let claims = TaskClaims::new(region, alloc, name, identity, self.nanos(), self.jti());
        let exp = claims.exp();
        Ok(if all.add(claims)? {
            Ok(exp)
        } else {
            Err(ERR_LONG)
        })
    }
}

/// The identities of an allocation: `names` with the next of `tokens`.
pub(crate) fn by_name(
    names: Vec<String>,
    tokens: &mut impl Iterator<Item = Secret>,
) -> Option<IndexMap<String, Secret>> {
    let all: IndexMap<_, _> = names.into_iter().zip(tokens).collect();
    (!all.is_empty()).then_some(all)
}

/// The lists of an answer to `Alloc.SignIdentities`; each is nil without an entry.
pub(crate) fn lists(
    entries: &[TaskIdentityRequest],
    judged: Vec<Judged>,
    tokens: Vec<Secret>,
) -> (
    Option<Vec<SignedTaskIdentity>>,
    Option<Vec<RejectedTaskIdentity>>,
) {
    let (mut signed, mut rejected) = (Vec::new(), Vec::new());
    let mut tokens = tokens.into_iter();
    for (entry, judged) in entries.iter().cloned().zip(judged) {
        let TaskIdentityRequest {
            alloc_id,
            identity_name,
            interpolated_workload_identifier,
            workload_identifier,
            workload_type,
        } = entry;
        match judged {
            Ok(exp) => signed.push(SignedTaskIdentity {
                alloc_id,
                identity_name,
                interpolated_workload_identifier,
                workload_identifier,
                workload_type,
                jwt: tokens.next().unwrap_or_default(),
                expiration: exp.map_or_else(GoTime::default, |exp| GoTime::from_unix(exp, 0)),
            }),
            Err(reason) => rejected.push(RejectedTaskIdentity {
                alloc_id,
                identity_name,
                interpolated_workload_identifier,
                workload_identifier,
                workload_type,
                reason: reason.to_owned(),
            }),
        }
    }
    (
        (!signed.is_empty()).then_some(signed),
        (!rejected.is_empty()).then_some(rejected),
    )
}

#[cfg(test)]
pub(crate) mod tests {
    #![allow(clippy::unwrap_used, clippy::panic, clippy::indexing_slicing)] // test-only

    use super::*;
    use crate::node_rpc::tests::{
        ID, Kept, OTHER, SECRET, alloc, allocs, beat, fetch, heartbeat, leading_over, now, read,
        reading, register, report, request, says, told, update,
    };
    use crate::node_rpc::{NodeRpc, WAITS};
    use crate::rpc::ERR_NO_ROOM;
    use indexmap::IndexMap;
    use kiyome_core::IdGen as _;
    use kiyome_rpc::Body;
    use kiyome_testkit::{FakeClock, SeqIdGen};
    use ronin_identity::SigningKey;
    use ronin_rpc::{METHOD_UPDATE_STATUS, encode};
    use ronin_server::commit::Write;
    use ronin_server::nodes::{ERR_NODE_GONE, ERR_PERMISSION, ERR_SECRET};
    use ronin_state::{StateStore, Txn};
    use ronin_structs::go::GoTime;
    use ronin_structs::secret::Secret;
    use ronin_structs::{
        AllocSignIdentitiesRequest, AllocSignIdentitiesResponse, Allocation, AllocsGetRequest,
        AllocsGetResponse, Job, Node, NodePool, NodeRegisterRequest, NodeSpecificRequest,
        NodeUpdateResponse, NodeUpdateStatusRequest, RejectedTaskIdentity, Task, TaskGroup,
        TaskIdentityRequest, WorkloadIdentity,
    };
    use serde::Serializer;
    use serde_json::{Value, json};
    use std::pin::pin;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, LazyLock};
    use std::time::Duration;

    /// When a [`FakeClock`] starts.
    const START: i64 = 1_767_225_600;
    const DAY: u64 = 86_400;
    const NANOS: i64 = 1_000_000_000;

    pub(crate) static KEY: LazyLock<SigningKey> = LazyLock::new(|| SigningKey::generate().unwrap());
    static ANOTHER: LazyLock<SigningKey> = LazyLock::new(|| SigningKey::generate().unwrap());

    /// A leader that writes, with [`KEY`] and what `before` writes.
    pub(crate) fn signing(before: impl FnOnce(&mut Txn<'_>)) -> (NodeRpc, FakeClock) {
        with_key(KEY.pkcs8().ok(), before)
    }

    fn with_key(key: Option<Vec<u8>>, before: impl FnOnce(&mut Txn<'_>)) -> (NodeRpc, FakeClock) {
        let mut store = StateStore::new();
        let mut txn = store.next_txn();
        if let Some(key) = key {
            txn.set_missing_signing_key(key.into());
        }
        before(&mut txn);
        txn.commit();
        let mut rpc = leading_over(store);
        let clock = FakeClock::default();
        rpc.api.clock = Arc::new(clock.clone());
        (rpc, clock)
    }

    /// A server whose state the test writes, which has [`KEY`] since index 6.
    fn kept_with_key() -> (NodeRpc, Arc<Kept>, FakeClock) {
        let (rpc, kept, clock) = reading();
        kept.at(6, |txn| {
            txn.set_missing_signing_key(KEY.pkcs8().unwrap().into());
        });
        (rpc, kept, clock)
    }

    /// The registration of a node that runs a version that takes identities.
    fn versioned(token: impl Into<Secret>) -> NodeRegisterRequest {
        let mut req = request();
        req.auth_token = token.into();
        let attributes = req.node.as_mut().unwrap().attributes.as_mut();
        attributes
            .unwrap()
            .insert("nomad.version".into(), "2.0.7".into());
        req
    }

    /// The node of [`versioned`], as a state has it.
    pub(crate) fn the_node() -> Node {
        Node {
            node_pool: "default".into(),
            ..*versioned("").node.unwrap()
        }
    }

    fn pool(ttl: i64) -> NodePool {
        NodePool {
            name: "default".into(),
            node_identity_ttl: ttl,
            ..NodePool::default()
        }
    }

    fn says_ready(token: &Secret) -> NodeUpdateStatusRequest {
        NodeUpdateStatusRequest {
            auth_token: token.clone(),
            ..heartbeat("ready")
        }
    }

    /// The identity in an answer that must have one.
    fn identity(answer: Result<NodeUpdateResponse, String>) -> Secret {
        let token = answer.unwrap().signed_identity.expect("an identity");
        assert_eq!(format!("{token:?}"), "<secret>");
        token
    }

    fn claims(token: &Secret) -> Value {
        KEY.verify(token.as_str()).unwrap()
    }

    /// The claims of `token` with `change`, signed by `key`.
    fn changed(key: &SigningKey, token: &Secret, change: impl FnOnce(&mut Value)) -> Secret {
        let mut claims = claims(token);
        change(&mut claims);
        key.sign(&claims).unwrap().into()
    }

    /// An allocation of [`ID`] whose job has two tasks in its group, and another
    /// group. The task `t` has the identities `extra`, which ends, and `plain`.
    pub(crate) fn with_job(id: &str, index: u64) -> Allocation {
        let extra = WorkloadIdentity {
            name: "extra".into(),
            audience: Some(vec!["a.example".into()]),
            ttl: 60 * NANOS,
            ..WorkloadIdentity::default()
        };
        let plain = WorkloadIdentity {
            name: "plain".into(),
            audience: Some(vec!["a".into(), "b".into()]),
            ..WorkloadIdentity::default()
        };
        let task = |name: &str, identities| Task {
            name: name.into(),
            identities,
            ..Task::default()
        };
        let group = |name: &str, tasks| TaskGroup {
            name: name.into(),
            tasks: Some(tasks),
            ..TaskGroup::default()
        };
        let job = Job {
            id: "j".into(),
            namespace: "default".into(),
            task_groups: Some(vec![
                group("other", vec![task("no", None)]),
                group(
                    "g",
                    vec![task("t", Some(vec![extra, plain])), task("u", None)],
                ),
            ]),
            ..Job::default()
        };
        Allocation {
            namespace: "default".into(),
            job_id: "j".into(),
            task_group: "g".into(),
            job: Some(Arc::new(job)),
            client_status: "pending".into(),
            desired_status: "run".into(),
            create_index: index,
            ..alloc(id, ID, index)
        }
    }

    async fn fetched(rpc: &NodeRpc, req: &AllocsGetRequest) -> Result<AllocsGetResponse, String> {
        let body = Body::new(encode(req).unwrap());
        let answer = rpc.asked::<AllocsGetRequest>(body, None);
        let answer = tokio::time::timeout(Duration::from_secs(20), answer).await;
        let answer = answer.unwrap().map_err(|e| e.text)?;
        assert_eq!(answer.charged(), answer.len());
        Ok(ronin_rpc::decode(&answer).unwrap())
    }

    /// An entry for the identity `name` of a task.
    pub(crate) fn entry(alloc: &str, task: &str, name: &str) -> TaskIdentityRequest {
        TaskIdentityRequest {
            alloc_id: alloc.into(),
            workload_identifier: task.into(),
            identity_name: name.into(),
            ..TaskIdentityRequest::default()
        }
    }

    /// As a client asks that has seen `seen`.
    pub(crate) fn sign(
        token: impl Into<Secret>,
        seen: u64,
        entries: Vec<TaskIdentityRequest>,
    ) -> AllocSignIdentitiesRequest {
        AllocSignIdentitiesRequest {
            region: "global".into(),
            identities: Some(entries),
            auth_token: token.into(),
            allow_stale: true,
            min_query_index: seen,
            ..AllocSignIdentitiesRequest::default()
        }
    }

    async fn signed(
        rpc: &NodeRpc,
        req: &AllocSignIdentitiesRequest,
    ) -> Result<AllocSignIdentitiesResponse, String> {
        let body = Body::new(encode(req).unwrap());
        let answer = rpc.asked::<AllocSignIdentitiesRequest>(body, None);
        let answer = tokio::time::timeout(Duration::from_secs(20), answer).await;
        let answer = answer.unwrap().map_err(|e| e.text)?;
        assert_eq!(answer.charged(), answer.len());
        let answer: AllocSignIdentitiesResponse = ronin_rpc::decode(&answer).unwrap();
        assert!(answer.known_leader);
        Ok(answer)
    }

    /// The index, what was signed as `allocation/task/name`, and what was not with
    /// its reason.
    pub(crate) type Short = (u64, Vec<String>, Vec<(String, String)>);

    pub(crate) fn short(
        answer: Result<AllocSignIdentitiesResponse, String>,
    ) -> Result<Short, String> {
        let answer = answer?;
        let name = |a: &str, t: &str, i: &str| format!("{a}/{t}/{i}");
        let signed = answer.signed_identities.into_iter().flatten();
        let signed = signed.map(|s| {
            let sub = claims(&s.jwt)["sub"].as_str().unwrap().to_owned();
            assert!(
                sub.ends_with(&format!(":{}:{}", s.workload_identifier, s.identity_name)),
                "{sub}"
            );
            name(&s.alloc_id, &s.workload_identifier, &s.identity_name)
        });
        let rejected = answer.rejections.into_iter().flatten();
        let rejected = rejected.map(|r| {
            let of = name(&r.alloc_id, &r.workload_identifier, &r.identity_name);
            (of, r.reason)
        });
        Ok((answer.index, signed.collect(), rejected.collect()))
    }

    const NO_ALLOC: &str = "allocation not found";

    /// All of `ids` are rejections, for the identity of [`extra`].
    #[allow(clippy::unnecessary_wraps)] // compared with one that may fail
    pub(crate) fn none(index: u64, ids: &[&str]) -> Result<Short, String> {
        let why = |id: &&str| (format!("{id}/t/extra"), NO_ALLOC.to_owned());
        Ok((index, vec![], ids.iter().map(why).collect()))
    }

    /// All of `ids` are signed.
    #[allow(clippy::unnecessary_wraps)] // as above
    pub(crate) fn some(index: u64, ids: &[&str]) -> Result<Short, String> {
        let of = |id: &&str| format!("{id}/t/extra");
        Ok((index, ids.iter().map(of).collect(), vec![]))
    }

    /// A question for the identity `extra` of each of `ids`.
    fn extra(seen: u64, ids: &[&str]) -> AllocSignIdentitiesRequest {
        let entries = ids.iter().map(|id| entry(id, "t", "extra"));
        sign(SECRET, seen, entries.collect())
    }

    /// What each method but `Node.GetClientAllocs` says to `token`: a heartbeat, a
    /// registration, a fetch, a request to sign and a report.
    async fn each(rpc: &NodeRpc, token: &Secret) -> [Result<(), String>; 5] {
        let fetch = AllocsGetRequest {
            auth_token: token.clone(),
            ..fetch(&["a"], 0)
        };
        let sign = sign(token.clone(), 0, vec![entry("a", "t", "extra")]);
        let update = ronin_structs::AllocUpdateRequest {
            auth_token: token.clone(),
            ..update(vec![says("a", "running")])
        };
        let own = |answer: Option<Vec<Allocation>>| assert_eq!(answer.unwrap().len(), 1);
        [
            beat(rpc, &says_ready(token)).await.map(drop),
            register(rpc, &versioned(token.clone())).await.map(drop),
            fetched(rpc, &fetch).await.map(|a| own(a.allocs)),
            short(signed(rpc, &sign).await).map(|(_, signed, _)| assert_eq!(signed.len(), 1)),
            report(rpc, &update).await.map(drop),
        ]
    }

    fn all(why: &str) -> [Result<(), String>; 5] {
        [(); 5].map(|()| Err(why.to_owned()))
    }

    /// A read with `token` by a client that has seen `seen`.
    fn reads(token: &Secret, seen: u64) -> NodeSpecificRequest {
        NodeSpecificRequest {
            auth_token: token.clone(),
            ..read(seen)
        }
    }

    async fn write(rpc: &NodeRpc, write: Write) {
        rpc.api.log.write(write).await.unwrap();
    }

    fn purge() -> Write {
        Write::NodePurge {
            node_id: ID.into(),
            recorded: true,
        }
    }

    // req: ACL-004, WIRE-001 (each row of the recorded table, "When the server
    // signs one": an empty token, the secret, an identity in its last third, and
    // one when the client asks for it. None without `nomad.version`)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn who_gets_an_identity() {
        let (rpc, clock) = signing(|_| {});
        let first = identity(register(&rpc, &versioned("")).await);
        let told = claims(&first);
        assert_eq!(told["nomad_node_id"], ID);
        assert_eq!(told["iat"], START);
        assert_eq!(told["exp"], START + 86_400);
        assert_eq!(told["sub"], format!("node:global:default:{ID}:default"));
        // A client that has started again, and one with its secret.
        let secret = Secret::from(SECRET);
        let second = identity(register(&rpc, &versioned("")).await);
        let third = identity(register(&rpc, &versioned(SECRET)).await);
        let fourth = identity(beat(&rpc, &says_ready(&secret)).await);
        let tokens = [&first, &second, &third, &fourth];
        let ids = tokens.map(|t| claims(t)["jti"].as_str().unwrap().to_owned());
        let ids: std::collections::BTreeSet<_> = ids.into();
        assert_eq!(ids.len(), 4, "each a new one");

        let young = async |want| {
            let beat = beat(&rpc, &says_ready(&first)).await.unwrap();
            assert_eq!(beat.signed_identity.is_some(), want);
            let again = register(&rpc, &versioned(first.clone())).await.unwrap();
            assert_eq!(again.signed_identity.is_some(), want);
            assert_eq!((beat.index, again.index), (0, 0));
        };
        young(false).await;
        let force = NodeUpdateStatusRequest {
            force_identity_renewal: true,
            ..says_ready(&first)
        };
        identity(beat(&rpc, &force).await);
        // A third is left, and then less.
        clock.advance(Duration::from_secs(DAY / 3 * 2));
        young(false).await;
        clock.advance(Duration::from_secs(1));
        young(true).await;

        // A node that does not say its version.
        let (rpc, _) = signing(|_| {});
        let bare = register(&rpc, &request()).await.unwrap();
        assert_eq!(bare.signed_identity, None);
        for token in [SECRET.into(), first] {
            let force = NodeUpdateStatusRequest {
                force_identity_renewal: true,
                ..says_ready(&token)
            };
            assert_eq!(beat(&rpc, &force).await.unwrap().signed_identity, None);
        }
    }

    // req: ACL-004 (the pool as it is says how long an identity lives; one that no
    // client can use ends no server)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_pool_says_how_long_an_identity_lives() {
        for (ttl, want) in [
            (60 * NANOS, 60),
            (0, 86_400),
            (1, 0),
            (-1, -1),
            (i64::MIN, i64::MIN / NANOS),
            (i64::MAX, i64::MAX / NANOS - START),
        ] {
            let (rpc, _) = signing(|txn| txn.upsert_node_pool(pool(ttl)));
            let token = identity(register(&rpc, &versioned("")).await);
            let lives = claims(&token)["exp"].as_i64().unwrap() - START;
            assert!((lives - want).abs() <= 1, "{ttl}: {lives}");
        }
    }

    // req: ACL-004, SEC-004, WIRE-001 (every method takes the identity of the node,
    // also one that was replaced, until 60 s after its end; then all refuse it
    // alike. The secret goes on)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_identity_is_taken_until_its_end() {
        let (rpc, clock) = signing(|txn| txn.upsert_alloc(with_job("a", 1)));
        let old = identity(register(&rpc, &versioned("")).await);
        clock.advance(Duration::from_secs(DAY + 59));
        let new = identity(beat(&rpc, &says_ready(&old)).await);
        let takes = [(); 5].map(|()| Ok(()));
        for _ in 0..2 {
            assert_eq!(each(&rpc, &old).await, takes);
            assert!(allocs(&rpc, reads(&old, 0)).await.is_ok());
            clock.advance(Duration::from_secs(1));
        }
        assert_eq!(each(&rpc, &old).await, all(ERR_PERMISSION));
        for seen in [0, 1, 100] {
            let refused = allocs(&rpc, reads(&old, seen)).await;
            assert_eq!(refused, Err(ERR_PERMISSION.to_owned()));
        }
        for token in [new, SECRET.into()] {
            assert_eq!(each(&rpc, &token).await, takes);
            assert!(allocs(&rpc, reads(&token, 0)).await.is_ok());
        }
    }

    // req: ACL-004, SEC-004 (what another key signed, the identity of a task, one
    // without the claim of the secret and one of another node are taken nowhere)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn another_identity_is_refused() {
        let (rpc, _) = signing(|txn| txn.upsert_alloc(with_job("a", 1)));
        let good = identity(register(&rpc, &versioned("")).await);
        let of_task = fetched(&rpc, &fetch(&["a"], 0)).await.unwrap();
        let of_task = of_task.allocs.unwrap().remove(0).signed_identities;
        let of_task = of_task.unwrap().swap_remove("t").unwrap();
        let without = changed(&KEY, &good, |c| {
            c.as_object_mut().unwrap().remove("ronin_node_secret");
        });
        let altered = {
            let (rest, _) = good.as_str().rsplit_once('.').unwrap();
            let (_, other) = of_task.as_str().rsplit_once('.').unwrap();
            format!("{rest}.{other}").into()
        };
        let tokens = [
            changed(&ANOTHER, &good, |_| {}),
            of_task,
            without,
            altered,
            "a.b.c".into(),
            "other".into(),
        ];
        for token in tokens {
            assert_eq!(each(&rpc, &token).await, all(ERR_PERMISSION));
            let refused = allocs(&rpc, reads(&token, 0)).await;
            assert_eq!(refused, Err(ERR_PERMISSION.to_owned()));
        }

        // One of this node says nothing for another one.
        write(
            &rpc,
            Write::UpsertNode(Box::new(Node {
                id: OTHER.into(),
                secret_id: "its own".into(),
                ..the_node()
            })),
        )
        .await;
        let other_beat = NodeUpdateStatusRequest {
            node_id: OTHER.into(),
            ..says_ready(&good)
        };
        let refused = Err(ERR_PERMISSION.to_owned());
        assert_eq!(beat(&rpc, &other_beat).await, refused);
        let mut other = versioned(good.clone());
        let node = other.node.as_mut().unwrap();
        (node.id, node.secret_id) = (OTHER.into(), "its own".into());
        assert_eq!(register(&rpc, &other).await, refused);
        let other = NodeSpecificRequest {
            node_id: OTHER.into(),
            ..reads(&good, 0)
        };
        assert_eq!(allocs(&rpc, other).await, Err(ERR_PERMISSION.to_owned()));
    }

    // req: ACL-004, SEC-004, WIRE-001 (ronin's rule: a registration comes with an
    // empty token, or for a node that is there with its secret or its identity.
    // What is refused writes nothing)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_registration_needs_the_right_token() {
        let (rpc, _) = signing(|_| {});
        let refused = Err(ERR_PERMISSION.to_owned());
        let other = {
            let (rpc, _) = signing(|_| {});
            identity(register(&rpc, &versioned("")).await)
        };
        for token in [SECRET.into(), Secret::from("x"), other] {
            let new = register(&rpc, &versioned(token)).await;
            assert_eq!(new, refused, "it is not there yet");
        }
        assert_eq!(rpc.api.log.reader().snapshot().index(), 1);
        let token = identity(register(&rpc, &versioned("")).await);
        let altered = format!("{}A", token.as_str());
        for wrong in ["x".to_owned(), altered, format!("{SECRET}0")] {
            assert_eq!(register(&rpc, &versioned(wrong)).await, refused);
        }
        // The node's secret has to be right whatever the token is.
        for token in ["", SECRET, token.as_str()] {
            let mut req = versioned(token);
            req.node.as_mut().unwrap().secret_id = "other".into();
            assert_eq!(register(&rpc, &req).await, Err(ERR_SECRET.to_owned()));
        }
        assert_eq!(rpc.api.log.reader().snapshot().index(), 2);
        for token in ["", SECRET, token.as_str()] {
            register(&rpc, &versioned(token)).await.unwrap();
        }
    }

    // req: ACL-004, WIRE-001 (as recorded: a node notes the key of its identity. A
    // renewal writes it only if the key is another one; the answer has the index)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_renewal_writes_only_another_key() {
        let (rpc, _) = signing(|txn| {
            txn.upsert_node_pool(pool(0));
            txn.upsert_node(Node {
                identity_signing_key_id: "before".into(),
                computed_class: ronin_server::nodes::computed_class(&the_node()),
                ..the_node()
            });
        });
        let noted = || {
            let state = rpc.api.log.reader().snapshot();
            state.node(ID).unwrap().identity_signing_key_id.clone()
        };
        let secret = Secret::from(SECRET);
        let token = signed_by_key(&rpc);
        let quiet = beat(&rpc, &says_ready(&token)).await.unwrap();
        assert_eq!((quiet.index, &*noted()), (0, "before"));
        let renewed = beat(&rpc, &says_ready(&secret)).await.unwrap();
        assert_eq!((renewed.index, renewed.node_modify_index), (2, 2));
        assert_eq!(noted(), KEY.key_id());
        for token in [&secret, &token] {
            assert_eq!(beat(&rpc, &says_ready(token)).await.unwrap().index, 0);
            let again = register(&rpc, &versioned(token.clone())).await.unwrap();
            assert_eq!(again.index, 0);
        }
        // So does a registration that changes nothing else.
        let state = rpc.api.log.reader().snapshot();
        let node = Node {
            identity_signing_key_id: "before".into(),
            ..Node::clone(state.node(ID).unwrap())
        };
        write(&rpc, Write::UpsertNode(Box::new(node))).await;
        let quiet = register(&rpc, &versioned(token)).await.unwrap();
        assert_eq!((quiet.index, &*noted()), (0, "before"));
        assert_eq!(register(&rpc, &versioned("")).await.unwrap().index, 4);
        assert_eq!(noted(), KEY.key_id());
    }

    /// An identity of the node in the state of `rpc`, as another server signed it.
    pub(crate) fn signed_by_key(rpc: &NodeRpc) -> Secret {
        let state = rpc.api.reader().snapshot();
        let now = rpc.api.clock.now().as_second() * NANOS;
        let node = state.node(ID).unwrap();
        let claims = ronin_server::identities::NodeClaims::new(
            &state,
            "global",
            node,
            now,
            "another".into(),
        );
        KEY.sign(&claims).unwrap().into()
    }

    // req: ACL-004, WIRE-001 (as recorded: the identity of a purged node gets `node
    // not found` with a heartbeat, and its read waits until the node is there
    // again, or its time is over. All else refuses it, as it does the secret)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_identity_of_a_purged_node() {
        let (rpc, clock) = signing(|txn| {
            txn.upsert_node(the_node());
            txn.upsert_alloc(with_job("a", 1));
        });
        let token = signed_by_key(&rpc);
        write(&rpc, purge()).await;
        let mut want = all(ERR_PERMISSION);
        want[0] = Err(ERR_NODE_GONE.to_owned());
        assert_eq!(each(&rpc, &token).await, want);
        assert_eq!(each(&rpc, &SECRET.into()).await, all(ERR_PERMISSION));
        for seen in [0, 2] {
            let mut call = pin!(allocs(&rpc, reads(&token, seen)));
            assert_eq!(now(&mut call).await, None);
            clock.advance(Duration::from_mins(6));
            assert_eq!(call.await, Err(ERR_NODE_GONE.to_owned()));
        }
        let mut call = pin!(allocs(&rpc, reads(&token, 2)));
        let mut first = pin!(allocs(&rpc, reads(&token, 0)));
        assert_eq!(now(&mut call).await, None);
        assert_eq!(now(&mut first).await, None);
        register(&rpc, &versioned("")).await.unwrap();
        // The same node, with the same secret: its identity counts again.
        for answer in [call.await, first.await] {
            assert_eq!(answer.unwrap().allocs.unwrap().len(), 1);
        }
        assert_eq!(each(&rpc, &token).await, [(); 5].map(|()| Ok(())));
    }

    // req: ACL-004, SEC-004 (who takes the ID of a purged node with a secret of its
    // own is not the holder of its identities)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_identity_does_not_pass_to_another_secret() {
        let (rpc, _) = signing(|txn| {
            txn.upsert_node(the_node());
            txn.upsert_alloc(with_job("a", 1));
        });
        let token = signed_by_key(&rpc);
        write(&rpc, purge()).await;
        let mut call = pin!(allocs(&rpc, reads(&token, 2)));
        assert_eq!(now(&mut call).await, None);
        let mut other = versioned("");
        other.node.as_mut().unwrap().secret_id = "another".into();
        register(&rpc, &other).await.unwrap();
        let refused = Err(ERR_PERMISSION.to_owned());
        assert_eq!(call.await, refused, "it was waiting");
        assert_eq!(allocs(&rpc, reads(&token, 2)).await, refused);
        let mut want = all(ERR_PERMISSION);
        want[1] = Err(ERR_SECRET.to_owned());
        assert_eq!(each(&rpc, &token).await, want);
    }

    // req: ACL-004, WIRE-001 (as recorded: a read that is open at the purge ends
    // without an error and without allocations. An identity that runs out while a
    // read waits does not end it)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_read_with_an_identity_waits() {
        let (rpc, kept, clock) = kept_with_key();
        kept.at(7, |txn| {
            txn.upsert_node_pool(pool(60 * NANOS));
            txn.upsert_node(the_node());
        });
        let token = signed_by_key(&rpc);
        let fetch = AllocsGetRequest {
            auth_token: token.clone(),
            ..fetch(&["a"], 7)
        };
        let sign = sign(token.clone(), 7, vec![entry("a", "t", "extra")]);
        let mut call = pin!(allocs(&rpc, reads(&token, 7)));
        let mut whole = pin!(fetched(&rpc, &fetch));
        let mut jwt = pin!(signed(&rpc, &sign));
        assert_eq!(now(&mut call).await, None);
        assert_eq!(now(&mut whole).await, None);
        assert!(now(&mut jwt).await.is_none());
        clock.advance(Duration::from_secs(200));
        assert_eq!(now(&mut call).await, None);
        kept.at(8, |txn| txn.upsert_alloc(with_job("a", 8)));
        assert_eq!(call.await, Ok(told(8, &["a"])));
        assert_eq!(whole.await.unwrap().index, 8);
        assert_eq!(short(jwt.await), some(8, &["a"]));
        let refused = allocs(&rpc, reads(&token, 8)).await;
        assert_eq!(refused, Err(ERR_PERMISSION.to_owned()));

        let token = signed_by_key(&rpc);
        let mut call = pin!(allocs(&rpc, reads(&token, 8)));
        assert_eq!(now(&mut call).await, None);
        kept.purge(9);
        assert_eq!(call.await, Ok(told(8, &[])));

        // Another one took the ID meanwhile.
        kept.at(10, |txn| txn.upsert_node(the_node()));
        let mut call = pin!(allocs(&rpc, reads(&token, 10)));
        assert_eq!(now(&mut call).await, None);
        let secret_id = "another".into();
        let another = Node {
            secret_id,
            ..the_node()
        };
        kept.at(11, |txn| txn.upsert_node(another));
        assert_eq!(call.await, Err(ERR_PERMISSION.to_owned()));
    }

    // req: ACL-004, WIRE-001 (`Node.GetClientAllocs` goes by `AuthToken` alone, as
    // recorded)
    #[tokio::test]
    async fn a_read_goes_by_its_token() {
        let (rpc, _, _) = kept_with_key();
        for (secret, token, taken) in [
            ("", SECRET, true),
            ("other", SECRET, true),
            (SECRET, "", false),
            (SECRET, "other", false),
        ] {
            let req = NodeSpecificRequest {
                secret_id: secret.into(),
                ..reads(&token.into(), 0)
            };
            assert_eq!(allocs(&rpc, req).await.is_ok(), taken, "{secret} {token}");
        }
    }

    // req: ACL-004 (without a key, or with one that cannot be read, nothing is
    // signed, no identity is taken, and all else goes on with the secret)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_server_without_a_key_signs_nothing() {
        for key in [None, Some(b"no key".to_vec())] {
            let (rpc, _) = with_key(key, |txn| txn.upsert_alloc(with_job("a", 1)));
            let first = register(&rpc, &versioned("")).await.unwrap();
            assert_eq!(first.signed_identity, None);
            let secret = Secret::from(SECRET);
            let force = NodeUpdateStatusRequest {
                force_identity_renewal: true,
                ..says_ready(&secret)
            };
            let forced = beat(&rpc, &force).await.unwrap();
            assert_eq!((forced.signed_identity, forced.index), (None, 0));
            let mut want = [(); 5].map(|()| Ok(()));
            want[3] = Err(ERR_NO_KEY.to_owned());
            assert_eq!(each(&rpc, &secret).await, want);
            let whole = fetched(&rpc, &fetch(&["a"], 0)).await.unwrap();
            assert_eq!(whole.allocs.unwrap()[0].signed_identities, None);
            let token = signed_by_key(&rpc);
            assert_eq!(each(&rpc, &token).await, all(ERR_PERMISSION));
            // What is refused needs no key.
            let refused = signed(&rpc, &extra(0, &["x"])).await;
            // The report was the last write to an allocation.
            assert_eq!(short(refused), none(3, &["x"]));
        }
    }

    // req: ACL-004, WIRE-001 (as recorded: each allocation comes with the identity
    // `default` of each of its tasks, one that ended too; the state has none)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fetched_allocation_has_its_identities() {
        let (rpc, kept, _) = kept_with_key();
        let ended = Allocation {
            desired_status: "stop".into(),
            client_status: "complete".into(),
            ..with_job("b", 8)
        };
        kept.at(8, |txn| {
            txn.upsert_alloc(with_job("a", 8));
            txn.upsert_alloc(ended);
        });
        let answer = fetched(&rpc, &fetch(&["a", "b"], 0)).await.unwrap();
        let zero = AllocsGetResponse::default().signed_identities;
        assert_eq!(answer.signed_identities, zero, "nil, as recorded");
        let allocs = answer.allocs.unwrap();
        for (got, id) in allocs.iter().zip(["a", "b"]) {
            let tokens = got.signed_identities.as_ref().unwrap();
            assert_eq!(tokens.keys().collect::<Vec<_>>(), ["t", "u"]);
            for (task, token) in tokens {
                let mut told = claims(token);
                let jti = told.as_object_mut().unwrap().remove("jti");
                assert!(jti.is_some_and(|jti| jti != ""));
                let want = json!({
                    "aud": "nomadproject.io", "iat": START, "nbf": START,
                    "sub": format!("global:default:j:g:{task}:default"),
                    "nomad_allocation_id": id, "nomad_job_id": "j",
                    "nomad_namespace": "default", "nomad_task": task,
                });
                assert_eq!(told, want);
            }
            assert!(!format!("{got:?}").contains("eyJ"));
        }
        let state = kept_state(&rpc);
        assert!(state.iter().all(|a| a.signed_identities.is_none()));
        // An allocation without news is not signed again.
        let quiet = fetch(&["a"], 8);
        assert!(now(&mut pin!(fetched(&rpc, &quiet))).await.is_none());
    }

    fn kept_state(rpc: &NodeRpc) -> Vec<Arc<Allocation>> {
        rpc.api.reader().snapshot().allocs().cloned().collect()
    }

    // req: ACL-004, WIRE-001 (each row of the recorded table of
    // `Alloc.SignIdentities`, and the claims)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_identities_of_tasks_are_signed() {
        let (rpc, kept, _) = kept_with_key();
        kept.at(8, |txn| txn.upsert_alloc(with_job("a", 8)));
        let ask = async |token: &str, entries: Vec<TaskIdentityRequest>| {
            signed(&rpc, &sign(token, 7, entries)).await
        };
        let both = vec![entry("a", "t", "extra"), entry("a", "t", "plain")];
        for token in [SECRET.to_owned(), signed_by_key(&rpc).as_str().to_owned()] {
            let answer = ask(&token, both.clone()).await.unwrap();
            assert_eq!((answer.index, &answer.rejections), (8, &None));
            let two = answer.signed_identities.unwrap();
            assert_eq!(two.len(), 2);
            let (extra, plain) = (&two[0], &two[1]);
            assert_eq!(extra.expiration, GoTime::from_unix(START + 60, 0));
            assert_eq!(plain.expiration, GoTime::default());
            assert_eq!((&*extra.identity_name, extra.workload_type), ("extra", 0));
            let of = claims(&extra.jwt);
            assert_eq!(of["sub"], "global:default:j:g:t:extra");
            assert_eq!(of["aud"], "a.example");
            assert_eq!(of["exp"], START + 60);
            assert_eq!(of["nomad_allocation_id"], "a");
            let of = claims(&plain.jwt);
            assert_eq!((&of["aud"], &of["exp"]), (&json!(["a", "b"]), &Value::Null));
        }
        let service = TaskIdentityRequest {
            workload_type: 1,
            ..entry("a", "t", "extra")
        };
        for (entry, why) in [
            (entry("nope", "t", "extra"), NO_ALLOC),
            (entry("a", "nope", "extra"), "task not found"),
            // Of another group.
            (entry("a", "no", "extra"), "task not found"),
            (entry("a", "t", "nope"), "identity not found"),
            (entry("a", "t", "default"), "identity not found"),
            (entry("a", "u", "extra"), "identity not found"),
            (service, "identity not found"),
        ] {
            let right = both[0].clone();
            let answer = ask(SECRET, vec![right, entry.clone()]).await.unwrap();
            assert_eq!(answer.signed_identities.unwrap().len(), 1, "{entry:?}");
            let want = RejectedTaskIdentity {
                alloc_id: entry.alloc_id,
                workload_identifier: entry.workload_identifier,
                workload_type: entry.workload_type,
                identity_name: entry.identity_name,
                interpolated_workload_identifier: entry.interpolated_workload_identifier,
                reason: why.into(),
            };
            assert_eq!(answer.rejections, Some(vec![want]));
        }
        let empty = Err(ERR_NO_IDENTITIES.to_owned());
        for seen in [0, 100] {
            assert_eq!(
                short(signed(&rpc, &sign(SECRET, seen, vec![])).await),
                empty
            );
            for token in ["", "other", "a.b.c"] {
                let refused = Err(ERR_PERMISSION.to_owned());
                let none = signed(&rpc, &sign(token, seen, vec![])).await;
                assert_eq!(short(none), refused);
                let one = signed(&rpc, &sign(token, seen, both.clone())).await;
                assert_eq!(short(one), refused);
            }
        }
        // No token is in a text.
        let odd = encode(&IndexMap::from([("Identities", SECRET)])).unwrap();
        let refused = rpc
            .asked::<AllocSignIdentitiesRequest>(Body::new(odd), None)
            .await;
        let text = refused.unwrap_err().text;
        assert!(!text.contains("5ec2e700"), "{text}");
        let asked = sign(signed_by_key(&rpc), 0, both);
        let answer = signed(&rpc, &asked).await.unwrap();
        for shown in [format!("{asked:?}"), format!("{answer:?}")] {
            assert!(!shown.contains("eyJ"), "{shown}");
        }
    }

    // req: ACL-004, WIRE-001 (as recorded: the highest `CreateIndex` of those asked
    // for is the index of an answer, which has all of them once that is news; else
    // none is found, at the index of the last write to any allocation. One of
    // another node is as one that does not exist: ronin's own rule)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_index_of_signed_identities() {
        let (rpc, kept, _) = kept_with_key();
        kept.at(9, |txn| {
            let changed = Allocation {
                create_index: 7,
                ..with_job("a", 9)
            };
            txn.upsert_alloc(changed);
        });
        kept.at(10, |txn| txn.upsert_alloc(with_job("b", 10)));
        kept.at(20, |txn| {
            txn.upsert_alloc(Allocation {
                node_id: OTHER.into(),
                ..with_job("x", 20)
            });
        });
        kept.at(21, |_| {});
        for (seen, ids, want) in [
            (0, &["a"][..], some(7, &["a"])),
            (6, &["a"], some(7, &["a"])),
            (7, &["a"], none(20, &["a"])),
            (9, &["a", "b"], some(10, &["a", "b"])),
            (10, &["a", "b"], none(20, &["a", "b"])),
            (0, &["nope"], none(20, &["nope"])),
            (0, &["x"], none(20, &["x"])),
            (19, &["x"], none(20, &["x"])),
            (0, &["a", "x"], {
                let (index, signed, _) = some(7, &["a"]).unwrap();
                Ok((index, signed, none(0, &["x"]).unwrap().2))
            }),
            (19, &["a", "x"], none(20, &["a", "x"])),
        ] {
            for allow_stale in [true, false] {
                let req = AllocSignIdentitiesRequest {
                    allow_stale,
                    ..extra(seen, ids)
                };
                assert_eq!(short(signed(&rpc, &req).await), want, "{seen} {ids:?}");
            }
        }
    }

    // req: ACL-004, WIRE-001 (what ends a wait, as recorded: a write to one of those
    // asked for, or any write if one of them does not exist; else its time, 5
    // minutes for 0 and up to a sixteenth more)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_request_to_sign_waits() {
        let (rpc, kept, clock) = kept_with_key();
        kept.at(8, |txn| {
            txn.upsert_alloc(with_job("a", 8));
            txn.upsert_alloc(with_job("b", 8));
        });
        let asked = extra(8, &["a"]);
        let mut call = pin!(signed(&rpc, &asked));
        assert!(now(&mut call).await.is_none());
        kept.at(9, |txn| txn.upsert_alloc(with_job("b", 9)));
        assert!(now(&mut call).await.is_none(), "another one");
        kept.at(10, |txn| {
            txn.upsert_alloc(Allocation {
                create_index: 8,
                ..with_job("a", 10)
            });
        });
        assert_eq!(short(call.await), none(10, &["a"]));

        let asked = extra(10, &["nope"]);
        let mut call = pin!(signed(&rpc, &asked));
        assert!(now(&mut call).await.is_none());
        kept.at(11, |txn| txn.upsert_alloc(alloc("x", OTHER, 11)));
        assert_eq!(short(call.await), none(11, &["nope"]));
        // One that is made meanwhile.
        let asked = extra(11, &["new"]);
        let mut call = pin!(signed(&rpc, &asked));
        assert!(now(&mut call).await.is_none());
        kept.at(12, |txn| txn.upsert_alloc(with_job("new", 12)));
        assert_eq!(short(call.await), some(12, &["new"]));

        let asked = extra(12, &["a"]);
        let mut call = pin!(signed(&rpc, &asked));
        assert!(now(&mut call).await.is_none());
        clock.advance(Duration::from_secs(299));
        assert!(now(&mut call).await.is_none());
        clock.advance(Duration::from_secs(20));
        assert_eq!(short(call.await), none(12, &["a"]));

        let asked = extra(12, &["a"]);
        let mut call = pin!(signed(&rpc, &asked));
        assert!(now(&mut call).await.is_none());
        kept.purge(13);
        assert_eq!(short(call.await), Err(ERR_PERMISSION.to_owned()));
    }

    // req: ACL-004, WIRE-001 (what the signatures of one answer cost is bounded
    // before they are made, by their number and their bytes; over it there is an
    // error, and no part of an answer)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_signatures_of_an_answer_are_bounded() {
        let (mut rpc, kept, _) = kept_with_key();
        let many = |id: &str, tasks: usize, index| {
            let mut alloc = with_job(id, index);
            let job = Arc::make_mut(alloc.job.as_mut().unwrap());
            let task = |n: usize| Task {
                name: n.to_string(),
                ..Task::default()
            };
            job.task_groups.as_mut().unwrap()[1].tasks = Some((0..tasks).map(task).collect());
            alloc
        };
        kept.at(8, |txn| {
            txn.upsert_alloc(with_job("a", 8));
            txn.upsert_alloc(many("half", MAX_SIGNATURES / 2 + 1, 8));
            txn.upsert_alloc(many("rest", MAX_SIGNATURES / 2, 8));
        });
        // All threads are taken, so whatever waits has passed the bounds.
        let signers = Arc::clone(&rpc.signers);
        let threads = signers.acquire_many(4).await.unwrap();
        let over = Err(ERR_SIGNATURES.to_owned());
        let refused = fetched(&rpc, &fetch(&["half", "rest"], 0)).await;
        assert_eq!(refused, over);
        let entries = |n: usize| vec![entry("a", "t", "extra"); n];
        let refused = signed(&rpc, &sign(SECRET, 0, entries(MAX_SIGNATURES + 1))).await;
        assert_eq!(short(refused), Err(ERR_SIGNATURES.to_owned()));
        let most = sign(SECRET, 0, entries(MAX_SIGNATURES));
        let fetch_one = fetch(&["a"], 0);
        {
            let mut most = pin!(signed(&rpc, &most));
            assert!(now(&mut most).await.is_none());
            let mut one = pin!(fetched(&rpc, &fetch_one));
            assert!(now(&mut one).await.is_none());
        }
        let free = rpc.replies.available_permits();
        assert_eq!(free, crate::rpc::RPC_REPLY_BUDGET, "they went away");
        drop(threads);
        assert_eq!(signers.available_permits(), 4, "and nothing signs for them");

        // The bytes: an answer that has room, and one byte less.
        let body = Body::new(encode(&fetch_one).unwrap());
        let len = rpc
            .asked::<AllocsGetRequest>(body, None)
            .await
            .unwrap()
            .len();
        rpc.replies = Arc::new(tokio::sync::Semaphore::new(len));
        assert!(fetched(&rpc, &fetch_one).await.is_ok());
        rpc.replies = Arc::new(tokio::sync::Semaphore::new(len - 1));
        let no_room = Err(ERR_NO_ROOM.to_owned());
        assert_eq!(fetched(&rpc, &fetch_one).await, no_room);
        let _threads = signers.acquire_many(4).await.unwrap();
        // Known before the first is signed.
        rpc.replies = Arc::new(tokio::sync::Semaphore::new(len - 500));
        assert_eq!(fetched(&rpc, &fetch_one).await, no_room);
        rpc.replies = Arc::new(tokio::sync::Semaphore::new(len / 2));
        let refused = signed(&rpc, &sign(SECRET, 0, entries(10))).await;
        assert_eq!(short(refused), Err(ERR_NO_ROOM.to_owned()));
        assert_eq!(rpc.replies.available_permits(), len / 2);
    }

    // req: ACL-004 (ronin's own: a task whose identity no server would take, for its
    // length, gets none, and the others get theirs)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_identity_that_is_too_long_is_not_signed() {
        let (rpc, kept, _) = kept_with_key();
        let long = "t".repeat(12_000);
        let mut alloc = with_job("a", 8);
        let job = Arc::make_mut(alloc.job.as_mut().unwrap());
        let tasks = job.task_groups.as_mut().unwrap()[1].tasks.as_mut();
        tasks.unwrap()[0].name.clone_from(&long);
        kept.at(8, |txn| txn.upsert_alloc(alloc));
        let whole = fetched(&rpc, &fetch(&["a"], 0)).await.unwrap();
        let tokens = whole.allocs.unwrap()[0].signed_identities.clone().unwrap();
        assert_eq!(tokens.keys().collect::<Vec<_>>(), ["u"]);
        let answer = signed(&rpc, &sign(SECRET, 0, vec![entry("a", &long, "extra")])).await;
        let answer = answer.unwrap();
        assert_eq!(answer.signed_identities, None);
        assert_eq!(answer.rejections.unwrap()[0].reason, ERR_LONG);

        // They count as the others do.
        let mut alloc = with_job("b", 9);
        let job = Arc::make_mut(alloc.job.as_mut().unwrap());
        let tasks = job.task_groups.as_mut().unwrap()[1].tasks.as_mut();
        tasks.unwrap()[0].identities.as_mut().unwrap()[0].audience = Some(vec![long]);
        kept.at(9, |txn| txn.upsert_alloc(alloc));
        for (n, refused) in [(MAX_SIGNATURES, false), (MAX_SIGNATURES + 1, true)] {
            let asked = sign(SECRET, 0, vec![entry("b", "t", "extra"); n]);
            let answer = signed(&rpc, &asked).await;
            assert_eq!(answer.is_err(), refused, "{n}");
            if let Err(why) = answer {
                assert_eq!(why, ERR_SIGNATURES);
            }
        }
    }

    // req: ACL-004 (an audience over the limit of a token is refused by its length:
    // 4096 entries for one of 1 MB would be 4 GB of claims)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_long_audience_makes_no_claims() {
        let (mut rpc, kept, _) = kept_with_key();
        for (i, audience) in [
            vec!["a".repeat(1 << 20)],
            vec!["a".repeat(9_000); 2],
            vec![String::new(); 6_000],
        ]
        .into_iter()
        .enumerate()
        {
            let index = 8 + i as u64;
            let mut alloc = with_job("a", index);
            let job = Arc::make_mut(alloc.job.as_mut().unwrap());
            let tasks = job.task_groups.as_mut().unwrap()[1].tasks.as_mut();
            tasks.unwrap()[0].identities.as_mut().unwrap()[0].audience = Some(audience);
            kept.at(index, |txn| txn.upsert_alloc(alloc));
            rpc.api.ids = Arc::new(SeqIdGen::default());
            let asked = sign(SECRET, 0, vec![entry("a", "t", "extra"); 2]);
            let answer = signed(&rpc, &asked).await.unwrap();
            assert_eq!(answer.signed_identities, None);
            let why: Vec<_> = answer.rejections.unwrap();
            assert!(why.iter().all(|r| r.reason == ERR_LONG), "{why:?}");
            // Each claims would have taken one.
            let first = SeqIdGen::default().generate().to_string();
            assert_eq!(rpc.jti(), first, "{i}");
        }
    }

    // req: ACL-004, WIRE-001 (signatures hold up no heartbeat: nodes have signers of
    // their own, and a node's timer starts anew before its identity is signed)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn signing_holds_up_no_heartbeat() {
        let (rpc, _) = signing(|txn| {
            txn.upsert_node(Node {
                identity_signing_key_id: KEY.key_id().into(),
                ..the_node()
            });
        });
        let leader = rpc.api.leader.as_ref().unwrap();
        let due = || leader.read(|l| l.heartbeats().next_deadline()).unwrap();
        let heartbeat = says_ready(&SECRET.into());
        let _tasks = rpc.signers.acquire_many(4).await.unwrap();
        // A new leader gives it 5 minutes, and a heartbeat at most 30 s.
        let before = due();
        let nodes = rpc.node_signers.acquire_many(4).await.unwrap();
        let mut call = pin!(beat(&rpc, &heartbeat));
        assert!(now(&mut call).await.is_none(), "it waits for a signer");
        assert!(due() < before, "the timer does not");
        drop(nodes);
        let answer = tokio::time::timeout(Duration::from_secs(20), call).await;
        let answer = answer.expect("a signer for nodes is free");
        assert_eq!(answer.as_ref().unwrap().index, 0, "nothing was written");
        identity(answer);
    }

    // req: ACL-004, WIRE-001 (what a client sent is written also when it left, but
    // nothing is signed for it)
    #[tokio::test]
    async fn a_client_that_left_gets_no_identity() {
        let (rpc, _) = signing(|txn| txn.upsert_node(the_node()));
        let left = CancellationToken::new();
        left.cancel();
        let body = encode(&heartbeat("initializing")).unwrap();
        let answer = rpc
            .call(
                METHOD_UPDATE_STATUS,
                &body,
                false,
                &rpc.patience(None),
                &left,
            )
            .await;
        let answer: NodeUpdateResponse = ronin_rpc::decode(&answer.unwrap()).unwrap();
        assert_eq!(answer.signed_identity, None);
        let state = rpc.api.log.reader().snapshot();
        assert_eq!(state.node(ID).unwrap().status, "initializing");
    }

    // req: ACL-004, WIRE-001 (a client that goes away: what is being signed for it
    // ends, and no more is begun)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn nothing_is_signed_for_nobody() {
        /// Counts how often it is signed.
        struct Counted(Arc<AtomicUsize>);
        impl Serialize for Counted {
            fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                self.0.fetch_add(1, Ordering::SeqCst);
                s.serialize_unit()
            }
        }
        let signers = Arc::new(Semaphore::new(4));
        let count = Arc::new(AtomicUsize::new(0));
        let claims = (0..MAX_SIGNATURES).map(|_| Counted(Arc::clone(&count)));
        let key = Arc::new(SigningKey::from_pkcs8(&KEY.pkcs8().unwrap()).unwrap());
        {
            let mut call = pin!(super::signed(&signers, &key, claims.collect()));
            assert!(now(&mut call).await.is_none());
            assert_eq!(signers.available_permits(), 3, "it has begun");
        }
        // Whoever waits for a permit gets it before the next round does.
        for _ in 0..3 {
            drop(signers.acquire_many(4).await.unwrap());
        }
        assert_eq!(count.load(Ordering::SeqCst), AT_ONCE);
    }

    // req: ACL-004, WIRE-001 (a request to sign that waits keeps its entries, which
    // count as the IDs of a fetch do)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn what_a_waiting_request_to_sign_keeps_is_bounded() {
        let (rpc, kept, _) = kept_with_key();
        kept.at(8, |txn| txn.upsert_alloc(with_job("a", 8)));
        let free = || WAITS - rpc.waits.available_permits();
        let long = "x".repeat(72);
        for (entries, units) in [
            (vec![entry("a", "t", "extra")], 1),
            (vec![entry("a", "t", "extra"); 2], 2),
            (vec![entry("a", &long, "extra")], 3),
            (vec![entry("a", "t", &long)], 3),
        ] {
            let asked = sign(SECRET, 8, entries);
            let mut call = pin!(signed(&rpc, &asked));
            assert!(now(&mut call).await.is_none());
            assert_eq!(free(), units);
        }
        let asked = sign(SECRET, 8, vec![entry("a", "t", "extra"); WAITS / 4 + 1]);
        let refused = short(signed(&rpc, &asked).await).unwrap_err();
        assert!(refused.contains("too many large reads"), "{refused}");
    }
}
