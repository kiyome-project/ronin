//! What a client calls for its node (WIRE-001; `docs/protocol/rpc.md` §4):
//! the leader answers, a follower passes the call on to it once
//! ([`METHOD_NODE`](ronin_rpc::METHOD_NODE)). A read of allocations
//! waits on the server that was asked, which asks the leader only what is
//! answered at once.
//!
//! Without a leader the server that was asked waits for one, for [`LEADER_WAIT`]
//! over the whole call, as recorded; what a follower passes on never waits for one
//! at the other end ([`NodeRpc::led`]).
//!
//! A request carries the node's secret or an identity, [`who`] tells whose, and no
//! error quotes one. The texts are ronin's own unless they say that they are recorded.

use std::collections::{BTreeMap, BTreeSet};
use std::future::{poll_fn, ready};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::Poll;
use std::time::Duration;

use indexmap::IndexMap;
use kiyome_rpc::{Body, ChargedReply, ErrorReply, Reply};
use ronin_gossip::ServerTags;
use ronin_http::blocking::{DEFAULT_WAIT, jittered};
use ronin_http::forward::LEADER_WAIT;
use ronin_http::job_routes::ERR_NO_LEADER;
use ronin_http::{Api, Forwarder as _};
use ronin_identity::{SigningKey, migrate_token};
use ronin_rpc::{
    METHOD_GET_ALLOC, METHOD_GET_ALLOCS, METHOD_GET_CLIENT_ALLOCS, METHOD_GET_NODE,
    METHOD_REGISTER, METHOD_SIGN_IDENTITIES, METHOD_UPDATE_ALLOC, METHOD_UPDATE_STATUS, encode,
    unknown_method,
};
use ronin_server::commit::{Applied, NODE_STATUS_DOWN, Write};
use ronin_server::identities::{Who, is_identity, key, renews, who};
use ronin_server::log::LogError;
use ronin_server::node_pools::POOL_DEFAULT;
use ronin_server::nodes::{
    ERR_BODY, ERR_NO_UPDATES, ERR_NODE_GONE, ERR_PERMISSION, ERR_UPDATES, ERR_UPDATES_BODY,
    MAX_BODY, MAX_UPDATES, MAX_UPDATES_BODY, NodeRefused, SMALL_BODY, check, check_reports,
    check_status, client_updates, computed_class, decode, decode_updates, evaluates, full, known,
    merge, next_status, with_key,
};
use ronin_server::plan_request::{DESIRED_EVICT, DESIRED_STOP};
use ronin_server::runtime::blocking;
use ronin_server::{Leader, LeaderHandle};
use ronin_state::{Snapshot, State, Table, WatchKey, WatchSet};
use ronin_structs::secret::Secret;
use ronin_structs::{
    AllocGetRequest, AllocGetResponse, AllocSignIdentitiesRequest, AllocSignIdentitiesResponse,
    Allocation, AllocsGetRequest, AllocsGetResponse, GenericResponse, Node,
    NodeClientAllocsResponse, NodeGetResponse, NodeRegisterRequest, NodeServerInfo,
    NodeSpecificRequest, NodeUpdateResponse, NodeUpdateStatusRequest, TaskIdentityRequest,
};
use serde::Deserialize;
use serde::de::{DeserializeOwned, IgnoredAny};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, SemaphorePermit};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::identities::{
    ERR_NO_ALLOC, ERR_NO_IDENTITIES, ERR_NO_KEY, ERR_SIGNATURES, MAX_SIGNATURES, Unsigned, by_name,
    group, lists,
};
use crate::rpc::{ERR_BROKEN, ERR_NO_ROOM, PoolForwarder, room};

/// A registration without a node (recorded).
const ERR_NO_NODE: &str = "missing node for client registration";
/// A call that names no region (recorded for registrations and heartbeats).
const ERR_NO_REGION: &str = "missing region for target RPC";
/// A call for another region than the server's (recorded for the same).
const ERR_REGION: &str = "No path to region";

/// How many requests over [`SMALL_BODY`] are decoded and checked at once: a hostile
/// registration takes about 50 MiB and 30 ms (measured; provisional).
static TURNS: Semaphore = Semaphore::const_new(4);

/// At the end of a read of its allocations, when the client has seen a higher index
/// than the leader's state has (ronin's own).
const ERR_BEHIND: &str = "the servers are behind the index that the node has seen";
/// An allocation that is none of the client's and that none of them replaces, whether
/// it exists or not (ronin's own).
const ERR_NOT_OWN: &str = "no allocation of this node has this ID or replaces the one that has";
/// An ID that is no UUID, as recorded.
const ERR_ALLOC_ID: &str = "alloc lookup failed: index error: UUID must be 36 characters";
const ERR_NODE_ID_LEN: &str = "node lookup failed: index error: UUID must be 36 characters";
const ERR_NO_NODE_ID: &str = "missing node ID";

/// How often a server without a leader looks for one (provisional).
const LOOK: Duration = Duration::from_millis(50);
/// After how long a call is passed on again that was told that nobody leads, as that
/// server may not know yet that it was elected, or whose connection broke
/// (provisional).
pub(crate) const AGAIN: Duration = Duration::from_millis(250);
/// What a call keeps of its time for a leader to confirm its state, however long it
/// waited for one (provisional).
const CONFIRM: Duration = Duration::from_secs(1);
/// How many calls may wait for a leader at a time, each with about 7 KB
/// (provisional).
pub(crate) const LEADERLESS: usize = 16_384;

/// The time that one call may wait for leaders in all: [`PoolForwarder::leader_wait`]
/// for one to be there, and [`CONFIRM`] more for its state. It runs only while the
/// call waits for one of the two.
#[derive(Debug)]
pub(crate) struct Patience {
    /// In nanoseconds.
    left: AtomicU64,
    /// The longest wait at a time.
    most: Duration,
    /// [`LEADERLESS`].
    room: Arc<Semaphore>,
}

impl Patience {
    /// `future`, which ends once there is a leader; `None` if that takes too long, or
    /// if too many calls wait.
    pub(crate) async fn for_leader<F: Future>(&self, future: F) -> Option<F::Output> {
        let _room = self.room.try_acquire().ok()?;
        self.spend(self.for_leaders(), future).await
    }

    fn for_leaders(&self) -> Duration {
        self.left().saturating_sub(CONFIRM)
    }

    /// Waits before the call is made again, for the last time a shorter while;
    /// `false` if it may not be.
    async fn pause(&self) -> bool {
        let pause = AGAIN.min(self.for_leaders());
        let Ok(_room) = self.room.try_acquire() else {
            return false;
        };
        if pause.is_zero() {
            return false;
        }
        let from = Instant::now();
        tokio::time::sleep(pause).await;
        self.used(from.elapsed());
        true
    }

    /// `future`, in which a leader confirms its state; `None` if that takes longer
    /// than [`Self::to_confirm`].
    async fn confirmed<F: Future>(&self, future: F) -> Option<F::Output> {
        self.spend(self.to_confirm(), future).await
    }

    /// How long a leader may take to confirm its state.
    fn to_confirm(&self) -> Duration {
        self.left().min(self.most)
    }

    /// `time` was waited for a leader.
    pub(crate) fn used(&self, time: Duration) {
        let left = self.left().saturating_sub(time).as_nanos();
        let left = u64::try_from(left).unwrap_or(u64::MAX);
        self.left.store(left, Ordering::Relaxed);
    }

    fn left(&self) -> Duration {
        Duration::from_nanos(self.left.load(Ordering::Relaxed))
    }

    async fn spend<F: Future>(&self, most: Duration, future: F) -> Option<F::Output> {
        if most.is_zero() {
            return None;
        }
        let from = Instant::now();
        let done = tokio::time::timeout(most, future).await.ok();
        self.used(from.elapsed());
        done
    }
}

/// What the IDs of all fetches that wait, and the entries of requests to sign, may
/// take together, in units of [`ID_LEN`] bytes and at least one for each (provisional).
pub(crate) const WAITS: usize = 16_384;
/// What those of one fetch may take.
const MAX_WAITS: usize = WAITS / 4;
/// The bytes of an allocation's ID.
const ID_LEN: usize = 36;
/// [`WAITS`] has no room.
const ERR_WAITS: &str = "too many large reads are waiting; repeat the read";

/// From how many IDs on a thread is set aside to look them up (provisional).
const LONG: usize = 256;

/// By the ID of each allocation of the node `id` whose data is on another node, the
/// token to fetch them there (`docs/protocol/migrate-token.md` §2). It is made from
/// that node's secret, so only for an answer to the node `id`.
fn migrate_tokens(state: &State, id: &str) -> IndexMap<String, Secret> {
    let token = |alloc: &Arc<Allocation>| {
        let disk = group(alloc)?.ephemeral_disk.as_ref()?;
        if !disk.migrate || [DESIRED_STOP, DESIRED_EVICT].contains(&&*alloc.desired_status) {
            return None;
        }
        let old = state.alloc(&alloc.previous_allocation)?;
        let there = state.node(&old.node_id).filter(|node| node.id != id)?;
        let token = migrate_token(there.secret_id.as_str(), &old.id)?;
        Some((alloc.id.clone(), token.into()))
    };
    state.allocs_by_node(id).filter_map(token).collect()
}

/// Runs `look`, which goes through `ids`.
fn through<R>(ids: &BTreeSet<String>, look: impl FnOnce() -> R) -> R {
    if ids.len() < LONG {
        look()
    } else {
        blocking(look)
    }
}

/// The turn of a request of `len` bytes; a small one needs none.
async fn turn(len: usize) -> Option<SemaphorePermit<'static>> {
    match len {
        ..=SMALL_BODY => None,
        _ => TURNS.acquire().await.ok(),
    }
}

/// The methods that a client calls for its node.
#[derive(Debug, Clone)]
pub(crate) struct NodeRpc {
    pub(crate) api: Api,
    /// To the leader; `None` on a dev agent, which leads.
    pub(crate) forwarder: Option<Arc<PoolForwarder>>,
    /// The budget for answers that are not sent yet, one permit per byte.
    pub(crate) replies: Arc<Semaphore>,
    /// [`WAITS`].
    pub(crate) waits: Arc<Semaphore>,
    /// [`SIGNERS`](crate::identities::SIGNERS), for the identities of tasks.
    pub(crate) signers: Arc<Semaphore>,
    /// As many for those of nodes: no read may hold up a heartbeat.
    pub(crate) node_signers: Arc<Semaphore>,
    /// One permit: of the calls that wait for a leader, the one that looks for it.
    pub(crate) looks: Arc<Semaphore>,
    /// [`LEADERLESS`].
    pub(crate) leaderless: Arc<Semaphore>,
}

/// What a request comes to on the state that the leader has.
struct Judged {
    /// To write, unless nothing changes.
    write: Option<Write>,
    node_id: String,
    secret: Secret,
    eligibility: String,
    /// The node as it was.
    before: Option<Arc<Node>>,
    /// What signs a new identity of the node, if it gets one.
    signer: Option<Arc<SigningKey>>,
}

impl NodeRpc {
    /// The time that a call has for leaders; one that was `passed_on` waits for none,
    /// and for as long as that says for its own state.
    pub(crate) fn patience(&self, passed_on: Option<Duration>) -> Patience {
        let forwarder = self.forwarder.as_ref();
        let most = forwarder.map_or(LEADER_WAIT, |f| f.leader_wait);
        let left = passed_on.map_or(most + CONFIRM, |left| left.min(most));
        Patience {
            left: AtomicU64::new(u64::try_from(left.as_nanos()).unwrap_or(u64::MAX)),
            most,
            room: Arc::clone(&self.leaderless),
        }
    }

    /// Makes `attempt` once there is a leader, and again while it ends with
    /// [`ERR_NO_LEADER`] or [`ERR_BROKEN`], until `patience` is used up. A node may
    /// send each of its calls twice.
    ///
    /// Drop the future when the caller goes away. Those that wait stand in line, and
    /// go on one after the other: one looks for a leader, however many there are.
    pub(crate) async fn led<T, F>(
        &self,
        patience: &Patience,
        attempt: impl Fn() -> F,
    ) -> Result<T, ErrorReply>
    where
        F: Future<Output = Result<T, ErrorReply>>,
    {
        loop {
            if !self.is_led() && patience.for_leader(self.until_led()).await.is_none() {
                return Err(ERR_NO_LEADER.into());
            }
            match attempt().await {
                Err(e) if e.text == ERR_NO_LEADER || e.text.starts_with(ERR_BROKEN) => {
                    if !patience.pause().await {
                        return Err(e);
                    }
                }
                answer => return answer,
            }
        }
    }

    /// Ends once [`Self::is_led`].
    async fn until_led(&self) {
        let _first = self.looks.acquire().await;
        while !self.is_led() {
            tokio::time::sleep(LOOK).await;
        }
    }

    /// Whether this server follows a leader or is one that can answer.
    fn is_led(&self) -> bool {
        let follows = self.forwarder.as_ref().and_then(|f| f.leader());
        follows.is_some() || self.leader().is_ok()
    }

    /// Answers `method`, on the leader if this server follows one. A call that
    /// was `passed_on` goes no further. Once its caller has `left`, it ends as
    /// without, but signs nothing.
    pub(crate) async fn call(
        &self,
        method: &str,
        body: &[u8],
        passed_on: bool,
        patience: &Patience,
        left: &CancellationToken,
    ) -> Reply {
        let (most, larger) = match method {
            METHOD_UPDATE_ALLOC => (MAX_UPDATES_BODY, ERR_UPDATES_BODY),
            _ => (MAX_BODY, ERR_BODY),
        };
        if body.len() > most {
            return Err(larger.into());
        }
        let forwarder = self.forwarder.as_ref().filter(|_| !passed_on);
        if let Some(forwarder) = forwarder
            && let Some(answer) = forwarder
                .node(method, body, patience, Duration::ZERO)
                .await?
        {
            return Ok(answer);
        }
        match method {
            METHOD_REGISTER => Ok(self.answer(body, Self::judged, left).await?),
            METHOD_UPDATE_STATUS => Ok(self.answer(body, Self::judged_status, left).await?),
            METHOD_UPDATE_ALLOC => Ok(self.update_allocs(body).await?),
            _ => Err(unknown_method(method)),
        }
    }

    /// Answers a client's read with the request `R`, once there is news after the
    /// index that the client has seen, or its wait is over. `held` is the request
    /// that a follower asked with: that one is answered at once ([`Self::read`]).
    ///
    /// - `Node.GetClientAllocs`: the allocations of its node.
    /// - `Alloc.GetAllocs`: those that it names, if they are its node's.
    /// - `Alloc.GetAlloc`: one that it has or that one of its own replaces, nil if
    ///   that one is gone, and an error for any other.
    /// - `Node.GetNode`: itself or the node of such a one; nil for any other.
    /// - `Alloc.SignIdentities`: identities of the tasks of its node, each signed, or
    ///   with the reason why not.
    ///
    /// Drop the future when the caller goes away. While it waits it holds neither the
    /// request, but for what it names, nor a state.
    pub(crate) async fn asked<R>(&self, body: Body, held: Option<Body>) -> ChargedReply
    where
        R: DeserializeOwned + Into<Asked>,
    {
        if body.len() > MAX_BODY {
            return Err(ERR_BODY.into());
        }
        let asked = {
            let _turn = turn(body.len()).await;
            blocking(|| decode::<R>(&body))?.into()
        };
        Ok(self.read(asked, body, held.is_some()).await?)
    }

    /// The time in Unix seconds.
    fn now(&self) -> i64 {
        self.api.clock.now().as_second()
    }

    /// Answers what a client `asked`; at once what a follower has `passed_on`.
    ///
    /// A read waits here, on this server's state, and nowhere else. The leader is
    /// asked what this server cannot say: an answer that may not be stale, and
    /// whose a token is that is nobody's here. A follower that is behind may lack
    /// the node or the key, and a client stops what an answer lacks and registers
    /// again when it is refused.
    ///
    /// What was `asked` counts to the read budget as long as `body` is held: until
    /// it waits.
    async fn read(&self, asked: Asked, body: Body, passed_on: bool) -> Result<Body, String> {
        let Asked {
            region,
            what,
            token,
            seen,
            stale,
            wait,
        } = asked;
        // A follower's question says none.
        if !passed_on {
            self.in_region(&region)?;
        }
        drop(region);
        // 0 and less stand for the default.
        let wait = u64::try_from(wait).ok().filter(|n| *n > 0);
        let wait = wait.map(Duration::from_nanos);
        let at = self.now();
        let patience = &self.patience(passed_on.then_some(wait.unwrap_or(LEADER_WAIT)));
        if !stale && !passed_on {
            let led = self.led(patience, || ready(Ok(()))).await;
            led.map_err(|e| e.text)?;
        }
        let mut question = Question {
            what,
            token,
            at,
            contact: self.api.cluster.last_contact(),
            holder: None,
            link: None,
            seen,
        };
        if passed_on {
            return self.as_leader(&question, patience).await;
        }
        let known_here = (stale || seen > 0) && question.settle(&self.api.reader().snapshot());
        let mut away = false;
        if !known_here {
            let known = if seen == 0 {
                self.ask(&question, 0, patience).await.map(Some)
            } else {
                let known = self.ask_who(&question, 0, patience).await;
                known.map(|()| None)
            };
            match known {
                Ok(Some(answer)) => return Ok(answer),
                Ok(None) => {}
                // As recorded, it waits until the node is there again.
                Err(e) if e == ERR_NODE_GONE => away = true,
                Err(e) => return Err(e),
            }
        }
        question.well_formed()?;
        // As recorded, it is the longest as well.
        let wait = wait.map_or(DEFAULT_WAIT, |wait| wait.min(DEFAULT_WAIT));
        self.answer_after(question, body, (stale, away), (wait, patience))
            .await
    }

    /// The answer to `question` once there is news for its client, or after `wait`
    /// and its jitter. `any_server`: the answer may be stale; `away`: its node was
    /// not there when it asked, and it waits for that too. `body` is held until
    /// the wait has room of its own. `patience` is left to wait for a leader.
    async fn answer_after(
        &self,
        mut question: Question,
        body: Body,
        (any_server, away): (bool, bool),
        (wait, patience): (Duration, &Patience),
    ) -> Result<Body, String> {
        let reader = self.api.reader();
        let mut deadline = self.api.clock.sleep(jittered(&self.api, wait));
        let (mut before, mut body, mut _kept) = (None, Some(body), None);
        let state = loop {
            let state = reader.snapshot();
            let index = state.index();
            if question.settle(&state) && away {
                break Some(state);
            }
            let set = match question.look(&state, &mut before) {
                Look::News => break Some(state),
                Look::Nothing(set) => {
                    drop(state);
                    set
                }
                Look::Unlinked(set) => {
                    drop(state);
                    // The leader has what there is, whatever the client has seen.
                    let asked = Question {
                        seen: 0,
                        ..question.clone()
                    };
                    let answer = self.ask(&asked, 0, patience).await?;
                    if !is_old(&answer, question.seen)? {
                        return Ok(answer);
                    }
                    set
                }
                Look::Gone(set) => {
                    drop(state);
                    // It may have been registered again.
                    let known = self.ask_who(&question, index, patience).await;
                    match known {
                        Err(e) if away && e == ERR_NODE_GONE => {}
                        Err(e) if question.ended_by(&e) => {
                            return self.told(None, &question, 0).await;
                        }
                        known => known?,
                    }
                    set
                }
            };
            if body.is_some() {
                _kept = self.wait(&question)?;
                body = None;
            }
            tokio::select! {
                () = reader.watch(&set, index) => {}
                () = &mut deadline => break None,
            }
        };
        let state = state.unwrap_or_else(|| reader.snapshot());
        // What a client is told of an old state, it stops.
        let here = Some(&*state).filter(|s| question.known(s));
        let caught_up = here.is_some() && state.index() >= question.seen;
        // That there is none is for the leader to say.
        let says = !question.single(&state).is_some_and(Single::lacks);
        if says && (any_server && caught_up || self.leader().is_ok()) {
            if away && here.is_none() {
                return Err(question.refusal(&state).to_owned());
            }
            return self.told(here, &question, 0).await;
        }
        let mut from = allocs_index(&state);
        drop(state);
        match question.what {
            What::OfNode(_) => {}
            // The leader has what there is, whatever the client has seen.
            What::One(_) | What::Peer(_) => (question.seen, from) = (0, 0),
            What::These(_) | What::Sign(..) => {
                // Its index says what is news, so another question has to say how far
                // the leader must be.
                self.ask_who(&question, from, patience).await?;
                from = 0;
            }
        }
        match self.ask(&question, from, patience).await {
            Err(e) if !away && body.is_none() && question.ended_by(&e) => {
                self.told(None, &question, 0).await
            }
            // The client would stop what it lacks.
            Ok(answer)
                if matches!(question.what, What::OfNode(_)) && index(&answer)? < question.seen =>
            {
                Err(ERR_BEHIND.to_owned())
            }
            answer => answer,
        }
    }

    /// What the leader answers to `question`, at once. `here` is the index of what
    /// this server goes by: a leader's answer from before that would send the
    /// client round in a loop, so it is none.
    async fn ask(
        &self,
        question: &Question,
        here: u64,
        patience: &Patience,
    ) -> Result<Body, String> {
        let question = &question.from(here);
        let asked = self.led(patience, || async move {
            Ok(match self.pass_on(question, patience).await? {
                Some(answer) => self.charged(answer)?,
                None => self.as_leader(question, patience).await?,
            })
        });
        asked.await.map_err(|e| e.text)
    }

    /// Whether the leader knows the client of `question` and is at `here`: an error
    /// if not. What it answers goes to nobody, so it takes no room.
    async fn ask_who(
        &self,
        question: &Question,
        here: u64,
        patience: &Patience,
    ) -> Result<(), String> {
        let question = &question.about_client().from(here);
        let asked = self.led(patience, || async move {
            if self.pass_on(question, patience).await?.is_none() {
                self.known_to_leader(question, patience).await?;
            }
            Ok(())
        });
        asked.await.map_err(|e| e.text)
    }

    /// The leader's answer to `question`; `None` if this server follows none. What
    /// that one takes counts as the time to confirm its state.
    async fn pass_on(
        &self,
        question: &Question,
        patience: &Patience,
    ) -> Result<Option<Vec<u8>>, String> {
        let Some(forwarder) = &self.forwarder else {
            return Ok(None);
        };
        let most = patience.to_confirm();
        let (method, body) = question.request(most)?;
        forwarder.node(method, &body, patience, most).await
    }

    /// [`Self::ask`] on the leader. That an allocation is gone starts its replacement
    /// at once, also while it runs, and an error holds it back: both are said only
    /// of a state that is [`Self::confirmed`]. An index that not even that one has
    /// is one that the group never had: the answer is what there is, as recorded.
    async fn as_leader(&self, question: &Question, patience: &Patience) -> Result<Body, String> {
        let mut question = question.clone();
        let mut state = self.known_to_leader(&question, patience).await?;
        question.well_formed()?;
        if question.single(&state).is_some_and(Single::lacks) {
            drop(state);
            let confirmed = self.confirmed(patience).await?.index();
            state = self
                .known_to_leader(&question.from(confirmed), patience)
                .await?;
        }
        let least = Some(question.seen).filter(|seen| *seen <= state.index());
        self.told(Some(&state), &question, least.unwrap_or(0)).await
    }

    /// The state of this server, which leads and knows the client of `question`.
    /// Another server can have applied before this one what this one committed, so a
    /// state behind the question's index is [`Self::confirmed`] first.
    async fn known_to_leader(
        &self,
        question: &Question,
        patience: &Patience,
    ) -> Result<Snapshot, String> {
        self.leader()?;
        let mut state = self.api.reader().snapshot();
        if state.index() < question.seen {
            drop(state);
            state = self.confirmed(patience).await?;
            self.leader()?;
        }
        if !question.known(&state) {
            return Err(question.refusal(&state).to_owned());
        }
        Ok(state)
    }

    /// The state of this server with all that was committed when it was asked, as a
    /// majority confirms.
    async fn confirmed(&self, patience: &Patience) -> Result<Snapshot, String> {
        let index = match &self.forwarder {
            Some(forwarder) => {
                let index = patience.confirmed(forwarder.index()).await;
                index.unwrap_or_else(|| Err(ERR_NO_LEADER.to_owned()))?
            }
            None => 0,
        };
        let state = self.api.reader().snapshot();
        // The index is another server's if that one leads by now.
        if state.index() < index {
            return Err(ERR_NO_LEADER.to_owned());
        }
        Ok(state)
    }

    /// The answer that `state` has; without one, that the node was purged. For a
    /// read of its allocations that is none, as recorded, and the client's next
    /// call is refused; a fetch is refused itself. A list of a node's allocations
    /// has at least the index `least`.
    async fn told(
        &self,
        state: Option<&State>,
        question: &Question,
        least: u64,
    ) -> Result<Body, String> {
        let (known_leader, last_contact) = self.stands(question);
        let id = match &question.what {
            What::OfNode(id) => id,
            What::These(ids) => {
                let state = state.ok_or(ERR_PERMISSION)?;
                return self.whole(state, question, ids).await;
            }
            What::Sign(ids, entries) => {
                let state = state.ok_or(ERR_PERMISSION)?;
                return self.identities(state, question, (ids, entries)).await;
            }
            What::One(id) => {
                let state = state.ok_or(ERR_PERMISSION)?;
                question.link(state).ok_or(ERR_NOT_OWN)?;
                let alloc = state.alloc(id);
                return blocking(|| {
                    self.charged(encode(&AllocGetResponse {
                        alloc: alloc.map(|alloc| {
                            Box::new(Allocation {
                                signed_identities: None,
                                ..Allocation::clone(alloc)
                            })
                        }),
                        index: alloc.map_or_else(|| allocs_index(state), |a| a.modify_index),
                        known_leader,
                        last_contact,
                        ..AllocGetResponse::default()
                    })?)
                });
            }
            What::Peer(id) => {
                let state = state.ok_or(ERR_PERMISSION)?;
                let node = question.link(state).and_then(|_| state.node(id));
                return blocking(|| {
                    self.charged(encode(&NodeGetResponse {
                        node: node.map(|node| {
                            Box::new(Node {
                                secret_id: Secret::default(),
                                ..Node::clone(node)
                            })
                        }),
                        index: node
                            .map_or_else(|| last_write(state, Table::Nodes), |n| n.modify_index),
                        known_leader,
                        last_contact,
                        ..NodeGetResponse::default()
                    })?)
                });
            }
        };
        let tokens = state.map(|s| migrate_tokens(s, id)).unwrap_or_default();
        let allocs = state.into_iter().flat_map(|s| s.allocs_by_node(id));
        let allocs = allocs.map(|a| (a.id.clone(), a.alloc_modify_index));
        let allocs = Some(allocs.collect());
        let now = self.api.reader().snapshot();
        self.charged(encode(&NodeClientAllocsResponse {
            allocs,
            index: allocs_index(state.unwrap_or(&now)).max(least),
            known_leader,
            last_contact,
            migrate_tokens: Some(tokens),
            ..NodeClientAllocsResponse::default()
        })?)
    }

    /// Whether this server knows a leader, and how long ago it had heard of it in
    /// nanoseconds when `question` came, as recorded.
    fn stands(&self, question: &Question) -> (bool, i64) {
        let last_contact = question.contact.as_nanos();
        let last_contact = i64::try_from(last_contact).unwrap_or(i64::MAX);
        (self.api.known_leader(), last_contact)
    }

    /// Those of `ids` that are the client's own, each with its job and the
    /// identities of its tasks, which are signed for this answer and kept nowhere.
    async fn whole(
        &self,
        state: &State,
        question: &Question,
        ids: &BTreeSet<String>,
    ) -> Result<Body, String> {
        let (known_leader, last_contact) = self.stands(question);
        let own: Vec<_> = through(ids, || question.own(state, ids).collect());
        let index = own.iter().map(|a| a.modify_index).max();
        let news = index.filter(|index| *index > question.seen);
        let answer = AllocsGetResponse {
            index: news.unwrap_or_else(|| allocs_index(state)),
            known_leader,
            last_contact,
            ..AllocsGetResponse::default()
        };
        if news.is_none() {
            return self.charged(encode(&answer)?);
        }
        // One is enough to be as large as a job. The size comes first: it has the name
        // of each task, also of one whose identity is too long and counts nowhere else.
        // A token repeats more than that: the job's ID, the namespace and the group's
        // name. Those of a submitted job are bounded (`ronin_jobspec::limits`).
        let (size, room, names, tokens) = blocking(|| {
            let mut tokens = key(state).map(Unsigned::new);
            let mut size = self.size(&own)?;
            let mut names = Vec::new();
            for alloc in &own {
                let of_it = tokens.as_mut().map(|all| self.defaults(alloc, all));
                names.push(of_it.transpose()?.unwrap_or_default());
            }
            size += tokens.as_ref().map_or(0, |all| all.size);
            Ok::<_, String>((size, self.room(size)?, names, tokens))
        })?;
        let tokens = match tokens {
            Some(all) => all.signed(&self.signers).await?,
            None => Vec::new(),
        };
        blocking(|| {
            let mut tokens = tokens.into_iter();
            let allocs = own.iter().zip(names).map(|(alloc, names)| Allocation {
                signed_identities: by_name(names, &mut tokens),
                ..Allocation::clone(alloc)
            });
            let answer = AllocsGetResponse {
                allocs: Some(allocs.collect()),
                ..answer
            };
            self.filled(encode(&answer)?, size, room)
        })
    }

    /// The identities that `entries` ask for, of those of `ids` that are the
    /// client's own. As recorded, none is found unless one of these is newer than
    /// what the client has seen.
    async fn identities(
        &self,
        state: &State,
        question: &Question,
        (ids, entries): (&BTreeSet<String>, &[TaskIdentityRequest]),
    ) -> Result<Body, String> {
        if entries.is_empty() {
            return Err(ERR_NO_IDENTITIES.to_owned());
        }
        // Also those that are not signed in the end are work.
        if entries.len() > MAX_SIGNATURES {
            return Err(ERR_SIGNATURES.to_owned());
        }
        let (known_leader, last_contact) = self.stands(question);
        let own = || question.own(state, ids).map(|a| (&*a.id, a));
        let own: BTreeMap<_, _> = through(ids, || own().collect());
        let index = own.values().map(|a| a.create_index).max();
        let news = index.filter(|index| *index > question.seen);
        let (judged, size, room, tokens) = blocking(|| {
            let own = news.map(|_| own).unwrap_or_default();
            let mut tokens = match key(state) {
                Some(key) => Some(Unsigned::new(key)),
                None if own.is_empty() => None,
                None => return Err(ERR_NO_KEY.to_owned()),
            };
            let mut judged = Vec::with_capacity(entries.len());
            for entry in entries {
                let found = own.get(&*entry.alloc_id).zip(tokens.as_mut());
                judged.push(match found {
                    Some((alloc, all)) => self.asked_for(entry, alloc, all)?,
                    None => Err(ERR_NO_ALLOC),
                });
            }
            let size = tokens.as_ref().map_or(0, |all| all.size);
            Ok((judged, size, self.room(size)?, tokens))
        })?;
        let tokens = match tokens {
            Some(all) => all.signed(&self.signers).await?,
            None => Vec::new(),
        };
        blocking(|| {
            let (signed_identities, rejections) = lists(entries, judged, tokens);
            let answer = AllocSignIdentitiesResponse {
                index: news.unwrap_or_else(|| allocs_index(state)),
                known_leader,
                last_contact,
                rejections,
                signed_identities,
                ..AllocSignIdentitiesResponse::default()
            };
            self.filled(encode(&answer)?, size, room)
        })
    }

    /// `answer`, which holds `room` for `size` bytes, and for the rest, until it is
    /// sent.
    fn filled(
        &self,
        answer: Vec<u8>,
        size: usize,
        room: OwnedSemaphorePermit,
    ) -> Result<Body, String> {
        let rest = self.room(answer.len().saturating_sub(size))?;
        let mut answer = Body::new(answer);
        answer.hold(room);
        answer.hold(rest);
        Ok(answer)
    }

    /// What `allocs` take in an answer. Thousands may share a large job, which the
    /// answer has once for each: it stops where there is no room for more.
    fn size(&self, allocs: &[&Arc<Allocation>]) -> Result<usize, String> {
        let free = self.replies.available_permits();
        let mut size = 0;
        for alloc in allocs {
            size += encode(alloc.as_ref())?.len();
            if size > free {
                return Err(ERR_NO_ROOM.to_owned());
            }
        }
        Ok(size)
    }

    /// Room for `bytes` in the reply budget.
    fn room(&self, bytes: usize) -> Result<OwnedSemaphorePermit, String> {
        room(&self.replies, bytes).ok_or_else(|| ERR_NO_ROOM.to_owned())
    }

    /// `answer`, which holds its room until it is sent.
    fn charged(&self, answer: Vec<u8>) -> Result<Body, String> {
        let room = self.room(answer.len())?;
        let mut answer = Body::new(answer);
        answer.hold(room);
        Ok(answer)
    }

    /// The room in [`WAITS`] for what `question` keeps while it waits, if it needs
    /// any.
    fn wait(&self, question: &Question) -> Result<Option<SemaphorePermit<'_>>, String> {
        let units = |bytes: usize| bytes.div_ceil(ID_LEN).max(1);
        let units: usize = match &question.what {
            What::OfNode(_) => return Ok(None),
            What::One(id) | What::Peer(id) => units(id.len()),
            What::These(ids) => ids.iter().map(|id| units(id.len())).sum(),
            What::Sign(_, entries) => entries.iter().map(|e| units(len_of(e))).sum(),
        };
        let units = units.max(1);
        let units = u32::try_from(units).ok().filter(|_| units <= MAX_WAITS);
        let room = units.and_then(|units| self.waits.try_acquire_many(units).ok());
        room.map(Some).ok_or_else(|| ERR_WAITS.to_owned())
    }

    /// This server's leader while it leads and has its majority.
    fn leader(&self) -> Result<&LeaderHandle, String> {
        let leader = self.api.leader.as_ref();
        let leads = leader.filter(|l| self.api.known_leader() && l.read(Leader::is_leader));
        leads.ok_or_else(|| ERR_NO_LEADER.to_owned())
    }

    /// Writes what `judge` makes of `body`, unless nothing changes, and starts
    /// the node's heartbeat anew.
    async fn answer(
        &self,
        body: &[u8],
        judge: impl FnOnce(&Self, &[u8]) -> Result<Judged, String>,
        left: &CancellationToken,
    ) -> Result<Vec<u8>, String> {
        let leader = self.leader()?;
        let Judged {
            write,
            node_id,
            secret,
            eligibility,
            before,
            signer,
        } = {
            let _turn = turn(body.len()).await;
            blocking(|| judge(self, body))?
        };
        let heard = || self.heard(leader, &node_id, &secret);
        let (index, applied) = match write {
            Some(write) => {
                // Its timer must not run out behind the write.
                let _ = heard();
                self.api.log.write(write).await.map_err(refused)?
            }
            None => (0, Applied::default()),
        };
        // It may have changed since the node was judged.
        let written = applied.nodes.first();
        let eligibility = written.map_or(eligibility, |n| n.scheduling_eligibility.clone());
        let evals: Vec<_> = applied.evals.iter().map(|e| e.id.clone()).collect();
        let made = (!evals.is_empty()).then_some(evals);
        let state = self.api.log.reader().snapshot();
        // Recorded: without one it is 0, or the index after the node's. The node and its
        // evaluations are one write here.
        let counts = made.is_none()
            && state.allocs_by_node(&node_id).next().is_some()
            && written.is_some_and(|n| evaluates(before.as_deref(), n));
        let without = if counts { index + 1 } else { 0 };
        // The node may be gone, or another one: then this fails. It was heard from,
        // however long it waits for its identity.
        let ttl = heard()?;
        let node = known(&state, &node_id, &secret).ok();
        let signed_identity = match node.zip(signer) {
            Some((node, key)) => self.node_identity(&state, node, &key, left).await,
            None => None,
        };
        drop(state);
        encode(&NodeUpdateResponse {
            eval_create_index: made.as_ref().map_or(without, |_| index),
            eval_i_ds: made,
            heartbeat_ttl: ttl.as_nanos().try_into().unwrap_or(i64::MAX),
            index,
            leader_rpc_addr: self.api.cluster.leader(),
            node_modify_index: index,
            num_nodes: self.num_nodes(),
            scheduling_eligibility: eligibility,
            servers: Some(self.servers()),
            signed_identity,
            ..NodeUpdateResponse::default()
        })
    }

    /// Starts the heartbeat of the node anew and returns its TTL. One that is `down` has
    /// none to miss, and is to send the next one at once: its TTL is 0 (recorded).
    ///
    /// The state is read under the leader's lock, which each commit reports to:
    /// a node that is purged, or another one by now, gets no timer.
    fn heard(&self, leader: &LeaderHandle, id: &str, secret: &Secret) -> Result<Duration, String> {
        leader.with(|l| {
            let why = |NodeRefused(why)| why.to_owned();
            let state = self.api.log.reader().snapshot();
            if known(&state, id, secret).map_err(why)?.status == NODE_STATUS_DOWN {
                return Ok(Duration::ZERO);
            }
            l.node_heartbeat(id).ok_or_else(|| ERR_NO_LEADER.to_owned())
        })
    }

    /// Checks a registration against the limits and the state.
    fn judged(&self, body: &[u8]) -> Result<Judged, String> {
        let req: NodeRegisterRequest = decode(body)?;
        self.in_region(&req.region)?;
        let mut node = req.node.ok_or(ERR_NO_NODE)?;
        if node.node_pool.is_empty() {
            POOL_DEFAULT.clone_into(&mut node.node_pool);
        }
        let why = |NodeRefused(why)| why.to_owned();
        check(&node)?;
        node.computed_class = computed_class(&node);
        let state = self.api.log.reader().snapshot();
        let before = state.node(&node.id);
        let stored = before.map(AsRef::as_ref);
        let token = &req.auth_token;
        if stored.is_none() {
            if !token.is_empty() {
                return Err(ERR_PERMISSION.to_owned());
            }
            full(state.node_count()).map_err(why)?;
        }
        let merged = merge(stored, Node::clone(&node)).map_err(why)?;
        let now = self.now();
        let span = match who(&state, token, now, Some(&node.id)) {
            Who::Node(_, span) => span,
            _ if token.is_empty() => None,
            _ => return Err(ERR_PERMISSION.to_owned()),
        };
        let signer = signer(&state, &merged, renews(span, now));
        let signing_key_id = key_id(signer.as_ref());
        let merged = with_key(merged, signing_key_id.clone());
        Ok(Judged {
            node_id: node.id.clone(),
            secret: node.secret_id.clone(),
            signer,
            // One that is `down` evaluates each time (recorded).
            write: (stored != Some(&merged) || merged.status == NODE_STATUS_DOWN).then(|| {
                Write::RegisterNode {
                    node,
                    // Whatever `CreateNodePool` says (recorded).
                    create_pool: true,
                    seed: Some(self.api.ids.generate().to_string()),
                    signing_key_id,
                    away: true,
                    recorded: true,
                }
            }),
            eligibility: merged.scheduling_eligibility,
            before: before.cloned(),
        })
    }

    /// Checks a heartbeat, `Node.UpdateStatus`, against the state. The request's
    /// `NodeEvent` is not looked at, nor its `UpdatedAt`, the client's time.
    fn judged_status(&self, body: &[u8]) -> Result<Judged, String> {
        let req: NodeUpdateStatusRequest = decode(body)?;
        self.in_region(&req.region)?;
        let why = |NodeRefused(why)| why.to_owned();
        let state = self.api.log.reader().snapshot();
        let now = self.now();
        let (stored, span) = match who(&state, &req.auth_token, now, Some(&req.node_id)) {
            Who::Node(node, span) => (node, span),
            Who::Gone => return Err(ERR_NODE_GONE.to_owned()),
            Who::Nobody => return Err(ERR_PERMISSION.to_owned()),
        };
        check_status(&req.status).map_err(why)?;
        let renews = req.force_identity_renewal || renews(span, now);
        let signer = signer(&state, stored, renews);
        let signing_key_id = key_id(signer.as_ref());
        let secret = stored.secret_id.clone();
        // What the entry makes of it. That may be another status by then, which the
        // next heartbeat finds.
        let status = next_status(
            &state,
            stored,
            &req.status,
            now.saturating_mul(1_000_000_000),
        );
        // A renewal writes nothing, unless another key signed the last one.
        let other_key = signer.is_some() && stored.identity_signing_key_id != signing_key_id;
        Ok(Judged {
            eligibility: stored.scheduling_eligibility.clone(),
            write: (other_key || stored.status != status).then(|| Write::NodeStatus {
                node_id: req.node_id.clone(),
                secret: secret.clone(),
                status: req.status,
                seed: self.api.ids.generate().to_string(),
                signing_key_id,
                away: true,
                recorded: true,
            }),
            before: state.node(&req.node_id).cloned(),
            node_id: req.node_id,
            secret,
            signer,
        })
    }

    /// Writes what a client reports of its node's allocations. That is no heartbeat.
    async fn update_allocs(&self, body: &[u8]) -> Result<Vec<u8>, String> {
        self.leader()?;
        let turn = turn(body.len()).await;
        let write = blocking(|| self.judged_updates(body))?;
        let mut write = self.api.log.write(write);
        // The log makes the entry at once. From then on it alone is left, and
        // whoever waits for a majority must not hold a turn.
        let made = poll_fn(|cx| Poll::Ready(blocking(|| write.as_mut().poll(cx)))).await;
        drop(turn);
        let written = match made {
            Poll::Ready(written) => written,
            Poll::Pending => write.await,
        };
        let (index, _) = written.map_err(refused)?;
        encode(&GenericResponse { index })
    }

    /// Checks a report, `Node.UpdateAlloc`, against the limits and the state. Whose
    /// it is, its token says; which of its allocations are the node's, the apply.
    fn judged_updates(&self, body: &[u8]) -> Result<Write, String> {
        let req = decode_updates(body)?;
        self.in_region(&req.region)?;
        let state = self.api.log.reader().snapshot();
        let Who::Node(node, _) = who(&state, &req.auth_token, self.now(), None) else {
            return Err(ERR_PERMISSION.to_owned());
        };
        let sent = req.alloc.unwrap_or_default();
        if sent.is_empty() {
            return Err(ERR_NO_UPDATES.to_owned());
        }
        if sent.len() > MAX_UPDATES {
            return Err(ERR_UPDATES.to_owned());
        }
        if let Some(a) = sent.iter().find(|a| state.node(&a.node_id).is_none()) {
            let id: String = a.node_id.chars().take(64).collect();
            return Err(format!("node {id} not found"));
        }
        check_reports(node)?;
        Ok(Write::ClientUpdates {
            node_id: node.id.clone(),
            updates: client_updates(sent, body.len())?,
            seed: self.api.ids.generate().to_string(),
            derived: true,
            progress: true,
            away: true,
        })
    }

    /// Refuses a request for another region than this server's.
    fn in_region(&self, region: &str) -> Result<(), String> {
        if region == self.api.region {
            return Ok(());
        }
        let why = if region.is_empty() {
            ERR_NO_REGION
        } else {
            ERR_REGION
        };
        Err(why.to_owned())
    }

    fn num_nodes(&self) -> i32 {
        let count = self.api.log.reader().snapshot().node_count();
        count.try_into().unwrap_or(i32::MAX)
    }

    /// The region's servers that gossip shows alive, which the client may turn
    /// to. The versions are 0, as recorded.
    fn servers(&self) -> Vec<NodeServerInfo> {
        let members = self.api.membership.members().into_iter();
        members
            .filter(|m| m.status == "alive")
            .filter_map(|m| ServerTags::parse(&m.tags))
            .filter(|t| t.region == self.api.region)
            .map(|t| NodeServerInfo {
                rpc_advertise_addr: SocketAddr::new(t.rpc_addr, t.port).to_string(),
                datacenter: t.dc,
                ..NodeServerInfo::default()
            })
            .collect()
    }
}

/// A read, as a client asks for it: what is kept of its request.
pub(crate) struct Asked {
    region: String,
    what: What,
    /// The `AuthToken`, which says whose request it is.
    token: Secret,
    seen: u64,
    stale: bool,
    /// In nanoseconds.
    wait: i64,
}

impl From<NodeSpecificRequest> for Asked {
    fn from(req: NodeSpecificRequest) -> Self {
        Self {
            region: req.region,
            what: What::OfNode(req.node_id),
            // Its `SecretID` decides nothing, as recorded.
            token: req.auth_token,
            seen: req.min_query_index,
            stale: req.allow_stale,
            wait: req.max_query_time,
        }
    }
}

/// The request of `Node.GetNode`: the node in it is the one asked for, not the
/// client's.
#[derive(Deserialize)]
#[serde(transparent)]
pub(crate) struct NodeGetRequest(NodeSpecificRequest);

impl From<NodeGetRequest> for Asked {
    fn from(NodeGetRequest(mut req): NodeGetRequest) -> Self {
        let id = std::mem::take(&mut req.node_id);
        Self {
            what: What::Peer(id),
            ..req.into()
        }
    }
}

impl From<AllocGetRequest> for Asked {
    fn from(req: AllocGetRequest) -> Self {
        Self {
            region: req.region,
            what: What::One(req.alloc_id),
            token: req.auth_token,
            seen: req.min_query_index,
            stale: req.allow_stale,
            wait: req.max_query_time,
        }
    }
}

impl From<AllocsGetRequest> for Asked {
    fn from(req: AllocsGetRequest) -> Self {
        let ids = req.alloc_i_ds.into_iter().flatten().collect();
        Self {
            region: req.region,
            what: What::These(Arc::new(ids)),
            token: req.auth_token,
            seen: req.min_query_index,
            stale: req.allow_stale,
            wait: req.max_query_time,
        }
    }
}

impl From<AllocSignIdentitiesRequest> for Asked {
    fn from(req: AllocSignIdentitiesRequest) -> Self {
        let entries = req.identities.unwrap_or_default();
        let ids = entries.iter().map(|e| e.alloc_id.clone()).collect();
        Self {
            region: req.region,
            what: What::Sign(Arc::new(ids), entries.into()),
            token: req.auth_token,
            seen: req.min_query_index,
            stale: req.allow_stale,
            wait: req.max_query_time,
        }
    }
}

/// The bytes of the texts of `entry`.
fn len_of(entry: &TaskIdentityRequest) -> usize {
    let texts = [
        &entry.alloc_id,
        &entry.identity_name,
        &entry.interpolated_workload_identifier,
        &entry.workload_identifier,
    ];
    texts.map(String::len).iter().sum()
}

/// What signs the identity that `node` gets if it `renews`: the key of `state`, if
/// there is one and the node's version takes identities (recorded for a node that
/// says none).
fn signer(state: &State, node: &Node, renews: bool) -> Option<Arc<SigningKey>> {
    let attributes = node.attributes.as_ref();
    let takes = attributes.is_some_and(|all| all.contains_key("nomad.version"));
    (renews && takes).then(|| key(state)).flatten()
}

/// The ID of `key`; empty without one.
fn key_id(key: Option<&Arc<SigningKey>>) -> String {
    key.map(|key| key.key_id().to_owned()).unwrap_or_default()
}

/// What a read is for.
#[derive(Clone)]
enum What {
    /// Which allocations this node has, and when each changed.
    OfNode(String),
    /// These allocations, whole.
    These(Arc<BTreeSet<String>>),
    /// This allocation, its own or the one that one of its own replaces.
    One(String),
    /// This node, its own or that of an allocation that one of its own replaces.
    Peer(String),
    /// The identities in the list, of tasks of these allocations.
    Sign(Arc<BTreeSet<String>>, Arc<[TaskIdentityRequest]>),
}

/// A read, as it waits and as the leader is asked it.
#[derive(Clone)]
struct Question {
    what: What,
    /// As the client sent it, and so as the leader is asked.
    token: Secret,
    /// When it came, in Unix seconds: an identity that runs out meanwhile ends no
    /// wait.
    at: i64,
    /// How long ago this server had heard of its leader then.
    contact: Duration,
    /// Whose `token` is, once an identity was found good: a node and its secret,
    /// which are looked up from then on.
    holder: Option<(String, Secret)>,
    /// Of a question for one allocation or node, the ID of what made it the client's
    /// to ask: looked at first from then on, before all its allocations.
    link: Option<String>,
    /// The index that the client has seen.
    seen: u64,
}

impl Question {
    /// Whose question it is, by `state`.
    fn who<'a>(&self, state: &'a State) -> Who<'a> {
        if let Some((id, secret)) = &self.holder {
            return match known(state, id, secret) {
                Ok(node) => Who::Node(node, None),
                Err(_) if state.node(id).is_none() => Who::Gone,
                Err(_) => Who::Nobody,
            };
        }
        let named = match &self.what {
            What::OfNode(id) => Some(&**id),
            _ => None,
        };
        who(state, &self.token, self.at, named)
    }

    /// Whether `state` has the client's node. Its identity is good from then on.
    fn settle(&mut self, state: &State) -> bool {
        let Who::Node(node, _) = self.who(state) else {
            return false;
        };
        if is_identity(&self.token) {
            self.holder = Some((node.id.clone(), node.secret_id.clone()));
        }
        true
    }

    /// What a client is told that `state` does not know: of an identity whose node
    /// is gone, a read of its allocations says so, as recorded.
    fn refusal(&self, state: &State) -> &'static str {
        match (&self.what, self.who(state)) {
            (What::OfNode(_), Who::Gone) => ERR_NODE_GONE,
            _ => ERR_PERMISSION,
        }
    }

    /// Whether the refusal `why` of an open read says that its node was purged. An
    /// identity that is refused may have run out: that is no answer without
    /// allocations, which a client would stop.
    fn ended_by(&self, why: &str) -> bool {
        why == ERR_NODE_GONE || why == ERR_PERMISSION && !is_identity(&self.token)
    }

    /// The question whether the leader knows the client, for as little as can be.
    fn about_client(&self) -> Self {
        let what = match &self.what {
            of_node @ What::OfNode(_) => of_node.clone(),
            _ => What::These(Arc::default()),
        };
        Self {
            what,
            ..self.clone()
        }
    }

    /// The question for an answer that is not from before `here` either.
    fn from(&self, here: u64) -> Self {
        Self {
            seen: self.seen.max(here),
            ..self.clone()
        }
    }

    /// Whether `state` has the client's node.
    fn known(&self, state: &State) -> bool {
        matches!(self.who(state), Who::Node(..))
    }

    /// Those of `ids` in `state` that are the client's own. One of another node is
    /// as one that does not exist: ronin's own rule. A secret that two nodes have
    /// stands for both.
    fn own<'a>(
        &'a self,
        state: &'a State,
        ids: &'a BTreeSet<String>,
    ) -> impl Iterator<Item = &'a Arc<Allocation>> {
        let node = match self.who(state) {
            Who::Node(node, _) => Some(node),
            _ => None,
        };
        let secret = Some(&self.token).filter(|token| !is_identity(token));
        let own = move |id: &str, node: &Node| {
            id == node.id || secret.is_some_and(|secret| known(state, id, secret).is_ok())
        };
        ids.iter()
            .filter_map(|id| state.alloc(id))
            .filter(move |a| node.is_some_and(|node| own(&a.node_id, node)))
    }

    /// The client's node in `state`, or each that has its secret.
    fn nodes<'a>(&self, state: &'a State) -> Vec<&'a Node> {
        match self.who(state) {
            Who::Node(node, _) if is_identity(&self.token) => vec![node],
            Who::Node(..) => {
                let nodes = state.nodes_by_secret(&self.token);
                nodes.map(AsRef::as_ref).collect()
            }
            _ => Vec::new(),
        }
    }

    /// Why the ID that is asked for is none, as recorded.
    fn well_formed(&self) -> Result<(), &'static str> {
        match &self.what {
            What::One(id) if id.len() != ID_LEN => Err(ERR_ALLOC_ID),
            What::Peer(id) if id.is_empty() => Err(ERR_NO_NODE_ID),
            What::Peer(id) if id.len() != ID_LEN => Err(ERR_NODE_ID_LEN),
            _ => Ok(()),
        }
    }

    /// What lets the client ask for this allocation or node: the ID of its own node,
    /// or of an allocation of its own that is the one asked for or names it, or one on
    /// that node, as the one before. `None`, for any other, is ronin's own rule. It is
    /// found before what is asked for is looked up, so the time does not tell either
    /// whether that exists.
    fn link(&self, state: &State) -> Option<String> {
        let nodes = self.nodes(state);
        let names = |a: &Allocation| match &self.what {
            What::One(id) => a.id == *id || a.previous_allocation == *id,
            What::Peer(id) => {
                let before = state.alloc(&a.previous_allocation);
                before.is_some_and(|before| before.node_id == *id)
            }
            _ => false,
        };
        if let What::Peer(id) = &self.what
            && nodes.iter().any(|n| n.id == *id)
        {
            return Some(id.clone());
        }
        let kept = self.link.as_deref().and_then(|link| state.alloc(link));
        let kept = kept.filter(|a| nodes.iter().any(|n| n.id == a.node_id) && names(a));
        let all = || nodes.iter().flat_map(|n| state.allocs_by_node(&n.id));
        let found = kept.or_else(|| {
            let scan = || all().find(|a| names(a));
            if all().nth(LONG).is_some() {
                blocking(scan)
            } else {
                scan()
            }
        });
        found.map(|a| a.id.clone())
    }

    /// What `state` says of the one allocation or node that is asked for; `None` for
    /// any other question.
    fn single(&mut self, state: &State) -> Option<Single> {
        let (is_node, id) = match &self.what {
            What::One(id) => (false, id),
            What::Peer(id) => (true, id),
            _ => return None,
        };
        let link = self.link(state);
        let there = match link {
            None => Some(Single::Unlinked),
            Some(_) if is_node => state.node(id).map(|n| Single::There(n.modify_index)),
            Some(_) => state.alloc(id).map(|a| Single::There(a.modify_index)),
        };
        self.link = link;
        there.or(Some(Single::Gone))
    }

    /// Whether the answer to `single` is [`ERR_NOT_OWN`].
    fn refuses(&self, single: Option<Single>) -> bool {
        matches!((&self.what, single), (What::One(_), Some(Single::Unlinked)))
    }

    /// The method and the request with which a follower asks the leader, which may
    /// take `left` to catch up. It waits for nothing else.
    fn request(&self, left: Duration) -> Result<(&'static str, Vec<u8>), String> {
        // 0 would stand for the longest.
        let max_query_time = i64::try_from(left.as_nanos()).unwrap_or(i64::MAX).max(1);
        Ok(match &self.what {
            What::OfNode(id) => {
                let req = encode(&NodeSpecificRequest {
                    node_id: id.clone(),
                    auth_token: self.token.clone(),
                    min_query_index: self.seen,
                    max_query_time,
                    ..NodeSpecificRequest::default()
                });
                (METHOD_GET_CLIENT_ALLOCS, req?)
            }
            What::These(ids) => {
                let req = encode(&AllocsGetRequest {
                    alloc_i_ds: Some(ids.iter().cloned().collect()),
                    auth_token: self.token.clone(),
                    min_query_index: self.seen,
                    max_query_time,
                    ..AllocsGetRequest::default()
                });
                (METHOD_GET_ALLOCS, req?)
            }
            What::One(id) => {
                let req = encode(&AllocGetRequest {
                    alloc_id: id.clone(),
                    auth_token: self.token.clone(),
                    min_query_index: self.seen,
                    max_query_time,
                    ..AllocGetRequest::default()
                });
                (METHOD_GET_ALLOC, req?)
            }
            What::Peer(id) => {
                let req = encode(&NodeSpecificRequest {
                    node_id: id.clone(),
                    auth_token: self.token.clone(),
                    min_query_index: self.seen,
                    max_query_time,
                    ..NodeSpecificRequest::default()
                });
                (METHOD_GET_NODE, req?)
            }
            What::Sign(_, entries) => {
                let req = encode(&AllocSignIdentitiesRequest {
                    identities: Some(entries.to_vec()),
                    auth_token: self.token.clone(),
                    min_query_index: self.seen,
                    max_query_time,
                    ..AllocSignIdentitiesRequest::default()
                });
                (METHOD_SIGN_IDENTITIES, req?)
            }
        })
    }

    /// What `state` has for the client. `before` is what the last look saw at a
    /// state that was not behind.
    fn look(&mut self, state: &State, before: &mut Option<(u64, usize, u64)>) -> Look {
        match &self.what {
            What::OfNode(id) => self.look_of_node(state, id, before),
            // What the client is told of that is no matter of time.
            What::Sign(ids, _) if ids.is_empty() && self.known(state) => Look::News,
            What::These(ids) | What::Sign(ids, _) => {
                through(ids, || self.look_at_these(state, ids, before))
            }
            What::One(id) => {
                let key = WatchKey::Alloc(id.clone());
                self.look_at_one(state, (Table::Allocs, &key), before)
            }
            What::Peer(id) => {
                let key = WatchKey::Node(id.clone());
                self.look_at_one(state, (Table::Nodes, &key), before)
            }
        }
    }

    fn look_of_node(
        &self,
        state: &State,
        id: &str,
        before: &mut Option<(u64, usize, u64)>,
    ) -> Look {
        let of_node = WatchKey::AllocsByNode(id.to_owned());
        let mut set = WatchSet::new();
        set.key(&of_node);
        set.key(&WatchKey::Node(id.to_owned()));
        // An older state than the client has seen may lack what it knows.
        if state.index() < self.seen {
            return Look::Nothing(set);
        }
        if !self.known(state) {
            return Look::Gone(set);
        }
        let modified = state.allocs_by_node(id).map(|a| a.modify_index);
        let now = modified.fold((state.restored_at(), 0, 0), |(at, count, last), m| {
            (at, count + 1, last.max(m))
        });
        // Keys share buckets, so the key's index may be that of another: hence the
        // look at the table's, and at what was there before.
        let changed = state.key_index(&of_node) > self.seen && allocs_index(state) > self.seen;
        let last = before.replace(now);
        if self.seen == 0 || changed && last != Some(now) {
            return Look::News;
        }
        Look::Nothing(set)
    }

    /// What to wait for with any question about allocations or nodes by their IDs:
    /// the client's node. It is all there is to do while `state` lacks that node or
    /// is behind what the client has seen.
    fn look_at_client(&self, state: &State) -> Result<WatchSet, Look> {
        let mut set = WatchSet::new();
        let Who::Node(node, _) = self.who(state) else {
            // Whatever node comes may be the client's. Its allocations may be here
            // already: a purge leaves them.
            set.table(Table::Nodes);
            if is_identity(&self.token) {
                // A server without the key may have the node: this comes later.
                set.table(Table::Allocs);
            }
            return Err(Look::Gone(set));
        };
        set.key(&WatchKey::Node(node.id.clone()));
        if state.index() < self.seen {
            // Any write may be the one that this state lacks.
            set.table(Table::Allocs);
            if matches!(self.what, What::Peer(_)) {
                set.table(Table::Nodes);
            }
            return Err(Look::Nothing(set));
        }
        Ok(set)
    }

    /// For one allocation or node, with this key in this table.
    fn look_at_one(
        &mut self,
        state: &State,
        (table, key): (Table, &WatchKey),
        before: &mut Option<(u64, usize, u64)>,
    ) -> Look {
        let mut set = match self.look_at_client(state) {
            Ok(set) => set,
            Err(look) => return look,
        };
        let single = self.single(state);
        let refused = self.refuses(single);
        let modified = match single {
            Some(Single::There(modified)) => Some(modified),
            _ => None,
        };
        let now = (
            state.restored_at(),
            usize::from(modified.is_some()),
            modified.unwrap_or(0),
        );
        // A server that only learns that the client may ask has no news of it.
        let changed = !refused && before.replace(now).is_some_and(|before| before != now);
        // As recorded: without it, the last write to any is the news.
        let index = modified.unwrap_or_else(|| last_write(state, table));
        let news = refused || changed || self.seen == 0 || index > self.seen;
        let unlinked = matches!(single, Some(Single::Unlinked));
        if news && !unlinked {
            return Look::News;
        }
        if modified.is_some() {
            set.key(key);
        } else {
            set.table(table);
            // One that comes may have it as the one before.
            set.table(Table::Allocs);
        }
        if news {
            return Look::Unlinked(set);
        }
        Look::Nothing(set)
    }

    fn look_at_these(
        &self,
        state: &State,
        ids: &BTreeSet<String>,
        before: &mut Option<(u64, usize, u64)>,
    ) -> Look {
        let mut set = match self.look_at_client(state) {
            Ok(set) => set,
            Err(look) => return look,
        };
        let mut keys = set.clone();
        let (mut count, mut last) = (0, 0);
        for alloc in self.own(state, ids) {
            (count, last) = (count + 1, last.max(alloc.modify_index));
            keys.key(&WatchKey::Alloc(alloc.id.clone()));
        }
        let restored = state.restored_at();
        let first = before.replace((restored, count, last)).is_none();
        // While all of them exist, a write to another one is no news.
        let all = count == ids.len() && count > 0;
        let any = first || !all || restored > self.seen;
        if last > self.seen || any && allocs_index(state) > self.seen {
            return Look::News;
        }
        if !all {
            set.table(Table::Allocs);
            return Look::Nothing(set);
        }
        Look::Nothing(keys)
    }
}

/// What a state has for a read that waits.
enum Look {
    /// What the client has not seen: another set of the node's allocations, one of
    /// those asked for changed, or a restore.
    News,
    /// The node is not here, or has another secret; what to wait for.
    Gone(WatchSet),
    /// By this state the client may not ask for it. The state may be behind, so the
    /// leader is asked; what to wait for if that has no news.
    Unlinked(WatchSet),
    /// What to wait for.
    Nothing(WatchSet),
}

/// What a state says of one allocation or node.
#[derive(Clone, Copy)]
enum Single {
    /// It is there, with this `ModifyIndex`.
    There(u64),
    /// The client may ask for it, but it is gone.
    Gone,
    /// The client may not ask for it.
    Unlinked,
}

impl Single {
    fn lacks(self) -> bool {
        !matches!(self, Self::There(_))
    }
}

/// The index of an answer about allocations: that of their table, as recorded,
/// also for a node without any; 1 if none was ever written. After a restore, its
/// index at least: the table's may be from long before.
fn allocs_index(state: &State) -> u64 {
    last_write(state, Table::Allocs)
}

/// [`allocs_index`] for any `table`.
fn last_write(state: &State, table: Table) -> u64 {
    state.table_index(table).max(state.restored_at()).max(1)
}

/// The index of the allocations in `answer`.
fn index(answer: &[u8]) -> Result<u64, String> {
    #[derive(Deserialize)]
    struct Told {
        #[serde(rename = "Index")]
        index: u64,
    }
    let told: Told = blocking(|| ronin_rpc::decode(answer))?;
    Ok(told.index)
}

/// Whether `answer`, for one allocation or node, has it as the client saw it at
/// `seen`.
fn is_old(answer: &[u8], seen: u64) -> Result<bool, String> {
    /// The rest may be as large as a job.
    #[derive(Deserialize)]
    struct Told {
        #[serde(rename = "Index")]
        index: u64,
        #[serde(rename = "Alloc", alias = "Node")]
        single: Option<IgnoredAny>,
    }
    let told: Told = blocking(|| ronin_rpc::decode(answer))?;
    Ok(told.single.is_some() && told.index <= seen)
}

/// A failed write, as its client is told.
fn refused(e: LogError) -> String {
    match e {
        LogError::NotLeader(_) => ERR_NO_LEADER.to_owned(),
        LogError::Commit(e) => e.to_string(),
        e => e.to_string(),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    #![allow(clippy::unwrap_used, clippy::panic)] // test-only

    use super::*;
    use crate::rpc::tests::api;
    use kiyome_core::{Env, RandomIdGen, SystemClock, SystemRng};
    use kiyome_testkit::FakeClock;
    use ronin_http::{AgentInfo, SelfOnly, StaticCluster};
    use ronin_rpc::METHOD_NODE;
    use ronin_server::LeaderConfig;
    use ronin_server::applier::{PlanQueue, PlanResult};
    use ronin_server::commit::{CommitError, writes_of};
    use ronin_server::log::{LocalLog, Log};
    use ronin_server::nodes::{
        ERR_ID_LENGTH, ERR_SECRET, ERR_STATUS, ERR_TOO_MANY, ERR_UPDATES_GROW, MAX_NODES,
    };
    use ronin_server::plan_request::PlanRequest;
    use ronin_server::worker::BoxFuture;
    use ronin_state::{StateReader, StateStore, Txn};
    use ronin_structs::{AllocUpdateRequest, EphemeralDisk, Job, TaskGroup};
    use serde_json::{Value, json};
    use std::pin::{Pin, pin};

    /// The leader's address.
    const LEADER: &str = "127.0.0.1:4647";
    pub(crate) const ID: &str = "00000000-0000-4000-8000-000000000001";
    /// Made up; no text may have it.
    pub(crate) const SECRET: &str = "5ec2e700-0000-4000-8000-00000000beef";

    /// What the leader serves, over a log of its own.
    pub(crate) fn leading() -> NodeRpc {
        leading_over(StateStore::new())
    }

    /// [`leading`], from the state in `store`.
    pub(crate) fn leading_over(store: StateStore) -> NodeRpc {
        leading_with(store, LeaderConfig::default())
    }

    fn leading_with(store: StateStore, config: LeaderConfig) -> NodeRpc {
        let clock = Arc::new(SystemClock::new());
        let ids = Arc::new(RandomIdGen);
        let env = Env::new(
            clock.clone(),
            Arc::new(SystemRng::with_seed(1)),
            ids.clone(),
        );
        let leader = Leader::new(config, &env);
        let leader = LeaderHandle::new(leader, clock.clone());
        let log = LocalLog::new(store, leader.clone(), clock, ids);
        leader.with(|l| l.establish(&log.reader().snapshot()));
        let agent = AgentInfo {
            advertise_addr: "127.0.0.9".into(),
            datacenter: "dc7".into(),
            ..AgentInfo::default()
        };
        NodeRpc {
            api: Api {
                leader: Some(leader),
                cluster: Arc::new(StaticCluster {
                    leader: LEADER.into(),
                    ..StaticCluster::default()
                }),
                membership: Arc::new(SelfOnly::new(&agent, "global")),
                ..api(Arc::new(log))
            },
            forwarder: None,
            replies: Arc::new(Semaphore::new(crate::rpc::RPC_REPLY_BUDGET)),
            waits: Arc::new(Semaphore::new(WAITS)),
            signers: Arc::new(Semaphore::new(crate::identities::SIGNERS)),
            node_signers: Arc::new(Semaphore::new(crate::identities::SIGNERS)),
            looks: Arc::new(Semaphore::new(1)),
            leaderless: Arc::new(Semaphore::new(LEADERLESS)),
        }
    }

    /// The registration of a new node.
    pub(crate) fn request() -> NodeRegisterRequest {
        let attributes = [("cpu.arch", "arm64"), ("kernel.name", "linux")];
        let attributes = attributes.map(|(k, v)| (k.to_owned(), v.to_owned()));
        NodeRegisterRequest {
            region: "global".into(),
            node: Some(Box::new(Node {
                id: ID.into(),
                secret_id: SECRET.into(),
                name: "n1".into(),
                status: "ready".into(),
                attributes: Some(IndexMap::from(attributes)),
                ..Node::default()
            })),
            ..NodeRegisterRequest::default()
        }
    }

    pub(crate) async fn register(
        rpc: &NodeRpc,
        req: &NodeRegisterRequest,
    ) -> Result<NodeUpdateResponse, String> {
        call(rpc, METHOD_REGISTER, req).await
    }

    /// A heartbeat of the node of [`request`].
    pub(crate) fn heartbeat(status: &str) -> NodeUpdateStatusRequest {
        NodeUpdateStatusRequest {
            region: "global".into(),
            node_id: ID.into(),
            auth_token: SECRET.into(),
            status: status.into(),
            ..NodeUpdateStatusRequest::default()
        }
    }

    pub(crate) async fn beat(
        rpc: &NodeRpc,
        req: &NodeUpdateStatusRequest,
    ) -> Result<NodeUpdateResponse, String> {
        call(rpc, METHOD_UPDATE_STATUS, req).await
    }

    async fn call(
        rpc: &NodeRpc,
        method: &str,
        req: &impl serde::Serialize,
    ) -> Result<NodeUpdateResponse, String> {
        let body = encode(req).unwrap();
        let answer = rpc
            .call(
                method,
                &body,
                false,
                &rpc.patience(None),
                &CancellationToken::new(),
            )
            .await;
        let answer = answer.map_err(|e| e.text)?;
        Ok(ronin_rpc::decode(&answer).unwrap())
    }

    pub(crate) fn index(rpc: &NodeRpc) -> u64 {
        rpc.api.log.reader().snapshot().index()
    }

    // req: WIRE-001 (the answer names the index, a TTL of 10 s to 20 s and the
    // servers of the region, as recorded; a registration that changes nothing
    // writes nothing, whatever the order of its maps)
    #[tokio::test]
    async fn a_registration_is_written_once() {
        let rpc = leading();
        let first = register(&rpc, &request()).await.unwrap();
        let ttl = first.heartbeat_ttl;
        assert!((10_000_000_000..=20_000_000_000).contains(&ttl), "{ttl}");
        let want = NodeUpdateResponse {
            heartbeat_ttl: ttl,
            index: 1,
            leader_rpc_addr: LEADER.into(),
            node_modify_index: 1,
            num_nodes: 1,
            scheduling_eligibility: "eligible".into(),
            servers: Some(vec![NodeServerInfo {
                datacenter: "dc7".into(),
                rpc_advertise_addr: "127.0.0.9:4647".into(),
                ..NodeServerInfo::default()
            }]),
            ..NodeUpdateResponse::default()
        };
        assert_eq!(first, want);
        let mut again = request();
        let node = again.node.as_mut().unwrap();
        node.attributes.as_mut().unwrap().reverse();
        let second = register(&rpc, &again).await.unwrap();
        assert!(second.heartbeat_ttl > 0);
        let want = NodeUpdateResponse {
            heartbeat_ttl: second.heartbeat_ttl,
            index: 0,
            node_modify_index: 0,
            ..want
        };
        assert_eq!((second, index(&rpc)), (want, 1));

        // One that is down is written each time and stays so until its heartbeat, which
        // is to come at once; one that changed is written.
        let state = rpc.api.log.reader().snapshot();
        let down = Node {
            status: "down".into(),
            ..Node::clone(state.node(ID).unwrap())
        };
        let down = Write::UpsertNode(Box::new(down));
        rpc.api.log.write(down).await.unwrap();
        for index in [3, 4] {
            let still = register(&rpc, &again).await.unwrap();
            assert_eq!((still.index, still.heartbeat_ttl), (index, 0));
            let state = rpc.api.log.reader().snapshot();
            assert_eq!(state.node(ID).unwrap().status, "down");
            let leader = rpc.api.leader.as_ref().unwrap();
            assert_eq!(leader.read(|l| l.heartbeats().tracked()), 0);
        }
        let back = beat(&rpc, &heartbeat("ready")).await.unwrap();
        assert_eq!(back.index, 5);
        assert!(back.heartbeat_ttl > 0);
        again.node.as_mut().unwrap().name = "n2".into();
        assert_eq!(register(&rpc, &again).await.unwrap().index, 6);
    }

    // req: WIRE-001 (as recorded, `returns`: a registration leaves a node `disconnected`
    // or `ready`, whatever it says; the heartbeats after it make one that was away
    // `initializing`, then `ready`)
    #[tokio::test]
    async fn a_registration_changes_no_status() {
        let rpc = leading();
        register(&rpc, &request()).await.unwrap();
        let status = |rpc: &NodeRpc| {
            let state = rpc.api.log.reader().snapshot();
            state.node(ID).unwrap().status.clone()
        };
        let mut req = request();
        req.node.as_mut().unwrap().status = "initializing".into();
        assert_eq!(register(&rpc, &req).await.unwrap().index, 0);
        let state = rpc.api.log.reader().snapshot();
        let away = Node {
            status: "disconnected".into(),
            ..Node::clone(state.node(ID).unwrap())
        };
        rpc.api
            .log
            .write(Write::UpsertNode(Box::new(away)))
            .await
            .unwrap();
        for name in ["n2", "n3"] {
            req.node.as_mut().unwrap().name = name.into();
            assert!(register(&rpc, &req).await.unwrap().heartbeat_ttl > 0);
            assert_eq!(status(&rpc), "disconnected");
        }
        for want in ["initializing", "ready"] {
            beat(&rpc, &heartbeat("ready")).await.unwrap();
            assert_eq!(status(&rpc), want);
            register(&rpc, &req).await.unwrap();
            assert_eq!(status(&rpc), want);
        }
    }

    // req: WIRE-001 (as recorded, `index`: without an evaluation `EvalCreateIndex` is the
    // index after the node's if the state has an allocation of the node, also one that
    // has ended, and the call is one that evaluates; else 0)
    #[tokio::test]
    async fn an_answer_without_evaluations_has_an_index() {
        for (on, more) in [(ID, 1), ("another", 0)] {
            let mut store = StateStore::new();
            let mut txn = store.next_txn();
            txn.upsert_alloc(Allocation {
                id: "a".into(),
                node_id: on.into(),
                client_status: "complete".into(),
                ..Allocation::default()
            });
            txn.commit();
            let rpc = leading_over(store);
            let mut req = request();
            req.node.as_mut().unwrap().status = "initializing".into();
            let index_of = |answer: NodeUpdateResponse| {
                assert_eq!(answer.eval_i_ds, None);
                (answer.index, answer.eval_create_index)
            };
            assert_eq!(index_of(register(&rpc, &req).await.unwrap()), (2, 0));
            let ready = beat(&rpc, &heartbeat("ready")).await.unwrap();
            assert_eq!(index_of(ready), (3, 4 * more));
            let same = beat(&rpc, &heartbeat("ready")).await.unwrap();
            assert_eq!(index_of(same), (0, 0));
            req.node.as_mut().unwrap().name = "n2".into();
            assert_eq!(index_of(register(&rpc, &req).await.unwrap()), (4, 0));
            let state = rpc.api.log.reader().snapshot();
            let down = Node {
                status: "down".into(),
                ..Node::clone(state.node(ID).unwrap())
            };
            rpc.api
                .log
                .write(Write::UpsertNode(Box::new(down)))
                .await
                .unwrap();
            let still = register(&rpc, &req).await.unwrap();
            assert_eq!(index_of(still), (6, 7 * more));
        }
    }

    // req: WIRE-001 (a node that names no pool is in `default`; another one is made if it
    // is missing, whatever `CreateNodePool` says, as recorded; the class is the leader's)
    #[tokio::test]
    async fn a_node_has_a_pool() {
        let rpc = leading();
        let mut req = request();
        req.node.as_mut().unwrap().computed_class = "x".into();
        register(&rpc, &req).await.unwrap();
        let state = rpc.api.log.reader().snapshot();
        let node = state.node(ID).unwrap();
        assert_eq!(node.node_pool, "default");
        assert!(node.computed_class.starts_with("v1:"));
        req.node.as_mut().unwrap().node_pool = "gpu".into();
        assert!(!req.create_node_pool);
        register(&rpc, &req).await.unwrap();
        let state = rpc.api.log.reader().snapshot();
        assert!(state.node_pool("gpu").is_some());
        assert_eq!(register(&rpc, &req).await.unwrap().index, 0);
    }

    /// A log where somebody writes the second right before each write.
    #[derive(Debug)]
    struct Raced(Arc<dyn Log>, Write);

    impl Log for Raced {
        fn write(&self, write: Write) -> BoxFuture<'_, Result<(u64, Applied), LogError>> {
            Box::pin(async move {
                self.0.write(self.1.clone()).await?;
                self.0.write(write).await
            })
        }

        fn reader(&self) -> StateReader {
            self.0.reader()
        }
    }

    // req: WIRE-001 (the answer has the eligibility that was written, not the
    // one from before)
    #[tokio::test]
    async fn the_answer_has_the_written_eligibility() {
        let mut rpc = leading();
        register(&rpc, &request()).await.unwrap();
        let ineligible = Write::Eligibility {
            node_id: ID.into(),
            eligibility: "ineligible".into(),
            seed: None,
        };
        rpc.api.log = Arc::new(Raced(rpc.api.log, ineligible));
        let mut req = request();
        req.node.as_mut().unwrap().name = "n2".into();
        let answer = register(&rpc, &req).await.unwrap();
        assert_eq!((answer.index, answer.num_nodes), (3, 1));
        assert_eq!(answer.scheduling_eligibility, "ineligible");
    }

    // req: WIRE-001 (plan Q8: a full cluster refuses a new node before it is in
    // the log; the apply, which refuses it too, does not run here)
    #[test]
    fn a_new_node_is_refused_before_the_log_when_the_cluster_is_full() {
        let mut store = StateStore::new();
        let mut txn = store.next_txn();
        for i in 0..MAX_NODES {
            txn.upsert_node(Node {
                id: i.to_string(),
                ..Node::default()
            });
        }
        txn.commit();
        let judged = leading_over(store).judged(&encode(&request()).unwrap());
        assert_eq!(judged.map(|_| ()), Err(ERR_TOO_MANY.to_owned()));
    }

    // req: WIRE-001, SEC-004 (what is refused writes nothing, and no text has
    // the secret)
    #[tokio::test]
    async fn a_refused_registration_writes_nothing() {
        let rpc = leading();
        register(&rpc, &request()).await.unwrap();
        let with = |change: fn(&mut NodeRegisterRequest)| {
            let mut req = request();
            change(&mut req);
            encode(&req).unwrap()
        };
        // The secret where the node should be.
        let odd = IndexMap::from([("Node", SECRET)]);
        for (body, want) in [
            (with(|r| r.region = "eu".into()), "No path to region".into()),
            (
                with(|r| r.region = String::new()),
                "missing region for target RPC".into(),
            ),
            (
                with(|r| r.node = None),
                "missing node for client registration".to_owned(),
            ),
            (
                with(|r| r.node.as_mut().unwrap().id = "x".into()),
                ERR_ID_LENGTH.into(),
            ),
            (
                with(|r| r.node.as_mut().unwrap().secret_id = "other".into()),
                ERR_SECRET.into(),
            ),
            (vec![0; MAX_BODY + 1], ERR_BODY.into()),
        ] {
            let refused = rpc
                .call(
                    METHOD_REGISTER,
                    &body,
                    false,
                    &rpc.patience(None),
                    &CancellationToken::new(),
                )
                .await;
            assert_eq!(refused.unwrap_err().text, want);
        }
        for body in [encode(&odd).unwrap(), vec![0xc1], vec![0; MAX_BODY]] {
            let refused = rpc
                .call(
                    METHOD_REGISTER,
                    &body,
                    false,
                    &rpc.patience(None),
                    &CancellationToken::new(),
                )
                .await;
            let text = refused.unwrap_err().text;
            assert!(!text.contains("5ec2e700"), "{text}");
            assert_ne!(text, ERR_BODY, "it was decoded");
        }
        assert_eq!(index(&rpc), 1);
    }

    // req: WIRE-001 (a heartbeat with another status writes it and names the
    // evaluations; one with the same status writes nothing, as recorded, and
    // renews the timer)
    #[tokio::test]
    async fn a_heartbeat_writes_only_a_change() {
        let rpc = leading();
        let mut req = request();
        req.node.as_mut().unwrap().status = "initializing".into();
        let registered = register(&rpc, &req).await.unwrap();
        let system = ronin_structs::Job {
            id: "sys".into(),
            namespace: "default".into(),
            r#type: "system".into(),
            ..ronin_structs::Job::default()
        };
        let system = Write::Register {
            job: Box::new(system),
            eval_id: None,
            submission: ronin_server::commit::Submission::Carried,
        };
        rpc.api.log.write(system).await.unwrap();

        let ready = beat(&rpc, &heartbeat("ready")).await.unwrap();
        let state = rpc.api.log.reader().snapshot();
        assert_eq!(state.node(ID).unwrap().status, "ready");
        let made: Vec<_> = state.evals().map(|e| e.id.clone()).collect();
        assert_eq!(made.len(), 1);
        let want = NodeUpdateResponse {
            heartbeat_ttl: ready.heartbeat_ttl,
            index: 3,
            node_modify_index: 3,
            eval_create_index: 3,
            eval_i_ds: Some(made),
            ..registered
        };
        assert_eq!(ready, want);

        let leader = rpc.api.leader.as_ref().unwrap();
        leader.with(|l| l.node_removed(ID));
        let same = beat(&rpc, &heartbeat("ready")).await.unwrap();
        assert!((10_000_000_000..=20_000_000_000).contains(&same.heartbeat_ttl));
        let want = NodeUpdateResponse {
            heartbeat_ttl: same.heartbeat_ttl,
            index: 0,
            node_modify_index: 0,
            eval_create_index: 0,
            eval_i_ds: None,
            ..want
        };
        assert_eq!((same, index(&rpc)), (want, 3));
        assert_eq!(leader.read(|l| l.heartbeats().tracked()), 1);

        // One that the leader gave up comes back.
        for (n, away) in ["down", "disconnected"].into_iter().enumerate() {
            let node = Node::clone(rpc.api.log.reader().snapshot().node(ID).unwrap());
            let node = Node {
                status: away.into(),
                ..node
            };
            let away = Write::UpsertNode(Box::new(node));
            rpc.api.log.write(away).await.unwrap();
            let back = beat(&rpc, &heartbeat("ready")).await.unwrap();
            assert_eq!(back.index, 5 + 2 * u64::try_from(n).unwrap());
        }
    }

    // req: WIRE-001, SEC-004 (plan Q6: an unknown node, another secret and none
    // get the same answer, as recorded after a purge; no answer has the secret,
    // and nothing is written)
    #[tokio::test]
    async fn a_refused_heartbeat_writes_nothing() {
        let rpc = leading();
        register(&rpc, &request()).await.unwrap();
        let with = |change: fn(&mut NodeUpdateStatusRequest)| {
            let mut req = heartbeat("initializing");
            change(&mut req);
            req
        };
        for (req, want) in [
            (with(|r| r.auth_token = "other".into()), ERR_PERMISSION),
            (with(|r| r.auth_token = "".into()), ERR_PERMISSION),
            (with(|r| r.node_id = SECRET.into()), ERR_PERMISSION),
            (
                with(|r| (r.status, r.auth_token) = ("down".into(), "x".into())),
                ERR_PERMISSION,
            ),
            (with(|r| r.status = "down".into()), ERR_STATUS),
            (with(|r| r.status = SECRET.into()), ERR_STATUS),
            (with(|r| r.status = String::new()), ERR_STATUS),
            (with(|r| r.region = "eu".into()), ERR_REGION),
            (with(|r| r.region = String::new()), ERR_NO_REGION),
        ] {
            assert_eq!(beat(&rpc, &req).await, Err(want.to_owned()));
        }
        let odd = IndexMap::from([("UpdatedAt", SECRET)]);
        let refused = call(&rpc, METHOD_UPDATE_STATUS, &odd).await.unwrap_err();
        assert!(!refused.contains("5ec2e700"), "{refused}");
        assert_eq!(format!("{:?}", heartbeat("ready").auth_token), "<secret>");
        assert_eq!(index(&rpc), 1);
    }

    // req: WIRE-001 (registrations that take every turn hold up no heartbeat, but
    // the next large request)
    #[tokio::test]
    async fn a_heartbeat_waits_for_no_turn() {
        let rpc = leading();
        register(&rpc, &request()).await.unwrap();
        let _all = TURNS.acquire_many(4).await.unwrap();
        let req = heartbeat("initializing");
        let limit = Duration::from_secs(10);
        let answer = tokio::time::timeout(limit, beat(&rpc, &req)).await;
        assert_eq!(answer.unwrap().unwrap().index, 2);
        let mut large = pin!(turn(SMALL_BODY + 1));
        assert!(now(&mut large).await.is_none(), "a large one waits");
    }

    // req: WIRE-001 (a large event in a heartbeat is decoded within the limits
    // of a registration, and kept nowhere)
    #[tokio::test]
    async fn a_heartbeats_event_is_not_kept() {
        let rpc = leading();
        register(&rpc, &request()).await.unwrap();
        let details = (0..1000).map(|i| (i.to_string(), "v".repeat(100)));
        let mut req = heartbeat("initializing");
        req.node_event = Some(Box::new(ronin_structs::NodeEvent {
            details: Some(details.collect()),
            ..ronin_structs::NodeEvent::default()
        }));
        assert_eq!(beat(&rpc, &req).await.unwrap().index, 2);
        let state = rpc.api.log.reader().snapshot();
        let events = state.node(ID).unwrap().events.as_ref();
        assert_eq!(events.unwrap().len(), 1, "only its registration");
    }

    // req: WIRE-001, SEC-004 (a node that is purged while its heartbeat is
    // written: the client is told to register again)
    #[tokio::test]
    async fn a_node_purged_meanwhile_is_refused() {
        let mut rpc = leading();
        register(&rpc, &request()).await.unwrap();
        let purge = Write::NodePurge {
            node_id: ID.into(),
            seed: None,
        };
        rpc.api.log = Arc::new(Raced(rpc.api.log, purge));
        let refused = beat(&rpc, &heartbeat("initializing")).await;
        assert_eq!(refused, Err(ERR_PERMISSION.to_owned()));
    }

    /// A log that takes long for a client's write: the timers that are due run
    /// out meanwhile, and their expiries come right behind it. `after` comes
    /// last, before the client has its answer.
    #[derive(Debug)]
    struct Held {
        log: Arc<dyn Log>,
        leader: LeaderHandle,
        after: Option<Write>,
        fails: bool,
    }

    impl Log for Held {
        fn write(&self, write: Write) -> BoxFuture<'_, Result<(u64, Applied), LogError>> {
            Box::pin(async move {
                self.leader.with(Leader::tick);
                if self.fails {
                    return Err(LogError::NotLeader(String::new()));
                }
                let outbox = self.leader.with(Leader::take_outbox);
                let expiries = writes_of(outbox, &RandomIdGen).into_iter();
                let expiries: Vec<_> = expiries.filter_map(|w| self.leader.still_due(w)).collect();
                let answer = self.log.write(write).await;
                for write in expiries.into_iter().chain(self.after.clone()) {
                    self.log.write(write).await?;
                }
                answer
            })
        }

        fn reader(&self) -> StateReader {
            self.log.reader()
        }
    }

    /// The leader of the node of [`request`], which has `status` and whose timer
    /// is due, over [`Held`].
    fn held(status: &str, fails: bool, after: Option<Write>) -> NodeRpc {
        let mut store = StateStore::new();
        let mut txn = store.next_txn();
        txn.upsert_node(Node {
            status: status.into(),
            node_pool: "default".into(),
            ..Node::clone(request().node.as_ref().unwrap())
        });
        txn.commit();
        let mut config = LeaderConfig::default();
        config.heartbeat.failover_ttl = Duration::ZERO;
        let mut rpc = leading_with(store, config);
        rpc.api.log = Arc::new(Held {
            log: rpc.api.log,
            leader: rpc.api.leader.clone().unwrap(),
            after,
            fails,
        });
        rpc
    }

    fn status(rpc: &NodeRpc) -> String {
        let state = rpc.api.log.reader().snapshot();
        state.node(ID).unwrap().status.clone()
    }

    // req: WIRE-001, spec 05 §3 (a node whose timer runs out while what it sent
    // is written stays as it says: it was heard from)
    #[tokio::test]
    async fn a_timer_that_runs_out_during_the_write_is_void() {
        for before in ["ready", "initializing", "disconnected"] {
            let rpc = held(before, false, None);
            let mut changed = request();
            changed.node.as_mut().unwrap().name = "n2".into();
            register(&rpc, &changed).await.unwrap();
            assert_eq!(status(&rpc), before, "registers");
        }
        for (before, says) in [("ready", "initializing"), ("disconnected", "ready")] {
            let rpc = held(before, false, None);
            beat(&rpc, &heartbeat(says)).await.unwrap();
            assert_eq!(status(&rpc), "initializing", "{before}, heartbeat");
        }
    }

    // req: WIRE-001, spec 05 §3 (a write that fails: the node was heard from, and has a
    // new timer, also one that was away)
    #[tokio::test]
    async fn a_failed_write_gives_the_node_a_new_timer() {
        for (before, says) in [("ready", "initializing"), ("disconnected", "ready")] {
            let rpc = held(before, true, None);
            let refused = beat(&rpc, &heartbeat(says)).await;
            assert_eq!(refused, Err(ERR_NO_LEADER.to_owned()));
            let leader = rpc.api.leader.as_ref().unwrap();
            assert_eq!(leader.with(Leader::take_outbox).expired, []);
            let timers = leader.read(|l| l.heartbeats().tracked());
            assert_eq!(timers, 1, "{before}");
        }
    }

    // req: WIRE-001, SEC-004 (a node that is purged before its client has the
    // answer: no timer is left, and the client is told to register again)
    #[tokio::test]
    async fn a_purged_node_gets_no_timer() {
        let purge = Write::NodePurge {
            node_id: ID.into(),
            seed: None,
        };
        let rpc = held("ready", false, Some(purge));
        let refused = beat(&rpc, &heartbeat("initializing")).await;
        assert_eq!(refused, Err(ERR_PERMISSION.to_owned()));
        let leader = rpc.api.leader.as_ref().unwrap();
        assert_eq!(leader.read(|l| l.heartbeats().tracked()), 0);
    }

    // req: WIRE-001 (only a leader with its majority answers)
    #[tokio::test]
    async fn a_registration_needs_a_leader() {
        let refused = Err(ERR_NO_LEADER.to_owned());
        let lost = leading();
        let lost = NodeRpc {
            api: Api {
                cluster: Arc::new(StaticCluster::default()),
                ..lost.api
            },
            ..lost
        };
        assert_eq!(register(&lost, &request()).await, refused);
        assert_eq!(beat(&lost, &heartbeat("ready")).await, refused);
        let deposed = leading();
        deposed.api.leader.as_ref().unwrap().with(Leader::revoke);
        assert_eq!(register(&deposed, &request()).await, refused);
        for rpc in [lost, deposed] {
            assert_eq!(index(&rpc), 0);
        }
    }

    // req: WIRE-001 (a client is told of the write's refusal as it is, and that
    // the leader is gone as anywhere else)
    #[test]
    fn a_failed_write_says_why() {
        let gone = LogError::NotLeader(LEADER.into());
        assert_eq!(refused(gone), ERR_NO_LEADER);
        let other = LogError::Commit(CommitError::Refused(ERR_SECRET));
        assert_eq!(refused(other), ERR_SECRET);
        let halted = LogError::Halted("x".into());
        assert_eq!(refused(halted), "the log halted: x");
    }

    // req: WIRE-004 (a call that was passed on is one of the node methods: none
    // of ronin's own, so nothing is passed on twice)
    #[tokio::test]
    async fn no_other_method_is_passed_on() {
        let rpc = leading();
        for method in [METHOD_NODE, "Ronin.Http", "Status.Ping", "Node.Nope"] {
            let refused = rpc
                .call(
                    method,
                    &[0xc0],
                    true,
                    &rpc.patience(None),
                    &CancellationToken::new(),
                )
                .await
                .unwrap_err();
            assert_eq!(refused.text, unknown_method(method).text);
        }
    }

    /// A state that the test writes itself.
    #[derive(Debug, Default)]
    pub(crate) struct Kept(std::sync::Mutex<StateStore>);

    impl Kept {
        pub(crate) fn at(&self, index: u64, change: impl FnOnce(&mut Txn<'_>)) {
            let mut store = self.0.lock().unwrap();
            let mut txn = store.txn(index).unwrap();
            change(&mut txn);
            txn.commit();
        }

        /// The node has the allocation `id`, written at `index`.
        pub(crate) fn has_alloc(&self, id: &str, index: u64) {
            self.at(index, |txn| txn.upsert_alloc(alloc(id, ID, index)));
        }

        /// The server starts again from its snapshot, taken at `index`.
        pub(crate) fn restart(&self, index: u64) {
            let mut store = self.0.lock().unwrap();
            let mut bin = Vec::new();
            ronin_state::StateExt::write_snapshot(&*store.reader().snapshot(), &mut bin).unwrap();
            store.restore(index, &bin).unwrap();
        }

        /// The node goes.
        pub(crate) fn purge(&self, index: u64) {
            self.at(index, |txn| {
                txn.delete_node(ID).unwrap();
            });
        }

        /// The node of [`request`] comes.
        pub(crate) fn register(&self, index: u64) {
            self.at(index, |txn| {
                txn.upsert_node(Node::clone(request().node.as_ref().unwrap()));
            });
        }
    }

    impl Log for Kept {
        fn write(&self, _: Write) -> BoxFuture<'_, Result<(u64, Applied), LogError>> {
            panic!("a read writes nothing");
        }

        fn reader(&self) -> StateReader {
            self.0.lock().unwrap().reader()
        }
    }

    /// A server that leads, and has the node of [`request`] since index 5.
    pub(crate) fn reading() -> (NodeRpc, Arc<Kept>, FakeClock) {
        let kept = Arc::new(Kept::default());
        kept.register(5);
        let clock = FakeClock::default();
        let mut rpc = leading();
        rpc.api.log = Arc::clone(&kept) as Arc<dyn Log>;
        rpc.api.clock = Arc::new(clock.clone());
        (rpc, kept, clock)
    }

    /// The allocation `id` on `node`, written at `modified`; the client was told
    /// of it at 7.
    pub(crate) fn alloc(id: &str, node: &str, modified: u64) -> Allocation {
        Allocation {
            id: id.into(),
            node_id: node.into(),
            modify_index: modified,
            alloc_modify_index: 7,
            ..Allocation::default()
        }
    }

    /// The plan that places the allocation `id` on the node of [`request`].
    pub(crate) fn places(id: &str) -> Write {
        let plan = PlanResult {
            committed: PlanRequest {
                upsert: IndexMap::from([(ID.to_owned(), vec![alloc(id, ID, 0)])]),
                ..PlanRequest::default()
            },
            ..PlanResult::default()
        };
        Write::Plan(PlanQueue::default().ticket(), plan)
    }

    /// What a client asks that has seen `seen`.
    pub(crate) fn read(seen: u64) -> NodeSpecificRequest {
        NodeSpecificRequest {
            region: "global".into(),
            node_id: ID.into(),
            secret_id: SECRET.into(),
            auth_token: SECRET.into(),
            allow_stale: seen > 0,
            min_query_index: seen,
            ..NodeSpecificRequest::default()
        }
    }

    pub(crate) async fn allocs(
        rpc: &NodeRpc,
        req: NodeSpecificRequest,
    ) -> Result<NodeClientAllocsResponse, String> {
        let body = Body::new(encode(&req).unwrap());
        // Not for ever, if one waits that should not.
        let answer = tokio::time::timeout(
            Duration::from_secs(10),
            rpc.asked::<NodeSpecificRequest>(body, None),
        );
        let answer = answer.await.unwrap();
        Ok(ronin_rpc::decode(&answer.map_err(|e| e.text)?).unwrap())
    }

    /// The answer with these allocations.
    pub(crate) fn told(index: u64, allocs: &[&str]) -> NodeClientAllocsResponse {
        let allocs = allocs.iter().map(|id| ((*id).to_owned(), 7));
        NodeClientAllocsResponse {
            allocs: Some(allocs.collect()),
            index,
            known_leader: true,
            migrate_tokens: Some(IndexMap::new()),
            ..NodeClientAllocsResponse::default()
        }
    }

    /// What `call` has come to by now; `None` if it waits.
    pub(crate) async fn now<T>(call: &mut Pin<&mut impl Future<Output = T>>) -> Option<T> {
        tokio::select! {
            biased;
            answer = call => Some(answer),
            () = std::future::ready(()) => None,
        }
    }

    // req: WIRE-001 (as recorded: every allocation of the node with its
    // `AllocModifyIndex`, those that ended too, no migrate token, and the index
    // of the allocations' table, at least 1)
    #[tokio::test]
    async fn a_read_has_the_nodes_allocations() {
        let (rpc, kept, _) = reading();
        assert_eq!(allocs(&rpc, read(0)).await, Ok(told(1, &[])));
        kept.at(8, |txn| {
            txn.upsert_alloc(alloc("a", ID, 8));
            txn.upsert_alloc(Allocation {
                desired_status: "stop".into(),
                client_status: "complete".into(),
                ..alloc("b", ID, 8)
            });
        });
        kept.at(9, |txn| txn.upsert_alloc(alloc("c", "other", 9)));
        assert_eq!(allocs(&rpc, read(0)).await, Ok(told(9, &["a", "b"])));
    }

    /// An allocation that moved to the node of [`request`] from [`OTHER`].
    struct Moved {
        disk: Option<EphemeralDisk>,
        new: Allocation,
        old: Option<Allocation>,
        secret: Option<String>,
    }

    type Change = dyn Fn(&mut Moved);

    /// A node without allocations.
    const THIRD: &str = "00000000-0000-4000-8000-000000000003";

    // typos:off (encoded bytes; the first vector of `docs/protocol/migrate-token.md`)
    const OLD_SECRET: &str = "3f1c2d84-5a6b-4c7d-8e9f-0a1b2c3d4e5f";
    const OLD: &str = "b7e6d5c4-1a2b-4f3e-9d8c-7f6e5d4c3b2a";
    const MOVES: &str =
        "C5SHymnNSS8T7wcHK7owQaFGH6sNZlkTdKZXN-8y_HNVsffPLWpm-NW7I_PYDRBkukkfilTKGX3fXyjhr1FQ9w==";
    // typos:on

    /// The server after `change`, and the migrate tokens in its answer to the node of
    /// [`request`].
    async fn moved(change: impl FnOnce(&mut Moved)) -> (NodeRpc, IndexMap<String, Secret>) {
        let mut moved = Moved {
            disk: Some(EphemeralDisk {
                migrate: true,
                ..EphemeralDisk::default()
            }),
            new: Allocation {
                previous_allocation: OLD.into(),
                task_group: "g".into(),
                desired_status: "run".into(),
                ..alloc("new", ID, 8)
            },
            old: Some(alloc(OLD, OTHER, 8)),
            secret: Some(OLD_SECRET.into()),
        };
        change(&mut moved);
        let group = TaskGroup {
            name: "g".into(),
            ephemeral_disk: moved.disk.map(Box::new),
            ..TaskGroup::default()
        };
        let job = Job {
            task_groups: Some(vec![group]),
            ..Job::default()
        };
        moved.new.job = Some(Arc::new(job));
        let (rpc, kept, _) = reading();
        kept.at(8, |txn| {
            txn.upsert_alloc(moved.new);
            if let Some(old) = moved.old {
                txn.upsert_alloc(old);
            }
            if let Some(secret) = moved.secret {
                txn.upsert_node(Node {
                    id: OTHER.into(),
                    secret_id: secret.into(),
                    ..Node::default()
                });
            }
            txn.upsert_node(Node {
                id: THIRD.into(),
                secret_id: "third".into(),
                ..Node::default()
            });
        });
        let answer = allocs(&rpc, read(0)).await.unwrap();
        assert!(answer.allocs.unwrap().contains_key("new"));
        (rpc, answer.migrate_tokens.unwrap())
    }

    // req: WIRE-001, SEC-004 (`docs/protocol/migrate-token.md` §2: the node with the
    // replacement alone gets the token for the data of the allocation before it,
    // whatever the clients say of the two, also through a follower; no `Debug` text
    // has it)
    #[tokio::test]
    async fn a_replacement_gets_a_token_for_its_data() {
        let has: [&Change; 3] = [&|_| {}, &|m| m.disk.as_mut().unwrap().sticky = true, &|m| {
            m.new.client_status = "running".into();
            let old = m.old.as_mut().unwrap();
            old.client_status = "lost".into();
            old.desired_status = "stop".into();
        }];
        for change in has {
            let (rpc, tokens) = moved(change).await;
            assert!(!format!("{tokens:?}").contains(MOVES));
            assert_eq!(tokens, IndexMap::from([("new".into(), MOVES.into())]));
            let body = Body::new(encode(&read(0)).unwrap());
            let passed_on = rpc.asked::<NodeSpecificRequest>(body, Some(Body::new(Vec::new())));
            let answer: NodeClientAllocsResponse =
                ronin_rpc::decode(&passed_on.await.unwrap()).unwrap();
            assert_eq!(answer.migrate_tokens, Some(tokens));
            let others: [(_, _, &[&str]); 2] = [(OTHER, OLD_SECRET, &[OLD]), (THIRD, "third", &[])];
            for (id, secret, has) in others {
                let other = NodeSpecificRequest {
                    node_id: id.into(),
                    auth_token: secret.into(),
                    ..read(0)
                };
                assert_eq!(allocs(&rpc, other).await, Ok(told(8, has)), "{id}");
            }
        }
    }

    // req: WIRE-001 (`docs/protocol/migrate-token.md` §1 and §2)
    #[tokio::test]
    async fn without_data_that_moves_there_is_no_token() {
        let none: [(&str, &Change); 12] = [
            ("no disk", &|m| m.disk = None),
            ("neither", &|m| m.disk = Some(EphemeralDisk::default())),
            ("sticky", &|m| {
                m.disk = Some(EphemeralDisk {
                    sticky: true,
                    ..EphemeralDisk::default()
                });
            }),
            ("no group", &|m| m.new.task_group = "other".into()),
            ("the first", &|m| m.new.previous_allocation = String::new()),
            ("the same node", &|m| {
                m.old.as_mut().unwrap().node_id = ID.into();
            }),
            ("collected", &|m| m.old = None),
            ("its node is gone", &|m| m.secret = None),
            ("stopped", &|m| m.new.desired_status = "stop".into()),
            ("evicted", &|m| m.new.desired_status = "evict".into()),
            ("a long key", &|m| m.secret = Some("k".repeat(65))),
            ("no key", &|m| m.secret = Some(String::new())),
        ];
        for (why, change) in none {
            assert_eq!(moved(change).await.1, IndexMap::new(), "{why}");
        }
    }

    // req: WIRE-001 (a read waits for a change to an allocation of its node: a
    // new one, a changed one, one that is purged; not for another node's, nor for
    // its node's status)
    #[tokio::test]
    async fn a_read_waits_for_its_nodes_allocations() {
        let (rpc, kept, _) = reading();
        let mut call = pin!(allocs(&rpc, read(1)));
        assert_eq!(now(&mut call).await, None);
        kept.at(8, |txn| txn.upsert_alloc(alloc("x", "other", 8)));
        assert_eq!(now(&mut call).await, None, "another node's");
        kept.at(9, |txn| {
            let node = Node::clone(request().node.as_ref().unwrap());
            txn.upsert_node(Node {
                status: "down".into(),
                ..node
            });
        });
        assert_eq!(now(&mut call).await, None, "its status");
        kept.at(10, |txn| txn.upsert_alloc(alloc("a", ID, 10)));
        assert_eq!(now(&mut call).await, Some(Ok(told(10, &["a"]))));

        let mut call = pin!(allocs(&rpc, read(10)));
        assert_eq!(now(&mut call).await, None);
        kept.at(11, |txn| txn.upsert_alloc(alloc("a", ID, 11)));
        assert_eq!(now(&mut call).await, Some(Ok(told(11, &["a"]))), "changed");

        let mut call = pin!(allocs(&rpc, read(11)));
        assert_eq!(now(&mut call).await, None);
        kept.at(12, |txn| {
            txn.delete_alloc("a").unwrap();
        });
        assert_eq!(now(&mut call).await, Some(Ok(told(12, &[]))), "purged");

        // What changes between two calls is told at once, a purge too.
        kept.at(13, |txn| txn.upsert_alloc(alloc("a", ID, 13)));
        assert_eq!(allocs(&rpc, read(12)).await, Ok(told(13, &["a"])));
        kept.at(14, |txn| {
            txn.delete_alloc("a").unwrap();
        });
        assert_eq!(allocs(&rpc, read(13)).await, Ok(told(14, &[])));

        // Not what other nodes had meanwhile, but that one of two went, and not
        // the one that changed last.
        kept.at(15, |txn| txn.upsert_alloc(alloc("a", ID, 15)));
        kept.at(16, |txn| txn.upsert_alloc(alloc("b", ID, 16)));
        kept.at(17, |txn| txn.upsert_alloc(alloc("x", "other", 17)));
        let mut call = pin!(allocs(&rpc, read(16)));
        assert_eq!(now(&mut call).await, None);
        kept.at(18, |txn| {
            txn.delete_alloc("a").unwrap();
        });
        assert_eq!(now(&mut call).await, Some(Ok(told(18, &["b"]))));
    }

    // req: WIRE-001 (as recorded: a read waits for `MaxQueryTime`, 5 minutes for 0
    // and less and at most, and up to a sixteenth more; then it answers with the
    // same index)
    #[tokio::test]
    async fn a_read_ends_after_its_time() {
        const SECOND: i64 = 1_000_000_000;
        for (asked, secs) in [
            (0, 300),
            (300 * SECOND, 300),
            (-SECOND, 300),
            (16 * SECOND, 16),
            (480 * SECOND, 300),
            (i64::MAX, 300),
        ] {
            let (rpc, _, clock) = reading();
            let req = NodeSpecificRequest {
                max_query_time: asked,
                ..read(1)
            };
            let mut call = pin!(allocs(&rpc, req));
            assert_eq!(now(&mut call).await, None);
            let wait = Duration::from_secs(secs);
            clock.advance(wait.mul_f64(0.999));
            assert_eq!(now(&mut call).await, None, "{asked}");
            clock.advance(wait.mul_f64(0.001 + 1.0 / 16.0));
            assert_eq!(now(&mut call).await, Some(Ok(told(1, &[]))), "{asked}");
        }
    }

    // req: WIRE-001, SEC-004 (plan Q6: an unknown node, another secret and none get
    // the same answer; `SecretID` does not count)
    #[tokio::test]
    async fn a_read_needs_the_nodes_secret() {
        let (rpc, _, _) = reading();
        for stale in [false, true] {
            let ask = |id: &str, secret: &str, token: &str| {
                let req = NodeSpecificRequest {
                    node_id: id.into(),
                    secret_id: secret.into(),
                    auth_token: token.into(),
                    allow_stale: stale,
                    ..read(0)
                };
                allocs(&rpc, req)
            };
            for (secret, token) in [("", SECRET), ("other", SECRET)] {
                assert_eq!(ask(ID, secret, token).await, Ok(told(1, &[])));
            }
            for (id, secret, token) in [
                (ID, "", ""),
                (ID, SECRET, ""),
                (ID, SECRET, "other"),
                (ID, "other", "other"),
                (SECRET, SECRET, SECRET),
                ("", "", ""),
            ] {
                let refused = ask(id, secret, token).await;
                assert_eq!(refused, Err(ERR_PERMISSION.to_owned()));
            }
        }
        let elsewhere = NodeSpecificRequest {
            region: "eu".into(),
            ..read(0)
        };
        let refused = allocs(&rpc, elsewhere).await;
        assert_eq!(refused, Err(ERR_REGION.into()));
        for (body, want) in [
            (vec![0; MAX_BODY + 1], Some(ERR_BODY)),
            (vec![0; MAX_BODY], None),
        ] {
            let refused = rpc
                .asked::<NodeSpecificRequest>(Body::new(body), None)
                .await;
            let text = refused.unwrap_err().text;
            assert_eq!(text == ERR_BODY, want.is_some(), "{text}");
        }
        assert!(!format!("{:?}", read(0)).contains("5ec2e700"));
    }

    // req: WIRE-001, SEC-004 (as recorded: a read that is open when its node is
    // purged ends without an error and without allocations, the next is refused;
    // so too when the node comes back with another secret)
    #[tokio::test]
    async fn a_purge_ends_a_read() {
        let taken = |txn: &mut Txn<'_>| {
            let node = Node::clone(request().node.as_ref().unwrap());
            txn.upsert_node(Node {
                secret_id: "other".into(),
                ..node
            });
        };
        let purged = |txn: &mut Txn<'_>| {
            txn.delete_node(ID).unwrap();
        };
        for gone in [&purged as &dyn Fn(&mut Txn<'_>), &taken] {
            let (rpc, kept, _) = reading();
            kept.at(8, |txn| txn.upsert_alloc(alloc("a", ID, 8)));
            let mut call = pin!(allocs(&rpc, read(8)));
            assert_eq!(now(&mut call).await, None);
            kept.at(9, gone);
            assert_eq!(now(&mut call).await, Some(Ok(told(8, &[]))));
            let refused = allocs(&rpc, read(8)).await;
            assert_eq!(refused, Err(ERR_PERMISSION.to_owned()));
        }
    }

    // req: WIRE-001, SNAP-001 (a restore answers a read, once: the table's index
    // may be from long before, and a client that got it would ask in a loop)
    #[tokio::test]
    async fn a_restore_answers_a_read_once() {
        let (rpc, kept, _) = reading();
        kept.at(8, |txn| txn.upsert_alloc(alloc("a", ID, 8)));
        let mut bin = Vec::new();
        let state = kept.reader().snapshot();
        ronin_state::StateExt::write_snapshot(&*state, &mut bin).unwrap();
        kept.at(9, |txn| txn.upsert_alloc(alloc("b", ID, 9)));
        let mut call = pin!(allocs(&rpc, read(9)));
        assert_eq!(now(&mut call).await, None);
        kept.0.lock().unwrap().restore(20, &bin).unwrap();
        assert_eq!(kept.reader().snapshot().table_index(Table::Allocs), 8);
        assert_eq!(now(&mut call).await, Some(Ok(told(20, &["a"]))));

        let mut call = pin!(allocs(&rpc, read(20)));
        assert_eq!(now(&mut call).await, None, "no loop");
        // The same allocations, but restored.
        kept.0.lock().unwrap().restore(21, &bin).unwrap();
        assert_eq!(now(&mut call).await, Some(Ok(told(21, &["a"]))));
    }

    // req: WIRE-001 (keys share buckets: a change to what shares that of the
    // node's allocations answers no read with an index that the client has, which
    // would ask again at once, nor with allocations that it has)
    #[tokio::test]
    async fn a_shared_bucket_makes_no_loop() {
        let bucket = WatchKey::AllocsByNode(ID.into()).bucket();
        let mut names = (0..).map(|n: u32| n.to_string());
        let node = names.find(|n| WatchKey::Node(n.clone()).bucket() == bucket);
        let mut names = (0..).map(|n: u32| n.to_string());
        let other = names.find(|n| WatchKey::AllocsByNode(n.clone()).bucket() == bucket);
        let (node, other) = (node.unwrap(), other.unwrap());
        let (rpc, kept, clock) = reading();
        kept.at(8, |txn| txn.upsert_alloc(alloc("a", ID, 8)));
        kept.at(9, |txn| {
            txn.upsert_node(Node {
                id: node.clone(),
                ..Node::default()
            });
        });
        assert_eq!(kept.reader().snapshot().key_index(&WatchKey::Node(node)), 9);
        let mut call = pin!(allocs(&rpc, read(8)));
        assert_eq!(now(&mut call).await, None);
        kept.at(10, |txn| txn.upsert_alloc(alloc("x", &other, 10)));
        assert_eq!(now(&mut call).await, None);
        clock.advance(Duration::from_mins(6));
        assert_eq!(now(&mut call).await, Some(Ok(told(10, &["a"]))));
        // The same for the client's next read, which has seen all there is.
        let mut call = pin!(allocs(&rpc, read(10)));
        assert_eq!(now(&mut call).await, None);
        kept.at(11, |txn| txn.upsert_alloc(alloc("x", &other, 11)));
        assert_eq!(now(&mut call).await, None);
    }

    // req: WIRE-001 (a server behind what the client has seen tells it nothing:
    // a client stops what an answer lacks. A purge from before that is none)
    #[tokio::test(start_paused = true)]
    async fn an_old_state_is_not_told() {
        let (rpc, kept, clock) = reading();
        let mut call = pin!(allocs(&rpc, read(20)));
        assert_eq!(now(&mut call).await, None);
        kept.at(8, |txn| txn.upsert_alloc(alloc("a", ID, 8)));
        assert_eq!(now(&mut call).await, None);
        kept.purge(9);
        assert_eq!(now(&mut call).await, None, "purged before");
        kept.register(10);
        // As recorded, the index is that of the allocations, also if the client has
        // seen a higher one.
        kept.at(21, |_| {});
        assert_eq!(now(&mut call).await, None);
        clock.advance(Duration::from_mins(6));
        assert_eq!(now(&mut call).await, Some(Ok(told(8, &["a"]))));

        // Still behind when its time is over: a leader tells what it has, as recorded,
        // and any other server nothing (ronin's own).
        let none = || Err(ERR_NO_LEADER.to_owned());
        for (leads, seen, want) in [
            (false, 20, none()),
            (true, 20, Ok(told(1, &[]))),
            (false, 5, Ok(told(1, &[]))),
        ] {
            let (rpc, _, clock) = reading();
            if !leads {
                rpc.api.leader.as_ref().unwrap().with(Leader::revoke);
            }
            let mut call = pin!(allocs(&rpc, read(seen)));
            assert_eq!(now(&mut call).await, None);
            clock.advance(Duration::from_mins(6));
            assert_eq!(call.await, want);
        }

        // Nor what a node had that is gone by then.
        let (rpc, kept, clock) = reading();
        let mut call = pin!(allocs(&rpc, read(20)));
        kept.has_alloc("a", 6);
        assert_eq!(now(&mut call).await, None);
        kept.purge(7);
        clock.advance(Duration::from_mins(6));
        assert_eq!(now(&mut call).await, Some(Ok(told(6, &[]))));
    }

    // req: WIRE-001, WIRE-004 (without `AllowStale` only a leader answers, at the
    // end of the wait too; with it any server, which says whether it knows a
    // leader)
    #[tokio::test(start_paused = true)]
    async fn a_read_that_is_not_stale_needs_a_leader() {
        let strict = |seen| NodeSpecificRequest {
            allow_stale: false,
            ..read(seen)
        };
        let none = Err(ERR_NO_LEADER.to_owned());
        let (rpc, kept, _) = reading();
        let mut call = pin!(allocs(&rpc, strict(1)));
        assert_eq!(now(&mut call).await, None);
        rpc.api.leader.as_ref().unwrap().with(Leader::revoke);
        kept.at(8, |txn| txn.upsert_alloc(alloc("a", ID, 8)));
        assert_eq!(call.await, none);
        assert_eq!(allocs(&rpc, strict(0)).await, none);
        assert_eq!(allocs(&rpc, read(1)).await, Ok(told(8, &["a"])));
        // One that is not known here is for the leader.
        let unknown = NodeSpecificRequest {
            auth_token: "other".into(),
            ..read(1)
        };
        assert_eq!(allocs(&rpc, unknown).await, none);
        // A follower passed it on to a server that does not lead any more.
        let body = Body::new(encode(&read(1)).unwrap());
        let passed_on = rpc.asked::<NodeSpecificRequest>(body, Some(Body::new(Vec::new())));
        assert_eq!(passed_on.await.unwrap_err().text, ERR_NO_LEADER);

        let mut alone = rpc.clone();
        alone.api.cluster = Arc::new(StaticCluster::default());
        let want = NodeClientAllocsResponse {
            known_leader: false,
            ..told(8, &["a"])
        };
        assert_eq!(allocs(&alone, read(1)).await, Ok(want));
    }

    // req: WIRE-001 (the time for a leader is one for the whole call: what a read
    // waited for one at first, it does not once it has its news)
    #[tokio::test(start_paused = true)]
    async fn a_read_waits_five_seconds_for_leaders_in_all() {
        let (rpc, kept, _) = reading();
        let leader = rpc.api.leader.clone().unwrap();
        leader.with(Leader::revoke);
        let strict = NodeSpecificRequest {
            allow_stale: false,
            ..read(1)
        };
        let mut call = pin!(allocs(&rpc, strict));
        assert_eq!(now(&mut call).await, None);
        tokio::time::sleep(Duration::from_secs(3)).await;
        leader.with(|l| l.establish(&kept.reader().snapshot()));
        let waits = tokio::time::timeout(Duration::from_secs(1), &mut call).await;
        assert!(waits.is_err(), "for news");
        leader.with(Leader::revoke);
        kept.has_alloc("a", 8);
        let from = Instant::now();
        assert_eq!(call.await, Err(ERR_NO_LEADER.to_owned()));
        let took = from.elapsed().as_millis();
        assert!((1900..=2000).contains(&took), "{took} ms");
    }

    // req: WIRE-001 (what is left of the time for a leader to confirm its state: a
    // second at least, all its confirmations together, and nothing after that)
    #[tokio::test(start_paused = true)]
    async fn a_leader_has_time_to_confirm_its_state() {
        let took = async |call: bool, patience: &Patience| {
            let from = Instant::now();
            let never = std::future::pending::<()>();
            let ended = if call {
                patience.for_leader(never).await
            } else {
                patience.confirmed(never).await
            };
            assert_eq!(ended, None);
            from.elapsed().as_millis() / 100
        };
        let patience = reading().0.patience(None);
        assert_eq!(took(true, &patience).await, 50);
        assert_eq!(took(true, &patience).await, 0);
        assert_eq!(took(false, &patience).await, 10);
        assert_eq!(took(false, &patience).await, 0);
        let patience = reading().0.patience(None);
        assert_eq!(took(false, &patience).await, 50);
        assert_eq!(took(false, &patience).await, 10);
        assert_eq!(took(true, &patience).await, 0);
        // What a follower passes on has what that one says.
        for (left, want) in [(0, 0), (700, 7), (60_000, 50)] {
            let left = Duration::from_millis(left);
            let patience = reading().0.patience(Some(left));
            assert_eq!(took(false, &patience).await, want);
        }
    }

    // req: WIRE-001 (a call is tried again until its time is over, the last time after
    // what is left of it, and not if too many calls wait)
    #[tokio::test(start_paused = true)]
    async fn the_last_try_is_at_the_end_of_the_time() {
        let (rpc, _, _) = reading();
        let tries = std::sync::atomic::AtomicUsize::new(0);
        let patience = rpc.patience(None);
        patience.used(Duration::from_millis(4400));
        let from = Instant::now();
        let refused = || {
            tries.fetch_add(1, Ordering::Relaxed);
            ready(Err::<(), ErrorReply>(ERR_NO_LEADER.into()))
        };
        assert!(rpc.led(&patience, refused).await.is_err());
        let took = from.elapsed().as_millis();
        assert!((600..610).contains(&took), "{took} ms");
        assert_eq!(tries.swap(0, Ordering::Relaxed), 4);
        let _all = rpc
            .leaderless
            .try_acquire_many(u32::try_from(LEADERLESS).unwrap());
        assert!(rpc.led(&rpc.patience(None), refused).await.is_err());
        assert_eq!(tries.into_inner(), 1);
    }

    /// Its leader was heard of that long ago, in seconds.
    #[derive(Debug)]
    struct HeardOf(std::sync::atomic::AtomicU64);

    impl ronin_http::ClusterStatus for HeardOf {
        fn leader(&self) -> String {
            LEADER.into()
        }

        fn peers(&self) -> Vec<String> {
            Vec::new()
        }

        fn servers(&self) -> Vec<ronin_http::RaftServer> {
            Vec::new()
        }

        fn last_contact(&self) -> Duration {
            Duration::from_secs(self.0.load(std::sync::atomic::Ordering::Relaxed))
        }
    }

    // req: WIRE-001 (as recorded: `LastContact` is from when the call came, also if
    // it waited)
    #[tokio::test]
    async fn a_read_that_waited_has_the_contact_from_when_it_came() {
        let (mut rpc, kept, _) = reading();
        let heard = Arc::new(HeardOf(3.into()));
        rpc.api.cluster = Arc::clone(&heard) as Arc<dyn ronin_http::ClusterStatus>;
        let mut call = pin!(allocs(&rpc, read(1)));
        assert_eq!(now(&mut call).await, None);
        heard.0.store(7, std::sync::atomic::Ordering::Relaxed);
        kept.has_alloc("a", 8);
        assert_eq!(call.await.unwrap().last_contact, 3_000_000_000);
        let later = allocs(&rpc, read(1)).await.unwrap();
        assert_eq!(later.last_contact, 7_000_000_000);
    }

    // req: WIRE-001 (thousands of clients wait at a time: a read that waits
    // holds nothing of its request, and nothing at all once its caller is gone)
    #[tokio::test]
    async fn a_waiting_read_holds_no_request() {
        let (rpc, _, clock) = reading();
        let room = Arc::new(Semaphore::new(1));
        let mut body = Body::new(encode(&read(1)).unwrap());
        body.hold(Arc::clone(&room).try_acquire_owned().unwrap());
        {
            let mut call = pin!(rpc.asked::<NodeSpecificRequest>(body, None));
            assert!(now(&mut call).await.is_none());
            assert_eq!(room.available_permits(), 1);
            assert_eq!(clock.pending_sleepers(), 1);
        }
        let watches = rpc.api.reader().watch_registrations();
        assert_eq!(watches, 2, "until the next change of their keys");
    }

    /// What a client asks that fetches `ids` and has seen `seen`.
    pub(crate) fn fetch(ids: &[&str], seen: u64) -> AllocsGetRequest {
        AllocsGetRequest {
            region: "global".into(),
            alloc_i_ds: Some(ids.iter().map(|id| (*id).to_owned()).collect()),
            auth_token: SECRET.into(),
            allow_stale: true,
            min_query_index: seen,
            ..AllocsGetRequest::default()
        }
    }

    /// The `Index` and the allocations of the answer to `req`; no list is `None`.
    async fn fetched(rpc: &NodeRpc, req: AllocsGetRequest) -> Fetched {
        let body = Body::new(encode(&req).unwrap());
        // Not for ever, if one waits that should not.
        let answer = tokio::time::timeout(
            Duration::from_secs(10),
            rpc.asked::<AllocsGetRequest>(body, None),
        );
        fetched_of(&answer.await.unwrap().map_err(|e| e.text)?)
    }

    pub(crate) type Fetched = Result<(u64, Option<Vec<String>>), String>;

    pub(crate) fn fetched_of(answer: &[u8]) -> Fetched {
        let answer: AllocsGetResponse = ronin_rpc::decode(answer)?;
        assert!(answer.known_leader);
        assert_eq!(
            answer.signed_identities,
            AllocsGetResponse::default().signed_identities
        );
        let ids = |allocs: Vec<Allocation>| allocs.into_iter().map(|a| a.id).collect();
        Ok((answer.index, answer.allocs.map(ids)))
    }

    /// The answer with these allocations.
    #[allow(clippy::unnecessary_wraps)] // compared with one that may fail
    pub(crate) fn whole(index: u64, ids: &[&str]) -> Fetched {
        Ok((index, Some(ids.iter().map(|id| (*id).to_owned()).collect())))
    }

    /// The answer without a list.
    #[allow(clippy::unnecessary_wraps)] // as above
    pub(crate) fn nil(index: u64) -> Fetched {
        Ok((index, None))
    }

    /// [`reading`], with `a` of the node at 8, `b` at 9 and `x` of another at 10.
    fn fetching() -> (NodeRpc, Arc<Kept>, FakeClock) {
        let (rpc, kept, clock) = reading();
        kept.has_alloc("a", 8);
        kept.has_alloc("b", 9);
        kept.at(10, |txn| txn.upsert_alloc(alloc("x", "other", 10)));
        (rpc, kept, clock)
    }

    // req: WIRE-001 (as recorded: all allocations asked for once one of them is
    // above `MinQueryIndex`, `Index` is the highest of theirs; without one no list
    // and the index of the last write to any allocation. One of another node is as
    // one that does not exist: ronin's own rule)
    #[tokio::test]
    async fn a_fetch_has_the_allocations_asked_for() {
        let (rpc, kept, _) = fetching();
        kept.at(11, |_| {});
        for (ids, seen, want) in [
            (&["a"][..], 0, whole(8, &["a"])),
            (&["a"], 7, whole(8, &["a"])),
            (&["b", "a"], 0, whole(9, &["a", "b"])),
            (&["a", "b"], 8, whole(9, &["a", "b"])),
            (&["a", "a"], 0, whole(8, &["a"])),
            (&["a", "nope"], 7, whole(8, &["a"])),
            (&["x", "a"], 7, whole(8, &["a"])),
            // Not above it, but the last write is.
            (&["a"], 8, nil(10)),
            (&["a", "nope"], 9, nil(10)),
            (&["x"], 0, nil(10)),
            (&["x"], 9, nil(10)),
            (&["nope"], 0, nil(10)),
            (&[], 0, nil(10)),
        ] {
            for allow_stale in [true, false] {
                let req = AllocsGetRequest {
                    allow_stale,
                    ..fetch(ids, seen)
                };
                assert_eq!(fetched(&rpc, req).await, want, "{ids:?} {seen}");
            }
        }
        let none = AllocsGetRequest {
            alloc_i_ds: None,
            ..fetch(&[], 0)
        };
        assert_eq!(fetched(&rpc, none).await, nil(10));
        let (rpc, _, _) = reading();
        assert_eq!(fetched(&rpc, fetch(&["a"], 0)).await, nil(1));
    }

    // req: WIRE-001 (the allocation is whole, with its job)
    #[tokio::test]
    async fn a_fetched_allocation_has_its_job() {
        let (rpc, kept, _) = reading();
        let job = Job {
            id: "j".into(),
            meta: Some(IndexMap::from([("k".to_owned(), "v".to_owned())])),
            ..Job::default()
        };
        let with_job = Allocation {
            job: Some(Arc::new(job)),
            client_status: "pending".into(),
            ..alloc("a", ID, 8)
        };
        kept.at(8, |txn| txn.upsert_alloc(with_job.clone()));
        let body = Body::new(encode(&fetch(&["a"], 7)).unwrap());
        let answer = rpc
            .asked::<AllocsGetRequest>(body, None)
            .await
            .map_err(|e| e.text);
        let answer: AllocsGetResponse = ronin_rpc::decode(&answer.unwrap()).unwrap();
        assert_eq!(answer.allocs, Some(vec![with_job]));
    }

    // req: WIRE-001, SEC-004 (`AuthToken` must be the secret of a node, whatever is
    // asked for; of another node, it gets none of this one's)
    #[tokio::test]
    async fn a_fetch_needs_a_nodes_secret() {
        let (rpc, kept, _) = fetching();
        let refused = || Err(ERR_PERMISSION.to_owned());
        for token in ["", "other", ID] {
            for ids in [&["a"][..], &["x"], &["nope"], &[]] {
                for (allow_stale, seen) in [(true, 0), (false, 0), (true, 10), (false, 10)] {
                    let req = AllocsGetRequest {
                        auth_token: token.into(),
                        allow_stale,
                        ..fetch(ids, seen)
                    };
                    assert_eq!(fetched(&rpc, req).await, refused(), "{token} {ids:?}");
                }
            }
        }
        // A node without a secret, which no client registers.
        kept.at(11, |txn| {
            for (id, secret_id) in [("bare", ""), ("other", "its own")] {
                txn.upsert_node(Node {
                    id: id.into(),
                    secret_id: secret_id.into(),
                    ..Node::default()
                });
            }
        });
        let with = |token: &str| AllocsGetRequest {
            auth_token: token.into(),
            ..fetch(&["a", "x"], 0)
        };
        assert_eq!(fetched(&rpc, with("")).await, refused());
        assert_eq!(fetched(&rpc, with("its own")).await, whole(10, &["x"]));

        let elsewhere = AllocsGetRequest {
            region: "eu".into(),
            ..fetch(&["a"], 0)
        };
        let refused = fetched(&rpc, elsewhere).await;
        assert_eq!(refused, Err(ERR_REGION.into()));
        let odd = encode(&IndexMap::from([("AllocIDs", SECRET)])).unwrap();
        for (body, large) in [
            (vec![0; MAX_BODY + 1], true),
            (vec![0; MAX_BODY], false),
            (odd, false),
        ] {
            let signs = rpc
                .asked::<AllocSignIdentitiesRequest>(Body::new(body.clone()), None)
                .await;
            for refused in [
                rpc.asked::<AllocsGetRequest>(Body::new(body), None).await,
                signs,
            ] {
                let text = refused.unwrap_err().text;
                assert_eq!(text == ERR_BODY, large, "{text}");
                assert!(!text.contains("5ec2e700"), "{text}");
            }
        }
        assert!(!format!("{:?}", fetch(&[], 0)).contains("5ec2e700"));
    }

    // req: WIRE-001 (as recorded: a write to an allocation that is asked for ends
    // the wait, one to another does not, unless one is asked for that does not
    // exist. One of another node is such a one: ronin's own rule)
    #[tokio::test]
    async fn a_fetch_waits_for_what_it_asks_for() {
        /// The IDs, what is written after that, and the answer to it.
        type Case = (&'static [&'static str], &'static str, &'static str, Fetched);
        let cases: [Case; 11] = [
            (&["a"], "a", ID, whole(11, &["a"])),
            (&["a", "b"], "b", ID, whole(11, &["a", "b"])),
            (&["a"], "b", ID, Ok((0, None))),
            (&["a", "b"], "x", "other", Ok((0, None))),
            (&["a"], "new", ID, Ok((0, None))),
            (&["a", "nope"], "a", ID, whole(11, &["a"])),
            (&["a", "nope"], "b", ID, nil(11)),
            (&["nope"], "x", "other", nil(11)),
            (&[], "b", ID, nil(11)),
            (&["x"], "x", "other", nil(11)),
            (&["a", "x"], "x", "other", nil(11)),
        ];
        for (ids, id, node, want) in cases {
            let (rpc, kept, clock) = fetching();
            let mut call = pin!(fetched(&rpc, fetch(ids, 10)));
            assert_eq!(now(&mut call).await, None, "{ids:?}");
            kept.at(11, |txn| txn.upsert_alloc(alloc(id, node, 11)));
            let got = now(&mut call).await;
            if want == Ok((0, None)) {
                assert_eq!(got, None, "{ids:?} {id}");
                kept.has_alloc("a", 12);
                assert_eq!(now(&mut call).await, Some(whole(12, ids)));
            } else {
                assert_eq!(got, Some(want), "{ids:?} {id}");
            }
            drop(clock);
        }
        // One that goes meanwhile does not exist any more.
        let (rpc, kept, _) = fetching();
        let mut call = pin!(fetched(&rpc, fetch(&["a", "b"], 10)));
        assert_eq!(now(&mut call).await, None);
        kept.at(11, |txn| {
            txn.delete_alloc("a").unwrap();
        });
        assert_eq!(now(&mut call).await, Some(nil(11)));
        // Allocations that share a bucket.
        let bucket = WatchKey::Alloc("a".into()).bucket();
        let mut names = (0..).map(|n: u32| n.to_string());
        let near = names.find(|n| WatchKey::Alloc(n.clone()).bucket() == bucket);
        let near = near.unwrap();
        for restored in [false, true] {
            let (rpc, kept, _) = fetching();
            if restored {
                kept.restart(20);
            }
            let mut call = pin!(fetched(&rpc, fetch(&["a"], 20 - 10 * u64::from(!restored))));
            assert_eq!(now(&mut call).await, None);
            kept.has_alloc(&near, 21);
            assert_eq!(now(&mut call).await, None, "not the one asked for");
        }
        // It is woken by the two, not by each write.
        let (rpc, _, _) = fetching();
        let mut call = pin!(fetched(&rpc, fetch(&["a", "b"], 10)));
        assert_eq!(now(&mut call).await, None);
        assert_eq!(rpc.api.reader().watch_registrations(), 3, "and its node");
    }

    // req: WIRE-001 (a fetch waits as long as a read of the node's allocations, and
    // then has no list and the index of the last write to any)
    #[tokio::test]
    async fn a_fetch_ends_after_its_time() {
        for (asked, secs) in [(0, 300), (16_000_000_000, 16), (i64::MAX, 300)] {
            let (rpc, kept, clock) = fetching();
            kept.at(11, |_| {});
            let req = AllocsGetRequest {
                max_query_time: asked,
                ..fetch(&["a"], 10)
            };
            let mut call = pin!(fetched(&rpc, req));
            assert_eq!(now(&mut call).await, None);
            let wait = Duration::from_secs(secs);
            clock.advance(wait.mul_f64(0.999));
            assert_eq!(now(&mut call).await, None, "{asked}");
            clock.advance(wait.mul_f64(0.001 + 1.0 / 16.0));
            assert_eq!(now(&mut call).await, Some(nil(10)), "{asked}");
        }
    }

    // req: WIRE-001 (a server that is behind what the client has seen does not say
    // that an allocation is missing; it answers once it has caught up)
    #[tokio::test(start_paused = true)]
    async fn a_fetch_waits_for_a_server_that_is_behind() {
        let (rpc, kept, clock) = fetching();
        rpc.api.leader.as_ref().unwrap().with(Leader::revoke);
        let mut call = pin!(fetched(&rpc, fetch(&["c"], 20)));
        assert_eq!(now(&mut call).await, None);
        kept.has_alloc("b", 19);
        assert_eq!(now(&mut call).await, None, "still behind");
        kept.has_alloc("c", 21);
        assert_eq!(now(&mut call).await, Some(whole(21, &["c"])));
        // It has all that is asked for, and catches up by a write to another one.
        let mut call = pin!(fetched(&rpc, fetch(&["a"], 25)));
        assert_eq!(now(&mut call).await, None);
        kept.has_alloc("b", 26);
        assert_eq!(now(&mut call).await, Some(nil(26)));
        // It never does.
        let mut call = pin!(fetched(&rpc, fetch(&["c"], 30)));
        assert_eq!(now(&mut call).await, None);
        clock.advance(Duration::from_mins(6));
        assert_eq!(now(&mut call).await, None, "for a leader");
        assert_eq!(call.await, Err(ERR_NO_LEADER.to_owned()));
    }

    // req: WIRE-001, SNAP-001 (a restore may have taken any allocation back)
    #[tokio::test]
    async fn a_restore_ends_a_fetch() {
        let (rpc, kept, _) = fetching();
        let mut call = pin!(fetched(&rpc, fetch(&["a"], 10)));
        assert_eq!(now(&mut call).await, None);
        kept.restart(20);
        assert_eq!(now(&mut call).await, Some(nil(20)));
        let mut call = pin!(fetched(&rpc, fetch(&["a"], 20)));
        assert_eq!(now(&mut call).await, None);
    }

    // req: WIRE-001, SEC-004 (a node that is purged while its fetch waits gets
    // nothing any more)
    #[tokio::test]
    async fn a_purged_node_fetches_nothing() {
        let refused = Err(ERR_PERMISSION.to_owned());
        let (rpc, kept, _) = fetching();
        let mut call = pin!(fetched(&rpc, fetch(&["a"], 10)));
        assert_eq!(now(&mut call).await, None);
        kept.purge(11);
        kept.has_alloc("a", 12);
        assert_eq!(now(&mut call).await, Some(refused.clone()));

        // The purge alone ends it, whatever is asked for.
        for (ids, index, seen) in [
            (&["a"][..], 13, 13),
            (&["nope"], 15, 15),
            (&[], 17, 17),
            // Also where the state is behind.
            (&["a"], 19, 100),
        ] {
            kept.register(index);
            let mut call = pin!(fetched(&rpc, fetch(ids, seen)));
            assert_eq!(now(&mut call).await, None);
            kept.purge(index + 1);
            assert_eq!(now(&mut call).await, Some(refused.clone()), "{ids:?}");
        }
    }

    // req: WIRE-001 (an answer without room is refused before it is made, and one
    // that is made gives its room back)
    #[tokio::test]
    async fn a_fetch_without_room_is_refused() {
        let (mut rpc, _, _) = fetching();
        let body = Body::new(encode(&fetch(&["a"], 0)).unwrap());
        let len = rpc
            .asked::<AllocsGetRequest>(body, None)
            .await
            .unwrap()
            .len();
        rpc.replies = Arc::new(Semaphore::new(len));
        let refused = fetched(&rpc, fetch(&["a", "b"], 0)).await;
        assert_eq!(refused, Err(crate::rpc::ERR_NO_ROOM.to_owned()));
        assert_eq!(fetched(&rpc, fetch(&["a"], 0)).await, whole(8, &["a"]));
        assert_eq!(rpc.replies.available_permits(), len);
        // It is known what they take before the answer is made.
        let state = rpc.api.reader().snapshot();
        let both = ["a", "b"].map(|id| state.alloc(id).unwrap());
        let size = both.map(|a| encode(a.as_ref()).unwrap().len()).iter().sum();
        rpc.replies = Arc::new(Semaphore::new(size));
        assert_eq!(rpc.size(&both), Ok(size));
        rpc.replies = Arc::new(Semaphore::new(size - 1));
        assert_eq!(rpc.size(&both), Err(crate::rpc::ERR_NO_ROOM.to_owned()));
        // Room for the allocation, but not for what is around it.
        rpc.replies = Arc::new(Semaphore::new(len - 1));
        let refused = fetched(&rpc, fetch(&["a"], 0)).await;
        assert_eq!(refused, Err(crate::rpc::ERR_NO_ROOM.to_owned()));
    }

    // req: WIRE-001 (a fetch that waits holds nothing of its request but the IDs,
    // whose room it gives back however it ends; one that does not wait needs none)
    #[tokio::test]
    async fn what_waiting_fetches_keep_is_bounded() {
        let (rpc, kept, _) = fetching();
        let free = || rpc.waits.available_permits();
        let refused = || Err(ERR_WAITS.to_owned());
        let ids: Vec<_> = (0..=MAX_WAITS).map(|n| n.to_string()).collect();
        let ids: Vec<_> = ids.iter().map(String::as_str).collect();
        let most = &ids[1..];

        let room = Arc::new(Semaphore::new(1));
        let mut body = Body::new(encode(&fetch(most, 10)).unwrap());
        body.hold(Arc::clone(&room).try_acquire_owned().unwrap());
        {
            let mut call = pin!(rpc.asked::<AllocsGetRequest>(body, None));
            assert!(now(&mut call).await.is_none());
            assert_eq!(room.available_permits(), 1);
            assert_eq!(free(), WAITS - MAX_WAITS);
            // One of ordinary size waits beside it.
            let mut call = pin!(fetched(&rpc, fetch(&["a"], 10)));
            assert_eq!(now(&mut call).await, None);
            assert_eq!(free(), WAITS - MAX_WAITS - 1);
        }
        assert_eq!(free(), WAITS, "their callers are gone");
        assert_eq!(fetched(&rpc, fetch(&ids, 10)).await, refused(), "too many");
        assert_eq!(fetched(&rpc, fetch(&ids, 9)).await, nil(10), "no wait");

        // By their bytes, but at least one for each and for the call. What is woken
        // for nothing takes no more.
        let long = "x".repeat(2 * ID_LEN + 1);
        let bucket = WatchKey::Alloc("a".into()).bucket();
        let mut names = (0..).map(|n: u32| n.to_string());
        let near = names.find(|n| WatchKey::Alloc(n.clone()).bucket() == bucket);
        let near = near.unwrap();
        for (n, (ids, units)) in (0..).zip([
            (&["a"][..], 1),
            (&["a", "b"], 2),
            (&[], 1),
            (&["", "b"], 2),
            (&[&long[..2 * ID_LEN]], 2),
            (&[&long], 3),
        ]) {
            let index = 10 + 2 * n;
            let mut call = pin!(fetched(&rpc, fetch(ids, index)));
            assert_eq!(now(&mut call).await, None);
            assert_eq!(free(), WAITS - units, "{ids:?}");
            kept.has_alloc(&near, index + 1);
            if ids == ["a"] {
                assert_eq!(now(&mut call).await, None);
                assert_eq!(free(), WAITS - units);
            }
            kept.has_alloc("a", index + 2);
            let _ = now(&mut call).await;
        }
        assert_eq!(free(), WAITS, "each was answered or dropped");

        // Without room, and back after an error.
        let all = rpc.waits.acquire_many(u32::try_from(WAITS).unwrap()).await;
        let all = all.unwrap();
        assert_eq!(fetched(&rpc, fetch(&["a"], 30)).await, refused());
        assert_eq!(fetched(&rpc, fetch(&["a"], 0)).await, whole(22, &["a"]));
        let mut list = pin!(allocs(&rpc, read(30)));
        assert_eq!(now(&mut list).await, None, "it keeps no IDs");
        drop(all);
        let mut call = pin!(fetched(&rpc, fetch(&["a"], 30)));
        assert_eq!(now(&mut call).await, None);
        assert_eq!(free(), WAITS - 1);
        kept.purge(31);
        assert_eq!(now(&mut call).await, Some(Err(ERR_PERMISSION.to_owned())));
        assert_eq!(free(), WAITS);

        // The leader is not asked with all of them whether it knows the node.
        let question = Question {
            what: What::These(Arc::new(["a".to_owned()].into())),
            token: SECRET.into(),
            at: 0,
            contact: Duration::ZERO,
            holder: None,
            link: None,
            seen: 10,
        };
        let asked = AllocsGetRequest {
            region: String::new(),
            allow_stale: false,
            max_query_time: 7,
            ..fetch(&[], 10)
        };
        let asked = (METHOD_GET_ALLOCS, encode(&asked).unwrap());
        assert_eq!(
            question.about_client().request(Duration::from_nanos(7)),
            Ok(asked)
        );
    }

    // req: WIRE-001 (thousands of reads wait at a time: none keeps the state that
    // it has looked at)
    #[tokio::test]
    async fn a_waiting_read_holds_no_state() {
        let (rpc, kept, _) = fetching();
        let old = Arc::downgrade(kept.reader().snapshot().alloc("x").unwrap());
        let mut fetch = pin!(fetched(&rpc, fetch(&["a"], 10)));
        let mut list = pin!(allocs(&rpc, read(10)));
        assert_eq!(now(&mut fetch).await, None);
        assert_eq!(now(&mut list).await, None);
        kept.at(11, |txn| txn.upsert_alloc(alloc("x", "other", 11)));
        assert!(old.upgrade().is_none());
    }

    /// `name` as an ID of the right length, which [`one_of`] and [`peer_of`] shorten
    /// again.
    pub(crate) fn long(name: &str) -> String {
        format!("{name:-<ID_LEN$}")
    }

    fn short(id: &str) -> String {
        id.trim_end_matches('-').to_owned()
    }

    /// What a client asks for the allocation `id` that has seen `seen`.
    pub(crate) fn one(id: &str, seen: u64) -> AllocGetRequest {
        AllocGetRequest {
            region: "global".into(),
            alloc_id: long(id),
            auth_token: SECRET.into(),
            allow_stale: true,
            min_query_index: seen,
            ..AllocGetRequest::default()
        }
    }

    /// What a client asks for the node `id` that has seen `seen`.
    pub(crate) fn peer(id: &str, seen: u64) -> NodeSpecificRequest {
        NodeSpecificRequest {
            node_id: long(id),
            secret_id: Secret::default(),
            allow_stale: true,
            ..read(seen)
        }
    }

    /// The `Index` and the ID in an answer; nil is `None`.
    pub(crate) type Single = Result<(u64, Option<String>), String>;

    /// The answer with this one.
    #[allow(clippy::unnecessary_wraps)] // as `whole`
    pub(crate) fn has(index: u64, id: &str) -> Single {
        Ok((index, Some(id.to_owned())))
    }

    /// The answer nil.
    #[allow(clippy::unnecessary_wraps)] // as `whole`
    pub(crate) fn no(index: u64) -> Single {
        Ok((index, None))
    }

    pub(crate) fn one_of(answer: &[u8]) -> Single {
        let answer: AllocGetResponse = ronin_rpc::decode(answer)?;
        let alloc = answer.alloc;
        assert!(alloc.iter().all(|a| a.signed_identities.is_none()));
        Ok((answer.index, alloc.map(|a| short(&a.id))))
    }

    pub(crate) fn peer_of(answer: &[u8]) -> Single {
        let answer: NodeGetResponse = ronin_rpc::decode(answer)?;
        let node = answer.node;
        assert!(node.iter().all(|n| n.secret_id == Secret::default()));
        Ok((answer.index, node.map(|n| short(&n.id))))
    }

    async fn asked_one(rpc: &NodeRpc, req: AllocGetRequest) -> Single {
        let body = Body::new(encode(&req).unwrap());
        // Not for ever, if one waits that should not.
        let answer = rpc.asked::<AllocGetRequest>(body, None);
        let answer = tokio::time::timeout(Duration::from_secs(10), answer).await;
        one_of(&answer.unwrap().map_err(|e| e.text)?)
    }

    async fn asked_peer(rpc: &NodeRpc, req: NodeSpecificRequest) -> Single {
        let body = Body::new(encode(&req).unwrap());
        let answer = rpc.asked::<NodeGetRequest>(body, None);
        let answer = tokio::time::timeout(Duration::from_secs(10), answer).await;
        peer_of(&answer.unwrap().map_err(|e| e.text)?)
    }

    /// `id` on `node`, written at `index`.
    pub(crate) fn on(id: &str, node: &str, index: u64) -> Allocation {
        alloc(&long(id), &long(node), index)
    }

    /// The same, which replaces `before`.
    pub(crate) fn replaces(before: &str, id: &str, node: &str, index: u64) -> Allocation {
        Allocation {
            previous_allocation: long(before),
            ..on(id, node, index)
        }
    }

    pub(crate) fn named(id: &str, index: u64) -> Node {
        Node {
            id: long(id),
            secret_id: format!("the secret of {id}").into(),
            modify_index: index,
            ..Node::default()
        }
    }

    /// [`reading`], where the node has `own` since 10. That one replaces `before` of
    /// the node `near`, from 9, and that one `first` of the node `far`, from 8, which
    /// has `x` since 11 too. The nodes are from 6 and 7.
    pub(crate) fn replacing() -> (NodeRpc, Arc<Kept>, FakeClock) {
        let (rpc, kept, clock) = reading();
        kept.at(6, |txn| txn.upsert_node(named("near", 6)));
        kept.at(7, |txn| txn.upsert_node(named("far", 7)));
        kept.at(8, |txn| txn.upsert_alloc(on("first", "far", 8)));
        kept.at(9, |txn| {
            txn.upsert_alloc(Allocation {
                signed_identities: Some([("t".to_owned(), SECRET.into())].into()),
                ..replaces("first", "before", "near", 9)
            });
        });
        kept.at(10, |txn| {
            txn.upsert_alloc(replaces("before", "own", ID, 10));
        });
        kept.at(11, |txn| txn.upsert_alloc(on("x", "far", 11)));
        (rpc, kept, clock)
    }

    fn not_own() -> Single {
        Err(ERR_NOT_OWN.to_owned())
    }

    /// [`replacing`], with the key for identities since 12, and the node's identity.
    fn replacing_with_key() -> (NodeRpc, Arc<Kept>, Secret) {
        let (rpc, kept, _) = replacing();
        kept.at(12, |txn| {
            let key = crate::identities::tests::KEY.pkcs8().unwrap();
            txn.set_missing_signing_key(key.into());
        });
        let identity = crate::identities::tests::signed_by_key(&rpc);
        (rpc, kept, identity)
    }

    // req: WIRE-001, SEC-004 (one allocation: its own or the one that one of its own
    // replaces, never with identities, and nil if that one is gone. Any other, also
    // the one before that, gets one error, whether it exists or not: ronin's own rule)
    #[tokio::test]
    async fn a_client_gets_its_own_allocation_and_the_one_before() {
        let (rpc, kept, identity) = replacing_with_key();
        kept.at(13, |txn| {
            txn.upsert_alloc(replaces("collected", "later", ID, 13));
        });
        for allow_stale in [true, false] {
            for (id, seen, want) in [
                ("own", 0, has(10, "own")),
                ("own", 9, has(10, "own")),
                ("before", 0, has(9, "before")),
                ("before", 8, has(9, "before")),
                ("collected", 0, no(13)),
                ("collected", 12, no(13)),
                ("first", 0, not_own()),
                ("x", 0, not_own()),
                ("nope", 0, not_own()),
                // They do not wait either.
                ("x", 13, not_own()),
                ("nope", 13, not_own()),
            ] {
                for token in [&SECRET.into(), &identity] {
                    let req = AllocGetRequest {
                        auth_token: token.clone(),
                        allow_stale,
                        ..one(id, seen)
                    };
                    assert_eq!(asked_one(&rpc, req).await, want, "{id} {seen}");
                }
            }
        }
    }

    // req: ACL-004, SEC-004, WIRE-001 (both go by the node that the token is of: not
    // by another secret, nor by the identity of one of its tasks)
    #[tokio::test]
    async fn one_allocation_or_node_needs_the_nodes_token() {
        let (rpc, _, _) = replacing_with_key();
        let (now, jti) = (rpc.now() * 1_000_000_000, "jti".to_owned());
        let claims = ronin_server::identities::TaskClaims::new(
            "global",
            &on("own", ID, 10),
            "t",
            None,
            now,
            jti,
        );
        let of_task = crate::identities::tests::KEY.sign(&claims).unwrap();
        for token in ["", "other", ID, &of_task] {
            for allow_stale in [true, false] {
                for (id, seen) in [("own", 0), ("nope", 0), ("own", 12), ("nope", 12)] {
                    let req = AllocGetRequest {
                        auth_token: token.into(),
                        allow_stale,
                        ..one(id, seen)
                    };
                    let refused = Err(ERR_PERMISSION.to_owned());
                    assert_eq!(asked_one(&rpc, req).await, refused, "{token} {id}");
                    let req = NodeSpecificRequest {
                        auth_token: token.into(),
                        allow_stale,
                        ..peer(ID, seen)
                    };
                    assert_eq!(asked_peer(&rpc, req).await, refused, "{token}");
                }
            }
        }
    }

    // req: WIRE-001 (as recorded: an ID that is no UUID is an error)
    #[tokio::test]
    async fn an_id_that_is_none_is_refused() {
        let (rpc, _, _) = replacing();
        for (id, node_text) in [("", ERR_NO_NODE_ID), ("nope", ERR_NODE_ID_LEN)] {
            for (seen, allow_stale) in [(0, true), (0, false), (11, true)] {
                let req = AllocGetRequest {
                    alloc_id: id.into(),
                    allow_stale,
                    ..one("", seen)
                };
                let refused = asked_one(&rpc, req).await;
                assert_eq!(refused, Err(ERR_ALLOC_ID.to_owned()));
                let req = NodeSpecificRequest {
                    node_id: id.into(),
                    allow_stale,
                    ..peer("", seen)
                };
                let refused = asked_peer(&rpc, req).await;
                assert_eq!(refused, Err(node_text.to_owned()));
            }
        }
    }

    // req: WIRE-001 (as recorded: a wait ends with a write to that allocation, not to
    // another, and when it is collected)
    #[tokio::test]
    async fn a_wait_for_one_allocation_ends_with_its_change() {
        for (id, written, want) in [
            (
                "before",
                replaces("first", "before", "near", 12),
                Some(has(12, "before")),
            ),
            ("own", on("own", ID, 12), Some(has(12, "own"))),
            ("before", on("x", "far", 12), None),
            ("before", on("new", ID, 12), None),
            ("before", replaces("before", "own", ID, 12), None),
        ] {
            let (rpc, kept, clock) = replacing();
            let mut call = pin!(asked_one(&rpc, one(id, 11)));
            assert_eq!(now(&mut call).await, None, "{id}");
            let what = format!("{id} {}", written.id);
            kept.at(12, |txn| txn.upsert_alloc(written));
            assert_eq!(now(&mut call).await, want, "{what}");
            if want.is_none() {
                // At its end it has the allocation all the same.
                clock.advance(Duration::from_mins(6));
                assert_eq!(now(&mut call).await, Some(has(9, "before")), "{what}");
            }
        }
        let (rpc, kept, _) = replacing();
        let mut call = pin!(asked_one(&rpc, one("before", 11)));
        assert_eq!(now(&mut call).await, None);
        kept.at(12, |txn| {
            txn.delete_alloc(&long("before")).unwrap();
        });
        assert_eq!(now(&mut call).await, Some(no(12)), "collected");
        // It is gone, and the next write to any is the news.
        let mut call = pin!(asked_one(&rpc, one("before", 12)));
        assert_eq!(now(&mut call).await, None);
        kept.at(13, |txn| txn.upsert_alloc(on("x", "far", 13)));
        assert_eq!(now(&mut call).await, Some(no(13)));
    }

    // req: WIRE-001, SNAP-001 (once no allocation of the node names the one before
    // any more, as after a restore, that one may still run: an error, and not nil,
    // which would start a second task)
    #[tokio::test]
    async fn without_its_own_allocation_a_client_gets_no_nil() {
        let (rpc, kept, _) = replacing();
        let mut old = Vec::new();
        {
            let (_, early, _) = reading();
            early.at(9, |txn| txn.upsert_alloc(on("before", "near", 9)));
            let state = early.reader().snapshot();
            ronin_state::StateExt::write_snapshot(&*state, &mut old).unwrap();
        }
        let mut call = pin!(asked_one(&rpc, one("before", 11)));
        assert_eq!(now(&mut call).await, None);
        kept.0.lock().unwrap().restore(20, &old).unwrap();
        assert!(kept.reader().snapshot().alloc(&long("before")).is_some());
        assert_eq!(now(&mut call).await, Some(not_own()));
        for seen in [0, 20] {
            assert_eq!(asked_one(&rpc, one("before", seen)).await, not_own());
        }

        let (rpc, kept, clock) = replacing();
        let mut call = pin!(asked_one(&rpc, one("before", 11)));
        assert_eq!(now(&mut call).await, None);
        kept.at(12, |txn| {
            txn.delete_alloc(&long("own")).unwrap();
        });
        clock.advance(Duration::from_mins(6));
        assert_eq!(now(&mut call).await, Some(not_own()));
        assert_eq!(asked_one(&rpc, one("before", 0)).await, not_own());
        assert_eq!(asked_one(&rpc, one("own", 0)).await, not_own());

        // A restore that has both answers once, and makes no loop.
        let (rpc, kept, _) = replacing();
        let mut call = pin!(asked_one(&rpc, one("before", 9)));
        assert_eq!(now(&mut call).await, None);
        kept.restart(20);
        assert_eq!(now(&mut call).await, Some(has(9, "before")));
        let mut call = pin!(asked_one(&rpc, one("before", 9)));
        assert_eq!(now(&mut call).await, None);
        kept.purge(21);
        let refused = Some(Err(ERR_PERMISSION.to_owned()));
        assert_eq!(now(&mut call).await, refused);
    }

    // req: WIRE-001 (`MaxQueryTime` as in the other reads)
    #[tokio::test]
    async fn a_wait_for_one_allocation_ends_after_its_time() {
        for (asked, secs) in [(0, 300), (16_000_000_000, 16), (i64::MAX, 300)] {
            let (rpc, _, clock) = replacing();
            let req = AllocGetRequest {
                max_query_time: asked,
                ..one("before", 11)
            };
            let mut call = pin!(asked_one(&rpc, req));
            assert_eq!(now(&mut call).await, None);
            let wait = Duration::from_secs(secs);
            clock.advance(wait.mul_f64(0.999));
            assert_eq!(now(&mut call).await, None, "{asked}");
            clock.advance(wait.mul_f64(0.001 + 1.0 / 16.0));
            assert_eq!(now(&mut call).await, Some(has(9, "before")), "{asked}");
        }
    }

    // req: WIRE-001, WIRE-004 (nil starts a replacement at once: no server says it
    // without a leader, also where a stale answer will do, nor that the client may
    // not ask. What is there it says)
    #[tokio::test(start_paused = true)]
    async fn without_a_leader_nothing_is_said_to_be_missing() {
        let (rpc, kept, _) = replacing();
        rpc.api.leader.as_ref().unwrap().with(Leader::revoke);
        let refused = || Err(ERR_NO_LEADER.to_owned());
        assert_eq!(asked_one(&rpc, one("own", 0)).await, has(10, "own"));
        assert_eq!(asked_one(&rpc, one("before", 0)).await, has(9, "before"));
        assert_eq!(asked_peer(&rpc, peer("near", 0)).await, has(6, "near"));
        for seen in [0, 11] {
            assert_eq!(asked_one(&rpc, one("x", seen)).await, refused());
        }
        assert_eq!(asked_peer(&rpc, peer("far", 0)).await, refused());
        // Collected here, which the leader has to confirm.
        let mut call = pin!(asked_one(&rpc, one("before", 11)));
        assert_eq!(now(&mut call).await, None);
        kept.at(12, |txn| {
            txn.delete_alloc(&long("before")).unwrap();
        });
        assert_eq!(call.await, refused());
    }

    // req: WIRE-001, SEC-004 (a node: itself or that of the allocation before one of
    // its own, never with its secret; any other is nil like one that does not exist,
    // with the index of the last write to any node. A wait ends as recorded)
    #[tokio::test]
    async fn a_client_gets_its_own_node_and_the_one_before() {
        let (rpc, kept, identity) = replacing_with_key();
        kept.at(13, |txn| {
            let node = Node::clone(request().node.as_ref().unwrap());
            txn.upsert_node(Node {
                modify_index: 13,
                ..node
            });
        });
        for (id, want) in [
            (ID, has(13, ID)),
            ("near", has(6, "near")),
            ("far", no(13)),
            ("nope", no(13)),
        ] {
            for allow_stale in [true, false] {
                for token in [&SECRET.into(), &identity] {
                    let req = NodeSpecificRequest {
                        auth_token: token.clone(),
                        allow_stale,
                        ..peer(id, 0)
                    };
                    assert_eq!(asked_peer(&rpc, req).await, want, "{id}");
                }
            }
        }
        // A server that is behind catches up by a write to a node.
        let mut call = pin!(asked_peer(&rpc, peer("near", 14)));
        assert_eq!(now(&mut call).await, None);
        kept.at(15, |txn| txn.upsert_node(named("near", 15)));
        assert_eq!(now(&mut call).await, Some(has(15, "near")));
        for (id, written, want) in [
            ("near", "near", Some(has(13, "near"))),
            ("near", "far", None),
            ("far", "far", Some(no(13))),
            ("nope", "far", Some(no(13))),
        ] {
            let (rpc, kept, _) = replacing();
            let mut call = pin!(asked_peer(&rpc, peer(id, 11)));
            assert_eq!(now(&mut call).await, None);
            kept.at(12, |txn| txn.upsert_alloc(on("new", ID, 12)));
            assert_eq!(now(&mut call).await, None, "an allocation");
            kept.at(13, |txn| txn.upsert_node(named(written, 13)));
            assert_eq!(now(&mut call).await, want, "{id} {written}");
        }
        // It is that of the one before only now.
        let (rpc, kept, _) = replacing();
        let mut call = pin!(asked_peer(&rpc, peer("far", 11)));
        assert_eq!(now(&mut call).await, None);
        kept.at(12, |txn| txn.upsert_alloc(replaces("x", "new", ID, 12)));
        assert_eq!(now(&mut call).await, Some(has(7, "far")));
    }

    // req: WIRE-001, SEC-004 (a secret that two nodes have stands for both, an
    // identity for its node alone; also among many allocations)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_shared_secret_stands_for_both_nodes() {
        let (rpc, kept, identity) = replacing_with_key();
        kept.at(13, |txn| {
            txn.upsert_node(Node {
                secret_id: SECRET.into(),
                ..named("twin", 13)
            });
            for n in 0..=LONG {
                txn.upsert_alloc(on(&format!("a{n}"), "twin", 13));
            }
            txn.upsert_alloc(replaces("x", "z", "twin", 13));
        });
        for (token, alloc, node) in [
            (&SECRET.into(), has(11, "x"), has(7, "far")),
            (&identity, not_own(), no(13)),
        ] {
            let req = AllocGetRequest {
                auth_token: token.clone(),
                ..one("x", 0)
            };
            assert_eq!(asked_one(&rpc, req).await, alloc);
            let req = NodeSpecificRequest {
                auth_token: token.clone(),
                ..peer("far", 0)
            };
            assert_eq!(asked_peer(&rpc, req).await, node);
        }
        // Once the one that it came from is purged, its allocations do not count.
        let mut call = pin!(asked_one(&rpc, one("x", 13)));
        assert_eq!(now(&mut call).await, None);
        kept.at(14, |txn| {
            txn.delete_node(&long("twin")).unwrap();
        });
        kept.at(15, |txn| txn.upsert_alloc(on("x", "far", 15)));
        assert_eq!(now(&mut call).await, Some(not_own()));
    }

    // req: WIRE-001 (one allocation counts to the budgets as a fetch of several)
    #[tokio::test]
    async fn one_allocation_has_its_room() {
        let (mut rpc, _, _) = replacing();
        {
            let mut call = pin!(asked_one(&rpc, one("before", 11)));
            assert_eq!(now(&mut call).await, None);
            assert_eq!(rpc.waits.available_permits(), WAITS - 1);
        }
        assert_eq!(rpc.waits.available_permits(), WAITS);
        rpc.replies = Arc::new(Semaphore::new(100));
        let refused = asked_one(&rpc, one("before", 0)).await;
        assert_eq!(refused, Err(crate::rpc::ERR_NO_ROOM.to_owned()));
        assert_eq!(rpc.replies.available_permits(), 100);
    }

    /// Another node, with a secret of its own.
    pub(crate) const OTHER: &str = "00000000-0000-4000-8000-000000000002";

    /// The leader of the node of [`request`], which has `status` and the
    /// allocations `a` and `b`, and of [`OTHER`], which has `c`; all are pending.
    pub(crate) fn placed(status: &str) -> NodeRpc {
        let mut store = StateStore::new();
        let mut txn = store.next_txn();
        for (id, secret, status) in [(ID, SECRET, status), (OTHER, "other", "ready")] {
            txn.upsert_node(Node {
                id: id.into(),
                secret_id: secret.into(),
                status: status.into(),
                ..Node::clone(request().node.as_ref().unwrap())
            });
        }
        for (id, node) in [("a", ID), ("b", ID), ("c", OTHER)] {
            txn.upsert_alloc(Allocation {
                client_status: "pending".into(),
                desired_status: "run".into(),
                ..alloc(id, node, 1)
            });
        }
        txn.commit();
        leading_over(store)
    }

    /// What a client sends of the allocation `id`.
    pub(crate) fn says(id: &str, status: &str) -> Allocation {
        Allocation {
            id: id.into(),
            node_id: ID.into(),
            client_status: status.into(),
            ..Allocation::default()
        }
    }

    pub(crate) fn update(alloc: Vec<Allocation>) -> AllocUpdateRequest {
        AllocUpdateRequest {
            region: "global".into(),
            auth_token: SECRET.into(),
            alloc: Some(alloc),
            ..AllocUpdateRequest::default()
        }
    }

    /// The index that the client is told, or why it is refused.
    pub(crate) async fn report(rpc: &NodeRpc, req: &impl serde::Serialize) -> Result<u64, String> {
        report_body(rpc, &encode(req).unwrap()).await
    }

    async fn report_body(rpc: &NodeRpc, body: &[u8]) -> Result<u64, String> {
        let answer = rpc
            .call(
                METHOD_UPDATE_ALLOC,
                body,
                false,
                &rpc.patience(None),
                &CancellationToken::new(),
            )
            .await;
        let answer = answer.map_err(|e| e.text)?;
        let told: GenericResponse = ronin_rpc::decode(&answer).unwrap();
        assert_eq!(answer, encode(&told).unwrap(), "the index alone");
        Ok(told.index)
    }

    /// The client status of `a`, `b` and `c`.
    fn statuses(rpc: &NodeRpc) -> [String; 3] {
        let state = rpc.api.log.reader().snapshot();
        ["a", "b", "c"].map(|id| state.alloc(id).unwrap().client_status.clone())
    }

    // req: WIRE-001 (as recorded: what a client reports is written, and the answer
    // has the index alone; also if no allocation is known. Ronin's own rules: what
    // is not the node's own, or has a status that no client sets, is left out, and
    // the others are written)
    #[tokio::test]
    async fn a_report_is_written() {
        let rpc = placed("ready");
        let healthy = |healthy| {
            Some(Box::new(ronin_structs::AllocDeploymentStatus {
                healthy,
                ..ronin_structs::AllocDeploymentStatus::default()
            }))
        };
        let state = ronin_structs::TaskState {
            state: "running".into(),
            ..ronin_structs::TaskState::default()
        };
        let network = ronin_structs::AllocNetworkStatus {
            address: "127.0.0.3".into(),
            ..ronin_structs::AllocNetworkStatus::default()
        };
        let whole = Allocation {
            client_description: "Tasks are running".into(),
            task_states: Some(IndexMap::from([("t".to_owned(), Some(state))])),
            network_status: Some(Box::new(network)),
            deployment_status: healthy(Some(true)),
            // Not the client's to say.
            desired_status: "stop".into(),
            job_id: "x".into(),
            ..says("a", "running")
        };
        let unjudged = Allocation {
            deployment_status: healthy(None),
            ..says("b", "running")
        };
        let entries = vec![says("nope", "running"), whole.clone(), unjudged];
        assert_eq!(report(&rpc, &update(entries)).await, Ok(2));
        let state = rpc.api.log.reader().snapshot();
        let a = state.alloc("a").unwrap();
        assert_eq!(
            (&a.client_status, &a.client_description),
            (&whole.client_status, &whole.client_description)
        );
        assert_eq!(a.task_states, whole.task_states);
        assert_eq!(a.network_status, whole.network_status);
        assert_eq!((&*a.desired_status, &*a.job_id), ("run", ""));
        let health = a.deployment_status.as_ref().unwrap();
        assert_eq!((health.healthy, health.modify_index), (Some(true), 2));
        assert_eq!(state.alloc("b").unwrap().deployment_status, None);

        assert_eq!(
            report(&rpc, &update(vec![says("nope", "running")])).await,
            Ok(3)
        );
        let state = rpc.api.log.reader().snapshot();
        assert_eq!(state.table_index(Table::Allocs), 3);
        assert!(state.alloc("nope").is_none());
        // An entry's own node decides nothing.
        let foreign = Allocation {
            node_id: OTHER.into(),
            ..says("c", "failed")
        };
        for odd in [
            foreign,
            says("a", "odd"),
            says("a", ""),
            says("a", "lost"),
            says("a", "unknown"),
        ] {
            let entries = update(vec![odd, says("b", "pending")]);
            report(&rpc, &entries).await.unwrap();
            assert_eq!(statuses(&rpc), ["running", "pending", "pending"]);
            report(&rpc, &update(vec![says("b", "running")]))
                .await
                .unwrap();
        }
        for status in ["complete", "failed"] {
            let entries = update(vec![says("a", status)]);
            report(&rpc, &entries).await.unwrap();
            assert_eq!(statuses(&rpc)[0], "complete", "its end stays");
        }
    }

    // req: WIRE-001 (a time that JSON cannot write would fail each read of the
    // allocation)
    #[tokio::test]
    async fn a_report_without_a_json_form_is_left_out() {
        let rpc = placed("ready");
        let state = ronin_structs::TaskState {
            // After the year 9999.
            started_at: ronin_structs::go::GoTime {
                sec: 400_000_000_000,
                ..ronin_structs::go::GoTime::default()
            },
            ..ronin_structs::TaskState::default()
        };
        let odd = Allocation {
            task_states: Some(IndexMap::from([("t".to_owned(), Some(state))])),
            ..says("a", "running")
        };
        let entries = update(vec![odd, says("b", "running")]);
        assert_eq!(report(&rpc, &entries).await, Ok(2));
        assert_eq!(statuses(&rpc), ["pending", "running", "pending"]);
    }

    // req: WIRE-001, SEC-004 (as recorded: a wrong token, an empty one, an empty
    // list and a node that does not exist; the limits are ronin's. What is refused
    // writes nothing, and no text has the secret)
    #[tokio::test]
    async fn a_refused_report_writes_nothing() {
        let rpc = placed("ready");
        let with = |change: fn(&mut AllocUpdateRequest)| {
            let mut req = update(vec![says("a", "running")]);
            change(&mut req);
            encode(&req).unwrap()
        };
        let none = "must update at least one allocation";
        for (body, want) in [
            (with(|r| r.auth_token = "nobody's".into()), ERR_PERMISSION),
            (with(|r| r.auth_token = "".into()), ERR_PERMISSION),
            (
                with(|r| (r.auth_token, r.alloc) = ("".into(), None)),
                ERR_PERMISSION,
            ),
            (with(|r| r.alloc = None), none),
            (with(|r| r.alloc = Some(vec![])), none),
            (
                with(|r| r.alloc.as_mut().unwrap()[0].node_id = "0-99".into()),
                "node 0-99 not found",
            ),
            (
                with(|r| {
                    r.alloc.as_mut().unwrap().push(Allocation {
                        node_id: "x".repeat(9999),
                        ..Allocation::default()
                    });
                }),
                &format!("node {} not found", "x".repeat(64)),
            ),
            (with(|r| r.region = "eu".into()), ERR_REGION),
            (
                with(|r| r.alloc = Some(vec![Allocation::default(); MAX_UPDATES + 1])),
                ERR_UPDATES,
            ),
            (vec![0; MAX_UPDATES_BODY + 1], ERR_UPDATES_BODY),
        ] {
            assert_eq!(report_body(&rpc, &body).await, Err(want.to_owned()));
        }
        let odd = IndexMap::from([("Alloc", SECRET)]);
        for body in [encode(&odd).unwrap(), vec![0xc1], vec![0; MAX_UPDATES_BODY]] {
            let text = report_body(&rpc, &body).await.unwrap_err();
            assert!(!text.contains("5ec2e700"), "{text}");
            assert_ne!(text, ERR_UPDATES_BODY, "it was decoded");
        }
        let req = format!("{:?}", update(vec![]));
        assert!(!req.contains("5ec2e700"), "{req}");
        assert_eq!(index(&rpc), 1);
        // As many as one call may have, and more bytes than a node may.
        let body = as_sent(MAX_UPDATES, &Value::Null);
        assert!((MAX_BODY + 1..=MAX_UPDATES_BODY).contains(&body.len()));
        assert_eq!(report_body(&rpc, &body).await, Ok(2));
    }

    // req: WIRE-001 (as recorded: a node that is away may not report, and may after
    // its next heartbeat)
    #[tokio::test]
    async fn a_node_reports_again_after_its_heartbeat() {
        for status in ["down", "disconnected"] {
            let rpc = placed(status);
            let req = update(vec![says("a", "running")]);
            let text =
                format!("node {ID} is not allowed to update allocs while in status {status}");
            assert_eq!(report(&rpc, &req).await, Err(text));
            assert_eq!(index(&rpc), 1);
            beat(&rpc, &heartbeat("ready")).await.unwrap();
            assert_eq!(report(&rpc, &req).await, Ok(3));
            assert_eq!(statuses(&rpc)[0], "running");
        }
    }

    // req: WIRE-001 (as recorded, `rpc.md` §4, `unknown` and `evaluated`: with an
    // allocation that is `unknown` the heartbeats after the first one write nothing
    // until the node has reported)
    #[tokio::test]
    async fn a_node_that_was_away_waits_for_its_report() {
        let rpc = placed("disconnected");
        let group = json!({"Name": "", "Disconnect": {"LostAfter": 3_600_000_000_000_i64}});
        let job = json!({"ID": "j", "Namespace": "default", "TaskGroups": [group]});
        let unknown = Allocation {
            client_status: "unknown".into(),
            desired_status: "run".into(),
            modify_time: rpc.now() * 1_000_000_000,
            job: Some(Arc::new(serde_json::from_value(job).unwrap())),
            ..alloc("a", ID, 1)
        };
        let plan = PlanResult {
            committed: PlanRequest {
                upsert: IndexMap::from([(ID.to_owned(), vec![unknown])]),
                ..PlanRequest::default()
            },
            away: true,
            ..PlanResult::default()
        };
        let plan = Write::Plan(PlanQueue::default().ticket(), plan);
        rpc.api.log.write(plan).await.unwrap();
        assert_eq!(statuses(&rpc)[0], "unknown");
        for (says, index, now) in [
            ("ready", 3, "initializing"),
            ("ready", 0, "initializing"),
            ("initializing", 0, "initializing"),
        ] {
            let answer = beat(&rpc, &heartbeat(says)).await.unwrap();
            assert_eq!((answer.index, &*status(&rpc)), (index, now));
        }
        let req = update(vec![says("a", "running")]);
        assert_eq!(report(&rpc, &req).await, Ok(4));
        let answer = beat(&rpc, &heartbeat("ready")).await.unwrap();
        assert_eq!((answer.index, &*status(&rpc)), (5, "ready"));
    }

    // req: WIRE-001, STS-4 (a node that goes down or is purged right before the
    // entry: the apply decides, and the client is told the same)
    #[tokio::test]
    async fn a_report_is_judged_again_at_its_entry() {
        let down = Node {
            status: "down".into(),
            ..Node::clone(request().node.as_ref().unwrap())
        };
        let text = format!("node {ID} is not allowed to update allocs while in status down");
        for (before, want) in [
            (Write::UpsertNode(Box::new(down)), &*text),
            (
                Write::NodePurge {
                    node_id: ID.into(),
                    seed: None,
                },
                ERR_PERMISSION,
            ),
        ] {
            let mut rpc = placed("ready");
            rpc.api.log = Arc::new(Raced(rpc.api.log, before));
            let refused = report(&rpc, &update(vec![says("a", "running")])).await;
            assert_eq!(refused, Err(want.to_owned()));
            assert_ne!(statuses(&rpc)[0], "running");
        }
    }

    /// A log that never answers; counts the turns that are free when it is given a
    /// write.
    #[derive(Debug)]
    struct Hangs(StateReader, std::sync::atomic::AtomicUsize);

    impl Log for Hangs {
        fn write(&self, _: Write) -> BoxFuture<'_, Result<(u64, Applied), LogError>> {
            Box::pin(async move {
                let free = TURNS.available_permits();
                self.1.store(free, std::sync::atomic::Ordering::SeqCst);
                std::future::pending().await
            })
        }

        fn reader(&self) -> StateReader {
            self.0.clone()
        }
    }

    // req: WIRE-001 (a large report has its turn until its entry is made, and no
    // longer: a log that waits for its majority holds up no other client)
    #[tokio::test]
    async fn a_report_that_waits_for_the_log_has_no_turn() {
        let mut rpc = placed("ready");
        let log = Arc::new(Hangs(rpc.api.log.reader(), 9.into()));
        rpc.api.log = Arc::clone(&log) as Arc<dyn Log>;
        let body = encode(&update(vec![says("a", "running"); 100])).unwrap();
        assert!(body.len() > SMALL_BODY);
        let mut call = pin!(report_body(&rpc, &body));
        assert!(now(&mut call).await.is_none());
        assert_eq!(log.1.load(std::sync::atomic::Ordering::SeqCst), 3);
        assert_eq!(TURNS.available_permits(), 4);
        let _all = TURNS.acquire_many(4).await.unwrap();
        let mut next = pin!(report_body(&rpc, &body));
        log.1.store(9, std::sync::atomic::Ordering::SeqCst);
        assert!(now(&mut next).await.is_none());
        assert_eq!(
            log.1.load(std::sync::atomic::Ordering::SeqCst),
            9,
            "it waits"
        );
    }

    // req: WIRE-001 (only a leader with its majority takes a report)
    #[tokio::test]
    async fn a_report_needs_a_leader() {
        let rpc = placed("ready");
        rpc.api.leader.as_ref().unwrap().with(Leader::revoke);
        let refused = report(&rpc, &update(vec![says("a", "running")])).await;
        assert_eq!(refused, Err(ERR_NO_LEADER.to_owned()));
        assert_eq!(index(&rpc), 1);
    }

    /// The report of `n` allocations as a client writes it, each with `events` of
    /// its one task.
    fn as_sent(n: usize, events: &Value) -> Vec<u8> {
        let state = json!({"State": "running", "Events": events});
        let entry = |i: usize| {
            json!({
                "ID": format!("{i:036}"), "NodeID": ID, "ClientStatus": "running",
                "ClientDescription": "Tasks are running", "TaskStates": {"t": state},
                "NetworkStatus": null,
            })
        };
        let entries: Vec<_> = (0..n).map(entry).collect();
        encode(&json!({"Alloc": entries, "AuthToken": SECRET, "Region": "global"})).unwrap()
    }

    /// The leader of the node of [`request`] over a Raft log of its own.
    async fn over_raft(dir: &tempfile::TempDir) -> (NodeRpc, Arc<ronin_server::raft::RaftLog>) {
        let mut rpc = leading();
        let log = crate::agent::lone_log(dir.path()).await;
        rpc.api.log = Arc::clone(&log) as Arc<dyn Log>;
        register(&rpc, &request()).await.unwrap();
        (rpc, log)
    }

    // req: WIRE-001, RFT-002 (Q3: the largest report that a client's own events
    // fill is taken: it fits in an entry of the Raft log)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_largest_report_fits_in_an_entry() {
        let dir = tempfile::tempdir().unwrap();
        let (rpc, log) = over_raft(&dir).await;
        let event = ronin_structs::TaskEvent {
            r#type: "Started".into(),
            display_message: "Task started by client".into(),
            ..ronin_structs::TaskEvent::default()
        };
        let event = serde_json::to_value(event).unwrap();
        let ten = Value::from(vec![event; 10]);
        let body = as_sent(MAX_UPDATES_BODY / as_sent(1, &ten).len(), &ten);
        assert!((MAX_UPDATES_BODY / 10 * 9..=MAX_UPDATES_BODY).contains(&body.len()));
        let before = index(&rpc);
        assert!(report_body(&rpc, &body).await.unwrap() > before);
        log.shutdown().await;
    }

    // req: WIRE-001, RFT-002 (events that a client left empty are whole in the
    // entry and in the state: a report that grows to more than 4 times its size and
    // 64 KiB is refused, a small one too, before the log has it)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_report_that_grows_is_refused() {
        let rpc = placed("ready");
        let empty = |n: usize| as_sent(1, &Value::from(vec![json!({}); n]));
        assert!(empty(500).len() <= SMALL_BODY);
        for n in [500, 40_000] {
            let refused = report_body(&rpc, &empty(n)).await;
            assert_eq!(refused, Err(ERR_UPDATES_GROW.to_owned()), "{n} events");
        }
        // Many more take too much memory before they are written.
        let refused = report_body(&rpc, &empty(1_000_000)).await.unwrap_err();
        assert!(refused.contains("more than the budget"), "{refused}");
        // All entries count together.
        let few = as_sent(20, &Value::from(vec![json!({}); 100]));
        let refused = report_body(&rpc, &few).await;
        assert_eq!(refused, Err(ERR_UPDATES_GROW.to_owned()));
        assert_eq!(index(&rpc), 1);
        assert_eq!(report_body(&rpc, &empty(100)).await, Ok(2));
    }
}
