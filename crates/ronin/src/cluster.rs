//! Servers form one Raft group through the server gossip pool (spec 05
//! RFT-004; ADR-0017, WIRE-005; raft cluster plan Q9, Q10).
//!
//! A **candidate** is an `alive` member of [`ServerPool::servers`] in our
//! region that carries the ronin marker tag and no other Raft group than
//! ours in `ronin_group` (raft safety plan Q3); its Raft ID comes from its
//! `id` tag ([`raft_id`]), its address from its `rpc_addr` and `port` tags.
//! [`run_cluster`] looks at the pool once a second:
//!
//! - **Bootstrap.** While this server's Raft is not initialized and it
//!   expects peers (`-bootstrap-expect` above 0), the lowest of at least
//!   that many candidates initializes the group with all of them
//!   ([`bootstrapper`]), if each of them agrees ([`bootstrap`]): gossip can
//!   still show a group's servers as they were before it formed. A restart
//!   with existing state never bootstraps.
//!   The bootstrapper creates the group's ID first. Once its Raft knows a
//!   membership, a server gossips `ronin_raft=1`, and its group's ID once
//!   known; while a candidate does, a group has formed and nobody
//!   bootstraps another: a server started later waits for the leader to
//!   add it.
//! - **Group.** A leader whose group has no ID yet takes the one a member of
//!   its group gossips, else proposes one through the log once gossip has
//!   shown every member ([`name_group`]); an ID that
//!   could not be stored is written again each tick (raft safety plan Q1). A ronin server of another group gets
//!   one warning line per name.
//! - **Reconcile.** While this server leads, it adds every candidate that
//!   is no member yet as a learner, without waiting for it, unless that one
//!   already belongs to a Raft group not known as ours, named or not
//!   ([`Reconcile::withhold_joined`]), or does not yet hold the archive of
//!   every restore the log still names ([`staged`]); on a later tick
//!   it promotes the learner to a voter once the learner holds the latest
//!   membership entry. It removes every voter whose member `left`, unless
//!   an alive candidate carries the same ID (the server came back under
//!   another name), and never itself ([`plan_reconcile`]). A `failed`
//!   member stays. A server of our region without the marker, a Nomad
//!   server, is never added; it gets one warning line per name. A member
//!   that came back on a new RPC address is readdressed: removed and added
//!   again; a leader in that state removes itself (plan Q8). A change that
//!   stopped halfway, as one whose leader died, left a joint configuration:
//!   the leader ends it when it changes no voter anyway.
//! - **Hold-back.** A server removed from the membership while it was a
//!   candidate at the same address (`remove-peer`) is not added again for
//!   [`HOLD_BACK`]. Every server notes such removals with each membership
//!   change ([`HoldBack`]), so a new leader holds back what its predecessor
//!   removed, itself included.
//! - **Cleanup.** With `CleanupDeadServers` on, the leader then removes,
//!   judging again before each, the dead servers the cluster's health
//!   shows ([`plan_cleanup`], plan Q12): voters that failed or that gossip
//!   forgot while quorum stays safe, learners that left, failed or never
//!   catch up; never one the reconcile just changed.
//! - **Guard.** A change of the voters needs a majority of the old and of
//!   the new ones to commit. None starts while the servers that answer
//!   Raft are not both (raft safety plan Q4), here or by the operator; it
//!   is judged again right before each change starts.
//! - **Bound.** Each change, and the group's naming, runs on a task of its
//!   own, and a tick waits for it at most [`CHANGE_TIMEOUT`]. One that takes
//!   longer goes on, and no other starts until it ends (raft safety plan
//!   Q5).
//!
//! [`RaftControl`] makes the operator's changes: `remove-peer` and
//! `transfer-leadership` (raft operations plan Q6, Q7).
//!
//! A failed membership change is retried on the next tick and reported once
//! per peer and change until it succeeds.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write as _;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, Instant};

use kiyome_raft::openraft::metrics::WaitError;
use kiyome_raft::openraft::{BasicNode, ChangeMembers, LogId, Raft, RaftMetrics};
use kiyome_rpc::{Pool, TokioNet};
use ronin_gossip::{MemberStatus, SerfMember, ServerPool, ServerTags};
use ronin_http::ClusterControl;
use ronin_http::raft::RaftCluster;
use ronin_rpc::{ElectRequest, METHOD_ELECT, encode};
use ronin_server::Leadership;
use ronin_server::log::Log as _;
use ronin_server::raft::{RaftLog, StageError, TypeConfig};
use ronin_server::worker::BoxFuture;
use ronin_structs::autopilot::AutopilotConfig;
use tokio::sync::watch;
use tokio::task::{JoinError, JoinHandle, JoinSet};
use tokio_util::sync::CancellationToken;

mod plan;

pub use plan::{
    FINISHING, HOLD_BACK, HoldBack, LEARNER_GIVE_UP, Naming, Reconcile, Refused, bootstrapper,
    candidates, foreign, formed_group, name_group, names, other_groups, plan_cleanup,
    plan_reconcile,
};
use plan::{commits, id_of, may_remove, up, with};

/// How often the pool is looked at (plan Q9, Q10).
const TICK: Duration = Duration::from_secs(1);

/// How long a tick or `remove-peer` waits for a change to commit (raft
/// safety plan Q5, provisional).
pub(crate) const CHANGE_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a tick waits for a server to take the archives of restores before
/// it is added; the next one asks again.
const STAGE_WAIT: Duration = TICK;

/// What handing a server those archives is called in a line.
const STAGING: &str = "handing the archives of restores to";

/// Under what it is noted that a server is still taking them.
const TAKING: &str = "waiting for the archives of restores at";

/// One line on stderr.
fn say(line: &impl AsRef<str>) {
    let _ = writeln!(std::io::stderr().lock(), "{}", line.as_ref());
}

/// See [`Reported::taken`].
type Taken = Arc<Mutex<BTreeSet<(u64, String, [u8; 32])>>>;

/// What one tick remembers for the next: the names warned about, the
/// peers whose change failed and was reported, and the change still under
/// way. Its lines name a server as gossip does now, one that gossip does not
/// know by its Raft ID, as `operator raft list-peers` does.
#[derive(Debug, Default)]
struct Reported {
    /// The gossip names by Raft ID.
    names: BTreeMap<u64, String>,
    foreign: BTreeSet<String>,
    groups: BTreeSet<String>,
    joined: BTreeSet<String>,
    waiting: BTreeSet<u64>,
    /// The servers the last tick refused to change, and those this one does.
    refused: BTreeSet<u64>,
    refusing: BTreeSet<u64>,
    /// Per change: at the server itself one may fail each tick while another
    /// succeeds.
    failed: BTreeSet<(u64, &'static str)>,
    /// The archives a server that is to be added said it holds: its ID, its
    /// address and the hash. Asked again it would decode each of several anew,
    /// and never be through within [`STAGE_WAIT`].
    taken: Taken,
    /// The joint configuration the last tick saw committed.
    joint: Option<LogId<u64>>,
    /// The term it leads, if any.
    term: Leadership,
    /// The peer, what is done to it, and the task that does it.
    pending: Option<(u64, &'static str, JoinHandle<anyhow::Result<()>>)>,
}

/// Names the dead servers to remove now, but for the IDs it is given, and
/// those the guard refused ([`plan_cleanup`]).
type Judge<'a> = dyn Fn(&BTreeSet<u64>) -> (Vec<u64>, Refused) + Send + Sync + 'a;

/// What the task of a change ended with.
fn ended(task: Result<anyhow::Result<()>, JoinError>) -> anyhow::Result<()> {
    task?
}

impl Reported {
    /// The name of server `id` in a line.
    fn name(&self, id: u64) -> String {
        let name = self.names.get(&id).cloned();
        name.unwrap_or_else(|| id.to_string())
    }

    /// The warning lines for the foreign servers `names` not warned about
    /// yet: one per name (ADR-0017).
    fn foreign_lines(&mut self, names: Vec<String>) -> Vec<String> {
        names
            .into_iter()
            .filter(|n| self.foreign.insert(n.clone()))
            .map(|n| format!("not adding {n} to Raft: it is not a ronin server (ADR-0017)"))
            .collect()
    }

    /// The warning lines for the servers of another group, `others` (name,
    /// group), not warned about yet: one per name (raft safety plan Q3).
    fn group_lines(&mut self, others: Vec<(String, String)>) -> Vec<String> {
        others
            .into_iter()
            .filter(|(n, _)| self.groups.insert(n.clone()))
            .map(|(n, g)| format!("cluster: ignoring server {n}: Raft group {g} is not ours"))
            .collect()
    }

    /// The warning lines for the servers `names` that belong to a Raft group
    /// not known as ours, not warned about yet: one per name (raft safety
    /// plan Q3).
    fn joined_lines(&mut self, names: Vec<String>) -> Vec<String> {
        names
            .into_iter()
            .filter(|n| self.joined.insert(n.clone()))
            .map(|n| format!("cluster: not adding server {n}: it already belongs to a Raft group"))
            .collect()
    }

    /// The lines for the members `ids` a leader without a group ID waits
    /// for, not reported yet: one per member (raft safety plan Q1).
    fn waiting_lines(&mut self, mut ids: Vec<u64>) -> Vec<String> {
        ids.retain(|id| self.waiting.insert(*id));
        let line = |id| {
            let name = self.name(id);
            format!("cluster: no Raft group ID yet: waiting for server {name} in gossip")
        };
        ids.into_iter().map(line).collect()
    }

    /// The lines for the changes the guard `refused`, not reported yet: one
    /// per server until a tick refuses it no more (raft safety plan Q4).
    fn refused_lines(&mut self, mut refused: Refused) -> Vec<String> {
        refused.retain(|(id, _)| self.refusing.insert(*id) && !self.refused.contains(id));
        refused
            .into_iter()
            .map(|(id, what)| {
                // A readdress and a cleanup are removals too.
                let what = if ["promoting", FINISHING].contains(&what) {
                    what
                } else {
                    "removing"
                };
                let name = self.name(id);
                format!("cluster: not {what} server {name}: no healthy majority would remain")
            })
            .collect()
    }

    /// Ends a tick: a server it did not refuse to change, since the guard
    /// passed or nothing was to be done, is reported again the next time.
    fn settle(&mut self) {
        self.refused = std::mem::take(&mut self.refusing);
    }

    /// Notes the joint configuration that is committed now, if any, in the
    /// membership `nodes`. Whether an earlier change left it behind: then it
    /// was there on the last tick too, and one under way ends its own at once.
    /// Failures that no retry settles any more are forgotten: those of a server
    /// that neither gossip nor `nodes` knows, and of ending a joint
    /// configuration once there is none.
    fn left_behind(&mut self, joint: Option<LogId<u64>>, nodes: &BTreeMap<u64, BasicNode>) -> bool {
        let known = |id: &u64| self.names.contains_key(id) || nodes.contains_key(id);
        self.failed
            .retain(|(id, what)| known(id) && (joint.is_some() || *what != FINISHING));
        let before = std::mem::replace(&mut self.joint, joint);
        joint.is_some() && before == joint
    }

    /// Notes the `term` this server leads now. A change of another one is
    /// forgotten: Raft may never answer it, and no other would start. So are
    /// the failures reported: another leader may have made those changes.
    fn lead(&mut self, term: Leadership) {
        if self.term != term {
            self.term = term;
            self.pending = None;
            self.failed.clear();
            self.taken = Taken::default();
        }
    }

    /// The line that reports `what` for `peer` failing: the first failure
    /// only, until it succeeds.
    fn outcome(
        &mut self,
        peer: u64,
        what: &'static str,
        result: anyhow::Result<()>,
    ) -> Option<String> {
        match result {
            Ok(()) => {
                self.failed.remove(&(peer, what));
                None
            }
            Err(e) => self.failed.insert((peer, what)).then(|| {
                let name = self.name(peer);
                format!("ronin agent: {what} Raft peer {name} failed: {e:#}")
            }),
        }
    }

    /// The line that server `id` is still taking the archives of restores:
    /// once until it holds them.
    fn taking_line(&mut self, id: u64) -> Option<String> {
        self.failed.insert((id, TAKING)).then(|| {
            let name = self.name(id);
            format!("cluster: waiting for server {name} to take the archives of restores")
        })
    }

    /// Prints [`Self::outcome`]'s line, if any.
    fn report(&mut self, peer: u64, what: &'static str, result: anyhow::Result<()>) {
        self.outcome(peer, what, result).inspect(say);
    }

    /// [`Self::change`] if the guard, judged just now, is `ok`; else says
    /// that `peer` is refused.
    async fn guarded(
        &mut self,
        ok: bool,
        peer: u64,
        what: &'static str,
        change: BoxFuture<'static, anyhow::Result<()>>,
    ) {
        if ok {
            self.change(peer, what, change).await;
        } else {
            self.refused_lines(vec![(peer, what)]).iter().for_each(say);
        }
    }

    /// Removes the dead servers but those already `done`, one at a time.
    /// `judge` is asked again before each: the removal before may have taken
    /// up to [`CHANGE_TIMEOUT`], and a server that came back meanwhile stays
    /// (raft safety plan Q6).
    async fn remove_dead(
        &mut self,
        mut done: BTreeSet<u64>,
        judge: &Judge<'_>,
        remove: &(dyn Fn(u64) -> BoxFuture<'static, anyhow::Result<()>> + Send + Sync),
    ) {
        loop {
            let (dead, refused) = judge(&done);
            self.refused_lines(refused).iter().for_each(say);
            let Some(&id) = dead.first() else { return };
            done.insert(id);
            self.change(id, "removing dead", remove(id)).await;
        }
    }

    /// Runs `change`, which does `what` to `peer`, on a task of its own, waits
    /// for it at most [`CHANGE_TIMEOUT`], and reports how it ended. One that
    /// takes longer is reported as failed and goes on; until it ends, this
    /// starts no other: Raft would refuse a second membership change, and
    /// queue a second group entry.
    async fn change(
        &mut self,
        peer: u64,
        what: &'static str,
        change: BoxFuture<'static, anyhow::Result<()>>,
    ) {
        if let Some((peer, what, task)) = self.pending.take_if(|(_, _, t)| t.is_finished()) {
            self.report(peer, what, ended(task.await));
        }
        if self.pending.is_some() {
            return;
        }
        let mut task = tokio::spawn(change);
        if let Ok(done) = tokio::time::timeout(CHANGE_TIMEOUT, &mut task).await {
            self.report(peer, what, ended(done));
        } else {
            let late = anyhow::anyhow!("not committed within {CHANGE_TIMEOUT:?}, still waiting");
            self.report(peer, what, Err(late));
            self.pending = Some((peer, what, task));
        }
    }
}

/// Bootstraps and reconciles the group of `log`, server `me` expecting
/// `expect` servers in `region`, from `pool` once a second until `stop` is
/// cancelled or the log stops. See the module docs.
pub async fn run_cluster(
    pool: Weak<ServerPool>,
    (log, cluster): (Arc<RaftLog>, Arc<RaftCluster>),
    leadership: watch::Receiver<Leadership>,
    region: String,
    (me, expect): (u64, u32),
    stop: CancellationToken,
) {
    let hold = Mutex::new(HoldBack::default());
    let mut metrics = log.raft().metrics();
    // Every server notes each membership, also one that lasts less than a
    // tick: one that comes to lead holds back what its predecessor removed.
    let notes = metrics.wait_for(|m| {
        let nodes = members(m);
        let mut hold = lock(&hold);
        if !hold.noted(&nodes) {
            let servers = pool.upgrade().map(|p| p.servers()).unwrap_or_default();
            let group = log.group().hex();
            let cands = candidates(&servers, &region, group.as_deref());
            hold.observe(nodes, &cands, Instant::now());
        }
        false
    });
    let tended = tend(
        &pool,
        (&log, &cluster),
        &leadership,
        &region,
        (me, expect),
        &hold,
    );
    tokio::select! {
        () = stop.cancelled() => {}
        _ = notes => {}
        () = tended => {}
    }
}

/// `m` locked, also when a panic poisoned it.
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// [`run_cluster`]'s ticks: once a second, the announcement, then the
/// reconcile of a leader or the bootstrap of a server not initialized.
// shortcut: polls servers() each second, switch to the gossip event stream if
// the leader's load matters
async fn tend(
    pool: &Weak<ServerPool>,
    (log, cluster): (&Arc<RaftLog>, &RaftCluster),
    leadership: &watch::Receiver<Leadership>,
    region: &str,
    (me, expect): (u64, u32),
    hold: &Mutex<HoldBack>,
) {
    let mut reported = Reported::default();
    let mut tick = tokio::time::interval(TICK);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        // A pool that is gone has no servers: the agent is stopping.
        let servers = pool.upgrade().map(|p| p.servers()).unwrap_or_default();
        reported.names = names(&servers);
        // A group ID that could not be stored yet (raft safety plan Q1).
        log.keep_group();
        let initialized = log.raft().is_initialized().await.ok();
        let group = log.group().hex();
        let own = servers.iter().find(|(_, t)| id_of(t) == Some(me));
        let member = !members(&log.raft().metrics().borrow()).is_empty();
        let news = own.and_then(|(_, t)| announcement(t, member, group.as_deref()));
        if let (Some(tags), Some(pool)) = (news, pool.upgrade()) {
            let done = pool.set_tags(&tags).await.map_err(anyhow::Error::from);
            reported.report(me, "announcing", done);
        }
        let term = *leadership.borrow();
        reported.lead(term);
        if term.is_some() {
            // A group of R2b has no ID yet, unless this server lost it
            // (raft safety plan Q1).
            if log.group().get().is_none() {
                let members = members(&log.raft().metrics().borrow());
                match name_group(&servers, region, &members, me) {
                    Naming::Take(id) => drop(log.join_group(id)),
                    Naming::Propose => {
                        let log = Arc::clone(log);
                        let named = Box::pin(async move { Ok(log.propose_group().await?) });
                        reported.change(me, "naming the group of", named).await;
                    }
                    Naming::Wait(ids) => reported.waiting_lines(ids).iter().for_each(say),
                }
            }
            reconcile((log, cluster), &servers, (region, hold), me, &mut reported).await;
        } else if expect > 0 && initialized == Some(false) {
            let cands = candidates(&servers, region, group.as_deref());
            let formed = formed_group(&servers, region, group.as_deref());
            if let Some(members) = bootstrapper(&cands, me, expect, formed) {
                let done = bootstrap(log, members).await.map_err(anyhow::Error::msg);
                reported.report(me, "bootstrapping with", done);
            }
        }
    }
}

/// Starts a group of `members` from the server of `log`, if each of them
/// agrees. A server that is in a group refuses, one that does not answer may be
/// in one, and each agrees with one server at a time: else a server that comes
/// a moment after a group formed would start a second one. Asked one after the
/// other by ID, so that two that ask the same servers do not block each other.
async fn bootstrap(log: &RaftLog, members: BTreeMap<u64, BasicNode>) -> Result<(), String> {
    let founding = log.found()?;
    for (id, node) in members.iter().filter(|(id, _)| **id != log.node()) {
        founding.ask(*id, &node.addr).await?;
    }
    founding.initialize(members).await
}

/// The tags `own` gossips next, if they change: once it is a `member`, its
/// Raft knowing a membership, its group formed (`ronin_raft=1`), and its
/// `group` while known (`ronin_group`): a founder can forget it (raft hardening
/// plan Q6). A vote is no membership: a server stores one with the first
/// heartbeat, and must look fresh if it leaves before its first snapshot is
/// installed (raft safety plan Q3).
fn announcement(own: &ServerTags, member: bool, group: Option<&str>) -> Option<ServerTags> {
    let tags = ServerTags {
        raft: own.raft || member,
        group: group.map(str::to_owned),
        ..own.clone()
    };
    (tags != *own).then_some(tags)
}

/// The last entry the leader's metrics `m` show replicated to `peer`; `None`
/// before the first, or when it replicates nothing to it.
fn replicated(m: &RaftMetrics<u64, BasicNode>, peer: u64) -> Option<LogId<u64>> {
    m.replication.as_ref()?.get(&peer).copied().flatten()
}

/// The membership `m` shows, voters and learners.
fn members(m: &RaftMetrics<u64, BasicNode>) -> BTreeMap<u64, BasicNode> {
    m.membership_config
        .membership()
        .nodes()
        .map(|(id, n)| (*id, n.clone()))
        .collect()
}

/// The entry of the joint configuration `m` shows, if there is one and it is
/// committed.
fn joint(m: &RaftMetrics<u64, BasicNode>) -> Option<LogId<u64>> {
    let at = *m.membership_config.log_id();
    let sets = m.membership_config.membership().get_joint_config().len();
    at.filter(|_| sets > 1 && m.last_applied >= at)
}

/// What a change of the voters is judged by right now (raft safety plan
/// Q4): the last set of voters of `raft`, from which openraft builds the
/// next one, also when an earlier leader left a joint configuration behind;
/// and the servers that are up for leader `me`.
fn footing(
    raft: &Raft<TypeConfig>,
    cluster: &RaftCluster,
    me: u64,
) -> (BTreeSet<u64>, BTreeSet<u64>) {
    let up = up(&cluster.checks(), me);
    let metrics = raft.metrics();
    let m = metrics.borrow();
    let configs = m.membership_config.membership().get_joint_config();
    (configs.last().cloned().unwrap_or_default(), up)
}

/// One reconcile of the leader `me` (plan Q10) in `region`, adding none of
/// the IDs `hold` holds back, then the cleanup of dead servers by the
/// `cluster`'s health (plan Q12).
async fn reconcile(
    (log, cluster): (&Arc<RaftLog>, &RaftCluster),
    servers: &[(SerfMember, ServerTags)],
    (region, hold): (&str, &Mutex<HoldBack>),
    me: u64,
    reported: &mut Reported,
) {
    let group = log.group().hex();
    let mut lines = reported.foreign_lines(foreign(servers, region));
    lines.extend(reported.group_lines(other_groups(servers, region, group.as_deref())));
    lines.iter().for_each(say);
    let raft = log.raft();
    let (_, up) = footing(raft, cluster, me);
    let (nodes, configs, caught_up, joint) = {
        let metrics = raft.metrics();
        let m = metrics.borrow();
        let nodes = members(&m);
        let configs = m.membership_config.membership().get_joint_config().clone();
        // A learner caught up once it holds the latest membership entry: a
        // check that never waits, so a slow learner is left alone until then.
        let caught_up: BTreeSet<u64> = nodes
            .keys()
            .copied()
            .filter(|id| replicated(&m, *id) >= *m.membership_config.log_id())
            .collect();
        (nodes, configs, caught_up, joint(&m))
    };
    let left_behind = reported.left_behind(joint, &nodes);
    let voters: BTreeSet<u64> = configs.iter().flatten().copied().collect();
    let left: Vec<u64> = servers
        .iter()
        .filter(|(m, _)| m.status == MemberStatus::Left)
        .filter_map(|(_, t)| id_of(t))
        .collect();
    let cands = candidates(servers, region, group.as_deref());
    // From the membership the plan is made from: a removal that completed
    // since the tick began is held back, not added again.
    let kept_out = {
        let mut hold = lock(hold);
        hold.observe(nodes.clone(), &cands, Instant::now());
        hold.held(Instant::now())
    };
    let (mut plan, mut refused) = plan_reconcile(
        &nodes,
        &configs,
        &caught_up,
        &cands,
        &left,
        &kept_out,
        (&up, me),
    );
    let joined = plan.withhold_joined(servers, region, group.as_deref());
    if left_behind {
        refused.extend(plan.finish_joint(&nodes, &configs, &cands, (&up, me)));
    }
    reported.joined_lines(joined).iter().for_each(say);
    reported.refused_lines(refused).iter().for_each(say);
    let touched = plan.ids();
    stage(log, &mut plan, me, reported).await;
    // Each change is one membership entry; a node already in the membership
    // is never added again, since every entry restarts all replication.
    for (id, node) in plan.add {
        let raft = raft.clone();
        let added = async move { Ok(raft.add_learner(id, node, false).await.map(drop)?) };
        reported.change(id, "adding", Box::pin(added)).await;
    }
    for id in plan.promote {
        let voter = ChangeMembers::AddVoterIds(BTreeSet::from([id]));
        let (last, up) = footing(raft, cluster, me);
        let ok = commits(&last, &with(&last, id), &up);
        let promoted = changed(raft, voter);
        reported.guarded(ok, id, "promoting", promoted).await;
    }
    for id in plan.remove {
        let (last, up) = footing(raft, cluster, me);
        let ok = may_remove(true, &last, id, &up);
        let gone = changed(raft, removal(true, id));
        reported.guarded(ok, id, "removing", gone).await;
    }
    // openraft keeps a member's address: it leaves and comes back as a
    // learner, which the promote step makes a voter again. Should the add
    // fail, the next tick adds it as a candidate that is no member. The
    // leader itself only leaves: it no longer leads, the next leader adds it.
    for (id, node) in plan.readdress {
        let voter = voters.contains(&id);
        let (last, up) = footing(raft, cluster, me);
        let ok = may_remove(voter, &last, id, &up);
        let gone = changed(raft, removal(voter, id));
        let raft = raft.clone();
        let moved = async move {
            gone.await?;
            if id != me {
                raft.add_learner(id, node, false).await?;
            }
            Ok(())
        };
        reported
            .guarded(ok, id, "readdressing", Box::pin(moved))
            .await;
    }
    if plan.finish {
        finish(raft, cluster, me, reported).await;
    }
    let state = log.reader().snapshot();
    let cfg = state
        .autopilot_config()
        .map_or_else(AutopilotConfig::default, |c| **c);
    let judge = |done: &BTreeSet<u64>| {
        let (last, _) = footing(raft, cluster, me);
        plan_cleanup((&cluster.checks(), &last), &cfg, done, me)
    };
    let remove = |id| changed(raft, removal(voters.contains(&id), id));
    reported.remove_dead(touched, &judge, &remove).await;
    reported.settle();
}

/// Has the servers `plan` adds, but for leader `me`, take the archives of
/// `log` ([`staged`]), all at once, and drops those from it that lack one.
async fn stage(log: &Arc<RaftLog>, plan: &mut Reconcile, me: u64, reported: &mut Reported) {
    let joins = |id| {
        plan.add
            .iter()
            .chain(&plan.readdress)
            .any(|(n, _)| *n == id)
    };
    // One that is gone may delete, once it starts again, what it said it holds.
    lock(&reported.taken).retain(|(server, ..)| joins(*server));
    let mut asked = JoinSet::new();
    for (id, node) in plan.add.iter().chain(&plan.readdress) {
        if *id != me {
            let (log, id, addr) = (Arc::clone(log), *id, node.addr.clone());
            let taken = Arc::clone(&reported.taken);
            asked.spawn(async move { (id, staged(&log, id, &addr, &taken).await) });
        }
    }
    let mut lacking = BTreeSet::new();
    for (id, staged) in asked.join_all().await {
        if let Some(Ok(())) = staged {
            reported.report(id, TAKING, Ok(()));
            lock(&reported.taken).retain(|(server, ..)| *server != id);
        } else {
            lacking.insert(id);
        }
        match staged {
            Some(ended) => reported.report(id, STAGING, ended),
            None => reported.taking_line(id).iter().for_each(say),
        }
    }
    // A member is readdressed all the same: without contact it would call
    // elections. It goes on with its pull.
    plan.add.retain(|(id, _)| !lacking.contains(id));
}

/// Has server `id` at `addr` take the archive of every restore that `log`,
/// the leader's, still names: it would otherwise look for them at a leader it
/// may not find in the membership it has read by then (raft restore plan
/// Q5). `None` if it says that it is at it still, or has not answered after
/// [`STAGE_WAIT`]: it goes on, and is not asked again for those it has `taken`.
async fn staged(log: &RaftLog, id: u64, addr: &str, taken: &Taken) -> Option<anyhow::Result<()>> {
    let all = async {
        for archive in log.named_archives() {
            let one = (id, addr.to_owned(), archive.sha256);
            if !lock(taken).contains(&one) {
                match log.stage(archive, id, addr).await {
                    Ok(()) => lock(taken).insert(one),
                    // Never within STAGE_WAIT, far below STAGE_TURN: a guard
                    // should either change.
                    Err(StageError::Taking(_)) => return None,
                    Err(e) => return Some(Err(e.into())),
                };
            }
        }
        Some(Ok(()))
    };
    tokio::time::timeout(STAGE_WAIT, all).await.ok().flatten()
}

/// Ends the joint configuration of `raft` on its last set.
async fn finish(raft: &Raft<TypeConfig>, cluster: &RaftCluster, me: u64, reported: &mut Reported) {
    let (last, up) = footing(raft, cluster, me);
    // Adds no voter: openraft goes on to the last set.
    let finished = changed(raft, ChangeMembers::AddVoterIds(BTreeSet::new()));
    let ok = commits(&last, &last, &up);
    reported.guarded(ok, me, FINISHING, finished).await;
}

/// `change` made in the membership of `raft`.
fn changed(
    raft: &Raft<TypeConfig>,
    change: ChangeMembers<u64, BasicNode>,
) -> BoxFuture<'static, anyhow::Result<()>> {
    let raft = raft.clone();
    Box::pin(async move { Ok(raft.change_membership(change, false).await.map(drop)?) })
}

/// The change that takes `id` out of the membership, a `voter` with
/// `RemoveVoters`, a learner with `RemoveNodes`; with retain = false,
/// neither stays a learner.
fn removal(voter: bool, id: u64) -> ChangeMembers<u64, BasicNode> {
    let ids = BTreeSet::from([id]);
    if voter {
        ChangeMembers::RemoveVoters(ids)
    } else {
        ChangeMembers::RemoveNodes(ids)
    }
}

/// How long a transfer waits for one election (provisional). After a failed one
/// the old leader may lead again only 1.45 s later, and refuses its vote for 1 s
/// more, its lease: a request within it would fail the same way.
const ELECTION_WAIT: Duration = Duration::from_secs(3);

/// A server the transfer names that the membership does not hold
/// (provisional).
const ERR_NOT_A_MEMBER: &str = "server is not in the Raft configuration";

/// `e`'s text: the 500 a failed change answers.
fn text(e: impl std::fmt::Display) -> String {
    e.to_string()
}

/// The operator's changes on this server's Raft log (plan Q6, Q7); the
/// elections it asks for go through `pool`, the one the server forwards
/// through.
#[derive(Debug)]
pub struct RaftControl {
    /// The log whose membership changes.
    pub log: Arc<RaftLog>,
    /// Its members, with their last Raft contact.
    pub cluster: Arc<RaftCluster>,
    /// The RPC session pool to the other servers.
    pub pool: Arc<Pool<TokioNet>>,
}

impl ClusterControl for RaftControl {
    /// A voter leaves with `RemoveVoters`, a learner with `RemoveNodes`;
    /// neither stays a learner. A voter only while the guard allows it: a
    /// removal that cannot commit would block every later change (raft
    /// safety plan Q4). The change is spawned: a client that goes away does
    /// not abort it halfway, and one not committed within
    /// [`CHANGE_TIMEOUT`] goes on.
    fn remove(&self, raft_id: u64) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async move {
            let raft = self.log.raft();
            let me = raft.metrics().borrow().id;
            let checks = self.cluster.checks();
            let (last, up) = footing(raft, &self.cluster, me);
            let voter = checks.iter().find(|c| c.node == raft_id && c.server.voter);
            if let Some(c) = voter
                && !may_remove(true, &last, raft_id, &up)
            {
                let id = &c.server.id;
                return Err(format!("removing {id} would leave no healthy majority"));
            }
            let task = tokio::spawn(changed(raft, removal(voter.is_some(), raft_id)));
            let done = tokio::time::timeout(CHANGE_TIMEOUT, task).await;
            let done = done.map_err(|_| {
                format!("the membership change did not commit within {CHANGE_TIMEOUT:?}")
            })?;
            ended(done).map_err(text)
        })
    }

    /// Calls `Ronin.Elect` on the target, then waits until this server's
    /// Raft names it the leader, asking again every [`ELECTION_WAIT`]: an
    /// election the target lost, say to a voter with a longer log, is
    /// retried. The route bounds the wait.
    fn transfer(&self, raft_id: u64) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async move {
            let raft = self.log.raft();
            let addr = raft
                .metrics()
                .borrow()
                .membership_config
                .membership()
                .get_node(&raft_id)
                .map(|n| n.addr.clone());
            let addr = addr.ok_or(ERR_NOT_A_MEMBER)?;
            let group = self.log.group().get();
            let node = raft_id;
            let body = encode(&ElectRequest { node, group })?;
            loop {
                let asked = self.pool.call(&addr, METHOD_ELECT, &body).await;
                asked.map_err(text)?;
                let led = raft
                    .wait(Some(ELECTION_WAIT))
                    .metrics(|m| m.current_leader == Some(raft_id), "the target leads")
                    .await;
                if !matches!(led, Err(WaitError::Timeout(..))) {
                    return led.map(drop).map_err(text);
                }
            }
        })
    }
}

#[cfg(test)]
pub(crate) mod tests {
    #![allow(clippy::unwrap_used)] // test-only

    use super::*;
    use crate::agent::{NODE, lone_log, test_log};
    use crate::rpc::forward_pool;
    use kiyome_rpc::{Reply, Router, serve_session};
    use ronin_rpc::{METHOD_STAGE, StageRequest, decode};
    use ronin_server::raft::log::STILL_TAKING;

    /// The cluster of [`lone_log`]'s log, with no gossip; it is `self`.
    pub(crate) fn lone_cluster(log: &Arc<RaftLog>) -> RaftCluster {
        let gossip = Arc::new(crate::agent::PoolMembership(Weak::new()));
        let since = kiyome_core::Clock::now(&kiyome_core::SystemClock::new());
        RaftCluster::new(
            Arc::clone(log),
            gossip,
            "self".into(),
            "self.global".into(),
            since,
        )
    }

    // req: SNAP-001, RFT-004 (raft restore Q5: a tick waits a second for all
    // the servers that are to take the archives; one to be added waits until
    // it holds them, a member at a new address does not; without a restore
    // none is asked)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tick_does_not_wait_for_a_long_pull() {
        let dir = tempfile::tempdir().unwrap();
        let log = lone_log(dir.path()).await;
        // They take the connection and never answer.
        let mut mute = Vec::new();
        for _ in 0..3 {
            mute.push(tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap());
        }
        let at = |i: usize| BasicNode::new(mute[i].local_addr().unwrap());
        let plan = Reconcile {
            add: vec![(2, at(0)), (3, at(1))],
            readdress: vec![(4, at(2))],
            ..Reconcile::default()
        };
        let mut r = Reported::default();
        let mut staged = plan.clone();
        stage(&log, &mut staged, NODE, &mut r).await;
        assert_eq!(staged, plan);

        let snap = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../fixtures/wire/rpc/nomad-2.0.7/snapshot.snap"
        );
        let archive = std::fs::File::open(snap).unwrap();
        log.restore(Box::new(archive)).await.unwrap();
        // One that is no longer to be added or moved may have deleted what it
        // took; the others keep it also after a failure.
        let holds = |id| (id, String::new(), [0; 32]);
        *lock(&r.taken) = [2, 4, 5].map(holds).into();
        let begun = Instant::now();
        stage(&log, &mut staged, NODE, &mut r).await;
        let took = begun.elapsed();
        assert!(took < STAGE_WAIT * 2, "one after another: {took:?}");
        let moved = Reconcile {
            add: Vec::new(),
            ..plan.clone()
        };
        assert_eq!(staged, moved);
        assert_eq!(*lock(&r.taken), [2, 4].map(holds).into());
        assert_eq!(r.failed, BTreeSet::from([2, 3, 4].map(|id| (id, TAKING))));
        for asked in &mute {
            let asked = tokio::time::timeout(STAGE_WAIT, asked.accept()).await;
            asked.expect("the server is asked").unwrap();
        }
        // One that cannot be reached failed: nothing says it is at it.
        let mut closed = Reconcile {
            add: vec![(6, BasicNode::new("127.0.0.1:1"))],
            ..Reconcile::default()
        };
        stage(&log, &mut closed, NODE, &mut r).await;
        assert_eq!(closed.add, []);
        assert!(r.failed.contains(&(6, STAGING)), "{:?}", r.failed);
        // This server holds them.
        let mut own = plan.clone();
        stage(&log, &mut own, 2, &mut Reported::default()).await;
        assert_eq!(own.add, plan.add[..1]);
        log.shutdown().await;
    }

    /// A server that takes longer than [`STAGE_WAIT`] to decode an archive, one
    /// at a time also when nobody waits, and keeps the last one's state.
    #[derive(Clone, Default)]
    struct SlowToStage(Arc<tokio::sync::Mutex<Option<[u8; 32]>>>);

    impl Router for SlowToStage {
        async fn call(&self, method: String, body: Vec<u8>, _: std::net::SocketAddr) -> Reply {
            assert_eq!(method, METHOD_STAGE);
            let request: StageRequest = decode(&body)?;
            let staged = Arc::clone(&self.0);
            let decoding = tokio::spawn(async move {
                let mut staged = staged.lock().await;
                if *staged != Some(request.archive.sha256) {
                    tokio::time::sleep(STAGE_WAIT * 5 / 4).await;
                    *staged = Some(request.archive.sha256);
                }
            });
            // Its turn, shorter than a tick waits.
            let decoded = tokio::time::timeout(STAGE_WAIT * 3 / 4, decoding).await;
            decoded.map_err(|_| STILL_TAKING)?.unwrap();
            Ok(encode(&())?)
        }
    }

    // req: SNAP-001, RFT-004 (raft hardening Q2: a server decodes an archive
    // whenever it is asked for one whose state it does not keep, and keeps one
    // state; it is added all the same when the log names two archives. Q4: one
    // that says it is still at it is waited for, not reported as a failure)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_server_that_decodes_slowly_is_added() {
        let dir = tempfile::tempdir().unwrap();
        let log = lone_log(dir.path()).await;
        let snap = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../fixtures/wire/rpc/nomad-2.0.7/snapshot.snap"
        );
        let one = std::fs::read(snap).unwrap();
        let two = [&one[..], &[0]].concat();
        for archive in [one, two] {
            let archive = std::io::Cursor::new(archive);
            log.restore(Box::new(archive)).await.unwrap();
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let server = SlowToStage::default();
            loop {
                let (mut io, peer) = listener.accept().await.unwrap();
                let _ = tokio::io::AsyncReadExt::read_u8(&mut io).await;
                let config = ronin_rpc::session_config();
                tokio::spawn(serve_session(Box::new(io), peer, server.clone(), config));
            }
        });
        let add = vec![(2, BasicNode::new(addr))];
        let mut r = Reported::default();
        let mut ticks = 0;
        loop {
            let mut plan = Reconcile {
                add: add.clone(),
                ..Reconcile::default()
            };
            stage(&log, &mut plan, NODE, &mut r).await;
            if plan.add == add {
                break;
            }
            assert_eq!(r.failed, BTreeSet::from([(2, TAKING)]));
            ticks += 1;
            assert!(ticks < 8, "it is never through");
        }
        // Should it be asked again, all of them count anew.
        assert_eq!(lock(&r.taken).len(), 0);
        log.shutdown().await;
    }

    // req: RFT-004 (a server bootstraps only with those that all agreed: one
    // that does not answer may be in a group; it waits a second for them)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_bootstrap_needs_every_servers_answer() {
        const ME: u64 = 2;
        let dir = tempfile::tempdir().unwrap();
        let log = test_log(dir.path(), (ME, "127.0.0.1:1".into(), false)).await;
        // Its port is closed.
        let both = [ME, 3].map(|id| (id, BasicNode::new("127.0.0.1:1")));
        let mut members = BTreeMap::from(both);
        let closed = bootstrap(&log, members.clone()).await.unwrap_err();
        assert!(closed.starts_with("server 127.0.0.1:1: "), "{closed}");
        // It takes the connection and never answers.
        let mute = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = mute.local_addr().unwrap();
        let mut held = Vec::new();
        members.insert(3, BasicNode::new(addr));
        let silent = bootstrap(&log, members.clone()).await.unwrap_err();
        assert_eq!(silent, format!("server {addr}: no answer within 1s"));
        // The next call dials again: the server may be back.
        bootstrap(&log, members.clone()).await.unwrap_err();
        for _ in 0..2 {
            let dialled = tokio::time::timeout(Duration::from_secs(1), mute.accept()).await;
            held.push(dialled.expect("a connection of its own").unwrap());
        }
        assert_eq!(log.group().get(), None);
        members.remove(&3);
        bootstrap(&log, members.clone()).await.unwrap();
        assert!(log.raft().is_initialized().await.unwrap());
        bootstrap(&log, members).await.unwrap_err();
        log.shutdown().await;
    }

    // req: RFT-004, SNAP-001 (raft restore Q5: a server that takes long is no
    // failure, and is reported once until it holds the archives)
    #[test]
    fn a_server_taking_archives_is_reported_once() {
        let mut r = Reported::default();
        let line = Some("cluster: waiting for server 2 to take the archives of restores".into());
        assert_eq!(r.taking_line(2), line);
        assert_eq!(r.taking_line(2), None);
        r.report(2, TAKING, Ok(()));
        assert_eq!(r.taking_line(2), line);
        let failed = r.outcome(2, STAGING, Err(anyhow::anyhow!("full")));
        let failed = failed.unwrap();
        let want = "ronin agent: handing the archives of restores to Raft peer 2 failed: full";
        assert_eq!(failed, want);
    }

    // req: RFT-004 (raft liveness Q5: a transfer asks again only once the old
    // leader, elected again after a failed try, has outlived its lease)
    #[test]
    fn a_transfer_outwaits_an_election_and_its_lease() {
        let cfg = ronin_server::raft::RaftLogConfig::default();
        let (longest, tick) = (cfg.election_timeout_ms.1, cfg.append_timeout_ms * 3 / 2);
        // openraft's lease is the longest election timeout.
        let lease = longest;
        assert!(ELECTION_WAIT > Duration::from_millis(longest + tick + lease));
    }

    // req: RFT-004 (a refused change is the 500 with its text: a server not
    // in the configuration, one whose RPC port is closed, the last voter, a
    // Raft that stopped)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_refused_change_answers_why() {
        let dir = tempfile::tempdir().unwrap();
        let log = lone_log(dir.path()).await;
        let control = RaftControl {
            log: Arc::clone(&log),
            cluster: Arc::new(lone_cluster(&log)),
            pool: Arc::new(forward_pool()),
        };
        assert_eq!(control.transfer(7).await.unwrap_err(), ERR_NOT_A_MEMBER);
        // Node 1 is itself, at a closed port.
        let refused = control.transfer(1).await.unwrap_err();
        assert!(refused.contains("Connection refused"), "{refused}");
        // The last voter: the guard refuses before Raft does.
        assert_eq!(
            control.remove(1).await.unwrap_err(),
            "removing self would leave no healthy majority"
        );
        // No voter, so the guard lets it through.
        log.shutdown().await;
        let refused = control.remove(7).await.unwrap_err();
        assert!(refused.contains("stopped"), "{refused}");
    }

    /// Nothing reported yet, gossip naming server `id` `name`.
    fn knowing(id: u64, name: &str) -> Reported {
        Reported {
            names: BTreeMap::from([(id, name.to_owned())]),
            ..Reported::default()
        }
    }

    // req: WIRE-005 (the leader warns once per name about a same-region
    // server without the ronin marker)
    #[test]
    fn a_foreign_server_is_warned_about_once() {
        let mut r = Reported::default();
        let names = |n: &[&str]| n.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
        let line = |n: &str| format!("not adding {n} to Raft: it is not a ronin server (ADR-0017)");
        assert_eq!(r.foreign_lines(names(&["n1.global"])), [line("n1.global")]);
        assert_eq!(
            r.foreign_lines(names(&["n1.global", "n2.global"])),
            [line("n2.global")]
        );
        assert_eq!(
            r.foreign_lines(names(&["n2.global", "n1.global"])),
            Vec::<String>::new()
        );
    }

    // req: WIRE-005 (raft safety Q3: a server of another Raft group is
    // warned about once per name)
    #[test]
    fn a_server_of_another_group_is_warned_about_once() {
        let mut r = Reported::default();
        let other = |n: &str| (n.to_owned(), "bb".to_owned());
        let line = |n: &str| format!("cluster: ignoring server {n}: Raft group bb is not ours");
        assert_eq!(r.group_lines(vec![other("x.global")]), [line("x.global")]);
        assert_eq!(
            r.group_lines(vec![other("x.global"), other("y.global")]),
            [line("y.global")]
        );
        assert_eq!(r.group_lines(vec![other("y.global")]), Vec::<String>::new());
    }

    // req: RFT-004, RFT-002 (a server announces `ronin_raft` once it knows a
    // membership and its group once known, and only what changed)
    #[test]
    fn a_server_announces_what_changed() {
        let own = ServerTags {
            region: "global".into(),
            dc: "dc1".into(),
            build: "2.0.7".into(),
            revision: None,
            id: "id".into(),
            rpc_addr: std::net::Ipv4Addr::LOCALHOST.into(),
            port: 1,
            expect: 3,
            bootstrap: false,
            ronin: Some(1),
            raft: false,
            group: None,
        };
        let g = Some("aa");
        let hex = Some("aa".to_owned());
        assert_eq!(announcement(&own, false, None), None);
        let raft = announcement(&own, true, None).unwrap();
        assert_eq!((raft.raft, raft.group.clone()), (true, None));
        let grouped = announcement(&own, false, g).unwrap();
        assert_eq!((grouped.raft, grouped.group.clone()), (false, hex.clone()));
        let both = announcement(&grouped, true, g).unwrap();
        assert_eq!((both.raft, both.group.clone()), (true, hex));
        assert_eq!(announcement(&both, true, g), None);
        // A membership is not taken back, a group that is forgotten is.
        assert_eq!(announcement(&both, false, g), None);
        assert_eq!(announcement(&both, false, None), Some(raft));
    }

    // req: RFT-002 (raft safety Q1: a leader that waits for members to name
    // its group says so once per member)
    #[test]
    fn a_missing_member_is_reported_once() {
        let mut r = knowing(8, "h.global");
        let line =
            |name| format!("cluster: no Raft group ID yet: waiting for server {name} in gossip");
        assert_eq!(r.waiting_lines(vec![7]), [line("7")]);
        assert_eq!(r.waiting_lines(vec![7, 8]), [line("h.global")]);
        assert_eq!(r.waiting_lines(vec![8, 7]), Vec::<String>::new());
    }

    // req: WIRE-005 (raft safety Q3: a server that belongs to a Raft group
    // not known as ours is warned about once per name)
    #[test]
    fn a_server_of_some_group_is_warned_about_once() {
        let mut r = Reported::default();
        let names = |n: &[&str]| n.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
        let line =
            |n: &str| format!("cluster: not adding server {n}: it already belongs to a Raft group");
        assert_eq!(r.joined_lines(names(&["x.global"])), [line("x.global")]);
        assert_eq!(
            r.joined_lines(names(&["x.global", "y.global"])),
            [line("y.global")]
        );
    }

    // req: RFT-004 (raft safety Q5: a change that never commits holds the
    // loop for 10 s, once: it goes on by itself, and until it ends no other
    // starts, none fails and nothing more is reported)
    #[tokio::test(start_paused = true)]
    async fn a_stuck_change_does_not_stall_reconcile() {
        let mut r = Reported::default();
        let (commit, committed) = tokio::sync::oneshot::channel::<()>();
        let start = tokio::time::Instant::now();
        r.change(7, "adding", Box::pin(async { Ok(committed.await?) }))
            .await;
        assert_eq!(start.elapsed(), CHANGE_TIMEOUT);
        assert_eq!(CHANGE_TIMEOUT, Duration::from_secs(10));
        assert_eq!(r.failed, BTreeSet::from([(7, "adding")]));
        // The next ticks: nothing starts, so nothing waits or is reported.
        for _ in 0..3 {
            r.change(8, "adding", Box::pin(std::future::pending()))
                .await;
        }
        assert_eq!(start.elapsed(), CHANGE_TIMEOUT);
        assert_eq!(r.failed, BTreeSet::from([(7, "adding")]));
        // It commits after all: the next change starts, and 7 may be
        // reported again.
        r.lead(None);
        assert!(r.pending.is_some(), "the same leadership");
        commit.send(()).unwrap();
        tokio::task::yield_now().await;
        r.change(8, "adding", Box::pin(async { anyhow::bail!("no") }))
            .await;
        assert_eq!(r.failed, BTreeSet::from([(8, "adding")]));
        assert!(r.pending.is_none());
    }

    // req: RFT-004 (raft safety Q5: a change still under way when the
    // leadership ends, even for less than a tick, is forgotten: Raft may
    // never answer it, and the new term's changes start)
    #[tokio::test(start_paused = true)]
    async fn a_new_term_forgets_the_stuck_change() {
        let mut r = Reported::default();
        r.lead(Some(3));
        r.change(7, "adding", Box::pin(std::future::pending()))
            .await;
        r.lead(Some(3));
        assert!(r.pending.is_some());
        r.lead(Some(5));
        assert!(r.pending.is_none());
    }

    // req: RFT-004 (raft safety Q4: a change the guard refuses does not
    // start, and is reported once per server)
    #[tokio::test(start_paused = true)]
    async fn a_refused_change_does_not_start() {
        let mut r = knowing(7, "g.global");
        let line = |what, name| {
            format!("cluster: not {what} server {name}: no healthy majority would remain")
        };
        let first = r.refused_lines(vec![(7, "removing"), (8, "promoting")]);
        assert_eq!(
            first,
            [line("removing", "g.global"), line("promoting", "8")]
        );
        let own = r.refused_lines(vec![(1, FINISHING)]);
        assert_eq!(own, [line("finishing the membership change of", "1")]);
        let second = r.refused_lines(vec![(7, "removing"), (9, "readdressing")]);
        assert_eq!(second, [line("removing", "9")]);
        let start = tokio::time::Instant::now();
        for (id, what) in [(4, "promoting"), (5, "removing dead")] {
            r.guarded(false, id, what, Box::pin(std::future::pending()))
                .await;
        }
        assert_eq!(start.elapsed(), Duration::ZERO);
        assert_eq!(r.refusing, BTreeSet::from([1, 4, 5, 7, 8, 9]));
        r.guarded(true, 5, "removing", Box::pin(std::future::pending()))
            .await;
        assert_eq!(start.elapsed(), CHANGE_TIMEOUT);
    }

    // req: RFT-005 (raft safety Q6: the dead servers are judged again before
    // each removal: one that came back while an earlier one was removed
    // stays; one whose removal failed is not tried twice in a tick)
    #[tokio::test]
    async fn a_server_back_during_a_cleanup_stays() {
        let removed = Arc::new(Mutex::new(Vec::new()));
        let judge = |done: &BTreeSet<u64>| {
            // 4 answers again once 3 is gone.
            let back = removed.lock().unwrap().contains(&3);
            let dead = [2, 3, 4, 5].into_iter().filter(|id| *id != 4 || !back);
            let dead = dead.filter(|id| !done.contains(id)).collect();
            (dead, vec![(6, "removing")])
        };
        let remove = |id| -> BoxFuture<'static, anyhow::Result<()>> {
            let removed = Arc::clone(&removed);
            Box::pin(async move {
                anyhow::ensure!(id != 5, "no");
                removed.lock().unwrap().push(id);
                Ok(())
            })
        };
        let mut r = Reported::default();
        r.remove_dead(BTreeSet::from([2]), &judge, &remove).await;
        assert_eq!(*removed.lock().unwrap(), [3]);
        assert_eq!(r.failed, BTreeSet::from([(5, "removing dead")]));
        assert_eq!(r.refusing, BTreeSet::from([6]));
    }

    // req: RFT-004 (raft safety Q4: a voter that dies, returns and dies again
    // is reported again; while it stays dead, once)
    #[test]
    fn a_refusal_is_reported_again_after_a_tick_without() {
        let mut r = Reported::default();
        let mut tick = |refused: &[u64]| {
            let lines = r.refused_lines(refused.iter().map(|id| (*id, "removing")).collect());
            r.settle();
            lines.len()
        };
        let dead: [&[u64]; 6] = [&[7], &[7], &[7, 8], &[8], &[7, 8], &[7, 8]];
        assert_eq!(dead.map(&mut tick), [1, 0, 1, 0, 1, 0]);
    }

    // req: RFT-004 (a joint configuration is left behind once it is there on
    // two ticks in a row: a change under way ends its own at once)
    #[test]
    fn a_joint_configuration_is_left_behind_on_the_second_tick() {
        use kiyome_raft::openraft::CommittedLeaderId;
        let at = |index| Some(LogId::new(CommittedLeaderId::new(1, 1), index));
        let ticks = [None, None, at(4), at(6), at(6), None, at(6)];
        let mut r = Reported::default();
        let seen = ticks.map(|joint| r.left_behind(joint, &BTreeMap::new()));
        assert_eq!(seen, [false, false, false, false, true, false, false]);
    }

    // req: RFT-004 (a failure is reported again once it can be a new one: in
    // another term, for a server that was gone meanwhile, and for the next
    // joint configuration)
    #[test]
    fn a_settled_failure_is_reported_again() {
        use kiyome_raft::openraft::CommittedLeaderId;
        let fail = || Err(anyhow::anyhow!("no"));
        let mut r = knowing(7, "g.global");
        r.lead(Some(3));
        assert!(r.outcome(7, "adding", fail()).is_some());
        r.lead(Some(3));
        assert_eq!(r.outcome(7, "adding", fail()), None);
        r.lead(Some(5));
        assert!(r.outcome(7, "adding", fail()).is_some());

        // 7 is in gossip, 8 a member, 9 neither.
        let members = BTreeMap::from([(8, BasicNode::default())]);
        assert!(r.outcome(8, "removing", fail()).is_some());
        assert!(r.outcome(9, "removing", fail()).is_some());
        r.left_behind(None, &members);
        assert_eq!(r.failed, BTreeSet::from([(7, "adding"), (8, "removing")]));

        r.failed.clear();
        assert!(r.outcome(8, FINISHING, fail()).is_some());
        r.left_behind(Some(LogId::new(CommittedLeaderId::new(5, 1), 4)), &members);
        assert_eq!(r.outcome(8, FINISHING, fail()), None);
        r.left_behind(None, &members);
        assert!(r.outcome(8, FINISHING, fail()).is_some());
    }

    // req: RFT-004 (only a joint configuration that is committed can be left
    // behind)
    #[test]
    fn only_a_committed_joint_configuration_counts() {
        use kiyome_raft::openraft::{CommittedLeaderId, Membership, StoredMembership};
        let at = |index| Some(LogId::new(CommittedLeaderId::new(1, 1), index));
        let shown = |sets: &[&[u64]], applied| {
            let sets = sets.iter().map(|s| s.iter().copied().collect()).collect();
            let members = Membership::new(sets, ());
            let mut m = RaftMetrics::new_initial(1);
            m.membership_config = Arc::new(StoredMembership::new(at(4), members));
            m.last_applied = applied;
            joint(&m)
        };
        assert_eq!(shown(&[&[1], &[1, 2]], at(4)), at(4));
        assert_eq!(shown(&[&[1], &[1, 2]], at(3)), None);
        assert_eq!(shown(&[&[1, 2]], at(4)), None);
    }

    // req: RFT-004 (a server that cannot gossip its tags reports that once,
    // also while its other changes, as naming its group, succeed)
    #[test]
    fn a_failing_tag_is_reported_once() {
        let mut r = knowing(1, "a.global");
        let mut tick = || {
            let tags = r.outcome(1, "announcing", Err(anyhow::anyhow!("no")));
            assert_eq!(r.outcome(1, "naming the group of", Ok(())), None);
            tags
        };
        let line = "ronin agent: announcing Raft peer a.global failed: no";
        assert_eq!(tick().as_deref(), Some(line));
        assert_eq!([tick(), tick()], [None, None]);
    }

    // req: RFT-004 (a failed membership change is reported once per peer
    // and change, until it succeeds)
    #[test]
    fn a_failure_is_reported_once_per_peer() {
        let mut r = knowing(7, "g.global");
        let fail = || Err(anyhow::anyhow!("no"));
        let line = "ronin agent: adding Raft peer g.global failed: no";
        assert_eq!(r.outcome(7, "adding", fail()).as_deref(), Some(line));
        assert_eq!(r.outcome(7, "adding", fail()), None);
        assert!(r.outcome(8, "removing", fail()).is_some());
        assert_eq!(r.outcome(7, "adding", Ok(())), None);
        assert_eq!(r.outcome(7, "adding", fail()).as_deref(), Some(line));
        r.report(7, "adding", Ok(()));
        assert_eq!(r.failed, BTreeSet::from([(8, "removing")]));
    }
}
