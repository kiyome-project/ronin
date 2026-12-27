//! Which group a server belongs to: the group ID, joining and the waits
//! before a bootstrap (RFT-004, WIRE-005).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use kiyome_raft::log_store::RedbLogStore;
use kiyome_raft::network::StreamNetworkFactory;
use kiyome_raft::openraft::network::{RPCOption, RaftNetwork as _, RaftNetworkFactory as _};
use kiyome_raft::openraft::raft::{AppendEntriesRequest, AppendEntriesResponse, VoteRequest};
use kiyome_raft::openraft::storage::RaftLogStorage as _;
use kiyome_raft::openraft::{BasicNode, Vote};
use ronin::agent::{Agent, Ports};
use ronin_cli::AgentArgs;
use ronin_gossip::{ServerTags, raft_id};
use ronin_rpc::{Group, RpcConnector, group_id};
use ronin_server::raft::TypeConfig;
use tokio::sync::Notify;
use uuid::Uuid;

#[path = "support/cluster.rs"]
mod agents;
#[path = "support/pool.rs"]
mod pool;
mod support;

use agents::{
    args, config_ids, configure, failed, formed, ghost, gossip_status, has_job, json_at, quick,
    register, remove_peer, request, status, stop_all, three, uuid_of, uuids, voters,
};
use pool::{BB, node, raw_pool, rng, tags, uuid};
use support::{once_closed, own_ports};

// req: WIRE-005 (a same-region server without the ronin marker never
// enters the Raft membership)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_same_region_server_without_the_marker_is_not_added() {
    let (_dirs, agents) = three().await;
    let refs: Vec<&Agent> = agents.iter().collect();
    let leader = formed(&refs, 15).await;
    let nomad = raw_pool("nomad.global", tags(uuid(0), "global", None, 4647)).await;
    nomad
        .join(&[agents[leader].serf_addr().to_string()])
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let v = json_at(&agents[leader], "/v1/agent/members").await;
            let names = v["Members"].as_array().unwrap();
            if names.iter().any(|m| m["Name"] == "nomad.global") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the leader sees the Nomad server");
    // Three reconcile ticks.
    tokio::time::sleep(Duration::from_secs(3)).await;
    formed(&refs, 1).await;
    let config = json_at(&agents[leader], "/v1/operator/raft/configuration").await;
    assert_eq!(config["Servers"].as_array().unwrap().len(), 3, "{config}");
    nomad.shutdown().await;
    stop_all(agents).await;
}

/// `name`'s arguments for a group of its own (`-bootstrap-expect=1`).
fn lone(name: &str, dir: &std::path::Path, join: Option<SocketAddr>) -> AgentArgs {
    AgentArgs {
        bootstrap_expect: 1,
        ..args(name, dir, join)
    }
}

/// `name`'s arguments to join the group at `join`; it never bootstraps.
fn joiner(name: &str, dir: &std::path::Path, join: Option<SocketAddr>) -> AgentArgs {
    AgentArgs {
        bootstrap_expect: 0,
        ..args(name, dir, join)
    }
}

/// Waits up to 10 s until `agent` lists `name` in gossip with a
/// `ronin_group` tag.
async fn sees_grouped(agent: &Agent, name: &str) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let v = json_at(agent, "/v1/agent/members").await;
            let seen = v["Members"]
                .as_array()
                .unwrap()
                .iter()
                .any(|m| m["Name"] == name && m["Tags"]["ronin_group"].is_string());
            if seen {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{name} is seen with its group"));
}

// req: RFT-004, WIRE-005 (raft safety Q3: two single-server groups of one
// region, gossip-joined: neither adds the other, and both keep their own
// leader)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_group_in_the_region_is_not_added() {
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let a = Agent::start(&lone("a", dirs[0].path(), None), own_ports(), rng())
        .await
        .unwrap();
    let join = Some(a.serf_addr());
    let b = Agent::start(&lone("b", dirs[1].path(), join), own_ports(), rng())
        .await
        .unwrap();
    sees_grouped(&a, "b.global").await;
    sees_grouped(&b, "a.global").await;
    // Three reconcile ticks.
    tokio::time::sleep(Duration::from_secs(3)).await;
    for agent in [&a, &b] {
        formed(&[agent], 1).await;
        let config = json_at(agent, "/v1/operator/raft/configuration").await;
        assert_eq!(config["Servers"].as_array().unwrap().len(), 1, "{config}");
    }
    stop_all(vec![a, b]).await;
}

// req: RFT-002, RFT-004 (raft safety Q1: a group whose data directories
// hold no `raft-group`, as R2b left them, gets one ID on every server
// within 10 s)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_old_group_gets_an_id() {
    let (dirs, agents) = three().await;
    formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let files: Vec<_> = dirs
        .iter()
        .map(|d| d.path().join("server").join("raft-group"))
        .collect();
    let mut ports = Vec::new();
    for agent in agents {
        ports.push(Ports {
            rpc: agent.rpc_addr().port(),
            serf: agent.serf_addr().port(),
            http: 0,
        });
        agent.crash().await;
    }
    for file in &files {
        std::fs::remove_file(file).unwrap();
    }
    let mut agents = Vec::new();
    for (n, name) in ["a", "b", "c"].into_iter().enumerate() {
        let join = agents.first().map(Agent::serf_addr);
        let args = args(name, dirs[n].path(), join);
        agents.push(once_closed(|| Agent::start(&args, ports[n], rng())).await);
    }
    let stored = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let ids: Vec<_> = files
                .iter()
                .filter_map(|f| std::fs::read_to_string(f).ok())
                .collect();
            if ids.len() == 3 && ids.iter().all(|id| *id == ids[0]) {
                return ids[0].clone();
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("every server stores one group within 10 s");
    assert_eq!(stored.len(), 33, "{stored:?}");
    formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    // Each server gossips the group it took.
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let v = json_at(&agents[0], "/v1/agent/members").await;
            let tagged = v["Members"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|m| m["Tags"]["ronin_group"] == stored.trim())
                .count();
            if tagged == 3 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("every server gossips the group");
    stop_all(agents).await;
}

// req: RFT-002, RFT-004 (raft safety Q1: a server that lost its group file
// and comes back as the leader takes the ID its member gossips; it proposes
// no other)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_that_lost_its_group_takes_it_back() {
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let a = Agent::start(&lone("a", dirs[0].path(), None), own_ports(), rng())
        .await
        .unwrap();
    let joiner = |join| joiner("b", dirs[1].path(), join);
    let b = Agent::start(&joiner(Some(a.serf_addr())), own_ports(), rng())
        .await
        .unwrap();
    formed(&[&a, &b], 15).await;
    let raft = a.raft_log().raft().clone();
    raft.wait(Some(Duration::from_secs(15)))
        .metrics(
            |m| m.membership_config.membership().voter_ids().count() == 2,
            "b is a voter",
        )
        .await
        .unwrap();
    let file = dirs[0].path().join("server").join("raft-group");
    let ours = std::fs::read_to_string(&file).unwrap();
    let ports = [&a, &b].map(|agent| Ports {
        rpc: agent.rpc_addr().port(),
        serf: agent.serf_addr().port(),
        http: 0,
    });
    b.crash().await;
    // An entry only a holds: b cannot win the next election.
    let last = raft.metrics().borrow().last_log_index;
    let ignored = ronin_server::raft::Entry {
        kind: 200,
        ignore_unknown: true,
        now: 0,
        proposer: None,
        payload: Vec::new(),
    };
    let _uncommitted = raft.client_write_ff(ignored).await.unwrap();
    raft.wait(Some(Duration::from_secs(5)))
        .metrics(|m| m.last_log_index > last, "a appends alone")
        .await
        .unwrap();
    a.crash().await;
    std::fs::remove_file(&file).unwrap();
    let b = joiner(None);
    let b = once_closed(|| Agent::start(&b, ports[1], rng())).await;
    let a = args("a", dirs[0].path(), Some(b.serf_addr()));
    let a = once_closed(|| Agent::start(&a, ports[0], rng())).await;
    tokio::time::timeout(Duration::from_secs(15), async {
        while std::fs::read_to_string(&file).ok().as_ref() != Some(&ours) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("a stores the group it lost");
    assert_eq!(formed(&[&a, &b], 15).await, 0, "a leads");
    stop_all(vec![a, b]).await;
}

// req: RFT-002, RFT-004 (raft safety Q3: a leader without an ID that waits
// for a member gossip never shows neither adds an alive server of another
// group nor takes that group's ID; it still adds one without a Raft log)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_without_an_id_adds_no_grouped_server() {
    let dir = tempfile::tempdir().unwrap();
    let a = Agent::start(&lone("a", dir.path(), None), own_ports(), rng())
        .await
        .unwrap();
    // A member nobody sees in gossip.
    let raft = a.raft_log().raft().clone();
    raft.add_learner(77, node(1), false).await.unwrap();
    let ports = Ports {
        rpc: a.rpc_addr().port(),
        serf: a.serf_addr().port(),
        http: 0,
    };
    a.crash().await;
    std::fs::remove_file(dir.path().join("server").join("raft-group")).unwrap();
    let grouped = ServerTags {
        raft: true,
        group: Some(BB.into()),
        ..tags(uuid(9), "global", Some(1), 1)
    };
    let theirs = raw_pool("theirs.global", grouped).await;
    let args = lone("a", dir.path(), None);
    let a = once_closed(|| Agent::start(&args, ports, rng())).await;
    theirs.join(&[a.serf_addr().to_string()]).await.unwrap();
    sees_grouped(&a, "theirs.global").await;
    // Three ticks.
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(a.raft_log().group().hex(), None);
    // One that has no Raft log yet is added: the reconcile does run.
    let fresh = raw_pool("fresh.global", tags(uuid(8), "global", Some(1), 1)).await;
    fresh.join(&[a.serf_addr().to_string()]).await.unwrap();
    let raft = a.raft_log().raft().clone();
    let added = raft
        .wait(Some(Duration::from_secs(10)))
        .metrics(
            |m| m.membership_config.membership().get_node(&8).is_some(),
            "the fresh server is a member",
        )
        .await
        .unwrap();
    assert!(added.state.is_leader());
    let members = added.membership_config.membership().nodes();
    let ids: BTreeSet<u64> = members.map(|(id, _)| *id).collect();
    let me = Uuid::parse_str(&uuid_of(&a)).unwrap();
    assert_eq!(ids, BTreeSet::from([8, 77, raft_id(&me)]));
    assert_eq!(a.raft_log().group().hex(), None);
    fresh.shutdown().await;
    theirs.shutdown().await;
    a.stop().await.unwrap();
}

/// Two voters of a group without an ID, the leader first. It waits to name
/// the group for the learner 77, which gossip does not show (raft safety
/// Q1).
async fn unnamed_pair() -> ([tempfile::TempDir; 2], Agent, Agent) {
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let mut a = Agent::start(&lone("a", dirs[0].path(), None), own_ports(), rng())
        .await
        .unwrap();
    let b = joiner("b", dirs[1].path(), Some(a.serf_addr()));
    let mut b = Agent::start(&b, own_ports(), rng()).await.unwrap();
    formed(&[&a, &b], 15).await;
    // A learner added between the two steps of b's promotion would leave its
    // joint configuration behind, which the leader finishes later on.
    voters(&a, 2).await;
    let raft = a.raft_log().raft().clone();
    // Refused until the end of the promotion is committed.
    tokio::time::timeout(Duration::from_secs(5), async {
        while raft.add_learner(77, node(1), false).await.is_err() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("77 is a learner");
    let last = raft.metrics().borrow().last_log_index;
    let held = b.raft_log().raft().clone();
    held.wait(Some(Duration::from_secs(5)))
        .metrics(|m| m.last_log_index >= last, "b holds the learner")
        .await
        .unwrap();
    let ports = [&a, &b].map(|agent| Ports {
        rpc: agent.rpc_addr().port(),
        serf: agent.serf_addr().port(),
        http: 0,
    });
    a.crash().await;
    b.crash().await;
    for dir in &dirs {
        std::fs::remove_file(dir.path().join("server").join("raft-group")).unwrap();
    }
    let args = lone("a", dirs[0].path(), None);
    a = once_closed(|| Agent::start(&args, ports[0], rng())).await;
    let args = joiner("b", dirs[1].path(), Some(a.serf_addr()));
    b = once_closed(|| Agent::start(&args, ports[1], rng())).await;
    if formed(&[&a, &b], 15).await == 0 {
        (dirs, a, b)
    } else {
        (dirs, b, a)
    }
}

/// Two voters, `a` leading and `b`, where `b` joined with the autopilot
/// configuration `config`.
async fn pair(config: &str) -> ([tempfile::TempDir; 2], Agent, Agent) {
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let a = Agent::start(&lone("a", dirs[0].path(), None), own_ports(), rng())
        .await
        .unwrap();
    configure(&a, config).await;
    let b = joiner("b", dirs[1].path(), Some(a.serf_addr()));
    let b = Agent::start(&b, own_ports(), rng()).await.unwrap();
    voters(&a, 2).await;
    (dirs, a, b)
}

// req: RFT-004 (raft safety Q4: only Raft contact decides whether a change
// can commit: with LastContactThreshold 0 no other server is healthy, and
// the second voter is promoted all the same)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_threshold_of_zero_blocks_no_change() {
    let (_dirs, a, b) = pair(&quick(true, 0).replace("200ms", "0s")).await;
    stop_all(vec![a, b]).await;
}

// req: RFT-004 (raft safety Q4: of two voters one leaves gracefully: it
// still answers Raft while it leaves, so the survivor removes it, leads
// alone and commits a write)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leaving_voter_of_two_is_removed() {
    let (_dirs, a, b) = pair(&quick(true, 0)).await;
    b.stop().await.unwrap();
    voters(&a, 1).await;
    tokio::time::timeout(Duration::from_secs(5), register(&a, "alone"))
        .await
        .expect("the survivor commits alone");
    has_job(&a, "alone", 5).await;
    a.stop().await.unwrap();
}

// req: RFT-004, ARC-1 (request limits plan, Task 2: of two voters the one that
// does not lead halts: it leaves gossip before its Raft ends, so the leader
// removes it and goes on alone)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_halted_voter_of_two_is_removed() {
    let (_dirs, a, b) = pair(&quick(true, 0)).await;
    b.raft_log().halt("boom");
    let ended = ronin::agent::serve_until(
        b,
        Box::pin(std::future::pending()),
        Box::pin(std::future::pending()),
    );
    assert_eq!(ended.await, 1);
    voters(&a, 1).await;
    tokio::time::timeout(Duration::from_secs(5), register(&a, "alone"))
        .await
        .expect("the survivor commits alone");
    has_job(&a, "alone", 5).await;
    a.stop().await.unwrap();
}

// req: RFT-004 (raft safety Q4: of two voters one crashed and was forced to
// leave, so it does not answer Raft: its removal could never commit, so none
// starts, and the leader's loop goes on: it announces a group ID it learns
// afterwards)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_left_voter_of_two_starts_no_change() {
    let (_dirs, leader, follower) = unnamed_pair().await;
    let gone = uuid_of(&follower);
    let membership = || {
        let metrics = leader.raft_log().raft().metrics().borrow().clone();
        *metrics.membership_config.log_id()
    };
    let before = membership();
    let name = json_at(&follower, "/v1/agent/self").await["member"]["Name"].clone();
    follower.crash().await;
    failed(&leader, &gone, 15).await;
    let path = format!("/v1/agent/force-leave?node={}", name.as_str().unwrap());
    let r = request(leader.http_addr, "PUT", &path, "").await;
    assert_eq!(status(&r), 200, "{r}");
    tokio::time::timeout(Duration::from_secs(10), async {
        while gossip_status(&leader, &gone).await != "left" {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the follower left");
    // Three ticks.
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(leader.raft_log().join_group([0xaa; 16]));
    let me = json_at(&leader, "/v1/agent/self").await["member"]["Name"].clone();
    sees_grouped(&leader, me.as_str().unwrap()).await;
    assert_eq!(membership(), before, "no change started");
    leader.stop().await.unwrap();
}

// req: RFT-002, RFT-004 (raft safety Q5: a leader without a quorum queues
// one group entry, and no other while that one is uncommitted)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_without_quorum_queues_one_group_entry() {
    let (_dirs, leader, follower) = unnamed_pair().await;
    follower.crash().await;
    let raft = leader.raft_log().raft().clone();
    let before = raft.metrics().borrow().last_log_index.unwrap();
    // The learner shows up without an ID: nothing holds the naming back.
    let late = raw_pool("late.global", tags(uuid(77), "global", Some(1), 1)).await;
    late.join(&[leader.serf_addr().to_string()]).await.unwrap();
    raft.wait(Some(Duration::from_secs(10)))
        .metrics(|m| m.last_log_index > Some(before), "an entry is proposed")
        .await
        .unwrap();
    // Longer than the leader waits for it to commit.
    tokio::time::sleep(Duration::from_secs(13)).await;
    let metrics = raft.metrics().borrow().clone();
    assert!(metrics.state.is_leader());
    assert_eq!(metrics.last_log_index, Some(before + 1));
    assert_eq!(leader.raft_log().group().hex(), None);
    late.shutdown().await;
    leader.stop().await.unwrap();
}

// req: RFT-004 (a ronin server whose RPC port does not answer never
// becomes a voter: the leader adds it as a learner once, never promotes it
// and never adds it again, and the group goes on committing)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unreachable_ronin_server_is_not_made_a_voter() {
    let (_dirs, agents) = three().await;
    let refs: Vec<&Agent> = agents.iter().collect();
    let leader = formed(&refs, 15).await;
    let id = Uuid::new_v4();
    let ghost = ghost(&agents, leader, id).await;
    let learner = serde_json::json!(id.to_string());
    // The learner is not added again: each re-add would write a membership
    // entry and restart every replication stream. Longer than the leader
    // once waited for a learner to catch up (10 s) before trying again.
    let membership = || {
        agents[leader]
            .raft_log()
            .raft()
            .metrics()
            .borrow()
            .membership_config
            .log_id()
            .to_owned()
    };
    let before = membership();
    tokio::time::sleep(Duration::from_secs(13)).await;
    assert_eq!(membership(), before, "the membership did not change");
    let config = json_at(&agents[leader], "/v1/operator/raft/configuration").await;
    let ghost_server = config["Servers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["ID"] == learner)
        .unwrap()
        .clone();
    assert_eq!(ghost_server["Voter"], false, "{config}");
    formed(&refs, 1).await;
    register(&agents[leader], "still-committing").await;
    ghost.shutdown().await;
    stop_all(agents).await;
}

// req: RFT-004, WIRE-005 (raft hardening Q6: a founder that the vote of a
// group's leader reaches at the last moment, while openraft still stores it,
// starts none. That group takes it in, without a restart)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_founder_joins_the_group_that_reached_it() {
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let a = Agent::start(&lone("a", dirs[0].path(), None), own_ports(), rng())
        .await
        .unwrap();
    let founder = joiner("f", dirs[1].path(), None);
    let founder = Agent::start(&founder, own_ports(), rng()).await.unwrap();
    let (log, theirs) = (founder.raft_log(), a.raft_log());
    let raft = log.raft();
    let members = [(log.node(), BasicNode::new(founder.rpc_addr()))];

    // openraft's core takes what waits for it in order, and shows the vote in
    // the metrics only once nothing waits.
    let (go, held) = std::sync::mpsc::channel::<()>();
    raft.external_request(move |_| {
        let _ = held.recv_timeout(Duration::from_secs(10));
    });
    let founding = log.found().unwrap().initialize(members.into());
    let mut founding = std::pin::pin!(founding);
    let term = theirs.raft().metrics().borrow().current_term;
    let vote = VoteRequest::new(Vote::new(term, theirs.node()), None);
    let mut voted = std::pin::pin!(raft.vote(vote));
    tokio::select! {
        biased;
        r = &mut founding => panic!("{r:?}"),
        r = &mut voted => panic!("{r:?}"),
        () = std::future::ready(()) => {}
    }
    let group = log.group().clone();
    raft.external_request(move |_| {
        let since = Instant::now();
        while group.get().is_none() && since.elapsed() < Duration::from_secs(10) {
            std::thread::yield_now();
        }
    });
    go.send(()).unwrap();
    let why = founding.await.unwrap_err();
    assert!(why.starts_with("not allowed to initialize"), "{why}");
    assert!(voted.await.unwrap().vote_granted);

    let join = vec![a.serf_addr().to_string()];
    founder.membership().join(join).await.unwrap();
    formed(&[&a, &founder], 15).await;
    voters(&a, 2).await;
    assert_eq!(log.group().hex(), theirs.group().hex());
    stop_all(vec![a, founder]).await;
}

/// Leads another group, in the term `term` first: sends the server `target` at
/// `addr` a heartbeat every 90 ms. One that is told of a higher vote stops for
/// as long as an election takes at least, then leads in the term after that.
/// `heard` is notified of each heartbeat that was accepted.
async fn stray_leader((addr, target): (String, u64), mut term: u64, heard: Arc<Notify>) {
    let group = Group::default();
    assert!(group.set(group_id(BB).unwrap()));
    let connector = RpcConnector::default().with_group(group);
    let mut client = StreamNetworkFactory::<TypeConfig, _>::new(connector)
        .new_client(target, &BasicNode::new(addr))
        .await;
    loop {
        // The highest node ID: of two leaders in one term this one counts more.
        let heartbeat = AppendEntriesRequest {
            vote: Vote::new_committed(term, u64::MAX),
            prev_log_id: None,
            entries: Vec::new(),
            leader_commit: None,
        };
        let option = RPCOption::new(Duration::from_secs(1));
        match client.append_entries(heartbeat, option).await {
            Ok(AppendEntriesResponse::HigherVote(vote)) => {
                tokio::time::sleep(Duration::from_millis(500)).await;
                term = vote.leader_id.term + 1;
            }
            Ok(_) => heard.notify_one(),
            // Refused: the server is of another group by now.
            Err(_) => {}
        }
        tokio::time::sleep(Duration::from_millis(90)).await;
    }
}

// req: RFT-004 (raft liveness Q6: a fresh server that hears the leader of
// another group first answers ours with that one's higher vote: it steps down
// once. Then the server is of our group, and the other leader, which goes on
// calling, costs nothing more)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_joiner_wanted_by_two_groups_costs_one_election() {
    let (_dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let term = |agent: &Agent| agent.raft_log().raft().metrics().borrow().current_term;
    let before = term(&agents[leader]);
    let ours = agents[leader].raft_log().group().hex();
    let dir = tempfile::tempdir().unwrap();
    let fresh = Agent::start(&joiner("d", dir.path(), None), own_ports(), rng())
        .await
        .unwrap();
    let id = raft_id(&Uuid::parse_str(&uuid_of(&fresh)).unwrap());
    let heard = Arc::new(Notify::new());
    let target = (fresh.rpc_addr().to_string(), id);
    let stray = tokio::spawn(stray_leader(target, before, Arc::clone(&heard)));
    tokio::time::timeout(Duration::from_secs(10), heard.notified())
        .await
        .expect("the fresh server hears the other leader");
    assert_eq!(fresh.raft_log().group().hex(), None);

    let join = vec![agents[leader].serf_addr().to_string()];
    fresh.membership().join(join).await.unwrap();
    agents.push(fresh);
    formed(&agents.iter().collect::<Vec<_>>(), 30).await;
    // Longer than any wait before a further election.
    tokio::time::sleep(Duration::from_secs(4)).await;
    formed(&agents.iter().collect::<Vec<_>>(), 1).await;
    assert_eq!(agents[3].raft_log().group().hex(), ours);
    // About 0.6 s of slack: from the moment the other leader is told of our
    // vote until it leads in a higher term, the fresh server must learn our
    // group. A machine that stalls for longer costs one more term.
    let terms: Vec<u64> = agents.iter().map(term).collect();
    assert!(
        terms.iter().all(|t| *t <= before + 1),
        "{before}: {terms:?}"
    );
    assert!(!stray.is_finished());
    stray.abort();
    stop_all(agents).await;
}

/// Waits up to 10 s until `agent` lists every one of `names` with the tag
/// `ronin_raft=1`.
async fn announced(agent: &Agent, names: &[&str]) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let v = json_at(agent, "/v1/agent/members").await;
            let marked = v["Members"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|m| m["Tags"]["ronin_raft"] == "1")
                .filter_map(|m| m["Name"].as_str())
                .filter(|n| names.contains(n))
                .count();
            if marked == names.len() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the group announces itself in its tags");
}

// req: RFT-004 (a server started later with the same -bootstrap-expect and
// the lowest Raft ID joins the formed group; it never starts a second one)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_server_with_bootstrap_expect_joins_instead_of_bootstrapping() {
    let (_dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    announced(&agents[0], &["a.global", "b.global", "c.global"]).await;
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("server")).unwrap();
    let lowest = Uuid::from_u64_pair(1, 1);
    std::fs::write(dir.path().join("server/node-id"), lowest.to_string()).unwrap();
    let late = Agent::start(
        &args("d", dir.path(), Some(agents[leader].serf_addr())),
        own_ports(),
        rng(),
    )
    .await
    .unwrap();
    // Its Raft never campaigns: one that initialized a group of its own would.
    let campaigned = campaigns(&late);
    agents.push(late);
    formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    assert!(!campaigned.is_finished(), "{:?}", campaigned.await);
    campaigned.abort();
    announced(&agents[leader], &["d.global"]).await;
    stop_all(agents).await;
}

/// Starts `campaigned`: completes with the state once `agent`'s Raft is a
/// candidate or leader.
fn campaigns(agent: &Agent) -> tokio::task::JoinHandle<kiyome_raft::openraft::ServerState> {
    use kiyome_raft::openraft::ServerState;
    let mut metrics = agent.raft_log().raft().metrics();
    tokio::spawn(async move {
        loop {
            let state = metrics.borrow_and_update().state;
            if matches!(state, ServerState::Candidate | ServerState::Leader) {
                return state;
            }
            if metrics.changed().await.is_err() {
                return state;
            }
        }
    })
}

// req: RFT-004 (gossip shows for some seconds a group's servers as they were
// before it formed: a new one with the lowest Raft ID that counts enough of
// them asks first, starts no second group, and is added to theirs)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_that_gossip_does_not_show_yet_is_not_doubled() {
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let a = Agent::start(&lone("a", dirs[0].path(), None), own_ports(), rng())
        .await
        .unwrap();
    let id = uuid_of(&a).parse().unwrap();
    let before = tags(id, "global", Some(1), a.rpc_addr().port());
    let before = raw_pool("before.global", before).await;
    std::fs::create_dir_all(dirs[1].path().join("server")).unwrap();
    let node_id = dirs[1].path().join("server/node-id");
    std::fs::write(node_id, uuid(1).to_string()).unwrap();
    let late = AgentArgs {
        bootstrap_expect: 2,
        ..args("late", dirs[1].path(), Some(before.local_addr()))
    };
    let late = Agent::start(&late, own_ports(), rng()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while gossip_status(&late, &id.to_string()).await != "alive" {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("it counts two servers");
    // Three ticks with two candidates, itself the lowest.
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(!late.raft_log().raft().is_initialized().await.unwrap());
    before.shutdown().await;
    a.membership()
        .join(vec![late.serf_addr().to_string()])
        .await
        .unwrap();
    formed(&[&a, &late], 15).await;
    stop_all(vec![late, a]).await;
}

// req: RFT-004 (a server with the lowest Raft ID that sees a formed group,
// whose leader has not added it yet, waits instead of bootstrapping)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_seeing_a_formed_group_waits_to_be_added() {
    // A formed group that adds nobody: marked members whose RPC ports are
    // closed.
    let mut group = Vec::new();
    for n in 2..5 {
        let marked = ServerTags {
            raft: true,
            ..tags(Uuid::from_u64_pair(n, 1), "global", Some(1), 1)
        };
        group.push(raw_pool(&format!("g{n}.global"), marked).await);
    }
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("server")).unwrap();
    let lowest = Uuid::from_u64_pair(1, 1);
    std::fs::write(dir.path().join("server/node-id"), lowest.to_string()).unwrap();
    let join = Some(group[0].local_addr());
    for g in &group[1..] {
        g.join(&[group[0].local_addr().to_string()]).await.unwrap();
    }
    let late = Agent::start(&args("d", dir.path(), join), own_ports(), rng())
        .await
        .unwrap();
    let campaigned = campaigns(&late);
    tokio::time::timeout(Duration::from_secs(10), async {
        while json_at(&late, "/v1/agent/members").await["Members"]
            .as_array()
            .unwrap()
            .len()
            < 4
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("it sees the group");
    // Three ticks with four candidates, itself the lowest.
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(!campaigned.is_finished(), "{:?}", campaigned.await);
    campaigned.abort();
    assert!(!late.raft_log().raft().is_initialized().await.unwrap());
    late.stop().await.unwrap();
    for g in group {
        g.shutdown().await;
    }
}

// req: RFT-004, RFT-002 (raft safety Q3: a new server that stops during its
// first snapshot and is removed meanwhile has a vote but no membership: back
// again it still looks like a fresh server, and the leader adds it)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_that_never_got_its_first_snapshot_is_added_again() {
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let a = Agent::start(&lone("a", dirs[0].path(), None), own_ports(), rng())
        .await
        .unwrap();
    register(&a, "snapped").await;
    // The log no longer holds the membership.
    let raft = a.raft_log().raft().clone();
    raft.trigger().snapshot().await.unwrap();
    let wait = raft.wait(Some(Duration::from_secs(10)));
    let m = wait.metrics(|m| m.snapshot.is_some(), "a snapshot").await;
    let upto = m.unwrap().snapshot.unwrap().index;
    raft.trigger().purge_log(upto).await.unwrap();
    let wait = raft.wait(Some(Duration::from_secs(10)));
    wait.metrics(|m| m.purged.is_some(), "a purged log")
        .await
        .unwrap();
    let alone = joiner("b", dirs[1].path(), None);
    let ports = own_ports();
    let b = Agent::start(&alone, ports, rng()).await.unwrap();
    // No snapshot can be stored, so the first one stops b's Raft.
    let snapshots = dirs[1].path().join("server/snapshots");
    std::fs::remove_dir_all(&snapshots).unwrap();
    std::fs::write(&snapshots, b"x").unwrap();
    let join = vec![a.serf_addr().to_string()];
    b.membership().join(join).await.unwrap();
    tokio::time::timeout(Duration::from_secs(15), b.halted())
        .await
        .expect("the snapshot reaches b");
    let id = uuid_of(&b);
    b.crash().await;
    std::fs::remove_file(&snapshots).unwrap();
    failed(&a, &id, 15).await;
    // The leader's cleanup may be faster.
    let _ = remove_peer(&a, &id).await;
    assert_eq!(config_ids(&a).await, uuids(&[&a]));
    let args = joiner("b", dirs[1].path(), Some(a.serf_addr()));
    // Gossip takes the crashed member back at its serf address.
    let b = once_closed(|| Agent::start(&args, ports, rng())).await;
    assert!(b.raft_log().raft().is_initialized().await.unwrap());
    formed(&[&a, &b], 30).await;
    has_job(&b, "snapped", 5).await;
    stop_all(vec![b, a]).await;
}

// req: RFT-004 (raft safety Q3: a server with a vote and no membership, left
// from a first snapshot that never ended, starts no group of its own though
// it is the lowest of enough candidates, gossips no `ronin_raft`, and joins
// the group that comes along)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_with_only_a_vote_waits_to_be_added() {
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let server = dirs[1].path().join("server");
    std::fs::create_dir_all(&server).unwrap();
    std::fs::write(server.join("node-id"), uuid(1).to_string()).unwrap();
    let mut store = RedbLogStore::<TypeConfig>::open(server.join("raft.db")).unwrap();
    store.save_vote(&Vote::new_committed(1, 9)).await.unwrap();
    drop(store);
    let voted = AgentArgs {
        bootstrap_expect: 2,
        ..args("b", dirs[1].path(), None)
    };
    let b = once_closed(|| Agent::start(&voted, own_ports(), rng())).await;
    let other = raw_pool("other.global", tags(uuid(9), "global", Some(1), 1)).await;
    other.join(&[b.serf_addr().to_string()]).await.unwrap();
    // Three ticks with two candidates, itself the lowest.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let members = json_at(&b, "/v1/agent/members").await;
    let members = members["Members"].as_array().unwrap();
    assert_eq!(members.len(), 2, "{members:?}");
    for m in members {
        assert!(m["Tags"]["ronin_raft"].is_null(), "{m}");
    }
    let metrics = b.raft_log().raft().metrics().borrow().clone();
    assert_eq!(metrics.membership_config.membership().nodes().count(), 0);
    other.shutdown().await;
    let a = lone("a", dirs[0].path(), Some(b.serf_addr()));
    let a = Agent::start(&a, own_ports(), rng()).await.unwrap();
    formed(&[&a, &b], 15).await;
    stop_all(vec![b, a]).await;
}
