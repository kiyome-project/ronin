//! Operating a group: forwarding to the leader, remove-peer, leadership
//! transfer and autopilot (RFT-004, WIRE-005).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use kiyome_raft::openraft::ChangeMembers;
use kiyome_rpc::{CallError, Pool, TokioNet};
use ronin::agent::{Agent, Ports};
use ronin_cli::AgentArgs;
use ronin_fsm::archive::{Configuration, SnapshotMeta, read_archive};
use ronin_gossip::{ServerPool, raft_id};
use ronin_rpc::{HttpRequest, HttpResponse, MAX_VALUE, METHOD_HTTP, SESSION_BYTE, pool_config};
use ronin_server::log::Log as _;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpSocket, TcpStream};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[path = "support/cluster.rs"]
mod agents;
#[path = "../../ronin-server/tests/support/own_process.rs"]
mod own_process;
#[path = "support/pool.rs"]
mod pool;
mod support;

use agents::{
    args, body, config_ids, configure, crash_a_follower, failed, follower, formed, ghost,
    gossip_status, has_job, header, json_at, peer_rows, polled, quick, register, register_body,
    remove_peer, request, request_with, status, stop_all, three, uuid_of, uuids, view, voters,
};
use own_process::stderr_of;
use pool::{env, raw_pool, rng, tags};
use support::{once_closed, own_ports};

// req: RFT-004 (a server that leaves gracefully is removed from Raft)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_left_server_is_removed_from_raft() {
    let (_dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let leader_rpc = agents[leader].rpc_addr();
    agents.remove(follower(leader)).stop().await.unwrap();
    let leader = agents
        .iter()
        .position(|a| a.rpc_addr() == leader_rpc)
        .unwrap();
    let mut want: Vec<String> = agents.iter().map(|a| a.rpc_addr().to_string()).collect();
    want.sort();
    tokio::time::timeout(Duration::from_secs(10), async {
        while view(&agents[leader]).await.1 != want {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the leader lists two peers within 10 s");
    stop_all(agents).await;
}

/// Takes every connection that the RPC listener at `addr` has for strangers:
/// 256 from each of four addresses, each a session.
async fn strangers(addr: SocketAddr) -> Vec<TcpStream> {
    let mut held = Vec::new();
    for from in 2..=5 {
        for _ in 0..256 {
            let socket = TcpSocket::new_v4().unwrap();
            socket.bind(([127, 0, 0, from], 0).into()).unwrap();
            let mut stream = socket.connect(addr).await.unwrap();
            stream.write_all(&[SESSION_BYTE]).await.unwrap();
            held.push(stream);
        }
    }
    held
}

/// Whether the RPC listener at `addr` closes a connection of `from` at once.
async fn closes(addr: SocketAddr, from: [u8; 4]) -> bool {
    let socket = TcpSocket::new_v4().unwrap();
    socket.bind((from, 0).into()).unwrap();
    let mut stream = socket.connect(addr).await.unwrap();
    let read = stream.read_u8();
    tokio::time::timeout(Duration::from_millis(500), read)
        .await
        .is_ok()
}

// req: RFT-002, WIRE-005 (request limits, Task 5: strangers that hold every
// connection of the RPC port keep no server from its group: the leader stays,
// and writes go on)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strangers_do_not_part_a_group() {
    // Both ends of 3072 connections, and what the servers have.
    let limits = std::fs::read_to_string("/proc/self/limits").unwrap();
    let files = limits.lines().find(|l| l.starts_with("Max open files"));
    let files = files.and_then(|l| l.split_whitespace().nth(3)).unwrap();
    assert!(
        files.parse().unwrap_or(u64::MAX) >= 6500,
        "this test opens 6200 files, and the limit is {files}: raise it with `ulimit -n 6500`"
    );
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    voters(&agents[leader], 3).await;
    let term = |agent: &Agent| agent.raft_log().raft().metrics().borrow().current_term;
    let before = term(&agents[leader]);
    let mut held = Vec::new();
    for agent in &agents {
        held.push(strangers(agent.rpc_addr()).await);
        assert!(closes(agent.rpc_addr(), [127, 0, 0, 6]).await, "it is full");
    }
    // A follower calls an election after 1 s at most, and again and again when
    // it is cut off. A machine that stalls once costs one, two if the votes
    // split.
    tokio::time::sleep(Duration::from_secs(8)).await;
    let terms: Vec<u64> = agents.iter().map(term).collect();
    assert!(terms.iter().all(|t| *t <= before + 2), "{before} {terms:?}");
    register(&agents[leader], "beside-strangers").await;
    for agent in &agents {
        has_job(agent, "beside-strangers", 5).await;
    }
    drop(held);
    stop_all(agents).await;
}

// req: RFT-004 (a membership change that stopped after its first step leaves a
// joint configuration, as one whose leader died there: the leader ends it)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_abandoned_change_is_finished() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let raft = agents[leader].raft_log().raft().clone();
    let out = Uuid::parse_str(&uuid_of(&agents[follower(leader)])).unwrap();
    let gone = ChangeMembers::RemoveVoters(BTreeSet::from([raft_id(&out)]));
    // Polled once: openraft gets the first step, and never the second.
    let change = raft.change_membership(gone, false);
    let polled = tokio::time::timeout(Duration::ZERO, change).await;
    assert!(polled.is_err(), "{polled:?}");
    let joint = raft.wait(Some(Duration::from_secs(5)));
    joint
        .metrics(
            |m| m.membership_config.membership().get_joint_config().len() == 2,
            "the joint configuration",
        )
        .await
        .unwrap();
    voters(&agents[leader], 2).await;
    stop_all(agents).await;
}

// req: RFT-004 (operator raft list-peers names every server by its agent
// UUID and its `<node>.<region>`, on every server)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn list_peers_shows_every_servers_uuid_and_name() {
    let (_dirs, agents) = three().await;
    formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let mut want = Vec::new();
    for agent in &agents {
        let me = json_at(agent, "/v1/agent/self").await;
        let id = me["member"]["Tags"]["id"].as_str().unwrap().to_owned();
        want.push((id, me["member"]["Name"].as_str().unwrap().to_owned()));
    }
    want.sort();
    let mut names: Vec<&str> = want.iter().map(|(_, n)| n.as_str()).collect();
    names.sort_unstable();
    assert_eq!(names, ["a.global", "b.global", "c.global"]);
    // Gossip may tell a follower of the others a moment after the group formed.
    let shown = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let mut all = true;
            for agent in &agents {
                all &= peer_rows(agent).await == want;
            }
            if all {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    if shown.is_err() {
        let mut views = Vec::new();
        for agent in &agents {
            views.push(peer_rows(agent).await);
        }
        panic!("want {want:?} on every server, got {views:?}");
    }
    stop_all(agents).await;
}

// req: WIRE-004 (a write on a follower is forwarded to the leader, which
// commits it: the answer carries the leader's index, every server has it)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_on_a_follower_reaches_the_leader() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let f = follower(leader);
    let r = request(
        agents[f].http_addr,
        "PUT",
        "/v1/jobs",
        &register_body("forwarded"),
    )
    .await;
    assert_eq!(status(&r), 200, "{r}");
    let index: u64 = header(&r, "x-nomad-index").parse().unwrap();
    // Not openraft's metrics: they follow the state a moment later.
    let leaders = agents[leader].log().reader().snapshot().index();
    assert!(index > 0 && index <= leaders, "{r}");
    for agent in &agents {
        has_job(agent, "forwarded", 5).await;
    }
    stop_all(agents).await;
}

// req: WIRE-004 (a consistent read on a follower is answered by the
// leader: a job just registered there reads at once, at the leader's index)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_consistent_read_on_a_follower_is_answered_by_the_leader() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let f = follower(leader);
    register(&agents[leader], "read-through").await;
    // The scheduler goes on writing: the leader's index before and after.
    let path = "/v1/job/read-through";
    let index = |r: &str| -> u64 { header(r, "x-nomad-index").parse().unwrap() };
    let before = index(&request(agents[leader].http_addr, "GET", path, "").await);
    let r = request(agents[f].http_addr, "GET", path, "").await;
    assert_eq!(status(&r), 200, "{r}");
    let after = index(&request(agents[leader].http_addr, "GET", path, "").await);
    assert!(
        (before..=after).contains(&index(&r)),
        "{before} {r} {after}"
    );
    stop_all(agents).await;
}

// req: WIRE-004 (a client's `X-Ronin-Forwarded` header is no mark: a
// follower forwards the write, and the leader applies it)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_cannot_forge_the_forwarded_mark() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let r = request_with(
        agents[follower(leader)].http_addr,
        "PUT",
        "/v1/jobs",
        "X-Ronin-Forwarded: 1\r\n",
        &register_body("forged"),
    )
    .await;
    assert_eq!(status(&r), 200, "{r}");
    let r = request(agents[leader].http_addr, "GET", "/v1/job/forged", "").await;
    assert_eq!(status(&r), 200, "{r}");
    stop_all(agents).await;
}

// req: API-003, WIRE-004 (a follower's stale read carries the milliseconds
// since the leader last contacted it, its agent/self the same as a Go
// duration; a forwarded or leader-served read carries 0)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_reports_its_last_contact() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let f = follower(leader);
    let contact = |r: &str| -> u64 { header(r, "x-nomad-lastcontact").parse().unwrap() };
    let r = request(agents[f].http_addr, "GET", "/v1/jobs?stale", "").await;
    assert!(contact(&r) < 1000, "{r}");
    let r = request(agents[f].http_addr, "GET", "/v1/jobs", "").await;
    assert_eq!(contact(&r), 0, "{r}");
    let r = request(agents[leader].http_addr, "GET", "/v1/jobs?stale", "").await;
    assert_eq!(contact(&r), 0, "{r}");
    let me = json_at(&agents[f], "/v1/agent/self").await;
    let text = me["stats"]["raft"]["last_contact"].as_str().unwrap();
    // Some time always passed since the last contact: never the leader's `0`.
    assert_ne!(text, "0");
    assert!(
        ronin_structs::duration::parse_go(text).is_some_and(|d| d < Duration::from_secs(1)),
        "{text}"
    );
    stop_all(agents).await;
}

// req: WIRE-004 (the agent routes answer locally: a follower's agent/self
// is its own)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agent_routes_are_never_forwarded() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let f = follower(leader);
    let me = json_at(&agents[f], "/v1/agent/self").await;
    let own = ronin::agent::read_or_create_node_id(agents[f].data_dir()).unwrap();
    assert_eq!(me["member"]["Tags"]["id"], own.to_string());
    stop_all(agents).await;
}

// req: WIRE-004 (the RPC session refuses a method it does not serve and a
// forwarded request that is none, and reads requests up to 16 MiB)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unknown_rpc_method_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let one = AgentArgs {
        bootstrap_expect: 1,
        ..args("one", dir.path(), None)
    };
    let agent = Agent::start(&one, own_ports(), rng()).await.unwrap();
    let pool = Pool::new(TokioNet, pool_config(Duration::from_secs(30)));
    let addr = agent.rpc_addr().to_string();
    let refused = pool.call(&addr, "Ronin.Nope", &[0xc0]).await.unwrap_err();
    assert_eq!(refused.to_string(), "unknown method Ronin.Nope");
    let garbled = pool.call(&addr, METHOD_HTTP, &[0xc0]).await.unwrap_err();
    assert!(matches!(garbled, CallError::Remote(_)), "{garbled}");
    let req = HttpRequest {
        method: "GET".into(),
        path_and_query: "/v1/jobs".into(),
        leader: agent.raft_log().node(),
        ..HttpRequest::default()
    };
    let reply = pool
        .call(&addr, METHOD_HTTP, &ronin_rpc::encode(&req).unwrap())
        .await
        .unwrap();
    let answer: HttpResponse = ronin_rpc::decode(&reply).unwrap();
    assert_eq!(answer.status, 200);
    assert_eq!(answer.body, b"[]");
    // The session reads requests above kiyome-rpc's 4 MiB default.
    let large = HttpRequest {
        method: "PUT".into(),
        path_and_query: "/v1/jobs".into(),
        body: vec![b' '; 5 << 20],
        leader: agent.raft_log().node(),
        ..HttpRequest::default()
    };
    let reply = pool
        .call(&addr, METHOD_HTTP, &ronin_rpc::encode(&large).unwrap())
        .await
        .unwrap();
    let answer: HttpResponse = ronin_rpc::decode(&reply).unwrap();
    // Answered: the routes refuse a body over their own limit.
    assert_eq!(answer.status, 413, "{answer:?}");
    agent.stop().await.unwrap();
}

/// Asserts for `secs` that every one of `agents` keeps exactly `want` in
/// its Raft configuration.
async fn kept_out(agents: &[&Agent], want: &[String], secs: u64) {
    let until = tokio::time::Instant::now() + Duration::from_secs(secs);
    while tokio::time::Instant::now() < until {
        for agent in agents {
            assert_eq!(config_ids(agent).await, want, "{}", agent.rpc_addr());
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

// req: RFT-004 (remove-peer of a follower answers 200 with an empty body;
// the configuration lists two, and the removed server stays out for 30 s
// although it is alive in gossip)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remove_peer_takes_a_follower_out() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let f = follower(leader);
    let gone = uuid_of(&agents[f]);
    let path = format!("/v1/operator/raft/peer?id={gone}");
    let r = request(agents[leader].http_addr, "DELETE", &path, "").await;
    assert_eq!(status(&r), 200, "{r}");
    assert_eq!(body(&r), "", "{r}");
    let rest: Vec<&Agent> = (0..3).filter(|i| *i != f).map(|i| &agents[i]).collect();
    let want = uuids(&rest);
    // Every remaining server applies the change.
    tokio::time::timeout(Duration::from_secs(5), async {
        for agent in &rest {
            while config_ids(agent).await != want {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    })
    .await
    .expect("the configuration lists two");
    assert_eq!(gossip_status(&agents[leader], &gone).await, "alive");
    kept_out(&rest, &want, 30).await;
    assert_eq!(gossip_status(&agents[leader], &gone).await, "alive");
    stop_all(agents).await;
}

// req: RFT-004 (remove-peer of the leader itself: the other two elect a
// leader among them and keep the removed server out)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removing_the_leader_elects_another() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let gone = uuid_of(&agents[leader]);
    let path = format!("/v1/operator/raft/peer?id={gone}");
    let r = request(agents[leader].http_addr, "DELETE", &path, "").await;
    assert_eq!(status(&r), 200, "{r}");
    let rest: Vec<&Agent> = (0..3)
        .filter(|i| *i != leader)
        .map(|i| &agents[i])
        .collect();
    formed(&rest, 15).await;
    kept_out(&rest, &uuids(&rest), 10).await;
    stop_all(agents).await;
}

// req: RFT-004 (raft safety Q4, Q5: with one of three voters dead, removing
// the other follower would leave no healthy majority: the provisional 500,
// and nothing changes; removing the dead one is 200)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remove_peer_without_a_healthy_majority_is_refused() {
    let (_dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    configure(&agents[leader], &quick(false, 0)).await;
    let all = uuids(&agents.iter().collect::<Vec<_>>());
    let dead = uuid_of(&agents[follower(leader)]);
    let (_, _, leader) = crash_a_follower(&mut agents).await;
    failed(&agents[leader], &dead, 15).await;
    let other = uuid_of(&agents[1 - leader]);
    let r = remove_peer(&agents[leader], &other).await;
    assert_eq!(status(&r), 500, "{r}");
    assert_eq!(
        body(&r),
        format!("removing {other} would leave no healthy majority")
    );
    assert_eq!(config_ids(&agents[leader]).await, all);
    let r = remove_peer(&agents[leader], &dead).await;
    assert_eq!(status(&r), 200, "{r}");
    stop_all(agents).await;
}

// req: RFT-004 (raft safety Q5: a removal that does not commit within 10 s
// is the provisional 500: both followers just crashed, and the leader does
// not know yet)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_remove_peer_that_does_not_commit_times_out() {
    let (_dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    configure(&agents[leader], &quick(false, 0)).await;
    let leader = agents.remove(leader);
    let gone = uuid_of(&agents[0]);
    for agent in agents {
        agent.crash().await;
    }
    let start = std::time::Instant::now();
    let r = remove_peer(&leader, &gone).await;
    assert!(start.elapsed() >= Duration::from_secs(10));
    assert_eq!(status(&r), 500, "{r}");
    assert_eq!(body(&r), "the membership change did not commit within 10s");
    leader.stop().await.unwrap();
}

// req: RFT-004 (removing the only voter is the recorded 500, and nothing
// changes)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removing_the_last_voter_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let one = AgentArgs {
        bootstrap_expect: 1,
        ..args("one", dir.path(), None)
    };
    let agent = Agent::start(&one, own_ports(), rng()).await.unwrap();
    let me = uuid_of(&agent);
    let path = format!("/v1/operator/raft/peer?id={me}");
    let r = request(agent.http_addr, "DELETE", &path, "").await;
    assert_eq!(status(&r), 500, "{r}");
    assert_eq!(body(&r), "need at least one voter in configuration: {[]}");
    assert_eq!(config_ids(&agent).await, [me]);
    agent.stop().await.unwrap();
}

// --- Servers added after a restore (raft restore plan Q5) ---

/// Server `name` in `dir`, joining `join`; without one it founds a group of
/// its own.
async fn alone(name: &str, dir: &std::path::Path, join: Option<&Agent>) -> Agent {
    let args = AgentArgs {
        bootstrap_expect: u32::from(join.is_none()),
        ..args(name, dir, join.map(Agent::serf_addr))
    };
    Agent::start(&args, own_ports(), rng()).await.unwrap()
}

/// The 2.0.7 capture snapshot, whose job is `capture`.
const CAPTURED: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../fixtures/wire/rpc/nomad-2.0.7/snapshot.snap"
);

fn captured() -> Vec<u8> {
    std::fs::read(CAPTURED).unwrap()
}

/// Restores [`CAPTURED`] on `agent`.
async fn restore(agent: &Agent) {
    let archive = std::io::Cursor::new(captured());
    agent.raft_log().restore(Box::new(archive)).await.unwrap();
}

/// How many archives of restores `agent` holds.
fn archives(agent: &Agent) -> usize {
    let dir = agent.data_dir().join("server/restores");
    dir.read_dir().unwrap().count()
}

// req: SNAP-001, RFT-004 (raft restore Q5: a server that joins after a restore
// has the restored jobs and what was written after it)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_added_after_a_restore_has_the_jobs() {
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let a = alone("a", dirs[0].path(), None).await;
    restore(&a).await;
    register(&a, "after").await;
    let b = alone("b", dirs[1].path(), Some(&a)).await;
    formed(&[&a, &b], 15).await;
    for id in ["capture", "after"] {
        has_job(&b, id, 5).await;
    }
    assert_eq!(archives(&b), 1);
    stop_all(vec![b, a]).await;
}

// req: SNAP-001, RFT-004 (raft restore Q5: the entries before a restore name
// its leader then, not the one a later server gets them from, which joined
// after it: it has that server take the archive before it adds it)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_joiner_that_does_not_know_the_leader_gets_the_archive() {
    let dirs = [(); 3].map(|()| tempfile::tempdir().unwrap());
    let a = alone("a", dirs[0].path(), None).await;
    restore(&a).await;
    let b = alone("b", dirs[1].path(), Some(&a)).await;
    formed(&[&a, &b], 15).await;
    voters(&a, 2).await;
    let r = remove_peer(&a, &uuid_of(&a)).await;
    assert_eq!(status(&r), 200, "{r}");
    formed(&[&b], 15).await;
    a.stop().await.unwrap();
    register(&b, "after").await;
    assert_eq!(b.raft_log().named_archives().len(), 1, "still in the log");

    let c = alone("c", dirs[2].path(), Some(&b)).await;
    formed(&[&b, &c], 15).await;
    for id in ["capture", "after"] {
        has_job(&c, id, 5).await;
    }
    assert_eq!(archives(&c), 1);
    stop_all(vec![c, b]).await;
}

// req: SNAP-001, RFT-004 (raft restore Q5: a server that cannot be handed the
// archive of a restore is not added; the others are)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_that_takes_no_archive_is_not_added() {
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let a = alone("a", dirs[0].path(), None).await;
    restore(&a).await;
    // Port 1 is closed.
    let id = Uuid::new_v4();
    let ghost = raw_pool("ghost.global", tags(id, "global", Some(1), 1)).await;
    ghost.join(&[a.serf_addr().to_string()]).await.unwrap();
    let id = id.to_string();
    tokio::time::timeout(Duration::from_secs(10), async {
        while gossip_status(&a, &id).await != "alive" {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the ghost is there");
    let b = alone("b", dirs[1].path(), Some(&a)).await;
    formed(&[&a, &b], 15).await;
    kept_out(&[&a, &b], &uuids(&[&a, &b]), 3).await;
    ghost.shutdown().await;
    stop_all(vec![b, a]).await;
}

// req: FSM-2, SNAP-001 (raft restore, final review: a server that lacks an
// archive its log needs halts at its start and names both ways out: the file of
// another server, or a start without its data)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_without_its_archive_has_two_ways_out() {
    let (dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let r = put_snapshot(&agents[leader], &captured()).await;
    assert_eq!(r, (200, String::new()));
    // The restore replaced it.
    configure(&agents[leader], &quick(true, 0)).await;
    for agent in &agents {
        has_job(agent, "capture", 5).await;
    }
    let (f, ports, leader) = crash_a_follower(&mut agents).await;
    let kept = agents[leader].data_dir().join("server/restores");
    let kept = kept.read_dir().unwrap().next().unwrap().unwrap();
    let lost = dirs[f]
        .path()
        .join("server/restores")
        .join(kept.file_name());

    std::fs::remove_file(&lost).unwrap();
    let halted = back(&dirs, f, ports, &agents[leader]).await;
    let why = tokio::time::timeout(Duration::from_secs(10), halted.halted()).await;
    let why = why.expect("it halts");
    assert!(
        why.contains(&format!("restoring {}: ", lost.display())),
        "{why}"
    );
    let way_out = "; in a group, copy this file from another server, or delete this server's \
                   data and let it join again";
    assert!(why.ends_with(way_out), "{why}");
    halted.crash().await;

    std::fs::copy(kept.path(), &lost).unwrap();
    let repaired = back(&dirs, f, ports, &agents[leader]).await;
    has_job(&repaired, "capture", 15).await;
    repaired.crash().await;

    std::fs::remove_dir_all(dirs[f].path().join("server")).unwrap();
    let new = back(&dirs, f, ports, &agents[leader]).await;
    has_job(&new, "capture", 15).await;
    assert_eq!(archives(&new), 1);
    agents.push(new);
    formed(&agents.iter().collect::<Vec<_>>(), 30).await;
    stop_all(agents).await;
}

/// Waits up to 10 s until every one of `agents` names `leader`'s RPC
/// address as the leader.
async fn all_follow(agents: &[Agent], leader: SocketAddr) {
    let want = leader.to_string();
    let followed = tokio::time::timeout(Duration::from_secs(10), async {
        for agent in agents {
            while polled(agent, "/v1/status/leader").await != want.as_str() {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    })
    .await;
    if followed.is_err() {
        let mut views = Vec::new();
        for agent in agents {
            views.push(polled(agent, "/v1/status/leader").await);
        }
        panic!("every server follows {want} within 10 s: {views:?}");
    }
}

// req: RFT-004, ARC-1 (raft hardening plan, final review: a leader that halts
// with a blocking query open is replaced within seconds: until its Raft ends it
// leads, and refuses every write)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_halted_leader_is_replaced() {
    let (_dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let halted = agents.remove(leader);
    let (addr, was) = (halted.http_addr, halted.rpc_addr().to_string());
    let query = "/v1/jobs?index=100000&wait=5m";
    let query = tokio::spawn(async move { request(addr, "GET", query, "").await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    halted.raft_log().halt("boom");
    let ended = tokio::spawn(ronin::agent::serve_until(
        halted,
        Box::pin(std::future::pending()),
        Box::pin(std::future::pending()),
    ));
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let leaders = [view(&agents[0]).await.0, view(&agents[1]).await.0];
            if leaders[0] == leaders[1] && !leaders[0].is_empty() && leaders[0] != was {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("another server leads within 10 s");
    register(&agents[0], "after").await;
    has_job(&agents[1], "after", 5).await;
    let ended = tokio::time::timeout(Duration::from_secs(15), ended).await;
    assert_eq!(ended.expect("the halted agent ends").unwrap(), 1);
    query.abort();
    stop_all(agents).await;
}

// req: RFT-004, ARC-1 (request limits plan, Task 2: a follower that halted and
// comes to lead while it waits for a request in flight ends its Raft at once, so
// that another server leads)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_halted_follower_that_comes_to_lead_gives_way() {
    // A machine that stalls may let the 3 s for the requests in flight pass
    // before the election: then a try says nothing.
    for n in 1..=2 {
        let gave_way = gave_way().await;
        println!("try {n}: {gave_way:?}");
        if gave_way.is_ok() {
            return;
        }
    }
    panic!("its Raft ends once it leads");
}

/// Halts a follower with a request in flight, and has the leader hand over to
/// it; an error unless the hand-over went through and its Raft ended while the
/// request was still open.
async fn gave_way() -> Result<(), String> {
    let (_dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let path = format!(
        "/v1/operator/raft/transfer-leadership?id={}",
        uuid_of(&agents[follower(leader)])
    );
    let old = agents[leader].http_addr;
    let halted = agents.remove(follower(leader));
    let addr = halted.http_addr;
    let query = "/v1/jobs?index=100000&wait=5m";
    let query = tokio::spawn(async move { request(addr, "GET", query, "").await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let log = halted.raft_log();
    log.halt("boom");
    let ended = tokio::spawn(ronin::agent::serve_until(
        halted,
        Box::pin(std::future::pending()),
        Box::pin(std::future::pending()),
    ));
    // Within the leader's lease the voters refuse the election it is asked for.
    // Everybody may call the next one a second later, and the leader asks again
    // only after 3 s: only the target is to call it.
    let elect = |on| {
        for agent in &agents {
            agent.raft_log().raft().runtime_config().elect(on);
        }
    };
    elect(false);
    let transfer = tokio::spawn(async move { request(old, "PUT", &path, "").await });
    let mut metrics = log.raft().metrics();
    // The metrics may skip the moment in which it leads. A Raft that does not
    // lead ends once the 3 s for the requests in flight are over (`HALT_DRAIN`):
    // so this limit cannot be ten times the second that good code takes, and a
    // second try makes up for it.
    let over = metrics.wait_for(|m| m.running_state.is_err());
    let over = tokio::time::timeout(Duration::from_millis(2500), over).await;
    let in_time = over.is_ok() && !query.is_finished();
    elect(true);
    let r = transfer.await.unwrap();
    // The target may end its Raft before it answers the old leader.
    let transferred = status(&r) == 200 || (status(&r) == 500 && body(&r) == "raft stopped");
    formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let ended = tokio::time::timeout(Duration::from_secs(15), ended).await;
    assert_eq!(ended.expect("the halted agent ends").unwrap(), 1);
    query.abort();
    stop_all(agents).await;
    let why = format!("ended in time: {in_time}, transferred: {transferred}, {r}");
    (in_time && transferred).then_some(()).ok_or(why)
}

// req: RFT-004 (transfer-leadership to a follower answers `Noop: false`
// from the old leader to the target, and every server follows the target)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transfer_leadership_moves_the_leader() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let t = follower(leader);
    let path = format!(
        "/v1/operator/raft/transfer-leadership?id={}",
        uuid_of(&agents[t])
    );
    let r = request(agents[leader].http_addr, "PUT", &path, "").await;
    assert_eq!(status(&r), 200, "{r}");
    let v: serde_json::Value = serde_json::from_str(body(&r)).unwrap();
    let end =
        |a: &Agent| serde_json::json!({"Address": a.rpc_addr().to_string(), "ID": uuid_of(a)});
    assert_eq!(
        v,
        serde_json::json!({
            "Err": null,
            "From": end(&agents[leader]),
            "Noop": false,
            "To": end(&agents[t]),
        })
    );
    all_follow(&agents, agents[t].rpc_addr()).await;
    stop_all(agents).await;
}

// req: RFT-004 (a transfer to a learner is refused, and the leader stays;
// provisional text, plan Q7; remove-peer takes the learner out)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transfer_to_a_learner_is_refused() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let id = Uuid::new_v4();
    let ghost = ghost(&agents, leader, id).await;
    let path = format!("/v1/operator/raft/transfer-leadership?id={id}");
    let r = request(agents[leader].http_addr, "PUT", &path, "").await;
    assert_eq!(status(&r), 500, "{r}");
    assert_eq!(body(&r), format!("server {id} is not a voter"));
    all_follow(&agents, agents[leader].rpc_addr()).await;
    let path = format!("/v1/operator/raft/peer?id={id}");
    let r = request(agents[leader].http_addr, "DELETE", &path, "").await;
    assert_eq!(status(&r), 200, "{r}");
    let refs: Vec<&Agent> = agents.iter().collect();
    kept_out(&[&agents[leader]], &uuids(&refs), 3).await;
    ghost.shutdown().await;
    stop_all(agents).await;
}

/// An RPC session router that drops every call: it answers `nil`, and an
/// election it is asked for never starts.
#[derive(Clone)]
struct Mute;

impl kiyome_rpc::Router for Mute {
    fn call(
        &self,
        _: String,
        _: Vec<u8>,
        _: SocketAddr,
    ) -> impl Future<Output = kiyome_rpc::Reply> + Send {
        std::future::ready(Ok(vec![0xc0]))
    }
}

/// A Raft voter outside any agent: its log, served on its RPC port with
/// [`Mute`], and its gossip pool.
struct MuteVoter {
    log: Arc<ronin_server::raft::RaftLog>,
    stop: CancellationToken,
    served: tokio::task::JoinHandle<()>,
    pool: ServerPool,
    _dir: tempfile::TempDir,
}

/// Joins a [`MuteVoter`] with agent UUID `id` to `agents[leader]`, and
/// waits until the leader made it a voter.
async fn mute_voter(agents: &[Agent], leader: usize, id: Uuid) -> MuteVoter {
    use ronin_server::raft::{LogDeps, RaftLog, RaftLogConfig, serve_rpc};
    let dir = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let env = env();
    let clock: Arc<dyn kiyome_core::Clock> = Arc::new(kiyome_core::SystemClock::new());
    let leader_handle = ronin_server::LeaderHandle::new(
        ronin_server::Leader::new(ronin_server::LeaderConfig::default(), &env),
        Arc::clone(&clock),
    );
    let (log, _) = RaftLog::open(
        RaftLogConfig {
            data_dir: dir.path().to_path_buf(),
            node: raft_id(&id),
            addr: addr.to_string(),
            ..RaftLogConfig::default()
        },
        LogDeps {
            leader: leader_handle,
            clock,
            ids: Arc::new(kiyome_core::RandomIdGen),
            events: Arc::new(ronin_server::events::EventBroker::new(
                ronin_server::events::BUFFER_FRAMES,
                ronin_server::events::BUFFER_BYTES,
            )),
            limits: ronin_fsm::Limits::DEFAULT,
        },
    )
    .await
    .unwrap();
    let stop = CancellationToken::new();
    let served = serve_rpc(listener, &log, Mute, stop.clone());
    let pool = raw_pool("mute.global", tags(id, "global", Some(1), addr.port())).await;
    pool.join(&[agents[leader].serf_addr().to_string()])
        .await
        .unwrap();
    let voter = serde_json::json!(id.to_string());
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let v = json_at(&agents[leader], "/v1/operator/raft/configuration").await;
            if v["Servers"]
                .as_array()
                .unwrap()
                .iter()
                .any(|s| s["ID"] == voter && s["Voter"] == true)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the leader makes it a voter");
    MuteVoter {
        log,
        stop,
        served,
        pool,
        _dir: dir,
    }
}

// req: RFT-004 (a transfer whose target never starts an election is the
// 500 `leadership transfer to <id> timed out` after 10 s, and the leader
// stays; provisional text, plan Q7)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transfer_that_does_not_happen_times_out() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let id = Uuid::new_v4();
    let mute = mute_voter(&agents, leader, id).await;
    let path = format!("/v1/operator/raft/transfer-leadership?id={id}");
    let start = std::time::Instant::now();
    let r = request(agents[leader].http_addr, "PUT", &path, "").await;
    let took = start.elapsed();
    assert_eq!(status(&r), 500, "{r}");
    assert_eq!(body(&r), format!("leadership transfer to {id} timed out"));
    assert!(
        took >= Duration::from_secs(10) && took < Duration::from_secs(15),
        "{took:?}"
    );
    all_follow(&agents, agents[leader].rpc_addr()).await;
    stop_all(agents).await;
    mute.stop.cancel();
    let _ = mute.served.await;
    mute.log.shutdown().await;
    mute.pool.shutdown().await;
}

/// Waits up to `secs` until `agent`'s autopilot health satisfies `ok`;
/// that health.
async fn health_until(
    agent: &Agent,
    secs: u64,
    ok: impl Fn(&serde_json::Value) -> bool,
) -> serde_json::Value {
    let path = "/v1/operator/autopilot/health";
    let found = tokio::time::timeout(Duration::from_secs(secs), async {
        loop {
            let v = json_at(agent, path).await;
            if ok(&v) {
                return v;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    if let Ok(v) = found {
        return v;
    }
    panic!("not within {secs} s: {}", json_at(agent, path).await)
}

/// The row of server `id` in `health`.
fn row<'a>(health: &'a serde_json::Value, id: &str) -> &'a serde_json::Value {
    health["Servers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["ID"] == id)
        .unwrap_or_else(|| panic!("no row {id}: {health}"))
}

// req: RFT-005 (three servers in contact are all healthy: each row alive,
// in contact within LastContactThreshold, and the cluster tolerates one
// failure; a follower answers through the leader)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn health_reports_every_server() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let v = health_until(&agents[follower(leader)], 10, |v| v["Healthy"] == true).await;
    assert_eq!(v["FailureTolerance"], 1, "{v}");
    assert_eq!(v["Leader"], uuid_of(&agents[leader]), "{v}");
    let mut voters: Vec<String> = v["Voters"]
        .as_array()
        .unwrap()
        .iter()
        .map(|id| id.as_str().unwrap().to_owned())
        .collect();
    voters.sort();
    assert_eq!(voters, uuids(&agents.iter().collect::<Vec<_>>()));
    for agent in &agents {
        let r = row(&v, &uuid_of(agent));
        assert_eq!(r["SerfStatus"], "alive", "{v}");
        assert_eq!(r["Healthy"], true, "{v}");
        let contact = r["LastContact"].as_str().unwrap();
        let nanos = ronin_structs::duration::parse_go_signed(contact).unwrap();
        assert!((0..200_000_000).contains(&nanos), "{v}");
    }
    assert_eq!(row(&v, &uuid_of(&agents[leader]))["LastContact"], "0s");
    stop_all(agents).await;
}

// req: RFT-005 (a crashed server turns unhealthy within 20 s: its row
// failed and unhealthy, the cluster unhealthy and tolerating no failure)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crashed_server_turns_unhealthy() {
    let (_dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    configure(&agents[leader], &quick(false, 0)).await;
    let gone = uuid_of(&agents[follower(leader)]);
    let (_, _, leader) = crash_a_follower(&mut agents).await;
    let v = health_until(&agents[leader], 20, |v| {
        row(v, &gone)["SerfStatus"] == "failed"
    })
    .await;
    assert_eq!(row(&v, &gone)["Healthy"], false, "{v}");
    assert_eq!(v["Healthy"], false, "{v}");
    assert_eq!(v["FailureTolerance"], 0, "{v}");
    stop_all(agents).await;
}

// req: RFT-005 (with ServerStabilizationTime lowered, the leader removes
// the crashed server: two voters remain, healthy, and writes commit)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn autopilot_removes_a_dead_server_and_keeps_quorum() {
    let (_dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    configure(&agents[leader], &quick(true, 0)).await;
    let (_, _, leader) = crash_a_follower(&mut agents).await;
    let want = uuids(&agents.iter().collect::<Vec<_>>());
    tokio::time::timeout(Duration::from_secs(20), async {
        for agent in &agents {
            while config_ids(agent).await != want {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    })
    .await
    .expect("the dead server leaves the configuration");
    let v = health_until(&agents[leader], 5, |v| v["Healthy"] == true).await;
    assert_eq!(v["Voters"].as_array().unwrap().len(), 2, "{v}");
    assert_eq!(v["FailureTolerance"], 0, "{v}");
    register(&agents[leader], "after-cleanup").await;
    for agent in &agents {
        has_job(agent, "after-cleanup", 5).await;
    }
    stop_all(agents).await;
}

/// Crashes a follower of three with cleanup `on` and `min_quorum`, and
/// asserts that the configuration keeps all three for 5 s after the
/// crashed server failed in gossip.
async fn dead_server_stays(on: bool, min_quorum: u64) {
    let (_dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    configure(&agents[leader], &quick(on, min_quorum)).await;
    let all = uuids(&agents.iter().collect::<Vec<_>>());
    let gone = uuid_of(&agents[follower(leader)]);
    let (_, _, leader) = crash_a_follower(&mut agents).await;
    failed(&agents[leader], &gone, 15).await;
    kept_out(&agents.iter().collect::<Vec<_>>(), &all, 5).await;
    stop_all(agents).await;
}

// req: RFT-005 (with MinQuorum 3, the crashed server of three stays)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn autopilot_respects_min_quorum() {
    dead_server_stays(true, 3).await;
}

// req: RFT-005 (with CleanupDeadServers off, the crashed server stays)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cleanup_off_keeps_dead_servers() {
    dead_server_stays(false, 0).await;
}

// req: RFT-005 (raft safety Q6: a dead voter that gossip pruned, so its
// status is `none`, is cleaned up like a failed one)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pruned_dead_voter_is_cleaned_up() {
    let (_dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    configure(&agents[leader], &quick(false, 0)).await;
    let gone = uuid_of(&agents[follower(leader)]);
    let (f, _, leader) = crash_a_follower(&mut agents).await;
    failed(&agents[leader], &gone, 15).await;
    let path = format!(
        "/v1/agent/force-leave?node={}.global&prune=1",
        ["a", "b", "c"][f]
    );
    let r = request(agents[leader].http_addr, "PUT", &path, "").await;
    assert_eq!(status(&r), 200, "{r}");
    tokio::time::timeout(Duration::from_secs(10), async {
        for agent in &agents {
            while !gossip_status(agent, &gone).await.is_empty() {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    })
    .await
    .expect("gossip forgets the pruned member");
    configure(&agents[leader], &quick(true, 0)).await;
    let want = uuids(&agents.iter().collect::<Vec<_>>());
    tokio::time::timeout(Duration::from_secs(20), async {
        while config_ids(&agents[leader]).await != want {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the pruned server leaves the configuration");
    stop_all(agents).await;
}

/// Starts an empty server with the name `n` had among [`three`] on its
/// `ports`, joining `leader`; its data directory.
async fn replace(
    agents: &mut Vec<Agent>,
    n: usize,
    ports: Ports,
    leader: usize,
) -> tempfile::TempDir {
    let empty = tempfile::tempdir().unwrap();
    let join = Some(agents[leader].serf_addr());
    let args = args(["a", "b", "c"][n], empty.path(), join);
    agents.push(once_closed(|| Agent::start(&args, ports, rng())).await);
    empty
}

// req: RFT-002 (a crashed follower the leader has replicated to comes back
// with an empty data directory at its address: it does not answer for the old
// ID, or the leader would refill that one's log there; the leader goes on in
// its term, and the group ends with three voters)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_replaced_at_its_address_leaves_the_leader_running() {
    let (_dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    // Off until the new server has joined: the old ID must still be there.
    configure(&agents[leader], &quick(false, 0)).await;
    let (f, ports, leader) = crash_a_follower(&mut agents).await;
    let term = |agent: &Agent| agent.raft_log().raft().metrics().borrow().current_term;
    let before = term(&agents[leader]);
    let _empty = replace(&mut agents, f, ports, leader).await;
    voters(&agents[leader], 4).await;
    register(&agents[leader], "replaced").await;
    has_job(&agents[2], "replaced", 5).await;
    let refs: Vec<&Agent> = agents.iter().collect();
    let ids = uuids(&refs)
        .into_iter()
        .map(|id| raft_id(&id.parse().unwrap()));
    let here: BTreeSet<u64> = ids.collect();
    let metrics = agents[leader].raft_log().raft().metrics().borrow().clone();
    let mut replicated = metrics.replication.unwrap();
    replicated.retain(|id, _| !here.contains(id));
    assert_eq!(replicated.len(), 1, "the old ID: {replicated:?}");
    assert!(
        replicated.values().all(|at| *at < metrics.last_applied),
        "{replicated:?}"
    );
    configure(&agents[leader], &quick(true, 0)).await;
    assert_eq!(formed(&refs, 20).await, leader);
    assert_eq!(term(&agents[leader]), before);
    assert_eq!(config_ids(&agents[leader]).await, uuids(&refs));
    for agent in &agents {
        has_job(agent, "replaced", 5).await;
    }
    stop_all(agents).await;
}

// req: RFT-005 (raft safety Q4, Q6: a crashed voter that comes back with an
// empty data directory at its old address is a new server; contact is known
// by address, and the old ID is cleaned up all the same)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_voter_replaced_at_its_address_is_cleaned_up() {
    let (_dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    // Off until the new server has joined: the old ID must still be there.
    configure(&agents[leader], &quick(false, 0)).await;
    let (f, ports, old) = crash_a_follower(&mut agents).await;
    // The next leader has replicated nothing to the crashed server yet.
    let leader = follower(old);
    let to = uuid_of(&agents[leader]);
    let path = format!("/v1/operator/raft/transfer-leadership?id={to}");
    let r = request(agents[old].http_addr, "PUT", &path, "").await;
    assert_eq!(status(&r), 200, "{r}");
    let _empty = replace(&mut agents, f, ports, leader).await;
    voters(&agents[leader], 4).await;
    configure(&agents[leader], &quick(true, 0)).await;
    let refs: Vec<&Agent> = agents.iter().collect();
    let leader = formed(&refs, 20).await;
    assert_eq!(config_ids(&agents[leader]).await, uuids(&refs));
    stop_all(agents).await;
}

// req: RFT-005 (raft safety Q6: three servers restarted without anyone to
// join know nobody in gossip, but Raft reconnects them: none is cleaned up)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn servers_alone_in_gossip_stay_voters() {
    let (dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    configure(&agents[leader], &quick(true, 0)).await;
    let mut ports = Vec::new();
    for agent in agents.drain(..) {
        ports.push(Ports {
            rpc: agent.rpc_addr().port(),
            serf: 0,
            http: 0,
        });
        agent.crash().await;
    }
    for (n, name) in ["a", "b", "c"].into_iter().enumerate() {
        let args = args(name, dirs[n].path(), None);
        agents.push(once_closed(|| Agent::start(&args, ports[n], rng())).await);
    }
    let refs: Vec<&Agent> = agents.iter().collect();
    formed(&refs, 15).await;
    // Every server's row but its own is unhealthy all along.
    tokio::time::sleep(Duration::from_secs(20)).await;
    let leader = formed(&refs, 5).await;
    let members = json_at(&agents[leader], "/v1/agent/members").await;
    assert_eq!(members["Members"].as_array().unwrap().len(), 1, "{members}");
    let voters = peer_rows(&agents[leader]).await.len();
    assert_eq!(voters, 3);
    stop_all(agents).await;
}

/// Restarts server `n` of [`three`], crashed before, on its `ports`.
async fn back(dirs: &[tempfile::TempDir; 3], n: usize, ports: Ports, join: &Agent) -> Agent {
    let args = args(["a", "b", "c"][n], dirs[n].path(), Some(join.serf_addr()));
    once_closed(|| Agent::start(&args, ports, rng())).await
}

/// Registers job `id` through `agent`, whose leader has just lost its
/// majority: the recorded 500 within 4 s.
async fn register_is_lost(agent: &Agent, id: &str) {
    let body_of = register_body(id);
    let answer = request(agent.http_addr, "PUT", "/v1/jobs", &body_of);
    let r = tokio::time::timeout(Duration::from_secs(4), answer)
        .await
        .expect("the write is answered");
    assert_eq!(status(&r), 500, "{r}");
    assert_eq!(body(&r), "leadership lost while committing log");
}

/// Asks the leader `lead` for a vote of a later term until it steps down.
async fn step_down(lead: &Agent) {
    use kiyome_raft::network::StreamNetworkFactory;
    use kiyome_raft::openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
    use kiyome_raft::openraft::raft::VoteRequest;
    use kiyome_raft::openraft::{BasicNode, CommittedLeaderId, LogId, Vote};
    let log = lead.raft_log();
    let metrics = log.raft().metrics();
    let me = metrics.borrow().id;
    let connector = ronin_rpc::RpcConnector::default();
    let mut client = StreamNetworkFactory::<ronin_server::raft::TypeConfig, _>::new(connector)
        .new_client(me, &BasicNode::new(lead.rpc_addr().to_string()))
        .await;
    // A leader refuses votes in the first second after its election.
    while metrics.borrow().current_term < 99 {
        let last = LogId::new(CommittedLeaderId::new(98, 9), 1000);
        let asked = VoteRequest::new(Vote::new(99, 9), Some(last));
        let answer = client.vote(asked, RPCOption::new(Duration::from_secs(1)));
        answer.await.unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Waits until `agent` has job `id`, which was registered exactly once.
async fn registered_once(agent: &Agent, id: &str) {
    has_job(agent, id, 15).await;
    let evals = json_at(agent, &format!("/v1/job/{id}/evaluations?stale")).await;
    let registers = evals.as_array().unwrap().iter();
    let registers = registers.filter(|e| e["TriggeredBy"] == "job-register");
    assert_eq!(registers.count(), 1, "{evals}");
}

// req: API-003, RFT-002 (raft liveness Q4: a register waiting on a leader
// whose two followers just crashed is the recorded 500 of `lost-quorum.json`;
// it is not called off: with one follower back the job is there, once)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_without_a_majority_is_answered() {
    let (dirs, mut agents) = three().await;
    let (f, ports, leader) = crash_a_follower(&mut agents).await;
    let lead = agents.remove(leader);
    agents.remove(0).crash().await;
    register_is_lost(&lead, "waiting").await;
    let r = request(lead.http_addr, "GET", "/v1/job/waiting?stale", "").await;
    assert_eq!(status(&r), 404, "{r}");
    let follower = back(&dirs, f, ports, &lead).await;
    for agent in [&lead, &follower] {
        registered_once(agent, "waiting").await;
    }
    stop_all(vec![follower, lead]).await;
}

// req: API-003, RFT-002 (raft liveness Q4: the same for a register whose
// leader steps down while nobody can be elected: 500 once no leader has been
// known for 5 s)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_whose_leader_stepped_down_is_answered() {
    let (dirs, mut agents) = three().await;
    let (f, ports, leader) = crash_a_follower(&mut agents).await;
    let lead = agents.remove(leader);
    agents.remove(0).crash().await;
    let log = lead.raft_log();
    let before = log.raft().metrics().borrow().last_log_index;
    let started = std::time::Instant::now();
    let http = lead.http_addr;
    let answer =
        tokio::spawn(
            async move { request(http, "PUT", "/v1/jobs", &register_body("waiting")).await },
        );
    log.raft()
        .wait(Some(Duration::from_secs(2)))
        .metrics(|m| m.last_log_index > before, "the write is proposed")
        .await
        .unwrap();
    step_down(&lead).await;
    let r = tokio::time::timeout(Duration::from_secs(8), answer)
        .await
        .expect("the write is answered")
        .unwrap();
    let took = started.elapsed();
    assert_eq!(status(&r), 500, "{r}");
    assert_eq!(body(&r), "leadership lost while committing log");
    assert!(took >= Duration::from_secs(5), "{took:?}");
    assert!(took < Duration::from_secs(8), "{took:?}");
    // It alone has the entry, so it leads again and commits it.
    let follower = back(&dirs, f, ports, &lead).await;
    for agent in [&lead, &follower] {
        registered_once(agent, "waiting").await;
    }
    stop_all(vec![follower, lead]).await;
}

// req: API-003, WIRE-004 (raft liveness Q4: the same through a follower that
// still reaches the leader: of four voters one is down, then the mute one)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_forwarded_write_without_a_majority_is_answered() {
    let (dirs, mut agents) = three().await;
    let (f, ports, leader) = crash_a_follower(&mut agents).await;
    // The crashed server stays a voter.
    configure(&agents[leader], &quick(false, 0)).await;
    let mute = mute_voter(&agents, leader, Uuid::new_v4()).await;
    voters(&agents[leader], 4).await;
    mute.stop.cancel();
    let _ = mute.served.await;
    register_is_lost(&agents[follower(leader)], "waiting").await;
    agents.push(back(&dirs, f, ports, &agents[leader]).await);
    for agent in &agents {
        registered_once(agent, "waiting").await;
    }
    stop_all(agents).await;
    mute.log.shutdown().await;
    mute.pool.shutdown().await;
}

/// Why `agent` does not acknowledge job `id`, a 500 within `bound`; `None`:
/// it does.
async fn unacknowledged(agent: &Agent, id: &str, bound: Duration) -> Option<String> {
    let body_of = register_body(id);
    let answer = request(agent.http_addr, "PUT", "/v1/jobs", &body_of);
    let r = tokio::time::timeout(bound, answer)
        .await
        .expect("the write is answered");
    if status(&r) == 200 {
        return None;
    }
    assert_eq!(status(&r), 500, "{r}");
    Some(body(&r).to_owned())
}

// req: WIRE-004, RFT-002 (raft liveness Q7: a leader that lost its data
// directory and leads a new group at its old address takes no write its old
// followers forward to it; what they acknowledge is in their own group)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_group_at_the_leaders_address_takes_no_forwarded_write() {
    let (_dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let crashed = agents.remove(leader);
    let ports = Ports {
        rpc: crashed.rpc_addr().port(),
        serf: crashed.serf_addr().port(),
        http: 0,
    };
    let elections = |on: bool| {
        for agent in &agents {
            agent.raft_log().raft().runtime_config().elect(on);
        }
    };
    // The followers know no other leader until the new group was asked.
    elections(false);
    crashed.crash().await;
    let empty = tempfile::tempdir().unwrap();
    let alone = AgentArgs {
        bootstrap_expect: 1,
        ..args(["a", "b", "c"][leader], empty.path(), None)
    };
    let alone = once_closed(|| Agent::start(&alone, ports, rng())).await;
    let mut acknowledged = Vec::new();
    for n in 0..10 {
        for (f, agent) in agents.iter().enumerate() {
            let id = format!("before-{f}-{n}");
            // At once, not after the wait for a leader (5 s).
            match unacknowledged(agent, &id, Duration::from_secs(2)).await {
                Some(why) => assert_eq!(why, "No cluster leader"),
                None => acknowledged.push(id),
            }
        }
    }
    for agent in &agents {
        let named = polled(agent, "/v1/status/leader").await;
        assert_eq!(named, alone.rpc_addr().to_string());
    }
    elections(true);
    for (f, agent) in agents.iter().enumerate() {
        let id = format!("after-{f}");
        tokio::time::timeout(Duration::from_secs(20), async {
            // Any 500 while they elect.
            let bound = Duration::from_secs(7);
            while unacknowledged(agent, &id, bound).await.is_some() {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the followers elect a leader");
        acknowledged.push(id);
    }
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    for agent in &agents {
        loop {
            let jobs = json_at(agent, "/v1/jobs?stale").await;
            let jobs = jobs.as_array().unwrap().iter();
            let jobs: BTreeSet<&str> = jobs.map(|j| j["ID"].as_str().unwrap()).collect();
            let lost = acknowledged.iter().filter(|id| !jobs.contains(id.as_str()));
            let lost: Vec<_> = lost.collect();
            if lost.is_empty() {
                break;
            }
            let waits = tokio::time::Instant::now() < until;
            assert!(
                waits,
                "{} of {} lost: {lost:?}",
                lost.len(),
                acknowledged.len()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    let taken = json_at(&alone, "/v1/jobs?stale").await;
    assert_eq!(taken, serde_json::json!([]));
    stop_all(agents).await;
    alone.stop().await.unwrap();
}

/// The answer of `agent` to `method /v1/operator/snapshot<query>` with `body`:
/// its head and its body.
async fn snapshot(agent: &Agent, method: &str, query: &str, body: &[u8]) -> (String, Vec<u8>) {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let mut s = tokio::net::TcpStream::connect(agent.http_addr)
        .await
        .unwrap();
    let head = format!(
        "{method} /v1/operator/snapshot{query} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\
         Content-Length: {}\r\n\r\n",
        body.len()
    );
    s.write_all(&[head.as_bytes(), body].concat())
        .await
        .unwrap();
    let mut answer = Vec::new();
    s.read_to_end(&mut answer).await.unwrap();
    let end = answer.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
    let body = answer.split_off(end);
    (String::from_utf8(answer).unwrap(), body)
}

/// The status and the text `agent` answers a restore of `archive` with.
async fn put_snapshot(agent: &Agent, archive: &[u8]) -> (u16, String) {
    let (head, body) = snapshot(agent, "PUT", "", archive).await;
    (status(&head), String::from_utf8(body).unwrap())
}

/// The `state.bin` of what `agent` saves for `query`.
async fn saved(agent: &Agent, query: &str) -> Vec<u8> {
    let (head, body) = snapshot(agent, "GET", query, b"").await;
    assert_eq!(status(&head), 200, "{head}");
    read_archive(body.as_slice()).unwrap().state_bin
}

fn contains(bytes: &[u8], text: &str) -> bool {
    bytes.windows(text.len()).any(|w| w == text.as_bytes())
}

/// Waits until every server has the state of the leader, then compares them.
async fn same_state(agents: &[Agent], leader: usize) {
    let state = |a: &Agent| {
        let state = a.raft_log().reader().snapshot();
        let autopilot = state.autopilot_config().map(|c| **c);
        let meta = SnapshotMeta::new(1, state.index(), 0, Configuration::default(), 1);
        let bin = ronin_server::snapshot::save(&state, &meta, 0).unwrap();
        (state.index(), autopilot, bin)
    };
    for agent in agents {
        let same = async {
            while state(agent) != state(&agents[leader]) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        let same = tokio::time::timeout(Duration::from_secs(10), same).await;
        same.expect("the server ends at the leader's state");
    }
}

// req: SNAP-001, RFT-002, API-009 (raft restore Q7: a restore through the
// leader of three servers answers like that of one, and all have the restored
// jobs at the same index, without an election)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_reaches_every_server() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    voters(&agents[leader], 3).await;
    register(&agents[leader], "before").await;
    let term = |a: &Agent| a.raft_log().raft().metrics().borrow().current_term;
    let before: Vec<_> = agents.iter().map(term).collect();

    let r = put_snapshot(&agents[leader], &captured()).await;
    assert_eq!(r, (200, String::new()));
    register(&agents[leader], "after").await;
    for agent in &agents {
        for id in ["capture", "after"] {
            has_job(agent, id, 5).await;
        }
        let r = request(agent.http_addr, "GET", "/v1/job/before?stale", "").await;
        assert_eq!(status(&r), 404, "{r}");
        assert_eq!(archives(agent), 1);
    }
    same_state(&agents, leader).await;
    assert_eq!(agents.iter().map(term).collect::<Vec<_>>(), before);
    stop_all(agents).await;
}

// req: SNAP-001, WIRE-004, RFT-002 (raft restore Q8: a restore through a
// follower answers like one through the leader, also for an archive that no
// forwarded request could carry, and all servers have it, without an election)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_through_a_follower_reaches_every_server() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    voters(&agents[leader], 3).await;
    register(&agents[leader], "before").await;
    let term = |a: &Agent| a.raft_log().raft().metrics().borrow().current_term;
    let before: Vec<_> = agents.iter().map(term).collect();

    // What follows the gzip stream belongs to the file, and its hash.
    let mut large = captured();
    let more = (0..=MAX_VALUE).map(|i| u8::try_from((i >> 12) & 0xff).unwrap());
    large.extend(more);
    // The second time the leader has the archive already.
    for id in ["first", "second"] {
        let r = put_snapshot(&agents[follower(leader)], &large).await;
        assert_eq!(r, (200, String::new()));
        for gone in ["before", "first"] {
            let path = format!("/v1/job/{gone}");
            let r = request(agents[follower(leader)].http_addr, "GET", &path, "").await;
            assert_eq!(status(&r), 404, "{r}");
        }
        register(&agents[leader], id).await;
        for agent in &agents {
            for id in ["capture", id] {
                has_job(agent, id, 5).await;
            }
            assert_eq!(archives(agent), 1);
        }
        same_state(&agents, leader).await;
    }
    assert_eq!(agents.iter().map(term).collect::<Vec<_>>(), before);
    stop_all(agents).await;
}

// req: SNAP-001, WIRE-004, RFT-002 (raft hardening, Task 3: two archives restored
// at the same time through two servers: both are answered, one after the other is
// restored on every server, and the later one stays whole)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_restores_through_two_servers() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    voters(&agents[leader], 3).await;
    register(&agents[leader], "own").await;
    let (head, own) = snapshot(&agents[leader], "GET", "", b"").await;
    assert_eq!(status(&head), 200, "{head}");
    let followers = [(leader + 1) % 3, (leader + 2) % 3];
    // Through both followers, then through the leader and a follower.
    for [one, two] in [followers, [leader, followers[0]]] {
        register(&agents[leader], "before").await;
        let captured = captured();
        let both = async {
            tokio::join!(
                put_snapshot(&agents[one], &captured),
                put_snapshot(&agents[two], &own),
            )
        };
        let both = tokio::time::timeout(Duration::from_secs(20), both).await;
        let ok = (200, String::new());
        assert_eq!(both.expect("both are answered"), (ok.clone(), ok));
        same_state(&agents, leader).await;
        let jobs = json_at(&agents[leader], "/v1/jobs").await;
        let jobs = jobs.as_array().unwrap().iter();
        let jobs: Vec<_> = jobs.map(|j| j["ID"].as_str().unwrap()).collect();
        let captured = ["capture", "features", "features2"];
        assert!(jobs == captured || jobs == ["own"], "{jobs:?}");
        for agent in &agents {
            assert_eq!(archives(agent), 2);
        }
    }
    stop_all(agents).await;
}

/// The exchanges of the probe `snapshot-followers`.
fn probed() -> Vec<serde_json::Value> {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/api/probes/snapshot-followers.json"
    );
    let probe: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    probe["exchanges"].as_array().unwrap().clone()
}

// req: SNAP-001, API-003 (raft restore Q8: a follower refuses a bad archive
// itself, with the recorded texts: no server's log or directory gets anything)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bad_archive_through_a_follower_keeps_its_text() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    voters(&agents[leader], 3).await;
    let files = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fixtures/api/files/");
    let last = || {
        agents[leader]
            .raft_log()
            .raft()
            .metrics()
            .borrow()
            .last_log_index
    };
    let before = last();
    let exchanges = probed();
    let mut refused = 0;
    for step in &exchanges {
        let name = step["name"].as_str().unwrap();
        if !name.starts_with("follower-restore") || step["status"] != 500 {
            continue;
        }
        let archive = match step["request"]["archive"].as_str().unwrap() {
            "empty" => Vec::new(),
            "garbage" => b"garbage".to_vec(),
            "long-text" => b"this is not a snapshot archive, only text".to_vec(),
            "not-tar" => std::fs::read(format!("{files}not-tar.gz")).unwrap(),
            file => std::fs::read(format!("{files}{file}.snap")).unwrap(),
        };
        let (code, text) = put_snapshot(&agents[follower(leader)], &archive).await;
        let mut want = step["body"].as_str().unwrap().to_owned();
        if name == "follower-restore-no-sums" {
            // 2.0.7 names either file; `snapshot.toml` recorded this one.
            want = want.replace("\"state.bin\"", "\"meta.json\"");
        }
        assert_eq!((code, text), (500, want), "{name}");
        refused += 1;
    }
    assert_eq!(refused, 6);
    assert_eq!(last(), before);
    assert_eq!(agents.iter().map(archives).sum::<usize>(), 0);
    stop_all(agents).await;
}

// req: SNAP-001, SNAP-002, WIRE-004 (raft restore Q9: a save through a
// follower has each write acknowledged before it, though the follower learns of
// a commit only with the leader's next request; and never what only a Raft
// snapshot keeps)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_save_through_a_follower_has_every_acknowledged_write() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    voters(&agents[leader], 3).await;
    let variable = r#"{"Items": {"x": "in the clear"}}"#;
    let r = request(agents[leader].http_addr, "PUT", "/v1/var/a", variable).await;
    assert_eq!(status(&r), 200, "{r}");
    for n in 0..20 {
        let id = format!("written-{n}");
        register(&agents[leader], &id).await;
        let state = saved(&agents[follower(leader)], "").await;
        assert!(contains(&state, &id), "{id}");
        assert!(!contains(&state, "in the clear"));
    }
    let log = agents[follower(leader)].raft_log();
    assert_eq!(log.reader().snapshot().variables(None, "").count(), 1);
    stop_all(agents).await;
}

/// A filter that takes seconds over the job of [`slow_job`], for a URL: 256
/// distinct terms, each a search that fails only after the whole text.
fn slow_filter() -> String {
    let term = |n: usize| {
        let (key, chars) = (n % 16, 1000 + n / 16);
        format!(r"Meta.k{key} matches `[ -~][ -~]{{{chars}}}[\x01-\x05]`")
    };
    let filter = (0..256).map(term).collect::<Vec<_>>().join(" or ");
    let encoded = filter.bytes().map(|b| format!("%{b:02X}"));
    encoded.collect::<Vec<_>>().concat()
}

/// The register request of a job with long texts for half of the keys of
/// [`slow_filter`], which then takes about 4 s: longer than followers wait for
/// a leader.
fn slow_job() -> String {
    let mut body: serde_json::Value = serde_json::from_str(&register_body("slow")).unwrap();
    let texts = (0..8).map(|n| (format!("k{n}"), "a".repeat(1050).into()));
    body["Job"]["Meta"] = serde_json::Value::Object(texts.collect());
    body.to_string()
}

// req: API-005, RFT-002 (raft restore, Task 7: clients whose filters take
// seconds leave a leader of two threads the time to lead and to answer writes)
#[test]
fn a_slow_filter_costs_no_election() {
    let runtime = || {
        let mut runtime = tokio::runtime::Builder::new_multi_thread();
        runtime.worker_threads(2).enable_all().build().unwrap()
    };
    let servers = [(); 3].map(|()| runtime());
    let dirs = [(); 3].map(|()| tempfile::tempdir().unwrap());
    runtime().block_on(async {
        let mut agents: Vec<Agent> = Vec::new();
        for (n, name) in ["a", "b", "c"].into_iter().enumerate() {
            let join = agents.first().map(Agent::serf_addr);
            let args = args(name, dirs[n].path(), join);
            let agent = async move { Agent::start(&args, own_ports(), rng()).await };
            agents.push(servers[n].spawn(agent).await.unwrap().unwrap());
        }
        let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
        let addr = agents[leader].http_addr;
        let r = request(addr, "PUT", "/v1/jobs", &slow_job()).await;
        assert_eq!(status(&r), 200, "{r}");
        let terms = || {
            let term = |a: &Agent| a.raft_log().raft().metrics().borrow().current_term;
            agents.iter().map(term).collect::<Vec<_>>()
        };
        let before = terms();
        let path = format!("/v1/jobs?filter={}", slow_filter());
        let clients = [(); 8].map(|()| {
            let path = path.clone();
            tokio::spawn(async move { request(addr, "GET", &path, "").await })
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        let write = register(&agents[leader], "meanwhile");
        let written = tokio::time::timeout(Duration::from_secs(5), write).await;
        let meanwhile = clients.iter().any(|c| !c.is_finished());
        let mut answers = Vec::new();
        for client in clients {
            answers.push(client.await.unwrap());
        }
        assert_eq!(terms(), before, "no election");
        for r in answers {
            // One that waited long for the others is refused.
            assert!([200, 400].contains(&status(&r)), "{r}");
        }
        written.expect("the write is answered");
        assert!(meanwhile, "the filters took too little");
        stop_all(agents).await;
    });
}

// --- The warnings of the Raft library ---

/// Between the lines of the agents on stderr: from here on they stop.
const STOPPING: &str = "the test stops the servers";

/// Writes [`STOPPING`] to stderr, then stops `agents`.
async fn stop_marked(agents: Vec<Agent>) {
    use std::io::Write as _;
    std::io::stderr()
        .write_all(format!("{STOPPING}\n").as_bytes())
        .unwrap();
    stop_all(agents).await;
}

/// The warnings of openraft in `lines`: every line that starts with `raft: `,
/// but ronin's own.
fn warned(lines: &str) -> Vec<&str> {
    let raft = lines.lines().filter(|l| l.starts_with("raft: "));
    raft.filter(|l| !l.starts_with("raft: joined group "))
        .collect()
}

// req: RFT-002 (raft restore Task 5: three healthy servers form a group, take
// writes and a restore, change their leader and stop, all without a warning)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_healthy_cluster_shows_no_warning_of_raft() {
    if let Some(shown) = stderr_of("a_healthy_cluster_shows_no_warning_of_raft") {
        let (running, _) = shown.split_once(STOPPING).unwrap();
        assert!(running.contains("raft: joined group "), "{shown}");
        assert_eq!(warned(&shown), [""; 0], "{shown}");
        return;
    }
    let (_dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    voters(&agents[leader], 3).await;
    register(&agents[leader], "before").await;
    let r = put_snapshot(&agents[leader], &captured()).await;
    assert_eq!(r, (200, String::new()));
    let to = follower(leader);
    let path = "/v1/operator/raft/transfer-leadership?id=";
    let path = format!("{path}{}", uuid_of(&agents[to]));
    let r = request(agents[leader].http_addr, "PUT", &path, "").await;
    assert_eq!(status(&r), 200, "{r}");
    all_follow(&agents, agents[to].rpc_addr()).await;
    register(&agents[to], "after").await;
    for agent in &agents {
        has_job(agent, "after", 5).await;
    }
    // The leader last: it takes the others out of the group.
    let last = agents.remove(to);
    agents.push(last);
    stop_marked(agents).await;
}

// req: RFT-002, RFT-004 (raft restore Task 5: a server that is down is named
// once for each error, not with every try; one that comes back with its ID, but
// without its log, is reported: it has forgotten its vote and entries it
// confirmed)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_voter_that_lost_its_log_is_reported() {
    if let Some(shown) = stderr_of("a_voter_that_lost_its_log_is_reported") {
        let (running, _) = shown.split_once(STOPPING).unwrap();
        let lines = warned(running);
        let of = |part: &str| lines.iter().filter(|l| l.contains(part)).count();
        // One line for each error, not for each try: the open connection
        // may break first, then new ones are refused.
        let down = of("raft: error replication to target=");
        assert!((1..=2).contains(&down), "{shown}");
        assert_eq!(of(": follower log is reverted; "), 1, "{shown}");
        return;
    }
    let (dirs, mut agents) = three().await;
    let (f, ports, leader) = crash_a_follower(&mut agents).await;
    register(&agents[leader], "while-down").await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    let server = dirs[f].path().join("server");
    std::fs::remove_dir_all(server.join("snapshots")).unwrap();
    for lost in ["raft.db", "raft-group"] {
        std::fs::remove_file(server.join(lost)).unwrap();
    }
    let args = args(
        ["a", "b", "c"][f],
        dirs[f].path(),
        Some(agents[leader].serf_addr()),
    );
    let back = once_closed(|| Agent::start(&args, ports, rng())).await;
    has_job(&back, "while-down", 15).await;
    agents.push(back);
    stop_marked(agents).await;
}
