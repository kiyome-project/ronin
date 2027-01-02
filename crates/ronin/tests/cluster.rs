//! Servers form one Raft group through the gossip pool (RFT-004, WIRE-005;
//! raft cluster plan Q9, Q10, Q12): forming, replication, restart and
//! readdressing.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::net::SocketAddr;
use std::time::Duration;

use kiyome_raft::log_store::RedbLogStore;
use kiyome_raft::openraft::ServerState;
use kiyome_rpc::{Pool, TokioNet};
use ronin::agent::{Agent, Ports};
use ronin_gossip::raft_id;
use ronin_rpc::{decode, encode, pool_config};
use ronin_server::raft::TypeConfig;
use ronin_structs::secret::Secret;
use ronin_structs::{
    AllocGetRequest, AllocGetResponse, AllocSignIdentitiesRequest, AllocSignIdentitiesResponse,
    AllocUpdateRequest, Allocation, AllocsGetRequest, AllocsGetResponse, GenericResponse,
    NodeClientAllocsResponse, NodeGetResponse, NodeRegisterRequest, NodeSpecificRequest,
    NodeUpdateResponse, NodeUpdateStatusRequest, TaskIdentityRequest,
};
use serde::Serialize;
use serde::de::DeserializeOwned;
use uuid::Uuid;

#[path = "support/cluster.rs"]
mod agents;
#[path = "support/pool.rs"]
mod pool;
#[path = "support/recorded.rs"]
mod recorded;
mod support;

use agents::{
    args, crash_a_follower, follower, formed, gossip_status, has_job, header, json_at, register,
    register_body, request, status, stop_all, three, three_in, uuid_of, voters,
};
use pool::rng;
use recorded::{SECRET, job, registration, runs_jobs};
use support::{once_closed, own_ports};

// req: RFT-004 (three servers with -bootstrap-expect=3 form one group)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_servers_form_one_group() {
    let (_dirs, agents) = three().await;
    formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    stop_all(agents).await;
}

// req: RFT-002, RFT-004 (raft safety Q1: a bootstrapper that crashed between
// storing its group's ID and initializing the group gossips no group when it
// is back, so the group still forms, also when it is no longer the lowest)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_file_of_a_crashed_bootstrap_stops_no_other() {
    let dirs = [(); 3].map(|()| tempfile::tempdir().unwrap());
    let server = dirs[0].path().join("server");
    std::fs::create_dir(&server).unwrap();
    drop(RedbLogStore::<TypeConfig>::open(server.join("raft.db")).unwrap());
    std::fs::write(server.join("raft-group"), format!("{:032x}\n", 7)).unwrap();
    std::fs::write(server.join("node-id"), Uuid::max().to_string()).unwrap();
    let agents = three_in(&dirs).await;
    formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    stop_all(agents).await;
}

// req: RFT-004 (a write on the leader is applied on every server)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_on_the_leader_is_applied_everywhere() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    register(&agents[leader], "everywhere").await;
    for agent in &agents {
        has_job(agent, "everywhere", 5).await;
    }
    stop_all(agents).await;
}

/// Restarts server `name` from `dir` on RPC port `rpc` (0: a new one),
/// joining `join`.
async fn restart(name: &str, dir: &std::path::Path, rpc: u16, join: SocketAddr) -> Agent {
    let ports = Ports { rpc, ..own_ports() };
    let args = args(name, dir, Some(join));
    once_closed(|| Agent::start(&args, ports, rng())).await
}

// req: RFT-004 (with one of three servers stopped the leader still commits;
// the stopped one catches up after its restart)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_of_three_servers_keep_committing() {
    let (dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let f = follower(leader);
    agents.remove(f).stop().await.unwrap();
    let leader = agents
        .iter()
        .position(|a| a.raft_log().raft().metrics().borrow().state.is_leader())
        .expect("still a leader");
    register(&agents[leader], "two-of-three").await;
    for agent in &agents {
        has_job(agent, "two-of-three", 5).await;
    }
    let name = ["a", "b", "c"][f];
    let back = restart(name, dirs[f].path(), 0, agents[leader].serf_addr()).await;
    has_job(&back, "two-of-three", 15).await;
    agents.push(back);
    formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    stop_all(agents).await;
}

// req: RFT-004 (a restarted server with existing state rejoins its group
// and never bootstraps another, even as the lowest Raft ID)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_server_rejoins_without_bootstrapping() {
    let (dirs, mut agents) = three().await;
    formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let mut ids = Vec::new();
    for agent in &agents {
        let id = json_at(agent, "/v1/agent/self").await["member"]["Tags"]["id"].clone();
        ids.push(raft_id(&Uuid::parse_str(id.as_str().unwrap()).unwrap()));
    }
    let lowest = (0..3).min_by_key(|&i| ids[i]).unwrap();
    agents.remove(lowest).stop().await.unwrap();
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    register(&agents[leader], "while-down").await;
    let name = ["a", "b", "c"][lowest];
    let back = restart(name, dirs[lowest].path(), 0, agents[leader].serf_addr()).await;
    agents.push(back);
    formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    has_job(&agents[2], "while-down", 15).await;
    stop_all(agents).await;
}

// req: RFT-004 (one of three servers crashes without leaving: a write on
// the leader still commits within 5 s)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crashed_server_does_not_stop_writes() {
    let (_dirs, mut agents) = three().await;
    let (_, _, leader) = crash_a_follower(&mut agents).await;
    tokio::time::timeout(Duration::from_secs(5), register(&agents[leader], "crashed"))
        .await
        .expect("the write commits within 5 s");
    for agent in &agents {
        has_job(agent, "crashed", 5).await;
    }
    stop_all(agents).await;
}

// req: RFT-004 (a crashed server that comes back on its RPC and serf
// address rejoins, catches up and is alive in gossip again)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crashed_server_rejoins_on_the_same_address() {
    let (dirs, mut agents) = three().await;
    let (f, ports, leader) = crash_a_follower(&mut agents).await;
    register(&agents[leader], "while-crashed").await;
    let join = agents[leader].serf_addr();
    // Gossip takes the crashed member back at its serf address.
    let args = args(["a", "b", "c"][f], dirs[f].path(), Some(join));
    let back = once_closed(|| Agent::start(&args, ports, rng())).await;
    has_job(&back, "while-crashed", 15).await;
    let id = uuid_of(&back);
    agents.push(back);
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    tokio::time::timeout(Duration::from_secs(15), async {
        while gossip_status(&agents[leader], &id).await != "alive" {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the rejoined member is alive");
    stop_all(agents).await;
}

/// Crashes a follower of three and brings it back on a new RPC port, with
/// a write while it is down when `behind`; asserts that within 15 s every
/// server lists the new address and a write reaches it there.
async fn readdressed(behind: bool) {
    let (dirs, mut agents) = three().await;
    let (f, ports, leader) = crash_a_follower(&mut agents).await;
    if behind {
        register(&agents[leader], "while-moving").await;
    }
    let join = agents[leader].serf_addr();
    // Gossip takes the crashed member back only at its serf address.
    let moved = Ports { rpc: 0, ..ports };
    let args = args(["a", "b", "c"][f], dirs[f].path(), Some(join));
    let back = once_closed(|| Agent::start(&args, moved, rng())).await;
    assert_ne!(back.rpc_addr().port(), ports.rpc);
    agents.push(back);
    // Every server lists the new address, the leader's configuration too.
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    register(&agents[leader], "readdressed").await;
    has_job(&agents[2], "readdressed", 5).await;
    stop_all(agents).await;
}

// req: RFT-004 (a crashed server that comes back on a new RPC port is
// readdressed within 15 s, and writes reach it there; also with a current
// log, since the leader readdresses it before it may call an election)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crashed_server_back_on_a_new_port_is_readdressed() {
    readdressed(false).await;
}

// req: RFT-004 (a moved server whose log is behind cannot win: the leader
// readdresses it)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_leader_readdresses_a_moved_server_behind_it() {
    readdressed(true).await;
}

// req: RFT-004 (a server that came back on a new RPC port and leads, here
// since the old leader had no majority to readdress it with, removes itself
// once a majority is up; the next leader adds it at its new address)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_on_a_new_port_readdresses_itself() {
    let (dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    voters(&agents[leader], 3).await;
    // One log everywhere, so the old leader votes for the moved server.
    let last = |a: &Agent| a.raft_log().raft().metrics().borrow().last_log_index;
    tokio::time::timeout(Duration::from_secs(5), async {
        while agents.iter().any(|a| last(a) != last(&agents[leader])) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("one log");
    let (mut agents, mut down) = (agents, Vec::new());
    for i in (0..3).rev().filter(|i| *i != leader) {
        let agent = agents.remove(i);
        let ports = Ports {
            rpc: agent.rpc_addr().port(),
            serf: agent.serf_addr().port(),
            http: 0,
        };
        agent.crash().await;
        down.push((i, ports));
    }
    // A server counts as up for 2 s after its last answer: until then the old
    // leader would try to readdress the moved one.
    let old = agents[0].raft_log();
    tokio::time::timeout(Duration::from_secs(10), async {
        while old.confirmed().unwrap() < Duration::from_millis(2500) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("no majority for 2.5 s");
    let join = agents[0].serf_addr();
    let start = async |i: usize, ports: Ports| {
        let args = args(["a", "b", "c"][i], dirs[i].path(), Some(join));
        once_closed(|| Agent::start(&args, ports, rng())).await
    };
    // No other server calls an election: the old leader still leads, the
    // third is down.
    let (i, ports) = down[0];
    let moved = start(i, Ports { rpc: 0, ..ports }).await;
    assert_ne!(moved.rpc_addr().port(), ports.rpc);
    let raft = moved.raft_log().raft().clone();
    raft.wait(Some(Duration::from_secs(10)))
        .state(ServerState::Leader, "the moved server leads")
        .await
        .unwrap();
    agents.push(moved);
    let (i, ports) = down[1];
    agents.push(start(i, ports).await);
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    assert_ne!(leader, 1, "the next leader added it");
    register(&agents[leader], "readdressed").await;
    has_job(&agents[1], "readdressed", 5).await;
    stop_all(agents).await;
}

/// `(status, workload_status)` of each of `agent`'s scheduler workers.
async fn workers(agent: &Agent) -> Vec<(String, String)> {
    json_at(agent, "/v1/agent/schedulers").await["schedulers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|w| {
            let s = |k: &str| w[k].as_str().unwrap().to_owned();
            (s("status"), s("workload_status"))
        })
        .collect()
}

// req: RFT-004 (plan Q12: scheduler workers run only on the leader, which
// pauses its share)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_runs_no_workers() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let paused = ("Paused".to_owned(), "Paused".to_owned());
    let cpus = std::thread::available_parallelism().unwrap().get();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let mut ok = true;
            for (i, agent) in agents.iter().enumerate() {
                let w = workers(agent).await;
                let want = if i == leader { cpus * 3 / 4 } else { cpus };
                ok &= w.len() == cpus && w.iter().filter(|s| **s == paused).count() == want;
            }
            if ok {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("followers pause every worker, the leader its share");
    stop_all(agents).await;
}

// req: RFT-006 (agent/self's commit_index is Raft's committed log ID, never
// below the applied index)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commit_index_is_the_committed_index() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    register(&agents[leader], "committed").await;
    for agent in &agents {
        has_job(agent, "committed", 5).await;
        let raft = agent.raft_log().raft().clone();
        let committed = || async {
            raft.with_raft_state(|s| s.committed.map_or(0, |id| id.index))
                .await
                .unwrap()
        };
        // The scheduler may still commit: compare at a moment the committed
        // ID stood still around the read.
        let (stats, got) = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let before = committed().await;
                let stats = json_at(agent, "/v1/agent/self").await["stats"]["raft"].clone();
                if committed().await == before {
                    return (stats, before);
                }
            }
        })
        .await
        .expect("the committed index stands still");
        let stat = |k: &str| -> u64 { stats[k].as_str().unwrap().parse().unwrap() };
        assert_eq!(stat("commit_index"), got, "{stats}");
        assert!(stat("commit_index") >= stat("applied_index"), "{stats}");
    }
    stop_all(agents).await;
}

// req: API-003, RFT-002 (raft safety Q7: a leader whose two followers crashed
// answers as a server without a leader, as recorded in `lost-quorum.json`:
// the 500 `No cluster leader` after 5 s, a stale read at once with an unknown
// leader and a growing last contact; with one follower back it leads again)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_that_lost_its_majority_answers_as_leaderless() {
    let (dirs, mut agents) = three().await;
    let (f, ports, leader) = crash_a_follower(&mut agents).await;
    register(&agents[leader], "kept").await;
    let lead = agents.remove(leader);
    agents.remove(0).crash().await;
    // Its last majority was at most this long ago.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let http = lead.http_addr;
    let contact = |r: &str| -> u64 { header(r, "x-nomad-lastcontact").parse().unwrap() };
    let stale = request(http, "GET", "/v1/job/kept?stale", "").await;
    assert_eq!(status(&stale), 200, "{stale}");
    assert_eq!(header(&stale, "x-nomad-knownleader"), "false");
    assert!(contact(&stale) >= 2000, "{stale}");
    let me = json_at(&lead, "/v1/agent/self").await;
    assert_eq!(me["stats"]["nomad"]["leader"], "false");
    let started = tokio::time::Instant::now();
    let body = register_body("lost");
    let answers = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(
            request(http, "GET", "/v1/jobs", ""),
            request(http, "GET", "/v1/jobs?index=1000&wait=1s", ""),
            request(http, "GET", "/v1/status/leader", ""),
            request(http, "GET", "/v1/status/peers", ""),
            request(http, "PUT", "/v1/jobs", &body),
        )
    });
    let (jobs, blocking, names, peers, write) = answers.await.expect("all are answered");
    assert!(started.elapsed() >= Duration::from_secs(5));
    for r in [jobs, blocking, names, peers, write] {
        assert_eq!(status(&r), 500, "{r}");
        assert!(r.ends_with("No cluster leader"), "{r}");
        assert!(!r.to_lowercase().contains("x-nomad-knownleader"), "{r}");
    }
    let later = request(http, "GET", "/v1/jobs?stale", "").await;
    assert!(contact(&later) >= contact(&stale) + 5000, "{later}");
    let args = args(["a", "b", "c"][f], dirs[f].path(), Some(lead.serf_addr()));
    let back = once_closed(|| Agent::start(&args, ports, rng())).await;
    tokio::time::timeout(Duration::from_secs(15), async {
        while status(&request(http, "GET", "/v1/jobs", "").await) != 200 {}
    })
    .await
    .expect("it has a majority again");
    let r = request(http, "GET", "/v1/jobs?stale", "").await;
    assert_eq!(header(&r, "x-nomad-knownleader"), "true", "{r}");
    assert_eq!(contact(&r), 0, "{r}");
    register(&lead, "found").await;
    has_job(&back, "found", 5).await;
    stop_all(vec![back, lead]).await;
}

/// What the server `at` answers to the registration `req`.
async fn register_node(
    at: &Agent,
    req: &NodeRegisterRequest,
) -> Result<NodeUpdateResponse, String> {
    call(at, "Node.Register", req).await
}

/// What the server `at` answers to `req`.
async fn call<Rep: DeserializeOwned>(
    at: &Agent,
    method: &str,
    req: &impl Serialize,
) -> Result<Rep, String> {
    let pool = Pool::new(TokioNet, pool_config(Duration::from_secs(20)));
    let addr = at.rpc_addr().to_string();
    let answer = pool.call(&addr, method, &encode(req)?).await;
    decode(&answer.map_err(|e| e.to_string())?)
}

// req: WIRE-001, WIRE-004 (a client registers its node with any server: a
// follower passes it on, and every server has the node; without a majority it
// is told so. The recorded node, whole, is the same after its way through the
// log: registered again, it writes nothing)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_registers_through_a_follower() {
    let mut req = registration().await;
    let node = format!("/v1/node/{}", req.node.as_ref().unwrap().id);
    let (_dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let through = register_node(&agents[follower(leader)], &req)
        .await
        .unwrap();
    let leads_at = agents[leader].rpc_addr().to_string();
    assert_eq!((through.index > 0, through.num_nodes), (true, 1));
    assert!(through.heartbeat_ttl > 0);
    assert_eq!(through.leader_rpc_addr, leads_at);
    let mut servers = through.servers.unwrap();
    servers.sort_by(|a, b| a.rpc_advertise_addr.cmp(&b.rpc_advertise_addr));
    let mut want: Vec<String> = agents.iter().map(|a| a.rpc_addr().to_string()).collect();
    want.sort();
    let servers = servers.into_iter().map(|s| s.rpc_advertise_addr);
    assert_eq!(servers.collect::<Vec<_>>(), want);
    let again = register_node(&agents[leader], &req).await.unwrap();
    assert_eq!((again.index, again.num_nodes), (0, 1));
    for agent in &agents {
        tokio::time::timeout(Duration::from_secs(10), async {
            while json_at(agent, "/v1/nodes?stale").await == serde_json::json!([]) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the node is everywhere");
        let node = json_at(agent, &format!("{node}?stale")).await;
        assert_eq!(node["SecretID"], "", "{node}");
    }

    let last = agents.remove(leader);
    for agent in agents {
        agent.crash().await;
    }
    req.node.as_mut().unwrap().name = "n2".into();
    let refused = register_node(&last, &req).await.unwrap_err();
    let texts = ["No cluster leader", "leadership lost while committing log"];
    assert!(texts.contains(&refused.as_str()), "{refused}");
    last.crash().await;
}

// req: WIRE-001, WIRE-005 (the leader crashes: a client that heartbeats through
// a follower is told that there is none, then goes on with the new one, with the
// identity that the old one signed; its node is `ready` in every look at a living server, and is not written)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_outlives_its_leader() {
    let mut req = registration().await;
    let node = req.node.as_mut().unwrap();
    node.status = "ready".into();
    let mut beat = NodeUpdateStatusRequest {
        region: "global".into(),
        node_id: node.id.clone(),
        status: "ready".into(),
        ..NodeUpdateStatusRequest::default()
    };
    let path = format!("/v1/node/{}?stale", node.id);
    let (_dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let registered = register_node(&agents[leader], &req).await.unwrap();
    let written = registered.index;
    beat.auth_token = registered.signed_identity.expect("an identity");
    for agent in &agents {
        tokio::time::timeout(Duration::from_secs(10), async {
            while json_at(agent, "/v1/nodes?stale").await == serde_json::json!([]) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the node is everywhere");
    }
    let lost = agents.remove(leader);
    let lost_at = lost.rpc_addr().to_string();
    let method = "Node.UpdateStatus";
    let before: NodeUpdateResponse = call(&agents[0], method, &beat).await.unwrap();
    assert_eq!((before.index, &before.leader_rpc_addr), (0, &lost_at));
    lost.crash().await;

    // Three heartbeats at the new leader.
    let mut after = 0;
    tokio::time::timeout(Duration::from_secs(30), async {
        while after < 3 {
            match call::<NodeUpdateResponse>(&agents[0], method, &beat).await {
                Ok(answer) => {
                    assert_eq!(answer.index, 0);
                    assert_ne!(answer.leader_rpc_addr, lost_at);
                    after += 1;
                }
                Err(why) => assert_eq!((why.as_str(), after), ("No cluster leader", 0)),
            }
            for agent in &agents {
                let node = json_at(agent, &path).await;
                let seen = (&node["Status"], &node["ModifyIndex"]);
                assert_eq!(seen, (&"ready".into(), &written.into()));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("a new leader answers");
    beat.force_identity_renewal = true;
    let renewed = call::<NodeUpdateResponse>(&agents[0], method, &beat).await;
    let renewed = renewed.unwrap();
    assert_eq!(renewed.index, 0, "signed by the same key");
    beat.auth_token = renewed.signed_identity.expect("a new one");
    for agent in &agents {
        call::<NodeUpdateResponse>(agent, method, &beat)
            .await
            .unwrap();
    }
    for agent in agents {
        agent.crash().await;
    }
}

// req: WIRE-001, WIRE-004 (reads that wait at a follower hold up nothing there:
// no registration, no heartbeat, and no long poll that goes on to the leader)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waiting_reads_hold_up_nothing_at_a_follower() {
    let mut req = registration().await;
    req.node.as_mut().unwrap().status = "ready".into();
    let id = req.node.as_ref().unwrap().id.clone();
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let at = &agents[follower(leader)];
    let seen = register_node(at, &req).await.unwrap().index;
    let addr = at.rpc_addr().to_string();
    let read = |allow_stale| {
        let req = NodeSpecificRequest {
            region: "global".into(),
            node_id: id.clone(),
            auth_token: SECRET.into(),
            min_query_index: seen,
            allow_stale,
            ..NodeSpecificRequest::default()
        };
        encode(&req).unwrap()
    };
    // More than one session holds.
    let pools = [(); 2].map(|()| Pool::new(TokioNet, pool_config(Duration::from_mins(1))));
    let pools = pools.map(std::sync::Arc::new);
    let mut reads = tokio::task::JoinSet::new();
    for n in 0..300 {
        let (pool, addr) = (pools[n % 2].clone(), addr.clone());
        let body = read(n % 10 == 0);
        reads.spawn(async move { pool.call(&addr, "Node.GetClientAllocs", &body).await });
    }
    let open = tokio::time::timeout(Duration::from_secs(1), reads.join_next()).await;
    assert!(open.is_err(), "they wait: {open:?}");

    let others = async {
        req.node.as_mut().unwrap().name = "another".into();
        register_node(at, &req).await.unwrap();
        let beat = NodeUpdateStatusRequest {
            region: "global".into(),
            node_id: id.clone(),
            auth_token: SECRET.into(),
            status: "ready".into(),
            ..NodeUpdateStatusRequest::default()
        };
        let beat = call::<NodeUpdateResponse>(at, "Node.UpdateStatus", &beat).await;
        beat.unwrap();
        let polled = "/v1/nodes?index=100000&wait=100ms";
        assert_eq!(json_at(at, polled).await[0]["Name"], "another");
    };
    tokio::select! {
        read = reads.join_next() => panic!("they wait: {read:?}"),
        others = tokio::time::timeout(Duration::from_secs(10), others) => {
            others.expect("nothing is held up");
        }
    }
    reads.shutdown().await;
    stop_all(agents).await;
}

/// The client of `node` reports to the server `through` that `alloc` runs, and
/// every server shows it; the index.
async fn reports_that_it_runs(
    agents: &[Agent],
    through: usize,
    (node, alloc): (&str, &str),
) -> u64 {
    let report = AllocUpdateRequest {
        region: "global".into(),
        auth_token: SECRET.into(),
        alloc: Some(vec![Allocation {
            id: alloc.into(),
            node_id: node.into(),
            client_status: "running".into(),
            ..Allocation::default()
        }]),
        ..AllocUpdateRequest::default()
    };
    let written = call::<GenericResponse>(&agents[through], "Node.UpdateAlloc", &report).await;
    let index = written.unwrap().index;
    for agent in agents {
        let path = format!("/v1/allocation/{alloc}?index={}", index - 1);
        assert_eq!(json_at(agent, &path).await["ClientStatus"], "running");
        has_one_of_each(agent, (node, alloc)).await;
    }
    index
}

/// `at` is asked for an identity of no task of `alloc`; how long ago it heard of its
/// leader.
async fn answers_what_it_cannot_sign(at: &Agent, token: &Secret, alloc: &str) -> i64 {
    let sign = AllocSignIdentitiesRequest {
        region: "global".into(),
        identities: Some(vec![TaskIdentityRequest {
            alloc_id: alloc.into(),
            ..TaskIdentityRequest::default()
        }]),
        auth_token: token.clone(),
        allow_stale: true,
        ..AllocSignIdentitiesRequest::default()
    };
    let answer = call::<AllocSignIdentitiesResponse>(at, "Alloc.SignIdentities", &sign).await;
    let answer = answer.unwrap();
    assert_eq!(answer.rejections.unwrap()[0].reason, "task not found");
    answer.last_contact
}

/// `at` is asked for `alloc` and for `node`, and for an ID that neither has.
async fn has_one_of_each(at: &Agent, (node, alloc): (&str, &str)) {
    for allow_stale in [true, false] {
        for (id, there) in [(alloc, true), (node, false)] {
            let ask = AllocGetRequest {
                region: "global".into(),
                alloc_id: id.into(),
                auth_token: SECRET.into(),
                allow_stale,
                ..AllocGetRequest::default()
            };
            let answer = call::<AllocGetResponse>(at, "Alloc.GetAlloc", &ask).await;
            assert_eq!(answer.is_ok_and(|a| a.alloc.is_some()), there, "{id}");
        }
        for (id, there) in [(node, true), (alloc, false)] {
            let ask = NodeSpecificRequest {
                region: "global".into(),
                node_id: id.into(),
                auth_token: SECRET.into(),
                allow_stale,
                ..NodeSpecificRequest::default()
            };
            let answer = call::<NodeGetResponse>(at, "Node.GetNode", &ask).await;
            let found = answer.unwrap().node;
            assert_eq!(found.is_some(), there, "{id}");
            assert!(found.is_none_or(|n| n.secret_id == Secret::default()));
        }
    }
}

// req: WIRE-001, WIRE-004 (every server tells a client that allows it of a new
// allocation from its own state; what may not be stale comes from the leader,
// also through a follower. What the client reports to a follower is written once
// for all. When the leader crashes, a read that waits at a follower goes on)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_server_tells_a_client_of_its_allocations() {
    let mut req = registration().await;
    let client = req.node.as_mut().unwrap();
    client.status = "ready".into();
    runs_jobs(client);
    let told = async |at: &Agent, req: NodeSpecificRequest| {
        call::<NodeClientAllocsResponse>(at, "Node.GetClientAllocs", &req).await
    };
    let (_dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let through = follower(leader);
    let registered = register_node(&agents[through], &req).await.unwrap();
    // Every server takes the identity that the leader signed.
    let token = registered.signed_identity.expect("an identity");
    let read = |seen, allow_stale| NodeSpecificRequest {
        region: "global".into(),
        node_id: req.node.as_ref().unwrap().id.clone(),
        auth_token: token.clone(),
        min_query_index: seen,
        allow_stale,
        ..NodeSpecificRequest::default()
    };
    // It may not have the node yet: then the leader is asked.
    let none = told(&agents[through], read(0, true)).await.unwrap();
    assert_eq!(none.allocs, Some(<_>::default()));

    let ((), strict, first, second, third) = tokio::join!(
        async {
            let r = request(agents[leader].http_addr, "PUT", "/v1/jobs", &job()).await;
            assert_eq!(status(&r), 200, "{r}");
        },
        told(&agents[through], read(none.index, false)),
        told(&agents[0], read(none.index, true)),
        told(&agents[1], read(none.index, true)),
        told(&agents[2], read(none.index, true)),
    );
    let strict = strict.unwrap();
    let allocs = strict.allocs.clone().unwrap();
    assert_eq!(allocs.len(), 1, "{strict:?}");
    for (at, told) in [first, second, third].into_iter().enumerate() {
        let told = told.unwrap();
        assert_eq!(told.last_contact == 0, at == leader, "{at}: {told:?}");
        assert_eq!((&told.allocs, told.index), (&strict.allocs, strict.index));
        assert!(told.known_leader);
        let fetch = AllocsGetRequest {
            region: "global".into(),
            alloc_i_ds: Some(allocs.keys().cloned().collect()),
            auth_token: token.clone(),
            min_query_index: allocs[0] - 1,
            allow_stale: true,
            ..AllocsGetRequest::default()
        };
        let whole = call::<AllocsGetResponse>(&agents[at], "Alloc.GetAllocs", &fetch).await;
        let whole = whole.unwrap();
        assert_eq!(whole.last_contact == 0, at == leader, "{at}");
        let whole = whole.allocs.unwrap();
        assert_eq!(whole.len(), 1);
        assert_eq!(Some(&whole[0].id), allocs.keys().next());
        assert_eq!(whole[0].job.as_ref().unwrap().id, "j");
        let tokens = whole[0].signed_identities.as_ref().unwrap();
        assert_eq!(tokens.keys().collect::<Vec<_>>(), ["t"]);
        let answered = answers_what_it_cannot_sign(&agents[at], &token, &whole[0].id).await;
        assert_eq!(answered == 0, at == leader, "{at}");
    }

    let alloc = allocs.keys().next().unwrap();
    let node_id = &req.node.as_ref().unwrap().id;
    let reported = reports_that_it_runs(&agents, through, (node_id, alloc)).await;

    let lost = agents.remove(leader);
    let mut waits = Box::pin(told(&agents[0], read(reported, true)));
    let crashed = async {
        lost.crash().await;
        // It answers again once there is a new leader.
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                match told(&agents[0], read(0, false)).await {
                    Ok(answer) => break assert_eq!(answer.allocs, strict.allocs),
                    Err(why) => assert_eq!(why, "No cluster leader"),
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("a new leader answers");
    };
    tokio::select! {
        told = &mut waits => panic!("{told:?}"),
        () = crashed => {}
    }
    // The leader that is there now purges the node.
    let path = format!("/v1/node/{}/purge", req.node.as_ref().unwrap().id);
    let r = request(agents[1].http_addr, "PUT", &path, "").await;
    assert_eq!(status(&r), 200, "{r}");
    let told = waits.await.unwrap();
    assert_eq!(told.allocs, Some(<_>::default()));
    // Else the last server waits for the commit of the purge's evaluation.
    let pending = "/v1/evaluations?filter=Status%3D%3D%22pending%22";
    tokio::time::timeout(Duration::from_secs(10), async {
        while json_at(&agents[1], pending).await != serde_json::json!([]) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the evaluation ran");
    for agent in agents {
        agent.crash().await;
    }
}
