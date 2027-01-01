//! What the cluster tests that run agents share.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::net::SocketAddr;
use std::time::Duration;

use ronin::agent::{Agent, Ports};
use ronin_cli::AgentArgs;
use ronin_gossip::ServerPool;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use uuid::Uuid;

use super::pool::{raw_pool, rng, tags};
use super::support::own_ports;

// --- Three agents on loopback ---

/// The raw HTTP/1.1 response to `method path` with `body`.
pub async fn request(addr: SocketAddr, method: &str, path: &str, body: &str) -> String {
    request_with(addr, method, path, "", body).await
}

/// [`request`] with the header lines `headers` (each ending in CRLF).
pub async fn request_with(
    addr: SocketAddr,
    method: &str,
    path: &str,
    headers: &str,
    body: &str,
) -> String {
    let mut s = TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n{headers}Content-Length: {}\r\n\r\n{body}",
        body.len()
    );
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).await.unwrap();
    out
}

pub fn status(response: &str) -> u16 {
    response[9..12].parse().unwrap()
}

pub async fn json_at(agent: &Agent, path: &str) -> serde_json::Value {
    let r = request(agent.http_addr, "GET", path, "").await;
    serde_json::from_str(r.split_once("\r\n\r\n").unwrap().1).unwrap()
}

/// The recorded register request body for job `id` (scenario `jobs`).
pub fn register_body(id: &str) -> String {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/api/recorded/jobs.json"
    );
    let recorded: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    recorded["steps"][0]["request"]["body"]
        .to_string()
        .replace("fixture-jobs", id)
}

/// Server `name` on loopback in `dir`, expecting three, joining `join`.
pub fn args(name: &str, dir: &std::path::Path, join: Option<SocketAddr>) -> AgentArgs {
    AgentArgs {
        server: true,
        node: Some(name.into()),
        data_dir: Some(dir.to_str().unwrap().into()),
        bootstrap_expect: 3,
        bind: Some("127.0.0.1".into()),
        retry_join: join.iter().map(ToString::to_string).collect(),
        retry_interval: Duration::from_millis(200),
        ..AgentArgs::default()
    }
}

/// Three servers: `a`, then `b` and `c` joining `a`.
pub async fn three() -> ([tempfile::TempDir; 3], Vec<Agent>) {
    let dirs = [(); 3].map(|()| tempfile::tempdir().unwrap());
    let agents = three_in(&dirs).await;
    (dirs, agents)
}

/// [`three`] over `dirs`.
pub async fn three_in(dirs: &[tempfile::TempDir; 3]) -> Vec<Agent> {
    let a = Agent::start(&args("a", dirs[0].path(), None), own_ports(), rng())
        .await
        .unwrap();
    let join = Some(a.serf_addr());
    let mut agents = vec![a];
    for (n, name) in ["b", "c"].into_iter().enumerate() {
        let dir = dirs[n + 1].path();
        agents.push(
            Agent::start(&args(name, dir, join), own_ports(), rng())
                .await
                .unwrap(),
        );
    }
    agents
}

/// The JSON at `path`; null when `agent` answers something else, as the
/// status routes do after 5 s without a leader.
pub async fn polled(agent: &Agent, path: &str) -> serde_json::Value {
    let r = request(agent.http_addr, "GET", path, "").await;
    serde_json::from_str(body(&r)).unwrap_or_default()
}

/// What `agent` reports as the leader and its sorted peers; nothing while
/// it has no leader.
pub async fn view(agent: &Agent) -> (String, Vec<String>) {
    let leader = polled(agent, "/v1/status/leader").await;
    let peers = polled(agent, "/v1/status/peers").await;
    let mut peers: Vec<String> = peers
        .as_array()
        .into_iter()
        .flatten()
        .map(|p| p.as_str().unwrap().to_owned())
        .collect();
    peers.sort();
    (leader.as_str().unwrap_or_default().to_owned(), peers)
}

/// Waits up to `secs` until every one of `agents` names one leader among
/// them, lists exactly their RPC addresses as peers, and has the group's signing
/// key, whose entry would else come between two indexes of a test; the leader's
/// index.
pub async fn formed(agents: &[&Agent], secs: u64) -> usize {
    let mut want: Vec<String> = agents.iter().map(|a| a.rpc_addr().to_string()).collect();
    want.sort();
    let found = tokio::time::timeout(Duration::from_secs(secs), async {
        loop {
            let mut views = Vec::new();
            for agent in agents {
                views.push(view(agent).await);
            }
            let leader = &views[0].0;
            let keyed = |a: &&Agent| a.log().reader().snapshot().signing_key().is_some();
            let same =
                views.iter().all(|(l, p)| l == leader && *p == want) && agents.iter().all(keyed);
            if let Some(i) = agents
                .iter()
                .position(|a| a.rpc_addr().to_string() == *leader)
                .filter(|_| same)
            {
                return i;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    if let Ok(i) = found {
        return i;
    }
    let mut views = Vec::new();
    for agent in agents {
        views.push(view(agent).await);
    }
    panic!("no group of {want:?} within {secs} s: {views:?}");
}

/// Waits up to `secs` until job `id` reads 200 on `agent`, from its local
/// state.
pub async fn has_job(agent: &Agent, id: &str, secs: u64) {
    let path = format!("/v1/job/{id}?stale");
    tokio::time::timeout(Duration::from_secs(secs), async {
        while status(&request(agent.http_addr, "GET", &path, "").await) != 200 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{} has {id} within {secs} s", agent.rpc_addr()));
}

/// Registers job `id` through `leader`, which must take it.
pub async fn register(leader: &Agent, id: &str) {
    let r = request(leader.http_addr, "PUT", "/v1/jobs", &register_body(id)).await;
    assert_eq!(status(&r), 200, "{r}");
}

pub async fn stop_all(agents: Vec<Agent>) {
    for agent in agents {
        agent.stop().await.unwrap();
    }
}

/// The index of one of `agents` that is not `leader`.
pub fn follower(leader: usize) -> usize {
    usize::from(leader == 0)
}

// --- Crashes ---

/// Crashes a follower of `agents`, without a leave; its index, its
/// ports (HTTP ones are new on a restart), and the leader's index among
/// the rest.
#[allow(dead_code)] // not used by every binary that takes this module
pub async fn crash_a_follower(agents: &mut Vec<Agent>) -> (usize, Ports, usize) {
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let leader_rpc = agents[leader].rpc_addr();
    let f = follower(leader);
    let crashed = agents.remove(f);
    let ports = Ports {
        rpc: crashed.rpc_addr().port(),
        serf: crashed.serf_addr().port(),
        http: 0,
    };
    crashed.crash().await;
    let leader = agents
        .iter()
        .position(|a| a.rpc_addr() == leader_rpc)
        .unwrap();
    (f, ports, leader)
}

/// Waits up to 10 s until `agent`'s Raft has exactly `n` voters, no change
/// under way: openraft refuses the next one until the last is committed.
#[allow(dead_code)] // not used by every binary that takes this module
pub async fn voters(agent: &Agent, n: usize) {
    let raft = agent.raft_log().raft().clone();
    raft.wait(Some(Duration::from_secs(10)))
        .metrics(
            |m| {
                let config = m.membership_config.membership().get_joint_config();
                let done = m.last_applied >= *m.membership_config.log_id();
                done && config.len() == 1 && config[0].len() == n
            },
            "the voters",
        )
        .await
        .unwrap();
}

/// Joins a ronin-tagged member whose RPC port is closed to `agents[leader]`,
/// and waits until the leader has added it as a learner, which never catches up.
#[allow(dead_code)] // not used by every binary that takes this module
pub async fn ghost(agents: &[Agent], leader: usize, id: Uuid) -> ServerPool {
    // Port 1 is closed and never handed out: at a freed one, a fresh server
    // of another test would be taken into this group.
    let ghost = raw_pool("ghost.global", tags(id, "global", Some(1), 1)).await;
    ghost
        .join(&[agents[leader].serf_addr().to_string()])
        .await
        .unwrap();
    let learner = serde_json::json!(id.to_string());
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let v = json_at(&agents[leader], "/v1/operator/raft/configuration").await;
            if v["Servers"]
                .as_array()
                .unwrap()
                .iter()
                .any(|s| s["ID"] == learner)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the leader adds it as a learner");
    // openraft shows a membership before it is committed, and refuses the
    // next change until then.
    let raft = agents[leader].raft_log().raft().clone();
    let wait = raft.wait(Some(Duration::from_secs(10)));
    wait.metrics(
        |m| m.last_applied >= *m.membership_config.log_id(),
        "the learner is committed",
    )
    .await
    .unwrap();
    ghost
}

/// `(ID, Node)` of each server in `agent`'s Raft configuration, sorted.
pub async fn peer_rows(agent: &Agent) -> Vec<(String, String)> {
    let config = json_at(agent, "/v1/operator/raft/configuration?stale").await;
    let mut rows: Vec<(String, String)> = config["Servers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| {
            let f = |k: &str| s[k].as_str().unwrap().to_owned();
            (f("ID"), f("Node"))
        })
        .collect();
    rows.sort();
    rows
}

/// The value of header `name` (lower case) in the raw `response`.
#[allow(dead_code)] // not used by every binary that takes this module
pub fn header<'a>(response: &'a str, name: &str) -> &'a str {
    response
        .split("\r\n")
        .find_map(|l| {
            let (k, v) = l.split_once(": ")?;
            k.eq_ignore_ascii_case(name).then_some(v)
        })
        .unwrap_or_else(|| panic!("no {name} in {response}"))
}

/// The agent UUID of `agent`.
pub fn uuid_of(agent: &Agent) -> String {
    ronin::agent::read_or_create_node_id(agent.data_dir())
        .unwrap()
        .to_string()
}

/// The sorted agent UUIDs of `agents`.
#[allow(dead_code)] // not used by every binary that takes this module
pub fn uuids(agents: &[&Agent]) -> Vec<String> {
    let mut ids: Vec<String> = agents.iter().map(|a| uuid_of(a)).collect();
    ids.sort();
    ids
}

/// The sorted IDs of `agent`'s own Raft configuration.
#[allow(dead_code)] // not used by every binary that takes this module
pub async fn config_ids(agent: &Agent) -> Vec<String> {
    peer_rows(agent)
        .await
        .into_iter()
        .map(|(id, _)| id)
        .collect()
}

/// The body of the raw `response`.
pub fn body(response: &str) -> &str {
    response.split_once("\r\n\r\n").unwrap().1
}

/// The gossip status `agent` sees for the member with agent UUID `id`.
pub async fn gossip_status(agent: &Agent, id: &str) -> String {
    json_at(agent, "/v1/agent/members").await["Members"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["Tags"]["id"] == id)
        .map(|m| m["Status"].as_str().unwrap().to_owned())
        .unwrap_or_default()
}

/// Removes peer `id` through `agent`, which must answer within 15 s.
#[allow(dead_code)] // not used by every binary that takes this module
pub async fn remove_peer(agent: &Agent, id: &str) -> String {
    let path = format!("/v1/operator/raft/peer?id={id}");
    let answer = request(agent.http_addr, "DELETE", &path, "");
    tokio::time::timeout(Duration::from_secs(15), answer)
        .await
        .expect("remove-peer answers")
}

/// PUTs the autopilot configuration `config` (JSON) through `agent`.
#[allow(dead_code)] // not used by every binary that takes this module
pub async fn configure(agent: &Agent, config: &str) {
    let path = "/v1/operator/autopilot/configuration";
    let r = request(agent.http_addr, "PUT", path, config).await;
    assert_eq!(body(&r), "true", "{r}");
}

/// The fresh configuration with `CleanupDeadServers` `cleanup`,
/// `ServerStabilizationTime` 1 s, and `MinQuorum` `min_quorum`.
#[allow(dead_code)] // not used by every binary that takes this module
pub fn quick(cleanup: bool, min_quorum: u64) -> String {
    format!(
        r#"{{"CleanupDeadServers": {cleanup}, "LastContactThreshold": "200ms",
            "MaxTrailingLogs": 250, "MinQuorum": {min_quorum},
            "ServerStabilizationTime": "1s"}}"#
    )
}

/// Waits up to `secs` until `agent` sees member `id` as failed in gossip.
#[allow(dead_code)] // not used by every binary that takes this module
pub async fn failed(agent: &Agent, id: &str, secs: u64) {
    tokio::time::timeout(Duration::from_secs(secs), async {
        while gossip_status(agent, id).await != "failed" {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the crashed member fails in gossip");
}
