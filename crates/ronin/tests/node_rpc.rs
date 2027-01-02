//! What a Go client calls on the RPC port, on a dev agent (WIRE-001,
//! WIRE-004; `docs/protocol/rpc.md` §1 to §4).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)] // test-only

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use kiyome_rpc::{Pool, TokioNet};
use ronin::agent::{Agent, Ports};
use ronin_cli::AgentArgs;
use ronin_rpc::{RAFT_BYTE, SESSION_BYTE, STREAM_BYTE, decode, encode, pool_config};
use ronin_server::nodes::{client_updates, decode_updates};
use ronin_structs::secret::Secret;
use ronin_structs::{
    AllocGetRequest, AllocGetResponse, AllocSignIdentitiesRequest, AllocUpdateRequest, Allocation,
    AllocsGetRequest, AllocsGetResponse, GenericResponse, NodeClientAllocsResponse,
    NodeGetResponse, NodeRegisterRequest, NodeServerInfo, NodeSpecificRequest, NodeUpdateResponse,
    NodeUpdateStatusRequest, TaskState,
};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};

#[path = "../../ronin-server/tests/support/own_process.rs"]
mod own_process;
#[path = "support/recorded.rs"]
mod recorded;

use own_process::stderr_of;
use recorded::{SECRET, data, job, recorded, registration, runs_jobs};

/// How long a test waits for an answer.
const WAIT: Duration = Duration::from_secs(20);

async fn start(ports: Ports) -> anyhow::Result<Agent> {
    let args = AgentArgs {
        dev: true,
        ..AgentArgs::default()
    };
    Agent::start(&args, ports, Arc::new(kiyome_core::SystemRng::with_seed(1))).await
}

/// A client of the server at `addr`.
struct Client {
    pool: Pool<TokioNet>,
    addr: String,
}

impl Client {
    fn new(addr: SocketAddr) -> Self {
        Self {
            pool: Pool::new(TokioNet, pool_config(WAIT)),
            addr: addr.to_string(),
        }
    }

    /// What `method` answers to `req`, or why it does not.
    async fn call<Req: Serialize, Rep: DeserializeOwned>(
        &self,
        method: &str,
        req: &Req,
    ) -> Result<Rep, String> {
        let reply = self.pool.call(&self.addr, method, &encode(req)?).await;
        decode(&reply.map_err(|e| e.to_string())?)
    }
}

// req: WIRE-001, WIRE-004 (the first bytes of a recorded Go client, the
// preamble, a stream, its byte and `Status.Ping`, get the recorded answer)
#[tokio::test]
async fn a_recorded_ping_gets_the_recorded_answer() {
    let sent = recorded("c2s");
    let mut rest = &sent[..];
    assert_eq!(rest.read_u8().await.unwrap(), SESSION_BYTE);
    // The stream's byte and the call's 198 bytes.
    let call = data(&mut rest, 199).await;
    assert_eq!(call.first(), Some(&STREAM_BYTE));
    let ping = &sent[..sent.len() - rest.len()];
    let answer = data(&mut &recorded("s2c")[..], 40).await;
    assert!(answer.ends_with(b"\xabStatus.Ping\x80"), "{answer:x?}");

    let agent = start(Ports::ephemeral()).await.unwrap();
    let mut client = TcpStream::connect(agent.rpc_addr()).await.unwrap();
    client.write_all(ping).await.unwrap();
    let got = tokio::time::timeout(WAIT, data(&mut client, answer.len())).await;
    assert_eq!(got.expect("an answer"), answer);
    drop(client);
    agent.stop().await.unwrap();
}

// req: WIRE-004 (a dev agent serves the session on its own RPC port, one
// call after another on a stream, and refuses a method it does not know)
#[tokio::test]
async fn a_dev_agent_answers_calls() {
    let agent = start(Ports::ephemeral()).await.unwrap();
    let client = Client::new(agent.rpc_addr());
    for _ in 0..2 {
        let pong = client.call("Status.Ping", &()).await;
        assert_eq!(pong, Ok(json!({})));
    }
    let nope: Result<(), _> = client.call("Status.Nope", &()).await;
    assert_eq!(nope, Err("unknown method Status.Nope".into()));
    agent.stop().await.unwrap();
}

/// What the agent's HTTP API answers to `method` `path`, whole.
async fn http(agent: &Agent, method: &str, path: &str, body: &str) -> String {
    let mut s = TcpStream::connect(agent.http_addr).await.unwrap();
    let len = body.len();
    let head = format!("{method} {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n");
    let req = format!("{head}Content-Length: {len}\r\n\r\n{body}");
    s.write_all(req.as_bytes()).await.unwrap();
    let mut answer = String::new();
    s.read_to_string(&mut answer).await.unwrap();
    answer
}

/// Whether `text` has a secret of a node, or an identity: each begins as `{"` does
/// in base64.
fn tells(text: &str) -> bool {
    text.contains("5ec2e700") || text.contains("eyJ")
}

async fn json_at(agent: &Agent, path: &str) -> Value {
    let answer = http(agent, "GET", path, "").await;
    assert!(!tells(&answer), "{answer}");
    serde_json::from_str(answer.split_once("\r\n\r\n").unwrap().1).unwrap()
}

// req: WIRE-001, SEC-004 (the recorded registration is answered as recorded and
// makes the recorded node; nothing shows its secret)
#[tokio::test]
async fn a_recorded_client_registers_its_node() {
    let agent = start(Ports::ephemeral()).await.unwrap();
    let client = Client::new(agent.rpc_addr());
    let mut req = registration().await;
    let id = req.node.as_ref().unwrap().id.clone();
    let answer: NodeUpdateResponse = client.call("Node.Register", &req).await.unwrap();
    let ttl = answer.heartbeat_ttl;
    assert!((10_000_000_000..=20_000_000_000).contains(&ttl), "{ttl}");
    let index = answer.index;
    assert!(index > 1, "after the agent's own first writes");
    let addr = agent.rpc_addr().to_string();
    assert!(answer.signed_identity.is_some(), "it says its version");
    let want = NodeUpdateResponse {
        heartbeat_ttl: ttl,
        index,
        signed_identity: answer.signed_identity.clone(),
        leader_rpc_addr: addr.clone(),
        node_modify_index: index,
        num_nodes: 1,
        scheduling_eligibility: "eligible".into(),
        servers: Some(vec![NodeServerInfo {
            datacenter: "dc1".into(),
            rpc_advertise_addr: addr,
            ..NodeServerInfo::default()
        }]),
        ..NodeUpdateResponse::default()
    };
    assert_eq!(answer, want);

    // Its heartbeat makes it `ready`. It registers again with that status: that is
    // written nowhere.
    req.node.as_mut().unwrap().status = "ready".into();
    let beat = heartbeat(&id);
    let ready: NodeUpdateResponse = client.call("Node.UpdateStatus", &beat).await.unwrap();
    assert!(ready.index > index);
    let same: NodeUpdateResponse = client.call("Node.Register", &req).await.unwrap();
    assert_eq!((same.index, same.node_modify_index), (0, 0));
    let node = json_at(&agent, &format!("/v1/node/{id}")).await;
    assert_eq!(
        (&node["SecretID"], &node["Status"]),
        (&json!(""), &json!("ready"))
    );
    assert_eq!(node["ModifyIndex"], json!(ready.index));
    let events = node["Events"].as_array().unwrap();
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0]["Message"], "Node registered");
    let filter = format!("/v1/nodes?filter=SecretID%3D%3D%22{SECRET}%22");
    assert_eq!(json_at(&agent, &filter).await, json!([]));

    // The Node events, from the first.
    let mut stream = TcpStream::connect(agent.http_addr).await.unwrap();
    let get = "GET /v1/event/stream?topic=Node&index=1 HTTP/1.1\r\nHost: x\r\n\r\n";
    stream.write_all(get.as_bytes()).await.unwrap();
    let mut seen = Vec::new();
    let both = async {
        while seen
            .windows(16)
            .filter(|w| w == b"NodeRegistration")
            .count()
            < 2
        {
            assert_ne!(stream.read_buf(&mut seen).await.unwrap(), 0);
        }
    };
    tokio::time::timeout(WAIT, both).await.expect("two events");
    let seen = String::from_utf8(seen).unwrap();
    assert!(seen.contains(&id) && !seen.contains("5ec2e700"), "{seen}");
    drop(stream);
    agent.stop().await.unwrap();
}

/// The heartbeat of the node `id`, which is `ready`.
fn heartbeat(id: &str) -> NodeUpdateStatusRequest {
    NodeUpdateStatusRequest {
        region: "global".into(),
        node_id: id.into(),
        auth_token: SECRET.into(),
        status: "ready".into(),
        ..NodeUpdateStatusRequest::default()
    }
}

// req: WIRE-001, SEC-004 (a client's heartbeats: `ready` after its registration
// is written at once, a further one not, and without its secret it is refused)
#[tokio::test]
async fn a_heartbeat_makes_a_node_ready() {
    let agent = start(Ports::ephemeral()).await.unwrap();
    let client = Client::new(agent.rpc_addr());
    let req = registration().await;
    let id = req.node.as_ref().unwrap().id.clone();
    let _: NodeUpdateResponse = client.call("Node.Register", &req).await.unwrap();
    let mut beat = heartbeat(&id);
    let method = "Node.UpdateStatus";
    let ready: NodeUpdateResponse = client.call(method, &beat).await.unwrap();
    let same: NodeUpdateResponse = client.call(method, &beat).await.unwrap();
    assert_eq!((same.index, same.node_modify_index), (0, 0));
    let node = json_at(&agent, &format!("/v1/node/{id}")).await;
    assert_eq!(
        (&node["Status"], &node["ModifyIndex"]),
        (&json!("ready"), &json!(ready.index))
    );
    beat.auth_token = "5ec2e700-0000-4000-8000-00000000dead".into();
    let refused: Result<NodeUpdateResponse, _> = client.call(method, &beat).await;
    assert_eq!(refused, Err("Permission denied".to_owned()));
    agent.stop().await.unwrap();
}

// req: WIRE-001 (a drained node whose client restarts stays drained)
#[tokio::test]
async fn a_drained_node_stays_drained() {
    let agent = start(Ports::ephemeral()).await.unwrap();
    let client = Client::new(agent.rpc_addr());
    let req = registration().await;
    let path = format!("/v1/node/{}", req.node.as_ref().unwrap().id);
    let _: NodeUpdateResponse = client.call("Node.Register", &req).await.unwrap();
    let body = r#"{"DrainSpec":{"Deadline":3600000000000},"MarkEligible":false}"#;
    let drained = http(&agent, "PUT", &format!("{path}/drain"), body).await;
    assert!(drained.starts_with("HTTP/1.1 200 "), "{drained}");
    let mut again = req.clone();
    again.node.as_mut().unwrap().status = "ready".into();
    let answer: NodeUpdateResponse = client.call("Node.Register", &again).await.unwrap();
    assert_eq!(answer.scheduling_eligibility, "ineligible");
    let node = json_at(&agent, &path).await;
    assert_eq!(node["SchedulingEligibility"], "ineligible");
    assert_ne!(node["LastDrain"], Value::Null);
    agent.stop().await.unwrap();
}

// req: WIRE-001 (a job that waits for a node gets the one that registers, once
// its heartbeat says that it is `ready`)
#[tokio::test]
async fn a_waiting_job_is_placed_on_a_new_node() {
    let agent = start(Ports::ephemeral()).await.unwrap();
    let taken = http(&agent, "PUT", "/v1/jobs", &job()).await;
    assert!(taken.starts_with("HTTP/1.1 200 "), "{taken}");
    let until = async |path: &str, done: fn(&Value) -> bool| {
        tokio::time::timeout(WAIT, async {
            while !done(&json_at(&agent, path).await) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect(path);
    };
    until("/v1/job/j/evaluations", |evals| {
        let evals = evals.as_array().unwrap();
        evals.iter().any(|e| e["Status"] == "blocked")
    })
    .await;
    let mut req = registration().await;
    let node = req.node.as_mut().unwrap();
    runs_jobs(node);
    let path = format!("/v1/node/{}/allocations", node.id);
    let beat = heartbeat(&node.id);
    let client = Client::new(agent.rpc_addr());
    let _: NodeUpdateResponse = client.call("Node.Register", &req).await.unwrap();
    assert_eq!(json_at(&agent, &path).await, json!([]));
    let _: NodeUpdateResponse = client.call("Node.UpdateStatus", &beat).await.unwrap();
    until(&path, |allocs| !allocs.as_array().unwrap().is_empty()).await;
    agent.stop().await.unwrap();
}

// req: WIRE-001, SEC-004 (plan Q8: a node over a limit and one with another
// secret are refused, and the server goes on)
#[tokio::test]
async fn a_refused_node_does_no_harm() {
    let agent = start(Ports::ephemeral()).await.unwrap();
    let client = Client::new(agent.rpc_addr());
    let register = async |req: &NodeRegisterRequest| {
        let answer: Result<NodeUpdateResponse, String> = client.call("Node.Register", req).await;
        answer.map(|a| a.num_nodes)
    };
    assert_eq!(register(&registration().await).await, Ok(1));
    let fresh = registration().await;
    let with_meta = |meta| {
        let mut req = fresh.clone();
        let node = req.node.as_mut().unwrap();
        node.id = "00000000-0000-4000-8000-000000000002".into();
        node.meta = Some(meta);
        req
    };
    let many = (0..10_001).map(|i| (i.to_string(), String::new()));
    let large = |size| [("k".to_owned(), "v".repeat(size))].into_iter().collect();
    let mut other = registration().await;
    other.node.as_mut().unwrap().secret_id = "5ec2e700-0000-4000-8000-00000000dead".into();
    for (req, want) in [
        (
            with_meta(many.collect()),
            "node has more than 10000 attributes and metadata",
        ),
        (with_meta(large(1 << 20)), "node is larger than 1 MiB"),
        (
            with_meta(large(8 << 20)),
            "request is larger than 1 MiB and 64 KiB",
        ),
        (
            other,
            "node secret ID does not match. Not registering node.",
        ),
    ] {
        assert_eq!(register(&req).await, Err(want.to_owned()));
    }
    assert_eq!(register(&with_meta(large(1 << 19))).await, Ok(2));
    agent.stop().await.unwrap();
}

/// The body after `method` in what was recorded in `direction`, whose last bytes
/// are the empty `NextToken` in an answer and the `SecretID` in a request.
fn body_of(direction: &str, method: &str, end: &[u8]) -> Vec<u8> {
    let recorded = recorded(direction);
    let after = |what: &[u8]| {
        let at = recorded.windows(what.len()).position(|w| w == what);
        at.unwrap() + what.len()
    };
    let rest = &recorded[after(method.as_bytes())..];
    let end = rest.windows(end.len()).position(|w| w == end).unwrap() + end.len();
    rest[..end].to_vec()
}

// req: WIRE-001 (the first read of the allocations of a recorded client's node
// gets the recorded answer, byte for byte; the next one, as it was recorded,
// waits)
#[tokio::test]
async fn a_recorded_read_gets_the_recorded_answer() {
    let method = "Node.GetClientAllocs";
    let agent = start(Ports::ephemeral()).await.unwrap();
    let client = Client::new(agent.rpc_addr());
    let req = registration().await;
    let _: NodeUpdateResponse = client.call("Node.Register", &req).await.unwrap();
    let mut read = body_of("c2s", method, b"\xa8SecretID\xda\0\x24");
    read.extend(SECRET.as_bytes());
    let mut read: NodeSpecificRequest = decode(&read).unwrap();
    read.auth_token = SECRET.into();
    assert_eq!((read.allow_stale, read.min_query_index), (false, 0));
    assert_eq!(read.node_id, req.node.as_ref().unwrap().id);
    let addr = agent.rpc_addr().to_string();
    let body = encode(&read).unwrap();
    let answer = client.pool.call(&addr, method, &body);
    let want = body_of("s2c", method, b"\xa9NextToken\xa0");
    assert_eq!(answer.await.unwrap(), want);

    (read.allow_stale, read.min_query_index) = (true, 1);
    let waits = client.call::<_, Value>(method, &read);
    let waits = tokio::time::timeout(Duration::from_millis(200), waits).await;
    assert!(waits.is_err(), "{waits:?}");
    agent.stop().await.unwrap();
}

/// What the client of node `id` reports once the task of `alloc` runs.
fn running(id: &str, alloc: &str) -> AllocUpdateRequest {
    let state = TaskState {
        state: "running".into(),
        ..TaskState::default()
    };
    AllocUpdateRequest {
        region: "global".into(),
        auth_token: SECRET.into(),
        alloc: Some(vec![Allocation {
            id: alloc.into(),
            node_id: id.into(),
            client_status: "running".into(),
            task_states: Some([("t".to_owned(), Some(state))].into_iter().collect()),
            ..Allocation::default()
        }]),
        ..AllocUpdateRequest::default()
    }
}

// req: WIRE-001 (every report of the recorded client, the smallest and the largest,
// is far below the limit of what a report may grow to)
#[test]
fn a_recorded_report_hardly_grows() {
    let sent = recorded("c2s");
    let method = b"Node.UpdateAlloc";
    let ends = b"\xa6Region\xa6global";
    let at = |from: usize, what: &[u8]| {
        let found = sent[from..].windows(what.len()).position(|w| w == what);
        found.map(|n| from + n + what.len())
    };
    let (mut from, mut sizes) = (0, Vec::new());
    while let Some(start) = at(from, method) {
        from = at(start, ends).unwrap();
        let body = &sent[start..from];
        let sent = decode_updates(body).unwrap().alloc.unwrap();
        let updates = client_updates(sent, body.len()).unwrap();
        assert_eq!(updates.len(), 1);
        let written = serde_json::to_vec(&updates).unwrap().len();
        assert!(written < body.len(), "{written} of {}", body.len());
        sizes.push(body.len());
    }
    sizes.sort_unstable();
    assert_eq!(sizes, [2010, 2339, 2339, 2413, 2708, 3517, 3517]);
}

// req: WIRE-001, API-002 (what a client reports is what the HTTP API shows of its
// allocation and of the job)
#[tokio::test]
async fn a_reported_status_is_shown() {
    let agent = start(Ports::ephemeral()).await.unwrap();
    let client = Client::new(agent.rpc_addr());
    let mut req = registration().await;
    let node = req.node.as_mut().unwrap();
    node.status = "ready".into();
    runs_jobs(node);
    let id = node.id.clone();
    let _: NodeUpdateResponse = client.call("Node.Register", &req).await.unwrap();
    http(&agent, "PUT", "/v1/jobs", &job()).await;
    let read = NodeSpecificRequest {
        region: "global".into(),
        node_id: id.clone(),
        auth_token: SECRET.into(),
        min_query_index: 1,
        ..NodeSpecificRequest::default()
    };
    let told: Value = client.call("Node.GetClientAllocs", &read).await.unwrap();
    let alloc = told["Allocs"].as_object().unwrap().keys().next().unwrap();
    let shown = async || {
        let alloc = json_at(&agent, &format!("/v1/allocation/{alloc}")).await;
        let summary = json_at(&agent, "/v1/job/j/summary").await;
        (
            alloc["ClientStatus"].clone(),
            alloc["TaskStates"]["t"]["State"].clone(),
            summary["Summary"]["g"]["Running"].clone(),
            alloc["ModifyIndex"].as_u64(),
        )
    };
    let mut update = running(&id, alloc);
    let answer: GenericResponse = client.call("Node.UpdateAlloc", &update).await.unwrap();
    let want = (
        json!("running"),
        json!("running"),
        json!(1),
        Some(answer.index),
    );
    assert_eq!(shown().await, want);
    let entry = &mut update.alloc.as_mut().unwrap()[0];
    entry.client_status = "complete".into();
    let answer: GenericResponse = client.call("Node.UpdateAlloc", &update).await.unwrap();
    let want = (
        json!("complete"),
        json!("running"),
        json!(0),
        Some(answer.index),
    );
    assert_eq!(shown().await, want);
    agent.stop().await.unwrap();
}

// req: WIRE-001, SEC-004 (what a client asks before a replacement starts: an
// allocation with its job and without identities, a node without its secret, and no
// error for an unknown node)
#[tokio::test]
async fn a_client_asks_for_one_allocation_and_one_node() {
    let agent = start(Ports::ephemeral()).await.unwrap();
    let client = Client::new(agent.rpc_addr());
    let mut req = registration().await;
    let node = req.node.as_mut().unwrap();
    node.status = "ready".into();
    runs_jobs(node);
    let id = node.id.clone();
    let _: NodeUpdateResponse = client.call("Node.Register", &req).await.unwrap();
    http(&agent, "PUT", "/v1/jobs", &job()).await;
    let mut ask = NodeSpecificRequest {
        region: "global".into(),
        node_id: id.clone(),
        auth_token: SECRET.into(),
        min_query_index: 1,
        ..NodeSpecificRequest::default()
    };
    let told: Value = client.call("Node.GetClientAllocs", &ask).await.unwrap();
    let alloc = told["Allocs"].as_object().unwrap().keys().next().unwrap();
    let mut fetch = AllocGetRequest {
        region: "global".into(),
        alloc_id: alloc.clone(),
        auth_token: SECRET.into(),
        ..AllocGetRequest::default()
    };
    let one: AllocGetResponse = client.call("Alloc.GetAlloc", &fetch).await.unwrap();
    let got = one.alloc.unwrap();
    assert_eq!((&got.id, got.modify_index), (alloc, one.index));
    assert_eq!(got.job.as_ref().unwrap().id, "j");
    assert_eq!(got.signed_identities, None);
    fetch.alloc_id = id.clone();
    let unknown = client.call::<_, Value>("Alloc.GetAlloc", &fetch).await;
    assert!(unknown.unwrap_err().contains("no allocation of this node"));

    ask.min_query_index = 0;
    let itself: NodeGetResponse = client.call("Node.GetNode", &ask).await.unwrap();
    let got = itself.node.unwrap();
    assert_eq!((&got.id, got.modify_index), (&id, itself.index));
    assert_eq!(got.secret_id, Secret::default());
    assert_eq!(got.attributes, req.node.unwrap().attributes);
    ask.node_id = alloc.clone();
    let unknown: NodeGetResponse = client.call("Node.GetNode", &ask).await.unwrap();
    assert_eq!((unknown.node, unknown.index), (None, itself.index));
    agent.stop().await.unwrap();
}

// req: SEC-004 (a node's secret, right or wrong, and the identities of the node and
// its tasks are in no answer of the HTTP API but the snapshot, in no event and in nothing that the agent prints)
#[test]
fn a_nodes_secret_is_shown_nowhere() {
    if let Some(shown) = stderr_of("a_nodes_secret_is_shown_nowhere") {
        assert!(!tells(&shown), "{shown}");
        return;
    }
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(show_everything());
}

#[allow(clippy::too_many_lines)] // a list
async fn show_everything() {
    let agent = start(Ports::ephemeral()).await.unwrap();
    let client = Client::new(agent.rpc_addr());
    let mut req = registration().await;
    let node = req.node.as_mut().unwrap();
    node.status = "ready".into();
    runs_jobs(node);
    let id = node.id.clone();
    let registered: NodeUpdateResponse = client.call("Node.Register", &req).await.unwrap();
    let identity = registered.signed_identity.expect("an identity");
    assert!(tells(identity.as_str()));
    http(&agent, "PUT", "/v1/jobs", &job()).await;
    let mut read = NodeSpecificRequest {
        region: "global".into(),
        node_id: id.clone(),
        auth_token: SECRET.into(),
        ..NodeSpecificRequest::default()
    };
    // Its first allocation, told as soon as it is there.
    let method = "Node.GetClientAllocs";
    let first: NodeClientAllocsResponse = client.call(method, &read).await.unwrap();
    read.min_query_index = first.index;
    let told: Value = client.call(method, &read).await.unwrap();
    let alloc = told["Allocs"].as_object().unwrap().keys().next();
    let alloc = alloc.expect("an allocation").clone();
    let mut fetch = AllocsGetRequest {
        region: "global".into(),
        alloc_i_ds: Some(vec![alloc.clone()]),
        auth_token: SECRET.into(),
        min_query_index: first.index,
        ..AllocsGetRequest::default()
    };
    let whole = client.call("Alloc.GetAllocs", &fetch).await;
    let whole: AllocsGetResponse = whole.unwrap();
    let got = &whole.allocs.as_ref().unwrap()[0];
    assert_eq!((&got.id, whole.index), (&alloc, got.modify_index));
    assert_eq!(got.job.as_ref().unwrap().id, "j");
    let tokens = got.signed_identities.as_ref().unwrap();
    assert!(tells(tokens["t"].as_str()), "the identity of its task");
    let mut shown = got.clone();
    shown.signed_identities = None;
    let shown = serde_json::to_string(&shown).unwrap();
    assert!(!tells(&shown), "{shown}");
    let evals = json_at(&agent, "/v1/evaluations").await;
    let eval = evals[0]["ID"].as_str().unwrap();
    let mut update = running(&id, &alloc);
    let _: GenericResponse = client.call("Node.UpdateAlloc", &update).await.unwrap();

    // Refused, each quoted by no answer.
    let wrong = "5ec2e700-0000-4000-8000-00000000dead";
    read.auth_token = wrong.into();
    fetch.auth_token = wrong.into();
    update.auth_token = wrong.into();
    let mut beat = heartbeat(&id);
    beat.auth_token = wrong.into();
    let mut other = req.clone();
    other.node.as_mut().unwrap().secret_id = wrong.into();
    // Its identity, with more behind it.
    let altered = Secret::from(format!("{}A", identity.as_str()));
    let sign = AllocSignIdentitiesRequest {
        auth_token: altered.clone(),
        ..AllocSignIdentitiesRequest::default()
    };
    let mut with_altered = req.clone();
    with_altered.auth_token = altered;
    let odd = json!({"Identities": SECRET, "AllocIDs": SECRET, "AllocID": [SECRET], "NodeID": 5, "SecretID": SECRET, "Status": [SECRET], "Node": SECRET, "Alloc": SECRET});
    for why in [
        client.call::<_, Value>(method, &read).await,
        client.call(method, &odd).await,
        client.call("Alloc.GetAllocs", &fetch).await,
        client.call("Alloc.GetAllocs", &odd).await,
        client.call("Alloc.GetAlloc", &fetch).await,
        client.call("Alloc.GetAlloc", &odd).await,
        client.call("Node.GetNode", &read).await,
        client.call("Node.GetNode", &odd).await,
        client.call("Node.UpdateStatus", &beat).await,
        client.call("Node.UpdateStatus", &odd).await,
        client.call("Node.UpdateAlloc", &update).await,
        client.call("Node.UpdateAlloc", &odd).await,
        client.call("Node.Register", &other).await,
        client.call("Node.Register", &with_altered).await,
        client.call("Node.Register", &odd).await,
        client.call("Alloc.SignIdentities", &odd).await,
        client.call("Alloc.SignIdentities", &sign).await,
    ] {
        let why = why.unwrap_err();
        assert!(!tells(&why), "{why}");
    }

    // `json_at` looks for the secret.
    let mut paths = Vec::from(
        [
            "nodes?resources=true&os=true",
            "allocations?resources=true&task_states=true",
            "evaluations",
            "deployments",
            "node/pools",
            "node/pool/default/nodes",
            "agent/self",
            "agent/members",
            "agent/servers",
            "agent/health",
            "agent/schedulers",
            "agent/schedulers/config",
            "metrics",
            "metrics?format=prometheus",
            "operator/raft/configuration",
            "operator/autopilot/health",
            "client/stats",
            "client/metadata",
            "agent/monitor",
            "agent/pprof/profile",
        ]
        .map(str::to_owned),
    );
    paths.extend([
        format!("node/{id}"),
        format!("node/{id}/allocations"),
        format!("allocation/{alloc}"),
        format!("evaluation/{eval}"),
        format!("evaluation/{eval}/allocations"),
        format!("client/stats?node_id={id}"),
        format!("client/metadata?node_id={id}"),
        format!("client/allocation/{alloc}/stats"),
        format!("client/fs/ls/{alloc}"),
        format!("client/fs/logs/{alloc}?task=t&type=stdout"),
        "job/j/allocations?all=true".into(),
        "job/j/evaluations".into(),
    ]);
    for path in paths {
        let answer = http(&agent, "GET", &format!("/v1/{path}"), "").await;
        assert!(!tells(&answer), "{path}: {answer}");
        let missing = answer.starts_with("HTTP/1.1 404 ");
        let unserved =
            path.contains("client/") || path.contains("monitor") || path.contains("pprof");
        assert_eq!(missing, unserved, "{path}: {answer}");
    }
    for (method, path, body) in [
        (
            "PUT",
            "/v1/search",
            json!({"Prefix": id, "Context": "nodes"}),
        ),
        (
            "PUT",
            "/v1/search",
            json!({"Prefix": SECRET, "Context": "all"}),
        ),
        (
            "PUT",
            "/v1/search/fuzzy",
            json!({"Text": "5ec2e700", "Context": "all"}),
        ),
        (
            "PUT",
            &format!("/v1/node/{id}/eligibility"),
            json!({"Eligibility": "ineligible"}),
        ),
        (
            "PUT",
            &format!("/v1/node/{id}/drain"),
            json!({"DrainSpec": {"Deadline": 1}}),
        ),
        ("PUT", &format!("/v1/node/{id}/evaluate"), json!({})),
        ("PUT", &format!("/v1/node/{id}/purge"), json!({})),
    ] {
        let answer = http(&agent, method, path, &body.to_string()).await;
        assert!(!tells(&answer), "{path}: {answer}");
    }

    // Every event so far, up to the purge.
    let mut stream = TcpStream::connect(agent.http_addr).await.unwrap();
    let get = "GET /v1/event/stream?topic=*&index=1 HTTP/1.1\r\nHost: x\r\n\r\n";
    stream.write_all(get.as_bytes()).await.unwrap();
    let mut seen = Vec::new();
    let all = async {
        while !String::from_utf8_lossy(&seen).contains("NodeDeregistration") {
            assert_ne!(stream.read_buf(&mut seen).await.unwrap(), 0);
        }
    };
    tokio::time::timeout(WAIT, all).await.expect("the purge");
    let seen = String::from_utf8_lossy(&seen);
    assert!(seen.contains(&id) && !tells(&seen), "{seen}");
    assert!(seen.contains("\"AllocationUpdated\""), "{seen}");
    drop(stream);
    agent.stop().await.unwrap();
}

// req: WIRE-005 (a dev agent has no Raft peers: it closes a connection that
// starts with ronin's Raft byte at once, as with any byte it does not know)
#[test]
fn a_dev_agent_takes_no_raft_connection() {
    if let Some(shown) = stderr_of("a_dev_agent_takes_no_raft_connection") {
        let line = ": unrecognized RPC byte 0x52";
        let line = shown.lines().find(|l| l.ends_with(line)).expect(&shown);
        assert!(line.starts_with("rpc: refused 127.0.0.1:"), "{line}");
        return;
    }
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let agent = start(Ports::ephemeral()).await.unwrap();
        let mut peer = TcpStream::connect(agent.rpc_addr()).await.unwrap();
        peer.write_all(&[RAFT_BYTE]).await.unwrap();
        let mut answer = Vec::new();
        let closed = tokio::time::timeout(WAIT, peer.read_to_end(&mut answer)).await;
        closed.expect("closed at once").unwrap();
        assert_eq!(answer, b"");
        agent.stop().await.unwrap();
    });
}

// req: ARC-1 (a taken RPC port fails the start of a dev agent, naming the
// address)
#[tokio::test]
async fn a_taken_rpc_port_fails_the_start() {
    let taken = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = taken.local_addr().unwrap();
    let ports = Ports {
        rpc: addr.port(),
        ..Ports::ephemeral()
    };
    let err = format!("{:#}", start(ports).await.unwrap_err());
    assert!(err.starts_with(&format!("binding {addr}: ")), "{err}");
}
