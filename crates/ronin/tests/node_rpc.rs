//! What a Go client calls on the RPC port, on a dev agent (WIRE-001,
//! WIRE-004; `docs/protocol/rpc.md` §1 to §4).

#![allow(clippy::unwrap_used, clippy::expect_used)] // test-only

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use kiyome_rpc::{Pool, TokioNet};
use ronin::agent::{Agent, Ports};
use ronin_cli::AgentArgs;
use ronin_rpc::{RAFT_BYTE, SESSION_BYTE, STREAM_BYTE, decode, encode, pool_config};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};

#[path = "../../ronin-server/tests/support/own_process.rs"]
mod own_process;

use own_process::stderr_of;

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

/// One direction of the recorded connection.
fn recorded(direction: &str) -> Vec<u8> {
    let conns = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/wire/rpc/nomad-2.0.7/conns"
    );
    std::fs::read(format!("{conns}/000.{direction}")).unwrap()
}

/// Reads yamux frames from `io` until their data has `len` bytes; the data.
async fn data(io: &mut (impl AsyncRead + Unpin), len: usize) -> Vec<u8> {
    let mut got = Vec::new();
    while got.len() < len {
        let mut head = [0; 12];
        io.read_exact(&mut head).await.unwrap();
        let [_, kind, .., a, b, c, d] = head;
        if kind == 0 {
            let more = u64::from(u32::from_be_bytes([a, b, c, d]));
            (&mut *io).take(more).read_to_end(&mut got).await.unwrap();
        }
    }
    got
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
        assert_eq!(pong, Ok(serde_json::json!({})));
    }
    let nope: Result<(), _> = client.call("Status.Nope", &()).await;
    assert_eq!(nope, Err("unknown method Status.Nope".into()));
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
