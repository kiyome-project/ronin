//! Serving the API on a listener (spec 03 ARC-3; jobs HTTP API plan
//! Task 14).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use axum::http::StatusCode;
use common::{get, send_raw, text};
use flate2::read::GzDecoder;
use ronin_http::answers::{ANSWER_BUDGET, Answers, ERR_NO_ROOM};
use ronin_http::connections::{Limits, MAX_CONNS_PER_CLIENT, WRITE_TIMEOUT};
use ronin_http::conventions::{accepted_coding, compress_answer};
use ronin_http::snapshot::ERR_STOPPING;
use ronin_http::{Api, StaticCluster, serve};
use ronin_state::StateStore;
use ronin_structs::Job;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

fn api() -> ronin_http::Api {
    let store = StateStore::new();
    ronin_http::Api {
        cluster: Arc::new(StaticCluster {
            leader: "127.0.0.1:4647".into(),
            peers: vec![],
            ..Default::default()
        }),
        ..common::api(&store)
    }
}

/// The raw HTTP/1.1 response to `GET path`.
async fn raw_get(addr: std::net::SocketAddr, path: &str) -> String {
    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(format!("GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).await.unwrap();
    out
}

// req: API-001 (the routes are served on a listener)
#[tokio::test]
async fn serves_the_routes() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let server = tokio::spawn(serve(listener, api(), Limits::default(), async {
        stopped.await.ok();
    }));
    let response = raw_get(addr, "/v1/status/leader").await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(response.ends_with("\"127.0.0.1:4647\""), "{response}");
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}

// req: API-001 (shutdown ends the server; no new connection is served)
#[tokio::test]
async fn stops_on_shutdown() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let server = tokio::spawn(serve(listener, api(), Limits::default(), async {
        stopped.await.ok();
    }));
    assert!(raw_get(addr, "/v1/jobs").await.starts_with("HTTP/1.1 200"));
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
    assert!(
        TcpStream::connect(addr).await.is_err(),
        "the listener is closed"
    );
}

// req: API-001 (a request in flight when shutdown comes still completes)
#[tokio::test]
async fn shutdown_lets_requests_in_flight_finish() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let server = tokio::spawn(serve(listener, api(), Limits::default(), async {
        stopped.await.ok();
    }));
    let body = r#"{"Job": {"ID": "x", "TaskGroups": [{"Name": "g", "Tasks": [{"Name": "t", "Driver": "raw_exec"}]}]}}"#;
    let (head, tail) = body.split_at(10);
    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(
        format!(
            "POST /v1/job/x/plan HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{head}",
            body.len()
        )
        .as_bytes(),
    )
    .await
    .unwrap();
    // Let the server start reading the request, then shut down mid-body.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    stop.send(()).unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    // serve waits for the request: an agent that returned here would exit
    // and cut it off.
    assert!(
        !server.is_finished(),
        "serve returned with a request in flight"
    );
    s.write_all(tail.as_bytes()).await.unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).await.unwrap();
    assert!(out.starts_with("HTTP/1.1 200"), "{out}");
    let done = tokio::time::timeout(std::time::Duration::from_secs(5), server).await;
    done.expect("serve returns after the drain")
        .unwrap()
        .unwrap();
}

/// A state with the job `big`, whose answer has a little over `size` bytes.
fn with_big_job(size: usize) -> StateStore {
    let mut store = StateStore::new();
    let mut txn = store.txn(5).unwrap();
    txn.upsert_job(Job {
        id: "big".into(),
        namespace: "default".into(),
        r#type: "service".into(),
        meta: Some([("m".to_owned(), "x".repeat(size))].into()),
        ..Default::default()
    });
    txn.commit();
    store
}

/// `api` served within `limits`: its address, and what stops it and waits.
async fn served(
    api: Api,
    limits: Limits,
) -> (
    SocketAddr,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let server = tokio::spawn(serve(listener, api, limits, async {
        stopped.await.ok();
    }));
    (addr, stop, server)
}

/// A connection that has sent `GET path` and stays open.
async fn asked(addr: SocketAddr, path: &str) -> TcpStream {
    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n").as_bytes())
        .await
        .unwrap();
    s
}

/// Waits until `done`, for 10 s at most.
async fn until(what: &str, done: impl Fn() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < Duration::from_secs(10), "{what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

const MIB: usize = 1 << 20;

fn write_timeout(millis: u64) -> Limits {
    Limits {
        write_timeout: Duration::from_millis(millis),
        ..Limits::default()
    }
}

// req: API-001 (request limits Q6: a client that does not read its answer is
// closed after the timeout, and its memory is free again)
#[tokio::test]
async fn a_client_that_does_not_read_is_closed() {
    let answers = Answers::new(64 * MIB);
    let api = Api {
        answers: answers.clone(),
        ..common::api(&with_big_job(40 * MIB))
    };
    let (addr, _stop, _server) = served(api, write_timeout(500)).await;
    let mut s = asked(addr, "/v1/job/big").await;
    until("the answer is charged", || answers.free() < 25 * MIB).await;
    let held = Instant::now();
    // No room for another one meanwhile.
    let refused = raw_get(addr, "/v1/job/big").await;
    assert!(refused.starts_with("HTTP/1.1 503 "), "{refused}");
    assert!(refused.ends_with(ERR_NO_ROOM), "{refused}");
    until("the memory is free again", || answers.free() == 64 * MIB).await;
    assert!(held.elapsed() > Duration::from_millis(300), "{held:?}");
    let mut got = Vec::new();
    let _ = s.read_to_end(&mut got).await;
    assert!(got.len() < 40 * MIB, "it was cut off");
    let answer = raw_get(addr, "/v1/job/big").await;
    assert!(answer.len() > 40 * MIB, "one that reads gets all of it");
}

// req: API-001 (Q6: a client that reads slowly keeps its connection: here 256
// KiB in each write timeout)
#[tokio::test]
async fn a_slow_reader_gets_its_answer() {
    let (addr, _stop, _server) =
        served(common::api(&with_big_job(24 * MIB)), write_timeout(1000)).await;
    let mut s = asked(addr, "/v1/job/big").await;
    let mut buf = vec![0; 32 << 10];
    let mut got = 0;
    let start = Instant::now();
    while got < 24 * MIB {
        // Eight reads in each of three timeouts, then what is left.
        if start.elapsed() < Duration::from_secs(3) {
            tokio::time::sleep(Duration::from_millis(125)).await;
        }
        let n = s.read_exact(&mut buf).await;
        got += n.unwrap_or_else(|e| panic!("{e} after {got} bytes, {:?}", start.elapsed()));
    }
}

// req: API-001, API-007, BQ-1 (Q6: the timeout is for bytes that cannot be
// sent; a stream without events, a blocking query and an idle connection
// outlive it)
#[tokio::test]
async fn idle_connections_stay_open() {
    let (api, _log, _clock) = common::leading_over(with_big_job(1));
    let (addr, _stop, _server) = served(api, write_timeout(200)).await;
    let mut stream = asked(addr, "/v1/event/stream").await;
    let mut query = asked(addr, "/v1/jobs?index=5&wait=5m").await;
    let mut idle = TcpStream::connect(addr).await.unwrap();
    tokio::time::sleep(Duration::from_millis(600)).await;
    let body = r#"{"Job":{"ID":"n","TaskGroups":[{"Name":"g","Tasks":[{"Name":"t","Driver":"raw_exec"}]}]}}"#;
    idle.write_all(
        format!(
            "PUT /v1/jobs HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
        .as_bytes(),
    )
    .await
    .unwrap();
    for (s, name, want) in [
        (&mut idle, "idle", "HTTP/1.1 200 OK"),
        (&mut query, "query", "\"ID\":\"n\""),
        (&mut stream, "stream", "\"Topic\":\"Job\""),
    ] {
        let mut got = String::new();
        let mut buf = [0; 4096];
        while !got.contains(want) {
            let read = tokio::time::timeout(Duration::from_secs(5), s.read(&mut buf)).await;
            let n = read.unwrap_or_else(|_| panic!("{name}: {got}")).unwrap();
            assert!(n > 0, "{name} is closed: {got}");
            got.push_str(&String::from_utf8_lossy(&buf[..n]));
        }
    }
}

// req: API-001 (Q6: the budget is for all answers that are held; a read
// without room is a 503, a write is answered, and an answer that is dropped
// gives its room back)
#[tokio::test]
async fn a_read_without_room_is_refused() {
    let (api, ..) = common::leading_over(with_big_job(100_000));
    let answers = Answers::new(150_000);
    let api = Api {
        answers: answers.clone(),
        ..api
    };
    let held = get(api.clone(), "/v1/job/big").await;
    assert_eq!(held.status(), StatusCode::OK);
    let left = answers.free();
    assert!(left < 50_000, "{left}");
    for uri in ["/v1/job/big", "/v1/jobs?meta=true", "/v1/job/big?pretty"] {
        let refused = get(api.clone(), uri).await;
        assert_eq!(refused.status(), StatusCode::SERVICE_UNAVAILABLE, "{uri}");
        assert_eq!(text(refused).await, ERR_NO_ROOM);
        assert_eq!(answers.free(), left, "{uri}");
    }
    let written = send_raw(api.clone(), "PUT", "/v1/namespace", br#"{"Name":"n"}"#).await;
    assert_eq!(written.status(), StatusCode::OK);
    drop(held);
    assert_eq!(answers.free(), 150_000);
    // Read to its end, too.
    text(get(api.clone(), "/v1/job/big").await).await;
    assert_eq!(answers.free(), 150_000);

    // One that asks for a whole budget and more has it alone.
    let small = Api {
        answers: Answers::new(50_000),
        ..api
    };
    let alone = get(small.clone(), "/v1/job/big").await;
    assert_eq!(alone.status(), StatusCode::OK);
    let refused = get(small.clone(), "/v1/job/big").await;
    assert_eq!(refused.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(text(alone).await.len() > 100_000);
    assert_eq!(small.answers.free(), 50_000);
}

// req: API-001, API-008 (Q6: a formatted answer counts formatted, and goes out
// as it is without room for that; a compressed one counts compressed)
#[tokio::test]
async fn a_converted_answer_is_charged_anew() {
    let mut api = common::api(&with_big_job(100_000));
    let plain = text(get(api.clone(), "/v1/job/big").await).await;
    let free = api.answers.free();
    assert_eq!(free, ANSWER_BUDGET);
    let formatted = get(api.clone(), "/v1/job/big?pretty").await;
    let held = free - api.answers.free();
    let formatted = text(formatted).await;
    assert_eq!(formatted.len(), held);
    assert!(held > plain.len());

    api.answers = Answers::new(150_000);
    let as_it_is = text(get(api.clone(), "/v1/job/big?pretty").await).await;
    assert_eq!(as_it_is, plain);

    let gzip = || {
        let request = axum::http::Request::get("/v1/job/big")
            .header("accept-encoding", "gzip")
            .body(axum::body::Body::empty())
            .unwrap();
        tower::ServiceExt::oneshot(ronin_http::router(api.clone()), request)
    };
    let zipped = gzip().await.unwrap();
    assert_eq!(zipped.headers()["content-encoding"], "gzip");
    let held = 150_000 - api.answers.free();
    let zipped = common::bytes(zipped).await;
    assert_eq!(zipped.len(), held);
    let mut unzipped = String::new();
    std::io::Read::read_to_string(&mut GzDecoder::new(&*zipped), &mut unzipped).unwrap();
    assert_eq!(unzipped, plain);
    assert_eq!(api.answers.free(), 150_000);
}

// req: API-001, API-008 (Q6: an answer whose room was taken while it was
// compressed is refused, with the headers of every answer; a write's, which is
// not charged, needs no room)
#[tokio::test]
async fn a_compressed_answer_can_lose_its_room() {
    let (api, ..) = common::leading_over(with_big_job(1000));
    let full = Api {
        answers: Answers::new(1000),
        ..api.clone()
    };
    let _held = get(full.clone(), "/v1/job/big").await;
    assert_eq!(full.answers.free(), 0);
    let gzip = ("accept-encoding".parse().unwrap(), "gzip".parse().unwrap());
    let gzip = accepted_coding(&[gzip].into_iter().collect());
    assert!(gzip.is_some());
    let answer = get(api, "/v1/job/big").await;
    let refused = compress_answer(&full.answers, gzip, answer).await;
    assert_eq!(refused.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(refused.headers()["vary"], "Accept-Encoding");
    assert_eq!(text(refused).await, ERR_NO_ROOM);
    let written = send_raw(full.clone(), "PUT", "/v1/namespace", br#"{"Name":"n"}"#).await;
    let written = compress_answer(&full.answers, gzip, written).await;
    assert_eq!(written.status(), StatusCode::OK);
    assert_eq!(written.headers()["content-encoding"], "gzip");
}

/// Opens a connection to `addr` from `from`.
async fn dial(from: &str, addr: SocketAddr) -> TcpStream {
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind(format!("{from}:0").parse().unwrap()).unwrap();
    socket.connect(addr).await.unwrap()
}

/// The status line of a `GET` on the open connection `s`.
async fn status_on(s: &mut TcpStream) -> String {
    // It may be closed already.
    let _ = s
        .write_all(b"GET /v1/status/leader HTTP/1.1\r\nHost: x\r\n\r\n")
        .await;
    let mut buf = [0; 1024];
    let n = s.read(&mut buf).await.unwrap_or(0);
    let got = String::from_utf8_lossy(&buf[..n]).into_owned();
    got.lines().next().unwrap_or_default().to_owned()
}

// req: API-001 (Q6; `limits.http_max_conns_per_client` of the agent
// configuration docs; the answer as recorded: sent at once, without a request)
#[tokio::test]
async fn one_address_has_100_connections() {
    let limits = Limits::default();
    assert_eq!(
        (limits.per_client, limits.write_timeout),
        (MAX_CONNS_PER_CLIENT, WRITE_TIMEOUT)
    );
    assert_eq!((MAX_CONNS_PER_CLIENT, WRITE_TIMEOUT.as_secs()), (100, 30));
    let (addr, _stop, _server) = served(api(), limits).await;
    let mut open = Vec::new();
    for _ in 0..100 {
        open.push(dial("127.0.0.1", addr).await);
    }
    for _ in 0..2 {
        let mut got = String::new();
        let mut over = dial("127.0.0.1", addr).await;
        let read = over.read_to_string(&mut got);
        let read = tokio::time::timeout(Duration::from_secs(5), read).await;
        read.expect("it is closed").unwrap();
        assert_eq!(
            got,
            "HTTP/1.1 429 Too Many Requests\r\nContent-Type: text/plain\r\n\
             Content-Length: 81\r\nConnection: close\r\n\r\nYour IP is issuing too many \
             concurrent connections, please rate limit your calls\n"
        );
    }
    let mut other = dial("127.0.0.2", addr).await;
    assert_eq!(status_on(&mut other).await, "HTTP/1.1 200 OK");
    for s in &mut open {
        assert_eq!(status_on(s).await, "HTTP/1.1 200 OK");
    }
    // One that is closed makes room, once the server has seen it.
    open.pop();
    let start = Instant::now();
    while status_on(&mut dial("127.0.0.1", addr).await).await != "HTTP/1.1 200 OK" {
        assert!(start.elapsed() < Duration::from_secs(5));
    }

    let none = Limits {
        per_client: 0,
        ..limits
    };
    let (addr, _stop, _server) = served(api(), none).await;
    for _ in 0..101 {
        open.push(dial("127.0.0.1", addr).await);
    }
    assert_eq!(status_on(open.last_mut().unwrap()).await, "HTTP/1.1 200 OK");
}

const SAVE: &str = "/v1/operator/snapshot";

/// A cluster that stops a save in the middle: it asks for Raft's numbers and
/// gets them once `go` has a permit.
#[derive(Debug)]
struct Gate {
    saving: AtomicUsize,
    go: tokio::sync::Semaphore,
}

impl ronin_http::ClusterStatus for Gate {
    fn leader(&self) -> String {
        "127.0.0.1:4647".into()
    }

    fn peers(&self) -> Vec<String> {
        Vec::new()
    }

    fn servers(&self) -> Vec<ronin_http::RaftServer> {
        Vec::new()
    }

    fn raft_stats(&self) -> ronin_server::worker::BoxFuture<'_, Option<ronin_http::RaftStats>> {
        Box::pin(async {
            self.saving.fetch_add(1, Ordering::SeqCst);
            self.go.acquire().await.unwrap().forget();
            None
        })
    }
}

// req: SNAP-001 (Q6: one save at a time; a client that goes away gives its
// turn back, and an agent that stops does not build those that wait)
#[tokio::test]
async fn saves_take_turns() {
    let gate = Arc::new(Gate {
        saving: AtomicUsize::new(0),
        go: tokio::sync::Semaphore::new(0),
    });
    let api = Api {
        cluster: Arc::clone(&gate) as Arc<dyn ronin_http::ClusterStatus>,
        ..common::api(&StateStore::new())
    };
    let answers = api.answers.clone();
    let (addr, stop, server) = served(api, Limits::default()).await;
    let saving = |n| {
        let gate = Arc::clone(&gate);
        async move {
            until("the next save begins", || {
                gate.saving.load(Ordering::SeqCst) == n
            })
            .await;
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(gate.saving.load(Ordering::SeqCst), n, "one at a time");
        }
    };
    let gone = asked(addr, SAVE).await;
    saving(1).await;
    let mut second = asked(addr, SAVE).await;
    saving(1).await;
    drop(gone);
    saving(2).await;
    let mut third = asked(addr, SAVE).await;
    saving(2).await;
    gate.go.add_permits(1);
    let mut buf = vec![0; 64 << 10];
    let n = second.read(&mut buf).await.unwrap();
    assert!(buf[..n].starts_with(b"HTTP/1.1 200 OK"));
    until("its memory is free again", || {
        answers.free() == ANSWER_BUDGET
    })
    .await;
    saving(3).await;

    let mut waiting = asked(addr, SAVE).await;
    saving(3).await;
    stop.send(()).unwrap();
    let n = waiting.read(&mut buf).await.unwrap();
    let refused = String::from_utf8_lossy(&buf[..n]).into_owned();
    assert!(refused.starts_with("HTTP/1.1 503 "), "{refused}");
    assert!(refused.ends_with(ERR_STOPPING), "{refused}");
    gate.go.add_permits(1);
    let n = third.read(&mut buf).await.unwrap();
    assert!(buf[..n].starts_with(b"HTTP/1.1 200 OK"));
    let done = tokio::time::timeout(Duration::from_secs(5), server).await;
    done.expect("it stops").unwrap().unwrap();
}
