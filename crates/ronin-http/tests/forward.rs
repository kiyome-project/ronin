//! A follower forwards requests to the leader (WIRE-004; raft operations
//! plan Q3).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use std::io::Read;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Body;
use axum::http::Request;
use common::{bytes, get, send_raw, text};
use ronin_fsm::ArchiveStateError;
use ronin_fsm::archive::{ArchiveError, read_archive};
use ronin_http::forward::{ERR_NOT_FORWARDED, Forwarded, LEADER_WAIT, Local};
use ronin_http::snapshot::{CATCH_UP_WAIT, ERR_BEHIND};
use ronin_http::{Api, ClusterStatus, Forwarder, RaftServer, router};
use ronin_rpc::{ArchiveId, ERR_TIMED_OUT, ERR_TOO_LARGE, HttpRequest, HttpResponse, MAX_VALUE};
use ronin_server::commit::{Applied, Write};
use ronin_server::log::{Log, LogError};
use ronin_server::snapshot::RestoreError;
use ronin_server::worker::BoxFuture;
use ronin_state::{StateReader, StateStore};
use tower::ServiceExt as _;

/// A [`Forwarder`] that records what it forwards and answers `answer`.
#[derive(Debug)]
struct Counting {
    leader: Option<String>,
    answer: Result<HttpResponse, String>,
    seen: Mutex<Vec<HttpRequest>>,
}

impl Forwarder for Counting {
    fn leader(&self) -> Option<String> {
        self.leader.clone()
    }

    fn forward(&self, req: HttpRequest) -> BoxFuture<'_, Result<HttpResponse, String>> {
        self.seen.lock().unwrap().push(req);
        Box::pin(std::future::ready(self.answer.clone()))
    }

    fn restore(&self, _: ArchiveId) -> BoxFuture<'_, Result<u64, String>> {
        unreachable!()
    }

    fn index(&self) -> BoxFuture<'_, Result<u64, String>> {
        Box::pin(std::future::ready(Ok(0)))
    }
}

fn leader_answers(answer: Result<HttpResponse, String>) -> Arc<Counting> {
    Arc::new(Counting {
        leader: Some("10.0.0.1:4647".into()),
        answer,
        seen: Mutex::default(),
    })
}

fn ok(body: &[u8]) -> HttpResponse {
    HttpResponse {
        status: 200,
        headers: vec![
            ("content-type".into(), "application/json".into()),
            ("x-nomad-index".into(), "42".into()),
        ],
        body: body.to_vec(),
    }
}

fn api_with(forwarder: &Arc<Counting>) -> Api {
    Api {
        forwarder: Some(Arc::clone(forwarder) as Arc<dyn Forwarder>),
        ..common::api(&StateStore::new())
    }
}

fn forwarded(f: &Counting) -> usize {
    f.seen.lock().unwrap().len()
}

// req: WIRE-004 (a consistent read on a follower is the leader's answer,
// index and all)
#[tokio::test]
async fn a_consistent_read_is_the_leaders_answer() {
    let f = leader_answers(Ok(ok(b"[]")));
    let r = get(api_with(&f), "/v1/jobs?prefix=a").await;
    assert_eq!(r.status(), 200);
    assert_eq!(r.headers()["x-nomad-index"], "42");
    assert_eq!(r.headers()["vary"], "Accept-Encoding");
    assert_eq!(bytes(r).await, b"[]");
    let seen = f.seen.lock().unwrap();
    assert_eq!(seen[0].method, "GET");
    assert_eq!(seen[0].path_and_query, "/v1/jobs?prefix=a");
}

// req: WIRE-004 (a stale read is answered from the local state, with no
// RPC; `stale` set to a Go false is no stale read)
#[tokio::test]
async fn a_stale_read_is_answered_locally() {
    let f = leader_answers(Ok(ok(b"forwarded")));
    for uri in ["/v1/jobs?stale", "/v1/jobs?stale=", "/v1/jobs?stale=true"] {
        let r = get(api_with(&f), uri).await;
        assert_eq!(text(r).await, "[]", "{uri}");
    }
    assert_eq!(forwarded(&f), 0);
    for uri in ["/v1/jobs?stale=false", "/v1/jobs?stale=0"] {
        assert_eq!(text(get(api_with(&f), uri).await).await, "forwarded");
    }
    assert_eq!(forwarded(&f), 2);
}

// req: WIRE-004 (the agent, status, event stream, snapshot, metrics and
// regions routes answer locally; so does all outside /v1/)
#[tokio::test]
async fn local_routes_are_never_forwarded() {
    let f = leader_answers(Ok(ok(b"forwarded")));
    for uri in [
        "/v1/agent/self",
        "/v1/status/leader",
        "/v1/metrics",
        "/v1/regions",
        "/v1/operator/snapshot",
        "/ui/",
        "/v1",
    ] {
        let r = get(api_with(&f), uri).await;
        assert_ne!(bytes(r).await, b"forwarded", "{uri}");
    }
    assert_eq!(forwarded(&f), 0);
    // The event stream would never end; its refused method shows it local.
    let r = router(api_with(&f))
        .oneshot(
            Request::delete("/v1/event/stream")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_ne!(text(r).await, "forwarded");
    assert_eq!(forwarded(&f), 0);
    // Not under them: forwarded.
    let r = get(api_with(&f), "/v1/operator/raft/configuration").await;
    assert_eq!(text(r).await, "forwarded");
}

// req: WIRE-004 (a request that was forwarded once is answered where it
// arrives, never forwarded again: the leader's `Local::answer` marks it with
// `Forwarded`, and a request with the mark is answered locally, a write on
// a server that does not lead as the 500 `No cluster leader`)
#[tokio::test]
async fn a_forwarded_request_is_not_forwarded_again() {
    let f = leader_answers(Ok(ok(b"forwarded")));
    let (api, _log) = common::writable_api();
    let api = Api {
        forwarder: Some(Arc::clone(&f) as Arc<dyn Forwarder>),
        ..api
    };
    let mut marked = Request::put("/v1/system/gc").body(Body::empty()).unwrap();
    marked.extensions_mut().insert(Forwarded);
    let r = router(api.clone()).oneshot(marked).await.unwrap();
    assert_eq!(r.status(), 500);
    assert_eq!(text(r).await, "No cluster leader");
    assert_eq!(forwarded(&f), 0);
    let answer = Local::new(api)
        .answer(HttpRequest {
            method: "PUT".into(),
            path_and_query: "/v1/system/gc".into(),
            ..HttpRequest::default()
        })
        .await;
    assert_eq!(answer.status, 500);
    assert_eq!(answer.body, b"No cluster leader");
    assert_eq!(forwarded(&f), 0);
}

// req: WIRE-004 (a client's `X-Ronin-Forwarded` header is no mark: the
// follower still forwards the request)
#[tokio::test]
async fn a_client_cannot_forge_the_forwarded_mark() {
    let f = leader_answers(Ok(ok(b"forwarded")));
    let r = router(api_with(&f))
        .oneshot(
            Request::get("/v1/jobs")
                .header("x-ronin-forwarded", "1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(text(r).await, "forwarded");
    assert_eq!(forwarded(&f), 1);
}

// req: WIRE-004 (`stale` keeps only GET and HEAD on the follower: a stale
// write is forwarded)
#[tokio::test]
async fn stale_keeps_only_reads_local() {
    let f = leader_answers(Ok(ok(b"forwarded")));
    let put = Request::put("/v1/system/gc?stale").body(Body::empty());
    let r = router(api_with(&f)).oneshot(put.unwrap()).await.unwrap();
    assert_eq!(text(r).await, "forwarded");
    assert_eq!(forwarded(&f), 1);
    assert_eq!(text(get(api_with(&f), "/v1/jobs?stale").await).await, "[]");
    let head = Request::head("/v1/jobs?stale").body(Body::empty());
    let _ = router(api_with(&f)).oneshot(head.unwrap()).await.unwrap();
    assert_eq!(forwarded(&f), 1);
}

/// A follower that knows the leader `leader` (`None`: no leader), the same
/// to its cluster and its forwarder, which answers `forwarded`.
#[derive(Debug, Default)]
struct Follower {
    leader: Mutex<Option<String>>,
    seen: Mutex<Vec<HttpRequest>>,
    /// The archives it was asked to have restored.
    restored: Mutex<Vec<ArchiveId>>,
    /// What the leader answers to a restore, or for its index.
    index: Mutex<Option<Result<u64, String>>>,
}

impl ClusterStatus for Follower {
    fn leader(&self) -> String {
        self.leader.lock().unwrap().clone().unwrap_or_default()
    }

    fn peers(&self) -> Vec<String> {
        self.leader.lock().unwrap().iter().cloned().collect()
    }

    fn servers(&self) -> Vec<RaftServer> {
        Vec::new()
    }

    fn last_contact(&self) -> Duration {
        Duration::from_millis(330_655)
    }
}

impl Forwarder for Follower {
    fn leader(&self) -> Option<String> {
        self.leader.lock().unwrap().clone()
    }

    fn forward(&self, req: HttpRequest) -> BoxFuture<'_, Result<HttpResponse, String>> {
        self.seen.lock().unwrap().push(req);
        Box::pin(std::future::ready(Ok(ok(b"forwarded"))))
    }

    fn restore(&self, archive: ArchiveId) -> BoxFuture<'_, Result<u64, String>> {
        self.restored.lock().unwrap().push(archive);
        self.index()
    }

    fn index(&self) -> BoxFuture<'_, Result<u64, String>> {
        let answer = self.index.lock().unwrap().clone();
        Box::pin(async {
            match answer {
                Some(answer) => answer,
                None => std::future::pending().await,
            }
        })
    }
}

/// A follower without a leader, and an API on it.
fn leaderless() -> (Arc<Follower>, Api) {
    let f = Arc::new(Follower::default());
    let api = Api {
        cluster: Arc::clone(&f) as Arc<dyn ClusterStatus>,
        forwarder: Some(Arc::clone(&f) as Arc<dyn Forwarder>),
        ..common::api(&StateStore::new())
    };
    (f, api)
}

/// `GET uri` on `api` and how long its answer took on tokio's clock.
async fn timed_get(api: Api, uri: &str) -> (axum::response::Response, Duration) {
    let started = tokio::time::Instant::now();
    let r = get(api, uri).await;
    (r, started.elapsed())
}

/// Asserts `r` is the recorded 500 `No cluster leader` (`noleader-*`),
/// answered after [`LEADER_WAIT`].
async fn no_leader(r: axum::response::Response, took: Duration) {
    assert_eq!(r.status(), 500);
    for name in [
        "x-nomad-index",
        "x-nomad-knownleader",
        "x-nomad-lastcontact",
    ] {
        assert!(!r.headers().contains_key(name), "{name}");
    }
    assert_eq!(r.headers()["x-nomad-protocol"], "HTTP/1.1");
    assert_eq!(text(r).await, "No cluster leader");
    assert!(
        (LEADER_WAIT..LEADER_WAIT + Duration::from_millis(200)).contains(&took),
        "{took:?}"
    );
}

// req: API-003 (a default read without a known leader waits for one up to
// 5 s, then is the 500 `No cluster leader` without the read headers;
// recorded `noleader-jobs`)
#[tokio::test(start_paused = true)]
async fn a_default_read_without_a_leader() {
    let (f, api) = leaderless();
    let (r, took) = timed_get(api, "/v1/jobs").await;
    no_leader(r, took).await;
    assert!(f.seen.lock().unwrap().is_empty());
}

// req: API-003 (a blocking read without a leader waits the 5 s, not its
// `wait`; recorded `noleader-jobs-blocking`)
#[tokio::test(start_paused = true)]
async fn a_blocking_read_without_a_leader_waits_five_seconds_not_wait() {
    for wait in ["2s", "10s"] {
        let (_f, api) = leaderless();
        let (r, took) = timed_get(api, &format!("/v1/jobs?index=1&wait={wait}")).await;
        no_leader(r, took).await;
    }
}

// req: API-003 (the status routes without a leader wait the same 5 s and
// are the same 500, never `""`; recorded `noleader-status`)
#[tokio::test(start_paused = true)]
async fn status_routes_without_a_leader_answer_500() {
    for uri in ["/v1/status/leader", "/v1/status/peers"] {
        let (_f, api) = leaderless();
        let (r, took) = timed_get(api, uri).await;
        no_leader(r, took).await;
    }
}

// req: API-003, WIRE-004 (raft safety Q7: a leader that lost its majority
// answers what a follower forwards to it like its own clients: the 500 `No
// cluster leader` after 5 s, no old data)
#[tokio::test(start_paused = true)]
async fn a_forwarded_request_needs_a_leader_too() {
    for (method, path) in [("GET", "/v1/jobs"), ("PUT", "/v1/system/gc?stale")] {
        let (f, api) = leaderless();
        let started = tokio::time::Instant::now();
        let req = HttpRequest {
            method: method.into(),
            ..get_req(path)
        };
        let answer = Local::new(api).answer(req).await;
        assert_eq!(answer.status, 500, "{path}");
        assert_eq!(answer.body, b"No cluster leader", "{path}");
        assert!(started.elapsed() >= LEADER_WAIT, "{path}");
        assert!(f.seen.lock().unwrap().is_empty());
    }
}

// req: API-003, WIRE-004 (a leader that appears within the wait is used: a
// read is forwarded to it, a status route answered with it)
#[tokio::test(start_paused = true)]
async fn a_leader_appearing_within_the_wait_is_used() {
    let (f, api) = leaderless();
    let appear = |f: &Arc<Follower>| {
        let f = Arc::clone(f);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(2)).await;
            *f.leader.lock().unwrap() = Some("10.0.0.1:4647".into());
        })
    };
    appear(&f);
    let (r, took) = timed_get(api, "/v1/jobs").await;
    assert_eq!(text(r).await, "forwarded");
    assert!(took < LEADER_WAIT, "{took:?}");
    assert_eq!(f.seen.lock().unwrap().len(), 1);
    let (f, api) = leaderless();
    appear(&f);
    let (r, took) = timed_get(api, "/v1/status/leader").await;
    assert_eq!(text(r).await, "\"10.0.0.1:4647\"");
    assert!(took < LEADER_WAIT, "{took:?}");
    assert!(f.seen.lock().unwrap().is_empty());
}

// req: API-003 (a stale read without a leader is answered at once from the
// local state, the leader unknown, with the time since the last contact;
// so is `agent/self`; recorded `noleader-jobs-stale`, `noleader-agent-self`)
#[tokio::test(start_paused = true)]
async fn a_stale_read_without_a_leader_is_answered() {
    let (f, api) = leaderless();
    let (r, took) = timed_get(api.clone(), "/v1/jobs?stale").await;
    assert_eq!(r.status(), 200);
    assert_eq!(r.headers()["x-nomad-knownleader"], "false");
    assert_eq!(r.headers()["x-nomad-lastcontact"], "330655");
    assert_eq!(text(r).await, "[]");
    assert_eq!(took, Duration::ZERO);
    let (r, took) = timed_get(api, "/v1/agent/self").await;
    let me: serde_json::Value = serde_json::from_str(&text(r).await).unwrap();
    assert_eq!(me["stats"]["raft"]["last_contact"], "5m30.655s");
    assert_eq!(took, Duration::ZERO);
    assert!(f.seen.lock().unwrap().is_empty());
}

// req: API-003, API-004, WIRE-004 (an unknown path, a redirect and a refused
// method are answered at once and here, with and without a leader, as
// recorded: `no-leader-paths.json`; what only a leader answers still waits)
#[tokio::test(start_paused = true)]
async fn paths_no_route_serves_do_not_wait() {
    let recorded: serde_json::Value = serde_json::from_str(include_str!(
        "../../../fixtures/api/probes/no-leader-paths.json"
    ))
    .unwrap();
    for want in recorded["exchanges"].as_array().unwrap() {
        let name = want["name"].as_str().unwrap();
        // Forwarded; and a method ronin refuses but 2.0.7 does not (http-api.md,
        // Variables, `Vary`).
        if name == "follower-job-slash" || name.ends_with("-refused-var") {
            continue;
        }
        let (f, api) = leaderless();
        if name.starts_with("follower-") {
            *f.leader.lock().unwrap() = Some("10.0.0.1:4647".into());
        }
        let mut request = Request::builder()
            .method(want["request"]["method"].as_str().unwrap())
            .uri(want["request"]["path"].as_str().unwrap());
        if let Some(coding) = want["request"]["headers"]["Accept-Encoding"].as_str() {
            request = request.header("accept-encoding", coding);
        }
        let started = tokio::time::Instant::now();
        let r = router(api)
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap();
        let took = started.elapsed();
        let at_once = want["elapsed_ms"].as_u64().unwrap() < 1000;
        assert_eq!(took < Duration::from_secs(1), at_once, "{name}: {took:?}");
        assert!(f.seen.lock().unwrap().is_empty(), "{name}");
        assert_eq!(r.status().as_u16(), want["status"], "{name}");
        for header in [
            "Allow",
            "Content-Encoding",
            "Content-Type",
            "Location",
            "Vary",
            "X-Nomad-Index",
            "X-Nomad-Protocol",
        ] {
            let got: Vec<_> = r.headers().get_all(header).iter().collect();
            let got = got.iter().map(|v| v.to_str().unwrap()).collect::<Vec<_>>();
            let want = want["headers"][header].as_str().unwrap_or_default();
            assert_eq!(got.join(", "), want, "{name}: {header}");
        }
        let gzip = r.headers().contains_key("content-encoding");
        let mut body = bytes(r).await;
        if gzip {
            let packed = std::mem::take(&mut body);
            std::io::Read::read_to_end(&mut flate2::read::GzDecoder::new(&packed[..]), &mut body)
                .unwrap();
        }
        // The HTTP server drops the body of a HEAD answer.
        if want["request"]["method"] != "HEAD" {
            assert_eq!(String::from_utf8(body).unwrap(), want["body"], "{name}");
        }
    }
}

// req: API-004, WIRE-004 (a variables answer carries both `Vary` lines once,
// also the leader's and the 500 without one)
#[tokio::test(start_paused = true)]
async fn a_variables_answer_keeps_its_vary_on_a_follower() {
    let mut answer = ok(b"[]");
    for value in ["Accept-Encoding", "Origin"] {
        answer.headers.push(("vary".into(), value.into()));
    }
    let f = leader_answers(Ok(answer));
    for (api, status) in [(api_with(&f), 200), (leaderless().1, 500)] {
        let r = get(api, "/v1/vars").await;
        assert_eq!(r.status(), status);
        let vary: Vec<_> = r.headers().get_all("vary").iter().collect();
        assert_eq!(vary, ["Accept-Encoding", "Origin"], "{status}");
    }
}

// req: WIRE-004 (the forwarded request keeps method, path, query, body and
// headers but Host, Connection and Accept-Encoding, and carries no mark; the
// answer, which the leader formatted, is compressed here as the client asks)
#[tokio::test]
async fn what_is_forwarded_and_what_comes_back() {
    let pretty = "{\n    \"a\": 1\n}\n";
    let f = leader_answers(Ok(ok(pretty.as_bytes())));
    let r = router(api_with(&f))
        .oneshot(
            Request::put("/v1/job/x/plan?pretty=1")
                .header("host", "x")
                .header("connection", "close")
                .header("accept-encoding", "gzip")
                .header("x-nomad-token", "t")
                .header("x-a", "1")
                .header("x-a", "2")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.headers()["content-encoding"], "gzip");
    let mut plain = String::new();
    std::io::Read::read_to_string(
        &mut flate2::read::GzDecoder::new(&bytes(r).await[..]),
        &mut plain,
    )
    .unwrap();
    assert_eq!(plain, pretty);
    let seen = f.seen.lock().unwrap();
    assert_eq!(seen[0].method, "PUT");
    assert_eq!(seen[0].path_and_query, "/v1/job/x/plan?pretty=1");
    assert_eq!(seen[0].body, b"{}");
    let pairs = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    };
    assert_eq!(
        seen[0].headers,
        pairs(&[("x-nomad-token", "t"), ("x-a", "1"), ("x-a", "2"),])
    );
}

// req: WIRE-004 (a failed forward is a 500 with its reason)
#[tokio::test]
async fn a_failed_forward_says_why() {
    let f = leader_answers(Err(ERR_TIMED_OUT.into()));
    let r = get(api_with(&f), "/v1/jobs").await;
    assert_eq!(r.status(), 500);
    assert_eq!(text(r).await, "forwarding to the leader timed out");
}

// req: WIRE-004 (a forwarded answer over 16 MiB is a clear 500)
#[tokio::test]
async fn an_oversized_forwarded_response_is_refused() {
    let f = leader_answers(Ok(ok(&vec![b' '; MAX_VALUE + 1])));
    let r = get(api_with(&f), "/v1/jobs").await;
    assert_eq!(r.status(), 500);
    assert_eq!(text(r).await, ERR_TOO_LARGE);
    let f = leader_answers(Ok(ok(&vec![b' '; MAX_VALUE])));
    assert_eq!(get(api_with(&f), "/v1/jobs").await.status(), 200);
}

// req: WIRE-004 (a request body over 16 MiB is not forwarded)
#[tokio::test]
async fn an_oversized_request_is_not_forwarded() {
    let f = leader_answers(Ok(ok(b"forwarded")));
    let r = router(api_with(&f))
        .oneshot(
            Request::put("/v1/jobs")
                .body(Body::from(vec![b' '; MAX_VALUE + 1]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), 500);
    assert_eq!(text(r).await, ERR_TOO_LARGE);
    assert_eq!(forwarded(&f), 0);
}

// req: WIRE-004 (the leader answers a forwarded request with its own
// routes, as forwarded; one that is no HTTP request is a 400)
#[tokio::test]
async fn the_leader_answers_a_forwarded_request() {
    let f = leader_answers(Ok(ok(b"forwarded")));
    let local = Local::new(api_with(&f));
    let answer = local
        .clone()
        .answer(HttpRequest {
            method: "GET".into(),
            path_and_query: "/v1/jobs?pretty".into(),
            headers: vec![("x-a".into(), "1".into())],
            ..HttpRequest::default()
        })
        .await;
    assert_eq!(answer.status, 200);
    assert_eq!(answer.body, b"[]\n");
    assert!(
        answer
            .headers
            .contains(&("x-nomad-index".into(), "0".into())),
        "{answer:?}"
    );
    assert_eq!(forwarded(&f), 0, "never forwarded again");
    let bad = local
        .answer(HttpRequest {
            method: "G E T".into(),
            ..HttpRequest::default()
        })
        .await;
    assert_eq!(bad.status, 400);
    assert_eq!(String::from_utf8(bad.body).unwrap(), "invalid HTTP method");
}

// req: WIRE-004, API-003 (request limits plan Q5: through a follower a dispatch
// without room is the leader's 429 with its text)
#[tokio::test]
async fn a_dispatch_without_room_through_a_follower() {
    let store = common::nearly_full("p", &serde_json::json!({"ParameterizedJob": {}}), 0);
    let (leader, _, _) = common::leading_over(store);
    let request = HttpRequest {
        method: "POST".into(),
        path_and_query: "/v1/job/p/dispatch".into(),
        body: b"{}".to_vec(),
        ..HttpRequest::default()
    };
    let f = leader_answers(Ok(Local::new(leader).answer(request).await));
    let body = serde_json::json!({});
    let r = common::send(api_with(&f), "POST", "/v1/job/p/dispatch", &body).await;
    assert_eq!(forwarded(&f), 1);
    assert_eq!(r.status(), 429);
    let text = common::text(r).await;
    assert!(text.contains("children that are not dead"), "{text}");
}

// req: SCH-006, WIRE-004 (request limits plan, "Done when": the diff of a plan
// has three quarters of the room of all answers; over it the plan is refused,
// through a follower too, and holds nothing any more)
#[tokio::test]
async fn a_plan_with_a_too_large_diff_is_refused() {
    use ronin_http::answers::Answers;
    use ronin_http::jobs::ERR_PLAN_DIFF_TOO_LARGE;
    let task = serde_json::json!({
        "Name": "t",
        "Driver": "raw_exec",
        "Config": {"l": vec![0; 1000]},
    });
    let job = serde_json::json!({"ID": "f", "TaskGroups": [{"Name": "g", "Tasks": [task]}]});
    // The diff has 80 KB and takes 300 while it is made.
    for (size, diff, status) in [
        (300_000, true, 400),
        (300_000, false, 200),
        (500_000, true, 200),
    ] {
        let (mut leader, ..) = common::leading_api();
        leader.answers = Answers::new(size);
        let body = serde_json::json!({"Job": job, "Diff": diff});
        let direct = common::send(leader.clone(), "PUT", "/v1/job/f/plan", &body).await;
        assert_eq!(direct.status(), status, "{size} {diff}");
        let request = HttpRequest {
            method: "PUT".into(),
            path_and_query: "/v1/job/f/plan".into(),
            body: serde_json::to_vec(&body).unwrap(),
            ..HttpRequest::default()
        };
        let answer = Local::new(leader.clone()).answer(request).await;
        let f = leader_answers(Ok(answer));
        let r = common::send(api_with(&f), "PUT", "/v1/job/f/plan", &body).await;
        assert_eq!(r.status(), status, "{size} {diff}");
        if status == 400 {
            assert_eq!(text(direct).await, ERR_PLAN_DIFF_TOO_LARGE);
            assert_eq!(text(r).await, ERR_PLAN_DIFF_TOO_LARGE);
        } else {
            drop(text(direct).await);
        }
        assert_eq!(leader.answers.free(), size, "{size} {diff}");
    }
}

/// A forwarded `GET path`.
fn get_req(path: &str) -> HttpRequest {
    HttpRequest {
        method: "GET".into(),
        path_and_query: path.into(),
        ..HttpRequest::default()
    }
}

// req: WIRE-004, API-003 (a job ID with a `/` or a space survives the
// forwarding: the leader reads the job the client named)
#[tokio::test]
async fn a_forwarded_job_path_reaches_the_job_it_names() {
    let mut store = StateStore::new();
    let mut txn = store.txn(5).unwrap();
    for id in ["a", "a/b", "a b"] {
        let job = ronin_structs::Job {
            id: id.into(),
            name: id.into(),
            namespace: "default".into(),
            r#type: "service".into(),
            ..Default::default()
        };
        txn.upsert_job(job.clone());
        txn.upsert_job_version(job);
    }
    txn.commit();
    let leader = Local::new(common::api(&store));
    for (asked, sent, job, id) in [
        (
            "/v1/job/a/b/versions",
            "/v1/job/a%2Fb/versions",
            "/Versions/0/ID",
            "a/b",
        ),
        ("/v1/job/a%2Fb", "/v1/job/a%2Fb", "/ID", "a/b"),
        ("/v1/job/a%20b", "/v1/job/a%20b", "/ID", "a b"),
    ] {
        let f = leader_answers(Ok(ok(b"forwarded")));
        assert_eq!(text(get(api_with(&f), asked).await).await, "forwarded");
        let req = f.seen.lock().unwrap().remove(0);
        assert_eq!(req.path_and_query, sent, "{asked}");
        let answer = leader.clone().answer(req).await;
        assert_eq!(answer.status, 200, "{asked}");
        let body: serde_json::Value = serde_json::from_slice(&answer.body).unwrap();
        assert_eq!(body.pointer(job).unwrap(), id, "{asked}");
    }
}

// req: API-003, WIRE-004 (a forwarded request that no route takes is
// answered at once, also by a server without a leader)
#[tokio::test(start_paused = true)]
async fn a_forwarded_request_no_route_takes_does_not_wait() {
    for (method, path, status, body) in [
        ("GET", "/v1/nope", 404, ""),
        ("DELETE", "/v1/jobs", 405, "Invalid method"),
    ] {
        let (_f, api) = leaderless();
        let started = tokio::time::Instant::now();
        let req = HttpRequest {
            method: method.into(),
            ..get_req(path)
        };
        let answer = Local::new(api).answer(req).await;
        assert_eq!(started.elapsed(), Duration::ZERO, "{path}");
        assert_eq!(answer.status, status, "{path}");
        assert_eq!(String::from_utf8(answer.body).unwrap(), body, "{path}");
    }
}

// req: WIRE-004 (the leader refuses a forwarded request to a path each
// server answers itself: an endless event stream is never started)
#[tokio::test]
async fn the_leader_refuses_local_only_paths() {
    let local = Local::new(common::api(&StateStore::new()));
    for path in [
        "/v1/event/stream",
        "/v1/operator/snapshot",
        "/v1/agent/self",
        "/v1/status/leader",
        "/ui/",
    ] {
        let answer = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            local.clone().answer(get_req(path)),
        )
        .await
        .expect("answered at once");
        assert_eq!(answer.status, 400, "{path}");
        assert_eq!(answer.body, ERR_NOT_FORWARDED.as_bytes(), "{path}");
    }
}

// req: WIRE-004 (the leader reads its answer to a forwarded request up to
// 16 MiB: a larger one is the 500 `forwarded request exceeds 16 MiB`)
#[tokio::test]
async fn the_leaders_answer_over_16_mib_is_refused() {
    let mut store = StateStore::new();
    let mut txn = store.txn(5).unwrap();
    txn.upsert_job(ronin_structs::Job {
        id: "big".into(),
        name: "big".into(),
        namespace: "default".into(),
        r#type: "service".into(),
        meta: Some(
            [("k".to_owned(), "x".repeat(MAX_VALUE))]
                .into_iter()
                .collect(),
        ),
        ..Default::default()
    });
    txn.commit();
    let answer = Local::new(common::api(&store))
        .answer(get_req("/v1/job/big"))
        .await;
    assert_eq!(answer.status, 500);
    assert_eq!(answer.body, ERR_TOO_LARGE.as_bytes());
}

// --- Snapshots through a server that does not lead (raft restore plan Q8, Q9) ---

const SNAPSHOT: &str = "/v1/operator/snapshot";

/// A log that takes any archive but an empty one, as the archive [`HELD`], and
/// applies nothing by itself.
#[derive(Debug)]
struct Holds(StateStore);

const HELD: ArchiveId = ArchiveId {
    sha256: [7; 32],
    size: 7,
};

impl Log for Holds {
    fn write(&self, _: Write) -> BoxFuture<'_, Result<(u64, Applied), LogError>> {
        unreachable!()
    }

    fn reader(&self) -> StateReader {
        self.0.reader()
    }

    fn restore(&self, _: Box<dyn Read + Send>) -> BoxFuture<'_, Result<u64, RestoreError>> {
        Box::pin(async { Err(RestoreError::NoMajority) })
    }

    fn hold(
        &self,
        mut archive: Box<dyn Read + Send>,
    ) -> BoxFuture<'_, Result<ArchiveId, RestoreError>> {
        Box::pin(async move {
            let read = move || {
                let mut all = Vec::new();
                archive.read_to_end(&mut all).unwrap();
                all
            };
            let empty = tokio::task::spawn_blocking(read).await.unwrap().is_empty();
            let eof = std::io::ErrorKind::UnexpectedEof.into();
            let eof = ArchiveStateError::from(ArchiveError::Gzip(eof));
            if empty { Err(eof.into()) } else { Ok(HELD) }
        })
    }
}

/// A follower whose leader answers `index`, and an API on it over [`Holds`].
fn following(index: Option<Result<u64, String>>) -> (Arc<Follower>, Api) {
    let (f, mut api) = leaderless();
    *f.leader.lock().unwrap() = Some("10.0.0.1:4647".into());
    *f.index.lock().unwrap() = index;
    api.log = Arc::new(Holds(StateStore::new()));
    (f, api)
}

async fn put_archive(api: Api, uri: &str, archive: &'static [u8]) -> axum::response::Response {
    let put = Request::put(uri).body(Body::from(archive)).unwrap();
    router(api).oneshot(put).await.unwrap()
}

// req: SNAP-001, WIRE-004 (raft restore Q8: a follower takes the upload itself
// and has its leader restore it, whose answer is the client's; an archive it
// refuses never gets there; the leader takes its uploads as before)
#[tokio::test]
async fn a_follower_has_its_leader_restore_the_archive() {
    for (answer, status, text_of) in [
        (Ok(9), 200, ""),
        (
            Err("the leader's text".to_owned()),
            500,
            "the leader's text",
        ),
    ] {
        let (f, api) = following(Some(answer));
        // `stale` means nothing here (recorded `follower-restore-stale`).
        for uri in [SNAPSHOT, "/v1/operator/snapshot?stale"] {
            let r = put_archive(api.clone(), uri, b"archive").await;
            assert_eq!(r.status(), status, "{uri}");
            assert_eq!(text(r).await, text_of, "{uri}");
        }
        assert_eq!(*f.restored.lock().unwrap(), [HELD, HELD]);
        let r = put_archive(api, SNAPSHOT, b"").await;
        assert_eq!(r.status(), 500);
        let want = "failed to restore from snapshot: failed to decompress snapshot: EOF";
        assert_eq!(text(r).await, want);
        assert_eq!(
            f.restored.lock().unwrap().len(),
            2,
            "the leader is not asked"
        );
        assert!(f.seen.lock().unwrap().is_empty());
    }
    let (f, api) = following(Some(Ok(9)));
    *f.leader.lock().unwrap() = None;
    let leads = Api {
        cluster: Arc::new(ronin_http::StaticCluster {
            leader: "10.0.0.1:4647".into(),
            ..ronin_http::StaticCluster::default()
        }),
        ..api
    };
    let r = put_archive(leads, SNAPSHOT, b"archive").await;
    let want = "failed to restore from snapshot: no majority of the servers took the archive";
    assert_eq!(text(r).await, want, "its own log's answer");
    assert!(f.restored.lock().unwrap().is_empty());
}

// req: SNAP-001, WIRE-004 (raft restore Q8: a client that goes away once its
// upload is complete does not keep the follower from asking its leader)
#[tokio::test]
async fn a_restore_through_a_follower_outlives_its_client() {
    let (f, api) = following(None);
    let put = tokio::spawn(put_archive(api, SNAPSHOT, b"archive"));
    // The archive is being read.
    tokio::task::yield_now().await;
    put.abort();
    assert!(put.await.unwrap_err().is_cancelled());
    tokio::time::timeout(Duration::from_secs(5), async {
        while f.restored.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the leader is asked");
}

// req: SNAP-001, API-003 (raft restore Q8, Q9: without a leader a restore,
// whatever its archive, and a save are the 500 `No cluster leader` after 5 s;
// recorded `noleader-*`)
#[tokio::test(start_paused = true)]
async fn a_restore_through_a_follower_without_a_leader() {
    for uri in [SNAPSHOT, "/v1/operator/snapshot?stale"] {
        for archive in [b"archive".as_slice(), b""] {
            let (f, mut api) = leaderless();
            api.log = Arc::new(Holds(StateStore::new()));
            let started = tokio::time::Instant::now();
            let r = put_archive(api, uri, archive).await;
            no_leader(r, started.elapsed()).await;
            assert!(f.restored.lock().unwrap().is_empty());
        }
    }
    let (_f, api) = leaderless();
    let (r, took) = timed_get(api, SNAPSHOT).await;
    no_leader(r, took).await;
}

/// The jobs and the index of the archive `r`.
async fn saved(r: axum::response::Response) -> (u64, usize) {
    assert_eq!(r.status(), 200);
    let archive = read_archive(bytes(r).await.as_slice()).unwrap();
    let mut store = StateStore::new();
    store.restore(100, &archive.state_bin).unwrap();
    let pools = store.reader().snapshot().node_pools().count();
    (archive.meta.index, pools)
}

// req: SNAP-002, WIRE-004 (raft restore Q9: a save through a follower waits
// until its own state has all that the leader's had; with `stale` it does not,
// nor needs it a leader; recorded `follower-save*`, `noleader-save-stale`)
#[tokio::test(start_paused = true)]
async fn a_save_waits_for_the_followers_state() {
    let stale = "/v1/operator/snapshot?stale";
    let (f, base) = leaderless();
    let (writable, log) = common::writable_api_with_pools();
    let api = Api {
        log: writable.log,
        ..base
    };
    let index = log.reader().snapshot().index();
    let (r, took) = timed_get(api.clone(), stale).await;
    assert_eq!(saved(r).await.0, index);
    assert_eq!(took, Duration::ZERO, "without a leader");

    // Two writes that this follower has not applied yet.
    *f.leader.lock().unwrap() = Some("10.0.0.1:4647".into());
    *f.index.lock().unwrap() = Some(Ok(index + 2));
    let save = tokio::spawn(timed_get(api.clone(), SNAPSHOT));
    let pool = |name: &str| {
        let pool = ronin_structs::NodePool {
            name: name.into(),
            ..ronin_structs::NodePool::default()
        };
        log.write(Write::UpsertNodePool(Box::new(pool)))
    };
    pool("one").await.unwrap();
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert!(!save.is_finished());
    let (r, took) = timed_get(api.clone(), stale).await;
    assert_eq!(saved(r).await.0, index + 1);
    assert_eq!(took, Duration::ZERO);
    pool("two").await.unwrap();
    let (r, _) = save.await.unwrap();
    assert_eq!(saved(r).await, (index + 2, 4));

    // One that stays behind.
    *f.index.lock().unwrap() = Some(Ok(index + 3));
    let (r, took) = timed_get(api.clone(), SNAPSHOT).await;
    assert_eq!(r.status(), 500);
    assert_eq!(text(r).await, ERR_BEHIND);
    assert_eq!(took, CATCH_UP_WAIT);
    // One whose leader is silent, or itself the leader and still applying:
    // nobody knows how far behind it is.
    *f.index.lock().unwrap() = None;
    let (r, took) = timed_get(api.clone(), SNAPSHOT).await;
    assert_eq!(r.status(), 500);
    let want = "the leader did not confirm its state within 30 s";
    assert_eq!(text(r).await, want);
    assert_eq!(took, CATCH_UP_WAIT);
    // One whose leader does not confirm its lead.
    *f.index.lock().unwrap() = Some(Err("No cluster leader".into()));
    let r = get(api, SNAPSHOT).await;
    assert_eq!(r.status(), 500);
    assert_eq!(text(r).await, "No cluster leader");
}

// req: WIRE-004 (request limits Q6: a follower charges the answers it holds
// for its clients; one that may be a write's is never refused)
#[tokio::test]
async fn a_forwarded_answer_needs_room() {
    use ronin_http::answers::{Answers, ERR_NO_ROOM};
    let mut api = api_with(&leader_answers(Ok(ok(&[b' '; 600]))));
    api.answers = Answers::new(1000);
    let held = get(api.clone(), "/v1/jobs").await;
    assert_eq!(held.status(), 200);
    assert_eq!(api.answers.free(), 400);
    for (method, uri, status) in [
        ("GET", "/v1/jobs", 503),
        ("PUT", "/v1/search", 503),
        ("POST", "/v1/search/fuzzy", 503),
        ("PUT", "/v1/validate/job", 503),
        ("PUT", "/v1/job/a/plan", 503),
        ("PUT", "/v1/job/a/b/plan", 503),
        ("POST", "/v1/job/plan/plan", 503),
        // The job `plan`, which no `PUT` names.
        ("DELETE", "/v1/job/plan", 200),
        ("DELETE", "/v1/job/a%2Fplan", 200),
        ("POST", "/v1/job/plan", 405),
        ("DELETE", "/v1/search", 405),
        ("PUT", "/v1/jobs", 200),
        ("PUT", "/v1/var/v1/job/plan", 200),
        ("DELETE", "/v1/job/a", 200),
    ] {
        let r = send_raw(api.clone(), method, uri, b"{}").await;
        assert_eq!(r.status(), status, "{method} {uri}");
        assert_eq!(api.answers.free(), 400, "{method} {uri}");
        assert_eq!(text(r).await == ERR_NO_ROOM, status == 503);
    }
    drop(held);
    assert_eq!(api.answers.free(), 1000);
}
