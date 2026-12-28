//! The limits on a job (request limits plan, Task 2; recorded scenario
//! `job-limits.toml`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::http::StatusCode;
use common::{
    hold, json_of, leading_over, nearly_full, recording, send, text, writable_api,
    writable_api_with_pools,
};
use ronin_http::Api;
use ronin_http::jobs::{ERR_PLANS_BUSY, PLAN_WAIT, plan_turn};
use ronin_server::commit::{ERR_SCALE_DEPLOYMENT, Submission, Write};
use ronin_server::log::{LocalLog, Log};
use ronin_state::StateStore;
use serde_json::{Value, json};

/// Whether `got` is `want`, where a placeholder of the recording stands for
/// any value.
fn same(want: &Value, got: &Value) -> bool {
    match (want, got) {
        (Value::String(w), _) if w.starts_with('<') && w.ends_with('>') => true,
        // The time and the random part of a dispatched job's ID.
        (Value::String(w), Value::String(g)) if w.ends_with("<volatile>") => {
            g.starts_with(w.trim_end_matches("<volatile>"))
        }
        (Value::Object(w), Value::Object(g)) => {
            w.keys().eq(g.keys()) && w.iter().all(|(k, w)| same(w, &g[k]))
        }
        (Value::Array(w), Value::Array(g)) => {
            w.len() == g.len() && w.iter().zip(g).all(|(w, g)| same(w, g))
        }
        _ => want == got,
    }
}

/// Sends the request of the recorded `step` to `api`; the answer's status and
/// body must be the recorded ones.
async fn replay(api: &Api, step: &Value) {
    let (request, want) = (&step["request"], &step["response"]);
    let method = request["method"].as_str().unwrap();
    let path = request["path"].as_str().unwrap();
    let r = send(api.clone(), method, path, &request["body"]).await;
    let name = &step["name"];
    assert_eq!(u64::from(r.status().as_u16()), want["status"], "{name}");
    let got = text(r).await;
    let body = &want["body"];
    if let Some(raw) = body["raw"].as_str() {
        assert_eq!(got, raw, "{name}");
    } else {
        let got = serde_json::from_str(&got).unwrap();
        assert!(same(body, &got), "{name}: {got}\nrecorded: {body}");
    }
}

// req: SCH-006, API-002 (the recorded plans of 50 000 allocations that find no
// node: the evaluation in `CreatedEvals`, none for `sysbatch`, and an `Index` of
// 0, in the header too, for a job that does not exist)
#[tokio::test]
async fn a_plan_without_a_node_answers_as_recorded() {
    let recording = recording("job-limits");
    let mut seen = 0;
    for step in recording["steps"].as_array().unwrap() {
        if step["name"].as_str().unwrap().ends_with("-50000-plan")
            && step["response"]["status"] == 200
        {
            let (api, _log) = writable_api();
            replay(&api, step).await;
            seen += 1;
        }
    }
    assert_eq!(seen, 6);
}

// req: SCH-006, API-003 (Q4: half the machine's cores make plans at once; a
// plan without a turn answers 503 after 10 s, and so do the versions of a job with
// their diffs; other routes answer meanwhile, and a turn comes back; the turns are the process's, and nextest gives this
// test one of its own)
#[tokio::test(start_paused = true)]
async fn plans_take_turns() {
    let (api, _log) = writable_api();
    let mut held = Vec::new();
    while let Ok(turn) = plan_turn().await {
        held.push(turn);
    }
    let cores = std::thread::available_parallelism().unwrap().get();
    assert_eq!(held.len(), (cores / 2).max(1));
    let body = json!({"Job": {"ID": "j", "Type": "batch", "TaskGroups": [
        {"Name": "g", "Tasks": [{"Name": "t", "Driver": "raw_exec"}]},
    ]}});
    let plan = || send(api.clone(), "PUT", "/v1/job/j/plan", &body);
    let started = tokio::time::Instant::now();
    let r = plan().await;
    assert_eq!(started.elapsed(), PLAN_WAIT);
    assert_eq!(r.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(r.headers()["content-type"], "text/plain; charset=utf-8");
    assert_eq!(text(r).await, ERR_PLANS_BUSY);
    let started = tokio::time::Instant::now();
    for (method, uri) in [
        ("GET", "/v1/jobs"),
        ("PUT", "/v1/validate/job"),
        ("PUT", "/v1/jobs"),
        ("GET", "/v1/job/j/versions"),
    ] {
        let r = send(api.clone(), method, uri, &body).await;
        assert_eq!(r.status(), StatusCode::OK, "{uri}");
    }
    assert_eq!(started.elapsed(), Duration::ZERO);
    let diffs = || common::get(api.clone(), "/v1/job/j/versions?diffs=true");
    let r = diffs().await;
    assert_eq!(started.elapsed(), PLAN_WAIT);
    assert_eq!(r.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(text(r).await, ERR_PLANS_BUSY);
    held.pop();
    for _ in 0..3 {
        assert_eq!(plan().await.status(), StatusCode::OK);
        assert_eq!(diffs().await.status(), StatusCode::OK);
    }
}

// req: SCH-006, RFT-002 (request limits plan, "Done when": a registration
// compares its job with the stored one while its entry is applied, on every
// server and at each replay, so it must not read a long name once for each item
// under it: that is 330 GB here, which took minutes. How often a name is copied
// for items that are as they were is seen in `ronin-scheduler`)
#[tokio::test]
async fn a_long_name_is_not_read_for_each_item() {
    let name = "k".repeat(1_000_000);
    let job = |config: Value| {
        json!({"Job": {"ID": "j", "Type": "batch", "TaskGroups": [
            {"Name": "g", "Tasks": [{"Name": "t", "Driver": "raw_exec", "Config": config}]},
        ]}})
    };
    let numbers = job(json!({&name: vec![0; 490_000]}));
    let objects = job(json!({&name: vec![json!({}); 330_000]}));
    for (what, bodies, version) in [
        ("the same numbers", [&numbers, &numbers], 0),
        ("objects against numbers", [&numbers, &objects], 1),
        (
            "objects against a job without",
            [&job(json!({})), &objects],
            1,
        ),
    ] {
        let (api, log) = writable_api();
        let started = std::time::Instant::now();
        for body in bodies {
            let r = send(api.clone(), "PUT", "/v1/jobs", body).await;
            assert_eq!(r.status(), StatusCode::OK, "{what}");
        }
        let took = started.elapsed();
        assert!(took.as_secs() < 30, "{what}: {took:?}");
        let stored = log.reader().snapshot().job("default", "j").unwrap().version;
        assert_eq!(stored, version, "{what}");
    }
}

/// IDs that a plan has to wait for: it says that it began, then waits for a word
/// or the end of the channel. `true` gives it an ID, `false` a panic.
#[derive(Debug)]
struct Gate(Mutex<Sender<()>>, Mutex<Receiver<bool>>);

impl kiyome_core::IdGen for Gate {
    fn generate(&self) -> uuid::Uuid {
        self.0.lock().unwrap().send(()).unwrap();
        let go = self.1.lock().unwrap().recv().unwrap();
        assert!(go, "a panic in a plan");
        uuid::Uuid::nil()
    }
}

// req: SCH-006, API-003 (Q4: a turn lasts as long as the plan's work, also when
// its client has gone, and comes back after it, also after a panic)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_turn_comes_back() {
    let mut held = Vec::new();
    for _ in 1..(std::thread::available_parallelism().unwrap().get() / 2).max(1) {
        held.push(plan_turn().await.unwrap());
    }
    let free = async || {
        let turn = tokio::time::timeout(Duration::from_secs(5), plan_turn()).await;
        drop(turn.expect("the turn comes back").unwrap());
    };
    for (gone, go) in [(false, false), (true, true), (true, false)] {
        let (begin, started) = channel();
        let (go_on, wait) = channel();
        let (mut api, _log) = writable_api();
        api.ids = Arc::new(Gate(Mutex::new(begin), Mutex::new(wait)));
        // Without a node it draws an ID for the blocked evaluation.
        let body = job("batch", &[("g", 1)]);
        let plan = tokio::spawn(async move { put(&api, "/v1/job/j/plan", &body).await });
        tokio::task::spawn_blocking(move || started.recv().unwrap())
            .await
            .unwrap();
        if gone {
            plan.abort();
        }
        let early = tokio::time::timeout(Duration::from_millis(100), plan_turn()).await;
        assert!(early.is_err(), "the work still has its turn");
        go_on.send(go).unwrap();
        free().await;
        if !gone {
            assert_eq!(plan.await.unwrap(), (500, "internal error".to_owned()));
        }
    }
}

/// A registration of `j`, a job of `kind` with a group for each of `groups`:
/// its name and its count.
fn job(kind: &str, groups: &[(&str, i64)]) -> Value {
    let groups: Vec<Value> = groups
        .iter()
        .map(|(name, count)| {
            json!({"Name": name, "Count": count, "Tasks": [{"Name": "t", "Driver": "raw_exec"}]})
        })
        .collect();
    json!({"Job": {"ID": "j", "Name": "j", "Type": kind, "TaskGroups": groups}})
}

/// The status and the text of `body` sent to `uri`.
async fn put(api: &Api, uri: &str, body: &Value) -> (u16, String) {
    let r = send(api.clone(), "PUT", uri, body).await;
    (r.status().as_u16(), text(r).await)
}

fn scale(group: &str, count: i64) -> Value {
    json!({"Count": count, "Target": {"Group": group}})
}

/// The state's index.
fn index(log: &LocalLog) -> u64 {
    log.reader().snapshot().index()
}

/// What a job is sent to.
const ROUTES: [&str; 3] = ["/v1/jobs", "/v1/job/j/plan", "/v1/validate/job"];

// req: API-002, API-003, JS-004 (the whole recording, but for what the
// schedulers make of an evaluation)
#[tokio::test]
async fn the_recorded_limits() {
    let (api, _log) = writable_api();
    let recording = recording("job-limits");
    let mut seen = 0;
    for step in recording["steps"].as_array().unwrap() {
        let name = step["name"].as_str().unwrap();
        if !name.ends_with("-done") {
            replay(&api, step).await;
            seen += 1;
        }
    }
    assert_eq!(seen, 72);
}

// req: JS-004, API-003 (Q2, Q3: each limit of ronin's own is a 400 at
// register, `plan` and `validate`, whose text does not repeat the job's;
// nothing is written)
#[tokio::test]
async fn a_job_that_grows_too_large_is_a_400() {
    let (api, log) = writable_api();
    let with = |key: &str, value: Value| {
        let mut body = job("batch", &[("g", 1)]);
        body["Job"][key] = value;
        body
    };
    let empty = |n: usize| Value::Array(vec![json!({}); n]);
    let mut copies = with("TaskGroups", empty(1000));
    copies["Job"]["Update"] = json!({"HealthCheck": "x".repeat(160_000)});
    for (body, want) in [
        (
            with("TaskGroups", empty(1001)),
            "job has 1001 task groups, more than the 1000 this server accepts",
        ),
        (
            with("TaskGroups", json!([{"Tasks": empty(10_001)}])),
            "job has 10001 tasks, more than the 10000 this server accepts",
        ),
        (
            with("Name", json!("x".repeat(1025))),
            "a job's name has 1025 bytes, more than the 1024 this server accepts",
        ),
        (
            copies,
            "job has 160715000 bytes in the copies of its Update and RestartPolicy blocks, \
             more than the 16777216 this server accepts",
        ),
        (
            with("Constraints", empty(99_999)),
            "job has 100001 objects in its lists, more than the 100000 this server accepts",
        ),
        (
            with("TaskGroups", nested(95)),
            "job has 101 levels inside each other, more than the 100 this server accepts",
        ),
    ] {
        for uri in ROUTES {
            assert_eq!(put(&api, uri, &body).await, (400, want.to_owned()), "{uri}");
        }
    }
    // A namespace from the query counts too.
    let uri = format!("/v1/jobs?namespace={}", "n".repeat(1025));
    let (status, text) = put(&api, &uri, &job("batch", &[("g", 1)])).await;
    assert_eq!(status, 400);
    assert_eq!(
        text,
        "a job's namespace has 1025 bytes, more than the 1024 this server accepts"
    );
    // Wrong types answer as before.
    for body in [
        with("TaskGroups", json!("x")),
        with("TaskGroups", json!([5])),
        with("Update", json!([1])),
        json!({"Job": 5}),
    ] {
        for uri in ROUTES {
            assert_eq!(
                put(&api, uri, &body).await,
                (400, "failed to parse request body".to_owned()),
                "{uri} {body}"
            );
        }
    }
    assert_eq!(index(&log), 0, "nothing written");
    let (status, _) = put(&api, "/v1/jobs", &with("TaskGroups", nested(94))).await;
    assert_eq!(status, 200);
}

/// A group whose task has `lists` lists inside each other in its `Config`, the
/// job's seventh level the first of them.
fn nested(lists: usize) -> Value {
    let deep = (0..lists).fold(json!(1), |inner, _| json!([inner]));
    json!([{"Name": "g", "Tasks": [
        {"Name": "t", "Driver": "raw_exec", "Config": {"deep": deep}},
    ]}])
}

// req: JS-004 (review focus: 100 groups of 50 tasks with their driver
// configuration register, plan, validate and scale; 200 bytes of it each, since
// a body over 2 MiB is a 413)
#[tokio::test]
async fn an_honest_large_job_passes() {
    let (api, _log) = writable_api();
    let tasks: Vec<Value> = (0..50)
        .map(|t| {
            json!({"Name": format!("t{t}"), "Driver": "docker",
                "Config": {"image": "x".repeat(200)}})
        })
        .collect();
    let groups: Vec<Value> = (0..100)
        .map(|g| json!({"Name": format!("g{g}"), "Count": 500, "Tasks": tasks}))
        .collect();
    let body = json!({"Job": {"ID": "j", "Type": "batch",
        "Update": {"MaxParallel": 2}, "TaskGroups": groups}});
    for uri in ROUTES {
        let (status, text) = put(&api, uri, &body).await;
        assert_eq!(status, 200, "{uri}: {text}");
    }
    assert_eq!(put(&api, "/v1/job/j/scale", &scale("g7", 400)).await.0, 200);
}

// req: JS-004, API-003 (Q1: the configured limit holds at register, `plan`,
// `validate` and scale; with 0 any count passes)
#[tokio::test]
async fn the_total_count_is_configured() {
    let (mut api, log) = writable_api();
    api.job_max_count = 10;
    let item = "total count was greater than configured job_max_count: 11 > 10";
    let frame = format!("1 error occurred:\n\t* {item}\n\n");
    let eleven = job("batch", &[("a", 5), ("b", 6)]);
    for uri in &ROUTES[..2] {
        assert_eq!(put(&api, uri, &eleven).await, (500, frame.clone()), "{uri}");
    }
    let r = send(api.clone(), "PUT", ROUTES[2], &eleven).await;
    let got = json_of(r).await;
    assert_eq!(got["Error"], json!(frame));
    assert_eq!(got["ValidationErrors"], json!([item]));
    let ten = job("batch", &[("a", 5), ("b", 5)]);
    for uri in ROUTES {
        assert_eq!(put(&api, uri, &ten).await.0, 200, "{uri}");
    }
    let before = index(&log);
    let uri = "/v1/job/j/scale";
    assert_eq!(put(&api, uri, &scale("b", 6)).await, (500, item.to_owned()));
    assert_eq!(index(&log), before, "nothing written");
    assert_eq!(put(&api, uri, &scale("b", 5)).await.0, 200);

    api.job_max_count = 0;
    assert_eq!(put(&api, uri, &scale("b", i64::MAX)).await.0, 200);
    for uri in [ROUTES[0], ROUTES[2]] {
        let (status, text) = put(&api, uri, &job("batch", &[("a", 50_001)])).await;
        assert_eq!(status, 200, "{uri}");
        assert!(!text.contains("job_max_count"), "{text}");
    }
}

/// Registers `body` without the limits, as a server before them did.
async fn stored(log: &LocalLog, body: &Value) {
    let job = ronin_jobspec::canonical::canonicalize(&body["Job"], "global").unwrap();
    log.write(Write::Register {
        job: Box::new(job),
        eval_id: Some("e".into()),
        submission: Submission::Carried,
    })
    .await
    .unwrap();
}

// req: API-003 (the total count is checked before an active deployment, and a
// scale of a `system` job has its own rule before both; recorded `job-limits`
// `scale-service-50001`, `scale-system-*`; what the write refuses, it still
// refuses)
#[tokio::test]
async fn a_scale_is_refused_in_the_recorded_order() {
    use ronin_server::applier::{PlanQueue, PlanResult};
    let (api, log) = writable_api();
    stored(&log, &job("service", &[("g", 1)])).await;
    let deployment = Some(ronin_structs::Deployment {
        id: "d".into(),
        namespace: "default".into(),
        job_id: "j".into(),
        status: "running".into(),
        ..Default::default()
    });
    let plan = PlanResult {
        committed: ronin_server::plan_request::PlanRequest {
            deployment,
            ..Default::default()
        },
        ..PlanResult::default()
    };
    log.write(Write::Plan(PlanQueue::default().ticket(), plan))
        .await
        .unwrap();
    let uri = "/v1/job/j/scale";
    let over = "total count was greater than configured job_max_count: 50001 > 50000";
    for (group, count, want) in [
        ("g", 50_001, (500, over)),
        ("g", 50_000, (400, ERR_SCALE_DEPLOYMENT)),
        ("nope", 50_001, (400, ERR_SCALE_DEPLOYMENT)),
    ] {
        let (status, text) = put(&api, uri, &scale(group, count)).await;
        assert_eq!((status, text.as_str()), want, "{group} {count}");
    }
    let gone = put(&api, "/v1/job/gone/scale", &scale("g", 50_001)).await;
    assert_eq!(gone, (404, "job not found".to_owned()));

    // A `system` job that was stored with a larger count can come down.
    let (api, log) = writable_api();
    stored(&log, &job("system", &[("g", 3)])).await;
    let rule = "jobs of type \"system\" can only be scaled between 0 and 1";
    for count in [2, 3, 50_001] {
        let got = put(&api, uri, &scale("g", count)).await;
        assert_eq!(got, (400, rule.to_owned()), "{count}");
    }
    for count in [1, 0] {
        assert_eq!(put(&api, uri, &scale("g", count)).await.0, 200, "{count}");
    }
}

// req: JS-004, SNAP-001 (what is in the state is never refused: a job over
// every limit is read, evaluated, scaled down, reverted, stopped and restored;
// only a scale that makes it larger is refused)
#[tokio::test]
async fn a_stored_job_over_the_limits_still_works() {
    let (api, log) = writable_api_with_pools();
    let mut body = job("batch", &[("g", 40_000), ("h", 40_000)]);
    let groups = body["Job"]["TaskGroups"].as_array_mut().unwrap();
    groups.extend((0..1000).map(|g| json!({"Name": format!("{g}"), "Count": 0})));
    groups[2]["Name"] = json!("n".repeat(4096));
    groups[2]["Tasks"] = Value::Array(vec![json!({"Name": "t", "Driver": "raw_exec"}); 10_001]);
    body["Job"]["Constraints"] = Value::Array(vec![json!({}); 100_001]);
    assert_eq!(put(&api, "/v1/jobs", &body).await.0, 400);
    stored(&log, &body).await;
    body["Job"]["Priority"] = json!(60);
    stored(&log, &body).await;

    let evaluate = json!({"JobID": "j"});
    assert_eq!(put(&api, "/v1/job/j/evaluate", &evaluate).await.0, 200);
    let uri = "/v1/job/j/scale";
    let (status, text) = put(&api, uri, &scale("g", 40_001)).await;
    assert_eq!(status, 500, "{text}");
    assert!(text.ends_with(": 80001 > 50000"), "{text}");
    for count in [40_000, 39_999] {
        assert_eq!(put(&api, uri, &scale("g", count)).await.0, 200, "{count}");
    }
    let revert = json!({"JobID": "j", "JobVersion": 0});
    assert_eq!(put(&api, "/v1/job/j/revert", &revert).await.0, 200);
    let r = send(api.clone(), "DELETE", "/v1/job/j", &Value::Null).await;
    assert_eq!(r.status(), StatusCode::OK);

    let saved = common::bytes(common::get(api, "/v1/operator/snapshot").await).await;
    let (api, _log) = writable_api_with_pools();
    let r = common::send_raw(api.clone(), "PUT", "/v1/operator/snapshot", &saved).await;
    assert_eq!(r.status(), StatusCode::OK);
    let read = json_of(common::get(api, "/v1/job/j").await).await;
    assert_eq!(read["TaskGroups"].as_array().unwrap().len(), 1002);
    assert_eq!(read["Stop"], true);
}

fn parameterized(short: u64) -> StateStore {
    nearly_full(
        "p",
        &json!({"ParameterizedJob": {"Payload": "forbidden"}}),
        short,
    )
}

/// Whether `text` is the refusal of a job without room for another child.
fn is_full(text: &str) -> bool {
    text.starts_with("job has ")
        && text.ends_with(
            " bytes each; one more makes more than the 268435456 bytes this server accepts",
        )
}

// req: API-003 (request limits plan Q5: a dispatch without room is a 429; a
// dispatch that is wrong is a 400 as before, and one that was made before is
// answered with its child)
#[tokio::test]
async fn a_dispatch_without_room_is_refused() {
    let (api, log, _) = leading_over(parameterized(0));
    let post = async |uri: &str, body: Value| {
        let r = send(api.clone(), "POST", uri, &body).await;
        let status = r.status();
        assert_eq!(
            r.headers()["content-type"]
                .to_str()
                .unwrap()
                .split(';')
                .next(),
            Some(if status == StatusCode::OK {
                "application/json"
            } else {
                "text/plain"
            })
        );
        (status, text(r).await)
    };
    for uri in [
        "/v1/job/p/dispatch",
        "/v1/job/p/dispatch?idempotency_token=new",
    ] {
        let (status, text) = post(uri, json!({})).await;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{uri}: {text}");
        assert!(is_full(&text), "{uri}: {text}");
    }
    let (status, text) = post("/v1/job/p/dispatch", json!({"Payload": "aGk="})).await;
    assert_eq!(
        (status, text.as_str()),
        (StatusCode::BAD_REQUEST, "payload is not allowed")
    );
    assert_eq!(log.reader().snapshot().index(), 10, "nothing was written");
    let (status, text) = post("/v1/job/p/dispatch?idempotency_token=tok", json!({})).await;
    assert_eq!(status, StatusCode::OK, "{text}");
    let answer: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(answer["DispatchedJobID"], "p/dispatch-1-early");
}

// req: API-003 (request limits plan Q5: the dispatches on their way count, so
// many at once do not pass the budget; one that failed counts no more)
#[tokio::test]
async fn dispatches_at_once_count_each_other() {
    let (mut api, log, _) = leading_over(parameterized(1));
    let open = hold(&mut api, &log);
    let post = async |api: &Api| {
        let r = send(api.clone(), "POST", "/v1/job/p/dispatch", &json!({})).await;
        (r.status(), text(r).await)
    };
    let first = tokio::spawn({
        let api = api.clone();
        async move { send(api, "POST", "/v1/job/p/dispatch", &json!({})).await }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(api.dispatching.lock().unwrap().len(), 1, "it waits");
    for _ in 0..2 {
        let (status, text) = post(&api).await;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{text}");
        assert!(is_full(&text), "{text}");
    }
    open.add_permits(1);
    assert_eq!(first.await.unwrap().status(), StatusCode::OK);
    assert!(api.dispatching.lock().unwrap().is_empty());

    let (api, log, _) = leading_over(parameterized(1));
    log.halt("disk gone");
    for _ in 0..2 {
        let (status, text) = post(&api).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{text}");
    }
}

// req: API-003 (request limits plan Q5: a dispatch that ends uncounted leaves
// the counts alone)
#[tokio::test]
async fn a_dispatch_that_is_not_counted_any_more_still_ends() {
    let (mut api, log, _) = leading_over(parameterized(5));
    let open = hold(&mut api, &log);
    let dispatch = tokio::spawn({
        let api = api.clone();
        async move { send(api, "POST", "/v1/job/p/dispatch", &json!({})).await }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(api.dispatching.lock().unwrap().len(), 1, "it waits");
    api.dispatching.lock().unwrap().clear();
    open.add_permits(1);
    assert_eq!(dispatch.await.unwrap().status(), StatusCode::OK);
    assert!(api.dispatching.lock().unwrap().is_empty());
}

// req: API-003 (request limits plan Q5: a forced launch without room is a 429)
#[tokio::test]
async fn a_forced_launch_without_room_is_refused() {
    let config = json!({"Periodic": {"Enabled": true, "Spec": "@hourly", "SpecType": "cron"}});
    for (short, want) in [(0, StatusCode::TOO_MANY_REQUESTS), (1, StatusCode::OK)] {
        let (api, _, _) = leading_over(nearly_full("p", &config, short));
        let r = send(api, "POST", "/v1/job/p/periodic/force", &Value::Null).await;
        let status = r.status();
        let text = text(r).await;
        assert_eq!(status, want, "{text}");
        assert_eq!(is_full(&text), short == 0, "{text}");
    }
}

// req: API-003 (request limits plan Q2: `IdPrefixTemplate` has at most 1024
// bytes)
#[tokio::test]
async fn a_long_id_prefix_is_refused() {
    let (api, _, _) = leading_over(parameterized(5));
    for (len, want) in [(1024, StatusCode::OK), (1025, StatusCode::BAD_REQUEST)] {
        let body = json!({"IdPrefixTemplate": "x".repeat(len)});
        let r = send(api.clone(), "POST", "/v1/job/p/dispatch", &body).await;
        assert_eq!(r.status(), want);
        if want != StatusCode::OK {
            assert_eq!(
                text(r).await,
                "a dispatch's IdPrefixTemplate has 1025 bytes, more than the 1024 this server accepts"
            );
        }
    }
}
