//! The limits on a job (request limits plan, Task 2; recorded scenario
//! `job-limits.toml`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use std::time::Duration;

use axum::http::StatusCode;
use common::{recording, send, text, writable_api};
use ronin_http::Api;
use ronin_http::jobs::{ERR_PLANS_BUSY, PLAN_WAIT, plan_turn};
use serde_json::{Value, json};

/// Whether `got` is `want`, where a placeholder of the recording stands for
/// any value.
fn same(want: &Value, got: &Value) -> bool {
    match (want, got) {
        (Value::String(w), _) if w.starts_with('<') && w.ends_with('>') => true,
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
// plan without a turn answers 503 after 10 s, other routes answer meanwhile,
// and a turn comes back; the turns are the process's, and nextest gives this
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
    ] {
        let r = send(api.clone(), method, uri, &body).await;
        assert_eq!(r.status(), StatusCode::OK, "{uri}");
    }
    assert_eq!(started.elapsed(), Duration::ZERO);
    held.pop();
    for _ in 0..3 {
        assert_eq!(plan().await.status(), StatusCode::OK);
    }
}
