//! The limits on a job (request limits plan, Task 2; recorded scenario
//! `job-limits.toml`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use common::{recording, send, text, writable_api};
use ronin_http::Api;
use serde_json::Value;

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
