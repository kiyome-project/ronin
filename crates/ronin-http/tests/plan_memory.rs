//! What a job plan with `Diff` takes in memory. A file of its own: the peak is
//! that of the whole process.

#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used, clippy::indexing_slicing)] // test-only

mod common;

use axum::http::StatusCode;
use serde_json::{Value, json};

/// The MB (10^6 bytes) of `key` in this process's `/proc` status.
fn memory(key: &str) -> usize {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = status.lines().find(|l| l.starts_with(key)).unwrap();
    let kb: usize = line.split_whitespace().nth(1).unwrap().parse().unwrap();
    kb * 1024 / 1_000_000
}

// req: SCH-006 (request limits plan, "Done when": a plan of 2 MB takes less
// than 1 GiB; here a quarter of the case `full-body` of limits-measure.sh)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_plan_with_a_large_diff_keeps_its_memory() {
    let list = |n, item: Value| Value::Array(vec![item; n]);
    let task = json!({
        "Name": "t",
        "Driver": "raw_exec",
        "Services": [{"Checks": list(25_000, json!({}))}],
        "Config": {"l": list(55_000, json!({"a": 0}))},
    });
    let job = json!({"ID": "f", "TaskGroups": [{"Name": "g", "Tasks": [task]}]});
    let body = serde_json::to_vec(&json!({"Job": job, "Diff": true})).unwrap();
    drop((task, job));
    let (api, ..) = common::leading_api();
    // Freed memory stays with the process, so what it has now counts as used.
    let before = memory("VmRSS");
    let answer = common::send_raw(api, "PUT", "/v1/job/f/plan", &body).await;
    assert_eq!(answer.status(), StatusCode::OK);
    assert!(common::bytes(answer).await.len() > 20_000_000);
    let took = memory("VmHWM") - before;
    assert!(took < 180, "it took {took} MB");
}
