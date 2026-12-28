//! What the answers with large job diffs take in memory. The peak is that of
//! the whole process, so each test needs one of its own, as nextest gives it.
//!
//! The limits are wide, as another machine or a coverage build takes other
//! amounts. They notice a diff that parses its jobs whole (a plan took 355 MB) and
//! diffs that are held together (the versions took 185 to 196), but not one whose
//! objects are structs and not text: with those the plan takes 135 MB, not 121,
//! and the versions 78 to 81, not 61 to 66.

#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used, clippy::indexing_slicing)] // test-only

mod common;

use axum::body::Body;
use axum::http::{Response, StatusCode};
use ronin_jobspec::canonical::canonicalize;
use ronin_server::log::Log;
use ronin_state::StateStore;
use serde_json::{Value, json};

/// The MB (10^6 bytes) of `key` in this process's `/proc` status.
fn memory(key: &str) -> usize {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = status.lines().find(|l| l.starts_with(key)).unwrap();
    let kb: usize = line.split_whitespace().nth(1).unwrap().parse().unwrap();
    kb * 1024 / 1_000_000
}

/// How many MB the process grows at most until it has answered, and the length
/// of the answer. Freed memory stays with the process, so what it has before
/// counts as used.
async fn peak(answer: impl Future<Output = Response<Body>>) -> (usize, usize) {
    // The peak starts again from here.
    std::fs::write("/proc/self/clear_refs", "5").unwrap();
    let before = memory("VmRSS");
    let answer = answer.await;
    assert_eq!(answer.status(), StatusCode::OK);
    let took = memory("VmHWM") - before;
    (took, common::bytes(answer).await.len())
}

/// A job with `checks` times `check` and a `Config` of `objects` objects.
fn job(checks: usize, check: &Value, objects: usize) -> Value {
    let list = |n, item: &Value| Value::Array(vec![item.clone(); n]);
    let task = json!({
        "Name": "t",
        "Driver": "raw_exec",
        "Services": [{"Checks": list(checks, check)}],
        "Config": {"l": list(objects, &json!({"a": 0}))},
    });
    json!({"ID": "f", "TaskGroups": [{"Name": "g", "Tasks": [task]}]})
}

// req: SCH-006 (request limits plan, "Done when": a plan of 2 MB takes less
// than 1 GiB; here a quarter of the case `full-body` of limits-measure.sh)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_plan_with_a_large_diff_keeps_its_memory() {
    let job = job(25_000, &json!({}), 55_000);
    let body = serde_json::to_vec(&json!({"Job": job, "Diff": true})).unwrap();
    drop(job);
    let (api, ..) = common::leading_api();
    let (took, len) = peak(common::send_raw(api, "PUT", "/v1/job/f/plan", &body)).await;
    assert!(len > 20_000_000);
    assert!(took < 180, "it took {took} MB");
}

// req: SCH-006, RFT-002 (request limits plan, "Done when": the version of a
// registered job is decided without the diff, which can be many times its size:
// here one long name for each item of a list. Every server does it, at each
// replay of its log too)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_registration_makes_no_diff() {
    let (api, log, _) = common::leading_api();
    for (version, name) in ["k", "l"].into_iter().enumerate() {
        let task = json!({
            "Name": "t",
            "Driver": "raw_exec",
            "Config": {name.repeat(5000): vec![0; 20_000]},
        });
        let job = json!({"ID": "f", "TaskGroups": [{"Name": "g", "Tasks": [task]}]});
        let body = serde_json::to_vec(&json!({"Job": job})).unwrap();
        let (took, _) = peak(common::send_raw(api.clone(), "PUT", "/v1/jobs", &body)).await;
        assert!(took < 60, "version {version} took {took} MB");
        let stored = log.reader().snapshot().job("default", "f").unwrap().version;
        assert_eq!(stored, u64::try_from(version).unwrap());
    }
}

// req: API-002 (request limits plan, "Done when": the versions of a job with
// their diffs take their answer and one diff, not all of them; here a tenth of
// the case `versions` of limits-measure.sh)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_versions_with_large_diffs_keep_their_memory() {
    let mut store = StateStore::new();
    let mut txn = store.txn(5).unwrap();
    for version in 0..6 {
        let check = json!({"Name": if version % 2 == 0 { "x" } else { "y" }});
        let mut job = canonicalize(&job(6000, &check, 20_000), "global").unwrap();
        job.version = version;
        txn.upsert_job_version(job);
    }
    txn.commit();
    let api = common::api(&store);
    let (took, len) = peak(common::get(api, "/v1/job/f/versions?diffs=true")).await;
    assert!(len > 50_000_000);
    assert!(took < 110, "it took {took} MB");
}
