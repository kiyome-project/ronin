//! Allocation stop (API-001…003; recorded scenario `allocations`; jobs
//! HTTP API plan Q28, Task 24).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use std::sync::Arc;

use axum::http::StatusCode;
use common::{json_of, recorded, send, text, writable_api};
use ronin_http::Api;
use ronin_server::applier::{PlanQueue, PlanResult};
use ronin_server::commit::Write;
use ronin_server::log::{LocalLog, Log};
use ronin_server::plan_request::PlanRequest;
use ronin_structs::{Allocation, Job};
use serde_json::Value;

/// An API whose state has the job `web` (at index 1) and its allocation
/// `a1` (at index 2).
async fn with_alloc() -> (Api, Arc<LocalLog>) {
    let (api, log) = writable_api();
    let job = Job {
        id: "web".into(),
        namespace: "default".into(),
        r#type: "service".into(),
        priority: 50,
        ..Default::default()
    };
    log.write(Write::Register {
        job: Box::new(job.clone()),
        eval_id: None,
        submission: ronin_server::commit::Submission::Carried,
    })
    .await
    .unwrap();
    let a = Allocation {
        id: "a1".into(),
        namespace: "default".into(),
        job_id: "web".into(),
        node_id: "n1".into(),
        task_group: "g".into(),
        desired_status: "run".into(),
        client_status: "running".into(),
        job: Some(Arc::new(job)),
        ..Default::default()
    };
    let plan = PlanResult {
        committed: PlanRequest {
            upsert: indexmap::IndexMap::from([("n1".to_string(), vec![a])]),
            ..Default::default()
        },
        ..Default::default()
    };
    log.write(Write::Plan(PlanQueue::default().ticket(), plan))
        .await
        .unwrap();
    (api, log)
}

// req: API-002 (the recorded allocation stop answer)
#[tokio::test]
async fn the_recorded_allocation_stop_answer() {
    let (api, _log) = with_alloc().await;
    let want = recorded("allocations", "stop-allocation");
    for (method, index) in [("POST", 3), ("PUT", 4)] {
        let r = send(api.clone(), method, "/v1/allocation/a1/stop", &Value::Null).await;
        assert_eq!(r.status(), StatusCode::OK);
        assert_eq!(
            r.headers()["content-type"],
            want["headers"]["content-type"].as_str().unwrap()
        );
        assert_eq!(r.headers()["x-nomad-index"], index.to_string().as_str());
        let got = json_of(r).await;
        let keys = |v: &Value| v.as_object().unwrap().keys().cloned().collect::<Vec<_>>();
        assert_eq!(keys(&got), keys(&want["body"]));
        assert_eq!(got["Index"], index);
        assert_ne!(got["EvalID"], "");
    }
}

// req: API-002 (a stop marks the allocation to migrate and writes an
// alloc-stop evaluation with the job's JobModifyIndex)
#[tokio::test]
async fn an_allocation_stop_marks_and_evaluates() {
    let (api, log) = with_alloc().await;
    let answer = json_of(send(api, "POST", "/v1/allocation/a1/stop", &Value::Null).await).await;
    let s = log.reader().snapshot();
    let a = s.alloc("a1").unwrap();
    assert_eq!(
        (a.desired_transition.migrate, a.alloc_modify_index),
        (Some(true), 3)
    );
    let e = s.eval(answer["EvalID"].as_str().unwrap()).unwrap();
    assert_eq!(
        (
            e.triggered_by.as_str(),
            e.job_id.as_str(),
            e.job_modify_index,
            e.create_index
        ),
        ("alloc-stop", "web", 1, 3)
    );
}

// req: API-003 (a missing allocation is the recorded 404)
#[tokio::test]
async fn missing_allocations_are_404() {
    let (api, log) = with_alloc().await;
    let want = recorded("allocations", "read-missing");
    let r = send(api, "POST", "/v1/allocation/nope/stop", &Value::Null).await;
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
    assert_eq!(r.headers()["x-nomad-index"], "2");
    assert_eq!(text(r).await, want["body"]["text"].as_str().unwrap());
    assert_eq!(log.reader().snapshot().index(), 2);
}
