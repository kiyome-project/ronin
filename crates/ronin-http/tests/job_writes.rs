//! The job writes (API-001…004; recorded scenario `jobs.toml`; jobs HTTP
//! API plan Q24, Task 22).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::response::Response;
use common::{json_of, recorded, send, text, writable_api};
use ronin_http::{Api, router};
use ronin_server::log::{LocalLog, Log};
use serde_json::{Value, json};
use std::sync::Arc;
use tower::ServiceExt;

/// The request body of the `jobs` scenario's step `name`.
fn request_body(name: &str) -> Value {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/api/scenarios/jobs.toml"
    );
    let scenario: toml::Value = toml::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let body = scenario["step"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"].as_str() == Some(name))
        .unwrap()["body"]
        .as_str()
        .unwrap()
        .to_owned();
    serde_json::from_str(&body).unwrap()
}

async fn register(api: &Api, body: &Value) -> Value {
    let r = send(api.clone(), "PUT", "/v1/jobs", body).await;
    assert_eq!(r.status(), StatusCode::OK);
    json_of(r).await
}

// req: API-002 (the recorded register answer: its keys, headers and equal
// indexes)
#[tokio::test]
async fn the_recorded_register_answer() {
    let (api, _log) = writable_api();
    let r = send(api, "PUT", "/v1/jobs", &request_body("register")).await;
    let want = recorded("jobs", "register");
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(
        r.headers()["content-type"],
        want["headers"]["content-type"].as_str().unwrap()
    );
    assert!(r.headers().get("x-nomad-knownleader").is_none());
    let index = r.headers()["x-nomad-index"].to_str().unwrap().to_owned();
    let got = json_of(r).await;
    let keys = |v: &Value| v.as_object().unwrap().keys().cloned().collect::<Vec<_>>();
    assert_eq!(keys(&got), keys(&want["body"]));
    assert_eq!(got["Index"].to_string(), index);
    assert_eq!(got["EvalCreateIndex"], got["Index"]);
    assert_eq!(got["JobModifyIndex"], got["Index"]);
    assert_eq!(
        (
            &got["KnownLeader"],
            &got["LastContact"],
            &got["NextToken"],
            &got["Warnings"]
        ),
        (&json!(false), &json!(0), &json!(""), &json!(""))
    );
    assert_ne!(got["EvalID"], "");
}

// req: API-002 (register writes the job and its evaluation)
#[tokio::test]
async fn register_writes_the_job_and_its_evaluation() {
    let (api, log) = writable_api();
    let answer = register(&api, &request_body("register")).await;
    let index = answer["Index"].as_u64().unwrap();
    let s = log.reader().snapshot();
    let job = s.job("default", "fixture-jobs").unwrap();
    assert_eq!(
        (
            job.version,
            job.job_modify_index,
            job.create_index,
            job.status.as_str()
        ),
        (0, index, index, "pending")
    );
    assert_eq!(job.submit_time, 1_767_225_600_000_000_000);
    assert_eq!(job.restart_policy_is_canonical(), ());
    assert!(s.job_version("default", "fixture-jobs", 0).is_some());
    assert!(s.job_summary("default", "fixture-jobs").is_some());
    let eval = s.eval(answer["EvalID"].as_str().unwrap()).unwrap();
    assert_eq!(
        (
            eval.triggered_by.as_str(),
            eval.status.as_str(),
            eval.job_modify_index,
            eval.priority,
            eval.r#type.as_str(),
            eval.create_index
        ),
        ("job-register", "pending", index, 50, "service", index)
    );
}

trait Canonical {
    fn restart_policy_is_canonical(&self);
}

impl Canonical for ronin_structs::Job {
    /// Registration stores the canonicalized job (the group's restart
    /// policy is filled in).
    fn restart_policy_is_canonical(&self) {
        let g = &self.task_groups.as_ref().unwrap()[0];
        assert_eq!(g.restart_policy.as_ref().unwrap().attempts, 2);
    }
}

// req: API-002 (an unchanged job keeps its version and its JobModifyIndex,
// which the answer names while its evaluation is new: recorded
// `system.json`, step `sj-unchanged`; a changed one gets the next version)
#[tokio::test]
async fn versions_follow_changes() {
    let (api, log) = writable_api();
    let body = request_body("register");
    let first = register(&api, &body).await;
    let again = register(&api, &body).await;
    let s = log.reader().snapshot();
    let job = s.job("default", "fixture-jobs").unwrap();
    assert_eq!(job.version, 0, "unchanged");
    assert_eq!(job.job_modify_index, first["Index"].as_u64().unwrap());
    assert_eq!(again["JobModifyIndex"], first["JobModifyIndex"]);
    assert_eq!(again["EvalCreateIndex"], again["Index"]);
    assert!(again["Index"].as_u64() > first["Index"].as_u64());
    let mut changed = body.clone();
    changed["Job"]["TaskGroups"][0]["Count"] = json!(2);
    register(&api, &changed).await;
    let s = log.reader().snapshot();
    assert_eq!(s.job("default", "fixture-jobs").unwrap().version, 1);
    assert_eq!(s.job_versions("default", "fixture-jobs").count(), 2);
    assert_eq!(
        s.job("default", "fixture-jobs").unwrap().create_index,
        1,
        "kept"
    );
}

// req: JS-004 (a job read from the API is taken again as it is, and is unchanged. No
// type of job is given a `reschedule` block that the next registration would refuse)
#[tokio::test]
async fn a_job_read_back_registers_again() {
    for kind in ["batch", "service", "system", "sysbatch"] {
        let (api, log) = writable_api();
        let mut body = request_body("register");
        body["Job"]["Type"] = json!(kind);
        register(&api, &body).await;
        let uri = "/v1/job/fixture-jobs";
        let job = json_of(send(api.clone(), "GET", uri, &Value::Null).await).await;
        let policy = &job["TaskGroups"][0]["ReschedulePolicy"];
        assert_eq!(
            policy.is_null(),
            kind.starts_with("sys"),
            "{kind}: {policy}"
        );
        register(&api, &json!({"Job": job})).await;
        let s = log.reader().snapshot();
        assert_eq!(
            s.job("default", "fixture-jobs").unwrap().version,
            0,
            "{kind}"
        );
    }
}

// req: API-002 (as recorded, `job-warnings` `both`: a validation has the warnings of a
// registration, that of the `reschedule` block first)
#[tokio::test]
async fn both_routes_answer_the_warnings() {
    let (api, _log) = writable_api();
    let body = json!({"Job": {"ID": "both", "Type": "service", "TaskGroups": [{
        "Name": "grp",
        "ReschedulePolicy": {"Attempts": 0, "Delay": 1_000_000_000, "Unlimited": true},
        "Tasks": [{"Name": "tk", "Driver": "raw_exec",
            "Services": [{"Name": "svc", "Provider": "nomad"}]}],
    }]}});
    for uri in ["/v1/validate/job", "/v1/jobs"] {
        let r = send(api.clone(), "PUT", uri, &body).await;
        assert_eq!(r.status(), StatusCode::OK, "{uri}");
        assert_eq!(
            json_of(r).await["Warnings"],
            "2 warnings:\n\n* Group \"grp\" has warnings: 1 error occurred:\n\t* Reschedule \
             policy has unlimited attempts enabled and a low delay; reschedule thrashing \
             possible\n* task \"tk\" in group \"grp\" defines services, but has no \
             shutdown_delay set",
            "{uri}"
        );
    }
}

/// The request body of the `backlog` scenario's step `step`, as recorded.
fn backlog_request(step: &str) -> Value {
    common::recording("backlog")["steps"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == step)
        .unwrap()["request"]["body"]
        .clone()
}

/// A writable API as the `backlog` scenario starts: the built-in pools and
/// its pool `empty` (step `pool`).
async fn backlog_api() -> (Api, Arc<LocalLog>) {
    let (api, log) = common::writable_api_with_pools();
    let r = send(
        api.clone(),
        "PUT",
        "/v1/node/pools",
        &backlog_request("pool"),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
    (api, log)
}

// req: API-002 (a job registered without `Name` reads back with its ID as
// name: recorded `backlog` `noname`, `noname-read`; plan Q133)
#[tokio::test]
async fn a_missing_name_takes_the_id() {
    let (api, _log) = backlog_api().await;
    let body = backlog_request("noname");
    assert!(body["Job"].get("Name").is_none());
    register(&api, &body).await;
    let read = json_of(common::get(api, "/v1/job/noname").await).await;
    assert_eq!(
        read["Name"],
        recorded("backlog", "noname-read")["body"]["Name"]
    );
    assert_eq!(read["Name"], "noname");
}

/// The request body of the `search` scenario's step `step`, as recorded.
fn search_request(step: &str) -> Value {
    common::recording("search")["steps"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == step)
        .unwrap()["request"]["body"]
        .clone()
}

// req: API-002 (a task with services and no shutdown_delay registers with
// the recorded warning: `search` step `runner`)
#[tokio::test]
async fn a_task_service_without_a_shutdown_delay_warns() {
    let (api, _log) = backlog_api().await;
    let body = search_request("runner");
    let got = register(&api, &body).await;
    assert_eq!(
        got["Warnings"],
        recorded("search", "runner")["body"]["Warnings"]
    );
    assert_eq!(
        got["Warnings"],
        "1 warning:\n\n* task \"t\" in group \"g\" defines services, but has no shutdown_delay set"
    );
    // With a shutdown delay, no warning.
    let mut body = body;
    body["Job"]["TaskGroups"][0]["Tasks"][0]["ShutdownDelay"] = json!(1_000_000_000_i64);
    assert_eq!(register(&api, &body).await["Warnings"], "");
}

// req: API-002 (a task service and a group service, neither with a
// shutdown_delay: two warnings, the task's first, joined by `\n* `;
// observed on the 2.0.7 reference, docs/protocol/http-api.md "Search")
#[tokio::test]
async fn a_group_service_warns_after_its_tasks() {
    let (api, _log) = backlog_api().await;
    let mut body = search_request("runner");
    body["Job"]["TaskGroups"][0]["Services"] = json!([{"Name": "gsvc", "Provider": "nomad"}]);
    assert_eq!(
        register(&api, &body).await["Warnings"],
        "2 warnings:\n\n\
         * task \"t\" in group \"g\" defines services, but has no shutdown_delay set\n\
         * group \"g\" defines services, but neither the group nor any of its tasks have \
         shutdown_delay set"
    );
    // A group shutdown delay silences the group's item only.
    body["Job"]["TaskGroups"][0]["ShutdownDelay"] = json!(1_000_000_000_i64);
    assert_eq!(
        register(&api, &body).await["Warnings"],
        "1 warning:\n\n* task \"t\" in group \"g\" defines services, but has no shutdown_delay set"
    );
}

// req: API-002 (three warnings, the oversized source's last: the plural
// and the separator are observed, the order against the source is
// provisional, plan Q142)
#[tokio::test]
async fn warnings_are_listed_together() {
    let (api, _log) = backlog_api().await;
    let mut body = search_request("runner");
    let task = body["Job"]["TaskGroups"][0]["Tasks"][0].clone();
    let mut other = task.clone();
    other["Name"] = json!("u");
    body["Job"]["TaskGroups"][0]["Tasks"] = json!([task, other]);
    body["Submission"] = json!({"Source": "a".repeat(1_000_001), "Format": "hcl2"});
    assert_eq!(
        register(&api, &body).await["Warnings"],
        "3 warnings:\n\n\
         * task \"t\" in group \"g\" defines services, but has no shutdown_delay set\n\
         * task \"u\" in group \"g\" defines services, but has no shutdown_delay set\n\
         * job source size of 1.0 MB exceeds maximum of 1.0 MB and will be discarded"
    );
}

// req: API-002 (an unchanged registration answers the job's ModifyIndex,
// moved by its status, not its JobModifyIndex; it rewrites neither the job
// nor its version, and its evaluation names no JobModifyIndex: recorded
// `backlog` `ur-again`, `ur-again-done`, `ur-read`, `ur-versions`; plan
// Q134)
#[tokio::test]
async fn an_unchanged_registration_answers_the_jobs_modify_index() {
    use ronin_server::applier::{PlanQueue, PlanResult};
    use ronin_server::plan_request::PlanRequest;
    let (api, log) = backlog_api().await;
    let body = backlog_request("ur");
    let first = register(&api, &body).await;
    let registered = first["Index"].as_u64().unwrap();
    // An allocation turns the job `running` in a write of its own.
    let stored = log
        .reader()
        .snapshot()
        .job("default", "ur")
        .unwrap()
        .clone();
    let a = ronin_structs::Allocation {
        id: "a1".into(),
        namespace: "default".into(),
        job_id: "ur".into(),
        node_id: "n1".into(),
        task_group: "g".into(),
        desired_status: "run".into(),
        client_status: "running".into(),
        job: Some(Arc::new(stored.as_ref().clone())),
        ..Default::default()
    };
    let plan = PlanResult {
        committed: PlanRequest {
            upsert: indexmap::IndexMap::from([("n1".to_string(), vec![a])]),
            ..Default::default()
        },
        ..Default::default()
    };
    let (moved, _) = log
        .write(ronin_server::commit::Write::Plan(
            PlanQueue::default().ticket(),
            plan,
        ))
        .await
        .unwrap();
    let before = log.reader().snapshot();
    let job = before.job("default", "ur").unwrap();
    assert_eq!(
        (job.status.as_str(), job.modify_index, job.job_modify_index),
        ("running", moved, registered)
    );

    let again = register(&api, &body).await;
    let index = again["Index"].as_u64().unwrap();
    assert!(index > moved);
    assert_eq!(
        again["JobModifyIndex"],
        json!(moved),
        "the job's ModifyIndex"
    );
    assert_eq!(again["EvalCreateIndex"], json!(index));
    let s = log.reader().snapshot();
    assert_eq!(s.job("default", "ur"), before.job("default", "ur"));
    assert_eq!(
        s.job_version("default", "ur", 0),
        before.job_version("default", "ur", 0)
    );
    let eval = json_of(
        common::get(
            api,
            &format!("/v1/evaluation/{}", again["EvalID"].as_str().unwrap()),
        )
        .await,
    )
    .await;
    assert!(eval.get("JobModifyIndex").is_none(), "{eval}");
    assert!(
        recorded("backlog", "ur-again-done")["body"]
            .get("JobModifyIndex")
            .is_none()
    );
}

// req: API-003 (the recorded invalid registration)
#[tokio::test]
async fn an_invalid_job_is_the_recorded_500() {
    let (api, log) = writable_api();
    let r = send(api, "PUT", "/v1/jobs", &request_body("register-invalid")).await;
    let want = recorded("jobs", "register-invalid");
    assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(text(r).await, want["body"]["text"].as_str().unwrap());
    assert_eq!(log.reader().snapshot().index(), 0, "nothing written");
}

// req: API-002 (periodic and parameterized parents get no evaluation)
#[tokio::test]
async fn parents_get_no_evaluation() {
    for parent in [
        json!({"Periodic": {"Enabled": true, "Spec": "*/5 * * * *", "SpecType": "cron"}}),
        json!({"ParameterizedJob": {"Payload": "optional"}}),
    ] {
        let (api, log) = writable_api();
        let mut body = request_body("register");
        for (k, v) in parent.as_object().unwrap() {
            body["Job"][k] = v.clone();
        }
        let answer = register(&api, &body).await;
        assert_eq!(
            (&answer["EvalID"], &answer["EvalCreateIndex"]),
            (&json!(""), &json!(0))
        );
        let s = log.reader().snapshot();
        assert_eq!(s.evals().count(), 0);
        assert_eq!(s.job("default", "fixture-jobs").unwrap().status, "running");
    }
}

// req: API-003 (malformed registrations)
#[tokio::test]
async fn malformed_registrations_are_400() {
    let (api, log) = writable_api();
    for body in [json!({}), json!({"Job": 5}), json!("x")] {
        let r = send(api.clone(), "PUT", "/v1/jobs", &body).await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{body}");
    }
    // The namespace the job goes into must exist (plan Q83).
    log.write(ronin_server::commit::Write::UpsertNamespace(Box::new(
        ronin_structs::Namespace {
            name: "apps".into(),
            ..Default::default()
        },
    )))
    .await
    .unwrap();
    // POST is the same as PUT.
    let r = send(
        api,
        "POST",
        "/v1/jobs?namespace=apps",
        &request_body("register"),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
}

// req: API-003 (a write the log refuses is a 500)
#[tokio::test]
async fn a_refused_write_is_a_500() {
    let api = common::api(&ronin_state::StateStore::new());
    let r = send(api, "PUT", "/v1/jobs", &request_body("register")).await;
    assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        text(r).await,
        "the log halted: read-only",
        "the halt's reason is answered"
    );
}

/// The answer's keys.
fn keys(v: &Value) -> Vec<String> {
    v.as_object().unwrap().keys().cloned().collect()
}

/// Checks `r` against the recorded write answer `want`: status, keys, the
/// index header and the fixed fields; returns its body.
async fn recorded_write(r: Response, want: &Value) -> Value {
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(
        r.headers()["content-type"],
        want["headers"]["content-type"].as_str().unwrap()
    );
    let index = r.headers()["x-nomad-index"].to_str().unwrap().to_owned();
    let got = json_of(r).await;
    assert_eq!(keys(&got), keys(&want["body"]));
    assert_eq!(got["Index"].to_string(), index);
    assert_eq!(got["EvalCreateIndex"], got["Index"]);
    assert_eq!(
        (&got["KnownLeader"], &got["LastContact"], &got["NextToken"]),
        (&json!(false), &json!(0), &json!(""))
    );
    assert_ne!(got["EvalID"], "");
    got
}

async fn registered() -> (Api, Arc<LocalLog>) {
    let (api, log) = writable_api();
    register(&api, &request_body("register")).await;
    (api, log)
}

// req: API-002 (the recorded stop answer)
#[tokio::test]
async fn the_recorded_stop_answer() {
    let (api, _log) = registered().await;
    let r = send(api, "DELETE", "/v1/job/fixture-jobs", &Value::Null).await;
    let got = recorded_write(r, &recorded("jobs", "stop")).await;
    assert_eq!(got["JobModifyIndex"], got["Index"]);
    assert_eq!(
        (&got["VolumeEvalID"], &got["VolumeEvalIndex"]),
        (&json!(""), &json!(0))
    );
}

// req: API-002 (a stop writes a stopped version with a job-deregister
// evaluation; the job keeps its status until that evaluation completes,
// then reads back as recorded: `dead` at the completion's index, after
// its `JobModifyIndex`; plan Q119)
#[tokio::test]
async fn stop_writes_a_stopped_version() {
    let (api, log) = registered().await;
    let answer =
        json_of(send(api.clone(), "DELETE", "/v1/job/fixture-jobs", &Value::Null).await).await;
    let read = || async {
        json_of(send(api.clone(), "GET", "/v1/job/fixture-jobs", &Value::Null).await).await
    };
    let stopping = read().await;
    assert_eq!(
        (&stopping["Stop"], &stopping["Status"]),
        (&json!(true), &json!("pending")),
        "never scheduled, still pending while its evaluation is"
    );
    let s = log.reader().snapshot();
    let eval = s
        .eval(answer["EvalID"].as_str().unwrap())
        .unwrap()
        .as_ref()
        .clone();
    assert_eq!(eval.triggered_by, "job-deregister");
    assert_eq!(eval.job_modify_index, answer["Index"].as_u64().unwrap());
    // The recorded scenario reads the job once the evaluation completed.
    let complete = ronin_structs::Evaluation {
        status: "complete".into(),
        ..eval
    };
    let (done, _) = log
        .write(ronin_server::commit::Write::Evaluations(vec![Arc::new(
            complete,
        )]))
        .await
        .unwrap();
    let job = read().await;
    let want = &recorded("jobs", "read-stopped")["body"];
    assert_eq!(
        (&job["Version"], &job["Stop"], &job["Status"]),
        (&want["Version"], &want["Stop"], &want["Status"])
    );
    assert_eq!(job["JobModifyIndex"], answer["Index"]);
    assert_eq!(job["ModifyIndex"], done);
}

// req: API-002 (the recorded purge answer)
#[tokio::test]
async fn the_recorded_purge_answer() {
    let (api, _log) = registered().await;
    let r = send(
        api,
        "DELETE",
        "/v1/job/fixture-jobs?purge=true",
        &Value::Null,
    )
    .await;
    let got = recorded_write(r, &recorded("jobs", "purge")).await;
    assert_eq!(got["JobModifyIndex"], got["Index"]);
}

// req: API-003 (a purged job reads as the recorded 404)
#[tokio::test]
async fn purge_removes_the_job() {
    let (api, log) = registered().await;
    let r = send(
        api.clone(),
        "DELETE",
        "/v1/job/fixture-jobs?purge=true",
        &Value::Null,
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
    let r = send(api, "GET", "/v1/job/fixture-jobs", &Value::Null).await;
    let want = recorded("jobs", "read-purged");
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
    assert_eq!(text(r).await, want["body"]["text"].as_str().unwrap());
    let s = log.reader().snapshot();
    assert_eq!(s.job_versions("default", "fixture-jobs").count(), 0);
    assert!(s.job_summary("default", "fixture-jobs").is_none());
}

// req: API-002 (the recorded evaluate answer: the job's own
// JobModifyIndex)
#[tokio::test]
async fn the_recorded_evaluate_answer() {
    let (api, log) = registered().await;
    let body = json!({"EvalOptions": {"ForceReschedule": false}, "JobID": "fixture-jobs"});
    let r = send(api, "POST", "/v1/job/fixture-jobs/evaluate", &body).await;
    let got = recorded_write(r, &recorded("evaluations", "force-evaluate")).await;
    assert_eq!(
        (&got["JobModifyIndex"], &got["Index"]),
        (&json!(1), &json!(2))
    );
    assert_eq!(got["Warnings"], "");
    let s = log.reader().snapshot();
    let eval = s.eval(got["EvalID"].as_str().unwrap()).unwrap();
    assert_eq!(
        (eval.triggered_by.as_str(), eval.job_modify_index),
        ("job-register", 1)
    );
}

// req: API-003 (the evaluate body as recorded: `{}` is 400 "Job ID must
// be specified", another JobID 400 "JobID not same as job name"; the same
// JobID and an empty body evaluate; plan Q64)
#[tokio::test]
async fn evaluate_body_rules() {
    let (api, _log) = registered().await;
    for (body, step) in [
        (json!({}), "evaluate-empty-object"),
        (json!({"JobID": "other"}), "evaluate-other-id"),
    ] {
        let want = recorded("followups", step);
        let r = send(api.clone(), "POST", "/v1/job/fixture-jobs/evaluate", &body).await;
        assert_eq!(
            u64::from(r.status().as_u16()),
            want["status"].as_u64().unwrap(),
            "{step}"
        );
        assert_eq!(
            text(r).await,
            want["body"]["text"].as_str().unwrap(),
            "{step}"
        );
    }
    let r = send(
        api,
        "POST",
        "/v1/job/fixture-jobs/evaluate",
        &json!({"JobID": "fixture-jobs"}),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
}

// req: API-003 (evaluate takes PUT, an empty body and ignores unknown
// fields; a malformed body is a 400)
#[tokio::test]
async fn evaluate_bodies() {
    let (api, _log) = registered().await;
    for (method, body) in [
        ("PUT", Value::Null),
        ("POST", json!({"JobID": "fixture-jobs", "Other": 1})),
    ] {
        let r = router(api.clone())
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri("/v1/job/fixture-jobs/evaluate")
                    .body(if body.is_null() {
                        Body::empty()
                    } else {
                        Body::from(body.to_string())
                    })
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK, "{method} {body}");
    }
    let r = send(api, "POST", "/v1/job/fixture-jobs/evaluate", &json!([1])).await;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
}

// req: API-002 (ForceReschedule marks the job's failed allocations)
#[tokio::test]
async fn force_reschedule_marks_failed_allocations() {
    use ronin_server::applier::{PlanQueue, PlanResult};
    use ronin_server::commit::Write;
    use ronin_server::plan_request::PlanRequest;
    use ronin_structs::Allocation;

    let (api, log) = registered().await;
    let failed = Allocation {
        id: "af".into(),
        namespace: "default".into(),
        job_id: "fixture-jobs".into(),
        node_id: "n1".into(),
        task_group: "g".into(),
        desired_status: "run".into(),
        client_status: "failed".into(),
        ..Default::default()
    };
    let plan = PlanResult {
        committed: PlanRequest {
            upsert: indexmap::IndexMap::from([("n1".to_string(), vec![failed])]),
            ..Default::default()
        },
        ..Default::default()
    };
    log.write(Write::Plan(PlanQueue::default().ticket(), plan))
        .await
        .unwrap();
    let body = json!({"EvalOptions": {"ForceReschedule": true}, "JobID": "fixture-jobs"});
    let answer = json_of(send(api, "POST", "/v1/job/fixture-jobs/evaluate", &body).await).await;
    let s = log.reader().snapshot();
    let a = s.alloc("af").unwrap();
    assert_eq!(a.desired_transition.force_reschedule, Some(true));
    assert_eq!(a.alloc_modify_index, answer["Index"].as_u64().unwrap());
}

// req: API-003 (writes to a missing job are the recorded 404, at the
// state's index)
#[tokio::test]
async fn missing_jobs_are_404() {
    let (api, log) = registered().await;
    let want = recorded("jobs", "read-missing");
    for (method, uri) in [
        ("DELETE", "/v1/job/nope"),
        ("DELETE", "/v1/job/nope?purge=true"),
        ("POST", "/v1/job/nope/evaluate"),
        ("DELETE", "/v1/job/fixture-jobs?namespace=other"),
    ] {
        let r = send(api.clone(), method, uri, &json!({"JobID": "nope"})).await;
        assert_eq!(r.status(), StatusCode::NOT_FOUND, "{method} {uri}");
        assert_eq!(r.headers()["x-nomad-index"], "1");
        assert_eq!(text(r).await, want["body"]["text"].as_str().unwrap());
    }
    assert_eq!(log.reader().snapshot().index(), 1, "nothing written");
}

// req: API-003 (purge parses as Go's strconv.ParseBool: another value is
// Q131's 500 and writes nothing; provisional for purge, recorded for
// `diffs` and `meta`)
#[tokio::test]
async fn a_malformed_purge_is_500() {
    let (api, log) = registered().await;
    let r = send(
        api.clone(),
        "DELETE",
        "/v1/job/fixture-jobs?purge=maybe",
        &Value::Null,
    )
    .await;
    assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        text(r).await,
        "Failed to parse value of \"purge\" (maybe) as a bool: strconv.ParseBool: parsing \"maybe\": invalid syntax"
    );
    assert_eq!(log.reader().snapshot().index(), 1);
    let r = send(api, "DELETE", "/v1/job/fixture-jobs?purge=T", &Value::Null).await;
    assert_eq!(r.status(), StatusCode::OK);
    let s = log.reader().snapshot();
    assert!(s.job("default", "fixture-jobs").is_none(), "T purges");
}

// req: API-003 (evaluating a periodic parent is refused with a 500)
#[tokio::test]
async fn a_periodic_parent_is_not_evaluated() {
    let (api, log) = writable_api();
    let mut body = request_body("register");
    body["Job"]["Periodic"] = json!({"Enabled": true, "Spec": "*/5 * * * *", "SpecType": "cron"});
    register(&api, &body).await;
    let r = send(
        api,
        "POST",
        "/v1/job/fixture-jobs/evaluate",
        &json!({"JobID": "fixture-jobs"}),
    )
    .await;
    assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(text(r).await, ronin_server::commit::ERR_EVALUATE_PERIODIC);
    assert_eq!(log.reader().snapshot().evals().count(), 0);
}

// req: API-002 (a parameterized or periodic job is removed without an
// evaluation: EvalID "", EvalCreateIndex the write's index, as recorded
// in node_pools.toml `purge-job`; stopping it likewise, provisional)
#[tokio::test]
async fn removing_a_parent_job_writes_no_evaluation() {
    for (purge, kind) in [
        (true, "ParameterizedJob"),
        (false, "ParameterizedJob"),
        (true, "Periodic"),
    ] {
        let (api, log) = writable_api();
        let mut body = request_body("register");
        body["Job"][kind] = if kind == "Periodic" {
            json!({"Enabled": true, "Spec": "*/5 * * * *", "SpecType": "cron"})
        } else {
            json!({})
        };
        register(&api, &body).await;
        let evals_before = log.reader().snapshot().evals().count();
        let uri = format!("/v1/job/fixture-jobs?purge={purge}");
        let r = send(api, "DELETE", &uri, &Value::Null).await;
        assert_eq!(r.status(), StatusCode::OK, "{kind} {purge}");
        let answer = json_of(r).await;
        assert_eq!(answer["EvalID"], "", "{kind} {purge}");
        assert_eq!(answer["EvalCreateIndex"], answer["Index"], "{kind} {purge}");
        assert_eq!(
            log.reader().snapshot().evals().count(),
            evals_before,
            "{kind} {purge}"
        );
    }
}

mod namespaces {
    use super::*;

    async fn with_namespaces(log: &LocalLog, names: &[&str]) {
        for name in names {
            log.write(ronin_server::commit::Write::UpsertNamespace(Box::new(
                ronin_structs::Namespace {
                    name: (*name).into(),
                    ..Default::default()
                },
            )))
            .await
            .unwrap();
        }
    }

    fn body_in(ns: Option<&str>) -> Value {
        let mut body = request_body("register");
        if let Some(ns) = ns {
            body["Job"]["Namespace"] = json!(ns);
        }
        body
    }

    /// The namespace the job `fixture-jobs` was registered in.
    fn namespace_of(log: &LocalLog) -> String {
        log.reader()
            .snapshot()
            .jobs()
            .find(|j| j.id == "fixture-jobs")
            .unwrap()
            .namespace
            .clone()
    }

    // req: API-004 (an explicit ?namespace= wins over Job.Namespace; without
    // it the body counts; `*` names none; plan Q84, recorded
    // `register-query-wins`)
    #[tokio::test]
    async fn the_query_namespace_wins() {
        for (query, body_ns, want) in [
            ("?namespace=a", Some("b"), "a"),
            ("", Some("b"), "b"),
            ("?namespace=*", Some("b"), "b"),
            ("?namespace=default", Some("b"), "default"),
            // An empty query names none (provisional).
            ("?namespace=", Some("b"), "b"),
            ("", None, "default"),
        ] {
            let (api, log) = writable_api();
            with_namespaces(&log, &["a", "b"]).await;
            let r = send(api, "PUT", &format!("/v1/jobs{query}"), &body_in(body_ns)).await;
            assert_eq!(r.status(), StatusCode::OK, "{query} {body_ns:?}");
            assert_eq!(namespace_of(&log), want, "{query} {body_ns:?}");
        }
    }

    // req: API-003 (a job in a namespace or node pool that does not exist is
    // the recorded 500 multierror, by body or by query; plan Q83)
    #[tokio::test]
    async fn a_job_needs_its_namespace() {
        for (uri, body, id, step) in [
            (
                "/v1/jobs",
                body_in(Some("ghost")),
                "k",
                "register-missing-body",
            ),
            (
                "/v1/jobs?namespace=ghost",
                body_in(None),
                "k",
                "register-missing-query",
            ),
        ] {
            let (api, log) = writable_api();
            let mut body = body;
            body["Job"]["ID"] = json!(id);
            body["Job"]["Name"] = json!(id);
            let r = send(api, "PUT", uri, &body).await;
            assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR, "{step}");
            assert_eq!(
                text(r).await,
                recorded("namespaces", step)["body"]["raw"]
                    .as_str()
                    .unwrap(),
                "{step}"
            );
            assert_eq!(log.reader().snapshot().jobs().count(), 0);
        }
        let (api, _log) = writable_api();
        let mut body = body_in(None);
        body["Job"]["ID"] = json!("p");
        body["Job"]["Name"] = json!("p");
        body["Job"]["NodePool"] = json!("ghostpool");
        let r = send(api, "PUT", "/v1/jobs", &body).await;
        assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            text(r).await,
            recorded("namespaces", "register-missing-pool")["body"]["raw"]
                .as_str()
                .unwrap()
        );
    }

    // req: API-004 (reads in a namespace that does not exist answer as for
    // an empty one; recorded)
    #[tokio::test]
    async fn reads_in_a_missing_namespace_are_empty() {
        let (api, _log) = writable_api();
        for (uri, status) in [
            ("/v1/jobs?namespace=ghost", StatusCode::OK),
            ("/v1/job/j?namespace=ghost", StatusCode::NOT_FOUND),
            ("/v1/evaluations?namespace=ghost", StatusCode::OK),
        ] {
            let r = send(api.clone(), "GET", uri, &Value::Null).await;
            assert_eq!(r.status(), status, "{uri}");
        }
    }
}

mod validation {
    use super::*;
    use common::recording;

    /// The steps of `scenario` that send a job to register or plan and are
    /// refused with a multierror text: `(name, method, path, body, text)`.
    fn refusals(scenario: &str) -> Vec<(String, String, String, Value, String)> {
        recording(scenario)["steps"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|s| {
                let path = s["request"]["path"].as_str()?;
                let body = &s["response"]["body"];
                let text = body["raw"].as_str().or(body["text"].as_str())?;
                let job = path.starts_with("/v1/jobs")
                    || (path.starts_with("/v1/job/") && path.ends_with("/plan"));
                (job && text.contains(" occurred:")).then(|| {
                    (
                        s["name"].as_str().unwrap().to_owned(),
                        s["request"]["method"].as_str().unwrap().to_owned(),
                        path.to_owned(),
                        s["request"]["body"].clone(),
                        text.to_owned(),
                    )
                })
            })
            .collect()
    }

    /// Sends each refusal to a fresh API and compares the answer with the
    /// recording byte for byte: a 500 `text/plain` without index headers,
    /// nothing written.
    async fn refused_as_recorded(scenario: &str) -> usize {
        let steps = refusals(scenario);
        for (name, method, path, body, want) in &steps {
            let (api, log) = writable_api();
            let r = send(api, method, path, body).await;
            assert_eq!(
                r.status(),
                StatusCode::INTERNAL_SERVER_ERROR,
                "{scenario}/{name}"
            );
            assert_eq!(
                r.headers()["content-type"],
                "text/plain; charset=utf-8",
                "{scenario}/{name}"
            );
            assert!(r.headers().get("x-nomad-index").is_none(), "{name}");
            assert_eq!(&text(r).await, want, "{scenario}/{name}");
            assert_eq!(
                log.reader().snapshot().index(),
                0,
                "{name}: nothing written"
            );
        }
        steps.len()
    }

    // req: API-003 (the recorded refusals of register and `job plan`, nested
    // texts byte for byte: 12 steps of `validation`, the 11 registrations
    // `no-driver` … `count-and-task` and `plan-no-driver`; plan Q143, Q146)
    #[tokio::test]
    async fn register_and_plan_refuse_with_the_nested_text() {
        assert_eq!(refused_as_recorded("validation").await, 12);
    }

    // req: API-003 (every job refusal recorded outside `validation` keeps
    // its exact bytes: `jobs` `register-invalid`, `namespaces`
    // `register-missing-body`, `register-missing-query` and
    // `register-missing-pool`, 20 steps of `job-limits` and the 3
    // registrations of `reschedule`. The other recorded multierror texts are not
    // job validation: namespace and pool names and deletes, and variable
    // lock TTLs, pinned in their own tests)
    #[tokio::test]
    async fn existing_validation_texts_keep_their_place() {
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fixtures/api/recorded");
        let mut scenarios: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|x| x == "json"))
            .map(|p| p.file_stem().unwrap().to_str().unwrap().to_owned())
            .filter(|s| s != "validation")
            .collect();
        scenarios.sort();
        let mut seen = 0;
        for scenario in &scenarios {
            seen += refused_as_recorded(scenario).await;
        }
        assert_eq!(seen, 31);
    }
}
