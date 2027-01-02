//! The remaining job routes (API-001…004; public Jobs and Validate API
//! docs; jobs HTTP API plan Q39–Q47, Tasks 32–37).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use axum::http::StatusCode;
use common::{json_of, send, text, writable_api};
use ronin_http::Api;
use serde_json::{Value, json};

/// A register body for the service job `web` with group `g` of `count`.
fn web(count: i64) -> Value {
    json!({"Job": {
        "ID": "web", "Name": "web", "Type": "service", "Datacenters": ["*"],
        "TaskGroups": [{
            "Name": "g", "Count": count,
            "Tasks": [{
                "Name": "t", "Driver": "raw_exec",
                "Config": {"command": "/bin/sh"},
                "Resources": {"CPU": 50, "MemoryMB": 32}
            }]
        }]
    }})
}

async fn ok(api: &Api, method: &str, uri: &str, body: &Value) -> Value {
    let r = send(api.clone(), method, uri, body).await;
    assert_eq!(r.status(), StatusCode::OK, "{method} {uri}");
    json_of(r).await
}

async fn status_and_text(api: &Api, method: &str, uri: &str, body: &Value) -> (StatusCode, String) {
    let r = send(api.clone(), method, uri, body).await;
    (r.status(), text(r).await)
}

/// An API whose state has `web` at version 0 (count 1) and 1 (count 3).
async fn two_versions() -> Api {
    let (api, _log) = writable_api();
    ok(&api, "PUT", "/v1/jobs", &web(1)).await;
    ok(&api, "PUT", "/v1/jobs", &web(3)).await;
    api
}

fn keys(v: &Value) -> Vec<String> {
    v.as_object().unwrap().keys().cloned().collect()
}

mod revert_and_stable {
    use super::*;
    use ronin_server::commit::{ERR_REVERT_CURRENT, ERR_REVERT_PRIOR};

    // req: API-001 (revert answers like register: its evaluation and the
    // write's index; the job reads the target's spec as the next version)
    #[tokio::test]
    async fn revert_answers_like_register() {
        let api = two_versions().await;
        let got = ok(
            &api,
            "POST",
            "/v1/job/web/revert",
            &json!({"JobID": "web", "JobVersion": 0}),
        )
        .await;
        assert_eq!(
            keys(&got),
            [
                "EvalCreateIndex",
                "EvalID",
                "Index",
                "JobModifyIndex",
                "KnownLeader",
                "LastContact",
                "NextToken",
                "Warnings"
            ]
        );
        assert_eq!(got["EvalCreateIndex"], got["Index"]);
        assert_eq!(got["JobModifyIndex"], got["Index"]);
        assert_ne!(got["EvalID"], "");
        let job = ok(&api, "GET", "/v1/job/web", &Value::Null).await;
        assert_eq!(
            (&job["Version"], &job["TaskGroups"][0]["Count"]),
            (&json!(2), &json!(1))
        );
        let put = ok(&api, "PUT", "/v1/job/web/revert", &json!({"JobVersion": 1})).await;
        assert_ne!(put["EvalID"], "", "PUT works too, JobID may be left out");
    }

    // req: API-004 (a revert answers with the read headers, the leader
    // unknown as in its body: recorded `system.json`, step `sj-revert`)
    #[tokio::test]
    async fn revert_answers_with_read_headers() {
        let api = two_versions().await;
        let body = json!({"JobID": "web", "JobVersion": 0});
        let r = send(api.clone(), "POST", "/v1/job/web/revert", &body).await;
        assert_eq!(r.status(), StatusCode::OK);
        assert_eq!(r.headers()["x-nomad-knownleader"], "false");
        assert_eq!(r.headers()["x-nomad-lastcontact"], "0");
        assert_eq!(r.headers()["x-nomad-index"], "3");
    }

    // req: API-003 (revert errors: status codes and texts, Q39)
    #[tokio::test]
    async fn revert_errors() {
        let api = two_versions().await;
        for (body, want) in [
            (
                json!({"JobID": "other", "JobVersion": 0}),
                (StatusCode::BAD_REQUEST, "Job ID does not match"),
            ),
            (
                json!({"JobVersion": 1, "TaggedVersion": "t"}),
                (
                    StatusCode::BAD_REQUEST,
                    "specify either JobVersion or TaggedVersion",
                ),
            ),
            (
                json!({"JobVersion": 9}),
                (StatusCode::NOT_FOUND, "job version not found"),
            ),
            (
                json!({"TaggedVersion": "nope"}),
                (StatusCode::NOT_FOUND, "job version not found"),
            ),
            (
                json!({"JobVersion": 0, "EnforcePriorVersion": 0}),
                (StatusCode::BAD_REQUEST, ERR_REVERT_PRIOR),
            ),
            (
                json!({"JobVersion": 1}),
                (StatusCode::BAD_REQUEST, ERR_REVERT_CURRENT),
            ),
            (
                json!("x"),
                (StatusCode::BAD_REQUEST, "failed to parse request body"),
            ),
        ] {
            let (status, body_text) =
                status_and_text(&api, "POST", "/v1/job/web/revert", &body).await;
            assert_eq!((status, body_text.as_str()), want, "{body}");
        }
        let (status, body_text) = status_and_text(
            &api,
            "POST",
            "/v1/job/gone/revert",
            &json!({"JobVersion": 0}),
        )
        .await;
        assert_eq!(
            (status, body_text.as_str()),
            (StatusCode::NOT_FOUND, "job not found")
        );
    }

    // req: API-001 (a periodic parent is reverted without an evaluation:
    // EvalID "" and EvalCreateIndex 0, Q39)
    #[tokio::test]
    async fn a_parent_reverts_without_an_evaluation() {
        let (api, _log) = writable_api();
        for count in [1, 2] {
            let mut body = web(count);
            body["Job"]["Type"] = json!("batch");
            body["Job"]["Periodic"] =
                json!({"Enabled": true, "Spec": "@hourly", "SpecType": "cron"});
            ok(&api, "PUT", "/v1/jobs", &body).await;
        }
        let got = ok(
            &api,
            "POST",
            "/v1/job/web/revert",
            &json!({"JobVersion": 0}),
        )
        .await;
        assert_eq!(
            (&got["EvalID"], &got["EvalCreateIndex"]),
            (&json!(""), &json!(0))
        );
    }

    // req: API-001 (stable answers the write's index as JobModifyIndex;
    // the job reads stable)
    #[tokio::test]
    async fn stable_answers_its_index() {
        let api = two_versions().await;
        let got = ok(
            &api,
            "POST",
            "/v1/job/web/stable",
            &json!({"JobID": "web", "JobVersion": 1, "Stable": true}),
        )
        .await;
        assert_eq!(keys(&got), ["Index"]);
        let job = ok(&api, "GET", "/v1/job/web", &Value::Null).await;
        assert_eq!(job["Stable"], true);
    }

    // req: API-003 (stable of a missing version or job is a 404)
    #[tokio::test]
    async fn stable_of_a_missing_version_is_404() {
        let api = two_versions().await;
        for (uri, want) in [
            ("/v1/job/web/stable", "job version not found"),
            ("/v1/job/gone/stable", "job not found"),
        ] {
            let (status, body_text) =
                status_and_text(&api, "PUT", uri, &json!({"JobVersion": 5, "Stable": true})).await;
            assert_eq!((status, body_text.as_str()), (StatusCode::NOT_FOUND, want));
        }
        for body in [json!({"JobID": "x", "JobVersion": 0}), json!("x")] {
            let (status, _) = status_and_text(&api, "PUT", "/v1/job/web/stable", &body).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        }
    }
}

mod scale_status {
    use super::*;
    use common::writable_api;
    use ronin_server::applier::{PlanQueue, PlanResult};
    use ronin_server::commit::Write;
    use ronin_server::log::{LocalLog, Log};
    use ronin_server::plan_request::PlanRequest;
    use ronin_structs::{Allocation, Deployment, DeploymentState, Job};
    use std::sync::Arc;
    use std::time::Duration;

    async fn plan(log: &LocalLog, allocs: Vec<Allocation>, deployment: Option<Deployment>) {
        let result = PlanResult {
            committed: PlanRequest {
                upsert: indexmap::IndexMap::from([("n1".to_string(), allocs)]),
                deployment,
                ..Default::default()
            },
            ..Default::default()
        };
        log.write(Write::Plan(PlanQueue::default().ticket(), result))
            .await
            .unwrap();
    }

    fn alloc(id: &str, desired: &str, client: &str) -> Allocation {
        Allocation {
            id: id.into(),
            namespace: "default".into(),
            job_id: "web".into(),
            node_id: "n1".into(),
            task_group: "g".into(),
            desired_status: desired.into(),
            client_status: client.into(),
            job: Some(Arc::new(Job {
                id: "web".into(),
                namespace: "default".into(),
                ..Default::default()
            })),
            ..Default::default()
        }
    }

    fn deployment(id: &str, version: u64, placed: i64, healthy: i64, unhealthy: i64) -> Deployment {
        Deployment {
            id: id.into(),
            namespace: "default".into(),
            job_id: "web".into(),
            job_version: version,
            status: "running".into(),
            task_groups: Some(indexmap::IndexMap::from([(
                "g".to_owned(),
                Some(DeploymentState {
                    placed_allocs: placed,
                    healthy_allocs: healthy,
                    unhealthy_allocs: unhealthy,
                    ..Default::default()
                }),
            )])),
            ..Default::default()
        }
    }

    async fn api_and_log() -> (Api, Arc<LocalLog>) {
        let (api, log) = writable_api();
        ok(&api, "PUT", "/v1/jobs", &web(1)).await;
        ok(&api, "PUT", "/v1/jobs", &web(3)).await;
        (api, log)
    }

    // req: API-001 (the scale status has the docs sample's keys; Events is
    // null, Q41)
    #[tokio::test]
    async fn scale_status_has_the_docs_shape() {
        let (api, _log) = api_and_log().await;
        let r = send(api.clone(), "GET", "/v1/job/web/scale", &Value::Null).await;
        assert_eq!(r.status(), StatusCode::OK);
        let index = r.headers()["x-nomad-index"].to_str().unwrap().to_owned();
        let got = json_of(r).await;
        assert_eq!(
            keys(&got),
            [
                "JobCreateIndex",
                "JobID",
                "JobModifyIndex",
                "JobStopped",
                "Namespace",
                "TaskGroups"
            ]
        );
        assert_eq!(
            (
                &got["JobID"],
                &got["Namespace"],
                &got["JobStopped"],
                &got["JobCreateIndex"],
                &got["JobModifyIndex"]
            ),
            (
                &json!("web"),
                &json!("default"),
                &json!(false),
                &json!(1),
                &json!(2)
            )
        );
        assert_eq!(index, "2");
        assert_eq!(
            got["TaskGroups"],
            json!({"g": {"Desired": 3, "Events": null, "Healthy": 0, "Placed": 0, "Running": 0, "Unhealthy": 0}})
        );
    }

    // req: API-001 (Placed, Healthy and Unhealthy come from the current
    // version's newest deployment; Running counts running allocations
    // desired to run, Q41)
    #[tokio::test]
    async fn scale_status_counts() {
        let (api, log) = api_and_log().await;
        plan(
            &log,
            vec![
                alloc("a1", "run", "running"),
                alloc("a2", "stop", "running"),
                alloc("a3", "run", "pending"),
                Allocation {
                    task_group: "other".into(),
                    ..alloc("a4", "run", "running")
                },
            ],
            Some(deployment("d1", 1, 2, 1, 1)),
        )
        .await;
        let got = ok(&api, "GET", "/v1/job/web/scale", &Value::Null).await;
        assert_eq!(
            got["TaskGroups"]["g"],
            json!({"Desired": 3, "Events": null, "Healthy": 1, "Placed": 2, "Running": 1, "Unhealthy": 1})
        );
    }

    // req: API-001 (a deployment of an older version does not count, Q41)
    #[tokio::test]
    async fn a_deployment_of_an_older_version_is_ignored() {
        let (api, log) = api_and_log().await;
        plan(&log, vec![], Some(deployment("d0", 0, 5, 5, 0))).await;
        let got = ok(&api, "GET", "/v1/job/web/scale", &Value::Null).await;
        assert_eq!(got["TaskGroups"]["g"]["Placed"], 0);
    }

    // req: API-003 (a missing job is the 404 of the job reads)
    #[tokio::test]
    async fn scale_status_of_a_missing_job_is_404() {
        let (api, _log) = api_and_log().await;
        let (status, body) = status_and_text(&api, "GET", "/v1/job/gone/scale", &Value::Null).await;
        assert_eq!(
            (status, body.as_str()),
            (StatusCode::NOT_FOUND, "job not found")
        );
    }

    // req: BQ-1 (the scale status blocks until the job's allocations
    // change)
    #[tokio::test]
    async fn scale_status_blocks() {
        let (api, log) = api_and_log().await;
        let r = tokio::spawn({
            let api = api.clone();
            async move {
                send(
                    api,
                    "GET",
                    "/v1/job/web/scale?index=2&wait=1m",
                    &Value::Null,
                )
                .await
            }
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!r.is_finished(), "it waits");
        plan(&log, vec![alloc("a1", "run", "running")], None).await;
        let r = tokio::time::timeout(Duration::from_secs(2), r)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(r.headers()["x-nomad-index"], "3");
        assert_eq!(json_of(r).await["TaskGroups"]["g"]["Running"], 1);
    }
}

mod scale {
    use super::*;
    use ronin_http::job_routes::{ERR_SCALE_NEGATIVE, ERR_SCALE_NO_GROUP, ERR_SCALE_NO_MESSAGE};
    use ronin_server::commit::{ERR_SCALE_DEPLOYMENT, Write};
    use ronin_server::log::Log;
    use ronin_structs::Deployment;

    fn request(count: i64) -> Value {
        json!({"Count": count, "Target": {"Group": "g"}, "Message": "more", "Meta": {"m": ["cpu"]}, "PolicyOverride": true})
    }

    // req: API-001 (a scale answers like register; the job reads the new
    // count and its evaluation is job-scaling)
    #[tokio::test]
    async fn scale_answers_like_register() {
        let (api, _log) = writable_api();
        ok(&api, "PUT", "/v1/jobs", &web(1)).await;
        let got = ok(&api, "POST", "/v1/job/web/scale", &request(4)).await;
        assert_eq!(
            keys(&got),
            [
                "EvalCreateIndex",
                "EvalID",
                "Index",
                "JobModifyIndex",
                "KnownLeader",
                "LastContact",
                "NextToken",
                "Warnings"
            ]
        );
        let index = got["Index"].as_u64().unwrap();
        assert_eq!(
            (&got["JobModifyIndex"], &got["EvalCreateIndex"]),
            (&json!(index - 2), &json!(index - 1)),
            "the job, its evaluation, then the answer (plan Q134)"
        );
        let eval = ok(
            &api,
            "GET",
            &format!("/v1/evaluation/{}", got["EvalID"].as_str().unwrap()),
            &Value::Null,
        )
        .await;
        assert_eq!(eval["TriggeredBy"], "job-scaling");
        let job = ok(&api, "GET", "/v1/job/web", &Value::Null).await;
        assert_eq!(job["TaskGroups"][0]["Count"], 4);
        let zero = ok(&api, "POST", "/v1/job/web/scale", &request(0)).await;
        assert_ne!(zero["EvalID"], "", "0 is a valid count");
        let put = ok(
            &api,
            "PUT",
            "/v1/job/web/scale",
            &json!({"Count": 2, "Target": {"Group": "g"}, "Error": "why"}),
        )
        .await;
        assert_ne!(put["EvalID"], "", "PUT, and Error instead of Message");
    }

    // req: API-002 (a scale to the current count writes the job as a new
    // version; the answer has the recorded keys and KnownLeader, and ranks
    // the job's write, then its evaluation's, then its own index, one apart
    // with nothing else writing; a second same-count scale enforcing the
    // first answer's JobModifyIndex is accepted: recorded `backlog`
    // `scale-same`, `scale-same-done`, `sc-read`, `sc-versions`,
    // `scale-two`; plan Q134)
    #[tokio::test]
    async fn a_same_count_scale_writes_a_version() {
        let (api, log) = writable_api();
        ok(&api, "PUT", "/v1/jobs", &web(1)).await;
        let got = ok(&api, "POST", "/v1/job/web/scale", &request(1)).await;
        let want = common::recorded("backlog", "scale-same")["body"].clone();
        assert_eq!(keys(&got), keys(&want));
        for key in ["KnownLeader", "LastContact", "NextToken", "Warnings"] {
            assert_eq!(got[key], want[key], "{key}");
        }
        let rank = |v: &Value, key: &str| common::index_of(v[key].as_str().unwrap());
        let job_index = got["JobModifyIndex"].as_u64().unwrap();
        for (key, step) in [("EvalCreateIndex", 1), ("Index", 2)] {
            assert_eq!(rank(&want, key) - rank(&want, "JobModifyIndex"), step);
            assert_eq!(got[key], json!(job_index + step), "{key}");
        }
        let s = log.reader().snapshot();
        let job = s.job("default", "web").unwrap();
        assert_eq!(
            (job.version, job.job_modify_index, job.modify_index),
            (1, job_index, job_index)
        );
        assert_eq!(job.task_groups.as_ref().unwrap()[0].count, 1);
        assert_eq!(s.job_versions("default", "web").count(), 2);
        let eval = s.eval(got["EvalID"].as_str().unwrap()).unwrap();
        assert_eq!(
            (
                eval.create_index,
                eval.job_modify_index,
                eval.triggered_by.as_str()
            ),
            (job_index + 1, job_index, "job-scaling")
        );
        assert_eq!(s.index(), job_index + 2);

        let enforced = json!({"Count": 1, "Target": {"Group": "g"}, "Message": "m",
            "EnforceIndex": true, "JobModifyIndex": got["JobModifyIndex"]});
        let again = ok(&api, "POST", "/v1/job/web/scale", &enforced).await;
        assert_eq!(again["JobModifyIndex"], json!(job_index + 3));
        let s = log.reader().snapshot();
        assert_eq!(s.job("default", "web").unwrap().version, 2);
    }

    // req: API-002 (a periodic parent's scale writes the job and the
    // scaling event, and no evaluation: EvalID empty, EvalCreateIndex 0;
    // the evaluation's write, empty, still takes its index; plan Q42,
    // Q134, provisional)
    #[tokio::test]
    async fn a_parent_scale_writes_no_evaluation() {
        let (api, log) = writable_api();
        let mut parent = web(1);
        parent["Job"]["Type"] = json!("batch");
        parent["Job"]["Periodic"] = json!({"Enabled": true, "Spec": "@hourly"});
        ok(&api, "PUT", "/v1/jobs", &parent).await;
        let got = ok(&api, "POST", "/v1/job/web/scale", &request(2)).await;
        let job_index = got["JobModifyIndex"].as_u64().unwrap();
        assert_eq!(
            (&got["EvalID"], &got["EvalCreateIndex"], &got["Index"]),
            (&json!(""), &json!(0), &json!(job_index + 2))
        );
        let s = log.reader().snapshot();
        assert_eq!(s.evals().count(), 0);
        assert_eq!(s.job("default", "web").unwrap().version, 1);
    }

    // req: API-001 (without Count nothing is written: the answer names no
    // evaluation and the state's index, Q42)
    #[tokio::test]
    async fn scale_without_count_writes_nothing() {
        let (api, log) = writable_api();
        ok(&api, "PUT", "/v1/jobs", &web(1)).await;
        let before = log.reader().snapshot().index();
        let got = ok(
            &api,
            "POST",
            "/v1/job/web/scale",
            &json!({"Target": {"Group": "g"}, "Message": "note"}),
        )
        .await;
        assert_eq!(log.reader().snapshot().index(), before);
        assert_eq!(
            (
                &got["EvalID"],
                &got["EvalCreateIndex"],
                &got["Index"],
                &got["JobModifyIndex"]
            ),
            (&json!(""), &json!(0), &json!(before), &json!(1))
        );
        assert_eq!(got["KnownLeader"], true, "as a scale with a count");
        let (status, body) = status_and_text(
            &api,
            "POST",
            "/v1/job/gone/scale",
            &json!({"Target": {"Group": "g"}, "Message": "x"}),
        )
        .await;
        assert_eq!(
            (status, body.as_str()),
            (StatusCode::NOT_FOUND, "job not found")
        );
        // An `Error` alone describes an event too.
        let got = ok(
            &api,
            "POST",
            "/v1/job/web/scale",
            &json!({"Target": {"Group": "g"}, "Error": "why"}),
        )
        .await;
        assert_eq!(got["EvalID"], "");
    }

    // req: API-003 (a scale with a count needs no Message or Error:
    // recorded `backlog` `scale-same`, `scale-two`)
    #[tokio::test]
    async fn a_count_needs_no_message() {
        let (api, _log) = writable_api();
        ok(&api, "PUT", "/v1/jobs", &web(1)).await;
        let got = ok(
            &api,
            "POST",
            "/v1/job/web/scale",
            &json!({"Count": 2, "Target": {"Group": "g"}}),
        )
        .await;
        assert_ne!(got["EvalID"], "");
        let job = ok(&api, "GET", "/v1/job/web", &Value::Null).await;
        assert_eq!(job["TaskGroups"][0]["Count"], 2);
    }

    // req: API-003 (scale request errors: 400 texts of Q42, 404 for a
    // missing job, 400 during a deployment)
    #[tokio::test]
    async fn scale_request_errors() {
        let (api, log) = writable_api();
        ok(&api, "PUT", "/v1/jobs", &web(1)).await;
        for (body, want) in [
            (json!({"Count": 1, "Message": "x"}), ERR_SCALE_NO_GROUP),
            (
                json!({"Count": 1, "Target": {"Group": ""}, "Message": "x"}),
                ERR_SCALE_NO_GROUP,
            ),
            (
                json!({"Count": -1, "Target": {"Group": "g"}, "Message": "x"}),
                ERR_SCALE_NEGATIVE,
            ),
            (json!({"Target": {"Group": "g"}}), ERR_SCALE_NO_MESSAGE),
            (
                json!({"Count": 1, "Target": {"Group": "nope"}, "Message": "x"}),
                "task group not found in job",
            ),
            (json!("x"), "failed to parse request body"),
        ] {
            let (status, text) = status_and_text(&api, "POST", "/v1/job/web/scale", &body).await;
            assert_eq!(
                (status, text.as_str()),
                (StatusCode::BAD_REQUEST, want),
                "{body}"
            );
        }
        let (status, _) = status_and_text(&api, "POST", "/v1/job/gone/scale", &request(1)).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        log.write(Write::Plan(
            ronin_server::applier::PlanQueue::default().ticket(),
            ronin_server::applier::PlanResult {
                committed: ronin_server::plan_request::PlanRequest {
                    deployment: Some(Deployment {
                        id: "d1".into(),
                        namespace: "default".into(),
                        job_id: "web".into(),
                        status: "running".into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                ..Default::default()
            },
        ))
        .await
        .unwrap();
        let (status, text) = status_and_text(&api, "POST", "/v1/job/web/scale", &request(3)).await;
        assert_eq!(
            (status, text.as_str()),
            (StatusCode::BAD_REQUEST, ERR_SCALE_DEPLOYMENT)
        );
    }
}

mod validate {
    use super::*;
    use ronin_server::log::Log;

    async fn validated(api: &Api, body: &Value) -> axum::response::Response {
        let r = send(api.clone(), "POST", "/v1/validate/job", body).await;
        assert_eq!(r.status(), StatusCode::OK);
        r
    }

    // req: API-001 (a valid job validates: no errors, no index headers;
    // `DriverConfigValidated` true as recorded, `validation`
    // `validate-valid`, Q145)
    #[tokio::test]
    async fn a_valid_job_validates() {
        let (api, _log) = writable_api();
        let r = validated(&api, &web(1)).await;
        assert!(r.headers().get("x-nomad-index").is_none());
        assert_eq!(r.headers()["content-type"], "application/json");
        assert_eq!(
            json_of(r).await,
            json!({"DriverConfigValidated": true, "Error": "", "ValidationErrors": null, "Warnings": ""})
        );
    }

    // req: API-003 (an invalid job lists its problems, and Error is their
    // multierror text)
    #[tokio::test]
    async fn an_invalid_job_lists_its_problems() {
        let (api, _log) = writable_api();
        let got = json_of(
            validated(
                &api,
                &json!({"Job": {"ID": "x", "Name": "x", "Type": "service"}}),
            )
            .await,
        )
        .await;
        assert_eq!(got["ValidationErrors"], json!(["Missing job task groups"]));
        assert_eq!(
            got["Error"],
            "1 error occurred:\n\t* Missing job task groups\n\n"
        );
    }

    // req: API-002 (the recorded validations, byte for byte: `validation`
    // steps `validate-valid`, `validate-no-groups`, `validate-two-groups`;
    // `ValidationErrors` holds the top-level items with their nested
    // frames; plan Q145; and `reschedule`, with a warning)
    #[tokio::test]
    async fn validate_answers_as_recorded() {
        let (api, _log) = writable_api();
        for (scenario, step) in [
            ("validation", "validate-valid"),
            ("validation", "validate-no-groups"),
            ("validation", "validate-two-groups"),
            ("reschedule", "exp-0-in-0s-by-0s-to-0s-unl"),
            ("reschedule", "empty-system"),
        ] {
            let request = common::recording(scenario)["steps"]
                .as_array()
                .unwrap()
                .iter()
                .find(|s| s["name"] == step)
                .unwrap()["request"]
                .clone();
            let want = common::recorded(scenario, step);
            let r = send(
                api.clone(),
                request["method"].as_str().unwrap(),
                request["path"].as_str().unwrap(),
                &request["body"],
            )
            .await;
            assert_eq!(r.status(), StatusCode::OK, "{step}");
            assert_eq!(
                r.headers()["content-type"],
                want["headers"]["content-type"].as_str().unwrap(),
                "{step}"
            );
            assert!(r.headers().get("x-nomad-index").is_none(), "{step}");
            assert_eq!(json_of(r).await, want["body"], "{step}");
        }
    }

    // req: API-001 (a body that is the job itself validates too, Q43)
    #[tokio::test]
    async fn a_bare_job_body_validates_too() {
        let (api, _log) = writable_api();
        let got = json_of(validated(&api, &web(1)["Job"]).await).await;
        assert_eq!(got["ValidationErrors"], Value::Null);
        let put = send(api, "PUT", "/v1/validate/job", &web(1)).await;
        assert_eq!(put.status(), StatusCode::OK);
    }

    // req: API-003 (a malformed body is a 400)
    #[tokio::test]
    async fn a_malformed_body_is_400() {
        let (api, _log) = writable_api();
        for body in [json!("x"), json!({"Job": "x"})] {
            let (status, text) = status_and_text(&api, "POST", "/v1/validate/job", &body).await;
            assert_eq!(
                (status, text.as_str()),
                (StatusCode::BAD_REQUEST, "failed to parse request body"),
                "{body}"
            );
        }
    }

    // req: API-001 (validation writes nothing)
    #[tokio::test]
    async fn validate_writes_nothing() {
        let (api, log) = writable_api();
        validated(&api, &web(1)).await;
        assert_eq!(log.reader().snapshot().index(), 0);
        assert!(log.reader().snapshot().job("default", "web").is_none());
    }
}

mod periodic_force {
    use super::*;
    use common::leading_api;
    use ronin_server::log::Log;

    fn periodic(id: &str, enabled: bool) -> Value {
        let mut body = web(1);
        body["Job"]["ID"] = json!(id);
        body["Job"]["Name"] = json!(id);
        body["Job"]["Type"] = json!("batch");
        body["Job"]["Periodic"] =
            json!({"Enabled": enabled, "Spec": "@hourly", "SpecType": "cron"});
        body
    }

    const NOW: i64 = 1_767_225_600;

    // req: API-001 (a forced launch writes the child and its periodic-job
    // evaluation, and the answer names them, Q44)
    #[tokio::test]
    async fn periodic_force_launches_a_child() {
        let (api, log, _clock) = leading_api();
        ok(&api, "PUT", "/v1/jobs", &periodic("report", true)).await;
        let got = ok(&api, "POST", "/v1/job/report/periodic/force", &Value::Null).await;
        assert_eq!(keys(&got), ["EvalCreateIndex", "EvalID", "Index"]);
        assert_eq!(got["EvalCreateIndex"], got["Index"]);
        let s = log.reader().snapshot();
        let child = s.job("default", &format!("report/periodic-{NOW}")).unwrap();
        assert_eq!(child.parent_id, "report");
        let e = s.eval(got["EvalID"].as_str().unwrap()).unwrap();
        assert_eq!(
            (e.triggered_by.as_str(), e.job_id.as_str()),
            ("periodic-job", child.id.as_str())
        );
        let put = send(api, "PUT", "/v1/job/report/periodic/force", &Value::Null).await;
        assert_eq!(
            put.status(),
            StatusCode::INTERNAL_SERVER_ERROR,
            "same second"
        );
    }

    // req: API-001 (the forced launch is written once: the leader's outbox
    // does not carry it again)
    #[tokio::test]
    async fn a_forced_launch_is_written_once() {
        let (api, log, _clock) = leading_api();
        ok(&api, "PUT", "/v1/jobs", &periodic("report", true)).await;
        ok(&api, "POST", "/v1/job/report/periodic/force", &Value::Null).await;
        let outbox = api
            .leader
            .as_ref()
            .unwrap()
            .with(ronin_server::Leader::take_outbox);
        assert!(outbox.launches.is_empty(), "{:?}", outbox.launches);
        let s = log.reader().snapshot();
        assert_eq!(s.jobs().filter(|j| j.parent_id == "report").count(), 1);
    }

    // req: API-003 (forced launch errors, Q44)
    #[tokio::test]
    async fn periodic_force_errors() {
        let (api, _log, _clock) = leading_api();
        ok(&api, "PUT", "/v1/jobs", &web(1)).await;
        ok(&api, "PUT", "/v1/jobs", &periodic("off", false)).await;
        ok(&api, "PUT", "/v1/jobs", &periodic("report", true)).await;
        ok(&api, "POST", "/v1/job/report/periodic/force", &Value::Null).await;
        for (uri, want) in [
            (
                "/v1/job/gone/periodic/force",
                (StatusCode::NOT_FOUND, "job not found".to_owned()),
            ),
            (
                "/v1/job/web/periodic/force",
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "job is not periodic".to_owned(),
                ),
            ),
            (
                "/v1/job/off/periodic/force",
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "periodic job is disabled".to_owned(),
                ),
            ),
            (
                "/v1/job/report/periodic/force",
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("job \"report/periodic-{NOW}\" already exists"),
                ),
            ),
        ] {
            let (status, text) = status_and_text(&api, "POST", uri, &Value::Null).await;
            assert_eq!((status, text), want, "{uri}");
        }
        api.leader
            .as_ref()
            .unwrap()
            .with(ronin_server::Leader::revoke);
        let (status, text) =
            status_and_text(&api, "POST", "/v1/job/report/periodic/force", &Value::Null).await;
        assert_eq!(
            (status, text.as_str()),
            (StatusCode::INTERNAL_SERVER_ERROR, "No cluster leader"),
            "leadership lost"
        );
        let (plain, _log) = writable_api();
        let (status, text) =
            status_and_text(&plain, "POST", "/v1/job/web/periodic/force", &Value::Null).await;
        assert_eq!(
            (status, text.as_str()),
            (StatusCode::INTERNAL_SERVER_ERROR, "No cluster leader")
        );
    }
}

// req: API-003 (a forced launch the log refuses is a 500 with the halt
// reason)
#[tokio::test]
async fn a_halted_log_refuses_a_forced_launch() {
    let (api, log, _clock) = common::leading_api();
    let mut body = web(1);
    body["Job"]["Type"] = json!("batch");
    body["Job"]["Periodic"] = json!({"Enabled": true, "Spec": "@hourly", "SpecType": "cron"});
    ok(&api, "PUT", "/v1/jobs", &body).await;
    log.halt("disk gone");
    let (status, text) =
        status_and_text(&api, "POST", "/v1/job/web/periodic/force", &Value::Null).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(text.contains("disk gone"), "{text}");
    // The refused launch was abandoned: it no longer blocks a launch in
    // the same second.
    let state = api.reader().snapshot();
    let again = api
        .leader
        .as_ref()
        .unwrap()
        .with(|l| l.force_periodic(&state, "default", "web"));
    assert!(again.is_ok(), "{again:?}");
}

mod dispatch {
    use super::*;
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD;
    use ronin_server::log::Log;

    /// A register body for the parameterized batch job `param`.
    fn param(payload: &str, required: &[&str]) -> Value {
        let mut body = web(1);
        body["Job"]["ID"] = json!("param");
        body["Job"]["Name"] = json!("param");
        body["Job"]["Type"] = json!("batch");
        body["Job"]["ParameterizedJob"] = json!({"Payload": payload, "MetaRequired": required});
        body
    }

    const NOW: i64 = 1_767_225_600;

    async fn dispatched(api: &Api, uri: &str, body: &Value) -> Value {
        ok(api, "POST", uri, body).await
    }

    // req: API-001 (a dispatch answers the docs' keys; the child and its
    // evaluation are written)
    #[tokio::test]
    async fn dispatch_answers_the_docs_shape() {
        let (api, log) = writable_api();
        ok(&api, "PUT", "/v1/jobs", &param("optional", &["k"])).await;
        let got = dispatched(
            &api,
            "/v1/job/param/dispatch",
            &json!({"Payload": STANDARD.encode("hi"), "Meta": {"k": "v"}}),
        )
        .await;
        assert_eq!(
            keys(&got),
            [
                "DispatchedJobID",
                "EvalCreateIndex",
                "EvalID",
                "Index",
                "JobCreateIndex"
            ]
        );
        assert_eq!(
            (&got["EvalCreateIndex"], &got["JobCreateIndex"]),
            (&got["Index"], &got["Index"])
        );
        let id = got["DispatchedJobID"].as_str().unwrap();
        assert!(id.starts_with(&format!("param/dispatch-{NOW}-")), "{id}");
        assert_eq!(id.len(), format!("param/dispatch-{NOW}-").len() + 8);
        let s = log.reader().snapshot();
        let child = s.job("default", id).unwrap();
        // Stored as a snappy block (Q120).
        assert_eq!(
            child.payload.as_ref().unwrap().0,
            ronin_server::dispatch::snappy_block(b"hi")
        );
        assert_eq!(child.meta.as_ref().unwrap()["k"], "v");
        assert_eq!(s.eval(got["EvalID"].as_str().unwrap()).unwrap().job_id, id);
        let read = ok(
            &api,
            "GET",
            &format!("/v1/job/{}", id.replace('/', "%2F")),
            &Value::Null,
        )
        .await;
        assert_eq!(read["ParentID"], "param");
        let put = send(
            api,
            "PUT",
            "/v1/job/param/dispatch?idempotency_token=",
            &json!({"Meta": {"k": "w"}, "IdPrefixTemplate": "t"}),
        )
        .await;
        assert_eq!(put.status(), StatusCode::OK);
        assert!(
            json_of(put).await["DispatchedJobID"]
                .as_str()
                .unwrap()
                .starts_with("param/dispatch-t-")
        );
    }

    // req: API-003 (the 16 KiB limit is on decoded bytes)
    #[tokio::test]
    async fn payload_size_limit() {
        let (api, _log) = writable_api();
        ok(&api, "PUT", "/v1/jobs", &param("", &[])).await;
        let body = |n: usize| json!({"Payload": STANDARD.encode(vec![b'x'; n])});
        dispatched(&api, "/v1/job/param/dispatch", &body(16384)).await;
        let (status, text) =
            status_and_text(&api, "POST", "/v1/job/param/dispatch", &body(16385)).await;
        assert_eq!(
            (status, text.as_str()),
            (
                StatusCode::BAD_REQUEST,
                "payload exceeds maximum size of 16384 bytes"
            )
        );
    }

    // req: API-003 (a payload that is not base64, or a body that is no
    // JSON, is a 400)
    #[tokio::test]
    async fn bad_base64_is_400() {
        let (api, _log) = writable_api();
        ok(&api, "PUT", "/v1/jobs", &param("", &[])).await;
        for body in [json!({"Payload": "%%%"}), json!("x")] {
            let (status, text) =
                status_and_text(&api, "POST", "/v1/job/param/dispatch", &body).await;
            assert_eq!(
                (status, text.as_str()),
                (StatusCode::BAD_REQUEST, "failed to parse request body"),
                "{body}"
            );
        }
    }

    // req: API-001 (dispatch/payload takes the raw body as the payload)
    #[tokio::test]
    async fn the_raw_payload_route() {
        let (api, log) = writable_api();
        ok(&api, "PUT", "/v1/jobs", &param("required", &[])).await;
        let r = common::send_raw(
            api.clone(),
            "POST",
            "/v1/job/param/dispatch/payload",
            b"anything at all",
        )
        .await;
        assert_eq!(r.status(), StatusCode::OK);
        let id = json_of(r).await["DispatchedJobID"]
            .as_str()
            .unwrap()
            .to_owned();
        let s = log.reader().snapshot();
        assert_eq!(
            s.job("default", &id).unwrap().payload.as_ref().unwrap().0,
            ronin_server::dispatch::snappy_block(b"anything at all")
        );
        let uri = "/v1/job/param/dispatch/payload?idempotency_token=tok";
        let first = json_of(common::send_raw(api.clone(), "POST", uri, b"one").await).await;
        let again = json_of(common::send_raw(api.clone(), "POST", uri, b"two").await).await;
        assert_eq!(
            again["DispatchedJobID"], first["DispatchedJobID"],
            "the token is used"
        );
        assert_eq!(again["EvalID"], "");
        let r = common::send_raw(api, "PUT", "/v1/job/param/dispatch/payload", b"").await;
        assert_eq!(
            (r.status(), text(r).await.as_str()),
            (StatusCode::BAD_REQUEST, "payload is required")
        );
    }

    // req: API-001 (a second dispatch with the token names the first child
    // and writes nothing, Q45)
    #[tokio::test]
    async fn idempotent_dispatch_names_the_existing_child() {
        let (api, log) = writable_api();
        ok(&api, "PUT", "/v1/jobs", &param("", &[])).await;
        let first = dispatched(
            &api,
            "/v1/job/param/dispatch?idempotency_token=tok",
            &json!({}),
        )
        .await;
        let index = log.reader().snapshot().index();
        let again = dispatched(
            &api,
            "/v1/job/param/dispatch?idempotency_token=tok",
            &json!({}),
        )
        .await;
        assert_eq!(log.reader().snapshot().index(), index);
        assert_eq!(
            (
                &again["DispatchedJobID"],
                &again["JobCreateIndex"],
                &again["EvalID"],
                &again["EvalCreateIndex"],
                &again["Index"]
            ),
            (
                &first["DispatchedJobID"],
                &first["JobCreateIndex"],
                &json!(""),
                &json!(0),
                &json!(index)
            )
        );
    }

    // req: API-001 (the parent's summary counts its dispatched children)
    #[tokio::test]
    async fn the_parent_summary_counts_children() {
        let (api, _log) = writable_api();
        ok(&api, "PUT", "/v1/jobs", &param("", &[])).await;
        dispatched(&api, "/v1/job/param/dispatch", &json!({})).await;
        let summary = ok(&api, "GET", "/v1/job/param/summary", &Value::Null).await;
        assert_eq!(summary["Children"]["Pending"], 1);
    }

    // req: API-001 (a dispatched child is no parameterized parent: it is
    // listed as not parameterized and cannot be dispatched from, Q120)
    #[tokio::test]
    async fn a_dispatched_child_is_no_parent() {
        let (api, _log) = writable_api();
        ok(&api, "PUT", "/v1/jobs", &param("optional", &[])).await;
        let got = dispatched(&api, "/v1/job/param/dispatch", &json!({})).await;
        let id = got["DispatchedJobID"].as_str().unwrap().to_owned();
        let list = ok(&api, "GET", "/v1/jobs", &Value::Null).await;
        let flag = |id: &str| {
            list.as_array()
                .unwrap()
                .iter()
                .find(|j| j["ID"] == id)
                .unwrap()["ParameterizedJob"]
                .clone()
        };
        assert_eq!(flag("param"), json!(true));
        assert_eq!(flag(&id), json!(false));
        let encoded = id.replace('/', "%2F");
        let (status, text) = status_and_text(
            &api,
            "POST",
            &format!("/v1/job/{encoded}/dispatch"),
            &json!({}),
        )
        .await;
        assert_eq!(
            (status, text.as_str()),
            (StatusCode::BAD_REQUEST, "job is not parameterized")
        );
    }

    // req: API-003 (dispatch errors: missing job 404; the route's 400s)
    #[tokio::test]
    async fn dispatch_of_a_missing_job_is_404() {
        let (api, _log) = writable_api();
        ok(&api, "PUT", "/v1/jobs", &web(1)).await;
        ok(&api, "PUT", "/v1/jobs", &param("forbidden", &["k"])).await;
        for (uri, body, want) in [
            (
                "/v1/job/gone/dispatch",
                json!({}),
                (StatusCode::NOT_FOUND, "job not found"),
            ),
            (
                "/v1/job/web/dispatch",
                json!({}),
                (StatusCode::BAD_REQUEST, "job is not parameterized"),
            ),
            (
                "/v1/job/param/dispatch",
                json!({}),
                (StatusCode::BAD_REQUEST, "missing required meta keys: k"),
            ),
            (
                "/v1/job/param/dispatch",
                json!({"Payload": STANDARD.encode("x"), "Meta": {"k": "v"}}),
                (StatusCode::BAD_REQUEST, "payload is not allowed"),
            ),
        ] {
            let (status, text) = status_and_text(&api, "POST", uri, &body).await;
            assert_eq!((status, text.as_str()), want, "{uri} {body}");
        }
    }

    /// Job IDs containing `/` (a dispatched or periodic child's) on the
    /// `/v1/job/` routes, sent unencoded as the reference's clients send
    /// them (recorded `backlog` `child-hello`, `child-hello-versions`;
    /// plan Q136).
    mod slashed_ids {
        use super::*;

        /// An API with `param` and one dispatched child, and its ID.
        async fn with_child() -> (Api, String) {
            let (api, _log) = writable_api();
            ok(&api, "PUT", "/v1/jobs", &param("optional", &[])).await;
            let got = dispatched(&api, "/v1/job/param/dispatch", &json!({})).await;
            let id = got["DispatchedJobID"].as_str().unwrap().to_owned();
            assert!(id.starts_with("param/dispatch-"), "{id}");
            (api, id)
        }

        // req: API-001 (a child's read, versions, summary, evaluations,
        // allocations and deployments take its unencoded ID; recorded
        // `child-hello`, `child-hello-versions`)
        #[tokio::test]
        async fn the_routes_of_a_child_take_its_unencoded_id() {
            let (api, id) = with_child().await;
            let job = ok(&api, "GET", &format!("/v1/job/{id}"), &Value::Null).await;
            assert_eq!(job["ID"], json!(id));
            let versions = ok(&api, "GET", &format!("/v1/job/{id}/versions"), &Value::Null).await;
            assert_eq!(versions["Versions"][0]["ID"], json!(id));
            let summary = ok(&api, "GET", &format!("/v1/job/{id}/summary"), &Value::Null).await;
            assert_eq!(summary["JobID"], json!(id));
            let evals = ok(
                &api,
                "GET",
                &format!("/v1/job/{id}/evaluations"),
                &Value::Null,
            )
            .await;
            assert_eq!(evals[0]["JobID"], json!(id));
            for sub in ["allocations", "deployments"] {
                let list = ok(&api, "GET", &format!("/v1/job/{id}/{sub}"), &Value::Null).await;
                assert_eq!(list, json!([]), "{sub}");
            }
        }

        // req: API-001 (the parent's dispatch is still the dispatch route
        // beside its children's longer IDs; recorded `dispatch-hello`)
        #[tokio::test]
        async fn the_parents_dispatch_is_still_routed() {
            let (api, _first) = with_child().await;
            let got = dispatched(&api, "/v1/job/param/dispatch", &json!({})).await;
            let second = got["DispatchedJobID"].as_str().unwrap();
            assert!(second.starts_with("param/dispatch-"), "{second}");
            assert!(got["EvalID"].as_str().is_some(), "{got}");
        }

        // req: API-001 (a child is stopped by its unencoded ID)
        #[tokio::test]
        async fn a_child_is_stopped_by_its_unencoded_id() {
            let (api, id) = with_child().await;
            ok(&api, "DELETE", &format!("/v1/job/{id}"), &Value::Null).await;
            let job = ok(&api, "GET", &format!("/v1/job/{id}"), &Value::Null).await;
            assert_eq!(job["Stop"], true);
        }

        // req: API-001 (plan Q136: `SUB_ROUTES` names every
        // `/v1/job/{job_id}/…` route the router serves, and nothing else)
        #[test]
        fn sub_routes_match_the_router() {
            let source = include_str!("../src/lib.rs");
            let re = regex::Regex::new(r#""/v1/job/\{job_id\}/([^"]+)""#).unwrap();
            let mut routed: Vec<&str> = re
                .captures_iter(source)
                .map(|c| c.get(1).unwrap().as_str())
                .collect();
            routed.sort_unstable();
            routed.dedup();
            let mut listed = ronin_http::job_paths::SUB_ROUTES.to_vec();
            listed.sort_unstable();
            assert_eq!(routed, listed);
        }

        // req: API-001 (plan Q136: the ID before a sub-route's name, or the
        // whole rest, has its `/` encoded; other paths are left alone)
        #[test]
        fn encoded_paths() {
            use ronin_http::job_paths::{SUB_ROUTES, encoded_path};
            for sub in SUB_ROUTES {
                assert_eq!(
                    encoded_path(&format!("/v1/job/p/periodic-1/{sub}")).as_deref(),
                    Some(format!("/v1/job/p%2Fperiodic-1/{sub}").as_str()),
                    "{sub}"
                );
                assert_eq!(encoded_path(&format!("/v1/job/p/{sub}")), None, "{sub}");
                assert_eq!(encoded_path(&format!("/v1/job//{sub}")), None, "{sub}");
            }
            for (path, want) in [
                ("/v1/job/p/periodic-1", Some("/v1/job/p%2Fperiodic-1")),
                ("/v1/job/a/b/c", Some("/v1/job/a%2Fb%2Fc")),
                ("/v1/job/a//versions", None),
                ("/v1/job/a//b", None),
                ("/v1/job/a/", Some("/v1/job/a%2F")),
                ("/v1/job/a/xversions", Some("/v1/job/a%2Fxversions")),
                ("/v1/job/a", None),
                ("/v1/job/", None),
                ("/v1/jobs/a/b", None),
                ("/v1/var/a/b", None),
            ] {
                assert_eq!(encoded_path(path).as_deref(), want, "{path}");
            }
        }

        // req: API-001 (provisional rule, plan Q136: a path ending in a
        // sub-route's name is that sub-route of the ID before it, whatever
        // the method; any other path is the job read of the whole rest)
        #[tokio::test]
        async fn a_trailing_sub_route_name_wins() {
            let (api, id) = with_child().await;
            // `GET …/param/dispatch` is the dispatch route, not a read of
            // the job `param/dispatch`.
            let (status, text) =
                status_and_text(&api, "GET", "/v1/job/param/dispatch", &Value::Null).await;
            assert_eq!(
                (status, text.as_str()),
                (StatusCode::METHOD_NOT_ALLOWED, "Invalid method")
            );
            // A job named `a/versions` is read only percent-encoded;
            // unencoded, the path is the versions of `a`.
            let mut named = web(1);
            named["Job"]["ID"] = json!("a/versions");
            named["Job"]["Name"] = json!("a/versions");
            ok(&api, "PUT", "/v1/jobs", &named).await;
            let (status, _) =
                status_and_text(&api, "GET", "/v1/job/a/versions", &Value::Null).await;
            assert_eq!(status, StatusCode::NOT_FOUND);
            let job = ok(&api, "GET", "/v1/job/a%2Fversions", &Value::Null).await;
            assert_eq!(job["ID"], "a/versions");
            // No sub-route's name at the end: the whole rest is the ID.
            let (status, text) =
                status_and_text(&api, "GET", "/v1/job/a/bogus", &Value::Null).await;
            assert_eq!(
                (status, text.as_str()),
                (StatusCode::NOT_FOUND, "job not found")
            );
            let (status, text) = status_and_text(&api, "GET", "/v1/job/param/", &Value::Null).await;
            assert_eq!(
                (status, text.as_str()),
                (StatusCode::NOT_FOUND, "job not found")
            );
            // The query stays with the path.
            let r = common::get(api.clone(), &format!("/v1/job/{id}/versions?pretty")).await;
            assert_eq!(r.status(), StatusCode::OK);
            assert!(common::text(r).await.ends_with("}\n"));
        }
    }
}

mod deferred_minors {
    use super::*;
    use ronin_http::job_routes::ERR_SCALE_NO_GROUP;
    use ronin_server::commit::ERR_SCALE_NO_SUCH_GROUP;

    // req: API-003 (a JSON null map is an absent map, as Go encodes a nil
    // map: Target null is the missing-group 400, Meta null dispatches)
    #[tokio::test]
    async fn null_maps_are_absent_maps() {
        let (api, _log) = writable_api();
        ok(&api, "PUT", "/v1/jobs", &web(1)).await;
        let (status, text) = status_and_text(
            &api,
            "POST",
            "/v1/job/web/scale",
            &json!({"Count": 1, "Target": null, "Message": "x"}),
        )
        .await;
        assert_eq!(
            (status, text.as_str()),
            (StatusCode::BAD_REQUEST, ERR_SCALE_NO_GROUP)
        );
        let mut param = web(1);
        param["Job"]["ID"] = json!("param");
        param["Job"]["Type"] = json!("batch");
        param["Job"]["ParameterizedJob"] = json!({});
        ok(&api, "PUT", "/v1/jobs", &param).await;
        let got = ok(
            &api,
            "POST",
            "/v1/job/param/dispatch",
            &json!({"Meta": null, "Payload": null}),
        )
        .await;
        assert_ne!(got["DispatchedJobID"], "");
    }

    // req: API-003 (a scale without Count still names an existing group)
    #[tokio::test]
    async fn scale_without_count_checks_the_group() {
        let (api, _log) = writable_api();
        ok(&api, "PUT", "/v1/jobs", &web(1)).await;
        let (status, text) = status_and_text(
            &api,
            "POST",
            "/v1/job/web/scale",
            &json!({"Target": {"Group": "nope"}, "Message": "x"}),
        )
        .await;
        assert_eq!(
            (status, text.as_str()),
            (StatusCode::BAD_REQUEST, ERR_SCALE_NO_SUCH_GROUP)
        );
    }
}

mod answers {
    use super::*;

    // req: API-001 (a stable answer is the index alone, as recorded)
    // req: API-001 (force, dispatch and stable carry the index header and
    // no leader or contact headers, Q121)
    #[tokio::test]
    async fn force_dispatch_and_stable_answer_only_the_index() {
        let (api, _log, _clock) = common::leading_api();
        let mut batch = web(1);
        batch["Job"]["Type"] = json!("batch");
        let mut periodic = batch.clone();
        periodic["Job"]["ID"] = json!("p");
        periodic["Job"]["Name"] = json!("p");
        periodic["Job"]["Periodic"] = json!({"Enabled": true, "Spec": "@hourly"});
        let mut param = batch.clone();
        param["Job"]["ID"] = json!("d");
        param["Job"]["Name"] = json!("d");
        param["Job"]["ParameterizedJob"] = json!({});
        for body in [&web(1), &periodic, &param] {
            ok(&api, "PUT", "/v1/jobs", body).await;
        }
        for (uri, body) in [
            ("/v1/job/p/periodic/force", Value::Null),
            ("/v1/job/d/dispatch", json!({})),
            (
                "/v1/job/web/stable",
                json!({"JobID": "web", "JobVersion": 0, "Stable": true}),
            ),
        ] {
            let r = send(api.clone(), "POST", uri, &body).await;
            assert_eq!(r.status(), StatusCode::OK, "{uri}");
            for h in [
                "x-nomad-knownleader",
                "x-nomad-lastcontact",
                "x-nomad-nexttoken",
            ] {
                assert!(r.headers().get(h).is_none(), "{uri} {h}");
            }
            assert!(r.headers().contains_key("x-nomad-index"), "{uri}");
            let got = json_of(r).await;
            if uri.ends_with("stable") {
                assert_eq!(keys(&got), ["Index"]);
            }
        }
    }
}

mod submission {
    use super::*;
    use common::recorded;

    /// [`web`] with the `Submission` of the recorded `sj-v0` (`system.toml`).
    fn web_with_source(source: &str) -> Value {
        let mut body = web(1);
        body["Submission"] = json!({
            "Source": source, "Format": "hcl2", "Variables": "x = 1",
            "VariableFlags": {"a": "1"}, "Unknown": true
        });
        body
    }

    // req: API-002 (the submission's keys and values, recorded
    // `system.toml` sj-submission-0), API-004 (`X-Nomad-Index` is its
    // `JobModifyIndex`)
    #[tokio::test]
    async fn the_submission_reads_as_recorded() {
        let (api, _log) = writable_api();
        ok(&api, "PUT", "/v1/jobs", &web(3)).await;
        let reg = ok(&api, "PUT", "/v1/jobs", &web_with_source("job \"sj\" {}")).await;
        assert_eq!(reg["Warnings"], "");
        let r = common::get(api.clone(), "/v1/job/web/submission?version=1").await;
        assert_eq!(r.status(), StatusCode::OK);
        let index = r.headers()["x-nomad-index"].to_str().unwrap().to_owned();
        assert_eq!(r.headers()["content-type"], "application/json");
        assert!(r.headers().get("x-nomad-knownleader").is_some());
        let got = json_of(r).await;
        let mut want = recorded("system", "sj-submission-0")["body"].clone();
        want["JobID"] = json!("web");
        want["JobModifyIndex"] = reg["JobModifyIndex"].clone();
        want["Version"] = json!(1);
        let keys = |v: &Value| v.as_object().unwrap().keys().cloned().collect::<Vec<_>>();
        assert_eq!(keys(&got), keys(&want));
        assert_eq!(got, want);
        assert_eq!(index, got["JobModifyIndex"].to_string());
        // A blocking query that saw an earlier index answers at once
        // (recorded `sj-blocking`; the test clock never ends a wait).
        let r = common::get(
            api.clone(),
            "/v1/job/web/submission?version=1&index=1&wait=10ms",
        )
        .await;
        assert_eq!(r.status(), StatusCode::OK);
        assert_eq!(r.headers()["x-nomad-index"].to_str().unwrap(), index);
        // Another method is refused.
        let (status, _) =
            status_and_text(&api, "PUT", "/v1/job/web/submission?version=1", &json!({})).await;
        assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    }

    // req: API-003 (a missing submission is 404 `job source not found` at
    // index 0, with the read headers; recorded `system.toml`)
    #[tokio::test]
    async fn a_missing_submission_is_404_at_index_0() {
        let (api, _log) = writable_api();
        ok(&api, "PUT", "/v1/jobs", &web(1)).await;
        ok(&api, "PUT", "/v1/jobs", &web_with_source("s")).await;
        for uri in [
            "/v1/job/web/submission?version=0",
            "/v1/job/web/submission?version=7",
            "/v1/job/nope/submission?version=1",
            "/v1/job/web/submission?version=1&namespace=other",
        ] {
            let r = common::get(api.clone(), uri).await;
            assert_eq!(r.status(), StatusCode::NOT_FOUND, "{uri}");
            assert_eq!(r.headers()["x-nomad-index"], "0", "{uri}");
            assert!(r.headers().get("x-nomad-knownleader").is_some(), "{uri}");
            assert_eq!(text(r).await, "job source not found", "{uri}");
        }
    }

    // req: API-003 (a `version` that is missing, not a number or negative
    // is 400 without index headers; recorded `system.toml`)
    #[tokio::test]
    async fn a_bad_version_is_400() {
        let (api, _log) = writable_api();
        ok(&api, "PUT", "/v1/jobs", &web_with_source("s")).await;
        for uri in [
            "/v1/job/web/submission",
            "/v1/job/web/submission?version=abc",
            "/v1/job/web/submission?version=-1",
        ] {
            let r = common::get(api.clone(), uri).await;
            assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{uri}");
            assert!(r.headers().get("x-nomad-index").is_none(), "{uri}");
            assert_eq!(
                text(r).await,
                "Unable to parse job submission version parameter",
                "{uri}"
            );
        }
    }

    // req: API-002 (a source over 1,000,000 bytes is discarded with the
    // observed warning; exactly 1,000,000 is kept; plan Q124)
    #[tokio::test]
    async fn an_oversized_source_is_discarded_with_a_warning() {
        let (api, _log) = writable_api();
        let reg = ok(
            &api,
            "PUT",
            "/v1/jobs",
            &web_with_source(&"a".repeat(1_000_001)),
        )
        .await;
        assert_eq!(
            reg["Warnings"],
            "1 warning:\n\n* job source size of 1.0 MB exceeds maximum of 1.0 MB and will be discarded"
        );
        let r = common::get(api.clone(), "/v1/job/web/submission?version=0").await;
        assert_eq!(r.status(), StatusCode::NOT_FOUND);

        let (api, _log) = writable_api();
        let reg = ok(
            &api,
            "PUT",
            "/v1/jobs",
            &web_with_source(&"a".repeat(1_000_000)),
        )
        .await;
        assert_eq!(reg["Warnings"], "");
        let r = common::get(api.clone(), "/v1/job/web/submission?version=0").await;
        assert_eq!(r.status(), StatusCode::OK);
        assert_eq!(
            json_of(r).await["Source"].as_str().unwrap().len(),
            1_000_000
        );
    }

    // req: API-002 (a changed job sent with an oversized source has no
    // submission for its new version, and the older version keeps its
    // own; plan Q124, provisional)
    #[tokio::test]
    async fn an_oversized_source_leaves_the_new_version_without_one() {
        let (api, _log) = writable_api();
        ok(&api, "PUT", "/v1/jobs", &web_with_source("s")).await;
        let mut changed = web_with_source(&"a".repeat(1_000_001));
        changed["Job"]["Priority"] = json!(70);
        let reg = ok(&api, "PUT", "/v1/jobs", &changed).await;
        assert_ne!(reg["Warnings"], "");
        let r = common::get(api.clone(), "/v1/job/web/submission?version=1").await;
        assert_eq!(r.status(), StatusCode::NOT_FOUND);
        let r = common::get(api.clone(), "/v1/job/web/submission?version=0").await;
        assert_eq!(r.status(), StatusCode::OK);
        assert_eq!(json_of(r).await["Source"], "s");
    }
}
