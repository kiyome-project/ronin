//! The deployment routes (API-001…004; recorded scenario
//! `deployments.toml`; jobs HTTP API plan H11, Q66–Q70).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use axum::http::StatusCode;
use common::{Recorded, get, json_of, matches_recording, recorded, text};
use ronin_state::StateStore;
use ronin_structs::Deployment;
use serde_json::Value;

/// The recorded object at `pointer` of `step`, placeholders replaced.
fn object(step: &str, pointer: &str) -> Value {
    Recorded::new("deployments").object(step, pointer)
}

/// The second version's deployment, as read in step `read`.
fn dep_id() -> String {
    object("read", "/ID").as_str().unwrap().to_owned()
}

/// The state at the scenario's reads: both deployments and the canary.
fn state() -> (ronin_http::Api, StateStore) {
    Recorded::new("deployments")
        .deployment("list", "/0")
        .deployment("list", "/1")
        .alloc_in_deployment(
            "allocations",
            "/0",
            &dep_id(),
            // The canary's job: the second version of the service `web`.
            ronin_structs::Job {
                id: "web".into(),
                r#type: "service".into(),
                version: 1,
                ..Default::default()
            },
        )
        .build()
}

/// The `ID` of each listed item.
fn ids(list: &Value) -> Vec<String> {
    list.as_array()
        .unwrap()
        .iter()
        .map(|x| x["ID"].as_str().unwrap().to_owned())
        .collect()
}

// req: API-002 (the recorded deployment reads: one deployment, its
// allocations, the list, a page, a token and the reverse page)
#[tokio::test]
async fn deployment_reads_match_the_recording() {
    let dep = dep_id();
    let second = object("list", "/1");
    let token = format!("{}.{}", second["CreateIndex"], dep);
    for (uri, step) in [
        (format!("/v1/deployment/{dep}"), "read"),
        (format!("/v1/deployment/allocations/{dep}"), "allocations"),
        ("/v1/deployments".to_owned(), "list"),
        ("/v1/deployments?per_page=1".to_owned(), "list-page"),
        (format!("/v1/deployments?next_token={token}"), "list-token"),
        (
            "/v1/deployments?reverse=true&per_page=1".to_owned(),
            "list-reverse",
        ),
    ] {
        let r = get(state().0, &uri).await;
        if step == "list-page" {
            assert_eq!(r.headers()["x-nomad-nexttoken"], token.as_str());
        }
        matches_recording(r, "deployments", step).await;
    }
}

// req: API-003 (a missing deployment is the recorded 404; its allocations
// are an empty list; the ID "" is the recorded 500)
#[tokio::test]
async fn a_missing_deployment() {
    let zero = "00000000-0000-0000-0000-000000000000";
    let r = get(state().0, &format!("/v1/deployment/{zero}")).await;
    let want = recorded("deployments", "read-missing");
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
    assert_eq!(r.headers()["x-nomad-lastcontact"], "0");
    assert!(r.headers().contains_key("x-nomad-index"));
    assert_eq!(text(r).await, want["body"]["raw"].as_str().unwrap());
    let r = get(state().0, &format!("/v1/deployment/allocations/{zero}")).await;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(text(r).await, "[]");
    let r = get(state().0, "/v1/deployment/").await;
    let want = recorded("conventions", "slash-deployment");
    assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(text(r).await, want["body"]["raw"].as_str().unwrap());
}

// req: API-004 (a deployment prefix is a UUID prefix with no lead in its
// errors, as recorded)
#[tokio::test]
async fn deployment_prefixes_as_recorded() {
    for (prefix, step) in [
        ("4", "prefix-deployments-odd"),
        ("4x", "prefix-deployments-hex"),
        ("xyz", "prefix-deployments-both"),
        ("00-00000000", "prefix-deployments-hyphen"),
    ] {
        let r = get(state().0, &format!("/v1/deployments?prefix={prefix}")).await;
        let want = recorded("conventions", step);
        assert_eq!(
            u64::from(r.status().as_u16()),
            want["status"].as_u64().unwrap(),
            "{step}"
        );
        assert_eq!(
            text(r).await,
            want["body"]["raw"].as_str().unwrap(),
            "{step}"
        );
    }
    let dep = dep_id();
    let r = get(state().0, &format!("/v1/deployments?prefix={}", &dep[..8])).await;
    assert_eq!(ids(&json_of(r).await), [dep]);
}

/// Deployments `aa` (created at 7) and `bb`, `cc` (at 3) of the job `web`,
/// at index 9.
fn three() -> StateStore {
    let mut store = StateStore::new();
    let mut txn = store.txn(9).unwrap();
    for (id, create_index, status) in [
        ("aa", 7, "running"),
        ("bb", 3, "successful"),
        ("cc", 3, "failed"),
    ] {
        txn.upsert_deployment(Deployment {
            id: id.into(),
            namespace: "default".into(),
            job_id: "web".into(),
            create_index,
            modify_index: 9,
            status: status.into(),
            ..Default::default()
        });
    }
    txn.commit();
    store
}

// req: API-006 (deployments list by CreateIndex, then ID; a job's by ID)
#[tokio::test]
async fn deployment_lists_order() {
    let store = three();
    let r = get(common::api(&store), "/v1/deployments").await;
    assert_eq!(ids(&json_of(r).await), ["bb", "cc", "aa"]);
    let r = get(common::api(&store), "/v1/job/web/deployments").await;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(ids(&json_of(r).await), ["aa", "bb", "cc"]);
    let r = get(common::api(&store), "/v1/job/nope/deployments").await;
    assert_eq!(text(r).await, "[]");
}

// req: API-004 (the list is the namespace's; `*` lists every namespace)
#[tokio::test]
async fn deployments_of_a_namespace() {
    let mut store = three();
    let mut txn = store.txn(10).unwrap();
    txn.upsert_deployment(Deployment {
        id: "dd".into(),
        namespace: "other".into(),
        job_id: "web".into(),
        create_index: 1,
        modify_index: 10,
        ..Default::default()
    });
    txn.commit();
    let r = get(common::api(&store), "/v1/deployments").await;
    assert_eq!(ids(&json_of(r).await), ["bb", "cc", "aa"]);
    let r = get(common::api(&store), "/v1/deployments?namespace=other").await;
    assert_eq!(ids(&json_of(r).await), ["dd"]);
    let r = get(common::api(&store), "/v1/deployments?namespace=*").await;
    assert_eq!(ids(&json_of(r).await), ["dd", "bb", "cc", "aa"]);
}

// req: API-005 (the deployment list filters)
#[tokio::test]
async fn deployments_filter() {
    let store = three();
    let r = get(
        common::api(&store),
        "/v1/deployments?filter=Status%20%3D%3D%20%22failed%22",
    )
    .await;
    assert_eq!(ids(&json_of(r).await), ["cc"]);
}

// req: BQ-1 (a deployment read blocks until the deployment changes)
#[tokio::test]
async fn deployment_reads_block() {
    let (api, log) = common::writable_api();
    let d = Deployment {
        id: "d1".into(),
        namespace: "default".into(),
        job_id: "web".into(),
        status: "running".into(),
        ..Default::default()
    };
    let first = common::seed_deployment(&log, d.clone()).await;
    let r = tokio::spawn({
        let api = api.clone();
        async move { get(api, &format!("/v1/deployment/d1?index={first}&wait=1m")).await }
    });
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
    assert!(!r.is_finished(), "waits");
    let second = common::seed_deployment(
        &log,
        Deployment {
            status: "paused".into(),
            ..d
        },
    )
    .await;
    let r = r.await.unwrap();
    assert_eq!(r.headers()["x-nomad-index"], second.to_string().as_str());
    assert_eq!(json_of(r).await["Status"], "paused");
}

mod writes {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use ronin_http::router;
    use ronin_server::applier::{PlanQueue, PlanResult};
    use ronin_server::commit::Write;
    use ronin_server::log::{LocalLog, Log};
    use ronin_server::plan_request::PlanRequest;
    use ronin_structs::{AllocDeploymentStatus, Allocation, DeploymentState, Job, Node, TaskGroup};
    use std::sync::Arc;
    use tower::ServiceExt;

    const MANUAL: &str = "Deployment is running but requires manual promotion";

    /// Deployment `d1` of `web` version 1 with `status`: group `g` of 2,
    /// one canary wanted, placed as `c1`.
    fn deployment(status: &str, description: &str, auto_revert: bool) -> Deployment {
        Deployment {
            id: "d1".into(),
            namespace: "default".into(),
            job_id: "web".into(),
            job_version: 1,
            status: status.into(),
            status_description: description.into(),
            task_groups: Some(indexmap::IndexMap::from([(
                "g".to_owned(),
                Some(DeploymentState {
                    desired_canaries: 1,
                    desired_total: 2,
                    placed_allocs: 1,
                    placed_canaries: Some(vec!["c1".into()]),
                    progress_deadline: 600_000_000_000,
                    auto_revert,
                    ..Default::default()
                }),
            )])),
            ..Default::default()
        }
    }

    /// The healthy canary `c1` of `d1`.
    fn canary() -> Allocation {
        Allocation {
            id: "c1".into(),
            namespace: "default".into(),
            job_id: "web".into(),
            task_group: "g".into(),
            deployment_id: "d1".into(),
            node_id: "n1".into(),
            desired_status: "run".into(),
            client_status: "running".into(),
            deployment_status: Some(Box::new(AllocDeploymentStatus {
                canary: true,
                healthy: Some(true),
                ..Default::default()
            })),
            ..Default::default()
        }
    }

    /// A leading API whose state holds `d`, the canary and node `n1`.
    async fn seeded(d: Deployment) -> (ronin_http::Api, Arc<LocalLog>) {
        let (api, log, _clock) = common::leading_api();
        log.write(Write::UpsertNode(Box::new(Node {
            id: "n1".into(),
            status: "ready".into(),
            ..Default::default()
        })))
        .await
        .unwrap();
        let result = PlanResult {
            committed: PlanRequest {
                upsert: indexmap::IndexMap::from([("n1".to_owned(), vec![canary()])]),
                deployment: Some(d),
                ..Default::default()
            },
            ..Default::default()
        };
        log.write(Write::Plan(PlanQueue::default().ticket(), result))
            .await
            .unwrap();
        (api, log)
    }

    async fn post(api: &ronin_http::Api, uri: &str, body: &str) -> Response {
        router(api.clone())
            .oneshot(
                Request::post(uri)
                    .body(Body::from(body.to_owned()))
                    .unwrap(),
            )
            .await
            .unwrap()
    }

    use axum::response::Response;

    fn dep(log: &LocalLog) -> Arc<Deployment> {
        log.reader().snapshot().deployment("d1").cloned().unwrap()
    }

    /// Asserts that the write answer `got` has the recorded `step`'s form:
    /// the same keys in order, an evaluation or none, the reverted
    /// version, `Index` = `DeploymentModifyIndex` = the header.
    fn same_form(got: &Value, index: &str, step: &str) {
        let want = &recorded("deployments", step)["body"];
        let keys = |v: &Value| v.as_object().unwrap().keys().cloned().collect::<Vec<_>>();
        assert_eq!(keys(got), keys(want), "{step}");
        assert_eq!(got["EvalID"] == "", want["EvalID"] == "", "{step}: EvalID");
        assert_eq!(
            got["EvalCreateIndex"] == 0,
            want["EvalCreateIndex"] == 0,
            "{step}: EvalCreateIndex"
        );
        assert_eq!(
            got["RevertedJobVersion"], want["RevertedJobVersion"],
            "{step}"
        );
        assert_eq!(got["Index"], got["DeploymentModifyIndex"], "{step}");
        assert_eq!(got["Index"].to_string(), index, "{step}");
    }

    /// The status, description and promotion of the recorded read `step`.
    fn recorded_state(step: &str) -> (String, String, bool) {
        let b = &recorded("deployments", step)["body"];
        (
            b["Status"].as_str().unwrap().to_owned(),
            b["StatusDescription"].as_str().unwrap().to_owned(),
            b["TaskGroups"]["g"]["Promoted"].as_bool().unwrap(),
        )
    }

    fn state_of(d: &Deployment) -> (String, String, bool) {
        let g = d.task_groups.as_ref().unwrap()["g"].as_ref().unwrap();
        (d.status.clone(), d.status_description.clone(), g.promoted)
    }

    // req: API-002 (the recorded deployment writes: unblock, pause, the
    // promotions of nothing and of all while paused, resume; each answers
    // as recorded and leaves the deployment as the next recorded read)
    #[tokio::test]
    async fn deployment_writes_match_the_recording() {
        let (api, log) = seeded(deployment("running", MANUAL, false)).await;
        let r = post(
            &api,
            "/v1/deployment/unblock/d1",
            r#"{"DeploymentID": "d1"}"#,
        )
        .await;
        assert_eq!(r.headers()["x-nomad-index"], "0");
        assert_eq!(
            json_of(r).await,
            recorded("deployments", "unblock-running")["body"]
        );
        for (uri, body, step, read) in [
            (
                "pause",
                r#"{"DeploymentID": "d1", "Pause": true}"#,
                "pause",
                Some("read-paused"),
            ),
            (
                "pause",
                r#"{"DeploymentID": "d1", "Pause": true}"#,
                "pause-again",
                None,
            ),
            (
                "promote",
                r#"{"DeploymentID": "d1"}"#,
                "promote-nothing",
                None,
            ),
            (
                "promote",
                r#"{"DeploymentID": "d1", "Groups": ["nope"]}"#,
                "promote-unknown-group",
                Some("read-not-promoted"),
            ),
            (
                "promote",
                r#"{"DeploymentID": "d1", "All": true}"#,
                "promote-all-paused",
                Some("read-promoted-paused"),
            ),
            (
                "pause",
                r#"{"DeploymentID": "d1", "Pause": false}"#,
                "resume",
                Some("read-resumed"),
            ),
        ] {
            let r = post(&api, &format!("/v1/deployment/{uri}/d1"), body).await;
            assert_eq!(r.status(), StatusCode::OK, "{step}");
            let index = r.headers()["x-nomad-index"].to_str().unwrap().to_owned();
            same_form(&json_of(r).await, &index, step);
            assert_eq!(dep(&log).modify_index.to_string(), index, "{step}: written");
            if let Some(read) = read {
                assert_eq!(state_of(&dep(&log)), recorded_state(read), "{read}");
            }
        }
    }

    // req: API-003 (the recorded body checks; a body that is not JSON is a
    // 400 with ronin's own text, plan Q67)
    #[tokio::test]
    async fn body_checks() {
        let (api, _log) = seeded(deployment("running", MANUAL, false)).await;
        for (body, step) in [
            (r#"{"Pause": false}"#, "pause-no-id"),
            (
                r#"{"DeploymentID": "other", "Pause": false}"#,
                "pause-other-id",
            ),
        ] {
            let r = post(&api, "/v1/deployment/pause/d1", body).await;
            assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{step}");
            assert_eq!(
                text(r).await,
                recorded("deployments", step)["body"]["raw"]
                    .as_str()
                    .unwrap()
            );
        }
        let r = post(&api, "/v1/deployment/pause/d1", "not json").await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
        assert_eq!(text(r).await, ronin_http::jobs::ERR_BAD_BODY);
        // Every write checks its body the same way.
        for uri in ["promote", "fail", "allocation-health", "unblock"] {
            for (body, want) in [
                ("{}", ronin_http::deployments::ERR_NO_ID),
                (
                    r#"{"DeploymentID": "other"}"#,
                    ronin_http::deployments::ERR_OTHER_ID,
                ),
            ] {
                let r = post(&api, &format!("/v1/deployment/{uri}/d1"), body).await;
                assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{uri} {body}");
                assert_eq!(text(r).await, want, "{uri} {body}");
            }
        }
    }

    // req: API-003 (unknown and terminal deployments: the recorded 500s)
    #[tokio::test]
    async fn unknown_and_terminal_deployments() {
        let (api, _log) = seeded(deployment("running", MANUAL, false)).await;
        let zero = "00000000-0000-0000-0000-000000000000";
        for uri in ["fail", "unblock", "pause", "promote", "allocation-health"] {
            let r = post(
                &api,
                &format!("/v1/deployment/{uri}/{zero}"),
                &format!(r#"{{"DeploymentID": "{zero}"}}"#),
            )
            .await;
            assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR, "{uri}");
            assert_eq!(
                text(r).await,
                recorded("deployments", "fail-missing")["body"]["raw"]
                    .as_str()
                    .unwrap(),
                "{uri}"
            );
        }
        let (api, _log) = seeded(deployment(
            "successful",
            "Deployment completed successfully",
            false,
        ))
        .await;
        for (uri, body, step) in [
            (
                "promote",
                r#"{"DeploymentID": "d1", "All": true}"#,
                "promote-terminal",
            ),
            (
                "pause",
                r#"{"DeploymentID": "d1", "Pause": true}"#,
                "pause-terminal",
            ),
            ("fail", r#"{"DeploymentID": "d1"}"#, "fail-terminal"),
            ("unblock", r#"{"DeploymentID": "d1"}"#, "unblock-terminal"),
        ] {
            let r = post(&api, &format!("/v1/deployment/{uri}/d1"), body).await;
            assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR, "{step}");
            assert_eq!(
                text(r).await,
                recorded("deployments", step)["body"]["raw"]
                    .as_str()
                    .unwrap()
            );
        }
    }

    // req: API-002, API-003 (allocation health as recorded: an unknown
    // allocation is a 500; the canary marked unhealthy fails the deployment)
    #[tokio::test]
    async fn allocation_health_as_recorded() {
        let (api, log) = seeded(deployment("running", MANUAL, false)).await;
        let r = post(
            &api,
            "/v1/deployment/allocation-health/d1",
            r#"{"DeploymentID": "d1", "HealthyAllocationIDs": ["x"]}"#,
        )
        .await;
        assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(text(r).await, r#"unknown alloc "x""#);
        let r = post(
            &api,
            "/v1/deployment/allocation-health/d1",
            r#"{"DeploymentID": "d1", "UnhealthyAllocationIDs": ["c1"]}"#,
        )
        .await;
        let index = r.headers()["x-nomad-index"].to_str().unwrap().to_owned();
        same_form(&json_of(r).await, &index, "health-unhealthy");
        let (status, description, _) = recorded_state("read-unhealthy");
        let d = dep(&log);
        assert_eq!(
            (d.status.clone(), d.status_description.clone()),
            (status, description)
        );
        let c1 = log.reader().snapshot().alloc("c1").cloned().unwrap();
        assert_eq!(c1.deployment_status.as_ref().unwrap().healthy, Some(false));
    }

    fn job(count: i64) -> Job {
        Job {
            id: "web".into(),
            name: "web".into(),
            namespace: "default".into(),
            r#type: "service".into(),
            priority: 50,
            task_groups: Some(vec![TaskGroup {
                name: "g".into(),
                count,
                ..Default::default()
            }]),
            ..Default::default()
        }
    }

    /// The running deployment of version 1 of the job, whose version 0 is stable.
    async fn reverting() -> (ronin_http::Api, Arc<LocalLog>) {
        let (api, log) = seeded(deployment("running", MANUAL, true)).await;
        log.write(Write::Register {
            job: Box::new(job(1)),
            eval_id: None,
            submission: ronin_server::commit::Submission::Carried,
        })
        .await
        .unwrap();
        log.write(Write::Stability {
            namespace: "default".into(),
            job_id: "web".into(),
            version: 0,
            stable: true,
        })
        .await
        .unwrap();
        log.write(Write::Register {
            job: Box::new(job(3)),
            eval_id: None,
            submission: ronin_server::commit::Submission::Carried,
        })
        .await
        .unwrap();
        (api, log)
    }

    // req: API-002 (fail with auto-revert, as recorded: RevertedJobVersion,
    // the description's suffix, and a new job version copied from it)
    #[tokio::test]
    async fn fail_with_auto_revert() {
        let (api, log) = reverting().await;
        let r = post(&api, "/v1/deployment/fail/d1", r#"{"DeploymentID": "d1"}"#).await;
        assert_eq!(r.status(), StatusCode::OK);
        let answer = json_of(r).await;
        assert_eq!(answer["RevertedJobVersion"], 0);
        assert_eq!(
            dep(&log).status_description,
            "Deployment marked as failed - rolling back to job version 0"
        );
        let s = log.reader().snapshot();
        let web = s.job("default", "web").unwrap();
        assert_eq!(web.version, 2);
        assert_eq!(web.task_groups.as_ref().unwrap()[0].count, 1);
    }

    /// A log in which another version of the job is registered right before the failure
    /// of its deployment is written.
    #[derive(Debug)]
    struct Registers(Arc<LocalLog>);

    impl Log for Registers {
        fn write(
            &self,
            write: Write,
        ) -> ronin_server::worker::BoxFuture<
            '_,
            Result<(u64, ronin_server::commit::Applied), ronin_server::log::LogError>,
        > {
            Box::pin(async move {
                let register = Write::Register {
                    job: Box::new(job(5)),
                    eval_id: None,
                    submission: ronin_server::commit::Submission::Carried,
                };
                self.0.write(register).await?;
                self.0.write(write).await
            })
        }

        fn reader(&self) -> ronin_state::StateReader {
            self.0.reader()
        }
    }

    // req: API-002 (ronin's own: the answer names no version if the write rolled nothing
    // back, as the job has another version than the deployment)
    #[tokio::test]
    async fn a_failure_that_reverts_nothing_names_no_version() {
        let (mut api, log) = reverting().await;
        api.log = Arc::new(Registers(Arc::clone(&log)));
        let r = post(&api, "/v1/deployment/fail/d1", r#"{"DeploymentID": "d1"}"#).await;
        assert_eq!(r.status(), StatusCode::OK);
        let answer = json_of(r).await;
        assert!(answer["RevertedJobVersion"].is_null(), "{answer}");
        assert_eq!(dep(&log).status_description, "Deployment marked as failed");
        let s = log.reader().snapshot();
        let web = s.job("default", "web").unwrap();
        assert_eq!(web.task_groups.as_ref().unwrap()[0].count, 5);
    }

    // req: API-002 (resume, promote, fail and unhealthy write a
    // deployment-watcher evaluation in the same write; pause writes none)
    #[tokio::test]
    async fn a_write_carries_its_evaluation() {
        for (uri, body, evaluates) in [
            ("pause", r#"{"DeploymentID": "d1", "Pause": true}"#, false),
            ("pause", r#"{"DeploymentID": "d1", "Pause": false}"#, true),
            ("promote", r#"{"DeploymentID": "d1", "All": true}"#, true),
            ("fail", r#"{"DeploymentID": "d1"}"#, true),
            (
                "allocation-health",
                r#"{"DeploymentID": "d1", "UnhealthyAllocationIDs": ["c1"]}"#,
                true,
            ),
        ] {
            let (api, log) = seeded(deployment("running", MANUAL, false)).await;
            let answer = json_of(post(&api, &format!("/v1/deployment/{uri}/d1"), body).await).await;
            let index = answer["Index"].as_u64().unwrap();
            let s = log.reader().snapshot();
            let evals: Vec<_> = s
                .evals()
                .filter(|e| e.create_index == index && e.triggered_by == "deployment-watcher")
                .collect();
            assert_eq!(evals.len(), usize::from(evaluates), "{uri} {body}");
            if evaluates {
                assert_eq!(answer["EvalID"], evals[0].id.as_str());
                assert_eq!(answer["EvalCreateIndex"], index);
            }
        }
    }

    // req: API-002 (a watcher update queued for the deployment's ModifyIndex
    // when a fail lands is written first; the fail is decided on what it
    // left, and nothing is applied twice)
    #[tokio::test]
    async fn a_stale_watcher_update_is_dropped() {
        // Running, healthy canary, not yet "requires manual promotion": the
        // watcher queues that update on the seeding commit.
        let (api, log) = seeded(deployment("running", "Deployment is running", false)).await;
        let r = post(&api, "/v1/deployment/fail/d1", r#"{"DeploymentID": "d1"}"#).await;
        assert_eq!(r.status(), StatusCode::OK);
        let index = json_of(r).await["Index"].as_u64().unwrap();
        let d = dep(&log);
        assert_eq!(
            (
                d.status.as_str(),
                d.status_description.as_str(),
                d.modify_index
            ),
            ("failed", "Deployment marked as failed", index)
        );
        let left = api
            .leader
            .as_ref()
            .unwrap()
            .with(ronin_server::Leader::take_deployment_writes);
        assert_eq!(left.updates, []);
    }

    // req: API-002 (watcher writes queued while a route asks are written
    // even when the route's request fails: deployment `d1` auto-promotes on
    // the seeding commit; writing that promotion makes the watcher queue its
    // success; a refused request for the terminal `d2` must not drop it)
    #[tokio::test]
    async fn a_refused_request_keeps_the_watchers_writes() {
        let (api, log) = racing().await;
        let r = post(
            &api,
            "/v1/deployment/promote/d2",
            r#"{"DeploymentID": "d2", "All": true}"#,
        )
        .await;
        assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let queued = api
            .leader
            .as_ref()
            .unwrap()
            .with(ronin_server::Leader::take_deployment_writes);
        let d1 = dep(&log);
        assert!(
            d1.status == "successful" || queued.updates.iter().any(|u| u.status == "successful"),
            "d1's success is written or still queued: {} {queued:?}",
            d1.status
        );
    }

    // req: API-002 (a request whose update loses the race against a watcher
    // update for the same ModifyIndex is decided again: failing `d1` while
    // its success is queued answers as for the successful deployment, not a
    // 200 for a failure that was never written)
    #[tokio::test]
    async fn a_lost_race_is_decided_again() {
        let (api, log) = racing().await;
        let r = post(&api, "/v1/deployment/fail/d1", r#"{"DeploymentID": "d1"}"#).await;
        let status = r.status();
        let text = text(r).await;
        assert_eq!(
            (status, text.as_str()),
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "can't fail terminal deployment"
            )
        );
        assert_eq!(dep(&log).status, "successful");
    }

    /// A leading API with the terminal deployment `d2` and `d1`, which
    /// auto-promotes on the seeding commit: writing that promotion makes the
    /// watcher queue d1's success, inside a route's request.
    async fn racing() -> (ronin_http::Api, Arc<LocalLog>) {
        let (api, log, _clock) = common::leading_api();
        log.write(Write::UpsertNode(Box::new(Node {
            id: "n1".into(),
            status: "ready".into(),
            ..Default::default()
        })))
        .await
        .unwrap();
        let done = Deployment {
            id: "d2".into(),
            ..deployment("successful", "Deployment completed successfully", false)
        };
        let mut auto = deployment("running", "Deployment is running", false);
        if let Some(Some(g)) = auto.task_groups.as_mut().unwrap().get_mut("g") {
            g.auto_promote = true;
            g.desired_total = 1;
        }
        for (d, allocs) in [(done, vec![]), (auto, vec![canary()])] {
            let result = PlanResult {
                committed: PlanRequest {
                    upsert: indexmap::IndexMap::from([("n1".to_owned(), allocs)]),
                    deployment: Some(d),
                    ..Default::default()
                },
                ..Default::default()
            };
            log.write(Write::Plan(PlanQueue::default().ticket(), result))
                .await
                .unwrap();
        }
        (api, log)
    }

    // req: API-003 (without a leader, or with one that does not lead, a
    // deployment write is refused)
    #[tokio::test]
    async fn a_write_needs_a_leader() {
        let (api, _log) = common::writable_api();
        let r = post(&api, "/v1/deployment/fail/d1", r#"{"DeploymentID": "d1"}"#).await;
        assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(text(r).await, ronin_http::job_routes::ERR_NO_LEADER);
        let (api, _log) = seeded(deployment("running", MANUAL, false)).await;
        api.leader
            .as_ref()
            .unwrap()
            .with(ronin_server::Leader::revoke);
        let r = post(&api, "/v1/deployment/fail/d1", r#"{"DeploymentID": "d1"}"#).await;
        assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(text(r).await, ronin_http::job_routes::ERR_NO_LEADER);
    }

    // req: API-003 (a write the log refuses is a 500, nothing written)
    #[tokio::test]
    async fn a_refused_write_is_a_500() {
        let (api, log) = seeded(deployment("running", MANUAL, false)).await;
        log.halt("stopped");
        let r = post(&api, "/v1/deployment/fail/d1", r#"{"DeploymentID": "d1"}"#).await;
        assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(dep(&log).status, "running");
        // The watcher's writes the route took are queued again, not lost.
        let queued = api
            .leader
            .as_ref()
            .unwrap()
            .with(ronin_server::Leader::take_deployment_writes);
        assert!(!queued.is_empty(), "{queued:?}");
    }

    // req: API-003, RFT-002 (raft liveness Q4: a promotion whose leader lost
    // its majority is the recorded 500; it is written once when it commits
    // after all, and the watcher does not get it back)
    #[tokio::test]
    async fn a_lost_write_is_written_once() {
        let (mut api, log) = seeded(deployment("running", MANUAL, false)).await;
        let leader = api.leader.clone().unwrap();
        // Only the promotion itself is left to write.
        leader.with(ronin_server::Leader::take_deployment_writes);
        let evals = |s: &ronin_state::State| {
            let of_watcher = s.evals().filter(|e| e.triggered_by == "deployment-watcher");
            of_watcher.count()
        };
        let before = evals(&log.reader().snapshot());
        let open = common::hold(&mut api, &log);
        api.cluster = Arc::new(common::NoMajority);
        let body = r#"{"DeploymentID": "d1", "All": true}"#;
        let r = common::soon(post(&api, "/v1/deployment/promote/d1", body)).await;
        assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(text(r).await, "leadership lost while committing log");
        let queued = leader.with(ronin_server::Leader::take_deployment_writes);
        assert!(queued.is_empty(), "{queued:?}");
        let index = log.reader().snapshot().index();
        open.add_permits(1);
        let s = common::state_once(&log, |s| s.index() > index).await;
        assert_eq!(s.index(), index + 1);
        assert_eq!(evals(&s), before + 1);
        let d = dep(&log);
        let groups = d.task_groups.as_ref().unwrap();
        assert!(groups["g"].as_ref().unwrap().promoted);
        let canary = s.alloc("c1").unwrap();
        assert!(!canary.deployment_status.as_ref().unwrap().canary);
        assert_eq!(canary.alloc_modify_index, index + 1);
        let queued = leader.with(ronin_server::Leader::take_deployment_writes);
        assert!(queued.is_empty(), "{queued:?}");
    }

    /// [`seeded`] with `more` allocations of `d1`, whose IDs it returns, and
    /// nothing left in the watcher's queue.
    async fn with_many(more: usize) -> (ronin_http::Api, Arc<LocalLog>, Vec<String>) {
        let (api, log) = seeded(deployment("running", MANUAL, false)).await;
        let ids: Vec<String> = (0..more).map(|i| format!("a{i:05}")).collect();
        let one = |id: &String| Allocation {
            id: id.clone(),
            deployment_status: None,
            ..canary()
        };
        let allocs = ids.iter().map(one).collect();
        let result = PlanResult {
            committed: PlanRequest {
                upsert: indexmap::IndexMap::from([("n1".to_owned(), allocs)]),
                ..Default::default()
            },
            ..Default::default()
        };
        let ticket = PlanQueue::default().ticket();
        log.write(Write::Plan(ticket, result)).await.unwrap();
        let leader = api.leader.as_ref().unwrap();
        leader.with(ronin_server::Leader::take_deployment_writes);
        (api, log, ids)
    }

    fn unhealthy(ids: &[String]) -> String {
        serde_json::json!({"DeploymentID": "d1", "UnhealthyAllocationIDs": ids}).to_string()
    }

    // req: API-002, RFT-002 (the health of many allocations by hand is written
    // in parts; the answer is that of the part with the deployment's change)
    #[tokio::test]
    async fn many_allocations_by_hand_are_written_in_parts() {
        let (api, log, ids) = with_many(5_001).await;
        let before = log.reader().snapshot().index();
        let uri = "/v1/deployment/allocation-health/d1";
        let r = post(&api, uri, &unhealthy(&ids)).await;
        assert_eq!(r.status(), StatusCode::OK);
        let answer = json_of(r).await;
        let s = log.reader().snapshot();
        assert_eq!(answer["Index"], before + 2);
        assert_eq!(answer["DeploymentModifyIndex"], dep(&log).modify_index);
        assert_eq!(dep(&log).modify_index, before + 2);
        assert_eq!(dep(&log).status, "failed");
        let e = s.eval(answer["EvalID"].as_str().unwrap()).unwrap();
        assert_eq!(answer["EvalCreateIndex"], e.create_index);
        let health = |id: &String| {
            let status = s.alloc(id).unwrap().deployment_status.clone();
            status.unwrap().healthy
        };
        assert!(ids.iter().all(|id| health(id) == Some(false)));
    }

    /// A log that takes as many writes as it says, then none.
    #[derive(Debug)]
    struct Ends(Arc<LocalLog>, std::sync::atomic::AtomicUsize);

    impl Log for Ends {
        fn write(
            &self,
            write: Write,
        ) -> ronin_server::worker::BoxFuture<
            '_,
            Result<(u64, ronin_server::commit::Applied), ronin_server::log::LogError>,
        > {
            use std::sync::atomic::Ordering::SeqCst;
            if self.1.load(SeqCst) == 0 {
                self.0.halt("stopped");
            } else {
                self.1.fetch_sub(1, SeqCst);
            }
            self.0.write(write)
        }

        fn reader(&self) -> ronin_state::StateReader {
            self.0.reader()
        }
    }

    // req: API-003, RFT-002 (after a part that the log refuses, what is left
    // waits for the next writer, in order; what was written does not)
    #[tokio::test]
    async fn what_is_left_after_a_refused_part_is_queued_again() {
        let (mut api, log, ids) = with_many(10_001).await;
        api.log = Arc::new(Ends(Arc::clone(&log), 1.into()));
        let uri = "/v1/deployment/allocation-health/d1";
        let r = post(&api, uri, &unhealthy(&ids)).await;
        assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(dep(&log).status, "running");
        let leader = api.leader.as_ref().unwrap();
        let left = leader.with(ronin_server::Leader::take_deployment_writes);
        let queued: Vec<_> = left.alloc_health.iter().map(|h| &h.alloc_id).collect();
        assert_eq!(queued, ids[5_000..].iter().collect::<Vec<_>>());
        assert_eq!((left.updates.len(), left.evals.len()), (1, 1));
    }

    /// A log in which a client's report comes right before the writes of deployments
    /// with these numbers, from 0 on; if the last is true, one right after each write too.
    #[derive(Debug)]
    struct Overtaken(
        Arc<LocalLog>,
        std::ops::Range<usize>,
        std::sync::atomic::AtomicUsize,
        bool,
    );

    impl Log for Overtaken {
        fn write(
            &self,
            write: Write,
        ) -> ronin_server::worker::BoxFuture<
            '_,
            Result<(u64, ronin_server::commit::Applied), ronin_server::log::LogError>,
        > {
            Box::pin(async move {
                let nth = self.2.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if self.1.contains(&nth) {
                    self.0.write(report(nth % 2 == 1)).await?;
                }
                let written = self.0.write(write).await?;
                if self.3 {
                    self.0.write(report(nth % 2 != 1)).await?;
                }
                Ok(written)
            })
        }

        fn reader(&self) -> ronin_state::StateReader {
            self.0.reader()
        }
    }

    /// The client says whether `a00000` is healthy.
    fn report(healthy: bool) -> Write {
        use ronin_server::commit::{ClientHealth, ClientUpdate};
        let update = ClientUpdate {
            id: "a00000".into(),
            client_status: "running".into(),
            health: Some(ClientHealth {
                healthy,
                timestamp: ronin_structs::go::GoTime::default(),
            }),
            ..Default::default()
        };
        Write::ClientUpdates {
            node_id: "n1".into(),
            updates: vec![update],
            seed: "seed".into(),
            derived: true,
            progress: true,
            away: true,
        }
    }

    /// The requests that the log overtakes, of a deployment with `more` allocations
    /// beside the canary.
    async fn overtaken(
        more: usize,
        by: std::ops::Range<usize>,
    ) -> (ronin_http::Api, Arc<LocalLog>, Vec<String>) {
        let (mut api, log, ids) = with_many(more).await;
        api.log = Arc::new(Overtaken(Arc::clone(&log), by, 0.into(), false));
        (api, log, ids)
    }

    // req: API-002 (reports that count move the deployment, but a pause, a failure and
    // a mark do not depend on them: written once, whatever comes before)
    #[tokio::test]
    async fn a_report_does_not_hold_up_what_does_not_depend_on_it() {
        let mark = unhealthy(&["c1".into()]);
        for (what, body, status) in [
            (
                "pause",
                r#"{"DeploymentID": "d1", "Pause": true}"#,
                "paused",
            ),
            ("fail", r#"{"DeploymentID": "d1"}"#, "failed"),
            ("allocation-health", mark.as_str(), "failed"),
        ] {
            let (api, log, _) = overtaken(1, 0..usize::MAX).await;
            let before = log.reader().snapshot().index();
            let r = post(&api, &format!("/v1/deployment/{what}/d1"), body).await;
            assert_eq!(r.status(), StatusCode::OK, "{what}");
            let d = dep(&log);
            assert_eq!(json_of(r).await["Index"], before + 2, "{what}");
            assert_eq!((d.status.as_str(), d.modify_index), (status, before + 2));
        }
    }

    // req: API-002 (a report right after the write moves the deployment on, but the
    // change was not too late: written once, and answered with its own index)
    #[tokio::test]
    async fn a_report_right_after_a_change_does_not_make_it_late() {
        for (what, body) in [
            ("pause", r#"{"DeploymentID": "d1", "Pause": true}"#),
            ("promote", r#"{"DeploymentID": "d1", "All": true}"#),
        ] {
            let (mut api, log, _) = with_many(1).await;
            api.log = Arc::new(Overtaken(Arc::clone(&log), 0..0, 0.into(), true));
            let before = log.reader().snapshot().index();
            let r = post(&api, &format!("/v1/deployment/{what}/d1"), body).await;
            assert_eq!(r.status(), StatusCode::OK, "{what}");
            assert_eq!(json_of(r).await["Index"], before + 1, "{what}");
            assert_eq!(dep(&log).modify_index, before + 2, "{what}");
        }
    }

    // req: API-002, RFT-002 (a report between the parts of a large mark does not lose
    // the failure, and all that was marked counts)
    #[tokio::test]
    async fn a_report_between_the_parts_of_a_mark_does_not_lose_the_failure() {
        let (api, log, ids) = overtaken(5_001, 1..2).await;
        let before = log.reader().snapshot().index();
        let uri = "/v1/deployment/allocation-health/d1";
        let r = post(&api, uri, &unhealthy(&ids[1..])).await;
        assert_eq!(r.status(), StatusCode::OK);
        assert_eq!(json_of(r).await["Index"], before + 1);
        let (api, log, ids) = overtaken(5_002, 1..2).await;
        let before = log.reader().snapshot().index();
        let r = post(&api, uri, &unhealthy(&ids[1..])).await;
        assert_eq!(r.status(), StatusCode::OK);
        assert_eq!(json_of(r).await["Index"], before + 3);
        let d = dep(&log);
        assert_eq!((d.status.as_str(), d.modify_index), ("failed", before + 3));
        let g = d.task_groups.as_ref().unwrap()["g"].as_ref().unwrap();
        assert_eq!((g.healthy_allocs, g.unhealthy_allocs), (1, 5_001));
    }

    // req: API-002 (a promotion looks at the canaries, so it is decided again when a
    // report overtakes it, but not without end; no try but the last one leaves an
    // evaluation)
    #[tokio::test]
    async fn a_promotion_is_tried_again_up_to_a_limit() {
        let uri = "/v1/deployment/promote/d1";
        let body = r#"{"DeploymentID": "d1", "All": true}"#;
        let promoted = |log: &LocalLog| {
            let d = dep(log);
            d.task_groups.as_ref().unwrap()["g"]
                .as_ref()
                .unwrap()
                .promoted
        };
        let evals = |log: &LocalLog| {
            let state = log.reader().snapshot();
            state.evals().map(|e| e.id.clone()).collect::<Vec<_>>()
        };
        let (api, log, _) = overtaken(1, 0..1).await;
        let r = post(&api, uri, body).await;
        assert_eq!(r.status(), StatusCode::OK);
        let eval = json_of(r).await["EvalID"].as_str().unwrap().to_owned();
        assert!(promoted(&log) && evals(&log).contains(&eval));

        let (api, log, _) = overtaken(1, 0..usize::MAX).await;
        let r = post(&api, uri, body).await;
        assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(text(r).await, ronin_http::deployments::ERR_KEEPS_CHANGING);
        assert!(!promoted(&log));
        // Only the watcher's, of the reports that say healthy: every other one.
        assert!(evals(&log).len() <= 10, "{}", evals(&log).len());
    }
}
