//! Node eligibility (API-001…003; recorded scenario `nodes`; jobs HTTP API
//! plan Q27, Task 24).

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
use ronin_server::commit::Write;
use ronin_server::log::{LocalLog, Log};
use ronin_structs::Node;
use serde_json::{Value, json};

/// A node ID of a UUID's length, as node writes require (plan Q78).
const NODE: &str = "00000000-0000-0000-0000-000000000001";

async fn with_node() -> (Api, Arc<LocalLog>) {
    let (api, log) = writable_api();
    log.write(Write::UpsertNode(Box::new(Node {
        id: NODE.into(),
        scheduling_eligibility: "eligible".into(),
        ..Default::default()
    })))
    .await
    .unwrap();
    (api, log)
}

fn body(value: &str) -> Value {
    json!({"Eligibility": value, "NodeID": NODE})
}

// req: API-002 (the recorded eligibility answers: zeros, no evaluations,
// the write's index)
#[tokio::test]
async fn the_recorded_eligibility_answers() {
    let (api, _log) = with_node().await;
    for (step, method, index) in [("ineligible", "POST", 2), ("eligible", "PUT", 3)] {
        let want = recorded("nodes", step);
        let r = send(
            api.clone(),
            method,
            &format!("/v1/node/{NODE}/eligibility"),
            &body(step),
        )
        .await;
        assert_eq!(r.status(), StatusCode::OK);
        assert_eq!(
            r.headers()["content-type"],
            want["headers"]["content-type"].as_str().unwrap()
        );
        assert_eq!(r.headers()["x-nomad-index"], index.to_string().as_str());
        assert!(r.headers().get("x-nomad-knownleader").is_none());
        let mut expected = want["body"].clone();
        expected["Index"] = json!(index);
        assert_eq!(json_of(r).await, expected);
    }
}

// req: API-003 (the recorded invalid eligibility)
#[tokio::test]
async fn the_recorded_invalid_eligibility() {
    let (api, log) = with_node().await;
    let want = recorded("nodes", "eligibility-invalid");
    let r = send(
        api,
        "POST",
        &format!("/v1/node/{NODE}/eligibility"),
        &body("maybe"),
    )
    .await;
    assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        r.headers()["content-type"],
        want["headers"]["content-type"].as_str().unwrap()
    );
    assert_eq!(text(r).await, want["body"]["text"].as_str().unwrap());
    assert_eq!(log.reader().snapshot().index(), 1, "nothing written");
}

// req: API-002 (the eligibility is written and read back as recorded)
#[tokio::test]
async fn eligibility_is_written() {
    let (api, log) = with_node().await;
    send(
        api.clone(),
        "POST",
        &format!("/v1/node/{NODE}/eligibility"),
        &body("ineligible"),
    )
    .await;
    let node = json_of(send(api, "GET", &format!("/v1/node/{NODE}"), &Value::Null).await).await;
    let want = &recorded("nodes", "read-ineligible")["body"];
    assert_eq!(node["SchedulingEligibility"], want["SchedulingEligibility"]);
    assert_eq!(log.reader().snapshot().node(NODE).unwrap().modify_index, 2);
}

// req: API-003 (a missing node is the recorded 404; a malformed body is a
// 400)
#[tokio::test]
async fn missing_nodes_are_404() {
    let (api, log) = with_node().await;
    let want = recorded("nodes", "read-missing");
    let r = send(
        api.clone(),
        "POST",
        "/v1/node/00000000-0000-0000-0000-00000000ffff/eligibility",
        &body("eligible"),
    )
    .await;
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
    assert_eq!(r.headers()["x-nomad-index"], "1");
    assert_eq!(text(r).await, want["body"]["text"].as_str().unwrap());
    let r = send(
        api,
        "POST",
        &format!("/v1/node/{NODE}/eligibility"),
        &json!([1]),
    )
    .await;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    assert_eq!(log.reader().snapshot().index(), 1);
}

mod drain {
    use super::*;
    use ronin_server::commit::Applied;
    use ronin_server::log::LogError;
    use ronin_server::worker::BoxFuture;
    use ronin_state::StateReader;
    use ronin_structs::{Allocation, Job};

    fn uri(id: &str) -> String {
        format!("/v1/node/{id}/drain")
    }

    /// The node, with running allocations of the service job `web` on it.
    pub(super) async fn with_alloc() -> (Api, Arc<LocalLog>) {
        let (api, log) = with_node().await;
        let job = Job {
            id: "web".into(),
            name: "web".into(),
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
        let result = ronin_server::applier::PlanResult {
            committed: ronin_server::plan_request::PlanRequest {
                upsert: indexmap::IndexMap::from([(
                    NODE.to_owned(),
                    vec![
                        Allocation {
                            id: "a0".into(),
                            namespace: "default".into(),
                            job_id: "web".into(),
                            node_id: NODE.into(),
                            task_group: "g".into(),
                            desired_status: "run".into(),
                            client_status: "running".into(),
                            job: Some(Arc::new(job.clone())),
                            ..Default::default()
                        },
                        Allocation {
                            id: "a1".into(),
                            namespace: "default".into(),
                            job_id: "web".into(),
                            node_id: NODE.into(),
                            task_group: "g".into(),
                            desired_status: "run".into(),
                            client_status: "running".into(),
                            job: Some(Arc::new(job)),
                            ..Default::default()
                        },
                    ],
                )]),
                ..Default::default()
            },
            ..Default::default()
        };
        log.write(Write::Plan(
            ronin_server::applier::PlanQueue::default().ticket(),
            result,
        ))
        .await
        .unwrap();
        (api, log)
    }

    // req: API-002 (the recorded drain answers: setting writes no
    // evaluation; MarkEligible answers the next index and names the
    // evaluations of the jobs still on the node; plan Q74)
    #[tokio::test]
    async fn drain_answers_as_recorded() {
        let (api, log) = with_alloc().await;
        let want = recorded("node_drain", "drain");
        let r = send(
            api.clone(),
            "POST",
            &uri(NODE),
            &json!({"DrainSpec": {"Deadline": 5_000_000_000_i64, "IgnoreSystemJobs": false}, "Meta": {"why": "test"}}),
        )
        .await;
        assert_eq!(r.status(), StatusCode::OK);
        let index = r.headers()["x-nomad-index"].to_str().unwrap().to_owned();
        let answer = json_of(r).await;
        let keys = |v: &Value| v.as_object().unwrap().keys().cloned().collect::<Vec<_>>();
        assert_eq!(keys(&answer), keys(&want["body"]));
        assert_eq!(
            (&answer["EvalCreateIndex"], &answer["EvalIDs"]),
            (&json!(0), &Value::Null)
        );
        assert_eq!(answer["Index"].to_string(), index);
        assert_eq!(answer["NodeModifyIndex"], answer["Index"]);
        let node = log.reader().snapshot().node(NODE).unwrap().as_ref().clone();
        assert_eq!(
            (node.drain, node.scheduling_eligibility.as_str()),
            (true, "ineligible")
        );
        // Mark eligible with the allocation still on the node.
        let r = send(
            api.clone(),
            "PUT",
            &uri(NODE),
            &json!({"DrainSpec": null, "MarkEligible": true}),
        )
        .await;
        let answer = json_of(r).await;
        let index = answer["Index"].as_u64().unwrap();
        assert_eq!(answer["EvalCreateIndex"], index + 1);
        let ids = answer["EvalIDs"].as_array().unwrap().clone();
        assert_eq!(ids.len(), 1);
        let s = log.reader().snapshot();
        let e = s.eval(ids[0].as_str().unwrap()).unwrap();
        assert_eq!(
            (e.job_id.as_str(), e.triggered_by.as_str(), e.create_index),
            ("web", "node-update", index + 1)
        );
        let web = s.job("default", "web").unwrap();
        assert_eq!(
            (
                e.namespace.as_str(),
                e.priority,
                e.r#type.as_str(),
                e.job_modify_index,
                e.node_id.as_str(),
                e.node_modify_index,
                e.status.as_str(),
            ),
            (
                "default",
                50,
                "service",
                web.job_modify_index,
                NODE,
                index,
                "pending"
            )
        );
        assert_eq!(e.id, ids[0].as_str().unwrap());
        assert!(!e.id.is_empty(), "an evaluation has an ID");
        assert_eq!(s.node(NODE).unwrap().scheduling_eligibility, "eligible");
        // MarkEligible with a drain set is ignored: no evaluation either.
        let answer = json_of(
            send(
                api.clone(),
                "POST",
                &uri(NODE),
                &json!({"DrainSpec": {"Deadline": 0}, "MarkEligible": true}),
            )
            .await,
        )
        .await;
        assert_eq!(
            (&answer["EvalCreateIndex"], &answer["EvalIDs"]),
            (&json!(0), &Value::Null)
        );
        // Nothing was ever on the node: no evaluation, and no index of one.
        let (api, _log) = with_node().await;
        let path = format!("/v1/node/{NODE}/eligibility");
        send(api.clone(), "PUT", &path, &body("ineligible")).await;
        let answer =
            json_of(send(api, "POST", &uri(NODE), &json!({"MarkEligible": true})).await).await;
        assert_eq!(answer["EvalIDs"], Value::Null);
        assert_eq!(answer["EvalCreateIndex"], 0);
    }

    // req: API-002 (as recorded, `index` of `nodes.json`: without an evaluation each
    // route names the index after the node's if the state has an allocation of the node,
    // also one that has ended; a call that changes nothing of the eligibility has zeros,
    // and the eligibility route writes nothing then)
    #[tokio::test]
    async fn an_answer_without_evaluations_has_an_index() {
        for (ended, more) in [(true, 1), (false, 0)] {
            let (api, log) = if ended {
                with_alloc().await
            } else {
                with_node().await
            };
            if ended {
                let gone = Write::Deregister {
                    namespace: "default".into(),
                    job_id: "web".into(),
                    purge: true,
                    eval_id: "gone".into(),
                };
                log.write(gone).await.unwrap();
            }
            let ids = log.reader().snapshot().allocs_by_node(NODE).count();
            assert_eq!(ids > 0, ended);
            let route = format!("/v1/node/{NODE}/eligibility");
            let drain = format!("/v1/node/{NODE}/drain");
            let purge = format!("/v1/node/{NODE}/purge");
            let mark = json!({"MarkEligible": true});
            for (path, sent, writes, evaluates) in [
                (&route, body("ineligible"), true, false),
                (&route, body("ineligible"), false, false),
                (&route, body("eligible"), true, true),
                (&route, body("eligible"), false, false),
                (&drain, mark.clone(), true, false),
                (&route, body("ineligible"), true, false),
                (&drain, mark.clone(), true, true),
                (&purge, Value::Null, true, true),
            ] {
                let before = log.reader().snapshot().index();
                let answer = json_of(send(api.clone(), "PUT", path, &sent).await).await;
                let index = if writes { before + 1 } else { 0 };
                let made = if evaluates { (index + 1) * more } else { 0 };
                assert_eq!(answer["Index"], index, "{path} {sent}");
                assert_eq!(answer["EvalCreateIndex"], made, "{path} {sent}");
                assert_eq!(answer["EvalIDs"], Value::Null);
                let now = log.reader().snapshot().index();
                assert_eq!(now, before + u64::from(writes));
            }
        }
    }

    /// A log that refuses the evaluations of a node while `refuses`.
    #[derive(Debug)]
    pub(super) struct Refusing {
        log: Arc<LocalLog>,
        refuses: std::sync::atomic::AtomicBool,
    }

    impl Refusing {
        pub(super) fn over(api: &mut Api, log: &Arc<LocalLog>) -> Arc<Self> {
            let refusing = Arc::new(Self {
                log: Arc::clone(log),
                refuses: true.into(),
            });
            api.log = refusing.clone();
            refusing
        }

        pub(super) fn refuse(&self, refuses: bool) {
            self.refuses
                .store(refuses, std::sync::atomic::Ordering::Relaxed);
        }
    }

    impl Log for Refusing {
        fn write(&self, write: Write) -> BoxFuture<'_, Result<(u64, Applied), LogError>> {
            let refuses = self.refuses.load(std::sync::atomic::Ordering::Relaxed);
            if refuses && matches!(write, Write::Evaluations(_)) {
                return Box::pin(async { Err(LogError::NotLeader(String::new())) });
            }
            self.log.write(write)
        }

        fn reader(&self) -> StateReader {
            self.log.reader()
        }
    }

    // req: API-002, RFT-002 (the evaluations are a write of their own, as recorded: if
    // that one fails so does the call, and the same call again makes them, once)
    #[tokio::test]
    async fn a_repeated_call_makes_up_for_its_evaluations() {
        let route = format!("/v1/node/{NODE}/eligibility");
        for (path, sent) in [
            (&route, body("eligible")),
            (&uri(NODE), json!({"MarkEligible": true})),
        ] {
            let (mut api, log) = with_alloc().await;
            let refusing = Refusing::over(&mut api, &log);
            send(api.clone(), "PUT", &route, &body("ineligible")).await;
            let failed = send(api.clone(), "PUT", path, &sent).await;
            assert_eq!(failed.status(), StatusCode::INTERNAL_SERVER_ERROR);
            let node = || log.reader().snapshot().node(NODE).unwrap().clone();
            assert_eq!(node().scheduling_eligibility, "eligible");
            refusing.refuse(false);
            let answer = json_of(send(api.clone(), "PUT", path, &sent).await).await;
            assert_eq!(answer["Index"], node().modify_index);
            let s = log.reader().snapshot();
            assert_eq!(answer["EvalCreateIndex"], s.index());
            let made: Vec<_> = s
                .evals()
                .map(|e| (&*e.job_id, e.node_modify_index))
                .collect();
            assert_eq!(made, [("web", node().modify_index)]);
            let again = json_of(send(api.clone(), "PUT", path, &sent).await).await;
            assert_eq!(again["EvalIDs"], Value::Null);
            assert_eq!(again["EvalCreateIndex"], 0);
        }
    }

    // req: API-002, SCH-001 (as recorded, `node_eligibility`: both routes evaluate the
    // jobs on a node that is made eligible again, and each system job, also without an
    // allocation there; neither does for one that is eligible already)
    #[tokio::test]
    async fn an_eligible_node_gets_its_jobs_back() {
        let (api, log) = with_alloc().await;
        log.write(Write::Register {
            job: Box::new(Job {
                id: "sys".into(),
                name: "sys".into(),
                namespace: "default".into(),
                r#type: "system".into(),
                datacenters: Some(vec!["*".into()]),
                node_pool: "all".into(),
                ..Default::default()
            }),
            eval_id: None,
            submission: ronin_server::commit::Submission::Carried,
        })
        .await
        .unwrap();
        let route = format!("/v1/node/{NODE}/eligibility");
        for (path, sent, node_index) in [
            (&route, body("eligible"), false),
            (&uri(NODE), json!({"MarkEligible": true}), true),
        ] {
            send(api.clone(), "PUT", &route, &body("ineligible")).await;
            let answer = json_of(send(api.clone(), "PUT", path, &sent).await).await;
            let index = answer["Index"].as_u64().unwrap();
            assert_eq!(answer["EvalCreateIndex"], index + 1);
            assert_eq!(
                answer["NodeModifyIndex"],
                if node_index { index } else { 0 }
            );
            let s = log.reader().snapshot();
            let ids = answer["EvalIDs"].as_array().unwrap();
            let evals = ids.iter().map(|id| s.eval(id.as_str().unwrap()).unwrap());
            let jobs = evals.map(|e| (e.job_id.as_str(), e.node_modify_index));
            assert_eq!(jobs.collect::<Vec<_>>(), [("web", index), ("sys", index)]);
            let answer = json_of(send(api.clone(), "PUT", path, &sent).await).await;
            let none = (&answer["EvalCreateIndex"], &answer["EvalIDs"]);
            assert_eq!(none, (&json!(0), &Value::Null));
        }
    }

    // req: API-002 (a live allocation whose job is gone gets no evaluation,
    // as the drainer skips such jobs)
    #[tokio::test]
    async fn no_evaluation_for_a_gone_job() {
        let (api, log) = with_alloc().await;
        log.write(Write::Deregister {
            namespace: "default".into(),
            job_id: "web".into(),
            purge: true,
            eval_id: "gone".into(),
        })
        .await
        .unwrap();
        let answer =
            json_of(send(api, "POST", &uri(NODE), &json!({"MarkEligible": true})).await).await;
        assert_eq!(answer["EvalIDs"], Value::Null);
    }

    // req: API-003 (the recorded drain errors: a short ID, an unknown one,
    // a body that is not JSON (ronin's text); eligibility with a short ID;
    // GET is refused; plan Q78)
    #[tokio::test]
    async fn drain_errors() {
        let (api, _log) = with_node().await;
        for (path, step) in [
            (uri("nope"), "short-id"),
            (uri("00000000-0000-0000-0000-000000000000"), "unknown-id"),
            (
                "/v1/node/nope/eligibility".to_owned(),
                "eligibility-short-id",
            ),
        ] {
            let r = send(
                api.clone(),
                "POST",
                &path,
                &json!({"DrainSpec": null, "Eligibility": "eligible"}),
            )
            .await;
            assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR, "{step}");
            assert_eq!(
                text(r).await,
                recorded("node_drain", step)["body"]["raw"]
                    .as_str()
                    .unwrap(),
                "{step}"
            );
        }
        let r = common::post_raw(&api, &uri(NODE), "not json").await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
        let (halted, log) = with_node().await;
        log.halt("stopped");
        let r = send(halted, "POST", &uri(NODE), &json!({})).await;
        assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let r = send(api, "GET", &uri(NODE), &Value::Null).await;
        assert_eq!(r.status(), StatusCode::METHOD_NOT_ALLOWED);
    }
}

mod purge {
    use super::*;

    fn uri(id: &str) -> String {
        format!("/v1/node/{id}/purge")
    }

    // req: API-002 (the recorded purge answer: the node update shape, the
    // evaluations of the jobs that were on the node at the next index; the
    // node is then 404; plan Q77)
    #[tokio::test]
    async fn purge_answers_as_recorded() {
        let (api, log) = super::drain::with_alloc().await;
        let want = recorded("node_drain", "purge");
        let r = send(api.clone(), "PUT", &uri(NODE), &Value::Null).await;
        assert_eq!(r.status(), StatusCode::OK);
        let answer = json_of(r).await;
        let keys = |v: &Value| v.as_object().unwrap().keys().cloned().collect::<Vec<_>>();
        assert_eq!(keys(&answer), keys(&want["body"]));
        let index = answer["Index"].as_u64().unwrap();
        assert_eq!(answer["NodeModifyIndex"], index);
        assert_eq!(answer["EvalCreateIndex"], index + 1);
        let ids = answer["EvalIDs"].as_array().unwrap();
        assert_eq!(ids.len(), 1);
        let s = log.reader().snapshot();
        assert_eq!(s.eval(ids[0].as_str().unwrap()).unwrap().job_id, "web");
        for (k, v) in [
            ("Features", json!(0)),
            ("HeartbeatTTL", json!(0)),
            ("KnownLeader", json!(false)),
            ("NumNodes", json!(0)),
            ("SchedulingEligibility", json!("")),
            ("Servers", Value::Null),
            ("SignedIdentity", Value::Null),
        ] {
            assert_eq!(answer[k], v, "{k}");
        }
        assert!(s.node(NODE).is_none());
        let r = send(api, "GET", &format!("/v1/node/{NODE}"), &Value::Null).await;
        assert_eq!(r.status(), StatusCode::NOT_FOUND);
    }

    // req: API-003 (the recorded purge errors; POST purges too; GET is
    // refused; plan Q78)
    #[tokio::test]
    async fn purge_errors() {
        let (api, log) = with_node().await;
        for (path, step) in [
            (uri("nope"), "purge-short-id"),
            (uri("00000000-0000-0000-0000-000000000000"), "purge-unknown"),
        ] {
            let r = send(api.clone(), "POST", &path, &Value::Null).await;
            assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR, "{step}");
            assert_eq!(
                text(r).await,
                recorded("node_drain", step)["body"]["raw"]
                    .as_str()
                    .unwrap()
            );
        }
        let r = send(api.clone(), "GET", &uri(NODE), &Value::Null).await;
        assert_eq!(r.status(), StatusCode::METHOD_NOT_ALLOWED);
        let r = send(api, "POST", &uri(NODE), &Value::Null).await;
        assert_eq!(r.status(), StatusCode::OK);
        assert!(log.reader().snapshot().node(NODE).is_none());
    }

    // req: API-002, RFT-002 (the same for a purge, where the node is gone: what it owes
    // are the jobs whose allocations there nothing has replaced; after that it is an
    // unknown node, as recorded)
    #[tokio::test]
    async fn a_repeated_purge_makes_up_for_its_evaluations() {
        let (mut api, log) = super::drain::with_alloc().await;
        let refusing = super::drain::Refusing::over(&mut api, &log);
        let failed = send(api.clone(), "PUT", &uri(NODE), &Value::Null).await;
        assert_eq!(failed.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let purged = log.reader().snapshot().index();
        assert!(log.reader().snapshot().node(NODE).is_none());
        refusing.refuse(false);
        let answer = json_of(send(api.clone(), "PUT", &uri(NODE), &Value::Null).await).await;
        assert_eq!(answer["Index"], purged);
        assert_eq!(answer["EvalCreateIndex"], purged + 1);
        let s = log.reader().snapshot();
        let made: Vec<_> = s.evals().map(|e| (&*e.job_id, &*e.node_id)).collect();
        assert_eq!(made, [("web", NODE)]);
        let again = send(api, "PUT", &uri(NODE), &Value::Null).await;
        assert_eq!(again.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(text(again).await, "node not found");
    }

    /// Opens the held writes of a purge and waits for both: the node is
    /// gone, and its job has one evaluation for it.
    async fn purged_with_its_evaluation(log: &LocalLog, open: &tokio::sync::Semaphore) {
        assert!(log.reader().snapshot().node(NODE).is_some());
        let index = log.reader().snapshot().index();
        open.add_permits(1);
        let s = common::state_once(log, |s| s.index() == index + 2).await;
        assert_eq!(s.index(), index + 2);
        assert!(s.node(NODE).is_none());
        let evals = s.evals().filter(|e| e.triggered_by == "node-update");
        let jobs: Vec<_> = evals.map(|e| e.job_id.as_str()).collect();
        assert_eq!(jobs, ["web"]);
    }

    // req: API-003, RFT-002 (raft liveness Q4: a purge whose leader lost its
    // majority is the recorded 500; when its first write commits after all,
    // the second follows)
    #[tokio::test]
    async fn a_lost_node_purge_still_writes_its_evaluations() {
        let (mut api, log) = super::drain::with_alloc().await;
        let open = common::hold(&mut api, &log);
        api.cluster = std::sync::Arc::new(common::NoMajority);
        let r = common::soon(send(api, "PUT", &uri(NODE), &Value::Null)).await;
        assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(r.headers()["x-nomad-protocol"], "HTTP/1.1");
        assert_eq!(text(r).await, "leadership lost while committing log");
        purged_with_its_evaluation(&log, &open).await;
    }

    // req: API-003, RFT-002 (raft liveness Q4: a client that goes away while
    // its purge waits stops neither of its writes)
    #[tokio::test]
    async fn a_dropped_request_still_commits() {
        let (mut api, log) = super::drain::with_alloc().await;
        let open = common::hold(&mut api, &log);
        let path = uri(NODE);
        let answer = send(api, "PUT", &path, &Value::Null);
        let gone = tokio::time::timeout(std::time::Duration::from_millis(50), answer).await;
        assert!(gone.is_err(), "it waits");
        purged_with_its_evaluation(&log, &open).await;
    }
}
