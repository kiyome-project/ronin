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
    use ronin_http::Forwarder;
    use ronin_rpc::{ArchiveId, HttpRequest, HttpResponse};
    use ronin_server::worker::BoxFuture;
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
    // evaluation; MarkEligible names the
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
        assert_eq!(answer["EvalCreateIndex"], index);
        let ids = answer["EvalIDs"].as_array().unwrap().clone();
        assert_eq!(ids.len(), 1);
        let s = log.reader().snapshot();
        let e = s.eval(ids[0].as_str().unwrap()).unwrap();
        assert_eq!(
            (e.job_id.as_str(), e.triggered_by.as_str(), e.create_index),
            ("web", "node-update", index)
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

    // req: API-002 (as recorded, `mark-already` and `eligible-already`: a call that finds
    // the node eligible evaluates nothing, however often it comes, also if the node got its
    // allocations after its last write)
    #[tokio::test]
    async fn a_node_that_is_eligible_already_evaluates_nothing() {
        let route = format!("/v1/node/{NODE}/eligibility");
        for (path, sent, writes) in [
            (&route, body("eligible"), 0),
            (&uri(NODE), json!({"MarkEligible": true}), 1),
        ] {
            let (api, log) = with_alloc().await;
            // Its last write is after that of the job.
            let node = Node::clone(log.reader().snapshot().node(NODE).unwrap());
            log.write(Write::UpsertNode(Box::new(node))).await.unwrap();
            for made in [0, 1] {
                for _ in 0..3 {
                    let before = log.reader().snapshot().index();
                    let answer = json_of(send(api.clone(), "PUT", path, &sent).await).await;
                    assert_eq!(answer["EvalIDs"], Value::Null, "{path}");
                    assert_eq!(answer["EvalCreateIndex"], 0);
                    assert_eq!(answer["Index"], (before + 1) * writes);
                    let now = log.reader().snapshot();
                    assert_eq!((now.index(), now.evals().count()), (before + writes, made));
                }
                send(api.clone(), "PUT", &route, &body("ineligible")).await;
                let answer = json_of(send(api.clone(), "PUT", path, &sent).await).await;
                assert_eq!(answer["EvalIDs"].as_array().unwrap().len(), 1);
            }
        }
    }

    /// A forwarder of the leader, which says what `self` has of its lead.
    #[derive(Debug)]
    struct Leads(Result<u64, String>);

    impl Forwarder for Leads {
        fn leader(&self) -> Option<String> {
            None
        }
        fn forward(&self, _: HttpRequest) -> BoxFuture<'_, Result<HttpResponse, String>> {
            unreachable!()
        }
        fn restore(&self, _: ArchiveId) -> BoxFuture<'_, Result<u64, String>> {
            unreachable!()
        }
        fn index(&self) -> BoxFuture<'_, Result<u64, String>> {
            Box::pin(std::future::ready(self.0.clone()))
        }
    }

    // req: API-002, RFT-002 (that a node is eligible already, or has nothing to evaluate,
    // is said by a leader that a majority has confirmed: nothing is written that would
    // show it)
    #[tokio::test]
    async fn an_answer_without_a_write_needs_the_lead() {
        for (index, status) in [(Ok(1), 200), (Err("no majority".to_owned()), 500)] {
            let (mut api, log) = with_node().await;
            api.forwarder = Some(Arc::new(Leads(index)));
            for route in ["eligibility", "evaluate"] {
                let path = format!("/v1/node/{NODE}/{route}");
                let r = send(api.clone(), "PUT", &path, &body("eligible")).await;
                assert_eq!(r.status(), status, "{route}");
                if status == 500 {
                    assert_eq!(text(r).await, "no majority");
                }
            }
            assert_eq!(log.reader().snapshot().index(), 1);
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
            assert_eq!(answer["EvalCreateIndex"], index);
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

mod evaluate {
    use super::*;
    use ronin_server::commit::Submission;
    use ronin_structs::Job;

    fn uri(id: &str) -> String {
        format!("/v1/node/{id}/evaluate")
    }

    /// Registers the system job `id` for the datacenters `dc`, without an evaluation.
    async fn system(log: &LocalLog, id: &str, dc: &str) {
        let job = Job {
            id: id.into(),
            namespace: "default".into(),
            r#type: "system".into(),
            datacenters: Some(vec![dc.into()]),
            node_pool: "all".into(),
            ..Default::default()
        };
        log.write(Write::Register {
            job: Box::new(job),
            eval_id: None,
            submission: Submission::Carried,
        })
        .await
        .unwrap();
    }

    // req: API-002 (as recorded, `index` of `nodes.json`: the evaluations are the only
    // write, also if there are none but the state has an allocation of the node; without
    // either nothing is written, and all is 0)
    #[tokio::test]
    async fn evaluate_answers_as_recorded() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../fixtures/wire/rpc/nomad-2.0.7/nodes.json"
        );
        let all: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        for (round, method) in [
            ("no-job", "PUT"),
            ("service-stopped", "POST"),
            ("service-runs", "PUT"),
            ("system-refuses", "PUT"),
        ] {
            let want = &all["runs"]["index"][round]["evaluate"]["answers"]["evaluate"];
            let (api, log) = if round.starts_with("service") {
                super::drain::with_alloc().await
            } else {
                with_node().await
            };
            if round == "service-stopped" {
                let stop = Write::Deregister {
                    namespace: "default".into(),
                    job_id: "web".into(),
                    purge: true,
                    eval_id: "gone".into(),
                };
                log.write(stop).await.unwrap();
            }
            if round == "system-refuses" {
                system(&log, "sys", "*").await;
            }
            let before = log.reader().snapshot();
            let r = send(api, method, &uri(NODE), &Value::Null).await;
            assert_eq!(r.status(), StatusCode::OK, "{round}");
            let index = if want["Index"] == "new" {
                before.index() + 1
            } else {
                0
            };
            assert_eq!(r.headers()["x-nomad-index"], index.to_string().as_str());
            let answer = json_of(r).await;
            let keys = |v: &Value| v.as_object().unwrap().keys().cloned().collect::<Vec<_>>();
            assert_eq!(
                keys(&answer),
                keys(&recorded("node_drain", "purge")["body"])
            );
            assert_eq!(answer["Index"], index, "{round}");
            assert_eq!(answer["EvalCreateIndex"], index, "{round}");
            assert_eq!(answer["NodeModifyIndex"], want["NodeModifyIndex"]);
            assert_eq!(answer["HeartbeatTTL"], 0);
            let ids = answer["EvalIDs"].as_array();
            assert_eq!(json!(ids.map(Vec::len)), want["EvalIDs"], "{round}");
            let s = log.reader().snapshot();
            assert_eq!(s.index(), before.index().max(index), "{round}");
            let node = s.node(NODE).unwrap();
            assert_eq!(node, before.node(NODE).unwrap(), "{round}");
            for id in ids.into_iter().flatten() {
                let e = s.eval(id.as_str().unwrap()).unwrap();
                assert_eq!((&*e.triggered_by, &*e.node_id), ("node-update", NODE));
                assert_eq!(e.create_index, index);
                assert_eq!(e.node_modify_index, node.modify_index);
                assert!(e.create_time > 0 && e.create_time == e.modify_time);
            }
        }
    }

    // req: API-002, SCH-001 (ronin's own: of a node that is `down` also the system job is
    // evaluated that has an allocation there and does not take it any more)
    #[tokio::test]
    async fn a_node_that_is_down_is_evaluated_as_one() {
        for (status, evals) in [("ready", 0), ("down", 1)] {
            let (api, log) = super::drain::with_alloc().await;
            system(&log, "web", "elsewhere").await;
            let node = Node {
                status: status.into(),
                ..Node::clone(log.reader().snapshot().node(NODE).unwrap())
            };
            log.write(Write::UpsertNode(Box::new(node))).await.unwrap();
            let answer = json_of(send(api, "PUT", &uri(NODE), &Value::Null).await).await;
            let ids = answer["EvalIDs"].as_array().map_or(0, Vec::len);
            assert_eq!(ids, evals, "{status}");
        }
    }

    // req: API-003 (a short ID, an unknown one and a log that takes nothing, as with the
    // other writes of a node; GET is refused)
    #[tokio::test]
    async fn evaluate_errors() {
        let (api, log) = super::drain::with_alloc().await;
        for (path, step) in [
            (uri("nope"), "purge-short-id"),
            (uri("00000000-0000-0000-0000-000000000000"), "purge-unknown"),
        ] {
            let r = send(api.clone(), "PUT", &path, &Value::Null).await;
            assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR, "{step}");
            let want = recorded("node_drain", step);
            assert_eq!(text(r).await, want["body"]["raw"].as_str().unwrap());
        }
        let r = send(api.clone(), "GET", &uri(NODE), &Value::Null).await;
        assert_eq!(r.status(), StatusCode::METHOD_NOT_ALLOWED);
        log.halt("stopped");
        let r = send(api, "PUT", &uri(NODE), &Value::Null).await;
        assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }
}

mod purge {
    use super::*;

    fn uri(id: &str) -> String {
        format!("/v1/node/{id}/purge")
    }

    // req: API-002 (the recorded purge answer: the node update shape, the
    // evaluations of the jobs that were on the node, at ronin of the same write; the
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
        assert_eq!(answer["EvalCreateIndex"], index);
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

    // req: API-003 (a node that was purged is an unknown one, as recorded: a second purge
    // evaluates nothing)
    #[tokio::test]
    async fn a_second_purge_finds_no_node() {
        let (api, log) = super::drain::with_alloc().await;
        send(api.clone(), "PUT", &uri(NODE), &Value::Null).await;
        let index = log.reader().snapshot().index();
        let again = send(api, "PUT", &uri(NODE), &Value::Null).await;
        assert_eq!(again.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(text(again).await, "node not found");
        assert_eq!(log.reader().snapshot().index(), index);
    }

    /// Opens the held write of a purge and waits for it: the node is
    /// gone, and its job has one evaluation for it.
    async fn purged_with_its_evaluation(log: &LocalLog, open: &tokio::sync::Semaphore) {
        assert!(log.reader().snapshot().node(NODE).is_some());
        let index = log.reader().snapshot().index();
        open.add_permits(1);
        let s = common::state_once(log, |s| s.index() == index + 1).await;
        assert_eq!(s.index(), index + 1);
        assert!(s.node(NODE).is_none());
        let evals = s.evals().filter(|e| e.triggered_by == "node-update");
        let jobs: Vec<_> = evals.map(|e| e.job_id.as_str()).collect();
        assert_eq!(jobs, ["web"]);
    }

    // req: API-003, RFT-002 (raft liveness Q4: a purge whose leader lost its
    // majority is the recorded 500; when its write commits after all,
    // its evaluation is there too)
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
    // its purge waits does not stop it)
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
