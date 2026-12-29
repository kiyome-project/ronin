//! `POST`/`PUT /v1/job/:job_id/plan` (SCH-006, API-002…004; recorded
//! scenario `jobs.toml`, steps `register` and `plan-scale-up`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::response::Response;
use http_body_util::BodyExt;
use indexmap::IndexMap;
use kiyome_testkit::{FakeClock, SeededRng};
use ronin_http::jobs::{ERR_BAD_BODY, PLAN_ID_MISMATCH, PLAN_NO_JOB};
use ronin_http::{Api, router};
use ronin_jobspec::canonical::canonicalize;
use ronin_state::StateStore;
use ronin_structs::{
    Allocation, DriverInfo, Node, NodeCpuResources, NodeDiskResources, NodeMemoryResources,
    NodeResources,
};
use serde_json::{Value, json};
use tower::ServiceExt;

fn fixtures(path: &str) -> String {
    std::fs::read_to_string(format!(
        "{}/../../fixtures/api/{path}",
        env!("CARGO_MANIFEST_DIR")
    ))
    .unwrap()
}

fn scenario() -> toml::Value {
    toml::from_str(&fixtures("scenarios/jobs.toml")).unwrap()
}

/// The request body of the scenario step `name`.
fn request_body(name: &str) -> String {
    scenario()["step"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"].as_str() == Some(name))
        .unwrap()["body"]
        .as_str()
        .unwrap()
        .to_owned()
}

/// The recorded response of the step `name`.
fn recorded(name: &str) -> Value {
    let all: Value = serde_json::from_str(&fixtures("recorded/jobs.json")).unwrap();
    all["steps"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == name)
        .unwrap()["response"]
        .clone()
}

fn node() -> Node {
    Node {
        id: "n1".into(),
        name: "n1".into(),
        status: "ready".into(),
        scheduling_eligibility: "eligible".into(),
        node_pool: "default".into(),
        datacenter: "dc1".into(),
        drivers: Some(IndexMap::from([(
            "raw_exec".to_string(),
            Some(DriverInfo {
                detected: true,
                healthy: true,
                ..Default::default()
            }),
        )])),
        node_resources: Some(Box::new(NodeResources {
            cpu: NodeCpuResources {
                cpu_shares: 4000,
                ..Default::default()
            },
            memory: NodeMemoryResources { memory_mb: 4096 },
            disk: NodeDiskResources { disk_mb: 4096 },
            ..Default::default()
        })),
        ..Default::default()
    }
}

/// The state after the scenario's `register` step: the canonicalized job
/// and its one running allocation.
fn api() -> (Api, StateStore) {
    let raw: Value = serde_json::from_str(&request_body("register")).unwrap();
    let mut job = canonicalize(&raw["Job"], "global").unwrap();
    job.create_index = 4;
    job.modify_index = 5;
    job.job_modify_index = 4;
    job.status = "running".into();
    let mut store = StateStore::new();
    let mut txn = store.txn(9).unwrap();
    txn.upsert_node(node());
    txn.upsert_alloc(Allocation {
        id: "a0".into(),
        name: "fixture-jobs.g[0]".into(),
        namespace: "default".into(),
        job_id: "fixture-jobs".into(),
        task_group: "g".into(),
        node_id: "n1".into(),
        desired_status: "run".into(),
        client_status: "running".into(),
        job: Some(Arc::new(job.clone())),
        create_index: 6,
        ..Default::default()
    });
    txn.upsert_job(job);
    txn.commit();
    let api = Api {
        log: Arc::new(ReadOnlyLog(store.reader())),
        region: "global".into(),
        clock: Arc::new(FakeClock::new(jiff::Timestamp::UNIX_EPOCH)),
        rng: Arc::new(SeededRng::new(1)),
        ids: Arc::new(kiyome_testkit::SeqIdGen::default()),
        cluster: Arc::new(ronin_http::StaticCluster::default()),
        leader: None,
        agent: std::sync::Arc::default(),
        schedulers: Arc::new(ronin_http::NoSchedulers),
        membership: Arc::new(ronin_http::SelfOnly::new(
            &ronin_http::AgentInfo::default(),
            "global",
        )),
        forwarder: None,
        control: None,
        job_max_count: ronin_http::JOB_MAX_COUNT,
        dispatching: ronin_http::Dispatching::default(),
        answers: ronin_http::answers::Answers::default(),
    };
    (api, store)
}

async fn send(api: Api, method: &str, uri: &str, body: &str) -> Response {
    router(api)
        .oneshot(
            Request::builder()
                .method(method)
                .uri(uri)
                .body(Body::from(body.to_owned()))
                .unwrap(),
        )
        .await
        .unwrap()
}

async fn body_text(r: Response) -> String {
    String::from_utf8(r.into_body().collect().await.unwrap().to_bytes().to_vec()).unwrap()
}

fn header(r: &Response, name: &str) -> Option<String> {
    r.headers()
        .get(name)
        .map(|v| v.to_str().unwrap().to_owned())
}

/// `v` with every value under one of the scenario's `index_keys` replaced
/// by `"<index>"`.
fn without_indexes(v: &mut Value, keys: &[String]) {
    match v {
        Value::Object(m) => {
            for (k, x) in m.iter_mut() {
                if keys.contains(k) {
                    *x = json!("<index>");
                } else {
                    without_indexes(x, keys);
                }
            }
        }
        Value::Array(a) => a.iter_mut().for_each(|x| without_indexes(x, keys)),
        _ => {}
    }
}

fn index_keys() -> Vec<String> {
    scenario()["normalize"]["index_keys"]
        .as_array()
        .unwrap()
        .iter()
        .map(|k| k.as_str().unwrap().to_owned())
        .collect()
}

const PLAN: &str = "/v1/job/fixture-jobs/plan";

// req: SCH-006 (the recorded plan, body and headers)
#[tokio::test]
async fn the_recorded_plan() {
    let (api, store) = api();
    let r = send(api, "POST", PLAN, &request_body("plan-scale-up")).await;
    let want = recorded("plan-scale-up");
    assert_eq!(
        u64::from(r.status().as_u16()),
        want["status"].as_u64().unwrap()
    );
    assert_eq!(
        header(&r, "content-type").as_deref(),
        want["headers"]["content-type"].as_str()
    );
    assert_eq!(header(&r, "x-nomad-knownleader"), None);
    let index = header(&r, "x-nomad-index").unwrap();
    // The job's `JobModifyIndex`, and 0 for a job that does not exist (recorded
    // `cli-job-writes`, `plan-new`).
    assert_eq!(index, "4");
    let new = request_body("plan-scale-up").replace("\"fixture-jobs\"", "\"new\"");
    let new = send(self::api().0, "POST", "/v1/job/new/plan", &new).await;
    assert_eq!(header(&new, "x-nomad-index").as_deref(), Some("0"));
    let mut got: Value = serde_json::from_str(&body_text(r).await).unwrap();
    assert_eq!(got["Index"].to_string(), index);
    let mut want_body = want["body"].clone();
    let keys = index_keys();
    without_indexes(&mut got, &keys);
    without_indexes(&mut want_body, &keys);
    assert_eq!(got, want_body);
    // Planning writes nothing.
    assert_eq!(store.reader().snapshot().index(), 9);
}

// req: API-001 (PUT is served as POST)
#[tokio::test]
async fn put_is_the_same_as_post() {
    let body = request_body("plan-scale-up");
    let post = body_text(send(api().0, "POST", PLAN, &body).await).await;
    let put = body_text(send(api().0, "PUT", PLAN, &body).await).await;
    assert_eq!(post, put);
}

// req: SCH-006 (the diff only when asked for)
#[tokio::test]
async fn no_diff_unless_asked() {
    let mut body: Value = serde_json::from_str(&request_body("plan-scale-up")).unwrap();
    body["Diff"] = json!(false);
    let r = send(api().0, "POST", PLAN, &body.to_string()).await;
    assert_eq!(r.status(), StatusCode::OK);
    let got: Value = serde_json::from_str(&body_text(r).await).unwrap();
    assert_eq!(got["Diff"], Value::Null);
    assert_eq!(got["Annotations"]["DesiredTGUpdates"]["g"]["Place"], 1);
}

// req: API-003 (validation errors: 500 multierror, no index headers)
#[tokio::test]
async fn an_invalid_job_is_a_500() {
    let body = r#"{"Job": {"ID": "fixture-jobs", "Type": "service", "TaskGroups": []}}"#;
    let r = send(api().0, "POST", PLAN, body).await;
    let want = recorded("register-invalid");
    assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        header(&r, "content-type").as_deref(),
        want["headers"]["content-type"].as_str()
    );
    assert_eq!(header(&r, "x-nomad-index"), None);
    assert_eq!(body_text(r).await, want["body"]["text"].as_str().unwrap());
}

// req: API-003 (the job in the path and in the body must agree)
#[tokio::test]
async fn the_path_and_the_body_must_agree() {
    let r = send(
        api().0,
        "POST",
        "/v1/job/other/plan",
        &request_body("plan-scale-up"),
    )
    .await;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    assert_eq!(body_text(r).await, PLAN_ID_MISMATCH);
}

// req: API-003 (a body without a job)
#[tokio::test]
async fn a_body_without_a_job_is_a_400() {
    for body in ["{}", r#"{"Job": null, "Diff": true}"#] {
        let r = send(api().0, "POST", PLAN, body).await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(body_text(r).await, PLAN_NO_JOB);
    }
}

// req: API-003 (a body that is no JSON, or no job)
#[tokio::test]
async fn garbage_is_a_400() {
    for body in [
        "not json",
        r#"{"Job": {"TaskGroups": 5}}"#,
        r#"{"Job": "fixture-jobs"}"#,
        r#"{"Diff": "yes", "Job": {}}"#,
    ] {
        let r = send(api().0, "POST", PLAN, body).await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(body_text(r).await, ERR_BAD_BODY);
    }
}

// req: API-004 (the namespace query parameter)
#[tokio::test]
async fn the_namespace_comes_from_the_query() {
    let r = send(
        api().0,
        "POST",
        &format!("{PLAN}?namespace=other"),
        &request_body("plan-scale-up"),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
    let got: Value = serde_json::from_str(&body_text(r).await).unwrap();
    assert_eq!(got["Diff"]["Type"], "Added");
    assert_eq!(got["JobModifyIndex"], 0);
    // An explicit query wins over the job's own namespace (plan Q84,
    // recorded `register-query-wins`); without the query the body counts.
    let mut body: Value = serde_json::from_str(&request_body("plan-scale-up")).unwrap();
    body["Job"]["Namespace"] = json!("default");
    for (uri, want) in [
        (format!("{PLAN}?namespace=other"), "Added"),
        (PLAN.to_owned(), "Edited"),
    ] {
        let r = send(api().0, "POST", &uri, &body.to_string()).await;
        let got: Value = serde_json::from_str(&body_text(r).await).unwrap();
        assert_eq!(got["Diff"]["Type"], want, "{uri}");
    }
}

// req: API-003 (a job type no scheduler runs is invalid)
#[tokio::test]
async fn an_unknown_type_is_a_500() {
    let mut body: Value = serde_json::from_str(&request_body("plan-scale-up")).unwrap();
    body["Job"]["Type"] = json!("cron");
    let r = send(api().0, "POST", PLAN, &body.to_string()).await;
    assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        body_text(r).await,
        "1 error occurred:\n\t* Invalid job type: \"cron\"\n\n"
    );
}

// req: API-003 (a plan of more steps than an evaluation may take is refused)
#[tokio::test]
async fn a_plan_of_too_much_work_is_a_400() {
    let (api, mut store) = api();
    let mut n = node();
    n.attributes
        .get_or_insert_default()
        .insert("long".into(), "x".repeat(1 << 20));
    let mut txn = store.txn(10).unwrap();
    txn.upsert_node(n);
    txn.commit();
    let mut body: Value = serde_json::from_str(&request_body("plan-scale-up")).unwrap();
    body["Job"]["Constraints"] =
        json!([{"LTarget": "${attr.long}", "Operand": "regexp", "RTarget": r"\p{L}{3}"}]);
    let r = send(api, "POST", PLAN, &body.to_string()).await;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        body_text(r).await,
        "evaluation takes more than 500000000 steps"
    );
}

// req: API-003 (a namespace that is no string is a malformed job)
#[tokio::test]
async fn a_namespace_that_is_no_string_is_a_400() {
    let mut body: Value = serde_json::from_str(&request_body("plan-scale-up")).unwrap();
    body["Job"]["Namespace"] = json!(5);
    let r = send(api().0, "POST", PLAN, &body.to_string()).await;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    assert_eq!(body_text(r).await, ERR_BAD_BODY);
}

// req: API-004 (the wildcard namespace names no namespace to plan in)
#[tokio::test]
async fn the_wildcard_namespace_plans_in_the_default_one() {
    let r = send(
        api().0,
        "POST",
        &format!("{PLAN}?namespace=*"),
        &request_body("plan-scale-up"),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
    let got: Value = serde_json::from_str(&body_text(r).await).unwrap();
    assert_eq!(got["Diff"]["Type"], "Edited", "the stored job in default");
}

// req: API-004 (an empty namespace parameter is the default namespace)
#[tokio::test]
async fn an_empty_namespace_plans_in_the_default_one() {
    let r = send(
        api().0,
        "POST",
        &format!("{PLAN}?namespace="),
        &request_body("plan-scale-up"),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
    let got: Value = serde_json::from_str(&body_text(r).await).unwrap();
    assert_eq!(got["Diff"]["Type"], "Edited", "the stored job in default");
}

/// A log over a store the test writes itself.
#[derive(Debug)]
struct ReadOnlyLog(ronin_state::StateReader);

impl ronin_server::log::Log for ReadOnlyLog {
    fn write(
        &self,
        _: ronin_server::commit::Write,
    ) -> ronin_server::worker::BoxFuture<
        '_,
        Result<(u64, ronin_server::commit::Applied), ronin_server::log::LogError>,
    > {
        Box::pin(async { Err(ronin_server::log::LogError::Halted("read-only".into())) })
    }

    fn reader(&self) -> ronin_state::StateReader {
        self.0.clone()
    }
}
