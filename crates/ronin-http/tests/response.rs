//! Responses of the `/v1` API (API-002, API-004; `docs/protocol/http-api.md`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use axum::Router;
use axum::body::Body;
use axum::extract::Query;
use axum::http::{Request, StatusCode};
use axum::response::Response;
use axum::routing::get;
use http_body_util::BodyExt;
use ronin_http::response::{ApiError, Scope, json_read, json_write};
use ronin_jobspec::validate::{Problem, multierror_texts};
use serde_json::json;
use tower::ServiceExt;

async fn text(r: Response) -> String {
    let bytes = r.into_body().collect().await.unwrap().to_bytes();
    String::from_utf8(bytes.to_vec()).unwrap()
}

fn header<'a>(r: &'a Response, name: &str) -> Option<&'a str> {
    r.headers().get(name).map(|v| v.to_str().unwrap())
}

// req: API-004 (writes carry X-Nomad-Index, no leader header)
#[tokio::test]
async fn a_write_carries_its_index() {
    let r = json_write(7, &json!({"A": 1}));
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(header(&r, "content-type"), Some("application/json"));
    assert_eq!(header(&r, "x-nomad-index"), Some("7"));
    assert_eq!(header(&r, "x-nomad-knownleader"), None);
    assert_eq!(text(r).await, r#"{"A":1}"#);
}

// req: API-004 (reads carry X-Nomad-Index and X-Nomad-KnownLeader)
#[tokio::test]
async fn a_read_carries_the_leader_header() {
    let r = json_read(&common::api(&ronin_state::StateStore::new()), 3, &json!([])).unwrap();
    assert_eq!(header(&r, "x-nomad-index"), Some("3"));
    assert_eq!(header(&r, "x-nomad-knownleader"), Some("true"));
    assert_eq!(header(&r, "content-type"), Some("application/json"));
}

// req: API-003 (404 is plain text and keeps the index headers)
#[tokio::test]
async fn not_found_is_plain_text_with_headers() {
    let r = axum::response::IntoResponse::into_response(ApiError::NotFound {
        what: "job",
        index: 5,
        known_leader: true,
    });
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        header(&r, "content-type"),
        Some("text/plain; charset=utf-8")
    );
    assert_eq!(header(&r, "x-nomad-index"), Some("5"));
    assert_eq!(header(&r, "x-nomad-knownleader"), Some("true"));
    assert_eq!(text(r).await, "job not found");
}

// req: API-003 (validation errors are a 500 with Go's multierror text)
#[tokio::test]
async fn validation_errors_are_a_500_multierror() {
    let r = axum::response::IntoResponse::into_response(ApiError::Invalid(vec![Problem::Text(
        "Missing job task groups".into(),
    )]));
    assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        header(&r, "content-type"),
        Some("text/plain; charset=utf-8")
    );
    assert_eq!(header(&r, "x-nomad-index"), None);
    assert_eq!(header(&r, "x-nomad-knownleader"), None);
    assert_eq!(
        text(r).await,
        "1 error occurred:\n\t* Missing job task groups\n\n"
    );
}

// req: API-003 (several validation errors)
#[test]
fn two_errors_use_the_plural() {
    assert_eq!(
        multierror_texts(&["a".into(), "b".into()]),
        "2 errors occurred:\n\t* a\n\t* b\n\n"
    );
}

// req: API-003 (malformed requests are a 400)
#[tokio::test]
async fn bad_requests_are_400() {
    let r = axum::response::IntoResponse::into_response(ApiError::BadRequest("nope".into()));
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        header(&r, "content-type"),
        Some("text/plain; charset=utf-8")
    );
    assert_eq!(header(&r, "x-nomad-index"), None);
    assert_eq!(text(r).await, "nope");
}

async fn scope_of(uri: &str) -> String {
    let app = Router::new().route(
        "/s",
        get(|Query(s): Query<Scope>| async move { format!("{:?}|{}", s.region, s.namespace) }),
    );
    let r = app
        .oneshot(Request::get(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    text(r).await
}

// req: API-004 (region and namespace query parameters)
#[tokio::test]
async fn scope_defaults_to_the_default_namespace() {
    assert_eq!(scope_of("/s").await, "None|default");
    assert_eq!(
        scope_of("/s?namespace=apps&region=eu&pretty=1").await,
        "Some(\"eu\")|apps"
    );
}

// req: API-001 (a route the API does not have is a 404)
#[tokio::test]
async fn unknown_routes_are_404() {
    use std::sync::Arc;
    let store = ronin_state::StateStore::new();
    let api = ronin_http::Api {
        log: Arc::new(ReadOnlyLog(store.reader())),
        region: "global".into(),
        clock: Arc::new(kiyome_testkit::FakeClock::new(jiff::Timestamp::UNIX_EPOCH)),
        rng: Arc::new(kiyome_testkit::SeededRng::new(1)),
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
    let r = ronin_http::router(api)
        .oneshot(Request::get("/v1/nothing").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
}

// req: API-003 (a job type no scheduler runs fails validation)
#[tokio::test]
async fn an_unsupported_type_is_invalid() {
    let e = ApiError::from(ronin_scheduler::generic::Unsupported::JobType(
        "cron".into(),
    ));
    assert_eq!(
        e,
        ApiError::Invalid(vec![Problem::Text("Invalid job type: \"cron\"".into())])
    );
}

fn is_error<E: std::error::Error>(_: &E) {}

// req: API-003 (API errors are errors with their answer's text)
#[test]
fn errors_display_their_text() {
    let bad = ApiError::BadRequest("nope".into());
    is_error(&bad);
    assert_eq!(bad.to_string(), "nope");
    assert_eq!(
        ApiError::NotFound {
            what: "job",
            index: 1,
            known_leader: true
        }
        .to_string(),
        "job not found"
    );
    assert_eq!(
        ApiError::Invalid(vec![Problem::Text("a".into())]).to_string(),
        "1 error occurred:\n\t* a\n\n"
    );
    // Nested items print their own frame (recorded `validation`
    // `count-negative`).
    let nested = Problem::Group {
        name: "grp".into(),
        problems: vec![Problem::Text("Task group count can't be negative".into())],
    };
    assert_eq!(
        ApiError::Invalid(vec![nested]).to_string(),
        "1 error occurred:\n\t* Task group grp validation failed: 1 error occurred:\n\t* Task group count can't be negative\n\n\n\n"
    );
}

// req: API-003 (work that fails off the runtime is a 500)
#[tokio::test]
async fn a_failed_task_is_a_500() {
    let failed = tokio::task::spawn_blocking(|| panic!("boom"))
        .await
        .unwrap_err();
    let r = axum::response::IntoResponse::into_response(ApiError::from(failed));
    assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        header(&r, "content-type"),
        Some("text/plain; charset=utf-8")
    );
    assert_eq!(text(r).await, ronin_http::response::ERR_INTERNAL);
}

// req: API-003 (a write without a leader is the 500 `No cluster leader`)
#[tokio::test]
async fn a_write_without_a_leader_is_a_500() {
    use std::sync::Arc;
    let store = ronin_state::StateStore::new();
    let api = ronin_http::Api {
        log: Arc::new(LeaderlessLog(store.reader())),
        region: "global".into(),
        clock: Arc::new(kiyome_testkit::FakeClock::new(jiff::Timestamp::UNIX_EPOCH)),
        rng: Arc::new(kiyome_testkit::SeededRng::new(1)),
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
    let r = ronin_http::router(api)
        .oneshot(
            Request::put("/v1/system/reconcile/summaries")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(text(r).await, ronin_http::job_routes::ERR_NO_LEADER);
}

/// A log on a server that does not lead.
#[derive(Debug)]
struct LeaderlessLog(ronin_state::StateReader);

impl ronin_server::log::Log for LeaderlessLog {
    fn write(
        &self,
        _: ronin_server::commit::Write,
    ) -> ronin_server::worker::BoxFuture<
        '_,
        Result<(u64, ronin_server::commit::Applied), ronin_server::log::LogError>,
    > {
        Box::pin(async { Err(ronin_server::log::LogError::NotLeader(String::new())) })
    }

    fn reader(&self) -> ronin_state::StateReader {
        self.0.clone()
    }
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
