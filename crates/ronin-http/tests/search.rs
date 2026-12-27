//! Prefix and fuzzy search, `PUT|POST /v1/search` and `/v1/search/fuzzy`
//! (API-001…004; public search API docs
//! <https://developer.hashicorp.com/nomad/api-docs/search>; recorded
//! `search.toml`; jobs HTTP API plan Q138–Q141).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::body::Body;
use axum::http::Request;
use axum::http::StatusCode;
use axum::http::header::CONTENT_TYPE;
use axum::response::Response;
use common::{api, concrete, index_of, json_of, recording, send_raw, text};
use ronin_http::{Api, router};
use ronin_state::{StateReader, StateStore, Txn};
use ronin_structs::go::Opaque;
use ronin_structs::variable::Variable;
use ronin_structs::{Deployment, Evaluation, Job, Namespace, NodePool, Service, Task, TaskGroup};
use serde_json::{Value, json};
use tower::ServiceExt as _;

/// The UUID a recording's `<uuid:N>` stands for ([`common::concrete`]).
fn uuid(n: u64) -> String {
    format!("{n:08x}-0000-0000-0000-000000000000")
}

fn job(namespace: &str, id: &str) -> Job {
    Job {
        id: id.into(),
        name: id.into(),
        namespace: namespace.into(),
        ..Default::default()
    }
}

/// A job of the recorded shape: one group with one task that runs
/// `command`, the task's services named `services`.
fn task_job(
    namespace: &str,
    id: &str,
    group: &str,
    task: &str,
    command: &str,
    services: &[&str],
) -> Job {
    Job {
        task_groups: Some(vec![TaskGroup {
            name: group.into(),
            tasks: Some(vec![Task {
                name: task.into(),
                config: Some(
                    [("command".to_owned(), Opaque::str(command))]
                        .into_iter()
                        .collect(),
                ),
                services: Some(
                    services
                        .iter()
                        .map(|s| Service {
                            name: (*s).into(),
                            ..Default::default()
                        })
                        .collect(),
                ),
                ..Default::default()
            }]),
            ..Default::default()
        }]),
        ..job(namespace, id)
    }
}

/// A recorded job as `search.toml` writes it: `alpha` and `alpine` run
/// `/bin/sleep` in `web-grp`/`server-task`, `runner` runs `/bin/sleep` in
/// `g`/`t` with the service `svc-runner`, every other job `/bin/true` in
/// `g`/`t`.
fn recorded_job(namespace: &str, id: &str) -> Job {
    match id {
        "alpha" | "alpine" => task_job(namespace, id, "web-grp", "server-task", "/bin/sleep", &[]),
        "runner" => task_job(namespace, id, "g", "t", "/bin/sleep", &["svc-runner"]),
        _ => task_job(namespace, id, "g", "t", "/bin/true", &[]),
    }
}

fn eval(namespace: &str, id: &str, job: &str) -> Evaluation {
    Evaluation {
        id: id.into(),
        namespace: namespace.into(),
        job_id: job.into(),
        ..Default::default()
    }
}

fn deployment(namespace: &str, id: &str) -> Deployment {
    Deployment {
        id: id.into(),
        namespace: namespace.into(),
        ..Default::default()
    }
}

fn variable(namespace: &str, path: &str) -> Variable {
    Variable {
        namespace: namespace.into(),
        path: path.into(),
        ..Default::default()
    }
}

/// Writes `write` into `store` as the transaction at `index`.
fn at(store: &mut StateStore, index: u64, write: impl FnOnce(&mut Txn<'_>)) {
    let mut txn = store.txn(index).unwrap();
    write(&mut txn);
    txn.commit();
}

/// The jobs of `default` before the limits section, in ID order (`alpaca`
/// is in `apps`).
const EARLY_JOBS: [&str; 8] = [
    "ab", "abxxx", "abz", "alpha", "alpine", "beta", "runner", "xab",
];

/// The `t01`–`t25` jobs of the limits section.
fn t_jobs() -> Vec<String> {
    (1..=25).map(|n| format!("t{n:02}")).collect()
}

/// The recorded scenario's state after its writes (section 1), each table
/// at the index the recording answers for it: node pools 1, namespaces 2,
/// the deployment (`<uuid:11>`) 12, jobs 20, evaluations 21 (`runner`'s is
/// `<uuid:9>`), the variable 22.
fn early_store() -> StateStore {
    let mut store = StateStore::new();
    at(&mut store, 1, |t| {
        for name in ["all", "default", "empty"] {
            t.upsert_node_pool(NodePool {
                name: name.into(),
                ..Default::default()
            });
        }
    });
    at(&mut store, 2, |t| {
        for name in ["default", "apps"] {
            t.upsert_namespace(Namespace {
                name: name.into(),
                ..Default::default()
            });
        }
    });
    at(&mut store, 12, |t| {
        t.upsert_deployment(deployment("default", &uuid(11)));
    });
    at(&mut store, 20, |t| {
        for id in EARLY_JOBS {
            t.upsert_job(recorded_job("default", id));
        }
        t.upsert_job(recorded_job("apps", "alpaca"));
    });
    at(&mut store, 21, |t| {
        for (n, id) in (100..).zip(EARLY_JOBS) {
            let eval_id = if id == "runner" { uuid(9) } else { uuid(n) };
            t.upsert_eval(eval("default", &eval_id, id));
        }
        t.upsert_eval(eval("apps", &uuid(99), "alpaca"));
    });
    at(&mut store, 22, |t| {
        t.upsert_variable(variable("default", "app/db"));
    });
    store
}

/// [`early_store`] after the limits section's writes: the jobs
/// `t01`–`t25` at 71 and their evaluations at 72.
fn late_store() -> StateStore {
    let mut store = early_store();
    at(&mut store, 71, |t| {
        for id in t_jobs() {
            t.upsert_job(recorded_job("default", &id));
        }
    });
    at(&mut store, 72, |t| {
        for (n, id) in (200..).zip(t_jobs()) {
            t.upsert_eval(eval("default", &uuid(n), &id));
        }
    });
    store
}

/// The recorded step `step` of `search`.
fn step(name: &str) -> Value {
    recording("search")["steps"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == name)
        .unwrap_or_else(|| panic!("no step search/{name}"))
        .clone()
}

/// Sends the recorded request of `name` to `api`, placeholders replaced.
async fn replay(api: &Api, name: &str) -> Response {
    let request = concrete(&step(name)["request"]);
    let body = match &request["body"] {
        Value::Null => Vec::new(),
        Value::Object(m) if m.len() == 1 && m.contains_key("text") => {
            m["text"].as_str().unwrap().as_bytes().to_vec()
        }
        other => other.to_string().into_bytes(),
    };
    send_raw(
        api.clone(),
        request["method"].as_str().unwrap(),
        request["path"].as_str().unwrap(),
        &body,
    )
    .await
}

/// Asserts that `r` answers as the recorded step `name`: the status, the
/// content type, the index and leader headers (an error carries neither),
/// and the body, JSON with placeholders replaced or the error text.
async fn as_recorded(r: Response, name: &str) {
    let want = step(name)["response"].clone();
    assert_eq!(
        u64::from(r.status().as_u16()),
        want["status"].as_u64().unwrap(),
        "{name}: status"
    );
    let header = |r: &Response, h: &str| r.headers().get(h).map(|v| v.to_str().unwrap().to_owned());
    let headers = &want["headers"];
    assert_eq!(
        header(&r, CONTENT_TYPE.as_str()).as_deref(),
        headers["content-type"].as_str(),
        "{name}: content type"
    );
    assert_eq!(
        header(&r, "x-nomad-index"),
        // A literal 0 is no placeholder (`fuzzy-alp-plugins`).
        headers["x-nomad-index"]
            .as_str()
            .map(|i| i.parse().unwrap_or_else(|_| index_of(i)).to_string()),
        "{name}: index"
    );
    for h in [
        "x-nomad-knownleader",
        "x-nomad-lastcontact",
        "x-nomad-protocol",
    ] {
        assert_eq!(
            header(&r, h).as_deref(),
            headers[h].as_str(),
            "{name}: header {h}"
        );
    }
    let body = text(r).await;
    if let Some(raw) = want["body"].get("raw") {
        assert_eq!(body, raw.as_str().unwrap(), "{name}: text");
    } else {
        let got: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(got, concrete(&want["body"]), "{name}: body");
    }
}

/// `PUT /v1/search{query}` with the JSON `body`; the answer's status and
/// JSON.
async fn search(api: &Api, query: &str, body: &Value) -> (StatusCode, Value) {
    let r = send_raw(
        api.clone(),
        "PUT",
        &format!("/v1/search{query}"),
        body.to_string().as_bytes(),
    )
    .await;
    let status = r.status();
    let headers_index = r.headers().get("x-nomad-index").cloned();
    let body = json_of(r).await;
    assert_eq!(
        headers_index.unwrap().to_str().unwrap(),
        body["Index"].to_string(),
        "the index header is the body's"
    );
    (status, body)
}

/// The `Matches` and `Truncations` of prefix `prefix` over `context`.
async fn found(api: &Api, query: &str, prefix: &str, context: &str) -> (Value, Value) {
    let (status, body) = search(api, query, &json!({"Prefix": prefix, "Context": context})).await;
    assert_eq!(status, StatusCode::OK, "{prefix} over {context}");
    (body["Matches"].clone(), body["Truncations"].clone())
}

/// The twelve contexts as the error text lists them.
const CONTEXTS: [&str; 12] = [
    "allocs",
    "jobs",
    "nodes",
    "node_pools",
    "evals",
    "deployment",
    "plugins",
    "volumes",
    "scaling_policy",
    "vars",
    "namespaces",
    "host_volumes",
];

/// The eight contexts that are no UUIDs.
const NOT_UUIDS: [&str; 8] = [
    "host_volumes",
    "jobs",
    "namespaces",
    "node_pools",
    "plugins",
    "scaling_policy",
    "vars",
    "volumes",
];

// req: API-001 (PUT and POST /v1/search), API-002 (the answers' shape),
// API-004 (their headers): every 200 step on /v1/search as recorded (Q138,
// Q139, Q141)
#[tokio::test]
async fn prefix_matches_as_recorded() {
    let early = early_store();
    let api_early = api(&early);
    for name in [
        "prefix-g-all",
        "prefix-zz-all",
        "prefix-al",
        "prefix-al-apps",
        "prefix-al-any",
        "prefix-al-nope",
        "prefix-al-body-apps",
        "prefix-ab",
        "prefix-empty-namespaces",
        "prefix-empty-node-pools",
        "prefix-empty-vars",
        "prefix-app-vars",
        "prefix-zz-deployment",
        "prefix-post",
        "prefix-eval-id",
        "prefix-deployment-id",
        "prefix-dot-star",
        "prefix-bracket",
    ] {
        as_recorded(replay(&api_early, name).await, name).await;
    }
    let late = late_store();
    let api_late = api(&late);
    for name in [
        "prefix-g-all-late",
        "prefix-g-jobs-late",
        "prefix-g-evals-late",
        "prefix-x-all-late",
        "prefix-t-all-late",
        "prefix-t",
    ] {
        as_recorded(replay(&api_late, name).await, name).await;
    }
}

// req: API-003 (the recorded errors of /v1/search: the context's 500, the
// 405, an empty and a broken body's 400; Q138)
#[tokio::test]
async fn search_errors_as_recorded() {
    let store = early_store();
    let api = api(&store);
    for name in [
        "context-bogus",
        "context-variables",
        "context-missing",
        "prefix-get",
        "prefix-no-body",
        "prefix-broken-body",
    ] {
        as_recorded(replay(&api, name).await, name).await;
    }
    // A null body has no context; a null Context is none either.
    for body in ["null", r#"{"Prefix":null,"Context":null}"#] {
        let r = send_raw(api.clone(), "PUT", "/v1/search", body.as_bytes()).await;
        assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR, "{body}");
        assert!(text(r).await.ends_with(r#"got """#), "{body}");
    }
    // Field names match without case, as Go's decoder matches them; other
    // fields are ignored, and a later duplicate replaces an earlier one,
    // `null` with an empty value.
    let r = send_raw(
        api.clone(),
        "PUT",
        "/v1/search",
        br#"{"prefix":"al","context":"jobs","Other":[1],"Region":"global"}"#,
    )
    .await;
    assert_eq!(
        json_of(r).await["Matches"],
        json!({"jobs": ["alpha", "alpine"]})
    );
    let r = send_raw(
        api.clone(),
        "PUT",
        "/v1/search",
        br#"{"Prefix":"zz","Prefix":null,"Context":"jobs","Namespace":"apps","namespace":null}"#,
    )
    .await;
    assert_eq!(
        json_of(r).await["Matches"],
        json!({"jobs": ["ab", "abxxx", "abz", "alpha", "alpine", "beta", "runner", "xab"]})
    );
    // A `Text` is no field of a prefix search: ignored, of any type
    // (observed on the 2.0.7 reference, 2026-12-20).
    let r = send_raw(
        api.clone(),
        "PUT",
        "/v1/search",
        br#"{"Prefix":"al","Context":"jobs","Text":1}"#,
    )
    .await;
    assert_eq!(
        json_of(r).await["Matches"],
        json!({"jobs": ["alpha", "alpine"]})
    );
    // Values of the wrong type are Go's type errors (observed on the 2.0.7
    // reference, 2026-12-20).
    for (body, want) in [
        (
            "[]",
            "json: cannot unmarshal array into Go value of type structs.SearchRequest",
        ),
        (
            "1",
            "json: cannot unmarshal number into Go value of type structs.SearchRequest",
        ),
        (
            r#"{"Context":["jobs"]}"#,
            "json: cannot unmarshal array into Go struct field .Context of type structs.Context",
        ),
        (
            r#"{"Prefix":1,"Context":"jobs"}"#,
            "json: cannot unmarshal number into Go struct field .Prefix of type string",
        ),
        (
            r#"{"Prefix":"a","Context":true}"#,
            "json: cannot unmarshal bool into Go struct field .Context of type structs.Context",
        ),
        (
            r#"{"Prefix":"a","Context":"jobs","Namespace":[]}"#,
            "json: cannot unmarshal array into Go struct field .Namespace of type string",
        ),
    ] {
        let r = send_raw(api.clone(), "PUT", "/v1/search", body.as_bytes()).await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(text(r).await, want, "{body}");
    }
}

/// A store with the jobs `ids` of `default` at index 5.
fn jobs_store(ids: &[String]) -> StateStore {
    let mut store = StateStore::new();
    at(&mut store, 5, |t| {
        for id in ids {
            t.upsert_job(job("default", id));
        }
    });
    store
}

// req: API-002 (at most 20 IDs per context, `true` past that, also over
// every namespace; Q139, recorded `prefix-t`)
#[tokio::test]
async fn prefix_truncates_at_twenty() {
    let store = jobs_store(&t_jobs());
    let api = api(&store);
    let (matches, truncations) = found(&api, "", "t", "jobs").await;
    let twenty: Vec<String> = t_jobs().into_iter().take(20).collect();
    assert_eq!(matches, json!({"jobs": twenty}));
    assert_eq!(truncations, json!({"jobs": true}));
    // Exactly 20 is not truncated.
    let (matches, truncations) = found(&api, "", "t0", "jobs").await;
    assert_eq!(matches["jobs"].as_array().unwrap().len(), 9);
    assert_eq!(truncations, json!({"jobs": false}));
    let store = jobs_store(&twenty);
    let (matches, truncations) = found(&api_of(&store), "", "t", "jobs").await;
    assert_eq!(matches, json!({"jobs": twenty}));
    assert_eq!(truncations, json!({"jobs": false}));

    // Half the jobs in `apps`: the limit covers the whole answer, which
    // is sorted across the namespaces.
    let mut store = StateStore::new();
    at(&mut store, 5, |t| {
        for (i, id) in t_jobs().iter().enumerate() {
            let ns = if i % 2 == 0 { "default" } else { "apps" };
            t.upsert_job(job(ns, id));
        }
    });
    let api = api_of(&store);
    let (matches, truncations) = found(&api, "?namespace=*", "t", "jobs").await;
    assert_eq!(matches, json!({"jobs": twenty}));
    assert_eq!(truncations, json!({"jobs": true}));
    let (matches, truncations) = found(&api, "?namespace=apps", "t", "jobs").await;
    assert_eq!(matches["jobs"].as_array().unwrap().len(), 12);
    assert_eq!(truncations, json!({"jobs": false}));
}

fn api_of(store: &StateStore) -> Api {
    api(store)
}

/// A store with `n` evaluations and deployments whose IDs start with
/// `abc` and their number, in `default`.
fn uuid_store(n: u64) -> StateStore {
    let mut store = StateStore::new();
    at(&mut store, 5, |t| {
        for i in 0..n {
            let id = format!("abc{i:05x}-0000-0000-0000-000000000000");
            t.upsert_eval(eval("default", &id, "j"));
            t.upsert_deployment(deployment("default", &id));
        }
        t.upsert_job(job("default", "zzz"));
    });
    store
}

// req: API-002 (UUID contexts: hex prefixes match by string prefix, a
// non-hex one matches nothing, an even-length one is dropped; Q139)
#[tokio::test]
async fn uuid_prefixes() {
    let store = uuid_store(3);
    let api = api(&store);
    let ids = json!([
        "abc00000-0000-0000-0000-000000000000",
        "abc00001-0000-0000-0000-000000000000",
        "abc00002-0000-0000-0000-000000000000"
    ]);
    for context in ["evals", "deployment"] {
        // Hex prefixes of odd and even length, with a hyphen.
        for prefix in ["a", "abc", "abc0", "abc00002-", "abc00002-00"] {
            let (matches, truncations) = found(&api, "", prefix, context).await;
            let want: Vec<&Value> = ids
                .as_array()
                .unwrap()
                .iter()
                .filter(|id| id.as_str().unwrap().starts_with(prefix))
                .collect();
            assert_eq!(matches, json!({context: want}), "{prefix} over {context}");
            assert_eq!(truncations, json!({context: false}), "{prefix}");
        }
        // A non-hex prefix of odd length matches nothing.
        for prefix in ["z", "abG", "zzz"] {
            let (matches, truncations) = found(&api, "", prefix, context).await;
            assert_eq!(matches, json!({context: null}), "{prefix} over {context}");
            assert_eq!(truncations, json!({context: false}), "{prefix}");
        }
        // One of even length drops the context from both maps.
        for prefix in ["zz", "abcG", "ab-cG"] {
            let (matches, truncations) = found(&api, "", prefix, context).await;
            assert_eq!(matches, json!({}), "{prefix} over {context}");
            assert_eq!(truncations, json!({}), "{prefix}");
        }
    }
    // Under `all`, `zz` leaves the eight contexts that are no UUIDs, and
    // jobs are no UUIDs: `zz` matches `zzz` there.
    let (matches, truncations) = found(&api, "", "zz", "all").await;
    let keys: Vec<&String> = matches.as_object().unwrap().keys().collect();
    assert_eq!(keys, NOT_UUIDS);
    assert_eq!(matches["jobs"], json!(["zzz"]));
    let keys: Vec<&String> = truncations.as_object().unwrap().keys().collect();
    assert_eq!(keys, NOT_UUIDS);
    // `abc` under `all` matches in both UUID contexts.
    let (matches, _) = found(&api, "", "abc", "all").await;
    assert_eq!(matches["evals"], ids);
    assert_eq!(matches["deployment"], ids);
    assert_eq!(matches["allocs"], Value::Null);

    // More than 20 evaluations: `g` is `null` with `true`, as recorded
    // (`prefix-g-evals-late`); `abc` alone looks up past the first 20.
    let store = uuid_store(21);
    let api = api_of(&store);
    let (matches, truncations) = found(&api, "", "g", "evals").await;
    assert_eq!(matches, json!({"evals": null}));
    assert_eq!(truncations, json!({"evals": true}));
    let (matches, truncations) = found(&api, "", "abc0", "evals").await;
    assert_eq!(matches["evals"].as_array().unwrap().len(), 20);
    assert_eq!(truncations, json!({"evals": true}));
    // An odd number of hex digits scans the first 20 alone too
    // (provisional, Q139): `abc0001` finds `abc00010`–`abc00013`, not the
    // 21st, `abc00014`.
    let (matches, truncations) = found(&api, "", "abc0001", "evals").await;
    let scanned: Vec<String> = (0x10..0x14)
        .map(|i| format!("abc{i:05x}-0000-0000-0000-000000000000"))
        .collect();
    assert_eq!(matches, json!({ "evals": scanned }));
    assert_eq!(truncations, json!({"evals": true}));
    let (matches, truncations) = found(&api, "", "abc00014", "evals").await;
    assert_eq!(
        matches,
        json!({"evals": ["abc00014-0000-0000-0000-000000000000"]})
    );
    assert_eq!(truncations, json!({"evals": false}));
}

// req: API-002 (under `all`, each context scans its first 20 objects in
// ID order, `true` when it holds more; Q139, recorded `prefix-t-all-late`,
// `prefix-x-all-late`, `prefix-g-all-late`)
#[tokio::test]
async fn prefix_under_all_scans_twenty() {
    let mut ids: Vec<String> = ["ab", "abxxx", "abz", "alpha", "alpine", "beta", "runner"]
        .map(String::from)
        .to_vec();
    ids.extend(t_jobs());
    ids.push("xab".into());
    let store = jobs_store(&ids);
    let api = api(&store);
    let (matches, truncations) = found(&api, "", "t", "all").await;
    let thirteen: Vec<String> = t_jobs().into_iter().take(13).collect();
    assert_eq!(matches["jobs"], json!(thirteen));
    assert_eq!(truncations["jobs"], json!(true));
    let keys: Vec<&String> = matches.as_object().unwrap().keys().collect();
    let mut all = CONTEXTS.to_vec();
    all.sort_unstable();
    assert_eq!(keys, all);
    let (matches, truncations) = found(&api, "", "x", "all").await;
    assert_eq!(matches["jobs"], Value::Null);
    assert_eq!(truncations["jobs"], json!(true));
    let (matches, truncations) = found(&api, "", "g", "all").await;
    assert_eq!(matches["jobs"], Value::Null);
    assert_eq!(truncations["jobs"], json!(true));
    for context in CONTEXTS.iter().filter(|c| **c != "jobs") {
        assert_eq!(matches[context], Value::Null, "{context}");
        assert_eq!(truncations[context], json!(false), "{context}");
    }
    // The jobs alone look up past the scan.
    let (matches, _) = found(&api, "", "x", "jobs").await;
    assert_eq!(matches, json!({"jobs": ["xab"]}));
    // Exactly 20 objects are not truncated.
    let store = jobs_store(&ids[..20]);
    let (_, truncations) = found(&api_of(&store), "", "t", "all").await;
    assert_eq!(truncations["jobs"], json!(false));
}

// req: API-004 (the index is the searched context's table index, the
// highest of them under `all`, 0 for a context ronin does not store; Q138)
#[tokio::test]
async fn the_index_is_the_contexts_table() {
    let mut store = StateStore::new();
    at(&mut store, 3, |t| {
        t.upsert_namespace(Namespace {
            name: "default".into(),
            ..Default::default()
        });
    });
    at(&mut store, 5, |t| t.upsert_job(job("default", "a")));
    at(&mut store, 7, |t| {
        t.upsert_eval(eval("default", &uuid(1), "a"));
    });
    let api = api(&store);
    for (context, want) in [
        ("jobs", 5),
        ("evals", 7),
        ("namespaces", 3),
        ("nodes", 0),
        ("allocs", 0),
        ("deployment", 0),
        ("node_pools", 0),
        ("vars", 0),
        ("plugins", 0),
        ("volumes", 0),
        ("scaling_policy", 0),
        ("host_volumes", 0),
        ("all", 7),
    ] {
        let (_, body) = search(&api, "", &json!({"Prefix": "", "Context": context})).await;
        assert_eq!(body["Index"], json!(want), "{context}");
    }
    // A dropped context still answers its table's index.
    let (_, body) = search(&api, "", &json!({"Prefix": "zz", "Context": "evals"})).await;
    assert_eq!(body["Index"], json!(7));
    assert_eq!(body["Matches"], json!({}));
    // Each table counts under `all`.
    for (index, write) in [
        (
            10,
            Box::new(|t: &mut Txn<'_>| t.upsert_node_pool(NodePool::default()))
                as Box<dyn FnOnce(&mut Txn<'_>)>,
        ),
        (
            11,
            Box::new(|t: &mut Txn<'_>| t.upsert_variable(variable("default", "v"))),
        ),
        (
            12,
            Box::new(|t: &mut Txn<'_>| t.upsert_deployment(deployment("default", &uuid(2)))),
        ),
        (
            13,
            Box::new(|t: &mut Txn<'_>| {
                t.upsert_alloc(ronin_structs::Allocation {
                    id: uuid(3),
                    namespace: "default".into(),
                    ..Default::default()
                });
            }),
        ),
        (
            14,
            Box::new(|t: &mut Txn<'_>| {
                t.upsert_node(ronin_structs::Node {
                    id: uuid(4),
                    ..Default::default()
                });
            }),
        ),
    ] {
        at(&mut store, index, write);
        let (_, body) = search(&api, "", &json!({"Prefix": "", "Context": "all"})).await;
        assert_eq!(body["Index"], json!(index));
    }
    for (context, want) in [
        ("node_pools", 10),
        ("vars", 11),
        ("deployment", 12),
        ("allocs", 13),
        ("nodes", 14),
    ] {
        let (_, body) = search(&api, "", &json!({"Prefix": "", "Context": context})).await;
        assert_eq!(body["Index"], json!(want), "{context}");
    }
}

/// A log that counts the readers the routes take.
#[derive(Debug)]
struct Counting {
    reader: StateReader,
    readers: AtomicUsize,
}

impl ronin_server::log::Log for Counting {
    fn write(
        &self,
        _: ronin_server::commit::Write,
    ) -> ronin_server::worker::BoxFuture<
        '_,
        Result<(u64, ronin_server::commit::Applied), ronin_server::log::LogError>,
    > {
        Box::pin(async { Err(ronin_server::log::LogError::Halted("read-only".into())) })
    }

    fn reader(&self) -> StateReader {
        self.readers.fetch_add(1, Ordering::SeqCst);
        self.reader.clone()
    }
}

// req: API-002 (a search answers from one state read, Review Focus)
#[tokio::test]
async fn search_reads_one_snapshot() {
    let store = late_store();
    let log = Arc::new(Counting {
        reader: store.reader(),
        readers: AtomicUsize::new(0),
    });
    let api = Api {
        log: log.clone(),
        ..api(&store)
    };
    let r = router(api)
        .oneshot(
            Request::put("/v1/search")
                .body(Body::from(r#"{"Prefix":"","Context":"all"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(log.readers.load(Ordering::SeqCst), 1);
    let body = json_of(r).await;
    assert_eq!(body["Index"], json!(72));
    assert_eq!(body["Matches"]["vars"], json!(["app/db"]));
    // The fuzzy route reads one state too.
    let r = router(Api {
        log: log.clone(),
        ..api_of(&store)
    })
    .oneshot(
        Request::put("/v1/search/fuzzy")
            .body(Body::from(r#"{"Text":"app","Context":"all"}"#))
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(log.readers.load(Ordering::SeqCst), 2);
    assert_eq!(json_of(r).await["Index"], json!(72));

    // Writes land while searches run: each write at index k replaces the
    // one job by `j<k>`, so an answer whose index and match disagree read
    // two states.
    let mut store = StateStore::new();
    let reader = store.reader();
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer = {
        let done = done.clone();
        std::thread::spawn(move || {
            let mut k = 1_u64;
            while !done.load(Ordering::SeqCst) {
                at(&mut store, k, |t| {
                    t.delete_job("default", &format!("j{:06}", k - 1));
                    t.upsert_job(job("default", &format!("j{k:06}")));
                });
                k += 1;
            }
        })
    };
    let api = Api {
        log: Arc::new(Counting {
            reader,
            readers: AtomicUsize::new(0),
        }),
        ..api_of(&StateStore::new())
    };
    // At least 300 searches, and on until two different states were seen,
    // so that the check does not depend on how often the writer gets to
    // run; the deadline only turns a stuck writer into a failure.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let mut seen = std::collections::BTreeSet::new();
    let mut searches = 0_u32;
    while searches < 300 || seen.len() < 2 {
        assert!(
            std::time::Instant::now() < deadline,
            "the writer made no progress"
        );
        searches += 1;
        let (_, body) = search(&api, "", &json!({"Prefix": "j", "Context": "jobs"})).await;
        let index = body["Index"].as_u64().unwrap();
        if index > 0 {
            assert_eq!(body["Matches"]["jobs"], json!([format!("j{index:06}")]));
            seen.insert(index);
        }
        if seen.len() < 2 {
            std::thread::yield_now();
        }
    }
    done.store(true, Ordering::SeqCst);
    writer.join().unwrap();
    assert!(seen.len() > 1, "the writes landed between the searches");
}

// req: API-002 (a prefix with pattern characters matches literally, never
// a 500; Review Focus; recorded `prefix-dot-star`, `prefix-bracket`), and a
// variable path with `/`
#[tokio::test]
async fn special_characters_match_literally() {
    let ids: Vec<String> = [".*x", "[a", "\\b", "abc", "a.c", "x*"]
        .map(String::from)
        .to_vec();
    let mut store = jobs_store(&ids);
    at(&mut store, 6, |t| {
        for path in ["app/db", "apple", "app/x/y"] {
            t.upsert_variable(variable("default", path));
        }
    });
    let api = api(&store);
    for (prefix, want) in [
        (".*", json!([".*x"])),
        ("[", json!(["[a"])),
        ("\\", json!(["\\b"])),
        ("a.", json!(["a.c"])),
        ("x*", json!(["x*"])),
        ("*", Value::Null),
        (".", json!([".*x"])),
    ] {
        for context in ["jobs", "all"] {
            let (matches, _) = found(&api, "", prefix, context).await;
            assert_eq!(matches["jobs"], want, "{prefix} over {context}");
        }
    }
    let (matches, _) = found(&api, "", "app/", "vars").await;
    assert_eq!(matches, json!({"vars": ["app/db", "app/x/y"]}));
    let (matches, _) = found(&api, "", "app", "vars").await;
    assert_eq!(matches, json!({"vars": ["app/db", "app/x/y", "apple"]}));

    // Fuzzy search matches them literally too (`fuzzy-dot-star`,
    // `fuzzy-bracket-a`); `[` alone is the 2-character 500
    // (`fuzzy-bracket`).
    for (text, want) in [
        (".*", json!([".*x"])),
        ("[a", json!(["[a"])),
        ("\\b", json!(["\\b"])),
        ("a.", json!(["a.c"])),
        ("x*", json!(["x*"])),
        ("a[", Value::Null),
        (".c", json!(["a.c"])),
    ] {
        let (matches, _) = fuzzy_found(&api, "", text, "jobs").await;
        let ids: Vec<&Value> = matches["jobs"]
            .as_array()
            .map(|m| m.iter().map(|m| &m["ID"]).collect())
            .unwrap_or_default();
        let want: Vec<&Value> = want
            .as_array()
            .map(|w| w.iter().collect())
            .unwrap_or_default();
        assert_eq!(ids, want, "fuzzy {text}");
    }
    let r = fuzzy_send(&api, "", &json!({"Text": "[", "Context": "jobs"})).await;
    assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        text(r).await,
        "fuzzy search query must be at least 2 characters, got 1"
    );
    // A variable path with `/`: fuzzy `db` finds `app/db`.
    let (matches, _) = fuzzy_found(&api, "", "db", "vars").await;
    assert_eq!(
        matches,
        json!({"vars": [{"ID": "app/db", "Scope": ["default", "app/db"]}]})
    );
    let (matches, _) = fuzzy_found(&api, "", "p/", "vars").await;
    assert_eq!(
        matches,
        json!({"vars": [
            {"ID": "app/db", "Scope": ["default", "app/db"]},
            {"ID": "app/x/y", "Scope": ["default", "app/x/y"]}
        ]})
    );
}

// req: API-003 (both search bodies decode as Go decodes them: the fuzzy
// one also reads `Prefix`, the prefix one ignores `Text`; observed on the
// 2.0.7 reference, 2026-12-20)
#[test]
fn both_request_shapes_decode() {
    use ronin_http::search::{Kind, Request, request};
    let body = br#"{"prefix":"p","Text":"t","Context":"jobs","Namespace":"apps"}"#;
    assert_eq!(
        request(body, Kind::Prefix).unwrap(),
        Request {
            prefix: "p".into(),
            text: String::new(),
            context: "jobs".into(),
            namespace: "apps".into(),
        }
    );
    assert_eq!(
        request(body, Kind::Fuzzy).unwrap(),
        Request {
            prefix: "p".into(),
            text: "t".into(),
            context: "jobs".into(),
            namespace: "apps".into(),
        }
    );
    assert_eq!(
        request(br#"{"Text":1}"#, Kind::Prefix).unwrap(),
        Request::default()
    );
    assert_eq!(request(b"null", Kind::Fuzzy).unwrap(), Request::default());
    for (body, kind, want) in [
        (
            &br#"{"Text":1}"#[..],
            Kind::Fuzzy,
            "json: cannot unmarshal number into Go struct field .Text of type string",
        ),
        (
            br#"{"Prefix":1}"#,
            Kind::Fuzzy,
            "json: cannot unmarshal number into Go struct field .Prefix of type string",
        ),
        (
            br#"{"Context":1}"#,
            Kind::Fuzzy,
            "json: cannot unmarshal number into Go struct field .Context of type structs.Context",
        ),
        (
            br#"{"Namespace":1}"#,
            Kind::Fuzzy,
            "json: cannot unmarshal number into Go struct field .Namespace of type string",
        ),
        (
            b"[]",
            Kind::Fuzzy,
            "json: cannot unmarshal array into Go value of type structs.FuzzySearchRequest",
        ),
        (
            br#""x""#,
            Kind::Prefix,
            "json: cannot unmarshal string into Go value of type structs.SearchRequest",
        ),
        (b"", Kind::Fuzzy, "Request body is empty"),
        (b"{", Kind::Prefix, "unexpected EOF"),
    ] {
        assert_eq!(request(body, kind).unwrap_err(), want, "{body:?}");
    }
}

// req: API-002 (the query's namespace wins over the body's; under `*` an
// ID in two namespaces is listed twice; observed on the 2.0.7 reference,
// 2026-12-20)
#[tokio::test]
async fn namespaces_of_the_query_and_the_body() {
    let mut store = StateStore::new();
    at(&mut store, 5, |t| {
        t.upsert_job(job("default", "alpaca"));
        t.upsert_job(job("apps", "alpaca"));
        t.upsert_job(job("apps", "bonly"));
        t.upsert_eval(eval("default", &uuid(1), "alpaca"));
        t.upsert_eval(eval("apps", &uuid(2), "alpaca"));
    });
    let api = api(&store);
    for (query, namespace, prefix, want) in [
        ("?namespace=default", "apps", "b", Value::Null),
        ("?namespace=apps", "default", "b", json!(["bonly"])),
        ("", "apps", "b", json!(["bonly"])),
        ("?namespace=*", "", "al", json!(["alpaca", "alpaca"])),
    ] {
        let body = json!({"Prefix": prefix, "Context": "jobs", "Namespace": namespace});
        let (_, body) = search(&api, query, &body).await;
        assert_eq!(body["Matches"]["jobs"], want, "{query} {namespace}");
    }
    // The duplicates count towards the limit, as do the namespaces' order.
    let (matches, _) = found(&api, "?namespace=*", "", "all").await;
    assert_eq!(matches["jobs"], json!(["alpaca", "alpaca", "bonly"]));
    assert_eq!(matches["evals"], json!([uuid(1), uuid(2)]));
    let (matches, _) = found(&api, "?namespace=*", "000", "evals").await;
    assert_eq!(matches["evals"], json!([uuid(1), uuid(2)]));
    let (matches, _) = found(&api, "?namespace=apps", "000", "evals").await;
    assert_eq!(matches["evals"], json!([uuid(2)]));

    // Fuzzy search follows the same rules (observed on the 2.0.7
    // reference, 2026-12-20): under `*`, `alpaca` twice, `apps` first.
    for (query, namespace, text, want) in [
        ("?namespace=default", "apps", "bon", json!({})),
        (
            "?namespace=apps",
            "default",
            "bon",
            json!({"jobs": [{"ID": "bonly", "Scope": ["apps", "bonly"]}]}),
        ),
        (
            "",
            "apps",
            "bon",
            json!({"jobs": [{"ID": "bonly", "Scope": ["apps", "bonly"]}]}),
        ),
        (
            "?namespace=*",
            "",
            "alp",
            json!({"jobs": [
                {"ID": "alpaca", "Scope": ["apps", "alpaca"]},
                {"ID": "alpaca", "Scope": ["default", "alpaca"]}
            ]}),
        ),
    ] {
        let r = fuzzy_send(
            &api,
            query,
            &json!({"Text": text, "Context": "jobs", "Namespace": namespace}),
        )
        .await;
        assert_eq!(json_of(r).await["Matches"], want, "{query} {namespace}");
    }
}

/// `PUT /v1/search/fuzzy{query}` with the JSON `body`.
async fn fuzzy_send(api: &Api, query: &str, body: &Value) -> Response {
    send_raw(
        api.clone(),
        "PUT",
        &format!("/v1/search/fuzzy{query}"),
        body.to_string().as_bytes(),
    )
    .await
}

/// The `Matches` and `Truncations` of fuzzy `text` over `context`; the
/// index header is the body's.
async fn fuzzy_found(api: &Api, query: &str, text: &str, context: &str) -> (Value, Value) {
    let r = fuzzy_send(api, query, &json!({"Text": text, "Context": context})).await;
    assert_eq!(r.status(), StatusCode::OK, "{text} over {context}");
    let index = r.headers().get("x-nomad-index").cloned().unwrap();
    let body = json_of(r).await;
    assert_eq!(index.to_str().unwrap(), body["Index"].to_string());
    (body["Matches"].clone(), body["Truncations"].clone())
}

/// The IDs of `matches[key]`, in order.
fn ids_of(matches: &Value, key: &str) -> Vec<String> {
    matches[key]
        .as_array()
        .unwrap_or_else(|| panic!("no {key} in {matches}"))
        .iter()
        .map(|m| m["ID"].as_str().unwrap().to_owned())
        .collect()
}

// req: API-001 (PUT and POST /v1/search/fuzzy), API-002 (the answers'
// shape), API-003 (its errors), API-004 (the headers): every step on
// /v1/search/fuzzy as recorded (Q138, Q140, Q141)
#[tokio::test]
async fn fuzzy_matches_as_recorded() {
    let early = early_store();
    let api_early = api(&early);
    for name in [
        "fuzzy-zzzz-all",
        "fuzzy-alp",
        "fuzzy-alp-any",
        "fuzzy-ALP",
        "fuzzy-lph",
        "fuzzy-ab",
        "fuzzy-grp",
        "fuzzy-task",
        "fuzzy-sleep",
        "fuzzy-svc-run",
        "fuzzy-emp-node-pools",
        "fuzzy-app-vars",
        "fuzzy-app-namespaces",
        "fuzzy-alp-evals",
        "fuzzy-alp-deployment",
        "fuzzy-alp-plugins",
        "fuzzy-post",
        "fuzzy-dot-star",
        "fuzzy-bracket-a",
        "fuzzy-short",
        "fuzzy-context-bogus",
        "fuzzy-get",
        "fuzzy-no-body",
        "fuzzy-broken-body",
        "fuzzy-bracket",
    ] {
        as_recorded(replay(&api_early, name).await, name).await;
    }
    let late = late_store();
    let api_late = api(&late);
    for name in ["fuzzy-t1", "fuzzy-t2", "fuzzy-t0", "fuzzy-true"] {
        as_recorded(replay(&api_late, name).await, name).await;
    }
    // A `null` body is an empty request: the text's 500 with `got 0`, not
    // the context's (observed on the 2.0.7 reference, 2026-12-20,
    // `docs/protocol/http-api.md` "Search"), so the text is checked first.
    for body in ["null", r#"{"Text":null,"Context":"bogus"}"#] {
        let r = send_raw(
            api_early.clone(),
            "PUT",
            "/v1/search/fuzzy",
            body.as_bytes(),
        )
        .await;
        assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR, "{body}");
        assert_eq!(
            text(r).await,
            "fuzzy search query must be at least 2 characters, got 0",
            "{body}"
        );
    }
    // The fuzzy body's `Prefix` is decoded and then not searched.
    let r = fuzzy_send(
        &api_early,
        "",
        &json!({"Text": "lph", "Prefix": "zz", "Context": "jobs"}),
    )
    .await;
    assert_eq!(ids_of(&json_of(r).await["Matches"], "jobs"), ["alpha"]);
}

// req: API-002 (fuzzy matches are ordered: an exact match, then the match's
// position, then the length, then the ID; Q140, recorded `fuzzy-ab`)
#[tokio::test]
async fn fuzzy_orders_exact_then_position_then_length_then_id() {
    let ids: Vec<String> = [
        "xxab", "zab", "abxxx", "xab", "yab", "abz", "xabxxxxx", "ab", "AB", "nothing",
    ]
    .map(String::from)
    .to_vec();
    let store = jobs_store(&ids);
    let api = api(&store);
    let (matches, truncations) = fuzzy_found(&api, "", "ab", "jobs").await;
    assert_eq!(
        ids_of(&matches, "jobs"),
        [
            "AB", "ab", "abz", "abxxx", "xab", "yab", "zab", "xabxxxxx", "xxab"
        ]
    );
    assert_eq!(truncations, json!({"jobs": false}));
    // The same with the text in capitals.
    let (upper, _) = fuzzy_found(&api, "", "AB", "jobs").await;
    assert_eq!(upper, matches);
    // An exact match comes first, whatever its ID's order.
    let store = jobs_store(&["xab".into(), "zxab".into(), "xabz".into()]);
    let (matches, _) = fuzzy_found(&api_of(&store), "", "xab", "jobs").await;
    assert_eq!(ids_of(&matches, "jobs"), ["xab", "xabz", "zxab"]);
}

/// The jobs of the scan: `ab`, `abxxx`, `abz`, `alpha`, `alpine`, `beta`,
/// `runner`, `t01`–`t25`, `xab`, of the recorded shapes.
fn scan_store() -> StateStore {
    let mut ids: Vec<String> = ["ab", "abxxx", "abz", "alpha", "alpine", "beta", "runner"]
        .map(String::from)
        .to_vec();
    ids.extend(t_jobs());
    ids.push("xab".into());
    let mut store = StateStore::new();
    at(&mut store, 5, |t| {
        for id in &ids {
            t.upsert_job(recorded_job("default", id));
        }
    });
    store
}

// req: API-002 (fuzzy search scans the first 20 objects of a context in ID
// order; a key is truncated when the 21st would have matched under it;
// Q140, recorded `fuzzy-t1`, `fuzzy-t2`, `fuzzy-t0`, `fuzzy-true`)
#[tokio::test]
async fn fuzzy_scans_twenty_objects() {
    let store = scan_store();
    let api = api(&store);
    let (matches, truncations) = fuzzy_found(&api, "", "t2", "jobs").await;
    assert_eq!(matches, json!({}));
    assert_eq!(truncations, json!({"jobs": false}));
    let (matches, truncations) = fuzzy_found(&api, "", "t1", "jobs").await;
    assert_eq!(ids_of(&matches, "jobs"), ["t10", "t11", "t12", "t13"]);
    assert_eq!(truncations, json!({"jobs": true}));
    let (matches, truncations) = fuzzy_found(&api, "", "t0", "jobs").await;
    let nine: Vec<String> = t_jobs().into_iter().take(9).collect();
    assert_eq!(ids_of(&matches, "jobs"), nine);
    assert_eq!(truncations, json!({"jobs": false}));
    let (matches, truncations) = fuzzy_found(&api, "", "true", "jobs").await;
    assert_eq!(matches.as_object().unwrap().len(), 1);
    let scopes: Vec<String> = matches["commands"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| {
            assert_eq!(m["ID"], "/bin/true");
            m["Scope"][1].as_str().unwrap().to_owned()
        })
        .collect();
    let mut want: Vec<String> = ["ab", "abxxx", "abz", "beta"].map(String::from).to_vec();
    want.extend(t_jobs().into_iter().take(13));
    assert_eq!(scopes, want);
    assert_eq!(truncations, json!({"commands": true, "jobs": false}));
    // `xab` lies past the scan; `sleep` does not reach the 21st job.
    let (matches, _) = fuzzy_found(&api, "", "xa", "jobs").await;
    assert_eq!(matches, json!({}));
    let (_, truncations) = fuzzy_found(&api, "", "sleep", "jobs").await;
    assert_eq!(truncations, json!({"jobs": false}));

    // Exactly 20 jobs are not truncated, even when all match.
    let twenty: Vec<String> = t_jobs().into_iter().take(20).collect();
    let store = jobs_store(&twenty);
    let (matches, truncations) = fuzzy_found(&api_of(&store), "", "t0", "jobs").await;
    assert_eq!(ids_of(&matches, "jobs").len(), 9);
    assert_eq!(truncations, json!({"jobs": false}));
    let store = jobs_store(&t_jobs());
    let (_, truncations) = fuzzy_found(&api_of(&store), "", "t2", "jobs").await;
    assert_eq!(truncations, json!({"jobs": true}));

    // A key answers at most 100 matches, truncated past that (the
    // documented `limit_results`; provisional, Q140): one job with 101
    // groups.
    let mut store = StateStore::new();
    at(&mut store, 5, |t| {
        t.upsert_job(Job {
            task_groups: Some(
                (0..101)
                    .map(|i| TaskGroup {
                        name: format!("grp{i:03}"),
                        // A task without a command offers only its name.
                        tasks: Some(vec![Task {
                            name: format!("nocmd{i:03}"),
                            ..Default::default()
                        }]),
                        ..Default::default()
                    })
                    .collect(),
            ),
            ..job("default", "many")
        });
    });
    let (matches, truncations) = fuzzy_found(&api_of(&store), "", "grp", "jobs").await;
    let hundred: Vec<String> = (0..100).map(|i| format!("grp{i:03}")).collect();
    assert_eq!(ids_of(&matches, "groups"), hundred);
    assert_eq!(truncations, json!({"groups": true, "jobs": false}));
    // Exactly 100 are not truncated: `grp0` matches `grp000`–`grp099`.
    let (matches, truncations) = fuzzy_found(&api_of(&store), "", "grp0", "jobs").await;
    assert_eq!(ids_of(&matches, "groups").len(), 100);
    assert_eq!(truncations, json!({"jobs": false}));
    let (matches, truncations) = fuzzy_found(&api_of(&store), "", "grp09", "jobs").await;
    assert_eq!(ids_of(&matches, "groups").len(), 10);
    assert_eq!(truncations, json!({"jobs": false}));
    let (matches, _) = fuzzy_found(&api_of(&store), "", "nocmd000", "jobs").await;
    assert_eq!(
        matches,
        json!({"tasks": [{"ID": "nocmd000", "Scope": ["default", "many", "grp000"]}]})
    );
}

// req: API-002 (request limits, Task 4: the 100 best matches are kept, also
// when they are the last of many)
#[tokio::test]
async fn fuzzy_keeps_the_best_of_many() {
    let group = |i: u32| TaskGroup {
        name: format!("grp{i:03}"),
        ..Default::default()
    };
    let mut store = StateStore::new();
    at(&mut store, 5, |t| {
        t.upsert_job(Job {
            task_groups: Some((0..250).rev().map(group).collect()),
            ..job("default", "many")
        });
    });
    let (matches, truncations) = fuzzy_found(&api_of(&store), "", "grp", "jobs").await;
    let hundred: Vec<String> = (0..100).map(|i| format!("grp{i:03}")).collect();
    assert_eq!(ids_of(&matches, "groups"), hundred);
    assert_eq!(truncations, json!({"groups": true, "jobs": false}));
}

// req: API-002 (the Scope of every kind of fuzzy match; Q140, recorded
// `fuzzy-alp`, `fuzzy-grp`, `fuzzy-task`, `fuzzy-svc-run`, `fuzzy-sleep`,
// `fuzzy-emp-node-pools`, `fuzzy-app-vars`, `fuzzy-app-namespaces`; the
// node and allocation names and Scopes from the public search API docs
// <https://developer.hashicorp.com/nomad/api-docs/search>, provisional)
#[tokio::test]
async fn fuzzy_scopes() {
    let mut store = StateStore::new();
    at(&mut store, 5, |t| {
        t.upsert_namespace(Namespace {
            name: "kitns".into(),
            ..Default::default()
        });
        t.upsert_node_pool(NodePool {
            name: "kitpool".into(),
            ..Default::default()
        });
        t.upsert_job(task_job(
            "kitns",
            "kitjob",
            "kitgrp",
            "kittask",
            "/bin/kitcmd",
            &["kitsvc"],
        ));
        t.upsert_variable(variable("kitns", "kit/var"));
        t.upsert_node(ronin_structs::Node {
            id: uuid(7),
            name: "kitnode".into(),
            ..Default::default()
        });
        t.upsert_alloc(ronin_structs::Allocation {
            id: uuid(8),
            name: "kitjob.kitgrp[0]".into(),
            namespace: "kitns".into(),
            ..Default::default()
        });
    });
    let api = api(&store);
    let job = ["kitns", "kitjob"];
    let task = ["kitns", "kitjob", "kitgrp", "kittask"];
    let want = json!({
        "allocs": [{"ID": "kitjob.kitgrp[0]", "Scope": ["kitns", uuid(8)]}],
        "commands": [{"ID": "/bin/kitcmd", "Scope": task}],
        "deployment": [],
        "evals": [],
        "groups": [{"ID": "kitgrp", "Scope": job}],
        "host_volumes": [],
        "jobs": [{"ID": "kitjob", "Scope": job}],
        "namespaces": [{"ID": "kitns"}],
        "node_pools": [{"ID": "kitpool", "Scope": ["kitpool"]}],
        "nodes": [{"ID": "kitnode", "Scope": [uuid(7)]}],
        "scaling_policy": [],
        "services": [{"ID": "kitsvc", "Scope": task}],
        "tasks": [{"ID": "kittask", "Scope": ["kitns", "kitjob", "kitgrp"]}],
        "vars": [{"ID": "kit/var", "Scope": ["kitns", "kit/var"]}],
        "volumes": [],
    });
    let (matches, _) = fuzzy_found(&api, "?namespace=kitns", "kit", "all").await;
    assert_eq!(matches, want);
    // Each context alone answers its own keys.
    for (context, keys) in [
        ("allocs", &["allocs"][..]),
        (
            "jobs",
            &["commands", "groups", "jobs", "services", "tasks"][..],
        ),
        ("namespaces", &["namespaces"][..]),
        ("node_pools", &["node_pools"][..]),
        ("nodes", &["nodes"][..]),
        ("vars", &["vars"][..]),
        ("evals", &["evals"][..]),
        ("deployment", &["deployment"][..]),
        ("volumes", &["volumes"][..]),
        ("scaling_policy", &["scaling_policy"][..]),
        ("host_volumes", &["host_volumes"][..]),
        ("plugins", &[][..]),
    ] {
        let (matches, truncations) = fuzzy_found(&api, "?namespace=kitns", "kit", context).await;
        let got: Vec<&String> = matches.as_object().unwrap().keys().collect();
        assert_eq!(got, keys, "{context}");
        for key in keys {
            assert_eq!(matches[key], want[key], "{context}");
        }
        assert_eq!(truncations, json!({context: false}), "{context}");
    }
    // Nodes, node pools and namespaces belong to no namespace; the others
    // stay in theirs.
    let (matches, _) = fuzzy_found(&api, "", "kit", "all").await;
    let got: Vec<&String> = matches.as_object().unwrap().keys().collect();
    assert_eq!(
        got,
        [
            "deployment",
            "evals",
            "host_volumes",
            "namespaces",
            "node_pools",
            "nodes",
            "scaling_policy",
            "volumes"
        ]
    );
    // Nodes match on their name, allocations on theirs, never on the ID.
    let (matches, _) = fuzzy_found(&api, "?namespace=kitns", "0000", "all").await;
    assert_eq!(matches["nodes"], Value::Null);
    assert_eq!(matches["allocs"], Value::Null);
}

// req: API-002 (under `all`, the contexts fuzzy search does not match are
// `[]`, and the truncations hold all twelve; Q140, Q141, recorded
// `fuzzy-zzzz-all`)
#[tokio::test]
async fn fuzzy_under_all_keeps_the_prefix_only_keys() {
    let store = early_store();
    let (matches, truncations) = fuzzy_found(&api(&store), "", "zzzz", "all").await;
    assert_eq!(
        matches,
        json!({
            "deployment": [],
            "evals": [],
            "host_volumes": [],
            "scaling_policy": [],
            "volumes": []
        })
    );
    let keys: Vec<&String> = truncations.as_object().unwrap().keys().collect();
    let mut all = CONTEXTS.to_vec();
    all.sort_unstable();
    assert_eq!(keys, all);
    assert!(
        truncations
            .as_object()
            .unwrap()
            .values()
            .all(|t| t == false)
    );
    // A truncated derived key joins the twelve; a truncated context is
    // `true` under `all` too.
    let store = scan_store();
    let (_, truncations) = fuzzy_found(&api(&store), "", "true", "all").await;
    assert_eq!(truncations.as_object().unwrap().len(), 13);
    assert_eq!(truncations["commands"], json!(true));
    assert_eq!(truncations["jobs"], json!(false));
    let (_, truncations) = fuzzy_found(&api(&store), "", "t1", "all").await;
    assert_eq!(truncations["jobs"], json!(true));
}

// req: API-003 (the minimum counts characters, not bytes), API-002 (case
// folding of non-ASCII text; Review Focus)
#[tokio::test]
async fn fuzzy_counts_characters() {
    let ids: Vec<String> = ["Äpfel", "äpfel", "xäöy", "apfel"]
        .map(String::from)
        .to_vec();
    let store = jobs_store(&ids);
    let api = api(&store);
    let (matches, _) = fuzzy_found(&api, "", "äp", "jobs").await;
    assert_eq!(ids_of(&matches, "jobs"), ["Äpfel", "äpfel"]);
    let (matches, _) = fuzzy_found(&api, "", "ÄP", "jobs").await;
    assert_eq!(ids_of(&matches, "jobs"), ["Äpfel", "äpfel"]);
    let (matches, _) = fuzzy_found(&api, "", "ÄÖ", "jobs").await;
    assert_eq!(ids_of(&matches, "jobs"), ["xäöy"]);
    // One character of two bytes is still too short.
    let r = fuzzy_send(&api, "", &json!({"Text": "ä", "Context": "jobs"})).await;
    assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        text(r).await,
        "fuzzy search query must be at least 2 characters, got 1"
    );
    // The position and the length count characters too: in bytes `äpf`
    // (position 2, length 4) would follow `xpfy` (1, 4), and `ääpf` (4, 6)
    // would follow `xypfzzz` (2, 7).
    let ids: Vec<String> = ["xypfzzz", "ääpf", "xpfy", "äpf"]
        .map(String::from)
        .to_vec();
    let store = jobs_store(&ids);
    let (matches, _) = fuzzy_found(&api_of(&store), "", "pf", "jobs").await;
    assert_eq!(ids_of(&matches, "jobs"), ["äpf", "xpfy", "ääpf", "xypfzzz"]);
}

// req: API-002 (fuzzy search looks evaluations and deployments up by an ID
// prefix, alone and under `all`, as `{"ID"}` without a Scope; observed on
// the 2.0.7 reference, 2026-12-20, `docs/protocol/http-api.md` "Search";
// the plain string prefix is provisional, Q140)
#[tokio::test]
async fn fuzzy_finds_evaluations_and_deployments_by_prefix() {
    let eval_id = "b6ac7817-74dd-dbbf-8b26-8cec4f20aab3";
    let deployment_id = "994d8db8-1fe1-ad34-6e0c-975f12fc75cc";
    let mut store = StateStore::new();
    at(&mut store, 5, |t| {
        t.upsert_eval(eval("default", eval_id, "gs"));
        t.upsert_eval(eval("apps", "b6ac0000-0000-0000-0000-000000000000", "x"));
        t.upsert_deployment(deployment("default", deployment_id));
    });
    let api = api(&store);
    let (matches, truncations) = fuzzy_found(&api, "", "b6ac", "all").await;
    assert_eq!(
        matches,
        json!({
            "deployment": [],
            "evals": [{"ID": eval_id}],
            "host_volumes": [],
            "scaling_policy": [],
            "volumes": []
        })
    );
    assert!(
        truncations
            .as_object()
            .unwrap()
            .values()
            .all(|t| t == false)
    );
    for text in ["b6ac7817", "B6AC"] {
        let (matches, truncations) = fuzzy_found(&api, "", text, "evals").await;
        assert_eq!(matches, json!({"evals": [{"ID": eval_id}]}), "{text}");
        assert_eq!(truncations, json!({"evals": false}));
    }
    let (matches, _) = fuzzy_found(&api, "", "994d", "all").await;
    assert_eq!(matches["deployment"], json!([{"ID": deployment_id}]));
    assert_eq!(matches["evals"], json!([]));
    let (matches, _) = fuzzy_found(&api, "", "994d", "deployment").await;
    assert_eq!(matches, json!({"deployment": [{"ID": deployment_id}]}));
    // A prefix, not a substring; a non-hex text matches nothing
    // (`fuzzy-alp-evals`).
    for text in ["ac78", "alp"] {
        let (matches, _) = fuzzy_found(&api, "", text, "evals").await;
        assert_eq!(matches, json!({"evals": []}), "{text}");
    }
    // The namespace applies; under `*` both, in ID order.
    let (matches, _) = fuzzy_found(&api, "?namespace=*", "b6ac", "evals").await;
    assert_eq!(
        ids_of(&matches, "evals"),
        ["b6ac0000-0000-0000-0000-000000000000", eval_id]
    );
    // At most 20, `true` past that (provisional).
    let store = uuid_store(21);
    let (matches, truncations) = fuzzy_found(&api_of(&store), "", "abc", "evals").await;
    assert_eq!(ids_of(&matches, "evals").len(), 20);
    assert_eq!(truncations, json!({"evals": true}));
    let store = uuid_store(20);
    let (matches, truncations) = fuzzy_found(&api_of(&store), "", "abc", "deployment").await;
    assert_eq!(ids_of(&matches, "deployment").len(), 20);
    assert_eq!(truncations, json!({"deployment": false}));
}

// req: API-002 (group services and docker images are searched, observed on
// the 2.0.7 reference, 2026-12-20, `docs/protocol/http-api.md` "Search";
// Q140)
#[tokio::test]
async fn fuzzy_finds_group_services_and_docker_images() {
    let mut gs = task_job("default", "gs", "grp", "tk", "redis-server", &["tasksvc"]);
    {
        let group = &mut gs.task_groups.as_mut().unwrap()[0];
        group.services = Some(vec![Service {
            name: "groupsvc".into(),
            ..Default::default()
        }]);
        let task = &mut group.tasks.as_mut().unwrap()[0];
        task.driver = "docker".into();
        task.config
            .as_mut()
            .unwrap()
            .insert("image".into(), Opaque::str("redis:7"));
    }
    // A raw_exec task's image is not searched.
    let mut raw = task_job("default", "raw", "g", "t", "/bin/true", &[]);
    {
        let task = &mut raw.task_groups.as_mut().unwrap()[0].tasks.as_mut().unwrap()[0];
        task.driver = "raw_exec".into();
        task.config
            .as_mut()
            .unwrap()
            .insert("image".into(), Opaque::str("redis:8"));
    }
    // A docker task without an image offers its other names.
    let mut noimage = task_job("default", "noimage", "g", "redis-task", "/bin/true", &[]);
    noimage.task_groups.as_mut().unwrap()[0]
        .tasks
        .as_mut()
        .unwrap()[0]
        .driver = "docker".into();
    let mut store = StateStore::new();
    at(&mut store, 5, |t| {
        t.upsert_job(gs);
        t.upsert_job(raw);
        t.upsert_job(noimage);
    });
    let api = api(&store);
    let task = json!(["default", "gs", "grp", "tk"]);
    let (matches, truncations) = fuzzy_found(&api, "", "groupsvc", "jobs").await;
    assert_eq!(
        matches,
        json!({"services": [{"ID": "groupsvc", "Scope": ["default", "gs", "grp"]}]})
    );
    assert_eq!(truncations, json!({"jobs": false}));
    let (matches, _) = fuzzy_found(&api, "", "svc", "jobs").await;
    assert_eq!(
        matches,
        json!({"services": [
            {"ID": "tasksvc", "Scope": task},
            {"ID": "groupsvc", "Scope": ["default", "gs", "grp"]}
        ]})
    );
    let (matches, _) = fuzzy_found(&api, "", "redis", "jobs").await;
    assert_eq!(
        matches,
        json!({
            "commands": [{"ID": "redis-server", "Scope": task}],
            "images": [{"ID": "redis:7", "Scope": task}],
            "tasks": [{"ID": "redis-task", "Scope": ["default", "noimage", "g"]}]
        })
    );
}

// req: API-003 (a fuzzy body that is no object is Go's type error naming
// `structs.FuzzySearchRequest`; observed on the 2.0.7 reference,
// 2026-12-20)
#[tokio::test]
async fn fuzzy_body_must_be_an_object() {
    let store = early_store();
    let api = api(&store);
    for (body, kind) in [("[]", "array"), ("1", "number"), (r#""x""#, "string")] {
        let r = send_raw(api.clone(), "POST", "/v1/search/fuzzy", body.as_bytes()).await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(
            text(r).await,
            format!(
                "json: cannot unmarshal {kind} into Go value of type structs.FuzzySearchRequest"
            )
        );
    }
}
