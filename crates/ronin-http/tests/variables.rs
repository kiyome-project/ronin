//! The variable routes (VAR-001; recorded scenario `variables.toml`; jobs
//! HTTP API plan H14, Q85–Q92).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use std::collections::BTreeMap;
use std::time::Duration;

use axum::http::StatusCode;
use axum::response::Response;
use common::{SOME_TIME_NANOS, concrete, get, index_of, recorded, text};
use ronin_state::StateStore;
use ronin_structs::Namespace;
use ronin_structs::variable::Variable;
use serde_json::Value;

const SCENARIO: &str = "variables";

/// `v` with its placeholders filled, `<uuid:N>` as the N-th ID the test
/// API's sequential generator hands out.
fn filled(v: &Value) -> Value {
    fn ids(v: &Value) -> Value {
        match v {
            Value::Object(m) => Value::Object(m.iter().map(|(k, x)| (k.clone(), ids(x))).collect()),
            Value::Array(a) => Value::Array(a.iter().map(ids).collect()),
            Value::String(s) if s.starts_with("<uuid:") => {
                let n: u64 = s[6..s.len() - 1].parse().unwrap();
                Value::String(format!("00000000-0000-0000-0000-{n:012x}"))
            }
            other => other.clone(),
        }
    }
    concrete(&ids(v))
}

/// Asserts that `r` answers as `step`: status, content type, index and
/// known-leader headers (absent where the recording has none), next token,
/// location, and the body (raw text, or JSON with the placeholders filled).
async fn as_recorded(r: Response, step: &str) {
    let want = recorded(SCENARIO, step);
    assert_eq!(
        u64::from(r.status().as_u16()),
        want["status"].as_u64().unwrap(),
        "{step}: status"
    );
    let headers = want["headers"].as_object().unwrap();
    for name in [
        "content-type",
        "x-nomad-index",
        "x-nomad-knownleader",
        "x-nomad-nexttoken",
        "location",
    ] {
        let got = r
            .headers()
            .get(name)
            .map(|v| v.to_str().unwrap().to_owned());
        let expected = headers.get(name).map(|v| {
            let v = v.as_str().unwrap();
            if v.starts_with("<index:") {
                index_of(v).to_string()
            } else {
                v.to_owned()
            }
        });
        assert_eq!(got, expected, "{step}: header {name}");
    }
    let body = text(r).await;
    if let Some(raw) = want["body"].get("raw") {
        assert_eq!(body, raw.as_str().unwrap(), "{step}: raw body");
    } else if want["body"].is_null() {
        assert_eq!(body, "", "{step}: empty body");
    } else {
        let got: Value =
            serde_json::from_str(&body).unwrap_or_else(|e| panic!("{step}: {e}: {body:?}"));
        assert_eq!(got, filled(&want["body"]), "{step}: body");
    }
}

/// A store as a dev agent starts: the built-in pools and `default`.
fn builtins() -> StateStore {
    let mut store = StateStore::new();
    ronin_server::node_pools::bootstrap(&mut store);
    store
}

fn var(ns: &str, path: &str, create: u64, modify: u64, items: &[(&str, &str)]) -> Variable {
    Variable {
        namespace: ns.into(),
        path: path.into(),
        items: items
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect::<BTreeMap<_, _>>(),
        lock: None,
        create_index: create,
        create_time: SOME_TIME_NANOS,
        modify_index: modify,
        modify_time: SOME_TIME_NANOS,
    }
}

/// The variables as the scenario has them before `list` (indexes 2–9).
fn as_before_list() -> StateStore {
    let mut store = builtins();
    let writes: [(u64, Variable); 6] = [
        (
            2,
            var("default", "a/b", 2, 2, &[("user", "u"), ("pass", "p")]),
        ),
        (3, var("default", "a/b", 2, 3, &[("user", "v")])),
        (4, var("default", "a/b/", 4, 4, &[("x", "1")])),
        (5, var("default", "nomad/jobs/j", 5, 5, &[("x", "1")])),
        (6, var("default", "~_-Z9", 6, 6, &[("x", "1")])),
        (7, var("ghost", "g", 7, 7, &[("x", "1")])),
    ];
    for (index, v) in writes {
        let mut txn = store.txn(index).unwrap();
        txn.upsert_variable(v);
        txn.commit();
    }
    let mut txn = store.txn(8).unwrap();
    txn.upsert_namespace(Namespace {
        name: "dev".into(),
        create_index: 8,
        modify_index: 8,
        ..Default::default()
    });
    txn.commit();
    let mut txn = store.txn(9).unwrap();
    txn.upsert_variable(var("dev", "k", 9, 9, &[("x", "1")]));
    txn.commit();
    store
}

// req: VAR-001 (reads on a fresh agent as recorded: an empty list at index
// 1, a missing variable 404 at 1, no path 400; plan Q86)
#[tokio::test]
async fn variable_reads_on_a_fresh_agent() {
    let store = builtins();
    for (uri, step) in [
        ("/v1/vars", "list-empty"),
        ("/v1/var/nope", "read-missing"),
        ("/v1/var/", "read-no-path"),
    ] {
        as_recorded(get(common::api(&store), uri).await, step).await;
    }
}

// req: VAR-001 (reads as recorded: a read at the variable's own index, a
// missing one at the table's, the list by namespace then path, a plain
// prefix, `<namespace>.<path>` tokens, `namespace=*`, the filter texts;
// plan Q86)
#[tokio::test]
async fn variable_reads_match_the_recording() {
    let store = as_before_list();
    let mut at_three = builtins();
    for (index, v) in [
        (
            2,
            var("default", "a/b", 2, 2, &[("user", "u"), ("pass", "p")]),
        ),
        (3, var("default", "a/b", 2, 3, &[("user", "v")])),
    ] {
        let mut txn = at_three.txn(index).unwrap();
        txn.upsert_variable(v);
        txn.commit();
    }
    as_recorded(get(common::api(&at_three), "/v1/var/a/b").await, "cas-read").await;
    as_recorded(
        get(common::api(&at_three), "/v1/var/elsewhere").await,
        "read-elsewhere",
    )
    .await;
    for (uri, step) in [
        ("/v1/vars", "list"),
        ("/v1/vars?prefix=a/", "list-prefix"),
        ("/v1/vars?per_page=2", "list-page"),
        ("/v1/vars?per_page=2&next_token=default.a/b/", "list-next"),
        ("/v1/vars?namespace=*", "list-all"),
        (
            "/v1/vars?filter=Path%20%3D%3D%20%22k%22",
            "list-filter-path",
        ),
        (
            "/v1/vars?filter=Items.x%20%3D%3D%20%221%22",
            "list-filter-nested",
        ),
        (
            "/v1/vars?prefix=none&filter=Path%20%3D%3D%20%22k%22",
            "list-filter-empty-page",
        ),
    ] {
        as_recorded(get(common::api(&store), uri).await, step).await;
    }
}

// req: VAR-001 (a filter that does not parse: the paginator's lead, then
// ronin's parser text, plan Q86)
#[tokio::test]
async fn a_bad_variable_filter() {
    let store = as_before_list();
    let r = get(common::api(&store), "/v1/vars?filter=CreateIndex%20%3E%201").await;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    let body = text(r).await;
    assert!(
        body.starts_with("failed to create result paginator: failed to read filter expression: "),
        "{body}"
    );
}

// req: VAR-001, BQ-1 (variable reads block on the variables table)
#[tokio::test]
async fn variable_reads_block() {
    let mut store = as_before_list();
    let api = common::api(&store);
    let waiting = tokio::spawn(get(api, "/v1/var/later?index=9&wait=5s"));
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut txn = store.txn(10).unwrap();
    txn.upsert_variable(var("default", "later", 10, 10, &[("x", "1")]));
    txn.commit();
    let r = waiting.await.unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(r.headers()["x-nomad-index"], "10");
    let list = get(common::api(&store), "/v1/vars?index=9").await;
    assert_eq!(list.headers()["x-nomad-index"], "10");
}

// req: VAR-001 (`a//b` is a 307 to the collapsed path, recorded
// `path-double-slash`; plan Q87)
#[tokio::test]
async fn a_double_slash_redirects() {
    let store = builtins();
    as_recorded(
        get(common::api(&store), "/v1/var/a//b").await,
        "path-double-slash",
    )
    .await;
    let r = get(common::api(&store), "/v1/var/a///b//?namespace=x").await;
    assert_eq!(r.status(), StatusCode::TEMPORARY_REDIRECT);
    assert_eq!(r.headers()["location"], "/v1/var/a/b/?namespace=x");
}

/// The recorded request of `step`: method, path (with `${var}` filled from
/// `vars`) and body.
fn request_of(step: &str, vars: &[(&str, String)]) -> (String, String, Option<String>) {
    let all: Value = serde_json::from_str(
        &std::fs::read_to_string(format!(
            "{}/../../fixtures/api/recorded/{SCENARIO}.json",
            env!("CARGO_MANIFEST_DIR")
        ))
        .unwrap(),
    )
    .unwrap();
    let s = all["steps"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == step)
        .unwrap();
    let mut path = s["request"]["path"].as_str().unwrap().to_owned();
    for (name, value) in vars {
        path = path.replace(&format!("${{{name}}}"), value);
    }
    // A JSON body is recorded parsed, any other as `{"text": …}`.
    let body = match &s["request"]["body"] {
        Value::Null => None,
        Value::Object(m) if m.len() == 1 && m.contains_key("text") => {
            Some(m["text"].as_str().unwrap().to_owned())
        }
        // Captured lock IDs are recorded as `<uuid:N>`.
        json => Some(filled(json).to_string()),
    };
    (
        s["request"]["method"].as_str().unwrap().to_owned(),
        path,
        body,
    )
}

/// Sends the recorded request of each of `steps` in order through `api`
/// and asserts each answer as recorded.
async fn replay(api: &ronin_http::Api, steps: &[&str], vars: &[(&str, String)]) {
    for step in steps {
        let (method, path, body) = request_of(step, vars);
        let r = common::send_raw(
            api.clone(),
            &method,
            &path,
            body.as_deref().unwrap_or_default().as_bytes(),
        )
        .await;
        as_recorded(r, step).await;
    }
}

/// The scenario's steps from its first write to its last delete.
const WRITE_STEPS: &[&str] = &[
    "create",
    "read",
    "update-body-path-ignored",
    "read-elsewhere",
    "no-items",
    "empty-items",
    "number-item",
    "not-json",
    "path-dot",
    "path-encoded-dot",
    "path-at",
    "path-trailing-slash",
    "path-double-slash",
    "path-nomad-other",
    "path-nomad-jobs",
    "path-odd-characters",
    "missing-namespace",
    "namespace-dev",
    "dev-variable",
    "delete-namespace-with-variables",
    "list",
    "list-prefix",
    "list-page",
    "list-next",
    "list-all",
    "list-filter-path",
    "list-filter-nested",
    "list-filter-empty-page",
    "cas-read",
    "cas-mismatch",
    "cas-match",
    "cas-create",
    "cas-missing",
    "delete-cas-mismatch",
    "delete",
    "delete-missing",
];

// req: VAR-001 (writes, paths, check-and-set and deletes as recorded, in
// the scenario's order against a dev agent's log; plan Q87–Q89, Q91)
#[tokio::test]
async fn variable_writes_match_the_recording() {
    let (api, _log) = common::writable_api_with_pools();
    replay(&api, &["list-empty"], &[]).await;
    replay(&api, WRITE_STEPS, &[("modify", "3".to_owned())]).await;
}

/// Bodies and queries of `PUT /v1/var/x`, and Go's texts for them.
const BODY_ERRORS: &[(&str, &str)] = &[
    (
        r#"{"Items": {"x": true}}"#,
        "json: cannot unmarshal bool into Go struct field .Items.x of type string",
    ),
    (
        r#"{"Items": {"x": [1]}}"#,
        "json: cannot unmarshal array into Go struct field .Items.x of type string",
    ),
    (
        r#"{"Items": {"x": {}}}"#,
        "json: cannot unmarshal object into Go struct field .Items.x of type string",
    ),
    (
        r#"{"Items": "x"}"#,
        "json: cannot unmarshal string into Go struct field .Items of type structs.VariableItems",
    ),
    (
        r#"{"Items": [1]}"#,
        "json: cannot unmarshal array into Go struct field .Items of type structs.VariableItems",
    ),
    (
        r#"{"Path": 1, "Items": {"x": "1"}}"#,
        "json: cannot unmarshal number into Go struct field .Path of type string",
    ),
    (
        r#"{"CreateIndex": "x", "Items": {"x": "1"}}"#,
        "json: cannot unmarshal string into Go struct field .CreateIndex of type uint64",
    ),
    (
        r#"{"CreateIndex": -1, "Items": {"x": "1"}}"#,
        "json: cannot unmarshal number -1 into Go struct field .CreateIndex of type uint64",
    ),
    (
        r#"{"ModifyTime": 1.5, "Items": {"x": "1"}}"#,
        "json: cannot unmarshal number 1.5 into Go struct field .ModifyTime of type int64",
    ),
    (
        r#"{"Lock": "x", "Items": {"x": "1"}}"#,
        "json: cannot unmarshal string into Go value of type struct { TTL interface {}; LockDelay interface {}; *structs.Alias }",
    ),
    (
        "true",
        "json: cannot unmarshal bool into Go value of type structs.VariableDecrypted",
    ),
    (
        "01",
        "json: cannot unmarshal number into Go value of type structs.VariableDecrypted",
    ),
    ("null", "variable missing required Items object"),
    ("{} x", "variable missing required Items object"),
    ("", "Request body is empty"),
    ("  ", "Request body is empty"),
    ("{", "unexpected EOF"),
    ("nul", "unexpected EOF"),
    (
        "?cas=abc",
        "can not parse cas: strconv.ParseUint: parsing \"abc\": invalid syntax",
    ),
    (
        "?cas=-1",
        "can not parse cas: strconv.ParseUint: parsing \"-1\": invalid syntax",
    ),
    (
        "?cas=",
        "can not parse cas: strconv.ParseUint: parsing \"\": invalid syntax",
    ),
    (
        "?cas=%2B5",
        "can not parse cas: strconv.ParseUint: parsing \"+5\": invalid syntax",
    ),
    (
        "?cas=99999999999999999999",
        "can not parse cas: strconv.ParseUint: parsing \"99999999999999999999\": value out of range",
    ),
    ("x", "invalid character 'x' looking for beginning of value"),
    (r#"{"a" 1}"#, "invalid character '1' after object key"),
    (
        r#"{"a": 1 "b"}"#,
        "invalid character '\"' after object key:value pair",
    ),
    ("[1 2]", "invalid character '2' after array element"),
    (
        "{1:2}",
        "invalid character '1' looking for beginning of object key string",
    ),
    ("[1,", "unexpected EOF"),
    (
        "1.x",
        "invalid character 'x' after decimal point in numeric literal",
    ),
    (
        "1ex",
        "invalid character 'x' in exponent of numeric literal",
    ),
    ("-x", "invalid character 'x' in numeric literal"),
    ("\"\\x\"", "invalid character 'x' in string escape code"),
    (
        "\"\\u12x4\"",
        "invalid character 'x' in \\u hexadecimal character escape",
    ),
    ("\"a\u{1}\"", "invalid character '\\x01' in string literal"),
    (
        "falsy",
        "invalid character 'y' in literal false (expecting 'e')",
    ),
];

// req: VAR-001 (a body field of the wrong type, a body that is not JSON:
// Go's decoder texts, plan Q88)
#[tokio::test]
async fn variable_body_errors_in_go_words() {
    let (api, _log) = common::writable_api_with_pools();
    for &(body, want) in BODY_ERRORS {
        // A `?…` case is a query on a good body.
        let (uri, body) = match body.strip_prefix('?') {
            Some(query) => (format!("/v1/var/x?{query}"), r#"{"Items": {"x": "1"}}"#),
            None => ("/v1/var/x".to_owned(), body),
        };
        let r = common::send_raw(api.clone(), "PUT", &uri, body.as_bytes()).await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(r.headers().get("x-nomad-index"), None, "{body}");
        assert_eq!(text(r).await, want, "{body}");
    }
}

// req: VAR-001 (fields Go decodes are taken when they fit their type,
// plan Q88)
#[tokio::test]
async fn fitting_body_fields_are_accepted() {
    let (api, _log) = common::writable_api_with_pools();
    let body = r#"{"CreateIndex": 5, "ModifyIndex": null, "CreateTime": -5, "ModifyTime": 7, "Path": "p", "Namespace": null, "Items": {"x": "1"}}"#;
    let r = common::send_raw(api, "PUT", "/v1/var/x", body.as_bytes()).await;
    assert_eq!(r.status(), StatusCode::OK);
    let v = common::json_of(r).await;
    assert_eq!(
        (v["Path"].as_str(), v["CreateIndex"].as_u64()),
        (Some("x"), Some(2))
    );
}

// req: VAR-001 (keys and values together up to 64 KiB are written, one
// byte more is refused at index 0; observed, plan Q88)
#[tokio::test]
async fn the_size_limit_is_64_kib() {
    let (api, _log) = common::writable_api_with_pools();
    let at = |n: usize| serde_json::json!({"Items": {"x": "a".repeat(n)}});
    let r = common::send(api.clone(), "PUT", "/v1/var/big", &at(65_535)).await;
    assert_eq!(r.status(), StatusCode::OK);
    let r = common::send(api.clone(), "PUT", "/v1/var/big", &at(65_536)).await;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    assert_eq!(r.headers()["x-nomad-index"], "0");
    assert_eq!(
        text(r).await,
        "RPC Error:: 400,variables are limited to 64KiB in total size"
    );
}

// req: VAR-001 (the body's namespace wins over the query's, `*` is
// refused, a `null` item is `""`, other fields are ignored; observed,
// plan Q88)
#[tokio::test]
async fn the_namespace_a_variable_is_written_to() {
    let (api, _log) = common::writable_api_with_pools();
    for (uri, body, want) in [
        (
            "/v1/var/q?namespace=a",
            r#"{"Namespace": "b", "Items": {"x": "1"}}"#,
            "b",
        ),
        (
            "/v1/var/q?namespace=a",
            r#"{"Namespace": "", "Items": {"x": "1"}}"#,
            "a",
        ),
        (
            "/v1/var/q?namespace=",
            r#"{"Items": {"x": "1"}}"#,
            "default",
        ),
        (
            "/v1/var/q",
            r#"{"Items": {"x": "1"}, "Namespace": null}"#,
            "default",
        ),
    ] {
        let r = common::send_raw(api.clone(), "PUT", uri, body.as_bytes()).await;
        assert_eq!(r.status(), StatusCode::OK, "{uri} {body}");
        assert_eq!(common::json_of(r).await["Namespace"], want, "{uri} {body}");
    }
    let r = common::send_raw(
        api.clone(),
        "PUT",
        "/v1/var/q",
        br#"{"items": {"x": null, "y": "2"}, "Items": null, "Items": {"z": "3"}, "Lock": null, "Other": 1}"#,
    )
    .await;
    assert_eq!(
        common::json_of(r).await["Items"],
        serde_json::json!({"z": "3"})
    );
    let r = common::send_raw(
        api.clone(),
        "PUT",
        "/v1/var/q",
        br#"{"items": {"x": null}, "Items": {"z": "3"}, "Lock": {}}"#,
    )
    .await;
    assert_eq!(
        common::json_of(r).await["Items"],
        serde_json::json!({"x": "", "z": "3"})
    );
    for method in ["PUT", "DELETE"] {
        let r = common::send_raw(
            api.clone(),
            method,
            "/v1/var/q?namespace=*",
            br#"{"Items": {"x": "1"}}"#,
        )
        .await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{method}");
        assert_eq!(r.headers()["x-nomad-index"], "0", "{method}");
        assert_eq!(
            text(r).await,
            "RPC Error:: 400,can not target wildcard (\"*\")namespace"
        );
        let r = common::send_raw(api.clone(), method, "/v1/var/a//b", b"").await;
        assert_eq!(r.status(), StatusCode::TEMPORARY_REDIRECT, "{method}");
        assert_eq!(r.headers()["location"], "/v1/var/a/b", "{method}");
    }
    for (uri, want) in [
        ("/v1/var/a.b", "RPC Error:: 400,invalid path \"a.b\""),
        (
            "/v1/var/x?cas=y",
            "can not parse cas: strconv.ParseUint: parsing \"y\": invalid syntax",
        ),
    ] {
        let r = common::send_raw(api.clone(), "DELETE", uri, b"").await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{uri}");
        assert_eq!(text(r).await, want, "{uri}");
    }
}

// req: VAR-001 (a filter with several selectors fails on its first,
// plan Q86)
#[tokio::test]
async fn a_filter_fails_on_its_first_selector() {
    let store = as_before_list();
    for filter in [
        "Path%20%3D%3D%20%22a%22%20and%20Namespace%20%3D%3D%20%22b%22",
        "Path%20%3D%3D%20%22a%22%20or%20Namespace%20%3D%3D%20%22b%22",
        "not%20Path%20%3D%3D%20%22a%22",
    ] {
        let r = get(common::api(&store), &format!("/v1/vars?filter={filter}")).await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{filter}");
        assert!(text(r).await.contains("/Path at part 0"), "{filter}");
    }
}

/// The scenario's lock steps, up to its lapse.
const LOCK_STEPS: &[&str] = &[
    "renew-missing",
    "release-missing",
    "lock-ttl-short",
    "lock-ttl-long",
    "lock-ttl-invalid",
    "lock-defaults",
    "lock-no-lock-object",
    "lock-long-ttl",
    "create-l",
    "renew-unlocked",
    "release-unlocked",
    "acquire",
    "read-locked",
    "acquire-again",
    "renew",
    "renew-wrong",
    "write-locked",
    "delete-locked",
    "release-with-items",
    "release-wrong",
    "release",
    "read-released",
    "acquire-after-release",
];

// req: VAR-001 (locks as recorded: acquire, the TTL bounds and defaults,
// renew and release with the right and a wrong ID, writes and deletes
// refused while locked; plan Q90)
#[tokio::test]
async fn locks_match_the_recording() {
    let (api, _log) = common::writable_api_with_pools();
    replay(&api, &["list-empty"], &[]).await;
    replay(&api, WRITE_STEPS, &[("modify", "3".to_owned())]).await;
    replay(&api, LOCK_STEPS, &[]).await;
}

// req: VAR-001 (lock durations: a number is nanoseconds, a negative TTL is
// out of range, a lock delay of zero takes the default; a plain write may
// not define a lock but its holder may write; observed, plan Q90)
#[tokio::test]
async fn lock_rules_observed() {
    let (api, _log) = common::writable_api_with_pools();
    let put = |uri: &'static str, body: &'static str| {
        let api = api.clone();
        async move { common::send_raw(api, "PUT", uri, body.as_bytes()).await }
    };
    let r = put(
        "/v1/var/n?lock-acquire",
        r#"{"Lock": {"TTL": 10000000000}}"#,
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
    let v = common::json_of(r).await;
    assert_eq!(v["Lock"]["TTL"], "10s");
    assert_eq!(v["Lock"]["LockDelay"], "15s");
    assert_eq!(v.get("Items"), None, "an acquire without items has none");
    let id = v["Lock"]["ID"].as_str().unwrap().to_owned();
    let r = put("/v1/var/m?lock-acquire", r#"{"Lock": {"TTL": "-10s"}}"#).await;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        text(r).await,
        "RPC Error:: 400,1 error occurred:\n\t* TTL must be between 10 seconds and 24 hours\n\n"
    );
    let r = put("/v1/var/m?lock-acquire&cas=0", r#"{"Items": {"x": "1"}}"#).await;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    assert_eq!(r.headers().get("x-nomad-index"), None);
    assert_eq!(text(r).await, "CAS can't be used with lock operations");
    let r = put(
        "/v1/var/m",
        r#"{"Items": {"x": "1"}, "Lock": {"TTL": "10s"}}"#,
    )
    .await;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    assert_eq!(r.headers()["x-nomad-index"], "0");
    assert_eq!(
        text(r).await,
        "RPC Error:: 400,RPC Error:: 400,variable should not contain lock definition"
    );
    // The holder writes, and its lock takes the defaults again.
    let body = format!(r#"{{"Items": {{"x": "2"}}, "Lock": {{"ID": "{id}"}}}}"#);
    let r = common::send_raw(api.clone(), "PUT", "/v1/var/n", body.as_bytes()).await;
    assert_eq!(r.status(), StatusCode::OK);
    let v = common::json_of(r).await;
    assert_eq!(
        (v["Lock"]["ID"].as_str(), v["Lock"]["TTL"].as_str()),
        (Some(id.as_str()), Some("15s"))
    );
    assert_eq!(v["Items"]["x"], "2");
    // `Lock: {}` on an unlocked variable takes a lock with the defaults.
    let r = put("/v1/var/o", r#"{"Items": {"x": "1"}, "Lock": {}}"#).await;
    assert_eq!(r.status(), StatusCode::OK);
    let v = common::json_of(r).await;
    assert_eq!(
        (v["Lock"]["TTL"].as_str(), v["Lock"]["LockDelay"].as_str()),
        (Some("15s"), Some("15s"))
    );
    // Other lock fields, and an ID that is no string, are not read.
    let r = put(
        "/v1/var/p?lock-acquire",
        r#"{"Lock": {"ttl": "10s", "Other": 1, "ID": 5, "LockDelay": null}}"#,
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
    let v = common::json_of(r).await;
    assert_eq!(
        (v["Lock"]["TTL"].as_str(), v["Lock"]["LockDelay"].as_str()),
        (Some("10s"), Some("15s"))
    );
    // ... and on a locked one it is no holder's.
    let r = put("/v1/var/o", r#"{"Items": {"x": "1"}, "Lock": {}}"#).await;
    assert_eq!(r.status(), StatusCode::CONFLICT);
}

// req: VAR-001 (a renew restarts the leader's lapse; once the lock is due,
// a renew is refused as if it were gone; plan Q90)
#[tokio::test]
async fn a_lapsed_lock_is_not_renewed() {
    let (api, _log, clock) = common::leading_api();
    let r = common::send_raw(
        api.clone(),
        "PUT",
        "/v1/var/l?lock-acquire",
        br#"{"Items": {"x": "1"}, "Lock": {"TTL": "10s", "LockDelay": "1s"}}"#,
    )
    .await;
    let id = common::json_of(r).await["Lock"]["ID"]
        .as_str()
        .unwrap()
        .to_owned();
    let renew = format!(r#"{{"Lock": {{"ID": "{id}"}}}}"#);
    let leader = api.leader.clone().unwrap();
    let tick = || leader.with(|l| l.tick_with(&api.reader().snapshot()));
    clock.advance(Duration::from_secs(20));
    let r = common::send_raw(api.clone(), "PUT", "/v1/var/l?lock-renew", renew.as_bytes()).await;
    assert_eq!(r.status(), StatusCode::OK);
    clock.advance(Duration::from_secs(20));
    tick();
    assert!(
        leader.with(|l| l.take_outbox().is_empty()),
        "renewed at 20 s: due at 41 s"
    );
    clock.advance(Duration::from_secs(1));
    tick();
    let r = common::send_raw(api.clone(), "PUT", "/v1/var/l?lock-renew", renew.as_bytes()).await;
    assert_eq!(r.status(), StatusCode::CONFLICT);
    assert_eq!(text(r).await, "variable doesn't hold a lock");
}

// req: VAR-001 (a majority that was lost is back, and the timers have not
// started over: a holder is not told that its lock is gone, but to try again)
#[tokio::test]
async fn a_renew_right_after_a_lost_majority_is_not_a_lost_lock() {
    let (api, _log, clock) = common::leading_api();
    let acquire = br#"{"Items": {"x": "1"}, "Lock": {"TTL": "10s", "LockDelay": "1s"}}"#;
    let r = common::send_raw(api.clone(), "PUT", "/v1/var/l?lock-acquire", acquire).await;
    let id = common::json_of(r).await["Lock"]["ID"].clone();
    let renew = format!(r#"{{"Lock": {{"ID": {id}}}}}"#);
    let leader = api.leader.clone().unwrap();
    clock.advance(Duration::from_secs(21));
    leader.with(|l| l.tick_with(&api.reader().snapshot()));
    leader.majority_back();
    let r = common::send_raw(api, "PUT", "/v1/var/l?lock-renew", renew.as_bytes()).await;
    assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(text(r).await, "No cluster leader");
}

// req: VAR-001, BQ-1 (a blocking read of one variable waits until that
// variable changes, not until any variable does; final review of H14)
#[tokio::test]
async fn a_blocking_read_waits_for_its_own_variable() {
    let mut store = as_before_list();
    let api = common::api(&store);
    // `a/b` answers at its own index 3; another variable changes at 10.
    let waiting = tokio::spawn(get(api, "/v1/var/a/b?index=3&wait=5s"));
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut txn = store.txn(10).unwrap();
    txn.upsert_variable(var("default", "other", 10, 10, &[("x", "1")]));
    txn.commit();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !waiting.is_finished(),
        "another variable's write does not answer"
    );
    let mut txn = store.txn(11).unwrap();
    txn.upsert_variable(var("default", "a/b", 2, 11, &[("x", "2")]));
    txn.commit();
    let r = waiting.await.unwrap();
    assert_eq!(r.headers()["x-nomad-index"], "11");
}

// req: VAR-001 (a body far over the 64 KiB limit is refused before it is
// buffered whole, with the item size refusal the reference answers: no
// 413, recorded `variables` `over-one-mib`, a body of 1 MiB + 1 byte; H23
// Task 114; any body over 1 MiB, before the handler's other checks,
// provisional, plan Q135)
#[tokio::test]
async fn an_oversized_body_is_refused_as_too_big() {
    let (api, _log) = common::writable_api_with_pools();
    let item = "a".repeat(ronin_http::variables::MAX_BODY);
    let body = format!(r#"{{"Items":{{"x":"{item}"}}}}"#);
    let r = common::send_raw(api.clone(), "PUT", "/v1/var/x", body.as_bytes()).await;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    assert_eq!(r.headers()["x-nomad-index"], "0");
    assert_eq!(r.headers()["content-type"], "text/plain; charset=utf-8");
    let vary: Vec<_> = r.headers().get_all("vary").iter().collect();
    assert_eq!(vary, ["Accept-Encoding", "Origin"]);
    assert_eq!(
        text(r).await,
        "RPC Error:: 400,variables are limited to 64KiB in total size"
    );
    // Any body over the limit, before the handler's other checks:
    // malformed, `namespace=*`, a `cas` that is no number (provisional,
    // plan Q135). Only the `Path` rejection, the `Query` rejection and the
    // `//` redirect come before it; the extractor rejections win over the
    // redirect.
    let over = vec![b'{'; ronin_http::variables::MAX_BODY + 1];
    for uri in ["/v1/var/x", "/v1/var/x?namespace=*", "/v1/var/x?cas=nope"] {
        let r = common::send_raw(api.clone(), "PUT", uri, &over).await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{uri}");
        assert_eq!(
            text(r).await,
            "RPC Error:: 400,variables are limited to 64KiB in total size",
            "{uri}"
        );
    }
    // At the limit the body is read and parsed: spaces alone are no item
    // size refusal.
    let body = vec![b' '; ronin_http::variables::MAX_BODY];
    let r = common::send_raw(api, "PUT", "/v1/var/x", &body).await;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    assert_ne!(
        text(r).await,
        "RPC Error:: 400,variables are limited to 64KiB in total size"
    );
}

// req: VAR-001 (a numeric TTL beyond u64 nanoseconds is out of range,
// observed: `1e20` is the TTL bounds error; H14 minor)
#[tokio::test]
async fn a_huge_numeric_ttl_is_out_of_range() {
    let (api, _log) = common::writable_api_with_pools();
    let r = common::send_raw(
        api,
        "PUT",
        "/v1/var/q?lock-acquire",
        br#"{"Lock": {"TTL": 1e20}}"#,
    )
    .await;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    assert_eq!(r.headers()["x-nomad-index"], "0");
    assert_eq!(
        text(r).await,
        "RPC Error:: 400,1 error occurred:\n\t* TTL must be between 10 seconds and 24 hours\n\n"
    );
}

// req: VAR-001 (the body is checked before the path, observed: `{}` on
// `a.b` is the missing items; encoded slashes are kept as written,
// observed: `a%2F%2Fb` is the path `a//b`; Go quotes the path in its
// error, observed; H14 minors)
#[tokio::test]
async fn paths_as_the_reference_takes_them() {
    let (api, _log) = common::writable_api_with_pools();
    let r = common::send_raw(api.clone(), "PUT", "/v1/var/a.b", b"{}").await;
    assert_eq!(text(r).await, "variable missing required Items object");
    for (uri, want) in [
        ("/v1/var/a%2F%2Fb", "a//b"),
        ("/v1/var/%2F", "/"),
        ("/v1/var/%2Fa", "/a"),
    ] {
        let r = common::send_raw(api.clone(), "PUT", uri, br#"{"Items": {"x": "1"}}"#).await;
        assert_eq!(r.status(), StatusCode::OK, "{uri}");
        assert_eq!(common::json_of(r).await["Path"], want, "{uri}");
        let r = get(api.clone(), uri).await;
        assert_eq!(r.status(), StatusCode::OK, "{uri}");
    }
    for (uri, want) in [
        ("/v1/var/a%00b", r#"RPC Error:: 400,invalid path "a\x00b""#),
        ("/v1/var/a%0Ab", r#"RPC Error:: 400,invalid path "a\nb""#),
        ("/v1/var/%C3%A4", r#"RPC Error:: 400,invalid path "ä""#),
        ("/v1/var/a%22b", r#"RPC Error:: 400,invalid path "a\"b""#),
    ] {
        let r = common::send_raw(api.clone(), "PUT", uri, br#"{"Items": {"x": "1"}}"#).await;
        assert_eq!(text(r).await, want, "{uri}");
    }
    let r = common::send_raw(
        api.clone(),
        "PUT",
        "/v1/var/q?lock-acquire",
        "{\"Lock\": {\"TTL\": \"a\\u0001\"}}".as_bytes(),
    )
    .await;
    assert_eq!(text(r).await, r#"time: invalid duration "a\x01""#);
}

/// `method uri` with `body` through the router, asking for gzip.
async fn gzipped(api: &ronin_http::Api, method: &str, uri: &str, body: &str) -> Response {
    use tower::ServiceExt as _;
    ronin_http::router(api.clone())
        .oneshot(
            axum::http::Request::builder()
                .method(method)
                .uri(uri)
                .header("accept-encoding", "gzip")
                .body(axum::body::Body::from(body.to_owned()))
                .unwrap(),
        )
        .await
        .unwrap()
}

/// The `Vary` lines of `r`, in order.
fn vary_lines(r: &Response) -> Vec<&str> {
    r.headers()
        .get_all("vary")
        .iter()
        .map(|v| v.to_str().unwrap())
        .collect()
}

// req: API-004 (every variables answer, success or error, carries `Vary:
// Accept-Encoding` and then `Vary: Origin`, compressed as any other; the
// `//` redirect only `Vary: Accept-Encoding`; recorded `variables.json`,
// `events.json`; plan Q135; the `DELETE /v1/vars` 405 recorded
// `list-delete`, H23 Task 114; the `POST /v1/var/x` 405 is ronin's own:
// 2.0.7 seems to take it as a write, `no-leader-paths.json`)
#[tokio::test]
async fn variables_answer_both_vary_values() {
    let (api, _log) = common::writable_api_with_pools();
    for (method, uri, body, status) in [
        ("PUT", "/v1/var/x", r#"{"Items": {"a": "b"}}"#, 200),
        ("GET", "/v1/var/x", "", 200),
        ("GET", "/v1/vars", "", 200),
        ("GET", "/v1/var/nope", "", 404),
        ("GET", "/v1/var/", "", 400),
        ("PUT", "/v1/var/y", "{", 400),
        ("PUT", "/v1/var/x?cas=1", r#"{"Items": {"a": "c"}}"#, 409),
        ("DELETE", "/v1/var/x", "", 204),
        ("DELETE", "/v1/vars", "", 405),
        // ronin's own: 2.0.7 answers the 400 `Request body is empty`.
        ("POST", "/v1/var/x", "", 405),
    ] {
        let r = gzipped(&api, method, uri, body).await;
        assert_eq!(r.status().as_u16(), status, "{method} {uri}");
        assert_eq!(
            vary_lines(&r),
            ["Accept-Encoding", "Origin"],
            "{method} {uri}"
        );
        assert_eq!(r.headers()["content-encoding"], "gzip", "{method} {uri}");
    }
    let r = gzipped(&api, "GET", "/v1/var/a//b", "").await;
    assert_eq!(r.status(), StatusCode::TEMPORARY_REDIRECT);
    assert_eq!(vary_lines(&r), ["Accept-Encoding"]);
    // An unknown path is no variables answer.
    let r = gzipped(&api, "GET", "/v1/nope", "").await;
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
    assert_eq!(vary_lines(&r), ["Accept-Encoding"]);
}

// req: VAR-001 (a path ending in `/` is a variable of its own: no
// redirect, no trimming; recorded `path-trailing-slash`, plan Q135)
#[tokio::test]
async fn a_trailing_slash_is_its_own_variable() {
    let (api, _log) = common::writable_api_with_pools();
    let items = serde_json::json!({"Items": {"x": "1"}});
    let r = common::send(api.clone(), "PUT", "/v1/var/a/b/", &items).await;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(common::json_of(r).await["Path"], "a/b/");
    let r = common::send(api.clone(), "PUT", "/v1/var/a/d", &items).await;
    assert_eq!(r.status(), StatusCode::OK);
    let list = common::json_of(get(api.clone(), "/v1/vars").await).await;
    let paths: Vec<&str> = list
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["Path"].as_str().unwrap())
        .collect();
    assert_eq!(paths, ["a/b/", "a/d"]);
    assert_eq!(
        get(api.clone(), "/v1/var/a/d/").await.status(),
        StatusCode::NOT_FOUND
    );
    let r = get(api.clone(), "/v1/var/a/b/").await;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(common::json_of(r).await["Path"], "a/b/");
}
