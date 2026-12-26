//! Filters and pages on the list routes (API-005, API-006; jobs HTTP API
//! plan Q33–Q35, Tasks 28 and 29).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use std::sync::Arc;

use axum::http::StatusCode;
use axum::response::Response;
use common::{get, json_of, send, text};
use ronin_http::Api;
use ronin_http::evals::ERR_BROKER_ENABLED;
use ronin_http::listing::{
    ERR_BAD_FILTER, ERR_FILTER_SLOW, FILTER_WAIT, ListQuery, Listing, list_page,
};
use ronin_http::variables::ERR_FILTER_PARSE;
use ronin_server::commit::Write;
use ronin_server::log::{LocalLog, Log as _};
use ronin_state::StateStore;
use ronin_structs::{Allocation, Evaluation, Job, Node};
use serde_json::{Value, json};

/// Two jobs, allocations and nodes, and three evaluations, at index 5.
fn store() -> StateStore {
    let mut store = StateStore::new();
    let mut txn = store.txn(5).unwrap();
    for (id, priority) in [("api", 50), ("web", 70)] {
        txn.upsert_job(Job {
            id: id.into(),
            name: id.into(),
            namespace: "default".into(),
            r#type: "service".into(),
            status: "running".into(),
            priority,
            ..Default::default()
        });
    }
    for (id, status) in [("a1", "running"), ("a2", "failed")] {
        txn.upsert_alloc(Allocation {
            id: id.into(),
            namespace: "default".into(),
            job_id: "web".into(),
            client_status: status.into(),
            ..Default::default()
        });
    }
    for (id, eligibility) in [("n1", "eligible"), ("n2", "ineligible")] {
        txn.upsert_node(Node {
            id: id.into(),
            scheduling_eligibility: eligibility.into(),
            ..Default::default()
        });
    }
    for (id, trigger) in [
        ("e1", "job-register"),
        ("e2", "node-update"),
        ("e3", "job-register"),
    ] {
        txn.upsert_eval(Evaluation {
            id: id.into(),
            namespace: "default".into(),
            triggered_by: trigger.into(),
            ..Default::default()
        });
    }
    txn.commit();
    store
}

/// The `key` of each item `uri` lists.
async fn listed(uri: &str, key: &str) -> Vec<String> {
    let r = get(common::api(&store()), uri).await;
    assert_eq!(r.status(), StatusCode::OK, "{uri}");
    json_of(r)
        .await
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v[key].as_str().unwrap().to_owned())
        .collect()
}

/// `filter` escaped for a query string.
fn q(filter: &str) -> String {
    filter
        .replace('%', "%25")
        .replace(' ', "%20")
        .replace('"', "%22")
        .replace('=', "%3D")
        .replace('&', "%26")
}

// req: API-005 (every list route filters what it answers)
#[tokio::test]
async fn every_list_filters() {
    assert_eq!(
        listed(&format!("/v1/jobs?filter={}", q("Priority == 70")), "ID").await,
        ["web"]
    );
    assert_eq!(
        listed(
            &format!("/v1/allocations?filter={}", q("ClientStatus == \"failed\"")),
            "ID"
        )
        .await,
        ["a2"]
    );
    assert_eq!(
        listed(
            &format!(
                "/v1/nodes?filter={}",
                q("SchedulingEligibility == eligible")
            ),
            "ID"
        )
        .await,
        ["n1"]
    );
    assert_eq!(
        listed(
            &format!(
                "/v1/evaluations?filter={}",
                q("TriggeredBy != \"job-register\"")
            ),
            "ID"
        )
        .await,
        ["e2"]
    );
    let r = get(
        common::api(&store()),
        &format!(
            "/v1/evaluations/count?filter={}",
            q("TriggeredBy == job-register")
        ),
    )
    .await;
    assert_eq!(json_of(r).await["Count"], 2, "count counts the matches");
}

// req: API-005 (a filter that does not parse or evaluate is a 400 and no
// list)
#[tokio::test]
async fn a_bad_filter_is_400() {
    for (uri, filter) in [
        ("/v1/jobs", "Priority =="),
        ("/v1/jobs", "Priority == fifty"),
        ("/v1/allocations", "ClientStatus matches \"(\""),
        ("/v1/nodes", "(SchedulingEligibility == eligible"),
        ("/v1/evaluations", "TriggeredBy in Priority"),
        ("/v1/evaluations/count", "Priority == fifty"),
    ] {
        let r = get(
            common::api(&store()),
            &format!("{uri}?filter={}", q(filter)),
        )
        .await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{uri} {filter}");
        let body = text(r).await;
        assert!(
            body.starts_with("invalid filter expression: "),
            "{uri} {filter}: {body}"
        );
    }
}

// req: API-005 (an empty filter filters nothing)
#[tokio::test]
async fn an_empty_filter_filters_nothing() {
    for (uri, n) in [
        ("/v1/jobs", 2),
        ("/v1/allocations", 2),
        ("/v1/nodes", 2),
        ("/v1/evaluations", 3),
    ] {
        for query in ["?filter=", "?filter"] {
            let r = get(common::api(&store()), &format!("{uri}{query}")).await;
            assert_eq!(r.status(), StatusCode::OK, "{uri}{query}");
            let v: Value = json_of(r).await;
            assert_eq!(v.as_array().unwrap().len(), n, "{uri}{query}");
        }
    }
}

// req: API-006 (a list answer names its next page in X-Nomad-NextToken,
// only when there is one)
#[test]
fn json_list_names_the_next_page() {
    use ronin_http::listing::{HEADER_NEXT_TOKEN, json_list};
    let r = json_list(3, true, &[], Some("e4")).unwrap();
    assert_eq!(r.headers()[HEADER_NEXT_TOKEN], "e4");
    assert_eq!(r.headers()["x-nomad-index"], "3");
    assert!(
        json_list(3, true, &[], None)
            .unwrap()
            .headers()
            .get(HEADER_NEXT_TOKEN)
            .is_none()
    );
}

// req: API-006 (a next token that is no header value is an error, not a
// silently last page)
#[test]
fn a_token_that_is_no_header_value_is_an_error() {
    use ronin_http::listing::{ERR_BAD_NEXT_TOKEN, json_list};
    let err = json_list(3, true, &[], Some("a\u{1}b")).unwrap_err();
    assert_eq!(err.to_string(), ERR_BAD_NEXT_TOKEN);
}

async fn listing(q: &ListQuery) -> Listing<'_> {
    Listing::of(q).await.unwrap()
}

/// An item that counts how often it is serialized.
struct Counted(std::sync::Arc<std::sync::atomic::AtomicUsize>, u64);

impl serde::Serialize for Counted {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        serde_json::json!({ "N": self.1 }).serialize(s)
    }
}

// req: API-006 (only what is answered or filtered is serialized: a page
// without a filter serializes its own items, a count none)
#[tokio::test]
async fn only_answered_items_are_serialized() {
    use ronin_http::listing::count_matching;
    use std::sync::atomic::{AtomicUsize, Ordering};
    const N: &[&str] = &["N"];
    let n = std::sync::Arc::new(AtomicUsize::new(0));
    let items = |n: &std::sync::Arc<AtomicUsize>| -> Vec<(Vec<String>, Counted)> {
        (1..=5)
            .map(|i| (vec![format!("k{i}")], Counted(n.clone(), i)))
            .collect()
    };
    let paged = ListQuery {
        per_page: Some(2),
        next_token: Some("k2".into()),
        ..ListQuery::default()
    };
    let (page, next) = list_page(items(&n), &listing(&paged).await, N).unwrap();
    assert_eq!(
        page,
        vec![serde_json::json!({"N": 2}), serde_json::json!({"N": 3})]
    );
    assert_eq!(next.as_deref(), Some("k4"));
    assert_eq!(n.swap(0, Ordering::SeqCst), 2, "the page's items only");

    let reversed = ListQuery {
        reverse: true,
        ..paged.clone()
    };
    let (page, next) = list_page(items(&n), &listing(&reversed).await, N).unwrap();
    assert_eq!(
        page,
        vec![serde_json::json!({"N": 2}), serde_json::json!({"N": 1})]
    );
    assert_eq!(next, None);
    assert_eq!(n.swap(0, Ordering::SeqCst), 2);

    let filtered = ListQuery {
        filter: Some("N != 3".into()),
        ..paged
    };
    let (page, next) = list_page(items(&n), &listing(&filtered).await, N).unwrap();
    assert_eq!(
        page,
        vec![serde_json::json!({"N": 2}), serde_json::json!({"N": 4})]
    );
    assert_eq!(next.as_deref(), Some("k5"));
    assert_eq!(
        n.swap(0, Ordering::SeqCst),
        5,
        "a filter reads every item once"
    );

    let none = ListQuery::default();
    let all: Vec<Counted> = items(&n).into_iter().map(|(_, c)| c).collect();
    assert_eq!(count_matching(&all, &listing(&none).await, N).unwrap(), 5);
    assert_eq!(
        n.swap(0, Ordering::SeqCst),
        0,
        "a count without a filter reads none"
    );
    let odd = ListQuery {
        filter: Some("N != 2 and N != 4".into()),
        ..ListQuery::default()
    };
    assert_eq!(count_matching(&all, &listing(&odd).await, N).unwrap(), 3);
    assert_eq!(n.swap(0, Ordering::SeqCst), 5);
    let bad = ListQuery {
        filter: Some("N matches x".into()),
        ..ListQuery::default()
    };
    assert!(count_matching(&all, &listing(&bad).await, N).is_err());
    assert!(list_page(items(&n), &listing(&bad).await, N).is_err());
}

mod paging {
    use super::*;
    use ronin_http::listing::HEADER_NEXT_TOKEN;

    /// Evaluations e1…e5 created at 10…50, and allocations ok1, f1, ok2,
    /// f2, ok3, f3 (the f* failed) created at 1…6, at index 60.
    fn many() -> StateStore {
        let mut store = StateStore::new();
        let mut txn = store.txn(60).unwrap();
        for i in 1..=5 {
            txn.upsert_eval(Evaluation {
                id: format!("e{i}"),
                namespace: "default".into(),
                create_index: i * 10,
                ..Default::default()
            });
        }
        for (i, (id, status)) in [
            ("ok1", "running"),
            ("f1", "failed"),
            ("ok2", "running"),
            ("f2", "failed"),
            ("ok3", "running"),
            ("f3", "failed"),
        ]
        .into_iter()
        .enumerate()
        {
            txn.upsert_alloc(Allocation {
                id: id.into(),
                namespace: "default".into(),
                client_status: status.into(),
                create_index: u64::try_from(i).unwrap() + 1,
                ..Default::default()
            });
        }
        txn.commit();
        store
    }

    /// The IDs of the page `uri` answers over `store`, and its token.
    async fn page(store: &StateStore, uri: &str) -> (Vec<String>, Option<String>) {
        let r = get(common::api(store), uri).await;
        assert_eq!(r.status(), StatusCode::OK, "{uri}");
        let token = r
            .headers()
            .get(HEADER_NEXT_TOKEN)
            .map(|v| v.to_str().unwrap().to_owned());
        let ids = json_of(r)
            .await
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["ID"].as_str().unwrap().to_owned())
            .collect();
        (ids, token)
    }

    // req: API-006 (pages follow the token, and together are the list)
    #[tokio::test]
    async fn pages_follow_the_next_token() {
        let store = many();
        let (p1, t1) = page(&store, "/v1/evaluations?per_page=2").await;
        assert_eq!(p1, ["e1", "e2"]);
        assert_eq!(t1.as_deref(), Some("30.e3"));
        let (p2, t2) = page(&store, "/v1/evaluations?per_page=2&next_token=30.e3").await;
        assert_eq!(p2, ["e3", "e4"]);
        assert_eq!(t2.as_deref(), Some("50.e5"));
        let (p3, t3) = page(&store, "/v1/evaluations?per_page=2&next_token=50.e5").await;
        assert_eq!(p3, ["e5"]);
        assert_eq!(t3, None);
        let (all, none) = page(&store, "/v1/evaluations").await;
        assert_eq!([p1, p2, p3].concat(), all);
        assert_eq!(none, None);
    }

    // req: API-006 (reverse lists the other way, paged the same)
    #[tokio::test]
    async fn reverse_pages() {
        let store = many();
        let (p1, t1) = page(&store, "/v1/evaluations?per_page=2&reverse=true").await;
        assert_eq!(p1, ["e5", "e4"]);
        assert_eq!(t1.as_deref(), Some("30.e3"));
        let (p2, t2) = page(
            &store,
            "/v1/evaluations?per_page=2&reverse=true&next_token=30.e3",
        )
        .await;
        assert_eq!(p2, ["e3", "e2"]);
        assert_eq!(t2.as_deref(), Some("10.e1"));
        let (p3, t3) = page(
            &store,
            "/v1/evaluations?per_page=2&reverse=true&next_token=10.e1",
        )
        .await;
        assert_eq!(p3, ["e1"]);
        assert_eq!(t3, None);
        let (all, _) = page(&store, "/v1/evaluations?reverse=true").await;
        assert_eq!(all, ["e5", "e4", "e3", "e2", "e1"]);
    }

    // req: API-006 (a token whose item went away continues after it)
    #[tokio::test]
    async fn a_token_of_a_deleted_item_continues() {
        let mut store = many();
        let (_, token) = page(&store, "/v1/evaluations?per_page=2").await;
        assert_eq!(token.as_deref(), Some("30.e3"));
        let mut txn = store.txn(61).unwrap();
        txn.delete_eval("e3");
        txn.commit();
        let (p2, t2) = page(&store, "/v1/evaluations?per_page=2&next_token=30.e3").await;
        assert_eq!(p2, ["e4", "e5"]);
        assert_eq!(t2, None);
        let (back, _) = page(&store, "/v1/evaluations?reverse=true&next_token=30.e3").await;
        assert_eq!(back, ["e2", "e1"], "and backwards, before it");
    }

    // req: API-005, API-006 (filtering comes first: a page holds matches)
    #[tokio::test]
    async fn filter_then_page() {
        let store = many();
        let filter = q("ClientStatus == \"failed\"");
        let (p1, t1) = page(
            &store,
            &format!("/v1/allocations?filter={filter}&per_page=2"),
        )
        .await;
        assert_eq!(p1, ["f1", "f2"]);
        assert_eq!(t1.as_deref(), Some("6.f3"));
        let (p2, t2) = page(
            &store,
            &format!("/v1/allocations?filter={filter}&per_page=2&next_token=6.f3"),
        )
        .await;
        assert_eq!(p2, ["f3"]);
        assert_eq!(t2, None);
    }

    // req: API-006 (evaluations, allocations and deployments list by
    // CreateIndex, then ID, not by ID: plan Q62, lists.toml)
    #[tokio::test]
    async fn lists_order_by_create_index() {
        let mut store = StateStore::new();
        let mut txn = store.txn(9).unwrap();
        for (id, create_index) in [("aa", 7), ("bb", 3), ("cc", 3)] {
            txn.upsert_eval(Evaluation {
                id: id.into(),
                namespace: "default".into(),
                create_index,
                ..Default::default()
            });
            txn.upsert_alloc(Allocation {
                id: id.into(),
                namespace: "default".into(),
                create_index,
                ..Default::default()
            });
        }
        txn.commit();
        for uri in ["/v1/evaluations", "/v1/allocations"] {
            let (ids, _) = page(&store, uri).await;
            assert_eq!(ids, ["bb", "cc", "aa"], "{uri}");
            let (ids, token) = page(&store, &format!("{uri}?per_page=1")).await;
            assert_eq!(
                (ids, token.as_deref()),
                (vec!["bb".to_owned()], Some("3.cc"))
            );
        }
    }

    // req: API-006 (a token's index compares as a number; a token without a
    // `.` starts at its index; one that is no number is an empty page:
    // lists.toml steps *-token-far, *-token-index-only, *-token-no-number)
    #[tokio::test]
    async fn token_forms() {
        let store = many();
        for (token, want) in [
            ("9.z", vec!["e1", "e2", "e3", "e4", "e5"]),
            ("100.a", vec![]),
            ("100000.a", vec![]),
            ("30", vec!["e3", "e4", "e5"]),
            ("x", vec![]),
            ("e3", vec![]),
            ("-1.e1", vec![]),
        ] {
            let (ids, _) = page(&store, &format!("/v1/evaluations?next_token={token}")).await;
            assert_eq!(ids, want, "{token}");
        }
        let (ids, _) = page(&store, "/v1/evaluations?reverse=true&next_token=x").await;
        assert_eq!(ids, Vec::<String>::new());
        let (ids, _) = page(&store, "/v1/evaluations?reverse=true&next_token=30").await;
        assert_eq!(
            ids,
            ["e2", "e1"],
            "reversed, `30` (= 30.\"\") is below 30.e3"
        );
    }

    // req: API-006 (jobs and nodes keep their ID order and ID tokens)
    #[tokio::test]
    async fn job_and_node_lists_keep_id_order() {
        let mut store = StateStore::new();
        let mut txn = store.txn(9).unwrap();
        for (id, create_index) in [("aa", 7), ("bb", 3)] {
            txn.upsert_node(Node {
                id: id.into(),
                create_index,
                ..Default::default()
            });
            txn.upsert_job(Job {
                id: id.into(),
                name: id.into(),
                namespace: "default".into(),
                r#type: "service".into(),
                create_index,
                ..Default::default()
            });
        }
        txn.commit();
        for uri in ["/v1/nodes", "/v1/jobs"] {
            let (ids, token) = page(&store, &format!("{uri}?per_page=1")).await;
            assert_eq!(
                (ids, token.as_deref()),
                (vec!["aa".to_owned()], Some("bb")),
                "{uri}"
            );
        }
    }

    // req: API-006 (jobs across namespaces page by `<namespace>.<id>`)
    #[tokio::test]
    async fn jobs_across_namespaces_page() {
        let mut store = StateStore::new();
        let mut txn = store.txn(5).unwrap();
        for (ns, id) in [
            ("default", "api"),
            ("default", "web"),
            ("default-x", "api"),
            ("other", "a.b"),
            ("other", "api"),
        ] {
            txn.upsert_job(Job {
                id: id.into(),
                namespace: ns.into(),
                ..Default::default()
            });
        }
        txn.commit();
        let mut seen = Vec::new();
        let mut tokens = Vec::new();
        let mut next: Option<String> = None;
        for _ in 0..10 {
            let uri = match &next {
                None => "/v1/jobs?namespace=*&per_page=1".to_owned(),
                Some(t) => format!("/v1/jobs?namespace=*&per_page=1&next_token={t}"),
            };
            let r = get(common::api(&store), &uri).await;
            next = r
                .headers()
                .get(HEADER_NEXT_TOKEN)
                .map(|v| v.to_str().unwrap().to_owned());
            let body = json_of(r).await;
            let item = &body.as_array().unwrap()[0];
            seen.push(format!(
                "{}/{}",
                item["Namespace"].as_str().unwrap(),
                item["ID"].as_str().unwrap()
            ));
            match &next {
                Some(t) => tokens.push(t.clone()),
                None => break,
            }
        }
        assert!(next.is_none(), "the pages end");
        assert_eq!(
            seen,
            [
                "default/api",
                "default/web",
                "default-x/api",
                "other/a.b",
                "other/api"
            ],
            "namespace, then ID, though `-` sorts before `.`"
        );
        assert_eq!(
            tokens,
            ["default.web", "default-x.api", "other.a.b", "other.api"]
        );
        let mut solo = StateStore::new();
        let mut txn = solo.txn(5).unwrap();
        for id in ["a.a", "a.b", "api"] {
            txn.upsert_job(Job {
                id: id.into(),
                namespace: "default".into(),
                ..Default::default()
            });
        }
        txn.commit();
        let (ids, _) = page(&solo, "/v1/jobs?next_token=a.b").await;
        assert_eq!(
            ids,
            ["a.b", "api"],
            "one namespace: the token is the whole ID"
        );
        let (one, t) = page(&store, "/v1/jobs?per_page=1").await;
        assert_eq!(one, ["api"], "one namespace: IDs");
        assert_eq!(t.as_deref(), Some("web"), "one namespace: IDs");
    }

    // req: API-006 (per_page 0 is everything; a malformed one is a 400;
    // count ignores the page)
    #[tokio::test]
    async fn per_page_edges() {
        let store = many();
        let (all, t) = page(&store, "/v1/evaluations?per_page=0").await;
        assert_eq!((all.len(), t), (5, None));
        let (exact, t) = page(&store, "/v1/evaluations?per_page=5").await;
        assert_eq!((exact.len(), t), (5, None), "no token when nothing follows");
        let r = get(common::api(&store), "/v1/evaluations?per_page=x").await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
        let r = get(common::api(&store), "/v1/evaluations/count?per_page=1").await;
        assert_eq!(json_of(r).await["Count"], 5, "count ignores paging");
    }
}

/// Q132's text for an unknown first selector part `field`.
fn unknown_field(field: &str) -> String {
    format!(
        "failed to read result page: error finding value in datum: /{field} at part 0: couldn't find key: struct field with name \"{field}\""
    )
}

// req: API-003 (a filter naming a field the listed type does not have is
// a 400 with go-bexpr's text, recorded `backlog` `filter-jobs-unknown`
// and `filter-evaluations-unknown`; the known fields are the full type's,
// not the stub's: `backlog-client` `allocations-filter-stub-key`)
#[tokio::test]
async fn an_unknown_filter_field_is_a_400() {
    for (uri, filter, field) in [
        ("/v1/jobs", "Bogus == \"pending\"", "Bogus"),
        ("/v1/evaluations", "Nope == \"x\"", "Nope"),
        ("/v1/evaluations/count", "Nope == \"x\"", "Nope"),
        ("/v1/allocations", "JobVersion == 0", "JobVersion"),
        // `JobSummary` is a key of the job stub, not of the job.
        ("/v1/jobs", "JobSummary is empty", "JobSummary"),
        // The first unknown selector the evaluation meets.
        ("/v1/jobs", "Priority == 50 and Nope == 1", "Nope"),
        ("/v1/nodes", "Nope is empty", "Nope"),
    ] {
        let r = get(
            common::api(&store()),
            &format!("{uri}?filter={}", q(filter)),
        )
        .await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{uri} {filter}");
        assert_eq!(text(r).await, unknown_field(field), "{uri} {filter}");
    }
    // A known field filters as before (recorded `filter-jobs-match`), and
    // a nested part of a known field is no error.
    assert_eq!(
        listed(&format!("/v1/jobs?filter={}", q("ID == \"web\"")), "ID").await,
        ["web"]
    );
}

/// Jobs, allocations and nodes whose full objects carry fields their
/// stubs lack: `api` has task groups and `Meta`, its allocation `a1`
/// carries it at version 0, and node `n1` has attributes; all in the pool
/// `default`.
fn full_store() -> StateStore {
    let mut store = StateStore::new();
    let mut txn = store.txn(5).unwrap();
    let api = Job {
        id: "api".into(),
        name: "api".into(),
        namespace: "default".into(),
        node_pool: "default".into(),
        r#type: "service".into(),
        task_groups: Some(vec![ronin_structs::TaskGroup {
            name: "g".into(),
            ..Default::default()
        }]),
        ..Default::default()
    };
    txn.upsert_job(api.clone());
    txn.upsert_job(Job {
        id: "web".into(),
        name: "web".into(),
        task_groups: None,
        ..api.clone()
    });
    for (id, job) in [("a1", Some(Box::new(api))), ("a2", None)] {
        txn.upsert_alloc(Allocation {
            id: id.into(),
            namespace: "default".into(),
            job_id: "api".into(),
            job,
            ..Default::default()
        });
    }
    for (id, attributes) in [
        (
            "n1",
            Some(indexmap::IndexMap::from([(
                "kernel.name".to_owned(),
                "linux".to_owned(),
            )])),
        ),
        ("n2", None),
    ] {
        txn.upsert_node(Node {
            id: id.into(),
            node_pool: "default".into(),
            attributes,
            ..Default::default()
        });
    }
    txn.commit();
    store
}

// req: API-005 (a filter runs over the full object, not the stub the list
// answers: a field only the full object carries filters, and the answer
// is still the stub; plan Q132, recorded `backlog-client`
// `allocations-filter-stub-key`)
#[tokio::test]
async fn a_filter_reads_the_full_object() {
    let store = full_store();
    let ids = async |uri: &str| {
        let r = get(common::api(&store), uri).await;
        assert_eq!(r.status(), StatusCode::OK, "{uri}");
        let list = json_of(r).await;
        list.as_array()
            .unwrap()
            .iter()
            .map(|v| {
                (
                    v["ID"].as_str().unwrap().to_owned(),
                    v.get("Job").is_some() || v.get("TaskGroups").is_some(),
                )
            })
            .collect::<Vec<_>>()
    };
    let stub = |id: &str| (id.to_owned(), false);
    for (uri, filter, want) in [
        ("/v1/allocations", "Job.Version == 0", vec![stub("a1")]),
        ("/v1/allocations", "Job.Version == 1", vec![]),
        ("/v1/jobs", "TaskGroups is not empty", vec![stub("api")]),
        (
            "/v1/nodes",
            "Attributes[\"kernel.name\"] == linux",
            vec![stub("n1")],
        ),
        (
            "/v1/node/pool/default/nodes",
            "Attributes is empty",
            vec![stub("n2")],
        ),
        (
            "/v1/node/pool/default/jobs",
            "TaskGroups is empty",
            vec![stub("web")],
        ),
    ] {
        assert_eq!(
            ids(&format!("{uri}?filter={}", q(filter))).await,
            want,
            "{uri} {filter}"
        );
    }
}

// req: API-005 (a field the item type has but an item leaves out, an
// `omitempty` key, is no error: it has no value there; the recorded
// `jobs` step filters on `ParentID == ""`)
#[tokio::test]
async fn an_optional_field_left_out_is_no_error() {
    // `ParentID` is set on no job: every job matches `== ""`.
    assert_eq!(
        listed(&format!("/v1/jobs?filter={}", q("ParentID == \"\"")), "ID").await,
        ["api", "web"]
    );
    // `DeploymentID` and `NextEval` are left out of every evaluation
    // stored here (omitempty), and known to the type.
    assert_eq!(
        listed(
            &format!("/v1/evaluations?filter={}", q("DeploymentID is empty")),
            "ID"
        )
        .await,
        ["e1", "e2", "e3"]
    );
    assert_eq!(
        listed(
            &format!("/v1/evaluations?filter={}", q("NextEval == \"x\"")),
            "ID"
        )
        .await,
        Vec::<String>::new()
    );
    // An empty list answers `[]` whatever its filter names.
    let r = get(
        common::api(&StateStore::new()),
        &format!("/v1/jobs?filter={}", q("Bogus == 1")),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
}

/// A writable API whose broker is paused, over `n` evaluations with a long
/// text, and a filter whose 16 searches fail only after the whole text.
async fn slow_to_filter(n: usize) -> (Api, Arc<LocalLog>, String) {
    let (api, log) = common::writable_api();
    let eval = |n| {
        Arc::new(Evaluation {
            id: format!("00000000-0000-0000-0000-{n:012}"),
            namespace: "default".into(),
            status_description: "a".repeat(1050),
            ..Default::default()
        })
    };
    let evals = Write::Evaluations((0..n).map(eval).collect());
    log.write(evals).await.unwrap();
    let paused = json!({"SchedulerAlgorithm": "binpack", "PauseEvalBroker": true});
    let uri = "/v1/operator/scheduler/configuration";
    let r = send(api.clone(), "PUT", uri, &paused).await;
    assert_eq!(r.status(), StatusCode::OK);
    let term = |n| format!(r"StatusDescription matches `[ -~][ -~]{{{n}}}[\x01-\x05]`");
    let filter = (1000..1016).map(term).collect::<Vec<_>>().join(" or ");
    (api, log, filter)
}

/// The three ways to filter evaluations with `filter`: a list, a count and a
/// delete.
fn filtering(api: &Api, filter: &str) -> [impl Future<Output = Response> + Send + use<>; 3] {
    let encoded = filter.bytes().map(|b| format!("%{b:02X}"));
    let query = encoded.collect::<Vec<_>>().concat();
    let requests = [
        ("GET", format!("/v1/evaluations?filter={query}"), json!({})),
        (
            "GET",
            format!("/v1/evaluations/count?filter={query}"),
            json!({}),
        ),
        (
            "DELETE",
            "/v1/evaluations".into(),
            json!({"Filter": filter}),
        ),
    ];
    requests.map(|(method, uri, body)| {
        let api = api.clone();
        async move { send(api, method, &uri, &body).await }
    })
}

// req: API-005, RFT-002 (raft restore, Task 7: a filter that is not done after
// 10 s is a 400, in a list, a count and a delete, which deletes nothing)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_filter_that_takes_too_long_is_ended() {
    let (api, log, filter) = slow_to_filter(SLOW_EVALS).await;
    let started = std::time::Instant::now();
    for answer in filtering(&api, &filter).map(tokio::spawn) {
        let r = answer.await.unwrap();
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
        assert_eq!(text(r).await, ERR_FILTER_SLOW);
    }
    let took = started.elapsed().as_secs();
    assert!((10..20).contains(&took), "{took}");
    assert_eq!(log.reader().snapshot().evals().count(), SLOW_EVALS);
}

const SLOW_EVALS: usize = 100;

/// Takes every turn to evaluate a filter that is free. The turns are the
/// process's: a test that takes them needs one of its own, as nextest gives.
async fn all_turns(q: &ListQuery) -> Vec<Listing<'_>> {
    let mut held = Vec::new();
    while let Ok(l) = Listing::of(q).await {
        held.push(l);
    }
    held
}

/// Cannot be serialized for a filter.
struct Panics;

impl serde::Serialize for Panics {
    fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
        panic!("not serializable")
    }
}

// req: API-005, RFT-002 (raft restore, Task 7: half the machine's cores
// evaluate filters at once; the wait for a turn counts towards the 10 s, a
// request without a filter does not wait, and a turn comes back from a request
// that panicked or whose client went away)
#[tokio::test(start_paused = true)]
async fn a_filter_waits_for_its_turn() {
    let (api, log, _) = slow_to_filter(2).await;
    let filter = r#"StatusDescription != """#;
    let query = ListQuery {
        filter: Some(filter.into()),
        ..ListQuery::default()
    };
    let mut held = all_turns(&query).await;
    let turns = held.len();
    let cores = std::thread::available_parallelism().unwrap().get();
    assert_eq!(turns, (cores / 2).max(1));
    // It took 10 s to find that no more are free.
    let items = vec![(vec!["k".to_owned()], json!({"StatusDescription": "x"}))];
    let slow = list_page(items, &held[0], &["StatusDescription"]).unwrap_err();
    assert_eq!(slow.to_string(), ERR_FILTER_SLOW);
    for answer in filtering(&api, filter) {
        let started = tokio::time::Instant::now();
        let r = answer.await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
        assert_eq!(text(r).await, ERR_FILTER_SLOW);
        assert_eq!(started.elapsed(), FILTER_WAIT);
    }
    assert_eq!(log.reader().snapshot().evals().count(), 2);
    // Parsed, not evaluated.
    let started = tokio::time::Instant::now();
    let r = get(api.clone(), "/v1/vars?filter=Path+is+empty").await;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    assert_eq!(text(r).await, ERR_FILTER_SLOW);
    assert_eq!(started.elapsed(), FILTER_WAIT);
    let started = tokio::time::Instant::now();
    for uri in ["/v1/evaluations", "/v1/evaluations/count?filter="] {
        assert_eq!(get(api.clone(), uri).await.status(), StatusCode::OK);
    }
    assert_eq!(started.elapsed(), std::time::Duration::ZERO);

    let [gone, ..] = filtering(&api, filter);
    let gone = tokio::spawn(gone);
    tokio::task::yield_now().await;
    gone.abort();
    assert!(gone.await.unwrap_err().is_cancelled());
    drop(held.pop());
    let panicked = tokio::spawn({
        let query = query.clone();
        async move {
            let items = vec![(vec!["k".to_owned()], Panics)];
            let l = listing(&query).await;
            list_page(items, &l, &["StatusDescription"]).map(drop)
        }
    });
    assert!(panicked.await.unwrap_err().is_panic());
    let started = tokio::time::Instant::now();
    for answer in filtering(&api, filter) {
        assert_eq!(answer.await.status(), StatusCode::OK);
    }
    assert_eq!(started.elapsed(), std::time::Duration::ZERO);
    assert_eq!(log.reader().snapshot().evals().count(), 0);
    drop(held);
    // A blocking read of the variables waits without a turn.
    let blocks = tokio::spawn(get(api, "/v1/vars?index=99&filter=Path+is+empty"));
    tokio::task::yield_now().await;
    assert_eq!(all_turns(&query).await.len(), turns);
    assert!(!blocks.is_finished());
}

// req: API-005, ARC-6 (raft hardening, Task 5: a filter of 60 KiB that would
// take a minute to parse is refused at once, on every route that parses one)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_filter_that_takes_long_to_parse_is_refused() {
    let (api, _, _) = slow_to_filter(1).await;
    // For `(?i)` each character of each set is looked up.
    let filter = format!("Name matches `(?i)[{}]`", r"\p{Any}".repeat(8500));
    for (method, uri, status, lead) in [
        ("GET", "/v1/jobs", 400, ERR_BAD_FILTER),
        ("GET", "/v1/evaluations/count", 400, ERR_BAD_FILTER),
        ("DELETE", "/v1/evaluations", 500, ERR_BAD_FILTER),
        ("GET", "/v1/vars", 400, ERR_FILTER_PARSE),
    ] {
        let (query, body) = match method {
            "GET" => (format!("?filter={}", q(&filter)), json!({})),
            _ => (String::new(), json!({"Filter": filter})),
        };
        let (api, target) = (api.clone(), format!("{uri}{query}"));
        let answer = tokio::spawn(async move { send(api, method, &target, &body).await });
        let r = common::soon(answer).await.unwrap();
        assert_eq!(r.status(), status, "{method} {uri}");
        let answer = text(r).await;
        assert!(answer.starts_with(lead), "{method} {uri}: {answer}");
        assert!(answer.contains("too many wide classes"), "{answer}");
    }
}

// req: API-005 (raft hardening, Task 5: a regular expression matches as in the
// reference, recorded `filter-regexes`; ronin refuses five that are valid there)
#[tokio::test]
async fn regular_expressions_match_as_recorded() {
    let (api, _) = common::writable_api_with_pools();
    let names = |list: &Value| -> Vec<String> {
        let pools = list.as_array().unwrap().iter();
        pools
            .map(|p| p["Name"].as_str().unwrap().to_owned())
            .collect()
    };
    let mut refused = Vec::new();
    for step in common::recording("filter-regexes")["steps"]
        .as_array()
        .unwrap()
    {
        let (name, request) = (step["name"].as_str().unwrap(), &step["request"]);
        let (method, uri) = (&request["method"], &request["path"]);
        let (method, uri) = (method.as_str().unwrap(), uri.as_str().unwrap());
        let r = send(api.clone(), method, uri, &request["body"]).await;
        if r.status() == StatusCode::BAD_REQUEST {
            assert!(text(r).await.starts_with(ERR_BAD_FILTER), "{name}");
            assert_eq!(step["response"]["status"], 200, "{name}");
            assert!(!names(&step["response"]["body"]).is_empty(), "{name}");
            refused.push(name.to_owned());
            continue;
        }
        assert_eq!(r.status(), StatusCode::OK, "{name}");
        if method == "GET" {
            let want = names(&step["response"]["body"]);
            assert_eq!(names(&json_of(r).await), want, "{name}");
        }
    }
    let differ = [
        "octal",
        "negated-property",
        "repeat-after-flags",
        "flag-twice",
        "group-name-twice",
    ];
    // kiyome-crates v0.16.0 takes these too: with its pin, nothing is refused.
    let known = |name: &String| differ.contains(&name.as_str());
    assert!(refused.iter().all(known), "{refused:?}");
}

// req: API-005, RFT-002 (raft hardening, Task 5: a filter is parsed off the
// runtime's threads, also for the variables, which do not evaluate it)
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_filter_is_parsed_beside_other_requests() {
    let (api, _, _) = slow_to_filter(1).await;
    // Nearly the most work a filter may be.
    let filter = q(&format!("Name matches `(?i){}`", r"\p{Any}".repeat(15)));
    for uri in ["/v1/jobs", "/v1/vars"] {
        let (begin, started) = tokio::sync::oneshot::channel();
        let (slow, target) = (api.clone(), format!("{uri}?filter={filter}"));
        let slow = tokio::spawn(async move {
            begin.send(()).unwrap();
            get(slow, &target).await
        });
        started.await.unwrap();
        // It needs the one worker thread, on which the other one began.
        let other = tokio::spawn(get(api.clone(), "/v1/status/leader"));
        assert_eq!(other.await.unwrap().status(), StatusCode::OK);
        assert!(!slow.is_finished(), "{uri} kept the other one waiting");
        assert_eq!(slow.await.unwrap().status(), StatusCode::OK);
    }
}

// req: API-003, API-005 (raft restore, Task 7: a request that waited for its
// turn answers from the state after the wait, and a filtered delete whose
// broker was resumed meanwhile deletes nothing)
#[tokio::test(start_paused = true)]
async fn a_filter_that_waited_sees_the_latest_state() {
    let (api, log, _) = slow_to_filter(2).await;
    let filter = r#"StatusDescription != """#;
    let query = ListQuery {
        filter: Some(filter.into()),
        ..ListQuery::default()
    };
    let add = async |id: &str| {
        let eval = Evaluation {
            id: id.into(),
            namespace: "default".into(),
            status_description: "late".into(),
            ..Default::default()
        };
        let write = Write::Evaluations(vec![Arc::new(eval)]);
        log.write(write).await.unwrap();
    };
    // News to a reader that saw index 1.
    add("00000000-0000-0000-0000-00000000000a").await;
    let held = all_turns(&query).await;
    let [list, _, delete] = filtering(&api, filter).map(tokio::spawn);
    let blocks = "/v1/evaluations?index=1&filter=StatusDescription+is+not+empty";
    let blocks = tokio::spawn(get(api.clone(), blocks));
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    add("00000000-0000-0000-0000-00000000000b").await;
    let resumed = json!({"SchedulerAlgorithm": "binpack", "PauseEvalBroker": false});
    let uri = "/v1/operator/scheduler/configuration";
    let r = send(api.clone(), "PUT", uri, &resumed).await;
    assert_eq!(r.status(), StatusCode::OK);
    assert!(!list.is_finished() && !blocks.is_finished() && !delete.is_finished());
    drop(held);
    for list in [list, blocks] {
        let list = json_of(list.await.unwrap()).await;
        assert_eq!(list.as_array().unwrap().len(), 4);
    }
    let r = delete.await.unwrap();
    assert_eq!(text(r).await, ERR_BROKER_ENABLED);
    assert_eq!(log.reader().snapshot().evals().count(), 4);
}
