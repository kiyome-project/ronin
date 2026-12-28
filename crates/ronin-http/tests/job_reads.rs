//! The jobs read routes (API-001…004; recorded scenario `jobs.toml`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use std::sync::Arc;

use axum::http::StatusCode;
use common::{get, matches_recording, recorded_state, text};
use ronin_http::reads::ERR_DIFFS_TOO_LARGE;
use ronin_state::StateStore;
use serde_json::Value;

// req: API-002 (the recorded job)
#[tokio::test]
async fn the_recorded_job() {
    let (api, _store) = recorded_state();
    matches_recording(get(api, "/v1/job/fixture-jobs").await, "jobs", "read").await;
}

// req: API-003 (the recorded 404)
#[tokio::test]
async fn the_recorded_missing_job() {
    let (api, _store) = recorded_state();
    matches_recording(
        get(api, "/v1/job/fixture-does-not-exist").await,
        "jobs",
        "read-missing",
    )
    .await;
}

// req: API-002 (the recorded versions)
#[tokio::test]
async fn the_recorded_versions() {
    let (api, _store) = recorded_state();
    matches_recording(
        get(api, "/v1/job/fixture-jobs/versions").await,
        "jobs",
        "versions",
    )
    .await;
}

// req: API-002 (the recorded summary)
#[tokio::test]
async fn the_recorded_summary() {
    let (api, _store) = recorded_state();
    matches_recording(
        get(api, "/v1/job/fixture-jobs/summary").await,
        "jobs",
        "summary",
    )
    .await;
}

async fn json(api: ronin_http::Api, uri: &str) -> Value {
    let r = get(api, uri).await;
    assert_eq!(r.status(), StatusCode::OK, "{uri}");
    serde_json::from_str(&text(r).await).unwrap()
}

// req: API-002 (versions with their diffs)
#[tokio::test]
async fn versions_with_diffs() {
    let (_, mut store) = recorded_state();
    let mut v1 = store
        .reader()
        .snapshot()
        .job("default", "fixture-jobs")
        .unwrap()
        .as_ref()
        .clone();
    v1.version = 1;
    v1.task_groups.as_mut().unwrap()[0].count = 2;
    let mut txn = store.txn(10).unwrap();
    txn.upsert_job_version(v1.clone());
    txn.upsert_job(v1);
    txn.commit();
    let api = || common::api(&store);
    let plain = json(api(), "/v1/job/fixture-jobs/versions").await;
    assert_eq!(plain["Diffs"], Value::Null);
    let versions: Vec<u64> = plain["Versions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["Version"].as_u64().unwrap())
        .collect();
    assert_eq!(versions, [1, 0], "newest first");
    let diffs = json(api(), "/v1/job/fixture-jobs/versions?diffs=true").await;
    let list = diffs["Diffs"].as_array().unwrap();
    assert_eq!(list.len(), 1);
    let count = &list[0]["TaskGroups"][0]["Fields"][0];
    assert_eq!(
        (&count["Name"], &count["Old"], &count["New"]),
        (&"Count".into(), &"1".into(), &"2".into())
    );
    assert_eq!(list[0]["TaskGroups"][0]["Updates"], Value::Null);
    let against = json(
        api(),
        "/v1/job/fixture-jobs/versions?diffs=true&diff_version=0",
    )
    .await;
    assert_eq!(against["Diffs"], diffs["Diffs"]);
    let against_new = json(
        api(),
        "/v1/job/fixture-jobs/versions?diffs=true&diff_version=1",
    )
    .await;
    let list = against_new["Diffs"].as_array().unwrap();
    assert_eq!(list.len(), 1, "every other version against version 1");
    assert_eq!(list[0]["TaskGroups"][0]["Fields"][0]["New"], "1");
    let unknown = json(
        api(),
        "/v1/job/fixture-jobs/versions?diffs=true&diff_version=7",
    )
    .await;
    assert_eq!(
        unknown["Diffs"],
        serde_json::json!([]),
        "nothing to compare against"
    );
    // One version: no differences.
    let (api, _store) = recorded_state();
    assert_eq!(
        json(api, "/v1/job/fixture-jobs/versions?diffs=true").await["Diffs"],
        serde_json::json!([])
    );
}

// req: API-002 (request limits plan, "Done when": the versions with their diffs
// have three quarters of the room of all answers; over it the read is refused,
// and holds nothing any more)
#[tokio::test]
async fn versions_with_too_large_diffs_are_refused() {
    use ronin_http::answers::Answers;
    let config = |name: &str| serde_json::json!({name: vec![0; 1000]});
    let mut store = StateStore::new();
    let mut txn = store.txn(5).unwrap();
    for version in 0..3 {
        let name = if version % 2 == 0 { "l" } else { "m" };
        let job = serde_json::json!({"ID": "f", "TaskGroups": [{"Name": "g", "Tasks": [
            {"Name": "t", "Driver": "raw_exec", "Config": config(name)},
        ]}]});
        let mut job = ronin_jobspec::canonical::canonicalize(&job, "global").unwrap();
        job.version = version;
        txn.upsert_job_version(job);
    }
    txn.commit();
    let read = async |size, query: &str| {
        let answers = Answers::new(size);
        let api = ronin_http::Api {
            answers: answers.clone(),
            ..common::api(&store)
        };
        let r = get(api, &format!("/v1/job/f/versions{query}")).await;
        let (status, text) = (r.status(), text(r).await);
        assert_eq!(answers.free(), size, "{query}");
        (status, text)
    };
    let (all, by_one) = ("?diffs=true", "?diffs=true&diff_version=1");
    let (status, whole) = read(8_000_000, all).await;
    assert_eq!(status, StatusCode::OK);
    // One diff has some 150 KB and takes 730 beside what is written: there is
    // room for the first, not for the second.
    assert!(whole.len() > 300_000, "{}", whole.len());
    let refused = (StatusCode::BAD_REQUEST, ERR_DIFFS_TOO_LARGE.to_owned());
    for query in [all, by_one] {
        assert_eq!(read(1_100_000, query).await, refused, "{query}");
    }
    assert_eq!(read(1_100_000, "").await.0, StatusCode::OK);
    // Version 0 is like version 2, and nothing is to be told of the third.
    let (status, _) = read(1_100_000, "?diffs=true&diff_version=0").await;
    assert_eq!(status, StatusCode::OK);
}

// req: API-002 (the same: what the versions themselves take counts too, up to
// the last byte)
#[tokio::test]
async fn versions_that_fill_the_room_of_an_answer_with_diffs() {
    use ronin_http::answers::Answers;
    let mut answered = 0;
    // The room is a multiple of three: one of three lengths fills it.
    for length in 500_000..500_003 {
        let mut store = StateStore::new();
        let mut txn = store.txn(5).unwrap();
        txn.upsert_job_version(ronin_structs::Job {
            id: "f".into(),
            namespace: "default".into(),
            name: "n".repeat(length),
            ..Default::default()
        });
        txn.commit();
        let read = async |size| {
            let api = ronin_http::Api {
                answers: Answers::new(size),
                ..common::api(&store)
            };
            let r = get(api, "/v1/job/f/versions?diffs=true").await;
            (r.status(), text(r).await)
        };
        let (status, whole) = read(8_000_000).await;
        assert_eq!(status, StatusCode::OK);
        // It is looked at before the last two bytes.
        let counted = whole.len() - "]}".len();
        if counted.is_multiple_of(3) {
            let size = counted / 3 * 4;
            assert_eq!(read(size).await, (StatusCode::OK, whole));
            let refused = (StatusCode::BAD_REQUEST, ERR_DIFFS_TOO_LARGE.to_owned());
            assert_eq!(read(size - 4).await, refused);
            answered += 1;
        }
    }
    assert_eq!(answered, 1);
}

// req: API-004 (a job is read in the query's namespace)
#[tokio::test]
async fn a_job_in_another_namespace_is_missing_here() {
    for route in ["", "/versions", "/summary"] {
        for query in ["?namespace=other", "?namespace=*"] {
            let (api, _store) = recorded_state();
            let r = get(api, &format!("/v1/job/fixture-jobs{route}{query}")).await;
            assert_eq!(r.status(), StatusCode::NOT_FOUND, "{route}{query}");
            assert_eq!(text(r).await, "job not found");
        }
    }
}

// req: API-003 (no stored summary)
#[tokio::test]
async fn a_summary_that_is_not_stored_is_missing() {
    let (_, mut store) = recorded_state();
    let mut txn = store.txn(10).unwrap();
    txn.delete_job_summary("default", "fixture-jobs");
    txn.commit();
    let r = get(common::api(&store), "/v1/job/fixture-jobs/summary").await;
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
    assert_eq!(r.headers()["x-nomad-index"], "10");
    assert_eq!(text(r).await, "job not found");
}

// req: API-002 (the recorded job list)
#[tokio::test]
async fn the_recorded_list() {
    let (api, _store) = recorded_state();
    matches_recording(get(api, "/v1/jobs").await, "jobs", "list").await;
}

// req: API-004 (the recorded list by prefix)
#[tokio::test]
async fn the_recorded_list_with_a_prefix() {
    let (api, _store) = recorded_state();
    matches_recording(
        get(api, "/v1/jobs?prefix=fixture-j").await,
        "jobs",
        "list-prefix",
    )
    .await;
}

// req: API-004 (a prefix that matches no job)
#[tokio::test]
async fn a_prefix_that_matches_nothing_is_empty() {
    let (api, _store) = recorded_state();
    assert_eq!(
        json(api, "/v1/jobs?prefix=nope").await,
        serde_json::json!([])
    );
}

/// The recorded state with a job `a` in `other` and `zz` in `default`.
fn two_namespaces() -> ronin_state::StateStore {
    let (_, mut store) = recorded_state();
    let base = store
        .reader()
        .snapshot()
        .job("default", "fixture-jobs")
        .unwrap()
        .as_ref()
        .clone();
    let mut txn = store.txn(10).unwrap();
    txn.upsert_job(ronin_structs::Job {
        id: "a".into(),
        namespace: "other".into(),
        ..base.clone()
    });
    txn.upsert_job(ronin_structs::Job {
        id: "zz".into(),
        meta: Some(indexmap::IndexMap::from([(
            "team".to_string(),
            "x".to_string(),
        )])),
        ..base
    });
    txn.commit();
    store
}

fn ids(list: &Value) -> Vec<(String, String)> {
    list.as_array()
        .unwrap()
        .iter()
        .map(|j| {
            (
                j["Namespace"].as_str().unwrap().to_owned(),
                j["ID"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

// req: API-004 (namespaces: one, or every one with *)
#[tokio::test]
async fn the_wildcard_namespace_lists_every_namespace() {
    let store = two_namespaces();
    let pair = |ns: &str, id: &str| (ns.to_owned(), id.to_owned());
    let one = json(common::api(&store), "/v1/jobs").await;
    assert_eq!(
        ids(&one),
        [pair("default", "fixture-jobs"), pair("default", "zz")]
    );
    let all = json(common::api(&store), "/v1/jobs?namespace=*").await;
    assert_eq!(
        ids(&all),
        [
            pair("default", "fixture-jobs"),
            pair("default", "zz"),
            pair("other", "a")
        ]
    );
    let other = json(common::api(&store), "/v1/jobs?namespace=*&prefix=a").await;
    assert_eq!(ids(&other), [pair("other", "a")]);
    // A job without a stored summary has none in its stub.
    assert_eq!(other[0]["JobSummary"], Value::Null);
}

// req: API-004 (stubs carry Meta only when asked)
#[tokio::test]
async fn meta_only_when_asked() {
    let store = two_namespaces();
    let plain = json(common::api(&store), "/v1/jobs?prefix=zz").await;
    assert!(plain[0].get("Meta").is_none());
    let meta = json(common::api(&store), "/v1/jobs?prefix=zz&meta=true").await;
    assert_eq!(meta[0]["Meta"]["team"], "x");
    let periodic = &meta[0];
    assert_eq!(
        (&periodic["Periodic"], &periodic["ParameterizedJob"]),
        (&Value::Bool(false), &Value::Bool(false))
    );
}

// req: API-002 (the recorded evaluations of the job)
#[tokio::test]
async fn the_recorded_evaluations() {
    let (api, _store) = recorded_state();
    matches_recording(
        get(api, "/v1/job/fixture-jobs/evaluations").await,
        "jobs",
        "evaluations",
    )
    .await;
}

// req: API-002 (the recorded allocations of the job; a gone node)
#[tokio::test]
async fn the_recorded_allocations() {
    let (api, mut store) = recorded_state();
    matches_recording(
        get(api, "/v1/job/fixture-jobs/allocations").await,
        "jobs",
        "allocations-running",
    )
    .await;
    let node = store
        .reader()
        .snapshot()
        .allocs()
        .next()
        .unwrap()
        .node_id
        .clone();
    let mut txn = store.txn(10).unwrap();
    txn.delete_node(&node);
    txn.commit();
    let list = json(common::api(&store), "/v1/job/fixture-jobs/allocations").await;
    assert_eq!(
        list[0]["NodeName"], "nomad-reference",
        "the allocation's own node name"
    );
}

// req: API-002 (job allocation stubs carry no resources)
#[tokio::test]
async fn allocation_stubs_carry_no_resources() {
    let (_, mut store) = recorded_state();
    let mut alloc = store
        .reader()
        .snapshot()
        .allocs()
        .next()
        .unwrap()
        .as_ref()
        .clone();
    alloc.allocated_resources = Some(Box::default());
    let mut txn = store.txn(10).unwrap();
    txn.upsert_alloc(alloc);
    txn.commit();
    let list = json(common::api(&store), "/v1/job/fixture-jobs/allocations").await;
    assert!(list[0].get("AllocatedResources").is_none());
}

// req: API-004 (allocations of an earlier job with the same ID)
#[tokio::test]
async fn allocations_of_an_earlier_job_are_not_listed() {
    let (_, mut store) = recorded_state();
    let current = store
        .reader()
        .snapshot()
        .allocs()
        .next()
        .unwrap()
        .as_ref()
        .clone();
    let mut old_job = current.job.clone().unwrap();
    Arc::make_mut(&mut old_job).create_index = 0;
    let earlier = ronin_structs::Allocation {
        id: "00000000-0000-0000-0000-0000000000ee".into(),
        job: Some(old_job),
        ..current
    };
    let mut txn = store.txn(10).unwrap();
    txn.upsert_alloc(earlier);
    txn.commit();
    let count = |v: Value| v.as_array().unwrap().len();
    assert_eq!(
        count(json(common::api(&store), "/v1/job/fixture-jobs/allocations").await),
        1
    );
    // `all` is accepted with any value and changes nothing (Q131,
    // `backlog-client` `pa-all-*`).
    for all in ["true", "1", "yes", "x", ""] {
        assert_eq!(
            count(
                json(
                    common::api(&store),
                    &format!("/v1/job/fixture-jobs/allocations?all={all}")
                )
                .await
            ),
            1,
            "all={all}"
        );
    }
}

// req: API-002 (the recorded deployment of the job)
#[tokio::test]
async fn the_recorded_deployment() {
    let (api, _store) = recorded_state();
    matches_recording(
        get(api, "/v1/job/fixture-jobs/deployment").await,
        "jobs",
        "deployment",
    )
    .await;
}

// req: API-002 (a job without a deployment)
#[tokio::test]
async fn a_job_without_a_deployment_reads_null() {
    let (_, mut store) = recorded_state();
    let id = store
        .reader()
        .snapshot()
        .deployments()
        .next()
        .unwrap()
        .id
        .clone();
    let mut txn = store.txn(10).unwrap();
    txn.delete_deployment(&id);
    txn.commit();
    let r = get(common::api(&store), "/v1/job/fixture-jobs/deployment").await;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(r.headers()["x-nomad-index"], "10");
    assert_eq!(text(r).await, "null");
}

// req: API-002 (the newest deployment of the job)
#[tokio::test]
async fn the_newest_deployment_wins() {
    let (_, mut store) = recorded_state();
    let old = store
        .reader()
        .snapshot()
        .deployments()
        .next()
        .unwrap()
        .as_ref()
        .clone();
    let newer = ronin_structs::Deployment {
        id: "ffffffff-0000-0000-0000-000000000000".into(),
        create_index: 10,
        ..old.clone()
    };
    let older_id_sorts_later = ronin_structs::Deployment {
        id: "zzzzzzzz-0000-0000-0000-000000000000".into(),
        create_index: 1,
        ..old
    };
    let mut txn = store.txn(10).unwrap();
    txn.upsert_deployment(newer);
    txn.upsert_deployment(older_id_sorts_later);
    txn.commit();
    let d = json(common::api(&store), "/v1/job/fixture-jobs/deployment").await;
    assert_eq!(d["ID"], "ffffffff-0000-0000-0000-000000000000");
}

// req: API-002 (lists of a job that is not there)
#[tokio::test]
async fn lists_of_a_missing_job_are_empty() {
    for route in ["evaluations", "allocations"] {
        let (api, _store) = recorded_state();
        let list = json(api, &format!("/v1/job/nope/{route}")).await;
        assert_eq!(list, serde_json::json!([]), "{route}");
    }
    let (api, _store) = recorded_state();
    let r = get(api, "/v1/job/nope/deployment").await;
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
    assert_eq!(text(r).await, "job not found");
}

/// The index a read of `uri` reports after `write` committed at index 10.
async fn index_after(
    uri: &str,
    write: impl FnOnce(&mut ronin_state::Txn<'_>, &ronin_state::State),
) -> String {
    let (_, mut store) = recorded_state();
    let before = store.reader().snapshot();
    let mut txn = store.txn(10).unwrap();
    write(&mut txn, &before);
    txn.commit();
    let r = get(common::api(&store), uri).await;
    r.headers()["x-nomad-index"].to_str().unwrap().to_owned()
}

fn job_of(s: &ronin_state::State) -> ronin_structs::Job {
    s.job("default", "fixture-jobs").unwrap().as_ref().clone()
}

// req: API-004 (each read reports the index of the tables it reads)
#[tokio::test]
async fn each_read_reports_its_tables() {
    let job = "/v1/job/fixture-jobs";
    // The job at its own index (a_job_answers_at_its_own_index), its 404
    // at the jobs table's.
    assert_eq!(
        index_after(job, |t, s| t.upsert_job(ronin_structs::Job {
            modify_index: 10,
            ..job_of(s)
        }))
        .await,
        "10"
    );
    assert_eq!(
        index_after(job, |t, s| t.upsert_job_version(job_of(s))).await,
        "2"
    );
    assert_eq!(
        index_after("/v1/job/nope", |t, s| t.upsert_job(job_of(s))).await,
        "10"
    );
    // Versions: the newest version's ModifyIndex, as recorded after a
    // restore (`snapshot.toml` `job-versions`, plan H16); a write stores
    // the version at its own index.
    let versions = &format!("{job}/versions");
    assert_eq!(
        index_after(versions, |t, s| t.upsert_job_version(ronin_structs::Job {
            version: 9,
            modify_index: 10,
            ..job_of(s)
        }))
        .await,
        "10"
    );
    // A version of another job moves the table, not this answer.
    assert_eq!(
        index_after(versions, |t, s| t.upsert_job_version(ronin_structs::Job {
            id: "other".into(),
            modify_index: 10,
            ..job_of(s)
        }))
        .await,
        "2"
    );
    assert_eq!(
        index_after(versions, |t, s| t.upsert_job(job_of(s))).await,
        "2"
    );
    // Allocations: the allocations table only.
    let allocs = &format!("{job}/allocations");
    let alloc = |s: &ronin_state::State| s.allocs().next().unwrap().as_ref().clone();
    assert_eq!(
        index_after(allocs, |t, s| t.upsert_alloc(alloc(s))).await,
        "10"
    );
    assert_eq!(
        index_after(allocs, |t, s| t.upsert_job_summary(
            s.job_summary("default", "fixture-jobs")
                .unwrap()
                .as_ref()
                .clone()
        ))
        .await,
        "4"
    );
    // The list: jobs and summaries, both.
    assert_eq!(
        index_after("/v1/jobs", |t, s| t.upsert_job(job_of(s))).await,
        "10"
    );
    assert_eq!(
        index_after("/v1/jobs", |t, s| t.upsert_job_summary(
            s.job_summary("default", "fixture-jobs")
                .unwrap()
                .as_ref()
                .clone()
        ))
        .await,
        "10"
    );
    assert_eq!(
        index_after("/v1/jobs", |t, s| t.upsert_alloc(alloc(s))).await,
        "4"
    );
}

// req: API-004 (an empty namespace parameter is the default namespace)
#[tokio::test]
async fn an_empty_namespace_is_the_default() {
    let (api, _store) = recorded_state();
    let r = get(api, "/v1/job/fixture-jobs?namespace=").await;
    assert_eq!(r.status(), StatusCode::OK);
    let (api, _store) = recorded_state();
    assert_eq!(
        json(api, "/v1/jobs?namespace=")
            .await
            .as_array()
            .unwrap()
            .len(),
        1
    );
}

// req: API-004 (without all, a purged job lists no allocations at all)
#[tokio::test]
async fn a_purged_job_lists_no_allocations() {
    let (_, mut store) = recorded_state();
    let mut jobless = store
        .reader()
        .snapshot()
        .allocs()
        .next()
        .unwrap()
        .as_ref()
        .clone();
    jobless.id = "00000000-0000-0000-0000-0000000000dd".into();
    jobless.job = None;
    let mut txn = store.txn(10).unwrap();
    txn.upsert_alloc(jobless);
    txn.delete_job("default", "fixture-jobs");
    txn.commit();
    let count = |v: Value| v.as_array().unwrap().len();
    assert_eq!(
        count(json(common::api(&store), "/v1/job/fixture-jobs/allocations").await),
        0
    );
    // `all` is accepted with any value and changes nothing (Q131,
    // `backlog-client` `pa-all-*`).
    for all in ["true", "1", "yes", "x", ""] {
        assert_eq!(
            count(
                json(
                    common::api(&store),
                    &format!("/v1/job/fixture-jobs/allocations?all={all}")
                )
                .await
            ),
            0,
            "all={all}"
        );
    }
}

// req: API-004 (a job read answers at the job's own ModifyIndex, not the
// jobs table's: recorded `system.json`, step `gcj-dead`, read after
// another job was stopped at a later index)
#[tokio::test]
async fn a_job_answers_at_its_own_index() {
    let (_, mut store) = recorded_state();
    let snapshot = store.reader().snapshot();
    let job = snapshot
        .job("default", "fixture-jobs")
        .unwrap()
        .as_ref()
        .clone();
    let own = job.modify_index;
    let later = snapshot.index() + 5;
    let mut txn = store.txn(later).unwrap();
    txn.upsert_job(ronin_structs::Job {
        id: "other".into(),
        name: "other".into(),
        create_index: later,
        modify_index: later,
        job_modify_index: later,
        ..job
    });
    txn.commit();
    let r = get(common::api(&store), "/v1/job/fixture-jobs").await;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(r.headers()["x-nomad-index"], own.to_string().as_str());
    let missing = get(common::api(&store), "/v1/job/nope").await;
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        missing.headers()["x-nomad-index"],
        later.to_string().as_str(),
        "a missing job answers at the table's index"
    );
}

/// Q131's 500 for `name=value`.
fn not_a_bool(name: &str, value: &str) -> String {
    format!(
        "Failed to parse value of \"{name}\" ({value}) as a bool: strconv.ParseBool: parsing \"{value}\": invalid syntax"
    )
}

/// `GET uri`: its status, its body and whether it has an index header.
async fn answer(store: &ronin_state::StateStore, uri: &str) -> (StatusCode, String, bool) {
    let r = get(common::api(store), uri).await;
    let indexed = r.headers().contains_key("x-nomad-index");
    (r.status(), text(r).await, indexed)
}

// req: API-003 (boolean query parameters parse as Go's strconv.ParseBool,
// an empty value false, anything else a 500 without index headers:
// recorded `backlog` `diffs-*` and `meta-*`; the other boolean parameters
// the same, provisional, Q131)
#[tokio::test]
async fn boolean_parameters_parse_as_go_does() {
    let mut store = two_namespaces();
    let mut v1 = job_of(&store.reader().snapshot());
    v1.version = 1;
    v1.task_groups.as_mut().unwrap()[0].count = 2;
    let mut alloc = store
        .reader()
        .snapshot()
        .allocs()
        .next()
        .unwrap()
        .as_ref()
        .clone();
    alloc.allocated_resources = Some(Box::default());
    let mut txn = store.txn(11).unwrap();
    txn.upsert_job_version(v1.clone());
    txn.upsert_job(v1);
    txn.upsert_alloc(alloc);
    txn.commit();
    let spellings = [
        ("1", true),
        ("t", true),
        ("T", true),
        ("TRUE", true),
        ("true", true),
        ("True", true),
        ("0", false),
        ("f", false),
        ("F", false),
        ("FALSE", false),
        ("false", false),
        ("False", false),
        ("", false),
    ];
    for (value, on) in spellings {
        let versions = json(
            common::api(&store),
            &format!("/v1/job/fixture-jobs/versions?diffs={value}"),
        )
        .await;
        assert_eq!(versions["Diffs"].is_array(), on, "diffs={value}");
        let jobs = json(
            common::api(&store),
            &format!("/v1/jobs?prefix=zz&meta={value}"),
        )
        .await;
        assert_eq!(jobs[0].get("Meta").is_some(), on, "meta={value}");
        let allocs = json(
            common::api(&store),
            &format!("/v1/allocations?resources={value}"),
        )
        .await;
        assert_eq!(
            allocs[0]["AllocatedResources"].is_object(),
            on,
            "resources={value}"
        );
        let both = json(common::api(&store), "/v1/jobs?namespace=*").await;
        let listed = json(
            common::api(&store),
            &format!("/v1/jobs?namespace=*&reverse={value}"),
        )
        .await;
        assert_eq!(listed[0]["ID"] != both[0]["ID"], on, "reverse={value}");
    }
    // A name without `=` is the empty value.
    let bare = json(common::api(&store), "/v1/job/fixture-jobs/versions?diffs").await;
    assert_eq!(bare["Diffs"], Value::Null);
    let eval = store.reader().snapshot().evals().next().unwrap().id.clone();
    for value in ["yes", "x", "tRUE", "2", "on"] {
        for (uri, name) in [
            ("/v1/job/fixture-jobs/versions?diffs=", "diffs"),
            ("/v1/jobs?meta=", "meta"),
            ("/v1/allocations?resources=", "resources"),
            ("/v1/nodes?resources=", "resources"),
            ("/v1/nodes?os=", "os"),
            (&format!("/v1/evaluation/{eval}?related="), "related"),
            ("/v1/jobs?reverse=", "reverse"),
            ("/v1/deployments?reverse=", "reverse"),
            ("/v1/evaluations?reverse=", "reverse"),
        ] {
            assert_eq!(
                answer(&store, &format!("{uri}{value}")).await,
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    not_a_bool(name, value),
                    false
                ),
                "{uri}{value}"
            );
        }
    }
}
