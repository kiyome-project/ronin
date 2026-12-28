//! The allocation reads (API-001…004; recorded scenario
//! `allocations.toml`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use axum::http::StatusCode;
use common::{Recorded, get, matches_recording, text};
use serde_json::Value;

/// The state at the scenario's reads: its one allocation (with its job).
fn state() -> (ronin_http::Api, ronin_state::StateStore) {
    Recorded::new("allocations").alloc("read", "").build()
}

fn alloc_id() -> String {
    Recorded::new("allocations")
        .object("read", "/ID")
        .as_str()
        .unwrap()
        .to_owned()
}

// req: API-002 (the recorded allocation list)
#[tokio::test]
async fn the_recorded_list() {
    matches_recording(
        get(state().0, "/v1/allocations").await,
        "allocations",
        "list",
    )
    .await;
}

// req: API-004 (the recorded list with resources)
#[tokio::test]
async fn the_recorded_list_with_resources() {
    let r = get(state().0, "/v1/allocations?resources=true").await;
    matches_recording(r, "allocations", "list-with-resources").await;
}

// req: API-004 (the recorded list by ID prefix)
#[tokio::test]
async fn the_recorded_list_with_a_prefix() {
    let r = get(
        state().0,
        &format!("/v1/allocations?prefix={}", &alloc_id()[..8]),
    )
    .await;
    matches_recording(r, "allocations", "list-prefix").await;
    let none = get(state().0, "/v1/allocations?prefix=ffff").await;
    assert_eq!(text(none).await, "[]");
}

// req: API-002 (the recorded allocation)
#[tokio::test]
async fn the_recorded_allocation() {
    let r = get(state().0, &format!("/v1/allocation/{}", alloc_id())).await;
    matches_recording(r, "allocations", "read").await;
}

// req: API-003 (the recorded 404)
#[tokio::test]
async fn the_recorded_missing_allocation() {
    let r = get(
        state().0,
        "/v1/allocation/00000000-0000-0000-0000-000000000000",
    )
    .await;
    matches_recording(r, "allocations", "read-missing").await;
}

// req: API-004 (namespaces: one, or every one with *)
#[tokio::test]
async fn the_wildcard_namespace_lists_every_namespace() {
    let (_, mut store) = state();
    let mut other = store
        .reader()
        .snapshot()
        .allocs()
        .next()
        .unwrap()
        .as_ref()
        .clone();
    other.id = "ffffffff-0000-0000-0000-000000000000".into();
    other.namespace = "other".into();
    let mut txn = store.txn(10).unwrap();
    txn.upsert_alloc(other);
    txn.commit();
    let count = |s: String| {
        serde_json::from_str::<Value>(&s)
            .unwrap()
            .as_array()
            .unwrap()
            .len()
    };
    let api = || common::api(&store);
    assert_eq!(count(text(get(api(), "/v1/allocations").await).await), 1);
    assert_eq!(
        count(text(get(api(), "/v1/allocations?namespace=").await).await),
        1
    );
    assert_eq!(
        count(text(get(api(), "/v1/allocations?namespace=other").await).await),
        1
    );
    assert_eq!(
        count(text(get(api(), "/v1/allocations?namespace=*").await).await),
        2
    );
    // An allocation is found by ID in any namespace.
    let r = get(api(), "/v1/allocation/ffffffff-0000-0000-0000-000000000000").await;
    assert_eq!(r.status(), StatusCode::OK);
}

// req: API-004 (allocation reads report the allocations table)
#[tokio::test]
async fn allocation_reads_report_their_table() {
    let (_, mut store) = state();
    let job = store
        .reader()
        .snapshot()
        .allocs()
        .next()
        .unwrap()
        .job
        .clone()
        .unwrap();
    let mut txn = store.txn(10).unwrap();
    txn.upsert_job(job);
    txn.commit();
    let id = alloc_id();
    for uri in [
        "/v1/allocations".to_owned(),
        format!("/v1/allocation/{id}"),
        "/v1/allocation/nope".to_owned(),
    ] {
        let r = get(common::api(&store), &uri).await;
        assert_eq!(
            r.headers()["x-nomad-index"],
            "3",
            "{uri}: the allocations table, not the jobs one"
        );
    }
}
