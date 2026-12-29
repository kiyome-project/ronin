//! The node reads (API-001…004; recorded scenario `nodes.toml`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use common::{Recorded, get, matches_recording, text};
use ronin_http::Api;
use ronin_server::commit::Write;
use ronin_server::log::Log;
use ronin_structs::Node;
use serde_json::{Value, json};

/// Before any job: the registered node, and the allocations table as it
/// stood (index 1).
fn registered() -> Recorded {
    Recorded::new("nodes").node("read", "").allocs_table_at(1)
}

fn node_id() -> String {
    Recorded::new("nodes")
        .object("read", "/ID")
        .as_str()
        .unwrap()
        .to_owned()
}

// req: API-002 (the recorded node list)
#[tokio::test]
async fn the_recorded_list() {
    matches_recording(
        get(registered().build().0, "/v1/nodes").await,
        "nodes",
        "list",
    )
    .await;
}

// req: API-004 (the recorded node list with resources)
#[tokio::test]
async fn the_recorded_list_with_resources() {
    let r = get(registered().build().0, "/v1/nodes?resources=true").await;
    matches_recording(r, "nodes", "list-with-resources").await;
}

// req: API-002 (the recorded node)
#[tokio::test]
async fn the_recorded_node() {
    let r = get(registered().build().0, &format!("/v1/node/{}", node_id())).await;
    matches_recording(r, "nodes", "read").await;
}

// req: API-002 (the recorded node after it was marked ineligible)
#[tokio::test]
async fn the_recorded_ineligible_node() {
    let state = Recorded::new("nodes").node("read-ineligible", "").build();
    let r = get(state.0, &format!("/v1/node/{}", node_id())).await;
    matches_recording(r, "nodes", "read-ineligible").await;
}

// req: API-003 (the recorded 404, when the nodes table stood at 8)
#[tokio::test]
async fn the_recorded_missing_node() {
    let state = Recorded::new("nodes").node_at("read", "", 8).build();
    let r = get(state.0, "/v1/node/00000000-0000-0000-0000-000000000000").await;
    matches_recording(r, "nodes", "read-missing").await;
}

// req: API-002 (the recorded empty allocations of the node)
#[tokio::test]
async fn the_recorded_empty_allocations() {
    let r = get(
        registered().build().0,
        &format!("/v1/node/{}/allocations", node_id()),
    )
    .await;
    matches_recording(r, "nodes", "allocations-empty").await;
}

// req: API-002 (the recorded allocations of the node: full allocations)
#[tokio::test]
async fn the_recorded_allocations() {
    let state = Recorded::new("nodes")
        .node("read", "")
        .alloc("allocations-running", "/0")
        .build();
    let r = get(state.0, &format!("/v1/node/{}/allocations", node_id())).await;
    matches_recording(r, "nodes", "allocations-running").await;
}

// req: API-004 (os adds the OS name to the stubs)
#[tokio::test]
async fn os_adds_the_os_name() {
    let (_, mut store) = registered().build();
    let mut node = store
        .reader()
        .snapshot()
        .nodes()
        .next()
        .unwrap()
        .as_ref()
        .clone();
    node.attributes
        .get_or_insert_with(Default::default)
        .insert("os.name".into(), "fedora".into());
    let mut txn = store.txn(10).unwrap();
    txn.upsert_node(node);
    txn.commit();
    let list = |uri: &str| {
        let api = common::api(&store);
        let uri = uri.to_owned();
        async move { serde_json::from_str::<Value>(&text(get(api, &uri).await).await).unwrap() }
    };
    assert!(list("/v1/nodes").await[0].get("Attributes").is_none());
    let with = list("/v1/nodes?os=true").await;
    assert_eq!(
        with[0]["Attributes"],
        serde_json::json!({"os.name": "fedora"})
    );
    let prefixed = list(&format!("/v1/nodes?prefix={}", &node_id()[..8])).await;
    assert_eq!(prefixed.as_array().unwrap().len(), 1);
    assert_eq!(list("/v1/nodes?prefix=ffff").await, serde_json::json!([]));
}

// req: API-004 (node reads report the nodes table; a node's allocations
// the allocations table)
#[tokio::test]
async fn node_reads_report_their_table() {
    let (_, mut store) = registered().build();
    let mut txn = store.txn(10).unwrap();
    txn.upsert_job(ronin_structs::Job {
        id: "j".into(),
        namespace: "default".into(),
        ..Default::default()
    });
    txn.commit();
    let id = node_id();
    for (uri, index) in [
        ("/v1/nodes".to_owned(), "3"),
        (format!("/v1/node/{id}"), "3"),
        ("/v1/node/nope".to_owned(), "3"),
        (format!("/v1/node/{id}/allocations"), "1"),
    ] {
        let r = get(common::api(&store), &uri).await;
        assert_eq!(r.headers()["x-nomad-index"], index, "{uri}");
    }
    let r = get(common::api(&store), "/v1/nodes?filter=x").await;
    assert_eq!(r.status(), axum::http::StatusCode::BAD_REQUEST);
}

// req: API-002 (a stub's Address is the host of the node's HTTP address,
// also for IPv6)
#[tokio::test]
async fn the_address_is_the_host() {
    for (http, address) in [
        ("10.0.0.1:4646", "10.0.0.1"),
        ("[fd00::1]:4646", "fd00::1"),
        ("fd00::1", "fd00::1"),
        ("10.0.0.1", "10.0.0.1"),
        ("", ""),
    ] {
        let node = ronin_structs::Node {
            http_addr: http.into(),
            ..Default::default()
        };
        assert_eq!(
            ronin_http::nodes::node_stub(&node, false, false).address,
            address,
            "{http}"
        );
    }
}

/// A node with a secret, made up, and the paths that show nodes.
async fn with_secret() -> Api {
    let (api, log) = common::writable_api();
    log.write(Write::UpsertNode(Box::new(Node {
        id: NODE.into(),
        name: "n1".into(),
        node_pool: "default".into(),
        secret_id: SECRET.into(),
        ..Default::default()
    })))
    .await
    .unwrap();
    api
}

/// A made-up secret, and a node's ID.
const SECRET: &str = "5ec2e700-0000-4000-8000-00000000beef";
const NODE: &str = "00000000-0000-0000-0000-000000000001";

// req: SEC-004, API-002 (a read shows an empty `SecretID`, as recorded; no
// list shows one)
#[tokio::test]
async fn no_node_read_shows_the_secret() {
    let api = with_secret().await;
    let node = common::json_of(get(api.clone(), &format!("/v1/node/{NODE}")).await).await;
    assert_eq!(node["SecretID"], "");
    assert_eq!(node["Name"], "n1");
    let search = json!({"Prefix": "0000", "Context": "nodes"});
    let found = common::send(api.clone(), "PUT", "/v1/search", &search).await;
    let mut texts = vec![text(found).await];
    let fuzzy = json!({"Text": "5ec2e700", "Context": "all"});
    let found = common::send(api.clone(), "PUT", "/v1/search/fuzzy", &fuzzy).await;
    texts.push(text(found).await);
    for uri in [
        "/v1/nodes?resources=true&os=true",
        "/v1/node/pool/all/nodes",
    ] {
        texts.push(text(get(api.clone(), uri).await).await);
    }
    for text in texts {
        assert!(!text.contains("5ec2e700"), "{text}");
    }
}

// req: SEC-004 (nor does a filter find a node by it, whole or in part: that
// would let anyone read it character by character)
#[tokio::test]
async fn no_filter_finds_the_secret() {
    let api = with_secret().await;
    for list in ["/v1/nodes", "/v1/node/pool/default/nodes"] {
        for (filter, found) in [
            (format!("SecretID == \"{SECRET}\""), 0),
            ("SecretID matches \"^5ec2\"".to_owned(), 0),
            ("SecretID contains \"beef\"".to_owned(), 0),
            ("SecretID != \"\"".to_owned(), 0),
            ("Name == \"n1\"".to_owned(), 1),
        ] {
            let uri = format!(
                "{list}?filter={}",
                filter
                    .replace('"', "%22")
                    .replace(' ', "%20")
                    .replace('=', "%3D")
            );
            let r = get(api.clone(), &uri).await;
            let text = text(r).await;
            let nodes: Value = serde_json::from_str(&text).unwrap();
            assert_eq!(nodes.as_array().map(Vec::len), Some(found), "{uri}");
        }
    }
}
