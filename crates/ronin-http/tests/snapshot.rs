//! The snapshot routes (recorded scenario `snapshot.toml`; jobs HTTP API
//! plan H16, Q99–Q101, Q106).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;
#[path = "../../ronin-server/tests/support/one_thread.rs"]
mod one_thread;

use std::io::Read as _;
use std::sync::Arc;

use axum::body::Body;
use axum::http::Request;
use base64::Engine as _;
use ronin_fsm::archive::read_archive;
use ronin_server::commit::{Applied, Write};
use ronin_server::log::{Log, LogError};
use ronin_server::raft::log::StageError;
use ronin_server::snapshot::RestoreError;
use ronin_server::worker::BoxFuture;
use serde_json::{Value, json};
use sha2::Digest as _;
use tower::ServiceExt as _;

const SNAPSHOT: &str = "/v1/operator/snapshot";

/// The shape the recorder gives an archive (xtask `summarise_archive`).
fn summary(bytes: &[u8], digest: Option<&str>) -> Value {
    let mut files = Vec::new();
    let mut tar = tar::Archive::new(flate2::read::GzDecoder::new(bytes));
    let mut meta = None;
    for entry in tar.entries().unwrap() {
        let mut entry = entry.unwrap();
        let name = entry.path().unwrap().to_string_lossy().into_owned();
        let mut data = Vec::new();
        entry.read_to_end(&mut data).unwrap();
        if name == "meta.json" {
            meta = Some(serde_json::from_slice::<serde_json::Map<String, Value>>(&data).unwrap());
        }
        files.push(name);
    }
    let meta = meta.unwrap();
    let want_digest = format!(
        "sha-256={}",
        base64::engine::general_purpose::STANDARD.encode(sha2::Sha256::digest(bytes))
    );
    json!({"archive": {
        "files": files,
        "meta_keys": meta.keys().collect::<Vec<_>>(),
        "version": meta["Version"],
        "sums_ok": read_archive(bytes).is_ok(),
        "digest_ok": digest == Some(want_digest.as_str()),
    }})
}

// req: SNAP-002, RFT-002 (raft restore, final review: a save of a large state
// keeps no runtime thread from Raft's heartbeats)
#[test]
fn a_large_save_leaves_the_runtime_its_thread() {
    let mut store = ronin_state::StateStore::new();
    let mut txn = store.txn(1).unwrap();
    for n in 0..50_000 {
        txn.upsert_eval(ronin_structs::Evaluation {
            id: format!("e{n}"),
            ..Default::default()
        });
    }
    let _ = txn.commit();
    let api = common::api(&store);
    one_thread::assert_leaves_the_thread(async move {
        assert_eq!(common::get(api, SNAPSHOT).await.status(), 200);
    });
}

// req: SNAP-002, API-009 (a save answers the archive with its type and
// digest, no index headers, its shape as recorded; plan Q100)
#[tokio::test]
async fn the_save_route_as_recorded() {
    let (api, _log) = common::writable_api_with_pools();
    for (step, uri) in [
        ("save", SNAPSHOT.to_owned()),
        ("save-stale", format!("{SNAPSHOT}?stale")),
    ] {
        let r = common::get(api.clone(), &uri).await;
        let want = common::recorded("snapshot", step);
        assert_eq!(r.status(), 200);
        assert_eq!(r.headers()["content-type"], "application/x-gzip");
        assert!(r.headers().get("x-nomad-index").is_none());
        assert!(r.headers().get("x-nomad-knownleader").is_none());
        let digest = r.headers()["digest"].to_str().unwrap().to_owned();
        let bytes = common::bytes(r).await;
        assert_eq!(summary(&bytes, Some(&digest)), want["body"], "{step}");
        let archive = read_archive(bytes.as_slice()).unwrap();
        assert_eq!(archive.meta.term, 1);
        assert_eq!(archive.meta.index, 1);
        assert_eq!(archive.meta.configuration_index, 1);
    }
    // DELETE is the 405 `Invalid method` (recorded `save-delete`).
    let r = common::send_raw(api, "DELETE", SNAPSHOT, b"").await;
    assert_eq!(r.status(), 405);
    assert_eq!(common::text(r).await, "Invalid method");
}

// req: API-008, SNAP-002 (a gzipped save is the archive gzipped again,
// without a content type, its digest the inner archive's; plan Q100)
#[tokio::test]
async fn a_gzipped_save_keeps_the_inner_digest() {
    let (api, _log) = common::writable_api_with_pools();
    let r = ronin_http::router(api)
        .oneshot(
            Request::get(SNAPSHOT)
                .header("accept-encoding", "gzip")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.headers()["content-encoding"], "gzip");
    assert!(r.headers().get("content-type").is_none());
    let digest = r.headers()["digest"].to_str().unwrap().to_owned();
    let outer = common::bytes(r).await;
    let mut inner = Vec::new();
    flate2::read::GzDecoder::new(outer.as_slice())
        .read_to_end(&mut inner)
        .unwrap();
    let want = common::recorded("snapshot", "save-gzip");
    assert_eq!(summary(&inner, Some(&digest)), want["body"]["body"]);
}

// req: SNAP-002 (meta.json names the cluster: its servers as voters, the
// leader's term; plan Q100)
#[tokio::test]
async fn the_save_names_the_cluster() {
    let (base, _log) = common::writable_api_with_pools();
    let server = |id: &str, leader: bool, term: u64| ronin_http::RaftServer {
        id: id.into(),
        name: format!("{id}.global"),
        address: format!("10.0.0.{}:4647", id.len()),
        leader,
        voter: true,
        term,
        stable_since: jiff::Timestamp::UNIX_EPOCH,
        ..ronin_http::RaftServer::default()
    };
    let api = ronin_http::Api {
        cluster: std::sync::Arc::new(ronin_http::StaticCluster {
            servers: vec![server("a", false, 3), server("bb", true, 7)],
            ..ronin_http::StaticCluster::default()
        }),
        ..base
    };
    let bytes = common::bytes(common::get(api, SNAPSHOT).await).await;
    let meta = read_archive(bytes.as_slice()).unwrap().meta;
    assert_eq!(meta.term, 7);
    assert_eq!(
        meta.peers,
        vec!["10.0.0.1:4647".to_owned(), "10.0.0.2:4647".to_owned()]
    );
    assert_eq!(meta.configuration.servers[1].id, "bb");
    assert_eq!(meta.configuration.servers[0].suffrage, 0);
}

/// A follower: its leader row carries no term (`LastTerm` is the leader's
/// replication view), while Raft's numbers know the current term.
#[derive(Debug)]
struct Follower(ronin_http::StaticCluster);

impl ronin_http::ClusterStatus for Follower {
    fn leader(&self) -> String {
        self.0.leader()
    }
    fn peers(&self) -> Vec<String> {
        self.0.peers()
    }
    fn servers(&self) -> Vec<ronin_http::RaftServer> {
        self.0.servers()
    }
    fn raft_stats(&self) -> ronin_server::worker::BoxFuture<'_, Option<ronin_http::RaftStats>> {
        Box::pin(async {
            Some(ronin_http::RaftStats {
                state: "Follower".into(),
                term: 9,
                last_log_index: 0,
                last_log_term: 0,
                commit_index: 0,
                applied_index: 0,
                num_peers: 1,
                latest_configuration: String::new(),
            })
        })
    }
}

// req: SNAP-002 (a snapshot saved through a follower carries Raft's
// current term, not the leader row's)
#[tokio::test]
async fn the_save_through_a_follower_carries_the_current_term() {
    let (base, _log) = common::writable_api_with_pools();
    let api = ronin_http::Api {
        cluster: std::sync::Arc::new(Follower(ronin_http::StaticCluster {
            servers: vec![ronin_http::RaftServer {
                id: "a".into(),
                leader: true,
                voter: true,
                term: 0,
                ..ronin_http::RaftServer::default()
            }],
            ..ronin_http::StaticCluster::default()
        })),
        ..base
    };
    let bytes = common::bytes(common::get(api, SNAPSHOT).await).await;
    assert_eq!(read_archive(bytes.as_slice()).unwrap().meta.term, 9);
}

/// The steps of `snapshot.toml`, in order.
fn scenario_steps() -> Vec<toml::Value> {
    let text = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/api/scenarios/snapshot.toml"
    ))
    .unwrap();
    let scenario: toml::Value = toml::from_str(&text).unwrap();
    scenario["step"].as_array().unwrap().clone()
}

/// Sends `step`'s request as the scenario writes it.
async fn send_step(api: &ronin_http::Api, step: &toml::Value) -> axum::response::Response {
    let method = step
        .get("method")
        .and_then(toml::Value::as_str)
        .unwrap_or("GET");
    let path = step["path"].as_str().unwrap();
    let body = match (step.get("body"), step.get("body_file")) {
        (Some(b), _) => b.as_str().unwrap().as_bytes().to_vec(),
        (None, Some(f)) => std::fs::read(format!(
            "{}/../../{}",
            env!("CARGO_MANIFEST_DIR"),
            f.as_str().unwrap()
        ))
        .unwrap(),
        (None, None) => Vec::new(),
    };
    let mut request = Request::builder().method(method).uri(path);
    if let Some(headers) = step.get("headers").and_then(toml::Value::as_table) {
        for (k, v) in headers {
            request = request.header(k.as_str(), v.as_str().unwrap());
        }
    }
    ronin_http::router(api.clone())
        .oneshot(request.body(Body::from(body)).unwrap())
        .await
        .unwrap()
}

/// The recording of `step`'s answer: status, the kept headers, the body as
/// the recorder writes it.
async fn as_recording(step: &toml::Value, r: axum::response::Response) -> Value {
    let status = r.status().as_u16();
    let mut headers = serde_json::Map::new();
    for name in ["content-type", "x-nomad-index", "x-nomad-knownleader"] {
        if let Some(v) = r.headers().get(name) {
            headers.insert(name.into(), Value::from(v.to_str().unwrap()));
        }
    }
    let digest = r
        .headers()
        .get("digest")
        .map(|v| v.to_str().unwrap().to_owned());
    let encoding = r
        .headers()
        .get("content-encoding")
        .map(|v| v.to_str().unwrap().to_owned());
    let mut bytes = common::bytes(r).await;
    if encoding.is_some() {
        let mut inner = Vec::new();
        flate2::read::GzDecoder::new(bytes.as_slice())
            .read_to_end(&mut inner)
            .unwrap();
        bytes = inner;
    }
    let mut body = if step.get("archive").is_some() {
        summary(&bytes, digest.as_deref())
    } else if bytes.is_empty() {
        Value::Null
    } else {
        let text = String::from_utf8(bytes).unwrap();
        serde_json::from_str(&text).unwrap_or_else(|_| json!({ "text": text }))
    };
    if let Some(coding) = encoding {
        body = json!({"encoding": coding, "body": body});
    }
    json!({"status": status, "headers": headers, "body": body})
}

/// Replays the scenario's steps from `first` on against a fresh writable
/// API with one server, normalizes the answers as the recorder does and
/// compares each with the recording.
async fn replay_from(first: &str) {
    let (base, _log) = common::writable_api_with_pools();
    let api = ronin_http::Api {
        cluster: std::sync::Arc::new(ronin_http::StaticCluster {
            servers: vec![ronin_http::RaftServer {
                id: "bbeafe8b-6928-ef5d-1003-4ae27c3828d5".into(),
                name: "ronin.global".into(),
                address: "127.0.0.1:4647".into(),
                leader: true,
                voter: true,
                term: 1,
                stable_since: jiff::Timestamp::UNIX_EPOCH,
                ..ronin_http::RaftServer::default()
            }],
            leader: "127.0.0.1:4647".into(),
            peers: vec!["127.0.0.1:4647".into()],
        }),
        ..base
    };
    let recorded = common::recording("snapshot");
    let mut steps = Vec::new();
    let mut started = false;
    for step in scenario_steps() {
        let name = step["name"].as_str().unwrap().to_owned();
        started |= name == first;
        let want = recorded["steps"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["name"] == name.as_str())
            .unwrap()
            .clone();
        let r = send_step(&api, &step).await;
        if started {
            steps.push(json!({
                "name": name,
                "request": want["request"],
                "response": as_recording(&step, r).await,
            }));
        }
    }
    let mut got = json!({"scenario": "snapshot", "steps": steps});
    common::recorder_normalize(
        &mut got,
        &[
            "x-nomad-index",
            "Index",
            "CreateIndex",
            "ModifyIndex",
            "JobModifyIndex",
            "AllocModifyIndex",
            "SnapshotIndex",
            "JobCreateIndex",
            "ConfigurationIndex",
        ],
        &["Node", "Hash"],
        &[],
    );
    for step in got["steps"].as_array().unwrap() {
        let want = recorded["steps"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["name"] == step["name"])
            .unwrap();
        let name = step["name"].as_str().unwrap();
        let (want, got) = (&want["response"], &step["response"]);
        assert_eq!(got["status"], want["status"], "{name}: status");
        assert_eq!(got["headers"], want["headers"], "{name}: headers");
        assert_eq!(got["body"], want["body"], "{name}: body");
    }
}

// req: SNAP-001, API-003 (the restore errors as recorded: each text with
// its lead, all 500s, nothing restored; plan Q101)
#[tokio::test]
async fn restore_errors_as_recorded() {
    replay_from("restore-empty").await;
}

// req: SNAP-001, API-009 (restoring the 2.0.7 capture snapshot by PUT and
// by POST serves what it holds as the reference does, the autopilot
// configuration written anew after each restore; plan Q101, Q106)
#[tokio::test]
async fn the_capture_snapshot_restores_as_recorded() {
    replay_from("jobs-before").await;
}

// req: SNAP-002, BQ-1 (final review of H16: a blocking read waiting above
// what an older snapshot holds answers when the restore commits, at the
// restored table's index; plan Review Focus "Restoring an older snapshot"; one
// that saw the restore's own index waits)
#[tokio::test]
async fn restoring_an_older_snapshot_wakes_blocking_reads() {
    let (api, log) = common::writable_api_with_pools();
    // The pools at index 1, saved.
    let older = common::bytes(common::get(api.clone(), SNAPSHOT).await).await;
    // A pool written at 2; a read waits above it.
    let r = common::send_raw(
        api.clone(),
        "PUT",
        "/v1/node/pools",
        br#"{"Name": "extra"}"#,
    )
    .await;
    assert_eq!(r.status(), 200);
    let waiting = tokio::spawn({
        let api = api.clone();
        async move { common::get(api, "/v1/node/pools?index=2&wait=30s").await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let r = common::send_raw(api.clone(), "PUT", SNAPSHOT, &older).await;
    assert_eq!(r.status(), 200);
    let r = tokio::time::timeout(std::time::Duration::from_secs(5), waiting)
        .await
        .expect("answers at the restore")
        .unwrap();
    assert_eq!(r.headers()["x-nomad-index"], "1");
    let pools = common::json_of(r).await;
    assert_eq!(pools.as_array().unwrap().len(), 2, "the restored pools");
    let restored = log.reader().snapshot().index();
    let uri = format!("/v1/node/pools?index={restored}&wait=30s");
    let answer = common::get(api, &uri);
    let answer = tokio::time::timeout(std::time::Duration::from_millis(100), answer).await;
    assert!(answer.is_err(), "{answer:?}");
}

// req: SNAP-001 (a log that takes no snapshots refuses a restore, behind
// the recorded lead, and one for another server; plan Q101)
#[tokio::test]
async fn a_log_without_snapshots_refuses_a_restore() {
    let mut store = ronin_state::StateStore::new();
    ronin_server::node_pools::bootstrap(&mut store);
    let api = common::api(&store);
    let held = api.log.hold(Box::new(&b"x"[..])).await.unwrap_err();
    assert_eq!(
        held.to_string(),
        "the log halted: this log takes no snapshots"
    );
    let r = common::send_raw(api, "PUT", SNAPSHOT, b"x").await;
    assert_eq!(r.status(), 500);
    assert_eq!(
        common::text(r).await,
        format!("failed to restore from snapshot: {held}")
    );
}

// req: SNAP-001 (H16 review minor: a snapshot of several megabytes, beyond
// axum's default 2 MB body limit, restores through the route; plan Q101)
#[tokio::test]
async fn a_multi_megabyte_snapshot_restores() {
    use ronin_fsm::archive::{Configuration, SnapshotMeta};
    let mut big = ronin_state::StateStore::new();
    ronin_server::node_pools::bootstrap(&mut big);
    let mut txn = big.next_txn();
    // Descriptions that do not compress: a simple generator's hex.
    let mut x: u64 = 0x9e37_79b9_7f4a_7c15;
    for i in 0..1500 {
        let description: String = (0..4096)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                char::from_digit(u32::try_from(x % 16).unwrap(), 16).unwrap()
            })
            .collect();
        txn.upsert_eval(ronin_structs::Evaluation {
            id: format!("{i:08}-0000-0000-0000-000000000000"),
            namespace: "default".into(),
            status: "complete".into(),
            status_description: description,
            ..Default::default()
        });
    }
    txn.commit();
    let state = big.reader().snapshot();
    let meta = SnapshotMeta::new(1, state.index(), 0, Configuration::default(), 1);
    let archive = ronin_server::snapshot::save(&state, &meta, 0).unwrap();
    assert!(archive.len() > 2 * 1024 * 1024, "{} bytes", archive.len());
    let (api, _log) = common::writable_api_with_pools();
    let r = common::send_raw(api.clone(), "PUT", SNAPSHOT, &archive).await;
    assert_eq!(r.status(), 200, "{}", common::text(r).await);
    let r = common::get(api, "/v1/evaluations?per_page=1").await;
    assert_eq!(r.status(), 200);
    assert_eq!(r.headers()["x-nomad-index"], "2");
}

/// Answers a restore of `body`.
async fn put_body(api: ronin_http::Api, body: Body) -> axum::response::Response {
    ronin_http::router(api)
        .oneshot(Request::put(SNAPSHOT).body(body).unwrap())
        .await
        .unwrap()
}

// req: SNAP-001 (restore hardening Task 1: the body is read as it streams;
// a snapshot over the log's limits is refused before the rest is pulled)
#[tokio::test]
async fn oversized_body_is_refused_while_streaming() {
    use futures_util::StreamExt as _;
    use ronin_fsm::archive::{Configuration, Limits, SnapshotMeta, write_archive};
    use std::sync::atomic::{AtomicUsize, Ordering};
    // A state.bin of 1 MiB that does not compress.
    let mut x: u64 = 0x9e37_79b9_7f4a_7c15;
    let state_bin: Vec<u8> = (0..1 << 20)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x.to_le_bytes()[0]
        })
        .collect();
    let meta = SnapshotMeta::new(1, 1, 0, Configuration::default(), 1);
    let archive = write_archive(Vec::new(), &meta, &state_bin, 0).unwrap();
    let (api, _log) = common::writable_api_with_limits(Limits {
        state_bin: 1024,
        small_member: 1024,
    });
    let pulled = std::sync::Arc::new(AtomicUsize::new(0));
    let chunks = archive
        .chunks(4096)
        .map(axum::body::Bytes::copy_from_slice)
        .collect::<Vec<_>>();
    let body = Body::from_stream(futures_util::stream::iter(chunks).map({
        let pulled = pulled.clone();
        move |chunk| {
            pulled.fetch_add(chunk.len(), Ordering::SeqCst);
            Ok::<_, std::io::Error>(chunk)
        }
    }));
    let r = put_body(api, body).await;
    assert_eq!(r.status(), 500);
    assert_eq!(
        common::text(r).await,
        "failed to restore from snapshot: snapshot state.bin is larger than the limit of 1024 bytes"
    );
    let pulled = pulled.load(Ordering::SeqCst);
    assert!(
        pulled < 64 * 1024,
        "pulled {pulled} of {} bytes",
        archive.len()
    );
}

// req: SNAP-001 (restore hardening Task 1: an upload cut off midway is the
// restore error, changes nothing, and lets the next restore run)
#[tokio::test]
async fn aborted_upload_fails_cleanly() {
    let (api, _log) = common::writable_api_with_pools();
    let archive = common::bytes(common::get(api.clone(), SNAPSHOT).await).await;
    let before = api.log.reader().snapshot().index();
    let half = axum::body::Bytes::copy_from_slice(&archive[..archive.len() / 2]);
    let body = Body::from_stream(futures_util::stream::iter([
        Ok(half),
        Err(std::io::Error::other("the client went away")),
    ]));
    let r = put_body(api.clone(), body).await;
    assert_eq!(r.status(), 500);
    assert_eq!(
        common::text(r).await,
        "failed to restore from snapshot: failed to decompress snapshot: unexpected EOF"
    );
    assert_eq!(api.log.reader().snapshot().index(), before);
    let r = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        common::send_raw(api, "PUT", SNAPSHOT, &archive),
    )
    .await
    .expect("the aborted restore let go");
    assert_eq!(r.status(), 200);
}

// req: SNAP-001 (restore hardening Task 1, ruling R1: a restore that
// arrives while another runs waits for it, and then runs)
#[tokio::test]
async fn restores_are_serialised() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let (api, _log) = common::writable_api_with_pools();
    let first = common::bytes(common::get(api.clone(), SNAPSHOT).await).await;
    let r = common::send_raw(
        api.clone(),
        "PUT",
        "/v1/node/pools",
        br#"{"Name": "extra"}"#,
    )
    .await;
    assert_eq!(r.status(), 200);
    let second = common::bytes(common::get(api.clone(), SNAPSHOT).await).await;
    // The first restore's body comes in two parts; the test holds the
    // second part back.
    let (tx, rx) = tokio::sync::mpsc::channel::<axum::body::Bytes>(1);
    let body = Body::from_stream(futures_util::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|c| (Ok::<_, std::io::Error>(c), rx))
    }));
    let mid = first.len() / 2;
    tx.send(axum::body::Bytes::copy_from_slice(&first[..mid]))
        .await
        .unwrap();
    let running = tokio::spawn(put_body(api.clone(), body));
    // Room in the channel: the first part was pulled.
    drop(tx.reserve().await.unwrap());
    // The second restore's body notes when it is first pulled.
    let pulled = std::sync::Arc::new(AtomicBool::new(false));
    let body = Body::from_stream(futures_util::stream::once({
        let pulled = pulled.clone();
        async move {
            pulled.store(true, Ordering::SeqCst);
            Ok::<_, std::io::Error>(axum::body::Bytes::from(second))
        }
    }));
    let waiting = tokio::spawn(put_body(api.clone(), body));
    // Let the second restore get as far as it can; it must not read yet.
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert!(
        !pulled.load(Ordering::SeqCst),
        "the second restore waits for the first before it reads"
    );
    tx.send(axum::body::Bytes::copy_from_slice(&first[mid..]))
        .await
        .unwrap();
    drop(tx);
    assert_eq!(running.await.unwrap().status(), 200);
    assert_eq!(waiting.await.unwrap().status(), 200);
    // The second restore came last: its pools stand.
    let pools = common::json_of(common::get(api, "/v1/node/pools").await).await;
    assert_eq!(pools.as_array().unwrap().len(), 3);
}

/// A log whose restores fail for what it holds.
#[derive(Debug)]
struct Fails(std::sync::Mutex<Option<RestoreError>>);

impl Log for Fails {
    fn write(&self, _: Write) -> BoxFuture<'_, Result<(u64, Applied), LogError>> {
        unreachable!()
    }

    fn reader(&self) -> ronin_state::StateReader {
        ronin_state::StateStore::new().reader()
    }

    fn restore(
        &self,
        _: Box<dyn std::io::Read + Send>,
    ) -> BoxFuture<'_, Result<u64, RestoreError>> {
        Box::pin(async { Err(self.0.lock().unwrap().take().unwrap()) })
    }
}

// req: SNAP-001, API-003 (raft restore Q7: before the restore is proposed a
// failure says why, behind the recorded lead; after that it answers as a write)
#[tokio::test]
async fn a_restore_the_group_does_not_take_says_why() {
    let old = StageError::UnknownMethod("10.0.0.2:4647".into());
    for (e, want) in [
        (
            RestoreError::NoMajority,
            "failed to restore from snapshot: no majority of the servers took the archive",
        ),
        (
            RestoreError::NoSpace {
                dir: "/data/server/restores".into(),
                free: (101 << 20) - 1,
            },
            "failed to restore from snapshot: not enough disk space in /data/server/restores: \
             100 MiB free, 512 MiB must stay free",
        ),
        (
            old.into(),
            "failed to restore from snapshot: server 10.0.0.2:4647 cannot take part in a restore",
        ),
        (
            RestoreError::MajorityLost,
            "leadership lost while committing log",
        ),
        (
            LogError::NotLeader("10.0.0.2:4647".into()).into(),
            "No cluster leader",
        ),
    ] {
        let mut api = common::api(&ronin_state::StateStore::new());
        api.log = Arc::new(Fails(Some(e).into()));
        let r = common::send_raw(api, "PUT", SNAPSHOT, b"x").await;
        assert_eq!(r.status(), 500);
        assert_eq!(common::text(r).await, want);
    }
}
