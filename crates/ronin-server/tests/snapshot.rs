//! Snapshot saves of the committed state (SNAP-001, SNAP-002; jobs HTTP API
//! plan H16, Q100).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use indexmap::IndexMap;
use kiyome_codec::Budget;
use ronin_fsm::archive::{Configuration, Server, SnapshotMeta, read_archive};
use ronin_state::{StateExt as _, StateStore, Txn, restore_budget};
use ronin_structs::{AllocMetric, Allocation, Evaluation, Job};
use serde_json::json;

/// The 2.0.7 capture snapshot.
fn captured() -> Vec<u8> {
    std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/wire/rpc/nomad-2.0.7/snapshot.snap"
    ))
    .unwrap()
}

fn meta(index: u64) -> SnapshotMeta {
    SnapshotMeta::new(
        1,
        index,
        1_797_407_281_898,
        Configuration {
            servers: vec![Server {
                suffrage: 0,
                id: "45cb11f6-1dfe-0d41-e125-7e7f6045803e".into(),
                address: "127.0.0.1:4647".into(),
            }],
        },
        1,
    )
}

// req: SNAP-002 (a save reads back: its meta as given, its state the
// committed one; plan Q100)
#[test]
fn a_saved_snapshot_reads_back() {
    let mut store = StateStore::new();
    ronin_server::node_pools::bootstrap(&mut store);
    let state = store.reader().snapshot();
    let bytes = ronin_server::snapshot::save(&state, &meta(state.index()), 1_797_407_281).unwrap();
    let archive = read_archive(bytes.as_slice()).unwrap();
    assert_eq!(archive.meta.id, "1-1-1797407281898");
    assert_eq!(archive.meta.index, 1);
    assert_eq!(archive.meta.peers, vec!["127.0.0.1:4647".to_owned()]);
    let mut other = StateStore::new();
    let restored = other.restore(1, &archive.state_bin).unwrap();
    assert_eq!(restored.scheduler_config(), state.scheduler_config());
    assert_eq!(restored.node_pools().count(), state.node_pools().count());
    assert_eq!(restored.namespaces().count(), 1);
}

// req: SNAP-001, SNAP-002 (a save after restoring the capture keeps the
// records ronin does not model, byte for byte; plan Q100, Q106)
#[test]
fn save_keeps_opaque_records() {
    let captured = read_archive(captured().as_slice()).unwrap();
    let mut store = StateStore::new();
    let state = store
        .restore(captured.meta.index, &captured.state_bin)
        .unwrap();
    let opaque: Vec<(u8, Vec<u8>)> = state
        .opaque_records()
        .map(|(k, v)| (k, v.to_vec()))
        .collect();
    assert!(opaque.iter().any(|(k, _)| *k == 22), "encrypted variables");
    let bytes = ronin_server::snapshot::save(&state, &meta(state.index()), 0).unwrap();
    let saved = read_archive(bytes.as_slice()).unwrap();
    let mut again = StateStore::new();
    let back = again.restore(saved.meta.index, &saved.state_bin).unwrap();
    let back_opaque: Vec<(u8, Vec<u8>)> = back
        .opaque_records()
        .map(|(k, v)| (k, v.to_vec()))
        .collect();
    assert_eq!(back_opaque, opaque);
    assert_eq!(back.jobs().count(), state.jobs().count());
}

/// The elements and the bytes that restoring `state_bin` is charged.
fn charge(state_bin: &[u8]) -> (u64, u64) {
    let mut budget = Budget::new(u64::MAX);
    StateStore::decode_snapshot_with_budget(state_bin, &mut budget).unwrap();
    let (elements, bytes) = (budget.remaining(), budget.remaining_bytes());
    (u64::MAX - elements, u64::MAX - bytes)
}

/// The `state.bin` of a save of what `write` writes.
fn state_bin(write: impl FnOnce(&mut Txn<'_>)) -> Vec<u8> {
    let mut store = StateStore::new();
    let mut txn = store.txn(1).unwrap();
    write(&mut txn);
    let mut bin = Vec::new();
    txn.commit().write_snapshot(&mut bin).unwrap();
    bin
}

/// Saves of ronin that hold `n` times one thing: a job with 3 allocations, made
/// from the capture's largest ones; a job of many small tasks; an evaluation
/// whose group was not placed; one of many groups that were. For its size, the
/// last one takes the most memory of all that was tried.
fn honest_saves(n: usize) -> [(&'static str, Vec<u8>); 4] {
    let captured = read_archive(captured().as_slice()).unwrap();
    let template = StateStore::new()
        .restore(captured.meta.index, &captured.state_bin)
        .unwrap();
    let job = template
        .jobs()
        .max_by_key(|j| kiyome_codec::to_vec(&***j).unwrap().len())
        .unwrap();
    let alloc = template
        .allocs()
        .max_by_key(|a| kiyome_codec::to_vec(&***a).unwrap().len())
        .unwrap();
    let allocs = state_bin(|txn| {
        for j in 0..n {
            let id = format!("job-{j}");
            txn.upsert_job(Job {
                id: id.clone(),
                ..(**job).clone()
            });
            for a in 0..3 {
                txn.upsert_alloc(Allocation {
                    id: format!("{j:08}-0000-0000-0000-{a:012}"),
                    job_id: id.clone(),
                    ..(**alloc).clone()
                });
            }
        }
    });
    let task = |t| json!({"Name": format!("t{t}"), "Driver": "raw_exec"});
    let tasks: Vec<_> = (0..1000).map(task).collect();
    let groups = [json!({"Name": "g", "Count": 0, "Tasks": tasks})];
    let job = json!({"ID": "j", "Name": "j", "Type": "service", "TaskGroups": groups});
    let job: Job = serde_json::from_value(job).unwrap();
    let tasks = state_bin(|txn| {
        for j in 0..n {
            txn.upsert_job(Job {
                id: format!("job-{j}"),
                ..job.clone()
            });
        }
    });
    let failed = AllocMetric {
        nodes_evaluated: 3,
        nodes_available: Some([("dc1".to_owned(), 3)].into()),
        constraint_filtered: Some([("${attr.kernel.name} = linux".to_owned(), 3)].into()),
        ..AllocMetric::default()
    };
    let evals = |groups: usize, failed: Option<IndexMap<_, _>>| {
        state_bin(|txn| {
            for e in 0..n {
                txn.upsert_eval(Evaluation {
                    id: format!("{e:08}-0000-0000-0000-000000000000"),
                    namespace: "default".into(),
                    job_id: "j".into(),
                    failed_tg_allocs: failed.clone(),
                    queued_allocations: Some((0..groups).map(|g| (format!("g{g}"), 0)).collect()),
                    ..Evaluation::default()
                });
            }
        })
    };
    let failed = [("g0".to_owned(), Some(failed))].into();
    [
        ("a job with 3 allocations", allocs),
        ("a job of 1000 tasks", tasks),
        (
            "an evaluation of a group not placed",
            evals(1, Some(failed)),
        ),
        ("an evaluation of 1000 groups placed", evals(1000, None)),
    ]
}

// req: SNAP-001 (request limits Q8: whatever an honest save holds, it is
// charged at most half of what a large one of its size may be)
#[test]
fn an_honest_save_has_room_in_its_budget() {
    // Of a size where the least budget, 256 MiB, does not count.
    let per_byte = restore_budget(1 << 30).remaining_bytes() >> 30;
    for (what, bin) in honest_saves(20) {
        let (_, bytes) = charge(&bin);
        let len = u64::try_from(bin.len()).unwrap();
        assert!(2 * bytes <= per_byte * len, "{what}: {bytes} for {len}");
    }
}

// req: SNAP-001 (calibrates `ronin_state::MAX_RESTORE_ELEMENTS` and
// `restore_budget`: run with `--run-ignored only --no-capture` and keep their
// doc comments in step)
#[test]
#[ignore = "measurement"]
fn measure_restore_charges() {
    let captured = read_archive(captured().as_slice()).unwrap().state_bin;
    for (what, bin) in [("the capture", captured)]
        .into_iter()
        .chain(honest_saves(100))
    {
        let (elements, bytes) = charge(&bin);
        println!(
            "{what}: {} bytes, {elements} elements, {bytes} bytes charged",
            bin.len()
        );
    }
}
