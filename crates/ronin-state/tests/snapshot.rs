//! Snapshot restore and save: errors, index records, opaque records, and
//! watches across a restore (SNAP-001, SNAP-002, STS-3).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::collections::BTreeMap;
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::task::{Context, Waker};

use ronin_state::{SnapshotError, StateExt, StateStore, Table, Watch, WatchKey, WatchSet};
use ronin_structs::secret::SecretBytes;
use ronin_structs::{Allocation, Job, Node, SnapshotIndexEntry};

fn ready(w: &mut Watch) -> bool {
    Pin::new(w)
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_ready()
}

fn rec(out: &mut Vec<u8>, kind: u8, value: &impl serde::Serialize) {
    out.push(kind);
    out.extend(kiyome_codec::to_vec(value).unwrap());
}

fn index(key: &str, value: u64) -> SnapshotIndexEntry {
    SnapshotIndexEntry {
        key: key.into(),
        value,
    }
}

fn node(id: &str) -> Node {
    Node {
        id: id.into(),
        node_pool: "default".into(),
        ..Default::default()
    }
}

fn job(id: &str) -> Job {
    Job {
        namespace: "default".into(),
        id: id.into(),
        ..Default::default()
    }
}

// req: SNAP-001 (node registration plan Q1: the decoded allocations of one job
// hold it once, also when the job itself is gone)
#[test]
fn decoded_records_share_a_job() {
    let mut store = StateStore::new();
    let mut txn = store.next_txn();
    for id in ["a", "b"] {
        txn.upsert_node(node(id));
        // On different nodes, for different evaluations.
        txn.upsert_alloc(Allocation {
            id: id.into(),
            node_id: id.into(),
            eval_id: id.into(),
            job: Some(job("gone").into()),
            ..Default::default()
        });
    }
    let saved = txn.commit();
    assert_eq!(saved.node_count(), 2);
    let mut bin = Vec::new();
    saved.write_snapshot(&mut bin).unwrap();
    let state = StateStore::new().restore(9, &bin).unwrap();
    let held = |id: &str| state.alloc(id).unwrap().job.clone().unwrap();
    assert_eq!(*held("a"), job("gone"));
    assert!(std::sync::Arc::ptr_eq(&held("a"), &held("b")));
}

// req: SNAP-001
#[test]
fn index_records_and_defaults() {
    let mut bin = vec![0x80];
    rec(&mut bin, 2, &index("nodes", 7));
    rec(&mut bin, 2, &index("csi_plugins", 3));
    rec(&mut bin, 0, &node("n1"));
    rec(&mut bin, 1, &job("web"));
    let s = StateStore::new().restore(9, &bin).unwrap();

    assert_eq!(s.table_index(Table::Nodes), 7);
    // Data without an index record gets the restore index.
    assert_eq!(s.table_index(Table::Jobs), 9);
    // No data, no record: never written.
    assert_eq!(s.table_index(Table::Evals), 0);

    // Saving merges modelled and unmodelled index records by name.
    let mut out = Vec::new();
    s.write_snapshot(&mut out).unwrap();
    let mut expected = vec![0x80];
    rec(&mut expected, 2, &index("csi_plugins", 3));
    rec(&mut expected, 2, &index("jobs", 9));
    rec(&mut expected, 2, &index("nodes", 7));
    rec(&mut expected, 0, &node("n1"));
    rec(&mut expected, 1, &job("web"));
    assert_eq!(out, expected);
}

// req: SNAP-002
#[test]
fn an_empty_state_saves_as_the_header_only() {
    let store = StateStore::new();
    let mut out = Vec::new();
    store.snapshot().write_snapshot(&mut out).unwrap();
    assert_eq!(out, [0x80]);
    let s = StateStore::new().restore(1, &out).unwrap();
    assert_eq!(s.nodes().count(), 0);
    assert_eq!(s.opaque_records().count(), 0);
}

// req: SNAP-001
#[test]
fn unknown_record_types_are_kept_in_order() {
    let mut bin = vec![0x80];
    rec(&mut bin, 99, &vec![1u8, 2]);
    rec(&mut bin, 0, &node("n1"));
    rec(&mut bin, 14, &"config");
    let s = StateStore::new().restore(2, &bin).unwrap();
    let opaque: Vec<(u8, Vec<u8>)> = s.opaque_records().map(|(k, b)| (k, b.to_vec())).collect();
    assert_eq!(
        opaque,
        [
            (99, kiyome_codec::to_vec(&vec![1u8, 2]).unwrap()),
            (14, kiyome_codec::to_vec(&"config").unwrap())
        ]
    );
}

// req: SNAP-001 (restore hardening R2: a state.bin holds at most one
// record per MIN_RECORD_BYTES of its length, so tiny records cannot expand
// into a flood of default-filled structs)
#[test]
fn empty_record_bomb_is_refused() {
    // 100 000 empty maps, each a default node: 200 001 bytes.
    let mut bomb = vec![0x80];
    for _ in 0..100_000 {
        bomb.extend([0, 0x80]);
    }
    let err = StateStore::decode_snapshot(&bomb).unwrap_err();
    assert!(
        matches!(err, SnapshotError::TooManyRecords(12_500)),
        "{err}"
    );
    assert_eq!(
        err.to_string(),
        "snapshot state.bin holds more records than the limit of 12500"
    );

    // At the budget: 64 bytes hold 4 records, the last one padding.
    let mut bin = vec![0x80];
    for _ in 0..3 {
        bin.extend([120, 0x80]);
    }
    rec(&mut bin, 120, &"x".repeat(53));
    assert_eq!(bin.len(), 64);
    StateStore::decode_snapshot(&bin).unwrap();
    // One more record is over it.
    bin.extend([120, 0x80]);
    assert!(matches!(
        StateStore::decode_snapshot(&bin),
        Err(SnapshotError::TooManyRecords(4))
    ));
    // What a server wrote or accepted has no such limit (request limits Q7).
    StateStore::decode_accepted(&bin).unwrap();
}

/// The `state.bin` of every snapshot archive under `fixtures/`.
fn fixture_state_bins() -> Vec<(std::path::PathBuf, Vec<u8>)> {
    fn walk(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(&path, out);
            } else if path.extension().is_some_and(|e| e == "snap") {
                out.push(path);
            }
        }
    }
    let mut paths = Vec::new();
    walk(
        std::path::Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/../../fixtures")),
        &mut paths,
    );
    paths
        .into_iter()
        .map(|p| {
            let bin = kiyome_testkit::wire::snapshot_state_bin(&std::fs::read(&p).unwrap());
            (p, bin.unwrap())
        })
        .collect()
}

// req: SNAP-001 (one decode budget spans the whole state.bin)
#[test]
fn a_restore_over_the_element_budget_is_refused() {
    let (_, bin) = &fixture_state_bins()[0];
    let decode = |elements| {
        let mut budget = kiyome_codec::Budget::new(elements);
        StateStore::decode_snapshot_with_budget(bin, &mut budget)
    };
    let err = decode(10).unwrap_err();
    assert!(matches!(err, SnapshotError::Budget { limit: 10 }), "{err}");
    assert_eq!(err.to_string(), "snapshot exceeds 10 decoded elements");
    // The header is charged too.
    assert!(matches!(decode(0), Err(SnapshotError::Budget { limit: 0 })));
}

// req: SNAP-001, ARC-6 (request limits Q8: a state.bin may take 256 MiB of
// memory, or 24 times its size if that is more)
#[test]
fn the_budget_of_a_restore_follows_its_size() {
    let budget = |len: usize| {
        let budget = ronin_state::restore_budget(len);
        assert_eq!(budget.remaining(), ronin_state::MAX_RESTORE_ELEMENTS);
        budget.remaining_bytes()
    };
    assert_eq!(budget(0), 256 << 20);
    let most = (256 << 20) / 24;
    assert_eq!(budget(most), 256 << 20);
    assert_eq!(budget(most + 1), (256 << 20) + 8);
    assert_eq!(budget(4 << 30), 96 << 30);
}

// req: SNAP-001, ARC-6 (request limits Q7, Q8: a job of empty tasks, a byte
// each, is refused before it takes its memory; one that is in the log or in a
// server's own snapshot already is decoded)
#[test]
fn a_restore_over_the_byte_budget_is_refused() {
    // A little over 256 MiB: 400 KB here.
    let tasks = (256 << 20) / size_of::<ronin_structs::Task>() + 1;
    let mut bin = vec![0x80, 1];
    bin.extend(b"\x82\xa2ID\xa1j\xaaTaskGroups\x91\x81\xa5Tasks\xdd");
    bin.extend(u32::try_from(tasks).unwrap().to_be_bytes());
    bin.resize(bin.len() + tasks, 0x80);
    let err = StateStore::decode_snapshot(&bin).map(drop).unwrap_err();
    assert_eq!(
        err.to_string(),
        "snapshot takes more than the limit of 268435456 bytes in memory"
    );
    StateStore::decode_accepted(&bin).unwrap();
}

// req: SNAP-001, ARC-6 (request limits, Task 6: the budget of bytes does not
// see into what serde buffers: no record may hold such a type)
#[test]
fn no_record_has_a_type_the_byte_budget_misses() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let structs = std::fs::read_dir(root.join("../ronin-structs/src")).unwrap();
    let structs = structs.map(|file| file.unwrap().path());
    // The record of a Raft snapshot is declared here.
    for path in structs.chain([root.join("src/snapshot.rs")]) {
        let text = std::fs::read_to_string(&path).unwrap();
        for word in ["flatten", "untagged", "tag = "] {
            assert!(!text.contains(word), "{word} in {}", path.display());
        }
    }
}

// req: SNAP-001 (the element cap leaves room for every recorded snapshot)
#[test]
fn the_fixture_corpus_decodes_within_the_budget() {
    let bins = fixture_state_bins();
    assert!(
        bins.len() >= 3,
        "{:?}",
        bins.iter().map(|b| &b.0).collect::<Vec<_>>()
    );
    for (path, bin) in &bins {
        StateStore::decode_snapshot(bin).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    }
}

// req: SNAP-001 (restore hardening: a record that declares a nested
// collection longer than the remaining input fails without allocating for
// it; guards kiyome-codec's pre-allocation cap)
#[test]
fn nested_array_bomb_fails_fast() {
    // A job whose TaskGroups claims 2^32 - 1 elements (array32) and has none.
    let mut bin = vec![0x80, 1, 0x81, 0xaa];
    bin.extend(b"TaskGroups");
    bin.extend([0xdd, 0xff, 0xff, 0xff, 0xff]);
    // Pre-allocating for the claim would abort, not return an error:
    // kiyome-codec caps pre-allocation by the remaining input.
    match StateStore::decode_snapshot(&bin).unwrap_err() {
        SnapshotError::Record {
            record: 0,
            kind: 1,
            offset: 1,
            source: kiyome_codec::Error::Truncated,
        } => {}
        e => panic!("{e}"),
    }
}

// req: SNAP-001
#[test]
fn malformed_input_fails_and_leaves_the_store_unchanged() {
    let mut store = StateStore::new();
    let mut txn = store.txn(5).unwrap();
    txn.upsert_node(node("keep"));
    let _ = txn.commit();

    let err = store.restore(9, &[]).unwrap_err();
    assert!(
        matches!(err, SnapshotError::Header(kiyome_codec::Error::Truncated)),
        "{err}"
    );
    assert_eq!(err.to_string(), "snapshot header: unexpected end of input");
    assert!(std::error::Error::source(&err).is_some());

    // A node record that is a string.
    let mut bin = vec![0x80];
    rec(&mut bin, 0, &node("n1"));
    let bad_at = bin.len();
    rec(&mut bin, 0, &"not a node");
    rec(&mut bin, 0, &node("n2"));
    match store.restore(9, &bin).unwrap_err() {
        SnapshotError::Record {
            record,
            kind,
            offset,
            ..
        } => assert_eq!((record, kind, offset), (1, 0, bad_at)),
        e => panic!("{e}"),
    }
    // The text is reported: it may not hold what may be a variable's value.
    let cut = format!("a, expected hunter2{}", "x".repeat(2000));
    for (value, expected) in [
        ("hunter2", ", expected struct Node"),
        ("a\", expected hunter2", ", expected struct Node"),
        // The codec cuts the text at 1 KiB, before its own words.
        (&cut, ""),
    ] {
        let mut bin = vec![0x80];
        rec(&mut bin, 0, &value);
        assert_eq!(
            store.restore(9, &bin).unwrap_err().to_string(),
            format!("snapshot record 0 (type 0) at byte 1: invalid type: string{expected}")
        );
    }

    // A truncated record of an unmodelled type.
    let mut bin = vec![0x80];
    rec(&mut bin, 40, &vec![1u8, 2, 3]);
    bin.pop();
    let err = store.restore(9, &bin).unwrap_err();
    assert_eq!(
        err.to_string(),
        "snapshot record 0 (type 40) at byte 1: unexpected end of input"
    );

    let err = store.restore(0, &[0x80]).unwrap_err();
    assert!(matches!(err, SnapshotError::ZeroIndex));
    assert_eq!(err.to_string(), "snapshot restore at index 0");

    let s = store.snapshot();
    assert_eq!(s.index(), 5);
    assert!(s.node("keep").is_some());
}

// req: SEC-004 (raft restore, final review: an error that is reported quotes
// nothing of what it could not decode, and still names our own fields)
#[test]
fn an_error_without_content_quotes_no_input() {
    for (text, want) in [
        (
            "invalid type: integer `4711`, expected a string",
            "invalid type: integer, expected a string",
        ),
        (
            "invalid value: character `\"`, expected a map",
            "invalid value: character, expected a map",
        ),
        (
            "unknown variant `hunter2`, expected `Set` or `Delete`",
            "unknown variant, expected `Set` or `Delete`",
        ),
        (
            "unknown field `a`, expected hunter2`, expected one of `ID`, `TTL`",
            "unknown field, expected one of `ID`, `TTL`",
        ),
        (
            r#"invalid duration "a, expected hunter2""#,
            "invalid duration",
        ),
        ("missing field `ID`", "missing field `ID`"),
        ("duplicate field `ID`", "duplicate field `ID`"),
        (
            "invalid length 3, expected 2 elements",
            "invalid length 3, expected 2 elements",
        ),
    ] {
        let e = ronin_state::without_content(kiyome_codec::Error::Message(text.into()));
        assert_eq!(e.to_string(), want);
    }
    let e = ronin_state::without_content(kiyome_codec::Error::Truncated);
    assert!(matches!(e, kiyome_codec::Error::Truncated));
}

// req: SNAP-001
#[test]
fn restore_replaces_the_state_and_later_txns_follow_it() {
    let mut store = StateStore::new();
    let mut txn = store.txn(50).unwrap();
    txn.upsert_node(node("old"));
    let _ = txn.commit();

    // An operator restore may go back in Raft index.
    let mut bin = vec![0x80];
    rec(&mut bin, 0, &node("new"));
    let s = store.restore(30, &bin).unwrap();
    assert!(s.node("old").is_none());
    assert!(store.snapshot().node("new").is_some());
    assert!(store.txn(30).is_err());
    assert_eq!(store.txn(31).unwrap().index(), 31);
}

// req: STS-3, SNAP-001
#[test]
fn restore_wakes_every_watch() {
    let mut store = StateStore::new();
    let reader = store.reader();
    let mut ws = WatchSet::new();
    ws.key(&WatchKey::Node("n1".into()));
    let mut before = reader.watch(&ws, 0);
    let mut table = reader.watch(WatchSet::new().table(Table::Evals), 0);

    let s = store.restore(10, &[0x80]).unwrap();
    assert!(ready(&mut before));
    assert!(ready(&mut table));

    // A query that ran before the restore and starts waiting after it sees
    // the restore as a change, even for keys the snapshot does not hold.
    let mut late = reader.watch(&ws, 4);
    assert!(ready(&mut late));
    let mut current = reader.watch(&ws, s.index());
    assert!(!ready(&mut current));
}

struct FailingWriter;

impl std::io::Write for FailingWriter {
    fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
        Err(std::io::Error::other("disk full"))
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

// req: SNAP-002
#[test]
fn write_errors_are_reported() {
    let mut store = StateStore::new();
    let mut txn = store.txn(1).unwrap();
    txn.upsert_node(node("n1"));
    let s = txn.commit();
    let err = s.write_snapshot(&mut FailingWriter).unwrap_err();
    assert!(matches!(err, SnapshotError::Io(_)));
    assert_eq!(err.to_string(), "writing the snapshot: disk full");
}

// req: SNAP-001 (H16 review minor: a snapshot decodes without the store,
// off its lock, and installs at an index chosen later: tables without an
// index record take that index, the snapshot's own records stay)
#[test]
fn a_decoded_snapshot_installs_at_a_later_index() {
    use ronin_state::{StateStore, Table};
    let mut source = StateStore::new();
    let mut txn = source.txn(4).unwrap();
    txn.upsert_eval(ronin_structs::Evaluation {
        id: "e".into(),
        ..Default::default()
    });
    txn.commit();
    let mut bin = Vec::new();
    source.reader().snapshot().write_snapshot(&mut bin).unwrap();
    // The same records without their index records.
    let decoded = StateStore::decode_snapshot(&bin).unwrap();
    let mut store = StateStore::new();
    let s = store.install(9, decoded).unwrap();
    assert_eq!(s.index(), 9);
    assert_eq!(s.restored_at(), 9);
    assert_eq!(s.table_index(Table::Evals), 4, "the snapshot's record");
    assert!(s.eval("e").is_some());
    assert!(matches!(
        store.install(0, StateStore::decode_snapshot(&bin).unwrap()),
        Err(ronin_state::SnapshotError::ZeroIndex)
    ));
    // A table with data but no index record takes the install's index.
    let records: Vec<u8> = {
        let mut out = vec![0x80];
        out.push(3); // an evaluation record, no index record
        out.extend(
            kiyome_codec::to_vec(&ronin_structs::Evaluation {
                id: "f".into(),
                ..Default::default()
            })
            .unwrap(),
        );
        out
    };
    let s = StateStore::new()
        .install(12, StateStore::decode_snapshot(&records).unwrap())
        .unwrap();
    assert_eq!(s.table_index(Table::Evals), 12);
}

// req: SNAP-001 (raft restore Q7: a decoded snapshot takes the configurations it
// lacks, at the index it is installed at; a scheduler configuration of its own
// stays)
#[test]
fn a_decoded_snapshot_takes_the_configurations_it_lacks() {
    use ronin_state::{StateStore, Table};
    use ronin_structs::SchedulerConfiguration;
    use ronin_structs::autopilot::AutopilotConfig;
    let config = |algorithm: &str| SchedulerConfiguration {
        scheduler_algorithm: algorithm.into(),
        ..Default::default()
    };
    let autopilot = AutopilotConfig {
        max_trailing_logs: 7,
        ..Default::default()
    };
    let mut own = StateStore::new();
    let mut txn = own.txn(4).unwrap();
    txn.set_scheduler_config(config("spread"));
    txn.set_autopilot_config(AutopilotConfig {
        max_trailing_logs: 8,
        ..Default::default()
    });
    txn.commit();
    // A Raft snapshot has an autopilot configuration of its own, too.
    let mut whole = Vec::new();
    own.snapshot().write_raft_snapshot(&mut whole).unwrap();
    let mut decoded = StateStore::decode_snapshot(&whole).unwrap();
    decoded.set_missing_configs(9, config("binpack"), autopilot);
    let s = StateStore::new().install(9, decoded).unwrap();
    assert_eq!(s.scheduler_config(), own.snapshot().scheduler_config());
    assert_eq!(s.autopilot_config(), own.snapshot().autopilot_config());
    for (source, algorithm) in [(StateStore::new(), "binpack"), (own, "spread")] {
        let mut bin = Vec::new();
        source.snapshot().write_snapshot(&mut bin).unwrap();
        let mut decoded = StateStore::decode_snapshot(&bin).unwrap();
        decoded.set_missing_configs(9, config("binpack"), autopilot);
        let s = StateStore::new().install(9, decoded).unwrap();
        let scheduler = s.scheduler_config().unwrap();
        assert_eq!(scheduler.scheduler_algorithm, algorithm);
        // No snapshot has an index record for it.
        assert_eq!(s.table_index(Table::SchedulerConfig), 9);
        let own = algorithm == "spread";
        assert_eq!(scheduler.modify_index, if own { 0 } else { 9 });
        assert_eq!(scheduler.create_index, scheduler.modify_index);
        let set = s.autopilot_config().unwrap();
        assert_eq!((set.create_index, set.modify_index), (9, 9));
        assert_eq!(set.max_trailing_logs, 7);
    }
}

// req: FSM-3, SNAP-002 (raft restore Task 6: a Raft snapshot is an operator's
// save and one record more, with all that save lacks; it is not kept as an
// unknown record, so the next save is the first one again)
#[test]
fn a_raft_snapshot_has_what_a_save_lacks() {
    use ronin_structs::autopilot::AutopilotConfig;
    use ronin_structs::variable::Variable;
    let variable = |namespace: &str, path: &str| Variable {
        namespace: namespace.into(),
        path: path.into(),
        items: [("key".to_owned(), format!("{namespace}/{path}"))].into(),
        ..Default::default()
    };
    let mut store = StateStore::new();
    let mut txn = store.txn(3).unwrap();
    txn.upsert_job(job("web"));
    txn.upsert_job_submission(submission("web", 0));
    txn.commit();
    let mut txn = store.txn(4).unwrap();
    txn.set_scheduler_config(ronin_structs::SchedulerConfiguration::default());
    txn.set_autopilot_config(AutopilotConfig {
        create_index: 2,
        modify_index: 4,
        ..Default::default()
    });
    txn.commit();
    let mut txn = store.txn(5).unwrap();
    txn.upsert_variable(variable("a", "p"));
    txn.upsert_variable(variable("b", "p"));
    txn.set_missing_signing_key(b"the key".to_vec().into());
    txn.upsert_variable(Variable {
        items: std::collections::BTreeMap::new(),
        ..variable("b", "q")
    });
    let s = txn.commit();

    let (mut save, mut raft) = (Vec::new(), Vec::new());
    s.write_snapshot(&mut save).unwrap();
    s.write_raft_snapshot(&mut raft).unwrap();
    assert_eq!(raft[..save.len()], save);
    assert_eq!(raft[save.len()], 255);
    assert!(!StateStore::decode_snapshot(&save).unwrap().is_whole());
    let decoded = StateStore::decode_snapshot(&raft).unwrap();
    assert!(decoded.is_whole());
    assert!(!save.windows(7).any(|w| w == b"the key"));

    let r = StateStore::new().install(9, decoded).unwrap();
    assert_eq!(r.signing_key().unwrap().as_bytes(), b"the key");
    assert_eq!(r.autopilot_config(), s.autopilot_config());
    assert!(r.variables(None, "").eq(s.variables(None, "")));
    assert_eq!(r.variables(None, "").count(), 3);
    assert!(r.table_indexes().eq(s.table_indexes()));
    assert_eq!(r.table_index(Table::JobSubmission), 3);
    assert_eq!(r.table_index(Table::SchedulerConfig), 4);
    assert_eq!(r.table_index(Table::Variables), 5);
    let mut again = Vec::new();
    r.write_snapshot(&mut again).unwrap();
    assert_eq!(again, save);
}

// req: SNAP-001 (ADR-0018: an operator's save has no signing key and takes that of the
// running group; a snapshot of the group keeps its own)
#[test]
fn a_save_takes_the_running_signing_key() {
    let mut store = StateStore::new();
    let mut txn = store.next_txn();
    txn.set_missing_signing_key(b"own".to_vec().into());
    let s = txn.commit();
    let (mut save, mut raft) = (Vec::new(), Vec::new());
    s.write_snapshot(&mut save).unwrap();
    s.write_raft_snapshot(&mut raft).unwrap();
    let running = SecretBytes::from(b"running".to_vec());
    for (bytes, before, after) in [(save, None, "running"), (raft, Some("own"), "own")] {
        let mut decoded = StateStore::decode_snapshot(&bytes).unwrap();
        let key = decoded.signing_key().map(SecretBytes::as_bytes);
        assert_eq!(key, before.map(str::as_bytes));
        decoded.set_missing_signing_key(Some(&running));
        assert_eq!(decoded.signing_key().unwrap().as_bytes(), after.as_bytes());
    }
}

// req: FSM-3, SNAP-001 (raft restore Task 6: ronin's own record is read
// strictly. A field of a later build would be lost without a word, and two
// records would hide one of them)
#[test]
fn a_damaged_raft_record_is_refused() {
    use serde_json::json;
    let mut save = vec![0x80];
    rec(&mut save, 0, &node("n1"));
    let decode = |records: &[(u8, serde_json::Value)]| {
        let mut bin = save.clone();
        let mut last = 0;
        for (kind, value) in records {
            last = bin.len();
            rec(&mut bin, *kind, value);
        }
        (
            StateStore::decode_snapshot(&bin).map(|d| d.is_whole()),
            last,
        )
    };
    let config = serde_json::to_value(ronin_structs::autopilot::AutopilotConfig::default());
    let config = config.unwrap();
    let mut later = config.clone();
    later["Later"] = json!(1);
    let lock = json!({"ID": "l", "TTL": "10s", "LockDelay": "0s"});
    // One from before the signing key has no field for it.
    let good = json!({"autopilot_config": config, "variables": [{"Path": "p", "Lock": lock}]});
    assert!(matches!(decode(&[(255, good.clone())]), (Ok(true), _)));

    // With the key as bytes it is read, so the refusal below is for its value.
    let mut keyed = vec![];
    let key = BTreeMap::from([("signing_key", SecretBytes::from(b"key".to_vec()))]);
    rec(&mut keyed, 255, &key);
    let decoded = StateStore::decode_snapshot(&[&save[..], &keyed].concat());
    assert!(decoded.unwrap().is_whole());

    let mut later_lock = lock;
    later_lock["Later"] = json!(1);
    for bad in [
        json!("text"),
        json!({"variables": 1}),
        json!({"later": 1}),
        json!({"signing_key": 1}),
        json!({"autopilot_config": later}),
        json!({"variables": [{"Path": "p", "Later": 1}]}),
        json!({"variables": [{"Path": "p", "Lock": later_lock}]}),
    ] {
        let (decoded, at) = decode(&[(255, bad.clone())]);
        match decoded {
            Err(SnapshotError::Record {
                record: 1,
                kind: 255,
                offset,
                source: _,
            }) => assert_eq!(offset, at),
            other => panic!("{bad}: {other:?}"),
        }
    }
    // Nothing follows it: not a second one, and no record of a type the store
    // knows or does not know.
    for (after, value) in [(255, good.clone()), (2, json!({})), (30, json!({}))] {
        let (decoded, at) = decode(&[(255, good.clone()), (after, value)]);
        let err = decoded.unwrap_err();
        match err {
            SnapshotError::AfterLast {
                record: 2,
                kind,
                offset,
            } => assert_eq!((kind, offset), (after, at)),
            other => panic!("{after}: {other:?}"),
        }
        assert_eq!(
            err.to_string(),
            format!(
                "snapshot record 2 (type {after}) at byte {at}: it follows the record that ends a Raft snapshot"
            )
        );
    }
}

fn submission(job: &str, version: u64) -> ronin_structs::JobSubmission {
    ronin_structs::JobSubmission {
        format: "hcl2".into(),
        job_id: job.into(),
        job_modify_index: 4,
        namespace: "default".into(),
        source: format!("job {job:?} {{}}"),
        variable_flags: Some([("a".to_owned(), "1".to_owned())].into_iter().collect()),
        variables: "x = 1".into(),
        version,
    }
}

// req: SNAP-001, SNAP-002 (job submissions are record 29, a map with the
// keys in the observed order, and no index record; plan Q124)
#[test]
fn submissions_round_trip_a_snapshot() {
    let mut store = StateStore::new();
    let mut txn = store.txn(4).unwrap();
    txn.upsert_job_submission(submission("web", 0));
    txn.upsert_job_submission(submission("web", 1));
    let s = txn.commit();
    assert_eq!(s.table_index(Table::JobSubmission), 4);

    let mut out = Vec::new();
    s.write_snapshot(&mut out).unwrap();
    let mut expected = vec![0x80];
    rec(&mut expected, 29, &submission("web", 0));
    rec(&mut expected, 29, &submission("web", 1));
    assert_eq!(out, expected);

    let (value, _) = kiyome_codec::from_slice_partial::<kiyome_codec::Value>(&out[2..]).unwrap();
    let kiyome_codec::Value::Map(entries) = value else {
        panic!("not a map: {value:?}")
    };
    let keys: Vec<String> = entries
        .iter()
        .map(|(k, _)| match k {
            kiyome_codec::Value::Raw(b) => String::from_utf8(b.clone()).unwrap(),
            other => panic!("key {other:?}"),
        })
        .collect();
    assert_eq!(
        keys,
        [
            "Format",
            "JobID",
            "JobModifyIndex",
            "Namespace",
            "Source",
            "VariableFlags",
            "Variables",
            "Version"
        ]
    );

    let r = StateStore::new().restore(9, &out).unwrap();
    assert_eq!(
        r.job_submission("default", "web", 1).map(AsRef::as_ref),
        Some(&submission("web", 1))
    );
    let versions: Vec<u64> = r
        .job_submissions("default", "web")
        .map(|s| s.version)
        .collect();
    assert_eq!(versions, [0, 1]);
    assert_eq!(r.job_submissions("default", "api").count(), 0);
    assert_eq!(r.opaque_records().count(), 0);
    // No index record: the table is at the restore's index.
    assert_eq!(r.table_index(Table::JobSubmission), 9);
    let mut again = Vec::new();
    r.write_snapshot(&mut again).unwrap();
    assert_eq!(again, out);
}

// req: SNAP-001 (a snapshot without record 29 restores with no
// submissions)
#[test]
fn a_capture_without_submissions_restores() {
    let mut bin = vec![0x80];
    rec(&mut bin, 1, &job("web"));
    let s = StateStore::new().restore(3, &bin).unwrap();
    assert!(s.job("default", "web").is_some());
    assert_eq!(s.job_submissions("default", "web").count(), 0);
    assert!(s.job_submission("default", "web", 0).is_none());
    assert_eq!(s.table_index(Table::JobSubmission), 0);
}

// req: SNAP-001 (`Drain` is JSON-only: a restored node takes it from its
// drain strategy)
#[test]
fn a_restored_draining_node_reads_drain() {
    let mut bin = vec![0x80];
    rec(
        &mut bin,
        0,
        &Node {
            drain: true,
            drain_strategy: Some(Box::default()),
            ..node("n1")
        },
    );
    rec(
        &mut bin,
        0,
        &Node {
            drain: true,
            ..node("n2")
        },
    );
    let s = StateStore::new().restore(9, &bin).unwrap();
    assert!(s.node("n1").unwrap().drain);
    assert!(!s.node("n2").unwrap().drain);
}
