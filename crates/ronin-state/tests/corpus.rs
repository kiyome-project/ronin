//! Restores the recorded Nomad 2.0.7 snapshot, checks the indexes against the
//! data, and saves it back record for record (SNAP-001, SNAP-002).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::collections::BTreeMap;

use ronin_state::{StateExt, StateStore, Table};

fn captured_state_bin() -> Vec<u8> {
    let path = kiyome_testkit::wire::corpus_dir().join("nomad-2.0.7/snapshot.snap");
    kiyome_testkit::wire::snapshot_state_bin(&std::fs::read(path).unwrap()).unwrap()
}

/// `(record type, bytes)` of every record after Nomad's empty-map header.
fn split(state_bin: &[u8]) -> Vec<(u8, Vec<u8>)> {
    assert_eq!(state_bin[0], 0x80, "header");
    kiyome_snapshot::Records::new(state_bin, 1)
        .map(|r| r.map(|r| (r.kind, r.raw.to_vec())).unwrap())
        .collect()
}

// req: SNAP-001, STS-2
#[test]
fn recorded_snapshot_restores_with_consistent_indexes() {
    let mut store = StateStore::new();
    let s = store.restore(21, &captured_state_bin()).unwrap();

    assert_eq!(s.index(), 21);
    // Table indexes come from the snapshot's index records.
    assert_eq!(s.table_index(Table::Allocs), 46);
    assert_eq!(s.table_index(Table::Deployment), 41);
    assert_eq!(s.table_index(Table::Namespaces), 1);

    assert_eq!(s.nodes().count(), 1);
    assert_eq!(s.jobs().count(), 3);
    assert_eq!(s.evals().count(), 8);
    assert_eq!(s.allocs().count(), 3);
    assert_eq!(s.deployments().count(), 2);
    assert!(s.namespace("default").is_some());
    assert_eq!(s.node_pools().count(), 2);
    let opaque: Vec<u8> = s.opaque_records().map(|(k, _)| k).collect();
    assert_eq!(opaque, [14, 22, 22, 23, 30]);
    // The job submissions (record 29) are modelled (plan Q124): one per
    // stored version.
    let submissions: usize = s
        .jobs()
        .map(|j| s.job_submissions(&j.namespace, &j.id).count())
        .sum();
    assert_eq!(submissions, 5);
    for j in s.jobs() {
        for sub in s.job_submissions(&j.namespace, &j.id) {
            assert!(s.job_version(&j.namespace, &j.id, sub.version).is_some());
        }
    }
    // The scheduler configuration (record 13) is modelled (plan Q93).
    let cfg = s.scheduler_config().unwrap();
    assert_eq!(cfg.scheduler_algorithm, "binpack");
    assert!(cfg.preemption_config.system_scheduler_enabled);
    assert_eq!(cfg.modify_index, 5);
    // No index record names it: its table is at the restore's index.
    assert_eq!(s.table_index(Table::SchedulerConfig), 21);

    for n in s.nodes() {
        assert!(s.nodes_by_pool(&n.node_pool).any(|m| m.id == n.id));
    }
    for a in s.allocs() {
        assert!(
            s.node(&a.node_id).is_some(),
            "alloc {} on unknown node",
            a.id
        );
        assert!(s.allocs_by_node(&a.node_id).any(|x| x.id == a.id));
        assert!(
            s.allocs_by_job(&a.namespace, &a.job_id)
                .any(|x| x.id == a.id)
        );
        assert!(s.allocs_by_eval(&a.eval_id).any(|x| x.id == a.id));
        assert!(s.job_versions(&a.namespace, &a.job_id).count() > 0);
    }
    for j in s.jobs() {
        assert!(s.job_version(&j.namespace, &j.id, j.version).is_some());
        assert!(s.job_summary(&j.namespace, &j.id).is_some());
    }
    for e in s.evals() {
        assert!(
            s.evals_by_job(&e.namespace, &e.job_id)
                .any(|x| x.id == e.id)
        );
        let named = s.evals_by_node(&e.node_id).any(|x| x.id == e.id);
        assert_eq!(named, !e.node_id.is_empty());
    }
    for d in s.deployments() {
        assert!(
            s.deployments_by_job(&d.namespace, &d.job_id)
                .any(|x| x.id == d.id)
        );
    }
}

// req: SNAP-002, SNAP-004
#[test]
fn saving_a_restored_snapshot_writes_the_same_records() {
    let captured = captured_state_bin();
    let mut store = StateStore::new();
    let s = store.restore(21, &captured).unwrap();
    let mut saved = Vec::new();
    s.write_snapshot(&mut saved).unwrap();

    // Same header, same length, same record types in the same order.
    assert_eq!(saved[0], captured[0]);
    assert_eq!(saved.len(), captured.len());
    let (ours, go) = (split(&saved), split(&captured));
    let kinds = |r: &[(u8, Vec<u8>)]| r.iter().map(|(k, _)| *k).collect::<Vec<_>>();
    assert_eq!(kinds(&ours), kinds(&go));

    // Every record byte-identical; within a type the order may differ.
    let bag = |r: Vec<(u8, Vec<u8>)>| {
        let mut m: BTreeMap<(u8, Vec<u8>), usize> = BTreeMap::new();
        for x in r {
            *m.entry(x).or_default() += 1;
        }
        m
    };
    assert_eq!(bag(ours), bag(go));

    // Restoring our own output and saving again is a fixed point.
    let s2 = StateStore::new().restore(21, &saved).unwrap();
    let mut again = Vec::new();
    s2.write_snapshot(&mut again).unwrap();
    assert_eq!(again, saved);
}
