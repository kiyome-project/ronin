//! State store behaviour: transactions, snapshot isolation, table indexes and
//! secondary indexes (spec 03 §4).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::sync::Arc;

use ronin_state::{Error, StateExt, StateStore, Table};
use ronin_structs::{
    Allocation, Deployment, Evaluation, Job, JobSummary, Namespace, Node, NodePool,
};

fn alloc(id: &str, node: &str, job: &str, eval: &str, deployment: &str) -> Allocation {
    Allocation {
        id: id.into(),
        namespace: "default".into(),
        node_id: node.into(),
        job_id: job.into(),
        eval_id: eval.into(),
        deployment_id: deployment.into(),
        ..Default::default()
    }
}

fn job(ns: &str, id: &str, version: u64) -> Job {
    Job {
        namespace: ns.into(),
        id: id.into(),
        version,
        ..Default::default()
    }
}

/// The primary key of a stored object, for comparing listings.
trait Key {
    fn key(&self) -> &str;
}

macro_rules! key {
    ($($t:ty => $f:ident),*) => {$(
        impl Key for $t {
            fn key(&self) -> &str {
                &self.$f
            }
        }
    )*};
}

key!(Allocation => id, Node => id, Job => id, Evaluation => id, Deployment => id, Namespace => name, NodePool => name);

fn ids<'a, T: Key + 'a>(it: impl Iterator<Item = &'a std::sync::Arc<T>>) -> Vec<String> {
    it.map(|x| x.key().to_owned()).collect()
}

// req: STS-1
#[test]
fn txn_index_must_increase() {
    let mut store = StateStore::new();
    assert_eq!(
        store.txn(0).err(),
        Some(Error::IndexNotAfter {
            index: 0,
            current: 0
        })
    );
    let _ = store.txn(5).unwrap().commit();
    let err = store.txn(5).err().unwrap();
    assert_eq!(
        err,
        Error::IndexNotAfter {
            index: 5,
            current: 5
        }
    );
    assert_eq!(
        err.to_string(),
        "transaction index 5 is not after the store index 5"
    );
    assert!(store.txn(4).is_err());
    assert_eq!(store.txn(6).unwrap().index(), 6);
}

// req: STS-1
#[test]
fn snapshots_are_isolated_from_later_writes() {
    let mut store = StateStore::new();
    let reader = store.reader();
    let empty = reader.snapshot();

    let mut txn = store.txn(10).unwrap();
    txn.upsert_node(Node {
        id: "n1".into(),
        ..Default::default()
    });
    // Uncommitted writes are visible inside the transaction only.
    assert!(txn.state().node("n1").is_some());
    assert!(reader.snapshot().node("n1").is_none());
    let committed = txn.commit();

    assert_eq!(committed.index(), 10);
    assert!(committed.node("n1").is_some());
    assert!(empty.node("n1").is_none());
    assert_eq!(empty.index(), 0);
    assert_eq!(reader.snapshot().index(), 10);
    assert_eq!(store.snapshot().index(), 10);

    let mut txn = store.txn(11).unwrap();
    txn.delete_node("n1").unwrap();
    let _ = txn.commit();
    assert!(committed.node("n1").is_some());
    assert!(reader.snapshot().node("n1").is_none());
}

// req: STS-1
#[test]
fn dropping_a_txn_discards_its_writes() {
    let mut store = StateStore::new();
    {
        let mut txn = store.txn(3).unwrap();
        txn.upsert_namespace(Namespace {
            name: "dev".into(),
            ..Default::default()
        });
    }
    let snap = store.snapshot();
    assert_eq!(snap.index(), 0);
    assert!(snap.namespace("dev").is_none());
    // The index was not consumed.
    assert!(store.txn(3).is_ok());
}

// req: STS-2, BQ-1
#[test]
fn writes_set_table_indexes() {
    let mut store = StateStore::new();
    let mut txn = store.txn(7).unwrap();
    txn.upsert_eval(Evaluation {
        id: "e1".into(),
        ..Default::default()
    });
    txn.upsert_job(job("default", "web", 0));
    let _ = txn.commit();

    let mut txn = store.txn(9).unwrap();
    txn.upsert_alloc(alloc("a1", "n1", "web", "e1", ""));
    // Deleting something missing changes nothing.
    assert!(txn.delete_eval("nope").is_none());
    assert!(txn.delete_job("default", "nope").is_none());
    let snap = txn.commit();

    assert_eq!(snap.table_index(Table::Evals), 7);
    assert_eq!(snap.table_index(Table::Jobs), 7);
    assert_eq!(snap.table_index(Table::Allocs), 9);
    assert_eq!(snap.table_index(Table::Nodes), 0);
    assert_eq!(snap.max_index([Table::Jobs, Table::Allocs]), 9);
    assert_eq!(snap.max_index([Table::Nodes]), 0);
    assert_eq!(snap.max_index([Table::Nodes; 0]), 0);
}

// req: SNAP-001
#[test]
fn table_index_can_be_set_for_restore() {
    let mut store = StateStore::new();
    let mut txn = store.txn(21).unwrap();
    txn.set_table_index(Table::Deployment, 12);
    let snap = txn.commit();
    assert_eq!(snap.table_index(Table::Deployment), 12);
    assert_eq!(snap.index(), 21);
}

// req: STS-2
#[test]
fn alloc_indexes_follow_updates_and_deletes() {
    let mut store = StateStore::new();
    let mut txn = store.txn(1).unwrap();
    txn.upsert_alloc(alloc("a1", "n1", "web", "e1", "d1"));
    txn.upsert_alloc(alloc("a2", "n1", "web", "e1", ""));
    txn.upsert_alloc(alloc("b1", "n2", "db", "e2", "d2"));
    let s = txn.commit();

    assert_eq!(ids(s.allocs_by_node("n1")), ["a1", "a2"]);
    assert_eq!(ids(s.allocs_by_job("default", "web")), ["a1", "a2"]);
    assert_eq!(ids(s.allocs_by_job("other", "web")), Vec::<String>::new());
    assert_eq!(ids(s.allocs_by_eval("e2")), ["b1"]);
    assert_eq!(ids(s.allocs_by_deployment("d1")), ["a1"]);
    assert_eq!(ids(s.allocs_by_prefix("a")), ["a1", "a2"]);
    assert_eq!(ids(s.allocs()), ["a1", "a2", "b1"]);
    assert_eq!(s.alloc("b1").unwrap().node_id, "n2");

    // Moving a1 to another node re-files it.
    let mut txn = store.txn(2).unwrap();
    txn.upsert_alloc(alloc("a1", "n2", "web", "e3", "d1"));
    let s = txn.commit();
    assert_eq!(ids(s.allocs_by_node("n1")), ["a2"]);
    assert_eq!(ids(s.allocs_by_node("n2")), ["a1", "b1"]);
    assert_eq!(ids(s.allocs_by_eval("e1")), ["a2"]);
    assert_eq!(ids(s.allocs_by_eval("e3")), ["a1"]);

    let mut txn = store.txn(3).unwrap();
    assert_eq!(txn.delete_alloc("a1").unwrap().node_id, "n2");
    assert!(txn.delete_alloc("a1").is_none());
    let s = txn.commit();
    assert_eq!(ids(s.allocs_by_node("n2")), ["b1"]);
    assert_eq!(ids(s.allocs_by_deployment("d1")), Vec::<String>::new());
    assert!(s.alloc("a1").is_none());
}

// req: STS-2
#[test]
fn nodes_by_pool_and_prefix() {
    let mut store = StateStore::new();
    let node = |id: &str, pool: &str| Node {
        id: id.into(),
        node_pool: pool.into(),
        ..Default::default()
    };
    let mut txn = store.txn(1).unwrap();
    txn.upsert_node(node("abc", "default"));
    txn.upsert_node(node("abe", "gpu"));
    txn.upsert_node(node("x", "default"));
    txn.upsert_node(node("abe", "default"));
    let s = txn.commit();

    assert_eq!(ids(s.nodes_by_pool("default")), ["abc", "abe", "x"]);
    assert_eq!(ids(s.nodes_by_pool("gpu")), Vec::<String>::new());
    assert_eq!(ids(s.nodes_by_prefix("ab")), ["abc", "abe"]);
    assert_eq!(ids(s.nodes_by_prefix("z")), Vec::<String>::new());
    assert_eq!(ids(s.nodes()), ["abc", "abe", "x"]);

    let mut txn = store.txn(2).unwrap();
    assert!(txn.delete_node("x").is_some());
    assert!(txn.delete_node("x").is_none());
    let s = txn.commit();
    assert_eq!(ids(s.nodes_by_pool("default")), ["abc", "abe"]);
    assert_eq!(s.table_index(Table::Nodes), 2);
}

// req: STS-2, WIRE-001 (a node is found by its secret, also after a restore;
// clients may share one)
#[test]
fn nodes_by_secret() {
    let mut store = StateStore::new();
    let node = |id: &str, secret: &str| Node {
        id: id.into(),
        secret_id: secret.into(),
        ..Default::default()
    };
    let mut txn = store.txn(1).unwrap();
    for n in [
        node("a", "x"),
        node("b", "y"),
        node("c", "x"),
        node("b", "z"),
    ] {
        txn.upsert_node(n);
    }
    let s = txn.commit();
    let mut bin = Vec::new();
    ronin_state::StateExt::write_snapshot(&*s, &mut bin).unwrap();
    let restored = StateStore::new().restore(5, &bin).unwrap();
    for s in [&s, &restored] {
        for (secret, want) in [("x", vec!["a", "c"]), ("y", vec![]), ("z", vec!["b"])] {
            assert_eq!(ids(s.nodes_by_secret(&secret.into())), want, "{secret}");
        }
    }
    let mut txn = store.txn(2).unwrap();
    txn.delete_node("a").unwrap();
    assert_eq!(ids(txn.commit().nodes_by_secret(&"x".into())), ["c"]);
}

// req: STS-2
#[test]
fn jobs_by_namespace_prefix_and_versions() {
    let mut store = StateStore::new();
    let mut txn = store.txn(1).unwrap();
    for (ns, id) in [
        ("default", "web"),
        ("default", "web-2"),
        ("default", "db"),
        ("dev", "web"),
    ] {
        txn.upsert_job(job(ns, id, 0));
    }
    for v in [2, 0, 1] {
        txn.upsert_job_version(job("default", "web", v));
    }
    txn.upsert_job_version(job("default", "web-2", 0));
    txn.upsert_job_summary(JobSummary {
        namespace: "default".into(),
        job_id: "web".into(),
        ..Default::default()
    });
    let s = txn.commit();

    assert_eq!(ids(s.jobs_by_prefix("default", "web")), ["web", "web-2"]);
    assert_eq!(ids(s.jobs_by_prefix("default", "")), ["db", "web", "web-2"]);
    assert_eq!(ids(s.jobs_by_prefix("dev", "")), ["web"]);
    assert_eq!(ids(s.jobs_by_prefix("prod", "")), Vec::<String>::new());
    assert_eq!(s.jobs().count(), 4);
    assert_eq!(s.job("dev", "web").unwrap().namespace, "dev");
    assert!(s.job("dev", "db").is_none());

    let versions: Vec<u64> = s
        .job_versions("default", "web")
        .map(|j| j.version)
        .collect();
    assert_eq!(versions, [0, 1, 2]);
    assert_eq!(s.job_version("default", "web", 1).unwrap().version, 1);
    assert!(s.job_version("default", "web", 3).is_none());
    assert!(s.job_summary("default", "web").is_some());
    assert!(s.job_summary("default", "db").is_none());

    let mut txn = store.txn(2).unwrap();
    assert!(txn.delete_job("default", "web").is_some());
    assert!(txn.delete_job_version("default", "web", 1).is_some());
    assert!(txn.delete_job_version("default", "web", 1).is_none());
    assert!(txn.delete_job_summary("default", "web").is_some());
    assert!(txn.delete_job_summary("default", "web").is_none());
    let s = txn.commit();
    assert!(s.job("default", "web").is_none());
    let versions: Vec<u64> = s
        .job_versions("default", "web")
        .map(|j| j.version)
        .collect();
    assert_eq!(versions, [0, 2]);
    for t in [Table::Jobs, Table::JobVersion, Table::JobSummary] {
        assert_eq!(s.table_index(t), 2);
    }
}

// req: STS-2
#[test]
fn evals_by_node() {
    let eval = |id: &str, node: &str| Evaluation {
        id: id.into(),
        node_id: node.into(),
        ..Default::default()
    };
    let mut store = StateStore::new();
    let mut txn = store.txn(1).unwrap();
    for (id, node) in [("e1", "n"), ("e2", "n"), ("e3", "n"), ("e4", "")] {
        txn.upsert_eval(eval(id, node));
    }
    txn.upsert_eval(eval("e2", "m"));
    assert!(txn.delete_eval("e3").is_some());
    let s = txn.commit();
    assert_eq!(ids(s.evals_by_node("n")), ["e1"]);
    assert_eq!(ids(s.evals_by_node("m")), ["e2"]);
    assert_eq!(s.evals_by_node("").count(), 0);
}

// req: STS-2
#[test]
fn evals_and_deployments_by_job() {
    let mut store = StateStore::new();
    let eval = |id: &str, job: &str| Evaluation {
        id: id.into(),
        namespace: "default".into(),
        job_id: job.into(),
        ..Default::default()
    };
    let dep = |id: &str, job: &str| Deployment {
        id: id.into(),
        namespace: "default".into(),
        job_id: job.into(),
        ..Default::default()
    };
    let mut txn = store.txn(1).unwrap();
    txn.upsert_eval(eval("e1", "web"));
    txn.upsert_eval(eval("e2", "web"));
    txn.upsert_eval(eval("f1", "db"));
    txn.upsert_eval(eval("e2", "db"));
    txn.upsert_deployment(dep("d1", "web"));
    txn.upsert_deployment(dep("d2", "web"));
    txn.upsert_deployment(dep("d2", "db"));
    let s = txn.commit();

    assert_eq!(ids(s.evals_by_job("default", "web")), ["e1"]);
    assert_eq!(ids(s.evals_by_job("default", "db")), ["e2", "f1"]);
    assert_eq!(ids(s.evals_by_prefix("e")), ["e1", "e2"]);
    assert_eq!(ids(s.evals()), ["e1", "e2", "f1"]);
    assert_eq!(s.eval("f1").unwrap().job_id, "db");
    assert_eq!(ids(s.deployments_by_job("default", "web")), ["d1"]);
    assert_eq!(ids(s.deployments_by_job("default", "db")), ["d2"]);
    assert_eq!(ids(s.deployments_by_prefix("d")), ["d1", "d2"]);
    assert_eq!(ids(s.deployments()), ["d1", "d2"]);
    assert_eq!(s.deployment("d1").unwrap().job_id, "web");

    let mut txn = store.txn(2).unwrap();
    assert!(txn.delete_eval("e2").is_some());
    assert!(txn.delete_deployment("d1").is_some());
    assert!(txn.delete_deployment("d1").is_none());
    let s = txn.commit();
    assert_eq!(ids(s.evals_by_job("default", "db")), ["f1"]);
    assert_eq!(
        ids(s.deployments_by_job("default", "web")),
        Vec::<String>::new()
    );
    assert_eq!(s.table_index(Table::Deployment), 2);
}

// req: STS-2
#[test]
fn namespaces_and_node_pools() {
    let mut store = StateStore::new();
    let mut txn = store.txn(4).unwrap();
    for name in ["default", "dev"] {
        txn.upsert_namespace(Namespace {
            name: name.into(),
            ..Default::default()
        });
    }
    for name in ["all", "default"] {
        txn.upsert_node_pool(NodePool {
            name: name.into(),
            ..Default::default()
        });
    }
    let s = txn.commit();
    assert_eq!(ids(s.namespaces()), ["default", "dev"]);
    assert_eq!(ids(s.node_pools()), ["all", "default"]);
    assert!(s.namespace("dev").is_some());
    assert!(s.node_pool("all").is_some());

    let mut txn = store.txn(5).unwrap();
    assert!(txn.delete_namespace("dev").is_some());
    assert!(txn.delete_namespace("dev").is_none());
    assert!(txn.delete_node_pool("all").is_some());
    assert!(txn.delete_node_pool("all").is_none());
    let s = txn.commit();
    assert!(s.namespace("dev").is_none());
    assert!(s.node_pool("all").is_none());
    assert_eq!(s.table_index(Table::Namespaces), 5);
    assert_eq!(s.table_index(Table::NodePools), 5);
}

// req: STS-1 (the next transaction of a log the store's owner writes)
#[test]
fn next_txn_writes_at_the_next_index() {
    let mut store = StateStore::new();
    let txn = store.next_txn();
    assert_eq!(txn.index(), 1);
    txn.commit();
    let mut txn = store.txn(5).unwrap();
    txn.upsert_node(ronin_structs::Node {
        id: "n".into(),
        ..Default::default()
    });
    txn.commit();
    let txn = store.next_txn();
    assert_eq!(txn.index(), 6);
    assert_eq!(txn.commit().index(), 6);
}

// req: STS-1 (a parent's children are found by its namespace and ID, as
// jobs are written, re-parented and deleted)
#[test]
fn children_by_parent() {
    let child = |ns: &str, id: &str, parent: &str| Job {
        parent_id: parent.into(),
        ..job(ns, id, 0)
    };
    let mut store = StateStore::new();
    let mut txn = store.txn(1).unwrap();
    txn.upsert_job(job("default", "p", 0));
    txn.upsert_job(child("default", "p/c2", "p"));
    txn.upsert_job(child("default", "p/c1", "p"));
    txn.upsert_job(child("default", "q/c", "q"));
    txn.upsert_job(child("other", "p/c", "p"));
    let s = txn.commit();
    assert_eq!(ids(s.children("default", "p")), ["p/c1", "p/c2"]);
    assert_eq!(ids(s.children("other", "p")), ["p/c"]);
    assert!(s.children("default", "").next().is_none(), "no parent");
    let mut txn = store.txn(2).unwrap();
    txn.upsert_job(Job {
        priority: 70,
        ..child("default", "p/c1", "p")
    });
    let s = txn.commit();
    assert_eq!(
        ids(s.children("default", "p")),
        ["p/c1", "p/c2"],
        "same parent"
    );
    let mut txn = store.txn(3).unwrap();
    txn.upsert_job(child("default", "p/c2", ""));
    txn.delete_job("default", "p/c1");
    txn.upsert_job(child("default", "q/c", "p"));
    let s = txn.commit();
    assert_eq!(ids(s.children("default", "p")), ["q/c"]);
    assert!(s.children("default", "q").next().is_none());
}

// req: STS-2, VAR-001 (variables by namespace and path, a namespace's walk
// ending after its last match; a delete writes the table even for a
// missing path; plan Q85)
#[test]
fn variables_by_namespace_and_prefix() {
    use ronin_structs::variable::Variable;
    let mut store = StateStore::new();
    let mut txn = store.txn(3).unwrap();
    for (ns, path) in [
        ("default", "a/b"),
        ("default", "a/c"),
        ("default", "a0"),
        ("default", "b"),
        ("dev", "a/x"),
    ] {
        txn.upsert_variable(Variable::zero(ns, path));
    }
    let s = txn.commit();
    let paths = |ns: Option<&str>, prefix: &str| -> Vec<String> {
        s.variables(ns, prefix)
            .map(|v| format!("{}:{}", v.namespace, v.path))
            .collect()
    };
    assert_eq!(paths(Some("default"), "a/"), ["default:a/b", "default:a/c"]);
    assert_eq!(
        paths(Some("default"), "a"),
        ["default:a/b", "default:a/c", "default:a0"]
    );
    assert_eq!(paths(None, "a/"), ["default:a/b", "default:a/c", "dev:a/x"]);
    assert_eq!(paths(Some("dev"), ""), ["dev:a/x"]);
    assert_eq!(paths(Some("ghost"), ""), Vec::<String>::new());
    assert_eq!(s.variable("dev", "a/x").unwrap().path, "a/x");
    assert_eq!(s.table_index(Table::Variables), 3);

    let mut txn = store.txn(4).unwrap();
    assert_eq!(txn.delete_variable("default", "b").unwrap().path, "b");
    let s = txn.commit();
    assert!(s.variable("default", "b").is_none());
    let mut txn = store.txn(5).unwrap();
    assert!(txn.delete_variable("default", "b").is_none());
    let s = txn.commit();
    assert_eq!(s.table_index(Table::Variables), 5);
}

// req: STS-2, API-009 (one scheduler configuration, replaced whole; plan
// Q93)
#[test]
fn the_scheduler_config_is_a_singleton() {
    use ronin_structs::SchedulerConfiguration;
    let mut store = StateStore::new();
    assert!(store.reader().snapshot().scheduler_config().is_none());
    let mut txn = store.txn(2).unwrap();
    txn.set_scheduler_config(SchedulerConfiguration {
        scheduler_algorithm: "binpack".into(),
        create_index: 2,
        modify_index: 2,
        ..Default::default()
    });
    txn.commit();
    let mut txn = store.txn(3).unwrap();
    txn.set_scheduler_config(SchedulerConfiguration {
        scheduler_algorithm: "spread".into(),
        create_index: 2,
        modify_index: 3,
        ..Default::default()
    });
    let s = txn.commit();
    assert_eq!(s.scheduler_config().unwrap().scheduler_algorithm, "spread");
    assert_eq!(s.table_index(Table::SchedulerConfig), 3);
    let mut out = Vec::new();
    s.write_snapshot(&mut out).unwrap();
    let mut other = StateStore::new();
    let r = other.restore(3, &out).unwrap();
    assert_eq!(r.scheduler_config(), s.scheduler_config());
    assert_eq!(r.table_index(Table::SchedulerConfig), 3);
}

// req: STS-2, API-009 (one autopilot configuration, replaced whole; it has
// no table index and no snapshot record, as the reference's restore shows;
// plan Q104)
#[test]
fn the_autopilot_config_is_a_singleton() {
    use ronin_structs::autopilot::AutopilotConfig;
    let mut store = StateStore::new();
    assert!(store.reader().snapshot().autopilot_config().is_none());
    let mut txn = store.txn(2).unwrap();
    txn.set_autopilot_config(AutopilotConfig {
        create_index: 2,
        modify_index: 2,
        ..Default::default()
    });
    txn.commit();
    let mut txn = store.txn(3).unwrap();
    txn.set_autopilot_config(AutopilotConfig {
        max_trailing_logs: 7,
        create_index: 2,
        modify_index: 3,
        ..Default::default()
    });
    let s = txn.commit();
    assert_eq!(s.autopilot_config().unwrap().max_trailing_logs, 7);
    let mut out = Vec::new();
    s.write_snapshot(&mut out).unwrap();
    // Nothing is written for it: a restore has none.
    let mut other = StateStore::new();
    let r = other.restore(3, &out).unwrap();
    assert!(r.autopilot_config().is_none());
    assert!(Table::ALL.iter().all(|t| t.name() != "autopilot_config"));
}

// req: STS-4 (job submissions by namespace, job and version; plan Q124)
#[test]
fn job_submissions_by_job_and_version() {
    let sub = |ns: &str, id: &str, version: u64| ronin_structs::JobSubmission {
        namespace: ns.into(),
        job_id: id.into(),
        version,
        ..Default::default()
    };
    let mut store = StateStore::new();
    let mut txn = store.txn(1).unwrap();
    for s in [
        sub("default", "web", 1),
        sub("default", "web", 0),
        sub("default", "web-2", 0),
        sub("dev", "web", 0),
    ] {
        txn.upsert_job_submission(s);
    }
    let s = txn.commit();
    let versions = |s: &ronin_state::State, ns, id| -> Vec<u64> {
        s.job_submissions(ns, id).map(|x| x.version).collect()
    };
    assert_eq!(versions(&s, "default", "web"), [0, 1]);
    assert_eq!(versions(&s, "dev", "web"), [0]);
    assert_eq!(versions(&s, "default", "we"), Vec::<u64>::new());
    assert_eq!(
        s.job_submission("default", "web-2", 0).unwrap().job_id,
        "web-2"
    );
    assert!(s.job_submission("default", "web", 2).is_none());
    assert_eq!(s.table_index(Table::JobSubmission), 1);
    assert!(!Table::ALL.contains(&Table::JobSubmission));

    let mut txn = store.txn(2).unwrap();
    assert_eq!(
        txn.delete_job_submission("default", "web", 0)
            .unwrap()
            .version,
        0
    );
    assert!(txn.delete_job_submission("default", "web", 0).is_none());
    let s = txn.commit();
    assert_eq!(versions(&s, "default", "web"), [1]);
    assert_eq!(s.table_index(Table::JobSubmission), 2);
    // A delete of a missing one moves nothing.
    let mut txn = store.txn(3).unwrap();
    assert!(txn.delete_job_submission("default", "nope", 0).is_none());
    assert_eq!(txn.commit().table_index(Table::JobSubmission), 2);
}

// req: STS-4 (an evaluation deleted without its index: gone from every
// lookup, while the evaluations' index stays; observed on the 2.0.7
// reference, 2026-12-19 — `docs/protocol/http-api.md` (`DELETE
// /v1/evaluations`), plan Q128)
#[test]
fn an_unindexed_eval_delete_keeps_the_index() {
    let mut store = StateStore::new();
    let mut txn = store.txn(1).unwrap();
    txn.upsert_eval(Evaluation {
        id: "e1".into(),
        namespace: "default".into(),
        job_id: "web".into(),
        ..Default::default()
    });
    txn.commit();
    let mut txn = store.txn(2).unwrap();
    assert!(txn.delete_eval_unindexed("e1").is_some());
    assert!(txn.delete_eval_unindexed("e1").is_none());
    let s = txn.commit();
    assert!(s.eval("e1").is_none());
    assert_eq!(ids(s.evals_by_job("default", "web")), Vec::<String>::new());
    assert_eq!(s.table_index(Table::Evals), 1);
    assert_eq!(s.index(), 2);
}

/// The job that the allocation `id` holds written at `index`.
fn held(store: &mut StateStore, index: u64, a: Allocation) -> Arc<Job> {
    let id = a.id.clone();
    let mut txn = store.txn(index).unwrap();
    txn.upsert_alloc(a);
    let state = txn.commit();
    Arc::clone(state.alloc(&id).unwrap().job.as_ref().unwrap())
}

// req: STS-4 (the job an allocation is written with is the state's copy of that
// version, else that of the allocation it replaces, of its evaluation or of its
// node, if it is the same; its content never changes)
#[test]
fn an_allocation_is_written_with_the_states_copy_of_its_job() {
    let copy = |v: u64| Some(Arc::new(job("default", "web", v)));
    let mut store = StateStore::new();
    let mut txn = store.txn(1).unwrap();
    txn.upsert_job_version(job("default", "web", 1));
    let state = txn.commit();
    let version = state.job_version("default", "web", 1).unwrap();
    let with = |id: &str, node: &str, eval: &str, job: Option<Arc<Job>>| Allocation {
        job,
        ..alloc(id, node, "web", eval, "")
    };

    let of_version = held(&mut store, 2, with("a", "n1", "e1", copy(1)));
    assert!(Arc::ptr_eq(&of_version, version));

    // No version 2 is stored. The first of the node and of the evaluation below
    // has another job.
    let mut txn = store.txn(3).unwrap();
    txn.upsert_alloc(Allocation {
        job: Some(Arc::new(job("default", "other", 2))),
        ..alloc("0", "n3", "other", "e3", "")
    });
    txn.commit();
    let first = held(&mut store, 4, with("b", "n2", "e2", copy(2)));
    let others = [
        ("the allocation it replaces", with("b", "n3", "e3", copy(2))),
        ("its evaluation", with("c", "n4", "e3", copy(2))),
        ("its node", with("d", "n3", "e4", copy(2))),
    ];
    for (index, (what, a)) in (5..).zip(others) {
        assert!(Arc::ptr_eq(&held(&mut store, index, a), &first), "{what}");
    }
    let own = copy(2).unwrap();
    let elsewhere = with("e", "n5", "e5", Some(Arc::clone(&own)));
    assert!(Arc::ptr_eq(&held(&mut store, 8, elsewhere), &own));

    // Of version 1, but not the same.
    let other = Arc::new(Job {
        priority: 70,
        ..job("default", "web", 1)
    });
    let a = with("f", "n1", "e1", Some(Arc::clone(&other)));
    assert!(Arc::ptr_eq(&held(&mut store, 9, a), &other));
}

// req: STS-4, SNAP-002 (a map in another order is encoded otherwise: such a job
// is not the same, though it is equal)
#[test]
fn a_job_with_its_keys_in_another_order_is_not_shared() {
    let with_meta = |keys: [&str; 2]| {
        let meta = keys.map(|k| (k.to_owned(), String::new()));
        Job {
            meta: Some(meta.into_iter().collect()),
            ..job("default", "web", 1)
        }
    };
    let (stored, other) = (with_meta(["a", "b"]), Arc::new(with_meta(["b", "a"])));
    assert_eq!(stored, *other);
    let mut store = StateStore::new();
    let mut txn = store.txn(1).unwrap();
    txn.upsert_job(stored.clone());
    txn.upsert_job_version(stored);
    txn.commit();
    let a = Allocation {
        job: Some(Arc::clone(&other)),
        ..alloc("a", "n1", "web", "e1", "")
    };
    assert!(Arc::ptr_eq(&held(&mut store, 2, a), &other));
    let bytes = |store: &StateStore| {
        let mut out = Vec::new();
        store.snapshot().write_snapshot(&mut out).unwrap();
        out
    };
    let saved = bytes(&store);
    let mut again = StateStore::new();
    let state = again.restore(2, &saved).unwrap();
    assert_eq!(bytes(&again), saved);
    // Nor when the restored allocation is written again.
    let restored = state.alloc("a").unwrap();
    let written = held(&mut again, 3, Allocation::clone(restored));
    assert!(Arc::ptr_eq(&written, restored.job.as_ref().unwrap()));
}

// req: STS-4 (a changed clone of a stored allocation keeps the copy of the job
// that it holds: with its version marked stable, which keeps its ModifyIndex,
// and with the same version stored only later)
#[test]
fn a_clone_of_a_stored_allocation_keeps_its_copy_of_the_job() {
    let own = Arc::new(Job {
        modify_index: 1,
        ..job("default", "web", 1)
    });
    let marked = Job {
        stable: true,
        ..Job::clone(&own)
    };
    for version in [marked, Job::clone(&own)] {
        let mut store = StateStore::new();
        let a = Allocation {
            job: Some(Arc::clone(&own)),
            ..alloc("a", "n1", "web", "e1", "")
        };
        held(&mut store, 1, a.clone());
        let mut txn = store.txn(2).unwrap();
        txn.upsert_job_version(version);
        txn.commit();
        let stopped = Allocation {
            desired_status: "stop".into(),
            ..a
        };
        assert!(Arc::ptr_eq(&held(&mut store, 3, stopped), &own));
    }
}
