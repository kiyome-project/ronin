//! Node pools (spec 01: node pools; public API docs
//! <https://developer.hashicorp.com/nomad/api-docs/node-pools>; recorded
//! scenario `node_pools.toml`; jobs HTTP API plan H12, Q71–Q73).
//!
//! Every cluster has the built-in pools `all` (every node) and `default`
//! (nodes and jobs that name no pool). A dev agent writes them before
//! anything else, at index 1, as the reference does (Q71).

use ronin_jobspec::validate::multierror_texts;
use ronin_state::StateStore;
use ronin_structs::NodePool;
use sha2::{Digest, Sha256};

/// The pool every node is in.
pub const POOL_ALL: &str = "all";
/// The pool of nodes and jobs that name none.
pub const POOL_DEFAULT: &str = "default";
/// `all`'s description (recorded).
pub const DESC_ALL: &str = "Node pool with all nodes in the cluster.";
/// `default`'s description (recorded).
pub const DESC_DEFAULT: &str = "Default node pool.";
/// A pool's node identity TTL when it sets none: 24 h (recorded).
pub const DEFAULT_NODE_IDENTITY_TTL: i64 = 24 * 60 * 60 * 1_000_000_000;

/// The pattern a pool name must match (recorded text).
pub const NAME_PATTERN: &str = "^[a-zA-Z0-9-_]{1,128}$";

/// Whether `name` matches [`NAME_PATTERN`].
#[must_use]
pub fn valid_name(name: &str) -> bool {
    (1..=128).contains(&name.chars().count())
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

/// That `name` is no [`valid_name`] (recorded).
pub(crate) fn invalid_name(name: &str) -> String {
    format!("invalid name {name:?}, must match regex {NAME_PATTERN}")
}

/// Why `pool` cannot be written (recorded 400 texts), checked before its
/// write: its name, then the built-ins.
///
/// # Errors
/// The text to answer.
pub fn validate(pool: &NodePool) -> Result<(), String> {
    let name = &pool.name;
    if !valid_name(name) {
        return Err(format!(
            "invalid node pool {name:?}: {}",
            multierror_texts(&[invalid_name(name)])
        ));
    }
    if name == POOL_ALL || name == POOL_DEFAULT {
        return Err(format!("modifying node pool {name:?} is not allowed"));
    }
    Ok(())
}

/// A pool's hash (provisional, plan Q73: the reference's derivation is not
/// observable): SHA-256 over its name, description, meta in key order and
/// node identity TTL, each length-prefixed.
#[must_use]
pub fn pool_hash(pool: &NodePool) -> Vec<u8> {
    let mut h = Sha256::new();
    let mut field = |bytes: &[u8]| {
        h.update((bytes.len() as u64).to_be_bytes());
        h.update(bytes);
    };
    field(pool.name.as_bytes());
    field(pool.description.as_bytes());
    let mut meta: Vec<(&String, &String)> = pool.meta.iter().flatten().collect();
    meta.sort();
    for (k, v) in meta {
        field(k.as_bytes());
        field(v.as_bytes());
    }
    field(&pool.node_identity_ttl.to_be_bytes());
    h.finalize().to_vec()
}

/// Refuses a job whose pool does not exist (the public node pool docs:
/// "the node pool must exist beforehand, otherwise the job registration
/// results in an error"). An empty pool is `default`; the built-in pools
/// always exist. The text is recorded (`register-missing-pool`).
///
/// # Errors
/// The text to answer (without its multierror frame).
pub fn check_job_pool(state: &ronin_state::State, job: &ronin_structs::Job) -> Result<(), String> {
    let pool = job.node_pool.as_str();
    if pool.is_empty()
        || pool == POOL_ALL
        || pool == POOL_DEFAULT
        || state.node_pool(pool).is_some()
    {
        Ok(())
    } else {
        Err(format!(
            "job {:?} is in nonexistent node pool {pool:?}",
            job.id
        ))
    }
}

/// The built-in pools, as a fresh agent has them (recorded, without
/// indexes).
#[must_use]
pub fn builtin_pools() -> [NodePool; 2] {
    [(POOL_ALL, DESC_ALL), (POOL_DEFAULT, DESC_DEFAULT)].map(|(name, description)| NodePool {
        name: name.to_owned(),
        description: description.to_owned(),
        node_identity_ttl: DEFAULT_NODE_IDENTITY_TTL,
        ..NodePool::default()
    })
}

/// Writes the built-in pools and the `default` namespace as the store's
/// next write (index 1 in a fresh store), as the reference has them
/// (plan Q71, Q79).
pub fn bootstrap(store: &mut StateStore) {
    let mut txn = store.next_txn();
    let index = txn.index();
    txn.upsert_namespace(ronin_structs::Namespace {
        create_index: index,
        modify_index: index,
        ..crate::namespaces::default_namespace()
    });
    for pool in builtin_pools() {
        txn.upsert_node_pool(NodePool {
            create_index: index,
            modify_index: index,
            ..pool
        });
    }
    // The scheduler configuration a fresh agent has (plan Q93).
    txn.set_scheduler_config(ronin_structs::SchedulerConfiguration {
        create_index: index,
        modify_index: index,
        ..ronin_scheduler::select::nomad_defaults()
    });
    // The autopilot configuration a fresh agent has (plan Q104).
    txn.set_autopilot_config(ronin_structs::autopilot::AutopilotConfig {
        create_index: index,
        modify_index: index,
        ..Default::default()
    });
    txn.commit();
}
