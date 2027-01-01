//! One immutable version of the state and its read API (STS-1, STS-2).

use std::io::Write;
use std::sync::Arc;

use imbl::{OrdMap, OrdSet};
use ronin_structs::autopilot::AutopilotConfig;
use ronin_structs::secret::{Secret, SecretBytes};
use ronin_structs::variable::Variable;
use ronin_structs::{
    Allocation, Deployment, Evaluation, Job, JobSubmission, JobSummary, Namespace, Node, NodePool,
    SchedulerConfiguration,
};
use sha2::{Digest as _, Sha256};

use crate::State;
use crate::snapshot::{self, SnapshotError};

/// A `(namespace, id)` key.
pub(crate) type NsKey = (String, String);

/// A secondary index: `(group, primary id)` pairs, ordered by group then id.
pub(crate) type Index<G> = OrdSet<(G, String)>;

/// Whether one job can stand for the other. Equal ones may have their maps in
/// different orders, which the encoded form keeps.
pub(crate) fn identical(a: &Arc<Job>, b: &Arc<Job>) -> bool {
    let encoded = |job: &Arc<Job>| kiyome_codec::to_vec(job.as_ref()).ok();
    Arc::ptr_eq(a, b)
        // Cheap, and enough where the job's status was written since. A version
        // marked stable keeps its index, and is compared whole.
        || (a.modify_index == b.modify_index
            && a == b
            && encoded(a).is_some_and(|a| Some(a) == encoded(b)))
}

/// The product data of a [`State`]: its tables and secondary indexes.
///
/// Every table is a persistent map, so cloning is cheap and the clone
/// shares structure with the original. Stored objects are `Arc`s and are
/// never changed in place; a write replaces the whole object.
///
/// Read through a [`Snapshot`](crate::Snapshot) or, inside a write, through
/// [`Txn::state`](crate::Txn::state); both deref to `Data`.
#[derive(Debug, Clone, Default)]
pub struct Data {
    /// Snapshot index records of tables the store does not model.
    pub(crate) other_table_index: OrdMap<String, u64>,
    /// Snapshot records of types the store does not model.
    pub(crate) opaque: imbl::Vector<(u8, Arc<[u8]>)>,

    pub(crate) nodes: OrdMap<String, Arc<Node>>,
    pub(crate) nodes_by_pool: Index<String>,
    /// By [`digest`].
    pub(crate) nodes_by_secret: Index<[u8; 32]>,

    pub(crate) jobs: OrdMap<NsKey, Arc<Job>>,
    /// Child job IDs by (namespace, parent ID).
    pub(crate) jobs_by_parent: Index<NsKey>,
    pub(crate) job_versions: OrdMap<(String, String, u64), Arc<Job>>,
    pub(crate) job_summaries: OrdMap<NsKey, Arc<JobSummary>>,
    /// Job submissions by `(namespace, job ID, version)` (plan Q124).
    pub(crate) job_submissions: OrdMap<(String, String, u64), Arc<JobSubmission>>,

    pub(crate) evals: OrdMap<String, Arc<Evaluation>>,
    pub(crate) evals_by_job: Index<NsKey>,
    /// Those that name a node.
    pub(crate) evals_by_node: Index<String>,

    pub(crate) allocs: OrdMap<String, Arc<Allocation>>,
    pub(crate) allocs_by_node: Index<String>,
    pub(crate) allocs_by_job: Index<NsKey>,
    pub(crate) allocs_by_eval: Index<String>,
    pub(crate) allocs_by_deployment: Index<String>,

    pub(crate) deployments: OrdMap<String, Arc<Deployment>>,
    pub(crate) deployments_by_job: Index<NsKey>,

    pub(crate) namespaces: OrdMap<String, Arc<Namespace>>,
    pub(crate) node_pools: OrdMap<String, Arc<NodePool>>,

    /// Variables by `(namespace, path)`, decrypted; only in Raft snapshots
    /// (plan Q85).
    pub(crate) variables: OrdMap<NsKey, Arc<Variable>>,

    /// The scheduler configuration, once written (plan Q93).
    pub(crate) scheduler_config: Option<Arc<SchedulerConfiguration>>,

    /// The autopilot configuration, once written: no table index, only in
    /// Raft snapshots (plan Q104).
    pub(crate) autopilot_config: Option<Arc<AutopilotConfig>>,

    /// The private key that signs the group's identities (PKCS#8): no table
    /// index, only in Raft snapshots (ADR-0018).
    pub(crate) signing_key: Option<SecretBytes>,
}

/// Values of `map` whose key starts with `prefix`, in key order.
fn by_prefix<'a, V: Clone>(
    map: &'a OrdMap<String, V>,
    prefix: &str,
) -> impl Iterator<Item = &'a V> + 'a {
    let prefix = prefix.to_owned();
    map.range(prefix.clone()..)
        .take_while(move |(k, _)| k.starts_with(&prefix))
        .map(|(_, v)| v)
}

/// Primary ids filed under `group` in `index`, in id order.
fn members<G: Ord + Clone>(index: &Index<G>, group: G) -> impl Iterator<Item = &String> + '_ {
    index
        .range((group.clone(), String::new())..)
        .take_while(move |(g, _)| *g == group)
        .map(|(_, id)| id)
}

/// Objects of `table` whose ids are filed under `group` in `index`.
fn lookup<'a, G: Ord + Clone, V: Clone>(
    index: &'a Index<G>,
    group: G,
    table: &'a OrdMap<String, V>,
) -> impl Iterator<Item = &'a V> + 'a {
    members(index, group).filter_map(|id| table.get(id))
}

/// What a secret is filed under. A search takes longer the more of a key is
/// right, which must not tell a caller how near its secret is.
pub(crate) fn digest(secret: &Secret) -> [u8; 32] {
    Sha256::digest(secret.as_bytes()).into()
}

fn ns_key(namespace: &str, id: &str) -> NsKey {
    (namespace.to_owned(), id.to_owned())
}

/// What ronin adds to [`State`], which is kiyome-state's type and cannot
/// take inherent methods.
pub trait StateExt {
    /// Writes this state as `state.bin` (SNAP-002).
    ///
    /// # Errors
    /// [`SnapshotError::Io`] if writing fails, [`SnapshotError::Encode`] if an
    /// object has no msgpack form.
    fn write_snapshot<W: Write>(&self, out: &mut W) -> Result<(), SnapshotError>;

    /// Writes this state as the `state.bin` of a snapshot of the Raft group:
    /// [`write_snapshot`](Self::write_snapshot), then what that leaves out.
    ///
    /// # Errors
    /// As [`write_snapshot`](Self::write_snapshot).
    fn write_raft_snapshot<W: Write>(&self, out: &mut W) -> Result<(), SnapshotError>;
}

impl StateExt for State {
    fn write_snapshot<W: Write>(&self, out: &mut W) -> Result<(), SnapshotError> {
        snapshot::write(self, out)
    }

    fn write_raft_snapshot<W: Write>(&self, out: &mut W) -> Result<(), SnapshotError> {
        snapshot::write_raft(self, out)
    }
}

impl Data {
    // --- nodes ---

    /// The node with this id.
    #[must_use]
    pub fn node(&self, id: &str) -> Option<&Arc<Node>> {
        self.nodes.get(id)
    }

    /// All nodes, by id.
    pub fn nodes(&self) -> impl Iterator<Item = &Arc<Node>> {
        self.nodes.values()
    }

    /// How many nodes there are.
    #[must_use]
    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }

    /// Nodes whose id starts with `prefix`, by id.
    pub fn nodes_by_prefix<'a>(&'a self, prefix: &str) -> impl Iterator<Item = &'a Arc<Node>> {
        by_prefix(&self.nodes, prefix)
    }

    /// Nodes in the node pool `pool`, by id.
    pub fn nodes_by_pool(&self, pool: &str) -> impl Iterator<Item = &Arc<Node>> {
        lookup(&self.nodes_by_pool, pool.to_owned(), &self.nodes)
    }

    /// Nodes with this secret, by id: one, unless clients share it.
    pub fn nodes_by_secret(&self, secret: &Secret) -> impl Iterator<Item = &Arc<Node>> {
        lookup(&self.nodes_by_secret, digest(secret), &self.nodes)
    }

    /// The private key that signs the group's identities, as PKCS#8, once the
    /// group has one (ADR-0018).
    #[must_use]
    pub fn signing_key(&self) -> Option<&SecretBytes> {
        self.signing_key.as_ref()
    }

    // --- jobs ---

    /// The current version of the job `id` in `namespace`.
    #[must_use]
    pub fn job(&self, namespace: &str, id: &str) -> Option<&Arc<Job>> {
        self.jobs.get(&ns_key(namespace, id))
    }

    /// The jobs in `namespace` whose parent is `parent_id`, by id.
    pub fn children<'a>(
        &'a self,
        namespace: &'a str,
        parent_id: &str,
    ) -> impl Iterator<Item = &'a Arc<Job>> + 'a {
        members(&self.jobs_by_parent, ns_key(namespace, parent_id))
            .filter_map(move |id| self.jobs.get(&ns_key(namespace, id)))
    }

    /// All jobs, by namespace then id.
    pub fn jobs(&self) -> impl Iterator<Item = &Arc<Job>> {
        self.jobs.values()
    }

    /// Jobs in `namespace` whose id starts with `prefix`, by id. An empty
    /// prefix lists the whole namespace.
    pub fn jobs_by_prefix<'a>(
        &'a self,
        namespace: &'a str,
        prefix: &str,
    ) -> impl Iterator<Item = &'a Arc<Job>> {
        self.jobs
            .range(ns_key(namespace, prefix)..)
            .take_while(move |((ns, id), _)| ns == namespace && id.starts_with(prefix))
            .map(|(_, j)| j)
    }

    /// The stored version `version` of the job `id` in `namespace`.
    #[must_use]
    pub fn job_version(&self, namespace: &str, id: &str, version: u64) -> Option<&Arc<Job>> {
        self.job_versions
            .get(&(namespace.to_owned(), id.to_owned(), version))
    }

    /// The state's own copy of `job`, its stored version or the current one, if
    /// that is the same to the byte: two of a large job take twice the memory.
    #[must_use]
    pub fn held_job(&self, job: &Arc<Job>) -> Option<&Arc<Job>> {
        let (ns, id) = (&job.namespace, &job.id);
        [self.job_version(ns, id, job.version), self.job(ns, id)]
            .into_iter()
            .flatten()
            .find(|held| identical(held, job))
    }

    /// Stored versions of the job `id` in `namespace`, oldest first.
    pub fn job_versions(&self, namespace: &str, id: &str) -> impl Iterator<Item = &Arc<Job>> {
        let (ns, id) = ns_key(namespace, id);
        self.job_versions
            .range((ns.clone(), id.clone(), 0)..=(ns, id, u64::MAX))
            .map(|(_, j)| j)
    }

    /// The submission (source) of version `version` of the job `id` in
    /// `namespace` (plan Q124).
    #[must_use]
    pub fn job_submission(
        &self,
        namespace: &str,
        id: &str,
        version: u64,
    ) -> Option<&Arc<JobSubmission>> {
        self.job_submissions
            .get(&(namespace.to_owned(), id.to_owned(), version))
    }

    /// The stored submissions of the job `id` in `namespace`, oldest
    /// version first.
    pub fn job_submissions(
        &self,
        namespace: &str,
        id: &str,
    ) -> impl Iterator<Item = &Arc<JobSubmission>> {
        let (ns, id) = ns_key(namespace, id);
        self.job_submissions
            .range((ns.clone(), id.clone(), 0)..=(ns, id, u64::MAX))
            .map(|(_, s)| s)
    }

    /// The summary of the job `id` in `namespace`.
    #[must_use]
    pub fn job_summary(&self, namespace: &str, id: &str) -> Option<&Arc<JobSummary>> {
        self.job_summaries.get(&ns_key(namespace, id))
    }

    // --- evaluations ---

    /// The evaluation with this id.
    #[must_use]
    pub fn eval(&self, id: &str) -> Option<&Arc<Evaluation>> {
        self.evals.get(id)
    }

    /// All evaluations, by id.
    pub fn evals(&self) -> impl Iterator<Item = &Arc<Evaluation>> {
        self.evals.values()
    }

    /// Evaluations whose id starts with `prefix`, by id.
    pub fn evals_by_prefix<'a>(
        &'a self,
        prefix: &str,
    ) -> impl Iterator<Item = &'a Arc<Evaluation>> {
        by_prefix(&self.evals, prefix)
    }

    /// Evaluations of the job `job_id` in `namespace`, by eval id.
    pub fn evals_by_job(
        &self,
        namespace: &str,
        job_id: &str,
    ) -> impl Iterator<Item = &Arc<Evaluation>> {
        lookup(&self.evals_by_job, ns_key(namespace, job_id), &self.evals)
    }

    /// Evaluations that name the node `node_id`, by eval id.
    pub fn evals_by_node(&self, node_id: &str) -> impl Iterator<Item = &Arc<Evaluation>> {
        lookup(&self.evals_by_node, node_id.to_owned(), &self.evals)
    }

    // --- allocations ---

    /// The allocation with this id.
    #[must_use]
    pub fn alloc(&self, id: &str) -> Option<&Arc<Allocation>> {
        self.allocs.get(id)
    }

    /// All allocations, by id.
    pub fn allocs(&self) -> impl Iterator<Item = &Arc<Allocation>> {
        self.allocs.values()
    }

    /// Allocations whose id starts with `prefix`, by id.
    pub fn allocs_by_prefix<'a>(
        &'a self,
        prefix: &str,
    ) -> impl Iterator<Item = &'a Arc<Allocation>> {
        by_prefix(&self.allocs, prefix)
    }

    /// Allocations placed on the node `node_id`, by alloc id.
    pub fn allocs_by_node(&self, node_id: &str) -> impl Iterator<Item = &Arc<Allocation>> {
        lookup(&self.allocs_by_node, node_id.to_owned(), &self.allocs)
    }

    /// Allocations of the job `job_id` in `namespace`, by alloc id.
    pub fn allocs_by_job(
        &self,
        namespace: &str,
        job_id: &str,
    ) -> impl Iterator<Item = &Arc<Allocation>> {
        lookup(&self.allocs_by_job, ns_key(namespace, job_id), &self.allocs)
    }

    /// Allocations created by the evaluation `eval_id`, by alloc id.
    pub fn allocs_by_eval(&self, eval_id: &str) -> impl Iterator<Item = &Arc<Allocation>> {
        lookup(&self.allocs_by_eval, eval_id.to_owned(), &self.allocs)
    }

    /// Allocations of the deployment `deployment_id`, by alloc id.
    pub fn allocs_by_deployment(
        &self,
        deployment_id: &str,
    ) -> impl Iterator<Item = &Arc<Allocation>> {
        lookup(
            &self.allocs_by_deployment,
            deployment_id.to_owned(),
            &self.allocs,
        )
    }

    // --- deployments ---

    /// The deployment with this id.
    #[must_use]
    pub fn deployment(&self, id: &str) -> Option<&Arc<Deployment>> {
        self.deployments.get(id)
    }

    /// All deployments, by id.
    pub fn deployments(&self) -> impl Iterator<Item = &Arc<Deployment>> {
        self.deployments.values()
    }

    /// Deployments whose id starts with `prefix`, by id.
    pub fn deployments_by_prefix<'a>(
        &'a self,
        prefix: &str,
    ) -> impl Iterator<Item = &'a Arc<Deployment>> {
        by_prefix(&self.deployments, prefix)
    }

    /// Deployments of the job `job_id` in `namespace`, by deployment id.
    pub fn deployments_by_job(
        &self,
        namespace: &str,
        job_id: &str,
    ) -> impl Iterator<Item = &Arc<Deployment>> {
        lookup(
            &self.deployments_by_job,
            ns_key(namespace, job_id),
            &self.deployments,
        )
    }

    // --- namespaces and node pools ---

    /// The namespace with this name.
    #[must_use]
    pub fn namespace(&self, name: &str) -> Option<&Arc<Namespace>> {
        self.namespaces.get(name)
    }

    /// All namespaces, by name.
    pub fn namespaces(&self) -> impl Iterator<Item = &Arc<Namespace>> {
        self.namespaces.values()
    }

    /// The node pool with this name.
    #[must_use]
    pub fn node_pool(&self, name: &str) -> Option<&Arc<NodePool>> {
        self.node_pools.get(name)
    }

    /// All node pools, by name.
    pub fn node_pools(&self) -> impl Iterator<Item = &Arc<NodePool>> {
        self.node_pools.values()
    }

    // --- the scheduler configuration ---

    /// The scheduler configuration, once one is written (plan Q93).
    #[must_use]
    pub fn scheduler_config(&self) -> Option<&Arc<SchedulerConfiguration>> {
        self.scheduler_config.as_ref()
    }

    /// The autopilot configuration, once one is written (plan Q104).
    #[must_use]
    pub fn autopilot_config(&self) -> Option<&Arc<AutopilotConfig>> {
        self.autopilot_config.as_ref()
    }

    // --- variables ---

    /// The variable at `path` in `namespace`.
    #[must_use]
    pub fn variable(&self, namespace: &str, path: &str) -> Option<&Arc<Variable>> {
        self.variables.get(&ns_key(namespace, path))
    }

    /// The variables whose path starts with `prefix`, in `namespace` or in
    /// every namespace (`None`), by namespace then path. In one namespace
    /// the matching paths are adjacent, so the walk stops after the last.
    pub fn variables<'a>(
        &'a self,
        namespace: Option<&'a str>,
        prefix: &'a str,
    ) -> impl Iterator<Item = &'a Arc<Variable>> + 'a {
        let start = ns_key(namespace.unwrap_or_default(), prefix);
        self.variables
            .range(start..)
            .take_while(move |((ns, path), _)| {
                namespace.is_none_or(|n| n == ns && path.starts_with(prefix))
            })
            .filter(move |((_, path), _)| path.starts_with(prefix))
            .map(|(_, v)| v)
    }
}
