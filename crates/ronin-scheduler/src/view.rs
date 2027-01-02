//! The scheduler's read-only view of the cluster.
//!
//! The scheduler sits in the same layer as the state store and may not
//! depend on it (spec 03 §2). It reads through [`ClusterView`]; the server
//! implements it over the committed state.

use std::sync::Arc;

use ronin_structs::{Allocation, Evaluation, Job, Node};

/// What the scheduler reads from the cluster.
pub trait ClusterView {
    /// Every node.
    fn nodes(&self) -> impl Iterator<Item = &Arc<Node>>;
    /// The node `id`.
    fn node(&self, id: &str) -> Option<&Arc<Node>>;
    /// The allocations on node `node_id`, terminal ones included.
    fn allocs_by_node(&self, node_id: &str) -> impl Iterator<Item = &Arc<Allocation>>;
    /// How many allocations [`Self::allocs_by_node`] reads and leaves out.
    fn hidden_by_node(&self, _node_id: &str) -> usize {
        0
    }
    /// How many allocations the view leaves out in all.
    fn hidden(&self) -> usize {
        0
    }
    /// The allocations of job `job_id` in `namespace`, terminal ones
    /// included.
    fn allocs_by_job(
        &self,
        namespace: &str,
        job_id: &str,
    ) -> impl Iterator<Item = &Arc<Allocation>>;
    /// The job `id` in `namespace`.
    fn job(&self, namespace: &str, id: &str) -> Option<&Arc<Job>>;
    /// The evaluation `id`.
    fn eval(&self, id: &str) -> Option<&Arc<Evaluation>>;
    /// The region the servers run in (`${node.region}`).
    fn region(&self) -> &str;
}
