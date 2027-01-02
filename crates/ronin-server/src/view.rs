//! The scheduler's view of the committed state.

use std::sync::Arc;

use ronin_scheduler::view::ClusterView;
use ronin_state::State;
use ronin_structs::{Allocation, Evaluation, Job, Node};

/// A [`ClusterView`] over a committed [`State`].
#[derive(Debug, Clone, Copy)]
pub struct StateView<'a> {
    state: &'a State,
    region: &'a str,
}

impl<'a> StateView<'a> {
    /// Views `state` for the servers of `region`.
    #[must_use]
    pub fn new(state: &'a State, region: &'a str) -> Self {
        Self { state, region }
    }
}

impl ClusterView for StateView<'_> {
    fn nodes(&self) -> impl Iterator<Item = &Arc<Node>> {
        self.state.nodes()
    }

    fn node(&self, id: &str) -> Option<&Arc<Node>> {
        self.state.node(id)
    }

    fn allocs_by_node(&self, node_id: &str) -> impl Iterator<Item = &Arc<Allocation>> {
        self.state.allocs_by_node(node_id)
    }

    fn allocs_by_job(
        &self,
        namespace: &str,
        job_id: &str,
    ) -> impl Iterator<Item = &Arc<Allocation>> {
        self.state.allocs_by_job(namespace, job_id)
    }

    fn job(&self, namespace: &str, id: &str) -> Option<&Arc<Job>> {
        self.state.job(namespace, id)
    }

    fn eval(&self, id: &str) -> Option<&Arc<Evaluation>> {
        self.state.eval(id)
    }

    fn region(&self) -> &str {
        self.region
    }
}
