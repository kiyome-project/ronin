//! The cluster as a plan leaves it.
//!
//! Allocations the plan stops no longer hold their node's resources,
//! ports or `distinct_*` slots, so later placements of the same plan can
//! use them (a destructive update replaces an allocation on its own node).

use std::collections::HashSet;
use std::sync::Arc;

use ronin_structs::{Allocation, Evaluation, Job, Node};

use crate::view::ClusterView;

/// A [`ClusterView`] with the plan's stops applied.
#[derive(Debug, Clone)]
pub struct Overlay<'v, V> {
    inner: &'v V,
    stopped: HashSet<String>,
}

impl<'v, V: ClusterView> Overlay<'v, V> {
    /// The cluster as it is.
    #[must_use]
    pub fn new(inner: &'v V) -> Self {
        Self {
            inner,
            stopped: HashSet::new(),
        }
    }

    /// Hides the allocation `alloc_id`.
    pub fn stop(&mut self, alloc_id: &str) {
        self.stopped.insert(alloc_id.to_owned());
    }

    /// Shows the allocation `alloc_id` again.
    pub fn unstop(&mut self, alloc_id: &str) {
        self.stopped.remove(alloc_id);
    }

    /// The cluster without the plan's stops, to look up a stopped
    /// allocation.
    #[must_use]
    pub fn base(&self) -> &'v V {
        self.inner
    }

    fn visible(&self, a: &Allocation) -> bool {
        !self.stopped.contains(&a.id)
    }
}

impl<V: ClusterView> ClusterView for Overlay<'_, V> {
    fn nodes(&self) -> impl Iterator<Item = &Arc<Node>> {
        self.inner.nodes()
    }

    fn node(&self, id: &str) -> Option<&Arc<Node>> {
        self.inner.node(id)
    }

    fn allocs_by_node(&self, node_id: &str) -> impl Iterator<Item = &Arc<Allocation>> {
        self.inner
            .allocs_by_node(node_id)
            .filter(|a| self.visible(a))
    }

    fn hidden_by_node(&self, node_id: &str) -> usize {
        let allocs = self.inner.allocs_by_node(node_id);
        allocs.filter(|a| !self.visible(a)).count()
    }

    fn hidden(&self) -> usize {
        self.stopped.len()
    }

    fn allocs_by_job(
        &self,
        namespace: &str,
        job_id: &str,
    ) -> impl Iterator<Item = &Arc<Allocation>> {
        self.inner
            .allocs_by_job(namespace, job_id)
            .filter(|a| self.visible(a))
    }

    fn job(&self, namespace: &str, id: &str) -> Option<&Arc<Job>> {
        self.inner.job(namespace, id)
    }

    fn eval(&self, id: &str) -> Option<&Arc<Evaluation>> {
        self.inner.eval(id)
    }

    fn region(&self) -> &str {
        self.inner.region()
    }
}
