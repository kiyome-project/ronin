//! What the cluster tests share to build gossip servers.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::sync::Arc;

use kiyome_raft::openraft::BasicNode;
use ronin_gossip::{GossipConfig, ServerPool, ServerTags};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub fn rng() -> Arc<dyn kiyome_core::Rng> {
    Arc::new(kiyome_core::SystemRng::with_seed(1))
}

pub fn env() -> kiyome_core::Env {
    kiyome_core::Env::new(
        Arc::new(kiyome_core::SystemClock::new()),
        rng(),
        Arc::new(kiyome_core::RandomIdGen),
    )
}

/// Server tags for agent `id` in `region` with RPC port `port`.
pub fn tags(id: Uuid, region: &str, ronin: Option<u32>, port: u16) -> ServerTags {
    ServerTags {
        region: region.into(),
        dc: "dc1".into(),
        build: "2.0.7".into(),
        revision: None,
        id: id.to_string(),
        rpc_addr: "127.0.0.1".parse().unwrap(),
        port,
        expect: 3,
        bootstrap: false,
        ronin,
        raft: false,
        group: None,
    }
}

/// A raw server pool on loopback gossiping `tags`, without the agent.
pub async fn raw_pool(name: &str, tags: ServerTags) -> ServerPool {
    let (pool, _events) = ServerPool::start(
        GossipConfig {
            name: name.into(),
            bind: "127.0.0.1:0".parse().unwrap(),
            advertise: None,
            tags,
            key: None,
        },
        env(),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    pool
}

#[allow(dead_code)] // not used by every binary that takes this module
pub const BB: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

/// A UUID whose Raft ID is `n`.
#[allow(dead_code)] // not used by every binary that takes this module
pub fn uuid(n: u64) -> Uuid {
    Uuid::from_u64_pair(n, 7)
}

#[allow(dead_code)] // not used by every binary that takes this module
pub fn node(port: u16) -> BasicNode {
    BasicNode::new(format!("127.0.0.1:{port}"))
}
