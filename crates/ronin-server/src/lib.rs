//! Server agent: leader subsystems and RPC endpoints (spec 05).
//!
//! - [`applier`]: the plan queue and the plan applier.
//! - [`broker`]: the evaluation broker.
//! - [`blocked`]: blocked evaluations waiting for capacity.
//! - [`commit`]: what a write does to the state.
//! - [`deployments`]: the deployment watcher.
//! - [`drainer`]: node drains.
//! - [`eval_writes`]: what a scheduler run writes about its evaluation.
//! - [`events`]: the events of committed writes.
//! - [`gc`]: core garbage collection.
//! - [`heartbeat`]: client heartbeat timers.
//! - [`identities`]: whose token it is, and what an identity says.
//! - [`job_plan`]: `job plan` without writing.
//! - [`periodic`]: the periodic dispatcher.
//! - [`plan_request`]: allocations from the scheduler's plan.
//! - [`raft`]: the replicated log: its entries and its state machine.
//! - [`leader`]: the broker and tracker while this server leads.
//! - [`log`]: the log writes go through; the dev agent's in-memory one.
//! - [`runtime`]: runs the leader on tokio.
//! - [`scheduler`]: the scheduler processor for the workers.
//! - [`summary`]: job summaries and job status, kept on commit.
//! - [`view`]: the scheduler's view of the state.
//! - [`worker`]: the scheduler workers.

pub mod applier;
pub mod blocked;
pub mod broker;
pub mod commit;
pub mod deployments;
pub mod dispatch;
pub mod drainer;
pub mod eval_writes;
pub mod events;
pub mod gc;
pub mod heartbeat;
pub mod identities;
pub mod job_plan;
pub mod leader;
pub mod log;
pub mod metrics;
pub mod namespaces;
pub mod node_pools;
pub mod nodes;
pub mod periodic;
pub mod plan_request;
pub mod raft;
pub mod runtime;
pub mod scheduler;
pub mod snapshot;
pub mod summary;
pub mod variables;
pub mod view;
pub mod worker;

pub use blocked::{BlockedEvals, BlockedStats};
pub use broker::{AckError, Broker, BrokerConfig, BrokerStats, Delivery};
pub use deployments::{
    AllocHealth, DeploymentError, DeploymentUpdate, DeploymentWatcher, DeploymentWrites, Promotion,
};
pub use drainer::{DrainCompletion, DrainWrites, Drainer, TRIGGER_NODE_DRAIN};
pub use gc::{CoreGc, GcConfig, GcPlan, JobTarget, Target};
pub use heartbeat::{Expired, HeartbeatConfig, Heartbeats, MissedHeartbeat, missed_heartbeat};
pub use leader::{Leader, LeaderConfig, Outbox, Refused};
pub use periodic::{ForceError, Launch, PeriodicDispatcher, Schedule, ScheduleError};
pub use runtime::{LeaderHandle, Leadership, run};
pub use worker::{
    EvalSource, ProcessError, Processor, WorkerConfig, WorkerDeps, WorkerPool, WorkerState,
    WorkerStatus, leader_paused,
};
