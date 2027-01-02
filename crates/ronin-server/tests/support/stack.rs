//! The dev agent's server in a test: a local log driving the leader, one
//! scheduler worker, and the event broker to read the writes from (jobs
//! HTTP API plan H19). The recorded `events` scenario's job `cf` in the
//! node pool `empty`, which has no nodes, so nothing is placed
//! (`fixtures/api/scenarios/events.toml`).

#![allow(dead_code, clippy::unwrap_used, clippy::panic)] // test-only

use std::sync::Arc;
use std::time::Duration;

use kiyome_core::{Clock, Env, IdGen, Supervisor, SystemClock};
use kiyome_testkit::{SeededRng, SeqIdGen};
use ronin_server::commit::Write;
use ronin_server::events::{Frame, Subscription};
use ronin_server::log::{LocalLog, Log};
use ronin_server::scheduler::{PlanSink, SchedulerProcessor};
use ronin_server::{
    BrokerConfig, Leader, LeaderConfig, LeaderHandle, Leadership, WorkerConfig, WorkerDeps,
    WorkerPool,
};
use ronin_state::{Snapshot, StateStore};
use ronin_structs::{Evaluation, Job, NodePool, Resources, Task, TaskGroup, UpdateStrategy};
use serde_json::Value;
use tokio::sync::watch;

const SECOND: i64 = 1_000_000_000;
/// How long a test waits for the stack before it fails.
const PATIENCE: Duration = Duration::from_secs(10);

/// The running stack.
pub struct Stack {
    pub log: Arc<LocalLog>,
    pub handle: LeaderHandle,
    pub sub: Subscription,
    sup: Supervisor,
    clock: Arc<dyn Clock>,
    _workers: WorkerPool,
    pub lead: watch::Sender<Leadership>,
}

/// Starts the stack; its worker submits through `wrap` of the leader.
/// Redeliveries come at once. The pool `empty` is written first; the
/// subscription starts after it.
pub async fn start(wrap: impl FnOnce(Arc<dyn PlanSink>) -> Arc<dyn PlanSink>) -> Stack {
    start_from(StateStore::new(), Arc::new(SystemClock::new()), wrap).await
}

/// The same with the state in `store`, by `clock`.
pub async fn start_from(
    mut store: StateStore,
    clock: Arc<dyn Clock>,
    wrap: impl FnOnce(Arc<dyn PlanSink>) -> Arc<dyn PlanSink>,
) -> Stack {
    let ids: Arc<dyn IdGen> = Arc::new(SeqIdGen::default());
    let env = Env::new(
        Arc::clone(&clock),
        Arc::new(SeededRng::new(1)),
        Arc::clone(&ids),
    );
    let config = LeaderConfig {
        broker: BrokerConfig {
            initial_redelivery_delay: Duration::ZERO,
            subsequent_redelivery_delay: Duration::ZERO,
            ..BrokerConfig::default()
        },
        ..LeaderConfig::default()
    };
    let handle = LeaderHandle::new(Leader::new(config, &env), Arc::clone(&clock));
    ronin_server::node_pools::bootstrap(&mut store);
    let log = Arc::new(LocalLog::new(
        store,
        handle.clone(),
        Arc::clone(&clock),
        Arc::clone(&ids),
    ));
    let sup = Supervisor::new("test");
    let (lead, leadership) = watch::channel::<Leadership>(Some(1));
    sup.spawn({
        let (handle, reader, sup) = (handle.clone(), log.reader(), sup.child("leader"));
        move |_| ronin_server::run(handle, reader, leadership, sup)
    });
    sup.spawn({
        let log = Arc::clone(&log);
        move |stop| log.run_outbox(stop)
    });
    until("leading", || handle.read(Leader::is_leader)).await;
    let sink = wrap(Arc::new(handle.clone()));
    let processor = SchedulerProcessor::new(
        sink,
        log.reader(),
        Arc::clone(&ids),
        Arc::clone(&clock),
        Arc::new(SeededRng::new(1)),
        "global".into(),
    );
    let workers = WorkerPool::start(
        &WorkerConfig {
            num_schedulers: 1,
            backoff_base: Duration::from_millis(1),
            backoff_max: Duration::from_millis(1),
            ..WorkerConfig::default()
        },
        WorkerDeps {
            source: Arc::new(handle.clone()),
            processor: Arc::new(processor),
            reader: log.reader(),
            clock: Arc::clone(&clock),
            ids,
        },
        sup.child("workers"),
    );
    let pool = NodePool {
        name: "empty".into(),
        ..Default::default()
    };
    let (index, _) = log
        .write(Write::UpsertNodePool(Box::new(pool)))
        .await
        .unwrap();
    let sub = log.events().unwrap().subscribe(index + 1);
    Stack {
        log,
        handle,
        sub,
        sup,
        clock,
        _workers: workers,
        lead,
    }
}

impl Stack {
    /// Registers `cf` with evaluation `eval_id`; returns the write's index.
    pub async fn register(&self, eval_id: &str) -> u64 {
        let write = Write::Register {
            job: Box::new(cf()),
            eval_id: Some(eval_id.into()),
            submission: ronin_server::commit::Submission::Carried,
        };
        self.log.write(write).await.unwrap().0
    }

    /// Evaluates `cf` with evaluation `eval_id`; returns the write's index.
    pub async fn evaluate(&self, eval_id: &str) -> u64 {
        let write = Write::Evaluate {
            namespace: "default".into(),
            job_id: "cf".into(),
            eval_id: eval_id.into(),
            force_reschedule: false,
        };
        self.log.write(write).await.unwrap().0
    }

    /// Stops `cf`, or purges it with `purge`, with evaluation `eval_id`;
    /// returns the write's index.
    pub async fn deregister(&self, eval_id: &str, purge: bool) -> u64 {
        let write = Write::Deregister {
            namespace: "default".into(),
            job_id: "cf".into(),
            purge,
            eval_id: eval_id.into(),
        };
        self.log.write(write).await.unwrap().0
    }

    /// Pauses `cf`'s deployment, or resumes it, as the route does: the
    /// watcher's queued writes first, then the request's own in one
    /// write; returns that write's index.
    pub async fn pause(&self, pause: bool) -> u64 {
        let id = self
            .state()
            .deployments_by_job("default", "cf")
            .next()
            .unwrap()
            .id
            .clone();
        let queued = self.handle.with(Leader::take_deployment_writes);
        if !queued.is_empty() {
            self.log.write(Write::Deployments(queued)).await.unwrap();
        }
        let state = self.state();
        let (queued, own) = self.handle.with(|l| {
            let queued = l.take_deployment_writes();
            l.pause_deployment(&state, &id, pause).unwrap();
            (queued, l.take_deployment_writes())
        });
        if !queued.is_empty() {
            self.log.write(Write::Deployments(queued)).await.unwrap();
        }
        self.log.write(Write::Deployments(own)).await.unwrap().0
    }

    /// The frames from here on, until `done` holds for them.
    pub async fn frames_until(&mut self, done: impl Fn(&[Value]) -> bool) -> Vec<Value> {
        let mut got = Vec::new();
        tokio::time::timeout(PATIENCE, async {
            while !done(&got) {
                let frame: Arc<Frame> = self.sub.next().await.unwrap();
                got.push(serde_json::to_value(&*frame).unwrap());
            }
        })
        .await
        .unwrap_or_else(|_| panic!("frames never done: {got:#?}"));
        got
    }

    /// Waits until nothing is left to run or write: no pending evaluation
    /// of `cf`, nothing in the broker, no duplicate to cancel.
    pub async fn settle(&self) {
        let quiet = || {
            let state = self.log.reader().snapshot();
            let pending = state
                .evals()
                .any(|e| e.job_id == "cf" && e.status == "pending");
            let busy = self.handle.read(|l| {
                let b = l.broker().stats();
                b.total_ready
                    + b.total_unacked
                    + b.total_pending
                    + b.total_waiting
                    + l.blocked().stats().total_duplicates
            });
            !pending && busy == 0
        };
        // Quiet twice in a row, a little apart: a write may be on its way.
        for _ in 0..2 {
            until("settled", quiet).await;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        until("settled", quiet).await;
    }

    /// A reader of the log's state.
    pub fn log_reader(&self) -> ronin_state::StateReader {
        self.log.reader()
    }

    /// The latest state.
    pub fn state(&self) -> Snapshot {
        self.log.reader().snapshot()
    }

    /// The evaluations of `cf` in the state with `status`.
    pub fn evals_with(&self, status: &str) -> Vec<Evaluation> {
        self.log
            .reader()
            .snapshot()
            .evals()
            .filter(|e| e.job_id == "cf" && e.status == status)
            .map(|e| e.as_ref().clone())
            .collect()
    }

    /// Stops the stack.
    pub async fn stop(self) {
        self.sup
            .shutdown(&*self.clock, Duration::from_secs(1))
            .await
            .unwrap();
    }
}

/// Yields and sleeps until `cond` holds, failing after [`PATIENCE`].
pub async fn until(what: &str, cond: impl Fn() -> bool) {
    tokio::time::timeout(PATIENCE, async {
        while !cond() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("never happened: {what}"));
}

/// The recorded `cf` (`events.toml` step `register`), canonicalized as
/// the reference stores it (`events.json`, index 2) where the scheduler
/// reads it: one group `g` of one task, with an update block, so a
/// deployment is created.
pub fn cf() -> Job {
    Job {
        id: "cf".into(),
        name: "cf".into(),
        namespace: "default".into(),
        region: "global".into(),
        r#type: "service".into(),
        priority: 50,
        node_pool: "empty".into(),
        datacenters: Some(vec!["*".into()]),
        task_groups: Some(vec![TaskGroup {
            name: "g".into(),
            count: 1,
            update: Some(Box::new(UpdateStrategy {
                health_check: "checks".into(),
                healthy_deadline: 300 * SECOND,
                max_parallel: 1,
                min_healthy_time: 10 * SECOND,
                progress_deadline: 600 * SECOND,
                stagger: 30 * SECOND,
                ..Default::default()
            })),
            tasks: Some(vec![Task {
                name: "t".into(),
                driver: "raw_exec".into(),
                resources: Some(Box::new(Resources {
                    cpu: 50,
                    memory_mb: 32,
                    ..Default::default()
                })),
                ..Default::default()
            }]),
            ..Default::default()
        }]),
        ..Default::default()
    }
}

/// A frame's events as `(Topic, Type, the payload)`.
pub fn events(frame: &Value) -> Vec<(&str, &str, &Value)> {
    frame["Events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| {
            let topic = e["Topic"].as_str().unwrap();
            (topic, e["Type"].as_str().unwrap(), &e["Payload"][topic])
        })
        .collect()
}
