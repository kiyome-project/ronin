//! The scheduler processor: an evaluation end to end, from the snapshot to
//! committed allocations and evaluation writes (spec 05 §3, STS-4,
//! scheduler plan Task 36).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names,
    clippy::assert_is_empty
)] // test-only

use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use indexmap::IndexMap;
use kiyome_core::{Clock, Env, IdGen, Supervisor};
use kiyome_testkit::{FakeClock, SeededRng, SeqIdGen};
use ronin_server::applier::{PlanResult, apply};
use ronin_server::commit::{ClientUpdate, Submission, Write, writes_of};
use ronin_server::eval_writes::EvalWrites;
use ronin_server::log::{LocalLog, Log};
use ronin_server::plan_request::PlanRequest;
use ronin_server::scheduler::{PlanSink, SchedulerProcessor};
use ronin_server::worker::BoxFuture;
use ronin_server::{
    BrokerConfig, Delivery, Leader, LeaderConfig, LeaderHandle, ProcessError, Processor,
    WorkerConfig, WorkerDeps, WorkerPool, run,
};
use ronin_state::{Snapshot, StateStore};
use ronin_structs::{
    AllocatedCpuResources, AllocatedResources, AllocatedTaskResources, Allocation, Constraint,
    DisconnectStrategy, DriverInfo, Evaluation, Job, Node, NodeCpuResources, NodeDiskResources,
    NodeMemoryResources, NodeResources, ReschedulePolicy, Resources, Task, TaskGroup,
};
use tokio::sync::watch;

const SECOND: i64 = 1_000_000_000;
/// The fake clock's start, in Unix nanoseconds.
const NOW: i64 = 1_767_225_600 * SECOND;

fn node(id: &str) -> Node {
    Node {
        id: id.into(),
        name: id.into(),
        status: "ready".into(),
        scheduling_eligibility: "eligible".into(),
        node_pool: "default".into(),
        datacenter: "dc1".into(),
        computed_class: "v1:std".into(),
        drivers: Some(IndexMap::from([(
            "docker".to_string(),
            Some(DriverInfo {
                detected: true,
                healthy: true,
                ..Default::default()
            }),
        )])),
        node_resources: Some(Box::new(NodeResources {
            cpu: NodeCpuResources {
                cpu_shares: 1000,
                ..Default::default()
            },
            memory: NodeMemoryResources { memory_mb: 4096 },
            disk: NodeDiskResources { disk_mb: 10_000 },
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn job(kind: &str, count: i64, cpu: i64) -> Job {
    Job {
        id: "web".into(),
        namespace: "default".into(),
        r#type: kind.into(),
        priority: 50,
        datacenters: Some(vec!["dc1".into()]),
        task_groups: Some(vec![TaskGroup {
            name: "g".into(),
            count,
            tasks: Some(vec![Task {
                name: "t".into(),
                driver: "docker".into(),
                resources: Some(Box::new(Resources {
                    cpu,
                    memory_mb: 64,
                    ..Default::default()
                })),
                ..Default::default()
            }]),
            ..Default::default()
        }]),
        ..Default::default()
    }
}

fn eval(status: &str) -> Evaluation {
    Evaluation {
        id: "e1".into(),
        namespace: "default".into(),
        job_id: "web".into(),
        r#type: "service".into(),
        priority: 50,
        status: status.into(),
        triggered_by: "job-register".into(),
        ..Default::default()
    }
}

/// An allocation of another job holding `cpu` MHz on `node`.
fn other(id: &str, node: &str, cpu: i64) -> Allocation {
    Allocation {
        id: id.into(),
        node_id: node.into(),
        namespace: "default".into(),
        job_id: "other".into(),
        desired_status: "run".into(),
        client_status: "running".into(),
        create_index: 1,
        allocated_resources: Some(Box::new(AllocatedResources {
            tasks: Some(IndexMap::from([(
                "t".to_string(),
                Some(AllocatedTaskResources {
                    cpu: AllocatedCpuResources {
                        cpu_shares: cpu,
                        ..Default::default()
                    },
                    ..Default::default()
                }),
            )])),
            ..Default::default()
        })),
        ..Default::default()
    }
}

/// Commits `writes` and `result` into `store` at `index`, as the FSM
/// would: new allocations and evaluations get their create index.
fn commit(
    store: &mut StateStore,
    index: u64,
    result: Option<&PlanResult>,
    evals: Option<&EvalWrites>,
) {
    let mut txn = store.txn(index).unwrap();
    if let Some(r) = result {
        let c = &r.committed;
        for a in c.stop.values().chain(c.upsert.values()).flatten() {
            let mut a = a.clone();
            if a.create_index == 0 {
                a.create_index = index;
            }
            a.modify_index = index;
            txn.upsert_alloc(a);
        }
        if let Some(d) = &c.deployment {
            txn.upsert_deployment(d.clone());
        }
        for e in &c.evals {
            let mut e = e.clone();
            e.create_index = index;
            e.modify_index = index;
            txn.upsert_eval(e);
        }
    }
    if let Some(w) = evals {
        for e in w.update.iter().chain(&w.create) {
            let mut e = e.clone();
            if e.create_index == 0 {
                e.create_index = index;
            }
            e.modify_index = index;
            txn.upsert_eval(e);
        }
    }
    txn.commit();
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// Apply as the leader would.
    Apply,
    /// Fill the first targeted node before applying the first plan.
    Race,
    /// Reject every plan.
    Reject,
    /// Reject the first plan with a refresh index one commit ahead.
    Ahead,
    /// Apply, but fail every evaluation write.
    NoEvalWrites,
    /// Apply, but the first targeted node is full for so many plans.
    Full(usize),
}

/// A plan sink over a store: the leader's applier plus a committing
/// writer, in one.
struct Sink {
    store: Mutex<StateStore>,
    mode: Mode,
    plans: Mutex<Vec<PlanRequest>>,
    writes: Mutex<Vec<EvalWrites>>,
}

impl fmt::Debug for Sink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Sink")
    }
}

impl Sink {
    fn new(store: StateStore, mode: Mode) -> Arc<Self> {
        Arc::new(Self {
            store: Mutex::new(store),
            mode,
            plans: Mutex::new(Vec::new()),
            writes: Mutex::new(Vec::new()),
        })
    }

    fn snapshot(&self) -> Snapshot {
        self.store.lock().unwrap().snapshot()
    }

    fn next_index(store: &StateStore) -> u64 {
        store.snapshot().index() + 1
    }
}

impl PlanSink for Sink {
    fn submit(&self, plan: PlanRequest) -> BoxFuture<'_, Result<(PlanResult, u64), ProcessError>> {
        let mut store = self.store.lock().unwrap();
        let nth = {
            let mut plans = self.plans.lock().unwrap();
            plans.push(plan.clone());
            plans.len()
        };
        let first = nth == 1;
        let mut plan = plan;
        if matches!(self.mode, Mode::Full(n) if nth <= n)
            && let Some(list) = plan.upsert.values_mut().next()
        {
            for a in list.iter_mut().filter(|a| a.create_index == 0) {
                a.allocated_resources = other("", "", 1_000_000).allocated_resources;
            }
        }
        if self.mode == Mode::Race
            && first
            && let Some(node) = plan.upsert.keys().next()
        {
            let i = Self::next_index(&store);
            let mut txn = store.txn(i).unwrap();
            txn.upsert_alloc(other("racer", node, 1000));
            txn.commit();
        }
        let snapshot = store.snapshot();
        let ahead = self.mode == Mode::Ahead && first;
        let result = if ahead {
            PlanResult {
                committed: PlanRequest::default(),
                rejected: vec![("n1".into(), "cpu".into())],
                refresh_index: Some(Self::next_index(&store) + 1),
                derived: false,
                away: false,
                checked: false,
            }
        } else if self.mode == Mode::Reject {
            PlanResult {
                committed: PlanRequest::default(),
                rejected: vec![("n1".into(), "cpu".into())],
                refresh_index: Some(snapshot.index()),
                derived: false,
                away: false,
                checked: false,
            }
        } else {
            apply(&snapshot, plan)
        };
        let index = Self::next_index(&store);
        commit(&mut store, index, Some(&result), None);
        Box::pin(std::future::ready(Ok((result, index))))
    }

    fn write_evals<'a>(
        &'a self,
        _token: &'a str,
        w: EvalWrites,
    ) -> BoxFuture<'a, Result<u64, ProcessError>> {
        if self.mode == Mode::NoEvalWrites {
            return Box::pin(std::future::ready(Err(ProcessError("lost".into()))));
        }
        let mut store = self.store.lock().unwrap();
        let index = Self::next_index(&store);
        commit(&mut store, index, None, Some(&w));
        self.writes.lock().unwrap().push(w);
        Box::pin(std::future::ready(Ok(index)))
    }
}

fn store(nodes: &[&str], j: Option<Job>, allocs: Vec<Allocation>) -> StateStore {
    let mut store = StateStore::new();
    let mut txn = store.txn(10).unwrap();
    for n in nodes {
        txn.upsert_node(node(n));
    }
    if let Some(j) = j {
        txn.upsert_job(j);
    }
    for a in allocs {
        txn.upsert_alloc(a);
    }
    txn.upsert_eval(eval("pending"));
    txn.commit();
    store
}

fn processor(sink: &Arc<Sink>, clock: &FakeClock) -> SchedulerProcessor {
    let reader = sink.store.lock().unwrap().reader();
    SchedulerProcessor::new(
        Arc::clone(sink) as Arc<dyn PlanSink>,
        reader,
        Arc::new(SeqIdGen::default()),
        Arc::new(clock.clone()),
        Arc::new(SeededRng::new(1)),
        "global".into(),
    )
}

fn delivery(e: Evaluation) -> Delivery {
    Delivery {
        eval: Arc::new(e),
        token: "token".into(),
    }
}

async fn run_eval(sink: &Arc<Sink>, e: Evaluation) -> Result<(), ProcessError> {
    let clock = FakeClock::default();
    let p = processor(sink, &clock);
    p.process(delivery(e), sink.snapshot()).await
}

fn job_allocs(s: &Snapshot) -> Vec<Arc<Allocation>> {
    s.allocs_by_job("default", "web").cloned().collect()
}

// req: RFT-002, SCH-001 (raft hardening: a job's slow regular expression keeps
// its worker busy, not a thread of the runtime, which Raft needs for its
// heartbeats)
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_slow_constraint_holds_up_no_other_task() {
    let mut j = job("service", 1, 500);
    j.constraints = Some(vec![Constraint {
        l_target: "${node.unique.name}".into(),
        operand: "regexp".into(),
        // Nearly the most work a pattern may be.
        r_target: format!("(?i)n1|{}", r"\p{Any}".repeat(15)),
    }]);
    let sink = Sink::new(store(&["n1"], Some(j), vec![]), Mode::Apply);
    let (begin, started) = tokio::sync::oneshot::channel();
    let scheduled = Arc::clone(&sink);
    let scheduled = tokio::spawn(async move {
        begin.send(()).unwrap();
        run_eval(&scheduled, eval("pending")).await
    });
    started.await.unwrap();
    // It needs the one worker thread, on which the evaluation began.
    tokio::spawn(async {}).await.unwrap();
    assert!(!scheduled.is_finished(), "it kept the other task waiting");
    scheduled.await.unwrap().unwrap();
    assert_eq!(job_allocs(&sink.snapshot()).len(), 1);
}

// req: SCH-001 (an evaluation is scheduled and committed end to end)
#[tokio::test]
async fn an_evaluation_places_its_job_end_to_end() {
    let sink = Sink::new(
        store(&["n1"], Some(job("service", 2, 100)), vec![]),
        Mode::Apply,
    );
    run_eval(&sink, eval("pending")).await.unwrap();
    let s = sink.snapshot();
    let allocs = job_allocs(&s);
    assert_eq!(allocs.len(), 2);
    assert!(
        allocs
            .iter()
            .all(|a| a.node_id == "n1" && a.desired_status == "run")
    );
    assert!(
        allocs
            .iter()
            .all(|a| a.eval_id == "e1" && a.create_time == NOW)
    );
    let e = s.eval("e1").unwrap();
    assert_eq!(e.status, "complete");
    assert_eq!(
        e.queued_allocations,
        Some(IndexMap::from([("g".to_string(), 0)]))
    );
    assert_eq!(sink.plans.lock().unwrap().len(), 1);
    // No blocked evaluation, so no ID is drawn for one: the allocations
    // have the first IDs.
    let mut ids: Vec<String> = allocs.iter().map(|a| a.id.clone()).collect();
    ids.sort();
    let first: Vec<String> = (1..=2)
        .map(|n| uuid::Uuid::from_u128(n).to_string())
        .collect();
    assert_eq!(ids, first);
}

// req: SCH-001, JS-004 (request limits plan, Task 2: a stored job over the limits
// on groups, tasks, names, patterns and objects is placed as any other)
#[tokio::test]
async fn a_stored_job_over_the_limits_is_placed() {
    let mut j = job("service", 1, 0);
    let is = |l_target: &str, operand: &str, r_target: String| Constraint {
        l_target: l_target.into(),
        operand: operand.into(),
        r_target,
    };
    let mut constraints = vec![is("${attr.none}", "is_not_set", String::new()); 100_001];
    constraints.extend((0..101).map(|i| is("n1", "regexp", format!("^n1$|{i}"))));
    j.constraints = Some(constraints);
    let groups = j.task_groups.as_mut().unwrap();
    let mut one = groups.remove(0);
    let tasks = one.tasks.as_mut().unwrap();
    tasks[0].resources.as_mut().unwrap().memory_mb = 0;
    // One allocation: each has a copy of the whole job.
    for i in 0..1001 {
        groups.push(TaskGroup {
            name: format!("{i}-{}", "g".repeat(1025)),
            count: i64::from(i == 0),
            ..one.clone()
        });
    }
    let more = groups[0].tasks.as_mut().unwrap();
    for i in 0..10_000 {
        more.push(Task {
            name: i.to_string(),
            ..more[0].clone()
        });
    }
    let sink = Sink::new(store(&["n1"], Some(j), vec![]), Mode::Apply);
    run_eval(&sink, eval("pending")).await.unwrap();
    let s = sink.snapshot();
    let allocs = job_allocs(&s);
    assert_eq!(allocs.len(), 1);
    assert_eq!(allocs[0].node_id, "n1");
    assert_eq!(s.eval("e1").unwrap().status, "complete");
}

// req: STS-4 (a rejected node is planned again on fresh state)
#[tokio::test]
async fn a_rejected_node_is_retried_on_fresh_state() {
    let sink = Sink::new(
        store(&["n1", "n2"], Some(job("service", 1, 600)), vec![]),
        Mode::Race,
    );
    run_eval(&sink, eval("pending")).await.unwrap();
    let plans = sink.plans.lock().unwrap().clone();
    assert_eq!(plans.len(), 2);
    let first = plans[0].upsert.keys().next().unwrap().clone();
    let s = sink.snapshot();
    let allocs = job_allocs(&s);
    assert_eq!(allocs.len(), 1);
    assert_ne!(allocs[0].node_id, first);
    assert_eq!(s.eval("e1").unwrap().status, "complete");
    // The retry planned on the state the rejection named.
    assert!(plans[1].snapshot_index > plans[0].snapshot_index);
}

// req: STS-4, SCH-001 (an allocation whose update is refused runs on, and the next plan
// replaces it with the link: its client waits for the end of the old task)
#[tokio::test]
async fn a_refused_update_is_planned_again_with_its_link() {
    let (old, mut new) = (job("service", 1, 600), job("service", 1, 700));
    new.version = 1;
    let first = Allocation {
        job_id: "web".into(),
        name: "web.g[0]".into(),
        task_group: "g".into(),
        job: Some(Arc::new(old)),
        ..other("a0", "n1", 600)
    };
    let sink = Sink::new(store(&["n1", "n2"], Some(new), vec![first]), Mode::Race);
    run_eval(&sink, eval("pending")).await.unwrap();
    assert_eq!(sink.plans.lock().unwrap().len(), 2);
    let s = sink.snapshot();
    assert_eq!(s.alloc("a0").unwrap().desired_status, "stop");
    let after = job_allocs(&s).into_iter().find(|a| a.id != "a0").unwrap();
    assert_eq!(after.previous_allocation, "a0");
}

/// A system job of version 1, two at a time, whose version 0 runs on `n` nodes.
fn rolling(n: usize, mode: Mode) -> Arc<Sink> {
    let old = job("system", 1, 100);
    let mut new = job("system", 1, 200);
    new.version = 1;
    new.update.max_parallel = 2;
    new.update.stagger = 30 * SECOND;
    let ids: Vec<String> = (0..n).map(|i| format!("n{i}")).collect();
    let allocs = ids.iter().map(|id| Allocation {
        job_id: "web".into(),
        name: "web.g[0]".into(),
        task_group: "g".into(),
        job: Some(Arc::new(old.clone())),
        ..other(&format!("a-{id}"), id, 100)
    });
    let nodes: Vec<&str> = ids.iter().map(String::as_str).collect();
    let mut store = store(&nodes, Some(new), allocs.collect());
    let mut txn = store.txn(11).unwrap();
    txn.upsert_eval(Evaluation {
        r#type: "system".into(),
        ..eval("pending")
    });
    txn.commit();
    Sink::new(store, mode)
}

fn with_trigger(s: &Snapshot, trigger: &str) -> Vec<Evaluation> {
    let evals = s.evals().filter(|e| e.triggered_by == trigger);
    evals.map(|e| e.as_ref().clone()).collect()
}

/// How many allocations of the job have been updated.
fn updated(s: &Snapshot) -> usize {
    let new = |a: &&Arc<Allocation>| a.job.as_ref().is_some_and(|j| j.version == 1);
    s.allocs_by_job("default", "web").filter(new).count()
}

// req: STS-4, SCH-001 (ronin's own: a job has one evaluation that waits for the next
// batch of its update, however often its plans are refused, so the pace stays)
#[tokio::test]
async fn refused_plans_of_a_rolling_update_keep_its_pace() {
    // The first batch is refused in part, and the rest of it placed in the second try.
    let sink = rolling(7, Mode::Full(1));
    let clock = FakeClock::default();
    let p = processor(&sink, &clock);
    let run = |e: Evaluation| p.process(delivery(e), sink.snapshot());
    run(eval("pending")).await.unwrap();
    for done in [2, 4, 6] {
        let s = sink.snapshot();
        assert_eq!(updated(&s), done);
        let waiting = with_trigger(&s, "rolling-update");
        let waiting: Vec<_> = waiting.iter().filter(|e| e.status == "pending").collect();
        assert_eq!(waiting.len(), 1);
        clock.advance(Duration::from_secs(30));
        run(waiting[0].clone()).await.unwrap();
    }
    assert_eq!(updated(&sink.snapshot()), 7);

    // Refused to the last plan, and again: still one.
    let sink = rolling(5, Mode::Full(usize::MAX));
    let p = processor(&sink, &clock);
    let run = |e: Evaluation| p.process(delivery(e), sink.snapshot());
    run(eval("pending")).await.unwrap();
    let s = sink.snapshot();
    let rolling = with_trigger(&s, "rolling-update");
    assert_eq!((rolling.len(), updated(&s)), (1, 1));
    let first = s.eval("e1").unwrap();
    assert_eq!(first.status, "failed");
    assert_eq!(first.next_eval, rolling[0].id);
    let again = with_trigger(&s, "max-plan-attempts").remove(0);
    run(again).await.unwrap();
    assert_eq!(with_trigger(&sink.snapshot(), "rolling-update").len(), 1);
}

// req: SCH-001 (ronin's own: a shorter `stagger` holds from the version that brings it, not
// only once the evaluation that waits for the longer one is due)
#[tokio::test]
async fn a_shorter_stagger_holds_at_once() {
    let sink = rolling(7, Mode::Apply);
    let clock = FakeClock::default();
    let p = processor(&sink, &clock);
    let run = |e: Evaluation| p.process(delivery(e), sink.snapshot());
    let mut waiting = Vec::new();
    // The `stagger` of each version, and how many evaluations wait then.
    for (version, stagger, wait) in [(1, 3600, 1), (2, 10, 2), (3, 10, 2), (4, 60, 2)] {
        {
            let mut store = sink.store.lock().unwrap();
            let i = Sink::next_index(&store);
            let mut new = job("system", 1, 200 + version);
            new.version = version.unsigned_abs();
            new.update.max_parallel = 2;
            new.update.stagger = stagger * SECOND;
            let mut txn = store.txn(i).unwrap();
            txn.upsert_job(new);
            txn.upsert_eval(Evaluation {
                id: format!("v{version}"),
                r#type: "system".into(),
                ..eval("pending")
            });
            txn.commit();
        }
        let s = sink.snapshot();
        let e = s.eval(&format!("v{version}")).unwrap();
        run(e.as_ref().clone()).await.unwrap();
        waiting = with_trigger(&sink.snapshot(), "rolling-update");
        assert_eq!(waiting.len(), wait, "version {version}");
    }
    let mut due: Vec<i64> = waiting.iter().map(|e| e.wait_until.unix_secs()).collect();
    due.sort_unstable();
    assert_eq!(due, [10, 3600].map(|after| NOW / SECOND + after));
}

// req: STS-4, SCH-001 (what is refused for a `distinct_*` constraint is placed by the
// next plan, and the constraint holds)
#[tokio::test]
async fn a_distinct_job_is_placed_after_a_refusal() {
    for (operand, value) in [("distinct_hosts", "true"), ("distinct_property", "1")] {
        let (old, mut new) = (job("service", 2, 600), job("service", 2, 700));
        new.version = 1;
        new.constraints = Some(vec![Constraint {
            l_target: "${node.unique.id}".into(),
            operand: operand.into(),
            r_target: value.into(),
        }]);
        let allocs = ["n1", "n2"].map(|node| Allocation {
            job_id: "web".into(),
            name: format!("web.g[{}]", usize::from(node == "n2")),
            task_group: "g".into(),
            job: Some(Arc::new(old.clone())),
            ..other(&format!("a-{node}"), node, 600)
        });
        let nodes = ["n1", "n2", "n3"];
        let sink = Sink::new(store(&nodes, Some(new), allocs.into()), Mode::Full(1));
        run_eval(&sink, eval("pending")).await.unwrap();
        assert_eq!(sink.plans.lock().unwrap().len(), 2, "{operand}");
        let s = sink.snapshot();
        let live = job_allocs(&s);
        let live: Vec<_> = live.iter().filter(|a| a.desired_status == "run").collect();
        assert_eq!((live.len(), updated(&s)), (2, 2), "{operand}");
        assert_ne!(live[0].node_id, live[1].node_id, "{operand}");
    }
}

// req: STS-4, SCH-001 (retries are bounded, as recorded: 5 plans, for a batch job 2;
// that of `sysbatch` is ronin's own; then another evaluation tries again later)
#[tokio::test]
async fn an_evaluation_fails_after_its_last_plan() {
    for (kind, most) in [("service", 5), ("batch", 2), ("sysbatch", 5)] {
        let first = Evaluation {
            r#type: kind.into(),
            ..eval("pending")
        };
        let mut store = store(&["n1"], Some(job(kind, 1, 100)), vec![]);
        let mut txn = store.txn(11).unwrap();
        txn.upsert_eval(first.clone());
        txn.commit();
        let sink = Sink::new(store, Mode::Reject);
        let p = processor(&sink, &FakeClock::default());
        let run = |e| p.process(delivery(e), sink.snapshot());
        run(first).await.unwrap();
        assert_eq!(sink.plans.lock().unwrap().len(), most, "{kind}");

        let s = sink.snapshot();
        let failed = s.eval("e1").unwrap();
        assert_eq!(failed.status, "failed");
        let why = format!("maximum attempts reached ({most})");
        assert_eq!(failed.status_description, why);
        assert!(failed.plan_annotations.is_some());
        let again = s.eval(&failed.blocked_eval).unwrap().as_ref().clone();
        let why = "created due to placement conflicts";
        assert_eq!(
            (
                &*again.status,
                &*again.triggered_by,
                &*again.status_description
            ),
            ("blocked", "max-plan-attempts", why)
        );
        assert_eq!((&*again.previous_eval, &*again.r#type), ("e1", kind));
        assert!(again.snapshot_index > 0);
        {
            // It is there before the other one names it.
            let writes = sink.writes.lock().unwrap();
            assert!(writes[0].update.is_none());
            assert_eq!(writes.len(), 2);
        }

        // That one fails in the same way, with another one after it.
        run(again.clone()).await.unwrap();
        let s = sink.snapshot();
        let failed = s.eval(&again.id).unwrap();
        assert_eq!(failed.status, "failed");
        let next = s.eval(&failed.blocked_eval).unwrap();
        assert_eq!((&*next.status, &next.previous_eval), ("blocked", &again.id));
    }
}

// req: SCH-001 (failed placements block the evaluation)
#[tokio::test]
async fn failed_placements_block_the_evaluation() {
    let sink = Sink::new(
        store(&["n1"], Some(job("service", 1, 5000)), vec![]),
        Mode::Apply,
    );
    run_eval(&sink, eval("pending")).await.unwrap();
    // Nothing to place: no plan goes out.
    assert!(sink.plans.lock().unwrap().is_empty());
    let s = sink.snapshot();
    let e = s.eval("e1").unwrap();
    assert_eq!(e.status, "complete");
    assert!(e.failed_tg_allocs.as_ref().unwrap().contains_key("g"));
    let b = s.eval(&e.blocked_eval).unwrap();
    assert_eq!(b.status, "blocked");
    assert_eq!(b.previous_eval, "e1");
}

// req: SCH-001 (an evaluation that already ended is not run again)
#[tokio::test]
async fn evaluations_no_longer_pending_are_skipped() {
    for status in ["complete", "canceled", "failed"] {
        let mut st = store(&["n1"], Some(job("service", 1, 100)), vec![]);
        let mut txn = st.txn(11).unwrap();
        txn.upsert_eval(eval(status));
        txn.commit();
        let sink = Sink::new(st, Mode::Apply);
        // The broker's copy is still pending; the state decides.
        run_eval(&sink, eval("pending")).await.unwrap();
        assert!(sink.plans.lock().unwrap().is_empty(), "{status}");
        assert!(sink.writes.lock().unwrap().is_empty(), "{status}");
    }
    // Not in the state at all: nothing to do either.
    let mut st = store(&["n1"], Some(job("service", 1, 100)), vec![]);
    let mut txn = st.txn(11).unwrap();
    txn.delete_eval("e1");
    txn.commit();
    let sink = Sink::new(st, Mode::Apply);
    run_eval(&sink, eval("pending")).await.unwrap();
    assert!(sink.writes.lock().unwrap().is_empty());
}

// req: SCH-001 (a released blocked evaluation is scheduled)
#[tokio::test]
async fn released_blocked_evaluations_are_scheduled() {
    let mut st = store(&["n1"], Some(job("service", 1, 100)), vec![]);
    let mut txn = st.txn(11).unwrap();
    txn.upsert_eval(Evaluation {
        triggered_by: "queued-allocs".into(),
        ..eval("blocked")
    });
    txn.commit();
    let sink = Sink::new(st, Mode::Apply);
    run_eval(&sink, eval("blocked")).await.unwrap();
    let s = sink.snapshot();
    assert_eq!(job_allocs(&s).len(), 1);
    let e = s.eval("e1").unwrap();
    assert_eq!(e.status, "complete");
    // Written from the state's copy.
    assert_eq!(e.triggered_by, "queued-allocs");
    assert!(e.snapshot_index >= 11);
}

// req: SCH-001 (follow-ups are committed with the plan that points to them)
#[tokio::test]
async fn followups_commit_with_their_plan() {
    let j = job("service", 1, 100);
    let failed = Allocation {
        id: "a0".into(),
        name: "web.g[0]".into(),
        namespace: "default".into(),
        job_id: "web".into(),
        task_group: "g".into(),
        node_id: "n1".into(),
        desired_status: "run".into(),
        client_status: "failed".into(),
        job: Some(Arc::new(j.clone())),
        create_index: 5,
        modify_time: NOW - SECOND,
        ..Default::default()
    };
    let sink = Sink::new(store(&["n1"], Some(j), vec![failed]), Mode::NoEvalWrites);
    run_eval(&sink, eval("pending")).await.unwrap_err();
    let s = sink.snapshot();
    let followup = s.alloc("a0").unwrap().followup_eval_id.clone();
    assert_eq!(s.eval(&followup).unwrap().status, "pending");
}

// req: SCH-001 (a redelivered evaluation finds its own allocations)
#[tokio::test]
async fn a_redelivered_evaluation_plans_nothing_new() {
    let sink = Sink::new(
        store(&["n1"], Some(job("service", 2, 100)), vec![]),
        Mode::Apply,
    );
    run_eval(&sink, eval("pending")).await.unwrap();
    // Redelivered with the evaluation still pending in the state (as if its
    // writes were lost): its own allocations are there, nothing is new.
    {
        let mut st = sink.store.lock().unwrap();
        let i = Sink::next_index(&st);
        let mut txn = st.txn(i).unwrap();
        txn.upsert_eval(eval("pending"));
        txn.commit();
    }
    run_eval(&sink, eval("pending")).await.unwrap();
    assert_eq!(sink.plans.lock().unwrap().len(), 1);
    assert_eq!(job_allocs(&sink.snapshot()).len(), 2);
    assert_eq!(sink.writes.lock().unwrap().len(), 2);
    // Once complete in the state, a redelivery does nothing.
    run_eval(&sink, eval("pending")).await.unwrap();
    assert_eq!(sink.writes.lock().unwrap().len(), 2);
}

// req: SCH-001 (job types without a scheduler fail their evaluation)
#[tokio::test]
async fn unsupported_types_fail_the_evaluation() {
    let sink = Sink::new(
        store(&["n1"], Some(job("foo", 1, 100)), vec![]),
        Mode::Apply,
    );
    run_eval(&sink, eval("pending")).await.unwrap();
    let e = sink.snapshot().eval("e1").unwrap().clone();
    assert_eq!(e.status, "failed");
    assert!(
        e.status_description.contains("foo"),
        "{}",
        e.status_description
    );
    assert!(sink.plans.lock().unwrap().is_empty());
}

/// `j` with a constraint, and an attribute for `n`, whose search takes more
/// steps than an evaluation may, all counted before the first of them.
fn too_much_work(j: &mut Job, n: &mut Node) {
    j.constraints = Some(vec![Constraint {
        l_target: "${attr.long}".into(),
        operand: "regexp".into(),
        r_target: r"\p{L}{3}".into(),
    }]);
    n.attributes = Some(IndexMap::from([("long".to_string(), "x".repeat(1 << 20))]));
}
const TOO_MUCH_WORK: &str = "evaluation takes more than 500000000 steps";

// req: SCH-001 (an evaluation of more steps than it may take fails for good:
// the worker acks it)
#[tokio::test]
async fn an_evaluation_of_too_much_work_fails() {
    let (mut j, mut n) = (job("service", 2, 100), node("n1"));
    too_much_work(&mut j, &mut n);
    let mut st = store(&[], Some(j), vec![]);
    let mut txn = st.txn(11).unwrap();
    txn.upsert_node(n);
    txn.commit();
    let sink = Sink::new(st, Mode::Apply);
    run_eval(&sink, eval("pending")).await.unwrap();
    let s = sink.snapshot();
    let e = s.eval("e1").unwrap();
    assert_eq!(e.status, "failed");
    assert_eq!(e.status_description, TOO_MUCH_WORK);
    assert_eq!((e.blocked_eval.as_str(), e.next_eval.as_str()), ("", ""));
    assert_eq!(s.evals().count(), 1, "none blocked, none to follow");
    assert!(sink.plans.lock().unwrap().is_empty());
}

// req: SCH-001 (the runs of a delivery share the steps)
#[tokio::test]
async fn the_reruns_of_a_delivery_count_together() {
    let (mut j, mut n) = (job("service", 1, 100), node("n1"));
    too_much_work(&mut j, &mut n);
    // Two searches of this text are under the bound, three are over it.
    n.attributes = Some(IndexMap::from([("long".to_string(), "x".repeat(400_000))]));
    let mut st = store(&[], Some(j), vec![]);
    let mut txn = st.txn(11).unwrap();
    txn.upsert_node(n);
    txn.commit();
    let sink = Sink::new(st, Mode::Reject);
    run_eval(&sink, eval("pending")).await.unwrap();
    assert_eq!(sink.plans.lock().unwrap().len(), 2, "the third run ends");
    let s = sink.snapshot();
    assert_eq!(s.eval("e1").unwrap().status_description, TOO_MUCH_WORK);
}

// req: SCH-001 (such an evaluation leaves the broker: nothing runs it, or
// another of its job, again)
#[tokio::test]
async fn an_evaluation_of_too_much_work_is_not_delivered_again() {
    let s = stack::start(|inner| inner).await;
    let (mut j, mut n) = (stack::cf(), node("n1"));
    too_much_work(&mut j, &mut n);
    n.node_pool = "empty".into();
    n.drivers = Some(IndexMap::from([(
        "raw_exec".to_string(),
        Some(DriverInfo {
            detected: true,
            healthy: true,
            ..Default::default()
        }),
    )]));
    s.log.write(Write::UpsertNode(Box::new(n))).await.unwrap();
    let write = Write::Register {
        job: Box::new(j),
        eval_id: Some("e-reg".into()),
        submission: Submission::Carried,
    };
    s.log.write(write).await.unwrap();
    s.settle().await;
    let state = s.state();
    let evals: Vec<_> = state.evals().map(|e| (&*e.id, &*e.status)).collect();
    assert_eq!(evals, [("e-reg", "failed")]);
    let e = state.eval("e-reg").unwrap();
    assert_eq!(e.status_description, TOO_MUCH_WORK);
    assert_eq!(state.allocs().count(), 0);
    assert_eq!(state.deployments_by_job("default", "cf").count(), 0);
    s.stop().await;
}

// req: SCH-001 (a delayed reschedule keeps its follow-up across a retry)
#[tokio::test]
async fn followups_survive_a_rejected_plan() {
    let j = job("service", 2, 600);
    let failed = Allocation {
        id: "a0".into(),
        name: "web.g[0]".into(),
        namespace: "default".into(),
        job_id: "web".into(),
        task_group: "g".into(),
        node_id: "n1".into(),
        desired_status: "run".into(),
        client_status: "failed".into(),
        job: Some(Arc::new(j.clone())),
        create_index: 5,
        modify_time: NOW - SECOND,
        ..Default::default()
    };
    let sink = Sink::new(store(&["n1", "n2"], Some(j), vec![failed]), Mode::Race);
    run_eval(&sink, eval("pending")).await.unwrap();
    assert_eq!(sink.plans.lock().unwrap().len(), 2);
    let s = sink.snapshot();
    let followup = s.alloc("a0").unwrap().followup_eval_id.clone();
    assert!(!followup.is_empty());
    let f = s.eval(&followup).unwrap();
    assert_eq!(f.status, "pending");
    assert_eq!(f.previous_eval, "e1");
    // The first plan committed it, and the rerun made none.
    assert_eq!(s.eval("e1").unwrap().next_eval, followup);
    assert_eq!(
        f.wait_until.unix_secs(),
        (NOW + 29 * SECOND) / SECOND,
        "service default delay 30s after the failure"
    );
}

// req: SCH-001 (ronin's own: the replacement of one that is away, whose delay is the
// shortest, comes also if the first plan for it is refused)
#[tokio::test]
async fn a_replacement_of_one_that_is_away_survives_a_refused_plan() {
    let mut j = job("service", 1, 600);
    let group = &mut j.task_groups.as_mut().unwrap()[0];
    group.disconnect = Some(Box::new(DisconnectStrategy {
        lost_after: 3_600 * SECOND,
        ..Default::default()
    }));
    group.reschedule_policy = Some(Box::new(ReschedulePolicy {
        delay: SECOND,
        delay_function: "constant".into(),
        unlimited: true,
        ..Default::default()
    }));
    let away = Allocation {
        job_id: "web".into(),
        name: "web.g[0]".into(),
        task_group: "g".into(),
        job: Some(Arc::new(j.clone())),
        ..other("a0", "n0", 600)
    };
    let mut nodes = store(&["n1", "n2"], Some(j), vec![away]);
    let mut txn = nodes.txn(nodes.snapshot().index() + 1).unwrap();
    txn.upsert_node(Node {
        status: "disconnected".into(),
        ..node("n0")
    });
    txn.commit();
    let sink = Sink::new(nodes, Mode::Race);
    run_eval(&sink, eval("pending")).await.unwrap();
    let s = sink.snapshot();
    let a0 = s.alloc("a0").unwrap();
    assert_eq!(a0.client_status, "unknown");
    let later = s.eval(&a0.followup_eval_id).unwrap().as_ref().clone();
    assert_eq!(later.triggered_by, "alloc-reschedule");
    // The first plan for the replacement loses its race too.
    sink.plans.lock().unwrap().clear();
    {
        let mut nodes = sink.store.lock().unwrap();
        let index = nodes.snapshot().index() + 1;
        let mut txn = nodes.txn(index).unwrap();
        txn.upsert_alloc(Allocation {
            desired_status: "stop".into(),
            client_status: "complete".into(),
            ..other("racer", "n0", 1000)
        });
        txn.commit();
    }
    run_eval(&sink, later).await.unwrap();
    assert_eq!(sink.plans.lock().unwrap().len(), 2);
    let replaced = |a: &Arc<Allocation>| a.previous_allocation == "a0";
    assert!(job_allocs(&sink.snapshot()).iter().any(replaced));
}

// req: spec 05 §3 (workers schedule through the leader's plan queue)
#[tokio::test]
async fn workers_schedule_through_the_leader() {
    let clock = FakeClock::default();
    let env = Env::new(
        Arc::new(clock.clone()),
        Arc::new(SeededRng::new(1)),
        Arc::new(SeqIdGen::default()),
    );
    let h = LeaderHandle::new(
        Leader::new(
            LeaderConfig {
                broker: BrokerConfig::default(),
                ..LeaderConfig::default()
            },
            &env,
        ),
        Arc::new(clock.clone()),
    );
    let mut st = store(&["n1"], Some(job("service", 2, 100)), vec![]);
    let reader = st.reader();
    let sup = Supervisor::new("test");
    let (_tx, rx) = watch::channel(Some(1));
    sup.spawn({
        let (h, reader, sup) = (h.clone(), reader.clone(), sup.clone());
        move |_| run(h, reader, rx, sup)
    });
    // The writer: commits the outbox, reports commits to the leader.
    sup.spawn({
        let h = h.clone();
        move |token| async move {
            loop {
                let out = tokio::select! {
                    () = token.cancelled() => return,
                    out = h.next_outbox() => out,
                };
                for (t, r) in &out.plans {
                    let index = st.snapshot().index() + 1;
                    commit(&mut st, index, Some(r), None);
                    h.with(|l| {
                        l.committed(*t, index);
                        for e in &r.committed.evals {
                            l.eval_committed(e.clone(), index);
                        }
                    });
                }
                for (t, w) in &out.evals {
                    let index = st.snapshot().index() + 1;
                    commit(&mut st, index, None, Some(w));
                    h.with(|l| {
                        l.committed(*t, index);
                        for e in w.update.iter().chain(&w.create) {
                            l.eval_committed(e.clone(), index);
                        }
                    });
                }
            }
        }
    });
    while !h.read(Leader::is_leader) {
        tokio::task::yield_now().await;
    }
    let processor = Arc::new(SchedulerProcessor::new(
        Arc::new(h.clone()),
        reader.clone(),
        Arc::new(SeqIdGen::default()),
        Arc::new(clock.clone()),
        Arc::new(SeededRng::new(1)),
        "global".into(),
    ));
    let _pool = WorkerPool::start(
        &WorkerConfig {
            num_schedulers: 1,
            ..WorkerConfig::default()
        },
        WorkerDeps {
            source: Arc::new(h.clone()),
            processor,
            reader: reader.clone(),
            clock: Arc::new(clock.clone()),
            ids: Arc::new(SeqIdGen::default()),
        },
        sup.clone(),
    );
    h.with(|l| l.eval_committed(eval("pending"), 11));
    for _ in 0..10_000 {
        let s = reader.snapshot();
        if s.eval("e1").is_some_and(|e| e.status == "complete") {
            assert_eq!(job_allocs(&s).len(), 2);
            sup.shutdown(&clock, Duration::from_secs(1)).await.unwrap();
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("the evaluation did not complete");
}

fn settle_until(what: &str, cond: impl Fn() -> bool) -> impl std::future::Future<Output = ()> {
    let what = what.to_owned();
    async move {
        for _ in 0..10_000 {
            if cond() {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("timed out waiting for {what}");
    }
}

// req: STS-4 (a worker waits for the state its plan was rejected at)
#[tokio::test]
async fn a_refresh_waits_for_the_named_state() {
    for timeout in [false, true] {
        let sink = Sink::new(
            store(&["n1"], Some(job("service", 1, 100)), vec![]),
            Mode::Ahead,
        );
        let clock = FakeClock::default();
        let p = processor(&sink, &clock);
        let snapshot = sink.snapshot();
        let task =
            tokio::spawn(async move { p.process(delivery(eval("pending")), snapshot).await });
        settle_until("waiting", || clock.pending_sleepers() == 1).await;
        assert_eq!(sink.plans.lock().unwrap().len(), 1);
        if timeout {
            clock.advance(Duration::from_secs(5));
        } else {
            // An unrelated commit, then the one the refresh names.
            for _ in 0..2 {
                let mut st = sink.store.lock().unwrap();
                let i = Sink::next_index(&st);
                let mut txn = st.txn(i).unwrap();
                txn.upsert_node(node("n2"));
                txn.commit();
            }
        }
        task.await.unwrap().unwrap();
        assert_eq!(sink.plans.lock().unwrap().len(), 2, "timeout {timeout}");
        assert_eq!(job_allocs(&sink.snapshot()).len(), 1);
    }
}

// req: spec 05 §3 (only the leader commits plans)
#[tokio::test]
async fn a_follower_cannot_schedule() {
    let clock = FakeClock::default();
    let env = Env::new(
        Arc::new(clock.clone()),
        Arc::new(SeededRng::new(1)),
        Arc::new(SeqIdGen::default()),
    );
    let h = LeaderHandle::new(
        Leader::new(LeaderConfig::default(), &env),
        Arc::new(clock.clone()),
    );
    for cpu in [100, 5000] {
        // 100: a plan to submit; 5000: nothing fits, only evaluation writes.
        let st = store(&["n1"], Some(job("service", 1, cpu)), vec![]);
        let p = SchedulerProcessor::new(
            Arc::new(h.clone()),
            st.reader(),
            Arc::new(SeqIdGen::default()),
            Arc::new(clock.clone()),
            Arc::new(SeededRng::new(1)),
            "global".into(),
        );
        let err = p
            .process(delivery(eval("pending")), st.snapshot())
            .await
            .unwrap_err();
        assert_eq!(err.0, "not the leader", "cpu {cpu}");
    }
}

// req: SCH-001 (the job's node pool and latest deployment are used)
#[tokio::test]
async fn the_jobs_pool_and_deployments_are_read() {
    use ronin_structs::{Deployment, NodePool};
    let mut j = job("service", 1, 100);
    j.node_pool = "gpu".into();
    let mut st = store(&["n1"], Some(j.clone()), vec![]);
    let mut txn = st.txn(11).unwrap();
    txn.upsert_node(Node {
        node_pool: "gpu".into(),
        ..node("n2")
    });
    txn.upsert_node_pool(NodePool {
        name: "gpu".into(),
        ..Default::default()
    });
    for (id, create_index) in [("d1", 3), ("d2", 7)] {
        txn.upsert_deployment(Deployment {
            id: id.into(),
            namespace: "default".into(),
            job_id: "web".into(),
            job_version: 0,
            status: "successful".into(),
            create_index,
            ..Default::default()
        });
    }
    txn.commit();
    let sink = Sink::new(st, Mode::Apply);
    run_eval(&sink, eval("pending")).await.unwrap();
    let allocs = job_allocs(&sink.snapshot());
    assert_eq!(allocs.len(), 1);
    assert_eq!(allocs[0].node_id, "n2");
}

// req: SCH-001 (a stopped job with a running deployment: cancel only)
#[tokio::test]
async fn a_cancel_alone_is_submitted() {
    use ronin_structs::Deployment;
    let j = Job {
        stop: true,
        ..job("service", 1, 100)
    };
    let mut st = store(&["n1"], Some(j), vec![]);
    let mut txn = st.txn(11).unwrap();
    txn.upsert_deployment(Deployment {
        id: "d1".into(),
        namespace: "default".into(),
        job_id: "web".into(),
        status: "running".into(),
        create_index: 3,
        ..Default::default()
    });
    txn.commit();
    let sink = Sink::new(st, Mode::Apply);
    run_eval(&sink, eval("pending")).await.unwrap();
    let plans = sink.plans.lock().unwrap().clone();
    assert_eq!(plans.len(), 1);
    assert_eq!(plans[0].cancel_deployment.as_deref(), Some("d1"));
}

// req: SCH-004 (the agent's randomness drives node choice)
#[tokio::test]
async fn the_agents_randomness_is_used() {
    let names: Vec<String> = (0..8).map(|i| format!("n{i}")).collect();
    let nodes: Vec<&str> = names.iter().map(String::as_str).collect();
    let mut chosen = std::collections::BTreeSet::new();
    for seed in 1..=4 {
        let sink = Sink::new(
            store(&nodes, Some(job("service", 1, 100)), vec![]),
            Mode::Apply,
        );
        let clock = FakeClock::default();
        let reader = sink.store.lock().unwrap().reader();
        let p = SchedulerProcessor::new(
            Arc::clone(&sink) as Arc<dyn PlanSink>,
            reader,
            Arc::new(SeqIdGen::default()),
            Arc::new(clock.clone()),
            Arc::new(SeededRng::new(seed)),
            "global".into(),
        );
        p.process(delivery(eval("pending")), sink.snapshot())
            .await
            .unwrap();
        chosen.insert(job_allocs(&sink.snapshot())[0].node_id.clone());
    }
    assert!(chosen.len() > 1, "{chosen:?}");
}

// req: SCH-003 (a system job preempts by default, end to end, plan Q49, Q50)
#[tokio::test]
async fn a_preemption_commits_end_to_end() {
    let low = Job {
        id: "low".into(),
        r#type: "batch".into(),
        priority: 20,
        ..job("batch", 1, 1000)
    };
    let victim = Allocation {
        id: "victim".into(),
        job_id: "low".into(),
        task_group: "g".into(),
        job: Some(Arc::new(low.clone())),
        ..other("victim", "n1", 1000)
    };
    let mut st = store(&["n1"], Some(job("system", 1, 100)), vec![victim]);
    {
        let mut txn = st.txn(11).unwrap();
        txn.upsert_job(low);
        txn.commit();
    }
    let sink = Sink::new(st, Mode::Apply);
    let e = Evaluation {
        r#type: "system".into(),
        ..eval("pending")
    };
    run_eval(&sink, e).await.unwrap();
    let s = sink.snapshot();
    let placed = job_allocs(&s);
    let [a] = placed.as_slice() else {
        panic!("{placed:?}")
    };
    assert_eq!(a.preempted_allocations, Some(vec!["victim".to_string()]));
    let v = s.alloc("victim").unwrap();
    assert_eq!(v.desired_status, "evict");
    assert_eq!(v.preempted_by_allocation, a.id);
    let evals: Vec<_> = s
        .evals_by_job("default", "low")
        .filter(|e| e.triggered_by == "preemption" && e.status == "pending")
        .collect();
    assert_eq!(evals.len(), 1);
    assert_eq!(evals[0].r#type, "batch");
    assert_eq!(evals[0].priority, 20);
}

/// `st` with the scheduler configuration `cfg` written at index 11.
fn with_config(mut st: StateStore, cfg: ronin_structs::SchedulerConfiguration) -> StateStore {
    let mut txn = st.txn(11).unwrap();
    txn.set_scheduler_config(cfg);
    txn.commit();
    st
}

// req: SCH-003, API-009 (the worker schedules with the stored algorithm:
// binpack fills the busy node, spread takes the empty one; jobs HTTP API
// plan Q96)
#[tokio::test]
async fn the_worker_uses_the_stored_algorithm() {
    let mut placed = Vec::new();
    for algorithm in ["binpack", "spread"] {
        let st = store(
            &["n1", "n2"],
            Some(job("service", 1, 100)),
            vec![other("o1", "n1", 300)],
        );
        let st = with_config(
            st,
            ronin_structs::SchedulerConfiguration {
                scheduler_algorithm: algorithm.into(),
                ..ronin_scheduler::select::nomad_defaults()
            },
        );
        let sink = Sink::new(st, Mode::Apply);
        run_eval(&sink, eval("pending")).await.unwrap();
        placed.push(job_allocs(&sink.snapshot())[0].node_id.clone());
    }
    assert_eq!(placed, ["n1", "n2"]);
}

// req: SCH-003, API-009 (the worker preempts as the stored configuration
// allows: a service job evicts a lower one only with service preemption
// on; jobs HTTP API plan Q96)
#[tokio::test]
async fn the_worker_uses_the_stored_preemption() {
    let mut evicted = Vec::new();
    for service in [false, true] {
        // A victim must belong to a job well below the placing one's.
        let low = Allocation {
            job: Some(Arc::new(Job {
                priority: 10,
                ..job("batch", 1, 1000)
            })),
            ..other("o1", "n1", 1000)
        };
        let st = store(&["n1"], Some(job("service", 1, 500)), vec![low]);
        let mut cfg = ronin_scheduler::select::nomad_defaults();
        cfg.preemption_config.service_scheduler_enabled = service;
        let st = with_config(st, cfg);
        let sink = Sink::new(st, Mode::Apply);
        run_eval(&sink, eval("pending")).await.unwrap();
        let o1 = sink.snapshot().alloc("o1").unwrap().clone();
        evicted.push(o1.desired_status == "evict");
    }
    assert_eq!(evicted, [false, true]);
}

#[path = "support/stack.rs"]
mod stack;

/// A sink that answers its first plan in its own way, and passes the rest
/// on to the leader.
struct FirstPlan {
    inner: Arc<dyn PlanSink>,
    reader: Mutex<Option<ronin_state::StateReader>>,
    /// The first answer: a refresh at the latest index, else a failure.
    refresh: bool,
    plans: Mutex<usize>,
}

impl fmt::Debug for FirstPlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("FirstPlan")
    }
}

impl PlanSink for FirstPlan {
    fn submit(&self, plan: PlanRequest) -> BoxFuture<'_, Result<(PlanResult, u64), ProcessError>> {
        let first = {
            let mut n = self.plans.lock().unwrap();
            *n += 1;
            *n == 1
        };
        if !first {
            return self.inner.submit(plan);
        }
        let answer = if self.refresh {
            let index = self
                .reader
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .snapshot()
                .index();
            let result = PlanResult {
                committed: PlanRequest::default(),
                rejected: vec![("n1".into(), "cpu".into())],
                refresh_index: Some(index),
                derived: false,
                away: false,
                checked: false,
            };
            Ok((result, index))
        } else {
            Err(ProcessError("lost".into()))
        };
        Box::pin(std::future::ready(answer))
    }

    fn write_evals<'a>(
        &'a self,
        token: &'a str,
        writes: EvalWrites,
    ) -> BoxFuture<'a, Result<u64, ProcessError>> {
        self.inner.write_evals(token, writes)
    }
}

/// The stack with a [`FirstPlan`] sink.
async fn first_plan(refresh: bool) -> (stack::Stack, Arc<FirstPlan>) {
    let mut sink = None;
    let s = stack::start(|inner| {
        let wrapped = Arc::new(FirstPlan {
            inner,
            reader: Mutex::new(None),
            refresh,
            plans: Mutex::new(0),
        });
        sink = Some(Arc::clone(&wrapped));
        wrapped
    })
    .await;
    let sink = sink.unwrap();
    *sink.reader.lock().unwrap() = Some(s.log_reader());
    (s, sink)
}

// req: SCH-001 (a plan refreshed and rerun keeps the run's one blocked
// evaluation; Q117)
#[tokio::test]
async fn a_refreshed_plan_keeps_one_blocked_eval() {
    let (s, sink) = first_plan(true).await;
    s.register("e-reg").await;
    stack::until("complete", || {
        s.state()
            .eval("e-reg")
            .is_some_and(|e| e.status == "complete")
    })
    .await;
    assert_eq!(*sink.plans.lock().unwrap(), 2, "refreshed, then committed");
    let state = s.state();
    let mine: Vec<_> = state
        .evals()
        .filter(|e| e.previous_eval == "e-reg")
        .collect();
    assert_eq!(mine.len(), 1, "{mine:#?}");
    assert_eq!(state.eval("e-reg").unwrap().blocked_eval, mine[0].id);
    s.stop().await;
}

// req: SCH-001 (a run given up after its blocked write is redelivered:
// one blocked evaluation of the job stays live, the other is cancelled
// by the duplicate rule; Q117)
#[tokio::test]
async fn a_redelivered_eval_leaves_one_blocked_eval_live() {
    let (s, sink) = first_plan(false).await;
    s.register("e-reg").await;
    s.settle().await;
    assert_eq!(*sink.plans.lock().unwrap(), 2, "failed, then committed");
    let state = s.state();
    let e = state.eval("e-reg").unwrap();
    assert_eq!(e.status, "complete");
    let mine: Vec<_> = state
        .evals()
        .filter(|b| b.previous_eval == "e-reg")
        .collect();
    assert_eq!(mine.len(), 2, "one per run: {mine:#?}");
    let given_up = mine.iter().find(|b| b.id != e.blocked_eval).unwrap();
    assert_eq!(given_up.status, "canceled");
    let live = s.evals_with("blocked");
    assert_eq!(live.len(), 1, "{live:#?}");
    let tracked = s
        .handle
        .read(|l| l.blocked().get("default", "cf").map(|b| b.id.clone()));
    assert_eq!(tracked.as_deref(), Some(live[0].id.as_str()));
    s.stop().await;
}

// req: SCH-001 (a rerun that places everything cancels the blocked
// evaluation an earlier attempt wrote, with the completion; Q117)
#[tokio::test]
async fn a_rerun_that_places_everything_cancels_its_blocked_eval() {
    let sink = Sink::new(
        store(&["n1"], Some(job("service", 2, 600)), vec![]),
        Mode::Ahead,
    );
    let clock = FakeClock::default();
    let p = processor(&sink, &clock);
    let snapshot = sink.snapshot();
    let task = tokio::spawn(async move { p.process(delivery(eval("pending")), snapshot).await });
    settle_until("waiting", || clock.pending_sleepers() == 1).await;
    clock.advance(Duration::from_secs(1));
    {
        let mut st = sink.store.lock().unwrap();
        let i = Sink::next_index(&st);
        let mut txn = st.txn(i).unwrap();
        txn.upsert_node(node("n2"));
        txn.commit();
    }
    task.await.unwrap().unwrap();
    let writes = sink.writes.lock().unwrap().clone();
    let [first, last] = writes.as_slice() else {
        panic!("{writes:#?}")
    };
    // The blocked evaluation alone, then the completion, which no longer
    // points to it and cancels it.
    assert_eq!(first.update, None);
    let [blocked] = first.create.as_slice() else {
        panic!("{first:#?}")
    };
    assert_eq!(blocked.status, "blocked");
    let done = last.update.as_ref().unwrap();
    assert_eq!(
        (done.status.as_str(), done.blocked_eval.as_str()),
        ("complete", "")
    );
    let [canceled] = last.create.as_slice() else {
        panic!("{last:#?}")
    };
    assert_eq!(
        (canceled.id.as_str(), canceled.status.as_str()),
        (blocked.id.as_str(), "canceled")
    );
    assert_eq!(
        (blocked.modify_time, canceled.modify_time),
        (NOW, NOW + SECOND)
    );
    assert_eq!(job_allocs(&sink.snapshot()).len(), 2);
}

/// A sink that loses its first plan, after a node of the pool `empty`
/// joins: the redelivered run places everything.
struct LoseFirstAddNode {
    inner: Arc<dyn PlanSink>,
    log: Mutex<Option<Arc<ronin_server::log::LocalLog>>>,
    plans: Mutex<usize>,
}

impl fmt::Debug for LoseFirstAddNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LoseFirstAddNode")
    }
}

impl PlanSink for LoseFirstAddNode {
    fn submit(&self, plan: PlanRequest) -> BoxFuture<'_, Result<(PlanResult, u64), ProcessError>> {
        let first = {
            let mut n = self.plans.lock().unwrap();
            *n += 1;
            *n == 1
        };
        if !first {
            return self.inner.submit(plan);
        }
        let log = self.log.lock().unwrap().clone().unwrap();
        Box::pin(async move {
            use ronin_server::log::Log;
            let n = Node {
                node_pool: "empty".into(),
                drivers: Some(IndexMap::from([(
                    "raw_exec".to_string(),
                    Some(DriverInfo {
                        detected: true,
                        healthy: true,
                        ..Default::default()
                    }),
                )])),
                ..node("n1")
            };
            log.write(ronin_server::commit::Write::UpsertNode(Box::new(n)))
                .await
                .unwrap();
            Err(ProcessError("lost".into()))
        })
    }

    fn write_evals<'a>(
        &'a self,
        token: &'a str,
        writes: EvalWrites,
    ) -> BoxFuture<'a, Result<u64, ProcessError>> {
        self.inner.write_evals(token, writes)
    }
}

// req: SCH-001 (a run given up after its blocked write, whose redelivered
// run places everything, leaves no live blocked evaluation: the
// completion's write cancels it; Q117)
#[tokio::test]
async fn a_redelivered_run_that_places_everything_leaves_no_blocked_eval() {
    let mut sink = None;
    let s = stack::start(|inner| {
        let wrapped = Arc::new(LoseFirstAddNode {
            inner,
            log: Mutex::new(None),
            plans: Mutex::new(0),
        });
        sink = Some(Arc::clone(&wrapped));
        wrapped
    })
    .await;
    let sink = sink.unwrap();
    *sink.log.lock().unwrap() = Some(Arc::clone(&s.log));
    s.register("e-reg").await;
    s.settle().await;
    assert_eq!(*sink.plans.lock().unwrap(), 2, "lost, then committed");
    let state = s.state();
    let e = state.eval("e-reg").unwrap();
    assert_eq!(
        (e.status.as_str(), e.blocked_eval.as_str()),
        ("complete", "")
    );
    assert_eq!(state.allocs_by_job("default", "cf").count(), 1);
    let mine: Vec<_> = state
        .evals()
        .filter(|b| b.previous_eval == "e-reg")
        .collect();
    let [given_up] = mine.as_slice() else {
        panic!("{mine:#?}")
    };
    assert_eq!(
        (
            given_up.status.as_str(),
            given_up.status_description.as_str(),
            given_up.modify_index
        ),
        (
            "canceled",
            "evaluation \"e-reg\" successful",
            e.modify_index
        ),
        "canceled in the completion's write"
    );
    assert!(s.evals_with("blocked").is_empty());
    let blocked = s.handle.read(|l| l.blocked().stats());
    assert_eq!((blocked.total_blocked, blocked.total_duplicates), (0, 0));
    s.stop().await;
}

/// Runs `e1` with the real scheduler, leader and log. What `between` makes of the first
/// plan is written after the leader has let the plan through and before the plan is.
/// The state at the end, and how many nodes each plan was refused by as it was applied.
async fn raced(
    store: StateStore,
    between: impl FnOnce(&PlanResult) -> Write,
) -> (Snapshot, Vec<usize>) {
    let clock: Arc<dyn Clock> = Arc::new(FakeClock::default());
    let ids: Arc<dyn IdGen> = Arc::new(SeqIdGen::default());
    let rng = Arc::new(SeededRng::new(1));
    let env = Env::new(Arc::clone(&clock), rng.clone(), Arc::clone(&ids));
    let leader = Leader::new(LeaderConfig::default(), &env);
    let handle = LeaderHandle::new(leader, Arc::clone(&clock));
    let log = LocalLog::new(store, handle.clone(), Arc::clone(&clock), Arc::clone(&ids));
    handle.with(|l| l.establish(&log.reader().snapshot()));
    let e1 = handle.dequeue(&["service"], Duration::ZERO).await.unwrap();
    let sink = Arc::new(handle.clone());
    let region = "global".to_owned();
    let p = SchedulerProcessor::new(sink, log.reader(), Arc::clone(&ids), clock, rng, region);
    let mut between = Some(between);
    let mut refused = Vec::new();
    let writer = async {
        loop {
            handle.with(|l| l.apply_plans(&log.reader().snapshot()));
            for write in writes_of(handle.with(Leader::take_outbox), &*ids) {
                let plan = match &write {
                    Write::Plan(_, plan) | Write::PlanJobOnce(_, plan) => Some(plan.clone()),
                    _ => None,
                };
                if let Some(plan) = &plan {
                    assert!(plan.rejected.is_empty(), "the leader lets it through");
                    if let Some(between) = between.take() {
                        log.write(between(plan)).await.unwrap();
                    }
                }
                let (_, applied) = log.write(write).await.unwrap();
                refused.extend(plan.map(|_| applied.refused.len()));
            }
            tokio::task::yield_now().await;
        }
    };
    tokio::select! {
        done = p.process(e1, log.reader().snapshot()) => done.unwrap(),
        () = writer => {}
    }
    (log.reader().snapshot(), refused)
}

// req: STS-4, RFT-002 (what changes between the leader's check and the apply is seen by
// the second check only: the worker hears of it and plans again)
#[tokio::test]
async fn only_the_second_check_refuses_a_plan() {
    let fresh = || store(&["n1", "n2"], Some(job("service", 1, 100)), vec![]);
    let closes = |plan: &PlanResult| {
        let target = plan.committed.upsert.keys().next().unwrap();
        Write::UpsertNode(Box::new(Node {
            scheduling_eligibility: "ineligible".into(),
            ..node(target)
        }))
    };
    let (s, refused) = raced(fresh(), closes).await;
    assert_eq!(refused, [1, 0]);
    let placed = job_allocs(&s);
    assert_eq!(placed.len(), 1);
    let on = s.node(&placed[0].node_id).unwrap();
    assert_eq!(on.scheduling_eligibility, "eligible");
    assert_eq!(s.eval("e1").unwrap().status, "complete");

    // The job is stopped.
    let stops = |_: &PlanResult| Write::Deregister {
        namespace: "default".into(),
        job_id: "web".into(),
        purge: false,
        eval_id: "e2".into(),
    };
    let (s, refused) = raced(fresh(), stops).await;
    assert_eq!(refused, [1]);
    assert!(job_allocs(&s).is_empty());
    assert_eq!(s.eval("e1").unwrap().status, "complete");
}

// req: STS-4, SCH-001 (a batch allocation that ends between the leader's check and the
// apply of its update stays done: no second run)
#[tokio::test]
async fn one_that_ends_before_its_update_is_applied_stays_done() {
    let (old, mut new) = (job("batch", 1, 100), job("batch", 1, 200));
    new.version = 1;
    let first = Allocation {
        job_id: "web".into(),
        name: "web.g[0]".into(),
        task_group: "g".into(),
        job: Some(Arc::new(old)),
        ..other("a0", "n1", 100)
    };
    let ends = |plan: &PlanResult| {
        assert_eq!(plan.committed.stop["n1"][0].id, "a0");
        Write::ClientUpdates {
            node_id: "n1".into(),
            updates: vec![ClientUpdate {
                id: "a0".into(),
                client_status: "complete".into(),
                ..ClientUpdate::default()
            }],
            seed: "seed".into(),
            derived: true,
            progress: true,
            away: true,
        }
    };
    let store = store(&["n1", "n2"], Some(new), vec![first]);
    let (s, refused) = raced(store, ends).await;
    assert_eq!(refused, [0]);
    let all = job_allocs(&s);
    assert_eq!(all.len(), 1);
    let (desired, client) = (&all[0].desired_status, &all[0].client_status);
    assert_eq!((&**desired, &**client), ("run", "complete"));
}
