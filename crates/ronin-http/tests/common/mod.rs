//! The state of a recorded scenario at one of its reads, built from the
//! recorded objects themselves (jobs HTTP API plan, Tasks 6 and 9), and
//! the comparison of a response with its recording.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    dead_code
)] // test-only

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::body::Body;
use axum::http::Request;
use axum::response::Response;
use http_body_util::BodyExt;
use kiyome_testkit::{FakeClock, SeededRng};
use ronin_http::{Api, router};
use ronin_state::{StateStore, Txn};
use ronin_structs::{Allocation, Deployment, Evaluation, Job, JobSummary, Node};
use serde_json::{Value, json};
use tower::ServiceExt;

/// Keys whose `<time>` is a Go `time.Time` (an RFC 3339 string); every
/// other `<time>` is Unix nanoseconds.
const TIME_STRINGS: &[&str] = &[
    "StartedAt",
    "FinishedAt",
    "LastRestart",
    "RequireProgressBy",
    "Timestamp",
    "UpdateTime",
];
/// What a `time.Time` placeholder becomes: not Go's zero time, which
/// encodes as `null`.
pub const SOME_TIME: &str = "2026-01-01T00:00:00Z";
/// What an `<addr>` becomes: the recorded node's HTTP address, whose host
/// its list stub shows (`nodes.toml`, `list`).
pub const SOME_ADDR: &str = "10.89.5.2:4646";
/// What any other `<time>` becomes: the same time in Unix nanoseconds, not
/// 0, which a field left out when zero would drop.
pub const SOME_TIME_NANOS: i64 = 1_767_225_600_000_000_000;

/// The recording of `scenario`.
pub fn recording(scenario: &str) -> Value {
    let path = format!(
        "{}/../../fixtures/api/recorded/{scenario}.json",
        env!("CARGO_MANIFEST_DIR")
    );
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

/// The recorded response of `step` in `scenario`.
pub fn recorded(scenario: &str, step: &str) -> Value {
    recording(scenario)["steps"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == step)
        .unwrap_or_else(|| panic!("no step {scenario}/{step}"))["response"]
        .clone()
}

/// The number of an `<index:N>` placeholder.
pub fn index_of(placeholder: &str) -> u64 {
    placeholder
        .strip_prefix("<index:")
        .and_then(|s| s.strip_suffix('>'))
        .unwrap()
        .parse()
        .unwrap()
}

/// `v` with its placeholders replaced: `<index:N>` by N, `<uuid:N>` by a
/// fixed UUID, `<time>` by [`SOME_TIME_NANOS`] or [`SOME_TIME`], `<addr>` by
/// [`SOME_ADDR`], a `<volatile>` `AllocationTime` by 0 and `TaskStates` by
/// null.
pub fn concrete(v: &Value) -> Value {
    fn walk(v: &Value, key: &str) -> Value {
        match v {
            Value::Object(m) => {
                Value::Object(m.iter().map(|(k, x)| (k.clone(), walk(x, k))).collect())
            }
            Value::Array(a) => Value::Array(a.iter().map(|x| walk(x, key)).collect()),
            Value::String(s) if s == "<time>" => {
                if TIME_STRINGS.contains(&key) {
                    json!(SOME_TIME)
                } else {
                    json!(SOME_TIME_NANOS)
                }
            }
            // An address: the recorded node's, whose stub shows its host.
            Value::String(s) if s == "<addr>" => json!(SOME_ADDR),
            // Scheduler timings the recording leaves out.
            // (a duration; the volatile strings stay as they are).
            Value::String(s) if s == "<volatile>" && key == "AllocationTime" => json!(0),
            // A node pool's hash the recording leaves out: none.
            Value::String(s) if s == "<volatile>" && key == "Hash" => Value::Null,
            // Task states the recording leaves out: none.
            Value::String(s) if s == "<volatile>" && key == "TaskStates" => Value::Null,
            Value::String(s) if s.starts_with("<index:") => json!(index_of(s)),
            Value::String(s) if s.starts_with("<uuid:") => {
                let n: u64 = s[6..s.len() - 1].parse().unwrap();
                // Distinct from the first character on, so ID prefixes tell
                // objects apart.
                json!(format!("{n:08x}-0000-0000-0000-000000000000"))
            }
            other => other.clone(),
        }
    }
    walk(v, "")
}

fn decode<T: serde::de::DeserializeOwned>(v: &Value) -> T {
    serde_json::from_value(v.clone()).unwrap()
}

/// A write into a transaction.
type Write = Box<dyn FnOnce(&mut Txn<'_>)>;

/// The state of a scenario, from recorded objects, each committed at its
/// own `ModifyIndex`, so each table's index is the recorded one.
pub struct Recorded {
    scenario: String,
    writes: BTreeMap<u64, Vec<Write>>,
}

impl Recorded {
    /// No objects yet, from the recording of `scenario`.
    pub fn new(scenario: &str) -> Self {
        Self {
            scenario: scenario.to_owned(),
            writes: BTreeMap::new(),
        }
    }

    /// The object at `pointer` in the body of `step`, placeholders replaced.
    pub fn object(&self, step: &str, pointer: &str) -> Value {
        let body = concrete(&recorded(&self.scenario, step)["body"]);
        body.pointer(pointer)
            .unwrap_or_else(|| panic!("no {pointer} in {step}"))
            .clone()
    }

    fn at(mut self, index: u64, write: Write) -> Self {
        self.writes.entry(index).or_default().push(write);
        self
    }

    /// The job at `pointer` in `step`.
    pub fn job(self, step: &str, pointer: &str) -> Self {
        let job: Job = decode(&self.object(step, pointer));
        self.at(job.modify_index, Box::new(move |t| t.upsert_job(job)))
    }

    /// The job version at `pointer` in `step`.
    pub fn version(self, step: &str, pointer: &str) -> Self {
        let job: Job = decode(&self.object(step, pointer));
        self.at(
            job.modify_index,
            Box::new(move |t| t.upsert_job_version(job)),
        )
    }

    /// The job summary at `pointer` in `step`.
    pub fn summary(self, step: &str, pointer: &str) -> Self {
        let summary: JobSummary = decode(&self.object(step, pointer));
        self.at(
            summary.modify_index,
            Box::new(move |t| t.upsert_job_summary(summary)),
        )
    }

    /// The evaluation at `pointer` in `step`.
    pub fn eval(self, step: &str, pointer: &str) -> Self {
        let eval: Evaluation = decode(&self.object(step, pointer));
        self.at(eval.modify_index, Box::new(move |t| t.upsert_eval(eval)))
    }

    /// The node pool at `pointer` in `step` (its hash left out).
    pub fn node_pool(self, step: &str, pointer: &str) -> Self {
        let pool: ronin_structs::NodePool = decode(&self.object(step, pointer));
        self.at(
            pool.modify_index,
            Box::new(move |t| t.upsert_node_pool(pool)),
        )
    }

    /// The deployment at `pointer` in `step`.
    pub fn deployment(self, step: &str, pointer: &str) -> Self {
        let d: Deployment = decode(&self.object(step, pointer));
        self.at(d.modify_index, Box::new(move |t| t.upsert_deployment(d)))
    }

    /// The node at `pointer` in `step`.
    pub fn node(self, step: &str, pointer: &str) -> Self {
        let node: Node = decode(&self.object(step, pointer));
        self.at(node.modify_index, Box::new(move |t| t.upsert_node(node)))
    }

    /// The node at `pointer` in `step`, committed at `index` instead of its
    /// own `ModifyIndex` (for a table index the recording shows without
    /// the write that set it).
    pub fn node_at(self, step: &str, pointer: &str, index: u64) -> Self {
        let node: Node = decode(&self.object(step, pointer));
        self.at(index, Box::new(move |t| t.upsert_node(node)))
    }

    /// The allocations table at `index`, with no allocation in it.
    pub fn allocs_table_at(self, index: u64) -> Self {
        self.at(
            index,
            Box::new(|t| {
                t.upsert_alloc(Allocation {
                    id: "placeholder".into(),
                    ..Default::default()
                });
                t.delete_alloc("placeholder");
            }),
        )
    }

    /// A ready node named as the allocation (or stub) at `pointer` in
    /// `step` says, at index 1.
    pub fn node_of_alloc(self, step: &str, pointer: &str) -> Self {
        let a = self.object(step, pointer);
        let node = Node {
            id: a["NodeID"].as_str().unwrap().into(),
            name: a["NodeName"].as_str().unwrap().into(),
            status: "ready".into(),
            ..Default::default()
        };
        self.at(1, Box::new(move |t| t.upsert_node(node)))
    }

    /// The allocation (or stub) at `pointer` in `step`, with `job` as its
    /// job when it carries none.
    pub fn alloc_with_job(self, step: &str, pointer: &str, job: Option<Job>) -> Self {
        let mut alloc: Allocation = decode(&self.object(step, pointer));
        if alloc.job.is_none() {
            alloc.job = job.map(Arc::new);
        }
        self.at(alloc.modify_index, Box::new(move |t| t.upsert_alloc(alloc)))
    }

    /// The allocation at `pointer` in `step`.
    pub fn alloc(self, step: &str, pointer: &str) -> Self {
        self.alloc_with_job(step, pointer, None)
    }

    /// The allocation (or stub) at `pointer` in `step`, placed by the
    /// deployment `deployment_id` (a stub does not say which), with `job`
    /// as its job.
    pub fn alloc_in_deployment(
        self,
        step: &str,
        pointer: &str,
        deployment_id: &str,
        job: Job,
    ) -> Self {
        let mut alloc: Allocation = decode(&self.object(step, pointer));
        deployment_id.clone_into(&mut alloc.deployment_id);
        alloc.job = Some(Arc::new(job));
        self.at(alloc.modify_index, Box::new(move |t| t.upsert_alloc(alloc)))
    }

    /// The state, and an [`Api`] over it.
    pub fn build(self) -> (Api, StateStore) {
        let mut store = StateStore::new();
        for (index, list) in self.writes {
            let mut txn = store.txn(index).unwrap();
            for write in list {
                write(&mut txn);
            }
            txn.commit();
        }
        (api(&store), store)
    }
}

/// The state of the `jobs` scenario at its reads.
pub fn recorded_state() -> (Api, StateStore) {
    let r = Recorded::new("jobs");
    let job: Job = decode(&r.object("read", ""));
    r.job("read", "")
        .version("versions", "/Versions/0")
        .summary("summary", "")
        .eval("evaluations", "/0")
        .deployment("deployment", "")
        .node_of_alloc("allocations-running", "/0")
        .alloc_with_job("allocations-running", "/0", Some(job))
        .build()
}

/// A log over a store the test writes itself: it reads, and refuses
/// writes.
#[derive(Debug)]
pub struct ReadOnly(pub ronin_state::StateReader);

impl ronin_server::log::Log for ReadOnly {
    fn write(
        &self,
        _: ronin_server::commit::Write,
    ) -> ronin_server::worker::BoxFuture<
        '_,
        Result<(u64, ronin_server::commit::Applied), ronin_server::log::LogError>,
    > {
        Box::pin(async { Err(ronin_server::log::LogError::Halted("read-only".into())) })
    }

    fn reader(&self) -> ronin_state::StateReader {
        self.0.clone()
    }
}

/// A log whose writes wait for a permit of the semaphore, as writes wait
/// for a majority, and then go to the local log.
#[derive(Debug)]
struct Held(
    Arc<ronin_server::log::LocalLog>,
    Arc<tokio::sync::Semaphore>,
);

impl ronin_server::log::Log for Held {
    fn write(
        &self,
        write: ronin_server::commit::Write,
    ) -> ronin_server::worker::BoxFuture<
        '_,
        Result<(u64, ronin_server::commit::Applied), ronin_server::log::LogError>,
    > {
        Box::pin(async {
            let _open = self.1.acquire().await.unwrap();
            self.0.write(write).await
        })
    }

    fn reader(&self) -> ronin_state::StateReader {
        self.0.reader()
    }
}

/// Holds the writes of `api`, which go to `log`, until the semaphore gets a
/// permit.
pub fn hold(api: &mut Api, log: &Arc<ronin_server::log::LocalLog>) -> Arc<tokio::sync::Semaphore> {
    let open = Arc::new(tokio::sync::Semaphore::new(0));
    api.log = Arc::new(Held(Arc::clone(log), Arc::clone(&open)));
    open
}

/// A cluster led by this server, which lost its majority.
#[derive(Debug)]
pub struct NoMajority;

impl ronin_http::ClusterStatus for NoMajority {
    fn leader(&self) -> String {
        SOME_ADDR.into()
    }

    fn peers(&self) -> Vec<String> {
        Vec::new()
    }

    fn servers(&self) -> Vec<ronin_http::RaftServer> {
        Vec::new()
    }

    fn majority_lost(&self) -> ronin_server::worker::BoxFuture<'_, ()> {
        Box::pin(std::future::ready(()))
    }
}

/// `answer`, which must come within 5 s.
pub async fn soon<T>(answer: impl Future<Output = T>) -> T {
    tokio::time::timeout(std::time::Duration::from_secs(5), answer)
        .await
        .expect("within 5 s")
}

/// Waits up to 5 s until `log`'s state satisfies `ok`, then a little longer
/// for writes that should not come; the state.
pub async fn state_once(
    log: &ronin_server::log::LocalLog,
    ok: impl Fn(&ronin_state::State) -> bool,
) -> ronin_state::Snapshot {
    use ronin_server::log::Log as _;
    let wait = std::time::Duration::from_millis(10);
    soon(async {
        while !ok(&log.reader().snapshot()) {
            tokio::time::sleep(wait).await;
        }
    })
    .await;
    tokio::time::sleep(5 * wait).await;
    log.reader().snapshot()
}

/// An [`Api`] over a fresh store that it writes through a local log (its
/// leader does not lead, so commits go nowhere else).
pub fn writable_api() -> (Api, Arc<ronin_server::log::LocalLog>) {
    let (api, log, _) = writable_api_with_clock();
    (api, log)
}

/// As [`writable_api`], with its clock.
pub fn writable_api_with_clock() -> (Api, Arc<ronin_server::log::LocalLog>, Arc<FakeClock>) {
    writable_over(StateStore::new(), ronin_fsm::Limits::DEFAULT)
}

/// As [`writable_api`], over a store holding the built-in node pools, as a
/// dev agent starts.
#[allow(dead_code, reason = "not every test file writes node pools")]
pub fn writable_api_with_pools() -> (Api, Arc<ronin_server::log::LocalLog>) {
    let mut store = StateStore::new();
    ronin_server::node_pools::bootstrap(&mut store);
    let (api, log, _) = writable_over(store, ronin_fsm::Limits::DEFAULT);
    (api, log)
}

/// As [`writable_api_with_pools`], its log reading restored archives
/// within `limits`.
pub fn writable_api_with_limits(
    limits: ronin_fsm::Limits,
) -> (Api, Arc<ronin_server::log::LocalLog>) {
    let mut store = StateStore::new();
    ronin_server::node_pools::bootstrap(&mut store);
    let (api, log, _) = writable_over(store, limits);
    (api, log)
}

/// A writable API over `store`, with its clock.
fn writable_over(
    store: StateStore,
    limits: ronin_fsm::Limits,
) -> (Api, Arc<ronin_server::log::LocalLog>, Arc<FakeClock>) {
    let clock = Arc::new(FakeClock::new(
        jiff::Timestamp::from_second(1_767_225_600).unwrap(),
    ));
    let ids = Arc::new(kiyome_testkit::SeqIdGen::default());
    let env = kiyome_core::Env::new(clock.clone(), Arc::new(SeededRng::new(1)), ids.clone());
    let handle = ronin_server::LeaderHandle::new(
        ronin_server::Leader::new(ronin_server::LeaderConfig::default(), &env),
        clock.clone(),
    );
    let log = Arc::new(
        ronin_server::log::LocalLog::new(store, handle, clock.clone(), ids.clone())
            .with_restore_limits(limits),
    );
    let api = Api {
        log: log.clone(),
        clock: clock.clone(),
        ids,
        ..api(&StateStore::new())
    };
    (api, log, clock)
}

/// As [`writable_api_with_clock`], with the API's leader handle set and
/// leadership established (forced periodic launches need it).
pub fn leading_api() -> (Api, Arc<ronin_server::log::LocalLog>, Arc<FakeClock>) {
    leading_over(StateStore::new())
}

/// [`leading_api`] over `store`.
pub fn leading_over(store: StateStore) -> (Api, Arc<ronin_server::log::LocalLog>, Arc<FakeClock>) {
    let clock = Arc::new(FakeClock::new(
        jiff::Timestamp::from_second(1_767_225_600).unwrap(),
    ));
    let ids = Arc::new(kiyome_testkit::SeqIdGen::default());
    let env = kiyome_core::Env::new(clock.clone(), Arc::new(SeededRng::new(1)), ids.clone());
    let handle = ronin_server::LeaderHandle::new(
        ronin_server::Leader::new(ronin_server::LeaderConfig::default(), &env),
        clock.clone(),
    );
    let log = Arc::new(ronin_server::log::LocalLog::new(
        store,
        handle.clone(),
        clock.clone(),
        ids.clone(),
    ));
    let state = ronin_server::log::Log::reader(log.as_ref()).snapshot();
    handle.with(|l| l.establish(&state));
    let api = Api {
        log: log.clone(),
        clock: clock.clone(),
        ids,
        leader: Some(handle),
        agent: std::sync::Arc::default(),
        ..api(&StateStore::new())
    };
    (api, log, clock)
}

/// An [`Api`] over `store`.
pub fn api(store: &StateStore) -> Api {
    Api {
        log: Arc::new(ReadOnly(store.reader())),
        region: "global".into(),
        clock: Arc::new(FakeClock::new(jiff::Timestamp::UNIX_EPOCH)),
        rng: Arc::new(SeededRng::new(1)),
        ids: Arc::new(kiyome_testkit::SeqIdGen::default()),
        cluster: Arc::new(ronin_http::StaticCluster {
            leader: SOME_ADDR.into(),
            peers: vec![SOME_ADDR.into()],
            ..Default::default()
        }),
        leader: None,
        agent: std::sync::Arc::default(),
        schedulers: Arc::new(ronin_http::NoSchedulers),
        membership: Arc::new(ronin_http::SelfOnly::new(
            &ronin_http::AgentInfo::default(),
            "global",
        )),
        forwarder: None,
        control: None,
        job_max_count: ronin_http::JOB_MAX_COUNT,
        dispatching: ronin_http::Dispatching::default(),
        answers: ronin_http::answers::Answers::default(),
    }
}

/// `GET uri` against `api`.
pub async fn get(api: Api, uri: &str) -> Response {
    router(api)
        .oneshot(Request::get(uri).body(Body::empty()).unwrap())
        .await
        .unwrap()
}

/// The raw body of `r`.
pub async fn bytes(r: Response) -> Vec<u8> {
    r.into_body().collect().await.unwrap().to_bytes().to_vec()
}

/// The body of `r`.
pub async fn text(r: Response) -> String {
    String::from_utf8(r.into_body().collect().await.unwrap().to_bytes().to_vec()).unwrap()
}

/// Asserts that `r` answers as `step` of `scenario`: status, the headers
/// (the index as the recorded placeholder's number), and the body with the
/// placeholders replaced (or the text of an error).
pub async fn matches_recording(r: Response, scenario: &str, step: &str) {
    matches_recording_except(r, scenario, step, |_| {}).await;
}

/// As [`matches_recording`], with `except` applied to both bodies first
/// (for named, known deviations).
pub async fn matches_recording_except(
    r: Response,
    scenario: &str,
    step: &str,
    except: impl Fn(&mut Value),
) {
    let want = recorded(scenario, step);
    assert_eq!(
        u64::from(r.status().as_u16()),
        want["status"].as_u64().unwrap(),
        "{step}: status"
    );
    let headers = want["headers"].as_object().unwrap();
    for name in ["content-type", "x-nomad-index", "x-nomad-knownleader"] {
        let got = r
            .headers()
            .get(name)
            .map(|v| v.to_str().unwrap().to_owned());
        let expected = headers.get(name).map(|v| {
            let v = v.as_str().unwrap();
            if name == "x-nomad-index" {
                index_of(v).to_string()
            } else {
                v.to_owned()
            }
        });
        assert_eq!(got, expected, "{step}: header {name}");
    }
    let body = text(r).await;
    if let Some(error) = want["body"].get("text") {
        assert_eq!(body, error.as_str().unwrap(), "{step}: text");
    } else {
        let mut got: Value = serde_json::from_str(&body).unwrap();
        let mut expected = concrete(&want["body"]);
        except(&mut got);
        except(&mut expected);
        assert_eq!(got, expected, "{step}: body");
    }
}

/// `method uri` with the JSON `body` against `api`.
pub async fn send(api: Api, method: &str, uri: &str, body: &Value) -> Response {
    router(api)
        .oneshot(
            Request::builder()
                .method(method)
                .uri(uri)
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap()
}

/// `method uri` against `api` with the raw `body`.
pub async fn send_raw(api: Api, method: &str, uri: &str, body: &[u8]) -> Response {
    router(api)
        .oneshot(
            Request::builder()
                .method(method)
                .uri(uri)
                .body(Body::from(body.to_vec()))
                .unwrap(),
        )
        .await
        .unwrap()
}

/// The JSON body of `r`.
pub async fn json_of(r: Response) -> Value {
    serde_json::from_str(&text(r).await).unwrap()
}

/// Writes `deployment` through `log` as a plan does; the write's index.
#[allow(dead_code, reason = "not every test file seeds deployments")]
pub async fn seed_deployment(
    log: &ronin_server::log::LocalLog,
    deployment: ronin_structs::Deployment,
) -> u64 {
    use ronin_server::log::Log as _;
    let result = ronin_server::applier::PlanResult {
        committed: ronin_server::plan_request::PlanRequest {
            deployment: Some(deployment),
            ..Default::default()
        },
        ..Default::default()
    };
    log.write(ronin_server::commit::Write::Plan(
        ronin_server::applier::PlanQueue::default().ticket(),
        result,
    ))
    .await
    .unwrap()
    .0
}

/// `POST uri` with the raw text `body` against `api`.
#[allow(dead_code, reason = "not every test file posts raw text")]
pub async fn post_raw(api: &Api, uri: &str, body: &str) -> Response {
    router(api.clone())
        .oneshot(
            Request::post(uri)
                .body(Body::from(body.to_owned()))
                .unwrap(),
        )
        .await
        .unwrap()
}

/// What `cargo xtask fixtures record` makes of `recording` under a
/// scenario's `[normalize]` rules (a port of its normaliser): indexes by
/// rank, UUIDs by first sight, addresses, volatile and time keys.
pub fn recorder_normalize(
    recording: &mut Value,
    index_keys: &[&str],
    volatile_keys: &[&str],
    time_keys: &[&str],
) {
    fn index_value(v: &Value) -> Option<u64> {
        match v {
            Value::Number(n) => n.as_u64(),
            Value::String(s) => s.parse().ok(),
            _ => None,
        }
    }
    fn collect(v: &Value, keys: &[&str], out: &mut std::collections::BTreeSet<u64>) {
        match v {
            Value::Object(m) => {
                for (k, x) in m {
                    if keys.contains(&k.as_str())
                        && let Some(n) = index_value(x).filter(|n| *n > 0)
                    {
                        out.insert(n);
                    }
                    collect(x, keys, out);
                }
            }
            Value::Array(a) => a.iter().for_each(|x| collect(x, keys, out)),
            _ => {}
        }
    }
    struct Walk<'a> {
        index_keys: &'a [&'a str],
        volatile_keys: &'a [&'a str],
        time_keys: &'a [&'a str],
        ranks: std::collections::HashMap<u64, usize>,
        uuids: std::collections::HashMap<String, usize>,
        uuid: regex::Regex,
        addr: regex::Regex,
    }
    impl Walk<'_> {
        fn value(&mut self, key: Option<&str>, v: &mut Value) {
            if let Some(key) = key {
                if self.volatile_keys.contains(&key) {
                    *v = Value::String("<volatile>".into());
                    return;
                }
                let set = index_value(v).is_some_and(|n| n > 0)
                    || matches!(v, Value::String(s) if !s.is_empty() && s != "0");
                if self.time_keys.contains(&key) && set {
                    *v = Value::String("<time>".into());
                    return;
                }
                if self.index_keys.contains(&key)
                    && let Some(rank) = index_value(v).and_then(|n| self.ranks.get(&n))
                {
                    *v = Value::String(format!("<index:{rank}>"));
                    return;
                }
            }
            match v {
                Value::String(s) => {
                    let uuids = &mut self.uuids;
                    let out = self.uuid.replace_all(s, |c: &regex::Captures<'_>| {
                        let next = uuids.len() + 1;
                        let n = *uuids.entry(c[0].to_ascii_lowercase()).or_insert(next);
                        format!("<uuid:{n}>")
                    });
                    *s = self.addr.replace_all(&out, "<addr>").into_owned();
                }
                Value::Array(a) => a.iter_mut().for_each(|x| self.value(None, x)),
                Value::Object(m) => {
                    for (k, x) in m.iter_mut() {
                        self.value(Some(k.as_str()), x);
                    }
                }
                _ => {}
            }
        }
    }
    let mut indexes = std::collections::BTreeSet::new();
    collect(recording, index_keys, &mut indexes);
    let mut walk = Walk {
        index_keys,
        volatile_keys,
        time_keys,
        ranks: indexes.into_iter().zip(1..).collect(),
        uuids: std::collections::HashMap::new(),
        uuid: regex::Regex::new(
            r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        )
        .unwrap(),
        addr: regex::Regex::new(r"\b\d{1,3}(?:\.\d{1,3}){3}:\d{1,5}\b").unwrap(),
    };
    walk.value(None, recording);
}

/// The job `id`, of the kind of `more`, over a store whose summary counts
/// `short` children fewer than the most there is room for; one of them has the
/// idempotency token `tok`.
pub fn nearly_full(id: &str, more: &serde_json::Value, short: u64) -> StateStore {
    let mut raw = serde_json::json!({"ID": id, "Name": id, "Type": "batch", "Datacenters": ["*"],
        "TaskGroups": [{"Name": "g", "Tasks": [{"Name": "t", "Driver": "raw_exec"}]}]});
    raw.as_object_mut()
        .unwrap()
        .extend(more.as_object().unwrap().clone());
    let job = ronin_jobspec::canonical::canonicalize(&raw, "global").unwrap();
    let mut store = StateStore::new();
    let empty = store.reader().snapshot();
    let size = ronin_server::dispatch::room_within(&empty, &job, 1, 0)
        .unwrap_err()
        .size;
    let mut txn = store.txn(10).unwrap();
    txn.upsert_job(ronin_structs::Job {
        id: format!("{id}/dispatch-1-early"),
        parent_id: id.into(),
        dispatched: true,
        dispatch_idempotency_token: "tok".into(),
        ..job.clone()
    });
    txn.upsert_job_summary(ronin_structs::JobSummary {
        job_id: id.into(),
        namespace: "default".into(),
        children: Some(Box::new(ronin_structs::JobChildrenSummary {
            running: i64::try_from(ronin_server::dispatch::MAX_CHILDREN / size - short).unwrap(),
            ..Default::default()
        })),
        ..Default::default()
    });
    txn.upsert_job(job);
    txn.commit();
    store
}
