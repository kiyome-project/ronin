//! The dev agent (ARC-1, ARC-3; jobs HTTP API plan Q20–Q22, Task 16).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::sync::Arc;

use ronin::agent::{
    Agent, Ports, plaintext_warning, read_or_create_node_id, retry_join, run_until,
};
use ronin_cli::AgentArgs;
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[path = "../../ronin-server/tests/support/own_process.rs"]
mod own_process;
mod support;

use own_process::stderr_of;
use support::{once_closed, own_ports};

fn rng() -> Arc<dyn kiyome_core::Rng> {
    Arc::new(kiyome_core::SystemRng::with_seed(1))
}

fn dev() -> AgentArgs {
    AgentArgs {
        dev: true,
        ..AgentArgs::default()
    }
}

/// The raw HTTP/1.1 response to `method path` with `body`.
async fn request(addr: std::net::SocketAddr, method: &str, path: &str, body: &str) -> String {
    let mut s = TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).await.unwrap();
    out
}

/// `request` with a binary body; the answer's head and body as text.
async fn request_bytes(
    addr: std::net::SocketAddr,
    method: &str,
    path: &str,
    body: &[u8],
) -> String {
    let mut s = TcpStream::connect(addr).await.unwrap();
    let head = format!(
        "{method} {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    s.write_all(head.as_bytes()).await.unwrap();
    s.write_all(body).await.unwrap();
    let mut out = Vec::new();
    s.read_to_end(&mut out).await.unwrap();
    String::from_utf8_lossy(&out).into_owned()
}

fn body(response: &str) -> &str {
    response.split_once("\r\n\r\n").unwrap().1
}

// req: ARC-1 (a dev agent serves the API)
#[tokio::test]
async fn a_dev_agent_serves_the_api() {
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let (addr, rpc) = (agent.http_addr, agent.rpc_addr());
    assert_eq!(addr.ip().to_string(), "127.0.0.1");
    let leader = request(addr, "GET", "/v1/status/leader", "").await;
    assert_eq!(body(&leader), format!("\"{rpc}\""));
    let peers = request(addr, "GET", "/v1/status/peers", "").await;
    assert_eq!(body(&peers), format!("[\"{rpc}\"]"));
    let jobs = request(addr, "GET", "/v1/jobs", "").await.to_lowercase();
    // A fresh agent: nothing wrote the jobs table (plan Q61).
    assert!(jobs.contains("x-nomad-index: 0\r\n"), "{jobs}");
    // Its first write is the built-in node pools, at index 1 (plan Q71).
    let pools = request(addr, "GET", "/v1/node/pools", "")
        .await
        .to_lowercase();
    assert!(pools.contains("x-nomad-index: 1\r\n"), "{pools}");
    assert!(body(&pools).contains("\"name\":\"all\""), "{pools}");
    assert!(body(&pools).contains("\"name\":\"default\""), "{pools}");
    // And the `default` namespace, in the same write (plan Q79).
    let namespaces = request(addr, "GET", "/v1/namespaces", "")
        .await
        .to_lowercase();
    assert!(namespaces.contains("x-nomad-index: 1\r\n"), "{namespaces}");
    assert!(
        body(&namespaces).contains("\"name\":\"default\""),
        "{namespaces}"
    );
    assert!(jobs.contains("x-nomad-knownleader: true\r\n"), "{jobs}");
    assert_eq!(body(&jobs), "[]");
    agent.stop().await.unwrap();
}

// req: JS-004 (the server's `job_max_count` reaches the routes; the
// configuration file that sets it is not read yet)
#[tokio::test]
async fn job_max_count_is_the_servers() {
    let args = AgentArgs {
        job_max_count: Some(10),
        ..dev()
    };
    for (args, over) in [(args, 11), (dev(), 50_001)] {
        let agent = Agent::start(&args, Ports::ephemeral(), rng())
            .await
            .unwrap();
        for (count, status) in [(over, 500), (over - 1, 200)] {
            let job = format!(
                r#"{{"Job":{{"ID":"j","TaskGroups":[{{"Name":"g","Count":{count},"Tasks":[{{"Name":"t","Driver":"raw_exec"}}]}}]}}}}"#
            );
            let got = request(agent.http_addr, "PUT", "/v1/jobs", &job).await;
            assert!(got.starts_with(&format!("HTTP/1.1 {status} ")), "{got}");
        }
        agent.stop().await.unwrap();
    }
}

/// The body of a raw HTTP/1.1 response, de-chunked when it is chunked.
fn raw_body(head: &str, rest: &[u8]) -> Vec<u8> {
    if !head.contains("transfer-encoding: chunked") {
        return rest.to_vec();
    }
    let mut out = Vec::new();
    let mut rest = rest;
    loop {
        let line_end = rest.windows(2).position(|w| w == b"\r\n").unwrap();
        let size =
            usize::from_str_radix(std::str::from_utf8(&rest[..line_end]).unwrap(), 16).unwrap();
        rest = &rest[line_end + 2..];
        if size == 0 {
            return out;
        }
        out.extend_from_slice(&rest[..size]);
        rest = &rest[size + 2..];
    }
}

// req: API-004 (pretty, gzip, Vary, X-Nomad-Protocol and LastContact over a
// real socket; a token is ignored; jobs HTTP API plan Task 43)
#[tokio::test]
async fn conventions_over_a_socket() {
    use std::io::Read as _;
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let mut s = TcpStream::connect(agent.http_addr).await.unwrap();
    s.write_all(
        b"GET /v1/jobs?pretty HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\
          Accept-Encoding: gzip\r\nX-Nomad-Token: t\r\n\r\n",
    )
    .await
    .unwrap();
    let mut raw = Vec::new();
    s.read_to_end(&mut raw).await.unwrap();
    let split = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let head = String::from_utf8(raw[..split].to_vec())
        .unwrap()
        .to_lowercase();
    assert!(head.starts_with("http/1.1 200"), "{head}");
    for line in [
        "content-encoding: gzip\r\n",
        "vary: accept-encoding\r\n",
        "x-nomad-protocol: http/1.1\r\n",
        "x-nomad-lastcontact: 0\r\n",
    ] {
        assert!(format!("{head}\r\n").contains(line), "{line} in {head}");
    }
    let gzipped = raw_body(&head, &raw[split + 4..]);
    let mut text = String::new();
    flate2::read::GzDecoder::new(gzipped.as_slice())
        .read_to_string(&mut text)
        .unwrap();
    assert_eq!(text, "[]\n");
    // HEAD and a method the path does not take: the recorded 405, no Allow;
    // HEAD keeps the length of "Invalid method" and sends no body.
    let head = request(agent.http_addr, "HEAD", "/v1/jobs", "")
        .await
        .to_lowercase();
    assert!(head.starts_with("http/1.1 405"), "{head}");
    assert!(head.contains("content-length: 14\r\n"), "{head}");
    assert!(!head.contains("allow:"), "{head}");
    assert_eq!(body(&head), "");
    let options = request(agent.http_addr, "OPTIONS", "/v1/jobs", "").await;
    assert!(options.starts_with("HTTP/1.1 405"), "{options}");
    assert!(!options.to_lowercase().contains("allow:"), "{options}");
    assert_eq!(body(&options), "Invalid method");
    agent.stop().await.unwrap();
}

// req: ARC-1 (the bind address and the region come from the flags)
#[tokio::test]
async fn bind_and_region_are_used() {
    // 127.0.0.2 is a loopback address on Linux; elsewhere (macOS) it may
    // need an alias, so the bind part runs only where it binds.
    let bind = if std::net::TcpListener::bind("127.0.0.2:0").is_ok() {
        "127.0.0.2"
    } else {
        "127.0.0.1"
    };
    let args = AgentArgs {
        bind: Some(bind.into()),
        region: Some("eu".into()),
        ..dev()
    };
    let agent = Agent::start(&args, Ports::ephemeral(), rng())
        .await
        .unwrap();
    let addr = agent.http_addr;
    assert_eq!(addr.ip().to_string(), bind);
    let leader = request(addr, "GET", "/v1/status/leader", "").await;
    let port = agent.rpc_addr().port();
    assert_eq!(body(&leader), format!("\"{bind}:{port}\""));
    let job = r#"{"Diff": true, "Job": {"ID": "x", "TaskGroups": [{"Name": "g", "Tasks": [{"Name": "t", "Driver": "raw_exec"}]}]}}"#;
    let plan = request(addr, "POST", "/v1/job/x/plan", job).await;
    let plan: serde_json::Value = serde_json::from_str(body(&plan)).unwrap();
    let region = plan["Diff"]["Fields"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["Name"] == "Region")
        .unwrap()
        .clone();
    assert_eq!(
        region["New"], "eu",
        "a job without a region runs in the agent's"
    );
    agent.stop().await.unwrap();
}

// req: API-009 (the reported leader is a valid address, also for IPv6)
#[tokio::test]
async fn the_leader_is_a_valid_address() {
    let args = AgentArgs {
        bind: Some("::1".into()),
        ..dev()
    };
    let agent = Agent::start(&args, Ports::ephemeral(), rng())
        .await
        .unwrap();
    let leader = request(agent.http_addr, "GET", "/v1/status/leader", "").await;
    let port = agent.rpc_addr().port();
    assert_eq!(body(&leader), format!("\"[::1]:{port}\""));
    agent.stop().await.unwrap();
}

// req: ARC-1 (a taken port is an error, not a hang)
#[tokio::test]
async fn a_taken_port_is_an_error() {
    let taken = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = taken.local_addr().unwrap().port();
    let ports = Ports {
        http: port,
        rpc: 0,
        serf: 0,
    };
    assert!(Agent::start(&dev(), ports, rng()).await.is_err());
    assert_eq!(
        run_until(&dev(), ports, rng(), async {}, std::future::pending()).await,
        1
    );
}

// req: ARC-1 (a second stop signal ends the agent at once, even while a
// request keeps the drain open)
#[tokio::test]
async fn a_second_signal_forces_the_exit() {
    let port = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let (force, forced) = tokio::sync::oneshot::channel::<()>();
    let agent = tokio::spawn(async move {
        run_until(
            &dev(),
            Ports {
                http: port,
                rpc: 0,
                serf: 0,
            },
            rng(),
            async {
                stopped.await.ok();
            },
            async {
                forced.await.ok();
            },
        )
        .await
    });
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let connect = async {
        loop {
            if let Ok(s) = TcpStream::connect(addr).await {
                break s;
            }
            tokio::task::yield_now().await;
        }
    };
    let mut s = tokio::time::timeout(std::time::Duration::from_secs(5), connect)
        .await
        .expect("the agent serves");
    // A request that never completes keeps the drain open.
    s.write_all(b"POST /v1/job/x/plan HTTP/1.1\r\nHost: x\r\nContent-Length: 100\r\n\r\n{")
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    stop.send(()).unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(!agent.is_finished(), "the drain waits for the request");
    force.send(()).unwrap();
    let code = tokio::time::timeout(std::time::Duration::from_secs(2), agent)
        .await
        .expect("a second signal ends the agent")
        .unwrap();
    assert_eq!(code, 1);
}

// req: ARC-1 (stopping ends the agent)
#[tokio::test]
async fn stop_ends_the_agent() {
    // Leaving gossip takes a second after the port is free: at one that the
    // system hands out, another test may listen by then.
    let http = 20_000 + u16::try_from(std::process::id() % 10_000).unwrap();
    let ports = Ports {
        http,
        ..Ports::ephemeral()
    };
    let agent = Agent::start(&dev(), ports, rng()).await.unwrap();
    let addr = agent.http_addr;
    agent.stop().await.unwrap();
    // stop returns once the server is gone: its port is free at once.
    assert!(
        std::net::TcpListener::bind(addr).is_ok(),
        "the port is released"
    );
    assert!(TcpStream::connect(addr).await.is_err());
    // run_until serves until its shutdown, then exits 0.
    assert_eq!(
        run_until(
            &dev(),
            Ports::ephemeral(),
            rng(),
            async {},
            std::future::pending()
        )
        .await,
        0
    );
}

// req: ARC-1 (the binary prints its address and stops on SIGTERM); needs
// port 4646 free, so it runs in the compat-api step (Task 17).
#[test]
#[ignore = "binds 127.0.0.1:4646; run by ./dev compat-api"]
fn the_binary_prints_its_address_and_stops_on_sigterm() {
    use std::io::{BufRead, BufReader};
    use std::process::{Command, Stdio};
    /// Kills the agent if the test fails before it stops it, so 4646 is
    /// free again.
    struct Reap(std::process::Child);
    impl Drop for Reap {
        fn drop(&mut self) {
            if self.0.try_wait().ok().flatten().is_none() {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }
    }
    let mut child = Reap(
        Command::new(env!("CARGO_BIN_EXE_ronin"))
            .args(["agent", "-dev"])
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut reader = BufReader::new(child.0.stderr.take().unwrap());
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    assert_eq!(
        line.trim_end(),
        "ronin agent: HTTP API on http://127.0.0.1:4646"
    );
    let rpc = std::net::TcpStream::connect("127.0.0.1:4647");
    assert!(rpc.is_ok(), "it serves its RPC port: {rpc:?}");
    let killed = Command::new("kill")
        .args(["-TERM", &child.0.id().to_string()])
        .status()
        .unwrap();
    assert!(killed.success());
    assert!(child.0.wait().unwrap().success(), "exits 0 on SIGTERM");
}

/// A ready node with `raw_exec` and room.
fn test_node() -> ronin_structs::Node {
    use indexmap::IndexMap;
    use ronin_structs::{
        DriverInfo, Node, NodeCpuResources, NodeDiskResources, NodeMemoryResources, NodeResources,
    };
    Node {
        id: "n1".into(),
        name: "n1".into(),
        status: "ready".into(),
        scheduling_eligibility: "eligible".into(),
        datacenter: "dc1".into(),
        node_pool: "default".into(),
        drivers: Some(IndexMap::from([(
            "raw_exec".to_string(),
            Some(DriverInfo {
                detected: true,
                healthy: true,
                ..Default::default()
            }),
        )])),
        node_resources: Some(Box::new(NodeResources {
            cpu: NodeCpuResources {
                cpu_shares: 4000,
                ..Default::default()
            },
            memory: NodeMemoryResources { memory_mb: 4096 },
            disk: NodeDiskResources { disk_mb: 4096 },
            ..Default::default()
        })),
        ..Default::default()
    }
}

/// A one-allocation `raw_exec` service job.
fn test_job() -> ronin_structs::Job {
    use ronin_structs::{Job, Resources, Task, TaskGroup};
    Job {
        id: "web".into(),
        name: "web".into(),
        namespace: "default".into(),
        region: "global".into(),
        r#type: "service".into(),
        priority: 50,
        datacenters: Some(vec!["*".into()]),
        node_pool: "default".into(),
        task_groups: Some(vec![TaskGroup {
            name: "g".into(),
            count: 1,
            tasks: Some(vec![Task {
                name: "t".into(),
                driver: "raw_exec".into(),
                resources: Some(Box::new(Resources {
                    cpu: 100,
                    memory_mb: 100,
                    ..Default::default()
                })),
                ..Default::default()
            }]),
            ..Default::default()
        }]),
        ..Default::default()
    }
}

// req: ARC-1 (the dev agent runs a server: a committed evaluation is
// scheduled and its plan committed)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_dev_agent_runs_a_scheduler() {
    use ronin_server::commit::Write;
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let log = agent.log();
    log.write(Write::UpsertNode(Box::new(test_node())))
        .await
        .unwrap();
    // A job and its pending evaluation in one write.
    log.write(Write::Register {
        job: Box::new(test_job()),
        eval_id: Some("00000000-0000-0000-0000-0000000000e1".into()),
        submission: ronin_server::commit::Submission::Carried,
    })
    .await
    .unwrap();
    let reader = log.reader();
    let scheduled = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let s = reader.snapshot();
            let done = s
                .eval("00000000-0000-0000-0000-0000000000e1")
                .is_some_and(|e| e.status == "complete");
            if done && s.allocs_by_job("default", "web").count() == 1 {
                return s;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the evaluation is scheduled within 10 s");
    let alloc = scheduled
        .allocs_by_job("default", "web")
        .next()
        .unwrap()
        .clone();
    assert_eq!(
        (alloc.node_id.as_str(), alloc.desired_status.as_str()),
        ("n1", "run")
    );
    assert_eq!(alloc.create_index, alloc.alloc_modify_index);
    let summary = scheduled.job_summary("default", "web").unwrap();
    assert_eq!(summary.summary.as_ref().unwrap()["g"].starting, 1);
    assert_eq!(scheduled.job("default", "web").unwrap().status, "running");
    agent.stop().await.unwrap();
}

/// The recorded register request body (scenario `jobs`, step `register`).
fn register_body() -> String {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/api/recorded/jobs.json"
    );
    let recorded: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    recorded["steps"][0]["request"]["body"].to_string()
}

/// The JSON body of `method path` with `body`, which must answer 200.
async fn call(
    addr: std::net::SocketAddr,
    method: &str,
    path: &str,
    body: &str,
) -> serde_json::Value {
    let response = request(addr, method, path, body).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    serde_json::from_str(self::body(&response)).unwrap()
}

/// Waits up to 10 s for `done` to hold on the committed state.
async fn until(
    reader: &ronin_state::StateReader,
    what: &str,
    done: impl Fn(&ronin_state::Snapshot) -> bool,
) -> ronin_state::Snapshot {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let s = reader.snapshot();
            if done(&s) {
                return s;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what} within 10 s"))
}

fn eval_status(s: &ronin_state::Snapshot, id: &serde_json::Value) -> String {
    s.eval(id.as_str().unwrap())
        .map(|e| e.status.clone())
        .unwrap_or_default()
}

// req: ARC-1 (end to end over HTTP: a registered job is scheduled onto
// the node, and a stop stops its allocation)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn register_schedule_and_stop_end_to_end() {
    use ronin_server::commit::Write;
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let (addr, log) = (agent.http_addr, agent.log());
    log.write(Write::UpsertNode(Box::new(test_node())))
        .await
        .unwrap();
    let reader = log.reader();
    let registered = call(addr, "PUT", "/v1/jobs", &register_body()).await;
    let s = until(&reader, "the registration is scheduled", |s| {
        eval_status(s, &registered["EvalID"]) == "complete"
            && s.allocs_by_job("default", "fixture-jobs").count() == 1
    })
    .await;
    let alloc = s.allocs_by_job("default", "fixture-jobs").next().unwrap();
    assert_eq!(
        (
            alloc.node_id.as_str(),
            alloc.desired_status.as_str(),
            alloc.client_status.as_str()
        ),
        ("n1", "run", "pending"),
        "no client runs it"
    );
    let summary = call(addr, "GET", "/v1/job/fixture-jobs/summary", "").await;
    assert_eq!(summary["Summary"]["g"]["Starting"], 1);
    let job = call(addr, "GET", "/v1/job/fixture-jobs", "").await;
    assert_eq!(job["Status"], "running", "a pending allocation runs it");

    let stopped = call(addr, "DELETE", "/v1/job/fixture-jobs", "").await;
    let s = until(&reader, "the stop is scheduled", |s| {
        eval_status(s, &stopped["EvalID"]) == "complete"
    })
    .await;
    let alloc = s.allocs_by_job("default", "fixture-jobs").next().unwrap();
    assert_eq!(alloc.desired_status, "stop");
    let e = s.eval(stopped["EvalID"].as_str().unwrap()).unwrap();
    assert_eq!(e.triggered_by, "job-deregister");
    let job = call(addr, "GET", "/v1/job/fixture-jobs", "").await;
    assert_eq!(
        (&job["Status"], &job["Stop"]),
        (&"dead".into(), &true.into())
    );
    agent.stop().await.unwrap();
}

// req: ARC-1 (a stop sent while the registration is still being scheduled
// wins: no allocation of the stopped job stays desired run)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_racing_its_registration_wins() {
    use ronin_server::commit::Write;
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let (addr, log) = (agent.http_addr, agent.log());
    log.write(Write::UpsertNode(Box::new(test_node())))
        .await
        .unwrap();
    let reader = log.reader();
    let registered = call(addr, "PUT", "/v1/jobs", &register_body()).await;
    let stopped = call(addr, "DELETE", "/v1/job/fixture-jobs", "").await;
    let s = until(&reader, "both evaluations finish", |s| {
        eval_status(s, &registered["EvalID"]) == "complete"
            && eval_status(s, &stopped["EvalID"]) == "complete"
    })
    .await;
    assert!(
        s.allocs_by_job("default", "fixture-jobs")
            .all(|a| a.desired_status != "run"),
        "the stop wins"
    );
    agent.stop().await.unwrap();
}

// req: ARC-1 (without a node the evaluation completes with its failed
// placements, and a blocked evaluation waits for capacity; the job's
// deployment keeps it running, plan Q119)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_without_nodes_blocks() {
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let (addr, reader) = (agent.http_addr, agent.log().reader());
    let registered = call(addr, "PUT", "/v1/jobs", &register_body()).await;
    let s = until(&reader, "the evaluation blocks", |s| {
        eval_status(s, &registered["EvalID"]) == "complete"
            && s.evals_by_job("default", "fixture-jobs")
                .any(|e| e.status == "blocked")
    })
    .await;
    let e = s.eval(registered["EvalID"].as_str().unwrap()).unwrap();
    assert!(
        e.failed_tg_allocs
            .as_ref()
            .is_some_and(|f| f.contains_key("g")),
        "{e:?}"
    );
    assert_eq!(s.allocs_by_job("default", "fixture-jobs").count(), 0);
    let job = call(addr, "GET", "/v1/job/fixture-jobs", "").await;
    assert!(
        s.deployments_by_job("default", "fixture-jobs")
            .any(|d| d.status == "running")
    );
    assert_eq!(
        job["Status"], "running",
        "blocked, with a running deployment (plan Q119)"
    );
    agent.stop().await.unwrap();
}

// req: ARC-1 (a halted log ends the agent with its reason: exit 1)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_halted_log_ends_the_agent() {
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    agent.raft_log().halt("boom");
    let ended = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        ronin::agent::serve_until(
            agent,
            Box::pin(std::future::pending()),
            Box::pin(std::future::pending()),
        ),
    )
    .await
    .expect("the agent ends");
    assert_eq!(ended, 1);
}

// req: BQ-1, ARC-1 (a blocking summary read on the dev agent answers once
// the scheduler's plan commits)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_blocking_summary_sees_the_placement() {
    use ronin_server::commit::Write;
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let (addr, log) = (agent.http_addr, agent.log());
    log.write(Write::UpsertNode(Box::new(test_node())))
        .await
        .unwrap();
    let registered = call(addr, "PUT", "/v1/jobs", &register_body()).await;
    let n = registered["Index"].as_u64().unwrap();
    let response = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        request(
            addr,
            "GET",
            &format!("/v1/job/fixture-jobs/summary?index={n}&wait=10s"),
            "",
        ),
    )
    .await
    .expect("the blocking read answers within 10 s");
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    let index: u64 = response
        .to_lowercase()
        .lines()
        .find_map(|l| l.strip_prefix("x-nomad-index: ").map(str::to_owned))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(index > n, "{index} > {n}");
    let summary: serde_json::Value = serde_json::from_str(body(&response)).unwrap();
    assert_eq!(summary["Summary"]["g"]["Starting"], 1);
    agent.stop().await.unwrap();
}

/// A register body for the batch job `id` with one `raw_exec` group of
/// `count`, plus `extra` fields merged into the job.
fn batch_body(id: &str, count: i64, extra: &serde_json::Value) -> String {
    let mut job = serde_json::json!({
        "ID": id, "Name": id, "Type": "batch", "Datacenters": ["*"],
        "TaskGroups": [{
            "Name": "g", "Count": count,
            "Tasks": [{
                "Name": "t", "Driver": "raw_exec",
                "Config": {"command": "/bin/true"},
                "Resources": {"CPU": 50, "MemoryMB": 32}
            }]
        }]
    });
    for (k, v) in extra.as_object().unwrap() {
        job[k] = v.clone();
    }
    serde_json::json!({ "Job": job }).to_string()
}

fn desired_run(s: &ronin_state::Snapshot, job: &str) -> usize {
    s.allocs_by_job("default", job)
        .filter(|a| a.desired_status == "run")
        .count()
}

// req: API-001 (the H9 job routes end to end on the dev agent: scale,
// scale status, revert, stable, dispatch, periodic force and validate)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn job_routes_end_to_end() {
    use ronin_server::commit::Write;
    use serde_json::json;
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let (addr, log) = (agent.http_addr, agent.log());
    log.write(Write::UpsertNode(Box::new(test_node())))
        .await
        .unwrap();
    let reader = log.reader();

    // Scale: the job-scaling evaluation places a second allocation.
    let registered = call(addr, "PUT", "/v1/jobs", &batch_body("b", 1, &json!({}))).await;
    until(&reader, "the registration is scheduled", |s| {
        eval_status(s, &registered["EvalID"]) == "complete" && desired_run(s, "b") == 1
    })
    .await;
    let scale = json!({"Count": 2, "Target": {"Group": "g"}, "Message": "more"}).to_string();
    let scaled = call(addr, "POST", "/v1/job/b/scale", &scale).await;
    let s = until(&reader, "the scale is scheduled", |s| {
        eval_status(s, &scaled["EvalID"]) == "complete" && desired_run(s, "b") == 2
    })
    .await;
    assert_eq!(
        s.eval(scaled["EvalID"].as_str().unwrap())
            .unwrap()
            .triggered_by,
        "job-scaling"
    );
    let status = call(addr, "GET", "/v1/job/b/scale", "").await;
    assert_eq!(status["TaskGroups"]["g"]["Desired"], 2);

    // Revert to version 0: version 2 has count 1 again, and one allocation
    // is stopped.
    let reverted = call(
        addr,
        "POST",
        "/v1/job/b/revert",
        &json!({"JobVersion": 0}).to_string(),
    )
    .await;
    until(&reader, "the revert is scheduled", |s| {
        eval_status(s, &reverted["EvalID"]) == "complete" && desired_run(s, "b") == 1
    })
    .await;
    let job = call(addr, "GET", "/v1/job/b", "").await;
    assert_eq!(
        (&job["Version"], &job["TaskGroups"][0]["Count"]),
        (&json!(2), &json!(1))
    );

    // Stable.
    call(
        addr,
        "POST",
        "/v1/job/b/stable",
        &json!({"JobVersion": 2, "Stable": true}).to_string(),
    )
    .await;
    assert_eq!(call(addr, "GET", "/v1/job/b", "").await["Stable"], true);

    // Dispatch: the child is scheduled.
    call(
        addr,
        "PUT",
        "/v1/jobs",
        &batch_body("p", 1, &json!({"ParameterizedJob": {}})),
    )
    .await;
    let dispatched = call(addr, "POST", "/v1/job/p/dispatch", "{}").await;
    let child = dispatched["DispatchedJobID"].as_str().unwrap().to_owned();
    until(&reader, "the dispatched child is scheduled", |s| {
        eval_status(s, &dispatched["EvalID"]) == "complete" && desired_run(s, &child) == 1
    })
    .await;

    // Periodic force: the child and its evaluation exist once.
    let periodic = json!({"Periodic": {"Enabled": true, "Spec": "@hourly", "SpecType": "cron"}});
    call(addr, "PUT", "/v1/jobs", &batch_body("cron", 1, &periodic)).await;
    let forced = call(addr, "POST", "/v1/job/cron/periodic/force", "").await;
    let s = until(&reader, "the forced child is scheduled", |s| {
        eval_status(s, &forced["EvalID"]) == "complete"
    })
    .await;
    assert_eq!(s.children("default", "cron").count(), 1);
    assert_eq!(
        s.evals()
            .filter(|e| e.triggered_by == "periodic-job")
            .count(),
        1
    );

    // Validate.
    let validated = call(
        addr,
        "POST",
        "/v1/validate/job",
        &batch_body("v", 1, &json!({})),
    )
    .await;
    assert_eq!(validated["ValidationErrors"], serde_json::Value::Null);
    agent.stop().await.unwrap();
}

// req: spec 05 §3 (the dev agent watches deployments: one whose progress
// deadline has passed fails without a client; jobs HTTP API plan Task 49)
#[tokio::test]
async fn the_dev_agent_watches_deployments() {
    use indexmap::IndexMap;
    use ronin_server::applier::{PlanQueue, PlanResult};
    use ronin_server::commit::Write;
    use ronin_server::plan_request::PlanRequest;
    use ronin_structs::{AllocDeploymentStatus, Allocation, Deployment, DeploymentState};
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let log = agent.log();
    log.write(Write::UpsertNode(Box::new(test_node())))
        .await
        .unwrap();
    // Let the leader establish itself first: establishing looks at the
    // deployments once, and the commits must be what moves this one.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let deployment = Deployment {
        id: "d1".into(),
        namespace: "default".into(),
        job_id: "web".into(),
        status: "running".into(),
        task_groups: Some(IndexMap::from([(
            "g".to_owned(),
            Some(DeploymentState {
                desired_total: 1,
                progress_deadline: 1,
                ..Default::default()
            }),
        )])),
        ..Default::default()
    };
    let alloc = Allocation {
        id: "a1".into(),
        namespace: "default".into(),
        job_id: "web".into(),
        task_group: "g".into(),
        deployment_id: "d1".into(),
        node_id: "n1".into(),
        desired_status: "run".into(),
        client_status: "running".into(),
        deployment_status: Some(Box::new(AllocDeploymentStatus::default())),
        ..Default::default()
    };
    let result = PlanResult {
        committed: PlanRequest {
            upsert: IndexMap::from([("n1".to_owned(), vec![alloc])]),
            deployment: Some(deployment),
            ..Default::default()
        },
        ..Default::default()
    };
    log.write(Write::Plan(PlanQueue::default().ticket(), result))
        .await
        .unwrap();
    let mut status = String::new();
    for _ in 0..100 {
        let d = log.reader().snapshot().deployment("d1").cloned().unwrap();
        status = format!("{} | {}", d.status, d.status_description);
        if d.status == "failed" {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(status, "failed | Failed due to progress deadline");
    agent.stop().await.unwrap();
}

// req: API-001, API-004, BQ-2 (the H11 follow-ups over a real socket: an
// empty table is index 0, a bare prefix redirects, a short UUID prefix is
// the recorded 500, deployments list and unblock; jobs HTTP API Task 51)
#[tokio::test]
async fn followups_over_a_socket() {
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let addr = agent.http_addr;
    let jobs = request(addr, "GET", "/v1/jobs", "").await.to_lowercase();
    assert!(jobs.contains("x-nomad-index: 0\r\n"), "{jobs}");
    let redirect = request(addr, "GET", "/v1/job", "").await;
    assert!(redirect.starts_with("HTTP/1.1 307"), "{redirect}");
    assert!(
        redirect.to_lowercase().contains("location: /v1/job/\r\n"),
        "{redirect}"
    );
    let prefix = request(addr, "GET", "/v1/evaluations?prefix=4", "").await;
    assert!(prefix.starts_with("HTTP/1.1 500"), "{prefix}");
    assert_eq!(
        body(&prefix),
        "eval lookup failed: index error: Input (without hyphens) must be even length"
    );
    let deployments = request(addr, "GET", "/v1/deployments", "").await;
    assert_eq!(body(&deployments), "[]");
    let zero = "00000000-0000-0000-0000-000000000000";
    let unblock = request(
        addr,
        "POST",
        &format!("/v1/deployment/unblock/{zero}"),
        &format!(r#"{{"DeploymentID": "{zero}"}}"#),
    )
    .await;
    assert!(unblock.starts_with("HTTP/1.1 500"), "{unblock}");
    assert_eq!(body(&unblock), "deployment not found");
    agent.stop().await.unwrap();
}

// req: spec 05 §3 (the dev agent's drainer acts on a drain at once: the
// node's service allocation is marked to migrate and a node-drain
// evaluation written; jobs HTTP API plan Q76)
#[tokio::test]
async fn the_dev_agent_drains_a_node() {
    use indexmap::IndexMap;
    use ronin_server::applier::{PlanQueue, PlanResult};
    use ronin_server::commit::Write;
    use ronin_server::plan_request::PlanRequest;
    use ronin_structs::{AllocDeploymentStatus, Allocation};
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let (addr, log) = (agent.http_addr, agent.log());
    let node_id = "00000000-0000-0000-0000-0000000000aa";
    let mut node = test_node();
    node.id = node_id.into();
    log.write(Write::UpsertNode(Box::new(node))).await.unwrap();
    // Let the leader establish itself first: the commits must move it.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let job = test_job();
    log.write(Write::Register {
        job: Box::new(job.clone()),
        eval_id: None,
        submission: ronin_server::commit::Submission::Carried,
    })
    .await
    .unwrap();
    let result = PlanResult {
        committed: PlanRequest {
            upsert: IndexMap::from([(
                node_id.to_owned(),
                vec![Allocation {
                    id: "a1".into(),
                    namespace: "default".into(),
                    job_id: job.id.clone(),
                    task_group: job.task_groups.as_ref().unwrap()[0].name.clone(),
                    node_id: node_id.into(),
                    desired_status: "run".into(),
                    client_status: "running".into(),
                    // Without it the drain waits.
                    deployment_status: Some(Box::new(AllocDeploymentStatus {
                        healthy: Some(true),
                        ..Default::default()
                    })),
                    job: Some(Arc::new(job)),
                    ..Default::default()
                }],
            )]),
            ..Default::default()
        },
        ..Default::default()
    };
    log.write(Write::Plan(PlanQueue::default().ticket(), result))
        .await
        .unwrap();
    let r = request(
        addr,
        "POST",
        &format!("/v1/node/{node_id}/drain"),
        r#"{"DrainSpec": {"Deadline": 0}}"#,
    )
    .await;
    assert!(r.starts_with("HTTP/1.1 200"), "{r}");
    let mut marked = false;
    for _ in 0..100 {
        let s = log.reader().snapshot();
        marked = s
            .alloc("a1")
            .is_some_and(|a| a.desired_transition.migrate == Some(true))
            && s.evals().any(|e| e.triggered_by == "node-drain");
        if marked {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(marked, "the allocation is marked to migrate");
    agent.stop().await.unwrap();
}

// req: spec 05 §3, SCH-001 (as recorded, `allocs.json`, `drains`: a service whose
// only node drains is stopped at once and waits, the drain ends before its
// deadline, and the job comes back once the node is eligible)
#[tokio::test]
async fn a_drain_without_another_node_ends_and_the_job_comes_back() {
    use ronin_server::commit::{Submission, Write};
    use ronin_state::Snapshot;
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let (addr, log) = (agent.http_addr, agent.log());
    let node_id = NODE;
    log.write(the_node()).await.unwrap();
    log.write(Write::Register {
        job: Box::new(test_job()),
        eval_id: Some("e1".into()),
        submission: Submission::Carried,
    })
    .await
    .unwrap();
    let until = async |what: &str, holds: &dyn Fn(&Snapshot) -> bool| {
        for _ in 0..400 {
            let state = log.reader().snapshot();
            if holds(&state) {
                return state;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        panic!("never: {what}");
    };
    let wanted = |s: &Snapshot| wanted(s, "web").pop();
    let put = async |what: &str, body: &str| {
        let path = format!("/v1/node/{node_id}/{what}");
        let answer = request(addr, "POST", &path, body).await;
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    };
    let blocked = |s: &Snapshot| s.evals().any(|e| e.status == "blocked");

    let state = until("placed", &|s| wanted(s).is_some()).await;
    let first = wanted(&state).unwrap();
    report(&agent, std::slice::from_ref(&first), "running").await;
    put("drain", r#"{"DrainSpec": {"Deadline": 3600000000000}}"#).await;
    let state = until("stopped", &|s| wanted(s).is_none() && blocked(s)).await;
    let a = state.alloc(&first).unwrap();
    assert_eq!(a.desired_description, "alloc is being migrated");
    report(&agent, std::slice::from_ref(&first), "complete").await;
    let drains = |s: &Snapshot| s.node(node_id).unwrap().drain_strategy.is_some();
    let state = until("the drain ended", &|s| !drains(s)).await;
    assert!(blocked(&state) && wanted(&state).is_none());
    let node = state.node(node_id).unwrap();
    assert_eq!(node.scheduling_eligibility, "ineligible");

    put("eligibility", r#"{"Eligibility": "eligible"}"#).await;
    let state = until("back", &|s| wanted(s).is_some() && !blocked(s)).await;
    let second = state.alloc(&wanted(&state).unwrap()).unwrap();
    assert_eq!(second.node_id, node_id);
    // As recorded: neither names the other.
    assert_eq!(second.previous_allocation, "");
    assert_eq!(state.alloc(&first).unwrap().next_allocation, "");
    agent.stop().await.unwrap();
}

/// An ID that the node routes take.
const NODE: &str = "00000000-0000-0000-0000-0000000000aa";

fn the_node() -> ronin_server::commit::Write {
    ronin_server::commit::Write::UpsertNode(Box::new(ronin_structs::Node {
        id: NODE.into(),
        ..test_node()
    }))
}

/// The allocations of `job` that are wanted, by ID.
fn wanted(s: &ronin_state::Snapshot, job: &str) -> Vec<String> {
    let all = s.allocs_by_job("default", job);
    let wanted = all.filter(|a| a.desired_status == "run");
    let mut ids: Vec<_> = wanted.map(|a| a.id.clone()).collect();
    ids.sort();
    ids
}

/// The client of [`NODE`] reports `ids` as `client_status`, and healthy.
async fn report(agent: &Agent, ids: &[String], client_status: &str) {
    use ronin_server::commit::{ClientHealth, ClientUpdate, Write};
    let update = |id: &String| ClientUpdate {
        id: id.clone(),
        client_status: client_status.into(),
        health: Some(ClientHealth {
            healthy: true,
            timestamp: ronin_structs::go::GoTime::default(),
        }),
        ..ClientUpdate::default()
    };
    let write = Write::ClientUpdates {
        node_id: NODE.into(),
        updates: ids.iter().map(update).collect(),
        seed: "seed".into(),
        derived: true,
        progress: true,
        away: true,
    };
    agent.log().write(write).await.unwrap();
}

// req: SCH-001, SNAP-001, RFT-004 (as recorded, `allocs.json`, `returns`,
// `three`: what a drain stopped comes back beside the others, without a new
// deployment; also after a restore, and when another leader took over)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_job_fills_up_after_a_restore_and_a_new_leader() {
    use ronin_server::commit::{Submission, Write};
    let dir = tempfile::tempdir().unwrap();
    let agent = Agent::start(&server(dir.path()), own_ports(), rng())
        .await
        .unwrap();
    let mut job = test_job();
    let group = &mut job.task_groups.as_mut().unwrap()[0];
    group.count = 3;
    group.update = Some(Box::new(ronin_structs::UpdateStrategy {
        max_parallel: 1,
        progress_deadline: 600_000_000_000,
        ..Default::default()
    }));
    let log = agent.log();
    log.write(the_node()).await.unwrap();
    log.write(Write::Register {
        job: Box::new(job),
        eval_id: Some("e1".into()),
        submission: Submission::Carried,
    })
    .await
    .unwrap();
    let s = until(&log.reader(), "placed", |s| wanted(s, "web").len() == 3).await;
    report(&agent, &wanted(&s, "web"), "running").await;
    let deployments = |s: &ronin_state::Snapshot| -> Vec<String> {
        s.deployments().map(|d| d.status.clone()).collect()
    };
    until(&log.reader(), "deployed", |s| {
        deployments(s) == ["successful"]
    })
    .await;
    let drain = &format!("/v1/node/{NODE}/drain");
    let spec = r#"{"DrainSpec": {"Deadline": 3600000000000}}"#;
    call(agent.http_addr, "POST", drain, spec).await;
    let blocked = |s: &ronin_state::Snapshot| s.evals().any(|e| e.status == "blocked");
    until(&log.reader(), "one stopped", |s| {
        wanted(s, "web").len() == 2 && blocked(s)
    })
    .await;

    let path = "/v1/operator/snapshot";
    let (_, saved) = answer_bytes(agent.http_addr, "GET", path, b"").await;
    let (head, why) = answer_bytes(agent.http_addr, "PUT", path, &saved).await;
    assert_eq!(status(&head), 200, "{}", String::from_utf8_lossy(&why));
    drop(log);
    let rpc = agent.rpc_addr().port();
    agent.stop().await.unwrap();

    let ports = Ports {
        rpc,
        ..Ports::ephemeral()
    };
    let args = server(dir.path());
    let agent = once_closed(|| Agent::start(&args, ports, rng())).await;
    let log = agent.log();
    let s = log.reader().snapshot();
    assert!(wanted(&s, "web").len() == 2 && blocked(&s));
    let spec = r#"{"DrainSpec": null, "MarkEligible": true}"#;
    call(agent.http_addr, "POST", drain, spec).await;
    let back = |s: &ronin_state::Snapshot| wanted(s, "web").len() == 3 && !blocked(s);
    let s = until(&log.reader(), "back", back).await;
    assert_eq!(deployments(&s), ["successful"]);
    agent.stop().await.unwrap();
}

// req: API-001 (the node routes over a real socket: the built-in pools at
// index 1, a pool created and deleted, a drain of an unknown node; jobs
// HTTP API Task 57)
#[tokio::test]
async fn node_routes_over_a_socket() {
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let addr = agent.http_addr;
    let pools = request(addr, "GET", "/v1/node/pools", "").await;
    assert!(
        pools.to_lowercase().contains("x-nomad-index: 1\r\n"),
        "{pools}"
    );
    let names: Vec<String> = serde_json::from_str::<serde_json::Value>(body(&pools))
        .unwrap()
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["Name"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(names, ["all", "default"]);
    let created = request(addr, "PUT", "/v1/node/pools", r#"{"Name": "web"}"#).await;
    assert!(created.starts_with("HTTP/1.1 200"), "{created}");
    assert_eq!(body(&created), "");
    let deleted = request(addr, "DELETE", "/v1/node/pool/web", "").await;
    assert!(deleted.starts_with("HTTP/1.1 200"), "{deleted}");
    let drain = request(
        addr,
        "POST",
        "/v1/node/00000000-0000-0000-0000-000000000000/drain",
        r#"{"DrainSpec": null}"#,
    )
    .await;
    assert!(drain.starts_with("HTTP/1.1 500"), "{drain}");
    assert_eq!(body(&drain), "node not found");
    agent.stop().await.unwrap();
}

// req: API-001 (the namespace routes over a real socket: `default` at
// index 1, a namespace created and deleted, a job into a missing namespace
// refused; jobs HTTP API Task 62)
#[tokio::test]
async fn namespace_routes_over_a_socket() {
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let addr = agent.http_addr;
    let list = request(addr, "GET", "/v1/namespaces", "").await;
    assert!(
        list.to_lowercase().contains("x-nomad-index: 1\r\n"),
        "{list}"
    );
    let created = request(addr, "PUT", "/v1/namespace", r#"{"Name": "dev"}"#).await;
    assert!(created.starts_with("HTTP/1.1 200"), "{created}");
    assert_eq!(body(&created), "");
    let deleted = request(addr, "DELETE", "/v1/namespace/dev", "").await;
    assert!(deleted.starts_with("HTTP/1.1 200"), "{deleted}");
    let job = request(addr, "PUT", "/v1/jobs?namespace=ghost", &register_body()).await;
    assert!(job.starts_with("HTTP/1.1 500"), "{job}");
    assert!(
        body(&job).contains(r#"is in nonexistent namespace "ghost""#),
        "{job}"
    );
    agent.stop().await.unwrap();
}

// req: VAR-001 (the dev agent serves variables: create, read, a refused
// check-and-set with the current variable, delete, and a lock acquired and
// renewed; jobs HTTP API Task 68)
#[tokio::test]
async fn variable_routes_over_a_socket() {
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let addr = agent.http_addr;
    let created = request(addr, "PUT", "/v1/var/a/b", r#"{"Items": {"x": "1"}}"#).await;
    assert!(created.starts_with("HTTP/1.1 200"), "{created}");
    let read = request(addr, "GET", "/v1/var/a/b", "").await;
    assert!(body(&read).contains(r#""Items":{"x":"1"}"#), "{read}");
    let refused = request(addr, "PUT", "/v1/var/a/b?cas=1", r#"{"Items": {"x": "2"}}"#).await;
    assert!(refused.starts_with("HTTP/1.1 409"), "{refused}");
    assert!(body(&refused).contains(r#""Items":{"x":"1"}"#), "{refused}");
    let deleted = request(addr, "DELETE", "/v1/var/a/b", "").await;
    assert!(deleted.starts_with("HTTP/1.1 204"), "{deleted}");
    let acquired = request(
        addr,
        "PUT",
        "/v1/var/l?lock-acquire",
        r#"{"Lock": {"TTL": "10s"}}"#,
    )
    .await;
    assert!(acquired.starts_with("HTTP/1.1 200"), "{acquired}");
    let lock: serde_json::Value = serde_json::from_str(body(&acquired)).unwrap();
    let id = lock["Lock"]["ID"].as_str().unwrap();
    let renewed = request(
        addr,
        "PUT",
        "/v1/var/l?lock-renew",
        &format!(r#"{{"Lock": {{"ID": "{id}"}}}}"#),
    )
    .await;
    assert!(renewed.starts_with("HTTP/1.1 200"), "{renewed}");
    agent.stop().await.unwrap();
}

// req: API-009 (a fresh dev agent has its scheduler configuration at index
// 1, with the pools and `default`; plan Q93)
#[tokio::test]
async fn a_fresh_agent_has_its_scheduler_config() {
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let r = request(
        agent.http_addr,
        "GET",
        "/v1/operator/scheduler/configuration",
        "",
    )
    .await;
    assert!(r.starts_with("HTTP/1.1 200"), "{r}");
    assert!(r.to_lowercase().contains("x-nomad-index: 1\r\n"), "{r}");
    assert!(
        body(&r).contains(r#""SchedulerAlgorithm":"binpack""#),
        "{r}"
    );
    agent.stop().await.unwrap();
}

// req: API-009 (the agent reports its node name, datacenter and region in
// `members`; the node name is `-node` when given; plan Q98)
#[tokio::test]
async fn members_report_the_agent() {
    let args = AgentArgs {
        node: Some("n1".into()),
        dc: Some("dc9".into()),
        ..dev()
    };
    let agent = Agent::start(&args, Ports::ephemeral(), rng())
        .await
        .unwrap();
    let r = request(agent.http_addr, "GET", "/v1/agent/members", "").await;
    let v: serde_json::Value = serde_json::from_str(body(&r)).unwrap();
    assert_eq!(v["ServerName"], "n1");
    assert_eq!(v["ServerDC"], "dc9");
    assert_eq!(v["Members"][0]["Name"], "n1.global");
    assert_eq!(v["Members"][0]["Tags"]["dc"], "dc9");
    assert_eq!(v["Members"][0]["Addr"], "127.0.0.1");
    assert_eq!(v["Members"][0]["Tags"]["id"].as_str().unwrap().len(), 36);
    agent.stop().await.unwrap();
    // Without `-node`, a host name or `ronin`: never empty.
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let r = request(agent.http_addr, "GET", "/v1/agent/self", "").await;
    let v: serde_json::Value = serde_json::from_str(body(&r)).unwrap();
    assert_ne!(v["config"]["NodeName"], "");
    // The first name that is not blank, trimmed; `ronin` when none is.
    assert_eq!(
        ronin::agent::first_name([None, Some(" ".into()), Some("host\n".into())]),
        "host"
    );
    assert_eq!(ronin::agent::first_name([None, None, None]), "ronin");
    assert_eq!(v["config"]["Datacenter"], "dc1");
    agent.stop().await.unwrap();
}

// req: API-009 (the dev agent serves the operator and agent routes: the
// fresh configuration, a PUT and its read, regions, health and self; jobs
// HTTP API Task 74)
#[tokio::test]
async fn operator_routes_over_a_socket() {
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let addr = agent.http_addr;
    let path = "/v1/operator/scheduler/configuration";
    let put = request(addr, "PUT", path, r#"{"SchedulerAlgorithm": "spread"}"#).await;
    assert!(put.starts_with("HTTP/1.1 200"), "{put}");
    assert!(body(&put).contains(r#""Updated":true"#), "{put}");
    let read = request(addr, "GET", path, "").await;
    assert!(
        body(&read).contains(r#""SchedulerAlgorithm":"spread""#),
        "{read}"
    );
    let regions = request(addr, "GET", "/v1/regions", "").await;
    assert_eq!(body(&regions), r#"["global"]"#);
    let health = request(addr, "GET", "/v1/agent/health", "").await;
    assert_eq!(body(&health), r#"{"server":{"message":"ok","ok":true}}"#);
    let me = request(addr, "GET", "/v1/agent/self", "").await;
    let v: serde_json::Value = serde_json::from_str(body(&me)).unwrap();
    assert_eq!(v["stats"]["nomad"]["leader"], "true");
    agent.stop().await.unwrap();
}

// req: API-009 (the agent reports the source revision it was built from;
// H15 minor)
#[tokio::test]
async fn the_agent_reports_its_revision() {
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let r = request(agent.http_addr, "GET", "/v1/agent/members", "").await;
    let v: serde_json::Value = serde_json::from_str(body(&r)).unwrap();
    let revision = v["Members"][0]["Tags"]["revision"]
        .as_str()
        .unwrap()
        .to_owned();
    agent.stop().await.unwrap();
    assert_eq!(revision.len(), 40, "{revision:?}");
    assert!(
        revision.bytes().all(|b| b.is_ascii_hexdigit()),
        "{revision:?}"
    );
}

// req: API-009 (without -node or HOSTNAME, the host name comes from the
// `hostname` command, as on macOS; H15 minor)
#[test]
fn the_host_name_command_is_read() {
    let name = ronin::agent::command_host_name().unwrap();
    let want = std::process::Command::new("hostname")
        .output()
        .unwrap()
        .stdout;
    assert_eq!(name, String::from_utf8(want).unwrap().trim());
    assert_ne!(name, "");
}

// req: API-009 (the dev agent is its one Raft server: its ID is the
// agent's `Tags.id`, its address the leader's; plan Q102)
#[tokio::test]
async fn the_dev_agent_is_its_one_raft_server() {
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let r = request(agent.http_addr, "GET", "/v1/agent/members", "").await;
    let members: serde_json::Value = serde_json::from_str(body(&r)).unwrap();
    let r = request(
        agent.http_addr,
        "GET",
        "/v1/operator/raft/configuration",
        "",
    )
    .await;
    let raft: serde_json::Value = serde_json::from_str(body(&r)).unwrap();
    let server = &raft["Servers"][0];
    assert_eq!(raft["Servers"].as_array().unwrap().len(), 1);
    assert_eq!(server["ID"], members["Members"][0]["Tags"]["id"]);
    assert_eq!(server["Address"], agent.rpc_addr().to_string());
    assert_eq!(server["Node"], members["Members"][0]["Name"]);
    assert_eq!(server["Leader"], true);
    // Its group has a signing key from the start (ADR-0018).
    signing_key(&agent);
    let r = request(agent.http_addr, "GET", "/v1/operator/autopilot/health", "").await;
    let health: serde_json::Value = serde_json::from_str(body(&r)).unwrap();
    assert_eq!(health["Leader"], server["ID"]);
    assert_eq!(health["Servers"][0]["LastTerm"], 1);
    assert_eq!(health["Voters"][0], server["ID"]);
    agent.stop().await.unwrap();
}

// req: SNAP-001, BQ-1 (a blocking read waiting on the jobs answers once a
// restore commits, at the restored table's index; plan Q101)
#[tokio::test]
async fn restore_wakes_blocking_queries() {
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let addr = agent.http_addr;
    let waiting =
        tokio::spawn(async move { request(addr, "GET", "/v1/jobs?index=1&wait=30s", "").await });
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let snap = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/wire/rpc/nomad-2.0.7/snapshot.snap"
    ))
    .unwrap();
    let r = request_bytes(addr, "PUT", "/v1/operator/snapshot", &snap).await;
    assert!(r.starts_with("HTTP/1.1 200"), "{r}");
    let r = tokio::time::timeout(std::time::Duration::from_secs(5), waiting)
        .await
        .expect("woken by the restore")
        .unwrap();
    assert!(r.to_ascii_lowercase().contains("x-nomad-index: 46"), "{r}");
    agent.stop().await.unwrap();
}

/// The body of an answer to `request_bytes`, as bytes.
async fn answer_bytes(
    addr: std::net::SocketAddr,
    method: &str,
    path: &str,
    body: &[u8],
) -> (String, Vec<u8>) {
    let mut s = TcpStream::connect(addr).await.unwrap();
    let head = format!(
        "{method} {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    s.write_all(head.as_bytes()).await.unwrap();
    s.write_all(body).await.unwrap();
    let mut out = Vec::new();
    s.read_to_end(&mut out).await.unwrap();
    let split = out.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let head = String::from_utf8_lossy(&out[..split]).into_owned();
    (head, out[split + 4..].to_vec())
}

// req: SNAP-001, SNAP-002 (over a socket: a save restores into the same
// agent and the jobs it held are unchanged; the Raft configuration names
// the agent; plan Q99–Q103)
#[tokio::test]
async fn snapshot_routes_over_a_socket() {
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let addr = agent.http_addr;
    let snap = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/wire/rpc/nomad-2.0.7/snapshot.snap"
    ))
    .unwrap();
    let (head, _) = answer_bytes(addr, "PUT", "/v1/operator/snapshot", &snap).await;
    assert!(head.starts_with("HTTP/1.1 200"), "{head}");
    let jobs = body(&request(addr, "GET", "/v1/jobs", "").await).to_owned();
    let (head, saved) = answer_bytes(addr, "GET", "/v1/operator/snapshot", b"").await;
    assert!(
        head.to_ascii_lowercase()
            .contains("content-type: application/x-gzip"),
        "{head}"
    );
    assert!(
        head.to_ascii_lowercase().contains("digest: sha-256="),
        "{head}"
    );
    let (head, _) = answer_bytes(addr, "POST", "/v1/operator/snapshot", &saved).await;
    assert!(head.starts_with("HTTP/1.1 200"), "{head}");
    assert_eq!(body(&request(addr, "GET", "/v1/jobs", "").await), jobs);
    let r = request(addr, "GET", "/v1/operator/raft/configuration", "").await;
    let raft: serde_json::Value = serde_json::from_str(body(&r)).unwrap();
    assert_eq!(raft["Servers"][0]["Address"], agent.rpc_addr().to_string());
    assert_eq!(raft["Index"], 0);
    agent.stop().await.unwrap();
}

// req: API-009 (over a socket: a job registered without a node has its
// evaluation blocked and, with its deployment, is running (plan Q119), and
// both forms of `/v1/metrics` say so with the agent's node name; plan
// Q107–Q110)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metrics_over_a_socket() {
    let args = AgentArgs {
        node: Some("metrics-node".into()),
        ..dev()
    };
    let agent = Agent::start(&args, Ports::ephemeral(), rng())
        .await
        .unwrap();
    let (addr, reader) = (agent.http_addr, agent.log().reader());
    call(addr, "PUT", "/v1/jobs", &register_body()).await;
    until(&reader, "an evaluation blocks", |s| {
        s.evals().any(|e| e.status == "blocked")
    })
    .await;
    let gauge = |v: &serde_json::Value, name: &str| {
        v["Gauges"]
            .as_array()
            .unwrap()
            .iter()
            .find(|g| g["Name"] == name)
            .unwrap_or_else(|| panic!("{name}"))
            .clone()
    };
    let json = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let v = call(addr, "GET", "/v1/metrics", "").await;
            // The blocked evaluation is written before the completion
            // that makes the job running (plan Q117, Q119).
            if gauge(&v, "nomad.nomad.blocked_evals.total_blocked")["Value"] == 1.0
                && gauge(&v, "nomad.nomad.job_status.running")["Value"] == 1.0
            {
                return v;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the leader tracks the blocked evaluation, the job runs");
    assert_eq!(gauge(&json, "nomad.nomad.job_status.running")["Value"], 1.0);
    assert_eq!(gauge(&json, "nomad.nomad.job_status.pending")["Value"], 0.0);
    assert_eq!(gauge(&json, "nomad.raft.peers")["Value"], 1.0);
    assert_eq!(
        gauge(&json, "nomad.raft.peers")["Labels"]["host"],
        "metrics-node"
    );
    let text = request(addr, "GET", "/v1/metrics?format=prometheus", "").await;
    assert!(
        text.to_ascii_lowercase().contains(
            "content-type: text/plain; version=0.0.4; charset=utf-8; escaping=underscores"
        ),
        "{text}"
    );
    // The text form has the same values as the JSON form.
    for line in [
        "nomad_nomad_job_status_running{host=\"metrics-node\"} 1\n",
        "nomad_nomad_blocked_evals_total_blocked{host=\"metrics-node\"} 1\n",
        "nomad_raft_peers{host=\"metrics-node\"} 1\n",
    ] {
        assert!(body(&text).contains(line), "{line} in {text}");
    }
    agent.stop().await.unwrap();
}

/// The lines of an event stream's body, read off `s` past the answer's
/// head, de-chunked when the head says chunked (Q111: ronin may chunk
/// where the reference closes the connection).
struct LineReader {
    s: tokio::io::BufReader<TcpStream>,
    chunked: bool,
    pending: Vec<u8>,
}

impl LineReader {
    /// Opens `GET path` on `addr` and reads the answer's head.
    async fn open(addr: std::net::SocketAddr, path: &str) -> (String, Self) {
        use tokio::io::AsyncBufReadExt as _;
        let mut s = TcpStream::connect(addr).await.unwrap();
        let req = format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n");
        s.write_all(req.as_bytes()).await.unwrap();
        let mut s = tokio::io::BufReader::new(s);
        let mut head = String::new();
        loop {
            let mut line = String::new();
            assert!(s.read_line(&mut line).await.unwrap() > 0, "{head}");
            if line == "\r\n" {
                break;
            }
            head.push_str(&line);
        }
        let chunked = head
            .to_ascii_lowercase()
            .contains("transfer-encoding: chunked");
        let reader = Self {
            s,
            chunked,
            pending: Vec::new(),
        };
        (head, reader)
    }

    /// Reads until the server closes the connection; whatever comes is
    /// dropped.
    async fn ends(&mut self) {
        let mut data = [0; 4096];
        while self.s.read(&mut data).await.unwrap() > 0 {}
    }

    /// The next line of the body, without its newline.
    async fn line(&mut self) -> String {
        use tokio::io::AsyncBufReadExt as _;
        loop {
            if let Some(at) = self.pending.iter().position(|b| *b == b'\n') {
                let rest = self.pending.split_off(at + 1);
                let line = std::mem::replace(&mut self.pending, rest);
                return String::from_utf8(line[..at].to_vec()).unwrap();
            }
            if self.chunked {
                let mut size = String::new();
                assert!(self.s.read_line(&mut size).await.unwrap() > 0, "ended");
                let size = usize::from_str_radix(size.trim(), 16).unwrap();
                assert!(size > 0, "the stream ended");
                let mut data = vec![0; size + 2];
                self.s.read_exact(&mut data).await.unwrap();
                data.truncate(size);
                self.pending.extend(data);
            } else {
                let mut data = [0; 4096];
                let n = self.s.read(&mut data).await.unwrap();
                assert!(n > 0, "the stream ended");
                self.pending.extend(&data[..n]);
            }
        }
    }
}

// req: API-007 (over a socket: a stream of the Job topic sends `{}` at
// once, then the frame of a registration; a client that hangs up leaves
// no subscriber, and the agent goes on answering; plan Q111, Q113)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn events_over_a_socket() {
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let addr = agent.http_addr;
    let broker = agent.log().events().expect("the dev agent has a broker");
    let (head, mut lines) = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        LineReader::open(addr, "/v1/event/stream?topic=Job"),
    )
    .await
    .expect("the answer's head within 5 s");
    assert!(head.starts_with("HTTP/1.1 200"), "{head}");
    assert!(
        head.to_ascii_lowercase()
            .contains("content-type: application/json"),
        "{head}"
    );
    let first = tokio::time::timeout(std::time::Duration::from_secs(5), lines.line())
        .await
        .expect("the first line within 5 s");
    assert_eq!(first, "{}");
    let registered = call(
        addr,
        "PUT",
        "/v1/jobs",
        &batch_body("first", 1, &serde_json::json!({})),
    )
    .await;
    let frame = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let line = lines.line().await;
            let frame: serde_json::Value = serde_json::from_str(&line).unwrap();
            let events = frame["Events"].as_array().cloned().unwrap_or_default();
            if events.iter().any(|e| e["Type"] == "JobRegistered") {
                return frame;
            }
        }
    })
    .await
    .expect("the JobRegistered frame within 5 s");
    assert_eq!(frame["Index"], registered["JobModifyIndex"], "{frame}");
    let event = &frame["Events"][0];
    assert_eq!(event["Topic"], "Job", "{frame}");
    assert_eq!(event["Key"], "first", "{frame}");
    assert_eq!(event["Namespace"], "default", "{frame}");
    assert_eq!(event["Payload"]["Job"]["ID"], "first", "{frame}");
    assert_eq!(broker.subscribers(), 1);
    drop(lines);
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while broker.subscribers() > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the closed stream unsubscribes");
    let second = call(
        addr,
        "PUT",
        "/v1/jobs",
        &batch_body("second", 1, &serde_json::json!({})),
    )
    .await;
    assert!(second["EvalID"].is_string(), "{second}");
    agent.stop().await.unwrap();
}

/// A dev agent with an open event stream past its first `{}`.
async fn agent_with_a_stream() -> (Agent, LineReader) {
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let (head, mut lines) = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        LineReader::open(agent.http_addr, "/v1/event/stream"),
    )
    .await
    .expect("the answer's head within 5 s");
    assert!(head.starts_with("HTTP/1.1 200"), "{head}");
    let first = tokio::time::timeout(std::time::Duration::from_secs(5), lines.line())
        .await
        .expect("the first line within 5 s");
    assert_eq!(first, "{}");
    (agent, lines)
}

// req: API-007, ARC-1 (an open event stream does not hold the agent's
// shutdown: stopping ends the stream, and the connection closes)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_ends_open_event_streams() {
    let (agent, mut lines) = agent_with_a_stream().await;
    tokio::time::timeout(std::time::Duration::from_secs(5), agent.stop())
        .await
        .expect("the agent stops within 5 s")
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), lines.ends())
        .await
        .expect("the stream's connection closes");
}

// req: API-007, ARC-1 (a halted log ends the agent with an event stream
// open: the stream ends too)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_halted_log_ends_open_event_streams() {
    let (agent, mut lines) = agent_with_a_stream().await;
    agent.raft_log().halt("boom");
    let ended = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        ronin::agent::serve_until(
            agent,
            Box::pin(std::future::pending()),
            Box::pin(std::future::pending()),
        ),
    )
    .await
    .expect("the agent ends within 5 s");
    assert_eq!(ended, 1);
    tokio::time::timeout(std::time::Duration::from_secs(5), lines.ends())
        .await
        .expect("the stream's connection closes");
}

/// A connection to `addr` with a request that stays open: the server got its
/// `head` by now.
async fn left_open(addr: std::net::SocketAddr, head: &str) -> TcpStream {
    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(head.as_bytes()).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    s
}

/// The head of a blocking query for the jobs that waits for `wait`.
fn blocking_head(wait: &str) -> String {
    format!("GET /v1/jobs?index=1000&wait={wait} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
}

// req: ARC-1, BQ-1 (raft hardening plan, final review: no request in flight
// holds a halted agent for longer than a few seconds: neither a blocking
// query, which no write wakes any more, nor an upload that stalls, nor that of
// a restore)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_halted_log_ends_open_requests() {
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let addr = agent.http_addr;
    let upload = |path| format!("PUT {path} HTTP/1.1\r\nHost: x\r\nContent-Length: 100\r\n\r\n{{");
    let _open = [
        left_open(addr, &blocking_head("5m")).await,
        left_open(addr, &upload("/v1/jobs")).await,
        left_open(addr, &upload("/v1/operator/snapshot")).await,
    ];
    agent.raft_log().halt("boom");
    let ended = ronin::agent::serve_until(
        agent,
        Box::pin(std::future::pending()),
        Box::pin(std::future::pending()),
    );
    let ended = tokio::time::timeout(std::time::Duration::from_secs(15), ended).await;
    assert_eq!(ended.expect("the agent ends within 15 s"), 1);
}

// req: ARC-1, RFT-004 (raft hardening plan, final review: a halted agent says
// why at once, and once; then its Raft ends, so that another server can lead,
// and only then it waits for the requests in flight, which are still answered)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_halted_agent_says_why_and_ends_raft_first() {
    const ANSWERED: &str = "the request in flight is answered";
    if let Some(shown) = stderr_of("a_halted_agent_says_why_and_ends_raft_first") {
        let (before, _) = shown.split_once(ANSWERED).unwrap();
        let why = "ronin agent: the log halted: boom\n";
        assert!(before.contains(why), "{shown}");
        assert_eq!(shown.matches("boom").count(), 1, "{shown}");
        assert!(!shown.contains("raft: "), "{shown}");
        return;
    }
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let log = agent.raft_log();
    let mut open = left_open(agent.http_addr, &blocking_head("2s")).await;
    let answer = tokio::spawn(async move {
        let mut out = String::new();
        open.read_to_string(&mut out).await.unwrap();
        eprintln!("{ANSWERED}");
        out
    });
    log.halt("boom");
    let ended = tokio::spawn(ronin::agent::serve_until(
        agent,
        Box::pin(std::future::pending()),
        Box::pin(std::future::pending()),
    ));
    let mut metrics = log.raft().metrics();
    let raft = metrics.wait_for(|m| m.running_state.is_err());
    tokio::time::timeout(std::time::Duration::from_secs(10), raft)
        .await
        .expect("Raft ends")
        .unwrap();
    assert!(!answer.is_finished(), "Raft ends before the drain does");
    let answer = answer.await.unwrap();
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    assert_eq!(ended.await.unwrap(), 1);
}

// req: ARC-1 (request limits plan, Task 2: the 3 s for the requests in flight
// begin with the halt, not once Raft has ended: its core may be busy, here for
// 8 s)
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_busy_raft_does_not_put_off_the_drain_after_a_halt() {
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let _open = left_open(agent.http_addr, &blocking_head("5m")).await;
    let log = agent.raft_log();
    let (busy, is_busy) = tokio::sync::oneshot::channel();
    log.raft().external_request(move |_| {
        busy.send(()).unwrap();
        std::thread::sleep(std::time::Duration::from_secs(8));
    });
    is_busy.await.unwrap();
    log.halt("boom");
    let ended = ronin::agent::serve_until(
        agent,
        Box::pin(std::future::pending()),
        Box::pin(std::future::pending()),
    );
    let ended = tokio::time::timeout(std::time::Duration::from_secs(10), ended).await;
    assert_eq!(ended.expect("the drain ran while Raft was busy"), 1);
}

// req: ARC-1 (request limits plan, Task 2: a halt during an ordinary stop is
// noticed: the agent says why, cuts the drain and exits 1)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_halt_during_a_stop_is_noticed() {
    if let Some(shown) = stderr_of("a_halt_during_a_stop_is_noticed") {
        let why = "ronin agent: the log halted: boom\n";
        assert_eq!(shown.matches(why).count(), 1, "{shown}");
        return;
    }
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let _open = left_open(agent.http_addr, &blocking_head("5m")).await;
    let log = agent.raft_log();
    let ended = tokio::spawn(ronin::agent::serve_until(
        agent,
        Box::pin(async {}),
        Box::pin(std::future::pending()),
    ));
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(!ended.is_finished(), "it waits for the request in flight");
    log.halt("boom");
    let ended = tokio::time::timeout(std::time::Duration::from_secs(15), ended).await;
    assert_eq!(ended.expect("the agent ends within 15 s").unwrap(), 1);
}

// req: ARC-1 (request limits plan, Task 2: the first stop signal after a halt
// ends the agent, though requests are in flight)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_first_signal_after_a_halt_ends_the_agent() {
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let _open = left_open(agent.http_addr, &blocking_head("5m")).await;
    agent.raft_log().halt("boom");
    let signal = tokio::time::sleep(std::time::Duration::from_millis(500));
    let ended =
        ronin::agent::serve_until(agent, Box::pin(signal), Box::pin(std::future::pending()));
    // Before the 3 s of the drain are over.
    let ended = tokio::time::timeout(std::time::Duration::from_millis(2500), ended).await;
    assert_eq!(ended.expect("the signal ends it"), 1);
}

// req: API-002 (the dev agent's scheduler workers over a socket: it leads,
// so the older of two workers is paused; an unchanged update keeps them,
// another replaces them; plan Q122, Q123, recorded `system.toml`)
#[tokio::test]
async fn scheduler_workers_over_a_socket() {
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let addr = agent.http_addr;
    let json = |r: &str| -> serde_json::Value { serde_json::from_str(body(r)).unwrap() };
    let config = "/v1/agent/schedulers/config";
    let r = request(addr, "GET", config, "").await;
    let cpus = std::thread::available_parallelism().unwrap().get();
    assert_eq!(json(&r)["num_schedulers"], cpus, "{r}");

    let all = r#"{"num_schedulers":2,"enabled_schedulers":["service","batch","system","sysbatch","_core"]}"#;
    let r = request(addr, "PUT", config, all).await;
    assert!(r.starts_with("HTTP/1.1 200"), "{r}");
    assert_eq!(json(&r)["num_schedulers"], 2, "{r}");
    let workers = |r: &str| -> Vec<(String, String, String)> {
        json(r)["schedulers"]
            .as_array()
            .unwrap()
            .iter()
            .map(|w| {
                let s = |k: &str| w[k].as_str().unwrap().to_owned();
                (s("id"), s("status"), s("workload_status"))
            })
            .collect()
    };
    let two = workers(&request(addr, "GET", "/v1/agent/schedulers", "").await);
    assert_eq!(two.len(), 2);
    assert_eq!((two[0].1.as_str(), two[0].2.as_str()), ("Paused", "Paused"));
    assert_eq!(
        (two[1].1.as_str(), two[1].2.as_str()),
        ("Started", "WaitingToDequeue")
    );

    let reordered = r#"{"num_schedulers":2,"enabled_schedulers":["_core","sysbatch","system","batch","service"]}"#;
    let r = request(addr, "PUT", config, reordered).await;
    assert_eq!(
        json(&r)["enabled_schedulers"],
        serde_json::json!(["service", "batch", "system", "sysbatch", "_core"])
    );
    let same = workers(&request(addr, "GET", "/v1/agent/schedulers", "").await);
    assert_eq!(same, two);

    let r = request(
        addr,
        "PUT",
        config,
        r#"{"num_schedulers":2,"enabled_schedulers":["service","_core"]}"#,
    )
    .await;
    assert_eq!(
        json(&r)["enabled_schedulers"],
        serde_json::json!(["service", "_core"])
    );
    let r = request(addr, "GET", "/v1/agent/schedulers", "").await;
    assert_eq!(
        json(&r)["schedulers"][0]["enabled_schedulers"],
        serde_json::json!(["service", "_core"])
    );
    let replaced = workers(&r);
    assert!(replaced.iter().all(|w| two.iter().all(|t| t.0 != w.0)));

    let r = request(
        addr,
        "PUT",
        config,
        r#"{"num_schedulers":0,"enabled_schedulers":["_core"]}"#,
    )
    .await;
    assert!(r.starts_with("HTTP/1.1 200"), "{r}");
    let answer = json(&r);
    assert_eq!(
        answer["enabled_schedulers"],
        serde_json::json!(["_core"]),
        "{r}"
    );
    assert_eq!(answer["num_schedulers"], 0, "{r}");
    assert!(
        answer["server_id"].as_str().unwrap().ends_with(".global"),
        "{r}"
    );
    // The read agrees with the answer.
    assert_eq!(json(&request(addr, "GET", config, "").await), answer);
    let r = request(addr, "GET", "/v1/agent/schedulers", "").await;
    assert_eq!(json(&r)["schedulers"], serde_json::json!([]), "{r}");
    agent.stop().await.unwrap();
}

/// `stats.raft` of `/v1/agent/self`.
async fn raft_stats(addr: std::net::SocketAddr) -> serde_json::Value {
    call(addr, "GET", "/v1/agent/self", "").await["stats"]["raft"].clone()
}

/// A `stats.raft` number.
fn stat(raft: &serde_json::Value, key: &str) -> u64 {
    raft[key].as_str().unwrap().parse().unwrap()
}

// req: RFT-003 (the dev agent's writes go through its Raft log on redb)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_dev_agent_writes_through_raft() {
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let addr = agent.http_addr;
    let registered = call(addr, "PUT", "/v1/jobs", &register_body()).await;
    let index = registered["JobModifyIndex"].as_u64().unwrap();
    // openraft publishes the apply in its metrics just after the machine
    // answered the writer.
    agent
        .raft_log()
        .raft()
        .wait(Some(std::time::Duration::from_secs(5)))
        .applied_index_at_least(Some(index), "the metrics show the write")
        .await
        .unwrap();
    let raft = raft_stats(addr).await;
    assert_eq!(raft["logstore_backend"], "ronin-redb");
    assert_eq!(raft["state"], "Leader");
    assert_eq!(agent.raft_log().raft().metrics().borrow().id, 1, "node 1");
    assert!(stat(&raft, "applied_index") >= index, "{raft}");
    agent.stop().await.unwrap();
}

// req: RFT-006 (agent/self reports Raft's own numbers)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn agent_self_reports_raft_metrics() {
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let addr = agent.http_addr;
    call(addr, "PUT", "/v1/jobs", &register_body()).await;
    // The scheduler may commit while agent/self is read: its numbers lie
    // between the metrics before and after the read.
    let log = agent.raft_log();
    let metrics = || {
        let m = log.raft().metrics().borrow().clone();
        let last_log = log.raft().data_metrics().borrow().last_log.unwrap();
        let applied = m.last_applied.unwrap().index;
        // Committed lies between what was applied and the last entry.
        [
            ("term", m.current_term, m.current_term),
            ("applied_index", applied, applied),
            ("commit_index", applied, last_log.index),
            ("last_log_index", last_log.index, last_log.index),
            (
                "last_log_term",
                last_log.leader_id.term,
                last_log.leader_id.term,
            ),
        ]
    };
    let before = metrics();
    let raft = raft_stats(addr).await;
    // The commit index comes from openraft's state, which its metrics follow.
    log.raft()
        .wait(Some(std::time::Duration::from_secs(5)))
        .log_index_at_least(Some(stat(&raft, "commit_index")), "the metrics follow")
        .await
        .unwrap();
    let after = metrics();
    for ((key, low, _), (_, _, high)) in before.into_iter().zip(after) {
        let got = stat(&raft, key);
        assert!(
            (low..=high).contains(&got),
            "{key}: {got} not in {low}..={high}"
        );
    }
    assert_eq!(raft["num_peers"], "0");
    let rpc = agent.rpc_addr().to_string();
    let me = call(addr, "GET", "/v1/agent/members", "").await;
    let id = me["Members"][0]["Tags"]["id"].as_str().unwrap();
    assert_eq!(
        raft["latest_configuration"],
        format!("[{{Suffrage:Voter ID:{id} Address:{rpc}}}]")
    );
    assert_eq!(call(addr, "GET", "/v1/status/leader", "").await, rpc);
    agent.stop().await.unwrap();
}

// req: RFT-003 (03 §3: the agent stops its Raft and removes its data)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_agent_stops_cleanly() {
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let dir = agent.data_dir().to_path_buf();
    assert!(dir.join("server/raft.db").exists());
    let log = agent.raft_log();
    tokio::time::timeout(std::time::Duration::from_secs(5), agent.stop())
        .await
        .expect("the agent stops within 5 s")
        .unwrap();
    assert!(!dir.exists(), "the data directory is gone");
    let m = log.raft().metrics().borrow().clone();
    assert!(m.running_state.is_err(), "the Raft stopped");
}

// req: RFT-006 (another member shows in the configuration under its Raft
// node ID; a learner is no voter and no peer)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_learner_shows_in_the_configuration() {
    use kiyome_raft::openraft::BasicNode;
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let addr = agent.http_addr;
    // Loopback, refused: nothing is replicated to it.
    agent
        .raft_log()
        .raft()
        .add_learner(2, BasicNode::new("127.0.0.1:1"), false)
        .await
        .unwrap();
    // The metrics show the new membership a moment after the commit.
    agent
        .raft_log()
        .raft()
        .wait(Some(std::time::Duration::from_secs(5)))
        .metrics(
            |m| m.membership_config.membership().get_node(&2).is_some(),
            "the learner is a member",
        )
        .await
        .unwrap();
    let raft = call(addr, "GET", "/v1/operator/raft/configuration", "").await;
    let learner = &raft["Servers"][1];
    assert_eq!(
        (&learner["ID"], &learner["Node"], &learner["Address"]),
        (&"2".into(), &"127.0.0.1:1".into(), &"127.0.0.1:1".into())
    );
    assert_eq!(
        (&learner["Voter"], &learner["Leader"]),
        (&false.into(), &false.into())
    );
    let stats = raft_stats(addr).await;
    assert_eq!(stats["num_peers"], "0");
    assert!(
        stats["latest_configuration"]
            .as_str()
            .unwrap()
            .ends_with(" {Suffrage:Nonvoter ID:2 Address:127.0.0.1:1}]"),
        "{stats}"
    );
    assert_eq!(
        call(addr, "GET", "/v1/status/peers", "").await,
        serde_json::json!([agent.rpc_addr().to_string()])
    );
    agent.stop().await.unwrap();
}

/// `GET path` on `agent` as JSON.
async fn json_at(agent: &Agent, path: &str) -> serde_json::Value {
    serde_json::from_str(body(&request(agent.http_addr, "GET", path, "").await)).unwrap()
}

// req: WIRE-003, WIRE-008 (the agent runs the server pool; members lists it
// with the server tags and the recorded protocol versions)
#[tokio::test]
async fn the_agent_lists_itself_from_the_pool() {
    let args = AgentArgs {
        node: Some("n1".into()),
        ..dev()
    };
    let agent = Agent::start(&args, Ports::ephemeral(), rng())
        .await
        .unwrap();
    let v = json_at(&agent, "/v1/agent/members").await;
    let members = v["Members"].as_array().unwrap();
    assert_eq!(members.len(), 1, "{v}");
    let m = &members[0];
    assert_eq!(m["Name"], "n1.global");
    assert_eq!(m["Addr"], "127.0.0.1");
    assert_eq!(m["Port"], agent.serf_addr().port());
    assert_eq!(m["Status"], "alive");
    let id = m["Tags"]["id"].as_str().unwrap();
    assert_eq!(id.len(), 36);
    let tags = serde_json::json!({
        "role": "nomad", "region": "global", "dc": "dc1", "build": "2.0.7",
        "revision": option_env!("RONIN_REVISION").unwrap_or_default(), "id": id,
        "rpc_addr": "127.0.0.1", "port": agent.rpc_addr().port().to_string(), "vsn": "1", "raft_vsn": "3",
        "expect": "1", "bootstrap": "1",
    });
    assert_eq!(m["Tags"], tags);
    let vsn = ["ProtocolMin", "ProtocolMax", "ProtocolCur"].map(|k| m[k].as_u64().unwrap());
    assert_eq!(vsn, [1, 5, 2]);
    let vsn = ["DelegateMin", "DelegateMax", "DelegateCur"].map(|k| m[k].as_u64().unwrap());
    assert_eq!(vsn, [2, 5, 4]);
    // agent/self reports the same member.
    assert_eq!(json_at(&agent, "/v1/agent/self").await["member"], *m);
    agent.stop().await.unwrap();
}

// req: WIRE-003 (two agents join one pool)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_agents_see_each_other_after_a_join() {
    let named = |n: &str| AgentArgs {
        node: Some(n.into()),
        ..dev()
    };
    let a = Agent::start(&named("a"), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let b = Agent::start(&named("b"), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let joined = b.membership().join(vec![a.serf_addr().to_string()]).await;
    assert_eq!(joined, Ok(1));
    for agent in [&a, &b] {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let v = json_at(agent, "/v1/agent/members").await;
                let mut seen: Vec<String> = v["Members"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|m| format!("{} {}", m["Name"], m["Status"]))
                    .collect();
                seen.sort();
                if seen == [r#""a.global" "alive""#, r#""b.global" "alive""#] {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("both agents list both members within 5 s");
    }
    b.stop().await.unwrap();
    let pruned = a.membership().force_leave("b.global".into(), true).await;
    assert_eq!(pruned, Ok(()));
    let itself = a.membership().force_leave("a.global".into(), false).await;
    assert!(itself.is_err(), "{itself:?}");
    let refused = a.membership().join(vec!["127.0.0.1:1".into()]).await;
    assert!(refused.is_err(), "{refused:?}");
    a.stop().await.unwrap();
}

// req: WIRE-003 (a stopped agent frees its serf port at once)
#[tokio::test]
async fn the_agent_releases_its_gossip_port() {
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let ports = Ports {
        http: 0,
        rpc: 0,
        serf: agent.serf_addr().port(),
    };
    let membership = agent.membership();
    agent.stop().await.unwrap();
    // The routes' handle outlives the pool and reports it gone.
    assert_eq!(membership.members(), []);
    let gone = "the gossip pool stopped".to_owned();
    let joined = membership.join(vec!["127.0.0.1:1".into()]).await;
    assert_eq!(joined, Err(gone.clone()));
    assert_eq!(membership.force_leave("x".into(), false).await, Err(gone));
    let again = Agent::start(&dev(), ports, rng()).await.unwrap();
    assert_eq!(again.serf_addr().port(), ports.serf);
    again.stop().await.unwrap();
}

// req: WIRE-003 (a call in flight keeps the pool until it ends; the stop
// does not wait for it)
#[tokio::test]
async fn a_call_in_flight_does_not_hold_the_stop() {
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let in_flight = agent.membership().join(vec!["127.0.0.1:1".into()]);
    tokio::time::timeout(std::time::Duration::from_secs(5), agent.stop())
        .await
        .expect("the agent stops within 5 s")
        .unwrap();
    drop(in_flight);
}

// req: WIRE-003 (a taken serf port fails the start, naming the address)
#[tokio::test]
async fn a_taken_serf_port_fails_the_start() {
    let taken = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let addr = taken.local_addr().unwrap();
    let ports = Ports {
        http: 0,
        rpc: 0,
        serf: addr.port(),
    };
    let err = Agent::start(&dev(), ports, rng()).await.unwrap_err();
    assert!(format!("{err:#}").contains(&addr.to_string()), "{err:#}");
}

// req: WIRE-006 (an -encrypt key that is no base64 key fails the start)
#[tokio::test]
async fn an_invalid_encrypt_key_fails_the_start() {
    let args = AgentArgs {
        encrypt: Some("abc".into()),
        ..dev()
    };
    let err = Agent::start(&args, Ports::ephemeral(), rng())
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("invalid -encrypt key"),
        "{err:#}"
    );
}

// req: WIRE-003 (the default ports, as the configuration docs name them)
#[test]
fn the_default_ports() {
    let ports = Ports::default();
    assert_eq!((ports.http, ports.rpc, ports.serf), (4646, 4647, 4648));
    let ports = Ports::ephemeral();
    assert_eq!((ports.http, ports.rpc, ports.serf), (0, 0, 0));
}

// req: WIRE-006 (gossip in plaintext beyond loopback is warned about)
#[test]
fn the_plaintext_warning() {
    let lan: std::net::IpAddr = "192.0.2.1".parse().unwrap();
    assert_eq!(
        plaintext_warning(lan, false).as_deref(),
        Some("gossip on 192.0.2.1 is not encrypted; set -encrypt\n")
    );
    assert_eq!(plaintext_warning(lan, true), None);
    assert_eq!(plaintext_warning("127.0.0.1".parse().unwrap(), false), None);
    assert_eq!(plaintext_warning("::1".parse().unwrap(), false), None);
}

/// The recorded response of `scenario`'s `step` (`fixtures/api/recorded`).
fn recorded(scenario: &str, step: &str) -> serde_json::Value {
    let path = format!(
        "{}/../../fixtures/api/recorded/{scenario}.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let rec: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    rec["steps"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == step)
        .unwrap()["response"]
        .clone()
}

/// The status code of a raw response.
fn status(response: &str) -> u16 {
    response[9..12].parse().unwrap()
}

/// Waits up to `secs` seconds until `agent` lists exactly `want` as
/// `"<name> <status>"`, sorted.
async fn lists(agent: &Agent, want: &[&str], secs: u64) {
    let listed = tokio::time::timeout(std::time::Duration::from_secs(secs), async {
        loop {
            let v = json_at(agent, "/v1/agent/members").await;
            let mut seen: Vec<String> = v["Members"]
                .as_array()
                .unwrap()
                .iter()
                .map(|m| {
                    format!(
                        "{} {}",
                        m["Name"].as_str().unwrap(),
                        m["Status"].as_str().unwrap()
                    )
                })
                .collect();
            seen.sort();
            if seen == want {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    });
    if listed.await.is_err() {
        let v = json_at(agent, "/v1/agent/members").await;
        panic!("not {want:?} within {secs} s: {v}");
    }
}

fn named(n: &str) -> AgentArgs {
    AgentArgs {
        node: Some(n.into()),
        ..dev()
    }
}

// req: WIRE-003 (a join nobody answers reports the error in the recorded
// shape, and the member list stays as it was)
#[tokio::test]
async fn joining_nowhere_reports_the_error() {
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let before = json_at(&agent, "/v1/agent/members").await;
    let resp = request(
        agent.http_addr,
        "PUT",
        "/v1/agent/join?address=127.0.0.1:1",
        "",
    )
    .await;
    let want = recorded("agent", "join-nowhere");
    assert_eq!(u64::from(status(&resp)), want["status"].as_u64().unwrap());
    assert!(resp.contains("content-type: application/json"), "{resp}");
    let got: serde_json::Value = serde_json::from_str(body(&resp)).unwrap();
    let keys = |v: &serde_json::Value| v.as_object().unwrap().keys().cloned().collect::<Vec<_>>();
    assert_eq!(keys(&got), keys(&want["body"]));
    assert_eq!(got["num_joined"], want["body"]["num_joined"]);
    assert_eq!(got["warning"], want["body"]["warning"]);
    // Go's multierror text around the one address's failure.
    let error = got["error"].as_str().unwrap();
    assert!(
        error.starts_with("1 error occurred:\n\t* failed to join 127.0.0.1:1: "),
        "{error:?}"
    );
    assert!(error.ends_with("\n\n"), "{error:?}");
    assert_eq!(json_at(&agent, "/v1/agent/members").await, before);
    agent.stop().await.unwrap();
}

// req: WIRE-003 (force-leave of a node the pool does not know answers as
// recorded: 200 without a body)
#[tokio::test]
async fn force_leave_of_an_unknown_node() {
    let agent = Agent::start(&dev(), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let want = recorded("agent", "force-leave-unknown");
    let resp = request(
        agent.http_addr,
        "PUT",
        "/v1/agent/force-leave?node=nope",
        "",
    )
    .await;
    assert_eq!(u64::from(status(&resp)), want["status"].as_u64().unwrap());
    assert_eq!(body(&resp), "");
    assert!(
        !resp.to_ascii_lowercase().contains("content-type"),
        "{resp}"
    );
    agent.stop().await.unwrap();
}

// req: WIRE-003 (over HTTP: B joins A; B stops, A force-leaves it with
// prune and lists itself alone)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_join_then_force_leave_with_prune_drops_the_member() {
    let a = Agent::start(&named("a"), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let b = Agent::start(&named("b"), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let path = format!("/v1/agent/join?address={}", a.serf_addr());
    let joined = request(b.http_addr, "PUT", &path, "").await;
    let joined: serde_json::Value = serde_json::from_str(body(&joined)).unwrap();
    assert_eq!(
        joined,
        serde_json::json!({"error": "", "num_joined": 1, "warning": ""})
    );
    lists(&a, &["a.global alive", "b.global alive"], 5).await;
    b.stop().await.unwrap();
    let resp = request(
        a.http_addr,
        "PUT",
        "/v1/agent/force-leave?node=b.global&prune=true",
        "",
    )
    .await;
    assert_eq!(status(&resp), 200, "{resp}");
    lists(&a, &["a.global alive"], 10).await;
    a.stop().await.unwrap();
}

// req: WIRE-003 (a stopped agent leaves: its peer lists it as left)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stopped_agent_shows_left() {
    let a = Agent::start(&named("a"), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let b = Agent::start(&named("b"), Ports::ephemeral(), rng())
        .await
        .unwrap();
    assert_eq!(
        b.membership().join(vec![a.serf_addr().to_string()]).await,
        Ok(1)
    );
    lists(&a, &["a.global alive", "b.global alive"], 5).await;
    b.stop().await.unwrap();
    lists(&a, &["a.global alive", "b.global left"], 5).await;
    a.stop().await.unwrap();
}

/// A single server (`-bootstrap-expect=1`) on loopback, keeping its state
/// in `dir`.
fn server(dir: &std::path::Path) -> AgentArgs {
    AgentArgs {
        server: true,
        data_dir: Some(dir.to_str().unwrap().into()),
        bootstrap_expect: 1,
        bind: Some("127.0.0.1".into()),
        ..AgentArgs::default()
    }
}

// req: RFT-003 (a server keeps its state and its identity in its data dir)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_single_server_keeps_its_state_across_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let agent = Agent::start(&server(dir.path()), own_ports(), rng())
        .await
        .unwrap();
    let id = json_at(&agent, "/v1/agent/self").await["member"]["Tags"]["id"].clone();
    assert_eq!(id.as_str().unwrap().len(), 36, "{id}");
    assert_eq!(
        json_at(&agent, "/v1/agent/self").await["config"]["DevMode"],
        false
    );
    // It made the signing key before it served (ADR-0018).
    let key = signing_key(&agent);
    call(agent.http_addr, "PUT", "/v1/jobs", &register_body()).await;
    // The Raft membership keeps the address, so the restart keeps the port.
    let rpc = agent.rpc_addr().port();
    agent.stop().await.unwrap();
    let node_id = std::fs::read_to_string(dir.path().join("server/node-id")).unwrap();
    assert_eq!(node_id.trim(), id.as_str().unwrap());
    let ports = Ports {
        rpc,
        ..Ports::ephemeral()
    };
    let args = server(dir.path());
    let again = once_closed(|| Agent::start(&args, ports, rng())).await;
    let job = call(again.http_addr, "GET", "/v1/job/fixture-jobs", "").await;
    assert_eq!(job["ID"], "fixture-jobs");
    assert_eq!(
        json_at(&again, "/v1/agent/self").await["member"]["Tags"]["id"],
        id
    );
    let leader = request(again.http_addr, "GET", "/v1/status/leader", "").await;
    assert_eq!(body(&leader), format!("\"{}\"", again.rpc_addr()));
    assert_eq!(signing_key(&again), key);
    again.stop().await.unwrap();
}

/// The signing key of `agent`'s group, which reads as one.
fn signing_key(agent: &Agent) -> Vec<u8> {
    let state = agent.log().reader().snapshot();
    let key = state.signing_key().expect("a key").as_bytes().to_vec();
    ronin_identity::SigningKey::from_pkcs8(&key).unwrap();
    key
}

/// The register request of job `id` whose task's `Config` holds `lists` lists
/// inside each other.
fn deep_body(id: &str, lists: usize) -> String {
    let deep = format!("{}{}", "[".repeat(lists), "]".repeat(lists));
    format!(
        r#"{{"Job":{{"ID":"{id}","Name":"{id}","Type":"service","Datacenters":["dc1"],
            "TaskGroups":[{{"Name":"g","Count":1,"Tasks":[
                {{"Name":"t","Driver":"mock","Config":{{"deep":{deep}}}}}]}}]}}}}"#
    )
}

// req: API-003, SNAP-001, ARC-6 (request limits, Task 5: what a request may nest
// can be read again: in each answer, in the log and in a snapshot)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_deepest_job_is_read_again() {
    let dir = tempfile::tempdir().unwrap();
    let args = server(dir.path());
    let agent = Agent::start(&args, own_ports(), rng()).await.unwrap();
    let addr = agent.http_addr;
    let mut lists = 1000;
    loop {
        let r = request(addr, "PUT", "/v1/jobs", &deep_body("deep", lists)).await;
        if status(&r) == 200 {
            break;
        }
        assert_eq!(status(&r), 400, "{lists}: {r}");
        lists -= 1;
    }
    assert_eq!(lists, 94);
    let reads = [
        "/v1/job/deep",
        "/v1/job/deep/versions?diffs=true",
        "/v1/job/deep/evaluations",
    ];
    let config = async |addr| {
        for path in reads {
            let r = request(addr, "GET", path, "").await;
            let read = serde_json::from_str::<serde_json::Value>(body(&r));
            assert!(read.is_ok(), "{path}: {read:?}");
        }
        let job = call(addr, "GET", "/v1/job/deep", "").await;
        job["TaskGroups"][0]["Tasks"][0]["Config"].to_string()
    };
    let before = config(addr).await;
    assert_eq!(before.matches('[').count(), lists);
    let stream = "/v1/event/stream?index=1&topic=Job:deep";
    let mut events = TcpStream::connect(addr).await.unwrap();
    let head = format!("GET {stream} HTTP/1.1\r\nHost: x\r\n\r\n");
    events.write_all(head.as_bytes()).await.unwrap();
    let mut events = tokio::io::BufReader::new(events);
    let mut event = String::new();
    while !event.contains("deep") {
        event.clear();
        events.read_line(&mut event).await.unwrap();
    }
    assert!(serde_json::from_str::<serde_json::Value>(&event).is_ok());
    drop(events);
    // Another version, whose diff has the lists, and a plan of a third.
    let other = deep_body("deep", lists).replace("deep\":", "other\":");
    call(addr, "PUT", "/v1/jobs", &other).await;
    call(addr, "PUT", "/v1/jobs", &deep_body("deep", lists)).await;
    let plan = other.replacen('{', r#"{"Diff":true,"#, 1);
    call(addr, "PUT", "/v1/job/deep/plan", &plan).await;
    assert_eq!(config(addr).await, before);

    let rpc = agent.rpc_addr().port();
    agent.stop().await.unwrap();
    let ports = Ports {
        rpc,
        ..Ports::ephemeral()
    };
    let again = once_closed(|| Agent::start(&args, ports, rng())).await;
    let addr = again.http_addr;
    assert_eq!(config(addr).await, before, "from the log");
    let (_, saved) = answer_bytes(addr, "GET", "/v1/operator/snapshot", b"").await;
    let (head, why) = answer_bytes(addr, "PUT", "/v1/operator/snapshot", &saved).await;
    let why = String::from_utf8_lossy(&why);
    assert!(head.starts_with("HTTP/1.1 200"), "{head} {why}");
    assert_eq!(config(addr).await, before, "from a save");
    again.stop().await.unwrap();
}

// req: RFT-003 (the node ID is created once, then read; a malformed one
// fails, naming the file)
#[test]
fn the_node_id_is_created_once() {
    let dir = tempfile::tempdir().unwrap();
    let id = read_or_create_node_id(dir.path()).unwrap();
    assert_eq!(read_or_create_node_id(dir.path()).unwrap(), id);
    let file = dir.path().join("server/node-id");
    std::fs::write(&file, "not-a-uuid").unwrap();
    let err = read_or_create_node_id(dir.path()).unwrap_err();
    assert!(
        format!("{err:#}").contains(file.to_str().unwrap()),
        "{err:#}"
    );
    // A file that cannot be read.
    std::fs::remove_file(&file).unwrap();
    std::fs::create_dir(&file).unwrap();
    let err = read_or_create_node_id(dir.path()).unwrap_err();
    assert!(
        format!("{err:#}").contains(file.to_str().unwrap()),
        "{err:#}"
    );
    // One that is no text is never replaced.
    std::fs::remove_dir(&file).unwrap();
    std::fs::write(&file, [0xff]).unwrap();
    assert!(read_or_create_node_id(dir.path()).is_err());
    assert_eq!(std::fs::read(&file).unwrap(), [0xff]);
    std::fs::remove_file(&file).unwrap();
    // Nor is a link to a file that is not there, say on a disk not mounted.
    let gone = dir.path().join("gone/node-id");
    std::os::unix::fs::symlink(&gone, &file).unwrap();
    let err = read_or_create_node_id(dir.path()).unwrap_err();
    assert!(
        format!("{err:#}").contains(file.to_str().unwrap()),
        "{err:#}"
    );
    assert_eq!(std::fs::read_link(&file).unwrap(), gone);
    std::fs::remove_file(&file).unwrap();
    // Or not written: its temporary file cannot be.
    std::fs::create_dir(dir.path().join("server/node-id.tmp")).unwrap();
    let err = read_or_create_node_id(dir.path()).unwrap_err();
    assert!(
        format!("{err:#}").contains(file.to_str().unwrap()),
        "{err:#}"
    );
}

// req: RFT-002, RFT-003 (a server whose node ID is gone beside its raft.db
// takes no new one: it would vote as another server with the old log. Before
// the first snapshot that log is all there is of a lone server's state)
#[test]
fn a_lost_node_id_is_not_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let server = dir.path().join("server");
    std::fs::create_dir(&server).unwrap();
    std::fs::write(server.join("raft.db"), b"a log").unwrap();
    let err = read_or_create_node_id(dir.path()).unwrap_err();
    assert_eq!(
        format!("{err:#}"),
        format!(
            "{} is missing, but {db} is there: this server has lost its ID. If this was the only \
             server of its group, first copy {db} elsewhere: it may hold the only copy of the \
             state, or of the last writes. Put the lost node-id back, or delete the whole server \
             directory to start as a new server",
            server.join("node-id").display(),
            db = server.join("raft.db").display()
        )
    );
    assert!(!server.join("node-id").exists());
}

// req: RFT-002, RFT-003 (raft hardening plan, final review: a lone server that
// lost only its node ID comes back with its state once the old UUID is written
// into the file by hand, as gossip.md, "Lost Raft state", says)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_noted_node_id_brings_a_lone_server_back() {
    let dir = tempfile::tempdir().unwrap();
    let (args, ports) = (server(dir.path()), own_ports());
    let start = || Agent::start(&args, ports, rng());
    let agent = start().await.unwrap();
    call(agent.http_addr, "PUT", "/v1/jobs", &register_body()).await;
    let members = json_at(&agent, "/v1/agent/members").await;
    let id = members["Members"][0]["Tags"]["id"].as_str().unwrap();
    agent.stop().await.unwrap();
    let file = dir.path().join("server/node-id");
    std::fs::remove_file(&file).unwrap();
    let why = start().await.unwrap_err().to_string();
    assert!(why.contains("this server has lost its ID"), "{why}");
    std::fs::write(&file, format!("{id}\n")).unwrap();
    let again = once_closed(start).await;
    let job = call(again.http_addr, "GET", "/v1/job/fixture-jobs", "").await;
    assert_eq!(job["ID"], "fixture-jobs");
    again.stop().await.unwrap();
}

// req: RFT-003 (a taken RPC port fails a server's start, naming it; a
// server runs until its shutdown)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_taken_rpc_port_fails_the_start() {
    let dir = tempfile::tempdir().unwrap();
    let taken = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = taken.local_addr().unwrap();
    let ports = Ports {
        rpc: addr.port(),
        ..Ports::ephemeral()
    };
    let err = Agent::start(&server(dir.path()), ports, rng())
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains(&addr.to_string()), "{err:#}");
    let code = run_until(
        &server(dir.path()),
        Ports::ephemeral(),
        rng(),
        async {},
        std::future::pending(),
    )
    .await;
    assert_eq!(code, 0);
}

// req: RFT-003 (one agent per data dir: a second fails, naming it, and
// leaves the first's files alone)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_agent_on_the_same_data_dir_fails() {
    let dir = tempfile::tempdir().unwrap();
    let first = Agent::start(&server(dir.path()), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let node_id = std::fs::read(dir.path().join("server/node-id")).unwrap();
    let err = Agent::start(&server(dir.path()), Ports::ephemeral(), rng())
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains(dir.path().to_str().unwrap()),
        "{err:#}"
    );
    assert_eq!(
        std::fs::read(dir.path().join("server/node-id")).unwrap(),
        node_id
    );
    // The first still writes.
    call(first.http_addr, "PUT", "/v1/jobs", &register_body()).await;
    first.stop().await.unwrap();
}

// req: RFT-003 (the tests' restart waits for the log store an earlier agent
// of this process still holds)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_waits_for_the_store_to_close() {
    let dir = tempfile::tempdir().unwrap();
    let args = server(dir.path());
    let first = Agent::start(&args, Ports::ephemeral(), rng())
        .await
        .unwrap();
    let stop = async {
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        first.stop().await.unwrap();
    };
    let start = || Agent::start(&args, Ports::ephemeral(), rng());
    let (again, ()) = tokio::join!(once_closed(start), stop);
    again.stop().await.unwrap();
}

// req: RFT-003 (plan Q4: a server needs a data dir; neither flag is refused
// by the CLI)
#[tokio::test]
async fn server_mode_needs_a_data_dir() {
    let args = AgentArgs {
        data_dir: None,
        ..server(std::path::Path::new("unused"))
    };
    let err = Agent::start(&args, Ports::ephemeral(), rng())
        .await
        .unwrap_err();
    assert_eq!(format!("{err:#}"), "-server needs -data-dir");
}

// req: WIRE-008 (plan Q6: a wildcard bind has no address to advertise)
#[tokio::test]
async fn a_wildcard_bind_needs_an_advertise_address() {
    let dir = tempfile::tempdir().unwrap();
    for bind in [Some("0.0.0.0"), Some("::"), None] {
        let args = AgentArgs {
            bind: bind.map(Into::into),
            ..server(dir.path())
        };
        let err = Agent::start(&args, Ports::ephemeral(), rng())
            .await
            .unwrap_err();
        let ip = bind.unwrap_or("0.0.0.0");
        assert_eq!(
            format!("{err:#}"),
            format!("bind address {ip} needs an advertise address; set -bind to a specific IP")
        );
    }
}

// req: WIRE-008 (a server gossips its bound RPC port, the ronin marker and
// its bootstrap_expect)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_server_gossips_its_rpc_port_and_the_ronin_tag() {
    let dir = tempfile::tempdir().unwrap();
    let agent = Agent::start(&server(dir.path()), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let rpc = agent.rpc_addr();
    assert_ne!(rpc.port(), 0);
    assert_eq!(rpc.ip().to_string(), "127.0.0.1");
    let v = json_at(&agent, "/v1/agent/members").await;
    let tags = &v["Members"][0]["Tags"];
    assert_eq!(tags["port"], rpc.port().to_string(), "{v}");
    assert_eq!(tags["rpc_addr"], "127.0.0.1", "{v}");
    assert_eq!(tags["ronin"], "1", "{v}");
    assert_eq!(tags["expect"], "1", "{v}");
    assert_eq!(tags["bootstrap"], "1", "{v}");
    // The RPC listener serves Raft and the session and refuses other bytes.
    let mut s = TcpStream::connect(rpc).await.unwrap();
    s.write_all(&[0x01]).await.unwrap();
    let mut buf = Vec::new();
    s.read_to_end(&mut buf).await.unwrap();
    assert_eq!(buf, b"", "refused unanswered");
    // `stop` joins the listeners; the port may already serve another test.
    agent.stop().await.unwrap();
}

// req: WIRE-008, API-003 (with -bootstrap-expect above 1 the server waits
// to be added, and only gossips its expect; without a leader its status
// route is the recorded 500 `No cluster leader`)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_expecting_peers_waits() {
    let dir = tempfile::tempdir().unwrap();
    let args = AgentArgs {
        bootstrap_expect: 3,
        ..server(dir.path())
    };
    let agent = Agent::start(&args, Ports::ephemeral(), rng())
        .await
        .unwrap();
    let v = json_at(&agent, "/v1/agent/members").await;
    let tags = &v["Members"][0]["Tags"];
    assert_eq!(tags["expect"], "3", "{v}");
    assert_eq!(tags.get("bootstrap"), None, "{v}");
    let leader = request(agent.http_addr, "GET", "/v1/status/leader", "").await;
    assert_eq!(body(&leader), "No cluster leader");
    agent.stop().await.unwrap();
}

// req: WIRE-003 (-retry-join: a server joins through the given address,
// retrying until it answers)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retry_join_joins_once_the_peer_answers() {
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    // Held from the start: a port found free here may be taken by another
    // socket until the peer binds it.
    let door = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b = Agent::start(
        &AgentArgs {
            node: Some("b".into()),
            retry_join: vec![door.local_addr().unwrap().to_string()],
            retry_interval: std::time::Duration::from_millis(100),
            ..server(db.path())
        },
        Ports::ephemeral(),
        rng(),
    )
    .await
    .unwrap();
    // Nobody answers the first attempt.
    let first = tokio::time::timeout(std::time::Duration::from_secs(10), door.accept());
    drop(first.await.expect("b tries to join").unwrap());
    let a = Agent::start(
        &AgentArgs {
            node: Some("a".into()),
            ..server(da.path())
        },
        Ports::ephemeral(),
        rng(),
    )
    .await
    .unwrap();
    let peer = a.serf_addr();
    tokio::spawn(async move {
        while let Ok((mut from, _)) = door.accept().await {
            let mut to = TcpStream::connect(peer).await.unwrap();
            let _ = tokio::io::copy_bidirectional(&mut from, &mut to).await;
        }
    });
    lists(&a, &["a.global alive", "b.global alive"], 10).await;
    b.stop().await.unwrap();
    a.stop().await.unwrap();
}

/// A pool whose joins fail `fails` times, then succeed; it counts them.
#[derive(Debug, Default)]
struct Flaky {
    fails: usize,
    joins: std::sync::Mutex<Vec<Vec<String>>>,
}

impl ronin_http::Membership for Flaky {
    fn members(&self) -> Vec<ronin_http::GossipMember> {
        Vec::new()
    }

    fn join(
        &self,
        addrs: Vec<String>,
    ) -> ronin_server::worker::BoxFuture<'static, Result<usize, String>> {
        let mut joins = self.joins.lock().unwrap();
        joins.push(addrs);
        let failed = joins.len() <= self.fails;
        Box::pin(std::future::ready(if failed {
            Err("1 error occurred:\n\t* failed to join x: refused\n\n".into())
        } else {
            Ok(1)
        }))
    }

    fn force_leave(
        &self,
        _: String,
        _: bool,
    ) -> ronin_server::worker::BoxFuture<'static, Result<(), String>> {
        Box::pin(std::future::ready(Ok(())))
    }
}

// req: WIRE-003 (-retry-join: each failed attempt is one line; it stops
// once a join succeeds, or after -retry-max attempts; a bare IP gets the
// serf port)
#[tokio::test]
async fn retry_join_retries_up_to_its_max() {
    let ms = std::time::Duration::from_millis(1);
    let addrs = ["192.0.2.1".to_owned(), "h:1".to_owned(), "::1".to_owned()];
    for (fails, max, joined, attempts) in [(2, 0, true, 3), (5, 3, false, 3), (0, 1, true, 1)] {
        let flaky = Arc::new(Flaky {
            fails,
            ..Flaky::default()
        });
        let lines = std::sync::Mutex::new(Vec::new());
        let got = retry_join(flaky.clone(), &addrs, ms, max, |l| {
            lines.lock().unwrap().push(l);
        })
        .await;
        assert_eq!(got.is_ok(), joined, "{fails} {max}");
        if !joined {
            assert_eq!(
                got.unwrap_err(),
                format!(
                    "-retry-join gave up after {max} attempts: 1 error occurred: * failed to join x: refused"
                )
            );
        }
        let joins = flaky.joins.lock().unwrap();
        assert_eq!(joins.len(), attempts, "{fails} {max}");
        assert_eq!(joins[0], ["192.0.2.1:4648", "h:1", "[::1]:4648"]);
        let lines = lines.into_inner().unwrap();
        assert_eq!(lines.len(), fails.min(attempts), "{lines:?}");
        for (n, line) in lines.iter().enumerate() {
            assert_eq!(
                *line,
                format!(
                    "ronin agent: retry-join attempt {} failed: 1 error occurred: * failed to join x: refused",
                    n + 1
                )
            );
        }
    }
}

// req: ARC-1 (-dev with -server is a dev agent: no data dir)
#[tokio::test]
async fn dev_wins_over_server() {
    let args = AgentArgs {
        server: true,
        ..dev()
    };
    let agent = Agent::start(&args, Ports::ephemeral(), rng())
        .await
        .unwrap();
    assert!(
        agent
            .data_dir()
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("ronin-dev-")
    );
    agent.stop().await.unwrap();
}

/// The Raft node ID `agent` gossips (plan Q2).
async fn raft_node(agent: &Agent) -> u64 {
    let id = json_at(agent, "/v1/agent/self").await["member"]["Tags"]["id"].clone();
    ronin_gossip::raft_id(&uuid::Uuid::parse_str(id.as_str().unwrap()).unwrap())
}

/// Asks node `target` at `addr` for a vote through kiyome-raft's client on
/// ronin's connector, without a group; the answer.
async fn ask_vote(
    addr: std::net::SocketAddr,
    target: u64,
) -> Result<kiyome_raft::openraft::raft::VoteResponse<u64>, String> {
    use kiyome_raft::network::StreamNetworkFactory;
    use kiyome_raft::openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
    use kiyome_raft::openraft::raft::VoteRequest;
    use kiyome_raft::openraft::{BasicNode, Vote};
    let mut factory = StreamNetworkFactory::<ronin_server::raft::TypeConfig, _>::new(
        ronin_rpc::RpcConnector::default(),
    );
    let mut client = factory
        .new_client(target, &BasicNode::new(addr.to_string()))
        .await;
    let request = VoteRequest::new(Vote::new(0, 9), None);
    let timeout = RPCOption::new(std::time::Duration::from_secs(5));
    let answered = client.vote(request, timeout).await;
    answered.map_err(|e| e.to_string())
}

/// Registers `job` through whichever of `agents` leads, within 15 s.
async fn register_on_leader(agents: &[&Agent], job: &str) {
    let body = register_body().replace("fixture-jobs", job);
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        loop {
            for agent in agents {
                let r = request(agent.http_addr, "PUT", "/v1/jobs", &body).await;
                if status(&r) == 200 {
                    return;
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("a leader takes the write");
}

// req: RFT-003, RFT-004 (a restarted -bootstrap-expect=1 server that is a
// lagging follower in a group of three does not wait to lead: its start
// returns, it serves Raft, and it catches up from the leader)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_member_of_a_larger_group_does_not_wait_to_lead() {
    use kiyome_raft::openraft::BasicNode;
    let dirs = [(); 3].map(|()| tempfile::tempdir().unwrap());
    let a = Agent::start(&server(dirs[0].path()), own_ports(), rng())
        .await
        .unwrap();
    let joiner = |n: &str, dir: &std::path::Path| AgentArgs {
        node: Some(n.into()),
        bootstrap_expect: 0,
        ..server(dir)
    };
    let b = Agent::start(&joiner("b", dirs[1].path()), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let c = Agent::start(&joiner("c", dirs[2].path()), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let a_id = raft_node(&a).await;
    let raft = a.raft_log();
    for peer in [&b, &c] {
        let node = BasicNode::new(peer.rpc_addr().to_string());
        raft.raft()
            .add_learner(raft_node(peer).await, node, true)
            .await
            .unwrap();
    }
    let voters = [a_id, raft_node(&b).await, raft_node(&c).await];
    raft.raft().change_membership(voters, false).await.unwrap();
    let ports = Ports {
        rpc: a.rpc_addr().port(),
        ..Ports::ephemeral()
    };
    // a stops as the leader; b or c takes over. Restarted, a steps down
    // and follows; then it stops as a follower and misses a write.
    a.stop().await.unwrap();
    register_on_leader(&[&b, &c], "while-a-is-down").await;
    let args = server(dirs[0].path());
    let a = once_closed(|| Agent::start(&args, ports, rng())).await;
    a.raft_log()
        .raft()
        .wait(Some(std::time::Duration::from_secs(15)))
        .metrics(
            |m| m.current_leader.is_some_and(|l| l != a_id),
            "a follows the new leader",
        )
        .await
        .unwrap();
    a.stop().await.unwrap();
    register_on_leader(&[&b, &c], "lagged").await;
    let again = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        once_closed(|| Agent::start(&args, ports, rng())),
    )
    .await
    .expect("the start does not wait to lead");
    let answered = ask_vote(again.rpc_addr(), a_id).await;
    answered.expect("it serves Raft");
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        while status(&request(again.http_addr, "GET", "/v1/job/lagged", "").await) != 200 {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("it catches up from the leader");
    for agent in [again, b, c] {
        agent.stop().await.unwrap();
    }
}

// req: WIRE-003 (-retry-max attempts that all fail end the agent with exit
// code 1 and the last join error)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retry_join_that_gives_up_ends_the_agent() {
    let dir = tempfile::tempdir().unwrap();
    // Bound but not listening: it refuses, and no other test gets the port.
    let held = tokio::net::TcpSocket::new_v4().unwrap();
    held.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let closed = held.local_addr().unwrap();
    let args = AgentArgs {
        retry_join: vec![closed.to_string()],
        retry_interval: std::time::Duration::from_millis(100),
        retry_max: 2,
        ..server(dir.path())
    };
    let agent = Agent::start(&args, Ports::ephemeral(), rng())
        .await
        .unwrap();
    let reason = tokio::time::timeout(std::time::Duration::from_secs(30), agent.halted())
        .await
        .expect("the agent gives up");
    assert!(
        reason.starts_with("-retry-join gave up after 2 attempts: "),
        "{reason}"
    );
    assert!(reason.contains(&closed.to_string()), "{reason}");
    assert!(!reason.contains('\n'), "{reason}");
    agent.stop().await.unwrap();
    let code = run_until(
        &args,
        Ports::ephemeral(),
        rng(),
        std::future::pending(),
        std::future::pending(),
    );
    let code = tokio::time::timeout(std::time::Duration::from_secs(30), code)
        .await
        .expect("run_until ends");
    assert_eq!(code, 1);
}

// req: API-001 (the agent's `limits.http_max_conns_per_client` reaches the
// listener; the configuration file that sets it is not read yet)
#[tokio::test]
async fn http_max_conns_per_client_is_the_agents() {
    let args = AgentArgs {
        http_max_conns_per_client: Some(1),
        ..dev()
    };
    let agent = Agent::start(&args, Ports::ephemeral(), rng())
        .await
        .unwrap();
    let _open = TcpStream::connect(agent.http_addr).await.unwrap();
    let mut over = TcpStream::connect(agent.http_addr).await.unwrap();
    let mut got = String::new();
    let read = over.read_to_string(&mut got);
    let read = tokio::time::timeout(std::time::Duration::from_secs(5), read).await;
    read.expect("it is closed").unwrap();
    assert!(got.starts_with("HTTP/1.1 429 "), "{got}");
    agent.stop().await.unwrap();
}
