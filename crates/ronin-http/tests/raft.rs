//! The Raft routes and autopilot health (recorded scenario `raft.toml`;
//! jobs HTTP API plan H16, Q102, Q103, Q105).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::text;
use ronin_http::{RaftServer, StaticCluster};
use ronin_state::StateStore;
use serde_json::Value;

const SCENARIO: &str = "raft";
const SERVER_ID: &str = "45cb11f6-1dfe-0d41-e125-7e7f6045803e";
const SERVER_ADDR: &str = "10.89.5.2:4647";

/// An API over a bootstrapped store whose cluster is one server, as a
/// dev agent's (plan Q102).
fn api() -> ronin_http::Api {
    let mut store = StateStore::new();
    ronin_server::node_pools::bootstrap(&mut store);
    ronin_http::Api {
        cluster: Arc::new(StaticCluster {
            leader: SERVER_ADDR.into(),
            peers: vec![SERVER_ADDR.into()],
            servers: vec![RaftServer {
                id: SERVER_ID.into(),
                name: "nomad-reference.global".into(),
                address: SERVER_ADDR.into(),
                leader: true,
                voter: true,
                term: 2,
                last_index: 1,
                stable_since: jiff::Timestamp::from_second(1_797_407_213).unwrap(),
                ..ronin_http::RaftServer::default()
            }],
        }),
        ..common::api(&store)
    }
}

/// What the recorder makes of a value (`raft.toml`'s `[normalize]`): UUIDs
/// become `<uuid:N>` in order of first sight, `ip:port` `<addr>`, the
/// volatile keys `<volatile>`, a `StableSince` `<time>`.
struct Recorder {
    uuids: Vec<String>,
}

impl Recorder {
    fn normalize(&mut self, v: &Value, key: &str) -> Value {
        match v {
            Value::Object(m) => Value::Object(
                m.iter()
                    .map(|(k, x)| (k.clone(), self.normalize(x, k)))
                    .collect(),
            ),
            Value::Array(a) => Value::Array(a.iter().map(|x| self.normalize(x, key)).collect()),
            _ if ["Node", "Name", "LastTerm", "LastIndex"].contains(&key) => {
                Value::from("<volatile>")
            }
            Value::String(_) if key == "StableSince" => Value::from("<time>"),
            Value::String(s) => Value::from(self.text(s)),
            other => other.clone(),
        }
    }

    /// `s` with its UUIDs and addresses replaced.
    fn text(&mut self, s: &str) -> String {
        let mut out = String::new();
        let mut rest = s;
        while !rest.is_empty() {
            if let Some(uuid) = rest.get(..36).filter(|c| is_uuid(c)) {
                if !self.uuids.iter().any(|u| u == uuid) {
                    self.uuids.push(uuid.to_owned());
                }
                let n = self.uuids.iter().position(|u| u == uuid).unwrap() + 1;
                out.push_str("<uuid:");
                out.push_str(&n.to_string());
                out.push('>');
                rest = &rest[36..];
            } else if let Some(len) = addr_len(rest) {
                out.push_str("<addr>");
                rest = &rest[len..];
            } else {
                let c = rest.chars().next().unwrap();
                out.push(c);
                rest = &rest[c.len_utf8()..];
            }
        }
        out
    }
}

fn is_uuid(s: &str) -> bool {
    s.bytes().enumerate().all(|(i, b)| {
        if [8, 13, 18, 23].contains(&i) {
            b == b'-'
        } else {
            b.is_ascii_hexdigit()
        }
    })
}

/// The length of an `a.b.c.d:port` at the start of `s`.
fn addr_len(s: &str) -> Option<usize> {
    let bytes = s.as_bytes();
    let mut i = 0;
    for part in 0..5 {
        let start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i == start || i - start > if part == 4 { 5 } else { 3 } {
            return None;
        }
        if part < 4 {
            let sep = if part == 3 { b':' } else { b'.' };
            if bytes.get(i) != Some(&sep) {
                return None;
            }
            i += 1;
        }
    }
    Some(i)
}

/// The `step` table of `raft.toml`.
fn scenario_step(step: &str) -> toml::Value {
    let text = std::fs::read_to_string(format!(
        "{}/../../fixtures/api/scenarios/{SCENARIO}.toml",
        env!("CARGO_MANIFEST_DIR")
    ))
    .unwrap();
    let scenario: toml::Value = toml::from_str(&text).unwrap();
    scenario["step"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"].as_str() == Some(step))
        .unwrap_or_else(|| panic!("no step {step}"))
        .clone()
}

/// Sends each step's request as the scenario writes it (`${id}` and
/// `${addr}` the server's) and asserts the normalized answer as recorded.
async fn replay(api: &ronin_http::Api, steps: &[&str]) {
    let mut recorder = Recorder { uuids: Vec::new() };
    for step in steps {
        let s = scenario_step(step);
        let path = s["path"]
            .as_str()
            .unwrap()
            .replace("${id}", SERVER_ID)
            .replace("${addr}", SERVER_ADDR);
        let method = s
            .get("method")
            .and_then(toml::Value::as_str)
            .unwrap_or("GET");
        let body = s
            .get("body")
            .and_then(toml::Value::as_str)
            .unwrap_or_default();
        let r = common::send_raw(api.clone(), method, &path, body.as_bytes()).await;
        let want = common::recorded(SCENARIO, step);
        let status = u64::from(r.status().as_u16());
        let headers: Vec<Option<String>> = ["content-type", "x-nomad-index", "x-nomad-knownleader"]
            .iter()
            .map(|name| {
                r.headers()
                    .get(*name)
                    .map(|v| v.to_str().unwrap().to_owned())
            })
            .collect();
        let body = text(r).await;
        assert_eq!(
            status,
            want["status"].as_u64().unwrap(),
            "{step}: status ({body})"
        );
        for (name, got) in ["content-type", "x-nomad-index", "x-nomad-knownleader"]
            .iter()
            .zip(headers)
        {
            let expected = want["headers"]
                .get(*name)
                .map(|v| v.as_str().unwrap().to_owned());
            assert_eq!(got, expected, "{step}: header {name}");
        }
        let got = if body.is_empty() {
            Value::Null
        } else {
            serde_json::from_str(&body).unwrap_or_else(|_| serde_json::json!({ "text": body }))
        };
        assert_eq!(recorder.normalize(&got, ""), want["body"], "{step}: body");
    }
}

// req: API-009 (the Raft configuration as recorded: the one server, index
// 0, no index headers; `stale`, `index` and `wait` change nothing; plan
// Q102, Q103)
#[tokio::test]
async fn raft_configuration_as_recorded() {
    replay(&api(), &["raft-configuration", "raft-configuration-stale"]).await;
}

// req: API-009 (peer removal as recorded: every error, and removing the one
// server is the recorded 500 that changes nothing; plan Q103)
#[tokio::test]
async fn peer_removal_as_recorded() {
    replay(
        &api(),
        &[
            "raft-configuration",
            "peer-none",
            "peer-address",
            "peer-id-and-address",
            "peer-unknown",
            "peer-self",
            "raft-after-peer-self",
        ],
    )
    .await;
}

// req: API-009 (leadership transfer as recorded: the errors, Go's UUID
// parse, IDs compared exactly, and a transfer to itself a Noop by ID and
// by address; plan Q103)
#[tokio::test]
async fn leadership_transfer_as_recorded() {
    replay(
        &api(),
        &[
            "raft-configuration",
            "transfer-none",
            "transfer-both",
            "transfer-short-id",
            "transfer-bad-uuid",
            "transfer-unknown-id",
            "transfer-unknown-address",
            "transfer-self-id",
            "transfer-self-address",
        ],
    )
    .await;
    // Upper case is another ID (observed with `curl`).
    let r = common::send_raw(
        api(),
        "PUT",
        &format!(
            "/v1/operator/raft/transfer-leadership?id={}",
            SERVER_ID.to_uppercase()
        ),
        b"",
    )
    .await;
    assert_eq!(r.status(), 400);
    assert_eq!(
        text(r).await,
        format!(
            "id \"{}\" was not found in the Raft configuration",
            SERVER_ID.to_uppercase()
        )
    );
}

// req: API-009 (autopilot health as recorded: the one healthy voter, its
// last index and stable time; `stale` changes nothing; `autopilot/state`
// is the empty 404; plan Q105)
#[tokio::test]
async fn autopilot_health_as_recorded() {
    let api = api();
    replay(
        &api,
        &[
            "raft-configuration",
            "autopilot-health",
            "autopilot-health-stale",
            "autopilot-state",
        ],
    )
    .await;
    // The values the normalization hides.
    let v = common::json_of(common::get(api, "/v1/operator/autopilot/health").await).await;
    let server = &v["Servers"][0];
    assert_eq!(server["Name"], "nomad-reference.global");
    assert_eq!(server["LastTerm"], 2);
    assert_eq!(server["LastIndex"], 1);
    assert_eq!(server["StableSince"], "2026-12-16T07:46:53Z");
    assert_eq!(server["Version"], "2.0.7");
}

// req: API-004 (the refused methods as recorded: the bare 405, the 404
// `Invalid method` and the 405 `Invalid method`; plan Q103)
#[tokio::test]
async fn the_refused_raft_methods_as_recorded() {
    replay(
        &api(),
        &[
            "raft-configuration-put",
            "peer-get",
            "peer-post",
            "peer-put",
            "transfer-get",
        ],
    )
    .await;
}

/// A cluster of two voters: the recorded server leading, and `follower`.
fn two_servers(leading: bool) -> ronin_http::Api {
    let base = api();
    let mut servers = base.cluster.servers();
    servers[0].leader = leading;
    servers.push(RaftServer {
        id: "00000000-0000-0000-0000-00000000000f".into(),
        name: "follower.global".into(),
        address: "10.89.5.3:4647".into(),
        leader: false,
        voter: true,
        term: 2,
        stable_since: jiff::Timestamp::UNIX_EPOCH,
        ..ronin_http::RaftServer::default()
    });
    ronin_http::Api {
        cluster: Arc::new(StaticCluster {
            servers,
            ..StaticCluster::default()
        }),
        ..base
    }
}

// req: API-009 (what needs a Raft cluster is refused, not faked: removing
// a server that leaves a voter, a transfer to another server, a transfer
// without a leader; provisional, plan Q103)
#[tokio::test]
async fn changes_that_need_raft_are_refused() {
    let needs_raft = "ronin: changing the Raft configuration needs a Raft cluster";
    for (api, method, uri) in [
        (
            two_servers(true),
            "DELETE",
            format!("/v1/operator/raft/peer?id={SERVER_ID}"),
        ),
        (
            two_servers(true),
            "PUT",
            "/v1/operator/raft/transfer-leadership?address=10.89.5.3:4647".to_owned(),
        ),
        (
            two_servers(false),
            "PUT",
            format!("/v1/operator/raft/transfer-leadership?id={SERVER_ID}"),
        ),
    ] {
        let r = common::send_raw(api, method, &uri, b"").await;
        assert_eq!(r.status(), 500, "{uri}");
        assert_eq!(text(r).await, needs_raft, "{uri}");
    }
    // Two voters tolerate no failure; three would tolerate one.
    let v = common::json_of(common::get(two_servers(true), "/v1/operator/autopilot/health").await)
        .await;
    assert_eq!(v["FailureTolerance"], 0);
    assert_eq!(v["Voters"].as_array().unwrap().len(), 2);
    let v = common::json_of(common::get(two_servers(false), "/v1/operator/autopilot/health").await)
        .await;
    assert_eq!(v["Leader"], "");
}

// req: API-003 (IDs that are not UUIDs, in the parser's words: the
// recorded hex error names the first bad byte as Go's `%#U` does; the
// misplaced dash is provisional; plan Q103)
#[tokio::test]
async fn ids_that_are_not_uuids() {
    for (id, want) in [
        (
            "45cb11f6x1dfe-0d41-e125-7e7f6045803e",
            "uuid is improperly formatted",
        ),
        (
            "%275cb11f6-1dfe-0d41-e125-7e7f6045803e",
            "encoding/hex: invalid byte: U+0027 '\\''",
        ),
        (
            "%5C5cb11f6-1dfe-0d41-e125-7e7f6045803e",
            "encoding/hex: invalid byte: U+005C '\\\\'",
        ),
        (
            "%015cb11f6-1dfe-0d41-e125-7e7f6045803e",
            "encoding/hex: invalid byte: U+0001 '\\x01'",
        ),
    ] {
        let r = common::send_raw(
            api(),
            "PUT",
            &format!("/v1/operator/raft/transfer-leadership?id={id}"),
            b"",
        )
        .await;
        assert_eq!(r.status(), 400, "{id}");
        assert_eq!(text(r).await, format!("id must be a uuid: {want}"), "{id}");
    }
}

// req: API-009 (three voters tolerate one failure: the voters beyond a
// quorum of two; provisional beyond one server, plan Q105)
#[tokio::test]
async fn three_voters_tolerate_one_failure() {
    let base = two_servers(true);
    let mut servers = base.cluster.servers();
    servers.push(RaftServer {
        id: "00000000-0000-0000-0000-0000000000ff".into(),
        ..servers[1].clone()
    });
    let api = ronin_http::Api {
        cluster: Arc::new(StaticCluster {
            servers,
            ..StaticCluster::default()
        }),
        ..base
    };
    let v = common::json_of(common::get(api, "/v1/operator/autopilot/health").await).await;
    assert_eq!(v["FailureTolerance"], 1);
}

/// A gossip pool that lists `members` and joins nobody.
#[derive(Debug)]
struct Members(Vec<ronin_http::GossipMember>);

impl ronin_http::Membership for Members {
    fn members(&self) -> Vec<ronin_http::GossipMember> {
        self.0.clone()
    }

    fn join(
        &self,
        _: Vec<String>,
    ) -> ronin_server::worker::BoxFuture<'static, Result<usize, String>> {
        Box::pin(std::future::ready(Ok(0)))
    }

    fn force_leave(
        &self,
        _: String,
        _: bool,
    ) -> ronin_server::worker::BoxFuture<'static, Result<(), String>> {
        Box::pin(std::future::ready(Ok(())))
    }
}

/// A Raft log of node 1 in `dir`, initialized with voters 1 to `voters` at
/// refused loopback addresses: with more than one, nobody leads.
async fn node_log(dir: &std::path::Path, voters: u64) -> Arc<ronin_server::raft::RaftLog> {
    use kiyome_raft::openraft::BasicNode;
    use ronin_server::raft::{LogDeps, RaftLog, RaftLogConfig};
    let clock = Arc::new(kiyome_testkit::FakeClock::new(jiff::Timestamp::UNIX_EPOCH));
    let env = kiyome_core::Env::new(
        clock.clone(),
        Arc::new(kiyome_testkit::SeededRng::new(1)),
        Arc::new(kiyome_testkit::SeqIdGen::default()),
    );
    let leader = ronin_server::Leader::new(ronin_server::LeaderConfig::default(), &env);
    let (log, _) = RaftLog::open(
        RaftLogConfig {
            data_dir: dir.to_path_buf(),
            node: 1,
            addr: "127.0.0.1:1".into(),
            ..RaftLogConfig::default()
        },
        LogDeps {
            leader: ronin_server::LeaderHandle::new(leader, clock.clone()),
            clock,
            ids: Arc::new(kiyome_testkit::SeqIdGen::default()),
            events: Arc::new(ronin_server::events::EventBroker::new(
                ronin_server::events::BUFFER_FRAMES,
                ronin_server::events::BUFFER_BYTES,
            )),
            limits: ronin_fsm::Limits::DEFAULT,
        },
    )
    .await
    .unwrap();
    let nodes = (1..=voters).map(|n| (n, BasicNode::new(format!("127.0.0.1:{n}"))));
    log.raft()
        .initialize(nodes.collect::<std::collections::BTreeMap<_, _>>())
        .await
        .unwrap();
    log.raft()
        .wait(Some(std::time::Duration::from_secs(5)))
        .metrics(
            |m| {
                m.membership_config.membership().nodes().count() == usize::try_from(voters).unwrap()
            },
            "the membership is known",
        )
        .await
        .unwrap();
    log
}

// req: RFT-004, RFT-005 (a member gossip knows shows its agent UUID and
// node name, its alive one when it came back under another, and that
// status; one gossip does not know its decimal Raft ID and address, which
// the transfer route also takes, and status `none`)
#[tokio::test]
async fn a_server_gone_from_gossip_shows_its_raft_id() {
    let dir = tempfile::tempdir().unwrap();
    let log = node_log(dir.path(), 3).await;
    // Raft ID 3, which left as c-old and is alive as c; gossip knows
    // nothing of 2.
    let c = "00000000-0000-0003-0000-000000000007";
    let member = |name: &str, id: &str, status: &str| ronin_http::GossipMember {
        name: name.into(),
        addr: std::net::Ipv4Addr::LOCALHOST.into(),
        port: 4648,
        tags: [("id".to_owned(), id.to_owned())].into(),
        status: status.into(),
    };
    let gossip = Members(vec![
        member("c-old.global", c, "left"),
        member("c.global", c, "alive"),
        member("x.global", "not-a-uuid", "alive"),
    ]);
    let cluster = ronin_http::raft::RaftCluster::new(
        Arc::clone(&log),
        Arc::new(gossip),
        SERVER_ID.into(),
        "a.global".into(),
        jiff::Timestamp::UNIX_EPOCH,
    );
    let rows: Vec<(String, String, String)> = ronin_http::ClusterStatus::servers(&cluster)
        .into_iter()
        .map(|s| (s.id, s.name, s.address))
        .collect();
    let row =
        |id: &str, name: &str, n: u8| (id.to_owned(), name.to_owned(), format!("127.0.0.1:{n}"));
    assert_eq!(
        rows,
        [
            row(SERVER_ID, "a.global", 1),
            row("2", "127.0.0.1:2", 2),
            row(c, "c.global", 3),
        ]
    );
    // Without a leader there is no replication: alive is healthy, and the
    // others' last entry is unknown (raft operations plan Q11).
    let checks = cluster.checks();
    let health: Vec<(&str, bool, Option<Duration>, u64)> = checks
        .iter()
        .map(|c| {
            let s = &c.server;
            (
                s.serf_status.as_str(),
                s.healthy,
                s.last_contact,
                s.last_index,
            )
        })
        .collect();
    assert_eq!(
        health,
        [
            ("alive", true, Some(Duration::ZERO), 0),
            ("none", false, None, 0),
            ("alive", true, None, 0),
        ]
    );
    assert_eq!(checks[0].server.stable_since, jiff::Timestamp::UNIX_EPOCH);
    assert_eq!(checks[2].unhealthy_for, Duration::ZERO);
    tokio::time::sleep(Duration::from_millis(10)).await;
    let later = cluster.checks();
    assert!(later[1].unhealthy_for >= Duration::from_millis(10));
    assert_eq!(later[1].server.stable_since, checks[1].server.stable_since);
    assert!(later[1].server.stable_since > jiff::Timestamp::UNIX_EPOCH);
    let api = ronin_http::Api {
        cluster: Arc::new(cluster),
        ..api()
    };
    let r = common::send_raw(
        api,
        "PUT",
        "/v1/operator/raft/transfer-leadership?id=2",
        b"",
    )
    .await;
    assert_eq!(r.status(), 500);
    assert_eq!(
        text(r).await,
        "ronin: changing the Raft configuration needs a Raft cluster"
    );
    log.shutdown().await;
}

// req: FSM-2, SEC-004 (raft restore, final review: an entry that does not
// decode halts the log, and neither the reason nor an answer quotes it)
#[tokio::test]
async fn a_halt_quotes_no_variable() {
    let dir = tempfile::tempdir().unwrap();
    let log = node_log(dir.path(), 1).await;
    let write = ronin_server::commit::Write::SetVariable {
        namespace: "default".into(),
        path: "p".into(),
        items: std::collections::BTreeMap::from([("k".to_owned(), "hunter2".to_owned())]).into(),
        cas: None,
        op: ronin_server::variables::VarOp::Set { lock: None },
    };
    let mut entry = ronin_server::raft::encode(&write, 0, None).unwrap();
    // The value where its map belongs: without that map's head and its key.
    let map = entry.payload.windows(3).position(|w| w == b"\x81\xa1k");
    let map = map.expect("the items");
    entry.payload.drain(map..map + 3);
    log.raft().client_write(entry).await.unwrap();
    let halted = log.halted();
    let reason = tokio::time::timeout(Duration::from_secs(5), halted).await;
    let api = ronin_http::Api {
        log: log.clone(),
        ..api()
    };
    let r = common::send_raw(api, "PUT", "/v1/namespace/n", br#"{"Name":"n"}"#).await;
    assert_eq!(r.status(), 500);
    let answer = text(r).await;
    assert_eq!(answer, format!("the log halted: {}", reason.unwrap()));
    assert!(
        answer.ends_with(": invalid type: string, expected a map"),
        "{answer}"
    );
    log.shutdown().await;
}

/// What a [`Control`] answers a transfer with.
#[derive(Debug, Clone)]
enum Outcome {
    Done,
    Fails(&'static str),
    Never,
}

/// A cluster control that records its calls and answers with `outcome`.
#[derive(Debug)]
struct Control {
    calls: std::sync::Mutex<Vec<(&'static str, u64)>>,
    outcome: Outcome,
}

impl Control {
    fn new(outcome: Outcome) -> Arc<Self> {
        Arc::new(Self {
            calls: std::sync::Mutex::default(),
            outcome,
        })
    }

    fn answer(
        &self,
        call: &'static str,
        raft_id: u64,
    ) -> ronin_server::worker::BoxFuture<'_, Result<(), String>> {
        self.calls.lock().unwrap().push((call, raft_id));
        let outcome = self.outcome.clone();
        Box::pin(async move {
            match outcome {
                Outcome::Done => Ok(()),
                Outcome::Fails(e) => Err(e.to_owned()),
                Outcome::Never => std::future::pending().await,
            }
        })
    }

    fn calls(&self) -> Vec<(&'static str, u64)> {
        self.calls.lock().unwrap().clone()
    }
}

impl ronin_http::ClusterControl for Control {
    fn remove(&self, raft_id: u64) -> ronin_server::worker::BoxFuture<'_, Result<(), String>> {
        self.answer("remove", raft_id)
    }

    fn transfer(&self, raft_id: u64) -> ronin_server::worker::BoxFuture<'_, Result<(), String>> {
        self.answer("transfer", raft_id)
    }
}

const FOLLOWER_ID: &str = "00000000-0000-0000-0000-00000000000f";

/// [`two_servers`] with the recorded server leading, a learner `learner`
/// at `10.89.5.4:4647`, a server gossip does not know (`2`, at
/// `10.89.5.5:4647`) and `control`.
fn controlled(control: &Arc<Control>) -> ronin_http::Api {
    let base = two_servers(true);
    let mut servers = base.cluster.servers();
    servers.push(RaftServer {
        id: "learner".into(),
        address: "10.89.5.4:4647".into(),
        voter: false,
        ..servers[1].clone()
    });
    servers.push(RaftServer {
        id: "2".into(),
        address: "10.89.5.5:4647".into(),
        ..servers[1].clone()
    });
    ronin_http::Api {
        cluster: Arc::new(StaticCluster {
            servers,
            ..StaticCluster::default()
        }),
        control: Some(Arc::clone(control) as Arc<dyn ronin_http::ClusterControl>),
        ..base
    }
}

/// The Raft ID of `uuid`.
fn raft_of(uuid: &str) -> u64 {
    ronin_gossip::raft_id(&uuid::Uuid::parse_str(uuid).unwrap())
}

// req: RFT-004 (remove-peer removes a server through the cluster control,
// named by the Raft ID of its UUID or by its decimal one, and answers 200
// with an empty body as recorded)
#[tokio::test]
async fn remove_peer_goes_to_the_cluster_control() {
    let control = Control::new(Outcome::Done);
    for id in [FOLLOWER_ID, "2"] {
        let uri = format!("/v1/operator/raft/peer?id={id}");
        let r = common::send_raw(controlled(&control), "DELETE", &uri, b"").await;
        assert_eq!(r.status(), 200, "{id}");
        assert_eq!(text(r).await, "", "{id}");
    }
    assert_eq!(
        control.calls(),
        [("remove", raft_of(FOLLOWER_ID)), ("remove", 2)]
    );
}

// req: RFT-004 (transfer-leadership to another voter goes through the
// cluster control and answers `Noop: false` from the leader to the target,
// by ID, by decimal ID and by address)
#[tokio::test]
async fn transfer_leadership_goes_to_the_cluster_control() {
    let control = Control::new(Outcome::Done);
    for (query, address, id) in [
        (format!("id={FOLLOWER_ID}"), "10.89.5.3:4647", FOLLOWER_ID),
        ("id=2".to_owned(), "10.89.5.5:4647", "2"),
        (
            "address=10.89.5.3:4647".to_owned(),
            "10.89.5.3:4647",
            FOLLOWER_ID,
        ),
    ] {
        let uri = format!("/v1/operator/raft/transfer-leadership?{query}");
        let r = common::send_raw(controlled(&control), "PUT", &uri, b"").await;
        assert_eq!(r.status(), 200, "{query}");
        let v: Value = serde_json::from_str(&text(r).await).unwrap();
        assert_eq!(
            v,
            serde_json::json!({
                "Err": null,
                "From": {"Address": SERVER_ADDR, "ID": SERVER_ID},
                "Noop": false,
                "To": {"Address": address, "ID": id},
            }),
            "{query}"
        );
    }
    let f = raft_of(FOLLOWER_ID);
    assert_eq!(
        control.calls(),
        [("transfer", f), ("transfer", 2), ("transfer", f)]
    );
}

// req: RFT-004 (a change the cluster control refuses is a 500 with its
// text; a transfer to a learner is refused before it; provisional, plan
// Q6, Q7)
#[tokio::test]
async fn a_refused_change_is_a_500() {
    let control = Control::new(Outcome::Fails("boom"));
    for (method, uri, want) in [
        (
            "DELETE",
            format!("/v1/operator/raft/peer?id={FOLLOWER_ID}"),
            "boom",
        ),
        (
            "PUT",
            format!("/v1/operator/raft/transfer-leadership?id={FOLLOWER_ID}"),
            "boom",
        ),
        (
            "PUT",
            "/v1/operator/raft/transfer-leadership?id=learner".to_owned(),
            "server learner is not a voter",
        ),
    ] {
        let r = common::send_raw(controlled(&control), method, &uri, b"").await;
        assert_eq!(r.status(), 500, "{uri}");
        assert_eq!(text(r).await, want, "{uri}");
    }
    let f = raft_of(FOLLOWER_ID);
    assert_eq!(control.calls(), [("remove", f), ("transfer", f)]);
}

// req: RFT-004 (a transfer that does not happen within 10 s is the 500
// `leadership transfer to <id> timed out`; provisional, plan Q7)
#[tokio::test(start_paused = true)]
async fn a_transfer_that_never_completes_times_out_after_10_s() {
    let control = Control::new(Outcome::Never);
    let start = tokio::time::Instant::now();
    let uri = format!("/v1/operator/raft/transfer-leadership?id={FOLLOWER_ID}");
    let r = common::send_raw(controlled(&control), "PUT", &uri, b"").await;
    assert_eq!(start.elapsed(), std::time::Duration::from_secs(10));
    assert_eq!(r.status(), 500);
    assert_eq!(
        text(r).await,
        format!("leadership transfer to {FOLLOWER_ID} timed out")
    );
}

// req: RFT-004 (with a cluster control but no leader, a transfer is the
// 500 `No cluster leader`)
#[tokio::test]
async fn a_transfer_without_a_leader_needs_one() {
    let control = Control::new(Outcome::Done);
    let mut api = controlled(&control);
    let mut servers = api.cluster.servers();
    servers[0].leader = false;
    api.cluster = Arc::new(StaticCluster {
        servers,
        ..StaticCluster::default()
    });
    let uri = format!("/v1/operator/raft/transfer-leadership?id={FOLLOWER_ID}");
    let r = common::send_raw(api, "PUT", &uri, b"").await;
    assert_eq!(r.status(), 500);
    assert_eq!(text(r).await, "No cluster leader");
    assert_eq!(control.calls(), []);
}

// req: RFT-005 (a server removed from the configuration is forgotten: added
// back, it is unhealthy from then, not since its first time; raft
// operations plan Q11)
#[tokio::test]
async fn a_readded_server_starts_its_health_anew() {
    use kiyome_raft::openraft::{BasicNode, ChangeMembers};
    let dir = tempfile::tempdir().unwrap();
    let log = node_log(dir.path(), 1).await;
    log.raft()
        .wait(Some(Duration::from_secs(5)))
        .metrics(|m| m.state.is_leader(), "it leads")
        .await
        .unwrap();
    let cluster = ronin_http::raft::RaftCluster::new(
        Arc::clone(&log),
        Arc::new(Members(Vec::new())),
        SERVER_ID.into(),
        "a.global".into(),
        jiff::Timestamp::UNIX_EPOCH,
    );
    let learner = || BasicNode::new("127.0.0.1:2");
    log.raft().add_learner(2, learner(), false).await.unwrap();
    // Never in contact: unhealthy from the first look.
    assert!(!cluster.checks()[1].server.healthy);
    tokio::time::sleep(Duration::from_millis(200)).await;
    let gone = ChangeMembers::RemoveNodes([2].into());
    log.raft().change_membership(gone, false).await.unwrap();
    assert_eq!(cluster.checks().len(), 1);
    log.raft().add_learner(2, learner(), false).await.unwrap();
    let back = &cluster.checks()[1];
    assert!(back.unhealthy_for < Duration::from_millis(200), "{back:?}");
    log.shutdown().await;
}
