//! Blocking queries (BQ-1…BQ-3, API-004; jobs HTTP API plan Q36–Q38,
//! Task 30). Time is the API's fake clock; a request runs on a task.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::http::StatusCode;
use axum::response::Response;
use common::{json_of, send, text, writable_api_with_clock};
use kiyome_testkit::FakeClock;
use ronin_http::Api;
use ronin_http::blocking::{
    BlockingQuery, ERR_BAD_INDEX, ERR_BAD_WAIT, blocking_object, parse_wait,
};
use ronin_http::jobs::{PLAN_WAIT, plan_turn};
use ronin_http::listing::{ListQuery, Listing};
use ronin_http::response::json_read;
use ronin_server::applier::{PlanQueue, PlanResult};
use ronin_server::commit::Write;
use ronin_server::log::{LocalLog, Log};
use ronin_server::plan_request::PlanRequest;
use ronin_state::{Snapshot, Table};
use ronin_structs::{Allocation, Deployment, Job, Node};
use serde_json::Value;
use tokio::task::JoinHandle;

fn job(id: &str, priority: i64) -> Job {
    Job {
        id: id.into(),
        namespace: "default".into(),
        r#type: "service".into(),
        priority,
        task_groups: Some(vec![ronin_structs::TaskGroup {
            name: "g".into(),
            count: 1,
            ..Default::default()
        }]),
        ..Default::default()
    }
}

/// An API whose state has the job `web` with its evaluation `e1`, the node
/// `n1` and the allocation `a1` of `e1` on it.
async fn setup() -> (Api, Arc<LocalLog>, Arc<FakeClock>) {
    let (api, log, clock) = writable_api_with_clock();
    log.write(Write::Register {
        job: Box::new(job("web", 50)),
        eval_id: Some("e1".into()),
        submission: ronin_server::commit::Submission::Carried,
    })
    .await
    .unwrap();
    log.write(Write::UpsertNode(Box::new(Node {
        id: "n1".into(),
        scheduling_eligibility: "eligible".into(),
        ..Default::default()
    })))
    .await
    .unwrap();
    plan(&log, vec![alloc("a1")], None).await;
    (api, log, clock)
}

fn alloc(id: &str) -> Allocation {
    Allocation {
        id: id.into(),
        namespace: "default".into(),
        job_id: "web".into(),
        eval_id: "e1".into(),
        node_id: "n1".into(),
        task_group: "g".into(),
        desired_status: "run".into(),
        client_status: "running".into(),
        job: Some(Arc::new(job("web", 50))),
        ..Default::default()
    }
}

async fn plan(log: &LocalLog, allocs: Vec<Allocation>, deployment: Option<Deployment>) {
    let result = PlanResult {
        committed: PlanRequest {
            upsert: indexmap::IndexMap::from([("n1".to_string(), allocs)]),
            deployment,
            ..Default::default()
        },
        ..Default::default()
    };
    log.write(Write::Plan(PlanQueue::default().ticket(), result))
        .await
        .unwrap();
}

fn get(api: &Api, uri: &str) -> JoinHandle<Response> {
    let (api, uri) = (api.clone(), uri.to_owned());
    tokio::spawn(async move { send(api, "GET", &uri, &Value::Null).await })
}

/// Lets spawned requests run up to their wait.
async fn settle() {
    tokio::time::sleep(Duration::from_millis(30)).await;
}

async fn done_for(uri: &str, r: JoinHandle<Response>) -> Response {
    tokio::time::timeout(Duration::from_secs(2), r)
        .await
        .unwrap_or_else(|_| panic!("{uri} did not answer"))
        .unwrap()
}

async fn done(r: JoinHandle<Response>) -> Response {
    tokio::time::timeout(Duration::from_secs(2), r)
        .await
        .expect("the request answers")
        .unwrap()
}

fn index_of(r: &Response) -> u64 {
    r.headers()["x-nomad-index"]
        .to_str()
        .unwrap()
        .parse()
        .unwrap()
}

/// The index `uri` answers now.
async fn current(api: &Api, uri: &str) -> u64 {
    index_of(&done(get(api, uri)).await)
}

fn with_index(uri: &str, index: u64) -> String {
    let sep = if uri.contains('?') { '&' } else { '?' };
    format!("{uri}{sep}index={index}")
}

// req: BQ-1 (wait is a Go duration)
#[test]
fn parse_wait_takes_go_durations() {
    for (s, want) in [
        ("300ms", Duration::from_millis(300)),
        ("10s", Duration::from_secs(10)),
        ("5m", Duration::from_mins(5)),
        ("1h2m", Duration::from_mins(62)),
        ("1.5s", Duration::from_millis(1500)),
        ("2us", Duration::from_micros(2)),
        ("2µs", Duration::from_micros(2)),
        ("7ns", Duration::from_nanos(7)),
        ("0", Duration::ZERO),
        ("+0", Duration::ZERO),
        (".5s", Duration::from_millis(500)),
        ("5.s", Duration::from_secs(5)),
        ("+5s", Duration::from_secs(5)),
        ("2\u{3bc}s", Duration::from_micros(2)),
    ] {
        assert_eq!(parse_wait(s), Some(want), "{s}");
    }
    for s in [
        "", "5", "m", "-1s", "10x", "1m-", "s1", ".s", "+", "+-1s", "1..5s", "1.5.s", "++5s",
    ] {
        assert_eq!(parse_wait(s), None, "{s}");
    }
}

// req: BQ-1 (an index older than the result's answers at once)
#[tokio::test]
async fn an_older_index_answers_at_once() {
    let (api, _log, _clock) = setup().await;
    let now = current(&api, "/v1/jobs").await;
    for uri in ["/v1/jobs?index=0", "/v1/jobs?index=0&wait=1s"] {
        assert_eq!(index_of(&done(get(&api, uri)).await), now, "{uri}");
    }
    let older = with_index("/v1/jobs?wait=1m", now - 1);
    let r = done(get(&api, &older)).await;
    assert_eq!((r.status(), index_of(&r)), (StatusCode::OK, now));
}

// req: BQ-1, BQ-2 (an empty table answers index 0: `index=0` answers at
// once; `index=1` answers once the index passes 1, so it waits past the
// first write, which is index 1; plan Q61)
#[tokio::test]
async fn blocking_on_an_empty_table() {
    let (api, log, _clock) = writable_api_with_clock();
    let r = done_for("index=0", get(&api, "/v1/jobs?index=0&wait=1m")).await;
    assert_eq!(index_of(&r), 0);
    let r = get(&api, "/v1/jobs?index=1&wait=1m");
    settle().await;
    assert!(!r.is_finished(), "waits for the first write");
    for (id, waits) in [("web", true), ("api", false)] {
        log.write(Write::Register {
            job: Box::new(job(id, 50)),
            eval_id: None,
            submission: ronin_server::commit::Submission::Carried,
        })
        .await
        .unwrap();
        settle().await;
        assert_eq!(!r.is_finished(), waits, "after {id}");
    }
    let r = done_for("index=1", r).await;
    assert_eq!(index_of(&r), 2);
}

// req: BQ-1 (a change to what the query read wakes it)
#[tokio::test]
async fn a_change_wakes_the_query() {
    let (api, log, clock) = setup().await;
    let now = current(&api, "/v1/job/web").await;
    let r = get(&api, &with_index("/v1/job/web?wait=1m", now));
    settle().await;
    clock.advance(Duration::from_secs(30));
    settle().await;
    assert!(!r.is_finished(), "still waiting");
    let (written, _) = log
        .write(Write::Register {
            job: Box::new(job("web", 70)),
            eval_id: None,
            submission: ronin_server::commit::Submission::Carried,
        })
        .await
        .unwrap();
    let r = done(r).await;
    assert_eq!(index_of(&r), written);
    assert_eq!(json_of(r).await["Priority"], 70);
}

// req: BQ-1 (a change elsewhere does not wake it; the wait ends it with
// the same index)
#[tokio::test]
async fn a_change_elsewhere_does_not_wake() {
    let (api, log, clock) = setup().await;
    let now = current(&api, "/v1/jobs").await;
    let r = get(&api, &with_index("/v1/jobs?wait=16s", now));
    settle().await;
    log.write(Write::Eligibility {
        node_id: "n1".into(),
        eligibility: "ineligible".into(),
        seed: None,
    })
    .await
    .unwrap();
    settle().await;
    assert!(!r.is_finished(), "a node write does not touch the jobs");
    clock.advance(Duration::from_secs(17));
    let r = done(r).await;
    assert_eq!((r.status(), index_of(&r)), (StatusCode::OK, now));
}

// req: BQ-1 (the wait plus a jitter below wait/16 ends the query)
#[tokio::test]
async fn the_wait_times_out_with_jitter() {
    let (api, _log, clock) = setup().await;
    let now = current(&api, "/v1/jobs").await;
    let r = get(&api, &with_index("/v1/jobs?wait=16s", now));
    settle().await;
    clock.advance(Duration::from_millis(15_900));
    settle().await;
    assert!(!r.is_finished(), "not before the wait");
    clock.advance(Duration::from_millis(100));
    settle().await;
    // The seeded jitter is above zero.
    assert!(!r.is_finished(), "not before the jitter");
    clock.advance(Duration::from_millis(1_000));
    assert_eq!(index_of(&done(r).await), now);
}

// req: BQ-1 (wait defaults to 5 min and is capped at 10 min)
#[tokio::test]
async fn wait_defaults_and_caps() {
    let (api, _log, clock) = setup().await;
    let now = current(&api, "/v1/jobs").await;
    for (uri, before, after) in [
        (
            with_index("/v1/jobs", now),
            Duration::from_secs(299),
            Duration::from_secs(20),
        ),
        (
            with_index("/v1/jobs?wait=20m", now),
            Duration::from_secs(599),
            Duration::from_secs(39),
        ),
    ] {
        let r = get(&api, &uri);
        settle().await;
        clock.advance(before);
        settle().await;
        assert!(!r.is_finished(), "{uri} answered early");
        clock.advance(after);
        assert_eq!(index_of(&done(r).await), now, "{uri}");
    }
}

// req: BQ-1 (a malformed index or wait is a 400)
#[tokio::test]
async fn bad_index_and_wait_are_400() {
    let (api, _log, _clock) = setup().await;
    for (uri, want) in [
        ("/v1/jobs?index=x", ERR_BAD_INDEX),
        ("/v1/jobs?index=-1", ERR_BAD_INDEX),
        ("/v1/jobs?index=%2B5", ERR_BAD_INDEX),
        ("/v1/job/web?index=1&wait=10", ERR_BAD_WAIT),
        ("/v1/nodes?wait=soon", ERR_BAD_WAIT),
    ] {
        let r = done(get(&api, uri)).await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{uri}");
        assert_eq!(text(r).await, want, "{uri}");
    }
}

// req: BQ-1, BQ-2 (every state read blocks until a write touches what it
// read, and then answers a greater index; the status routes do not block)
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn every_read_route_blocks() {
    let (api, log, _clock) = setup().await;
    // Each registration changes the job: an unchanged one writes nothing.
    let register = || Write::Register {
        job: Box::new(job("web", 60 + i64::try_from(rand_id()).unwrap())),
        eval_id: None,
        submission: ronin_server::commit::Submission::Carried,
    };
    let evaluate = || Write::Evaluate {
        namespace: "default".into(),
        job_id: "web".into(),
        eval_id: format!("x{}", rand_id()),
        force_reschedule: false,
    };
    let stop = || Write::StopAlloc {
        alloc_id: "a1".into(),
        eval_id: format!("s{}", rand_id()),
    };
    let place = || {
        Write::Plan(
            PlanQueue::default().ticket(),
            PlanResult {
                committed: PlanRequest {
                    upsert: indexmap::IndexMap::from([(
                        "n1".to_string(),
                        vec![alloc(&format!("p{}", rand_id()))],
                    )]),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
    };
    // The evaluation read answers at the evaluation's own index: it wakes
    // on a write of `e1` itself.
    let reader = log.reader();
    let rewrite_e1 = move || {
        let e1 = reader.snapshot().eval("e1").unwrap().as_ref().clone();
        Write::Evaluations(vec![std::sync::Arc::new(e1)])
    };
    let eligibility = || Write::Eligibility {
        node_id: "n1".into(),
        eligibility: "eligible".into(),
        seed: None,
    };
    let routes: Vec<(&str, Make)> = vec![
        ("/v1/jobs", Box::new(register)),
        ("/v1/job/web", Box::new(register)),
        ("/v1/job/web/versions", Box::new(register)),
        ("/v1/job/web/summary", Box::new(place)),
        ("/v1/job/web/evaluations", Box::new(evaluate)),
        ("/v1/job/web/allocations", Box::new(stop)),
        ("/v1/evaluations", Box::new(evaluate)),
        ("/v1/evaluations/count", Box::new(evaluate)),
        ("/v1/evaluation/e1", Box::new(rewrite_e1)),
        ("/v1/evaluation/e1/allocations", Box::new(stop)),
        ("/v1/allocations", Box::new(stop)),
        ("/v1/allocation/a1", Box::new(stop)),
        ("/v1/nodes", Box::new(eligibility)),
        ("/v1/node/n1", Box::new(eligibility)),
        ("/v1/node/n1/allocations", Box::new(stop)),
    ];
    for (uri, write) in routes {
        let now = current(&api, uri).await;
        let r = get(&api, &with_index(&format!("{uri}?wait=1m"), now));
        settle().await;
        assert!(!r.is_finished(), "{uri} answered early");
        log.write(write()).await.unwrap();
        let r = done_for(uri, r).await;
        assert_eq!(r.status(), StatusCode::OK, "{uri}");
        assert!(index_of(&r) > now, "{uri}");
    }
    // The deployment read wakes on a deployment. Nothing wrote the table,
    // so it reads index 0, and `index=0` never blocks: block on 1.
    let now = current(&api, "/v1/job/web/deployment").await.max(1);
    let r = get(&api, &with_index("/v1/job/web/deployment?wait=1m", now));
    settle().await;
    assert!(!r.is_finished());
    let d = Deployment {
        id: "d1".into(),
        namespace: "default".into(),
        job_id: "web".into(),
        ..Default::default()
    };
    plan(&log, vec![], Some(d)).await;
    assert_eq!(json_of(done(r).await).await["ID"], "d1");
    // The status routes take no index.
    for uri in ["/v1/status/leader?index=99", "/v1/status/peers?index=99"] {
        assert_eq!(done(get(&api, uri)).await.status(), StatusCode::OK, "{uri}");
    }
}

type Make = Box<dyn Fn() -> Write>;

fn rand_id() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

// req: BQ-1, API-003 (request limits plan, "Done when": a change of another
// job builds no answer for a query that waits for this one, so it takes no
// turn; a change of its own does)
#[tokio::test(start_paused = true)]
async fn another_jobs_change_takes_no_turn() {
    let (api, log, _clock) = setup().await;
    let register = |id: &str| Write::Register {
        job: Box::new(job(id, 70)),
        eval_id: None,
        submission: ronin_server::commit::Submission::Carried,
    };
    let uri = "/v1/job/web/versions?diffs=true";
    let seen = current(&api, uri).await;
    let r = get(&api, &with_index(uri, seen));
    settle().await;
    let mut held = Vec::new();
    while let Ok(turn) = plan_turn().await {
        held.push(turn);
    }
    log.write(register("other")).await.unwrap();
    tokio::time::sleep(2 * PLAN_WAIT).await;
    assert!(!r.is_finished(), "it answered another job's change");
    drop(held);
    let (written, _) = log.write(register("web")).await.unwrap();
    let r = done(r).await;
    assert_eq!((r.status(), index_of(&r)), (StatusCode::OK, written));
}

// req: BQ-1 (a read of one object is made when that object changed, or is not
// there, and not for a change of another one)
#[tokio::test]
async fn a_read_of_one_object_is_made_for_its_changes() {
    let (api, log, clock) = setup().await;
    let made = AtomicUsize::new(0);
    let q = |index: u64| BlockingQuery {
        index: Some(index.to_string()),
        wait: Some("1m".into()),
        ..Default::default()
    };
    let web = |s: &Snapshot| s.job("default", "web").map(|j| j.modify_index);
    let read = |s: &Snapshot, _: &Listing<'_>| {
        made.fetch_add(1, Ordering::Relaxed);
        let index = web(s).unwrap_or_else(|| s.max_index([Table::Jobs]));
        json_read(&api, index, &web(s))
    };
    let (seen, l) = (web(&log.reader().snapshot()), ListQuery::default());
    let waiting = q(seen.unwrap());
    let mut answer = Box::pin(blocking_object(
        &api,
        &waiting,
        &l,
        &[Table::Jobs],
        web,
        read,
    ));
    let mut writes = async |write, wakes: bool| {
        let write = log.write(write).await.unwrap();
        let answered = tokio::time::timeout(Duration::from_millis(100), &mut answer).await;
        assert_eq!(answered.is_ok(), wakes);
        write.0
    };
    let register = |id: &str| Write::Register {
        job: Box::new(job(id, 70)),
        eval_id: None,
        submission: ronin_server::commit::Submission::Carried,
    };
    writes(register("other"), false).await;
    assert_eq!(made.load(Ordering::Relaxed), 0);
    let purge = Write::Deregister {
        namespace: "default".into(),
        job_id: "web".into(),
        purge: true,
        eval_id: "p1".into(),
    };
    writes(purge, true).await;
    assert_eq!(made.load(Ordering::Relaxed), 1);
    // Its wait ends with an answer all the same.
    log.write(register("web")).await.unwrap();
    let waiting = q(web(&log.reader().snapshot()).unwrap());
    let answer = blocking_object(&api, &waiting, &l, &[Table::Jobs], web, read);
    let ends = async {
        settle().await;
        clock.advance(Duration::from_secs(65));
    };
    let (r, ()) = tokio::join!(answer, ends);
    assert_eq!(r.unwrap().status(), StatusCode::OK);
    assert_eq!(made.load(Ordering::Relaxed), 2);
}

// req: BQ-1 (a 404 blocks too, until the object appears)
#[tokio::test]
async fn a_404_blocks_too() {
    let (api, log, _clock) = setup().await;
    let missing = done(get(&api, "/v1/job/nope")).await;
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    let now = index_of(&missing);
    let r = get(&api, &with_index("/v1/job/nope?wait=1m", now));
    settle().await;
    assert!(!r.is_finished());
    log.write(Write::Register {
        job: Box::new(job("nope", 50)),
        eval_id: None,
        submission: ronin_server::commit::Submission::Carried,
    })
    .await
    .unwrap();
    assert_eq!(done(r).await.status(), StatusCode::OK);
}

// req: BQ-3 (stale is accepted and changes nothing on the only server;
// every state read carries X-Nomad-LastContact: 0, as recorded)
#[tokio::test]
async fn stale_reads_answer_like_others() {
    let (api, _log, _clock) = setup().await;
    let plain = text(done(get(&api, "/v1/job/web")).await).await;
    for uri in ["/v1/job/web?stale", "/v1/job/web?stale=true"] {
        let r = done(get(&api, uri)).await;
        assert_eq!(r.headers()["x-nomad-lastcontact"], "0", "{uri}");
        assert_eq!(text(r).await, plain, "{uri}");
    }
}

// req: BQ-1 (a request dropped while it waits leaves no live watch: the
// next change to its tables clears its registrations)
#[tokio::test]
async fn a_dropped_request_unregisters() {
    let (api, log, _clock) = setup().await;
    let before = log.reader().watch_registrations();
    let now = current(&api, "/v1/jobs").await;
    let r = get(&api, &with_index("/v1/jobs?wait=1m", now));
    settle().await;
    assert!(
        log.reader().watch_registrations() > before,
        "it waits on a watch"
    );
    r.abort();
    settle().await;
    log.write(Write::Register {
        job: Box::new(job("other", 50)),
        eval_id: None,
        submission: ronin_server::commit::Submission::Carried,
    })
    .await
    .unwrap();
    assert_eq!(log.reader().watch_registrations(), before);
}

// req: BQ-1 (a client that closes its connection while it waits drops
// its request: the server can shut down at once, and no watch is left)
#[tokio::test]
async fn a_closed_connection_unregisters() {
    closed_connection_unregisters("").await;
}

// req: BQ-1, API-008 (the same with a compressed answer asked for: the
// compression waits for the answer, so the dropped request drops its watch)
#[tokio::test]
async fn a_closed_connection_unregisters_compressed() {
    closed_connection_unregisters("Accept-Encoding: gzip\r\n").await;
}

/// A blocking request with `headers` whose client goes away while it waits.
async fn closed_connection_unregisters(headers: &str) {
    use tokio::io::AsyncWriteExt;
    let (api, log, _clock) = setup().await;
    let before = log.reader().watch_registrations();
    let now = current(&api, "/v1/jobs").await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(ronin_http::serve(
        listener,
        api,
        ronin_http::connections::Limits::default(),
        async {
            stopped.await.ok();
        },
    ));
    let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
    client
        .write_all(
            format!("GET /v1/jobs?wait=1m&index={now} HTTP/1.1\r\nHost: x\r\n{headers}\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
    for _ in 0..100 {
        if log.reader().watch_registrations() > before {
            break;
        }
        settle().await;
    }
    assert!(
        log.reader().watch_registrations() > before,
        "it waits on a watch"
    );
    drop(client);
    settle().await;
    // A graceful shutdown waits for requests in flight, and nothing wakes
    // this one (no write, no clock): it ends only if the request is gone.
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), server)
        .await
        .expect("no request is left in flight")
        .unwrap()
        .unwrap();
    log.write(Write::Register {
        job: Box::new(job("other", 50)),
        eval_id: None,
        submission: ronin_server::commit::Submission::Carried,
    })
    .await
    .unwrap();
    assert_eq!(log.reader().watch_registrations(), before);
}

// req: BQ-1 (an index ahead of the state waits past changes that only
// reach it, until the wait ends: an answer needs a greater index)
#[tokio::test]
async fn an_index_ahead_waits_past_changes() {
    let (api, log, clock) = setup().await;
    let next = log.reader().snapshot().index() + 1;
    let r = get(&api, &with_index("/v1/jobs?wait=16s", next));
    settle().await;
    let (written, _) = log
        .write(Write::Register {
            job: Box::new(job("web", 80)),
            eval_id: None,
            submission: ronin_server::commit::Submission::Carried,
        })
        .await
        .unwrap();
    settle().await;
    assert_eq!(written, next);
    assert!(!r.is_finished(), "{written} is not past {next}");
    clock.advance(Duration::from_secs(17));
    assert_eq!(index_of(&done(r).await), written);
}

// req: BQ-1, API-005 (a filter is not evaluated, so not refused either, before
// there is a change to show)
#[tokio::test]
async fn a_bad_filter_waits_for_a_change_too() {
    let (api, log, _clock) = setup().await;
    let seen = current(&api, "/v1/jobs").await;
    let r = get(&api, &with_index("/v1/jobs?filter=(", seen));
    settle().await;
    assert!(!r.is_finished());
    log.write(Write::Register {
        job: Box::new(job("web", 80)),
        eval_id: None,
        submission: ronin_server::commit::Submission::Carried,
    })
    .await
    .unwrap();
    assert_eq!(done(r).await.status(), StatusCode::BAD_REQUEST);
}

/// Single reads answer at their object's own `ModifyIndex`, a 404 at the
/// table's (recorded `backlog` `da-deployment-read`, `da-summary`,
/// `backlog-client` `pa-allocation`, `node`; plan Q130). A blocking read
/// at the object's index waits for that object: a write of another object
/// of the same table does not wake it.
mod single_reads_answer_the_objects_index {
    use super::*;

    /// Reads `uri` (another object of its table was written after it) and
    /// `missing`, then blocks on `uri` at its index: `other` must not wake
    /// it, `own` must.
    #[allow(clippy::too_many_arguments)]
    async fn check(
        api: &Api,
        log: &LocalLog,
        table: ronin_state::Table,
        uri: &str,
        own_index: u64,
        missing: &str,
        other: Write,
        own: Write,
    ) {
        let r = done(get(api, uri)).await;
        assert_eq!(r.status(), StatusCode::OK, "{uri}");
        let latest = log.reader().snapshot().index();
        assert!(
            own_index < latest,
            "{uri}: another object was written later"
        );
        assert_eq!(index_of(&r), own_index, "{uri} answers its own index");
        let r = done(get(api, missing)).await;
        assert_eq!(r.status(), StatusCode::NOT_FOUND, "{missing}");
        assert_eq!(index_of(&r), latest, "{missing} answers the table's index");
        let waiting = get(api, &with_index(&format!("{uri}?wait=1m"), own_index));
        settle().await;
        assert!(!waiting.is_finished(), "{uri} answered early");
        let (other_index, _) = log.write(other).await.unwrap();
        assert_eq!(
            log.reader().snapshot().table_index(table),
            other_index,
            "{uri}: the other write moved the table"
        );
        settle().await;
        assert!(
            !waiting.is_finished(),
            "{uri}: another object's write at {other_index} woke it"
        );
        let (written, _) = log.write(own).await.unwrap();
        let r = done_for(uri, waiting).await;
        assert_eq!(r.status(), StatusCode::OK, "{uri}");
        assert_eq!(index_of(&r), written, "{uri} wakes on its own write");
    }

    fn a_deployment(id: &str, status: &str) -> Deployment {
        Deployment {
            id: id.into(),
            namespace: "default".into(),
            job_id: "web".into(),
            status: status.into(),
            ..Default::default()
        }
    }

    fn placed(allocs: Vec<Allocation>, deployment: Option<Deployment>) -> Write {
        Write::Plan(
            PlanQueue::default().ticket(),
            PlanResult {
                committed: PlanRequest {
                    upsert: indexmap::IndexMap::from([("n1".to_string(), allocs)]),
                    deployment,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
    }

    // req: API-004 (a deployment read answers the deployment's index)
    #[tokio::test]
    async fn deployment() {
        let (api, log, _clock) = setup().await;
        plan(&log, vec![], Some(a_deployment("d1", "running"))).await;
        let own = log
            .reader()
            .snapshot()
            .deployment("d1")
            .unwrap()
            .modify_index;
        plan(&log, vec![], Some(a_deployment("d2", "running"))).await;
        check(
            &api,
            &log,
            ronin_state::Table::Deployment,
            "/v1/deployment/d1",
            own,
            "/v1/deployment/nope",
            placed(vec![], Some(a_deployment("d2", "paused"))),
            placed(vec![], Some(a_deployment("d1", "paused"))),
        )
        .await;
    }

    // req: API-004 (a job summary read answers the summary's index)
    #[tokio::test]
    async fn summary() {
        let (api, log, _clock) = setup().await;
        let own = log
            .reader()
            .snapshot()
            .job_summary("default", "web")
            .unwrap()
            .modify_index;
        let register = |id: &str, priority| Write::Register {
            job: Box::new(job(id, priority)),
            eval_id: None,
            submission: ronin_server::commit::Submission::Carried,
        };
        log.write(register("other", 50)).await.unwrap();
        check(
            &api,
            &log,
            ronin_state::Table::JobSummary,
            "/v1/job/web/summary",
            own,
            "/v1/job/nope/summary",
            // A placement for `other` rewrites its summary.
            placed(
                vec![Allocation {
                    id: "o1".into(),
                    job_id: "other".into(),
                    job: Some(Arc::new(job("other", 50))),
                    ..alloc("o1")
                }],
                None,
            ),
            placed(vec![alloc("a2")], None),
        )
        .await;
    }

    // req: API-004 (an allocation read answers the allocation's index)
    #[tokio::test]
    async fn allocation() {
        let (api, log, _clock) = setup().await;
        let own = log.reader().snapshot().alloc("a1").unwrap().modify_index;
        plan(&log, vec![alloc("a2")], None).await;
        check(
            &api,
            &log,
            ronin_state::Table::Allocs,
            "/v1/allocation/a1",
            own,
            "/v1/allocation/nope",
            placed(vec![alloc("a3")], None),
            Write::StopAlloc {
                alloc_id: "a1".into(),
                eval_id: "s1".into(),
            },
        )
        .await;
    }

    // req: API-004 (a node read answers the node's index)
    #[tokio::test]
    async fn node() {
        let (api, log, _clock) = setup().await;
        let own = log.reader().snapshot().node("n1").unwrap().modify_index;
        log.write(Write::UpsertNode(Box::new(Node {
            id: "n2".into(),
            scheduling_eligibility: "eligible".into(),
            ..Default::default()
        })))
        .await
        .unwrap();
        let eligibility = |id: &str| Write::Eligibility {
            node_id: id.into(),
            eligibility: "ineligible".into(),
            seed: None,
        };
        check(
            &api,
            &log,
            ronin_state::Table::Nodes,
            "/v1/node/n1",
            own,
            "/v1/node/nope",
            eligibility("n2"),
            eligibility("n1"),
        )
        .await;
    }
}
