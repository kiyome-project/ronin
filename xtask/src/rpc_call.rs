//! Single calls to a server's RPC port (`fixtures rpc-call`; `docs/protocol/rpc.md`
//! §4): what a made-up node says and what it is told. `devenv/scripts/rpc-errors.sh`
//! runs it against the reference and against ronin.
//!
//! Each line of the calls file is one call, and each has a connection of its own:
//!
//! ```json
//! {"name": "beat", "method": "Node.UpdateStatus", "body": {"NodeID": "..."}, "with": ["read"]}
//! ```
//!
//! They run one after another; those that name each other in `with` start
//! together. The output has a line for each, in the order of the file:
//! `{"name", "ms", "answer"}`, or `error` in place of `answer`. An error that no
//! server gave starts with `no answer: ` or is `still waiting after <n> s`.

use std::collections::BTreeMap;
use std::fmt::Display;
use std::io::Write;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use anyhow::{Result, ensure};
use kiyome_rpc::{CallError, Pool, TokioNet};
use serde::{Deserialize, Serialize, Serializer};
use serde_json::{Value, json};
use tokio::task::JoinSet;

/// One line of the calls file.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Call {
    name: String,
    method: String,
    /// Sent as msgpack as it stands.
    body: Value,
    /// The names of the calls that start together with this one.
    #[serde(default)]
    with: Vec<String>,
}

/// Makes the calls in `calls` to `addr`, each for `limit` at most, and prints
/// what came of them.
///
/// # Errors
/// A line that is no call, a `with` that names no call of the same group, or a
/// failure to print. A call that fails is no error.
pub fn run(addr: SocketAddr, calls: &str, limit: Duration, out: &mut dyn Write) -> Result<()> {
    let groups = groups(calls)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let mut lines = Vec::new();
    for group in groups {
        let mut running = JoinSet::new();
        for (at, call) in group {
            running.spawn_on(
                async move { (at, make(addr, call, limit).await) },
                runtime.handle(),
            );
        }
        lines.extend(runtime.block_on(running.join_all()));
    }
    lines.sort_by_key(|(at, _)| *at);
    for (_, line) in lines {
        writeln!(out, "{line}")?;
    }
    Ok(())
}

/// The calls with their places in the file, those that run together in one group.
fn groups(calls: &str) -> Result<Vec<Vec<(usize, Call)>>> {
    let mut read = serde_json::Deserializer::from_str(calls);
    // A body may be nested deeper than the 128 levels it takes by itself.
    read.disable_recursion_limit();
    let calls = read.into_iter().collect::<Result<Vec<Call>, _>>()?;
    let mut left: Vec<_> = calls.into_iter().enumerate().collect();
    let mut groups = Vec::new();
    while let Some((_, first)) = left.first() {
        let (name, with) = (first.name.clone(), first.with.clone());
        let (group, rest): (Vec<_>, Vec<_>) = left
            .into_iter()
            .partition(|(_, c)| c.name == name || with.contains(&c.name) || c.with.contains(&name));
        for (_, call) in &group {
            for other in &call.with {
                ensure!(
                    group.iter().any(|(_, c)| c.name == *other),
                    "{} runs with {other}, which is no call of its group",
                    call.name
                );
            }
        }
        groups.push(group);
        left = rest;
    }
    Ok(groups)
}

/// Makes one call over a connection of its own; its line of the output.
async fn make(addr: SocketAddr, call: Call, limit: Duration) -> Value {
    let started = Instant::now();
    let answer = ask(addr, &call, limit).await;
    let ms = started.elapsed().as_millis();
    let ms = u64::try_from(ms).unwrap_or(u64::MAX);
    match answer {
        Ok(answer) => json!({"name": call.name, "ms": ms, "answer": answer}),
        Err(error) => json!({"name": call.name, "ms": ms, "error": error}),
    }
}

/// The answer to one call, or the error as the output has it.
async fn ask(addr: SocketAddr, call: &Call, limit: Duration) -> Result<Answer, String> {
    let body = ronin_rpc::encode(&call.body).map_err(no_answer)?;
    let pool = Pool::new(TokioNet, ronin_rpc::pool_config(limit));
    let reply = pool.call(&addr.to_string(), &call.method, &body).await;
    let reply = reply.map_err(|e| match e {
        CallError::Remote(text) => text,
        CallError::Timeout => format!("still waiting after {} s", limit.as_secs()),
        e => no_answer(e),
    })?;
    ronin_rpc::decode(&reply).map_err(no_answer)
}

/// An error that no server gave.
fn no_answer(why: impl Display) -> String {
    format!("no answer: {why}")
}

/// Any msgpack value whose maps have text as keys, to be printed as JSON. Bytes
/// that are no text are `{"base64": "..."}`.
#[derive(Deserialize, Serialize)]
#[serde(untagged)]
enum Answer {
    Nil(()),
    Bool(bool),
    Uint(u64),
    Int(i64),
    Float(f64),
    Text(String),
    Bytes(
        #[serde(
            deserialize_with = "ronin_rpc::raw::deserialize",
            serialize_with = "marked"
        )]
        Vec<u8>,
    ),
    List(Vec<Answer>),
    Map(BTreeMap<String, Answer>),
}

/// Writes `bytes` as `{"base64": "..."}`.
fn marked<S: Serializer>(bytes: &[u8], s: S) -> Result<S::Ok, S::Error> {
    json!({"base64": base64(bytes)}).serialize(s)
}

/// Standard base64, with padding.
fn base64(bytes: &[u8]) -> String {
    const DIGITS: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let digits = |chunk: &[u8]| {
        let byte = |at| usize::from(chunk.get(at).copied().unwrap_or_default());
        let bits = byte(0) << 16 | byte(1) << 8 | byte(2);
        let digit = |at| DIGITS.get(bits >> (18 - 6 * at) & 63).copied();
        let used = chunk.len() + 1;
        [0, 1, 2, 3].map(|at| char::from(digit(at).filter(|_| at < used).unwrap_or(b'=')))
    };
    bytes.chunks(3).flat_map(digits).collect()
}
