//! Recording TCP proxy: `proxy LISTEN UPSTREAM OUTDIR [MODE]`. Each accepted
//! connection N is written to OUTDIR/N.c2s and OUTDIR/N.s2c (raw bytes, as
//! passed on). MODE `calls` also writes each RPC with its time to
//! OUTDIR/calls.jsonl; `null-identity` does so and sets `SignedIdentity` to
//! nil in what the client gets (`tap.rs`), the log keeping the original;
//! `as=ADDR` does as `calls` and names ADDR, of UPSTREAM's length, to the
//! client where a server names UPSTREAM, so that the client stays here.
use std::io::Write;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::json;
use spike_codec_msgpack::msgpack::Value;
use spike_codec_msgpack::rpc::Dir;
use spike_codec_msgpack::tap::Tap;
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// The RPCs of one direction of one connection, on their way to the log.
struct Calls {
    tap: Tap,
    conn: usize,
    dir: &'static str,
    log: Arc<Mutex<std::fs::File>>,
    /// What the client gets in place of what.
    named: Option<(String, String)>,
}

impl Calls {
    fn pass(&mut self, bytes: &[u8]) -> std::io::Result<Vec<u8>> {
        let (mut out, rpcs) = self.tap.push(bytes).map_err(|e| {
            eprintln!("proxy: conn {} {}: {e}", self.conn, self.dir);
            std::io::Error::other(e)
        })?;
        for r in rpcs {
            let ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("after 1970")
                .as_millis() as u64;
            let line = json!({
                "ms": ms, "conn": self.conn, "dir": self.dir, "stream": r.stream,
                "header": to_json(&r.header), "body": to_json(&r.body), "nulled": r.nulled,
            });
            writeln!(self.log.lock().expect("log"), "{line}")?;
        }
        if let Some((from, to)) = &self.named {
            // shortcut: an address cut in two by a read is passed on as it is,
            // until a run shows calls that go past the proxy.
            for at in 0..out.len().saturating_sub(from.len() - 1) {
                if out[at..].starts_with(from.as_bytes()) {
                    out[at..at + to.len()].copy_from_slice(to.as_bytes());
                }
            }
        }
        Ok(out)
    }
}

fn to_json(v: &Value) -> serde_json::Value {
    let text = |b: &[u8]| String::from_utf8_lossy(b).into_owned();
    match v {
        Value::Nil => json!(null),
        Value::Bool(b) => json!(b),
        Value::Uint(u) => json!(u),
        Value::Int(i) => json!(i),
        Value::F32(f) => json!(f),
        Value::F64(f) => json!(f),
        Value::Raw(b) | Value::Bin(b) | Value::Ext(_, b) => json!(text(b)),
        Value::Array(items) => items.iter().map(to_json).collect(),
        Value::Map(entries) => entries
            .iter()
            .map(|(k, v)| {
                (
                    k.as_str().map_or(format!("{k:?}"), str::to_string),
                    to_json(v),
                )
            })
            .collect(),
    }
}

async fn pump(
    mut from: tokio::net::tcp::OwnedReadHalf,
    mut to: tokio::net::tcp::OwnedWriteHalf,
    mut log: File,
    mut calls: Option<Calls>,
) -> std::io::Result<()> {
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let n = from.read(&mut buf).await?;
        if n == 0 {
            to.shutdown().await.ok();
            log.flush().await?;
            return Ok(());
        }
        let passed = match &mut calls {
            Some(c) => c.pass(&buf[..n])?,
            None => buf[..n].to_vec(),
        };
        log.write_all(&passed).await?;
        to.write_all(&passed).await?;
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    let mode = args.get(3).cloned();
    args.truncate(3);
    let [listen, upstream, out] =
        <[String; 3]>::try_from(args).expect("proxy LISTEN UPSTREAM OUTDIR [MODE]");
    let mut named = None;
    let null_identity = match mode.as_deref() {
        None | Some("calls") => false,
        Some("null-identity") => true,
        Some(m)
            if m.strip_prefix("as=")
                .is_some_and(|a| a.len() == upstream.len()) =>
        {
            named = Some((upstream.clone(), m["as=".len()..].to_string()));
            false
        }
        Some(m) => panic!("no mode {m}"),
    };
    tokio::fs::create_dir_all(&out).await?;
    let calls = match mode {
        Some(_) => Some(Arc::new(Mutex::new(std::fs::File::create(format!(
            "{out}/calls.jsonl"
        ))?))),
        None => None,
    };
    let listener = TcpListener::bind(&listen).await?;
    let next = Arc::new(AtomicUsize::new(0));
    eprintln!("proxy: {listen} -> {upstream}, recording to {out}");
    loop {
        let (client, peer) = listener.accept().await?;
        let id = next.fetch_add(1, Ordering::SeqCst);
        let (upstream, out) = (upstream.clone(), out.clone());
        let tap = |dir, name| {
            calls.clone().map(|log| Calls {
                tap: Tap::new(dir, null_identity),
                conn: id,
                dir: name,
                log,
                named: named.clone().filter(|_| name == "s2c"),
            })
        };
        let (up, down) = (
            tap(Dir::ClientToServer, "c2s"),
            tap(Dir::ServerToClient, "s2c"),
        );
        tokio::spawn(async move {
            let server = match TcpStream::connect(&upstream).await {
                Ok(s) => s,
                Err(e) => return eprintln!("proxy: conn {id} from {peer}: {e}"),
            };
            eprintln!("proxy: conn {id} from {peer}");
            let c2s = File::create(format!("{out}/{id:03}.c2s"))
                .await
                .expect("c2s");
            let s2c = File::create(format!("{out}/{id:03}.s2c"))
                .await
                .expect("s2c");
            let (cr, cw) = client.into_split();
            let (sr, sw) = server.into_split();
            let a = tokio::spawn(pump(cr, sw, c2s, up));
            let b = tokio::spawn(pump(sr, cw, s2c, down));
            let _ = tokio::join!(a, b);
        });
    }
}
