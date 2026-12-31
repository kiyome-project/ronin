//! Recording TCP proxy: `proxy LISTEN UPSTREAM OUTDIR [MODE]`. Each accepted
//! connection N is written to OUTDIR/N.c2s and OUTDIR/N.s2c (raw bytes, as
//! passed on). A MODE also writes each RPC with its time to OUTDIR/calls.jsonl,
//! and each piece of a stream that is not msgpack RPC to OUTDIR/streams.jsonl,
//! in base64; both as the sender wrote them. `calls` changes nothing;
//! `null-identity`, `fail=METHOD:TEXT` and `as=FROM=TO[,FROM=TO...]` change what
//! the client gets (`tap.rs`). With `as`, addresses of equal length, a server
//! can name its own address and the client still stays here.
//! In an OUTDIR with recordings it goes on with the next number and appends to
//! the logs, so a restart writes over nothing.
use std::io::Write;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::json;
use spike_codec_msgpack::msgpack::Value;
use spike_codec_msgpack::tap::{Mode, Tap};
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// calls.jsonl and streams.jsonl.
type Logs = Arc<Mutex<[std::fs::File; 2]>>;

/// One direction of one connection, on its way to the logs.
struct Calls {
    tap: Tap,
    conn: usize,
    dir: &'static str,
    logs: Logs,
}

impl Calls {
    fn pass(&mut self, bytes: &[u8]) -> std::io::Result<Vec<u8>> {
        let passed = self.tap.push(bytes);
        let ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("after 1970")
            .as_millis() as u64;
        let mut logs = self.logs.lock().expect("logs");
        // Each line in one write, so that a killed proxy leaves none cut.
        for r in passed.rpcs {
            let line = json!({
                "ms": ms, "conn": self.conn, "dir": self.dir, "stream": r.stream,
                "header": to_json(&r.header), "body": to_json(&r.body),
                "nulled": r.nulled, "failed": r.failed,
            });
            logs[0].write_all(format!("{line}\n").as_bytes())?;
        }
        for p in passed.pieces {
            let mut line =
                json!({"ms": ms, "conn": self.conn, "dir": self.dir, "stream": p.stream});
            match p.bytes {
                Ok(bytes) => line["bytes"] = json!(base64(&bytes)),
                Err(e) => line["error"] = json!(format!("the rest is not read: {e}")),
            }
            logs[1].write_all(format!("{line}\n").as_bytes())?;
        }
        Ok(passed.bytes)
    }
}

fn base64(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for c in bytes.chunks(3) {
        let n = u32::from_be_bytes([0, c[0], *c.get(1).unwrap_or(&0), *c.get(2).unwrap_or(&0)]);
        for i in 0..4 {
            let digit = DIGITS[(n >> (18 - 6 * i)) as usize & 63];
            out.push(if i > c.len() { '=' } else { digit.into() });
        }
    }
    out
}

/// The number after the last connection recorded in `out`.
fn next_conn(out: &str) -> std::io::Result<usize> {
    let mut next = 0;
    for entry in std::fs::read_dir(out)? {
        let path = entry?.path();
        if path.extension().is_some_and(|e| e == "c2s" || e == "s2c")
            && let Some(id) = path
                .file_stem()
                .and_then(|s| s.to_str()?.parse::<usize>().ok())
        {
            next = next.max(id + 1);
        }
    }
    Ok(next)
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
    let mode = mode.as_deref().map(Mode::parse);
    std::fs::create_dir_all(&out)?;
    let logs = match mode {
        Some(_) => {
            let log = |name| {
                std::fs::File::options()
                    .append(true)
                    .create(true)
                    .open(format!("{out}/{name}.jsonl"))
            };
            Some(Arc::new(Mutex::new([log("calls")?, log("streams")?])))
        }
        None => None,
    };
    let listener = TcpListener::bind(&listen).await?;
    let next = Arc::new(AtomicUsize::new(next_conn(&out)?));
    eprintln!("proxy: {listen} -> {upstream}, recording to {out}");
    loop {
        let (client, peer) = listener.accept().await?;
        let id = next.fetch_add(1, Ordering::SeqCst);
        let (upstream, out) = (upstream.clone(), out.clone());
        let (mut up, mut down) = (None, None);
        if let (Some(mode), Some(logs)) = (&mode, &logs) {
            let [c2s, s2c] = Tap::pair(mode);
            let calls = |tap, dir| {
                Some(Calls {
                    tap,
                    conn: id,
                    dir,
                    logs: logs.clone(),
                })
            };
            (up, down) = (calls(c2s, "c2s"), calls(s2c, "s2c"));
        }
        tokio::spawn(async move {
            let server = match TcpStream::connect(&upstream).await {
                Ok(s) => s,
                Err(e) => return eprintln!("proxy: conn {id} from {peer}: {e}"),
            };
            eprintln!("proxy: conn {id} from {peer}");
            let c2s = File::create_new(format!("{out}/{id:03}.c2s"))
                .await
                .expect("c2s");
            let s2c = File::create_new(format!("{out}/{id:03}.s2c"))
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_pads_the_last_piece() {
        for (bytes, text) in [
            ("", ""),
            ("a", "YQ=="),
            ("ab", "YWI="),
            ("abca", "YWJjYQ=="),
        ] {
            assert_eq!(base64(bytes.as_bytes()), text);
        }
        assert_eq!(base64(&[0xff, 0xef, 0xbe]), "/+++");
    }

    #[test]
    fn a_new_start_takes_the_next_number() {
        let out = std::env::temp_dir().join(format!("proxy-{}", std::process::id()));
        std::fs::create_dir(&out).unwrap();
        let next = || next_conn(out.to_str().unwrap()).unwrap();
        assert_eq!(next(), 0);
        // One side alone: the proxy was killed between the two files.
        for name in ["000.c2s", "000.s2c", "1002.c2s", "calls.jsonl"] {
            std::fs::write(out.join(name), "").unwrap();
        }
        assert_eq!(next(), 1003);
        std::fs::remove_dir_all(&out).unwrap();
    }
}
