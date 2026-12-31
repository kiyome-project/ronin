//! The RPC caller (`fixtures rpc-call`) against a small RPC server of its own.

#![allow(clippy::unwrap_used, clippy::expect_used)] // test-only crate

use std::net::SocketAddr;
use std::sync::Arc;

use assert_cmd::Command;
use kiyome_rpc::{Reply, Router, serve_session};
use ronin_rpc::{SESSION_BYTE, session_config};
use serde_json::{Value, json};
use tokio::io::AsyncReadExt as _;
use tokio::net::TcpListener;
use tokio::sync::Barrier;

/// `Echo` answers with its request, `Raw` with the bytes in `RAW`, `Pair` once
/// two of them wait; `Refuse` is an error, and `Never` has no answer.
#[derive(Clone)]
struct Server(Arc<Barrier>);

/// `{"a": 5 bytes that are no text, "b": [-1, 1.5, true, nil]}`
const RAW: &[u8] =
    b"\x82\xa1a\xa5\xff\x00\x01\x02\x03\xa1b\x94\xff\xcb\x3f\xf8\0\0\0\0\0\0\xc3\xc0";

impl Router for Server {
    async fn call(&self, method: String, body: Vec<u8>, _: SocketAddr) -> Reply {
        match method.as_str() {
            "Echo" => Ok(body),
            "Raw" => Ok(RAW.to_vec()),
            // An array of 70 000 nils.
            "Long" => Ok([&b"\xdd\0\x01\x11\x70"[..], &vec![0xc0; 70_000]].concat()),
            "Refuse" => Err("Permission denied".into()),
            "Pair" => {
                self.0.wait().await;
                Ok(body)
            }
            _ => std::future::pending().await,
        }
    }
}

/// The address of a [`Server`] that runs until the test ends.
fn server() -> SocketAddr {
    let (tell, told) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build();
        runtime.unwrap().block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            tell.send(listener.local_addr().unwrap()).unwrap();
            let server = Server(Arc::new(Barrier::new(2)));
            loop {
                let (mut io, peer) = listener.accept().await.unwrap();
                assert_eq!(io.read_u8().await.unwrap(), SESSION_BYTE);
                let session = serve_session(Box::new(io), peer, server.clone(), session_config());
                tokio::spawn(session);
            }
        });
    });
    told.recv().unwrap()
}

/// What the command prints for `calls`, with a limit of 1 s; or its error.
fn call(addr: SocketAddr, calls: &str) -> Result<Vec<Value>, String> {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("calls.jsonl");
    std::fs::write(&file, calls).unwrap();
    let output = Command::cargo_bin("xtask")
        .unwrap()
        .args(["fixtures", "rpc-call", "--limit", "1", "--addr"])
        .arg(addr.to_string())
        .arg("--calls")
        .arg(&file)
        .output()
        .unwrap();
    if !output.status.success() {
        return Err(String::from_utf8(output.stderr).unwrap());
    }
    let out = String::from_utf8(output.stdout).unwrap();
    let lines = out.lines().map(|line| {
        let mut line: Value = serde_json::from_str(line).unwrap();
        assert!(line.as_object_mut().unwrap().remove("ms").unwrap().is_u64());
        line
    });
    Ok(lines.collect())
}

/// One line of the file.
fn line(name: &str, method: &str, body: &Value, with: &[&str]) -> String {
    json!({"name": name, "method": method, "body": body, "with": with}).to_string() + "\n"
}

// req: CR-2
#[test]
fn answers_and_errors_come_in_the_order_of_the_file() {
    let body = json!({"N": 300, "S": "s", "Z": null, "L": [-1, {}]});
    // Deeper than serde_json reads by itself.
    let deep = format!("{}1{}", "[".repeat(200), "]".repeat(200));
    let calls = [
        line("answer", "Echo", &body, &[]),
        line("raw", "Raw", &Value::Null, &[]),
        line("error", "Refuse", &json!({}), &[]),
        line("long", "Long", &json!({}), &[]),
        format!("{{\"name\":\"deep\",\"method\":\"Refuse\",\"body\":{deep}}}\n"),
    ];
    assert_eq!(
        call(server(), &calls.concat()).unwrap(),
        [
            json!({"name": "answer", "answer": body}),
            json!({"name": "raw", "answer": {
                "a": {"base64": "/wABAgM="}, "b": [-1, 1.5, true, null],
            }}),
            json!({"name": "error", "error": "Permission denied"}),
            json!({"name": "long", "error": "no answer: input exceeds the decode budget of 65536 units"}),
            json!({"name": "deep", "error": "Permission denied"}),
        ]
    );
}

// req: CR-2 (each `Pair` is answered only while the other one waits, and the
// call between them in the file is made afterwards)
#[test]
fn calls_that_name_each_other_run_side_by_side() {
    let calls = [
        line("one", "Pair", &json!(1), &["two"]),
        line("alone", "Echo", &json!(3), &[]),
        line("two", "Pair", &json!(2), &["one"]),
    ];
    let want = [
        json!({"name": "one", "answer": 1}),
        json!({"name": "alone", "answer": 3}),
        json!({"name": "two", "answer": 2}),
    ];
    assert_eq!(call(server(), &calls.concat()).unwrap(), want);
    let nobody = line("one", "Echo", &json!(1), &["nobody"]);
    let err = call(server(), &nobody).unwrap_err();
    assert!(err.contains("one runs with nobody"), "{err}");
}

// req: CR-2
#[test]
fn a_server_that_is_not_there_or_never_answers_is_told_apart() {
    // Free again at the end of the statement.
    let gone = std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .unwrap();
    let echo = line("refused", "Echo", &json!({}), &[]);
    let got = call(gone, &echo).unwrap();
    let error = got.first().unwrap()["error"].as_str().unwrap();
    assert!(
        error.starts_with("no answer: Connection refused"),
        "{error}"
    );

    let never = line("never", "Never", &json!({}), &[]);
    assert_eq!(
        call(server(), &never).unwrap(),
        [json!({"name": "never", "error": "still waiting after 1 s"})]
    );
    let err = call(gone, "{\"name\": 1}").unwrap_err();
    assert!(err.contains("calls.jsonl"), "{err}");
}
