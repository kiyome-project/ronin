//! A recorded connection of a Nomad 2.0.7 client, and the registration in it.

use ronin_rpc::decode;
use ronin_structs::NodeRegisterRequest;
use tokio::io::{AsyncRead, AsyncReadExt as _};

/// One direction of the recorded connection.
pub fn recorded(direction: &str) -> Vec<u8> {
    let conns = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/wire/rpc/nomad-2.0.7/conns"
    );
    std::fs::read(format!("{conns}/000.{direction}")).unwrap()
}

/// Reads yamux frames from `io` until their data has `len` bytes; the data.
pub async fn data(io: &mut (impl AsyncRead + Unpin), len: usize) -> Vec<u8> {
    let mut got = Vec::new();
    while got.len() < len {
        let mut head = [0; 12];
        io.read_exact(&mut head).await.unwrap();
        let [_, kind, .., a, b, c, d] = head;
        if kind == 0 {
            let more = u64::from(u32::from_be_bytes([a, b, c, d]));
            (&mut *io).take(more).read_to_end(&mut got).await.unwrap();
        }
    }
    got
}

/// The first `Node.Register` of the recorded client, but for its secret, which
/// is made up here.
pub async fn registration() -> NodeRegisterRequest {
    // The first stream's bytes as far as its third call.
    let sent = data(&mut &recorded("c2s")[1..], 4167).await;
    let of = |what: &[u8]| sent.windows(what.len()).rposition(|w| w == what).unwrap();
    let method = b"\xadNode.Register";
    let body = &sent[of(method) + method.len()..of(b"\x82\xa3Seq")];
    let mut req: NodeRegisterRequest = decode(body).unwrap();
    req.node.as_mut().unwrap().secret_id = SECRET.into();
    req
}

/// Made up; no answer may have it.
pub const SECRET: &str = "5ec2e700-0000-4000-8000-00000000beef";
