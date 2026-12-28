//! The recorded connection through a [`Tap`]: only the identity goes.
use std::path::Path;

use spike_codec_msgpack::msgpack::Value;
use spike_codec_msgpack::rpc::{Dir, split};
use spike_codec_msgpack::tap::{Rpc, Tap};

fn recorded(name: &str) -> Vec<u8> {
    let conns =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/wire/rpc/nomad-2.0.7/conns");
    std::fs::read(conns.join(name)).unwrap()
}

/// In pieces of `n` bytes, so frames and values arrive cut.
fn through(mut tap: Tap, bytes: &[u8], n: usize) -> (Vec<u8>, Vec<Rpc>) {
    let (mut out, mut rpcs) = (Vec::new(), Vec::new());
    for piece in bytes.chunks(n) {
        let (o, r) = tap.push(piece).unwrap();
        out.extend(o);
        rpcs.extend(r);
    }
    (out, rpcs)
}

/// `out` holds the messages of `before`, but for one with its token cut out.
fn assert_only_identity_gone(c2s: &[u8], before: &[u8], out: &[u8]) {
    let (before, after) = (split(c2s, before).unwrap(), split(c2s, out).unwrap());
    assert!(after.incomplete.is_empty());
    assert_eq!(before.messages.len(), after.messages.len());
    let mut changed = 0;
    for (a, b) in before.messages.iter().zip(&after.messages) {
        assert_eq!((a.dir, a.stream, a.index), (b.dir, b.stream, b.index));
        if a.bytes == b.bytes {
            continue;
        }
        changed += 1;
        // The answer with the token cut out by hand.
        let key = b"\xaeSignedIdentity\xda";
        let at = a.bytes.windows(key.len()).position(|w| w == key).unwrap() + key.len();
        let len = usize::from(u16::from_be_bytes([a.bytes[at], a.bytes[at + 1]]));
        let want = [&a.bytes[..at - 1], b"\xc0", &a.bytes[at + 2 + len..]].concat();
        assert_eq!(b.bytes, want);
    }
    assert_eq!(changed, 1, "the recording has one identity");
}

/// The yamux frames of the server's side: header and payload.
fn frames(mut bytes: &[u8]) -> Vec<(&[u8], &[u8])> {
    let mut out = Vec::new();
    while !bytes.is_empty() {
        let (header, rest) = bytes.split_at(12);
        let len = u32::from_be_bytes(header[8..].try_into().unwrap()) as usize;
        let (payload, rest) = rest.split_at(if header[1] == 0 { len } else { 0 });
        out.push((header, payload));
        bytes = rest;
    }
    out
}

#[test]
fn only_the_signed_identity_becomes_nil() {
    let (c2s, s2c) = (recorded("000.c2s"), recorded("000.s2c"));
    for n in [1, 13, 1 << 16] {
        let (out, rpcs) = through(Tap::new(Dir::ServerToClient, true), &s2c, n);
        assert_only_identity_gone(&c2s, &s2c, &out);
        let nulled: Vec<_> = rpcs.iter().filter(|r| r.nulled).collect();
        assert_eq!(nulled.len(), 1);
        assert_eq!(
            nulled[0]
                .header
                .get("ServiceMethod")
                .and_then(Value::as_str),
            Some("Node.Register")
        );
    }
}

#[test]
fn a_value_split_over_frames_comes_out_whole() {
    const FLAG: u8 = 2; // ACK, on a frame that ends inside the identity
    let (c2s, s2c) = (recorded("000.c2s"), recorded("000.s2c"));
    let (mut small, mut flagged) = (Vec::new(), 0);
    for (header, payload) in frames(&s2c) {
        if payload.is_empty() {
            small.extend_from_slice(header);
        }
        let token = payload.windows(14).position(|w| w == b"SignedIdentity");
        for (i, piece) in payload.chunks(7).enumerate() {
            let mut header = header.to_vec();
            header[8..].copy_from_slice(&(piece.len() as u32).to_be_bytes());
            if payload.len() > 1000 && token.is_some_and(|t| i == (t + 100) / 7) {
                header[3] |= FLAG;
                flagged += 1;
            }
            small.extend(header);
            small.extend_from_slice(piece);
        }
    }
    assert_eq!(flagged, 1);
    let (out, _) = through(Tap::new(Dir::ServerToClient, true), &small, 1 << 16);
    assert_only_identity_gone(&c2s, &small, &out);
    assert!(frames(&out).len() < frames(&small).len(), "held back");
    // The frame's payload was held back, its flag was not.
    assert!(
        frames(&out)
            .iter()
            .any(|(h, p)| h[1] == 0 && h[3] == FLAG && p.is_empty())
    );
}

#[test]
fn without_the_mode_every_byte_is_kept() {
    for (name, dir) in [
        ("000.c2s", Dir::ClientToServer),
        ("000.s2c", Dir::ServerToClient),
    ] {
        let bytes = recorded(name);
        for n in [1, 1 << 16] {
            let (out, rpcs) = through(Tap::new(dir, false), &bytes, n);
            assert!(out == bytes, "{name} in pieces of {n}");
            assert!(rpcs.len() > 30 && rpcs.iter().all(|r| !r.nulled));
        }
    }
}
