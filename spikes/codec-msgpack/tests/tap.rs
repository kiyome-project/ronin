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

#[test]
fn only_the_signed_identity_becomes_nil() {
    let (c2s, s2c) = (recorded("000.c2s"), recorded("000.s2c"));
    for n in [1, 13, 1 << 16] {
        let (out, rpcs) = through(Tap::new(Dir::ServerToClient, true), &s2c, n);
        let (before, after) = (split(&c2s, &s2c).unwrap(), split(&c2s, &out).unwrap());
        assert_eq!(before.frames, after.frames);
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
