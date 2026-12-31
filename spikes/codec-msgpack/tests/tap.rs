//! The recorded connection through a pair of [`Tap`]s, and made-up streams:
//! only what the mode names changes.
use std::path::Path;

use spike_codec_msgpack::msgpack::Value;
use spike_codec_msgpack::rpc::{Dir, split};
use spike_codec_msgpack::tap::{Mode, Piece, Rpc, Tap};

fn recorded(name: &str) -> Vec<u8> {
    let conns =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/wire/rpc/nomad-2.0.7/conns");
    std::fs::read(conns.join(name)).unwrap()
}

/// `bytes` of one direction in pieces of `n`, so frames and values arrive cut.
/// The `other` direction has passed before, so the types of its streams are known.
fn through(mode: &Mode, dir: Dir, other: &[u8], bytes: &[u8], n: usize) -> (Vec<u8>, Vec<Rpc>) {
    let [mut up, mut down] = Tap::pair(mode);
    let tap = if dir == Dir::ClientToServer {
        down.push(other);
        &mut up
    } else {
        up.push(other);
        &mut down
    };
    let (mut out, mut rpcs) = (Vec::new(), Vec::new());
    for piece in bytes.chunks(n) {
        let passed = tap.push(piece);
        assert_eq!(passed.pieces, []);
        out.extend(passed.bytes);
        rpcs.extend(passed.rpcs);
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
        let (out, rpcs) = through(&Mode::NullIdentity, Dir::ServerToClient, &c2s, &s2c, n);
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
    let (out, _) = through(
        &Mode::NullIdentity,
        Dir::ServerToClient,
        &c2s,
        &small,
        1 << 16,
    );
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
fn without_a_change_every_byte_is_kept() {
    for (name, dir, other) in [
        ("000.c2s", Dir::ClientToServer, "000.s2c"),
        ("000.s2c", Dir::ServerToClient, "000.c2s"),
    ] {
        let (bytes, other) = (recorded(name), recorded(other));
        for n in [1, 1 << 16] {
            let (out, rpcs) = through(&Mode::Calls, dir, &other, &bytes, n);
            assert!(out == bytes, "{name} in pieces of {n}");
            assert!(rpcs.len() > 30 && rpcs.iter().all(|r| !r.nulled && !r.failed));
        }
    }
}

/// A yamux data frame.
fn frame(stream: u32, payload: &[u8]) -> Vec<u8> {
    let len = payload.len() as u32;
    [&[0; 4], &stream.to_be_bytes(), &len.to_be_bytes(), payload].concat()
}

/// A header and a body, as Go writes them.
fn rpc(error: Option<&str>, method: &str, body: &[u8]) -> Vec<u8> {
    let raw = |s: &str| Value::Raw(s.as_bytes().to_vec());
    let mut header = vec![
        (raw("Seq"), Value::Uint(7)),
        (raw("ServiceMethod"), raw(method)),
    ];
    if let Some(error) = error {
        header.insert(0, (raw("Error"), raw(error)));
    }
    [&Value::Map(header).to_go_bytes(), body].concat()
}

fn modes() -> [Mode; 4] {
    [
        "calls",
        "null-identity",
        "fail=Node.Other:no",
        "as=10.0.0.1:1=10.0.0.2:2",
    ]
    .map(Mode::parse)
}

/// The byte that is in no msgpack.
const NO_MSGPACK: &[u8] = &[0xc1, 0x01, 0xc1];

#[test]
fn a_stream_of_another_type_is_logged_as_it_passes() {
    // The client opens the odd streams, the server the even ones.
    for (stream, opener) in [(1, 0), (2, 1)] {
        for mode in modes() {
            let mut taps = Tap::pair(&mode);
            taps[0].push(&[0x06]);
            // An answer that is msgpack and one that is not; the frame between
            // them carries nothing but a flag.
            let sent = [
                (opener, &[0x02, 0x83, 0xc1][..]),
                (1 - opener, &rpc(Some(""), "Node.Register", &[0x80])),
                (1 - opener, NO_MSGPACK),
                (opener, &[]),
                (opener, &[0x01]),
            ];
            for (side, payload) in sent {
                let bytes = frame(stream, payload);
                let passed = taps[side].push(&bytes);
                assert_eq!(passed.bytes, bytes);
                assert!(passed.rpcs.is_empty());
                let piece = Piece {
                    stream,
                    bytes: Ok(payload.to_vec()),
                };
                let logged = if payload.is_empty() {
                    vec![]
                } else {
                    vec![piece]
                };
                assert_eq!(passed.pieces, logged);
            }
            // The connection goes on.
            let call = [&[0x01][..], &rpc(None, "Status.Ping", &[0x80])].concat();
            assert_eq!(taps[0].push(&frame(3, &call)).rpcs.len(), 1);
            let answer = rpc(Some(""), "Status.Ping", &[0x80]);
            assert_eq!(taps[1].push(&frame(3, &answer)).rpcs.len(), 1);
        }
    }
}

#[test]
fn bytes_that_are_no_msgpack_end_the_log_of_their_direction_alone() {
    for mode in modes() {
        let [mut up, mut down] = Tap::pair(&mode);
        let call = rpc(None, "Status.Ping", &[0x80]);
        up.push(&[&[0x06][..], &frame(1, &[&[0x01], &call[..]].concat())].concat());

        // The answer's header, half a body, and then what is no msgpack.
        let mut out = Vec::new();
        let body = [0x82, 0xa1, b'a', 0x01];
        let first = down.push(&frame(1, &rpc(Some(""), "Status.Ping", &body)));
        assert_eq!((first.rpcs.len(), first.pieces.len()), (0, 0));
        out.extend(first.bytes);
        let bad = down.push(&frame(1, NO_MSGPACK));
        assert_eq!(bad.pieces.len(), 1);
        assert_eq!(bad.pieces[0].stream, 1);
        let why = error(&bad.pieces[0]);
        assert!(why.contains("0xc1") && why.contains("Status.Ping"), "{why}");
        out.extend(bad.bytes);
        // From here on it is not read, not even what is msgpack.
        for payload in [&rpc(Some(""), "Status.Ping", &[0x80])[..], NO_MSGPACK] {
            let after = down.push(&frame(1, payload));
            assert_eq!((after.rpcs.len(), after.pieces.len()), (0, 0));
            out.extend(after.bytes);
        }
        let payloads: Vec<u8> = frames(&out).iter().flat_map(|(_, p)| p.to_vec()).collect();
        let sent = [
            &rpc(Some(""), "Status.Ping", &body)[..],
            NO_MSGPACK,
            &rpc(Some(""), "Status.Ping", &[0x80]),
            NO_MSGPACK,
        ];
        assert_eq!(payloads, sent.concat(), "no byte is lost");

        // The other direction, and other streams.
        assert_eq!(up.push(&frame(1, &call)).rpcs.len(), 1);
        up.push(&frame(3, &[&[0x01], &call[..]].concat()));
        let answer = frame(3, &rpc(Some(""), "Status.Ping", &[0x80]));
        assert_eq!(down.push(&answer).rpcs.len(), 1);
    }
}

/// Why the rest of a stream was not read.
fn error(piece: &Piece) -> String {
    piece.bytes.as_ref().unwrap_err().to_string()
}

/// A header, and a body that is cut in a long string.
fn cut_answer() -> Vec<u8> {
    let body = [&[0xda, 0xff, 0xff][..], &[b'x'; 30]].concat();
    rpc(Some(""), "Status.Ping", &body)
}

#[test]
fn what_is_held_back_goes_before_the_end_of_its_stream() {
    let whole_header = rpc(Some(""), "Status.Ping", &[]);
    for mode in modes() {
        for (cut, method) in [
            (cut_answer(), "Status.Ping"),
            (whole_header.clone(), "Status.Ping"),
            (whole_header[..9].to_vec(), ""),
        ] {
            // FIN and RST, on a data frame and on a window update.
            for (kind, flag) in [(0, 4), (0, 8), (1, 4), (1, 8)] {
                let [mut up, mut down] = Tap::pair(&mode);
                let call = [&[0x01][..], &rpc(None, "Status.Ping", &[0x80])].concat();
                up.push(&[&[0x06][..], &frame(1, &call)].concat());
                let mut end = frame(1, &[]);
                (end[1], end[3]) = (kind, flag);

                let mut out = down.push(&frame(1, &cut)).bytes;
                let last = down.push(&end);
                assert_eq!(last.pieces.len(), 1);
                assert_eq!(last.pieces[0].stream, 1);
                let why = error(&last.pieces[0]);
                assert!(why.contains("truncated") && why.contains(method), "{why}");
                out.extend(last.bytes);
                let frames = frames(&out);
                let payloads: Vec<u8> = frames.iter().flat_map(|(_, p)| p.to_vec()).collect();
                assert_eq!(payloads, cut, "no byte is lost");
                let flags: Vec<_> = frames.iter().map(|(h, _)| (h[1], h[3])).collect();
                assert_eq!(flags.last(), Some(&(kind, flag)));
                assert_eq!(flags.iter().filter(|f| f.1 != 0).count(), 1);
                // It is said once.
                assert_eq!(down.finish().pieces, []);
            }
        }
    }
}

#[test]
fn what_is_held_back_goes_before_the_end_of_the_connection() {
    for mode in modes() {
        let [mut up, mut down] = Tap::pair(&mode);
        let call = [&[0x01][..], &rpc(None, "Status.Ping", &[0x80])].concat();
        up.push(&[&[0x06][..], &frame(1, &call)].concat());
        assert_eq!(up.finish().pieces, [], "nothing is cut here");

        let half = &frame(3, b"never whole")[..15];
        let mut out = down.push(&[&frame(1, &cut_answer()), half].concat()).bytes;
        let last = down.finish();
        let errors: Vec<_> = last.pieces.iter().map(|p| (p.stream, error(p))).collect();
        assert_eq!(errors.len(), 2);
        assert!(errors[0].0 == 1 && errors[0].1.contains("truncated"));
        assert!(errors[1].0 == 3 && errors[1].1.contains("truncated"));
        out.extend(last.bytes);
        let whole = out.strip_suffix(half).expect("the cut frame comes last");
        let payloads: Vec<u8> = frames(whole).iter().flat_map(|(_, p)| p.to_vec()).collect();
        assert_eq!(payloads, cut_answer(), "no byte is lost");
    }
}

#[test]
fn fail_changes_no_answer_without_an_error_field() {
    let mode = Mode::parse("fail=Status.Ping:no");
    for (error, failed) in [(None, false), (Some("no"), true), (Some("other"), true)] {
        let [mut up, mut down] = Tap::pair(&mode);
        let call = [&[0x01][..], &rpc(None, "Status.Ping", &[0x80])].concat();
        up.push(&[&[0x06][..], &frame(1, &call)].concat());
        let sent = frame(1, &rpc(error, "Status.Ping", &[0x05]));
        let passed = down.push(&sent);
        assert_eq!(passed.rpcs[0].failed, failed);
        let want = if failed {
            frame(1, &rpc(Some("no"), "Status.Ping", &[0x80]))
        } else {
            sent
        };
        assert_eq!(passed.bytes, want);
    }
}

#[test]
fn fail_replaces_the_answers_to_its_method_alone() {
    const METHOD: &str = "Node.UpdateStatus";
    let mode = Mode::parse("fail=Node.UpdateStatus:rpc error: made up");
    let (c2s, s2c) = (recorded("000.c2s"), recorded("000.s2c"));
    let before = split(&c2s, &s2c).unwrap();
    for n in [1, 13, 1 << 16] {
        let (up, _) = through(&mode, Dir::ClientToServer, &s2c, &c2s, n);
        assert!(up == c2s, "the requests reach the server");

        let (out, rpcs) = through(&mode, Dir::ServerToClient, &c2s, &s2c, n);
        let after = split(&c2s, &out).unwrap();
        assert!(after.incomplete.is_empty());
        assert_eq!(before.messages.len(), after.messages.len());
        let (mut answers, mut body_is_next) = (0, false);
        for (a, b) in before.messages.iter().zip(&after.messages) {
            let header = Value::decode(&a.bytes).unwrap().0;
            let called = header.get("ServiceMethod").and_then(Value::as_str);
            if body_is_next {
                assert_eq!(b.bytes, [0x80]);
                body_is_next = false;
            } else if a.dir == Dir::ServerToClient && a.stream % 2 == 1 && called == Some(METHOD) {
                // An empty `Error` became the text, and `Seq` is kept.
                let text = b"\x83\xa5Error\xb2rpc error: made up";
                assert_eq!(a.bytes[..8], *b"\x83\xa5Error\xa0");
                assert_eq!(b.bytes, [&text[..], &a.bytes[8..]].concat());
                body_is_next = true;
                answers += 1;
            } else {
                assert_eq!(a.bytes, b.bytes);
            }
        }
        assert!(answers > 0);
        // The log keeps what the server said, with a mark.
        for r in &rpcs {
            let called = r.header.get("ServiceMethod").and_then(Value::as_str);
            assert_eq!(r.failed, r.stream % 2 == 1 && called == Some(METHOD));
            assert_eq!(
                r.header.get("Error").and_then(Value::as_str).unwrap_or(""),
                ""
            );
        }
        assert_eq!(rpcs.iter().filter(|r| r.failed).count(), answers);
    }
}

#[test]
fn as_renames_each_address_once() {
    // The second pair would name the first one's address again.
    let mode = Mode::parse("as=10.0.0.10:4647=10.0.0.20:4647,10.0.0.20:4647=10.0.0.21:4647");
    let [mut up, mut down] = Tap::pair(&mode);
    let list = frame(1, b"\x0110.0.0.10:4647 10.0.0.20:4647 10.0.0.30:4647");
    assert_eq!(up.push(&list).bytes, list, "the server gets it as it is");
    assert_eq!(
        down.push(&list).bytes,
        frame(1, b"\x0110.0.0.20:4647 10.0.0.21:4647 10.0.0.30:4647")
    );
}

#[test]
fn a_mode_that_is_none_stops_the_proxy() {
    for mode in [
        "",
        "call",
        "fail=Node.Register",
        "fail=Node.Register:",
        "fail=:no",
        "as=",
        "as=10.0.0.1:1",
        "as=10.0.0.1:1=10.0.0.10:1",
        "as=10.0.0.1:1=10.0.0.2:1,",
    ] {
        assert!(
            std::panic::catch_unwind(|| Mode::parse(mode)).is_err(),
            "{mode}"
        );
    }
}
