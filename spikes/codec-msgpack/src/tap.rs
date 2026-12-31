//! Follows one direction of a live connection: yields each RPC as it passes,
//! and the bytes of the streams that are not msgpack RPC (logs, files, exec).
//! It can change what the client gets ([`Mode`]):
//! - `null-identity` sets `SignedIdentity` to nil in the answers to
//!   `Node.Register` and `Node.UpdateStatus` (does a client live without one?);
//! - `fail=METHOD:TEXT` replaces the server's answers to METHOD by the error
//!   TEXT. The request still reaches the server, so for a method that writes
//!   this means: done, but the client was told that it failed;
//! - `as=FROM=TO[,FROM=TO...]` names other addresses to the client.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use crate::msgpack::{Error, Value};
use crate::rpc::Dir;

/// What a run changes in what the client gets.
#[derive(Clone)]
pub enum Mode {
    /// Nothing: the RPCs are only read.
    Calls,
    NullIdentity,
    Fail {
        method: String,
        text: String,
    },
    /// Each address and the one of equal length that takes its place.
    As(Vec<(String, String)>),
}

impl Mode {
    /// Panics on one that is not in the proxy's usage.
    pub fn parse(mode: &str) -> Mode {
        if mode == "calls" {
            return Mode::Calls;
        }
        if mode == "null-identity" {
            return Mode::NullIdentity;
        }
        if let Some((method, text)) = mode.strip_prefix("fail=").and_then(|f| f.split_once(':')) {
            return Mode::Fail {
                method: method.to_string(),
                text: text.to_string(),
            };
        }
        let pairs = mode.strip_prefix("as=").unwrap_or_default().split(',');
        Mode::As(
            pairs
                .map(|pair| match pair.split_once('=') {
                    Some((from, to)) if !from.is_empty() && from.len() == to.len() => {
                        (from.to_string(), to.to_string())
                    }
                    _ => panic!("no mode {mode}"),
                })
                .collect(),
        )
    }
}

/// A header and its body, request or response.
#[derive(Debug)]
pub struct Rpc {
    pub stream: u32,
    pub header: Value,
    /// As the sender wrote it.
    pub body: Value,
    /// Its `SignedIdentity` was replaced by nil on the way.
    pub nulled: bool,
    /// Mode `fail`: the client got the error in its place.
    pub failed: bool,
}

/// Bytes of a stream that is not msgpack RPC (type 0x01), as they passed, its
/// type byte among them; or why the rest of a stream passes unread.
#[derive(Debug, PartialEq)]
pub struct Piece {
    pub stream: u32,
    pub bytes: Result<Vec<u8>, Error>,
}

/// What comes out of a [`Tap`].
#[derive(Debug, Default)]
pub struct Passed {
    /// To pass on; as they came, unless the mode changes them.
    pub bytes: Vec<u8>,
    pub rpcs: Vec<Rpc>,
    pub pieces: Vec<Piece>,
}

/// The type bytes of a connection's streams. Only the opener sends one, but
/// its bytes pass through its tap before the other side can answer them, so
/// the other tap finds the type here in time.
type Types = Arc<Mutex<BTreeMap<u32, u8>>>;

#[derive(Default)]
enum Reading {
    /// No byte has passed yet.
    #[default]
    Unknown,
    Rpc,
    Pieces,
    /// It had bytes that are no msgpack.
    Unread,
}

#[derive(Default)]
struct Stream {
    reading: Reading,
    /// Payload short of a whole value.
    pending: Vec<u8>,
    header: Option<Value>,
}

/// shortcut: with `null-identity` and `fail` a value is held back until it is
/// whole, and the bytes that an identity or a replaced answer had are never
/// given back to the server's yamux window, so one stream carries values under
/// 256 KiB, and about 250 identities or 256 KiB of replaced answers; send
/// window updates of our own if a run needs more.
pub struct Tap {
    dir: Dir,
    mode: Mode,
    types: Types,
    preamble_seen: bool,
    buf: Vec<u8>,
    streams: BTreeMap<u32, Stream>,
}

impl Tap {
    /// The two of one connection: client to server, server to client.
    pub fn pair(mode: &Mode) -> [Tap; 2] {
        let types = Types::default();
        [Dir::ClientToServer, Dir::ServerToClient].map(|dir| Tap {
            dir,
            // Only what the client gets is changed.
            mode: match dir {
                Dir::ClientToServer => Mode::Calls,
                Dir::ServerToClient => mode.clone(),
            },
            types: types.clone(),
            // Only the client sends one.
            preamble_seen: dir == Dir::ServerToClient,
            buf: Vec::new(),
            streams: BTreeMap::new(),
        })
    }

    pub fn push(&mut self, data: &[u8]) -> Passed {
        self.buf.extend_from_slice(data);
        let (mut out, mut seen, mut pos) = (Vec::new(), Passed::default(), 0);
        if !self.preamble_seen && !self.buf.is_empty() {
            self.preamble_seen = true;
            out.push(self.buf[0]);
            pos = 1;
        }
        while let Some(header) = self.buf.get(pos..pos + 12) {
            let id = u32::from_be_bytes([header[4], header[5], header[6], header[7]]);
            let len = u32::from_be_bytes([header[8], header[9], header[10], header[11]]) as usize;
            // Only data frames (type 0) have a payload.
            if header[1] != 0 {
                out.extend_from_slice(header);
                pos += 12;
                continue;
            }
            let Some(payload) = self.buf.get(pos + 12..pos + 12 + len) else {
                break;
            };
            // yamux: the client opens the odd streams, the server the even ones.
            let opener = (id % 2 == 1) == (self.dir == Dir::ClientToServer);
            let stream = self.streams.entry(id).or_default();
            let passed = stream.payload(id, payload, opener, &self.mode, &self.types, &mut seen);
            // A frame may carry nothing but a flag.
            if !passed.is_empty() || len == 0 || header[2..4] != [0, 0] {
                out.extend_from_slice(&header[..8]);
                out.extend_from_slice(&(passed.len() as u32).to_be_bytes());
                out.extend_from_slice(&passed);
            }
            pos += 12 + len;
        }
        self.buf.drain(..pos);
        seen.bytes = match &self.mode {
            Mode::NullIdentity | Mode::Fail { .. } => out,
            Mode::Calls => data.to_vec(),
            Mode::As(pairs) => renamed(data, pairs),
        };
        seen
    }
}

/// shortcut: an address cut in two by a read is passed on as it is, until a
/// run shows calls that go past the proxy.
fn renamed(data: &[u8], pairs: &[(String, String)]) -> Vec<u8> {
    let (mut out, mut at) = (data.to_vec(), 0);
    while at < out.len() {
        let pair = pairs
            .iter()
            .find(|(from, _)| out[at..].starts_with(from.as_bytes()));
        at += match pair {
            Some((from, to)) => {
                out[at..at + from.len()].copy_from_slice(to.as_bytes());
                from.len()
            }
            None => 1,
        };
    }
    out
}

impl Stream {
    /// The payload to pass on for `data`.
    fn payload(
        &mut self,
        id: u32,
        mut data: &[u8],
        opener: bool,
        mode: &Mode,
        types: &Types,
        seen: &mut Passed,
    ) -> Vec<u8> {
        let mut out = Vec::new();
        if data.is_empty() {
            return out;
        }
        if matches!(self.reading, Reading::Unknown) {
            let mut types = types.lock().expect("types");
            if opener {
                types.insert(id, data[0]);
            }
            if types.get(&id) == Some(&1) {
                self.reading = Reading::Rpc;
                if opener {
                    out.push(data[0]);
                    data = &data[1..];
                }
            } else {
                self.reading = Reading::Pieces;
            }
        }
        if !matches!(self.reading, Reading::Rpc) {
            if matches!(self.reading, Reading::Pieces) {
                seen.pieces.push(Piece {
                    stream: id,
                    bytes: Ok(data.to_vec()),
                });
            }
            return data.to_vec();
        }
        let mut pending = std::mem::take(&mut self.pending);
        pending.extend_from_slice(data);
        let mut pos = 0;
        while pos < pending.len() {
            let rest = &pending[pos..];
            let (value, used) = match Value::decode(rest) {
                Ok(v) => v,
                Err(Error::Truncated) => break,
                Err(e) => {
                    self.reading = Reading::Unread;
                    seen.pieces.push(Piece {
                        stream: id,
                        bytes: Err(e),
                    });
                    out.extend_from_slice(rest);
                    return out;
                }
            };
            let raw = &rest[..used];
            pos += used;
            let is_header = self.header.is_none();
            let header = self.header.take().unwrap_or_else(|| value.clone());
            let called = header.get("ServiceMethod").and_then(Value::as_str);
            let error = match mode {
                Mode::Fail { method, text } if !opener && called == Some(method) => Some(text),
                _ => None,
            };
            if is_header {
                let changed = error.and_then(|text| {
                    let text = Value::Raw(text.clone().into_bytes());
                    with_field(raw, "Error", &text.to_go_bytes())
                });
                out.extend_from_slice(changed.as_deref().unwrap_or(raw));
                self.header = Some(header);
                continue;
            }
            let answer = !opener && matches!(called, Some("Node.Register" | "Node.UpdateStatus"));
            let nulled = if matches!(mode, Mode::NullIdentity) && answer {
                with_field(raw, "SignedIdentity", &[0xc0])
            } else {
                None
            };
            out.extend_from_slice(match error {
                Some(_) => NO_BODY,
                None => nulled.as_deref().unwrap_or(raw),
            });
            seen.rpcs.push(Rpc {
                stream: id,
                nulled: nulled.is_some(),
                failed: error.is_some(),
                header,
                body: value,
            });
        }
        pending.drain(..pos);
        self.pending = pending;
        out
    }
}

/// The body after a header with an `Error`: an empty map, as recorded in the
/// run `calls` of client-interop.sh (conns/000.s2c, `node not found` to the
/// first heartbeat after the purge). The rest of that header is as in any other.
const NO_BODY: &[u8] = &[0x80];

/// `map` with the value of `key` replaced by `value`, every other byte kept;
/// `None` if it has no such key or that value already.
fn with_field(map: &[u8], key: &str, value: &[u8]) -> Option<Vec<u8>> {
    let (n, mut pos) = match *map {
        [tag @ 0x80..=0x8f, ..] => (usize::from(tag & 0x0f), 1),
        [0xde, a, b, ..] => (usize::from(u16::from_be_bytes([a, b])), 3),
        _ => return None,
    };
    for _ in 0..n {
        let (k, used) = Value::decode(&map[pos..]).ok()?;
        pos += used;
        let (_, used) = Value::decode(&map[pos..]).ok()?;
        if k.as_str() == Some(key) {
            return (&map[pos..pos + used] != value)
                .then(|| [&map[..pos], value, &map[pos + used..]].concat());
        }
        pos += used;
    }
    None
}
