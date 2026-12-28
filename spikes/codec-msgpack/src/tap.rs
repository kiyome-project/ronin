//! Follows one direction of a live connection: yields each RPC as it passes,
//! and can set `SignedIdentity` to nil in the answers to the client's
//! `Node.Register` and `Node.UpdateStatus` (does a client live without one?).

use std::collections::BTreeMap;

use crate::msgpack::{Error, Value};
use crate::rpc::Dir;

/// A header and its body, request or response.
#[derive(Debug)]
pub struct Rpc {
    pub stream: u32,
    pub header: Value,
    /// As the sender wrote it.
    pub body: Value,
    /// Its `SignedIdentity` was replaced by nil on the way.
    pub nulled: bool,
}

#[derive(Default)]
struct Stream {
    type_seen: bool,
    /// Not msgpack RPC (type 0x01): passed on unread.
    opaque: bool,
    /// Payload short of a whole value.
    pending: Vec<u8>,
    header: Option<Value>,
}

/// shortcut: with `null_identity` a value is held back until it is whole, and
/// the bytes that an identity had are never given back to the server's yamux
/// window, so one stream carries values under 256 KiB and about 250
/// identities; send window updates of our own if a run needs more. And only
/// the opener's side of a stream knows its type, so the answers on a stream
/// that is not msgpack RPC are still read as msgpack; share the type between
/// the two directions before a run streams logs, files or exec.
pub struct Tap {
    dir: Dir,
    null_identity: bool,
    preamble_seen: bool,
    buf: Vec<u8>,
    streams: BTreeMap<u32, Stream>,
}

impl Tap {
    pub fn new(dir: Dir, null_identity: bool) -> Tap {
        Tap {
            dir,
            null_identity: null_identity && dir == Dir::ServerToClient,
            // Only the client sends one.
            preamble_seen: dir == Dir::ServerToClient,
            buf: Vec::new(),
            streams: BTreeMap::new(),
        }
    }

    /// Takes the next bytes; returns those to pass on and the RPCs completed.
    /// Without `null_identity` they are passed on as they came.
    pub fn push(&mut self, data: &[u8]) -> Result<(Vec<u8>, Vec<Rpc>), Error> {
        self.buf.extend_from_slice(data);
        let (mut out, mut rpcs, mut pos) = (Vec::new(), Vec::new(), 0);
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
            let passed = stream.payload(id, payload, opener, self.null_identity, &mut rpcs)?;
            // A frame may carry nothing but a flag.
            if !passed.is_empty() || len == 0 || header[2..4] != [0, 0] {
                out.extend_from_slice(&header[..8]);
                out.extend_from_slice(&(passed.len() as u32).to_be_bytes());
                out.extend_from_slice(&passed);
            }
            pos += 12 + len;
        }
        self.buf.drain(..pos);
        if !self.null_identity {
            out = data.to_vec();
        }
        Ok((out, rpcs))
    }
}

impl Stream {
    fn payload(
        &mut self,
        id: u32,
        mut data: &[u8],
        opener: bool,
        null_identity: bool,
        rpcs: &mut Vec<Rpc>,
    ) -> Result<Vec<u8>, Error> {
        let mut out = Vec::new();
        if opener
            && !self.type_seen
            && let Some((&kind, rest)) = data.split_first()
        {
            self.type_seen = true;
            self.opaque = kind != 1;
            out.push(kind);
            data = rest;
        }
        if self.opaque {
            out.extend_from_slice(data);
            return Ok(out);
        }
        self.pending.extend_from_slice(data);
        let mut pos = 0;
        while pos < self.pending.len() {
            let rest = &self.pending[pos..];
            let (value, used) = match Value::decode(rest) {
                Ok(v) => v,
                Err(Error::Truncated) => break,
                Err(e) => return Err(e),
            };
            pos += used;
            let Some(header) = self.header.take() else {
                out.extend_from_slice(&rest[..used]);
                self.header = Some(value);
                continue;
            };
            let answer = !opener
                && matches!(
                    header.get("ServiceMethod").and_then(Value::as_str),
                    Some("Node.Register" | "Node.UpdateStatus")
                );
            let nulled = if null_identity && answer {
                null_field(&rest[..used], "SignedIdentity")?
            } else {
                None
            };
            out.extend_from_slice(nulled.as_deref().unwrap_or(&rest[..used]));
            rpcs.push(Rpc {
                stream: id,
                header,
                body: value,
                nulled: nulled.is_some(),
            });
        }
        self.pending.drain(..pos);
        Ok(out)
    }
}

/// `map` with the value of `key` replaced by nil, every other byte kept;
/// `None` if it has no such key or nil there already.
fn null_field(map: &[u8], key: &str) -> Result<Option<Vec<u8>>, Error> {
    let (n, mut pos) = match *map {
        [tag @ 0x80..=0x8f, ..] => (usize::from(tag & 0x0f), 1),
        [0xde, a, b, ..] => (usize::from(u16::from_be_bytes([a, b])), 3),
        _ => return Ok(None),
    };
    for _ in 0..n {
        let (k, used) = Value::decode(&map[pos..])?;
        pos += used;
        let (v, used) = Value::decode(&map[pos..])?;
        if k.as_str() == Some(key) {
            return Ok(
                (v != Value::Nil).then(|| [&map[..pos], &[0xc0][..], &map[pos + used..]].concat())
            );
        }
        pos += used;
    }
    Ok(None)
}
