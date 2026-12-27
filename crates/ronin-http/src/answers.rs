//! The memory that answers take until their clients have read them (request
//! limits plan Q6).
//!
//! All answers a server holds at once share [`ANSWER_BUDGET`]. An answer to a
//! read is charged while its JSON is written, so one without room is given up
//! before it is built in full, with a 503. Nothing waits for room. The charge
//! is part of the body ([`Held`]) and is given back when that is dropped: once
//! hyper has written it, or when the client, the request or the server is gone.
//!
//! - An answer larger than the whole budget has room when nothing else is held.
//! - Formatting charges the formatted text too ([`Answers::room`]);
//!   a compressed answer counts uncompressed until it is compressed.
//! - The answer of a request that may write is not charged and never refused:
//!   the write is done, and an error would invite a second one. Neither are the
//!   answers that do not grow with the state (`agent`, `status`, `metrics`,
//!   errors) and event streams, which hold one frame at a time.
//! - A forwarded answer is charged on both servers, each for what it holds: the
//!   leader until it is a reply, which the budget for replies then counts, and
//!   the follower from the reply on ([`crate::forward`]).

use std::io::{self, Write};
use std::sync::Arc;

use axum::body::{Body, Bytes};
use axum::http::HeaderValue;
use axum::http::header::CONTENT_TYPE;
use axum::response::Response;
use serde::Serialize;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::response::ApiError;

/// The bytes of all answers that a server holds at once (provisional, not in
/// the reference).
pub const ANSWER_BUDGET: usize = 1 << 30;

/// 503: no room for the answer (provisional text, not in the reference).
pub const ERR_NO_ROOM: &str = "too many answers are waiting to be read; repeat the read";

/// An answer is charged in steps of this many bytes while it is written.
const STEP: usize = 64 << 10;

/// The room for the answers of one server.
#[derive(Debug, Clone)]
pub struct Answers {
    room: Arc<Semaphore>,
    size: usize,
    /// The turn of the one snapshot that is saved at a time.
    pub(crate) saves: Arc<Semaphore>,
}

impl Default for Answers {
    fn default() -> Self {
        Self::new(ANSWER_BUDGET)
    }
}

impl Answers {
    /// Room for `size` bytes, at most 4 GiB.
    #[must_use]
    pub fn new(size: usize) -> Self {
        Self {
            room: Arc::new(Semaphore::new(size)),
            size,
            saves: Arc::new(Semaphore::new(1)),
        }
    }

    /// The bytes that an answer with job diffs may take, with what is held
    /// beside it while it is made: three quarters of the budget.
    pub(crate) fn diffs(&self) -> usize {
        self.size / 4 * 3
    }

    /// The bytes that are free.
    #[must_use]
    pub fn free(&self) -> usize {
        self.room.available_permits()
    }

    /// Room for `bytes`, or for the whole budget if that is less; `None` when
    /// there is none now.
    pub(crate) fn room(&self, bytes: usize) -> Option<OwnedSemaphorePermit> {
        let bytes = u32::try_from(bytes.min(self.size)).unwrap_or(u32::MAX);
        Arc::clone(&self.room).try_acquire_many_owned(bytes).ok()
    }

    /// `bytes`, charged.
    ///
    /// # Errors
    /// [`ApiError::Busy`] ([`ERR_NO_ROOM`]).
    pub(crate) fn hold(&self, bytes: Vec<u8>) -> Result<Held, ApiError> {
        let room = self.room(bytes.len()).ok_or(ApiError::Busy(ERR_NO_ROOM))?;
        Ok(Held {
            bytes,
            room: Some(room),
        })
    }

    /// `json` indented, charged, if that takes at most `most` bytes and has
    /// room. The room is taken first: for twice the length, which most answers
    /// need, then for more.
    pub(crate) fn indented(&self, json: &[u8], most: usize) -> Option<Held> {
        [
            json.len().saturating_mul(2),
            json.len().saturating_mul(4),
            most,
        ]
        .into_iter()
        .map(|n| n.min(most))
        .find_map(|most| {
            let room = self.room(most)?;
            let bytes = kiyome_http::indent(json, most)?;
            Some(charged(bytes, room))
        })
    }

    /// An empty text that is charged as it grows.
    ///
    /// # Errors
    /// None: there is always room for no bytes.
    pub(crate) fn text(&self) -> Result<Text<'_>, ApiError> {
        Ok(Text {
            answers: self,
            bytes: Vec::new(),
            room: self.room(0).ok_or(ApiError::Busy(ERR_NO_ROOM))?,
        })
    }

    /// `body` as the JSON of a read's answer.
    ///
    /// # Errors
    /// [`ApiError::Busy`] ([`ERR_NO_ROOM`]); [`ApiError::Internal`] for a body
    /// that has no JSON.
    pub(crate) fn json<T: Serialize>(&self, body: &T) -> Result<Response, ApiError> {
        let mut text = self.text()?;
        text.json(body)?;
        Ok(text.done().into_json())
    }
}

/// The bytes of an answer with their charge, which ends with them.
#[derive(Debug)]
pub struct Held {
    bytes: Vec<u8>,
    room: Option<OwnedSemaphorePermit>,
}

impl From<Vec<u8>> for Held {
    /// `bytes` without a charge.
    fn from(bytes: Vec<u8>) -> Self {
        Self { bytes, room: None }
    }
}

impl AsRef<[u8]> for Held {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

/// `bytes` with their charge of `room`, which is as much or more.
fn charged(bytes: Vec<u8>, mut room: OwnedSemaphorePermit) -> Held {
    drop(room.split(room.num_permits().saturating_sub(bytes.len())));
    Held {
        bytes,
        room: Some(room),
    }
}

/// Marks an answer whose body is charged: what is made of it is charged too,
/// and may be refused.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Charged;

impl Held {
    /// A 200 with these bytes.
    pub(crate) fn into_response(self) -> Response {
        let charged = self.room.is_some();
        let mut response = Response::new(Body::from(Bytes::from_owner(self)));
        if charged {
            response.extensions_mut().insert(Charged);
        }
        response
    }

    /// A 200 with this JSON.
    pub(crate) fn into_json(self) -> Response {
        let json = HeaderValue::from_static("application/json");
        let mut response = self.into_response();
        response.headers_mut().insert(CONTENT_TYPE, json);
        response
    }
}

/// An answer while it is written. Without room, writing fails.
#[derive(Debug)]
pub(crate) struct Text<'a> {
    answers: &'a Answers,
    bytes: Vec<u8>,
    room: OwnedSemaphorePermit,
}

impl Text<'_> {
    /// Appends the JSON of `value`.
    ///
    /// # Errors
    /// As [`Answers::json`].
    pub(crate) fn json<T: Serialize>(&mut self, value: &T) -> Result<(), ApiError> {
        serde_json::to_writer(self, value).map_err(not_written)
    }

    /// Appends `bytes`.
    ///
    /// # Errors
    /// [`ApiError::Busy`] ([`ERR_NO_ROOM`]).
    pub(crate) fn raw(&mut self, bytes: &[u8]) -> Result<(), ApiError> {
        self.write_all(bytes)
            .map_err(|_| ApiError::Busy(ERR_NO_ROOM))
    }

    /// How many bytes were written.
    pub(crate) fn len(&self) -> usize {
        self.bytes.len()
    }

    /// What was written, charged with its size.
    pub(crate) fn done(self) -> Held {
        charged(self.bytes, self.room)
    }
}

#[allow(clippy::needless_pass_by_value, reason = "used with map_err")]
fn not_written(e: serde_json::Error) -> ApiError {
    if e.is_io() {
        ApiError::Busy(ERR_NO_ROOM)
    } else {
        ApiError::Internal
    }
}

impl Write for Text<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let len = self.bytes.len().saturating_add(bytes.len());
        let charge = self.room.num_permits();
        if len.min(self.answers.size) > charge {
            let steps = len.next_multiple_of(STEP).min(self.answers.size);
            let room = self.answers.room(steps - charge);
            self.room.merge(room.ok_or(io::ErrorKind::OutOfMemory)?);
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test-only

    use super::*;

    // req: API-001 (request limits Q6: an answer is charged in steps while it
    // is written, then with its size; what has no JSON gives its room back)
    #[test]
    fn a_text_is_charged_as_it_grows() {
        let answers = Answers::new(3 * STEP);
        let mut text = answers.text().unwrap();
        assert_eq!(answers.free(), 3 * STEP);
        text.raw(b"[").unwrap();
        assert_eq!(answers.free(), 2 * STEP);
        text.raw(&vec![b'1'; STEP - 1]).unwrap();
        assert_eq!(answers.free(), 2 * STEP);
        text.raw(b"]").unwrap();
        text.flush().unwrap();
        assert_eq!(answers.free(), STEP);
        let held = text.done();
        assert_eq!(held.as_ref().len(), STEP + 1);
        assert_eq!(answers.free(), 2 * STEP - 1);
        let no_json = std::collections::BTreeMap::from([((), 1)]);
        assert_eq!(answers.json(&no_json).unwrap_err(), ApiError::Internal);
        let too_long = answers.json(&"x".repeat(2 * STEP)).unwrap_err();
        assert_eq!(too_long, ApiError::Busy(ERR_NO_ROOM));
        assert_eq!(answers.free(), 2 * STEP - 1);
        drop(held);
        assert_eq!(answers.free(), 3 * STEP);
    }
}
