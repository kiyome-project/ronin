//! Dispatching parameterized jobs (public Jobs API docs, "Dispatch Job";
//! jobspec `parameterized` block docs; jobs HTTP API plan Q45).
//!
//! A parameterized job is a template: each dispatch derives a child job
//! from it, with the dispatch's payload and meta. The docs fix the payload
//! limit (16 KiB) and the ID form of their sample
//! (`example/dispatch-1485408778-81644024`); the rest is provisional:
//!
//! - the child's ID is `<parent>/dispatch-<unix seconds>-<suffix>`, or
//!   `<parent>/dispatch-<template>-<unix seconds>-<suffix>` with an
//!   `IdPrefixTemplate`; the suffix is the first 8 hex digits of a new
//!   UUID;
//! - the child is the parent's spec, `Dispatched`, with `ParentID`, the
//!   payload and the parent's meta overlaid with the dispatch meta;
//! - the payload is stored in the snappy block format ([`snappy_block`]):
//!   the recorded child of a dispatch without a payload carries `"AA=="`,
//!   the one byte that encodes an empty input (`events.json`, index 17;
//!   jobs HTTP API plan Q120). A literal-only encoding is provisional: a
//!   compressor may store compressible payloads in fewer bytes;
//! - `payload = "forbidden"` refuses a payload, `"required"` refuses none,
//!   `"optional"` (the default) takes either;
//! - every `meta_required` key must be given, and no key outside
//!   `meta_required` and `meta_optional` may be.
//!
//! A child is a copy of its parent, so a small dispatch of a large job takes
//! much memory. [`room_for_child`] bounds what the live children of a parent
//! take, also those of a periodic job ([`crate::periodic`]). It is asked before
//! a write is proposed, never while one is applied: what is in the log or the
//! state is never refused (request limits plan Q5).

use std::collections::BTreeMap;

use ronin_state::State;
use ronin_structs::Job;
use ronin_structs::go::Bytes;
use serde::{Deserialize, Serialize};

use crate::summary::JOB_DEAD;

/// The most payload bytes a dispatch may carry (public API docs).
pub const MAX_PAYLOAD: usize = 16384;

/// The most bytes that the children of one parent take that are not dead, each
/// counted as its encoded parent (request limits plan Q5, provisional). In
/// memory they take up to four times that.
pub const MAX_CHILDREN: u64 = 256 << 20;

/// No room for another child of a parent ([`room_for_child`]).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "job has {children} children that are not dead, of {size} bytes each; one more makes more than the {max} bytes this server accepts"
)]
pub struct ChildrenFull {
    /// The children that are not dead, and those on their way to the state.
    pub children: u64,
    /// The bytes of the encoded parent.
    pub size: u64,
    /// The most bytes of all of them.
    pub max: u64,
}

/// Whether `parent` may get another child ([`MAX_CHILDREN`]), when
/// `on_the_way` children of it are not in `state` yet.
///
/// # Errors
/// [`ChildrenFull`] when it may not.
pub fn room_for_child(state: &State, parent: &Job, on_the_way: u64) -> Result<(), ChildrenFull> {
    room_within(state, parent, on_the_way, MAX_CHILDREN)
}

/// [`room_for_child`] for at most `max` bytes. The first child always has
/// room. The children are those the parent's summary counts, which every write
/// that changes one keeps right: to count 130 000 of them takes 20 ms.
///
/// # Errors
/// As [`room_for_child`].
pub fn room_within(
    state: &State,
    parent: &Job,
    on_the_way: u64,
    max: u64,
) -> Result<(), ChildrenFull> {
    let summary = state.job_summary(&parent.namespace, &parent.id);
    let live = match summary.and_then(|s| s.children.as_deref()) {
        Some(counts) => u64::try_from(counts.pending.saturating_add(counts.running)).unwrap_or(0),
        // An archive may lack it.
        None => state
            .children(&parent.namespace, &parent.id)
            .map(|c| u64::from(c.status != JOB_DEAD))
            .sum(),
    };
    let children = live + on_the_way;
    if children == 0 {
        return Ok(());
    }
    // One that cannot be encoded cannot be written either.
    let size = kiyome_codec::to_vec(parent).map_or(0, |b| b.len() as u64);
    if size.saturating_mul(children + 1) > max {
        return Err(ChildrenFull {
            children,
            size,
            max,
        });
    }
    Ok(())
}

/// A dispatch: what the request asks for.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DispatchRequest {
    /// The payload, decoded.
    pub payload: Vec<u8>,
    /// The dispatch meta.
    pub meta: BTreeMap<String, String>,
    /// Goes into the child's ID when set.
    pub id_prefix_template: String,
    /// Identifies the dispatch; the commit layer refuses a second child
    /// with the same token.
    pub idempotency_token: String,
}

/// Why a job cannot be dispatched as asked (provisional texts, plan Q45).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DispatchError {
    /// The job has no `parameterized` block.
    #[error("job is not parameterized")]
    NotParameterized,
    /// The job is stopped.
    #[error("can't dispatch a stopped job")]
    Stopped,
    /// A payload for a job whose payload is `forbidden`.
    #[error("payload is not allowed")]
    PayloadForbidden,
    /// No payload for a job whose payload is `required`.
    #[error("payload is required")]
    PayloadRequired,
    /// More than [`MAX_PAYLOAD`] bytes.
    #[error("payload exceeds maximum size of 16384 bytes")]
    PayloadSize,
    /// These `meta_required` keys are missing (sorted).
    #[error("missing required meta keys: {}", .0.join(", "))]
    MetaMissing(Vec<String>),
    /// These keys are neither required nor optional (sorted).
    #[error("unexpected meta keys: {}", .0.join(", "))]
    MetaUnexpected(Vec<String>),
}

/// Whether `parent` can be dispatched as `request` asks (module docs).
///
/// # Errors
/// [`DispatchError`] when the parent or the request does not allow it.
pub fn dispatch_allowed(parent: &Job, request: &DispatchRequest) -> Result<(), DispatchError> {
    let config = parent
        .parameterized_job
        .as_deref()
        .filter(|_| !parent.dispatched)
        .ok_or(DispatchError::NotParameterized)?;
    if parent.stop {
        return Err(DispatchError::Stopped);
    }
    let has_payload = !request.payload.is_empty();
    match config.payload.as_str() {
        "forbidden" if has_payload => return Err(DispatchError::PayloadForbidden),
        "required" if !has_payload => return Err(DispatchError::PayloadRequired),
        _ => {}
    }
    if request.payload.len() > MAX_PAYLOAD {
        return Err(DispatchError::PayloadSize);
    }
    let required = config.meta_required.as_deref().unwrap_or_default();
    let optional = config.meta_optional.as_deref().unwrap_or_default();
    let mut missing: Vec<String> = required
        .iter()
        .filter(|k| !request.meta.contains_key(*k))
        .cloned()
        .collect();
    missing.sort();
    if !missing.is_empty() {
        return Err(DispatchError::MetaMissing(missing));
    }
    let unexpected: Vec<String> = request
        .meta
        .keys()
        .filter(|k| !required.contains(k) && !optional.contains(k))
        .cloned()
        .collect();
    if !unexpected.is_empty() {
        return Err(DispatchError::MetaUnexpected(unexpected));
    }
    Ok(())
}

/// The child `request` dispatches from `parent` at `now_unix` (seconds),
/// with the ID suffix `suffix` (module docs).
///
/// # Errors
/// As [`dispatch_allowed`].
pub fn dispatched_child(
    parent: &Job,
    request: &DispatchRequest,
    now_unix: i64,
    suffix: &str,
) -> Result<Job, DispatchError> {
    dispatch_allowed(parent, request)?;
    let id = if request.id_prefix_template.is_empty() {
        format!("{}/dispatch-{now_unix}-{suffix}", parent.id)
    } else {
        format!(
            "{}/dispatch-{}-{now_unix}-{suffix}",
            parent.id, request.id_prefix_template
        )
    };
    let mut meta = parent.meta.clone().unwrap_or_default();
    meta.extend(request.meta.iter().map(|(k, v)| (k.clone(), v.clone())));
    Ok(Job {
        id: id.clone(),
        name: id,
        parent_id: parent.id.clone(),
        dispatched: true,
        payload: Some(Bytes(snappy_block(&request.payload))),
        meta: (!meta.is_empty()).then_some(meta),
        dispatch_idempotency_token: request.idempotency_token.clone(),
        version: 0,
        create_index: 0,
        modify_index: 0,
        job_modify_index: 0,
        stable: false,
        version_tag: None,
        submit_time: 0,
        ..parent.clone()
    })
}

/// `data` in the snappy block format (format description of the public
/// `google/snappy` project): its length as a little-endian varint, then
/// literals of at most 64 KiB, each a tag with its length less one (in the
/// tag up to 59, else in one or two bytes after it) and the bytes.
#[must_use]
pub fn snappy_block(data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(data.len() + 8);
    let mut len = u64::try_from(data.len()).unwrap_or(u64::MAX);
    while len >= 0x80 {
        out.push(low_byte(len & 0x7f) | 0x80);
        len >>= 7;
    }
    out.push(low_byte(len));
    for chunk in data.chunks(1 << 16) {
        let n = u64::try_from(chunk.len()).unwrap_or(u64::MAX) - 1;
        if n < 60 {
            out.push(low_byte(n) << 2);
        } else if n < 0x100 {
            out.extend([60 << 2, low_byte(n)]);
        } else {
            out.extend([61 << 2, low_byte(n), low_byte(n >> 8)]);
        }
        out.extend_from_slice(chunk);
    }
    out
}

/// The bytes of the snappy block `block` (format description of the
/// public `google/snappy` project): literals and copies with 1-, 2- and
/// 4-byte offsets. `None` when it is no block: a copy reaching before
/// the start, a short element, or a length other than its preamble's.
#[must_use]
pub fn snappy_decode(block: &[u8]) -> Option<Vec<u8>> {
    let mut input = block.iter().copied();
    let mut want: u64 = 0;
    let mut shift = 0;
    loop {
        let b = input.next()?;
        want |= u64::from(b & 0x7f).checked_shl(shift)?;
        if b < 0x80 {
            break;
        }
        // Past 63 bits `checked_shl` ends it.
        shift += 7;
    }
    let want = usize::try_from(want).ok()?;
    let mut out: Vec<u8> = Vec::with_capacity(want.min(block.len().saturating_mul(32)));
    while let Some(tag) = input.next() {
        let high = usize::from(tag >> 2);
        let (len, offset) = match tag & 3 {
            0 => {
                let len = match high {
                    60..=63 => le(high - 59, &mut input)?,
                    _ => high,
                } + 1;
                for _ in 0..len {
                    out.push(input.next()?);
                }
                continue;
            }
            1 => (4 + (high & 7), ((high >> 3) << 8) + le(1, &mut input)?),
            2 => (1 + high, le(2, &mut input)?),
            _ => (1 + high, le(4, &mut input)?),
        };
        // Offset 0 reads past the end, which `get` refuses.
        let start = out.len().checked_sub(offset)?;
        for i in start..start + len {
            out.push(*out.get(i)?);
        }
    }
    (out.len() == want).then_some(out)
}

/// The next `n` bytes of `input` as a little-endian number.
fn le(n: usize, input: &mut impl Iterator<Item = u8>) -> Option<usize> {
    (0..n).try_fold(0usize, |acc, i| {
        Some(acc + (usize::from(input.next()?) << (8 * i)))
    })
}

/// The low byte of `n`.
fn low_byte(n: u64) -> u8 {
    n.to_le_bytes().first().copied().unwrap_or(0)
}
