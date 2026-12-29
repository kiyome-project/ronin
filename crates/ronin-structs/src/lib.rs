//! Domain model: Nomad's wire types (jobs, task groups, allocations, nodes,
//! evaluations, deployments, RPC requests and responses).
//!
//! The types in [`generated`] are produced by `cargo xtask structs-gen` from
//! the protocol schema in `docs/protocol/schema/` (the MPL Nomad v1.6.5 base
//! plus the 2.0.7 overlay). They encode to msgpack with `kiyome-codec` and to
//! JSON with `serde_json` exactly as Nomad does: same keys, Go's `omitempty`,
//! nil versus empty, Go map order, and format-specific fields. [`go`] holds
//! the Go value semantics they rely on, [`filter`] the filter expressions;
//! both come from `kiyome-crates` and are re-exported here.

#![cfg_attr(coverage_nightly, feature(coverage_attribute))]

pub mod autopilot;
pub use kiyome_bexpr as filter;
pub use kiyome_gotypes as go;
pub use kiyome_gotypes::duration;
// coverage-exempt: generated from docs/protocol/schema by `cargo xtask structs-gen`; its
// gate is the byte-identical round trip of every captured object (tests/corpus.rs) and
// the generator's own tests, not line coverage of 200 types' impls.
#[cfg_attr(coverage_nightly, coverage(off))]
#[allow(
    clippy::struct_excessive_bools,
    clippy::too_many_lines,
    clippy::doc_markdown,
    clippy::struct_field_names,
    reason = "generated from the protocol schema; field names and shapes are Nomad's"
)]
pub mod generated;

pub mod numa;
pub mod object_text;
pub mod secret;
pub mod variable;

pub use generated::*;
