//! HCL2 and JSON jobspec parsing, variables, locals and functions.
//!
//! Skeleton crate (spec Phase 0). Its contents are specified in
//! `docs/spec/04-compatibility.md#2-jobspec` and are implemented once the clean-room protocol
//! documents for this area exist (`docs/spec/02-clean-room.md`).
//!
//! So far: [`canonical`], the defaults the servers fill into a submitted
//! job, [`limits`], what a submitted job may grow to, and [`validate`], the
//! problems that make them reject it (JS-004, partly).

pub mod canonical;
pub mod limits;
pub mod validate;
