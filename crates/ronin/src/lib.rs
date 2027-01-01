//! The `ronin` binary's own parts: what needs the upper layers, such as
//! the agent (spec 03, ARC-1; `ronin-cli` sits at layer 3 and cannot reach
//! the HTTP API).

#![cfg_attr(coverage_nightly, feature(coverage_attribute))]

pub mod agent;
pub mod cluster;
mod identities;
mod node_rpc;
mod rpc;
mod warnings;
