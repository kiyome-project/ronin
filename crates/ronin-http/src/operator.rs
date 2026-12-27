//! The scheduler configuration routes (public API docs
//! <https://developer.hashicorp.com/nomad/api-docs/operator/scheduler>;
//! recorded scenario `operator.toml`; jobs HTTP API plan H15, Q93–Q95).
//!
//! `GET /v1/operator/scheduler/configuration` answers `{Index, KnownLeader,
//! LastContact, NextToken, SchedulerConfig}` at the configuration's
//! `ModifyIndex`, with the read headers. It does not block: `index` and
//! `wait` are ignored (observed; public docs: "Blocking Queries: NO").
//!
//! `PUT` and `POST` replace the whole configuration (a field left out is
//! its zero value) and answer `{"Index", "Updated"}`. The body is read as
//! Go's decoder reads it ([`kiyome_http::gojson`]), its errors behind the lead
//! `Error parsing scheduler config: `. `cas` is checked in the write: a
//! mismatch changes nothing but takes an index (`Updated: false`).

use axum::body::Bytes;
use axum::extract::{Query, State};
use axum::response::Response;
use kiyome_http::gojson::{
    self, Node, check_scalar, fold_eq, parse_uint, unmarshal, value_unmarshal,
};
use ronin_server::commit::Write;
use ronin_state::Table;
use ronin_structs::{PreemptionConfig, SchedulerConfiguration};
use serde::{Deserialize, Serialize};

use crate::Api;
use crate::blocking::{BlockingQuery, blocking};
use crate::response::{ApiError, json_read, json_write};
use crate::writes::refused;

/// The read's envelope (recorded `fresh`).
#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct ConfigRead<'a> {
    index: u64,
    known_leader: bool,
    last_contact: u64,
    next_token: &'static str,
    scheduler_config: &'a SchedulerConfiguration,
}

/// `GET /v1/operator/scheduler/configuration`.
///
/// # Errors
/// [`ApiError::NotFound`] (`scheduler config not found`, provisional) for
/// a store that never stored one.
pub async fn scheduler_config(State(api): State<Api>) -> Result<Response, ApiError> {
    // No index: the read answers at once.
    let now = BlockingQuery::default();
    blocking(&api, &now, &[Table::SchedulerConfig], |state| {
        let cfg = state.scheduler_config().ok_or(ApiError::NotFound {
            what: "scheduler config",
            index: state.table_index(Table::SchedulerConfig),
            known_leader: api.known_leader(),
        })?;
        let body = ConfigRead {
            index: cfg.modify_index,
            known_leader: api.known_leader(),
            last_contact: 0,
            next_token: "",
            scheduler_config: cfg,
        };
        json_read(&api, cfg.modify_index, &body)
    })
    .await
}

/// The lead of a body error (recorded `empty-body`).
pub const ERR_PARSE: &str = "Error parsing scheduler config";

/// The algorithms a configuration may name; `""` stores the first.
const ALGORITHMS: [&str; 2] = ["binpack", "spread"];

/// The query of a configuration write.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct ConfigWriteQuery {
    /// The `ModifyIndex` the writer saw.
    pub cas: Option<String>,
}

/// The answer to a write (recorded `put`).
#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Written {
    index: u64,
    updated: bool,
}

/// A body field of `cfg`'s `PreemptionConfig`, by Go's name.
fn preemption_field<'a>(
    p: &'a mut PreemptionConfig,
    key: &str,
) -> Option<(&'static str, &'a mut bool)> {
    [
        "BatchSchedulerEnabled",
        "ServiceSchedulerEnabled",
        "SysBatchSchedulerEnabled",
        "SystemSchedulerEnabled",
    ]
    .into_iter()
    .find(|f| fold_eq(f, key))
    .map(|f| {
        let slot = match f {
            "BatchSchedulerEnabled" => &mut p.batch_scheduler_enabled,
            "ServiceSchedulerEnabled" => &mut p.service_scheduler_enabled,
            "SysBatchSchedulerEnabled" => &mut p.sys_batch_scheduler_enabled,
            _ => &mut p.system_scheduler_enabled,
        };
        (f, slot)
    })
}

/// A boolean body value (checked first); `null` leaves `slot` as it is.
fn set_bool(node: &Node, field: &str, slot: &mut bool) -> Result<(), String> {
    check_scalar(node, field, "bool")?;
    if let Node::Bool(b) = node {
        *slot = *b;
    }
    Ok(())
}

/// Reads a configuration body as Go's decoder reads it (module docs).
fn config_body(raw: &[u8]) -> Result<SchedulerConfiguration, String> {
    let mut cfg = SchedulerConfiguration::default();
    let members = match gojson::decode(raw)? {
        Node::Null => return Ok(cfg),
        Node::Object(members) => members,
        other => {
            return Err(value_unmarshal(
                other.kind(),
                "structs.SchedulerConfiguration",
            ));
        }
    };
    for (key, node) in members {
        let field = [
            "SchedulerAlgorithm",
            "NodeLimitForFeasibilityChecks",
            "MemoryOversubscriptionEnabled",
            "PauseEvalBroker",
            "RejectJobRegistration",
            "PreemptionConfig",
            "CreateIndex",
            "ModifyIndex",
        ]
        .into_iter()
        .find(|f| fold_eq(f, &key));
        match (field, &node) {
            (Some(f @ "SchedulerAlgorithm"), node) => {
                check_scalar(node, f, "string")?;
                if let Node::String(a) = node {
                    cfg.scheduler_algorithm.clone_from(a);
                }
            }
            (Some(f @ "NodeLimitForFeasibilityChecks"), node) => {
                check_scalar(node, f, "uint")?;
                if let Node::Number(n) = node {
                    // A uint above i64 is kept as the largest limit.
                    cfg.node_limit_for_feasibility_checks = n
                        .parse::<u64>()
                        .map_or(i64::MAX, |n| i64::try_from(n).unwrap_or(i64::MAX));
                }
            }
            (Some(f @ "MemoryOversubscriptionEnabled"), node) => {
                set_bool(node, f, &mut cfg.memory_oversubscription_enabled)?;
            }
            (Some(f @ "PauseEvalBroker"), node) => set_bool(node, f, &mut cfg.pause_eval_broker)?,
            (Some(f @ "RejectJobRegistration"), node) => {
                set_bool(node, f, &mut cfg.reject_job_registration)?;
            }
            (Some("PreemptionConfig"), Node::Object(fields)) => {
                for (k, v) in fields {
                    if let Some((f, slot)) = preemption_field(&mut cfg.preemption_config, k) {
                        set_bool(v, &format!("PreemptionConfig.{f}"), slot)?;
                    }
                }
            }
            (Some("PreemptionConfig"), Node::Null) | (None, _) => {}
            (Some(f @ "PreemptionConfig"), other) => {
                return Err(unmarshal(other.kind(), f, "structs.PreemptionConfig"));
            }
            // `CreateIndex` and `ModifyIndex`: checked, not taken.
            (Some(f), node) => check_scalar(node, f, "uint64")?,
        }
    }
    Ok(cfg)
}

/// `PUT`/`POST /v1/operator/scheduler/configuration` (module docs).
///
/// # Errors
/// [`ApiError::BadRequest`] for a bad `cas`, a body Go cannot decode, or
/// an unknown algorithm (recorded texts).
pub async fn set_scheduler_config(
    State(api): State<Api>,
    Query(q): Query<ConfigWriteQuery>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let cas = q
        .cas
        .as_deref()
        .map(|cas| {
            parse_uint(cas)
                .map_err(|e| ApiError::BadRequest(format!("Error parsing cas value: {e}")))
        })
        .transpose()?;
    let mut config =
        config_body(&body).map_err(|e| ApiError::BadRequest(format!("{ERR_PARSE}: {e}")))?;
    if config.scheduler_algorithm.is_empty() {
        ALGORITHMS[0].clone_into(&mut config.scheduler_algorithm);
    }
    if !ALGORITHMS.contains(&config.scheduler_algorithm.as_str()) {
        return Err(ApiError::BadRequest(format!(
            "invalid scheduler algorithm: {}",
            config.scheduler_algorithm
        )));
    }
    let (index, applied) = api
        .log
        .write(Write::SchedulerConfig {
            config: Box::new(config),
            cas,
        })
        .await
        .map_err(|e| refused(&api, &e))?;
    let updated = applied.updated.unwrap_or(true);
    Ok(json_write(index, &Written { index, updated }))
}
