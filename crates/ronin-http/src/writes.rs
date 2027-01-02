//! The job writes (public jobs API docs; recorded `jobs.toml`; jobs HTTP
//! API plan Q24–Q28).
//!
//! Each route builds one [`Write`] and commits it through the API's log; a
//! write's answer carries its index. Write answers say `KnownLeader: false`,
//! as recorded.

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::response::Response;
use ronin_jobspec::validate::warnings as warnings_of;
use ronin_server::commit::{CommitError, Submission, Write};
use ronin_server::leader::NODE_ELIGIBLE;
use ronin_server::log::LogError;
use ronin_structs::{
    AllocStopResponse, JobDeregisterResponse, JobRegisterResponse, JobSubmission,
    NodeEligibilityUpdateResponse,
};
use serde::Deserialize;
use serde_json::Value;

use crate::Api;
use crate::job_routes::ERR_NO_LEADER;
use crate::jobs::{ERR_BAD_BODY, problems_of, submitted_job};
use crate::query::{Purge, Query, go_bool_param};
use crate::response::{ApiError, Scope, json_write};

/// The body of a registration (public API docs: `Job` and `Submission`;
/// the rest is ignored).
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
struct RegisterBody {
    #[serde(rename = "Job")]
    job: Option<Value>,
    #[serde(rename = "Submission")]
    submission: Option<JobSubmission>,
}

/// The largest job source kept, in bytes: a larger one is discarded with a
/// warning (the server configuration docs' `job_max_source_size` default,
/// `"1M"`; recorded: 1,000,000 bytes are kept, 1,000,001 are not; plan
/// Q124).
pub const MAX_SOURCE_SIZE: usize = 1_000_000;

/// The warning for a discarded source of `size` bytes (observed text; the
/// sizes as megabytes with one decimal are provisional, plan Q124).
#[must_use]
pub fn source_warning(size: usize) -> String {
    format!(
        "job source size of {} MB exceeds maximum of {} MB and will be discarded",
        megabytes(size),
        megabytes(MAX_SOURCE_SIZE)
    )
}

/// The register answer's `Warnings`: empty without any, else
/// `1 warning:\n\n* …` (recorded: `search` step `runner`; plan Q142), or
/// `N warnings:\n\n* …` with the items joined by `\n* ` (observed on the
/// 2.0.7 reference with two: docs/protocol/http-api.md "Search").
#[must_use]
pub fn warnings_text(items: &[String]) -> String {
    match items {
        [] => String::new(),
        [one] => format!("1 warning:\n\n* {one}"),
        many => format!("{} warnings:\n\n* {}", many.len(), many.join("\n* ")),
    }
}

/// `bytes` as megabytes (10^6 bytes) with one decimal, rounded.
fn megabytes(bytes: usize) -> String {
    let tenths = bytes.saturating_add(50_000) / 100_000;
    format!("{}.{}", tenths / 10, tenths % 10)
}

/// `PUT`/`POST /v1/jobs`: registers the job (plan Q24). Periodic and
/// parameterized parents get no evaluation.
///
/// # Errors
/// [`ApiError::BadRequest`] for a malformed body or no job;
/// [`ApiError::Invalid`] for a job that fails validation;
/// [`ApiError::Internal`] when the write fails.
pub async fn register(
    State(api): State<Api>,
    Query(scope): Query<Scope>,
    Query(given): Query<crate::jobs::GivenNamespace>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let request: RegisterBody =
        serde_json::from_slice(&body).map_err(|_| ApiError::BadRequest(ERR_BAD_BODY.to_owned()))?;
    let job = submitted_job(request.job, scope, &given, &api.region)?;
    // An oversized source is discarded, and the job registered without it.
    let (submission, discarded) = match request.submission {
        Some(s) if s.source.len() > MAX_SOURCE_SIZE => {
            (Submission::Discarded, Some(source_warning(s.source.len())))
        }
        Some(s) => (Submission::Sent(Box::new(s)), None),
        None => (Submission::Carried, None),
    };
    let problems = problems_of(&api, &job);
    if !problems.is_empty() {
        return Err(ApiError::Invalid(problems));
    }
    // The job's warnings first, the discarded source's last (provisional,
    // plan Q142).
    let mut items = warnings_of(&job);
    items.extend(discarded);
    let warnings = warnings_text(&items);
    let parent = job.periodic.is_some() || job.parameterized_job.is_some();
    let eval_id = (!parent).then(|| api.ids.generate().to_string());
    let key = (job.namespace.clone(), job.id.clone());
    let (index, applied) = api
        .log
        .write(Write::Register {
            job: Box::new(job),
            eval_id: eval_id.clone(),
            submission,
        })
        .await
        .map_err(|e| refused(&api, &e))?;
    // The job's ModifyIndex: a written job's is the write's index, an
    // unchanged one's its last change, its status's included (recorded
    // `system.json` `sj-unchanged`; `backlog` `ur-again`; plan Q134).
    // Provisional: an unchanged job whose status this write moves answers
    // this write's own index; the recordings cannot tell the status
    // before from after.
    let job_modify_index = applied
        .jobs
        .iter()
        .find(|j| (&j.namespace, &j.id) == (&key.0, &key.1))
        .map_or(index, |j| j.modify_index);
    let body = JobRegisterResponse {
        eval_create_index: if eval_id.is_some() { index } else { 0 },
        eval_id: eval_id.unwrap_or_default(),
        index,
        job_modify_index,
        warnings,
        // KnownLeader stays false, as recorded.
        ..JobRegisterResponse::default()
    };
    Ok(json_write(index, &body))
}

/// A write the log refused: a missing object is its 404 at the state's
/// index, a rejected request a 400 (plan Q47), a write without a leader
/// the 500 `No cluster leader`; anything else is a 500.
pub(crate) fn refused(api: &Api, e: &LogError) -> ApiError {
    match e {
        LogError::Commit(CommitError::NotFound { what, .. }) => ApiError::NotFound {
            what,
            index: api.reader().snapshot().index(),
            known_leader: api.known_leader(),
        },
        LogError::Commit(CommitError::Refused(reason)) => ApiError::Refused((*reason).to_owned()),
        LogError::Commit(CommitError::Rejected(reason)) => ApiError::BadRequest(reason.clone()),
        LogError::Commit(CommitError::Failed(reason)) => ApiError::Refused(reason.clone()),
        LogError::NotLeader(_) => ApiError::Refused(ERR_NO_LEADER.to_owned()),
        // A duplicate dispatch and a variable conflict are answered by
        // their routes, never here.
        LogError::Halted(_)
        | LogError::TooLarge(_)
        | LogError::Commit(CommitError::Duplicate { .. } | CommitError::Variable(_)) => {
            ApiError::Refused(e.to_string())
        }
    }
}

/// The query of a job stop.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct DeregisterQuery {
    /// Whether to delete the job instead of stopping it.
    #[serde(deserialize_with = "go_bool_param::<Purge, _>")]
    pub purge: bool,
}

/// `DELETE /v1/job/:job_id`: stops the job, or with `purge` deletes it
/// (plan Q25).
///
/// # Errors
/// [`ApiError::BadRequest`] for a malformed query (axum's rejection);
/// [`ApiError::NotFound`] for a missing job; [`ApiError::Internal`] when
/// the write fails.
pub async fn deregister(
    State(api): State<Api>,
    Path(job_id): Path<String>,
    Query(scope): Query<Scope>,
    Query(q): Query<DeregisterQuery>,
) -> Result<Response, ApiError> {
    let eval_id = api.ids.generate().to_string();
    let (index, applied) = api
        .log
        .write(Write::Deregister {
            namespace: scope.namespace,
            job_id,
            purge: q.purge,
            eval_id: eval_id.clone(),
        })
        .await
        .map_err(|e| refused(&api, &e))?;
    // A periodic or parameterized parent gets none (recorded `purge-job`).
    let written = applied.evals.iter().any(|e| e.id == eval_id);
    let body = JobDeregisterResponse {
        eval_create_index: index,
        eval_id: if written { eval_id } else { String::new() },
        index,
        job_modify_index: index,
        ..JobDeregisterResponse::default()
    };
    Ok(json_write(index, &body))
}

/// 400: an `evaluate` body without `JobID` (recorded, plan Q64).
pub const ERR_EVAL_NO_JOB_ID: &str = "Job ID must be specified";
/// 400: an `evaluate` body whose `JobID` is not the path's (recorded).
pub const ERR_EVAL_OTHER_JOB: &str = "JobID not same as job name";

/// The body of `job evaluate` (public API docs; the rest is ignored).
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
struct EvaluateBody {
    #[serde(rename = "JobID")]
    job_id: String,
    #[serde(rename = "EvalOptions")]
    options: EvalOptions,
}

#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
struct EvalOptions {
    #[serde(rename = "ForceReschedule")]
    force_reschedule: bool,
}

/// `POST`/`PUT /v1/job/:job_id/evaluate`: a new `job-register` evaluation
/// of the job (plan Q26). An empty body evaluates without options; a JSON
/// body must name the path's job in `JobID` (plan Q64).
///
/// # Errors
/// [`ApiError::BadRequest`] for a malformed body; [`ApiError::NotFound`]
/// for a missing job; [`ApiError::Internal`] when the write fails.
pub async fn evaluate(
    State(api): State<Api>,
    Path(job_id): Path<String>,
    Query(scope): Query<Scope>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let request: EvaluateBody = if body.is_empty() {
        EvaluateBody::default()
    } else {
        let request: EvaluateBody = serde_json::from_slice(&body)
            .map_err(|_| ApiError::BadRequest(ERR_BAD_BODY.to_owned()))?;
        if request.job_id.is_empty() {
            return Err(ApiError::BadRequest(ERR_EVAL_NO_JOB_ID.to_owned()));
        }
        if request.job_id != job_id {
            return Err(ApiError::BadRequest(ERR_EVAL_OTHER_JOB.to_owned()));
        }
        request
    };
    let eval_id = api.ids.generate().to_string();
    let (index, applied) = api
        .log
        .write(Write::Evaluate {
            namespace: scope.namespace,
            job_id,
            eval_id: eval_id.clone(),
            force_reschedule: request.options.force_reschedule,
        })
        .await
        .map_err(|e| refused(&api, &e))?;
    let body = JobRegisterResponse {
        eval_create_index: index,
        job_modify_index: applied
            .evals
            .iter()
            .find(|e| e.id == eval_id)
            .map_or(0, |e| e.job_modify_index),
        eval_id,
        index,
        ..JobRegisterResponse::default()
    };
    Ok(json_write(index, &body))
}

/// The node scheduling eligibilities (plan Q27).
pub const ELIGIBILITIES: [&str; 2] = ["eligible", "ineligible"];

/// The body of a node eligibility update (public API docs; `NodeID` and
/// the rest are ignored: the path names the node).
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
struct EligibilityBody {
    #[serde(rename = "Eligibility")]
    eligibility: String,
}

/// `POST`/`PUT /v1/node/:node_id/eligibility`: sets the node's scheduling
/// eligibility (plan Q27). One that is made eligible again evaluates its jobs. Nothing is
/// written of one that has it already, and the answer is zeros, as recorded, unless an
/// earlier call owes it the evaluations.
///
/// # Errors
/// [`ApiError::BadRequest`] for a malformed body; [`ApiError::Refused`]
/// (the recorded text) for an eligibility other than [`ELIGIBILITIES`];
/// [`ApiError::NotFound`] for a missing node; [`ApiError::Internal`] when
/// the write fails.
pub async fn eligibility(
    State(api): State<Api>,
    Path(node_id): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    crate::nodes::check_node_id(&node_id)?;
    let request: EligibilityBody =
        serde_json::from_slice(&body).map_err(|_| ApiError::BadRequest(ERR_BAD_BODY.to_owned()))?;
    if !ELIGIBILITIES.contains(&request.eligibility.as_str()) {
        return Err(ApiError::Refused(format!(
            "invalid scheduling eligibility {:?}",
            request.eligibility
        )));
    }
    let eligible = request.eligibility == NODE_ELIGIBLE;
    let node = api.reader().snapshot().node(&node_id).cloned();
    let same = node.filter(|n| n.scheduling_eligibility == request.eligibility);
    let (index, (eval_create_index, eval_i_ds)) = match same {
        Some(node) if eligible => crate::nodes::make_up(&api, &node).await?,
        Some(_) => (0, (0, None)),
        None => {
            let (index, _) = api
                .log
                .write(Write::Eligibility {
                    node_id: node_id.clone(),
                    eligibility: request.eligibility,
                })
                .await
                .map_err(|e| refused(&api, &e))?;
            let made = if eligible {
                crate::nodes::evaluate_eligible(&api, &node_id, index).await?
            } else {
                (0, None)
            };
            (index, made)
        }
    };
    let body = NodeEligibilityUpdateResponse {
        eval_create_index,
        eval_i_ds,
        index,
        ..NodeEligibilityUpdateResponse::default()
    };
    Ok(json_write(index, &body))
}

/// `POST`/`PUT /v1/allocation/:alloc_id/stop`: marks the allocation to
/// migrate and evaluates its job (plan Q28).
///
/// # Errors
/// [`ApiError::NotFound`] for a missing allocation; [`ApiError::Internal`]
/// when the write fails.
pub async fn stop_alloc(
    State(api): State<Api>,
    Path(alloc_id): Path<String>,
) -> Result<Response, ApiError> {
    let eval_id = api.ids.generate().to_string();
    let (index, _) = api
        .log
        .write(Write::StopAlloc {
            alloc_id,
            eval_id: eval_id.clone(),
        })
        .await
        .map_err(|e| refused(&api, &e))?;
    Ok(json_write(index, &AllocStopResponse { eval_id, index }))
}
