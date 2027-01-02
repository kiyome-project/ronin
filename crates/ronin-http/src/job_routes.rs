//! The job routes the public Jobs and Validate API docs list beyond
//! register, stop, evaluate and plan (jobs HTTP API plan H9, Q39–Q47).
//! Recorded since: `/v1/validate/job` (`validation`, Q145), `scale`
//! (`backlog`), `dispatch` (`backlog`, `events`), `stable` and
//! `periodic/force` (`events`) and `revert` (`system`). A rule no recording
//! shows stays provisional, as the docs or the plan's question says.

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::response::Response;
use ronin_jobspec::limits::{MAX_NAME, check_total};
use ronin_jobspec::validate::{Problem, multierror, warnings};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::PoisonError;

use ronin_server::commit::{CommitError, ERR_SCALE_NO_SUCH_GROUP, VersionRef, Write};
use ronin_server::dispatch::{DispatchRequest, dispatch_allowed, room_for_child};
use ronin_server::log::LogError;
use ronin_server::periodic::{ForceError, Launch};
use ronin_server::runtime;
use ronin_server::{Leader, LeaderHandle};
use ronin_state::{State as JobState, Table};
use ronin_structs::go::Bytes as GoBytes;
use ronin_structs::{Job, JobRegisterResponse};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::blocking::{BlockingQuery, HEADER_LAST_CONTACT, blocking, last_contact};
use crate::jobs::{ERR_BAD_BODY, PLAN_ID_MISMATCH, problems_of, submitted_job};
use crate::query::Query;
use crate::reads::{ReadQuery, read_index};
use crate::response::{ApiError, Scope, json_read, json_write, with_leader};
use crate::writes::{refused, warnings_text};
use crate::{Api, Dispatching};

/// 400: a revert names both a version and a tag (provisional text, plan
/// Q39).
pub const ERR_REVERT_BOTH: &str = "specify either JobVersion or TaggedVersion";

/// 400: a scale names no task group (provisional text, plan Q42).
pub const ERR_SCALE_NO_GROUP: &str = "missing task group name";
/// 400: a negative scaling count (provisional text, plan Q42).
pub const ERR_SCALE_NEGATIVE: &str = "scaling count can't be negative";
/// 400: a scale without `Count` that has neither `Message` nor `Error`
/// (a count needs neither, recorded `scale-same`; provisional text, plan
/// Q42).
pub const ERR_SCALE_NO_MESSAGE: &str = "one of Message or Error is required";

/// `body` as JSON of `T`; malformed is a 400.
fn body_of<T: DeserializeOwned>(body: &Bytes) -> Result<T, ApiError> {
    serde_json::from_slice(body).map_err(|_| ApiError::BadRequest(ERR_BAD_BODY.to_owned()))
}

/// A body's `JobID`, when set, must be the path's (plan Q39, Q40).
fn same_job(body_id: &str, path_id: &str) -> Result<(), ApiError> {
    if body_id.is_empty() || body_id == path_id {
        Ok(())
    } else {
        Err(ApiError::BadRequest(PLAN_ID_MISMATCH.to_owned()))
    }
}

/// The body of a revert (public API docs).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct RevertBody {
    #[serde(rename = "JobID")]
    job_id: String,
    job_version: u64,
    tagged_version: String,
    enforce_prior_version: Option<u64>,
}

/// `POST`/`PUT /v1/job/:job_id/revert`: registers an earlier version's
/// spec as the next version (plan Q39), answered like register.
///
/// # Errors
/// [`ApiError::BadRequest`] for a malformed or contradictory body, a
/// mismatched prior version or the current version as target;
/// [`ApiError::NotFound`] for a missing job or version.
pub async fn revert(
    State(api): State<Api>,
    Path(job_id): Path<String>,
    Query(scope): Query<Scope>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let request: RevertBody = body_of(&body)?;
    same_job(&request.job_id, &job_id)?;
    let target = match (request.tagged_version.is_empty(), request.job_version) {
        (true, version) => VersionRef::Number(version),
        (false, 0) => VersionRef::Tag(request.tagged_version),
        (false, _) => return Err(ApiError::BadRequest(ERR_REVERT_BOTH.to_owned())),
    };
    let eval_id = api.ids.generate().to_string();
    let (index, applied) = api
        .log
        .write(Write::Revert {
            namespace: scope.namespace,
            job_id: job_id.clone(),
            target,
            enforce_prior: request.enforce_prior_version,
            eval_id: eval_id.clone(),
        })
        .await
        .map_err(|e| refused(&api, &e))?;
    // Unlike register, the answer carries the read headers, the leader
    // unknown as in its body (recorded `system.json`, `sj-revert`).
    let mut r = with_leader(
        json_write(index, &evaluated_answer(index, &applied, eval_id)),
        false,
    );
    r.headers_mut()
        .insert(HEADER_LAST_CONTACT, last_contact(&api));
    Ok(r)
}

/// The body of a stability update (public API docs).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct StableBody {
    #[serde(rename = "JobID")]
    job_id: String,
    job_version: u64,
    stable: bool,
}

/// The answer to a stability update (plan Q40, Q46).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct JobStabilityResponse {
    /// The write's index.
    pub index: u64,
}

/// `POST`/`PUT /v1/job/:job_id/stable`: marks a version stable or not
/// (plan Q40).
///
/// # Errors
/// [`ApiError::BadRequest`] for a malformed body; [`ApiError::NotFound`]
/// for a missing job or version.
pub async fn stable(
    State(api): State<Api>,
    Path(job_id): Path<String>,
    Query(scope): Query<Scope>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let request: StableBody = body_of(&body)?;
    same_job(&request.job_id, &job_id)?;
    let (index, _) = api
        .log
        .write(Write::Stability {
            namespace: scope.namespace,
            job_id,
            version: request.job_version,
            stable: request.stable,
        })
        .await
        .map_err(|e| refused(&api, &e))?;
    let body = JobStabilityResponse { index };
    Ok(json_write(index, &body))
}

/// A task group's scale status (public API docs; plan Q41).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct TaskGroupScaleStatus {
    /// The group's count.
    pub desired: i64,
    /// Scaling events: none are stored, so always `null`.
    pub events: Option<Vec<()>>,
    /// Healthy allocations of the current version's newest deployment.
    pub healthy: i64,
    /// Placed allocations of that deployment.
    pub placed: i64,
    /// Allocations running and desired to run.
    pub running: i64,
    /// Unhealthy allocations of that deployment.
    pub unhealthy: i64,
}

/// A job's scale status (public API docs; plan Q41).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct JobScaleStatus {
    /// The job's `CreateIndex`.
    pub job_create_index: u64,
    /// The job's ID.
    #[serde(rename = "JobID")]
    pub job_id: String,
    /// The job's `JobModifyIndex`.
    pub job_modify_index: u64,
    /// Whether the job is stopped.
    pub job_stopped: bool,
    /// The job's namespace.
    pub namespace: String,
    /// Each group's status, by name.
    pub task_groups: BTreeMap<String, TaskGroupScaleStatus>,
}

/// The tables the scale status reads.
const SCALE_TABLES: [Table; 3] = [Table::Jobs, Table::Deployment, Table::Allocs];

/// `job`'s scale status in `state` (plan Q41).
fn scale_status(state: &JobState, job: &Job) -> JobScaleStatus {
    let deployment = state
        .deployments_by_job(&job.namespace, &job.id)
        .filter(|d| d.job_version == job.version)
        .max_by_key(|d| d.create_index);
    let allocs: Vec<_> = state.allocs_by_job(&job.namespace, &job.id).collect();
    let task_groups = job
        .task_groups
        .iter()
        .flatten()
        .map(|g| {
            let d = deployment
                .and_then(|d| d.task_groups.as_ref())
                .and_then(|groups| groups.get(&g.name))
                .and_then(Option::as_ref);
            let running = allocs
                .iter()
                .filter(|a| {
                    a.task_group == g.name
                        && a.desired_status == "run"
                        && a.client_status == "running"
                })
                .count();
            let status = TaskGroupScaleStatus {
                desired: g.count,
                events: None,
                healthy: d.map_or(0, |d| d.healthy_allocs),
                placed: d.map_or(0, |d| d.placed_allocs),
                running: i64::try_from(running).unwrap_or(i64::MAX),
                unhealthy: d.map_or(0, |d| d.unhealthy_allocs),
            };
            (g.name.clone(), status)
        })
        .collect();
    JobScaleStatus {
        job_create_index: job.create_index,
        job_id: job.id.clone(),
        job_modify_index: job.job_modify_index,
        job_stopped: job.stop,
        namespace: job.namespace.clone(),
        task_groups,
    }
}

/// `GET /v1/job/:job_id/scale`: the job's scale status (plan Q41),
/// blocking on the jobs, deployments and allocations.
///
/// # Errors
/// [`ApiError::NotFound`] for a missing job; a malformed blocking query
/// (see [`blocking`]).
pub async fn scale_status_read(
    State(api): State<Api>,
    Path(job_id): Path<String>,
    Query(q): Query<ReadQuery>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking(&api, &b, &SCALE_TABLES, |state| {
        let index = read_index(state, &SCALE_TABLES);
        let job = state.job(&q.namespace, &job_id).ok_or(ApiError::NotFound {
            what: "job",
            index,
            known_leader: api.known_leader(),
        })?;
        json_read(&api, index, &scale_status(state, job))
    })
    .await
}

/// The body of a scale (public API docs; `Meta` and `PolicyOverride` are
/// accepted and ignored, plan Q42).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct ScaleBody {
    count: Option<i64>,
    /// `null` is an absent map, as Go encodes a nil map.
    target: Option<BTreeMap<String, String>>,
    message: String,
    error: String,
    enforce_index: bool,
    job_modify_index: u64,
}

/// `POST`/`PUT /v1/job/:job_id/scale`: sets a task group's count (plan
/// Q42), answered like register. Without `Count` nothing is written.
///
/// # Errors
/// [`ApiError::BadRequest`] for a malformed body, the route checks of Q42
/// and the write's rejections; [`ApiError::NotFound`] for a missing job.
pub async fn scale(
    State(api): State<Api>,
    Path(job_id): Path<String>,
    Query(scope): Query<Scope>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let request: ScaleBody = body_of(&body)?;
    let bad = |text: &str| Err(ApiError::BadRequest(text.to_owned()));
    let target = request.target.unwrap_or_default();
    let Some(group) = target.get("Group").filter(|g| !g.is_empty()) else {
        return bad(ERR_SCALE_NO_GROUP);
    };
    if request.count.is_some_and(|c| c < 0) {
        return bad(ERR_SCALE_NEGATIVE);
    }
    let Some(count) = request.count else {
        // A count needs no message (recorded `backlog` `scale-same`); an
        // event alone does (provisional, plan Q42).
        if request.message.is_empty() && request.error.is_empty() {
            return bad(ERR_SCALE_NO_MESSAGE);
        }
        // Only a scaling event, which is not stored: nothing to write.
        let state = api.reader().snapshot();
        let job = state
            .job(&scope.namespace, &job_id)
            .ok_or(ApiError::NotFound {
                what: "job",
                index: state.index(),
                known_leader: api.known_leader(),
            })?;
        if !job.task_groups.iter().flatten().any(|g| g.name == *group) {
            return bad(ERR_SCALE_NO_SUCH_GROUP);
        }
        // KnownLeader as a scale with a count answers it (provisional).
        let body = JobRegisterResponse {
            index: state.index(),
            job_modify_index: job.job_modify_index,
            known_leader: api.known_leader(),
            ..JobRegisterResponse::default()
        };
        return Ok(json_write(state.index(), &body));
    };
    check_scale(&api, &scope.namespace, &job_id, group, count)?;
    // The job, then its evaluation, then the scaling event, each a write
    // of its own, as their indexes rank in the recording (`backlog`
    // `scale-same`, `scale-two`; plan Q134).
    let write = |w: Write| async { api.log.write(w).await.map_err(|e| refused(&api, &e)) };
    let (job_index, _) = write(Write::Scale {
        namespace: scope.namespace.clone(),
        job_id: job_id.clone(),
        group: group.clone(),
        count,
        enforce_index: request.enforce_index.then_some(request.job_modify_index),
    })
    .await?;
    // Unlike register's, the answer knows the leader (recorded
    // `scale-same`, `scale-two`).
    let mut answer = JobRegisterResponse {
        job_modify_index: job_index,
        known_leader: api.known_leader(),
        ..JobRegisterResponse::default()
    };
    // A periodic or parameterized parent gets no evaluation: its write
    // then writes nothing (provisional).
    let eval_id = api.ids.generate().to_string();
    let (index, applied) = write(Write::ScalingEval {
        namespace: scope.namespace.clone(),
        job_id: job_id.clone(),
        eval_id: eval_id.clone(),
    })
    .await?;
    if !applied.evals.is_empty() {
        answer.eval_create_index = index;
        answer.eval_id = eval_id;
    }
    let (index, _) = write(Write::ScalingEvent {
        namespace: scope.namespace,
        job_id,
    })
    .await?;
    answer.index = index;
    Ok(json_write(index, &answer))
}

/// 400: a scale of a `system` job to more than 1 (recorded `job-limits`
/// `scale-system-*`).
pub const ERR_SCALE_SYSTEM: &str = "jobs of type \"system\" can only be scaled between 0 and 1";

/// Refuses a scale of `group` to `count` by the job's type and by
/// [`Api::job_max_count`], in this order and before an active deployment does
/// (recorded `job-limits` `scale-*`). It reads the state before the write, so
/// two scales at once may pass the total together. A job that is over it
/// already can still scale down (provisional). For a missing job or group the
/// write answers.
fn check_scale(
    api: &Api,
    namespace: &str,
    job_id: &str,
    group: &str,
    count: i64,
) -> Result<(), ApiError> {
    let state = api.reader().snapshot();
    let Some(job) = state.job(namespace, job_id) else {
        return Ok(());
    };
    if job.r#type == "system" && count > 1 {
        return Err(ApiError::BadRequest(ERR_SCALE_SYSTEM.to_owned()));
    }
    let groups = || job.task_groups.iter().flatten();
    if !groups().any(|g| g.name == group && g.count < count) {
        return Ok(());
    }
    let counts = groups().map(|g| if g.name == group { count } else { g.count });
    match check_total(counts, api.job_max_count) {
        Some(over) => Err(ApiError::Refused(over)),
        None => Ok(()),
    }
}

/// Register's answer to a write at `index` of a job that may have written
/// the evaluation `eval_id` (none for parents).
fn evaluated_answer(
    index: u64,
    applied: &ronin_server::commit::Applied,
    eval_id: String,
) -> JobRegisterResponse {
    let evaluated = applied.evals.iter().any(|e| e.id == eval_id);
    JobRegisterResponse {
        eval_create_index: if evaluated { index } else { 0 },
        eval_id: if evaluated { eval_id } else { String::new() },
        index,
        // A written job's JobModifyIndex is the write's index (plan Q23).
        job_modify_index: index,
        ..JobRegisterResponse::default()
    }
}

/// The answer of a validation (recorded `validation` `validate-*`; plan
/// Q145, revising Q43).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct JobValidateResponse {
    /// True, as recorded.
    pub driver_config_validated: bool,
    /// The problems' multierror text, as register refuses with; empty when
    /// there are none.
    pub error: String,
    /// The text of each top-level item, nested frames included; `null`
    /// when there are none.
    pub validation_errors: Option<Vec<String>>,
    /// The job's warnings, as register answers them (recorded for a `reschedule`
    /// block; `reschedule`).
    pub warnings: String,
}

impl Default for JobValidateResponse {
    fn default() -> Self {
        Self {
            driver_config_validated: true,
            error: String::new(),
            validation_errors: None,
            warnings: String::new(),
        }
    }
}

/// `POST`/`PUT /v1/validate/job`: validates a job as registration would,
/// without writing (plan Q43, Q145). The body is `{Job}`, or the job itself.
///
/// # Errors
/// [`ApiError::BadRequest`] for a body that is not a job.
pub async fn validate(
    State(api): State<Api>,
    Query(scope): Query<Scope>,
    Query(given): Query<crate::jobs::GivenNamespace>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let mut raw: Value = body_of(&body)?;
    let job = match raw.get_mut("Job") {
        Some(job) => job.take(),
        None => raw,
    };
    let job = submitted_job(Some(job), scope, &given, &api.region)?;
    let problems = problems_of(&api, &job);
    let body = JobValidateResponse {
        error: if problems.is_empty() {
            String::new()
        } else {
            multierror(&problems)
        },
        validation_errors: (!problems.is_empty())
            .then(|| problems.iter().map(Problem::text).collect()),
        warnings: warnings_text(&warnings(&job)),
        ..JobValidateResponse::default()
    };
    api.answers.json(&body)
}

/// 500: no leader to launch through (provisional text, plan Q44).
pub const ERR_NO_LEADER: &str = "No cluster leader";

/// A forced launch until its write is committed: dropped before that (the
/// write failed, or the handler panicked), it is abandoned, so it no longer
/// counts as on its way. A client that goes away drops nothing
/// ([`crate::bounded`]).
struct PendingLaunch<'a> {
    leader: &'a LeaderHandle,
    launch: Option<Launch>,
}

impl Drop for PendingLaunch<'_> {
    fn drop(&mut self) {
        if let Some(launch) = self.launch.take() {
            self.leader.with(|l| l.abandon_launch(&launch));
        }
    }
}

/// The answer of a forced periodic launch (public API docs; plan Q44,
/// Q46).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct PeriodicForceResponse {
    /// The write's index.
    pub eval_create_index: u64,
    /// The child's evaluation.
    #[serde(rename = "EvalID")]
    pub eval_id: String,
    /// The write's index.
    pub index: u64,
}

/// `POST`/`PUT /v1/job/:job_id/periodic/force`: launches a child of the
/// periodic job now, through the leader's dispatcher, and writes it with
/// its evaluation (plan Q44).
///
/// # Errors
/// [`ApiError::NotFound`] for a missing job; [`ApiError::Refused`] for a
/// job that cannot be launched now, or without a leader;
/// [`ApiError::TooMany`] for one without room for another child.
pub async fn periodic_force(
    State(api): State<Api>,
    Path(job_id): Path<String>,
    Query(scope): Query<Scope>,
) -> Result<Response, ApiError> {
    let no_leader = || ApiError::Refused(ERR_NO_LEADER.to_owned());
    let leader = api.leader.as_ref().ok_or_else(no_leader)?;
    // The state is read with the leader locked, as its timers do: a launch that
    // the leader counts no more is in it.
    let force = |l: &mut Leader| {
        let state = api.reader().snapshot();
        let launch = l.force_periodic(&state, &scope.namespace, &job_id);
        launch.map_err(|e| (e, state.index()))
    };
    let launch = runtime::blocking(|| leader.with(force)).map_err(|(e, index)| match e {
        ForceError::NotFound => ApiError::NotFound {
            what: "job",
            index,
            known_leader: api.known_leader(),
        },
        ForceError::NotLeader => no_leader(),
        ForceError::Full(full) => ApiError::TooMany(full.to_string()),
        other => ApiError::Refused(other.to_string()),
    })?;
    let mut pending = PendingLaunch {
        leader,
        launch: Some(launch.clone()),
    };
    let eval_id = api.ids.generate().to_string();
    let (index, _) = api
        .log
        .write(Write::Forced {
            launch,
            eval_id: eval_id.clone(),
        })
        .await
        .map_err(|e| refused(&api, &e))?;
    pending.launch = None;
    let body = PeriodicForceResponse {
        eval_create_index: index,
        eval_id,
        index,
    };
    Ok(json_write(index, &body))
}

/// The body of a dispatch (public API docs).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct DispatchBody {
    payload: Option<GoBytes>,
    /// `null` is an absent map, as Go encodes a nil map.
    meta: Option<BTreeMap<String, String>>,
    id_prefix_template: String,
}

/// The query of a dispatch (public API docs).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct DispatchQuery {
    /// Identifies the dispatch: a second one with the same token
    /// dispatches nothing.
    pub idempotency_token: String,
}

/// The answer of a dispatch (public API docs; plan Q45, Q46).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct JobDispatchResponse {
    /// The child's ID.
    #[serde(rename = "DispatchedJobID")]
    pub dispatched_job_id: String,
    /// The write's index, 0 for an earlier dispatch.
    pub eval_create_index: u64,
    /// The child's evaluation, empty for an earlier dispatch.
    #[serde(rename = "EvalID")]
    pub eval_id: String,
    /// The write's index, or the state's for an earlier dispatch.
    pub index: u64,
    /// The child's `CreateIndex`.
    pub job_create_index: u64,
}

/// `POST`/`PUT /v1/job/:job_id/dispatch`: dispatches a child of the
/// parameterized job (plan Q45). The payload is base64.
///
/// # Errors
/// [`ApiError::BadRequest`] for a malformed body or a dispatch the job does
/// not allow; [`ApiError::NotFound`] for a missing job; [`ApiError::TooMany`]
/// for one without room for another child.
pub async fn dispatch(
    State(api): State<Api>,
    Path(job_id): Path<String>,
    Query(scope): Query<Scope>,
    Query(q): Query<DispatchQuery>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let request: DispatchBody = body_of(&body)?;
    let prefix = request.id_prefix_template.len();
    if prefix > MAX_NAME {
        return Err(ApiError::BadRequest(format!(
            "a dispatch's IdPrefixTemplate has {prefix} bytes, more than the {MAX_NAME} this server accepts"
        )));
    }
    let request = DispatchRequest {
        payload: request.payload.map(|p| p.0).unwrap_or_default(),
        meta: request.meta.unwrap_or_default(),
        id_prefix_template: request.id_prefix_template,
        idempotency_token: q.idempotency_token,
    };
    dispatched(&api, &scope.namespace, &job_id, request).await
}

/// `POST`/`PUT /v1/job/:job_id/dispatch/payload`: as [`dispatch`], with
/// the raw body as the payload and no meta.
///
/// # Errors
/// As [`dispatch`].
pub async fn dispatch_payload(
    State(api): State<Api>,
    Path(job_id): Path<String>,
    Query(scope): Query<Scope>,
    Query(q): Query<DispatchQuery>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let request = DispatchRequest {
        payload: body.to_vec(),
        idempotency_token: q.idempotency_token,
        ..DispatchRequest::default()
    };
    dispatched(&api, &scope.namespace, &job_id, request).await
}

/// A dispatch on its way to the state, counted in [`Api::dispatching`] until it
/// is dropped.
struct Dispatched<'a> {
    counts: &'a Dispatching,
    parent: (String, String),
}

impl<'a> Dispatched<'a> {
    /// Counts one of `parent`; also how many were on their way before it.
    fn new(counts: &'a Dispatching, parent: (String, String)) -> (Self, u64) {
        let mut all = counts.lock().unwrap_or_else(PoisonError::into_inner);
        let n = all.entry(parent.clone()).or_default();
        *n += 1;
        let before = *n - 1;
        drop(all);
        (Self { counts, parent }, before)
    }
}

impl Drop for Dispatched<'_> {
    fn drop(&mut self) {
        let mut all = self.counts.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(n) = all.get_mut(&self.parent) {
            *n -= 1;
            if *n == 0 {
                all.remove(&self.parent);
            }
        }
    }
}

/// Refuses `request` when its parent has no room for another child, with
/// `on_the_way` more than `state` has. The commit answers any other mistake, and
/// a dispatch whose idempotency token a child has already.
fn check_room(
    state: &JobState,
    parent: &Job,
    request: &DispatchRequest,
    on_the_way: u64,
) -> Result<(), ApiError> {
    let Err(full) = room_for_child(state, parent, on_the_way) else {
        return Ok(());
    };
    let token = &request.idempotency_token;
    let made = !token.is_empty()
        && state
            .children(&parent.namespace, &parent.id)
            .any(|c| c.dispatch_idempotency_token == *token);
    if made || dispatch_allowed(parent, request).is_err() {
        return Ok(());
    }
    Err(ApiError::TooMany(full.to_string()))
}

/// Dispatches `request` from the job `job_id` in `namespace` and answers.
async fn dispatched(
    api: &Api,
    namespace: &str,
    job_id: &str,
    request: DispatchRequest,
) -> Result<Response, ApiError> {
    // Counted before the state is read: one that arrives there in between is
    // counted twice, never missed.
    let key = (namespace.to_owned(), job_id.to_owned());
    let (_dispatched, on_the_way) = Dispatched::new(&api.dispatching, key);
    let state = api.reader().snapshot();
    if let Some(parent) = state.job(namespace, job_id) {
        runtime::blocking(|| check_room(&state, parent, &request, on_the_way))?;
    }
    drop(state);
    let suffix: String = api.ids.generate().to_string().chars().take(8).collect();
    let eval_id = api.ids.generate().to_string();
    let written = api
        .log
        .write(Write::Dispatch {
            namespace: namespace.to_owned(),
            parent_id: job_id.to_owned(),
            request,
            now_unix: api.clock.now().as_second(),
            suffix,
            eval_id: eval_id.clone(),
        })
        .await;
    let body = match written {
        Ok((index, applied)) => JobDispatchResponse {
            // The child is the job its evaluation is for.
            dispatched_job_id: applied
                .evals
                .iter()
                .find(|e| e.id == eval_id)
                .map(|e| e.job_id.clone())
                .unwrap_or_default(),
            eval_create_index: index,
            eval_id,
            index,
            job_create_index: index,
        },
        Err(LogError::Commit(CommitError::Duplicate { id, create_index })) => JobDispatchResponse {
            dispatched_job_id: id,
            index: api.reader().snapshot().index(),
            job_create_index: create_index,
            ..JobDispatchResponse::default()
        },
        Err(e) => return Err(refused(api, &e)),
    };
    Ok(json_write(body.index, &body))
}
