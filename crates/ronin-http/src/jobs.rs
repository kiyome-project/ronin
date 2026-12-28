//! The jobs routes (public jobs API docs; `docs/protocol/http-api.md`).

use std::sync::LazyLock;
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::response::Response;
use ronin_jobspec::canonical::canonicalize;
use ronin_jobspec::limits::{check_count, check_job, check_shape};
use ronin_jobspec::validate::{Problem, validate};
use ronin_server::job_plan::plan_job;
use ronin_structs::Job;
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio::time::timeout;

use crate::Api;
use crate::listing::half_the_cores;
use crate::response::{ApiError, Scope, with_index};

/// The body of `job plan` (public API docs: `Job`, `Diff`,
/// `PolicyOverride`); unknown fields are ignored.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
pub struct PlanBody {
    /// The job to plan, as submitted: [`canonicalize`] decodes it.
    #[serde(rename = "Job")]
    pub job: Option<Value>,
    /// Whether to answer with the job diff.
    #[serde(rename = "Diff")]
    pub diff: bool,
    /// Sentinel override: accepted and ignored (Enterprise only).
    #[serde(rename = "PolicyOverride")]
    pub policy_override: bool,
}

/// The `namespace` query value that means every namespace; it names none
/// to plan in, so the job's own or `default` applies (provisional, plan
/// Q1).
pub const NAMESPACE_ANY: &str = "*";

/// 400: the body is no JSON, or not a plan request (provisional text, plan
/// Q3).
pub const ERR_BAD_BODY: &str = "failed to parse request body";
/// 400: the plan request has no job (provisional, plan Q2).
pub const PLAN_NO_JOB: &str = "Job must be specified";
/// 400: the job's ID is not the one in the path (provisional, plan Q2).
pub const PLAN_ID_MISMATCH: &str = "Job ID does not match";

/// 400: the diff of a plan takes more than a plan may have (provisional text, not
/// in the reference).
pub const ERR_PLAN_DIFF_TOO_LARGE: &str = "the diff of this job takes more memory than one plan may have; plan the job without it (\"Diff\": false)";

/// How long a plan waits for its turn ([`plan_turn`]; provisional, not in the
/// reference).
pub const PLAN_WAIT: Duration = Duration::from_secs(10);
/// 503: no turn within [`PLAN_WAIT`] (provisional text, not in the
/// reference).
pub const ERR_PLANS_BUSY: &str = "too many job plans at once; no turn within 10s";

/// One for each plan that is made: half the machine's cores.
static PLANS: LazyLock<Semaphore> = LazyLock::new(half_the_cores);

/// The turn of a plan, the next one's when it is dropped.
///
/// # Errors
/// [`ApiError::Busy`] ([`ERR_PLANS_BUSY`]) after [`PLAN_WAIT`].
pub async fn plan_turn() -> Result<SemaphorePermit<'static>, ApiError> {
    match timeout(PLAN_WAIT, PLANS.acquire()).await {
        Ok(Ok(turn)) => Ok(turn),
        _ => Err(ApiError::Busy(ERR_PLANS_BUSY)),
    }
}

/// The `namespace` query as given, if it was (plan Q84).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct GivenNamespace {
    /// The query's namespace.
    pub namespace: Option<String>,
}

/// The job of a request body, as registration would store it: missing is
/// a 400; an explicit `?namespace=` names its namespace whatever the body
/// says, else the body's counts, empty meaning the default (`*` and an
/// empty query name none, the latter provisional; plan Q84, recorded); it
/// is canonicalized for `region`; a job that does not decode is a 400, and so
/// is one that grows too large ([`ronin_jobspec::limits`]).
///
/// # Errors
/// [`ApiError::BadRequest`] as said.
pub(crate) fn submitted_job(
    raw: Option<Value>,
    scope: Scope,
    given: &GivenNamespace,
    region: &str,
) -> Result<Job, ApiError> {
    let Some(mut raw_job) = raw else {
        return Err(ApiError::BadRequest(PLAN_NO_JOB.to_owned()));
    };
    if let Value::Object(j) = &mut raw_job {
        // A namespace of another type stays, and fails to decode.
        let unset = match j.get("Namespace") {
            None | Some(Value::Null) => true,
            Some(Value::String(ns)) => ns.is_empty(),
            Some(_) => false,
        };
        let explicit = given
            .namespace
            .as_deref()
            .is_some_and(|ns| !ns.is_empty() && ns != NAMESPACE_ANY);
        if explicit || (unset && scope.namespace != NAMESPACE_ANY) {
            j.insert("Namespace".to_owned(), Value::String(scope.namespace));
        }
    }
    check_shape(&raw_job).map_err(ApiError::BadRequest)?;
    let job = canonicalize(&raw_job, region)
        .map_err(|_| ApiError::BadRequest(ERR_BAD_BODY.to_owned()))?;
    check_job(&job).map_err(ApiError::BadRequest)?;
    Ok(job)
}

/// What is wrong with a submitted `job`: [`validate`]'s items, then the one for
/// a total count over [`Api::job_max_count`].
pub(crate) fn problems_of(api: &Api, job: &Job) -> Vec<Problem> {
    let mut problems = validate(job);
    problems.extend(check_count(job, api.job_max_count));
    problems
}

/// `POST`/`PUT /v1/job/:job_id/plan`: what the scheduler would do with the
/// submitted job, without writing (SCH-006).
///
/// The job is canonicalized (its namespace per [`submitted_job`]: an
/// explicit query wins, else the body's, else the default; plan Q84) and
/// validated first; plans take turns, from the parse on, since each holds its
/// job several times over ([`plan_turn`]), and all of it runs on a blocking
/// thread; see the module
/// docs of [`crate::response`] for the error answers. The namespace need
/// not exist: a plan writes nothing (provisional).
///
/// # Errors
/// [`ApiError::BadRequest`] for a malformed body, a missing job or another
/// job ID than the path's; [`ApiError::Invalid`] for a job that fails
/// validation; [`ApiError::BadRequest`] ([`ERR_PLAN_DIFF_TOO_LARGE`]);
/// [`ApiError::Busy`] without a turn.
pub async fn plan(
    State(api): State<Api>,
    Path(job_id): Path<String>,
    Query(scope): Query<Scope>,
    Query(given): Query<GivenNamespace>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let turn = plan_turn().await?;
    // Reading a large body and scheduling are CPU-bound: off the async workers.
    // Both on one thread, whose allocator uses the memory of the one again for
    // the other.
    tokio::task::spawn_blocking(move || {
        // Its turn lasts as long as the work, also when the request is gone.
        let _turn = turn;
        let bad_body = || ApiError::BadRequest(ERR_BAD_BODY.to_owned());
        let request: PlanBody = serde_json::from_slice(&body).map_err(|_| bad_body())?;
        let job = submitted_job(request.job, scope, &given, &api.region)?;
        if job.id != job_id {
            return Err(ApiError::BadRequest(PLAN_ID_MISMATCH.to_owned()));
        }
        let problems = problems_of(&api, &job);
        if !problems.is_empty() {
            return Err(ApiError::Invalid(problems));
        }
        let now = i64::try_from(api.clock.now().as_nanosecond()).unwrap_or(i64::MAX);
        let state = api.reader().snapshot();
        let planned = plan_job(
            &state,
            &job,
            request.diff.then(|| api.answers.diffs()),
            &api.region,
            now,
            &*api.rng,
            &*api.ids,
        )?;
        drop(job);
        if request.diff && planned.diff.is_none() {
            return Err(ApiError::BadRequest(ERR_PLAN_DIFF_TOO_LARGE.to_owned()));
        }
        Ok(with_index(api.answers.json(&planned)?, planned.index))
    })
    .await?
}
