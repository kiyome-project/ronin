//! The deployment routes (public API docs
//! <https://developer.hashicorp.com/nomad/api-docs/deployments>; recorded
//! scenario `deployments.toml`; jobs HTTP API plan H11, Q66–Q70).
//!
//! The reads: `GET /v1/deployments` lists by `(CreateIndex, ID)` and takes
//! a UUID prefix ([`uuid_prefix`], no lead), a filter and pages;
//! `GET /v1/deployment/:id` is one deployment, a 404 `deployment not found`
//! when missing; `GET /v1/deployment/allocations/:id` is its allocations as
//! stubs, `[]` for a missing deployment; `GET /v1/job/:id/deployments` is a
//! job's deployments by ID.
//!
//! The writes (`POST`/`PUT /v1/deployment/{pause,promote,fail,
//! allocation-health,unblock}/:id`, plan Q67–Q70) check the body's
//! `DeploymentID` against the path, then ask the leader's deployment
//! watcher. The watcher's writes still queued from earlier commits are
//! written first, so the request is decided on the state they leave; the
//! request's own writes then go in one write, whose index the answer
//! carries. Many go in several ([`DeploymentWrites::parts`]); the answer then
//! carries the index of the last one, which has the deployment's change.

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::response::Response;
use ronin_scheduler::reconcile::DEPLOYMENT_TERMINAL;
use ronin_server::commit::Write;
use ronin_server::{DeploymentError, DeploymentUpdate, DeploymentWrites, Leader, LeaderHandle};
use ronin_state::{State as Snapshot, Table};
use ronin_structs::filter::fields_of;
use ronin_structs::{Allocation, Deployment};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::Api;
use crate::allocs::Stubs;
use crate::blocking::{BlockingQuery, blocking, blocking_list};
use crate::job_routes::ERR_NO_LEADER;
use crate::jobs::ERR_BAD_BODY;
use crate::jobs::NAMESPACE_ANY;
use crate::listing::{ListQuery, index_key, json_list, list_page, uuid_prefix};
use crate::query::Query;
use crate::reads::read_index;
use crate::response::{ApiError, default_namespace, json_read, json_write, namespace};
use crate::writes::refused;

/// 500: a deployment read without an ID (recorded, plan Q65).
pub const ERR_NO_DEPLOYMENT_ID: &str = "missing deployment ID";

/// 500: other writes changed the deployment before each try of a promotion (ronin's
/// own text).
pub const ERR_KEEPS_CHANGING: &str = "deployment keeps changing, try again";

/// The query parameters of the deployment list.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct DeploymentQuery {
    /// The namespace; `default` when not given, `*` for every namespace.
    #[serde(default = "default_namespace", deserialize_with = "namespace")]
    pub namespace: String,
    /// Only deployments whose ID starts with this UUID prefix.
    #[serde(default)]
    pub prefix: String,
}

/// `GET /v1/deployments`: the deployments of the namespace, by
/// `(CreateIndex, ID)` (plan Q62).
///
/// # Errors
/// [`ApiError::Refused`] for a malformed UUID prefix (plan Q63);
/// [`ApiError::BadRequest`] for a bad `filter`.
pub async fn list(
    State(api): State<Api>,
    Query(q): Query<DeploymentQuery>,
    Query(l): Query<ListQuery>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking_list(&api, &b, &l, &[Table::Deployment], |state, l| {
        let index = read_index(state, &[Table::Deployment]);
        let prefix = uuid_prefix(&q.prefix, "")?;
        let mut listed: Vec<&Deployment> = state
            .deployments_by_prefix(&prefix)
            .filter(|d| q.namespace == NAMESPACE_ANY || d.namespace == q.namespace)
            .map(AsRef::as_ref)
            .collect();
        listed.sort_by(|a, b| (a.create_index, &a.id).cmp(&(b.create_index, &b.id)));
        let items = listed
            .into_iter()
            .map(|d| (index_key(d.create_index, &d.id), d))
            .collect();
        let page = list_page(items, l, fields_of::<Deployment>())?;
        json_list(index, api.known_leader(), page)
    })
    .await
}

/// `GET /v1/deployment/:deployment_id`: the deployment, at its own
/// `ModifyIndex` (recorded `backlog` `da-deployment-read`, plan Q130); a
/// missing one at the deployments table's index.
///
/// # Errors
/// [`ApiError::NotFound`] when it is missing; [`ApiError::Refused`] for the
/// ID "" (plan Q65).
pub async fn read(
    State(api): State<Api>,
    Path(deployment_id): Path<String>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    if deployment_id.is_empty() {
        return Err(ApiError::Refused(ERR_NO_DEPLOYMENT_ID.to_owned()));
    }
    blocking(&api, &b, &[Table::Deployment], |state| {
        let index = read_index(state, &[Table::Deployment]);
        let deployment = state.deployment(&deployment_id).ok_or(ApiError::NotFound {
            what: "deployment",
            index,
            known_leader: api.known_leader(),
        })?;
        json_read(&api, deployment.modify_index, deployment.as_ref())
    })
    .await
}

/// `GET /v1/deployment/allocations/:deployment_id`: the deployment's
/// allocations as stubs, by `(CreateIndex, ID)`; none for a missing one.
///
/// # Errors
/// [`ApiError::BadRequest`] for a malformed `index` or `wait`.
pub async fn allocations(
    State(api): State<Api>,
    Path(deployment_id): Path<String>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking(&api, &b, &[Table::Allocs], |state| {
        let index = read_index(state, &[Table::Allocs]);
        let mut allocs: Vec<&Allocation> = state
            .allocs_by_deployment(&deployment_id)
            .map(AsRef::as_ref)
            .collect();
        allocs.sort_by(|a, b| (a.create_index, &a.id).cmp(&(b.create_index, &b.id)));
        json_read(&api, index, &Stubs(allocs))
    })
    .await
}

/// The namespace of a job's reads.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct JobScope {
    /// The namespace; `default` when not given.
    #[serde(default = "default_namespace", deserialize_with = "namespace")]
    pub namespace: String,
}

/// `GET /v1/job/:job_id/deployments`: the job's deployments by ID (seen
/// with `curl`); none for a missing job (provisional).
///
/// # Errors
/// [`ApiError::BadRequest`] for a malformed `index` or `wait`.
pub async fn of_job(
    State(api): State<Api>,
    Path(job_id): Path<String>,
    Query(q): Query<JobScope>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking(&api, &b, &[Table::Deployment], |state| {
        let index = read_index(state, &[Table::Deployment]);
        let listed: Vec<&Deployment> = state
            .deployments_by_job(&q.namespace, &job_id)
            .map(AsRef::as_ref)
            .collect();
        json_read(&api, index, &listed)
    })
    .await
}

/// 400: a write body without `DeploymentID` (recorded).
pub const ERR_NO_ID: &str = "DeploymentID must be specified";
/// 400: a write body naming another deployment than the path (recorded).
pub const ERR_OTHER_ID: &str = "Deployment ID does not match";
/// 500: unblocking a deployment that has ended (recorded).
pub const ERR_UNBLOCK_TERMINAL: &str = "can't unblock terminal deployment";

/// The answer of every deployment write (recorded key order).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct DeploymentUpdateResponse {
    /// The index the deployment was written at.
    #[serde(rename = "DeploymentModifyIndex")]
    pub deployment_modify_index: u64,
    /// The index of the evaluation written with it, 0 without one.
    #[serde(rename = "EvalCreateIndex")]
    pub eval_create_index: u64,
    /// The evaluation written with it, empty without one.
    #[serde(rename = "EvalID")]
    pub eval_id: String,
    /// The write's index.
    #[serde(rename = "Index")]
    pub index: u64,
    /// The job version rolled back to, if any.
    #[serde(rename = "RevertedJobVersion")]
    pub reverted_job_version: Option<u64>,
}

/// The body of `pause`.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct DeploymentPauseRequest {
    /// The deployment; must be the path's.
    #[serde(rename = "DeploymentID")]
    pub deployment_id: String,
    /// Pause, or resume.
    #[serde(rename = "Pause")]
    pub pause: bool,
}

/// The body of `promote`.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct DeploymentPromoteRequest {
    /// The deployment; must be the path's.
    #[serde(rename = "DeploymentID")]
    pub deployment_id: String,
    /// Promote every group with canaries.
    #[serde(rename = "All")]
    pub all: bool,
    /// Else the groups to promote.
    #[serde(rename = "Groups")]
    pub groups: Option<Vec<String>>,
}

/// The body of `allocation-health`.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct DeploymentAllocHealthRequest {
    /// The deployment; must be the path's.
    #[serde(rename = "DeploymentID")]
    pub deployment_id: String,
    /// Allocations to mark healthy.
    #[serde(rename = "HealthyAllocationIDs")]
    pub healthy: Option<Vec<String>>,
    /// Allocations to mark unhealthy.
    #[serde(rename = "UnhealthyAllocationIDs")]
    pub unhealthy: Option<Vec<String>>,
}

/// The body of `fail` and `unblock`.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct DeploymentSpecificRequest {
    /// The deployment; must be the path's.
    #[serde(rename = "DeploymentID")]
    pub deployment_id: String,
}

/// A write body naming its deployment.
trait Names {
    fn deployment_id(&self) -> &str;
}

impl Names for DeploymentPauseRequest {
    fn deployment_id(&self) -> &str {
        &self.deployment_id
    }
}

impl Names for DeploymentPromoteRequest {
    fn deployment_id(&self) -> &str {
        &self.deployment_id
    }
}

impl Names for DeploymentAllocHealthRequest {
    fn deployment_id(&self) -> &str {
        &self.deployment_id
    }
}

impl Names for DeploymentSpecificRequest {
    fn deployment_id(&self) -> &str {
        &self.deployment_id
    }
}

/// `body` parsed, naming the path's deployment `id` (recorded checks).
fn checked<T: DeserializeOwned + Names>(id: &str, body: &[u8]) -> Result<T, ApiError> {
    let request: T =
        serde_json::from_slice(body).map_err(|_| ApiError::BadRequest(ERR_BAD_BODY.to_owned()))?;
    if request.deployment_id().is_empty() {
        return Err(ApiError::BadRequest(ERR_NO_ID.to_owned()));
    }
    if request.deployment_id() != id {
        return Err(ApiError::BadRequest(ERR_OTHER_ID.to_owned()));
    }
    Ok(request)
}

/// The answer to a deployment request the watcher refused.
fn refusal(e: &DeploymentError) -> ApiError {
    match e {
        DeploymentError::NotLeader => ApiError::Refused(ERR_NO_LEADER.to_owned()),
        other => ApiError::Refused(other.to_string()),
    }
}

/// What the last part of a request's writes did, which has the request's change.
#[derive(Default)]
struct Written {
    index: u64,
    /// The evaluation in it.
    eval: Option<String>,
    /// The change came too late.
    lost: bool,
    /// It rolled the job back.
    reverted: bool,
}

/// Writes `writes` through the API's log, in their parts. What the log
/// refuses goes back to the leader's watcher, which does not ask for it again:
/// that part and those after it, in their order.
async fn write(
    api: &Api,
    leader: &LeaderHandle,
    writes: DeploymentWrites,
) -> Result<Written, ApiError> {
    let mut written = Written::default();
    let mut parts = writes.parts().into_iter();
    while let Some(part) = parts.next() {
        let eval = part.evals.first().map(|e| e.id.clone());
        match api.log.write(Write::Deployments(part.clone())).await {
            Ok((index, applied)) => {
                written = Written {
                    index,
                    eval,
                    lost: applied.updated == Some(false),
                    // A change of a job's status only leaves its `JobModifyIndex`.
                    reverted: applied.jobs.iter().any(|j| j.job_modify_index == index),
                };
            }
            Err(e) => {
                leader.with(|l| {
                    for left in std::iter::once(part).chain(parts).rev() {
                        l.requeue_deployment_writes(left);
                    }
                });
                return Err(refused(api, &e));
            }
        }
    }
    Ok(written)
}

/// Writes `writes` unless there are none.
async fn write_any(
    api: &Api,
    leader: &LeaderHandle,
    writes: DeploymentWrites,
) -> Result<(), ApiError> {
    if !writes.is_empty() {
        write(api, leader, writes).await?;
    }
    Ok(())
}

/// How often a request is asked at most (provisional). A try takes a write or two of
/// the log, some milliseconds, and loses only to what comes within them. An
/// allocation counts once or twice, and the canaries are healthy already, so ten lost
/// tries in a row are rare. But another group of the deployment that still rolls out
/// can make all ten late: nothing is promoted then, and the answer says so.
const TRIES: usize = 10;

/// A request to the leader's deployment watcher, on a state.
type Ask<'a> =
    dyn Fn(&mut Leader, &Snapshot) -> Result<Option<DeploymentUpdate>, DeploymentError> + Sync + 'a;

/// Asks the leader's watcher `ask` on the state left by the writes it
/// still had queued, and writes what it decided (module docs). Whatever the
/// watcher queued meanwhile is written too, even when `ask` refuses: the
/// watcher does not ask for it again. The answer's evaluation is the
/// request's own. A promotion looks at the canaries, so its update loses to any
/// other write of the deployment, also one that only counts an allocation; every
/// other request's only to the end of the deployment. One that lost is asked again
/// on the state that the other write left, up to [`TRIES`] times.
async fn ask(api: &Api, ask: &Ask<'_>) -> Result<Response, ApiError> {
    let leader = api
        .leader
        .as_ref()
        .ok_or_else(|| ApiError::Refused(ERR_NO_LEADER.to_owned()))?;
    for _ in 0..TRIES {
        write_any(api, leader, leader.with(Leader::take_deployment_writes)).await?;
        let state = api.reader().snapshot();
        let (meanwhile, decided, own) = leader.with(|l| {
            let meanwhile = l.take_deployment_writes();
            let decided = ask(l, &state);
            (meanwhile, decided, l.take_deployment_writes())
        });
        write_any(api, leader, meanwhile).await?;
        let update = match decided {
            Ok(update) => update,
            Err(e) => {
                write_any(api, leader, own).await?;
                return Err(refusal(&e));
            }
        };
        let written = write(api, leader, own).await?;
        if written.lost {
            continue;
        }
        let Written { index, eval, .. } = written;
        let body = DeploymentUpdateResponse {
            deployment_modify_index: index,
            eval_create_index: if eval.is_some() { index } else { 0 },
            eval_id: eval.unwrap_or_default(),
            index,
            reverted_job_version: update
                .filter(|_| written.reverted)
                .and_then(|u| u.revert_to),
        };
        return Ok(json_write(index, &body));
    }
    Err(ApiError::Refused(ERR_KEEPS_CHANGING.to_owned()))
}

/// `POST`/`PUT /v1/deployment/pause/:id`: pauses or resumes (Q68).
///
/// # Errors
/// 400 for the body checks; 500 for an unknown or terminal deployment, or
/// without a leader.
pub async fn pause(
    State(api): State<Api>,
    Path(id): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let request: DeploymentPauseRequest = checked(&id, &body)?;
    ask(&api, &|l, s| {
        l.pause_deployment(s, &id, request.pause).map(Some)
    })
    .await
}

/// `POST`/`PUT /v1/deployment/promote/:id`: promotes the canaries of every
/// group (`All`) or of `Groups` (Q69).
///
/// # Errors
/// As [`pause`].
pub async fn promote(
    State(api): State<Api>,
    Path(id): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let request: DeploymentPromoteRequest = checked(&id, &body)?;
    let groups = (!request.all).then(|| request.groups.unwrap_or_default());
    ask(&api, &|l, s| {
        l.promote_deployment(s, &id, groups.as_deref()).map(Some)
    })
    .await
}

/// `POST`/`PUT /v1/deployment/fail/:id`: fails the deployment, rolling
/// back with auto-revert.
///
/// # Errors
/// As [`pause`].
pub async fn fail(
    State(api): State<Api>,
    Path(id): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let _: DeploymentSpecificRequest = checked(&id, &body)?;
    ask(&api, &|l, s| l.fail_deployment(s, &id).map(Some)).await
}

/// `POST`/`PUT /v1/deployment/allocation-health/:id`: sets the health of
/// the deployment's allocations; an unhealthy one fails it.
///
/// # Errors
/// As [`pause`]; 500 `unknown alloc "<id>"` for an allocation it does not
/// have.
pub async fn allocation_health(
    State(api): State<Api>,
    Path(id): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let request: DeploymentAllocHealthRequest = checked(&id, &body)?;
    let healthy = request.healthy.unwrap_or_default();
    let unhealthy = request.unhealthy.unwrap_or_default();
    ask(&api, &|l, s| {
        l.set_alloc_health(s, &id, &healthy, &unhealthy)
    })
    .await
}

/// `POST`/`PUT /v1/deployment/unblock/:id`: the OSS answer, every field
/// zero, for a deployment that has not ended (Q70).
///
/// # Errors
/// As [`pause`].
pub async fn unblock(
    State(api): State<Api>,
    Path(id): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let _: DeploymentSpecificRequest = checked(&id, &body)?;
    let state = api.reader().snapshot();
    let d = state
        .deployment(&id)
        .ok_or_else(|| refusal(&DeploymentError::NotFound))?;
    if DEPLOYMENT_TERMINAL.contains(&d.status.as_str()) {
        return Err(ApiError::Refused(ERR_UNBLOCK_TERMINAL.to_owned()));
    }
    Ok(json_write(0, &DeploymentUpdateResponse::default()))
}
