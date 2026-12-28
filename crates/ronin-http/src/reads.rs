//! The jobs read routes (public jobs API docs; `docs/protocol/http-api.md`;
//! jobs HTTP API plan Q7–Q10).
//!
//! A read answers with `X-Nomad-Index` set to the index of the tables it
//! reads ([`read_index`]), as the recorded reads show. Blocking queries,
//! `filter` and pagination are not served yet; their parameters are
//! ignored.

use axum::extract::{Path, State};
use axum::response::Response;
use ronin_scheduler::diff::job_diff_within;
use ronin_server::dispatch::snappy_decode;
use ronin_state::{Snapshot, Table};
use ronin_structs::go::Bytes;
use std::sync::Arc;

use ronin_structs::{Allocation, Deployment, Evaluation, Job, JobListStub};
use serde::Deserialize;

use crate::Api;
use crate::allocs::Stubs;
use crate::blocking::{BlockingQuery, blocking, blocking_list, blocking_object};
use crate::jobs::NAMESPACE_ANY;
use crate::listing::{Key, ListQuery, json_list, list_stubs};
use crate::query::{Diffs, Meta, Query, go_bool_param};
use crate::response::{ApiError, default_namespace, json_read, json_text, namespace};

/// The query parameters of the jobs reads.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ReadQuery {
    /// The namespace; `default` when not given, `*` for every namespace.
    #[serde(default = "default_namespace", deserialize_with = "namespace")]
    pub namespace: String,
    /// Only jobs whose ID starts with this.
    #[serde(default)]
    pub prefix: String,
    /// Whether job stubs carry the job's `Meta`.
    #[serde(default, deserialize_with = "go_bool_param::<Meta, _>")]
    pub meta: bool,
    /// Whether to answer versions with their diffs.
    #[serde(default, deserialize_with = "go_bool_param::<Diffs, _>")]
    pub diffs: bool,
    /// The version every other one is diffed against.
    pub diff_version: Option<u64>,
}

/// The index of a read of `tables` (plan Q7): 0 while none of them was
/// ever written, as the reference answers (plan Q61, spec 04 BQ-2).
#[must_use]
pub fn read_index(state: &ronin_state::State, tables: &[Table]) -> u64 {
    state.max_index(tables)
}

/// `GET /v1/job/:job_id`: the job, at its own `ModifyIndex` (recorded
/// `system.json`, step `gcj-dead`: read after another job's later write,
/// it answers at its own). A missing job answers at the jobs table's
/// index. A dispatched child's `Payload` is shown decoded, `null` when
/// empty ([`decoded_payload`]).
///
/// # Errors
/// [`ApiError::NotFound`] when the namespace has no such job.
pub async fn job(
    State(api): State<Api>,
    Path(job_id): Path<String>,
    Query(q): Query<ReadQuery>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    let own = |state: &Snapshot| Some(state.job(&q.namespace, &job_id)?.modify_index);
    let l = ListQuery::default();
    blocking_object(&api, &b, &l, &[Table::Jobs], own, |state, _| {
        let index = read_index(state, &[Table::Jobs]);
        let job = state.job(&q.namespace, &job_id).ok_or(ApiError::NotFound {
            what: "job",
            index,
            known_leader: api.known_leader(),
        })?;
        let shown = decoded_payload(job.as_ref());
        json_read(
            &api,
            job.modify_index,
            shown.as_ref().unwrap_or(job.as_ref()),
        )
    })
    .await
}

/// `job` as `GET /v1/job/:id` shows it, when that differs from the stored
/// job: its stored payload, a snappy block, decoded, and `null` when that
/// is empty (recorded `backlog` `child-hello`, `child-none`; plan Q133).
/// The versions and the event stream show the stored block. A payload
/// that is no snappy block is shown as stored.
#[must_use]
pub fn decoded_payload(job: &Job) -> Option<Job> {
    let stored = job.payload.as_ref()?;
    let decoded = snappy_decode(&stored.0)?;
    Some(Job {
        payload: (!decoded.is_empty()).then_some(Bytes(decoded)),
        ..job.clone()
    })
}

/// 400: the diffs of a job's versions take more than a read
/// may have (provisional text, not in the reference).
pub const ERR_DIFFS_TOO_LARGE: &str = "the diffs of these job versions take more memory than one read may have; read the versions without diffs, or with a diff_version, which may take less";

/// The [`JobVersionsResponse`](ronin_structs::JobVersionsResponse) of
/// `versions`, with the diffs of these pairs, an old and a new version each. A
/// diff is made, written and freed before the next: one can take several times
/// its two jobs. Together with what is written it stays within the room that an
/// answer with diffs may take.
///
/// # Errors
/// [`ApiError::BadRequest`] ([`ERR_DIFFS_TOO_LARGE`]); as
/// [`Answers::json`](crate::answers::Answers::json).
fn versions_text(
    api: &Api,
    index: u64,
    versions: &[&Job],
    diffs: Option<&[(&Job, &Job)]>,
) -> Result<Response, ApiError> {
    let too_large = || ApiError::BadRequest(ERR_DIFFS_TOO_LARGE.to_owned());
    let most = diffs.map_or(usize::MAX, |_| api.answers.diffs());
    let known_leader = api.known_leader();
    let mut text = api.answers.text()?;
    text.raw(br#"{"Diffs":"#)?;
    if let Some(diffs) = diffs {
        let mut lead = b"[";
        for (old, new) in diffs {
            text.raw(lead)?;
            lead = b",";
            let room = most.saturating_sub(text.len());
            text.json(&job_diff_within(Some(old), new, None, room).ok_or_else(too_large)?)?;
        }
        text.raw(if diffs.is_empty() { b"[]" } else { b"]" })?;
    } else {
        text.raw(b"null")?;
    }
    let rest = format!(
        r#","Index":{index},"KnownLeader":{known_leader},"LastContact":0,"NextToken":"","Versions":"#
    );
    text.raw(rest.as_bytes())?;
    let mut lead = b"[";
    for version in versions {
        text.raw(lead)?;
        lead = b",";
        text.json(version)?;
        if text.len() > most {
            return Err(too_large());
        }
    }
    text.raw(b"]}")?;
    Ok(json_text(index, known_leader, text.done()))
}

/// `GET /v1/job/:job_id/versions`: the stored versions, newest first, and
/// with `diffs` how each differs (plan Q10), at the newest version's
/// `ModifyIndex`.
///
/// # Errors
/// [`ApiError::NotFound`] when no version is stored; [`ApiError::Busy`] with
/// `diffs` and without a turn ([`plan_turn`](crate::jobs::plan_turn));
/// [`ApiError::BadRequest`] ([`ERR_DIFFS_TOO_LARGE`]).
pub async fn versions(
    State(api): State<Api>,
    Path(job_id): Path<String>,
    Query(q): Query<ReadQuery>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    let l = ListQuery {
        diffs: q.diffs,
        ..ListQuery::default()
    };
    // The index is the job's newest version's, not the table's (recorded
    // `snapshot.toml` `job-versions`, after a restore where the two differ;
    // plan H16).
    let own = |state: &Snapshot| {
        let versions = state.job_versions(&q.namespace, &job_id);
        versions.map(|v| v.modify_index).max()
    };
    blocking_object(&api, &b, &l, &[Table::JobVersion], own, |state, _| {
        let index = own(state).unwrap_or_else(|| read_index(state, &[Table::JobVersion]));
        let mut versions: Vec<&Job> = state
            .job_versions(&q.namespace, &job_id)
            .map(AsRef::as_ref)
            .collect();
        if versions.is_empty() {
            return Err(ApiError::NotFound {
                what: "job",
                index,
                known_leader: api.known_leader(),
            });
        }
        versions.reverse();
        let diffs: Option<Vec<(&Job, &Job)>> = q.diffs.then(|| match q.diff_version {
            Some(base) => {
                let base = versions.iter().find(|v| v.version == base);
                base.map(|base| {
                    let others = versions.iter().filter(|v| v.version != base.version);
                    others.map(|v| (*base, *v)).collect()
                })
                .unwrap_or_default()
            }
            None => versions
                .iter()
                .zip(versions.iter().skip(1))
                .map(|(new, old)| (*old, *new))
                .collect(),
        });
        versions_text(&api, index, &versions, diffs.as_deref())
    })
    .await
}

/// 400: a submission read whose `version` is missing, not a number or
/// negative (recorded `system.toml`).
pub const ERR_SUBMISSION_VERSION: &str = "Unable to parse job submission version parameter";
/// What a missing submission is called in its 404 (`job source not found`,
/// recorded `system.toml`).
pub const WHAT_JOB_SOURCE: &str = "job source";

/// The query of a submission read.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct SubmissionQuery {
    /// The job version, in decimal digits.
    pub version: Option<String>,
}

/// `GET /v1/job/:job_id/submission?version=n`: the source submitted for
/// the job's version `n` (plan Q124), at its `JobModifyIndex`.
///
/// # Errors
/// [`ApiError::BadRequest`] for a `version` that is not a version;
/// [`ApiError::NotFound`] at index 0 when that version has no source
/// (recorded).
pub async fn submission(
    State(api): State<Api>,
    Path(job_id): Path<String>,
    Query(q): Query<ReadQuery>,
    Query(v): Query<SubmissionQuery>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    // Decimal digits only (`u64::from_str` would take a leading `+`).
    let version: u64 = v
        .version
        .as_deref()
        .filter(|v| !v.starts_with('+'))
        .and_then(|v| v.parse().ok())
        .ok_or_else(|| ApiError::BadRequest(ERR_SUBMISSION_VERSION.to_owned()))?;
    blocking(&api, &b, &[Table::JobSubmission], |state| {
        let found =
            state
                .job_submission(&q.namespace, &job_id, version)
                .ok_or(ApiError::NotFound {
                    what: WHAT_JOB_SOURCE,
                    index: 0,
                    known_leader: api.known_leader(),
                })?;
        json_read(&api, found.job_modify_index, found.as_ref())
    })
    .await
}

/// `GET /v1/job/:job_id/summary`: the stored job summary, at its own
/// `ModifyIndex` (recorded `backlog` `da-summary`, plan Q130); a missing
/// one at the summaries table's index.
///
/// # Errors
/// [`ApiError::NotFound`] when none is stored (plan Q9).
pub async fn summary(
    State(api): State<Api>,
    Path(job_id): Path<String>,
    Query(q): Query<ReadQuery>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking(&api, &b, &[Table::JobSummary], |state| {
        let index = read_index(state, &[Table::JobSummary]);
        let summary = state
            .job_summary(&q.namespace, &job_id)
            .ok_or(ApiError::NotFound {
                what: "job",
                index,
                known_leader: api.known_leader(),
            })?;
        json_read(&api, summary.modify_index, summary.as_ref())
    })
    .await
}

/// The list stub of `job`, with its summary in `state` and, with `meta`,
/// its `Meta`.
#[must_use]
pub fn job_stub(state: &ronin_state::State, job: &Job, meta: bool) -> JobListStub {
    let summary = state.job_summary(&job.namespace, &job.id);
    JobListStub {
        create_index: job.create_index,
        datacenters: job.datacenters.clone(),
        id: job.id.clone(),
        job_modify_index: job.job_modify_index,
        job_summary: summary.map(|s| Box::new(s.as_ref().clone())),
        meta: if meta { job.meta.clone() } else { None },
        modify_index: job.modify_index,
        multiregion: job.multiregion.clone(),
        name: job.name.clone(),
        namespace: job.namespace.clone(),
        node_pool: job.node_pool.clone(),
        parameterized_job: job.parameterized_job.is_some() && !job.dispatched,
        parent_id: job.parent_id.clone(),
        periodic: job.periodic.is_some(),
        priority: job.priority,
        status: job.status.clone(),
        status_description: job.status_description.clone(),
        stop: job.stop,
        submit_time: job.submit_time,
        r#type: job.r#type.clone(),
    }
}

/// `GET /v1/jobs`: the jobs of the namespace (every namespace with `*`)
/// whose ID starts with `prefix`, as stubs, by namespace then ID. Their
/// position key (plan Q35) is the ID, `<namespace>.<id>` across
/// namespaces.
///
/// # Errors
/// [`ApiError::BadRequest`] for a bad `filter` (plan Q33).
pub async fn list(
    State(api): State<Api>,
    Query(q): Query<ReadQuery>,
    Query(l): Query<ListQuery>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    let tables = [Table::Jobs, Table::JobSummary];
    blocking_list(&api, &b, &l, &tables, |state, l| {
        let index = read_index(state, &tables);
        let any = q.namespace == NAMESPACE_ANY;
        let jobs: Vec<&Arc<Job>> = if any {
            state
                .jobs()
                .filter(|j| j.id.starts_with(&q.prefix))
                .collect()
        } else {
            state.jobs_by_prefix(&q.namespace, &q.prefix).collect()
        };
        let jobs: Vec<(Key, &Job)> = jobs
            .into_iter()
            .map(|j| {
                let key = Key::Text(if any {
                    vec![j.namespace.clone(), j.id.clone()]
                } else {
                    vec![j.id.clone()]
                });
                (key, j.as_ref())
            })
            .collect();
        let page = list_stubs(jobs, l, |j| job_stub(state, j, q.meta))?;
        json_list(index, api.known_leader(), page)
    })
    .await
}

/// `GET /v1/job/:job_id/evaluations`: the job's evaluations.
///
/// # Errors
/// [`ApiError::BadRequest`] for a malformed `index` or `wait` (plan Q36).
pub async fn evaluations(
    State(api): State<Api>,
    Path(job_id): Path<String>,
    Query(q): Query<ReadQuery>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking(&api, &b, &[Table::Evals], |state| {
        let index = read_index(state, &[Table::Evals]);
        let evals: Vec<&Evaluation> = state
            .evals_by_job(&q.namespace, &job_id)
            .map(AsRef::as_ref)
            .collect();
        json_read(&api, index, &evals)
    })
    .await
}

/// `GET /v1/job/:job_id/allocations`: the allocations of the current job,
/// as stubs without their resources and with the allocation's own node
/// name, as recorded. `all` is taken with any value and changes nothing
/// (recorded `backlog-client` `pa-all-*`, plan Q131).
///
/// # Errors
/// [`ApiError::BadRequest`] for a malformed `index` or `wait` (plan Q36).
pub async fn allocations(
    State(api): State<Api>,
    Path(job_id): Path<String>,
    Query(q): Query<ReadQuery>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking(&api, &b, &[Table::Allocs], |state| {
        let index = read_index(state, &[Table::Allocs]);
        let current = state.job(&q.namespace, &job_id).map(|j| j.create_index);
        let allocs: Vec<&Allocation> = state
            .allocs_by_job(&q.namespace, &job_id)
            // Only allocations of the current job: none when the job is gone.
            .filter(|a| current.is_some_and(|c| a.job.as_ref().map(|j| j.create_index) == Some(c)))
            .map(AsRef::as_ref)
            .collect();
        json_read(&api, index, &Stubs(allocs))
    })
    .await
}

/// `GET /v1/job/:job_id/deployment`: the job's newest deployment, or
/// `null` (plan Q9), at the deployments table's index, not the
/// deployment's own (recorded `backlog` `da-deployment`, plan Q130).
///
/// # Errors
/// [`ApiError::NotFound`] when the namespace has no such job.
pub async fn deployment(
    State(api): State<Api>,
    Path(job_id): Path<String>,
    Query(q): Query<ReadQuery>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking(&api, &b, &[Table::Deployment], |state| {
        let index = read_index(state, &[Table::Deployment]);
        if state.job(&q.namespace, &job_id).is_none() {
            return Err(ApiError::NotFound {
                what: "job",
                index,
                known_leader: api.known_leader(),
            });
        }
        let newest: Option<&Deployment> = state
            .deployments_by_job(&q.namespace, &job_id)
            .map(AsRef::as_ref)
            .max_by_key(|d| d.create_index);
        json_read(&api, index, &newest)
    })
    .await
}
