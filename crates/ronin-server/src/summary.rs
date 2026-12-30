//! Job summaries and job status, kept on every commit (STS-2; jobs HTTP
//! API plan Q29, Q119, which revises Q30).
//!
//! **Provisional** (no protocol doc describes them; the recordings show
//! one job with one running allocation, and `events.json` a job that
//! cannot be placed):
//!
//! - a group's allocations are counted by client status: `pending` as
//!   `Starting`, then `Running`, `Complete`, `Failed`, `Lost`, `Unknown`;
//!   `Queued` is the group's `QueuedAllocations` in the job's newest
//!   evaluation that has any: a blocked or pending one has none and
//!   leaves the count of the run before it (recorded `system.json`, step
//!   `gcj-queued`: `Queued: 1` once the blocked evaluation is written).
//!   `Children` counts the jobs whose parent this is, by status, and is
//!   always present (zeros), as recorded, until a
//!   [`reconcile`] writes it as `null` for a job that is no parent (plan
//!   Q127);
//! - a job that is not stopped is `running` when it is a periodic or
//!   parameterized parent, has a non-terminal allocation or has an
//!   active (non-terminal) deployment (`events.json`, index 5: a blocked
//!   job whose deployment runs); `pending` while an evaluation is pending
//!   or blocked or nothing ran yet; `dead` once all its allocations are
//!   terminal, and still `dead` (or, from `running`, now `dead`) once they
//!   are collected; `dead` too without allocations once it had a
//!   deployment and nothing waits (ronin's reading of the recorded
//!   `backlog` `fd-dead`, a failed deployment's job; provisional, plan
//!   Q137);
//! - a stopped job keeps its status while a `job-deregister` evaluation
//!   of it is pending, and is `dead` after (`events.json`, indexes 28 and
//!   30), also when that evaluation fails; a stopped system job (not
//!   sysbatch) is `dead` at once, also with live allocations (recorded
//!   `backlog` `jobs`, and a 2.0.7 probe, `docs/protocol/http-api.md`;
//!   plan Q137);
//! - the status is recomputed with the summary: on a write that touches
//!   the job, its evaluations or its allocations, or that ends one of its
//!   deployments (provisional), not on a deployment's other writes (the
//!   plan that creates the deployment at index 4 leaves the job
//!   `pending`; the completion at 5 makes it `running`). The job's
//!   current version carries its status.

use std::sync::Arc;

use indexmap::IndexMap;
use ronin_scheduler::alloc::CLIENT_TERMINAL;
use ronin_state::{State, Table, Txn};
use ronin_structs::{Job, JobChildrenSummary, JobSummary, TaskGroupSummary};

use crate::deployments::TERMINAL as DEPLOYMENT_TERMINAL;
use crate::eval_writes::TRIGGER_JOB_DEREGISTER;
use crate::leader::{EVAL_BLOCKED, EVAL_PENDING};

/// The system job type, whose stop does not wait (plan Q137).
const JOB_SYSTEM: &str = "system";

/// Job status: waiting to run.
pub const JOB_PENDING: &str = "pending";
/// Job status: running.
pub const JOB_RUNNING: &str = "running";
/// Job status: done or stopped.
pub const JOB_DEAD: &str = "dead";

/// The summary of `job` in `state`, as written at `index`.
#[must_use]
pub fn job_summary(state: &State, job: &Job, index: u64) -> JobSummary {
    let mut groups: IndexMap<String, TaskGroupSummary> = job
        .task_groups
        .iter()
        .flatten()
        .map(|g| (g.name.clone(), TaskGroupSummary::default()))
        .collect();
    for a in state.allocs_by_job(&job.namespace, &job.id) {
        let Some(g) = groups.get_mut(&a.task_group) else {
            continue;
        };
        match a.client_status.as_str() {
            "pending" => g.starting += 1,
            "running" => g.running += 1,
            "complete" => g.complete += 1,
            "failed" => g.failed += 1,
            "lost" => g.lost += 1,
            "unknown" => g.unknown += 1,
            _ => {}
        }
    }
    let newest = state
        .evals_by_job(&job.namespace, &job.id)
        .filter_map(|e| {
            e.queued_allocations
                .as_ref()
                .filter(|q| !q.is_empty())
                .map(|q| (e.create_index, q))
        })
        .max_by_key(|(create_index, _)| *create_index);
    for (name, queued) in newest.into_iter().flat_map(|(_, q)| q) {
        if let Some(g) = groups.get_mut(name) {
            g.queued = *queued;
        }
    }
    let mut children = JobChildrenSummary::default();
    for child in state.children(&job.namespace, &job.id) {
        match child.status.as_str() {
            JOB_RUNNING => children.running += 1,
            JOB_DEAD => children.dead += 1,
            _ => children.pending += 1,
        }
    }
    let create_index = state
        .job_summary(&job.namespace, &job.id)
        .map_or(index, |s| s.create_index);
    JobSummary {
        job_id: job.id.clone(),
        namespace: job.namespace.clone(),
        summary: Some(groups),
        children: Some(Box::new(children)),
        create_index,
        modify_index: index,
    }
}

/// Whether `job` is a periodic or parameterized parent (evaluated through
/// its children).
#[must_use]
pub fn is_parent(job: &Job) -> bool {
    job.periodic.is_some() || (job.parameterized_job.is_some() && !job.dispatched)
}

/// The status of `job` in `state` (module docs).
#[must_use]
pub fn job_status(state: &State, job: &Job) -> &'static str {
    status_of(state, job, false)
}

/// The status of `job` in `state` as if it had run: with nothing live or
/// waiting it is `dead`, not `pending`. A job whose evaluations were
/// deleted by ID gets this status (observed on the 2.0.7 reference,
/// 2026-12-19 — `docs/protocol/http-api.md` (`DELETE /v1/evaluations`): a
/// pending service job without allocations went `dead` when its only
/// evaluation was deleted; jobs HTTP API plan Q128).
#[must_use]
pub fn status_after_eval_delete(state: &State, job: &Job) -> &'static str {
    status_of(state, job, true)
}

/// [`job_status`], with `ran` saying the job counts as having run.
fn status_of(state: &State, job: &Job, ran: bool) -> &'static str {
    // A stopped system job waits neither for its evaluation nor for its
    // allocations (recorded `backlog` `jobs`: `sy` dead at its stop's
    // index; a 2.0.7 probe with a running allocation, plan Q137).
    if job.stop && job.r#type == JOB_SYSTEM {
        return JOB_DEAD;
    }
    if job.stop {
        let stopping = state
            .evals_by_job(&job.namespace, &job.id)
            .any(|e| e.status == EVAL_PENDING && e.triggered_by == TRIGGER_JOB_DEREGISTER);
        return match job.status.as_str() {
            JOB_PENDING if stopping => JOB_PENDING,
            JOB_RUNNING if stopping => JOB_RUNNING,
            _ => JOB_DEAD,
        };
    }
    if is_parent(job) {
        return JOB_RUNNING;
    }
    let mut allocs = state.allocs_by_job(&job.namespace, &job.id).peekable();
    let had_allocs = allocs.peek().is_some();
    let deploying = || {
        state
            .deployments_by_job(&job.namespace, &job.id)
            .any(|d| !DEPLOYMENT_TERMINAL.contains(&d.status.as_str()))
    };
    if allocs.any(|a| !CLIENT_TERMINAL.contains(&a.client_status.as_str())) || deploying() {
        return JOB_RUNNING;
    }
    let waiting = state
        .evals_by_job(&job.namespace, &job.id)
        .any(|e| e.status == EVAL_PENDING || e.status == EVAL_BLOCKED);
    // Without allocations, a job that ran (its allocations collected, or
    // any deployment of it: ronin's reading of `backlog` `fd-dead`,
    // provisional, plan Q137) stays dead; one that never ran is pending.
    let ran = ran
        || had_allocs
        || job.status == JOB_RUNNING
        || job.status == JOB_DEAD
        || state
            .deployments_by_job(&job.namespace, &job.id)
            .next()
            .is_some();
    if waiting || !ran {
        JOB_PENDING
    } else {
        JOB_DEAD
    }
}

/// Writes the summary of the job `namespace`/`id` if it changed, and its
/// status if that changed; returns the job when its status changed (it is
/// then reported). Nothing when the job is gone.
pub fn refresh(txn: &mut Txn<'_>, namespace: &str, id: &str) -> Option<Arc<Job>> {
    let job = txn.state().job(namespace, id)?.as_ref().clone();
    write_summary(txn, &job);
    let status = job_status(txn.state(), &job);
    (job.status != status).then(|| write_status(txn, job, status))
}

/// Writes the summary of the job `namespace`/`id` if it changed, and
/// nothing else: a parent's whose child an evaluation delete turned
/// `dead` (recorded `backlog` `pj-summary-after-delete`; jobs HTTP API
/// plan Q134). Nothing when the job is gone.
pub fn refresh_summary(txn: &mut Txn<'_>, namespace: &str, id: &str) {
    if let Some(job) = txn.state().job(namespace, id).cloned() {
        write_summary(txn, &job);
    }
}

/// Writes the summary of `job` at the write's index if it changed.
fn write_summary(txn: &mut Txn<'_>, job: &Job) {
    let index = txn.index();
    let summary = job_summary(txn.state(), job, index);
    let changed = txn
        .state()
        .job_summary(&job.namespace, &job.id)
        .is_none_or(|old| {
            JobSummary {
                modify_index: index,
                ..old.as_ref().clone()
            } != summary
        });
    if changed {
        txn.upsert_job_summary(summary);
    }
}

/// Writes `job` with `status` at the write's index, its current version
/// too (the recorded versions show it), and returns it.
pub(crate) fn write_status(txn: &mut Txn<'_>, job: Job, status: &str) -> Arc<Job> {
    let job = Arc::new(Job {
        status: status.to_owned(),
        modify_index: txn.index(),
        ..job
    });
    txn.upsert_job(Arc::clone(&job));
    if let Some(v) = txn
        .state()
        .job_version(&job.namespace, &job.id, job.version)
    {
        let v = Job {
            status: job.status.clone(),
            modify_index: job.modify_index,
            ..v.as_ref().clone()
        };
        txn.upsert_job_version(v);
    }
    job
}

/// Writes every job's summary as [`job_summary`] computes it at the write's
/// index, and moves the summary table's index even without jobs (jobs HTTP
/// API plan Q127, recorded `system.toml`). `Children` is `null` unless the
/// job is a periodic or parameterized parent (recorded for a plain job; a
/// parent's counts, provisional). The jobs are not written; the next
/// [`refresh`] of a job writes its usual summary again (provisional).
pub fn reconcile(txn: &mut Txn<'_>) {
    let index = txn.index();
    let jobs: Vec<Arc<Job>> = txn.state().jobs().cloned().collect();
    for job in jobs {
        let mut summary = job_summary(txn.state(), &job, index);
        if !is_parent(&job) {
            summary.children = None;
        }
        txn.upsert_job_summary(summary);
    }
    txn.touch_table(Table::JobSummary);
}
