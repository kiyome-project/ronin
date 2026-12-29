//! `job plan`: what the scheduler would do with a job, without writing
//! (SCH-006; scheduler plan Q32, Q33).
//!
//! The submitted job (canonicalized as registration would store it) is
//! scheduled as the next version of the stored job when it differs
//! ([`same_job`]: the fields the server sets itself are
//! not compared, and an unset, `null` or empty value is no change), as
//! the stored version when it does not, and as version 0 when there is
//! none.
//! The response carries the plan's `DesiredTGUpdates`, the failed
//! placements, the blocked evaluation that would wait to place them
//! (`CreatedEvals`; recorded `job-limits`, `cli-job-plan`) and the stored
//! job's `JobModifyIndex`, as its `Index` too, 0 without one; when asked, the
//! `Diff` of the stored and the submitted job with each group's planned
//! `Updates` ([`job_diff_within`], plan Q32, Q55–Q60).

use kiyome_core::{IdGen, Rng};
use ronin_scheduler::constraint::Matcher;
use ronin_scheduler::diff::{diff_steps, job_diff_within, same_job};
use ronin_scheduler::generic::Unsupported;
use ronin_state::State;
use ronin_structs::{Evaluation, Job, JobPlanResponse};

use crate::eval_writes::blocked_eval;
use crate::scheduler::run_scheduler;

/// Plans `job` against `state` for the servers of `region` at `now`; with
/// `diff`, the response carries the job diff, or none when that takes more than
/// so many bytes ([`job_diff_within`]). `ids` names the evaluations,
/// which are written nowhere.
///
/// # Errors
/// [`Unsupported`] when no scheduler runs the job's type, or the plan takes
/// more steps than an evaluation may.
pub fn plan_job(
    state: &State,
    job: &Job,
    diff: Option<usize>,
    region: &str,
    now: i64,
    rng: &dyn Rng,
    ids: &dyn IdGen,
) -> Result<JobPlanResponse, Unsupported> {
    let stored = state.job(&job.namespace, &job.id);
    let mut matcher = Matcher::default();
    // To compare them, here and for the diff; the run ends when that is too much.
    for j in stored.map(AsRef::as_ref).into_iter().chain([job]) {
        matcher.steps.charge(diff_steps(j));
    }
    let version = match stored {
        None => 0,
        Some(s) if same_job(s, job) => s.version,
        Some(s) => s.version + 1,
    };
    let planned = Job {
        version,
        ..job.clone()
    };
    let eval = Evaluation {
        id: ids.generate().to_string(),
        namespace: job.namespace.clone(),
        r#type: job.r#type.clone(),
        priority: job.priority,
        job_id: job.id.clone(),
        // One more than the stored job's (`cli-job-plan`: 12 for 11).
        job_modify_index: stored.map_or(0, |s| s.job_modify_index.saturating_add(1)),
        annotate_plan: true,
        ..Default::default()
    };
    let (plan, outcome) =
        run_scheduler(state, region, &eval, Some(&planned), now, rng, &mut matcher)?;
    drop(planned);
    // Recorded without a `SnapshotIndex`.
    let blocked = blocked_eval(&eval, &outcome, &ids.generate().to_string(), 0, now);
    let job_modify_index = stored.map_or(0, |s| s.job_modify_index);
    let diff = diff.and_then(|bytes| {
        let updates = plan
            .annotations
            .as_ref()
            .and_then(|a| a.desired_tg_updates.as_ref());
        job_diff_within(stored.map(AsRef::as_ref), job, updates, bytes).map(Box::new)
    });
    Ok(JobPlanResponse {
        diff,
        created_evals: blocked.map(|b| vec![b]),
        annotations: plan.annotations.map(Box::new),
        failed_tg_allocs: (!outcome.failed_tg_allocs.is_empty()).then(|| {
            outcome
                .failed_tg_allocs
                .into_iter()
                .map(|(g, m)| (g, Some(m)))
                .collect()
        }),
        index: job_modify_index,
        job_modify_index,
        ..JobPlanResponse::default()
    })
}
