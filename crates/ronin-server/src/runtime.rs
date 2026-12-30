//! Runs the [`Leader`] on tokio (spec 03 §3).
//!
//! A [`LeaderHandle`] shares one [`Leader`] between the tasks that use it:
//!
//! - the FSM hook reports commits with [`LeaderHandle::with`], after they
//!   are applied to the state store;
//! - scheduler workers wait for work with [`LeaderHandle::dequeue`], then
//!   ack or nack with [`Leader::ack`] and [`Leader::nack`] through
//!   [`LeaderHandle::with`];
//! - the Raft writer waits for writes with [`LeaderHandle::next_outbox`]
//!   and reports their commits with [`Leader::committed`];
//! - workers submit plans with [`LeaderHandle::submit_plan`] and
//!   evaluation writes with [`LeaderHandle::write_evals`], which return
//!   once committed, or fail with [`Refused`];
//! - [`run`] follows leadership changes and, while leading, runs the
//!   leader's timers.
//!
//! The leader sits behind a plain mutex that is never held across an
//! `.await`. Every change through [`LeaderHandle::with`] wakes the tasks
//! that wait on the leader, which then look again. Starting to lead holds the
//! mutex for long when many evaluations are pending (0.9 to 1.3 s for a
//! million). So a task that finds it taken gives its runtime thread away while
//! it waits ([`blocking`]): Raft needs one to send its heartbeats.

use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

use kiyome_core::{Clock, Sleep, Supervisor};
use ronin_state::StateReader;
use tokio::runtime::{Handle, RuntimeFlavor};
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::applier::{PlanResult, Ticket};
use crate::commit::Write;
use crate::eval_writes::EvalWrites;
use crate::leader::Refused;
use crate::plan_request::PlanRequest;
use crate::raft::log::stderr;
use crate::{Delivery, Leader, Outbox};

/// Runs `f`, which may block for long. On a runtime of several threads the
/// other tasks of this one go on meanwhile.
pub fn blocking<R>(f: impl FnOnce() -> R) -> R {
    let runtime = Handle::try_current().map(|h| h.runtime_flavor());
    if matches!(runtime, Ok(RuntimeFlavor::MultiThread)) {
        tokio::task::block_in_place(f)
    } else {
        f()
    }
}

/// A shared [`Leader`]. Cheap to clone. See the module docs.
#[derive(Debug, Clone)]
pub struct LeaderHandle {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    leader: Mutex<Leader>,
    clock: Arc<dyn Clock>,
    changed: Notify,
    /// Whether the majority is lost; unset without a Raft, where none can be.
    lost: OnceLock<Judge>,
    /// The majority was lost and is back, and the heartbeat timers have not
    /// started over yet.
    back: AtomicBool,
}

/// Says whether this server leads without its majority.
struct Judge(Box<dyn Fn() -> bool + Send + Sync>);

impl fmt::Debug for Judge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Judge")
    }
}

impl LeaderHandle {
    /// Shares `leader`, whose broker uses `clock`.
    #[must_use]
    pub fn new(leader: Leader, clock: Arc<dyn Clock>) -> Self {
        Self {
            inner: Arc::new(Inner {
                leader: Mutex::new(leader),
                clock,
                changed: Notify::new(),
                lost: OnceLock::new(),
                back: AtomicBool::new(false),
            }),
        }
    }

    /// Runs `f` on the leader, then wakes the tasks waiting on it.
    pub fn with<R>(&self, f: impl FnOnce(&mut Leader) -> R) -> R {
        let r = f(&mut self.lock());
        self.inner.changed.notify_waiters();
        r
    }

    /// Reads the leader without waking anyone.
    pub fn read<R>(&self, f: impl FnOnce(&Leader) -> R) -> R {
        f(&self.lock())
    }

    fn lock(&self) -> MutexGuard<'_, Leader> {
        let leader = &self.inner.leader;
        if let Ok(leader) = leader.try_lock() {
            return leader;
        }
        blocking(|| leader.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// Takes `lost`, which says whether the majority is lost. The first one
    /// stays.
    pub fn judge_majority(&self, lost: impl Fn() -> bool + Send + Sync + 'static) {
        let _ = self.inner.lost.set(Judge(Box::new(lost)));
    }

    /// The majority was lost and is back: heartbeats were refused meanwhile, so
    /// the timers start over. Call it before `lost` says so.
    pub fn majority_back(&self) {
        self.inner.back.store(true, Ordering::SeqCst);
        self.inner.changed.notify_waiters();
    }

    /// Whether the heartbeat timers mean nothing: the majority is lost, or was
    /// and they have not started over.
    pub(crate) fn deaf(&self) -> bool {
        let lost = self.inner.lost.get();
        self.inner.back.load(Ordering::SeqCst) || lost.is_some_and(|Judge(lost)| lost())
    }

    /// [`Leader::still_due`]; an expiry is not while the majority is lost.
    #[must_use]
    pub fn still_due(&self, write: Write) -> Option<Write> {
        let leader = self.lock();
        let expiry = matches!(write, Write::NodesExpired { .. });
        (!expiry || !self.deaf()).then(|| leader.still_due(write))?
    }

    /// Waits up to `timeout` for an evaluation of one of the `schedulers`
    /// types and delivers it. Returns `None` on timeout; while not leading,
    /// nothing is delivered.
    pub async fn dequeue(&self, schedulers: &[&str], timeout: Duration) -> Option<Delivery> {
        let clock = Arc::clone(&self.inner.clock);
        let deadline = clock.monotonic().saturating_add(timeout);
        loop {
            let notified = self.inner.changed.notified();
            tokio::pin!(notified);
            // Registered before looking, so no change is missed.
            notified.as_mut().enable();
            // Only a delivery wakes the others (the timer has a new nack
            // deadline). Waking on a miss would also fire this worker's own
            // registered wait, and it would spin without yielding.
            let delivery = self.lock().broker_mut().dequeue(schedulers);
            if delivery.is_some() {
                self.inner.changed.notify_waiters();
                return delivery;
            }
            let left = deadline.saturating_sub(clock.monotonic());
            if left.is_zero() {
                return None;
            }
            tokio::select! {
                () = notified => {}
                () = clock.sleep(left) => {}
            }
        }
    }

    /// Submits a worker's plan and waits for its result and commit index.
    ///
    /// # Errors
    /// [`Refused`]: not leading or no longer (`NotLeader`), the delivery is
    /// not current (`Stale`), or the plan was dropped (`Dropped`).
    pub async fn submit_plan(&self, plan: PlanRequest) -> Result<(PlanResult, u64), Refused> {
        let ticket = self.with(|l| l.submit_plan(plan))?;
        self.wait_for(ticket, Leader::plan_outcome).await
    }

    /// Sends evaluation writes for the delivery `token` and waits for their
    /// commit index.
    ///
    /// # Errors
    /// As [`Self::submit_plan`].
    pub async fn write_evals(&self, token: &str, writes: EvalWrites) -> Result<u64, Refused> {
        let ticket = self.with(|l| l.submit_evals(token, writes))?;
        self.wait_for(ticket, Leader::eval_outcome).await
    }

    /// Waits until `take` yields the outcome of `ticket`, or the ticket is
    /// dropped (leadership lost).
    async fn wait_for<T>(
        &self,
        ticket: Ticket,
        take: fn(&mut Leader, Ticket) -> Option<T>,
    ) -> Result<T, Refused> {
        loop {
            let notified = self.inner.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                // Taking an outcome changes nothing anyone waits for.
                let mut l = self.lock();
                if let Some(out) = take(&mut l, ticket) {
                    return Ok(out);
                }
                if !l.is_open(ticket) {
                    return Err(if l.is_leader() {
                        Refused::Dropped
                    } else {
                        Refused::NotLeader
                    });
                }
            }
            notified.await;
        }
    }

    /// Waits until the leader has Raft writes and takes them.
    pub async fn next_outbox(&self) -> Outbox {
        loop {
            let notified = self.inner.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let outbox = self.read_outbox();
            if !outbox.is_empty() {
                return outbox;
            }
            notified.await;
        }
    }

    /// [`LeaderHandle::next_outbox`] with the leader generation the writes
    /// were taken in ([`Leader::generation`]).
    pub async fn next_outbox_of_generation(&self) -> (Outbox, u64) {
        loop {
            let notified = self.inner.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let (outbox, generation) = self.lock().take_outbox_of_generation();
            if !outbox.is_empty() {
                return (outbox, generation);
            }
            notified.await;
        }
    }

    /// Takes the outbox without waking anyone: taking writes changes
    /// nothing a waiting task looks for.
    fn read_outbox(&self) -> Outbox {
        self.lock().take_outbox()
    }

    /// Runs the leader's timers ([`Leader::tick_with`] on the latest state
    /// in `reader`) and applies submitted plans ([`Leader::apply_plans`])
    /// until `term` is cancelled.
    async fn run_timers(self, reader: StateReader, term: CancellationToken) {
        let clock = Arc::clone(&self.inner.clock);
        loop {
            let notified = self.inner.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.inner.back.load(Ordering::SeqCst) {
                blocking(|| {
                    self.with(|l| {
                        l.watch_nodes(&reader.snapshot());
                        self.inner.back.store(false, Ordering::SeqCst);
                    });
                });
            }
            if self.read(Leader::plans_ready) {
                self.with(|l| l.apply_plans(&reader.snapshot()));
            }
            let sleep: Sleep = match self.read(Leader::next_deadline) {
                Some(due) => clock.sleep(due.saturating_sub(clock.monotonic())),
                None => Box::pin(std::future::pending()),
            };
            tokio::select! {
                () = term.cancelled() => return,
                // A change may have moved the next deadline.
                () = notified => {}
                () = sleep => {
                    // To launch large jobs takes long.
                    let notices = blocking(|| self.with(|l| {
                        if self.deaf() {
                            l.hold_heartbeats();
                        }
                        l.tick_with(&reader.snapshot());
                        l.take_notices()
                    }));
                    for line in notices {
                        stderr(&line);
                    }
                }
            }
        }
    }
}

/// The leadership signal: `Some(term)` while this server leads in Raft
/// term `term`, `None` otherwise. A term number rather than a flag, because
/// a watch only keeps the latest value: losing and regaining leadership
/// between two looks shows up as a new term, not as no change.
pub type Leadership = Option<u64>;

#[derive(Debug)]
struct Term {
    number: u64,
    token: CancellationToken,
    timers: JoinHandle<()>,
}

/// Follows `leadership` until `supervisor` shuts down or the signal's
/// sender is dropped.
///
/// On a new term, the leader is established from the latest state in
/// `reader` and the leader's timers start. Commits reported with an index
/// up to that state's are ignored (see [`Leader::eval_committed`]). When the
/// term ends, and on shutdown, the timers stop and the leader is revoked. If
/// the timer task dies during a term, the term starts over.
pub async fn run(
    handle: LeaderHandle,
    reader: StateReader,
    mut leadership: watch::Receiver<Leadership>,
    supervisor: Supervisor,
) {
    let stop = supervisor.token();
    let mut term: Option<Term> = None;
    loop {
        if stop.is_cancelled() {
            break;
        }
        let want = *leadership.borrow_and_update();
        if want != term.as_ref().map(|t| t.number) {
            if let Some(t) = term.take() {
                end_term(&handle, t).await;
            }
            if let Some(number) = want {
                blocking(|| handle.with(|l| l.establish(&reader.snapshot())));
                let token = stop.child_token();
                let timers =
                    supervisor.spawn(|_| handle.clone().run_timers(reader.clone(), token.clone()));
                term = Some(Term {
                    number,
                    token,
                    timers,
                });
            }
        }
        let timers_died = async {
            match term.as_mut() {
                Some(t) => drop((&mut t.timers).await),
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            changed = leadership.changed() => if changed.is_err() { break },
            () = stop.cancelled() => break,
            () = timers_died => {
                // Already finished: end the term without awaiting it again.
                if let Some(t) = term.take() {
                    t.token.cancel();
                    handle.with(Leader::revoke);
                }
            }
        }
    }
    if let Some(t) = term.take() {
        end_term(&handle, t).await;
    }
}

async fn end_term(handle: &LeaderHandle, t: Term) {
    t.token.cancel();
    // The timer task ends on cancellation; its result says nothing more.
    drop(t.timers.await);
    handle.with(Leader::revoke);
}
