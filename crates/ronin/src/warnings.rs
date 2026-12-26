//! The warnings of the Raft library on the agent's stderr, one line each:
//! `raft: <message> <field>=<value>…` (raft restore plan, Task 5).
//!
//! openraft reports through `tracing`. Its fields name servers, votes, log IDs
//! and errors, never an entry's or a snapshot's content.

use std::collections::HashMap;
use std::fmt::{Debug, Write as _};
use std::io::Write as _;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use tracing::field::{Field, Visit};
use tracing::level_filters::LevelFilter;
use tracing::{Event, Level, Metadata, Subscriber, span};

/// How long a line is not shown again (provisional): openraft repeats those
/// about a server that is down twice a second.
const REPEAT: Duration = Duration::from_mins(1);

/// Parts of the lines of openraft 0.9 that mean nothing to an operator, unless
/// they say [`PANICKED`].
const LEFT_OUT: [&str; 15] = [
    // After every election: the answer of a voter that was not needed any more.
    "A message will be ignored because vote changed: ",
    // After every change of the members: an answer from before it.
    "membership_log_id changed: ",
    // After every change of the leader: the old one hears of the new one.
    " error=seen a higher vote: ",
    // Nobody waited for the outcome of a write.
    "OneshotConsumer.tx.send: is_ok: false",
    // These follow `error replication to target=<server>`, with the same error
    // but without the server.
    "RPCError err=",
    "::backoff_drain_events backoff mode: ",
    "update progress error request_id=",
    "heartbeat error: ",
    // That line follows this one too, unless a change of the members ended the
    // transfer, which then starts again.
    "failed to send snapshot error=",
    "weak_tx is dropped, no response is sent to ReplicationCore",
    // Raft has ended: the agent is stopping, or stops for it and says why.
    " RaftCore; message: ",
    "core_call fatal error error=",
    "::recv_msg error=",
    // An agent that halted ends Raft first, and again with the rest.
    "Double call to Raft::shutdown()",
    // A change of the members that failed: who asked for it says so.
    " step error: ",
];

/// What openraft says of a Raft that ended with a panic.
const PANICKED: &str = "Panicked";

/// Shows the warnings from now on. Only the first call of a process counts.
pub(crate) fn show() {
    let _ = tracing::subscriber::set_global_default(Warnings::default());
}

/// Writes the Raft library's warnings to stderr.
#[derive(Default)]
struct Warnings {
    /// The lines of the last [`REPEAT`], and when each was shown.
    shown: Mutex<HashMap<String, Instant>>,
}

impl Warnings {
    /// Whether `line` is shown at `now`.
    fn shows(&self, line: &str, now: Instant) -> bool {
        let left_out = LEFT_OUT.iter().any(|part| line.contains(part));
        if left_out && !line.contains(PANICKED) {
            return false;
        }
        let mut shown = self.shown.lock().unwrap_or_else(PoisonError::into_inner);
        shown.retain(|_, at| now - *at < REPEAT);
        let new = !shown.contains_key(line);
        if new {
            shown.insert(line.to_owned(), now);
        }
        new
    }
}

impl Subscriber for Warnings {
    fn enabled(&self, of: &Metadata<'_>) -> bool {
        let raft = ["openraft", "kiyome_raft"];
        // `max_level_hint` alone holds nothing back while another subscriber
        // of the process takes more.
        *of.level() <= Level::WARN && raft.iter().any(|lib| of.target().starts_with(lib))
    }

    fn max_level_hint(&self) -> Option<LevelFilter> {
        Some(LevelFilter::WARN)
    }

    fn event(&self, event: &Event<'_>) {
        let mut line = Line("raft:".into());
        event.record(&mut line);
        // An error may have several lines.
        let line = line.0.split_whitespace().collect::<Vec<_>>().join(" ");
        if self.shows(&line, Instant::now()) {
            let _ = writeln!(std::io::stderr().lock(), "{line}");
        }
    }

    // A span shows nothing.
    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }
    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}
    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}
    fn enter(&self, _: &span::Id) {}
    fn exit(&self, _: &span::Id) {}
}

/// An event's message and its fields, in their order: the message is first.
struct Line(String);

impl Visit for Line {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        let _ = match field.name() {
            "message" => write!(self.0, " {value:?}"),
            name => write!(self.0, " {name}={value:?}"),
        };
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tracing::subscriber::NoSubscriber;
    use tracing::{Dispatch, event, event_enabled, field, warn_span};

    use super::*;

    // req: RFT-002 (raft restore Task 5: warnings and errors of the Raft
    // library, not those of the HTTP stack)
    #[test]
    fn only_warnings_of_raft_are_shown() {
        tracing::subscriber::with_default(Warnings::default(), || {
            assert!(event_enabled!(target: "openraft::core", Level::ERROR));
            assert!(event_enabled!(target: "kiyome_raft::network", Level::WARN));
            assert!(!event_enabled!(target: "openraft::core", Level::INFO));
            assert!(!event_enabled!(target: "h2::proto", Level::ERROR));
        });
    }

    // req: RFT-002 (raft restore, final review: also while another subscriber
    // of the process takes every level)
    #[test]
    fn another_subscriber_adds_no_lines() {
        let _other = Dispatch::new(NoSubscriber::default());
        tracing::subscriber::with_default(Warnings::default(), || {
            assert!(event_enabled!(target: "openraft::core", Level::WARN));
            assert!(!event_enabled!(target: "openraft::core", Level::INFO));
        });
    }

    // req: RFT-002 (raft restore Task 5: a warning within a span of the Raft
    // library is shown on one line, the span is not)
    #[test]
    fn only_the_warning_in_a_span_is_shown() {
        let warnings = Arc::new(Warnings::default());
        tracing::subscriber::with_default(warnings.clone(), || {
            let span = warn_span!(target: "openraft::core", "span", id = field::Empty);
            span.record("id", 1);
            span.follows_from(&span);
            span.in_scope(|| event!(target: "openraft::core", Level::WARN, node = 2, "a\nb"));
        });
        let shown = warnings.shown.lock().unwrap();
        assert_eq!(shown.keys().collect::<Vec<_>>(), ["raft: a b node=2"]);
    }

    // req: RFT-002 (raft restore Task 5: a line is shown at once, and again a
    // minute after it was last shown; every other line on its own)
    #[test]
    fn a_line_is_shown_once_a_minute() {
        let warnings = Warnings::default();
        let start = Instant::now();
        let shows = |line, ms| warnings.shows(line, start + Duration::from_millis(ms));
        assert!(shows("raft: a", 0));
        assert!(!shows("raft: a", 0));
        assert!(shows("raft: b", 30_000));
        assert!(!shows("raft: a", 59_999));
        assert!(shows("raft: a", 60_000));
        assert!(!shows("raft: b", 89_999));
        assert!(!shows("raft: a", 119_999));
        assert!(!shows("raft: heartbeat error: x, no update", 0));
        // Raft has ended, and why.
        assert!(!shows("raft: core_call fatal error error=Stopped", 0));
        assert!(shows("raft: core_call fatal error error=Panicked", 0));
    }
}
