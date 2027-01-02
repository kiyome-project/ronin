//! The snapshot routes (public API docs
//! <https://developer.hashicorp.com/nomad/api-docs/operator/snapshot>;
//! recorded scenario `snapshot.toml`, against a 2.0.7 server without
//! `-dev`; jobs HTTP API plan H16, Q99–Q101).
//!
//! `GET /v1/operator/snapshot` answers the archive of the committed state
//! as `application/x-gzip` with `Digest: sha-256=<base64>`, no index
//! headers; the blocking parameters are ignored. The dev agent
//! snapshots like a server without `-dev` (Q99).
//!
//! `PUT` and `POST` restore the archive in the body through the log
//! ([`ronin_server::log::Log::restore`]), streamed: the log reads it within
//! its limits, one restore at a time. They answer 200 with an empty body.
//!
//! On a server that does not lead (raft restore plan Q8, Q9; recorded:
//! `fixtures/api/probes/snapshot-followers.json`) a restore takes the archive
//! here, where a bad one is refused, and has the leader restore it
//! ([`Forwarder::restore`](crate::Forwarder::restore)). A save waits until this server's state has every
//! write acknowledged before it ([`Forwarder::index`](crate::Forwarder::index)), then saves that state;
//! with `stale` it saves what is there. Both wait for a leader first
//! ([`forward`](crate::forward)). A leader confirms its lead before it saves.
//!
//! A failure is 500 with the reference's text where it was recorded, else
//! ronin's own behind the same lead (Q101).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axum::body::Body;
use axum::extract::{RawQuery, State};
use axum::http::header::CONTENT_TYPE;
use axum::http::{HeaderValue, Method};
use axum::response::Response;
use base64::Engine as _;
use futures_util::StreamExt as _;
use ronin_fsm::ArchiveStateError;
use ronin_fsm::archive::{ArchiveError, Configuration, Server, SnapshotMeta};
use ronin_server::log::LogError;
use ronin_server::runtime::blocking;
use ronin_server::snapshot::RestoreError;
use sha2::Digest as _;
use tokio_util::io::{StreamReader, SyncIoBridge};

use crate::Api;
use crate::bounded::ERR_LEADERSHIP_LOST;
use crate::forward::{LEADER_POLL, stale_read};
use crate::job_routes::ERR_NO_LEADER;
use crate::response::ApiError;

/// The content type of a snapshot (recorded `save`).
pub const SNAPSHOT_TYPE: &str = "application/x-gzip";

/// The Raft index the configuration was written at: the dev agent's one
/// server is there from the start (plan Q100, provisional).
const CONFIGURATION_INDEX: u64 = 1;

/// Waits until this server's state has every write acknowledged before, as a majority
/// confirms.
///
/// # Errors
/// [`ApiError::Refused`] without a leader, or when this server stays behind it.
pub(crate) async fn caught_up(api: &Api) -> Result<(), ApiError> {
    if let Some(forwarder) = &api.forwarder {
        let index = tokio::time::timeout(CATCH_UP_WAIT, forwarder.index()).await;
        let index = index
            .unwrap_or_else(|_| Err(ERR_UNCONFIRMED.to_owned()))
            .map_err(ApiError::Refused)?;
        let caught_up = async {
            while api.log.reader().snapshot().index() < index {
                tokio::time::sleep(LEADER_POLL).await;
            }
        };
        let caught_up = tokio::time::timeout(CATCH_UP_WAIT, caught_up).await;
        caught_up.map_err(|_| ApiError::Refused(ERR_BEHIND.to_owned()))?;
    }
    Ok(())
}

/// `GET /v1/operator/snapshot` (module docs). A server builds one archive at a
/// time, since that takes the size of the state again; the next save waits.
///
/// # Errors
/// [`ApiError::Internal`] if the state cannot be encoded, [`ApiError::Refused`]
/// without a leader, or when this server stays behind it, [`ApiError::Busy`]
/// without room for the archive ([`crate::answers`]) or when the agent stops.
pub async fn save(State(api): State<Api>, RawQuery(query): RawQuery) -> Result<Response, ApiError> {
    if !stale_read(&Method::GET, query.as_deref()) {
        caught_up(&api).await?;
    }
    // A waiting save holds no state, and one whose client is gone gives its
    // turn back.
    let turn = api.answers.saves.acquire().await;
    let turn = turn.map_err(|_| ApiError::Busy(ERR_STOPPING))?;
    let state = api.log.reader().snapshot();
    let servers = api.cluster.servers();
    // Raft's current term; the leader row's only without Raft's numbers.
    let term = match api.cluster.raft_stats().await {
        Some(raft) => raft.term,
        None => servers.iter().find(|s| s.leader).map_or(1, |s| s.term),
    }
    .max(1);
    let configuration = Configuration {
        servers: servers
            .iter()
            .map(|s| Server {
                suffrage: 0,
                id: s.id.clone(),
                address: s.address.clone(),
            })
            .collect(),
    };
    let now = api.clock.now();
    let millis = u64::try_from(now.as_millisecond()).unwrap_or_default();
    let seconds = u64::try_from(now.as_second()).unwrap_or_default();
    let meta = SnapshotMeta::new(
        term,
        state.index(),
        millis,
        configuration,
        CONFIGURATION_INDEX,
    );
    // Raft needs a thread to send its heartbeats meanwhile.
    let (archive, digest) = blocking(|| {
        let archive = ronin_server::snapshot::save(&state, &meta, seconds)?;
        let digest = sha2::Sha256::digest(&archive);
        Ok::<_, ArchiveStateError>((archive, digest))
    })
    .map_err(|_| ApiError::Internal)?;
    drop(state);
    // Charged before the next save begins.
    let archive = api.answers.hold(archive)?;
    drop(turn);
    let digest = base64::engine::general_purpose::STANDARD.encode(digest);
    let digest = format!("sha-256={digest}");
    let mut response = archive.into_response();
    let headers = response.headers_mut();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static(SNAPSHOT_TYPE));
    // Base64 is always a valid header value.
    headers.insert(
        "digest",
        HeaderValue::from_str(&digest).unwrap_or(HeaderValue::from_static("sha-256=")),
    );
    Ok(response)
}

/// How long a save waits for the leader's index, and then until this server's
/// state is there (raft restore plan Q9, provisional): longer than a server
/// takes to install a large restored state.
pub const CATCH_UP_WAIT: Duration = Duration::from_secs(30);

/// 500: no index within [`CATCH_UP_WAIT`] (provisional). The leader, maybe this
/// server, is silent or still applies a large restore.
pub const ERR_UNCONFIRMED: &str = "the leader did not confirm its state within 30 s";

/// 503: the agent stops, and does not build the archives that wait for their
/// turn first (provisional).
pub const ERR_STOPPING: &str = "this agent is stopping; save through another server";

/// 500: this server's state did not get there in time (provisional).
pub const ERR_BEHIND: &str = "this server is too far behind its leader; save through another \
                              server, or this server's own state with ?stale";

/// The lead of every restore error (recorded `restore-*`).
pub const ERR_RESTORE: &str = "failed to restore from snapshot";

/// The text of a failed restore, as the reference words it where recorded
/// (`restore-*` steps; plan Q101); `empty` is whether the body was.
#[must_use]
pub fn restore_error(e: &RestoreError, empty: bool) -> String {
    const DECOMPRESS: &str = "failed to decompress snapshot";
    const READ: &str = "failed to read snapshot file";
    const INTEGRITY: &str = "failed checking integrity of snapshot";
    let reason = match e {
        // As for a write (raft restore plan Q7).
        RestoreError::MajorityLost => return ERR_LEADERSHIP_LOST.to_owned(),
        RestoreError::Log(LogError::NotLeader(_)) => return ERR_NO_LEADER.to_owned(),
        RestoreError::Archive(ArchiveStateError::Archive(a)) => match a {
            ArchiveError::Gzip(_) if empty => format!("{DECOMPRESS}: EOF"),
            ArchiveError::Gzip(io) if io.kind() == std::io::ErrorKind::UnexpectedEof => {
                format!("{DECOMPRESS}: unexpected EOF")
            }
            ArchiveError::Gzip(_) => format!("{DECOMPRESS}: gzip: invalid header"),
            ArchiveError::Tar(_) => format!("{READ}: failed reading snapshot: unexpected EOF"),
            ArchiveError::Checksum(name) => {
                format!("{READ}: {INTEGRITY}: hash check failed for \"{name}\"")
            }
            // The recorded text names the first file the sums would list.
            ArchiveError::Missing("SHA256SUMS") => {
                format!("{READ}: {INTEGRITY}: file missing for \"meta.json\"")
            }
            other => other.to_string(),
        },
        other => other.to_string(),
    };
    format!("{ERR_RESTORE}: {reason}")
}

/// `PUT`/`POST /v1/operator/snapshot` (module docs).
///
/// # Errors
/// [`ApiError::Refused`] (500) with the restore's error text.
pub async fn restore(State(api): State<Api>, body: Body) -> Result<Response, ApiError> {
    let read = Arc::new(AtomicBool::new(false));
    let chunks = body.into_data_stream().map({
        let read = Arc::clone(&read);
        move |chunk| {
            // A body cut off midway reads as a cut archive.
            let chunk =
                chunk.map_err(|e| std::io::Error::new(std::io::ErrorKind::UnexpectedEof, e))?;
            read.fetch_or(!chunk.is_empty(), Ordering::Relaxed);
            Ok::<_, std::io::Error>(chunk)
        }
    });
    let archive = Box::new(SyncIoBridge::new(StreamReader::new(chunks)));
    let why = move |e| restore_error(&e, !read.load(Ordering::Relaxed));
    let leading_elsewhere = api.forwarder.filter(|f| f.leader().is_some());
    let restored = if let Some(forwarder) = leading_elsewhere {
        // In a task of its own: a client that goes away after its upload stops
        // nothing, as on the leader.
        let restored = tokio::spawn(async move {
            let archive = api.log.hold(archive).await.map_err(why)?;
            forwarder.restore(archive).await
        });
        restored.await.map_err(|_| ApiError::Internal)?
    } else {
        api.log.restore(archive).await.map_err(why)
    };
    restored.map_err(ApiError::Refused)?;
    Ok(Response::new(Body::empty()))
}
