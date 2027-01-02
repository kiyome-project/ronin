//! What the tests that run agents share.

#![allow(clippy::panic)] // test-only

use std::collections::hash_map::RandomState;
use std::fmt::Display;
use std::hash::BuildHasher as _;
use std::net::{Ipv4Addr, TcpListener, UdpSocket};
use std::time::Duration;

use ronin::agent::Ports;

/// Free ports for an agent that may come back at them. They lie below those
/// that the system hands out: while the agent is down, another test's socket
/// would get one of these and could keep it for longer than a restart tries.
/// No other test gets them before this process ends: its agent, of the same
/// name as one that crashed there, would answer for that one in gossip.
/// The tests of `ronin-server` take ports in the same way (`own_listener`).
#[allow(dead_code)] // not used by every binary that takes this module
pub fn own_ports() -> Ports {
    loop {
        let at = RandomState::new().hash_one(()) % 5_000;
        let pair = u16::try_from(at).unwrap_or_default();
        let bind = |port| unless_taken(TcpListener::bind((Ipv4Addr::LOCALHOST, port)));
        // Nothing dials this one: who holds it has the pair.
        let Some(held) = bind(20_000 + pair) else {
            continue;
        };
        let rpc = 10_000 + 2 * pair;
        let serf = rpc + 1;
        if bind(rpc).is_some()
            && bind(serf).is_some()
            && unless_taken(UdpSocket::bind((Ipv4Addr::LOCALHOST, serf))).is_some()
        {
            std::mem::forget(held);
            return Ports { http: 0, rpc, serf };
        }
    }
}

/// What was bound, or `None` if the port is taken: with any other error each further
/// try would fail too.
fn unless_taken<T>(bound: std::io::Result<T>) -> Option<T> {
    match bound {
        Ok(bound) => Some(bound),
        Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => None,
        Err(e) => panic!("{e}"),
    }
}

/// What `open` gives on a data directory this process had open before, on
/// the ports it had. It tries again for up to 10 s while one of two passing
/// errors holds it up; any other error fails at once:
/// - redb still has the log's file open. openraft's shutdown does not wait
///   for its replication tasks: while a peer is unreachable, one keeps the
///   file open a little longer.
/// - A port is taken, if it is not one of [`own_ports`]: once it is free,
///   another test's socket may get it.
pub async fn once_closed<T, E: Display, F>(mut open: impl FnMut() -> F) -> T
where
    F: Future<Output = Result<T, E>>,
{
    let until = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let why = match open().await {
            Ok(opened) => return opened,
            Err(e) => format!("{e:#}"),
        };
        let passing = ["Database already open", "Address already in use"];
        let passing = passing.iter().any(|p| why.contains(p));
        assert!(passing && tokio::time::Instant::now() < until, "{why}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
