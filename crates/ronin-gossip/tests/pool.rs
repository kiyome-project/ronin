//! The Nomad server Serf pool on loopback: tags, the server merge check, keys and leave
//! (WIRE-003, WIRE-006).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use kiyome_core::Env;
use kiyome_gossip::{
    Framing, MemberlistConfig, Pool, PoolConfig, SerfConfig, SerfTimings, Timings, TokioTransport,
    Vsn,
};
use ronin_gossip::{
    GossipConfig, GossipError, ServerPool, ServerTags, parse_key, raft_id, status_name,
};
use tokio_util::sync::CancellationToken;

const LOOPBACK: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);

fn tags(region: &str, id: &str) -> ServerTags {
    ServerTags {
        region: region.into(),
        dc: "dc1".into(),
        build: "2.0.7".into(),
        revision: Some("abc".into()),
        id: id.into(),
        rpc_addr: IpAddr::V4(Ipv4Addr::LOCALHOST),
        port: 4647,
        expect: 1,
        bootstrap: true,
        ronin: None,
        raft: false,
        group: None,
    }
}

fn config(node: &str, key: Option<Vec<u8>>) -> GossipConfig {
    GossipConfig {
        name: format!("{node}.global"),
        bind: LOOPBACK,
        advertise: None,
        tags: tags("global", &format!("id-{node}")),
        key,
    }
}

async fn start(node: &str, key: Option<Vec<u8>>) -> ServerPool {
    let (pool, _events) = ServerPool::start(
        config(node, key),
        Env::system().unwrap(),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    pool
}

/// Polls `done` every 10 ms for up to 5 s.
async fn within_5s(what: &str, mut done: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what} within 5 s"));
}

// req: WIRE-003, WIRE-008
#[test]
fn server_tags_round_trip() {
    for t in [
        tags("global", "id"),
        ServerTags {
            revision: None,
            bootstrap: false,
            ..tags("eu", "id")
        },
        ServerTags {
            ronin: Some(1),
            ..tags("global", "id")
        },
        ServerTags {
            ronin: Some(1),
            raft: true,
            ..tags("global", "id")
        },
    ] {
        let map = t.to_map();
        assert_eq!(ServerTags::parse(&map), Some(t.clone()));
        assert_eq!(map["role"], "nomad");
        assert_eq!((map["vsn"].as_str(), map["raft_vsn"].as_str()), ("1", "3"));
        for k in [
            "role", "region", "dc", "build", "id", "rpc_addr", "port", "vsn", "raft_vsn", "expect",
        ] {
            let mut m = map.clone();
            m.remove(k);
            assert_eq!(ServerTags::parse(&m), None, "without {k}");
        }
        for (k, v) in [
            ("port", "x"),
            ("expect", "x"),
            ("rpc_addr", "x"),
            ("role", "client"),
        ] {
            let mut m = map.clone();
            m.insert(k.into(), v.into());
            assert_eq!(ServerTags::parse(&m), None, "{k}={v}");
        }
    }
}

// req: WIRE-005 (only ronin servers carry the marker; a member without it, or
// with a value that is no number, is still a server)
#[test]
fn the_ronin_marker_tag() {
    let marked = ServerTags {
        ronin: Some(1),
        ..tags("global", "id")
    };
    assert_eq!(marked.to_map()["ronin"], "1");
    assert!(!tags("global", "id").to_map().contains_key("ronin"));
    let mut m = marked.to_map();
    m.insert("ronin".into(), "x".into());
    assert_eq!(ServerTags::parse(&m).unwrap().ronin, None);
    // `ronin_raft=1` once its Raft is initialized; written only then.
    assert!(!marked.to_map().contains_key("ronin_raft"));
    let raft = ServerTags {
        raft: true,
        ..marked
    };
    assert_eq!(raft.to_map()["ronin_raft"], "1");
    m.insert("ronin_raft".into(), "0".into());
    assert!(!ServerTags::parse(&m).unwrap().raft);
}

// req: WIRE-005, RFT-002 (a ronin server's Raft group travels as
// `ronin_group`; a member without the tag has no group)
#[test]
fn ronin_group_round_trips_in_the_tags() {
    let hex = "0123456789abcdef0123456789abcdef";
    let grouped = ServerTags {
        ronin: Some(1),
        raft: true,
        group: Some(hex.into()),
        ..tags("global", "id")
    };
    let map = grouped.to_map();
    assert_eq!(map["ronin_group"], hex);
    assert_eq!(ServerTags::parse(&map), Some(grouped));
    assert!(!tags("global", "id").to_map().contains_key("ronin_group"));
    assert_eq!(
        ServerTags::parse(&tags("global", "id").to_map())
            .unwrap()
            .group,
        None
    );
    // A value that is no group ID counts as absent.
    for bad in [
        "",
        "0123456789abcdef0123456789abcde",
        "0123456789abcdef0123456789abcdef0",
        "0123456789ABCDEF0123456789abcdef",
        "0123456789abcdef0123456789abcde\n",
        "00000000000000000000000000000000",
    ] {
        let mut m = map.clone();
        m.insert("ronin_group".into(), bad.into());
        assert_eq!(ServerTags::parse(&m).unwrap().group, None, "{bad:?}");
    }
}

// req: RFT-002 (a peer's Raft ID is its agent UUID's first 8 bytes,
// big-endian)
#[test]
fn raft_id_is_the_uuids_first_eight_bytes() {
    let id = uuid::Uuid::parse_str("01234567-89ab-cdef-fedc-ba9876543210").unwrap();
    assert_eq!(raft_id(&id), 0x0123_4567_89ab_cdef);
}

// req: WIRE-003
#[tokio::test]
async fn two_pools_join_and_see_each_others_tags() {
    let a = start("a", None).await;
    let b_cfg = GossipConfig {
        advertise: Some(LOOPBACK),
        ..config("b", None)
    };
    let (b, _events) = ServerPool::start(b_cfg, Env::system().unwrap(), CancellationToken::new())
        .await
        .unwrap();
    let n = b.join(&[a.local_addr().to_string()]).await.unwrap();
    assert_eq!(n, 1);
    within_5s("both list two servers", || {
        a.servers().len() == 2 && b.servers().len() == 2
    })
    .await;
    let (member, seen) = a
        .servers()
        .into_iter()
        .find(|(m, _)| m.name == "b.global")
        .unwrap();
    assert_eq!(seen, config("b", None).tags);
    assert_eq!(member.addr, b.local_addr());
    assert_eq!(status_name(&member.status), "alive");
    assert_eq!(member.vsn, Vsn([1, 5, 2, 2, 5, 4]));
    // New tags reach the peer.
    let raft = ServerTags {
        raft: true,
        ..config("b", None).tags
    };
    b.set_tags(&raft).await.unwrap();
    within_5s("a sees b's new tags", || {
        a.servers().iter().any(|(_, t)| *t == raft)
    })
    .await;
    a.shutdown().await;
    b.shutdown().await;
}

/// The LAN timings of unsu `docs/protocol/gossip.md` §9.1 and Serf's of §9.2, for the raw pool.
fn raw_timings() -> (Timings, SerfTimings) {
    let s = Duration::from_secs(1);
    let timings = Timings {
        gossip_interval: Duration::from_millis(200),
        gossip_nodes: 3,
        probe_interval: s,
        probe_timeout: Duration::from_millis(500),
        indirect_checks: 3,
        retransmit_mult: 4,
        suspicion_mult: 4,
        suspicion_max_mult: 6,
        awareness_max_mult: 8,
        tcp_timeout: 10 * s,
        push_pull_interval: 30 * s,
        gossip_to_the_dead: 30 * s,
        dead_node_reclaim: 30 * s,
        tcp_fallback_ping: true,
        handoff_queue_depth: 1024,
    };
    let serf = SerfTimings {
        broadcast_timeout: 5 * s,
        leave_propagate_delay: s,
        reap_interval: 15 * s,
        reconnect_interval: 30 * s,
        reconnect_timeout: 24 * 3600 * s,
        tombstone_timeout: 24 * 3600 * s,
        recent_intent_timeout: 300 * s,
        queue_check_interval: 30 * s,
        query_timeout_mult: 16,
    };
    (timings, serf)
}

/// A plain kiyome pool on loopback whose only tag is `role=client`.
async fn client_pool() -> (Pool<TokioTransport>, SocketAddr) {
    let (udp, listener, port) = loop {
        let udp = tokio::net::UdpSocket::bind(LOOPBACK).await.unwrap();
        let port = udp.local_addr().unwrap().port();
        if let Ok(l) = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await {
            break (udp, l, port);
        }
    };
    let addr = SocketAddr::new(LOOPBACK.ip(), port);
    let (timings, serf) = raw_timings();
    let ml = MemberlistConfig::new(
        "client.global".into(),
        addr,
        timings,
        Framing::new(),
        Vsn([1, 5, 2, 2, 5, 4]),
        Vec::new(),
    )
    .unwrap();
    let tags = BTreeMap::from([("role".to_owned(), "client".to_owned())]);
    let cfg = PoolConfig::new(ml, SerfConfig::new(tags, serf).unwrap());
    let (pool, _events) = Pool::start(
        TokioTransport,
        udp,
        listener,
        cfg,
        Env::system().unwrap(),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    (pool, addr)
}

// req: WIRE-003
#[tokio::test]
async fn a_non_server_is_refused() {
    let a = start("a", None).await;
    let (client, addr) = client_pool().await;
    // The joiner checks the members it merges; a listener replies before it merges, so only
    // the server's own join can fail (gossip.md §10.10).
    let err = a.join(&[addr.to_string()]).await.unwrap_err();
    assert!(
        err.to_string()
            .contains("member 'client.global' is not a server"),
        "{err}"
    );
    let servers = a.servers();
    assert_eq!(servers.len(), 1);
    assert_eq!(servers[0].0.name, "a.global");
    a.shutdown().await;
    client.shutdown().await;
}

// req: WIRE-003
#[tokio::test]
async fn a_gossiped_non_server_never_reaches_members() {
    let a = start("a", None).await;
    let b = start("b", None).await;
    b.join(&[a.local_addr().to_string()]).await.unwrap();
    let (client, _) = client_pool().await;
    // The client's own join may be refused by A's check; its `alive` still gossips on.
    let _ = client
        .join(&[a.local_addr().to_string(), b.local_addr().to_string()])
        .await;
    // Both ends know each other, so the `alive` has had every chance to arrive.
    tokio::time::sleep(Duration::from_secs(3)).await;
    within_5s("B lists A", || {
        b.members().iter().any(|m| m.name == "a.global")
    })
    .await;
    assert!(b.members().iter().all(|m| m.name != "client.global"));
    assert!(a.members().iter().all(|m| m.name != "client.global"));
    a.shutdown().await;
    b.shutdown().await;
    client.shutdown().await;
}

// req: WIRE-006
#[tokio::test]
async fn pools_with_different_keys_do_not_merge() {
    let a = start("a", Some(vec![1; 32])).await;
    let b = start("b", Some(vec![2; 32])).await;
    assert!(b.join(&[a.local_addr().to_string()]).await.is_err());
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(a.members().len(), 1);
    assert_eq!(b.members().len(), 1);
    a.shutdown().await;
    b.shutdown().await;
}

// req: WIRE-006
#[tokio::test]
async fn pools_with_the_same_key_merge() {
    let a = start("a", Some(vec![7; 16])).await;
    let b = start("b", Some(vec![7; 16])).await;
    assert_eq!(b.join(&[a.local_addr().to_string()]).await.unwrap(), 1);
    within_5s("both list two servers", || {
        a.servers().len() == 2 && b.servers().len() == 2
    })
    .await;
    a.shutdown().await;
    b.shutdown().await;
}

// req: WIRE-003
#[tokio::test]
async fn a_leaving_member_shows_left() {
    let a = start("a", None).await;
    let b = start("b", None).await;
    b.join(&[a.local_addr().to_string()]).await.unwrap();
    within_5s("a lists b", || a.servers().len() == 2).await;
    b.leave().await.unwrap();
    within_5s("a reports b left", || {
        a.members()
            .iter()
            .any(|m| m.name == "b.global" && status_name(&m.status) == "left")
    })
    .await;
    a.force_leave("b.global", true).await.unwrap();
    within_5s("a prunes b", || a.members().len() == 1).await;
    a.shutdown().await;
    b.shutdown().await;
}

// req: WIRE-003
#[tokio::test]
async fn a_taken_port_fails_the_start_naming_it() {
    let taken = tokio::net::TcpListener::bind(LOOPBACK).await.unwrap();
    let addr = taken.local_addr().unwrap();
    let cfg = GossipConfig {
        bind: addr,
        ..config("a", None)
    };
    let err = ServerPool::start(cfg, Env::system().unwrap(), CancellationToken::new())
        .await
        .unwrap_err();
    assert!(
        matches!(err, GossipError::Bind { addr: a, .. } if a == addr),
        "{err:?}"
    );
    assert!(
        err.to_string().starts_with(&format!("binding {addr}: ")),
        "{err}"
    );
}

// req: WIRE-003 (peers drop a member that advertises the unspecified address; the check
// comes before any bind, so nothing binds the wildcard)
#[tokio::test]
async fn an_unspecified_advertise_address_fails_the_start() {
    let v6 = SocketAddr::new(IpAddr::V6(std::net::Ipv6Addr::UNSPECIFIED), 0);
    for (bind, advertise, named) in [
        (
            SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0),
            None,
            "0.0.0.0",
        ),
        (LOOPBACK, Some(v6), "::"),
    ] {
        let cfg = GossipConfig {
            bind,
            advertise,
            ..config("a", None)
        };
        let err = ServerPool::start(cfg, Env::system().unwrap(), CancellationToken::new())
            .await
            .unwrap_err();
        assert!(matches!(err, GossipError::Advertise(_)), "{err:?}");
        assert!(err.to_string().contains(named), "{err}");
    }
}

// req: WIRE-003
#[tokio::test]
async fn a_shut_down_pool_frees_its_port() {
    let a = start("a", None).await;
    let addr = a.local_addr();
    a.shutdown().await;
    tokio::net::TcpListener::bind(addr).await.unwrap();
    tokio::net::UdpSocket::bind(addr).await.unwrap();
}

// req: WIRE-003
#[tokio::test]
async fn a_name_too_long_for_a_datagram_fails_the_start() {
    let cfg = GossipConfig {
        name: "n".repeat(2000),
        ..config("a", None)
    };
    let err = ServerPool::start(cfg, Env::system().unwrap(), CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(err, GossipError::Pool(_)), "{err:?}");
}

// req: WIRE-006
#[test]
fn debug_output_redacts_the_key() {
    let shown = format!("{:?}", config("a", Some(vec![0xab; 16])));
    assert!(shown.contains("key: Some(\"<redacted>\")"), "{shown}");
    assert!(!shown.contains("171"), "{shown}"); // 0xab as Vec<u8> Debug prints
    assert!(shown.contains("name: \"a.global\""), "{shown}");
    assert!(format!("{:?}", config("a", None)).contains("key: None"));
}

// req: WIRE-006
#[test]
fn parse_key_accepts_16_24_32_bytes_only() {
    for n in [16, 24, 32] {
        let key = vec![9; n];
        assert_eq!(parse_key(&STANDARD.encode(&key)).unwrap(), key);
    }
    for bad in [STANDARD.encode([9; 15]), "not base64!".to_owned()] {
        let err = parse_key(&bad).unwrap_err();
        assert!(matches!(err, GossipError::Key(_)), "{bad}: {err:?}");
        assert!(
            err.to_string().starts_with("invalid -encrypt key: "),
            "{err}"
        );
    }
}

// req: WIRE-003
#[test]
fn status_names_are_serfs() {
    use kiyome_gossip::MemberStatus;
    let names = [
        MemberStatus::None,
        MemberStatus::Alive,
        MemberStatus::Leaving,
        MemberStatus::Left,
        MemberStatus::Failed,
    ]
    .map(|s| status_name(&s));
    assert_eq!(names, ["none", "alive", "leaving", "left", "failed"]);
}

// req: WIRE-003 (a join nobody answers reports each address in Go's
// multierror frame, as Nomad's `agent/join` does: recorded `join-nowhere`)
#[tokio::test]
async fn a_failed_join_names_each_address() {
    let pool = start("a", None).await;
    let one = pool
        .join(&["127.0.0.1:1".into()])
        .await
        .unwrap_err()
        .to_string();
    assert!(
        one.starts_with("1 error occurred:\n\t* failed to join 127.0.0.1:1: "),
        "{one:?}"
    );
    assert!(one.ends_with("\n\n") && !one.ends_with("\n\n\n"), "{one:?}");
    let two = pool
        .join(&["127.0.0.1:1".into(), "127.0.0.1:2".into()])
        .await
        .unwrap_err()
        .to_string();
    assert!(
        two.starts_with("2 errors occurred:\n\t* failed to join 127.0.0.1:1: "),
        "{two:?}"
    );
    assert!(
        two.contains("\n\t* failed to join 127.0.0.1:2: "),
        "{two:?}"
    );
    pool.shutdown().await;
}

// req: WIRE-003 (a join on a stopped pool reports kiyome's own text)
#[tokio::test]
async fn a_join_on_a_stopped_pool_is_refused() {
    let stop = CancellationToken::new();
    let (pool, _events) =
        ServerPool::start(config("a", None), Env::system().unwrap(), stop.clone())
            .await
            .unwrap();
    stop.cancel();
    let err = pool
        .join(&["127.0.0.1:1".into()])
        .await
        .unwrap_err()
        .to_string();
    assert_eq!(err, "the member stopped");
    pool.shutdown().await;
}
