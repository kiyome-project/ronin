//! A node registers: what the server keeps, the computed class, the limits,
//! and the log entry (WIRE-001; node registration plan Q5, Q7, Q8).

#![allow(clippy::unwrap_used, clippy::unnecessary_wraps)] // test-only

use indexmap::IndexMap;
use ronin_server::commit::{Applied, CommitError, Write, apply};
use ronin_server::nodes::{
    ERR_ID_LENGTH, ERR_KEYS, ERR_NAMES, ERR_NO_ATTRIBUTES, ERR_NO_JSON, ERR_NO_POOL, ERR_NO_SECRET,
    ERR_NODE_ID, ERR_NODE_SIZE, ERR_POOL_ALL, ERR_SECRET, ERR_STATUS, ERR_TOO_MANY, MAX_KEYS,
    MAX_NAME, MAX_NODES, NodeRefused, SMALL_BODY, check, computed_class, decode, merge,
};
use ronin_server::raft;
use ronin_state::{StateExt as _, StateStore};
use ronin_structs::go::{GoTime, Opaque};
use ronin_structs::{
    ClientHostVolumeConfig, DrainMetadata, DrainStrategy, DriverInfo, Job, Node, NodeDevice,
    NodeDeviceResource, NodeEvent, NodeRegisterRequest, NodeResources,
};

const ID: &str = "00000000-0000-4000-8000-000000000001";
const SECRET: &str = "5ec2e700-0000-4000-8000-00000000beef";

fn map(pairs: &[(&str, &str)]) -> Option<IndexMap<String, String>> {
    let pairs = pairs.iter().map(|(k, v)| ((*k).into(), (*v).into()));
    Some(pairs.collect())
}

/// What a client sends.
fn sent() -> Node {
    Node {
        id: ID.into(),
        secret_id: SECRET.into(),
        name: "n1".into(),
        datacenter: "dc1".into(),
        node_pool: "default".into(),
        node_class: "big".into(),
        status: "initializing".into(),
        attributes: map(&[("cpu.arch", "arm64"), ("kernel.name", "linux")]),
        meta: map(&[("rack", "1"), ("row", "2")]),
        drivers: Some(IndexMap::from([(
            "raw_exec".into(),
            Some(DriverInfo {
                detected: true,
                healthy: true,
                ..DriverInfo::default()
            }),
        )])),
        host_volumes: Some(IndexMap::from([(
            "data".into(),
            Some(ClientHostVolumeConfig {
                name: "data".into(),
                ..ClientHostVolumeConfig::default()
            }),
        )])),
        ..Node::default()
    }
}

/// Every field that belongs to the server, set.
fn owned(n: u8) -> Node {
    Node {
        create_index: n.into(),
        modify_index: n.into(),
        drain: true,
        drain_strategy: Some(Box::new(DrainStrategy {
            deadline: n.into(),
            ..DrainStrategy::default()
        })),
        last_drain: Some(Box::new(DrainMetadata {
            status: format!("{n}"),
            ..DrainMetadata::default()
        })),
        events: Some(vec![NodeEvent {
            message: format!("{n}"),
            ..NodeEvent::default()
        }]),
        scheduling_eligibility: format!("eligibility {n}"),
        last_missed_heartbeat_index: n.into(),
        last_alloc_update_index: n.into(),
        status_updated_at: n.into(),
        identity_signing_key_id: format!("key {n}"),
        ..sent()
    }
}

// req: WIRE-001 (plan Q5: what the server owns stays as stored, whatever the
// client sends, and its status, as recorded; all else is the client's)
#[test]
fn a_registration_keeps_what_the_server_owns() {
    let stored = Node {
        name: "before".into(),
        status: "down".into(),
        attributes: map(&[("old", "1")]),
        computed_class: "old".into(),
        ..owned(1)
    };
    let client = Node {
        computed_class: "v1:new".into(),
        status: "ready".into(),
        ..owned(2)
    };
    let want = Node {
        computed_class: "v1:new".into(),
        status: "down".into(),
        ..owned(1)
    };
    assert_eq!(merge(Some(&stored), client).unwrap(), want);
}

// req: WIRE-001 (plan Q5: a new node is eligible and has nothing else that
// only a server may set)
#[test]
fn a_first_registration_is_eligible() {
    let want = Node {
        scheduling_eligibility: "eligible".into(),
        ..sent()
    };
    assert_eq!(merge(None, owned(2)).unwrap(), want);
}

// req: SEC-004 (plan Q5: nobody takes a node over with another secret)
#[test]
fn another_secret_is_refused() {
    let other = Node {
        secret_id: "5ec2e700-0000-4000-8000-00000000dead".into(),
        ..sent()
    };
    assert_eq!(merge(Some(&sent()), other), Err(NodeRefused(ERR_SECRET)));
}

/// The class of the node that `change` makes.
fn class(change: impl FnOnce(&mut Node)) -> String {
    let mut node = sent();
    change(&mut node);
    computed_class(&node)
}

fn devices(name: &str, id: &str, healthy: bool) -> Option<Box<NodeResources>> {
    Some(Box::new(NodeResources {
        devices: Some(vec![NodeDeviceResource {
            name: name.into(),
            instances: Some(vec![NodeDevice {
                id: id.into(),
                healthy,
                ..NodeDevice::default()
            }]),
            ..NodeDeviceResource::default()
        }]),
        ..NodeResources::default()
    }))
}

// req: SCH-002 (plan Q7: nodes that differ only in what no shared check reads
// have one class)
#[test]
fn equal_nodes_share_a_class() {
    let of = class(|_| ());
    assert!(of.starts_with("v1:") && of.len() == 3 + 64, "{of}");
    let same = [
        class(|n| {
            *n = Node {
                id: "x".into(),
                name: "x".into(),
                ..n.clone()
            }
        }),
        class(|n| n.secret_id = "x".into()),
        class(|n| n.status = "ready".into()),
        class(|n| n.computed_class = "x".into()),
        class(|n| n.attributes = map(&[("kernel.name", "linux"), ("cpu.arch", "arm64")])),
        class(|n| {
            let all = n.attributes.get_or_insert_default();
            all.insert("unique.hostname".into(), "x".into());
        }),
        class(|n| {
            let all = n.meta.get_or_insert_default();
            all.insert("unique.owner".into(), "x".into());
        }),
        class(|n| {
            for d in n.drivers.iter_mut().flat_map(|d| d.values_mut()).flatten() {
                d.update_time = GoTime::from_unix(5, 0);
                d.health_description = "x".into();
            }
        }),
    ];
    for (i, other) in same.iter().enumerate() {
        assert_eq!(*other, of, "{i}");
    }
    assert_eq!(
        class(|n| n.node_resources = devices("gpu", "a", true)),
        class(|n| n.node_resources = devices("gpu", "b", true)),
    );
}

// req: SCH-002 (plan Q7: and any difference that one reads is another class)
#[test]
fn different_nodes_have_different_classes() {
    let mut all = vec![
        class(|_| ()),
        class(|n| n.datacenter = "dc2".into()),
        class(|n| n.node_pool = "gpu".into()),
        class(|n| n.node_class = "small".into()),
        // The same texts in other places.
        class(|n| (n.datacenter, n.node_class) = ("big".into(), "dc1".into())),
        class(|n| std::mem::swap(&mut n.attributes, &mut n.meta)),
        class(|n| n.attributes = map(&[("cpu.arch", "amd64"), ("kernel.name", "linux")])),
        class(|n| n.meta = map(&[("rack", "1")])),
        class(|n| n.host_volumes = None),
        class(|n| n.drivers = None),
        class(|n| n.node_resources = devices("gpu", "a", true)),
        class(|n| n.node_resources = devices("gpu", "a", false)),
        class(|n| n.node_resources = devices("tpu", "a", true)),
    ];
    for field in 0..3 {
        all.push(class(|n| {
            for d in n.drivers.iter_mut().flat_map(|d| d.values_mut()).flatten() {
                match field {
                    0 => d.detected = false,
                    1 => d.healthy = false,
                    _ => d.attributes = map(&[("driver.raw_exec.version", "2")]),
                }
            }
        }));
    }
    let count = all.len();
    all.sort_unstable();
    all.dedup();
    assert_eq!(all.len(), count);
}

/// What `check` says to the node that `change` makes.
fn checked(change: impl FnOnce(&mut Node)) -> Result<(), String> {
    let mut node = sent();
    change(&mut node);
    check(&node)
}

// req: WIRE-001 (plan Q8: what a node must have, and the most it may have; the texts
// that are recorded are in `rpc.md` §4, "What a server refuses")
#[test]
fn a_node_over_a_limit_is_refused() {
    let err = |text: &str| Err(text.to_owned());
    assert_eq!(checked(|_| ()), Ok(()));
    assert_eq!(checked(|n| n.status = "ready".into()), Ok(()));
    for id in [
        "",
        "no-uuid",
        "00000000000040008000000000000001",
        "{00000000-0000-4000-8000-00000000001}",
    ] {
        assert_eq!(checked(|n| n.id = id.into()), err(ERR_ID_LENGTH), "{id}");
    }
    assert_eq!(
        ERR_ID_LENGTH,
        "node lookup failed: index error: UUID must be 36 characters"
    );
    for id in [
        "0000000A-0000-4000-8000-000000000001",
        "00000000-0000-4000-8000-00000000000g",
    ] {
        assert_eq!(checked(|n| n.id = id.into()), err(ERR_NODE_ID), "{id}");
    }
    assert_eq!(
        checked(|n| n.secret_id = "".into()),
        err("missing node secret ID for client registration")
    );
    assert_eq!(checked(|n| n.secret_id = "".into()), err(ERR_NO_SECRET));
    for attributes in [None, map(&[])] {
        let got = checked(|n| n.attributes = attributes);
        assert_eq!(got, err("missing attributes for client registration"));
        assert_eq!(got, err(ERR_NO_ATTRIBUTES));
    }
    for status in ["", "down", "disconnected", "x"] {
        let got = checked(|n| n.status = status.into());
        assert_eq!(got, err(ERR_STATUS), "{status}");
        assert_eq!(got, err("invalid status for node"));
    }
    let fields: [fn(&mut Node) -> &mut String; 3] = [
        |n| &mut n.name,
        |n| &mut n.node_class,
        |n| &mut n.datacenter,
    ];
    for (i, field) in fields.into_iter().enumerate() {
        let long = "x".repeat(MAX_NAME + 1);
        assert_eq!(checked(|n| *field(n) = long), err(ERR_NAMES), "{i}");
        let most = "x".repeat(MAX_NAME);
        assert_eq!(checked(|n| *field(n) = most), Ok(()), "{i}");
    }
    assert_eq!(checked(|n| n.node_pool = "x".repeat(128)), Ok(()));
    let quoted = |name: &str| {
        err(&format!(
            "invalid node pool: invalid name {name:?}, must match regex ^[a-zA-Z0-9-_]{{1,128}}$"
        ))
    };
    let long = "x".repeat(4096);
    for name in ["a b", &long[..129], &long[..2048]] {
        assert_eq!(checked(|n| n.node_pool = name.into()), quoted(name));
    }
    let longer = checked(|n| n.node_pool = "x".repeat(4097));
    assert_eq!(longer, quoted(&long), "no more than that");
    let all = checked(|n| n.node_pool = "all".into());
    assert_eq!(all, err(ERR_POOL_ALL));
    assert_eq!(
        ERR_POOL_ALL,
        "node is not allowed to register in node pool \"all\""
    );
    let keys = |n: usize| (0..n).map(|i| (i.to_string(), String::new())).collect();
    let halves = |n: &mut Node, more: usize| {
        n.attributes = Some(keys(MAX_KEYS / 2));
        n.meta = Some(keys(MAX_KEYS / 2 + more));
    };
    assert_eq!(checked(|n| halves(n, 0)), Ok(()));
    assert_eq!(checked(|n| halves(n, 1)), err(ERR_KEYS));
    assert_eq!(
        checked(|n| n.meta = map(&[("big", &"x".repeat(1 << 20))])),
        err(ERR_NODE_SIZE)
    );
    let short = (1 << 20) - 2048;
    assert_eq!(
        checked(|n| n.meta = map(&[("big", &"x".repeat(short))])),
        Ok(())
    );
    // A map with a key that is no text: no read could answer it.
    let odd = Opaque::Map(vec![(Opaque::Array(vec![]), Opaque::Nil)]);
    assert_eq!(
        checked(|n| {
            let mut all = devices("gpu", "a", true);
            for d in all.iter_mut().flat_map(|r| r.devices.iter_mut().flatten()) {
                d.attributes = Some(IndexMap::from([("a".into(), Some(odd.clone()))]));
            }
            n.node_resources = all;
        }),
        err(ERR_NO_JSON)
    );
}

/// A node with `lists` lists inside each other in an attribute of a device.
fn nested(lists: usize) -> Node {
    let mut node_resources = devices("gpu", "a", true);
    let value = (0..lists).fold(Opaque::Nil, |inner, _| Opaque::Array(vec![inner]));
    let all = node_resources.iter_mut();
    for device in all.flat_map(|r| r.devices.iter_mut().flatten()) {
        device.attributes = Some(IndexMap::from([("a".into(), Some(value.clone()))]));
    }
    Node {
        node_resources,
        ..sent()
    }
}

// req: WIRE-001, FSM-2, SNAP-001 (the deepest node that a server takes is
// read again from its log entry, which holds it one level deeper than the
// request, and from a snapshot: else the entry would halt every server)
#[test]
fn the_deepest_node_is_read_again() {
    let request = |lists| {
        let request = NodeRegisterRequest {
            node: Some(Box::new(nested(lists))),
            ..NodeRegisterRequest::default()
        };
        let request: NodeRegisterRequest = decode(&kiyome_codec::to_vec(&request).unwrap())?;
        let node = request.node.unwrap();
        check(&node).map(|()| node)
    };
    // The request, its node, the resources, the devices, one, its attributes.
    let too_deep = Err("nesting deeper than 100 levels".to_owned());
    assert_eq!(request(100 - 6 + 1), too_deep);
    let node = *request(100 - 6).unwrap();
    let sent = register(node.clone());
    let entry = raft::encode(&sent, NOW, None).unwrap();
    let logged = raft::decode(&entry).expect("its entry is read again");
    assert_eq!(logged, Some(sent));

    let mut store = StateStore::new();
    write(&mut store, logged.unwrap(), NOW).unwrap();
    let state = store.snapshot();
    let mut saved = Vec::new();
    state.write_raft_snapshot(&mut saved).unwrap();
    for read in [StateStore::decode_accepted, StateStore::decode_snapshot] {
        let mut restored = StateStore::new();
        restored.install(1, read(&saved).unwrap()).unwrap();
        assert_eq!(restored.snapshot().node(ID), state.node(ID));
    }
    // What readers of JSON take, serde_json among them.
    let json = serde_json::to_string(&[state.node(ID).unwrap()]).unwrap();
    assert!(serde_json::from_str::<serde_json::Value>(&json).is_ok());
}

// req: WIRE-001 (plan Q8: a full cluster takes no new node, but its own
// register again)
#[test]
fn the_count_of_nodes_has_a_limit() {
    let mut store = StateStore::new();
    let mut txn = store.next_txn();
    for i in 1..MAX_NODES {
        txn.upsert_node(Node {
            id: i.to_string(),
            ..Node::default()
        });
    }
    txn.commit();
    write(&mut store, register(sent()), NOW).unwrap();
    let another = Node {
        id: ID.replace('1', "2"),
        ..sent()
    };
    let err = write(&mut store, register(another), NOW).unwrap_err();
    assert_eq!(err, CommitError::Refused(ERR_TOO_MANY));
    write(&mut store, register(sent()), NOW).unwrap();
}

/// `write` as the next entry, at `now` Unix nanoseconds.
fn write(store: &mut StateStore, write: Write, now: i64) -> Result<Applied, CommitError> {
    let mut txn = store.next_txn();
    let applied = apply(&mut txn, write, now)?;
    txn.commit();
    Ok(applied)
}

fn register(node: Node) -> Write {
    Write::RegisterNode {
        node: Box::new(node),
        create_pool: false,
        seed: None,
        signing_key_id: String::new(),
        away: true,
        recorded: true,
    }
}

/// 1.5 s after 1970 began.
const NOW: i64 = 1_500_000_000;

// req: WIRE-001 (the entry merges against the state that it meets: a drain
// written since the leader looked is kept; the first registration alone is an
// event, as recorded)
#[test]
fn a_registration_applies_against_the_state() {
    let mut store = StateStore::new();
    let applied = write(&mut store, register(sent()), NOW).unwrap();
    let first = store.snapshot().node(ID).unwrap().clone();
    assert_eq!(applied.nodes, std::slice::from_ref(&first));
    let event = NodeEvent {
        create_index: 0,
        details: None,
        message: "Node registered".into(),
        subsystem: "Cluster".into(),
        timestamp: GoTime::from_unix(1, 0),
    };
    let want = Node {
        scheduling_eligibility: "eligible".into(),
        events: Some(vec![event.clone()]),
        status_updated_at: 1,
        create_index: 1,
        modify_index: 1,
        ..sent()
    };
    assert_eq!(*first, want);

    let drain = Write::NodeDrain {
        node_id: ID.into(),
        strategy: Some(ronin_structs::DrainSpec::default()),
        mark_eligible: false,
        meta: None,
        seed: None,
    };
    write(&mut store, drain, NOW).unwrap();
    let drained = store.snapshot().node(ID).unwrap().clone();
    // The same status, later: the time of the status stays.
    write(&mut store, register(sent()), 9 * NOW).unwrap();
    let again = store.snapshot().node(ID).unwrap().clone();
    assert!(again.drain && again.drain_strategy.is_some());
    assert_eq!(again.scheduling_eligibility, "ineligible");
    assert_eq!(again.events, drained.events);
    assert_eq!((again.create_index, again.modify_index), (1, 3));
    assert_eq!(again.status_updated_at, 1);
    let ready = Node {
        status: "ready".into(),
        ..sent()
    };
    write(&mut store, register(ready.clone()), 9 * NOW).unwrap();
    let known = store.snapshot().node(ID).unwrap().clone();
    assert_eq!(
        (&*known.status, known.status_updated_at),
        ("initializing", 1)
    );
    // An entry of an earlier build gives the node the status that its client says.
    let mut old = register(ready);
    if let Write::RegisterNode { recorded, .. } = &mut old {
        *recorded = false;
    }
    write(&mut store, old, 9 * NOW).unwrap();
    let known = store.snapshot().node(ID).unwrap().clone();
    assert_eq!((&*known.status, known.status_updated_at), ("ready", 13));
}

// req: SEC-004 (two first registrations of one ID that race: the entry that
// comes second is refused, and changes nothing)
#[test]
fn the_second_secret_is_refused_at_the_apply() {
    let mut store = StateStore::new();
    write(&mut store, register(sent()), NOW).unwrap();
    let before = store.snapshot().node(ID).unwrap().clone();
    let other = Node {
        secret_id: "5ec2e700-0000-4000-8000-00000000dead".into(),
        ..sent()
    };
    let err = write(&mut store, register(other), NOW).unwrap_err();
    assert_eq!(err, CommitError::Refused(ERR_SECRET));
    assert_eq!(
        ERR_SECRET,
        "node secret ID does not match. Not registering node."
    );
    assert_eq!(*store.snapshot().node(ID).unwrap(), before);
}

// req: WIRE-001 (a pool that the node names is created with it. An entry of an earlier
// build may not create it, and is refused)
#[test]
fn a_registration_brings_its_pool() {
    let mut store = StateStore::new();
    let node = Node {
        node_pool: "gpu".into(),
        ..sent()
    };
    let missing = write(&mut store, register(node.clone()), NOW).unwrap_err();
    assert_eq!(missing, CommitError::Refused(ERR_NO_POOL));
    assert!(store.snapshot().node(ID).is_none());
    let both = Write::RegisterNode {
        node: Box::new(node.clone()),
        create_pool: true,
        seed: None,
        signing_key_id: String::new(),
        away: true,
        recorded: true,
    };
    write(&mut store, both, NOW).unwrap();
    assert!(store.snapshot().node_pool("gpu").is_some());
    write(&mut store, register(node), NOW).unwrap();
}

// req: WIRE-001 (a small body decodes to 1 MiB at most, as it waits for no turn;
// one byte more has the limit of a registration)
#[test]
fn a_small_request_decodes_to_little() {
    // [{}, {}, …]: a job of no field takes over 256 bytes.
    let jobs = |bytes: usize| {
        let mut body = vec![0xdc];
        body.extend(u16::try_from(bytes - 3).unwrap().to_be_bytes());
        body.resize(bytes, 0x80);
        decode::<Vec<Job>>(&body).map(|jobs| jobs.len())
    };
    let refused = jobs(SMALL_BODY).unwrap_err();
    assert!(refused.contains("budget of 1048576 bytes"), "{refused}");
    assert_eq!(jobs(SMALL_BODY + 1), Ok(SMALL_BODY - 2));
}
