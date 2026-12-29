//! Port assignment (public `network` block and client docs: dynamic ports
//! from 20000 to 32000 by default, `reserved_ports` with ranges, host
//! networks by name).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::collections::BTreeSet;

use ronin_scheduler::ask::PortAsk;
use ronin_scheduler::capacity::Usage;
use ronin_scheduler::ports;
use ronin_scheduler::random::Random;
use ronin_scheduler::steps::Steps;
use ronin_scheduler::testing::Seeded as SeededRng;
use ronin_structs::{
    AllocatedPortMapping, Node, NodeNetworkAddress, NodeNetworkResource,
    NodeReservedNetworkResources, NodeReservedResources, NodeResources,
};

/// [`ports::assign`] without a limit on the steps.
fn assign(
    node: &Node,
    used: &Usage,
    asks: &[PortAsk],
    rng: &dyn Random,
) -> Result<Vec<AllocatedPortMapping>, String> {
    ports::assign(node, used, asks, rng, &mut Steps::default())
}

fn node(min: i64, max: i64) -> Node {
    Node {
        node_resources: Some(Box::new(NodeResources {
            min_dynamic_port: min,
            max_dynamic_port: max,
            node_networks: Some(vec![NodeNetworkResource {
                addresses: Some(vec![
                    NodeNetworkAddress {
                        alias: "default".into(),
                        address: "10.0.0.1".into(),
                        reserved_ports: "9000".into(),
                        ..Default::default()
                    },
                    NodeNetworkAddress {
                        alias: "public".into(),
                        address: "203.0.113.1".into(),
                        ..Default::default()
                    },
                ]),
                ..Default::default()
            }]),
            ..Default::default()
        })),
        reserved_resources: Some(Box::new(NodeReservedResources {
            networks: NodeReservedNetworkResources {
                reserved_host_ports: "22,80-82".into(),
            },
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn want(label: &str, value: Option<u16>, net: &str) -> PortAsk {
    PortAsk {
        label: label.into(),
        value,
        to: 0,
        host_network: net.into(),
    }
}

fn used(ports: &[(&str, u16)]) -> Usage {
    Usage {
        ports: ports.iter().map(|(ip, p)| ((*ip).to_owned(), *p)).collect(),
        ..Default::default()
    }
}

// req: SCH-005 (network: static ports)
#[test]
fn static_ports_collide_with_used_and_reserved() {
    let n = node(0, 0);
    let rng = SeededRng::new(1);
    let ok = assign(&n, &used(&[]), &[want("http", Some(8080), "default")], &rng).unwrap();
    assert_eq!(
        (ok[0].host_ip.as_str(), ok[0].value, ok[0].to),
        ("10.0.0.1", 8080, 8080)
    );
    for (ask, u) in [
        (Some(8080), used(&[("10.0.0.1", 8080)])),
        (Some(81), used(&[])),
        (Some(9000), used(&[])),
    ] {
        assert_eq!(
            assign(&n, &u, &[want("http", ask, "default")], &rng),
            Err("network: port http".into())
        );
    }
    // The same port on another address is free.
    assert!(
        assign(
            &n,
            &used(&[("10.0.0.1", 8080)]),
            &[want("http", Some(8080), "public")],
            &rng
        )
        .is_ok()
    );
    // Two asks for one static port collide with each other.
    assert!(
        assign(
            &n,
            &used(&[]),
            &[
                want("a", Some(7000), "default"),
                want("b", Some(7000), "default")
            ],
            &rng
        )
        .is_err()
    );
}

// req: SCH-005 (network: dynamic ports)
#[test]
fn dynamic_ports_avoid_used_reserved_and_each_other() {
    let n = node(20000, 20004);
    let u = used(&[("10.0.0.1", 20000), ("10.0.0.1", 20002)]);
    let asks = [want("a", None, "default"), want("b", None, "default")];
    let got = assign(&n, &u, &asks, &SeededRng::new(3)).unwrap();
    let values: BTreeSet<i64> = got.iter().map(|p| p.value).collect();
    assert_eq!(values.len(), 2);
    assert!(
        values.iter().all(|v| [20001, 20003, 20004].contains(v)),
        "{values:?}"
    );
    // The same seed, the same ports.
    assert_eq!(got, assign(&n, &u, &asks, &SeededRng::new(3)).unwrap());
    // `to` defaults to the allocated port.
    assert!(got.iter().all(|p| p.to == p.value));
}

// req: SCH-005 (network: default dynamic range)
#[test]
fn the_default_range_is_20000_to_32000() {
    let n = node(0, 0);
    for seed in 0..20 {
        let got = assign(
            &n,
            &used(&[]),
            &[want("a", None, "default")],
            &SeededRng::new(seed),
        )
        .unwrap();
        assert!((20000..=32000).contains(&got[0].value), "{}", got[0].value);
    }
}

// req: SCH-005 (client reserved_ports)
#[test]
fn ranges_in_reserved_ports_parse() {
    let n = node(80, 83);
    // 80–82 reserved: only 83 is left.
    let got = assign(
        &n,
        &used(&[]),
        &[want("a", None, "default")],
        &SeededRng::new(1),
    )
    .unwrap();
    assert_eq!(got[0].value, 83);
}

// req: SCH-005 (network: host_network)
#[test]
fn host_networks_are_matched_by_alias() {
    let n = node(0, 0);
    let rng = SeededRng::new(1);
    let got = assign(&n, &used(&[]), &[want("a", Some(443), "public")], &rng).unwrap();
    assert_eq!(got[0].host_ip, "203.0.113.1");
    assert_eq!(
        assign(&n, &used(&[]), &[want("a", None, "private")], &rng),
        Err("network: host network private".into())
    );
    assert_eq!(
        assign(
            &Node::default(),
            &used(&[]),
            &[want("a", None, "default")],
            &rng
        ),
        Err("network: host network default".into())
    );
    // Nothing to assign: fine anywhere.
    assert_eq!(assign(&Node::default(), &used(&[]), &[], &rng), Ok(vec![]));
}

// req: SCH-005 (network: dynamic ports)
#[test]
fn an_exhausted_range_fails() {
    let n = node(30000, 30001);
    let asks = [
        want("a", None, "default"),
        want("b", None, "default"),
        want("c", None, "default"),
    ];
    assert_eq!(
        assign(&n, &used(&[]), &asks, &SeededRng::new(1)),
        Err("network: port c".into())
    );
    // An inverted range has no ports.
    assert!(assign(&node(5, 1), &used(&[]), &asks[..1], &SeededRng::new(1)).is_err());
}

// req: SCH-005 (network: host networks)
#[test]
fn unnamed_and_legacy_networks_are_default() {
    let rng = SeededRng::new(1);
    let unnamed = Node {
        node_resources: Some(Box::new(NodeResources {
            node_networks: Some(vec![NodeNetworkResource {
                addresses: Some(vec![NodeNetworkAddress {
                    address: "10.0.0.9".into(),
                    reserved_ports: "x,1-y, ,7".into(),
                    ..Default::default()
                }]),
                ..Default::default()
            }]),
            ..Default::default()
        })),
        ..Default::default()
    };
    let mut ask = want("http", Some(7), "default");
    assert!(assign(&unnamed, &used(&[]), &[ask.clone()], &rng).is_err());
    ask.value = Some(8);
    ask.to = 80;
    let got = assign(&unnamed, &used(&[]), &[ask], &rng).unwrap();
    assert_eq!(
        (got[0].host_ip.as_str(), got[0].value, got[0].to),
        ("10.0.0.9", 8, 80)
    );
    let legacy = Node {
        node_resources: Some(Box::new(NodeResources {
            networks: Some(vec![
                ronin_structs::NetworkResource::default(),
                ronin_structs::NetworkResource {
                    ip: "10.0.0.5".into(),
                    ..Default::default()
                },
            ]),
            ..Default::default()
        })),
        ..Default::default()
    };
    let got = assign(&legacy, &used(&[]), &[want("a", None, "default")], &rng).unwrap();
    assert_eq!(got[0].host_ip, "10.0.0.5");
    assert!(assign(&legacy, &used(&[]), &[want("a", None, "public")], &rng).is_err());
}

// req: SCH-005 (network: static ports first)
#[test]
fn static_ports_are_assigned_before_dynamic_ones() {
    let n = node(20000, 20001);
    let asks = [
        want("dyn", None, "default"),
        want("fixed", Some(20000), "default"),
    ];
    for seed in 0..8 {
        let got = assign(&n, &used(&[]), &asks, &SeededRng::new(seed)).unwrap();
        // In the order asked.
        assert_eq!((got[0].label.as_str(), got[0].value), ("dyn", 20001));
        assert_eq!((got[1].label.as_str(), got[1].value), ("fixed", 20000));
    }
}

// req: SCH-005 (network: dynamic ports)
#[test]
fn a_nearly_full_range_still_finds_its_last_port() {
    let n = node(20000, 20199);
    let taken: Vec<(&str, u16)> = (20000..20200)
        .filter(|p| *p != 20123)
        .map(|p| ("10.0.0.1", p))
        .collect();
    for seed in 0..4 {
        let got = assign(
            &n,
            &used(&taken),
            &[want("a", None, "default")],
            &SeededRng::new(seed),
        )
        .unwrap();
        assert_eq!(got[0].value, 20123);
    }
}

// req: SCH-005 (network: dynamic ports)
#[test]
fn a_single_port_range_gives_that_port() {
    let n = node(30000, 30000);
    for seed in 0..4 {
        let got = assign(
            &n,
            &used(&[]),
            &[want("a", None, "default")],
            &SeededRng::new(seed),
        )
        .unwrap();
        assert_eq!(got[0].value, 30000);
    }
}

// req: SCH-005 (network: dynamic ports, both ends of the range are drawn)
#[test]
fn the_ends_of_a_range_are_drawn() {
    let n = node(30000, 30002);
    let drawn: BTreeSet<i64> = (0..100)
        .map(|seed| {
            let asks = [want("a", None, "default")];
            assign(&n, &used(&[]), &asks, &SeededRng::new(seed)).unwrap()[0].value
        })
        .collect();
    assert_eq!(drawn, BTreeSet::from([30000, 30001, 30002]));
}
