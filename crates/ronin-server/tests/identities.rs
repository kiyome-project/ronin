//! Whose token it is and what an identity says (ACL-004; `docs/protocol/rpc.md`
//! §4, "How identities are renewed and signed").

#![allow(clippy::unwrap_used)] // test-only

use std::sync::LazyLock;

use ronin_identity::SigningKey;
use ronin_server::applier::{PlanResult, Ticket};
use ronin_server::commit::{Write, apply};
use ronin_server::identities::{GRACE, NodeClaims, Span, TaskClaims, Who, key, renews, who};
use ronin_state::{State, StateStore};
use ronin_structs::secret::Secret;
use ronin_structs::{Allocation, Node, NodePool, WorkloadIdentity};
use serde_json::{Value, json};

const ID: &str = "00000000-0000-4000-8000-000000000001";
const OTHER: &str = "00000000-0000-4000-8000-000000000002";
const SECRET: &str = "5ec2e700-0000-4000-8000-00000000beef";
const NANOS: i64 = 1_000_000_000;
/// The time, in seconds.
const NOW: i64 = 1_767_225_600;

static KEY: LazyLock<Vec<u8>> = LazyLock::new(made);
static ANOTHER: LazyLock<Vec<u8>> = LazyLock::new(made);

fn made() -> Vec<u8> {
    SigningKey::generate().unwrap().pkcs8().unwrap()
}

fn node(id: &str, secret: &str) -> Node {
    Node {
        id: id.into(),
        secret_id: secret.into(),
        datacenter: "dc1".into(),
        node_pool: "default".into(),
        status: "ready".into(),
        ..Node::default()
    }
}

/// A state with `nodes` and the signing key `pkcs8`.
fn store(pkcs8: Option<&[u8]>, nodes: Vec<Node>) -> StateStore {
    let mut store = StateStore::new();
    let mut txn = store.next_txn();
    if let Some(pkcs8) = pkcs8 {
        txn.set_missing_signing_key(pkcs8.to_vec().into());
    }
    for node in nodes {
        txn.upsert_node(node);
    }
    txn.commit();
    store
}

fn ttl(seconds: i64) -> NodePool {
    NodePool {
        name: "default".into(),
        node_identity_ttl: seconds * NANOS,
        ..NodePool::default()
    }
}

/// The claims of `node` in `state`, signed [`NOW`].
fn claims(state: &State, node: &Node) -> Value {
    let claims = NodeClaims::new(state, "global", node, NOW * NANOS + 5, "j1".into());
    serde_json::to_value(claims).unwrap()
}

fn signed(state: &State, claims: &Value) -> Secret {
    key(state).unwrap().sign(claims).unwrap().into()
}

/// Who the token is, as the ID of a node.
fn whose(state: &State, token: &Secret, now: i64, named: Option<&str>) -> String {
    match who(state, token, now, named) {
        Who::Node(node, _) => node.id.clone(),
        Who::Gone => "gone".into(),
        Who::Nobody => "nobody".into(),
    }
}

// req: ACL-004 (as recorded, and one claim of ronin's own)
#[test]
fn a_nodes_identity_has_the_recorded_claims() {
    let mut store = store(Some(&KEY), vec![node(ID, SECRET)]);
    let state = store.snapshot();
    let want = json!({
        "aud": "nomadproject.io", "iat": NOW, "nbf": NOW, "exp": NOW + 86_400, "jti": "j1",
        "sub": format!("node:global:default:{ID}:default"),
        "nomad_node_id": ID, "nomad_node_pool": "default", "nomad_node_datacenter": "dc1",
        // `printf <the secret> | sha256sum`
        "ronin_node_secret": "6b3dac42a6cf6a716a1e9c0da91302af5fe5715f558bff655f4c69337b522a08",
    });
    assert_eq!(claims(&state, state.node(ID).unwrap()), want);
    // The pool's time; 0 is a day, and none is too long or too short.
    for (nanos, exp) in [
        (60 * NANOS, NOW + 60),
        (0, NOW + 86_400),
        (1, NOW),
        (-1, NOW),
        (-60 * NANOS, NOW - 60),
        (i64::MAX, i64::MAX / NANOS),
        (i64::MIN, (i64::MIN + NOW * NANOS).div_euclid(NANOS)),
    ] {
        let mut txn = store.next_txn();
        txn.upsert_node_pool(NodePool {
            node_identity_ttl: nanos,
            ..ttl(0)
        });
        txn.commit();
        let state = store.snapshot();
        let claims = claims(&state, state.node(ID).unwrap());
        assert_eq!((&claims["iat"], &claims["exp"]), (&json!(NOW), &json!(exp)));
    }
}

// req: ACL-004 (as recorded: `default` has no end, another one has its `ttl`)
#[test]
fn a_tasks_identity_has_the_recorded_claims() {
    let alloc = Allocation {
        id: "a1".into(),
        namespace: "ns".into(),
        job_id: "j".into(),
        task_group: "g".into(),
        ..Allocation::default()
    };
    let claims = |identity: Option<&WorkloadIdentity>| {
        let claims = TaskClaims::new("global", &alloc, "t", identity, NOW * NANOS, "j1".into());
        assert_eq!(claims.exp(), identity.map(|i| NOW + i.ttl / NANOS));
        serde_json::to_value(claims).unwrap()
    };
    let want = json!({
        "aud": "nomadproject.io", "iat": NOW, "nbf": NOW, "jti": "j1",
        "sub": "global:ns:j:g:t:default",
        "nomad_allocation_id": "a1", "nomad_job_id": "j", "nomad_namespace": "ns",
        "nomad_task": "t",
    });
    assert_eq!(claims(None), want);
    for (audience, aud) in [
        (vec![], json!("nomadproject.io")),
        (vec!["vault.io"], json!("vault.io")),
        (vec!["a", "b"], json!(["a", "b"])),
    ] {
        let extra = WorkloadIdentity {
            name: "extra".into(),
            audience: Some(audience.into_iter().map(Into::into).collect()),
            ttl: 3600 * NANOS,
            ..WorkloadIdentity::default()
        };
        let mut want = want.clone();
        want["aud"] = aud;
        want["sub"] = json!("global:ns:j:g:t:extra");
        want["exp"] = json!(NOW + 3600);
        assert_eq!(claims(Some(&extra)), want);
    }
}

// req: ACL-004, SEC-004 (a secret: of the node that the request names, or of some
// node; an empty one is nobody's, also where a node has none)
#[test]
fn a_secret_stands_for_its_node() {
    let nodes = vec![node(ID, SECRET), node(OTHER, "its own"), node("bare", "")];
    let store = store(Some(&KEY), nodes);
    let state = store.snapshot();
    for (token, named, want) in [
        (SECRET, None, ID),
        (SECRET, Some(ID), ID),
        ("its own", None, OTHER),
        ("its own", Some(ID), "nobody"),
        ("its own", Some("nope"), "nobody"),
        ("", None, "nobody"),
        ("", Some("bare"), "nobody"),
        ("other", None, "nobody"),
        (ID, None, "nobody"),
    ] {
        assert_eq!(whose(&state, &token.into(), NOW, named), want, "{token}");
    }
    let Who::Node(_, None) = who(&state, &SECRET.into(), NOW, None) else {
        unreachable!("a secret has no span")
    };
}

// req: ACL-004, SEC-004 (an identity stands for the node that it names, also if
// two nodes have one secret, and for 60 s beyond its time on either side)
#[test]
fn an_identity_stands_for_its_node() {
    let mut store = store(Some(&KEY), vec![node(ID, SECRET), node(OTHER, SECRET)]);
    let mut txn = store.next_txn();
    txn.upsert_node_pool(ttl(60));
    txn.commit();
    let state = store.snapshot();
    for id in [ID, OTHER] {
        let token = signed(&state, &claims(&state, state.node(id).unwrap()));
        for (now, want) in [
            (NOW - GRACE - 1, "nobody"),
            (NOW - GRACE, id),
            (NOW, id),
            (NOW + 60 + 59, id),
            (NOW + 60 + 60, id),
            (NOW + 60 + 61, "nobody"),
            (i64::MAX, "nobody"),
            (i64::MIN, "nobody"),
        ] {
            assert_eq!(whose(&state, &token, now, None), want, "{now}");
            assert_eq!(whose(&state, &token, now, Some(id)), want, "{now}");
        }
        assert_eq!(whose(&state, &token, NOW, Some("nope")), "nobody");
        let Who::Node(_, Some(span)) = who(&state, &token, NOW, None) else {
            unreachable!("it is an identity")
        };
        let want = Span {
            iat: NOW,
            exp: NOW + 60,
        };
        assert_eq!(span, want);
    }
    let token = signed(&state, &claims(&state, state.node(ID).unwrap()));
    assert_eq!(whose(&state, &token, NOW, Some(OTHER)), "nobody");
}

// req: ACL-004, SEC-004 (ronin's own claim: an identity from before a purge counts
// for the node that came back with its secret, and for no other that took the ID)
#[test]
fn an_identity_is_tied_to_the_nodes_secret() {
    let before = store(Some(&KEY), vec![node(ID, SECRET)]);
    let before = before.snapshot();
    let token = signed(&before, &claims(&before, before.node(ID).unwrap()));
    for (now, want) in [
        (vec![], "gone"),
        (vec![node(ID, SECRET)], ID),
        (vec![node(ID, "other")], "nobody"),
        (vec![node(ID, "")], "nobody"),
    ] {
        // Its pool and datacenter may have changed.
        let now = now.into_iter().map(|node| Node {
            datacenter: "dc2".into(),
            node_pool: "p2".into(),
            ..node
        });
        let state = store(Some(&KEY), now.collect()).snapshot();
        assert_eq!(whose(&state, &token, NOW, None), want);
        assert_eq!(whose(&state, &token, NOW, Some(OTHER)), "nobody");
        // Run out, it does not say either that the node is gone.
        assert_eq!(whose(&state, &token, NOW + 86_461, None), "nobody");
    }
}

// req: ACL-004, SEC-004 (another key, another algorithm, no signature, and claims
// that are not those of a node, each signed with the right key)
#[test]
fn another_token_stands_for_nobody() {
    let state = store(Some(&KEY), vec![node(ID, SECRET)]).snapshot();
    let right = claims(&state, state.node(ID).unwrap());
    let good = signed(&state, &right);
    assert_eq!(whose(&state, &good, NOW, None), ID);

    let other = store(Some(&ANOTHER), vec![]).snapshot();
    assert_eq!(whose(&state, &signed(&other, &right), NOW, None), "nobody");
    for state in [store(None, vec![node(ID, SECRET)]), {
        store(Some(b"no key"), vec![node(ID, SECRET)])
    }] {
        let state = state.snapshot();
        assert!(key(&state).is_none());
        assert_eq!(whose(&state, &good, NOW, None), "nobody");
        assert_eq!(
            whose(&state, &SECRET.into(), NOW, None),
            ID,
            "secrets go on"
        );
    }

    let parts: Vec<_> = good.as_str().split('.').collect();
    // `{"alg":"none"}`
    let none = format!("eyJhbGciOiJub25lIn0.{}.", parts[1]);
    let altered = format!("{}.{}.{}", parts[0], parts[1], &parts[2][4..]);
    for token in [none, altered, format!("{}..", parts[0]), "..".into()] {
        assert_eq!(whose(&state, &token.into(), NOW, None), "nobody");
    }

    let alloc = Allocation {
        id: "a1".into(),
        node_id: ID.into(),
        ..Allocation::default()
    };
    let task = TaskClaims::new("global", &alloc, "t", None, NOW * NANOS, "j1".into());
    let task = serde_json::to_value(task).unwrap();
    assert_eq!(whose(&state, &signed(&state, &task), NOW, None), "nobody");
    let with = |name: &str, value: Value| {
        let mut claims = right.clone();
        claims[name] = value;
        claims
    };
    for odd in [
        with("aud", json!("vault.io")),
        with("aud", json!(["nomadproject.io"])),
        with("sub", json!(format!("global:default:j:g:{ID}:default"))),
        with("sub", json!(format!("node:global:default:{OTHER}:default"))),
        with("sub", json!(format!("node:global:default:{ID}:extra"))),
        with("nomad_node_id", json!("")),
        with("nomad_node_id", json!(OTHER)),
        with("nomad_node_id", Value::Null),
        with("iat", json!(NOW + 61)),
        with("nbf", json!(NOW + 61)),
        with("exp", json!(NOW - 61)),
        with("exp", Value::Null),
        with("ronin_node_secret", json!("")),
        with("ronin_node_secret", Value::Null),
    ] {
        assert_eq!(
            whose(&state, &signed(&state, &odd), NOW, None),
            "nobody",
            "{odd}"
        );
    }
    let mut without = right.clone();
    without.as_object_mut().unwrap().remove("ronin_node_secret");
    assert_eq!(
        whose(&state, &signed(&state, &without), NOW, None),
        "nobody"
    );
}

// req: ACL-004 (as recorded: always with the secret, with an identity once less
// than a third of its time is left)
#[test]
fn the_last_third_of_an_identity_renews_it() {
    let span = |exp| Some(Span { iat: 0, exp });
    for (span, now, want) in [
        (None, 0, true),
        (span(60), 0, false),
        (span(60), 40, false),
        (span(60), 41, true),
        (span(60), 90, true),
        (span(0), 0, false),
        (span(0), 1, true),
        (span(-60), 0, true),
        (span(i64::MAX), 0, false),
        (span(i64::MAX), i64::MIN, false),
    ] {
        assert_eq!(renews(span, now), want, "{span:?} {now}");
    }
}

// req: ACL-004, SNAP-001 (a restore may bring another key: what is read goes with
// the bytes in the state)
#[test]
fn the_key_is_that_of_the_state() {
    let [one, two] = [&KEY, &ANOTHER].map(|key| store(Some(key), vec![]).snapshot());
    for _ in 0..2 {
        for (state, pkcs8) in [(&one, &KEY), (&two, &ANOTHER)] {
            let want = SigningKey::from_pkcs8(pkcs8).unwrap();
            assert_eq!(key(state).unwrap().key_id(), want.key_id());
        }
    }
}

// req: ACL-004, STS-4 (an allocation has the ID of the key from the plan that
// places it, as recorded; a later key and a later plan leave it)
#[test]
fn a_placed_allocation_names_the_key() {
    for (pkcs8, want) in [
        (
            Some(&KEY[..]),
            SigningKey::from_pkcs8(&KEY).unwrap().key_id().to_owned(),
        ),
        (Some(b"no key"), String::new()),
        (None, String::new()),
    ] {
        let mut store = store(pkcs8, vec![node(ID, SECRET)]);
        for told in ["", "made up"] {
            let mut result = PlanResult::default();
            let alloc = Allocation {
                id: "a1".into(),
                node_id: ID.into(),
                desired_description: told.into(),
                signing_key_id: told.into(),
                ..Allocation::default()
            };
            result.committed.upsert.insert(ID.into(), vec![alloc]);
            let mut txn = store.next_txn();
            apply(&mut txn, Write::PlanJobOnce(Ticket(1), result), 0).unwrap();
            txn.commit();
            let state = store.snapshot();
            let alloc = state.alloc("a1").unwrap();
            assert_eq!(
                (&alloc.signing_key_id, &*alloc.desired_description),
                (&want, told)
            );
        }
    }
}

// req: ACL-004 (Q6: a registration or a status that has the ID of a key notes it,
// one without keeps what is there)
#[test]
fn a_node_notes_the_key_of_its_identity() {
    let mut store = store(None, vec![]);
    let register = |key: &str| Write::RegisterNode {
        node: Box::new(node(ID, SECRET)),
        create_pool: false,
        seed: None,
        signing_key_id: key.into(),
        away: true,
        recorded: true,
    };
    let status = |key: &str| Write::NodeStatus {
        node_id: ID.into(),
        secret: SECRET.into(),
        status: "ready".into(),
        seed: "s".into(),
        signing_key_id: key.into(),
        away: true,
        recorded: true,
    };
    for (write, want) in [
        (register("k1"), "k1"),
        (register(""), "k1"),
        (register("k2"), "k2"),
        (status(""), "k2"),
        (status("k3"), "k3"),
    ] {
        let mut txn = store.next_txn();
        let index = txn.index();
        let applied = apply(&mut txn, write, 0).unwrap();
        txn.commit();
        assert_eq!(applied.evals.len(), 0);
        let state = store.snapshot();
        let node = state.node(ID).unwrap();
        assert_eq!(node.identity_signing_key_id, want);
        assert_eq!(node.modify_index, index);
    }
}
