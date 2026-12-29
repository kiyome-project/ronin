//! The secret of a node: on the wire as Nomad sends it, never in a `Debug`
//! text.
#![allow(clippy::unwrap_used)] // test-only

use ronin_structs::{Node, NodeRegisterRequest};

/// Made up.
const SECRET: &str = "5ec2e700-0000-4000-8000-00000000beef";

fn request() -> NodeRegisterRequest {
    NodeRegisterRequest {
        auth_token: SECRET.into(),
        node: Some(Box::new(Node {
            name: "n1".into(),
            secret_id: SECRET.into(),
            ..Node::default()
        })),
        ..NodeRegisterRequest::default()
    }
}

// req: SEC-004 (a panic, a log line or a failed assertion that prints a node
// or its registration does not print the secret)
#[test]
fn debug_shows_no_secret() {
    let text = format!("{:?} {:#?}", request(), request());
    assert!(text.contains("n1"), "{text}");
    assert!(!text.contains("5ec2e700"), "{text}");
}

// req: WIRE-001 (the secret travels as any other string)
#[test]
fn the_secret_travels_as_a_string() {
    let bytes = kiyome_codec::to_vec(&request()).unwrap();
    let key = [b"\xa8SecretID\xda\x00\x24".as_slice(), SECRET.as_bytes()].concat();
    assert!(bytes.windows(key.len()).any(|w| w == key), "{bytes:x?}");
    let back: NodeRegisterRequest = kiyome_codec::from_slice(&bytes).unwrap();
    assert_eq!(back, request());
    let json = serde_json::to_value(request()).unwrap();
    assert_eq!(json["AuthToken"], SECRET);
    assert_eq!(
        serde_json::from_value::<NodeRegisterRequest>(json).unwrap(),
        back
    );
}
