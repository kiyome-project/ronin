//! `Alloc.SignIdentities` as a 2.0.7 client and server said it
//! (`docs/protocol/rpc.md` §4), with a made-up text in the place of each token.
#![allow(clippy::unwrap_used)] // test-only

use ronin_structs::{AllocSignIdentitiesRequest, AllocSignIdentitiesResponse};

const TOKEN: &str = "made up";

const REQUEST: &[u8] = b"\x8d\xaaAllowStale\xc3\xa9AuthToken\xa7made up\xa6Filter\xa0\
    \xa9Forwarded\xc2\xaaIdentities\x91\x85\
    \xa7AllocID\xda\x00\x242febe9b8-303f-a3a1-7104-3b9ec5bde30b\
    \xacIdentityName\xa5extra\xbeInterpolatedWorkloadIdentifier\xa0\
    \xb2WorkloadIdentifier\xa1t\xacWorkloadType\x00\
    \xacMaxQueryTime\x00\xadMinQueryIndex\x12\xa9Namespace\xa0\xa9NextToken\xa0\
    \xa7PerPage\x00\xa6Prefix\xa0\xa6Region\xa6global\xa7Reverse\xc2";

const RESPONSE: &[u8] = b"\x86\xa5Index\x13\xabKnownLeader\xc3\xabLastContact\x00\
    \xa9NextToken\xa0\xaaRejections\xc0\xb0SignedIdentities\x91\x87\
    \xa7AllocID\xda\x00\x242febe9b8-303f-a3a1-7104-3b9ec5bde30b\
    \xaaExpiration\xaf\x01\x00\x00\x00\x0e\xe2\x63\x1f\xad\x00\x00\x00\x00\x00\x00\
    \xacIdentityName\xa5extra\xbeInterpolatedWorkloadIdentifier\xa0\xa3JWT\xa7made up\
    \xb2WorkloadIdentifier\xa1t\xacWorkloadType\x00";

// req: WIRE-007, SEC-004 (the tokens travel as any other string, and are in no
// `Debug` text)
#[test]
fn signing_travels_as_recorded_and_prints_no_token() {
    let request: AllocSignIdentitiesRequest = kiyome_codec::from_slice(REQUEST).unwrap();
    assert_eq!(kiyome_codec::to_vec(&request).unwrap(), REQUEST);
    assert_eq!(request.auth_token, TOKEN.into());
    assert_eq!((request.min_query_index, request.allow_stale), (18, true));
    let response: AllocSignIdentitiesResponse = kiyome_codec::from_slice(RESPONSE).unwrap();
    assert_eq!(kiyome_codec::to_vec(&response).unwrap(), RESPONSE);
    assert_eq!((response.index, &response.rejections), (19, &None));
    let signed = response.signed_identities.as_deref().unwrap();
    assert_eq!(signed.len(), 1);
    assert!(
        signed
            .iter()
            .all(|s| s.jwt == TOKEN.into() && s.identity_name == "extra")
    );
    let text = format!("{request:?} {response:?}");
    assert!(text.contains("extra") && !text.contains(TOKEN), "{text}");
}

// req: WIRE-007 (a rejection as the server gave it to a made-up node)
#[test]
fn a_rejection_has_the_fields_of_the_recorded_one() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/wire/rpc/nomad-2.0.7/identity.json"
    );
    let facts: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let answer = "/runs/sign/made_up/sign-unknown-allocation/Rejections";
    let recorded = facts.pointer(answer).unwrap();
    let response: AllocSignIdentitiesResponse =
        serde_json::from_value(serde_json::json!({"Rejections": recorded})).unwrap();
    let rejected = response.rejections.as_deref().unwrap();
    assert!(rejected.iter().all(|r| r.reason == "allocation not found"));
    assert_eq!(serde_json::to_value(rejected).unwrap(), *recorded);
}
