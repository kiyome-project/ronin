//! `Alloc.GetAlloc` and `Node.GetNode` as a 2.0.7 client and server said them
//! (`docs/protocol/rpc.md` §4), with a made-up text in the place of the token,
//! and another ID.
#![allow(clippy::unwrap_used)] // test-only

use ronin_structs::{AllocGetRequest, AllocGetResponse, NodeGetResponse};

const REQUEST: &[u8] = b"\x8d\xa7AllocID\xda\x00\x242febe9b8-303f-a3a1-7104-3b9ec5bde30b\
    \xaaAllowStale\xc3\xa9AuthToken\xa7made up\xa6Filter\xa0\xa9Forwarded\xc2\
    \xacMaxQueryTime\x00\xadMinQueryIndex\x1a\xa9Namespace\xa0\xa9NextToken\xa0\
    \xa7PerPage\x00\xa6Prefix\xa0\xa6Region\xa6global\xa7Reverse\xc2";

/// For an ID that no allocation has.
const NO_ALLOC: &[u8] = b"\x85\xa5Alloc\xc0\xa5Index\xcc\xc7\xabKnownLeader\xc3\
    \xabLastContact\x00\xa9NextToken\xa0";

/// For an ID that no node has.
const NO_NODE: &[u8] = b"\x85\xa5Index\xcd\x01\x10\xabKnownLeader\xc3\xabLastContact\x00\
    \xa9NextToken\xa0\xa4Node\xc0";

// req: WIRE-007, SEC-004 (the token travels as any other string, and is in no
// `Debug` text)
#[test]
fn questions_before_a_replacement_travel_as_recorded() {
    let request: AllocGetRequest = kiyome_codec::from_slice(REQUEST).unwrap();
    assert_eq!(kiyome_codec::to_vec(&request).unwrap(), REQUEST);
    assert_eq!((request.min_query_index, request.allow_stale), (26, true));
    assert!(!format!("{request:?}").contains("made up"));
    let response: AllocGetResponse = kiyome_codec::from_slice(NO_ALLOC).unwrap();
    assert_eq!(kiyome_codec::to_vec(&response).unwrap(), NO_ALLOC);
    assert_eq!((response.index, response.alloc), (199, None));
    let response: NodeGetResponse = kiyome_codec::from_slice(NO_NODE).unwrap();
    assert_eq!(kiyome_codec::to_vec(&response).unwrap(), NO_NODE);
    assert_eq!((response.index, response.node), (272, None));
}
