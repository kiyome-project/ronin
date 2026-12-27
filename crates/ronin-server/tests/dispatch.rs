//! Dispatching parameterized jobs: the child job (public Jobs API docs,
//! "Dispatch Job"; jobspec `parameterized` block docs; jobs HTTP API plan
//! Q45, Task 37).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::collections::BTreeMap;

use indexmap::IndexMap;
use ronin_server::dispatch::{
    ChildrenFull, DispatchError, DispatchRequest, MAX_CHILDREN, MAX_PAYLOAD, dispatched_child,
    room_for_child, room_within, snappy_block, snappy_decode,
};
use ronin_state::{Snapshot, StateStore};
use ronin_structs::go::Bytes;
use ronin_structs::{Job, JobChildrenSummary, JobSummary, ParameterizedJobConfig};

const NOW: i64 = 1_767_225_600;

fn parent(payload: &str, required: &[&str], optional: &[&str]) -> Job {
    Job {
        id: "example".into(),
        name: "example".into(),
        namespace: "default".into(),
        r#type: "batch".into(),
        meta: Some(IndexMap::from([
            ("team".to_owned(), "a".to_owned()),
            ("tier".to_owned(), "1".to_owned()),
        ])),
        parameterized_job: Some(Box::new(ParameterizedJobConfig {
            payload: payload.into(),
            meta_required: Some(required.iter().map(|s| (*s).to_owned()).collect()),
            meta_optional: Some(optional.iter().map(|s| (*s).to_owned()).collect()),
        })),
        version: 3,
        create_index: 5,
        modify_index: 7,
        job_modify_index: 7,
        stable: true,
        version_tag: Some(Box::new(ronin_structs::JobVersionTag {
            name: "golden".into(),
            ..Default::default()
        })),
        submit_time: 42,
        ..Default::default()
    }
}

fn request(payload: &[u8], meta: &[(&str, &str)]) -> DispatchRequest {
    DispatchRequest {
        payload: payload.to_vec(),
        meta: meta
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect::<BTreeMap<_, _>>(),
        ..DispatchRequest::default()
    }
}

// req: API-001 (the child's ID follows the docs sample; it is the
// parent's spec, dispatched, with the parameterized block, Q120)
#[test]
fn the_child_follows_the_docs_id() {
    let p = parent("", &[], &[]);
    let child = dispatched_child(&p, &request(b"", &[]), NOW, "81644024").unwrap();
    assert_eq!(child.id, "example/dispatch-1767225600-81644024");
    assert_eq!(child.name, child.id);
    assert_eq!(child.parent_id, "example");
    assert!(child.dispatched);
    assert_eq!(child.parameterized_job, p.parameterized_job);
    assert_eq!(
        (
            child.version,
            child.create_index,
            child.modify_index,
            child.job_modify_index
        ),
        (0, 0, 0, 0)
    );
    assert_eq!((child.stable, child.submit_time), (false, 0));
    assert!(
        child.version_tag.is_none(),
        "tags belong to the parent's version"
    );
    assert_eq!(child.r#type, "batch");
    // No payload is stored as the snappy block of nothing, as recorded
    // (events.json, index 17: "AA==").
    assert_eq!(child.payload, Some(Bytes(vec![0])));
}

// req: API-001 (IdPrefixTemplate goes into the ID, Q45; the token is kept)
#[test]
fn a_prefix_template_goes_into_the_id() {
    let req = DispatchRequest {
        id_prefix_template: "nightly".into(),
        idempotency_token: "tok".into(),
        ..request(b"", &[])
    };
    let child = dispatched_child(&parent("", &[], &[]), &req, NOW, "0000000a").unwrap();
    assert_eq!(child.id, "example/dispatch-nightly-1767225600-0000000a");
    assert_eq!(child.dispatch_idempotency_token, "tok");
}

// req: API-001 (the dispatch meta overlays the parent's)
#[test]
fn meta_is_overlaid() {
    let child = dispatched_child(
        &parent("", &["tier"], &["extra"]),
        &request(b"", &[("tier", "2"), ("extra", "x")]),
        NOW,
        "1",
    )
    .unwrap();
    assert_eq!(
        child.meta.unwrap(),
        IndexMap::from([
            ("team".to_owned(), "a".to_owned()),
            ("tier".to_owned(), "2".to_owned()),
            ("extra".to_owned(), "x".to_owned()),
        ])
    );
}

// req: API-003 (payload rules: forbidden, required, optional, and the
// 16 KiB limit on decoded bytes)
#[test]
fn payload_rules() {
    let check = |mode: &str, payload: &[u8]| {
        dispatched_child(&parent(mode, &[], &[]), &request(payload, &[]), NOW, "1")
            .map(|c| c.payload)
    };
    assert_eq!(
        check("forbidden", b"x"),
        Err(DispatchError::PayloadForbidden)
    );
    let stored = |p: &[u8]| Ok(Some(Bytes(snappy_block(p))));
    assert_eq!(check("forbidden", b""), stored(b""));
    assert_eq!(check("required", b""), Err(DispatchError::PayloadRequired));
    assert_eq!(check("required", b"x"), stored(b"x"));
    assert_eq!(check("optional", b"x"), stored(b"x"));
    assert_eq!(check("", b""), stored(b""));
    assert!(check("", &vec![0; MAX_PAYLOAD]).is_ok());
    assert_eq!(
        check("", &vec![0; MAX_PAYLOAD + 1]),
        Err(DispatchError::PayloadSize)
    );
    assert_eq!(MAX_PAYLOAD, 16384);
    assert_eq!(
        DispatchError::PayloadForbidden.to_string(),
        "payload is not allowed"
    );
    assert_eq!(
        DispatchError::PayloadRequired.to_string(),
        "payload is required"
    );
    assert_eq!(
        DispatchError::PayloadSize.to_string(),
        "payload exceeds maximum size of 16384 bytes"
    );
}

// req: API-003 (meta rules: required keys present, no unexpected keys;
// the texts list the keys sorted)
#[test]
fn meta_rules() {
    let p = parent("", &["b", "a"], &["opt"]);
    assert_eq!(
        dispatched_child(&p, &request(b"", &[("opt", "1")]), NOW, "1"),
        Err(DispatchError::MetaMissing(vec!["a".into(), "b".into()]))
    );
    assert_eq!(
        dispatched_child(
            &p,
            &request(b"", &[("a", "1"), ("b", "2"), ("z", "3"), ("y", "4")]),
            NOW,
            "1"
        )
        .unwrap_err(),
        DispatchError::MetaUnexpected(vec!["y".into(), "z".into()])
    );
    assert!(dispatched_child(&p, &request(b"", &[("a", "1"), ("b", "2")]), NOW, "1").is_ok());
    assert_eq!(
        DispatchError::MetaMissing(vec!["a".into(), "b".into()]).to_string(),
        "missing required meta keys: a, b"
    );
    assert_eq!(
        DispatchError::MetaUnexpected(vec!["y".into()]).to_string(),
        "unexpected meta keys: y"
    );
    let no_lists = Job {
        parameterized_job: Some(Box::new(ParameterizedJobConfig::default())),
        ..parent("", &[], &[])
    };
    assert!(matches!(
        dispatched_child(&no_lists, &request(b"", &[("k", "v")]), NOW, "1"),
        Err(DispatchError::MetaUnexpected(_))
    ));
}

// req: API-003 (a parent that is not parameterized, or stopped, is not
// dispatched)
#[test]
fn a_non_parameterized_or_stopped_parent_is_refused() {
    let plain = Job {
        parameterized_job: None,
        ..parent("", &[], &[])
    };
    assert_eq!(
        dispatched_child(&plain, &request(b"", &[]), NOW, "1"),
        Err(DispatchError::NotParameterized)
    );
    let p = parent("", &[], &[]);
    let child = dispatched_child(&p, &request(b"", &[]), NOW, "1").unwrap();
    assert_eq!(
        dispatched_child(&child, &request(b"", &[]), NOW, "2"),
        Err(DispatchError::NotParameterized),
        "a dispatched child is not dispatched from"
    );
    let stopped = Job {
        stop: true,
        ..parent("", &[], &[])
    };
    assert_eq!(
        dispatched_child(&stopped, &request(b"", &[]), NOW, "1"),
        Err(DispatchError::Stopped)
    );
    assert_eq!(
        DispatchError::NotParameterized.to_string(),
        "job is not parameterized"
    );
    assert_eq!(
        DispatchError::Stopped.to_string(),
        "can't dispatch a stopped job"
    );
}

// req: API-001 (a dispatched child keeps its parent's block, Q120)
#[test]
fn a_dispatched_child_keeps_the_parameterized_block() {
    let p = parent("optional", &[], &[]);
    let child = dispatched_child(&p, &request(b"", &[]), 0, "abcd1234").unwrap();
    assert_eq!(child.parameterized_job, p.parameterized_job);
    assert!(child.dispatched);
    assert_eq!(child.parent_id, p.id);
}

// req: API-001 (a dispatched payload is stored as a snappy block: the
// length as a varint, then literals; events.json index 17, plan Q120)
#[test]
fn payloads_are_stored_as_snappy_blocks() {
    assert_eq!(snappy_block(b""), [0]);
    assert_eq!(snappy_block(b"hi"), [2, 1 << 2, b'h', b'i']);
    // 61 bytes: the length less one in one byte after the tag.
    let long = vec![7; 61];
    let got = snappy_block(&long);
    assert_eq!(got[..3], [61, 60 << 2, 60]);
    assert_eq!(got[3..], long[..]);
    // 60 bytes still fit in the tag.
    assert_eq!(snappy_block(&[7; 60])[..2], [60, 59 << 2]);
    // 257 bytes: two bytes after the tag; the length takes two varint
    // bytes. 256 still fit in one.
    let got = snappy_block(&[1; 257]);
    assert_eq!(got[..5], [0x81, 0x02, 61 << 2, 0x00, 0x01]);
    assert_eq!(got.len(), 5 + 257);
    assert_eq!(snappy_block(&[1; 256])[..4], [0x80, 0x02, 60 << 2, 0xff]);
    // More than 64 KiB: one literal per 64 KiB.
    let huge = vec![3; (1 << 16) + 1];
    let got = snappy_block(&huge);
    assert_eq!(got[..6], [0x81, 0x80, 0x04, 61 << 2, 0xff, 0xff]);
    let second = 6 + (1 << 16);
    assert_eq!(got[second..], [0, 3]);
    // A 128-byte input: the varint's continuation bit.
    assert_eq!(snappy_block(&[0; 128])[..2], [0x80, 0x01]);
    assert_eq!(snappy_block(&[0; 127])[..1], [0x7f]);
}

// req: API-002 (a stored payload decodes back: ronin's literal blocks and
// snappy's copies with 1-, 2- and 4-byte offsets; anything else is no
// block; plan Q133)
#[test]
fn snappy_blocks_decode() {
    for data in [
        &b""[..],
        b"hello",
        &[7; 61],
        &[1; 257],
        &vec![3; (1 << 16) + 1],
    ] {
        assert_eq!(snappy_decode(&snappy_block(data)).unwrap(), data);
    }
    assert_eq!(snappy_decode(&[0]).unwrap(), b"");
    // "abcabcabca": a literal "abc", then a copy of 7 at offset 3 (1-byte
    // offset form: length 4 + 3, offset high bits 0).
    assert_eq!(
        snappy_decode(&[10, 2 << 2, b'a', b'b', b'c', (3 << 2) | 1, 3]).unwrap(),
        b"abcabcabca"
    );
    // A 1-byte-offset copy whose offset has high bits: offset 256 + 1.
    let data: Vec<u8> = (0..257u16)
        .map(|i| u8::try_from(i % 256).unwrap())
        .collect();
    let mut long = snappy_block(&data);
    long[0] = 0x85; // 261 bytes in all
    long[1] = 0x02;
    long.extend([(1 << 5) | 1, 1]);
    let mut want = data.clone();
    want.extend([0, 1, 2, 3]);
    assert_eq!(snappy_decode(&long).unwrap(), want);
    // 2- and 4-byte offsets: copies of 2 at offset 2.
    assert_eq!(
        snappy_decode(&[4, 1 << 2, b'x', b'y', (1 << 2) | 2, 2, 0]).unwrap(),
        b"xyxy"
    );
    assert_eq!(
        snappy_decode(&[4, 1 << 2, b'x', b'y', (1 << 2) | 3, 2, 0, 0, 0]).unwrap(),
        b"xyxy"
    );
    // Literal lengths in 3 and 4 bytes after the tag.
    assert_eq!(
        snappy_decode(&[2, 62 << 2, 1, 0, 0, b'h', b'i']).unwrap(),
        b"hi"
    );
    assert_eq!(
        snappy_decode(&[2, 63 << 2, 1, 0, 0, 0, b'h', b'i']).unwrap(),
        b"hi"
    );
    for bad in [
        &[][..],                           // no preamble
        &[0x80],                           // a varint cut short
        &[0xff; 11],                       // a varint too long
        &[2, 1 << 2, b'h'],                // a literal cut short
        &[3, 1 << 2, b'h', b'i'],          // a length other than the preamble's
        &[1, 1 << 2, b'h', b'i'],          // longer than the preamble
        &[4, 0, b'x', (3 << 2) | 2, 2, 0], // a copy before the start
        &[4, 0, b'x', (3 << 2) | 2, 0, 0], // offset 0
        &[4, 0, b'x', (3 << 2) | 2, 1],    // an offset cut short
        &[2, 60 << 2],                     // a literal length cut short
    ] {
        assert_eq!(snappy_decode(bad), None, "{bad:?}");
    }
}

/// A state with `parent` and a child of it in each of `statuses`; with the
/// parent's summary counting `counts`, pending, running and dead.
fn with_children(parent: &Job, statuses: &[&str], counts: Option<[i64; 3]>) -> Snapshot {
    let mut store = StateStore::new();
    let mut txn = store.txn(10).unwrap();
    txn.upsert_job(parent.clone());
    for (i, status) in statuses.iter().enumerate() {
        let request = DispatchRequest::default();
        let child = dispatched_child(parent, &request, NOW, &i.to_string()).unwrap();
        txn.upsert_job(Job {
            status: (*status).into(),
            ..child
        });
    }
    if let Some([pending, running, dead]) = counts {
        txn.upsert_job_summary(JobSummary {
            job_id: parent.id.clone(),
            namespace: parent.namespace.clone(),
            children: Some(Box::new(JobChildrenSummary {
                pending,
                running,
                dead,
            })),
            ..Default::default()
        });
    }
    txn.commit()
}

// req: API-003 (request limits plan Q5: the children that are not dead, each
// of the parent's encoded size, stay within the budget)
#[test]
fn the_children_of_a_parent_fill_a_budget() {
    let p = parent("", &[], &[]);
    let size = kiyome_codec::to_vec(&p).unwrap().len() as u64;
    let full = |children| {
        Err(ChildrenFull {
            children,
            size,
            max: 3 * size,
        })
    };
    let room = |s: &Snapshot, on_the_way| room_within(s, &p, on_the_way, 3 * size);

    let two = with_children(&p, &["pending", "running", "dead", "dead"], None);
    assert_eq!(room(&two, 0), Ok(()), "the third fills it");
    assert_eq!(room(&two, 1), full(3), "one is on its way");
    let three = with_children(&p, &["pending", "running", "pending"], None);
    assert_eq!(room(&three, 0), full(3));
    assert!(room_within(&two, &p, 0, 3 * size - 1).is_err());

    // The summary's count is taken when there is one.
    let counted = with_children(&p, &[], Some([1, 1, 90]));
    assert_eq!(room(&counted, 0), Ok(()));
    assert_eq!(room(&counted, 1), full(3));
    let counted = with_children(&p, &[], Some([1, 2, 0]));
    assert_eq!(room(&counted, 0), full(3));

    // A parent of any size has room for one.
    let none = with_children(&p, &["dead"], None);
    assert_eq!(room_within(&none, &p, 0, 1), Ok(()));
    assert!(room_within(&none, &p, 1, 1).is_err());
}

// req: API-003 (request limits plan Q5: the budget is 256 MiB)
#[test]
fn the_budget_of_the_children_is_256_mib() {
    let p = parent("", &[], &[]);
    let size = kiyome_codec::to_vec(&p).unwrap().len() as u64;
    assert_eq!(MAX_CHILDREN, 268_435_456);
    let most = i64::try_from(MAX_CHILDREN / size).unwrap();
    let last = with_children(&p, &[], Some([most - 1, 0, 0]));
    assert_eq!(room_for_child(&last, &p, 0), Ok(()));
    let full = with_children(&p, &[], Some([0, most, 0]));
    assert_eq!(
        room_for_child(&full, &p, 0).unwrap_err().to_string(),
        format!(
            "job has {most} children that are not dead, of {size} bytes each; one more makes \
             more than the 268435456 bytes this server accepts"
        )
    );
}
