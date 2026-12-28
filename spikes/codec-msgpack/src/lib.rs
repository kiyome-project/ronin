//! Codec spike (WIRE-007): split recorded Nomad 2.0.7 RPC traffic and
//! snapshots into msgpack messages and check that each one round-trips
//! byte-identically under go-msgpack's encoding rules.
pub mod msgpack;
pub mod rpc;
pub mod snapshot;
pub mod tap;

use std::collections::BTreeMap;
use std::path::Path;

use msgpack::Value;

/// One message of the corpus: where it came from and its bytes.
pub struct Sample {
    pub origin: String,
    pub method: Option<String>,
    pub bytes: Vec<u8>,
}

/// Loads every message from `dir` (a `fixtures/wire/rpc/<version>` directory).
pub fn corpus(dir: &Path) -> Result<Vec<Sample>, Box<dyn std::error::Error>> {
    let mut samples = Vec::new();
    let conns = dir.join("conns");
    let mut names: Vec<String> = std::fs::read_dir(&conns)?
        .filter_map(|e| e.ok()?.file_name().into_string().ok())
        .filter_map(|n| n.strip_suffix(".c2s").map(str::to_string))
        .collect();
    names.sort();
    for name in names {
        let c2s = std::fs::read(conns.join(format!("{name}.c2s")))?;
        let s2c = std::fs::read(conns.join(format!("{name}.s2c")))?;
        let split = rpc::split(&c2s, &s2c)?;
        // Each RPC header names the method of the body that follows it.
        let mut method = BTreeMap::new();
        for (m, label) in split.messages.iter().zip(rpc::label(&split.messages)) {
            let key = (m.stream, m.dir);
            let current = label.clone().or_else(|| method.get(&key).cloned());
            if let Some(l) = &label {
                method.insert(key, l.clone());
            }
            samples.push(Sample {
                origin: format!(
                    "conn {name} stream {} {:?} #{} (type 0x{:02x})",
                    m.stream, m.dir, m.index, m.stream_type
                ),
                method: current.map(|c| {
                    if label.is_some() {
                        format!("{c} [header]")
                    } else {
                        c
                    }
                }),
                bytes: m.bytes.clone(),
            });
        }
    }
    let snap = snapshot::read(&std::fs::read(dir.join("snapshot.snap"))?)?;
    samples.push(Sample {
        origin: "snapshot header".into(),
        method: None,
        bytes: snap.header,
    });
    for (i, (kind, bytes)) in snap.records.into_iter().enumerate() {
        samples.push(Sample {
            origin: format!("snapshot record {i}"),
            method: Some(format!("snapshot type {kind}")),
            bytes,
        });
    }
    Ok(samples)
}

/// Re-encodes with the Go rules; `Ok(())` when byte-identical.
pub fn round_trip(bytes: &[u8]) -> Result<(), String> {
    let (v, used) = Value::decode(bytes).map_err(|e| e.to_string())?;
    if used != bytes.len() {
        return Err(format!("{} trailing bytes", bytes.len() - used));
    }
    let again = v.to_go_bytes();
    if again == bytes {
        return Ok(());
    }
    let at = again
        .iter()
        .zip(bytes)
        .position(|(a, b)| a != b)
        .unwrap_or(again.len().min(bytes.len()));
    Err(format!(
        "differs at byte {at}: go {:02x?} vs ours {:02x?}",
        &bytes[at..(at + 8).min(bytes.len())],
        &again[at..(at + 8).min(again.len())]
    ))
}

/// The same round trip through the `rmpv` crate.
pub fn round_trip_rmpv(bytes: &[u8]) -> bool {
    let mut rd = bytes;
    let Ok(v) = rmpv::decode::read_value(&mut rd) else {
        return false;
    };
    let mut out = Vec::new();
    rmpv::encode::write_value(&mut out, &v).is_ok() && out == bytes
}

/// Kinds of msgpack values present, for the report.
pub fn features(bytes: &[u8], into: &mut BTreeMap<&'static str, usize>) {
    let Ok((v, _)) = Value::decode(bytes) else {
        return;
    };
    v.walk(&mut |x| {
        let k = match x {
            Value::Nil => "nil",
            Value::Bool(_) => "bool",
            Value::Uint(_) => "uint",
            Value::Int(_) => "int",
            Value::F32(_) => "float32",
            Value::F64(_) => "float64",
            Value::Raw(_) => "raw",
            Value::Bin(_) => "bin",
            Value::Ext(..) => "ext",
            Value::Array(_) => "array",
            Value::Map(_) => "map",
        };
        *into.entry(k).or_default() += 1;
    });
}

/// Counts string-keyed maps (more than one entry) whose keys are in byte
/// order, and describes the ones that are not.
pub fn map_order(samples: &[Sample]) -> (usize, Vec<String>) {
    let mut sorted = 0;
    let mut unsorted = Vec::new();
    for s in samples {
        let Ok((v, _)) = Value::decode(&s.bytes) else {
            continue;
        };
        v.walk(&mut |x| {
            let Value::Map(entries) = x else { return };
            let keys: Option<Vec<&[u8]>> = entries
                .iter()
                .map(|(k, _)| match k {
                    Value::Raw(b) => Some(b.as_slice()),
                    _ => None,
                })
                .collect();
            let Some(keys) = keys else { return };
            if keys.len() < 2 {
                return;
            }
            if keys.windows(2).all(|w| w[0] <= w[1]) {
                sorted += 1;
            } else {
                let names: Vec<String> = keys
                    .iter()
                    .take(6)
                    .map(|k| String::from_utf8_lossy(k).into_owned())
                    .collect();
                unsorted.push(format!("{} {:?}: {names:?}", s.origin, s.method));
            }
        });
    }
    (sorted, unsorted)
}
