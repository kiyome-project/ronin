//! `structs-gen`: [`kiyome_xtask::structs_gen`] plus ronin's Rust types for
//! the fields whose wire form no Go type of the generator expresses
//! (ADR-0014), or that would take too much memory. Each override names its struct, the field as generated and
//! its replacement; a schema change that moves the field fails the run.

use std::path::Path;

use anyhow::{Context, Result, bail};
use kiyome_xtask::schema::Schema;
use kiyome_xtask::structs_gen::{Codec, render, rustfmt};

/// (struct, field as generated, field as ronin types it).
const FIELD_TYPES: &[(&str, &str, &str)] = &[
    (
        // The state holds one copy of a job for all its allocations.
        "Allocation",
        "    pub job: Option<Box<Job>>,\n",
        "    pub job: Option<std::sync::Arc<Job>>,\n",
    ),
    (
        // Raw bytes in msgpack, a number list in JSON (schema overlay evidence).
        "NumaTopology",
        "    pub nodes: Option<Bytes>,\n",
        "    pub nodes: Option<crate::numa::NumaNodes>,\n",
    ),
    // A node's secret, the tokens that a client sends for it, the signed
    // identities of the node and its tasks and the migrate tokens are in no
    // `Debug` text.
    (
        "Node",
        "    pub secret_id: String,\n",
        "    pub secret_id: crate::secret::Secret,\n",
    ),
    (
        "NodeRegisterRequest",
        "    pub auth_token: String,\n",
        "    pub auth_token: crate::secret::Secret,\n",
    ),
    (
        "NodeUpdateStatusRequest",
        "    pub auth_token: String,\n",
        "    pub auth_token: crate::secret::Secret,\n",
    ),
    (
        "NodeSpecificRequest",
        "    pub auth_token: String,\n",
        "    pub auth_token: crate::secret::Secret,\n",
    ),
    (
        "NodeSpecificRequest",
        "    pub secret_id: String,\n",
        "    pub secret_id: crate::secret::Secret,\n",
    ),
    (
        "AllocsGetRequest",
        "    pub auth_token: String,\n",
        "    pub auth_token: crate::secret::Secret,\n",
    ),
    (
        "AllocUpdateRequest",
        "    pub auth_token: String,\n",
        "    pub auth_token: crate::secret::Secret,\n",
    ),
    (
        "AllocGetRequest",
        "    pub auth_token: String,\n",
        "    pub auth_token: crate::secret::Secret,\n",
    ),
    (
        "AllocSignIdentitiesRequest",
        "    pub auth_token: String,\n",
        "    pub auth_token: crate::secret::Secret,\n",
    ),
    (
        "GenericRequest",
        "    pub auth_token: String,\n",
        "    pub auth_token: crate::secret::Secret,\n",
    ),
    (
        "QueryOptions",
        "    pub auth_token: String,\n",
        "    pub auth_token: crate::secret::Secret,\n",
    ),
    (
        "ServiceRegistrationDeleteByIDRequest",
        "    pub auth_token: String,\n",
        "    pub auth_token: crate::secret::Secret,\n",
    ),
    (
        "ServiceRegistrationUpsertRequest",
        "    pub auth_token: String,\n",
        "    pub auth_token: crate::secret::Secret,\n",
    ),
    (
        "VariablesReadRequest",
        "    pub auth_token: String,\n",
        "    pub auth_token: crate::secret::Secret,\n",
    ),
    (
        "WriteRequest",
        "    pub auth_token: String,\n",
        "    pub auth_token: crate::secret::Secret,\n",
    ),
    (
        "SignedTaskIdentity",
        "    pub jwt: String,\n",
        "    pub jwt: crate::secret::Secret,\n",
    ),
    (
        "NodeUpdateResponse",
        "    pub signed_identity: Option<String>,\n",
        "    pub signed_identity: Option<crate::secret::Secret>,\n",
    ),
    (
        "Allocation",
        "    pub signed_identities: Option<IndexMap<String, String>>,\n",
        "    pub signed_identities: Option<IndexMap<String, crate::secret::Secret>>,\n",
    ),
    (
        "NodeClientAllocsResponse",
        "    pub migrate_tokens: Option<IndexMap<String, String>>,\n",
        "    pub migrate_tokens: Option<IndexMap<String, crate::secret::Secret>>,\n",
    ),
    ("JobDiff", OBJECTS, OBJECT_TEXTS),
    ("TaskGroupDiff", OBJECTS, OBJECT_TEXTS),
    ("TaskDiff", OBJECTS, OBJECT_TEXTS),
    ("ObjectDiff", OBJECTS, OBJECT_TEXTS),
];

const OBJECTS: &str = "    pub objects: Option<Vec<ObjectDiff>>,\n";
/// Texts take less memory than structs.
const OBJECT_TEXTS: &str = "    pub objects: Option<Vec<crate::object_text::ObjectText>>,\n";

/// The generated module with [`FIELD_TYPES`] applied.
///
/// # Errors
/// Fails when a struct or its field is not as [`FIELD_TYPES`] names it.
pub fn override_fields(mut source: String, fields: &[(&str, &str, &str)]) -> Result<String> {
    for (ty, from, to) in fields {
        let head = format!("pub struct {ty} {{\n");
        let start = source
            .find(&head)
            .with_context(|| format!("structs-gen override: no struct {ty}"))?;
        let body = source.get(start..).unwrap_or_default();
        // With the newline of the last field.
        let end = start + body.find("\n}\n").map_or(body.len(), |end| end + 1);
        let block = source.get(start..end).unwrap_or_default();
        let Some(at) = block.find(from) else {
            bail!("structs-gen override: {ty} has no field {:?}", from.trim());
        };
        source.replace_range(start + at..start + at + from.len(), to);
    }
    Ok(source)
}

/// Writes (or with `check`, compares) the generated module, as
/// `kiyome_xtask::structs_gen::run` does, with [`FIELD_TYPES`] applied.
///
/// # Errors
/// Fails on schema errors, rustfmt errors, an override that no longer
/// applies, or (with `check`) a stale file.
pub fn run(root: &Path, check: bool) -> Result<String> {
    let config = kiyome_xtask::load_config(root)?;
    let config = config.schema()?;
    let codec = Codec::from_config(config.codec.as_deref())?;
    let schema = Schema::from_config(root, config)?;
    let source = override_fields(render(&schema, &config.title, codec)?, FIELD_TYPES)?;
    // An `Arc` has no `GoZero`; a pointer is Go's zero when there is none. This
    // takes every field `job` for a pointer: in a slice or map, which is zero
    // when empty too, it would encode an empty one.
    let source = source
        .replace("!self.job.is_go_zero()", "self.job.is_some()")
        .replace("self.job.is_go_zero()", "self.job.is_none()");
    // The generator takes each name for one of Go's; only those of the base,
    // which come with their file, are known to be.
    let source: Vec<_> = source
        .lines()
        .map(|line| {
            let name = line
                .strip_prefix("/// Go `")
                .and_then(|l| l.strip_suffix("`."));
            // More than a name has the file of the base in it.
            let name = name.filter(|name| !name.contains('`'));
            name.map_or(line.into(), |name| {
                format!("/// `{name}`, from the overlay; the name may be ronin's own.")
            })
        })
        .collect();
    let source = rustfmt(&source.join("\n"))?;
    let output = config.output.display();
    let path = root.join(&config.output);
    let types = schema.types.len();
    if check {
        let current = std::fs::read_to_string(&path).unwrap_or_default();
        if current != source {
            bail!("structs-gen: {output} is stale; run `cargo xtask structs-gen`");
        }
        return Ok(format!("structs-gen: up to date ({types} types)"));
    }
    std::fs::write(&path, &source).with_context(|| format!("writing {}", path.display()))?;
    Ok(format!("structs-gen: wrote {output} ({types} types)"))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test-only

    use super::*;

    const SOURCE: &str = "pub struct A {\n    pub x: u8,\n}\n\
                          pub struct B {\n    pub x: u8,\n    pub y: u8,\n}\n";

    // req: API-002 (the generated types read the recorded nodes)
    #[test]
    fn an_override_replaces_its_field_in_its_struct_only() {
        let out = override_fields(
            SOURCE.into(),
            &[
                ("B", "    pub x: u8,\n", "    pub x: X,\n"),
                ("B", "    pub y: u8,\n", "    pub y: Y,\n"),
            ],
        );
        assert_eq!(
            out.unwrap(),
            SOURCE.replace("pub x: u8,\n    pub y: u8", "pub x: X,\n    pub y: Y")
        );
        let missing = |ty, from| {
            override_fields(SOURCE.into(), &[(ty, from, "")])
                .unwrap_err()
                .to_string()
        };
        assert!(missing("C", "    pub x: u8,\n").contains("no struct C"));
        // A field of the next struct is out of reach.
        assert!(missing("A", "    pub y: u8,\n").contains("A has no field \"pub y: u8,\""));
    }

    // req: API-002 (the generated types, overrides applied, are up to date)
    #[test]
    fn writes_and_checks_the_generated_module() {
        let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        let dir = tempfile::tempdir().unwrap();
        let schema = dir.path().join("docs/protocol/schema");
        std::fs::create_dir_all(&schema).unwrap();
        std::fs::create_dir_all(dir.path().join("crates/ronin-structs/src")).unwrap();
        for file in [
            "xtask.toml",
            "docs/protocol/schema/nomad-1.6.5.toml",
            "docs/protocol/schema/nomad-2.0.7.toml",
        ] {
            std::fs::copy(repo.join(file), dir.path().join(file)).unwrap();
        }
        let stale = run(dir.path(), true).unwrap_err().to_string();
        assert!(stale.contains("is stale"), "{stale}");
        let output = "crates/ronin-structs/src/generated.rs";
        std::fs::create_dir(dir.path().join(output)).unwrap();
        let blocked = run(dir.path(), false).unwrap_err().to_string();
        assert!(blocked.starts_with("writing "), "{blocked}");
        std::fs::remove_dir(dir.path().join(output)).unwrap();
        assert!(
            run(dir.path(), false)
                .unwrap()
                .starts_with("structs-gen: wrote")
        );
        assert!(
            run(dir.path(), true)
                .unwrap()
                .starts_with("structs-gen: up to date")
        );
        let written = std::fs::read_to_string(dir.path().join(output)).unwrap();
        assert_eq!(written, std::fs::read_to_string(repo.join(output)).unwrap());
        assert!(written.contains("pub nodes: Option<crate::numa::NumaNodes>,"));
        for comment in [
            "/// Go `Allocation` (`structs.go`).\n",
            "/// Go `DiffType` (`diff.go`): `string`.\n",
            "/// `SignedTaskIdentity`, from",
        ] {
            assert!(written.contains(comment), "{comment}");
        }
    }
}
