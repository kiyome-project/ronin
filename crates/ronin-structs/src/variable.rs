//! A variable as the dev agent stores it (jobs HTTP API plan H14, Q85): held
//! decrypted, with a `Debug` that prints item keys but never their values
//! (SEC-004). The keyring milestone stores `VariableEncrypted` instead
//! (VAR-002).
//!
//! It answers as the recording shows (`variables.toml`): `Items` only when
//! there are any, `Lock` only while one is held, its durations in Go's form.

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use serde::de::Error as _;
use serde::ser::SerializeStruct;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::VariableMetadata;
use crate::duration::{format_go, parse_go};

/// A stored variable. The derived `Deserialize` reads what `Serialize`
/// writes, and refuses a field of a later build, which it would lose.
#[derive(Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "PascalCase", default, deny_unknown_fields)]
pub struct Variable {
    /// Its namespace.
    pub namespace: String,
    /// Its path.
    pub path: String,
    /// Its items, by key (Go writes a map's keys sorted).
    pub items: BTreeMap<String, String>,
    /// The lock held on it, if any.
    pub lock: Option<VariableLock>,
    /// The index it was created at.
    pub create_index: u64,
    /// When it was created, in Unix nanoseconds.
    pub create_time: i64,
    /// The index it was last written at.
    pub modify_index: u64,
    /// When its items or lock were last set, in Unix nanoseconds.
    pub modify_time: i64,
}

/// A lock on a variable. The derived `Deserialize` reads what `Serialize`
/// writes, as [`Variable`]'s does.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VariableLock {
    /// The lock's ID: the holder names it to renew or release.
    #[serde(rename = "ID")]
    pub id: String,
    /// How long the lock lives without a renew.
    #[serde(rename = "TTL", deserialize_with = "go_duration")]
    pub ttl: Duration,
    /// How long it is kept after it lapses.
    #[serde(rename = "LockDelay", deserialize_with = "go_duration")]
    pub lock_delay: Duration,
}

/// A Go duration from its text, as [`format_go`] writes it.
fn go_duration<'de, D: Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
    let text = String::deserialize(d)?;
    parse_go(&text).ok_or_else(|| D::Error::custom(format!("invalid duration {text:?}")))
}

impl Variable {
    /// The zero body a refused write answers: only the namespace and path
    /// (recorded `cas-missing`, `acquire-again`).
    #[must_use]
    pub fn zero(namespace: &str, path: &str) -> Self {
        Self {
            namespace: namespace.to_owned(),
            path: path.to_owned(),
            ..Self::default()
        }
    }

    /// The variable without its items, as lock renews and releases answer.
    #[must_use]
    pub fn without_items(&self) -> Self {
        Self {
            namespace: self.namespace.clone(),
            path: self.path.clone(),
            items: BTreeMap::new(),
            lock: self.lock.clone(),
            create_index: self.create_index,
            create_time: self.create_time,
            modify_index: self.modify_index,
            modify_time: self.modify_time,
        }
    }

    /// Its list entry: neither items nor lock.
    #[must_use]
    pub fn metadata(&self) -> VariableMetadata {
        VariableMetadata {
            create_index: self.create_index,
            create_time: self.create_time,
            modify_index: self.modify_index,
            modify_time: self.modify_time,
            namespace: self.namespace.clone(),
            path: self.path.clone(),
        }
    }

    /// The bytes of all its keys and values (the 64 KiB limit's measure).
    #[must_use]
    pub fn size(&self) -> usize {
        self.items.iter().map(|(k, v)| k.len() + v.len()).sum()
    }
}

/// Keys only: item values are secrets (SEC-004).
impl fmt::Debug for Variable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Variable")
            .field("namespace", &self.namespace)
            .field("path", &self.path)
            .field("item_keys", &self.items.keys().collect::<Vec<_>>())
            .field("lock", &self.lock)
            .field("create_index", &self.create_index)
            .field("modify_index", &self.modify_index)
            .finish_non_exhaustive()
    }
}

impl Serialize for Variable {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        // The field count is a hint; JSON ignores it.
        let mut st = s.serialize_struct("Variable", 8)?;
        st.serialize_field("CreateIndex", &self.create_index)?;
        st.serialize_field("CreateTime", &self.create_time)?;
        if !self.items.is_empty() {
            st.serialize_field("Items", &self.items)?;
        }
        if let Some(lock) = &self.lock {
            st.serialize_field("Lock", lock)?;
        }
        st.serialize_field("ModifyIndex", &self.modify_index)?;
        st.serialize_field("ModifyTime", &self.modify_time)?;
        st.serialize_field("Namespace", &self.namespace)?;
        st.serialize_field("Path", &self.path)?;
        st.end()
    }
}

impl Serialize for VariableLock {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut st = s.serialize_struct("VariableLock", 3)?;
        st.serialize_field("TTL", &format_go(self.ttl))?;
        st.serialize_field("LockDelay", &format_go(self.lock_delay))?;
        st.serialize_field("ID", &self.id)?;
        st.end()
    }
}

/// A variable's items on their way to the state, with a `Debug` that
/// prints the keys only (SEC-004).
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Items(pub BTreeMap<String, String>);

impl fmt::Debug for Items {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Items")
            .field(&self.0.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl From<BTreeMap<String, String>> for Items {
    fn from(items: BTreeMap<String, String>) -> Self {
        Self(items)
    }
}

impl std::ops::Deref for Items {
    type Target = BTreeMap<String, String>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for Items {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}
