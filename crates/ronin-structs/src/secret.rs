//! A secret string of the protocol, such as a node's `SecretID`. It travels
//! as any other string; `cargo xtask structs-gen` puts this type in the place
//! of the `String` that the schema names.

use std::fmt;
use std::sync::Arc;

use kiyome_gotypes::GoZero;
use serde::{Deserialize, Serialize};

use crate::Node;

/// A string that no `Debug` text shows, and whose comparison takes as long for
/// a near miss as for a match. It still serializes in clear: the Raft log and
/// a snapshot need it. Clones share the text: thousands of reads wait with one.
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Secret(Arc<str>);

impl Secret {
    /// Whether there is none.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Its bytes in clear, to hash them.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        self.0.as_bytes()
    }
}

impl From<&str> for Secret {
    fn from(s: &str) -> Self {
        Self(s.into())
    }
}

impl PartialEq for Secret {
    /// Looks at every byte of two secrets of the same length, so that the time
    /// does not say where they differ.
    fn eq(&self, other: &Self) -> bool {
        let pairs = self.0.bytes().zip(other.0.bytes());
        let differ = pairs.fold(0, |acc, (a, b)| std::hint::black_box(acc | (a ^ b)));
        self.0.len() == other.0.len() && differ == 0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(if self.is_empty() { "\"\"" } else { "<secret>" })
    }
}

impl GoZero for Secret {
    fn is_go_zero(&self) -> bool {
        self.is_empty()
    }
}

impl Node {
    /// The node without its secret, as answers and events show it.
    #[must_use]
    pub fn without_secret(&self) -> Self {
        Self {
            secret_id: Secret::default(),
            ..self.clone()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: SEC-004
    #[test]
    fn secrets_compare_whole_and_print_nothing() {
        let secret = Secret::from("abc");
        assert_eq!(secret, secret.clone());
        for other in ["", "ab", "abcd", "xbc", "axc", "abx", "ab\u{0}"] {
            assert_ne!(secret, other.into(), "{other:?}");
        }
        assert_eq!(format!("{secret:?}"), "<secret>");
        assert_eq!(format!("{:?}", Secret::default()), "\"\"");
        assert_eq!((secret.is_empty(), secret.is_go_zero()), (false, false));
        let none = Secret::default();
        assert_eq!((none.is_empty(), none.is_go_zero()), (true, true));
    }
}
