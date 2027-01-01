//! A secret string of the protocol, such as a node's `SecretID`. It travels
//! as any other string; `cargo xtask structs-gen` puts this type in the place
//! of the `String` that the schema names. [`SecretBytes`] is ronin's own.

use std::fmt;
use std::sync::Arc;

use kiyome_gotypes::GoZero;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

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

    /// The text in clear, to read a token.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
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

impl From<String> for Secret {
    fn from(s: String) -> Self {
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

/// Secret bytes, such as a private key. As with [`Secret`], no `Debug` text
/// shows them, they serialize in clear, and clones share them.
#[derive(Clone, PartialEq, Eq)]
pub struct SecretBytes(Arc<[u8]>);

impl SecretBytes {
    /// The bytes in clear.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl From<Vec<u8>> for SecretBytes {
    fn from(bytes: Vec<u8>) -> Self {
        Self(bytes.into())
    }
}

impl fmt::Debug for SecretBytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<secret>")
    }
}

impl Serialize for SecretBytes {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_bytes(&self.0)
    }
}

impl<'de> Deserialize<'de> for SecretBytes {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Bytes;
        impl serde::de::Visitor<'_> for Bytes {
            type Value = SecretBytes;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("bytes")
            }
            fn visit_bytes<E>(self, v: &[u8]) -> Result<SecretBytes, E> {
                Ok(SecretBytes(v.into()))
            }
        }
        d.deserialize_bytes(Bytes)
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
        let secret = Secret::from("abc".to_owned());
        assert_eq!((secret.as_str(), &secret), ("abc", &"abc".into()));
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

    // req: SEC-004
    #[test]
    fn secret_bytes_travel_as_bytes_and_print_nothing() {
        let secret = SecretBytes::from(vec![0xc0, 0, 1]);
        assert_eq!(secret.as_bytes(), [0xc0, 0, 1]);
        assert_eq!(format!("{secret:?}"), "<secret>");
        let sent = kiyome_codec::to_vec(&secret).unwrap();
        assert_eq!(sent, [0xa3, 0xc0, 0, 1]);
        assert_eq!(
            kiyome_codec::from_slice::<SecretBytes>(&sent).unwrap(),
            secret
        );
        let err = kiyome_codec::from_slice::<SecretBytes>(&[0x07]).unwrap_err();
        assert!(err.to_string().ends_with("expected bytes"), "{err}");
    }
}
