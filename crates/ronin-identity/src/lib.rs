//! The signed identities of nodes and tasks (ACL-004, spec 05 §5): the key
//! that the servers of a group share, and the tokens signed with it.
//!
//! A token is a JWT: a header, the claims and a signature, each base64url
//! without padding. [`SigningKey::verify`] takes what [`SigningKey::sign`]
//! makes, and nothing else: one algorithm (`RS256`), one key. It judges
//! no times: that is up to the caller, which knows what it asks for.
//!
//! [`migrate_token`] makes a token of another kind, a keyed hash.
//!
//! How the group gets its key, and why there is one: ADR-0018.

use std::fmt;

use aws_lc_rs::digest::{SHA256, digest};
use aws_lc_rs::encoding::AsDer as _;
use aws_lc_rs::rand::SystemRandom;
use aws_lc_rs::rsa::{KeyPair, KeySize};
use aws_lc_rs::signature::{
    KeyPair as _, RSA_PKCS1_2048_8192_SHA256, RSA_PKCS1_SHA256, UnparsedPublicKey,
};
use base64::Engine as _;
use base64::engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD};
use blake2::Blake2bMac512;
use blake2::digest::{KeyInit as _, Mac as _};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value, json};

/// The most bytes of a token that is looked at (provisional).
pub const MAX_TOKEN: usize = 16 << 10;

/// The bytes of a key's modulus: 2048 bits.
const MODULUS: usize = 256;
/// The bytes of a signature in a token.
const SIGNATURE: usize = (MODULUS * 4).div_ceil(3);

const ALGORITHM: &str = "RS256";

/// Why there is no key or no token, or why a token is refused. The texts quote
/// nothing of a key or a token.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    /// No key could be made.
    #[error("no signing key could be made")]
    Generate,
    /// The stored bytes are no key.
    #[error("the stored signing key cannot be read")]
    Key,
    /// The claims have no JSON form, or the key does not sign them.
    #[error("the claims cannot be signed")]
    Sign,
    /// The token has over 16 KiB.
    #[error("the token is too long")]
    TooLong,
    /// The token does not have three parts, or one of them is not encoded as
    /// it must be.
    #[error("the token is malformed")]
    Malformed,
    /// The token names another algorithm.
    #[error("the token has another algorithm")]
    Algorithm,
    /// The token names another key, or none.
    #[error("the token is signed with another key")]
    OtherKey,
    /// The token is of another type, or asks for an extension.
    #[error("the token has another header")]
    Header,
    /// The signature is not one of this key over this token.
    #[error("the token has a wrong signature")]
    Signature,
    /// The token is good, but its claims are others than those asked for.
    #[error("the token has other claims")]
    Claims,
}

/// A result of this crate.
pub type Result<T> = std::result::Result<T, Error>;

/// An RSA key of 2048 bits that signs tokens.
pub struct SigningKey {
    pair: KeyPair,
    id: String,
}

impl fmt::Debug for SigningKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SigningKey({})", self.id)
    }
}

impl SigningKey {
    fn of(pair: KeyPair) -> Self {
        let hash = digest(&SHA256, pair.public_key().as_ref());
        let mut id = [0; 16];
        for (to, from) in id.iter_mut().zip(hash.as_ref()) {
            *to = *from;
        }
        let id = uuid::Builder::from_custom_bytes(id).into_uuid().to_string();
        Self { pair, id }
    }

    /// Makes a new key. It takes long: call it on a blocking thread.
    ///
    /// # Errors
    /// [`Error::Generate`].
    pub fn generate() -> Result<Self> {
        let pair = KeyPair::generate(KeySize::Rsa2048);
        pair.map(Self::of).map_err(|_| Error::Generate)
    }

    /// The key that [`SigningKey::pkcs8`] wrote. One of another size is none.
    ///
    /// # Errors
    /// [`Error::Key`].
    pub fn from_pkcs8(pkcs8: &[u8]) -> Result<Self> {
        let pair = KeyPair::from_pkcs8(pkcs8).map_err(|_| Error::Key)?;
        if pair.public_modulus_len() != MODULUS {
            return Err(Error::Key);
        }
        Ok(Self::of(pair))
    }

    /// The private key in clear, as PKCS#8 (DER).
    ///
    /// # Errors
    /// [`Error::Key`].
    pub fn pkcs8(&self) -> Result<Vec<u8>> {
        let der = self.pair.as_der().map_err(|_| Error::Key)?;
        Ok(der.as_ref().to_vec())
    }

    /// The key's ID: the first half of the SHA-256 of its public key
    /// (`RSAPublicKey`, DER) as a UUID of version 8, so an ID never stands for
    /// two keys.
    #[must_use]
    pub fn key_id(&self) -> &str {
        &self.id
    }

    /// The signature part of a token over its two other parts, `signed`.
    fn signature(&self, signed: &str) -> Result<String> {
        let mut signature = vec![0; self.pair.public_modulus_len()];
        let rng = SystemRandom::new();
        self.pair
            .sign(&RSA_PKCS1_SHA256, &rng, signed.as_bytes(), &mut signature)
            .map_err(|_| Error::Sign)?;
        Ok(URL_SAFE_NO_PAD.encode(signature))
    }

    /// Whether `signature` is this key's over `signed`.
    fn check(&self, signed: &str, signature: &str) -> Result<()> {
        let signature = decoded(signature)?;
        UnparsedPublicKey::new(&RSA_PKCS1_2048_8192_SHA256, self.pair.public_key())
            .verify(signed.as_bytes(), &signature)
            .map_err(|_| Error::Signature)
    }

    /// The part of a token with `claims` that is signed.
    fn unsigned(&self, claims: &impl Serialize) -> Result<String> {
        let header = json!({"alg": ALGORITHM, "kid": self.id, "typ": "JWT"}).to_string();
        let claims = serde_json::to_vec(claims).map_err(|_| Error::Sign)?;
        let header = URL_SAFE_NO_PAD.encode(header);
        let signed = format!("{header}.{}", URL_SAFE_NO_PAD.encode(claims));
        // There is a dot between them.
        if signed.len() + SIGNATURE >= MAX_TOKEN {
            return Err(Error::TooLong);
        }
        Ok(signed)
    }

    /// How long the token with `claims` is, without the work of signing it.
    ///
    /// # Errors
    /// As [`SigningKey::sign`].
    pub fn token_len(&self, claims: &impl Serialize) -> Result<usize> {
        Ok(self.unsigned(claims)?.len() + 1 + SIGNATURE)
    }

    /// A token with `claims`, signed with this key.
    ///
    /// # Errors
    /// [`Error::Sign`], and [`Error::TooLong`] for a token that
    /// [`SigningKey::verify`] would not take.
    pub fn sign(&self, claims: &impl Serialize) -> Result<String> {
        let signed = self.unsigned(claims)?;
        let signature = self.signature(&signed)?;
        Ok(format!("{signed}.{signature}"))
    }

    /// The claims of `token`, if this key signed it. Whether it is valid at
    /// this time is up to the caller. The claims are parsed last, once the
    /// signature is known to be good.
    ///
    /// # Errors
    /// Why it is refused ([`Error`]).
    pub fn verify<C: DeserializeOwned>(&self, token: &str) -> Result<C> {
        if token.len() > MAX_TOKEN {
            return Err(Error::TooLong);
        }
        let mut parts = token.split('.');
        let (Some(header_part), Some(claims), Some(signature), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(Error::Malformed);
        };
        let header: Map<String, Value> =
            serde_json::from_slice(&decoded(header_part)?).map_err(|_| Error::Malformed)?;
        if header.get("alg").is_none_or(|alg| alg != ALGORITHM) {
            return Err(Error::Algorithm);
        }
        if header.get("kid").is_none_or(|kid| kid != self.key_id()) {
            return Err(Error::OtherKey);
        }
        if header.get("typ").is_some_and(|typ| typ != "JWT") || header.contains_key("crit") {
            return Err(Error::Header);
        }
        self.check(&format!("{header_part}.{claims}"), signature)?;
        serde_json::from_slice(&decoded(claims)?).map_err(|_| Error::Claims)
    }
}

/// The token with which a client fetches the data of the allocation `alloc` from
/// the node that has it, whose secret is `secret` (`docs/protocol/migrate-token.md`
/// §1); `None` if that one is empty or has over 64 bytes.
#[must_use]
pub fn migrate_token(secret: &str, alloc: &str) -> Option<String> {
    if secret.is_empty() {
        return None;
    }
    let mut hash = Blake2bMac512::new_from_slice(secret.as_bytes()).ok()?;
    hash.update(alloc.as_bytes());
    Some(URL_SAFE.encode(hash.finalize().into_bytes()))
}

/// The bytes of one `part` of a token.
fn decoded(part: &str) -> Result<Vec<u8>> {
    URL_SAFE_NO_PAD.decode(part).map_err(|_| Error::Malformed)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test-only

    use std::sync::LazyLock;

    use aws_lc_rs::rsa::{KeyPairComponents, PublicKeyComponents};
    use serde::Deserialize;
    use serde_json::json;

    use super::*;

    /// The key of RFC 7515, appendix A.2.1: a public example, for tests only.
    static EXAMPLE: LazyLock<SigningKey> = LazyLock::new(|| {
        let part = |text: &str| URL_SAFE_NO_PAD.decode(text).unwrap();
        let pair = KeyPair::from_components(&KeyPairComponents {
            public_key: PublicKeyComponents {
                n: part(N),
                e: part("AQAB"),
            },
            d: part(D),
            p: part(P),
            q: part(Q),
            dP: part(DP),
            dQ: part(DQ),
            qInv: part(QI),
        });
        SigningKey::of(pair.unwrap())
    });
    // typos:off (encoded bytes)
    const N: &str = "ofgWCuLjybRlzo0tZWJjNiuSfb4p4fAkd_wWJcyQoTbji9k0l8W26mPddxHmfHQp-Vaw-4\
        qPCJrcS2mJPMEzP1Pt0Bm4d4QlL-yRT-SFd2lZS-pCgNMsD1W_YpRPEwOWvG6b32690r2j\
        Z47soMZo9wGzjb_7OMg0LOL-bSf63kpaSHSXndS5z5rexMdbBYUsLA9e-KXBdQOS-UTo7W\
        TBEMa2R2CapHg665xsmtdVMTBQY4uDZlxvb3qCo5ZwKh9kG4LT6_I5IhlJH7aGhyxXFvUK\
        -DWNmoudF8NAco9_h9iaGNj8q2ethFkMLs91kzk2PAcDTW9gb54h4FRWyuXpoQ";
    const D: &str = "Eq5xpGnNCivDflJsRQBXHx1hdR1k6Ulwe2JZD50LpXyWPEAeP88vLNO97IjlA7_GQ5sLKM\
        gvfTeXZx9SE-7YwVol2NXOoAJe46sui395IW_GO-pWJ1O0BkTGoVEn2bKVRUCgu-GjBVaY\
        LU6f3l9kJfFNS3E0QbVdxzubSu3Mkqzjkn439X0M_V51gfpRLI9JYanrC4D4qAdGcopV_0\
        ZHHzQlBjudU2QvXt4ehNYTCBr6XCLQUShb1juUO1ZdiYoFaFQT5Tw8bGUl_x_jTj3ccPDV\
        ZFD9pIuhLhBOneufuBiB4cS98l2SR_RQyGWSeWjnczT0QU91p1DhOVRuOopznQ";
    const P: &str = "4BzEEOtIpmVdVEZNCqS7baC4crd0pqnRH_5IB3jw3bcxGn6QLvnEtfdUdiYrqBdss1l58B\
        Q3KhooKeQTa9AB0Hw_Py5PJdTJNPY8cQn7ouZ2KKDcmnPGBY5t7yLc1QlQ5xHdwW1VhvKn\
        -nXqhJTBgIPgtldC-KDV5z-y2XDwGUc";
    const Q: &str = "uQPEfgmVtjL0Uyyx88GZFF1fOunH3-7cepKmtH4pxhtCoHqpWmT8YAmZxaewHgHAjLYsp1\
        ZSe7zFYHj7C6ul7TjeLQeZD_YwD66t62wDmpe_HlB-TnBA-njbglfIsRLtXlnDzQkv5dTl\
        tRJ11BKBBypeeF6689rjcJIDEz9RWdc";
    const DP: &str = "BwKfV3Akq5_MFZDFZCnW-wzl-CCo83WoZvnLQwCTeDv8uzluRSnm71I3QCLdhrqE2e9Ykx\
        vuxdBfpT_PI7Yz-FOKnu1R6HsJeDCjn12Sk3vmAktV2zb34MCdy7cpdTh_YVr7tss2u6vn\
        eTwrA86rZtu5Mbr1C1XsmvkxHQAdYo0";
    const DQ: &str = "h_96-mK1R_7glhsum81dZxjTnYynPbZpHziZjeeHcXYsXaaMwkOlODsWa7I9xXDoRwbKgB\
        719rrmI2oKr6N3Do9U0ajaHF-NKJnwgjMd2w9cjz3_-kyNlxAr2v4IKhGNpmM5iIgOS1VZ\
        nOZ68m6_pbLBSp3nssTdlqvd0tIiTHU";
    const QI: &str = "IYd7DHOhrWvxkwPQsRM2tOgrjbcrfvtQJipd-DlcxyVuuM9sQLdgjVk2oy26F0EmpScGLq\
        2MowX7fhd_QJQ3ydy5cY7YIBi87w93IKLEdfnbJtoOPLUW0ITrJReOgo1cq9SbsxYawBgf\
        p_gh6A5603k2-ZQwVK0JKSHuLFkuQ3U";

    /// The token of appendix A.2.1.
    const TOKEN: &str = "eyJhbGciOiJSUzI1NiJ9.eyJpc3MiOiJqb2UiLA0KICJleHAiOjEzMDA4MTkzODAsDQogI\
        mh0dHA6Ly9leGFtcGxlLmNvbS9pc19yb290Ijp0cnVlfQ.cC4hiUPoj9Eetdgtv3hF80EG\
        rhuB__dzERat0XF9g2VtQgr9PJbu3XOiZj5RZmh7AAuHIm4Bh-0Qc_lF5YKt_O8W2Fp5ju\
        jGbds9uJdbF9CUAr7t1dnZcAcQjbKBYNX4BAynRFdiuB--f_nZLgrnbyTyWzO75vRK5h6x\
        BArLIARNPvkSjtQBMHlb1L07Qe7K0GarZRmB_eSN9383LcOLn6_dO--xi12jzDwusC-eOk\
        HWEsqtFZESc6BfI7noOPqvhJ1phCnvWh6IeYI2w9QOYEUipUTI8np6LbgGY9Fs98rqVt5A\
        XLIhWkWywlVmtVrBp0igcN_IoypGlUPQGe77Rw";
    // typos:on

    // typos:off (encoded bytes)
    /// The vectors of `docs/protocol/migrate-token.md` §4: key, message, token.
    const MIGRATE: [(&str, &str, &str); 5] = [
        (
            "3f1c2d84-5a6b-4c7d-8e9f-0a1b2c3d4e5f",
            "b7e6d5c4-1a2b-4f3e-9d8c-7f6e5d4c3b2a",
            "C5SHymnNSS8T7wcHK7owQaFGH6sNZlkTdKZXN-8y_HNVsffPLWpm-NW7I_PYDRBkukkfilTKGX3fXyjhr1FQ9w==",
        ),
        (
            "b7e6d5c4-1a2b-4f3e-9d8c-7f6e5d4c3b2a",
            "3f1c2d84-5a6b-4c7d-8e9f-0a1b2c3d4e5f",
            "jSJR7cNXeFZP_nHWj_Ede6YZOP21og4pbu5QpL0rcmL_hjqTVnF681ak17_no79lgFsAaj4mROOiPt71DPOtVA==",
        ),
        (
            "k",
            "a",
            "q9hyJZkflzRAj5xx0hzQSHDG9W-GuPFOKKmPcwchGGNJQO3zm2QsmoVjw0ewvgjI5JwgnySYw8gB9bqbhJ6u1Q==",
        ),
        (
            "Schlüssel-鍵-🔑",
            "alloc-é",
            "4Ua7id8PpQSXMR82xsEidq2t_0S0bgPnuGyBTgXhzNvkXfjQL6XnC35WuDWUASE5-KrJHQYjHhQZyRvei9yWdA==",
        ),
        (
            "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            "b7e6d5c4-1a2b-4f3e-9d8c-7f6e5d4c3b2ab7e6d5c4-1a2b-4f3e-9d8c-7f6e5d4c3b2a\
             b7e6d5c4-1a2b-4f3e-9d8c-7f6e5d4c3b2ab7e6d5c4-1a2b-4f3e-9d8c-7f6e5d4c3b2a",
            "4t2qJvUqtSib3-bvhE8OuyVEN0sNj8GXB16LZIUXL8WqZaZOk0LteHp8hK1XxvL8tKl3NPpOoJjNWMSbcRRZaA==",
        ),
    ];
    // typos:on

    // req: WIRE-001
    #[test]
    fn migrate_tokens_are_those_of_the_vectors() {
        for (secret, alloc, want) in MIGRATE {
            assert_eq!(migrate_token(secret, alloc).as_deref(), Some(want));
        }
        for secret in [String::new(), "k".repeat(65)] {
            assert_eq!(migrate_token(&secret, "a"), None);
        }
    }

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Claims {
        sub: String,
        exp: i64,
    }

    fn claims() -> Claims {
        Claims {
            sub: "node:global:default:n1:default".into(),
            exp: 1_767_225_600,
        }
    }

    /// A token with `header` and `payload`, signed by `key`.
    fn token(key: &SigningKey, header: &Value, payload: &str) -> String {
        let part = |text: &str| URL_SAFE_NO_PAD.encode(text);
        let signed = format!("{}.{}", part(&header.to_string()), part(payload));
        let signature = key.signature(&signed).unwrap();
        format!("{signed}.{signature}")
    }

    fn refused(token: &str) -> Error {
        EXAMPLE.verify::<Claims>(token).unwrap_err()
    }

    // req: ACL-004 (not only our own code makes and reads these signatures)
    #[test]
    fn the_public_example_has_our_signature() {
        let (signed, signature) = TOKEN.rsplit_once('.').unwrap();
        assert_eq!(EXAMPLE.check(signed, signature), Ok(()));
        assert_eq!(EXAMPLE.signature(signed).unwrap(), signature);
        // It names no key, so it is no token of ours.
        assert_eq!(refused(TOKEN), Error::OtherKey);
    }

    // req: ACL-004
    #[test]
    fn a_signed_token_is_read_again() {
        let token = EXAMPLE.sign(&claims()).unwrap();
        assert_eq!(EXAMPLE.verify::<Claims>(&token).unwrap(), claims());
        let header = token.split('.').next().unwrap();
        let header: Value =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(header).unwrap()).unwrap();
        let want = json!({"alg": "RS256", "kid": EXAMPLE.key_id(), "typ": "JWT"});
        assert_eq!(header, want);
        // The type may be missing.
        let untyped = json!({"alg": "RS256", "kid": EXAMPLE.key_id()});
        let untyped = self::token(&EXAMPLE, &untyped, r#"{"sub":"s","exp":1}"#);
        assert_eq!(EXAMPLE.verify::<Claims>(&untyped).unwrap().exp, 1);
    }

    // req: ACL-004, SEC-004
    #[test]
    fn a_header_that_is_not_ours_is_refused() {
        let payload = serde_json::to_string(&claims()).unwrap();
        let with = |name: &str, value: Value| {
            let mut header = json!({"alg": "RS256", "kid": EXAMPLE.key_id(), "typ": "JWT"});
            header[name] = value;
            refused(&token(&EXAMPLE, &header, &payload))
        };
        for alg in ["none", "None", "HS256", "rs256", "RS512", "PS256", ""] {
            assert_eq!(with("alg", json!(alg)), Error::Algorithm, "{alg}");
        }
        assert_eq!(with("alg", Value::Null), Error::Algorithm);
        for kid in ["", "other", &EXAMPLE.key_id().to_uppercase()] {
            assert_eq!(with("kid", json!(kid)), Error::OtherKey, "{kid}");
        }
        assert_eq!(with("typ", json!("jwt")), Error::Header);
        for crit in [json!(["exp"]), json!([]), Value::Null] {
            assert_eq!(with("crit", crit), Error::Header);
        }
        assert_eq!(
            refused(&token(&EXAMPLE, &json!(["RS256"]), &payload)),
            Error::Malformed
        );
        // Unsigned, as `none` has it.
        let none = URL_SAFE_NO_PAD.encode(r#"{"alg":"none"}"#);
        let payload = URL_SAFE_NO_PAD.encode(&payload);
        assert_eq!(refused(&format!("{none}.{payload}.")), Error::Algorithm);
    }

    // req: ACL-004, SEC-004
    #[test]
    fn a_token_that_was_changed_is_refused() {
        let token = EXAMPLE.sign(&claims()).unwrap();
        let parts: Vec<&str> = token.split('.').collect();
        let [header, payload, signature] = parts[..] else {
            unreachable!("three parts")
        };
        let other = URL_SAFE_NO_PAD.encode(r#"{"sub":"node:other","exp":1767225600}"#);
        for changed in [
            format!("{header}.{other}.{signature}"),
            // Checked before it is parsed.
            format!("{header}.%%%.{signature}"),
            format!("{header}.{payload}."),
            format!("{header}.{payload}.{}", &signature[4..]),
        ] {
            assert_eq!(refused(&changed), Error::Signature, "{changed}");
        }
        for malformed in [
            String::new(),
            "..".into(),
            format!("{header}.{payload}"),
            format!("{token}.{signature}"),
            format!("{token}=="),
            format!("{token}\n"),
            format!("{header}=.{payload}.{signature}"),
            format!(" {token}"),
        ] {
            assert_eq!(refused(&malformed), Error::Malformed, "{malformed:?}");
        }
    }

    // req: ACL-004 (claims of another kind, also with a good signature)
    #[test]
    fn other_claims_are_refused() {
        let header = json!({"alg": "RS256", "kid": EXAMPLE.key_id()});
        for payload in ["", "text", "[]", r#"{"sub":"s"}"#, r#"{"sub":1,"exp":1}"#] {
            let token = token(&EXAMPLE, &header, payload);
            assert_eq!(refused(&token), Error::Claims, "{payload}");
        }
        // Claims that have no JSON form are not signed.
        let map = std::collections::BTreeMap::from([(vec![1], 1)]);
        assert_eq!(EXAMPLE.sign(&map), Err(Error::Sign));
    }

    // req: ACL-004, ARC-6 (nothing of a token that is too long is decoded)
    #[test]
    fn a_long_token_is_refused() {
        let sized = |len: usize| {
            let claims = Claims {
                sub: "x".repeat(len),
                exp: 1,
            };
            let token = EXAMPLE.sign(&claims);
            let len = token.as_ref().map(String::len).map_err(|e| *e);
            assert_eq!(EXAMPLE.token_len(&claims), len);
            token
        };
        let most = (11_800..12_000).rev().find_map(|len| sized(len).ok());
        let most = most.unwrap();
        // Base64 has no length between these.
        assert!((MAX_TOKEN - 1..=MAX_TOKEN).contains(&most.len()));
        assert!(EXAMPLE.verify::<Claims>(&most).is_ok());
        assert_eq!(sized(12_000), Err(Error::TooLong));
        assert_eq!(refused(&".".repeat(MAX_TOKEN)), Error::Malformed);
        assert_eq!(refused(&".".repeat(MAX_TOKEN + 1)), Error::TooLong);
    }

    // req: ACL-004, SEC-004 (the ID follows from the key alone)
    #[test]
    fn a_stored_key_is_the_same_key() {
        let made = SigningKey::generate().unwrap();
        let stored = SigningKey::from_pkcs8(&made.pkcs8().unwrap()).unwrap();
        assert_eq!(stored.key_id(), made.key_id());
        let token = made.sign(&claims()).unwrap();
        assert_eq!(stored.verify::<Claims>(&token).unwrap(), claims());
        // Another key has another ID.
        assert_eq!(refused(&token), Error::OtherKey);
        assert_eq!(EXAMPLE.key_id(), "4d45852a-70ee-8278-8afe-4a2cdfcc5448");
        for bad in [&b""[..], b"no key", &made.pkcs8().unwrap()[1..]] {
            assert_eq!(SigningKey::from_pkcs8(bad).unwrap_err(), Error::Key);
        }
    }

    // req: ACL-004 (a good RSA key, but not of 2048 bits)
    #[test]
    fn a_key_of_another_size_is_refused() {
        let larger = SigningKey::of(KeyPair::generate(KeySize::Rsa3072).unwrap());
        let stored = larger.pkcs8().unwrap();
        assert_eq!(SigningKey::from_pkcs8(&stored).unwrap_err(), Error::Key);
    }

    // req: SEC-004
    #[test]
    fn a_key_prints_its_id_only() {
        let text = format!("{:?}", *EXAMPLE);
        assert_eq!(text, format!("SigningKey({})", EXAMPLE.key_id()));
    }
}
