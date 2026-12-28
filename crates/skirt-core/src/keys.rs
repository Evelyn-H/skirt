//! key types and wrappers
//!
//! text form is `<base32-nopad>.<kind>.<suffix>`, lowercase:
//! `roy52...fkba.vld0.skirt` for an [`Address`],
//! `mkqk...rfq.vld0.public` for a [`PublicKey`],
//! `iiq7...lyua.vld0.secret` for a [`SecretKey`].
//! a bare `<base32-nopad>` is read as [`CRYPTO_KIND`]. this may change as new versions come out.

use std::fmt;
use std::str::FromStr;

use data_encoding::Encoding;
use serde::{Deserialize, Serialize};

/// text encoding for the key body: base32, no padding, case-insensitive.
const ENCODING: Encoding = data_encoding::BASE32_NOPAD_NOCASE;

/// the crypto kind skirt uses.
/// also used as the default when there is no `.<kind>` suffix.
pub const CRYPTO_KIND: veilid_core::CryptoKind = veilid_core::CRYPTO_KIND_VLD0;

#[derive(Debug, thiserror::Error)]
pub enum KeyError {
    #[error("invalid base32: {0}")]
    Base32(#[from] data_encoding::DecodeError),
    #[error("unknown key kind or suffix: {0}")]
    Kind(String),
}

/// defines a key wrapper over one veilid key type.
///
/// `$make` builds the veilid key from a kind and raw bytes.
///
/// these wrappers only care about bytes and serialisation.
/// key sizes are per crypto kind and live in the cryptosystem,
/// length is checked by veilid when the key is used.
macro_rules! impl_key {
    (
        $(#[$attr:meta])*
        $name:ident($veilid:ty), $make:expr
    ) => {
        $(#[$attr])*
        #[derive(Clone, PartialEq, Eq, Hash)]
        pub struct $name($veilid);

        impl $name {
            /// only reachable through the text form,
            /// so the kind is always the one the text named.
            fn from_parts(kind: veilid_core::CryptoKind, bytes: &[u8]) -> Self {
                Self(($make)(kind, bytes))
            }

            pub fn from_veilid(key: $veilid) -> Self {
                Self(key)
            }

            pub fn to_veilid(&self) -> $veilid {
                self.0.clone()
            }
        }
    };
}

impl_key!(
    /// the address of a dht record.
    ///
    /// built without a default encryption key, since records are assume to be public.
    /// and this saves us from basically doubling the length of a skirt address.
    Address(veilid_core::RecordKey),
    |kind, bytes| veilid_core::RecordKey::from_opaque(
        veilid_core::OpaqueRecordKey::new(kind, veilid_core::BareOpaqueRecordKey::new(bytes)),
        None,
    )
);

impl_key!(
    /// the public half of a keypair. identifies a writer in a record.
    PublicKey(veilid_core::PublicKey),
    |kind, bytes| veilid_core::PublicKey::new(kind, veilid_core::BarePublicKey::new(bytes))
);

impl_key!(
    /// the secret half of a keypair. redacted in `Debug` printing.
    SecretKey(veilid_core::SecretKey),
    |kind, bytes| veilid_core::SecretKey::new(kind, veilid_core::BareSecretKey::new(bytes))
);

/// a record owner keypair. can publish to its record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyPair {
    pub public: PublicKey,
    pub secret: SecretKey,
}

impl KeyPair {
    pub fn from_veilid(pair: &veilid_core::KeyPair) -> Self {
        Self {
            public: PublicKey(pair.key()),
            secret: SecretKey(veilid_core::SecretKey::new(pair.kind(), pair.bare_secret())),
        }
    }

    pub fn to_veilid(&self) -> veilid_core::KeyPair {
        veilid_core::KeyPair::new_from_parts(
            self.public.to_veilid(),
            self.secret.0.ref_value().clone(),
        )
    }
}

/// splits the base32 body from its `.<kind>` suffix.
///
/// the suffix is canonical and always incldued by default,
/// a missing one is filled with [`CRYPTO_KIND`] rather than rejected.
fn split(text: &str) -> Result<(&str, veilid_core::CryptoKind), KeyError> {
    match text.rsplit_once('.') {
        Some((body, kind)) => Ok((body, parse_kind(kind)?)),
        None => Ok((text, CRYPTO_KIND)),
    }
}

/// reads a `.<kind>` suffix, rejecting kinds veilid does not know.
fn parse_kind(text: &str) -> Result<veilid_core::CryptoKind, KeyError> {
    let kind: veilid_core::CryptoKind = text
        .to_uppercase()
        .parse()
        .map_err(|_| KeyError::Kind(text.to_string()))?;
    if !veilid_core::VALID_CRYPTO_KINDS.contains(&kind) {
        return Err(KeyError::Kind(text.to_string()));
    }
    Ok(kind)
}

/// text form, as `FromStr` and `Display`, and through it serde.
macro_rules! impl_key_serde {
    ($ty:ty, suffix = $suffix:literal, |$this:ident| $bytes:expr) => {
        impl FromStr for $ty {
            type Err = KeyError;

            fn from_str(text: &str) -> Result<Self, Self::Err> {
                let text = text.to_ascii_lowercase();
                // the suffix is delimited like the kind: `.<kind>.<suffix>`.
                let stripped = text
                    .strip_suffix($suffix)
                    .and_then(|text| text.strip_suffix('.'));
                let (body, kind) = split(stripped.unwrap_or(&text))?;
                Ok(Self::from_parts(kind, &ENCODING.decode(body.as_bytes())?))
            }
        }

        impl fmt::Display for $ty {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                let $this = self;
                let kind = $this.0.kind().to_string().to_lowercase();
                write!(
                    f,
                    "{}.{}.{}",
                    ENCODING.encode($bytes).to_lowercase(),
                    kind,
                    $suffix
                )
            }
        }

        impl Serialize for $ty {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.collect_str(self)
            }
        }

        impl<'de> Deserialize<'de> for $ty {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let text = String::deserialize(deserializer)?;
                text.parse().map_err(serde::de::Error::custom)
            }
        }
    };
}

impl_key_serde!(Address, suffix = "skirt", |key| key
    .0
    .opaque()
    .ref_value()
    .as_ref());
impl_key_serde!(PublicKey, suffix = "public", |key| key
    .0
    .ref_value()
    .as_ref());
impl_key_serde!(SecretKey, suffix = "secret", |key| key
    .0
    .ref_value()
    .as_ref());

macro_rules! impl_key_debug {
    ($ty:ty) => {
        impl fmt::Debug for $ty {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, concat!(stringify!($ty), "({})"), self)
            }
        }
    };
}

impl_key_debug!(Address);
impl_key_debug!(PublicKey);

// manual, so the secret is redacted.
// `Display` stays unredacted, because config serialisation needs the text.
impl fmt::Debug for SecretKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SecretKey(<redacted>)")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE: &str = "roy52bis5foovumoukjb6ekqo6zp5bnf73njkvi2o6c5wpnqfkba";

    #[test]
    fn address_roundtrips() {
        let key: Address = SAMPLE.parse().unwrap();
        assert_eq!(key.to_string(), format!("{SAMPLE}.vld0.skirt"));
        assert_eq!(key, format!("{SAMPLE}.vld0.skirt").parse().unwrap());
        assert_eq!(key, format!("{SAMPLE}.VLD0.SKIRT").parse().unwrap());
        assert_eq!(key, format!("{SAMPLE}.skirt").parse().unwrap());
        assert_eq!(key, format!("{SAMPLE}.vld0").parse().unwrap());
        assert_eq!(key, format!("{SAMPLE}.VLD0").parse().unwrap());
    }

    #[test]
    fn key_text_forms_carry_their_own_suffix() {
        let public: PublicKey = SAMPLE.parse().unwrap();
        assert_eq!(public.to_string(), format!("{SAMPLE}.vld0.public"));
        let secret: SecretKey = SAMPLE.parse().unwrap();
        assert_eq!(secret.to_string(), format!("{SAMPLE}.vld0.secret"));
        for key in [SAMPLE, &format!("{SAMPLE}.VLD0")] {
            assert_eq!(key.parse::<PublicKey>().unwrap(), public);
            assert_eq!(key.parse::<SecretKey>().unwrap(), secret);
        }
    }

    #[test]
    fn wrong_suffix_is_rejected() {
        assert!(matches!(
            format!("{SAMPLE}.vld0.secret").parse::<PublicKey>(),
            Err(KeyError::Kind(_))
        ));
        assert!(matches!(
            format!("{SAMPLE}.vld0.skirt").parse::<PublicKey>(),
            Err(KeyError::Kind(_))
        ));
    }

    #[test]
    fn unknown_kind_is_an_error() {
        assert!(matches!(
            format!("{SAMPLE}.oops").parse::<Address>(),
            Err(KeyError::Kind(_))
        ));
    }

    #[test]
    fn keypair_roundtrips() {
        let pair = KeyPair {
            public: "aeaqcaibaeaqcaibaeaqcaibaeaqcaibaeaqcaibaeaqcaibaeaq"
                .parse()
                .unwrap(),
            secret: "aibaeaqcaibaeaqcaibaeaqcaibaeaqcaibaeaqcaibaeaqcaiba"
                .parse()
                .unwrap(),
        };
        assert_eq!(pair.to_veilid().key(), pair.public.to_veilid());
        assert_eq!(KeyPair::from_veilid(&pair.to_veilid()), pair);
    }

    #[test]
    fn parsing_does_not_judge_length() {
        // size is per crypto kind and veilid's to enforce on use
        assert_eq!(
            "aaaa".parse::<Address>().unwrap().to_string(),
            "aaaa.vld0.skirt"
        );
    }

    #[test]
    fn invalid_characters_are_an_error() {
        assert!(matches!(
            "0189".parse::<PublicKey>(),
            Err(KeyError::Base32(_))
        ));
    }

    #[test]
    fn secrets_do_not_debug_print() {
        let secret: SecretKey = "aibaeaqcaibaeaqcaibaeaqcaibaeaqcaibaeaqcaibaeaqcaiba"
            .parse()
            .unwrap();
        assert!(!format!("{secret:?}").contains(&secret.to_string()));
        assert!(format!("{secret:?}").contains("redacted"));
    }

    #[test]
    fn hostname_components_are_valid() {
        let key: Address = SAMPLE.parse().unwrap();
        let hostname = key.to_string();
        for label in hostname.split('.') {
            assert!(label.len() <= 63, "{label}");
            assert!(
                label
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit()),
                "{label}"
            );
        }
    }
}
