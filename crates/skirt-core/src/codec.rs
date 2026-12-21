//! shared (de)serialisation
//!
//! everything has a version byte at the front in case we need to make breaking changes to the wire format
//! for v1 we're using postcard

use serde::Serialize;
use serde::de::DeserializeOwned;

/// current payload version.
pub const VERSION: u8 = 1;

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum CodecError {
    #[error("could not encode: {0}")]
    Encode(postcard::Error),
    #[error("could not decode: {0}")]
    Decode(postcard::Error),
    #[error("missing version byte. message was empty.")]
    Empty,
    #[error("unsupported payload version: {0}")]
    Version(u8),
}

/// version byte followed by the postcard encoded bytes
pub fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, CodecError> {
    let mut out = vec![VERSION];
    out.extend_from_slice(&postcard::to_allocvec(value).map_err(CodecError::Encode)?);
    Ok(out)
}

pub fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, CodecError> {
    match bytes.split_first() {
        Some((version, payload)) if *version == VERSION => {
            postcard::from_bytes(payload).map_err(CodecError::Decode)
        }
        Some((version, _)) => Err(CodecError::Version(*version)),
        None => Err(CodecError::Empty),
    }
}

/// the methods every payload gets, so types never repeat them.
pub trait Codec: Serialize + DeserializeOwned + Sized {
    fn encode(&self) -> Result<Vec<u8>, CodecError> {
        encode(self)
    }

    fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        decode(bytes)
    }
}

impl<T: Serialize + DeserializeOwned> Codec for T {}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq, Eq, Serialize, serde::Deserialize)]
    struct Payload {
        n: u32,
    }

    #[test]
    fn roundtrips() {
        let payload = Payload { n: 7 };
        let encoded = encode(&payload).unwrap();
        assert_eq!(encoded[0], VERSION);
        assert_eq!(decode::<Payload>(&encoded).unwrap(), payload);
    }

    #[test]
    fn rejects_a_future_version() {
        let encoded = [VERSION + 1, 0];
        assert!(matches!(
            decode::<Payload>(&encoded),
            Err(CodecError::Version(_))
        ));
    }

    #[test]
    fn rejects_empty_input() {
        assert!(matches!(decode::<Payload>(&[]), Err(CodecError::Empty)));
    }

    #[test]
    fn rejects_truncated_payload() {
        let mut encoded = encode(&Payload { n: 7 }).unwrap();
        encoded.truncate(encoded.len() - 1);
        assert!(matches!(
            decode::<Payload>(&encoded),
            Err(CodecError::Decode(_))
        ));
    }
}
