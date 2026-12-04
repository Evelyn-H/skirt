//! postcard-encoded envelopes for the wire format
//!
//! variant indices are positional, so every enum here is append-only:
//! add any new variants at the end, never reorder or remove.

use bytes::Bytes;
use serde::{Deserialize, Serialize};

/// protocol version carried in [`Request::Hello`].
pub const VERSION: u16 = 1;

/// app_message payload, either direction.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Message {
    /// one quic datagram, tagged with the session it belongs to.
    Frame { session: Bytes, datagram: Bytes },
    /// terminate the session.
    Goodbye { session: Bytes },
}

/// app_call payload, client to server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Request {
    /// initiates a session. `route` is the client's private route blob.
    Hello { version: u16, route: Bytes },
    /// announce a new route to the server to reach the client over.
    RouteUpdate { session: Bytes, route: Bytes },
}

/// app_call reply, server to client.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Reply {
    /// session accepted. `session` tags every frame from here on.
    Welcome { session: Bytes },
    /// session rejected, see [`RejectionReason`].
    Rejected { reason: u16 },
    /// empty ack. used in response to `RouteUpdate`s
    Ack,
}

/// documented [`Reply::Rejected`] reasons.
///
/// the wire carries a bare u16 so a newer server can add values.
/// decode with [`RejectionReason::from_u16`], which maps anything unrecognised to `Unknown`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u16)]
pub enum RejectionReason {
    Unknown = 0,
    VersionMismatch = 1,
    Busy = 2,
}

impl RejectionReason {
    pub fn as_u16(self) -> u16 {
        self as u16
    }

    pub fn from_u16(value: u16) -> Self {
        match value {
            1 => Self::VersionMismatch,
            2 => Self::Busy,
            _ => Self::Unknown,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum WireError {
    #[error("could not encode: {0}")]
    Encode(postcard::Error),
    #[error("could not decode: {0}")]
    Decode(postcard::Error),
}

macro_rules! impl_codec {
    ($ty:ty) => {
        impl $ty {
            pub fn encode(&self) -> Result<Vec<u8>, WireError> {
                postcard::to_allocvec(self).map_err(WireError::Encode)
            }

            pub fn decode(buf: &[u8]) -> Result<Self, WireError> {
                postcard::from_bytes(buf).map_err(WireError::Decode)
            }
        }
    };
}

impl_codec!(Message);
impl_codec!(Request);
impl_codec!(Reply);


// ==== TESTS ====


#[cfg(test)]
mod tests {
    use super::*;

    fn session() -> Bytes {
        Bytes::from_static(b"0123456789abcdef0123456789abcdef")
    }

    fn first(encoded: Vec<u8>) -> u8 {
        encoded[0]
    }

    #[test]
    fn message_roundtrips() {
        for message in [
            Message::Frame {
                session: session(),
                datagram: Bytes::from_static(b"datagram"),
            },
            Message::Goodbye { session: session() },
        ] {
            assert_eq!(Message::decode(&message.encode().unwrap()).unwrap(), message);
        }
    }

    #[test]
    fn request_roundtrips() {
        for request in [
            Request::Hello {
                version: 1,
                route: Bytes::from_static(b"route blob"),
            },
            Request::RouteUpdate {
                session: session(),
                route: Bytes::from_static(b"route blob"),
            },
        ] {
            assert_eq!(Request::decode(&request.encode().unwrap()).unwrap(), request);
        }
    }

    #[test]
    fn reply_roundtrips() {
        for reply in [
            Reply::Welcome { session: session() },
            Reply::Rejected {
                reason: RejectionReason::Busy.as_u16(),
            },
            Reply::Ack,
        ] {
            assert_eq!(Reply::decode(&reply.encode().unwrap()).unwrap(), reply);
        }
    }

    #[test]
    fn variant_indices_are_stable() {
        let empty = Bytes::new;
        assert_eq!(
            first(
                Message::Frame {
                    session: empty(),
                    datagram: empty(),
                }
                .encode()
                .unwrap()
            ),
            0
        );
        assert_eq!(first(Message::Goodbye { session: empty() }.encode().unwrap()), 1);
        assert_eq!(
            first(
                Request::Hello {
                    version: 0,
                    route: empty(),
                }
                .encode()
                .unwrap()
            ),
            0
        );
        assert_eq!(
            first(
                Request::RouteUpdate {
                    session: empty(),
                    route: empty(),
                }
                .encode()
                .unwrap()
            ),
            1
        );
        assert_eq!(first(Reply::Welcome { session: empty() }.encode().unwrap()), 0);
        assert_eq!(first(Reply::Rejected { reason: 0 }.encode().unwrap()), 1);
        assert_eq!(first(Reply::Ack.encode().unwrap()), 2);
    }

    #[test]
    fn rejection_reasons_decode() {
        assert_eq!(
            RejectionReason::from_u16(RejectionReason::Unknown.as_u16()),
            RejectionReason::Unknown
        );
        assert_eq!(
            RejectionReason::from_u16(RejectionReason::VersionMismatch.as_u16()),
            RejectionReason::VersionMismatch
        );
        assert_eq!(
            RejectionReason::from_u16(RejectionReason::Busy.as_u16()),
            RejectionReason::Busy
        );
        assert_eq!(RejectionReason::from_u16(3), RejectionReason::Unknown);
        assert_eq!(RejectionReason::from_u16(u16::MAX), RejectionReason::Unknown);
    }
}
