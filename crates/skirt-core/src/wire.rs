//! wire format models
//!
//! variant indices are positional, so every enum here is append-only.
//! add any new variants at the end, never reorder or remove.
//!
//! versioning lives in the [`crate::codec`] envelope.

use bytes::Bytes;
use num_enum::TryFromPrimitive;
use serde::{Deserialize, Serialize};

/// `app_message` payload, either direction.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Message {
    /// one quic datagram, tagged with the session it belongs to.
    Frame { session: Bytes, datagram: Bytes },
    /// terminate the session.
    Goodbye { session: Bytes },
}

/// `app_call` payload, client to server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Request {
    /// initiates a session. `route` is the client's private route blob.
    Hello { route: Bytes },
    /// announce a new route to the server to reach the client over.
    RouteUpdate { session: Bytes, route: Bytes },
}

/// `app_call` reply, server to client.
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, TryFromPrimitive)]
#[repr(u16)]
pub enum RejectionReason {
    Unknown = 0,
    VersionMismatch = 1,
    Busy = 2,
    /// the route blob in the request could not be imported
    BadRoute = 3,
    /// this session is not known to the server
    NoSession = 4,
    /// server isn't ready yet to receive connections
    NotReady = 5,
    /// invalid session encoding
    InvalidSession = 6,
}

impl RejectionReason {
    pub fn as_u16(self) -> u16 {
        self as u16
    }

    pub fn from_u16(value: u16) -> Self {
        Self::try_from(value).unwrap_or(Self::Unknown)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::Codec;

    fn session() -> Bytes {
        Bytes::from_static(b"0123456789abcdef0123456789abcdef")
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
            assert_eq!(
                Message::decode(&message.encode().unwrap()).unwrap(),
                message
            );
        }
    }

    #[test]
    fn request_roundtrips() {
        for request in [
            Request::Hello {
                route: Bytes::from_static(b"route blob"),
            },
            Request::RouteUpdate {
                session: session(),
                route: Bytes::from_static(b"route blob"),
            },
        ] {
            assert_eq!(
                Request::decode(&request.encode().unwrap()).unwrap(),
                request
            );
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
        assert_eq!(
            RejectionReason::from_u16(RejectionReason::BadRoute.as_u16()),
            RejectionReason::BadRoute
        );
        assert_eq!(
            RejectionReason::from_u16(RejectionReason::NoSession.as_u16()),
            RejectionReason::NoSession
        );
        assert_eq!(
            RejectionReason::from_u16(RejectionReason::NotReady.as_u16()),
            RejectionReason::NotReady
        );
        assert_eq!(
            RejectionReason::from_u16(RejectionReason::InvalidSession.as_u16()),
            RejectionReason::InvalidSession
        );
        assert_eq!(RejectionReason::from_u16(7), RejectionReason::Unknown);
        assert_eq!(
            RejectionReason::from_u16(u16::MAX),
            RejectionReason::Unknown
        );
    }
}
