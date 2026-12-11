//! session layer
//!
//! a veilid private route is one-way, so a session needs a route each way.
//! frames carry a session id minted by the server, which is what lets every
//! client's data arrive on the same service route.

mod client;
mod server;
mod stream;

use bytes::Bytes;
pub use client::{Client, ClientError, ClientSession};
pub use server::{Server, ServerError};
pub use stream::Stream;

/// max number of frames for the frame flume channel.
const FRAME_QUEUE_SIZE: usize = 1024;

/// length of a session id, in bytes.
/// the exact length doesn't actually matter too much here
/// as long as they're long enough to avoid collisions
/// so we just use the veilid hash length for simplicity
pub const SESSION_ID_LEN: usize = veilid_core::VLD0_HASH_DIGEST_LENGTH;

/// a session id. minted by the server during the handshake and always sent by the client with each message.
/// uniquely identifies a currently active connection.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SessionId(Bytes);

impl SessionId {
    /// validates the length, since ids arrive from the network.
    pub fn from_bytes(bytes: Bytes) -> Result<Self, SessionError> {
        if bytes.len() != SESSION_ID_LEN {
            return Err(SessionError::Length(bytes.len()));
        }
        Ok(Self(bytes))
    }

    /// mints a fresh farm-to-table random id.
    pub fn random() -> Self {
        Self(Bytes::copy_from_slice(
            &rand::random::<[u8; SESSION_ID_LEN]>(),
        ))
    }

    pub fn as_bytes(&self) -> &Bytes {
        &self.0
    }
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SessionError {
    #[error("session id must be {SESSION_ID_LEN} bytes, got {0}")]
    Length(usize),
    #[error("no route to a client yet")]
    NoRoute,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wrong_length_ids_are_rejected() {
        assert!(matches!(
            SessionId::from_bytes(Bytes::from_static(b"short")),
            Err(SessionError::Length(5))
        ));
    }

    #[test]
    fn valid_ids_roundtrip() {
        let raw = Bytes::from(vec![7u8; SESSION_ID_LEN]);
        let id = SessionId::from_bytes(raw.clone()).unwrap();
        assert_eq!(id.as_bytes(), &raw);
    }
}
