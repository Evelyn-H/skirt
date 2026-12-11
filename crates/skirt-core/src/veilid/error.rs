//! the veilid layer's error type.

use skirt_node::NodeError;
use veilid_core::VeilidAPIError;

use crate::codec::CodecError;

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error(transparent)]
    Node(#[from] NodeError),
    #[error(transparent)]
    Api(#[from] VeilidAPIError),
    #[error(transparent)]
    Codec(#[from] CodecError),
    #[error("route allocation gave up after {attempts} attempts: {error}")]
    Allocation {
        attempts: u32,
        error: VeilidAPIError,
    },
    #[error("subkey {0} is empty")]
    Empty(u32),
    #[error("subkey {0} was written by someone else")]
    LostWrite(u32),
    #[error("record has no owner keypair")]
    NoOwner,
}
