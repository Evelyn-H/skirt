use veilid_core::VeilidAPIError;

use crate::veilid::{NodeError, retry::RetryError};
use crate::codec::CodecError;

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum VeilidError {
    #[error(transparent)]
    Node(#[from] NodeError),
    #[error(transparent)]
    Api(#[from] VeilidAPIError),
    #[error(transparent)]
    Codec(#[from] CodecError),
    #[error(transparent)]
    Retry(#[from] RetryError),
    #[error("record has no owner keypair")]
    NoOwner,
}
