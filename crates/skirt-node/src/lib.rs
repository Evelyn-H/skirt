//! one veilid node per process.
//!
//! this crate owns the node lifecycle, the update dispatch chain and network state.
//! it knows nothing about skirt,
//! so it stays usable from any program that wants the same shape.
//!
//! handlers run inline on veilid's own threads, so they must not block or await,
//! add handlers, or close the node.

pub mod connection;
pub mod network;
pub mod updates;

pub use connection::{Connection, ConnectionError, with_crypto};
pub use network::{NetworkState, is_online};
pub use updates::{HandlerChain, UpdateDispatch, UpdateHandler, UpdateLogger};
