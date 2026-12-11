//! one veilid node per process.
//!
//! this crate owns the node lifecycle, the update dispatch chain and network state.
//! it knows nothing about skirt,
//! so it stays usable from any program that wants the same shape.
//!
//! any incoming updates are put into a channel to avoid stalling veilid's thread.
//! handlers run in order on the dispatch task in a separate thread,
//! handerls must not block, add handlers, or close the node.

pub mod connection;
pub mod network;
pub mod updates;

pub use connection::{Connection, ConnectionError, with_crypto};
pub use network::{NetworkState, is_online};
pub use updates::{HandlerChain, UpdateDispatch, UpdateHandler, UpdateLogger};
