//! veilid node management
//!
//! this crate owns the node lifecycle, the update dispatch chain and network state.
//!

pub mod connection;
pub mod network;
pub mod updates;

pub use connection::{Node, NodeError, with_crypto};
pub use network::{NetworkState, is_online};
pub use updates::{HandlerChain, UpdateDispatch, UpdateHandler, UpdateLogger};
