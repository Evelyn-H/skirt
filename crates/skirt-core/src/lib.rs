//! library for the skirt proxy.

// this is how you know we're doing cool stuff 😎
#![recursion_limit = "256"]

use veilid_core::tools::spawn_detached;

pub mod codec;
pub mod config;
pub mod keys;
pub(crate) mod quic;
pub mod session;
pub mod tunnel;
pub mod veilid;
pub mod wire;

pub use quic::{QuicError, bridge_accept, bridge_open};

/// formats an error together with its source chain.
pub(crate) fn error_chain(error: &(dyn std::error::Error + 'static)) -> String {
    let mut text = error.to_string();
    let mut source = std::error::Error::source(error);
    while let Some(cause) = source {
        text.push_str(": ");
        text.push_str(&cause.to_string());
        source = std::error::Error::source(cause);
    }
    text
}

/// spawns a named task with an error callback in case of failure
/// (thin wrapper around [`veilid_core::tools::spawn_detached`])
pub fn spawn_fallible<Out, E>(
    name: &str,
    future: impl Future<Output = Result<Out, E>> + Send + 'static,
    on_error: impl FnOnce(E) + Send + 'static,
) where
    Out: Send + 'static,
{
    spawn_detached(name, async move {
        if let Err(e) = future.await {
            on_error(e);
        }
    });
}
