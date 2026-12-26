//! forward a local port to one remote service.

use std::net::SocketAddr;

use tokio::net::{TcpListener, TcpStream};
use veilid_core::tools::spawn_detached;

use crate::{
    keys::Address,
    quic::QuicError,
    session::{Client, ClientError},
};

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum TunnelError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Client(#[from] ClientError),
    #[error(transparent)]
    Quic(#[from] QuicError),
}

/// listens on the given local socket and forwards every connection to `service`.
pub async fn tunnel(
    client: Client,
    service: Address,
    listen: SocketAddr,
) -> Result<(), TunnelError> {
    let listener = TcpListener::bind(listen).await?;
    tracing::info!(address = %listen, "opened local port");

    loop {
        let (stream, peer) = listener.accept().await?;
        tracing::debug!(?peer, "local connection");
        let client = client.clone();
        let service = service.clone();
        spawn_detached("tunnel_connection", async move {
            if let Err(e) = serve_connection(client, service, stream).await {
                tracing::warn!(error = %e, "tunnel connection failed");
            }
        });
    }
}

/// forwards bidirectional traffic between the skirt connection and the local tcp stream
async fn serve_connection(
    client: Client,
    service: Address,
    stream: TcpStream,
) -> Result<(), TunnelError> {
    let session = client.connect(service).await?;
    let result = crate::quic::bridge_open(session.connection(), stream).await;
    session.close().await;
    result.map_err(Into::into)
}
