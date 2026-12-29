//! forward a local port to one remote service.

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

/// forwards every connection accepted by `listener` to `service`.
/// a dead session only drops its local connections:
/// the listener stays up and the next connection makes a fresh session.
pub async fn serve(
    client: Client,
    service: Address,
    listener: TcpListener,
) -> Result<(), TunnelError> {
    let listen = listener.local_addr()?;
    tracing::info!(address = %listen, "listening on local port");

    loop {
        let (stream, peer) = listener.accept().await?;
        tracing::debug!(?peer, "local connection");
        let client = client.clone();
        let service = service.clone();
        spawn_detached("tunnel_connection", async move {
            if let Err(e) = serve_connection(client, service.clone(), stream).await {
                tracing::warn!(
                    error = %crate::error_chain(&e),
                    service = %service,
                    ?peer,
                    "tunnel connection failed"
                );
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
