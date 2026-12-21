pub mod tunnel;

use bytes::Bytes;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::session::Stream;

/// local socket read buffer size.
const READ_BUF: usize = 8192;

/// copies between a local socket and a session stream until either side ends.
///
/// pre-quic: frames are raw bytes. replaced by quic stream reads and writes.
pub async fn copy(local: TcpStream, stream: &Stream) -> std::io::Result<()> {
    let (mut read, mut write) = local.into_split();

    let local_to_remote = async {
        let mut buf = vec![0u8; READ_BUF];
        loop {
            let n: usize = read.read(&mut buf).await?;
            if n == 0 {
                tracing::info!("local side sent eof");
                return Ok(());
            }
            tracing::debug!(bytes = n, "local -> veilid");
            if let Err(e) = stream.send(Bytes::copy_from_slice(&buf[..n])).await {
                // pre-quic: likely the peer's route is being replaced.
                // drop the frame and keep the session; quic will handle stalls later.
                tracing::debug!(error = %e, "send failed, frame dropped");
            }
        }
    };
    let remote_to_local = async {
        while let Some(chunk) = stream.recv().await {
            tracing::debug!(bytes = chunk.len(), "veilid -> local");
            write.write_all(&chunk).await?;
        }
        tracing::info!("session ended");
        Ok(())
    };

    tokio::select! {
        result = local_to_remote => { tracing::info!("local side finished"); result }
        result = remote_to_local => { tracing::info!("session finished"); result }
    }
}
