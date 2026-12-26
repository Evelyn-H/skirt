//! quic over veilid
//!
//! the veilid transport layer becomes a virtual [`AsyncUdpSocket`](quinn::AsyncUdpSocket) managed by quinn.

mod poller;
mod socket;
mod tls;

use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};

use quinn::{Endpoint, rustls};

use crate::quic::socket::VeilidSocket;

/// datagram size.
/// veilid can handle 32KiB in `app_message`s, but it does so by fragmenting the message on the wire.
/// this means that any lost fragment becomes amplified due to the reassembly on veilid's side.
/// to avoid that we'll limit the MTU here to a save upper boundary of usual UDP traffic.
const MTU: u16 = 1200;

/// quinn wants a `SocketAddr` because it's not exactly built for what we're doing here.
/// so i suppose we'll give it one. tho it's not actually used for the routing or anything.
///
/// for a vaguely semantically appropriate value here we'll use:
///  - RFC 5737 documentation range ip (192.0.2.0/24)
///  - RFC 863 discard port (9)
const FAKE_ADDRESS: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1)), 9);

/// only here because tls needs a server name. the client accepts any cert.
const SERVER_NAME: &str = "server.skirt";

/// quinn endpoint config
fn endpoint_config() -> quinn::EndpointConfig {
    let mut config = quinn::EndpointConfig::default();
    config
        .max_udp_payload_size(MTU)
        .expect("valid endpoint mtu");
    config
}

/// quinn transport config tuned for veilid's overlay:
/// fixed small mtu, a slower, initial rtt, keepalive, longer idle timeout, modest windows.
fn transport_config() -> quinn::TransportConfig {
    let mut config = quinn::TransportConfig::default();
    config
        .initial_mtu(MTU)
        .min_mtu(MTU)
        .mtu_discovery_config(None)
        .initial_rtt(Duration::from_secs(1))
        .keep_alive_interval(Some(Duration::from_secs(15)))
        .max_idle_timeout(Some(
            Duration::from_secs(120)
                .try_into()
                .expect("valid idle timeout"),
        ))
        .stream_receive_window(quinn::VarInt::from_u32(1 << 20))
        .receive_window(quinn::VarInt::from_u32(4 << 20))
        .send_window(4 << 20);
    config
}

/// constructs a quinn endpoint for a given `VeilidSocket`
fn endpoint(
    socket: VeilidSocket,
    server: Option<quinn::ServerConfig>,
) -> Result<Endpoint, QuicError> {
    Ok(Endpoint::new_with_abstract_socket(
        endpoint_config(),
        server,
        Arc::new(socket),
        Arc::new(quinn::TokioRuntime),
    )?)
}

/// constructs a quinn server endpoint over a veilid socket.
pub(crate) fn server_endpoint(socket: VeilidSocket) -> Result<Endpoint, QuicError> {
    endpoint(
        socket,
        Some(tls::server_config(Arc::new(transport_config()))?),
    )
}

/// constructs a quinn client endpoint over a veilid socket.
pub(crate) fn client_endpoint(socket: VeilidSocket) -> Result<Endpoint, QuicError> {
    let mut endpoint = endpoint(socket, None)?;
    endpoint.set_default_client_config(tls::client_config(Arc::new(transport_config()))?);
    Ok(endpoint)
}

/// start the quic handshake to the peer.
pub(crate) fn connect(endpoint: &Endpoint) -> Result<quinn::Connecting, QuicError> {
    Ok(endpoint.connect(FAKE_ADDRESS, SERVER_NAME)?)
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub(crate) enum QuicError {
    #[error(transparent)]
    Connect(#[from] quinn::ConnectError),
    #[error("could not generate a self-signed certificate: {0}")]
    Cert(#[from] rcgen::Error),
    #[error(transparent)]
    Tls(#[from] rustls::Error),
    #[error(transparent)]
    CipherSuite(#[from] quinn::crypto::rustls::NoInitialCipherSuite),
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use quinn::AsyncUdpSocket;
    use quinn::udp::Transmit;
    use std::io;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Wake};
    use tokio::io::{AsyncReadExt, AsyncWriteExt, copy_bidirectional, duplex};
    use tokio::sync::mpsc;

    /// wires quic packets between two sockets, standing in for veilid.
    async fn relay(mut from: mpsc::Receiver<Bytes>, to: mpsc::Sender<Bytes>) {
        while let Some(packet) = from.recv().await {
            if to.send(packet).await.is_err() {
                break;
            }
        }
    }

    fn linked() -> (Endpoint, Endpoint) {
        let (server_socket, server_out, server_in) = VeilidSocket::channel(64, 64);
        let (client_socket, client_out, client_in) = VeilidSocket::channel(64, 64);
        tokio::spawn(relay(client_out, server_in));
        tokio::spawn(relay(server_out, client_in));
        (
            server_endpoint(server_socket).expect("server endpoint"),
            client_endpoint(client_socket).expect("client endpoint"),
        )
    }

    /// a ready-to-use server and client pair.
    async fn connected() -> (quinn::Connection, quinn::Connection) {
        let (server, client) = linked();
        let server_task = tokio::spawn(async move {
            server
                .accept()
                .await
                .expect("accept")
                .await
                .expect("connect")
        });
        let client_conn = connect(&client).expect("connect").await.expect("connected");
        (server_task.await.expect("server task"), client_conn)
    }

    #[tokio::test]
    async fn handshake_and_half_close() {
        let (server_conn, client_conn) = connected().await;

        let server_task = tokio::spawn(async move {
            let (send, recv) = server_conn.accept_bi().await.expect("accept_bi");
            let mut link = tokio::io::join(recv, send);
            let mut buf = [0u8; 64];
            loop {
                let n = link.read(&mut buf).await.expect("read");
                if n == 0 {
                    break;
                }
                link.write_all(&buf[..n]).await.expect("write");
            }
            link.shutdown().await.expect("shutdown");
            // keep the connection alive until the client has read the echo
            server_conn.closed().await;
        });

        let (send, recv) = client_conn.open_bi().await.expect("open_bi");
        let mut link = tokio::io::join(recv, send);

        // half-close: finish our write side, keep reading.
        link.write_all(b"hello").await.expect("write");
        link.shutdown().await.expect("shutdown");

        let mut echoed = Vec::new();
        link.read_to_end(&mut echoed).await.expect("read");
        assert_eq!(echoed, b"hello");

        client_conn.close(0u32.into(), b"");
        server_task.await.expect("server task");
    }

    #[tokio::test]
    async fn copy_bidirectional_preserves_half_close() {
        let (server_conn, client_conn) = connected().await;

        let server_task = tokio::spawn(async move {
            let (send, recv) = server_conn.accept_bi().await.expect("accept_bi");
            let mut link = tokio::io::join(recv, send);
            let (mut local, mut app) = duplex(1024);
            let copy = tokio::spawn(async move { copy_bidirectional(&mut link, &mut local).await });

            let mut request = Vec::new();
            app.read_to_end(&mut request).await.expect("read");
            assert_eq!(request, b"ping");
            app.write_all(b"pong").await.expect("write");
            app.shutdown().await.expect("shutdown");

            copy.await.expect("copy task").expect("copy");
        });

        let (send, recv) = client_conn.open_bi().await.expect("open_bi");
        let mut link = tokio::io::join(recv, send);
        let (mut local, mut app) = duplex(1024);
        let copy = tokio::spawn(async move { copy_bidirectional(&mut link, &mut local).await });

        app.write_all(b"ping").await.expect("write");
        app.shutdown().await.expect("shutdown");

        let mut response = Vec::new();
        app.read_to_end(&mut response).await.expect("read");
        assert_eq!(response, b"pong");

        copy.await.expect("copy task").expect("copy");
        server_task.await.expect("server task");
    }

    struct FlagWake(AtomicBool);

    impl Wake for FlagWake {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn poller_waits_for_a_slot_and_is_woken() {
        let (socket, mut outbound, _inbound) = VeilidSocket::channel(1, 1);
        let socket = Arc::new(socket);

        let payload = [7u8; 8];
        let transmit = Transmit {
            destination: FAKE_ADDRESS,
            ecn: None,
            contents: &payload,
            segment_size: None,
            src_ip: None,
        };

        // fill the one slot
        socket.try_send(&transmit).expect("first send");

        // the queue is full: WouldBlock, and nothing more is stored
        let err = socket.try_send(&transmit).expect_err("full");
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);
        assert_eq!(outbound.len(), 1);

        let mut poller = socket.clone().create_io_poller();
        let flag = Arc::new(FlagWake(AtomicBool::new(false)));
        let waker = std::task::Waker::from(Arc::clone(&flag));
        let mut cx = Context::from_waker(&waker);

        assert!(poller.as_mut().poll_writable(&mut cx).is_pending());
        assert!(!flag.0.load(Ordering::SeqCst));

        // drain the slot: quinn must be woken
        outbound.try_recv().expect("packet");
        assert!(flag.0.load(Ordering::SeqCst));

        assert!(poller.as_mut().poll_writable(&mut cx).is_ready());
    }
}
