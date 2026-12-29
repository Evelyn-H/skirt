//! outbound quic endpoint to a veilid route.

use std::sync::Arc;

use arc_swap::ArcSwap;
use bytes::Bytes;
use quinn::Endpoint;
use tokio::sync::mpsc;
use veilid_core::tools::spawn_detached;
use veilid_core::{RouteId, RoutingContext, Sequencing, Target};

use crate::codec::Codec;
use crate::quic::{self, AbstractSocket, QuicError};
use crate::session::{OUTBOUND_QUEUE_SIZE, SessionId};
use crate::veilid::Node;
use crate::veilid::error::VeilidError;
use crate::wire::Message;

/// sequencing for our safety route for outgoing data.
/// unordered is ideal to let quic take as much control as possible,
/// avoiding double retransmission logic from underlying tcp connections.
/// (private routes for incoming data use a different sequencing, see: [`crate::veilid::route::ROUTE_SEQUENCING`])
///
/// as of 0.6.0, veilid's automatic unordered safety route selection is unreliable
/// (untested routes picked, frequent allocation failures, connectivity issues),
/// so we use ordered until that is fixed.
// pub const FRAME_SEQUENCING: Sequencing = Sequencing::PreferUnordered;
pub const FRAME_SEQUENCING: Sequencing = Sequencing::PreferOrdered;

/// links a quic endpoint to a remove veilid route,
/// sending all frames put on the receiver over veilid to the other end.
#[derive(Clone)]
pub(crate) struct Link {
    inner: Arc<Inner>,
    endpoint: Endpoint,
}

struct Inner {
    rc: RoutingContext,
    session: SessionId,
    /// where to send frames. swapped on a route change.
    target: Arc<ArcSwap<RouteId>>,
}

impl Link {
    /// server side link: a quic server endpoint over the session's inbound channel.
    pub(crate) fn server(
        node: &Node,
        session: SessionId,
        target: Arc<ArcSwap<RouteId>>,
        inbound: mpsc::Receiver<Bytes>,
    ) -> Result<Self, QuicError> {
        Self::with_endpoint(node, session, target, inbound, quic::server_endpoint)
    }

    /// client side link: a quic client endpoint over the session's inbound channel.
    pub(crate) fn client(
        node: &Node,
        session: SessionId,
        target: Arc<ArcSwap<RouteId>>,
        inbound: mpsc::Receiver<Bytes>,
    ) -> Result<Self, QuicError> {
        Self::with_endpoint(node, session, target, inbound, quic::client_endpoint)
    }

    fn with_endpoint(
        node: &Node,
        session: SessionId,
        target: Arc<ArcSwap<RouteId>>,
        inbound: mpsc::Receiver<Bytes>,
        endpoint: fn(AbstractSocket) -> Result<Endpoint, QuicError>,
    ) -> Result<Self, QuicError> {
        let rc = node.routing_context_with(FRAME_SEQUENCING)?;
        let (socket, outbound) = AbstractSocket::new(inbound, OUTBOUND_QUEUE_SIZE);
        let endpoint = endpoint(socket)?;
        Ok(Self::start(rc, session, target, endpoint, outbound))
    }

    fn start(
        rc: RoutingContext,
        session: SessionId,
        target: Arc<ArcSwap<RouteId>>,
        endpoint: Endpoint,
        outbound: mpsc::Receiver<Bytes>,
    ) -> Self {
        let inner = Arc::new(Inner {
            rc,
            session,
            target,
        });
        // the pump task shouldn't hold the endpoint to avoid lifetime shenanigans.
        let pump = Arc::clone(&inner);
        spawn_detached("frame_pump", async move { pump.run(outbound).await });
        Self { inner, endpoint }
    }

    pub(crate) fn id(&self) -> &SessionId {
        &self.inner.session
    }

    /// waits for the peer's connection and completes the quic handshake (server side).
    pub(crate) async fn accept(&self) -> Result<quinn::Connection, QuicError> {
        let started = std::time::Instant::now();
        tracing::info!(session = %self.id(), "waiting for quic connection");
        let Some(incoming) = self.endpoint.accept().await else {
            return Err(QuicError::Closed);
        };
        tracing::info!(
            session = %self.id(),
            elapsed_ms = started.elapsed().as_millis(),
            "quic first packet received"
        );
        let conn = incoming.await?;
        tracing::info!(
            session = %self.id(),
            elapsed_ms = started.elapsed().as_millis(),
            "quic handshake completed"
        );
        Ok(conn)
    }

    /// asks the service at the other end to connect (client side).
    pub(crate) async fn connect(&self) -> Result<quinn::Connection, QuicError> {
        let started = std::time::Instant::now();
        tracing::info!(session = %self.id(), "quic handshake starting");
        let conn = quic::connect(&self.endpoint)?.await?;
        tracing::info!(
            session = %self.id(),
            elapsed_ms = started.elapsed().as_millis(),
            "quic handshake completed"
        );
        Ok(conn)
    }

    /// it's so over.
    pub(crate) async fn goodbye(&self) {
        self.inner.goodbye().await;
    }
}

impl Inner {
    /// drains quinn packets by sending them over veilid.
    async fn run(self: Arc<Self>, mut outbound: mpsc::Receiver<Bytes>) {
        while let Some(datagram) = outbound.recv().await {
            if let Err(e) = self.send(datagram).await {
                // likely the peer's route is being replaced.
                // we can just drop the frame and let quic deal with the loss.
                tracing::info!(error = %e, session = %self.session, "send failed, frame dropped");
            }
        }
    }

    /// sends one frame over a veilid `app_message`.
    async fn send(&self, datagram: Bytes) -> Result<(), VeilidError> {
        let target = self.target.load_full();
        tracing::debug!(
            session = %self.session,
            route = %*target,
            len = datagram.len(),
            "quic frame sent"
        );
        self.rc
            .app_message(
                Target::RouteId((*target).clone()),
                Message::Frame {
                    session: self.session.as_bytes().clone(),
                    datagram,
                }
                .encode()?,
            )
            .await?;
        Ok(())
    }

    /// so long...
    async fn goodbye(&self) {
        let target = self.target.load_full();
        let goodbye = Message::Goodbye {
            session: self.session.as_bytes().clone(),
        };
        if let Ok(bytes) = goodbye.encode()
            && let Err(e) = self
                .rc
                .app_message(Target::RouteId((*target).clone()), bytes)
                .await
        {
            tracing::debug!(error = %e, "goodbye not delivered");
        }
    }
}
