//! bidirectional byte stream for an active connection

use std::sync::Arc;

use arc_swap::ArcSwap;
use bytes::Bytes;
use skirt_node::Node;
use veilid_core::{RouteId, Target};

use crate::codec::Codec;
use crate::session::SessionId;
use crate::veilid::error::Error as VeilidError;
use crate::wire::Message;

#[derive(Clone)]
pub struct Stream {
    node: Node,
    session: SessionId,
    /// where to send frames. swapped on a route change.
    target: Arc<ArcSwap<RouteId>>,
    // make sure the receiver doesn't accidentally get cloned
    // because (quoting the flume docs):
    // > Cloning the receiver does not turn this channel into a broadcast channel.
    // > Each message will only be received by a single receiver.
    incoming: Arc<flume::Receiver<Bytes>>,
}

impl Stream {
    pub(crate) fn new(
        node: Node,
        session: SessionId,
        target: Arc<ArcSwap<RouteId>>,
        incoming: flume::Receiver<Bytes>,
    ) -> Self {
        Self {
            node,
            session,
            target,
            incoming: Arc::new(incoming),
        }
    }

    pub(crate) fn id(&self) -> &SessionId {
        &self.session
    }

    /// sends one chunk to the other end of the session.
    pub async fn send(&self, bytes: Bytes) -> Result<(), VeilidError> {
        let target = self.target.load_full();
        self.node
            .routing_context()?
            .app_message(
                Target::RouteId((*target).clone()),
                Message::Frame {
                    session: self.session.as_bytes().clone(),
                    datagram: bytes,
                }
                .encode()?,
            )
            .await?;
        Ok(())
    }

    /// next chunk from the other end, or `None` once the session ends.
    pub async fn recv(&self) -> Option<Bytes> {
        self.incoming.recv_async().await.ok()
    }

    /// tells the other end the session is over.
    pub(crate) async fn goodbye(&self) {
        let target = self.target.load_full();
        let goodbye = Message::Goodbye {
            session: self.session.as_bytes().clone(),
        };
        if let Ok(bytes) = goodbye.encode()
            && let Ok(context) = self.node.routing_context()
            && let Err(e) = context
                .app_message(Target::RouteId((*target).clone()), bytes)
                .await
        {
            tracing::debug!(error = %e, "goodbye not delivered");
        }
    }
}
