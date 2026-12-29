//! the client side of a skirt session.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock, Weak};

use arc_swap::ArcSwap;
use bytes::Bytes;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;
use veilid_core::tools::parking_lot::RwLock;
use veilid_core::tools::spawn::spawn_detached;
use veilid_core::{
    RouteId, VeilidAPIError, VeilidAppMessage, VeilidRouteChange, VeilidValueChange,
};

use crate::codec::Codec;
use crate::keys::Address;
use crate::quic::QuicError;
use crate::session::{FRAME_QUEUE_SIZE, FRAME_SEQUENCING, Link, SessionError, SessionId};
use crate::veilid::dht::ServiceReader;
use crate::veilid::error::VeilidError;
use crate::veilid::retry::{RetryPolicy, with_retry};
use crate::veilid::route::OwnedRoute;
use crate::veilid::{Node, NodeError, UpdateHandler};
use crate::wire::{Message, RejectionReason, Reply, Request};

/// skirt client
///
/// - a single client can connect to many services running on different skirt servers.
/// - instantating more than one client is unsupported.
/// - a new local route is allocated for each remote service to avoid different services correlating traffic patterns.
#[derive(Clone)]
pub struct Client {
    inner: Arc<Inner>,
}

struct Inner {
    node: Node,
    /// one open record with a watch for each connected service.
    /// behind an rwlock to keep many parallel reads fast.
    services: RwLock<HashMap<Address, ServiceReader>>,
    /// all active sessions
    sessions: RwLock<HashMap<SessionId, ActiveSession>>,
}

struct ActiveSession {
    /// remote service address
    address: Address,
    /// currently active remote route
    remote_route: Arc<ArcSwap<RouteId>>,
    /// currently active local route
    local_route: OwnedRoute,
    /// the quic connection, once the handshake completes. closed when the
    /// session is removed.
    connection: OnceLock<quinn::Connection>,
    // channel sender for bytes coming from the server
    incoming: mpsc::Sender<Bytes>,
}

impl Client {
    /// instantiates the client.
    pub fn new(node: Node) -> Self {
        let client = Self {
            inner: Arc::new(Inner {
                node,
                services: RwLock::new(HashMap::new()),
                sessions: RwLock::new(HashMap::new()),
            }),
        };
        let weak = Arc::downgrade(&client.inner);
        client
            .inner
            .node
            .add_update_handler(Handler { client: weak });
        client
    }

    /// connect to a service at a given address.
    pub async fn connect(&self, address: Address) -> Result<ClientSession, ClientError> {
        // check if we're already connected to this service
        let known = self.inner.services.read().get(&address).cloned();
        let service = if let Some(service) = known {
            // and no need to do anything if we are
            service
        } else {
            // open and watch the record for this service
            // the check-then-insert here spans an await,
            // but the record open and watch in `ServiceReader::open` are idempotent so we're fine.
            let service = ServiceReader::open(&self.inner.node, address.clone()).await?;
            self.inner
                .services
                .write()
                .insert(address.clone(), service.clone());
            service
        };

        // get the currently live route for this service from the record
        let service_route = service.import().await?;
        // allocate a new local route for this connection
        let local_route = OwnedRoute::alloc(&self.inner.node).await?;
        // and send out the request to connect :)
        let id = self.hello(&service_route, &local_route).await?;

        let remote_route = Arc::new(ArcSwap::from_pointee(service_route.clone()));
        // create the channel that will hold incoming frames from the service
        let (incoming, receiver) = mpsc::channel(FRAME_QUEUE_SIZE);
        // <3
        // inserted before the handshake to ensure frames can actually arrive.
        self.inner.sessions.write().insert(
            id.clone(),
            ActiveSession {
                address: address.clone(),
                remote_route: remote_route.clone(),
                local_route,
                connection: OnceLock::new(),
                incoming,
            },
        );
        let link = match Link::client(&self.inner.node, id.clone(), remote_route.clone(), receiver)
        {
            Ok(link) => link,
            Err(e) => {
                // could not set up quic: free our local route
                self.goodbye(&id);
                return Err(e.into());
            }
        };
        let connection = match link.connect().await {
            Ok(connection) => connection,
            Err(e) => {
                // handshake failed: tell the service and free our local route
                link.goodbye().await;
                self.goodbye(&id);
                return Err(e.into());
            }
        };
        // record the connection so goodbye can close it
        let live = self.inner.sessions.write();
        let Some(session) = live.get(&id) else {
            tracing::debug!(session = %id, "session closed during quic handshake");
            // the session was torn down while the handshake was in flight
            drop(live);
            connection.close(0u32.into(), b"");
            return Err(SessionError::NoRoute.into());
        };
        let _ = session.connection.set(connection.clone());
        drop(live);
        tracing::info!(
            %address,
            session = %id,
            route = %service_route,
            "session established"
        );

        Ok(ClientSession {
            client: self.clone(),
            link,
            connection,
        })
    }

    /// initiate a connection to the remote service.
    async fn hello(
        &self,
        service_route: &RouteId,
        local_route: &OwnedRoute,
    ) -> Result<SessionId, ClientError> {
        let request = Request::Hello {
            route: Bytes::copy_from_slice(local_route.blob()),
        };
        match self.call("hello", service_route, &request).await? {
            Reply::Welcome { session } => Ok(SessionId::from_bytes(session)?),
            Reply::Rejected { reason } => {
                Err(ClientError::Rejected(RejectionReason::from_u16(reason)))
            }
            other @ Reply::Ack => Err(ClientError::UnexpectedReply(other)),
        }
    }

    /// remove session and free the local route.
    fn goodbye(&self, id: &SessionId) {
        let Some(live) = self.inner.sessions.write().remove(id) else {
            tracing::debug!(session = %id, "session already gone");
            return;
        };
        if let Some(connection) = live.connection.get() {
            connection.close(0u32.into(), b"");
        }
        drop(live);
    }

    /// re-reads a service's published route and updates session.
    /// since we're watching the record this should always be fresh
    async fn refresh_service(&self, address: Address) {
        let reader = self.inner.services.read().get(&address).cloned();
        let Some(reader) = reader else {
            return;
        };

        let route = match reader.import().await {
            Ok(route) => route,
            Err(e) => {
                tracing::warn!(error = %e, %address, "could not resolve service route");
                return;
            }
        };

        // in theory there should only be one, but yknow
        for (id, live) in self.inner.sessions.read().iter() {
            if live.address == address {
                live.remote_route.store(Arc::new(route.clone()));
                tracing::info!(%address, session = %id, route = %route, "service route refreshed");
            }
        }
    }

    /// the session's own route died: allocate a new one and tell the service.
    async fn recover_route(&self, id: SessionId) {
        if let Err(e) = self.try_recover_route(&id).await {
            tracing::warn!(error = %e, session = %id, "session route update failed");
            // TODO: what do we do here?
            // retry?
            // do we do anything at all?
        }
    }

    async fn try_recover_route(&self, id: &SessionId) -> Result<(), ClientError> {
        let target = self
            .inner
            .sessions
            .read()
            .get(id)
            .map(|live| Arc::clone(&live.remote_route))
            .ok_or(SessionError::NoRoute)?;

        // allocate a new local route
        // the superseded route is released when it is dropped.
        let route = OwnedRoute::alloc(&self.inner.node).await?;
        // and send it to the remote service
        self.route_update(id, &target, &route).await?;

        // yay! now update our local route
        let mut sessions = self.inner.sessions.write();
        if let Some(live) = sessions.get_mut(id) {
            live.local_route = route;
            tracing::info!(session = %id, route = %live.local_route.id(), "session route updated");
            Ok(())
        } else {
            drop(sessions);
            tracing::debug!(session = %id, "session closed while updating local route");
            // sad girl hours
            Ok(())
        }
    }

    /// notifies remote service of our new local route
    async fn route_update(
        &self,
        id: &SessionId,
        target: &Arc<ArcSwap<RouteId>>,
        route: &OwnedRoute,
    ) -> Result<(), ClientError> {
        let request = Request::RouteUpdate {
            session: id.as_bytes().clone(),
            route: Bytes::copy_from_slice(route.blob()),
        };
        match self
            .call("route update", &target.load_full(), &request)
            .await?
        {
            Reply::Ack => Ok(()),
            Reply::Rejected { reason } => {
                Err(ClientError::Rejected(RejectionReason::from_u16(reason)))
            }
            other @ Reply::Welcome { .. } => Err(ClientError::UnexpectedReply(other)),
        }
    }

    /// sends a request to a route and decodes the reply.
    async fn call(
        &self,
        label: &str,
        target: &RouteId,
        request: &Request,
    ) -> Result<Reply, ClientError> {
        let request = request.encode()?;
        let context = self.inner.node.routing_context_with(FRAME_SEQUENCING)?;
        let reply = with_retry(label, RetryPolicy::RPC, || {
            context.app_call(
                veilid_core::Target::RouteId(target.clone()),
                request.clone(),
            )
        })
        .await
        .inspect_err(|e| tracing::info!(label, route = %target, error = %e, "request failed"))?;
        Ok(Reply::decode(&reply)?)
    }
}

#[derive(Clone)]
pub struct ClientSession {
    client: Client,
    link: Link,
    connection: quinn::Connection,
}

impl ClientSession {
    pub fn connection(&self) -> &quinn::Connection {
        &self.connection
    }

    pub async fn close(self) {
        // this looks silly.
        // it feels a tad gross to have a reference to the client in here to begin with.
        // well, maybe some day we can rethink this
        self.link.goodbye().await;
        self.client.goodbye(self.link.id());
    }
}

/// veilid event handler for the client.
struct Handler {
    client: Weak<Inner>,
}

impl Handler {
    fn client(&self) -> Option<Client> {
        self.client.upgrade().map(|inner| Client { inner })
    }
}

impl UpdateHandler for Handler {
    fn app_message(&self, message: &VeilidAppMessage) {
        let Some(client) = self.client() else {
            tracing::warn!("failed to upgrade client arc in event handler");
            return;
        };
        // drop malformed messages
        let message = match Message::decode(message.message()) {
            Ok(message) => message,
            Err(e) => {
                tracing::debug!(error = %e, "dropping undecodable message");
                return;
            }
        };

        match message {
            Message::Frame { session, datagram } => {
                let id = match SessionId::from_bytes(session) {
                    Ok(id) => id,
                    Err(e) => {
                        tracing::debug!(error = %e, "frame with invalid session id");
                        return;
                    }
                };
                let sessions = client.inner.sessions.read();
                let Some(live) = sessions.get(&id) else {
                    tracing::debug!(session = %id, "frame for unknown session");
                    return;
                };
                tracing::debug!(session = %id, len = datagram.len(), "quic frame received");
                match live.incoming.try_send(datagram) {
                    Ok(()) => {}
                    Err(TrySendError::Full(_)) => {
                        tracing::warn!(session = %id, "frame queue full, dropping frame");
                    }
                    Err(TrySendError::Closed(_)) => {
                        tracing::debug!(session = %id, "frame for closed session");
                    }
                }
            }
            Message::Goodbye { session } => match SessionId::from_bytes(session) {
                Ok(id) => client.goodbye(&id),
                Err(e) => tracing::debug!(error = %e, "goodbye with invalid session id"),
            },
        }
    }

    fn value_change(&self, change: &VeilidValueChange) {
        let Some(client) = self.client() else {
            tracing::warn!("failed to upgrade client arc in event handler");
            return;
        };
        // a dead watch reports count == 0 or no subkeys.
        if change.count == 0 || change.subkeys.is_empty() {
            tracing::debug!(record = %change.key, "received empty value change from watch");
            return;
        }

        let address = Address::from_veilid(change.key.clone());
        if !client.inner.services.read().contains_key(&address) {
            tracing::debug!(address = %address, "received value change for disconnected service");
            return;
        }
        spawn_detached("service_route_refresh", async move {
            client.refresh_service(address).await;
        });
    }

    fn route_change(&self, change: &VeilidRouteChange) {
        let Some(client) = self.client() else {
            return;
        };
        let dead_routes = change.dead_routes.clone();
        let dead_remote_routes = change.dead_remote_routes.clone();
        spawn_detached("route_change", async move {
            // our own session route died: replace it and tell the service
            for route in &dead_routes {
                let session =
                    client.inner.sessions.read().iter().find_map(|(id, live)| {
                        (live.local_route.id() == route).then(|| id.clone())
                    });
                if let Some(id) = session {
                    tracing::info!(session = %id, route = %route, "session route died");
                    let client = client.clone();
                    spawn_detached("session_route_update", async move {
                        client.recover_route(id).await;
                    });
                }
            }

            // an imported service route died, refresh it.
            // releasing an imported route pushes it onto dead_remote_routes too,
            // so only routes still held by a session are refreshed.
            for route in &dead_remote_routes {
                let addresses: HashSet<Address> = client
                    .inner
                    .sessions
                    .read()
                    .values()
                    .filter(|live| live.remote_route.load_full().as_ref() == route)
                    .map(|live| live.address.clone())
                    .collect();
                for address in addresses {
                    tracing::info!(route = %route, %address, "service route died, refreshing");
                    let client = client.clone();
                    spawn_detached("service_route_refresh", async move {
                        client.refresh_service(address).await;
                    });
                }
            }
        });
    }
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ClientError {
    #[error(transparent)]
    Veilid(#[from] VeilidError),
    #[error(transparent)]
    Session(#[from] SessionError),
    #[error(transparent)]
    Quic(#[from] QuicError),
    #[error("the service refused the session: {0:?}")]
    Rejected(RejectionReason),
    #[error("unexpected reply from the service: {0:?}")]
    UnexpectedReply(Reply),
}

impl From<NodeError> for ClientError {
    fn from(e: NodeError) -> Self {
        Self::Veilid(e.into())
    }
}

impl From<VeilidAPIError> for ClientError {
    fn from(e: VeilidAPIError) -> Self {
        Self::Veilid(e.into())
    }
}

impl From<crate::codec::CodecError> for ClientError {
    fn from(e: crate::codec::CodecError) -> Self {
        Self::Veilid(e.into())
    }
}

impl From<crate::veilid::retry::RetryError> for ClientError {
    fn from(e: crate::veilid::retry::RetryError) -> Self {
        Self::Veilid(e.into())
    }
}
