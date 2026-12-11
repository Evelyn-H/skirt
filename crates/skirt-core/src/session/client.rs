//! the client side of a skirt session.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock, Weak};

use arc_swap::ArcSwap;
use bytes::Bytes;
use skirt_node::{Node, NodeError, UpdateHandler};
use veilid_core::tools::spawn::spawn_detached;
use veilid_core::{
    RouteId, VeilidAPIError, VeilidAppMessage, VeilidRouteChange, VeilidValueChange,
};

use crate::codec::Codec;
use crate::session::{FRAME_QUEUE_SIZE, SessionError, SessionId, Stream};
use crate::veilid::dht::ServiceReader;
use crate::veilid::error::Error as VeilidError;
use crate::veilid::keys;
use crate::veilid::route::{OwnedRoute, RemoteRoute};
use crate::wire::{Message, Reply, Request};

/// a client to connect to a skirt server.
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
    // (if this becomes a problem, try parking lot or the tokio async rwlock)
    services: RwLock<HashMap<keys::Address, ServiceReader>>,
    /// all active sessions
    sessions: RwLock<HashMap<SessionId, ActiveSession>>,
}

struct ActiveSession {
    /// remote service address
    address: keys::Address,
    /// currently active remote route
    remote_route: Arc<ArcSwap<RouteId>>,
    /// currently active local route
    local_route: OwnedRoute,
    // channel sender for bytes coming from the server
    incoming: flume::Sender<Bytes>,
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
    pub async fn connect(&self, address: keys::Address) -> Result<ClientSession, ClientError> {
        // check if we're already connected to this service
        let known = self
            .inner
            .services
            .read()
            .expect("client table poisoned")
            .get(&address)
            .cloned();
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
                .expect("client table poisoned")
                .insert(address.clone(), service.clone());
            service
        };

        // get the currently live route for this service from the record
        let service_route = service.read().await?;
        // allocate a new local route for this connection
        let local_route = OwnedRoute::alloc(&self.inner.node).await?;
        // and send out the request to connect :)
        let id = match self.hello(&service_route, &local_route).await {
            Ok(id) => id,
            Err(e) => {
                // make sure we free our local route if we failed to connect
                local_route.release(&self.inner.node);
                // :'(
                return Err(e);
            }
        };

        // wrap it in a nice blanket
        let remote_route = Arc::new(ArcSwap::from_pointee(service_route.id().clone()));
        // and create the channel that will hold incoming frames from the service
        let (incoming, receiver) = flume::bounded(FRAME_QUEUE_SIZE);
        // <3
        self.inner
            .sessions
            .write()
            .expect("client table poisoned")
            .insert(
                id.clone(),
                ActiveSession {
                    address,
                    remote_route: Arc::clone(&remote_route),
                    local_route,
                    incoming,
                },
            );
        tracing::info!(session = ?id.as_bytes(), "session established");

        let stream = Stream::new(self.inner.node.clone(), id, remote_route, receiver);
        Ok(ClientSession {
            client: self.clone(),
            stream,
        })
    }

    /// initiate a connection to the remote service.
    async fn hello(
        &self,
        service_route: &RemoteRoute,
        local_route: &OwnedRoute,
    ) -> Result<SessionId, ClientError> {
        let hello = Request::Hello {
            route: Bytes::copy_from_slice(local_route.blob()),
        };
        let reply = self
            .inner
            .node
            .routing_context()?
            .app_call(
                veilid_core::Target::RouteId(service_route.id().clone()),
                hello.encode()?,
            )
            .await?;
        match Reply::decode(&reply)? {
            Reply::Welcome { session } => Ok(SessionId::from_bytes(session)?),
            other => Err(ClientError::Rejected(other)),
        }
    }

    /// remove session and free the local route.
    fn goodbye(&self, id: &SessionId) {
        let Some(live) = self
            .inner
            .sessions
            .write()
            .expect("client table poisoned")
            .remove(id)
        else {
            tracing::warn!("tried to disconnect from nonexistent session");
            return;
        };
        live.local_route.release(&self.inner.node);
        tracing::debug!("local route released");
    }

    /// re-reads a service's published route and updates session.
    ///
    /// reads a local copy, since we're watching the record this should always be fresh
    async fn refresh_service(&self, address: keys::Address) {
        let reader = self
            .inner
            .services
            .read()
            .expect("client table poisoned")
            .get(&address)
            .cloned();
        let Some(reader) = reader else {
            return;
        };

        let route = match reader.read().await {
            Ok(route) => route,
            Err(e) => {
                tracing::warn!(error = %e, %address, "could not resolve service route");
                return;
            }
        };

        let target = route.id().clone();
        // in theory there should only be one, but yknow
        for live in self
            .inner
            .sessions
            .read()
            .expect("client table poisoned")
            .values()
        {
            if live.address == address {
                live.remote_route.store(Arc::new(target.clone()));
                tracing::info!(%address, route = %target, "service route refreshed");
            }
        }
    }

    /// the session's own route died: allocate a new one and tell the service.
    async fn recover_route(&self, id: SessionId) {
        if let Err(e) = self.try_recover_route(&id).await {
            tracing::warn!(error = %e, session = ?id.as_bytes(), "session route update failed");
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
            .expect("client table poisoned")
            .get(id)
            .map(|live| Arc::clone(&live.remote_route))
            .ok_or(SessionError::NoRoute)?;

        // allocate a new local route
        let route = OwnedRoute::alloc(&self.inner.node).await?;
        // and send it to the remote service
        if let Err(e) = self.route_update(id, &target, &route).await {
            // server rejected us, free the local route
            route.release(&self.inner.node);
            return Err(e);
        }

        // yay! now update our local route
        let mut sessions = self.inner.sessions.write().expect("client table poisoned");
        if let Some(live) = sessions.get_mut(id) {
            live.local_route = route;
            tracing::info!(session = ?id.as_bytes(), route = %live.local_route.id(), "session route updated");
            Ok(())
        } else {
            drop(sessions);
            tracing::error!(session = ?id.as_bytes(), "failed to get write lock while updating local route");
            // sad girl hours
            route.release(&self.inner.node);
            Ok(())
        }
    }

    /// send out a new local route to the remote service
    async fn route_update(
        &self,
        id: &SessionId,
        target: &Arc<ArcSwap<RouteId>>,
        route: &OwnedRoute,
    ) -> Result<(), ClientError> {
        let request = Request::RouteUpdate {
            session: id.as_bytes().clone(),
            route: Bytes::copy_from_slice(route.blob()),
        }
        .encode()?;

        let reply = self
            .inner
            .node
            .routing_context()?
            .app_call(
                veilid_core::Target::RouteId((*target.load_full()).clone()),
                request,
            )
            .await?;

        match Reply::decode(&reply)? {
            Reply::Ack => Ok(()),
            other => Err(ClientError::Rejected(other)),
        }
    }
}

/// a handle to one live session. getting one is [`Client::connect`].
#[derive(Clone)]
pub struct ClientSession {
    client: Client,
    stream: Stream,
}

impl ClientSession {
    /// the bytes stream for this session.
    pub fn stream(&self) -> &Stream {
        &self.stream
    }

    /// says goodbye and frees our route.
    /// explicit rather than `Drop`: both steps are async.
    pub async fn close(self) {
        // this looks silly.
        // it feels a tad gross to have a reference to the client in here to begin with.
        // well, maybe some day
        self.stream.goodbye().await;
        self.client.goodbye(self.stream.id());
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
        let Ok(message) = Message::decode(message.message()) else {
            return;
        };

        match message {
            Message::Frame { session, datagram } => {
                if let Ok(id) = SessionId::from_bytes(session) {
                    let sessions = client.inner.sessions.read().expect("client table poisoned");
                    if let Some(live) = sessions.get(&id) {
                        live.incoming.try_send(datagram).unwrap_or_else(
                            |e| tracing::warn!(error = ?e, "failed to enqueue frame into channel"),
                        );
                    } else {
                        tracing::warn!("no session for incoming frame");
                    }
                }
            }
            Message::Goodbye { session } => {
                if let Ok(id) = SessionId::from_bytes(session) {
                    client.goodbye(&id);
                }
            }
        }
    }

    fn value_change(&self, change: &VeilidValueChange) {
        let Some(client) = self.client() else {
            tracing::warn!("failed to upgrade client arc in event handler");
            return;
        };
        if change.count == 0 || change.subkeys.is_empty() {
            tracing::warn!(record = %change.key, "received empty value change from watch");
            return;
        }

        let address = keys::Address::from_veilid(change.key.clone());
        if !client
            .inner
            .services
            .read()
            .expect("client table poisoned")
            .contains_key(&address)
        {
            tracing::warn!(address = %address, "received value change for disconnected service");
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

        // our own session route died: replace it and tell the service
        for route in &change.dead_routes {
            let session = client
                .inner
                .sessions
                .read()
                .expect("client table poisoned")
                .iter()
                .find_map(|(id, live)| (live.local_route.id() == route).then(|| id.clone()));
            if let Some(id) = session {
                tracing::info!(route = %route, "session route died");
                let client = client.clone();
                spawn_detached("session_route_update", async move {
                    client.recover_route(id).await;
                });
            }
        }

        // an imported service route died, refresh it
        for route in &change.dead_remote_routes {
            let addresses: HashSet<keys::Address> = client
                .inner
                .sessions
                .read()
                .expect("client table poisoned")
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
    }
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ClientError {
    #[error(transparent)]
    Veilid(#[from] VeilidError),
    #[error(transparent)]
    Session(#[from] SessionError),
    #[error("the service refused the session: {0:?}")]
    Rejected(Reply),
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
