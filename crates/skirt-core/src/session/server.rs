//! the server side of a skirt session.
//!
//! one [`Server`] runs many services and connects to many clients.

use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, OnceLock, Weak};

use arc_swap::ArcSwap;
use bytes::Bytes;
use tokio::sync::{Notify, mpsc};
use veilid_core::tools::parking_lot::{Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};
use veilid_core::tools::spawn_detached;
use veilid_core::{RouteId, VeilidAPIError, VeilidAppCall, VeilidAppMessage, VeilidRouteChange};

use crate::codec::{Codec, CodecError};
use crate::config::ServiceSpec;
use crate::keys::Address;
use crate::session::{FRAME_QUEUE_SIZE, Link, SessionError, SessionId};
use crate::spawn_fallible;
use crate::veilid::dht::ServiceWriter;
use crate::veilid::error::VeilidError;
use crate::veilid::{Node, UpdateHandler};
use crate::wire::{Message, RejectionReason, Reply, Request};

/// the per-session handler, spawned for each accepted session.
type ServiceHandler =
    Arc<dyn Fn(quinn::Connection) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

/// wraps a `Fn(quinn::Connection) -> Fut` handler into the stored [`ServiceHandler`] form.
fn wrap_handler<F, Fut, E>(handler: F) -> ServiceHandler
where
    F: Fn(quinn::Connection) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), E>> + Send + 'static,
    E: std::fmt::Display,
{
    Arc::new(move |conn| {
        let fut = handler(conn);
        Box::pin(async move {
            if let Err(e) = fut.await {
                tracing::warn!(error = %e, "error in service handler");
            }
        })
    })
}

/// skirt server
#[derive(Clone)]
pub struct Server {
    inner: Arc<Inner>,
}

struct Inner {
    node: Node,
    /// registered but not yet started services
    pending: Mutex<Vec<PendingService>>,
    /// running services
    services: RwLock<Vec<RunningService>>,
    // live sessions
    sessions: SessionTable,
    /// veilid shutdown signal
    shutdown: Notify,
}

struct PendingService {
    spec: ServiceSpec,
    handler: ServiceHandler,
}

struct RunningService {
    #[allow(dead_code, reason = "make ownership explicit")]
    spec: ServiceSpec,
    writer: Arc<ServiceWriter>,
    handler: ServiceHandler,
}

/// a service that has started, for logging and display.
/// this is distinct from [`ServiceSpec`] to avoid leaking the keypair.
#[derive(Debug, Clone)]
pub struct StartedService {
    name: Option<String>,
    address: Address,
    local: SocketAddr,
}

impl StartedService {
    fn new(name: Option<String>, address: Address, local: SocketAddr) -> Self {
        Self {
            name,
            address,
            local,
        }
    }

    /// service name
    /// None for ephemeral services
    pub fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    /// the service's dht record address.
    /// this is what a client would need to connect to it.
    pub fn address(&self) -> &Address {
        &self.address
    }

    /// the local socket the service exposes over skirt.
    pub fn local(&self) -> SocketAddr {
        self.local
    }
}

impl Server {
    pub fn new(node: Node) -> Self {
        let server = Self {
            inner: Arc::new(Inner {
                node,
                pending: Mutex::new(Vec::new()),
                services: RwLock::new(Vec::new()),
                sessions: SessionTable::new(),
                shutdown: Notify::new(),
            }),
        };
        // register the veilid event handler once for a server.
        server.inner.node.add_update_handler(Handler {
            server: Arc::downgrade(&server.inner),
        });
        server
    }

    /// registers a service to be started by [`Server::start`].
    pub fn register_service<F, Fut, E>(&self, handler: F, spec: ServiceSpec)
    where
        F: Fn(quinn::Connection) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), E>> + Send + 'static,
        E: std::fmt::Display,
    {
        self.inner.pending.lock().push(PendingService {
            spec,
            handler: wrap_handler(handler),
        });
    }

    /// starts all registered services, returning a list of started services for logging.
    /// you must call [`Server::wait_for_shutdown`] afterwards to keep the server alive.
    pub async fn start(&self) -> Result<Vec<StartedService>, ServerError> {
        let pending = std::mem::take(&mut *self.inner.pending.lock());
        let mut started = Vec::with_capacity(pending.len());
        // start all services
        for service in pending {
            let local = service.spec.local();
            let writer = match service.spec.config() {
                Some(config) => ServiceWriter::open(&self.inner.node, config).await?,
                None => ServiceWriter::create(&self.inner.node).await?,
            };
            started.push(StartedService::new(
                service.spec.name().map(str::to_owned),
                writer.address().clone(),
                local,
            ));
            self.inner.services.write().push(RunningService {
                spec: service.spec,
                writer: Arc::new(writer),
                handler: service.handler,
            });
        }
        Ok(started)
    }

    /// waits for veilid shutdown.
    /// must be called after [`Server::start`] to let the server run to completion.
    pub async fn wait_for_shutdown(&self) {
        self.inner.shutdown.notified().await;
    }

    /// spawns a new handler task for a session and cleans up when it's done.
    fn spawn_session(
        &self,
        link: Link,
        handler: &ServiceHandler,
        connection: Arc<OnceLock<quinn::Connection>>,
    ) {
        let id = link.id().clone();
        let handler = Arc::clone(handler);
        let server = self.clone();
        spawn_detached("session", async move {
            let conn = match link.accept().await {
                Ok(conn) => conn,
                Err(e) => {
                    tracing::warn!(error = %e, "quic accept failed");
                    server.forget(&id);
                    return;
                }
            };
            connection.set(conn.clone()).expect("conn set once");
            handler(conn.clone()).await;
            conn.close(0u32.into(), b"");
            link.goodbye().await;
            server.forget(&id);
        });
    }

    /// clean up a session
    fn forget(&self, id: &SessionId) {
        self.inner.sessions.close(id);
    }

    /// finds the running service for a given route.
    /// only used to check the request is for a live service:
    /// once a session exists, frames are demuxed by session id
    /// and the route is never checked, so a late hello for a route that just died is still answered.
    fn service_by_route(&self, route: &RouteId) -> Option<(Arc<ServiceWriter>, ServiceHandler)> {
        let services = self.inner.services.read();
        services
            .iter()
            .find(|s| s.writer.route_id() == *route)
            .map(|s| (Arc::clone(&s.writer), s.handler.clone()))
    }

    fn accept(&self, service_route: &RouteId, route: &Bytes) -> Reply {
        // figure out which server this request is for based on the route it was sent over
        let Some((_, handler)) = self.service_by_route(service_route) else {
            tracing::debug!(route = %service_route, "received hello for an unknown service route");
            return rejected(RejectionReason::NotReady);
        };

        let client_route = match self.inner.node.import_route(route) {
            Ok(route) => route,
            Err(e) => {
                tracing::debug!(error = %e, "bad client route in hello");
                return rejected(RejectionReason::BadRoute);
            }
        };

        let accepted = self.inner.sessions.accept(client_route);

        match accepted {
            SessionAccepted::New {
                id,
                target,
                incoming,
                connection,
            } => {
                let link = match Link::server(&self.inner.node, id.clone(), target, incoming) {
                    Ok(link) => link,
                    Err(e) => {
                        tracing::error!(error = %e, "could not create quic endpoint");
                        self.forget(&id);
                        return rejected(RejectionReason::Unknown);
                    }
                };
                // spawn a new session handler for new sessions only
                self.spawn_session(link, &handler, connection);
                Reply::Welcome {
                    session: id.as_bytes().clone(),
                }
            }
            SessionAccepted::Existing(id) => Reply::Welcome {
                session: id.as_bytes().clone(),
            },
        }
    }

    /// imports a new client route for a given session
    fn update_route(&self, id: &SessionId, route: &Bytes) -> Reply {
        // import the route
        let route = match self.inner.node.import_route(route) {
            Ok(route) => route,
            Err(e) => {
                tracing::debug!(error = %e, "route update: bad client route");
                return rejected(RejectionReason::BadRoute);
            }
        };
        // swap the route in the session table
        match self.inner.sessions.reroute(id, route) {
            Ok(()) => Reply::Ack,
            Err(()) => rejected(RejectionReason::NoSession),
        }
    }

    /// handle a single incoming request
    fn handle(&self, request: Request, service_route: Option<RouteId>) -> Reply {
        match request {
            Request::Hello { route } => {
                let Some(service_route) = service_route else {
                    return rejected(RejectionReason::NotReady);
                };
                self.accept(&service_route, &route)
            }
            Request::RouteUpdate { session, route } => {
                let Ok(id) = SessionId::from_bytes(session) else {
                    return rejected(RejectionReason::InvalidSession);
                };
                self.update_route(&id, &route)
            }
        }
    }

    /// allocate and publish a new route to replace an old (dead) one
    async fn rotate(&self, old: RouteId, writer: Arc<ServiceWriter>) {
        // and then actually rotate
        match writer.rotate().await {
            Ok(()) => tracing::info!(old = %old, new = %writer.route_id(), "service route rotated"),
            Err(e) => tracing::error!(error = %e, route = %old, "service route rotate failed"),
        }
    }
}

fn rejected(reason: RejectionReason) -> Reply {
    Reply::Rejected {
        reason: reason.as_u16(),
    }
}

/// the veilid event handler for the server
struct Handler {
    server: Weak<Inner>,
}

impl Handler {
    fn server(&self) -> Option<Server> {
        self.server.upgrade().map(|inner| Server { inner })
    }
}

impl UpdateHandler for Handler {
    fn app_call(&self, call: &VeilidAppCall) {
        let Some(server) = self.server() else {
            tracing::warn!("failed to upgrade server arc in event handler");
            return;
        };

        // just decode stuff and then throw the actual work into a task
        let request = Request::decode(call.message());
        let id = call.id();
        let route_id = call.route_id().cloned();

        spawn_fallible(
            "app_call_handler",
            async move {
                let reply = match request {
                    Ok(request) => server.handle(request, route_id),
                    Err(crate::codec::CodecError::Version(_)) => {
                        rejected(RejectionReason::VersionMismatch)
                    }
                    Err(_) => rejected(RejectionReason::Unknown),
                };
                let bytes = reply.encode()?;
                // must be answered within veilid's rpc timeout (5s),
                // after which the call can no longer be replied to.
                server.inner.node.api().app_call_reply(id, bytes).await?;
                Ok(())
            },
            |e: ServerError| tracing::warn!(error = %e, "error handling incoming app_call"),
        );
    }

    fn app_message(&self, message: &VeilidAppMessage) {
        let Some(server) = self.server() else {
            tracing::warn!("failed to upgrade server arc in event handler");
            return;
        };
        // just drop any incoming messages that fail to decode
        let Ok(message) = Message::decode(message.message()) else {
            tracing::debug!("failed to decode incoming message");
            return;
        };

        spawn_fallible(
            "app_message_handler",
            async move {
                match message {
                    Message::Frame { session, datagram } => {
                        let id = SessionId::from_bytes(session)?;
                        let delivered = server.inner.sessions.deliver(&id, datagram);
                        if !delivered {
                            tracing::debug!("incoming frame for an unknown session");
                        }
                    }
                    Message::Goodbye { session } => {
                        let id = SessionId::from_bytes(session)?;
                        server.forget(&id);
                    }
                }
                Ok(())
            },
            |e: ServerError| tracing::warn!(error = %e, "error handling incoming app_message"),
        );
    }

    fn route_change(&self, change: &VeilidRouteChange) {
        let Some(server) = self.server() else {
            tracing::warn!("failed to upgrade server arc in event handler");
            return;
        };
        // one of our service routes died: rotate it.
        // releasing a route also pushes it onto dead_routes,
        // so ignore ids we no longer own.
        for route in &change.dead_routes {
            let Some((writer, _)) = server.service_by_route(route) else {
                continue;
            };
            tracing::info!(
                route = ?route,
                "route died, rotating..."
            );
            let server = server.clone();
            let route = route.clone();
            spawn_detached("service_route_rotate", async move {
                server.rotate(route, writer).await;
            });
        }

        // a client route died, just log wait for a [`RouteUpdate`]
        for route in &change.dead_remote_routes {
            tracing::info!(
                route = ?route,
                "client route died, waiting to receive route update..."
            );
        }
    }

    fn shutdown(&self) {
        if let Some(server) = self.server() {
            server.inner.shutdown.notify_one();
        }
    }
}

/// a single cleint's session
struct ServerSession {
    /// swappable destination route.
    target: Arc<ArcSwap<RouteId>>,
    /// quic connection, once the handshake is done.
    connection: Arc<OnceLock<quinn::Connection>>,
    /// incoming frames for this session.
    incoming: mpsc::Sender<Bytes>,
}

enum SessionAccepted {
    /// a new session, with the plubming it needs.
    New {
        id: SessionId,
        target: Arc<ArcSwap<RouteId>>,
        connection: Arc<OnceLock<quinn::Connection>>,
        incoming: mpsc::Receiver<Bytes>,
    },
    /// this client route already has a session.
    Existing(SessionId),
}

struct SessionTable {
    // everything wrapped in an rwlock to make sure we have atomic writes for both maps together
    inner: RwLock<SessionTableInner>,
}

#[derive(Default)]
struct SessionTableInner {
    sessions: HashMap<SessionId, ServerSession>,
    by_client_route: HashMap<RouteId, SessionId>,
}

impl SessionTable {
    fn new() -> Self {
        Self {
            inner: RwLock::new(SessionTableInner::default()),
        }
    }

    fn read(&self) -> RwLockReadGuard<'_, SessionTableInner> {
        self.inner.read()
    }

    fn write(&self) -> RwLockWriteGuard<'_, SessionTableInner> {
        self.inner.write()
    }

    /// registers a new client route, minting a new random session id.
    /// idempotent, a second hello on the same route will return the existing session
    fn accept(&self, client_route: RouteId) -> SessionAccepted {
        // how the write lock for the duration of this function
        let mut inner = self.write();
        if let Some(id) = inner.by_client_route.get(&client_route) {
            return SessionAccepted::Existing(id.clone());
        }

        let session_id = SessionId::random();
        let target = Arc::new(ArcSwap::from_pointee(client_route.clone()));
        let connection = Arc::new(OnceLock::new());
        let (incoming, frames) = mpsc::channel(FRAME_QUEUE_SIZE);
        inner
            .by_client_route
            .insert(client_route, session_id.clone());
        inner.sessions.insert(
            session_id.clone(),
            ServerSession {
                target: Arc::clone(&target),
                connection: Arc::clone(&connection),
                incoming,
            },
        );
        SessionAccepted::New {
            id: session_id,
            target,
            connection,
            incoming: frames,
        }
    }

    /// delivers inbound frame to the given session.
    /// returns false if the session no longer exists
    fn deliver(&self, id: &SessionId, datagram: Bytes) -> bool {
        let inner = self.read();
        let Some(session) = inner.sessions.get(id) else {
            return false;
        };
        session.incoming.try_send(datagram).is_ok()
    }

    /// replaces the remote route for a session
    fn reroute(&self, id: &SessionId, route: RouteId) -> Result<(), ()> {
        let mut inner = self.write();
        let Some(old_route) = inner
            .sessions
            .get(id)
            .map(|session| session.target.load_full().as_ref().clone())
        else {
            return Err(());
        };
        inner.by_client_route.remove(&old_route);
        inner.by_client_route.insert(route.clone(), id.clone());
        let session = inner.sessions.get_mut(id).expect("checked above");
        session.target.store(Arc::new(route));
        Ok(())
    }

    /// closes a session by id
    fn close(&self, id: &SessionId) {
        let mut inner = self.write();
        if let Some(session) = inner.sessions.remove(id) {
            inner
                .by_client_route
                .remove(session.target.load_full().as_ref());
            // and c;lose the quic connection if there is one
            if let Some(connection) = session.connection.get().cloned() {
                connection.close(0u32.into(), b"");
            }
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.read().sessions.len()
    }
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ServerError {
    #[error(transparent)]
    Veilid(#[from] VeilidError),
    #[error(transparent)]
    Codec(#[from] CodecError),
    #[error(transparent)]
    InvalidSession(#[from] SessionError),
}

impl From<VeilidAPIError> for ServerError {
    fn from(e: VeilidAPIError) -> Self {
        Self::Veilid(e.into())
    }
}

#[cfg(test)]
mod tests {
    use crate::keys::CRYPTO_KIND;

    use super::*;

    fn route(n: u8) -> RouteId {
        RouteId::new(
            CRYPTO_KIND,
            veilid_core::BareRouteId::new(&[n; veilid_core::VLD0_HASH_DIGEST_LENGTH]),
        )
    }

    fn unknown_id() -> SessionId {
        SessionId::random()
    }

    #[tokio::test]
    async fn accepts_a_new_session() {
        let sessions = SessionTable::new();
        let accepted = sessions.accept(route(1));
        assert!(matches!(accepted, SessionAccepted::New { .. }));
        assert_eq!(sessions.len(), 1);
    }

    #[tokio::test]
    async fn hello_is_idempotent() {
        let sessions = SessionTable::new();
        let SessionAccepted::New { id: first, .. } = sessions.accept(route(1)) else {
            panic!("expected a new session");
        };
        let SessionAccepted::Existing(second) = sessions.accept(route(1)) else {
            panic!("expected the existing session");
        };
        assert_eq!(first, second);
        assert_eq!(sessions.len(), 1);
    }

    #[tokio::test]
    async fn frames_reach_the_queue() {
        let sessions = SessionTable::new();
        let SessionAccepted::New {
            id, mut incoming, ..
        } = sessions.accept(route(1))
        else {
            panic!("expected a new session");
        };
        assert!(sessions.deliver(&id, Bytes::from_static(b"frame")));
        assert_eq!(incoming.try_recv().unwrap(), Bytes::from_static(b"frame"));
    }

    #[tokio::test]
    async fn frames_for_an_unknown_session_are_refused() {
        let sessions = SessionTable::new();
        assert!(!sessions.deliver(&unknown_id(), Bytes::from_static(b"frame")));
    }

    #[tokio::test]
    async fn reroute_replaces_route() {
        let sessions = SessionTable::new();
        let SessionAccepted::New { id, target, .. } = sessions.accept(route(1)) else {
            panic!("expected a new session");
        };
        let new_route = route(2);
        sessions.reroute(&id, new_route.clone()).unwrap();
        assert_eq!(target.load_full().as_ref(), &new_route);
        // the old route no longer maps to this session
        assert!(matches!(
            sessions.accept(route(1)),
            SessionAccepted::New { .. }
        ));
    }
}
