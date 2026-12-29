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
/// returns true if the handler finished cleanly.
type ServiceHandler =
    Arc<dyn Fn(quinn::Connection) -> Pin<Box<dyn Future<Output = bool> + Send>> + Send + Sync>;

/// wraps a `Fn(quinn::Connection) -> Fut` handler into the stored [`ServiceHandler`] form.
fn wrap_handler<F, Fut, E>(handler: F) -> ServiceHandler
where
    F: Fn(quinn::Connection) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), E>> + Send + 'static,
    E: std::fmt::Display,
{
    Arc::new(move |conn| {
        let fut = handler(conn.clone());
        Box::pin(async move {
            match fut.await {
                Ok(()) => true,
                Err(e) => {
                    if let Some(reason) = conn.close_reason() {
                        tracing::info!(error = %e, %reason, "service handler ended after close");
                    } else {
                        tracing::warn!(error = %e, "error in service handler");
                    }
                    false
                }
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
                    tracing::warn!(error = %e, session = %id, "quic accept failed");
                    server.forget(&id);
                    return;
                }
            };
            connection.set(conn.clone()).expect("conn set once");
            let clean = handler(conn.clone()).await;
            if clean {
                // let quic flush the remaining stream data, close() drops buffered data.
                // the client closes the connection once its bridge is done.
                let reason = conn.closed().await;
                tracing::info!(session = %id, %reason, "session connection closed");
            } else {
                conn.close(0u32.into(), b"");
            }
            link.goodbye().await;
            server.forget(&id);
            tracing::info!(session = %id, "session closed");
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
            tracing::info!(route = %service_route, "rejecting hello: unknown service route");
            return rejected(RejectionReason::NotReady);
        };

        let client_route = match self.inner.node.import_route(route) {
            Ok(route) => route,
            Err(e) => {
                tracing::info!(error = %e, "rejecting hello: bad client route");
                return rejected(RejectionReason::BadRoute);
            }
        };

        let accepted = self
            .inner
            .sessions
            .accept(client_route.clone(), route.clone());

        let id = match accepted {
            SessionAccepted::New {
                id,
                target,
                incoming,
                connection,
            } => {
                let link = match Link::server(&self.inner.node, id.clone(), target, incoming) {
                    Ok(link) => link,
                    Err(e) => {
                        tracing::warn!(
                            error = %e,
                            session = %id,
                            "could not create quic endpoint"
                        );
                        self.forget(&id);
                        return rejected(RejectionReason::Unknown);
                    }
                };
                tracing::info!(session = %id, route = %client_route, "session accepted");
                // spawn a new session handler for new sessions only
                self.spawn_session(link, &handler, connection);
                id
            }
            SessionAccepted::Existing(id) => {
                tracing::debug!(session = %id, route = %client_route, "hello for existing session");
                id
            }
        };
        Reply::Welcome {
            session: id.as_bytes().clone(),
        }
    }

    /// imports a new client route for a given session
    fn update_route(&self, id: &SessionId, route: &Bytes) -> Reply {
        if !self.inner.sessions.contains(id) {
            tracing::info!(session = %id, "rejecting route update: unknown session");
            return rejected(RejectionReason::NoSession);
        }
        // import the route
        let route_id = match self.inner.node.import_route(route) {
            Ok(route_id) => route_id,
            Err(e) => {
                tracing::info!(session = %id, error = %e, "rejecting route update: bad client route");
                return rejected(RejectionReason::BadRoute);
            }
        };
        // swap the route in the session table
        if let Ok(()) = self
            .inner
            .sessions
            .reroute(id, route_id.clone(), route.clone())
        {
            tracing::info!(session = %id, route = %route_id, "session route updated");
            Reply::Ack
        } else {
            tracing::info!(session = %id, "rejecting route update: unknown session");
            rejected(RejectionReason::NoSession)
        }
    }

    /// handle a single incoming request
    fn handle(&self, request: Request, service_route: Option<RouteId>) -> Reply {
        match request {
            Request::Hello { route } => {
                let Some(service_route) = service_route else {
                    tracing::info!("rejecting hello: request has no service route");
                    return rejected(RejectionReason::NotReady);
                };
                self.accept(&service_route, &route)
            }
            Request::RouteUpdate { session, route } => {
                let id = match SessionId::from_bytes(session) {
                    Ok(id) => id,
                    Err(e) => {
                        tracing::debug!(error = %e, "rejecting route update: invalid session id");
                        return rejected(RejectionReason::InvalidSession);
                    }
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
            Err(e) => tracing::warn!(error = %e, route = %old, "service route rotate failed"),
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
                    Err(e @ crate::codec::CodecError::Version(_)) => {
                        tracing::debug!(error = %e, "failed to decode incoming request");
                        rejected(RejectionReason::VersionMismatch)
                    }
                    Err(e) => {
                        tracing::debug!(error = %e, "failed to decode incoming request");
                        rejected(RejectionReason::Unknown)
                    }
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
        let message = match Message::decode(message.message()) {
            Ok(message) => message,
            Err(e) => {
                tracing::debug!(error = %e, "failed to decode incoming message");
                return;
            }
        };

        spawn_fallible(
            "app_message_handler",
            async move {
                match message {
                    Message::Frame { session, datagram } => {
                        let id = match SessionId::from_bytes(session) {
                            Ok(id) => id,
                            Err(e) => {
                                tracing::debug!(error = %e, "frame with invalid session id");
                                return Ok(());
                            }
                        };
                        tracing::debug!(session = %id, len = datagram.len(), "quic frame received");
                        match server.inner.sessions.deliver(&id, datagram) {
                            Delivered::Ok => {}
                            Delivered::UnknownSession => {
                                tracing::debug!(session = %id, "incoming frame for unknown session");
                            }
                            Delivered::QueueFull => {
                                tracing::warn!(session = %id, "incoming frame queue full, dropping frame");
                            }
                        }
                    }
                    Message::Goodbye { session } => {
                        let id = match SessionId::from_bytes(session) {
                            Ok(id) => id,
                            Err(e) => {
                                tracing::debug!(error = %e, "goodbye with invalid session id");
                                return Ok(());
                            }
                        };
                        tracing::debug!(session = %id, "session closed by peer");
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
                route = %route,
                "route died, rotating..."
            );
            let server = server.clone();
            let route = route.clone();
            spawn_detached("service_route_rotate", async move {
                server.rotate(route, writer).await;
            });
        }

        // a client route died.
        // veilid runs a one-shot ping on imported routes and releases them when it fails,
        // even though the route is actually still fine.
        // re-import the stored blob so the session keeps its return path.
        for route in &change.dead_remote_routes {
            let Some((id, blob)) = server.inner.sessions.session_and_blob_for_route(route) else {
                tracing::debug!(route = %route, "remote route died and is not in use");
                continue;
            };
            match server.inner.node.import_route(&blob) {
                Ok(route_id) => match server.inner.sessions.reroute(&id, route_id.clone(), blob) {
                    Ok(()) => tracing::info!(
                        session = %id,
                        route = %route_id,
                        "client route died, re-imported"
                    ),
                    Err(()) => {
                        tracing::debug!(session = %id, "client route died after session closed");
                    }
                },
                Err(e) => {
                    tracing::warn!(
                        error = %e,
                        session = %id,
                        route = %route,
                        "failed to re-import client route"
                    );
                }
            }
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
    /// published blob of the current client route, for re-import on death.
    route_blob: Bytes,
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
    fn accept(&self, client_route: RouteId, blob: Bytes) -> SessionAccepted {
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
                route_blob: blob,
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
    fn deliver(&self, id: &SessionId, datagram: Bytes) -> Delivered {
        let inner = self.read();
        let Some(session) = inner.sessions.get(id) else {
            return Delivered::UnknownSession;
        };
        match session.incoming.try_send(datagram) {
            Ok(()) => Delivered::Ok,
            Err(mpsc::error::TrySendError::Full(_)) => Delivered::QueueFull,
            Err(mpsc::error::TrySendError::Closed(_)) => Delivered::UnknownSession,
        }
    }

    /// finds the session currently targeting a given route, with its blob.
    fn session_and_blob_for_route(&self, route: &RouteId) -> Option<(SessionId, Bytes)> {
        let inner = self.read();
        inner.sessions.iter().find_map(|(id, session)| {
            (session.target.load_full().as_ref() == route)
                .then(|| (id.clone(), session.route_blob.clone()))
        })
    }

    fn contains(&self, id: &SessionId) -> bool {
        self.read().sessions.contains_key(id)
    }

    /// replaces the remote route for a session
    fn reroute(&self, id: &SessionId, route: RouteId, blob: Bytes) -> Result<(), ()> {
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
        session.route_blob = blob;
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

#[derive(Debug, PartialEq, Eq)]
enum Delivered {
    Ok,
    UnknownSession,
    QueueFull,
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

    fn blob(n: u8) -> Bytes {
        Bytes::from(vec![n; 4])
    }

    #[tokio::test]
    async fn accepts_a_new_session() {
        let sessions = SessionTable::new();
        let accepted = sessions.accept(route(1), blob(1));
        assert!(matches!(accepted, SessionAccepted::New { .. }));
        assert_eq!(sessions.len(), 1);
    }

    #[tokio::test]
    async fn hello_is_idempotent() {
        let sessions = SessionTable::new();
        let SessionAccepted::New { id: first, .. } = sessions.accept(route(1), blob(1)) else {
            panic!("expected a new session");
        };
        let SessionAccepted::Existing(second) = sessions.accept(route(1), blob(1)) else {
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
        } = sessions.accept(route(1), blob(1))
        else {
            panic!("expected a new session");
        };
        assert_eq!(
            sessions.deliver(&id, Bytes::from_static(b"frame")),
            Delivered::Ok
        );
        assert_eq!(incoming.try_recv().unwrap(), Bytes::from_static(b"frame"));
    }

    #[tokio::test]
    async fn frames_for_an_unknown_session_are_refused() {
        let sessions = SessionTable::new();
        assert_eq!(
            sessions.deliver(&unknown_id(), Bytes::from_static(b"frame")),
            Delivered::UnknownSession
        );
    }

    #[tokio::test]
    async fn reroute_replaces_route() {
        let sessions = SessionTable::new();
        let SessionAccepted::New { id, target, .. } = sessions.accept(route(1), blob(1)) else {
            panic!("expected a new session");
        };
        let new_route = route(2);
        sessions.reroute(&id, new_route.clone(), blob(2)).unwrap();
        assert_eq!(target.load_full().as_ref(), &new_route);
        // the old route no longer maps to this session
        assert!(matches!(
            sessions.accept(route(1), blob(1)),
            SessionAccepted::New { .. }
        ));
        // the blob tracks the reroute for re-import
        let (_, stored) = sessions.session_and_blob_for_route(&new_route).unwrap();
        assert_eq!(stored, blob(2));
    }
}
