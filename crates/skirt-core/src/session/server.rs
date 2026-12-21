//! the server side of a skirt session.
//!
//! one [`Server`] runs many services and connects to many clients.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, OnceLock, Weak};

use arc_swap::ArcSwap;
use bytes::Bytes;
use skirt_node::{Node, UpdateHandler};
use tokio::sync::{Notify, RwLock, RwLockReadGuard, RwLockWriteGuard};
use veilid_core::tools::spawn_detached;
use veilid_core::{RouteId, VeilidAPIError, VeilidAppCall, VeilidAppMessage, VeilidRouteChange};

use crate::codec::{Codec, CodecError};
use crate::session::{FRAME_QUEUE_SIZE, SessionError, SessionId, Stream};
use crate::spawn_fallible;
use crate::veilid::dht::ServiceWriter;
use crate::veilid::error::Error as VeilidError;
use crate::veilid::keys;
use crate::veilid::route::RemoteRoute;
use crate::wire::{Message, RejectionReason, Reply, Request};

/// the per-session handler a [`Server`] runs for each accepted session.
type SessionHandler = Box<dyn Fn(Stream) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

/// every service in the process, plus every live session.
#[derive(Clone)]
pub struct Server {
    inner: Arc<Inner>,
}

struct Inner {
    node: Node,
    services: tokio::sync::Mutex<Vec<ServiceWriter>>,
    sessions: SessionTable,
    /// the handler for accepted sessions, set once by [`Server::serve`].
    handler: OnceLock<SessionHandler>,
    /// signaled when veilid shuts down.
    shutdown: Notify,
}

impl Server {
    pub fn new(node: Node) -> Self {
        let server = Self {
            inner: Arc::new(Inner {
                node,
                services: tokio::sync::Mutex::new(Vec::new()),
                sessions: SessionTable::new(),
                handler: OnceLock::new(),
                shutdown: Notify::new(),
            }),
        };
        // register the veilid event handler once for a server.
        server.inner.node.add_update_handler(Handler {
            server: Arc::downgrade(&server.inner),
        });
        server
    }

    /// starts serving a service.
    pub async fn create_service(&self) -> Result<keys::Address, ServerError> {
        let writer = ServiceWriter::create(&self.inner.node).await?;
        let address = writer.address().clone();
        self.inner.services.lock().await.push(writer);
        Ok(address)
    }

    // TODO:
    // pub fn load_service(self: &Arc<Self>, config: ServiceConfig) {
    // }

    /// runs `handler` for every accepted session.
    /// each session gets its own task, when it returns, the session is closed.
    pub async fn serve<F, Fut, E>(&self, handler: F) -> Result<(), ServerError>
    where
        F: Fn(Stream) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), E>> + Send + 'static,
        E: std::fmt::Display,
    {
        let wrapped: SessionHandler = Box::new(move |stream| {
            let fut = handler(stream);
            Box::pin(async move {
                if let Err(e) = fut.await {
                    tracing::warn!(error = %e, "session handler failed");
                }
            })
        });
        self.inner
            .handler
            .set(wrapped)
            .map_err(|_| ServerError::AlreadyServing)?;

        self.inner.shutdown.notified().await;
        Ok(())
    }

    /// spawns the handler task for a new session.
    fn spawn_session(&self, stream: Stream) {
        let Some(handler) = self.inner.handler.get() else {
            tracing::warn!("tried to spawn a server session without handler");
            return;
        };
        let id = stream.id().clone();
        let fut = handler(stream.clone());
        let server = self.clone();
        spawn_detached("session", async move {
            fut.await;
            stream.goodbye().await;
            server.forget(&id).await;
        });
    }

    /// clean up a session
    async fn forget(&self, id: &SessionId) {
        let route = self.inner.sessions.close(id).await;
        if let Some(route) = route {
            route.release(&self.inner.node);
        }
    }

    async fn accept(&self, route: &Bytes) -> Reply {
        let client_route = match RemoteRoute::import(&self.inner.node, route) {
            Ok(route) => route,
            Err(e) => {
                tracing::debug!(error = %e, "hello: bad client route");
                return rejected(RejectionReason::BadRoute);
            }
        };

        let accepted = self.inner.sessions.accept(client_route).await;

        match accepted {
            SessionAccepted::New {
                id,
                target,
                incoming,
            } => {
                // spawn the handler for any new sessions
                self.spawn_session(Stream::new(
                    self.inner.node.clone(),
                    id.clone(),
                    target,
                    incoming,
                ));
                Reply::Welcome {
                    session: id.as_bytes().clone(),
                }
            }
            SessionAccepted::Existing(id) => Reply::Welcome {
                session: id.as_bytes().clone(),
            },
        }
    }

    async fn update_route(&self, id: &SessionId, route: &Bytes) -> Reply {
        let route = match RemoteRoute::import(&self.inner.node, route) {
            Ok(route) => route,
            Err(e) => {
                tracing::debug!(error = %e, "route update: bad client route");
                return rejected(RejectionReason::BadRoute);
            }
        };
        let rerouted = self.inner.sessions.reroute(id, route).await;
        match rerouted {
            Ok(()) => Reply::Ack,
            Err(route) => {
                // unknown session: the import would just sit in the cache
                route.release(&self.inner.node);
                rejected(RejectionReason::NoSession)
            }
        }
    }

    /// handle a single incoming request
    async fn handle(&self, request: Request) -> Reply {
        match request {
            Request::Hello { route } => {
                if self.inner.handler.get().is_none() {
                    // nothing accepts sessions yet
                    return rejected(RejectionReason::NotReady);
                }
                self.accept(&route).await
            }
            Request::RouteUpdate { session, route } => {
                let Ok(id) = SessionId::from_bytes(session) else {
                    return rejected(RejectionReason::InvalidSession);
                };
                self.update_route(&id, &route).await
            }
        }
    }

    /// allocate and publish a new route for a given dead route
    async fn rotate(&self, old: RouteId) {
        // held across the network ops so concurrent rotations cannot interleave.
        // nothing on the frame path touches services so things shouldn't come to a screeching halt because we hold hold this lock
        let mut services = self.inner.services.lock().await;
        let Some(writer) = services.iter_mut().find(|w| *w.route_id() == old) else {
            tracing::warn!(route = %old, "tried to rotate nonexistent route");
            return;
        };

        match writer.rotate().await {
            Ok(()) => tracing::info!(old = %old, new = %writer.route_id(), "service route rotated"),
            Err(e) => {
                // TODO: add a retry mechanism here. currently this will never recover
                tracing::error!(error = %e, route = %old, "service route rotate failed");
            }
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

        spawn_fallible(
            "app_call_handler",
            async move {
                let reply = match request {
                    Ok(request) => server.handle(request).await,
                    Err(crate::codec::CodecError::Version(_)) => {
                        rejected(RejectionReason::VersionMismatch)
                    }
                    Err(_) => rejected(RejectionReason::Unknown),
                };
                let bytes = reply.encode()?;
                server.inner.node.api().app_call_reply(id, bytes).await?;
                Ok(())
            },
            |e: ServerError| tracing::warn!(error = %e, "failed while handling incoming app_call"),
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
                        let delivered = server.inner.sessions.deliver(&id, datagram).await;
                        if !delivered {
                            tracing::debug!("incoming frame for an unknown session");
                        }
                    }
                    Message::Goodbye { session } => {
                        let id = SessionId::from_bytes(session)?;
                        server.forget(&id).await;
                    }
                }
                Ok(())
            },
            |e: ServerError| tracing::warn!(error = %e, "failed while handling incoming app_message"),
        );
    }

    fn route_change(&self, change: &VeilidRouteChange) {
        let Some(server) = self.server() else {
            tracing::warn!("failed to upgrade server arc in event handler");
            return;
        };
        // one of our service routes died: rotate it
        for route in &change.dead_routes {
            tracing::info!(
                route = ?route,
                "route died, rotating"
            );
            let server = server.clone();
            let route = route.clone();
            spawn_detached("service_route_rotate", async move {
                server.rotate(route).await;
            });
        }

        // a client route died, just log wait for a [`RouteUpdate`]
        for route in &change.dead_remote_routes {
            tracing::info!(
                route = ?route,
                "client route died, waiting for route update"
            );
        }
    }

    fn shutdown(&self) {
        if let Some(server) = self.server() {
            server.inner.shutdown.notify_one();
        }
    }
}

/// one client's session, as the server sees it.
struct ServerSession {
    /// the client's route, released when the session closes.
    client_route: RemoteRoute,
    /// where to send frames. swapped on a route update.
    target: Arc<ArcSwap<RouteId>>,
    /// incoming frames for this session.
    incoming: flume::Sender<Bytes>,
}

enum SessionAccepted {
    /// a new session, with the queue that will carry its frames.
    New {
        id: SessionId,
        target: Arc<ArcSwap<RouteId>>,
        incoming: flume::Receiver<Bytes>,
    },
    /// this client route already has a session.
    Existing(SessionId),
}

/// the server's session table.
///
/// everything wrapped in an rwlock to make sure we have atomic writes for both maps
struct SessionTable {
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

    async fn read(&self) -> RwLockReadGuard<'_, SessionTableInner> {
        self.inner.read().await
    }

    async fn write(&self) -> RwLockWriteGuard<'_, SessionTableInner> {
        self.inner.write().await
    }

    /// registers a client route, minting a new random session id.
    ///
    /// idempotent, a second hello on the same route will return the existing session
    async fn accept(&self, client_route: RemoteRoute) -> SessionAccepted {
        let mut inner = self.write().await;
        if let Some(id) = inner.by_client_route.get(client_route.id()) {
            return SessionAccepted::Existing(id.clone());
        }

        let id = SessionId::random();
        let target = Arc::new(ArcSwap::from_pointee(client_route.id().clone()));
        let (incoming, frames) = flume::bounded(FRAME_QUEUE_SIZE);
        inner
            .by_client_route
            .insert(client_route.id().clone(), id.clone());
        inner.sessions.insert(
            id.clone(),
            ServerSession {
                client_route,
                target: Arc::clone(&target),
                incoming,
            },
        );
        SessionAccepted::New {
            id,
            target,
            incoming: frames,
        }
    }

    /// hands an inbound frame to whoever consumes the session.
    ///
    /// returns false if the session no longer exists
    async fn deliver(&self, id: &SessionId, datagram: Bytes) -> bool {
        let inner = self.read().await;
        let Some(session) = inner.sessions.get(id) else {
            return false;
        };
        session.incoming.try_send(datagram).is_ok()
    }

    /// swaps the route a session is reachable on.
    ///
    /// returns the route as error if the session is unknown, so it can be freed.
    async fn reroute(&self, id: &SessionId, route: RemoteRoute) -> Result<(), RemoteRoute> {
        let mut inner = self.write().await;
        let Some(old_route) = inner
            .sessions
            .get(id)
            .map(|session| session.client_route.id().clone())
        else {
            return Err(route);
        };
        inner.by_client_route.remove(&old_route);
        inner.by_client_route.insert(route.id().clone(), id.clone());
        let session = inner.sessions.get_mut(id).expect("checked above");
        session.target.store(Arc::new(route.id().clone()));
        // the superseded route is left to the imported route cache
        let _old = std::mem::replace(&mut session.client_route, route);
        Ok(())
    }

    /// drops a session by id, returning its route so the caller can release it.
    async fn close(&self, id: &SessionId) -> Option<RemoteRoute> {
        let mut inner = self.write().await;
        let session = inner.sessions.remove(id)?;
        inner.by_client_route.remove(session.client_route.id());
        Some(session.client_route)
    }

    #[cfg(test)]
    async fn len(&self) -> usize {
        self.read().await.sessions.len()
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
    #[error("a session handler is already set")]
    AlreadyServing,
}

impl From<VeilidAPIError> for ServerError {
    fn from(e: VeilidAPIError) -> Self {
        Self::Veilid(e.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn route(n: u8) -> RemoteRoute {
        RemoteRoute::test_route(RouteId::new(
            keys::CRYPTO_KIND,
            veilid_core::BareRouteId::new(&[n; veilid_core::VLD0_HASH_DIGEST_LENGTH]),
        ))
    }

    fn unknown_id() -> SessionId {
        SessionId::random()
    }

    #[tokio::test]
    async fn accepts_a_new_session() {
        let sessions = SessionTable::new();
        let accepted = sessions.accept(route(1)).await;
        assert!(matches!(accepted, SessionAccepted::New { .. }));
        assert_eq!(sessions.len().await, 1);
    }

    #[tokio::test]
    async fn hello_is_idempotent_on_the_client_route() {
        let sessions = SessionTable::new();
        let SessionAccepted::New { id: first, .. } = sessions.accept(route(1)).await else {
            panic!("expected a new session");
        };
        let SessionAccepted::Existing(second) = sessions.accept(route(1)).await else {
            panic!("expected the existing session");
        };
        assert_eq!(first, second);
        assert_eq!(sessions.len().await, 1);
    }

    #[tokio::test]
    async fn frames_reach_the_queue() {
        let sessions = SessionTable::new();
        let SessionAccepted::New { id, incoming, .. } = sessions.accept(route(1)).await else {
            panic!("expected a new session");
        };
        assert!(sessions.deliver(&id, Bytes::from_static(b"frame")).await);
        assert_eq!(incoming.try_recv().unwrap(), Bytes::from_static(b"frame"));
    }

    #[tokio::test]
    async fn frames_for_an_unknown_session_are_refused() {
        let sessions = SessionTable::new();
        assert!(
            !sessions
                .deliver(&unknown_id(), Bytes::from_static(b"frame"))
                .await
        );
    }

    #[tokio::test]
    async fn reroute_moves_the_lookup() {
        let sessions = SessionTable::new();
        let SessionAccepted::New { id, target, .. } = sessions.accept(route(1)).await else {
            panic!("expected a new session");
        };
        let new_route = route(2);
        let new_id = new_route.id().clone();
        sessions.reroute(&id, new_route).await.unwrap();
        assert_eq!(target.load_full().as_ref(), &new_id);
        // the old route no longer maps to this session
        assert!(matches!(
            sessions.accept(route(1)).await,
            SessionAccepted::New { .. }
        ));
    }

    #[tokio::test]
    async fn reroute_of_an_unknown_session_hands_the_route_back() {
        let sessions = SessionTable::new();
        let route = route(2);
        let expected_id = route.id().clone();
        let returned = sessions.reroute(&unknown_id(), route).await.unwrap_err();
        assert_eq!(*returned.id(), expected_id);
    }

    #[tokio::test]
    async fn closing_returns_the_route_and_is_idempotent() {
        let sessions = SessionTable::new();
        let client_route = route(1);
        let client_route_id = client_route.id().clone();
        let SessionAccepted::New { id, .. } = sessions.accept(client_route).await else {
            panic!("expected a new session");
        };
        assert_eq!(*sessions.close(&id).await.unwrap().id(), client_route_id);
        assert!(sessions.close(&id).await.is_none());
    }
}
