//! session demux
//!
//! a service route is shared by every client,
//! frames carry a session id minted by the server to demux incoming messages.

use std::collections::HashMap;
use std::sync::Mutex;

use bytes::Bytes;
use veilid_core::RouteId;

/// length of a session id, in bytes.
/// the exact length doesn't actually matter too much here
/// as long as they're long enough to avoid collisions
/// so we just use the veilid hash length for simplicity
pub const SESSION_ID_LEN: usize = veilid_core::VLD0_HASH_DIGEST_LENGTH;

#[derive(Debug, thiserror::Error)]
pub enum SessionError {
    #[error("session id must be {SESSION_ID_LEN} bytes, got {0}")]
    Length(usize),
    #[error("no route to a client yet")]
    NoRoute,
}

/// a server-minted session id. tags every frame in both directions.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SessionId(Bytes);

impl SessionId {
    /// validates the length, since ids arrive from the network.
    pub fn from_bytes(bytes: Bytes) -> Result<Self, SessionError> {
        if bytes.len() != SESSION_ID_LEN {
            return Err(SessionError::Length(bytes.len()));
        }
        Ok(Self(bytes))
    }

    pub fn as_bytes(&self) -> &Bytes {
        &self.0
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum SessionAccepted {
    /// a new session with a fresh id.
    New(SessionId),
    /// session already exists, so reuse id.
    Existing(SessionId),
}

/// the server's session table.
/// wrapped in a lock to avoid partial updates
pub struct Sessions {
    inner: Mutex<Inner>,
}

#[derive(Default)]
struct Inner {
    sessions: HashMap<SessionId, RouteId>,
    by_client_route: HashMap<RouteId, SessionId>,
}

impl Default for Sessions {
    fn default() -> Self {
        Self::new()
    }
}

impl Sessions {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(Inner::default()),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().expect("session table poisoned")
    }

    /// registers a client route, minting a session id from `rng`.
    ///
    /// idempotent on the client route: a `Hello` retried after a lost reply
    /// returns the existing session.
    pub fn accept(
        &self,
        client_route: RouteId,
        rng: impl FnOnce(usize) -> Bytes,
    ) -> Result<SessionAccepted, SessionError> {
        let mut inner = self.lock();
        if let Some(id) = inner.by_client_route.get(&client_route) {
            return Ok(SessionAccepted::Existing(id.clone()));
        }

        let id = SessionId::from_bytes(rng(SESSION_ID_LEN))?;
        inner.sessions.insert(id.clone(), client_route.clone());
        inner.by_client_route.insert(client_route, id.clone());
        Ok(SessionAccepted::New(id))
    }

    /// which client route a frame should be sent on.
    pub fn route_for(&self, id: &SessionId) -> Result<RouteId, SessionError> {
        self.lock()
            .sessions
            .get(id)
            .cloned()
            .ok_or(SessionError::NoRoute)
    }

    /// swaps the route a session is reachable on.
    pub fn reroute(&self, id: &SessionId, route: RouteId) -> bool {
        let mut inner = self.lock();
        let Some(old) = inner.sessions.get(id).cloned() else {
            return false;
        };
        inner.by_client_route.remove(&old);
        inner.by_client_route.insert(route.clone(), id.clone());
        inner.sessions.insert(id.clone(), route);
        true
    }

    /// drops a session by id
    pub fn close(&self, id: &SessionId) -> bool {
        let mut inner = self.lock();
        let Some(route) = inner.sessions.remove(id) else {
            return false;
        };
        inner.by_client_route.remove(&route);
        true
    }

    /// drop a session by route id
    pub fn close_route(&self, route: &RouteId) -> Option<SessionId> {
        let mut inner = self.lock();
        let id = inner.by_client_route.remove(route)?;
        inner.sessions.remove(&id);
        Some(id)
    }

    pub fn len(&self) -> usize {
        self.lock().sessions.len()
    }

    pub fn is_empty(&self) -> bool {
        self.lock().sessions.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::veilid::keys;

    fn route(n: u8) -> RouteId {
        veilid_core::RouteId::new(
            keys::CRYPTO_KIND,
            veilid_core::BareRouteId::new(&[n; veilid_core::VLD0_HASH_DIGEST_LENGTH]),
        )
    }

    fn rng(fill: u8) -> impl FnOnce(usize) -> Bytes {
        move |len| Bytes::from(vec![fill; len])
    }

    #[test]
    fn accepts_a_new_session() {
        let sessions = Sessions::new();
        let accepted = sessions.accept(route(1), rng(7)).unwrap();
        assert!(matches!(accepted, SessionAccepted::New(_)));
        assert_eq!(sessions.len(), 1);
    }

    #[test]
    fn hello_is_idempotent_on_the_client_route() {
        let sessions = Sessions::new();
        let SessionAccepted::New(first) = sessions.accept(route(1), rng(7)).unwrap() else {
            panic!("expected a new session");
        };
        let SessionAccepted::Existing(second) = sessions.accept(route(1), rng(9)).unwrap() else {
            panic!("expected the existing session");
        };
        assert_eq!(first, second);
        assert_eq!(sessions.len(), 1);
    }

    #[test]
    fn routes_back_to_the_client_route() {
        let sessions = Sessions::new();
        let SessionAccepted::New(id) = sessions.accept(route(1), rng(7)).unwrap() else {
            panic!("expected a new session");
        };
        assert_eq!(sessions.route_for(&id).unwrap(), route(1));
    }

    #[test]
    fn unknown_session_has_no_route() {
        let sessions = Sessions::new();
        let id = SessionId::from_bytes(Bytes::from(vec![1u8; SESSION_ID_LEN])).unwrap();
        assert!(matches!(
            sessions.route_for(&id),
            Err(SessionError::NoRoute)
        ));
    }

    #[test]
    fn reroute_moves_the_lookup() {
        let sessions = Sessions::new();
        let SessionAccepted::New(id) = sessions.accept(route(1), rng(7)).unwrap() else {
            panic!("expected a new session");
        };
        assert!(sessions.reroute(&id, route(2)));
        assert_eq!(sessions.route_for(&id).unwrap(), route(2));
        // the old route no longer maps to this session
        assert!(matches!(
            sessions.accept(route(1), rng(3)).unwrap(),
            SessionAccepted::New(_)
        ));
    }

    #[test]
    fn a_dying_route_closes_its_session() {
        let sessions = Sessions::new();
        let SessionAccepted::New(id) = sessions.accept(route(1), rng(7)).unwrap() else {
            panic!("expected a new session");
        };
        assert_eq!(sessions.close_route(&route(1)), Some(id));
        assert!(sessions.is_empty());
    }

    #[test]
    fn closing_twice_is_harmless() {
        let sessions = Sessions::new();
        let SessionAccepted::New(id) = sessions.accept(route(1), rng(7)).unwrap() else {
            panic!("expected a new session");
        };
        assert!(sessions.close(&id));
        assert!(!sessions.close(&id));
    }

    #[test]
    fn wrong_length_ids_are_rejected() {
        let sessions = Sessions::new();
        assert!(matches!(
            sessions.accept(route(1), |_| Bytes::from_static(b"short")),
            Err(SessionError::Length(5))
        ));
        assert!(matches!(
            SessionId::from_bytes(Bytes::from_static(b"short")),
            Err(SessionError::Length(5))
        ));
    }
}
