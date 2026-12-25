//! private route handling
//!
//! a veilid private route is one-way. it's a route *to* whoever allocated it.

use std::time::Duration;

use veilid_core::{RouteId, VeilidAPIError};

use crate::veilid::{Node, NodeError, error::VeilidError};

/// total allocation before giving up.
const ALLOC_ATTEMPTS: u32 = 3;
/// backoff between allocation attempts.
const ALLOC_BACKOFF: Duration = Duration::from_millis(500);

/// a route other nodes can use to connect to us
pub struct OwnedRoute {
    node: Node,
    route: Route,
}

impl std::fmt::Debug for OwnedRoute {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OwnedRoute")
            .field("route", &self.route)
            .finish_non_exhaustive()
    }
}

impl OwnedRoute {
    /// allocates a new route, retrying on failure
    /// (this can take a hot second sometimes, even on the happy path)
    pub async fn alloc(node: &Node) -> Result<Self, VeilidError> {
        let api = node.api();
        let mut attempts = 0;

        loop {
            attempts += 1;
            let started = std::time::Instant::now();
            match api.new_private_route().await {
                Ok(route) => {
                    tracing::info!(
                        route = %route.route_id,
                        elapsed_ms = started.elapsed().as_millis(),
                        "new private route allocated"
                    );
                    return Ok(Self {
                        node: node.clone(),
                        route: Route::new(route.route_id, route.blob),
                    });
                }
                // error cases where there's no point in retrying
                Err(VeilidAPIError::NotInitialized) => return Err(NodeError::Closed.into()),
                // and retry when veilid tells us to 😇
                Err(VeilidAPIError::TryAgain { .. }) if attempts < ALLOC_ATTEMPTS => {
                    tracing::warn!(attempt = attempts, "retrying route allocation");
                    veilid_core::tools::sleep(
                        u32::try_from(ALLOC_BACKOFF.as_millis()).expect("invalid backoff time"),
                    )
                    .await;
                }
                // alas...
                Err(error) => return Err(VeilidError::Allocation { attempts, error }),
            }
        }
    }

    pub fn id(&self) -> &RouteId {
        self.route.id()
    }

    /// the publishable blob
    /// this is what another node needs to connect to us
    pub fn blob(&self) -> &[u8] {
        self.route.blob()
    }

    /// frees the route. (local, no network round-trip)
    pub fn release(self) {
        self.route.release(&self.node);
    }
}

/// shared route wrapper
#[derive(Debug)]
struct Route {
    id: RouteId,
    blob: Vec<u8>,
}

impl Route {
    fn new(id: RouteId, blob: Vec<u8>) -> Self {
        Self { id, blob }
    }

    fn id(&self) -> &RouteId {
        &self.id
    }

    fn blob(&self) -> &[u8] {
        &self.blob
    }

    /// frees the route. (local, no network round-trip)
    fn release(&self, node: &Node) {
        match node.api().release_private_route(self.id.clone()) {
            Ok(()) => tracing::info!(route = %self.id, "route released"),
            Err(e) => tracing::warn!(route = %self.id, error = %e, "route release failed"),
        }
    }
}
