//! private route handling
//!
//! a veilid private route is one-way.
//! it is a path *to* whoever allocated it, so both directions of a session need one.

use std::time::Duration;

use skirt_node::{Node, NodeError};
use veilid_core::{RouteId, VeilidAPIError};

use crate::veilid::error::Error;

/// retry attemps on allocation failure before giving up.
const ALLOC_ATTEMPTS: u32 = 5;

/// backoff between allocation attempts.
const ALLOC_BACKOFF: Duration = Duration::from_millis(500);

/// a route we allocated.
/// i.e. one that other nodes can use to connect to us
#[derive(Debug)]
pub struct OwnedRoute {
    route: Route,
}

impl OwnedRoute {
    /// allocates a route, retrying on failure
    /// this can take a hot second sometimes, even on the happy path.
    pub async fn alloc(node: &Node) -> Result<Self, Error> {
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
                        "route allocated"
                    );
                    return Ok(Self {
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
                // no more retries, give up
                Err(error) => return Err(Error::Allocation { attempts, error }),
            }
        }
    }

    pub fn id(&self) -> &RouteId {
        self.route.id()
    }

    /// the publishable blob.
    /// this is what another node needs to connect to this route
    pub fn blob(&self) -> &[u8] {
        self.route.blob()
    }

    pub fn release(self, node: &Node) {
        self.route.release(node);
    }
}

/// a route someone else allocated.
/// i.e. one that we use to connect to another node
#[derive(Debug)]
pub struct RemoteRoute {
    route: Route,
}

impl RemoteRoute {
    /// imports a published blob. local, no network round-trip.
    pub fn import(node: &Node, blob: &[u8]) -> Result<Self, Error> {
        let id = node.api().import_remote_private_route(blob.to_vec())?;
        tracing::debug!(route = %id, "route imported");
        Ok(Self {
            route: Route::new(id, blob.to_vec()),
        })
    }

    pub fn id(&self) -> &RouteId {
        self.route.id()
    }

    /// re-imports the stored blob,
    /// for when the veilid route cache entry expired but the route is still live.
    /// consumes the route so a stale id cannot be used by accident.
    pub fn reimport(self, node: &Node) -> Result<Self, Error> {
        let id = node
            .api()
            .import_remote_private_route(self.route.blob().to_vec())?;
        tracing::info!(route = %id, "route re-imported");
        Ok(Self {
            route: Route::new(id, self.route.into_blob()),
        })
    }

    pub fn release(self, node: &Node) {
        self.route.release(node);
    }

    /// a route for tests, without a veilid node to import through.
    #[cfg(test)]
    pub(crate) fn test_route(id: RouteId) -> Self {
        Self {
            route: Route::new(id, Vec::new()),
        }
    }
}

/// shared route plumbing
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

    fn into_blob(self) -> Vec<u8> {
        self.blob
    }

    /// frees the route. local, no network round-trip.
    fn release(&self, node: &Node) {
        match node.api().release_private_route(self.id.clone()) {
            Ok(()) => tracing::info!(route = %self.id, "route released"),
            Err(e) => tracing::warn!(route = %self.id, error = %e, "route release failed"),
        }
    }
}
