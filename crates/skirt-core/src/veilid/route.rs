//! private route handling
//!
//! a veilid private route is one-way. it's a route *to* whoever allocated it.

use veilid_core::{PrivateSpec, RouteId, Sequencing};

use crate::veilid::Node;
use crate::veilid::error::VeilidError;
use crate::veilid::retry::{RetryPolicy, with_retry};

/// sequencing for the private routes we allocate.
/// i.e. routes for for incoming data.
/// in theory perhaps unordered would be better since we want to give quic full control over retransmission.
/// but in testing unordered let to far more failures to allocate routes and general stability issues.
/// and unlike [`crate::session::FRAME_SEQUENCING`] it seemed to only minorly impact the quic RTT.
pub(crate) const ROUTE_SEQUENCING: Sequencing = Sequencing::PreferOrdered;

/// a route other nodes can use to connect to us
pub struct OwnedRoute {
    node: Node,
    id: RouteId,
    blob: Vec<u8>,
}

impl std::fmt::Debug for OwnedRoute {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OwnedRoute")
            .field("route", &self.id)
            .finish_non_exhaustive()
    }
}

impl OwnedRoute {
    /// allocates a new route, retrying on failure
    /// (this can take a hot second sometimes, even on the happy path)
    pub async fn alloc(node: &Node) -> Result<Self, VeilidError> {
        let route_spec = PrivateSpec {
            sequencing: ROUTE_SEQUENCING,
            ..Default::default()
        };
        let started = std::time::Instant::now();
        let route = with_retry("route allocation", RetryPolicy::ALLOC, || {
            node.api().new_custom_private_route(route_spec.clone())
        })
        .await?;
        tracing::info!(
            route = %route.route_id,
            elapsed_ms = started.elapsed().as_millis(),
            "new private route allocated"
        );
        Ok(Self {
            node: node.clone(),
            id: route.route_id,
            blob: route.blob,
        })
    }

    pub fn id(&self) -> &RouteId {
        &self.id
    }

    /// the publishable blob
    /// this is what another node needs to connect to us
    pub fn blob(&self) -> &[u8] {
        &self.blob
    }
}

impl Drop for OwnedRoute {
    // the caller owns the route:
    // veilid reclaims nothing by default.
    // we have to ensure we clean up private routes appropriately.
    fn drop(&mut self) {
        match self.node.api().release_private_route(self.id.clone()) {
            Ok(()) => tracing::info!(route = %self.id, "route released"),
            Err(e) => match &e {
                // route was already dead or the api is shutting down
                veilid_core::VeilidAPIError::InvalidArgument { .. }
                | veilid_core::VeilidAPIError::NotInitialized => {
                    tracing::debug!(route = %self.id, error = %e, "route already released");
                }
                _ => tracing::warn!(route = %self.id, error = %e, "route release failed"),
            },
        }
    }
}
