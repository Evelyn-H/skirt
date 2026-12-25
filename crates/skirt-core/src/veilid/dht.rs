//! dht records handling
//!
//! - service writer: used by the node that runs a service. needs owner key
//! - service reader: for reading service records as a client

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use veilid_core::tools::parking_lot::RwLock;
use veilid_core::{DHTSchema, KeyPair, ValueData};

use crate::codec;
use crate::config::ServiceConfig;
use crate::keys::{Address, CRYPTO_KIND};
use crate::veilid::Node;
use crate::veilid::error::VeilidError;
use crate::veilid::route::OwnedRoute;

/// subkeys per service record.
/// 32 is the max count where veilid still gives us the full 32 KiB per subkey.
/// we don't use all of these now, but this gives us flexibilty in the future
const SERVICE_SUBKEYS: u16 = 32;

/// subkey index for the route
const ROUTE_SUBKEY: u32 = 0;

/// wire format for the route blob
#[derive(Debug, Clone, Serialize, Deserialize)]
struct PublishedRoute {
    blob: Bytes,
}

/// writer for a service dht record.
pub struct ServiceWriter {
    node: Node,
    address: Address,
    #[allow(dead_code, reason = "make ownership explicit")]
    owner: KeyPair,
    // rwlock for interior mutability
    route: RwLock<OwnedRoute>,
}

impl ServiceWriter {
    /// creates a new service record and opens it
    pub async fn create(node: &Node) -> Result<Self, VeilidError> {
        let context = node.routing_context()?;
        let schema = DHTSchema::dflt(SERVICE_SUBKEYS)?;

        let descriptor = context.create_dht_record(CRYPTO_KIND, schema, None).await?;
        let owner = descriptor
            .owner_keypair()
            .ok_or(VeilidError::NoOwner)?
            .clone();
        // `create_dht_record` gives us default encryption, by well, default
        // so we do some juggling to drop the defult encruption,
        // because a skirt address is public anyway and the added encryption key would double the length.
        let bare = veilid_core::RecordKey::from_opaque(descriptor.key().opaque(), None);
        let address = Address::from_veilid(bare);
        context.close_dht_record(descriptor.key()).await?;
        // reopen without the default encryption key
        let _ = context
            .open_dht_record(address.to_veilid(), Some(owner.clone()), None)
            .await?;

        tracing::info!(address = %address, "new service record created");
        Self::with_route(node, address, owner).await
    }

    /// opens an existing service record
    pub async fn open(node: &Node, config: &ServiceConfig) -> Result<Self, VeilidError> {
        let context = node.routing_context()?;
        let _ = context
            .open_dht_record(
                config.address().to_veilid(),
                Some(config.keypair().to_veilid()),
                None,
            )
            .await?;
        tracing::info!(address = %config.address(), "record opened");
        Self::with_route(node, config.address().clone(), config.keypair().to_veilid()).await
    }

    /// constructs a new service writer with a fresh route for the given record
    async fn with_route(
        node: &Node,
        address: Address,
        owner: KeyPair,
    ) -> Result<Self, VeilidError> {
        let route = OwnedRoute::alloc(node).await?;
        let writer = Self {
            node: node.clone(),
            address,
            owner,
            route: RwLock::new(route),
        };
        let blob = writer.route.read().blob().to_vec();
        if let Err(e) = writer.publish_subkey(ROUTE_SUBKEY, &blob).await {
            writer.route.into_inner().release();
            return Err(e);
        }
        tracing::info!(address = %writer.address, route = %writer.route_id(), "service record ready");
        Ok(writer)
    }

    /// refreshes the route
    pub async fn rotate(&self) -> Result<(), VeilidError> {
        let route = OwnedRoute::alloc(&self.node).await?;
        let blob = route.blob().to_vec();
        if let Err(e) = self.publish_subkey(ROUTE_SUBKEY, &blob).await {
            route.release();
            return Err(e);
        }
        *self.route.write() = route;
        Ok(())
    }

    /// publishes a route to a given subkey
    async fn publish_subkey(&self, subkey: u32, blob: &[u8]) -> Result<(), VeilidError> {
        let published_route = PublishedRoute {
            blob: Bytes::copy_from_slice(blob),
        };
        let payload = codec::encode(&published_route)?;
        let result = self
            .node
            .routing_context()?
            .set_dht_value(
                self.address.to_veilid(),
                subkey,
                payload,
                Some(veilid_core::SetDHTValueOptions {
                    // `allow_offline: false` to ensure we don't falsely assume
                    // the value has been written to the network when it hasn't
                    allow_offline: Some(veilid_core::AllowOffline(false)),
                    ..Default::default()
                }),
            )
            .await?;

        match result {
            None => {
                tracing::info!(record = %self.address, subkey, "route published");
                Ok(())
            }
            Some(_) => Err(VeilidError::LostWrite(subkey)),
        }
    }

    pub fn address(&self) -> &Address {
        &self.address
    }

    pub fn route_id(&self) -> veilid_core::RouteId {
        self.route.read().id().clone()
    }
}

/// reader for a service dht record
#[derive(Clone)]
pub struct ServiceReader {
    node: Node,
    address: Address,
}

impl ServiceReader {
    /// opens a service record and watches every subkey.
    /// any watch updates will come in through the veilid update events
    pub async fn open(node: &Node, address: Address) -> Result<Self, VeilidError> {
        let context = node.routing_context()?;
        let _ = context
            .open_dht_record(address.to_veilid(), None, None)
            .await?;
        context
            .watch_dht_values(address.to_veilid(), None, None, None)
            .await?;
        tracing::info!(address = %address, "service record opened and watched");
        Ok(Self {
            node: node.clone(),
            address,
        })
    }

    pub fn address(&self) -> &Address {
        &self.address
    }

    /// imports the currently published route
    /// since we've always got a watch this should be live(ish)
    pub async fn import(&self) -> Result<veilid_core::RouteId, VeilidError> {
        let value: Option<ValueData> = self
            .node
            .routing_context()?
            .get_dht_value(self.address.to_veilid(), ROUTE_SUBKEY, false)
            .await?;
        let value = value.ok_or(VeilidError::Empty(ROUTE_SUBKEY))?;
        let published: PublishedRoute = codec::decode(value.data())?;
        Ok(self.node.import_route(&published.blob)?)
    }
}
