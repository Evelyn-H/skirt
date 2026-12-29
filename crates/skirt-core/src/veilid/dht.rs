//! dht records handling
//!
//! - service writer: used by the node that runs a service. needs owner key
//! - service reader: for reading service records as a client

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use veilid_core::tools::parking_lot::RwLock;
use veilid_core::{DHTSchema, VeilidAPIError};

use crate::codec;
use crate::config::ServiceConfig;
use crate::keys::{Address, CRYPTO_KIND, KeyPair};
use crate::veilid::Node;
use crate::veilid::error::VeilidError;
use crate::veilid::retry::{RetryPolicy, with_retry};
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

/// creates a new service record.
/// creates a new dht record, drops the default encryption key, and reopens it bare.
/// the record stays open on return.
/// local only: no need to be attached to the network.
pub async fn create_record(node: &Node) -> Result<(Address, KeyPair), VeilidError> {
    let context = node.routing_context()?;
    let schema = DHTSchema::dflt(SERVICE_SUBKEYS)?;

    let descriptor = context.create_dht_record(CRYPTO_KIND, schema, None).await?;
    let owner = KeyPair::from_veilid(&descriptor.owner_keypair().ok_or(VeilidError::NoOwner)?);
    // `create_dht_record` gives us default encryption, by well, default
    // so we do some juggling to drop the defult encruption,
    // because a skirt address is public anyway and the added encryption key would double the length.
    let bare = veilid_core::RecordKey::from_opaque(descriptor.key().opaque(), None);
    let address = Address::from_veilid(bare);
    context.close_dht_record(descriptor.key()).await?;
    // reopen without the default encryption key
    let key = address.to_veilid();
    let writer = owner.to_veilid();
    let _ = with_retry("open service record", RetryPolicy::DHT, || {
        context.open_dht_record(key.clone(), Some(writer.clone()), None)
    })
    .await?;

    tracing::info!(address = %address, "new service record created");
    Ok((address, owner))
}

impl ServiceWriter {
    /// creates a new service record and opens it
    pub async fn create(node: &Node) -> Result<Self, VeilidError> {
        let (address, owner) = create_record(node).await?;
        Self::with_route(node, address, owner).await
    }

    /// opens an existing service record
    pub async fn open(node: &Node, config: &ServiceConfig) -> Result<Self, VeilidError> {
        let context = node.routing_context()?;
        let key = config.address().to_veilid();
        let owner = config.keypair().to_veilid();
        let _ = with_retry("open service record", RetryPolicy::DHT, || {
            context.open_dht_record(key.clone(), Some(owner.clone()), None)
        })
        .await?;
        tracing::info!(address = %config.address(), "record opened");
        Self::with_route(node, config.address().clone(), config.keypair().clone()).await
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
        writer.publish_subkey(ROUTE_SUBKEY, &blob).await?;
        tracing::info!(address = %writer.address, route = %writer.route_id(), "service record ready");
        Ok(writer)
    }

    /// refreshes the route
    pub async fn rotate(&self) -> Result<(), VeilidError> {
        let route = OwnedRoute::alloc(&self.node).await?;
        let blob = route.blob().to_vec();
        self.publish_subkey(ROUTE_SUBKEY, &blob).await?;
        *self.route.write() = route;
        Ok(())
    }

    /// publishes a route to a given subkey
    async fn publish_subkey(&self, subkey: u32, blob: &[u8]) -> Result<(), VeilidError> {
        let published_route = PublishedRoute {
            blob: Bytes::copy_from_slice(blob),
        };
        let payload = codec::encode(&published_route)?;
        let context = self.node.routing_context()?;
        let key = self.address.to_veilid();
        with_retry("publish service route", RetryPolicy::DHT, || {
            let context = &context;
            let key = key.clone();
            let payload = payload.clone();
            async move {
                let result = context
                    .set_dht_value(
                        key,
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
                    None => Ok(()),
                    // Some(_) means a competing write won the race
                    // (or the network already held our value),
                    // treat as retryable.
                    Some(_) => Err(VeilidAPIError::try_again("lost write race")),
                }
            }
        })
        .await?;
        tracing::info!(record = %self.address, subkey, "route published");
        Ok(())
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
        let key = address.to_veilid();
        let _ = with_retry("open service record", RetryPolicy::DHT, || {
            context.open_dht_record(key.clone(), None, None)
        })
        .await?;
        context.watch_dht_values(key, None, None, None).await?;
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
        let context = self.node.routing_context()?;
        let key = self.address.to_veilid();
        // we retry the read when the subkey is empty,
        // it's not an error from veilid's perspective.
        // but we always expect there to be some data.
        // a lack thereof likely mean's we're in a race so retrying makes sense
        let value = with_retry("read service route", RetryPolicy::DHT, || {
            let context = &context;
            let key = key.clone();
            async move {
                match context.get_dht_value(key, ROUTE_SUBKEY, false).await? {
                    Some(value) => Ok(value),
                    // lil janky to falsely construct a `VeilidAPIError` here,
                    // but it makes it play nice with the retry code and
                    // makes sure we've got a sensible error message after failure
                    None => Err(VeilidAPIError::try_again("route subkey is empty")),
                }
            }
        })
        .await?;
        let published: PublishedRoute = codec::decode(value.data())?;
        Ok(self.node.import_route(&published.blob)?)
    }
}
