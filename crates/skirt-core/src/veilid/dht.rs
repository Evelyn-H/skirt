//! dht records handling
//!
//! two variants:
//! - service writer: used by the node that runs a service, needs/creates owner key
//! - service reader: for reading service records as a client

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use skirt_node::Node;
use veilid_core::{DHTSchema, KeyPair, ValueData};

use crate::codec;
use crate::veilid::error::Error;
use crate::veilid::keys;
use crate::veilid::route::{OwnedRoute, RemoteRoute};

/// subkeys per service record.
/// 32 is the max count where veilid still gives us the full 32 KiB per subkey.
const SERVICE_SUBKEYS: u16 = 32;

/// the subkey the service route lives in.
/// the other subkeys are for potential future service route redundancy, unused as of now
const ROUTE_SUBKEY: u32 = 0;

/// wire format for the route blob in the subkey.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct PublishedRoute {
    blob: Bytes,
}

/// a service record we own.
/// we hold the owner keypair and are the only writer, and the route published in it.
pub struct ServiceWriter {
    node: Node,
    address: keys::Address,
    #[allow(dead_code, reason = "make ownership explicit")]
    owner: KeyPair,
    route: OwnedRoute,
}

impl ServiceWriter {
    /// creates a record and opens it for writing.
    pub async fn create(node: &Node) -> Result<Self, Error> {
        let context = node.routing_context()?;
        let schema = DHTSchema::dflt(SERVICE_SUBKEYS)?;

        let created = context
            .create_dht_record(keys::CRYPTO_KIND, schema, None)
            .await?;
        let owner = created.owner_keypair().ok_or(Error::NoOwner)?.clone();
        // `create_dht_record` always creates new records with default encryption enabled,
        // wwe drop it, because a skirt address is public and the added encryption key would double its length.
        let bare = veilid_core::RecordKey::from_opaque(created.key().opaque(), None);
        let address = keys::Address::from_veilid(bare);
        context.close_dht_record(created.key()).await?;

        // and then reopen without the default encryption key
        let _ = context
            .open_dht_record(address.to_veilid(), Some(owner.clone()), None)
            .await?;

        tracing::info!(address = %address, "record created");
        let route = OwnedRoute::alloc(node).await?;
        let writer = Self {
            node: node.clone(),
            address,
            owner,
            route,
        };
        if let Err(e) = writer.publish().await {
            let Self { route, .. } = writer;
            route.release(node);
            return Err(e);
        }
        tracing::info!(address = %writer.address, route = %writer.route.id(), "service ready");
        Ok(writer)
    }

    pub fn address(&self) -> &keys::Address {
        &self.address
    }

    pub fn route_id(&self) -> &veilid_core::RouteId {
        self.route.id()
    }

    /// replaces the published route with a fresh one.
    /// the current route is assumed dead.
    pub async fn rotate(&mut self) -> Result<(), Error> {
        let route = OwnedRoute::alloc(&self.node).await?;
        if let Err(e) = self.publish_subkey(ROUTE_SUBKEY, &route).await {
            route.release(&self.node);
            return Err(e);
        }
        // the old route already died in veilid, nothing left to release
        let _dead = std::mem::replace(&mut self.route, route);
        Ok(())
    }

    /// publishes a new route
    async fn publish(&self) -> Result<(), Error> {
        self.publish_subkey(ROUTE_SUBKEY, &self.route).await
    }

    /// publishes a new route to a given subkey
    async fn publish_subkey(&self, subkey: u32, route: &OwnedRoute) -> Result<(), Error> {
        let published_route = PublishedRoute {
            blob: Bytes::copy_from_slice(route.blob()),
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
                    // `allow_offline` is off to ensure we don't falsely assume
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
            Some(_) => Err(Error::LostWrite(subkey)),
        }
    }
}

/// a service record we follow.
/// opened by address, watched for changes.
#[derive(Clone)]
pub struct ServiceReader {
    node: Node,
    address: keys::Address,
}

impl ServiceReader {
    /// opens a record and watches every subkey.
    /// any watch updates will come in through the veilid update events
    pub async fn open(node: &Node, address: keys::Address) -> Result<Self, Error> {
        let context = node.routing_context()?;
        let _ = context
            .open_dht_record(address.to_veilid(), None, None)
            .await?;
        context
            .watch_dht_values(address.to_veilid(), None, None, None)
            .await?;
        tracing::info!(address = %address, "record opened and watched");
        Ok(Self {
            node: node.clone(),
            address,
        })
    }

    pub fn address(&self) -> &keys::Address {
        &self.address
    }

    /// reads and decodes one subkey.
    ///
    /// reads the local copy: the open record is watched, and a watch push
    /// writes the local store before the update reaches us.
    pub async fn read(&self) -> Result<RemoteRoute, Error> {
        let value: Option<ValueData> = self
            .node
            .routing_context()?
            .get_dht_value(self.address.to_veilid(), ROUTE_SUBKEY, false)
            .await?;
        let value = value.ok_or(Error::Empty(ROUTE_SUBKEY))?;
        let published: PublishedRoute = codec::decode(value.data())?;
        RemoteRoute::import(&self.node, &published.blob)
    }
}
