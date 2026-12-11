//! dht records handling
//!
//! two variants:
//! - service writer: used by the node that runs a service, needs/creates owner key
//! - service reader: for reading service records as a client

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use skirt_node::{Connection, ConnectionError};
use veilid_core::{DHTSchema, KeyPair, ValueData, VeilidAPIError};

use crate::codec;
use crate::veilid::keys;

/// subkeys per service record.
/// 32 is the max count where veilid still gives us the full 32 KiB per subkey.
pub const SERVICE_SUBKEYS: u16 = 32;

/// the subkey the service route lives in.
/// the other subkeys are for potential future service route redundancy, unused as of now
pub const ROUTE_SUBKEY: u32 = 0;

/// wire format for the route blob in the subkey.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PublishedRoute {
    pub blob: Bytes,
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum DhtError {
    #[error(transparent)]
    Connection(#[from] ConnectionError),
    #[error(transparent)]
    Veilid(#[from] VeilidAPIError),
    #[error(transparent)]
    Codec(#[from] codec::CodecError),
    #[error("subkey {0} is empty")]
    Empty(u32),
    #[error("subkey {0} was written by someone else")]
    LostWrite(u32),
    #[error("record has no owner keypair")]
    NoOwner,
}

/// a service record we own.
/// we hold the owner keypair and are the only writer.
pub struct ServiceWriter {
    address: keys::Address,
    #[allow(dead_code, reason = "make ownership explicit")]
    owner: KeyPair,
}

impl ServiceWriter {
    /// creates a record and opens it for writing.
    pub async fn create(connection: &Connection) -> Result<Self, DhtError> {
        let context = connection.routing_context()?;
        let schema = DHTSchema::dflt(SERVICE_SUBKEYS)?;

        let created = context
            .create_dht_record(keys::CRYPTO_KIND, schema, None)
            .await?;
        let owner = created.owner_keypair().ok_or(DhtError::NoOwner)?.clone();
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
        Ok(Self { address, owner })
    }

    pub fn address(&self) -> &keys::Address {
        &self.address
    }

    /// publishes a new route to a given subkey
    pub async fn publish(
        &self,
        connection: &Connection,
        subkey: u32,
        route: &PublishedRoute,
    ) -> Result<(), DhtError> {
        let payload = codec::encode(route)?;
        let result = connection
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
            Some(_) => Err(DhtError::LostWrite(subkey)),
        }
    }
}

/// a service record we follow.
/// opened by address, watched for changes.
pub struct ServiceReader {
    address: keys::Address,
}

impl ServiceReader {
    /// opens a record and watches every subkey.
    /// any watch updates will come in through the veilid update events
    pub async fn open(connection: &Connection, address: keys::Address) -> Result<Self, DhtError> {
        let context = connection.routing_context()?;
        let _ = context
            .open_dht_record(address.to_veilid(), None, None)
            .await?;
        context
            .watch_dht_values(address.to_veilid(), None, None, None)
            .await?;
        tracing::info!(address = %address, "record opened and watched");
        Ok(Self { address })
    }

    pub fn address(&self) -> &keys::Address {
        &self.address
    }

    /// reads and decodes one subkey.
    /// forces a network refresh.
    pub async fn read(
        &self,
        connection: &Connection,
        subkey: u32,
    ) -> Result<PublishedRoute, DhtError> {
        let value: Option<ValueData> = connection
            .routing_context()?
            .get_dht_value(self.address.to_veilid(), subkey, true)
            .await?;
        let value = value.ok_or(DhtError::Empty(subkey))?;
        Ok(codec::decode(value.data())?)
    }
}
