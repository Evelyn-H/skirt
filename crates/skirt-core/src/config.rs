//! persistent identity of one skirt service.

use std::net::SocketAddr;

use serde::{Deserialize, Serialize};

use crate::veilid::keys;

/// everything you need to run the service.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServiceConfig {
    address: keys::Address,
    keypair: keys::KeyPair,
    local: SocketAddr,
}

impl ServiceConfig {
    pub fn new(address: keys::Address, keypair: keys::KeyPair, local: SocketAddr) -> Self {
        Self {
            address,
            keypair,
            local,
        }
    }

    /// stable address of the dht record for this service
    pub fn address(&self) -> &keys::Address {
        &self.address
    }

    /// the owner keypair, needed to write (republish routes) to the record.
    pub fn keypair(&self) -> &keys::KeyPair {
        &self.keypair
    }

    /// the local socket this service is exposing over skirt
    pub fn local(&self) -> SocketAddr {
        self.local
    }
}
