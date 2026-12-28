//! skirt configuration.

pub(crate) mod files;
pub(crate) mod paths;

use std::net::SocketAddr;
use std::path::PathBuf;

use crate::keys::{Address, KeyPair};
pub use files::Configs;
pub use paths::{IDENTITIES_FILE, SERVICES_FILE, TUNNELS_FILE};

/// either an existing persisted service, or an ephemeral one exposing a local socket.
#[derive(Debug, Clone)]
pub struct ServiceSpec(ServiceSpecKind);

#[derive(Debug, Clone)]
enum ServiceSpecKind {
    Persistent(ServiceConfig),
    Ephemeral { local: SocketAddr },
}

impl ServiceSpec {
    /// loads an existing persisted service.
    pub fn persistent(config: ServiceConfig) -> Self {
        Self(ServiceSpecKind::Persistent(config))
    }

    /// creates a new ephemeral service exposing `local`.
    pub fn ephemeral(local: SocketAddr) -> Self {
        Self(ServiceSpecKind::Ephemeral { local })
    }

    /// service name.
    /// None for ephemeral services.
    pub fn name(&self) -> Option<&str> {
        match &self.0 {
            ServiceSpecKind::Persistent(config) => Some(config.name()),
            ServiceSpecKind::Ephemeral { local: _ } => None,
        }
    }

    /// the local socket the service exposes over skirt.
    pub fn local(&self) -> SocketAddr {
        match &self.0 {
            ServiceSpecKind::Persistent(config) => config.local(),
            ServiceSpecKind::Ephemeral { local } => *local,
        }
    }

    /// the persisted config, if this is a persistent service.
    pub fn config(&self) -> Option<&ServiceConfig> {
        match &self.0 {
            ServiceSpecKind::Persistent(config) => Some(config),
            ServiceSpecKind::Ephemeral { .. } => None,
        }
    }
}

/// everything you need to run a persistent service.
#[derive(Debug, Clone)]
pub struct ServiceConfig {
    name: String,
    address: Address,
    keypair: KeyPair,
    local: SocketAddr,
}

impl ServiceConfig {
    pub(crate) fn new(name: String, address: Address, keypair: KeyPair, local: SocketAddr) -> Self {
        Self {
            name,
            address,
            keypair,
            local,
        }
    }

    /// service name
    pub fn name(&self) -> &str {
        &self.name
    }

    /// stable address of the dht record for this service
    pub fn address(&self) -> &Address {
        &self.address
    }

    /// the owner keypair, needed to write (republish routes) to the record.
    pub fn keypair(&self) -> &KeyPair {
        &self.keypair
    }

    /// the local socket this service is exposing over skirt
    pub fn local(&self) -> SocketAddr {
        self.local
    }
}

/// config for a tunnel from a local port to a remote service.
#[derive(Debug, Clone)]
pub struct TunnelConfig {
    name: String,
    address: Address,
    local: SocketAddr,
}

impl TunnelConfig {
    pub(crate) fn new(name: String, address: Address, local: SocketAddr) -> Self {
        Self {
            name,
            address,
            local,
        }
    }

    /// tunnel name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// the remote service's address.
    pub fn address(&self) -> &Address {
        &self.address
    }

    /// the local socket this tunnel listens on.
    pub fn local(&self) -> SocketAddr {
        self.local
    }
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ConfigError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Toml(#[from] toml_edit::TomlError),
    #[error(transparent)]
    De(#[from] toml_edit::de::Error),
    #[error("could not locate the home directory")]
    NoHome,
    #[error("invalid name '{0}': use ascii letters, digits, '-' and '_'")]
    InvalidName(String),
    #[error("entry '{0}' already exists")]
    AlreadyExists(String),
    #[error("no entry named '{0}'")]
    NotFound(String),
    #[error("service '{name}' uses {address}, which has no identity in {file}")]
    MissingIdentity {
        name: String,
        address: Address,
        file: PathBuf,
    },
}
