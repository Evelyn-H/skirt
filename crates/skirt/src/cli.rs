use std::net::SocketAddr;

use clap::{Args, Parser, Subcommand};

#[derive(Debug, Parser)]
#[command(name = "skirt", version, about = "a socks5 proxy and tunnel over veilid")]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// forward a local port to a single remote service.
    Tunnel(TunnelArgs),
    /// run a socks5 proxy. `<record key>.skirt` dns lookups will be forwarded to remote skirt services.
    Proxy(ProxyArgs),
    /// expose local services over skirt.
    Serve(ServeArgs),
    /// manage services saved in services.toml.
    Service(ServiceArgs),
}

#[derive(Debug, Args)]
pub struct TunnelArgs {
    /// record key of the remote service.
    pub record: String,

    /// local address to listen on.
    #[arg(long, default_value = "127.0.0.1:4242")]
    pub listen: SocketAddr,
}

#[derive(Debug, Args)]
pub struct ProxyArgs {
    /// local address to listen on.
    #[arg(long, default_value = "127.0.0.1:1080")]
    pub listen: SocketAddr,
}

#[derive(Debug, Args)]
#[command(after_help = "the record key is a bearer capability: anyone who has it can reach the service. there is no authentication in this version.")]
pub struct ServeArgs {
    /// service to run, by name from services.toml. defaults to all of them.
    #[arg(long, value_name = "NAME")]
    pub service: Vec<String>,

    /// expose a local address with an ephemeral identity and record key, printed at startup.
    #[arg(long, value_name = "ADDR")]
    pub target: Vec<SocketAddr>,
}

#[derive(Debug, Args)]
pub struct ServiceArgs {
    #[command(subcommand)]
    pub command: ServiceCommand,
}

#[derive(Debug, Subcommand)]
pub enum ServiceCommand {
    /// create a record, save it to services.toml and identity.toml, print the record key.
    New {
        /// service name.
        name: String,
        /// local address to expose.
        address: SocketAddr,
    },
    /// change the local address of a service.
    Edit {
        /// service name.
        name: String,
        /// local address to expose.
        address: SocketAddr,
    },
    /// list saved services.
    List,
    /// remove service configuration. does not delete its record.
    Remove { name: String },
}
