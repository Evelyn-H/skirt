use std::net::SocketAddr;

use clap::{Args, Parser, Subcommand};

#[derive(Debug, Parser)]
#[command(
    name = "skirt",
    version,
    about = "a socks5 proxy and tunnel over veilid"
)]
pub struct Cli {
    /// verbose logging: -v is info, -vv is debug
    #[arg(short = 'v', long = "verbose", action = clap::ArgAction::Count, global = true)]
    pub verbose: u8,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// proxy a single remote service to a local socket.
    Tunnel(TunnelArgs),
    /// run a socks5 proxy. `<address>.skirt` dns lookups will be forwarded to remote skirt services.
    Proxy(ProxyArgs),
    /// expose local services over skirt.
    Serve(ServeArgs),
    /// manage local service configuration
    Service(ServiceArgs),
}

#[derive(Debug, Args)]
pub struct TunnelArgs {
    /// record key of the remote service.
    pub record: String,

    /// local address to listen on.
    #[arg(long, default_value = "127.0.0.1:8080")]
    pub listen: SocketAddr,
}

#[derive(Debug, Args)]
pub struct ProxyArgs {
    /// local address to listen on.
    #[arg(long, default_value = "127.0.0.1:1080")]
    pub listen: SocketAddr,
}

#[derive(Debug, Args)]
#[command(
    after_help = "the record key is a bearer capability: anyone who has it can reach the service."
)]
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
    /// create a record, save it to services.toml and identities.toml, print the record key.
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
