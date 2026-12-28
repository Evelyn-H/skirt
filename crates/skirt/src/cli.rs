use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;

use clap::{Args, Parser, Subcommand};
use skirt_core::keys::Address;

const DEFAULT_TUNNEL_LOCAL: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8080);
const DEFAULT_PROXY_LOCAL: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1080);

#[derive(Debug, Parser)]
#[command(
    name = "skirt",
    version,
    about = "a tunnel and socks5 proxy over veilid"
)]
pub struct Cli {
    /// verbose logging: -v is info, -vv is debug
    #[arg(
        short = 'v',
        long = "verbose",
        action = clap::ArgAction::Count,
        global = true,
        help_heading = "Global"
    )]
    pub verbose: u8,

    /// directory holding the config files.
    /// defaults to `SKIRT_CONFIG` if set, or else the platform config directory.
    #[arg(
        short = 'c',
        long = "config",
        value_name = "DIR",
        global = true,
        help_heading = "Global"
    )]
    pub config_dir: Option<PathBuf>,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// forward a local socket to a remote service.
    Tunnel(TunnelArgs),
    /// run a socks5 proxy. `<address>.skirt` dns lookups will be forwarded to remote skirt services.
    Proxy(ProxyArgs),
    /// expose local services over skirt.
    ///
    /// the address is a bearer capability: anyone who has it can reach the service!
    Serve(ServeArgs),
    /// manage saved services and tunnels
    Config(ConfigArgs),
}

#[derive(Debug, Args)]
pub struct TunnelArgs {
    /// address of the remote service.
    #[arg(value_name = "ADDRESS", conflicts_with = "only")]
    pub address: Option<Address>,

    /// local socket to listen on.
    #[arg(
        long,
        value_name = "LOCAL",
        default_value_t = DEFAULT_TUNNEL_LOCAL,
        requires = "address",
        conflicts_with = "only"
    )]
    pub local: SocketAddr,

    /// tunnels to open, by name from tunnels.toml.
    /// repeatable. defaults to all saved tunnels.
    #[arg(long, value_name = "NAME", conflicts_with_all = ["address", "local"])]
    pub only: Vec<String>,
}

#[derive(Debug, Args)]
pub struct ProxyArgs {
    /// local socket to listen on.
    #[arg(value_name = "LOCAL", default_value_t = DEFAULT_PROXY_LOCAL)]
    pub local: SocketAddr,
}

#[derive(Debug, Args)]
pub struct ServeArgs {
    /// local socket to expose as a one-off service.
    #[arg(value_name = "LOCAL", conflicts_with = "only")]
    pub local: Option<SocketAddr>,

    /// services to run, by name from services.toml.
    /// repeatable. defaults to all saved services.
    #[arg(long, value_name = "NAME")]
    pub only: Vec<String>,
}

#[derive(Debug, Args)]
pub struct ConfigArgs {
    #[command(subcommand)]
    pub command: ConfigCommand,
}

#[derive(Debug, Subcommand)]
pub enum ConfigCommand {
    /// print the config and cache directories and which config files exist.
    Dirs,
    /// manage saved services in services.toml.
    #[command(subcommand)]
    Service(ServiceCommand),
    /// manage saved tunnels in tunnels.toml.
    #[command(subcommand)]
    Tunnel(TunnelCommand),
}

#[derive(Debug, Subcommand)]
pub enum ServiceCommand {
    /// create a service with a new address,
    /// save it to services.toml and identities.toml, and print the address.
    New {
        /// service name.
        name: String,
        /// local socket to expose.
        local: SocketAddr,
    },
    /// change the local socket a service exposes.
    SetLocal {
        /// service name.
        name: String,
        /// local socket to expose.
        local: SocketAddr,
    },
    /// list saved services.
    List,
    /// remove a saved service.
    Remove {
        /// service name.
        name: String,
        /// also remove its identity, unless another service still uses it.
        #[arg(long)]
        remove_identity: bool,
    },
    /// list identities not used by any saved service, and remove them after confirmation.
    PruneIdentities,
}

#[derive(Debug, Subcommand)]
pub enum TunnelCommand {
    /// create a tunnel from a local socket to a remote service.
    New {
        /// tunnel name.
        name: String,
        /// local socket to listen on.
        local: SocketAddr,
        /// address of the remote service.
        address: Address,
    },
    /// change the local socket a tunnel listens on.
    SetLocal {
        /// tunnel name.
        name: String,
        /// local socket to listen on.
        local: SocketAddr,
    },
    /// list saved tunnels.
    List,
    /// remove a saved tunnel.
    Remove {
        /// tunnel name.
        name: String,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;
    use skirt_core::config::{IDENTITIES_FILE, SERVICES_FILE, TUNNELS_FILE};

    const ADDRESS: &str = "roy52bis5foovumoukjb6ekqo6zp5bnf73njkvi2o6c5wpnqfkba";

    fn parse(args: &[&str]) -> Result<Cli, clap::Error> {
        Cli::try_parse_from(std::iter::once("skirt").chain(args.iter().copied()))
    }

    fn all_help(cmd: &clap::Command) -> String {
        let mut out = cmd.clone().render_long_help().to_string();
        for sub in cmd.get_subcommands() {
            out.push_str(&all_help(sub));
        }
        out
    }

    #[test]
    fn help_names_the_config_files() {
        // clap derive help strings are literals, so guard against drift from the consts.
        let help = all_help(&Cli::command());
        for file in [SERVICES_FILE, TUNNELS_FILE, IDENTITIES_FILE] {
            assert!(help.contains(file), "{file} missing from help");
        }
    }

    #[test]
    fn serve_local_conflicts_with_only() {
        assert!(parse(&["serve", "127.0.0.1:9000", "--only", "media"]).is_err());
        let cli = parse(&["serve", "--only", "media"]).unwrap();
        let Command::Serve(args) = cli.command else {
            panic!("expected serve");
        };
        assert_eq!(args.only, ["media"]);
        assert!(args.local.is_none());
        let cli = parse(&["serve", "127.0.0.1:9000"]).unwrap();
        let Command::Serve(args) = cli.command else {
            panic!("expected serve");
        };
        assert_eq!(args.local, Some("127.0.0.1:9000".parse().unwrap()));
    }

    #[test]
    fn tunnel_address_only_uses_default_local() {
        let cli = parse(&["tunnel", ADDRESS]).unwrap();
        let Command::Tunnel(args) = cli.command else {
            panic!("expected tunnel");
        };
        assert_eq!(args.address.unwrap(), ADDRESS.parse::<Address>().unwrap());
        assert_eq!(args.local, SocketAddr::from(([127, 0, 0, 1], 8080)));
    }

    #[test]
    fn tunnel_custom_local() {
        let cli = parse(&["tunnel", "--local", "127.0.0.1:4242", ADDRESS]).unwrap();
        let Command::Tunnel(args) = cli.command else {
            panic!("expected tunnel");
        };
        assert_eq!(args.local, SocketAddr::from(([127, 0, 0, 1], 4242)));
    }

    #[test]
    fn tunnel_only_needs_no_address() {
        let cli = parse(&["tunnel", "--only", "media"]).unwrap();
        let Command::Tunnel(args) = cli.command else {
            panic!("expected tunnel");
        };
        assert!(args.address.is_none());
        assert_eq!(args.only, ["media"]);
        assert!(parse(&["tunnel", "--only", "media", ADDRESS]).is_err());
        assert!(parse(&["tunnel", "--only", "media", "--local", "127.0.0.1:1"]).is_err());
    }

    #[test]
    fn tunnel_bare_runs_all_saved() {
        let cli = parse(&["tunnel"]).unwrap();
        let Command::Tunnel(args) = cli.command else {
            panic!("expected tunnel");
        };
        assert!(args.address.is_none());
        assert_eq!(args.only, [] as [std::string::String; 0]);
        // --local only applies to an ad-hoc address
        assert!(parse(&["tunnel", "--local", "127.0.0.1:1"]).is_err());
    }

    #[test]
    fn config_requires_subcommand() {
        assert!(parse(&["config"]).is_err());
        let cli = parse(&["config", "dirs"]).unwrap();
        let Command::Config(args) = cli.command else {
            panic!("expected config");
        };
        assert!(matches!(args.command, ConfigCommand::Dirs));
    }

    #[test]
    fn config_dir_is_global() {
        let cli = parse(&["-c", "/tmp/skirt", "config", "dirs"]).unwrap();
        assert_eq!(
            cli.config_dir.as_deref(),
            Some(std::path::Path::new("/tmp/skirt"))
        );
    }

    #[test]
    fn config_service_and_tunnel_parse() {
        let cli = parse(&["config", "service", "new", "media", "127.0.0.1:8080"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Config(ConfigArgs {
                command: ConfigCommand::Service(ServiceCommand::New { .. })
            })
        ));
        let cli = parse(&["config", "service", "remove", "media", "--remove-identity"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Config(ConfigArgs {
                command: ConfigCommand::Service(ServiceCommand::Remove {
                    remove_identity: true,
                    ..
                })
            })
        ));
        let cli = parse(&["config", "service", "prune-identities"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Config(ConfigArgs {
                command: ConfigCommand::Service(ServiceCommand::PruneIdentities)
            })
        ));
        let cli = parse(&[
            "config",
            "tunnel",
            "new",
            "media",
            "127.0.0.1:4242",
            ADDRESS,
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Command::Config(ConfigArgs {
                command: ConfigCommand::Tunnel(TunnelCommand::New { .. })
            })
        ));
    }

    #[test]
    fn proxy_local_is_positional() {
        let cli = parse(&["proxy"]).unwrap();
        let Command::Proxy(args) = cli.command else {
            panic!("expected proxy");
        };
        assert_eq!(args.local, SocketAddr::from(([127, 0, 0, 1], 1080)));
        let cli = parse(&["proxy", "127.0.0.1:1081"]).unwrap();
        let Command::Proxy(args) = cli.command else {
            panic!("expected proxy");
        };
        assert_eq!(args.local, SocketAddr::from(([127, 0, 0, 1], 1081)));
    }
}
