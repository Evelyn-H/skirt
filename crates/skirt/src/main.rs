mod cli;

use std::net::SocketAddr;

use anyhow::{Context, Result, bail};
use clap::Parser;
use skirt_core::config::{Configs, IDENTITIES_FILE, SERVICES_FILE, ServiceSpec, TUNNELS_FILE};
use skirt_core::session::{Client, Server};
use skirt_core::veilid::Node;
use skirt_core::veilid::dht::create_record;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::filter::LevelFilter;

#[tokio::main]
async fn main() -> Result<()> {
    let cli = cli::Cli::parse();

    // default level is warn across the board
    // -v sets level to info across the board
    // -vv additionally sets skirt's level to debug (rest stays at info)
    let mut filter = EnvFilter::builder()
        .with_default_directive(
            if cli.verbose == 0 {
                LevelFilter::WARN
            } else {
                LevelFilter::INFO
            }
            .into(),
        )
        .from_env_lossy();
    // disabling an annoying harmless warning
    filter = filter.add_directive(
        "web_transport_quinn::session=off"
            .parse()
            .expect("valid directive"),
    );
    if cli.verbose >= 2 {
        filter = filter.add_directive("skirt_core=debug".parse().expect("valid directive"));
    }

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();

    let configs = Configs::from_env(cli.config_dir)?;
    match cli.command {
        cli::Command::Tunnel(args) => tunnel(&configs, args).await,
        cli::Command::Proxy(args) => proxy(args),
        cli::Command::Serve(args) => serve(&configs, args).await,
        cli::Command::Config(args) => config(&configs, args).await,
    }
}

async fn serve(configs: &Configs, args: cli::ServeArgs) -> Result<()> {
    let specs = if let Some(local) = args.local {
        vec![ServiceSpec::ephemeral(local)]
    } else if args.only.is_empty() {
        let services = configured_services(configs, &[])?;
        if services.is_empty() {
            bail!("nothing to run: no saved services");
        }
        services.into_iter().map(ServiceSpec::persistent).collect()
    } else {
        configured_services(configs, &args.only)?
            .into_iter()
            .map(ServiceSpec::persistent)
            .collect()
    };

    let node = Node::new("serve").await?;
    node.attach().await?;
    node.wait_for_network().await?;

    let server = Server::new(node);
    for spec in specs {
        let local = spec.local();
        server.register_service(
            move |conn| async move {
                let stream = tokio::net::TcpStream::connect(local).await?;
                skirt_core::bridge_accept(&conn, stream).await?;
                anyhow::Ok(())
            },
            spec,
        );
    }
    for service in server.start().await? {
        match service.name() {
            Some(name) => println!(
                "serving {name}: {} -> {}",
                service.local(),
                service.address()
            ),
            None => println!("serving {} -> {}", service.local(), service.address()),
        }
    }
    server.wait_for_shutdown().await;
    Ok(())
}

/// loads saved services, optionally filtered to the given names.
fn configured_services(
    configs: &Configs,
    only: &[String],
) -> Result<Vec<skirt_core::config::ServiceConfig>> {
    let services = configs.load_services()?;
    if only.is_empty() {
        return Ok(services);
    }
    for name in only {
        if !services.iter().any(|service| service.name() == name) {
            bail!("no service named '{name}'");
        }
    }
    Ok(services
        .into_iter()
        .filter(|service| only.iter().any(|name| name == service.name()))
        .collect())
}

/// loads saved tunnels, optionally filtered to the given names.
fn configured_tunnels(
    configs: &Configs,
    only: &[String],
) -> Result<Vec<skirt_core::config::TunnelConfig>> {
    let tunnels = configs.load_tunnels()?;
    if only.is_empty() {
        return Ok(tunnels);
    }
    for name in only {
        if !tunnels.iter().any(|tunnel| tunnel.name() == name) {
            bail!("no tunnel named '{name}'");
        }
    }
    Ok(tunnels
        .into_iter()
        .filter(|tunnel| only.iter().any(|name| name == tunnel.name()))
        .collect())
}

async fn tunnel(configs: &Configs, args: cli::TunnelArgs) -> Result<()> {
    let targets: Vec<(Option<String>, skirt_core::keys::Address, SocketAddr)> =
        if let Some(address) = args.address {
            vec![(None, address, args.local)]
        } else {
            let tunnels = configured_tunnels(configs, &args.only)?;
            if tunnels.is_empty() {
                bail!("nothing to open: no saved tunnels");
            }
            tunnels
                .into_iter()
                .map(|tunnel| {
                    (
                        Some(tunnel.name().to_owned()),
                        tunnel.address().clone(),
                        tunnel.local(),
                    )
                })
                .collect()
        };

    let node = Node::new("tunnel").await?;
    node.attach().await?;
    node.wait_for_network().await?;
    let client = Client::new(node);
    let mut tasks = tokio::task::JoinSet::new();
    for (name, address, local) in targets {
        let client = client.clone();
        tasks.spawn(async move {
            (
                name,
                skirt_core::tunnel::tunnel(client, address, local).await,
            )
        });
    }
    // fail fast: the first tunnel error aborts the rest.
    while let Some(joined) = tasks.join_next().await {
        let (name, result) = joined.context("tunnel task panicked")?;
        match name {
            Some(name) => result.with_context(|| format!("tunnel '{name}'"))?,
            None => result?,
        }
    }
    Ok(())
}

fn proxy(_args: cli::ProxyArgs) -> Result<()> {
    bail!("proxy is not implemented yet")
}

async fn config(configs: &Configs, args: cli::ConfigArgs) -> Result<()> {
    match args.command {
        None => {
            println!("config directory: {}", configs.config_dir().display());
            for file in [SERVICES_FILE, TUNNELS_FILE, IDENTITIES_FILE] {
                let exists = configs.config_dir().join(file).exists();
                println!("  {file}: {}", if exists { "found" } else { "missing" });
            }
            println!("cache directory: {}", configs.cache_dir().display());
            Ok(())
        }
        Some(cli::ConfigCommand::Service(command)) => config_service(configs, command).await,
        Some(cli::ConfigCommand::Tunnel(command)) => config_tunnel(configs, command),
    }
}

async fn config_service(configs: &Configs, command: cli::ServiceCommand) -> Result<()> {
    match command {
        cli::ServiceCommand::New { name, local } => {
            if configs
                .load_services()?
                .iter()
                .any(|service| service.name() == name)
            {
                bail!("entry '{name}' already exists");
            }
            let node = Node::new("serve").await?;
            let (address, keypair) = create_record(&node).await?;
            let result = configs.add_service(&name, local, &address, &keypair);
            node.close().await;
            result?;
            println!("created service '{name}': {local} -> {address}");
        }
        cli::ServiceCommand::SetLocal { name, local } => {
            configs.set_service_local(&name, local)?;
            println!("service '{name}' now exposes {local}");
        }
        cli::ServiceCommand::List => {
            let rows = configs
                .load_services()?
                .into_iter()
                .map(|service| {
                    (
                        service.name().to_owned(),
                        service.local().to_string(),
                        service.address().to_string(),
                    )
                })
                .collect::<Vec<_>>();
            print_table(&rows, "no saved services");
        }
        cli::ServiceCommand::Remove {
            name,
            remove_identity,
        } => {
            configs.remove_service(&name, remove_identity)?;
            println!("removed service '{name}'");
        }
    }
    Ok(())
}

fn config_tunnel(configs: &Configs, command: cli::TunnelCommand) -> Result<()> {
    match command {
        cli::TunnelCommand::New {
            name,
            local,
            address,
        } => {
            configs.add_tunnel(&name, local, &address)?;
            println!("created tunnel '{name}': {local} -> {address}");
        }
        cli::TunnelCommand::SetLocal { name, local } => {
            configs.set_tunnel_local(&name, local)?;
            println!("tunnel '{name}' now listens on {local}");
        }
        cli::TunnelCommand::List => {
            let rows = configs
                .load_tunnels()?
                .into_iter()
                .map(|tunnel| {
                    (
                        tunnel.name().to_owned(),
                        tunnel.local().to_string(),
                        tunnel.address().to_string(),
                    )
                })
                .collect::<Vec<_>>();
            print_table(&rows, "no saved tunnels");
        }
        cli::TunnelCommand::Remove { name } => {
            configs.remove_tunnel(&name)?;
            println!("removed tunnel '{name}'");
        }
    }
    Ok(())
}

fn print_table(rows: &[(String, String, String)], empty: &str) {
    if rows.is_empty() {
        println!("{empty}");
        return;
    }
    let name_width = rows.iter().map(|r| r.0.len()).max().unwrap_or(0).max(4);
    let local_width = rows.iter().map(|r| r.1.len()).max().unwrap_or(0).max(5);
    println!(
        "{:<name_width$}  {:<local_width$}  address",
        "name", "local"
    );
    for (name, local, address) in rows {
        println!("{name:<name_width$}  {local:<local_width$}  {address}");
    }
}
