mod cli;

use anyhow::{Context, Result, bail};
use clap::Parser;
use skirt_core::config::ServiceSpec;
use skirt_core::keys::Address;
use skirt_core::session::{Client, Server};
use skirt_core::veilid::Node;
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

    tracing_subscriber::fmt().with_env_filter(filter).init();

    match cli.command {
        cli::Command::Tunnel(args) => tunnel(args).await,
        cli::Command::Proxy(args) => proxy(args),
        cli::Command::Serve(args) => serve(args).await,
        cli::Command::Service(args) => service(args),
    }
}

async fn serve(args: cli::ServeArgs) -> Result<()> {
    let [target] = args.target.as_slice() else {
        bail!("serve needs exactly one --target for now");
    };
    let target = *target;

    let node = Node::new("serve").await?;
    node.attach().await?;
    node.wait_for_network().await?;

    let server = Server::new(node);
    server.register_service(
        move |conn| async move {
            let local = tokio::net::TcpStream::connect(target).await?;
            skirt_core::bridge_accept(&conn, local).await?;
            anyhow::Ok(())
        },
        ServiceSpec::ephemeral(target),
    );
    for service in server.start().await? {
        println!(
            "serving {} {} -> {}",
            service.name().unwrap_or("ephemeral"),
            service.local(),
            service.address()
        );
    }
    server.wait_for_shutdown().await;
    Ok(())
}

async fn tunnel(args: cli::TunnelArgs) -> Result<()> {
    let address: Address = args.record.parse().context("invalid record key")?;
    let node = Node::new("tunnel").await?;
    node.attach().await?;
    node.wait_for_network().await?;
    let client = Client::new(node);
    skirt_core::tunnel::tunnel(client, address, args.listen)
        .await
        .map_err(Into::into)
}

fn proxy(_args: cli::ProxyArgs) -> Result<()> {
    bail!("proxy is not implemented yet")
}

fn service(_args: cli::ServiceArgs) -> Result<()> {
    bail!("service is not implemented yet")
}
