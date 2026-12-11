mod cli;

use anyhow::{Context, Result, bail};
use clap::Parser;
use skirt_core::session::{Client, Server};
use skirt_core::veilid::keys::Address;
use skirt_node::Node;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::filter::LevelFilter;

#[tokio::main]
async fn main() -> Result<()> {
    let filter = EnvFilter::builder()
        .with_default_directive(LevelFilter::INFO.into())
        .from_env_lossy();

    tracing_subscriber::fmt().with_env_filter(filter).init();

    match cli::Cli::parse().command {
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
    let address = server.create_service().await?;
    println!("{address}");

    server
        .serve(move |stream| async move {
            let local = tokio::net::TcpStream::connect(target).await?;
            skirt_core::pipe::copy(local, &stream).await
        })
        .await?;
    Ok(())
}

async fn tunnel(args: cli::TunnelArgs) -> Result<()> {
    let address: Address = args.record.parse().context("invalid record key")?;
    let node = Node::new("tunnel").await?;
    node.attach().await?;
    node.wait_for_network().await?;
    let client = Client::new(node);
    skirt_core::pipe::tunnel::tunnel(client, address, args.listen)
        .await
        .map_err(Into::into)
}

fn proxy(_args: cli::ProxyArgs) -> Result<()> {
    bail!("proxy is not implemented yet")
}

fn service(_args: cli::ServiceArgs) -> Result<()> {
    bail!("service is not implemented yet")
}
