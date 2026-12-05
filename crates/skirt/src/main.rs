mod cli;

use anyhow::{bail, Result};
use clap::Parser;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::filter::LevelFilter;

fn main() -> Result<()> {
    let filter = EnvFilter::builder()
        .with_default_directive(LevelFilter::INFO.into())
        .from_env_lossy();

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .init();

    match cli::Cli::parse().command {
        cli::Command::Tunnel(args) => tunnel(args),
        cli::Command::Proxy(args) => proxy(args),
        cli::Command::Serve(args) => serve(args),
        cli::Command::Service(args) => service(args),
    }
}

fn tunnel(args: cli::TunnelArgs) -> Result<()> {
    bail!("tunnel is not implemented yet: {args:?}")
}

fn proxy(args: cli::ProxyArgs) -> Result<()> {
    bail!("proxy is not implemented yet: {args:?}")
}

fn serve(args: cli::ServeArgs) -> Result<()> {
    bail!("serve is not implemented yet: {args:?}")
}

fn service(args: cli::ServiceArgs) -> Result<()> {
    bail!("service is not implemented yet: {args:?}")
}
