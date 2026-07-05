//! Binary entrypoint for the StreamForge node.

use clap::Parser;
use streamforge_node::{config::Cli, run};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = dotenvy::dotenv();
    let cli = Cli::parse();
    run(cli).await
}
