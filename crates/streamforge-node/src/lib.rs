//! # streamforge-node
//!
//! The composition root and binary entrypoint for StreamForge.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod config;
pub mod demo;
pub mod startup;
pub mod telemetry;

use config::{Cli, Command};

/// Dispatches a parsed [`Cli`] to the appropriate subcommand.
///
/// # Errors
/// Returns an error if the server or demo fails.
pub async fn run(cli: Cli) -> anyhow::Result<()> {
    telemetry::init_tracing(cli.log_json);
    match cli.command {
        Command::Serve(args) => {
            let metrics = telemetry::install_recorder();
            let ctx = startup::build_context(&args)?;
            let app = startup::build_app(ctx, metrics);
            startup::run_server(&args, app).await
        }
        Command::Demo(args) => demo::run(args).await,
    }
}
