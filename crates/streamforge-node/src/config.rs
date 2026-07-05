//! Command-line configuration for the StreamForge node.

use clap::{Args, Parser, Subcommand};

/// StreamForge: streaming ingestion into partitioned, object-store-backed
/// Parquet segments with a queryable manifest index.
#[derive(Debug, Parser)]
#[command(name = "streamforge-node", version, about)]
pub struct Cli {
    /// Emit logs as structured JSON.
    #[arg(long, env = "STREAMFORGE_LOG_JSON", global = true)]
    pub log_json: bool,

    /// The subcommand to run.
    #[command(subcommand)]
    pub command: Command,
}

/// Top-level subcommands.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Run the HTTP + GraphQL server.
    Serve(ServeArgs),
    /// Run a self-contained ingest/flush/query demo.
    Demo(DemoArgs),
}

/// Arguments for the `serve` subcommand.
#[derive(Debug, Clone, Args)]
pub struct ServeArgs {
    /// Host/interface to bind.
    #[arg(long, env = "STREAMFORGE_HOST", default_value = "127.0.0.1")]
    pub host: String,
    /// TCP port to bind.
    #[arg(long, env = "STREAMFORGE_PORT", default_value_t = 8080)]
    pub port: u16,
    /// Partition span in timestamp units.
    #[arg(long, env = "STREAMFORGE_PARTITION_SPAN", default_value_t = 60_000)]
    pub partition_span: i64,
    /// Rows per segment before an automatic flush.
    #[arg(long, env = "STREAMFORGE_SEGMENT_ROWS", default_value_t = 1_000)]
    pub segment_max_rows: usize,
    /// Event broadcast channel capacity.
    #[arg(long, env = "STREAMFORGE_EVENT_CAPACITY", default_value_t = 1024)]
    pub event_capacity: usize,
    /// Optional local directory backend. If unset, an in-memory store is used.
    #[arg(long, env = "STREAMFORGE_DATA_DIR")]
    pub data_dir: Option<String>,
}

impl Default for ServeArgs {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 8080,
            partition_span: 60_000,
            segment_max_rows: 1_000,
            event_capacity: 1024,
            data_dir: None,
        }
    }
}

/// Arguments for the `demo` subcommand.
#[derive(Debug, Clone, Copy, Args)]
pub struct DemoArgs {
    /// Number of events to synthesize.
    #[arg(long, default_value_t = 5_000)]
    pub events: usize,
    /// Number of distinct device keys.
    #[arg(long, default_value_t = 16)]
    pub devices: usize,
    /// Payload size in bytes.
    #[arg(long, default_value_t = 128)]
    pub payload_bytes: usize,
}

impl Default for DemoArgs {
    fn default() -> Self {
        Self {
            events: 5_000,
            devices: 16,
            payload_bytes: 128,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn cli_verifies() {
        Cli::command().debug_assert();
    }

    #[test]
    fn defaults_are_sane() {
        assert_eq!(ServeArgs::default().port, 8080);
        assert!(DemoArgs::default().events > 0);
    }

    #[test]
    fn parses_serve_overrides() {
        let cli = Cli::try_parse_from(["streamforge-node", "serve", "--port", "9"]).unwrap();
        match cli.command {
            Command::Serve(a) => assert_eq!(a.port, 9),
            Command::Demo(_) => panic!("expected serve"),
        }
    }

    #[test]
    fn parses_demo() {
        let cli = Cli::try_parse_from(["streamforge-node", "demo", "--events", "10"]).unwrap();
        match cli.command {
            Command::Demo(a) => assert_eq!(a.events, 10),
            Command::Serve(_) => panic!("expected demo"),
        }
    }
}
