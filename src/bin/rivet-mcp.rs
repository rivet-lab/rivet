//! `rivet-mcp` — MCP (Model Context Protocol) server for read-only DB introspection.
//!
//! Speaks JSON-RPC 2.0 over stdin/stdout (one object per line). Integrates with
//! Claude Desktop and Claude Code. See the `rivet::mcp` module for the tool list
//! and protocol details.
//!
//! ## Claude Desktop config
//!
//! Add to `~/Library/Application Support/Claude/claude_desktop_config.json`:
//! ```json
//! {
//!   "mcpServers": {
//!     "rivet": {
//!       "command": "rivet-mcp",
//!       "args": ["--config", "/path/to/rivet.yaml"]
//!     }
//!   }
//! }
//! ```
//!
//! ## Claude Code
//!
//! ```bash
//! claude mcp add rivet -- rivet-mcp --config rivet.yaml
//! ```

#![cfg_attr(
    not(test),
    deny(
        clippy::panic,
        clippy::unreachable,
        clippy::indexing_slicing,
        clippy::string_slice
    )
)]
#![cfg_attr(
    not(test),
    deny(
        clippy::case_sensitive_file_extension_comparisons,
        clippy::float_cmp,
        clippy::let_underscore_must_use,
        clippy::unchecked_time_subtraction,
        clippy::unused_result_ok,
        let_underscore_drop
    )
)]
#![deny(
    clippy::disallowed_macros,
    clippy::disallowed_methods,
    clippy::print_stdout,
    clippy::print_stderr,
    clippy::disallowed_types
)]

use clap::Parser;
use rivet::mcp::{Database, Served};
use rivet_env::facade::host_env;

#[derive(Parser)]
#[command(
    name = "rivet-mcp",
    version,
    about = "MCP (Model Context Protocol) server: read-only questions to PostgreSQL, MySQL, SQL Server, Oracle, MongoDB and pgBouncer over JSON-RPC stdio"
)]
struct Args {
    /// Use stdio transport (the only supported transport; flag kept for symmetry with other MCP servers).
    #[arg(long, default_value_t = true)]
    stdio: bool,

    /// Rivet config whose `source:` is the database to ask, of any engine and with the login rivet reads it by. It is asked instead of a URL of the same engine.
    #[arg(long, value_name = "PATH")]
    config: Option<String>,

    /// Postgres connection URL (overrides DATABASE_URL env var).
    #[arg(long, env = host_env::EnvVar::DatabaseUrl.name(), value_name = "URL")]
    pg_url: Option<rivet_core::facade::secret::Secret>,

    /// MySQL connection URL.
    #[arg(long, value_name = "URL")]
    mysql_url: Option<rivet_core::facade::secret::Secret>,
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let config = args
        .config
        .as_deref()
        .map(Database::of_config)
        .transpose()?;
    let urls = [args.pg_url, args.mysql_url];
    let urls = urls.iter().flatten().map(Database::at);
    let mut databases = Vec::new();
    for database in config.map(Ok).into_iter().chain(urls) {
        let database = database?;
        if databases
            .iter()
            .all(|d: &Database| !d.is_of_engine_of(&database))
        {
            databases.push(database);
        }
    }
    rivet::mcp::run_stdio(&Served {
        databases,
        config: args.config,
        ..Served::default()
    })
}

#[cfg(test)]
mod tests {
    use crate::Args;
    use rivet_env::facade::host_env;

    /// Every variable a clap argument reads is an `EnvVar`, so the documented table lists it.
    #[test]
    fn every_clap_env_is_an_env_var() {
        use clap::CommandFactory;
        let names: Vec<&str> = host_env::EnvVar::ALL.iter().map(|v| v.name()).collect();
        let found: Vec<String> = Args::command()
            .get_arguments()
            .filter_map(|a| a.get_env())
            .map(|e| e.to_string_lossy().into_owned())
            .collect();
        assert!(
            !found.is_empty() && found.iter().all(|n| names.contains(&n.as_str())),
            "{found:?}"
        );
    }
}
