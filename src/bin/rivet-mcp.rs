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
//!       "args": ["--stdio"],
//!       "env": { "DATABASE_URL": "postgresql://user:pass@localhost/db" }
//!     }
//!   }
//! }
//! ```
//!
//! ## Claude Code
//!
//! ```bash
//! claude mcp add rivet -- rivet-mcp --stdio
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
use rivet_env::facade::host_env;

#[derive(Parser)]
#[command(
    name = "rivet-mcp",
    version,
    about = "MCP (Model Context Protocol) server: read-only PG/MySQL/pgBouncer diagnostics over JSON-RPC stdio"
)]
struct Args {
    /// Use stdio transport (the only supported transport; flag kept for symmetry with other MCP servers).
    #[arg(long, default_value_t = true)]
    stdio: bool,

    /// Postgres connection URL (overrides DATABASE_URL env var).
    #[arg(long, env = host_env::EnvVar::DatabaseUrl.name(), value_name = "URL")]
    pg_url: Option<rivet_core::facade::secret::Secret>,

    /// MySQL connection URL.
    #[arg(long, value_name = "URL")]
    mysql_url: Option<rivet_core::facade::secret::Secret>,
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    rivet::mcp::run_stdio(
        args.pg_url
            .as_ref()
            .map(rivet_core::facade::secret::Secret::expose),
        args.mysql_url
            .as_ref()
            .map(rivet_core::facade::secret::Secret::expose),
    )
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
