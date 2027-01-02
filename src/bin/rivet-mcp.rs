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
    rivet::mcp::run_stdio(&served(Args::parse())?)
}

/// What `args` name: one database per engine, the one of the config first, and the config itself.
fn served(args: Args) -> anyhow::Result<Served> {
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
    Ok(Served {
        databases,
        config: args.config,
        ..Served::default()
    })
}

#[cfg(test)]
mod tests {
    use crate::{Args, served};
    use clap::Parser;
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

    /// The database of the config comes first and takes the place of a URL of its engine.
    #[test]
    fn the_config_is_served_with_its_database_before_the_urls() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rivet.yaml").display().to_string();
        let out = dir.path().display();
        let text = format!(
            "source: {{ type: mysql, url: \"mysql://u@127.0.0.1:1/x\" }}\nexports:\n  \
             - {{ name: a, query: \"select 1\", format: csv, destination: {{ type: local, path: \"{out}\" }} }}\n"
        );
        std::fs::write(&path, text).unwrap();
        let pg = ["--pg-url", "postgresql://u@127.0.0.1:1/x"];
        let mysql = ["--mysql-url", "mysql://u@127.0.0.1:2/y"];
        let of = |args: &[&str]| {
            let args = ["rivet-mcp"].iter().chain(args);
            served(Args::try_parse_from(args).unwrap()).unwrap()
        };
        let urls = of(&[pg, mysql].concat());
        assert_eq!((urls.databases.len(), &urls.config), (2, &None));
        let all = of(&[pg, mysql, ["--config", &path]].concat());
        assert_eq!((all.databases.len(), &all.config), (2, &Some(path)));
        assert!(all.databases[0].is_of_engine_of(&urls.databases[1]));
    }
}
