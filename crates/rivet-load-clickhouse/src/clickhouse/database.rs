//! Whether the server holds the load's database, and the refusal when it does not.

use crate::clickhouse::server::{Server, ServerRefusal};
use crate::clickhouse::warehouse::{ClickHouse, literal};
use crate::load::target::Warehouse;
use anyhow::Result;

/// `UNKNOWN_DATABASE` in `X-ClickHouse-Exception-Code`.
const UNKNOWN_DATABASE: u32 = 81;

/// `ACCESS_DENIED` in `X-ClickHouse-Exception-Code`.
const ACCESS_DENIED: u32 = 497;

/// What a ClickHouse server shows of the loader's database to its user; a refusal holds the code a load's statement gets for the same answer.
pub enum DatabaseState {
    Held,
    Missing(crate::error::Code),
    Denied(crate::error::Code),
}

/// What `server` says of `database` to its user, from the typed exception code of read-only statements.
pub(super) fn state_of(server: &Server, database: &str) -> Result<DatabaseState> {
    let held = server.number(&format!(
        "SELECT count() FROM system.databases WHERE name = {}",
        literal(database)
    ))?;
    if held > 0 {
        return Ok(DatabaseState::Held);
    }
    let db = ClickHouse.quote_ident(database);
    let refused = |r: ServerRefusal| match r.exception {
        Some(UNKNOWN_DATABASE) => Ok(DatabaseState::Missing(crate::load::warehouse_http_code(
            r.status,
        ))),
        Some(ACCESS_DENIED) => {
            let code = crate::load::warehouse_http_code(r.status);
            Ok(seeded!(
                "check-reads-denied-as-missing",
                DatabaseState::Missing(code),
                DatabaseState::Denied(code)
            ))
        }
        _ => Err(r.error),
    };
    match server.ask_once(&format!("SHOW TABLES FROM {db}"))? {
        Err(r) => refused(r),
        Ok(_) => match server.ask_once(&format!("EXISTS DATABASE {db}"))? {
            Err(r) => refused(r),
            Ok(_) => Ok(DatabaseState::Held),
        },
    }
}

/// The refusal of a ClickHouse `database` the server does not hold, or holds and hides from the user.
pub fn refused_clickhouse_database(
    state: DatabaseState,
    database: &str,
    user: &str,
) -> Option<crate::load::Missing> {
    match state {
        DatabaseState::Held => None,
        DatabaseState::Missing(code) => Some(crate::load::Missing {
            code,
            text: format!(
                "ClickHouse database `{database}` does not exist, so `rivet load` would fail its \
                 first statement with `UNKNOWN_DATABASE`; rivet does not create databases. Create \
                 it (`CREATE DATABASE {database}`) and grant user `{user}` the privileges the load \
                 needs, then re-run `rivet check`"
            ),
        }),
        DatabaseState::Denied(code) => Some(crate::load::Missing {
            code,
            text: format!(
                "ClickHouse database `{database}` exists but user `{user}` holds no grant on it \
                 (the server answers `ACCESS_DENIED`), so `rivet load` would fail its first \
                 statement with the same refusal; the database is not missing and `CREATE \
                 DATABASE` is not the remedy. Grant the user the privileges the load needs \
                 (`GRANT SELECT, INSERT, ALTER ADD COLUMN, CREATE TABLE, DROP TABLE, CREATE VIEW, \
                 DROP VIEW ON {database}.* TO {user}`), then re-run `rivet check`"
            ),
        }),
    }
}
