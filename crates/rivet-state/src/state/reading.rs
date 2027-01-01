//! The state for a command that only looks: it is never upgraded, so the release that wrote it goes on working.

use rusqlite::Connection;

use crate::config::dial::postgres::POSTGRES;
use crate::error::{Result, codes};
use crate::state::migrations::{
    climb_pg, migrate, migrate_pg, needs_copy, pg_state_table_names, pg_version, recorded_version,
};
use crate::state::pg_detail;

/// The SQLite state `conn` as a reader asks it: itself, or a copy in memory brought to this schema where an older release wrote it.
pub(super) fn sqlite(conn: Connection) -> Result<Connection> {
    let older = recorded_version(&conn).is_ok_and(needs_copy);
    if !older || seeded!("reader-upgrades-the-state", true, false) {
        migrate(&conn)?;
        return Ok(conn);
    }
    let copy = || -> rusqlite::Result<Connection> {
        let mut memory = Connection::open_in_memory()?;
        rusqlite::backup::Backup::new(&conn, &mut memory)?.run_to_completion(
            i32::MAX,
            std::time::Duration::ZERO,
            None,
        )?;
        Ok(memory)
    };
    let memory = copy().map_err(|e| {
        crate::error::coded_driver(
            codes::STATE_BACKEND_FAILED,
            &crate::error::NO_DRIVER,
            "state: could not read the state of an older release into memory",
            e,
        )
    })?;
    migrate(&memory)?;
    Ok(memory)
}

/// The PostgreSQL state of `client` as a reader asks it: itself, or temporary tables of this session brought to this schema where an older release wrote it.
pub(super) fn postgres(client: &mut postgres::Client) -> Result<()> {
    let old = pg_version(client);
    if !needs_copy(old) || seeded!("reader-upgrades-the-state", true, false) {
        return migrate_pg(client);
    }
    let failed = |e: &postgres::Error| {
        crate::error::coded_from(
            codes::STATE_BACKEND_FAILED,
            &POSTGRES,
            format!(
                "state(pg): could not copy the v{old} state of an older release into temporary \
                 tables to read it ({}). Nothing was upgraded. Give the state role TEMPORARY on \
                 the database, or let `rivet run` of this release upgrade the state first.",
                pg_detail(e)
            ),
            e,
        )
    };
    let mut tx = client
        .build_transaction()
        .isolation_level(postgres::IsolationLevel::RepeatableRead)
        .start()
        .map_err(|e| failed(&e))?;
    let copy = pg_copy(&mut tx, failed)?;
    tx.batch_execute(&copy).map_err(|e| failed(&e))?;
    climb_pg(&mut tx, old)?;
    tx.commit().map_err(|e| failed(&e))
}

/// The statements that copy every state table into the session's temporary schema and resolve names there first; the leases are not copied.
fn pg_copy(
    tx: &mut postgres::Transaction<'_>,
    failed: impl Fn(&postgres::Error) -> anyhow::Error,
) -> Result<String> {
    let rows = tx
        .query(
            "SELECT quote_ident(schemaname), quote_ident(tablename) FROM pg_tables \
             WHERE schemaname = current_schema() AND tablename::text = ANY($1::text[]) ORDER BY 2",
            &[&pg_state_table_names()],
        )
        .map_err(|e| failed(&e))?;
    let mut sql = String::new();
    for row in &rows {
        let (home, table): (String, String) = (row.get(0), row.get(1));
        sql.push_str(&format!(
            "CREATE TEMP TABLE {table} (LIKE {home}.{table} INCLUDING ALL); "
        ));
        if table != "state_lease" {
            sql.push_str(&format!(
                "INSERT INTO pg_temp.{table} SELECT * FROM {home}.{table}; "
            ));
        }
    }
    sql.push_str("SET search_path TO pg_temp;");
    Ok(sql)
}

#[cfg(test)]
mod tests {
    use crate::state::migrations::{MIGRATIONS, PG_MIGRATIONS, recorded_version};
    use crate::state::{RunScope, StateStore, connect_pg, reading};
    use rusqlite::Connection;

    const RUN: &str = "INSERT INTO run_status (run_id, export_name, prefix, status, started_at) \
                       VALUES ('r', 'e', 'file:///out', 'success', '2026-01-01T00:00:00Z')";

    /// The versions of the ladder whose states hold `run_status` and are older than this release.
    fn older() -> impl Iterator<Item = i64> {
        let holds = |sql: &str| sql.contains("CREATE TABLE IF NOT EXISTS run_status");
        let first = MIGRATIONS.iter().find(|(_, sql)| holds(sql));
        let first = first.map(|(ver, _)| *ver).unwrap();
        let last = MIGRATIONS.last().unwrap().0;
        MIGRATIONS
            .iter()
            .map(|(ver, _)| *ver)
            .filter(move |ver| (first..last).contains(ver))
    }

    /// A reader of a SQLite state any older release wrote gets its rows, and the file stays as that release left it, with no copy beside it.
    #[test]
    fn a_reader_leaves_the_state_file_of_an_older_release_as_it_is() {
        for old in older() {
            let dir = tempfile::tempdir().unwrap();
            let db = dir.path().join(".rivet_state.db");
            let written = Connection::open(&db).unwrap();
            written
                .execute_batch("CREATE TABLE schema_version (version INTEGER NOT NULL);")
                .unwrap();
            for (ver, sql) in MIGRATIONS.iter().filter(|(ver, _)| *ver <= old) {
                let step = format!("{sql}\nINSERT INTO schema_version (version) VALUES ({ver});");
                written.execute_batch(&step).unwrap();
            }
            written.execute_batch(RUN).unwrap();
            let config = dir.path().join("c.yaml");
            let state = StateStore::open_if_present(config.to_str().unwrap())
                .unwrap()
                .unwrap();
            let runs = state
                .db
                .query("SELECT run_id FROM run_status", &[], |r| r.text(0));
            assert_eq!(runs.unwrap(), ["r"], "v{old}");
            let scope = RunScope::new("e", "s");
            assert!(
                state
                    .history(scope)
                    .promise()
                    .unwrap()
                    .due()
                    .stands
                    .is_empty()
            );
            assert_eq!(recorded_version(&written).unwrap(), old);
            let files = std::fs::read_dir(dir.path()).unwrap().flatten();
            let names = files.map(|f| f.file_name().into_string().unwrap());
            assert_eq!(names.filter(|n| n.ends_with(".bak")).count(), 0, "v{old}");
        }
    }

    /// A reader of a PostgreSQL state any older release wrote gets its rows in tables of its own session, and the schema of that release stays as it is.
    #[test]
    fn a_reader_leaves_the_server_state_of_an_older_release_as_it_is() {
        let url = match crate::state::migrations::live_pg_state_url() {
            Ok(url) => url,
            Err(why) => return crate::skip_log::skip_live(why),
        };
        let reset = "DROP SCHEMA IF EXISTS rivet_reader_test CASCADE;";
        for old in older() {
            let mut client = connect_pg(&url).unwrap();
            client
                .batch_execute(&format!(
                    "{reset} CREATE SCHEMA rivet_reader_test; \
                     SET search_path TO rivet_reader_test; \
                     CREATE TABLE rivet_schema_version (version BIGINT NOT NULL);"
                ))
                .unwrap();
            for (ver, sql) in PG_MIGRATIONS.iter().filter(|(ver, _)| *ver <= old) {
                let step =
                    format!("{sql} INSERT INTO rivet_schema_version (version) VALUES ({ver});");
                client.batch_execute(&step).unwrap();
            }
            client.batch_execute(RUN).unwrap();
            let home = "SELECT table_name || '.' || column_name || ' ' || data_type \
                        FROM information_schema.columns \
                        WHERE table_schema = 'rivet_reader_test' ORDER BY 1";
            let shape = |client: &mut postgres::Client| -> Vec<String> {
                let rows = client.query(home, &[]).unwrap();
                rows.iter().map(|r| r.get(0)).collect()
            };
            let before = shape(&mut client);
            reading::postgres(&mut client).unwrap_or_else(|e| panic!("v{old}: {e:#}"));
            let here = client
                .query("SELECT run_id, source FROM run_status", &[])
                .unwrap();
            assert_eq!(here.len(), 1, "v{old}");
            assert_eq!(shape(&mut client), before, "v{old}");
            let backup = "SELECT 1 FROM pg_namespace WHERE nspname LIKE 'rivet_state_backup%' \
                          AND nspname LIKE '%' || (SELECT oid FROM pg_namespace \
                          WHERE nspname = 'rivet_reader_test')";
            assert!(client.query(backup, &[]).unwrap().is_empty(), "v{old}");
            client.batch_execute(reset).unwrap();
        }
    }
}
