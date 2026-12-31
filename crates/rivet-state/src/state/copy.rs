//! `rivet state copy`: a config's SQLite state into an empty PostgreSQL state, every table, in one transaction, each table's row count checked before the commit.

use crate::config::dial::postgres::POSTGRES;
use crate::error::codes;
use crate::state::copied::{Marked, refuse_beside_a_live_run};
use crate::state::migrations;
use crate::state::pg_session::PgSession;
use anyhow::OrCode as _;
use std::path::Path;

use rusqlite::types::ValueRef;

use crate::error::Result;

/// Tables a copy never carries: each backend's own schema version, and leases of live processes.
const NOT_COPIED: &[&str] = &["schema_version", "rivet_schema_version", "state_lease"];

/// Rows per `INSERT` statement.
const BATCH: usize = 200;

/// What one copy carried: each table and its rows, in copy order.
#[derive(Debug, Default)]
pub struct CopyReport {
    pub tables: Vec<(String, u64)>,
    /// The mark left beside the SQLite file, when one could be written.
    pub mark: Option<std::path::PathBuf>,
}

/// The SQLite file `config` keeps its state in and the PostgreSQL state to copy it into.
pub fn endpoints(
    config: &str,
    to: Option<crate::secret::Secret>,
) -> Result<(std::path::PathBuf, crate::secret::Secret)> {
    endpoints_in(config, to, crate::state::state_url_var())
}

/// [`endpoints`] over the value of `RIVET_STATE_URL`.
fn endpoints_in(
    config: &str,
    to: Option<crate::secret::Secret>,
    env: Option<crate::secret::Secret>,
) -> Result<(std::path::PathBuf, crate::secret::Secret)> {
    let target = match to {
        Some(url) => url,
        None => match env.as_ref() {
            Some(url) if crate::state::postgres_state_url(url.expose())?.is_some() => url.clone(),
            _ => crate::rivet_bail!(
                crate::error::codes::STATE_COPY_TARGET_MISSING,
                "`rivet state copy` needs the PostgreSQL state to copy into: pass \
                 `--to postgresql://…`, or set RIVET_STATE_URL to it"
            ),
        },
    };
    if crate::state::postgres_state_url(target.expose())?.is_none() {
        crate::rivet_bail!(
            crate::error::codes::STATE_COPY_TARGET_MISSING,
            "`--to` names a SQLite state; `rivet state copy` copies into a PostgreSQL state \
             (`postgresql://…`)"
        );
    }
    let source = env
        .as_ref()
        .and_then(|url| crate::state::sqlite_state_path(url.expose(), config))
        .unwrap_or_else(|| crate::state::config_dir_of(config).join(crate::state::STATE_DB_NAME));
    Ok((source, target))
}

/// What the operator does after a copy: the state to name from now on, the way back, the checkpoint files.
pub fn done_note(
    source: &Path,
    target: &crate::secret::Secret,
    report: &CopyReport,
    checkpoints: &[std::path::PathBuf],
) -> String {
    let rows: u64 = report.tables.iter().map(|(_, n)| n).sum();
    let shown = seeded!(
        "state-url-query-password-unmasked",
        crate::redact::redact_url_passwords(target.expose()),
        crate::redact::redact_secrets(target.expose())
    );
    let mut note =
        format!(
        "copied {} table(s), {rows} row(s), from `{}` to the PostgreSQL state {}.\n\
         Run every command of this config with RIVET_STATE_URL={} from now on. The SQLite file \
         is unchanged: it is the way back, and it no longer follows the runs.{}",
        report.tables.len(),
        std::fs::canonicalize(source)
            .unwrap_or_else(|_| source.to_path_buf())
            .display(),
        shown,
        shown,
        report.mark.as_ref().map_or_else(String::new, |mark| format!(
            " While `{}` stands beside it, a command that would use the file is refused; to go \
             back to the file, unset RIVET_STATE_URL and delete that mark.",
            mark.display()
        )),
    );
    if !checkpoints.is_empty() {
        note.push_str(
            "\nA CDC checkpoint is a file, not a state row: it stays where the config names it, \
             and the next run reads it there:",
        );
        for c in checkpoints {
            note.push_str(&format!("\n  {}", c.display()));
        }
    }
    note
}

/// Copy the SQLite state at `source` into the PostgreSQL state at `target_url`, which must hold no rows.
pub fn copy_sqlite_to_postgres(source: &Path, target_url: &str) -> Result<CopyReport> {
    if crate::state::state_file_rows(source)? == 0 {
        crate::rivet_bail!(
            crate::error::codes::STATE_COPY_SOURCE_EMPTY,
            "`{}` holds no state to copy (no cursor and no run): name the config whose \
             `.rivet_state.db` holds it, or its `RIVET_STATE_URL=sqlite:<path>`",
            source.display()
        );
    }
    refuse_beside_a_live_run(source)?;
    let named = crate::redact::redact_secrets(target_url);
    let marked = match Marked::write(source, &named) {
        Ok(marked) => Some(marked),
        Err(e) => {
            log::warn!(target: "rivet::state",
                "state copy: no mark can be left beside the file ({e:#}): a command without \
                 RIVET_STATE_URL would go on from it"
            );
            None
        }
    };
    refuse_beside_a_live_run(source)?;
    let from = in_memory_copy(source)?;
    migrations::migrate(&from)?;
    drop(crate::state::StateStore::open_at_ref(
        &crate::state::StateRef::Postgres(target_url.into()),
    )?);
    let session = PgSession::open(target_url)?;
    let mut report = session.ask(true, move |client| copy_into(client, &from, &named))??;
    report.mark = marked.map(Marked::keep);
    Ok(report)
}

/// Copy every table of `from` in one transaction of `client`, the state `named`.
fn copy_into(
    client: &mut postgres::Client,
    from: &rusqlite::Connection,
    named: &str,
) -> Result<CopyReport> {
    let mut tx = client.transaction().map_err(|e| pg_failed("begin", &e))?;
    let tables = sqlite_tables(from)?;
    refuse_a_target_with_rows(&mut tx, named)?;
    let mut report = CopyReport::default();
    for table in &tables {
        let rows = copy_table(from, &mut tx, table)?;
        report.tables.push((table.clone(), rows));
    }
    tx.commit().map_err(|e| pg_failed("commit", &e))?;
    Ok(report)
}

/// The SQLite state at `source`, its `-wal` included, copied into memory; the file is opened read-only.
fn in_memory_copy(source: &Path) -> Result<rusqlite::Connection> {
    let read_failed = |e: rusqlite::Error| {
        crate::error::coded(
            crate::error::codes::STATE_BACKEND_FAILED,
            format!("state copy: reading `{}`: {e}", source.display()),
        )
    };
    let mem = rusqlite::Connection::open_in_memory_with_flags(
        rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE
            | rusqlite::OpenFlags::SQLITE_OPEN_CREATE
            | rusqlite::OpenFlags::SQLITE_OPEN_URI,
    )
    .or_code(&codes::STATE_BACKEND_FAILED)?;
    mem.execute("ATTACH DATABASE ?1 AS src", [read_only_uri(source)])
        .map_err(read_failed)?;
    mem.execute_batch("BEGIN").map_err(read_failed)?;
    let objects: Vec<(String, String, String)> = {
        let mut stmt = mem
            .prepare(
                "SELECT type, name, sql FROM src.sqlite_master WHERE sql IS NOT NULL \
                 AND name NOT LIKE 'sqlite_%' ORDER BY type = 'table' DESC, rowid",
            )
            .map_err(read_failed)?;
        stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .map_err(read_failed)?
            .collect::<std::result::Result<_, _>>()
            .map_err(read_failed)?
    };
    for (kind, name, sql) in &objects {
        mem.execute_batch(sql).map_err(read_failed)?;
        if kind == "table" {
            mem.execute_batch(&format!(
                "INSERT INTO main.\"{name}\" SELECT * FROM src.\"{name}\""
            ))
            .map_err(read_failed)?;
        }
    }
    mem.execute_batch("COMMIT; DETACH DATABASE src")
        .map_err(read_failed)?;
    if seeded!(
        "state-copy-reads-the-path-as-a-uri",
        false,
        !crate::state::state_rows(&mem).is_ok_and(|n| n > 0)
    ) {
        crate::rivet_bail!(
            crate::error::codes::STATE_COPY_SOURCE_EMPTY,
            "`{}` was opened for the copy and holds no cursor and no run: nothing was copied. \
             Name the config whose `.rivet_state.db` holds the state, or its \
             `RIVET_STATE_URL=sqlite:<path>`",
            source.display()
        );
    }
    Ok(mem)
}

/// The SQLite URI that opens exactly the file at `path` read-only: every byte is percent-encoded.
fn read_only_uri(path: &Path) -> String {
    let mut uri = String::from("file:");
    for b in path.as_os_str().as_encoded_bytes() {
        if seeded!("state-copy-reads-the-path-as-a-uri", true, false) {
            uri.push(char::from(*b));
        } else {
            uri.push_str(&format!("%{b:02X}"));
        }
    }
    uri.push_str("?mode=ro");
    uri
}

/// The state tables of a SQLite state, in name order.
fn sqlite_tables(conn: &rusqlite::Connection) -> Result<Vec<String>> {
    let mut stmt = conn
        .prepare(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' \
         ORDER BY name",
        )
        .or_code(&codes::STATE_BACKEND_FAILED)?;
    let names = stmt
        .query_map([], |r| r.get::<_, String>(0))
        .or_code(&codes::STATE_BACKEND_FAILED)?
        .collect::<std::result::Result<Vec<_>, _>>()
        .or_code(&codes::STATE_BACKEND_FAILED)?;
    Ok(names
        .into_iter()
        .filter(|n| !NOT_COPIED.contains(&n.as_str()))
        .collect())
}

/// Refuse a target that holds any state row: a copy into it would mix two states.
fn refuse_a_target_with_rows(tx: &mut postgres::Transaction<'_>, named: &str) -> Result<()> {
    let tables: Vec<String> = tx
        .query(
            "SELECT table_name::text FROM information_schema.tables \
             WHERE table_schema = current_schema() AND table_type = 'BASE TABLE' \
             ORDER BY table_name",
            &[],
        )
        .map_err(|e| pg_failed("list the target's tables", &e))?
        .iter()
        .map(|r| r.get::<_, String>(0))
        .filter(|t| !NOT_COPIED.contains(&t.as_str()))
        .collect();
    let mut held = Vec::new();
    for t in tables {
        let has: bool = tx
            .query_one(&format!("SELECT EXISTS (SELECT 1 FROM \"{t}\")"), &[])
            .map_err(|e| pg_failed(&format!("read `{t}`"), &e))?
            .get(0);
        if has {
            held.push(t);
        }
    }
    if held.is_empty() {
        return Ok(());
    }
    crate::rivet_bail!(
        crate::error::codes::STATE_COPY_TARGET_NOT_EMPTY,
        "the PostgreSQL state {} already holds state rows (in {}): a copy into it would mix two \
         states, and the runs of one would continue from the other's progress. Nothing was \
         copied. Copy into a database (or schema) of its own",
        named,
        held.join(", ")
    )
}

/// One column of a target table: its name and the type its values are cast to.
struct Column {
    name: String,
    cast: String,
}

/// Copy every row of `table`, checking the target's count; the rows copied.
fn copy_table(
    from: &rusqlite::Connection,
    tx: &mut postgres::Transaction<'_>,
    table: &str,
) -> Result<u64> {
    let source_rows: i64 = from
        .query_row(&format!("SELECT COUNT(*) FROM \"{table}\""), [], |r| {
            r.get(0)
        })
        .or_code(&codes::STATE_BACKEND_FAILED)?;
    let target = target_columns(tx, table)?;
    let source = sqlite_columns(from, table)?;
    if target.is_empty() {
        if source_rows == 0 {
            return Ok(0);
        }
        return Err(no_place(table, "the table"));
    }
    let mut columns = Vec::new();
    for name in &source {
        match target.iter().find(|c| &c.name == name) {
            Some(c) => columns.push(c),
            None => {
                let filled: i64 = from
                    .query_row(
                        &format!("SELECT COUNT(*) FROM \"{table}\" WHERE \"{name}\" IS NOT NULL"),
                        [],
                        |r| r.get(0),
                    )
                    .or_code(&codes::STATE_BACKEND_FAILED)?;
                if filled > 0 {
                    return Err(no_place(table, &format!("column `{name}`")));
                }
            }
        }
    }
    let list = columns
        .iter()
        .map(|c| format!("\"{}\"", c.name))
        .collect::<Vec<_>>()
        .join(", ");
    let mut stmt = from
        .prepare(&format!("SELECT {list} FROM \"{table}\""))
        .or_code(&codes::STATE_BACKEND_FAILED)?;
    let mut rows = stmt.query([]).or_code(&codes::STATE_BACKEND_FAILED)?;
    let mut batch: Vec<Option<String>> = Vec::new();
    let mut copied = 0u64;
    while let Some(row) = rows.next().or_code(&codes::STATE_BACKEND_FAILED)? {
        for (i, c) in columns.iter().enumerate() {
            batch.push(text_of(
                row.get_ref(i).or_code(&codes::STATE_BACKEND_FAILED)?,
                &c.cast,
                table,
                &c.name,
            )?);
        }
        if batch.len() == BATCH * columns.len() {
            copied += insert(tx, table, &list, &columns, &batch)?;
            batch.clear();
        }
    }
    if !batch.is_empty() {
        copied += insert(tx, table, &list, &columns, &batch)?;
    }
    let landed: i64 = tx
        .query_one(&format!("SELECT COUNT(*) FROM \"{table}\""), &[])
        .map_err(|e| pg_failed(&format!("count `{table}`"), &e))?
        .get(0);
    if landed != source_rows {
        crate::rivet_bail!(
            crate::error::codes::STATE_COPY_COUNT_MISMATCH,
            "state copy: `{table}` holds {source_rows} row(s) in the SQLite state and {landed} in \
             the PostgreSQL state after the copy; nothing was committed"
        );
    }
    resume_sequences(tx, table, &columns)?;
    Ok(copied)
}

/// Why a SQLite table's rows have no place in this release's PostgreSQL state.
fn no_place(table: &str, what: &str) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::INTERNAL_RUN_INVARIANT,
        format!(
            "state copy: {what} of `{table}` holds rows in the SQLite state and does not exist in \
             this release's PostgreSQL state — a bug; nothing was committed"
        ),
    )
}

/// The columns of `table` in the target, with the type each value is cast to.
fn target_columns(tx: &mut postgres::Transaction<'_>, table: &str) -> Result<Vec<Column>> {
    Ok(tx
        .query(
            "SELECT a.attname::text, format_type(a.atttypid, a.atttypmod) FROM pg_attribute a \
             WHERE a.attrelid = to_regclass($1) AND a.attnum > 0 AND NOT a.attisdropped \
             ORDER BY a.attnum",
            &[&format!("\"{table}\"")],
        )
        .map_err(|e| pg_failed(&format!("read the columns of `{table}`"), &e))?
        .iter()
        .map(|r| Column {
            name: r.get(0),
            cast: r.get(1),
        })
        .collect())
}

/// The columns of a SQLite table, in their order.
fn sqlite_columns(conn: &rusqlite::Connection, table: &str) -> Result<Vec<String>> {
    let mut stmt = conn
        .prepare(&format!("SELECT name FROM pragma_table_info('{table}')"))
        .or_code(&codes::STATE_BACKEND_FAILED)?;
    let names = stmt
        .query_map([], |r| r.get::<_, String>(0))
        .or_code(&codes::STATE_BACKEND_FAILED)?
        .collect::<std::result::Result<Vec<_>, _>>()
        .or_code(&codes::STATE_BACKEND_FAILED)?;
    Ok(names)
}

/// A SQLite value as the text PostgreSQL casts to `cast`.
fn text_of(v: ValueRef<'_>, cast: &str, table: &str, column: &str) -> Result<Option<String>> {
    Ok(match v {
        ValueRef::Null => None,
        ValueRef::Integer(i) => Some(i.to_string()),
        ValueRef::Real(f) => Some(f.to_string()),
        ValueRef::Text(t) => Some(String::from_utf8_lossy(t).into_owned()),
        ValueRef::Blob(b) if cast == "bytea" => Some(format!(
            "\\x{}",
            b.iter().map(|x| format!("{x:02x}")).collect::<String>()
        )),
        ValueRef::Blob(b) => Some(String::from_utf8(b.to_vec()).map_err(|_not_utf8| {
            crate::error::coded(
                crate::error::codes::STATE_FILE_CORRUPT,
                format!(
                    "state copy: `{table}.{column}` holds bytes that are not text, and its \
                     PostgreSQL column is `{cast}`; nothing was committed"
                ),
            )
        })?),
    })
}

/// Insert `values` (whole rows of `columns`) into `table`; the rows inserted.
fn insert(
    tx: &mut postgres::Transaction<'_>,
    table: &str,
    list: &str,
    columns: &[&Column],
    values: &[Option<String>],
) -> Result<u64> {
    let width = columns.len();
    let rows = values.len() / width;
    let tuples = (0..rows)
        .map(|r| {
            let cells = columns
                .iter()
                .enumerate()
                .map(|(i, c)| format!("${}::text::{}", r * width + i + 1, c.cast))
                .collect::<Vec<_>>()
                .join(", ");
            format!("({cells})")
        })
        .collect::<Vec<_>>()
        .join(", ");
    let params: Vec<&(dyn postgres::types::ToSql + Sync)> = values
        .iter()
        .map(|v| -> &(dyn postgres::types::ToSql + Sync) { v })
        .collect();
    tx.execute(
        &format!("INSERT INTO \"{table}\" ({list}) VALUES {tuples}"),
        &params,
    )
    .map_err(|e| pg_failed(&format!("insert into `{table}`"), &e))
}

/// Move each serial column's sequence past the ids the copy wrote, so the next insert does not collide.
fn resume_sequences(
    tx: &mut postgres::Transaction<'_>,
    table: &str,
    columns: &[&Column],
) -> Result<()> {
    for c in columns
        .iter()
        .take(seeded!("state-copy-leaves-sequences-behind", 0, usize::MAX))
    {
        let seq: Option<String> = tx
            .query_one(
                "SELECT pg_get_serial_sequence($1, $2)",
                &[&format!("\"{table}\""), &c.name],
            )
            .map_err(|e| pg_failed(&format!("read the sequence of `{table}`"), &e))?
            .get(0);
        let Some(seq) = seq else { continue };
        tx.execute(
            &format!(
                "SELECT setval($1::text::regclass, COALESCE((SELECT MAX(\"{n}\") FROM \"{table}\"), 1), \
                 (SELECT MAX(\"{n}\") FROM \"{table}\") IS NOT NULL)",
                n = c.name
            ),
            &[&seq],
        )
        .map_err(|e| pg_failed(&format!("resume the sequence of `{table}`"), &e))?;
    }
    Ok(())
}

/// A PostgreSQL failure during the copy; nothing was committed.
fn pg_failed(what: &str, e: &postgres::Error) -> anyhow::Error {
    crate::error::coded_from(
        crate::error::codes::STATE_BACKEND_FAILED,
        &POSTGRES,
        format!(
            "state copy: {what}: {}; nothing was committed",
            crate::state::pg_detail(e)
        ),
        e,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const PG: &str = "postgresql://u@h/db";

    /// The success note names the target and the way to run with it, and neither holds a query-pair password.
    #[test]
    fn the_done_note_holds_no_query_password_of_the_target() {
        let report = CopyReport::default();
        for target in [
            "postgresql://u@h/db?password=Qp7ZkSecret",
            "postgresql://u@h/db?sslmode=disable&PASSWORD=Qp7ZkSecret&application_name=x",
            "postgresql://u:Un7Secret@h/db?sslpassword=Qp7ZkSecret",
        ] {
            let note = done_note(
                std::path::Path::new("/c/.rivet_state.db"),
                &target.into(),
                &report,
                &[],
            );
            assert!(
                !note.contains("Qp7ZkSecret") && !note.contains("Un7Secret"),
                "{target}: {note}"
            );
            assert!(note.contains("RIVET_STATE_URL="), "{note}");
        }
    }

    /// `--to` wins over `RIVET_STATE_URL`; the source is the `sqlite:` file when one is named, else the file beside the config.
    #[test]
    fn the_target_is_to_or_a_postgres_state_url_and_the_source_the_configs_sqlite_file() {
        let at = |to: Option<&str>, env: Option<&str>| {
            endpoints_in("/c/rivet.yaml", to.map(Into::into), env.map(Into::into))
                .map(|(s, t)| (s.display().to_string(), t.expose().to_string()))
        };
        assert_eq!(
            at(Some(PG), None).unwrap(),
            ("/c/.rivet_state.db".to_string(), PG.to_string())
        );
        assert_eq!(
            at(None, Some(PG)).unwrap(),
            ("/c/.rivet_state.db".to_string(), PG.to_string())
        );
        assert_eq!(
            at(Some(PG), Some("sqlite:app.db")).unwrap(),
            ("/c/app.db".to_string(), PG.to_string())
        );
        for (to, env) in [
            (None, None),
            (None, Some("sqlite:app.db")),
            (Some("sqlite:x.db"), None),
        ] {
            let err = at(to, env).unwrap_err();
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_STATE_COPY_TARGET_MISSING"),
                "{to:?} {env:?}: {err:#}"
            );
            assert_eq!(crate::error::classify_exit(&err), 1);
        }
        let unset = at(None, Some("sqlite:app.db")).unwrap_err();
        assert!(
            format!("{unset:#}").contains("needs the PostgreSQL state to copy into"),
            "a SQLite RIVET_STATE_URL is no target, said as such: {unset:#}"
        );
    }

    /// `RIVET_STATE_URL` is read from the process environment (checked in a child of this test).
    #[test]
    fn the_state_url_is_read_from_the_environment() {
        const MARK: &str = "rivet_state_url_child_marker";
        if std::env::args().any(|a| a == MARK) {
            assert_eq!(
                crate::state::state_url_var()
                    .as_ref()
                    .map(crate::secret::Secret::expose),
                Some("postgresql://u@h/db")
            );
            return;
        }
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "state::copy::tests::the_state_url_is_read_from_the_environment",
                "--skip",
                MARK,
            ])
            .env("RIVET_STATE_URL", "postgresql://u@h/db")
            .output()
            .unwrap();
        assert!(
            out.status.success() && String::from_utf8_lossy(&out.stdout).contains("1 passed"),
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }

    /// A file with no cursor and no run is not a state to copy, refused before any connection.
    #[test]
    fn an_empty_source_is_refused_before_the_target_is_touched() {
        let dir = tempfile::tempdir().unwrap();
        let err = copy_sqlite_to_postgres(
            &dir.path().join("none.db"),
            "postgresql://nobody@127.0.0.1:1/x",
        )
        .unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_STATE_COPY_SOURCE_EMPTY")
        );
    }

    /// A source that is no SQLite database is `STATE_FILE_CORRUPT`, not an empty state.
    #[test]
    fn a_corrupt_source_is_refused_as_corrupt() {
        let dir = tempfile::tempdir().unwrap();
        let corrupt = dir.path().join("corrupt.db");
        std::fs::write(&corrupt, "not a sqlite database ".repeat(60)).unwrap();
        let err =
            copy_sqlite_to_postgres(&corrupt, "postgresql://nobody@127.0.0.1:1/x").unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_STATE_FILE_CORRUPT"),
            "{err}"
        );
        assert!(format!("{err}").contains("CORRUPT"), "{err}");
    }

    /// A migrated, table-less, zero-byte or missing source stays `STATE_COPY_SOURCE_EMPTY`.
    #[test]
    fn an_empty_missing_or_table_less_source_stays_empty() {
        let dir = tempfile::tempdir().unwrap();
        let migrated = dir.path().join("migrated.db");
        crate::state::StateStore::open_at_path(&migrated).unwrap();
        let bare = dir.path().join("bare.db");
        rusqlite::Connection::open(&bare)
            .unwrap()
            .execute_batch("CREATE TABLE other (x INTEGER);")
            .unwrap();
        let zero = dir.path().join("zero.db");
        std::fs::write(&zero, "").unwrap();
        for path in [migrated, bare, zero, dir.path().join("missing.db")] {
            let err =
                copy_sqlite_to_postgres(&path, "postgresql://nobody@127.0.0.1:1/x").unwrap_err();
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_STATE_COPY_SOURCE_EMPTY"),
                "{}",
                path.display()
            );
        }
    }

    /// A SQLite value is the text PostgreSQL casts to the column's type: bytes as hex for `bytea`.
    #[test]
    fn each_sqlite_value_becomes_the_text_its_column_casts() {
        let t = |v: ValueRef<'_>, cast: &str| text_of(v, cast, "t", "c").unwrap();
        assert_eq!(t(ValueRef::Null, "text"), None);
        assert_eq!(t(ValueRef::Integer(-7), "bigint").as_deref(), Some("-7"));
        assert_eq!(t(ValueRef::Integer(1), "boolean").as_deref(), Some("1"));
        assert_eq!(
            t(ValueRef::Real(0.5), "double precision").as_deref(),
            Some("0.5")
        );
        assert_eq!(
            t(ValueRef::Text(b"caf\xc3\xa9"), "text").as_deref(),
            Some("café")
        );
        assert_eq!(
            t(ValueRef::Blob(&[0, 255]), "bytea").as_deref(),
            Some("\\x00ff")
        );
        assert_eq!(t(ValueRef::Blob(b"ok"), "text").as_deref(), Some("ok"));
        let err = text_of(ValueRef::Blob(&[0xff]), "text", "t", "c").unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_STATE_FILE_CORRUPT")
        );
    }

    /// A SQLite state at `path` holding `cursors` as export cursors, left open so its `-wal` file stays.
    fn state_at(path: &Path, cursors: &[(&str, &str)]) -> crate::state::StateStore {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let store = crate::state::StateStore::open_at_path(path).unwrap();
        for (export, value) in cursors {
            store.cursors().update_legacy(export, value).unwrap();
        }
        store
    }

    /// The export cursors a copy holds, in name order.
    fn copied_cursors(conn: &rusqlite::Connection) -> Vec<(String, String)> {
        let Ok(mut stmt) = conn.prepare(
            "SELECT export_name, last_cursor_value FROM export_state ORDER BY export_name",
        ) else {
            return Vec::new();
        };
        stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<std::result::Result<_, _>>()
            .unwrap()
    }

    /// Every path under `root`, sorted.
    fn tree(root: &Path) -> Vec<String> {
        let mut out = Vec::new();
        let mut todo = vec![root.to_path_buf()];
        while let Some(dir) = todo.pop() {
            for e in std::fs::read_dir(&dir).unwrap() {
                let p = e.unwrap().path();
                out.push(p.strip_prefix(root).unwrap().display().to_string());
                if p.is_dir() {
                    todo.push(p);
                }
            }
        }
        out.sort();
        out
    }

    /// A source path carrying a URI delimiter or an escape is read as the file it names, and no file is created beside it.
    #[test]
    fn a_source_path_with_a_uri_character_is_read_as_the_file_it_names() {
        let want = vec![
            ("orders".to_string(), "17".to_string()),
            ("users".to_string(), "9".to_string()),
        ];
        for dir_name in [
            "plain",
            "a#b",
            "a?b",
            "a%41b",
            "a%b",
            "a%zzb",
            "a?mode=rw#b",
            "a b&c=d",
            "caf\u{e9}%2F",
            "a%23b",
        ] {
            let root = tempfile::tempdir().unwrap();
            let path = root.path().join(dir_name).join("state.db");
            let _source = state_at(&path, &[("orders", "17"), ("users", "9")]);
            let decoy = state_at(&root.path().join("aAb").join("state.db"), &[("decoy", "1")]);
            let before = tree(root.path());
            let copy = in_memory_copy(&path).unwrap_or_else(|e| panic!("{dir_name}: {e:#}"));
            assert_eq!(copied_cursors(&copy), want, "{dir_name}");
            assert_eq!(tree(root.path()), before, "{dir_name}: a file was created");
            drop(decoy);
        }
    }

    /// A source that does not exist is a backend failure, and nothing is created in its place.
    #[test]
    fn a_missing_source_is_refused_and_not_created() {
        for dir_name in ["gone", "gone#x", "gone?x"] {
            let root = tempfile::tempdir().unwrap();
            let path = root.path().join(dir_name).join("state.db");
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            let before = tree(root.path());
            let err = in_memory_copy(&path).unwrap_err();
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_STATE_BACKEND_FAILED"),
                "{dir_name}: {err:#}"
            );
            assert_eq!(tree(root.path()), before, "{dir_name}: a file was created");
        }
    }

    /// An attached source that holds no cursor and no run is refused by code, whatever the guard said before.
    #[test]
    fn an_attached_source_with_no_state_is_refused_by_code() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("state.db");
        let _empty = state_at(&path, &[]);
        let err = in_memory_copy(&path).unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_STATE_COPY_SOURCE_EMPTY"),
            "{err:#}"
        );
        let said = format!("{err:#}");
        assert!(
            said.contains("holds no cursor and no run") && said.contains("RIVET_STATE_URL=sqlite:"),
            "{said}"
        );
    }
}
