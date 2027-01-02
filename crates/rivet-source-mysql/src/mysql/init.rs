use crate::error::codes;
use crate::mysql::errors::My as _;
use anyhow::OrCode as _;
use mysql::prelude::Queryable;

use crate::config::SourceType;
use crate::error::Result;

use crate::types::ColumnOverrides;

use crate::source::init::{self, ColumnInfo, TableInfo};

/// Introspection SQL, parameterized with `?` binds (prepared statements) so identifiers never enter the SQL text.
const LIST_TABLES_SQL: &str = "SELECT TABLE_NAME FROM information_schema.TABLES \
     WHERE TABLE_SCHEMA = ? AND TABLE_TYPE IN ('BASE TABLE', 'VIEW') \
     ORDER BY TABLE_NAME";

const TABLE_STATS_SQL: &str = "SELECT TABLE_ROWS, DATA_LENGTH, INDEX_LENGTH FROM information_schema.TABLES \
     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?";

const COLUMNS_SQL: &str = concat!(
    "SELECT COLUMN_NAME, DATA_TYPE, IF(",
    crate::mysql::key_of_each_part!("DATABASE()", "?"),
    ", '', COLUMN_KEY), IS_NULLABLE, NUMERIC_PRECISION, NUMERIC_SCALE \
     FROM information_schema.COLUMNS \
     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? \
     ORDER BY ORDINAL_POSITION"
);

/// Database to list tables from: `--schema` if set, else non-empty path segment in the URL.
fn resolve_database_for_listing(url: &str, schema_cli: Option<&str>) -> Result<String> {
    if let Some(s) = schema_cli {
        let s = s.trim();
        if !s.is_empty() {
            return Ok(s.to_string());
        }
    }
    let opts = mysql::Opts::from_url(url).or_code(&codes::CONFIG_SOURCE_URL_INVALID)?;
    opts.get_db_name()
        .map(str::to_string)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            crate::error::coded(crate::error::codes::CONFIG_SOURCE_URL_INVALID, "MySQL: put the database in the URL (mysql://user:pass@host:3306/dbname) or pass --schema <database>")
        })
}

/// Open the one connection shared across the whole init run (`list_tables` plus every per-table `introspect`.
fn connect(url: &str, tls: Option<&crate::config::TlsConfig>) -> Result<mysql::PooledConn> {
    crate::mysql::connect_session(url, tls)
}

/// Switch the session's default database so the introspection queries (scoped to `DATABASE()`) read `--schema` instead of the URL's database.
fn use_database(conn: &mut mysql::PooledConn, database: &str) -> Result<()> {
    let escaped = database.replace('`', "``");
    conn.query_drop(format!("USE `{escaped}`")).my()?;
    Ok(())
}

/// Tables and views in a MySQL database (`information_schema`; `TABLE_SCHEMA` is the database name).
fn list_tables(conn: &mut mysql::PooledConn, database: &str) -> Result<Vec<String>> {
    let rows: Vec<String> = conn.exec(LIST_TABLES_SQL, (database,)).my()?;
    Ok(rows)
}

/// The row estimate and the data plus index bytes of a `TABLE_STATS_SQL` row, each at most `i64::MAX`; no byte count when both are absent or zero.
fn table_stats((rows, data, index): (Option<u64>, Option<u64>, Option<u64>)) -> (i64, Option<i64>) {
    let capped = |n: u128| i64::try_from(n).unwrap_or(i64::MAX);
    let bytes = u128::from(data.unwrap_or(0)) + u128::from(index.unwrap_or(0));
    (
        capped(rows.unwrap_or(0).into()),
        (bytes > 0).then(|| capped(bytes)),
    )
}

fn introspect(conn: &mut mysql::PooledConn, table: &str) -> Result<init::Introspected> {
    let row_and_size: Option<(Option<u64>, Option<u64>, Option<u64>)> =
        conn.exec_first(TABLE_STATS_SQL, (table,)).my()?;
    let (row_estimate, total_bytes) = row_and_size.map_or((0, None), table_stats);

    #[allow(clippy::type_complexity)]
    let rows: Vec<(String, String, String, String, Option<u32>, Option<i32>)> =
        conn.exec(COLUMNS_SQL, (table, table)).my()?;

    if rows.is_empty() {
        return Err(init::table_not_found(table));
    }

    let mut columns: Vec<ColumnInfo> = rows
        .into_iter()
        .map(
            |(name, data_type, column_key, nullable, numeric_precision, numeric_scale)| {
                ColumnInfo {
                    is_indexed: !column_key.is_empty(),
                    is_primary_key: column_key == "PRI",
                    is_nullable: nullable.eq_ignore_ascii_case("YES"),
                    name,
                    data_type,
                    numeric_precision,
                    numeric_scale,
                    ..Default::default()
                }
            },
        )
        .collect();
    let unreadable = init::probe_keyset_refusals(
        SourceType::Mysql,
        &mut columns,
        crate::mysql::type_mappings_on(
            conn,
            &crate::sql::select_all_of(crate::sql::dialect::SqlEngine::Mysql, &[table]),
            &ColumnOverrides::default(),
            0,
        ),
        || Ok(Vec::new()),
    )?;

    let info = TableInfo {
        cdc_capture_instance: None,
        hidden: false,
        cdc_unmineable: None,
        density: None,
        schema: String::new(),
        table: table.to_string(),
        row_estimate,
        total_bytes,
        columns,
    };
    Ok((info, unreadable))
}

/// The counts of one table, read in MySQL's SQL.
struct TableCounts<'a> {
    conn: &'a mut mysql::PooledConn,
    table: String,
}

impl TableCounts<'_> {
    /// The one number `SELECT COUNT(*)` over the table and `filter` gives.
    fn count(&mut self, filter: &str) -> Option<i64> {
        use mysql::prelude::Queryable;
        let sql = format!("SELECT COUNT(*) FROM `{}`{filter}", self.table);
        self.conn.query_first(sql).ok()?
    }
}

impl init::density::Counts for TableCounts<'_> {
    fn all(&mut self) -> Option<i64> {
        self.count("")
    }

    fn key_range(&mut self, key: &str) -> Option<(i64, i64)> {
        use mysql::prelude::Queryable;
        let key = key.replace('`', "``");
        let sql = format!("SELECT MIN(`{key}`), MAX(`{key}`) FROM `{}`", self.table);
        let read: Option<(Option<String>, Option<String>)> = self.conn.query_first(sql).ok()?;
        let (min, max) = read?;
        Some((min?.parse().ok()?, max?.parse().ok()?))
    }

    fn between(&mut self, key: &str, from: i64, to: i64) -> Option<i64> {
        let key = key.replace('`', "``");
        self.count(&format!(" WHERE `{key}` BETWEEN {from} AND {to}"))
    }
}

/// First-run density probe (#148) — MySQL is the primary target.
fn density_probe(conn: &mut mysql::PooledConn, info: &mut init::TableInfo) {
    use init::density::{DensityProbe, SmallClaim, estimate};

    let table = info.table.replace('`', "``");
    let (catalog, key) = (info.row_estimate, info.best_chunk_column());
    let probe = estimate(
        catalog,
        key,
        SmallClaim::TrustedWhenTheSpanAgrees,
        &mut TableCounts { conn, table },
    )
    .unwrap_or_else(|_| Some(DensityProbe::unverified(catalog)));
    info.take_probe(probe);
}

/// Read one `--table` of the URL's database and probe its density; a `--schema` naming another database is refused.
fn introspect_table(req: &init::TableRequest<'_>) -> Result<TableInfo> {
    let mut conn = connect(req.url, req.tls)?;
    if let Some(db) = req.schema {
        if let Some(url_db) = resolve_database_for_listing(req.url, None).ok()
            && url_db != db
        {
            crate::rivet_bail!(
                crate::error::codes::CLI_OPTION_UNSUPPORTED,
                "init: --schema '{db}' selects a different MySQL database than the source \
                 URL ('{url_db}') — the generated config connects via the URL and would \
                 export the URL's database, not '{db}'. Put the database in the URL instead \
                 (mysql://…/{db})."
            );
        }
        use_database(&mut conn, db)?;
    }
    let mut info = init::require_readable(introspect(&mut conn, req.name)?)?;
    density_probe(&mut conn, &mut info);
    Ok(info)
}

/// Read every table of the URL's database the filter keeps, probing each one's density; a `--schema` naming another database is refused.
fn scan(req: &init::ScanRequest<'_>, unreadable: &mut Vec<String>) -> Result<Vec<TableInfo>> {
    let db = resolve_database_for_listing(req.url, req.schema)?;
    if req.schema.map(str::trim).is_some_and(|s| !s.is_empty())
        && let Some(url_db) = resolve_database_for_listing(req.url, None).ok()
        && url_db != db
    {
        crate::rivet_bail!(
            crate::error::codes::CLI_OPTION_UNSUPPORTED,
            "init: --schema '{db}' selects a different MySQL database than the source URL \
             ('{url_db}') — `rivet init`/`run` connect via the URL and would list and export \
             the URL's database, not '{db}'. Put the database in the URL instead (mysql://…/{db})."
        );
    }
    let mut conn = connect(req.url, req.tls)?;
    let names = init::retain_filtered(
        init::catalog_order(list_tables(&mut conn, &db)?),
        req.filter,
    );
    let mut out = Vec::with_capacity(names.len());
    for n in names {
        if let Some(mut info) = init::scan_step(introspect(&mut conn, &n), unreadable)? {
            density_probe(&mut conn, &mut info);
            out.push(info);
        }
    }
    Ok(out)
}

/// The scope a schema scan reports: the database it lists.
fn schema_scope(url: &str, schema: Option<&str>) -> Result<String> {
    let db = resolve_database_for_listing(url, schema)?;
    Ok(format!("MySQL database \"{db}\""))
}

/// The scope a single-table discovery reports.
fn table_scope(info: &TableInfo) -> String {
    format!("table `{}`", info.table)
}

/// What `rivet init` reads from and writes for MySQL.
pub(super) fn answers() -> init::InitEngine {
    init::InitEngine {
        introspect_table,
        scan,
        schema_scope,
        table_scope,
        header_names_schema: false,
        relation_names_schema: false,
        path_names_schema: false,
        unquoted: init::Unquoted::AsWritten,
        cdc_baseline: init::CdcBaseline::Recipes,
        cdc_stream: init::CdcStream::ServerId,
        full_reads_table: false,
        table_only: false,
        standby_drains_unbounded: false,
        wide_rows_one_worker: true,
    }
}

#[cfg(test)]
mod tests {
    use crate::mysql::init::{
        COLUMNS_SQL, LIST_TABLES_SQL, TABLE_STATS_SQL, resolve_database_for_listing, table_stats,
    };

    #[test]
    fn introspection_sql_binds_identifiers_instead_of_interpolating() {
        for (sql, binds) in [(LIST_TABLES_SQL, 1), (TABLE_STATS_SQL, 1), (COLUMNS_SQL, 2)] {
            assert_eq!(
                sql.matches('?').count(),
                binds,
                "every identifier is bound in: {sql}"
            );
            assert!(
                !sql.contains('{') && !sql.contains('}'),
                "no format placeholder allowed in: {sql}"
            );
        }
    }

    #[test]
    fn table_stats_sums_the_lengths_and_stops_at_the_largest_count() {
        let past_i64 = i64::MAX.unsigned_abs() + 1;
        for (row, stats) in [
            ((None, None, None), (0, None)),
            ((Some(7), Some(0), Some(0)), (7, None)),
            ((Some(7), Some(16384), None), (7, Some(16384))),
            ((Some(7), None, Some(4096)), (7, Some(4096))),
            ((Some(7), Some(16384), Some(4096)), (7, Some(20480))),
            (
                (Some(past_i64), Some(past_i64), Some(0)),
                (i64::MAX, Some(i64::MAX)),
            ),
            ((Some(0), Some(u64::MAX), Some(1)), (0, Some(i64::MAX))),
        ] {
            assert_eq!(table_stats(row), stats, "{row:?}");
        }
    }

    #[test]
    fn resolve_database_prefers_cli_schema_over_url() {
        let db =
            resolve_database_for_listing("mysql://u:p@host:3306/from_url", Some("cli_db")).unwrap();
        assert_eq!(db, "cli_db");
    }

    #[test]
    fn resolve_database_falls_back_to_url_path_when_schema_blank_or_missing() {
        let db = resolve_database_for_listing("mysql://u:p@host:3306/from_url", None).unwrap();
        assert_eq!(db, "from_url");
        let db =
            resolve_database_for_listing("mysql://u:p@host:3306/from_url", Some("  ")).unwrap();
        assert_eq!(db, "from_url");
    }

    #[test]
    fn resolve_database_errors_when_no_database_anywhere() {
        let err = resolve_database_for_listing("mysql://u:p@host:3306", None)
            .expect_err("no database anywhere must error");
        assert!(format!("{err}").contains("--schema"), "got: {err}");
    }
}
