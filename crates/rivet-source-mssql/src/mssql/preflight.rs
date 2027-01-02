//! SQL Server preflight probe for `rivet check` / `rivet plan`.

use crate::config::{ExportConfig, ExportMode};
use crate::error::Result;
use crate::mssql::MssqlSource;
use crate::mssql::StatementTold;
use crate::source::Source;
use crate::source::preflight::{
    ExportProbe, PreflightSchemaError, ProbeFacts, ProbedSource, Reading, auto_pk_probe_target,
    incremental_key_expr, index_probe_target, preflight_range_col_resolved,
    resolve_preflight_base_query, whole_table_relation,
};
use crate::sql::{Statement, TableName};
use crate::tuning::StatementLimits;

/// SQL Server's preflight probe over one connection.
struct MssqlProbe {
    conn: MssqlSource,
    grants: bool,
}

/// Connect once for every export.
pub(super) fn open(source: ProbedSource<'_>) -> Result<Box<dyn ExportProbe>> {
    Ok(Box::new(MssqlProbe {
        conn: MssqlSource::lent(source.link)?,
        grants: source.grants,
    }))
}

impl ExportProbe for MssqlProbe {
    fn facts(&mut self, export: &ExportConfig, limits: StatementLimits) -> Result<ProbeFacts> {
        self.conn.limit_statements(limits)?;
        facts_mssql(&mut self.conn, export, self.grants)
    }

    fn into_source(self: Box<Self>) -> Option<Box<dyn Source>> {
        Some(Box::new(self.conn))
    }
}

/// `@@MAX_CONNECTIONS` — SQL Server's configured `user connections` cap and the portable analogue of PG `max_connections` / MySQL `@@max_connections`.
fn fetch_max_connections_mssql(conn: &mut MssqlSource) -> Option<u32> {
    conn.scalar_read("SELECT @@MAX_CONNECTIONS")
        .ok()
        .flatten()
        .and_then(|s| s.trim().parse::<u32>().ok())
        .filter(|&n| n > 0)
}

/// The `columns_from: grants` projection of a `table:`, which the run reads instead of `SELECT *`.
fn grants_projection(
    conn: &mut dyn Source,
    export: &ExportConfig,
    grants: bool,
) -> Result<Option<Statement>> {
    let Some(table) = export.table.as_ref().filter(|_| grants) else {
        return Ok(None);
    };
    Ok(conn
        .catalog()
        .readable_columns(TableName::written(table))?
        .map(|r| r.select))
}

fn facts_mssql(conn: &mut MssqlSource, export: &ExportConfig, grants: bool) -> Result<ProbeFacts> {
    let base_query = match grants_projection(conn, export, grants)? {
        Some(select) => select,
        None => resolve_preflight_base_query(export),
    };
    let base_query = &base_query;

    let told = StatementTold::ask(conn, base_query).ok();
    if told == Some(StatementTold::Refused)
        && let Some(fail) = mssql_schema_verdict(StatementTold::refusal(conn, base_query), export)
    {
        return Err(fail);
    }
    if export.mode == ExportMode::Full
        && matches!(told, Some(StatementTold::Columns(_)))
        && crate::sql::may_return_more_results(base_query)
    {
        log::warn!(
            "export '{}': SQL Server describes only the first result set of `query:`, so only that one is checked. \
             The run stops when a later one has rows with other columns",
            export.name
        );
    }

    let base_table_owned = strip_select_star_from(base_query)
        .map(std::borrow::Cow::Borrowed)
        .or_else(|| table_from_simple_query(base_query));
    let base_table = base_table_owned.as_deref();
    let unfiltered_table = whole_table_relation(base_table, base_query);

    let auto_pk: Option<String> = auto_pk_probe_target(export, base_table)
        .and_then(|t| single_int_pk_mssql(conn, TableName::written(t)));

    let range_col = preflight_range_col_resolved(export, auto_pk.as_deref());

    let row_estimate =
        unfiltered_table.and_then(|table| row_estimate_mssql(conn, TableName::written(table)));

    let avg_row_bytes =
        unfiltered_table.and_then(|table| avg_row_bytes_mssql(conn, TableName::written(table)));

    let (range_min, range_max) = if export.mode == ExportMode::Incremental {
        match incremental_key_expr(export, crate::sql::dialect::SqlEngine::Mssql) {
            Some(expr) => range_min_max_mssql(conn, base_query, unfiltered_table, &expr),
            None => (None, None),
        }
    } else if let Some(col) = range_col {
        let expr = crate::sql::quote_ident(crate::sql::dialect::SqlEngine::Mssql, col);
        range_min_max_mssql(conn, base_query, unfiltered_table, &expr)
    } else {
        (None, None)
    };

    let catalog_index = index_probe_target(export, auto_pk.as_deref(), base_table)
        .and_then(|(table, col)| column_has_index_mssql(conn, TableName::written(table), col));

    let db_max_connections = fetch_max_connections_mssql(conn);

    Ok(ProbeFacts {
        reading: Reading::ByMode,
        auto_pk,
        row_estimate,
        avg_row_bytes,
        range_min,
        range_max,
        scan_type: None,
        plan_uses_index: false,
        catalog_index,
        db_max_connections,
    })
}

/// Row estimate from the `sys.partitions` catalog for `[schema.]table`.
fn mssql_schema_verdict(e: anyhow::Error, export: &ExportConfig) -> Option<anyhow::Error> {
    if crate::source::names_a_missing_relation(&e) {
        return Some(crate::source::code_a_missing_relation(
            e,
            &export.name,
            export.table.as_deref(),
            export.query.as_deref(),
        ));
    }
    let m = format!("{e:#}");
    let detail = if m.contains("Invalid column name") {
        "a column in the export's query does not exist"
    } else {
        return None;
    };
    let code_label = mssql_error_code(&m)
        .map(|c| format!("error {c}"))
        .unwrap_or_else(|| "SQL Server schema error".into());
    Some(PreflightSchemaError::new(detail, code_label).into_error())
}

/// Pull the SQL Server error number from a tiberius error's Display string (`"… (code.
fn mssql_error_code(msg: &str) -> Option<u16> {
    msg.split("code: ")
        .nth(1)?
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect::<String>()
        .parse()
        .ok()
}

fn row_estimate_mssql(conn: &mut MssqlSource, qualified_table: TableName<'_>) -> Option<i64> {
    match conn.scalar_read(&crate::mssql::row_count_sql(qualified_table)) {
        Ok(opt) => opt.and_then(|s| s.parse::<i64>().ok()).map(|n| n.max(0)),
        Err(e) => {
            log::debug!(
                target: "rivet::preflight::mssql","preflight: row-estimate probe failed for {qualified_table}: {e}");
            None
        }
    }
}

/// Average bytes/row from `dm_db_partition_stats` for `[schema.]table`.
fn avg_row_bytes_mssql(conn: &mut MssqlSource, qualified_table: TableName<'_>) -> Option<i64> {
    let sql = format!(
        "SELECT CASE WHEN SUM(p.row_count) > 0 \
                THEN SUM(p.used_page_count) * 8192 / SUM(p.row_count) ELSE NULL END \
         FROM sys.dm_db_partition_stats p \
         WHERE p.object_id = {} AND p.index_id IN (0,1)",
        crate::mssql::object_id(qualified_table),
    );
    match conn.scalar_read(&sql) {
        Ok(opt) => opt.and_then(|s| s.parse::<i64>().ok()).filter(|n| *n > 0),
        Err(e) => {
            log::debug!(
                target: "rivet::preflight::mssql","preflight: row-width probe failed for {qualified_table}: {e}");
            None
        }
    }
}

/// `MIN`/`MAX` of `expr` over the export's base relation, as display strings.
fn range_min_max_mssql(
    conn: &mut MssqlSource,
    base_query: &str,
    base_table: Option<&str>,
    expr: &str,
) -> (Option<String>, Option<String>) {
    const US: char = '\u{1f}';
    let select_list = format!(
        "CONCAT(CONVERT(varchar(64), MIN({expr})), CHAR(31), CONVERT(varchar(64), MAX({expr})))"
    );
    let sql = match base_table {
        Some(table) => format!("SELECT {select_list} FROM {table}"),
        None => format!("SELECT {select_list} FROM ({base_query}) AS _rivet"),
    };
    match conn.scalar_read(&sql) {
        Ok(Some(agg)) => {
            let mut parts = agg.splitn(2, US);
            let min_v = parts.next().filter(|s| !s.is_empty()).map(str::to_string);
            let max_v = parts.next().filter(|s| !s.is_empty()).map(str::to_string);
            (min_v, max_v)
        }
        Ok(None) => (None, None),
        Err(e) => {
            log::debug!(
                target: "rivet::preflight::mssql","preflight: range probe on '{expr}' failed: {e}");
            (None, None)
        }
    }
}

/// `Some(true)` when `column` is the single leading key of *some* index on `[schema.]table`, `Some(false)` when the catalog probe ran cleanly and found none, `None` when the probe itself failed.
fn single_int_pk_mssql(conn: &mut MssqlSource, qualified_table: TableName<'_>) -> Option<String> {
    conn.scalar_read(&crate::mssql::single_int_pk_sql(qualified_table))
        .ok()
        .flatten()
}

fn column_has_index_mssql(
    conn: &mut MssqlSource,
    qualified_table: TableName<'_>,
    column: &str,
) -> Option<bool> {
    let sql = format!(
        "SELECT COUNT(*) FROM sys.indexes i \
         JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id \
         JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id \
         WHERE ic.key_ordinal = 1 AND i.index_id > 0 \
           AND i.object_id = {} AND c.name = N'{}'",
        crate::mssql::object_id(qualified_table),
        column.replace('\'', "''"),
    );
    match conn.scalar_read(&sql) {
        Ok(opt) => Some(opt.and_then(|s| s.parse::<i64>().ok()).unwrap_or(0) > 0),
        Err(e) => {
            log::debug!(
                target: "rivet::preflight::mssql","preflight: index probe failed for {qualified_table}.{column}: {e}");
            None
        }
    }
}

use crate::sql::strip_select_star_from;
use crate::sql::table_from_simple_query;

#[cfg(test)]
mod tests {
    use crate::config::ExportConfig;
    use crate::mssql::preflight::{
        grants_projection, mssql_error_code, mssql_schema_verdict, open,
    };
    use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};
    use crate::source::cdc::ReadableColumns;
    use crate::source::engine_interface::SourceLink;
    use crate::source::preflight::ProbedSource;
    use crate::sql::{strip_select_star_from, table_from_simple_query};

    /// A source whose catalog answers `dbo.t` with the readable projection `select`, or with nothing.
    fn grants(select: Option<&'static str>) -> ScriptedSource {
        let catalog = match select {
            Some(select) => ScriptedCatalog::default().readable(
                "dbo.t",
                ReadableColumns {
                    columns: vec!["id".into()],
                    select: crate::sql::Statement::in_test(select),
                    unreadable: Vec::new(),
                },
            ),
            None => ScriptedCatalog::default(),
        };
        ScriptedSource::over(catalog)
    }

    fn export_of(extra_yaml: &str) -> ExportConfig {
        let yaml = format!(
            "name: t\nformat: parquet\ndestination:\n  type: local\n  path: /tmp\n{extra_yaml}"
        );
        serde_yaml_ng::from_str(&yaml).expect("parse ExportConfig")
    }

    /// Under `columns_from: grants` a `table:` is checked through the projection the run reads, and in no other case.
    #[test]
    fn a_table_under_the_grants_policy_is_checked_through_its_readable_projection_only() {
        let select = "SELECT [id] FROM [dbo].[t]";
        let table = export_of("table: dbo.t\n");
        let on = grants_projection(&mut grants(Some(select)), &table, true).unwrap();
        assert_eq!(on.as_deref(), Some(select));
        let off = grants_projection(&mut grants(Some(select)), &table, false).unwrap();
        assert_eq!(off, None);
        let whole = grants_projection(&mut grants(None), &table, true).unwrap();
        assert_eq!(whole, None);
        let query = export_of("query: SELECT 1\n");
        let no_table = grants_projection(&mut grants(Some(select)), &query, true).unwrap();
        assert_eq!(no_table, None);
    }

    /// A probe of an unreachable server refuses with the connect error.
    #[test]
    fn a_probe_of_an_unreachable_server_is_refused_with_its_connect_error() {
        let source = ProbedSource {
            link: SourceLink::alone("sqlserver://u:p@127.0.0.1:1/app", None),
            mongo: None,
            grants: true,
        };
        let Err(err) = open(source) else {
            panic!("an unreachable server opens no probe");
        };
        assert!(format!("{err:#}").contains("driver: mssql"), "{err:#}");
    }

    fn base_table_of(q: &str) -> Option<String> {
        strip_select_star_from(q)
            .map(str::to_string)
            .or_else(|| table_from_simple_query(q).map(|t| t.into_owned()))
    }

    #[test]
    fn base_table_from_select_star_shortcut() {
        assert_eq!(
            base_table_of("SELECT * FROM dbo.orders").as_deref(),
            Some("dbo.orders")
        );
        assert_eq!(
            base_table_of("SELECT * FROM orders").as_deref(),
            Some("orders")
        );
    }

    #[test]
    fn base_table_from_init_column_list_query() {
        let q = "SELECT id, user_id, product FROM dbo.orders";
        assert_eq!(base_table_of(q).as_deref(), Some("dbo.orders"));
    }

    #[test]
    fn base_table_none_for_multi_relation_query() {
        assert_eq!(
            base_table_of("SELECT * FROM orders JOIN users ON orders.user_id = users.id"),
            None
        );
        assert_eq!(base_table_of("SELECT * FROM orders, users"), None);
        assert_eq!(base_table_of("SELECT * FROM (SELECT 1 AS x) AS s"), None);
    }

    #[test]
    fn the_schema_verdict_codes_a_missing_relation_and_names_a_missing_column() {
        let orders = ExportConfig {
            table: Some("orders".to_string()),
            ..crate::config::sample_export("orders")
        };
        let failed = |absent, text: &str| {
            anyhow::Error::new(
                crate::error::CodedError::new(
                    crate::error::codes::SOURCE_QUERY_FAILED,
                    format!("mssql: scalar query failed: {text}"),
                )
                .naming(absent),
            )
        };
        let probe = |text: &str| failed(None, text);
        let missing = mssql_schema_verdict(
            failed(Some(crate::error::AbsentObject::Relation), "Token error: 'Invalid object name 'orders'.' on server x executing  on line 1 (code: 208, state: 1, class: 16)"),
            &orders,
        )
        .expect("a missing relation is a verdict");
        assert_eq!(
            crate::error::error_code(&missing),
            Some("RIVET_SOURCE_TABLE_NOT_FOUND"),
            "{missing:#}"
        );
        assert!(
            format!("{missing:#}").contains("(`table: orders`)"),
            "{missing:#}"
        );
        let column = mssql_schema_verdict(
            probe("Token error: 'Invalid column name 'totl'.' on server x executing  on line 1 (code: 207, state: 1, class: 16)"),
            &orders,
        )
        .expect("a missing column is a verdict");
        let text = format!("{column:#}");
        assert!(
            text.starts_with(
                "preflight: a column in the export's query does not exist (error 207)."
            ) && crate::error::error_code(&column) == Some("RIVET_SOURCE_QUERY_FAILED"),
            "{text}"
        );
        assert!(
            mssql_schema_verdict(probe("connection reset by peer"), &orders).is_none(),
            "an operational failure stays fail-soft"
        );
    }

    #[test]
    fn mssql_error_code_parsed_from_tiberius_display() {
        let m = "mssql: scalar query failed: Token error: 'Invalid object name \
                 'ordrs'.' on server x executing  on line 1 (code: 208, state: 1, class: 16)";
        assert_eq!(mssql_error_code(m), Some(208));
        assert_eq!(
            mssql_error_code("Invalid column name 'totl'. (code: 207)"),
            Some(207)
        );
        assert_eq!(mssql_error_code("connection reset; no code here"), None);
    }
}
