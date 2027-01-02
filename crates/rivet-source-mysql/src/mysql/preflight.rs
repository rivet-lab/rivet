//! MySQL preflight probe for `rivet check` / `rivet plan`.

use crate::config::{ExportConfig, ExportMode};
use crate::error::Result;
use crate::error::codes;
use crate::error::or_without;
use crate::mysql::errors::MYSQL;
use crate::mysql::{MysqlSessionGuard, MysqlSource};
use crate::scalar::to_i64;
use crate::source::Source;
use crate::source::preflight::{
    ExportProbe, PreflightSchemaError, ProbeFacts, ProbedSource, Reading, auto_pk_probe_target,
    incremental_key_expr, index_probe_target, preflight_base_table, preflight_range_col_resolved,
    resolve_preflight_base_query,
};
use crate::sql::Statement;
use crate::tuning::StatementLimits;

/// MySQL's preflight probe: one connection and the server's connection cap, read once.
struct MysqlProbe {
    src: MysqlSource,
    db_max_connections: Option<u32>,
    grants: bool,
}

/// Connect and read the server's connection cap.
pub(super) fn open(source: ProbedSource<'_>) -> Result<Box<dyn ExportProbe>> {
    let src = MysqlSource::lent(source.link)?;
    let db_max_connections = src.ask(|conn| Ok(fetch_max_connections_mysql(conn)))?;
    Ok(Box::new(MysqlProbe {
        src,
        db_max_connections,
        grants: source.grants,
    }))
}

impl ExportProbe for MysqlProbe {
    fn facts(&mut self, export: &ExportConfig, limits: StatementLimits) -> Result<ProbeFacts> {
        self.src.limit_statements(limits)?;
        self.src.ask(|conn| {
            let mut within = MysqlSessionGuard::apply_for_catalog(
                conn,
                &self.src.session,
                limits.for_questions(),
            )?;
            facts_mysql(within.conn(), export, self.db_max_connections, self.grants)
        })
    }

    fn into_source(self: Box<Self>) -> Option<Box<dyn Source>> {
        Some(Box::new(self.src))
    }
}

fn fetch_max_connections_mysql(conn: &mut mysql::PooledConn) -> Option<u32> {
    use mysql::prelude::Queryable;
    let val: u64 = conn.query_first("SELECT @@max_connections").ok()??;
    val.try_into().ok()
}

/// A missing table (ER_NO_SUCH_TABLE, 1146) as the shared `RIVET_SOURCE_TABLE_NOT_FOUND`.
fn mysql_schema_error(e: mysql::Error, export: &ExportConfig) -> Option<anyhow::Error> {
    let cause = anyhow::Error::met(&codes::SOURCE_QUERY_FAILED, &MYSQL, e);
    if crate::source::names_a_missing_relation(&cause) {
        return Some(crate::source::code_a_missing_relation(
            cause,
            &export.name,
            export.table.as_deref(),
            export.query.as_deref(),
        ));
    }
    if let Some(mysql::Error::MySqlError(me)) = cause.downcast_ref::<mysql::Error>()
        && matches!(me.code, 1054 | 1142 | 1064)
    {
        return Some(
            PreflightSchemaError::new(me.message.as_str(), format!("MySQL error {}", me.code))
                .into_error(),
        );
    }
    None
}

/// The `columns_from: grants` projection of a `table:`, which the run reads instead of `SELECT *`.
fn grants_projection(
    conn: &mut mysql::PooledConn,
    export: &ExportConfig,
    grants: bool,
) -> Result<Option<Statement>> {
    let Some(table) = export.table.as_ref().filter(|_| grants) else {
        return Ok(None);
    };
    let tables = [table.clone()];
    let readable = crate::mysql::cdc::account_grants::readable_on(conn.as_mut(), &tables, true)?;
    Ok(readable.and_then(|mut r| r.remove(table)).map(|r| r.select))
}

/// The smallest and the largest value of `expr` over `base`, as text.
fn key_range(
    conn: &mut mysql::PooledConn,
    expr: &str,
    base: &str,
) -> Option<(Option<String>, Option<String>)> {
    use mysql::prelude::Queryable;
    let range_query = format!(
        "SELECT CAST(min({expr}) AS CHAR), CAST(max({expr}) AS CHAR) FROM ({base}) AS _rivet"
    );
    or_without("reading the key range", conn.query_first(&range_query)).flatten()
}

/// How the server says it reads the query, and whether that uses an index.
fn access_path(conn: &mut mysql::PooledConn, query: &str) -> (Option<String>, bool) {
    use mysql::prelude::Queryable;
    let explain_query = format!("EXPLAIN {query}");
    let rows: Vec<mysql::Row> =
        or_without("explaining the query", conn.query(&explain_query)).unwrap_or_default();
    if let Some(row) = rows.first() {
        let access_type = mysql_row_get_string(row, "type");
        let key = mysql_row_get_string(row, "key");
        let has_index = matches!(
            access_type.as_deref(),
            Some("ref" | "range" | "index" | "eq_ref" | "const")
        );
        let desc = match (&access_type, &key) {
            (Some(t), Some(k)) => format!("{} using {}", t, k),
            (Some(t), None) => t.clone(),
            _ => "unknown".to_string(),
        };
        (Some(desc), has_index)
    } else {
        (None, false)
    }
}

fn facts_mysql(
    conn: &mut mysql::PooledConn,
    export: &ExportConfig,
    db_max_connections: Option<u32>,
    grants: bool,
) -> Result<ProbeFacts> {
    use mysql::prelude::Queryable;

    let base_query = match grants_projection(conn, export, grants)? {
        Some(select) => select,
        None => resolve_preflight_base_query(export),
    };
    let base_query = &base_query;
    let base_table_owned =
        preflight_base_table(crate::sql::dialect::SqlEngine::Mysql, export, base_query);
    let base_table = base_table_owned.as_deref();
    let auto_pk: Option<String> = auto_pk_probe_target(export, base_table)
        .and_then(|t| single_int_pk_mysql(conn, crate::sql::TableName::written(t)));
    let range_col = preflight_range_col_resolved(export, auto_pk.as_deref());
    let effective_query =
        if let Some(order) = incremental_key_expr(export, crate::sql::dialect::SqlEngine::Mysql) {
            format!(
                "SELECT * FROM ({}) AS _rivet ORDER BY {}",
                base_query, order
            )
        } else {
            base_query.to_string()
        };

    if let Some(fail) = conn
        .query_drop(format!("EXPLAIN {effective_query}"))
        .err()
        .and_then(|e| mysql_schema_error(e, export))
    {
        return Err(fail);
    }

    let row_estimate = {
        let explain_query = format!("EXPLAIN {}", effective_query);
        let rows: Vec<mysql::Row> =
            or_without("explaining the query", conn.query(&explain_query)).unwrap_or_default();
        rows.first().and_then(|r| {
            let val: Option<mysql::Value> = r.get("rows");
            match val {
                Some(mysql::Value::Int(v)) => Some(v),
                Some(mysql::Value::UInt(v)) => Some(to_i64(v)),
                Some(mysql::Value::Bytes(ref b)) => {
                    std::str::from_utf8(b).ok().and_then(|s| s.parse().ok())
                }
                Some(
                    mysql::Value::NULL
                    | mysql::Value::Float(_)
                    | mysql::Value::Double(_)
                    | mysql::Value::Date(..)
                    | mysql::Value::Time(..),
                )
                | None => None,
            }
        })
    };

    let range_expr = if export.mode == ExportMode::Incremental {
        incremental_key_expr(export, crate::sql::dialect::SqlEngine::Mysql)
    } else {
        range_col.map(|col| crate::sql::quote_ident(crate::sql::dialect::SqlEngine::Mysql, col))
    };
    let (range_min, range_max) = range_expr
        .and_then(|expr| key_range(conn, &expr, base_query))
        .unwrap_or_default();

    let (scan_type, plan_uses_index) = access_path(conn, &effective_query);

    let catalog_index =
        index_probe_target(export, auto_pk.as_deref(), base_table).and_then(|(table, col)| {
            column_has_index_mysql(conn, crate::sql::TableName::written(table), col)
        });

    Ok(ProbeFacts {
        reading: Reading::ByMode,
        auto_pk,
        row_estimate,
        avg_row_bytes: None,
        range_min,
        range_max,
        scan_type,
        plan_uses_index,
        catalog_index,
        db_max_connections,
    })
}

fn mysql_row_get_string(row: &mysql::Row, col: &str) -> Option<String> {
    let val: Option<mysql::Value> = row.get(col);
    match val {
        Some(mysql::Value::Bytes(b)) => String::from_utf8(b).ok(),
        Some(mysql::Value::Int(v)) => Some(v.to_string()),
        Some(mysql::Value::UInt(v)) => Some(v.to_string()),
        Some(
            mysql::Value::NULL
            | mysql::Value::Float(_)
            | mysql::Value::Double(_)
            | mysql::Value::Date(..)
            | mysql::Value::Time(..),
        )
        | None => None,
    }
}

/// The name a catalog read answered; a failed read is logged and answers nothing.
fn answered(read: mysql::Result<Option<Option<String>>>) -> Option<String> {
    match read {
        Ok(name) => name.flatten(),
        Err(e) => {
            log::debug!(target: "rivet::preflight::mysql", "preflight: catalog name probe failed: {e}");
            None
        }
    }
}

/// The single-integer primary key `build_plan` auto-resolves an unset chunked `chunk_column` to.
fn single_int_pk_mysql(
    conn: &mut mysql::PooledConn,
    qualified_table: crate::sql::TableName<'_>,
) -> Option<String> {
    use mysql::prelude::Queryable;
    let (schema, table) = qualified_table.schema_and_name();
    let schema = match schema {
        Some(schema) => schema.to_string(),
        None => answered(crate::mysql::current_database(conn).map(Some)).unwrap_or_default(),
    };
    let col = answered(conn.exec_first(
        "SELECT COLUMN_NAME FROM information_schema.STATISTICS \
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND INDEX_NAME = 'PRIMARY' AND SEQ_IN_INDEX = 1",
        (&schema, &table),
    ))?;
    let composite = answered(conn.exec_first(
        "SELECT COLUMN_NAME FROM information_schema.STATISTICS \
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND INDEX_NAME = 'PRIMARY' AND SEQ_IN_INDEX = 2 \
         LIMIT 1",
        (&schema, &table),
    ));
    if composite.is_some() {
        return None;
    }
    let ty = answered(conn.exec_first(
        "SELECT DATA_TYPE FROM information_schema.COLUMNS \
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = ?",
        (&schema, &table, &col),
    ))?;
    matches!(
        ty.to_ascii_lowercase().as_str(),
        "tinyint" | "smallint" | "mediumint" | "int" | "bigint"
    )
    .then_some(col)
}

/// True when `column` is the leading key of *any* index on `table`.
fn column_has_index_mysql(
    conn: &mut mysql::PooledConn,
    qualified_table: crate::sql::TableName<'_>,
    column: &str,
) -> Option<bool> {
    use mysql::prelude::Queryable;
    let (schema_opt, table) = qualified_table.schema_and_name();
    let sql = match &schema_opt {
        Some(_) => {
            "SELECT 1 FROM information_schema.statistics \
                    WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = ? \
                      AND SEQ_IN_INDEX = 1 AND INDEX_TYPE = 'BTREE' LIMIT 1"
        }
        None => {
            "SELECT 1 FROM information_schema.statistics \
                 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_NAME = ? \
                   AND SEQ_IN_INDEX = 1 AND INDEX_TYPE = 'BTREE' LIMIT 1"
        }
    };
    let res: mysql::Result<Option<u8>> = match &schema_opt {
        Some(schema) => conn.exec_first(sql, (schema, &table, column)),
        None => conn.exec_first(sql, (&table, column)),
    };
    match res {
        Ok(row) => Some(row.is_some()),
        Err(e) => {
            log::debug!(
                target: "rivet::preflight::mysql","preflight: btree index probe failed for {qualified_table}.{column}: {e}");
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::mysql::preflight;

    #[test]
    fn the_schema_verdict_codes_a_missing_table_and_names_the_other_schema_errors() {
        use crate::config::ExportConfig;
        let orders = ExportConfig {
            table: Some("orders".to_string()),
            ..crate::config::sample_export("orders")
        };
        let server = |code: u16, message: &str| {
            mysql::Error::MySqlError(mysql::MySqlError {
                state: "HY000".to_string(),
                message: message.to_string(),
                code,
            })
        };
        let missing = preflight::mysql_schema_error(
            server(1146, "Table 'rivet.orders' doesn't exist"),
            &orders,
        )
        .expect("a missing table is a verdict");
        assert_eq!(
            crate::error::error_code(&missing),
            Some("RIVET_SOURCE_TABLE_NOT_FOUND"),
            "{missing:#}"
        );
        assert!(
            format!("{missing:#}").contains("(`table: orders`)"),
            "{missing:#}"
        );
        for (code, message) in [
            (1054, "Unknown column 'totl' in 'field list'"),
            (
                1142,
                "SELECT command denied to user 'reader'@'%' for table 'orders'",
            ),
            (1064, "You have an error in your SQL syntax"),
        ] {
            let err = preflight::mysql_schema_error(server(code, message), &orders)
                .unwrap_or_else(|| panic!("MySQL error {code} is a schema verdict"));
            let text = format!("{err:#}");
            assert!(
                text.starts_with(&format!("preflight: {message} (MySQL error {code})."))
                    && crate::error::error_code(&err) == Some("RIVET_SOURCE_QUERY_FAILED"),
                "{text}"
            );
        }
        assert!(
            preflight::mysql_schema_error(server(1213, "Deadlock found"), &orders).is_none(),
            "an operational error stays fail-soft"
        );
    }

    #[test]
    fn table_shortcut_resolves_to_real_table_not_select_one() {
        let mut export = crate::config::sample_export("orders");
        export.query = None;
        export.table = Some("orders".into());
        let base = export
            .resolve_query(std::path::Path::new(""), None)
            .expect("table shortcut resolves");
        assert_eq!(base, "SELECT * FROM orders");
        assert_ne!(base, "SELECT 1");
    }

    #[test]
    fn inline_query_form_is_left_untouched() {
        let mut export = crate::config::sample_export("custom");
        export.table = None;
        export.query = Some("SELECT id FROM orders WHERE id > 0".into());
        let base = export
            .resolve_query(std::path::Path::new(""), None)
            .expect("inline query resolves");
        assert_eq!(base, "SELECT id FROM orders WHERE id > 0");
    }
}
