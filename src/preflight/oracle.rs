//! Oracle preflight diagnostics for `rivet check` / `rivet plan` (the MSSQL module's shape.

use super::ExportDiagnostic;
use super::analysis::*;
use super::cursor_expr::incremental_key_expr;
use super::postgres::table_from_simple_query;
use super::schema_error::PreflightSchemaError;
use crate::config::{ExportConfig, ExportMode, SourceType, TlsConfig};
use crate::error::Result;
use crate::source::Source;
use crate::source::oracle::OracleSource;
use crate::sql::strip_select_star_from;

/// Connect once and build one [`ExportDiagnostic`] per export.
pub(super) fn check_oracle(
    url: &str,
    tls: Option<&TlsConfig>,
    exports: &[&ExportConfig],
    grants: bool,
) -> Result<Vec<ExportDiagnostic>> {
    let mut conn = OracleSource::connect_with_tls(url, tls)?;
    super::collect_diagnostics(exports, |export| diagnose_oracle(&mut conn, export, grants))
}

/// [`check_oracle`] of the planned `described` exports, then the refusal `run` raises for a `mode: cdc` table of the declared `exports` that LogMiner cannot mine.
pub(super) fn check_oracle_cdc(
    url: &str,
    tls: Option<&TlsConfig>,
    exports: &[&ExportConfig],
    described: &[&ExportConfig],
    grants: bool,
) -> Result<Vec<ExportDiagnostic>> {
    vetted_after_diagnosis(
        || check_oracle(url, tls, described, grants),
        || refuse_uncapturable_cdc_tables(url, tls, exports),
    )
}

/// What `diagnose` returns unless it refuses; then the refusal of `vet`, so a grants refusal still comes first.
fn vetted_after_diagnosis<T>(
    diagnose: impl FnOnce() -> Result<T>,
    vet: impl FnOnce() -> Result<()>,
) -> Result<T> {
    let diagnosed = diagnose()?;
    vet()?;
    Ok(diagnosed)
}

/// Refuse, by the code `run` raises, a table a `mode: cdc` export of `exports` captures that LogMiner cannot mine.
fn refuse_uncapturable_cdc_tables(
    url: &str,
    tls: Option<&TlsConfig>,
    exports: &[&ExportConfig],
) -> Result<()> {
    let tables: Vec<String> = exports
        .iter()
        .filter(|e| super::type_report::is_stream(e))
        .flat_map(|e| crate::config::cdc_captured_tables(e))
        .collect();
    if tables.is_empty() {
        return Ok(());
    }
    crate::source::oracle::cdc::refuse_uncapturable_tables(url, tls, &tables)
}

/// Diagnose a single export without printing — used by `rivet plan`.
pub(super) fn diagnose_export_oracle(
    url: &str,
    tls: Option<&TlsConfig>,
    export: &ExportConfig,
    grants: bool,
) -> Result<ExportDiagnostic> {
    let mut conn = OracleSource::connect_with_tls(url, tls)?;
    diagnose_oracle(&mut conn, export, grants)
}

fn scalar_i64(conn: &mut OracleSource, sql: &str, what: &str) -> Option<i64> {
    match conn.query_scalar(sql) {
        Ok(v) => v.and_then(|s| s.trim().parse::<i64>().ok()),
        Err(e) => {
            log::debug!("preflight: oracle {what} probe failed: {e:#}");
            None
        }
    }
}

/// The `columns_from: grants` projection of a `table:`; `readable` reads it and refuses by code when the account may read none.
fn grants_projection(
    export: &ExportConfig,
    grants: bool,
    readable: impl FnOnce(&str) -> Result<String>,
) -> Result<Option<String>> {
    let Some(table) = export.table.as_ref().filter(|_| grants) else {
        return Ok(None);
    };
    readable(table).map(Some)
}

fn diagnose_oracle(
    conn: &mut OracleSource,
    export: &ExportConfig,
    grants: bool,
) -> Result<ExportDiagnostic> {
    let projection = grants_projection(export, grants, |table| {
        crate::source::oracle::column_grants::readable_relation(conn, table)
            .map(|(_, _, readable)| readable.select)
    })?;
    let base_query = match projection {
        Some(select) => select,
        None => resolve_preflight_base_query(export),
    };
    let base_query = base_query.as_str();
    if let Some(fail) = conn
        .parses(base_query)
        .err()
        .and_then(|e| oracle_schema_verdict(e, export))
    {
        return Err(fail);
    }

    override_case_fail_oracle(conn, export, base_query)?;

    let base_table_owned = strip_select_star_from(base_query)
        .map(std::borrow::Cow::Borrowed)
        .or_else(|| table_from_simple_query(base_query));
    let base_table = base_table_owned.as_deref();
    let whole_table = strip_select_star_from(base_query);
    let unfiltered_table = whole_table_relation(base_table, base_query);
    for col in key_columns(export) {
        if let Some(fail) = key_column_fail_oracle(conn, base_query, base_table, col) {
            return Err(fail);
        }
    }

    let auto_pk: Option<String> = auto_pk_probe_target(export, base_table).and_then(|t| {
        crate::source::Source::introspect_for_chunking(conn, t)
            .ok()
            .and_then(|i| i.single_int_pk)
    });
    let range_col = preflight_range_col_resolved(export, auto_pk.as_deref());

    let row_estimate = unfiltered_table.and_then(|t| {
        let (owner, table) = crate::sql::oracle_catalog_preds(t);
        scalar_i64(
            conn,
            &format!(
                "SELECT num_rows FROM all_tables WHERE owner = {owner} AND table_name = {table}"
            ),
            "row-estimate",
        )
        .map(|n| n.max(0))
    });
    let avg_row_bytes = unfiltered_table.and_then(|t| {
        let (owner, table) = crate::sql::oracle_catalog_preds(t);
        scalar_i64(
            conn,
            &format!(
                "SELECT avg_row_len FROM all_tables WHERE owner = {owner} AND table_name = {table}"
            ),
            "row-width",
        )
        .filter(|n| *n > 0)
    });

    let (range_min, range_max) = if export.mode == ExportMode::Incremental {
        match incremental_key_expr(export, SourceType::Oracle) {
            Some(expr) => range_min_max_oracle(conn, base_query, whole_table, &expr),
            None => (None, None),
        }
    } else if let Some(col) = range_col {
        let expr = crate::sql::quote_ident(SourceType::Oracle, col);
        range_min_max_oracle(conn, base_query, whole_table, &expr)
    } else {
        (None, None)
    };

    let catalog_index = index_probe_target(export, auto_pk.as_deref(), base_table)
        .and_then(|(table, col)| column_has_index_oracle(conn, table, col));
    let db_max_connections = conn
        .query_scalar("SELECT value FROM v$parameter WHERE name = 'processes'")
        .ok()
        .flatten()
        .and_then(|s| s.trim().parse::<u32>().ok())
        .filter(|&n| n > 0);

    Ok(assemble_diagnostic(
        export,
        ProbeFacts {
            auto_pk,
            row_estimate,
            avg_row_bytes,
            range_min,
            range_max,
            scan_type: None,
            plan_uses_index: false,
            catalog_index,
            db_max_connections,
        },
    ))
}

/// The preflight's verdict on a failed parse.
fn oracle_schema_verdict(e: anyhow::Error, export: &ExportConfig) -> Option<anyhow::Error> {
    if crate::source::names_a_missing_relation(&e) {
        return Some(crate::source::code_a_missing_relation(
            e,
            &export.name,
            export.table.as_deref(),
            export.query.as_deref(),
        ));
    }
    if !format!("{e:#}").contains("ORA-00904") {
        return None;
    }
    Some(
        PreflightSchemaError::new(
            "a column in the export's query does not exist",
            "ORA-00904".to_string(),
        )
        .into_error(),
    )
}

/// Refuse a `columns:` key spelled in another case than the result column it means, as the run does.
fn override_case_fail_oracle(
    conn: &mut OracleSource,
    export: &ExportConfig,
    base_query: &str,
) -> Result<()> {
    let all = crate::plan::parse_column_overrides_pub(&export.columns, &export.name)?;
    let keys: Vec<String> = crate::types::overrides_for_unit(&all, export.table.as_deref())
        .into_keys()
        .collect();
    if keys.is_empty() {
        return Ok(());
    }
    let mappings = conn.type_mappings(base_query, &Default::default())?;
    let names: Vec<&str> = mappings.iter().map(|m| m.column_name.as_str()).collect();
    crate::types::refuse_override_case_miss(&keys, &names)
}

/// The columns the export's strategy pages or tracks by, as written in the config.
fn key_columns(export: &ExportConfig) -> Vec<&str> {
    let chunk_key = export.chunk_by_key.iter().flat_map(|k| k.columns());
    export
        .chunk_column
        .iter()
        .chain(chunk_key)
        .chain(&export.cursor_column)
        .chain(&export.cursor_fallback_column)
        .map(String::as_str)
        .collect()
}

/// A strategy column the result does not have is a loud error that says why, from the catalog.
fn key_column_fail_oracle(
    conn: &mut OracleSource,
    base_query: &str,
    base_table: Option<&str>,
    col: &str,
) -> Option<anyhow::Error> {
    let quoted = crate::sql::quote_ident(SourceType::Oracle, col);
    let probe = format!("SELECT {quoted} FROM ({base_query}) \"_rivet_probe\"");
    let e = conn.parses(&probe).err()?;
    if !format!("{e:#}").contains("ORA-00904") {
        return None;
    }
    let catalog = base_table.and_then(|t| catalog_column(conn, t, col));
    Some(
        PreflightSchemaError::new(
            unknown_key_column_detail(col, catalog.as_ref()),
            "ORA-00904".to_string(),
        )
        .into_error(),
    )
}

/// The table's column spelled like `col` in any case: `(real name, invisible)`.
fn catalog_column(conn: &mut OracleSource, table: &str, col: &str) -> Option<(String, bool)> {
    let (owner, name) = crate::sql::oracle_catalog_preds(table);
    let sql = format!(
        "SELECT column_name, hidden_column FROM all_tab_cols WHERE owner = {owner} \
         AND table_name = {name} AND UPPER(column_name) = UPPER('{}') AND user_generated = 'YES'",
        col.replace('\'', "''")
    );
    let row = conn.query_rows(&sql).ok()?.into_iter().next()?;
    Some((row.first()?.clone()?, row.get(1)?.as_deref() == Some("YES")))
}

/// Why a strategy column was not found, given what the catalog holds under that name.
fn unknown_key_column_detail(col: &str, catalog: Option<&(String, bool)>) -> String {
    match catalog {
        Some((_, true)) => format!(
            "column '{col}' is INVISIBLE, and `table:` reads SELECT *, which leaves invisible \
             columns out — list the columns, including it, in a `query:`"
        ),
        Some((real, false)) if real != col => format!(
            "column '{col}' is not in the export's result; Oracle names match exactly and this \
             one is spelled '{real}'"
        ),
        _ => format!("column '{col}' is not in the export's result"),
    }
}

/// `MIN`/`MAX` of `expr` over the export's rows, as display text.
fn range_bound_sql(agg: &str, expr: &str, from: &str) -> String {
    format!("SELECT TO_CHAR({agg}({expr})) AS rivet_agg FROM {from}")
}

fn range_min_max_oracle(
    conn: &mut OracleSource,
    base_query: &str,
    base_table: Option<&str>,
    expr: &str,
) -> (Option<String>, Option<String>) {
    let from = match base_table {
        Some(t) => t.to_string(),
        None => format!("({base_query}) \"_rivet\""),
    };
    let mut bound = |agg: &str| {
        conn.query_scalar(&range_bound_sql(agg, expr, &from))
            .inspect_err(|e| log::debug!("preflight: oracle range probe on '{expr}' failed: {e:#}"))
            .ok()
            .flatten()
            .filter(|s| !s.is_empty())
    };
    let lo = bound("MIN");
    (lo, bound("MAX"))
}

/// `Some(true)` when `column` leads some index on `table`, `Some(false)` when the probe ran and found none, `None` when it could not run.
fn column_has_index_oracle(conn: &mut OracleSource, qualified: &str, column: &str) -> Option<bool> {
    scalar_i64(conn, &index_probe_sql(qualified, column), "index").map(|n| n > 0)
}

/// Count of indexes led by `column` on `qualified`, both names folded as Oracle resolves them.
fn index_probe_sql(qualified: &str, column: &str) -> String {
    let (owner, table) = crate::sql::oracle_catalog_preds(qualified);
    let col = crate::sql::oracle_catalog_name(column).replace('\'', "''");
    format!(
        "SELECT COUNT(*) FROM all_ind_columns WHERE table_owner = {owner} \
         AND table_name = {table} AND column_position = 1 AND column_name = '{col}'"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_schema_verdict_codes_a_missing_relation_and_names_a_missing_column() {
        let orders = ExportConfig {
            table: Some("ORDERS".to_string()),
            ..crate::config::sample_export("orders")
        };
        let parse = |text: &str| {
            crate::error::coded(
                crate::error::codes::SOURCE_QUERY_FAILED,
                format!("oracle: OracleError {{ code: 0, message: \"{text}\" }}"),
            )
        };
        let missing = oracle_schema_verdict(
            parse("ORA-00942: table or view \"RIVET\".\"ORDERS\" does not exist"),
            &orders,
        )
        .expect("a missing relation is a verdict");
        assert_eq!(
            crate::error::error_code(&missing),
            Some("RIVET_SOURCE_TABLE_NOT_FOUND"),
            "{missing:#}"
        );
        assert!(
            format!("{missing:#}").contains("(`table: ORDERS`)"),
            "{missing:#}"
        );
        let column =
            oracle_schema_verdict(parse("ORA-00904: \"TOTL\": invalid identifier"), &orders)
                .expect("a missing column is a verdict");
        let text = format!("{column:#}");
        assert!(
            text.starts_with(
                "preflight: a column in the export's query does not exist (ORA-00904)."
            ) && crate::error::error_code(&column) == Some("RIVET_SOURCE_QUERY_FAILED"),
            "{text}"
        );
        assert!(
            oracle_schema_verdict(parse("ORA-12541: TNS:no listener"), &orders).is_none(),
            "anything else stays fail-soft"
        );
    }

    #[test]
    fn the_index_probe_folds_an_unquoted_column_like_oracle_does() {
        assert!(
            index_probe_sql("ext_order_keyed", "order_id").ends_with("column_name = 'ORDER_ID'")
        );
        assert!(index_probe_sql("t", "\"MiXed\"").ends_with("column_name = 'MiXed'"));
    }

    #[test]
    fn each_range_bound_is_its_own_single_aggregate_statement() {
        let min = range_bound_sql("MIN", "\"ID\"", "ORDERS");
        assert_eq!(min, "SELECT TO_CHAR(MIN(\"ID\")) AS rivet_agg FROM ORDERS");
        assert!(!min.contains("MAX"));
    }

    #[test]
    fn every_strategy_column_the_config_names_is_probed() {
        let mut e = crate::config::sample_export("x");
        assert!(key_columns(&e).is_empty());
        e.chunk_column = Some("C".into());
        e.chunk_by_key = Some("K".into());
        e.cursor_column = Some("U".into());
        e.cursor_fallback_column = Some("F".into());
        assert_eq!(key_columns(&e), vec!["C", "K", "U", "F"]);
    }

    #[test]
    fn an_unknown_key_column_says_why_from_the_catalog() {
        let real = ("ID".to_string(), false);
        assert!(unknown_key_column_detail("id", Some(&real)).ends_with("spelled 'ID'"));
        let lower = ("updated_at".to_string(), false);
        assert!(
            unknown_key_column_detail("UPDATED_AT", Some(&lower)).ends_with("spelled 'updated_at'")
        );
        let hidden = ("K".to_string(), true);
        assert!(unknown_key_column_detail("K", Some(&hidden)).contains("is INVISIBLE"));
        assert_eq!(
            unknown_key_column_detail("NOPE", None),
            "column 'NOPE' is not in the export's result"
        );
    }

    const UNREACHABLE: &str = "oracle://u:p@127.0.0.1:1/XE";

    #[test]
    fn the_grants_projection_is_the_readable_select_of_a_table_export_only_under_grants() {
        let orders = ExportConfig {
            table: Some("rivet.orders".to_string()),
            ..crate::config::sample_export("orders")
        };
        let seen = std::cell::RefCell::new(Vec::new());
        let readable = |t: &str| -> Result<String> {
            seen.borrow_mut().push(t.to_string());
            Ok(format!("SELECT \"ID\" FROM \"RIVET\".\"{t}\""))
        };
        let on = grants_projection(&orders, true, readable).unwrap();
        assert_eq!(
            on.as_deref(),
            Some("SELECT \"ID\" FROM \"RIVET\".\"rivet.orders\"")
        );
        assert_eq!(*seen.borrow(), vec!["rivet.orders".to_string()]);
        assert_eq!(grants_projection(&orders, false, readable).unwrap(), None);
        let query_only = ExportConfig {
            table: None,
            query: Some("SELECT 1 FROM dual".to_string()),
            ..crate::config::sample_export("q")
        };
        assert_eq!(
            grants_projection(&query_only, true, readable).unwrap(),
            None
        );
        assert_eq!(
            seen.borrow().len(),
            1,
            "no catalog read outside a grants table export"
        );
    }

    #[test]
    fn a_refusal_of_the_readable_read_is_the_projection_error_unchanged() {
        let orders = ExportConfig {
            table: Some("orders".to_string()),
            ..crate::config::sample_export("orders")
        };
        let err = grants_projection(&orders, true, |_| {
            crate::rivet_bail!(
                crate::error::codes::SOURCE_COLUMNS_UNREADABLE,
                "oracle: nothing readable"
            )
        })
        .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_COLUMNS_UNREADABLE", 1);
    }

    /// The CDC table vetting of `check` connects only for a `mode: cdc` export, and an unreachable source refuses it.
    #[test]
    fn the_cdc_table_vetting_reads_the_catalog_only_for_a_stream_export() {
        let batch = ExportConfig {
            table: Some("orders".to_string()),
            ..crate::config::sample_export("orders")
        };
        let stream = ExportConfig {
            mode: ExportMode::Cdc,
            ..batch.clone()
        };
        refuse_uncapturable_cdc_tables(UNREACHABLE, None, &[&batch]).expect("a batch export");
        let err = refuse_uncapturable_cdc_tables(UNREACHABLE, None, &[&batch, &stream])
            .expect_err("a stream export connects");
        assert!(!format!("{err:#}").is_empty());
        let err = check_oracle_cdc(UNREACHABLE, None, &[&stream], &[&stream], false)
            .err()
            .expect("check of a stream export reaches the source");
        assert!(!format!("{err:#}").is_empty());
    }

    /// `check` of a stream export over an XMLTYPE column stops with the code and the text of the run, after the diagnosis and not before it.
    #[test]
    fn check_refuses_an_xmltype_table_by_the_runs_code_after_the_diagnosis_refusal() {
        let xmltype = crate::source::oracle::cdc::catalog_column(&[
            None,
            None,
            Some("V".into()),
            Some("XMLTYPE".into()),
            Some("NO".into()),
            Some("NO".into()),
        ]);
        let vet = || crate::source::oracle::cdc::refuse_unmineable("RIVET", "T", &[xmltype], 19);
        let err = vetted_after_diagnosis(|| Ok(Vec::<u8>::new()), vet)
            .expect_err("an XMLTYPE table is refused");
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_TABLE_UNSUPPORTED", 1);
        assert!(format!("{err:#}").contains("V XMLTYPE"), "{err:#}");
        let vetted = std::cell::Cell::new(0);
        let grants_refusal = vetted_after_diagnosis(
            || -> Result<()> {
                crate::rivet_bail!(
                    crate::error::codes::SOURCE_COLUMNS_UNREADABLE,
                    "oracle: nothing readable"
                )
            },
            || {
                vetted.set(vetted.get() + 1);
                Ok(())
            },
        )
        .expect_err("the diagnosis refuses first");
        crate::error::assert_coded(&grants_refusal, "RIVET_SOURCE_COLUMNS_UNREADABLE", 1);
        let delivered = vetted_after_diagnosis(
            || Ok(vec![7u8]),
            || {
                vetted.set(vetted.get() + 1);
                Ok(())
            },
        )
        .expect("a capturable table");
        assert_eq!((delivered, vetted.get()), (vec![7u8], 1));
    }

    #[test]
    fn check_oracle_reports_a_source_it_cannot_reach_instead_of_an_empty_verdict() {
        let orders = ExportConfig {
            table: Some("orders".to_string()),
            ..crate::config::sample_export("orders")
        };
        for grants in [false, true] {
            let err = check_oracle(UNREACHABLE, None, &[&orders], grants)
                .err()
                .unwrap_or_else(|| panic!("grants={grants}: an unreachable source was reported"));
            assert!(!format!("{err:#}").is_empty(), "grants={grants}");
        }
    }
}
