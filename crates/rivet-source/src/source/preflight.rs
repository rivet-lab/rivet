//! What a preflight probe asks one engine about an export, and the facts it answers with; the verdict over them is `rivet-plan`'s.

use crate::config::{
    Config, ExportConfig, ExportMode, IncrementalCursorMode, MongoConfig, TlsConfig,
};
use crate::error::Result;
use crate::source::Source;
use crate::source::cdc::PositionStore;
use crate::source::engine_interface::SourceLink;
use crate::sql::dialect::SqlEngine;
use crate::sql::{Statement, quote_ident};
use crate::tuning::StatementLimits;

/// The source a preflight probe connects to, its URL resolved.
#[derive(Clone, Copy)]
pub struct ProbedSource<'a> {
    pub link: SourceLink<'a>,
    pub mongo: Option<&'a MongoConfig>,
    /// Whether `columns_from: grants` narrows each `table:` to the columns the account may read.
    pub grants: bool,
}

/// One engine's open preflight probe.
pub trait ExportProbe {
    /// What the engine's catalog and plan answer about `export` within `limits`, or its refusal of what the export reads.
    fn facts(&mut self, export: &ExportConfig, limits: StatementLimits) -> Result<ProbeFacts>;

    /// The connection the probe asked over, for the next question; `None` when it opened none.
    fn into_source(self: Box<Self>) -> Option<Box<dyn Source>>;
}

/// One `rivet doctor` probe result.
#[derive(Debug, Clone, serde::Serialize)]
pub struct DoctorCheck {
    pub name: String,
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
}

impl DoctorCheck {
    /// A probe result from its four fields.
    pub fn new(name: String, ok: bool, detail: Option<String>, hint: Option<String>) -> Self {
        Self {
            name,
            ok,
            detail,
            hint,
        }
    }
}

/// The hint for a checkpoint the run refuses: restore it, or recover in the order that loses nothing.
pub fn restore_or_recover() -> String {
    format!(
        "restore it, or: {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// `bytes` as MiB with one decimal.
pub fn mib(bytes: i64) -> String {
    let high = f64::from(i32::try_from(bytes >> 32).unwrap_or_default());
    let low = f64::from(u32::try_from(bytes & 0xFFFF_FFFF).unwrap_or_default());
    format!(
        "{:.1} MiB",
        (high * 4_294_967_296.0 + low) / (1024.0 * 1024.0)
    )
}

/// An engine's advisory for an account that extracts but may not read its harm metrics.
#[derive(Clone, Copy)]
pub struct HarmNote {
    /// Whether the account at a resolved `url` may read them; `None` when that cannot be asked.
    pub sample: fn(&str, Option<&TlsConfig>) -> Option<bool>,
    /// The line `rivet doctor` prints when it may not.
    pub text: &'static str,
}

/// Where the stream of each export keeps its position.
pub type PositionOf<'a> = &'a dyn Fn(&ExportConfig) -> Box<dyn PositionStore + 'a>;

/// What `rivet doctor` asks one engine; the engine assembly hands it out by `SourceType`.
pub trait EngineDoctor: Sync {
    /// Prove the account at a resolved `url` can connect and be asked something.
    fn check_source_auth(
        &self,
        url: &str,
        tls: Option<&TlsConfig>,
        mongo: Option<&MongoConfig>,
    ) -> Result<()>;

    /// The harm-metrics advisory of this engine; `None` on an engine that has none.
    fn harm_permission_note(&self) -> Option<HarmNote>;

    /// Push the checks of `exports`, this engine's change-data-capture exports, onto `checks`, each with its position read from `position_of`; those pushed before an error stay.
    fn cdc_health_checks(
        &self,
        config: &Config,
        url: &str,
        exports: &[&ExportConfig],
        position_of: PositionOf<'_>,
        checks: &mut Vec<DoctorCheck>,
    ) -> Result<()>;
}

/// How an engine reads an export.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reading {
    /// By the strategy the export's mode names.
    ByMode,
    /// The whole collection, paged by `_id` when a page size is set.
    WholeCollection { page_size: Option<usize> },
}

/// What one engine's catalog/plan probes ANSWERED about an export.
pub struct ProbeFacts {
    /// How the engine reads the export.
    pub reading: Reading,
    /// The single-integer PK the planner would auto-resolve an unset chunked `chunk_column` to (`build_plan`).
    pub auto_pk: Option<String>,
    /// Scan-free row estimate (PG EXPLAIN `rows=`, MySQL EXPLAIN `rows`, MSSQL `sys.partitions`).
    pub row_estimate: Option<i64>,
    /// Average bytes per row, where the engine has a figure worth trusting.
    pub avg_row_bytes: Option<i64>,
    /// MIN/MAX of the incremental key expression or the range column, as text.
    pub range_min: Option<String>,
    pub range_max: Option<String>,
    /// Human-readable access-path description from the query plan (`Seq Scan`, `range using PRIMARY`).
    pub scan_type: Option<String>,
    /// Did the plan for the BASE query use an index?
    pub plan_uses_index: bool,
    /// Is the read column the leading key of an index on the base table, per the CATALOG?
    pub catalog_index: Option<bool>,
    /// The server's configured connection cap, for the parallelism check.
    pub db_max_connections: Option<u32>,
}

/// The column the run actually SEEKS / RANGES / WINDOWS on.
fn preflight_range_col(export: &ExportConfig) -> Option<&str> {
    export
        .chunk_column
        .as_deref()
        .or(export.chunk_key_lead())
        .or(export.read_cursor())
        .or(export.time_column.as_deref())
}

/// [`preflight_range_col`] plus the planner's AUTO-RESOLUTION.
pub fn preflight_range_col_resolved<'a>(
    export: &'a ExportConfig,
    auto_pk: Option<&'a str>,
) -> Option<&'a str> {
    preflight_range_col(export).or(auto_resolved_chunk_pk(export, auto_pk))
}

/// The single-int PK a chunked export auto-resolves to.
pub fn auto_resolved_chunk_pk<'a>(
    export: &'a ExportConfig,
    auto_pk: Option<&'a str>,
) -> Option<&'a str> {
    if should_auto_resolve_chunk_pk(export) {
        auto_pk
    } else {
        None
    }
}

/// Does `build_plan` auto-resolve this export's chunk column to the single-integer PK?
fn should_auto_resolve_chunk_pk(export: &ExportConfig) -> bool {
    export.mode == ExportMode::Chunked
        && export.chunk_column.is_none()
        && export.chunk_by_key.is_none()
}

/// Does this strategy read on an indexed key the catalog probe should confirm?
fn strategy_probes_index(export: &ExportConfig) -> bool {
    matches!(
        export.mode,
        ExportMode::Chunked | ExportMode::Incremental | ExportMode::TimeWindow
    ) || export.chunk_by_key.is_some()
}

/// The base relation the catalog probes key on, for the PG/MySQL diagnostics.
pub fn preflight_base_table<'a>(
    engine: SqlEngine,
    export: &'a ExportConfig,
    base_query: &str,
) -> Option<std::borrow::Cow<'a, str>> {
    if let Some(table) = export.table.as_deref() {
        return Some(std::borrow::Cow::Borrowed(table));
    }
    let read = crate::sql::shared_text(engine, base_query);
    let table = crate::sql::table_from_simple_query(&read)?;
    Some(std::borrow::Cow::Owned(table.into_owned()))
}

/// Whether a single-table query returns every row of its table (no filter, grouping, set, join or row cap).
fn reads_every_row(query: &str) -> bool {
    let q = format!(
        " {} ",
        query
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .to_lowercase()
    );
    ![
        " where ",
        " group by ",
        " having ",
        " union ",
        " intersect ",
        " except ",
        " minus ",
        " join ",
        " distinct ",
        " top ",
        " top(",
        " offset ",
        " fetch ",
        " connect by ",
        " sample",
        " tablesample",
        " partition (",
        " partition(",
        " subpartition",
        " apply ",
        " pivot ",
        " pivot(",
        " unpivot",
        " as of ",
        " for system_time",
        "@",
    ]
    .iter()
    .any(|kw| q.contains(kw))
}

/// `base_table` when the query reads all of it, so catalog stats and bare-table MIN/MAX describe the export.
pub fn whole_table_relation<'a>(base_table: Option<&'a str>, base_query: &str) -> Option<&'a str> {
    base_table.filter(|_| reads_every_row(base_query))
}

/// The table an engine runs its single-int-PK probe against.
pub fn auto_pk_probe_target<'a>(
    export: &ExportConfig,
    base_table: Option<&'a str>,
) -> Option<&'a str> {
    if should_auto_resolve_chunk_pk(export) {
        base_table
    } else {
        None
    }
}

/// The `(table, column)` an engine runs its leading-key index probe against.
pub fn index_probe_target<'a>(
    export: &'a ExportConfig,
    auto_pk: Option<&'a str>,
    base_table: Option<&'a str>,
) -> Option<(&'a str, &'a str)> {
    if !strategy_probes_index(export) {
        return None;
    }
    let col = preflight_range_col_resolved(export, auto_pk)?;
    Some((base_table?, col))
}

/// Resolve the base query the runner will issue, for the preflight probes.
pub fn resolve_preflight_base_query(export: &ExportConfig) -> Statement {
    match export.resolve_query(std::path::Path::new(""), None) {
        Ok(q) => q,
        Err(e) => {
            log::debug!(
                target: "rivet::preflight::analysis",
                "preflight: base-query resolution failed for export '{}': {e}",
                export.name
            );
            export.unresolved_query()
        }
    }
}

/// Expression used to order incremental explain queries and min/max range probes.
pub fn incremental_key_expr(export: &ExportConfig, engine: SqlEngine) -> Option<String> {
    if export.mode != ExportMode::Incremental {
        return None;
    }
    let primary = export.cursor_column.as_ref()?;
    match export.incremental_cursor_mode {
        IncrementalCursorMode::SingleColumn => Some(quote_ident(engine, primary)),
        IncrementalCursorMode::Coalesce => {
            let f = export.cursor_fallback_column.as_ref()?;
            let p = quote_ident(engine, primary);
            let fb = quote_ident(engine, f);
            Some(format!("COALESCE({p}, {fb})"))
        }
    }
}

/// A permanent, author-fixable schema error surfaced by preflight.
pub struct PreflightSchemaError {
    detail: String,
    code_label: String,
}

impl PreflightSchemaError {
    pub fn new(detail: impl Into<String>, code_label: impl Into<String>) -> Self {
        Self {
            detail: detail.into(),
            code_label: code_label.into(),
        }
    }

    /// Render to the single, shared author-facing preflight error.
    pub fn into_error(self) -> anyhow::Error {
        crate::error::coded(
            crate::error::codes::SOURCE_QUERY_FAILED,
            format!(
                "preflight: {} ({}). Check the table/column names in the export's query, \
             and that the connecting user has SELECT on them.",
                self.detail, self.code_label
            ),
        )
    }
}

#[cfg(test)]
mod tests {
    use crate::config::ExportConfig;
    use crate::source::preflight::preflight_base_table;
    use crate::source::preflight::{
        PreflightSchemaError, auto_pk_probe_target, incremental_key_expr, index_probe_target, mib,
        preflight_range_col, preflight_range_col_resolved, resolve_preflight_base_query,
        restore_or_recover, strategy_probes_index, whole_table_relation,
    };
    use crate::sql::dialect::SqlEngine;

    fn cfg(extra_yaml: &str) -> ExportConfig {
        let yaml = format!(
            "name: test\nformat: parquet\ndestination:\n  type: local\n  path: /tmp\n{extra_yaml}"
        );
        serde_yaml_ng::from_str(&yaml).expect("parse ExportConfig")
    }

    #[test]
    fn restore_or_recover_offers_the_restore_before_the_recovery_order() {
        assert_eq!(
            restore_or_recover().strip_prefix("restore it, or: "),
            Some(crate::source::cdc::checkpoint_identity::RECOVER)
        );
    }

    #[test]
    fn only_a_whole_table_read_may_borrow_the_tables_stats() {
        use crate::sql::table_from_simple_query;
        let whole = |q: &str| {
            let t = table_from_simple_query(q).map(|c| c.into_owned());
            whole_table_relation(t.as_deref(), q).map(str::to_string)
        };
        for q in [
            "SELECT * FROM dbo.orders",
            "SELECT id, amount FROM dbo.orders",
            "SELECT [id], [amount]\nFROM [dbo].[orders]",
            "SELECT \"ID\", \"NAME\"\nFROM \"RIVET\".\"ORDERS\"",
        ] {
            assert!(whole(q).is_some(), "reads every row: {q}");
        }
        for q in [
            "SELECT id, amount FROM dbo.orders WHERE tenant_id = 7",
            "SELECT TOP 100 * FROM dbo.orders",
            "SELECT TOP(100) id FROM dbo.orders",
            "SELECT DISTINCT id FROM dbo.orders",
            "SELECT id FROM dbo.orders ORDER BY id OFFSET 10 ROWS",
            "SELECT a FROM t FETCH FIRST 5 ROWS ONLY",
            "SELECT id FROM dbo.orders TABLESAMPLE (10 PERCENT)",
            "SELECT id, count(*) FROM dbo.orders GROUP BY id",
            "SELECT * FROM sales PARTITION (p2024)",
            "SELECT * FROM sales SUBPARTITION (sp1)",
            "SELECT o.* FROM dbo.orders o CROSS APPLY dbo.f(o.id) x",
            "SELECT o.* FROM dbo.orders o OUTER APPLY dbo.f(o.id) x",
            "SELECT * FROM sales AS OF TIMESTAMP SYSTIMESTAMP",
            "SELECT * FROM dbo.orders FOR SYSTEM_TIME ALL",
            "SELECT * FROM sales@remote_db",
        ] {
            assert!(
                table_from_simple_query(q).is_some(),
                "probe relation still resolves: {q}"
            );
            assert_eq!(whole(q), None, "a subset must not borrow table stats: {q}");
        }
    }

    #[test]
    fn an_auto_resolved_pk_is_the_range_column_only_where_the_config_names_none() {
        let e = cfg("mode: chunked\ntable: orders\n");
        assert_eq!(preflight_range_col(&e), None);
        assert_eq!(preflight_range_col_resolved(&e, Some("id")), Some("id"));
        let e2 = cfg("mode: chunked\ntable: orders\nchunk_column: created_at\n");
        assert_eq!(
            preflight_range_col_resolved(&e2, Some("id")),
            Some("created_at")
        );
        let e3 = cfg("mode: incremental\ncursor_column: updated_at\n");
        assert_eq!(
            preflight_range_col_resolved(&e3, Some("id")),
            Some("updated_at")
        );
    }

    /// The probed table is the export's `table:`, else the one its query reads as the engine reads it.
    #[test]
    fn the_probed_table_is_the_one_the_engine_reads() {
        let of = |yaml: &str, query: &str| {
            preflight_base_table(SqlEngine::Mysql, &cfg(yaml), query).map(|t| t.into_owned())
        };
        let query = "SELECT id # it's from low w\nFROM orders";
        assert_eq!(of("mode: full\n", query).as_deref(), Some("orders"));
        assert_eq!(of("table: t\nmode: full\n", query).as_deref(), Some("t"));
        assert_eq!(of("mode: full\n", "SELECT 1"), None);
    }

    #[test]
    fn preflight_range_col_resolves_every_read_strategy() {
        assert_eq!(
            preflight_range_col(&cfg("mode: chunked\nchunk_column: id\n")),
            Some("id"),
            "range chunk reads on chunk_column"
        );
        assert_eq!(
            preflight_range_col(&cfg("mode: chunked\nchunk_by_key: uuid\n")),
            Some("uuid"),
            "keyset reads on chunk_by_key"
        );
        assert_eq!(
            preflight_range_col(&cfg("mode: incremental\ncursor_column: updated_at\n")),
            Some("updated_at"),
            "incremental reads on cursor_column"
        );
        assert_eq!(
            preflight_range_col(&cfg("mode: time_window\ntime_column: ts\ndays_window: 7\n")),
            Some("ts"),
            "time_window reads on time_column — the arm the roast found missing"
        );
        let stray = "mode: time_window\ntime_column: ts\ndays_window: 7\ncursor_column: u\n";
        assert_eq!(preflight_range_col(&cfg(stray)), Some("ts"));
        assert_eq!(
            preflight_range_col(&cfg("mode: full\ncursor_column: u\n")),
            None
        );
    }

    #[test]
    fn strategy_probes_index_gates_every_read_strategy_but_full() {
        assert!(
            strategy_probes_index(&cfg("mode: time_window\ntime_column: ts\ndays_window: 7\n")),
            "time_window issues WHERE ts >= window_start on a btree — must probe the index"
        );
        assert!(strategy_probes_index(&cfg(
            "mode: chunked\nchunk_by_key: id\n"
        )));
        assert!(strategy_probes_index(&cfg(
            "mode: chunked\nchunk_column: id\n"
        )));
        assert!(strategy_probes_index(&cfg(
            "mode: incremental\ncursor_column: c\n"
        )));
        assert!(
            !strategy_probes_index(&cfg("mode: full\n")),
            "a plain full scan reads no indexed key — must NOT probe"
        );
    }

    #[test]
    fn index_probe_target_names_the_column_every_read_strategy_reads_on() {
        let t = Some("orders");
        assert_eq!(
            index_probe_target(&cfg("mode: chunked\nchunk_column: id\n"), None, t),
            Some(("orders", "id"))
        );
        assert_eq!(
            index_probe_target(&cfg("mode: chunked\nchunk_by_key: uuid\n"), None, t),
            Some(("orders", "uuid")),
            "keyset probes its seek key, not the absent chunk_column"
        );
        assert_eq!(
            index_probe_target(
                &cfg("mode: time_window\ntime_column: ts\ndays_window: 7\n"),
                None,
                t
            ),
            Some(("orders", "ts"))
        );
        assert_eq!(
            index_probe_target(&cfg("mode: chunked\n"), Some("id"), t),
            Some(("orders", "id")),
            "an auto-resolved chunk PK is the column the run ranges on — probe THAT"
        );
        assert_eq!(
            index_probe_target(&cfg("mode: full\n"), None, t),
            None,
            "a plain full scan reads no indexed key — no probe to run"
        );
        assert_eq!(
            index_probe_target(&cfg("mode: chunked\nchunk_column: id\n"), None, None),
            None,
            "an unresolvable base relation must not be guessed at"
        );
    }

    #[test]
    fn auto_pk_probe_target_fires_only_where_the_planner_auto_resolves() {
        assert_eq!(
            auto_pk_probe_target(&cfg("mode: chunked\n"), Some("orders")),
            Some("orders")
        );
        assert_eq!(
            auto_pk_probe_target(&cfg("mode: chunked\nchunk_column: id\n"), Some("orders")),
            None,
            "an explicit chunk_column is what the planner ranges on — no PK probe"
        );
        assert_eq!(
            auto_pk_probe_target(&cfg("mode: full\n"), Some("orders")),
            None
        );
        assert_eq!(auto_pk_probe_target(&cfg("mode: chunked\n"), None), None);
    }

    #[test]
    fn resolve_preflight_base_query_table_shortcut_and_inline() {
        assert_eq!(
            resolve_preflight_base_query(&cfg("mode: full\ntable: orders\n")),
            "SELECT * FROM orders"
        );
        assert_eq!(
            resolve_preflight_base_query(&cfg("mode: full\nquery: \"SELECT id FROM t WHERE x\"\n")),
            "SELECT id FROM t WHERE x"
        );
    }

    #[test]
    fn non_incremental_mode_returns_none() {
        let e = cfg("mode: full\n");
        assert!(incremental_key_expr(&e, SqlEngine::Postgres).is_none());
    }

    #[test]
    fn incremental_no_cursor_column_returns_none() {
        let e = cfg("mode: incremental\n");
        assert!(incremental_key_expr(&e, SqlEngine::Postgres).is_none());
    }

    #[test]
    fn incremental_single_column_postgres_double_quoted() {
        let e = cfg("mode: incremental\ncursor_column: updated_at\n");
        let expr = incremental_key_expr(&e, SqlEngine::Postgres).unwrap();
        assert_eq!(expr, r#""updated_at""#);
    }

    #[test]
    fn incremental_single_column_mysql_backtick_quoted() {
        let e = cfg("mode: incremental\ncursor_column: updated_at\n");
        let expr = incremental_key_expr(&e, SqlEngine::Mysql).unwrap();
        assert_eq!(expr, "`updated_at`");
    }

    #[test]
    fn incremental_coalesce_postgres_returns_coalesce_expr() {
        let e = cfg(
            "mode: incremental\ncursor_column: updated_at\ncursor_fallback_column: created_at\nincremental_cursor_mode: coalesce\n",
        );
        let expr = incremental_key_expr(&e, SqlEngine::Postgres).unwrap();
        assert_eq!(expr, r#"COALESCE("updated_at", "created_at")"#);
    }

    #[test]
    fn incremental_coalesce_missing_fallback_returns_none() {
        let e = cfg(
            "mode: incremental\ncursor_column: updated_at\nincremental_cursor_mode: coalesce\n",
        );
        assert!(incremental_key_expr(&e, SqlEngine::Postgres).is_none());
    }

    /// `mib` prints the text `bytes as f64 / 2^20` printed, across the whole `i64` range.
    #[test]
    fn mib_is_exact_at_and_above_4_gib() {
        for (bytes, text) in [
            (0, "0.0 MiB"),
            (1_048_576, "1.0 MiB"),
            ((1 << 32) - 1, "4096.0 MiB"),
            (1 << 32, "4096.0 MiB"),
            (5 << 30, "5120.0 MiB"),
            (1 << 40, "1048576.0 MiB"),
            (i64::MAX, "8796093022208.0 MiB"),
            (-(5 << 30), "-5120.0 MiB"),
            (i64::MIN, "-8796093022208.0 MiB"),
        ] {
            assert_eq!(mib(bytes), text, "{bytes}");
        }
    }

    #[test]
    fn renders_the_single_actionable_sentence() {
        let msg = format!(
            "{:#}",
            PreflightSchemaError::new("relation \"ordrs\" does not exist", "SQLSTATE 42P01")
                .into_error()
        );
        assert_eq!(
            msg,
            "preflight: relation \"ordrs\" does not exist (SQLSTATE 42P01). \
             Check the table/column names in the export's query, and that the \
             connecting user has SELECT on them."
        );
    }

    #[test]
    fn every_engine_lands_in_the_same_sentence() {
        for (detail, code) in [
            ("Unknown column 'totl' in 'field list'", "MySQL error 1054"),
            (
                "a table/view in the export's query does not exist",
                "Invalid object name 'ordrs'.",
            ),
        ] {
            let msg = format!("{:#}", PreflightSchemaError::new(detail, code).into_error());
            assert!(msg.starts_with(&format!("preflight: {detail} ({code}).")));
            assert!(
                msg.ends_with("and that the connecting user has SELECT on them."),
                "shared trailer drifted: {msg}"
            );
        }
    }
}
