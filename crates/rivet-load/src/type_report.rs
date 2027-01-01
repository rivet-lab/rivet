//! The type report's data and rendering: one unit's report from resolved mappings, and the table it prints.

use serde::Serialize;

use crate::config::{ExportConfig, FormatType};
use crate::types::{
    TypeFidelity,
    policy::{PolicyAction, PolicyViolation, TypePolicy},
    target::{ExportTarget, TargetStatus, TargetType},
};

/// One row in the type report (and the JSON output — roadmap §9).
#[derive(Serialize)]
pub struct TypeReportRow {
    pub column: String,
    pub source_type: String,
    pub rivet_type: String,
    pub arrow_type: String,
    pub fidelity: TypeFidelity,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    /// Present when `--target` is set.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_type: Option<TargetType>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_status: Option<TargetStatus>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_note: Option<String>,
    /// Type a generic Parquet reader infers without a declared schema, surfaced only when it diverges from `target_type` (e.g.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub autoload_type: Option<TargetType>,
    /// Materialization / load-schema hint (L5) to recover the native type.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cast_sql: Option<String>,
    /// How the column lands against what a load key or order needs of it.
    #[serde(skip)]
    pub key_landing: crate::source::key_landing::KeyLanding,
}

/// One export's type-report data — or, for a multiplex `tables:` CDC export, ONE TABLE'S (see [`collect_reports`]).
#[derive(Serialize)]
pub struct ExportTypeReport {
    pub export: String,
    /// The source table this report describes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,
    pub columns: Vec<TypeReportRow>,
    pub violations: Vec<PolicyViolation>,
    /// True when any column failed target-compatibility.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub target_failures: bool,
    /// Target-native recovery SQL (ADR-0014 L5): a post-load transform that recovers types bare autoload degrades.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recovery_sql: Option<String>,
}

impl ExportTypeReport {
    pub fn has_fatal(&self) -> bool {
        self.violations.iter().any(|v| v.fatal)
    }

    pub fn has_refused(&self) -> bool {
        self.violations.iter().any(|v| v.refused)
    }

    pub fn has_target_fail(&self) -> bool {
        self.target_failures
    }

    /// How this report addresses itself in operator-facing output.
    pub fn display_name(&self) -> String {
        match &self.table {
            Some(t) => format!("{}/{}", self.export, t),
            None => self.export.clone(),
        }
    }
}

/// One unit's report from already-resolved mappings, with no source connection.
pub fn report_from_mappings(
    export: &ExportConfig,
    table: Option<String>,
    mappings: Vec<crate::types::TypeMapping>,
    declared: &crate::types::ColumnOverrides,
    policy: &TypePolicy,
    target: Option<ExportTarget>,
    finer_than_microsecond: &[String],
) -> ExportTypeReport {
    let mut violations = policy.validate(&mappings);

    if export.format == FormatType::Csv {
        let fatal = policy.on_unsupported_type == PolicyAction::Fail;
        for m in &mappings {
            if let Some(dt) = m.arrow_type.as_ref()
                && !crate::format::csv::csv_serializable(dt)
            {
                violations.push(PolicyViolation {
                    column_name: m.column_name.clone(),
                    fidelity: TypeFidelity::Unsupported,
                    message: format!(
                        "column '{}' (Arrow {dt:?}) cannot be serialized to CSV — \
                         use `format: parquet` or drop it from the query",
                        m.column_name
                    ),
                    fatal,
                    refused: false,
                });
            }
        }
    }

    let mut target_failures = false;
    let specs = target.map(|t| t.resolve_declared(&mappings, declared));
    let rows = mappings
        .iter()
        .enumerate()
        .map(|(i, m)| {
            let (target_type, target_status, target_note, autoload_type, cast_sql) =
                if let Some(spec) = specs.as_ref().and_then(|s| s.get(i)).cloned() {
                    if spec.status == TargetStatus::Fail {
                        target_failures = true;
                    }
                    let autoload =
                        (spec.autoload_type != spec.target_type).then_some(spec.autoload_type);
                    (
                        Some(spec.target_type),
                        Some(spec.status),
                        spec.note,
                        autoload,
                        spec.cast_sql,
                    )
                } else {
                    (None, None, None, None, None)
                };
            TypeReportRow {
                column: m.column_name.clone(),
                source_type: m.source_native_type.clone(),
                rivet_type: rivet_type_label(&m.rivet_type),
                arrow_type: m
                    .arrow_type
                    .as_ref()
                    .map(|t| format!("{t:?}"))
                    .unwrap_or_else(|| "-".into()),
                fidelity: m.fidelity,
                warnings: m.warnings.clone(),
                target_type,
                target_status,
                target_note,
                autoload_type,
                cast_sql,
                key_landing: crate::source::key_landing::KeyLanding::of(
                    m,
                    finer_than_microsecond.contains(&m.column_name),
                ),
            }
        })
        .collect();

    let sql_table = table.as_deref().unwrap_or(&export.name);
    let recovery_sql = target
        .zip(specs)
        .and_then(|(t, specs)| t.recovery_sql(&specs, sql_table));

    ExportTypeReport {
        export: export.name.clone(),
        table,
        columns: rows,
        violations,
        target_failures,
        recovery_sql,
    }
}

/// Print the report as a human-readable table to stdout.
pub fn print_table(report: &ExportTypeReport, target: Option<ExportTarget>) {
    print!("{}", render_table(report, target));
}

/// Append one formatted line to a report.
macro_rules! ln {
    ($out:ident, $($arg:tt)*) => {{
        $out.push_str(&format!($($arg)*));
        $out.push('\n');
    }};
}

/// The widths of a type report's columns.
struct Widths {
    col: usize,
    src: usize,
    rivet: usize,
    arrow: usize,
    fidelity: usize,
}

impl Widths {
    /// Wide enough for every row of `report` and for the headings.
    fn of(report: &ExportTypeReport) -> Self {
        let rows = &report.columns;
        Self {
            col: col_width(rows, |r| r.column.len()),
            src: col_width(rows, |r| r.source_type.len()).max("Source type".len()),
            rivet: col_width(rows, |r| r.rivet_type.len()).max("Rivet type".len()),
            arrow: col_width(rows, |r| r.arrow_type.len()).max("Arrow type".len()),
            fidelity: "logical_string".len(),
        }
    }
}

/// The rows of a report with the target's types and verdicts.
fn render_target_rows(out: &mut String, report: &ExportTypeReport) {
    let Widths {
        col: col_w,
        src: src_w,
        rivet: rv_w,
        arrow: arr_w,
        fidelity: fid_w,
    } = Widths::of(report);
    let tgt_w = col_width(&report.columns, |r| {
        r.target_type
            .as_ref()
            .map_or_else(|| "-".to_string(), ToString::to_string)
            .len()
    })
    .max("Target type".len());
    let sta_w = "Status".len();

    ln!(
        out,
        "  {:<col_w$}  {:<src_w$}  {:<rv_w$}  {:<arr_w$}  {:<fid_w$}  {:<tgt_w$}  {:<sta_w$}",
        "Column",
        "Source type",
        "Rivet type",
        "Arrow type",
        "Fidelity",
        "Target type",
        "Status"
    );
    ln!(
        out,
        "  {:-<col_w$}  {:-<src_w$}  {:-<rv_w$}  {:-<arr_w$}  {:-<fid_w$}  {:-<tgt_w$}  {:-<sta_w$}",
        "",
        "",
        "",
        "",
        "",
        "",
        ""
    );
    for row in &report.columns {
        let status_label = row.target_status.as_ref().map(|s| s.label()).unwrap_or("-");
        let tgt_type = row
            .target_type
            .as_ref()
            .map_or_else(|| "-".to_string(), ToString::to_string);
        let status_marker = match &row.target_status {
            Some(TargetStatus::Fail) => " ✗",
            Some(TargetStatus::Warn) => " ~",
            _ => "",
        };
        ln!(
            out,
            "  {:<col_w$}  {:<src_w$}  {:<rv_w$}  {:<arr_w$}  {}{:<rest$}  {:<tgt_w$}  {}{}",
            row.column,
            row.source_type,
            row.rivet_type,
            row.arrow_type,
            row.fidelity.label(),
            "",
            tgt_type,
            status_label,
            status_marker,
            rest = fid_w - row.fidelity.label().len(),
        );
        render_row_notes(out, row, col_w);
    }
}

/// The lines under one row: what a bare autoload makes of it, the target's note, the recovery cast and the warnings.
fn render_row_notes(out: &mut String, row: &TypeReportRow, col_w: usize) {
    if let Some(autoload) = &row.autoload_type {
        ln!(out, "  {:<col_w$}    autoload: {}", "", autoload);
    }
    if let Some(note) = &row.target_note {
        ln!(out, "  {:<col_w$}    note: {}", "", note);
    }
    if let Some(cast) = &row.cast_sql {
        ln!(out, "  {:<col_w$}    recover: {}", "", cast);
    }
    for w in &row.warnings {
        ln!(out, "  {:<col_w$}    warning: {}", "", w);
    }
}

/// The rows of a report with no target.
fn render_source_rows(out: &mut String, report: &ExportTypeReport) {
    let Widths {
        col: col_w,
        src: src_w,
        rivet: rv_w,
        arrow: arr_w,
        fidelity: fid_w,
    } = Widths::of(report);
    ln!(
        out,
        "  {:<col_w$}  {:<src_w$}  {:<rv_w$}  {:<arr_w$}  {:<fid_w$}",
        "Column",
        "Source type",
        "Rivet type",
        "Arrow type",
        "Fidelity"
    );
    ln!(
        out,
        "  {:-<col_w$}  {:-<src_w$}  {:-<rv_w$}  {:-<arr_w$}  {:-<fid_w$}",
        "",
        "",
        "",
        "",
        ""
    );
    for row in &report.columns {
        ln!(
            out,
            "  {:<col_w$}  {:<src_w$}  {:<rv_w$}  {:<arr_w$}  {}{}",
            row.column,
            row.source_type,
            row.rivet_type,
            row.arrow_type,
            row.fidelity.label(),
            fidelity_marker(row.fidelity),
        );
        for w in &row.warnings {
            ln!(out, "  {:<col_w$}    warning: {}", "", w);
        }
    }
}

/// How to give back the types a bare Parquet load loses.
fn render_recovery(out: &mut String, report: &ExportTypeReport, target: Option<ExportTarget>) {
    if let Some(sql) = &report.recovery_sql {
        ln!(out, "");
        let label = target.map(|t| t.label()).unwrap_or("target");
        if target == Some(ExportTarget::BigQuery) {
            ln!(
                out,
                "  {label} type recovery — bare autoload degrades JSON/UUID→BYTES, naive"
            );
            ln!(
                out,
                "  timestamp→TIMESTAMP, array→RECORD; load with --autodetect then run:"
            );
        } else {
            ln!(
                out,
                "  {label} type recovery for Parquet loaded without `rivet load` (which declares"
            );
            ln!(out, "  these types itself):");
        }
        for line in sql.lines() {
            ln!(out, "    {line}");
        }
    }
}

/// The report as the human-readable table [`print_table`] prints.
fn render_table(report: &ExportTypeReport, target: Option<ExportTarget>) -> String {
    let mut out = String::new();
    ln!(out, "");
    if let Some(tgt) = target {
        ln!(
            out,
            "Export: {}  [target: {}]",
            crate::redact::one_line(&report.display_name()),
            tgt.label()
        );
    } else {
        ln!(
            out,
            "Export: {}",
            crate::redact::one_line(&report.display_name())
        );
    }

    if target.is_some() {
        render_target_rows(&mut out, report);
    } else {
        render_source_rows(&mut out, report);
    }

    if !report.violations.is_empty() {
        ln!(out, "");
        for v in &report.violations {
            let prefix = if v.fatal { "  FAIL" } else { "  WARN" };
            ln!(out, "{}: {}", prefix, v.message);
        }
    }

    render_recovery(&mut out, report, target);
    out
}

fn col_width(rows: &[TypeReportRow], f: impl Fn(&TypeReportRow) -> usize) -> usize {
    rows.iter().map(f).max().unwrap_or(8).max(8)
}

fn fidelity_marker(f: TypeFidelity) -> &'static str {
    match f {
        TypeFidelity::Lossy | TypeFidelity::Unsupported => " ✗",
        TypeFidelity::LogicalString => " ~",
        TypeFidelity::Exact | TypeFidelity::Compatible => "",
    }
}

fn rivet_type_label(t: &crate::types::RivetType) -> String {
    use crate::types::RivetType::{
        Binary, Bool, Date, Decimal, Enum, Float32, Float64, Int16, Int32, Int64, Interval, Json,
        List, PlainList, String, Text, Time, Timestamp, UInt64, Unsupported, Uuid,
    };
    match t {
        Bool => "bool".into(),
        Int16 => "int2".into(),
        Int32 => "int4".into(),
        Int64 => "int8".into(),
        UInt64 => "uint8".into(),
        Float32 => "float4".into(),
        Float64 => "float8".into(),
        Decimal { precision, scale } => format!("decimal({precision},{scale})"),
        Date => "date".into(),
        Time { .. } => "time".into(),
        Timestamp {
            timezone: Some(_), ..
        } => "timestamp_tz".into(),
        Timestamp { timezone: None, .. } => "timestamp".into(),
        String => "text".into(),
        Text => "text".into(),
        Binary => "binary".into(),
        Json => "json".into(),
        Uuid => "uuid".into(),
        Enum => "enum".into(),
        Interval => "interval".into(),
        List { inner } | PlainList { inner } => format!("list<{}>", rivet_type_label(inner)),
        Unsupported { native_type, .. } => format!("unsupported({native_type})"),
    }
}

/// One type report per export unit against `target`, typed from the load spec `rivet run` recorded in the state DB, so `rivet load` never reads the source.
pub fn load_type_reports(
    config: &crate::config::Config,
    state: &crate::state::StateStore,
    target: ExportTarget,
    keep: &dyn Fn(&crate::config::ExportConfig, Option<&str>) -> bool,
) -> crate::error::Result<(Vec<ExportTypeReport>, crate::load_settings::RecordedKeys)> {
    let policy = TypePolicy::warn_only();
    let declared = crate::config::declared_exports(config, None)?;
    let mut out = Vec::with_capacity(config.exports.len());
    let mut keys = crate::load_settings::RecordedKeys::new();
    let mut failures: Vec<String> = Vec::new();
    for export in &declared {
        let units: Vec<Option<String>> = match export.multiplex_tables() {
            Some(tables) => tables.iter().cloned().map(Some).collect(),
            None => vec![None],
        };
        for unit in units.into_iter().filter(|u| keep(export, u.as_deref())) {
            let source = state.load_specs().spec_source(
                config.source.try_state_key().ok(),
                &export.name,
                unit.as_deref(),
            )?;
            match state
                .load_specs()
                .load_spec(&export.name, unit.as_deref(), &source)
            {
                Ok(Some(spec)) if !spec.columns.is_empty() => {
                    let mappings = spec.columns.iter().map(|c| c.to_mapping()).collect();
                    let finer = spec.finer_than_microsecond_columns();
                    if let Some(pk) = spec.primary_key {
                        keys.insert((export.name.clone(), unit.clone()), pk);
                    }
                    let types =
                        crate::config::declared_types(export, &config.exports, unit.as_deref())?;
                    out.push(report_from_mappings(
                        export,
                        unit,
                        mappings,
                        &types,
                        &policy,
                        Some(target),
                        &finer,
                    ));
                }
                Ok(_) => failures.push(format!(
                    "export '{}'{}: no column types recorded in the state DB; \
                     `rivet run` records them. Run it for this export first, and when it stops, \
                     do what its message says (it names the way on when the state DB was lost)",
                    export.name,
                    unit.as_deref()
                        .map(|t| format!(" table '{t}'"))
                        .unwrap_or_default()
                )),
                Err(e) if seeded!("load-refusal-not-journaled", true, false) => {
                    failures.push(format!(
                        "export '{}': reading its load spec from the state DB: {e:#}",
                        export.name
                    ))
                }
                Err(e) => {
                    return Err(crate::error::recoded(
                        &e,
                        crate::error::codes::STATE_BACKEND_FAILED,
                        format!(
                            "export '{}': reading its load spec from the state DB: {e:#}",
                            export.name
                        ),
                    ));
                }
            }
        }
    }
    if !failures.is_empty() {
        let message = format!(
            "{} export(s) could not be typed for the {} load, and a table that cannot \
                 be typed must not silently not-load:\n  - {}",
            failures.len(),
            target.label(),
            failures.join("\n  - ")
        );
        if seeded!("load-refusal-not-journaled", true, false) {
            crate::rivet_bail!(crate::error::codes::LOAD_SPEC_MISSING, "{message}");
        }
        return Err(anyhow::Error::new(crate::error::Refused(
            crate::error::coded(crate::error::codes::LOAD_SPEC_MISSING, message),
        )));
    }
    Ok((out, keys))
}

#[cfg(test)]
mod tests {
    use crate::type_report::{
        ExportTypeReport, TypeReportRow, col_width, fidelity_marker, render_table, rivet_type_label,
    };
    use crate::types::policy::PolicyViolation;
    use crate::types::target::{ExportTarget, TargetStatus};
    use crate::types::{RivetType, TypeFidelity};

    /// `display_name` is what an operator reads in the type-report header, and it must distinguish the N documents a multiplex export now emits.
    #[test]
    fn display_name_addresses_a_multiplex_unit_by_export_and_table() {
        let base = ExportTypeReport {
            export: "cdc".into(),
            table: None,
            columns: vec![],
            violations: vec![],
            target_failures: false,
            recovery_sql: None,
        };
        assert_eq!(base.display_name(), "cdc");
        let unit = ExportTypeReport {
            table: Some("orders".into()),
            ..base
        };
        assert_eq!(unit.display_name(), "cdc/orders");
    }

    #[test]
    fn fidelity_marker_lossy_is_cross() {
        assert_eq!(fidelity_marker(TypeFidelity::Lossy), " ✗");
    }

    #[test]
    fn fidelity_marker_unsupported_is_cross() {
        assert_eq!(fidelity_marker(TypeFidelity::Unsupported), " ✗");
    }

    #[test]
    fn fidelity_marker_logical_string_is_tilde() {
        assert_eq!(fidelity_marker(TypeFidelity::LogicalString), " ~");
    }

    #[test]
    fn fidelity_marker_exact_is_empty() {
        assert_eq!(fidelity_marker(TypeFidelity::Exact), "");
    }

    #[test]
    fn fidelity_marker_compatible_is_empty() {
        assert_eq!(fidelity_marker(TypeFidelity::Compatible), "");
    }

    #[test]
    fn label_bool() {
        assert_eq!(rivet_type_label(&RivetType::Bool), "bool");
    }

    #[test]
    fn label_int64() {
        assert_eq!(rivet_type_label(&RivetType::Int64), "int8");
    }

    #[test]
    fn label_float64() {
        assert_eq!(rivet_type_label(&RivetType::Float64), "float8");
    }

    #[test]
    fn label_decimal_with_precision_and_scale() {
        assert_eq!(
            rivet_type_label(&RivetType::Decimal {
                precision: 18,
                scale: 2
            }),
            "decimal(18,2)"
        );
    }

    #[test]
    fn label_text() {
        assert_eq!(rivet_type_label(&RivetType::Text), "text");
    }

    #[test]
    fn label_uuid() {
        assert_eq!(rivet_type_label(&RivetType::Uuid), "uuid");
    }

    #[test]
    fn label_list_of_int64() {
        let t = RivetType::List {
            inner: Box::new(RivetType::Int64),
        };
        assert_eq!(rivet_type_label(&t), "list<int8>");
    }

    #[test]
    fn label_unsupported_native_type() {
        let t = RivetType::Unsupported {
            native_type: "tsvector".into(),
            reason: "not supported".into(),
        };
        assert_eq!(rivet_type_label(&t), "unsupported(tsvector)");
    }

    #[test]
    fn col_width_empty_returns_minimum_8() {
        let rows: Vec<TypeReportRow> = vec![];
        assert_eq!(col_width(&rows, |_r| 0), 8);
    }

    #[test]
    fn col_width_short_values_returns_minimum_8() {
        let row = TypeReportRow {
            key_landing: Default::default(),
            column: "a".into(),
            source_type: "b".into(),
            rivet_type: "c".into(),
            arrow_type: "d".into(),
            fidelity: TypeFidelity::Exact,
            warnings: vec![],
            target_type: None,
            target_status: None,
            target_note: None,
            autoload_type: None,
            cast_sql: None,
        };
        assert_eq!(col_width(&[row], |r| r.column.len()), 8);
    }

    #[test]
    fn col_width_long_value_returns_that_length() {
        let row = TypeReportRow {
            key_landing: Default::default(),
            column: "a_very_long_column_name".into(),
            source_type: "int8".into(),
            rivet_type: "int8".into(),
            arrow_type: "Int64".into(),
            fidelity: TypeFidelity::Exact,
            warnings: vec![],
            target_type: None,
            target_status: None,
            target_note: None,
            autoload_type: None,
            cast_sql: None,
        };
        let w = col_width(&[row], |r| r.column.len());
        assert_eq!(w, "a_very_long_column_name".len());
    }
    /// With a target, the table shows each column's typed target type, its autoload and its recovery cast.
    #[test]
    fn the_target_table_renders_the_typed_target_and_autoload() {
        use crate::types::target::BqType;
        let row = TypeReportRow {
            key_landing: Default::default(),
            column: "payload".into(),
            source_type: "jsonb".into(),
            rivet_type: "json".into(),
            arrow_type: "Utf8".into(),
            fidelity: TypeFidelity::Exact,
            warnings: vec![],
            target_type: Some(BqType::Json.into()),
            target_status: Some(TargetStatus::Warn),
            target_note: None,
            autoload_type: Some(BqType::Bytes.into()),
            cast_sql: Some("PARSE_JSON(SAFE_CONVERT_BYTES_TO_STRING(payload))".into()),
        };
        let report = ExportTypeReport {
            export: "e".into(),
            table: None,
            columns: vec![row],
            violations: vec![PolicyViolation {
                column_name: "payload".into(),
                fidelity: TypeFidelity::Lossy,
                message: "payload is lossy".into(),
                fatal: false,
                refused: false,
            }],
            target_failures: false,
            recovery_sql: None,
        };
        let text = render_table(&report, Some(ExportTarget::BigQuery));
        assert!(text.ends_with("\n  WARN: payload is lossy\n"), "{text}");
        assert!(text.contains("Export: e  [target: bigquery]"), "{text}");
        let named = ExportTypeReport {
            export: "a\nb".into(),
            ..report
        };
        for target in [None, Some(ExportTarget::BigQuery)] {
            let text = render_table(&named, target);
            assert!(text.starts_with("\nExport: a\\nb"), "{text}");
        }
        assert!(
            text.contains("  exact           JSON         warn ~"),
            "{text}"
        );
        assert!(text.contains("    autoload: BYTES"), "{text}");
        assert!(
            text.contains("    recover: PARSE_JSON(SAFE_CONVERT_BYTES_TO_STRING(payload))"),
            "{text}"
        );
    }

    /// The recovery header names BigQuery's autoload degradations only for BigQuery.
    #[test]
    fn the_recovery_header_speaks_for_its_own_target() {
        let report = ExportTypeReport {
            export: "e".into(),
            table: None,
            columns: vec![],
            violations: vec![],
            target_failures: false,
            recovery_sql: Some("SELECT 1".into()),
        };
        let bq = render_table(&report, Some(ExportTarget::BigQuery));
        assert!(
            bq.contains("bigquery type recovery — bare autoload degrades"),
            "{bq}"
        );
        assert!(bq.contains("    SELECT 1\n"), "{bq}");
        let ch = render_table(&report, Some(ExportTarget::ClickHouse));
        assert!(
            ch.contains("type recovery for Parquet loaded without `rivet load`"),
            "{ch}"
        );
        assert!(
            !ch.contains("BYTES") && !ch.contains("--autodetect"),
            "{ch}"
        );
    }
}
