//! The incremental cursor admission seam: which `cursor_column` the cursor can advance past without losing a row.

use arrow::datatypes::{DataType, TimeUnit};

use std::path::Path;

use crate::answer::{Answer, Evidence, No, Why};
use crate::config::capability::{Capability, EngineCapabilities as _};
use crate::config::{Config, ExportConfig, ExportMode, IncrementalCursorMode, SourceType};
use crate::error::Result;
use crate::plan::build;
use crate::source::Source;
use crate::source::catalog::HoldsNull;
use crate::source::engine_interface::EngineInterface;
use crate::sql::Statement;
use crate::types::{TypeMapping, parse_column_overrides};

/// Whether an array of `data_type` is a type the cursor renderer reads.
pub fn cursor_renders(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128(_, _)
            | DataType::Utf8
            | DataType::Date32
            | DataType::FixedSizeBinary(16)
            | DataType::Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, _)
    )
}

/// Why the type of `mapping` cannot be the primary cursor, or `None` when it can.
pub(crate) fn unrendered_type(mapping: &TypeMapping) -> Option<String> {
    match mapping.arrow_type.as_ref() {
        Some(t) if cursor_renders(t) => None,
        Some(t) => Some(format!("lands as {t}, a type the cursor cannot render")),
        None => Some("has no type the cursor can render".to_string()),
    }
}

/// Whether some of the cursor columns of each row of the export's `query` hold a value: what the catalog proves, and the rows themselves, asked anew on each run within `seconds`, where it does not. A single nullable cursor is refused as declared; of a pair only the rows tell.
fn free_of_null(
    src: &mut dyn Source,
    engine: crate::sql::dialect::SqlEngine,
    query: &Statement,
    cursor: &Cursor<'_>,
    seconds: u64,
) -> Result<Answer<(), HoldsNull>> {
    let last = cursor.fallback.unwrap_or(cursor.column);
    let told = src.catalog().column_nullable(query, last)?;
    let told = match (cursor.fallback, told.clone().settle(|no| no)) {
        (Some(_), Err(No::Cause(_))) => Answer::unknown(Why::NotSaid),
        _ => told,
    };
    told.or_ask(|_| {
        if seeded!("cursor-null-unknown-read-as-not-null", true, false) {
            return Ok(Answer::proven((), Evidence::Catalog));
        }
        let columns: Vec<&str> = std::iter::once(cursor.column)
            .chain(cursor.fallback)
            .collect();
        let probe = crate::sql::null_row_probe_sql(engine, &columns, query);
        Ok(match src.query_scalar_within(&probe, seconds)? {
            Some(_) => Answer::refuted(HoldsNull::Now),
            None => Answer::proven((), Evidence::Rows),
        })
    })
}

/// The columns an export's cursor is read from: `COALESCE(column, fallback)` when there is a fallback.
struct Cursor<'a> {
    column: &'a str,
    fallback: Option<&'a str>,
}

/// The refusal of a `cursor` that is not free of NULL.
fn null_in_the_cursor(
    engine: crate::sql::dialect::SqlEngine,
    export: &str,
    cursor: &Cursor<'_>,
    no: &No<HoldsNull>,
) -> anyhow::Error {
    let column = cursor.column;
    let quoted = |name: &str| crate::sql::quote_ident(engine, name);
    let found = match (no, cursor.fallback) {
        (No::Cause(HoldsNull::Declared), _) => "can hold NULL".to_string(),
        (No::Cause(HoldsNull::Now), None) => {
            "holds NULL in a row of the export's query".to_string()
        }
        (No::Cause(HoldsNull::Now), Some(fallback)) => {
            format!(
                "and cursor_fallback_column '{fallback}' are both NULL in a row of the export's query"
            )
        }
        (No::NotKnown(_), _) => "may hold NULL, and the source does not tell".to_string(),
    };
    let leave_out = match no {
        No::Cause(HoldsNull::Now) => format!(
            "To leave such rows out for as long as they have no cursor, read SELECT * FROM (<query>) q \
             WHERE {} IS NOT NULL and, after an earlier run, run `rivet state accept -c <config> --export \
             {export}` once. To deliver them, ",
            match cursor.fallback {
                Some(fallback) => format!("COALESCE({}, {})", quoted(column), quoted(fallback)),
                None => quoted(column),
            }
        ),
        No::Cause(HoldsNull::Declared) | No::NotKnown(_) => {
            "Make the cursor column NOT NULL, or ".to_string()
        }
    };
    crate::error::coded(
        crate::error::codes::PLAN_CURSOR_NULLABLE,
        format!(
            "export '{export}': cursor_column '{column}' {found}; the first run delivers the rows \
             whose cursor is NULL and no later run does, so a NULL-cursor row inserted afterwards is not \
             delivered while it has none; nothing was read or written. {leave_out}set \
             `incremental_cursor_mode: coalesce` with a NOT NULL `cursor_fallback_column:` that grows \
             together with the cursor (two times, not a time and an id) and run `rivet state reset -c \
             <config> --export {export}` once, which delivers every row again"
        ),
    )
}

/// What the admission learned about a cursor column it did not refuse.
#[derive(Debug, PartialEq, Eq)]
pub enum Admission {
    Admitted,
    Unverified(String),
}

/// Refuse the export when its primary cursor column can hold NULL or has a type the cursor cannot render.
pub(crate) fn admit_incremental_cursor(
    probe: Option<&mut (dyn Source + '_)>,
    engines: fn(SourceType) -> &'static dyn EngineInterface,
    config: &Config,
    export: &ExportConfig,
    query: &Statement,
    column: &str,
) -> Result<()> {
    if let Admission::Unverified(warning) =
        admission(probe, engines, config, export, query, column)?
    {
        log::warn!(target: "rivet::plan::cursor_admission", "{warning}");
    }
    Ok(())
}

/// Refuses a cursor `column` the export declares `text` over a date, time or timestamp the server renders: its text order is not its time order.
fn refuse_text_declared_temporal(
    src: &mut dyn Source,
    types: &dyn crate::types::EngineTypes,
    export: &ExportConfig,
    query: &Statement,
    column: &str,
    overrides: &crate::types::ColumnOverrides,
) -> Result<()> {
    use crate::types::override_table::first_declared_text;
    let Some(target) = overrides.get(column) else {
        return Ok(());
    };
    if seeded!("text-declared-temporal-cursor", true, false) {
        return Ok(());
    }
    let Some(unordered) = types.unordered_text_cursor() else {
        return Ok(());
    };
    let only = crate::types::ColumnOverrides::from([(column.to_string(), target.clone())]);
    let Ok(detected) = src
        .catalog()
        .type_mappings(query, &crate::types::ColumnOverrides::new())
    else {
        return Ok(());
    };
    let Some(declared) = first_declared_text(&detected, &only, |m| unordered(&m.rivet_type)) else {
        return Ok(());
    };
    crate::rivet_bail!(
        crate::error::codes::PLAN_CURSOR_TYPE_UNSUPPORTED,
        "export '{}': cursor_column '{column}' is declared text over a `{}` column, whose text \
         order is not its order in time (a year above 9999, a BC date), so the cursor could skip \
         rows; nothing was read or written. Remove `{column}` from `columns:` so the cursor reads \
         the column's own type",
        export.name,
        declared.source_native_type
    )
}

/// The verdict on the primary cursor `column` of `query`.
pub(crate) fn admission(
    probe: Option<&mut (dyn Source + '_)>,
    engines: fn(SourceType) -> &'static dyn EngineInterface,
    config: &Config,
    export: &ExportConfig,
    query: &Statement,
    column: &str,
) -> Result<Admission> {
    if config
        .source
        .source_type
        .refusal(Capability::Mode(ExportMode::Incremental))
        .is_some()
    {
        return Ok(Admission::Admitted);
    }
    let mut owned: Box<dyn Source>;
    let src: &mut dyn Source = match probe {
        Some(src) => src,
        None => match build::connect_source(engines, &config.source) {
            Ok(conn) => {
                owned = conn;
                owned.as_mut()
            }
            Err(e) => return Ok(unverified(export, column, &e)),
        },
    };
    let overrides = crate::types::overrides_for_unit(
        &parse_column_overrides(&export.columns, &export.name)?,
        export.table.as_deref(),
    );
    let mappings = match src.catalog().type_mappings(query, &overrides) {
        Ok(m) => m,
        Err(e) => return Ok(unverified(export, column, &e)),
    };
    let Some(mapping) = mappings.iter().find(|m| m.column_name == column) else {
        return Ok(Admission::Admitted);
    };
    let types = engines(config.source.source_type).types();
    refuse_text_declared_temporal(src, types, export, query, column, &overrides)?;
    if seeded!("cursor-column-admitted-at-plan", true, false) {
        return Ok(Admission::Admitted);
    }
    if let Some(cause) = unrendered_type(mapping) {
        crate::rivet_bail!(
            crate::error::codes::PLAN_CURSOR_TYPE_UNSUPPORTED,
            "export '{}': cursor_column '{column}' {cause}, so the cursor could never advance past it \
             and every run would re-read the whole table; nothing was read or written. Use an integer, \
             decimal, text, date, timestamp or uuid `cursor_column:`, or use `mode: full`, or `mode: chunked` \
             where the table has a key",
            export.name
        );
    }
    let cursor = Cursor {
        column,
        fallback: (export.incremental_cursor_mode == IncrementalCursorMode::Coalesce)
            .then_some(export.cursor_fallback_column.as_deref())
            .flatten(),
    };
    let tuning = build::batch_tuning(config, config.source.tuning_of(export).as_ref());
    let seconds = tuning.probe_limits().statement_timeout_s;
    let engine = crate::sql::dialect::SqlEngine::try_from(config.source.source_type)?;
    match free_of_null(src, engine, query, &cursor, seconds) {
        Ok(answer) => answer
            .settle(|no| null_in_the_cursor(engine, &export.name, &cursor, &no))
            .map(|_| Admission::Admitted),
        Err(e) => Ok(unverified(export, column, &e)),
    }
}

/// One incremental export's cursor column and the verdict on it.
pub struct ExportAdmission {
    pub export: String,
    pub column: String,
    pub verdict: Result<Admission>,
}

/// The verdict on the cursor of each incremental export in `exports`, over one source connection and the query `run` reads.
pub fn admit_exports(
    engines: fn(SourceType) -> &'static dyn EngineInterface,
    config: &Config,
    exports: &[ExportConfig],
    config_dir: &Path,
) -> Vec<ExportAdmission> {
    let mut conn: Option<Result<Box<dyn Source>>> = None;
    let mut out = Vec::new();
    for export in exports.iter().filter(|e| e.mode == ExportMode::Incremental) {
        let Some(column) = export.cursor_column.clone() else {
            continue;
        };
        let verdict = match export.resolve_query_and_template(config_dir, None) {
            Err(e) => Ok(unverified(export, &column, &e)),
            Ok((query, _)) => {
                match conn.get_or_insert_with(|| build::connect_source(engines, &config.source)) {
                    Ok(src) => {
                        admission(Some(src.as_mut()), engines, config, export, &query, &column)
                    }
                    Err(e) => Ok(unverified(export, &column, e)),
                }
            }
        };
        out.push(ExportAdmission {
            export: export.name.clone(),
            column,
            verdict,
        });
    }
    out
}

/// The verdict for a cursor column the source could not be asked about.
fn unverified(export: &ExportConfig, column: &str, cause: &anyhow::Error) -> Admission {
    Admission::Unverified(format!(
        "export '{}': cursor_column '{column}' was not checked for NULLs or a renderable type: {cause}",
        export.name
    ))
}

#[cfg(test)]
mod tests {
    use crate::config::{Config, IncrementalCursorMode, SourceType};
    use crate::error::Result;
    use crate::plan::cursor_admission::{
        Admission, admission, admit_exports, admit_incremental_cursor, cursor_renders,
        unrendered_type,
    };
    use crate::plan::test_support::engines;
    use crate::source::keyset_key::samples::{mapping_of, rivet_type_samples};
    use crate::types::RivetType;
    use std::path::Path;

    /// A type the cursor cannot render is refused with its cause, every other one is not.
    #[test]
    fn an_unrenderable_type_has_a_cause() {
        for rivet_type in rivet_type_samples() {
            let mapping = mapping_of(rivet_type.clone());
            let renders = mapping.arrow_type.as_ref().is_some_and(cursor_renders);
            assert_eq!(
                unrendered_type(&mapping).is_none(),
                renders,
                "{rivet_type:?}"
            );
        }
    }

    /// The exact cause named for a boolean.
    #[test]
    fn the_cause_names_the_landed_type() {
        assert_eq!(
            unrendered_type(&mapping_of(RivetType::Bool)).as_deref(),
            Some("lands as Boolean, a type the cursor cannot render")
        );
    }

    /// A decimal cursor, which the keyset seam refuses, stays admitted.
    #[test]
    fn a_decimal_cursor_is_admitted() {
        let decimal = RivetType::Decimal {
            precision: 18,
            scale: 2,
        };
        assert_eq!(unrendered_type(&mapping_of(decimal)), None);
    }

    use crate::plan::test_support::describing;
    use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};

    fn config_of(source_type: &str) -> Config {
        Config::from_yaml(&format!(
            "source:\n  type: {source_type}\n  url: \"postgresql://localhost/test\"\nexports:\n\
             \x20 - name: orders\n    query: SELECT k FROM t\n    mode: incremental\n    cursor_column: k\n\
             \x20   format: parquet\n    destination: {{ type: local, path: ./out }}\n"
        ))
        .unwrap()
    }

    fn verdict(
        probe: &mut ScriptedSource,
        config: &Config,
        mode: IncrementalCursorMode,
        column: &str,
    ) -> Result<Admission> {
        let mut export = config.exports[0].clone();
        export.incremental_cursor_mode = mode;
        export.cursor_fallback_column =
            (mode == IncrementalCursorMode::Coalesce).then(|| "d".to_string());
        admission(
            Some(probe),
            engines,
            config,
            &export,
            &crate::sql::Statement::in_test("SELECT k FROM t"),
            column,
        )
    }

    fn code(r: Result<Admission>) -> Option<&'static str> {
        r.err()
            .and_then(|e| crate::error::code_of(&e).map(|c| c.id))
    }

    /// A nullable cursor read from the source is refused with its code in single-column mode.
    #[test]
    fn a_nullable_cursor_is_refused_with_its_code() {
        let config = config_of("postgres");
        let mut probe = describing(RivetType::Int64, Some(true));
        let got = verdict(
            &mut probe,
            &config,
            IncrementalCursorMode::SingleColumn,
            "k",
        );
        assert_eq!(
            code(got),
            Some(crate::error::codes::PLAN_CURSOR_NULLABLE.id)
        );
    }

    /// An unrenderable cursor type read from the source is refused with its code.
    #[test]
    fn an_unrenderable_cursor_is_refused_with_its_code() {
        let config = config_of("postgres");
        let mut probe = describing(RivetType::Bool, Some(false));
        let got = verdict(
            &mut probe,
            &config,
            IncrementalCursorMode::SingleColumn,
            "k",
        );
        assert_eq!(
            code(got),
            Some(crate::error::codes::PLAN_CURSOR_TYPE_UNSUPPORTED.id)
        );
    }

    /// A cursor the catalog does not prove is looked up in the rows on every run: one NULL is refused with its code, none is admitted, and a lookup that fails leaves it unverified.
    #[test]
    fn a_cursor_the_catalog_does_not_prove_is_looked_up_in_the_rows() {
        let config = config_of("postgres");
        let single = IncrementalCursorMode::SingleColumn;
        let holding = |held: Option<&'static str>| {
            describing(RivetType::Int64, None).scalar_with(move |_| Ok(held.map(str::to_string)))
        };
        let mut none = holding(None);
        for _ in 0..2 {
            let got = verdict(&mut none, &config, single, "k").unwrap();
            assert_eq!(got, Admission::Admitted);
        }
        let asked = "SELECT 1 FROM t WHERE \"k\" IS NULL LIMIT 1";
        assert_eq!(none.seen_sql, [asked, asked]);
        assert_eq!(none.seen_timeouts, [Some(300), Some(300)]);

        let got = verdict(&mut holding(Some("1")), &config, single, "k");
        let text = format!("{:#}", got.as_ref().unwrap_err());
        assert!(
            text.contains("cursor_column 'k' holds NULL in a row"),
            "{text}"
        );
        assert_eq!(
            code(got),
            Some(crate::error::codes::PLAN_CURSOR_NULLABLE.id)
        );

        let mut lost = describing(RivetType::Int64, None)
            .scalar_with(|_| Err(anyhow::Error::msg("connection reset")));
        let got = verdict(&mut lost, &config, single, "k").unwrap();
        assert!(matches!(got, Admission::Unverified(w) if w.ends_with("connection reset")));
    }

    /// A cursor whose last column the catalog proves is admitted with no look at the rows.
    #[test]
    fn a_proven_cursor_is_admitted_unread() {
        let config = config_of("postgres");
        for mode in [
            IncrementalCursorMode::SingleColumn,
            IncrementalCursorMode::Coalesce,
        ] {
            let mut probe = describing(RivetType::Int64, Some(false));
            let got = verdict(&mut probe, &config, mode, "k").unwrap();
            assert_eq!(got, Admission::Admitted, "{mode:?}");
            assert!(probe.seen_sql.is_empty());
        }
    }

    /// Under `coalesce` a fallback that is not proven is refused only while a row holds NULL in both columns.
    #[test]
    fn a_coalesced_cursor_is_refused_while_both_columns_are_null() {
        let config = config_of("postgres");
        let coalesce = IncrementalCursorMode::Coalesce;
        for nullable in [Some(true), None] {
            for held in [None, Some("1")] {
                let mut probe = describing(RivetType::Int64, nullable)
                    .scalar_with(move |_| Ok(held.map(str::to_string)));
                let got = verdict(&mut probe, &config, coalesce, "k");
                let asked = "SELECT 1 FROM t WHERE \"k\" IS NULL AND \"d\" IS NULL LIMIT 1";
                assert_eq!(probe.seen_sql, [asked]);
                assert_eq!(got.is_err(), held.is_some(), "{nullable:?} {held:?}");
                if let Err(e) = got {
                    let text = format!("{e:#}");
                    assert!(text.contains("'k' and cursor_fallback_column 'd' are both NULL"));
                    assert!(
                        text.contains("WHERE COALESCE(\"k\", \"d\") IS NOT NULL and,"),
                        "{text}"
                    );
                }
            }
        }
    }

    /// The refusal is decided on the cursor column's own mapping, not on another column of the query.
    #[test]
    fn the_verdict_reads_the_cursor_column_not_its_neighbour() {
        let config = config_of("postgres");
        let mut other = mapping_of(RivetType::Bool);
        other.column_name = "other".to_string();
        let mut probe = ScriptedSource::over(
            ScriptedCatalog::default()
                .mapping(vec![other, mapping_of(RivetType::Int64)])
                .nullable(false),
        );
        let single = IncrementalCursorMode::SingleColumn;
        assert_eq!(
            verdict(&mut probe, &config, single, "k").unwrap(),
            Admission::Admitted
        );
        assert_eq!(
            verdict(&mut probe, &config, single, "absent").unwrap(),
            Admission::Admitted
        );
    }

    /// MongoDB has no incremental `cursor_column`, so nothing is asked of it.
    #[test]
    fn a_mongo_source_is_admitted_without_a_question() {
        let mut config = config_of("postgres");
        config.source.source_type = SourceType::Mongo;
        let mut probe = describing(RivetType::Bool, Some(true));
        let single = IncrementalCursorMode::SingleColumn;
        assert_eq!(
            verdict(&mut probe, &config, single, "k").unwrap(),
            Admission::Admitted
        );
    }

    /// The entry point `build_plan` calls ends a nullable or unrenderable cursor with its code and lets an admitted or unverified one through.
    #[test]
    fn the_entry_point_refuses_with_the_code_and_admits_the_rest() {
        let config = config_of("postgres");
        let export = config.exports[0].clone();
        let run = |probe: &mut ScriptedSource| {
            admit_incremental_cursor(
                Some(probe),
                engines,
                &config,
                &export,
                &crate::sql::Statement::in_test("SELECT k FROM t"),
                "k",
            )
        };
        let mut nullable = describing(RivetType::Int64, Some(true));
        let err = run(&mut nullable).expect_err("a nullable cursor");
        assert_eq!(
            crate::error::code_of(&err).map(|c| c.id),
            Some(crate::error::codes::PLAN_CURSOR_NULLABLE.id)
        );
        let mut boolean = describing(RivetType::Bool, Some(false));
        let err = run(&mut boolean).expect_err("an unrenderable cursor");
        assert_eq!(
            crate::error::code_of(&err).map(|c| c.id),
            Some(crate::error::codes::PLAN_CURSOR_TYPE_UNSUPPORTED.id)
        );
        let mut fine = describing(RivetType::Int64, Some(false));
        run(&mut fine).expect("a NOT NULL integer cursor");
        let mut unasked = ScriptedSource::over(
            ScriptedCatalog::default()
                .mapping(vec![mapping_of(RivetType::Int64)])
                .nullable_fails("entry point cannot ask"),
        );
        run(&mut unasked).expect("an unverified cursor is not refused");
    }

    /// A source that cannot be asked is warned about with the export, the column and the cause, never refused.
    #[test]
    fn a_source_that_cannot_be_asked_is_unverified_with_the_cause() {
        let config = config_of("postgres");
        let single = IncrementalCursorMode::SingleColumn;
        let mut probe =
            ScriptedSource::over(ScriptedCatalog::default().mapping_fails("no describe"));
        let want = Admission::Unverified(
            "export 'orders': cursor_column 'k' was not checked for NULLs or a renderable type: no describe"
                .to_string(),
        );
        assert_eq!(verdict(&mut probe, &config, single, "k").unwrap(), want);
        let mut probe = ScriptedSource::over(
            ScriptedCatalog::default()
                .mapping(vec![mapping_of(RivetType::Int64)])
                .nullable_fails("no describe"),
        );
        assert_eq!(verdict(&mut probe, &config, single, "k").unwrap(), want);
    }

    fn exports_config(source: &str, exports: &str) -> Config {
        Config::from_yaml(&format!("source:\n{source}\nexports:\n{exports}")).unwrap()
    }

    const UNREACHABLE: &str = "  type: postgres\n  url: \"postgresql://u:p@127.0.0.1:1/db\"";
    const FULL_EXPORT: &str = "  - name: whole\n    query: SELECT k FROM t\n    mode: full\n    format: parquet\n    destination: { type: local, path: ./out }\n";
    const INCREMENTAL_EXPORT: &str = "  - name: orders\n    query: SELECT k FROM t\n    mode: incremental\n    cursor_column: k\n    format: parquet\n    destination: { type: local, path: ./out }\n";

    /// Only the incremental exports get a verdict, each named by export and cursor column.
    #[test]
    fn admit_exports_names_only_the_incremental_exports() {
        let config = exports_config(UNREACHABLE, &format!("{FULL_EXPORT}{INCREMENTAL_EXPORT}"));
        let got = admit_exports(engines, &config, &config.exports, Path::new("."));
        let names: Vec<_> = got
            .iter()
            .map(|a| (a.export.as_str(), a.column.as_str()))
            .collect();
        assert_eq!(names, vec![("orders", "k")]);
    }

    /// A source that cannot be connected to leaves the cursor unverified with the cause, never refused.
    #[test]
    fn admit_exports_leaves_an_unreachable_source_unverified() {
        let config = exports_config(UNREACHABLE, INCREMENTAL_EXPORT);
        let got = admit_exports(engines, &config, &config.exports, Path::new("."));
        match &got[0].verdict {
            Ok(Admission::Unverified(w)) => assert!(
                w.starts_with("export 'orders': cursor_column 'k' was not checked for NULLs or a renderable type: "),
                "{w}"
            ),
            other => panic!("expected unverified, got {other:?}"),
        }
    }

    /// A query file that cannot be read leaves the cursor unverified with the cause, before any connection.
    #[test]
    fn admit_exports_leaves_an_unreadable_query_unverified() {
        let export = "  - name: orders\n    query_file: absent/orders.sql\n    mode: incremental\n    cursor_column: k\n    format: parquet\n    destination: { type: local, path: ./out }\n";
        let config = exports_config(UNREACHABLE, export);
        let got = admit_exports(
            engines,
            &config,
            &config.exports,
            Path::new("/nonexistent-dir"),
        );
        assert!(matches!(got[0].verdict, Ok(Admission::Unverified(_))));
    }
}
