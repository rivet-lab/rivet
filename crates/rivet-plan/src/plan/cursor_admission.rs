//! The incremental cursor admission seam: which `cursor_column` the cursor can advance past without losing a row.

use std::path::Path;

use crate::answer::{Answer, Evidence, No, Why};
use crate::config::capability::{Capability, EngineCapabilities as _};
use crate::config::{Config, ExportConfig, ExportMode, IncrementalCursorMode, SourceType};
use crate::error::Result;
use crate::plan::build;
use crate::plan::{ExtractionStrategy, ResolvedRunPlan};
use crate::source::Source;
use crate::source::catalog::HoldsNull;
use crate::source::engine_interface::EngineInterface;
use crate::source::keyset_key::{CursorRefusal, Held, KeyShape, column_refusal, cursor_order};
use crate::sql::Statement;
use crate::sql::dialect::{SqlEngine, bytes_as_hex, unquoted};
use crate::types::{EngineTypes, TypeMapping, parse_column_overrides};

/// Whether some of the cursor columns of each row of the export's `query` hold a value: what the catalog proves, and the rows themselves, asked anew on each run within `seconds`, where it does not. A single nullable cursor is refused as declared; of a pair only the rows tell.
fn free_of_null(
    src: &mut dyn Source,
    engine: SqlEngine,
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

/// Refuses a cursor `column` the export declares `text` over a date, time or timestamp of `stored` the server renders: its text order is not its time order.
fn refuse_text_declared_temporal(
    stored: &[TypeMapping],
    types: &dyn crate::types::EngineTypes,
    export: &ExportConfig,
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
    let Some(declared) = first_declared_text(stored, &only, |m| unordered(&m.rivet_type)) else {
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
    let source = config.source.source_type;
    let fallback = export.cursor_fallback_column.as_deref();
    let keys: Vec<&str> = std::iter::once(column).chain(fallback).collect();
    let stored = match crate::source::stored_mappings(src, query, &overrides, &keys) {
        Ok(stored) => stored,
        Err(e) => return Ok(unverified(export, column, &e)),
    };
    refuse_text_declared_temporal(&stored, types, export, column, &overrides)?;
    if seeded!("cursor-column-admitted-at-plan", true, false) {
        return Ok(Admission::Admitted);
    }
    let coalesced = export.incremental_cursor_mode == IncrementalCursorMode::Coalesce;
    let read = (source, types, coalesced);
    if let Some(fallback) = fallback
        && let Some(mapping) = mappings.iter().find(|m| m.column_name == fallback)
    {
        let setting = "cursor_fallback_column";
        admit_order(
            (source, types, true),
            &export.name,
            setting,
            mapping,
            &stored,
        )?;
    }
    admit_order(read, &export.name, "cursor_column", mapping, &stored)?;
    let cursor = Cursor {
        column,
        fallback: coalesced.then_some(fallback).flatten(),
    };
    let tuning = build::batch_tuning(&config.source, config.source.tuning_of(export).as_ref());
    let seconds = tuning.probe_limits().statement_timeout_s;
    let engine = SqlEngine::try_from(config.source.source_type)?;
    match free_of_null(src, engine, query, &cursor, seconds) {
        Ok(answer) => answer
            .settle(|no| null_in_the_cursor(engine, &export.name, &cursor, &no))
            .map(|_| Admission::Admitted),
        Err(e) => Ok(unverified(export, column, &e)),
    }
}

/// Refuse the cursor of `setting`, the column of `mapping`, unless the server sorts it as it compares it; `read` is the engine, its types and whether the read coalesces.
fn admit_order(
    (source, types, coalesced): (SourceType, &dyn EngineTypes, bool),
    export: &str,
    setting: &str,
    mapping: &TypeMapping,
    stored: &[TypeMapping],
) -> Result<()> {
    let column = &mapping.column_name;
    cursor_order(source, types, mapping, stored, coalesced)
        .settle(|no| type_refusal(source, export, setting, column, &no))
        .map(|_| ())
}

/// The refusal of the cursor `column` of `setting`, whose type the cursor cannot advance past.
fn type_refusal(
    source: SourceType,
    export: &str,
    setting: &str,
    column: &str,
    no: &No<CursorRefusal>,
) -> anyhow::Error {
    let refusal = match no {
        No::Cause(refusal) => refusal,
        No::NotKnown(why) => return unlisted_cursor(export, setting, column, why),
    };
    match refusal {
        CursorRefusal::Unordered(key) => {
            unordered_cursor(export, setting, column, key.cause, key.cursor_remedy)
        }
        CursorRefusal::Declared(held) => {
            let remedy = declared_remedy(source, setting, column, *held);
            unordered_cursor(export, setting, column, held.cause(), &remedy)
        }
        CursorRefusal::Unread(cause) => {
            let remedy = "name another column as the cursor";
            unordered_cursor(export, setting, column, &cause.to_string(), remedy)
        }
        CursorRefusal::Unrendered(cause) => crate::error::coded(
            crate::error::codes::PLAN_CURSOR_TYPE_UNSUPPORTED,
            format!(
                "export '{export}': {setting} '{column}' {cause}, so the cursor could never advance past it \
                 and every run would re-read the whole table; nothing was read or written. Use an integer, \
                 decimal, text, date, timestamp or uuid `{setting}:`, or use `mode: full`, or `mode: chunked` \
                 where the table has a key",
            ),
        ),
    }
}

/// The refusal of the cursor `column` of `setting`, whose type rivet never held against the order the server sorts it in.
fn unlisted_cursor(export: &str, setting: &str, column: &str, why: &Why) -> anyhow::Error {
    let named = match why {
        Why::NotListed(native) => format!("is a `{native}`"),
        Why::NotSaid => "has a type the source does not tell".to_string(),
    };
    let cause = format!("{named}, and it is not known that the server sorts it as it compares it");
    let remedy = format!(
        "read the column a second time in `query:`, cast to a number, a text or a timestamp, and name \
         that column in `{setting}:`"
    );
    unordered_cursor(export, setting, column, &cause, &remedy)
}

/// The way on from a cursor `column` that holds `held` and is declared another type: a second column of `query:` the server sorts as it compares.
fn declared_remedy(source: SourceType, setting: &str, column: &str, held: Held) -> String {
    let Ok(engine) = SqlEngine::try_from(source) else {
        return "use another column as the cursor".to_string();
    };
    let second = |suffix: &str| unquoted(engine, &format!("{column}_{suffix}"));
    let (read, name) = match held {
        Held::Bool => {
            return "remove it from `columns:`, or use another column as the cursor".to_string();
        }
        Held::Bytes => (bytes_as_hex(engine, column), second("text")),
        Held::Text => {
            let cast = format!("COALESCE(CAST({column} AS <declared type>), <its lowest value>)");
            (cast, second("value"))
        }
    };
    format!(
        "read the column a second time in `query:`, as `{read} AS {name}`, and name `{name}` in \
         `{setting}:`, so `{column}` keeps its declared type"
    )
}

/// The refusal of the cursor `column` of `setting`, which the server sorts otherwise than it compares.
fn unordered_cursor(
    export: &str,
    setting: &str,
    column: &str,
    cause: &str,
    remedy: &str,
) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::PLAN_CURSOR_TYPE_UNSUPPORTED,
        format!(
            "export '{export}': {setting} '{column}' {cause}, so a run could pass rows it never delivers; \
             nothing was read or written. To go on, {remedy}, or use `mode: full`. If the export has run \
             before, run `rivet state reset -c <config> --export {export}` once: the next run then reads \
             every row, with those an earlier run passed"
        ),
    )
}

/// Refuse a plan another rivet sealed whose read this one would not plan: a key the server sorts by another relation than it compares, or a day compared with text in another form.
pub fn readmit_sealed_seek(
    src: &mut dyn Source,
    engines: fn(SourceType) -> &'static dyn EngineInterface,
    plan: &ResolvedRunPlan,
    sealed_by: &str,
) -> Result<()> {
    let source = plan.source.source_type;
    if SqlEngine::try_from(source).is_err() {
        return Ok(());
    }
    let keys: Vec<&str> = match &plan.strategy {
        ExtractionStrategy::Incremental(cursor) => std::iter::once(cursor.primary_column.as_str())
            .chain(cursor.fallback_column.as_deref())
            .collect(),
        ExtractionStrategy::Keyset(keyset) => keyset.columns().collect(),
        ExtractionStrategy::Snapshot
        | ExtractionStrategy::Chunked(_)
        | ExtractionStrategy::TimeWindow { .. } => {
            return crate::plan::day_admission::readmit_sealed_window(src, plan);
        }
    };
    let (query, overrides) = (plan.typed_query(), &plan.column_overrides);
    let mappings = src.catalog().type_mappings(query, overrides)?;
    let stored = crate::source::stored_mappings(src, query, overrides, &keys)?;
    for key in keys {
        let Some(mapping) = mappings.iter().find(|m| m.column_name == key) else {
            continue;
        };
        if let ExtractionStrategy::Incremental(cursor) = &plan.strategy {
            let coalesced = cursor.mode == IncrementalCursorMode::Coalesce;
            let read = (source, engines(source).types(), coalesced);
            admit_order(read, &plan.export_name, "cursor_column", mapping, &stored)?;
        } else if let Some(cause) =
            column_refusal(source, &mappings, &stored, &[], KeyShape::Single, key)
        {
            crate::rivet_bail!(
                crate::error::codes::PLAN_CHUNK_KEY_UNUSABLE,
                "export '{}': the plan was made by rivet {sealed_by} and pages by '{key}', which {cause}; \
                 nothing was read or written. Run `rivet plan` again, which names the keys it can page by",
                plan.export_name
            );
        }
    }
    Ok(())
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
    use crate::answer::{Evidence, Fact, No, Why};
    use crate::config::{Config, IncrementalCursorMode, SourceType};
    use crate::error::Result;
    use crate::plan::cursor_admission::{
        Admission, admission, admit_exports, admit_incremental_cursor, readmit_sealed_seek,
        type_refusal,
    };
    use crate::plan::test_support::engines;
    use crate::source::keyset_key::samples::{mapping_of, rivet_type_samples};
    use crate::source::keyset_key::{CursorRefusal, cursor_order, cursor_renders};
    use crate::types::OrderBreak;
    use crate::types::{RivetType, TypeMapping};

    const PG: SourceType = SourceType::Postgres;
    use std::path::Path;

    /// What the order of a PostgreSQL cursor rests on, or the cause it is refused by.
    fn judged(
        mapping: &TypeMapping,
        coalesced: bool,
    ) -> std::result::Result<Evidence, CursorRefusal> {
        cursor_order(PG, engines(PG).types(), mapping, &[], coalesced)
            .settle(|no| match no {
                No::Cause(cause) => cause,
                No::NotKnown(why) => panic!("{why:?}"),
            })
            .map(|proof| proof.evidence())
    }

    /// A type the cursor cannot render is refused with its cause, every other one is not.
    #[test]
    fn an_unrenderable_type_has_a_cause() {
        for rivet_type in rivet_type_samples() {
            let mapping = mapping_of(rivet_type.clone());
            let renders = mapping.arrow_type.as_ref().is_some_and(cursor_renders);
            for coalesced in [false, true] {
                let got = judged(&mapping, coalesced);
                assert_eq!(got.is_ok(), renders, "{rivet_type:?} {coalesced}");
            }
        }
    }

    /// The exact cause named for a boolean.
    #[test]
    fn the_cause_names_the_landed_type() {
        assert_eq!(
            judged(&mapping_of(RivetType::Bool), false),
            Err(CursorRefusal::Unrendered(
                "lands as Boolean, a type the cursor cannot render".to_string()
            ))
        );
    }

    /// A type no list of the engine holds is refused by its name, and one the server does not read back by that cause.
    #[test]
    fn a_type_nobody_listed_is_refused_by_its_name() {
        let unread = CursorRefusal::Unread(OrderBreak::NotReadBack);
        for (no, said) in [
            (
                No::NotKnown(Why::NotListed("inet6".to_string())),
                "is a `inet6`",
            ),
            (
                No::Cause(unread),
                "has a type whose printed value the server does not read back",
            ),
        ] {
            let err = type_refusal(SourceType::Mysql, "orders", "cursor_column", "k", &no);
            let text = err.to_string();
            assert!(
                text.contains(&format!("cursor_column 'k' {said}")),
                "{text}"
            );
            crate::error::assert_coded(&err, "RIVET_PLAN_CURSOR_TYPE_UNSUPPORTED", 5);
        }
    }

    /// A decimal cursor, which the keyset seam refuses, stays admitted.
    #[test]
    fn a_decimal_cursor_is_admitted() {
        let decimal = RivetType::Decimal {
            precision: 18,
            scale: 2,
        };
        assert_eq!(
            judged(&mapping_of(decimal), false),
            Ok(Evidence::Fact(Fact::SortsAsItCompares))
        );
    }

    use crate::plan::test_support::describing;
    use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};

    fn config_of(source_type: &str) -> Config {
        Config::from_yaml(&format!(
            "source:\n  type: {source_type}\n  url: \"{source_type}://localhost/test\"\nexports:\n\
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

    /// A MySQL column sorted otherwise than compared is refused as the cursor and as its fallback, with the cause and the way on; an ENUM under `COALESCE` is text and admitted.
    #[test]
    fn a_cursor_sorted_otherwise_than_compared_is_refused_with_its_way_on() {
        let config = config_of("mysql");
        let (single, coalesce) = (
            IncrementalCursorMode::SingleColumn,
            IncrementalCursorMode::Coalesce,
        );
        let described = |k: &str, f: &str| {
            let column = |name: &str, native: &str| {
                let source = crate::types::SourceColumn::simple(name, native, false);
                crate::types::TypeMapping::from_source(&source, RivetType::Int64)
            };
            ScriptedSource::over(
                ScriptedCatalog::default()
                    .mapping(vec![column("k", k), column("f", f)])
                    .nullable(false),
            )
        };
        for (k, f, mode, refused) in [
            (
                "enum",
                "bigint",
                single,
                Some(("cursor_column 'k'", "COALESCE(<column>, '')")),
            ),
            (
                "bit",
                "bigint",
                single,
                Some(("cursor_column 'k'", "AS UNSIGNED")),
            ),
            (
                "bit",
                "bigint",
                coalesce,
                Some(("cursor_column 'k'", "AS UNSIGNED")),
            ),
            (
                "bigint",
                "bit",
                coalesce,
                Some(("cursor_fallback_column 'f'", "AS UNSIGNED")),
            ),
            ("enum", "enum", coalesce, None),
            ("bigint", "bigint", single, None),
        ] {
            let mut export = config.exports[0].clone();
            export.incremental_cursor_mode = mode;
            export.cursor_fallback_column = (mode == coalesce).then(|| "f".to_string());
            let mut probe = described(k, f);
            let query = "SELECT k, f FROM t";
            let got = admission(
                Some(&mut probe),
                engines,
                &config,
                &export,
                &crate::sql::Statement::in_test(query),
                "k",
            );
            match (got, refused) {
                (Ok(Admission::Admitted), None) => {}
                (Err(e), Some((column, way_on))) => {
                    let text = e.to_string();
                    assert!(text.contains(column) && text.contains(way_on), "{text}");
                    assert_eq!(
                        crate::error::code_of(&e).map(|c| c.id),
                        Some(crate::error::codes::PLAN_CURSOR_TYPE_UNSUPPORTED.id)
                    );
                }
                (got, _) => panic!("{k} {f} {mode:?}: {got:?}"),
            }
        }
    }

    /// A source whose `k` and `f` are of type `own` and arrive as `columns:` declares them, and the queries it is asked.
    fn stored_as(own: RivetType) -> ScriptedSource {
        ScriptedSource::over(
            ScriptedCatalog::default()
                .mapping_with(move |_, declared| {
                    let column = |name: &str| {
                        crate::types::TypeMapping::from_source(
                            &crate::types::SourceColumn::simple(name, "native", false),
                            declared.get(name).cloned().unwrap_or_else(|| own.clone()),
                        )
                    };
                    Ok(vec![column("k"), column("f")])
                })
                .nullable(false),
        )
    }

    /// A cursor or a fallback `columns:` declares a type it is not sorted by is refused with the way on, and only a declared one is asked about twice.
    #[test]
    fn a_cursor_declared_out_of_its_own_order_is_refused() {
        let config = config_of("mysql");
        for (declares, mode, named) in [
            (
                "k",
                IncrementalCursorMode::SingleColumn,
                "cursor_column 'k'",
            ),
            (
                "f",
                IncrementalCursorMode::Coalesce,
                "cursor_fallback_column 'f'",
            ),
        ] {
            let mut export = config.exports[0].clone();
            export.incremental_cursor_mode = mode;
            export.cursor_fallback_column = Some("f".into());
            export.columns = [(declares.to_string(), "timestamp".to_string())].into();
            let mut probe = stored_as(RivetType::Text);
            let err = admission(
                Some(&mut probe),
                engines,
                &config,
                &export,
                &crate::sql::Statement::in_test("q"),
                "k",
            )
            .unwrap_err();
            crate::error::assert_coded(&err, "RIVET_PLAN_CURSOR_TYPE_UNSUPPORTED", 5);
            let text = err.to_string();
            assert!(text.contains(named), "{text}");
            assert!(
                text.contains(&format!("CAST({declares} AS <declared type>)")),
                "{text}"
            );
            assert_eq!(probe.catalog.seen_queries.len(), 2);
        }
        let export = config.exports[0].clone();
        let mut plain = stored_as(RivetType::Text);
        let got = admission(
            Some(&mut plain),
            engines,
            &config,
            &export,
            &crate::sql::Statement::in_test("q"),
            "k",
        )
        .unwrap();
        assert_eq!(got, Admission::Admitted);
        assert_eq!(plain.catalog.seen_queries.len(), 1);
    }

    /// The way on from a cursor of bytes is their hex text, as each engine writes it.
    #[test]
    fn a_cursor_of_bytes_is_told_its_engines_hex_text() {
        for (source, hex) in [
            ("postgres", "encode(k, 'hex') AS k_text"),
            ("mysql", "COALESCE(HEX(k), '') AS k_text"),
            ("mssql", "ISNULL(CONVERT(VARCHAR(64), k, 2), '') AS k_text"),
        ] {
            let config = config_of(source);
            let mut export = config.exports[0].clone();
            export.columns = [("k".to_string(), "uuid".to_string())].into();
            let mut probe = stored_as(RivetType::Binary);
            let err = admission(
                Some(&mut probe),
                engines,
                &config,
                &export,
                &crate::sql::Statement::in_test("q"),
                "k",
            )
            .unwrap_err();
            assert!(err.to_string().contains(hex), "{err}");
        }
    }

    /// A fallback the cursor cannot render is refused like a cursor.
    #[test]
    fn a_fallback_the_cursor_cannot_render_is_refused() {
        let config = config_of("postgres");
        let mut export = config.exports[0].clone();
        export.incremental_cursor_mode = IncrementalCursorMode::Coalesce;
        export.cursor_fallback_column = Some("f".into());
        export.columns = [("k".to_string(), "int64".to_string())].into();
        let mut probe = ScriptedSource::over(
            ScriptedCatalog::default()
                .mapping(vec![
                    crate::types::TypeMapping::from_source(
                        &crate::types::SourceColumn::simple("k", "bigint", false),
                        RivetType::Int64,
                    ),
                    crate::types::TypeMapping::from_source(
                        &crate::types::SourceColumn::simple("f", "bytea", false),
                        RivetType::Binary,
                    ),
                ])
                .nullable(false),
        );
        let err = admission(
            Some(&mut probe),
            engines,
            &config,
            &export,
            &crate::sql::Statement::in_test("q"),
            "k",
        )
        .unwrap_err();
        let text = err.to_string();
        assert!(
            text.contains("cursor_fallback_column 'f' lands as Binary"),
            "{text}"
        );
    }

    /// A plan of another rivet over a key this one does not page or continue by is refused by code; a sound one, and a read that seeks nothing, pass.
    #[test]
    fn a_sealed_plan_is_judged_by_the_keys_of_this_rivet() {
        use crate::plan::ExtractionStrategy;
        use crate::plan::contract::KeysetPlan;
        use crate::source::cursor_plan::IncrementalCursorPlan;
        let cursor = || {
            ExtractionStrategy::Incremental(IncrementalCursorPlan {
                primary_column: "k".into(),
                fallback_column: None,
                mode: IncrementalCursorMode::SingleColumn,
                settle: None,
            })
        };
        let page = || {
            ExtractionStrategy::Keyset(KeysetPlan {
                key_column: "k".into(),
                chunk_size: 10,
                checkpoint: false,
                incremental: false,
                parallel: 1,
                key_rest: Vec::new(),
            })
        };
        let unusable = [
            ("RIVET_PLAN_CURSOR_TYPE_UNSUPPORTED", 5),
            ("RIVET_PLAN_CHUNK_KEY_UNUSABLE", 1),
        ];
        for (strategy, own, refused) in [
            (cursor(), RivetType::Binary, Some(unusable[0])),
            (page(), RivetType::Binary, Some(unusable[1])),
            (cursor(), RivetType::Int64, None),
            (page(), RivetType::Int64, None),
            (ExtractionStrategy::Snapshot, RivetType::Binary, None),
        ] {
            let mut plan = crate::plan::test_support::test_plan();
            plan.strategy = strategy;
            let got = readmit_sealed_seek(&mut stored_as(own), engines, &plan, "0.35.0");
            match refused {
                Some((code, exit)) => {
                    crate::error::assert_coded(&got.unwrap_err(), code, exit);
                }
                None => got.unwrap(),
            }
        }
    }

    /// A sealed cursor is judged by its own column and by the way its plan reads it: a boolean declared text is refused under `COALESCE` alone.
    #[test]
    fn a_sealed_cursor_is_judged_as_its_plan_reads_it() {
        use crate::plan::ExtractionStrategy;
        use crate::source::cursor_plan::IncrementalCursorPlan;
        let (single, coalesce) = (
            IncrementalCursorMode::SingleColumn,
            IncrementalCursorMode::Coalesce,
        );
        for (own, declared, mode, refused) in [
            (RivetType::Binary, None, single, true),
            (RivetType::Bool, Some(RivetType::Text), coalesce, true),
            (RivetType::Bool, Some(RivetType::Text), single, false),
        ] {
            let case = format!("{own:?} {mode:?}");
            let mut plan = crate::plan::test_support::test_plan();
            plan.strategy = ExtractionStrategy::Incremental(IncrementalCursorPlan {
                primary_column: "k".into(),
                fallback_column: (mode == coalesce).then(|| "f".to_string()),
                mode,
                settle: None,
            });
            plan.column_overrides = declared.map(|d| ("k".to_string(), d)).into_iter().collect();
            let mut src = ScriptedSource::over(
                ScriptedCatalog::default()
                    .mapping_with(move |_, declared| {
                        let column = |name: &str, own: &RivetType| {
                            crate::types::TypeMapping::from_source(
                                &crate::types::SourceColumn::simple(name, "native", false),
                                declared.get(name).unwrap_or(own).clone(),
                            )
                        };
                        Ok(vec![column("f", &RivetType::Int64), column("k", &own)])
                    })
                    .nullable(false),
            );
            let got = readmit_sealed_seek(&mut src, engines, &plan, "0.35.0");
            assert_eq!(got.is_err(), refused, "{case}");
        }
    }
}
