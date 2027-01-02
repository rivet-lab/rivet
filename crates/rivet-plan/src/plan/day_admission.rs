//! The day admission seam: a text column a `time_window` compares with a day holds its days as `YYYY-MM-DD`.

use crate::answer::{Answer, Evidence, No, Why};
use crate::config::{Config, ExportConfig, ExportMode, SourceType, TimeColumnType};
use crate::error::Result;
use crate::plan::contract::window_opens;
use crate::plan::{ExtractionStrategy, ResolvedRunPlan, build};
use crate::source::Source;
use crate::source::engine_interface::EngineInterface;
use crate::sql::dialect::SqlEngine;
use crate::sql::{KeyBound, KeySeeks, KeySide, Statement};
use crate::types::{ColumnOverrides, RivetType};

/// Most seeks one window is judged by.
const SEEKS: usize = 100;

/// A text below the window that holds digits and starts with no ISO day.
#[derive(Debug, PartialEq, Eq)]
struct OtherForm(String);

/// A window of days over the text `column` of `query`, open from `opens` on, judged by statements of `seconds` at most (0 = no limit).
struct Window<'a> {
    export: &'a str,
    query: &'a Statement,
    column: &'a str,
    opens: chrono::NaiveDate,
    seconds: u64,
}

/// Where the next century begins after the ISO day `text` starts with: a day or a month written first sorts before every year of its two digits.
fn next_century(text: &str) -> Option<String> {
    crate::scalar::parse_date_flexible(text)?;
    let century: u32 = text.get(..2)?.parse().ok()?;
    Some(format!("{:02}", century + 1)).filter(|next| next.len() == 2)
}

/// Whether the texts the window leaves out are days it may leave out: the first one of each century below it is an ISO day, asked by one index seek each; a text without a digit is no day and is passed.
fn iso_days(
    src: &mut dyn Source,
    engine: SqlEngine,
    window: &Window<'_>,
) -> Result<Answer<(), OtherForm>> {
    if seeded!("day-text-form-unchecked", true, false) {
        return Ok(Answer::proven((), Evidence::Rows));
    }
    let seeks = KeySeeks::of(engine, window.query, window.column);
    let until = KeyBound::new(KeySide::Below, window.opens.format("%Y-%m-%d").to_string());
    let mut from = KeyBound::new(KeySide::Past, "");
    for _ in 0..SEEKS {
        let first = seeks.first(&[from, until.clone()]);
        let Some(text) = src.query_scalar_within(&first, window.seconds)? else {
            return Ok(Answer::proven((), Evidence::Rows));
        };
        from = match next_century(&text) {
            Some(next) if next >= until.at => return Ok(Answer::proven((), Evidence::Rows)),
            Some(next) => KeyBound::new(KeySide::From, next),
            None if text.contains(|c: char| c.is_ascii_digit()) => {
                return Ok(Answer::refuted(OtherForm(text)));
            }
            None => KeyBound::new(KeySide::Past, text),
        };
    }
    Ok(Answer::unknown(Why::NotSaid))
}

/// Refuse a `window` whose column is text in the source, whatever `columns:` declares it, and holds a day in another form that the comparison leaves out.
fn refuse_other_day_form(
    src: &mut dyn Source,
    source: SourceType,
    window: &Window<'_>,
) -> Result<()> {
    let (export, column) = (window.export, window.column);
    let mappings = src
        .catalog()
        .type_mappings(window.query, &ColumnOverrides::new())?;
    let text = |m: &crate::types::TypeMapping| {
        m.column_name == column && matches!(m.rivet_type, RivetType::String | RivetType::Text)
    };
    if !mappings.iter().any(text) {
        return Ok(());
    }
    iso_days(src, SqlEngine::try_from(source)?, window)?
        .settle(|no| {
            let found = match no {
                No::Cause(OtherForm(text)) => format!("holds {text:?}"),
                No::NotKnown(_) => format!("holds over {SEEKS} texts below the window"),
            };
            crate::error::coded(
                crate::error::codes::CONFIG_MODE_SETTING_INVALID,
                format!(
                    "export '{export}': time_column `{column}` is text and {found}, which does not start \
                     with a day as `YYYY-MM-DD`; the window compares it with such a day as text, so it is \
                     left out whatever day it means; nothing was read or written. To go on, read it as a \
                     date through `query:` and name that column"
                ),
            )
        })
        .map(|_| ())
}

/// Judges the column the `time_window` of `export` compares with a day, on the plan's own connection or on a new one.
pub(crate) fn admit_window(
    probe: Option<&mut (dyn Source + '_)>,
    engines: fn(SourceType) -> &'static dyn EngineInterface,
    (config, export): (&Config, &ExportConfig),
    query: &Statement,
    seconds: u64,
) -> Result<()> {
    let (Some(column), ExportMode::TimeWindow) = (export.time_column.as_deref(), export.mode)
    else {
        return Ok(());
    };
    let source = config.source.source_type;
    if !compares_text(source, export.time_column_type) {
        return Ok(());
    }
    let window = Window {
        export: &export.name,
        query,
        column,
        opens: window_opens(export.days_window.unwrap_or_default()),
        seconds,
    };
    let judge = |src: &mut dyn Source| refuse_other_day_form(src, source, &window);
    or_go_on(
        match probe {
            Some(src) => judge(src),
            None => build::connect_source(engines, &config.source)
                .and_then(|mut conn| judge(conn.as_mut())),
        },
        &window,
    )
}

/// Judges the window of a plan another rivet sealed, as [`admit_window`] judges it when a plan is made.
pub(crate) fn readmit_sealed_window(src: &mut dyn Source, plan: &ResolvedRunPlan) -> Result<()> {
    let ExtractionStrategy::TimeWindow {
        column,
        column_type,
        days_window,
    } = &plan.strategy
    else {
        return Ok(());
    };
    let source = plan.source.source_type;
    if !compares_text(source, *column_type) {
        return Ok(());
    }
    let window = Window {
        export: &plan.export_name,
        query: plan.typed_query(),
        column,
        opens: window_opens(*days_window),
        seconds: plan.tuning.probe_limits().statement_timeout_s,
    };
    or_go_on(refuse_other_day_form(src, source, &window), &window)
}

/// Whether `source` compares a text column with the day a window of `time_type` opens with as text.
fn compares_text(source: SourceType, time_type: TimeColumnType) -> bool {
    time_type == TimeColumnType::Timestamp
        && SqlEngine::try_from(source)
            .is_ok_and(|engine| !crate::sql::dialect::window_reads_text_as_time(engine))
}

/// The refusal `judged` holds; what the source did not answer is a warning.
fn or_go_on(judged: Result<()>, window: &Window<'_>) -> Result<()> {
    judged.or_else(|e| {
        let refused = crate::error::code_of(&e)
            .is_some_and(|c| c.id == crate::error::codes::CONFIG_MODE_SETTING_INVALID.id);
        if refused {
            return Err(e);
        }
        log::warn!(
            target: "rivet::plan::day_admission",
            "export '{}': whether time_column `{}` holds its days as `YYYY-MM-DD` was not checked: {e:#}",
            window.export,
            window.column
        );
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use crate::config::{SourceType, TimeColumnType};
    use crate::plan::ExtractionStrategy;
    use crate::plan::day_admission::{admit_window, next_century, readmit_sealed_window};
    use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};
    use crate::types::{RivetType, SourceColumn, TypeMapping};

    /// A source whose column `d` is read as `own` unless `columns:` declares it, and whose seeks land on `texts` in turn.
    fn landing(own: RivetType, texts: &[&'static str]) -> ScriptedSource {
        let catalog = ScriptedCatalog::default().mapping_with(move |_, declared| {
            let column = SourceColumn::simple("d", "native", false);
            let read_as = declared.get("d").unwrap_or(&own).clone();
            Ok(vec![TypeMapping::from_source(&column, read_as)])
        });
        let (texts, at) = (texts.to_vec(), std::cell::Cell::new(0));
        ScriptedSource::over(catalog).scalar_with(move |_| {
            at.set(at.get() + 1);
            Ok(texts.get(at.get() - 1).map(|t| t.to_string()))
        })
    }

    /// The config of a window over `d` on `source`, with the lines `more`.
    fn config_of(source: &str, more: &str) -> crate::config::Config {
        let yaml = format!(
            "source: {{ type: {source}, url: '{source}://h/d' }}\nexports:\n  - {{ name: o, query: SELECT d \
             FROM t, {more}, format: csv, destination: {{ type: local, path: ./out }} }}\n"
        );
        serde_yaml_ng::from_str(&yaml).unwrap()
    }

    const WINDOW: &str = "mode: time_window, time_column: d, days_window: 7";

    /// The verdict on the export of `config`, asked on the plan's own connection.
    fn judged(
        src: &mut ScriptedSource,
        config: &crate::config::Config,
    ) -> crate::error::Result<()> {
        let none = |_| panic!("the plan's own connection is asked");
        let query = crate::sql::Statement::in_test("SELECT d FROM t");
        admit_window(Some(src), none, (config, &config.exports[0]), &query, 7)
    }

    /// A text below the window that starts with no ISO day is refused by its value; ISO texts are passed by the century, a text without a digit by itself, and a column that is no text is not asked about.
    #[test]
    fn only_text_in_another_day_form_is_refused() {
        let day_first: &[&str] = &["01/12/2999"];
        for (own, texts, refused, asked) in [
            (RivetType::String, day_first, true, 1),
            (RivetType::Text, day_first, true, 1),
            (RivetType::String, &["0001-01-01", "20/12/2999"], true, 2),
            (RivetType::String, &["-", "2026-1-5"], true, 2),
            (
                RivetType::String,
                &["-", "0001-01-01", "1999-12-31T00:00"],
                false,
                4,
            ),
            (RivetType::String, &[], false, 1),
            (RivetType::String, &["2018-03-01"], false, 1),
            (RivetType::Date, day_first, false, 0),
        ] {
            let mut src = landing(own.clone(), texts);
            let got = judged(&mut src, &config_of("mssql", WINDOW));
            assert_eq!(got.is_err(), refused, "{own:?} {texts:?}");
            assert_eq!(src.seen_timeouts, vec![Some(7); asked], "{own:?} {texts:?}");
            if let (Err(e), Some(last)) = (got, texts.last()) {
                let found = format!("time_column `d` is text and holds {last:?}");
                assert!(e.to_string().contains(&found), "{e:#}");
                crate::error::assert_coded(&e, "RIVET_CONFIG_MODE_SETTING_INVALID", 1);
            }
        }
        let mut endless = landing(RivetType::String, &["-"; 200]);
        judged(&mut endless, &config_of("mssql", WINDOW)).expect_err("not every text was seen");
        assert_eq!(endless.seen_timeouts.len(), 100);
    }

    /// Each seek goes on from the next century, below the day the window opens with.
    #[test]
    fn a_seek_goes_on_from_the_next_century() {
        let mut src = landing(RivetType::String, &["0001-01-01", "1999-12-31"]);
        judged(&mut src, &config_of("postgres", WINDOW)).unwrap();
        for (sql, from) in src.seen_sql.iter().zip(["> E''", ">= E'01'", ">= E'20'"]) {
            assert!(
                sql.contains(&format!("WHERE \"d\" {from} AND \"d\" < E'2")),
                "{sql}"
            );
            assert!(sql.ends_with("ORDER BY \"d\" LIMIT 1"), "{sql}");
        }
        assert_eq!(src.seen_sql.len(), 3);
        assert_eq!(next_century("9999-12-31"), None);
        assert_eq!(next_century("20/12/2999"), None);
    }

    /// The window alone is judged: not a full read, a split by days, a window over numbers, or an Oracle window; a source that does not answer lets the run go on.
    #[test]
    fn the_plan_judges_the_column_a_day_is_compared_with() {
        let numbers = format!("{WINDOW}, time_column_type: unix");
        for (source, mode, refused) in [
            ("mssql", WINDOW, true),
            ("oracle", WINDOW, false),
            ("mssql", numbers.as_str(), false),
            (
                "mssql",
                "mode: chunked, chunk_column: d, chunk_by_days: 1",
                false,
            ),
            ("mssql", "mode: full, time_column: d", false),
        ] {
            let config = config_of(source, mode);
            let got = judged(&mut landing(RivetType::String, &["01/12/2999"]), &config);
            assert_eq!(got.is_err(), refused, "{source} {mode}");
            let silent = ScriptedCatalog::default().mapping_fails("no answer");
            judged(&mut ScriptedSource::over(silent), &config).expect("a run goes on");
        }
    }

    /// A sealed window is judged as a new one, by the column's own type and not by the declared one.
    #[test]
    fn a_sealed_plan_is_judged_as_a_new_one() {
        let window = |column_type| ExtractionStrategy::TimeWindow {
            column: "d".into(),
            column_type,
            days_window: 7,
        };
        let (days, text) = (TimeColumnType::Timestamp, RivetType::String);
        for (strategy, own, source, refused) in [
            (window(days), text.clone(), SourceType::Mssql, true),
            (window(days), text.clone(), SourceType::Oracle, false),
            (
                window(TimeColumnType::Unix),
                text.clone(),
                SourceType::Mssql,
                false,
            ),
            (window(days), RivetType::Date, SourceType::Mssql, false),
            (ExtractionStrategy::Snapshot, text, SourceType::Mssql, false),
        ] {
            let mut plan = crate::plan::test_support::test_plan();
            let case = format!("{strategy:?} {own:?} {source:?}");
            plan.source.source_type = source;
            plan.strategy = strategy;
            plan.column_overrides = [("d".to_string(), RivetType::String)].into();
            let got = readmit_sealed_window(&mut landing(own, &["01/12/2999"]), &plan);
            assert_eq!(got.is_err(), refused, "{case}");
            let silent = ScriptedCatalog::default().mapping_fails("no answer");
            readmit_sealed_window(&mut ScriptedSource::over(silent), &plan).expect(&case);
        }
    }
}
