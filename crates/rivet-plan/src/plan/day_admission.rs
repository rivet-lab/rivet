//! The day admission seam: a text column a `time_window` compares with a day holds its days as `YYYY-MM-DD`.

use crate::answer::{Answer, Evidence, No, Why};
use crate::config::{Config, ExportConfig, ExportMode, SourceType, TimeColumnType};
use crate::error::Result;
use crate::plan::contract::window_opens;
use crate::plan::{ExtractionStrategy, ResolvedRunPlan, build};
use crate::source::Source;
use crate::source::engine_interface::EngineInterface;
use crate::sql::dialect::SqlEngine;
use crate::sql::{KeyBound, KeySeeks, KeySide, Reach, Statement};
use crate::types::{ColumnOverrides, RivetType};

/// Most seeks one window is judged by.
const SEEKS: usize = 5;

/// A text below the window that means a day, or belongs to a column written so, in a form the comparison leaves out.
#[derive(Debug, PartialEq, Eq)]
struct OtherForm(String);

/// A window of days over the text `column` of `query`, open from `opens` on, judged within `seconds` in all (0 = no limit).
struct Window<'a> {
    export: &'a str,
    query: &'a Statement,
    column: &'a str,
    opens: chrono::NaiveDate,
    seconds: u64,
}

/// What a text of a day column is, by the digits it starts with.
#[derive(Debug, PartialEq, Eq)]
enum Text<'a> {
    /// Its first four digits are a year or stand where one would: it sorts among the years.
    Year(i32),
    /// A space, a mark, a day or a month stands before the year, which is `None` when it has not four digits; `head` is what precedes it.
    DayFirst { head: &'a str, year: Option<i32> },
    /// It is no day.
    Other,
}

/// The runs of digits and of letters in `text`, each with what precedes it.
fn groups(text: &str) -> Vec<(&str, &str)> {
    let kind = |c: char| (c.is_ascii_digit(), c.is_alphanumeric());
    let (mut rest, mut runs) = (text, Vec::new());
    while let Some(first) = rest.chars().next() {
        let after = rest.trim_start_matches(|c| kind(c) == kind(first));
        let run = rest.strip_suffix(after).unwrap_or(rest);
        if first.is_alphanumeric() {
            runs.push((text.strip_suffix(rest).unwrap_or_default(), run));
        }
        rest = after;
    }
    runs
}

/// Reads `text` by its first digits.
fn read_text(text: &str) -> Text<'_> {
    let year_of = |run: &str| run.parse().ok().filter(|_| run.len() == 4);
    let groups = groups(text);
    let Some((head, first)) = groups
        .first()
        .filter(|(_, run)| run.starts_with(|c: char| c.is_ascii_digit()))
    else {
        return Text::Other;
    };
    let packed = |form| chrono::NaiveDate::parse_from_str(first, form).is_ok();
    let Some((four, rest)) = first.split_at_checked(4) else {
        return match groups.get(2) {
            Some((head, run)) if first.len() < 3 => Text::DayFirst {
                head,
                year: year_of(run),
            },
            _ => Text::Other,
        };
    };
    if rest.len() == 4 && !packed("%Y%m%d") && (packed("%d%m%Y") || packed("%m%d%Y")) {
        return Text::DayFirst {
            head: four,
            year: year_of(rest),
        };
    }
    match (*head, year_of(four)) {
        ("", Some(year)) => Text::Year(year),
        (head, year) if groups.len() > 2 || head.trim_start().is_empty() => {
            Text::DayFirst { head, year }
        }
        _ => Text::Other,
    }
}

/// Whether `text` starts with the digits of a count of seconds or milliseconds since 1970, and not with a packed day and hour.
fn counts_time(text: &str) -> bool {
    let rest = text.trim_start_matches(|c: char| c.is_ascii_digit());
    let day = text.get(..8).unwrap_or_default();
    let packed = chrono::NaiveDate::parse_from_str(day, "%Y%m%d").is_ok() && day >= "19";
    matches!(text.len() - rest.len(), 10 | 13) && !packed
}

/// `day` in the form of `text` when that one starts with a year but sorts otherwise than `YYYY-MM-DD`, names a month, or counts seconds or milliseconds since 1970.
fn written_as(text: &str, day: chrono::NaiveDate) -> Option<String> {
    let text = text.trim_end();
    let rest = text.trim_start_matches(|c: char| c.is_ascii_digit());
    let instant = || day.and_time(chrono::NaiveTime::MIN).and_utc();
    match (text.len() - rest.len(), rest.chars().next()) {
        (4, Some('-')) if text.len() == 7 => Some(day.format("%Y-%m").to_string()),
        (6, None) => Some(day.format("%Y%m").to_string()),
        (4, Some(joint)) if joint != '-' && !joint.is_alphanumeric() => {
            let day = day.format("%Y-%m-%d").to_string();
            Some(day.replace('-', &joint.to_string()))
        }
        (10, _) if counts_time(text) => Some(instant().timestamp().to_string()),
        (13, _) if counts_time(text) => Some(instant().timestamp_millis().to_string()),
        (8 | 10 | 12 | 14, _) => Some(day.format("%Y%m%d").to_string()),
        _ => None,
    }
}

/// The seconds a next statement may take when `spent` of `seconds` are gone, 0 = no limit.
fn seconds_left(seconds: u64, spent: u64) -> Option<u64> {
    match seconds {
        0 => Some(0),
        _ => seconds.checked_sub(spent).filter(|left| *left > 0),
    }
}

/// Where the next seek starts after `text`, the first one past `from`; a proof or a refusal ends the question.
fn after(
    text: String,
    from: &KeyBound,
    opens: chrono::NaiveDate,
    passed: &mut bool,
) -> std::result::Result<KeyBound, Answer<(), OtherForm>> {
    use chrono::Datelike;
    match read_text(&text) {
        Text::DayFirst { head, year } => match year.filter(|year| *year < opens.year()) {
            Some(_) if !std::mem::replace(passed, true) => Ok(KeyBound::new(
                KeySide::From,
                format!("{head}{:04}", opens.year()),
            )),
            _ => Err(Answer::refuted(OtherForm(text))),
        },
        Text::Year(year) => {
            let last = year / 100 >= opens.year() / 100;
            let counts = counts_time(&text);
            match written_as(&text, opens).filter(|_| last || counts) {
                Some(day) if from.at == day => Err(Answer::refuted(OtherForm(text))),
                Some(day) => Ok(KeyBound::new(KeySide::From, day)),
                None if last => Err(Answer::proven((), Evidence::Rows)),
                None => Ok(KeyBound::new(
                    KeySide::From,
                    format!("{:02}", year / 100 + 1),
                )),
            }
        }
        Text::Other if !from.at.is_empty() && !text.starts_with(|c: char| c.is_ascii_digit()) => {
            Ok(KeyBound::new(KeySide::From, "0"))
        }
        Text::Other => Ok(KeyBound::new(KeySide::Past, text)),
    }
}

/// What the days of `window` are judged over at no pass over its table: the whole column where an index sorts it, the first rows of any other table, nothing for a view, a join or a group.
fn judged_rows(
    src: &mut dyn Source,
    engine: SqlEngine,
    window: &Window<'_>,
) -> Result<Option<Statement>> {
    let Some(reach) = Reach::of(engine, window.query, window.column) else {
        return Ok(None);
    };
    let Some(kind) = reach.kind_sql() else {
        return Ok(None);
    };
    Ok(
        match src.query_scalar_within(&kind, window.seconds)?.as_deref() {
            Some("I") => reach.every_row(),
            Some(_) => reach.head(),
            None => None,
        },
    )
}

/// Whether the texts of `rows` the window leaves out are days it may leave out, asked by the first text of each century below it; not known when the seeks or the seconds run out.
fn iso_days(
    src: &mut dyn Source,
    engine: SqlEngine,
    window: &Window<'_>,
    rows: &Statement,
) -> Result<Answer<(), OtherForm>> {
    if seeded!("day-text-form-unchecked", true, false) {
        return Ok(Answer::proven((), Evidence::Rows));
    }
    let asked = std::time::Instant::now();
    let seeks = KeySeeks::of(engine, rows, window.column);
    let until = KeyBound::new(KeySide::Below, window.opens.format("%Y-%m-%d").to_string());
    let (mut from, mut passed) = (KeyBound::new(KeySide::Past, ""), false);
    for _ in 0..SEEKS {
        let Some(seconds) = seconds_left(window.seconds, asked.elapsed().as_secs()) else {
            break;
        };
        let first = seeks.first(&[from.clone(), until.clone()]);
        let Some(text) = src.query_scalar_within(&first, seconds)? else {
            return Ok(Answer::proven((), Evidence::Rows));
        };
        from = match after(text, &from, window.opens, &mut passed) {
            Ok(next) => next,
            Err(answer) => return Ok(answer),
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
    let engine = SqlEngine::try_from(source)?;
    let Some(rows) = judged_rows(src, engine, window)? else {
        return Ok(());
    };
    match iso_days(src, engine, window, &rows)?.settle(|no| no) {
        Ok(_) => Ok(()),
        Err(No::NotKnown(_)) => {
            let why = "the texts below the window were not read to an end";
            log::warn!(target: "rivet::plan::day_admission", "{}", not_checked(window, why));
            Ok(())
        }
        Err(No::Cause(OtherForm(text))) => Err(crate::error::coded(
            crate::error::codes::CONFIG_MODE_SETTING_INVALID,
            format!(
                "export '{export}': time_column `{column}` is text and holds {text:?}, which does not \
                 start with a day as `YYYY-MM-DD`; the window compares it with such a day as text, so it \
                 is left out whatever day it means; nothing was read or written. To go on, read it as a \
                 date through `query:` and name that column"
            ),
        )),
    }
}

/// What a run says when the days of `window` were not judged, by `why`.
fn not_checked(window: &Window<'_>, why: &str) -> String {
    format!(
        "export '{}': whether time_column `{}` holds its days as `YYYY-MM-DD` was not checked: {why}",
        window.export, window.column
    )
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
        opens: window_opens(
            chrono::Utc::now().date_naive(),
            export.days_window.unwrap_or_default(),
        ),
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
        opens: window_opens(plan.window_day.get(), *days_window),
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
        log::warn!(target: "rivet::plan::day_admission", "{}", not_checked(window, &format!("{e:#}")));
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use crate::config::{SourceType, TimeColumnType};
    use crate::plan::ExtractionStrategy;
    use crate::plan::contract::window_opens;
    use crate::plan::day_admission::{
        Text, Window, admit_window, groups, not_checked, read_text, readmit_sealed_window,
        seconds_left, written_as,
    };
    use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};
    use crate::types::{RivetType, SourceColumn, TypeMapping};

    /// [`landing_in`] a table with an index that sorts `d`.
    fn landing(own: RivetType, texts: &[&'static str]) -> ScriptedSource {
        landing_in(Some("I"), own, texts)
    }

    /// A source whose relation is of `kind`, whose column `d` is read as `own` unless `columns:` declares it, and whose seeks land on `texts` in turn.
    fn landing_in(
        kind: Option<&'static str>,
        own: RivetType,
        texts: &[&'static str],
    ) -> ScriptedSource {
        let catalog = ScriptedCatalog::default().mapping_with(move |_, declared| {
            let column = SourceColumn::simple("d", "native", false);
            let read_as = declared.get("d").unwrap_or(&own).clone();
            Ok(vec![TypeMapping::from_source(&column, read_as)])
        });
        let (texts, at) = (texts.to_vec(), std::cell::Cell::new(0));
        ScriptedSource::over(catalog).scalar_with(move |sql| {
            if !sql.contains("ORDER BY") {
                return Ok(kind.map(str::to_string));
            }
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

    /// A text below the window that means a day the window holds is refused by its value; an old stray, a zero date and a text that is no day are passed, and a column that is no text is not asked about.
    #[test]
    fn only_text_in_another_day_form_is_refused() {
        let day_first: &[&str] = &["01/12/2999"];
        for (own, texts, refused, asked) in [
            (RivetType::String, day_first, true, 1),
            (RivetType::Text, day_first, true, 1),
            (RivetType::String, &["0001-01-01", "20/12/2999"], true, 2),
            (RivetType::String, &["-", "5.12.2999"], true, 2),
            (
                RivetType::String,
                &["\"2018-12-31\"", "\"2999-12-31\""],
                true,
                2,
            ),
            (RivetType::String, &["-", "(05/12/2999)"], true, 2),
            (RivetType::String, &["#1234", "#2999"], false, 3),
            (
                RivetType::String,
                &["1700000000.5", "9999999999.5"],
                true,
                2,
            ),
            (RivetType::String, &["2999010110"], false, 2),
            (RivetType::String, &["01/12/99"], true, 1),
            (RivetType::String, &[" 2999-12-31"], true, 1),
            (RivetType::String, &[" 1999-12-31", "2018-03-01"], false, 2),
            (RivetType::String, &["01/01/1900", "02/01/1900"], true, 2),
            (RivetType::String, &["01/01/1900"], false, 2),
            (RivetType::String, &["2018/03/01", "2999/03/01"], true, 2),
            (RivetType::String, &["2018/03/01", "2018-03-01"], false, 2),
            (RivetType::String, &["2018/03/01"], false, 2),
            (RivetType::String, &["1700000000", "9999999999"], true, 2),
            (
                RivetType::String,
                &["1700000000  ", "9999999999  "],
                true,
                2,
            ),
            (RivetType::String, &["2018-03", "2999-01"], true, 2),
            (RivetType::String, &["0000-00-00", "2018-03-01"], false, 2),
            (RivetType::String, &["-", "-1", "0", "2026-1-5"], false, 4),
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
            assert_eq!(
                src.seen_timeouts,
                vec![Some(7); asked + usize::from(asked > 0)],
                "{own:?} {texts:?}"
            );
            if let (Err(e), Some(last)) = (got, texts.last()) {
                let found = format!("time_column `d` is text and holds {last:?}");
                assert!(e.to_string().contains(&found), "{e:#}");
                crate::error::assert_coded(&e, "RIVET_CONFIG_MODE_SETTING_INVALID", 1);
            }
        }
        let mut endless = landing(RivetType::String, &["-"; 200]);
        judged(&mut endless, &config_of("mssql", WINDOW)).expect("the run goes on with a warning");
        assert_eq!(endless.seen_timeouts.len(), 6);
    }

    /// Each seek goes on from the next century, past the punctuation after two texts of it, and from the year of the window after an old day written day first.
    #[test]
    fn a_seek_goes_on_from_where_a_day_could_be_left_out() {
        let year = window_opens(chrono::Utc::now().date_naive(), 7)
            .format("%Y")
            .to_string();
        let day_first = format!(">= E'01/02/{year}'");
        let this_year: &'static str = format!("01/02/{year}").leak();
        judged(
            &mut landing(RivetType::String, &[this_year]),
            &config_of("postgres", WINDOW),
        )
        .expect_err("a day of the year the window opens in");
        for (texts, starts) in [
            (
                ["0001-01-01", "1999-12-31"],
                ["> E''", ">= E'01'", ">= E'20'"],
            ),
            (["-aa", "-bb"], ["> E''", "> E'-aa'", ">= E'0'"]),
            (["-aa", "0"], ["> E''", "> E'-aa'", "> E'0'"]),
            (["-aa", "01/02/1999"], ["> E''", "> E'-aa'", &day_first]),
        ] {
            let mut src = landing(RivetType::String, &texts);
            judged(&mut src, &config_of("postgres", WINDOW)).unwrap();
            assert_eq!(src.seen_sql.len(), 4, "{texts:?}");
            for (sql, from) in src.seen_sql.iter().skip(1).zip(starts) {
                assert!(
                    sql.contains(&format!("WHERE \"d\" {from} AND \"d\" < E'2")),
                    "{sql}"
                );
                assert!(sql.ends_with("ORDER BY \"d\" LIMIT 1"), "{sql}");
            }
        }
    }

    /// An index is sought over the whole column, a table without one over its first rows alone, and a view or a join not at all.
    #[test]
    fn no_question_reads_the_table_once_more() {
        let config = config_of("postgres", WINDOW);
        let ask = |kind, query: &str| {
            let mut src = landing_in(kind, RivetType::String, &["01/12/2999"]);
            let query = crate::sql::Statement::in_test(query);
            let none = |_| panic!("the plan's own connection is asked");
            let of = (&config, &config.exports[0]);
            let refused = admit_window(Some(&mut src), none, of, &query, 7).is_err();
            (refused, src.seen_sql)
        };
        for (kind, query, over) in [
            (
                Some("I"),
                "SELECT d FROM t",
                Some("(SELECT d AS \"d\" FROM t)"),
            ),
            (Some("T"), "SELECT d FROM t", Some("FROM t LIMIT 100)")),
            (
                Some("T"),
                "SELECT d FROM t WHERE a = 1",
                Some("(SELECT * FROM t LIMIT 100) t WHERE a = 1)"),
            ),
            (None, "SELECT d FROM v", None),
        ] {
            let (refused, asked) = ask(kind, query);
            assert_eq!(refused, over.is_some(), "{query}");
            assert_eq!(asked.len(), 1 + usize::from(refused), "{query}");
            let sought = asked.get(1).zip(over);
            assert!(
                sought.is_none_or(|(sql, over)| sql.contains(over)),
                "{asked:?}"
            );
        }
        let join = ask(Some("I"), "SELECT d FROM t JOIN u ON t.id = u.id");
        assert_eq!(join, (false, Vec::new()));
    }

    /// A text is read by its first digits: a year, a day or a month before the year, or no day.
    #[test]
    fn a_text_is_read_by_its_first_digits() {
        let day_first = |head, year| Text::DayFirst { head, year };
        for (text, read) in [
            ("2026-12-05", Text::Year(2026)),
            ("2026/12/05 10:00", Text::Year(2026)),
            ("20261205", Text::Year(2026)),
            ("12345", Text::Year(1234)),
            ("0000-00-00", Text::Year(0)),
            ("05/12/2026 10:00", day_first("05/12/", Some(2026))),
            ("5-Dec-2026", day_first("5-Dec-", Some(2026))),
            ("05Dec2026", day_first("05Dec", Some(2026))),
            ("05.12.26", day_first("05.12.", None)),
            ("05122026", day_first("0512", Some(2026))),
            ("12312026", day_first("1231", Some(2026))),
            (" 2026-12-05", day_first(" ", Some(2026))),
            (" 20261205", day_first(" ", Some(2026))),
            ("\"2026-12-05\"", day_first("\"", Some(2026))),
            ("(05/12/2026)", day_first("(05/12/", Some(2026))),
            ("-05/12/26", day_first("-05/12/", None)),
            ("#1234", Text::Other),
            ("#1234 5", Text::Other),
            ("202/10/2026", Text::Other),
            ("99991399", Text::Year(9999)),
            ("12/2026", Text::Other),
            ("202", Text::Other),
            ("0", Text::Other),
            ("-1", Text::Other),
            ("é 5/12/2026", Text::Other),
            ("Dec 5 2026", Text::Other),
            ("", Text::Other),
        ] {
            assert_eq!(read_text(text), read, "{text}");
        }
        assert_eq!(groups(" 5é-12"), [(" ", "5"), (" 5", "é"), (" 5é-", "12")]);
    }

    /// The day a window opens with is written as the column writes its own, where that form sorts otherwise; the seconds of the question are shared by its seeks.
    #[test]
    fn a_day_is_written_as_the_column_writes_it() {
        let day = chrono::NaiveDate::from_ymd_opt(2026, 12, 5).unwrap();
        for (text, want) in [
            ("2018/01/31", Some("2026/12/05")),
            ("2018 01 31", Some("2026 12 05")),
            ("20180131", Some("20261205")),
            ("20180131T10", Some("20261205")),
            ("1700000000", Some("1796428800")),
            ("1700000000000", Some("1796428800000")),
            ("1700000000.25", Some("1796428800")),
            ("2018013110", Some("20261205")),
            ("1800010110", Some("1796428800")),
            ("201801311059", Some("20261205")),
            ("2018013110590", None),
            ("20180131105900", Some("20261205")),
            ("170000000000", Some("20261205")),
            ("17000000000", None),
            ("1700000000   ", Some("1796428800")),
            ("201801", Some("202612")),
            ("2018-01", Some("2026-12")),
            ("2018-01-31", None),
            ("2018W01", None),
            ("2018", None),
        ] {
            assert_eq!(written_as(text, day).as_deref(), want, "{text}");
        }
        let query = crate::sql::Statement::in_test("SELECT d FROM t");
        let window = Window {
            export: "o",
            query: &query,
            column: "d",
            opens: day,
            seconds: 7,
        };
        let said =
            "export 'o': whether time_column `d` holds its days as `YYYY-MM-DD` was not checked: w";
        assert_eq!(not_checked(&window, "w"), said);
        for (seconds, spent, left) in [
            (0, 9, Some(0)),
            (5, 0, Some(5)),
            (5, 4, Some(1)),
            (5, 5, None),
            (5, 6, None),
        ] {
            assert_eq!(seconds_left(seconds, spent), left);
        }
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

    /// Every plan of a window is judged before it is made.
    #[test]
    fn a_plan_is_not_made_over_text_in_another_day_form() {
        let plan = |texts| {
            let config = config_of("mssql", WINDOW);
            let mut src = landing(RivetType::String, texts);
            let at = std::path::Path::new(".");
            let export = &config.exports[0];
            let engines = crate::plan::test_support::engines;
            crate::plan::build::build_plan_on(
                Some(&mut src),
                engines,
                &config,
                export,
                at,
                false,
                false,
                false,
                None,
            )
        };
        plan(&["2018-03-01"]).expect("ISO text");
        let refused = plan(&["01/12/2999"]).expect_err("a day written day first");
        crate::error::assert_coded(&refused, "RIVET_CONFIG_MODE_SETTING_INVALID", 1);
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
            plan.base_query = crate::sql::Statement::in_test("SELECT d FROM t");
            plan.column_overrides = [("d".to_string(), RivetType::String)].into();
            let got = readmit_sealed_window(&mut landing(own, &["01/12/2999"]), &plan);
            assert_eq!(got.is_err(), refused, "{case}");
            let silent = ScriptedCatalog::default().mapping_fails("no answer");
            readmit_sealed_window(&mut ScriptedSource::over(silent), &plan).expect(&case);
        }
    }
}
