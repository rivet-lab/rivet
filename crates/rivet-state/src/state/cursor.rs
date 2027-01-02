use crate::config::destination::{continues_at, named_place};
use crate::config::unit_name::split_giant;
use crate::error::Result;
use crate::sql::Sighting;
use crate::state::checkpoint;
use crate::types::CursorState;

use crate::state::metrics::whole_runs;
use crate::state::row::StateParam;
use crate::state::run_shape::table_of_field;
use crate::state::{RunShape, StateStore};

/// How many exports one `reset_all` statement names.
const RESET_BATCH: usize = 100;

/// `?from, ?from+1, ...` for `count` bound values.
pub(super) fn placeholders(from: usize, count: usize) -> String {
    (from..from + count)
        .map(|i| format!("?{i}"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Whether the stored cursor `owner` is `expected`; a `legacy` row may name only the first column of its `coalesce(`.
fn identity_matches(owner: &str, expected: &str, legacy: bool) -> bool {
    if owner == expected {
        return true;
    }
    legacy
        && expected
            .strip_prefix("coalesce(")
            .and_then(|rest| rest.strip_prefix(owner))
            .is_some_and(|rest| rest.starts_with(','))
}

/// Whether two recorded streams provably name different objects.
pub(super) fn streams_differ(stored: &str, now: &str) -> bool {
    let qualifies = |long: &str, short: &str| {
        long.strip_suffix(short)
            .is_some_and(|q| q.is_empty() || q.ends_with('.'))
    };
    !stored.is_empty()
        && !now.is_empty()
        && !qualifies(stored, now)
        && !qualifies(now, stored)
        && seeded!(
            "progress-inherited-by-another-stream",
            stored.is_empty(),
            true
        )
}

/// What follows the rows in a population that names the collection incarnation its progress was written against.
const INCARNATION: &str = " ; collection created as ";

/// The population `rows` names, bound to the collection incarnation `incarnation` when the source has one.
pub fn population_of(rows: String, incarnation: Option<&str>) -> String {
    match incarnation {
        Some(incarnation) => format!("{rows}{INCARNATION}{incarnation}"),
        None => rows,
    }
}

/// What an incarnation starts with when it is the tables a query reads, as a JSON list of [`FoundTable`].
const FOUND: &str = "tables ";

/// A table of a query as its source found it for the login the run reads as.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct FoundTable {
    pub schema: String,
    pub table: String,
    /// Whether the query itself writes that schema, so no login picked it.
    pub written: bool,
    /// The number the source's catalog gives the table, when it has one.
    pub number: Option<String>,
    /// The database the server found it in, as the server spells it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
    /// What the server told of the table last, where that is more than the number it had at first.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seen: Option<Sighting>,
}

impl FoundTable {
    /// The `table` of a query found in `schema`; `written` is the schema the query names it by.
    pub fn new(schema: &str, written: Option<&str>, table: &str, number: Option<String>) -> Self {
        Self {
            schema: schema.to_string(),
            table: table.to_string(),
            written: written.is_some_and(|w| w.eq_ignore_ascii_case(schema)),
            number,
            database: None,
            seen: None,
        }
    }

    /// The last look at the table, if the server numbers it.
    pub fn sighting(&self) -> Option<Sighting> {
        let first = || {
            let number = self.number.clone()?;
            Some(Sighting { number, log: None })
        };
        self.seen.clone().or_else(first)
    }

    /// This table under the number `was` first had: its source says both are one table.
    pub fn kept_as(self, was: &Self) -> Self {
        let number = was.number.clone();
        let tells = |s: &Sighting| s.log.is_some() || Some(&s.number) != number.as_ref();
        Self {
            seen: self.sighting().filter(tells),
            number,
            ..self
        }
    }

    /// This table, which took the name of `was`, under a number that is not that of `was`: its source can tell two tables apart that have one number.
    pub fn in_place_of(self, was: &Self) -> Self {
        let number = self
            .number
            .map(|number| match Some(&number) == was.number.as_ref() {
                true => format!("{number}, of another table"),
                false => number,
            });
        Self { number, ..self }
    }

    /// Whether both are found under one name.
    pub fn is_namesake(&self, other: &Self) -> bool {
        (&self.schema, &self.table) == (&other.schema, &other.table)
    }

    /// The table with its schema, a part that is no plain name in double quotes.
    pub fn name(&self) -> String {
        let part = |name: &str| {
            let plain = |c: char| c.is_alphanumeric() || matches!(c, '_' | '$' | '#');
            match !name.is_empty() && name.chars().all(plain) {
                true => name.to_string(),
                false => format!("\"{}\"", name.replace('"', "\"\"")),
            }
        };
        format!("{}.{}", part(&self.schema), part(&self.table))
    }
}

/// The incarnation of `tables`, each named once; `None` when none is known.
pub fn incarnation_of_tables(tables: &[FoundTable]) -> Option<String> {
    let mut seen: Vec<&FoundTable> = Vec::new();
    for table in tables {
        if !seen.contains(&table) {
            seen.push(table);
        }
    }
    let list = serde_json::to_string(&seen).ok()?;
    (!seen.is_empty()).then(|| format!("{FOUND}{list}"))
}

/// The tables `incarnation` lists: `None` for a collection's, empty for a list that cannot be read.
fn tables_of(incarnation: &str) -> Option<Vec<FoundTable>> {
    let list = incarnation.strip_prefix(FOUND)?;
    Some(serde_json::from_str(list).unwrap_or_default())
}

/// A table that was dropped and created again under the name progress was written reading, with the catalog's two numbers of it.
#[derive(Debug, PartialEq, Eq)]
struct Recreated {
    table: String,
    was: String,
    now: String,
}

impl Recreated {
    /// The first table of `now` that `was` lists with another number in the same database.
    fn between(was: &[FoundTable], now: &[FoundTable]) -> Option<Self> {
        if databases_moved(was, now).is_some() {
            return None;
        }
        now.iter().find_map(|table| {
            let number = table.number.as_ref()?;
            let then = was.iter().filter(|t| t.is_namesake(table));
            let was = then.flat_map(|t| &t.number).find(|was| *was != number)?;
            Some(Self {
                table: table.name(),
                was: was.clone(),
                now: number.clone(),
            })
        })
    }

    /// The table by one of its numbers, as a message names it.
    fn numbered(&self, number: &str) -> String {
        format!("{} (number {number} in the source's catalog)", self.table)
    }
}

/// The schemas a login picked for `table` according to `found`; when it picked none, the ones the query writes, and `true`.
fn schemas_of<'a>(found: &'a [FoundTable], table: &str) -> (Vec<&'a str>, bool) {
    let schemas = |written: bool| -> Vec<&'a str> {
        let named = found.iter().filter(|t| t.table == table);
        named
            .filter(|t| t.written == written)
            .map(|t| t.schema.as_str())
            .collect()
    };
    let picked = schemas(false);
    match picked.is_empty() {
        true => (schemas(true), true),
        false => (picked, false),
    }
}

/// The schemas the tables two lists both name were found in then and are found in now, when those differ and the query did not write both.
fn schemas_moved(was: &[FoundTable], now: &[FoundTable]) -> Option<(String, String)> {
    let (mut then, mut since) = (Vec::new(), Vec::new());
    for FoundTable { table, .. } in was {
        let ((old, old_written), (new, new_written)) =
            (schemas_of(was, table), schemas_of(now, table));
        if new.is_empty() || old == new || (old_written && new_written) {
            continue;
        }
        for (all, some) in [(&mut then, old), (&mut since, new)] {
            for s in some {
                if !all.contains(&s) {
                    all.push(s);
                }
            }
        }
    }
    (!then.is_empty()).then(|| (then.join(", "), since.join(", ")))
}

/// The databases two lists were found in, when both tell one and they differ.
fn databases_moved<'a>(was: &'a [FoundTable], now: &'a [FoundTable]) -> Option<(&'a str, &'a str)> {
    let told = |found: &'a [FoundTable]| found.iter().find_map(|t| t.database.as_deref());
    told(was).zip(told(now)).filter(|(was, now)| {
        was != now && seeded!("database-of-progress-not-compared", false, true)
    })
}

/// The places the tables two lists both name were found in then and are found in now, when those differ: the databases, else the schemas.
fn moved(was: &[FoundTable], now: &[FoundTable]) -> Option<(String, String)> {
    let named =
        |kind: &str, was: &str, now: &str| (format!("{kind} {was}"), format!("{kind} {now}"));
    match databases_moved(was, now) {
        Some((was, now)) => Some(named("database", was, now)),
        None => schemas_moved(was, now).map(|(was, now)| named("schema", &was, &now)),
    }
}

/// Whether two incarnations are of one source: the same collection, or tables none of which moved.
fn one_incarnation(a: &str, b: &str) -> bool {
    match (tables_of(a), tables_of(b)) {
        (Some(a), Some(b)) => moved(&a, &b).is_none(),
        _ => a == b,
    }
}

/// `population` as a message quotes it: a collection's incarnation is told, the schemas of a query's tables are not.
fn quoted(population: &str) -> &str {
    match rows_and_incarnation(population) {
        (rows, Some(found)) if found.starts_with(FOUND) => rows,
        _ => population,
    }
}

/// The tables `population` lists, none when it lists none.
fn tables_in(population: &str) -> Vec<FoundTable> {
    let incarnation = rows_and_incarnation(population).1;
    incarnation.and_then(tables_of).unwrap_or_default()
}

/// Whether `stored` names the rows of `now` and no incarnation, no table's number or no database, and `now` names one.
fn lacks_the_incarnation(stored: &str, now: &str) -> bool {
    let incarnation = |p| {
        rows_and_incarnation(p)
            .1
            .is_some_and(|i| tables_of(i) != Some(Vec::new()))
    };
    let numbers = |p| tables_in(p).iter().any(|t| t.number.is_some());
    let databases = |p| tables_in(p).iter().any(|t| t.database.is_some());
    let lacks = (!incarnation(stored) && incarnation(now))
        || (!numbers(stored) && numbers(now))
        || (!databases(stored) && databases(now));
    lacks && same_rows(stored, now)
}

/// Whether `now` tells of a later look at the tables of `stored` than `stored` does.
fn seen_since(stored: &str, now: &str) -> bool {
    let looks = |p| {
        let tables = tables_in(p).into_iter();
        tables.map(|t| t.seen).collect::<Vec<_>>()
    };
    let now = looks(now);
    now.iter().any(Option::is_some) && looks(stored) != now
}

/// A population split into its rows and the incarnation it names, if any.
fn rows_and_incarnation(population: &str) -> (&str, Option<&str>) {
    match population.rsplit_once(INCARNATION) {
        Some((rows, incarnation)) => (rows, Some(incarnation)),
        None => (population, None),
    }
}

/// Whether two recorded row sets are one: the same text, or a query as written and a substituted query that fills its `${...}` placeholders (what a plan sealed before templates were recorded carries).
fn same_rows(a: &str, b: &str) -> bool {
    let ((a_rows, a_incarnation), (b_rows, b_incarnation)) =
        (rows_and_incarnation(a), rows_and_incarnation(b));
    let another = a_incarnation
        .zip(b_incarnation)
        .is_some_and(|(x, y)| !one_incarnation(x, y));
    !another && (a_rows == b_rows || fills(a_rows, b_rows) || fills(b_rows, a_rows))
}

/// Whether `text` holds no placeholder and is `template` with each of its placeholders replaced by some text.
fn fills(template: &str, text: &str) -> bool {
    let around = crate::config::literal_parts;
    matches!((around(template), around(text)), (Some(parts), None) if joins(&parts, text))
}

/// Whether `text` is `parts` in order with some text between each two.
fn joins(parts: &[String], text: &str) -> bool {
    let [first, inner @ .., last] = parts else {
        return false;
    };
    let between = text.strip_prefix(first.as_str());
    let Some(between) = between.and_then(|t| t.strip_suffix(last.as_str())) else {
        return false;
    };
    inner
        .iter()
        .try_fold(between, |rest, part| {
            rest.split_once(part.as_str()).map(|(_, tail)| tail)
        })
        .is_some()
}

/// Where the parts of an export land and in what format.
#[derive(Debug, Clone, PartialEq, Eq, Default, serde::Deserialize)]
pub struct Landing {
    /// The destination URI as the config writes it, `{date}`-style placeholders in place.
    pub destination: String,
    /// The output format (`FormatType::label`); empty when the key names none.
    pub format: String,
}

impl Landing {
    /// The landing a progress row stores in `export_state.destination`; `None` for a value this type did not write.
    fn stored(text: &str) -> Option<Self> {
        serde_json::from_str(text).ok()
    }

    /// The text `export_state.destination` holds for this landing.
    fn to_stored(&self) -> String {
        serde_json::json!({"destination": self.destination, "format": self.format}).to_string()
    }

    /// This landing as a message names it.
    fn worded(&self) -> String {
        format!("{} as {}", self.destination, self.format)
    }

    /// Whether a recorded part proves a cursor stored for this landing was not delivered where `now` delivers.
    fn another_than(&self, now: &Landing, export: &str) -> bool {
        let both = |a: &str, b: &str| !a.is_empty() && !b.is_empty();
        let moved = both(&self.destination, &now.destination)
            && !continues_at(&self.destination, &now.destination, export);
        seeded!(
            "cursor-continued-into-another-destination",
            moved && (both(&self.format, &now.format) && self.format != now.format),
            moved || (both(&self.format, &now.format) && self.format != now.format)
        )
    }
}

/// `stream` as the source resolves it: an unqualified name under a one-schema `search_path` is that schema's.
fn resolved(stream: &str, schema: &str) -> String {
    let unresolved = stream.is_empty() || stream.contains('.');
    if unresolved || schema.is_empty() || schema.contains(',') {
        return stream.to_string();
    }
    format!("{schema}.{stream}")
}

/// The stream parts a progress row holds; `None` for a part written before it was recorded.
struct StoredStream {
    stream: Option<String>,
    schema: Option<String>,
    population: Option<String>,
}

impl StoredStream {
    /// What the row was written reading and what `key` reads now, when a recorded part proves them different streams.
    fn another_than(&self, key: &ProgressKey) -> Option<(String, String)> {
        let schema = self.schema.as_deref();
        let now = resolved(&key.stream, &key.schema);
        if let Some(stream) = &self.stream {
            let was = resolved(stream, schema.unwrap_or_default());
            if streams_differ(&was, &now) {
                return Some((was, now));
            }
            let both_unqualified = !stream.contains('.') && !key.stream.contains('.');
            if let Some(schema) = schema.filter(|s| {
                seeded!(
                    "progress-inherited-by-another-schema",
                    !both_unqualified,
                    both_unqualified
                ) && *s != key.schema
            }) {
                let under = |name: &str, s: &str| {
                    let name = if name.is_empty() { "its query" } else { name };
                    match s {
                        "" => format!("{name} under the server's own search_path"),
                        s => format!("{name} under search_path {s}"),
                    }
                };
                return Some((under(stream, schema), under(&key.stream, &key.schema)));
            }
        }
        let rows = |population: &str| format!("{now} ({})", quoted(population));
        let moved_from = |was: &str| {
            let (was, then) = rows_and_incarnation(was);
            let (now, since) = rows_and_incarnation(&key.population);
            let (then, since) = (tables_of(then?)?, tables_of(since?)?);
            moved(&then, &since).filter(|_| same_rows(was, now))
        };
        self.population
            .as_ref()
            .filter(|was| {
                seeded!(
                    "progress-inherited-by-an-edited-filter",
                    key.population.is_empty(),
                    !key.population.is_empty()
                ) && !same_rows(was, &key.population)
            })
            .map(|was| match moved_from(was) {
                Some((was, now)) => (key.found_in(&was), key.found_in(&now)),
                None => (rows(was), rows(&key.population)),
            })
    }
}

impl StoredStream {
    /// The table `key` reads that was created again since the row was written.
    fn recreated(&self, key: &ProgressKey) -> Option<Recreated> {
        let was = tables_in(self.population.as_deref()?);
        Recreated::between(&was, &tables_in(&key.population))
            .filter(|_| seeded!("recreated-table-read-on", false, true))
    }
}

/// What the row of a progress key holds: the run it is anchored on with that run's owner, the progress a run of the key would continue from (worded) with the stream it was written reading, and the cursor a clean run would seek from with the landing it was stored for (`None`: before landings were recorded).
#[derive(Default)]
struct StoredProgress {
    anchor: Option<(String, String)>,
    held: Option<(String, StoredStream)>,
    landed: Option<(String, Option<Landing>)>,
}

/// What `rivet state accept` found on the row of a progress key.
#[derive(Debug, PartialEq, Eq)]
pub enum Accepted {
    /// The row holds no progress a run of the key would continue from.
    NoProgress,
    /// The progress already belongs to what the key reads.
    Unchanged,
    /// The progress `held` was re-bound from the stream `was` to the stream `now`; `recreated` when only a table of it was created again.
    Rebound {
        held: String,
        was: String,
        now: String,
        recreated: bool,
    },
    /// The progress `held`, stored under the source `from`, was moved onto the key's source.
    Rekeyed { held: String, from: String },
}

/// The progress a run would continue from, worded for a message.
fn held_progress(
    cursor: Option<&str>,
    anchor: Option<&str>,
    continues_high_water: bool,
) -> Option<String> {
    match (anchor, cursor) {
        (Some(run), _) => Some(format!("interrupted run {run}")),
        (None, Some(v)) if continues_high_water => Some(format!("cursor `{v}`")),
        _ => None,
    }
}

/// A progress row of an export as it is weighed against a run of another source.
struct ElsewhereRow {
    source: String,
    cursor: Option<String>,
    landing: Option<String>,
    run: Option<String>,
    run_wrote: Option<String>,
    run_started: Option<String>,
}

impl ElsewhereRow {
    /// Where this progress was delivered: what the run ledger holds for its interrupted run, else what the row records.
    fn destination(&self) -> Option<String> {
        let wrote = self.run_wrote.clone().filter(|_| self.run.is_some());
        let landed = || {
            self.landing
                .as_deref()
                .and_then(Landing::stored)
                .map(|landing| landing.destination)
        };
        wrote.or_else(landed).filter(|place| !place.is_empty())
    }
}

/// Whether two source keys name one engine.
fn same_engine(a: &str, b: &str) -> bool {
    a.split_once("://").map(|(engine, _)| engine) == b.split_once("://").map(|(engine, _)| engine)
}

/// A stored source key as a message shows it; one cut inside a password shows its engine only.
pub fn shown_source(key: &str) -> String {
    match key.split_once("://") {
        Some((engine, _))
            if crate::config::key_cut_in_a_password(&crate::config::canonical_source_key(key)) =>
        {
            format!("{engine}://<recorded without its server>")
        }
        _ => key.to_string(),
    }
}

/// The mode a range-chunk run records as the owner of its anchor (`ExtractionStrategy::mode_label`).
const CHUNKED: &str = "chunked";
/// The owner of an anchor written before owners were recorded: only a keyset run anchored on this row then.
const KEYSET: &str = "keyset";

/// The command that abandons an interrupted run owned by `owner`.
fn abandon_command(owner: &str, export_name: &str) -> String {
    let verb = if owner == CHUNKED {
        "reset-chunks"
    } else {
        "reset"
    };
    format!("rivet state {verb} -c <config> --export {export_name}")
}

/// The settings that checkpoint a run of mode `owner`, as a refusal names them.
fn checkpoint_settings(owner: &str) -> &'static str {
    if owner == CHUNKED {
        "`chunk_checkpoint: true`"
    } else {
        "`chunk_checkpoint: true`, `keyset_incremental: true` or MongoDB's \
         `source.mongo.resume: true`, whichever it had"
    }
}

/// The cursor column an incremental run's `key_descriptor_json` names, or `None` for any other strategy's descriptor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProgressKey {
    /// Row part: the export's name.
    pub export_name: String,
    /// Row part: the source key (`SourceConfig::state_key`).
    pub source: String,
    /// The source key an earlier release cut from the same URL (`SourceConfig::superseded_state_key`).
    pub superseded_source: Option<String>,
    /// Compared part: the relation the query's outermost `FROM` names; empty when it names none.
    pub stream: String,
    /// Compared part: the `search_path` an unqualified `stream` is resolved in.
    pub schema: String,
    /// Compared part: the rows the query selects (`sql::row_set`); empty when the key names none.
    pub population: String,
    /// Compared part: the cursor column or keyset key; `None` for a strategy that stores no cursor.
    pub column: Option<String>,
    /// Compared part: where the parts land and in what format.
    pub landing: Landing,
    /// The mode that owns a run this plan leaves interrupted (`ExtractionStrategy::mode_label`).
    pub mode: &'static str,
    /// Whether a clean run seeks from a committed high-water.
    pub continues_high_water: bool,
    /// Whether this plan continues an interrupted run of its own mode (`ExtractionStrategy::is_resumable`).
    pub resumable: bool,
    /// What shapes the bytes this plan writes; recorded with the run it opens and compared with the run it continues.
    pub shape: RunShape,
}

impl ProgressKey {
    /// This key's relation as a message names it when the server finds it in `place`.
    fn found_in(&self, place: &str) -> String {
        match self.stream.as_str() {
            "" => format!("its query in {place}"),
            stream => format!("{stream} in {place}"),
        }
    }

    /// The key of a range-chunk stream with no compared parts, as a fixture outside the crate names one.
    pub fn chunked(export_name: &str, source: &str) -> Self {
        Self {
            export_name: export_name.into(),
            source: source.into(),
            superseded_source: None,
            stream: String::new(),
            schema: String::new(),
            population: String::new(),
            column: None,
            landing: Landing::default(),
            mode: CHUNKED,
            continues_high_water: false,
            resumable: true,
            shape: Default::default(),
        }
    }

    /// The key of a CDC stream: its compared part is the set of tables it captures.
    pub fn cdc(export_name: &str, source: &str, tables: &[String]) -> Self {
        let mut tables = tables.to_vec();
        tables.sort();
        Self {
            export_name: export_name.into(),
            source: source.into(),
            superseded_source: None,
            stream: serde_json::Value::from(tables).to_string(),
            schema: String::new(),
            population: String::new(),
            column: None,
            landing: Landing::default(),
            mode: "cdc",
            continues_high_water: false,
            resumable: false,
            shape: Default::default(),
        }
    }
}

/// Stored progress as one run may use it; obtained only from [`Progress::claim`].
pub struct ProgressClaim<'s> {
    state: &'s StateStore,
    key: ProgressKey,
}

impl ProgressClaim<'_> {
    /// The key this claim was granted for.
    pub fn key(&self) -> &ProgressKey {
        &self.key
    }

    /// Record how the tables of this stream were seen by the run that ends now; for a run that succeeded, since a failed one leaves the stored progress as it found it.
    pub fn keep_last_look(&self) -> Result<()> {
        let (name, source) = (&self.key.export_name, &self.key.source);
        let db = &self.state.db;
        let stored: Option<Option<String>> = db.query_opt(
            "SELECT population FROM export_state WHERE export_name = ?1 AND prefix = ?2",
            &[name.as_str().into(), source.as_str().into()],
            |r| r.opt_text(0),
        )?;
        let population = self.key.population.as_str();
        if stored
            .flatten()
            .is_some_and(|was| same_rows(&was, population) && seen_since(&was, population))
        {
            db.execute(
                "UPDATE export_state SET population = ?3 WHERE export_name = ?1 AND prefix = ?2",
                &[
                    name.as_str().into(),
                    source.as_str().into(),
                    population.into(),
                ],
            )?;
        }
        Ok(())
    }

    /// The stored cursor, refused when it was written for another progress column.
    pub fn cursor(&self) -> Result<CursorState> {
        let column = self.key.column.as_deref().ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::INTERNAL_STATE_INVARIANT,
                format!(
                    "export '{}': the claimed progress names no cursor column",
                    self.key.export_name
                ),
            )
        })?;
        self.state
            .cursors()
            .get_owned(&self.key.export_name, &self.key.source, column)
    }

    /// Whether the stored cursor is the high-water key of a page `run_id` committed.
    pub fn cursor_is_a_page_of(&self, run_id: &str) -> Result<bool> {
        match self.cursor()?.last_cursor_value {
            Some(v) => self.state.parts().is_committed_cursor_high(run_id, &v),
            None => Ok(false),
        }
    }

    /// The interrupted run this stream is anchored on, or `None` when no run is in progress.
    pub fn resume_run_id(&self) -> Result<Option<String>> {
        self.state
            .cursors()
            .get_resume_run_id(&self.key.export_name, &self.key.source)
    }

    /// The interrupted range-chunk run of this stream and its plan hash.
    pub fn chunk_run(&self) -> Result<Option<(String, String)>> {
        let (name, source) = (&self.key.export_name, &self.key.source);
        if let Some(own) = self
            .state
            .chunk_runs()
            .in_progress_chunk_run(name, Some(source))?
        {
            return Ok(Some(own));
        }
        let Some((run_id, plan_hash)) =
            self.state.chunk_runs().in_progress_chunk_run(name, None)?
        else {
            return Ok(None);
        };
        if let Some(other) = self.state.cursors().another_source_of(name, source)? {
            crate::rivet_bail!(
                crate::error::codes::STATE_CHUNK_RUN_OWNER_UNKNOWN,
                "export '{name}': chunk checkpoint run '{run_id}' was left in progress by a rivet \
                 that did not record which source it read, and '{name}' holds progress under \
                 more than one source in this state database (`{other}` and `{source}`) — \
                 nothing says whose run it is, so it is not resumed; nothing was read or \
                 written.\n  \
                 Hint: `{}` abandons run '{run_id}'; the next run of each config starts a fresh pass.",
                abandon_command(CHUNKED, name)
            );
        }
        self.state
            .chunk_runs()
            .adopt_chunk_run(&self.key, &run_id)?;
        log::warn!(target: "rivet::state::cursor",
            "export '{name}': chunk checkpoint run '{run_id}' predates source tracking — \
             recorded as belonging to `{source}`, which this export reads now"
        );
        Ok(Some((run_id, plan_hash)))
    }

    /// The latest range-chunk run of this stream in any status (one that recorded no source counts), for `reconcile` and `repair`.
    pub fn latest_chunk_run(&self) -> Result<Option<String>> {
        Ok(self.latest_chunk_run_plan()?.map(|(run_id, _)| run_id))
    }

    /// The latest chunk run of this stream (any status) with the fingerprint of the chunk plan it was planned under.
    pub fn latest_chunk_run_plan(&self) -> Result<Option<(String, String)>> {
        self.state
            .chunk_runs()
            .latest_chunk_run_of(&self.key.export_name, &self.key.source)
    }
}

fn descriptor_cursor_column(descriptor: &str) -> Option<String> {
    let d: serde_json::Value = serde_json::from_str(descriptor).ok()?;
    if d.get("strategy").and_then(serde_json::Value::as_str) != Some("incremental") {
        return None;
    }
    d.get("key")
        .and_then(serde_json::Value::as_str)
        .map(str::to_string)
}

/// The stored cursors.
pub struct Cursors<'a> {
    pub(super) store: &'a StateStore,
}

impl Cursors<'_> {
    /// The cursor of `export_name` writing to `scope` (its destination), or the legacy pre-v30 row no scoped run has claimed yet.
    pub fn get(&self, export_name: &str, scope: &str) -> Result<CursorState> {
        self.store
            .progress()
            .adopt_respelled_source(export_name, scope)?;
        Ok(self
            .store
            .db
            .query_opt(
                "SELECT last_cursor_value, last_run_at, cursor_column FROM export_state \
                 WHERE export_name = ?1 AND (prefix = ?2 OR prefix = '') \
                 ORDER BY prefix DESC LIMIT 1",
                &[export_name.into(), scope.into()],
                |r| CursorState {
                    export_name: export_name.to_string(),
                    last_cursor_value: r.opt_text(0),
                    last_run_at: r.opt_text(1),
                    cursor_column: r.opt_text(2),
                },
            )?
            .unwrap_or_else(|| CursorState {
                export_name: export_name.to_string(),
                last_cursor_value: None,
                last_run_at: None,
                cursor_column: None,
            }))
    }

    /// Read the cursor for a run progressing on `expected`, refusing one written for another column.
    fn get_owned(&self, export_name: &str, scope: &str, expected: &str) -> Result<CursorState> {
        let state = self.get(export_name, scope)?;
        let Some(value) = state.last_cursor_value.as_deref() else {
            return Ok(state);
        };
        let (owner, legacy) = match &state.cursor_column {
            Some(c) => (Some(c.clone()), false),
            None => (self.legacy_cursor_owner(export_name, value)?, true),
        };
        if let Some(owner) = owner
            && !identity_matches(&owner, expected, legacy)
        {
            crate::rivet_bail!(
                crate::error::codes::STATE_CURSOR_OWNER_MISMATCH,
                "export '{export_name}': the stored cursor `{value}` was written for `{owner}`, \
                 but this export now progresses on `{expected}` — comparing `{expected}` against \
                 it selects the wrong rows (on MySQL silently none, on every run).\n  \
                 Hint: `rivet state reset -c <config> --export {export_name}` starts `{expected}` over with a \
                 full pass; or restore the previous cursor (`{owner}`)."
            );
        }
        Ok(state)
    }

    /// A source key other than `source` that `export_name` holds progress under, if any.
    pub(super) fn another_source_of(
        &self,
        export_name: &str,
        source: &str,
    ) -> Result<Option<String>> {
        self.store.db.query_opt(
            "SELECT prefix FROM export_state WHERE export_name = ?1 AND prefix NOT IN ('', ?2) \
             UNION SELECT source FROM chunk_run WHERE export_name = ?1 AND source <> ?2 \
             UNION SELECT source FROM keyset_range WHERE export_name = ?1 AND source <> ?2 \
             ORDER BY 1 LIMIT 1",
            &[export_name.into(), source.into()],
            |r| r.text(0),
        )
    }

    /// Owner of a pre-v26 row: the key of the latest successful run that wrote this value.
    fn legacy_cursor_owner(&self, export_name: &str, value: &str) -> Result<Option<String>> {
        let latest = self.store.db.query_opt(
            &format!(
                "SELECT mode, chunk_key, cursor_max, key_descriptor_json FROM export_metrics \
                 WHERE export_name = ?1 AND status = 'success' AND {} ORDER BY id DESC LIMIT 1",
                whole_runs()
            ),
            &[export_name.into()],
            |r| (r.opt_text(0), r.opt_text(1), r.opt_text(2), r.opt_text(3)),
        )?;
        Ok(match latest {
            Some((_, _, Some(max), _)) if max != value => None,
            Some((Some(mode), Some(key), Some(_), _)) if mode == "keyset" => Some(key),
            Some((_, _, Some(_), Some(descriptor))) => descriptor_cursor_column(&descriptor),
            _ => None,
        })
    }

    /// Advance the cursor of `key` and record which column/key and which stream it belongs to.
    pub fn update_with_column(&self, key: &ProgressKey, cursor_value: &str) -> Result<()> {
        let (export_name, scope) = (key.export_name.as_str(), key.source.as_str());
        let cursor_column = key.column.as_deref().ok_or_else(|| {
            crate::error::coded(crate::error::codes::INTERNAL_RUN_INVARIANT, format!(
                "export '{export_name}': the run committed cursor `{cursor_value}` but its strategy has \
                 no cursor identity to record it under — a defect in the strategy, not the \
                 data; nothing was written"
            ))
        })?;
        self.store.progress().claim_legacy_row(export_name, scope)?;
        let looked = self.population_the_run_began_over(key, |_| true)?;
        let now = chrono::Utc::now().to_rfc3339();
        let sql = "INSERT INTO export_state \
             (export_name, prefix, last_cursor_value, last_run_at, cursor_column, stream, \
              source_schema, population, destination)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(export_name, prefix) DO UPDATE SET
                last_cursor_value = excluded.last_cursor_value,
                last_run_at = excluded.last_run_at,
                cursor_column = excluded.cursor_column,
                stream = excluded.stream,
                source_schema = excluded.source_schema,
                population = excluded.population,
                destination = excluded.destination";
        let landing = (key.landing != Landing::default()).then_some(key.landing.to_stored());
        self.store.db.execute(
            sql,
            &[
                export_name.into(),
                scope.into(),
                cursor_value.into(),
                now.into(),
                cursor_column.into(),
                key.stream.as_str().into(),
                key.schema.as_str().into(),
                looked.as_deref().unwrap_or(&key.population).into(),
                landing.into(),
            ],
        )?;
        Ok(())
    }

    /// Advance the cursor value without an identity: a pre-v26 row, as a fixture writes it.
    pub fn update_legacy(&self, export_name: &str, cursor_value: &str) -> Result<()> {
        let now = chrono::Utc::now().to_rfc3339();
        let sql = "INSERT INTO export_state (export_name, last_cursor_value, last_run_at)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(export_name, prefix) DO UPDATE SET
                last_cursor_value = excluded.last_cursor_value,
                last_run_at = excluded.last_run_at";
        self.store
            .db
            .execute(sql, &[export_name.into(), cursor_value.into(), now.into()])?;
        Ok(())
    }

    /// Round-5 (keyset checkpoint-resume manifest completeness).
    pub fn set_resume_run_id(&self, key: &ProgressKey, run_id: &str) -> Result<()> {
        let (export_name, scope) = (key.export_name.as_str(), key.source.as_str());
        self.store.progress().claim_legacy_row(export_name, scope)?;
        let looked = self.population_the_run_began_over(key, |run| run == run_id)?;
        let now = chrono::Utc::now().to_rfc3339();
        let sql = "INSERT INTO export_state \
             (export_name, prefix, resume_run_id, last_run_at, stream, resume_owner, \
              source_schema, population)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(export_name, prefix) DO UPDATE SET \
                resume_run_id = excluded.resume_run_id, stream = excluded.stream, \
                resume_owner = excluded.resume_owner, source_schema = excluded.source_schema, \
                population = excluded.population";
        self.store.db.execute(
            sql,
            &[
                export_name.into(),
                scope.into(),
                run_id.into(),
                now.into(),
                key.stream.as_str().into(),
                key.mode.into(),
                key.schema.as_str().into(),
                looked.as_deref().unwrap_or(&key.population).into(),
            ],
        )?;
        self.store
            .progress()
            .record_run_shape(run_id, &key.shape.opened())?;
        Ok(())
    }

    /// The rows the unfinished run of `key` was opened over, with its look at their tables; `None` when no run is unfinished, it is not one that `goes_on`, or it told less of the tables than `key` does.
    fn population_the_run_began_over(
        &self,
        key: &ProgressKey,
        goes_on: impl Fn(&str) -> bool,
    ) -> Result<Option<String>> {
        let stored = self.store.db.query_opt(
            "SELECT resume_run_id, population FROM export_state \
             WHERE export_name = ?1 AND prefix = ?2",
            &[key.export_name.as_str().into(), key.source.as_str().into()],
            |r| r.opt_text(0).zip(r.opt_text(1)),
        )?;
        let now = key.population.as_str();
        Ok(stored
            .flatten()
            .filter(|(run, was)| {
                goes_on(run) && same_rows(was, now) && !lacks_the_incarnation(was, now)
            })
            .map(|(_, was)| was))
    }

    /// The persisted in-progress keyset run_id, or None when no run is in progress.
    pub fn get_resume_run_id(&self, export_name: &str, scope: &str) -> Result<Option<String>> {
        self.store
            .progress()
            .adopt_respelled_source(export_name, scope)?;
        let sql = "SELECT resume_run_id FROM export_state \
                   WHERE export_name = ?1 AND (prefix = ?2 OR prefix = '') \
                   ORDER BY prefix DESC LIMIT 1";
        Ok(self
            .store
            .db
            .query_opt(sql, &[export_name.into(), scope.into()], |r| r.opt_text(0))?
            .flatten())
    }

    /// Clear the in-progress run_id once a keyset run has finalized its manifest.
    pub fn clear_resume_run_id(&self, export_name: &str, scope: &str) -> Result<()> {
        self.store.progress().claim_legacy_row(export_name, scope)?;
        self.store.db.execute(
            "UPDATE export_state SET resume_run_id = NULL, resume_owner = NULL \
             WHERE export_name = ?1 AND prefix = ?2",
            &[export_name.into(), scope.into()],
        )?;
        Ok(())
    }

    /// Clear every in-progress run_id this export name holds, in any scope (a split re-cut its windows).
    pub fn clear_resume_run_id_every_scope(&self, export_name: &str) -> Result<()> {
        self.store.db.execute(
            "UPDATE export_state SET resume_run_id = NULL, resume_owner = NULL WHERE export_name = ?1",
            &[export_name.into()],
        )?;
        Ok(())
    }

    /// Null ONLY the persisted keyset high-water mark (`last_cursor_value`), leaving `resume_run_id` and the progression boundary intact.
    pub fn clear_cursor_value(&self, export_name: &str, scope: &str) -> Result<()> {
        self.store.progress().claim_legacy_row(export_name, scope)?;
        self.store.db.execute(
            "UPDATE export_state SET last_cursor_value = NULL, destination = NULL \
             WHERE export_name = ?1 AND prefix = ?2",
            &[export_name.into(), scope.into()],
        )?;
        Ok(())
    }

    /// Return an export to a "never ran" state.
    pub fn reset(&self, export_name: &str, source: &str) -> Result<()> {
        self.reset_all(&[export_name.to_string()], source)
    }

    /// The export names that hold progress under a source other than `source`, in byte order.
    pub fn export_names_held_elsewhere(&self, source: &str) -> Result<Vec<String>> {
        self.store.db.query(
            "SELECT DISTINCT export_name FROM export_state WHERE prefix NOT IN ('', ?1) \
             AND (last_cursor_value IS NOT NULL OR resume_run_id IS NOT NULL) \
             ORDER BY export_name",
            &[source.into()],
            |r| r.text(0),
        )
    }

    /// The export names `source` holds progress under, in byte order.
    pub fn stored_export_names(&self, source: &str) -> Result<Vec<String>> {
        if seeded!("state-reset-misreads-stored-partitions", true, false) {
            return self.store.db.query(
                "SELECT export_name FROM export_state WHERE prefix IN (?1, '') \
                 UNION SELECT export_name FROM export_progression ORDER BY export_name",
                &[source.into()],
                |r| r.text(0),
            );
        }
        let cursors =
            self.store
                .db
                .query("SELECT export_name, prefix FROM export_state", &[], |r| {
                    (r.text(0), r.text(1))
                })?;
        let boundaries = self.store.db.query(
            "SELECT export_name, source FROM export_progression",
            &[],
            |r| (r.text(0), r.text(1)),
        )?;
        let chunk_runs =
            self.store
                .db
                .query("SELECT export_name, source FROM chunk_run", &[], |r| {
                    (r.text(0), r.opt_text(1))
                })?;
        let mut cursor_of: std::collections::BTreeMap<String, bool> = Default::default();
        for (name, prefix) in cursors {
            let here = prefix.is_empty()
                || prefix == source
                || crate::config::canonical_source_key(&prefix) == source;
            *cursor_of.entry(name).or_default() |= here;
        }
        let mut chunked_here: std::collections::BTreeMap<String, bool> = Default::default();
        for (name, stored) in chunk_runs {
            *chunked_here.entry(name).or_default() |=
                checkpoint::chunk_run_is_of(source, stored.as_deref());
        }
        let mut names: std::collections::BTreeSet<String> = cursor_of
            .iter()
            .filter(|(_, here)| **here)
            .map(|(name, _)| name.clone())
            .collect();
        names.extend(
            boundaries
                .into_iter()
                .filter(|(n, held)| {
                    held == source
                        || held.is_empty()
                            && !cursor_of.contains_key(n)
                            && seeded!(
                                "state-reset-takes-a-partition-of-another-sources-chunk-runs",
                                true,
                                chunked_here.get(n).copied().unwrap_or(true)
                            )
                })
                .map(|(n, _)| n),
        );
        Ok(names.into_iter().collect())
    }

    /// Whether the state holds a cursor, an interrupted run or a delivered part of `export_name`.
    pub fn recorded_a_delivery(&self, export_name: &str) -> Result<bool> {
        Ok(self
            .store
            .db
            .query_opt(
                "SELECT 1 FROM export_state WHERE export_name = ?1 \
                 AND (last_cursor_value IS NOT NULL OR resume_run_id IS NOT NULL) \
                 UNION ALL SELECT 1 FROM file_log WHERE export_name = ?1 LIMIT 1",
                &[export_name.into()],
                |r| r.i64(0),
            )?
            .is_some())
    }

    /// Whether the state holds anything under `export_name`.
    pub fn holds_export(&self, export_name: &str) -> Result<bool> {
        let sql = [
            "export_state",
            "export_progression",
            "cdc_slot_position",
            "chunk_run",
            "export_metrics",
            "run_status",
            "run_journal",
            "file_log",
        ]
        .map(|t| format!("SELECT 1 FROM {t} WHERE export_name = ?1"))
        .join(" UNION ALL ");
        Ok(self
            .store
            .db
            .query_opt(&format!("{sql} LIMIT 1"), &[export_name.into()], |r| {
                r.i64(0)
            })?
            .is_some())
    }

    /// Return every export of `names` to a "never ran" state in one transaction, a statement per kind for each `RESET_BATCH` of them.
    pub fn reset_all(&self, names: &[String], source: &str) -> Result<()> {
        self.store.db.transaction(|| {
            for batch in names.chunks(RESET_BATCH) {
                self.store
                    .progress()
                    .adopt_respelled_sources(batch, source)?;
                let marks = placeholders(2, batch.len());
                let mut params: Vec<StateParam> = vec![source.into()];
                params.extend(batch.iter().map(|n| StateParam::from(n.as_str())));
                let prefix_scope = seeded!(
                    "reset-clears-another-source",
                    "AND (prefix IN (?1, '') OR 1 = 1)",
                    "AND prefix IN (?1, '')"
                );
                self.store.db.execute(
                    &format!(
                        "DELETE FROM export_state WHERE export_name IN ({marks}) \
                         {prefix_scope}"
                    ),
                    &params,
                )?;
                crate::test_hook::maybe_panic_at("state_reset_between_statements");
                self.store.db.execute(
                    &format!(
                        "DELETE FROM export_progression WHERE export_name IN ({marks}) \
                         AND source IN (?1, '')"
                    ),
                    &params,
                )?;
                self.store.db.execute(
                    &format!(
                        "DELETE FROM cdc_slot_position \
                         WHERE source = ?1 AND export_name IN ({marks})"
                    ),
                    &params,
                )?;
            }
            Ok(())
        })
    }

    pub fn list_all(&self) -> Result<Vec<CursorState>> {
        self.store.db.query(
            "SELECT export_name, last_cursor_value, last_run_at, cursor_column FROM export_state \
             WHERE last_cursor_value IS NOT NULL OR resume_run_id IS NOT NULL \
             OR destination IS NULL ORDER BY export_name",
            &[],
            |r| CursorState {
                export_name: r.text(0),
                last_cursor_value: r.opt_text(1),
                last_run_at: r.opt_text(2),
                cursor_column: r.opt_text(3),
            },
        )
    }
}

/// Whose stored progress a run may go on from.
pub struct Progress<'a> {
    pub(super) store: &'a StateStore,
}

impl<'a> Progress<'a> {
    /// Move the legacy (unscoped) row to `scope` if this scope has none yet.
    fn claim_legacy_row(&self, export_name: &str, scope: &str) -> Result<()> {
        self.adopt_respelled_source(export_name, scope)?;
        if scope.is_empty() {
            return Ok(());
        }
        self.store.db.execute(
            "UPDATE export_state SET prefix = ?2 WHERE export_name = ?1 AND prefix = '' \
             AND NOT EXISTS (SELECT 1 FROM export_state WHERE export_name = ?1 AND prefix = ?2)",
            &[export_name.into(), scope.into()],
        )?;
        Ok(())
    }

    /// Move progress stored under another spelling of `scope` (its default port left out, its password unmasked) onto `scope`.
    pub(super) fn adopt_respelled_source(&self, export_name: &str, scope: &str) -> Result<()> {
        self.adopt_respelled_sources(&[export_name.to_string()], scope)
    }

    /// [`Self::adopt_respelled_source`] for every export of `names`, read in one query.
    fn adopt_respelled_sources(&self, names: &[String], scope: &str) -> Result<()> {
        let marks = placeholders(2, names.len());
        let mut params: Vec<StateParam> = vec![scope.into()];
        params.extend(names.iter().map(|n| StateParam::from(n.as_str())));
        let stored = self.store.db.query(
            &format!(
                "SELECT export_name, prefix, last_run_at FROM export_state \
                 WHERE export_name IN ({marks}) AND prefix NOT IN ('', ?1) \
                 UNION SELECT export_name, source, NULL FROM chunk_run \
                 WHERE export_name IN ({marks}) AND source <> ?1 \
                 UNION SELECT export_name, source, NULL FROM keyset_range \
                 WHERE export_name IN ({marks}) AND source <> ?1 \
                 ORDER BY 3 DESC NULLS LAST"
            ),
            &params,
            |r| (r.text(0), r.text(1)),
        )?;
        for (name, respelled) in stored
            .iter()
            .filter(|(_, p)| crate::config::canonical_source_key(p) == scope)
        {
            self.rekey_source(name, respelled, scope)?;
        }
        Ok(())
    }

    /// Move the progress `export_name` holds under the source `from` onto `to`, except what `to` already holds.
    fn rekey_source(&self, export_name: &str, from: &str, to: &str) -> Result<()> {
        for sql in [
            "UPDATE export_state SET prefix = ?2 WHERE export_name = ?1 AND prefix = ?3 \
             AND NOT EXISTS (SELECT 1 FROM export_state WHERE export_name = ?1 AND prefix = ?2)",
            "UPDATE chunk_run SET source = ?2 WHERE export_name = ?1 AND source = ?3 \
             AND (status <> 'in_progress' OR NOT EXISTS (SELECT 1 FROM chunk_run c \
             WHERE c.export_name = ?1 AND c.source = ?2 AND c.status = 'in_progress'))",
            "UPDATE keyset_range SET source = ?2 WHERE export_name = ?1 AND source = ?3 \
             AND NOT EXISTS (SELECT 1 FROM keyset_range k \
             WHERE k.export_name = ?1 AND k.source = ?2)",
            "UPDATE export_progression SET source = ?2 WHERE export_name = ?1 AND source = ?3 \
             AND NOT EXISTS (SELECT 1 FROM export_progression p \
             WHERE p.export_name = ?1 AND p.source = ?2)",
        ] {
            self.store
                .db
                .execute(sql, &[export_name.into(), to.into(), from.into()])?;
        }
        self.store.db.execute(
            "DELETE FROM export_state WHERE export_name = ?1 AND prefix = ?2",
            &[export_name.into(), from.into()],
        )?;
        Ok(())
    }

    /// Whether the export holds a cursor or an interrupted run on `key`'s source.
    fn holds_progress(&self, key: &ProgressKey) -> Result<bool> {
        let held = self.store.db.query_opt(
            "SELECT 1 FROM export_state WHERE export_name = ?1 AND prefix IN (?2, '') \
             AND (last_cursor_value IS NOT NULL OR resume_run_id IS NOT NULL)",
            &[key.export_name.as_str().into(), key.source.as_str().into()],
            |r| r.i64(0),
        )?;
        Ok(held.is_some())
    }

    /// The cursors other export names hold for the rows `key` reads from its source and delivered where `key` delivers, newest first, while its own name holds no progress there.
    pub fn progress_under_other_names(&self, key: &ProgressKey) -> Result<Vec<(String, String)>> {
        if !key.continues_high_water || key.landing.destination.is_empty() {
            return Ok(vec![]);
        }
        self.adopt_respelled_source(&key.export_name, &key.source)?;
        if self.holds_progress(key)? {
            return Ok(vec![]);
        }
        let rows = self.store.db.query(
            "SELECT export_name, last_cursor_value, prefix, destination, stream, source_schema, \
             population FROM export_state WHERE export_name <> ?1 \
             AND last_cursor_value IS NOT NULL AND destination IS NOT NULL \
             AND stream IS NOT NULL AND population IS NOT NULL \
             ORDER BY last_run_at DESC, export_name",
            &[key.export_name.as_str().into()],
            |r| {
                let stored = StoredStream {
                    stream: r.opt_text(4),
                    schema: r.opt_text(5),
                    population: r.opt_text(6),
                };
                ((r.text(0), r.text(1)), (r.text(2), r.text(3)), stored)
            },
        )?;
        let here = named_place(&key.landing.destination, &key.export_name);
        Ok(rows
            .into_iter()
            .filter(|((name, _), (source, landing), stored)| {
                crate::config::canonical_source_key(source) == key.source
                    && stored.another_than(key).is_none()
                    && Landing::stored(landing).is_some_and(|was| {
                        !was.destination.is_empty()
                            && continues_at(&named_place(&was.destination, name), &here, name)
                    })
            })
            .map(|(held, ..)| held)
            .collect())
    }

    /// Move the progress and the boundaries `from` holds on `key`'s source to `key`'s export, on the operator's word.
    pub fn accept_renamed(&self, key: &ProgressKey, from: &str) -> Result<()> {
        let (to, source) = (key.export_name.as_str(), key.source.as_str());
        self.adopt_respelled_source(from, source)?;
        self.store.cursors().reset(to, source)?;
        self.store.db.transaction(|| {
            self.store.db.execute(
                "DELETE FROM keyset_range WHERE export_name = ?1 AND source = ?2",
                &[to.into(), source.into()],
            )?;
            for (table, scope) in [
                ("export_state", "prefix"),
                ("chunk_run", "source"),
                ("keyset_range", "source"),
            ] {
                self.store.db.execute(
                    &format!(
                        "UPDATE {table} SET export_name = ?2 WHERE export_name = ?1 AND {scope} = ?3"
                    ),
                    &[from.into(), to.into(), source.into()],
                )?;
            }
            self.store.db.execute(
                "UPDATE export_progression SET export_name = ?2 \
                 WHERE export_name = ?1 AND source IN (?3, '')",
                &[from.into(), to.into(), source.into()],
            )?;
            Ok(())
        })
    }

    /// The progress `key`'s export holds under other sources that a run of `key` would read again, newest first and worded, while it holds none under its own source.
    fn progress_elsewhere(&self, key: &ProgressKey) -> Result<Vec<(String, String)>> {
        let (export_name, scope) = (key.export_name.as_str(), key.source.as_str());
        let here = key.landing.destination.as_str();
        if here.is_empty() || scope.is_empty() {
            return Ok(vec![]);
        }
        if self.holds_progress(key)? {
            return Ok(vec![]);
        }
        let rows = self.store.db.query(
            "SELECT e.prefix, e.last_cursor_value, e.destination, \
                    CASE WHEN r.status = 'success' AND COALESCE(e.resume_owner, '') <> ?3 \
                         THEN NULL ELSE e.resume_run_id END, r.prefix, r.started_at \
             FROM export_state e LEFT JOIN run_status r ON r.run_id = e.resume_run_id \
             WHERE e.export_name = ?1 AND e.prefix NOT IN ('', ?2) \
             ORDER BY e.last_run_at DESC, e.prefix",
            &[export_name.into(), scope.into(), CHUNKED.into()],
            |r| ElsewhereRow {
                source: r.text(0),
                cursor: r.opt_text(1),
                landing: r.opt_text(2),
                run: r.opt_text(3),
                run_wrote: r.opt_text(4),
                run_started: r.opt_text(5),
            },
        )?;
        let mut elsewhere = vec![];
        for row in rows {
            let stored = crate::config::canonical_source_key(&row.source);
            let superseded = seeded!("progress-under-the-superseded-key-unseen", false, true)
                && (key.superseded_source.as_ref() == Some(&stored)
                    || crate::config::key_cut_in_a_password(&stored)
                        && same_engine(&stored, scope));
            let landed_here = match row.destination() {
                Some(was) => continues_at(&was, here, export_name),
                None => superseded,
            };
            if !landed_here {
                continue;
            }
            let seen =
                superseded || seeded!("interrupted-run-under-another-host-unseen", false, true);
            let run = match (row.run.as_deref().filter(|_| seen), &row.run_started) {
                (Some(_), Some(started)) if self.delivered_since(key, &row.source, started)? => {
                    None
                }
                (run, _) => run,
            };
            if let Some(held) = held_progress(row.cursor.as_deref(), run, key.continues_high_water)
            {
                elsewhere.push((row.source, held));
            }
        }
        Ok(elsewhere)
    }

    /// Whether a run of `key`'s export (or, for a split unit, of the whole export) on its own source or on `holder` started after `then` finished where `key` delivers.
    fn delivered_since(&self, key: &ProgressKey, holder: &str, then: &str) -> Result<bool> {
        let finished = self.store.db.query(
            "SELECT prefix FROM run_status WHERE export_name IN (?1, ?4) AND source IN (?2, ?5) \
             AND status = 'success' AND started_at > ?3",
            &[
                key.export_name.as_str().into(),
                key.source.as_str().into(),
                then.into(),
                split_giant(&key.export_name)
                    .unwrap_or(&key.export_name)
                    .into(),
                holder.into(),
            ],
            |r| r.text(0),
        )?;
        Ok(finished
            .iter()
            .any(|place| continues_at(place, &key.landing.destination, &key.export_name)))
    }

    /// The source whose progress `accept` would move onto `key`'s, if any.
    pub fn source_to_move_from(&self, key: &ProgressKey) -> Result<Option<String>> {
        let newest = self.progress_elsewhere(key)?.into_iter().next();
        Ok(newest.map(|(source, _)| source))
    }

    /// Refuse a first run of `key`'s source when the export holds progress under another source that delivers to the same destination.
    pub fn refuse_respelled_source(&self, key: &ProgressKey) -> Result<()> {
        let Some((other, held)) = self
            .progress_elsewhere(key)?
            .into_iter()
            .next()
            .filter(|_| seeded!("cursor-continued-under-another-source", false, true))
        else {
            return self.refuse_respelled_units(key);
        };
        let (export_name, scope) = (key.export_name.as_str(), key.source.as_str());
        let other = shown_source(&other);
        let destination = &key.landing.destination;
        crate::rivet_bail!(
            crate::error::codes::STATE_CURSOR_SOURCE_RESPELLED,
            "export '{export_name}': it holds no progress on source `{scope}`, but holds \
             {held} on source `{other}`, which delivers to the same destination \
             `{destination}` — if both name one server (a host spelled another way, an IP for a DNS name, \
             a config moved into a container or a scheduler, a url an earlier rivet read another \
             way), a run would read the whole \
             table again and deliver it there beside what was delivered; nothing was \
             read or written.\n  \
             Hint: if both are one server, `rivet state accept -c <config> --export \
             {export_name}` moves the progress from `{other}` to `{scope}` and the next run \
             continues from {held}. If they are two servers, `rivet state accept` \
             followed by `rivet state reset -c <config> --export {export_name}` starts \
             `{scope}` over with a full pass and discards the progress held on `{other}` \
             (the parts already at `{destination}` stay: empty it first if the full pass lands in it \
             too); or point this export at a destination of its own."
        )
    }

    /// Refuse a run of `key` when a split of its export was interrupted under another source and delivers to the same destination.
    fn refuse_respelled_units(&self, key: &ProgressKey) -> Result<()> {
        let (export_name, scope) = (key.export_name.as_str(), key.source.as_str());
        let names = self.store.cursors().export_names_held_elsewhere(scope)?;
        for unit in names
            .iter()
            .filter(|name| split_giant(name) == Some(export_name))
        {
            let of_unit = ProgressKey {
                export_name: unit.clone(),
                ..key.clone()
            };
            if let Some((other, held)) = self.progress_elsewhere(&of_unit)?.into_iter().next() {
                let other = shown_source(&other);
                let destination = &key.landing.destination;
                crate::rivet_bail!(
                    crate::error::codes::STATE_CURSOR_SOURCE_RESPELLED,
                    "export '{export_name}': its split unit '{unit}' holds {held} on source \
                     `{other}`, which delivers to the same destination `{destination}` as \
                     source `{scope}` — if both name one server, a run would read the whole \
                     table again and deliver it there beside the parts of that split; nothing \
                     was read or written.\n  \
                     Hint: write the address of `{other}` in the config again and run `rivet \
                     apply <config> --pool <n> --split --resume` once to finish the split, then \
                     change the address; without `--resume` the same command abandons the split \
                     and reads the table again. Or point this export at a destination of its own."
                );
            }
        }
        Ok(())
    }

    /// What the row a claim of `key` selects holds.
    fn stored_progress(&self, key: &ProgressKey) -> Result<StoredProgress> {
        let row = self.store.db.query_opt(
            "SELECT stream, last_cursor_value, resume_run_id, resume_owner, source_schema, \
             population, destination FROM export_state \
             WHERE export_name = ?1 AND (prefix = ?2 OR prefix = '') \
             ORDER BY prefix DESC LIMIT 1",
            &[key.export_name.as_str().into(), key.source.as_str().into()],
            |r| {
                (
                    (r.opt_text(0), r.opt_text(4), r.opt_text(5)),
                    (r.opt_text(1), r.opt_text(2), r.opt_text(3)),
                    r.opt_text(6),
                )
            },
        )?;
        let Some(((stream, schema, population), (cursor, run, owner), landing)) = row else {
            return Ok(StoredProgress::default());
        };
        let landed = cursor
            .as_ref()
            .filter(|_| key.continues_high_water)
            .map(|v| (v.clone(), landing.as_deref().and_then(Landing::stored)));
        let anchor = run.map(|run| (run, owner.unwrap_or_else(|| KEYSET.to_string())));
        let resumed = anchor.as_ref().filter(|(_, owner)| owner != CHUNKED);
        let held = held_progress(
            cursor.as_deref(),
            resumed.map(|(run, _)| run.as_str()),
            key.continues_high_water,
        );
        let stored = StoredStream {
            stream,
            schema,
            population,
        };
        Ok(StoredProgress {
            anchor,
            held: held.map(|held| (held, stored)),
            landed,
        })
    }

    /// Refuse a cursor stored for another destination or format than `key` delivers to.
    fn claim_landing(
        &self,
        key: &ProgressKey,
        cursor: &str,
        stored: Option<Landing>,
    ) -> Result<()> {
        let (export_name, now) = (key.export_name.as_str(), &key.landing);
        let Some(was) = stored else {
            if *now == Landing::default() {
                return Ok(());
            }
            self.store.db.execute(
                "UPDATE export_state SET destination = ?3 WHERE export_name = ?1 \
                 AND (prefix = ?2 OR prefix = '') AND last_cursor_value IS NOT NULL",
                &[
                    export_name.into(),
                    key.source.as_str().into(),
                    now.to_stored().into(),
                ],
            )?;
            log::warn!(target: "rivet::state::cursor",
                "export '{export_name}': its stored progress (cursor `{cursor}`) predates \
                 destination tracking — recorded as delivered to `{}`, where this export \
                 delivers now",
                now.worded()
            );
            return Ok(());
        };
        if !was.another_than(now, export_name) {
            return Ok(());
        }
        crate::rivet_bail!(
            crate::error::codes::STATE_CURSOR_DESTINATION_MISMATCH,
            "export '{export_name}': its stored progress (cursor `{cursor}`) was written \
             delivering to `{}`, but this export now delivers to `{}` — continuing from it \
             would deliver only the rows past that cursor there; nothing was read or \
             written.\n  \
             Hint: restore the destination and format the export had to continue from the \
             stored progress, or `rivet state reset -c <config> --export {export_name}` \
             starts over with a full pass delivered to `{}` — it discards the progress \
             '{export_name}' holds on this source. The parts already at `{}` are not moved \
             or removed: empty that location first if the full pass lands in it too.",
            was.worded(),
            now.worded(),
            now.worded(),
            was.destination
        )
    }

    /// Clear the keyset resume point of a run recorded as a success: the process ended before it cleared the point, and a load may have taken that run id already.
    fn release_a_finished_anchor(&self, key: &ProgressKey) -> Result<()> {
        if seeded!("finished-run-continued", true, false) {
            return Ok(());
        }
        let released = self.store.db.execute(
            "UPDATE export_state SET resume_run_id = NULL, resume_owner = NULL \
             WHERE export_name = ?1 AND prefix IN (?2, '') \
             AND COALESCE(resume_owner, '') <> ?3 \
             AND resume_run_id IN (SELECT run_id FROM run_status WHERE status = 'success')",
            &[
                key.export_name.as_str().into(),
                key.source.as_str().into(),
                CHUNKED.into(),
            ],
        )?;
        if released > 0 {
            log::warn!(target: "rivet::state::cursor",
                "export '{}': the last run finished but was stopped before it cleared its resume \
                 point; this run starts from the stored cursor, so it may export the last window \
                 again",
                key.export_name
            );
        }
        Ok(())
    }

    /// Record the stream, schema and population that stored progress was written without.
    fn record_what_progress_lacks(
        &self,
        key: &ProgressKey,
        stored: &StoredStream,
        held: &str,
    ) -> Result<()> {
        let (export_name, scope, stream) = (&key.export_name, &key.source, &key.stream);
        let incarnation_unrecorded = stored
            .population
            .as_deref()
            .is_some_and(|was| lacks_the_incarnation(was, &key.population));
        if incarnation_unrecorded {
            self.store.db.execute(
                "UPDATE export_state SET population = ?3 WHERE export_name = ?1 \
                 AND (prefix = ?2 OR prefix = '')",
                &[
                    export_name.as_str().into(),
                    scope.as_str().into(),
                    key.population.as_str().into(),
                ],
            )?;
        }
        let unrecorded = [
            ("stream", stored.stream.is_none(), stream),
            ("source_schema", stored.schema.is_none(), &key.schema),
            ("population", stored.population.is_none(), &key.population),
        ];
        for (column, _, now) in unrecorded
            .iter()
            .filter(|(c, legacy, now)| *legacy && (*c == "source_schema" || !now.is_empty()))
        {
            self.store.db.execute(
                &format!(
                    "UPDATE export_state SET {column} = ?3 WHERE export_name = ?1 \
                     AND (prefix = ?2 OR prefix = '') AND {column} IS NULL"
                ),
                &[
                    export_name.as_str().into(),
                    scope.as_str().into(),
                    now.as_str().into(),
                ],
            )?;
        }
        if stored.stream.is_none() && !stream.is_empty() {
            log::warn!(target: "rivet::state::cursor",
                "export '{export_name}': its stored progress ({held}) predates stream \
                 tracking — recorded as belonging to `{stream}`, which this export reads now"
            );
        } else if stored.population.is_none() && !key.population.is_empty() {
            log::warn!(target: "rivet::state::cursor",
                "export '{export_name}': its stored progress ({held}) predates query \
                 tracking — recorded as belonging to `{}`, which this export reads now",
                key.population
            );
        }
        Ok(())
    }

    /// The tables the stored progress of `key` was written reading, as they were seen last; none when none is recorded.
    pub fn tables_read(&self, key: &ProgressKey) -> Result<Vec<FoundTable>> {
        let superseded = key.superseded_source.as_deref().unwrap_or(&key.source);
        let stored: Vec<Option<String>> = self.store.db.query(
            "SELECT population FROM export_state WHERE export_name = ?1 AND prefix IN (?2, ?3, '') \
             ORDER BY CASE prefix WHEN ?2 THEN 0 ELSE 1 END",
            &[
                key.export_name.as_str().into(),
                key.source.as_str().into(),
                superseded.into(),
            ],
            |r| r.opt_text(0),
        )?;
        let mut stored = stored.into_iter().flatten().map(|p| tables_in(&p));
        Ok(stored.find(|t| !t.is_empty()).unwrap_or_default())
    }

    /// Claim the stored progress of `key`: refuse progress stored for another stream (relation, schema or rows).
    pub fn claim(&self, key: ProgressKey) -> Result<ProgressClaim<'a>> {
        let (export_name, scope) = (&key.export_name, &key.source);
        self.adopt_respelled_source(export_name, scope)?;
        self.refuse_respelled_source(&key)?;
        self.release_a_finished_anchor(&key)?;
        let StoredProgress {
            anchor,
            held,
            landed,
        } = self.stored_progress(&key)?;
        let anchor = anchor
            .as_ref()
            .map(|(run, owner)| (run.as_str(), owner.as_str()));
        self.refuse_unfinished_run(&key, anchor)?;
        if let Some((run, _)) = anchor {
            self.own_anchor(&key, run)?;
        }
        let Some((held, stored)) = held else {
            return Ok(ProgressClaim {
                state: self.store,
                key,
            });
        };
        if let Some((was, now)) = stored.another_than(&key) {
            crate::rivet_bail!(
                crate::error::codes::STATE_CURSOR_STREAM_MISMATCH,
                "export '{export_name}': its stored progress ({held}) was written reading \
                 `{was}`, but this export reads `{now}` — continuing from it would \
                 skip rows of `{now}`; nothing was read or written.\n  \
                 Hint: two exports sharing a name in one state database need their own names \
                 (or their own state). A MongoDB collection dropped and created again is another \
                 stream: its documents are not the ones the progress was written for. Another \
                 login can find a name written without a schema in another schema: name the \
                 schema in the export (`table: schema.name`) to read one table under every \
                 login. If this export was edited, restore what it read to \
                 continue from the stored progress, or \
                 `rivet state reset -c <config> --export {export_name}` starts `{now}` over \
                 with a full pass — it discards the progress '{export_name}' holds on this \
                 source. If the edit is meant and the export should go on from that progress, \
                 `rivet state accept -c <config> --export {export_name}` keeps it and records \
                 it as belonging to `{now}` — rows of `{now}` below it are not delivered."
            );
        }
        if let Some(of) = stored.recreated(&key) {
            crate::rivet_bail!(
                crate::error::codes::STATE_CURSOR_STREAM_MISMATCH,
                "export '{export_name}': table `{}` was dropped and created again since its stored \
                 progress ({held}) was written (number {} in the source's catalog then, {} now) — \
                 continuing from it would skip the rows of the new table below it; nothing was \
                 read or written.\n  \
                 Hint: if the new table holds the rows the old one had, `rivet state accept -c \
                 <config> --export {export_name}` takes it as this export's table and the next run \
                 goes on from the stored progress — rows of the new table below it are not \
                 delivered. To read the whole new table, `rivet state reset -c <config> --export \
                 {export_name}` starts over with a full pass, and a `rivet load` of it REPLACES \
                 the rows in the warehouse that have the same key and leaves the ones the new \
                 table no longer holds: to keep the old rows apart, give the export a name, a \
                 destination and a warehouse table of its own instead. A table that is \
                 rebuilt on a schedule needs `rivet state accept` after each rebuild.",
                of.table,
                of.was,
                of.now
            );
        }
        if let Some((cursor, landing)) = landed {
            self.claim_landing(&key, &cursor, landing)?;
        }
        self.record_what_progress_lacks(&key, &stored, &held)?;
        Ok(ProgressClaim {
            state: self.store,
            key,
        })
    }

    /// The error the state gives the first write of a run, asked and rolled back.
    pub fn refuses_a_write(&self) -> Result<()> {
        self.store.db.rehearsal(|| {
            self.store
                .db
                .execute("UPDATE run_status SET status = status WHERE 1 = 0", &[])
                .map(|_| ())
        })
    }

    /// What `asks` answers of the progress a run would claim under `key`; nothing it writes stays.
    pub fn rehearse_a_claim<T>(
        &self,
        key: ProgressKey,
        asks: impl FnOnce(&ProgressClaim<'a>) -> Result<T>,
    ) -> Result<T> {
        self.store.db.rehearsal(|| asks(&self.claim(key)?))
    }

    /// Refuse `key` while its stream holds an unfinished run this plan does not continue.
    fn refuse_unfinished_run(&self, key: &ProgressKey, anchor: Option<(&str, &str)>) -> Result<()> {
        let export_name = &key.export_name;
        let chunk_run = self
            .store
            .chunk_runs()
            .unfinished_chunk_run(export_name, &key.source)?;
        if let Some(run) = &chunk_run
            && let Some(later) = self
                .store
                .chunk_runs()
                .finished_after_unsourced_chunk_run(export_name, run)?
        {
            crate::rivet_bail!(
                crate::error::codes::STATE_CHUNK_RUN_SUPERSEDED,
                "export '{export_name}': chunk checkpoint run '{run}' was left in progress by \
                 rivet 0.31 or earlier, and run '{later}' of this export finished after it was \
                 opened — the parts '{run}' wrote hold the source as it was before that run, so \
                 it is not resumed; nothing was read or written.\n  \
                 Hint: `{}` abandons run '{run}'; the next run starts a fresh pass.",
                abandon_command(CHUNKED, export_name)
            );
        }
        let unfinished = anchor
            .map(|(run, owner)| (run.to_string(), owner))
            .into_iter()
            .chain(chunk_run.map(|run| (run, CHUNKED)));
        for (run, owner) in unfinished {
            if owner != key.mode
                && seeded!(
                    "interrupted-run-continued-by-another-mode",
                    owner.is_empty(),
                    true
                )
            {
                crate::rivet_bail!(
                    crate::error::codes::STATE_INTERRUPTED_RUN_OWNER_MISMATCH,
                    "export '{export_name}': run {run} of mode `{owner}` is unfinished, but \
                     this export now runs as `{}` — the progress it stored is that run's, \
                     not a point a `{}` run may continue from; nothing was read or written.\n  \
                     Hint: restore the `{owner}` settings and run once to finish run {run}, \
                     then switch; or `{}` abandons it and the next run starts with a full pass.",
                    key.mode,
                    key.mode,
                    abandon_command(owner, export_name)
                );
            }
            if !key.resumable
                && seeded!(
                    "unfinished-run-beside-an-uncheckpointed-run",
                    owner.is_empty(),
                    true
                )
            {
                crate::rivet_bail!(
                    crate::error::codes::STATE_INTERRUPTED_RUN_OWNER_MISMATCH,
                    "export '{export_name}': run {run} of mode `{owner}` is unfinished, but \
                     this export now runs without the checkpoint that run was opened with — a \
                     run that does not continue it would finish beside it, and a later \
                     checkpointed run would resume {run} over data older than that finished \
                     run; nothing was read or written.\n  \
                     Hint: restore the checkpoint setting ({}) and run once to finish run \
                     {run}, then remove it; or `{}` abandons it and the next run starts with a \
                     full pass.",
                    checkpoint_settings(owner),
                    abandon_command(owner, export_name)
                );
            }
            let now = key.landing.format.as_str();
            if let Some(was) = self.store.parts().another_format_of_run(&run, now)? {
                crate::rivet_bail!(
                    crate::error::codes::STATE_INTERRUPTED_RUN_OWNER_MISMATCH,
                    "export '{export_name}': run {run} of mode `{owner}` is unfinished and \
                     wrote its parts as `{was}`, but this export now writes `{now}` — \
                     continuing it would finish one run in two formats; nothing was read or \
                     written.\n  \
                     Hint: restore `format: {was}` and run once to finish run {run}, then \
                     change it; or `{}` abandons it and the next run starts with a full pass \
                     as `{now}`.",
                    abandon_command(owner, export_name)
                );
            }
            self.refuse_changed_run_shape(key, &run)?;
        }
        Ok(())
    }

    /// Refuse to continue `run` when the byte-shaping settings of `key` are not the ones it was opened with.
    pub fn refuse_changed_run_shape(&self, key: &ProgressKey, run: &str) -> Result<()> {
        let (export_name, owner) = (&key.export_name, key.mode);
        let changed = seeded!(
            "resume-pins-only-the-chunk-plan",
            Vec::new(),
            self.run_shape_changes(export_name, run, &key.shape)?
        );
        if changed.is_empty() {
            return Ok(());
        }
        let listed = |names: Vec<&str>| {
            let quoted: Vec<String> = names.iter().map(|n| format!("`{n}`")).collect();
            quoted.join(", ")
        };
        let names = changed.iter().map(String::as_str);
        let recreated: Vec<&str> = names.clone().filter_map(table_of_field).collect();
        if !recreated.is_empty() {
            crate::rivet_bail!(
                crate::error::codes::STATE_RUN_SHAPE_CHANGED,
                "export '{export_name}': table {} was dropped and created again after run {run} \
                 of mode `{owner}` had started to read it — continuing the run would put rows \
                 of two tables under one manifest; nothing was read or written.\n  \
                 Hint: `{}` abandons run {run}, and the next run reads the new table from the \
                 start.",
                listed(recreated),
                abandon_command(owner, export_name)
            );
        }
        let names = listed(names.collect());
        crate::rivet_bail!(
            crate::error::codes::STATE_RUN_SHAPE_CHANGED,
            "export '{export_name}': run {run} of mode `{owner}` was opened with other {names} \
             than this export has now — continuing it would finish one run over parts of two \
             shapes under one manifest; nothing was read or written.\n  \
             Hint: restore {names} as run {run} had them and run once to finish it, then change \
             them; or `{}` abandons it and the next run starts with a full pass under the new \
             settings.",
            abandon_command(owner, export_name)
        );
    }

    /// Record `key` as the owner of the anchored run `run_id` on rows written before owners and sources were recorded.
    fn own_anchor(&self, key: &ProgressKey, run_id: &str) -> Result<()> {
        let (name, scope) = (key.export_name.as_str(), key.source.as_str());
        self.store.db.execute(
            "UPDATE export_state SET resume_owner = ?3 WHERE export_name = ?1 \
             AND (prefix = ?2 OR prefix = '') AND resume_run_id = ?4 AND resume_owner IS NULL",
            &[name.into(), scope.into(), key.mode.into(), run_id.into()],
        )?;
        self.store.db.execute(
            "UPDATE keyset_range SET source = ?2 WHERE export_name = ?1 AND run_id = ?3 \
             AND source IS NULL",
            &[name.into(), scope.into(), run_id.into()],
        )?;
        Ok(())
    }

    /// The sources `export_name` holds an in-progress run_id under; `None` for a row that recorded none.
    pub(super) fn sources_with_a_resume_run_id(
        &self,
        export_name: &str,
    ) -> Result<Vec<Option<String>>> {
        self.store.db.query(
            "SELECT prefix FROM export_state WHERE export_name = ?1 AND resume_run_id IS NOT NULL",
            &[export_name.into()],
            |r| Some(r.text(0)).filter(|p| !p.is_empty()),
        )
    }

    /// Re-bind the stored progress of `key` to the stream, schema and rows it reads now, on the operator's word.
    pub fn accept(&self, key: &ProgressKey) -> Result<Accepted> {
        let (export_name, scope) = (key.export_name.as_str(), key.source.as_str());
        self.claim_legacy_row(export_name, scope)?;
        if let Some((from, held)) = self.progress_elsewhere(key)?.into_iter().next() {
            self.store.db.execute(
                "DELETE FROM export_state WHERE export_name = ?1 AND prefix = ?2 \
                 AND last_cursor_value IS NULL AND resume_run_id IS NULL",
                &[export_name.into(), scope.into()],
            )?;
            self.rekey_source(export_name, &from, scope)?;
            return Ok(Accepted::Rekeyed { held, from });
        }
        let StoredProgress { anchor, held, .. } = self.stored_progress(key)?;
        let Some((held, stored)) = held else {
            return Ok(Accepted::NoProgress);
        };
        if let Some(column) = &key.column {
            self.store.cursors().get_owned(export_name, scope, column)?;
        }
        let of = stored.recreated(key);
        let recreated = || of.map(|of| (of.numbered(&of.was), of.numbered(&of.now)));
        let edited = stored.another_than(key);
        let recreated_only = edited.is_none();
        let Some((was, now)) = edited.or_else(recreated) else {
            return Ok(Accepted::Unchanged);
        };
        if let Some((_, owner)) = anchor.filter(|(_, owner)| recreated_only && owner != CHUNKED) {
            crate::rivet_bail!(
                crate::error::codes::STATE_CURSOR_STREAM_MISMATCH,
                "export '{export_name}': {held} read part of {was}, and the export now reads \
                 {now}, a table created again under its name — one run cannot hold the rows of \
                 both, so there is nothing to go on from; nothing was changed.\n  \
                 Hint: `{}` abandons that run and the next one reads the new table from the start.",
                abandon_command(&owner, export_name)
            );
        }
        self.store.db.execute(
            seeded!(
                "accepted-edit-not-recorded",
                "UPDATE export_state SET stream = ?3, source_schema = ?4, population = ?5 \
             WHERE export_name = ?1 AND prefix = ?2 AND 1 = 0",
                "UPDATE export_state SET stream = ?3, source_schema = ?4, population = ?5 \
             WHERE export_name = ?1 AND prefix = ?2"
            ),
            &[
                export_name.into(),
                scope.into(),
                key.stream.as_str().into(),
                key.schema.as_str().into(),
                key.population.as_str().into(),
            ],
        )?;
        Ok(Accepted::Rebound {
            held,
            was,
            now,
            recreated: recreated_only,
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::error::Result;
    use crate::sql::Sighting;
    use crate::state::cursor::{
        Accepted, CHUNKED, FoundTable, Landing, ProgressClaim, ProgressKey,
        descriptor_cursor_column, identity_matches, incarnation_of_tables, lacks_the_incarnation,
        one_incarnation, population_of, resolved, same_rows, schemas_moved, shown_source,
        streams_differ,
    };
    use crate::state::{RunShape, StateStore};

    fn store() -> StateStore {
        StateStore::open_in_memory().expect("in-memory store")
    }

    #[test]
    fn a_claim_without_a_cursor_column_is_refused_by_code() {
        let s = store();
        let claim = ProgressClaim {
            state: &s,
            key: ProgressKey::chunked("orders", "src"),
        };
        let err = claim.cursor().unwrap_err();
        crate::error::assert_coded(&err, "RIVET_INTERNAL_STATE_INVARIANT", 6);
    }

    fn key(export: &str, scope: &str, column: &str, stream: &str) -> ProgressKey {
        ProgressKey {
            export_name: export.into(),
            source: scope.into(),
            superseded_source: None,
            stream: stream.into(),
            schema: String::new(),
            population: String::new(),
            column: Some(column.into()),
            landing: Landing::default(),
            mode: "keyset",
            continues_high_water: true,
            resumable: true,
            shape: Default::default(),
        }
    }

    #[test]
    fn a_state_that_takes_no_write_says_so() {
        let s = store();
        s.progress().refuses_a_write().expect("a writable state");
        s.db.execute("ALTER TABLE run_status RENAME TO gone", &[])
            .unwrap();
        s.progress().refuses_a_write().unwrap_err();
    }

    fn put(
        s: &StateStore,
        export: &str,
        scope: &str,
        value: &str,
        column: &str,
        stream: &str,
    ) -> Result<()> {
        s.cursors()
            .update_with_column(&key(export, scope, column, stream), value)
    }

    fn anchor(s: &StateStore, export: &str, scope: &str, run_id: &str, stream: &str) -> Result<()> {
        s.cursors()
            .set_resume_run_id(&key(export, scope, "id", stream), run_id)
    }

    fn stream_refusal(s: &StateStore, stream: &str, continues: bool) -> Option<String> {
        s.progress()
            .claim(ProgressKey {
                mode: "keyset",
                continues_high_water: continues,
                ..key("orders", "pg/db", "id", stream)
            })
            .err()
            .map(|e| {
                assert_eq!(
                    crate::error::error_code(&e),
                    Some("RIVET_STATE_CURSOR_STREAM_MISMATCH")
                );
                assert_eq!(crate::error::classify_exit(&e), 5);
                e.to_string()
            })
    }

    fn as_mode(mode: &'static str, scope: &str) -> ProgressKey {
        ProgressKey {
            mode,
            continues_high_water: mode == "incremental",
            ..key("orders", scope, "id", "orders_a")
        }
    }

    /// The refusal `claim` or the claimed lookup gives, checked for `code` and exit 5.
    fn refusal<T>(r: Result<T>, code: &str) -> String {
        let e = r.err().expect("refused");
        assert_eq!(crate::error::error_code(&e), Some(code));
        assert_eq!(crate::error::classify_exit(&e), 5);
        e.to_string()
    }

    const OWNER: &str = "RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH";
    const UNKNOWN: &str = "RIVET_STATE_CHUNK_RUN_OWNER_UNKNOWN";

    /// A table spelled `schema.table`, `=` before a schema the query writes and `#number` behind it.
    fn table(spelled: &str) -> FoundTable {
        let (name, number) = match spelled.split_once('#') {
            Some((name, number)) => (name, Some(number.to_string())),
            None => (spelled, None),
        };
        let (schema, table) = name.rsplit_once('.').unwrap();
        let bare = schema.trim_start_matches('=');
        FoundTable::new(bare, (bare != schema).then_some(bare), table, number)
    }

    fn tables(spelled: &[&str]) -> Vec<FoundTable> {
        spelled.iter().map(|t| table(t)).collect()
    }

    /// Stored progress takes the incarnation found now only when it names none and reads the same rows.
    #[test]
    fn only_progress_of_the_same_rows_without_an_incarnation_lacks_one() {
        let found = incarnation_of_tables(&tables(&["mta.t"]));
        let bound = |rows: &str| population_of(rows.into(), found.as_deref());
        assert!(lacks_the_incarnation("select 1", &bound("select 1")));
        assert!(!lacks_the_incarnation("select 2", &bound("select 1")));
        assert!(!lacks_the_incarnation("select 1", "select 1"));
        assert!(!lacks_the_incarnation(
            &bound("select 1"),
            &bound("select 1")
        ));
    }

    #[test]
    fn an_interrupted_keyset_run_is_refused_for_another_mode_every_time_until_it_is_abandoned() {
        let s = store();
        s.cursors()
            .set_resume_run_id(&as_mode("keyset", "pg/db"), "run_7")
            .unwrap();
        put(&s, "orders", "pg/db", "100", "id", "orders_a").unwrap();
        for mode in ["incremental", "full", "chunked", "timewindow"] {
            for cycle in 1..=2 {
                let said = refusal(s.progress().claim(as_mode(mode, "pg/db")), OWNER);
                for want in [
                    "run run_7 of mode `keyset`",
                    &format!("runs as `{mode}`"),
                    "restore the `keyset` settings",
                    "`rivet state reset -c <config> --export orders` abandons it",
                ] {
                    assert!(
                        said.contains(want),
                        "{mode} cycle {cycle}: {want} in {said}"
                    );
                }
            }
        }
        let own = s
            .progress()
            .claim(as_mode("keyset", "pg/db"))
            .expect("its own mode");
        assert_eq!(own.resume_run_id().unwrap().as_deref(), Some("run_7"));
        assert!(
            s.progress().claim(as_mode("incremental", "my/db")).is_ok(),
            "another source holds no interrupted run"
        );
        s.cursors().reset("orders", "pg/db").unwrap();
        assert!(s.progress().claim(as_mode("incremental", "pg/db")).is_ok());
    }

    #[test]
    fn a_finished_keyset_run_leaves_a_high_water_any_mode_may_meet() {
        let s = store();
        s.cursors()
            .set_resume_run_id(&as_mode("keyset", "pg/db"), "run_7")
            .unwrap();
        put(&s, "orders", "pg/db", "100", "id", "orders_a").unwrap();
        s.cursors().clear_resume_run_id("orders", "pg/db").unwrap();
        let claim = s
            .progress()
            .claim(as_mode("incremental", "pg/db"))
            .expect("MT2");
        assert_eq!(
            claim.cursor().unwrap().last_cursor_value.as_deref(),
            Some("100")
        );
        s.cursors()
            .set_resume_run_id(&as_mode("chunked", "pg/db"), "run_8")
            .unwrap();
        s.cursors()
            .clear_resume_run_id_every_scope("orders")
            .unwrap();
        assert!(
            s.progress().claim(as_mode("incremental", "pg/db")).is_ok(),
            "a cleared anchor leaves no owner behind"
        );
    }

    #[test]
    fn a_claim_releases_the_anchor_of_a_finished_run_and_of_no_other() {
        rivet_core::facade::test_stub::warn_log::install_warn_capture();
        let warned = || {
            rivet_core::facade::test_stub::warn_log::captured_warnings_mentioning(
                "export 'orders': the last run finished",
            )
            .len()
        };
        for (scope, mode, status, kept) in [
            ("pg/db", "keyset", Some("success"), false),
            ("", "keyset", Some("success"), false),
            ("pg/db", "keyset", Some("failed"), true),
            ("pg/db", "keyset", Some("interrupted"), true),
            ("pg/db", "keyset", Some("running"), true),
            ("pg/db", "keyset", None, true),
            ("pg/db", CHUNKED, Some("success"), true),
        ] {
            let s = store();
            let started = "2026-01-01T00:00:00+00:00";
            s.cursors()
                .set_resume_run_id(&as_mode(mode, scope), "run_7")
                .unwrap();
            put(&s, "orders", scope, "100", "id", "orders_a").unwrap();
            let others = [("items", "pg/db"), ("orders", "my/db")];
            let others = if scope.is_empty() {
                &others[..1]
            } else {
                &others
            };
            for (export, other) in others {
                anchor(&s, export, other, "run_7", "orders_a").unwrap();
            }
            if let Some(status) = status {
                s.runs()
                    .begin_run("run_7", "orders", "out", started)
                    .unwrap();
                if status != "running" {
                    s.runs().finish_run("run_7", status, started).unwrap();
                }
            }
            let case = format!("{mode} run recorded {status:?} under '{scope}'");
            let before = warned();
            let claim = s.progress().claim(as_mode(mode, "pg/db")).expect(&case);
            assert_eq!(warned() - before, usize::from(!kept), "says so, {case}");
            let anchored = claim.resume_run_id().unwrap();
            assert_eq!(anchored.as_deref(), kept.then_some("run_7"), "{case}");
            assert_eq!(
                claim.cursor().unwrap().last_cursor_value.as_deref(),
                Some("100"),
                "the stored cursor stays, {case}"
            );
            let kept_by_others = "SELECT resume_run_id FROM export_state \
                                  WHERE export_name = 'items' OR prefix = 'my/db'";
            assert_eq!(
                s.db.query(kept_by_others, &[], |r| r.opt_text(0)).unwrap(),
                vec![Some("run_7".to_string()); others.len()],
                "another export and another source keep theirs, {case}"
            );
        }
    }

    #[test]
    fn an_anchor_written_before_owners_were_recorded_is_a_keyset_run() {
        let s = store();
        s.cursors()
            .set_resume_run_id(&as_mode("keyset", "pg/db"), "run_7")
            .unwrap();
        s.exec_for_test("UPDATE export_state SET resume_owner = NULL");
        s.exec_for_test(
            "INSERT INTO keyset_range (export_name, run_id, range_index, done, updated_at) \
             VALUES ('orders', 'run_7', 0, 0, 'then'), ('orders', 'run_dead', 1, 0, 'then')",
        );
        let said = refusal(s.progress().claim(as_mode("incremental", "pg/db")), OWNER);
        assert!(said.contains("of mode `keyset`"), "{said}");
        s.progress()
            .claim(as_mode("keyset", "pg/db"))
            .expect("its own mode");
        let owned = |sql: &str| s.db.query(sql, &[], |r| r.opt_text(0)).unwrap();
        assert_eq!(
            owned("SELECT resume_owner FROM export_state"),
            vec![Some("keyset".to_string())]
        );
        assert_eq!(
            owned("SELECT source FROM keyset_range ORDER BY range_index"),
            vec![Some("pg/db".to_string()), None],
            "only the anchored run's ranges take the source"
        );
    }

    #[test]
    fn an_interrupted_chunk_run_is_refused_for_another_mode_until_finished_or_abandoned() {
        let s = store();
        let chunked = ProgressKey::chunked("orders", "pg/db");
        s.chunk_runs()
            .open_chunk_run(&chunked, "run_c", "h", 3, &[(1, 10)])
            .unwrap();
        for cycle in 1..=2 {
            let said = refusal(s.progress().claim(as_mode("incremental", "pg/db")), OWNER);
            for want in [
                "run run_c of mode `chunked`",
                "`rivet state reset-chunks -c <config> --export orders` abandons it",
            ] {
                assert!(said.contains(want), "cycle {cycle}: {want} in {said}");
            }
        }
        let repointed = ProgressKey {
            stream: "orders_b".into(),
            ..chunked.clone()
        };
        assert!(
            s.progress().claim(repointed).is_ok(),
            "a chunk run is compared by its plan hash, not by the stream"
        );
        s.chunk_runs()
            .reset_chunk_checkpoint("orders", "pg/db")
            .unwrap();
        assert!(s.progress().claim(as_mode("incremental", "pg/db")).is_ok());

        s.chunk_runs()
            .open_chunk_run(&chunked, "run_d", "h", 3, &[(1, 10)])
            .unwrap();
        assert!(s.progress().claim(as_mode("incremental", "pg/db")).is_err());
        s.chunk_runs()
            .finalize_chunk_run_completed("run_d")
            .unwrap();
        assert!(s.progress().claim(as_mode("incremental", "pg/db")).is_ok());
    }

    const SHAPE: &str = "RIVET_STATE_RUN_SHAPE_CHANGED";

    /// `mode` under a plan whose byte-shaping settings digest to `fields`.
    fn shaped(mode: &'static str, fields: &[(&str, &str)]) -> ProgressKey {
        ProgressKey {
            shape: RunShape::new(
                fields
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
            ),
            ..as_mode(mode, "pg/db")
        }
    }

    #[test]
    fn an_interrupted_run_is_continued_only_under_the_shape_it_was_opened_with() {
        type Abandon = fn(&StateStore);
        let cases: [(&'static str, &str, Abandon); 2] = [
            (
                "chunked",
                "rivet state reset-chunks -c <config> --export orders",
                |s| {
                    s.chunk_runs()
                        .reset_chunk_checkpoint("orders", "pg/db")
                        .unwrap();
                },
            ),
            (
                "keyset",
                "rivet state reset -c <config> --export orders",
                |s| s.cursors().reset("orders", "pg/db").unwrap(),
            ),
        ];
        for (mode, command, abandon) in cases {
            let s = store();
            let opened = shaped(mode, &[("columns", "a"), ("compression", "z")]);
            match mode {
                "chunked" => s
                    .chunk_runs()
                    .open_chunk_run(&opened, "run_1", "h", 3, &[(1, 10)])
                    .unwrap(),
                _ => s.cursors().set_resume_run_id(&opened, "run_1").unwrap(),
            }
            for cycle in 1..=2 {
                let said = refusal(
                    s.progress()
                        .claim(shaped(mode, &[("columns", "a"), ("compression", "s")])),
                    SHAPE,
                );
                for want in ["run run_1", "`compression`", command] {
                    assert!(
                        said.contains(want),
                        "{mode} cycle {cycle}: {want} in {said}"
                    );
                }
                assert!(!said.contains("`columns`"), "{said}");
            }
            for same in [
                shaped(mode, &[("columns", "a"), ("compression", "z")]),
                shaped(mode, &[("compression", "z")]),
                shaped(mode, &[("meta_columns", "m"), ("compression", "z")]),
                shaped(mode, &[]),
            ] {
                assert!(
                    s.progress().claim(same).is_ok(),
                    "{mode}: an unchanged shape continues"
                );
            }
            abandon(&s);
            assert!(
                s.progress()
                    .claim(shaped(mode, &[("compression", "s")]))
                    .is_ok(),
                "{mode}: an abandoned run pins nothing"
            );
        }
    }

    /// A run whose table was created again is told so, whatever else changed, and is never told to restore the table.
    #[test]
    fn a_run_over_a_table_created_again_names_the_table_and_only_the_way_out_that_works() {
        let table = crate::state::source_table_field("mta.t");
        for (mode, command) in [
            (
                "chunked",
                "`rivet state reset-chunks -c <config> --export orders` abandons run run_1",
            ),
            (
                "keyset",
                "`rivet state reset -c <config> --export orders` abandons run run_1",
            ),
        ] {
            let s = store();
            let of = |number, compression| {
                shaped(
                    mode,
                    &[(table.as_str(), number), ("compression", compression)],
                )
            };
            match mode {
                "chunked" => s
                    .chunk_runs()
                    .open_chunk_run(&of("7", "z"), "run_1", "h", 3, &[(1, 10)])
                    .unwrap(),
                _ => s
                    .cursors()
                    .set_resume_run_id(&of("7", "z"), "run_1")
                    .unwrap(),
            }
            for again in [of("8", "z"), of("8", "s")] {
                let said = refusal(s.progress().claim(again), SHAPE);
                for want in [
                    "table `mta.t` was dropped and created again after run run_1",
                    command,
                ] {
                    assert!(said.contains(want), "{mode}: {want} in {said}");
                }
                assert!(
                    !said.contains("restore") && !said.contains("source table"),
                    "{said}"
                );
            }
            assert!(!refusal(s.progress().claim(of("7", "s")), SHAPE).contains("created again"));
        }
    }

    #[test]
    fn a_run_opened_before_shapes_were_recorded_adopts_the_first_shape_it_meets_then_pins_it() {
        let s = store();
        let opened = shaped("chunked", &[("compression", "z")]);
        s.chunk_runs()
            .open_chunk_run(&opened, "run_old", "h", 3, &[(1, 10)])
            .unwrap();
        s.exec_for_test("DELETE FROM run_shape");
        assert!(
            s.progress()
                .claim(shaped("chunked", &[("compression", "s")]))
                .is_ok()
        );
        for _ in 0..2 {
            let said = refusal(s.progress().claim(opened.clone()), SHAPE);
            assert!(said.contains("`compression`"), "{said}");
        }
        assert!(
            s.progress()
                .claim(shaped("chunked", &[("compression", "s")]))
                .is_ok()
        );
    }

    #[test]
    fn a_finished_run_pins_nothing_for_the_next() {
        let s = store();
        s.chunk_runs()
            .open_chunk_run(
                &shaped("chunked", &[("compression", "z")]),
                "run_d",
                "h",
                3,
                &[(1, 10)],
            )
            .unwrap();
        s.chunk_runs()
            .finalize_chunk_run_completed("run_d")
            .unwrap();
        assert!(
            s.progress()
                .claim(shaped("chunked", &[("compression", "s")]))
                .is_ok()
        );
    }

    /// `mode` with its checkpoint off: the plan that continues no interrupted run.
    fn uncheckpointed(mode: &'static str, scope: &str) -> ProgressKey {
        ProgressKey {
            resumable: false,
            shape: Default::default(),
            ..as_mode(mode, scope)
        }
    }

    #[test]
    fn an_interrupted_run_is_refused_for_its_own_mode_without_the_checkpoint_until_finished_or_abandoned()
     {
        type Abandon = fn(&StateStore);
        let cases: [(&'static str, &str, &str, Abandon); 2] = [
            (
                "chunked",
                "(`chunk_checkpoint: true`)",
                "`rivet state reset-chunks -c <config> --export orders` abandons it",
                |s| {
                    s.chunk_runs()
                        .reset_chunk_checkpoint("orders", "pg/db")
                        .unwrap();
                },
            ),
            (
                "keyset",
                "`keyset_incremental: true` or MongoDB's `source.mongo.resume: true`, whichever it had)",
                "`rivet state reset -c <config> --export orders` abandons it",
                |s| s.cursors().reset("orders", "pg/db").unwrap(),
            ),
        ];
        for (mode, setting, command, abandon) in cases {
            let s = store();
            let open = |run: &str| match mode {
                "chunked" => s
                    .chunk_runs()
                    .open_chunk_run(&as_mode(mode, "pg/db"), run, "h", 3, &[(1, 10)])
                    .unwrap(),
                _ => s
                    .cursors()
                    .set_resume_run_id(&as_mode(mode, "pg/db"), run)
                    .unwrap(),
            };
            open("run_1");
            for cycle in 1..=2 {
                let said = refusal(s.progress().claim(uncheckpointed(mode, "pg/db")), OWNER);
                for want in [
                    format!("run run_1 of mode `{mode}` is unfinished"),
                    "runs without the checkpoint that run was opened with".to_string(),
                    "nothing was read or written".to_string(),
                    "restore the checkpoint setting (`chunk_checkpoint: true`".to_string(),
                    setting.to_string(),
                    "run once to finish run run_1, then remove it".to_string(),
                    command.to_string(),
                ] {
                    assert!(
                        said.contains(&want),
                        "{mode} cycle {cycle}: {want} in {said}"
                    );
                }
            }
            let own = s
                .progress()
                .claim(as_mode(mode, "pg/db"))
                .expect("the checkpoint on");
            assert_eq!(own.resume_run_id().unwrap().as_deref(), Some("run_1"));
            assert!(
                s.progress().claim(uncheckpointed(mode, "my/db")).is_ok(),
                "{mode}: another source holds no interrupted run"
            );
            abandon(&s);
            assert!(
                s.progress().claim(uncheckpointed(mode, "pg/db")).is_ok(),
                "{mode}: abandoned"
            );

            open("run_2");
            assert!(s.progress().claim(uncheckpointed(mode, "pg/db")).is_err());
            match mode {
                "chunked" => s
                    .chunk_runs()
                    .finalize_chunk_run_completed("run_2")
                    .unwrap(),
                _ => s.cursors().clear_resume_run_id("orders", "pg/db").unwrap(),
            }
            assert!(
                s.progress().claim(uncheckpointed(mode, "pg/db")).is_ok(),
                "{mode}: finished"
            );
        }
    }

    #[test]
    fn a_chunk_run_with_no_anchor_is_still_an_unfinished_run() {
        let s = store();
        let chunked = ProgressKey::chunked("orders", "pg/db");
        s.chunk_runs()
            .open_chunk_run(&chunked, "run_c", "h", 3, &[(1, 10)])
            .unwrap();
        s.cursors().reset("orders", "pg/db").unwrap();
        assert_eq!(
            s.cursors().get_resume_run_id("orders", "pg/db").unwrap(),
            None
        );
        for key in [uncheckpointed("chunked", "pg/db"), as_mode("full", "pg/db")] {
            let said = refusal(s.progress().claim(key), OWNER);
            assert!(said.contains("run run_c of mode `chunked`"), "{said}");
        }
        assert!(
            s.progress()
                .claim(uncheckpointed("chunked", "pg/other"))
                .is_ok()
        );
        let own = s.progress().claim(chunked).unwrap().chunk_run().unwrap();
        assert_eq!(own, Some(("run_c".into(), "h".into())));
    }

    #[test]
    fn a_chunk_run_that_recorded_no_source_is_unfinished_for_the_only_source() {
        let s = store();
        s.chunk_runs()
            .create_chunk_run("run_l", "orders", "h", 3)
            .unwrap();
        for cycle in 1..=2 {
            for key in [
                uncheckpointed("chunked", "pg/a"),
                as_mode("incremental", "pg/a"),
            ] {
                let said = refusal(s.progress().claim(key), OWNER);
                assert!(
                    said.contains("run run_l of mode `chunked`")
                        && said.contains("`rivet state reset-chunks -c <config> --export orders`"),
                    "cycle {cycle}: {said}"
                );
            }
            assert!(
                s.chunk_runs()
                    .in_progress_chunk_run("orders", None)
                    .unwrap()
                    .is_some(),
                "cycle {cycle}: a refusal adopts nothing"
            );
        }
        put(&s, "orders", "pg/b", "5", "id", "orders_b").unwrap();
        for key in [
            uncheckpointed("chunked", "pg/a"),
            as_mode("incremental", "pg/a"),
        ] {
            assert!(
                s.progress().claim(key).is_ok(),
                "with two sources nothing says whose run it is: only resuming it is refused"
            );
        }
        refusal(
            s.progress()
                .claim(ProgressKey::chunked("orders", "pg/a"))
                .unwrap()
                .chunk_run(),
            UNKNOWN,
        );
    }

    #[test]
    fn a_chunk_run_that_recorded_no_source_is_not_resumed_past_a_run_that_finished_after_it() {
        let s = store();
        s.chunk_runs()
            .create_chunk_run("run_l", "orders", "h", 3)
            .unwrap();
        let (later, earlier) = ("9999-01-01T00:00:00+00:00", "2000-01-01T00:00:00+00:00");
        let metric = |export: &str, run: &str, status: &str, at: &str| {
            s.exec_for_test(&format!(
                "INSERT INTO export_metrics (export_name, run_at, duration_ms, total_rows, status, run_id) \
                 VALUES ('{export}', '{at}', 1, 1, '{status}', '{run}')"
            ))
        };
        metric("orders", "run_l", "success", later);
        metric("orders", "run_failed", "failed", later);
        metric("orders", "run_before", "success", earlier);
        metric("users", "run_other", "success", later);
        let chunked = ProgressKey::chunked("orders", "pg/a");
        assert!(
            s.progress().claim(chunked.clone()).is_ok(),
            "its own row, a failed run, an earlier run and another export finish nothing after it"
        );

        metric("orders", "run_n", "success", later);
        for cycle in 1..=2 {
            for key in [
                chunked.clone(),
                uncheckpointed("chunked", "pg/a"),
                as_mode("incremental", "pg/a"),
            ] {
                let said = refusal(s.progress().claim(key), "RIVET_STATE_CHUNK_RUN_SUPERSEDED");
                for want in [
                    "chunk checkpoint run 'run_l' was left in progress by rivet 0.31 or earlier",
                    "run 'run_n' of this export finished after it was opened",
                    "nothing was read or written",
                    "`rivet state reset-chunks -c <config> --export orders` abandons run 'run_l'",
                ] {
                    assert!(said.contains(want), "cycle {cycle}: {want} in {said}");
                }
            }
            assert!(
                s.chunk_runs()
                    .in_progress_chunk_run("orders", None)
                    .unwrap()
                    .is_some(),
                "cycle {cycle}: a refusal changes nothing"
            );
        }
        s.chunk_runs()
            .reset_chunk_checkpoint("orders", "pg/a")
            .unwrap();
        assert!(
            s.progress().claim(chunked.clone()).is_ok(),
            "the remedy lifts it"
        );

        s.chunk_runs()
            .open_chunk_run(&chunked, "run_s", "h", 3, &[(1, 10)])
            .unwrap();
        metric("orders", "run_b", "success", later);
        assert!(
            s.progress().claim(chunked).is_ok(),
            "a run that recorded its source is not judged by a same-named export's runs"
        );
    }

    #[test]
    fn a_chunk_run_is_handed_to_its_own_source_only() {
        let s = store();
        let (a, b) = (
            ProgressKey::chunked("orders", "pg/a"),
            ProgressKey::chunked("orders", "pg/b"),
        );
        s.chunk_runs()
            .open_chunk_run(&a, "run_a", "h", 3, &[(1, 10)])
            .unwrap();
        let other = s.progress().claim(b.clone()).unwrap();
        assert_eq!(other.chunk_run().unwrap(), None, "P-02");
        assert_eq!(other.latest_chunk_run().unwrap(), None);
        s.chunk_runs()
            .open_chunk_run(&b, "run_b", "h", 3, &[(1, 10)])
            .expect("one in-progress run per source");
        s.chunk_runs()
            .open_chunk_run(&b, "run_b2", "h", 3, &[(1, 10)])
            .expect_err("and no second one");
        let own = |k: &ProgressKey| s.progress().claim(k.clone()).unwrap().chunk_run().unwrap();
        assert_eq!(own(&a), Some(("run_a".into(), "h".into())));
        assert_eq!(own(&b), Some(("run_b".into(), "h".into())));
        s.chunk_runs()
            .finalize_chunk_run_completed("run_a")
            .unwrap();
        assert_eq!(own(&a), None);
        assert_eq!(own(&b), Some(("run_b".into(), "h".into())));
        let latest = |k: &ProgressKey| {
            s.progress()
                .claim(k.clone())
                .unwrap()
                .latest_chunk_run()
                .unwrap()
        };
        assert_eq!(latest(&a).as_deref(), Some("run_a"));
        assert_eq!(latest(&b).as_deref(), Some("run_b"));
    }

    #[test]
    fn a_boundary_with_no_cursor_belongs_to_the_source_of_its_chunk_runs() {
        let s = store();
        let open_unanchored = |name: &str, source: &str, run: &str| {
            s.chunk_runs()
                .open_chunk_run(&ProgressKey::chunked(name, source), run, "h", 3, &[(1, 10)])
                .unwrap();
            s.cursors().reset(name, source).unwrap();
        };
        open_unanchored("here", "pg/a", "run_here");
        open_unanchored("there", "pg/b", "run_there");
        open_unanchored("both", "pg/a", "run_2");
        open_unanchored("both", "pg/b", "run_3");
        s.chunk_runs()
            .create_chunk_run("run_l", "unsourced", "h", 3)
            .unwrap();
        for name in ["here", "there", "both", "never_chunked", "unsourced"] {
            s.progression()
                .record_committed_chunked(name, "", 3, "run")
                .unwrap();
        }
        s.progression()
            .record_committed_chunked("sourced", "pg/a", 3, "run")
            .unwrap();
        let anchors = s.db.query("SELECT 1 FROM export_state", &[], |r| r.i64(0));
        assert!(anchors.unwrap().is_empty());
        assert_eq!(
            s.cursors().stored_export_names("pg/a").unwrap(),
            ["both", "here", "never_chunked", "sourced", "unsourced"]
        );
        assert_eq!(
            s.cursors().stored_export_names("pg/b").unwrap(),
            ["both", "never_chunked", "there", "unsourced"]
        );
    }

    #[test]
    fn the_state_holds_an_export_that_has_any_record_and_no_other() {
        let s = store();
        assert!(!s.cursors().holds_export("orders").unwrap());
        s.progression()
            .record_committed_chunked("orders", "", 1, "run")
            .unwrap();
        assert!(s.cursors().holds_export("orders").unwrap());
        assert!(!s.cursors().holds_export("order").unwrap());
        assert!(!s.cursors().holds_export("orders__2026-01-01").unwrap());
        s.chunk_runs()
            .create_chunk_run("run_l", "orders__2026-01-01", "h", 3)
            .unwrap();
        assert!(s.cursors().holds_export("orders__2026-01-01").unwrap());
    }

    #[test]
    fn a_chunk_run_that_recorded_no_source_is_adopted_once_by_the_only_source() {
        let s = store();
        s.chunk_runs()
            .create_chunk_run("run_l", "orders", "h", 3)
            .unwrap();
        put(&s, "orders", "pg/a", "5", "id", "orders_a").unwrap();
        put(&s, "other", "pg/b", "5", "id", "other").unwrap();
        let a = ProgressKey::chunked("orders", "pg/a");
        let claim = s.progress().claim(a.clone()).unwrap();
        assert_eq!(claim.latest_chunk_run().unwrap().as_deref(), Some("run_l"));
        assert_eq!(
            claim.chunk_run().unwrap(),
            Some(("run_l".into(), "h".into()))
        );
        assert_eq!(
            s.chunk_runs()
                .in_progress_chunk_run("orders", None)
                .unwrap(),
            None
        );
        assert_eq!(claim.resume_run_id().unwrap().as_deref(), Some("run_l"));
        assert_eq!(
            s.progress()
                .claim(ProgressKey::chunked("orders", "pg/b"))
                .unwrap()
                .chunk_run()
                .unwrap(),
            None,
            "once adopted it is its owner's"
        );
        refusal(s.progress().claim(as_mode("incremental", "pg/a")), OWNER);
    }

    #[test]
    fn a_chunk_run_that_recorded_no_source_is_refused_while_the_name_has_two_sources() {
        for other in ["cursor", "chunk_run", "keyset_range"] {
            let s = store();
            s.chunk_runs()
                .create_chunk_run("run_l", "orders", "h", 3)
                .unwrap();
            match other {
                "cursor" => put(&s, "orders", "pg/b", "5", "id", "orders_b").unwrap(),
                "chunk_run" => s
                    .chunk_runs()
                    .open_chunk_run(
                        &ProgressKey::chunked("orders", "pg/b"),
                        "run_b",
                        "h",
                        3,
                        &[],
                    )
                    .unwrap(),
                _ => s
                    .keyset_ranges()
                    .persist_keyset_ranges("orders", "pg/b", "run_k", "id", &[(None, None)])
                    .unwrap(),
            }
            let a = s
                .progress()
                .claim(ProgressKey::chunked("orders", "pg/a"))
                .unwrap();
            for cycle in 1..=2 {
                let said = refusal(a.chunk_run(), UNKNOWN);
                for want in [
                    "'run_l'",
                    "(`pg/b` and `pg/a`)",
                    "`rivet state reset-chunks -c <config> --export orders` abandons run 'run_l'",
                ] {
                    assert!(
                        said.contains(want),
                        "{other} cycle {cycle}: {want} in {said}"
                    );
                }
                assert!(
                    s.chunk_runs()
                        .in_progress_chunk_run("orders", None)
                        .unwrap()
                        .is_some(),
                    "{other} cycle {cycle}: a refusal changes nothing"
                );
            }
            s.chunk_runs()
                .reset_chunk_checkpoint("orders", "pg/a")
                .unwrap();
            assert_eq!(a.chunk_run().unwrap(), None, "{other}: the remedy lifts it");
        }
    }

    #[test]
    fn a_stored_cursor_is_refused_for_another_table_every_time_until_a_reset() {
        let s = store();
        put(&s, "orders", "pg/db", "110", "id", "orders_a").unwrap();
        assert_eq!(stream_refusal(&s, "orders_a", true), None, "its own stream");
        for cycle in 1..=2 {
            let said = stream_refusal(&s, "orders_b", true).expect("refused");
            for want in ["`orders_a`", "`orders_b`", "cursor `110`", "own names"] {
                assert!(said.contains(want), "cycle {cycle}: {want} in {said}");
            }
            assert!(
                said.contains("`rivet state reset -c <config> --export orders`"),
                "{said}"
            );
        }
        assert_eq!(
            s.cursors()
                .get("orders", "pg/db")
                .unwrap()
                .last_cursor_value
                .as_deref(),
            Some("110"),
            "a refusal changes nothing"
        );
        s.cursors().reset("orders", "pg/db").unwrap();
        assert_eq!(stream_refusal(&s, "orders_b", true), None);
    }

    #[test]
    fn a_claim_hands_out_the_progress_of_its_own_key_only() {
        let s = store();
        put(&s, "orders", "pg/db", "110", "id", "orders_a").unwrap();
        anchor(&s, "orders", "pg/db", "run_7", "orders_a").unwrap();
        put(&s, "orders", "my/db", "5", "id", "orders_a").unwrap();
        put(&s, "users", "pg/db", "9", "id", "users").unwrap();

        let own = s
            .progress()
            .claim(key("orders", "pg/db", "id", "orders_a"))
            .unwrap();
        assert_eq!(own.key(), &key("orders", "pg/db", "id", "orders_a"));
        assert_eq!(
            own.cursor().unwrap().last_cursor_value.as_deref(),
            Some("110")
        );
        assert_eq!(own.resume_run_id().unwrap().as_deref(), Some("run_7"));

        let other_source = s
            .progress()
            .claim(key("orders", "my/db", "id", "orders_a"))
            .unwrap();
        assert_eq!(
            other_source.cursor().unwrap().last_cursor_value.as_deref(),
            Some("5")
        );
        assert_eq!(other_source.resume_run_id().unwrap(), None);

        let other_column = s
            .progress()
            .claim(key("orders", "pg/db", "ts", "orders_a"))
            .unwrap();
        let e = other_column.cursor().unwrap_err();
        assert_eq!(
            crate::error::error_code(&e),
            Some("RIVET_STATE_CURSOR_OWNER_MISMATCH")
        );
        assert!(e.to_string().contains("written for `id`"), "{e}");
    }

    #[test]
    fn a_cursor_write_for_a_key_with_no_progress_column_is_refused_and_stores_nothing() {
        let s = store();
        let keyless = ProgressKey {
            column: None,
            ..key("orders", "pg/db", "id", "orders_a")
        };
        let e = s.cursors().update_with_column(&keyless, "110").unwrap_err();
        assert!(
            e.to_string()
                .contains("committed cursor `110` but its strategy has no cursor identity"),
            "{e}"
        );
        assert!(s.cursors().list_all().unwrap().is_empty());
    }

    #[test]
    fn a_stale_cursor_no_clean_run_seeks_from_is_not_progress_but_an_anchor_is() {
        let s = store();
        put(&s, "orders", "pg/db", "110", "id", "orders_a").unwrap();
        assert_eq!(stream_refusal(&s, "orders_b", false), None);
        anchor(&s, "orders", "pg/db", "run_7", "orders_a").unwrap();
        let said = stream_refusal(&s, "orders_b", false).expect("an interrupted run is progress");
        assert!(said.contains("interrupted run run_7"), "{said}");
        assert_eq!(stream_refusal(&s, "orders_a", false), None);
    }

    #[test]
    fn an_anchor_records_its_stream_before_any_cursor_exists() {
        let s = store();
        anchor(&s, "orders", "pg/db", "run_1", "orders_a").unwrap();
        assert!(stream_refusal(&s, "orders_b", true).is_some());
        assert_eq!(
            s.progress()
                .claim(key("orders", "my/db", "id", "orders_b"))
                .ok()
                .map(|_| ()),
            Some(()),
            "another source scope holds no progress"
        );
    }

    #[test]
    fn progress_written_before_streams_were_recorded_is_adopted_once_then_guarded() {
        let s = store();
        put(&s, "orders", "pg/db", "110", "id", "orders_a").unwrap();
        s.db.execute("UPDATE export_state SET stream = NULL", &[])
            .unwrap();
        assert_eq!(
            stream_refusal(&s, "orders_b", true),
            None,
            "adopted, not refused"
        );
        assert_eq!(
            s.cursors()
                .get("orders", "pg/db")
                .unwrap()
                .last_cursor_value
                .as_deref(),
            Some("110"),
            "adopted, not reset"
        );
        assert!(
            stream_refusal(&s, "orders_a", true).is_some(),
            "now `orders_b`'s"
        );
        assert_eq!(stream_refusal(&s, "orders_b", true), None);
    }

    #[test]
    fn a_qualifier_added_to_the_same_name_is_not_another_stream_but_another_qualifier_is() {
        for (stored, now, differ) in [
            ("orders", "orders", false),
            ("orders", "public.orders", false),
            ("shop.orders", "orders", false),
            ("a.orders", "b.orders", true),
            ("orders", "reorders", true),
            ("reorders", "orders", true),
            ("orders", "public.orders_b", true),
            ("", "orders", false),
            ("orders", "", false),
        ] {
            assert_eq!(streams_differ(stored, now), differ, "{stored} vs {now}");
        }
    }

    #[test]
    fn a_query_naming_no_relation_is_never_refused_or_adopted() {
        let s = store();
        put(&s, "orders", "pg/db", "110", "id", "orders_a").unwrap();
        assert_eq!(stream_refusal(&s, "", true), None, "table then query");
        put(&s, "orders", "pg/db", "120", "id", "").unwrap();
        assert_eq!(
            stream_refusal(&s, "orders_b", true),
            None,
            "query then table"
        );
        s.db.execute("UPDATE export_state SET stream = NULL", &[])
            .unwrap();
        assert_eq!(stream_refusal(&s, "", true), None);
        assert!(
            stream_refusal(&s, "orders_b", true).is_none()
                && stream_refusal(&s, "orders_a", true).is_some(),
            "a query run adopted nothing; the first table did"
        );
    }

    #[test]
    fn two_configs_with_one_export_name_keep_separate_cursors() {
        let s = store();
        put(&s, "orders", "pg/out", "2026-09-01", "updated_at", "").unwrap();
        assert_eq!(
            s.cursors()
                .get("orders", "my/out")
                .unwrap()
                .last_cursor_value,
            None,
            "another destination starts from nothing"
        );
        put(&s, "orders", "my/out", "2026-01-01", "updated_at", "").unwrap();
        assert_eq!(
            s.cursors()
                .get("orders", "pg/out")
                .unwrap()
                .last_cursor_value
                .as_deref(),
            Some("2026-09-01")
        );
        assert_eq!(
            s.cursors()
                .get("orders", "my/out")
                .unwrap()
                .last_cursor_value
                .as_deref(),
            Some("2026-01-01")
        );
        anchor(&s, "orders", "pg/out", "r1", "").unwrap();
        assert_eq!(
            s.cursors().get_resume_run_id("orders", "my/out").unwrap(),
            None
        );
    }

    #[test]
    fn a_legacy_cursor_is_continued_by_the_first_scope_that_writes_and_by_no_other() {
        let s = store();
        s.cursors().update_legacy("orders", "100").unwrap();
        assert_eq!(
            s.cursors()
                .get("orders", "a/out")
                .unwrap()
                .last_cursor_value
                .as_deref(),
            Some("100"),
            "read before any claim"
        );
        put(&s, "orders", "a/out", "200", "id", "").unwrap();
        assert_eq!(
            s.cursors()
                .get("orders", "a/out")
                .unwrap()
                .last_cursor_value
                .as_deref(),
            Some("200")
        );
        assert_eq!(
            s.cursors()
                .get("orders", "b/out")
                .unwrap()
                .last_cursor_value,
            None,
            "claimed: no other scope inherits it"
        );
        assert_eq!(
            s.cursors().list_all().unwrap().len(),
            1,
            "moved, not copied"
        );
    }

    const MASKED: &str = "postgres://host=h user=u password=*** dbname=d";
    const UNMASKED: &str = "postgres://host=h user=u password=s3cr3tpw dbname=d";

    fn scopes(s: &StateStore) -> Vec<String> {
        s.db.query(
            "SELECT prefix FROM export_state ORDER BY prefix",
            &[],
            |r| r.text(0),
        )
        .unwrap()
    }

    const SPELLED: &str = "postgres://db.host:5432/app";
    const PORTLESS: &str = "postgres://db.host/app";
    const OTHER_PORT: &str = "postgres://db.host:6000/app";

    fn column(s: &StateStore, sql: &str) -> Vec<String> {
        s.db.query(sql, &[], |r| r.opt_text(0).unwrap_or_else(|| "NULL".into()))
            .unwrap()
    }

    /// P-18: a cursor stored under a URL that left the default port out is the same source's and continues.
    #[test]
    fn a_cursor_stored_without_the_default_port_continues_under_the_spelled_one() {
        let s = store();
        put(&s, "orders", PORTLESS, "100", "id", "orders_a").unwrap();
        put(&s, "orders", OTHER_PORT, "7", "id", "orders_a").unwrap();
        put(&s, "users", PORTLESS, "55", "id", "users").unwrap();
        let claim = s.progress().claim(as_mode("incremental", SPELLED)).unwrap();
        assert_eq!(
            claim.cursor().unwrap().last_cursor_value.as_deref(),
            Some("100")
        );
        assert_eq!(
            scopes(&s),
            [PORTLESS, SPELLED, OTHER_PORT],
            "this export's row moved; another port and another export are untouched"
        );
        let other = s
            .progress()
            .claim(as_mode("incremental", OTHER_PORT))
            .unwrap();
        assert_eq!(
            other.cursor().unwrap().last_cursor_value.as_deref(),
            Some("7")
        );

        let s = store();
        put(&s, "orders", PORTLESS, "100", "id", "orders_a").unwrap();
        put(&s, "orders", SPELLED, "300", "id", "orders_a").unwrap();
        let claim = s.progress().claim(as_mode("incremental", SPELLED)).unwrap();
        assert_eq!(
            claim.cursor().unwrap().last_cursor_value.as_deref(),
            Some("300"),
            "a row already under the spelled key outranks the other spelling"
        );
        assert_eq!(scopes(&s), [SPELLED]);
    }

    /// P-18 for the checkpoints: an interrupted keyset or range-chunk run opened without the port is resumed, not left beside a fresh pass.
    #[test]
    fn an_interrupted_run_stored_without_the_default_port_is_resumed_under_the_spelled_one() {
        let s = store();
        anchor(&s, "orders", PORTLESS, "k1", "orders_a").unwrap();
        s.keyset_ranges()
            .persist_keyset_ranges("orders", PORTLESS, "k1", "id", &[(None, None)])
            .unwrap();
        let claim = s.progress().claim(as_mode("keyset", SPELLED)).unwrap();
        assert_eq!(claim.resume_run_id().unwrap().as_deref(), Some("k1"));
        assert_eq!(column(&s, "SELECT source FROM keyset_range"), [SPELLED]);

        let s = store();
        s.chunk_runs()
            .create_chunk_run("c1", "orders", "plan", 3)
            .unwrap();
        s.chunk_runs()
            .create_chunk_run("c0", "users", "plan", 3)
            .unwrap();
        s.db.execute("UPDATE chunk_run SET source = ?1", &[PORTLESS.into()])
            .unwrap();
        let claim = s
            .progress()
            .claim(ProgressKey::chunked("orders", SPELLED))
            .unwrap();
        assert_eq!(
            claim.chunk_run().unwrap(),
            Some(("c1".to_string(), "plan".to_string()))
        );
        assert_eq!(
            column(&s, "SELECT source FROM chunk_run ORDER BY run_id"),
            [PORTLESS, SPELLED],
            "another export's run is not this claim's to move"
        );

        let s = store();
        s.chunk_runs()
            .create_chunk_run("old", "orders", "plan", 3)
            .unwrap();
        s.db.execute("UPDATE chunk_run SET source = ?1", &[PORTLESS.into()])
            .unwrap();
        s.chunk_runs()
            .create_chunk_run("new", "orders", "plan", 3)
            .unwrap();
        s.db.execute(
            "UPDATE chunk_run SET source = ?1 WHERE run_id = 'new'",
            &[SPELLED.into()],
        )
        .unwrap();
        s.keyset_ranges()
            .persist_keyset_ranges("orders", PORTLESS, "k1", "id", &[(None, None)])
            .unwrap();
        s.keyset_ranges()
            .persist_keyset_ranges("orders", SPELLED, "k2", "id", &[(None, None)])
            .unwrap();
        s.progress()
            .adopt_respelled_source("orders", SPELLED)
            .unwrap();
        assert_eq!(
            column(&s, "SELECT source FROM chunk_run ORDER BY run_id"),
            [SPELLED, PORTLESS],
            "one unfinished run per source: the spelled one is kept"
        );
        assert_eq!(
            column(&s, "SELECT source FROM keyset_range ORDER BY run_id"),
            [PORTLESS, SPELLED]
        );
    }

    /// P-19: a reset clears the row of its own source, under either spelling, and no other source's.
    #[test]
    fn a_reset_clears_its_own_source_and_keeps_another_sources_cursor() {
        let s = store();
        put(&s, "orders", PORTLESS, "100", "id", "orders_a").unwrap();
        put(&s, "orders", OTHER_PORT, "7", "id", "orders_a").unwrap();
        s.cursors().update_legacy("orders", "1").unwrap();
        for cycle in 1..=2 {
            s.cursors().reset("orders", SPELLED).unwrap();
            assert_eq!(scopes(&s), [OTHER_PORT], "cycle {cycle}");
        }
        let kept = s.cursors().get("orders", OTHER_PORT).unwrap();
        assert_eq!(kept.last_cursor_value.as_deref(), Some("7"));
    }

    const LOOPBACK: &str = "postgres://127.0.0.1:5432/app";
    const LOCALHOST: &str = "postgres://localhost:5432/app";
    const LANDING: &str = "s3://bucket/orders";

    fn delivering(scope: &str, destination: &str) -> ProgressKey {
        ProgressKey {
            landing: Landing {
                destination: destination.into(),
                format: "parquet".into(),
            },
            ..as_mode("incremental", scope)
        }
    }

    fn cursor_of(s: &StateStore, scope: &str) -> Option<String> {
        s.cursors().get("orders", scope).unwrap().last_cursor_value
    }

    /// P-19: two sources that deliver to their own destinations keep their own cursors, in any order, however often they run.
    #[test]
    fn neighbour_two_sources_with_their_own_destinations_are_not_refused() {
        let s = store();
        s.cursors()
            .update_with_column(&delivering(LOOPBACK, "s3://bucket/a"), "100")
            .unwrap();
        for cycle in 1..=2 {
            let claim = s
                .progress()
                .claim(delivering(LOCALHOST, "s3://bucket/b"))
                .unwrap();
            assert_eq!(
                claim.cursor().unwrap().last_cursor_value,
                None,
                "cycle {cycle}"
            );
        }
        s.cursors()
            .update_with_column(&delivering(LOCALHOST, "s3://bucket/b"), "7")
            .unwrap();
        assert_eq!(cursor_of(&s, LOOPBACK).as_deref(), Some("100"));
        assert_eq!(cursor_of(&s, LOCALHOST).as_deref(), Some("7"));
        assert_eq!(scopes(&s), [LOOPBACK, LOCALHOST]);
    }

    /// A key that names no destination, a strategy with no stored cursor and a row written before destinations were recorded are no evidence of one dataset.
    #[test]
    fn neighbour_no_destination_signal_is_no_refusal() {
        let s = store();
        put(&s, "orders", LOOPBACK, "100", "id", "orders_a").unwrap();
        assert!(
            s.progress()
                .claim(as_mode("incremental", LOCALHOST))
                .is_ok()
        );

        let s = store();
        s.cursors()
            .update_with_column(&delivering(LOOPBACK, LANDING), "100")
            .unwrap();
        for mode in ["full", "chunked", "timewindow"] {
            let key = ProgressKey {
                continues_high_water: false,
                mode: match mode {
                    "full" => "full",
                    "chunked" => "chunked",
                    _ => "timewindow",
                },
                ..delivering(LOCALHOST, LANDING)
            };
            assert!(s.progress().claim(key).is_ok(), "{mode}");
        }

        let s = store();
        s.cursors()
            .update_with_column(&delivering(LOOPBACK, LANDING), "100")
            .unwrap();
        s.db.execute("UPDATE export_state SET destination = NULL", &[])
            .unwrap();
        assert!(s.progress().claim(delivering(LOCALHOST, LANDING)).is_ok());
    }

    /// A source that holds progress of its own continues from it, whatever else the export holds elsewhere.
    #[test]
    fn neighbour_a_source_with_its_own_progress_continues() {
        let s = store();
        s.cursors()
            .update_with_column(&delivering(LOOPBACK, LANDING), "100")
            .unwrap();
        s.cursors()
            .update_with_column(&delivering(LOCALHOST, LANDING), "7")
            .unwrap();
        for cycle in 1..=2 {
            let claim = s.progress().claim(delivering(LOCALHOST, LANDING)).unwrap();
            assert_eq!(
                claim.cursor().unwrap().last_cursor_value.as_deref(),
                Some("7"),
                "cycle {cycle}"
            );
        }
        assert_eq!(cursor_of(&s, LOOPBACK).as_deref(), Some("100"));
    }

    /// The key of the export `name` reading `orders where <filter>` into `destination`.
    fn named(name: &str, filter: &str, destination: &str) -> ProgressKey {
        ProgressKey {
            export_name: name.into(),
            population: format!("from ? where {filter}"),
            ..delivering(LOCALHOST, destination)
        }
    }

    #[test]
    fn progress_of_another_name_is_found_only_for_the_same_rows_source_and_destination() {
        let s = store();
        let was = named("orders", "a = 1", LANDING);
        s.cursors().update_with_column(&was, "100").unwrap();
        s.progress().claim(was.clone()).unwrap();
        let found = |key: &ProgressKey| s.progress().progress_under_other_names(key).unwrap();
        let held = [("orders".to_string(), "100".to_string())];
        let now = named("orders_v2", "a = 1", LANDING);
        assert_eq!(found(&now), held);
        for (key, why) in [
            (was, "its own progress"),
            (named("orders_v2", "a = 2", LANDING), "other rows"),
            (
                named("orders_v2", "a = 1", "file:///elsewhere"),
                "another destination",
            ),
            (named("orders_v2", "a = 1", ""), "no destination"),
            (
                ProgressKey {
                    source: "postgres://db.internal:5432/app".into(),
                    ..now.clone()
                },
                "another source",
            ),
            (
                ProgressKey {
                    stream: "public.users".into(),
                    ..now.clone()
                },
                "another table",
            ),
            (
                ProgressKey {
                    continues_high_water: false,
                    ..now.clone()
                },
                "a mode that re-reads everything",
            ),
        ] {
            assert_eq!(found(&key), [], "{why}");
        }
        s.cursors().set_resume_run_id(&now, "r1").unwrap();
        assert_eq!(
            found(&now),
            [],
            "the new name has an interrupted run of its own"
        );
    }

    #[test]
    fn a_destination_that_names_the_export_is_another_place_under_another_name() {
        for (written, same) in [
            ("s3://b/{export}/", false),
            ("s3://b/{table}/x", false),
            ("s3://b/{date}/", true),
            ("s3://b/{date}/{export}/", false),
        ] {
            let s = store();
            let was = named("orders", "a = 1", written);
            s.cursors().update_with_column(&was, "100").unwrap();
            s.progress().claim(was).unwrap();
            let found = s
                .progress()
                .progress_under_other_names(&named("orders_v2", "a = 1", written))
                .unwrap();
            assert_eq!(!found.is_empty(), same, "{written}");
        }
    }

    #[test]
    fn accepting_a_rename_moves_the_cursor_the_checkpoints_and_the_boundary() {
        let s = store();
        let (was, now) = (
            named("orders", "a = 1", LANDING),
            named("orders_v2", "a = 1", LANDING),
        );
        s.cursors().update_with_column(&was, "100").unwrap();
        s.progress().claim(was).unwrap();
        s.keyset_ranges()
            .persist_keyset_ranges("orders", LOCALHOST, "k1", "id", &[(None, None)])
            .unwrap();
        s.keyset_ranges()
            .persist_keyset_ranges("orders_v2", LOCALHOST, "k0", "id", &[(None, None)])
            .unwrap();
        s.chunk_runs()
            .create_chunk_run("c1", "orders", "plan", 3)
            .unwrap();
        s.db.execute("UPDATE chunk_run SET source = ?1", &[LOCALHOST.into()])
            .unwrap();
        for (source, cursor) in [(LOCALHOST, "100"), ("pg/other", "7")] {
            s.progression()
                .record_committed_incremental("orders", source, cursor, "r1")
                .unwrap();
        }
        s.progress().accept_renamed(&now, "orders").unwrap();
        assert_eq!(
            s.progression()
                .delete_progression("orders", "pg/other")
                .unwrap(),
            1
        );
        for table in [
            "export_state",
            "export_progression",
            "chunk_run",
            "keyset_range",
        ] {
            assert_eq!(
                column(&s, &format!("SELECT export_name FROM {table}")),
                ["orders_v2"],
                "{table}"
            );
        }
        assert_eq!(column(&s, "SELECT run_id FROM keyset_range"), ["k1"]);
        assert_eq!(s.progress().progress_under_other_names(&now).unwrap(), []);
        let moved = s.cursors().get("orders_v2", LOCALHOST).unwrap();
        assert_eq!(moved.last_cursor_value.as_deref(), Some("100"));
    }

    /// Another export's progress under another source is nothing of this export's.
    #[test]
    fn neighbour_another_exports_progress_is_not_evidence() {
        let s = store();
        let users = ProgressKey {
            export_name: "users".into(),
            ..delivering(LOOPBACK, LANDING)
        };
        s.cursors().update_with_column(&users, "55").unwrap();
        assert!(s.progress().claim(delivering(LOCALHOST, LANDING)).is_ok());
    }

    #[test]
    fn a_host_respelled_with_the_same_destination_is_refused_every_time_until_the_progress_is_accepted()
     {
        let s = store();
        s.cursors()
            .update_with_column(&delivering(LOOPBACK, LANDING), "100")
            .unwrap();
        for cycle in 1..=2 {
            let said = refusal(
                s.progress().claim(delivering(LOCALHOST, LANDING)),
                "RIVET_STATE_CURSOR_SOURCE_RESPELLED",
            );
            for want in [
                LOOPBACK,
                LOCALHOST,
                "cursor `100`",
                LANDING,
                "`rivet state accept -c <config> --export orders` moves the progress from `postgres://127.0.0.1:5432/app` to `postgres://localhost:5432/app`",
                "`rivet state accept` followed by `rivet state reset -c <config> --export orders` starts `postgres://localhost:5432/app` over",
                "nothing was read or written",
            ] {
                assert!(said.contains(want), "cycle {cycle}: {want}\n{said}");
            }
            assert_eq!(
                scopes(&s),
                [LOOPBACK],
                "cycle {cycle}: a refusal writes nothing"
            );
        }
        let accepted = s
            .progress()
            .accept(&delivering(LOCALHOST, LANDING))
            .unwrap();
        assert_eq!(
            accepted,
            Accepted::Rekeyed {
                held: "cursor `100`".into(),
                from: LOOPBACK.into()
            }
        );
        assert_eq!(scopes(&s), [LOCALHOST]);
        let claim = s.progress().claim(delivering(LOCALHOST, LANDING)).unwrap();
        assert_eq!(
            claim.cursor().unwrap().last_cursor_value.as_deref(),
            Some("100")
        );
        assert_eq!(
            s.progress()
                .accept(&delivering(LOCALHOST, LANDING))
                .unwrap(),
            Accepted::Unchanged
        );
    }

    /// A cursor stored under the key an `@` in the query used to produce is refused under the key of the same URL now, and `state accept` continues from it.
    #[test]
    fn a_cursor_stored_under_the_old_at_in_query_key_is_refused_then_accepted() {
        let url = "postgresql://h1:5432/a?application_name=svc@corp";
        let old = "postgres://corp:5432";
        let now = crate::config::source_state_key(crate::config::SourceType::Postgres, url);
        assert_eq!(now, "postgres://h1:5432/a");
        let s = store();
        s.cursors()
            .update_with_column(&delivering(old, LANDING), "100")
            .unwrap();
        let said = refusal(
            s.progress().claim(delivering(&now, LANDING)),
            "RIVET_STATE_CURSOR_SOURCE_RESPELLED",
        );
        for want in [
            old,
            now.as_str(),
            "cursor `100`",
            "`rivet state accept -c <config> --export orders` moves the progress from `postgres://corp:5432` to `postgres://h1:5432/a`",
        ] {
            assert!(said.contains(want), "{want}\n{said}");
        }
        assert_eq!(scopes(&s), [old], "a refusal writes nothing");
        s.progress().accept(&delivering(&now, LANDING)).unwrap();
        assert_eq!(scopes(&s), [now.as_str()]);
        let claim = s.progress().claim(delivering(&now, LANDING)).unwrap();
        assert_eq!(
            claim.cursor().unwrap().last_cursor_value.as_deref(),
            Some("100")
        );
    }

    /// #1321: progress a release up to 0.34.0 stored under the key it cut from the same URL is refused, then moved by accept, whatever the mode and whether or not the row recorded a destination.
    #[test]
    fn progress_under_the_superseded_key_is_refused_then_accepted() {
        for (old, superseded) in [
            ("postgres://corp", Some("postgres://corp:5432")),
            ("postgres://u:p;pwd=***", None),
        ] {
            refused_then_accepted(old, superseded);
        }
    }

    /// Progress stored under `old` stops a run whose key supersedes `superseded`, and goes on after accept.
    fn refused_then_accepted(old: &str, superseded: Option<&str>) {
        const RUN: &str = "orders_run_1";
        let shown = shown_source(old);
        for (mode, landing, held) in [
            ("incremental", LANDING, "cursor `100`"),
            ("incremental", "", "cursor `100`"),
            ("keyset", LANDING, "interrupted run orders_run_1"),
            ("chunked", "", "interrupted run orders_run_1"),
        ] {
            let s = store();
            let keyed = |scope: &str, destination: &str| ProgressKey {
                continues_high_water: mode == "incremental",
                resumable: mode != "incremental",
                mode,
                ..delivering(scope, destination)
            };
            let now = ProgressKey {
                superseded_source: superseded.map(str::to_string),
                ..keyed(LOCALHOST, LANDING)
            };
            match mode {
                "incremental" => s
                    .cursors()
                    .update_with_column(&keyed(old, landing), "100")
                    .unwrap(),
                _ => s
                    .cursors()
                    .set_resume_run_id(&keyed(old, landing), RUN)
                    .unwrap(),
            }
            for _ in 0..2 {
                let said = refusal(
                    s.progress().claim(now.clone()),
                    "RIVET_STATE_CURSOR_SOURCE_RESPELLED",
                );
                assert!(
                    said.contains(held) && said.contains(&shown),
                    "{mode}: {said}"
                );
                assert!(!said.contains("***"), "{mode}: {said}");
            }
            assert_eq!(scopes(&s), [old], "{mode}: a refusal writes nothing");
            assert_eq!(
                s.progress().accept(&now).unwrap(),
                Accepted::Rekeyed {
                    held: held.into(),
                    from: old.into()
                },
                "{mode}"
            );
            assert_eq!(scopes(&s), [LOCALHOST], "{mode}");
            let claim = s.progress().claim(now).unwrap();
            match mode {
                "incremental" => assert_eq!(
                    claim.cursor().unwrap().last_cursor_value.as_deref(),
                    Some("100")
                ),
                _ => assert_eq!(
                    claim.resume_run_id().unwrap().as_deref(),
                    Some(RUN),
                    "{mode}"
                ),
            }
        }
    }

    const DATED: &str = "s3://bucket/{date}/orders";
    const RUN: &str = "orders_run_1";

    /// The key of a `mode` run on `scope` that delivers to `destination`.
    fn resumable(mode: &'static str, scope: &str, destination: &str) -> ProgressKey {
        ProgressKey {
            continues_high_water: false,
            resumable: true,
            mode,
            ..delivering(scope, destination)
        }
    }

    /// Record `run` of `scope` in the run ledger, started at hour `hour` and writing to `place`.
    fn ledgered(s: &StateStore, run: &str, scope: &str, place: &str, hour: u8) {
        let at = format!("2026-01-01T{hour:02}:00:00+00:00");
        s.runs().begin_run(run, "orders", place, &at).unwrap();
        s.runs().record_run_source(run, scope).unwrap();
    }

    /// A run interrupted under another spelling of the server is refused, then moved by accept, wherever its destination is recorded.
    #[test]
    fn an_interrupted_run_under_another_host_is_refused_then_accepted() {
        for (mode, landing, ledger, now) in [
            ("keyset", LANDING, None, LANDING),
            ("chunked", "", Some(LANDING), LANDING),
            ("keyset", "s3://bucket/elsewhere", Some(LANDING), LANDING),
            ("chunked", "", Some("s3://bucket/2026-01-01/orders"), DATED),
        ] {
            let s = store();
            let old = resumable(mode, LOOPBACK, landing);
            s.cursors().set_resume_run_id(&old, RUN).unwrap();
            s.cursors().update_with_column(&old, "7").unwrap();
            if let Some(place) = ledger {
                ledgered(&s, RUN, LOOPBACK, place, 1);
            }
            let key = resumable(mode, LOCALHOST, now);
            assert_eq!(
                s.progress().source_to_move_from(&key).unwrap().as_deref(),
                Some(LOOPBACK)
            );
            for _ in 0..2 {
                let said = refusal(
                    s.progress().claim(key.clone()),
                    "RIVET_STATE_CURSOR_SOURCE_RESPELLED",
                );
                assert!(said.contains("interrupted run orders_run_1"), "{said}");
            }
            assert_eq!(scopes(&s), [LOOPBACK], "a refusal writes nothing");
            s.progress().accept(&key).unwrap();
            assert_eq!(s.progress().source_to_move_from(&key).unwrap(), None);
            let claim = s.progress().claim(key).unwrap();
            assert_eq!(claim.resume_run_id().unwrap().as_deref(), Some(RUN));
        }
    }

    /// A run whose ledger row names another destination stops nobody, whatever its progress row says.
    #[test]
    fn neighbour_an_interrupted_run_that_wrote_elsewhere_is_not_refused() {
        let s = store();
        s.cursors()
            .set_resume_run_id(&resumable("keyset", LOOPBACK, LANDING), RUN)
            .unwrap();
        s.cursors()
            .update_with_column(&resumable("keyset", LOOPBACK, LANDING), "7")
            .unwrap();
        ledgered(&s, RUN, LOOPBACK, "s3://bucket/elsewhere", 1);
        let claim = s
            .progress()
            .claim(resumable("keyset", LOCALHOST, LANDING))
            .unwrap();
        assert_eq!(claim.resume_run_id().unwrap(), None);
    }

    /// Only a run of this source that started later and finished at the same destination replaces an interrupted run held elsewhere.
    #[test]
    fn an_interrupted_run_held_elsewhere_is_passed_by_a_later_delivery() {
        for (scope, place, hour, status, refused) in [
            (LOCALHOST, LANDING, 2, "success", false),
            (LOCALHOST, LANDING, 2, "failed", true),
            (LOCALHOST, LANDING, 0, "success", true),
            (LOCALHOST, "s3://bucket/elsewhere", 2, "success", true),
            ("postgres://third:5432/app", LANDING, 2, "success", true),
        ] {
            let s = store();
            s.cursors()
                .set_resume_run_id(&resumable("chunked", LOOPBACK, LANDING), RUN)
                .unwrap();
            ledgered(&s, RUN, LOOPBACK, LANDING, 1);
            ledgered(&s, "orders_run_2", scope, place, hour);
            s.runs()
                .finish_run("orders_run_2", status, "2026-01-01T03:00:00+00:00")
                .unwrap();
            let claimed = s.progress().claim(resumable("chunked", LOCALHOST, LANDING));
            assert_eq!(claimed.is_err(), refused, "{scope} {place} {hour} {status}");
        }
    }

    /// A split interrupted under another address stops the whole export and names a unit; a later whole run, another destination and another export's units stop nobody.
    #[test]
    fn an_interrupted_split_held_elsewhere_stops_the_whole_export() {
        for (unit, place, later, refused) in [
            ("orders#0", LANDING, None, true),
            ("orders#0", LANDING, Some(LOCALHOST), false),
            ("orders#0", LANDING, Some(LOOPBACK), false),
            ("orders#0", "s3://bucket/elsewhere", None, false),
            ("orders#x", LANDING, None, false),
            ("orders#", LANDING, None, false),
            ("other#0", LANDING, None, false),
        ] {
            let s = store();
            let key = ProgressKey {
                export_name: unit.into(),
                ..resumable("chunked", LOOPBACK, place)
            };
            s.cursors().set_resume_run_id(&key, RUN).unwrap();
            ledgered(&s, RUN, LOOPBACK, place, 1);
            if let Some(source) = later {
                ledgered(&s, "orders_run_2", source, LANDING, 2);
                s.runs()
                    .finish_run("orders_run_2", "success", "2026-01-01T03:00:00+00:00")
                    .unwrap();
            }
            let claimed = s.progress().claim(resumable("chunked", LOCALHOST, LANDING));
            assert_eq!(claimed.is_err(), refused, "{unit} {place} {later:?}");
            if refused {
                let said = refusal(claimed, "RIVET_STATE_CURSOR_SOURCE_RESPELLED");
                assert!(
                    said.contains("split unit 'orders#0'") && said.contains(LOOPBACK),
                    "{said}"
                );
            }
        }
        let s = store();
        s.cursors()
            .set_resume_run_id(&resumable("chunked", LOOPBACK, LANDING), RUN)
            .unwrap();
        for unbound in [
            resumable("chunked", "", LANDING),
            resumable("chunked", LOCALHOST, ""),
        ] {
            s.progress().refuse_respelled_source(&unbound).unwrap();
        }
    }

    /// A keyset run that finished and was stopped before it released its anchor is not an interrupted run elsewhere either; a finished range run still is.
    #[test]
    fn a_finished_run_held_elsewhere_counts_only_for_range_chunks() {
        for (mode, refused) in [("keyset", false), ("chunked", true)] {
            let s = store();
            s.cursors()
                .set_resume_run_id(&resumable(mode, LOOPBACK, LANDING), RUN)
                .unwrap();
            ledgered(&s, RUN, LOOPBACK, LANDING, 1);
            s.runs()
                .finish_run(RUN, "success", "2026-01-01T03:00:00+00:00")
                .unwrap();
            let claimed = s.progress().claim(resumable(mode, LOCALHOST, LANDING));
            assert_eq!(claimed.is_err(), refused, "{mode}");
        }
    }

    /// An interrupted run that delivers elsewhere, or whose destination is not known, stops nobody of another source.
    #[test]
    fn neighbour_an_interrupted_run_of_another_source_is_not_refused() {
        for (scope, destination) in [
            (LOOPBACK, "s3://bucket/elsewhere"),
            (LOOPBACK, ""),
            ("postgres://corp:5432", "s3://bucket/elsewhere"),
            ("postgres://u:p;pwd=***", "s3://bucket/elsewhere"),
            ("mysql://u:p;pwd=***", ""),
        ] {
            let s = store();
            let keyset = |scope: &str, destination: &str| ProgressKey {
                continues_high_water: false,
                resumable: true,
                mode: "keyset",
                superseded_source: Some("postgres://corp:5432".into()),
                ..delivering(scope, destination)
            };
            s.cursors()
                .set_resume_run_id(&keyset(scope, destination), "orders_run_1")
                .unwrap();
            s.cursors()
                .update_with_column(&keyset(scope, destination), "7")
                .unwrap();
            assert!(
                s.progress().claim(keyset(LOCALHOST, LANDING)).is_ok(),
                "{scope}"
            );
        }
    }

    /// A config that names no source is left to the refusal of its URL.
    #[test]
    fn neighbour_a_key_without_a_source_is_not_refused_for_its_progress() {
        let s = store();
        s.cursors()
            .update_with_column(&delivering(LOCALHOST, LANDING), "100")
            .unwrap();
        s.progress()
            .refuse_respelled_source(&delivering("", LANDING))
            .unwrap();
        refusal(
            s.progress()
                .refuse_respelled_source(&delivering(LOOPBACK, LANDING)),
            "RIVET_STATE_CURSOR_SOURCE_RESPELLED",
        );
    }

    /// The remedy for two servers works from the refused state.
    #[test]
    fn two_servers_sharing_a_destination_start_over_by_accept_then_reset() {
        let s = store();
        s.cursors()
            .update_with_column(&delivering(LOOPBACK, LANDING), "100")
            .unwrap();
        refusal(
            s.progress().claim(delivering(LOCALHOST, LANDING)),
            "RIVET_STATE_CURSOR_SOURCE_RESPELLED",
        );
        s.progress()
            .accept(&delivering(LOCALHOST, LANDING))
            .unwrap();
        s.cursors().reset("orders", LOCALHOST).unwrap();
        assert_eq!(scopes(&s), Vec::<String>::new());
        let claim = s.progress().claim(delivering(LOCALHOST, LANDING)).unwrap();
        assert_eq!(claim.cursor().unwrap().last_cursor_value, None);
        s.cursors()
            .update_with_column(&delivering(LOCALHOST, LANDING), "5")
            .unwrap();
        assert!(s.progress().claim(delivering(LOCALHOST, LANDING)).is_ok());
        refusal(
            s.progress().claim(delivering(LOOPBACK, LANDING)),
            "RIVET_STATE_CURSOR_SOURCE_RESPELLED",
        );
    }

    /// Accept moves the checkpoint rows of the old source with its cursor.
    #[test]
    fn accept_moves_the_checkpoints_with_the_cursor() {
        let s = store();
        s.cursors()
            .update_with_column(&delivering(LOOPBACK, LANDING), "100")
            .unwrap();
        s.keyset_ranges()
            .persist_keyset_ranges("orders", LOOPBACK, "k1", "id", &[(None, None)])
            .unwrap();
        s.chunk_runs()
            .create_chunk_run("c1", "orders", "plan", 3)
            .unwrap();
        s.db.execute("UPDATE chunk_run SET source = ?1", &[LOOPBACK.into()])
            .unwrap();
        s.progress()
            .accept(&delivering(LOCALHOST, LANDING))
            .unwrap();
        assert_eq!(column(&s, "SELECT source FROM keyset_range"), [LOCALHOST]);
        assert_eq!(column(&s, "SELECT source FROM chunk_run"), [LOCALHOST]);
        assert_eq!(scopes(&s), [LOCALHOST]);
    }

    /// With several sources delivering to the destination, accept takes the one that ran last and leaves the rest.
    #[test]
    fn accept_takes_the_newest_source() {
        let s = store();
        s.cursors()
            .update_with_column(&delivering(LOOPBACK, LANDING), "100")
            .unwrap();
        s.cursors()
            .update_with_column(
                &delivering("postgres://db.internal:5432/app", LANDING),
                "900",
            )
            .unwrap();
        let accepted = s
            .progress()
            .accept(&delivering(LOCALHOST, LANDING))
            .unwrap();
        assert_eq!(
            accepted,
            Accepted::Rekeyed {
                held: "cursor `900`".into(),
                from: "postgres://db.internal:5432/app".into()
            }
        );
        assert_eq!(scopes(&s), [LOOPBACK, LOCALHOST]);
        assert_eq!(cursor_of(&s, LOCALHOST).as_deref(), Some("900"));
    }

    /// A row under the new source that holds no progress yet does not swallow the progress accept moves onto it.
    #[test]
    fn accept_moves_the_progress_over_an_empty_row_of_the_new_source() {
        let s = store();
        s.cursors()
            .update_with_column(&delivering(LOOPBACK, LANDING), "100")
            .unwrap();
        s.cursors()
            .update_with_column(&delivering(LOCALHOST, LANDING), "1")
            .unwrap();
        s.cursors().clear_cursor_value("orders", LOCALHOST).unwrap();
        refusal(
            s.progress().claim(delivering(LOCALHOST, LANDING)),
            "RIVET_STATE_CURSOR_SOURCE_RESPELLED",
        );
        s.progress()
            .accept(&delivering(LOCALHOST, LANDING))
            .unwrap();
        assert_eq!(cursor_of(&s, LOCALHOST).as_deref(), Some("100"));
        assert_eq!(scopes(&s), [LOCALHOST]);
    }

    /// `plan` asks the refusal without claiming: the same verdict as a run, and a source with progress passes.
    #[test]
    fn plan_reads_the_same_refusal_as_a_run() {
        let s = store();
        s.cursors()
            .update_with_column(&delivering(LOOPBACK, LANDING), "100")
            .unwrap();
        refusal(
            s.progress()
                .refuse_respelled_source(&delivering(LOCALHOST, LANDING)),
            "RIVET_STATE_CURSOR_SOURCE_RESPELLED",
        );
        assert!(
            s.progress()
                .refuse_respelled_source(&delivering(LOOPBACK, LANDING))
                .is_ok()
        );
    }

    const SPENT_1: &str = "from ? where spent = 1";
    const SPENT_0: &str = "from ? where spent = 0";

    fn reading(stream: &str, schema: &str, population: &str) -> ProgressKey {
        ProgressKey {
            stream: stream.into(),
            schema: schema.into(),
            population: population.into(),
            ..as_mode("incremental", "pg/db")
        }
    }

    /// An edited filter or another schema under the same name is another stream.
    #[test]
    fn an_edited_filter_or_another_schema_is_refused_until_it_is_restored_or_reset() {
        let s = store();
        let wrote = reading("orders", "", SPENT_1);
        s.cursors().update_with_column(&wrote, "10").unwrap();
        assert_eq!(
            column(
                &s,
                "SELECT stream || '|' || source_schema || '|' || population FROM export_state"
            ),
            [format!("orders||{SPENT_1}")],
            "every cursor write records what it read"
        );
        let own_search_path = "orders under the server's own search_path";
        let edits = [
            (
                reading("orders", "", SPENT_0),
                format!("orders ({SPENT_1})"),
                format!("orders ({SPENT_0})"),
            ),
            (
                reading("orders", "sales", SPENT_1),
                own_search_path.to_string(),
                "orders under search_path sales".to_string(),
            ),
            (
                reading("hr.orders", "", SPENT_1),
                "orders".to_string(),
                "hr.orders".to_string(),
            ),
        ];
        for (edited, was, now) in &edits[..2] {
            for cycle in 1..=2 {
                let said = refusal(
                    s.progress().claim(edited.clone()),
                    "RIVET_STATE_CURSOR_STREAM_MISMATCH",
                );
                for want in [
                    "its stored progress (cursor `10`)",
                    &format!("was written reading `{was}`"),
                    &format!("this export reads `{now}`"),
                    "two exports sharing a name in one state database need their own names",
                    "restore what it read to continue from the stored progress",
                    &format!("`rivet state reset -c <config> --export orders` starts `{now}` over"),
                    "it discards the progress 'orders' holds on this source",
                ] {
                    assert!(said.contains(want), "cycle {cycle}: {want} in {said}");
                }
            }
        }
        let (qualified, _, _) = &edits[2];
        assert!(
            s.progress().claim(qualified.clone()).is_ok(),
            "a bare stored name may be the qualified one, as before"
        );
        let restored = s
            .progress()
            .claim(wrote.clone())
            .expect("what it read, restored");
        assert_eq!(
            restored.cursor().unwrap().last_cursor_value.as_deref(),
            Some("10")
        );
        s.cursors().reset("orders", "pg/db").unwrap();
        let fresh = s
            .progress()
            .claim(edits[0].0.clone())
            .expect("after the reset");
        assert_eq!(fresh.cursor().unwrap().last_cursor_value, None);
    }

    /// A query as written and a substituted query that fills its placeholders are one row set.
    #[test]
    fn a_substituted_query_is_the_rows_of_the_template_it_fills() {
        let written = "from ? where region = '${region}' and day >= ${from} order by id";
        let filled = "from ? where region = 'eu' and day >= 20 order by id";
        for (a, b, same) in [
            (written, filled, true),
            (written, written, true),
            (filled, filled, true),
            (written, "from ? where region = 'eu' and day >= 20", false),
            (written, "from ? where region = 'eu' order by id", false),
            (
                written,
                "from ? where day >= 20 and region = 'eu' order by id",
                false,
            ),
            (
                written,
                "x from ? where region = 'eu' and day >= 20 order by id",
                false,
            ),
            (
                filled,
                "from ? where region = 'us' and day >= 20 order by id",
                false,
            ),
            (
                "from ? where a = ${x}",
                "from ? where a = ${x} and id > 0",
                false,
            ),
            ("from ? where a = ${x}", "from ? where a = ${y}", false),
            ("from ? where ${f}", "from ? where anything at all", true),
            ("a${x}b${y}b${z}c", "a1b2b3c", true),
            ("a${x}b${y}b${z}c", "a1b2c", false),
            ("a${x}a", "a", false),
            ("a${x}a", "aa", true),
            ("${x} and ${y}", "1 and 2 and 3", true),
            ("${x} or ${y}", "1 and 2", false),
        ] {
            assert_eq!(same_rows(a, b), same, "{a} / {b}");
            assert_eq!(same_rows(b, a), same, "{b} / {a}");
        }
    }

    /// A plan sealed before templates were recorded carries the substituted query.
    #[test]
    fn a_plan_sealed_with_its_values_substituted_and_a_template_continue_each_other() {
        let written = "from ? where spent = ${spent}";
        for (stored, now) in [(written, SPENT_1), (SPENT_1, written), (written, SPENT_0)] {
            let s = store();
            s.cursors()
                .update_with_column(&reading("orders", "", stored), "10")
                .unwrap();
            let claim = s
                .progress()
                .claim(reading("orders", "", now))
                .expect("one row set");
            assert_eq!(
                claim.cursor().unwrap().last_cursor_value.as_deref(),
                Some("10")
            );
            assert_eq!(
                s.progress().accept(&reading("orders", "", now)).unwrap(),
                Accepted::Unchanged
            );
        }
        let s = store();
        s.cursors()
            .update_with_column(&reading("orders", "", written), "10")
            .unwrap();
        for edited in [
            "from ? where spent = ${spent} and id > 0",
            "from ? where paid = 1",
        ] {
            refusal(
                s.progress().claim(reading("orders", "", edited)),
                "RIVET_STATE_CURSOR_STREAM_MISMATCH",
            );
        }
    }

    /// A MongoDB collection dropped and created again is another stream.
    #[test]
    fn a_collection_created_again_is_refused_until_it_is_accepted_or_reset() {
        let rows = "select * from ?";
        let (first, second) = (
            population_of(rows.into(), Some("aa")),
            population_of(rows.into(), Some("bb")),
        );
        let s = store();
        s.cursors()
            .update_with_column(&reading("orders", "", &first), "10")
            .unwrap();
        s.progress()
            .claim(reading("orders", "", &first))
            .expect("the same collection");
        let said = refusal(
            s.progress().claim(reading("orders", "", &second)),
            "RIVET_STATE_CURSOR_STREAM_MISMATCH",
        );
        for part in [
            "orders (select * from ? ; collection created as aa)",
            "orders (select * from ? ; collection created as bb)",
            "dropped and created again is another stream",
            "rivet state reset",
            "rivet state accept",
        ] {
            assert!(said.contains(part), "{part}: {said}");
        }
        assert!(matches!(
            s.progress()
                .accept(&reading("orders", "", &second))
                .unwrap(),
            Accepted::Rebound { .. }
        ));
        s.progress()
            .claim(reading("orders", "", &second))
            .expect("accepted as the collection it reads now");
        refusal(
            s.progress().claim(reading("orders", "", &first)),
            "RIVET_STATE_CURSOR_STREAM_MISMATCH",
        );
    }

    /// Progress written before incarnations were recorded is adopted by a run that names one, and the next write binds it.
    #[test]
    fn progress_written_before_incarnations_were_recorded_is_adopted_then_bound() {
        let rows = "select * from ?";
        let (first, second) = (
            population_of(rows.into(), Some("aa")),
            population_of(rows.into(), Some("bb")),
        );
        let s = store();
        s.cursors()
            .update_with_column(&reading("orders", "", rows), "10")
            .unwrap();
        s.progress()
            .claim(reading("orders", "", &first))
            .expect("adopted once");
        s.cursors()
            .update_with_column(&reading("orders", "", &first), "20")
            .unwrap();
        refusal(
            s.progress().claim(reading("orders", "", &second)),
            "RIVET_STATE_CURSOR_STREAM_MISMATCH",
        );
        s.progress()
            .claim(reading("orders", "", rows))
            .expect("a run that names none still continues");
    }

    /// The rows of `orders` read with `tables` found, each spelled `schema.table`.
    fn found_in(tables: &[&str]) -> ProgressKey {
        let incarnation = incarnation_of_tables(&self::tables(tables));
        let rows = population_of("select * from ?".into(), incarnation.as_deref());
        reading("orders", "", &rows)
    }

    /// The tables of a query are named once each in the order read, and none are no incarnation.
    #[test]
    fn the_tables_of_a_query_are_one_incarnation() {
        let named = |tables: &[&str]| found_in(tables).population;
        assert_eq!(
            named(&["mta.t", "ref.u", "mta.t"]),
            "select * from ? ; collection created as tables \
             [{\"schema\":\"mta\",\"table\":\"t\",\"written\":false,\"number\":null},\
             {\"schema\":\"ref\",\"table\":\"u\",\"written\":false,\"number\":null}]"
        );
        assert_eq!(named(&[]), "select * from ?");
    }

    /// A table the login finds in another schema is another stream, refused twice by the two schemas' names, until the edit is accepted.
    #[test]
    fn a_table_found_in_another_schema_is_refused_until_accepted() {
        let s = store();
        s.cursors()
            .update_with_column(&found_in(&["mta.t"]), "10")
            .unwrap();
        s.progress()
            .claim(found_in(&["mta.t"]))
            .expect("the same schema");
        for cycle in 1..=2 {
            let said = refusal(
                s.progress().claim(found_in(&["mtb.t"])),
                "RIVET_STATE_CURSOR_STREAM_MISMATCH",
            );
            for part in [
                "was written reading `orders in schema mta`",
                "this export reads `orders in schema mtb`",
                "(`table: schema.name`)",
            ] {
                assert!(said.contains(part), "cycle {cycle}: {part}: {said}");
            }
        }
        assert!(matches!(
            s.progress().accept(&found_in(&["mtb.t"])).unwrap(),
            Accepted::Rebound { .. }
        ));
        s.progress().claim(found_in(&["mtb.t"])).expect("accepted");
        refusal(
            s.progress().claim(found_in(&["mta.t"])),
            "RIVET_STATE_CURSOR_STREAM_MISMATCH",
        );
    }

    /// A table kept as the one it was has its first number and the last look beside it where that tells more; one in its place is told apart even under the same number, and only the run that ends stores a look.
    #[test]
    fn the_last_look_at_a_table_is_kept_beside_its_first_number() {
        let look = |number: &str, log: Option<&str>| Sighting {
            number: number.into(),
            log: log.map(str::to_string),
        };
        let seen = |number: &str, log: Option<&str>| FoundTable {
            seen: Some(look(number, log)),
            ..table("d.t#1")
        };
        let was = table("d.t#1");
        assert_eq!(was.sighting(), Some(look("1", None)));
        for (now, kept) in [
            (table("d.t#1"), None),
            (table("d.t#2"), Some(look("2", None))),
            (seen("1", Some("b.1:4")), Some(look("1", Some("b.1:4")))),
        ] {
            let same = now.clone().kept_as(&was);
            assert_eq!(same.number, was.number);
            assert_eq!(same.seen, kept);
            let told = now.in_place_of(&was).number;
            assert_ne!(told, was.number);
        }
        assert_eq!(table("d.t#2").in_place_of(&was).number, Some("2".into()));

        let of = |query: &str, table: FoundTable| {
            let rows = incarnation_of_tables(&[table]);
            reading("orders", "", &population_of(query.into(), rows.as_deref()))
        };
        let s = store();
        let stored = || bound(&s)[0].clone();
        let (first, later) = (of("q", was), of("q", seen("1", Some("b.1:4"))));
        s.cursors().update_with_column(&first, "10").unwrap();
        let begun = stored();
        let claimed = s.progress().claim(later).expect("the same table");
        assert_eq!(stored(), begun);
        claimed.keep_last_look().unwrap();
        assert!(stored().contains("b.1:4"), "{}", stored());
        let ended = stored();
        let plain = s.progress().claim(first).expect("the same table");
        plain.keep_last_look().unwrap();
        assert_eq!(
            stored(),
            ended,
            "a run that looked no further stores nothing"
        );
    }

    /// The tables of the stored progress are read back as they were seen, past a row that names none.
    #[test]
    fn the_tables_of_the_stored_progress_are_read_back() {
        let s = store();
        let found = FoundTable {
            seen: Some(Sighting {
                number: "7".into(),
                log: Some("b.1:4".into()),
            }),
            ..table("d.t#1")
        };
        let rows = incarnation_of_tables(std::slice::from_ref(&found));
        let named = reading("orders", "", &population_of("q".into(), rows.as_deref()));
        let untold = reading("orders", "", &population_of("q".into(), None));
        let read = || s.progress().tables_read(&named).unwrap();
        assert!(read().is_empty(), "nothing is stored");
        s.cursors().update_with_column(&untold, "10").unwrap();
        assert!(read().is_empty(), "the stored row names no table");
        s.cursors().update_with_column(&named, "10").unwrap();
        assert_eq!(read(), [found]);
    }

    /// A run that goes on keeps the look it was opened with through its pages; another run, other rows, or a row that told of no table takes the look of now.
    #[test]
    fn a_run_that_goes_on_keeps_the_look_it_was_opened_with() {
        let of = |query: &str, number: Option<&str>| {
            let found = number.map(|number| {
                let log = Some("b.1:4".to_string());
                let number = number.to_string();
                FoundTable {
                    seen: Some(Sighting { number, log }),
                    ..table("d.t#1")
                }
            });
            let rows = found.and_then(|found| incarnation_of_tables(&[found]));
            reading("orders", "", &population_of(query.into(), rows.as_deref()))
        };
        let (first, later) = (of("q", Some("1")), of("q", Some("2")));
        for (opened, run, now, kept) in [
            (&first, "r1", &later, true),
            (&first, "r2", &later, false),
            (&first, "r1", &of("other", Some("2")), false),
            (&of("q", None), "r1", &later, false),
        ] {
            let s = store();
            s.cursors().set_resume_run_id(opened, "r1").unwrap();
            s.cursors().set_resume_run_id(now, run).unwrap();
            s.cursors().update_with_column(now, "10").unwrap();
            let want = if kept { opened } else { now };
            let held = column(&s, "SELECT population FROM export_state");
            assert_eq!(
                held.as_slice(),
                std::slice::from_ref(&want.population),
                "{run}"
            );
        }
        let s = store();
        s.cursors().update_with_column(&first, "10").unwrap();
        s.cursors().update_with_column(&later, "11").unwrap();
        let held = column(&s, "SELECT population FROM export_state");
        assert_eq!(
            held.as_slice(),
            std::slice::from_ref(&later.population),
            "no run is unfinished"
        );
    }

    /// Another spelling of the database is another stream, told by the databases and never as a table created again, until accepted; progress that names no database takes the first it meets, and a run that names none continues.
    #[test]
    fn another_spelling_of_the_database_is_another_population() {
        let of = |database: Option<&str>, number: &str| {
            let found = [FoundTable {
                database: database.map(str::to_string),
                ..table(&format!("dbo.t#{number}"))
            }];
            let rows = incarnation_of_tables(&found);
            reading("orders", "", &population_of("q".into(), rows.as_deref()))
        };
        let s = store();
        s.cursors()
            .update_with_column(&of(None, "7"), "10")
            .unwrap();
        let upper = of(Some("Shop"), "7");
        s.progress().claim(upper.clone()).expect("adopted once");
        s.progress().claim(of(None, "7")).expect("none named");
        assert!(bound(&s)[0].contains("Shop"), "{:?}", bound(&s));
        for lower in [of(Some("shop"), "7"), of(Some("shop"), "8")] {
            let said = refusal(
                s.progress().claim(lower),
                "RIVET_STATE_CURSOR_STREAM_MISMATCH",
            );
            for part in [
                "was written reading `orders in database Shop`",
                "this export reads `orders in database shop`",
            ] {
                assert!(said.contains(part), "{part}: {said}");
            }
        }
        let lower = of(Some("shop"), "8");
        let accepted = s.progress().accept(&lower).unwrap();
        assert!(matches!(accepted, Accepted::Rebound { .. }));
        s.progress().claim(lower).expect("accepted");
        refusal(
            s.progress().claim(upper),
            "RIVET_STATE_CURSOR_STREAM_MISMATCH",
        );
    }

    /// An export of a query is named by its query, and an edited filter in another schema is told by the filter.
    #[test]
    fn a_query_in_another_schema_is_named_as_a_query() {
        let of = |rows: &str, schema: &str| {
            let incarnation = incarnation_of_tables(&[table(&format!("{schema}.t"))]);
            reading("", "", &population_of(rows.into(), incarnation.as_deref()))
        };
        let s = store();
        s.cursors()
            .update_with_column(&of(SPENT_1, "mta"), "10")
            .unwrap();
        let said = refusal(
            s.progress().claim(of(SPENT_1, "mtb")),
            "RIVET_STATE_CURSOR_STREAM_MISMATCH",
        );
        assert!(said.contains("reading `its query in schema mta`"), "{said}");
        let said = refusal(
            s.progress().claim(of(SPENT_0, "mtb")),
            "RIVET_STATE_CURSOR_STREAM_MISMATCH",
        );
        assert!(
            said.contains(&format!("`its query ({SPENT_0})`"))
                || said.contains(&format!("({SPENT_0})`")),
            "{said}"
        );
        assert!(!said.contains("tables"), "{said}");
    }

    /// The first claim over progress written without a schema records the one it reads, so the next login is compared; a claim that names none leaves the row.
    #[test]
    fn progress_written_before_schemas_were_recorded_is_bound_by_the_first_claim() {
        let s = store();
        s.cursors()
            .update_with_column(&found_in(&[]), "10")
            .unwrap();
        s.progress()
            .claim(found_in(&["mta.t"]))
            .expect("adopted once");
        let recorded = bound(&s);
        assert!(recorded[0].contains("mta"), "{recorded:?}");
        refusal(
            s.progress().claim(found_in(&["mtb.t"])),
            "RIVET_STATE_CURSOR_STREAM_MISMATCH",
        );
        s.progress()
            .claim(found_in(&[]))
            .expect("a run that names none");
        assert_eq!(bound(&s), recorded);
    }

    /// A table with another number is refused by both numbers until it is accepted; another spelling of the name, a table only one side numbers and a source without numbers are not.
    #[test]
    fn a_table_created_again_is_refused_until_it_is_accepted() {
        let s = store();
        let first = ["mta.t#7", "ref.u#8"];
        s.cursors()
            .update_with_column(&found_in(&first), "10")
            .unwrap();
        for same in [
            found_in(&first),
            found_in(&["=mta.t#7", "ref.u#8"]),
            found_in(&["mta.t#7", "ref.v#9"]),
            found_in(&["mta.t", "ref.u"]),
        ] {
            s.progress().claim(same.clone()).expect("the same tables");
            assert_eq!(s.progress().accept(&same).unwrap(), Accepted::Unchanged);
        }
        let again = found_in(&["=mta.t#7", "ref.u#88"]);
        let said = refusal(
            s.progress().claim(again.clone()),
            "RIVET_STATE_CURSOR_STREAM_MISMATCH",
        );
        for part in [
            "table `ref.u` was dropped and created again",
            "cursor `10`",
            "number 8 in the source's catalog then, 88 now",
            "rivet state accept",
            "rivet state reset",
            "REPLACES the rows in the warehouse",
        ] {
            assert!(said.contains(part), "{part}: {said}");
        }
        let accepted = s.progress().accept(&again).unwrap();
        assert!(
            matches!(&accepted, Accepted::Rebound { was, now, recreated: true, .. }
                if was.contains("ref.u (number 8 ") && now.contains("ref.u (number 88 ")),
            "{accepted:?}"
        );
        s.progress()
            .claim(again)
            .expect("accepted as the table it reads now");
        refusal(
            s.progress().claim(found_in(&first)),
            "RIVET_STATE_CURSOR_STREAM_MISMATCH",
        );
    }

    /// The first claim over progress written without numbers records them, and an interrupted keyset run is bound to them like a cursor.
    #[test]
    fn numbers_are_recorded_by_the_first_claim_and_bind_an_unfinished_run() {
        let s = store();
        s.cursors()
            .update_with_column(&found_in(&["mta.t"]), "10")
            .unwrap();
        s.progress()
            .claim(found_in(&["mta.t#7"]))
            .expect("adopted once");
        refusal(
            s.progress().claim(found_in(&["mta.t#8"])),
            "RIVET_STATE_CURSOR_STREAM_MISMATCH",
        );
        let s = store();
        let keyset = |number: &str| ProgressKey {
            mode: "keyset",
            resumable: true,
            continues_high_water: false,
            ..found_in(&[&format!("mta.t#{number}")])
        };
        s.cursors()
            .set_resume_run_id(&keyset("7"), "run_7")
            .unwrap();
        s.progress().claim(keyset("7")).expect("the same table");
        refusal(
            s.progress().claim(keyset("8")),
            "RIVET_STATE_CURSOR_STREAM_MISMATCH",
        );
        let before = bound(&s);
        let said = refusal(
            s.progress().accept(&keyset("8")),
            "RIVET_STATE_CURSOR_STREAM_MISMATCH",
        );
        for part in [
            "interrupted run run_7 read part of mta.t (number 7 ",
            "`rivet state reset -c <config> --export orders` abandons that run",
        ] {
            assert!(said.contains(part), "{part}: {said}");
        }
        assert_eq!(bound(&s), before);
    }

    /// A schema is marked as written only when it is the one the query names, whatever its letter case, and a part that is no plain name is quoted.
    #[test]
    fn a_table_is_recorded_with_who_picked_its_schema() {
        let written = |by| FoundTable::new("MTA", by, "t", None).written;
        assert_eq!(
            [None, Some("mta"), Some("ref")].map(written),
            [false, true, false]
        );
        let name = |schema, table| FoundTable::new(schema, None, table, None).name();
        assert_eq!(name("mta", "T_1$#"), "mta.T_1$#");
        assert_eq!(name("a.b", "c\"d"), "\"a.b\".\"c\"\"d\"");
        assert_ne!(name("a", "b.c"), name("a.b", "c"));
        assert_eq!(name("", "t"), "\"\".t");
    }

    /// Names that hold what the stored text is written with are told apart, and a list no reader knows is recorded again.
    #[test]
    fn a_table_is_compared_under_any_name() {
        let of = |schema: &str, table: &str, number: &str| {
            let found = [FoundTable::new(schema, None, table, Some(number.into()))];
            let incarnation = incarnation_of_tables(&found);
            reading(
                "orders",
                "",
                &population_of("q".into(), incarnation.as_deref()),
            )
        };
        for (was, now) in [
            ("=a", "=b"),
            ("a, s", "b, s"),
            ("a.s", "b.s"),
            ("a\",\"", "b\",\""),
            ("a ; collection created as x", "b ; collection created as x"),
        ] {
            let s = store();
            s.cursors()
                .update_with_column(&of(was, "t, u.v", "7"), "10")
                .unwrap();
            s.progress()
                .claim(of(was, "t, u.v", "7"))
                .expect("the same table");
            for other in [of(now, "t, u.v", "7"), of(was, "t, u.v", "8")] {
                refusal(
                    s.progress().claim(other),
                    "RIVET_STATE_CURSOR_STREAM_MISMATCH",
                );
            }
        }
        let s = store();
        let unread = population_of("q".into(), Some("tables a.t, b.u"));
        s.cursors()
            .update_with_column(&reading("orders", "", &unread), "10")
            .unwrap();
        s.progress()
            .claim(of("a", "t", "7"))
            .expect("recorded again");
        refusal(
            s.progress().claim(of("a", "t", "8")),
            "RIVET_STATE_CURSOR_STREAM_MISMATCH",
        );
    }

    /// Tables are compared one by one: a table only one of the two queries reads says nothing, the order they are read in says nothing, and only the schemas of the ones that moved are told.
    #[test]
    fn only_a_table_both_queries_read_can_have_moved() {
        let moved = |was: &str, now: &str| {
            let of = |spelled: &str| tables(&spelled.split(", ").collect::<Vec<_>>());
            schemas_moved(&of(was), &of(now)).map(|(was, now)| format!("{was} > {now}"))
        };
        for (was, now, want) in [
            ("mta.t", "mta.t", None),
            ("mta.t", "mta.t, ref.u", None),
            ("ref.u, mta.t", "mta.t", None),
            ("ref.u, mta.t", "mta.t, ref.u", None),
            ("mta.t", "mtb.u", None),
            ("mta.t", "mtb.t", Some("mta > mtb")),
            (
                "mta.t, ref.u, mta.v",
                "mtb.t, ref.u, mtb.v",
                Some("mta > mtb"),
            ),
            ("mta.t, x.u", "mtb.t, y.u", Some("mta, x > mtb, y")),
            ("db.mta.t", "mta.t", Some("db.mta > mta")),
            ("=mta.t", "=mtb.t", None),
            ("=mta.t", "mta.t", None),
            ("=mta.t", "mtb.t", Some("mta > mtb")),
            ("mta.t", "=mtb.t", Some("mta > mtb")),
            ("mta.t, =mta.t", "mta.t, =mtb.t", None),
            ("mta.t, =mta.t", "mtb.t, =mta.t", Some("mta > mtb")),
        ] {
            assert_eq!(moved(was, now).as_deref(), want, "{was} / {now}");
        }
        assert!(!one_incarnation("aa", "tables []"));
        assert!(one_incarnation("aa", "aa") && !one_incarnation("aa", "bb"));
        let s = store();
        s.cursors()
            .update_with_column(&found_in(&["mta.t"]), "10")
            .unwrap();
        s.progress()
            .claim(found_in(&["mta.t", "ref.u"]))
            .expect("a lookup added to the select list keeps the cursor");
    }

    /// The stream parts and the cursor the one `export_state` row holds.
    fn bound(s: &StateStore) -> Vec<String> {
        let parts =
            "stream || '|' || source_schema || '|' || population || '|' || last_cursor_value";
        column(s, &format!("SELECT {parts} FROM export_state"))
    }

    /// `state accept` keeps the cursor under the edited stream.
    #[test]
    fn an_accepted_edit_keeps_the_cursor_under_what_the_export_reads_now() {
        for (edited, now) in [
            (
                reading("orders", "", SPENT_0),
                format!("orders ({SPENT_0})"),
            ),
            (
                reading("orders", "sales", SPENT_1),
                "orders under search_path sales".to_string(),
            ),
            (reading("orders_b", "", SPENT_1), "orders_b".to_string()),
        ] {
            let s = store();
            let wrote = reading("orders", "", SPENT_1);
            s.cursors().update_with_column(&wrote, "10").unwrap();
            for cycle in 1..=2 {
                let said = refusal(
                    s.progress().claim(edited.clone()),
                    "RIVET_STATE_CURSOR_STREAM_MISMATCH",
                );
                let accept = format!(
                    "If the edit is meant and the export should go on from that progress, \
                     `rivet state accept -c <config> --export orders` keeps it and records it as \
                     belonging to `{now}` — rows of `{now}` below it are not delivered."
                );
                assert!(said.ends_with(&accept), "cycle {cycle}: {said}");
            }
            let other_export = ProgressKey {
                export_name: "customers".into(),
                ..edited.clone()
            };
            assert_eq!(
                s.progress().accept(&other_export).unwrap(),
                Accepted::NoProgress
            );
            refusal(
                s.progress().claim(edited.clone()),
                "RIVET_STATE_CURSOR_STREAM_MISMATCH",
            );

            let Accepted::Rebound {
                held,
                was,
                now: is,
                recreated: false,
            } = s.progress().accept(&edited).unwrap()
            else {
                panic!("the edit is accepted");
            };
            assert_eq!(held, "cursor `10`");
            assert!(was.starts_with("orders"), "{was}");
            assert_eq!(is, now);
            assert_eq!(
                bound(&s),
                [format!(
                    "{}|{}|{}|10",
                    edited.stream, edited.schema, edited.population
                )],
                "the row names what the export reads now and keeps its cursor"
            );
            for cycle in 1..=2 {
                let claim = s.progress().claim(edited.clone());
                let cursor = claim.expect("accepted").cursor().unwrap();
                assert_eq!(
                    cursor.last_cursor_value.as_deref(),
                    Some("10"),
                    "cycle {cycle}"
                );
                assert_eq!(cursor.cursor_column.as_deref(), Some("id"));
            }
            assert_eq!(s.progress().accept(&edited).unwrap(), Accepted::Unchanged);
            refusal(
                s.progress().claim(wrote),
                "RIVET_STATE_CURSOR_STREAM_MISMATCH",
            );
        }
    }

    /// `state accept` changes nothing where a run is not refused for its stream, and refuses a cursor written for another column.
    #[test]
    fn an_acceptance_rebinds_only_progress_a_run_is_refused_for() {
        let s = store();
        let wrote = reading("orders", "", SPENT_1);
        assert_eq!(
            s.progress().accept(&wrote).unwrap(),
            Accepted::NoProgress,
            "no row"
        );
        s.cursors().update_with_column(&wrote, "10").unwrap();
        let before = bound(&s);
        assert_eq!(s.progress().accept(&wrote).unwrap(), Accepted::Unchanged);

        let full = ProgressKey {
            continues_high_water: false,
            ..reading("orders", "", SPENT_0)
        };
        assert!(
            s.progress().claim(full.clone()).is_ok(),
            "a full pass seeks from no cursor"
        );
        assert_eq!(s.progress().accept(&full).unwrap(), Accepted::NoProgress);

        let other_column = ProgressKey {
            column: Some("updated_at".into()),
            ..reading("orders", "", SPENT_0)
        };
        for cycle in 1..=2 {
            let said = refusal(
                s.progress().accept(&other_column),
                "RIVET_STATE_CURSOR_OWNER_MISMATCH",
            );
            assert!(
                said.contains("was written for `id`"),
                "cycle {cycle}: {said}"
            );
        }
        assert_eq!(bound(&s), before, "nothing above changed the row");

        s.db.execute(
            "UPDATE export_state SET prefix = '', stream = NULL, source_schema = NULL, population = NULL",
            &[],
        )
        .unwrap();
        let edited = reading("orders", "", SPENT_0);
        assert_eq!(
            s.progress().accept(&edited).unwrap(),
            Accepted::Unchanged,
            "a row written before streams were recorded is adopted by the next run, not accepted"
        );
        assert_eq!(scopes(&s), ["pg/db"], "the accept claimed the legacy row");
    }

    /// An acceptance keeps an interrupted run's anchor as it keeps a cursor.
    #[test]
    fn an_accepted_edit_keeps_an_interrupted_runs_anchor() {
        let s = store();
        let keyset = |population: &str| ProgressKey {
            population: population.into(),
            continues_high_water: false,
            ..key("orders", "pg/db", "id", "orders")
        };
        s.cursors()
            .set_resume_run_id(&keyset(SPENT_1), "run_7")
            .unwrap();
        refusal(
            s.progress().claim(keyset(SPENT_0)),
            "RIVET_STATE_CURSOR_STREAM_MISMATCH",
        );
        let Accepted::Rebound { held, .. } = s.progress().accept(&keyset(SPENT_0)).unwrap() else {
            panic!("the edit is accepted");
        };
        assert_eq!(held, "interrupted run run_7");
        let claim = s.progress().claim(keyset(SPENT_0)).expect("accepted");
        assert_eq!(claim.resume_run_id().unwrap().as_deref(), Some("run_7"));
    }

    /// A name read through a one-schema search_path is that schema's table.
    #[test]
    fn a_search_path_resolves_the_unqualified_name_it_is_compared_by() {
        let s = store();
        s.cursors()
            .update_with_column(&reading("orders", "sales", "from ?"), "10")
            .unwrap();
        assert!(
            s.progress()
                .claim(reading("sales.orders", "", "from ?"))
                .is_ok()
        );
        assert!(
            s.progress()
                .claim(reading("sales.orders", "hr", "from ?"))
                .is_ok()
        );
        let said = refusal(
            s.progress().claim(reading("hr.orders", "", "from ?")),
            "RIVET_STATE_CURSOR_STREAM_MISMATCH",
        );
        assert!(said.contains("reading `sales.orders`"), "{said}");
        assert!(said.contains("reads `hr.orders`"), "{said}");
        let said = refusal(
            s.progress().claim(reading("orders", "", "from ?")),
            "RIVET_STATE_CURSOR_STREAM_MISMATCH",
        );
        assert!(
            said.contains("reading `orders under search_path sales`"),
            "{said}"
        );
        let said = refusal(
            s.progress().claim(reading("orders", "sales,hr", "from ?")),
            "RIVET_STATE_CURSOR_STREAM_MISMATCH",
        );
        assert!(
            said.contains("reads `orders under search_path sales,hr`"),
            "{said}"
        );
        assert_eq!(resolved("orders", "a,b"), "orders");
        assert_eq!(resolved("", "sales"), "");

        let s = store();
        s.cursors()
            .update_with_column(&reading("", "sales", "select 1"), "10")
            .unwrap();
        let said = refusal(
            s.progress().claim(reading("", "", "select 1")),
            "RIVET_STATE_CURSOR_STREAM_MISMATCH",
        );
        assert!(
            said.contains("reading `its query under search_path sales`"),
            "{said}"
        );
    }

    /// A row written before the schema and the rows were recorded (rivet <= 0.31, or one that recorded the stream only) is adopted once and compared from then on.
    #[test]
    fn a_row_written_before_the_query_was_recorded_is_adopted_then_compared() {
        for stream in [None, Some("orders")] {
            let s = store();
            s.db.execute(
                "INSERT INTO export_state (export_name, prefix, last_cursor_value, cursor_column, stream) \
                 VALUES ('orders', 'pg/db', '10', 'id', ?1)",
                &[stream.into()],
            )
            .unwrap();
            let claim = s
                .progress()
                .claim(reading("orders", "sales", SPENT_1))
                .unwrap();
            assert_eq!(
                claim.cursor().unwrap().last_cursor_value.as_deref(),
                Some("10"),
                "{stream:?}: the legacy row continues"
            );
            assert_eq!(
                column(
                    &s,
                    "SELECT stream || '|' || source_schema || '|' || population FROM export_state"
                ),
                [format!("orders|sales|{SPENT_1}")],
                "{stream:?}"
            );
            assert!(
                s.progress()
                    .claim(reading("orders", "sales", SPENT_1))
                    .is_ok()
            );
            refusal(
                s.progress().claim(reading("orders", "sales", SPENT_0)),
                "RIVET_STATE_CURSOR_STREAM_MISMATCH",
            );
            refusal(
                s.progress().claim(reading("orders", "", SPENT_1)),
                "RIVET_STATE_CURSOR_STREAM_MISMATCH",
            );
        }
        let s = store();
        s.cursors().update_legacy("orders", "10").unwrap();
        s.progress()
            .claim(ProgressKey {
                continues_high_water: true,
                ..ProgressKey::chunked("orders", "pg/db")
            })
            .unwrap();
        assert_eq!(
            column(
                &s,
                "SELECT COALESCE(stream, 'NULL') || '|' || source_schema || '|' || \
                 COALESCE(population, 'NULL') FROM export_state"
            ),
            ["NULL||NULL"],
            "a key that names no stream and no rows records neither"
        );
    }

    /// A cursor stored under the unmasked scope continues under the masked one, and the password leaves the table.
    #[test]
    fn a_cursor_stored_with_its_password_unmasked_is_adopted_by_the_masked_scope() {
        let s = store();
        put(&s, "orders", UNMASKED, "100", "id", "").unwrap();
        anchor(&s, "orders", UNMASKED, "r1", "").unwrap();
        put(&s, "orders", "postgres://other:5432/d", "7", "id", "").unwrap();
        put(&s, "users", UNMASKED, "55", "id", "").unwrap();
        assert_eq!(
            s.cursors()
                .get("orders", MASKED)
                .unwrap()
                .last_cursor_value
                .as_deref(),
            Some("100")
        );
        assert_eq!(
            s.cursors()
                .get_resume_run_id("orders", MASKED)
                .unwrap()
                .as_deref(),
            Some("r1")
        );
        assert_eq!(
            scopes(&s),
            [MASKED, UNMASKED, "postgres://other:5432/d"],
            "this export's row moved; another source and another export are untouched"
        );
        assert_eq!(
            s.cursors()
                .get("orders", "postgres://other:5432/d")
                .unwrap()
                .last_cursor_value
                .as_deref(),
            Some("7")
        );
    }

    /// Each reader and the writer adopt on their own: none relies on another having run first.
    #[test]
    fn the_resume_run_id_reader_and_the_writer_adopt_an_unmasked_scope_too() {
        let s = store();
        anchor(&s, "orders", UNMASKED, "r1", "").unwrap();
        assert_eq!(
            s.cursors()
                .get_resume_run_id("orders", MASKED)
                .unwrap()
                .as_deref(),
            Some("r1")
        );
        assert_eq!(scopes(&s), [MASKED]);

        let s = store();
        put(&s, "orders", UNMASKED, "100", "id", "").unwrap();
        anchor(&s, "orders", MASKED, "r2", "").unwrap();
        assert_eq!(scopes(&s), [MASKED]);
        assert_eq!(
            s.cursors()
                .get("orders", MASKED)
                .unwrap()
                .last_cursor_value
                .as_deref(),
            Some("100"),
            "the write continued the stored cursor instead of starting a second row"
        );
    }

    /// After a password rotation two unmasked rows exist.
    #[test]
    fn the_newest_unmasked_row_is_adopted_and_the_masked_row_outranks_it() {
        let rotated = "postgres://host=h user=u password=rotated dbname=d";
        let stage = |s: &StateStore, scope: &str, value: &str, at: &str| {
            s.db.execute(
                "INSERT INTO export_state (export_name, prefix, last_cursor_value, last_run_at) \
                 VALUES ('orders', ?1, ?2, ?3)",
                &[scope.into(), value.into(), at.into()],
            )
            .unwrap();
        };
        let s = store();
        stage(&s, UNMASKED, "100", "2026-09-01T00:00:00+00:00");
        stage(&s, rotated, "200", "2026-10-01T00:00:00+00:00");
        assert_eq!(
            s.cursors()
                .get("orders", MASKED)
                .unwrap()
                .last_cursor_value
                .as_deref(),
            Some("200")
        );
        assert_eq!(scopes(&s), [MASKED], "the older copy is deleted");

        let s = store();
        stage(&s, MASKED, "300", "2026-08-01T00:00:00+00:00");
        stage(&s, UNMASKED, "100", "2026-09-01T00:00:00+00:00");
        assert_eq!(
            s.cursors()
                .get("orders", MASKED)
                .unwrap()
                .last_cursor_value
                .as_deref(),
            Some("300")
        );
        assert_eq!(scopes(&s), [MASKED]);
    }

    #[test]
    fn a_resume_run_id_is_listed_with_its_source_until_every_scope_is_cleared() {
        let s = store();
        let held = |export: &str| s.progress().sources_with_a_resume_run_id(export).unwrap();
        assert!(held("orders").is_empty());
        anchor(&s, "orders", "pg/out", "r1", "").unwrap();
        assert_eq!(held("orders"), [Some("pg/out".to_string())]);
        assert!(held("other").is_empty());
        s.cursors()
            .clear_resume_run_id_every_scope("orders")
            .unwrap();
        assert!(held("orders").is_empty());
    }

    #[test]
    fn get_unknown_returns_empty_state() {
        let s = store();
        let state = s.cursors().get("nonexistent", "").unwrap();
        assert!(state.last_cursor_value.is_none());
    }

    #[test]
    fn update_then_get_returns_stored_cursor() {
        let s = store();
        s.cursors().update_legacy("orders", "2024-06-01").unwrap();
        assert_eq!(
            s.cursors()
                .get("orders", "")
                .unwrap()
                .last_cursor_value
                .as_deref(),
            Some("2024-06-01")
        );
    }

    #[test]
    fn update_overwrites_previous_cursor() {
        let s = store();
        s.cursors().update_legacy("orders", "100").unwrap();
        s.cursors().update_legacy("orders", "200").unwrap();
        assert_eq!(
            s.cursors()
                .get("orders", "")
                .unwrap()
                .last_cursor_value
                .as_deref(),
            Some("200")
        );
    }

    #[test]
    fn reset_clears_cursor_state() {
        let s = store();
        s.cursors().update_legacy("orders", "100").unwrap();
        s.cursors().reset("orders", "pg/db").unwrap();
        assert!(
            s.cursors()
                .get("orders", "")
                .unwrap()
                .last_cursor_value
                .is_none()
        );
    }

    #[test]
    fn clear_cursor_value_nulls_the_cursor_but_keeps_the_resume_run_id() {
        let s = store();
        s.cursors().update_legacy("orders", "9000000").unwrap();
        anchor(&s, "orders", "", "run_2", "").unwrap();
        s.cursors().clear_cursor_value("orders", "").unwrap();
        assert!(
            s.cursors()
                .get("orders", "")
                .unwrap()
                .last_cursor_value
                .is_none(),
            "cursor must be nulled"
        );
        assert_eq!(
            s.cursors()
                .get_resume_run_id("orders", "")
                .unwrap()
                .as_deref(),
            Some("run_2"),
            "resume_run_id must survive"
        );
    }

    /// A CDC stream's recorded table set is not a cursor: `state show` lists what it listed before.
    #[test]
    fn list_all_leaves_out_a_cdc_capture_record() {
        let s = store();
        s.cursors()
            .update_with_column(&key("orders", "pg/a", "id", "orders"), "7")
            .unwrap();
        let cdc = ProgressKey::cdc("stream", "pg/a", &["t".to_string()]);
        s.baselines().record_captured_tables(&cdc, "b/out").unwrap();
        let listed: Vec<String> = s
            .cursors()
            .list_all()
            .unwrap()
            .into_iter()
            .map(|c| c.export_name)
            .collect();
        assert_eq!(listed, ["orders"]);
    }

    #[test]
    fn list_all_on_empty_store_returns_empty() {
        assert!(store().cursors().list_all().unwrap().is_empty());
    }

    #[test]
    fn list_all_returns_entries_sorted_by_name() {
        let s = store();
        s.cursors().update_legacy("gamma", "3").unwrap();
        s.cursors().update_legacy("alpha", "1").unwrap();
        s.cursors().update_legacy("beta", "2").unwrap();
        let all = s.cursors().list_all().unwrap();
        assert_eq!(all[0].export_name, "alpha");
        assert_eq!(all[2].export_name, "gamma");
    }

    /// Duplicate cursor values across runs are common when the cursor column is a low-precision timestamp with ties.
    #[test]
    fn duplicate_cursor_values_are_stored_as_written() {
        let s = store();
        s.cursors()
            .update_legacy("orders", "2024-06-01T00:00:00Z")
            .unwrap();
        s.cursors()
            .update_legacy("orders", "2024-06-01T00:00:00Z")
            .unwrap();
        assert_eq!(
            s.cursors()
                .get("orders", "")
                .unwrap()
                .last_cursor_value
                .as_deref(),
            Some("2024-06-01T00:00:00Z")
        );
    }

    /// Microsecond/nanosecond precision must not be rounded or truncated on round-trip.
    #[test]
    fn high_precision_timestamp_is_preserved_byte_for_byte() {
        let s = store();
        let ts = "2024-06-01T12:34:56.123456789+02:00";
        s.cursors().update_legacy("events", ts).unwrap();
        assert_eq!(
            s.cursors()
                .get("events", "")
                .unwrap()
                .last_cursor_value
                .as_deref(),
            Some(ts)
        );
    }

    /// Cursor values can be arbitrary UTF-8: UUID v7, version tokens, Cyrillic names, multiline strings, the empty string.
    #[test]
    fn unicode_and_binary_like_cursor_values_round_trip() {
        let s = store();
        let values = [
            "2024-06-01",
            "018f1c0b-7a34-7b54-8e16-1c5a9b3f1c2d",
            "ελληνικά 🚀 cursor",
            "v\n\t with whitespace",
            "",
        ];
        for v in values {
            s.cursors().update_legacy("t", v).unwrap();
            assert_eq!(
                s.cursors()
                    .get("t", "")
                    .unwrap()
                    .last_cursor_value
                    .as_deref(),
                Some(v),
                "cursor value {v:?} must round-trip exactly"
            );
        }
    }

    /// Resume-from-zero tooling depends on `reset` producing a state indistinguishable from "never ran".
    #[test]
    fn reset_clears_cursor_state_completely() {
        let s = store();
        s.cursors().update_legacy("orders", "2024-06-01").unwrap();
        s.cursors().reset("orders", "pg/db").unwrap();
        let after = s.cursors().get("orders", "").unwrap();
        assert!(after.last_cursor_value.is_none());
        assert!(
            after.last_run_at.is_none(),
            "reset must clear last_run_at as well"
        );
    }

    /// #22 (0.9.x audit): `reset` left `export_progression` behind, so `rivet state progression` reported a stale committed boundary after `state show` was already empty.
    #[test]
    fn reset_clears_committed_progression() {
        let s = store();
        s.cursors().update_legacy("orders", "100").unwrap();
        s.progression()
            .record_committed_incremental("orders", "pg/db", "100", "run-1")
            .unwrap();
        s.progression()
            .record_committed_incremental("users", "", "9", "run-u")
            .unwrap();

        s.cursors().reset("orders", "pg/db").unwrap();

        let p = s.progression().get_progression("orders", "pg/db").unwrap();
        assert!(
            p.committed.is_none() && p.verified.is_none(),
            "reset must clear the export's committed/verified boundary"
        );
        assert!(
            s.progression()
                .get_progression("users", "pg/db")
                .unwrap()
                .committed
                .is_some(),
            "reset must not touch another export's progression"
        );
    }

    fn metric(s: &StateStore, mode: &str, key: Option<&str>, max: &str) {
        metric_with_descriptor(s, mode, key, max, None);
    }

    fn metric_with_descriptor(
        s: &StateStore,
        mode: &str,
        key: Option<&str>,
        max: &str,
        descriptor: Option<&str>,
    ) {
        s.db.execute(
            "INSERT INTO export_metrics \
             (export_name, run_at, duration_ms, total_rows, status, mode, chunk_key, cursor_max, \
              key_descriptor_json) \
             VALUES ('orders', '2026-09-11T00:00:00Z', 1, 1, 'success', ?1, ?2, ?3, ?4)",
            &[
                mode.into(),
                key.map(str::to_string).into(),
                max.into(),
                descriptor.map(str::to_string).into(),
            ],
        )
        .unwrap();
    }

    #[test]
    fn get_owned_accepts_the_identity_that_wrote_the_cursor() {
        let s = store();
        put(&s, "orders", "", "100", "id", "").unwrap();
        let c = s.cursors().get_owned("orders", "", "id").unwrap();
        assert_eq!(c.last_cursor_value.as_deref(), Some("100"));
        assert_eq!(c.cursor_column.as_deref(), Some("id"));
    }

    #[test]
    fn get_owned_refuses_a_cursor_written_for_another_column() {
        let s = store();
        put(&s, "orders", "", "3711169", "idvisit", "").unwrap();
        let e = s
            .cursors()
            .get_owned("orders", "", "visit_last_action_time")
            .unwrap_err();
        assert_eq!(
            crate::error::classify_exit(&e),
            5,
            "a protective refusal exits 5"
        );
        assert_eq!(
            crate::error::error_code(&e),
            Some("RIVET_STATE_CURSOR_OWNER_MISMATCH")
        );
        let msg = format!("{e:#}");
        assert!(
            msg.contains("idvisit")
                && msg.contains("visit_last_action_time")
                && msg.contains("`rivet state reset -c <config> --export orders`"),
            "{msg}"
        );
        assert!(
            crate::error::codes::STATE_CURSOR_OWNER_MISMATCH
                .action
                .starts_with("`rivet state reset -c <config> --export <name>`"),
        );
    }

    #[test]
    fn update_keeps_the_recorded_column() {
        let s = store();
        put(&s, "orders", "", "1", "id", "").unwrap();
        s.cursors().update_legacy("orders", "2").unwrap();
        assert_eq!(
            s.cursors()
                .get("orders", "")
                .unwrap()
                .cursor_column
                .as_deref(),
            Some("id")
        );
    }

    #[test]
    fn get_owned_without_a_cursor_value_never_refuses() {
        let s = store();
        anchor(&s, "orders", "", "r1", "").unwrap();
        assert!(s.cursors().get_owned("orders", "", "anything").is_ok());
    }

    #[test]
    fn legacy_row_is_owned_by_the_keyset_run_that_wrote_it() {
        let s = store();
        s.cursors().update_legacy("orders", "3711169").unwrap();
        metric(&s, "keyset", Some("idvisit"), "3711169");
        assert!(s.cursors().get_owned("orders", "", "idvisit").is_ok());
        assert!(
            s.cursors()
                .get_owned("orders", "", "visit_last_action_time")
                .is_err()
        );
    }

    /// A 0.25.0 incremental run left no `cursor_column`.
    #[test]
    fn legacy_row_is_owned_by_the_incremental_run_that_wrote_it() {
        let s = store();
        s.cursors().update_legacy("orders", "3711169").unwrap();
        metric_with_descriptor(
            &s,
            "incremental",
            None,
            "3711169",
            Some(r#"{"strategy":"incremental","key":"idvisit","db_type":"int(10) unsigned"}"#),
        );
        assert!(s.cursors().get_owned("orders", "", "idvisit").is_ok());
        let err = s
            .cursors()
            .get_owned("orders", "", "visit_last_action_time")
            .unwrap_err()
            .to_string();
        assert!(err.contains("written for `idvisit`"), "{err}");
        assert!(err.contains("state reset"), "{err}");
        assert!(
            s.cursors()
                .get_owned("orders", "", "coalesce(idvisit,updated_at)")
                .is_ok()
        );
        assert!(
            s.cursors()
                .get_owned("orders", "", "coalesce(updated_at,idvisit)")
                .is_err()
        );
        let t = store();
        t.cursors().update_legacy("orders", "500").unwrap();
        metric_with_descriptor(
            &t,
            "incremental",
            None,
            "499",
            Some(r#"{"strategy":"incremental","key":"id"}"#),
        );
        assert!(t.cursors().get_owned("orders", "", "other").is_ok());
    }

    #[test]
    fn a_recorded_identity_is_matched_exactly_and_a_legacy_one_by_its_leading_column() {
        assert!(identity_matches("id", "id", false));
        assert!(!identity_matches("id", "coalesce(id,updated_at)", false));
        assert!(identity_matches("id", "coalesce(id,updated_at)", true));
        assert!(!identity_matches("id", "coalesce(idx,updated_at)", true));
        assert!(!identity_matches("id", "coalesce(updated_at,id)", true));
        assert_eq!(
            descriptor_cursor_column(r#"{"strategy":"incremental","key":"ts"}"#).as_deref(),
            Some("ts")
        );
        assert_eq!(
            descriptor_cursor_column(r#"{"strategy":"chunked","key":"id"}"#),
            None
        );
        assert_eq!(descriptor_cursor_column("not json"), None);
    }

    #[test]
    fn legacy_row_without_a_matching_keyset_run_is_not_refused() {
        let s = store();
        s.cursors()
            .update_legacy("orders", "2026-09-11 10:00:00")
            .unwrap();
        metric(&s, "keyset", Some("idvisit"), "3711169");
        assert!(s.cursors().get_owned("orders", "", "updated_at").is_ok());

        let t = store();
        t.cursors().update_legacy("orders", "500").unwrap();
        metric(&t, "incremental", None, "500");
        assert!(t.cursors().get_owned("orders", "", "anything").is_ok());
    }

    const DESTINATION: &str = "RIVET_STATE_CURSOR_DESTINATION_MISMATCH";

    /// A key whose cursor a clean run continues, delivering to `destination` as `format`.
    fn landing(destination: &str, format: &str) -> ProgressKey {
        ProgressKey {
            landing: Landing {
                destination: destination.into(),
                format: format.into(),
            },
            ..key("orders", "pg/db", "id", "orders")
        }
    }

    /// A cursor stored by a run before 0.32 names the local path relative to the working directory.
    #[test]
    fn a_cursor_stored_under_the_relative_local_spelling_continues_under_its_anchored_form() {
        let s = store();
        let legacy = landing("file://./out/orders/", "parquet");
        s.cursors().update_with_column(&legacy, "40").unwrap();
        assert!(
            s.progress()
                .claim(landing("file:///etc/rivet/out/orders", "parquet"))
                .is_ok(),
            "the anchored spelling of the same directory continues"
        );
        refusal(
            s.progress()
                .claim(landing("file:///etc/rivet/out/items", "parquet")),
            DESTINATION,
        );
    }

    #[test]
    fn a_cursor_is_refused_for_another_destination_or_format_until_restored_or_reset() {
        let s = store();
        let home = landing("s3://b/orders/", "parquet");
        s.cursors().update_with_column(&home, "40").unwrap();
        let edits = [
            (
                landing("s3://b/moved/", "parquet"),
                "s3://b/moved/ as parquet",
            ),
            (landing("s3://b/orders/", "csv"), "s3://b/orders/ as csv"),
        ];
        for (edited, now) in &edits {
            for cycle in 1..=2 {
                let said = refusal(s.progress().claim(edited.clone()), DESTINATION);
                for want in [
                    "its stored progress (cursor `40`) was written delivering to `s3://b/orders/ as parquet`",
                    &format!("now delivers to `{now}`"),
                    "restore the destination and format the export had to continue",
                    &format!(
                        "`rivet state reset -c <config> --export orders` starts over with a \
                         full pass delivered to `{now}`"
                    ),
                    "The parts already at `s3://b/orders/` are not moved or removed",
                ] {
                    assert!(said.contains(want), "cycle {cycle}: {want} in {said}");
                }
            }
        }
        assert!(s.progress().claim(home.clone()).is_ok(), "restored");
        let full = ProgressKey {
            continues_high_water: false,
            ..edits[0].0.clone()
        };
        assert!(
            s.progress().claim(full).is_ok(),
            "a run that seeks from no cursor"
        );
        s.cursors().reset("orders", "pg/db").unwrap();
        let claim = s.progress().claim(edits[0].0.clone()).expect("reset");
        assert_eq!(claim.cursor().unwrap().last_cursor_value, None);
    }

    #[test]
    fn a_cursor_stored_before_landings_were_recorded_is_adopted_once_then_guarded() {
        let s = store();
        put(&s, "orders", "pg/db", "40", "id", "orders").unwrap();
        let stored = || column(&s, "SELECT destination FROM export_state");
        assert_eq!(
            stored(),
            ["NULL"],
            "a key that names no landing stores none"
        );
        assert!(
            s.progress()
                .claim(key("orders", "pg/db", "id", "orders"))
                .is_ok()
        );
        assert_eq!(stored(), ["NULL"], "and adopts none");
        let home = landing("file:///out", "parquet");
        assert!(s.progress().claim(home.clone()).is_ok(), "adopted");
        assert_eq!(stored(), [home.landing.to_stored()]);
        refusal(
            s.progress().claim(landing("file:///moved", "parquet")),
            DESTINATION,
        );
        assert_eq!(
            stored(),
            [home.landing.to_stored()],
            "a refusal records nothing"
        );
        s.exec_for_test("UPDATE export_state SET destination = 'b/out'");
        let moved = landing("file:///moved", "csv");
        assert!(
            s.progress().claim(moved.clone()).is_ok(),
            "a CDC capture record is no landing"
        );
        assert_eq!(stored(), [moved.landing.to_stored()]);
    }

    #[test]
    fn a_cursor_write_records_its_landing_and_a_cleared_cursor_holds_none() {
        let s = store();
        let home = landing("file:///out", "parquet");
        s.cursors().update_with_column(&home, "40").unwrap();
        let stored = || column(&s, "SELECT destination FROM export_state");
        assert_eq!(
            stored(),
            [r#"{"destination":"file:///out","format":"parquet"}"#]
        );
        s.cursors()
            .update_with_column(&landing("file:///moved", "csv"), "41")
            .unwrap();
        assert_eq!(
            stored(),
            [r#"{"destination":"file:///moved","format":"csv"}"#]
        );
        s.cursors().clear_cursor_value("orders", "pg/db").unwrap();
        assert_eq!(stored(), ["NULL"]);
        assert_eq!(
            s.cursors().list_all().unwrap().len(),
            1,
            "the row is still listed"
        );
    }

    #[test]
    fn a_dated_destination_is_one_place_and_a_resolved_one_fills_it() {
        let dated = "s3://b/{date}/{export}/";
        let at = |destination: &str, format: &str| landing(destination, format).landing;
        let (home, day) = (at(dated, "parquet"), "s3://b/2026-10-08/orders/");
        let another = |was: &Landing, now: &Landing| was.another_than(now, "orders");
        assert!(!another(&home, &home));
        assert!(!another(&at(day, "parquet"), &home));
        assert!(another(&home, &at(day, "parquet")), "one day is not all");
        assert!(another(&home, &at(dated, "csv")));
        assert!(another(&home, &at("s3://b/fixed/orders/", "parquet")));
        assert!(!another(&home, &at("", "")), "a key that names none");
        assert!(!another(&at("", ""), &home), "a row that names none");
        assert_eq!(Landing::stored(&home.to_stored()), Some(home));
        assert_eq!(Landing::stored("b/out"), None);
    }

    /// Log `file_name` as a part of `run_id` written as `format`.
    fn part(s: &StateStore, run_id: &str, file_name: &str, format: &str) {
        s.parts()
            .record_file(crate::state::FilePart {
                run_id,
                export_name: "orders",
                file_name,
                rows: 5,
                bytes: 50,
                format,
                compression: None,
                cursor_high: None,
                content_fingerprint: "",
                content_md5: "",
            })
            .unwrap();
    }

    #[test]
    fn an_unfinished_run_is_refused_for_another_format_than_its_parts_until_it_is_abandoned() {
        let writes = |mode: &'static str, format: &str| ProgressKey {
            mode,
            continues_high_water: false,
            ..landing("file:///out", format)
        };
        let s = store();
        s.chunk_runs()
            .open_chunk_run(&writes("chunked", "parquet"), "run_c", "h", 3, &[(1, 5)])
            .unwrap();
        assert!(
            s.progress().claim(writes("chunked", "csv")).is_ok(),
            "a run that wrote no part mixes none"
        );
        part(&s, "run_c", "orders_chunk0.parquet", "parquet");
        part(&s, "run_other", "orders_chunk0.csv", "csv");
        for cycle in 1..=2 {
            let said = refusal(s.progress().claim(writes("chunked", "csv")), OWNER);
            for want in [
                "run run_c of mode `chunked` is unfinished and wrote its parts as `parquet`",
                "this export now writes `csv`",
                "restore `format: parquet` and run once to finish run run_c",
                "`rivet state reset-chunks -c <config> --export orders` abandons it and the \
                 next run starts with a full pass as `csv`",
            ] {
                assert!(said.contains(want), "cycle {cycle}: {want} in {said}");
            }
        }
        assert!(
            s.progress().claim(writes("chunked", "parquet")).is_ok(),
            "restored"
        );
        assert!(
            s.progress()
                .claim(ProgressKey::chunked("orders", "pg/db"))
                .is_ok(),
            "a key that names no format"
        );
        s.cursors().reset("orders", "pg/db").unwrap();
        refusal(s.progress().claim(writes("chunked", "csv")), OWNER);
        s.chunk_runs()
            .reset_chunk_checkpoint("orders", "pg/db")
            .unwrap();
        assert!(
            s.progress().claim(writes("chunked", "csv")).is_ok(),
            "abandoned"
        );

        let k = store();
        k.cursors()
            .set_resume_run_id(&writes("keyset", "parquet"), "run_k")
            .unwrap();
        part(&k, "run_k", "orders_pk_w0_0.parquet", "parquet");
        let said = refusal(k.progress().claim(writes("keyset", "csv")), OWNER);
        assert!(
            said.contains("`rivet state reset -c <config> --export orders` abandons it"),
            "{said}"
        );
    }

    /// The warnings logged for `export` about stored progress that predates stream or query tracking.
    fn predates(export: &str) -> Vec<String> {
        rivet_core::facade::test_stub::warn_log::captured_warnings_mentioning(&format!(
            "export '{export}': its stored progress"
        ))
        .into_iter()
        .filter(|l| l.contains("predates"))
        .collect()
    }

    /// The claimed key of `export`, reading `orders` through `SPENT_1`.
    fn tracked(export: &str) -> ProgressKey {
        ProgressKey {
            export_name: export.into(),
            ..reading("orders", "", SPENT_1)
        }
    }

    /// A claim warns once for progress written before its stream or its query was recorded, and never for progress that records both.
    #[test]
    fn a_claim_warns_once_for_progress_that_predates_tracking_and_never_for_tracked_progress() {
        rivet_core::facade::test_stub::warn_log::install_warn_capture();
        let s = store();
        for (export, untracked, said) in [
            ("warn_tracked", None, None),
            (
                "warn_stream",
                Some("stream"),
                Some("predates stream tracking"),
            ),
            (
                "warn_query",
                Some("population"),
                Some("predates query tracking"),
            ),
        ] {
            s.cursors()
                .update_with_column(&tracked(export), "10")
                .unwrap();
            if let Some(column) = untracked {
                s.db.execute(
                    &format!("UPDATE export_state SET {column} = NULL WHERE export_name = ?1"),
                    &[export.into()],
                )
                .unwrap();
            }
            for claim in 1..=2 {
                s.progress().claim(tracked(export)).unwrap();
                let lines = predates(export);
                match said {
                    None => assert!(lines.is_empty(), "{export} claim {claim}: {lines:?}"),
                    Some(want) => assert!(
                        lines.len() == 1 && lines[0].contains(want),
                        "{export} claim {claim}: {want} once in {lines:?}"
                    ),
                }
            }
        }
    }
}
