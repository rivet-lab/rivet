//! Which table each name of a CDC stream stood for on its last run, by the catalog's own number (#1356).

use std::collections::BTreeMap;

use crate::answer::{No, Why};
use crate::config::capability::EngineCapabilities as _;
use crate::config::{Config, ExportConfig};
use crate::error::Result;
use crate::pipeline::{cdc_added, cdc_release};
use crate::source::Source;
use crate::source::catalog::{ColumnMark, Replaced};
use crate::source::engine_interface::{Engines, ReplacedTable};
use crate::sql::{NamePart, Sighting, TableName};
use crate::state::{ProgressKey, StateStore};

/// What the catalog told of each captured table, by its name in `tables:`.
pub(super) type Told = BTreeMap<String, Sighting>;

/// What the catalog tells of the captured tables of one stream now, and where it is recorded.
pub(super) struct CapturedNumbers {
    key: ProgressKey,
    destination: String,
    /// Whether the server holds the position of this stream, so no checkpoint file records its capture.
    pinned: bool,
    now: BTreeMap<String, Sighting>,
    /// Whether the state holds the capture of this stream.
    held: bool,
    /// What the last run recorded.
    was: BTreeMap<String, Sighting>,
    /// What stays recorded until the run succeeds: of a table whose baseline it does not take, what was told to the last one.
    until_done: BTreeMap<String, Sighting>,
    /// The first name that stood for another table on the last run.
    moved: Option<Moved>,
    /// The marks of the columns of each table whose baseline this run takes.
    marks: Vec<(String, Vec<ColumnMark>)>,
}

/// A captured name that does not stand for the table the last run read, as far as the source tells.
#[derive(Debug, PartialEq)]
struct Moved {
    table: String,
    was: String,
    now: String,
    /// Whether the log tells nothing of it, so the table may only have been altered.
    unlogged: bool,
}

/// The first of the tables `was` recorded that `now` finds replaced, among those whose baseline this run does not take again; one whose log tells the change is left to the stream that reads it.
fn moved(
    source: &mut dyn Source,
    was: &BTreeMap<String, Sighting>,
    now: &[(String, Vec<NamePart>, Sighting)],
    export: &str,
    taken_again: impl Fn(&str) -> bool,
) -> Result<Option<Moved>> {
    for (table, name, now) in now.iter().filter(|(table, ..)| !taken_again(table)) {
        let Some(was) = was.get(table).filter(|was| was.number != now.number) else {
            continue;
        };
        let unlogged = match source.catalog().same_table(name, was, now)?.settle(|no| no) {
            Ok(_) | Err(No::Cause(Replaced::Logged)) => continue,
            Err(No::Cause(Replaced::Renumbered)) => false,
            Err(No::NotKnown(Why::NotLogged)) => true,
            Err(No::NotKnown(why)) => {
                let why = match why {
                    Why::LogUnread(why) => format!(" ({why})"),
                    Why::CopyUntold => {
                        " (a table named like the copy of a schema-change tool took its name, and \
                         the log read does not show the tool)"
                            .to_string()
                    }
                    Why::NotLogged | Why::NotSaid | Why::NotListed(_) => String::new(),
                };
                log::warn!(
                    "cdc: export '{export}': the captured table `{table}` was altered or created \
                     again since the last run, and the server does not tell which{why}. The \
                     stream goes on. If it was created again with the log turned off, the rows of \
                     the old table stay in the destination: {}",
                    crate::source::cdc::checkpoint_identity::RECOVER
                );
                continue;
            }
        };
        return Ok(Some(Moved {
            table: table.clone(),
            was: was.number.clone(),
            now: now.number.clone(),
            unlogged,
        }));
    }
    Ok(None)
}

/// How many tables one question to the catalog names.
const TABLES_ASKED: usize = 24;

/// What the catalog tells of the table each name of `captured` stands for now, with the name it is asked by; nothing of a name that finds none.
fn seen_now(
    source: &mut dyn Source,
    captured: &[String],
) -> Result<Vec<(String, Vec<NamePart>, Sighting)>> {
    let relations = source.catalog().captured_relations(captured)?;
    let named: Vec<(&String, Vec<NamePart>)> = captured
        .iter()
        .zip(relations)
        .filter_map(|(table, name)| Some((table, name?)))
        .collect();
    let names: Vec<Vec<NamePart>> = named.iter().map(|(_, name)| name.clone()).collect();
    let mut found = Vec::new();
    for asked in names.chunks(TABLES_ASKED) {
        found.extend(source.catalog().schemas_of(asked)?);
    }
    let seen = named
        .into_iter()
        .zip(found)
        .filter_map(|((table, name), found)| {
            let found = found?;
            let (number, log) = (found.number?, found.log);
            Some((table.clone(), name, Sighting { number, log }))
        });
    Ok(seen.collect())
}

impl CapturedNumbers {
    /// What the catalog tells of the tables `export` captures, beside what the last run recorded, asked over `meta`, or over a connection of its own when a run recorded some, with the column marks of the tables whose baseline is `pending`.
    pub(super) fn read(
        engines: Engines,
        config: &Config,
        export: &ExportConfig,
        state: &StateStore,
        meta: Option<&mut (dyn Source + 'static)>,
        pending: &[&str],
    ) -> Result<Self> {
        let mut read = Self::unasked(config, export);
        let was = state
            .baselines()
            .captured_numbers(&read.key, &read.destination)?;
        read.held = was.is_some();
        let was = was.unwrap_or_default();
        let mut own = match (&meta, was.is_empty()) {
            (None, false) => Some(engines.create_source(&config.source)?),
            _ => None,
        };
        let Some(source) = meta.or(own.as_deref_mut()) else {
            return Ok(read);
        };
        let now = seen_now(source, &crate::config::cdc_captured_tables(export))?;
        for table in pending {
            let of_table = source.catalog().column_marks(TableName::written(table))?;
            read.marks.push(((*table).to_string(), of_table));
        }
        let taken_again = |table: &str| pending.contains(&table);
        read.moved = moved(source, &was, &now, &export.name, taken_again)?;
        read.now = now
            .into_iter()
            .map(|(table, _, seen)| (table, seen))
            .collect();
        read.until_done = read.now.clone();
        let kept = was.iter().filter(|(table, _)| !taken_again(table));
        (read.until_done).extend(kept.map(|(table, seen)| (table.clone(), seen.clone())));
        read.was = was;
        Ok(read)
    }

    /// The stream of `export` before its source is asked.
    fn unasked(config: &Config, export: &ExportConfig) -> Self {
        let tables = crate::config::cdc_captured_tables(export);
        Self {
            key: ProgressKey::cdc(&export.name, &config.source.state_key(), &tables),
            destination: export.destination.state_key(),
            pinned: config.source.source_type.pins_log_for_reader(),
            now: BTreeMap::new(),
            held: false,
            was: BTreeMap::new(),
            until_done: BTreeMap::new(),
            moved: None,
            marks: Vec::new(),
        }
    }

    /// What a run about to read its stream holds beyond what is recorded.
    pub(super) fn told_at_start(&self) -> Told {
        match self.until_done == self.was {
            true => Told::new(),
            false => self.until_done.clone(),
        }
    }

    /// Record what a run about to read its stream holds, when its capture is recorded.
    pub(super) fn record_at_start(&self, state: &StateStore) -> Result<()> {
        match self.held {
            true => self.record(state, &self.told_at_start()),
            false => Ok(()),
        }
    }

    /// Record `seen` of a stream whose capture is recorded.
    fn record(&self, state: &StateStore, seen: &BTreeMap<String, Sighting>) -> Result<()> {
        if seen.is_empty() {
            return Ok(());
        }
        state
            .baselines()
            .record_captured_numbers(&self.key, &self.destination, seen)
    }

    /// Record the marks the columns of each table have before the run reads its baseline.
    pub(super) fn record_marks(&self, export: &ExportConfig, state: &StateStore) -> Result<()> {
        self.marks.iter().try_for_each(|(table, marks)| {
            cdc_added::keep_baseline_marks(state, &cdc_added::Records::of(export, table), marks)
        })
    }

    /// What a run that ended in `outcome` tells of its tables beyond what is recorded; nothing of a run that failed.
    pub(super) fn told(&self, outcome: &Result<()>) -> Told {
        match outcome.is_err() || self.now == self.was {
            true => Told::new(),
            false => self.now.clone(),
        }
    }

    /// Record the numbers after a run that succeeded, and the capture itself where no checkpoint file does.
    pub(super) fn keep(&self, state: &StateStore, outcome: &Result<()>) {
        if outcome.is_err() || self.now.is_empty() {
            return;
        }
        let told = self.told(outcome);
        let kept = match self.pinned {
            true => state
                .baselines()
                .record_capture(&self.key, &self.destination, &told),
            false => self.record(state, &told),
        };
        if let Err(e) = kept {
            log::warn!(
                "cdc: could not record which tables export '{}' read in the state DB, so a table \
                 replaced before its next run would not be noticed: {e:#}",
                self.key.export_name
            );
        }
    }

    /// Take the tables the names stand for now as the stream's own; what changed, or `None`. Refused where the log names an old change by the table's name of today, so the changes of the two tables cannot be told apart, and where the slot does not read the new table.
    pub(super) fn accept(
        &self,
        engines: Engines,
        config: &Config,
        export: &ExportConfig,
        state: &StateStore,
        config_path: &str,
    ) -> Result<Option<String>> {
        let Some(moved) = &self.moved else {
            return Ok(None);
        };
        if moved.unlogged {
            self.record(state, &self.now)?;
            return Ok(Some(format!(
                "the stream goes on with the table `{}` as it is now, and the rows delivered \
                 before stay as they are",
                moved.table
            )));
        }
        let way = WayOut::of(engines, config, export)?;
        if !matches!(way, WayOut::Accept { .. }) {
            return Err(refusal(config, export, config_path, moved, &way));
        }
        self.record(state, &self.now)?;
        Ok(Some(format!(
            "the stream goes on with the table now named `{}` (number {} in the source's catalog, \
             {} before)",
            moved.table, moved.now, moved.was
        )))
    }
}

/// Refuse a run whose captured name stands for another table than on the last run, else the tables it would read; writes nothing.
pub(super) fn refuse_replaced_tables(
    engines: Engines,
    config: &Config,
    export: &ExportConfig,
    state: &StateStore,
    config_path: &str,
    meta: Option<&mut (dyn Source + 'static)>,
    pending: &[ExportConfig],
) -> Result<CapturedNumbers> {
    let pending: Vec<&str> = pending
        .iter()
        .filter_map(|leg| leg.snapshot_label.as_deref())
        .collect();
    let numbers = CapturedNumbers::read(engines, config, export, state, meta, &pending)?;
    if let Some(moved) = &numbers.moved
        && seeded!("cdc-replaced-table-read-on", false, true)
    {
        if moved.unlogged {
            return Err(unlogged_refusal(config, export, config_path, &moved.table));
        }
        let way = WayOut::of(engines, config, export)?;
        return Err(refusal(config, export, config_path, moved, &way));
    }
    Ok(numbers)
}

/// What an operator does before the re-baseline of a stream whose table was replaced.
enum WayOut {
    /// The slot reads by name: a copy with the same rows may be accepted, else `skip_old` moves the slot past the old changes.
    Accept {
        skip_old: String,
    },
    /// The slot does not read the new table, for the reason `why`: `drop` it, and the next run makes it again.
    NewSlot {
        why: String,
        drop: String,
    },
    Rebaseline,
}

impl WayOut {
    /// The way out of `export`, its slot asked on the server where it has one.
    fn of(engines: Engines, config: &Config, export: &ExportConfig) -> Result<Self> {
        let Some(slots) = cdc_release::EngineSlots::of(engines, config)? else {
            return Ok(Self::Rebaseline);
        };
        let slot = crate::config::cdc_slot(export);
        Ok(match slots.over_a_replaced_table(slot)? {
            ReplacedTable::ReadsOn { skip_old } => Self::Accept { skip_old },
            ReplacedTable::Unread { why } => Self::NewSlot {
                why,
                drop: slots.drop_statement(slot),
            },
        })
    }
}

/// The refusal of `table`, which was altered or created again with no word of it in the log.
fn unlogged_refusal(
    config: &Config,
    export: &ExportConfig,
    config_path: &str,
    table: &str,
) -> anyhow::Error {
    crate::source::cdc::checkpoint_identity::truncated(format!(
        "{} cdc: export '{}': the captured table `{table}` was altered or created again since this \
         stream's last run, and the log holds no statement that did it: it was run with the log \
         turned off, for its session or for the one statement, as an optimize that is not written \
         to the log is. If the table was created again, the rows of the old one would stay live in the \
         destination and the rows the new one was filled with would be missed; no change was read. If \
         it was only altered and holds the same rows, run `rivet state accept -c {config_path} \
         --export {}` and the stream goes on. Otherwise: {}",
        config.source.source_type.label(),
        export.name,
        export.name,
        crate::source::cdc::checkpoint_identity::RECOVER
    ))
}

/// The refusal of `moved`.
fn refusal(
    config: &Config,
    export: &ExportConfig,
    config_path: &str,
    moved: &Moved,
    way: &WayOut,
) -> anyhow::Error {
    let Moved {
        table, was, now, ..
    } = moved;
    let way_out = match way {
        WayOut::Accept { skip_old } => format!(
            "If the new table is a copy with the same rows (a schema-change tool swapped it \
             in), run `rivet state accept -c {config_path} --export {}` and the stream goes \
             on. Otherwise first move the slot past the changes of the old table: {skip_old}; \
             then: ",
            export.name,
        ),
        WayOut::NewSlot { why, drop } => format!("{why} First drop the slot: {drop}; then: "),
        WayOut::Rebaseline => String::new(),
    };
    crate::source::cdc::checkpoint_identity::truncated(format!(
        "{} cdc: export '{}': the captured table `{table}` is not the table this stream read on \
         its last run (number {now} in the source's catalog, {was} then): it was renamed away or \
         dropped, and another table was renamed or created under its name. The log carries no row \
         change for that, so reading on would leave the rows of the old table live in the \
         destination and miss the rows the new one already held; no change was read. {way_out}{}",
        config.source.source_type.label(),
        export.name,
        crate::source::cdc::checkpoint_identity::RECOVER
    ))
}

#[cfg(test)]
mod tests {
    use crate::answer::{Answer, Evidence, Why};
    use crate::config::{Config, ExportConfig};
    use crate::error::Result;
    use crate::pipeline::TEST_ENGINES;
    use crate::pipeline::cdc_tables::{
        CapturedNumbers, Moved, WayOut, refusal, refuse_replaced_tables,
    };
    use crate::source::Source;
    use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};
    use crate::source::catalog::{ColumnMark, Replaced};
    use crate::state::StateStore;

    /// A stream of `orders` and `items` on `engine`, and its state.
    fn stream(engine: &str, cdc: &str) -> (Config, StateStore) {
        let config = Config::from_yaml(&format!(
            "source: {{ type: {engine}, url: \"{engine}://u:p@127.0.0.1:1/db\" }}\n\
             exports:\n  - name: c\n    mode: cdc\n    tables: [orders, items]\n\
             \x20   format: parquet\n    cdc: {cdc}\n\
             \x20   destination: {{ type: local, path: ./out }}\n",
        ))
        .expect("the stream config loads");
        (config, StateStore::open_in_memory().unwrap())
    }

    /// The marks read before a baseline are kept for the stream's first run to compare with.
    #[test]
    fn the_marks_read_before_a_baseline_are_recorded() {
        let (config, state) = postgres();
        let export = config.exports.first().unwrap();
        let mut start = CapturedNumbers::unasked(&config, export);
        start.marks = vec![(
            "orders".into(),
            vec![ColumnMark {
                column: "id".into(),
                number: Some(1),
                definition: "7".into(),
                rows: "9".into(),
                signs: None,
            }],
        )];
        start.record_marks(export, &state).unwrap();
        let key = format!(
            "{}#marks {}",
            crate::manifest::snapshot_leg_name("c", "orders"),
            export.destination.state_key()
        );
        let kept = state.schemas().get_stored_schema(&key).unwrap().unwrap();
        assert_eq!(kept[0].mark.as_ref().map(|m| m.number), Some(1));
    }

    fn postgres() -> (Config, StateStore) {
        stream("postgres", "{ slot: s1 }")
    }

    fn oracle() -> (Config, StateStore) {
        stream("oracle", "{ checkpoint: ./ck }")
    }

    /// The start of a run whose catalog gives `orders` and `items` these numbers.
    fn start(
        (config, state): &(Config, StateStore),
        numbers: [Option<&str>; 2],
        pending: &[ExportConfig],
    ) -> Result<CapturedNumbers> {
        let mut source = ScriptedSource::over(ScriptedCatalog::default().numbers(&numbers));
        let export = &config.exports[0];
        let meta: &mut (dyn Source + 'static) = &mut source;
        let numbers = refuse_replaced_tables(
            TEST_ENGINES,
            config,
            export,
            state,
            "c.yaml",
            Some(meta),
            pending,
        )?;
        numbers.record_at_start(state)?;
        Ok(numbers)
    }

    /// A run that finds its tables as the last one left them has nothing to record, and one that finds another number has it to record once it ended well.
    #[test]
    fn a_run_that_finds_its_tables_as_recorded_writes_nothing() {
        let s = postgres();
        let first = start(&s, [Some("1"), Some("2")], &[]).unwrap();
        let failed = crate::error::coded(crate::error::codes::SOURCE_CDC_LOG_GAP, "gap");
        assert_eq!(first.told_at_start().len(), 2);
        assert_eq!(first.told(&Ok(())).len(), 2);
        assert!(first.told(&Err(failed)).is_empty());
        first.keep(&s.1, &Ok(()));
        let again = start(&s, [Some("1"), Some("2")], &[]).unwrap();
        assert!(again.told_at_start().is_empty() && again.told(&Ok(())).is_empty());
    }

    /// The numbers the state holds for the stream.
    fn held((config, state): &(Config, StateStore)) -> Vec<(String, String)> {
        let of = CapturedNumbers::unasked(config, &config.exports[0]);
        let held = state
            .baselines()
            .captured_numbers(&of.key, &of.destination)
            .unwrap()
            .unwrap_or_default();
        held.into_iter()
            .map(|(table, seen)| (table, seen.number))
            .collect()
    }

    fn pairs(of: &[(&str, &str)]) -> Vec<(String, String)> {
        let owned = |(t, n): &(&str, &str)| (t.to_string(), n.to_string());
        of.iter().map(owned).collect()
    }

    #[test]
    fn a_name_that_stands_for_another_table_is_refused_and_what_was_recorded_stays() {
        let s = postgres();
        let first = start(&s, [Some("1"), Some("2")], &[]).unwrap();
        assert_eq!(held(&s), [], "no capture is recorded before the first run");
        first.keep(&s.1, &Ok(()));
        let both = pairs(&[("items", "2"), ("orders", "1")]);
        assert_eq!(held(&s), both);
        start(&s, [Some("1"), Some("2")], &[]).unwrap();
        for _ in 0..2 {
            let e = start(&s, [Some("9"), Some("2")], &[]).err().unwrap();
            assert_eq!(
                crate::error::error_code(&e),
                Some("RIVET_SOURCE_CDC_TRUNCATED")
            );
            let said = e.to_string();
            for part in [
                "the captured table `orders`",
                "(number 9 in the source's catalog, 1 then)",
                "rivet state accept -c c.yaml --export c",
                "past the changes of the old table: SKIP OLD CHANGES OF s1; then: ",
            ] {
                assert!(said.contains(part), "{part}: {said}");
            }
            assert_eq!(held(&s), both, "a refused run records nothing");
        }
    }

    /// A table whose number moved goes on where the log explains it or was not read, and is refused, until accepted, where the log holds no word of it.
    #[test]
    fn a_table_the_log_does_not_explain_is_refused_until_it_is_accepted() {
        let same: Answer<(), Replaced> = Answer::proven((), Evidence::Log);
        let by_the_stream = Answer::refuted(Replaced::Logged);
        let unread = Answer::unknown(Why::LogUnread("purged".into()));
        let unlogged = Answer::unknown(Why::NotLogged);
        for (what, told, goes_on) in [
            ("the same", same, true),
            ("left to the stream", by_the_stream, true),
            ("unread", unread, true),
            ("unlogged", unlogged, false),
        ] {
            let s = stream("mysql", "{ checkpoint: ./ck }");
            let export = &s.0.exports[0];
            let first = start(&s, [Some("1"), Some("2")], &[]).unwrap();
            s.1.baselines()
                .record_captured_tables(&first.key, &first.destination)
                .unwrap();
            first.keep(&s.1, &Ok(()));
            let read = |accept: bool| {
                let numbers = [Some("9"), Some("2")];
                let catalog = ScriptedCatalog::default().numbers(&numbers);
                let mut source = ScriptedSource::over(catalog.same(told.clone()));
                let meta: &mut (dyn Source + 'static) = &mut source;
                let of = (TEST_ENGINES, &s.0, export, &s.1);
                match accept {
                    true => CapturedNumbers::read(of.0, of.1, of.2, of.3, Some(meta), &[])?
                        .accept(of.0, of.1, of.2, of.3, "c.yaml"),
                    false => {
                        refuse_replaced_tables(of.0, of.1, of.2, of.3, "c.yaml", Some(meta), &[])
                            .map(|_| None)
                    }
                }
            };
            if goes_on {
                read(false).unwrap();
                assert_eq!(read(true).unwrap(), None, "{what}");
                let numbers = [Some("9"), Some("2")];
                let catalog = ScriptedCatalog::default().numbers(&numbers);
                let mut source = ScriptedSource::over(catalog.same(told.clone()));
                let meta: &mut (dyn Source + 'static) = &mut source;
                let run = CapturedNumbers::read(TEST_ENGINES, &s.0, export, &s.1, Some(meta), &[]);
                let run = run.unwrap();
                run.record_at_start(&s.1).unwrap();
                let orders = |s: &(Config, StateStore)| held(s).pop().unwrap().1;
                assert_eq!(
                    orders(&s),
                    "1",
                    "a run that fails leaves what was told before"
                );
                run.keep(&s.1, &Ok(()));
                assert_eq!(orders(&s), "9");
                continue;
            }
            let e = read(false).unwrap_err();
            crate::error::assert_coded(&e, "RIVET_SOURCE_CDC_TRUNCATED", 5);
            let said = e.to_string();
            for part in [
                "the captured table `orders`",
                "state accept -c c.yaml --export c",
            ] {
                assert!(said.contains(part), "{part}: {said}");
            }
            assert!(
                read(true)
                    .unwrap()
                    .unwrap()
                    .contains("`orders` as it is now")
            );
            assert_eq!(held(&s), pairs(&[("items", "2"), ("orders", "9")]));
            start(&s, [Some("9"), Some("2")], &[]).expect("the stream goes on");
        }
    }

    #[test]
    fn a_slot_that_reads_only_published_tables_is_made_again_not_accepted() {
        let (config, _) = postgres();
        let moved = Moved {
            table: "orders".into(),
            was: "1".into(),
            now: "9".into(),
            unlogged: false,
        };
        let way = WayOut::NewSlot {
            why: "It reads neither.".to_string(),
            drop: "DROP SLOT s1".to_string(),
        };
        let said = refusal(&config, &config.exports[0], "c.yaml", &moved, &way).to_string();
        let told = "It reads neither. First drop the slot: DROP SLOT s1; then: ";
        assert!(said.contains(told), "{said}");
        for wrong in ["state accept", "SKIP OLD"] {
            assert!(!said.contains(wrong), "{said}");
        }
    }

    #[test]
    fn a_table_whose_baseline_this_run_takes_again_may_be_another_one() {
        let s = postgres();
        start(&s, [Some("1"), Some("2")], &[])
            .unwrap()
            .keep(&s.1, &Ok(()));
        let mut leg = s.0.exports[0].clone();
        leg.snapshot_label = Some("items".to_string());
        assert!(start(&s, [Some("9"), Some("2")], std::slice::from_ref(&leg)).is_err());
        start(&s, [Some("1"), Some("9")], &[leg]).unwrap();
        assert_eq!(held(&s), pairs(&[("items", "9"), ("orders", "1")]));
    }

    #[test]
    fn a_failed_run_and_a_table_the_catalog_does_not_name_record_nothing_new() {
        let s = postgres();
        let first = start(&s, [Some("1"), None], &[]).unwrap();
        let failed = crate::error::coded(crate::error::codes::SOURCE_CDC_LOG_GAP, "gap");
        first.keep(&s.1, &Err(failed));
        assert_eq!(held(&s), []);
        first.keep(&s.1, &Ok(()));
        assert_eq!(held(&s), pairs(&[("orders", "1")]));
        start(&s, [None, Some("2")], &[]).unwrap();
        let mysql = stream("mysql", "{ checkpoint: ./ck }");
        start(&mysql, [None, None], &[])
            .unwrap()
            .keep(&mysql.1, &Ok(()));
        let of = CapturedNumbers::unasked(&mysql.0, &mysql.0.exports[0]);
        let captured = mysql
            .1
            .baselines()
            .captured_tables(&of.key, &of.destination)
            .unwrap();
        assert_eq!(
            captured, None,
            "an engine with no numbers records no capture"
        );
    }

    #[test]
    fn a_checkpointed_stream_keeps_numbers_only_beside_its_recorded_capture() {
        let s = oracle();
        let first = start(&s, [Some("1"), Some("2")], &[]).unwrap();
        first.keep(&s.1, &Ok(()));
        assert_eq!(held(&s), []);
        s.1.baselines()
            .record_captured_tables(&first.key, &first.destination)
            .unwrap();
        first.keep(&s.1, &Ok(()));
        assert_eq!(held(&s).len(), 2);
    }

    #[test]
    fn a_run_with_recorded_numbers_and_no_open_connection_asks_over_its_own() {
        let s = postgres();
        let export = &s.0.exports[0];
        let read = || CapturedNumbers::read(TEST_ENGINES, &s.0, export, &s.1, None, &[]);
        read().expect("nothing recorded, so the source is not asked");
        start(&s, [Some("1"), Some("2")], &[])
            .unwrap()
            .keep(&s.1, &Ok(()));
        let e = read().err().expect("the test engines open no source");
        assert!(format!("{e:#}").contains("reads nothing"), "{e:#}");
    }

    #[test]
    fn an_accepted_table_becomes_the_streams_own_where_the_log_tells_the_two_apart() {
        for (s, accepted) in [(postgres(), true), (oracle(), false)] {
            let export = &s.0.exports[0];
            let first = start(&s, [Some("1"), Some("2")], &[]).unwrap();
            s.1.baselines()
                .record_captured_tables(&first.key, &first.destination)
                .unwrap();
            first.keep(&s.1, &Ok(()));
            let accept = |numbers: [Option<&str>; 2]| {
                let mut source = ScriptedSource::over(ScriptedCatalog::default().numbers(&numbers));
                let meta: &mut (dyn Source + 'static) = &mut source;
                let now = CapturedNumbers::read(TEST_ENGINES, &s.0, export, &s.1, Some(meta), &[])
                    .unwrap();
                now.accept(TEST_ENGINES, &s.0, export, &s.1, "c.yaml")
            };
            assert_eq!(accept([Some("1"), Some("2")]).unwrap(), None);
            let moved = accept([Some("9"), Some("2")]);
            if accepted {
                let said = moved.unwrap().expect("a change to accept");
                assert!(said.contains("`orders` (number 9 "), "{said}");
                start(&s, [Some("9"), Some("2")], &[]).expect("the stream goes on");
            } else {
                let e = moved.unwrap_err();
                assert_eq!(
                    crate::error::error_code(&e),
                    Some("RIVET_SOURCE_CDC_TRUNCATED")
                );
                assert!(!e.to_string().contains("state accept"), "{e}");
                assert_eq!(held(&s), pairs(&[("items", "2"), ("orders", "1")]));
            }
        }
    }
}
