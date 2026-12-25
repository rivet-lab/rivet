//! Which table each name of a CDC stream stood for on its last run, by the catalog's own number (#1356).

use std::collections::BTreeMap;

use crate::config::capability::EngineCapabilities as _;
use crate::config::{Config, ExportConfig};
use crate::error::Result;
use crate::source::Source;
use crate::source::engine_interface::Engines;
use crate::state::{ProgressKey, StateStore};

/// The numbers the catalog gives the captured tables of one stream now, and where they are recorded.
pub(super) struct CapturedNumbers {
    key: ProgressKey,
    destination: String,
    /// Whether the server holds the position of this stream, so no checkpoint file records its capture.
    pinned: bool,
    now: BTreeMap<String, String>,
}

/// A captured name that stood for another table on the last run.
#[derive(Debug, PartialEq)]
struct Replaced<'a> {
    table: &'a str,
    was: &'a str,
    now: &'a str,
}

/// The first name `was` and `now` give different numbers, among those whose baseline this run does not take again.
fn replaced<'a>(
    was: &'a BTreeMap<String, String>,
    now: &'a BTreeMap<String, String>,
    taken_again: impl Fn(&str) -> bool,
) -> Option<Replaced<'a>> {
    was.iter()
        .filter(|(table, _)| !taken_again(table))
        .find_map(|(table, was)| {
            let now = now.get(table).filter(|now| *now != was)?;
            Some(Replaced { table, was, now })
        })
}

/// How many tables one question to the catalog names.
const TABLES_ASKED: usize = 24;

/// The number the catalog gives the table each name of `captured` stands for now, in their order; empty for an engine whose log tells a replaced table.
fn numbers_of(source: &mut dyn Source, captured: &[String]) -> Result<Vec<Option<String>>> {
    let relations = source.catalog().captured_relations(captured)?;
    let named: Vec<_> = relations.iter().flatten().cloned().collect();
    let mut found = Vec::new();
    for asked in named.chunks(TABLES_ASKED) {
        found.extend(source.catalog().schemas_of(asked)?);
    }
    let mut found = found.into_iter();
    Ok(relations
        .iter()
        .map(|relation| relation.as_ref().and_then(|_| found.next()??.number))
        .collect())
}

impl CapturedNumbers {
    /// The numbers of the tables `export` captures as the last run recorded them and as the catalog gives them now, asked over `meta`, or over a connection of its own when a run recorded some.
    pub(super) fn read(
        engines: Engines,
        config: &Config,
        export: &ExportConfig,
        state: &StateStore,
        meta: Option<&mut (dyn Source + 'static)>,
    ) -> Result<(BTreeMap<String, String>, Self)> {
        let unasked = Self::ask(config, export, None)?;
        let was = state.captured_numbers(&unasked.key, &unasked.destination)?;
        let mut own = match (&meta, was.is_empty()) {
            (None, false) => Some(engines.create_source(&config.source)?),
            _ => None,
        };
        let now = Self::ask(config, export, meta.or(own.as_deref_mut()))?;
        Ok((was, now))
    }

    /// Ask `source` for the numbers of the tables `export` captures; an engine whose log tells a replaced table has none.
    fn ask(
        config: &Config,
        export: &ExportConfig,
        source: Option<&mut (dyn Source + 'static)>,
    ) -> Result<Self> {
        let tables = crate::config::cdc_captured_tables(export);
        let numbers = match source {
            Some(source) => numbers_of(source, &tables)?,
            None => Vec::new(),
        };
        let key = ProgressKey::cdc(&export.name, &config.source.state_key(), &tables);
        let known = tables.into_iter().zip(numbers);
        Ok(Self {
            key,
            destination: export.destination.state_key(),
            pinned: config.source.source_type.pins_log_for_reader(),
            now: known.filter_map(|(t, n)| Some((t, n?))).collect(),
        })
    }

    /// Record the numbers of a stream whose capture is recorded.
    fn record(&self, state: &StateStore) -> Result<()> {
        if self.now.is_empty() {
            return Ok(());
        }
        state.record_captured_numbers(&self.key, &self.destination, &self.now)
    }

    /// Record the numbers after a run that succeeded, and the capture itself where no checkpoint file does.
    pub(super) fn keep(&self, state: &StateStore, outcome: &Result<()>) {
        if outcome.is_err() || self.now.is_empty() {
            return;
        }
        let capture = match self.pinned {
            true => state.record_captured_tables(&self.key, &self.destination),
            false => Ok(()),
        };
        if let Err(e) = capture.and_then(|()| self.record(state)) {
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
        was: &BTreeMap<String, String>,
        config: &Config,
        export: &ExportConfig,
        state: &StateStore,
        config_path: &str,
    ) -> Result<Option<String>> {
        let Some(moved) = replaced(was, &self.now, |_| false) else {
            return Ok(None);
        };
        let way = WayOut::of(engines, config, export)?;
        if !matches!(way, WayOut::Accept(_)) {
            return Err(refusal(config, export, config_path, &moved, &way));
        }
        self.record(state)?;
        Ok(Some(format!(
            "the stream goes on with the table now named `{}` (number {} in the source's catalog, \
             {} before)",
            moved.table, moved.now, moved.was
        )))
    }
}

/// Refuse a run whose captured name stands for another table than on the last run, else record the tables this run reads.
pub(super) fn hold_captured_tables(
    engines: Engines,
    config: &Config,
    export: &ExportConfig,
    state: &StateStore,
    config_path: &str,
    meta: Option<&mut (dyn Source + 'static)>,
    pending: &[ExportConfig],
) -> Result<CapturedNumbers> {
    let numbers =
        refuse_replaced_tables(engines, config, export, state, config_path, meta, pending)?;
    numbers.record(state)?;
    Ok(numbers)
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
    let (was, numbers) = CapturedNumbers::read(engines, config, export, state, meta)?;
    let taken_again = |table: &str| {
        let label = |leg: &ExportConfig| leg.snapshot_label.as_deref() == Some(table);
        pending.iter().any(label)
    };
    if let Some(moved) = replaced(&was, &numbers.now, taken_again)
        && seeded!("cdc-replaced-table-read-on", false, true)
    {
        let way = WayOut::of(engines, config, export)?;
        return Err(refusal(config, export, config_path, &moved, &way));
    }
    Ok(numbers)
}

/// What an operator does before the re-baseline of a stream whose table was replaced.
enum WayOut {
    /// The slot reads by name: a copy with the same rows may be accepted, else the slot is moved past the old changes.
    Accept(String),
    /// The slot reads only the tables published for it: it is made again.
    NewSlot(String),
    Rebaseline,
}

impl WayOut {
    /// The way out of `export`, its slot asked on the server where it has one.
    fn of(engines: Engines, config: &Config, export: &ExportConfig) -> Result<Self> {
        if !config.source.source_type.pins_log_for_reader() {
            return Ok(Self::Rebaseline);
        }
        let slot = export.cdc.as_ref().and_then(|c| c.slot.as_deref());
        let slot = slot.unwrap_or(crate::config::DEFAULT_PG_SLOT).to_string();
        let slots = super::cdc_release::EngineSlots::of(engines, config)?;
        Ok(match slots.follows_names(&slot)? {
            true => Self::Accept(slot),
            false => Self::NewSlot(slot),
        })
    }
}

/// The refusal of `moved`.
fn refusal(
    config: &Config,
    export: &ExportConfig,
    config_path: &str,
    moved: &Replaced<'_>,
    way: &WayOut,
) -> anyhow::Error {
    let Replaced { table, was, now } = moved;
    let way_out = match way {
        WayOut::Accept(slot) => format!(
            "If the new table is a copy with the same rows (a schema-change tool swapped it \
             in), run `rivet state accept -c {config_path} --export {}` and the stream goes \
             on. Otherwise first move the slot past the changes of the old table: SELECT \
             pg_replication_slot_advance('{slot}', pg_current_wal_lsn()); then: ",
            export.name,
        ),
        WayOut::NewSlot(slot) => format!(
            "The slot uses the 'pgoutput' plugin, which sends only the changes of the tables \
             published for it, and the new table is not one of them. First drop the slot: \
             SELECT pg_drop_replication_slot('{slot}'); then: "
        ),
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
    use super::*;
    use crate::pipeline::TEST_ENGINES;
    use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};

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
        hold_captured_tables(
            TEST_ENGINES,
            config,
            export,
            state,
            "c.yaml",
            Some(meta),
            pending,
        )
    }

    /// The numbers the state holds for the stream.
    fn held((config, state): &(Config, StateStore)) -> Vec<(String, String)> {
        let of = CapturedNumbers::ask(config, &config.exports[0], None).unwrap();
        let held = state.captured_numbers(&of.key, &of.destination).unwrap();
        held.into_iter().collect()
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
                "pg_replication_slot_advance('s1', pg_current_wal_lsn())",
            ] {
                assert!(said.contains(part), "{part}: {said}");
            }
            assert_eq!(held(&s), both, "a refused run records nothing");
        }
    }

    #[test]
    fn a_slot_that_reads_only_published_tables_is_made_again_not_accepted() {
        let (config, _) = postgres();
        let moved = Replaced {
            table: "orders",
            was: "1",
            now: "9",
        };
        let way = WayOut::NewSlot("s1".into());
        let said = refusal(&config, &config.exports[0], "c.yaml", &moved, &way).to_string();
        let told = "First drop the slot: SELECT pg_drop_replication_slot('s1'); then: ";
        assert!(said.contains(told), "{said}");
        for wrong in ["state accept", "slot_advance"] {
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
        let of = CapturedNumbers::ask(&mysql.0, &mysql.0.exports[0], None).unwrap();
        let captured = mysql.1.captured_tables(&of.key, &of.destination).unwrap();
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
        s.1.record_captured_tables(&first.key, &first.destination)
            .unwrap();
        first.keep(&s.1, &Ok(()));
        assert_eq!(held(&s).len(), 2);
    }

    #[test]
    fn a_run_with_recorded_numbers_and_no_open_connection_asks_over_its_own() {
        let s = postgres();
        let export = &s.0.exports[0];
        let read = || CapturedNumbers::read(TEST_ENGINES, &s.0, export, &s.1, None);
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
            s.1.record_captured_tables(&first.key, &first.destination)
                .unwrap();
            first.keep(&s.1, &Ok(()));
            let accept = |numbers: [Option<&str>; 2]| {
                let mut source = ScriptedSource::over(ScriptedCatalog::default().numbers(&numbers));
                let meta: &mut (dyn Source + 'static) = &mut source;
                let (was, now) =
                    CapturedNumbers::read(TEST_ENGINES, &s.0, export, &s.1, Some(meta)).unwrap();
                now.accept(TEST_ENGINES, &was, &s.0, export, &s.1, "c.yaml")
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
