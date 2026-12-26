//! A column added to a captured table whose earlier rows hold values the log never carried.

use crate::config::{Config, ExportConfig, SchemaDriftPolicy};
use crate::error::{Result, codes};
use crate::pipeline::cdc::CaptureMeta;
use crate::pipeline::cdc_job::{cdc_drift_key, cdc_tables, resolve_grants, snapshot_targets};
use crate::pipeline::schema_drift::{
    BaselineOf, check_from_cdc_mappings, delivered_columns, migrate_baseline,
};
use crate::source::catalog::Catalog;
use crate::source::cdc::value::RivetValue;
use crate::source::engine_interface::Engines;
use crate::sql::TableName;
use crate::state::{PendingBaselines, SchemaColumn, StateStore};
use crate::types::{ColumnOverrides, TypeMapping};
use anyhow::OrCode as _;

/// Added columns, each with the cell the stream would read of it in a row older than the column.
pub(super) type Held = Vec<(String, RivetValue)>;

/// What a run asks before it reads on under columns the table did not have.
pub(super) struct Asked<'a> {
    pub config: &'a Config,
    pub relation: &'a str,
    /// The table's `columns:` overrides, whose columns may be older than their first delivery.
    pub overrides: &'a ColumnOverrides,
}

/// The columns a stream reads a table under, and the added ones whose earlier rows hold values nobody can tell it.
pub(super) struct Settled {
    pub columns: Vec<SchemaColumn>,
    unknown: Vec<String>,
}

impl Asked<'_> {
    /// The judge of a run's columns: refuse values nobody can tell, check the drift of `table` recorded under `key`, and answer with the cells its earlier rows hold.
    pub(super) fn judge(
        &self,
        (state, held): (&StateStore, &mut PendingBaselines),
        (export, table, key): (&ExportConfig, &str, &str),
        mappings: &[TypeMapping],
        catalog: &mut dyn Catalog,
    ) -> Result<Held> {
        let known = Known::of(state, held, key, &export.name, table, mappings)?;
        let settled = self.settle(catalog, &known, mappings)?;
        settled.refuse_unlogged(&export.name, table)?;
        let columns = &settled.columns;
        check_from_cdc_mappings(state, key, mappings, columns, export.on_schema_drift, held)?;
        settled.held()
    }

    /// Settle what the rows older than each column of `mappings` hold: what `known` recorded, and for a new column the one value the source kept for them.
    pub(super) fn settle(
        &self,
        catalog: &mut dyn Catalog,
        known: &Known,
        mappings: &[TypeMapping],
    ) -> Result<Settled> {
        let mut columns = delivered_columns(mappings);
        for c in &mut columns {
            c.fill = known.fill_of(&c.name);
        }
        let added = known.lacks(mappings);
        if added.is_empty() || seeded!("cdc-added-column-filled-unseen", true, false) {
            return Ok(Settled {
                columns,
                unknown: Vec::new(),
            });
        }
        let under_grants = self.config.source.columns_from_grants();
        let relation = TableName::written(self.relation);
        let filled = catalog.filled_without_a_change(relation, &added, under_grants)?;
        let lands = !under_grants
            && known.only_appended(&columns)
            && self
                .config
                .load
                .as_ref()
                .is_none_or(|l| l.target.kind().fills_an_added_column());
        let mut unknown = Vec::new();
        for f in filled {
            let fill = f
                .value
                .filter(|_| lands && !self.overrides.contains_key(&f.column))
                .and_then(|cell| as_stored(&cell));
            match columns.iter_mut().find(|c| c.name == f.column) {
                Some(c) if fill.is_some() => c.fill = fill,
                Some(_) | None => unknown.push(f.column),
            }
        }
        Ok(Settled { columns, unknown })
    }
}

/// `cell` as the state keeps it; `None` for one JSON has no number for.
fn as_stored(cell: &RivetValue) -> Option<serde_json::Value> {
    let stored = serde_json::to_value(cell).ok()?;
    let read: RivetValue = serde_json::from_value(stored.clone()).ok()?;
    (read == *cell).then_some(stored)
}

impl Settled {
    /// Refuse to read on when an added column holds values in earlier rows that nobody can tell the stream.
    pub(super) fn refuse_unlogged(&self, export: &str, table: &str) -> Result<()> {
        if self.unknown.is_empty() {
            return Ok(());
        }
        Err(crate::error::coded(
            crate::error::codes::SOURCE_CDC_COLUMN_NOT_LOGGED,
            format!(
                "cdc: export '{export}': table `{table}` has column(s) {} this stream has not read before, and \
                 the server fills them by itself (a default, NOT NULL, an identity or a generated \
                 value). It logs no change for the rows that were there before, and rivet cannot \
                 prove one value they all hold (or its login may not read it: that takes PROCESS on MySQL and \
                 SELECT on sys.ecol$ on Oracle), so they would stay NULL in the destination while the \
                 source holds a value. Nothing past the last delivered change was acknowledged. \
                 If NULL in those rows is right (the column was added empty and filled by UPDATE, or \
                 the old rows do not matter), run `rivet state accept -c <config> --export {export}` \
                 and the stream goes on. Otherwise: {}",
                self.unknown.join(", "),
                crate::source::cdc::checkpoint_identity::RECOVER
            ),
        ))
    }

    /// The cells the stream reads in rows older than their columns.
    pub(super) fn held(&self) -> Result<Held> {
        let filled = |c: &SchemaColumn| c.fill.clone().map(|fill| (c.name.clone(), fill));
        self.columns
            .iter()
            .filter_map(filled)
            .map(|(name, fill)| {
                Ok((
                    name,
                    serde_json::from_value(fill).or_code(&codes::STATE_RECORD_UNREADABLE)?,
                ))
            })
            .collect()
    }
}

/// Forget which columns the stream of `table` last read: the baseline just taken holds every column the table has.
pub(super) fn forget_streamed_columns(state: &StateStore, export: &str, table: &str) -> Result<()> {
    for multi in [false, true] {
        state.forget_schema(&cdc_drift_key(export, table, multi))?;
    }
    Ok(())
}

/// The columns a captured table had when the stream last read it or, before its first run, when its baseline was taken.
#[derive(Default)]
pub(super) struct Known {
    columns: Option<Vec<SchemaColumn>>,
    streamed: bool,
}

impl Known {
    /// What `state` and the run's own `pending` baselines hold for `table` under `key`, labels an older rivet stored brought up to date.
    pub(super) fn of(
        state: &StateStore,
        pending: &mut PendingBaselines,
        key: &str,
        export: &str,
        table: &str,
        mappings: &[TypeMapping],
    ) -> Result<Self> {
        migrate_baseline(state, pending, key, mappings, BaselineOf::Written);
        if let Some(columns) = pending.effective(state, key)? {
            return Ok(Self {
                columns: Some(columns),
                streamed: true,
            });
        }
        let leg = crate::manifest::snapshot_leg_name(export, table);
        Ok(Self {
            columns: state.get_stored_schema(&leg)?,
            streamed: false,
        })
    }

    /// The delivered columns of `mappings` the table did not have then; none when nothing was recorded.
    pub(super) fn lacks(&self, mappings: &[TypeMapping]) -> Vec<String> {
        let Some(known) = &self.columns else {
            return Vec::new();
        };
        let new = |c: &SchemaColumn| !known.iter().any(|k| k.name == c.name);
        let now = delivered_columns(mappings).into_iter();
        now.filter(new).map(|c| c.name).collect()
    }

    /// The value the rows older than `column` hold, as recorded when it was new.
    fn fill_of(&self, column: &str) -> Option<serde_json::Value> {
        let known = self.columns.as_ref()?;
        known.iter().find(|c| c.name == column)?.fill.clone()
    }

    /// Whether `now` is what was recorded with new columns after it: one renamed, or shown again in its old place, holds values of its own in rows the log told of.
    fn only_appended(&self, now: &[SchemaColumn]) -> bool {
        let known = self.columns.as_deref().unwrap_or_default();
        let mut head: Vec<&str> = now
            .iter()
            .take(known.len())
            .map(|c| c.name.as_str())
            .collect();
        let mut was: Vec<&str> = known.iter().map(|c| c.name.as_str()).collect();
        head.sort_unstable();
        was.sort_unstable();
        head == was
    }

    /// These columns with the `taken` ones of `now` added; all of `now` when the stream has not read the table yet.
    fn with(self, taken: &[String], now: Vec<SchemaColumn>) -> Vec<SchemaColumn> {
        match self.columns {
            Some(mut known) if self.streamed => {
                known.extend(now.into_iter().filter(|c| taken.contains(&c.name)));
                known
            }
            Some(_) | None => now,
        }
    }
}

/// One captured table as the next run will find it.
struct Ahead {
    label: String,
    key: String,
    mappings: Vec<TypeMapping>,
    known: Known,
    settled: Settled,
}

impl Ahead {
    /// What the run would refuse of this table: values nobody can tell first, then its drift under `on_schema_drift: fail`.
    fn refuse(&self, export: &ExportConfig, state: &StateStore) -> Result<()> {
        self.settled.refuse_unlogged(&export.name, &self.label)?;
        let policy = export.on_schema_drift;
        let mut held = PendingBaselines::default();
        let columns = &self.settled.columns;
        match policy {
            SchemaDriftPolicy::Warn | SchemaDriftPolicy::Continue => Ok(()),
            SchemaDriftPolicy::Fail => seeded!(
                "check-skips-the-stream-drift",
                Ok(()),
                check_from_cdc_mappings(
                    state,
                    &self.key,
                    &self.mappings,
                    columns,
                    policy,
                    &mut held
                )
            ),
        }
    }
}

/// Ask `each` about every captured table of `export` whose baseline is not in `pending`, as the source has it now; about none when no run read one before.
fn look_ahead(
    engines: Engines,
    config: &Config,
    export: &ExportConfig,
    state: &StateStore,
    pending: &[usize],
    mut each: impl FnMut(Ahead) -> Result<()>,
) -> Result<()> {
    let (tables, multi) = cdc_tables(export)?;
    let mut read_before = false;
    for table in &tables {
        let leg = crate::manifest::snapshot_leg_name(&export.name, table);
        let key = cdc_drift_key(&export.name, table, multi);
        if state.get_stored_schema(&key)?.is_some() || state.get_stored_schema(&leg)?.is_some() {
            read_before = true;
        }
    }
    if !read_before {
        return Ok(());
    }
    let targets = snapshot_targets(engines, config, export, &tables, multi)?;
    let grants = resolve_grants(engines, config, export)?;
    let declared = crate::config::effective_columns(export, &config.exports);
    let overrides = crate::plan::build::parse_column_overrides_pub(&declared, &export.name)?;
    let url = config.source.resolve_url()?;
    let open = (engines.of)(config.source.source_type);
    let tls = config.source.tls.as_ref();
    let meta = CaptureMeta::Open(open);
    let mut resolver = crate::pipeline::cdc::schema_resolver(engines, meta, open, &url, tls)?;
    let mut held = PendingBaselines::default();
    for (_, target) in (0..).zip(targets).filter(|(i, _)| !pending.contains(i)) {
        let readable = grants.as_ref().and_then(|g| g.get(&target.label));
        let of_table = crate::types::overrides_for_unit(&overrides, Some(&target.label));
        let mappings = resolver.resolve(&target.read, &of_table, readable)?;
        let key = cdc_drift_key(&export.name, &target.label, multi);
        let known = Known::of(
            state,
            &mut held,
            &key,
            &export.name,
            &target.label,
            &mappings,
        )?;
        let asked = Asked {
            config,
            relation: &target.read,
            overrides: &of_table,
        };
        let settled = asked.settle(resolver.source().catalog(), &known, &mappings)?;
        each(Ahead {
            label: target.label,
            key,
            mappings,
            known,
            settled,
        })?;
    }
    Ok(())
}

/// Refuse what the next run of `export` would, for every table whose baseline is not in `pending`; writes nothing.
pub(super) fn refuse_ahead(
    engines: Engines,
    config: &Config,
    export: &ExportConfig,
    state: &StateStore,
    pending: &[usize],
) -> Result<()> {
    look_ahead(engines, config, export, state, pending, |t| {
        t.refuse(export, state)
    })
}

/// Take the columns a run of `export` would refuse as known, their earlier rows left NULL; what was taken, or `None`.
pub(super) fn accept(
    engines: Engines,
    config: &Config,
    export: &ExportConfig,
    state: &StateStore,
) -> Result<Option<String>> {
    let mut taken = Vec::new();
    look_ahead(engines, config, export, state, &[], |t| {
        let Settled { columns, unknown } = t.settled;
        if unknown.is_empty() {
            return Ok(());
        }
        state.store_schema(&t.key, &t.known.with(&unknown, columns))?;
        taken.push(format!("{} of `{}`", unknown.join(", "), t.label));
        Ok(())
    })?;
    Ok((!taken.is_empty()).then(|| {
        format!(
            "the stream goes on with the new column(s) {}, NULL in every row not changed since they \
             were added",
            taken.join("; ")
        )
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::catalog::scripted::ScriptedCatalog;
    use crate::types::RivetType;

    fn mapping(name: &str) -> TypeMapping {
        TypeMapping::from_source(
            &crate::types::SourceColumn::simple(name, "bigint", true),
            RivetType::Int64,
        )
    }

    fn col(name: &str) -> SchemaColumn {
        SchemaColumn {
            name: name.into(),
            data_type: "Int64".into(),
            fill: None,
        }
    }

    fn known(state: &StateStore, now: &[TypeMapping]) -> Known {
        let mut pending = PendingBaselines::default();
        Known::of(state, &mut pending, "e/t", "e", "t", now).unwrap()
    }

    /// The stream's own columns answer first, the baseline leg's before a first run, and with neither no column is new.
    #[test]
    fn a_column_is_new_against_the_stream_then_its_baseline_and_never_against_nothing() {
        let state = StateStore::open_in_memory().unwrap();
        let now = ["id", "b", "c"].map(mapping);
        assert!(known(&state, &now).lacks(&now).is_empty());
        let leg = crate::manifest::snapshot_leg_name("e", "t");
        state.store_schema(&leg, &[col("id")]).unwrap();
        assert_eq!(known(&state, &now).lacks(&now), ["b", "c"]);
        state.store_schema("e/t", &[col("id"), col("b")]).unwrap();
        assert_eq!(known(&state, &now).lacks(&now), ["c"]);
        forget_streamed_columns(&state, "e", "t").unwrap();
        assert_eq!(known(&state, &now).lacks(&now), ["b", "c"]);
    }

    /// What is accepted joins the stream's columns alone, so another new one is still drift; before a first run every column does.
    #[test]
    fn an_accepted_column_joins_the_ones_the_stream_has() {
        let state = StateStore::open_in_memory().unwrap();
        let now = ["id", "b", "c"].map(mapping);
        let taken = ["b".to_string()];
        let leg = crate::manifest::snapshot_leg_name("e", "t");
        state.store_schema(&leg, &[col("id")]).unwrap();
        let first = known(&state, &now).with(&taken, delivered_columns(&now));
        assert_eq!(first, ["id", "b", "c"].map(col));
        state.store_schema("e/t", &[col("id")]).unwrap();
        let later = known(&state, &now).with(&taken, delivered_columns(&now));
        assert_eq!(later, ["id", "b"].map(col));
    }

    /// A stream no run read before is asked nothing; a record that cannot be read is refused before a source is opened.
    #[test]
    fn an_unreadable_record_is_refused_ahead_of_the_run() {
        let config = Config::from_yaml(
            "source: {type: postgres, url: 'postgresql://h/d'}\nexports: [{name: e, table: t, mode: cdc, \
             format: parquet, cdc: {slot: s, checkpoint: ./ck}, destination: {type: local, path: /tmp/x}}]\n",
        )
        .unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let ahead = || {
            let engines = crate::pipeline::TEST_ENGINES;
            refuse_ahead(engines, &config, &config.exports[0], &state, &[])
        };
        ahead().unwrap();
        let key = cdc_drift_key("e", "t", false);
        state.store_schema(&key, &[col("id")]).unwrap();
        state.exec_for_test("UPDATE export_schema SET columns_json = '{broken'");
        crate::error::assert_coded(&ahead().unwrap_err(), "RIVET_STATE_RECORD_UNREADABLE", 1);
    }

    /// A table that gained a column is refused ahead of the run under `fail` alone, and one that did not is never.
    #[test]
    fn a_changed_table_is_refused_ahead_of_the_run_under_fail_alone() {
        let state = streamed(&["id"]);
        for (now, policy, refused) in [
            (&["id", "b"][..], SchemaDriftPolicy::Fail, true),
            (&["id", "b"][..], SchemaDriftPolicy::Warn, false),
            (&["id"][..], SchemaDriftPolicy::Fail, false),
        ] {
            let mappings: Vec<TypeMapping> = now.iter().map(|n| mapping(n)).collect();
            let (settled, _) = settled(&state, &mappings, &[], "", &ColumnOverrides::new());
            let ahead = Ahead {
                label: "t".into(),
                key: "e/t".into(),
                known: known(&state, &mappings),
                mappings,
                settled,
            };
            let config = Config::from_yaml(
                "source: {type: postgres, url: 'postgresql://h/d'}\nexports: [{name: e, table: t, \
                 format: parquet, destination: {type: local, path: /tmp/x}}]\n",
            )
            .unwrap();
            let mut export = config.exports[0].clone();
            export.on_schema_drift = policy;
            match ahead.refuse(&export, &state) {
                Err(e) if refused => crate::error::assert_coded(&e, "RIVET_RUN_SCHEMA_DRIFT", 4),
                said => assert!(said.is_ok() && !refused, "{now:?} {policy:?}"),
            }
        }
    }

    /// `known` settled against a catalog that tells `filled`, for a stream that loads into `target` if any.
    fn settled(
        state: &StateStore,
        now: &[TypeMapping],
        filled: &[(&str, Option<RivetValue>)],
        load: &str,
        overrides: &ColumnOverrides,
    ) -> (Settled, usize) {
        let yaml = format!(
            "source: {{type: postgres, url: 'postgresql://h/d'}}\n{load}exports: \
             [{{name: e, table: t, format: parquet, destination: {{type: local, path: /tmp/x}}}}]\n"
        );
        let config = Config::from_yaml(&yaml).unwrap();
        let mut catalog = ScriptedCatalog::default().filled(filled);
        let asked = Asked {
            config: &config,
            relation: "s.t",
            overrides,
        };
        let settled = asked.settle(&mut catalog, &known(state, now), now).unwrap();
        (settled, catalog.filled_reads)
    }

    fn streamed(columns: &[&str]) -> StateStore {
        let state = StateStore::open_in_memory().unwrap();
        let columns: Vec<_> = columns.iter().map(|c| col(c)).collect();
        state.store_schema("e/t", &columns).unwrap();
        state
    }

    /// A value the source tells is held for the rows before the column; one it cannot tell stops the stream; and the source is not asked when no column is new.
    #[test]
    fn a_new_column_is_filled_by_the_value_the_source_tells_and_refused_without_one() {
        let state = streamed(&["id"]);
        let none = ColumnOverrides::new();
        let seven = [("b", Some(RivetValue::Int(7)))];
        let now = ["id", "b"].map(mapping);
        let (told, _) = settled(&state, &now, &seven, "", &none);
        told.refuse_unlogged("e", "t").unwrap();
        assert_eq!(
            told.held().unwrap(),
            [("b".to_string(), RivetValue::Int(7))]
        );

        let (untold, _) = settled(&state, &now, &[("b", None)], "", &none);
        let refused = untold.refuse_unlogged("e", "t").unwrap_err();
        assert_eq!(
            crate::error::error_code(&refused),
            Some("RIVET_SOURCE_CDC_COLUMN_NOT_LOGGED")
        );
        let said = format!("{refused:#}");
        assert!(said.contains("table `t` has column(s) b this"), "{said}");
        assert!(untold.held().unwrap().is_empty());

        let (plain, reads) = settled(&state, &now[..1], &seven, "", &none);
        assert!(plain.refuse_unlogged("e", "t").is_ok() && reads == 0);
    }

    /// The value told once stays with the column on every later run, whatever the source tells then.
    #[test]
    fn a_held_value_outlives_the_run_that_found_it() {
        let state = streamed(&["id"]);
        let none = ColumnOverrides::new();
        let now = ["id", "b"].map(mapping);
        let (first, _) = settled(&state, &now, &[("b", Some(RivetValue::Int(7)))], "", &none);
        state.store_schema("e/t", &first.columns).unwrap();
        let (later, reads) = settled(&state, &now, &[("b", Some(RivetValue::Int(9)))], "", &none);
        assert_eq!(later.held().unwrap(), first.held().unwrap());
        assert_eq!(reads, 0);
    }

    /// A told value is not used where it would not reach the rows or may not be theirs: an overridden column, a column put among the known ones, a warehouse that cannot fill, a number JSON has no form for.
    #[test]
    fn a_told_value_that_cannot_land_is_refused() {
        let state = streamed(&["id", "z"]);
        let none = ColumnOverrides::new();
        let seven = [("b", Some(RivetValue::Int(7)))];
        let last = ["id", "z", "b"].map(mapping);
        let among = ["id", "b", "z"].map(mapping);
        let text = ColumnOverrides::from([("b".to_string(), RivetType::String)]);
        let clickhouse = "load: {target: clickhouse, url: 'http://127.0.0.1:8123', database: d, user: u, password_env: P}\n";
        let bigquery = "load: {target: bigquery, project: p, dataset: d}\n";
        let nan = [("b", Some(RivetValue::Float(f64::NAN)))];
        let refused = |(settled, _): (Settled, usize)| settled.refuse_unlogged("e", "t").is_err();
        assert!(!refused(settled(&state, &last, &seven, "", &none)));
        assert!(!refused(settled(&state, &last, &seven, clickhouse, &none)));
        assert!(refused(settled(&state, &last, &seven, bigquery, &none)));
        assert!(refused(settled(&state, &among, &seven, "", &none)));
        assert!(refused(settled(&state, &last, &seven, "", &text)));
        assert!(refused(settled(&state, &last, &nan, "", &none)));
    }

    /// Accepting an unknown column before the first run keeps the value told for another.
    #[test]
    fn accepting_one_column_keeps_the_value_of_another() {
        let state = StateStore::open_in_memory().unwrap();
        let leg = crate::manifest::snapshot_leg_name("e", "t");
        state.store_schema(&leg, &[col("id")]).unwrap();
        let now = ["id", "b", "c"].map(mapping);
        let told = [("b", Some(RivetValue::Int(7))), ("c", None)];
        let (settled, _) = settled(&state, &now, &told, "", &ColumnOverrides::new());
        let taken = known(&state, &now).with(&settled.unknown, settled.columns);
        let fills: Vec<bool> = taken.iter().map(|c| c.fill.is_some()).collect();
        assert_eq!(fills, [false, true, false]);
    }
}
