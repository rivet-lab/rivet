//! What the log of a captured table never carries: the values its earlier rows got from an added, renamed, replaced or rewritten column.

use crate::config::{Config, ExportConfig, SchemaDriftPolicy};
use crate::error::{Result, codes};
use crate::load::target::Warehouse;
use crate::manifest::ColumnRename;
use crate::pipeline::cdc::CaptureMeta;
use crate::pipeline::cdc_admission::Stream;
use crate::pipeline::cdc_job::{
    at_the_anchor, cdc_drift_key, cdc_tables, resolve_grants, snapshot_targets,
};
use crate::pipeline::column_moves::{Moves, mark_bystanders, same_column};
use crate::pipeline::column_replay::{Alters, Numbered, numbered};
use crate::pipeline::schema_drift::{
    BaselineOf, check_from_cdc_mappings, delivered_columns, migrate_baseline,
};
use crate::source::catalog::{Catalog, ColumnAlter, ColumnMark, Since};
use crate::source::cdc::PriorRun;
use crate::source::cdc::value::RivetValue;
use crate::sql::TableName;
use crate::state::{CatalogMark, PendingBaselines, SchemaColumn, StateStore};
use crate::types::{ColumnOverrides, EngineTypes, TypeMapping};
use anyhow::OrCode as _;

/// What the rows older than the columns of a table now hold, though its log does not say so.
#[derive(Default)]
pub struct Earlier {
    /// Added columns, each with the cell the stream would read of it in a row older than the column.
    pub held: Vec<(String, RivetValue)>,
    /// The columns renamed since the stream last read the table.
    pub renamed: Vec<ColumnRename>,
}

/// What a run asks before it reads on under columns the table did not have.
pub(super) struct Asked<'a> {
    pub config: &'a Config,
    pub relation: &'a str,
    /// The table's `columns:` overrides, whose columns may be older than their first delivery.
    pub overrides: &'a ColumnOverrides,
    /// The statements that altered the table since the stream last read it.
    pub alters: Alters<'a>,
    pub types: &'a dyn EngineTypes,
    /// The warehouse the export loads into.
    pub warehouse: Option<&'static dyn Warehouse>,
    /// The marks of the table's columns when the run has just been told them; `None` asks the catalog.
    pub marks: Option<Vec<ColumnMark>>,
}

/// The columns a stream reads a table under, and the ones whose earlier rows hold values nobody can tell it.
#[derive(Default)]
pub(super) struct Settled {
    pub columns: Vec<SchemaColumn>,
    /// The renames a load carries into the warehouse.
    renamed: Vec<(String, String)>,
    /// Added columns.
    unknown: Vec<String>,
    /// Columns of the names or values of which the earlier rows are not, each with what became of it.
    stale: Vec<(String, Stale)>,
}

/// Why the earlier rows of a column the stream has read do not hold its values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stale {
    /// Another column held the name.
    Replaced,
    /// It is new and another one is gone, and nothing on record tells whether they are one.
    Unproven,
    /// The server wrote its values anew.
    Rewritten,
    /// It has a new name, which this load target is not given.
    Renamed,
}

/// The (old, new) names a load carries, and the columns nothing after the run would correct.
type Sorted = (Vec<(String, String)>, Vec<(String, Stale)>);

impl Stale {
    /// What happened to the column, as the refusal says it.
    fn what(self) -> &'static str {
        match self {
            Self::Replaced => {
                "stands under a name another column had (dropped and added again, or two names exchanged)"
            }
            Self::Unproven => {
                "is new while another column is gone, and neither the recorded columns nor the \
                 log tells a rename from a new column"
            }
            Self::Rewritten => {
                "was altered and the values of every row were written anew since (a type change that \
                 may alter values; on PostgreSQL another edit of the column before a `VACUUM FULL` \
                 looks the same)"
            }
            Self::Renamed => {
                "was renamed, and `rivet load` cannot rename a column in this warehouse yet"
            }
        }
    }
}

impl Asked<'_> {
    /// The judge of a run's columns: refuse values nobody can tell, check the drift of `table` recorded `at` its keys, and answer with what its earlier rows hold.
    pub(super) fn judge(
        &self,
        (state, held): (&StateStore, &mut PendingBaselines),
        (export, table, at): (&ExportConfig, &str, &Records),
        mappings: &[TypeMapping],
        catalog: &mut dyn Catalog,
    ) -> Result<Earlier> {
        let known = Known::of(state, held, at, mappings)?;
        let settled = self.settle(catalog, &known, mappings)?;
        settled.refuse_unlogged(&export.name, table)?;
        let columns = &settled.columns;
        let policy = export.on_schema_drift;
        check_from_cdc_mappings(state, at.told(), mappings, columns, policy, held)?;
        for (from, to) in &settled.renamed {
            log::info!(
                "cdc: export '{}': column `{from}` of table `{table}` is now `{to}`; the manifest \
                 says so and `rivet load` renames it in the warehouse",
                export.name
            );
        }
        settled.earlier()
    }

    /// Settle what the rows older than each column of `mappings` hold: what `known` recorded, for a new column the one value the source kept for them, and for a renamed, replaced or rewritten one what the catalog tells.
    pub(super) fn settle(
        &self,
        catalog: &mut dyn Catalog,
        known: &Known,
        mappings: &[TypeMapping],
    ) -> Result<Settled> {
        let relation = TableName::written(self.relation);
        let recorded = known.columns.as_deref().unwrap_or_default();
        let marks = match &self.marks {
            Some(told) => told.clone(),
            None => catalog.column_marks(relation)?,
        };
        let Numbered { was, marks, filled } = numbered(recorded, marks, self.alters, self.types)?;
        let mut columns = marked(delivered_columns(mappings), marks);
        let moves = known.moves_from(&was, &columns);
        for c in &mut columns {
            let before = moves.name_before(&c.name);
            c.fill = before.and_then(|name| known.fill_of(name));
        }
        let (renamed, stale) = self.sort(known, &moves, &columns);
        let added = &moves.added;
        if added.is_empty() || seeded!("cdc-added-column-filled-unseen", true, false) {
            return Ok(Settled {
                columns,
                renamed,
                unknown: Vec::new(),
                stale,
            });
        }
        let under_grants = self.config.source.columns_from_grants();
        let blind = seeded!("cdc-value-of-an-added-column-forgotten", true, false);
        let since = Since {
            rewritten: !blind && !rows_stand(&was, &columns),
            filled: if blind { &[] } else { &filled },
        };
        let filled = catalog.filled_without_a_change(relation, added, under_grants, since)?;
        let lands = !under_grants
            && known.only_appended(&columns, &moves)
            && self
                .warehouse
                .is_none_or(|warehouse| warehouse.fills_an_added_column());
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
        Ok(Settled {
            columns,
            renamed,
            unknown,
            stale,
        })
    }

    /// The renames of `moves` a load carries, and the columns nothing after this run would correct.
    fn sort(&self, known: &Known, moves: &Moves, columns: &[SchemaColumn]) -> Sorted {
        let carried = self
            .warehouse
            .is_none_or(|warehouse| warehouse.renames_a_column())
            || seeded!("cdc-rename-passes-where-no-load-carries-it", true, false);
        let of = |names: &[String], why: Stale| -> Vec<(String, Stale)> {
            names.iter().map(|name| (name.clone(), why)).collect()
        };
        let mut stale = of(&moves.replaced, Stale::Replaced);
        stale.extend(of(&moves.unproven, Stale::Unproven));
        let silent = |name: &&String| {
            let now = columns.iter().find(|c| c.name == **name);
            let before = moves.name_before(name).and_then(|name| known.column(name));
            let (Some(before), Some(now)) = (before, now) else {
                return false;
            };
            match self.warehouse {
                Some(warehouse) => !warehouse.stops_at_a_retype(&before.data_type, &now.data_type),
                None => before.data_type == now.data_type,
            }
        };
        let rewritten: Vec<String> = moves.rewritten.iter().filter(silent).cloned().collect();
        stale.extend(of(&rewritten, Stale::Rewritten));
        if carried {
            return (moves.renamed.clone(), stale);
        }
        let renamed: Vec<String> = moves.renamed.iter().map(|(_, to)| to.clone()).collect();
        stale.extend(of(&renamed, Stale::Renamed));
        (Vec::new(), stale)
    }
}

/// Whether the rows of the columns `now` are in the file the ones of `was` were recorded with.
fn rows_stand(was: &[SchemaColumn], now: &[SchemaColumn]) -> bool {
    let rows = |of: &[SchemaColumn]| of.iter().find_map(|c| Some(c.mark.as_ref()?.rows.clone()));
    rows(was).is_some_and(|before| rows(now) == Some(before))
}

/// `columns`, each with its mark in `marks`; one without a number is given its place.
fn marked(mut columns: Vec<SchemaColumn>, marks: Vec<ColumnMark>) -> Vec<SchemaColumn> {
    for (place, mark) in (1..).zip(marks) {
        if let Some(column) = columns.iter_mut().find(|c| c.name == mark.column) {
            column.mark = Some(CatalogMark {
                number: mark.number.unwrap_or(place),
                definition: mark.definition,
                rows: mark.rows,
                signs: mark.signs,
            });
        }
    }
    columns
}

/// `cell` as the state keeps it; `None` for one JSON has no number for.
fn as_stored(cell: &RivetValue) -> Option<serde_json::Value> {
    let stored = serde_json::to_value(cell).ok()?;
    let read: RivetValue = serde_json::from_value(stored.clone()).ok()?;
    (read == *cell).then_some(stored)
}

impl Settled {
    /// Refuse to read on when a column holds values in earlier rows that nobody can tell the stream.
    pub(super) fn refuse_unlogged(&self, export: &str, table: &str) -> Result<()> {
        if !self.unknown.is_empty() {
            return Err(self.added_refusal(export, table));
        }
        if self.stale.is_empty() || seeded!("cdc-stale-column-read-on", true, false) {
            return Ok(());
        }
        Err(self.stale_refusal(export, table))
    }

    /// The refusal of the columns another one replaced, the server rewrote, or a load cannot rename.
    fn stale_refusal(&self, export: &str, table: &str) -> anyhow::Error {
        let what: Vec<String> = self
            .stale
            .iter()
            .map(|(column, why)| format!("column `{column}` {}", why.what()))
            .collect();
        crate::error::coded(
            codes::SOURCE_CDC_COLUMN_NOT_LOGGED,
            format!(
                "cdc: export '{export}': table `{table}` changed since this stream last read it: {}. \
                 The server logs no change of a row for that, so the rows already delivered would \
                 keep what they hold now while the source holds something else. Nothing past the \
                 last delivered change was acknowledged. If what those rows hold is right (the new \
                 values equal the old ones, or the old rows do not matter), run `rivet state accept \
                 -c <config> --export {export}` and the stream goes on; a row changed in the source after \
                 that arrives as it is now. Otherwise read the rows again. {} Or the whole stream: {}",
                what.join("; "),
                crate::source::cdc::checkpoint_identity::RECOVER_ONE_TABLE,
                crate::source::cdc::checkpoint_identity::RECOVER
            ),
        )
    }

    /// The refusal of added columns whose earlier rows hold values nobody can tell.
    fn added_refusal(&self, export: &str, table: &str) -> anyhow::Error {
        crate::error::coded(
            codes::SOURCE_CDC_COLUMN_NOT_LOGGED,
            format!(
                "cdc: export '{export}': table `{table}` has column(s) {} this stream has not read before, and \
                 the server fills them by itself (a default, NOT NULL, an identity or a generated \
                 value). It logs no change for the rows that were there before, and rivet cannot \
                 prove one value they all hold (or its login may not read it: that takes PROCESS on MySQL and \
                 SELECT on sys.ecol$ on Oracle), so they would stay NULL in the destination while the \
                 source holds a value. Nothing past the last delivered change was acknowledged. \
                 If NULL in those rows is right (the column was added empty and filled by UPDATE, or \
                 the old rows do not matter), run `rivet state accept -c <config> --export {export}` \
                 and the stream goes on; a row changed in the source after that arrives with its value. \
                 Otherwise read the rows again. {} Or the whole stream: {}",
                self.unknown.join(", "),
                crate::source::cdc::checkpoint_identity::RECOVER_ONE_TABLE,
                crate::source::cdc::checkpoint_identity::RECOVER
            ),
        )
    }

    /// What accepting the columns of `table` means for the rows delivered before, one line per kind.
    fn accepted(&self, table: &str) -> Vec<String> {
        let mut said = Vec::new();
        if !self.unknown.is_empty() {
            said.push(format!(
                "the stream goes on with the new column(s) {} of `{table}`, NULL in every row not \
                 changed since they were added",
                self.unknown.join(", ")
            ));
        }
        if !self.stale.is_empty() {
            let columns: Vec<&str> = self.stale.iter().map(|(c, _)| c.as_str()).collect();
            said.push(format!(
                "the stream goes on with the column(s) {} of `{table}` as they are now, and every \
                 row not changed since keeps what it held",
                columns.join(", ")
            ));
        }
        said
    }

    /// The cells the stream reads in rows older than their columns, and the renames since it last read the table.
    pub(super) fn earlier(&self) -> Result<Earlier> {
        let filled = |c: &SchemaColumn| c.fill.clone().map(|fill| (c.name.clone(), fill));
        let held = self
            .columns
            .iter()
            .filter_map(filled)
            .map(|(name, fill)| {
                Ok((
                    name,
                    serde_json::from_value(fill).or_code(&codes::STATE_RECORD_UNREADABLE)?,
                ))
            })
            .collect::<Result<_>>()?;
        let renamed = self.renamed.iter().map(|(from, to)| ColumnRename {
            from: from.clone(),
            to: to.clone(),
            parts_before: None,
        });
        Ok(Earlier {
            held,
            renamed: renamed.collect(),
        })
    }
}

/// The state's keys for the columns of one captured table.
pub(super) struct Records {
    /// What the stream last read, for the rows at its destination.
    pub(super) streamed: String,
    /// What a release up to 0.34.0 recorded of the stream, whatever its destination.
    by_name: String,
    /// The baseline leg's columns, copied when the leg ended.
    leg: String,
    /// What the leg's own run records them under.
    leg_name: String,
    /// The marks the columns had right before the baseline was read.
    marks: String,
}

impl Records {
    /// The keys of `table` for the stream of `export`: two exports of one name on a shared state hold rows of their own.
    pub(super) fn of(export: &ExportConfig, table: &str) -> Self {
        let place = seeded!(
            "cdc-marks-shared-by-name",
            String::new(),
            export.destination.state_key()
        );
        let by_name = cdc_drift_key(&export.name, table, export.tables.is_some());
        let leg = crate::manifest::snapshot_leg_name(&export.name, table);
        Self {
            streamed: format!("{by_name}#streamed {place}"),
            marks: format!("{leg}#marks {place}"),
            by_name,
            leg: format!("{leg}#baseline {place}"),
            leg_name: leg,
        }
    }

    /// The key of the stream's record and the name a message gives the stream.
    fn told(&self) -> (&str, &str) {
        (&self.streamed, &self.by_name)
    }
}

/// Keep `marks`, read before the baseline `at` its keys, for the first run of the stream after it; what is kept already is not written again.
pub(super) fn keep_baseline_marks(
    state: &StateStore,
    at: &Records,
    marks: &[ColumnMark],
) -> Result<()> {
    let named = marks.iter().map(|mark| SchemaColumn {
        name: mark.column.clone(),
        data_type: String::new(),
        fill: None,
        mark: None,
    });
    let columns = marked(named.collect(), marks.to_vec());
    if state
        .schemas()
        .get_stored_schema(&at.marks)?
        .unwrap_or_default()
        == columns
    {
        return Ok(());
    }
    state.schemas().store_schema(&at.marks, &columns)
}

/// Keep the columns of the baseline leg just ended, as its run `held` them, for the first run of the stream after it.
pub(super) fn keep_baseline_columns(
    state: &StateStore,
    at: &Records,
    held: &PendingBaselines,
) -> Result<()> {
    match held.effective(state, &at.leg_name)? {
        Some(columns) => state.schemas().store_schema(&at.leg, &columns),
        None => Ok(()),
    }
}

/// Forget which columns the stream of `table` last read: the baseline just taken holds every column the table has.
pub(super) fn forget_streamed_columns(state: &StateStore, at: &Records) -> Result<()> {
    state.schemas().forget_schema(&at.streamed)?;
    state.schemas().forget_schema(&at.by_name)
}

/// The columns a captured table had when the stream last read it or, before its first run, when its baseline was taken.
#[derive(Default)]
pub(super) struct Known {
    columns: Option<Vec<SchemaColumn>>,
    streamed: bool,
}

impl Known {
    /// What `state` and the run's own `pending` baselines hold `at` the keys of a table, labels an older rivet stored brought up to date.
    pub(super) fn of(
        state: &StateStore,
        pending: &mut PendingBaselines,
        at: &Records,
        mappings: &[TypeMapping],
    ) -> Result<Self> {
        let key = &at.streamed;
        if pending.effective(state, key)?.is_none()
            && let Some(columns) = state.schemas().get_stored_schema(&at.by_name)?
        {
            pending.set(key, columns);
        }
        migrate_baseline(state, pending, key, mappings, BaselineOf::Written);
        if let Some(columns) = pending.effective(state, key)? {
            return Ok(Self {
                columns: Some(columns),
                streamed: true,
            });
        }
        let mut columns = state.schemas().get_stored_schema(&at.leg)?;
        if columns.is_none() {
            columns = state.schemas().get_stored_schema(&at.leg_name)?;
        }
        let marks = state.schemas().get_stored_schema(&at.marks)?;
        for column in columns.iter_mut().flatten() {
            let of_marks = marks.iter().flatten().find(|m| m.name == column.name);
            column.mark = of_marks.and_then(|m| m.mark.clone());
        }
        Ok(Self {
            columns,
            streamed: false,
        })
    }

    /// What became of these columns, numbered as `was`, by `now`; nothing when none was recorded.
    fn moves_from(&self, was: &[SchemaColumn], now: &[SchemaColumn]) -> Moves {
        let known = self.columns.as_ref();
        known.map_or_else(Moves::default, |_| Moves::between(was, now))
    }

    /// The column recorded under `name`.
    fn column(&self, name: &str) -> Option<&SchemaColumn> {
        self.columns.iter().flatten().find(|c| c.name == name)
    }

    /// The value the rows older than `column` hold, as recorded when it was new.
    fn fill_of(&self, column: &str) -> Option<serde_json::Value> {
        self.column(column)?.fill.clone()
    }

    /// Whether `now` is what was recorded, renamed columns under their names now, with new columns after it: one shown again in its old place holds values of its own in rows the log told of.
    fn only_appended(&self, now: &[SchemaColumn], moves: &Moves) -> bool {
        let known = self.columns.as_deref().unwrap_or_default();
        let mut head: Vec<&str> = now
            .iter()
            .take(known.len())
            .map(|c| moves.name_before(&c.name).unwrap_or_default())
            .collect();
        let mut was: Vec<&str> = known.iter().map(|c| c.name.as_str()).collect();
        head.sort_unstable();
        was.sort_unstable();
        head == was
    }

    /// These columns with the `taken` ones of `now` in place of what they were; all of `now` when the stream has not read the table yet.
    fn with(self, taken: &[String], now: Vec<SchemaColumn>) -> Vec<SchemaColumn> {
        match self.columns {
            Some(mut known) if self.streamed => {
                mark_bystanders(&mut known, &now);
                for column in now.into_iter().filter(|c| taken.contains(&c.name)) {
                    known.retain(|k| k.name != column.name && !same_column(k, &column));
                    known.push(column);
                }
                known
            }
            Some(_) | None => now,
        }
    }
}

/// One captured table as the next run will find it.
struct Ahead {
    label: String,
    at: Records,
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
        if let Some(known) = self.known.columns.clone().filter(|_| self.known.streamed) {
            held.set(&self.at.streamed, known);
        }
        let columns = &self.settled.columns;
        match policy {
            SchemaDriftPolicy::Warn | SchemaDriftPolicy::Continue => Ok(()),
            SchemaDriftPolicy::Fail => check_from_cdc_mappings(
                state,
                self.at.told(),
                &self.mappings,
                columns,
                policy,
                &mut held,
            ),
        }
    }
}

/// A stream with a saved position and a baseline.
const RAN_BEFORE: PriorRun = PriorRun {
    checkpoint: true,
    snapshot: true,
};

/// The refusal of a captured table the log says was removed, as `check` gives it, else `later`.
pub(super) fn removed_or(stream: Stream<'_>, later: anyhow::Error) -> anyhow::Error {
    let removed = at_the_anchor(stream, RAN_BEFORE, None, |engine, at| {
        engine.refuse_a_removed_cdc_table(at)
    });
    removed.err().unwrap_or(later)
}

/// The statements that altered the columns of `relation` after the position `stream` saved.
pub(super) fn logged_alters(stream: Stream<'_>, relation: &str) -> Result<Vec<ColumnAlter>> {
    let mut alters = Vec::new();
    at_the_anchor(stream, RAN_BEFORE, None, |engine, at| {
        alters = engine.logged_alters(at, TableName::written(relation))?;
        Ok(())
    })?;
    Ok(alters)
}

/// Ask `each` about every captured table of `export` whose baseline is not in `pending`, as the source has it now; about none when no run read one before.
fn look_ahead(
    stream: Stream<'_>,
    state: &StateStore,
    pending: &[usize],
    mut each: impl FnMut(Ahead) -> Result<()>,
) -> Result<()> {
    let Stream {
        engines,
        config,
        export,
        ..
    } = stream;
    let (tables, multi) = cdc_tables(export)?;
    let mut read_before = false;
    for table in &tables {
        let at = Records::of(export, table);
        for key in [&at.streamed, &at.by_name, &at.leg, &at.leg_name] {
            read_before |= state.schemas().get_stored_schema(key)?.is_some();
        }
    }
    if !read_before {
        return Ok(());
    }
    let targets = snapshot_targets(stream, &tables, multi)?;
    let grants = resolve_grants(stream)?;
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
        let at = Records::of(export, &target.label);
        let known = Known::of(state, &mut held, &at, &mappings)?;
        let asked = Asked {
            config,
            relation: &target.read,
            overrides: &of_table,
            alters: &|| logged_alters(stream, &target.read),
            types: open.types(),
            warehouse: stream.warehouses.of_config(config),
            marks: None,
        };
        let settled = asked.settle(resolver.source().catalog(), &known, &mappings)?;
        each(Ahead {
            label: target.label,
            at,
            mappings,
            known,
            settled,
        })?;
    }
    Ok(())
}

/// Refuse what the next run of `stream` would, for every table whose baseline is not in `pending`; writes nothing.
pub(super) fn refuse_ahead(
    stream: Stream<'_>,
    state: &StateStore,
    pending: &[usize],
) -> Result<()> {
    let refuse = |t: Ahead| t.refuse(stream.export, state);
    seeded!(
        "check-skips-the-stream-drift",
        Ok(()),
        look_ahead(stream, state, pending, refuse)
    )
}

/// Take the columns a run of `stream` would refuse as known, their earlier rows left NULL; what was taken, or `None`.
pub(super) fn accept(stream: Stream<'_>, state: &StateStore) -> Result<Option<String>> {
    let mut taken = Vec::new();
    look_ahead(stream, state, &[], |t| {
        let accepted = t.settled.accepted(&t.label);
        if accepted.is_empty() {
            return Ok(());
        }
        let Settled {
            columns,
            unknown,
            stale,
            renamed: _,
        } = t.settled;
        let names: Vec<String> = unknown
            .into_iter()
            .chain(stale.into_iter().map(|(column, _)| column))
            .collect();
        state
            .schemas()
            .store_schema(&t.at.streamed, &t.known.with(&names, columns))?;
        taken.extend(accepted);
        Ok(())
    })?;
    Ok((!taken.is_empty()).then(|| taken.join("; ")))
}

#[cfg(test)]
mod tests {
    use crate::config::{Config, ExportConfig, SchemaDriftPolicy};
    use crate::manifest::ColumnRename;
    use crate::pipeline::cdc_added::keep_baseline_columns;
    use crate::pipeline::cdc_added::{
        Ahead, Asked, Known, Records, Settled, forget_streamed_columns, keep_baseline_marks,
        marked, refuse_ahead, removed_or, rows_stand,
    };
    use crate::pipeline::cdc_admission::Stream;
    use crate::pipeline::cdc_job::cdc_drift_key;
    use crate::pipeline::schema_drift::delivered_columns;
    use crate::source::catalog::scripted::ScriptedCatalog;
    use crate::source::catalog::{ColumnAlter, ColumnMark};
    use crate::source::cdc::value::RivetValue;
    use crate::state::{PendingBaselines, SchemaColumn, StateStore};
    use crate::types::{ColumnOverrides, EngineTypes, RivetType, TypeMapping};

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
            mark: None,
        }
    }

    fn known(state: &StateStore, now: &[TypeMapping]) -> Known {
        let mut pending = PendingBaselines::default();
        Known::of(state, &mut pending, &at("t"), now).unwrap()
    }

    /// An export of `t` alone that writes to `path`.
    fn export_to(path: &str) -> ExportConfig {
        let yaml = format!(
            "source: {{type: postgres, url: 'postgresql://h/d'}}\nexports: [{{name: e, table: t, \
             format: parquet, destination: {{type: local, path: {path}}}}}]\n"
        );
        Config::from_yaml(&yaml).unwrap().exports.remove(0)
    }

    /// The keys of `table` for the stream every test here runs.
    fn at(table: &str) -> Records {
        Records::of(&export_to("/tmp/x"), table)
    }

    /// The columns a baseline leg ended with are kept for its own stream, over what another config's leg of the name records later.
    #[test]
    fn a_baseline_leg_leaves_its_columns_to_its_own_stream() {
        let state = StateStore::open_in_memory().unwrap();
        let mut held = PendingBaselines::of("pg/a", "/tmp/x");
        keep_baseline_columns(&state, &at("t"), &held).unwrap();
        assert!(known(&state, &[]).columns.is_none());
        held.set(&at("t").leg_name, vec![col("id")]);
        keep_baseline_columns(&state, &at("t"), &held).unwrap();
        let other = [col("id"), col("x")];
        state
            .schemas()
            .store_schema(&at("t").leg_name, &other)
            .unwrap();
        assert_eq!(known(&state, &[]).columns, Some(vec![col("id")]));
    }

    /// The stream's own columns answer first, the baseline leg's before a first run, and with neither no column is new.
    #[test]
    fn a_column_is_new_against_the_stream_then_its_baseline_and_never_against_nothing() {
        let state = StateStore::open_in_memory().unwrap();
        let now = ["id", "b", "c"].map(mapping);
        let new = |state: &StateStore| {
            let known = known(state, &now);
            known
                .moves_from(
                    known.columns.as_deref().unwrap_or_default(),
                    &delivered_columns(&now),
                )
                .added
        };
        assert!(new(&state).is_empty());
        let leg = crate::manifest::snapshot_leg_name("e", "t");
        state.schemas().store_schema(&leg, &[col("id")]).unwrap();
        assert_eq!(new(&state), ["b", "c"]);
        state
            .schemas()
            .store_schema(&at("t").streamed, &[col("id"), col("b")])
            .unwrap();
        assert_eq!(new(&state), ["c"]);
        forget_streamed_columns(&state, &at("t")).unwrap();
        assert_eq!(new(&state), ["b", "c"]);
    }

    /// What is accepted joins the stream's columns alone, so another new one is still drift; before a first run every column does.
    #[test]
    fn an_accepted_column_joins_the_ones_the_stream_has() {
        let state = StateStore::open_in_memory().unwrap();
        let now = ["id", "b", "c"].map(mapping);
        let taken = ["b".to_string()];
        let leg = crate::manifest::snapshot_leg_name("e", "t");
        state.schemas().store_schema(&leg, &[col("id")]).unwrap();
        let first = known(&state, &now).with(&taken, delivered_columns(&now));
        assert_eq!(first, ["id", "b", "c"].map(col));
        state
            .schemas()
            .store_schema(&at("t").streamed, &[col("id")])
            .unwrap();
        let later = known(&state, &now).with(&taken, delivered_columns(&now));
        assert_eq!(later, ["id", "b"].map(col));
    }

    /// A stream no run read before is asked nothing; a record that cannot be read is refused before a source is opened, and a removed table is told before what became of its columns.
    #[test]
    fn an_unreadable_record_is_refused_ahead_of_the_run() {
        let config = Config::from_yaml(
            "source: {type: postgres, url: 'postgresql://h/d'}\nexports: [{name: e, table: t, mode: cdc, \
             format: parquet, cdc: {slot: s, checkpoint: ./ck}, destination: {type: local, path: /tmp/x}}]\n",
        )
        .unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let stream = Stream::alone(
            crate::pipeline::TEST_ASSEMBLY,
            &config,
            &config.exports[0],
            "c.yaml",
        );
        let ahead = || refuse_ahead(stream, &state, &[]);
        ahead().unwrap();
        let later = removed_or(
            stream,
            anyhow::Error::uncoded(std::io::Error::other("late")),
        );
        assert_eq!(later.to_string(), "the test engine reads nothing");
        let key = cdc_drift_key("e", "t", false);
        state.schemas().store_schema(&key, &[col("id")]).unwrap();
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
                at: at("t"),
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
                Err(e) if refused => {
                    crate::error::assert_coded(&e, "RIVET_RUN_SCHEMA_DRIFT", 4);
                    assert!(format!("{e:#}").contains("for export 'e':"), "{e:#}");
                }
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
            alters: &|| Ok(Vec::new()),
            types: types(),
            warehouse: crate::pipeline::TEST_ASSEMBLY.warehouses.of_config(&config),
            marks: None,
        };
        let settled = asked.settle(&mut catalog, &known(state, now), now).unwrap();
        (settled, catalog.filled_reads)
    }

    /// The types of the test engine, which keeps a value only under the type it has.
    fn types() -> &'static dyn EngineTypes {
        (crate::pipeline::TEST_ENGINES.of)(crate::config::SourceType::Mysql).types()
    }

    fn streamed(columns: &[&str]) -> StateStore {
        let state = StateStore::open_in_memory().unwrap();
        let columns: Vec<_> = columns.iter().map(|c| col(c)).collect();
        state
            .schemas()
            .store_schema(&at("t").streamed, &columns)
            .unwrap();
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
            told.earlier().unwrap().held,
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
        assert!(untold.earlier().unwrap().held.is_empty());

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
        state
            .schemas()
            .store_schema(&at("t").streamed, &first.columns)
            .unwrap();
        let (later, reads) = settled(&state, &now, &[("b", Some(RivetValue::Int(9)))], "", &none);
        assert_eq!(later.earlier().unwrap().held, first.earlier().unwrap().held);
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
        state.schemas().store_schema(&leg, &[col("id")]).unwrap();
        let now = ["id", "b", "c"].map(mapping);
        let told = [("b", Some(RivetValue::Int(7))), ("c", None)];
        let (settled, _) = settled(&state, &now, &told, "", &ColumnOverrides::new());
        let taken = known(&state, &now).with(&settled.unknown, settled.columns);
        let fills: Vec<bool> = taken.iter().map(|c| c.fill.is_some()).collect();
        assert_eq!(fills, [false, true, false]);
    }

    /// The columns the stream read, each with its number; `w` was edited in `definition` over the rows `rows`.
    fn streamed_as(columns: &[(&str, i64)], definition: &str, rows: &str) -> StateStore {
        let state = StateStore::open_in_memory().unwrap();
        let marks: Vec<_> = columns.iter().map(|c| mark(*c, definition, rows)).collect();
        let columns = columns.iter().map(|(name, _)| col(name)).collect();
        state
            .schemas()
            .store_schema(&at("t").streamed, &marked(columns, marks))
            .unwrap();
        state
    }

    fn mark((column, number): (&str, i64), definition: &str, rows: &str) -> ColumnMark {
        ColumnMark {
            column: column.into(),
            number: (number != 0).then_some(number),
            definition: definition.into(),
            rows: rows.into(),
            signs: None,
        }
    }

    /// The columns `marks` settled over `state` for a load into `load`, if any.
    fn settled_marks(
        state: &StateStore,
        marks: &[(&str, i64, &str, &str)],
        load: &str,
    ) -> (Known, Settled) {
        settled_after(state, marks, load, &[])
    }

    /// [`settled_marks`] where the log since the last run holds `alters`.
    fn settled_after(
        state: &StateStore,
        marks: &[(&str, i64, &str, &str)],
        load: &str,
        alters: &[ColumnAlter],
    ) -> (Known, Settled) {
        let yaml = format!(
            "source: {{type: postgres, url: 'postgresql://h/d'}}\n{load}exports: \
             [{{name: e, table: t, format: parquet, destination: {{type: local, path: /tmp/x}}}}]\n"
        );
        let config = Config::from_yaml(&yaml).unwrap();
        let now: Vec<_> = marks.iter().map(|m| mapping(m.0)).collect();
        let asked = Asked {
            config: &config,
            relation: "s.t",
            overrides: &ColumnOverrides::new(),
            alters: &|| Ok(alters.to_vec()),
            types: types(),
            warehouse: crate::pipeline::TEST_ASSEMBLY.warehouses.of_config(&config),
            marks: None,
        };
        let mut catalog = ScriptedCatalog::default().marks(marks).held("held");
        let known = known(state, &now);
        let settled = asked.settle(&mut catalog, &known, &now).unwrap();
        (known, settled)
    }

    /// The code and the words a refusal of `settled` ends with, or none.
    fn said(settled: &Settled) -> Option<String> {
        let refused = settled.refuse_unlogged("e", "t").err()?;
        assert_eq!(
            crate::error::error_code(&refused),
            Some("RIVET_SOURCE_CDC_COLUMN_NOT_LOGGED")
        );
        Some(format!("{refused:#}"))
    }

    const CLICKHOUSE: &str = "load: {target: clickhouse, url: 'http://127.0.0.1:8123', database: d, user: u, password_env: P}\n";
    const BIGQUERY: &str = "load: {target: bigquery, project: p, dataset: d}\n";
    const SNOWFLAKE: &str = "load: {target: snowflake, account: a, database: d, schema: s, warehouse: w, user: u, private_key_path: /k, storage_integration: i}\n";

    /// A rename is told to the load that carries it, and stops the stream before the one that does not.
    #[test]
    fn a_rename_is_stated_and_refused_only_where_no_load_carries_it() {
        let state = streamed_as(&[("id", 1), ("w", 2)], "1", "a");
        let now = [("id", 1, "1", "a"), ("x", 2, "2", "a")];
        for load in ["", CLICKHOUSE, BIGQUERY] {
            let (_, settled) = settled_marks(&state, &now, load);
            assert_eq!(said(&settled), None, "{load}");
            let renamed = settled.earlier().unwrap().renamed;
            let want = ColumnRename {
                from: "w".into(),
                to: "x".into(),
                parts_before: None,
            };
            assert_eq!(renamed, [want], "{load}");
        }
        let (known, settled) = settled_marks(&state, &now, SNOWFLAKE);
        let refused = said(&settled).unwrap();
        assert!(refused.contains("column `x` was renamed"), "{refused}");
        assert!(settled.earlier().unwrap().renamed.is_empty());
        let kept = known.with(&["x".into()], settled.columns);
        let names: Vec<_> = kept.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(
            names,
            ["id", "x"],
            "the old name goes with the accepted one"
        );
    }

    /// The value told for a column stays with it under its new name.
    #[test]
    fn a_renamed_column_keeps_its_told_value() {
        let state = streamed_as(&[("id", 1), ("w", 2)], "1", "a");
        let mut held = state
            .schemas()
            .get_stored_schema(&at("t").streamed)
            .unwrap()
            .unwrap();
        held[1].fill = Some(serde_json::to_value(RivetValue::Int(7)).unwrap());
        state
            .schemas()
            .store_schema(&at("t").streamed, &held)
            .unwrap();
        let now = [("id", 1, "1", "a"), ("x", 2, "2", "a")];
        let (_, settled) = settled_marks(&state, &now, "");
        let want = [("x".to_string(), RivetValue::Int(7))];
        assert_eq!(settled.earlier().unwrap().held, want);
    }

    /// A column under another one's name stops the stream until it is accepted, and then never again.
    #[test]
    fn a_replaced_column_stops_the_stream_until_it_is_accepted() {
        let state = streamed_as(&[("id", 1), ("w", 2)], "1", "a");
        let now = [("id", 1, "1", "a"), ("w", 3, "2", "a")];
        let (known, settled) = settled_marks(&state, &now, CLICKHOUSE);
        let refused = said(&settled).unwrap();
        assert!(
            refused.contains("under a name another column had"),
            "{refused}"
        );
        assert!(refused.contains("rivet state accept"), "{refused}");
        assert_eq!(settled.accepted("t").len(), 1);
        let kept = known.with(&["w".into()], settled.columns);
        state
            .schemas()
            .store_schema(&at("t").streamed, &kept)
            .unwrap();
        let (_, settled) = settled_marks(&state, &now, CLICKHOUSE);
        assert_eq!(said(&settled), None);
    }

    /// Rows written anew under an altered column stop the stream only where the load would not stop at the new type itself.
    #[test]
    fn a_rewritten_column_stops_the_stream_where_the_load_would_not() {
        for (was, load, stops) in [
            ("Int64", "", true),
            ("Int64", CLICKHOUSE, true),
            ("Int32", "", false),
            ("Int32", CLICKHOUSE, false),
            ("Int32", BIGQUERY, true),
            ("Int32", SNOWFLAKE, true),
        ] {
            let state = streamed_as(&[("id", 1), ("w", 2)], "1", "a");
            let mut held = state
                .schemas()
                .get_stored_schema(&at("t").streamed)
                .unwrap()
                .unwrap();
            held[1].data_type = was.into();
            state
                .schemas()
                .store_schema(&at("t").streamed, &held)
                .unwrap();
            let now = [("id", 1, "1", "b"), ("w", 2, "2", "b")];
            let (_, settled) = settled_marks(&state, &now, load);
            assert_eq!(said(&settled).is_some(), stops, "{was} {load}");
        }
        let state = streamed_as(&[("id", 1), ("w", 2)], "1", "a");
        let copied = [("id", 1, "1", "b"), ("w", 2, "1", "b")];
        assert_eq!(said(&settled_marks(&state, &copied, "").1), None);
    }

    /// Columns an earlier release recorded prove no rename, so a new name beside a missing one stops the stream once.
    #[test]
    fn a_new_name_beside_a_missing_one_stops_a_stream_recorded_without_numbers() {
        let state = streamed(&["id", "w"]);
        let now = [("id", 1, "1", "a"), ("x", 2, "2", "a")];
        let (known, settled) = settled_marks(&state, &now, CLICKHOUSE);
        let refused = said(&settled).unwrap();
        assert!(refused.contains("column `x` is new while"), "{refused}");
        let kept = known.with(&["x".into()], settled.columns);
        state
            .schemas()
            .store_schema(&at("t").streamed, &kept)
            .unwrap();
        let (_, settled) = settled_marks(&state, &now, CLICKHOUSE);
        assert_eq!(said(&settled), None, "the column accepted is known now");
    }

    /// A source that gives its columns no marks leaves no record of them; marks that changed replace the ones kept.
    #[test]
    fn baseline_marks_are_kept_only_where_there_is_something_new() {
        let state = StateStore::open_in_memory().unwrap();
        let kept = || {
            let columns = state.schemas().get_stored_schema(&at("t").marks);
            columns.unwrap().map(|c| c.len())
        };
        keep_baseline_marks(&state, &at("t"), &[]).unwrap();
        assert_eq!(kept(), None);
        keep_baseline_marks(&state, &at("t"), &[mark(("id", 1), "1", "a")]).unwrap();
        assert_eq!(kept(), Some(1));
        keep_baseline_marks(&state, &at("t"), &[]).unwrap();
        assert_eq!(kept(), Some(0));
        let of_another = state.schemas().get_stored_schema(&at("u").marks);
        assert_eq!(of_another.unwrap(), None);
    }

    /// Two streams of one name on a shared state keep the columns of their own destination, and what a release up to 0.34.0 recorded by the name alone answers until a stream has its own.
    #[test]
    fn two_streams_of_one_name_keep_their_own_columns() {
        let state = StateStore::open_in_memory().unwrap();
        let (one, other) = (at("t"), Records::of(&export_to("/tmp/y"), "t"));
        let now = ["id", "b"].map(mapping);
        let read = |at: &Records| {
            let known = Known::of(&state, &mut PendingBaselines::default(), at, &now).unwrap();
            known.columns.map(|c| c.len())
        };
        state
            .schemas()
            .store_schema("e", &["id", "b", "c"].map(col))
            .unwrap();
        assert_eq!((read(&one), read(&other)), (Some(3), Some(3)));
        state
            .schemas()
            .store_schema(&one.streamed, &[col("id")])
            .unwrap();
        assert_eq!((read(&one), read(&other)), (Some(1), Some(3)));
        forget_streamed_columns(&state, &one).unwrap();
        assert_eq!((read(&one), read(&other)), (None, None));
        keep_baseline_marks(&state, &one, &[mark(("id", 1), "1", "a")]).unwrap();
        assert_eq!(
            state.schemas().get_stored_schema(&other.marks).unwrap(),
            None
        );
    }

    /// Before the stream's first run the marks kept with the baseline answer.
    #[test]
    fn a_rename_after_the_baseline_is_seen_by_the_first_run() {
        let state = StateStore::open_in_memory().unwrap();
        let leg = crate::manifest::snapshot_leg_name("e", "t");
        state
            .schemas()
            .store_schema(&leg, &["id", "w"].map(col))
            .unwrap();
        let marks = [mark(("id", 1), "1", "a"), mark(("w", 2), "1", "a")];
        keep_baseline_marks(&state, &at("t"), &marks).unwrap();
        let now = [("id", 1, "1", "a"), ("x", 2, "2", "a")];
        let (_, settled) = settled_marks(&state, &now, "");
        assert_eq!(settled.renamed, [("w".to_string(), "x".to_string())]);
    }

    /// An added column the log says was filled stops the stream where the catalog tells nothing of it, under the name it was given since.
    #[test]
    fn a_column_the_log_says_was_filled_stops_the_stream() {
        let state = streamed_as(&[("id", 1)], "int", "1");
        let alter = |filled: &[&str]| ColumnAlter {
            added: vec!["b".into(), "c".into()],
            filled: filled.iter().map(ToString::to_string).collect(),
            ..ColumnAlter::default()
        };
        let renamed = ColumnAlter {
            renamed: vec![("b".into(), "x".into())],
            ..ColumnAlter::default()
        };
        let now = [
            ("id", 0, "int", "2"),
            ("x", 0, "int", "2"),
            ("c", 0, "int", "2"),
        ];
        let (_, empty) = settled_after(&state, &now, "", &[alter(&[]), renamed.clone()]);
        assert!(empty.unknown.is_empty());
        let (_, filled) = settled_after(&state, &now, "", &[alter(&["b"]), renamed]);
        assert_eq!(filled.unknown, ["x"]);
    }

    /// The rows stand where the catalog names the file they were recorded in, and nothing recorded proves it.
    #[test]
    fn rows_stand_only_in_the_file_on_record() {
        let of = |rows: &str| marked(vec![col("id")], vec![mark(("id", 1), "int", rows)]);
        assert!(rows_stand(&of("1"), &of("1")));
        assert!(!rows_stand(&of("1"), &of("2")));
        assert!(!rows_stand(&[col("id")], &of("1")));
    }

    /// The catalog is told that the rows were written anew only where they were, and a value it then finds in an added column stops the stream.
    #[test]
    fn a_value_in_rows_written_anew_stops_the_stream() {
        let state = streamed_as(&[("id", 1)], "int", "1");
        for (rows, unknown) in [("1", &[][..]), ("2", &["held"][..])] {
            let now = [("id", 1, "int", rows), ("held", 2, "int", rows)];
            let (_, settled) = settled_marks(&state, &now, "");
            assert_eq!(settled.unknown, unknown, "rows in the file {rows}");
        }
    }

    /// A source without column numbers: the numbers given by the log are recorded, carry a rename over later runs, and tell a replaced column.
    #[test]
    fn a_source_without_column_numbers_is_followed_by_its_log() {
        let state = streamed(&["id", "w"]);
        let plain = [("id", 0, "int", "1"), ("w", 0, "text", "1")];
        let (known, settled) = settled_marks(&state, &plain, "");
        assert_eq!(said(&settled), None);
        state
            .schemas()
            .store_schema(&at("t").streamed, &known.with(&[], settled.columns))
            .unwrap();
        let renamed = ColumnAlter {
            renamed: vec![("w".into(), "x".into())],
            ..ColumnAlter::default()
        };
        let now = [("id", 0, "int", "2"), ("x", 0, "text", "2")];
        let (_, after) = settled_after(&state, &now, "", &[renamed]);
        assert_eq!(after.renamed, [("w".to_string(), "x".to_string())]);
        let replaced = ColumnAlter {
            dropped: vec!["w".into()],
            added: vec!["w".into()],
            ..ColumnAlter::default()
        };
        let now = [("id", 0, "int", "2"), ("w", 0, "text", "2")];
        let (known, after) = settled_after(&state, &now, "", std::slice::from_ref(&replaced));
        assert!(
            said(&after)
                .unwrap()
                .contains("under a name another column had")
        );
        let kept = known.with(&["w".into()], after.columns);
        state
            .schemas()
            .store_schema(&at("t").streamed, &kept)
            .unwrap();
        let (_, again) = settled_after(&state, &now, "", std::slice::from_ref(&replaced));
        assert_eq!(said(&again), None, "what was accepted stays accepted");
    }
}
