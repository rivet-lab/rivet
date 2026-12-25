//! A column added to a captured table whose earlier rows hold values the log never carried.

use super::cdc::CaptureMeta;
use super::cdc_job::{cdc_drift_key, cdc_tables, resolve_grants, snapshot_targets};
use super::schema_drift::{AbsentColumns, delivered_columns, migrate_baseline};
use crate::config::{Config, ExportConfig};
use crate::error::Result;
use crate::source::catalog::Catalog;
use crate::source::engine_interface::Engines;
use crate::sql::TableName;
use crate::state::{PendingBaselines, SchemaColumn, StateStore};
use crate::types::TypeMapping;

/// Refuse to read on when a column among `added` may hold a value in rows the log has no change for.
pub(super) fn refuse_unlogged(
    catalog: &mut dyn Catalog,
    export: &str,
    table: &str,
    relation: &str,
    under_grants: bool,
    added: &[String],
) -> Result<()> {
    if added.is_empty() || seeded!("cdc-added-column-filled-unseen", true, false) {
        return Ok(());
    }
    let filled =
        catalog.filled_without_a_change(TableName::written(relation), added, under_grants)?;
    if filled.is_empty() {
        return Ok(());
    }
    Err(crate::error::coded(
        crate::error::codes::SOURCE_CDC_COLUMN_NOT_LOGGED,
        format!(
            "cdc: export '{export}': table `{table}` has column(s) {} this stream has not read before, and \
             the server fills them by itself (a default, NOT NULL, an identity or a generated \
             value). It logs no change for the rows that were there before, so they would stay \
             NULL in the destination while the source holds a value. Nothing past the last delivered change was acknowledged. \
             If NULL in those rows is right (the column was added empty and filled by UPDATE, or \
             the old rows do not matter), run `rivet state accept -c <config> --export {export}` \
             and the stream goes on. Otherwise: {}",
            filled.join(", "),
            crate::source::cdc::checkpoint_identity::RECOVER
        ),
    ))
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
        migrate_baseline(state, pending, key, mappings, AbsentColumns::Adopt);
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

    /// These columns with `taken` added; all of `mappings` when the stream has not read the table yet.
    fn with(self, taken: &[String], mappings: &[TypeMapping]) -> Vec<SchemaColumn> {
        let now = delivered_columns(mappings);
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
    relation: String,
    key: String,
    known: Known,
    mappings: Vec<TypeMapping>,
}

/// Ask `each` about every captured table of `export` whose baseline is not in `pending`, as the source has it now.
fn look_ahead(
    engines: Engines,
    config: &Config,
    export: &ExportConfig,
    state: &StateStore,
    pending: &[usize],
    mut each: impl FnMut(&mut dyn Catalog, Ahead) -> Result<()>,
) -> Result<()> {
    let (tables, multi) = cdc_tables(export)?;
    let targets = snapshot_targets(engines, config, export, &tables, multi)?;
    let grants = resolve_grants(engines, config, export)?;
    let declared = crate::config::effective_columns(export, &config.exports);
    let overrides = crate::plan::build::parse_column_overrides_pub(&declared, &export.name)?;
    let url = config.source.resolve_url()?;
    let open = (engines.of)(config.source.source_type);
    let tls = config.source.tls.as_ref();
    let meta = CaptureMeta::Open(open);
    let mut resolver = super::cdc::schema_resolver(engines, meta, open, url.expose(), tls)?;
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
        let ahead = Ahead {
            label: target.label,
            relation: target.read,
            key,
            known,
            mappings,
        };
        each(resolver.source().catalog(), ahead)?;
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
    look_ahead(engines, config, export, state, pending, |catalog, t| {
        let added = t.known.lacks(&t.mappings);
        let under_grants = config.source.columns_from_grants();
        refuse_unlogged(
            catalog,
            &export.name,
            &t.label,
            &t.relation,
            under_grants,
            &added,
        )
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
    look_ahead(engines, config, export, state, &[], |catalog, t| {
        let added = t.known.lacks(&t.mappings);
        let filled = catalog.filled_without_a_change(
            TableName::written(&t.relation),
            &added,
            config.source.columns_from_grants(),
        )?;
        if filled.is_empty() {
            return Ok(());
        }
        state.store_schema(&t.key, &t.known.with(&filled, &t.mappings))?;
        taken.push(format!("{} of `{}`", filled.join(", "), t.label));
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
        let first = known(&state, &now).with(&taken, &now);
        assert_eq!(first, ["id", "b", "c"].map(col));
        state.store_schema("e/t", &[col("id")]).unwrap();
        let later = known(&state, &now).with(&taken, &now);
        assert_eq!(later, ["id", "b"].map(col));
    }

    /// A new column stops the stream only when the source fills it, and the source is not asked when none is new.
    #[test]
    fn only_a_new_column_the_source_fills_is_refused() {
        let mut catalog = ScriptedCatalog::default().filled(&["b"]);
        let mut asked = |added: &[&str]| {
            let added: Vec<String> = added.iter().map(ToString::to_string).collect();
            refuse_unlogged(&mut catalog, "e", "t", "s.t", false, &added)
        };
        asked(&[]).unwrap();
        asked(&["c"]).unwrap();
        let refused = asked(&["b", "c"]).unwrap_err();
        assert_eq!(
            crate::error::error_code(&refused),
            Some("RIVET_SOURCE_CDC_COLUMN_NOT_LOGGED")
        );
        let said = format!("{refused:#}");
        assert!(said.contains("table `t` has column(s) b this"), "{said}");
        assert_eq!(catalog.filled_reads, 2);
    }
}
