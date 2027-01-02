use std::collections::BTreeMap;
use std::path::Path;

use crate::config::capability::EngineCapabilities as _;
use crate::config::{Config, ExportConfig, SourceConfig, SourceType};
use crate::error::Result;
use crate::load::target::Warehouses;
use crate::pipeline::summary::RunSummary;
use crate::source::engine_interface::NothingKept;
use crate::state::{LoadSpecColumn, StateStore};
use crate::types::{ColumnOverrides, RivetType, TimeUnit, TypeMapping};

/// What a recorded time column holds, as a `columns:` declaration tells it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Clock {
    Time,
    Naive,
    Zoned,
}

/// The two units a release may have recorded a time column at.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum KeptUnit {
    Micros,
    Nanos,
}

impl KeptUnit {
    /// The unit as a message says it.
    fn plural(self) -> &'static str {
        match self {
            KeptUnit::Micros => "microseconds",
            KeptUnit::Nanos => "nanoseconds",
        }
    }

    /// The other unit.
    fn other(self) -> Self {
        match self {
            KeptUnit::Micros => KeptUnit::Nanos,
            KeptUnit::Nanos => KeptUnit::Micros,
        }
    }
}

/// What an earlier run recorded a column as, where this release may deliver it otherwise.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Was {
    /// A time at one of the two units.
    Time(Clock, KeptUnit),
    /// The text of an array this release delivers as a list.
    Text,
}

impl Was {
    /// How the recorded column was loaded, as a message says it.
    fn recorded(self) -> String {
        match self {
            Was::Time(_, unit) => format!("at {}", unit.plural()),
            Was::Text => "as text".into(),
        }
    }

    /// How the column is delivered now, as a message says it.
    fn delivered(self) -> String {
        match self {
            Was::Time(_, unit) => format!("at {}", unit.other().plural()),
            Was::Text => "as a list".into(),
        }
    }

    /// Whether a column now delivered as `now` is one this release re-typed from the recorded form.
    fn became(self, now: &TypeMapping) -> bool {
        match self {
            Was::Time(was, unit) => clock_of(&now.rivet_type).is_some_and(|(clock, now)| {
                now == unit.other() && (clock == Clock::Time) == (was == Clock::Time)
            }),
            Was::Text => matches!(now.arrow_type, Some(arrow::datatypes::DataType::List(_))),
        }
    }
}

/// What `column`, recorded by an earlier run over `source`, was where this release may deliver it otherwise; a time of day only ever gained nanoseconds.
fn was_of(source: SourceType, column: &LoadSpecColumn) -> Option<Was> {
    if source.once_loaded_as_text(&column.source_type) && column.rivet_type == RivetType::String {
        return Some(Was::Text);
    }
    clock_of(&column.rivet_type)
        .filter(|was| source.changed_time_units() && *was != (Clock::Time, KeptUnit::Nanos))
        .map(|(clock, unit)| Was::Time(clock, unit))
}

/// A column an earlier run recorded: its unit's table, its name and what it was.
struct Recorded {
    table: Option<String>,
    column: String,
    was: Was,
}

impl Recorded {
    /// The `columns:` key of this column.
    fn key(&self) -> String {
        match &self.table {
            Some(table) => format!(
                "{}.{}",
                table.rsplit('.').next().unwrap_or(table),
                self.column
            ),
            None => self.column.clone(),
        }
    }

    /// The `columns:` keyword that keeps the recorded form.
    fn declare(&self) -> &'static str {
        match self.was {
            Was::Time(Clock::Time, KeptUnit::Micros) => "time",
            Was::Time(Clock::Time, KeptUnit::Nanos) => "time_ns",
            Was::Time(Clock::Naive, KeptUnit::Micros) => "timestamp",
            Was::Time(Clock::Naive, KeptUnit::Nanos) => "timestamp_ns",
            Was::Time(Clock::Zoned, KeptUnit::Micros) => "timestamp_tz",
            Was::Time(Clock::Zoned, KeptUnit::Nanos) => "timestamp_tz_ns",
            Was::Text => "text",
        }
    }
}

/// Refuses, before anything is written, a run that delivers a column otherwise than an earlier release recorded it for a table that keeps it: a time at another unit, an array as a list.
pub(crate) fn refuse_recorded_unit(
    crate::pipeline::Assembly {
        engines,
        warehouses,
    }: crate::pipeline::Assembly,
    config: &Config,
    export: &ExportConfig,
    state: &StateStore,
    config_dir: &Path,
    params: Option<&BTreeMap<String, String>>,
    overrides: &ColumnOverrides,
) -> Result<()> {
    if export.snapshot_parent.is_some() || config.load.is_none() {
        return Ok(());
    }
    let units: Vec<Option<String>> = match export.multiplex_tables() {
        Some(tables) => tables.iter().cloned().map(Some).collect(),
        None => vec![None],
    };
    let mut recorded = recorded_units(
        &config.source,
        &recorded_as(export),
        units,
        state,
        overrides,
    )?;
    recorded.retain(|r| warehouse_keeps(warehouses, config, export, r.was));
    if recorded.is_empty() {
        return Ok(());
    }
    let probed = crate::plan::type_probe::capture_load_units(
        engines.of,
        config,
        export,
        overrides,
        config_dir,
        params,
        &NothingKept,
    )?;
    let changed: Vec<&Recorded> = recorded
        .iter()
        .filter(|r| {
            probed
                .iter()
                .any(|u| delivered_otherwise(r, u.table.as_deref(), &u.mappings))
        })
        .collect();
    if changed.is_empty() {
        return Ok(());
    }
    Err(unit_changed(&recorded_as(export), &changed))
}

/// Whether a probed unit now delivers the recorded column in the form this release gives it.
fn delivered_otherwise(recorded: &Recorded, table: Option<&str>, mappings: &[TypeMapping]) -> bool {
    table == recorded.table.as_deref()
        && mappings
            .iter()
            .any(|m| m.column_name == recorded.column && recorded.was.became(m))
}

/// What a time type holds and at which of the two recorded units; `None` for any other type or unit.
fn clock_of(rivet_type: &RivetType) -> Option<(Clock, KeptUnit)> {
    let (clock, unit) = match rivet_type {
        RivetType::Time { unit } => (Clock::Time, unit),
        RivetType::Timestamp {
            unit,
            timezone: None,
        } => (Clock::Naive, unit),
        RivetType::Timestamp {
            unit,
            timezone: Some(_),
        } => (Clock::Zoned, unit),
        RivetType::Bool
        | RivetType::Int16
        | RivetType::Int32
        | RivetType::Int64
        | RivetType::UInt64
        | RivetType::Float32
        | RivetType::Float64
        | RivetType::Decimal { .. }
        | RivetType::Date
        | RivetType::String
        | RivetType::Text
        | RivetType::Binary
        | RivetType::Json
        | RivetType::Uuid
        | RivetType::Enum
        | RivetType::Interval
        | RivetType::List { .. }
        | RivetType::Unsupported { .. } => return None,
    };
    match unit {
        TimeUnit::Microsecond => Some((clock, KeptUnit::Micros)),
        TimeUnit::Nanosecond => Some((clock, KeptUnit::Nanos)),
        TimeUnit::Second | TimeUnit::Millisecond => None,
    }
}

/// Whether the export loads into a warehouse table that cannot take, or would silently cut or mix, a column recorded as `was` and delivered otherwise.
fn warehouse_keeps(
    warehouses: Warehouses,
    config: &Config,
    export: &ExportConfig,
    was: Was,
) -> bool {
    use crate::plan::load_settings::LoadMode;
    let mode = crate::plan::load_settings::load_mode_of(config, export);
    warehouses
        .of_config(config)
        .is_some_and(|warehouse| match was {
            Was::Time(_, KeptUnit::Micros) => warehouse.keeps_column_types(mode),
            Was::Time(_, KeptUnit::Nanos) => seeded!(
                "recorded-nanoseconds-loaded-as-microseconds",
                false,
                mode != LoadMode::Full
            ),
            Was::Text => seeded!(
                "recorded-text-array-loaded-as-a-list",
                false,
                mode != LoadMode::Full || warehouse.keeps_column_types(mode)
            ),
        })
}

/// The columns of the export recorded in a form this release may change, without those `overrides` declares.
fn recorded_units(
    source_config: &SourceConfig,
    export_name: &str,
    units: Vec<Option<String>>,
    state: &StateStore,
    overrides: &ColumnOverrides,
) -> Result<Vec<Recorded>> {
    let configured = source_config.try_state_key().ok();
    let mut recorded = Vec::new();
    for unit_table in units {
        let source = state.load_specs().spec_source(
            configured.clone(),
            export_name,
            unit_table.as_deref(),
        )?;
        let Some(spec) =
            state
                .load_specs()
                .load_spec(export_name, unit_table.as_deref(), &source)?
        else {
            continue;
        };
        let declared = crate::types::overrides_for_unit(overrides, unit_table.as_deref());
        recorded.extend(spec.columns.into_iter().filter_map(|c| {
            let was = was_of(source_config.source_type, &c)?;
            (!declared.contains_key(&c.name)).then(|| Recorded {
                table: unit_table.clone(),
                column: c.name,
                was,
            })
        }));
    }
    Ok(recorded)
}

/// Passes `why` the config does not load unless a column recorded for a table that keeps its form is now delivered otherwise.
pub(crate) fn refuse_unchecked_unit(
    warehouses: Warehouses,
    (source, export_name): (&SourceConfig, &str),
    state: &StateStore,
    overrides: &ColumnOverrides,
    config_path: &str,
    probe: impl FnOnce() -> Result<Vec<TypeMapping>>,
    why: anyhow::Error,
) -> Result<()> {
    let mut recorded = recorded_units(source, export_name, vec![None], state, overrides)?;
    let written = std::fs::read_to_string(config_path).unwrap_or_default();
    let unset = crate::config::unset_vars(&written);
    recorded.retain(|r| !feeds_no_kept_table(warehouses, &written, &unset, export_name, r.was));
    if recorded.is_empty() {
        return Ok(());
    }
    let mappings = probe()?;
    let changed: Vec<&Recorded> = recorded
        .iter()
        .filter(|r| delivered_otherwise(r, None, &mappings))
        .collect();
    let Some(was) = changed.first().map(|r| r.was) else {
        return Ok(());
    };
    let named: Vec<String> = changed
        .iter()
        .filter(|r| r.was.recorded() == was.recorded())
        .map(|r| format!("`{}`", r.key()))
        .collect();
    let head = format!(
        "apply: export '{export_name}' now delivers {} {}, recorded for the warehouse {}, and the plan's config {config_path} does not load, so its load cannot be checked",
        was.delivered(),
        named.join(", "),
        was.recorded()
    );
    Err(unloadable(head, &unset, why))
}

/// The refusal under a config that does not load: set its unset variables, or else repair it.
fn unloadable(head: String, unset: &[String], why: anyhow::Error) -> anyhow::Error {
    if unset.is_empty() {
        return why.context(format!(
            "{head}. Repair or restore that file and apply again. Nothing was written"
        ));
    }
    let named: Vec<String> = unset.iter().map(|n| format!("`{n}`")).collect();
    crate::error::coded(
        crate::error::codes::CONFIG_SECRET_UNSET,
        format!(
            "{head}. Set {} in the environment of `rivet apply` and apply again. Nothing was written",
            named.join(", ")
        ),
    )
}

/// Whether the config text, its unset variables stubbed, parses and feeds no table that keeps a column recorded as `was`.
fn feeds_no_kept_table(
    warehouses: Warehouses,
    written: &str,
    unset: &[String],
    export_name: &str,
    was: Was,
) -> bool {
    let stubs = unset.iter().map(|n| (n.clone(), "unset".into())).collect();
    crate::config::resolve_document(written, Some(&stubs))
        .and_then(|text| Config::from_yaml(&text))
        .ok()
        .and_then(|config| {
            let export = crate::config::declared_exports(&config, Some(export_name))
                .ok()?
                .pop()?;
            Some(!warehouse_keeps(warehouses, &config, &export, was))
        })
        .unwrap_or(false)
}

/// The refusal naming the columns delivered otherwise than recorded and the declaration that keeps the recorded form.
fn unit_changed(export: &str, columns: &[&Recorded]) -> anyhow::Error {
    let was = columns.first().map_or(Was::Text, |c| c.was);
    let columns = || {
        columns
            .iter()
            .filter(|c| c.was.recorded() == was.recorded())
    };
    let named: Vec<String> = columns().map(|c| format!("`{}`", c.key())).collect();
    let kept: Vec<String> = columns()
        .map(|c| format!("`{}: {}`", c.key(), c.declare()))
        .collect();
    let (named, kept) = (named.join(", "), kept.join(", "));
    let text = match was {
        Was::Time(_, KeptUnit::Micros) => format!(
            "export '{export}': an earlier run recorded {named} for the warehouse at microseconds, and the source column is now delivered at nanoseconds (SQL Server `time(7)`, or a `timestamp_ns` declaration), which a warehouse table created from the recorded type does not take. Nothing was written. To keep microseconds, declare under the export's `columns:` {kept} (the 100 ns digit is dropped, as in the recorded runs); a sealed plan is made again after the declaration. `time_ns` / `timestamp_ns` / `timestamp_tz_ns` declares nanoseconds instead, for a warehouse table built anew."
        ),
        Was::Time(_, KeptUnit::Nanos) => format!(
            "export '{export}': an earlier run recorded {named} for the warehouse at nanoseconds, and the source column is now delivered at microseconds (the default of a SQL Server `datetime2(7)` / `datetimeoffset(7)`), which a warehouse table that holds the recorded values does not take, or takes without the 100 ns digit. Nothing was written. To keep nanoseconds, declare under the export's `columns:` {kept}; a sealed plan is made again after the declaration. `timestamp` / `timestamp_tz` declares microseconds instead, for a warehouse table built anew."
        ),
        Was::Text => format!(
            "export '{export}': an earlier run recorded {named} for the warehouse as text, and the source column is now delivered as a list (a PostgreSQL `numeric(p,s)[]`), which a warehouse table created from the recorded type does not take, or takes as another text. Nothing was written. To keep the text, declare under the export's `columns:` {kept}; a sealed plan is made again after the declaration. To take the list instead, drop the warehouse tables of the export and give it a new `name:` and a new `destination.prefix`, so that the next run delivers the whole table."
        ),
    };
    crate::error::coded(crate::error::codes::LOAD_COLUMN_UNIT_CHANGED, text)
}

/// The export's `columns:` as the overrides a run resolves.
pub(crate) fn declared_overrides(
    config: &Config,
    export: &ExportConfig,
) -> Result<ColumnOverrides> {
    let columns = crate::config::effective_columns(export, &config.exports);
    crate::plan::parse_column_overrides_pub(&columns, &export.name)
}

/// Record what `rivet load` plans from after a successful run of an export in a any run.
pub(super) fn record_after_run(
    engines: crate::source::engine_interface::Engines,
    config: &Config,
    export: &ExportConfig,
    state: &StateStore,
    config_dir: &Path,
    params: Option<&BTreeMap<String, String>>,
    summary: &RunSummary,
) {
    if export.snapshot_parent.is_some() {
        return;
    }
    let recorded = match &summary.open_mappings {
        Some(mappings) => record_from_run(
            config,
            export,
            state,
            mappings,
            summary.open_primary_key.as_deref(),
            &summary.open_finer_than_microsecond,
            &summary.run_id,
        ),
        None if config.load.is_none() => return,
        None => capture_and_record(
            engines,
            config,
            export,
            state,
            config_dir,
            params,
            &summary.run_id,
        ),
    };
    if let Err(e) = recorded {
        log::warn!(
            "export '{}': could not record the load spec for `rivet load` ({e:#}); \
             the load plans from the spec an earlier run recorded, if any",
            export.name
        );
    }
}

/// The key a change stream tells the rows of `table` apart by: `load.pk` where the config writes one, else the source's, with the column of `mappings` that types it; empty for a batch export.
fn read_key(
    config: &Config,
    export: &ExportConfig,
    (table, mappings): (Option<&str>, &[crate::types::TypeMapping]),
    primary_key: Option<&[String]>,
) -> Vec<String> {
    if crate::plan::load_settings::load_mode_of(config, export)
        != crate::plan::load_settings::LoadMode::Cdc
    {
        return Vec::new();
    }
    let key = crate::config::load::effective_load(config, export, table)
        .and_then(|load| load.pk.declared())
        .or_else(|| primary_key.map(<[String]>::to_vec))
        .unwrap_or_default();
    let columns = (mappings.iter()).map(crate::types::TypeMapping::name_and_native);
    crate::types::with_key_types(key, columns)
}

/// The export a load reads the columns of this run under: a split unit answers with its parent.
fn recorded_as(export: &ExportConfig) -> String {
    seeded!(
        "split-unit-records-its-own-name",
        export.name.clone(),
        export.family()
    )
}

/// The spec from what the run itself resolved — no second source connection.
fn record_from_run(
    config: &Config,
    export: &ExportConfig,
    state: &StateStore,
    mappings: &[crate::types::TypeMapping],
    primary_key: Option<&[String]>,
    finer_than_microsecond: &[String],
    run_id: &str,
) -> Result<()> {
    let key = read_key(config, export, (None, mappings), primary_key);
    let columns: Vec<LoadSpecColumn> = mappings
        .iter()
        .map(|m| LoadSpecColumn::from_mapping(m).marked_finer(finer_than_microsecond))
        .map(|c| c.marked_read_by(&key))
        .collect();
    seeded!(
        "load-spec-not-recorded-from-the-run",
        Ok(()),
        state.load_specs().record_load_spec(
            &recorded_as(export),
            None,
            &config.source.state_key(),
            &columns,
            primary_key,
            run_id,
        )
    )
}

fn capture_and_record(
    engines: crate::source::engine_interface::Engines,
    config: &Config,
    export: &ExportConfig,
    state: &StateStore,
    config_dir: &Path,
    params: Option<&BTreeMap<String, String>>,
    run_id: &str,
) -> Result<()> {
    let overrides = declared_overrides(config, export)?;
    let units = crate::plan::type_probe::capture_load_units(
        engines.of,
        config,
        export,
        &overrides,
        config_dir,
        params,
        &NothingKept,
    )?;
    for unit in units {
        let key = read_key(
            config,
            export,
            (unit.table.as_deref(), &unit.mappings),
            unit.primary_key.as_deref(),
        );
        let columns: Vec<LoadSpecColumn> = unit
            .mappings
            .iter()
            .map(|m| LoadSpecColumn::from_mapping(m).marked_finer(&unit.finer_than_microsecond))
            .map(|c| c.marked_read_by(&key))
            .collect();
        state.load_specs().record_load_spec(
            &recorded_as(export),
            unit.table.as_deref(),
            &config.source.state_key(),
            &columns,
            unit.primary_key.as_deref(),
            run_id,
        )?;
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use crate::config::Config;
    use crate::error::Result;
    use crate::pipeline::load_spec::{
        Clock, KeptUnit, Recorded, Was, declared_overrides, delivered_otherwise, record_after_run,
        recorded_units, refuse_recorded_unit, refuse_unchecked_unit, unit_changed,
    };
    use crate::pipeline::summary::RunSummary;
    use crate::state::{LoadSpecColumn, StateStore};
    use crate::types::{ColumnOverrides, RivetType, SourceColumn, TimeUnit, TypeMapping};
    use std::path::Path;

    /// A finished run records the columns and key it resolved as the load spec of (export, table, source).
    #[test]
    fn a_finished_run_records_the_spec_a_load_reads_back_by_export_table_and_source() {
        let yaml = |url: &str| {
            format!(
                "source:\n  type: postgres\n  url: \"{url}\"\nexports:\n  - name: orders\n    \
                 table: orders\n    mode: full\n    format: parquet\n    \
                 destination: {{ type: local, path: ./out }}\n"
            )
        };
        let state = StateStore::open_in_memory().unwrap();
        let mut recorded = Vec::new();
        for (url, column) in [
            ("postgresql://u@a/db", "id"),
            ("postgresql://u@b/db", "code"),
        ] {
            let config = Config::from_yaml(&yaml(url)).unwrap();
            let mut summary = RunSummary::stub_for_testing("run-1", "orders");
            summary.open_mappings = Some(vec![TypeMapping::from_source(
                &SourceColumn::simple(column, "bigint", false),
                RivetType::Int64,
            )]);
            summary.open_primary_key = Some(vec![column.to_string()]);
            record_after_run(
                crate::pipeline::TEST_ENGINES,
                &config,
                &config.exports[0],
                &state,
                Path::new("."),
                None,
                &summary,
            );
            recorded.push((config.source.state_key(), column));
        }
        for (source, column) in recorded {
            let spec = state
                .load_specs()
                .load_spec("orders", None, &source)
                .unwrap()
                .expect("the run recorded a spec under its source");
            let names: Vec<&str> = spec.columns.iter().map(|c| c.name.as_str()).collect();
            assert_eq!(names, [column], "{source}");
            assert_eq!(spec.primary_key, Some(vec![column.to_string()]), "{source}");
            assert_eq!(spec.run_id.as_deref(), Some("run-1"), "{source}");
        }
    }

    /// A change stream records the key it was read by: `load.pk` where the config has one, else the source's, with the column that types it; a batch run records none.
    #[test]
    fn a_stream_records_the_key_it_told_its_rows_apart_by() {
        let recorded_of = |mode: &str, pk: &str, typed: &str| {
            let yaml = yaml_of(
                "postgres",
                &format!("load: {{ target: bigquery, project: p, dataset: d{pk} }}\n"),
                mode,
                "",
            );
            let config = Config::from_yaml(&yaml).unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let mut summary = RunSummary::stub_for_testing("run-1", "orders");
            let column = |name, native| {
                TypeMapping::from_source(
                    &SourceColumn::simple(name, native, false),
                    RivetType::Int64,
                )
            };
            summary.open_mappings = Some(vec![
                column("id", "bigint"),
                column("code", "bigint"),
                column("kind", typed),
            ]);
            summary.open_primary_key = Some(vec!["id".to_string()]);
            record_after_run(
                crate::pipeline::TEST_ENGINES,
                &config,
                &config.exports[0],
                &state,
                Path::new("."),
                None,
                &summary,
            );
            let spec = state.load_specs().load_spec_of_run("orders", None, "run-1");
            spec.unwrap().expect("the run recorded a spec").read_key()
        };
        let recorded = |mode: &str, pk: &str| recorded_of(mode, pk, "bigint");
        let names = |key: &[&str]| Some(key.iter().map(ToString::to_string).collect::<Vec<_>>());
        const CDC: &str = "mode: cdc\n    cdc: { slot: s, until_current: true }";
        assert_eq!(recorded(CDC, ""), names(&["id"]));
        assert_eq!(recorded(CDC, ", pk: auto"), names(&["id"]));
        assert_eq!(recorded(CDC, ", pk: [ID, code]"), names(&["id", "code"]));
        assert_eq!(recorded("mode: full", ", pk: [id]"), None);
        for (pk, key) in [
            ("", ["id", "kind"].as_slice()),
            (", pk: [id]", &["id", "kind"]),
            (", pk: [code]", &["code"]),
        ] {
            assert_eq!(recorded_of(CDC, pk, "type of id"), names(key), "{pk}");
        }
    }

    /// Every unit of a split export records its columns under the export the load names.
    #[test]
    fn a_split_unit_records_the_spec_of_its_parent() {
        let config = Config::from_yaml(&yaml_of("postgres", "", "mode: full", "")).unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let units =
            crate::pipeline::split::synthesize(&config.exports[0], "id", &["5".to_string()]);
        for (unit, column) in units.iter().zip(["id", "added"]) {
            let run_id = format!("{}_run", unit.name);
            let mut summary = RunSummary::stub_for_testing(&run_id, &unit.name);
            summary.open_mappings = Some(vec![TypeMapping::from_source(
                &SourceColumn::simple(column, "bigint", false),
                RivetType::Int64,
            )]);
            record_after_run(
                crate::pipeline::TEST_ENGINES,
                &config,
                unit,
                &state,
                Path::new("."),
                None,
                &summary,
            );
            let specs = state.load_specs();
            let newest = specs
                .load_spec("orders", None, &config.source.state_key())
                .unwrap()
                .expect("the parent has a spec");
            assert_eq!(newest.columns[0].name, column);
            let own = specs.load_spec_of_run("orders", None, &run_id).unwrap();
            assert_eq!(
                own.expect("the unit's run has a spec").columns[0].name,
                column
            );
        }
    }

    /// A split unit is held to the microseconds its parent recorded.
    #[test]
    fn a_split_unit_reads_the_microseconds_its_parent_recorded() {
        let (_, config, state) = kept_microseconds();
        for unit in crate::pipeline::split::synthesize(&config.exports[0], "id", &["5".into()]) {
            let err = refuse_recorded_unit(
                crate::pipeline::TEST_ASSEMBLY,
                &config,
                &unit,
                &state,
                Path::new("."),
                None,
                &declared_overrides(&config, &unit).unwrap(),
            );
            assert!(err.is_err(), "{}: the source is probed", unit.name);
        }
    }

    /// A recorded timestamp spec column of the given unit and zone.
    fn timestamp(name: &str, unit: TimeUnit, zoned: bool) -> LoadSpecColumn {
        LoadSpecColumn {
            name: name.into(),
            source_type: "datetime2".into(),
            rivet_type: RivetType::Timestamp {
                unit,
                timezone: zoned.then(|| "UTC".into()),
            },
            fidelity: crate::types::TypeFidelity::Exact,
            nullable: false,
            warnings: Vec::new(),
            finer_than_microsecond: false,
            in_read_key: false,
        }
    }

    /// The guard's outcome over a recorded spec, with a source nothing listens on: an Err means it went on to probe.
    fn guard(source: &str, load: &str, mode: &str, extra: &str, unit: TimeUnit) -> Result<()> {
        guarded(source, load, mode, extra, timestamp("at", unit, false))
    }

    /// The config text of one export `orders` over a source nothing listens on.
    fn yaml_of(source: &str, load: &str, mode: &str, extra: &str) -> String {
        format!(
            "source:\n  type: {source}\n  url: \"{}://u:p@127.0.0.1:1/db\"\n  tuning: {{ max_retries: 0 }}\nexports:\n  - name: orders\n    \
             table: orders\n    {mode}\n    format: parquet\n{extra}    \
             destination: {{ type: gcs, bucket: b, prefix: p/ }}\n{load}",
            if source == "mssql" {
                "sqlserver"
            } else {
                "postgresql"
            }
        )
    }

    /// A run without its own mappings probes the source for the load spec only when a load is configured; a failed probe warns.
    #[test]
    fn a_run_without_its_mappings_probes_for_the_load_spec_only_under_a_configured_load() {
        use crate::test_stub::warn_log::{captured_warnings_mentioning, install_warn_capture};
        install_warn_capture();
        let state = StateStore::open_in_memory().unwrap();
        for (name, load, probed) in [
            ("spec_probe_without_load", "", false),
            (
                "spec_probe_with_load",
                "load: { target: bigquery, project: p, dataset: d }\n",
                true,
            ),
        ] {
            let yaml = yaml_of("postgres", load, "mode: full", "")
                .replace("name: orders", &format!("name: {name}"));
            let config = Config::from_yaml(&yaml).unwrap();
            let summary = RunSummary::stub_for_testing("run-1", name);
            record_after_run(
                crate::pipeline::TEST_ENGINES,
                &config,
                &config.exports[0],
                &state,
                Path::new("."),
                None,
                &summary,
            );
            let warned = captured_warnings_mentioning(&format!(
                "export '{name}': could not record the load spec"
            ));
            assert_eq!(!warned.is_empty(), probed, "{name}: {warned:?}");
        }
    }

    /// A state holding `columns` as the recorded load spec of `config`'s export `orders`.
    fn state_recording(config: &Config, columns: &[LoadSpecColumn]) -> StateStore {
        let state = StateStore::open_in_memory().unwrap();
        let key = config.source.state_key();
        state
            .load_specs()
            .record_load_spec("orders", None, &key, columns, None, "run-1")
            .unwrap();
        state
    }

    /// A SQL Server incremental BigQuery export, its text and a state holding `at` at microseconds.
    pub(crate) fn kept_microseconds() -> (String, Config, StateStore) {
        let yaml = yaml_of(
            "mssql",
            "load: { target: bigquery, project: p, dataset: d }\n",
            "mode: incremental\n    cursor_column: id",
            "",
        );
        let config = Config::from_yaml(&yaml).unwrap();
        let columns = [timestamp("at", TimeUnit::Microsecond, false)];
        let state = state_recording(&config, &columns);
        (yaml, config, state)
    }

    /// `guard` over one recorded column of any type.
    fn guarded(
        source: &str,
        load: &str,
        mode: &str,
        extra: &str,
        column: LoadSpecColumn,
    ) -> Result<()> {
        let config = Config::from_yaml(&yaml_of(source, load, mode, extra)).unwrap();
        guarded_export(&config, &config.exports[0], column)
    }

    /// The guard's answer for `export` of `config`, whose earlier run recorded `column`.
    fn guarded_export(
        config: &Config,
        export: &crate::config::ExportConfig,
        column: LoadSpecColumn,
    ) -> Result<()> {
        let state = state_recording(config, &[column]);
        let overrides = declared_overrides(config, export)?;
        refuse_recorded_unit(
            crate::pipeline::TEST_ASSEMBLY,
            config,
            export,
            &state,
            Path::new("."),
            None,
            &overrides,
        )
    }

    /// The baseline leg of a change stream is not asked again: the stream it belongs to is.
    #[test]
    fn a_baseline_leg_is_not_probed_for_its_recorded_unit() {
        let load = "load: { target: bigquery, project: p, dataset: d }\n";
        let yaml = yaml_of("mssql", load, "mode: full", "");
        let config = Config::from_yaml(&yaml).unwrap();
        let recorded = || timestamp("at", TimeUnit::Microsecond, false);
        let mut export = config.exports[0].clone();
        guarded_export(&config, &export, recorded()).expect_err("the export itself is probed");
        export.snapshot_parent = Some("orders".into());
        guarded_export(&config, &export, recorded()).expect("its baseline leg is not");
    }

    /// Only a recorded, undeclared column of a SQL Server load into a table that keeps its unit reaches the source probe; a full load keeps no nanoseconds.
    #[test]
    fn only_a_kept_recorded_unit_reaches_the_probe() {
        const SF: &str = "load: { target: snowflake, account: a, user: u, private_key_path: k, warehouse: w, database: d, schema: s, storage_integration: i }\n";
        const BQ: &str = "load: { target: bigquery, project: p, dataset: d }\n";
        const CH: &str = "load: { target: clickhouse, url: \"http://127.0.0.1:1\", database: d, user: u, password_env: P }\n";
        const FULL: &str = "mode: full";
        const INC: &str = "mode: incremental\n    cursor_column: id";
        const KEPT: &str = "    columns: { at: timestamp }\n";
        const NS: &str = "    columns: { at: timestamp_ns }\n";
        let us = TimeUnit::Microsecond;
        let ns = TimeUnit::Nanosecond;
        for (load, mode, unit) in [
            (BQ, FULL, us),
            (BQ, INC, us),
            (CH, INC, us),
            (BQ, INC, ns),
            (CH, INC, ns),
            (SF, INC, ns),
        ] {
            let err = guard("mssql", load, mode, "", unit).expect_err(load);
            assert!(!err.to_string().contains("recorded"), "{err:#}");
        }
        for (source, load, mode, extra, unit) in [
            ("mssql", CH, FULL, "", us),
            ("mssql", "", INC, "", us),
            ("postgres", BQ, INC, "", us),
            ("mssql", BQ, INC, KEPT, us),
            ("mssql", BQ, INC, NS, us),
            ("mssql", SF, INC, "", us),
            ("mssql", BQ, FULL, "", ns),
            ("mssql", CH, FULL, "", ns),
            ("mssql", SF, FULL, "", ns),
            ("mssql", "", INC, "", ns),
            ("postgres", BQ, INC, "", ns),
            ("mssql", BQ, INC, KEPT, ns),
            ("mssql", SF, INC, NS, ns),
        ] {
            guard(source, load, mode, extra, unit)
                .unwrap_or_else(|e| panic!("{source} {load} {mode} {extra} {unit:?}: {e:#}"));
        }
    }

    /// Each recorded kind and unit is declared by its own keyword; a nanosecond time of day and a coarser unit are not compared.
    #[test]
    fn each_recorded_kind_and_unit_takes_its_own_declaration() {
        let (_, config, _) = kept_microseconds();
        let (us, ns) = (TimeUnit::Microsecond, TimeUnit::Nanosecond);
        let time = |name: &str, unit| LoadSpecColumn {
            rivet_type: RivetType::Time { unit },
            ..timestamp(name, unit, false)
        };
        let columns = [
            timestamp("naive", us, false),
            timestamp("zoned", us, true),
            time("t", us),
            timestamp("naive_ns", ns, false),
            timestamp("zoned_ns", ns, true),
            time("t_ns", ns),
            timestamp("coarse", TimeUnit::Millisecond, false),
        ];
        let state = state_recording(&config, &columns);
        let recorded = recorded_units(
            &config.source,
            "orders",
            vec![None],
            &state,
            &ColumnOverrides::new(),
        )
        .unwrap();
        let declared: Vec<(&str, &str)> = recorded
            .iter()
            .map(|r| (r.column.as_str(), r.declare()))
            .collect();
        assert_eq!(
            declared,
            [
                ("naive", "timestamp"),
                ("zoned", "timestamp_tz"),
                ("t", "time"),
                ("naive_ns", "timestamp_ns"),
                ("zoned_ns", "timestamp_tz_ns"),
            ]
        );
    }

    /// The refusal carries its code and prints the declaration per column, qualified by table for a multiplex unit.
    #[test]
    fn the_unit_refusal_prints_the_declaration_of_each_changed_column() {
        let was = |table: Option<&str>, column: &str, clock, unit| Recorded {
            table: table.map(str::to_string),
            column: column.into(),
            was: Was::Time(clock, unit),
        };
        let at = was(None, "at", Clock::Naive, KeptUnit::Micros);
        let t = was(None, "t", Clock::Time, KeptUnit::Micros);
        let made = was(Some("dbo.orders"), "made", Clock::Zoned, KeptUnit::Micros);
        let err = unit_changed("orders", &[&at, &made, &t]);
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_LOAD_COLUMN_UNIT_CHANGED")
        );
        let text = err.to_string();
        assert!(
            text.contains("declare under the export's `columns:` `at: timestamp`, `orders.made: timestamp_tz`, `t: time` (the 100 ns digit"),
            "{text}"
        );
        let at_ns = was(None, "at", Clock::Naive, KeptUnit::Nanos);
        let made_ns = was(Some("dbo.orders"), "made", Clock::Zoned, KeptUnit::Nanos);
        let err = unit_changed("orders", &[&at_ns, &t, &made_ns]);
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_LOAD_COLUMN_UNIT_CHANGED")
        );
        let text = err.to_string();
        assert!(
            text.contains("recorded `at`, `orders.made` for the warehouse at nanoseconds")
                && text.contains("declare under the export's `columns:` `at: timestamp_ns`, `orders.made: timestamp_tz_ns`;"),
            "only the columns of the first one's unit are named: {text}"
        );
        let nanos = |name: &str, ty: &str, unit| {
            TypeMapping::from_source(
                &SourceColumn::simple(name, ty, false),
                RivetType::Timestamp {
                    unit,
                    timezone: None,
                },
            )
        };
        let ns = [nanos("at", "datetime2", TimeUnit::Nanosecond)];
        let us = [nanos("at", "datetime2", TimeUnit::Microsecond)];
        let other = [nanos("b", "datetime2", TimeUnit::Nanosecond)];
        assert!(delivered_otherwise(&at, None, &ns));
        assert!(!delivered_otherwise(&at, None, &us));
        assert!(delivered_otherwise(&at_ns, None, &us));
        assert!(!delivered_otherwise(&at_ns, None, &ns));
        assert!(!delivered_otherwise(&at, None, &other));
        assert!(!delivered_otherwise(&at, Some("dbo.orders"), &ns));
        let times = [TypeMapping::from_source(
            &SourceColumn::simple("t", "time", false),
            RivetType::Time {
                unit: TimeUnit::Nanosecond,
            },
        )];
        assert!(delivered_otherwise(&t, None, &times));
        let stamp_t = [nanos("t", "datetime2", TimeUnit::Nanosecond)];
        assert!(!delivered_otherwise(&t, None, &stamp_t));
        let time_at = [TypeMapping::from_source(
            &SourceColumn::simple("at", "time", false),
            RivetType::Time {
                unit: TimeUnit::Nanosecond,
            },
        )];
        assert!(!delivered_otherwise(&at, None, &time_at));
    }

    /// The array column `c` recorded as the text of `native`.
    fn text_of(native: &str) -> LoadSpecColumn {
        LoadSpecColumn {
            name: "c".into(),
            source_type: native.into(),
            rivet_type: RivetType::String,
            ..timestamp("c", TimeUnit::Microsecond, false)
        }
    }

    /// A PostgreSQL `numeric[]` recorded as text reaches the probe where the warehouse table outlives the run; a declared one, another type and another engine do not.
    #[test]
    fn a_recorded_text_array_reaches_the_probe() {
        const SF: &str = "load: { target: snowflake, account: a, user: u, private_key_path: k, warehouse: w, database: d, schema: s, storage_integration: i }\n";
        const BQ: &str = "load: { target: bigquery, project: p, dataset: d }\n";
        const CH: &str = "load: { target: clickhouse, url: \"http://127.0.0.1:1\", database: d, user: u, password_env: P }\n";
        const FULL: &str = "mode: full";
        const INC: &str = "mode: incremental\n    cursor_column: id";
        const TEXT: &str = "    columns: { c: text }\n";
        for (load, mode) in [(BQ, FULL), (BQ, INC), (CH, INC), (SF, INC)] {
            guarded("postgres", load, mode, "", text_of("_numeric")).expect_err(load);
        }
        for (source, load, mode, extra, native) in [
            ("postgres", CH, FULL, "", "_numeric"),
            ("postgres", SF, FULL, "", "_numeric"),
            ("postgres", "", INC, "", "_numeric"),
            ("postgres", CH, INC, TEXT, "_numeric"),
            ("postgres", CH, INC, "", "numeric"),
            ("postgres", CH, INC, "", "_money"),
            ("mssql", CH, INC, "", "_numeric"),
        ] {
            guarded(source, load, mode, extra, text_of(native))
                .unwrap_or_else(|e| panic!("{source} {load} {mode} {extra} {native}: {e:#}"));
        }
        let listed = LoadSpecColumn {
            rivet_type: RivetType::List {
                inner: Box::new(RivetType::Int32),
            },
            ..text_of("_numeric")
        };
        guarded("postgres", CH, INC, "", listed).expect("a list stays a list");
    }

    /// A text array delivered as a list is refused by code with the declaration that keeps the text; one still delivered as text is not, whatever its elements are.
    #[test]
    fn a_text_array_now_a_list_is_refused_with_its_declaration() {
        let c = Recorded {
            table: None,
            column: "c".into(),
            was: Was::Text,
        };
        let now = |rivet_type| {
            let source = SourceColumn::simple("c", "_numeric", false);
            [TypeMapping::from_source(&source, rivet_type)]
        };
        let list = now(RivetType::List {
            inner: Box::new(RivetType::Decimal {
                precision: 10,
                scale: 2,
            }),
        });
        assert!(delivered_otherwise(&c, None, &list));
        assert!(!delivered_otherwise(&c, None, &now(RivetType::String)));
        let mut still_text = list.clone();
        for m in &mut still_text {
            m.arrow_type = Some(arrow::datatypes::DataType::Utf8);
        }
        assert!(!delivered_otherwise(&c, None, &still_text));
        let err = unit_changed("orders", &[&c]);
        crate::error::assert_coded(&err, "RIVET_LOAD_COLUMN_UNIT_CHANGED", 5);
        let text = err.to_string();
        assert!(
            text.contains("recorded `c` for the warehouse as text")
                && text.contains("declare under the export's `columns:` `c: text`;"),
            "{text}"
        );
        assert_eq!(c.was.delivered(), "as a list");
    }

    /// A recorded microsecond time of day reaches the probe too; a nanosecond or declared one does not.
    #[test]
    fn a_recorded_microsecond_time_reaches_the_probe() {
        const BQ: &str = "load: { target: bigquery, project: p, dataset: d }\n";
        const INC: &str = "mode: incremental\n    cursor_column: id";
        let time = |unit| LoadSpecColumn {
            rivet_type: RivetType::Time { unit },
            ..timestamp("at", unit, false)
        };
        let run = |extra: &str, unit| guarded("mssql", BQ, INC, extra, time(unit));
        run("", TimeUnit::Microsecond).expect_err("probes");
        run("", TimeUnit::Nanosecond).unwrap();
        run("    columns: { at: time }\n", TimeUnit::Microsecond).unwrap();
    }

    /// A config that does not load is passed over unless a recorded unit of a kept table is now delivered at nanoseconds.
    #[test]
    fn an_unloadable_config_is_refused_only_over_changed_units_of_a_kept_table() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("c.yaml");
        let path = path.to_str().unwrap();
        let yaml = |load: &str| {
            format!(
                "source:\n  type: mssql\n  url: \"sqlserver://u:p@127.0.0.1:1/db\"\nexports:\n  - name: orders\n    table: orders\n    format: parquet\n    destination: {{ type: gcs, bucket: b, prefix: \"${{fxns_unset_tag}}\" }}\n{load}"
            )
        };
        let kept = yaml("load: { target: bigquery, project: p, dataset: d }\n");
        let other = yaml(
            "load: { target: snowflake, account: a, user: u, private_key_path: k, warehouse: w, database: d, schema: s, storage_integration: i }\n",
        );
        let us = TimeUnit::Microsecond;
        let ns = TimeUnit::Nanosecond;
        let outcome = |kind: &str, written: Option<&str>, recorded, now, declared: &[&str]| {
            match written {
                Some(text) => std::fs::write(path, text).unwrap(),
                None => drop(std::fs::remove_file(path)),
            }
            let source = Config::from_yaml(&format!(
                "source:\n  type: {kind}\n  url: \"{}://u:p@127.0.0.1:1/db\"\nexports:\n  - name: orders\n    table: orders\n    format: parquet\n    destination: {{ type: local, path: p }}\n",
                if kind == "mssql" { "sqlserver" } else { "postgresql" }
            ))
            .unwrap()
            .source;
            let state = StateStore::open_in_memory().unwrap();
            let columns = [timestamp("at", recorded, false), timestamp("dt", us, false)];
            state
                .load_specs()
                .record_load_spec("orders", None, &source.state_key(), &columns, None, "run-1")
                .unwrap();
            let overrides: ColumnOverrides = declared
                .iter()
                .map(|c| (c.to_string(), RivetType::Date))
                .collect();
            let delivered = |name: &str, unit| {
                TypeMapping::from_source(
                    &SourceColumn::simple(name, "datetime2", false),
                    RivetType::Timestamp {
                        unit,
                        timezone: None,
                    },
                )
            };
            let probe = || Ok(vec![delivered("at", now), delivered("dt", us)]);
            let why = crate::error::coded(crate::error::codes::CONFIG_FILE_UNREADABLE, "why");
            refuse_unchecked_unit(
                crate::pipeline::TEST_ASSEMBLY.warehouses,
                (&source, "orders"),
                &state,
                &overrides,
                path,
                probe,
                why,
            )
        };
        let head = format!(
            "apply: export 'orders' now delivers at nanoseconds `at`, recorded for the warehouse at microseconds, and the plan's config {path} does not load, so its load cannot be checked"
        );
        let err = outcome("mssql", Some(&kept), us, ns, &[]).unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_CONFIG_SECRET_UNSET")
        );
        assert_eq!(
            format!("{err:#}"),
            format!(
                "{head}. Set `fxns_unset_tag` in the environment of `rivet apply` and apply again. Nothing was written"
            )
        );
        for written in [None, Some("exports: [\n")] {
            let err = outcome("mssql", written, us, ns, &[]).unwrap_err();
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_CONFIG_FILE_UNREADABLE")
            );
            assert_eq!(
                format!("{err:#}"),
                format!(
                    "{head}. Repair or restore that file and apply again. Nothing was written: why"
                )
            );
        }
        let err = outcome("mssql", None, ns, us, &[]).unwrap_err();
        assert!(
            format!("{err:#}").starts_with(
                "apply: export 'orders' now delivers at microseconds `at`, recorded for the warehouse at nanoseconds, and"
            ),
            "{err:#}"
        );
        for (kind, written, recorded, now, declared) in [
            ("mssql", Some(other.as_str()), us, ns, &[][..]),
            ("mssql", Some(&yaml("")), us, ns, &[]),
            ("mssql", Some(&kept), us, us, &[]),
            ("mssql", None, us, us, &[]),
            ("mssql", None, ns, ns, &[]),
            ("mssql", Some(other.as_str()), ns, us, &[]),
            ("mssql", Some(&kept), ns, us, &[]),
            ("mssql", None, us, ns, &["at"]),
            ("postgres", None, us, ns, &[]),
        ] {
            outcome(kind, written, recorded, now, declared)
                .unwrap_or_else(|e| panic!("{kind} {written:?} {recorded:?} {now:?}: {e:#}"));
        }
    }
}
