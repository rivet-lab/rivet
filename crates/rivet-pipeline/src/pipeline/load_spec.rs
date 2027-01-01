use std::collections::BTreeMap;
use std::path::Path;

use crate::config::capability::EngineCapabilities as _;
use crate::config::{Config, ExportConfig, SourceConfig};
use crate::error::Result;
use crate::load::target::Warehouses;
use crate::pipeline::summary::{RunSummary, StreamedColumns};
use crate::plan::type_probe::CapturedUnit;
use crate::source::engine_interface::NothingKept;
use crate::state::{LoadSpecColumn, StateStore};
use crate::types::{ColumnOverrides, RivetType, TimeUnit, TypeMapping};

/// A column an earlier run recorded at microseconds: its unit's table, its name, and the keyword that declares it.
struct Recorded {
    table: Option<String>,
    column: String,
    declare: &'static str,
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
}

/// Refuses, before anything is written, a run that delivers nanoseconds for a column an earlier run recorded at microseconds.
pub(crate) fn refuse_recorded_microseconds(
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
    if export.snapshot_parent.is_some() || !warehouse_keeps_column_type(warehouses, config, export)
    {
        return Ok(());
    }
    let units: Vec<Option<String>> = match export.multiplex_tables() {
        Some(tables) => tables.iter().cloned().map(Some).collect(),
        None => vec![None],
    };
    let recorded = recorded_microseconds(
        &config.source,
        &recorded_as(export),
        units,
        state,
        overrides,
    )?;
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
                .any(|u| delivered_at_nanoseconds(r, u.table.as_deref(), &u.mappings))
        })
        .collect();
    if changed.is_empty() {
        return Ok(());
    }
    Err(unit_changed(&recorded_as(export), &changed))
}

/// Whether a probed unit now delivers the recorded column at nanoseconds, as the same kind of value.
fn delivered_at_nanoseconds(
    recorded: &Recorded,
    table: Option<&str>,
    mappings: &[TypeMapping],
) -> bool {
    table == recorded.table.as_deref()
        && mappings.iter().any(|m| {
            m.column_name == recorded.column
                && nanosecond_kind_matches(&m.rivet_type, recorded.declare)
        })
}

/// Whether a mapped type is a nanosecond type of the same kind (time or timestamp) as the recorded declaration.
fn nanosecond_kind_matches(rivet_type: &RivetType, declare: &str) -> bool {
    match rivet_type {
        RivetType::Time {
            unit: TimeUnit::Nanosecond,
        } => declare == "time",
        RivetType::Timestamp {
            unit: TimeUnit::Nanosecond,
            ..
        } => declare != "time",
        RivetType::Bool
        | RivetType::Int16
        | RivetType::Int32
        | RivetType::Int64
        | RivetType::UInt64
        | RivetType::Float32
        | RivetType::Float64
        | RivetType::Decimal { .. }
        | RivetType::Date
        | RivetType::Time { .. }
        | RivetType::Timestamp { .. }
        | RivetType::String
        | RivetType::Text
        | RivetType::Binary
        | RivetType::Json
        | RivetType::Uuid
        | RivetType::Enum
        | RivetType::Interval
        | RivetType::List { .. }
        | RivetType::Unsupported { .. } => false,
    }
}

/// Whether the export is of an engine that gained nanoseconds, loading into a warehouse table that keeps the column type an earlier load created.
fn warehouse_keeps_column_type(
    warehouses: Warehouses,
    config: &Config,
    export: &ExportConfig,
) -> bool {
    config.source.source_type.gained_nanoseconds()
        && warehouses.of_config(config).is_some_and(|warehouse| {
            warehouse.keeps_column_types(crate::plan::load_settings::load_mode_of(config, export))
        })
}

/// The recorded microsecond time and timestamp columns of the export that `overrides` does not declare.
fn recorded_microseconds(
    source_config: &SourceConfig,
    export_name: &str,
    units: Vec<Option<String>>,
    state: &StateStore,
    overrides: &ColumnOverrides,
) -> Result<Vec<Recorded>> {
    let configured = source_config.try_state_key().ok();
    let mut recorded = Vec::new();
    for unit in units {
        let source =
            state
                .load_specs()
                .spec_source(configured.clone(), export_name, unit.as_deref())?;
        let Some(spec) = state
            .load_specs()
            .load_spec(export_name, unit.as_deref(), &source)?
        else {
            continue;
        };
        let declared = crate::types::overrides_for_unit(overrides, unit.as_deref());
        recorded.extend(spec.columns.into_iter().filter_map(|c| {
            let declare = match c.rivet_type {
                RivetType::Time {
                    unit: TimeUnit::Microsecond,
                } => "time",
                RivetType::Timestamp {
                    unit: TimeUnit::Microsecond,
                    timezone: None,
                } => "timestamp",
                RivetType::Timestamp {
                    unit: TimeUnit::Microsecond,
                    ..
                } => "timestamp_tz",
                RivetType::Bool
                | RivetType::Int16
                | RivetType::Int32
                | RivetType::Int64
                | RivetType::UInt64
                | RivetType::Float32
                | RivetType::Float64
                | RivetType::Decimal { .. }
                | RivetType::Date
                | RivetType::Time { .. }
                | RivetType::Timestamp { .. }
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
            (!declared.contains_key(&c.name)).then(|| Recorded {
                table: unit.clone(),
                column: c.name,
                declare,
            })
        }));
    }
    Ok(recorded)
}

/// Passes `why` the config does not load unless a recorded unit of a table that keeps it is now delivered at nanoseconds.
pub(crate) fn refuse_unchecked_microseconds(
    warehouses: Warehouses,
    (source, export_name): (&SourceConfig, &str),
    state: &StateStore,
    overrides: &ColumnOverrides,
    config_path: &str,
    probe: impl FnOnce() -> Result<Vec<TypeMapping>>,
    why: anyhow::Error,
) -> Result<()> {
    if !source.source_type.gained_nanoseconds() {
        return Ok(());
    }
    let recorded = recorded_microseconds(source, export_name, vec![None], state, overrides)?;
    let written = std::fs::read_to_string(config_path).unwrap_or_default();
    let unset = crate::config::unset_vars(&written);
    if recorded.is_empty() || feeds_no_kept_table(warehouses, &written, &unset, export_name) {
        return Ok(());
    }
    let mappings = probe()?;
    let changed: Vec<String> = recorded
        .iter()
        .filter(|r| delivered_at_nanoseconds(r, None, &mappings))
        .map(|r| format!("`{}`", r.key()))
        .collect();
    if changed.is_empty() {
        return Ok(());
    }
    let head = format!(
        "apply: export '{export_name}' now delivers at nanoseconds {}, recorded for the warehouse at microseconds, and the plan's config {config_path} does not load, so its load cannot be checked",
        changed.join(", ")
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

/// Whether the config text, its unset variables stubbed, parses and feeds no table that keeps the column type.
fn feeds_no_kept_table(
    warehouses: Warehouses,
    written: &str,
    unset: &[String],
    export_name: &str,
) -> bool {
    let stubs = unset.iter().map(|n| (n.clone(), "unset".into())).collect();
    crate::config::resolve_document(written, Some(&stubs))
        .and_then(|text| Config::from_yaml(&text))
        .ok()
        .and_then(|config| {
            let export = crate::config::declared_exports(&config, Some(export_name))
                .ok()?
                .pop()?;
            Some(!warehouse_keeps_column_type(warehouses, &config, &export))
        })
        .unwrap_or(false)
}

/// The refusal naming the columns whose unit changed and the declaration that keeps the recorded one.
fn unit_changed(export: &str, columns: &[&Recorded]) -> anyhow::Error {
    let named: Vec<String> = columns.iter().map(|c| format!("`{}`", c.key())).collect();
    let kept: Vec<String> = columns
        .iter()
        .map(|c| format!("`{}: {}`", c.key(), c.declare))
        .collect();
    crate::error::coded(
        crate::error::codes::LOAD_COLUMN_UNIT_CHANGED,
        format!(
            "export '{export}': an earlier run recorded {} for the warehouse at microseconds, and the source column is now delivered at nanoseconds (SQL Server `time(7)` / `datetime2(7)` / `datetimeoffset(7)`), which a warehouse table created from the recorded type does not take. Nothing was written. To keep microseconds, declare under the export's `columns:` {} (the 100 ns digit is dropped, as in the recorded runs); a sealed plan is made again after the declaration. `time_ns` / `timestamp_ns` / `timestamp_tz_ns` declares nanoseconds instead, for a warehouse table built anew.",
            named.join(", "),
            kept.join(", ")
        ),
    )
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
        None => capture_and_record(engines, config, export, state, config_dir, params, summary),
    };
    if let Err(e) = recorded {
        log::warn!(
            "export '{}': could not record the load spec for `rivet load` ({e:#}); \
             the load plans from the spec an earlier run recorded, if any",
            export.name
        );
    }
}

/// The key a change stream tells the rows of `table` apart by: `load.pk` where the config writes one, else the source's; empty for a batch export.
fn read_key(
    config: &Config,
    export: &ExportConfig,
    table: Option<&str>,
    primary_key: Option<&[String]>,
) -> Vec<String> {
    if crate::plan::load_settings::load_mode_of(config, export)
        != crate::plan::load_settings::LoadMode::Cdc
    {
        return Vec::new();
    }
    crate::config::load::effective_load(config, export, table)
        .and_then(|load| load.pk.declared())
        .or_else(|| primary_key.map(<[String]>::to_vec))
        .unwrap_or_default()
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
    let key = read_key(config, export, None, primary_key);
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

/// The columns of `unit` as the change stream typed them, which its parts hold whatever the table has become since; the table's own where the run streamed nothing.
fn delivered_mappings<'a>(
    unit: &'a CapturedUnit,
    streams: &'a StreamedColumns,
) -> Vec<&'a TypeMapping> {
    let streamed = match &unit.table {
        Some(table) => streams.get(table),
        None => streams.values().next(),
    };
    let Some(streamed) =
        streamed.filter(|_| !seeded!("cdc-load-spec-from-the-table-after-the-stream", true, false))
    else {
        return unit.mappings.iter().collect();
    };
    let unchanged = |was: &TypeMapping| {
        unit.mappings
            .iter()
            .find(|now| now.column_name == was.column_name && now.rivet_type == was.rivet_type)
    };
    streamed
        .iter()
        .map(|was| unchanged(was).unwrap_or(was))
        .collect()
}

/// Record every unit of the export, its key read from the source now.
fn capture_and_record(
    engines: crate::source::engine_interface::Engines,
    config: &Config,
    export: &ExportConfig,
    state: &StateStore,
    config_dir: &Path,
    params: Option<&BTreeMap<String, String>>,
    summary: &RunSummary,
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
            unit.table.as_deref(),
            unit.primary_key.as_deref(),
        );
        let columns: Vec<LoadSpecColumn> = delivered_mappings(&unit, &summary.streamed_columns)
            .into_iter()
            .map(|m| LoadSpecColumn::from_mapping(m).marked_finer(&unit.finer_than_microsecond))
            .map(|c| c.marked_read_by(&key))
            .collect();
        state.load_specs().record_load_spec(
            &recorded_as(export),
            unit.table.as_deref(),
            &config.source.state_key(),
            &columns,
            unit.primary_key.as_deref(),
            &summary.run_id,
        )?;
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use crate::config::Config;
    use crate::error::Result;
    use crate::pipeline::load_spec::{
        Recorded, declared_overrides, delivered_at_nanoseconds, delivered_mappings,
        record_after_run, recorded_microseconds, refuse_recorded_microseconds,
        refuse_unchecked_microseconds, unit_changed,
    };
    use crate::pipeline::summary::RunSummary;
    use crate::state::{LoadSpecColumn, StateStore};
    use crate::types::{ColumnOverrides, RivetType, SourceColumn, TimeUnit, TypeMapping};
    use std::path::Path;

    /// A stream's spec holds the columns its changes were typed by, each as the catalog maps it while its type is the same; a table the stream never touched keeps the catalog's.
    #[test]
    fn a_stream_records_the_columns_it_read_and_not_those_added_since() {
        let typed = |column: &str, native: &str, rivet: RivetType| {
            TypeMapping::from_source(&SourceColumn::simple(column, native, true), rivet)
        };
        let unit = |table: Option<&str>| crate::plan::type_probe::CapturedUnit {
            table: table.map(str::to_string),
            mappings: vec![
                typed("id", "bigint", RivetType::Int64),
                typed("v", "text", RivetType::String),
                typed("added", "bigint", RivetType::Int64),
            ],
            primary_key: None,
            finer_than_microsecond: Vec::new(),
        };
        let streamed = [
            typed("id", "as the log names it", RivetType::Int64),
            typed("v", "integer", RivetType::Int32),
            typed("dropped", "bigint", RivetType::Int64),
        ];
        let streams = [("t".to_string(), streamed.to_vec())].into();
        let told = |table: Option<&str>| -> Vec<(String, String)> {
            delivered_mappings(&unit(table), &streams)
                .into_iter()
                .map(|m| (m.column_name.clone(), m.source_native_type.clone()))
                .collect()
        };
        let pairs = |of: [(&str, &str); 3]| of.map(|(c, n)| (c.to_string(), n.to_string()));
        let of_the_stream = pairs([("id", "bigint"), ("v", "integer"), ("dropped", "bigint")]);
        assert_eq!(told(Some("t")), of_the_stream);
        assert_eq!(told(None), of_the_stream);
        let of_the_table = pairs([("id", "bigint"), ("v", "text"), ("added", "bigint")]);
        assert_eq!(told(Some("other")), of_the_table);
    }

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

    /// A change stream records the key it was read by: `load.pk` where the config has one, else the source's; a batch run records none.
    #[test]
    fn a_stream_records_the_key_it_told_its_rows_apart_by() {
        let recorded = |mode: &str, pk: &str| {
            let yaml = yaml_of(
                "postgres",
                &format!("load: {{ target: bigquery, project: p, dataset: d{pk} }}\n"),
                mode,
                "",
            );
            let config = Config::from_yaml(&yaml).unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let mut summary = RunSummary::stub_for_testing("run-1", "orders");
            let column = |name| {
                TypeMapping::from_source(
                    &SourceColumn::simple(name, "bigint", false),
                    RivetType::Int64,
                )
            };
            summary.open_mappings = Some(vec![column("id"), column("code")]);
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
        let names = |key: &[&str]| Some(key.iter().map(ToString::to_string).collect::<Vec<_>>());
        const CDC: &str = "mode: cdc\n    cdc: { slot: s, until_current: true }";
        assert_eq!(recorded(CDC, ""), names(&["id"]));
        assert_eq!(recorded(CDC, ", pk: auto"), names(&["id"]));
        assert_eq!(recorded(CDC, ", pk: [ID, code]"), names(&["id", "code"]));
        assert_eq!(recorded("mode: full", ", pk: [id]"), None);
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
            let err = refuse_recorded_microseconds(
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
        let state = state_recording(&config, &[column]);
        let overrides = declared_overrides(&config, &config.exports[0])?;
        let export = &config.exports[0];
        refuse_recorded_microseconds(
            crate::pipeline::TEST_ASSEMBLY,
            &config,
            export,
            &state,
            Path::new("."),
            None,
            &overrides,
        )
    }

    /// Only a recorded, undeclared microsecond column of a SQL Server load into a kept table reaches the source probe.
    #[test]
    fn only_a_kept_recorded_microsecond_column_reaches_the_probe() {
        const BQ: &str = "load: { target: bigquery, project: p, dataset: d }\n";
        const CH: &str = "load: { target: clickhouse, url: \"http://127.0.0.1:1\", database: d, user: u, password_env: P }\n";
        const FULL: &str = "mode: full";
        const INC: &str = "mode: incremental\n    cursor_column: id";
        const KEPT: &str = "    columns: { at: timestamp }\n";
        const NS: &str = "    columns: { at: timestamp_ns }\n";
        let us = TimeUnit::Microsecond;
        for (load, mode) in [(BQ, FULL), (BQ, INC), (CH, INC)] {
            let err = guard("mssql", load, mode, "", us).expect_err(load);
            assert!(!err.to_string().contains("recorded"), "{err:#}");
        }
        for (source, load, mode, extra, unit) in [
            ("mssql", CH, FULL, "", us),
            ("mssql", "", INC, "", us),
            ("postgres", BQ, INC, "", us),
            ("mssql", BQ, INC, KEPT, us),
            ("mssql", BQ, INC, NS, us),
            ("mssql", BQ, INC, "", TimeUnit::Nanosecond),
        ] {
            guard(source, load, mode, extra, unit)
                .unwrap_or_else(|e| panic!("{source} {load} {mode} {extra} {unit:?}: {e:#}"));
        }
    }

    /// Each recorded microsecond kind is declared by its own keyword.
    #[test]
    fn each_recorded_microsecond_kind_takes_its_own_declaration() {
        let (_, config, _) = kept_microseconds();
        let us = TimeUnit::Microsecond;
        let time = LoadSpecColumn {
            rivet_type: RivetType::Time { unit: us },
            ..timestamp("t", us, false)
        };
        let columns = [
            timestamp("naive", us, false),
            timestamp("zoned", us, true),
            time,
            timestamp("nanos", TimeUnit::Nanosecond, false),
        ];
        let state = state_recording(&config, &columns);
        let recorded = recorded_microseconds(
            &config.source,
            "orders",
            vec![None],
            &state,
            &ColumnOverrides::new(),
        )
        .unwrap();
        let declared: Vec<(&str, &str)> = recorded
            .iter()
            .map(|r| (r.column.as_str(), r.declare))
            .collect();
        assert_eq!(
            declared,
            [
                ("naive", "timestamp"),
                ("zoned", "timestamp_tz"),
                ("t", "time")
            ]
        );
    }

    /// The refusal carries its code and prints the declaration per column, qualified by table for a multiplex unit.
    #[test]
    fn the_unit_refusal_prints_the_declaration_of_each_changed_column() {
        let at = Recorded {
            table: None,
            column: "at".into(),
            declare: "timestamp",
        };
        let t = Recorded {
            table: None,
            column: "t".into(),
            declare: "time",
        };
        let made = Recorded {
            table: Some("dbo.orders".into()),
            column: "made".into(),
            declare: "timestamp_tz",
        };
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
        assert!(delivered_at_nanoseconds(&at, None, &ns));
        assert!(!delivered_at_nanoseconds(&at, None, &us));
        assert!(!delivered_at_nanoseconds(&at, None, &other));
        assert!(!delivered_at_nanoseconds(&at, Some("dbo.orders"), &ns));
        let times = [TypeMapping::from_source(
            &SourceColumn::simple("t", "time", false),
            RivetType::Time {
                unit: TimeUnit::Nanosecond,
            },
        )];
        assert!(delivered_at_nanoseconds(&t, None, &times));
        let stamp_t = [nanos("t", "datetime2", TimeUnit::Nanosecond)];
        assert!(!delivered_at_nanoseconds(&t, None, &stamp_t));
        let time_at = [TypeMapping::from_source(
            &SourceColumn::simple("at", "time", false),
            RivetType::Time {
                unit: TimeUnit::Nanosecond,
            },
        )];
        assert!(!delivered_at_nanoseconds(&at, None, &time_at));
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
            refuse_unchecked_microseconds(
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
        for (kind, written, recorded, now, declared) in [
            ("mssql", Some(other.as_str()), us, ns, &[][..]),
            ("mssql", Some(&yaml("")), us, ns, &[]),
            ("mssql", Some(&kept), us, us, &[]),
            ("mssql", None, us, us, &[]),
            ("mssql", None, ns, ns, &[]),
            ("mssql", None, us, ns, &["at"]),
            ("postgres", None, us, ns, &[]),
        ] {
            outcome(kind, written, recorded, now, declared)
                .unwrap_or_else(|e| panic!("{kind} {written:?} {recorded:?} {now:?}: {e:#}"));
        }
    }
}
