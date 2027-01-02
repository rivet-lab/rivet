//! The type probe of one export: its resolver units and their mappings, read on an open source connection.

use crate::config::{Config, ExportConfig, ExportMode, SourceType};
use crate::error::Result;
use crate::source;
use crate::source::catalog::primary_key_of;
use crate::source::cdc::PositionStore as _;
use crate::source::engine_interface::{
    EngineInterface, KeptConnections, RecordedKeyTypes, SourceLink, UnresolvedCapture,
};
use crate::sql::{Statement, TableName};
use crate::types::ColumnOverrides;
use crate::types::narrowing::downgrade_narrowing_overrides;
use rivet_load::facade::cdc_position::StreamPosition;

/// The `(table, query)` units one export resolves to for type resolution.
pub fn report_units(
    export: &ExportConfig,
    config_dir: &std::path::Path,
    params: Option<&std::collections::BTreeMap<String, String>>,
) -> Result<Vec<(Option<String>, Statement)>> {
    match export.multiplex_tables() {
        Some(tables) => tables
            .iter()
            .map(|t| {
                crate::source::cdc::validate_table_ident(t)?;
                Ok((Some(t.clone()), TableName::written(t).select_all()))
            })
            .collect(),
        None => Ok(vec![(None, export.resolve_query(config_dir, params)?)]),
    }
}

/// [`refuse_override_wire_mismatch`] on the caller's open source connection.
pub fn refuse_override_wire_mismatch_on(
    src: &mut dyn source::Source,
    config: &Config,
    export: &ExportConfig,
    column_overrides: &ColumnOverrides,
    config_dir: &std::path::Path,
    params: Option<&std::collections::BTreeMap<String, String>>,
) -> Result<()> {
    if column_overrides.is_empty() {
        return Ok(());
    }
    for (table, query) in report_units(export, config_dir, params)? {
        let overrides = unit_overrides(export, table.as_deref(), column_overrides);
        if is_stream(export) {
            source::cdc::stream_override_refusal(src, &query, &overrides)?;
            continue;
        }
        source::refuse_override_wire_mismatch(
            src,
            config.source.source_type,
            export.table.as_deref(),
            &query,
            &overrides,
        )?;
    }
    Ok(())
}

/// Whether the export's types are the CDC change-event builder's, not the batch reader's.
pub fn is_stream(export: &ExportConfig) -> bool {
    ReadAs::of(export) == ReadAs::Stream
}

/// The `columns:` overrides that apply to ONE resolver unit.
pub fn unit_overrides(
    export: &ExportConfig,
    table: Option<&str>,
    all: &ColumnOverrides,
) -> ColumnOverrides {
    crate::types::overrides_for_unit(all, table.or(export.table.as_deref()))
}

/// The columns the source declares finer than a microsecond: of `relation` by the catalog, of `query` by its description when there is no relation.
pub fn finer_than_microsecond_of(
    src: &mut dyn source::Source,
    relation: Option<&str>,
    query: &Statement,
    export: &str,
) -> Vec<String> {
    let (read, what) = match relation {
        Some(relation) => (
            src.catalog()
                .finer_than_microsecond_columns(TableName::written(relation)),
            relation,
        ),
        None => (
            seeded!(
                "load-key-query-finer-unread",
                Ok(Vec::new()),
                src.catalog().finer_than_microsecond_in_query(query)
            ),
            "the export query",
        ),
    };
    read.unwrap_or_else(|e| {
        log::warn!(
            target: "rivet::preflight::type_report",
            "export '{export}': could not read the sub-microsecond columns of `{what}`: {e:#}"
        );
        Vec::new()
    })
}

/// How the run reads the query a type probe asks about.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadAs {
    /// The change stream of a table.
    Stream,
    /// The query is the statement the run sends.
    Statement,
    /// The run wraps the query: a chunk, a cursor, a time window, a partition.
    Derived,
}

impl ReadAs {
    /// How the run of `export` reads its query.
    pub fn of(export: &ExportConfig) -> Self {
        match export.mode {
            ExportMode::Cdc => Self::Stream,
            ExportMode::Full
                if export.partition_by.is_none()
                    && export.partition_window.is_none()
                    && export.split.is_none() =>
            {
                Self::Statement
            }
            ExportMode::Full
            | ExportMode::Incremental
            | ExportMode::Chunked
            | ExportMode::TimeWindow => Self::Derived,
        }
    }

    /// How the batch run of `plan` reads its [`typed_query`](crate::plan::ResolvedRunPlan::typed_query).
    pub fn by(plan: &crate::plan::ResolvedRunPlan) -> Self {
        match plan.strategy {
            _ if plan.catalog_query.is_some() => Self::Derived,
            crate::plan::ExtractionStrategy::Snapshot => Self::Statement,
            crate::plan::ExtractionStrategy::Incremental(_)
            | crate::plan::ExtractionStrategy::Chunked(_)
            | crate::plan::ExtractionStrategy::Keyset(_)
            | crate::plan::ExtractionStrategy::TimeWindow { .. } => Self::Derived,
        }
    }
}

/// The columns of `query` as a run that reads it so sees them.
fn described(
    src: &mut dyn source::Source,
    read: ReadAs,
    query: &Statement,
    column_overrides: &ColumnOverrides,
) -> Result<Vec<crate::types::TypeMapping>> {
    match read {
        ReadAs::Statement => src.catalog().statement_mappings(query, column_overrides),
        ReadAs::Stream | ReadAs::Derived => src.catalog().type_mappings(query, column_overrides),
    }
}

/// One unit's resolved mappings, with overrides that narrow the source type downgraded to lossy.
pub fn probe_mappings(
    src: &mut dyn source::Source,
    read: ReadAs,
    query: &Statement,
    column_overrides: &ColumnOverrides,
) -> Result<Vec<crate::types::TypeMapping>> {
    let mut mappings = if read == ReadAs::Stream {
        let detected = described(src, read, query, &ColumnOverrides::new())?;
        source::cdc::refuse_by_override_table(src, query, &detected, column_overrides)?;
        detected
            .into_iter()
            .map(|m| source::cdc::retype_for_stream(m, column_overrides))
            .collect::<Result<Vec<_>>>()?
    } else {
        described(src, read, query, column_overrides)?
    };

    let src = std::cell::RefCell::new(src);
    downgrade_narrowing_overrides(
        &mut mappings,
        column_overrides,
        || described(*src.borrow_mut(), read, query, &ColumnOverrides::new()),
        || {
            src.borrow_mut()
                .catalog()
                .finer_than_microsecond_in_query(query)
        },
    )?;
    if read != ReadAs::Stream && seeded!("check-run-refusal-split", false, true) {
        mappings = mappings.into_iter().map(refuse_unmapped).collect();
    }
    Ok(mappings)
}

/// The mappings of a read that described its own columns, graded as [`probe_mappings`] grades them.
pub fn described_mappings(
    described: &source::Described<'_>,
    column_overrides: &ColumnOverrides,
) -> Result<Vec<crate::types::TypeMapping>> {
    let mut mappings = (described.typed)(column_overrides)?;
    downgrade_narrowing_overrides(
        &mut mappings,
        column_overrides,
        || (described.typed)(&ColumnOverrides::new()),
        || match &described.finer {
            Some(finer) => Ok(finer.all()),
            None => crate::rivet_bail!(
                crate::error::codes::SOURCE_QUERY_FAILED,
                "the server did not describe the query's result columns"
            ),
        },
    )?;
    Ok(if seeded!("check-run-refusal-split", false, true) {
        mappings.into_iter().map(refuse_unmapped).collect()
    } else {
        mappings
    })
}

/// A batch column no Arrow type carries is refused, under every policy, with the reason its mapping names.
fn refuse_unmapped(m: crate::types::TypeMapping) -> crate::types::TypeMapping {
    if m.arrow_type.is_some() || m.refusal.is_some() {
        return m;
    }
    let reason = if let crate::types::RivetType::Unsupported { reason, .. } = &m.rivet_type {
        reason.clone()
    } else {
        "no Rivet mapping for this source type".to_string()
    };
    m.with_refusal(reason)
}

/// What to do when a CDC capture instance cannot be resolved to its relation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnUnresolvedCapture {
    /// Type the configured relation and warn — the preflight's stance.
    Degrade,
    /// Refuse: a wrong warehouse schema is worse than no answer.
    Fail,
}

/// Can the configured `table:` name its relation WITHOUT the catalog?
fn degrade_is_unambiguous(configured: Option<&str>) -> bool {
    configured.is_some_and(|t| t.contains('.'))
}

/// Must an unresolvable capture instance REFUSE, rather than degrade?
fn unresolved_capture_is_fatal(
    on_unresolved: OnUnresolvedCapture,
    configured: Option<&str>,
) -> bool {
    on_unresolved == OnUnresolvedCapture::Fail && !degrade_is_unambiguous(configured)
}

/// One resolver unit: the report's table, its probe query, and the relation that holds its primary key.
pub struct ReportUnit {
    pub table: Option<String>,
    pub query: Statement,
    pub relation: Option<String>,
}

/// Where the config of an export stands, and the state its runs keep.
#[derive(Clone, Copy)]
pub struct ConfigAt<'a> {
    pub path: &'a str,
    pub state: Option<&'a crate::state::StateStore>,
}

impl ConfigAt<'_> {
    /// The folder the config's relative paths start from.
    pub fn dir(&self) -> &std::path::Path {
        let dir = std::path::Path::new(self.path).parent();
        dir.unwrap_or_else(|| std::path::Path::new("."))
    }
}

/// The export's resolver units, a capture instance resolved to the relation it captures.
pub fn resolved_units(
    reach: SourceReach<'_>,
    config: &Config,
    export: &ExportConfig,
    at: ConfigAt<'_>,
    params: Option<&std::collections::BTreeMap<String, String>>,
    on_unresolved: OnUnresolvedCapture,
) -> Result<Vec<ReportUnit>> {
    let SourceReach { engines, link } = reach;
    let mut units: Vec<ReportUnit> = report_units(export, at.dir(), params)?
        .into_iter()
        .map(|(table, query)| ReportUnit {
            relation: table.clone().or_else(|| export.table.clone()),
            table,
            query,
        })
        .collect();

    if let Some(cdc) = &export.cdc
        && let Some(ci) = &cdc.capture_instance
        && let Some(resolved) =
            engines(config.source.source_type).capture_instance_relation(link, ci)
    {
        let engine = config.source.source_type.key_name();
        let unresolved = match resolved {
            Ok(relation) => {
                for unit in units.iter_mut().filter(|u| u.table.is_none()) {
                    unit.query = TableName::written(&relation).select_all();
                    unit.relation = Some(relation.clone());
                }
                None
            }
            Err(unresolved) => Some(unresolved),
        };
        if let Some(UnresolvedCapture { why, remedy }) = unresolved {
            let configured = export.table.as_deref();
            if unresolved_capture_is_fatal(on_unresolved, configured) {
                crate::rivet_bail!(
                    crate::error::codes::SOURCE_CDC_TABLE_UNRESOLVED,
                    "{engine}: {why}, and `table: {}` is a BARE name — which relation it \
                         means depends on the connection's default schema, so rivet cannot \
                         say what these artifacts hold. The warehouse schema is planned \
                         from this report, so guessing would create the load table with \
                         one relation's columns and feed it another's parquet, with every \
                         name matching and every count agreeing. {remedy}. Qualifying \
                         `table:` as `schema.table` also works, but change it knowingly: \
                         the warehouse table name is derived from it (a dot folds to an \
                         underscore), so the load would start writing to a DIFFERENT, \
                         empty table and leave the current one behind.",
                    configured.unwrap_or("<none>")
                );
            }
            log::warn!(
                target: "rivet::preflight::type_report",
                "{engine}: {why} — typing `{}` as the connection resolves it. {}",
                configured.unwrap_or("the export"),
                if degrade_is_unambiguous(configured) {
                    "The name is schema-qualified, so it means one relation on any \
                     connection — but rivet could not confirm it is the one the \
                     capture instance emits; `rivet run` checks that against the \
                     catalog and will refuse if they disagree."
                } else {
                    "The name is BARE, so this is whatever the connection's default \
                     schema resolves it to — qualify it as `schema.table` if the \
                     captured relation lives elsewhere (note that changes the \
                     warehouse table name, which is derived from it)."
                }
            );
        }
    }
    if seeded!(
        "check-type-report-probes-the-base-under-grants",
        false,
        config.source.columns_from_grants()
    ) {
        let tables: Vec<String> = units.iter().filter_map(|u| u.relation.clone()).collect();
        if tables.is_empty()
            && !is_stream(export)
            && seeded!("check-asks-the-grants-of-a-query", false, true)
        {
            return Ok(units);
        }
        let readable = engines(config.source.source_type).readable_columns(link, &tables)?;
        for unit in &mut units {
            if let Some(r) = unit.relation.as_ref().and_then(|t| readable.get(t)) {
                unit.query = r.select.clone();
            }
        }
    }
    read_with_key_types(reach, config, export, at, &mut units)?;
    Ok(units)
}

/// The key types the position of a stream records, and whether there is one yet; `None` for an export that is no stream.
fn delivered_key_types(
    SourceReach { engines, .. }: SourceReach<'_>,
    config: &Config,
    export: &ExportConfig,
    at: ConfigAt<'_>,
) -> Result<Option<(Box<dyn RecordedKeyTypes>, bool)>> {
    if !is_stream(export) {
        return Ok(None);
    }
    let engine = engines(config.source.source_type);
    let position = StreamPosition::of(config, export, at.path, at.state);
    let keyed = engine.cdc_keyed_tables(config, export);
    let recorded = engine.recorded_cdc_key_types(&position, &keyed)?;
    Ok(Some((recorded, position.load()?.is_some())))
}

/// Have each of `units` a stream delivers with the type of its keys read so: as its position records, or as its first run would record.
fn read_with_key_types(
    reach: SourceReach<'_>,
    config: &Config,
    export: &ExportConfig,
    at: ConfigAt<'_>,
    units: &mut [ReportUnit],
) -> Result<()> {
    let Some((mut key_types, started)) = delivered_key_types(reach, config, export, at)? else {
        return Ok(());
    };
    if !started {
        key_types = key_types.as_recorded_anew(reach.link.url, reach.link.tls)?;
    }
    for unit in units {
        let typed = (unit.relation.as_deref())
            .and_then(|relation| key_types.typed_read(relation, &unit.query));
        if let Some(typed) = typed {
            unit.query = typed;
        }
    }
    Ok(())
}

/// What the scan-free probe `ask` reads over a connection kept to the source, or a new one, which is kept for the next question.
pub fn on_source<T>(
    reach: SourceReach<'_>,
    config: &Config,
    ask: impl FnOnce(&mut dyn source::Source) -> Result<T>,
) -> Result<T> {
    let SourceReach { engines, link } = reach;
    let mut src = match link.kept.take() {
        Some(src) => src,
        None => engines(config.source.source_type).connect(
            link.url,
            link.tls,
            config.source.mongo.as_ref(),
        )?,
    };
    let told = ask(src.as_mut())?;
    link.kept.give(src);
    Ok(told)
}

/// Where a probe reaches its source: the engine assembly and the link to the source.
#[derive(Clone, Copy)]
pub struct SourceReach<'a> {
    pub engines: fn(SourceType) -> &'static dyn EngineInterface,
    pub link: SourceLink<'a>,
}

/// What a successful run records for the load about one unit.
pub struct CapturedUnit {
    pub table: Option<String>,
    pub mappings: Vec<crate::types::TypeMapping>,
    pub primary_key: Option<Vec<String>>,
    pub finer_than_microsecond: Vec<String>,
}

/// Capture from the source, at run time, everything `rivet load` later plans from without it.
pub fn capture_load_units(
    engines: fn(SourceType) -> &'static dyn EngineInterface,
    config: &Config,
    export: &ExportConfig,
    column_overrides: &ColumnOverrides,
    at: ConfigAt<'_>,
    params: Option<&std::collections::BTreeMap<String, String>>,
    kept: &dyn KeptConnections,
) -> Result<Vec<CapturedUnit>> {
    let url = config.source.resolve_url()?;
    let url = url.expose();
    let tls = config.source.tls.as_ref();
    let reach = SourceReach {
        engines,
        link: SourceLink { url, tls, kept },
    };
    let units = resolved_units(reach, config, export, at, params, OnUnresolvedCapture::Fail)?;
    let delivered = delivered_key_types(reach, config, export, at)?;
    on_source(reach, config, |src| {
        let captured = |unit: ReportUnit| {
            let relation = unit.relation.clone();
            let mut told = captured_unit(src, export, column_overrides, unit)?;
            if let (Some((types, _)), Some(relation)) = (&delivered, &relation) {
                types.label_keys(relation, &mut told.mappings);
            }
            Ok(told)
        };
        units.into_iter().map(captured).collect()
    })
}

/// One unit as the load later plans from it: its mappings, key and sub-microsecond columns, each read once.
fn captured_unit(
    src: &mut dyn source::Source,
    export: &ExportConfig,
    column_overrides: &ColumnOverrides,
    unit: ReportUnit,
) -> Result<CapturedUnit> {
    let overrides = unit_overrides(export, unit.table.as_deref(), column_overrides);
    let mappings = probe_mappings(src, ReadAs::of(export), &unit.query, &overrides)?;
    let primary_key = match unit.relation.as_deref() {
        Some(relation) => primary_key_of(src.catalog(), &export.name, TableName::written(relation))
            .map(|key| {
                let columns = mappings
                    .iter()
                    .map(crate::types::TypeMapping::name_and_native);
                crate::types::with_key_types(key, columns)
            }),
        None => None,
    };
    let finer_than_microsecond =
        finer_than_microsecond_of(src, unit.relation.as_deref(), &unit.query, &export.name);
    Ok(CapturedUnit {
        table: unit.table,
        mappings,
        primary_key,
        finer_than_microsecond,
    })
}

#[cfg(test)]
mod tests {
    use crate::plan::type_probe;
    use crate::source::cdc::{Position, PositionStore as _, ReadTo};
    use rivet_load::facade::cdc_position::StreamPosition;

    /// A question is asked over the kept connection, which waits for the next one after an answer and not after a refusal.
    #[test]
    fn a_question_hands_its_connection_to_the_next() {
        use crate::source::catalog::scripted::ScriptedSource;
        use crate::source::engine_interface::{
            KeepsOne, KeptConnections as _, ReadsNothing, SourceLink,
        };
        let config = crate::config::Config::from_yaml(
            "source: { type: postgres, url: \"postgresql://u@127.0.0.1:1/d\" }\nexports:\n  - { name: e, table: t, mode: full, format: parquet, destination: { type: local, path: ./out } }\n",
        )
        .unwrap();
        let kept = KeepsOne::default();
        kept.give(Box::new(ScriptedSource::default()));
        let reach = type_probe::SourceReach {
            engines: |_| {
                &ReadsNothing(crate::types::UnreadTypes(
                    crate::config::SourceType::Postgres,
                ))
            },
            link: SourceLink {
                url: "postgresql://u@127.0.0.1:1/d",
                tls: None,
                kept: &kept,
            },
        };
        for _ in 0..2 {
            assert_eq!(type_probe::on_source(reach, &config, |_| Ok(7)).unwrap(), 7);
        }
        let refused = type_probe::on_source(reach, &config, |_| {
            Err::<(), _>(rivet_core::test_anyhow!("refused"))
        });
        assert!(refused.is_err());
        assert!(kept.take().is_none());
    }

    /// The units of a CDC export are read with the type of their keys where its position records it, in the state or still in a file, or where a first run would record it; a key takes the column that types it, and another mode is not asked.
    #[test]
    fn a_unit_is_read_with_the_type_of_its_keys_as_its_stream_delivers_it() {
        use crate::config::SourceType;
        use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};
        use crate::source::engine_interface::{ReadsNothing, SourceLink};
        use crate::types::{RivetType, SourceColumn, TypeMapping, key_type_native};
        const TYPED: &str = "SELECT * FROM t WITH THE TYPE OF ITS KEY";
        let dir = tempfile::tempdir().unwrap();
        let config = |mode: &str| {
            crate::config::Config::from_yaml(&format!(
                "source: {{ type: mongo, url: \"mongodb://u@127.0.0.1:1/d?serverSelectionTimeoutMS=300\" }}\nexports:\n  - {{ name: e, table: t, {mode}, format: parquet, destination: {{ type: local, path: ./out }} }}\n",
            ))
            .unwrap()
        };
        let reach = type_probe::SourceReach {
            engines: |_| &ReadsNothing(crate::types::UnreadTypes(SourceType::Mongo)),
            link: SourceLink::alone(
                "mongodb://u@127.0.0.1:1/d?serverSelectionTimeoutMS=300",
                None,
            ),
        };
        let path = dir.path().join("rivet.yaml").display().to_string();
        let state = crate::state::StateStore::open(&path).unwrap();
        let units = |mode: &str| {
            let config = config(mode);
            let export = &config.exports[0];
            let at = type_probe::ConfigAt {
                path: &path,
                state: Some(&state),
            };
            let fail = type_probe::OnUnresolvedCapture::Fail;
            type_probe::resolved_units(reach, &config, export, at, None, fail).unwrap()
        };
        let cdc = "mode: cdc, cdc: { checkpoint: ./cp.json }";
        assert_eq!(units(cdc)[0].query, TYPED, "before the first run");
        assert_eq!(units("mode: full")[0].query, "SELECT * FROM t");
        std::fs::write(dir.path().join("cp.json"), "{}").unwrap();
        assert_eq!(units(cdc)[0].query, "SELECT * FROM t");
        std::fs::write(dir.path().join("cp.json"), "{\"t\": 2}").unwrap();
        assert_eq!(units(cdc)[0].query, TYPED);
        std::fs::remove_file(dir.path().join("cp.json")).unwrap();
        let keep = |position: serde_json::Value| {
            let config = config(cdc);
            StreamPosition::of(&config, &config.exports[0], &path, Some(&state))
                .save(&ReadTo::delivered(Position::new(position)))
                .unwrap();
        };
        keep(serde_json::json!({"u": 1}));
        assert_eq!(
            units(cdc)[0].query,
            "SELECT * FROM t",
            "kept in the state DB"
        );
        keep(serde_json::json!({"t": 2}));
        let unit = units(cdc).remove(0);
        assert_eq!(unit.query, TYPED, "kept in the state DB");

        let column = |name: &str, native: &str| {
            let column = SourceColumn::simple(name, native, false);
            TypeMapping::from_source(&column, RivetType::String)
        };
        let columns = vec![
            column("k", "mixed"),
            column("k_type", &key_type_native("k")),
        ];
        let catalog = ScriptedCatalog::default()
            .mapping(columns)
            .key_with(|_| Ok(Some(vec!["k".to_string()])));
        let mut src = ScriptedSource::over(catalog);
        let config = config(cdc);
        let none = crate::types::ColumnOverrides::default();
        let told = type_probe::captured_unit(&mut src, &config.exports[0], &none, unit).unwrap();
        assert_eq!(told.primary_key.unwrap(), ["k", "k_type"]);
    }

    /// What a run records for the load names a key column by every type its stream delivered so far.
    #[test]
    fn a_captured_unit_names_its_key_by_what_the_stream_delivered() {
        use crate::config::SourceType;
        use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};
        use crate::source::engine_interface::{KeepsOne, KeptConnections as _, ReadsNothing};
        use crate::types::{ColumnOverrides, RivetType, SourceColumn, TypeMapping};
        let dir = tempfile::tempdir().unwrap();
        let config = crate::config::Config::from_yaml(
            "source: { type: mongo, url: \"mongodb://u@127.0.0.1:1/d?serverSelectionTimeoutMS=300\" }\nexports:\n  - { name: e, table: t, mode: cdc, cdc: { checkpoint: ./cp.json }, format: parquet, destination: { type: local, path: ./out } }\n",
        )
        .unwrap();
        let path = dir.path().join("rivet.yaml").display().to_string();
        let at = type_probe::ConfigAt {
            path: &path,
            state: None,
        };
        let named = |checkpoint: &str| {
            std::fs::write(dir.path().join("cp.json"), checkpoint).unwrap();
            let column = SourceColumn::simple("k", "text", false);
            let columns = vec![TypeMapping::from_source(&column, RivetType::String)];
            let catalog = ScriptedCatalog::default()
                .mapping(columns)
                .key_with(|_| Ok(Some(vec!["k".to_string()])));
            let kept = KeepsOne::default();
            kept.give(Box::new(ScriptedSource::over(catalog)));
            let units = type_probe::capture_load_units(
                |_| &ReadsNothing(crate::types::UnreadTypes(SourceType::Mongo)),
                &config,
                &config.exports[0],
                &ColumnOverrides::default(),
                at,
                None,
                &kept,
            );
            units.unwrap()[0].mappings[0].source_native_type.clone()
        };
        assert_eq!(named("{\"of many:\": [\"t\"]}"), "mixed");
        assert_eq!(named("{}"), "text");
    }

    /// A window over the query, by `partition_by` or `--split`, makes a full read a derived one, for the export and for its plan, and the plan types the query under it.
    #[test]
    fn a_windowed_export_is_typed_by_the_query_under_its_window() {
        use type_probe::ReadAs;
        let config = crate::config::Config::from_yaml(
            "source: { type: postgres, url: \"postgresql://u@127.0.0.1:1/d\" }\nexports:\n  - { name: e, query: \"SELECT 1\", mode: full, format: parquet, destination: { type: local, path: ./out } }\n",
        )
        .unwrap();
        let mut export = config.exports[0].clone();
        assert_eq!(ReadAs::of(&export), ReadAs::Statement);
        export.partition_window = Some(crate::config::PartitionSynth {
            parent: "e".into(),
            column: "d".into(),
            range: None,
        });
        assert_eq!(ReadAs::of(&export), ReadAs::Derived);
        export.partition_window = None;
        export.split = Some(crate::config::SplitSynth {
            parent: "e".into(),
            key_column: "id".into(),
            lo: None,
            hi: None,
        });
        assert_eq!(ReadAs::of(&export), ReadAs::Derived);

        let mut plan = crate::plan::test_support::test_plan();
        plan.strategy = crate::plan::ExtractionStrategy::Snapshot;
        plan.base_query = crate::sql::Statement::in_test("wrapped");
        assert_eq!(
            (ReadAs::by(&plan), plan.typed_query()),
            (
                ReadAs::Statement,
                &crate::sql::Statement::in_test("wrapped")
            )
        );
        plan.catalog_query = Some(crate::sql::Statement::in_test("own"));
        assert_eq!(
            (ReadAs::by(&plan), plan.typed_query()),
            (ReadAs::Derived, &crate::sql::Statement::in_test("own"))
        );
    }

    /// A read's description is graded as a type question is: a declared type that cuts a finer column is lossy, also when the source could not say, and a type no Arrow type carries is refused.
    #[test]
    fn a_reads_description_is_graded_like_a_type_question() {
        use crate::source::{Described, Finer};
        use crate::types::{
            ColumnOverrides, RivetType, SourceColumn, TimeUnit, TypeFidelity, TypeMapping,
        };
        let micros = || RivetType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: None,
        };
        let graded = |finer: Option<Finer>, declared: &ColumnOverrides| {
            let typed = |_: &ColumnOverrides| {
                let odd = RivetType::Unsupported {
                    native_type: "odd".into(),
                    reason: "no such type".into(),
                };
                Ok([("at", micros()), ("odd", odd)]
                    .map(|(n, t)| {
                        TypeMapping::from_source(&SourceColumn::simple(n, "native", true), t)
                    })
                    .to_vec())
            };
            type_probe::described_mappings(
                &Described {
                    typed: &typed,
                    finer,
                },
                declared,
            )
            .unwrap()
        };
        let fine = || {
            Some(Finer {
                timestamps: vec!["at".into()],
                times: Vec::new(),
            })
        };
        let declared = ColumnOverrides::from([("at".to_string(), micros())]);
        let own = ColumnOverrides::new();
        for (finer, declared, lossy) in [
            (fine(), &declared, true),
            (None, &declared, true),
            (Some(Finer::default()), &declared, false),
            (fine(), &own, false),
        ] {
            let columns = graded(finer, declared);
            assert_eq!(columns[0].fidelity == TypeFidelity::Lossy, lossy);
            assert!(columns[1].refusal.is_some());
        }
    }

    /// The load capture records the key the source's catalog answers for the unit's relation, and none without a relation.
    #[test]
    fn the_load_capture_records_the_catalog_key_of_the_units_relation() {
        use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};
        use crate::types::ColumnOverrides;
        let config = crate::config::Config::from_yaml(
            "source: { type: postgres, url: \"postgresql://u@127.0.0.1:1/d\" }\nexports:\n  - { name: e, query: \"SELECT 1\", mode: full, format: parquet, destination: { type: local, path: ./out } }\n",
        )
        .unwrap();
        let capture = |relation: Option<&str>| {
            let mut src = ScriptedSource::over(
                ScriptedCatalog::default().key_with(|table| Ok(Some(vec![format!("{table}_id")]))),
            )
            .exports_nothing();
            let unit = type_probe::ReportUnit {
                table: None,
                query: crate::sql::Statement::in_test("q"),
                relation: relation.map(str::to_string),
            };
            type_probe::captured_unit(&mut src, &config.exports[0], &ColumnOverrides::new(), unit)
                .unwrap()
                .primary_key
        };
        assert_eq!(capture(Some("T")), Some(vec!["T_id".to_string()]));
        assert_eq!(capture(None), None);
    }

    /// A full export sends its query as the statement unless it is partitioned; every other batch read wraps it.
    #[test]
    fn only_an_unpartitioned_full_export_is_read_as_its_own_statement() {
        use crate::plan::type_probe::{ExportMode, ReadAs};
        let read = |mode: ExportMode, partition: Option<&str>| {
            let mut export = crate::config::sample_export("e");
            export.mode = mode;
            export.partition_by = partition.map(str::to_string);
            ReadAs::of(&export)
        };
        assert_eq!(read(ExportMode::Full, None), ReadAs::Statement);
        assert_eq!(read(ExportMode::Full, Some("day")), ReadAs::Derived);
        assert_eq!(read(ExportMode::Cdc, None), ReadAs::Stream);
        for mode in [
            ExportMode::Incremental,
            ExportMode::Chunked,
            ExportMode::TimeWindow,
        ] {
            assert_eq!(read(mode, None), ReadAs::Derived, "{mode:?}");
        }
    }

    /// The two callers must DIVERGE, and only where divergence is warranted.
    #[test]
    fn only_a_bare_name_makes_an_unresolvable_capture_fatal_and_only_for_the_load() {
        use crate::plan::type_probe::{
            OnUnresolvedCapture as On, degrade_is_unambiguous, unresolved_capture_is_fatal,
        };

        assert!(unresolved_capture_is_fatal(On::Fail, Some("orders")));
        assert!(!unresolved_capture_is_fatal(On::Fail, Some("dbo.orders")));

        assert!(!unresolved_capture_is_fatal(On::Degrade, Some("orders")));
        assert!(!unresolved_capture_is_fatal(
            On::Degrade,
            Some("dbo.orders")
        ));

        assert!(unresolved_capture_is_fatal(On::Fail, None));
        assert!(!degrade_is_unambiguous(None));
    }

    /// A batch column with no Arrow type is refused under every policy, with its reason; the rest is untouched.
    #[test]
    fn an_unmapped_batch_column_is_refused_under_every_policy_and_nothing_else_is() {
        use crate::types::policy::TypePolicy;
        use crate::types::{RivetType, SourceColumn, TypeMapping};
        let col = |name: &str, t: RivetType| {
            TypeMapping::from_source(&SourceColumn::simple(name, "native", true), t)
        };
        let unmapped = col(
            "net",
            RivetType::Unsupported {
                native_type: "cidr".into(),
                reason: "no arrow type".into(),
            },
        );
        let refused = type_probe::refuse_unmapped(unmapped);
        assert_eq!(refused.refusal.as_deref(), Some("no arrow type"));
        for policy in [TypePolicy::warn_only(), TypePolicy::strict()] {
            let v = policy.validate(std::slice::from_ref(&refused));
            assert!(v.len() == 1 && v[0].fatal && v[0].refused, "{v:?}");
        }
        let mapped = col("id", RivetType::Int64);
        assert_eq!(type_probe::refuse_unmapped(mapped.clone()).refusal, None);
        let own = col(
            "x",
            RivetType::Unsupported {
                native_type: "t".into(),
                reason: "r".into(),
            },
        )
        .with_refusal("own remedy");
        assert_eq!(
            type_probe::refuse_unmapped(own).refusal.as_deref(),
            Some("own remedy")
        );
    }
}
