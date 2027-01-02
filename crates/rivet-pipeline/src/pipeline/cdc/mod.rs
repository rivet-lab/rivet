//! The CDC capture: open the change stream, resolve each table, drive the file sink.

mod hold;
pub(crate) mod sink;

use crate::error::Result;
pub use crate::pipeline::cdc::hold::Hold;
use crate::source::catalog::{CapturedTable, ColumnMark};
use crate::source::cdc::{
    CdcConfig, CdcSchemaResolver, PeekBound, RowImage, create_change_stream, partition_guard,
    undeclared_key_column,
};
use crate::source::engine_interface::KeptConnections;

/// One table's destination wiring for a capture — see [`CdcCapture::outputs`].
pub struct CaptureOutput<'a> {
    pub table: String,
    pub dest: &'a dyn crate::destination::Destination,
    pub dest_uri: String,
    /// The export's `columns:` type overrides for THIS table.
    pub overrides: crate::types::ColumnOverrides,
    /// `exports[].meta_columns.row_hash` — the drain must emit the SAME hash column the snapshot leg does, or the warehouse table ends up half-populated.
    pub row_hash: crate::config::RowHash,
    /// The partition budget this table's change parts keep (changelog layout only).
    pub partition: Option<crate::plan::rollover::PartitionRollover>,
    /// The partition key a change must not move (base-and-buffer layout only).
    pub partition_guard: Option<partition_guard::PartitionGuard>,
    /// The load's declared merge key; `None` reads the table's primary key at open.
    pub key: Option<Vec<String>>,
}

/// Judges the resolved columns of one table, named as captured and as read, with their marks when they are told and its source's catalog at hand, and answers with what its earlier rows hold.
pub(crate) type SchemaGate<'a> = dyn Fn(
        &str,
        &str,
        &[crate::types::TypeMapping],
        Option<Vec<ColumnMark>>,
        &mut dyn crate::source::catalog::Catalog,
    ) -> Result<crate::pipeline::cdc_added::Earlier>
    + 'a;

/// Names the refusal a run reports for an open that failed.
pub(crate) type RefusedOpen<'a> = dyn Fn(anyhow::Error) -> anyhow::Error + 'a;

/// Everything needed to capture a change stream to typed files, assembled once.
pub struct CdcCapture<'a> {
    /// `exports[].name` — recorded into each manifest's `export_family` so the load's shared-prefix guard groups the drain with its snapshot leg by what was WRITTEN, not by re-deriving it from the table string.
    pub export_name: String,
    pub cdc_cfg: CdcConfig,
    pub outputs: Vec<CaptureOutput<'a>>,
    /// The `columns:` of the export as declared, before each table takes its own.
    pub overrides: crate::types::ColumnOverrides,
    pub format: crate::config::FormatType,
    pub max_events: Option<usize>,
    pub rollover: usize,
    pub rollover_memory_bytes: Option<usize>,
    /// RFC3339 stamps the caller owns (`Utc::now()` is theirs to call).
    pub run_id: String,
    pub started_at: String,
    /// The central ledger.
    pub state: Option<&'a crate::state::StateStore>,
    /// Judges each table's resolved columns before any change is read; an error ends the run unacknowledged.
    pub schema_gate: Option<&'a SchemaGate<'a>>,
    /// The connections the run keeps to the source: the stream reads over one and leaves it there.
    pub kept: &'a dyn KeptConnections,
    /// What the run says of an open refused with the given error; as it is when `None`.
    pub refused_open: Option<&'a RefusedOpen<'a>>,
    /// Where schema resolution reads from.
    pub meta: CaptureMeta<'a>,
    /// The type policy each table's resolved columns pass before any change is read.
    pub policy: crate::types::policy::TypePolicy,
    /// What the run may still do as the holder of its export lease.
    pub hold: Hold<'a>,
}

impl CdcCapture<'_> {
    /// The change stream this capture reads, opened by `engine`; a refused open is named by `refused_open`.
    fn opened(
        &self,
        engine: &dyn crate::source::engine_interface::EngineInterface,
    ) -> Result<Box<dyn crate::source::cdc::ChangeStream>> {
        let peek = PeekBound::Sized(self.rollover);
        let opened = create_change_stream(engine, &self.cdc_cfg, self.kept, peek);
        opened.map_err(|e| match self.refused_open {
            Some(say) => say(e),
            None => e,
        })
    }
}

/// The connection schema resolution reads on: the run's metadata connection lent for the run, or one opened to `source.type`.
pub enum CaptureMeta<'a> {
    Lent(&'a mut (dyn crate::source::Source + 'static)),
    Open(&'static dyn crate::source::engine_interface::EngineInterface),
}

/// The resolver of the `open` stream's schema on the connection `meta` names; every engine judges a denied read.
pub fn schema_resolver<'s>(
    engines: crate::source::engine_interface::Engines,
    meta: CaptureMeta<'s>,
    open: &'static dyn crate::source::engine_interface::EngineInterface,
    url: &crate::secret::Secret,
    tls: Option<&crate::config::TlsConfig>,
) -> Result<CdcSchemaResolver<'s>> {
    let all = (engines.all)();
    match meta {
        CaptureMeta::Lent(src) => Ok(CdcSchemaResolver::lent(open, all, src)),
        CaptureMeta::Open(interface) => {
            CdcSchemaResolver::connect_as(interface, all, url.expose(), tls)
        }
    }
}

/// What the earlier rows hold under the columns of a table, named as captured and as read, once `gate` lets the stream read its `columns`.
fn settled_fills(
    gate: Option<&SchemaGate<'_>>,
    (table, probe): (&str, &str),
    columns: &[crate::types::TypeMapping],
    marks: Option<Vec<ColumnMark>>,
    resolver: &mut CdcSchemaResolver<'_>,
    open: &'static dyn crate::source::engine_interface::EngineInterface,
    overridden: &std::collections::HashSet<String>,
) -> Result<sink::Fills> {
    let earlier = match gate {
        Some(gate) => gate(table, probe, columns, marks, resolver.source().catalog())?,
        None => crate::pipeline::cdc_added::Earlier::default(),
    };
    let fills = sink::Fills::of(columns, earlier.held, open.cdc_cell_rules(), overridden)?;
    Ok(fills.under_new_names(earlier.renamed))
}

/// The relation the catalog is asked about for the captured `table`: the one `stream` resolved it to.
fn read_as(stream: &dyn crate::source::cdc::ChangeStream, table: &str) -> String {
    match stream.resolved_identity(table) {
        Some((schema, table)) => format!("{schema}.{table}"),
        None => table.to_string(),
    }
}

/// A table's probe query, its `columns:` overrides and its `columns_from: grants` readable set.
type Probe = (
    String,
    std::collections::BTreeMap<String, crate::types::RivetType>,
    Option<crate::source::cdc::ReadableColumns>,
);

/// Refuse a stream whose row images lack columns, and warn of what its log leaves out or may drop.
fn admit_row_image(
    stream: &mut dyn crate::source::cdc::ChangeStream,
    tables: &[String],
    engine: crate::config::SourceType,
) -> Result<()> {
    match stream.row_image(tables)? {
        RowImage::Whole => {}
        RowImage::KeyOnlyDeletes { why } => log::warn!(
            "{} cdc: {why}. Counts still reconcile, but a per-row hash over deletes will differ \
             from the same table's batch export.",
            engine.label()
        ),
        RowImage::Partial { why } => {
            return Err(crate::source::cdc::open_partial_image_refusal(engine, &why));
        }
    }
    for why in stream.retention_warnings() {
        log::warn!("{} cdc: {why}.", engine.label());
    }
    Ok(())
}

/// Refuse a change stream whose `load.pk` names a column its table does not have.
pub(super) fn refuse_undeclared_key(
    export: &str,
    table: &str,
    key: &[String],
    columns: &[crate::types::TypeMapping],
) -> Result<()> {
    if let Some(missing) = undeclared_key_column(key, columns) {
        crate::rivet_bail!(
            crate::error::codes::LOAD_KEY_COLUMN_INVALID,
            "export '{export}' table '{table}': `load.pk` names `{missing}`, which the table \
             does not have, so rivet cannot tell an UPDATE that changes the key \
             from one that does not. Fix `pk:` in the `load:` block."
        );
    }
    Ok(())
}

/// Each captured table with the columns, fills and key its changes are written under, and what it was asked by.
fn resolved_outputs<'a>(
    outputs: Vec<CaptureOutput<'a>>,
    stream: &mut dyn crate::source::cdc::ChangeStream,
    resolver: &mut CdcSchemaResolver<'_>,
    open: &'static dyn crate::source::engine_interface::EngineInterface,
    (export_name, policy, gate): (
        &str,
        &crate::types::policy::TypePolicy,
        Option<&SchemaGate<'_>>,
    ),
) -> Result<(
    Vec<sink::TableOutput<'a>>,
    std::collections::HashMap<String, Probe>,
)> {
    let captured: Vec<CapturedTable> = outputs
        .iter()
        .map(|o| CapturedTable {
            relation: read_as(stream, &o.table),
            readable: stream.readable_columns(&o.table),
        })
        .collect();
    resolver.ask_together(&captured);
    for (output, table) in outputs.iter().zip(&captured) {
        if let Some(facts) = stream.opened_keys().facts(&output.table) {
            resolver.tell(&table.relation, facts.clone());
        }
    }
    let mut resolved = Vec::with_capacity(outputs.len());
    let mut probes = std::collections::HashMap::new();
    for o in outputs {
        let probe = read_as(stream, &o.table);
        let subject = format!("export '{}' table '{}'", export_name, o.table);
        let readable = stream.readable_columns(&o.table);
        probes.insert(
            o.table.clone(),
            (probe.clone(), o.overrides.clone(), readable.clone()),
        );
        let columns = resolver
            .resolve(&probe, &o.overrides, readable.as_ref())
            .and_then(|c| crate::types::plan_columns(c, policy, &subject))?;
        let overridden = o.overrides.keys().cloned().collect();
        let named = (o.table.as_str(), probe.as_str());
        let (marks, told_key) = resolver.take_told(&probe).unzip();
        let fills = settled_fills(gate, named, &columns, marks, resolver, open, &overridden)?;
        let key = match o.key {
            Some(k) => {
                refuse_undeclared_key(export_name, &o.table, &k, &columns)?;
                k
            }
            None => match told_key.or_else(|| stream.opened_keys().told(&o.table).map(Some)) {
                Some(key) => key.unwrap_or_default(),
                None => crate::source::catalog::primary_key_or_empty(
                    resolver.source().catalog(),
                    crate::sql::TableName::written(&probe),
                )?,
            },
        };
        let key = crate::types::with_key_types(
            key,
            columns
                .iter()
                .map(crate::types::TypeMapping::name_and_native),
        );
        if let Some(w) =
            sink::unbudgetable_partition_warning(&o.table, o.partition.as_ref(), &columns)
        {
            log::warn!("{w}");
        }
        resolved.push(sink::TableOutput {
            table: o.table,
            columns,
            fills,
            dest: o.dest,
            dest_uri: o.dest_uri,
            row_hash: o.row_hash,
            partition: o.partition,
            partition_guard: o.partition_guard,
            key,
            overridden,
        });
    }
    Ok((resolved, probes))
}

/// Open the change stream (with the engine's permission/TLS gate), resolve each table's typed schema, and drive the commit-seam file sink.
pub fn run_capture(
    engines: crate::source::engine_interface::Engines,
    cap: CdcCapture<'_>,
    read_bytes: &std::sync::Arc<std::sync::atomic::AtomicU64>,
) -> (Vec<crate::manifest::RunManifest>, Result<()>) {
    let url = cap.cdc_cfg.url.clone();
    let tls = cap.cdc_cfg.tls.clone();
    let checkpoint = cap.cdc_cfg.checkpoint.clone();
    let engine = cap.cdc_cfg.opts.engine;
    let open = (engines.of)(engine);
    let mut stream = match cap.opened(open) {
        Ok(s) => s,
        Err(e) => return (Vec::new(), Err(e)),
    };
    cap.kept.asked_all();
    crate::test_hook::maybe_panic_at("cdc_after_open");
    let cap_tables: Vec<String> = cap.outputs.iter().map(|o| o.table.clone()).collect();
    crate::test_hook::maybe_panic_at("cdc_before_resolve");
    if let Err(e) = admit_row_image(stream.as_mut(), &cap_tables, engine) {
        return (Vec::new(), Err(e));
    }
    let mut resolver = match schema_resolver(engines, cap.meta, open, &url, tls.as_ref()) {
        Ok(r) => r,
        Err(e) => return (Vec::new(), Err(e)),
    };
    let gates = (cap.export_name.as_str(), &cap.policy, cap.schema_gate);
    let (outputs, probes) =
        match resolved_outputs(cap.outputs, stream.as_mut(), &mut resolver, open, gates) {
            Ok(resolved) => resolved,
            Err(e) => return (Vec::new(), Err(e)),
        };
    let read = outputs.iter().map(|o| (o.table.as_str(), &o.columns));
    if let Err(e) = crate::pipeline::cdc_admission::refuse_overrides_outside(&cap.overrides, read) {
        return (Vec::new(), Err(e));
    }
    let (policy, schema_gate, export_name) =
        (&cap.policy, cap.schema_gate, cap.export_name.clone());
    let reschema: sink::Reschema<'_> = Box::new(move |table: &str| {
        let (probe, overrides, readable) = probes.get(table).ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                format!("cdc: no probe recorded for table `{table}`"),
            )
        })?;
        let subject = format!("export '{export_name}' table '{table}'");
        let columns = resolver
            .resolve(probe, overrides, readable.as_ref())
            .and_then(|c| crate::types::plan_columns(c, policy, &subject))?;
        let overridden = overrides.keys().cloned().collect();
        let named = (table, probe.as_str());
        let fills = settled_fills(
            schema_gate,
            named,
            &columns,
            None,
            &mut resolver,
            open,
            &overridden,
        )?;
        Ok((columns, fills))
    });
    let sink_cfg = sink::SinkConfig {
        export_name: cap.export_name,
        outputs,
        engine,
        cells: open.cdc_cell_rules(),
        format: cap.format,
        checkpoint,
        max_events: cap.max_events,
        rollover: cap.rollover,
        rollover_memory_bytes: cap.rollover_memory_bytes,
        started_at: cap.started_at,
        run_id: cap.run_id,
        state: cap.state,
        read_bytes: std::sync::Arc::clone(read_bytes),
        reschema: Some(reschema),
        columns_settled: cap.cdc_cfg.drain.is_bounded(),
        hold: cap.hold,
    };
    let captured = sink::run_to_files(stream.as_mut(), sink_cfg);
    if captured.1.is_ok()
        && let Some(src) = stream.into_source()
    {
        cap.kept.give(src);
    }
    captured
}
