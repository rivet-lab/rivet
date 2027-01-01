//! The engine x capability cells every consumer of the capability seam reads: the config probe that exercises a capability and the seam's answer for it.

use crate::config::ExportMode;
use crate::config::capability::Capability;
use crate::config::capability::{EngineCapabilities as _, RunnerCapabilities as _};
use crate::config::load::LoadTargetKind;
use crate::engine::SourceType;
use crate::runner::BatchRunner;

/// One engine x capability cell: the probe config and the seam's refusal, or `None` for a supported capability.
#[derive(Debug, Clone)]
pub struct CapabilityCell {
    pub engine: &'static str,
    pub capability: String,
    pub probe: Option<String>,
    pub refusal: Option<CellRefusal>,
}

/// The seam's refusal for a cell: its stable code and the engine's reason.
#[derive(Debug, Clone)]
pub struct CellRefusal {
    pub code: &'static str,
    pub why: String,
}

/// The export setting a supported mode requires; a refused mode gets none, so its probe asks the mode refusal before any missing-column check.
fn mode_setting(engine: SourceType, mode: ExportMode) -> &'static str {
    if engine.refusal(Capability::Mode(mode)).is_some() {
        return "";
    }
    match mode {
        ExportMode::Full | ExportMode::Cdc => "",
        ExportMode::Incremental => "    cursor_column: id\n",
        ExportMode::Chunked => "    chunk_column: id\n",
        ExportMode::TimeWindow => "    time_column: ts\n    days_window: 1\n",
    }
}

/// The connection keys a `load:` block into `target` requires.
fn connection(target: LoadTargetKind) -> &'static str {
    match target {
        LoadTargetKind::Bigquery => "project: p, dataset: d",
        LoadTargetKind::Snowflake => {
            "account: a, user: u, private_key_path: k.p8, warehouse: w, database: d, schema: s, \
             storage_integration: i"
        }
        LoadTargetKind::Clickhouse => {
            "url: \"http://localhost:8123\", database: d, user: u, password_env: CH_PASSWORD"
        }
        LoadTargetKind::Iceberg => "",
    }
}

/// The export's `load:` block that lets a stream load with no key, where the target has layouts.
fn keyless_layout(target: LoadTargetKind) -> &'static str {
    match target {
        LoadTargetKind::Bigquery | LoadTargetKind::Snowflake | LoadTargetKind::Clickhouse => {
            "    load: { layout: log_view }\n"
        }
        LoadTargetKind::Iceberg => "",
    }
}

/// The config yaml that exercises `capability` on `engine`, or `None` for a capability no config reaches.
pub(crate) fn probe(engine: SourceType, capability: Capability) -> Option<String> {
    let label = engine.label();
    let build = |mode: &str, cdc: &str, load: &str| {
        format!(
            "source: {{ type: {label}, host: 127.0.0.1, port: 1, user: u, password: p, database: db }}\n{load}exports:\n  \
             - name: t\n    table: t\n    mode: {mode}\n    format: parquet\n{cdc}    \
             destination: {{ type: gcs, bucket: b, prefix: \"p/\" }}\n"
        )
    };
    let checkpointed = "    cdc: { capture_instance: dbo_t, checkpoint: ./t.ckpt }\n";
    match capability {
        Capability::Mode(ExportMode::Cdc) => Some(build("cdc", checkpointed, "")),
        Capability::Mode(mode) => Some(build(mode.as_str(), mode_setting(engine, mode), "")),
        Capability::RangeSplit => None,
        Capability::PartitionBy => Some(
            build("full", "    partition_by: ts\n", "").replace("\"p/\"", "\"p/{partition}/\""),
        ),
        Capability::CdcLoad(target) => Some(build(
            "cdc",
            &format!("{checkpointed}{}", keyless_layout(target)),
            &format!(
                "load: {{ target: {}, {} }}\n",
                target.label(),
                connection(target)
            ),
        )),
        Capability::ContinuousCdc => Some(build(
            "cdc",
            "    cdc: { capture_instance: dbo_t, checkpoint: ./t.ckpt, until_current: false }\n",
            "",
        )),
        Capability::CdcResumeWithoutCheckpoint => {
            Some(build("cdc", "    cdc: { capture_instance: dbo_t }\n", ""))
        }
        Capability::BaselineWithoutCheckpoint => Some(build(
            "cdc",
            "    cdc: { capture_instance: dbo_t, initial: snapshot }\n",
            "",
        )),
        Capability::CdcPublication => Some(build(
            "cdc",
            "    cdc: { capture_instance: dbo_t, checkpoint: ./t.ckpt, publication: pub }\n",
            "",
        )),
        Capability::CdcMultiTable => {
            Some(build("cdc", checkpointed, "").replace("    table: t\n", "    tables: [a, b]\n"))
        }
    }
}

/// The cell of one engine and capability: its probe and the seam's answer.
pub fn cell(engine: SourceType, capability: Capability) -> CapabilityCell {
    CapabilityCell {
        engine: engine.label(),
        capability: capability.id(),
        probe: probe(engine, capability),
        refusal: engine.refusal(capability).map(|r| CellRefusal {
            code: r.code.id,
            why: r.why,
        }),
    }
}

/// Every engine x runner cell whose runner needs a capability, keyed `<engine>_<runner>` as a matrix's `runners:` names it; the engine column itself is the default runner.
pub fn runner_cells() -> Vec<(String, CapabilityCell)> {
    SourceType::ALL
        .into_iter()
        .flat_map(|engine| {
            BatchRunner::ALL.iter().map(move |runner| {
                (
                    format!("{}_{}", engine.label(), runner.label()),
                    cell(engine, runner.needs()),
                )
            })
        })
        .collect()
}

/// Every engine x capability cell, generated from `SourceType::ALL` and `Capability::every()`.
pub fn capability_cells() -> Vec<CapabilityCell> {
    SourceType::ALL
        .into_iter()
        .flat_map(|engine| {
            Capability::every()
                .into_iter()
                .map(move |capability| cell(engine, capability))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use crate::config::capability::{Capability, EngineCapabilities};
    use crate::config::capability_cells::{CapabilityCell, capability_cells, runner_cells};
    use crate::engine::SourceType;
    use crate::runner::BatchRunner;

    /// Every engine has one cell per batch runner, named by both.
    #[test]
    fn every_engine_runner_pair_has_one_cell() {
        let named: std::collections::BTreeSet<String> =
            runner_cells().into_iter().map(|(name, _)| name).collect();
        assert_eq!(named.len(), SourceType::ALL.len() * BatchRunner::ALL.len());
        assert!(named.contains("mongo_keyset_parallel"));
    }

    /// Every engine x capability pair has exactly one cell, carrying its engine's label, the capability's id and the seam's refusal.
    #[test]
    fn every_engine_capability_pair_has_exactly_one_cell() {
        let cells = capability_cells();
        assert_eq!(
            cells.len(),
            SourceType::ALL.len() * Capability::every().len()
        );
        for engine in SourceType::ALL {
            for capability in Capability::every() {
                let hits: Vec<&CapabilityCell> = cells
                    .iter()
                    .filter(|c| c.engine == engine.label() && c.capability == capability.id())
                    .collect();
                assert_eq!(hits.len(), 1, "{engine:?} x {capability:?}");
                assert_eq!(
                    hits[0].refusal.as_ref().map(|r| r.code),
                    engine.refusal(capability).map(|r| r.code.id),
                    "{engine:?} x {capability:?}"
                );
            }
        }
    }
}
