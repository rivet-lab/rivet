//! The engine x capability cells every consumer of the capability seam reads: the config probe that exercises a capability and the seam's answer for it.

use super::ExportMode;
use super::capability::Capability;
use crate::engine::SourceType;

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

/// The export setting the mode requires, so a supported mode passes config validation.
fn mode_setting(mode: ExportMode) -> &'static str {
    match mode {
        ExportMode::Full | ExportMode::Cdc => "",
        ExportMode::Incremental => "    cursor_column: id\n",
        ExportMode::Chunked => "    chunk_column: id\n",
        ExportMode::TimeWindow => "    time_column: ts\n    days_window: 1\n",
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
    let checkpointed = "    cdc: { checkpoint: ./t.ckpt }\n";
    match capability {
        Capability::Mode(ExportMode::Cdc) => Some(build("cdc", checkpointed, "")),
        Capability::Mode(mode) => Some(build(mode.as_str(), mode_setting(mode), "")),
        Capability::RangeSplit => None,
        Capability::CdcLoad => Some(build(
            "cdc",
            checkpointed,
            "load: { target: bigquery, project: p, dataset: d }\n",
        )),
        Capability::ContinuousCdc => Some(build(
            "cdc",
            "    cdc: { checkpoint: ./t.ckpt, until_current: false }\n",
            "",
        )),
        Capability::CdcResumeWithoutCheckpoint => Some(build("cdc", "", "")),
        Capability::BaselineWithoutCheckpoint => {
            Some(build("cdc", "    cdc: { initial: snapshot }\n", ""))
        }
        Capability::CdcPublication => Some(build(
            "cdc",
            "    cdc: { checkpoint: ./t.ckpt, publication: pub }\n",
            "",
        )),
        Capability::CdcMultiTable => {
            Some(build("cdc", checkpointed, "").replace("    table: t\n", "    tables: [a, b]\n"))
        }
    }
}

/// Every engine x capability cell, generated from `SourceType::ALL` and `Capability::every()`.
pub fn capability_cells() -> Vec<CapabilityCell> {
    SourceType::ALL
        .into_iter()
        .flat_map(|engine| {
            Capability::every()
                .into_iter()
                .map(move |capability| CapabilityCell {
                    engine: engine.label(),
                    capability: capability.id(),
                    probe: probe(engine, capability),
                    refusal: engine.refusal(capability).map(|r| CellRefusal {
                        code: r.code.id,
                        why: r.why,
                    }),
                })
        })
        .collect()
}
