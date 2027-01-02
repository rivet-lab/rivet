//! Plans, states and sources shared by the tests of the job modules.

use crate::config::{QualityConfig, SourceConfig};
use crate::pipeline::job::meta_conn::MetaConn;
use crate::pipeline::job::progress::RunOutcome;
use crate::pipeline::manifest_writer::Delivery;
use crate::plan::test_support::test_plan;
use crate::plan::{ChunkedPlan, ExtractionStrategy, ResolvedRunPlan};
use crate::state::{ProgressClaim, StateStore};

/// A manifest write that did not land.
pub(super) fn not_delivered() -> Delivery {
    Delivery::NotDelivered {
        why: "the manifest write FAILED".into(),
    }
}

/// A run that broke off mid-data.
pub(super) fn outcome(failed: bool, delivery: &Delivery) -> RunOutcome<'_> {
    RunOutcome {
        failed,
        data_complete: !failed,
        delivery,
    }
}

/// The runner read every row and a gate then refused the result.
pub(super) fn refused(delivery: &Delivery) -> RunOutcome<'_> {
    RunOutcome {
        failed: true,
        data_complete: true,
        delivery,
    }
}

pub(super) fn keyset_plan(incremental: bool) -> ResolvedRunPlan {
    let mut plan = chunked_plan_with_quality(None);
    plan.strategy = ExtractionStrategy::Keyset(crate::plan::KeysetPlan {
        key_column: "id".into(),
        chunk_size: 3,
        checkpoint: true,
        incremental,
        parallel: 1,
        key_rest: Vec::new(),
    });
    plan
}

/// A state store holding run `r1`'s anchor, one range and one committed page ending at key 3.
pub(super) fn anchored_state(plan: &ResolvedRunPlan) -> StateStore {
    anchor_in(StateStore::open_in_memory().unwrap(), plan)
}

/// `st` holding the anchor, the ranges and one part of run `r1`.
pub(super) fn anchor_in(st: StateStore, plan: &ResolvedRunPlan) -> StateStore {
    let key = plan.progress_key();
    st.cursors().set_resume_run_id(&key, "r1").unwrap();
    st.keyset_ranges()
        .persist_keyset_ranges("orders", &key.source, "r1", "id", &[(None, None)])
        .unwrap();
    st.parts()
        .record_file(crate::state::FilePart {
            run_id: "r1",
            export_name: "orders",
            file_name: "p0",
            rows: 3,
            bytes: 1,
            format: "parquet",
            compression: None,
            cursor_high: Some("3"),
            content_fingerprint: "",
            content_md5: "",
        })
        .unwrap();
    st
}

/// The claim a run of `plan` holds on `st`.
pub(super) fn claimed<'s>(st: &'s StateStore, plan: &ResolvedRunPlan) -> ProgressClaim<'s> {
    st.progress().claim(plan.progress_key()).unwrap()
}

pub(super) fn chunked_plan_with_quality(quality: Option<QualityConfig>) -> ResolvedRunPlan {
    ResolvedRunPlan {
        base_query: crate::sql::Statement::in_test("SELECT id FROM orders"),
        strategy: ExtractionStrategy::Chunked(ChunkedPlan {
            column: "id".into(),
            chunk_size: 100,
            chunk_count: None,
            parallel: 1,
            by_days: None,
            checkpoint: false,
            max_attempts: 3,
        }),
        quality,
        source: SourceConfig {
            url: Some("postgresql://nobody@127.0.0.1:9999/x".into()),
            ..test_plan().source
        },
        ..test_plan()
    }
}

/// A source that answers the run's metadata probes from a script.
pub(super) fn scripted(
    count: std::result::Result<Option<String>, String>,
    mappings: Vec<crate::types::TypeMapping>,
) -> crate::source::catalog::scripted::ScriptedSource {
    use crate::source::catalog::scripted::*;
    ScriptedSource::over(
        ScriptedCatalog::default()
            .mapping(mappings)
            .key_with(|table| Ok(Some(vec![format!("pk_of_{table}")]))),
    )
    .exports_nothing()
    .scalar_with(move |_| count.clone().map_err(|e| test_anyhow!("{e}")))
    .context(r#"{"engine":"scripted"}"#)
}

/// A source config whose port refuses every connection.
pub(super) fn unreachable_source() -> SourceConfig {
    let mut source = chunked_plan_with_quality(None).source;
    source.url = Some("postgresql://nobody@127.0.0.1:1/x".into());
    source
}

/// The run's metadata connection, already holding `src`.
pub(super) fn meta_holding(
    cfg: &SourceConfig,
    src: crate::source::catalog::scripted::ScriptedSource,
) -> MetaConn<'_> {
    MetaConn {
        assembly: crate::pipeline::test_assembly(),
        cfg,
        src: Some(Box::new(src)),
        failed: None,
    }
}
