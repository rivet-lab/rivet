//! A repair graded over the engine that reads its source.

use crate::manifest::MANIFEST_FILENAME;
use crate::pipeline::repair_cmd::execute_repair;
use crate::pipeline::repair_cmd::test_support::{dest_cfg, fixture, one_action, repair_setup};
use crate::plan::RepairOutcome;

/// A completed run with a manifest gets past both checks to the source; with nothing re-exported the manifest is left byte for byte as it was.
#[test]
fn a_repair_that_re_exports_nothing_leaves_the_manifest_untouched() {
    let fx = fixture().unwrap();
    let (mut plan, state, _) = repair_setup(fx.dir.path(), true).unwrap();
    let prefix = fx.exp();
    plan.destination = dest_cfg(&prefix);
    plan.source.source_type = crate::config::SourceType::Mysql;
    plan.source.url = Some(crate::source::mysql::fake_server::answering_counts("1").into());
    let manifest = std::fs::read(prefix.join(MANIFEST_FILENAME)).unwrap();
    let actions = one_action(&plan, "x");
    let (report, every_chunk) = execute_repair(
        crate::targets::assembly(&crate::engines::sessions()),
        &mut plan,
        &state,
        actions,
        "",
    )
    .unwrap();
    every_chunk.unwrap();
    assert!(matches!(report.results[0].1, RepairOutcome::Skipped { .. }));
    assert_eq!(
        std::fs::read(prefix.join(MANIFEST_FILENAME)).unwrap(),
        manifest
    );
}
