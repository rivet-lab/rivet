//! A `mode: cdc` export with `initial: snapshot` whose staging bucket is emptied after the load:
//! the baseline is not taken again.

use super::live_three_cycles::{FIRST, cdc_scenario, last_load_is, loaded_nothing};
use crate::common::*;
use rivet::config::SourceType;

/// The objects of a baseline leg among `names`.
fn baseline_objects(names: &[String]) -> Vec<&String> {
    names.iter().filter(|n| n.contains("/snapshot/")).collect()
}

/// `kind`'s stream loaded into ClickHouse, its bucket emptied: an idle run and a run over three changes stage no baseline, and the view equals the source.
fn a_cleaned_bucket_does_not_retake_the_baseline(kind: SourceType) {
    WarehouseKind::ClickHouse.needs_stream::<()>(kind);
    let _serial = cross_process_serial(&format!("{}_cdc", kind.label()));
    let mut w = Warehouse::of(WarehouseKind::ClickHouse, "cleaned").expect("a ClickHouse database");
    let shape = |rig: Rig, pk: &str| w.shape(rig.cdc("initial: snapshot"), pk);
    let mut scn = cdc_scenario(kind, &shape);
    let (table, key) = (scn.table.clone(), scn.pk());
    w.adopt(&table);
    w.clean_source(&mut scn.rig, key);
    scn.settle();
    let cfg = scn.rig.config_path();

    scn.rig.run_ok();
    assert!(
        !baseline_objects(&scn.rig.fake_gcs_destination_names()).is_empty(),
        "the first run stages a baseline"
    );
    w.load(&scn.rig);
    last_load_is(&cfg, &table, FIRST, "the baseline");
    scn.rig.empty_fake_gcs_destination();
    assert_eq!(
        scn.rig.fake_gcs_destination_names(),
        Vec::<String>::new(),
        "the bucket is empty"
    );

    scn.rig.run_ok();
    let idle = scn.rig.fake_gcs_destination_names();
    assert!(
        baseline_objects(&idle).is_empty(),
        "an idle run over the emptied bucket takes no baseline: {idle:?}"
    );
    let said = w.load(&scn.rig);
    assert!(loaded_nothing(&said), "nothing to load:\n{said}");

    scn.insert(FIRST + 1);
    scn.update(3);
    scn.delete(4);
    scn.settle();
    scn.rig.run_ok();
    let changed = scn.rig.fake_gcs_destination_names();
    assert!(
        baseline_objects(&changed).is_empty() && !changed.is_empty(),
        "the next run stages the changes and no baseline: {changed:?}"
    );
    w.load(&scn.rig);
    last_load_is(&cfg, &table, 3, "the three changes");

    let source = scn.id_v_pairs();
    let live = w.pairs(&scn.rig, &table, key, key, true, false);
    assert_eq!(
        live.iter().map(|(k, _)| *k).collect::<Vec<_>>(),
        source.iter().map(|(k, _)| *k).collect::<Vec<_>>(),
        "the view's live keys are the source's"
    );
    if key == "id" {
        assert_eq!(
            w.pairs(&scn.rig, &table, "id", "v", true, false),
            source,
            "the view's live values are the source's"
        );
    }
    assert_eq!(
        w.log_rows(&scn.rig, &table, key, false),
        (FIRST + 3, FIRST + 1),
        "the change log holds the baseline once and the three changes"
    );
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_bucket_cleanup_keeps_the_baseline_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_cleaned_bucket_does_not_retake_the_baseline(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_bucket_cleanup_keeps_the_baseline_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_cleaned_bucket_does_not_retake_the_baseline(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_bucket_cleanup_keeps_the_baseline_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_cleaned_bucket_does_not_retake_the_baseline(SourceType::Mssql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cdc_bucket_cleanup_keeps_the_baseline_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_cleaned_bucket_does_not_retake_the_baseline(SourceType::Mongo)
}

// @generated end
