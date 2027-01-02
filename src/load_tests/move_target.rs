//! `rivet state move-target` over the warehouses the bin assembles.

use crate::error::Result;
use crate::load::move_target::move_target;
use crate::state::{LoadRecord, StateStore, TargetTable};

/// A state holding one successful load of each `(server, table)`.
fn state_with(loads: &[(&str, &str)]) -> StateStore {
    let state = StateStore::open_in_memory().unwrap();
    for (server, table) in loads {
        state
            .loads()
            .store_load(&LoadRecord {
                load_id: format!("{server}/{table}"),
                export_name: "e".into(),
                target: TargetTable::new(*server, *table),
                warehouse: "clickhouse".into(),
                mode: "full".into(),
                source_run_ids: vec!["r1".into()],
                rows_loaded: 1,
                status: "success".into(),
                finished_at: "2026-01-01T00:00:00Z".into(),
                source_ident: String::new(),
            })
            .unwrap();
    }
    state
}

/// The command reads the warehouse from the config, and answers an address it cannot use by code.
#[test]
fn the_command_reads_addresses_as_the_configs_warehouse_writes_them() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rivet.yaml");
    let config = |load: &str| {
        let text = format!(
            "source: {{ type: postgres, url: \"postgresql://u:p@h/d\" }}\n\
             exports:\n  - {{ name: t, query: \"SELECT 1 AS id\", mode: full, format: parquet, \
             destination: {{ type: s3, bucket: b, prefix: \"p/\", region: us-east-1 }} }}\n{load}"
        );
        std::fs::write(&path, text).unwrap();
        path.to_str().unwrap().to_string()
    };
    let clickhouse = "load: { target: clickhouse, url: \"http://ch-b:8123\", database: d, user: u, password_env: P, allow_plaintext: true }\n";
    let run = |load: &str, from: &str, to: &str| {
        move_target(
            crate::targets::WAREHOUSES,
            &config(load),
            &crate::state::CommandState::of(&config(load)),
            &from.into(),
            &to.into(),
        )
    };
    let code = |r: Result<Vec<String>>| crate::error::error_code(&r.unwrap_err());
    assert_eq!(code(run("", "a", "b")), Some("RIVET_LOAD_BLOCK_MISSING"));
    for (from, to) in [("http://", "b"), ("a", "http://")] {
        let err = run(clickhouse, from, to).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_CLI_VALUE_INVALID", 1);
        let said = format!("{err:#}");
        assert!(said.contains("server; nothing was changed"), "{said}");
    }
    let same = run(clickhouse, "http://u:pw@a:8123", "https://A").unwrap();
    assert!(same[0].contains("the same server, `a`"), "{same:?}");
    let state = StateStore::open(path.to_str().unwrap()).unwrap();
    let mut load = state_with(&[("a", "d.t")])
        .loads()
        .recent_loads(None, 1)
        .unwrap();
    state.loads().store_load(&load.remove(0)).unwrap();
    let moved = run(clickhouse, "http://a:8123", "ch-b:8123").unwrap();
    assert_eq!(moved, ["`d.t`: its loads are now recorded for `ch-b`"]);
    assert_eq!(state.loads().targets().unwrap()[0].server, "ch-b");
}
