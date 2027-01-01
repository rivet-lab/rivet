//! What `rivet-mcp` says of the receiving side of a config, against the stores and warehouses themselves.

use crate::common::need::{Azurite, FakeGcs, Minio, MysqlCdc, needs_source};
use crate::common::*;
use crate::live_check_warehouse_target::{ChUser, NO_GRANT_PASSWORD};
use crate::sec_mcp_tls::{McpProc, listed, number, row, rows_of};
use mysql::prelude::Queryable;
use rivet::config::SourceType;
use rivet_core::facade::types::target::ExportTarget;
use rivet_load::facade::load::status::ReceiverQuestion;
use serde_json::json;
use std::collections::HashMap;

/// The bucket or container every store of these cells keeps its files in.
const BUCKET: &str = "rivet-qa-mcp-receivers";

/// The keys of the stand's stores, as a rig's config names them.
const KEYS: [(&str, &str); 3] = [
    ("RIVET_TEST_MINIO_AK", MINIO_ACCESS_KEY),
    ("RIVET_TEST_MINIO_SK", MINIO_SECRET_KEY),
    ("RIVET_TEST_AZURITE_KEY", AZURITE_KEY),
];

/// The answer of a receiver tool: its rows by column, and its whole text.
type Answer = (Vec<HashMap<String, String>>, String);

/// The answers to every [`ReceiverQuestion`], in its order, about the config of `rig`.
fn asked(rig: &Rig, envs: &[(&str, &str)]) -> [Answer; 3] {
    let config = rig.config_path();
    let state = state_url_under_test();
    let mut envs = envs.to_vec();
    envs.extend(state.as_deref().map(|url| ("RIVET_STATE_URL", url)));
    let mut proc = McpProc::start_with(&["--config", config.to_str().unwrap()], &envs);
    let tools = listed(&mut proc);
    let answers = ReceiverQuestion::ALL.map(|question| {
        let name = match question {
            ReceiverQuestion::Loads => "load_status",
            ReceiverQuestion::Warehouse => "warehouse_status",
            ReceiverQuestion::Stores => "store_status",
        };
        assert!(
            tools.iter().any(|t| t == name),
            "{name} is not in {tools:?}"
        );
        rows_of(&mut proc, name, &json!({}))
    });
    proc.close();
    answers
}

/// A table is told as not exported, exported and waiting, then loaded, and each time as the warehouse itself has it.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_load_is_told_as_the_warehouse_has_it_before_and_after_it() {
    WarehouseKind::ClickHouse.needs_source::<()>(SourceType::Postgres);
    for kind in ExportTarget::ALL.map(WarehouseKind::from) {
        let Some(warehouse) = Warehouse::of(kind, "mcp_recv") else {
            continue;
        };
        let table = seed_pg_numeric_table(20);
        let rig = warehouse.shape(Rig::pg_batch(table.name()), "id");
        let envs = warehouse.load_envs();

        let [(loads, text), (tables, held), _] = asked(&rig, &envs);
        if !warehouse.loads() {
            assert!(
                text.contains("Cannot tell") && text.contains("`load:`"),
                "{text}"
            );
            assert!(held.contains("Cannot tell"), "{held}");
            continue;
        }
        assert!(
            loads.is_empty() || loads[0]["waiting_rows"] == "0",
            "{kind:?}: {text}"
        );
        assert!(
            tables.iter().all(|t| t["object"] == "absent"),
            "{kind:?}: {held}"
        );

        rig.run_ok();
        let [(loads, text), (tables, held), _] = asked(&rig, &envs);
        let waits = row(&loads, "export", rig.export_name());
        let waiting = ["waiting_runs", "waiting_rows", "loaded_at"].map(|c| waits[c].as_str());
        assert_eq!(waiting, ["1", "20", "-"], "{kind:?}: {text}");
        assert!(
            tables.iter().all(|t| t["object"] == "absent"),
            "{kind:?}: {held}"
        );

        warehouse.load(&rig);
        let [(loads, text), (tables, held), _] = asked(&rig, &envs);
        let loaded = row(&loads, "export", rig.export_name());
        let now = ["waiting_runs", "loaded_rows", "last_attempt"].map(|c| loaded[c].as_str());
        assert_eq!(now, ["0", "20", "success"], "{kind:?}: {text}");
        let there = row(&tables, "export", rig.export_name());
        let landed = warehouse
            .landed_texts(&rig, table.name(), "id", "name")
            .len();
        assert_eq!(there["rows"], landed.to_string(), "{kind:?}: {held}");
    }
}

/// A change stream is told with its live view and its change log as the warehouse counts them, and a login that may not see them is told so.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_change_stream_is_told_with_its_log_and_what_a_login_may_not_see() {
    WarehouseKind::ClickHouse.needs_source::<MysqlCdc>(SourceType::Mysql);
    let warehouse = Warehouse::of(WarehouseKind::ClickHouse, "mcp_cdc").unwrap();
    let pool = mysql::Pool::new(mysql_cdc_url()).unwrap();
    let mut source = pool.get_conn().unwrap();
    let table = unique_name("mcp_cdc");
    let _table = MysqlCdcTable(table.clone());
    for sql in [
        create_sql(&table, "(id BIGINT PRIMARY KEY, v INT)"),
        add_rows_sql(&table, "VALUES (1, 1), (2, 2), (3, 3)"),
    ] {
        source.query_drop(sql).unwrap();
    }
    let mut rig = warehouse.shape(Rig::mysql_cdc(&table).cdc("initial: snapshot"), "id");
    let envs = warehouse.load_envs();
    rig.run_ok();
    warehouse.load(&rig);
    source
        .query_drop(format!("DELETE FROM {table} WHERE id = 1"))
        .unwrap();
    source
        .query_drop(format!("UPDATE {table} SET v = 20 WHERE id = 2"))
        .unwrap();
    rig.run_ok();
    warehouse.load(&rig);

    let db = warehouse.database();
    let count = |name: &str| {
        let sql = format!("SELECT toString(count()) AS n FROM {db}.{name}");
        let rows = clickhouse_run_sql_json(&sql);
        rows[0]["n"].as_str().unwrap().to_string()
    };
    let log = format!("{table}__changes");
    let expected = [
        (format!("{db}.{table}"), "view", count(&table)),
        (format!("{db}.{log}"), "table", count(&log)),
    ];
    let [(loads, text), (tables, held), _] = asked(&rig, &envs);
    let told: Vec<_> = tables
        .iter()
        .map(|t| (t["table"].clone(), t["object"].as_str(), t["rows"].clone()))
        .collect();
    assert_eq!(told, expected, "{held}");
    assert_eq!(expected[0].2, "3", "the deleted row stays, flagged: {held}");
    assert_eq!(loads[0]["mode"], "cdc", "{text}");
    assert_eq!(loads[0]["waiting_runs"], "0", "{text}");

    clickhouse_run_sql_json(&format!(
        "CREATE OR REPLACE VIEW {db}.{table} AS SELECT throwIf(number = 3, 'hunter2') AS x FROM numbers(9) WHERE x = 0"
    ));
    let [_, (_, held), _] = asked(&rig, &envs);
    assert!(held.contains("could not be counted (RIVET_"), "{held}");
    assert!(!held.contains("hunter2"), "{held}");

    let user = ChUser::created("mcp_low");
    let full = warehouse.clickhouse_load_line(CLICKHOUSE_HTTP_URL.get(), "id");
    let own = format!("user: {CLICKHOUSE_USER}");
    rig.replace_top_line("load:", &full.replace(&own, &format!("user: {}", user.0)));
    let password = envs.iter().map(|(name, _)| (*name, NO_GRANT_PASSWORD));
    let envs: Vec<_> = password.collect();
    let [_, (_, held), _] = asked(&rig, &envs);
    assert!(
        held.contains("Cannot tell") && held.contains("holds no grant"),
        "{held}"
    );
    clickhouse_run_sql_json(&format!("GRANT SELECT ON {db}.another TO {}", user.0));
    let [_, (tables, held), _] = asked(&rig, &envs);
    assert!(tables.iter().all(|t| t["object"] == "absent"), "{held}");
    assert!(held.contains("may not see"), "{held}");
}

/// The files of each store are counted as its own client counts them, and the newest one is there.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_store_is_told_as_its_own_client_lists_it() {
    let (minio, gcs, _azurite) = needs_source::<(Minio, FakeGcs, Azurite)>(SourceType::Postgres);
    ensure_minio_bucket(BUCKET);
    ensure_gcs_bucket(BUCKET);
    ensure_azure_container(BUCKET);
    let table = seed_pg_numeric_table(20);
    let at = unique_name("mcp_store");
    let rig = || Rig::pg_batch(table.name());
    type Names = fn(&str, &str) -> Vec<String>;
    let stores: [(Rig, Names); 3] = [
        (rig().dest_s3(BUCKET, &at, &minio.url()), minio_object_names),
        (rig().dest_gcs(BUCKET, &at, &gcs.url()), fake_gcs_names),
        (rig().dest_azure(BUCKET, &at), azure_blob_names),
    ];
    for (rig, names) in stores {
        let [_, _, (before, text)] = asked(&rig, &KEYS);
        assert_eq!(before[0]["files"], "0", "{text}");
        let run = rig.run_with_envs(&KEYS);
        assert!(
            run.status.success(),
            "{}",
            String::from_utf8_lossy(&run.stderr)
        );
        let [_, _, (after, text)] = asked(&rig, &KEYS);
        let held = names(BUCKET, &at);
        let parts = held.iter().filter(|n| n.ends_with(".parquet")).count();
        let told = &after[0];
        assert_eq!(told["files"], held.len().to_string(), "{text}");
        assert_eq!(told["data_files"], parts.to_string(), "{text}");
        assert!(number(&told["bytes"]) > 0.0 && parts > 0, "{text}");
        assert!(
            held.iter().any(|n| n.ends_with(&told["newest_file"])),
            "{text}"
        );
        assert!(told["newest_at"].starts_with("20"), "{text}");
    }
}
