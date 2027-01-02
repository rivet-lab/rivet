//! What `rivet-mcp` says of a change log and its live view, against the warehouse itself.

use crate::common::need::MysqlCdc;
use crate::common::*;
use crate::live_check_warehouse_target::{ChUser, NO_GRANT_PASSWORD};
use crate::mcp_receivers::asked;
use mysql::prelude::Queryable;
use rivet::config::SourceType;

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
