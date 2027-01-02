//! `rivet load` of a batch export whose key column was renamed, or chosen anew, in the source after earlier loads.

use crate::common::*;
use crate::live_load_changed_type::Again;
use crate::live_load_column_case::cli_ok;
use crate::live_load_missing_table::{Feed, Served, objects_of};
use rivet::config::SourceType;
use std::rc::Rc;

const KEYLESS: Refused<'_> = Refused::by_code("RIVET_LOAD_TARGET_OBJECT_CONFLICT", 5);
/// Rows each round finds new at the source.
const ROUND: i64 = 20;

/// Which column of the table is the key of the load.
#[derive(Clone, Copy, PartialEq)]
enum Key {
    /// The one the export reads on by.
    Cursor,
    /// Another one.
    Beside,
}

/// The key column is renamed in the source and in the config after two loads: every load is refused twice with the warehouse as it was, also once `state reset` had the whole table read again, one more run leaves the refusal, and the whole table delivered again has each source row once, for the next round too.
fn a_renamed_key_stops_the_load(served: Option<Served>, lines: &str, key: Key) {
    let Some(mut s) = served else { return };
    let Feed::Batch(e, _) = s.feed else {
        panic!("a batch export of a SQL source")
    };
    let db = s.w.database().to_string();
    let envs = s.w.load_envs();
    let spelled = |name: &str| match e.folds_upper() {
        true => name.to_uppercase(),
        false => name.to_string(),
    };
    let (was, now) = match key {
        Key::Cursor => ("id", "nid"),
        Key::Beside => ("ext_id", "ext_no"),
    };
    let (was, now) = (spelled(was), spelled(now));
    let keyed = |s: &mut Served, name: &str| {
        let line = s.w.clickhouse_load_line(CLICKHOUSE_HTTP_URL.get(), name);
        s.export_rig_mut().replace_top_line("load:", &line);
    };
    let again = Again {
        db: db.clone(),
        files: Rc::clone(&s.files),
        resets: true,
    };
    let (table, landed) = (s.table.clone(), s.landed());
    let serves = |name: &str, rows: i64, when: &str| {
        let sql =
            format!("SELECT toString({name}) AS k FROM {db}.{landed} ORDER BY toInt64OrZero(k)");
        let held = clickhouse_run_sql_json(&sql);
        let held: Vec<_> = held
            .iter()
            .map(|r| r["k"].as_str().map(str::to_string))
            .collect();
        let of = |id: i64| match key {
            Key::Cursor => id,
            Key::Beside => id * 10,
        };
        let want: Vec<_> = (1..=rows).map(|id| Some(of(id).to_string())).collect();
        assert_eq!(held, want, "{when}");
    };
    let insert_renamed = |from: i64| {
        let (id, ext) = match key {
            Key::Cursor => ("nid", "ext_id"),
            Key::Beside => ("id", "ext_no"),
        };
        let columns = format!("{id}, {ext}, server_time, time_spent");
        let ago = e.ago(10);
        e.insert_rows(&table, &columns, from..=from + ROUND - 1, |id| {
            format!("({id}, {}, {ago}, 1)", id * 10)
        });
    };

    keyed(&mut s, &was);
    for from in [1, ROUND + 1] {
        e.insert(&table, from..=from + ROUND - 1, 10, Some(1));
        again.run(s.export_rig());
        s.w.load(s.export_rig());
    }
    serves(&was, 2 * ROUND, "two loaded rounds");

    e.rename_column(&table, &was, &now);
    insert_renamed(2 * ROUND + 1);
    keyed(&mut s, &now);
    match key {
        Key::Cursor => {
            let line = format!("{lines}: {now}");
            s.export_rig_mut().replace_export_line(lines, &line);
            let (bucket, prefix) = s.export_rig().fake_gcs_destination();
            fake_gcs_delete_prefix(bucket, &prefix);
            s.files.borrow_mut().clear();
            let name = s.export_rig().export_name();
            cli_ok(s.export_rig(), &["state", "reset", "--export", name]);
        }
        Key::Beside if !e.numbers_columns() => {
            let of = [was.as_str(), now.as_str()];
            s.export_rig_mut().rebuilt(|r| r.retyped(&of));
        }
        Key::Beside => {}
    }
    again.run(s.export_rig());
    let held = objects_of(&db);
    s.export_rig_mut().refuses_twice_and_walks_out(
        &["load"],
        &envs,
        KEYLESS,
        vec![
            Remedy::wrong("runs the export again", Then::Refuses(KEYLESS), |r| {
                again.run(r)
            }),
            Remedy::new(
                "deliver the whole table again",
                Then::DeliversTheSource,
                |r| {
                    assert_eq!(objects_of(&db), held, "no refused load writes");
                    again.deliver(r);
                },
            )
            .in_place(),
        ],
    );
    serves(&now, 3 * ROUND, "the whole table again");
    insert_renamed(3 * ROUND + 1);
    again.run(s.export_rig());
    s.w.load(s.export_rig());
    serves(&now, 4 * ROUND, "the round after it");
}

/// A column the newer rows alone have a value in becomes the key of the load: with the older rows loaded before it was added, or read empty by a run that waits unloaded, every load by it is refused twice with the warehouse as it was, one more run leaves the refusal, and the column filled and the whole table delivered again has each source row once, for the next round too.
fn a_later_key_stops_the_load(kind: SourceType, loaded: bool) {
    let Some(mut s) = Served::incremental_export::<()>(kind) else {
        return;
    };
    let Feed::Batch(e, _) = s.feed else {
        panic!("a batch export of a SQL source")
    };
    let db = s.w.database().to_string();
    let envs = s.w.load_envs();
    let spelled = |name: &str| match e.folds_upper() {
        true => name.to_uppercase(),
        false => name.to_string(),
    };
    let (id, uk) = (spelled("id"), spelled("uk"));
    let keyed = |s: &mut Served, name: &str| {
        let line = s.w.clickhouse_load_line(CLICKHOUSE_HTTP_URL.get(), name);
        s.export_rig_mut().replace_top_line("load:", &line);
    };
    let again = Again {
        db: db.clone(),
        files: Rc::clone(&s.files),
        resets: true,
    };
    let (table, landed) = (s.table.clone(), s.landed());
    let serves = |rows: i64, when: &str| {
        let sql = format!("SELECT toInt64({uk}) AS k FROM {db}.{landed} ORDER BY k");
        let held: Vec<_> = clickhouse_run_sql_json(&sql)
            .iter()
            .map(|r| r["k"].to_string().trim_matches('"').to_string())
            .collect();
        let want: Vec<_> = (1..=rows).map(|id| (id * 10).to_string()).collect();
        assert_eq!(held, want, "{when}");
    };
    let insert = |from: i64| {
        let columns = "id, ext_id, server_time, time_spent, uk";
        let ago = e.ago(10);
        e.insert_rows(&table, columns, from..=from + ROUND - 1, |id| {
            format!("({id}, {0}, {ago}, 1, {0})", id * 10)
        });
    };
    let add = || e.exec(&format!("ALTER TABLE {table} ADD uk INTEGER"));
    let fill = || e.exec(&format!("UPDATE {table} SET uk = id * 10"));

    keyed(&mut s, &id);
    let rounds = if loaded { 2 } else { 1 };
    if !loaded {
        add();
    }
    for nth in 0..rounds {
        let from = nth * ROUND + 1;
        e.insert(&table, from..=from + ROUND - 1, 10, Some(1));
        again.run(s.export_rig());
        if loaded {
            s.w.load(s.export_rig());
        }
    }
    if loaded {
        add();
    }
    insert(rounds * ROUND + 1);
    if loaded {
        again.run(s.export_rig());
        s.w.load(s.export_rig());
        insert(3 * ROUND + 1);
    }
    let rows = if loaded { 4 } else { 2 } * ROUND;
    keyed(&mut s, &uk);
    again.run(s.export_rig());
    let held = objects_of(&db);
    s.export_rig_mut().refuses_twice_and_walks_out(
        &["load"],
        &envs,
        KEYLESS,
        vec![
            Remedy::wrong("runs the export again", Then::Refuses(KEYLESS), |r| {
                again.run(r)
            }),
            Remedy::new(
                "deliver the whole table again",
                Then::DeliversTheSource,
                |r| {
                    assert_eq!(objects_of(&db), held, "no refused load writes");
                    fill();
                    again.deliver(r);
                },
            )
            .in_place(),
        ],
    );
    serves(rows, "the whole table again");
    insert(rows + 1);
    again.run(s.export_rig());
    s.w.load(s.export_rig());
    serves(rows + ROUND, "the round after it");
}

/// The rows from before the column are in the warehouse.
fn a_key_older_rows_lack_stops_the_load(kind: SourceType) {
    a_later_key_stops_the_load(kind, true);
}

/// The rows without a value are in a run no load has taken.
fn a_key_a_waiting_run_lacks_stops_the_load(kind: SourceType) {
    a_later_key_stops_the_load(kind, false);
}

/// An `incremental` export whose cursor is the key.
fn a_renamed_key_stops_an_incremental_load(kind: SourceType) {
    let served = Served::incremental_export::<()>(kind);
    a_renamed_key_stops_the_load(served, "cursor_column", Key::Cursor);
}

/// A `keyset_incremental` export.
fn a_renamed_key_stops_a_keyset_load(kind: SourceType) {
    let served = Served::keyset_export(kind, "parallel: 1");
    a_renamed_key_stops_the_load(served, "chunk_by_key", Key::Cursor);
}

/// An `incremental` export whose cursor is not the key, so no run asks for a reset.
fn a_renamed_key_beside_the_cursor_stops_the_load(kind: SourceType) {
    let served = Served::incremental_export::<()>(kind);
    a_renamed_key_stops_the_load(served, "cursor_column", Key::Beside);
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_renamed_key_stops_an_incremental_load_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_renamed_key_stops_an_incremental_load(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_renamed_key_stops_an_incremental_load_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_renamed_key_stops_an_incremental_load(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_renamed_key_stops_an_incremental_load_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_renamed_key_stops_an_incremental_load(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_renamed_key_stops_an_incremental_load_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_renamed_key_stops_an_incremental_load(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_renamed_key_stops_a_keyset_load_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_renamed_key_stops_a_keyset_load(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_renamed_key_stops_a_keyset_load_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_renamed_key_stops_a_keyset_load(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_renamed_key_stops_a_keyset_load_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_renamed_key_stops_a_keyset_load(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_renamed_key_stops_a_keyset_load_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_renamed_key_stops_a_keyset_load(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_renamed_key_beside_the_cursor_stops_the_load_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_renamed_key_beside_the_cursor_stops_the_load(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_renamed_key_beside_the_cursor_stops_the_load_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_renamed_key_beside_the_cursor_stops_the_load(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_renamed_key_beside_the_cursor_stops_the_load_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_renamed_key_beside_the_cursor_stops_the_load(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_renamed_key_beside_the_cursor_stops_the_load_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_renamed_key_beside_the_cursor_stops_the_load(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_key_older_rows_lack_stops_the_load_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_key_older_rows_lack_stops_the_load(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_key_older_rows_lack_stops_the_load_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_key_older_rows_lack_stops_the_load(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_key_older_rows_lack_stops_the_load_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_key_older_rows_lack_stops_the_load(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_key_older_rows_lack_stops_the_load_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_key_older_rows_lack_stops_the_load(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_key_a_waiting_run_lacks_stops_the_load_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_key_a_waiting_run_lacks_stops_the_load(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_key_a_waiting_run_lacks_stops_the_load_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_key_a_waiting_run_lacks_stops_the_load(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_key_a_waiting_run_lacks_stops_the_load_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_key_a_waiting_run_lacks_stops_the_load(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_key_a_waiting_run_lacks_stops_the_load_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_key_a_waiting_run_lacks_stops_the_load(SourceType::Oracle)
}

// @generated end
