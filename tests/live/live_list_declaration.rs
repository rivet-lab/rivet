//! An array declared `list` under `columns:` is the undeclared array under the standard element name: equal values in the files and in a loaded table, batch and stream alike.

use crate::common::need::*;
use crate::common::*;
use crate::live_int_to_float_override::readback_only;

/// The element types an array is read by, each with an array of two values and a NULL.
const ARRAYS: [(&str, &str); 15] = [
    ("SMALLINT", "{1,NULL,-2}"),
    ("INT", "{1,NULL,-2}"),
    ("BIGINT", "{9007199254740993,NULL,-2}"),
    ("OID", "{1,NULL,4294967295}"),
    ("BOOLEAN", "{t,NULL,f}"),
    ("REAL", "{1.5,NULL,-2.25}"),
    ("DOUBLE PRECISION", "{1.5,NULL,-2.25}"),
    ("TEXT", "{a,NULL,\"\"}"),
    ("DATE", "{2024-02-29,NULL,1999-12-31}"),
    ("TIME", "{13:45:07.123456,NULL,00:00:00}"),
    (
        "TIMESTAMP",
        "{2024-02-29 13:45:07.123456,NULL,1999-12-31 00:00:00}",
    ),
    (
        "TIMESTAMPTZ",
        "{2024-02-29 13:45:07.123456+02,NULL,1999-12-31 00:00:00+00}",
    ),
    (
        "UUID",
        "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11,NULL,00000000-0000-0000-0000-000000000000}",
    ),
    ("BYTEA", "{\"\\\\x00ff\",NULL,\"\\\\x\"}"),
    ("JSONB", "{\"{\\\"a\\\": 1}\",NULL,\"[2]\"}"),
];

/// The columns of the table: each array twice, `d<n>` to declare and `n<n>` to leave.
fn columns() -> String {
    let twin = |(i, (ty, _)): (usize, &(&str, &str))| format!("d{i} {ty}[], n{i} {ty}[]");
    let all: Vec<String> = ARRAYS.iter().enumerate().map(twin).collect();
    format!("id BIGINT PRIMARY KEY, {}", all.join(", "))
}

/// The statement that inserts row `id`, each column given what `cell` makes of its literal.
fn insert(table: &str, id: u32, cell: impl Fn(&str) -> String) -> String {
    let twin = |(_, literal): &(&str, &str)| format!("'{0}', '{0}'", cell(literal));
    let all: Vec<String> = ARRAYS.iter().map(twin).collect();
    add_rows_sql(table, &format!("VALUES ({id}, {})", all.join(", ")))
}

/// The literal of an even row: an empty list; of any other, `literal` with its NULL element.
fn by_parity(id: u32) -> impl Fn(&str) -> String {
    move |literal| match id % 2 {
        0 => "{}".to_string(),
        _ => literal.to_string(),
    }
}

/// The `columns:` line that declares the first array of each pair `list`.
fn declaration() -> String {
    let keys: Vec<String> = (0..ARRAYS.len()).map(|i| format!("d{i}: list")).collect();
    format!("columns: {{ {} }}", keys.join(", "))
}

/// `rig` with the first array of each pair declared `list`.
fn declared(rig: Rig) -> Rig {
    readback_only(rig.export_line(&declaration()))
}

/// A condition true where every declared array equals its twin under `same` and holds what the row was given.
fn twins(same: impl Fn(&str, &str) -> String, len: &str) -> String {
    let pair = |i: usize| {
        let (d, n) = (format!("d{i}"), format!("n{i}"));
        format!(
            "{} AND {len}({d}) = CASE WHEN id % 2 = 0 THEN 0 ELSE 3 END",
            same(&d, &n)
        )
    };
    let all: Vec<String> = (0..ARRAYS.len()).map(pair).collect();
    all.join(" AND ")
}

/// Each row the manifests under `dir` declare, read by DuckDB: its id where every declared array holds a NULL element and equals its twin, -1 where one does not.
fn rows_of_equal_twins(dir: &std::path::Path) -> Vec<(i64, i64)> {
    let same = |d: &str, n: &str| format!("{d} IS NOT DISTINCT FROM {n} AND {d}[2] IS NULL");
    let value = format!("=CASE WHEN {} THEN id ELSE -1 END", twins(same, "len"));
    Warehouse::declared_pairs(dir, "id", &value, false)
}

/// The declared lists in every part under `dir` name their element `element`, the others `item`, and both hold equal values in the rows `ids`.
fn files_hold_equal_twins(dir: &std::path::Path, ids: &[i64]) {
    let want: Vec<(i64, i64)> = ids.iter().map(|&id| (id, id)).collect();
    assert_eq!(rows_of_equal_twins(dir), want);
    let parts = files_with_extension(dir, "parquet");
    for part in &parts {
        let file = std::fs::File::open(part).expect("a part");
        let read = parquet::file::reader::SerializedFileReader::new(file).expect("a footer");
        let meta = parquet::file::reader::FileReader::metadata(&read).file_metadata();
        for leaf in meta.schema_descr().columns() {
            let path = leaf.path().parts();
            let want = match path[0].as_bytes() {
                [b'd', ..] => vec![path[0].as_str(), "list", "element"],
                [b'n', ..] => vec![path[0].as_str(), "list", "item"],
                _ => continue,
            };
            assert_eq!(path, want, "{}", part.display());
        }
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_array_declared_list_is_written_with_equal_values_under_the_standard_element_name() {
    let (_pg, _cdc) = needs::<(Postgres, PostgresCdc)>();
    let (table, _guard) = SqlEngine::Pg.create("listdecl", &columns());
    let mut source = pg_connect();
    for id in 1..=2 {
        source
            .batch_execute(&insert(&table, id, by_parity(id)))
            .expect("a row");
    }
    let batch = declared(Rig::pg_batch(&table));
    batch.run_ok();
    files_hold_equal_twins(&batch.out_dir(), &[1, 2]);

    let mut scn = CdcScenario::pg_with("listdecl_cdc", &columns(), |r, _| {
        declared(r.cdc("initial: snapshot"))
    });
    scn.sql(&insert(&scn.table, 1, by_parity(1)));
    scn.rig.run_ok();
    for id in 2..=3 {
        scn.sql(&insert(&scn.table, id, by_parity(id)));
    }
    scn.settle();
    scn.rig.run_ok();
    files_hold_equal_twins(&scn.rig.out_dir().join("snapshot"), &[1]);
    files_hold_equal_twins(&scn.rig.out_dir(), &[2, 3]);
}

/// A stream loaded with its arrays undeclared goes on loading after they are declared: ClickHouse takes both forms in one column.
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_array_declared_list_after_a_load_joins_its_table_with_equal_values() {
    let (_clickhouse, _gcs, _cdc) = needs::<(ClickHouse, FakeGcs, PostgresCdc)>();
    let w = Warehouse::of(WarehouseKind::ClickHouse, "listdecl").expect("a ClickHouse");
    let mut scn = CdcScenario::pg_with("listdecl_dw", &columns(), |r, _| {
        readback_only(w.shape(r.cdc("initial: snapshot"), "id"))
    });
    let same = |d: &str, n: &str| format!("{d} = {n} AND isNull({d}[2])");
    let value = format!("CASE WHEN {} THEN id ELSE -1 END", twins(same, "length"));
    let served = |table: &str| w.loaded_pairs(table, "id", &value, true);
    scn.sql(&insert(&scn.table, 1, by_parity(1)));
    scn.rig.run_ok();
    w.load(&scn.rig);
    assert_eq!(served(&scn.table), [(1, 1)]);
    scn.rig.amend_export_lines(&[&declaration()]);
    for id in 2..=3 {
        scn.sql(&insert(&scn.table, id, by_parity(id)));
    }
    scn.settle();
    scn.rig.run_ok();
    w.load(&scn.rig);
    assert_eq!(served(&scn.table), [(1, 1), (2, 2), (3, 3)]);
}

/// An incremental export declared `list` after its first load appends to the same Iceberg table, which holds every row of both files.
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_array_declared_list_after_a_load_joins_its_iceberg_table() {
    let _pg = needs::<Postgres>();
    let (table, _guard) = SqlEngine::Pg.create("listice", &columns());
    let mut source = pg_connect();
    let mut rig = readback_only(
        Rig::pg_batch(&table)
            .mode("incremental")
            .export_line("cursor_column: id")
            .top_line("load: { target: iceberg, pk: [id] }"),
    );
    for (id, line) in [(1, None), (3, Some(declaration()))] {
        if let Some(line) = line {
            rig.amend_export_lines(&[&line]);
        }
        source
            .batch_execute(&insert(&table, id, by_parity(id)))
            .expect("a row");
        rig.run_ok();
        rig.load_ok(&[], &[]);
    }
    let dir = rig.out_dir();
    let (types, apart) = Warehouse::table_types(&dir);
    assert_eq!(
        (types["d1"].as_str(), types["n1"].as_str(), apart),
        ("INTEGER[]", "INTEGER[]", 0)
    );
    assert_eq!(rows_of_equal_twins(&dir), [(1, 1), (3, 3)]);
}

/// The element types BigQuery holds `column` of `table` with, by array column: `d<n>` and `n<n>`.
fn warehouse_types(bq: &BqLive, table: &str) -> std::collections::BTreeMap<String, String> {
    bq.read_bq_rows(&format!(
        "SELECT column_name, data_type FROM `{}.{}`.INFORMATION_SCHEMA.COLUMNS \
         WHERE table_name = '{table}' AND STARTS_WITH(data_type, 'ARRAY')",
        bq.project, bq.dataset
    ))
    .iter()
    .map(|r| {
        let text = |k: &str| r[k].as_str().expect("text").to_string();
        (text("column_name"), text("data_type"))
    })
    .collect()
}

/// Every id BigQuery holds in `table`, with itself where each declared array equals its twin and has the length its row was given, -1 where one does not.
fn warehouse_twins(bq: &BqLive, table: &str) -> Vec<(i64, i64)> {
    let pair = |i: usize| {
        format!(
            "TO_JSON_STRING(d{i}) = TO_JSON_STRING(ARRAY(SELECT e.item FROM UNNEST(n{i}) e \
             WITH OFFSET o ORDER BY o)) AND ARRAY_LENGTH(d{i}) = IF(MOD(id, 2) = 0, 0, 2)"
        )
    };
    let all: Vec<String> = (0..ARRAYS.len()).map(pair).collect();
    let number = |v: &serde_json::Value| v.as_str().expect("text").parse().expect("a number");
    bq.read_bq_rows(&format!(
        "SELECT id AS k, IF({}, id, -1) AS v FROM `{}.{}.{table}` ORDER BY id",
        all.join(" AND "),
        bq.project,
        bq.dataset
    ))
    .iter()
    .map(|r| (number(&r["k"]), number(&r["v"])))
    .collect()
}

/// In BigQuery a declared array is ARRAY<T>, an undeclared one ARRAY<STRUCT<item T>>, with equal values after a load and a compact; an array declared after its first load stops the next one and leaves the table.
#[test]
#[ignore = "live: requires docker compose stand + BigQuery creds"]
fn an_array_declared_list_lands_as_a_plain_array_beside_the_nested_one() {
    let Some(bq) = BqLive::from_env("listplain") else {
        return;
    };
    let _pg = needs::<(Postgres, PostgresCdc)>();
    let full = |literal: &str| literal.replace("NULL,", "");
    let empty = |_: &str| "{}".to_string();
    let load_line = bq.load_line(", pk: [id], layout: base_buffer");
    let mut scn = CdcScenario::pg_with("listplain", &columns(), |r, _| {
        declared(r.cdc("initial: snapshot"))
            .dest_gcs_live(&bq.bucket, &format!("{}/stream", bq.prefix))
            .top_line(&load_line)
    });
    let changes = format!("{}__changes", scn.table);
    let _cleanup = bq.cleanup(&[&scn.table, &changes]);
    scn.sql(&insert(&scn.table, 1, full));
    scn.sql(&insert(&scn.table, 2, empty));
    scn.rig.run_ok();
    scn.rig.load_ok(&[], &[]);
    assert_eq!(warehouse_twins(&bq, &scn.table), [(1, 1), (2, 2)]);
    let types = warehouse_types(&bq, &scn.table);
    assert_eq!(types.len(), 2 * ARRAYS.len(), "{types:?}");
    for i in 0..ARRAYS.len() {
        let plain = &types[&format!("d{i}")];
        let item = plain.trim_start_matches("ARRAY<").trim_end_matches('>');
        assert!(!item.contains('<'), "d{i} is {plain}");
        assert_eq!(
            types[&format!("n{i}")],
            format!("ARRAY<STRUCT<item {item}>>")
        );
    }
    scn.sql(&insert(&scn.table, 3, full));
    scn.settle();
    scn.rig.run_ok();
    scn.rig.load_ok(&[], &[]);
    let compact = scn.rig.cli(&["compact"]);
    let said = String::from_utf8_lossy(&compact.stderr);
    assert!(compact.status.success(), "{said}");
    assert_eq!(warehouse_twins(&bq, &scn.table), [(1, 1), (2, 2), (3, 3)]);
    assert_eq!(warehouse_types(&bq, &scn.table), types);

    let (table, _guard) = SqlEngine::Pg.create("listheld", &columns());
    let _cleanup = bq.cleanup(&[&table]);
    let mut late = readback_only(
        Rig::pg_batch(&table)
            .mode("incremental")
            .export_line("cursor_column: id")
            .dest_gcs_live(&bq.bucket, &format!("{}/late", bq.prefix))
            .top_line(&bq.load_line(", pk: [id]")),
    );
    pg_connect()
        .batch_execute(&insert(&table, 1, full))
        .expect("a row");
    late.run_ok();
    late.load_ok(&[], &[]);
    let held = warehouse_types(&bq, &table);
    late.amend_export_lines(&[&declaration()]);
    pg_connect()
        .batch_execute(&insert(&table, 3, full))
        .expect("a row");
    late.run_ok();
    let refused = Refused::by_code("RIVET_LOAD_TARGET_OBJECT_CONFLICT", 5);
    assert_refused(&late.cli(&["load"]), refused);
    assert_eq!(bq.read_bq_count(&table), "1");
    assert_eq!(warehouse_types(&bq, &table), held);
}

/// `list` over a column that is no array is refused by `check` and by the run, batch and stream, with nothing written.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_list_declaration_over_another_type_is_refused_before_any_row() {
    let (_pg, _cdc) = needs::<(Postgres, PostgresCdc)>();
    let (table, _guard) = SqlEngine::Pg.create("listwrong", "id BIGINT PRIMARY KEY, v TEXT");
    SqlEngine::Pg.insert_rows(&table, "id, v", 1..=1, |i| format!("({i}, '{{1}}')"));
    let declared = |r: Rig| readback_only(r.export_line("columns: { v: list }"));
    let scn = CdcScenario::pg_with("listwrong_cdc", "id BIGINT PRIMARY KEY, v TEXT", |r, _| {
        declared(r)
    });
    let batch = declared(Rig::pg_batch(&table));
    for rig in [&batch, &scn.rig] {
        for out in [rig.cli(&["check"]), rig.run()] {
            let said = String::from_utf8_lossy(&out.stderr);
            assert_eq!(out.status.code(), Some(1), "{said}");
            assert!(
                said.contains("RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH")
                    && said.contains("`list` is for an array column"),
                "{said}"
            );
        }
        assert!(files_with_extension(&rig.out_dir(), "parquet").is_empty());
    }
}
