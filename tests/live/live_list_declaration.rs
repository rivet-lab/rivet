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

/// The statement that inserts row `id`: the arrays, or an empty list in every column.
fn insert(table: &str, id: u32, empty: bool) -> String {
    let twin = |(_, literal): &(&str, &str)| match empty {
        true => "'{}', '{}'".to_string(),
        false => format!("'{literal}', '{literal}'"),
    };
    let all: Vec<String> = ARRAYS.iter().map(twin).collect();
    format!("INSERT INTO {table} VALUES ({id}, {})", all.join(", "))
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

/// The declared lists in every part under `dir` name their element `element`, the others `item`, and both hold equal values in `rows` rows, read by DuckDB.
fn files_hold_equal_twins(dir: &std::path::Path, rows: i64) {
    let same = |d: &str, n: &str| format!("{d} IS NOT DISTINCT FROM {n} AND {d}[2] IS NULL");
    let equal = twins(same, "len");
    let all = duckdb_dir_scalar(dir, "count(DISTINCT id)", None);
    assert_eq!(all, rows, "rows delivered");
    assert_eq!(
        duckdb_dir_scalar(dir, "count(DISTINCT id)", Some(&equal)),
        rows
    );
    let unequal = format!("({equal}) IS NOT TRUE");
    assert_eq!(duckdb_dir_scalar(dir, "count(*)", Some(&unequal)), 0);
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
    let (_pg, _cdc, _duckdb) = needs::<(Postgres, PostgresCdc, DuckDb)>();
    let (table, _guard) = SqlEngine::Pg.create("listdecl", &columns());
    let mut source = pg_connect();
    for id in 1..=2 {
        source
            .batch_execute(&insert(&table, id, id == 2))
            .expect("a row");
    }
    let batch = declared(Rig::pg_batch(&table));
    batch.run_ok();
    files_hold_equal_twins(&batch.out_dir(), 2);

    let mut scn = CdcScenario::pg_with("listdecl_cdc", &columns(), |r, _| {
        declared(r.cdc("initial: snapshot"))
    });
    scn.sql(&insert(&scn.table, 1, false));
    scn.rig.run_ok();
    for id in 2..=3 {
        scn.sql(&insert(&scn.table, id, id == 2));
    }
    scn.settle();
    scn.rig.run_ok();
    files_hold_equal_twins(&scn.rig.out_dir().join("snapshot"), 1);
    files_hold_equal_twins(&scn.rig.out_dir(), 2);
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
    scn.sql(&insert(&scn.table, 1, false));
    scn.rig.run_ok();
    w.load(&scn.rig);
    assert_eq!(served(&scn.table), [(1, 1)]);
    scn.rig.amend_export_lines(&[&declaration()]);
    for id in 2..=3 {
        scn.sql(&insert(&scn.table, id, id == 2));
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
    let (_pg, _duckdb) = needs::<(Postgres, DuckDb)>();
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
            .batch_execute(&insert(&table, id, false))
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
    let same = |d: &str, n: &str| format!("{d} IS NOT DISTINCT FROM {n}");
    assert_eq!(
        duckdb_dir_scalar(&dir, "count(*)", Some(&twins(same, "len"))),
        2
    );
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
