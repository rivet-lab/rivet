//! SQL Server `sql_variant` and CLR UDT columns are delivered as text, batch and CDC.
//!
//! tiberius 0.12 panicked (`unimplemented!`) on a `sql_variant` cell and batch had to
//! refuse the column up front; CDC had no guard at all. The oracle is the server's own
//! rendering through `sqlcmd`: `CONVERT(nvarchar(4000), v, 121)` (ISO for temporals)
//! for the variant, and the lowercase hex of `CAST(x AS varbinary(max))` for
//! `hierarchyid` / `geometry` / `geography`. Also pins the one tiberius 0.13 default
//! rivet overrides: no 30 s bound on a server round-trip.

use crate::common::need::*;
use crate::common::*;
use crate::live_value_refusal_text_remedy_load::{ChDb, clickhouse_rows_json, json_text};

const COLS: &str = "id INT PRIMARY KEY, v sql_variant, h hierarchyid, g geometry, gg geography";

/// One INSERT per row: an int, an nvarchar, a datetime2(7), a decimal, a datetimeoffset, NULLs.
fn inserts(table: &str) -> Vec<String> {
    [
        "1, CAST(42 AS int), '/1/2/', geometry::STGeomFromText('POINT(1 2)', 0), \
         geography::Point(47.65, -122.34, 4326)",
        "2, CAST(N'héllo ✓' AS nvarchar(20)), NULL, NULL, NULL",
        "3, CAST('2024-02-29 12:34:56.1234567' AS datetime2(7)), '/', NULL, NULL",
        "4, CAST(12.50 AS decimal(10,2)), NULL, NULL, NULL",
        "5, CAST('2024-02-29 12:00:00.5 +05:30' AS datetimeoffset(1)), NULL, NULL, NULL",
        "6, NULL, NULL, NULL, NULL",
    ]
    .iter()
    .map(|v| format!("INSERT INTO dbo.{table} (id, v, h, g, gg) VALUES ({v})"))
    .collect()
}

/// The source's own text for every row, as `id|v|h|g|gg` with `NULL` for SQL NULL.
fn source_rendering(container: &str, table: &str) -> Vec<String> {
    let hex = |c: &str| format!("LOWER(CONVERT(varchar(max), CAST({c} AS varbinary(max)), 2))");
    sqlcmd_lines(
        container,
        &format!(
            "SELECT CONCAT(id, '|', ISNULL(CONVERT(nvarchar(4000), v, 121), N'NULL'), '|', \
             ISNULL({}, 'NULL'), '|', ISNULL({}, 'NULL'), '|', ISNULL({}, 'NULL')) \
             FROM dbo.{table} ORDER BY id",
            hex("h"),
            hex("g"),
            hex("gg")
        ),
    )
}

/// The rows of `SELECT {cols}` over the parts under `dir`, as DuckDB returns them.
fn parquet_rows(dir: &std::path::Path, cols: &str) -> serde_json::Value {
    let c = stage_for_duckdb(dir);
    duckdb_run_sql_json(&format!(
        "SELECT {cols} FROM read_parquet('{c}/**/*.parquet') ORDER BY id"
    ))
}

/// What rivet wrote, read back by DuckDB, in the same `id|v|h|g|gg` shape.
fn delivered(dir: &std::path::Path) -> Vec<String> {
    let v = parquet_rows(dir, "id, v, h, g, gg");
    v["rows"]
        .as_array()
        .expect("duckdb rows")
        .iter()
        .map(|r| {
            (0..5)
                .map(|i| r[i].as_str().unwrap_or("NULL").to_string())
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect()
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_batch_export_delivers_sql_variant_and_udt_columns_as_the_source_renders_them() {
    let (_mssql, _duckdb) = needs::<(Mssql, DuckDb)>();
    let table = unique_name("mssql_variant");
    mssql_exec(&format!("CREATE TABLE dbo.{table} ({COLS})"));
    let _guard = MssqlTable::adopt(table.clone());
    for sql in inserts(&table) {
        mssql_exec(&sql);
    }
    let want = source_rendering("rivet-mssql-1", &table);
    assert_eq!(want.len(), 6, "oracle rows: {want:?}");
    let rig = variant_rig(&table);
    rig.run_ok();
    let dir = rig.out_dir();
    assert_eq!(delivered(&dir), want);
    assert_variant_text_form(&dir, "v");
    for col in ["h", "g", "gg"] {
        assert_hex_bytes_labelled(&dir, col);
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_capture_delivers_sql_variant_and_udt_columns_as_the_source_renders_them() {
    let (_mssql_cdc, _duckdb) = needs::<(InTurn<MssqlCdc>, DuckDb)>();
    let mut sc = CdcScenario::mssql_with("mssql_cdc_variant", COLS, |r, _| variant_oracle_off(r));
    sc.rig.run_ok(); // pin
    let table = sc.table.clone();
    for sql in inserts(&table) {
        sc.sql(&sql);
    }
    sc.settle();
    sc.rig.run_ok();
    let want = source_rendering("rivet-mssql-cdc-1", &table);
    assert_eq!(want.len(), 6, "oracle rows: {want:?}");
    let dir = sc.rig.out_dir();
    assert_eq!(delivered(&dir), want);
    assert_variant_text_form(&dir, "v");
    for col in ["h", "g", "gg"] {
        assert_hex_bytes_labelled(&dir, col);
    }
}

const GEO_COLS: &str = "id INT PRIMARY KEY, g geometry, gg geography";

/// One INSERT per row: SRID 0 and 4326, NULL, empty, curve types, and a Z/M point.
fn geo_inserts(table: &str) -> Vec<String> {
    [
        "1, geometry::STGeomFromText('POINT(1 2)', 0), geography::Point(47.65, -122.34, 4326)",
        "2, geometry::STGeomFromText('POLYGON((0 0,10 0,10 10,0 10,0 0))', 4326), \
         geography::STGeomFromText('LINESTRING(-122.36 47.656, -122.343 47.656)', 4326)",
        "3, NULL, NULL",
        "4, geometry::STGeomFromText('POINT EMPTY', 0), \
         geography::STGeomFromText('GEOMETRYCOLLECTION EMPTY', 4326)",
        "5, geometry::STGeomFromText('CIRCULARSTRING(0 0, 1 1, 2 0)', 0), \
         geography::STGeomFromText('CIRCULARSTRING(-122.3 47.6, -122.2 47.7, -122.1 47.6)', 4326)",
        "6, geometry::STGeomFromText('COMPOUNDCURVE((0 0,1 1),CIRCULARSTRING(1 1,2 0,3 1))', 0), NULL",
        "7, geometry::STGeomFromText('CURVEPOLYGON(CIRCULARSTRING(0 0,4 0,4 4,0 4,0 0))', 0), NULL",
        "8, geometry::STGeomFromText('POINT(1 2 3 4)', 0), \
         geography::STGeomFromText('POINT(1 2 3 4)', 4326)",
    ]
    .iter()
    .map(|v| format!("INSERT INTO dbo.{table} (id, g, gg) VALUES ({v})"))
    .collect()
}

/// The server's rendering of `expr` per row, read in 200-character slices because sqlcmd truncates a long line.
fn geo_slices(container: &str, table: &str, expr: &str) -> std::collections::BTreeMap<i64, String> {
    let lines = sqlcmd_lines(
        container,
        &format!(
            "WITH n AS (SELECT TOP 60 ROW_NUMBER() OVER (ORDER BY (SELECT 1)) - 1 AS k FROM sys.all_objects) \
             SELECT CONCAT(t.id, '|', n.k, '|', CASE WHEN {expr} IS NULL THEN CASE WHEN n.k = 0 THEN 'NULL' ELSE '' END \
             ELSE SUBSTRING({expr}, n.k * 200 + 1, 200) END) FROM dbo.{table} t CROSS JOIN n \
             WHERE n.k = 0 OR n.k * 200 < ISNULL(LEN({expr}), 0) ORDER BY t.id, n.k"
        ),
    );
    let mut out = std::collections::BTreeMap::new();
    for line in lines {
        let mut f = line.splitn(3, '|');
        let id: i64 = f.next().expect("id").trim().parse().expect("numeric id");
        f.next().expect("slice index");
        out.entry(id)
            .or_insert_with(String::new)
            .push_str(f.next().unwrap_or(""));
    }
    out
}

/// The server's rendering of `a` and `b` per row as `id|a|b`, with `NULL` for SQL NULL.
fn geo_source(container: &str, table: &str, a: &str, b: &str) -> Vec<String> {
    let (a, b) = (
        geo_slices(container, table, a),
        geo_slices(container, table, b),
    );
    a.iter()
        .map(|(id, x)| format!("{id}|{x}|{}", b[id]))
        .collect()
}

/// The lowercase hex of the CLR serialization of column `c`.
fn clr_hex(c: &str) -> String {
    format!("LOWER(CONVERT(varchar(max), CAST({c} AS varbinary(max)), 2))")
}

/// What rivet wrote under `dir`, read back through the parquet reader as `id|a|b`, `NULL` for a null, bytes as lowercase hex.
fn geo_delivered(dir: &std::path::Path, a: &str, b: &str) -> Vec<String> {
    use arrow::util::display::array_value_to_string;
    let cell = |col: &arrow::array::ArrayRef, i: usize| {
        if col.is_null(i) {
            "NULL".to_string()
        } else {
            array_value_to_string(col, i)
                .expect("render a cell")
                .to_lowercase()
        }
    };
    let mut rows: Vec<(i64, String)> = Vec::new();
    for part in files_under(dir)
        .into_iter()
        .filter(|p| p.extension().is_some_and(|e| e == "parquet"))
    {
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
            std::fs::File::open(part).expect("open part"),
        )
        .expect("parquet part")
        .build()
        .expect("parquet reader");
        for batch in reader {
            let batch = batch.expect("record batch");
            let id = batch.column_by_name("id").expect("id column");
            let ids =
                arrow::compute::cast(id, &arrow::datatypes::DataType::Int64).expect("id as i64");
            let ids = ids
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .expect("i64 ids");
            let (ca, cb) = (batch.column_by_name(a), batch.column_by_name(b));
            let (ca, cb) = (ca.expect("first column"), cb.expect("second column"));
            for i in 0..batch.num_rows() {
                rows.push((
                    ids.value(i),
                    format!("{}|{}|{}", ids.value(i), cell(ca, i), cell(cb, i)),
                ));
            }
        }
    }
    rows.sort();
    rows.into_iter().map(|(_, line)| line).collect()
}

/// The `rivet.text_form` of `col` in every part under `dir` that holds the column.
fn text_forms(dir: &std::path::Path, col: &str) -> Vec<Option<String>> {
    files_under(dir)
        .into_iter()
        .filter(|p| p.extension().is_some_and(|e| e == "parquet"))
        .filter_map(|p| {
            let b = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
                std::fs::File::open(p).expect("open part"),
            )
            .expect("parquet part");
            let f = b.schema().field_with_name(col).ok()?.clone();
            Some(f.metadata().get("rivet.text_form").cloned())
        })
        .collect()
}

/// Every part holding `col` labels it `hex_bytes`, and at least one does.
fn assert_hex_bytes_labelled(dir: &std::path::Path, col: &str) {
    let forms = text_forms(dir, col);
    assert!(
        !forms.is_empty() && forms.iter().all(|f| f.as_deref() == Some("hex_bytes")),
        "{col}: rivet.text_form per part: {forms:?}"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_batch_export_labels_geometry_and_geography_hex_bytes_and_keeps_the_clr_hex_of_every_value() {
    let _mssql = needs::<Mssql>();
    let table = unique_name("mssql_geo");
    mssql_exec(&format!("CREATE TABLE dbo.{table} ({GEO_COLS})"));
    let _guard = MssqlTable::adopt(table.clone());
    for sql in geo_inserts(&table) {
        mssql_exec(&sql);
    }
    let want = geo_source("rivet-mssql-1", &table, &clr_hex("g"), &clr_hex("gg"));
    assert_eq!(want.len(), 8, "oracle rows: {want:?}");
    let rig = Rig::mssql_batch(&table);
    rig.run_ok();
    let dir = rig.out_dir();
    assert_eq!(geo_delivered(&dir, "g", "gg"), want);
    assert_hex_bytes_labelled(&dir, "g");
    assert_hex_bytes_labelled(&dir, "gg");
    assert_eq!(text_forms(&dir, "id"), vec![None]);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_capture_labels_geometry_and_geography_hex_bytes_and_keeps_the_clr_hex_of_every_value() {
    let _mssql_cdc = needs::<InTurn<MssqlCdc>>();
    let mut sc = CdcScenario::mssql_with("mssql_cdc_geo", GEO_COLS, |r, _| r);
    sc.rig.run_ok();
    let table = sc.table.clone();
    for sql in geo_inserts(&table) {
        sc.sql(&sql);
    }
    sc.settle();
    sc.rig.run_ok();
    let want = geo_source("rivet-mssql-cdc-1", &table, &clr_hex("g"), &clr_hex("gg"));
    assert_eq!(want.len(), 8, "oracle rows: {want:?}");
    let dir = sc.rig.out_dir();
    assert_eq!(geo_delivered(&dir, "g", "gg"), want);
    assert_hex_bytes_labelled(&dir, "g");
    assert_hex_bytes_labelled(&dir, "gg");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_query_with_stasbinary_and_stsrid_delivers_wkb_and_the_srid_not_the_clr_hex() {
    let _mssql = needs::<Mssql>();
    let table = unique_name("mssql_geo_wkb");
    mssql_exec(&format!("CREATE TABLE dbo.{table} ({GEO_COLS})"));
    let _guard = MssqlTable::adopt(table.clone());
    for sql in geo_inserts(&table) {
        mssql_exec(&sql);
    }
    let wkb = |c: &str| format!("LOWER(CONVERT(varchar(max), {c}.STAsBinary(), 2))");
    let want = geo_source("rivet-mssql-1", &table, &wkb("g"), &wkb("gg"));
    let clr = geo_source("rivet-mssql-1", &table, &clr_hex("g"), &clr_hex("gg"));
    assert_eq!(want.len(), 8, "oracle rows: {want:?}");
    assert_ne!(want, clr, "the WKB is not the CLR hex");
    let rig = Rig::mssql_batch(&table).query(&format!(
        "SELECT id, g.STAsBinary() AS g_wkb, gg.STAsBinary() AS gg_wkb FROM dbo.{table}"
    ));
    rig.run_ok();
    assert_eq!(geo_delivered(&rig.out_dir(), "g_wkb", "gg_wkb"), want);
    let srid = |c: &str| format!("CAST({c}.STSrid AS varchar(10))");
    let want_srid = geo_source("rivet-mssql-1", &table, &srid("g"), &srid("gg"));
    let rig = Rig::mssql_batch(&table).query(&format!(
        "SELECT id, g.STSrid AS g_srid, gg.STSrid AS gg_srid FROM dbo.{table}"
    ));
    rig.run_ok();
    assert_eq!(
        geo_delivered(&rig.out_dir(), "g_srid", "gg_srid"),
        want_srid
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_batch_export_labels_hierarchyid_hex_bytes_and_keeps_the_clr_hex_of_every_value() {
    let _mssql = needs::<Mssql>();
    let table = unique_name("mssql_hier");
    mssql_exec(&format!(
        "CREATE TABLE dbo.{table} (id INT PRIMARY KEY, h hierarchyid, hh hierarchyid)"
    ));
    let _guard = MssqlTable::adopt(table.clone());
    for row in [
        "1, hierarchyid::Parse('/'), hierarchyid::Parse('/1/')",
        "2, hierarchyid::Parse('/1/2.3/'), hierarchyid::Parse('/4/5/6/')",
        "3, NULL, NULL",
    ] {
        mssql_exec(&format!("INSERT INTO dbo.{table} VALUES ({row})"));
    }
    let want = geo_source("rivet-mssql-1", &table, &clr_hex("h"), &clr_hex("hh"));
    assert_eq!(want.len(), 3, "oracle rows: {want:?}");
    let rig = Rig::mssql_batch(&table);
    rig.run_ok();
    let dir = rig.out_dir();
    assert_eq!(geo_delivered(&dir, "h", "hh"), want);
    assert_hex_bytes_labelled(&dir, "h");
    assert_hex_bytes_labelled(&dir, "hh");
}

/// Runs a chunked export keyed on a hierarchyid PK of `rows` rows and asserts the refusal: exit 1, its code, its text, no part written.
fn assert_hierarchyid_key_refused(rows: usize, chunk_size: Option<usize>) {
    let _mssql = needs::<Mssql>();
    let table = unique_name("mssql_hier_key");
    mssql_exec(&format!(
        "CREATE TABLE dbo.{table} (h hierarchyid NOT NULL PRIMARY KEY, v INT NOT NULL)"
    ));
    let _guard = MssqlTable::adopt(table.clone());
    for i in 0..rows {
        let path = if i == 0 {
            "/".to_string()
        } else {
            format!("/{i}/")
        };
        mssql_exec(&format!(
            "INSERT INTO dbo.{table} VALUES (hierarchyid::Parse('{path}'), {i})"
        ));
    }
    let tmp = tempfile::tempdir().expect("tmpdir");
    let out_dir = tmp.path().join("out");
    let mut rig = Rig::mssql_batch(&table)
        .mode("chunked")
        .export_line("chunk_by_key: h")
        .dest_path(out_dir.clone());
    if let Some(n) = chunk_size {
        rig = rig.export_line(&format!("chunk_size: {n}"));
    }
    let out = rig.run_args(&[]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(
        out.status.code(),
        Some(1),
        "a hierarchyid key must be refused: {stderr}"
    );
    assert!(
        stderr.contains("RIVET_PLAN_CHUNK_KEY_UNUSABLE")
            && stderr.contains(
                "Column 'h' is delivered as text, which does not sort as the stored value"
            ),
        "stderr: {stderr}"
    );
    let parts = files_under(&out_dir)
        .into_iter()
        .filter(|p| p.extension().is_some_and(|e| e == "parquet"))
        .count();
    assert_eq!(
        parts, 0,
        "the refusal comes before the first page is written"
    );
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn a_hierarchyid_primary_key_is_refused_as_a_keyset_key_before_the_first_write() {
    assert_hierarchyid_key_refused(6, Some(2));
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn a_hierarchyid_primary_key_on_a_table_smaller_than_chunk_size_is_refused_too() {
    assert_hierarchyid_key_refused(3, Some(100));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_columns_text_declaration_on_a_geometry_column_still_delivers_the_clr_hex_unlabelled() {
    let _mssql = needs::<Mssql>();
    let table = unique_name("mssql_geo_decl");
    mssql_exec(&format!("CREATE TABLE dbo.{table} ({GEO_COLS})"));
    let _guard = MssqlTable::adopt(table.clone());
    for sql in geo_inserts(&table) {
        mssql_exec(&sql);
    }
    let want = geo_source("rivet-mssql-1", &table, &clr_hex("g"), &clr_hex("gg"));
    let rig = Rig::mssql_batch(&table).export_line("columns: {g: text, gg: text}");
    rig.run_ok();
    let dir = rig.out_dir();
    assert_eq!(geo_delivered(&dir, "g", "gg"), want);
    assert_eq!(text_forms(&dir, "g"), vec![None]);
}

#[test]
#[ignore = "live: requires docker compose mssql + RIVET_PREV_RELEASE_BIN"]
fn a_geometry_column_a_previous_release_wrote_is_not_drift_under_fail_and_keeps_its_values() {
    let _mssql = needs::<Mssql>();
    let table = unique_name("mssql_geo_up");
    mssql_exec(&format!("CREATE TABLE dbo.{table} ({GEO_COLS})"));
    let _guard = MssqlTable::adopt(table.clone());
    for sql in geo_inserts(&table) {
        mssql_exec(&sql);
    }
    let want = geo_source("rivet-mssql-1", &table, &clr_hex("g"), &clr_hex("gg"));
    let rig = Rig::mssql_batch(&table)
        .no_oracle("the first run is the previous release, whose parts carry no text form; the ledger grades the hex_bytes label this release adds, so the cell asserts both runs itself")
        .export_line("on_schema_drift: fail");
    let Some(old) = rig.as_previous_release() else {
        return;
    };
    let before = old.run();
    assert!(
        before.status.success(),
        "{}",
        String::from_utf8_lossy(&before.stderr)
    );
    let dir = rig.out_dir();
    assert_eq!(geo_delivered(&dir, "g", "gg"), want);
    for part in files_under(&dir) {
        std::fs::remove_file(part).expect("clear the previous release's parts");
    }
    let mine = rig.run();
    let err = String::from_utf8_lossy(&mine.stderr);
    assert_eq!(mine.status.code(), Some(0), "{err}");
    assert!(!err.contains("type changed"), "{err}");
    assert!(!err.contains("schema changed"), "{err}");
    assert_eq!(geo_delivered(&dir, "g", "gg"), want);
    assert_hex_bytes_labelled(&dir, "g");
    assert_hex_bytes_labelled(&dir, "gg");
}

const GEO_WAREHOUSE_BUCKET: &str = "rivet-qa-clickhouse-load";
const GEO_CH_PASSWORD_ENV: &str = "RIVET_TEST_CH_PASSWORD";

fn geo_table() -> (String, MssqlTable) {
    let table = unique_name("mssql_geo_wh");
    mssql_exec(&format!("CREATE TABLE dbo.{table} ({GEO_COLS})"));
    let guard = MssqlTable::adopt(table.clone());
    for sql in geo_inserts(&table) {
        mssql_exec(&sql);
    }
    (table, guard)
}

fn id_pipe(rows: &[Vec<Option<String>>]) -> Vec<String> {
    rows.iter()
        .map(|r| {
            r.iter()
                .map(|c| c.clone().unwrap_or_else(|| "NULL".to_string()))
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect()
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_labelled_geometry_column_loads_into_clickhouse_and_unhex_recovers_the_clr_bytes() {
    let (_mssql, clickhouse, gcs) = needs::<(Mssql, ClickHouse, FakeGcs)>();
    let clickhouse_url = clickhouse.url();
    ensure_gcs_bucket(GEO_WAREHOUSE_BUCKET);
    let (table, _guard) = geo_table();
    let want = geo_source("rivet-mssql-1", &table, &clr_hex("g"), &clr_hex("gg"));
    let db = ChDb::new();
    let rig = Rig::mssql_batch(&table)
        .dest_gcs(GEO_WAREHOUSE_BUCKET, &unique_name("geoch"), &gcs.url())
        .top_line(&format!(
            "load: {{ target: clickhouse, url: \"{clickhouse_url}\", database: {}, \
             user: {CLICKHOUSE_USER}, password_env: {GEO_CH_PASSWORD_ENV}, pk: [id] }}",
            db.0
        ));
    rig.run_ok();
    rig.load_ok(&[], &[(GEO_CH_PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
    let read = |g: &str, gg: &str| {
        id_pipe(&clickhouse_rows_json(&format!(
            "SELECT id, ifNull({g}, 'NULL'), ifNull({gg}, 'NULL') FROM {}.{table} ORDER BY id FORMAT JSONCompact",
            db.0
        )))
    };
    assert_eq!(read("g", "gg"), want, "clickhouse: the text as delivered");
    assert_eq!(
        read("lower(hex(unhex(g)))", "lower(hex(unhex(gg)))"),
        want,
        "clickhouse: unhex(x) recovers the CLR bytes"
    );
}

#[test]
#[ignore = "live: requires BigQuery creds + mssql"]
fn a_labelled_geometry_column_loads_into_bigquery_and_from_hex_recovers_the_clr_bytes() {
    let Some(bq) = BqLive::from_env("geo_bq") else {
        return;
    };
    let _mssql = needs::<Mssql>();
    let (table, _guard) = geo_table();
    let want = geo_source("rivet-mssql-1", &table, &clr_hex("g"), &clr_hex("gg"));
    let _cleanup = bq.cleanup(&[&table]);
    let rig = Rig::mssql_batch(&table)
        .dest_gcs_live(&bq.bucket, &format!("{}/{table}", bq.prefix))
        .top_line(&bq.load_line(""));
    rig.run_ok();
    rig.load_ok(&[], &[]);
    let read = |g: &str, gg: &str| {
        let rows = bq.read_bq_rows(&format!(
            "SELECT id, IFNULL({g}, 'NULL') AS a, IFNULL({gg}, 'NULL') AS b FROM `{}.{}.{table}` ORDER BY id",
            bq.project, bq.dataset
        ));
        id_pipe(
            &rows
                .iter()
                .map(|r| vec![json_text(&r["id"]), json_text(&r["a"]), json_text(&r["b"])])
                .collect::<Vec<_>>(),
        )
    };
    assert_eq!(read("g", "gg"), want, "bigquery: the text as delivered");
    assert_eq!(
        read("LOWER(TO_HEX(FROM_HEX(g)))", "LOWER(TO_HEX(FROM_HEX(gg)))"),
        want,
        "bigquery: FROM_HEX(x) recovers the CLR bytes"
    );
}

/// A read held behind a schema lock for over 30 s completes. It does not go red when
/// `command_timeout(None)` is removed: tiberius 0.13's 30 s default did not fire while the
/// server held the lock (measured 2026-09-30), so this guards the outcome, not that setting.
#[test]
#[ignore = "live+gate-only: requires docker compose mssql; quarantined from CI, where the reader was not blocked on 3 of 4 runs (cause open)"]
fn a_read_blocked_longer_than_thirty_seconds_still_completes() {
    let (_mssql, _duckdb) = needs::<(Mssql, DuckDb)>();
    let table = format!("rivet.dbo.{}", unique_name("mssql_slow"));
    mssql_exec(&format!(
        "CREATE TABLE {table} (id BIGINT PRIMARY KEY, v BIGINT NOT NULL);\nINSERT INTO {table} VALUES (1,1);"
    ));
    let _guard = MssqlTable::adopt(table.clone());
    let rig = Rig::mssql_batch("mssql_slow")
        .query(&format!("SELECT id, v FROM {table}"))
        .source_line("tuning:")
        .source_line("  lock_timeout_s: 0")
        .source_line("  statement_timeout_s: 0")
        .source_line("  max_retries: 0");
    // A schema-modification lock blocks every reader, snapshot isolation included.
    let tx = format!(
        "BEGIN TRAN; ALTER TABLE {table} ADD blocker INT NULL;\nWAITFOR DELAY '00:01:30';\nROLLBACK;"
    );
    // Resolved before the lock: OBJECT_ID itself waits on the schema lock it would look for.
    let oid = mssql_query_i64(&format!("SELECT OBJECT_ID('{table}')"));
    let writer = std::thread::spawn(move || mssql_exec(&tx));
    let t0 = std::time::Instant::now();
    while mssql_query_i64(&format!(
        "SELECT COUNT(*) FROM sys.dm_tran_locks WHERE request_mode = 'Sch-M' \
         AND resource_associated_entity_id = {oid}"
    )) == 0
    {
        assert!(
            t0.elapsed().as_secs() < 5,
            "fixture: the writer never took the schema lock"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    let started = std::time::Instant::now();
    let said = rig.run_ok_capture();
    let took = started.elapsed();
    writer.join().expect("writer thread");
    assert!(
        took.as_secs() >= 31,
        "the read was not blocked past tiberius' 30 s default ({took:?}), so this proves nothing:\n{said}"
    );
    assert_eq!(duckdb_dir_parquet_i64(&rig.out_dir(), "v"), vec![1]);
}

const VARIANT_COLS: &str = "id INT PRIMARY KEY, v sql_variant, x xml, s nvarchar(20)";

/// A batch rig over a variant table, with the DuckDB source comparison off.
fn variant_rig(table: &str) -> Rig {
    variant_oracle_off(Rig::mssql_batch(table))
}

/// `rig` without the DuckDB source comparison: the one opt-out of every sql_variant cell.
fn variant_oracle_off(rig: Rig) -> Rig {
    rig.no_oracle("sql_variant / CLR UDT: the DuckDB mssql scanner renders ToString()/WKB where rivet delivers the wire bytes, a money as 2 decimals, a float as 1.79769e+308 and a varbinary as mojibake; the cells grade the delivered text against the server's own read-back of it")
}

/// A `sql_variant` literal, the type the delivered text is read back as in the server, and the text rivet delivers for it.
fn variant_cases() -> Vec<(&'static str, &'static str, String)> {
    let zeros = |n: usize| "0".repeat(n);
    let case = |lit, ty, text: &str| (lit, ty, text.to_string());
    vec![
        case("CAST(2147483647 AS int)", "int", "2147483647"),
        case(
            "CAST(-9223372036854775808 AS bigint)",
            "bigint",
            "-9223372036854775808",
        ),
        case("CAST(255 AS tinyint)", "tinyint", "255"),
        case("CAST(-32768 AS smallint)", "smallint", "-32768"),
        case("CAST(1 AS bit)", "bit", "1"),
        case(
            "CAST(99999999999999999999999999999999999999 AS decimal(38,0))",
            "decimal(38,0)",
            "99999999999999999999999999999999999999",
        ),
        case(
            "CAST(-0.0000000001 AS decimal(38,10))",
            "decimal(38,10)",
            "-0.0000000001",
        ),
        case("CAST(12.50 AS numeric(10,2))", "numeric(10,2)", "12.50"),
        case("CAST(12345.6789 AS money)", "money", "12345.6789"),
        case(
            "CAST(-214748.3648 AS smallmoney)",
            "smallmoney",
            "-214748.3648",
        ),
        (
            "CAST(1.7976931348623157E+308 AS float)",
            "float",
            format!("17976931348623157{}", zeros(292)),
        ),
        ("CAST(3.4E+38 AS real)", "real", format!("34{}", zeros(37))),
        case("CAST(0.1 AS float)", "float", "0.1"),
        case("CAST(0.1 AS real)", "real", "0.1"),
        (
            "CAST(1E-300 AS float)",
            "float",
            format!("0.{}1", zeros(299)),
        ),
        case(
            "N'ü' + NCHAR(0xD83D) + NCHAR(0xDE00)",
            "nvarchar(20)",
            "ü😀",
        ),
        case("CAST('abc' AS varchar(10))", "varchar(10)", "abc"),
        case("CAST('' AS varchar(10))", "varchar(10)", ""),
        case("CAST('ab' AS char(5))", "char(5)", "ab   "),
        case("CAST(N'ab' AS nchar(4))", "nchar(4)", "ab  "),
        case("CAST(0x00FF AS varbinary(10))", "varbinary(10)", "00ff"),
        case("CAST(0x AS varbinary(10))", "varbinary(10)", ""),
        case("CAST(0x0102 AS binary(4))", "binary(4)", "01020000"),
        case(
            "CAST('6BA7B810-9DAD-11D1-80B4-00C04FD430C8' AS uniqueidentifier)",
            "uniqueidentifier",
            "6BA7B810-9DAD-11D1-80B4-00C04FD430C8",
        ),
        case("CAST('0001-01-01' AS date)", "date", "0001-01-01"),
        case("CAST('9999-12-31' AS date)", "date", "9999-12-31"),
        case(
            "CAST('23:59:59.9999999' AS time(7))",
            "time(7)",
            "23:59:59.9999999",
        ),
        case("CAST('01:02:03' AS time(0))", "time(0)", "01:02:03"),
        case(
            "CAST('2000-02-29 12:34:56.1234567' AS datetime2(7))",
            "datetime2(7)",
            "2000-02-29 12:34:56.1234567",
        ),
        case(
            "CAST('0001-01-01 00:00:00' AS datetime2(0))",
            "datetime2(0)",
            "0001-01-01 00:00:00",
        ),
        case(
            "CAST('9999-12-31 09:59:59.9999999 -14:00' AS datetimeoffset(7))",
            "datetimeoffset(7)",
            "9999-12-31 09:59:59.9999999 -14:00",
        ),
        case(
            "CAST('2000-01-01 00:00:00 +05:30' AS datetimeoffset(0))",
            "datetimeoffset(0)",
            "2000-01-01 00:00:00 +05:30",
        ),
        case(
            "CAST('2000-01-01 12:34:56.003' AS datetime)",
            "datetime",
            "2000-01-01 12:34:56.003",
        ),
        case(
            "CAST('1753-01-01' AS datetime)",
            "datetime",
            "1753-01-01 00:00:00.000",
        ),
        case(
            "CAST('2000-01-01 12:34' AS smalldatetime)",
            "smalldatetime",
            "2000-01-01 12:34:00",
        ),
        case(
            "CAST(N'é' AS varchar(10)) COLLATE Latin1_General_CI_AS",
            "varchar(10)",
            "é",
        ),
    ]
}

/// One row per case plus a NULL variant, each beside an `xml` and an nvarchar cell.
fn variant_inserts(table: &str) -> Vec<String> {
    let mut rows: Vec<String> = variant_cases()
        .iter()
        .enumerate()
        .map(|(i, (lit, _, _))| format!("{}, {lit}, N'<a>x</a>', N'é'", i + 1))
        .collect();
    rows.push("100, NULL, NULL, NULL".to_string());
    rows.iter()
        .map(|v| format!("INSERT INTO dbo.{table} (id, v, x, s) VALUES ({v})"))
        .collect()
}

/// The ids whose delivered text, parsed back by the server as the stored base type, equals the stored value.
fn variant_round_trip(container: &str, table: &str, delivered: &[(i64, String)]) -> Vec<i64> {
    let cases = variant_cases();
    let branches: Vec<String> = delivered
        .iter()
        .filter_map(|(id, text)| {
            let (_, ty, _) = cases.get(usize::try_from(*id).ok()?.checked_sub(1)?)?;
            let lit = format!("N'{}'", text.replace('\'', "''"));
            let back = if ty.contains("binary") {
                format!("CONVERT({ty}, {lit}, 2)")
            } else {
                format!("CAST({lit} AS {ty})")
            };
            Some(format!(
                "SELECT {id} AS id FROM dbo.{table} WHERE id = {id} AND {back} = CAST(v AS {ty})"
            ))
        })
        .collect();
    sqlcmd_lines(
        container,
        &format!("{} ORDER BY id", branches.join(" UNION ALL ")),
    )
    .iter()
    .map(|l| l.trim().parse().expect("a matched id"))
    .collect()
}

/// What rivet wrote under `dir` for `col` as `(id, text)`, with `None` for a null.
fn variant_delivered(dir: &std::path::Path, col: &str) -> Vec<(i64, Option<String>)> {
    let v = parquet_rows(dir, &format!("id, {col}"));
    v["rows"]
        .as_array()
        .expect("duckdb rows")
        .iter()
        .map(|r| {
            (
                r[0].as_i64()
                    .or_else(|| r[0].as_str()?.parse().ok())
                    .expect("id"),
                r[1].as_str().map(str::to_string),
            )
        })
        .collect()
}

/// Every delivered value equals the pinned text, the server reads each back as the stored value, and the NULL stays NULL.
fn assert_variant_values(container: &str, table: &str, dir: &std::path::Path) {
    let got = variant_delivered(dir, "v");
    let cases = variant_cases();
    assert_eq!(got.len(), cases.len() + 1, "delivered rows: {got:?}");
    for ((id, text), (lit, _, want)) in got.iter().zip(cases.iter()) {
        assert_eq!(text.as_deref(), Some(want.as_str()), "id {id}: {lit}");
    }
    assert_eq!(got.last().map(|r| r.1.clone()), Some(None), "NULL variant");
    let texts: Vec<(i64, String)> = got
        .iter()
        .filter_map(|(id, t)| t.clone().map(|t| (*id, t)))
        .collect();
    let matched = variant_round_trip(container, table, &texts);
    let want_ids: Vec<i64> = (1..=i64::try_from(cases.len()).expect("len")).collect();
    assert_eq!(
        matched, want_ids,
        "ids the server did not read back as the stored value"
    );
}

/// Every part holding `col` labels it `server_text`, and at least one does.
fn assert_variant_text_form(dir: &std::path::Path, col: &str) {
    let forms = text_forms(dir, col);
    assert!(
        !forms.is_empty() && forms.iter().all(|f| f.as_deref() == Some("server_text")),
        "{col}: rivet.text_form per part: {forms:?}"
    );
}

/// The variant column says `server_text` in every part; the columns beside it carry no label.
fn assert_variant_labelled(dir: &std::path::Path) {
    assert_variant_text_form(dir, "v");
    for col in ["id", "x", "s"] {
        let beside = text_forms(dir, col);
        assert!(
            !beside.is_empty() && beside.iter().all(Option::is_none),
            "{col}: rivet.text_form per part: {beside:?}"
        );
    }
}

/// A further run of `rig` exits 0 and reports no schema drift and no label migration.
fn assert_rerun_is_silent(rig: &Rig) {
    let out = rig.run_with_env("RUST_LOG", "info");
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(0), "{err}");
    assert!(!err.contains("schema drift"), "{err}");
    assert!(!err.contains("is now delivered as"), "{err}");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_batch_export_labels_sql_variant_server_text_and_keeps_the_text_of_every_base_type() {
    let (_mssql, _duckdb) = needs::<(Mssql, DuckDb)>();
    let table = unique_name("mssql_variant_lbl");
    mssql_exec(&format!("CREATE TABLE dbo.{table} ({VARIANT_COLS})"));
    let _guard = MssqlTable::adopt(table.clone());
    for sql in variant_inserts(&table) {
        mssql_exec(&sql);
    }
    let rig = variant_rig(&table);
    rig.run_ok();
    let dir = rig.out_dir();
    assert_variant_values("rivet-mssql-1", &table, &dir);
    assert_variant_labelled(&dir);
    assert_rerun_is_silent(&rig);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_capture_labels_sql_variant_server_text_and_keeps_the_text_of_every_base_type() {
    let (_mssql_cdc, _duckdb) = needs::<(InTurn<MssqlCdc>, DuckDb)>();
    let mut sc = CdcScenario::mssql_with("mssql_cdc_variant_lbl", VARIANT_COLS, |r, _| {
        variant_oracle_off(r)
    });
    sc.rig.run_ok();
    let table = sc.table.clone();
    for sql in variant_inserts(&table) {
        sc.sql(&sql);
    }
    sc.settle();
    sc.rig.run_ok();
    let dir = sc.rig.out_dir();
    assert_variant_values("rivet-mssql-cdc-1", &table, &dir);
    assert_variant_labelled(&dir);
    assert_rerun_is_silent(&sc.rig);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_snapshot_of_rows_present_before_the_first_run_labels_sql_variant_on_both_legs() {
    let (_mssql_cdc, _duckdb) = needs::<(InTurn<MssqlCdc>, DuckDb)>();
    let mut sc = CdcScenario::mssql_with("mssql_cdc_variant_snap", VARIANT_COLS, |r, _| {
        variant_oracle_off(r)
    });
    let table = sc.table.clone();
    let inserts = variant_inserts(&table);
    let (before, after) = inserts.split_at(inserts.len() / 2);
    for sql in before {
        sc.sql(sql);
    }
    sc.settle();
    sc.rig.run_ok();
    let dir = sc.rig.out_dir();
    let snapshot_parts = text_forms(&dir, "v");
    assert!(!snapshot_parts.is_empty(), "the snapshot leg wrote no part");
    assert_variant_text_form(&dir, "v");
    for sql in after {
        sc.sql(sql);
    }
    sc.settle();
    sc.rig.run_ok();
    assert!(
        text_forms(&dir, "v").len() > snapshot_parts.len(),
        "the stream leg wrote no part beside the snapshot's"
    );
    assert_variant_values("rivet-mssql-cdc-1", &table, &dir);
    assert_variant_labelled(&dir);
    assert_rerun_is_silent(&sc.rig);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_columns_text_declaration_on_a_sql_variant_column_still_delivers_the_text_unlabelled() {
    let (_mssql, _duckdb) = needs::<(Mssql, DuckDb)>();
    let table = unique_name("mssql_variant_decl");
    mssql_exec(&format!("CREATE TABLE dbo.{table} ({VARIANT_COLS})"));
    let _guard = MssqlTable::adopt(table.clone());
    for sql in variant_inserts(&table) {
        mssql_exec(&sql);
    }
    let rig = variant_rig(&table).export_line("columns: {v: text}");
    rig.run_ok();
    let dir = rig.out_dir();
    assert_variant_values("rivet-mssql-1", &table, &dir);
    assert_eq!(text_forms(&dir, "v"), vec![None]);
}

const SQL_VARIANT_LABELLED_FROM: [u64; 3] = [0, 34, 0];

#[test]
#[ignore = "live: requires docker compose mssql + RIVET_PREV_RELEASE_BIN"]
fn a_sql_variant_column_a_previous_release_wrote_is_not_drift_under_fail_and_keeps_its_text() {
    let (_mssql, _duckdb) = needs::<(Mssql, DuckDb)>();
    let table = unique_name("mssql_variant_up");
    mssql_exec(&format!("CREATE TABLE dbo.{table} ({VARIANT_COLS})"));
    let _guard = MssqlTable::adopt(table.clone());
    for sql in variant_inserts(&table) {
        mssql_exec(&sql);
    }
    mssql_exec(&format!("ALTER TABLE dbo.{table} DROP COLUMN x"));
    let rig = variant_rig(&table).export_line("on_schema_drift: fail");
    let Some(old) = rig.as_previous_release() else {
        return;
    };
    let before = old.run();
    assert!(
        before.status.success(),
        "{}",
        String::from_utf8_lossy(&before.stderr)
    );
    let dir = rig.out_dir();
    assert_variant_values("rivet-mssql-1", &table, &dir);
    let labelled = old.is_release_from(SQL_VARIANT_LABELLED_FROM);
    assert_eq!(
        text_forms(&dir, "v"),
        vec![labelled.then(|| "server_text".to_string())],
        "the previous release's label on a sql_variant column"
    );
    for part in files_under(&dir) {
        std::fs::remove_file(part).expect("clear the previous release's parts");
    }
    let mine = rig.run();
    let err = String::from_utf8_lossy(&mine.stderr);
    assert_eq!(mine.status.code(), Some(0), "{err}");
    assert!(!err.contains("type changed"), "{err}");
    assert!(!err.contains("schema changed"), "{err}");
    assert_variant_values("rivet-mssql-1", &table, &dir);
    assert_variant_text_form(&dir, "v");
}

const VARIANT_WAREHOUSE_BUCKET: &str = "rivet-qa-clickhouse-load";
const VARIANT_CH_PASSWORD_ENV: &str = "RIVET_TEST_CH_PASSWORD";

fn variant_table() -> (String, MssqlTable) {
    let table = unique_name("mssql_variant_wh");
    mssql_exec(&format!("CREATE TABLE dbo.{table} ({VARIANT_COLS})"));
    let guard = MssqlTable::adopt(table.clone());
    for sql in variant_inserts(&table) {
        mssql_exec(&sql);
    }
    (table, guard)
}

/// The text rivet delivers for every row as `(id, text)`, with `None` for the NULL variant.
fn variant_expected() -> Vec<(String, Option<String>)> {
    let mut rows: Vec<(String, Option<String>)> = variant_cases()
        .iter()
        .enumerate()
        .map(|(i, (_, _, text))| ((i + 1).to_string(), Some(text.clone())))
        .collect();
    rows.push(("100".to_string(), None));
    rows
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_labelled_sql_variant_column_loads_into_clickhouse_with_the_delivered_text_of_every_base_type()
{
    let (_mssql, clickhouse, gcs) = needs::<(Mssql, ClickHouse, FakeGcs)>();
    let clickhouse_url = clickhouse.url();
    ensure_gcs_bucket(VARIANT_WAREHOUSE_BUCKET);
    let (table, _guard) = variant_table();
    let db = ChDb::new();
    let rig = variant_rig(&table)
        .dest_gcs(
            VARIANT_WAREHOUSE_BUCKET,
            &unique_name("variantch"),
            &gcs.url(),
        )
        .top_line(&format!(
            "load: {{ target: clickhouse, url: \"{clickhouse_url}\", database: {}, \
             user: {CLICKHOUSE_USER}, password_env: {VARIANT_CH_PASSWORD_ENV}, pk: [id] }}",
            db.0
        ));
    rig.run_ok();
    rig.load_ok(&[], &[(VARIANT_CH_PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
    let rows = clickhouse_rows_json(&format!(
        "SELECT id, v FROM {}.{table} ORDER BY id FORMAT JSONCompact",
        db.0
    ));
    let got: Vec<(String, Option<String>)> = rows
        .iter()
        .map(|r| (r[0].clone().unwrap_or_default(), r[1].clone()))
        .collect();
    assert_eq!(got, variant_expected(), "clickhouse: the text as delivered");
}

#[test]
#[ignore = "live: requires BigQuery creds + mssql"]
fn a_labelled_sql_variant_column_loads_into_bigquery_with_the_delivered_text_of_every_base_type() {
    let Some(bq) = BqLive::from_env("variant_bq") else {
        return;
    };
    let _mssql = needs::<Mssql>();
    let (table, _guard) = variant_table();
    let _cleanup = bq.cleanup(&[&table]);
    let rig = variant_rig(&table)
        .dest_gcs_live(&bq.bucket, &format!("{}/{table}", bq.prefix))
        .top_line(&bq.load_line(""));
    rig.run_ok();
    rig.load_ok(&[], &[]);
    let rows = bq.read_bq_rows(&format!(
        "SELECT id, v FROM `{}.{}.{table}` ORDER BY id",
        bq.project, bq.dataset
    ));
    let got: Vec<(String, Option<String>)> = rows
        .iter()
        .map(|r| (json_text(&r["id"]).unwrap_or_default(), json_text(&r["v"])))
        .collect();
    assert_eq!(got, variant_expected(), "bigquery: the text as delivered");
}
