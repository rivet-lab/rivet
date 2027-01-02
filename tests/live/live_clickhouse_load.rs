//! `rivet load` into ClickHouse (ADR-0035): a CDC change log that the engine
//! collapses by version, read through a `FINAL` view, checked against the source.
//!
//!     docker compose up -d clickhouse fake-gcs && docker compose --profile cdc up -d mysql-cdc
//!     cargo test --test live_suite clickhouse_load -- --ignored

use crate::common::MysqlCdcTable as Table;
use crate::common::need::*;
use crate::common::*;
use mysql::prelude::Queryable;
use rivet::config::SourceType;

pub(crate) const BUCKET: &str = "rivet-qa-clickhouse-load";
pub(crate) const PASSWORD_ENV: &str = "RIVET_TEST_CH_PASSWORD";

fn conn() -> mysql::PooledConn {
    mysql::Pool::new(mysql_cdc_url())
        .expect("mysql pool")
        .get_conn()
        .expect("mysql conn")
}

/// A fresh `(id, v)` table on the CDC stand holding ids `1..=n`.
fn seeded(prefix: &str, n: i64) -> (String, Table) {
    let mut c = conn();
    let tbl = unique_name(prefix);
    c.query_drop(format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT)"
    ))
    .expect("create table");
    let guard = Table(tbl.clone());
    let rows: Vec<String> = (1..=n).map(|i| format!("({i}, {i})")).collect();
    c.query_drop(format!(
        "INSERT INTO {tbl} (id, v) VALUES {}",
        rows.join(", ")
    ))
    .expect("seed rows");
    (tbl, guard)
}

/// Table `tbl` on the PostgreSQL CDC stand, `(id, v)` holding ids `1..=5`.
fn pg_cdc_seeded(c: &mut postgres::Client, tbl: &str) -> PgTable {
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v BIGINT); \
         INSERT INTO {tbl} SELECT g, g FROM generate_series(1, 5) g"
    ))
    .expect("seed");
    PgTable::adopt_on(postgres_cdc_url(), tbl.to_string())
}

/// One ClickHouse statement over HTTP; the response body, or a panic naming the SQL.
pub(crate) fn ch(sql: &str) -> String {
    ch_at(CLICKHOUSE_HTTP_URL.get(), sql)
}

/// [`ch`] against the server at `url`.
fn ch_at(url: &str, sql: &str) -> String {
    let resp = reqwest::blocking::Client::new()
        .post(url)
        .basic_auth(CLICKHOUSE_USER.get(), Some(CLICKHOUSE_PASSWORD.get()))
        .body(sql.to_string())
        .send()
        .expect("post to clickhouse");
    let status = resp.status();
    let body = resp.text().unwrap_or_default();
    assert!(
        status.is_success(),
        "clickhouse HTTP {status}: {body}\nSQL: {sql}"
    );
    body.trim().to_string()
}

/// A scratch ClickHouse database on the server at `.1`, dropped on drop.
pub(crate) struct Db(pub(crate) String, String);

impl Db {
    pub(crate) fn new(prefix: &str) -> Self {
        Self::on(CLICKHOUSE_HTTP_URL.get(), prefix)
    }

    /// A scratch database on the server at `url`.
    fn on(url: &str, prefix: &str) -> Self {
        let name = unique_name(prefix);
        ch_at(url, &format!("CREATE DATABASE {name}"));
        Db(name, url.to_string())
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        let _ = std::panic::catch_unwind(|| {
            ch_at(&self.1, &format!("DROP DATABASE IF EXISTS {}", self.0))
        });
    }
}

/// The `(id, v)` rows of the MySQL source, ordered by id.
fn source_rows(tbl: &str) -> Vec<(i64, i64)> {
    conn()
        .query(format!("SELECT id, v FROM {tbl} ORDER BY id"))
        .expect("read source")
}

/// The raw TSV ClickHouse returns for `sql`, for rows that are not `(id, v)` pairs.
fn clickhouse_rows_tsv(sql: &str) -> String {
    ch(sql)
}

/// [`clickhouse_rows_tsv`] read from the server at `url`.
fn clickhouse_rows_tsv_at(url: &str, sql: &str) -> String {
    ch_at(url, sql)
}

/// The `(id, v)` rows ClickHouse returns for `sql` (a `FORMAT TSV` query).
fn clickhouse_rows(sql: &str) -> Vec<(i64, i64)> {
    pairs(&ch(sql))
}

/// `id\tv` lines of `sql` parsed into pairs.
fn pairs(tsv: &str) -> Vec<(i64, i64)> {
    tsv.lines()
        .filter(|l| !l.is_empty())
        .map(|l| {
            let (a, b) = l.split_once('\t').expect("two columns");
            (a.parse().expect("id"), b.parse().expect("v"))
        })
        .collect()
}

/// `rig` exporting to the fake-gcs bucket and loading into ClickHouse database `db`.
pub(crate) fn into_clickhouse(rig: Rig, db: &Db) -> Rig {
    into_clickhouse_at(rig, db, &unique_name("chload"))
}

/// [`into_clickhouse`] staging under `prefix`.
fn into_clickhouse_at(rig: Rig, db: &Db, prefix: &str) -> Rig {
    into_clickhouse_with_at(rig, db, prefix, "")
}

/// [`into_clickhouse_at`] with `extra` appended to the `load:` fields.
fn into_clickhouse_with_at(rig: Rig, db: &Db, prefix: &str, extra: &str) -> Rig {
    staged_at(rig, prefix).top_line(&format!(
        "load: {{ target: clickhouse, url: \"{}\", database: {}, \
             user: {CLICKHOUSE_USER}, password_env: {PASSWORD_ENV}, pk: [id]{extra} }}",
        db.1, db.0
    ))
}

/// `rig` staging its snapshot and changes under `prefix` of the fake-gcs bucket, with no `load:` block.
fn staged_at(rig: Rig, prefix: &str) -> Rig {
    rig.cdc("initial: snapshot")
        .dest_gcs(BUCKET, prefix, FAKE_GCS_ENDPOINT)
}

pub(crate) fn load(rig: &Rig) {
    rig.load_ok(&[], &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
}

/// The view's live rows equal `source`, and exactly `deleted` is flagged.
fn clickhouse_rows_match_source(view: &str, source: Vec<(i64, i64)>, deleted: &str) {
    assert_eq!(
        clickhouse_rows(&format!(
            "SELECT id, v FROM {view} WHERE NOT __is_deleted ORDER BY id FORMAT TSV"
        )),
        source,
        "the view's live rows must equal the source"
    );
    assert_eq!(
        ch(&format!(
            "SELECT id FROM {view} WHERE __is_deleted ORDER BY id FORMAT TSV"
        )),
        deleted,
        "exactly the deleted keys are flagged"
    );
}

/// Snapshot, then inserts, updates (one key twice, one key moved) and a delete: the view must
/// equal the source row for row, with the deleted key and the moved key's old value flagged.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_mysql_cdc_stream_loads_into_clickhouse_and_the_view_matches_the_source() {
    let (_clickhouse, _gcs, _mysql_cdc) = needs::<(ClickHouse, FakeGcs, MysqlCdc)>();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _guard) = seeded("rivet_ch_cdc", 5);
    let db = Db::new("rivet_chtest");
    let rig = into_clickhouse(Rig::mysql_cdc(&tbl), &db);
    let view = format!("{}.{tbl}", db.0);

    rig.run_ok();
    load(&rig);
    clickhouse_rows_match_source(&view, source_rows(&tbl), "");

    conn()
        .query_drop(format!(
            "INSERT INTO {tbl} (id, v) VALUES (6, 6), (7, 7); \
             UPDATE {tbl} SET v = 99 WHERE id = 1; \
             UPDATE {tbl} SET v = 30 WHERE id = 3; \
             UPDATE {tbl} SET v = 31 WHERE id = 3; \
             UPDATE {tbl} SET id = 9 WHERE id = 4; \
             DELETE FROM {tbl} WHERE id = 2"
        ))
        .expect("changes");
    rig.run_ok();
    load(&rig);
    clickhouse_rows_match_source(&view, source_rows(&tbl), "2\n4");
}

/// A stream with no snapshot leg: the load holds exactly the rows changed after the pin run.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_only_cdc_load_holds_every_row_changed_after_the_pin() {
    let (clickhouse, gcs, _mysql_cdc) = needs::<(ClickHouse, FakeGcs, MysqlCdc)>();
    let clickhouse_url = clickhouse.url();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _guard) = seeded("rivet_ch_stream", 2);
    let db = Db::new("rivet_chstream");
    let rig = Rig::mysql_cdc(&tbl)
        .dest_gcs(BUCKET, &unique_name("chstream"), &gcs.url())
        .top_line(&format!(
            "load: {{ target: clickhouse, url: \"{clickhouse_url}\", database: {}, \
             user: {CLICKHOUSE_USER}, password_env: {PASSWORD_ENV}, pk: [id] }}",
            db.0
        ));
    rig.run_ok();
    conn()
        .query_drop(format!(
            "INSERT INTO {tbl} (id, v) VALUES (3, 3), (4, 4), (5, 5)"
        ))
        .expect("changes");
    rig.run_ok();
    load(&rig);
    clickhouse_rows_match_source(&format!("{}.{tbl}", db.0), vec![(3, 3), (4, 4), (5, 5)], "");
}

/// The same cycle from PostgreSQL: the version decodes an LSN (`hi/lo` hex).
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_postgres_cdc_stream_loads_into_clickhouse_and_the_view_matches_the_source() {
    let (_clickhouse, _gcs, _pg_cdc) = needs::<(ClickHouse, FakeGcs, PostgresCdc)>();
    ensure_gcs_bucket(BUCKET);
    let tbl = unique_name("rivet_ch_pg");
    let slot = unique_name("rivet_ch_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(postgres_cdc_url(), postgres::NoTls).expect("pg");
    let _tbl = pg_cdc_seeded(&mut c, &tbl);
    let source = |c: &mut postgres::Client| -> Vec<(i64, i64)> {
        c.query(&format!("SELECT id, v FROM {tbl} ORDER BY id"), &[])
            .expect("read source")
            .iter()
            .map(|r| (r.get(0), r.get(1)))
            .collect()
    };
    let db = Db::new("rivet_chtest");
    let rig = into_clickhouse(Rig::pg_cdc(&tbl, &slot), &db);
    let view = format!("{}.{tbl}", db.0);

    rig.run_ok();
    load(&rig);
    clickhouse_rows_match_source(&view, source(&mut c), "");

    c.batch_execute(&format!(
        "INSERT INTO {tbl} VALUES (6, 6), (7, 7); \
         UPDATE {tbl} SET v = 99 WHERE id = 1; \
         UPDATE {tbl} SET v = 30 WHERE id = 3; \
         UPDATE {tbl} SET v = 31 WHERE id = 3; \
         UPDATE {tbl} SET id = 9 WHERE id = 4; \
         DELETE FROM {tbl} WHERE id = 2"
    ))
    .expect("changes");
    rig.run_ok();
    load(&rig);
    clickhouse_rows_match_source(&view, source(&mut c), "2\n4");
}

/// Two configs on one PostgreSQL slot, neither with a `checkpoint`, each loaded into a ClickHouse database of its own: the one whose rows the other took is refused, and on a slot of its own with a new baseline its view equals the source.
#[test]
#[ignore = "live: requires docker compose stand"]
fn two_postgres_streams_on_one_slot_reach_clickhouse_whole_once_each_has_its_own() {
    let (_clickhouse, _gcs, _pg_cdc) = needs::<(ClickHouse, FakeGcs, PostgresCdc)>();
    ensure_gcs_bucket(BUCKET);
    let dbs = [Db::new("rivet_ch_first"), Db::new("rivet_ch_second")];
    let own = unique_name("rivet_ch_own");
    let _own = Slot::new(own.clone());
    let cols = "id BIGINT PRIMARY KEY, v BIGINT";
    let mut second = None;
    let mut source = CdcScenario::pg_seeded_with("rivet_ch_2slot", cols, 1..=5, |rig, tbl| {
        second = Some(into_clickhouse(Rig::pg_cdc(tbl, &rig.slot()), &dbs[1]));
        into_clickhouse(rig, &dbs[0])
    });
    let second = second.expect("the second config");
    let tbl = source.table.clone();
    let view = |db: &Db| format!("{}.{tbl}", db.0);
    let want: Vec<(i64, i64)> = (1..=8).map(|id| (id, id)).collect();
    for rig in [&source.rig, &second] {
        rig.run_ok();
        load(rig);
    }
    source.insert(6);
    second.run_ok();
    load(&second);
    source.insert(7);
    assert_refused(
        &source.rig.run_args(&[]),
        Refused::by_code("RIVET_SOURCE_CDC_LOG_GAP", 5),
    );
    second.run_ok();
    load(&second);
    let moved = Db::new("rivet_ch_moved");
    let first = into_clickhouse(Rig::pg_cdc(&tbl, &own), &moved);
    first.run_ok();
    load(&first);
    source.insert(8);
    for (rig, db) in [(&first, &moved), (&second, &dbs[1])] {
        rig.run_ok();
        load(rig);
        clickhouse_rows_match_source(&view(db), want.clone(), "");
    }
}

/// A PostgreSQL delete carries NULL in every non-key column, an array included: the change log still loads, and a NULL array in any other row is refused.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_postgres_cdc_delete_of_a_row_with_an_array_column_still_loads_and_a_null_array_insert_is_refused()
 {
    let (_clickhouse, _gcs, _pg_cdc) = needs::<(ClickHouse, FakeGcs, PostgresCdc)>();
    ensure_gcs_bucket(BUCKET);
    let tbl = unique_name("rivet_ch_pgarr");
    let slot = unique_name("rivet_ch_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(postgres_cdc_url(), postgres::NoTls).expect("pg");
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v BIGINT, a INT[]); \
         INSERT INTO {tbl} SELECT g, g, ARRAY[g::int] FROM generate_series(1, 5) g"
    ))
    .expect("seed");
    let _tbl = PgTable::adopt_on(postgres_cdc_url(), tbl.clone());
    let db = Db::new("rivet_chtest");
    let rig = into_clickhouse(Rig::pg_cdc(&tbl, &slot), &db);
    let view = format!("{}.{tbl}", db.0);

    rig.run_ok();
    load(&rig);
    c.batch_execute(&format!(
        "UPDATE {tbl} SET v = 99 WHERE id = 1; DELETE FROM {tbl} WHERE id = 2"
    ))
    .expect("changes");
    rig.run_ok();
    load(&rig);
    clickhouse_rows_match_source(&view, vec![(1, 99), (3, 3), (4, 4), (5, 5)], "2");

    c.batch_execute(&format!("INSERT INTO {tbl} VALUES (6, 6, NULL)"))
        .expect("a NULL array");
    rig.run_ok();
    let out = rig.load_args_env(&[], &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success(),
        "the NULL array must be refused:\n{err}"
    );
    assert!(
        err.contains("column `a` holds a NULL list")
            && err.contains("RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE"),
        "{err}"
    );
    clickhouse_rows_match_source(&view, vec![(1, 99), (3, 3), (4, 4), (5, 5)], "2");
}

/// The same cycle from SQL Server: the version decodes a 10-byte LSN.
#[test]
#[ignore = "live: requires clickhouse + fake-gcs + mssql-cdc with SQL Server Agent"]
fn a_sql_server_cdc_stream_loads_into_clickhouse_and_the_view_matches_the_source() {
    let (_clickhouse, _gcs, _mssql_cdc) = needs::<(ClickHouse, FakeGcs, InTurn<MssqlCdc>)>();
    ensure_gcs_bucket(BUCKET);
    let table = unique_name("rivet_ch_ms");
    let ci = format!("dbo_{table}");
    mssql_cdc_drop_table(&format!("dbo.{table}"));
    mssql_cdc_exec(&format!(
        "CREATE TABLE dbo.{table}(id BIGINT PRIMARY KEY, v BIGINT)"
    ));
    enable_cdc(&table, &ci);
    let _guard = MssqlCdcTable {
        table: table.clone(),
        ci: ci.clone(),
    };
    mssql_cdc_exec(&format!(
        "INSERT INTO dbo.{table} VALUES (1,1),(2,2),(3,3),(4,4),(5,5)"
    ));
    wait_for_capture(&ci, 5);
    let source = || {
        pairs(
            &mssql_cdc_query_strings(&format!(
                "SELECT CONCAT(id, CHAR(9), v) FROM dbo.{table} ORDER BY id"
            ))
            .join("\n"),
        )
    };
    let db = Db::new("rivet_chtest");
    let rig = into_clickhouse(Rig::mssql_cdc(&table, &ci).cdc("until_current: true"), &db);
    let view = format!("{}.{table}", db.0);

    rig.run_ok();
    load(&rig);
    clickhouse_rows_match_source(&view, source(), "");

    mssql_cdc_exec(&format!(
        "INSERT INTO dbo.{table} VALUES (6,6),(7,7); \
         UPDATE dbo.{table} SET v = 99 WHERE id = 1; \
         UPDATE dbo.{table} SET v = 30 WHERE id = 3; \
         UPDATE dbo.{table} SET v = 31 WHERE id = 3; \
         UPDATE dbo.{table} SET id = 9 WHERE id = 4; \
         DELETE FROM dbo.{table} WHERE id = 2"
    ));
    wait_for_capture(&ci, 16);
    rig.run_ok();
    load(&rig);
    clickhouse_rows_match_source(&view, source(), "2\n4");
}

/// A primary-key-changing UPDATE on SQL Server reaches ClickHouse as a delete of the old
/// key and an insert of the new one: the old key is flagged deleted, never left live.
#[test]
#[ignore = "live: requires clickhouse + fake-gcs + mssql-cdc with SQL Server Agent"]
fn a_sql_server_primary_key_move_flags_the_old_key_deleted_in_clickhouse() {
    let (_clickhouse, _gcs, _mssql_cdc) = needs::<(ClickHouse, FakeGcs, InTurn<MssqlCdc>)>();
    ensure_gcs_bucket(BUCKET);
    let table = unique_name("rivet_ch_mspk");
    let ci = format!("dbo_{table}");
    mssql_cdc_drop_table(&format!("dbo.{table}"));
    mssql_cdc_exec(&format!(
        "CREATE TABLE dbo.{table}(id BIGINT PRIMARY KEY, v BIGINT)"
    ));
    enable_cdc(&table, &ci);
    let _guard = MssqlCdcTable {
        table: table.clone(),
        ci: ci.clone(),
    };
    mssql_cdc_exec(&format!("INSERT INTO dbo.{table} VALUES (1,1),(2,2),(3,3)"));
    wait_for_capture(&ci, 3);
    let source = || {
        pairs(
            &mssql_cdc_query_strings(&format!(
                "SELECT CONCAT(id, CHAR(9), v) FROM dbo.{table} ORDER BY id"
            ))
            .join("\n"),
        )
    };
    let db = Db::new("rivet_chtest");
    let rig = into_clickhouse(Rig::mssql_cdc(&table, &ci).cdc("until_current: true"), &db);
    let view = format!("{}.{table}", db.0);

    rig.run_ok();
    load(&rig);
    clickhouse_rows_match_source(&view, source(), "");

    mssql_cdc_exec(&format!("UPDATE dbo.{table} SET id = 101 WHERE id = 1"));
    wait_for_capture(&ci, 5);
    rig.run_ok();
    load(&rig);
    clickhouse_rows_match_source(&view, source(), "1");
}

/// A captured SQL Server table `(k sql_variant PRIMARY KEY, v varchar)`, whose `v` is unique, loaded into ClickHouse.
struct VariantKeyed {
    table: String,
    ci: String,
    db: Db,
    _dropped: MssqlCdcTable,
}

impl VariantKeyed {
    /// The table holding one row for each of `keys`, the SQL of its key.
    fn holding(keys: &[&str]) -> Self {
        ensure_gcs_bucket(BUCKET);
        let table = unique_name("rivet_ch_variant");
        let ci = format!("dbo_{table}");
        mssql_cdc_drop_table(&format!("dbo.{table}"));
        mssql_cdc_exec(&crate::common::create_sql(
            &format!("dbo.{table}"),
            "(k sql_variant NOT NULL PRIMARY KEY, v varchar(60))",
        ));
        let held = Self {
            _dropped: MssqlCdcTable {
                table: table.clone(),
                ci: ci.clone(),
            },
            table,
            ci,
            db: Db::new("rivet_chtest"),
        };
        held.add(keys);
        enable_cdc(&held.table, &held.ci);
        held
    }

    /// Insert one row for each of `keys`; its `v` is the SQL of the key with `~` for a quote.
    fn add(&self, keys: &[&str]) {
        for key in keys {
            let v = key.replace('\'', "~");
            let row = format!("{key}, '{v}'");
            mssql_cdc_exec(&insert_into(&format!("dbo.{}", self.table), "k, v", &row));
        }
    }

    /// Delete the row added for each of `keys`.
    fn remove(&self, keys: &[&str]) {
        for key in keys {
            let v = key.replace('\'', "~");
            mssql_cdc_exec(&format!("DELETE FROM dbo.{} WHERE v = '{v}'", self.table));
        }
    }

    /// The `load:` line that spells its key as `pk`.
    fn load_line(&self, pk: &str) -> String {
        load_line(CLICKHOUSE_HTTP_URL.get(), &self.db, "").replace(", pk: [id]", pk)
    }

    /// An export of the table whose `load:` block spells its key as `pk`.
    fn export(&self, pk: &str) -> Rig {
        let rig = Rig::mssql_cdc(&self.table, &self.ci).cdc("until_current: true");
        let rig = crate::live_mssql_variant::variant_oracle_off(rig);
        staged_at(rig, &unique_name("chvar")).top_line(&self.load_line(pk))
    }

    /// Run and load `rig` once the capture job has written `changes`; the live rows of the view are those of the source.
    fn delivers(&self, rig: &Rig, changes: i64, step: &str) {
        wait_for_capture(&self.ci, changes);
        rig.run_ok();
        load(rig);
        let (db, table) = (&self.db.0, &self.table);
        let live = clickhouse_rows_tsv(&format!(
            "SELECT v FROM {db}.{table} WHERE NOT __is_deleted FORMAT TSVRaw"
        ));
        let mut live: Vec<String> = live.lines().map(str::to_string).collect();
        let mut source = mssql_cdc_query_strings(&format!("SELECT v FROM dbo.{table}"));
        live.sort();
        source.sort();
        assert_eq!(live, source, "{step}");
    }
}

/// Keys the server tells apart, most of which read alike as text: a number, a float, two collations of a text, two widths of a float, bytes and a date.
const KEYS_THAT_READ_ALIKE: [&str; 9] = [
    "1",
    "CAST(1 AS float)",
    "'1'",
    "CAST('1' COLLATE Latin1_General_BIN AS varchar(9))",
    "CAST(0.1 AS real)",
    "CAST(0.1 AS float)",
    "'31'",
    "0x31",
    "CAST('2020-01-02' AS date)",
];

/// A `sql_variant` key of several types keeps every row of the source in ClickHouse, from the baseline through inserts, updates, deletes and keys that change, whether the load names its key or takes the source's.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_variant_key_of_several_types_delivers_every_row() {
    let (_clickhouse, _gcs, _mssql_cdc) = needs::<(ClickHouse, FakeGcs, InTurn<MssqlCdc>)>();
    for pk in [PK_DEFAULT, ", pk: [k]"] {
        let held = VariantKeyed::holding(&KEYS_THAT_READ_ALIKE);
        let rig = held.export(pk);
        held.delivers(&rig, 0, "baseline");
        held.remove(&["1", "0x31", "CAST(0.1 AS real)"]);
        held.add(&["2", "'2'", "'2020-01-02'", "N'a'"]);
        mssql_cdc_exec(&format!(
            "UPDATE dbo.{t} SET v = 'moved' WHERE v = '2'; \
             UPDATE dbo.{t} SET k = CAST(3 AS bigint) WHERE v = 'moved'; \
             UPDATE dbo.{t} SET k = '3' WHERE v = '~2~'",
            t = held.table
        ));
        held.delivers(&rig, 13, "changes");
        let (db, table) = (&held.db.0, &held.table);
        assert_eq!(
            clickhouse_rows_tsv(&format!(
                "SELECT k, k_type, __is_deleted FROM {db}.{table} WHERE k IN ('2', '3') \
                 ORDER BY k, k_type FORMAT TSV"
            )),
            "2\tnumber\t1\n2\tstring SQL_Latin1_General_CP1_CI_AS\t1\n\
             3\tnumber\t0\n3\tstring SQL_Latin1_General_CP1_CI_AS\t0",
            "pk{pk}"
        );
    }
}

/// A stream whose rows carry no key type goes on over keys of one type, also from a checkpoint that records none, and is refused, by `check` and by each run, once a second type comes, even one deleted since; a new baseline delivers every row, and a load keyed after an unkeyed baseline of two types is refused.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_variant_key_stream_without_types_is_refused_at_a_second_type_and_walked_out() {
    let (_clickhouse, _gcs, _mssql_cdc) = needs::<(ClickHouse, FakeGcs, InTurn<MssqlCdc>)>();
    let held = VariantKeyed::holding(&["1", "CAST(2 AS bigint)"]);
    let mut rig = held.export(", pk: none");
    rig.run_ok();
    edit_checkpoint(&rig, |v| {
        let fields = v.as_object_mut().expect("object");
        assert!(!fields.contains_key("variant_key_types"), "{fields:?}");
        fields.remove("variant_key_seen");
    });
    rig.replace_top_line("load:", &held.load_line(PK_DEFAULT));
    held.add(&["CAST(3.5 AS decimal(5,1))"]);
    held.delivers(&rig, 1, "one type");
    edit_checkpoint(&rig, |v| {
        let seen = &v["variant_key_seen"];
        assert_eq!(*seen, serde_json::json!({ "k": ["number"] }), "{v}");
    });
    held.add(&["'1'"]);
    wait_for_capture(&held.ci, 2);
    assert_refused(&rig.cli(&["check"]), MIXED_IDS);
    held.remove(&["'1'"]);
    wait_for_capture(&held.ci, 3);
    for _ in 0..2 {
        assert_refused(&rig.run(), MIXED_IDS);
    }
    for suffix in ["", "__changes"] {
        clickhouse_drop(&format!("{}.{}{suffix}", held.db.0, held.table));
    }
    std::fs::remove_file(rig.checkpoint()).expect("the checkpoint");
    let emptied = unique_name("chvar");
    rig.rebuilt(|rig| rig.dest_gcs(BUCKET, &emptied, FAKE_GCS_ENDPOINT));
    held.add(&["'1'"]);
    held.delivers(&rig, 4, "a new baseline");
    let unkeyed = VariantKeyed::holding(&["1", "'1'"]);
    let mut rig = unkeyed.export(", pk: none");
    rig.run_ok();
    rig.replace_top_line("load:", &unkeyed.load_line(PK_DEFAULT));
    let out = load_raw(&rig);
    let said = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(5), "{said}");
    assert!(said.contains("RIVET_LOAD_TARGET_OBJECT_CONFLICT"), "{said}");
    assert_refused(&rig.run(), MIXED_IDS);
}

/// A load that dies after appending but before recording itself re-appends its parts on
/// the next load: the copies share key and version, so the view is unchanged and the
/// count gate still passes. The crash follows a first successful load, which owns the log.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_load_that_dies_after_appending_is_re_run_without_duplicating_the_view() {
    let (_clickhouse, _gcs, _mysql_cdc) = needs::<(ClickHouse, FakeGcs, MysqlCdc)>();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _guard) = seeded("rivet_ch_crash", 5);
    let db = Db::new("rivet_chtest");
    let rig = into_clickhouse(Rig::mysql_cdc(&tbl), &db);
    let view = format!("{}.{tbl}", db.0);
    rig.run_ok();
    load(&rig);
    conn()
        .query_drop(format!("INSERT INTO {tbl} (id, v) VALUES (6, 6)"))
        .expect("change");
    rig.run_ok();

    let crashed = rig.load_args_env(
        &[],
        &[
            (PASSWORD_ENV, CLICKHOUSE_PASSWORD.get()),
            ("RIVET_TEST_PANIC_AT", "load_after_append"),
        ],
    );
    assert!(
        !crashed.status.success(),
        "the fault hook must stop the first load"
    );
    ch(&format!("SYSTEM STOP MERGES {view}__changes"));
    load(&rig);

    let physical: u64 = ch(&format!("SELECT count() FROM {view}__changes"))
        .parse()
        .expect("count");
    assert_eq!(
        physical, 7,
        "the re-run appended the second run's row twice"
    );
    clickhouse_rows_match_source(&view, source_rows(&tbl), "");
}

/// A first load that dies after appending consumed no run and owns nothing: every next load is refused `RIVET_LOAD_TARGET_NOT_RIVETS` with the drop remedy, and a load after the drop delivers the source.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_first_load_that_dies_after_appending_is_refused_until_the_leftovers_are_dropped() {
    let (_clickhouse, _gcs, _mysql_cdc) = needs::<(ClickHouse, FakeGcs, MysqlCdc)>();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _guard) = seeded("rivet_ch_first", 5);
    let db = Db::new("rivet_chtest");
    let mut rig = into_clickhouse(Rig::mysql_cdc(&tbl), &db);
    let view = format!("{}.{tbl}", db.0);
    rig.run_ok();

    let crashed = rig.load_args_env(
        &[],
        &[
            (PASSWORD_ENV, CLICKHOUSE_PASSWORD.get()),
            ("RIVET_TEST_PANIC_AT", "load_after_append"),
        ],
    );
    assert!(
        !crashed.status.success(),
        "the fault hook must stop the first load"
    );
    let said = rig.refuses_twice_then(
        &["load"],
        &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())],
        Refused::by_code("RIVET_LOAD_TARGET_NOT_RIVETS", 5),
        vec![],
    );
    assert!(
        said.contains("no record of a successful rivet load")
            && said.contains("drop it, do not rename it"),
        "the refusal says why and names the remedy:\n{said}"
    );

    clickhouse_drop(&format!("{view}, {view}__changes"));
    load(&rig);
    clickhouse_rows_match_source(&view, source_rows(&tbl), "");
}

/// A PostgreSQL `(id, v, updated_at)` table on the main stand holding ids `1..=n`.
fn pg_batch_seeded(prefix: &str, n: i64) -> (String, PgTable, postgres::Client) {
    let mut c = pg_connect();
    let tbl = unique_name(prefix);
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v BIGINT, updated_at TIMESTAMP NOT NULL); \
         INSERT INTO {tbl} SELECT g, g, TIMESTAMP '2026-01-01' FROM generate_series(1, {n}) g"
    ))
    .expect("seed");
    (tbl.clone(), PgTable::adopt(tbl), c)
}

fn pg_rows(c: &mut postgres::Client, tbl: &str) -> Vec<(i64, i64)> {
    c.query(&format!("SELECT id, v FROM {tbl} ORDER BY id"), &[])
        .expect("read source")
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect()
}

fn batch_into_clickhouse(rig: Rig, db: &Db) -> Rig {
    batch_into_clickhouse_at(rig, db, &unique_name("chload"))
}

/// [`batch_into_clickhouse`], staged under `prefix` of the bucket.
fn batch_into_clickhouse_at(rig: Rig, db: &Db, prefix: &str) -> Rig {
    rig.dest_gcs(BUCKET, prefix, FAKE_GCS_ENDPOINT)
        .top_line(&format!(
            "load: {{ target: clickhouse, url: \"{}\", database: {}, \
             user: {CLICKHOUSE_USER}, password_env: {PASSWORD_ENV}, pk: [id] }}",
            db.1, db.0
        ))
}

/// `rivet load` runs where the source's variable is not set (a load task holds no source
/// credential): it types the table from the spec the run recorded on this state and lands the
/// source's rows. On 0.32.2's v38 state the load read the spec under the source key it resolved,
/// empty here, and refused every table, `RIVET_LOAD_SPEC_MISSING`.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_load_without_the_source_variable_types_its_table_from_the_runs_spec() {
    let (clickhouse, gcs, pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    let clickhouse_url = clickhouse.url();
    let gcs_url = gcs.url();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _t, mut c) = pg_batch_seeded("rivet_ch_noenv", 5);
    let db = Db::new("rivet_chtest");
    let dir = tempfile::tempdir().expect("config dir");
    let var = "RIVET_TEST_CH_SOURCE_URL";
    let cfg = dir.path().join("rivet.yaml");
    std::fs::write(
        &cfg,
        format!(
            "source:\n  type: postgres\n  url_env: {var}\nexports:\n  - name: {tbl}\n    \
             table: {tbl}\n    mode: full\n    format: parquet\n    destination: {{ type: gcs, \
             bucket: {BUCKET}, prefix: \"{prefix}/{tbl}/\", endpoint: \"{gcs_url}\", \
             allow_anonymous: true }}\nload: {{ target: clickhouse, url: \"{clickhouse_url}\", \
             database: {db}, user: {CLICKHOUSE_USER}, password_env: {PASSWORD_ENV}, pk: [id] }}\n",
            prefix = unique_name("chnoenv"),
            db = db.0
        ),
    )
    .unwrap();
    let cfg = cfg.to_str().unwrap();
    let ok = |args: &[&str], envs: &[(&str, &str)]| {
        let out = run_rivet_env(args, envs);
        assert!(
            out.status.success(),
            "rivet {args:?}:\n{}",
            String::from_utf8_lossy(&out.stderr)
        );
    };
    ok(&["run", "-c", cfg], &[(var, &pg.url())]);
    ok(
        &["load", "-c", cfg],
        &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())],
    );
    assert_eq!(
        clickhouse_rows(&format!(
            "SELECT id, v FROM {}.{tbl} ORDER BY id FORMAT TSV",
            db.0
        )),
        pg_rows(&mut c, &tbl),
        "the load landed the source's rows"
    );
}

/// `rivet run ... 2>&1 | head` and `rivet load ... 2>&1 | head`: with nobody reading either output, every export is delivered and every table loaded, exit 0.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_and_a_load_nobody_reads_deliver_every_table() {
    let (clickhouse, gcs, pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let (one, _one, mut c) = pg_batch_seeded("rivet_ch_unread_a", 5);
    let (two, _two, _) = pg_batch_seeded("rivet_ch_unread_b", 7);
    let db = Db::new("rivet_chtest");
    let dir = tempfile::tempdir().expect("config dir");
    let cfg = dir.path().join("rivet.yaml");
    let prefix = unique_name("chunread");
    let export = |tbl: &str| {
        format!(
            "  - {{ name: {tbl}, table: {tbl}, mode: full, format: parquet, destination: {{ type: gcs, \
             bucket: {BUCKET}, prefix: \"{prefix}/{tbl}/\", endpoint: \"{}\", allow_anonymous: true }} }}\n",
            gcs.url()
        )
    };
    std::fs::write(
        &cfg,
        format!(
            "source: {{ type: postgres, url: \"{}\" }}\nload: {{ target: clickhouse, url: \"{}\", \
             database: {}, user: {CLICKHOUSE_USER}, password_env: {PASSWORD_ENV}, pk: [id] }}\nexports:\n{}{}",
            pg.url(),
            clickhouse.url(),
            db.0,
            export(&one),
            export(&two)
        ),
    )
    .unwrap();
    let cfg = cfg.to_str().unwrap();
    for args in [
        &["run", "--parallel-exports", "-c", cfg][..],
        &["load", "-c", cfg],
    ] {
        let status = rivet_command(args, &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())])
            .stdout(child_process::unread())
            .stderr(child_process::unread())
            .status()
            .expect("run rivet");
        assert_eq!(status.code(), Some(0), "rivet {args:?}");
    }
    for tbl in [&one, &two] {
        assert_eq!(
            clickhouse_rows(&format!(
                "SELECT id, v FROM {}.{tbl} ORDER BY id FORMAT TSV",
                db.0
            )),
            pg_rows(&mut c, tbl),
            "{tbl} holds the source's rows"
        );
    }
}

/// A whole-table load replaces the table: the second load serves the source as it
/// is now, not the union of both runs.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_into_clickhouse_replaces_the_table_with_the_current_source() {
    let (_clickhouse, _gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _t, mut c) = pg_batch_seeded("rivet_ch_full", 5);
    let db = Db::new("rivet_chtest");
    let rig = batch_into_clickhouse(Rig::pg_batch(&tbl).mode("full"), &db);
    let table = format!("{}.{tbl}", db.0);
    let loaded = || clickhouse_rows(&format!("SELECT id, v FROM {table} ORDER BY id FORMAT TSV"));

    rig.run_ok();
    load(&rig);
    assert_eq!(loaded(), pg_rows(&mut c, &tbl));

    c.batch_execute(&format!(
        "DELETE FROM {tbl} WHERE id = 2; UPDATE {tbl} SET v = 99 WHERE id = 1; \
         INSERT INTO {tbl} VALUES (6, 6, TIMESTAMP '2026-01-02')"
    ))
    .expect("changes");
    rig.run_ok();
    load(&rig);
    assert_eq!(
        loaded(),
        pg_rows(&mut c, &tbl),
        "the second load replaced the first"
    );
}

/// A full load of an emptied source empties the ClickHouse table: the empty newest run
/// is an empty replace, not an "up to date" skip that keeps the stale rows.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_of_an_emptied_source_empties_the_clickhouse_table() {
    let (_clickhouse, _gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _t, mut c) = pg_batch_seeded("rivet_ch_emptied", 5);
    let db = Db::new("rivet_chtest");
    let rig = batch_into_clickhouse(Rig::pg_batch(&tbl).mode("full"), &db);
    let table = format!("{}.{tbl}", db.0);
    let loaded = || clickhouse_rows(&format!("SELECT id, v FROM {table} ORDER BY id FORMAT TSV"));

    rig.run_ok();
    load(&rig);
    assert_eq!(loaded().len(), 5);

    c.batch_execute(&format!("TRUNCATE {tbl}"))
        .expect("truncate");
    rig.run_ok();
    load(&rig);
    assert_eq!(
        loaded(),
        pg_rows(&mut c, &tbl),
        "the table matches the source's empty snapshot"
    );
}

/// A full load that finds no staged run writes nothing: the table keeps its rows after `cleanup_source` removed the loaded parts, and after a run's prefix was deleted before its load.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_over_an_empty_staging_leaves_the_clickhouse_table_as_it_was() {
    let (clickhouse, gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _t, mut c) = pg_batch_seeded("rivet_ch_nostage", 5);
    let db = Db::new("rivet_chtest");
    let prefix = unique_name("chnostage");
    let rig = Rig::pg_batch(&tbl)
        .mode("full")
        .dest_gcs(BUCKET, &prefix, &gcs.url())
        .top_line(&load_line(&clickhouse.url(), &db, ", cleanup_source: true"));
    let source = pg_rows(&mut c, &tbl);
    let held = || {
        clickhouse_rows(&format!(
            "SELECT id, v FROM {}.{tbl} ORDER BY id FORMAT TSV",
            db.0
        ))
    };
    let parts = || {
        rig.fake_gcs_destination_names()
            .into_iter()
            .filter(|n| n.ends_with(".parquet"))
            .count()
    };

    rig.run_ok();
    assert_eq!(parts(), 1, "the run stages one part");
    load(&rig);
    assert_eq!(held(), source);
    assert_eq!(parts(), 0, "cleanup_source removed the loaded part");
    load(&rig);
    assert_eq!(held(), source, "a load after the cleanup writes nothing");

    rig.run_ok();
    assert_eq!(parts(), 1, "the next run stages one part");
    rig.empty_fake_gcs_destination();
    assert_eq!(rig.fake_gcs_destination_names(), Vec::<String>::new());
    load(&rig);
    assert_eq!(
        held(),
        source,
        "a load of a run whose staged files are gone writes nothing"
    );
}

/// An incremental export: the first (cursor-less) run loads a table, the first
/// delta renames it into the change log behind a view that picks the latest cursor.
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_export_into_clickhouse_adopts_the_table_and_serves_the_latest_rows() {
    let (_clickhouse, _gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _t, mut c) = pg_batch_seeded("rivet_ch_inc", 5);
    let db = Db::new("rivet_chtest");
    let rig = batch_into_clickhouse(
        Rig::pg_batch(&tbl)
            .mode("incremental")
            .export_line("cursor_column: updated_at"),
        &db,
    );
    let view = format!("{}.{tbl}", db.0);

    rig.run_ok();
    load(&rig);
    c.batch_execute(&format!(
        "UPDATE {tbl} SET v = 99, updated_at = TIMESTAMP '2026-02-01' WHERE id = 1; \
         INSERT INTO {tbl} VALUES (6, 6, TIMESTAMP '2026-02-01')"
    ))
    .expect("changes");
    rig.run_ok();
    load(&rig);

    assert_eq!(
        ch(&format!(
            "SELECT engine FROM system.tables WHERE database = '{}' AND name = '{tbl}' FORMAT TSV",
            db.0
        )),
        "View",
        "the first delta turned the table into the change log behind a view"
    );
    assert_eq!(
        clickhouse_rows(&format!("SELECT id, v FROM {view} ORDER BY id FORMAT TSV")),
        pg_rows(&mut c, &tbl)
    );
}

/// A row a repair appends to an incremental change log, stamped with the cursor it is written
/// over, is the one the view serves, whatever its own cursor; a later repair of the key wins
/// over it, and so does the next load.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_repaired_row_of_an_incremental_log_wins_until_the_next_load() {
    let (_clickhouse, _gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _t, mut c) = pg_batch_seeded("rivet_ch_fix", 3);
    let db = Db::new("rivet_chtest");
    let rig = batch_into_clickhouse(
        Rig::pg_batch(&tbl)
            .mode("incremental")
            .export_line("cursor_column: updated_at"),
        &db,
    );
    let view = format!("{}.{tbl}", db.0);
    let held = || clickhouse_rows(&format!("SELECT id, v FROM {view} ORDER BY id FORMAT TSV"));
    let deliver = |c: &mut postgres::Client, day: &str| {
        c.batch_execute(&format!(
            "UPDATE {tbl} SET v = v + 10, updated_at = TIMESTAMP '{day}'"
        ))
        .expect("change");
        rig.run_ok();
        load(&rig);
    };
    let repair = |v: i64, own_cursor: &str| {
        ch(&format!(
            "INSERT INTO {view}__changes (id, v, updated_at, __pos, __seq) \
             SELECT id, {v}, {own_cursor}, toString(updated_at), \
             (SELECT greatest(ifNull(max(__seq), 0), 0) + 1 FROM {view}__changes) \
             FROM {view} WHERE id <= 2"
        ));
    };

    rig.run_ok();
    load(&rig);
    deliver(&mut c, "2026-02-01 10:00:00.123456");
    assert_eq!(held(), [(1, 11), (2, 12), (3, 13)]);

    repair(70, "toDateTime64('2025-01-01 00:00:00', 6)");
    assert_eq!(held(), [(1, 70), (2, 70), (3, 13)], "an older cursor");
    ch(&format!(
        "INSERT INTO {view}__changes (id, v, updated_at, __pos, __seq) \
         VALUES (1, 80, '2026-02-01 10:00:00.123456', '2026-02-01 10:00:00.123456', 2)"
    ));
    assert_eq!(held(), [(1, 80), (2, 70), (3, 13)], "a second repair");

    c.batch_execute(&format!("UPDATE {tbl} SET v = v + 100"))
        .expect("a change that keeps the cursor");
    let reset = rig.cli(&["state", "reset", "--export", rig.export_name()]);
    assert!(reset.status.success(), "{reset:?}");
    rig.run_ok();
    load(&rig);
    assert_eq!(held(), pg_rows(&mut c, &tbl), "a table read again");
    repair(90, "updated_at");
    assert_eq!(held(), [(1, 90), (2, 90), (3, 113)], "a repair after it");

    deliver(&mut c, "2026-02-01 10:00:00.123457");
    assert_eq!(held(), pg_rows(&mut c, &tbl), "the next load");
}

/// `state reset` of an incremental export into ClickHouse: the next run holds the whole
/// table again, and it is appended to the change log, never landed over it. Rows the source
/// deleted before the reset stay in the view, on that cycle and the next.
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_pass_after_a_state_reset_keeps_what_clickhouse_held_for_two_cycles() {
    let (_clickhouse, _gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _t, mut c) = pg_batch_seeded("rivet_ch_reset", 5);
    let db = Db::new("rivet_chtest");
    let rig = batch_into_clickhouse(
        Rig::pg_batch(&tbl)
            .mode("incremental")
            .export_line("cursor_column: updated_at"),
        &db,
    );
    let view = format!("{}.{tbl}", db.0);
    let held = || clickhouse_rows(&format!("SELECT id, v FROM {view} ORDER BY id FORMAT TSV"));

    rig.run_ok();
    load(&rig);
    let before = held();
    assert_eq!(before, pg_rows(&mut c, &tbl));
    c.batch_execute(&format!("DELETE FROM {tbl} WHERE id <= 2"))
        .expect("delete at the source");
    let reset = rig.cli(&["state", "reset", "--export", rig.export_name()]);
    assert!(
        reset.status.success(),
        "{}",
        String::from_utf8_lossy(&reset.stderr)
    );
    for cycle in ["after the reset", "next cycle"] {
        rig.run_ok();
        load(&rig);
        assert_eq!(
            held(),
            before,
            "{cycle}: the rows the source deleted are kept"
        );
    }
}

/// A change log keyed on one `load.pk` cannot take a load keyed on another: rows the
/// old key already collapsed cannot be told apart again, so the load refuses before
/// writing and the view keeps serving what it served. One config on one state DB, its
/// `load.pk` edited between two loads; the row inserted in between is what the second
/// load carries, since a load with nothing new is up to date before it compares a key.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_load_pk_is_refused_before_it_rekeys_the_change_log() {
    let (clickhouse, gcs, _mysql_cdc) = needs::<(ClickHouse, FakeGcs, MysqlCdc)>();
    let clickhouse_url = clickhouse.url();
    ensure_gcs_bucket(BUCKET);
    let mut c = conn();
    let tbl = unique_name("rivet_ch_pk");
    c.query_drop(format!(
        "DROP TABLE IF EXISTS {tbl}; CREATE TABLE {tbl} (id BIGINT, tenant BIGINT, v INT, \
         PRIMARY KEY (id, tenant)); INSERT INTO {tbl} VALUES (1, 1, 11), (1, 2, 12)"
    ))
    .expect("seed");
    let _guard = Table(tbl.clone());
    let db = Db::new("rivet_chtest");
    let keyed = |pk: &str| {
        format!(
            "load: {{ target: clickhouse, url: \"{clickhouse_url}\", database: {}, \
             user: {CLICKHOUSE_USER}, password_env: {PASSWORD_ENV}, pk: [{pk}] }}",
            db.0
        )
    };
    let mut rig = Rig::mysql_cdc(&tbl)
        .cdc("initial: snapshot")
        .dest_gcs(BUCKET, &unique_name("chload"), &gcs.url())
        .top_line(&keyed("id, tenant"));
    rig.run_ok();
    load(&rig);
    let view = format!("{}.{tbl}", db.0);
    let rows = || {
        ch(&format!(
            "SELECT id, tenant, v FROM {view} ORDER BY id, tenant FORMAT TSV"
        ))
    };
    let before = rows();
    assert_eq!(
        before, "1\t1\t11\n1\t2\t12",
        "the composite key keeps both rows"
    );

    c.query_drop(format!("INSERT INTO {tbl} VALUES (2, 1, 21)"))
        .expect("change");
    rig.replace_top_line("load:", &keyed("id"));
    rig.run_ok();
    let out = rig.load_args_env(&[], &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success() && err.contains("collapses versions by (id, tenant)"),
        "a re-keyed load must refuse, naming both keys:\n{err}"
    );
    assert_eq!(rows(), before, "nothing was written: the view is unchanged");
    assert_eq!(
        ch(&format!("SELECT count() FROM {view}__changes")),
        "2",
        "nothing was written: the change log holds the two snapshot rows"
    );
}

/// The SQLite state beside each Rig's config, under a Postgres state pass too: there every
/// Rig shares one ledger, so a second Rig would not be a state DB that never saw the first.
const OWN_SQLITE_STATE: (&str, &str) = ("RIVET_STATE_URL", "");

/// What `db.name` is and holds: its engine and DDL from the catalog, and its `(id, v)` rows.
fn object_as_it_stands(db: &Db, name: &str) -> (String, String) {
    (
        ch(&format!(
            "SELECT engine, create_table_query FROM system.tables WHERE database = '{}' \
             AND name = '{name}' FORMAT TSVRaw",
            db.0
        )),
        ch(&format!(
            "SELECT id, v FROM {}.{name} ORDER BY id, v FORMAT TSV",
            db.0
        )),
    )
}

/// Rivet's own view and change log, met by the same export from a state DB that never
/// recorded them (a moved config, a lost `.rivet_state.db`): the load refuses on every
/// cycle with `RIVET_LOAD_TARGET_NOT_RIVETS`, leaves both objects as they were and
/// journals only `refused`, which never makes them this ledger's own.
fn a_load_from_another_state_db_is_refused_every_cycle(
    db: &Db,
    tbl: &str,
    build: impl Fn() -> Rig,
    change: impl FnOnce(),
) {
    let env = [(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get()), OWN_SQLITE_STATE];
    let run = |rig: &Rig| {
        let out = rig.run_with_envs(&[OWN_SQLITE_STATE]);
        assert!(
            out.status.success(),
            "run:\n{}",
            String::from_utf8_lossy(&out.stderr)
        );
    };
    let owner = build();
    run(&owner);
    owner.load_ok(&[], &env);
    change();
    run(&owner);
    owner.load_ok(&[], &env);

    let view = format!("{}.{tbl}", db.0);
    let log = format!("{tbl}__changes");
    ch(&format!("SYSTEM STOP MERGES {view}__changes"));
    let stand = || [object_as_it_stands(db, tbl), object_as_it_stands(db, &log)];
    let before = stand();
    assert!(
        before[0].0.starts_with("View\t")
            && before[1]
                .0
                .split('\t')
                .next()
                .is_some_and(|engine| engine.ends_with("MergeTree")),
        "fixture: rivet's own view over its own change log:\n{before:?}"
    );

    let mut other = build();
    run(&other);
    let said = other.refuses_twice_then(
        &["load"],
        &env,
        Refused::by_code("RIVET_LOAD_TARGET_NOT_RIVETS", 5),
        vec![],
    );
    assert!(
        said.contains(&format!("refusing to replace `{view}`: it exists"))
            && said.contains("no record of a successful rivet load"),
        "the refusal names the object and why:\n{said}"
    );
    assert_eq!(stand(), before, "the view and the log are what they were");
    assert_eq!(
        StateDb::for_run(&other.config_path(), &[OWN_SQLITE_STATE]).load_statuses(&view),
        vec!["refused"; 2],
        "only refusals are journaled, and a refusal claims nothing"
    );
}

/// An incremental export's view and log, loaded again from a state DB that never saw them.
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_from_another_state_db_refuses_rivets_own_view_and_log_every_cycle() {
    let (_clickhouse, _gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _t, mut c) = pg_batch_seeded("rivet_ch_inc_lost", 5);
    let db = Db::new("rivet_chtest");
    a_load_from_another_state_db_is_refused_every_cycle(
        &db,
        &tbl,
        || {
            batch_into_clickhouse(
                Rig::pg_batch(&tbl)
                    .mode("incremental")
                    .export_line("cursor_column: updated_at"),
                &db,
            )
        },
        || {
            c.batch_execute(&format!(
                "UPDATE {tbl} SET v = 99, updated_at = TIMESTAMP '2026-02-01' WHERE id = 1; \
                 INSERT INTO {tbl} VALUES (6, 6, TIMESTAMP '2026-02-01')"
            ))
            .expect("changes");
        },
    );
}

/// A CDC stream's view and log, loaded again from a state DB and checkpoint that never saw them.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_load_from_another_state_db_refuses_rivets_own_view_and_log_every_cycle() {
    let (_clickhouse, _gcs, _mysql_cdc) = needs::<(ClickHouse, FakeGcs, MysqlCdc)>();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _guard) = seeded("rivet_ch_cdc_lost", 5);
    let db = Db::new("rivet_chtest");
    a_load_from_another_state_db_is_refused_every_cycle(
        &db,
        &tbl,
        || into_clickhouse(Rig::mysql_cdc(&tbl), &db),
        || {
            conn()
                .query_drop(format!(
                    "INSERT INTO {tbl} (id, v) VALUES (6, 6); UPDATE {tbl} SET v = 99 WHERE id = 1"
                ))
                .expect("changes");
        },
    );
}

/// HDW-1: a load from a state DB that never saw a CDC run crosses it between two rolls; once the run ends, the warehouse holds every row of the source.
fn a_load_from_another_state_db_crosses_a_rolling_cdc_run(
    loader: Rig,
    runner: Rig,
    view: &str,
    first_load_roll: u32,
    insert: impl FnOnce(),
    source: impl Fn() -> Vec<(i64, i64)>,
) {
    let envs = [(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get()), OWN_SQLITE_STATE];
    let ungraded = [
        (PASSWORD_ENV, CLICKHOUSE_PASSWORD.get()),
        OWN_SQLITE_STATE,
        (
            "RIVET_TEST_NO_ORACLE",
            "a second client reads the warehouse back against the source",
        ),
    ];
    let pin = loader.run_with_envs(&[OWN_SQLITE_STATE]);
    assert!(
        pin.status.success(),
        "the pin run:\n{}",
        String::from_utf8_lossy(&pin.stderr)
    );
    loader.load_ok(&[], &envs);
    insert();
    let parked = tempfile::tempdir().expect("marker directory");
    let marker = parked.path().join("rolled.paused");
    let marker_env = marker.display().to_string();
    let mut run = runner.spawn_args_env(
        &[],
        &[
            OWN_SQLITE_STATE,
            ("RIVET_TEST_PAUSE_AT", "cdc_after_parts_before_ack:8000"),
            ("RIVET_TEST_PAUSE_MARKER", &marker_env),
        ],
    );
    let (mut rolls, mut crossings) = (0, 0);
    let began = std::time::Instant::now();
    let status = loop {
        if let Some(status) = run.try_wait().expect("try_wait") {
            break status;
        }
        assert!(
            began.elapsed() < std::time::Duration::from_secs(180),
            "the rolling run never ended"
        );
        if marker.is_file() {
            std::fs::remove_file(&marker).expect("clear the park marker");
            rolls += 1;
            if rolls < first_load_roll {
                continue;
            }
            let mid = loader.load_args_env(&[], &ungraded);
            assert!(
                mid.status.success(),
                "the load beside the rolling run:\n{}",
                String::from_utf8_lossy(&mid.stderr)
            );
            crossings += 1;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    };
    assert!(status.success(), "the rolling run ends clean: {status}");
    assert!(
        crossings >= 2,
        "fixture: the load crossed the run between {crossings} rolls, not two or more"
    );
    loader.load_ok(&[], &ungraded);
    clickhouse_rows_match_source(view, source(), "");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_load_from_another_state_db_does_not_strand_a_rolling_cdc_run_mysql() {
    let (_clickhouse, _gcs, _mysql_cdc) = needs::<(ClickHouse, FakeGcs, MysqlCdc)>();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _guard) = seeded("rivet_ch_hdw1", 5);
    let db = Db::new("rivet_chtest");
    let prefix = unique_name("chload");
    let loader = into_clickhouse_at(Rig::mysql_cdc(&tbl), &db, &prefix);
    let runner = staged_at(
        Rig::mysql_cdc(&tbl)
            .export_named(loader.export_name())
            .checkpoint_path(loader.checkpoint())
            .cdc("rollover: 3"),
        &prefix,
    );
    a_load_from_another_state_db_crosses_a_rolling_cdc_run(
        loader,
        runner,
        &format!("{}.{tbl}", db.0),
        1,
        || {
            let mut c = conn();
            for i in 6..=14 {
                c.query_drop(format!("INSERT INTO {tbl} (id, v) VALUES ({i}, {i})"))
                    .expect("the backlog");
            }
        },
        || source_rows(&tbl),
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_gc_orphans_load_from_another_state_db_spares_a_rolling_cdc_runs_part_mysql() {
    let (_clickhouse, _gcs, _mysql_cdc) = needs::<(ClickHouse, FakeGcs, MysqlCdc)>();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _guard) = seeded("rivet_ch_hdw1gc", 5);
    let db = Db::new("rivet_chtest");
    let prefix = unique_name("chload");
    let loader = into_clickhouse_with_at(Rig::mysql_cdc(&tbl), &db, &prefix, ", gc_orphans: true");
    let runner = staged_at(
        Rig::mysql_cdc(&tbl)
            .export_named(loader.export_name())
            .checkpoint_path(loader.checkpoint())
            .cdc("rollover: 3"),
        &prefix,
    );
    a_load_from_another_state_db_crosses_a_rolling_cdc_run(
        loader,
        runner,
        &format!("{}.{tbl}", db.0),
        2,
        || {
            let mut c = conn();
            for i in 6..=14 {
                c.query_drop(format!("INSERT INTO {tbl} (id, v) VALUES ({i}, {i})"))
                    .expect("the backlog");
            }
        },
        || source_rows(&tbl),
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_gc_orphans_load_from_another_state_db_spares_a_rolling_cdc_runs_part_postgres() {
    let (_clickhouse, _gcs, _pg_cdc) = needs::<(ClickHouse, FakeGcs, PostgresCdc)>();
    ensure_gcs_bucket(BUCKET);
    let tbl = unique_name("rivet_ch_pggc");
    let slot = unique_name("rivet_ch_pggc_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(postgres_cdc_url(), postgres::NoTls).expect("pg");
    let _tbl = pg_cdc_seeded(&mut c, &tbl);
    let db = Db::new("rivet_chtest");
    let prefix = unique_name("chload");
    let loader =
        into_clickhouse_with_at(Rig::pg_cdc(&tbl, &slot), &db, &prefix, ", gc_orphans: true");
    let runner = staged_at(
        Rig::pg_cdc(&tbl, &slot)
            .export_named(loader.export_name())
            .checkpoint_path(loader.checkpoint())
            .cdc("rollover: 3"),
        &prefix,
    );
    let mut writer = postgres::Client::connect(postgres_cdc_url(), postgres::NoTls).expect("pg");
    a_load_from_another_state_db_crosses_a_rolling_cdc_run(
        loader,
        runner,
        &format!("{}.{tbl}", db.0),
        2,
        || {
            for i in 6..=14 {
                writer
                    .batch_execute(&format!("INSERT INTO {tbl} VALUES ({i}, {i})"))
                    .expect("the backlog");
            }
        },
        || {
            let mut reader =
                postgres::Client::connect(postgres_cdc_url(), postgres::NoTls).expect("pg");
            pg_rows(&mut reader, &tbl)
        },
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_gc_orphans_load_from_another_state_db_spares_a_cdc_runs_first_part_mysql() {
    let (_clickhouse, _gcs, _mysql_cdc) = needs::<(ClickHouse, FakeGcs, MysqlCdc)>();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _guard) = seeded("rivet_ch_start", 5);
    let db = Db::new("rivet_chtest");
    let prefix = unique_name("chload");
    let loader = staged_at(Rig::mysql_cdc(&tbl), &prefix).top_line(&load_line(
        &db.1,
        &db,
        ", gc_orphans: true",
    ));
    let runner = staged_at(
        Rig::mysql_cdc(&tbl)
            .export_named(loader.export_name())
            .checkpoint_path(loader.checkpoint())
            .cdc("rollover: 3"),
        &prefix,
    );
    a_load_from_another_state_db_crosses_a_rolling_cdc_run(
        loader,
        runner,
        &format!("{}.{tbl}", db.0),
        1,
        || {
            let mut c = conn();
            for i in 6..=14 {
                c.query_drop(format!("INSERT INTO {tbl} (id, v) VALUES ({i}, {i})"))
                    .expect("the backlog");
            }
        },
        || source_rows(&tbl),
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_gc_orphans_load_from_another_state_db_spares_a_cdc_runs_first_part_postgres() {
    let (_clickhouse, _gcs, _pg_cdc) = needs::<(ClickHouse, FakeGcs, PostgresCdc)>();
    ensure_gcs_bucket(BUCKET);
    let tbl = unique_name("rivet_ch_pgstart");
    let slot = unique_name("rivet_ch_pgstart_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(postgres_cdc_url(), postgres::NoTls).expect("pg");
    let _tbl = pg_cdc_seeded(&mut c, &tbl);
    let db = Db::new("rivet_chtest");
    let prefix = unique_name("chload");
    let loader = staged_at(Rig::pg_cdc(&tbl, &slot), &prefix).top_line(&load_line(
        &db.1,
        &db,
        ", gc_orphans: true",
    ));
    let runner = staged_at(
        Rig::pg_cdc(&tbl, &slot)
            .export_named(loader.export_name())
            .checkpoint_path(loader.checkpoint())
            .cdc("rollover: 3"),
        &prefix,
    );
    let mut writer = postgres::Client::connect(postgres_cdc_url(), postgres::NoTls).expect("pg");
    a_load_from_another_state_db_crosses_a_rolling_cdc_run(
        loader,
        runner,
        &format!("{}.{tbl}", db.0),
        1,
        || {
            for i in 6..=14 {
                writer
                    .batch_execute(&format!("INSERT INTO {tbl} VALUES ({i}, {i})"))
                    .expect("the backlog");
            }
        },
        || {
            let mut reader =
                postgres::Client::connect(postgres_cdc_url(), postgres::NoTls).expect("pg");
            pg_rows(&mut reader, &tbl)
        },
    );
}

/// A materialized view on the change log writes rows of its own; the load's count
/// must be the rows it inserted, or every load after the view is attached refuses.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_materialized_view_on_the_change_log_does_not_break_the_count() {
    let (_clickhouse, _gcs, _mysql_cdc) = needs::<(ClickHouse, FakeGcs, MysqlCdc)>();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _guard) = seeded("rivet_ch_mv", 3);
    let db = Db::new("rivet_chtest");
    let rig = into_clickhouse(Rig::mysql_cdc(&tbl), &db);
    let view = format!("{}.{tbl}", db.0);
    rig.run_ok();
    load(&rig);
    clickhouse_create_table(
        &format!("{view}_audit"),
        "(id Int64) ENGINE = MergeTree ORDER BY id",
    );
    ch(&format!(
        "CREATE MATERIALIZED VIEW {view}_audit_mv TO {view}_audit AS SELECT id FROM {view}__changes"
    ));
    conn()
        .query_drop(format!(
            "INSERT INTO {tbl} (id, v) VALUES (4, 4); UPDATE {tbl} SET v = 9 WHERE id = 1"
        ))
        .expect("changes");
    rig.run_ok();
    load(&rig);
    clickhouse_rows_match_source(&view, source_rows(&tbl), "");
}

/// uuid, jsonb, a fractional time and arrays (one empty) load and keep their values:
/// the uuid recovers through the resolver's own cast, the time keeps its microseconds.
#[test]
#[ignore = "live: requires docker compose stand"]
fn uuid_json_time_and_array_columns_load_with_their_values() {
    let (_clickhouse, _gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let mut c = pg_connect();
    let tbl = unique_name("rivet_ch_types");
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, u UUID, j JSONB, t TIME, a INT[]); \
         INSERT INTO {tbl} VALUES \
           (1, 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', '{{\"k\": [1, 2]}}', '13:45:07.123456', '{{1,2}}'), \
           (2, NULL, NULL, NULL, '{{}}')"
    ))
    .expect("seed");
    let _t = PgTable::adopt(tbl.clone());
    let db = Db::new("rivet_chtest");
    let rig = batch_into_clickhouse(Rig::pg_batch(&tbl).mode("full"), &db);
    rig.run_ok();
    load(&rig);

    let table = format!("{}.{tbl}", db.0);
    let got = clickhouse_rows_tsv(&format!(
        "SELECT id, ifNull(toString(u), ''), \
         ifNull(j, ''), ifNull(toString(t), ''), toString(a) FROM {table} ORDER BY id FORMAT TSV"
    ));
    let rows: Vec<Vec<&str>> = got.lines().map(|l| l.split('\t').collect()).collect();
    assert_eq!(rows.len(), 2, "{got}");
    assert_eq!(rows[0][1], "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "uuid");
    let json: serde_json::Value = serde_json::from_str(rows[0][2]).expect("json text");
    assert_eq!(json, serde_json::json!({"k": [1, 2]}), "jsonb");
    assert_eq!(
        rows[0][3], "49507.123456",
        "13:45:07.123456 as seconds since midnight"
    );
    assert_eq!(rows[0][4], "[1,2]", "array");
    assert_eq!(&rows[1][1..4], ["", "", ""], "NULLs stay NULL");
    assert_eq!(rows[1][4], "[]", "an empty array loads as []");
}

/// The type ClickHouse's catalog holds for `column` of `database`.`table`.
fn catalog_type(database: &str, table: &str, column: &str) -> String {
    ch(&format!(
        "SELECT type FROM system.columns WHERE database = '{database}' AND table = '{table}' \
         AND name = '{column}' FORMAT TSVRaw"
    ))
}

/// `id\tvalue` lines of a uuid column as ClickHouse prints it, a NULL as empty.
fn clickhouse_rows_uuid_lines(table: &str, column: &str) -> Vec<String> {
    ch(&format!(
        "SELECT concat(toString(id), '\t', ifNull(toString({column}), 'NULL')) FROM {table} \
         ORDER BY id FORMAT TSVRaw"
    ))
    .lines()
    .map(str::to_string)
    .collect()
}

const UUID_EDGES: [&str; 5] = [
    "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
    "01020304-0506-0708-090a-0b0c0d0e0f10",
    "00000000-0000-0000-0000-000000000000",
    "ffffffff-ffff-ffff-ffff-ffffffffffff",
    "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
];

/// PostgreSQL `uuid` and `uuid[]` load as native `UUID` and `Array(Nullable(UUID))`, each value the text the source holds.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_postgres_uuid_and_uuid_array_load_into_clickhouse_as_native_uuid() {
    let (_clickhouse, _gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let mut c = pg_connect();
    let tbl = unique_name("rivet_ch_uuid");
    let [a, b, zero, full, v1] = UUID_EDGES;
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, u UUID, ua UUID[]); \
         INSERT INTO {tbl} VALUES \
           (1, '{a}', ARRAY['{b}'::uuid, NULL, '{v1}'::uuid]), \
           (2, NULL, ARRAY[NULL::uuid]), \
           (3, '{zero}', '{{}}'), \
           (4, '{full}', ARRAY['{a}'::uuid])"
    ))
    .expect("seed");
    let _t = PgTable::adopt(tbl.clone());
    let db = Db::new("rivet_chtest");
    let rig = batch_into_clickhouse(Rig::pg_batch(&tbl).mode("full"), &db);
    rig.run_ok();
    load(&rig);

    assert_eq!(catalog_type(&db.0, &tbl, "u"), "Nullable(UUID)");
    assert_eq!(catalog_type(&db.0, &tbl, "ua"), "Array(Nullable(UUID))");
    let table = format!("{}.{tbl}", db.0);
    let source: Vec<String> = c
        .query(
            &format!("SELECT id, coalesce(u::text, ''), ua::text FROM {tbl} ORDER BY id"),
            &[],
        )
        .expect("read source")
        .iter()
        .map(|r| {
            format!(
                "{}\t{}\t{}",
                r.get::<_, i64>(0),
                r.get::<_, String>(1),
                r.get::<_, String>(2)
            )
        })
        .collect();
    let got: Vec<String> = clickhouse_rows_tsv(&format!(
        "SELECT concat(toString(id), '\t', ifNull(toString(u), ''), '\t', '{{', \
         arrayStringConcat(arrayMap(x -> ifNull(toString(x), 'NULL'), ua), ','), '}}') \
         FROM {table} ORDER BY id FORMAT TSVRaw"
    ))
    .lines()
    .map(str::to_string)
    .collect();
    assert_eq!(got, source, "the values a second client reads back");
}

/// An incremental export with a `uuid` column lands the first run and a later delta as native `UUID` in the change log behind the view.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_postgres_incremental_uuid_column_loads_into_clickhouse_as_native_uuid() {
    let (_clickhouse, _gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let mut c = pg_connect();
    let tbl = unique_name("rivet_ch_uinc");
    let [a, b, zero, full, _] = UUID_EDGES;
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, u UUID, updated_at TIMESTAMP NOT NULL); \
         INSERT INTO {tbl} VALUES (1, '{a}', TIMESTAMP '2026-01-01'), (2, '{b}', TIMESTAMP '2026-01-01'), \
           (3, NULL, TIMESTAMP '2026-01-01')"
    ))
    .expect("seed");
    let _t = PgTable::adopt(tbl.clone());
    let db = Db::new("rivet_chtest");
    let rig = batch_into_clickhouse(
        Rig::pg_batch(&tbl)
            .mode("incremental")
            .export_line("cursor_column: updated_at"),
        &db,
    );
    let view = format!("{}.{tbl}", db.0);
    let live = || -> Vec<String> {
        clickhouse_rows_tsv(&format!(
            "SELECT concat(toString(id), '\t', ifNull(toString(u), 'NULL')) FROM {view} ORDER BY id FORMAT TSVRaw"
        ))
        .lines()
        .map(str::to_string)
        .collect()
    };
    let source = |c: &mut postgres::Client| -> Vec<String> {
        c.query(
            &format!("SELECT id, coalesce(u::text, 'NULL') FROM {tbl} ORDER BY id"),
            &[],
        )
        .expect("read source")
        .iter()
        .map(|r| format!("{}\t{}", r.get::<_, i64>(0), r.get::<_, String>(1)))
        .collect()
    };

    rig.run_ok();
    load(&rig);
    assert_eq!(live(), source(&mut c));

    c.batch_execute(&format!(
        "UPDATE {tbl} SET u = '{full}', updated_at = TIMESTAMP '2026-02-01' WHERE id = 1; \
         INSERT INTO {tbl} VALUES (4, '{zero}', TIMESTAMP '2026-02-01')"
    ))
    .expect("changes");
    rig.run_ok();
    load(&rig);
    assert_eq!(
        catalog_type(&db.0, &format!("{tbl}__changes"), "u"),
        "Nullable(UUID)"
    );
    assert_eq!(live(), source(&mut c));
}

/// SQL Server `uniqueidentifier` loads as native `UUID`, each value the text the source renders.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_sql_server_uniqueidentifier_loads_into_clickhouse_as_native_uuid() {
    let (_clickhouse, _gcs, _mssql) = needs::<(ClickHouse, FakeGcs, Mssql)>();
    ensure_gcs_bucket(BUCKET);
    let tbl = unique_name("rivet_ch_uid");
    let rows: Vec<String> = UUID_EDGES
        .iter()
        .enumerate()
        .map(|(i, u)| format!("({}, '{}')", i + 1, u.to_uppercase()))
        .collect();
    mssql_exec(&format!(
        "CREATE TABLE dbo.{tbl} (id BIGINT PRIMARY KEY, u UNIQUEIDENTIFIER NULL); \
         INSERT INTO dbo.{tbl} VALUES {}, (9, NULL)",
        rows.join(", ")
    ));
    let _t = MssqlTable::adopt(format!("dbo.{tbl}"));
    let db = Db::new("rivet_chtest");
    let rig = batch_into_clickhouse(
        Rig::mssql_batch(&tbl)
            .query(&format!("SELECT id, u FROM dbo.{tbl}"))
            .mode("full"),
        &db,
    );
    rig.run_ok();
    load(&rig);

    assert_eq!(catalog_type(&db.0, &tbl, "u"), "Nullable(UUID)");
    let source = mssql_query_strings(&format!(
        "SELECT CONCAT(id, CHAR(9), ISNULL(LOWER(CONVERT(varchar(36), u)), 'NULL')) FROM dbo.{tbl} ORDER BY id"
    ));
    assert_eq!(
        clickhouse_rows_uuid_lines(&format!("{}.{tbl}", db.0), "u"),
        source,
        "the values a second client reads back"
    );
}

/// A SQL Server CDC stream with a `uniqueidentifier` column lands it as native `UUID`: inserted, updated and deleted keys read back as the source holds them.
#[test]
#[ignore = "live: requires clickhouse + fake-gcs + mssql-cdc with SQL Server Agent"]
fn a_sql_server_cdc_uniqueidentifier_column_loads_into_clickhouse_as_native_uuid() {
    let (_clickhouse, _gcs, _mssql_cdc) = needs::<(ClickHouse, FakeGcs, InTurn<MssqlCdc>)>();
    ensure_gcs_bucket(BUCKET);
    let table = unique_name("rivet_ch_msuid");
    let ci = format!("dbo_{table}");
    let [a, b, zero, full, _] = UUID_EDGES;
    mssql_cdc_drop_table(&format!("dbo.{table}"));
    mssql_cdc_exec(&format!(
        "CREATE TABLE dbo.{table}(id BIGINT PRIMARY KEY, u UNIQUEIDENTIFIER NULL)"
    ));
    enable_cdc(&table, &ci);
    let _guard = MssqlCdcTable {
        table: table.clone(),
        ci: ci.clone(),
    };
    mssql_cdc_exec(&format!(
        "INSERT INTO dbo.{table} VALUES (1, '{a}'), (2, '{b}'), (3, NULL)"
    ));
    wait_for_capture(&ci, 3);
    let source = || {
        mssql_cdc_query_strings(&format!(
            "SELECT CONCAT(id, CHAR(9), ISNULL(LOWER(CONVERT(varchar(36), u)), 'NULL')) \
             FROM dbo.{table} ORDER BY id"
        ))
    };
    let db = Db::new("rivet_chtest");
    let rig = into_clickhouse(Rig::mssql_cdc(&table, &ci).cdc("until_current: true"), &db);
    let view = format!("{}.{table}", db.0);
    let live = || -> Vec<String> {
        clickhouse_rows_tsv(&format!(
            "SELECT concat(toString(id), '\t', ifNull(toString(u), 'NULL')) FROM {view} \
             WHERE NOT __is_deleted ORDER BY id FORMAT TSVRaw"
        ))
        .lines()
        .map(str::to_string)
        .collect()
    };

    rig.run_ok();
    load(&rig);
    assert_eq!(
        catalog_type(&db.0, &format!("{table}__changes"), "u"),
        "Nullable(UUID)"
    );
    assert_eq!(live(), source());

    mssql_cdc_exec(&format!(
        "INSERT INTO dbo.{table} VALUES (4, '{zero}'); \
         UPDATE dbo.{table} SET u = '{full}' WHERE id = 1; \
         DELETE FROM dbo.{table} WHERE id = 2"
    ));
    wait_for_capture(&ci, 7);
    rig.run_ok();
    load(&rig);
    assert_eq!(live(), source());
}

/// A SQL Server computed column keeps its value in every inserted, updated and deleted row, persisted or not, as a plain column and as the key.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_sql_server_computed_column_loads_as_the_source_has_it() {
    let (_clickhouse, _gcs, _mssql_cdc) = needs::<(ClickHouse, FakeGcs, InTurn<MssqlCdc>)>();
    ensure_gcs_bucket(BUCKET);
    for key in ["id", "k"] {
        a_computed_column_loads(key);
    }
}

/// The body of the cell above for a table keyed by `key`.
fn a_computed_column_loads(key: &str) {
    let db = Db::new("rivet_chtest");
    let line = load_line(CLICKHOUSE_HTTP_URL.get(), &db, "").replace("[id]", &format!("[{key}]"));
    let cols = format!(
        "id INT NOT NULL, v INT, k AS (id * 100) PERSISTED NOT NULL, \
         p AS (CONVERT(varchar(12), v) + '!') PERSISTED, \
         n AS (CONVERT(nvarchar(12), v) + NCHAR(1078)), \
         d AS (CONVERT(decimal(10, 2), v) / 3), one AS (1), PRIMARY KEY ({key})"
    );
    let shape = |r: Rig, _: &str| staged_at(r, &unique_name("chcomp")).top_line(&line);
    let mut scn = CdcScenario::mssql_with("rivet_ch_mscomp", &cols, shape);
    scn.insert_together(&[1, 2, 3]);
    scn.settle();
    scn.rig.run_ok();
    load(&scn.rig);
    scn.update(1);
    scn.insert(4);
    scn.delete(2);
    scn.settle();
    scn.rig.run_ok();
    load(&scn.rig);
    let source = mssql_cdc_query_strings(&format!(
        "SELECT CONCAT_WS(' ', id, v, k, p, n, ROUND(CAST(d AS float), 5), one) \
           FROM dbo.{} ORDER BY id",
        scn.table
    ));
    let view = format!("{}.{}", db.0, scn.table);
    let text = ["id", "v", "k", "p", "n", "round(toFloat64(d), 5)", "one"]
        .map(|c| format!("ifNull(toString({c}), 'NULL')"))
        .join(", ");
    let live = ch(&format!(
        "SELECT concat_ws(' ', {text}) FROM {view} WHERE NOT __is_deleted ORDER BY id FORMAT TSVRaw"
    ));
    assert_eq!(live.lines().collect::<Vec<_>>(), source, "key {key}");
    let gone = ch(&format!(
        "SELECT {key} FROM {view} WHERE __is_deleted FORMAT TSV"
    ));
    assert_eq!(gone, if key == "k" { "200" } else { "2" });
}

/// A PostgreSQL CDC stream with a `uuid` column lands it as native `UUID`: inserted, updated and deleted keys read back as the source holds them.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_postgres_cdc_uuid_column_loads_into_clickhouse_as_native_uuid() {
    let (_clickhouse, _gcs, _pg_cdc) = needs::<(ClickHouse, FakeGcs, PostgresCdc)>();
    ensure_gcs_bucket(BUCKET);
    let tbl = unique_name("rivet_ch_pguid");
    let slot = unique_name("rivet_ch_slot");
    let _slot = Slot::new(slot.clone());
    let [a, b, zero, full, _] = UUID_EDGES;
    let mut c = postgres::Client::connect(postgres_cdc_url(), postgres::NoTls).expect("pg");
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, u UUID); \
         INSERT INTO {tbl} VALUES (1, '{a}'), (2, '{b}'), (3, NULL)"
    ))
    .expect("seed");
    let _tbl = PgTable::adopt_on(postgres_cdc_url(), tbl.clone());
    let db = Db::new("rivet_chtest");
    let rig = into_clickhouse(Rig::pg_cdc(&tbl, &slot), &db);
    let view = format!("{}.{tbl}", db.0);
    let live = || -> Vec<String> {
        clickhouse_rows_tsv(&format!(
            "SELECT concat(toString(id), '\t', ifNull(toString(u), 'NULL')) FROM {view} \
             WHERE NOT __is_deleted ORDER BY id FORMAT TSVRaw"
        ))
        .lines()
        .map(str::to_string)
        .collect()
    };
    let source = |c: &mut postgres::Client| -> Vec<String> {
        c.query(
            &format!("SELECT id, coalesce(u::text, 'NULL') FROM {tbl} ORDER BY id"),
            &[],
        )
        .expect("read source")
        .iter()
        .map(|r| format!("{}\t{}", r.get::<_, i64>(0), r.get::<_, String>(1)))
        .collect()
    };

    rig.run_ok();
    load(&rig);
    assert_eq!(
        catalog_type(&db.0, &format!("{tbl}__changes"), "u"),
        "Nullable(UUID)"
    );
    assert_eq!(live(), source(&mut c));

    c.batch_execute(&format!(
        "INSERT INTO {tbl} VALUES (4, '{zero}'); \
         UPDATE {tbl} SET u = '{full}' WHERE id = 1; \
         DELETE FROM {tbl} WHERE id = 2"
    ))
    .expect("changes");
    rig.run_ok();
    load(&rig);
    assert_eq!(live(), source(&mut c));
}

/// A change log an earlier release loaded with `FixedString(16)` bytes is refused by code before anything is written, naming the column, the cause and a remedy that works.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_change_log_holding_uuid_as_fixed_string_is_refused_with_a_working_remedy() {
    let (_clickhouse, _gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let mut c = pg_connect();
    let tbl = unique_name("rivet_ch_uuidlog");
    let [a, b, ..] = UUID_EDGES;
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, u UUID, updated_at TIMESTAMP NOT NULL); \
         INSERT INTO {tbl} VALUES (1, '{a}', TIMESTAMP '2026-01-01')"
    ))
    .expect("seed");
    let _t = PgTable::adopt(tbl.clone());
    let db = Db::new("rivet_chtest");
    let rig = batch_into_clickhouse(
        Rig::pg_batch(&tbl)
            .mode("incremental")
            .export_line("cursor_column: updated_at"),
        &db,
    );
    let log = format!("{}.{tbl}__changes", db.0);
    rig.run_ok();
    load(&rig);
    c.batch_execute(&format!(
        "INSERT INTO {tbl} VALUES (2, '{b}', TIMESTAMP '2026-02-01')"
    ))
    .expect("delta");
    rig.run_ok();
    load(&rig);
    assert_eq!(
        catalog_type(&db.0, &format!("{tbl}__changes"), "u"),
        "Nullable(UUID)"
    );

    for st in [
        format!("ALTER TABLE {log} ADD COLUMN u_old Nullable(FixedString(16))"),
        format!(
            "ALTER TABLE {log} UPDATE u_old = toFixedString(unhex(replaceAll(toString(u), '-', '')), 16) \
             WHERE 1 SETTINGS mutations_sync = 2"
        ),
        format!("ALTER TABLE {log} DROP COLUMN u"),
        format!("ALTER TABLE {log} RENAME COLUMN u_old TO u"),
    ] {
        ch(&st);
    }
    c.batch_execute(&format!(
        "INSERT INTO {tbl} VALUES (3, '{a}', TIMESTAMP '2026-03-01')"
    ))
    .expect("second delta");
    rig.run_ok();
    let before = ch(&format!("SELECT count() FROM {log} FORMAT TSV"));
    let out = rig.load_args_env(&[], &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
    assert!(!out.status.success(), "the load must be refused");
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.contains("RIVET_LOAD_TARGET_OBJECT_CONFLICT")
            && err.contains(&format!(
                "column `u` of `{log}` holds UUIDs as FixedString(16) raw bytes"
            ))
            && err.contains("Or take the new type"),
        "{err}"
    );
    assert_eq!(
        ch(&format!("SELECT count() FROM {log} FORMAT TSV")),
        before,
        "nothing written"
    );
    let mut statements: Vec<&str> = Vec::new();
    for l in err.lines() {
        if l.starts_with(&format!("ALTER TABLE {log} ")) && !statements.contains(&l) {
            statements.push(l);
        }
    }
    assert_eq!(statements.len(), 4, "{err}");
    for st in statements {
        ch(st);
    }
    let out = rig.load_args_env(&[], &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
    assert!(
        out.status.success(),
        "the remedy must clear the refusal: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        catalog_type(&db.0, &format!("{tbl}__changes"), "u"),
        "Nullable(UUID)"
    );
    assert_eq!(
        clickhouse_rows_uuid_lines(&format!("{}.{tbl}", db.0), "u"),
        [format!("1\t{a}"), format!("2\t{b}"), format!("3\t{a}")]
    );
}

/// A whole-table load over a table an earlier release landed with `FixedString(16)` replaces it with the native `UUID` column.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_replaces_a_fixed_string_uuid_table_with_the_native_column() {
    let (_clickhouse, _gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let mut c = pg_connect();
    let tbl = unique_name("rivet_ch_uuidfull");
    let [a, ..] = UUID_EDGES;
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, u UUID); INSERT INTO {tbl} VALUES (1, '{a}')"
    ))
    .expect("seed");
    let _t = PgTable::adopt(tbl.clone());
    let db = Db::new("rivet_chtest");
    let rig = batch_into_clickhouse(Rig::pg_batch(&tbl).mode("full"), &db);
    rig.run_ok();
    load(&rig);
    let table = format!("{}.{tbl}", db.0);
    clickhouse_drop(&table);
    clickhouse_create_table(
        &table,
        "(id Int64, u Nullable(FixedString(16))) ENGINE = MergeTree ORDER BY tuple()",
    );
    rig.run_ok();
    load(&rig);
    assert_eq!(catalog_type(&db.0, &tbl, "u"), "Nullable(UUID)");
    assert_eq!(
        clickhouse_rows_uuid_lines(&format!("{}.{tbl}", db.0), "u"),
        [format!("1\t{a}")]
    );
}

/// One CDC cycle staged on `dest`, loaded into ClickHouse — by rivet sending each part,
/// or, with `collection`, by ClickHouse reading it from the store itself.
fn staged_cdc_cycle(
    prefix: &str,
    dest: impl Fn(Rig) -> Rig,
    envs: &[(&str, &str)],
    collection: Option<&str>,
) {
    let (tbl, _guard) = seeded(prefix, 5);
    let db = Db::new("rivet_chtest");
    let extra = collection
        .map(|c| format!(", named_collection: {c}"))
        .unwrap_or_default();
    let rig = dest(Rig::mysql_cdc(&tbl).cdc("initial: snapshot")).top_line(&format!(
        "load: {{ target: clickhouse, url: \"{CLICKHOUSE_HTTP_URL}\", database: {}, \
         user: {CLICKHOUSE_USER}, password_env: {PASSWORD_ENV}, pk: [id]{extra} }}",
        db.0
    ));
    let mut all: Vec<(&str, &str)> = envs.to_vec();
    all.push((PASSWORD_ENV, CLICKHOUSE_PASSWORD.get()));
    let view = format!("{}.{tbl}", db.0);
    let run = rig.run_args_env(&[], envs);
    assert!(
        run.status.success(),
        "run: {}",
        String::from_utf8_lossy(&run.stderr)
    );
    rig.load_ok(&[], &all);
    clickhouse_rows_match_source(&view, source_rows(&tbl), "");
    conn()
        .query_drop(format!(
            "INSERT INTO {tbl} (id, v) VALUES (6, 6); UPDATE {tbl} SET v = 9 WHERE id = 1; \
             DELETE FROM {tbl} WHERE id = 2"
        ))
        .expect("changes");
    let run = rig.run_args_env(&[], envs);
    assert!(
        run.status.success(),
        "run: {}",
        String::from_utf8_lossy(&run.stderr)
    );
    rig.load_ok(&[], &all);
    clickhouse_rows_match_source(&view, source_rows(&tbl), "2");
}

pub(crate) const MINIO_ENV: [(&str, &str); 2] = [
    ("RIVET_TEST_MINIO_AK", MINIO_ACCESS_KEY),
    ("RIVET_TEST_MINIO_SK", MINIO_SECRET_KEY),
];
pub(crate) const S3_BUCKET: &str = "rivet-qa-clickhouse-load-s3";
const AZ_CONTAINER: &str = "rivet-qa-clickhouse-load-az";

pub(crate) fn on_s3(rig: Rig) -> Rig {
    rig.dest_s3(S3_BUCKET, &unique_name("chload"), MINIO_ENDPOINT)
}

fn on_azure(rig: Rig) -> Rig {
    rig.dest_azure(AZ_CONTAINER, &unique_name("chload"))
}

/// An export staged on S3 (MinIO) loads into ClickHouse, rivet sending the parts.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_stream_staged_on_s3_loads_into_clickhouse() {
    let (_minio, _clickhouse, _mysql_cdc) = needs::<(Minio, ClickHouse, MysqlCdc)>();
    ensure_minio_bucket(S3_BUCKET);
    staged_cdc_cycle("rivet_ch_s3", on_s3, &MINIO_ENV, None);
}

/// …and ClickHouse reads the same parts from S3 itself through a named collection.
#[test]
#[ignore = "live: requires clickhouse (named collections) + minio + mysql-cdc"]
fn a_cdc_stream_staged_on_s3_is_pulled_by_clickhouse() {
    let (_minio, _clickhouse, _mysql_cdc) = needs::<(Minio, ClickHouse, MysqlCdc)>();
    ensure_minio_bucket(S3_BUCKET);
    staged_cdc_cycle("rivet_ch_s3p", on_s3, &MINIO_ENV, Some("rivet_stand_minio"));
}

/// An export staged on Azure (Azurite) loads into ClickHouse, rivet sending the parts.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_stream_staged_on_azure_loads_into_clickhouse() {
    let (_azurite, _clickhouse, _mysql_cdc) = needs::<(Azurite, ClickHouse, MysqlCdc)>();
    ensure_azure_container(AZ_CONTAINER);
    staged_cdc_cycle(
        "rivet_ch_az",
        on_azure,
        &[("RIVET_TEST_AZURITE_KEY", AZURITE_KEY)],
        None,
    );
}

/// …and ClickHouse reads the same parts from Azure itself through a named collection.
#[test]
#[ignore = "live: requires clickhouse (named collections) + azurite + mysql-cdc"]
fn a_cdc_stream_staged_on_azure_is_pulled_by_clickhouse() {
    let (_azurite, _clickhouse, _mysql_cdc) = needs::<(Azurite, ClickHouse, MysqlCdc)>();
    ensure_azure_container(AZ_CONTAINER);
    staged_cdc_cycle(
        "rivet_ch_azp",
        on_azure,
        &[("RIVET_TEST_AZURITE_KEY", AZURITE_KEY)],
        Some("rivet_stand_azurite"),
    );
}

/// A named collection removed on drop, and the GCS prefix it read cleared.
struct GcsPull {
    collection: String,
    bucket: String,
    prefix: String,
}

impl Drop for GcsPull {
    fn drop(&mut self) {
        let _ = std::panic::catch_unwind(|| {
            ch(&format!(
                "DROP NAMED COLLECTION IF EXISTS {}",
                self.collection
            ))
        });
        gcs_delete_prefix(&self.bucket, &self.prefix);
    }
}

/// …and ClickHouse reads parts staged on real GCS itself, through an HMAC-key named collection.
#[test]
#[ignore = "live: requires clickhouse + mysql-cdc + Google creds + RIVET_TEST_GCS_HMAC_ID/SECRET"]
fn a_cdc_stream_staged_on_real_gcs_is_pulled_by_clickhouse() {
    let Some((_, bucket)) = warehouse_or_skip("clickhouse_gcs_pull") else {
        return;
    };
    let (Ok(id), Ok(secret)) = (
        std::env::var("RIVET_TEST_GCS_HMAC_ID"),
        std::env::var("RIVET_TEST_GCS_HMAC_SECRET"),
    ) else {
        skip_needs(
            Need::Credential,
            "clickhouse_gcs_pull: RIVET_TEST_GCS_HMAC_ID / RIVET_TEST_GCS_HMAC_SECRET unset",
        );
        return;
    };
    let (_clickhouse, _mysql_cdc) = needs::<(ClickHouse, MysqlCdc)>();
    let pull = GcsPull {
        collection: unique_name("rivet_gcs_hmac"),
        bucket,
        prefix: format!("rivet-live/{}", unique_name("chload")),
    };
    ch(&format!(
        "CREATE NAMED COLLECTION {} AS url = 'https://storage.googleapis.com/', \
         access_key_id = '{id}', secret_access_key = '{secret}'",
        pull.collection
    ));
    staged_cdc_cycle(
        "rivet_ch_gcsp",
        |rig| rig.dest_gcs_live(&pull.bucket, &pull.prefix),
        &[],
        Some(&pull.collection),
    );
}

/// A second load into a change log with a tz timestamp and a time column must pass the
/// change-log check: the catalog spells those types its own way (quotes, Decimal(18, p)).
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_change_log_with_tz_and_time_columns_takes_a_second_load() {
    let (_clickhouse, _gcs, _pg_cdc) = needs::<(ClickHouse, FakeGcs, PostgresCdc)>();
    ensure_gcs_bucket(BUCKET);
    let tbl = unique_name("rivet_ch_tz");
    let slot = unique_name("rivet_ch_tz_slot");
    let _slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(postgres_cdc_url(), postgres::NoTls).expect("pg");
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v BIGINT, at TIMESTAMPTZ, t TIME); \
         INSERT INTO {tbl} VALUES (1, 1, '2026-01-01 10:00:00+00', '10:00:00.5')"
    ))
    .expect("seed");
    let _tbl = PgTable::adopt_on(postgres_cdc_url(), tbl.clone());
    let db = Db::new("rivet_chtest");
    let rig = into_clickhouse(Rig::pg_cdc(&tbl, &slot), &db);
    rig.run_ok();
    load(&rig);
    c.batch_execute(&format!("UPDATE {tbl} SET v = 2 WHERE id = 1"))
        .expect("change");
    rig.run_ok();
    load(&rig);
    assert_eq!(
        clickhouse_rows_tsv(&format!(
            "SELECT id, v, toString(t) FROM {}.{tbl} ORDER BY id FORMAT TSV",
            db.0
        )),
        "1\t2\t36000.5",
        "the second load landed and the time kept its fraction"
    );
}

/// A prefix ClickHouse's table functions cannot address as written (a space, non-ASCII)
/// still loads under `named_collection`: rivet sends those parts itself.
#[test]
#[ignore = "live: requires clickhouse (named collections) + minio + mysql-cdc"]
fn a_part_clickhouse_cannot_address_is_sent_by_rivet_instead() {
    let (minio, _clickhouse, _mysql_cdc) = needs::<(Minio, ClickHouse, MysqlCdc)>();
    ensure_minio_bucket(S3_BUCKET);
    let odd = |rig: Rig| {
        rig.dest_s3(
            S3_BUCKET,
            &format!("{} Order Détails", unique_name("chload")),
            &minio.url(),
        )
    };
    staged_cdc_cycle("rivet_ch_odd", odd, &MINIO_ENV, Some("rivet_stand_minio"));
}

/// A load that dies right after turning the full-load table into the change log leaves the
/// log and no table; the next load must append to that log and build the view, not land a
/// second table beside it (which made every later delta refuse). The shape the bughunt hit:
/// a full export switched to incremental, its first run adopting the table.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_load_that_dies_after_adopting_the_table_resumes_into_the_log() {
    let (clickhouse, gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    let clickhouse_url = clickhouse.url();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _t, mut c) = pg_batch_seeded("rivet_ch_adopt", 5);
    let db = Db::new("rivet_chtest");
    let dir = tempfile::tempdir().expect("config dir");
    let prefix = unique_name("chload");
    let config = |rig: Rig| {
        rig.dest_gcs(BUCKET, &prefix, &gcs.url())
            .top_line(&format!(
                "load: {{ target: clickhouse, url: \"{clickhouse_url}\", database: {}, \
                 user: {CLICKHOUSE_USER}, password_env: {PASSWORD_ENV}, pk: [id] }}",
                db.0
            ))
            .config_in(dir.path())
    };
    let cli = |args: &[&str], hook: Option<&str>| {
        let mut envs = vec![(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())];
        if let Some(h) = hook {
            envs.push(("RIVET_TEST_PANIC_AT", h));
        }
        run_rivet_env(args, &envs)
    };
    let ok = |args: &[&str]| {
        let out = cli(args, None);
        assert!(
            out.status.success(),
            "{args:?}:\n{}",
            String::from_utf8_lossy(&out.stderr)
        );
    };

    let full = config(Rig::pg_batch(&tbl).mode("full"));
    let cfg = full.to_str().expect("utf-8");
    ok(&["run", "--config", cfg]);
    ok(&["load", "--config", cfg]);

    config(
        Rig::pg_batch(&tbl)
            .mode("incremental")
            .export_line("cursor_column: updated_at"),
    );
    ok(&["run", "--config", cfg]);
    let crashed = cli(&["load", "--config", cfg], Some("load_after_adopt"));
    assert!(
        !crashed.status.success(),
        "the hook must stop the load after the adoption"
    );
    ok(&["load", "--config", cfg]);

    c.batch_execute(&format!(
        "UPDATE {tbl} SET v = 99, updated_at = TIMESTAMP '2026-02-01' WHERE id = 1"
    ))
    .expect("change");
    ok(&["run", "--config", cfg]);
    ok(&["load", "--config", cfg]);
    assert_eq!(
        clickhouse_rows(&format!(
            "SELECT id, v FROM {}.{tbl} ORDER BY id FORMAT TSV",
            db.0
        )),
        pg_rows(&mut c, &tbl)
    );
}

/// A timestamp without a zone keeps its wall-clock value in ClickHouse whatever the
/// reading SESSION's time zone (RED against a column declared in a zone). The server's own
/// zone is not flipped here: the stand's ClickHouse is shared and runs UTC.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_naive_timestamp_reads_back_the_same_wall_clock_in_any_session_zone() {
    let (_clickhouse, _gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let mut c = pg_connect();
    let tbl = unique_name("rivet_ch_naive");
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, ts TIMESTAMP); \
         INSERT INTO {tbl} VALUES (1, TIMESTAMP '2024-01-01 00:00:00'), (2, TIMESTAMP '2024-06-30 23:30:15.5')"
    ))
    .expect("seed");
    let _t = PgTable::adopt(tbl.clone());
    let db = Db::new("rivet_chtest");
    let rig = batch_into_clickhouse(Rig::pg_batch(&tbl).mode("full"), &db);
    rig.run_ok();
    load(&rig);
    let table = format!("{}.{tbl}", db.0);
    for zone in ["UTC", "Asia/Tokyo", "America/Los_Angeles"] {
        let got = clickhouse_rows_tsv(&format!(
            "SELECT toString(ts), toString(toDate(ts)) FROM {table} ORDER BY id \
             SETTINGS session_timezone = '{zone}' FORMAT TSV"
        ));
        assert_eq!(
            got.trim(),
            "2024-01-01 00:00:00.000000\t2024-01-01\n2024-06-30 23:30:15.500000\t2024-06-30",
            "a zone-less value must read back as written in session zone {zone}"
        );
    }
}

/// A timestamp past ClickHouse DateTime64's 2299-12-31 is refused before any row is inserted,
/// never stored as the clamped end of the range (measured on 24.8: 9999-12-31 read back as
/// 2299-12-31 23:00 with no error, whatever `date_time_overflow_behavior` said).
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_timestamp_clickhouse_cannot_hold_is_refused_not_clamped() {
    let (_clickhouse, _gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let mut c = pg_connect();
    let tbl = unique_name("rivet_ch_far");
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, ts TIMESTAMP); \
         INSERT INTO {tbl} VALUES (1, TIMESTAMP '2024-01-01 00:00:00'), \
                                  (2, TIMESTAMP '9999-12-31 00:00:00')"
    ))
    .expect("seed");
    let _t = PgTable::adopt(tbl.clone());
    let db = Db::new("rivet_chtest");
    let rig = batch_into_clickhouse(Rig::pg_batch(&tbl).mode("full"), &db);
    rig.run_ok();
    let out = rig.load_args_env(&[], &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "the load must refuse:\n{err}");
    assert!(
        err.contains("column `ts` holds 9999-12-31 00:00, outside ClickHouse DateTime64's range"),
        "{err}"
    );
    let stored = ch(&format!(
        "SELECT count() FROM system.tables WHERE database = '{}' AND name = '{tbl}' FORMAT TSV",
        db.0
    ));
    let rows = if stored.trim() == "1" {
        ch(&format!("SELECT count() FROM {}.{tbl} FORMAT TSV", db.0))
    } else {
        "0".to_string()
    };
    assert_eq!(
        rows.trim(),
        "0",
        "nothing was inserted, the clamped row least of all"
    );
}

/// A DATE past ClickHouse Date32's range is refused before any row is inserted, 2300-01-01 included.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_date_clickhouse_cannot_hold_is_refused_not_clamped() {
    let (_clickhouse, _gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    for (day, shown) in [
        ("2300-01-01", "2300-01-01"),
        ("9999-12-31", "9999-12-31"),
        ("1899-12-31", "1899-12-31"),
    ] {
        let mut c = pg_connect();
        let tbl = unique_name("rivet_ch_fard");
        c.batch_execute(&format!(
            "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, d DATE); \
             INSERT INTO {tbl} VALUES (1, DATE '2024-01-01'), (2, DATE '{day}')"
        ))
        .expect("seed");
        let _t = PgTable::adopt(tbl.clone());
        let db = Db::new("rivet_chtest");
        let rig = batch_into_clickhouse(Rig::pg_batch(&tbl).mode("full"), &db);
        rig.run_ok();
        let out = rig.load_args_env(&[], &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success(), "{day}: the load must refuse:\n{err}");
        assert!(
            err.contains(&format!(
                "column `d` holds {shown}, outside ClickHouse Date32's range (1900-01-01 to 2299-12-31)"
            )) && err.contains("RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE"),
            "{day}: {err}"
        );
        let stored = ch(&format!(
            "SELECT count() FROM system.tables WHERE database = '{}' AND name = '{tbl}' FORMAT TSV",
            db.0
        ));
        let rows = if stored.trim() == "1" {
            ch(&format!("SELECT count() FROM {}.{tbl} FORMAT TSV", db.0))
        } else {
            "0".to_string()
        };
        assert_eq!(rows.trim(), "0", "{day}: nothing was inserted");
    }
}

const NULL_ARRAY_COLUMNS: [(&str, &str); 7] = [
    ("INT[]", "'{1,2}'"),
    ("TEXT[]", "'{a,b}'"),
    ("DOUBLE PRECISION[]", "'{1.5}'"),
    ("DATE[]", "'{2024-01-01}'"),
    ("TIMESTAMPTZ[]", "'{2024-01-01 00:00:00+00}'"),
    ("BYTEA[]", "ARRAY['\\x0102'::bytea]"),
    (
        "UUID[]",
        "ARRAY['a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid]",
    ),
];

/// Seeds `(id, a <ty>)` with `first` in row 1 and `second` in row 2, and loads it through `query` into ClickHouse.
fn load_array_table(
    ty: &str,
    first: &str,
    second: &str,
    query: Option<&str>,
) -> (std::process::Output, Db, String, PgTable) {
    let mut c = pg_connect();
    let tbl = unique_name("rivet_ch_nullarr");
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, a {ty}); \
         INSERT INTO {tbl} VALUES (1, {first}), (2, {second})"
    ))
    .expect("seed");
    let guard = PgTable::adopt(tbl.clone());
    let db = Db::new("rivet_chtest");
    let mut rig = Rig::pg_batch(&tbl).mode("full");
    if let Some(q) = query {
        rig = rig.query(&q.replace("{tbl}", &tbl));
    }
    let rig = batch_into_clickhouse(rig, &db);
    rig.run_ok();
    let out = rig.load_args_env(&[], &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
    (out, db, tbl, guard)
}

/// A NULL array is refused before any row is inserted, for every element type, never loaded as [].
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_null_array_is_refused_not_loaded_as_an_empty_array() {
    let (_clickhouse, _gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    for (ty, first) in NULL_ARRAY_COLUMNS {
        let (out, db, tbl, _t) = load_array_table(ty, first, "NULL", None);
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success(), "{ty}: the load must refuse:\n{err}");
        assert!(
            err.contains("column `a` holds a NULL list, and a ClickHouse Array cannot be NULL: it would load as [], the same value as an empty list. Nothing was written and no table was created.")
                && err.contains("COALESCE(a, '{}') AS a")
                && err.contains("a::text AS a")
                && err.contains("RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE"),
            "{ty}: {err}"
        );
        assert_eq!(
            out.status.code(),
            Some(5),
            "{ty}: exit follows the refusal class"
        );
        let stored = ch(&format!(
            "SELECT count() FROM system.tables WHERE database = '{}' AND name = '{tbl}' FORMAT TSV",
            db.0
        ));
        assert_eq!(stored.trim(), "0", "{ty}: no table was created");
    }
}

/// The remedies the NULL-array refusal names load: COALESCE keeps [] by choice, a text cast keeps the NULL.
#[test]
#[ignore = "live: requires docker compose stand"]
fn the_remedies_the_null_array_refusal_names_load() {
    let (_clickhouse, _gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let (out, db, tbl, _t) = load_array_table(
        "INT[]",
        "'{1,2}'",
        "NULL",
        Some("SELECT id, COALESCE(a, '{}') AS a FROM {tbl}"),
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let got = clickhouse_rows_tsv(&format!(
        "SELECT id, toString(a) FROM {}.{tbl} ORDER BY id FORMAT TSV",
        db.0
    ));
    assert_eq!(
        got.trim(),
        "1\t[1,2]\n2\t[]",
        "COALESCE loads [] on purpose"
    );
    let (out, db, tbl, _t) = load_array_table(
        "INT[]",
        "'{1,2}'",
        "NULL",
        Some("SELECT id, a::text AS a FROM {tbl}"),
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let got = clickhouse_rows_tsv(&format!(
        "SELECT id, ifNull(a, '<NULL>') FROM {}.{tbl} ORDER BY id FORMAT TSV",
        db.0
    ));
    assert_eq!(
        got.trim(),
        "1\t{1,2}\n2\t<NULL>",
        "a text cast keeps the NULL"
    );
}

/// What the NULL-array refusal does not reach: an empty array, a NULL element and a column without NULL lists load as they did.
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_empty_array_a_null_element_and_a_table_without_null_arrays_still_load() {
    let (_clickhouse, _gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let (out, db, tbl, _t) = load_array_table("INT[]", "'{}'", "'{1,NULL,3}'", None);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let got = clickhouse_rows_tsv(&format!(
        "SELECT id, toString(a) FROM {}.{tbl} ORDER BY id FORMAT TSV",
        db.0
    ));
    assert_eq!(got.trim(), "1\t[]\n2\t[1,NULL,3]");
    let (out, db, tbl, _t) = load_array_table("TEXT[]", "'{a}'", "'{b,c}'", None);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let got = clickhouse_rows_tsv(&format!(
        "SELECT id, toString(a) FROM {}.{tbl} ORDER BY id FORMAT TSV",
        db.0
    ));
    assert_eq!(got.trim(), "1\t[\\'a\\']\n2\t[\\'b\\',\\'c\\']");
}

/// The remedy the date refusal names, a String column, delivers 2300-01-01 as the source holds it.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_date_cast_to_text_in_the_query_keeps_the_value_clickhouse_cannot_hold() {
    let (_clickhouse, _gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let mut c = pg_connect();
    let tbl = unique_name("rivet_ch_strd");
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, d DATE); \
         INSERT INTO {tbl} VALUES (1, DATE '2024-01-01'), (2, DATE '2300-01-01')"
    ))
    .expect("seed");
    let _t = PgTable::adopt(tbl.clone());
    let db = Db::new("rivet_chtest");
    let rig = batch_into_clickhouse(
        Rig::pg_batch(&tbl)
            .mode("full")
            .query(&format!("SELECT id, d::text AS d FROM {tbl}")),
        &db,
    );
    rig.run_ok();
    let out = rig.load_args_env(&[], &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let got = clickhouse_rows_tsv(&format!(
        "SELECT toString(d) FROM {}.{tbl} ORDER BY id FORMAT TSV",
        db.0
    ));
    assert_eq!(got.trim(), "2024-01-01\n2300-01-01");
}

/// A column added between the first full pass and the first delta: the adoption refuses,
/// and the remedy its message names must keep the baseline rows in the view.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_added_before_the_first_delta_is_refused_and_its_remedy_keeps_the_baseline() {
    let (_clickhouse, _gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _t, mut c) = pg_batch_seeded("rivet_ch_addcol", 5);
    let db = Db::new("rivet_chtest");
    let rig = batch_into_clickhouse(
        Rig::pg_batch(&tbl)
            .mode("incremental")
            .export_line("cursor_column: updated_at"),
        &db,
    );
    let table = format!("{}.{tbl}", db.0);
    rig.run_ok();
    load(&rig);
    c.batch_execute(&format!(
        "ALTER TABLE {tbl} ADD COLUMN c INT; \
         UPDATE {tbl} SET v = 99, c = 7, updated_at = TIMESTAMP '2026-02-01' WHERE id = 1"
    ))
    .expect("changes");
    rig.run_ok();
    let refused = rig.load_args_env(&[], &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&refused.stdout),
        String::from_utf8_lossy(&refused.stderr)
    );
    assert!(!refused.status.success(), "the adoption refuses:\n{said}");
    assert!(
        said.contains("add the export's new column(s) to the table (ALTER TABLE … ADD COLUMN")
            && said.contains("Do not rename the table aside"),
        "the refusal names the lossless remedy and warns off the rename:\n{said}"
    );
    ch(&format!("ALTER TABLE {table} ADD COLUMN c Nullable(Int32)"));
    load(&rig);
    assert_eq!(
        clickhouse_rows(&format!("SELECT id, v FROM {table} ORDER BY id FORMAT TSV")),
        pg_rows(&mut c, &tbl),
        "the baseline rows survive the remedy"
    );
}

/// An incremental first pass followed by an idle run: the load lands the table and
/// exits 0 — an empty delta is "up to date", not a failure.
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_idle_incremental_run_after_the_first_pass_loads_cleanly() {
    let (_clickhouse, _gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _t, mut c) = pg_batch_seeded("rivet_ch_idle", 5);
    let db = Db::new("rivet_chtest");
    let rig = batch_into_clickhouse(
        Rig::pg_batch(&tbl)
            .mode("incremental")
            .export_line("cursor_column: updated_at"),
        &db,
    );
    let loaded = || {
        clickhouse_rows(&format!(
            "SELECT id, v FROM {}.{tbl} ORDER BY id FORMAT TSV",
            db.0
        ))
    };
    rig.run_ok();
    rig.run_ok();
    load(&rig);
    assert_eq!(loaded(), pg_rows(&mut c, &tbl));
    c.batch_execute(&format!(
        "UPDATE {tbl} SET v = 99, updated_at = TIMESTAMP '2026-02-01' WHERE id = 1"
    ))
    .expect("change");
    rig.run_ok();
    load(&rig);
    assert_eq!(loaded(), pg_rows(&mut c, &tbl), "a later delta still lands");
}

/// The `load:` line for ClickHouse database `db` at `url`, plus `extra` keys (`, k: v`).
pub(crate) fn load_line(url: &str, db: &Db, extra: &str) -> String {
    format!(
        "load: {{ target: clickhouse, url: \"{url}\", database: {}, user: {CLICKHOUSE_USER}, \
         password_env: {PASSWORD_ENV}, pk: [id]{extra} }}",
        db.0
    )
}

/// A 9999-12-31 timestamp staged on S3 and PULLED by ClickHouse through the named
/// collection is refused before any row lands, as a pushed one is: the pull reads the
/// part's footer from the store first (until 2026-09-29 it was stored clamped to 2299).
#[test]
#[ignore = "live: requires clickhouse (named collections) + minio + postgres"]
fn a_timestamp_clickhouse_cannot_hold_is_refused_when_pulled_too() {
    let (clickhouse, _minio, _pg) = needs::<(ClickHouse, Minio, Postgres)>();
    ensure_minio_bucket(S3_BUCKET);
    let mut c = pg_connect();
    let tbl = unique_name("rivet_ch_farpull");
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, ts TIMESTAMP); \
         INSERT INTO {tbl} VALUES (1, TIMESTAMP '2024-01-01 00:00:00'), \
                                  (2, TIMESTAMP '9999-12-31 00:00:00')"
    ))
    .expect("seed");
    let _t = PgTable::adopt(tbl.clone());
    let db = Db::new("rivet_chtest");
    let rig = on_s3(Rig::pg_batch(&tbl).mode("full")).top_line(&load_line(
        &clickhouse.url(),
        &db,
        ", named_collection: rivet_stand_minio",
    ));
    let run = rig.run_args_env(&[], &MINIO_ENV);
    assert!(
        run.status.success(),
        "run: {}",
        String::from_utf8_lossy(&run.stderr)
    );
    let mut envs = MINIO_ENV.to_vec();
    envs.push((PASSWORD_ENV, CLICKHOUSE_PASSWORD.get()));
    let out = rig.load_args_env(&[], &envs);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "the pulled load must refuse:\n{err}");
    assert!(
        err.contains("column `ts` holds 9999-12-31 00:00, outside ClickHouse DateTime64's range"),
        "{err}"
    );
    let tables = ch(&format!(
        "SELECT count() FROM system.tables WHERE database = '{}' FORMAT TSV",
        db.0
    ));
    assert_eq!(
        tables, "0",
        "the refusal comes before the first statement: no table exists, so no row reached one"
    );
}

/// A TCP proxy in front of ClickHouse that counts INSERT requests and swallows the
/// answer of the first `lose` of them after ClickHouse ran them.
struct LossyProxy {
    port: u16,
    inserts: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    budget: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    /// How many INSERTs to come are cut off in the middle of their body.
    cut: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl LossyProxy {
    fn start(lose: usize) -> Self {
        use std::io::{Read, Write};
        use std::net::{Shutdown, TcpListener, TcpStream};
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind the proxy");
        let port = listener.local_addr().expect("proxy addr").port();
        let inserts = Arc::new(AtomicUsize::new(0));
        let budget = Arc::new(AtomicUsize::new(lose));
        let cut = Arc::new(AtomicUsize::new(0));
        let (counted, lost, cuts) = (inserts.clone(), budget.clone(), cut.clone());
        let upstream_addr = CLICKHOUSE_HTTP_URL
            .get()
            .trim_start_matches("http://")
            .to_string();
        std::thread::spawn(move || {
            for client in listener.incoming().flatten() {
                let upstream = TcpStream::connect(&upstream_addr).expect("reach clickhouse");
                let saw_insert = Arc::new(AtomicBool::new(false));
                let mut c_in = client.try_clone().expect("clone client");
                let mut u_out = upstream.try_clone().expect("clone upstream");
                let (saw, counted, cuts) = (saw_insert.clone(), counted.clone(), cuts.clone());
                std::thread::spawn(move || {
                    let mut buf = vec![0u8; 64 * 1024];
                    while let Ok(n) = c_in.read(&mut buf) {
                        if n == 0 {
                            break;
                        }
                        if buf[..n].windows(6).any(|w| w == b"INSERT") {
                            counted.fetch_add(1, SeqCst);
                            saw.store(true, SeqCst);
                            if cuts
                                .try_update(SeqCst, SeqCst, |n| n.checked_sub(1))
                                .is_ok()
                            {
                                let _ = u_out.shutdown(Shutdown::Both);
                                let _ = c_in.shutdown(Shutdown::Both);
                                break;
                            }
                        }
                        if u_out.write_all(&buf[..n]).is_err() {
                            break;
                        }
                    }
                    let _ = u_out.shutdown(Shutdown::Write);
                });
                let (mut u_in, mut c_out, budget) = (upstream, client, lost.clone());
                std::thread::spawn(move || {
                    let mut buf = vec![0u8; 64 * 1024];
                    while let Ok(n) = u_in.read(&mut buf) {
                        let lost = n > 0
                            && saw_insert.swap(false, SeqCst)
                            && budget
                                .try_update(SeqCst, SeqCst, |b| b.checked_sub(1))
                                .is_ok();
                        if n == 0 || lost || c_out.write_all(&buf[..n]).is_err() {
                            break;
                        }
                    }
                    let _ = c_out.shutdown(Shutdown::Both);
                    let _ = u_in.shutdown(Shutdown::Both);
                });
            }
        });
        LossyProxy {
            port,
            inserts,
            budget,
            cut,
        }
    }

    /// Swallow the answers of the next `n` INSERTs.
    fn lose(&self, n: usize) {
        self.budget.store(n, std::sync::atomic::Ordering::SeqCst);
    }

    /// Cut the next `n` INSERTs off in the middle of their body.
    fn cut(&self, n: usize) {
        self.cut.store(n, std::sync::atomic::Ordering::SeqCst);
    }

    fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    fn inserts(&self) -> usize {
        self.inserts.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// `rig`, whose failed load leaves its `failed` ledger row: the load did write to ClickHouse before it failed.
pub(crate) fn whose_load_fails_after_a_write(rig: Rig) -> Rig {
    rig.a_failed_run_may_leave(
        &[Leftover::LoadAttempt],
        "the load's INSERTs reached ClickHouse before it failed: it did attempt the write",
    )
}

/// An INSERT into a CDC change log whose answer is lost after ClickHouse ran it is sent
/// again, and the load completes: the second copy carries the same key and version, so
/// the view still equals the source row for row.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_lost_insert_answer_is_resent_and_the_cdc_view_still_matches_the_source() {
    let (_clickhouse, gcs, _mysql_cdc) = needs::<(ClickHouse, FakeGcs, MysqlCdc)>();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _guard) = seeded("rivet_ch_lost", 5);
    let db = Db::new("rivet_chtest");
    let proxy = LossyProxy::start(1);
    let rig = Rig::mysql_cdc(&tbl)
        .cdc("initial: snapshot")
        .dest_gcs(BUCKET, &unique_name("chload"), &gcs.url())
        .top_line(&load_line(&proxy.url(), &db, ""));
    rig.run_ok();
    load(&rig);
    assert!(
        proxy.inserts() >= 2,
        "the lost INSERT was sent again ({} INSERTs)",
        proxy.inserts()
    );
    clickhouse_rows_match_source(&format!("{}.{tbl}", db.0), source_rows(&tbl), "");
}

/// When every answer is lost the retries end: the load fails after exactly five attempts
/// at the first part and says so.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_insert_whose_every_answer_is_lost_fails_after_five_attempts() {
    let (_clickhouse, gcs, _mysql_cdc) = needs::<(ClickHouse, FakeGcs, MysqlCdc)>();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _guard) = seeded("rivet_ch_lostall", 3);
    let db = Db::new("rivet_chtest");
    let proxy = LossyProxy::start(usize::MAX);
    let rig = whose_load_fails_after_a_write(Rig::mysql_cdc(&tbl))
        .cdc("initial: snapshot")
        .dest_gcs(BUCKET, &unique_name("chload"), &gcs.url())
        .top_line(&load_line(&proxy.url(), &db, ""));
    rig.run_ok();
    let out = rig.load_args_env(&[], &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "the load must fail:\n{err}");
    assert!(err.contains("failed on attempt 5 of 5"), "{err}");
    assert_eq!(
        proxy.inserts(),
        5,
        "one first try and four retries, no more"
    );
}

/// A full load's INSERT into its swap table is NOT resent when its answer is lost: the
/// swap table is a plain MergeTree, so a second copy would double the rows. The load
/// fails, the old table keeps serving, and the next load replaces it with the source.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_insert_whose_answer_is_lost_is_not_resent() {
    let (_clickhouse, gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _t, mut c) = pg_batch_seeded("rivet_ch_lostfull", 5);
    let db = Db::new("rivet_chtest");
    let proxy = LossyProxy::start(0);
    let rig = whose_load_fails_after_a_write(Rig::pg_batch(&tbl))
        .mode("full")
        .dest_gcs(BUCKET, &unique_name("chload"), &gcs.url())
        .top_line(&load_line(&proxy.url(), &db, ""));
    let table = format!("{}.{tbl}", db.0);
    let loaded = || clickhouse_rows(&format!("SELECT id, v FROM {table} ORDER BY id FORMAT TSV"));
    rig.run_ok();
    load(&rig);
    let before = pg_rows(&mut c, &tbl);
    assert_eq!(loaded(), before);

    c.batch_execute(&format!("UPDATE {tbl} SET v = 99 WHERE id = 1"))
        .expect("change");
    rig.run_ok();
    let sent = proxy.inserts();
    proxy.lose(1);
    let out = rig.load_args_env(&[], &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success(),
        "the load must fail, not resend:\n{err}"
    );
    assert!(err.contains("failed on attempt 1 of 5"), "{err}");
    assert_eq!(
        proxy.inserts() - sent,
        1,
        "the swap-table INSERT went exactly once"
    );
    assert_eq!(loaded(), before, "the old table keeps serving");

    load(&rig);
    assert_eq!(
        loaded(),
        pg_rows(&mut c, &tbl),
        "the next load lands the source"
    );
}

/// A full load's INSERT whose connection breaks in the middle of the file is sent again whole:
/// ClickHouse inserts nothing from half a file, so the table is the source, each row once.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_insert_cut_in_the_middle_of_its_file_is_sent_again() {
    let (_clickhouse, gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _t, mut c) = pg_batch_seeded("rivet_ch_cut", 1_000);
    let db = Db::new("rivet_chtest");
    let proxy = LossyProxy::start(0);
    let long =
        "(SELECT string_agg(md5((id * 1000 + s)::text), '') FROM generate_series(1, 1000) s)";
    let rig = Rig::pg_batch(&tbl)
        .query(&format!("SELECT id, v, {long} AS pad FROM {tbl}"))
        .mode("full")
        .export_line("compression: none")
        .dest_gcs(BUCKET, &unique_name("chload"), &gcs.url())
        .top_line(&load_line(&proxy.url(), &db, ""));
    rig.run_ok();
    proxy.cut(2);
    load(&rig);
    assert_eq!(proxy.inserts(), 3, "two cut off, the third whole");
    let table = format!("{}.{}", db.0, rig.export_name());
    let loaded = clickhouse_rows(&format!("SELECT id, v FROM {table} ORDER BY id FORMAT TSV"));
    assert_eq!(loaded, pg_rows(&mut c, &tbl));
}

/// A full load killed at each of its fault points (swap created, first part inserted,
/// every part inserted, swap exchanged in) leaves either the old table or the new one,
/// never a mix, and the next load serves the source exactly.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_killed_at_each_fault_point_re_runs_to_the_source() {
    let (_clickhouse, _gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _t, mut c) = pg_batch_seeded("rivet_ch_fullcrash", 6);
    let db = Db::new("rivet_chtest");
    let rig = batch_into_clickhouse(
        Rig::pg_batch(&tbl)
            .mode("chunked")
            .export_line("chunk_column: id")
            .export_line("chunk_size: 2"),
        &db,
    );
    let table = format!("{}.{tbl}", db.0);
    let loaded = || clickhouse_rows(&format!("SELECT id, v FROM {table} ORDER BY id FORMAT TSV"));
    rig.run_ok();
    load(&rig);
    let mut served = pg_rows(&mut c, &tbl);
    assert_eq!(loaded(), served);

    for (i, (hook, swapped)) in [
        ("clickhouse_full_after_swap_created", false),
        ("clickhouse_after_part:0", false),
        ("clickhouse_full_before_swap_in", false),
        ("clickhouse_full_after_exchange", true),
    ]
    .into_iter()
    .enumerate()
    {
        c.batch_execute(&format!(
            "UPDATE {tbl} SET v = v + 100 WHERE id = 1; \
             INSERT INTO {tbl} VALUES ({}, 7, TIMESTAMP '2026-01-02')",
            100 + i
        ))
        .expect("change");
        rig.run_ok();
        let crashed = rig.load_args_env(
            &[],
            &[
                (PASSWORD_ENV, CLICKHOUSE_PASSWORD.get()),
                ("RIVET_TEST_PANIC_AT", hook),
            ],
        );
        let err = String::from_utf8_lossy(&crashed.stderr);
        assert!(
            !crashed.status.success() && err.contains("injected crash"),
            "{hook} must stop the load:\n{err}"
        );
        let source = pg_rows(&mut c, &tbl);
        let expected = if swapped { &source } else { &served };
        assert_eq!(
            &loaded(),
            expected,
            "{hook}: the old table or the new one, never a mix"
        );
        load(&rig);
        assert_eq!(loaded(), source, "{hook}: the re-run serves the source");
        served = source;
    }
}

/// `system.tables.partition_key` of `db.name`, as ClickHouse spells it.
fn partition_key(db: &Db, name: &str) -> String {
    ch(&format!(
        "SELECT partition_key FROM system.tables WHERE database = '{}' AND name = '{name}' \
         FORMAT TSVRaw",
        db.0
    ))
}

/// A partitioned whole-table load: the table carries the declared key, each row sits in the
/// month PostgreSQL itself names for it (a 1950 row included), and the data equals the source.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_into_clickhouse_is_partitioned_by_month_as_declared() {
    let (clickhouse, gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let mut c = pg_connect();
    let tbl = unique_name("rivet_ch_part_full");
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v BIGINT, created_at TIMESTAMP); \
         INSERT INTO {tbl} VALUES (1, 1, '1950-06-15 13:45:00'), (2, 2, '2026-01-05 00:00:00'), \
           (3, 3, '2026-01-31 23:59:59'), (4, 4, '2026-03-01 00:00:00'), (5, 5, NULL)"
    ))
    .expect("seed");
    let _t = PgTable::adopt(tbl.clone());
    let db = Db::new("rivet_chtest");
    let rig = Rig::pg_batch(&tbl)
        .mode("full")
        .dest_gcs(BUCKET, &unique_name("chload"), &gcs.url())
        .top_line(&load_line(
            &clickhouse.url(),
            &db,
            ", partition: { column: created_at, granularity: month }",
        ));
    rig.run_ok();
    load(&rig);

    let table = format!("{}.{tbl}", db.0);
    assert_eq!(partition_key(&db, &tbl), "toYYYYMM(created_at)");
    let months: Vec<String> = c
        .query(
            &format!(
                "SELECT DISTINCT to_char(created_at, 'YYYYMM') FROM {tbl} \
                 WHERE created_at IS NOT NULL ORDER BY 1"
            ),
            &[],
        )
        .expect("source months")
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(
        ch(&format!(
            "SELECT DISTINCT _partition_id FROM {table} WHERE created_at IS NOT NULL \
             ORDER BY 1 FORMAT TSV"
        )),
        months.join("\n"),
        "each row sits in the month the source names, 1950 included"
    );
    assert_eq!(
        clickhouse_rows(&format!("SELECT id, v FROM {table} ORDER BY id FORMAT TSV")),
        pg_rows(&mut c, &tbl)
    );
}

/// A CDC log partitioned by a column that moves: the key whose `event_at` changes month
/// keeps one version per partition in storage, and the view still returns exactly the
/// source's latest row per key — also under a session that turns the cross-partition
/// `FINAL` off, since the view pins it.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_log_partitioned_by_a_moving_column_serves_one_latest_row_per_key() {
    let (clickhouse, gcs, _mysql_cdc) = needs::<(ClickHouse, FakeGcs, MysqlCdc)>();
    ensure_gcs_bucket(BUCKET);
    let mut c = conn();
    let tbl = unique_name("rivet_ch_part_cdc");
    c.query_drop(format!(
        "DROP TABLE IF EXISTS {tbl}; \
         CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT, event_at DATETIME NOT NULL); \
         INSERT INTO {tbl} VALUES (1, 1, '2026-01-10 00:00:00'), (2, 2, '2026-01-11 00:00:00'), \
           (3, 3, '2026-02-01 00:00:00'), (4, 4, '1950-01-01 00:00:00'), \
           (5, 5, '2026-02-02 00:00:00')"
    ))
    .expect("seed");
    let _guard = Table(tbl.clone());
    let db = Db::new("rivet_chtest");
    let rig = Rig::mysql_cdc(&tbl)
        .cdc("initial: snapshot")
        .dest_gcs(BUCKET, &unique_name("chload"), &gcs.url())
        .top_line(&load_line(
            &clickhouse.url(),
            &db,
            ", partition: { column: event_at, granularity: month }",
        ));
    let view = format!("{}.{tbl}", db.0);
    rig.run_ok();
    load(&rig);
    clickhouse_rows_match_source(&view, source_rows(&tbl), "");

    c.query_drop(format!(
        "UPDATE {tbl} SET v = 99, event_at = '2026-03-10 00:00:00' WHERE id = 1; \
         UPDATE {tbl} SET v = 30 WHERE id = 3; \
         UPDATE {tbl} SET v = 31, event_at = '2026-04-01 00:00:00' WHERE id = 3; \
         DELETE FROM {tbl} WHERE id = 2"
    ))
    .expect("changes");
    rig.run_ok();
    let out = rig.load_args_env(&[], &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "load: {err}");
    assert!(
        err.contains("partitioned by `event_at`, which is not a creation stamp"),
        "the load warns that the column can move:\n{err}"
    );

    assert_eq!(
        partition_key(&db, &format!("{tbl}__changes")),
        "toYYYYMM(event_at)"
    );
    ch(&format!("OPTIMIZE TABLE {view}__changes FINAL"));
    assert_eq!(
        ch(&format!(
            "SELECT groupArray(_partition_id) FROM (SELECT _partition_id FROM {view}__changes \
             WHERE id = 1 ORDER BY 1) FORMAT TSV"
        )),
        "['202601','202603']",
        "merges never cross partitions: the moved key keeps a version in each"
    );
    clickhouse_rows_match_source(&view, source_rows(&tbl), "2");
    assert_eq!(
        clickhouse_rows(&format!(
            "SELECT id, v FROM {view} WHERE NOT __is_deleted ORDER BY id \
             SETTINGS do_not_merge_across_partitions_select_final = 1 FORMAT TSV"
        )),
        source_rows(&tbl),
        "the view pins the cross-partition FINAL against the session"
    );
}

/// A change log created with one partition refuses a load declaring another, naming both,
/// and the view keeps serving what it served. One config on one state DB, its `partition:`
/// edited between two loads; the row inserted in between is what the second load carries,
/// since a load with nothing new is up to date before it compares a partition.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_partition_is_refused_before_it_touches_the_change_log() {
    let (clickhouse, gcs, _mysql_cdc) = needs::<(ClickHouse, FakeGcs, MysqlCdc)>();
    ensure_gcs_bucket(BUCKET);
    let mut c = conn();
    let tbl = unique_name("rivet_ch_part_moved");
    c.query_drop(format!(
        "DROP TABLE IF EXISTS {tbl}; \
         CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v INT, created_at DATETIME NOT NULL); \
         INSERT INTO {tbl} VALUES (1, 1, '2026-01-10 00:00:00'), (2, 2, '2026-02-10 00:00:00')"
    ))
    .expect("seed");
    let _guard = Table(tbl.clone());
    let db = Db::new("rivet_chtest");
    let by = |granularity: &str| {
        load_line(
            &clickhouse.url(),
            &db,
            &format!(", partition: {{ column: created_at, granularity: {granularity} }}"),
        )
    };
    let mut rig = Rig::mysql_cdc(&tbl)
        .cdc("initial: snapshot")
        .dest_gcs(BUCKET, &unique_name("chload"), &gcs.url())
        .top_line(&by("month"));
    rig.run_ok();
    load(&rig);
    let view = format!("{}.{tbl}", db.0);
    let before = source_rows(&tbl);
    clickhouse_rows_match_source(&view, before.clone(), "");

    c.query_drop(format!(
        "INSERT INTO {tbl} VALUES (3, 3, '2026-03-10 00:00:00')"
    ))
    .expect("change");
    rig.replace_top_line("load:", &by("year"));
    rig.run_ok();
    let out = rig.load_args_env(&[], &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success()
            && err.contains(
                "is partitioned by toYYYYMM(created_at), but the load declares toYear(`created_at`)"
            ),
        "a re-partitioned load must refuse, naming both keys:\n{err}"
    );
    assert_eq!(
        ch(&format!("SELECT count() FROM {view}__changes")),
        "2",
        "nothing was written"
    );
    clickhouse_rows_match_source(&view, before, "");
}

/// A partitioned incremental export: the first pass lands a partitioned table, the first
/// delta adopts it as the log (same key, so no refusal), and the view serves the source.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_partitioned_incremental_export_into_clickhouse_serves_the_latest_rows() {
    let (clickhouse, gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _t, mut c) = pg_batch_seeded("rivet_ch_part_inc", 5);
    let db = Db::new("rivet_chtest");
    let rig = Rig::pg_batch(&tbl)
        .mode("incremental")
        .export_line("cursor_column: updated_at")
        .dest_gcs(BUCKET, &unique_name("chload"), &gcs.url())
        .top_line(&load_line(
            &clickhouse.url(),
            &db,
            ", partition: { column: updated_at, granularity: month }",
        ));
    let view = format!("{}.{tbl}", db.0);

    rig.run_ok();
    load(&rig);
    assert_eq!(partition_key(&db, &tbl), "toYYYYMM(updated_at)");
    c.batch_execute(&format!(
        "UPDATE {tbl} SET v = 99, updated_at = TIMESTAMP '2026-02-01' WHERE id = 1; \
         INSERT INTO {tbl} VALUES (6, 6, TIMESTAMP '2026-03-01')"
    ))
    .expect("changes");
    rig.run_ok();
    load(&rig);

    assert_eq!(
        partition_key(&db, &format!("{tbl}__changes")),
        "toYYYYMM(updated_at)",
        "the log keeps the partition of the table it grew from"
    );
    assert_eq!(
        ch(&format!(
            "SELECT DISTINCT _partition_id FROM {view}__changes ORDER BY 1 FORMAT TSV"
        )),
        "202601\n202602\n202603"
    );
    assert_eq!(
        clickhouse_rows(&format!("SELECT id, v FROM {view} ORDER BY id FORMAT TSV")),
        pg_rows(&mut c, &tbl)
    );
}

/// `load.tables.<name>` of a stream of two tables partitions the one it names and not the other.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_streams_load_block_for_one_table_is_that_tables_alone() {
    let (clickhouse, _minio, _pg) = needs::<(ClickHouse, Minio, PostgresCdc)>();
    ensure_minio_bucket(S3_BUCKET);
    let db = Db::new("rivet_chtest");
    let slot = unique_name("cfg_tables");
    let _slot = Slot::new(slot.clone());
    let (one, other) = (unique_name("cfg_one"), unique_name("cfg_other"));
    let _tables = [&one, &other].map(|t| pg_same_table_on(postgres_cdc_url(), t, 3));
    let own = "partition: { column: server_time, granularity: month }";
    let rig = Rig::pg_cdc(&one, &slot).tables(&[&one, &other]);
    let rig = rig.cdc("initial: snapshot");
    let rig = rig.export_line(&format!("load: {{ tables: {{ {one}: {{ {own} }} }} }}"));
    let rig = on_s3(rig).top_line(&load_line(&clickhouse.url(), &db, ""));
    let run = rig.run_with_envs(&MINIO_ENV);
    assert!(
        run.status.success(),
        "{}",
        String::from_utf8_lossy(&run.stderr)
    );
    rig.load_ok(
        &[],
        &[
            MINIO_ENV[0],
            MINIO_ENV[1],
            (PASSWORD_ENV, CLICKHOUSE_PASSWORD.get()),
        ],
    );
    let query = |t: &str| format!("SELECT id, id FROM {}.{t} ORDER BY id FORMAT TSV", db.0);
    for t in [&one, &other] {
        let rows = clickhouse_rows(&query(t));
        assert_eq!(rows, [(1, 1), (2, 2), (3, 3)], "{t}");
    }
    let partition = |t: &str| partition_key(&db, &format!("{t}__changes"));
    assert_eq!(partition(&one), "toYYYYMM(server_time)");
    assert_eq!(partition(&other), "");
}

// ─── cleanup_source + gc_orphans on every staging store, and the sibling they spare ───

/// A staging object store on the stand.
#[derive(Clone, Copy)]
enum Store {
    Gcs,
    S3,
    Azure,
}

impl Store {
    /// The bucket or container exists.
    fn ready(self) {
        match self {
            Store::Gcs => ensure_gcs_bucket(BUCKET),
            Store::S3 => ensure_minio_bucket(S3_BUCKET),
            Store::Azure => ensure_azure_container(AZ_CONTAINER),
        }
    }

    /// `rig` staged on this store under `prefix`.
    fn dest(self, rig: Rig, prefix: &str) -> Rig {
        match self {
            Store::Gcs => rig.dest_gcs(BUCKET, prefix, FAKE_GCS_ENDPOINT),
            Store::S3 => rig.dest_s3(S3_BUCKET, prefix, MINIO_ENDPOINT),
            Store::Azure => rig.dest_azure(AZ_CONTAINER, prefix),
        }
    }

    /// The credentials a run or load needs for this store.
    fn env(self) -> Vec<(&'static str, &'static str)> {
        match self {
            Store::Gcs => Vec::new(),
            Store::S3 => MINIO_ENV.to_vec(),
            Store::Azure => vec![("RIVET_TEST_AZURITE_KEY", AZURITE_KEY)],
        }
    }

    /// Write a stray object at `key`, as a crashed extract leaves one.
    fn put(self, key: &str) {
        match self {
            Store::Gcs => fake_gcs_put(BUCKET, key, b"orphan"),
            Store::S3 => minio_put(S3_BUCKET, key, b"orphan"),
            Store::Azure => azure_put(AZ_CONTAINER, key, b"orphan"),
        }
    }

    /// Object names under `prefix`, sorted, read through the store's own API.
    fn names(self, prefix: &str) -> Vec<String> {
        let mut n = match self {
            Store::Gcs => fake_gcs_names(BUCKET, prefix),
            Store::S3 => minio_object_names(S3_BUCKET, prefix),
            Store::Azure => azure_blob_names(AZ_CONTAINER, prefix),
        };
        n.sort();
        n
    }
}

/// A load with `cleanup_source` and `gc_orphans` empties its own prefix of Parquet and
/// leaves `<prefix>_archive/` alone. The prefix is written WITHOUT a trailing slash, as an
/// operator writes it, so a store's string-prefix listing of `<prefix>` also reaches the
/// sibling unless the listing is cut at the directory boundary. The sibling holds a stray
/// part and no manifest: a sibling RUN would make the load refuse two exports under one
/// prefix (`ensure_single_export`), a second guard that hides the boundary.
fn a_cleaned_prefix_spares_its_sibling(store: Store) {
    store.ready();
    let (tbl, _t, mut c) = pg_batch_seeded("rivet_ch_sib", 5);
    let db = Db::new("rivet_chtest");
    let base = unique_name("chsib");
    let env = store.env();
    let mut all = env.clone();
    all.push((PASSWORD_ENV, CLICKHOUSE_PASSWORD.get()));

    let owner = store
        .dest(Rig::pg_batch(&tbl).mode("full"), &base)
        .dest_prefix_unslashed()
        .top_line(&load_line(
            CLICKHOUSE_HTTP_URL.get(),
            &db,
            ", cleanup_source: true, gc_orphans: true",
        ));
    let run = owner.run_args_env(&[], &env);
    assert!(
        run.status.success(),
        "run: {}",
        String::from_utf8_lossy(&run.stderr)
    );
    let mine = format!("{base}/{tbl}/");
    let theirs = format!("{base}/{tbl}_archive/");
    store.put(&format!("{mine}orphan.parquet"));
    store.put(&format!("{theirs}part-000000.parquet"));
    let sibling_before = store.names(&theirs);
    assert_eq!(
        sibling_before,
        vec![format!("{theirs}part-000000.parquet")],
        "fixture: the sibling holds one stray part"
    );
    assert!(
        store
            .names(&mine)
            .iter()
            .filter(|n| n.ends_with(".parquet"))
            .count()
            >= 2,
        "fixture: the loaded prefix holds its run's part and a stray one"
    );

    owner.load_ok(&[], &all);
    assert_eq!(
        clickhouse_rows(&format!(
            "SELECT id, v FROM {}.{tbl} ORDER BY id FORMAT TSV",
            db.0
        )),
        pg_rows(&mut c, &tbl),
        "the load delivered the source"
    );
    let left: Vec<String> = store
        .names(&mine)
        .into_iter()
        .filter(|n| n.ends_with(".parquet"))
        .collect();
    assert!(
        left.is_empty(),
        "cleanup_source removed the loaded part and gc_orphans the stray one: {left:?}"
    );
    assert_eq!(
        store.names(&theirs),
        sibling_before,
        "a sibling prefix that extends the loaded one is not this load's to clean"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cleanup_and_gc_on_gcs_spare_a_sibling_prefix() {
    let (_clickhouse, _gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    a_cleaned_prefix_spares_its_sibling(Store::Gcs);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn cleanup_and_gc_on_s3_spare_a_sibling_prefix() {
    let (_clickhouse, _minio, _pg) = needs::<(ClickHouse, Minio, Postgres)>();
    a_cleaned_prefix_spares_its_sibling(Store::S3);
}

#[test]
#[ignore = "live: requires clickhouse + azurite + postgres, and the az CLI on PATH"]
fn cleanup_and_gc_on_azure_spare_a_sibling_prefix() {
    let (_clickhouse, _azurite, _pg) = needs::<(ClickHouse, Azurite, Postgres)>();
    a_cleaned_prefix_spares_its_sibling(Store::Azure);
}

/// A `keyset_incremental` export delivers only the keys past its anchor, so its load
/// must accumulate: each run's delta joins the earlier rows, and a run with no new key
/// leaves the table as it was rather than replacing it with nothing.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_incremental_export_into_clickhouse_accumulates_every_run() {
    let (_clickhouse, _gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _t, mut c) = pg_batch_seeded("rivet_ch_ksinc", 100);
    let db = Db::new("rivet_chtest");
    let rig = batch_into_clickhouse(
        Rig::pg_batch(&tbl).restage(
            "chunked",
            &[
                "chunk_by_key: id",
                "chunk_size: 30",
                "keyset_incremental: true",
            ],
        ),
        &db,
    );
    let loaded = || {
        clickhouse_rows(&format!(
            "SELECT id, v FROM {}.{tbl} ORDER BY id FORMAT TSV",
            db.0
        ))
    };

    rig.run_ok();
    load(&rig);
    assert_eq!(loaded().len(), 100, "the first run loads the whole table");
    assert_eq!(loaded(), pg_rows(&mut c, &tbl));

    c.batch_execute(&format!(
        "INSERT INTO {tbl} SELECT g, g, TIMESTAMP '2026-01-02' FROM generate_series(101, 120) g"
    ))
    .expect("insert new keys");
    rig.run_ok();
    load(&rig);
    assert_eq!(loaded().len(), 120, "the delta joins the earlier rows");
    assert_eq!(loaded(), pg_rows(&mut c, &tbl));

    rig.run_ok();
    load(&rig);
    assert_eq!(
        loaded(),
        pg_rows(&mut c, &tbl),
        "a run with no new key changes nothing"
    );
}

/// A `keyset_incremental` export from `engine` into ClickHouse: the first run loads the
/// table, a delta joins it, and a run with no new key leaves it as it was (#399).
fn a_keyset_incremental_export_accumulates_in_clickhouse(engine: SqlEngine) {
    engine.alive();
    ensure_gcs_bucket(BUCKET);
    let (id, v, int) = (engine.col("id"), engine.col("v"), engine.int64());
    let (tbl, _guard) = engine.create(
        "rivet_ch_ksinc",
        &format!("{id} {int} PRIMARY KEY, {v} {int}"),
    );
    let insert = |ids: std::ops::RangeInclusive<i64>| {
        let rows: Vec<String> = ids.map(|g| format!("({g}, {g})")).collect();
        engine.exec(&format!("INSERT INTO {tbl} VALUES {}", rows.join(", ")));
    };
    insert(1..=100);
    let db = Db::new("rivet_chtest");
    let rig = batch_into_clickhouse(
        engine.rig(&tbl).restage(
            "chunked",
            &[
                "chunk_by_key: id",
                "chunk_size: 30",
                "keyset_incremental: true",
            ],
        ),
        &db,
    );
    let loaded = || {
        clickhouse_rows(&format!(
            "SELECT id, v FROM {}.`{tbl}` ORDER BY id FORMAT TSV",
            db.0
        ))
    };

    rig.run_ok();
    load(&rig);
    assert_eq!(
        loaded().len(),
        100,
        "{engine:?}: the first run loads the whole table"
    );
    assert_eq!(loaded(), engine.id_v_pairs(&tbl));

    insert(101..=120);
    rig.run_ok();
    load(&rig);
    assert_eq!(
        loaded().len(),
        120,
        "{engine:?}: the delta joins the earlier rows"
    );
    assert_eq!(loaded(), engine.id_v_pairs(&tbl));

    rig.run_ok();
    load(&rig);
    assert_eq!(
        loaded(),
        engine.id_v_pairs(&tbl),
        "{engine:?}: a run with no new key changes nothing"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_incremental_export_from_mysql_accumulates_in_clickhouse() {
    let (_clickhouse, _gcs, _mysql) = needs::<(ClickHouse, FakeGcs, Mysql)>();
    a_keyset_incremental_export_accumulates_in_clickhouse(SqlEngine::Mysql);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_incremental_export_from_sql_server_accumulates_in_clickhouse() {
    let (_clickhouse, _gcs, _mssql) = needs::<(ClickHouse, FakeGcs, Mssql)>();
    a_keyset_incremental_export_accumulates_in_clickhouse(SqlEngine::Mssql);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_incremental_export_from_oracle_accumulates_in_clickhouse() {
    let (_clickhouse, _gcs, _oracle) = needs::<(ClickHouse, FakeGcs, Oracle)>();
    a_keyset_incremental_export_accumulates_in_clickhouse(SqlEngine::Oracle);
}

/// A Mongo `source.mongo.resume` export into ClickHouse database `db`, keyed by `pk: auto`.
fn mongo_resume_into_clickhouse(mdb: &str, db: &Db) -> Rig {
    Rig::mongo_batch("t")
        .source_url(&MongoTest::url(MONGO_PORT, mdb))
        .mongo("page_size: 500, resume: true")
        .dest_gcs(BUCKET, &unique_name("chload"), FAKE_GCS_ENDPOINT)
        .top_line(&load_line(CLICKHOUSE_HTTP_URL.get(), db, "").replace("pk: [id]", "pk: auto"))
}

const MONGO_PORT: u16 = 27017;

/// A Mongo `resume` export's ClickHouse load appends each run's new documents, never replaces the table.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_mongo_resume_export_into_clickhouse_accumulates_every_run() {
    let (_clickhouse, _gcs, _mongo) = needs::<(ClickHouse, FakeGcs, Mongo)>();
    ensure_gcs_bucket(BUCKET);
    let mdb = unique_name("chmresume");
    let m = MongoTest::connect(MONGO_PORT, &mdb);
    println!("mongo-server: {}", m.server_version());
    m.seed_objectid("t", 2000);
    let db = Db::new("rivet_chtest");
    let rig = mongo_resume_into_clickhouse(&mdb, &db);
    let clickhouse_ids = |db: &Db| -> Vec<String> {
        clickhouse_rows_tsv(&format!(
            "SELECT _id FROM {}.t ORDER BY _id FORMAT TSV",
            db.0
        ))
        .lines()
        .map(str::to_string)
        .collect()
    };

    rig.run_ok();
    load(&rig);
    assert_eq!(
        clickhouse_ids(&db),
        m.ids("t"),
        "the first run loads the whole collection"
    );

    m.append_objectid("t", 500);
    rig.run_ok();
    load(&rig);
    assert_eq!(
        clickhouse_ids(&db).len(),
        2500,
        "the resumed run's 500 new documents join the first 2000, not replace them"
    );
    assert_eq!(clickhouse_ids(&db), m.ids("t"));
}

/// A range refusal writes nothing and claims nothing: a foreign table created under the target's name afterwards is still refused by the next load, untouched.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_range_refusal_claims_nothing_so_a_table_made_after_it_stays_foreign() {
    let (_clickhouse, _gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let mut c = pg_connect();
    let tbl = unique_name("rivet_ch_claim");
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, ts TIMESTAMP); \
         INSERT INTO {tbl} VALUES (1, TIMESTAMP '2024-01-01 00:00:00'), \
                                  (2, TIMESTAMP '9999-12-31 00:00:00')"
    ))
    .expect("seed");
    let _t = PgTable::adopt(tbl.clone());
    let db = Db::new("rivet_chclaim");
    let rig = batch_into_clickhouse(Rig::pg_batch(&tbl).mode("full"), &db);
    rig.run_ok();
    let out = rig.load_args_env(&[], &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success() && err.contains("outside ClickHouse DateTime64's range"),
        "the first load must refuse the range:\n{err}"
    );
    let left = ch(&format!(
        "SELECT name FROM system.tables WHERE database = '{}' FORMAT TSV",
        db.0
    ));
    assert_eq!(
        left.trim(),
        "",
        "a refusal before the first statement leaves no table, the swap table included"
    );

    clickhouse_create_table(
        &format!("{}.{tbl}", db.0),
        "(id Int64, note String) ENGINE = MergeTree ORDER BY id",
    );
    ch(&format!(
        "INSERT INTO {}.{tbl} VALUES (99, 'foreign')",
        db.0
    ));
    c.batch_execute(&format!(
        "UPDATE {tbl} SET ts = TIMESTAMP '2024-02-02 00:00:00' WHERE id = 2"
    ))
    .expect("correct the source");
    rig.run_ok();
    let out = rig.load_args_env(&[], &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success() && err.contains("no record of a successful rivet load"),
        "the second load must refuse a table rivet never loaded:\n{err}"
    );
    assert_eq!(
        ch(&format!(
            "SELECT id, note FROM {}.{tbl} ORDER BY id FORMAT TSV",
            db.0
        ))
        .trim(),
        "99\tforeign",
        "the foreign table keeps its row"
    );
}

/// A batch export and a CDC export of one table under one export name, the CDC prefix nested
/// inside the batch one (the layout `rivet init` writes). The stream's run is the newest
/// manifest under the batch prefix when the batch load runs: each load lands only its own
/// rows, and the batch load names the CDC runs it skipped. `change` deletes id 2 and inserts
/// id 6 and returns once the stream can read them.
fn nested_cdc_prefix_cell(
    table: &str,
    batch: Rig,
    cdc: Rig,
    source: &dyn Fn() -> Vec<(i64, i64)>,
    change: &dyn Fn(),
) {
    let prefix = unique_name("chnest");
    let batch_db = Db::new("rivet_chtest");
    let cdc_db = Db::new("rivet_chtest");
    let batch = batch_into_clickhouse(batch.export_named(table), &batch_db).dest_gcs(
        BUCKET,
        &format!("{prefix}/"),
        FAKE_GCS_ENDPOINT,
    );
    let cdc = into_clickhouse(cdc.export_named(table), &cdc_db).dest_gcs(
        BUCKET,
        &format!("{prefix}/{table}/cdc/"),
        FAKE_GCS_ENDPOINT,
    );
    let [batch_table, cdc_view] = [&batch_db, &cdc_db].map(|db| format!("{}.{table}", db.0));
    nested_cdc_runs_stay_apart(&batch, &cdc, [&batch_table, &cdc_view], source, change);
}

/// The two loads of [`nested_cdc_prefix_cell`] over staged rigs, each read back from its relation of `landed`, the batch one first.
fn nested_cdc_runs_stay_apart(
    batch: &Rig,
    cdc: &Rig,
    landed: [&str; 2],
    source: &dyn Fn() -> Vec<(i64, i64)>,
    change: &dyn Fn(),
) {
    cdc.run_ok();
    change();
    batch.run_ok();
    let snapshot = source();
    cdc.run_ok();

    let out = batch.load_args_env(&[], &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "batch load: {stderr}");
    assert_eq!(
        clickhouse_rows(&format!(
            "SELECT id, v FROM {} ORDER BY id FORMAT TSV",
            landed[0]
        )),
        snapshot,
        "the batch table holds the batch run, not the CDC stream"
    );
    assert!(
        stderr.contains("skipped the CDC runs under") && stderr.contains("/cdc/"),
        "the batch load names the CDC runs it skipped: {stderr}"
    );
    load(cdc);
    clickhouse_rows_match_source(landed[1], source(), "2");
}

/// A SQL Server table on the CDC stand, CDC-enabled, holding ids `1..=5`.
fn mssql_nested_table(prefix: &str) -> (String, String, MssqlCdcTable) {
    let table = unique_name(prefix);
    let ci = format!("dbo_{table}");
    mssql_cdc_drop_table(&format!("dbo.{table}"));
    mssql_cdc_exec(&format!(
        "CREATE TABLE dbo.{table}(id BIGINT PRIMARY KEY, v BIGINT)"
    ));
    enable_cdc(&table, &ci);
    let guard = MssqlCdcTable {
        table: table.clone(),
        ci: ci.clone(),
    };
    mssql_cdc_exec(&format!(
        "INSERT INTO dbo.{table} VALUES (1,1),(2,2),(3,3),(4,4),(5,5)"
    ));
    wait_for_capture(&ci, 5);
    (table, ci, guard)
}

fn mssql_nested_cell(shape: impl Fn(Rig) -> Rig) {
    let (_clickhouse, _gcs, _mssql_cdc) = needs::<(ClickHouse, FakeGcs, InTurn<MssqlCdc>)>();
    ensure_gcs_bucket(BUCKET);
    let (table, ci, _guard) = mssql_nested_table("rivet_ch_nest");
    let source = || {
        pairs(
            &mssql_cdc_query_strings(&format!(
                "SELECT CONCAT(id, CHAR(9), v) FROM dbo.{table} ORDER BY id"
            ))
            .join("\n"),
        )
    };
    let change = || {
        mssql_cdc_exec(&format!(
            "DELETE FROM dbo.{table} WHERE id = 2; INSERT INTO dbo.{table} VALUES (6,6)"
        ));
        wait_for_capture(&ci, 7);
    };
    nested_cdc_prefix_cell(
        &table,
        shape(Rig::mssql_batch(&table).source_url(mssql_cdc_url())),
        Rig::mssql_cdc(&table, &ci),
        &source,
        &change,
    );
}

#[test]
#[ignore = "live: requires clickhouse + fake-gcs + mssql-cdc with SQL Server Agent"]
fn a_full_load_under_a_nested_cdc_prefix_takes_only_its_own_manifests_mssql() {
    mssql_nested_cell(|r| r.mode("full"));
}

#[test]
#[ignore = "live: requires clickhouse + fake-gcs + mssql-cdc with SQL Server Agent"]
fn an_incremental_load_under_a_nested_cdc_prefix_takes_only_its_own_manifests_mssql() {
    mssql_nested_cell(|r| r.mode("incremental").export_line("cursor_column: id"));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_under_a_nested_cdc_prefix_takes_only_its_own_manifests_mysql() {
    let (_clickhouse, _gcs, _mysql_cdc) = needs::<(ClickHouse, FakeGcs, MysqlCdc)>();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _guard) = seeded("rivet_ch_nest", 5);
    let change = || {
        conn()
            .query_drop(format!(
                "DELETE FROM {tbl} WHERE id = 2; INSERT INTO {tbl} (id, v) VALUES (6, 6)"
            ))
            .expect("changes");
    };
    nested_cdc_prefix_cell(
        &tbl,
        Rig::mysql_batch(&tbl)
            .source_url(mysql_cdc_url())
            .mode("incremental")
            .export_line("cursor_column: id"),
        Rig::mysql_cdc(&tbl),
        &|| source_rows(&tbl),
        &change,
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_under_a_nested_cdc_prefix_takes_only_its_own_manifests_postgres() {
    let (_clickhouse, _gcs, _pg_cdc) = needs::<(ClickHouse, FakeGcs, PostgresCdc)>();
    ensure_gcs_bucket(BUCKET);
    let tbl = unique_name("rivet_ch_nest");
    let slot = unique_name("rivet_ch_slot");
    let _slot = Slot::new(slot.clone());
    let c = std::cell::RefCell::new(
        postgres::Client::connect(postgres_cdc_url(), postgres::NoTls).expect("pg"),
    );
    c.borrow_mut()
        .batch_execute(&format!(
            "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v BIGINT); \
             INSERT INTO {tbl} SELECT g, g FROM generate_series(1, 5) g"
        ))
        .expect("seed");
    let _tbl = PgTable::adopt_on(postgres_cdc_url(), tbl.clone());
    let source = || -> Vec<(i64, i64)> {
        c.borrow_mut()
            .query(&format!("SELECT id, v FROM {tbl} ORDER BY id"), &[])
            .expect("read source")
            .iter()
            .map(|r| (r.get(0), r.get(1)))
            .collect()
    };
    let change = || {
        c.borrow_mut()
            .batch_execute(&format!(
                "DELETE FROM {tbl} WHERE id = 2; INSERT INTO {tbl} VALUES (6, 6)"
            ))
            .expect("changes");
    };
    nested_cdc_prefix_cell(
        &tbl,
        Rig::pg_batch(&tbl)
            .source_url(postgres_cdc_url())
            .mode("incremental")
            .export_line("cursor_column: id"),
        Rig::pg_cdc(&tbl, &slot),
        &source,
        &change,
    );
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_batch_load_leaves_an_oracle_stream_nested_in_its_prefix_alone() {
    let (_clickhouse, _gcs, _oracle) = needs::<(ClickHouse, FakeGcs, InTurn<Oracle>)>();
    ensure_gcs_bucket(BUCKET);
    let [batch_db, cdc_db] = [(); 2].map(|()| Db::new("rivet_chtest"));
    let prefix = unique_name("chnest");
    let keyed =
        |db: &Db| load_line(CLICKHOUSE_HTTP_URL.get(), db, "").replace("pk: [id]", "pk: [ID]");
    let cols = "id NUMBER(18) PRIMARY KEY, v NUMBER(18)";
    let mut s = CdcScenario::oracle_cols_with("ch_ora_nest", cols, |rig, t| {
        staged_at(rig, &format!("{prefix}/{t}/cdc/")).top_line(&keyed(&cdc_db))
    });
    (1..=5).for_each(|id| s.insert(id));
    let t = s.table.clone();
    let batch = Rig::oracle_batch(&t)
        .mode("incremental")
        .export_line("cursor_column: ID")
        .export_line("columns: { ID: int64, V: int64 }")
        .dest_gcs(BUCKET, &format!("{prefix}/"), FAKE_GCS_ENDPOINT)
        .top_line(&keyed(&batch_db));
    let batch_table = format!("(SELECT ID AS id, V AS v FROM {}.{t})", batch_db.0);
    let change = || {
        oracle_tx(&[
            format!("DELETE FROM {t} WHERE id = 2"),
            format!("INSERT INTO {t} VALUES (6, 6)"),
        ]);
    };
    nested_cdc_runs_stay_apart(
        &batch,
        &s.rig,
        [&batch_table, &oracle_relation(&cdc_db, &t)],
        &|| oracle_rows(&t),
        &change,
    );
}

/// The warehouse tables in `rivet state loads` output (its last column), one per load row.
fn loaded_targets(out: &std::process::Output) -> std::collections::BTreeSet<String> {
    assert!(
        out.status.success(),
        "state loads: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .skip(1)
        .filter_map(|l| l.split_whitespace().last().map(str::to_string))
        .collect()
}

/// The rollback in docs/reference/state.md, end to end: the previous release loads export `a`,
/// this release upgrades the SQLite state and creates `b`'s table with its first load, the copy
/// is put back, and the previous release refuses `b`'s table as one it has no record of loading
/// on every load. The doc's step lists the tables the newer release's ledger holds and the
/// restored one does not, drops them, and the previous release's next load lands both tables
/// equal to the source.
#[test]
#[ignore = "live: requires clickhouse + fake-gcs + postgres + RIVET_PREV_RELEASE_BIN at a release with an older state schema"]
fn a_rolled_back_state_loads_the_tables_the_newer_release_created_once_they_are_dropped() {
    rolled_back_to(Rig::as_previous_release, false);
}

/// The same rollback to the pinned release of an older state schema (`RIVET_MIGRATION_CARRIER_BIN`), so a migration and its copy happen every gate.
#[test]
#[ignore = "live: requires clickhouse + fake-gcs + postgres + RIVET_MIGRATION_CARRIER_BIN"]
fn a_rollback_to_the_pinned_release_loads_the_tables_this_tree_created_once_dropped() {
    rolled_back_to(Rig::as_migration_carrier, true);
}

/// The doc's rollback from this tree to the release `as_old` resolves; with no copy (nothing migrated) it skips, or fails when `must_migrate`.
fn rolled_back_to(as_old: fn(&Rig) -> Option<Rig>, must_migrate: bool) {
    let (_clickhouse, _gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let (ta, _a, _c) = pg_batch_seeded("rivet_ch_rb_a", 5);
    let (tb, _b, _d) = pg_batch_seeded("rivet_ch_rb_b", 3);
    let db = Db::new("rivet_chtest");
    let mut rig = batch_into_clickhouse(Rig::pg_batch(&ta).mode("full"), &db);
    let Some(old) = as_old(&rig) else {
        return;
    };
    // The rig renders the config first, so the twin writing the same text is not an outside edit.
    let _ = rig.config_path();
    old.run_ok();
    old.load_ok(&[], &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);

    rig.rebuilt(|r| r.also_batch_export(&tb, &tb, "full"));
    rig.run_ok();
    let dir = rig.config_path().parent().unwrap().to_path_buf();
    let mut copies: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with(".rivet_state.db.v") && n.ends_with(".bak"))
        .collect();
    copies.sort();
    let Some(copy) = copies.last().cloned() else {
        assert!(
            !must_migrate,
            "the pinned release writes this tree's state schema: nothing migrated; pin a release from before the last migration"
        );
        crate::common::skip_live(
            "RIVET_PREV_RELEASE_BIN writes this tree's state schema: no migration, nothing to roll back",
        );
        return;
    };
    load(&rig);
    let after = loaded_targets(&rig.cli(&["state", "loads", "--last", "100000"]));

    std::fs::copy(dir.join(&copy), dir.join(".rivet_state.db")).unwrap();
    for side in [".rivet_state.db-wal", ".rivet_state.db-shm"] {
        let _ = std::fs::remove_file(dir.join(side));
    }
    let old = as_old(&rig).expect("the older release");
    let refused = old.load_args_env(&[], &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
    assert!(
        !refused.status.success(),
        "the restored ledger has no record of the table the newer release created: {}",
        String::from_utf8_lossy(&refused.stderr)
    );
    let before = loaded_targets(&old.cli(&["state", "loads", "--last", "100000"]));
    let created: Vec<&String> = after.difference(&before).collect();
    assert_eq!(
        created,
        vec![&format!("{}.{tb}", db.0)],
        "the newer release's ledger minus the restored one names the table it created"
    );
    for t in created {
        clickhouse_drop(t);
    }
    old.run_ok();
    old.load_ok(&[], &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
    for t in [&ta, &tb] {
        assert_eq!(
            clickhouse_rows(&format!(
                "SELECT id, v FROM {}.{t} ORDER BY id FORMAT TSV",
                db.0
            )),
            pg_rows(&mut pg_connect(), t),
            "{t}"
        );
    }
}

/// The `rivet load` / `rivet compact` result document (ADR-0039 D3) of `args`, its exit code and stderr.
fn result_document(rig: &Rig, args: &[&str], password: &str) -> (serde_json::Value, i32, String) {
    let out = rig.cli_env(args, &[(PASSWORD_ENV, password)]);
    let stderr = String::from_utf8_lossy(&out.stderr).to_string();
    let doc = serde_json::from_slice(&out.stdout).unwrap_or_else(|e| {
        panic!(
            "stdout is not the document ({e}):\n{}\n{stderr}",
            String::from_utf8_lossy(&out.stdout)
        )
    });
    (doc, out.status.code().expect("an exit code"), stderr)
}

/// `rows` of each `per_table[]` entry as `(table, status, skip_reason, rows)`.
fn entries(doc: &serde_json::Value) -> Vec<(String, String, Option<String>, i64)> {
    doc["per_table"]
        .as_array()
        .expect("per_table")
        .iter()
        .map(|e| {
            (
                e["table"].as_str().unwrap().to_string(),
                e["status"].as_str().unwrap().to_string(),
                e["skip_reason"].as_str().map(str::to_string),
                e["rows"].as_i64().unwrap(),
            )
        })
        .collect()
}

/// A load whose scratch table is another export's table is refused before any write, and that table keeps its rows. Fix cell of #1847.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_load_keeps_another_exports_table_named_like_its_scratch_table() {
    let (_clickhouse, _gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let (one, _t1, _c1) = pg_batch_seeded("rivet_ch_swap", 5);
    let two = format!("{one}__rivet_swap");
    let _t2 = pg_table_on(POSTGRES_URL, &two, "id BIGINT PRIMARY KEY, v BIGINT");
    SqlEngine::Pg.insert_rows(&two, "id, v", 1..=3, |i| format!("({i}, {i})"));
    let db = Db::new("rivet_chtest");
    let rig = batch_into_clickhouse(
        Rig::pg_batch(&one)
            .mode("full")
            .also_batch_export(&two, &two, "full"),
        &db,
    );
    rig.run_ok();
    let password = [(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())];
    let theirs = batch_into_clickhouse(Rig::pg_batch(&two).mode("full"), &db);
    theirs.run_ok();
    let loaded = theirs.load_args_env(&[], &password);
    let said = String::from_utf8_lossy(&loaded.stderr);
    assert!(loaded.status.success(), "{said}");
    let first = rig.export_name().to_string();
    let out = rig.load_args_env(&["--export", &first], &password);
    let kept = ch(&format!(
        "SELECT count() FROM system.tables WHERE database = '{}' AND name = '{two}' FORMAT TSV",
        db.0
    ));
    assert_eq!(kept, "1", "the other export's table is there");
    assert_eq!(
        ch(&format!("SELECT count() FROM {}.{two} FORMAT TSV", db.0)),
        "3"
    );
    assert_refused(&out, Refused::by_code("RIVET_LOAD_TARGET_COLLISION", 1));
}

/// `--export`, `--table`, `--json` and `--summary-output` of `rivet load` and `rivet compact`: each
/// table's entry names what the warehouse holds after it, read back over ClickHouse's own HTTP client;
/// a failed table carries the error object whose exit code is the process's; a name the config does
/// not load is refused by code.
#[test]
#[ignore = "live: requires docker compose stand"]
fn load_and_compact_report_each_selected_table_as_the_warehouse_holds_it() {
    let (_clickhouse, _gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let (one, _t1, mut c1) = pg_batch_seeded("rivet_ch_doc_a", 3);
    let (two, _t2, mut c2) = pg_batch_seeded("rivet_ch_doc_b", 5);
    let db = Db::new("rivet_chtest");
    let second = unique_name("doc_b");
    let rig = batch_into_clickhouse(
        Rig::pg_batch(&one)
            .mode("full")
            .also_batch_export(&second, &two, "full"),
        &db,
    );
    let first = rig.export_name().to_string();
    let count = |t: &str| -> i64 {
        ch(&format!("SELECT count() FROM {}.{t} FORMAT TSV", db.0))
            .parse()
            .expect("a count")
    };
    let exists = |t: &str| {
        ch(&format!(
            "SELECT count() FROM system.tables WHERE database = '{}' AND name = '{t}' FORMAT TSV",
            db.0
        )) == "1"
    };
    rig.run_ok();

    // 1. One export, the document on stdout and in the file: only its table, as ClickHouse holds it.
    let scratch = tempfile::tempdir().expect("a scratch dir");
    let file = scratch.path().join("out").join("load.json");
    let file_arg = file.to_str().unwrap();
    let (doc, code, err) = result_document(
        &rig,
        &[
            "load",
            "--export",
            &first,
            "--json",
            "--summary-output",
            file_arg,
        ],
        CLICKHOUSE_PASSWORD.get(),
    );
    assert_eq!(code, 0, "{err}");
    assert_eq!(
        entries(&doc),
        vec![(one.clone(), "loaded".into(), None, count(&one))]
    );
    let loaded = |t: &str| {
        clickhouse_rows(&format!(
            "SELECT id, v FROM {}.{t} ORDER BY id FORMAT TSV",
            db.0
        ))
    };
    assert_eq!(
        loaded(&one),
        pg_rows(&mut c1, &one),
        "the table holds the source's values"
    );
    assert_eq!(doc["per_table"][0]["export"], first.as_str());
    assert!(!exists(&two), "--export loaded only its own table");
    let written: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
    assert_eq!(written, doc, "the file holds the document stdout printed");
    assert!(
        err.contains(&format!("LOAD OK [{one}]")),
        "under --json the line goes to stderr: {err}"
    );

    // 2. One table, refused by the warehouse: the failed entry's error object carries the exit.
    let (doc, code, err) = result_document(&rig, &["load", "--table", &two, "--json"], "wrong");
    assert_ne!(code, 0, "{err}");
    assert_eq!(entries(&doc), vec![(two.clone(), "failed".into(), None, 0)]);
    let error = &doc["per_table"][0]["error"];
    assert_eq!(error["exit_code"], code, "{error}");
    assert_eq!(error["retryable"], error["class"] == "retryable", "{error}");
    assert!(!exists(&two), "the refused table was not written");

    // 3. Every table: a full load re-materializes its newest run, the incremental one lands its first pass.
    let (doc, code, err) = result_document(&rig, &["load", "--json"], CLICKHOUSE_PASSWORD.get());
    assert_eq!(code, 0, "{err}");
    assert_eq!(
        entries(&doc),
        vec![
            (one.clone(), "loaded".into(), None, count(&one)),
            (two.clone(), "loaded".into(), None, count(&two)),
        ],
        "{err}"
    );
    assert_eq!(
        loaded(&two),
        pg_rows(&mut c2, &two),
        "the table holds the source's values"
    );

    // 4. A full load has nothing to compact, and says which word of the closed set.
    let (doc, code, err) = result_document(&rig, &["compact", "--json"], CLICKHOUSE_PASSWORD.get());
    assert_eq!(code, 0, "{err}");
    let full = |t: &str| {
        (
            t.to_string(),
            "skipped".to_string(),
            Some("full_load".to_string()),
            0,
        )
    };
    assert_eq!(entries(&doc), vec![full(&one), full(&two)]);

    // 5. Names the config does not load are refused by code, before any work.
    for (args, code) in [
        (vec!["load", "--table", "nope"], "RIVET_CLI_TABLE_UNKNOWN"),
        (
            vec!["compact", "--export", "nope"],
            "RIVET_CLI_EXPORT_UNKNOWN",
        ),
        (
            vec!["load", "--export", first.as_str(), "--table", two.as_str()],
            "RIVET_CLI_TABLE_UNKNOWN",
        ),
    ] {
        let out = rig.cli_env(&args, &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
        let err = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{args:?}: {err}");
        assert!(err.contains(&format!("[{code}]")), "{args:?}: {err}");
    }
}

/// The digest of a ClickHouse load, held to what ClickHouse itself logged: every query id in
/// `warehouse_job_ids` is a query `system.query_log` finished, the rows those inserts wrote are
/// `rows_inserted`, and `files` / `runs` are the Parquet parts and runs staged in the bucket.
/// ClickHouse bills nothing and reports no DML, so those keys are `null`, never 0.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_clickhouse_load_digest_is_what_clickhouse_logged_for_its_queries() {
    let (_clickhouse, _gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _t, mut c) = pg_batch_seeded("rivet_ch_digest", 7);
    let db = Db::new("rivet_chtest");
    let prefix = unique_name("chdigest");
    let rig = batch_into_clickhouse_at(Rig::pg_batch(&tbl).mode("full"), &db, &prefix);
    rig.run_ok();
    let parts = fake_gcs_object_names(BUCKET, &prefix)
        .iter()
        .filter(|n| n.ends_with(".parquet"))
        .count();
    let logged = |ids: &[String], what: &str| -> String {
        ch("SYSTEM FLUSH LOGS");
        let list = ids
            .iter()
            .map(|id| format!("'{id}'"))
            .collect::<Vec<_>>()
            .join(",");
        ch(&format!(
            "SELECT {what} FROM system.query_log WHERE type = 'QueryFinish' AND query_id IN ({list}) FORMAT TSV"
        ))
    };
    let mut seen: Vec<String> = Vec::new();
    for cycle in 1..=2 {
        let (doc, code, err) =
            result_document(&rig, &["load", "--json"], CLICKHOUSE_PASSWORD.get());
        assert_eq!(code, 0, "cycle {cycle}: {err}");
        let entry = &doc["per_table"][0];
        assert_eq!(entry["status"], "loaded", "cycle {cycle}: {entry}");
        let ids: Vec<String> = entry["warehouse_job_ids"]
            .as_array()
            .expect("ClickHouse names its queries")
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect();
        assert!(!ids.is_empty(), "cycle {cycle}: {entry}");
        assert_eq!(
            logged(&ids, "count(DISTINCT query_id)"),
            ids.len().to_string(),
            "cycle {cycle}: every id is a query ClickHouse finished: {entry}"
        );
        assert_eq!(
            logged(
                &ids,
                "sum(written_rows) FILTER (WHERE query_kind = 'Insert')"
            ),
            entry["rows_inserted"].to_string(),
            "cycle {cycle}: the inserts wrote what the digest says: {entry}"
        );
        assert_eq!(entry["rows_inserted"], entry["rows"]);
        let target = entry["target"]
            .as_str()
            .expect("the loader's name for the table");
        assert!(entry["buffer"].is_null(), "a load reads no buffer: {entry}");
        let held = clickhouse_rows(&format!(
            "SELECT id, v FROM {target} ORDER BY id FORMAT TSV"
        ));
        assert_eq!(
            entry["rows"],
            serde_json::json!(held.len()),
            "cycle {cycle}"
        );
        assert_eq!(
            held,
            pg_rows(&mut c, &tbl),
            "cycle {cycle}: the table the entry names holds the source's values"
        );
        assert_eq!(
            entry["files"],
            serde_json::json!(parts),
            "cycle {cycle}: {entry}"
        );
        assert_eq!(entry["runs"], 1, "cycle {cycle}: {entry}");
        for key in [
            "rows_updated",
            "rows_deleted",
            "rows_merged",
            "base_rows_after",
            "bytes_processed",
            "bytes_billed",
        ] {
            assert!(
                entry[key].is_null(),
                "cycle {cycle}: {key} is unknown here: {entry}"
            );
        }
        assert!(
            ids.iter().all(|id| !seen.contains(id)),
            "cycle {cycle}: a load names only its own queries"
        );
        seen.extend(ids);
    }
}
/// One `(key, v)` table named `tbl` on a source, with its own key column name.
struct NamedSource {
    url: &'static str,
    key: &'static str,
    rig: fn(&str) -> Rig,
}

/// The databases of `engine` the five configs read, each with a key column of its own; an engine whose tables `seed_named` does not make has none.
fn named_sources(engine: SourceType) -> Vec<NamedSource> {
    let named = |url, key, rig: fn(&str) -> Rig| NamedSource { url, key, rig };
    match engine {
        SourceType::Postgres => vec![
            named(POSTGRES_URL, "id", Rig::pg_batch),
            named(postgres_cdc_url(), "ref_no", |t| {
                Rig::pg_batch(t).source_url(postgres_cdc_url())
            }),
        ],
        SourceType::Mysql => vec![
            named(MYSQL_URL, "order_id", Rig::mysql_batch),
            named(mysql_cdc_url(), "num", |t| {
                Rig::mysql_batch(t).source_url(mysql_cdc_url())
            }),
        ],
        SourceType::Mssql => vec![named(MSSQL_URL, "code", Rig::mssql_batch)],
        SourceType::Mongo | SourceType::Oracle => Vec::new(),
    }
}

/// Create `tbl (key BIGINT PRIMARY KEY, v BIGINT)` with three rows on `src`, dropping it first.
fn seed_named(src: &NamedSource, tbl: &str) {
    let ddl = format!(
        "CREATE TABLE {tbl} ({k} BIGINT PRIMARY KEY, v BIGINT)",
        k = src.key
    );
    let rows = format!(
        "INSERT INTO {tbl} ({k}, v) VALUES (1, 10), (2, 20), (3, 30)",
        k = src.key
    );
    if src.url.starts_with("postgres") {
        let mut c = postgres::Client::connect(src.url, postgres::NoTls).expect("pg");
        c.batch_execute(&format!("DROP TABLE IF EXISTS {tbl}; {ddl}; {rows}"))
            .expect("pg seed");
    } else if src.url.starts_with("mysql") {
        let mut c = mysql::Pool::new(src.url).unwrap().get_conn().unwrap();
        c.query_drop(format!("DROP TABLE IF EXISTS {tbl}")).unwrap();
        c.query_drop(ddl).unwrap();
        c.query_drop(rows).unwrap();
    } else {
        mssql_exec(&format!("DROP TABLE IF EXISTS dbo.{tbl}; {ddl}; {rows}"));
    }
}

/// Drop `tbl` on `src`.
fn drop_named(src: &NamedSource, tbl: &str) {
    let sql = format!("DROP TABLE IF EXISTS {tbl}");
    if src.url.starts_with("postgres") {
        if let Ok(mut c) = postgres::Client::connect(src.url, postgres::NoTls) {
            let _ = c.batch_execute(&sql);
        }
    } else if src.url.starts_with("mysql") {
        if let Ok(mut c) = mysql::Pool::new(src.url).and_then(|p| p.get_conn()) {
            let _ = c.query_drop(sql);
        }
    } else {
        let _ = std::panic::catch_unwind(|| mssql_exec(&sql));
    }
}

/// Five configs, five databases, one table name, one PostgreSQL state: each `rivet init` records
/// its own source's key and each `query:` export (which records none at run time) loads into
/// ClickHouse keyed by its own. Before v38 the by-name spec was one row per export name, the last
/// `rivet init` won, and four of the five loads keyed by a column their table does not have.
#[test]
#[ignore = "live: requires clickhouse + fake-gcs + postgres + postgres-cdc + mysql + mysql-cdc + mssql + RIVET_TEST_STATE_URL"]
fn five_configs_with_one_table_name_on_one_state_each_load_by_their_own_key() {
    let two_servers = [SourceType::Postgres, SourceType::Mysql];
    let mut stands = vec![source_entry(SourceType::Mssql)];
    stands.extend(two_servers.map(source_entry));
    stands.extend(two_servers.map(stream_entry));
    needs_beside::<(ClickHouse, FakeGcs, PostgresState)>(&stands);
    ensure_gcs_bucket(BUCKET);
    // A database of its own on the state server: this cell migrates it to this tree's schema.
    let scratch_state = ScratchStateDb::new("rivet_spec_state");
    let state = scratch_state.url();
    let sources: Vec<_> = SourceType::ALL
        .into_iter()
        .flat_map(named_sources)
        .collect();
    let tbl = unique_name("rivet_spec_name");
    struct Dropped<'a>(&'a [NamedSource], &'a str);
    impl Drop for Dropped<'_> {
        fn drop(&mut self) {
            for s in self.0 {
                drop_named(s, self.1);
            }
        }
    }
    let _dropped = Dropped(&sources, &tbl);
    let scratch = tempfile::tempdir().unwrap();
    for (i, src) in sources.iter().enumerate() {
        seed_named(src, &tbl);
        let out = scratch.path().join(format!("init{i}.yaml"));
        let init = crate::common::run_rivet_env(
            &[
                "init",
                "--source",
                src.url,
                "--table",
                &tbl,
                "-o",
                out.to_str().unwrap(),
            ],
            &[("RIVET_STATE_URL", state.as_str())],
        );
        assert!(
            init.status.success(),
            "init {i}: {}",
            String::from_utf8_lossy(&init.stderr)
        );
    }
    let dbs: Vec<Db> = sources.iter().map(|_| Db::new("rivet_spec")).collect();
    for (src, db) in sources.iter().zip(&dbs) {
        let rig = (src.rig)(&tbl)
            .query(&format!("SELECT {k}, v FROM {tbl}", k = src.key))
            .export_named(&tbl)
            .on_state(state.clone())
            .dest_gcs(BUCKET, &unique_name("chsame"), FAKE_GCS_ENDPOINT)
            .top_line(&format!(
                "load: {{ target: clickhouse, url: \"{CLICKHOUSE_HTTP_URL}\", database: {}, \
                 user: {CLICKHOUSE_USER}, password_env: {PASSWORD_ENV}, pk: auto }}",
                db.0
            ));
        rig.run_ok();
        load(&rig);
        assert_eq!(
            clickhouse_rows(&format!(
                "SELECT {k}, v FROM {}.{tbl} ORDER BY {k} FORMAT TSV",
                db.0,
                k = src.key
            )),
            vec![(1, 10), (2, 20), (3, 30)],
            "{}: the load keyed by `{}`",
            src.url,
            src.key
        );
    }
}

/// A state the pinned older-schema release wrote loads after this tree migrates it, keyed by the source its `rivet init` recorded, and the migration leaves its copy.
#[test]
#[ignore = "live: requires clickhouse + fake-gcs + postgres + RIVET_MIGRATION_CARRIER_BIN"]
fn a_state_the_pinned_older_release_wrote_loads_after_this_trees_migration() {
    let (clickhouse, gcs, pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    let clickhouse_url = clickhouse.url();
    ensure_gcs_bucket(BUCKET);
    let tbl = unique_name("rivet_v37_up");
    let mut c = pg_connect();
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (ref_no BIGINT PRIMARY KEY, v BIGINT); \
         INSERT INTO {tbl} VALUES (1, 10), (2, 20)"
    ))
    .expect("seed");
    let _t = PgTable::adopt(tbl.clone());
    let db = Db::new("rivet_v37");
    let rig = Rig::pg_batch(&tbl)
        .query(&format!("SELECT ref_no, v FROM {tbl}"))
        .export_named(&tbl)
        .dest_gcs(BUCKET, &unique_name("chv37"), &gcs.url())
        .top_line(&format!(
            "load: {{ target: clickhouse, url: \"{clickhouse_url}\", database: {}, \
             user: {CLICKHOUSE_USER}, password_env: {PASSWORD_ENV}, pk: auto }}",
            db.0
        ));
    let Some(old) = rig.as_migration_carrier() else {
        return;
    };
    let dir = rig.config_path().parent().unwrap().to_path_buf();
    // The pinned release's `rivet init` records the key in the state beside the config.
    let init_out = dir.join("init.yaml");
    let prev =
        std::env::var("RIVET_MIGRATION_CARRIER_BIN").expect("checked by as_migration_carrier");
    let (_, init) = crate::common::output_of(&mut crate::common::rivet_command_as(
        &prev,
        &[
            "init",
            "--source",
            &pg.url(),
            "--table",
            &tbl,
            "-o",
            init_out.to_str().unwrap(),
        ],
        &[("RIVET_STATE_URL", "")],
    ));
    assert!(
        init.status.success(),
        "the pinned release's init: {}",
        String::from_utf8_lossy(&init.stderr)
    );
    old.run_ok();
    load(&rig);
    let copies = std::fs::read_dir(&dir)
        .unwrap()
        .flatten()
        .filter(|e| {
            let n = e.file_name().to_string_lossy().into_owned();
            n.starts_with(".rivet_state.db.v") && n.ends_with(".bak")
        })
        .count();
    assert!(
        copies > 0,
        "the pinned release writes this tree's state schema: nothing migrated; pin a release from before the last migration"
    );
    assert_eq!(
        clickhouse_rows(&format!(
            "SELECT ref_no, v FROM {}.{tbl} ORDER BY ref_no FORMAT TSV",
            db.0
        )),
        vec![(1, 10), (2, 20)],
        "the load keyed by the key the pinned release's init recorded"
    );
}

/// A column added while a MySQL CDC run is open: the run's parts carry two schemas, and the
/// ClickHouse load takes both into one change log, so the view holds every value of the new
/// column, read back over ClickHouse's own HTTP client (#644).
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_added_while_a_mysql_cdc_run_is_open_loads_into_clickhouse_with_every_value() {
    let (_clickhouse, _gcs, _mysql_cdc) = needs::<(ClickHouse, FakeGcs, MysqlCdc)>();
    ensure_gcs_bucket(BUCKET);
    let db = Db::new("rivet_chtest");
    let mut scn = CdcScenario::mysql_with("hot_add_ch", "id BIGINT PRIMARY KEY, v INT", |r, _| {
        into_clickhouse(r, &db)
            .cdc("rollover: 1")
            .cdc("max_events: 1000000")
    });
    let table = scn.table.clone();
    let exec = |q: &str| conn().query_drop(q).expect(q);
    let (out, said) = crate::live_cdc_schema_drift::run_while_a_column_is_added(
        &mut scn,
        &exec,
        &format!("ALTER TABLE {table} ADD COLUMN c VARCHAR(16)"),
    );
    assert!(out.status.success(), "the open run ends clean:\n{said}");
    scn.rig
        .replace_cdc_line("until_current", "until_current: true");
    load(&scn.rig);
    assert_eq!(
        ch(&format!(
            "SELECT id, c FROM {}.{table} ORDER BY id FORMAT TSV",
            db.0
        )),
        "1\t\\N\n2\t\\N\n3\t\\N\n4\tfour\n5\tfive",
        "every value of the added column is in the view"
    );
}

/// A column retyped to text while a CDC run is open lands in parts of two types; one ClickHouse load serves every value as written.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_retyped_while_a_mysql_cdc_run_is_open_loads_into_clickhouse_as_written() {
    let (_clickhouse, _gcs, _mysql_cdc) = needs::<(ClickHouse, FakeGcs, MysqlCdc)>();
    ensure_gcs_bucket(BUCKET);
    let db = Db::new("rivet_chtest");
    let mut scn = CdcScenario::mysql_with("hot_type_ch", "id BIGINT PRIMARY KEY, v INT", |r, _| {
        into_clickhouse(r, &db)
            .cdc("rollover: 1")
            .cdc("max_events: 1000000")
    });
    let table = scn.table.clone();
    let exec = |q: &str| conn().query_drop(q).expect(q);
    let (out, said) = crate::live_cdc_schema_drift::run_while_a_column_is_retyped(
        &mut scn,
        &exec,
        &format!("ALTER TABLE {table} MODIFY COLUMN v VARCHAR(16)"),
    );
    assert!(out.status.success(), "the open run ends clean:\n{said}");
    scn.rig
        .replace_cdc_line("until_current", "until_current: true");
    load(&scn.rig);
    assert_eq!(
        ch(&format!(
            "SELECT id, v FROM {}.{table} ORDER BY id FORMAT TSV",
            db.0
        )),
        "1\t10\n2\t20\n3\t30\n4\t007\n5\tfive",
        "every value as it was written"
    );
}

/// A Mongo CDC export of collection `t` in `mdb` on the server at `port`, staged on fake-gcs under `prefix` and loaded into `db`.
fn mongo_cdc_into_clickhouse_on(port: u16, mdb: &str, db: &Db, prefix: &str) -> Rig {
    Rig::mongo_cdc("t")
        .source_url(&MongoTest::url(port, mdb))
        .dest_gcs(BUCKET, prefix, FAKE_GCS_ENDPOINT)
        .top_line(&load_line(CLICKHOUSE_HTTP_URL.get(), db, "").replace("pk: [id]", "pk: [_id]"))
}

/// A Mongo CDC export of collection `t` in `mdb` on the replica set, staged on fake-gcs under `prefix` and loaded into `db`.
fn mongo_cdc_into_clickhouse_at(mdb: &str, db: &Db, prefix: &str) -> Rig {
    mongo_cdc_into_clickhouse_on(mongo_rs_port(), mdb, db, prefix)
}

/// A Mongo CDC export of collection `t` in `mdb` staged on fake-gcs and loaded into `db`.
fn mongo_cdc_into_clickhouse(mdb: &str, db: &Db) -> Rig {
    mongo_cdc_into_clickhouse_at(mdb, db, &unique_name("chmcdc"))
}

/// The `load:` spelling that keys a Mongo table by `_id` explicitly.
const PK_EXPLICIT: &str = ", pk: [_id]";
/// The `load:` spelling that leaves `pk` at its default, `auto`.
const PK_DEFAULT: &str = "";

/// A Mongo CDC export of collection `t` in `mdb` loaded into `db` with `pk_clause` as the load block's `pk`.
fn mongo_cdc_into_clickhouse_keyed(mdb: &str, db: &Db, pk_clause: &str) -> Rig {
    Rig::mongo_cdc("t")
        .source_url(&MongoTest::url(mongo_rs_port(), mdb))
        .dest_gcs(BUCKET, &unique_name("chmcdc"), FAKE_GCS_ENDPOINT)
        .top_line(&load_line(CLICKHOUSE_HTTP_URL.get(), db, "").replace(", pk: [id]", pk_clause))
}

/// A run killed once the first event it read is acked, so the rest of its transaction waits for the next run.
fn kill_after_the_first_ack(rig: &Rig) {
    let killed = rig.run_with_env("RIVET_TEST_PANIC_AT", "cdc_after_ack");
    assert!(!killed.status.success(), "the hook must kill the run");
}

/// Ties seen in the change log: how many distinct clusterTimes the changes carry and the highest ordinal.
fn tie_shape(db: &Db) -> String {
    ch(&format!(
        "SELECT uniqExact(JSONExtractUInt(__pos, 'ct')), max(JSONExtractUInt(__pos, 'ord')) \
         FROM {}.t__changes WHERE __op IS NOT NULL FORMAT TSV",
        db.0
    ))
}

/// The live `(_id, v)` pairs of the ClickHouse view of `t`, ordered by id.
fn clickhouse_rows_mongo_state(db: &Db) -> std::collections::BTreeMap<i64, String> {
    ch(&format!(
        "SELECT toString(_id), JSONExtractString(toString(document), 'v') \
         FROM {}.t WHERE NOT __is_deleted ORDER BY _id FORMAT TSV",
        db.0
    ))
    .lines()
    .filter(|l| !l.is_empty())
    .map(|l| {
        let (id, v) = l.split_once('\t').expect("two columns");
        (id.parse().expect("integer _id"), v.to_string())
    })
    .collect()
}

/// Snapshot rows sit at version 0; the change rows' `(ct, ord)` are all distinct and sorted by `__ver`.
fn assert_snapshot_rows_version_zero_and_changes_strictly_ordered(db: &Db) {
    assert_eq!(
        ch(&format!(
            "SELECT count(), countIf(toString(__ver) = '0'), min(__seq), max(__seq) \
             FROM {}.t__changes WHERE __op IS NULL FORMAT TSV",
            db.0
        )),
        "4\t4\t-1\t-1",
        "the snapshot rows carry the anchor and version 0"
    );
    let order = ch(&format!(
        "SELECT JSONExtractUInt(__pos, 'ct'), JSONExtractUInt(__pos, 'ord') \
         FROM {}.t__changes WHERE __op IS NOT NULL ORDER BY __ver FORMAT TSV",
        db.0
    ));
    let keys: Vec<(u64, u64)> = order
        .lines()
        .map(|l| {
            let (a, b) = l.split_once('\t').expect("two columns");
            (a.parse().expect("ct"), b.parse().expect("ord"))
        })
        .collect();
    assert!(
        keys.len() >= 4,
        "a row survives for every changed key: {keys:?}"
    );
    assert!(keys.iter().all(|(ct, _)| *ct > 0), "{keys:?}");
    assert!(
        keys.windows(2).all(|w| w[0] < w[1]),
        "version order is (clusterTime, ordinal) order, every key distinct: {keys:?}"
    );
}

fn require_mongo_cdc_into_clickhouse() {
    let (_clickhouse, _gcs, _mongo_rs) = needs::<(ClickHouse, FakeGcs, MongoRs)>();
    ensure_gcs_bucket(BUCKET);
    let server = MongoTest::connect(mongo_rs_port(), "admin");
    println!("mongo-server: {}", server.server_version());
}

/// Snapshot, then inserts, updates, a delete and a same-key transaction: ClickHouse equals Mongo.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_mongo_cdc_stream_loads_into_clickhouse_and_the_view_matches_the_source() {
    require_mongo_cdc_into_clickhouse();
    let mdb = unique_name("chmcdc_basic");
    let m = MongoTest::connect(mongo_rs_port(), &mdb);
    m.create_empty_collection("t");
    for i in 1..=4 {
        m.upsert_set("t", i, "v", &format!("seed{i}"));
    }
    let db = Db::new("rivet_chtest");
    let rig = mongo_cdc_into_clickhouse(&mdb, &db).cdc("initial: snapshot");

    rig.run_ok();
    load(&rig);
    assert_eq!(
        clickhouse_rows_mongo_state(&db),
        m.current_state_i64("t", "v")
    );

    m.upsert_set("t", 5, "v", "new");
    m.upsert_set("t", 1, "v", "u1");
    m.upsert_set("t", 1, "v", "u2");
    m.delete_one("t", 2);
    m.txn_updates("t", &[(3, "v", "t1"), (3, "v", "t2"), (3, "v", "t3")]);
    rig.run_ok();
    load(&rig);
    assert_eq!(
        clickhouse_rows_mongo_state(&db),
        m.current_state_i64("t", "v")
    );
    assert_snapshot_rows_version_zero_and_changes_strictly_ordered(&db);
}

/// One transaction (one clusterTime) writing two keys several times, its eight events delivered across runs each killed after one acked event; ClickHouse equals Mongo.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_mongo_transaction_cut_mid_tie_loads_in_source_order() {
    require_mongo_cdc_into_clickhouse();
    let mdb = unique_name("chmcdc_tie");
    let m = MongoTest::connect(mongo_rs_port(), &mdb);
    m.create_empty_collection("t");
    m.upsert_set("t", 1, "v", "seed");
    let db = Db::new("rivet_chtest");
    let rig = mongo_cdc_into_clickhouse(&mdb, &db).cdc("rollover: 2");
    rig.run_ok();

    m.txn_updates_then_delete(
        "t",
        &[
            (1, "v", "a1"),
            (1, "v", "a2"),
            (1, "v", "a3"),
            (2, "v", "b1"),
            (2, "v", "b2"),
            (2, "v", "b3"),
            (2, "v", "b4"),
        ],
        1,
    );
    for _ in 0..3 {
        kill_after_the_first_ack(&rig);
    }
    rig.run_ok();
    load(&rig);
    assert_eq!(
        tie_shape(&db),
        "1\t7",
        "all eight events share one clusterTime and the ordinal ran 0..=7 across four runs"
    );
    let want = m.current_state_i64("t", "v");
    assert!(!want.contains_key(&1), "key 1 ends deleted: {want:?}");
    assert_eq!(want[&2], "b4");
    assert_eq!(clickhouse_rows_mongo_state(&db), want);
}

/// The same transaction with a surviving key, the first run killed after its checkpoint is saved and before its ack.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_mongo_run_killed_mid_tie_resumes_in_source_order() {
    require_mongo_cdc_into_clickhouse();
    let mdb = unique_name("chmcdc_kill");
    let m = MongoTest::connect(mongo_rs_port(), &mdb);
    m.create_empty_collection("t");
    m.upsert_set("t", 1, "v", "seed");
    let db = Db::new("rivet_chtest");
    let rig = mongo_cdc_into_clickhouse(&mdb, &db).cdc("rollover: 2");
    rig.run_ok();

    m.txn_updates_then_delete(
        "t",
        &[
            (1, "v", "a1"),
            (1, "v", "a2"),
            (1, "v", "a3"),
            (1, "v", "a4"),
            (2, "v", "w1"),
            (2, "v", "w2"),
        ],
        1,
    );
    let killed = rig.run_with_env("RIVET_TEST_PANIC_AT", "cdc_after_checkpoint_before_ack");
    assert!(!killed.status.success(), "the hook must kill the run");
    rig.run_ok();
    load(&rig);
    assert_eq!(
        tie_shape(&db),
        "1\t6",
        "all seven events share one clusterTime and the ordinal ran 0..=6 across the kill"
    );
    let want = m.current_state_i64("t", "v");
    assert!(!want.contains_key(&1), "key 1 ends deleted: {want:?}");
    assert_eq!(want[&2], "w2");
    assert_eq!(clickhouse_rows_mongo_state(&db), want);
}

/// The same transaction, the first run killed after its parts are written and before its checkpoint: the replay stamps the same positions.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_mongo_run_killed_before_its_checkpoint_replays_the_same_tie_in_source_order() {
    require_mongo_cdc_into_clickhouse();
    let mdb = unique_name("chmcdc_replay");
    let m = MongoTest::connect(mongo_rs_port(), &mdb);
    m.create_empty_collection("t");
    m.upsert_set("t", 1, "v", "seed");
    let db = Db::new("rivet_chtest");
    let rig = mongo_cdc_into_clickhouse(&mdb, &db).cdc("rollover: 2");
    rig.run_ok();

    m.txn_updates_then_delete(
        "t",
        &[
            (1, "v", "a1"),
            (1, "v", "a2"),
            (1, "v", "a3"),
            (1, "v", "a4"),
            (2, "v", "w1"),
            (2, "v", "w2"),
        ],
        1,
    );
    let killed = rig.run_with_env("RIVET_TEST_PANIC_AT", "cdc_after_flush_before_ack");
    assert!(!killed.status.success(), "the hook must kill the run");
    rig.run_ok();
    load(&rig);
    assert_eq!(
        tie_shape(&db),
        "1\t6",
        "the replay re-stamps the seven events 0..=6, none twice"
    );
    let want = m.current_state_i64("t", "v");
    assert_eq!(want[&2], "w2");
    assert_eq!(clickhouse_rows_mongo_state(&db), want);
}

/// An update read back after its document was deleted, and updates whose lookup image is the latest state.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_mongo_update_looked_up_after_a_delete_loads_as_deleted() {
    require_mongo_cdc_into_clickhouse();
    let mdb = unique_name("chmcdc_lookup");
    let m = MongoTest::connect(mongo_rs_port(), &mdb);
    m.create_empty_collection("t");
    m.upsert_set("t", 1, "v", "seed");
    m.upsert_set("t", 2, "v", "seed");
    m.upsert_set("t", 3, "v", "seed");
    let db = Db::new("rivet_chtest");
    let rig = mongo_cdc_into_clickhouse(&mdb, &db).cdc("initial: snapshot");
    rig.run_ok();

    m.upsert_set("t", 1, "v", "u1");
    m.upsert_set("t", 1, "v", "u2");
    m.delete_one("t", 1);
    m.upsert_set("t", 2, "v", "u1");
    m.upsert_set("t", 2, "v", "u2");
    m.upsert_set("t", 1, "v", "reborn");
    rig.run_ok();
    load(&rig);
    let want = m.current_state_i64("t", "v");
    assert_eq!(want[&1], "reborn");
    assert_eq!(clickhouse_rows_mongo_state(&db), want);
}

/// One transaction spanning the captured and an uncaptured collection, then more writes.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_mongo_transaction_across_collections_loads_the_captured_one_in_source_order() {
    require_mongo_cdc_into_clickhouse();
    let mdb = unique_name("chmcdc_multi");
    let m = MongoTest::connect(mongo_rs_port(), &mdb);
    m.create_empty_collection("t");
    m.create_empty_collection("u");
    m.upsert_set("t", 1, "v", "seed");
    let db = Db::new("rivet_chtest");
    let rig = mongo_cdc_into_clickhouse(&mdb, &db).cdc("rollover: 2");
    rig.run_ok();

    m.txn_updates_across(&[
        ("t", 1, "v", "a1"),
        ("u", 1, "v", "x1"),
        ("t", 1, "v", "a2"),
        ("u", 1, "v", "x2"),
        ("t", 1, "v", "a3"),
        ("t", 2, "v", "b1"),
    ]);
    for _ in 0..2 {
        kill_after_the_first_ack(&rig);
    }
    rig.run_ok();
    load(&rig);
    let want = m.current_state_i64("t", "v");
    assert_eq!(want[&1], "a3");
    assert_eq!(clickhouse_rows_mongo_state(&db), want);
}

/// Drops `ct` and `ord` from every object of a JSON value, the shape an older rivet wrote.
fn strip_ordinal(v: &mut serde_json::Value) {
    match v {
        serde_json::Value::Object(o) => {
            o.remove("ct");
            o.remove("ord");
            o.values_mut().for_each(strip_ordinal);
        }
        serde_json::Value::Array(a) => a.iter_mut().for_each(strip_ordinal),
        serde_json::Value::Null
        | serde_json::Value::Bool(_)
        | serde_json::Value::Number(_)
        | serde_json::Value::String(_) => {}
    }
}

/// A checkpoint an older rivet wrote (no `ct`, no `ord`) is adopted: the stream continues and loads in source order.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_mongo_checkpoint_from_before_the_ordinal_is_adopted_and_loads_in_source_order() {
    require_mongo_cdc_into_clickhouse();
    let mdb = unique_name("chmcdc_old");
    let m = MongoTest::connect(mongo_rs_port(), &mdb);
    m.create_empty_collection("t");
    m.upsert_set("t", 1, "v", "seed");
    let db = Db::new("rivet_chtest");
    let rig = mongo_cdc_into_clickhouse(&mdb, &db).cdc("initial: snapshot");
    rig.run_ok();
    load(&rig);

    let ckpt = rig.checkpoint();
    let mut doc: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&ckpt).expect("checkpoint")).expect("json");
    strip_ordinal(&mut doc);
    let stripped = doc.to_string();
    assert!(!stripped.contains("\"ord\""), "{stripped}");
    std::fs::write(&ckpt, stripped).expect("rewrite checkpoint");

    m.txn_updates("t", &[(1, "v", "a1"), (1, "v", "a2"), (1, "v", "a3")]);
    rig.run_ok();
    load(&rig);
    assert_eq!(
        clickhouse_rows_mongo_state(&db),
        m.current_state_i64("t", "v"),
        "the adopted stream loads in source order"
    );
}

/// Parts an older rivet stamped with `_data` only are refused before any write, and the printed re-baseline loads the stream equal to the source.
#[test]
#[ignore = "live: requires clickhouse + fake-gcs + mongo-rs + RIVET_LEASE_CARRIER_BIN"]
fn a_mongo_stream_staged_by_an_older_rivet_is_refused_before_any_write_and_the_remedy_loads_it() {
    require_mongo_cdc_into_clickhouse();
    let mdb = unique_name("chmcdc_legacy");
    let m = MongoTest::connect(mongo_rs_port(), &mdb);
    m.create_empty_collection("t");
    for id in 1..=3 {
        m.upsert_set("t", id, "v", &format!("seed{id}"));
    }
    let db = Db::new("rivet_chtest");
    let prefix = unique_name("chmcdc");
    let load_line = load_line(CLICKHOUSE_HTTP_URL.get(), &db, "").replace("pk: [id]", "pk: [_id]");
    let mut rig = mongo_cdc_into_clickhouse_at(&mdb, &db, &prefix).cdc("initial: snapshot");
    rig.rebuilt(Rig::clear_top_lines);
    rig.config_path();
    let Some(old) = rig.as_lease_carrier() else {
        return;
    };
    old.run_ok();
    rig.set_top_line(&load_line);
    rig.run_ok();

    let refused = rig.load_args_env(&[], &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
    assert_refused(
        &refused,
        Refused::by_code("RIVET_LOAD_CDC_POSITION_UNORDERABLE", 5),
    );
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&refused.stdout),
        String::from_utf8_lossy(&refused.stderr)
    );
    assert!(
        said.contains(REBASELINE_REMEDY)
            && said.contains("Nothing was written and no table was created"),
        "the refusal names the remedy and the untouched warehouse:\n{said}"
    );
    assert_eq!(
        ch(&format!(
            "SELECT count() FROM system.tables WHERE database = '{}' AND name IN ('t', 't__changes') FORMAT TSV",
            db.0
        )),
        "0",
        "the refusal comes before any table is created"
    );

    let _ = std::fs::remove_file(rig.checkpoint());
    assert!(fake_gcs_delete_prefix(BUCKET, &prefix) > 0);
    assert!(clear_cdc_snapshot(&rig.config_path(), rig.export_name(), &prefix) > 0);
    rig.run_ok();
    load(&rig);
    assert_eq!(
        clickhouse_rows_mongo_state(&db),
        m.current_state_i64("t", "v"),
        "the remedy loads the stream equal to the source"
    );
    assert_eq!(
        ch(&format!(
            "SELECT count(), countIf(JSONHas(__pos, 'ct')) FROM {}.t__changes FORMAT TSV",
            db.0
        )),
        "3\t3",
        "every row of the re-baselined stream carries the clusterTime"
    );
}

/// A re-snapshot after a stream, loaded over the log that still holds the stream: refused with the log untouched; after the printed TRUNCATE the view is the source.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_mongo_re_snapshot_over_a_log_holding_the_stream_is_refused_until_truncated() {
    require_mongo_cdc_into_clickhouse();
    let mdb = unique_name("chmcdc_resnap");
    let m = MongoTest::connect(mongo_rs_port(), &mdb);
    m.create_empty_collection("t");
    for i in 1..=3 {
        m.upsert_set("t", i, "v", "seed");
    }
    let db = Db::new("rivet_chtest");
    let prefix = unique_name("chmcdc_resnap");
    let rig = mongo_cdc_into_clickhouse_at(&mdb, &db, &prefix).cdc("initial: snapshot");
    rig.run_ok();
    load(&rig);
    m.upsert_set("t", 1, "v", "stream");
    rig.run_ok();
    load(&rig);
    let streamed = clickhouse_rows_mongo_state(&db);
    assert_eq!(streamed[&1], "stream");
    m.upsert_set("t", 1, "v", "resnap");
    std::fs::remove_file(rig.checkpoint()).expect("the checkpoint the first run wrote");
    fake_gcs_delete_prefix(BUCKET, &prefix);
    assert!(
        clear_cdc_snapshot(
            &rig.config_path(),
            rig.export_name(),
            &format!("{BUCKET}/{prefix}")
        ) > 0,
        "fixture: the export had a `cdc_snapshot` row to clear"
    );
    rig.run_ok();
    let refused = rig.load_args_env(&[], &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
    assert_refused(
        &refused,
        Refused::by_code("RIVET_LOAD_REBASELINE_OVER_CHANGES", 5),
    );
    assert_eq!(
        clickhouse_rows_mongo_state(&db),
        streamed,
        "the refused load changed nothing"
    );
    ch(&format!("TRUNCATE TABLE {}.t__changes", db.0));
    load(&rig);
    let want = m.current_state_i64("t", "v");
    assert_eq!(want[&1], "resnap");
    assert_eq!(
        clickhouse_rows_mongo_state(&db),
        want,
        "the view is the re-snapshot"
    );
}

/// The source side of a re-baseline cell: SQL on the source, its `(id, v)` rows, a wait for capture, and the incident that loses the log.
struct RebaselineSource<'a> {
    table: String,
    view: String,
    rig: Rig,
    exec: &'a dyn Fn(&str),
    rows: &'a dyn Fn() -> Vec<(i64, i64)>,
    settle: &'a dyn Fn(i64),
    lose_log: &'a dyn Fn(),
}

/// The `TRUNCATE TABLE ...` statement a refusal printed, without its `;`.
pub(crate) fn printed_truncate(out: &std::process::Output) -> String {
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let at = said
        .find("TRUNCATE TABLE ")
        .unwrap_or_else(|| panic!("the refusal prints the TRUNCATE:\n{said}"));
    said[at..].split(';').next().expect("statement").to_string()
}

/// A key deleted while the log was lost: the re-baseline is refused over the old log, and after the printed TRUNCATE the view is the source.
fn a_re_baseline_after_a_lost_log_loads_only_after_the_printed_truncate(
    src: RebaselineSource<'_>,
    prefix: &str,
) {
    let view = &src.view;
    let t = &src.table;
    src.rig.run_ok();
    load(&src.rig);
    clickhouse_rows_match_source(view, (src.rows)(), "");
    (src.exec)(&format!("UPDATE {t} SET v = 10 WHERE id = 1"));
    (src.settle)(5);
    src.rig.run_ok();
    load(&src.rig);
    clickhouse_rows_match_source(view, (src.rows)(), "");
    let streamed = clickhouse_rows(&format!(
        "SELECT id, v FROM {view} WHERE NOT __is_deleted ORDER BY id FORMAT TSV"
    ));

    (src.lose_log)();
    (src.exec)(&format!("UPDATE {t} SET v = 20 WHERE id = 1"));
    (src.exec)(&format!("DELETE FROM {t} WHERE id = 2"));
    (src.exec)(&format!("INSERT INTO {t} (id, v) VALUES (4, 4)"));
    (src.settle)(9);
    let _ = std::fs::remove_file(src.rig.checkpoint());
    assert!(fake_gcs_delete_prefix(BUCKET, prefix) > 0);
    assert!(
        clear_cdc_snapshot(
            &src.rig.config_path(),
            src.rig.export_name(),
            &format!("{BUCKET}/{prefix}")
        ) > 0,
        "fixture: the export had a `cdc_snapshot` row to clear"
    );
    src.rig.run_ok();

    let refused = src
        .rig
        .load_args_env(&[], &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
    assert_refused(
        &refused,
        Refused::by_code("RIVET_LOAD_REBASELINE_OVER_CHANGES", 5),
    );
    assert_eq!(
        clickhouse_rows(&format!(
            "SELECT id, v FROM {view} WHERE NOT __is_deleted ORDER BY id FORMAT TSV"
        )),
        streamed,
        "the refused load changed nothing"
    );
    ch(&printed_truncate(&refused));
    load(&src.rig);
    let want = (src.rows)();
    assert_eq!(want, vec![(1, 20), (3, 3), (4, 4)]);
    clickhouse_rows_match_source(view, want, "");
}

/// MySQL: the re-baseline anchors past a delete it never streams; the load waits for the printed TRUNCATE.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_mysql_re_baseline_after_a_lost_log_loads_only_after_the_printed_truncate() {
    let (_clickhouse, gcs, _mysql_cdc) = needs::<(ClickHouse, FakeGcs, MysqlCdc)>();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _guard) = seeded("rivet_ch_rebase", 3);
    let db = Db::new("rivet_chtest");
    let prefix = unique_name("chrebase");
    let rig = into_clickhouse(Rig::mysql_cdc(&tbl), &db).dest_gcs(BUCKET, &prefix, &gcs.url());
    a_re_baseline_after_a_lost_log_loads_only_after_the_printed_truncate(
        RebaselineSource {
            table: tbl.clone(),
            view: format!("{}.{tbl}", db.0),
            rig,
            exec: &|sql| conn().query_drop(sql).expect("source change"),
            rows: &|| source_rows(&tbl),
            settle: &|_| {},
            lose_log: &|| {},
        },
        &prefix,
    );
}

/// PostgreSQL: the slot is dropped, a key is deleted while it is gone, and the re-baseline loads after the printed TRUNCATE.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_postgres_re_baseline_after_a_dropped_slot_loads_only_after_the_printed_truncate() {
    let (_clickhouse, gcs, _pg_cdc) = needs::<(ClickHouse, FakeGcs, PostgresCdc)>();
    ensure_gcs_bucket(BUCKET);
    let tbl = unique_name("rivet_ch_pgrebase");
    let slot = unique_name("rivet_ch_slot");
    let _slot = Slot::new(slot.clone());
    let pg = || postgres::Client::connect(postgres_cdc_url(), postgres::NoTls).expect("pg");
    pg().batch_execute(&format!(
        "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v BIGINT); \
         INSERT INTO {tbl} SELECT g, g FROM generate_series(1, 3) g"
    ))
    .expect("seed");
    let _tbl = PgTable::adopt_on(postgres_cdc_url(), tbl.clone());
    let db = Db::new("rivet_chtest");
    let prefix = unique_name("chrebase");
    let rig = into_clickhouse(Rig::pg_cdc(&tbl, &slot), &db).dest_gcs(BUCKET, &prefix, &gcs.url());
    a_re_baseline_after_a_lost_log_loads_only_after_the_printed_truncate(
        RebaselineSource {
            table: tbl.clone(),
            view: format!("{}.{tbl}", db.0),
            rig,
            exec: &|sql| pg().batch_execute(sql).expect("source change"),
            rows: &|| pg_rows(&mut pg(), &tbl),
            settle: &|_| {},
            lose_log: &|| {
                pg().execute("SELECT pg_drop_replication_slot($1)", &[&slot])
                    .expect("drop the slot");
            },
        },
        &prefix,
    );
}

/// A stored generated column keeps its value in every inserted, updated and deleted row, as a plain column and as the key; over the slot rivet makes and a `test_decoding` one.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_postgres_stored_generated_column_loads_as_the_source_has_it() {
    let (_clickhouse, _gcs, _pg_cdc) = needs::<(ClickHouse, FakeGcs, PostgresCdc)>();
    ensure_gcs_bucket(BUCKET);
    for text in [false, true] {
        for key in ["id", "x"] {
            a_stored_generated_column_loads(text, key);
        }
    }
}

/// The body of the cell above for a table keyed by `key`, on a slot made here as a text one or by the first run.
fn a_stored_generated_column_loads(text: bool, key: &str) {
    let db = Db::new("rivet_chtest");
    let line = load_line(CLICKHOUSE_HTTP_URL.get(), &db, "").replace("[id]", &format!("[{key}]"));
    let cols = format!(
        "id BIGINT NOT NULL, v BIGINT, x BIGINT GENERATED ALWAYS AS (id * 100) STORED, \
         s BIGINT GENERATED ALWAYS AS (v + 1) STORED, PRIMARY KEY ({key})"
    );
    let shape = |r: Rig, _: &str| staged_at(r, &unique_name("chgen")).top_line(&line);
    let made = CdcScenario::pg_with("rivet_ch_pggen", &cols, shape);
    let mut scn = if text {
        made.on_text_slot()
    } else {
        made.without_slot().0
    };
    scn.insert_together(&[1, 2, 3]);
    scn.rig.run_ok();
    load(&scn.rig);
    scn.update(1);
    scn.insert(4);
    scn.delete(3);
    scn.rig.run_ok();
    load(&scn.rig);
    let row = "concat_ws(' ', id::text, v::text, x::text, s::text)";
    let source: String = postgres::Client::connect(postgres_cdc_url(), postgres::NoTls)
        .expect("pg")
        .query_one(
            &format!(
                "SELECT string_agg({row}, ', ' ORDER BY id) FROM {}",
                scn.table
            ),
            &[],
        )
        .expect("read source")
        .get(0);
    let view = format!("{}.{}", db.0, scn.table);
    let live = ch(&format!(
        "SELECT concat_ws(' ', toString(id), ifNull(toString(v), 'NULL'), ifNull(toString(x), 'NULL'), \
                ifNull(toString(s), 'NULL')) FROM {view} WHERE NOT __is_deleted ORDER BY id FORMAT TSVRaw"
    ));
    let live = live.lines().collect::<Vec<_>>().join(", ");
    assert_eq!(live, source, "text slot {text}, key {key}");
    let gone = ch(&format!(
        "SELECT {key} FROM {view} WHERE __is_deleted FORMAT TSV"
    ));
    assert_eq!(gone, if key == "x" { "300" } else { "3" });
}

/// A PostgreSQL unresolved-label refusal on a warehouse-loaded stream: the printed remedy followed literally, truncate included, loads the source; without the truncate the load is refused. Over both slot kinds.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_postgres_unresolved_label_refusal_remedy_loads_after_the_changes_truncate() {
    let (_clickhouse, gcs, _pg_cdc) = needs::<(ClickHouse, FakeGcs, PostgresCdc)>();
    ensure_gcs_bucket(BUCKET);
    for make_slot in SLOT_KINDS {
        an_unresolved_label_remedy_loads_after_the_changes_truncate(make_slot, &gcs.url());
    }
}

/// The body of the cell above on a stream whose slot `make_slot` makes.
fn an_unresolved_label_remedy_loads_after_the_changes_truncate(
    make_slot: fn(&mut postgres::Client, &str, &[&str]),
    gcs: &str,
) {
    let tbl = unique_name("rivet_ch_pglabel");
    let slot = unique_name("rivet_ch_label_slot");
    let dom = unique_name("rivet_ch_dom");
    let _slot = Slot::new(slot.clone());
    let pg = || postgres::Client::connect(postgres_cdc_url(), postgres::NoTls).expect("pg");
    pg().batch_execute(&format!(
        "CREATE DOMAIN {dom} AS text[]; \
         CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v BIGINT, m {dom}); \
         ALTER TABLE {tbl} REPLICA IDENTITY FULL; \
         INSERT INTO {tbl} SELECT g, g, ARRAY['a'] FROM generate_series(1, 3) g"
    ))
    .expect("seed");
    let _tbl = PgTable::adopt_on(postgres_cdc_url(), tbl.clone());
    make_slot(&mut pg(), &slot, &[&tbl]);
    let db = Db::new("rivet_chtest");
    let prefix = unique_name("chlabel");
    let ckpts = tempfile::tempdir().expect("checkpoint dir");
    let ckpt = ckpts.path().join("cdc.ckpt");
    let rig = into_clickhouse(Rig::pg_cdc(&tbl, &slot).checkpoint_path(ckpt.clone()), &db)
        .dest_gcs(BUCKET, &prefix, gcs);
    let view = format!("{}.{tbl}", db.0);
    rig.run_ok();
    load(&rig);
    clickhouse_rows_match_source(&view, pg_rows(&mut pg(), &tbl), "");
    pg().batch_execute(&format!("UPDATE {tbl} SET v = 10 WHERE id = 1"))
        .expect("a streamed change");
    rig.run_ok();
    load(&rig);
    clickhouse_rows_match_source(&view, pg_rows(&mut pg(), &tbl), "");

    pg().batch_execute(&format!(
        "INSERT INTO {tbl} VALUES (4, 4, ARRAY['b']); \
         ALTER TABLE {tbl} ALTER m TYPE text[]; DROP DOMAIN {dom}; \
         INSERT INTO {tbl} VALUES (5, 5, ARRAY['c'])"
    ))
    .expect("drop the type under the open slot");
    let refused = rig.run();
    let said = String::from_utf8_lossy(&refused.stderr).to_string();
    assert_eq!(refused.status.code(), Some(5), "{said}");
    assert!(
        said.contains("RIVET_SOURCE_CDC_CELL_UNSUPPORTED")
            && said.contains("truncate its `<table>__changes` table"),
        "the refusal names the changes truncate: {said}"
    );

    pg().execute("SELECT pg_drop_replication_slot($1)", &[&slot])
        .expect("remedy 1: drop the slot");
    assert!(
        said.contains("delete the checkpoint file if there is one"),
        "the refusal names the checkpoint file: {said}"
    );
    std::fs::remove_file(&ckpt).expect("the checkpoint file");
    assert!(
        rig.empty_fake_gcs_destination() > 0,
        "remedy 2: the destination files"
    );
    assert!(
        clear_cdc_snapshot(
            &rig.config_path(),
            rig.export_name(),
            &format!("{BUCKET}/{prefix}")
        ) > 0,
        "remedy 3: the export had `cdc_snapshot` rows to clear"
    );
    rig.run_ok();
    let untruncated = rig.load_args_env(&[], &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
    assert_refused(
        &untruncated,
        Refused::by_code("RIVET_LOAD_REBASELINE_OVER_CHANGES", 5),
    );
    ch(&format!("TRUNCATE TABLE {view}__changes"));
    load(&rig);
    let want = pg_rows(&mut pg(), &tbl);
    assert_eq!(want.len(), 5);
    clickhouse_rows_match_source(&view, want, "");
}

/// SQL Server: the re-baseline anchors past a delete it never streams; the load waits for the printed TRUNCATE.
#[test]
#[ignore = "live: requires clickhouse + fake-gcs + mssql-cdc with SQL Server Agent"]
fn a_sql_server_re_baseline_after_a_lost_log_loads_only_after_the_printed_truncate() {
    let (_clickhouse, gcs, _mssql_cdc) = needs::<(ClickHouse, FakeGcs, InTurn<MssqlCdc>)>();
    ensure_gcs_bucket(BUCKET);
    let table = unique_name("rivet_ch_msrebase");
    let ci = format!("dbo_{table}");
    mssql_cdc_drop_table(&format!("dbo.{table}"));
    mssql_cdc_exec(&format!(
        "CREATE TABLE dbo.{table}(id BIGINT PRIMARY KEY, v BIGINT)"
    ));
    enable_cdc(&table, &ci);
    let _guard = MssqlCdcTable {
        table: table.clone(),
        ci: ci.clone(),
    };
    mssql_cdc_exec(&format!("INSERT INTO dbo.{table} VALUES (1,1),(2,2),(3,3)"));
    wait_for_capture(&ci, 3);
    let db = Db::new("rivet_chtest");
    let prefix = unique_name("chrebase");
    let rig = into_clickhouse(Rig::mssql_cdc(&table, &ci).cdc("until_current: true"), &db)
        .dest_gcs(BUCKET, &prefix, &gcs.url());
    a_re_baseline_after_a_lost_log_loads_only_after_the_printed_truncate(
        RebaselineSource {
            table: table.clone(),
            view: format!("{}.{table}", db.0),
            rig,
            exec: &|sql| mssql_cdc_exec(&sql.replace(&table, &format!("dbo.{table}"))),
            rows: &|| {
                pairs(
                    &mssql_cdc_query_strings(&format!(
                        "SELECT CONCAT(id, CHAR(9), v) FROM dbo.{table} ORDER BY id"
                    ))
                    .join("\n"),
                )
            },
            settle: &|n| wait_for_capture(&ci, n),
            lose_log: &|| {},
        },
        &prefix,
    );
}

fn require_mongo_shard_into_clickhouse() {
    let (_clickhouse, _gcs, _mongos) = needs::<(ClickHouse, FakeGcs, MongoShard)>();
    ensure_gcs_bucket(BUCKET);
    let server = MongoTest::connect(mongo_shard_port(), "admin");
    assert!(server.is_mongos(), "the shard stand answers through mongos");
    println!("mongo-server: {} sharded", server.server_version());
}

/// A two-shard cluster whose chunks move through the whole run, killed three times at three points: ClickHouse equals Mongo.
#[test]
#[ignore = "live: requires clickhouse + fake-gcs + mongo shard cluster"]
fn a_sharded_mongo_stream_with_chunks_moving_and_runs_killed_loads_into_clickhouse_as_the_source() {
    require_mongo_shard_into_clickhouse();
    let mdb = unique_name("chmshard");
    let _drop = MongoDbGuard {
        port: mongo_shard_port(),
        db: mdb.clone(),
    };
    let m = MongoTest::connect(mongo_shard_port(), &mdb);
    m.shard_collection("t", &SHARD_SPLITS);
    for id in 1..=SHARD_DOCS {
        m.upsert_set("t", id, "v", "seed");
    }
    let db = Db::new("rivet_chtest");
    let rig = mongo_cdc_into_clickhouse_on(mongo_shard_port(), &mdb, &db, &unique_name("chmshard"))
        .cdc("initial: snapshot")
        .cdc("rollover: 2");
    let doctor = rig.cli(&["doctor"]);
    let said = String::from_utf8_lossy(&doctor.stdout);
    assert!(
        doctor.status.success() && said.contains("sharded cluster through mongos"),
        "doctor must pass the cluster the stream reads: {said}"
    );
    rig.run_ok();

    let mover = ChunkMover::start(mongo_shard_port(), &mdb, "t", vec![5, 25, 45]);
    for round in 0..4 {
        m.shard_round("t", round);
    }
    let killed = rig.run_with_env("RIVET_TEST_PANIC_AT", "cdc_after_checkpoint_before_ack");
    assert!(!killed.status.success(), "the hook must kill the run");
    for round in 4..8 {
        m.shard_round("t", round);
    }
    let killed = rig.run_with_env("RIVET_TEST_PANIC_AT", "cdc_after_flush_before_ack");
    assert!(!killed.status.success(), "the hook must kill the run");
    for round in 8..12 {
        m.shard_round("t", round);
    }
    kill_after_the_first_ack(&rig);
    for round in 12..14 {
        m.shard_round("t", round);
    }
    let (moved, refused) = mover.stop();
    rig.run_ok();
    load(&rig);

    let want = m.current_state_i64("t", "v");
    let got = clickhouse_rows_mongo_state(&db);
    let distinct = ch(&format!(
        "SELECT uniqExact(_id) FROM {}.t WHERE NOT __is_deleted FORMAT TSV",
        db.0
    ));
    let changes = ch(&format!(
        "SELECT count(), uniqExact(__ver), uniqExact(JSONExtractUInt(__pos, 'ct')), max(JSONExtractUInt(__pos, 'ord')) \
         FROM {}.t__changes WHERE __op IS NOT NULL FORMAT TSV",
        db.0
    ));
    println!(
        "shard-cell: moves accepted {moved} refused {refused}; source rows {}; view rows {}; distinct ids {distinct}; changes/versions/clusterTimes/max-ordinal {changes}",
        want.len(),
        got.len()
    );
    assert_eq!(
        got, want,
        "the view equals the source: count, ids and values"
    );
    assert_eq!(distinct, want.len().to_string(), "one live row per id");
    let cols: Vec<&str> = changes.split('\t').collect();
    assert_eq!(
        cols[0], cols[1],
        "every change carries its own version: {changes}"
    );
    assert!(
        cols[2].parse::<u64>().unwrap() < cols[0].parse::<u64>().unwrap(),
        "transactions put several changes under one clusterTime: {changes}"
    );
}

/// Each run on a sharded cluster delivers every write committed before it started, graded after every run.
#[test]
#[ignore = "live: requires clickhouse + fake-gcs + mongo shard cluster"]
fn a_sharded_mongo_run_delivers_every_write_committed_before_it_started() {
    require_mongo_shard_into_clickhouse();
    let mdb = unique_name("chmshard_each");
    let _drop = MongoDbGuard {
        port: mongo_shard_port(),
        db: mdb.clone(),
    };
    let m = MongoTest::connect(mongo_shard_port(), &mdb);
    m.shard_collection("t", &SHARD_SPLITS);
    for id in 1..=SHARD_DOCS {
        m.upsert_set("t", id, "v", "seed");
    }
    let db = Db::new("rivet_chtest");
    let rig = mongo_cdc_into_clickhouse_on(mongo_shard_port(), &mdb, &db, &unique_name("chmshard"))
        .cdc("initial: snapshot");
    rig.run_ok();
    for round in 0..4 {
        m.shard_round("t", round);
        rig.run_ok();
    }
    load(&rig);
    assert_eq!(
        clickhouse_rows_mongo_state(&db),
        m.current_state_i64("t", "v")
    );
}

/// A naive MySQL `DATETIME(6)` source with ids 1 and 2 on the CDC stand.
fn naive_mysql(prefix: &str) -> (String, Table) {
    let tbl = unique_name(prefix);
    conn()
        .query_drop(format!(
            "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, ts DATETIME(6)); \
             INSERT INTO {tbl} VALUES (1, '2024-01-01 00:00:00'), (2, '2024-06-30 23:30:15.5')"
        ))
        .expect("seed");
    let guard = Table(tbl.clone());
    (tbl, guard)
}

const NAIVE_AS_WRITTEN: &str =
    "2024-01-01 00:00:00.000000\t2024-01-01\n2024-06-30 23:30:15.500000\t2024-06-30";

/// A naive source timestamp reads back as written on a server in Asia/Tokyo, full and CDC.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_naive_timestamp_reads_back_as_written_on_a_server_in_another_zone() {
    let (clickhouse, _gcs, _mysql_cdc) = needs::<(ClickHouseTz, FakeGcs, MysqlCdc)>();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _guard) = naive_mysql("rivet_ch_tz");
    for (leg, rig) in [
        ("full", Rig::mysql_cdc(&tbl).into_full_batch()),
        ("cdc", Rig::mysql_cdc(&tbl).cdc("initial: snapshot")),
    ] {
        let db = Db::on(&clickhouse.url(), "rivet_chtz");
        let rig = batch_into_clickhouse(rig, &db);
        rig.run_ok();
        load(&rig);
        let got = clickhouse_rows_tsv_at(
            &clickhouse.url(),
            &format!(
                "SELECT toString(ts), toString(toDate(ts)) FROM {}.{tbl} \
                 WHERE id IN (1, 2) ORDER BY id FORMAT TSV",
                db.0
            ),
        );
        assert_eq!(got, NAIVE_AS_WRITTEN, "{leg} load on an Asia/Tokyo server");
    }
}

/// A zone-less change log keeps loading with a warning naming the ALTER that fixes it.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_zone_less_change_log_keeps_loading_and_its_warning_names_the_remedy() {
    let (clickhouse, _gcs, _mysql_cdc) = needs::<(ClickHouseTz, FakeGcs, MysqlCdc)>();
    let clickhouse_url = clickhouse.url();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _guard) = naive_mysql("rivet_ch_tzold");
    let db = Db::on(&clickhouse_url, "rivet_chtz");
    let rig = into_clickhouse(Rig::mysql_cdc(&tbl), &db);
    rig.run_ok();
    load(&rig);
    let changes = format!("{}.{tbl}__changes", db.0);
    ch_at(
        &clickhouse_url,
        &format!("ALTER TABLE {changes} MODIFY COLUMN ts Nullable(DateTime64(6))"),
    );

    conn()
        .query_drop(format!(
            "INSERT INTO {tbl} VALUES (3, '2024-12-31 23:59:59.25')"
        ))
        .expect("insert");
    rig.run_ok();
    let rig = rig.no_oracle(
        "the cell altered the log's ts to the zone-less type the ledger no longer declares",
    );
    let out = rig.load_args_env(&[], &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success(),
        "a zone-less change log must keep loading:\n{err}"
    );
    assert!(
        err.contains("is Nullable(DateTime64(6))")
            && err.contains("MODIFY COLUMN `ts` Nullable(DateTime64(6, 'UTC'))"),
        "the load must warn and name the ALTER:\n{err}"
    );
    let view = format!("{}.{tbl}", db.0);
    assert_eq!(
        clickhouse_rows_tsv_at(
            &clickhouse_url,
            &format!("SELECT toUnixTimestamp64Micro(ts) FROM {view} ORDER BY id FORMAT TSV"),
        ),
        "1704067200000000\n1719790215500000\n1735689599250000",
        "every row holds the instant of its wall clock read as UTC"
    );

    ch_at(
        &clickhouse_url,
        &format!("ALTER TABLE {changes} MODIFY COLUMN `ts` Nullable(DateTime64(6, 'UTC'))"),
    );
    assert_eq!(
        clickhouse_rows_tsv_at(
            &clickhouse_url,
            &format!(
                "SELECT toString(ts), toString(toDate(ts)) FROM {view} WHERE id IN (1, 2) \
                 ORDER BY id FORMAT TSV"
            ),
        ),
        NAIVE_AS_WRITTEN,
        "the named ALTER makes the log read as written"
    );
}

/// A ClickHouse load over `https://` to a server whose certificate a private CA signed: refused
/// with the TLS cause until `load.ca_file` names that CA, then the rows land and read back.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_load_over_https_trusts_a_private_ca_only_through_ca_file() {
    let (_clickhouse, gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    ensure_gcs_bucket(BUCKET);
    let (tbl, _t, mut c) = pg_batch_seeded("rivet_ch_https", 3);
    let db = Db::new("rivet_chtest");
    let prefix = unique_name("chhttps");
    let ca = concat!(env!("CARGO_MANIFEST_DIR"), "/dev/clickhouse/tls/ca.pem");
    let over_https = |extra: &str| {
        Rig::pg_batch(&tbl)
            .mode("full")
            .dest_gcs(BUCKET, &prefix, &gcs.url())
            .top_line(&format!(
                "load: {{ target: clickhouse, url: \"{CLICKHOUSE_HTTPS_URL}\", database: {}, \
                 user: {CLICKHOUSE_USER}, password_env: {PASSWORD_ENV}, pk: [id]{extra} }}",
                db.0
            ))
    };
    let untrusted = over_https("");
    untrusted.run_ok();
    let out = untrusted.load_args_env(&[], &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success() && stderr.contains("certificate"),
        "a server certificate no trusted root signed is refused by its TLS cause: {:?}\n{stderr}",
        out.status.code()
    );
    assert_eq!(
        ch(&format!("EXISTS TABLE {}.{tbl}", db.0)),
        "0",
        "nothing landed over the untrusted connection"
    );

    let trusted = over_https(&format!(", ca_file: \"{ca}\""));
    trusted.run_ok();
    trusted.load_ok(&[], &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
    assert_eq!(
        clickhouse_rows(&format!(
            "SELECT id, v FROM {}.{tbl} ORDER BY id FORMAT TSV",
            db.0
        )),
        pg_rows(&mut c, &tbl),
        "the rows read back over HTTP equal the source"
    );
}

const OID_HEX: &str = "65a1b2c3d4e5f60718293a4b";
const MIXED_IDS: Refused<'_> = Refused::by_code("RIVET_SOURCE_ID_TYPES_MIXED", 5);

/// The `v` of every live document in the ClickHouse view of `t`, sorted.
fn clickhouse_live_values(db: &Db) -> Vec<String> {
    ch(&format!(
        "SELECT JSONExtractString(toString(document), 'v') AS v \
         FROM {}.t WHERE NOT __is_deleted ORDER BY v FORMAT TSV",
        db.0
    ))
    .lines()
    .map(str::to_string)
    .collect()
}

/// `rivet load` of the rig, raw, with the ClickHouse password in its environment.
fn load_raw(rig: &Rig) -> std::process::Output {
    rig.load_args_env(&[], &[(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())])
}

/// Rewrite the rig's checkpoint file through `edit`.
fn edit_checkpoint(rig: &Rig, edit: impl FnOnce(&mut serde_json::Value)) {
    let path = rig.checkpoint();
    let mut v: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&path).expect("read checkpoint"))
            .expect("checkpoint json");
    edit(&mut v);
    std::fs::write(&path, serde_json::to_vec(&v).expect("encode")).expect("write checkpoint");
}

/// Ids that differ only by BSON type stay apart from the baseline through updates, deletes and new types: the view holds every live document.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyed_mongo_cdc_stream_over_mixed_id_types_delivers_every_document() {
    mixed_id_stream_delivers_every_document(PK_EXPLICIT);
}

/// A load that leaves `pk` at its default tells ids of several BSON types apart, as an explicit `pk: [_id]` does.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_default_pk_mongo_cdc_stream_over_mixed_id_types_delivers_every_document() {
    mixed_id_stream_delivers_every_document(PK_DEFAULT);
}

/// The body of the cell above for a `load:` block spelling its `pk` as `pk_clause`.
fn mixed_id_stream_delivers_every_document(pk_clause: &str) {
    use mongodb::bson::{Bson, doc, oid::ObjectId};
    require_mongo_cdc_into_clickhouse();
    let mdb = unique_name("chmcdc_idtype");
    let m = MongoTest::connect(mongo_rs_port(), &mdb);
    m.create_empty_collection("t");
    let oid = ObjectId::parse_str(OID_HEX).expect("object id");
    m.insert_many(
        "t",
        vec![
            doc! { "_id": 1i32, "v": "snap-int-1" },
            doc! { "_id": "1", "v": "snap-str-1" },
            doc! { "_id": oid, "v": "snap-oid" },
            doc! { "_id": OID_HEX, "v": "snap-hex" },
        ],
    );
    let db = Db::new("rivet_chtest");
    let rig = mongo_cdc_into_clickhouse_keyed(&mdb, &db, pk_clause).cdc("initial: snapshot");
    rig.run_ok();
    load(&rig);
    assert_eq!(clickhouse_live_values(&db), m.string_values("t", "v"));

    m.delete_bson_id("t", Bson::Int32(1));
    m.delete_bson_id("t", Bson::String(OID_HEX.to_string()));
    m.append_one("t", true, "new-bool");
    m.append_one("t", "true", "new-str-true");
    rig.run_ok();
    load(&rig);
    assert_eq!(
        clickhouse_live_values(&db),
        ["new-bool", "new-str-true", "snap-oid", "snap-str-1"]
    );
    assert_eq!(clickhouse_live_values(&db), m.string_values("t", "v"));
    assert_eq!(
        clickhouse_rows_tsv(&format!(
            "SELECT _id, _id_type, __is_deleted FROM {}.t ORDER BY _id, _id_type FORMAT TSV",
            db.0
        )),
        format!(
            "1\tnumber\t1\n1\tstring\t0\n{OID_HEX}\tobjectId\t0\n{OID_HEX}\tstring\t1\n\
             true\tbool\t0\ntrue\tstring\t0"
        )
    );
}

/// A collection that holds both end keys of the BSON order holds every type between them: each document keeps its row, and a delete of one leaves the other.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyed_mongo_cdc_stream_between_the_end_keys_delivers_every_document() {
    use mongodb::bson::Bson;
    require_mongo_cdc_into_clickhouse();
    let mdb = unique_name("chmcdc_idends");
    let m = MongoTest::connect(mongo_rs_port(), &mdb);
    m.drop_collection("t");
    m.append_one("t", Bson::MinKey, "first");
    m.append_one("t", 7i32, "int-7");
    m.append_one("t", "7", "str-7");
    m.append_one("t", Bson::MaxKey, "last");
    let db = Db::new("rivet_chtest");
    let rig = mongo_cdc_into_clickhouse_keyed(&mdb, &db, PK_DEFAULT).cdc("initial: snapshot");
    rig.run_ok();
    load(&rig);
    assert_eq!(clickhouse_live_values(&db), m.string_values("t", "v"));
    assert_eq!(
        clickhouse_rows_tsv(&format!(
            "SELECT _id_type FROM {}.t ORDER BY _id_type FORMAT TSV",
            db.0
        )),
        "maxKey\nminKey\nnumber\nstring"
    );
    m.delete_bson_id("t", Bson::Int32(7));
    rig.run_ok();
    load(&rig);
    assert_eq!(clickhouse_live_values(&db), ["first", "last", "str-7"]);
    for id in [Bson::MinKey, Bson::MaxKey, Bson::String("7".into())] {
        m.delete_bson_id("t", id);
    }
    rig.run_ok();
    load(&rig);
    assert_eq!(clickhouse_live_values(&db), Vec::<String>::new());
}

/// A document replaced with its `_id` written another way, int 1 as double 1.0, is one document: the old text leaves the view, and a later update and delete reach the row.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_mongo_id_written_another_way_leaves_no_second_row() {
    use mongodb::bson::{Bson, doc};
    require_mongo_cdc_into_clickhouse();
    for mixed in [false, true] {
        let mdb = unique_name("chmcdc_idspell");
        let m = MongoTest::connect(mongo_rs_port(), &mdb);
        m.drop_collection("t");
        m.append_one("t", 1i32, "int-1");
        m.append_one("t", 2i32, "int-2");
        if mixed {
            m.append_one("t", "1", "str-1");
        }
        let db = Db::new("rivet_chtest");
        let rig = mongo_cdc_into_clickhouse_keyed(&mdb, &db, PK_DEFAULT).cdc("initial: snapshot");
        let same = |step: &str| {
            rig.run_ok();
            load(&rig);
            let (seen, want) = (clickhouse_live_values(&db), m.string_values("t", "v"));
            assert_eq!(seen, want, "{step}, mixed: {mixed}");
        };
        same("baseline");
        m.replace_bson_id("t", Bson::Int32(1), doc! { "_id": 1.0, "v": "double-1" });
        same("replaced");
        m.upsert_set("t", 1, "v", "double-1-set");
        m.replace_bson_id("t", Bson::Int32(2), doc! { "_id": 2.0, "v": "double-2" });
        m.upsert_set("t", 2, "v", "double-2-set");
        same("updated");
        m.delete_bson_id("t", Bson::Int32(1));
        same("deleted");
        assert_eq!(
            clickhouse_rows_tsv(&format!(
                "SELECT count() FROM {}.t WHERE NOT __is_deleted",
                db.0
            )),
            m.count("t").to_string()
        );
    }
}

/// A collection that loses one `_id` type, then every document, and is filled again loads each time under one recorded `_id` type.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_mixed_mongo_collection_that_narrows_keeps_its_id_label_and_loads() {
    use mongodb::bson::Bson;
    require_mongo_cdc_into_clickhouse();
    let mdb = unique_name("chmcdc_idnarrow");
    let m = MongoTest::connect(mongo_rs_port(), &mdb);
    m.drop_collection("t");
    m.append_one("t", 1i32, "int-1");
    m.append_one("t", "1", "str-1");
    let db = Db::new("rivet_chtest");
    let rig = mongo_cdc_into_clickhouse_keyed(&mdb, &db, PK_DEFAULT).cdc("initial: snapshot");
    let recorded = || {
        rig.state_count("SELECT COUNT(DISTINCT columns_json) FROM load_spec_version WHERE export_name = '{export}'")
    };
    let same = |step: &str| {
        rig.run_ok();
        load(&rig);
        let (seen, want) = (clickhouse_live_values(&db), m.string_values("t", "v"));
        assert_eq!(seen, want, "{step}");
        assert_eq!(recorded(), 1, "{step}: the recorded columns changed");
    };
    same("baseline");
    m.delete_bson_id("t", Bson::String("1".into()));
    same("one type left");
    m.delete_bson_id("t", Bson::Int32(1));
    same("empty");
    m.append_one("t", 1i32, "int-1-again");
    same("filled again");
    assert_eq!(
        clickhouse_rows_tsv(&format!(
            "SELECT count() FROM {}.t WHERE NOT __is_deleted",
            db.0
        )),
        m.count("t").to_string()
    );
}

/// Runs made under `pk: none` delivered an int and a string `_id` untold, the string gone since: a load keyed on `_id` over them is refused, and so is the next run, until the stream is re-baselined.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_mongo_stream_keyed_after_unkeyed_runs_is_refused_and_walked_out() {
    use mongodb::bson::Bson;
    require_mongo_cdc_into_clickhouse();
    let mdb = unique_name("chmcdc_idlate");
    let m = MongoTest::connect(mongo_rs_port(), &mdb);
    m.drop_collection("t");
    m.append_one("t", 1i32, "int-1");
    let db = Db::new("rivet_chtest");
    let mut rig = mongo_cdc_into_clickhouse_keyed(&mdb, &db, ", pk: none").cdc("initial: snapshot");
    rig.run_ok();
    m.append_one("t", "9", "str-9");
    m.delete_bson_id("t", Bson::String("9".into()));
    rig.run_ok();
    let keyed = load_line(CLICKHOUSE_HTTP_URL.get(), &db, "").replace("pk: [id]", "pk: [_id]");
    rig.replace_top_line("load:", &keyed);
    for _ in 0..2 {
        let out = load_raw(&rig);
        let said = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(5), "{said}");
        assert!(
            said.contains("RIVET_LOAD_TARGET_OBJECT_CONFLICT")
                && said.contains("keeps one row per `_id`"),
            "{said}"
        );
        assert_refused(&rig.run(), MIXED_IDS);
    }
    clickhouse_drop(&format!("{}.t", db.0));
    clickhouse_drop(&format!("{}.t__changes", db.0));
    let _ = std::fs::remove_file(rig.checkpoint());
    let emptied = unique_name("chmcdc");
    rig.rebuilt(|rig| rig.dest_gcs(BUCKET, &emptied, FAKE_GCS_ENDPOINT));
    m.append_one("t", "1", "str-1");
    rig.run_ok();
    load(&rig);
    assert_eq!(clickhouse_live_values(&db), m.string_values("t", "v"));
}

/// A stream whose baseline held one `_id` type is refused once the collection holds two, also with its tables dropped; `mode: full` delivers it, and a fresh baseline over both types makes the view serve the source.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_of_two_id_types_is_refused_and_walked_out() {
    require_mongo_cdc_into_clickhouse();
    for full in [false, true] {
        let mdb = unique_name("chmcdc_idwalk");
        let m = MongoTest::connect(mongo_rs_port(), &mdb);
        m.drop_collection("t");
        m.append_one("t", 1i32, "int-1");
        m.append_one("t", 2i32, "int-2");
        let db = Db::new("rivet_chtest");
        let mut rig =
            mongo_cdc_into_clickhouse_keyed(&mdb, &db, PK_DEFAULT).cdc("initial: snapshot");
        rig.run_ok();
        load(&rig);
        m.append_one("t", "1", "str-1");
        rig.refuses_twice_and_walks_out(
            &["run"],
            &[],
            MIXED_IDS,
            vec![
                Remedy::wrong(
                    "drops the tables without a new baseline",
                    Then::Refuses(MIXED_IDS),
                    |_| {
                        clickhouse_drop(&format!("{}.t", db.0));
                        clickhouse_drop(&format!("{}.t__changes", db.0));
                    },
                ),
                Remedy::new(
                    match full {
                        true => "Or load the collection with `mode: full` under a `destination.prefix` of its own",
                        false => "drop the tables `t` and `t__changes` in the warehouse, then re-baseline",
                    },
                    Then::DeliversTheSource,
                    |r| {
                        let emptied = unique_name("chmcdc");
                        if full {
                            return r.rebuilt(|rig| {
                                rig.into_full_batch()
                                    .dest_gcs(BUCKET, &emptied, FAKE_GCS_ENDPOINT)
                            });
                        }
                        let _ = std::fs::remove_file(r.checkpoint());
                        r.rebuilt(|rig| rig.dest_gcs(BUCKET, &emptied, FAKE_GCS_ENDPOINT));
                    },
                )
                .in_place(),
            ],
        );
        if !full {
            load(&rig);
            assert_eq!(clickhouse_live_values(&db), m.string_values("t", "v"));
            m.append_one("t", "2", "str-2");
            rig.run_ok();
            load(&rig);
            assert_eq!(clickhouse_live_values(&db), m.string_values("t", "v"));
        }
    }
}

/// A keyed stream refuses the event that would add a second `_id` type, keeps what it delivered before, and refuses again on the next run.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyed_mongo_cdc_stream_refuses_an_event_of_a_second_id_type() {
    mixed_id_stream_refuses_a_second_type(PK_EXPLICIT);
}

/// A load that leaves `pk` at its default refuses the event that would add a second `_id` type, as an explicit `pk: [_id]` does.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_default_pk_mongo_cdc_stream_refuses_an_event_of_a_second_id_type() {
    mixed_id_stream_refuses_a_second_type(PK_DEFAULT);
}

/// The body of the cell above for a `load:` block spelling its `pk` as `pk_clause`.
fn mixed_id_stream_refuses_a_second_type(pk_clause: &str) {
    use mongodb::bson::{Bson, doc};
    require_mongo_cdc_into_clickhouse();
    let mdb = unique_name("chmcdc_idstream");
    let m = MongoTest::connect(mongo_rs_port(), &mdb);
    m.create_empty_collection("t");
    m.insert_many(
        "t",
        (1..=3i32)
            .map(|i| doc! { "_id": i, "v": format!("int-{i}") })
            .collect(),
    );
    let db = Db::new("rivet_chtest");
    let rig = mongo_cdc_into_clickhouse_keyed(&mdb, &db, pk_clause).cdc("initial: snapshot");
    rig.run_ok();
    load(&rig);
    assert_eq!(clickhouse_live_values(&db), m.string_values("t", "v"));

    m.append_one("t", "9", "str-9");
    m.delete_bson_id("t", Bson::String("9".to_string()));
    assert_refused(&rig.run(), MIXED_IDS);
    assert_refused(&rig.run(), MIXED_IDS);
    let _ = load_raw(&rig);
    assert_eq!(clickhouse_live_values(&db), m.string_values("t", "v"));
}

/// The checkpoint records the `_id` types it delivered; one without the record resumes, gains it, and still refuses a second type.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_mongo_cdc_checkpoint_records_id_types_and_an_old_one_still_resumes() {
    mixed_id_checkpoint_records_types(PK_EXPLICIT);
}

/// A load that leaves `pk` at its default records the `_id` types in the checkpoint too, and without the record still refuses a second type.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_default_pk_mongo_cdc_checkpoint_records_id_types_and_an_old_one_still_resumes() {
    mixed_id_checkpoint_records_types(PK_DEFAULT);
}

/// The body of the cell above for a `load:` block spelling its `pk` as `pk_clause`; the collection is empty at the first run, and again later, when it tells no type.
fn mixed_id_checkpoint_records_types(pk_clause: &str) {
    require_mongo_cdc_into_clickhouse();
    let mdb = unique_name("chmcdc_idckpt");
    let m = MongoTest::connect(mongo_rs_port(), &mdb);
    m.create_empty_collection("t");
    let db = Db::new("rivet_chtest");
    let rig = mongo_cdc_into_clickhouse_keyed(&mdb, &db, pk_clause).cdc("initial: snapshot");
    rig.run_ok();
    m.append_one("t", 1i32, "int-1");
    rig.run_ok();
    m.append_one("t", 2i32, "int-2");
    rig.run_ok();
    edit_checkpoint(&rig, |v| {
        assert_eq!(v["idt"], serde_json::json!({ "t": [0] }), "{v}");
        v.as_object_mut().expect("object").remove("idt");
    });

    m.append_one("t", 3i32, "int-3");
    rig.run_ok();
    load(&rig);
    assert_eq!(clickhouse_live_values(&db), m.string_values("t", "v"));
    (1..=3).for_each(|id| m.delete_one("t", id));
    rig.run_ok();
    load(&rig);
    assert_eq!(clickhouse_live_values(&db), m.string_values("t", "v"));
    m.append_one("t", 4i32, "int-4");
    rig.run_ok();
    load(&rig);
    assert_eq!(clickhouse_live_values(&db), ["int-4"]);
    edit_checkpoint(&rig, |v| {
        assert_eq!(v["idt"], serde_json::json!({ "t": [0] }), "{v}");
        v.as_object_mut().expect("object").remove("idt");
    });

    m.append_one("t", "3", "str-3");
    assert_refused(&rig.run(), MIXED_IDS);
}

/// An export of one `_id` type keeps its delivered rows and its `__pos` shape with the new record in the checkpoint.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_uniform_objectid_mongo_cdc_export_delivers_what_it_delivered_before() {
    use mongodb::bson::{doc, oid::ObjectId};
    require_mongo_cdc_into_clickhouse();
    let mdb = unique_name("chmcdc_idoid");
    let m = MongoTest::connect(mongo_rs_port(), &mdb);
    m.create_empty_collection("t");
    let id = |h: &str| ObjectId::parse_str(h).expect("object id");
    m.insert_many(
        "t",
        vec![
            doc! { "_id": id("65a1b2c3d4e5f60718293a01"), "v": "a" },
            doc! { "_id": id("65a1b2c3d4e5f60718293a02"), "v": "b" },
        ],
    );
    let db = Db::new("rivet_chtest");
    let rig = mongo_cdc_into_clickhouse(&mdb, &db).cdc("initial: snapshot");
    rig.run_ok();
    m.insert_many(
        "t",
        vec![doc! { "_id": id("65a1b2c3d4e5f60718293a03"), "v": "c" }],
    );
    rig.run_ok();
    load(&rig);
    assert_eq!(
        clickhouse_rows_tsv(&format!(
            "SELECT _id, JSONExtractString(toString(document), 'v'), arrayStringConcat(JSONExtractKeys(ifNull(__pos, '{{}}')), ',') \
             FROM {}.t__changes ORDER BY _id FORMAT TSV",
            db.0
        )),
        GOLDEN_UNIFORM_OID_ROWS
    );
    assert_eq!(clickhouse_live_values(&db), ["a", "b", "c"]);
}

/// The golden `(_id, v, __pos keys)` rows main delivered for the uniform ObjectId export above.
const GOLDEN_UNIFORM_OID_ROWS: &str = "65a1b2c3d4e5f60718293a01\ta\t_data,rt,ct,ord\n65a1b2c3d4e5f60718293a02\tb\t_data,rt,ct,ord\n65a1b2c3d4e5f60718293a03\tc\t_data,rt,ct,ord";

/// An export with no keyed `load:` still delivers every id type and only warns.
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unkeyed_mongo_cdc_export_of_mixed_id_types_still_runs_with_a_warning() {
    use mongodb::bson::doc;
    require_mongo_cdc_into_clickhouse();
    let mdb = unique_name("chmcdc_idunkeyed");
    let m = MongoTest::connect(mongo_rs_port(), &mdb);
    m.create_empty_collection("t");
    m.insert_many(
        "t",
        vec![
            doc! { "_id": 1i32, "v": "int-1" },
            doc! { "_id": "1", "v": "str-1" },
        ],
    );
    let rig = Rig::mongo_cdc("t")
        .source_url(&MongoTest::url(mongo_rs_port(), &mdb))
        .cdc("initial: snapshot")
        .no_oracle("an unkeyed export keeps the flat _id text, so int 1 and string \"1\" collapse in the grade; the warning is what this cell pins");
    let said = rig.run_ok_capture();
    assert!(said.contains("heterogeneous `_id` types"), "{said}");
    let delivered: usize = read_all_parts(&rig.out_dir().join("snapshot"))
        .iter()
        .map(|b| b.num_rows())
        .sum();
    assert_eq!(delivered, 2, "both documents are delivered");
}

/// A PostgreSQL CDC export of `(id, v, a INT[])` into ClickHouse, ids 1..=5 holding `{id}`, plus `extra` as one more `VALUES` tuple.
fn cdc_array_stream(extra: Option<&str>) -> (String, Slot, PgTable, Db, Rig, postgres::Client) {
    let (_clickhouse, _gcs, _pg_cdc) = needs::<(ClickHouse, FakeGcs, PostgresCdc)>();
    ensure_gcs_bucket(BUCKET);
    let tbl = unique_name("rivet_ch_cdcarr");
    let slot = unique_name("rivet_ch_cdcarr_slot");
    let guard_slot = Slot::new(slot.clone());
    let mut c = postgres::Client::connect(postgres_cdc_url(), postgres::NoTls).expect("pg");
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v BIGINT, a INT[]); \
         INSERT INTO {tbl} SELECT g, g, ARRAY[g::int] FROM generate_series(1, 5) g"
    ))
    .expect("seed");
    if let Some(row) = extra {
        c.batch_execute(&format!("INSERT INTO {tbl} VALUES {row}"))
            .expect("extra row");
    }
    let guard_tbl = PgTable::adopt_on(postgres_cdc_url(), tbl.clone());
    let db = Db::new("rivet_chtest");
    let rig = into_clickhouse(Rig::pg_cdc(&tbl, &slot), &db);
    (tbl, guard_slot, guard_tbl, db, rig, c)
}

/// Assert the CDC wording of the NULL-list refusal: coded, the re-baseline recipe, no `query:` remedy.
fn assert_cdc_null_list_refusal(out: &std::process::Output, when: &str) {
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(
        out.status.code(),
        Some(5),
        "{when}: refused by class 5:\n{err}"
    );
    assert!(
        err.contains("[RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE]")
            && err.contains("column `a` holds a NULL list"),
        "{when}: {err}"
    );
    assert!(
        err.contains("so fixing the source alone does not lift this refusal")
            && err.contains("then re-baseline the stream. Re-baseline the stream in one run:")
            && err.contains(REBASELINE_REMEDY),
        "{when}: the refusal names the re-baseline recipe: {err}"
    );
    assert!(
        !err.contains("query:") && !err.contains("COALESCE") && !err.contains("::text"),
        "{when}: a CDC export has no `query:`, so none is named: {err}"
    );
}

/// The re-baseline recipe as printed, against ClickHouse: destination emptied, checkpoint and `cdc_snapshot` rows gone, `__changes` truncated when it exists.
fn rebaseline_into_clickhouse(rig: &Rig, db: &Db, tbl: &str, changes_exist: bool) {
    rig.empty_fake_gcs_destination();
    let _ = std::fs::remove_file(rig.checkpoint());
    let cleared = clear_cdc_snapshot(&rig.config_path(), rig.export_name(), "");
    assert!(cleared > 0, "the export has a baseline to clear");
    if changes_exist {
        ch(&format!("TRUNCATE TABLE {}.{tbl}__changes", db.0));
    }
}

/// A NULL array captured after the baseline is refused with the CDC remedy, stays refused after the source is fixed, and loads after the printed re-baseline.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_null_array_refusal_names_the_rebaseline_not_a_query_and_the_rebaseline_loads() {
    let (tbl, _slot, _tbl_guard, db, rig, mut c) = cdc_array_stream(None);
    let view = format!("{}.{tbl}", db.0);
    let env = [(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())];
    rig.run_ok();
    load(&rig);

    c.batch_execute(&format!("INSERT INTO {tbl} VALUES (6, 6, NULL)"))
        .expect("a NULL array");
    rig.run_ok();
    assert_cdc_null_list_refusal(&rig.load_args_env(&[], &env), "change log, first load");
    clickhouse_rows_match_source(&view, (1..=5).map(|i| (i, i)).collect(), "");

    c.batch_execute(&format!("UPDATE {tbl} SET a = '{{}}' WHERE id = 6"))
        .expect("fix the source");
    rig.run_ok();
    assert_cdc_null_list_refusal(&rig.load_args_env(&[], &env), "change log, source fixed");

    rebaseline_into_clickhouse(&rig, &db, &tbl, true);
    rig.run_ok();
    load(&rig);
    clickhouse_rows_match_source(&view, (1..=6).map(|i| (i, i)).collect(), "");
    assert_eq!(
        ch(&format!(
            "SELECT id, toString(a) FROM {view} WHERE NOT __is_deleted ORDER BY id FORMAT TSV"
        )),
        "1\t[1]\n2\t[2]\n3\t[3]\n4\t[4]\n5\t[5]\n6\t[]",
        "the re-baselined stream equals the corrected source"
    );
}

/// A NULL array in the baseline itself is refused with the same CDC remedy, and loads after the source is fixed and the stream re-baselined.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_baseline_holding_a_null_array_is_refused_with_the_rebaseline_and_loads_after_it() {
    let (tbl, _slot, _tbl_guard, db, rig, mut c) = cdc_array_stream(Some("(6, 6, NULL)"));
    let view = format!("{}.{tbl}", db.0);
    let env = [(PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())];
    rig.run_ok();
    assert_cdc_null_list_refusal(&rig.load_args_env(&[], &env), "baseline");

    c.batch_execute(&format!("UPDATE {tbl} SET a = '{{}}' WHERE id = 6"))
        .expect("fix the source");
    rebaseline_into_clickhouse(&rig, &db, &tbl, false);
    rig.run_ok();
    load(&rig);
    clickhouse_rows_match_source(&view, (1..=6).map(|i| (i, i)).collect(), "");
}

/// An Oracle CDC stream over `(id, v)` and the further columns `cols`, holding the rows `1..=rows`, loaded into `db` with `extra` in its load block.
#[cfg(feature = "oracle")]
fn oracle_stream(cols: &str, rows: i64, db: &Db, extra: &str) -> CdcScenario {
    ensure_gcs_bucket(BUCKET);
    let cols = format!("id NUMBER(18) PRIMARY KEY, v NUMBER(18){cols}");
    let mut s = CdcScenario::oracle_cols_with("ch_ora", &cols, |rig, _| {
        oracle_into_clickhouse_as(rig, db, extra)
    });
    (1..=rows).for_each(|id| s.insert(id));
    s
}

/// `rig` with its snapshot and changes staged on fake-gcs and loaded into `db` keyed on `ID`.
#[cfg(feature = "oracle")]
fn oracle_into_clickhouse_as(rig: Rig, db: &Db, extra: &str) -> Rig {
    rig.cdc("initial: snapshot")
        .dest_gcs(BUCKET, &unique_name("chload"), FAKE_GCS_ENDPOINT)
        .top_line(&load_line(CLICKHOUSE_HTTP_URL.get(), db, extra).replace("pk: [id]", "pk: [ID]"))
}

/// The loaded relation of the Oracle table `t`, its key and value under the names the shared checks read.
#[cfg(feature = "oracle")]
fn oracle_relation(db: &Db, t: &str) -> String {
    format!(
        "(SELECT ID AS id, V AS v, __is_deleted FROM {}.RIVET_{t})",
        db.0
    )
}

/// `stmts` in one Oracle transaction.
#[cfg(feature = "oracle")]
fn oracle_tx(stmts: &[String]) {
    ora_exec(&format!("BEGIN {}; END;", stmts.join("; ")));
}

/// The `(ID, V)` rows of the Oracle table `t`, ordered by id.
#[cfg(feature = "oracle")]
fn oracle_rows(t: &str) -> Vec<(i64, i64)> {
    ora_text_rows(&format!(
        "SELECT TO_CHAR(id) || CHR(9) || TO_CHAR(v) FROM {t} ORDER BY id"
    ))
    .iter()
    .flat_map(|r| pairs(r[0].as_deref().expect("a row")))
    .collect()
}

/// The view of the table `t` holds Oracle's rows, and exactly `deleted` is flagged.
#[cfg(feature = "oracle")]
fn clickhouse_rows_are_the_source(db: &Db, t: &str, deleted: &str) {
    clickhouse_rows_match_source(&oracle_relation(db, t), oracle_rows(t), deleted);
}

/// Runs and loads `s`; the view then holds Oracle's rows, and exactly `deleted` is flagged.
#[cfg(feature = "oracle")]
fn oracle_cycle(s: &CdcScenario, db: &Db, deleted: &str) {
    s.rig.run_ok();
    load(&s.rig);
    clickhouse_rows_are_the_source(db, &s.table, deleted);
}

/// Snapshot, then two cycles of changes: a key updated twice in one transaction and across two, a key moved, a key deleted and inserted again; after each load the view equals Oracle.
#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_oracle_cdc_stream_loads_and_the_clickhouse_view_matches_the_source() {
    let (_clickhouse, _gcs, _oracle) = needs::<(ClickHouse, FakeGcs, InTurn<Oracle>)>();
    let db = Db::new("rivet_chtest");
    let mut s = oracle_stream("", 5, &db, "");
    let t = s.table.clone();
    oracle_cycle(&s, &db, "");
    s.insert(6);
    oracle_tx(&[
        format!("UPDATE {t} SET v = 30 WHERE id = 3"),
        format!("UPDATE {t} SET v = 31 WHERE id = 3"),
    ]);
    s.sql(&format!("UPDATE {t} SET v = 98 WHERE id = 1"));
    s.sql(&format!("UPDATE {t} SET v = 97 WHERE id = 1"));
    oracle_tx(&[
        format!("UPDATE {t} SET id = 9 WHERE id = 4"),
        format!("DELETE FROM {t} WHERE id = 2"),
    ]);
    oracle_cycle(&s, &db, "2\n4");
    s.insert(2);
    s.delete(9);
    oracle_cycle(&s, &db, "4\n9");
}

/// An Oracle load that dies after appending appends its parts again: the copies share key and version, so the view equals Oracle.
#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_oracle_load_that_dies_after_appending_is_re_run_without_duplicating_the_view() {
    let (_clickhouse, _gcs, _oracle) = needs::<(ClickHouse, FakeGcs, InTurn<Oracle>)>();
    let db = Db::new("rivet_chtest");
    let mut s = oracle_stream("", 5, &db, "");
    oracle_cycle(&s, &db, "");
    s.update(1);
    s.delete(2);
    s.rig.run_ok();
    let crashed = s.rig.load_args_env(
        &[],
        &[
            (PASSWORD_ENV, CLICKHOUSE_PASSWORD.get()),
            ("RIVET_TEST_PANIC_AT", "load_after_append"),
        ],
    );
    assert!(!crashed.status.success(), "the hook must stop the load");
    let log = format!("{}.{}__changes", db.0, s.landed());
    ch(&format!("SYSTEM STOP MERGES {log}"));
    load(&s.rig);
    assert_eq!(
        ch(&format!("SELECT count() FROM {log}")),
        "9",
        "the re-run appended the two changes twice"
    );
    clickhouse_rows_are_the_source(&db, &s.table, "2");
}

/// An Oracle change log partitioned by a date that moves: the moved key keeps a version in each month, and the view serves one latest row.
#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_oracle_change_log_partitioned_by_a_moving_date_serves_one_latest_row_per_key() {
    let (_clickhouse, _gcs, _oracle) = needs::<(ClickHouse, FakeGcs, InTurn<Oracle>)>();
    let db = Db::new("rivet_chtest");
    let mut s = oracle_stream(
        ", at DATE DEFAULT DATE '2026-01-15' NOT NULL",
        5,
        &db,
        ", partition: { column: AT, granularity: month }",
    );
    oracle_cycle(&s, &db, "");
    let t = s.table.clone();
    s.sql(&format!(
        "UPDATE {t} SET v = 10, at = DATE '2026-02-15' WHERE id = 1"
    ));
    oracle_cycle(&s, &db, "");
    let log = format!("{}.{}__changes", db.0, s.landed());
    ch(&format!("OPTIMIZE TABLE {log} FINAL"));
    assert_eq!(
        ch(&format!(
            "SELECT DISTINCT _partition_id FROM {log} WHERE ID = 1 ORDER BY 1 FORMAT TSV"
        )),
        "202601\n202602",
        "merges never cross partitions"
    );
    clickhouse_rows_are_the_source(&db, &t, "");
}

/// A column added to an Oracle table between two runs reaches the loaded view, null on the rows written before it.
#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_added_to_an_oracle_stream_reaches_the_loaded_view() {
    let (_clickhouse, _gcs, _oracle) = needs::<(ClickHouse, FakeGcs, InTurn<Oracle>)>();
    let db = Db::new("rivet_chtest");
    let mut s = oracle_stream("", 3, &db, "");
    oracle_cycle(&s, &db, "");
    let t = s.table.clone();
    s.sql(&format!("ALTER TABLE {t} ADD (w NUMBER(18))"));
    s.insert(4);
    s.sql(&format!("UPDATE {t} SET w = id * 10 WHERE id > 2"));
    oracle_cycle(&s, &db, "");
    assert_eq!(
        ch(&format!(
            "SELECT ID, W FROM {}.{} ORDER BY ID FORMAT TSV",
            db.0,
            s.landed()
        )),
        "1\t\\N\n2\t\\N\n3\t30\n4\t40"
    );
}

/// Two tables of one Oracle stream, changed in one transaction, load each into its own view.
#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn two_tables_of_one_oracle_stream_load_into_their_own_views() {
    let (_clickhouse, _gcs, _oracle) = needs::<(ClickHouse, FakeGcs, InTurn<Oracle>)>();
    let db = Db::new("rivet_chtest");
    let a = oracle_stream("", 2, &db, "");
    let mut b = oracle_stream("", 3, &db, "");
    let [ta, tb] = [&a, &b].map(|s| s.table.clone());
    let names = [&ta, &tb].map(|t| format!("RIVET.{t}"));
    let both = a.rig.twin().tables(&[names[0].as_str(), names[1].as_str()]);
    let cycle = |deleted: &str| {
        both.run_ok();
        load(&both);
        clickhouse_rows_are_the_source(&db, &ta, "");
        clickhouse_rows_are_the_source(&db, &tb, deleted);
    };
    cycle("");
    oracle_tx(&[
        format!("UPDATE {ta} SET v = 10 WHERE id = 1"),
        format!("UPDATE {tb} SET v = 20 WHERE id = 1"),
        format!("UPDATE {ta} SET v = 11 WHERE id = 1"),
    ]);
    cycle("");
    b.delete(2);
    cycle("2");
}

/// Oracle: the re-baseline anchors past a delete it never streams; the load waits for the printed TRUNCATE.
#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_oracle_re_baseline_after_a_lost_log_loads_only_after_the_printed_truncate() {
    let (_clickhouse, gcs, _oracle) = needs::<(ClickHouse, FakeGcs, InTurn<Oracle>)>();
    let db = Db::new("rivet_chtest");
    let s = oracle_stream("", 3, &db, "");
    let prefix = unique_name("chrebase");
    a_re_baseline_after_a_lost_log_loads_only_after_the_printed_truncate(
        RebaselineSource {
            table: s.table.clone(),
            view: oracle_relation(&db, &s.table),
            rig: s.rig.twin().dest_gcs(BUCKET, &prefix, &gcs.url()),
            exec: &ora_exec,
            rows: &|| oracle_rows(&s.table),
            settle: &|_| {},
            lose_log: &|| {},
        },
        &prefix,
    );
}

/// Every type the Oracle stream captures: a row the snapshot loads and the same row the stream loads under a moved key read back equal in ClickHouse.
#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_oracle_stream_row_loads_as_the_snapshot_row_does() {
    let (_clickhouse, _gcs, _oracle) = needs::<(ClickHouse, FakeGcs, InTurn<Oracle>)>();
    ensure_gcs_bucket(BUCKET);
    let table = crate::live_cdc_oracledb::type_table();
    let t = table.name();
    crate::live_cdc_oracledb::seed_types(t);
    ora_exec(&format!(
        "UPDATE {t} SET d = DATE '1901-02-03', ts = TIMESTAMP '2299-12-31 23:59:59.999999' WHERE id = 2"
    ));
    let db = Db::new("rivet_chtest");
    let rig = oracle_into_clickhouse_as(Rig::oracle_cdc(t), &db, "");
    let rows = || {
        clickhouse_rows_tsv(&format!(
            "SELECT * EXCEPT (ID) FROM {}.RIVET_{t} WHERE NOT __is_deleted ORDER BY ID FORMAT TSVWithNames",
            db.0
        ))
    };
    rig.run_ok();
    load(&rig);
    let snapshot = rows();
    assert_eq!(snapshot.lines().count(), 5, "{snapshot}");
    ora_exec(&format!("UPDATE {t} SET id = id + 100"));
    rig.run_ok();
    load(&rig);
    assert_eq!(
        ch(&format!(
            "SELECT count() FROM {}.RIVET_{t} WHERE __is_deleted",
            db.0
        )),
        "4",
        "every key moved, so every live row came from the stream"
    );
    assert_eq!(rows(), snapshot);
}

/// The scaffold `yaml` with its GCS destinations served by the stand's fake-gcs.
pub(crate) fn on_fake_gcs(yaml: &str) -> String {
    yaml.lines()
        .flat_map(|l| {
            let indent = &l[..l.len() - l.trim_start().len()];
            let stand = l.trim_start().starts_with("bucket:").then(|| {
                format!("{indent}endpoint: \"{FAKE_GCS_ENDPOINT}\"\n{indent}allow_anonymous: true")
            });
            [Some(l.to_string()), stand]
        })
        .flatten()
        .collect::<Vec<_>>()
        .join("\n")
}

/// `rivet init --mode cdc` with a ClickHouse target, then check, run and load as written, three times: the view equals Oracle.
#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_oracle_cdc_config_init_writes_loads_as_written() {
    let (_clickhouse, _gcs, _oracle) = needs::<(ClickHouse, FakeGcs, InTurn<Oracle>)>();
    let db = Db::new("rivet_chtest");
    let mut s = oracle_stream("", 5, &db, "");
    let dir = tempfile::tempdir().expect("config dir");
    let envs = [
        ("DATABASE_URL", oracle_cdc_url()),
        ("CLICKHOUSE_PASSWORD", CLICKHOUSE_PASSWORD.get()),
    ];
    let rivet = |args: &[&str]| crate::live_init_delta::rivet_ok_in(dir.path(), args, &envs);
    rivet(&[
        "init",
        "--source-env",
        "DATABASE_URL",
        "--schema",
        "RIVET",
        "--table",
        &s.table,
        "--mode",
        "cdc",
        "--gcs-bucket",
        BUCKET,
        "--clickhouse-url",
        CLICKHOUSE_HTTP_URL.get(),
        "--clickhouse-database",
        &db.0,
        "--clickhouse-user",
        CLICKHOUSE_USER.get(),
        "--output",
        "rivet.yaml",
    ]);
    let path = dir.path().join("rivet.yaml");
    let written = std::fs::read_to_string(&path).expect("the scaffold");
    std::fs::write(&path, on_fake_gcs(&written)).expect("the scaffold on the stand's bucket");
    let changes: [fn(&mut CdcScenario); 4] = [
        |_| {},
        |s| s.update(5),
        |s| s.delete(1),
        |s| {
            s.sql(&format!(
                "INSERT /*+ APPEND */ INTO {0} (id, v) SELECT id + 100, v FROM {0}",
                s.table
            ))
        },
    ];
    for change in changes {
        change(&mut s);
        rivet(&["check", "-c", "rivet.yaml"]);
        rivet(&["run", "-c", "rivet.yaml"]);
        rivet(&["load", "-c", "rivet.yaml"]);
    }
    clickhouse_rows_are_the_source(&db, &s.table, "1");
}

/// A `query:` export of a decimal column read through a join, and of an expression over it, loads into ClickHouse with every digit the source holds, in each batch mode; PostgreSQL delivers such a column as text unless `columns:` declares it.
fn a_joined_decimal_loads_into_clickhouse_with_every_digit(kind: SourceType) {
    let _stand = needs_source::<(ClickHouse, FakeGcs)>(kind);
    let e = sql(kind);
    ensure_gcs_bucket(BUCKET);
    let key = if e.folds_upper() {
        "NUMBER(18)"
    } else {
        e.int64()
    };
    let (table, _guard) = e.create(
        "ch_digits",
        &format!("id {key} PRIMARY KEY, amount {}", e.decimal(10, 2)),
    );
    e.insert_rows(&table, "id, amount", 1..=2, |id| {
        format!("({id}, {})", ["1.25", "2.75"][usize::from(id == 2)])
    });
    let query = format!(
        "SELECT a.id, b.amount, CAST(b.amount * 3 AS {}) AS thrice FROM {table} a JOIN {table} b ON b.id = a.id",
        e.decimal(12, 3)
    );
    let named = |name: &str| match e.folds_upper() {
        true => name.to_uppercase(),
        false => name.to_string(),
    };
    let (id, amount, thrice) = (named("id"), named("amount"), named("thrice"));
    let modes: [(&str, &[&str]); 3] = [
        ("full", &[]),
        ("incremental", &["cursor_column: id"]),
        ("chunked", &["chunk_column: id", "chunk_size: 1"]),
    ];
    for (mode, lines) in modes {
        let db = Db::new("rivet_chtest");
        let mut rig = e.staged(e.rig(&table).query(&query), mode, lines);
        if matches!(e, SqlEngine::Pg) {
            rig =
                rig.export_line(r#"columns: { amount: "decimal(10,2)", thrice: "decimal(12,3)" }"#);
        }
        let rig = rig
            .dest_gcs(BUCKET, &unique_name("chload"), FAKE_GCS_ENDPOINT)
            .top_line(&format!(
                "load: {{ target: clickhouse, url: \"{}\", database: {}, \
                 user: {CLICKHOUSE_USER}, password_env: {PASSWORD_ENV}, pk: [{id}] }}",
                db.1, db.0
            ));
        rig.run_ok();
        load(&rig);
        assert_eq!(
            clickhouse_rows_tsv(&format!(
                "SELECT toFloat64({amount}), toFloat64({thrice}) FROM {}.{} ORDER BY {id} FORMAT TSV",
                db.0,
                rig.export_name()
            )),
            "1.25\t3.75\n2.75\t8.25",
            "{mode}: the digits of the source"
        );
    }
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_joined_decimal_loads_into_clickhouse_with_every_digit_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_joined_decimal_loads_into_clickhouse_with_every_digit(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_joined_decimal_loads_into_clickhouse_with_every_digit_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_joined_decimal_loads_into_clickhouse_with_every_digit(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_joined_decimal_loads_into_clickhouse_with_every_digit_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_joined_decimal_loads_into_clickhouse_with_every_digit(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_joined_decimal_loads_into_clickhouse_with_every_digit_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_joined_decimal_loads_into_clickhouse_with_every_digit(SourceType::Oracle)
}

// @generated end
