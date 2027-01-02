//! MySQL test helpers: connection, RAII table guard, canonical seeder.
//!
//! Schemas mirror the Postgres helpers in [`super::pg`] so cross-dialect parity
//! tests can assert byte-equivalent exports.

#![allow(dead_code)]

use crate::common::env;
use crate::common::env::MYSQL_URL;
use crate::common::need::{self, Sole};
use crate::common::unique_name;
use rivet::config::SourceType;

/// The longest account name MySQL accepts.
pub const MYSQL_USER_MAX: usize = 32;

/// The longest `_<pid>r<n>` suffix `unique_name` appends: a 7-digit Linux pid and a 6-digit counter.
const UNIQUE_SUFFIX_MAX: usize = "_4194304r999999".len();

/// A unique MySQL account name; the prefix must leave room for the widest suffix, so no pid or counter can overflow the server's limit.
pub fn mysql_user_name(prefix: &str) -> String {
    assert!(
        prefix.len() + UNIQUE_SUFFIX_MAX <= MYSQL_USER_MAX,
        "MySQL account prefix `{prefix}` leaves no room for the pid and counter inside {MYSQL_USER_MAX} characters"
    );
    unique_name(prefix)
}

/// Open a fresh MySQL connection to the primary instance.
pub fn mysql_connect() -> mysql::PooledConn {
    crate::common::drove(SourceType::Mysql);
    let opts = mysql::Opts::from_url(MYSQL_URL).expect("mysql url");
    let one =
        mysql::PoolOpts::default().with_constraints(mysql::PoolConstraints::new_const::<1, 1>());
    let pool =
        mysql::Pool::new(mysql::OptsBuilder::from_opts(opts).pool_opts(one)).expect("mysql pool");
    pool.get_conn().expect("connect to mysql")
}

/// A connection as the batch server's `root`: SET GLOBAL needs SYSTEM_VARIABLES_ADMIN, which `rivet` lacks.
pub fn mysql_root_connect() -> mysql::PooledConn {
    crate::common::drove(SourceType::Mysql);
    let pool = mysql::Pool::new(MYSQL_URL.replace("rivet:rivet@", "root:rivet@").as_str())
        .expect("mysql root pool");
    pool.get_conn().expect("connect to mysql as root")
}

/// RAII handle that drops the MySQL table on test exit.
pub struct MysqlTable {
    name: String,
}

impl MysqlTable {
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Wrap an already-created table (custom schema) in the RAII drop guard, so
    /// tests needing a non-canonical shape don't roll their own `DropMysqlTable`.
    pub fn adopt(name: String) -> Self {
        MysqlTable { name }
    }
}

impl Drop for MysqlTable {
    fn drop(&mut self) {
        use mysql::prelude::Queryable;
        if let Ok(pool) = mysql::Pool::new(MYSQL_URL)
            && let Ok(mut c) = pool.get_conn()
        {
            let _ = c.query_drop(format!("DROP TABLE IF EXISTS {}", self.name));
        }
    }
}

/// MySQL analogue of `seed_pg_numeric_table` — same logical schema so parity
/// tests can assert identical exports across both dialects.
pub fn seed_mysql_numeric_table(row_count: i64) -> MysqlTable {
    use mysql::prelude::Queryable;

    let name = unique_name("rivet_qa_tbl");
    let mut c = mysql_connect();
    c.query_drop(format!(
        "CREATE TABLE {name} (
            id BIGINT PRIMARY KEY,
            name VARCHAR(100) NOT NULL,
            amount DECIMAL(12,2) NOT NULL,
            created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
        ) ENGINE=InnoDB;"
    ))
    .expect("create mysql test table");

    if row_count > 0 {
        let mut sql = format!("INSERT INTO {name} (id, name, amount, created_at) VALUES ");
        for i in 0..row_count {
            if i > 0 {
                sql.push_str(", ");
            }
            sql.push_str(&format!(
                "({i}, 'row_{i}', {:.2}, DATE_SUB(NOW(), INTERVAL {} SECOND))",
                crate::common::f64_of(i) * 1.5,
                row_count - i
            ));
        }
        c.query_drop(sql).expect("seed mysql rows");
    }
    MysqlTable { name }
}

/// RAII drop-guard for a table on the mysql-cdc instance. (Was five identical
/// local structs across the live CDC files.)
pub struct MysqlCdcTable(pub String);
impl Drop for MysqlCdcTable {
    fn drop(&mut self) {
        use mysql::prelude::Queryable as _;
        if let Ok(pool) = mysql::Pool::new(env::mysql_cdc_url())
            && let Ok(mut c) = pool.get_conn()
        {
            let _ = c.query_drop(format!("DROP TABLE IF EXISTS {}", self.0));
        }
    }
}

/// RAII guard for a MySQL GLOBAL variable — restores the PREVIOUS value on scope
/// exit, not a hard-coded default.
///
/// The sibling of [`crate::common::pg::PgSetting`], and the reason it captures the
/// prior value rather than resetting: `binlog_row_image` and `binlog_row_metadata`
/// are exactly the settings a stand may already have tuned away from the server
/// default, and a guard that "restores" a guess leaves the stand drifted in a way
/// the next test blames on the product.
///
/// No restart: every variable this is used for is dynamic.
pub struct MysqlGlobal {
    name: String,
    prev: String,
}

impl MysqlGlobal {
    /// Set the global `name` of the batch server the cell holds alone.
    pub fn set(_alone: &Sole<need::Mysql>, name: &str, value: &str) -> Self {
        use mysql::prelude::Queryable;
        let mut c = mysql_root_connect();
        let prev: String = c
            .query_first::<String, _>(format!("SELECT @@GLOBAL.{name}"))
            .unwrap_or_else(|e| panic!("read @@GLOBAL.{name}: {e}"))
            .unwrap_or_else(|| panic!("@@GLOBAL.{name} does not exist"));
        c.query_drop(format!("SET GLOBAL {name} = '{value}'"))
            .unwrap_or_else(|e| panic!("SET GLOBAL {name} = {value}: {e}"));
        Self {
            name: name.to_string(),
            prev,
        }
    }

    /// What the server reports NOW — assert the flip landed before concluding
    /// anything from a probe that depends on it.
    pub fn current(name: &str) -> String {
        use mysql::prelude::Queryable;
        mysql_connect()
            .query_first::<String, _>(format!("SELECT @@GLOBAL.{name}"))
            .ok()
            .flatten()
            .unwrap_or_default()
    }
}

impl Drop for MysqlGlobal {
    fn drop(&mut self) {
        use mysql::prelude::Queryable;
        if let Ok(mut c) = std::panic::catch_unwind(mysql_root_connect) {
            let _ = c.query_drop(format!("SET GLOBAL {} = '{}'", self.name, self.prev));
        }
    }
}

/// Seed ONE transaction spanning `ids` — the fixture an oversized-transaction test
/// needs, and a scenario rather than a `format!` in a test body.
///
/// A single `START TRANSACTION … COMMIT`, because the subject is a transaction
/// LARGER than the in-memory cap: N separate one-row transactions never reach the
/// cap however many of them there are.
///
/// Shaped for [`crate::common::cdc_id_ops`] and for the DuckDB census — `(id, v)`
/// integers plus a wide `pad`, so a row cap and a BYTE cap are both reachable, and
/// the source table's row count equals the delivered change count on an
/// insert-only fixture.
pub fn mysql_seed_one_transaction(
    c: &mut mysql::PooledConn,
    table: &str,
    ids: std::ops::RangeInclusive<usize>,
) {
    mysql_seed_one_transaction_wide(c, table, ids, 200);
}

/// [`mysql_seed_one_transaction`] with the `pad` width chosen — the HEAVY-row
/// fixture, which crosses the BYTE cap where a narrow one only crosses the row cap.
///
/// MySQL has no `generate_series`, so the rows are batched into multi-row `INSERT`s
/// inside ONE explicit transaction: still a single transaction at any size, without
/// a round trip per row (a million of those measures the driver, not rivet).
pub fn mysql_seed_one_transaction_wide(
    c: &mut mysql::PooledConn,
    table: &str,
    ids: std::ops::RangeInclusive<usize>,
    pad: usize,
) {
    use mysql::prelude::Queryable;
    const PER_STATEMENT: usize = 1000;
    c.query_drop("START TRANSACTION").expect("begin");
    let mut it = ids.peekable();
    while it.peek().is_some() {
        let values: Vec<String> = it
            .by_ref()
            .take(PER_STATEMENT)
            .map(|i| format!("({i}, {i}, REPEAT('x', {pad}))"))
            .collect();
        c.query_drop(format!("INSERT INTO {table} VALUES {}", values.join(", ")))
            .expect("insert");
    }
    c.query_drop("COMMIT").expect("commit");
}

/// Seed a transaction whose rows REACH the binlog and are then closed with
/// `ROLLBACK` — the shape that leaves a discarded buffer for the next transaction.
///
/// MEASURED on the stand, because the obvious fixture does not work: in a mixed
/// InnoDB+MyISAM transaction MySQL logs ONLY the MyISAM rows and rolls the InnoDB
/// ones back without writing them, so a captured InnoDB table has nothing in rivet's
/// buffer when the ROLLBACK arrives and the test passes on the broken code. Probed
/// with `SHOW BINLOG EVENTS`: the window holds `Table_map(probe_ntx)`,
/// `Write_rows`, `Query` — no trace of the InnoDB inserts.
///
/// So the CAPTURED table must be the non-transactional one. `table` is expected to
/// be `ENGINE=MyISAM`; its rows cannot be rolled back, so the server keeps them,
/// logs them, and closes the statement with `ROLLBACK` instead of an `Xid`.
pub fn mysql_seed_rolled_back_transaction(
    c: &mut mysql::PooledConn,
    table: &str,
    ids: std::ops::RangeInclusive<usize>,
) {
    use mysql::prelude::Queryable;
    c.query_drop("START TRANSACTION").expect("begin");
    for i in ids {
        c.query_drop(format!(
            "INSERT INTO {table} VALUES ({i}, {i}, REPEAT('r', 8))"
        ))
        .expect("insert into the captured non-transactional table");
    }
    c.query_drop("ROLLBACK").expect("rollback");
}

/// Make MySQL's catalog estimate `rows` rows for `table` in the `rivet` schema; create the table `STATS_PERSISTENT=1 STATS_AUTO_RECALC=0` so no recalculation races the write.
pub fn mysql_catalog_says_rows(table: &str, rows: u64) {
    use mysql::prelude::Queryable;
    let mut root = mysql_root_connect();
    root.query_drop(format!(
        "UPDATE mysql.innodb_table_stats SET n_rows = {rows} \
         WHERE database_name = 'rivet' AND table_name = '{table}'"
    ))
    .expect("set the catalog row estimate");
    root.query_drop(format!("FLUSH TABLE rivet.{table}"))
        .expect("reload the statistics");
}

/// One row of `SHOW BINLOG EVENTS`.
pub struct BinlogEvent {
    pub at: u64,
    pub kind: String,
    pub end: u64,
    pub info: Vec<u8>,
}

/// The events of the binlog `file` from `from` on, asked again while the server meets a half-written one of another session (1220).
pub fn mysql_binlog_events(
    c: &mut impl mysql::prelude::Queryable,
    file: &str,
    from: u64,
) -> Vec<BinlogEvent> {
    let sql = format!("SHOW BINLOG EVENTS IN '{file}' FROM {from}");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let read = c.query_map(
            &sql,
            |(_, at, kind, _, end, info): (Vec<u8>, u64, Vec<u8>, u64, u64, Vec<u8>)| BinlogEvent {
                at,
                kind: String::from_utf8_lossy(&kind).into_owned(),
                end,
                info,
            },
        );
        match read {
            Err(mysql::Error::MySqlError(e))
                if e.code == 1220 && std::time::Instant::now() < deadline =>
            {
                std::thread::sleep(std::time::Duration::from_millis(50));
            }
            read => return read.expect("SHOW BINLOG EVENTS"),
        }
    }
}
