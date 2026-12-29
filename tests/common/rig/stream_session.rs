//! The server-side sessions of a live CDC stream, told apart by what its driver says of itself, and killed on the server.

use crate::common::rig::{CdcScenario, ScnExec};
use crate::common::{
    env::{mysql_cdc_url, postgres_cdc_url},
    mssql_cdc_exec, mssql_cdc_query_strings,
};
use mongodb::bson::doc;
use mysql::prelude::Queryable as _;

/// A connection to the MySQL CDC server as root.
fn mysql_root() -> mysql::Conn {
    let url = mysql_cdc_url().replace("rivet:rivet@", "root:rivet@");
    let opts = mysql::Opts::from_url(&url).expect("the root URL");
    mysql::Conn::new(opts).expect("connect to mysql-cdc as root")
}

impl CdcScenario {
    /// 24 MB or more of another table's changes in the log MySQL and MongoDB send ahead of the reader, so what follows them is still at the server while a run is held.
    pub fn bulk_of_another_table(&self) {
        const ROWS: i64 = 6;
        const BYTES: usize = 4 << 20;
        match &self.exec {
            ScnExec::MySql(_) => {
                let mut bulk = Self::mysql("held_bulk", "id BIGINT PRIMARY KEY, v LONGBLOB");
                bulk.insert(1);
                let table = bulk.table.clone();
                for fill in 1..=ROWS {
                    bulk.sql(&format!("UPDATE {table} SET v = REPEAT('{fill}', {BYTES})"));
                }
            }
            ScnExec::Mongo(m) => {
                m.append_int_id("held_bulk", 1, 1);
                for fill in 1..=ROWS {
                    let set = doc! { "$set": { "b": fill.to_string().repeat(BYTES) } };
                    let update = doc! { "update": "held_bulk", "updates": [{ "q": {}, "u": set }] };
                    m.run_command_on(m.name(), update).expect("write the bulk");
                }
            }
            ScnExec::Pg(_) | ScnExec::Mssql { .. } => {}
            #[cfg(feature = "oracle")]
            ScnExec::Oracle => {}
        }
    }

    /// Kill on the server every session of this stream's run in the process `pid`, found on PostgreSQL by the `application_name` the source URL carries, on SQL Server by the capture instance its last batch names; returns how many there were.
    pub fn kill_stream_sessions(&self, application_name: &str, pid: u32) -> usize {
        match &self.exec {
            ScnExec::Pg(_) => postgres::Client::connect(postgres_cdc_url(), postgres::NoTls)
                .expect("connect postgres-cdc")
                .query(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
                     WHERE application_name = $1",
                    &[&application_name],
                )
                .expect("terminate the backends")
                .len(),
            ScnExec::MySql(_) => {
                let mut root = mysql_root();
                let ids: Vec<u64> = root
                    .query(format!(
                        "SELECT processlist_id FROM performance_schema.session_connect_attrs \
                         WHERE attr_name = '_pid' AND attr_value = '{pid}'"
                    ))
                    .expect("list the threads");
                for id in &ids {
                    root.query_drop(format!("KILL {id}")).expect("kill");
                }
                ids.len()
            }
            ScnExec::Mssql { ci, .. } => {
                let ids = mssql_cdc_query_strings(&format!(
                    "SELECT CAST(c.session_id AS VARCHAR(12)) FROM sys.dm_exec_connections c \
                     CROSS APPLY sys.dm_exec_sql_text(c.most_recent_sql_handle) q \
                     WHERE c.session_id <> @@SPID AND q.text LIKE '%{ci}%'"
                ));
                for id in &ids {
                    mssql_cdc_exec(&format!("KILL {id}"));
                }
                ids.len()
            }
            ScnExec::Mongo(m) => m.kill_readers("$cmd.aggregate"),
            #[cfg(feature = "oracle")]
            ScnExec::Oracle => {
                let root = crate::common::ORACLE_URL
                    .replace("rivet:rivet@", "system:rivet@")
                    .replace("/FREEPDB1", "/FREE");
                let conn = crate::common::ora_conn_to(&root);
                let rows = crate::common::ora_text_rows_on(
                    &root,
                    &format!(
                        "SELECT sid || ',' || serial# FROM v$session \
                         WHERE username = 'C##RIVETCDC' AND process = '{pid}'"
                    ),
                );
                for handle in rows.iter().filter_map(|row| row[0].as_deref()) {
                    let kill = format!("ALTER SYSTEM KILL SESSION '{handle}' IMMEDIATE");
                    conn.execute(&kill, &[]).expect("kill the session");
                }
                rows.len()
            }
        }
    }
}
