//! Rows and logs the tests of the reader share.

use crate::source::oracle::cdc::cell::ColKind;
use crate::source::oracle::cdc::logs::LogFile;
use crate::source::oracle::cdc::position::OraIdentity;
use crate::source::oracle::cdc::tables::{Captured, Values};
use std::sync::Arc;

pub(super) fn captured(owner: &str, table: &str, cols: &[&str]) -> Captured {
    Captured {
        owner: owner.into(),
        table: table.into(),
        ev_schema: owner.into(),
        ev_table: table.into(),
        columns: cols
            .iter()
            .map(|c| (c.to_string(), ColKind::Text))
            .collect(),
        names: Arc::from(cols.iter().map(|c| c.to_string()).collect::<Vec<_>>()),
        rowid_stable: true,
        values: Values::Log,
        parents: Vec::new(),
        key: Vec::new(),
    }
}

pub(super) fn id(dbid: &str, rl: &str, con: &str) -> OraIdentity {
    OraIdentity {
        dbid: dbid.into(),
        db_unique_name: "FREE".into(),
        resetlogs: rl.into(),
        con_name: "PDB".into(),
        con_dbid: con.into(),
        pdb_incarnation: Some("10".into()),
    }
}

pub(super) fn log(name: &str, seq: u64, first: u64, next: u64) -> LogFile {
    LogFile {
        name: name.into(),
        thread: 1,
        sequence: seq,
        first,
        next,
    }
}

pub(super) fn code_of(e: &anyhow::Error) -> Option<&'static str> {
    crate::error::error_code(e)
}
