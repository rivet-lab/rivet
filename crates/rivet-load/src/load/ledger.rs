//! The load ledger's vocabulary: what a `load_run` row says, and what the rows say about a table.

use crate::load;
use crate::state::{LoadStatus, StateStore, TargetTable};

/// The warehouse table `table` of `loader`, as the ledger and the table lease name it.
pub fn target_of(loader: &dyn load::TargetLoader, table: &str) -> TargetTable {
    let server = seeded!(
        "load-ledger-forgets-the-server",
        String::new(),
        loader.server()
    );
    TargetTable::new(server, loader.fqtn(table))
}

/// Whose the ledger says `target` is: loaded by rivet, loaded on another server, or only begun; `Unreadable` (warned) when the probe fails.
pub fn ownership_of(state: Option<&StateStore>, target: &TargetTable, op: &str) -> load::Ownership {
    match state {
        Some(s) => match s.loads().has_landed_load(target).and_then(|landed| {
            let unfinished = s.loads().has_unfinished_load(target)?;
            Ok((landed, unfinished, s.loads().other_servers(target)?))
        }) {
            Ok((true, _, _)) => load::Ownership::Own,
            Ok((false, true, _)) => seeded!(
                "unfinished-first-load-reads-as-foreign",
                load::Ownership::Foreign,
                load::Ownership::Unfinished
            ),
            Ok((false, false, elsewhere)) => match elsewhere.is_empty() {
                true => load::Ownership::Foreign,
                false => load::Ownership::Elsewhere {
                    known: elsewhere,
                    here: target.server.clone(),
                },
            },
            Err(e) => {
                log::warn!(
                    target: "rivet::load::ledger", "{op}: the ownership probe for {} failed ({e:#}) — refusing rather \
                     than treating it as a stateless {op}",
                    target.table
                );
                load::Ownership::Unreadable
            }
        },
        None => load::Ownership::Unknown,
    }
}

/// The `load_run` PRIMARY KEY for one table's row in one invocation.
pub fn ledger_load_id(run_id: &str, op: &str, table: &str) -> String {
    format!("{run_id}:{op}:{table}")
}

/// How the ledger records a load that did not complete.
pub fn ledger_status(e: &anyhow::Error) -> &'static str {
    match e.downcast_ref::<load::Refused>() {
        Some(_) => LoadStatus::Refused.as_str(),
        None => LoadStatus::Failed.as_str(),
    }
}

/// The status a load's closing ledger row carries after the load failed: `failed` once a leg landed.
pub fn closing_status(e: &anyhow::Error, consumed: &[String]) -> &'static str {
    if consumed.is_empty() {
        ledger_status(e)
    } else {
        LoadStatus::Failed.as_str()
    }
}
