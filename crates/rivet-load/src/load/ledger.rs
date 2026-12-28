//! The load ledger's vocabulary: what a `load_run` row says, and what the rows say about a table.

use crate::load;
use crate::state::{LoadStatus, StateStore};

/// Whether the ledger holds a successful rivet load into `fqtn`, or only one it never saw finish; `Unreadable` (warned) when the probe fails.
pub fn ownership_of(state: Option<&StateStore>, fqtn: &str, op: &str) -> load::Ownership {
    match state {
        Some(s) => match s
            .loads()
            .has_landed_load(fqtn)
            .and_then(|landed| Ok((landed, s.loads().has_unfinished_load(fqtn)?)))
        {
            Ok((true, _)) => load::Ownership::Own,
            Ok((false, true)) => seeded!(
                "unfinished-first-load-reads-as-foreign",
                load::Ownership::Foreign,
                load::Ownership::Unfinished
            ),
            Ok((false, false)) => load::Ownership::Foreign,
            Err(e) => {
                log::warn!(
                    target: "rivet::load::ledger", "{op}: the ownership probe for {fqtn} failed ({e:#}) — refusing rather \
                     than treating it as a stateless {op}"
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
