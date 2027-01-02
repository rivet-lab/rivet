//! The load ledger's vocabulary: what a `load_run` row says, and what the rows say about a table.

use crate::load;
use crate::state::{LoadStatus, StateStore, TargetTable};

/// The warehouse table `table` of `loader`, as the ledger names it: in the spelling its loads are on record under, where the warehouse files both as one table.
pub fn target_of(
    loader: &dyn load::TargetLoader,
    state: &StateStore,
    table: &str,
) -> crate::error::Result<TargetTable> {
    let written = written_target(loader, table);
    let recorded = load::before_write(recorded_spelling(loader, state, &written))?;
    Ok(recorded.unwrap_or(written))
}

/// The spelling a landed load of the table `written` names is on record under, when it is another one.
fn recorded_spelling(
    loader: &dyn load::TargetLoader,
    state: &StateStore,
    written: &TargetTable,
) -> crate::error::Result<Option<TargetTable>> {
    let loads = state.loads();
    let filed = |table: &str| loader.warehouse().table_identity(table);
    let folds_case = filed(&written.table.to_lowercase()) == filed(&written.table.to_uppercase());
    if !(folds_case || seeded!("load-asks-the-state-twice", true, false))
        || seeded!("snowflake-ledger-tells-case-apart", true, false)
        || loads.has_landed_load(written)?
    {
        return Ok(None);
    }
    for known in loads.targets()? {
        if filed(&known.table) != filed(&written.table) {
            continue;
        }
        let respelled = TargetTable::new(written.server.as_str(), known.table);
        if loads.has_landed_load(&respelled)? {
            return Ok(Some(respelled));
        }
    }
    Ok(None)
}

/// The table `table` of `loader` as the config writes it.
fn written_target(loader: &dyn load::TargetLoader, table: &str) -> TargetTable {
    let server = seeded!(
        "load-ledger-forgets-the-server",
        String::new(),
        loader.server()
    );
    TargetTable::new(server, loader.fqtn(table))
}

/// Whose the ledger says `target` is: loaded by rivet, loaded on another server, or only begun; `Unreadable` (warned) when the probe fails.
pub fn ownership_of(state: &StateStore, target: &TargetTable, op: &str) -> load::Ownership {
    let loads = state.loads();
    let probed = loads.has_landed_load(target).and_then(|landed| {
        if landed {
            return Ok((true, false, Vec::new()));
        }
        let unfinished = loads.has_unfinished_load(target)?;
        Ok((false, unfinished, loads.other_servers(target)?))
    });
    match probed {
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
                target: "rivet::load::ledger", "{op}: the ownership probe for {} failed ({e:#}) — refusing the {op}",
                target.table
            );
            load::Ownership::Unreadable
        }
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
