//! `rivet state move-target`: the load ledger told that a server's tables are now at another address.

use crate::error::Result;
use crate::load::orchestrate::take_leases_of;
use crate::secret::Secret;
use crate::state::{StateStore, TargetTable};

/// What became of one table of the server that moved.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Moved {
    /// Its loads are on record for the new address.
    Yes(String),
    /// It stays where it was: the ledger already records loads of its own at the new address.
    Kept(String),
}

/// Record the loads of every table on the server `from` as loads on `to`, one table at a time under its leases.
pub(crate) fn move_tables(state: &StateStore, from: &str, to: &str) -> Result<Vec<Moved>> {
    let known = state.loads().targets()?;
    let tables: Vec<&TargetTable> = known.iter().filter(|t| t.server == from).collect();
    if tables.is_empty() {
        return Err(crate::error::coded(
            crate::error::codes::CLI_VALUE_INVALID,
            unknown_server(from, &known),
        ));
    }
    let mut moved = Vec::new();
    for was in tables {
        let now = TargetTable::new(to, was.table.as_str());
        let _held = take_leases_of(state, &was.table, &[from, to])?;
        if seeded!(
            "move-target-merges-two-servers",
            false,
            state.loads().other_servers(was)?.iter().any(|s| s == to)
        ) {
            moved.push(Moved::Kept(now.table));
            continue;
        }
        state.loads().move_table(&now, from)?;
        moved.push(Moved::Yes(now.table));
    }
    Ok(moved)
}

/// The refusal of a `--from` no load went to, naming the servers the ledger does know.
fn unknown_server(from: &str, known: &[TargetTable]) -> String {
    let mut servers: Vec<&str> = known.iter().map(|t| t.server.as_str()).collect();
    servers.dedup();
    let named: Vec<String> = servers
        .iter()
        .filter(|s| !s.is_empty())
        .map(|s| format!("`{s}`"))
        .collect();
    let named = match named.is_empty() {
        true => "no server by its address".to_string(),
        false => named.join(", "),
    };
    let unnamed = match servers.contains(&"") {
        true => {
            ". The loads a release up to 0.34.0 recorded name no server; the next `rivet load` \
             of each table writes the one it goes to"
        }
        false => "",
    };
    format!(
        "`--from {from}`: the load ledger records no load on that server; it names {named}{unnamed}. \
         Nothing was changed"
    )
}

/// The lines the command prints for what became of each table.
fn said(moved: &[Moved], from: &str, to: &str) -> Vec<String> {
    moved
        .iter()
        .map(|table| match table {
            Moved::Yes(t) => format!("`{t}`: its loads are now recorded for `{to}`"),
            Moved::Kept(t) => format!(
                "`{t}`: not moved, the ledger already records loads into it on `{to}`; its loads \
                 on `{from}` stay as they were"
            ),
        })
        .collect()
}

/// Tell the ledger of the config at `config_path` that the warehouse server `from` is now at `to`; the lines to print.
pub fn move_target(config_path: &str, from: &Secret, to: &Secret) -> Result<Vec<String>> {
    let config = crate::config::Config::load(config_path)?;
    let state = StateStore::open(config_path)?;
    let kind = crate::load::plan::load_block(&config)?.target.kind();
    let address = |option: &str, given: &Secret| match kind.server_key(given.server()) {
        key if key.is_empty() => Err(crate::error::coded(
            crate::error::codes::CLI_VALUE_INVALID,
            format!(
                "`{option} {}` names no {} server; nothing was changed",
                given.server(),
                kind.label()
            ),
        )),
        key => Ok(key),
    };
    let (from, to) = (address("--from", from)?, address("--to", to)?);
    if from == to {
        return Ok(vec![format!(
            "`--from` and `--to` are the same server, `{to}`; nothing was changed."
        )]);
    }
    Ok(said(&move_tables(&state, &from, &to)?, &from, &to))
}

#[cfg(test)]
mod tests {
    use crate::error::Result;
    use crate::load::move_target::{Moved, move_tables, move_target, said, unknown_server};
    use crate::load::orchestrate::take_leases_of;
    use crate::state::{LoadRecord, StateStore, TargetTable};

    /// A state holding one successful load of each `(server, table)`.
    fn state_with(loads: &[(&str, &str)]) -> StateStore {
        let state = StateStore::open_in_memory().unwrap();
        for (server, table) in loads {
            state
                .loads()
                .store_load(&LoadRecord {
                    load_id: format!("{server}/{table}"),
                    export_name: "e".into(),
                    target: TargetTable::new(*server, *table),
                    warehouse: "clickhouse".into(),
                    mode: "full".into(),
                    source_run_ids: vec!["r1".into()],
                    rows_loaded: 1,
                    status: "success".into(),
                    finished_at: "2026-01-01T00:00:00Z".into(),
                    source_ident: String::new(),
                })
                .unwrap();
        }
        state
    }

    /// Every table of the old address moves, but one the new address has loads of; a second call finds only that one.
    #[test]
    fn the_tables_of_a_server_move_unless_the_new_address_has_its_own() {
        let state = state_with(&[
            ("a", "db.move_t1"),
            ("a", "db.move_t2"),
            ("b", "db.move_t2"),
            ("c", "db.move_t1"),
            ("", "db.move_t3"),
        ]);
        let moved = move_tables(&state, "a", "b").unwrap();
        let kept = Moved::Kept("db.move_t2".into());
        assert_eq!(moved, [Moved::Yes("db.move_t1".into()), kept]);
        let lines = said(&moved, "a", "b");
        assert_eq!(lines[0], "`db.move_t1`: its loads are now recorded for `b`");
        assert!(lines[1].contains("not moved") && lines[1].contains("on `a` stay"));
        let left: Vec<String> = state
            .loads()
            .targets()
            .unwrap()
            .into_iter()
            .map(|t| format!("{}/{}", t.server, t.table))
            .collect();
        assert_eq!(
            left,
            [
                "/db.move_t3",
                "a/db.move_t2",
                "b/db.move_t1",
                "b/db.move_t2",
                "c/db.move_t1"
            ]
        );
    }

    /// A server the ledger does not know is refused by code with the ones it does.
    #[test]
    fn an_unknown_server_is_refused_with_the_known_ones() {
        let state = state_with(&[("a", "db.unknown_t1"), ("", "db.unknown_t2")]);
        let err = move_tables(&state, "x", "b").unwrap_err();
        crate::error::assert_coded(&err, "RIVET_CLI_VALUE_INVALID", 1);
        let said = format!("{err:#}");
        assert!(said.contains("it names `a`. The loads"), "{said}");
        let none = unknown_server("x", &[]);
        assert!(none.contains("no server by its address. Nothing"), "{none}");
    }

    /// A table being loaded is not moved.
    #[test]
    fn a_table_under_a_load_is_not_moved() {
        let state = state_with(&[("a", "db.move_busy")]);
        for server in ["a", "b"] {
            let _load = take_leases_of(&state, "db.move_busy", &[server]).unwrap();
            let err = move_tables(&state, "a", "b").unwrap_err();
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_LOAD_TABLE_BUSY"),
                "{server}"
            );
        }
        assert_eq!(state.loads().targets().unwrap()[0].server, "a");
    }

    /// The command reads the warehouse from the config, and answers an address it cannot use by code.
    #[test]
    fn the_command_reads_addresses_as_the_configs_warehouse_writes_them() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rivet.yaml");
        let config = |load: &str| {
            let text = format!(
                "source: {{ type: postgres, url: \"postgresql://u:p@h/d\" }}\n\
                 exports:\n  - {{ name: t, query: \"SELECT 1 AS id\", mode: full, format: parquet, \
                 destination: {{ type: s3, bucket: b, prefix: \"p/\", region: us-east-1 }} }}\n{load}"
            );
            std::fs::write(&path, text).unwrap();
            path.to_str().unwrap().to_string()
        };
        let clickhouse = "load: { target: clickhouse, url: \"http://ch-b:8123\", database: d, user: u, password_env: P, allow_plaintext: true }\n";
        let run =
            |load: &str, from: &str, to: &str| move_target(&config(load), &from.into(), &to.into());
        let code = |r: Result<Vec<String>>| crate::error::error_code(&r.unwrap_err());
        assert_eq!(code(run("", "a", "b")), Some("RIVET_LOAD_BLOCK_MISSING"));
        for (from, to) in [("http://", "b"), ("a", "http://")] {
            let err = run(clickhouse, from, to).unwrap_err();
            crate::error::assert_coded(&err, "RIVET_CLI_VALUE_INVALID", 1);
            let said = format!("{err:#}");
            assert!(said.contains("server; nothing was changed"), "{said}");
        }
        let same = run(clickhouse, "http://u:pw@a:8123", "https://A").unwrap();
        assert!(same[0].contains("the same server, `a`"), "{same:?}");
        let state = StateStore::open(path.to_str().unwrap()).unwrap();
        let mut load = state_with(&[("a", "d.t")])
            .loads()
            .recent_loads(None, 1)
            .unwrap();
        state.loads().store_load(&load.remove(0)).unwrap();
        let moved = run(clickhouse, "http://a:8123", "ch-b:8123").unwrap();
        assert_eq!(moved, ["`d.t`: its loads are now recorded for `ch-b`"]);
        assert_eq!(state.loads().targets().unwrap()[0].server, "ch-b");
    }
}
