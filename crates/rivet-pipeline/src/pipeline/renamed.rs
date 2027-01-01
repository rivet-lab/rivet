//! Progress an export left under a name its config no longer declares.

use crate::config::Config;
use crate::error::Result;
use crate::pipeline::chunked;
use crate::pipeline::cli;
use crate::state::{ProgressKey, StateStore};

/// The newest progress for what `key` reads and where it delivers that is held by a name `config` declares no more, as (name, cursor).
pub(super) fn renamed_from(
    config: &Config,
    state: &StateStore,
    key: &ProgressKey,
) -> Result<Option<(String, String)>> {
    Ok(state
        .progress()
        .progress_under_other_names(key)?
        .into_iter()
        .find(|(name, _)| cli::owner_of(config, name).is_none()))
}

/// Why the progress of `from` cannot move to `export` under `config`; `None` when `rivet state accept` moves it.
fn stays_with_the_old_name(config: &Config, export: &str, from: &str) -> Option<String> {
    use crate::pipeline::cli::Owner;
    match cli::owner_of(config, export)? {
        Owner::PartitionChild(_) => Some(
            "the progress of an export with `partition_by` is held per partition, and \
             `rivet state accept` does not move it"
                .into(),
        ),
        Owner::Declared(e) => (config.load.is_some() && e.table.is_none()).then(|| {
            format!(
                "`rivet load` names the warehouse table of a `query:` export after the export, \
                 so the rows after the cursor would land in a new table `{export}` without the \
                 rows `{from}` holds"
            )
        }),
    }
}

/// The refusal of `export` while the undeclared name `from` holds `cursor` for the rows it reads and delivers to `destination`.
fn renamed_error(
    config: &Config,
    key: &ProgressKey,
    (from, cursor): (&str, &str),
) -> anyhow::Error {
    let (export, destination) = (&key.export_name, &key.landing.destination);
    let way_on = match stays_with_the_old_name(config, export, from) {
        Some(why) => format!(
            "To continue, put the old name `{from}` back: {why}. To start over under the new \
             name with a full pass, give the export a destination of its own."
        ),
        None => format!(
            "If the export was renamed, `rivet state accept -c <config> --export {export}` moves \
             the progress from `{from}` to `{export}` and the next run continues from cursor \
             `{cursor}`; or put the old name back. To start over with a full pass, \
             `rivet state accept` followed by `rivet state reset -c <config> --export {export}` \
             discards that progress (the parts already at `{destination}` stay: empty it first \
             if the full pass lands in it too). If it is another export, give it a destination \
             of its own."
        ),
    };
    crate::error::coded(
        crate::error::codes::STATE_EXPORT_RENAMED,
        format!(
            "export '{export}': it holds no progress, but the name `{from}`, which the config no \
             longer declares, holds cursor `{cursor}` for the same rows delivered to the same \
             destination `{destination}` — a run would read the whole table again and deliver it \
             there beside what `{from}` delivered; nothing was read or written.\n  \
             Hint: {way_on}"
        ),
    )
}

/// Refuse the first run of an export whose rows an undeclared name already delivered to the same destination.
pub(super) fn refuse_renamed_export(
    config: &Config,
    state: &StateStore,
    key: &ProgressKey,
) -> Result<()> {
    match renamed_from(config, state, key)?
        .filter(|_| seeded!("renamed-export-read-from-the-start", false, true))
    {
        Some((from, cursor)) => Err(renamed_error(config, key, (&from, &cursor))),
        None => Ok(()),
    }
}

/// Move the progress an undeclared name holds for `key` to its export, on the operator's word: what was kept, `None` when no such name holds any.
pub(super) fn accept_renamed(
    config: &Config,
    state: &StateStore,
    key: &ProgressKey,
) -> Result<Option<String>> {
    let Some((from, cursor)) = renamed_from(config, state, key)? else {
        return Ok(None);
    };
    let export = &key.export_name;
    if stays_with_the_old_name(config, export, &from).is_some() {
        return Err(renamed_error(config, key, (&from, &cursor)));
    }
    let _from = chunked::claim_export_progress(state, &from, &key.source, "move its progress")?;
    state.progress().accept_renamed(key, &from)?;
    Ok(Some(format!(
        "stored progress (cursor `{cursor}`) held by the name `{from}` is moved to `{export}` by \
         `rivet state accept`"
    )))
}

#[cfg(test)]
mod tests {
    use crate::config::Config;
    use crate::pipeline::renamed::{accept_renamed, refuse_renamed_export};
    use crate::state::{ProgressKey, StateStore};

    const LANDING: &str = "file:///out/orders";

    /// A config whose exports are `exports` as (name, partitioned).
    fn config(exports: &[(&str, bool)]) -> Config {
        declared(exports, "table: orders", "")
    }

    /// [`config`] whose exports read `what`, with the top-level blocks `rest`.
    fn declared(exports: &[(&str, bool)], what: &str, rest: &str) -> Config {
        let exports: String = exports
            .iter()
            .map(|(name, partitioned)| {
                let by = if *partitioned {
                    "\n    partition_by: created_at"
                } else {
                    ""
                };
                format!(
                    "\n  - name: {name}\n    {what}\n    mode: incremental\n    \
                     cursor_column: id\n    format: parquet{by}\n    destination:\n      \
                     type: local\n      path: /out/{{partition}}"
                )
            })
            .collect();
        let exports = if exports.contains("partition_by") {
            exports
        } else {
            exports.replace("/{partition}", "")
        };
        Config::from_yaml(&format!(
            "source:\n  type: postgres\n  url: postgresql://h/db\nexports:{exports}\n{rest}"
        ))
        .unwrap()
    }

    /// The key of the export `name` over one table and one destination.
    fn key(name: &str) -> ProgressKey {
        ProgressKey {
            stream: "public.orders".into(),
            population: "from ?".into(),
            column: Some("id".into()),
            landing: crate::state::Landing {
                destination: LANDING.into(),
                format: "parquet".into(),
            },
            mode: "incremental",
            continues_high_water: true,
            ..ProgressKey::chunked(name, "postgres://h:5432/db")
        }
    }

    /// A state in which `name` holds cursor 100.
    fn held_by(name: &str) -> StateStore {
        let state = StateStore::open_in_memory().unwrap();
        state
            .cursors()
            .update_with_column(&key(name), "100")
            .unwrap();
        state.progress().claim(key(name)).unwrap();
        state
    }

    #[test]
    fn progress_of_an_undeclared_name_stops_the_renamed_export_and_names_the_way_on() {
        let state = held_by("orders");
        let e = refuse_renamed_export(&config(&[("orders_v2", false)]), &state, &key("orders_v2"))
            .expect_err("refused");
        assert_eq!(
            crate::error::error_code(&e),
            Some("RIVET_STATE_EXPORT_RENAMED")
        );
        assert_eq!(crate::error::classify_exit(&e), 5);
        let said = format!("{e:#}");
        for want in [
            "the name `orders`",
            "cursor `100`",
            LANDING,
            "`rivet state accept -c <config> --export orders_v2` moves the progress",
            "`rivet state reset -c <config> --export orders_v2`",
            "nothing was read or written",
        ] {
            assert!(said.contains(want), "{want}\n{said}");
        }
    }

    #[test]
    fn progress_of_a_name_the_config_declares_is_no_rename() {
        let state = held_by("orders");
        let both = config(&[("orders", false), ("orders_v2", false)]);
        assert!(refuse_renamed_export(&both, &state, &key("orders_v2")).is_ok());
    }

    #[test]
    fn a_partition_of_a_renamed_export_is_sent_back_to_the_old_name() {
        let state = held_by("orders__2026-01-01");
        let child = key("orders_v2__2026-01-01");
        let renamed = config(&[("orders_v2", true)]);
        let said = format!(
            "{:#}",
            refuse_renamed_export(&renamed, &state, &child).expect_err("refused")
        );
        assert!(
            said.contains("put the old name `orders__2026-01-01` back"),
            "{said}"
        );
        assert!(!said.contains("--export"), "{said}");
        let state = held_by("orders_v2__2026-01-02");
        assert!(
            refuse_renamed_export(&renamed, &state, &child).is_ok(),
            "a sibling partition is no other name"
        );
    }

    #[test]
    fn a_rename_that_renames_the_warehouse_table_is_not_accepted() {
        let load = "load:\n  target: clickhouse\n  url: https://h:8123\n  database: d\n  user: u\n  password_env: P\n";
        let (now, name) = (key("orders_v2"), [("orders_v2", false)]);
        for (what, rest, moves) in [
            ("query: SELECT * FROM orders", load, false),
            ("query: SELECT * FROM orders", "", true),
            ("table: orders", load, true),
        ] {
            let (config, state) = (declared(&name, what, rest), held_by("orders"));
            let refused = refuse_renamed_export(&config, &state, &now).expect_err("refused");
            let offered = format!("{refused:#}").contains("rivet state accept");
            assert_eq!(offered, moves, "{what} {rest}\n{refused:#}");
            let accepted = accept_renamed(&config, &state, &now);
            assert_eq!(accepted.is_ok(), moves, "{what} {rest}");
            assert_eq!(refuse_renamed_export(&config, &state, &now).is_ok(), moves);
            if moves {
                assert!(accepted.unwrap().is_some());
                assert_eq!(accept_renamed(&config, &state, &now).unwrap(), None);
            }
        }
    }
}
