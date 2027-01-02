//! `rivet state move-slot`: a CDC export's server-side slot moved to the plugin a new slot gets.

use crate::config::{Config, ExportMode};
use crate::error::Result;
use crate::pipeline::cdc_job;
use crate::pipeline::cdc_release;
use crate::pipeline::chunked;
use crate::pipeline::cli;
use crate::source::engine_interface::{Engines, SlotMove};
use crate::state::CommandState;

/// Move the slot of `export_name` under its run lease and print what became of it.
pub fn move_slot(engines: Engines, command: &CommandState, export_name: &str) -> Result<()> {
    let config_path = command.config_path();
    let config = Config::load_with_params(config_path, None)?;
    cli::require_known_export(&config, config_path, export_name)?;
    let state = command.store()?;
    let export = &crate::pipeline::run_set::RunSet::one(&config, export_name)?;
    if export.mode != ExportMode::Cdc {
        crate::rivet_bail!(
            crate::error::codes::CONFIG_MODE_SETTING_INVALID,
            "export '{export_name}': `state move-slot` moves the replication slot of a `mode: cdc` export, and this one is not; nothing changed."
        );
    }
    let cdc = export.cdc.clone().unwrap_or_default();
    let slot = crate::config::cdc_slot(export);
    let (tables, _) = cdc_job::cdc_tables(export)?;
    let slots = cdc_release::EngineSlots::of(engines, &config)?;
    let source = config.source.state_key();
    let _lease = chunked::claim_export_progress(&state, export_name, &source, "move its slot")?;
    let moved = match &slots {
        Some(slots) => {
            let moved = slots.move_slot(slot, cdc.publication.as_deref(), &tables)?;
            Some((slots.new_plugin(), moved))
        }
        None => None,
    };
    println!("{}", said(export_name, slot, moved));
    Ok(())
}

/// What the command prints for what became of the slot and the plugin a new one gets, `None` where the source keeps no slot.
fn said(export: &str, slot: &str, moved: Option<(&str, SlotMove)>) -> String {
    match moved {
        None => format!(
            "Export '{export}': only a PostgreSQL source keeps a replication slot; nothing changed."
        ),
        Some((plugin, SlotMove::Already)) => format!(
            "Export '{export}': slot '{slot}' already uses the '{plugin}' plugin; nothing changed."
        ),
        Some((plugin, SlotMove::Moved)) => format!(
            "Export '{export}': slot '{slot}' now uses the '{plugin}' plugin, at the position it held. The next run continues from it."
        ),
    }
}

#[cfg(test)]
mod tests {
    use crate::pipeline::slot_cmd::{move_slot, said};
    use crate::source::engine_interface::SlotMove;
    use crate::state::CommandState;

    /// Each outcome says whether anything changed.
    #[test]
    fn each_outcome_says_whether_the_slot_changed() {
        for (moved, part) in [
            (None, "nothing changed"),
            (Some(("new", SlotMove::Already)), "nothing changed"),
            (
                Some(("new", SlotMove::Moved)),
                "slot 's' now uses the 'new' plugin",
            ),
        ] {
            let text = said("orders", "s", moved);
            assert!(text.contains(part) && text.contains("'orders'"), "{text}");
        }
    }

    /// An export of another mode is refused by code before anything is dialed.
    #[test]
    fn an_export_that_is_not_cdc_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rivet.yaml");
        std::fs::write(
            &path,
            "source:\n  type: postgres\n  url: \"postgres://u:p@127.0.0.1:1/app\"\nexports:\n  - name: orders\n    table: orders\n    mode: full\n    format: parquet\n    destination: { type: local, path: ./out }\n",
        )
        .unwrap();
        let err = move_slot(
            crate::pipeline::TEST_ENGINES,
            &CommandState::of(path.to_str().unwrap()),
            "orders",
        )
        .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_CONFIG_MODE_SETTING_INVALID", 1);
    }
}
