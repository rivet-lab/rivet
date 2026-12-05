//! **Layer: Execution** (`rivet state rewind`: reads the last delivery's parts, then moves one export's cursor)

use std::collections::HashMap;

use crate::config::Config;
use crate::error::Result;
use crate::journal::{RunEvent, RunJournal};
use crate::state::StateStore;

use super::prefix_gate::{Gate, last_delivery_verdict, mode_class, refusal_error, rewind_bound};
use super::prefix_verdict::{GonePart, ModeClass, PrefixVerdict, Refusal};

/// The context of the journal event `rivet state rewind` records, and the status of its journal.
pub(crate) const REWOUND_CONTEXT: &str = "rewound";

/// `rivet state rewind`: move one cursor export's stored cursor back to the low bound of the part its last delivering run lost, so the next plain run reads that range again.
pub fn rewind_state(
    config_path: &str,
    export_name: &str,
    params: Option<&HashMap<String, String>>,
) -> Result<()> {
    let config = Config::load_with_params(config_path, params)?;
    let export = crate::config::declared_exports(&config, Some(export_name))?.remove(0);
    let state = StateStore::open(config_path)?;
    if export.partition_by.is_some() || mode_class(&config, &export) != ModeClass::Cursor {
        crate::rivet_bail!(
            crate::error::codes::CLI_OPTION_UNSUPPORTED,
            "export '{export_name}': `state rewind` moves the cursor of an export that keeps one \
             (incremental, keyset_incremental, MongoDB full with resume: true and page_size); this \
             export is not one, so nothing was changed."
        );
    }
    let source = config.source.try_state_key().map_err(|e| {
        crate::error::recoded(
            &e,
            crate::error::codes::CONFIG_SOURCE_CONNECTION_INVALID,
            format!(
                "export '{export_name}': `state rewind` moves the cursor this config's source \
                 holds and no other source's, and the source did not resolve — nothing was \
                 changed.\n  {e:#}"
            ),
        )
    })?;
    let dir = std::path::Path::new(config_path).parent();
    let dir = dir.unwrap_or_else(|| std::path::Path::new("."));
    let plan = crate::plan::build_plan(&config, &export, dir, false, false, false, params)?;
    let _held =
        super::chunked::claim_export_progress(&state, export_name, &source, "rewind its cursor")?;
    let stored = state.get(export_name, &source)?.last_cursor_value;
    let Some(last) = last_delivery_verdict(
        &config,
        &plan.destination,
        &export,
        &state,
        stored.as_deref(),
    )?
    else {
        println!(
            "Export '{export_name}': no run of it delivered a part to this destination, or the \
             destination keeps no objects; nothing to rewind."
        );
        return Ok(());
    };
    let gate = Gate {
        class: ModeClass::Cursor,
        resume: false,
    };
    match &last.inspection.verdict {
        PrefixVerdict::CompleteGone { parts } => {
            let Some(bound) = rewind_bound(parts) else {
                return Err(unrecorded(
                    export_name,
                    &last.run_id,
                    export.declared_name(),
                ));
            };
            let keyset = crate::plan::build::continued_key(&config, &export).is_some();
            let bound = trusted_low(&state, export_name, &last.run_id, keyset, parts, bound)?;
            let Some(held) = stored.as_deref() else {
                println!(
                    "Export '{export_name}' holds no stored cursor on this source: its next plain run reads every row; nothing to rewind."
                );
                return Ok(());
            };
            if let Some(b) = bound.as_deref()
                && !below(b, held)
            {
                return Err(not_below(export_name, &last.run_id, held, b));
            }
            let done = state.rewind_cursor(export_name, &source, &last.run_id, bound.as_deref())?;
            let Some(done) = done else {
                println!(
                    "Export '{export_name}' holds no stored cursor on this source; nothing to rewind."
                );
                return Ok(());
            };
            report(
                &state,
                export_name,
                &source,
                &last.run_id,
                parts,
                (done.was, bound),
                &done.resume,
            )
        }
        PrefixVerdict::Lost => Err(unrecorded(
            export_name,
            &last.run_id,
            export.declared_name(),
        )),
        PrefixVerdict::Unreadable { .. } => Err(refusal_error(
            &export,
            &last.inspection.verdict,
            Refusal::Unreadable,
            last.read_cause,
            gate,
        )),
        _ => {
            println!(
                "Export '{export_name}': every part run '{}' delivered is at the prefix; nothing to rewind.",
                last.run_id
            );
            Ok(())
        }
    }
}

/// The refusal for a gone range the state cannot name: the run's parts carry no recorded cursor bound, or the delivery is gone.
fn unrecorded(export: &str, run: &str, declared: &str) -> anyhow::Error {
    anyhow::Error::new(crate::error::CodedError::new(
        crate::error::codes::STATE_REWIND_RANGE_UNRECORDED,
        format!(
            "export '{export}': `state rewind` has no cursor to go back to: what run '{run}' \
             delivered is gone and the range of the gone part is not recorded, so nothing was \
             changed. Run `rivet state reset -c <config> --export {declared}` and point the \
             export at a fresh destination prefix, then `rivet run -c <config> --export \
             {declared}`: that exports every row again."
        ),
    ))
}

/// Whether `bound` is known to sort strictly below the stored cursor `held`.
fn below(bound: &str, held: &str) -> bool {
    super::single::cursor_is_past(held, bound) == Some(true)
}

/// A keyset run's own recorded low is its first row's key on a first pass, an inclusive bound: it counts only when it is the high of the last page logged before the run, else the cursor is cleared.
fn trusted_low(
    state: &StateStore,
    export: &str,
    run: &str,
    keyset: bool,
    parts: &[GonePart],
    bound: Option<String>,
) -> Result<Option<String>> {
    let run_low = matches!(
        parts.first().map(|p| &p.range),
        Some(super::prefix_verdict::PartRange::RunOnly { .. })
    );
    if !(keyset && run_low) || bound.is_none() {
        return Ok(bound);
    }
    let before = state.last_page_high_before(export, run)?;
    Ok(bound.filter(|b| before.as_deref() == Some(b.as_str())))
}

/// The refusal for a gone range whose low bound is not below the stored cursor: moving there would skip rows, never read them again.
fn not_below(export: &str, run: &str, held: &str, bound: &str) -> anyhow::Error {
    anyhow::Error::new(crate::error::CodedError::new(
        crate::error::codes::STATE_REWIND_RANGE_UNRECORDED,
        format!(
            "export '{export}': `state rewind` would move the cursor from `{held}` to `{bound}`, \
             the low bound of the part run '{run}' lost, and that bound is not below the stored \
             cursor (or the two cannot be ordered), so moving there could skip rows; nothing was \
             changed. Run `rivet state reset -c <config> --export {export}` and point the export at \
             a fresh destination prefix, then `rivet run -c <config> --export {export}`: that \
             exports every row again."
        ),
    ))
}

/// Print what changed and how to undo it, then journal the rewind.
fn report(
    state: &StateStore,
    export: &str,
    source: &str,
    run: &str,
    parts: &[GonePart],
    (was, now): (Option<String>, Option<String>),
    resume: &Option<(String, Option<String>)>,
) -> Result<()> {
    let shown = |c: &Option<String>| {
        c.as_deref()
            .map_or("(none)".to_string(), |v| format!("`{v}`"))
    };
    let gone: Vec<&str> = parts.iter().map(|p| p.path.as_str()).collect();
    let message = format!(
        "cursor {} -> {} on source `{source}`; run '{run}' marked `{}`, its gone part(s): {}",
        shown(&was),
        shown(&now),
        crate::state::REWOUND,
        gone.join(", ")
    ) + &resume.as_ref().map_or(String::new(), |(r, _)| {
        format!("; interrupted run '{r}' abandoned, its committed pages are read again")
    });
    let at = chrono::Utc::now().format("%Y%m%dT%H%M%S%.3f");
    let mut journal = RunJournal::new(format!("{export}_rewind_{at}"), export);
    journal.record(RunEvent::Warning {
        context: REWOUND_CONTEXT.into(),
        message: message.clone(),
    });
    journal.record(RunEvent::RunCompleted {
        status: REWOUND_CONTEXT.into(),
        error_message: None,
        duration_ms: 0,
    });
    println!(
        "Rewound export '{export}': {message}.\n  The next plain run of the export reads the rows after {} again; parts of run '{run}' that are still at the prefix are delivered a second time.\n  To undo, in the state database: {}",
        shown(&now),
        undo_sql(export, source, run, &was, resume)
    );
    state.store_journal(&journal)?;
    Ok(())
}

/// The two statements that put the cursor, an abandoned resume anchor and the run row back as they were.
fn undo_sql(
    export: &str,
    source: &str,
    run: &str,
    was: &Option<String>,
    resume: &Option<(String, Option<String>)>,
) -> String {
    let quote = |v: &str| format!("'{}'", v.replace('\'', "''"));
    let cursor = was.as_deref().map_or("NULL".to_string(), quote);
    let anchor = resume.as_ref().map_or(String::new(), |(r, owner)| {
        format!(
            ", resume_run_id = {}, resume_owner = {}",
            quote(r),
            owner.as_deref().map_or("NULL".to_string(), quote)
        )
    });
    format!(
        "UPDATE export_state SET last_cursor_value = {cursor}{anchor} WHERE export_name = {} AND prefix = {}; UPDATE run_status SET status = 'success' WHERE run_id = {};",
        quote(export),
        quote(source),
        quote(run)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The undo restores the cursor and the run row, quoting a value that holds a quote.
    #[test]
    fn the_undo_names_both_rows_and_quotes_values() {
        let sql = undo_sql("o'rders", "pg", "r1", &Some("45".into()), &None);
        assert_eq!(
            sql,
            "UPDATE export_state SET last_cursor_value = '45' WHERE export_name = 'o''rders' AND prefix = 'pg'; UPDATE run_status SET status = 'success' WHERE run_id = 'r1';"
        );
        assert!(undo_sql("o", "pg", "r1", &None, &None).contains("= NULL WHERE"));
        assert!(
            undo_sql("o", "pg", "r1", &None, &Some(("r2".into(), None)))
                .contains("resume_run_id = 'r2', resume_owner = NULL WHERE")
        );
    }

    /// A rewind only goes down: a bound above, equal to or not comparable with the stored cursor is not below it.
    #[test]
    fn a_rewind_bound_must_sort_below_the_stored_cursor() {
        assert!(below("40", "45"));
        assert!(below("9", "10"));
        assert!(!below("45", "45"));
        assert!(!below("50", "45"));
        assert!(!below("2026-01-01", "2026-01-01T00:00:00"));
    }

    /// A keyset run's own low is kept only when an earlier page ended there; a plain incremental run's low is the cursor before it and stays.
    #[test]
    fn a_keyset_runs_own_low_counts_only_after_an_earlier_page() {
        use super::super::prefix_verdict::PartRange;
        let s = StateStore::open_in_memory().unwrap();
        let gone = |lo: &str| GonePart {
            path: "p".into(),
            presence: crate::pipeline::manifest_reconcile::PartPresence::Missing,
            range: PartRange::RunOnly {
                lo: Some(lo.into()),
                hi: Some("99".into()),
            },
        };
        let low = |keyset, lo: &str| {
            trusted_low(&s, "orders", "r2", keyset, &[gone(lo)], Some(lo.into())).unwrap()
        };
        assert_eq!(low(true, "1"), None, "a first pass's first key is cleared");
        assert_eq!(
            low(false, "1").as_deref(),
            Some("1"),
            "incremental keeps its low"
        );
        for (run, hi) in [("r1", "20"), ("r2", "30")] {
            s.record_file(crate::state::FilePart {
                run_id: run,
                export_name: "orders",
                file_name: run,
                rows: 1,
                bytes: 1,
                format: "parquet",
                compression: None,
                cursor_high: Some(hi),
            })
            .unwrap();
        }
        assert_eq!(
            low(true, "20").as_deref(),
            Some("20"),
            "the earlier page's high stays"
        );
    }
}
