//! **Layer: Execution** - the read-unit driver (ADR-0042 D1): the one order a unit is read, sealed and committed in.

use super::RunSummary;
use super::commit::{PartKind, UnitId};
use super::sink::{ExportSink, PipelinedSink};
use crate::error::Result;
use crate::plan::ResolvedRunPlan;
use crate::source::{self, Source};
use crate::state::StateStore;

/// The one table of crash points of the unit order, handed to `$callback` with `$carry` as `[$carry] <rows>`; the enum, its `ALL`, its hooks and the crash cells all unfold from it.
#[doc(hidden)]
#[macro_export]
macro_rules! for_each_unit_phase {
    ($callback:ident $(, $carry:tt)*) => {
        $callback! {
            [$($carry)*]
            /// The source stream is drained and the writer is not finished.
            SourceRead => after_source_read, parks: true;
            /// A part is durable at the destination and not yet in the manifest.
            FileWrite => after_file_write, parks: false;
            /// The part is in the manifest and the cursor is not advanced.
            ManifestUpdate => after_manifest_update, parks: false;
            /// The cursor is advanced and the run's last metric is not written.
            CursorCommit => after_cursor_commit, parks: false;
        }
    };
}

macro_rules! define_unit_phase {
    ([] $($(#[doc = $doc:literal])* $variant:ident => $hook:ident, parks: $parks:literal;)+) => {
        /// A crash point of the unit order: variant `X` is the hook `after_<x>` of `RIVET_TEST_PANIC_AT`.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum UnitPhase {
            $($(#[doc = $doc])* $variant),+
        }

        impl UnitPhase {
            /// Every phase, in table order; the crash cells unfold this list.
            pub const ALL: &'static [UnitPhase] = &[$(UnitPhase::$variant),+];

            /// The `RIVET_TEST_PANIC_AT` hook of this phase.
            pub const fn hook(self) -> &'static str {
                match self {
                    $(UnitPhase::$variant => stringify!($hook)),+
                }
            }

            /// Whether a run can be parked here by `RIVET_TEST_BLOCK_AT`.
            pub const fn blocks(self) -> bool {
                match self {
                    $(UnitPhase::$variant => $parks),+
                }
            }
        }
    };
}

for_each_unit_phase!(define_unit_phase);

impl UnitPhase {
    /// Reach this phase: every test hook armed for it fires here, and nowhere else.
    pub(super) fn reach(self) {
        #[cfg(test)]
        reached::note(self);
        crate::test_hook::maybe_panic_at(self.hook());
        if self.blocks() {
            crate::test_hook::maybe_block_at(self.hook());
        }
    }
}

/// What a sealed unit leaves for its runner: the last cursor value its sink saw.
pub(super) struct SealedUnit {
    pub(super) last_cursor_value: Option<String>,
}

/// Read one whole-run unit through `src` and commit its parts; `None` when the source held no row.
pub(super) fn drive_unit(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    state: Option<&StateStore>,
    request: &source::ExportRequest<'_>,
) -> Result<Option<SealedUnit>> {
    let mut sink = read_into_sink(src, plan, request)?;

    UnitPhase::SourceRead.reach();

    sink.finish_writer()?;

    sink.drain_observations_into(&mut summary.ledger);

    log::info!(
        "export '{}': {} rows written",
        plan.export_name,
        sink.total_rows
    );

    if sink.total_rows == 0 {
        log::info!("export '{}': no data to export", plan.export_name);
        return Ok(None);
    }

    let frame = super::frame::RunnerFrame::open(plan)?;
    let (dest, ext) = (frame.dest, frame.ext);
    let ext = ext.as_str();

    let stamp = seeded!(
        "part-named-by-the-clock",
        chrono::Utc::now().format("%Y%m%d_%H%M%S_%3f").to_string(),
        super::summary::run_scoped_stamp(&summary.run_id, &plan.export_name)
    );

    if seeded!("cursor-stored-before-the-part-is-written", true, false)
        && let (Some(v), Some(st)) = (&sink.last_cursor_value, state)
    {
        st.update_with_column(&plan.progress_key(), v)?;
    }
    let (parts, wrote) = super::commit::write_sink_parts(
        dest.as_ref(),
        &mut sink,
        plan.validate.then_some(plan.format),
        |idx, count| part_file_name(&plan.export_name, &stamp, idx, count, ext),
    );
    let checksums = wrote.map(|()| sink.take_checksums());
    super::fan_in::commit_unit(
        plan,
        summary,
        state,
        UnitId::Run,
        parts,
        |part_index| PartKind::File { part_index },
        Default::default(),
        checksums,
        |_| Ok(()),
    )?;

    Ok(Some(SealedUnit {
        last_cursor_value: sink.last_cursor_value,
    }))
}

/// Stream the request's rows into a sink, the pipelined writer when it is on; a failed read is refused by code where a code fits.
fn read_into_sink(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    request: &source::ExportRequest<'_>,
) -> Result<ExportSink> {
    let refuse = |e| refuse_an_incomparable_cursor(e, request.cursor, plan);
    if PipelinedSink::enabled() {
        let mut psink = PipelinedSink::spawn(plan)?;
        let export_result = src.export(request, &mut psink);
        let sink = psink.finish()?;
        export_result.map_err(|e| refuse_a_cursor_case_miss(refuse(e), src, plan))?;
        Ok(sink)
    } else {
        let mut sink = ExportSink::new(plan)?;
        let export_result = src.export(request, &mut sink);
        export_result.map_err(|e| refuse_a_cursor_case_miss(refuse(e), src, plan))?;
        Ok(sink)
    }
}

/// A part's file name, `<export>_<run stamp>`: a `_part<N>` suffix whenever the run seals more than one part.
fn part_file_name(
    export: &str,
    stamp: &str,
    part_idx: usize,
    part_count: usize,
    ext: &str,
) -> String {
    if part_count > 1 {
        format!("{export}_{stamp}_part{part_idx}.{ext}")
    } else {
        format!("{export}_{stamp}.{ext}")
    }
}

/// `err` as `RIVET_CONFIG_CURSOR_COLUMN_CASE` when the base query names the cursor column only in another case.
fn refuse_a_cursor_case_miss(
    err: anyhow::Error,
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
) -> anyhow::Error {
    let Some(cursor) = plan.strategy.cursor_extract_column() else {
        return err;
    };
    let Ok(columns) = src
        .catalog()
        .type_mappings(&plan.base_query, &plan.column_overrides)
    else {
        return err;
    };
    let names: Vec<&str> = columns.iter().map(|c| c.column_name.as_str()).collect();
    match seeded!(
        "cursor-case-uncoded",
        Ok(()),
        crate::types::refuse_cursor_case_miss(cursor, &names)
    ) {
        Err(refusal) => refusal,
        Ok(()) => err,
    }
}

/// `err` as `RIVET_STATE_CURSOR_INCOMPARABLE` when the source refused to convert a value while a stored cursor was compared.
fn refuse_an_incomparable_cursor(
    err: anyhow::Error,
    cursor: Option<&crate::types::CursorState>,
    plan: &ResolvedRunPlan,
) -> anyhow::Error {
    let Some(value) = cursor.and_then(|c| c.last_cursor_value.as_deref()) else {
        return err;
    };
    if seeded!(
        "cursor-of-another-type-uncoded",
        true,
        !crate::error::retry::is_value_conversion(&err)
    ) {
        return err;
    }
    let column = plan
        .strategy
        .incremental_plan()
        .map(|p| p.column_for_storage_extract().to_string())
        .unwrap_or_default();
    let export = &plan.export_name;
    anyhow::Error::new(crate::error::CodedError::new(
        crate::error::codes::STATE_CURSOR_INCOMPARABLE,
        format!(
            "export '{export}': the source refused the query that compares `{column}` with the stored \
             cursor `{value}`: {err:#}\n  \
             If `{value}` is not a value of `{column}` (the state was edited, or the column changed \
             type), every run stops here.\n  \
             Hint: `rivet state reset -c <config> --export {export}` starts `{column}` over with a full \
             pass."
        ),
    ))
}

/// The phases a thread reached, in order, for the tests that grade the unit order.
#[cfg(test)]
pub(super) mod reached {
    use super::UnitPhase;
    use std::cell::RefCell;

    thread_local! {
        static TRACE: RefCell<Vec<UnitPhase>> = const { RefCell::new(Vec::new()) };
    }

    pub(super) fn note(phase: UnitPhase) {
        TRACE.with(|t| t.borrow_mut().push(phase));
    }

    /// Take and clear this thread's trace.
    pub(in crate::pipeline) fn take() -> Vec<UnitPhase> {
        TRACE.with(|t| std::mem::take(&mut *t.borrow_mut()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::test_support::test_plan;
    use std::collections::BTreeSet;

    /// The hook names the env-surface pin list declares for the unit driver under `call`.
    fn pinned_hooks(call: &str) -> BTreeSet<String> {
        let pins = include_str!("../../tests/offline/harness_env_hygiene_guard.rs");
        let prefix = format!("\"src/pipeline/unit_driver.rs {call} \\\"");
        pins.lines()
            .filter_map(|l| l.trim().strip_prefix(prefix.as_str()))
            .filter_map(|rest| rest.split_once("\\\"").map(|(name, _)| name.to_string()))
            .collect()
    }

    #[test]
    fn a_phase_hook_is_the_env_pin_the_crash_cells_arm_and_only_the_pinned_parking_phase_parks() {
        let phases = UnitPhase::ALL;
        let hooks: Vec<&str> = phases.iter().map(|p| p.hook()).collect();
        let named: BTreeSet<String> = hooks.iter().map(|h| (*h).to_string()).collect();
        assert_eq!(
            named.len(),
            hooks.len(),
            "one distinct hook per phase: {hooks:?}"
        );
        assert_eq!(
            named,
            pinned_hooks("maybe_panic_at"),
            "the hooks are the pinned panic points"
        );
        let parking = pinned_hooks("maybe_block_at");
        assert!(
            parking.is_subset(&named),
            "a parking point is a phase hook: {parking:?}"
        );
        for &phase in phases {
            assert_eq!(
                phase.blocks(),
                parking.contains(phase.hook()),
                "{phase:?} parks exactly when its hook is a pinned block point"
            );
        }
    }

    #[test]
    fn every_phase_is_listed_once_and_its_hook_is_after_its_snake_case_name() {
        let names: Vec<String> = UnitPhase::ALL.iter().map(|p| format!("{p:?}")).collect();
        let distinct: BTreeSet<&String> = names.iter().collect();
        assert_eq!(
            distinct.len(),
            names.len(),
            "no phase is listed twice: {names:?}"
        );
        for (phase, name) in UnitPhase::ALL.iter().zip(&names) {
            let mut snake = String::new();
            for (i, ch) in name.chars().enumerate() {
                if ch.is_ascii_uppercase() && i > 0 {
                    snake.push('_');
                }
                snake.push(ch.to_ascii_lowercase());
            }
            assert_eq!(phase.hook(), format!("after_{snake}"), "{name}");
        }
    }

    #[test]
    fn only_a_multi_part_run_suffixes_its_part_names() {
        assert_eq!(part_file_name("t", "ts", 0, 1, "parquet"), "t_ts.parquet");
        assert_eq!(
            part_file_name("t", "ts", 0, 2, "parquet"),
            "t_ts_part0.parquet"
        );
        assert_eq!(
            part_file_name("t", "ts", 2, 3, "parquet"),
            "t_ts_part2.parquet"
        );
    }

    #[test]
    fn only_a_conversion_error_over_a_stored_cursor_is_refused_by_code() {
        let plan = test_plan();
        let cursor = crate::types::CursorState {
            export_name: "orders".into(),
            last_cursor_value: Some("abc".into()),
            last_run_at: None,
            cursor_column: None,
        };
        let code = |e: &anyhow::Error| {
            e.downcast_ref::<crate::error::CodedError>()
                .map(|c| c.code())
        };
        let conversion = || anyhow::anyhow!("ORA-01722: invalid number");
        let refused = refuse_an_incomparable_cursor(conversion(), Some(&cursor), &plan);
        assert_eq!(code(&refused), Some("RIVET_STATE_CURSOR_INCOMPARABLE"));
        assert!(
            refused.to_string().contains("rivet state reset"),
            "{refused}"
        );
        let other = refuse_an_incomparable_cursor(
            anyhow::anyhow!("ORA-00942: table or view does not exist"),
            Some(&cursor),
            &plan,
        );
        assert_eq!(code(&other), None);
        assert_eq!(other.to_string(), "ORA-00942: table or view does not exist");
        let first_run = refuse_an_incomparable_cursor(conversion(), None, &plan);
        assert_eq!(code(&first_run), None);
    }
}
