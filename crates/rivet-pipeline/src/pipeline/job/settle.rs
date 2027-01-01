//! The settle window of a time cursor: its warnings and its check.

use crate::error::Result;
use crate::plan::ResolvedRunPlan;

/// A settle column must be a date/timestamp: the window compares it with the source clock.
pub(crate) fn settle_columns_are_temporal(
    plan: &ResolvedRunPlan,
    mappings: Option<&[crate::types::TypeMapping]>,
) -> Result<()> {
    let (Some(inc), Some(mappings)) = (plan.strategy.incremental_plan(), mappings) else {
        return Ok(());
    };
    for name in inc.settle_columns() {
        let Some(m) = mappings.iter().find(|m| m.column_name == name) else {
            continue;
        };
        if !matches!(
            m.rivet_type,
            crate::types::RivetType::Date | crate::types::RivetType::Timestamp { .. }
        ) {
            crate::rivet_bail!(
                crate::error::codes::CONFIG_SETTLE_COLUMN_NOT_TEMPORAL,
                "export '{}': settle column `{name}` is {}, not a date/timestamp — the settle \
                 window compares it against the source clock. Point `settle.column` at the \
                 row's insert/update time (the cursor is used when `settle.column` is omitted).",
                plan.export_name,
                m.source_native_type
            );
        }
    }
    Ok(())
}

/// Print the unsettled-cursor warning once, then apply the settle-column gate.
pub(crate) fn warn_then_check_settle(
    plan: &ResolvedRunPlan,
    mappings: Option<&[crate::types::TypeMapping]>,
) -> Result<()> {
    if let Some(w) = unsettled_cursor_warning(plan, mappings) {
        log::warn!(target: "rivet_pipeline::pipeline::job", "{w}");
    }
    settle_columns_are_temporal(plan, mappings)
}

/// The warning for a run that continues past a stored value and can so pass a row that appears late, or None.
pub(crate) fn unsettled_cursor_warning(
    plan: &ResolvedRunPlan,
    mappings: Option<&[crate::types::TypeMapping]>,
) -> Option<String> {
    match plan.strategy.incremental_plan() {
        Some(inc) if inc.settle.is_some() => None,
        Some(inc) => unsettled_timestamp_warning(plan, inc, mappings?)
            .or_else(|| late_row_warning(plan, inc.cursor_identity())),
        None if plan.strategy.continues_stored_cursor() => {
            late_row_warning(plan, plan.strategy.cursor_identity()?)
        }
        None => None,
    }
}

/// The warning for a read that continues past the last `key` of the run before.
fn late_row_warning(plan: &ResolvedRunPlan, key: String) -> Option<String> {
    use crate::config::capability::EngineCapabilities as _;
    let warns = seeded!("continued-key-read-says-nothing-of-late-rows", false, true);
    warns.then(|| {
        format!(
            "export '{}': each run reads only `{key}` above the last one read before — a row that \
             appears after a run with a lower `{key}` is never exported, and the run still exits 0 \
             (a transaction that commits late, ids made out of order). {}",
            plan.export_name,
            plan.source.source_type.keyset_rules().late_key_remedy,
        )
    })
}

/// The warning for an unsettled incremental cursor whose every column is date/time, or None.
fn unsettled_timestamp_warning(
    plan: &ResolvedRunPlan,
    inc: &crate::plan::IncrementalCursorPlan,
    mappings: &[crate::types::TypeMapping],
) -> Option<String> {
    let coalesced = inc.mode == crate::config::IncrementalCursorMode::Coalesce;
    let fallback = inc.fallback_column.as_deref().filter(|_| coalesced);
    let natives = std::iter::once(inc.primary_column.as_str())
        .chain(fallback)
        .map(|c| {
            mappings
                .iter()
                .find(|m| m.column_name.eq_ignore_ascii_case(c))
                .filter(|m| {
                    matches!(
                        m.rivet_type,
                        crate::types::RivetType::Date | crate::types::RivetType::Timestamp { .. }
                    )
                })
                .map(|m| m.source_native_type.as_str())
        })
        .collect::<Option<Vec<_>>>()?;
    let native = natives.first()?;
    Some(format!(
        "export '{}': incremental cursor `{}` is a {native} column and `settle` is not set — a \
         row committed late, or re-stamped with a value equal to or older than the stored cursor, \
         is never exported (the filter is `cursor > last`). Add `settle: {{ after: <longer than \
         your longest write transaction> }}` to this export to hold rows back until they are \
         older than that by the source clock",
        plan.export_name,
        inc.cursor_identity(),
    ))
}

#[cfg(test)]
mod tests {
    use crate::pipeline::job::settle::{
        settle_columns_are_temporal, unsettled_cursor_warning, warn_then_check_settle,
    };
    use crate::pipeline::job::test_support::chunked_plan_with_quality;
    use crate::plan::ExtractionStrategy;

    /// The no-settle warning names a date/time cursor in its pinned text, another cursor in the text of a late row, and stays silent under a set `settle`.
    #[test]
    fn a_date_time_cursor_without_settle_warns_in_pinned_text() {
        use crate::config::IncrementalCursorMode::{Coalesce, SingleColumn};
        use crate::plan::{ExtractionStrategy, IncrementalCursorPlan, SettlePlan};
        use crate::types::{RivetType, SourceColumn, TimeUnit, TypeMapping};
        let col = |name: &str, native: &str, t: RivetType| {
            TypeMapping::from_source(&SourceColumn::simple(name, native, true), t)
        };
        let ts = RivetType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: None,
        };
        let mappings = [
            col("id", "bigint", RivetType::Int64),
            col("updated_at", "timestamp without time zone", ts.clone()),
            col("created_at", "date", RivetType::Date),
        ];
        let with = |primary: &str, fallback: Option<&str>, mode, settle| {
            let mut plan = chunked_plan_with_quality(None);
            plan.strategy = ExtractionStrategy::Incremental(IncrementalCursorPlan {
                primary_column: primary.into(),
                fallback_column: fallback.map(Into::into),
                mode,
                settle,
            });
            unsettled_cursor_warning(&plan, Some(&mappings))
        };
        let expected = "export 'orders': incremental cursor `updated_at` is a timestamp without time zone column and `settle` is not set — a row committed late, or re-stamped with a value equal to or older than the stored cursor, is never exported (the filter is `cursor > last`). Add `settle: { after: <longer than your longest write transaction> }` to this export to hold rows back until they are older than that by the source clock";
        assert_eq!(
            with("updated_at", None, SingleColumn, None).as_deref(),
            Some(expected)
        );
        let id = "export 'orders': each run reads only `id` above the last one read before — a row that appears after a run with a lower `id` is never exported, and the run still exits 0 (a transaction that commits late, ids made out of order). Use `mode: cdc` when no row may be missed, or `mode: incremental` with `settle: { column: <the row's insert time>, after: <longer than your longest write transaction> }`";
        assert_eq!(with("id", None, SingleColumn, None).as_deref(), Some(id));
        let settle = Some(SettlePlan {
            column: None,
            after_secs: 2,
        });
        assert!(with("updated_at", None, SingleColumn, settle.clone()).is_none());
        assert!(with("id", None, SingleColumn, settle).is_none());
        let coalesce = with("updated_at", Some("created_at"), Coalesce, None).unwrap();
        assert!(coalesce.contains("cursor `coalesce(updated_at,created_at)` is a timestamp"));
        let late =
            |w: Option<String>| w.is_some_and(|w| w.contains("above the last one read before"));
        assert!(late(with("id", Some("created_at"), Coalesce, None)));
        assert!(late(with("updated_at", Some("id"), Coalesce, None)));
        assert!(late(with("id", Some("created_at"), SingleColumn, None)));
        assert!(unsettled_cursor_warning(&chunked_plan_with_quality(None), None).is_none());
    }

    /// A keyset read continued past the last key warns with the remedy of its engine; a whole re-read does not.
    #[test]
    fn a_continued_key_warns_of_late_rows() {
        use crate::config::SourceType;
        use crate::plan::KeysetPlan;
        let warned = |engine, incremental| {
            let mut plan = chunked_plan_with_quality(None);
            plan.source.source_type = engine;
            plan.strategy = ExtractionStrategy::Keyset(KeysetPlan {
                key_column: "_id".into(),
                chunk_size: 10,
                checkpoint: true,
                incremental,
                parallel: 1,
                key_rest: Vec::new(),
            });
            unsettled_cursor_warning(&plan, None)
        };
        let expected = "export 'orders': each run reads only `_id` above the last one read before — a row that appears after a run with a lower `_id` is never exported, and the run still exits 0 (a transaction that commits late, ids made out of order). Use `mode: cdc` (it needs a replica set) when no document may be missed, or remove `resume` to read the whole collection every run";
        assert_eq!(warned(SourceType::Mongo, true).as_deref(), Some(expected));
        assert!(warned(SourceType::Mongo, false).is_none());
        for engine in SourceType::ALL
            .into_iter()
            .filter(|e| *e != SourceType::Mongo)
        {
            let said = warned(engine, true).unwrap();
            assert!(said.contains("`mode: incremental` with `settle:"), "{said}");
            assert!(warned(engine, false).is_none());
        }
    }

    #[test]
    fn a_settle_column_that_is_not_temporal_fails_before_the_query_runs() {
        use crate::plan::{ExtractionStrategy, IncrementalCursorPlan, SettlePlan};
        use crate::types::{RivetType, TypeFidelity, TypeMapping};
        let mapping = |name: &str, native: &str, rivet_type: RivetType| TypeMapping {
            column_name: name.into(),
            source_native_type: native.into(),
            arrow_type: crate::types::rivet_type_to_arrow(&rivet_type),
            rivet_type,
            fidelity: TypeFidelity::Exact,
            nullable: true,
            warnings: Vec::new(),
            delivery: crate::types::Delivery::Native,
            refusal: None,
            once_probed_as: None,
            number: None,
        };
        let mappings = [
            mapping("id", "bigint", RivetType::Int64),
            mapping(
                "ts",
                "timestamptz",
                RivetType::Timestamp {
                    unit: crate::types::TimeUnit::Microsecond,
                    timezone: Some("UTC".into()),
                },
            ),
            mapping("d", "date", RivetType::Date),
            mapping("v", "text", RivetType::String),
        ];
        let mut plan = chunked_plan_with_quality(None);
        let settled = |column: Option<&str>| {
            ExtractionStrategy::Incremental(IncrementalCursorPlan {
                primary_column: "id".into(),
                fallback_column: None,
                mode: crate::config::IncrementalCursorMode::SingleColumn,
                settle: Some(SettlePlan {
                    column: column.map(String::from),
                    after_secs: 60,
                }),
            })
        };
        plan.strategy = settled(Some("ts"));
        assert!(settle_columns_are_temporal(&plan, Some(&mappings)).is_ok());
        plan.strategy = settled(Some("d"));
        assert!(settle_columns_are_temporal(&plan, Some(&mappings)).is_ok());
        plan.strategy = settled(Some("v"));
        let err = settle_columns_are_temporal(&plan, Some(&mappings))
            .unwrap_err()
            .to_string();
        assert!(err.contains("settle column `v` is text"), "{err}");
        plan.strategy = settled(None);
        let err = settle_columns_are_temporal(&plan, Some(&mappings))
            .unwrap_err()
            .to_string();
        assert!(err.contains("settle column `id` is bigint"), "{err}");
        assert!(
            settle_columns_are_temporal(&plan, None).is_ok(),
            "no probe: the sink's own check is the backstop"
        );
        plan.strategy = settled(Some("absent"));
        assert!(settle_columns_are_temporal(&plan, Some(&mappings)).is_ok());

        plan.strategy = settled(Some("ts"));
        assert!(warn_then_check_settle(&plan, Some(&mappings)).is_ok());
        plan.strategy = settled(Some("v"));
        let err = warn_then_check_settle(&plan, Some(&mappings)).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_CONFIG_SETTLE_COLUMN_NOT_TEMPORAL", 1);
        assert!(
            err.to_string().contains("settle column `v` is text"),
            "{err}"
        );
    }
}
