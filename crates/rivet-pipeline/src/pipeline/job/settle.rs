//! The settle window of a time cursor: its warnings and its check.

use crate::error::Result;
use crate::plan::{ExtractionStrategy, ResolvedRunPlan};

/// A settle column must be a date/timestamp: the window compares it with the source clock.
fn settle_columns_are_temporal(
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

/// The `time_column` of a window must hold what the window is compared with: days, or epoch seconds under `time_column_type: unix`.
fn window_column_is_comparable(
    plan: &ResolvedRunPlan,
    mappings: Option<&[crate::types::TypeMapping]>,
) -> Result<()> {
    use crate::config::TimeColumnType;
    use crate::types::RivetType as T;
    let (
        Some(mappings),
        ExtractionStrategy::TimeWindow {
            column,
            column_type,
            ..
        },
    ) = (mappings, &plan.strategy)
    else {
        return Ok(());
    };
    let Some(m) = mappings.iter().find(|m| m.column_name == *column) else {
        return Ok(());
    };
    let temporal = matches!(m.rivet_type, T::Date | T::Timestamp { .. });
    let (comparable, holds, remedy) = match column_type {
        TimeColumnType::Timestamp => (
            !matches!(
                m.rivet_type,
                T::Bool
                    | T::Int16
                    | T::Int32
                    | T::Int64
                    | T::UInt64
                    | T::Float32
                    | T::Float64
                    | T::Decimal { .. }
                    | T::Time { .. }
                    | T::Interval
            ),
            "a date, a timestamp or an ISO text",
            "name such a column, or set `time_column_type: unix` when it holds epoch seconds",
        ),
        TimeColumnType::Unix => (
            !temporal && !matches!(m.rivet_type, T::Time { .. }),
            "epoch seconds",
            "remove `time_column_type: unix`, or name a column of epoch seconds",
        ),
    };
    if comparable || seeded!("window-column-type-unchecked", true, false) {
        return Ok(());
    }
    crate::rivet_bail!(
        crate::error::codes::CONFIG_MODE_SETTING_INVALID,
        "export '{}': time_column `{column}` is {}, and the window compares it with {holds}, so the \
         run would export wrong rows or none; nothing was read or written. To go on, {remedy}",
        plan.export_name,
        m.source_native_type
    )
}

/// Refuse to split an export into days by the column of `mapping`, whose type the server does not compare with a day.
pub(crate) fn refuse_day_split(
    export: &str,
    source: crate::config::SourceType,
    setting: &str,
    mapping: &crate::types::TypeMapping,
) -> Result<()> {
    let Some(cause) = crate::source::keyset_key::day_split_refusal(source, mapping) else {
        return Ok(());
    };
    crate::rivet_bail!(
        crate::error::codes::CONFIG_MODE_SETTING_INVALID,
        "export '{export}': {setting} `{}` {cause}, so its rows would fall outside every day; nothing \
         was read or written. To go on, read it as a date through `query:` \
         (`CAST(<column> AS DATE) AS <name>`) and name that column",
        mapping.column_name
    )
}

/// The `chunk_column` of a plan that splits by days is one the server compares with a day.
fn day_chunks_are_comparable(
    plan: &ResolvedRunPlan,
    mappings: Option<&[crate::types::TypeMapping]>,
) -> Result<()> {
    let (Some(mappings), ExtractionStrategy::Chunked(chunked)) = (mappings, &plan.strategy) else {
        return Ok(());
    };
    match mappings.iter().find(|m| m.column_name == chunked.column) {
        Some(mapping) if chunked.by_days.is_some() => refuse_day_split(
            &plan.export_name,
            plan.source.source_type,
            "chunk_column",
            mapping,
        ),
        _ => Ok(()),
    }
}

/// Every column the plan compares with time holds time: the settle columns, the `time_column` and the `chunk_column` of day chunks.
pub(crate) fn time_columns_are_comparable(
    plan: &ResolvedRunPlan,
    mappings: Option<&[crate::types::TypeMapping]>,
) -> Result<()> {
    settle_columns_are_temporal(plan, mappings)?;
    window_column_is_comparable(plan, mappings)?;
    day_chunks_are_comparable(plan, mappings)
}

/// Print the unsettled-cursor warning once, then apply the settle-column gate.
pub(crate) fn warn_then_check_settle(
    plan: &ResolvedRunPlan,
    mappings: Option<&[crate::types::TypeMapping]>,
) -> Result<()> {
    if let Some(w) = unsettled_cursor_warning(plan, mappings) {
        log::warn!(target: "rivet_pipeline::pipeline::job", "{w}");
    }
    time_columns_are_comparable(plan, mappings)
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
        settle_columns_are_temporal, time_columns_are_comparable, unsettled_cursor_warning,
        warn_then_check_settle,
    };
    use crate::pipeline::job::test_support::chunked_plan_with_quality;
    use crate::plan::ExtractionStrategy;

    /// A window compared with days takes a date, a timestamp or any type that can hold a text, one of epoch seconds takes none of them but a text; any other column, or none described, is left to its own check.
    #[test]
    fn a_time_column_the_window_cannot_compare_is_refused() {
        use crate::config::TimeColumnType::{Timestamp, Unix};
        use crate::types::TimeUnit::Microsecond;
        use crate::types::{RivetType, SourceColumn, TypeMapping};
        let mapping = |name: &str, native: &str, rivet_type: RivetType| {
            TypeMapping::from_source(&SourceColumn::simple(name, native, false), rivet_type)
        };
        let types = [
            ("date", RivetType::Date, true, false),
            (
                "timestamp",
                RivetType::Timestamp {
                    unit: Microsecond,
                    timezone: None,
                },
                true,
                false,
            ),
            ("text", RivetType::String, true, true),
            ("bigint", RivetType::Int64, false, true),
            ("bit", RivetType::UInt64, false, true),
            ("enum", RivetType::Enum, true, true),
            ("json", RivetType::Json, true, true),
            (
                "citext",
                RivetType::Unsupported {
                    native_type: "citext".into(),
                    reason: "unmapped".into(),
                },
                true,
                true,
            ),
            ("time", RivetType::Time { unit: Microsecond }, false, false),
        ];
        let mut plan = chunked_plan_with_quality(None);
        for (native, rivet_type, days, seconds) in types {
            let mappings = [mapping("at", native, rivet_type)];
            for (column_type, comparable) in [(Timestamp, days), (Unix, seconds)] {
                plan.strategy = ExtractionStrategy::TimeWindow {
                    column: "at".into(),
                    column_type,
                    days_window: 7,
                };
                let got = time_columns_are_comparable(&plan, Some(&mappings));
                if comparable {
                    got.unwrap();
                    continue;
                }
                let err = got.expect_err(native);
                crate::error::assert_coded(&err, "RIVET_CONFIG_MODE_SETTING_INVALID", 1);
                let text = err.to_string();
                let named = format!("time_column `at` is {native}");
                assert!(text.contains(&named), "{text}");
                assert!(text.contains("`time_column_type: unix`"), "{text}");
            }
        }
        assert!(time_columns_are_comparable(&plan, None).is_ok());
        let other = [mapping("id", "time", RivetType::Date)];
        assert!(time_columns_are_comparable(&plan, Some(&other)).is_ok());
    }

    /// Day chunks over a column sorted by its type first are refused, over another column or by another size they are not.
    #[test]
    fn day_chunks_over_a_variant_are_refused() {
        use crate::config::SourceType::{Mssql, Mysql};
        use crate::types::{RivetType, SourceColumn, TypeMapping};
        for (source, native, rivet_type, by_days, refused) in [
            (Mssql, "ssvariant", RivetType::String, Some(1), true),
            (Mssql, "ssvariant", RivetType::String, None, false),
            (Mssql, "varchar", RivetType::String, Some(1), false),
            (Mysql, "json", RivetType::Json, Some(1), false),
        ] {
            let mut plan = chunked_plan_with_quality(None);
            plan.source.source_type = source;
            plan.strategy = ExtractionStrategy::Chunked(crate::plan::ChunkedPlan {
                column: "at".into(),
                chunk_size: 10,
                chunk_count: None,
                parallel: 1,
                by_days,
                checkpoint: false,
                max_attempts: 1,
            });
            let column = SourceColumn::simple("at", native, false);
            let mappings = [TypeMapping::from_source(&column, rivet_type)];
            let got = time_columns_are_comparable(&plan, Some(&mappings));
            assert!(time_columns_are_comparable(&plan, None).is_ok());
            if !refused {
                got.unwrap();
                continue;
            }
            let err = got.unwrap_err();
            crate::error::assert_coded(&err, "RIVET_CONFIG_MODE_SETTING_INVALID", 1);
            assert!(
                err.to_string()
                    .contains("chunk_column `at` is a SQL_VARIANT")
            );
        }
    }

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
