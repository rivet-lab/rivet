//! The compaction SQL of the shared CDC builders, graded under BigQuery's dialect.

use crate::bigquery::compaction::*;

#[cfg(test)]
mod compact_tests {
    use crate::bigquery::cdc_tests::{
        CompactArm, CompactProbe, CompactRename, MergeFilter, RangeBound, compact_arm,
        compact_merge_filtered_sql, compact_probe_sql, compact_script_sql, day_windows,
        key_array_type, plan_compact_merges, time_literal, trusts_buffer_days,
    };
    use crate::load::plan::{Granularity, PartitionKey};
    use crate::types::target::{BqType, TargetColumnSpec};
    use rivet_load::facade::load::cdc::{CompactOrder, meta_spec};

    /// Only the engine whose stream refuses an UPDATE without its old partition is compacted from the buffer alone.
    #[test]
    fn only_a_mysql_change_log_trusts_the_days_of_its_buffer() {
        use crate::config::SourceType;
        let trusted: Vec<_> = SourceType::ALL
            .into_iter()
            .filter(|e| trusts_buffer_days(&CompactOrder::Cdc(*e)))
            .collect();
        assert_eq!(trusted, [SourceType::Mysql]);
        assert!(!trusts_buffer_days(&CompactOrder::Cursor(
            crate::load::cdc::CursorKey::of("ts", &[])
        )));
    }

    #[test]
    fn a_key_type_gets_an_array_element_type_only_when_in_unnest_covers_it() {
        for (t, want) in [
            (BqType::Int64, Some("INT64")),
            (BqType::String, Some("STRING")),
            (BqType::Numeric, Some("NUMERIC")),
            (BqType::BigNumeric, Some("BIGNUMERIC")),
            (BqType::Timestamp, Some("TIMESTAMP")),
            (BqType::Date, Some("DATE")),
            (BqType::DateTime, Some("DATETIME")),
            (BqType::Bool, None),
            (BqType::Float64, None),
            (BqType::Time, None),
            (BqType::Bytes, None),
            (BqType::Json, None),
            (BqType::Array(Box::new(BqType::Int64)), None),
            (BqType::PlainArray(Box::new(BqType::Int64)), None),
        ] {
            assert_eq!(key_array_type(&t.clone().into()), want, "{t}");
        }
        assert_eq!(
            key_array_type(&crate::types::target::SfType::NumberPs(38, 0).into()),
            None,
            "only a BigQuery type declares a BigQuery script variable"
        );
        let s = compact_script_sql(
            "p.d.t",
            "p.d.t__changes",
            None,
            &[
                meta_spec("id", BqType::Bytes.into()),
                meta_spec("v", BqType::Int64.into()),
                meta_spec("created_at", BqType::DateTime.into()),
            ],
            &["id".to_string()],
            crate::config::SourceType::Postgres,
            Some("created_at"),
        );
        assert!(
            !s.contains("moved") && s.contains("IF EXISTS (SELECT 1 FROM `p.d.t__changes` AS __rivet_s WHERE IFNULL(__rivet_s.__op, '') != 'insert'"),
            "a key an array cannot hold still looks moved keys up, by the semi-join: {s}"
        );
    }

    #[test]
    fn compact_arm_scripts_day_and_unprunable_keys_and_windows_the_rest() {
        let time = |c: Option<&str>, g| PartitionKey::Time {
            column: c.map(str::to_string),
            granularity: g,
        };
        let scripted = |d| CompactArm::Scripted { day_column: d };
        assert_eq!(compact_arm(None), scripted(None));
        assert_eq!(
            compact_arm(Some(&time(None, Granularity::Hour))),
            scripted(None),
            "load time"
        );
        assert_eq!(
            compact_arm(Some(&time(
                Some(crate::enrich::COL_EXPORTED_AT),
                Granularity::Month
            ))),
            scripted(None),
            "extraction stamp"
        );
        assert_eq!(
            compact_arm(Some(&time(Some("ts"), Granularity::Day))),
            scripted(Some("ts"))
        );
        for g in [Granularity::Hour, Granularity::Month, Granularity::Year] {
            assert_eq!(
                compact_arm(Some(&time(Some("ts"), g))),
                CompactArm::Windowed
            );
        }
        let range = PartitionKey::Range {
            column: "b".into(),
            start: 0,
            end: 100,
            interval: 10,
        };
        assert_eq!(compact_arm(Some(&range)), CompactArm::Windowed);
    }

    #[test]
    fn a_recovered_leftover_merges_unbounded_off_the_scripted_arm() {
        assert_eq!(CompactArm::Windowed.recovery_day_column(), None);
        assert_eq!(
            CompactArm::Scripted {
                day_column: Some("ts")
            }
            .recovery_day_column(),
            Some("ts")
        );
    }

    /// The script renames the LIVE buffer away first, and never drops it by name.
    #[test]
    fn the_compaction_script_renames_the_live_buffer_away_before_it_merges() {
        let script = |rename| {
            compact_script_sql(
                "p.d.t",
                "p.d.t__changes__merging",
                rename,
                &specs(),
                &["id".to_string()],
                crate::config::SourceType::Mysql,
                Some("created_at"),
            )
        };
        let renaming = script(Some(CompactRename {
            from_fqtn: "p.d.t__changes",
            to_bare: "t__changes__merging",
        }));

        assert!(
            renaming.contains("ALTER TABLE `p.d.t__changes` RENAME TO `t__changes__merging`;"),
            "the live buffer is renamed away: {renaming}"
        );
        assert_eq!(
            renaming.matches("`p.d.t__changes`").count(),
            1,
            "the LIVE name may appear only in the rename — every later statement must \
             work on the merging table, or an abandoned job still destroys a buffer a \
             concurrent load has refilled: {renaming}"
        );
        assert!(
            renaming.contains("DROP TABLE `p.d.t__changes__merging`;"),
            "and the DROP takes the renamed table: {renaming}"
        );
        let alter = renaming.find("ALTER TABLE").expect("the rename");
        for stmt in ["SET (n, null_keys)", "MERGE", "DROP TABLE"] {
            assert!(
                renaming.find(stmt).expect(stmt) > alter,
                "`{stmt}` must come after the rename: {renaming}"
            );
        }

        let recovering = script(None);
        assert!(
            !recovering.contains("ALTER TABLE"),
            "a recovery pass merges an ALREADY-renamed table: {recovering}"
        );
        assert!(
            recovering.contains("DROP TABLE `p.d.t__changes__merging`;"),
            "and still drops it when done: {recovering}"
        );
    }

    /// The day-key script: one job — probe, chunked `IN UNNEST(chunk)` MERGEs (≤ 4,000 days each, the base pruned to exactly those days), the NULL-keyed pass, the DROP, and the `(changes_rows, merge_jobs)` row last.
    #[test]
    fn the_compaction_script_probes_merges_by_day_list_and_drops_in_one_job() {
        let s = compact_script_sql(
            "p.d.t",
            "p.d.t__changes",
            None,
            &specs(),
            &["id".to_string()],
            crate::config::SourceType::Postgres,
            Some("created_at"),
        );
        assert!(
            s.contains(
                "SET (n, null_keys) = (SELECT AS STRUCT COUNT(*), COUNTIF(`created_at` IS NULL) FROM `p.d.t__changes`);"
            ),
            "ONE count statement over the buffer — every statement that reads a table is \
             billed a 10 MB floor: {s}"
        );
        assert!(
            s.contains(
                "SET days = (SELECT IFNULL(ARRAY_AGG(DISTINCT DATE(`created_at`) IGNORE NULLS), []) FROM `p.d.t__changes`);"
            ),
            "the days start as the buffer's own: {s}"
        );
        let unmatched = "FROM `p.d.t__changes` AS __rivet_s WHERE IFNULL(__rivet_s.__op, '') != 'insert' AND NOT EXISTS \
                         (SELECT 1 FROM `p.d.t` AS __rivet_t WHERE __rivet_t.`id` = __rivet_s.`id` AND \
                         (DATE(__rivet_t.`created_at`) IN UNNEST(days) OR __rivet_t.`created_at` IS NULL))";
        assert!(
            s.contains(&format!(
                "SET moved_bytes = (SELECT IFNULL(SUM(BYTE_LENGTH(CAST(__rivet_s.`id` AS STRING)) + 16), 0) {unmatched});"
            )),
            "only an updated/deleted key whose base row lies outside the buffer's days is looked up, \
             and the check reads the base pruned to those days: {s}"
        );
        assert!(
            s.contains("DECLARE moved ARRAY<INT64> DEFAULT [];")
                && s.contains("IF moved_bytes <= 700000 THEN")
                && s.contains("WHERE __rivet_t.`id` IN UNNEST(moved) AND EXISTS"),
            "a small moved set is found through the key's clustering, never a base scan: {s}"
        );
        assert!(
            s.contains(
                "WHERE EXISTS (SELECT 1 FROM `p.d.t__changes` AS __rivet_s WHERE __rivet_t.`id` = __rivet_s.`id` AND IFNULL(__rivet_s.__op, '') != 'insert')"
            ),
            "a moved set too large for a variable falls back to the semi-join: {s}"
        );
        assert!(s.contains("WHILE i < ARRAY_LENGTH(days) DO"), "{s}");
        assert!(s.contains("WHERE o >= i AND o < i + 4000"), "{s}");
        assert!(
            s.contains(") WHERE __rn = 1 AND DATE(`created_at`) IN UNNEST(chunk)")
                && s.contains(
                    "ON __rivet_t.`id` = __rivet_s.`id` AND (DATE(__rivet_t.`created_at`) IN UNNEST(days) OR __rivet_t.`created_at` IS NULL)"
                ),
            "winners filtered by the chunk, the base pruned to EVERY touched day plus the \
             NULL partition — never to the chunk alone: {s}"
        );
        assert!(
            s.contains("IF null_keys > 0 THEN")
                && s.contains(") WHERE __rn = 1 AND `created_at` IS NULL")
                && s.contains(
                    "ON __rivet_t.`id` = __rivet_s.`id`\nWHEN MATCHED AND __rivet_s.__op = 'delete'"
                ),
            "NULL-keyed winners merge by key alone: {s}"
        );
        let drop = s.find("DROP TABLE `p.d.t__changes`;").expect("the drop");
        let last_merge = s.rfind("MERGE `p.d.t`").expect("a merge");
        assert!(last_merge < drop, "every MERGE precedes the DROP: {s}");
        assert!(
            s.trim_end()
                .ends_with("SELECT n AS changes_rows, jobs AS merge_jobs;"),
            "{s}"
        );

        let own = compact_script_sql(
            "p.d.t",
            "p.d.t__changes",
            None,
            &specs(),
            &["id".to_string()],
            crate::config::SourceType::Mysql,
            Some("created_at"),
        );
        assert!(
            own.contains(
                "SET days = (SELECT IFNULL(ARRAY_AGG(DISTINCT DATE(`created_at`) IGNORE NULLS), []) FROM `p.d.t__changes`);\nWHILE"
            ) && !own.contains("moved")
                && own.matches("FROM `p.d.t` AS __rivet_t").count() == 0,
            "a MySQL stream refuses a partition move, so its days are the buffer's alone and \
             only the MERGE reads the base: {own}"
        );

        let plain = compact_script_sql(
            "p.d.t",
            "p.d.t__changes",
            None,
            &specs(),
            &["id".to_string()],
            crate::config::SourceType::Mysql,
            None,
        );
        assert!(
            plain.contains("IF n > 0 THEN\nMERGE `p.d.t` AS __rivet_t"),
            "{plain}"
        );
        assert!(
            plain.contains("ON __rivet_t.`id` = __rivet_s.`id`\n"),
            "unbounded: {plain}"
        );
        assert!(!plain.contains("UNNEST"), "{plain}");
        assert!(
            plain.ends_with("SELECT n AS changes_rows, IF(n > 0, 1, 0) AS merge_jobs;"),
            "{plain}"
        );

        let utc = compact_script_sql(
            "p.d.t",
            "p.d.t__changes",
            None,
            &[
                meta_spec("id", BqType::Int64.into()),
                meta_spec("created_at", BqType::Timestamp.into()),
            ],
            &["id".to_string()],
            crate::config::SourceType::Postgres,
            Some("created_at"),
        );
        assert!(
            utc.contains("SET days = (SELECT IFNULL(ARRAY_AGG(DISTINCT DATE(`created_at`, 'UTC') IGNORE NULLS), []) FROM `p.d.t__changes`);")
                && utc.contains("(DATE(__rivet_t.`created_at`, 'UTC') IN UNNEST(days) OR __rivet_t.`created_at` IS NULL))")
                && utc.contains(") WHERE __rn = 1 AND DATE(`created_at`, 'UTC') IN UNNEST(chunk)")
                && utc.contains("ON __rivet_t.`id` = __rivet_s.`id` AND (DATE(__rivet_t.`created_at`, 'UTC') IN UNNEST(days) OR __rivet_t.`created_at` IS NULL)"),
            "{utc}"
        );

        let hostile = compact_script_sql(
            "p.d.my-orders",
            "p.d.my-orders__changes",
            None,
            &[
                meta_spec("order", BqType::Int64.into()),
                meta_spec("created_at", BqType::Date.into()),
            ],
            &["order".to_string()],
            crate::config::SourceType::Postgres,
            Some("created_at"),
        );
        assert!(
            hostile.contains("MERGE `p.d.my-orders` AS __rivet_t"),
            "{hostile}"
        );
        assert!(
            hostile.contains("PARTITION BY `order` ORDER BY"),
            "{hostile}"
        );
        assert!(
            hostile.contains(
                "ON __rivet_t.`order` = __rivet_s.`order` AND (DATE(__rivet_t.`created_at`)"
            ),
            "{hostile}"
        );
        assert!(
            hostile.contains("DROP TABLE `p.d.my-orders__changes`;"),
            "{hostile}"
        );
        assert!(
            !hostile.contains(" order "),
            "never a bare reserved word: {hostile}"
        );
    }

    /// A probe that does not say where its values lie inside the partitioned days.
    fn probe(rows: u64, lo: &str, hi: &str, nulls: u64) -> CompactProbe {
        CompactProbe {
            rows,
            lo: lo.into(),
            hi: hi.into(),
            nulls,
            in_lo: String::new(),
            in_hi: String::new(),
        }
    }

    fn specs() -> Vec<TargetColumnSpec> {
        vec![
            meta_spec("id", BqType::Int64.into()),
            meta_spec("v", BqType::Int64.into()),
            meta_spec("created_at", BqType::DateTime.into()),
            meta_spec("__is_deleted", BqType::Bool.into()),
        ]
    }

    fn plan(key: Option<&PartitionKey>, p: &CompactProbe) -> Vec<String> {
        plan_compact_merges(
            "p.d.t",
            "p.d.t__changes",
            &specs(),
            &["id".to_string()],
            crate::config::SourceType::Mysql,
            key,
            p,
        )
        .expect("a plan")
    }

    /// An empty buffer plans nothing; no key plans one unbounded MERGE.
    #[test]
    fn the_compaction_plan_follows_the_probe_and_the_key() {
        let day = PartitionKey::Time {
            column: Some("created_at".into()),
            granularity: Granularity::Day,
        };
        assert!(
            plan(Some(&day), &probe(0, "", "", 0)).is_empty(),
            "nothing to merge"
        );
        let all_null_keys = plan(Some(&day), &probe(3, "", "", 3));
        assert_eq!(
            all_null_keys.len(),
            1,
            "a key with no range (every row's key NULL) merges once, unbounded"
        );
        assert!(
            all_null_keys[0].contains("ON __rivet_t.`id` = __rivet_s.`id`\n"),
            "{}",
            all_null_keys[0]
        );
        let hour = PartitionKey::Time {
            column: Some("created_at".into()),
            granularity: Granularity::Hour,
        };
        assert_eq!(
            plan(Some(&hour), &probe(4, "2024-01-01", "2024-07-18", 0)).len(),
            2,
            "hourly partitions: 4,000 of them are 166 days, so 200 days take two windows"
        );
        let month = PartitionKey::Time {
            column: Some("created_at".into()),
            granularity: Granularity::Month,
        };
        assert_eq!(
            plan(Some(&month), &probe(4, "1990-01-01", "2026-09-17", 0)).len(),
            1,
            "monthly partitions never reach the cap: one window"
        );

        let none = plan(None, &probe(7, "", "", 0));
        assert_eq!(none.len(), 1);
        assert!(
            none[0].contains("ON __rivet_t.`id` = __rivet_s.`id`\n"),
            "unbounded: {}",
            none[0]
        );
        assert!(
            none[0].contains("SET `id` = __rivet_s.`id`, `v` = __rivet_s.`v`, `created_at` = __rivet_s.`created_at`, `__is_deleted` = FALSE"),
            "the flag is set, never copied from the buffer: {}",
            none[0]
        );

        let two = plan(Some(&day), &probe(9, "2000-01-01", "2013-09-08", 0));
        assert_eq!(two.len(), 2, "5,000 days → two windows of ≤ 4,000");
        assert!(
            two[0].contains("WHERE __rn = 1 AND `created_at` >= DATETIME '2000-01-01T00:00:00' AND `created_at` < DATETIME '2010-12-14T00:00:00'"),
            "the winners of the first window: {}",
            two[0]
        );
        assert!(
            two[1].contains("WHERE __rn = 1 AND `created_at` >= DATETIME '2010-12-14T00:00:00'"),
            "{}",
            two[1]
        );
        let base_bound = "ON __rivet_t.`id` = __rivet_s.`id` AND (__rivet_t.`created_at` >= DATETIME '2000-01-01T00:00:00' AND __rivet_t.`created_at` < DATETIME '2013-09-09T00:00:00' OR __rivet_t.`created_at` IS NULL)";
        assert!(
            two[0].contains(base_bound) && two[1].contains(base_bound),
            "{}\n{}",
            two[0],
            two[1]
        );

        let with_nulls = plan(Some(&day), &probe(9, "2024-01-01", "2024-01-02", 3));
        assert_eq!(with_nulls.len(), 2, "one window + the NULL set");
        assert!(
            with_nulls[1].contains("WHERE __rn = 1 AND `created_at` IS NULL"),
            "{}",
            with_nulls[1]
        );

        let range = PartitionKey::Range {
            column: "bucket".into(),
            start: 0,
            end: 1_000_000,
            interval: 10,
        };
        let stepped = plan(Some(&range), &probe(5, "0", "45000", 1));
        assert_eq!(
            stepped.len(),
            3,
            "45,001 keys at 10 × 4,000 per job → two windows + NULLs"
        );
        assert!(
            stepped[0].contains("`bucket` >= 0 AND `bucket` < 40000"),
            "{}",
            stepped[0]
        );
        assert!(
            stepped[1].contains("`bucket` >= 40000 AND `bucket` < 80000"),
            "{}",
            stepped[1]
        );

        let stray = plan(Some(&range), &probe(5, "0", "4000000000", 0));
        assert_eq!(stray.len(), 1, "{stray:?}");
        assert!(
            stray[0].contains("ON __rivet_t.`id` = __rivet_s.`id`\n"),
            "{}",
            stray[0]
        );

        let eot = plan(Some(&month), &probe(2, "9999-01-01", "9999-12-31", 0));
        assert_eq!(eot.len(), 1, "{eot:?}");
        assert!(
            !eot[0].contains("10000")
                && eot[0].contains("WHERE __rn = 1 AND `created_at` >= DATETIME '9999-01-01T00:00:00'\n")
                && eot[0].contains("ON __rivet_t.`id` = __rivet_s.`id` AND (__rivet_t.`created_at` >= DATETIME '9999-01-01T00:00:00' OR __rivet_t.`created_at` IS NULL)"),
            "no upper bound past the last day: {}",
            eot[0]
        );

        let long_month = plan(Some(&month), &probe(4, "1600-01-01", "2000-01-01", 0));
        assert_eq!(long_month.len(), 2, "146,000 days at 112,000 per window");
        assert_eq!(plan(Some(&range), &probe(5, "0", "45000", 0)).len(), 2);
        let range_nulls = plan(Some(&range), &probe(2, "", "", 2));
        assert_eq!(range_nulls.len(), 1);
        assert!(
            range_nulls[0].contains("ON __rivet_t.`id` = __rivet_s.`id`\n"),
            "{}",
            range_nulls[0]
        );

        let err = plan_compact_merges(
            "p.d.t",
            "p.d.t__changes",
            &specs(),
            &["id".to_string()],
            crate::config::SourceType::Mysql,
            Some(&day),
            &probe(1, "not-a-date", "x", 0),
        )
        .unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_LOAD_WAREHOUSE_ANSWER_UNREADABLE")
        );
        let err = err.to_string();
        assert!(
            err.contains("cannot read the buffer's `created_at` range"),
            "{err}"
        );
        let err = plan_compact_merges(
            "p.d.t",
            "p.d.t__changes",
            &specs(),
            &["id".to_string()],
            crate::config::SourceType::Mysql,
            Some(&range),
            &probe(1, "low", "high", 0),
        )
        .unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_LOAD_WAREHOUSE_ANSWER_UNREADABLE")
        );
    }

    /// A time key's value outside the partitioned days sits in the one unpartitioned partition.
    #[test]
    fn a_time_key_outside_the_partitioned_days_is_one_window_per_side() {
        let hour = PartitionKey::Time {
            column: Some("created_at".into()),
            granularity: Granularity::Hour,
        };
        let probe = |lo: &str, hi: &str, in_lo: &str, in_hi: &str| CompactProbe {
            rows: 2,
            lo: lo.into(),
            hi: hi.into(),
            nulls: 0,
            in_lo: in_lo.into(),
            in_hi: in_hi.into(),
        };
        let eot = plan(
            Some(&hour),
            &probe("2026-10-01", "9999-12-31", "2026-10-01", "2026-10-15"),
        );
        assert_eq!(eot.len(), 2, "the days inside and the sentinel");
        assert!(
            eot[0].contains("WHERE __rn = 1 AND `created_at` >= DATETIME '2026-10-01T00:00:00' AND `created_at` < DATETIME '2026-10-16T00:00:00'")
                && eot[1].contains("WHERE __rn = 1 AND `created_at` >= DATETIME '2160-01-01T00:00:00'\n"),
            "{eot:?}"
        );
        let outside = plan(
            Some(&hour),
            &probe("0001-01-01", "9999-12-31", "none", "none"),
        );
        assert_eq!(outside.len(), 2, "nothing inside: one window per side");
        assert!(
            outside[0].contains("`created_at` >= DATETIME '0001-01-01T00:00:00' AND `created_at` < DATETIME '1960-01-01T00:00:00'")
                && outside[1].contains("`created_at` >= DATETIME '2160-01-01T00:00:00'\n"),
            "{outside:?}"
        );
        let below = plan(
            Some(&hour),
            &probe("1900-01-01", "2024-07-18", "2024-01-01", "2024-07-18"),
        );
        assert_eq!(below.len(), 3, "one window below, 200 days inside in two");
        for merge in &outside {
            assert!(
                merge.contains("ON __rivet_t.`id` = __rivet_s.`id` AND (__rivet_t.`created_at` >= DATETIME '0001-01-01T00:00:00' OR __rivet_t.`created_at` IS NULL)"),
                "the base stays bounded by the whole touched span: {merge}"
            );
        }
        let half = plan(Some(&hour), &probe("2026-10-01", "9999-12-31", "none", ""));
        assert_eq!(
            half.len(),
            295,
            "one side read is not a reading: the clamped span"
        );
        let unread = plan(Some(&hour), &probe("2026-10-01", "9999-12-31", "", ""));
        assert_eq!(
            unread.len(),
            295,
            "48,669 days in 166-day steps, then the sentinel"
        );
        assert!(
            unread[293].contains("AND `created_at` < DATETIME '2160-01-01T00:00:00'")
                && unread[294].contains("`created_at` >= DATETIME '2160-01-01T00:00:00'\n"),
            "{}\n{}",
            unread[293],
            unread[294]
        );
    }

    fn bound(lo: &str, hi: &str) -> RangeBound {
        RangeBound {
            column: "created_at".into(),
            lo: lo.into(),
            hi_exclusive: hi.into(),
            all_lo: lo.into(),
            all_hi_exclusive: hi.into(),
        }
    }

    /// The MERGE upserts the latest change per key, flags a tombstone instead of deleting, un-flags a re-insert, never inserts a delete.
    #[test]
    fn compact_merge_flags_deletes_and_prunes_both_sides_by_constants() {
        let sql = compact_merge_filtered_sql(
            "p.d.orders",
            "p.d.orders__changes",
            &["id", "v", "created_at"],
            &["id"],
            &crate::config::SourceType::Mysql.into(),
            &MergeFilter::Range(bound("DATE '2000-01-01'", "DATE '2010-12-14'")),
            true,
        );
        assert!(sql.starts_with("MERGE `p.d.orders` AS __rivet_t"), "{sql}");
        assert!(sql.contains("PARTITION BY `id` ORDER BY"), "{sql}");
        assert!(
            sql.contains("FROM `p.d.orders__changes`\n  ) WHERE __rn = 1 AND `created_at` >= DATE '2000-01-01' AND `created_at` < DATE '2010-12-14'"),
            "the buffer side is bounded AFTER ranking, on the winner: {sql}"
        );
        assert!(
            sql.contains("ON __rivet_t.`id` = __rivet_s.`id` AND (__rivet_t.`created_at` >= DATE '2000-01-01' AND __rivet_t.`created_at` < DATE '2010-12-14' OR __rivet_t.`created_at` IS NULL)"),
            "the base side is bounded by the same constants, plus its NULL partition: {sql}"
        );
        assert!(
            sql.contains(
                "WHEN MATCHED AND __rivet_s.__op = 'delete' THEN UPDATE SET `__is_deleted` = TRUE"
            ),
            "a tombstone flags, never deletes: {sql}"
        );
        assert!(
            sql.contains("WHEN MATCHED THEN UPDATE SET `id` = __rivet_s.`id`, `v` = __rivet_s.`v`, `created_at` = __rivet_s.`created_at`, `__is_deleted` = FALSE"),
            "an update refreshes the values and un-flags: {sql}"
        );
        assert!(
            sql.contains("WHEN NOT MATCHED AND COALESCE(__rivet_s.__op, '') != 'delete' THEN INSERT (`id`, `v`, `created_at`, `__is_deleted`) VALUES (__rivet_s.`id`, __rivet_s.`v`, __rivet_s.`created_at`, FALSE)"),
            "an insert lands live; a delete of an unknown key inserts nothing: {sql}"
        );
        assert!(
            !sql.contains("THEN DELETE"),
            "the warehouse deletes nothing: {sql}"
        );
        assert!(
            sql.contains("JSON_VALUE(__pos,'$.file')") && sql.contains("__seq DESC"),
            "{sql}"
        );
    }

    /// Rows whose partition column is NULL (a tombstone with a minimal before-image) merge on their own, unpruned, so a bounded pass cannot skip them.
    #[test]
    fn compact_merge_of_null_partition_rows_is_unbounded() {
        let sql = compact_merge_filtered_sql(
            "p.d.t",
            "p.d.t__changes",
            &["id"],
            &["id"],
            &crate::config::SourceType::Postgres.into(),
            &MergeFilter::NullKeys("created_at".to_string()),
            true,
        );
        assert!(
            sql.contains("WHERE __rn = 1 AND `created_at` IS NULL"),
            "the NULL set is chosen among the WINNERS, so a key whose latest change is \
             dated never merges here as well: {sql}"
        );
        assert!(
            sql.contains("ON __rivet_t.`id` = __rivet_s.`id`\n"),
            "no bound on the base: {sql}"
        );
    }

    /// Windows of at most `step` days cover `[lo, hi]` exactly once each.
    #[test]
    fn day_windows_cover_the_span_once_in_cap_sized_steps() {
        let lo = chrono::NaiveDate::from_ymd_opt(2000, 1, 1).unwrap();
        let hi = lo + chrono::Duration::days(4999);
        let w = day_windows(lo, hi, 4000);
        assert_eq!(w.len(), 2);
        assert_eq!(w[0].0, lo);
        assert_eq!(w[0].1, lo + chrono::Duration::days(4000));
        assert_eq!(w[1].0, w[0].1, "windows abut");
        assert_eq!(
            w[1].1,
            hi + chrono::Duration::days(1),
            "the last is half-open past hi"
        );
        assert_eq!(
            day_windows(lo, lo, 4000),
            vec![(lo, lo + chrono::Duration::days(1))]
        );
    }

    #[test]
    fn time_literals_follow_the_columns_type() {
        let d = chrono::NaiveDate::from_ymd_opt(2026, 9, 17).unwrap();
        assert_eq!(time_literal(&BqType::Date.into(), d), "DATE '2026-09-17'");
        assert_eq!(
            time_literal(&BqType::DateTime.into(), d),
            "DATETIME '2026-09-17T00:00:00'"
        );
        assert_eq!(
            time_literal(&BqType::Timestamp.into(), d),
            "TIMESTAMP '2026-09-17 00:00:00+00'"
        );
    }

    #[test]
    fn the_probe_normalises_time_keys_to_dates_and_reads_ranges_as_is() {
        let pk = ["id".to_string()];
        let t = compact_probe_sql(
            "p.d.t__changes",
            "p.d.t",
            &pk,
            Some("created_at"),
            Some(&BqType::DateTime.into()),
            false,
        );
        assert!(
            t.contains("SELECT DATE(`created_at`) AS v FROM `p.d.t__changes` UNION ALL SELECT DATE(__rivet_t.`created_at`) FROM `p.d.t` AS __rivet_t WHERE EXISTS (SELECT 1 FROM `p.d.t__changes` AS __rivet_s WHERE __rivet_t.`id` = __rivet_s.`id`)")
                && t.contains("MIN(v)")
                && t.contains("(SELECT COUNTIF(`created_at` IS NULL) FROM `p.d.t__changes`) AS null_keys"),
            "the range covers the base's rows of the buffer's keys, the NULL count is the buffer's: {t}"
        );
        assert!(
            t.contains("IFNULL(CAST(MIN(IF(v >= DATE '1960-01-01' AND v < DATE '2160-01-01', v, NULL)) AS STRING), 'none') AS in_lo")
                && t.contains("MAX(IF(v >= DATE '1960-01-01' AND v < DATE '2160-01-01', v, NULL)) AS STRING), 'none') AS in_hi"),
            "a time key reads the span inside the partitioned days: {t}"
        );
        let ts = compact_probe_sql(
            "p.d.t__changes",
            "p.d.t",
            &pk,
            Some("created_at"),
            Some(&BqType::Timestamp.into()),
            false,
        );
        assert!(
            ts.contains("SELECT DATE(`created_at`, 'UTC') AS v FROM `p.d.t__changes` UNION ALL SELECT DATE(__rivet_t.`created_at`, 'UTC') FROM `p.d.t` AS __rivet_t"),
            "{ts}"
        );
        let r = compact_probe_sql("p.d.t__changes", "p.d.t", &pk, Some("bucket"), None, false);
        assert!(
            r.contains("SELECT `bucket` AS v FROM `p.d.t__changes` UNION ALL SELECT __rivet_t.`bucket` FROM `p.d.t` AS __rivet_t")
                && !r.contains("DATE(")
                && !r.contains("in_lo"),
            "{r}"
        );
        let n = compact_probe_sql("p.d.t__changes", "p.d.t", &pk, None, None, false);
        assert!(
            n.contains("'' AS lo") && n.contains("0 AS null_keys"),
            "{n}"
        );
        let own = compact_probe_sql(
            "p.d.t__changes",
            "p.d.t",
            &pk,
            Some("created_at"),
            Some(&BqType::Timestamp.into()),
            true,
        );
        assert!(
            own.contains("FROM (SELECT DATE(`created_at`, 'UTC') AS v FROM `p.d.t__changes`)")
                && !own.contains("`p.d.t` AS __rivet_t"),
            "a stream that refuses a partition move ranges over the buffer alone: {own}"
        );
    }
}

#[cfg(test)]
mod compact_column_tests {
    use crate::bigquery::cdc_tests::{CompactProbe, compact_script_sql, plan_compact_merges};
    use crate::load::plan::{Granularity, PartitionKey};
    use crate::types::target::BqType;
    use rivet_load::facade::load::cdc::{flag_spec, meta_column_specs, meta_spec};

    /// A probe that does not say where its values lie inside the partitioned days.
    fn probe(rows: u64, lo: &str, hi: &str, nulls: u64) -> CompactProbe {
        CompactProbe {
            rows,
            lo: lo.into(),
            hi: hi.into(),
            nulls,
            in_lo: String::new(),
            in_hi: String::new(),
        }
    }

    /// A YEAR key steps 4,000 x 365 days, so the two partitioned centuries are ONE window.
    #[test]
    fn a_yearly_key_plans_one_window_for_the_partitioned_centuries() {
        let year = PartitionKey::Time {
            column: Some("created_at".into()),
            granularity: Granularity::Year,
        };
        let specs = vec![
            meta_spec("id", BqType::Int64.into()),
            meta_spec("created_at", BqType::DateTime.into()),
            flag_spec(&crate::bigquery::BigQuery),
        ];
        let plans = plan_compact_merges(
            "p.d.t",
            "p.d.t__changes",
            &specs,
            &["id".to_string()],
            crate::config::SourceType::Mysql,
            Some(&year),
            &probe(4, "1960-01-01", "2159-12-31", 0),
        )
        .expect("a plan");
        assert_eq!(plans.len(), 1, "73,049 days at 1,460,000 per window");
        assert!(
            plans[0].contains("__rivet_t.`created_at` >= DATETIME '1960-01-01T00:00:00'")
                && plans[0].contains("__rivet_t.`created_at` < DATETIME '2160-01-01T00:00:00'"),
            "the one window covers the whole span: {}",
            plans[0]
        );
    }

    /// The scripted MERGE carries the DATA columns only.
    #[test]
    fn the_compaction_script_merges_data_columns_only() {
        let mut specs = meta_column_specs(&crate::bigquery::BigQuery);
        specs.push(meta_spec("id", BqType::Int64.into()));
        specs.push(meta_spec("v", BqType::Int64.into()));
        specs.push(flag_spec(&crate::bigquery::BigQuery));
        let s = compact_script_sql(
            "p.d.t",
            "p.d.t__changes",
            None,
            &specs,
            &["id".to_string()],
            crate::config::SourceType::Mysql,
            None,
        );
        assert!(
            s.contains("SET `id` = __rivet_s.`id`, `v` = __rivet_s.`v`, `__is_deleted` = FALSE"),
            "data columns, then the flag the merge sets: {s}"
        );
        assert!(
            s.contains(
                "INSERT (`id`, `v`, `__is_deleted`) VALUES (__rivet_s.`id`, __rivet_s.`v`, FALSE)"
            ),
            "{s}"
        );
        for meta in ["__op", "__pos", "__seq"] {
            assert!(
                !s.contains(&format!("`{meta}` = __rivet_s.`{meta}`")),
                "the buffer's {meta} must not land in the base: {s}"
            );
        }
        assert!(
            !s.contains("`__is_deleted` = __rivet_s.`__is_deleted`"),
            "the flag is the merge's decision, not a copied column: {s}"
        );
    }
}

#[cfg(test)]
mod compact_order_tests {
    use crate::types::target::BqType;
    use rivet_load::facade::load::cdc::{CompactOrder, inc_dedup_view_sql};

    /// The compaction and the current-state view must rank ONE key the same way, or a compacted base and a view over the same rows disagree about which is latest.
    #[test]
    fn the_cursor_order_is_the_one_the_incremental_view_ranks_by() {
        let cursor = crate::load::cdc::CursorKey {
            column: "updated_at".into(),
            ty: BqType::Timestamp.into(),
        };
        let order = CompactOrder::Cursor(cursor.clone()).order_by(&crate::bigquery::BigQuery);
        let rank = "CASE WHEN __seq IS NULL THEN `updated_at` \
                    ELSE COALESCE(SAFE_CAST(__pos AS TIMESTAMP), `updated_at`) END";
        assert_eq!(
            order,
            format!("{rank} IS NOT NULL DESC, {rank} DESC, COALESCE(__seq, 0) DESC")
        );
        let view = inc_dedup_view_sql(
            &crate::bigquery::BigQuery,
            "p.d.t",
            "p.d.t__changes",
            &["id"],
            &cursor,
        );
        assert!(
            view.contains(&order),
            "the view must rank by the same order: {view}"
        );
        let cdc = CompactOrder::Cdc(crate::config::SourceType::Mysql)
            .order_by(&crate::bigquery::BigQuery);
        assert!(
            cdc.contains("__pos") && cdc.ends_with("DESC"),
            "a stream ranks by its log position: {cdc}"
        );
        assert_eq!(
            CompactOrder::from(crate::config::SourceType::Mysql)
                .order_by(&crate::bigquery::BigQuery),
            cdc
        );
    }
}

#[cfg(test)]
mod compact_flag_tests {
    use crate::bigquery::cdc_tests::compact_script_sql;
    use crate::types::target::{BqType, TargetColumnSpec};
    use rivet_load::facade::load::cdc::{flag_spec, meta_spec};

    /// A query-based export cannot express a DELETE, so its base need not carry `__is_deleted`.
    #[test]
    fn a_base_without_the_delete_flag_merges_without_naming_it() {
        let data = vec![
            meta_spec("id", BqType::Int64.into()),
            meta_spec("v", BqType::Int64.into()),
        ];
        let mut flagged = data.clone();
        flagged.push(flag_spec(&crate::bigquery::BigQuery));
        let build = |specs: &[TargetColumnSpec]| {
            compact_script_sql(
                "p.d.t",
                "p.d.t__changes",
                None,
                specs,
                &["id".to_string()],
                crate::config::SourceType::Mysql,
                None,
            )
        };

        let with = build(&flagged);
        assert!(
            with.contains("`__is_deleted` = FALSE") && with.contains("`__is_deleted` = TRUE"),
            "a stream's base keeps the flag and its tombstone arm: {with}"
        );

        let without = build(&data);
        assert!(
            !without.contains("__is_deleted"),
            "the column is named nowhere when the base has none: {without}"
        );
        assert!(
            without.contains("WHEN MATCHED AND __rivet_s.__op = 'delete' THEN DELETE\n")
                && !without.contains("THEN UPDATE SET `__is_deleted`"),
            "no flag, no tombstone to write — a delete DELETES, never falls through to the \
             upsert with its key-only image: {without}"
        );
        assert!(
            without.contains(
                "WHEN MATCHED THEN UPDATE SET `id` = __rivet_s.`id`, `v` = __rivet_s.`v`\n"
            ) && without.contains("INSERT (`id`, `v`) VALUES (__rivet_s.`id`, __rivet_s.`v`)"),
            "the data columns still upsert: {without}"
        );
    }
}
