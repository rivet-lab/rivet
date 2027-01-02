//! The shared CDC builders graded under each warehouse's dialect.

#[cfg(test)]
use crate::load::cdc::*;

#[cfg(test)]
mod tests {
    use crate::config::capability::EngineCapabilities as _;
    use crate::load::cdc::{
        CompactOrder, CursorKey, dedup_view_sql, inc_dedup_view_sql, meta_column_specs, meta_spec,
    };
    use crate::load_tests::cdc;

    /// The re-baseline's tombstones: each live base row with no buffer row for its key, under its last values.
    #[test]
    fn the_rebaseline_tombstones_are_the_live_base_rows_the_buffer_does_not_hold() {
        let sql = cdc::absent_as_deleted_sql(
            &crate::bigquery::BigQuery,
            "p.d.t",
            "p.d.t__changes",
            &["id", "v"],
            &["id"],
        );
        assert_eq!(
            sql,
            "INSERT INTO `p.d.t__changes` (`id`, `v`, `__op`)\n\
             SELECT __rivet_t.`id`, __rivet_t.`v`, 'delete'\n\
             FROM `p.d.t` AS __rivet_t\n\
             WHERE NOT IFNULL(__rivet_t.`__is_deleted`, FALSE)\n\
             \x20 AND NOT EXISTS (SELECT 1 FROM `p.d.t__changes` AS __rivet_s WHERE __rivet_t.`id` = __rivet_s.`id`)"
        );
    }

    use crate::config::SourceType;
    use crate::config::capability::Capability;
    use crate::config::load::LoadTargetKind;
    use crate::load::target::Warehouse;
    use crate::types::target::{BqType, ChType, SfType, TargetType};

    const WAREHOUSES: [&dyn Warehouse; 2] =
        [&crate::bigquery::BigQuery, &crate::snowflake::Snowflake];

    /// Every source engine whose change log loads into a warehouse that merges it.
    fn engines() -> impl Iterator<Item = SourceType> {
        SourceType::ALL.into_iter().filter(|engine| {
            engine
                .refusal(Capability::CdcLoad(LoadTargetKind::Bigquery))
                .is_none()
        })
    }

    #[test]
    fn every_warehouse_and_engine_orders_by_seq_last_and_drops_meta_columns() {
        for wh in WAREHOUSES {
            for engine in engines() {
                let sql = dedup_view_sql(wh, "p.d.orders", "p.d.orders__changes", &["id"], engine);
                assert!(sql.contains("__seq DESC"), "{wh:?}/{engine:?}: {sql}");
                let order = sql.split("ORDER BY").nth(1).unwrap();
                let seq_at = order.find("__seq DESC").unwrap();
                let pos_at = order.find("__pos").unwrap();
                assert!(
                    pos_at < seq_at,
                    "{wh:?}/{engine:?}: __pos must sort before __seq"
                );
                assert!(sql.contains("WHERE __rn = 1;"), "{wh:?}/{engine:?}: {sql}");
                assert!(
                    !sql.contains("!= 'delete'"),
                    "{wh:?}/{engine:?}: deletes must NOT be dropped"
                );
                assert!(
                    sql.contains("COALESCE(__op = 'delete', FALSE) AS __is_deleted"),
                    "{wh:?}/{engine:?}"
                );
                assert!(
                    sql.contains(&format!("PARTITION BY {}", wh.quote_ident("id"))),
                    "{wh:?}/{engine:?}"
                );
            }
        }
    }

    #[test]
    fn bigquery_uses_json_value_and_except() {
        let sql = dedup_view_sql(
            &crate::bigquery::BigQuery,
            "v",
            "c",
            &["id"],
            crate::config::SourceType::Mysql,
        );
        assert!(sql.contains(
            "CAST(REGEXP_EXTRACT(JSON_VALUE(__pos,'$.file'), r'[0-9]+$') AS INT64) DESC"
        ));
        assert!(sql.contains("CAST(JSON_VALUE(__pos,'$.pos') AS INT64) DESC"));
        assert!(sql.contains("EXCEPT (__op, __pos, __seq, __rn)"));
    }

    #[test]
    fn snowflake_uses_parse_json_and_exclude() {
        let sql = dedup_view_sql(
            &crate::snowflake::Snowflake,
            "v",
            "c",
            &["id"],
            crate::config::SourceType::Mysql,
        );
        assert!(
            sql.contains(
                "TO_NUMBER(REGEXP_SUBSTR(PARSE_JSON(__pos):file::string, '[0-9]+$')) DESC"
            )
        );
        assert!(sql.contains("PARSE_JSON(__pos):pos::integer DESC"));
        assert!(sql.contains("EXCLUDE (__op, __pos, __seq, __rn)"));
    }

    #[test]
    fn postgres_zero_pads_each_lsn_half_per_dialect() {
        let bq = dedup_view_sql(
            &crate::bigquery::BigQuery,
            "v",
            "c",
            &["id"],
            crate::config::SourceType::Postgres,
        );
        assert!(bq.contains("[OFFSET(0)],8,'0')"));
        assert!(bq.contains("[OFFSET(1)],8,'0')"));
        let sf = dedup_view_sql(
            &crate::snowflake::Snowflake,
            "v",
            "c",
            &["id"],
            crate::config::SourceType::Postgres,
        );
        assert!(sf.contains("SPLIT_PART(PARSE_JSON(__pos):lsn::string,'/',1)"));
        assert!(sf.contains("SPLIT_PART(PARSE_JSON(__pos):lsn::string,'/',2)"));
    }

    /// The rows without a value are counted by the names as the warehouse quotes them.
    #[test]
    fn rows_without_a_value_are_counted_by_quoted_names() {
        let sql = crate::load::cdc::rows_without_sql(&crate::bigquery::BigQuery, "p.d.t", "uk");
        assert_eq!(sql, "SELECT COUNT(*) AS N_ FROM `p.d.t` WHERE `uk` IS NULL");
    }

    #[test]
    fn sqlserver_uses_fixed_width_lsn_directly() {
        let bq = dedup_view_sql(
            &crate::bigquery::BigQuery,
            "v",
            "c",
            &["id"],
            crate::config::SourceType::Mssql,
        );
        assert!(bq.contains("JSON_VALUE(__pos,'$.lsn') DESC, __seq DESC"));
        let sf = dedup_view_sql(
            &crate::snowflake::Snowflake,
            "v",
            "c",
            &["id"],
            crate::config::SourceType::Mssql,
        );
        assert!(sf.contains("PARSE_JSON(__pos):lsn::string DESC, __seq DESC"));
    }

    #[test]
    fn mongo_orders_by_cluster_time_ordinal_then_token_and_partitions_by_id() {
        let bq = dedup_view_sql(
            &crate::bigquery::BigQuery,
            "v",
            "c",
            &["_id"],
            crate::config::SourceType::Mongo,
        );
        assert!(bq.contains(
            "ORDER BY __pos IS NOT NULL DESC, \
COALESCE(CAST(JSON_VALUE(__pos,'$.ct') AS NUMERIC), -1) DESC, \
COALESCE(CAST(JSON_VALUE(__pos,'$.ord') AS NUMERIC), -1) DESC, \
JSON_VALUE(__pos,'$._data') DESC, __seq DESC"
        ));
        assert!(bq.contains("PARTITION BY `_id`"));
        let sf = dedup_view_sql(
            &crate::snowflake::Snowflake,
            "v",
            "c",
            &["_id"],
            crate::config::SourceType::Mongo,
        );
        assert!(sf.contains(
            "ORDER BY __pos IS NOT NULL DESC, \
COALESCE(PARSE_JSON(__pos):ct::NUMBER(38,0), -1) DESC, \
COALESCE(PARSE_JSON(__pos):ord::NUMBER(38,0), -1) DESC, \
PARSE_JSON(__pos):_data::string DESC, __seq DESC"
        ));
        assert!(sf.contains("COALESCE(__op = 'delete', FALSE) AS __is_deleted"));
    }

    #[test]
    fn mongo_compact_ranks_by_the_same_order_as_the_view() {
        let order = |w| CompactOrder::Cdc(crate::config::SourceType::Mongo).order_by(w);
        assert_eq!(
            order(&crate::bigquery::BigQuery),
            "COALESCE(CAST(JSON_VALUE(__pos,'$.ct') AS NUMERIC), -1) DESC, \
COALESCE(CAST(JSON_VALUE(__pos,'$.ord') AS NUMERIC), -1) DESC, \
JSON_VALUE(__pos,'$._data') DESC, __seq DESC"
        );
        assert_eq!(
            order(&crate::snowflake::Snowflake),
            "__pos IS NOT NULL DESC, \
COALESCE(PARSE_JSON(__pos):ct::NUMBER(38,0), -1) DESC, \
COALESCE(PARSE_JSON(__pos):ord::NUMBER(38,0), -1) DESC, \
PARSE_JSON(__pos):_data::string DESC, __seq DESC"
        );
    }

    #[test]
    fn snapshot_backfill_rows_are_live_and_rank_oldest_on_every_dialect() {
        for wh in WAREHOUSES {
            for engine in engines() {
                let sql = dedup_view_sql(wh, "p.d.t", "p.d.t__changes", &["id"], engine);
                assert!(
                    sql.contains("COALESCE(__op = 'delete', FALSE) AS __is_deleted"),
                    "{wh:?}/{engine:?}: NULL __op must read as not-deleted (live): {sql}"
                );
                let order = sql.split("ORDER BY").nth(1).unwrap();
                assert!(
                    order.contains("__pos IS NOT NULL DESC"),
                    "{wh:?}/{engine:?}: NULL __pos must be ranked, not left to engine default: {sql}"
                );
                let guard_at = order.find("__pos IS NOT NULL DESC").unwrap();
                let parse_at = ["JSON_VALUE", "PARSE_JSON"]
                    .iter()
                    .filter_map(|parse| order.find(parse))
                    .min();
                if let Some(parse_at) = parse_at {
                    assert!(
                        guard_at < parse_at,
                        "{wh:?}/{engine:?}: null-rank guard must precede the __pos parse: {sql}"
                    );
                }
            }
        }
    }

    #[test]
    fn identifiers_are_backticked_for_bigquery_and_upper_cased_for_snowflake() {
        let bq = dedup_view_sql(
            &crate::bigquery::BigQuery,
            "p.d.orders",
            "p.d.orders__changes",
            &["id"],
            crate::config::SourceType::Mysql,
        );
        assert!(bq.contains("VIEW `p.d.orders` AS"));
        assert!(bq.contains("FROM `p.d.orders__changes`"));
        let sf = dedup_view_sql(
            &crate::snowflake::Snowflake,
            "db.sc.orders",
            "db.sc.orders__changes",
            &["id"],
            crate::config::SourceType::Mysql,
        );
        assert!(!sf.contains('`'), "snowflake view must not back-tick: {sf}");
        assert!(sf.contains("VIEW db.sc.\"ORDERS\" AS"));
        assert!(sf.contains("FROM db.sc.\"ORDERS__CHANGES\""));
    }

    #[test]
    fn inc_dedup_view_orders_by_cursor_and_never_tombstones_on_every_dialect() {
        for wh in WAREHOUSES {
            let sql = inc_dedup_view_sql(
                wh,
                "p.d.orders",
                "p.d.orders__changes",
                &["id"],
                &CursorKey::of("updated_at", &[]),
            );
            assert!(
                sql.contains(&format!("PARTITION BY {}", wh.quote_ident("id"))),
                "{wh:?}: {sql}"
            );
            let cur = wh.quote_ident("updated_at");
            assert!(
                sql.contains(&format!(
                    "ORDER BY {cur} IS NOT NULL DESC, {cur} DESC, COALESCE(__seq, 0) DESC"
                )),
                "{wh:?}: cursor order must guard NULL-baseline first: {sql}"
            );
            assert!(sql.contains("FALSE AS __is_deleted"), "{wh:?}: {sql}");
            assert!(
                !sql.contains("'delete'"),
                "{wh:?}: no CDC delete logic: {sql}"
            );
            let kw = wh.except_keyword();
            assert!(
                sql.contains(&format!("{kw} (__op, __pos, __seq, __rn)")),
                "{wh:?}: drops the (reused) CDC meta columns: {sql}"
            );
        }
    }

    /// A repaired row ranks at the cursor it was written over, so it beats every version up to there and loses to a later load, whatever its own cursor says.
    #[test]
    fn a_repaired_row_ranks_at_the_cursor_it_was_written_over_on_every_dialect() {
        let cases: [(&dyn Warehouse, TargetType, &str); 3] = [
            (
                &crate::bigquery::BigQuery,
                TargetType::BigQuery(BqType::Timestamp),
                "SAFE_CAST(__pos AS TIMESTAMP)",
            ),
            (
                &crate::snowflake::Snowflake,
                TargetType::Snowflake(SfType::TimestampNtz),
                "TRY_CAST(__pos AS TIMESTAMP_NTZ)",
            ),
            (
                &crate::clickhouse::ClickHouse,
                TargetType::ClickHouse(ChType::Int64),
                "accurateCastOrNull(__pos, 'Int64')",
            ),
        ];
        for (wh, ty, parsed) in cases {
            let cursor = CursorKey {
                column: "updated_at".into(),
                ty,
            };
            let sql = inc_dedup_view_sql(wh, "p.d.o", "p.d.o__changes", &["id"], &cursor);
            let cur = wh.quote_ident("updated_at");
            let rank =
                format!("CASE WHEN __seq IS NULL THEN {cur} ELSE COALESCE({parsed}, {cur}) END");
            let order =
                format!("ORDER BY {rank} IS NOT NULL DESC, {rank} DESC, COALESCE(__seq, 0) DESC");
            assert!(sql.contains(&order), "{wh:?}: {sql}");
        }
    }

    /// The cursor takes its own column's type, and none when the load does not list it.
    #[test]
    fn a_cursor_key_has_the_type_of_its_own_column() {
        let specs = [
            meta_spec("id", BqType::Int64.into()),
            meta_spec("ts", BqType::Timestamp.into()),
        ];
        let key = |column: &str, ty| CursorKey {
            column: column.into(),
            ty,
        };
        assert_eq!(
            CursorKey::of("ts", &specs),
            key("ts", BqType::Timestamp.into())
        );
        assert_eq!(
            CursorKey::of("gone", &specs),
            key("gone", TargetType::Unmapped)
        );
    }

    /// A type the warehouse cannot read back from text keeps the plain cursor order.
    #[test]
    fn a_cursor_with_no_text_form_ranks_by_its_value_alone() {
        let cases: [(&dyn Warehouse, TargetType); 3] = [
            (
                &crate::bigquery::BigQuery,
                TargetType::BigQuery(BqType::Json),
            ),
            (
                &crate::snowflake::Snowflake,
                TargetType::Snowflake(SfType::Binary),
            ),
            (
                &crate::clickhouse::ClickHouse,
                TargetType::ClickHouse(ChType::Json),
            ),
        ];
        for (wh, ty) in cases {
            let cursor = CursorKey {
                column: "c".into(),
                ty,
            };
            let cur = wh.quote_ident("c");
            assert_eq!(
                CompactOrder::Cursor(cursor).order_by(wh),
                format!("{cur} IS NOT NULL DESC, {cur} DESC, COALESCE(__seq, 0) DESC")
            );
        }
    }

    #[test]
    fn inc_dedup_view_quotes_identifiers_per_dialect() {
        let bq = inc_dedup_view_sql(
            &crate::bigquery::BigQuery,
            "p.d.o",
            "p.d.o__changes",
            &["id"],
            &CursorKey::of("ts", &[]),
        );
        assert!(bq.contains("VIEW `p.d.o` AS"));
        assert!(bq.contains("FROM `p.d.o__changes`"));
        let sf = inc_dedup_view_sql(
            &crate::snowflake::Snowflake,
            "db.sc.o",
            "db.sc.o__changes",
            &["id"],
            &CursorKey::of("ts", &[]),
        );
        assert!(!sf.contains('`'), "snowflake view must not back-tick: {sf}");
        assert!(sf.contains("VIEW db.sc.\"O\" AS"));
    }

    #[test]
    fn composite_primary_key_partitions_by_all_columns() {
        let sql = dedup_view_sql(
            &crate::bigquery::BigQuery,
            "v",
            "c",
            &["tenant", "id"],
            crate::config::SourceType::Mysql,
        );
        assert!(sql.contains("PARTITION BY `tenant`, `id`"));
    }

    #[test]
    fn a_held_row_ranks_below_an_appended_one_and_above_those_held_longer() {
        let rank = |mark| {
            let sql = crate::load::cdc::rank_held_below_sql("l", mark);
            let rest = sql
                .strip_prefix("UPDATE l SET __seq = ")
                .expect("an update");
            let rank = rest
                .strip_suffix(" + COALESCE(__seq, 0) WHERE __seq IS NULL OR __seq > 0")
                .expect("a rank that keeps a repaired row above the loaded ones");
            rank.parse::<i64>().expect("a number")
        };
        assert!(rank(1) < rank(2) && rank(2) < 0);
        assert!(rank(chrono::Utc::now().timestamp_micros()) < 0);
    }

    #[test]
    fn identifiers_are_quoted_per_dialect_so_a_reserved_word_column_is_safe() {
        let bq = inc_dedup_view_sql(
            &crate::bigquery::BigQuery,
            "v",
            "c",
            &["order"],
            &CursorKey::of("end", &[]),
        );
        assert!(bq.contains("PARTITION BY `order`"), "{bq}");
        assert!(
            bq.contains("ORDER BY `end` IS NOT NULL DESC, `end` DESC"),
            "{bq}"
        );
        let sf = inc_dedup_view_sql(
            &crate::snowflake::Snowflake,
            "v",
            "c",
            &["order"],
            &CursorKey::of("end", &[]),
        );
        assert!(sf.contains("PARTITION BY \"ORDER\""), "{sf}");
        assert!(
            sf.contains("ORDER BY \"END\" IS NOT NULL DESC, \"END\" DESC"),
            "{sf}"
        );
        let cdc = dedup_view_sql(
            &crate::bigquery::BigQuery,
            "v",
            "c",
            &["a", "b"],
            crate::config::SourceType::Mysql,
        );
        assert!(cdc.contains("PARTITION BY `a`, `b`"), "{cdc}");
    }

    /// ClickHouse's current-state view reads the collapsing log with FINAL and flags deletes.
    #[test]
    fn the_clickhouse_view_reads_final_and_flags_deletes() {
        let sql = crate::clickhouse::clickhouse_final_view("d.orders", "d.orders__changes");
        assert_eq!(
            sql,
            "CREATE OR REPLACE VIEW `d`.`orders` AS\nSELECT * EXCEPT (__op, __pos, __seq, __ver),\n       \
             ifNull(__op = 'delete', false) AS __is_deleted\nFROM `d`.`orders__changes` FINAL\n\
             SETTINGS do_not_merge_across_partitions_select_final = 0"
        );
        let all: [&dyn Warehouse; 3] = [
            &crate::bigquery::BigQuery,
            &crate::snowflake::Snowflake,
            &crate::clickhouse::ClickHouse,
        ];
        assert_eq!(
            all.map(|w| w.label()),
            ["BigQuery", "Snowflake", "ClickHouse"]
        );
    }

    #[test]
    fn meta_column_specs_are_typed_per_warehouse_and_ordered() {
        let bq = meta_column_specs(&crate::bigquery::BigQuery);
        let names: Vec<&str> = bq.iter().map(|s| s.column_name.as_str()).collect();
        assert_eq!(
            names,
            ["__op", "__pos", "__seq"],
            "meta columns lead the schema, in order"
        );
        assert_eq!(bq[0].target_type, "STRING");
        assert_eq!(bq[2].target_type, "INT64");
        let sf = meta_column_specs(&crate::snowflake::Snowflake);
        assert_eq!(sf[1].target_type, "VARCHAR");
        assert_eq!(sf[2].target_type, "INTEGER");
    }
}

#[cfg(test)]
mod replace_compact_tests {
    use crate::load::cdc::{CompactOrder, replace_compact_sql};

    fn script(deleted_flag: bool) -> String {
        replace_compact_sql(
            &crate::snowflake::Snowflake,
            "DB.SC.orders",
            "DB.SC.orders__changes__merging",
            &["id", "v"],
            &["id"],
            &CompactOrder::Cdc(crate::config::SourceType::Mysql),
            deleted_flag,
        )
    }

    fn at(sql: &str, needle: &str) -> usize {
        sql.find(needle)
            .unwrap_or_else(|| panic!("`{needle}` missing from:\n{sql}"))
    }

    /// The replacement is ONE transaction, in the order delete, insert, tombstone, commit.
    #[test]
    fn the_replacement_is_one_transaction_in_a_fixed_order() {
        let s = script(true);
        let order = [
            at(&s, "BEGIN;"),
            at(&s, "DELETE FROM DB.SC.\"ORDERS\" USING"),
            at(&s, "INSERT INTO DB.SC.\"ORDERS\""),
            at(&s, "UPDATE DB.SC.\"ORDERS\" SET \"__IS_DELETED\" = TRUE"),
            at(&s, "COMMIT;"),
        ];
        assert!(order.windows(2).all(|w| w[0] < w[1]), "{s}");
        assert_eq!(s.matches("BEGIN;").count(), 1, "{s}");
        assert!(
            !s.contains("MERGE"),
            "Snowflake replaces, it does not merge: {s}"
        );
    }

    /// With the flag a tombstone flags its base row and neither deletes nor inserts it.
    #[test]
    fn with_the_flag_a_tombstone_flags_its_row_and_is_never_inserted() {
        let s = script(true);
        assert!(
            s.contains(
                "WHERE \"ORDERS\".\"ID\" = __rivet_s.\"ID\" AND COALESCE(__rivet_s.__op, '') <> 'delete';"
            ),
            "only non-delete winners replace a base row: {s}"
        );
        assert!(
            s.contains("FALSE) FROM") || s.contains(", FALSE FROM"),
            "an inserted row is live: {s}"
        );
        assert!(
            s.contains("WHERE \"ORDERS\".\"ID\" = __rivet_s.\"ID\" AND __rivet_s.__op = 'delete';"),
            "the tombstone flags the row it finds and inserts nothing: {s}"
        );
        assert!(
            s.contains("INSERT INTO DB.SC.\"ORDERS\" (\"ID\", \"V\", \"__IS_DELETED\")"),
            "{s}"
        );
    }

    /// Without the flag a delete winner deletes its base row, and no tombstone statement exists.
    #[test]
    fn without_the_flag_a_delete_deletes_and_names_no_flag_column() {
        let s = script(false);
        assert!(!s.to_lowercase().contains("__is_deleted"), "{s}");
        assert!(!s.contains("UPDATE"), "{s}");
        assert!(
            s.contains("AS __rivet_s WHERE \"ORDERS\".\"ID\" = __rivet_s.\"ID\";"),
            "every winner, deletes included, removes its base row: {s}"
        );
        assert!(
            s.contains("INSERT INTO DB.SC.\"ORDERS\" (\"ID\", \"V\")")
                && s.contains("WHERE COALESCE(__rivet_s.__op, '') <> 'delete';"),
            "a delete winner is not inserted: {s}"
        );
    }

    /// The winner of a key is the latest by log position; Snowflake sorts NULLs first on DESC.
    #[test]
    fn the_winner_ranks_a_missing_position_last_on_snowflake_only() {
        let s = script(true);
        assert!(
            s.contains("ROW_NUMBER() OVER (PARTITION BY \"ID\" ORDER BY __pos IS NOT NULL DESC"),
            "{s}"
        );
        assert!(!s.contains("QUALIFY"), "{s}");
        let bq = CompactOrder::Cdc(crate::config::SourceType::Mysql)
            .order_by(&crate::bigquery::BigQuery);
        assert!(
            !bq.contains("IS NOT NULL"),
            "BigQuery's order is unchanged: {bq}"
        );
    }
}
