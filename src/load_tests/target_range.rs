//! The staged-part range checks graded under each warehouse.

mod tests {
    use crate::destination::gcs::GcsStore;
    use crate::types::target::{BIGQUERY_TEMPORAL_RANGES, CLICKHOUSE_TEMPORAL_RANGES};
    use arrow::array::{Date32Array, TimestampMicrosecondArray};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;
    use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};
    use parquet::file::properties::{EnabledStatistics, WriterProperties};
    use parquet::schema::types::ColumnPath;
    use rivet_load::facade::load::target_range::{
        Ranges, refuse_null_lists, refuse_outside_ranges,
    };
    use std::sync::Arc;

    const BQ_MIN_DAY: i32 = -719_162;
    const BQ_MAX_DAY: i32 = 2_932_896;
    const BQ_MIN_SECS: i64 = -62_135_596_800;
    const BQ_MAX_SECS: i64 = 253_402_300_799;

    fn footer(batch: RecordBatch, props: WriterProperties) -> ParquetMetaData {
        let mut buf = Vec::new();
        let mut w = ArrowWriter::try_new(&mut buf, batch.schema(), Some(props)).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        ParquetMetaDataReader::new()
            .parse_and_finish(&bytes::Bytes::from(buf))
            .unwrap()
    }

    fn date_part(days: i32) -> ParquetMetaData {
        let col = crate::test_arrow::array_ref(Date32Array::from(vec![days]));
        let batch = RecordBatch::try_from_iter([("d", col)]).unwrap();
        footer(batch, WriterProperties::builder().build())
    }

    fn timestamp_part(micros: i64, stats: bool) -> ParquetMetaData {
        let col = crate::test_arrow::array_ref(
            TimestampMicrosecondArray::from(vec![micros]).with_timezone("UTC"),
        );
        let batch = RecordBatch::try_from_iter([("ts", col)]).unwrap();
        let level = if stats {
            EnabledStatistics::Chunk
        } else {
            EnabledStatistics::None
        };
        footer(
            batch,
            WriterProperties::builder()
                .set_statistics_enabled(level)
                .build(),
        )
    }

    fn refusal(meta: &ParquetMetaData, ranges: &Ranges) -> Option<String> {
        let err = refuse_outside_ranges(meta, "gs://b/p", ranges).err()?;
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE")
        );
        Some(format!("{err:#}"))
    }

    /// A date past either end of BigQuery's range is refused by code, named by its day, saying what BigQuery would do.
    #[test]
    fn a_date_past_either_end_of_bigquery_date_is_refused_with_its_day() {
        let bq = &BIGQUERY_TEMPORAL_RANGES;
        for ok in [BQ_MIN_DAY, 0, BQ_MAX_DAY] {
            assert_eq!(refusal(&date_part(ok), bq), None, "{ok}");
        }
        for (bad, shown) in [
            (BQ_MIN_DAY - 1, "0000-12-31"),
            (BQ_MAX_DAY + 1, "+10000-01-01"),
        ] {
            assert_eq!(
                refusal(&date_part(bad), bq).as_deref(),
                Some(&*format!(
                    "gs://b/p: column `d` holds {shown}, outside BigQuery DATE's range \
                     (0001-01-01 to 9999-12-31). BigQuery would fail the whole load job; \
                     nothing was loaded. Cast the column to text in the export's `query:` to \
                     keep the value, or correct it at the source."
                )),
                "{bad}"
            );
        }
    }

    /// A timestamp past either end of BigQuery's range is refused, the ends themselves are not.
    #[test]
    fn a_timestamp_past_either_end_of_bigquery_timestamp_is_refused() {
        let bq = &BIGQUERY_TEMPORAL_RANGES;
        for ok in [
            BQ_MIN_SECS * 1_000_000,
            0,
            BQ_MAX_SECS * 1_000_000 + 999_999,
        ] {
            assert_eq!(refusal(&timestamp_part(ok, true), bq), None, "{ok}");
        }
        for bad in [BQ_MIN_SECS * 1_000_000 - 1, (BQ_MAX_SECS + 1) * 1_000_000] {
            let said = refusal(&timestamp_part(bad, true), bq).expect("refused");
            assert!(
                said.contains(
                    "outside BigQuery TIMESTAMP/DATETIME's range (0001-01-01 to 9999-12-31)"
                ),
                "{bad}: {said}"
            );
        }
    }

    /// A column whose footer holds no statistics is let through for BigQuery, which fails such a load itself, and refused for ClickHouse, which would clamp it silently.
    #[test]
    fn a_footer_without_statistics_is_refused_only_where_the_warehouse_clamps() {
        let blind = timestamp_part(BQ_MAX_SECS * 1_000_000, false);
        assert_eq!(refusal(&blind, &BIGQUERY_TEMPORAL_RANGES), None);
        let said = refusal(&blind, &CLICKHOUSE_TEMPORAL_RANGES).expect("refused");
        assert_eq!(
            said,
            "gs://b/p: column `ts` has no min/max statistics in the Parquet footer, so rivet \
             cannot check it against ClickHouse DateTime64's range (1900-01-01 to 2299-12-31), \
             which ClickHouse enforces by storing the nearest end silently; nothing was inserted. \
             Re-export the part with statistics enabled (rivet's writer keeps them), or cast \
             the column to text in the export's `query:`."
        );
    }

    /// A column without statistics that BigQuery lets through does not hide a later column outside the range.
    #[test]
    fn a_blind_column_does_not_hide_a_later_one_outside_bigquery_range() {
        let d = crate::test_arrow::array_ref(Date32Array::from(vec![BQ_MAX_DAY + 1]));
        let ts = crate::test_arrow::array_ref(
            TimestampMicrosecondArray::from(vec![0]).with_timezone("UTC"),
        );
        let batch = RecordBatch::try_from_iter([("ts", ts), ("d", d)]).unwrap();
        let props = WriterProperties::builder()
            .set_column_statistics_enabled(ColumnPath::from("ts"), EnabledStatistics::None)
            .build();
        let said = refusal(&footer(batch, props), &BIGQUERY_TEMPORAL_RANGES).expect("refused");
        assert!(said.contains("column `d` holds +10000-01-01"), "{said}");
    }

    /// The ranges of a column are checked when BigQuery declares it a date or timestamp, or a list of them, and for no other warehouse.
    #[test]
    fn only_a_temporal_bigquery_column_is_checked_by_the_orchestrator() {
        use crate::types::target::{BqType, ChType, TargetType};
        let checked = |t: TargetType| -> Vec<&str> {
            crate::targets::tests::every_target()
                .iter()
                .filter(|at| {
                    let warehouse = crate::targets::targets().warehouse_of(at);
                    !warehouse.orchestrated_ranges(&t).is_empty()
                })
                .map(|at| at.name())
                .collect()
        };
        for (t, want) in [
            (BqType::Date, true),
            (BqType::Timestamp, true),
            (BqType::DateTime, true),
            (BqType::Array(Box::new(BqType::Date)), true),
            (BqType::PlainArray(Box::new(BqType::Date)), true),
            (BqType::Time, false),
            (BqType::String, false),
            (BqType::Array(Box::new(BqType::Int64)), false),
        ] {
            let by: &[&str] = if want { &["bigquery"] } else { &[] };
            assert_eq!(checked(t.clone().into()), by, "{t}");
        }
        assert!(checked(ChType::Date32.into()).is_empty());
        assert!(checked(TargetType::Unmapped).is_empty());
    }

    /// The reason BigQuery gives for refusing a NULL list; no other warehouse gives one, and no other type has one.
    fn null_list_refusal() -> &'static str {
        use crate::types::target::{BqType, TargetType};
        let list: TargetType = BqType::Array(Box::new(BqType::Int64)).into();
        let told: Vec<_> = crate::targets::tests::every_target()
            .iter()
            .filter_map(|at| {
                let warehouse = crate::targets::targets().warehouse_of(at);
                assert_eq!(warehouse.null_list_refusal(&BqType::Int64.into()), None);
                warehouse.null_list_refusal(&list)
            })
            .collect();
        assert_eq!(told.len(), 1, "{told:?}");
        told[0]
    }

    fn list_part_refusal(
        tags: &[Option<Vec<Option<i32>>>],
        ops: Option<&[&str]>,
        cdc: bool,
    ) -> Option<String> {
        use arrow::array::{Int32Builder, ListBuilder, StringArray};
        let mut b = ListBuilder::new(Int32Builder::new());
        for t in tags {
            match t {
                Some(items) => {
                    for i in items {
                        b.values().append_option(*i);
                    }
                    b.append(true);
                }
                None => b.append(false),
            }
        }
        let mut cols = vec![("tags", crate::test_arrow::array_ref(b.finish()))];
        if let Some(ops) = ops {
            cols.push(("__op", Arc::new(StringArray::from(ops.to_vec()))));
        }
        let batch = RecordBatch::try_from_iter(cols).unwrap();
        let mut buf = Vec::new();
        let mut w = ArrowWriter::try_new(&mut buf, batch.schema(), None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("p.parquet"), buf).unwrap();
        let store = GcsStore::open_fs(dir.path().to_str().unwrap()).unwrap();
        let meta = crate::load::partition_budget::read_footer(&store, "p.parquet")
            .unwrap()
            .0;
        let columns = [crate::load::part_lists::ListColumn {
            name: "tags".into(),
            holds_null: true,
        }];
        let err = refuse_null_lists(
            &store,
            ("p.parquet", "gs://b/p.parquet"),
            &meta,
            (&columns, null_list_refusal()),
            cdc,
        )
        .err()?;
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE")
        );
        Some(format!("{err:#}"))
    }

    /// A NULL list is refused by code with the batch remedy, or the CDC remedy for a change log; the message is pinned word for word.
    #[test]
    fn a_null_list_is_refused_with_the_remedy_its_load_mode_can_apply() {
        let tags = [Some(vec![Some(1)]), None];
        assert_eq!(
            list_part_refusal(&tags, None, false).as_deref(),
            Some(
                "gs://b/p.parquet: column `tags` holds a NULL list, and a BigQuery REPEATED field cannot be NULL: it would load as [], the same value as an empty list. \
                 Nothing was written. In the export's `query:` read it as COALESCE(tags, '{}') AS tags to load [] on purpose, \
                 or as tags::text AS tags to keep the NULL, or correct the source value."
            )
        );
        let said = list_part_refusal(&tags, None, true).expect("a change log refuses a NULL list");
        assert!(
            said.contains("A CDC export cannot reshape `tags` in its config")
                && said.contains(crate::source::cdc::checkpoint_identity::RECOVER)
                && !said.contains("COALESCE"),
            "{said}"
        );
    }

    /// An empty list and a list holding a NULL element are let through; a change log's delete row is exempt, a load that is not a change log has none.
    #[test]
    fn an_empty_list_a_null_element_and_a_cdc_delete_row_are_not_refused() {
        let kept = [Some(vec![]), Some(vec![None]), Some(vec![Some(1), None])];
        assert_eq!(list_part_refusal(&kept, None, false), None);
        let tags = [Some(vec![Some(1)]), None, None];
        let ops = ["insert", "delete", "delete"];
        assert_eq!(list_part_refusal(&tags, Some(&ops), true), None);
        assert!(list_part_refusal(&tags, Some(&ops), false).is_some());
        let ops = ["insert", "delete", "update"];
        assert!(list_part_refusal(&tags, Some(&ops), true).is_some());
    }
}
