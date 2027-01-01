//! One staged Parquet part: the checks before a write, and how it is read into its table.

use crate::clickhouse::types::{file_column_type, uuid_depth, uuid_from_bytes};
use crate::clickhouse::warehouse::{ClickHouse, literal};
use crate::error::codes;
use crate::load::partition_budget::read_footer;
use crate::load::target::Warehouse;
use crate::load::{GcsStore, Seen, cdc};
use crate::types::target::{FileColumn, TargetColumnSpec, TargetType};
use anyhow::{Context as _, OrCode as _, Result};

/// Whether ClickHouse can read `bucket/key` through a table function as written.
pub(super) fn pullable(bucket: &str, key: &str) -> bool {
    format!("{bucket}/{key}")
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '/' | '.' | '_' | '-' | '='))
}

/// The table function reading one part through `collection`.
pub(super) fn pull_source(
    collection: &str,
    scheme: &str,
    bucket: &str,
    key: &str,
    structure: Option<&str>,
) -> String {
    let structure = structure.map_or(String::new(), |s| format!(", structure = {}", literal(s)));
    match scheme {
        "az" => format!(
            "azureBlobStorage({collection}, container = {}, blob_path = {}, format = 'Parquet'{structure})",
            literal(bucket),
            literal(key)
        ),
        s => format!(
            "{}({collection}, filename = {}, format = 'Parquet'{structure})",
            if s == "s3" { "s3" } else { "gcs" },
            literal(&format!("{bucket}/{key}"))
        ),
    }
}

/// How a part is read into its table column by column, instead of as it is.
pub(super) struct PartRead(Vec<PartColumn>);

/// One column of a [`PartRead`].
struct PartColumn {
    /// The table's column.
    name: String,
    /// The part's column; empty when no column of the part is it.
    file: String,
    /// The value inserted.
    select: String,
    /// The type the part's column is read as.
    file_type: String,
    lacking: Lacking,
}

/// What the rows of a part without a column get.
enum Lacking {
    /// What the reader makes of it: NULL.
    Read,
    /// The default the table has for the rows written before the column was there.
    TableDefault,
    /// This value: the source no longer has the column, so the table's default is not theirs.
    Value(String),
}

impl PartRead {
    /// The read for `specs`, or `None` when none holds a UUID or a known fill, `gone` names no column (with its type) the table fills and the source no longer has, and no row gets a `seq`: the part is inserted as it is.
    pub(super) fn of(
        specs: &[TargetColumnSpec],
        not_null: &[String],
        seq: Option<i64>,
        gone: &[(String, String)],
    ) -> Option<Self> {
        let depth = |s: &TargetColumnSpec| {
            if let TargetType::ClickHouse(t) = &s.target_type {
                uuid_depth(t)
            } else {
                None
            }
        };
        let filled = |s: &TargetColumnSpec| {
            s.fill.is_some()
                && seeded!(
                    "clickhouse-part-without-a-filled-column-left-null",
                    false,
                    true
                )
        };
        let converts = specs
            .iter()
            .any(|s| depth(s).is_some() && seeded!("clickhouse-uuid-lands-as-bytes", false, true));
        let elsewhere = |s: &TargetColumnSpec| s.read_from.is_some();
        let as_is = !converts
            && !specs.iter().any(|s| filled(s) || elsewhere(s))
            && seq.is_none()
            && gone.is_empty();
        let known = specs.iter().map(|s| {
            let file = match &s.read_from {
                None => s.column_name.clone(),
                Some(FileColumn::Named(held)) => held.clone(),
                Some(FileColumn::Absent) => String::new(),
            };
            let q = ClickHouse.quote_ident(&file);
            PartColumn {
                name: s.column_name.clone(),
                file,
                select: match (depth(s), seq) {
                    (_, Some(seq)) if s.column_name == cdc::SEQ_COLUMN => seq.to_string(),
                    (Some(d), _) => format!("{} AS {q}", uuid_from_bytes(&q, d)),
                    (None, _) => q,
                },
                file_type: file_column_type(s, not_null.contains(&s.column_name)),
                lacking: if filled(s) || elsewhere(s) {
                    Lacking::TableDefault
                } else {
                    Lacking::Read
                },
            }
        });
        let gone = gone.iter().map(|(name, held_as)| {
            let q = ClickHouse.quote_ident(name);
            PartColumn {
                name: name.clone(),
                file: name.clone(),
                select: if held_as.contains("UUID") {
                    let depth = held_as.matches("Array(").count();
                    format!("{} AS {q}", uuid_from_bytes(&q, depth))
                } else {
                    q
                },
                file_type: held_as.replace("UUID", "FixedString(16)"),
                lacking: Lacking::Value(format!("defaultValueOfTypeName({})", literal(held_as))),
            }
        });
        (!as_is).then(|| Self(known.chain(gone).collect()))
    }

    /// The structure `part` is read under.
    pub(super) fn structure(&self, part: &Part) -> String {
        let read = self
            .0
            .iter()
            .filter(|c| matches!(c.lacking, Lacking::Read) || part.columns.contains(&c.file));
        read.map(|c| format!("{} {}", ClickHouse.quote_ident(&c.file), c.file_type))
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// `INSERT INTO target (columns) SELECT … FROM source` for `part`, the UUID columns converted.
    pub(super) fn insert_sql(&self, target: &str, source: &str, part: &Part) -> String {
        let (columns, values): (Vec<String>, Vec<&str>) = self
            .0
            .iter()
            .filter_map(|c| {
                let value = match &c.lacking {
                    Lacking::Read => &c.select,
                    _ if part.columns.contains(&c.file) => &c.select,
                    Lacking::TableDefault => return None,
                    Lacking::Value(value) => value,
                };
                Some((ClickHouse.quote_ident(&c.name), value.as_str()))
            })
            .unzip();
        format!(
            "INSERT INTO {target} ({}) SELECT {} FROM {source}",
            columns.join(", "),
            values.join(", ")
        )
    }
}

/// What a part is loaded as, which decides the checks it takes and the remedy a refusal names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PartRole {
    Batch,
    CdcBaseline,
    CdcChangeLog,
}

/// What a load knows of one part from its footer.
pub(super) struct Part {
    pub(super) rows: u64,
    pub(super) columns: Vec<String>,
    /// The object the checks read.
    pub(super) seen: Seen,
}

/// Every part in `uris`, in order, each checked for a date or timestamp, or a NULL list, ClickHouse cannot hold and, for a change log, the head of `__pos` for a position it cannot version.
pub(super) fn checked_parts<'s>(
    store: impl FnOnce() -> Result<&'s GcsStore>,
    uris: &[String],
    role: PartRole,
) -> Result<Vec<Part>> {
    if uris.is_empty() {
        return Ok(Vec::new());
    }
    let store = store()?;
    crate::load::target_range::map_footers(store, uris, |key, uri, meta, seen| {
        refuse_unholdable_temporals(meta, uri)?;
        refuse_null_lists(store, key, meta, uri, role)?;
        if role == PartRole::CdcChangeLog {
            refuse_unorderable_positions(store, key, meta, uri)?;
        }
        let fields = meta.file_metadata().schema().get_fields().iter();
        Ok(Part {
            rows: footer_rows(meta)?,
            columns: fields.map(|f| f.name().to_string()).collect(),
            seen: seen.clone(),
        })
    })
}

/// The part at `key` as a stream with its size, refused when it is no longer the object `part` was checked as; a store that cannot tell has its footer checked again.
pub(super) fn open_checked(
    store: &GcsStore,
    key: &str,
    uri: &str,
    part: &Part,
) -> Result<(impl std::io::Read + Send + use<>, u64)> {
    let again = match part.seen.is_tagged() {
        true => None,
        false => {
            let (meta, seen) = read_footer(store, key)
                .with_context(|| format!("reading {uri} for the ClickHouse load"))?;
            refuse_unholdable_temporals(&meta, uri)?;
            Some(seen)
        }
    };
    let opened = store
        .stream(key, again.as_ref().unwrap_or(&part.seen))
        .with_context(|| format!("reading {uri} for the ClickHouse load"))?;
    opened.ok_or_else(|| {
        crate::error::coded(
            codes::LOAD_RUN_LANDED_DURING_LOAD,
            format!(
                "{uri} was written again after this load checked it, so it was not loaded. Run \
                 `rivet load` again"
            ),
        )
    })
}

/// Refuse a part holding a NULL list, which a ClickHouse Array cannot keep and would load as `[]`, before any table is created.
fn refuse_null_lists(
    store: &GcsStore,
    key: &str,
    meta: &parquet::file::metadata::ParquetMetaData,
    uri: &str,
    role: PartRole,
) -> Result<()> {
    let columns = seeded!(
        "clickhouse-null-array-loads-as-empty",
        Vec::new(),
        crate::load::part_lists::list_columns(meta)
    );
    match crate::load::part_lists::first_null_list(
        store,
        key,
        meta,
        &columns,
        role == PartRole::CdcChangeLog,
    )? {
        None => Ok(()),
        Some(column) => crate::rivet_bail!(
            crate::error::codes::LOAD_VALUE_OUT_OF_TARGET_RANGE,
            "{uri}: column `{column}` holds a NULL list, and a ClickHouse Array cannot be NULL: it would load as [], the same value as an empty list. \
             Nothing was written and no table was created. {}",
            crate::load::part_lists::null_list_remedy(
                column,
                seeded!(
                    "clickhouse-cdc-null-array-names-a-query",
                    false,
                    role != PartRole::Batch
                )
            )
        ),
    }
}

/// Refuse a change-log part whose `__pos` head is of a shape ClickHouse cannot version, before any table is created.
fn refuse_unorderable_positions(
    store: &GcsStore,
    key: &str,
    meta: &parquet::file::metadata::ParquetMetaData,
    uri: &str,
) -> Result<()> {
    for pos in crate::load::part_pos::head_positions(store, key, meta)? {
        if let Some(why) = rivet_core::facade::change_order::clickhouse_legacy_refusal(&pos) {
            return Err(crate::load::refused(
                crate::error::codes::LOAD_CDC_POSITION_UNORDERABLE,
                format!(
                    "{uri}: {why}. Nothing was written and no table was created. {}",
                    crate::source::cdc::checkpoint_identity::RECOVER
                ),
            ));
        }
    }
    Ok(())
}

/// Refuse a part holding a date or timestamp outside the range ClickHouse holds, or one its footer cannot bound.
pub(super) fn refuse_unholdable_temporals(
    meta: &parquet::file::metadata::ParquetMetaData,
    uri: &str,
) -> Result<()> {
    crate::load::target_range::refuse_outside_ranges(
        meta,
        uri,
        &crate::types::target::CLICKHOUSE_TEMPORAL_RANGES,
    )
}

/// The row count a Parquet footer declares.
fn footer_rows(meta: &parquet::file::metadata::ParquetMetaData) -> Result<u64> {
    u64::try_from(meta.file_metadata().num_rows())
        .or_code(&codes::LOAD_STAGING_OBJECT_UNSAFE)
        .context("a negative Parquet row count")
}

#[cfg(test)]
mod tests {
    use crate::clickhouse::ddl::{alter_add_columns_sql, columns_ddl};
    use crate::clickhouse::parts::{
        PartRead, PartRole, checked_parts, footer_rows, open_checked, pull_source, pullable,
        refuse_unholdable_temporals,
    };
    use crate::clickhouse::test_support::{part, spec};
    use crate::load::GcsStore;
    use crate::types::target::{FileColumn, TargetColumnSpec};
    use crate::types::{FillValue, RivetType};
    use anyhow::Result;

    const DATETIME64_MIN_SECS: i64 = -2_208_988_800;

    const DATETIME64_MAX_SECS: i64 = 10_413_791_999;

    /// The row counts of [`checked_parts`].
    fn checked_part_rows<'s>(
        store: impl FnOnce() -> Result<&'s GcsStore>,
        uris: &[String],
        role: PartRole,
    ) -> Result<Vec<u64>> {
        let parts = checked_parts(store, uris, role)?;
        Ok(parts.iter().map(|p| p.rows).collect())
    }

    /// The footer of a Parquet file held in memory.
    fn parquet_footer(file: &[u8]) -> parquet::file::metadata::ParquetMetaData {
        let file = bytes::Bytes::copy_from_slice(file);
        parquet::file::metadata::ParquetMetaDataReader::new()
            .parse_and_finish(&file)
            .unwrap()
    }

    /// A column whose earlier rows hold a known value is declared with it, and a part without the column leaves it to the table; once the source has the column no more, such a part gets NULL.
    #[test]
    fn a_known_fill_is_the_columns_default_and_lands_only_where_it_belongs() {
        let mut x = spec("x", RivetType::Int32);
        x.fill = Some(FillValue::Text("7".into()));
        let specs = [spec("id", RivetType::Int64), x];
        let declared = "`x` Nullable(Int32) DEFAULT CAST('7', 'Int32')";
        assert!(columns_ddl(&specs, &[]).contains(declared));
        let alter = alter_add_columns_sql("t", &specs, &[]).expect("one ALTER");
        assert!(
            alter.contains(&format!("ADD COLUMN IF NOT EXISTS {declared}")),
            "{alter}"
        );
        let read = PartRead::of(&specs, &[], None, &[]).expect("a known fill");
        let (without, with) = (part(&["id"]), part(&["id", "x"]));
        assert_eq!(
            read.insert_sql("t", "s", &without),
            "INSERT INTO t (`id`) SELECT `id` FROM s"
        );
        assert_eq!(read.structure(&without), "`id` Nullable(Int64)");
        assert_eq!(
            read.insert_sql("t", "s", &with),
            "INSERT INTO t (`id`, `x`) SELECT `id`, `x` FROM s"
        );
        assert_eq!(
            read.structure(&with),
            "`id` Nullable(Int64), `x` Nullable(Int32)"
        );
        let gone = [("x".to_string(), "Nullable(Int32)".to_string())];
        let read = PartRead::of(&specs[..1], &[], None, &gone).expect("a column gone");
        assert_eq!(
            read.insert_sql("t", "s", &without),
            "INSERT INTO t (`id`, `x`) SELECT `id`, defaultValueOfTypeName('Nullable(Int32)') FROM s"
        );
        assert_eq!(read.structure(&without), "`id` Nullable(Int64)");
        assert_eq!(
            read.insert_sql("t", "s", &with),
            "INSERT INTO t (`id`, `x`) SELECT `id`, `x` FROM s"
        );
        let ids = [("u".to_string(), "Array(Nullable(UUID))".to_string())];
        let read = PartRead::of(&specs[..1], &[], None, &ids).expect("a column gone");
        let held = part(&["id", "u"]);
        assert!(
            read.structure(&held)
                .ends_with("`u` Array(Nullable(FixedString(16)))")
        );
        assert!(
            read.insert_sql("t", "s", &held)
                .contains("arrayMap(x1 -> toUUID(")
        );
    }

    /// A part written before a rename lands by the name it holds the column under; a column that name is not the part's stays out of it.
    #[test]
    fn a_part_is_read_under_the_names_it_holds() {
        let read = |held: Option<FileColumn>, ty: RivetType| TargetColumnSpec {
            read_from: held,
            ..spec("x", ty)
        };
        let named = Some(FileColumn::Named("w".into()));
        let id = spec("id", RivetType::Int64);
        assert!(PartRead::of(std::slice::from_ref(&id), &[], None, &[]).is_none());
        for (held, ty, columns, structure, insert) in [
            (
                named.clone(),
                RivetType::Int64,
                &["id", "w"][..],
                "`id` Nullable(Int64), `w` Nullable(Int64)",
                "INSERT INTO t (`id`, `x`) SELECT `id`, `w` FROM s",
            ),
            (
                named.clone(),
                RivetType::Uuid,
                &["id", "w"],
                "`id` Nullable(Int64), `w` Nullable(FixedString(16))",
                "INSERT INTO t (`id`, `x`) SELECT `id`, toUUID(UUIDNumToString(`w`)) AS `w` FROM s",
            ),
            (
                named,
                RivetType::Int64,
                &["id"],
                "`id` Nullable(Int64)",
                "INSERT INTO t (`id`) SELECT `id` FROM s",
            ),
            (
                Some(FileColumn::Absent),
                RivetType::Int64,
                &["id", "x"],
                "`id` Nullable(Int64)",
                "INSERT INTO t (`id`) SELECT `id` FROM s",
            ),
        ] {
            let r = PartRead::of(&[id.clone(), read(held, ty)], &[], None, &[]).unwrap();
            assert_eq!(r.structure(&part(columns)), structure);
            assert_eq!(r.insert_sql("t", "s", &part(columns)), insert);
        }
    }

    /// The pre-write check returns every part's rows in order, reads more parts than one wave holds, and reports the FIRST out-of-range part.
    #[test]
    fn the_pre_write_check_counts_every_part_and_names_the_first_one_out_of_range() {
        let dir = tempfile::tempdir().unwrap();
        let write = |name: &str, secs: &[i64]| {
            let micros: Vec<i64> = secs.iter().map(|s| s * 1_000_000).collect();
            let col = arrow::array::TimestampMicrosecondArray::from(micros).with_timezone("UTC");
            let batch = arrow::record_batch::RecordBatch::try_from_iter([(
                "ts",
                crate::test_arrow::array_ref(col),
            )])
            .unwrap();
            let mut buf = Vec::new();
            let mut w =
                parquet::arrow::ArrowWriter::try_new(&mut buf, batch.schema(), None).unwrap();
            w.write(&batch).unwrap();
            w.close().unwrap();
            std::fs::write(dir.path().join(name), buf).unwrap();
            format!("gs://b/{name}")
        };
        let store = GcsStore::open_fs(dir.path().to_str().unwrap()).unwrap();
        let good: Vec<String> = (0..crate::load::target_range::FOOTER_READERS + 3)
            .map(|i| write(&format!("p{i:02}.parquet"), &vec![0; i + 1]))
            .collect();
        assert_eq!(
            checked_part_rows(|| Ok(&store), &good, PartRole::Batch).unwrap(),
            (1..=u64::try_from(good.len()).unwrap()).collect::<Vec<_>>(),
            "one count per part, in the order given"
        );
        assert_eq!(
            checked_part_rows(
                || Err(test_anyhow!("no store is opened for a load of no parts")),
                &[],
                PartRole::Batch
            )
            .unwrap(),
            Vec::<u64>::new()
        );

        let mut mixed = good.clone();
        mixed.insert(1, write("late.parquet", &[DATETIME64_MAX_SECS + 1]));
        mixed.push(write("early.parquet", &[DATETIME64_MIN_SECS - 1]));
        let err = format!(
            "{:#}",
            checked_part_rows(|| Ok(&store), &mixed, PartRole::Batch).unwrap_err()
        );
        assert!(
            err.contains("gs://b/late.parquet")
                && err.contains("outside ClickHouse DateTime64's range"),
            "the first bad part in list order is the one named: {err}"
        );
        let gone = vec![good[0].clone(), "gs://b/absent.parquet".to_string()];
        let err = format!(
            "{:#}",
            checked_part_rows(|| Ok(&store), &gone, PartRole::Batch).unwrap_err()
        );
        assert!(
            err.contains("reading the footer of gs://b/absent.parquet"),
            "{err}"
        );
    }

    /// A Parquet file of one timestamp, `secs` after the epoch.
    fn file_of(secs: i64) -> Vec<u8> {
        let col = arrow::array::TimestampMicrosecondArray::from(vec![secs * 1_000_000]);
        let col = crate::test_arrow::array_ref(col.with_timezone("UTC"));
        let batch = arrow::record_batch::RecordBatch::try_from_iter([("ts", col)]).unwrap();
        let mut buf = Vec::new();
        let mut w = parquet::arrow::ArrowWriter::try_new(&mut buf, batch.schema(), None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        buf
    }

    /// A part is sent as the object its checks read: one written again is refused and taken by the next load, and a store that cannot tell has the footer checked again.
    #[test]
    fn a_part_written_again_after_its_checks_is_not_sent_unchecked() {
        let uris = ["gs://b/p.parquet".to_string()];
        let late = DATETIME64_MAX_SECS + 1;
        for (tags, secs, code) in [
            (["one", "one"], 0, None),
            (["one", "two"], 0, Some("RIVET_LOAD_RUN_LANDED_DURING_LOAD")),
            (["", ""], 0, None),
            (["", ""], late, Some("RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE")),
        ] {
            let stand = crate::test_stub::http::Stand::bucket(true, move |nth| match nth {
                0 => (tags[0], file_of(0)),
                _ => (tags[1], file_of(secs)),
            });
            let store = GcsStore::new(&crate::config::DestinationConfig {
                destination_type: crate::config::DestinationType::Gcs,
                bucket: Some("b".into()),
                allow_anonymous: true,
                endpoint: Some(stand.endpoint().to_string()),
                ..Default::default()
            })
            .unwrap();
            let open = || {
                let parts = checked_parts(|| Ok(&store), &uris, PartRole::Batch)?;
                let (mut body, size) = open_checked(&store, "p.parquet", &uris[0], &parts[0])?;
                let mut sent = Vec::new();
                std::io::Read::read_to_end(&mut body, &mut sent).unwrap();
                assert_eq!(u64::try_from(sent.len()).unwrap(), size);
                Ok::<_, anyhow::Error>(sent)
            };
            let case = format!("{tags:?} {secs}");
            match (open(), code) {
                (Ok(sent), None) => assert!(sent == file_of(secs), "{case}"),
                (Err(e), Some(code)) => {
                    assert_eq!(crate::error::error_code(&e), Some(code), "{case}: {e:#}");
                    assert_eq!(open().is_ok(), secs == 0, "the next load: {case}");
                }
                (got, _) => test_panic!("{case}: {got:?}"),
            }
        }
    }

    const LEGACY_POS: &str = r#"{"_data":"826A4E","rt":"826A4E"}"#;

    fn part_of_positions(dir: &std::path::Path, name: &str, pos: &[Option<&str>]) -> String {
        let ids = arrow::array::Int64Array::from_iter_values(0..i64::try_from(pos.len()).unwrap());
        let batch = arrow::record_batch::RecordBatch::try_from_iter([
            ("id", crate::test_arrow::array_ref(ids)),
            (
                "__pos",
                crate::test_arrow::array_ref(arrow::array::StringArray::from(pos.to_vec())),
            ),
        ])
        .unwrap();
        let mut buf = Vec::new();
        let mut w = parquet::arrow::ArrowWriter::try_new(&mut buf, batch.schema(), None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        std::fs::write(dir.join(name), buf).unwrap();
        format!("gs://b/{name}")
    }

    /// A Mongo part without clusterTime is refused before any write with the one re-baseline remedy.
    #[test]
    fn a_legacy_mongo_part_is_refused_before_any_write_and_every_other_shape_passes() {
        let dir = tempfile::tempdir().unwrap();
        let store = GcsStore::open_fs(dir.path().to_str().unwrap()).unwrap();
        let ok = [
            Some(r#"{"_data":"826A4E","rt":"826A4E","ct":7,"ord":1}"#),
            Some(r#"{"_data":"826A4E","rt":"826A4E","ct":0,"ord":0}"#),
            Some(r#"{"file":"binlog.000047","pos":10840633}"#),
            Some(r#"{"lsn":"3D/484A4908"}"#),
            Some(r#"{"lsn":"0000002d000000d80194"}"#),
            None,
        ];
        let good: Vec<String> = ok
            .iter()
            .enumerate()
            .map(|(i, p)| part_of_positions(dir.path(), &format!("g{i}.parquet"), &[*p, *p]))
            .collect();
        assert_eq!(
            checked_part_rows(|| Ok(&store), &good, PartRole::CdcChangeLog).unwrap(),
            vec![2; good.len()]
        );
        let legacy = part_of_positions(dir.path(), "legacy.parquet", &[None, Some(LEGACY_POS)]);
        let mixed = vec![good[0].clone(), legacy.clone()];
        let err = checked_part_rows(|| Ok(&store), &mixed, PartRole::CdcChangeLog).unwrap_err();
        assert!(err.is::<crate::load::Refused>(), "{err:#}");
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_LOAD_CDC_POSITION_UNORDERABLE")
        );
        assert_eq!(
            format!("{err:#}"),
            format!(
                "{legacy}: rivet: this MongoDB __pos carries no clusterTime (the part was written by a rivet older than the clusterTime stamp), so ClickHouse cannot order it against its neighbours (ADR-0035 CH7). Nothing was written and no table was created. {}",
                crate::source::cdc::checkpoint_identity::RECOVER
            )
        );
        assert_eq!(
            checked_part_rows(|| Ok(&store), &mixed, PartRole::Batch).unwrap(),
            vec![2, 2],
            "a load that is not a change log never reads __pos"
        );
    }

    /// A NULL list is refused before any write with its column and both remedies; an empty list and a NULL element pass.
    #[test]
    fn a_null_list_is_refused_before_any_write_and_an_empty_list_or_null_element_passes() {
        use arrow::array::ListArray;
        use arrow::datatypes::Int32Type;
        let dir = tempfile::tempdir().unwrap();
        let store = GcsStore::open_fs(dir.path().to_str().unwrap()).unwrap();
        let write = |name: &str, rows: Vec<Option<Vec<Option<i32>>>>| {
            let col = ListArray::from_iter_primitive::<Int32Type, _, _>(rows);
            let batch = arrow::record_batch::RecordBatch::try_from_iter([(
                "tags",
                crate::test_arrow::array_ref(col),
            )])
            .unwrap();
            let mut buf = Vec::new();
            let mut w =
                parquet::arrow::ArrowWriter::try_new(&mut buf, batch.schema(), None).unwrap();
            w.write(&batch).unwrap();
            w.close().unwrap();
            std::fs::write(dir.path().join(name), buf).unwrap();
            format!("gs://b/{name}")
        };
        let clean = write(
            "clean.parquet",
            vec![Some(vec![]), Some(vec![Some(1), None])],
        );
        let nulls = write("nulls.parquet", vec![Some(vec![Some(1)]), None]);
        assert_eq!(
            checked_part_rows(|| Ok(&store), std::slice::from_ref(&clean), PartRole::Batch)
                .unwrap(),
            vec![2]
        );
        let both = vec![clean, nulls.clone()];
        let err = checked_part_rows(|| Ok(&store), &both, PartRole::Batch).unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE")
        );
        assert_eq!(
            format!("{err:#}"),
            format!(
                "{nulls}: column `tags` holds a NULL list, and a ClickHouse Array cannot be NULL: it would load as [], the same value as an empty list. \
                 Nothing was written and no table was created. In the export's `query:` read it as COALESCE(tags, '{{}}') AS tags to load [] on purpose, \
                 or as tags::text AS tags to keep the NULL, or correct the source value."
            )
        );
        for role in [PartRole::CdcBaseline, PartRole::CdcChangeLog] {
            let err =
                checked_part_rows(|| Ok(&store), std::slice::from_ref(&nulls), role).unwrap_err();
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE")
            );
            assert_eq!(
                format!("{err:#}"),
                format!(
                    "{nulls}: column `tags` holds a NULL list, and a ClickHouse Array cannot be NULL: it would load as [], the same value as an empty list. \
                     Nothing was written and no table was created. A CDC export cannot reshape `tags` in its config, and the part holding the NULL stays staged, so fixing the source alone does not lift this refusal. \
                     Give every row a list in `tags` in the source (an empty list if [] is what is meant), then re-baseline the stream. {}",
                    crate::source::cdc::checkpoint_identity::RECOVER
                )
            );
        }
    }

    /// A NULL list in a change-log delete row passes only for the change-log role; every other role refuses it.
    #[test]
    fn a_null_list_in_a_delete_row_passes_only_for_the_change_log_role() {
        use arrow::array::{ListArray, StringArray};
        use arrow::datatypes::Int32Type;

        let dir = tempfile::tempdir().unwrap();
        let store = GcsStore::open_fs(dir.path().to_str().unwrap()).unwrap();
        let tags =
            ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![Some(1)]), None]);
        let ops = StringArray::from(vec![
            crate::source::cdc::ChangeOp::Insert.as_str(),
            crate::source::cdc::ChangeOp::Delete.as_str(),
        ]);
        let batch = arrow::record_batch::RecordBatch::try_from_iter([
            ("tags", crate::test_arrow::array_ref(tags)),
            ("__op", crate::test_arrow::array_ref(ops)),
        ])
        .unwrap();
        let mut buf = Vec::new();
        let mut w = parquet::arrow::ArrowWriter::try_new(&mut buf, batch.schema(), None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        std::fs::write(dir.path().join("del.parquet"), buf).unwrap();
        let part = vec!["gs://b/del.parquet".to_string()];
        assert_eq!(
            checked_part_rows(|| Ok(&store), &part, PartRole::CdcChangeLog).unwrap(),
            vec![2]
        );
        for role in [PartRole::Batch, PartRole::CdcBaseline] {
            let err = checked_part_rows(|| Ok(&store), &part, role).unwrap_err();
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE"),
                "{role:?}"
            );
        }
    }

    #[test]
    fn a_part_is_refused_only_past_either_end_of_datetime64() {
        let part = |secs: i64| {
            let col = arrow::array::TimestampMicrosecondArray::from(vec![secs * 1_000_000])
                .with_timezone("UTC");
            let batch = arrow::record_batch::RecordBatch::try_from_iter([(
                "ts",
                crate::test_arrow::array_ref(col),
            )])
            .unwrap();
            let mut buf = Vec::new();
            let mut w =
                parquet::arrow::ArrowWriter::try_new(&mut buf, batch.schema(), None).unwrap();
            w.write(&batch).unwrap();
            w.close().unwrap();
            parquet_footer(&buf)
        };
        for ok in [DATETIME64_MIN_SECS, 0, DATETIME64_MAX_SECS] {
            assert!(
                refuse_unholdable_temporals(&part(ok), "gs://b/p").is_ok(),
                "{ok}"
            );
        }
        for bad in [DATETIME64_MIN_SECS - 1, DATETIME64_MAX_SECS + 1] {
            let err = refuse_unholdable_temporals(&part(bad), "gs://b/p").unwrap_err();
            assert!(
                format!("{err:#}").contains("outside ClickHouse DateTime64's range"),
                "{bad}"
            );
        }
    }

    /// A Date32 part is refused only past either end of the range ClickHouse holds.
    #[test]
    fn a_date_part_is_refused_only_past_either_end_of_date32() {
        let part = |days: i32| {
            let col = arrow::array::Date32Array::from(vec![days]);
            let batch = arrow::record_batch::RecordBatch::try_from_iter([(
                "d",
                crate::test_arrow::array_ref(col),
            )])
            .unwrap();
            let mut buf = Vec::new();
            let mut w =
                parquet::arrow::ArrowWriter::try_new(&mut buf, batch.schema(), None).unwrap();
            w.write(&batch).unwrap();
            w.close().unwrap();
            parquet_footer(&buf)
        };
        let (lo, hi) = (-25_567, 120_529);
        for ok in [lo, 0, hi] {
            assert!(
                refuse_unholdable_temporals(&part(ok), "gs://b/p").is_ok(),
                "{ok}"
            );
        }
        for (bad, shown) in [(lo - 1, "1899-12-31"), (hi + 1, "2300-01-01")] {
            let err = refuse_unholdable_temporals(&part(bad), "gs://b/p").unwrap_err();
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE"),
                "{bad}"
            );
            let text = format!("{err:#}");
            assert!(
                text.contains(&format!("column `d` holds {shown}"))
                    && text.contains("outside ClickHouse Date32's range")
                    && text.contains("Cast the column to text in the export's `query:`"),
                "{text}"
            );
        }
    }

    /// A part whose timestamp the footer cannot bound is refused.
    #[test]
    fn a_part_the_footer_cannot_clear_is_refused() {
        use parquet::file::properties::{EnabledStatistics, WriterProperties};

        let part = |groups: &[Vec<Option<i64>>], stats: EnabledStatistics| {
            let props = WriterProperties::builder()
                .set_statistics_enabled(stats)
                .build();
            let batches: Vec<_> = groups
                .iter()
                .map(|g| {
                    let secs: Vec<Option<i64>> =
                        g.iter().map(|s| s.map(|s| s * 1_000_000)).collect();
                    let col =
                        arrow::array::TimestampMicrosecondArray::from(secs).with_timezone("UTC");
                    arrow::record_batch::RecordBatch::try_from_iter([(
                        "ts",
                        crate::test_arrow::array_ref(col),
                    )])
                    .unwrap()
                })
                .collect();
            let mut buf = Vec::new();
            let mut w =
                parquet::arrow::ArrowWriter::try_new(&mut buf, batches[0].schema(), Some(props))
                    .unwrap();
            for batch in &batches {
                w.write(batch).unwrap();
                w.flush().unwrap();
            }
            w.close().unwrap();
            parquet_footer(&buf)
        };
        let late = Some(DATETIME64_MAX_SECS + 1);
        let hidden = part(&[vec![None], vec![late]], EnabledStatistics::Chunk);
        let err = format!(
            "{:#}",
            refuse_unholdable_temporals(&hidden, "gs://b/p").unwrap_err()
        );
        assert!(
            err.contains("outside ClickHouse DateTime64's range"),
            "{err}"
        );
        let blind = part(&[vec![Some(0)]], EnabledStatistics::None);
        let err = format!(
            "{:#}",
            refuse_unholdable_temporals(&blind, "gs://b/p").unwrap_err()
        );
        assert!(err.contains("has no min/max statistics"), "{err}");
        assert!(
            refuse_unholdable_temporals(
                &part(&[vec![None], vec![Some(0)]], EnabledStatistics::Chunk),
                "gs://b/p"
            )
            .is_ok(),
            "an all-NULL row group beside an in-range one loads"
        );
    }

    #[test]
    fn the_row_count_is_the_parquet_footers() {
        let batch = arrow::record_batch::RecordBatch::try_from_iter([(
            "id",
            crate::test_arrow::array_ref(arrow::array::Int64Array::from(vec![1, 2, 3])),
        )])
        .unwrap();
        let mut buf = Vec::new();
        let mut w = parquet::arrow::ArrowWriter::try_new(&mut buf, batch.schema(), None).unwrap();
        w.write(&batch).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        assert_eq!(footer_rows(&parquet_footer(&buf)).unwrap(), 6);
    }

    #[test]
    fn only_a_plain_key_is_read_by_clickhouse_itself() {
        assert!(pullable("b", "exports/t/snapshot/part-000=1_run.parquet"));
        for key in [
            "t/a?b.parquet",
            "t/a*b.parquet",
            "t/{a,b}.parquet",
            "t/x%20y.parquet",
            "Order Details/p.parquet",
            "Détails/p.parquet",
            "t/a#b.parquet",
        ] {
            assert!(!pullable("b", key), "{key}");
        }
    }

    #[test]
    fn a_pull_reads_the_part_with_the_function_of_its_store() {
        assert_eq!(
            pull_source("nc", "gs", "b", "p/part'1.parquet", None),
            "gcs(nc, filename = 'b/p/part\\'1.parquet', format = 'Parquet')"
        );
        assert_eq!(
            pull_source("nc", "s3", "b", "p/a.parquet", None),
            "s3(nc, filename = 'b/p/a.parquet', format = 'Parquet')"
        );
        assert_eq!(
            pull_source("nc", "az", "c", "p/a.parquet", None),
            "azureBlobStorage(nc, container = 'c', blob_path = 'p/a.parquet', format = 'Parquet')"
        );
        assert_eq!(
            pull_source(
                "nc",
                "s3",
                "b",
                "p/a.parquet",
                Some("`u` Nullable(FixedString(16))")
            ),
            "s3(nc, filename = 'b/p/a.parquet', format = 'Parquet', \
             structure = '`u` Nullable(FixedString(16))')"
        );
    }
}
