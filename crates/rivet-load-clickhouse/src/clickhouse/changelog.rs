//! The change log: its shape, and why an existing table cannot take a load as its log.

use crate::clickhouse::ddl::order_by;
use crate::clickhouse::parts::PartRead;
use crate::clickhouse::server::Repeat;
use crate::clickhouse::types::uuid_from_bytes;
use crate::clickhouse::warehouse::{ClickHouse, literal};
use crate::load::cdc;
use crate::types::target::TargetColumnSpec;
use anyhow::Result;

/// A CDC log collapses a resent part's copies by key and version.
pub(super) fn changelog_repeat(cdc: bool) -> Repeat {
    if cdc {
        Repeat::Safe
    } else {
        Repeat::Undelivered
    }
}

/// A change log's columns: rivet's meta columns, then the data columns.
pub(super) fn changelog_specs(specs: &[TargetColumnSpec]) -> Vec<TargetColumnSpec> {
    let mut full = cdc::meta_column_specs(&ClickHouse);
    full.extend(
        specs
            .iter()
            .filter(|s| !cdc::is_meta_column(&s.column_name))
            .cloned(),
    );
    full
}

/// How a change-log part is read: its meta columns come with the data columns, so a UUID read never drops them; `seq` is the `__seq` of every row, where the part holds none.
pub(super) fn changelog_read(
    specs: &[TargetColumnSpec],
    not_null: &[String],
    seq: Option<i64>,
    gone: &[(String, String)],
) -> Option<PartRead> {
    PartRead::of(&changelog_specs(specs), not_null, seq, gone)
}

/// The engine, key and version column of a change log (ADR-0035 CH2, CH10).
pub(super) struct ChangelogShape<'a> {
    pub(super) engine: &'static str,
    pub(super) partition: Option<&'a str>,
    pub(super) order_by: String,
    pub(super) not_null: &'a [String],
    pub(super) version_column: String,
}

/// A CDC log collapses versions by the PK; an incremental log is a plain `MergeTree`.
pub(super) fn changelog_shape<'a>(
    cdc: bool,
    table: &str,
    pk: &'a [String],
    partition: Option<&'a str>,
) -> Result<ChangelogShape<'a>> {
    if !cdc {
        return Ok(ChangelogShape {
            engine: "MergeTree",
            partition,
            order_by: order_by(&[]),
            not_null: &[],
            version_column: String::new(),
        });
    }
    if pk.is_empty() {
        crate::rivet_bail!(
            crate::error::codes::LOAD_PRIMARY_KEY_MISSING,
            "ClickHouse CDC load of `{table}` needs a primary key: the change log collapses \
             versions by key (ADR-0035 CH2) — set `load.pk`"
        );
    }
    Ok(ChangelogShape {
        engine: "ReplacingMergeTree(__ver)",
        partition,
        order_by: order_by(pk),
        not_null: pk,
        version_column: format!(
            ",\n  `__ver` UInt256 MATERIALIZED {}",
            rivet_core::facade::change_order::clickhouse_version_expr()
        ),
    })
}

/// Whether a table of `engine` keeps its rows on the one replica that took them.
pub(super) fn on_one_replica(engine: &str, replicated: bool) -> bool {
    replicated && !engine.starts_with("Replicated") && !engine.starts_with("Shared")
}

/// What is wrong with a table that keeps its rows on one replica.
pub(super) fn one_replica_cause(table: &str, engine: &str) -> String {
    format!(
        "`{table}` is a {engine} in a Replicated database: its rows are only on the replica that \
         took them, and the others serve it without them."
    )
}

/// How to start the change log `changes` under `view` over.
pub(super) fn restart_log(changes: &str, view: &str) -> String {
    format!(
        "Drop `{changes}` and `{view}`, then start the log over: an incremental \
         export with `rivet state reset`; a CDC stream with its re-baseline. {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// A refusal for the reason `why`, when there is one.
pub(super) fn refuse_conflict(why: Option<String>) -> Result<()> {
    match why {
        None => Ok(()),
        Some(why) => Err(crate::load::refused(
            crate::error::codes::LOAD_TARGET_OBJECT_CONFLICT,
            why,
        )),
    }
}

/// Why an existing change log (`engine`, `sorting_key`, `partition_key`, column types) cannot take a load shaped `shape` over `wanted`, or `None`.
pub(super) fn changelog_conflict(
    changes: &str,
    restart: &str,
    shape: &ChangelogShape<'_>,
    pk: &[String],
    (engine, sorting_key, partition_key): (&str, &str, &str),
    existing: &[(&str, &str)],
    wanted: &[(&str, &str)],
) -> Option<String> {
    let want_engine = shape.engine.split('(').next().unwrap_or(shape.engine);
    let engine = ["Replicated", "Shared"]
        .iter()
        .find_map(|p| engine.strip_prefix(p))
        .unwrap_or(engine);
    if engine != want_engine {
        return Some(format!(
            "`{changes}` is a {engine}, but this load writes a {want_engine} change log \
             (the export's mode changed; ADR-0035). Nothing was written. {restart}"
        ));
    }
    let sorting_key = sorting_key.trim();
    let key: Vec<String> = seeded!(
        "clickhouse-paren-sorting-key",
        sorting_key,
        sorting_key
            .strip_prefix('(')
            .and_then(|k| k.strip_suffix(')'))
            .filter(|k| !k.contains(['(', ')']))
            .unwrap_or(sorting_key)
    )
    .split(',')
    .map(|c| c.trim().trim_matches('`').to_string())
    .filter(|c| !c.is_empty())
    .collect();
    if want_engine == "ReplacingMergeTree" && key != pk {
        return Some(format!(
            "`{changes}` collapses versions by ({}), but `load.pk` is now ({}): rows the old key \
             already merged cannot be told apart again. Nothing was written. {restart}",
            key.join(", "),
            pk.join(", ")
        ));
    }
    let bare = |e: &str| e.replace(['`', ' '], "");
    if let Some(declared) = shape.partition
        && bare(declared) != bare(partition_key)
    {
        let existing = if partition_key.is_empty() {
            "nothing"
        } else {
            partition_key
        };
        return Some(format!(
            "`{changes}` is partitioned by {existing}, but the load declares {declared}; \
             ClickHouse cannot re-partition a table in place. Nothing was written. Set \
             `partition:` back to keep the log, or take the new partition: {restart}"
        ));
    }
    wanted.iter().find_map(|&(name, want)| {
        let (_, have) = existing.iter().find(|(n, _)| *n == name)?;
        (*have != want && !zone_less_of(have, want)).then(|| {
            if let Some(depth) = uuid_bytes_depth(have, want) {
                return uuid_bytes_conflict(changes, name, want, depth, restart);
            }
            format!(
                "column `{name}` of `{changes}` is {have}, but the export now resolves it to {want}; \
                 inserting would convert every value silently. Nothing was written. If the source only \
                 widened the column and kept every value (an integer to a larger one), widen it with \
                 `ALTER TABLE {changes} MODIFY COLUMN `{name}` {want}` (not possible for a key column). \
                 If the source computed new values (`ALTER COLUMN ... TYPE ... USING`) or rounded them \
                 (fewer digits after the point), that would keep or cut the old ones: take the new \
                 type with the source's values: {restart}"
            )
        })
    })
}

/// The `Array` depth of a column an earlier release landed as `FixedString(16)` bytes where `want` is a native `UUID`.
fn uuid_bytes_depth(have: &str, want: &str) -> Option<usize> {
    (want.contains("UUID") && have == want.replace("UUID", "FixedString(16)"))
        .then(|| want.matches("Array(").count())
}

/// The refusal for a log whose UUID column holds the 16 raw bytes, with the statements that convert it in place.
fn uuid_bytes_conflict(
    changes: &str,
    name: &str,
    want: &str,
    depth: usize,
    restart: &str,
) -> String {
    let new = format!("{name}__uuid");
    format!(
        "column `{name}` of `{changes}` holds UUIDs as FixedString(16) raw bytes, as a rivet \
         release before the native UUID load wrote them, but this load writes {want}. Nothing \
         was written. Convert the column in place with these statements, in order (not possible \
         for a key column):\n\
         ALTER TABLE {changes} ADD COLUMN `{new}` {want}\n\
         ALTER TABLE {changes} UPDATE `{new}` = {} WHERE 1 SETTINGS mutations_sync = 2\n\
         ALTER TABLE {changes} DROP COLUMN `{name}`\n\
         ALTER TABLE {changes} RENAME COLUMN `{new}` TO `{name}`\n\
         Or take the new type: {restart}",
        uuid_from_bytes(&format!("`{name}`"), depth)
    )
}

/// Whether `have` is `want` without the zone rivet declares timestamps in.
fn zone_less_of(have: &str, want: &str) -> bool {
    let zoned = format!(", '{}')", crate::types::target::CLICKHOUSE_TIMESTAMP_ZONE);
    want.contains(&zoned) && have == want.replace(&zoned, ")")
}

/// A warning for each existing column declared without the zone rivet now declares.
pub(super) fn zone_less_columns(
    changes: &str,
    existing: &[(&str, &str)],
    wanted: &[(&str, &str)],
) -> Vec<String> {
    wanted
        .iter()
        .filter_map(|&(name, want)| {
            let (_, have) = existing.iter().find(|(n, _)| *n == name)?;
            zone_less_of(have, want).then(|| {
                format!(
                    "column `{name}` of `{changes}` is {have}: ClickHouse shows its values in the \
                     server's time zone, not as the source wrote them; rivet declares {want} for \
                     new tables and keeps loading this one as it is. To read the values as written: \
                     `ALTER TABLE {changes} MODIFY COLUMN `{name}` {want}` (not possible for a key column)"
                )
            })
        })
        .collect()
}

/// One row, tab-separated: how ClickHouse itself spells each of `types`, so a declared `Decimal64(6)` compares equal to the catalog's `Decimal(18, 6)`.
pub(super) fn canonical_types_sql(types: &[String]) -> String {
    let cols = types
        .iter()
        .map(|t| format!("toTypeName(defaultValueOfTypeName({}))", literal(t)))
        .collect::<Vec<_>>()
        .join(", ");
    format!("SELECT {cols} FORMAT TSVRaw")
}

#[cfg(test)]
mod tests {
    use crate::clickhouse::changelog::{
        ChangelogShape, canonical_types_sql, changelog_conflict, changelog_read, changelog_repeat,
        changelog_shape, changelog_specs, restart_log, uuid_bytes_depth, zone_less_columns,
    };
    use crate::clickhouse::parts::PartRead;
    use crate::clickhouse::server::Repeat;
    use crate::clickhouse::test_support::{list, part, spec};
    use crate::clickhouse::types::uuid_from_bytes;
    use crate::types::RivetType;

    /// A part with a UUID column is read as its bytes and converted; a part without one is inserted as it always was.
    #[test]
    fn a_part_with_uuid_columns_is_converted_and_one_without_is_untouched() {
        let bare = part(&[]);
        let specs = [
            spec("id", RivetType::Int64),
            spec("u", RivetType::Uuid),
            spec("us", list(RivetType::Uuid)),
            spec("name", RivetType::String),
        ];
        let read = PartRead::of(&specs, &["id".to_string()], None, &[]).expect("holds a uuid");
        assert_eq!(
            read.structure(&bare),
            "`id` Int64, `u` Nullable(FixedString(16)), \
             `us` Array(Nullable(FixedString(16))), `name` Nullable(String)"
        );
        assert_eq!(
            read.insert_sql("d.t", "input('s')", &bare),
            "INSERT INTO d.t (`id`, `u`, `us`, `name`) SELECT `id`, \
             toUUID(UUIDNumToString(`u`)) AS `u`, \
             arrayMap(x1 -> toUUID(UUIDNumToString(x1)), `us`) AS `us`, `name` FROM input('s')"
        );
        let log = changelog_read(&specs, &["id".to_string()], None, &[]).expect("holds a uuid");
        let log = log.insert_sql("t", "s", &bare);
        assert!(
            log.starts_with("INSERT INTO t (`__op`, `__pos`, `__seq`, `id`")
                && log.contains("SELECT `__op`, `__pos`, `__seq`, `id`"),
            "{log}"
        );
        let plain = [spec("id", RivetType::Int64)];
        assert!(changelog_read(&plain, &[], None, &[]).is_none());
        let ranked = changelog_read(&plain, &[], Some(7), &[]).expect("each row gets a rank");
        assert_eq!(
            ranked.insert_sql("t", "s", &bare),
            "INSERT INTO t (`__op`, `__pos`, `__seq`, `id`) SELECT `__op`, `__pos`, 7, `id` FROM s"
        );
        let key = PartRead::of(&specs, &["u".to_string()], None, &[]).expect("holds a uuid");
        let key = key.structure(&bare);
        assert!(key.contains("`u` FixedString(16)"), "{key}");
        assert!(
            PartRead::of(
                &[spec("id", RivetType::Int64), spec("j", RivetType::Json)],
                &[],
                None,
                &[]
            )
            .is_none()
        );
        assert_eq!(
            uuid_from_bytes("c", 2),
            "arrayMap(x2 -> arrayMap(x1 -> toUUID(UUIDNumToString(x1)), x2), c)"
        );
    }

    /// A log an earlier release wrote with `FixedString(16)` is refused with statements that convert it, and no other type pair gets them.
    #[test]
    fn a_log_holding_uuid_bytes_is_refused_with_its_conversion() {
        let pk = ["id".to_string()];
        let shape = changelog_shape(false, "t", &pk, None).unwrap();
        let conflict = |have: &str, want: &str| {
            changelog_conflict(
                "d.t__changes",
                &restart_log("d.t__changes", "d.t"),
                &shape,
                &pk,
                ("MergeTree", "", ""),
                &[("c", have)],
                &[("c", want)],
            )
        };
        let scalar = conflict("Nullable(FixedString(16))", "Nullable(UUID)").expect("refused");
        assert!(
            scalar
                .contains("column `c` of `d.t__changes` holds UUIDs as FixedString(16) raw bytes")
                && scalar
                    .contains("ALTER TABLE d.t__changes ADD COLUMN `c__uuid` Nullable(UUID)\n")
                && scalar.contains(
                    "ALTER TABLE d.t__changes UPDATE `c__uuid` = toUUID(UUIDNumToString(`c`)) \
                     WHERE 1 SETTINGS mutations_sync = 2\n"
                )
                && scalar.contains("ALTER TABLE d.t__changes DROP COLUMN `c`\n")
                && scalar.contains("ALTER TABLE d.t__changes RENAME COLUMN `c__uuid` TO `c`\n")
                && scalar.contains("Or take the new type: Drop `d.t__changes` and `d.t`")
                && !scalar.contains("MODIFY COLUMN"),
            "{scalar}"
        );
        let array =
            conflict("Array(Nullable(FixedString(16)))", "Array(Nullable(UUID))").expect("refused");
        assert!(
            array.contains("= arrayMap(x1 -> toUUID(UUIDNumToString(x1)), `c`) WHERE 1"),
            "{array}"
        );
        let other = conflict("Nullable(FixedString(16))", "Nullable(String)").expect("refused");
        assert!(other.contains("MODIFY COLUMN"), "{other}");
        assert_eq!(conflict("Nullable(UUID)", "Nullable(UUID)"), None);
        assert_eq!(uuid_bytes_depth("Nullable(String)", "Nullable(UUID)"), None);
        assert_eq!(uuid_bytes_depth("Nullable(Int32)", "Nullable(Int64)"), None);
        assert_eq!(
            uuid_bytes_depth("Nullable(FixedString(16))", "Nullable(UUID)"),
            Some(0)
        );
    }

    #[test]
    fn a_cdc_log_collapses_by_key_and_an_incremental_log_does_not() {
        let pk = ["id".to_string()];
        let cdc = changelog_shape(true, "t", &pk, None).unwrap();
        assert_eq!(cdc.engine, "ReplacingMergeTree(__ver)");
        assert_eq!(cdc.order_by, "(`id`)");
        assert_eq!(cdc.not_null, &pk);
        assert!(cdc.version_column.contains("`__ver` UInt256 MATERIALIZED"));
        let inc = changelog_shape(false, "t", &pk, None).unwrap();
        assert_eq!(
            (inc.engine, inc.order_by.as_str()),
            ("MergeTree", "tuple()")
        );
        assert!(inc.not_null.is_empty() && inc.version_column.is_empty());
        let err = changelog_shape(true, "t", &[], None)
            .err()
            .expect("no key refuses");
        assert!(err.to_string().contains("needs a primary key"), "{err}");
    }

    /// A part of a CDC log is resent after a lost answer, a part of an incremental log is not.
    #[test]
    fn only_a_cdc_log_collapses_a_resent_part() {
        assert_eq!(
            changelog_repeat(true),
            Repeat::Safe,
            "a CDC log collapses copies"
        );
        assert_eq!(
            changelog_repeat(false),
            Repeat::Undelivered,
            "an incremental log keeps them"
        );
    }

    #[test]
    fn the_log_puts_rivets_columns_first_and_never_twice() {
        let names: Vec<String> = changelog_specs(&[
            spec("__op", RivetType::String),
            spec("id", RivetType::Int64),
        ])
        .into_iter()
        .map(|s| s.column_name)
        .collect();
        assert_eq!(names, ["__op", "__pos", "__seq", "id"]);
    }

    /// An existing log is refused before any write when the load would corrupt it.
    #[test]
    fn an_existing_change_log_that_this_load_would_corrupt_is_refused() {
        let pk = ["id".to_string()];
        let cdc = changelog_shape(true, "t", &pk, None).unwrap();
        let inc = changelog_shape(false, "t", &pk, None).unwrap();
        let tz = "Nullable(DateTime64(6, 'UTC'))";
        let cdc_want = [("id", "Int64"), ("at", tz)];
        let inc_want = [("id", "Nullable(Int64)"), ("at", tz)];
        let cols = [("id", "Int64"), ("at", tz), ("__op", "Nullable(String)")];
        let inc_cols = [("id", "Nullable(Int64)"), ("at", tz)];
        let conflict = |shape: &ChangelogShape<'_>,
                        key: &[String],
                        existing: (&str, &str),
                        cols: &[(&str, &str)],
                        want: &[(&str, &str)]| {
            let (engine, sorting) = existing;
            changelog_conflict(
                "d.t__changes",
                &restart_log("d.t__changes", "d.t"),
                shape,
                key,
                (engine, sorting, ""),
                cols,
                want,
            )
        };
        assert_eq!(
            conflict(&cdc, &pk, ("ReplacingMergeTree", "id"), &cols, &cdc_want),
            None
        );
        assert_eq!(
            conflict(&inc, &pk, ("MergeTree", ""), &inc_cols, &inc_want),
            None
        );
        assert_eq!(
            conflict(
                &cdc,
                &pk,
                ("ReplicatedReplacingMergeTree", "id"),
                &cols,
                &cdc_want
            ),
            None,
            "a replicated or cloud engine is the same engine"
        );
        assert_eq!(
            conflict(&inc, &pk, ("SharedMergeTree", ""), &inc_cols, &inc_want),
            None
        );

        let mode = conflict(&inc, &pk, ("ReplacingMergeTree", "id"), &cols, &inc_want)
            .expect("cdc -> incremental");
        assert!(
            mode.contains("is a ReplacingMergeTree") && mode.contains("Nothing was written"),
            "{mode}"
        );
        assert!(
            conflict(&cdc, &pk, ("MergeTree", ""), &cols, &cdc_want).is_some(),
            "incremental -> cdc"
        );

        let wider = ["id".to_string(), "tenant".to_string()];
        let cdc2 = changelog_shape(true, "t", &wider, None).unwrap();
        let key = conflict(
            &cdc2,
            &wider,
            ("ReplacingMergeTree", "id"),
            &cols,
            &cdc_want,
        )
        .expect("pk changed");
        assert!(
            key.contains("collapses versions by (id)") && key.contains("(id, tenant)"),
            "{key}"
        );
        assert_eq!(
            conflict(
                &cdc2,
                &wider,
                ("ReplacingMergeTree", "id, `tenant`"),
                &cols,
                &cdc_want
            ),
            None,
            "the catalog's spelling of the same key"
        );
        assert_eq!(
            conflict(
                &cdc,
                &pk,
                ("ReplacingMergeTree", "(`id`)"),
                &cols,
                &cdc_want
            ),
            None,
            "a one-column key as ClickHouse 26 spells it"
        );
        assert!(
            conflict(
                &cdc,
                &pk,
                ("ReplacingMergeTree", "(id, toDate(at))"),
                &cols,
                &cdc_want
            )
            .is_some(),
            "a key that is an expression is not this load's key"
        );

        let narrow = [("id", "Int64"), ("at", "Nullable(DateTime64(3, 'UTC'))")];
        let ty = conflict(&cdc, &pk, ("ReplacingMergeTree", "id"), &narrow, &cdc_want)
            .expect("a type changed");
        assert!(
            ty.contains("column `at`") && ty.contains("MODIFY COLUMN"),
            "{ty}"
        );
        assert_eq!(
            canonical_types_sql(&["Decimal64(6)".into(), tz.into()]),
            "SELECT toTypeName(defaultValueOfTypeName('Decimal64(6)')), \
             toTypeName(defaultValueOfTypeName('Nullable(DateTime64(6, \\'UTC\\'))')) FORMAT TSVRaw"
        );
    }

    /// A declared partition must match the log's (as the catalog spells it).
    #[test]
    fn a_change_log_partitioned_otherwise_than_declared_is_refused() {
        let pk = ["id".to_string()];
        let cols = [("id", "Int64")];
        let declared = "toYYYYMM(`created_at`)";
        let conflict = |partition: Option<&str>, existing: &str| {
            let shape = changelog_shape(true, "t", &pk, partition).unwrap();
            changelog_conflict(
                "d.t__changes",
                &restart_log("d.t__changes", "d.t"),
                &shape,
                &pk,
                ("ReplacingMergeTree", "id", existing),
                &cols,
                &cols,
            )
        };
        assert_eq!(conflict(Some(declared), "toYYYYMM(created_at)"), None);
        assert_eq!(conflict(None, "toYear(created_at)"), None);
        assert_eq!(conflict(None, ""), None);
        let moved = conflict(Some(declared), "toYear(created_at)").expect("granularity changed");
        assert!(
            moved.contains("partitioned by toYear(created_at), but the load declares toYYYYMM")
                && moved.contains("in place. Nothing was written. Set `partition:` back")
                && moved.contains("Drop `d.t__changes` and `d.t`")
                && !moved.contains(": Nothing"),
            "{moved}"
        );
        let added = conflict(Some(declared), "").expect("partition added to a flat log");
        assert!(added.contains("is partitioned by nothing"), "{added}");
    }

    /// A timestamp column an earlier release declared without a zone loads on with a warning.
    #[test]
    fn a_zone_less_timestamp_column_is_kept_with_a_warning() {
        let pk = ["id".to_string()];
        let want = "Nullable(DateTime64(6, 'UTC'))";
        let conflict = |have: &str| {
            let shape = changelog_shape(true, "t", &pk, None).unwrap();
            changelog_conflict(
                "d.t__changes",
                &restart_log("d.t__changes", "d.t"),
                &shape,
                &pk,
                ("ReplacingMergeTree", "id", ""),
                &[("id", "Int64"), ("at", have)],
                &[("id", "Int64"), ("at", want)],
            )
        };
        assert_eq!(conflict("Nullable(DateTime64(6))"), None);
        assert_eq!(conflict(want), None);
        for refused in [
            "Nullable(DateTime64(3))",
            "Nullable(DateTime64(6, 'Asia/Tokyo'))",
            "DateTime64(6)",
            "Nullable(String)",
        ] {
            assert!(
                conflict(refused).is_some(),
                "{refused} must stay a conflict"
            );
        }
        let warned = zone_less_columns(
            "d.t__changes",
            &[
                ("id", "Int64"),
                ("at", "Nullable(DateTime64(6))"),
                ("tags", "Array(Nullable(DateTime64(3)))"),
            ],
            &[
                ("id", "Int64"),
                ("at", want),
                ("tags", "Array(Nullable(DateTime64(3, 'UTC')))"),
            ],
        );
        assert_eq!(warned.len(), 2, "{warned:?}");
        assert!(
            warned[0].contains("column `at` of `d.t__changes` is Nullable(DateTime64(6))")
                && warned[0].contains(
                    "ALTER TABLE d.t__changes MODIFY COLUMN `at` Nullable(DateTime64(6, 'UTC'))"
                ),
            "{}",
            warned[0]
        );
        assert!(zone_less_columns("d.t__changes", &[("at", want)], &[("at", want)]).is_empty());
    }
}
