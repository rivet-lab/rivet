//! The warehouse partition `rivet init` proposes for a table: a column the load of the named warehouse partitions by.

use crate::config::load::{Granularity, LoadTargetKind, PartitionForm, PartitionSpec};
use crate::init::{ColumnInfo, TableInfo, TableStrategy as _};
use crate::types::RivetType;
use crate::types::target::ExportTarget;

/// The warehouse a scaffold names, the granularity init guesses for it and the reason.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PartitionGuess {
    pub target: LoadTargetKind,
    pub granularity: Granularity,
    pub why: &'static str,
}

/// The partition of one table: the column to partition by, and the column init would rather take that the load refuses.
#[derive(Debug)]
pub(crate) struct PartitionPick<'a> {
    pub column: Option<&'a str>,
    refused: Option<&'a ColumnInfo>,
}

impl PartitionGuess {
    /// The partition init proposes for `info`.
    pub(crate) fn pick(self, info: &TableInfo) -> PartitionPick<'_> {
        let column = info.best_partition_column(&|c| self.admits(c));
        let preferred = info.best_partition_column(&|_| true);
        PartitionPick {
            column: column.map(|c| c.name.as_str()),
            refused: preferred.filter(|c| !self.admits(c)),
        }
    }

    /// Whether the load partitions by `c` as it is delivered; a column the type probe did not read is taken at its catalog type.
    fn admits(self, c: &ColumnInfo) -> bool {
        let landed = c
            .delivered
            .as_ref()
            .zip(ExportTarget::parse(self.target.label()))
            .map(|(m, target)| m.deliver_to(target).spec.target_type);
        let spec = PartitionSpec {
            form: PartitionForm::Column {
                column: c.name.clone(),
                granularity: self.granularity,
            },
            expiration_days: None,
            require_filter: false,
        };
        seeded!(
            "init-partition-by-type-name",
            true,
            landed.is_none_or(|t| {
                crate::targets::warehouse_named(self.target)
                    .partition_expr("init", &spec, &|_| Ok(t.clone()))
                    .is_ok()
            })
        )
    }
}

impl PartitionPick<'_> {
    /// Why the scaffold does not partition by the column init would rather take, and the declaration that allows it.
    pub(crate) fn note(&self, guess: PartitionGuess) -> Option<String> {
        let c = self.refused?;
        let RivetType::Timestamp { timezone, .. } = &c.delivered.as_ref()?.rivet_type else {
            return None;
        };
        let declare = timezone.as_ref().map_or("timestamp", |_| "timestamp_tz");
        let name = crate::init::yaml_scaffold::yaml_quote_if_needed(&c.name);
        Some(format!(
            "no partition by {name}: it holds digits below a microsecond, and a {} load does not partition \
             by such a column; to partition by it, declare {name}: {declare} under the export's columns: (those \
             digits are dropped)",
            guess.target.label(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::{PartitionGuess, RivetType};
    use crate::config::load::{Granularity, LoadTargetKind};
    use crate::init::{ColumnInfo, TableInfo};
    use crate::types::{SourceColumn, TextForm, TimeUnit, TypeMapping};

    const NONE: &str = "";

    /// A guess of `granularity` for `target`.
    fn guess(target: LoadTargetKind, granularity: Granularity) -> PartitionGuess {
        PartitionGuess {
            target,
            granularity,
            why: "",
        }
    }

    /// The stamp column `name` whose catalog type is `native`, delivered at `unit`, as text when `text`.
    fn stamp(name: &str, native: &str, unit: TimeUnit, zoned: bool, text: bool) -> ColumnInfo {
        let read = RivetType::Timestamp {
            unit,
            timezone: zoned.then(|| "UTC".to_string()),
        };
        let native_read = TypeMapping::from_source(&SourceColumn::simple(name, native, true), read);
        ColumnInfo {
            name: name.into(),
            data_type: native.into(),
            delivered: Some(if text {
                native_read.with_text(TextForm::IsoTimestampNanos)
            } else {
                native_read
            }),
            ..Default::default()
        }
    }

    /// A table of `columns`.
    fn table(columns: Vec<ColumnInfo>) -> TableInfo {
        TableInfo {
            schema: "s".into(),
            table: "t".into(),
            row_estimate: 1,
            total_bytes: None,
            columns,
            density: None,
            cdc_capture_instance: None,
            cdc_unmineable: None,
            hidden: false,
        }
    }

    /// Every delivery of a stamp under every warehouse: the column, or none and the declaration the note names.
    #[test]
    fn a_column_is_proposed_only_where_the_warehouse_partitions_by_it() {
        use LoadTargetKind::{Bigquery, Clickhouse, Snowflake};
        use TimeUnit::{Microsecond, Nanosecond};
        for (native, unit, zoned, text, taken_by, declare) in [
            (
                "datetime2",
                Microsecond,
                false,
                false,
                vec![Bigquery, Clickhouse, Snowflake],
                NONE,
            ),
            (
                "datetime2",
                Nanosecond,
                false,
                false,
                vec![Clickhouse, Snowflake],
                "timestamp",
            ),
            (
                "datetimeoffset",
                Nanosecond,
                true,
                false,
                vec![Clickhouse, Snowflake],
                "timestamp_tz",
            ),
            ("timestamp(9)", Nanosecond, false, true, vec![], "timestamp"),
            (
                "timestamp(9) with time zone",
                Nanosecond,
                true,
                true,
                vec![],
                "timestamp_tz",
            ),
        ] {
            let t = table(vec![stamp("#made", native, unit, zoned, text)]);
            for target in LoadTargetKind::ALL {
                let guess = guess(target, Granularity::Day);
                let pick = guess.pick(&t);
                let taken = taken_by.contains(&target);
                assert_eq!(pick.column, taken.then_some("#made"), "{native} {target:?}");
                let note = pick.note(guess);
                assert_eq!(note.is_none(), taken, "{native} {target:?}: {note:?}");
                if let Some(note) = note {
                    let want = format!("declare \"#made\": {declare} under");
                    assert!(
                        note.contains(&want) && note.contains(target.label()),
                        "{native} {target:?}: {note}"
                    );
                }
            }
        }
    }

    /// A refused creation stamp leaves the partition to the next column the load takes, and the note still names it.
    #[test]
    fn the_next_column_is_proposed_and_an_unread_one_goes_by_its_catalog_type() {
        let created = stamp(
            "created_at",
            "datetime2",
            TimeUnit::Nanosecond,
            false,
            false,
        );
        let day = stamp("booked_at", "datetime", TimeUnit::Microsecond, false, false);
        let unread = ColumnInfo {
            delivered: None,
            ..created.clone()
        };
        let bigquery = guess(LoadTargetKind::Bigquery, Granularity::Day);
        let t = table(vec![created, day]);
        let pick = bigquery.pick(&t);
        assert_eq!(pick.column, Some("booked_at"));
        assert!(
            pick.note(bigquery)
                .is_some_and(|n| n.contains("no partition by created_at"))
        );
        let t = table(vec![unread]);
        let pick = bigquery.pick(&t);
        assert_eq!(pick.column, Some("created_at"));
        assert_eq!(pick.note(bigquery), None);
    }
}
