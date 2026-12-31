//! The warehouse partition `rivet init` proposes for a table: a column the load of the named warehouse partitions by.

use crate::config::load::{Granularity, LoadTargetKind, PartitionForm, PartitionSpec};
use crate::init::{ColumnInfo, TableInfo, TableStrategy as _};
use crate::types::RivetType;
use crate::types::target::{ExportTarget, TargetType};

/// Whether the load of a warehouse partitions by `spec` a column that lands there as the given type; the target assembly answers it.
pub(crate) type Partitions = fn(LoadTargetKind, &PartitionSpec, &TargetType) -> bool;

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
    /// Mark each column of `infos` the load does not partition by as it is delivered.
    pub(crate) fn mark(self, infos: &mut [TableInfo], partitions: Partitions) {
        for c in infos.iter_mut().flat_map(|i| &mut i.columns) {
            c.not_partition = !self.admits(c, partitions);
        }
    }

    /// Whether the load partitions by `c` as it is delivered; a column the type probe did not read is taken at its catalog type.
    fn admits(self, c: &ColumnInfo, partitions: Partitions) -> bool {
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
            landed.is_none_or(|t| partitions(self.target, &spec, &t))
        )
    }
}

impl<'a> PartitionPick<'a> {
    /// The partition init proposes for `info`, by the marks of its columns.
    pub(crate) fn of(info: &'a TableInfo) -> Self {
        let column = info.best_partition_column(&|c| !c.not_partition);
        let preferred = info.best_partition_column(&|_| true);
        PartitionPick {
            column: column.map(|c| c.name.as_str()),
            refused: preferred.filter(|c| c.not_partition),
        }
    }

    /// Why the scaffold does not partition by the column init would rather take, and the declaration that allows it.
    pub(crate) fn note(&self, guess: PartitionGuess) -> Option<String> {
        let c = self.refused?;
        let RivetType::Timestamp { timezone, .. } = &c.delivered.as_ref()?.rivet_type else {
            return None;
        };
        let declare = timezone.as_ref().map_or("timestamp", |_| "timestamp_tz");
        let name = crate::init::yaml_scaffold::yaml_text::yaml_quote_if_needed(&c.name);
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
    use crate::config::load::{Granularity, LoadTargetKind};
    use crate::init::partition::{PartitionGuess, PartitionPick};
    use crate::init::{ColumnInfo, TableInfo};
    use crate::types::{RivetType, SourceColumn, TextForm, TimeUnit, TypeMapping};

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

    /// A table of `columns`, marked by the rule of `guess`'s warehouse.
    fn marked(guess: PartitionGuess, columns: Vec<ColumnInfo>) -> TableInfo {
        let mut info = TableInfo {
            schema: "s".into(),
            table: "t".into(),
            row_estimate: 1,
            total_bytes: None,
            columns,
            density: None,
            cdc_capture_instance: None,
            cdc_unmineable: None,
            hidden: false,
        };
        guess.mark(std::slice::from_mut(&mut info), crate::targets::partitions);
        info
    }

    /// Every delivery of a stamp under every warehouse: the column, or none and the declaration the note names.
    #[test]
    fn a_column_is_proposed_only_where_the_warehouse_partitions_by_it() {
        use LoadTargetKind::{Bigquery, Clickhouse, Iceberg, Snowflake};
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
            for target in LoadTargetKind::ALL.into_iter().filter(|t| *t != Iceberg) {
                let guess = guess(target, Granularity::Day);
                let t = marked(guess, vec![stamp("#made", native, unit, zoned, text)]);
                let pick = PartitionPick::of(&t);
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
        let t = marked(bigquery, vec![created, day]);
        let pick = PartitionPick::of(&t);
        assert_eq!(pick.column, Some("booked_at"));
        assert!(
            pick.note(bigquery)
                .is_some_and(|n| n.contains("no partition by created_at"))
        );
        let t = marked(bigquery, vec![unread]);
        let pick = PartitionPick::of(&t);
        assert_eq!(pick.column, Some("created_at"));
        assert_eq!(pick.note(bigquery), None);
    }
}
