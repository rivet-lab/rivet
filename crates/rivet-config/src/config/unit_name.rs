//! The names the units of one export run under, and the export each is of.

use crate::config::PartitionGranularity;

/// Infix of the export name of the CDC `initial: snapshot` leg: `{parent}__snapshot_{table}`.
pub const SNAPSHOT_LEG_INFIX: &str = "__snapshot_";

/// The child-name suffix of the NULL bucket (`<parent>__null`).
pub const NULL_BUCKET_LABEL: &str = "null";

/// Fold a CDC snapshot-leg export name back to its parent export, for manifests written before `export_family` existed.
pub fn snapshot_family(name: &str) -> &str {
    match name.split_once(SNAPSHOT_LEG_INFIX) {
        Some((parent, _)) if !parent.is_empty() => parent,
        _ => name,
    }
}

/// The export a synthesized `<giant>#<i>` split unit belongs to.
pub fn split_giant(name: &str) -> Option<&str> {
    let (giant, index) = name.rsplit_once('#')?;
    (!index.is_empty() && index.bytes().all(|b| b.is_ascii_digit())).then_some(giant)
}

/// The export name `{export}` stands for in the destination of the unit `name`.
pub(crate) fn family_of(name: &str) -> &str {
    split_giant(name).unwrap_or_else(|| snapshot_family(name))
}

/// The bucket label in `name` when it is one `partition_by` gave a child of `parent`.
pub fn partition_label<'a>(parent: &str, name: &'a str) -> Option<&'a str> {
    name.strip_prefix(parent)?
        .strip_prefix("__")
        .filter(|label| is_child_label(label))
}

/// Whether `value` is a bucket label of `granularity`.
fn is_label_at(value: &str, granularity: PartitionGranularity) -> bool {
    let (tail, format) = match granularity {
        PartitionGranularity::Day => ("", "%Y-%m-%d"),
        PartitionGranularity::Month => ("-01", "%Y-%m"),
        PartitionGranularity::Year => ("-01-01", "%Y"),
    };
    chrono::NaiveDate::parse_from_str(&format!("{value}{tail}"), "%Y-%m-%d")
        .is_ok_and(|day| day.format(format).to_string() == value)
}

/// Whether `value` is a name suffix `partition_by` gave a child at any granularity.
pub fn is_child_label(value: &str) -> bool {
    value == NULL_BUCKET_LABEL
        || [
            PartitionGranularity::Day,
            PartitionGranularity::Month,
            PartitionGranularity::Year,
        ]
        .into_iter()
        .filter(|_g| {
            seeded!(
                "state-reset-takes-only-the-current-granularity",
                matches!(_g, PartitionGranularity::Day),
                true
            )
        })
        .any(|g| is_label_at(value, g))
}
#[cfg(test)]
mod tests {
    use crate::config::PartitionGranularity;
    use crate::config::unit_name::{family_of, is_label_at, partition_label};

    #[test]
    fn each_granularity_accepts_only_its_own_label_width() {
        use PartitionGranularity::{Day, Month, Year};
        assert!(is_label_at("2026-01-01", Day) && !is_label_at("2026-01", Day));
        assert!(is_label_at("2026-01", Month) && !is_label_at("2026-01-01", Month));
        assert!(is_label_at("2026", Year) && !is_label_at("2026-01", Year));
    }

    #[test]
    fn a_unit_is_of_the_export_its_name_was_made_from() {
        for (unit, export) in [
            ("orders#3", "orders"),
            ("cdc__snapshot_orders", "cdc"),
            ("__snapshot_orders", "__snapshot_orders"),
            ("orders#x", "orders#x"),
            ("orders__2026-01", "orders__2026-01"),
        ] {
            assert_eq!(family_of(unit), export);
        }
        assert_eq!(
            partition_label("orders", "orders__2026-01"),
            Some("2026-01")
        );
        assert_eq!(partition_label("orders", "orders__null"), Some("null"));
        for other in ["orders", "orders__archive", "orders_2026", "items__2026"] {
            assert_eq!(partition_label("orders", other), None, "{other}");
        }
    }
}
