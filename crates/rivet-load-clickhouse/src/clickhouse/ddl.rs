//! The statements that create, extend and swap the tables a load writes.

use crate::clickhouse::server::Repeat;
use crate::clickhouse::types::{column_type, default_clause};
use crate::clickhouse::warehouse::ClickHouse;
use crate::load::ObjectKind;
use crate::load::target::Warehouse;
use crate::types::target::TargetColumnSpec;

/// The statements that put a filled `swap` table in `target`'s place, each with whether it may be resent and the fault point after it.
pub(super) fn swap_in(
    existing: ObjectKind,
    swap: &str,
    target: &str,
) -> Vec<(String, Repeat, Option<&'static str>)> {
    match existing {
        ObjectKind::Absent => vec![(
            format!("RENAME TABLE {swap} TO {target}"),
            Repeat::Undelivered,
            None,
        )],
        ObjectKind::Table | ObjectKind::View | ObjectKind::Other => vec![
            (
                format!("EXCHANGE TABLES {swap} AND {target}"),
                Repeat::Undelivered,
                Some("clickhouse_full_after_exchange"),
            ),
            (format!("DROP TABLE IF EXISTS {swap}"), Repeat::Safe, None),
        ],
    }
}

/// The first of `cols` that is not a plain SQL identifier.
pub(super) fn unsafe_column(cols: &[String]) -> Option<&String> {
    cols.iter().find(|c| !crate::load::is_safe_load_ident(c))
}

/// `engine` as a load creates it: the replicated form in a `Replicated` database.
pub(super) fn table_engine(engine: &str, replicated: bool) -> String {
    let prefix = match seeded!("clickhouse-rows-on-one-replica", false, replicated) {
        true => "Replicated",
        false => "",
    };
    format!("{prefix}{engine}")
}

/// `CREATE … <fqtn> (<ddl>) ENGINE = <engine> [PARTITION BY …] ORDER BY <key>`, allowing a Nullable key.
pub(super) fn create_table_sql(
    verb: &str,
    fqtn: &str,
    ddl: &str,
    engine: &str,
    partition: Option<&str>,
    key: &str,
) -> String {
    let partition = partition.map_or(String::new(), |p| format!(" PARTITION BY {p}"));
    format!(
        "{verb} {fqtn} (\n{ddl}\n) ENGINE = {engine}{partition} ORDER BY {key} SETTINGS \
         allow_nullable_key = 1"
    )
}

/// One `` `name` Type `` line per spec; `not_null` columns are declared without `Nullable`.
pub(super) fn columns_ddl(specs: &[TargetColumnSpec], not_null: &[String]) -> String {
    specs
        .iter()
        .map(|s| {
            format!(
                "  `{}` {}{}",
                s.column_name,
                column_type(s, not_null.contains(&s.column_name)),
                default_clause(s)
            )
        })
        .collect::<Vec<_>>()
        .join(",\n")
}

/// `ALTER TABLE … ADD COLUMN IF NOT EXISTS …` for every spec, or `None` when there are none.
pub(super) fn alter_add_columns_sql(
    fqtn: &str,
    specs: &[TargetColumnSpec],
    not_null: &[String],
) -> Option<String> {
    if specs.is_empty() {
        return None;
    }
    let adds = specs
        .iter()
        .map(|s| {
            format!(
                "ADD COLUMN IF NOT EXISTS `{}` {}{}",
                s.column_name,
                column_type(s, not_null.contains(&s.column_name)),
                default_clause(s)
            )
        })
        .collect::<Vec<_>>()
        .join(",\n  ");
    Some(format!("ALTER TABLE {fqtn}\n  {adds}"))
}

/// `(`a`, `b`)`, or `tuple()` for no columns.
pub(super) fn order_by(cols: &[String]) -> String {
    if cols.is_empty() {
        return "tuple()".to_string();
    }
    let quoted: Vec<String> = cols.iter().map(|c| ClickHouse.quote_ident(c)).collect();
    format!("({})", quoted.join(", "))
}

/// The kind of object a `system.tables.engine` value names; empty = absent.
pub(super) fn object_kind_of(engine: &str) -> ObjectKind {
    match engine.trim() {
        "" => ObjectKind::Absent,
        "View" => ObjectKind::View,
        e if e.ends_with("MergeTree") => ObjectKind::Table,
        _ => ObjectKind::Other,
    }
}

/// What `answer` says of an object: a line per column, each with the engine before it.
pub(super) fn look_of(answer: &str) -> crate::load::looks::Look {
    let rows = answer.lines().filter_map(|l| l.split_once('\t'));
    let (engines, names): (Vec<&str>, Vec<&str>) = rows.unzip();
    let kind = object_kind_of(engines.first().copied().unwrap_or_default());
    let columns = match kind {
        ObjectKind::Table => names.into_iter().map(String::from).collect(),
        ObjectKind::Absent | ObjectKind::View | ObjectKind::Other => Vec::new(),
    };
    crate::load::looks::Look { kind, columns }
}

#[cfg(test)]
mod tests {
    use crate::clickhouse::ddl::{
        alter_add_columns_sql, columns_ddl, create_table_sql, look_of, object_kind_of, order_by,
        swap_in, unsafe_column,
    };
    use crate::clickhouse::server::Repeat;
    use crate::clickhouse::test_support::{list, spec, utc_micros};
    use crate::load::ObjectKind;
    use crate::types::RivetType;

    #[test]
    fn key_columns_are_not_null_and_the_rest_nullable() {
        let ddl = columns_ddl(
            &[
                spec("id", RivetType::Int64),
                spec("tags", list(RivetType::String)),
                spec("at", utc_micros()),
            ],
            &["id".to_string()],
        );
        assert_eq!(
            ddl,
            "  `id` Int64,\n  `tags` Array(Nullable(String)),\n  `at` Nullable(DateTime64(6, 'UTC'))"
        );
    }

    /// ClickHouse refuses a JSON column fed from Parquet, and `Array(Nullable(JSON))` cannot even be created (measured on 24.8); a UUID lands native.
    #[test]
    fn json_lands_as_its_parquet_type_and_uuid_native_also_inside_an_array() {
        let ddl = columns_ddl(
            &[
                spec("u", RivetType::Uuid),
                spec("j", RivetType::Json),
                spec("us", list(RivetType::Uuid)),
                spec("js", list(RivetType::Json)),
            ],
            &[],
        );
        assert_eq!(
            ddl,
            "  `u` Nullable(UUID),\n  `j` Nullable(String),\n  \
             `us` Array(Nullable(UUID)),\n  `js` Array(Nullable(String))"
        );
    }

    #[test]
    fn a_cluster_column_that_is_not_an_identifier_is_named() {
        let cols = ["id".to_string(), "a;b".to_string()];
        assert_eq!(unsafe_column(&cols), Some(&cols[1]));
        assert_eq!(unsafe_column(&cols[..1]), None);
    }

    #[test]
    fn new_columns_are_added_only_when_there_are_some() {
        assert_eq!(alter_add_columns_sql("`d`.`t`", &[], &[]), None);
        let sql = alter_add_columns_sql(
            "`d`.`t`",
            &[spec("id", RivetType::Int64), spec("v", RivetType::String)],
            &["id".into()],
        )
        .expect("one ALTER");
        assert!(
            sql.contains("ADD COLUMN IF NOT EXISTS `id` Int64,"),
            "{sql}"
        );
        assert!(
            sql.contains("ADD COLUMN IF NOT EXISTS `v` Nullable(String)"),
            "{sql}"
        );
    }

    #[test]
    fn order_by_quotes_each_column_or_is_tuple() {
        assert_eq!(order_by(&[]), "tuple()");
        assert_eq!(
            order_by(&["id".to_string(), "order".to_string()]),
            "(`id`, `order`)"
        );
    }

    /// A table is told with its columns, in their order, and everything else with none.
    #[test]
    fn one_answer_tells_the_object_and_its_columns() {
        let told = |answer: &str| {
            let look = look_of(answer);
            (look.kind, look.columns.join(","))
        };
        let table = told("ReplacingMergeTree\t__op\nReplacingMergeTree\tid");
        assert_eq!(table, (ObjectKind::Table, "__op,id".into()));
        assert_eq!(told("View\tid\nView\tv"), (ObjectKind::View, String::new()));
        assert_eq!(told("Log\tid"), (ObjectKind::Other, String::new()));
        assert_eq!(told(""), (ObjectKind::Absent, String::new()));
    }

    #[test]
    fn system_engine_maps_to_object_kind() {
        assert_eq!(object_kind_of(""), ObjectKind::Absent);
        assert_eq!(object_kind_of("View\n"), ObjectKind::View);
        assert_eq!(object_kind_of("ReplacingMergeTree"), ObjectKind::Table);
        assert_eq!(object_kind_of("MergeTree"), ObjectKind::Table);
        assert_eq!(object_kind_of("Dictionary"), ObjectKind::Other);
    }

    #[test]
    fn a_first_full_load_renames_and_a_later_one_exchanges_then_drops() {
        assert_eq!(
            swap_in(ObjectKind::Absent, "s", "t"),
            [("RENAME TABLE s TO t".to_string(), Repeat::Undelivered, None)]
        );
        assert_eq!(
            swap_in(ObjectKind::Table, "s", "t"),
            [
                (
                    "EXCHANGE TABLES s AND t".to_string(),
                    Repeat::Undelivered,
                    Some("clickhouse_full_after_exchange")
                ),
                ("DROP TABLE IF EXISTS s".to_string(), Repeat::Safe, None)
            ]
        );
    }

    #[test]
    fn a_created_table_is_spelled_with_its_engine_key_and_partition() {
        assert_eq!(
            create_table_sql(
                "CREATE TABLE IF NOT EXISTS",
                "`d`.`t`",
                "  `id` Int64",
                "ReplacingMergeTree(__ver)",
                None,
                "(`id`)"
            ),
            "CREATE TABLE IF NOT EXISTS `d`.`t` (\n  `id` Int64\n) ENGINE = ReplacingMergeTree(__ver) \
             ORDER BY (`id`) SETTINGS allow_nullable_key = 1"
        );
        assert_eq!(
            create_table_sql(
                "CREATE TABLE",
                "`d`.`t`",
                "  `id` Int64",
                "MergeTree",
                Some("toYYYYMM(`ts`)"),
                "tuple()"
            ),
            "CREATE TABLE `d`.`t` (\n  `id` Int64\n) ENGINE = MergeTree PARTITION BY toYYYYMM(`ts`) \
             ORDER BY tuple() SETTINGS allow_nullable_key = 1"
        );
    }
}
