//! What the catalog holds of a capture instance, read one table a statement: a statement that waits for one table while it locks another deadlocks with the capture job and with an `ALTER` of the table. An account without `db_owner` is still checked against the table for each `sys.columns` row, so there the server may, rarely, end a read (1205); the run then stops and the next one goes on.

/// `text` as a T-SQL string literal.
pub(super) fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// T-SQL that sets `@source`, `@changes` and `@role` to the table, the change table and the gating role of the instance `instance` (a literal or a parameter); all NULL when there is none.
pub(super) fn instance_objects(instance: &str) -> String {
    format!(
        "DECLARE @source int, @changes int, @role sysname; \
         SELECT @source = source_object_id, @changes = object_id, @role = role_name \
           FROM cdc.change_tables WHERE capture_instance = {instance}; "
    )
}

/// [`instance_objects`], then the table's names as `@schema` and `@table` and the captured columns as the table variable `@captured (name, ordinal)`.
pub(super) fn captured_names(instance: &str) -> String {
    format!(
        "{} DECLARE @schema sysname = OBJECT_SCHEMA_NAME(@source), @table sysname = OBJECT_NAME(@source); \
         DECLARE @captured TABLE (name sysname, ordinal int); \
         INSERT @captured SELECT column_name, column_ordinal \
           FROM cdc.captured_columns WHERE object_id = @changes; ",
        instance_objects(instance)
    )
}

#[cfg(test)]
mod tests {
    use super::super::{capture_lag, cdc, column_grants};

    /// Every read starts at the instance's own row, and no statement of it names two of the tables the capture job writes.
    #[test]
    fn each_catalog_statement_names_one_table() {
        let reads = [
            capture_lag::types_sql("dbo_t"),
            cdc::row_image_sql("dbo_t", None),
            cdc::row_image_sql("dbo_t", Some(2)),
            cdc::lossy_columns_sql("dbo_t"),
            column_grants::captured_sql(),
            super::super::instance_state_sql(),
        ];
        for sql in &reads {
            assert!(sql.contains("FROM cdc.change_tables"), "{sql}");
        }
        for statement in reads.iter().flat_map(|sql| sql.split(';')) {
            let named = ["cdc.change_tables", "cdc.captured_columns", "sys.columns"]
                .iter()
                .filter(|table| statement.contains(**table))
                .count();
            assert!(named <= 1, "{statement}");
        }
    }

    #[test]
    fn a_quote_in_an_instance_name_is_doubled() {
        assert_eq!(super::literal("a'b"), "'a''b'");
    }
}
