//! What the catalog holds of a capture instance, read one table a statement: a statement that waits for one table while it locks another deadlocks with the capture job and with an `ALTER` of the table. Where the server itself reads both, in its CDC functions and in the check of an account without `db_owner`, the read it ends (1205) is run again.

use futures_util::stream::TryStreamExt as _;
use tiberius::Row;

use crate::mssql::MssqlClient;

/// How often a read is run again after the server ended it as a deadlock victim.
const VICTIM_RERUNS: usize = 5;

/// The answer of `read`, run again while the server ends it as a deadlock victim (1205): the server rolled it back and a read changes nothing. `code` is the server's number of an error.
pub(super) async fn read_again<T, E>(
    mut read: impl AsyncFnMut() -> std::result::Result<T, E>,
    code: impl Fn(&E) -> Option<u32>,
) -> std::result::Result<T, E> {
    for _ in 0..seeded!("mssql-cdc-read-ends-as-a-victim", 0, VICTIM_RERUNS) {
        match read().await {
            Err(e) if code(&e) == Some(1205) => {}
            answer => return answer,
        }
    }
    read().await
}

/// The first result set of the batch `sql`.
pub(super) fn first_rows(
    rt: &tokio::runtime::Runtime,
    client: &mut MssqlClient,
    sql: &str,
) -> tiberius::Result<Vec<Row>> {
    Ok(all_rows(rt, client, sql)?
        .into_iter()
        .next()
        .unwrap_or_default())
}

/// Every result set of the batch `sql`.
pub(super) fn all_rows(
    rt: &tokio::runtime::Runtime,
    client: &mut MssqlClient,
    sql: &str,
) -> tiberius::Result<Vec<Vec<Row>>> {
    rt.block_on(read_again(
        async || client.simple_query(sql).await?.into_results().await,
        tiberius::error::Error::code,
    ))
}

/// Hand `each` the rows of the batch `sql` as they arrive, after a `None` that begins the answer, and once more when it begins anew.
pub(super) fn each_row(
    rt: &tokio::runtime::Runtime,
    client: &mut MssqlClient,
    sql: &str,
    mut each: impl FnMut(Option<Row>),
) -> tiberius::Result<()> {
    rt.block_on(read_again(
        async || {
            each(None);
            let mut answer = client.simple_query(sql).await?;
            while let Some(item) = answer.try_next().await? {
                if let tiberius::QueryItem::Row(row) = item {
                    each(Some(row));
                }
            }
            Ok(())
        },
        tiberius::error::Error::code,
    ))
}

/// `text` as a T-SQL string literal that keeps every character.
pub(super) fn literal(text: &str) -> String {
    format!("N'{}'", text.replace('\'', "''"))
}

/// The function of `capture_instance` that returns its changes, quoted.
pub(super) fn all_changes(capture_instance: &str) -> String {
    let name = format!("fn_cdc_get_all_changes_{capture_instance}");
    format!(
        "cdc.{}",
        crate::sql::quote_ident(crate::sql::dialect::SqlEngine::Mssql, &name)
    )
}

/// T-SQL that sets `@source`, `@changes` and `@role` to the table, the change table and the gating role of the instance `instance` (a literal or a parameter); all NULL when there is none.
pub(super) fn instance_objects(instance: &str) -> String {
    format!(
        "DECLARE @source int, @changes int, @role sysname; \
         SELECT @source = source_object_id, @changes = object_id, @role = role_name \
           FROM cdc.change_tables WHERE capture_instance = {instance}; "
    )
}

/// [`instance_objects`], then the table's names as `@schema` and `@table` and the captured columns as the table variable `@captured (name, ordinal, column_id)`.
pub(super) fn captured_names(instance: &str) -> String {
    format!(
        "{} DECLARE @schema sysname = OBJECT_SCHEMA_NAME(@source), @table sysname = OBJECT_NAME(@source); \
         DECLARE @captured TABLE (name sysname, ordinal int, column_id int); \
         INSERT @captured SELECT column_name, column_ordinal, column_id \
           FROM cdc.captured_columns WHERE object_id = @changes; ",
        instance_objects(instance)
    )
}

#[cfg(test)]
mod tests {
    use crate::mssql::instance_catalog;
    use crate::mssql::{capture_lag, cdc, column_grants};

    /// Every read starts at the instance's own row, and no statement of it names two of the tables the capture job writes.
    #[test]
    fn each_catalog_statement_names_one_table() {
        let reads = [
            capture_lag::types_sql("dbo_t"),
            cdc::row_image_sql("dbo_t", None),
            cdc::row_image_sql("dbo_t", Some(2)),
            cdc::lossy_columns_sql("dbo_t"),
            column_grants::captured_sql(),
            crate::mssql::instance_state_sql(),
            crate::mssql::variant_key::layout_sql("dbo_t"),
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

    /// A victim is run again and its answer is the one that counts; any other error, and a server that ends every run, is the error.
    #[test]
    fn a_read_the_server_ended_as_a_deadlock_victim_is_run_again() {
        let run = |script: &[std::result::Result<u8, u32>]| {
            let mut asked = 0;
            let read = async || {
                asked += 1;
                script.get(asked - 1).copied().unwrap_or(Err(1205))
            };
            let answer = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap()
                .block_on(instance_catalog::read_again(read, |code| Some(*code)));
            (answer, asked)
        };
        assert_eq!(run(&[Ok(7)]), (Ok(7), 1));
        assert_eq!(run(&[Err(1205), Err(1205), Ok(7)]), (Ok(7), 3));
        assert_eq!(run(&[Err(229), Ok(7)]), (Err(229), 1));
        assert_eq!(run(&[]), (Err(1205), instance_catalog::VICTIM_RERUNS + 1));
    }

    #[test]
    fn a_quote_in_an_instance_name_is_doubled() {
        assert_eq!(instance_catalog::literal("a'b"), "N'a''b'");
    }
}
