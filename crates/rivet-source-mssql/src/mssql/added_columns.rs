//! What the rows older than an added column hold: the value the server keeps for them in its own catalog.

use crate::error::Result;
use crate::mssql::cdc::cell_to_rivet;
use crate::mssql::errors::{MSSQL, Ms as _};
use crate::mssql::{MssqlClient, MssqlSource, object_id};
use crate::source::catalog::Filled;
use crate::source::cdc::value::RivetValue;
use crate::sql::TableName;

/// The server's refusal of an object the login may not `SELECT`.
const DENIED: u32 = 229;

/// The columns among `added` of `table` that older rows may hold a value of, each with the one value the server keeps for them; no value where it keeps none or the login may not ask.
pub(super) fn held_by_older_rows(
    src: &mut MssqlSource,
    table: TableName<'_>,
    added: &[String],
) -> Result<Vec<Filled>> {
    let facts = candidates_sql(table);
    let (rt, client) = src.session()?;
    rt.block_on(async {
        let answer = client.query(facts.as_str(), &[]).await.ms()?;
        let rows = answer.into_first_result().await.ms()?;
        let mut filled = Vec::new();
        for row in &rows {
            let told = (
                row.try_get::<&str, _>(0).ms()?,
                row.try_get::<&str, _>(1).ms()?,
                row.try_get::<i32, _>(2).ms()?,
            );
            let (Some(column), Some(declared), Some(may_hold)) = told else {
                continue;
            };
            if !added.iter().any(|a| a == column) {
                continue;
            }
            let value = kept_value(client, &kept_sql(table, column, declared)).await?;
            if value.is_some() || may_hold != 0 {
                filled.push(Filled {
                    column: column.to_string(),
                    value,
                });
            }
        }
        Ok(filled)
    })
}

/// The value in the one row of [`kept_sql`].
async fn kept_value(client: &mut MssqlClient, sql: &str) -> Result<Option<RivetValue>> {
    let answer = match client.query(sql, &[]).await {
        Ok(answer) => answer.into_row().await,
        Err(e) => Err(e),
    };
    let row = match answer {
        Ok(Some(row)) => row,
        Ok(None) => return Ok(None),
        Err(e) if e.code() == Some(DENIED) => return Ok(None),
        Err(e) => {
            return Err(crate::error::coded_driver(
                crate::error::codes::SOURCE_QUERY_FAILED,
                &MSSQL,
                "mssql: reading the value older rows hold of an added column",
                e,
            ));
        }
    };
    let Some((_, data)) = row.cells().next() else {
        return Ok(None);
    };
    cell_to_rivet(&row, 0, data).map(Some)
}

/// SQL for each column of `table`: its name, its type as a cast spells it, and whether it has a default, is NOT NULL, or is given by the server.
fn candidates_sql(table: TableName<'_>) -> String {
    format!(
        "SELECT c.name, t.name + CASE \
                WHEN t.name IN ('varchar', 'char', 'varbinary', 'binary') \
                THEN '(' + IIF(c.max_length = -1, 'max', CONVERT(varchar(11), c.max_length)) + ')' \
                WHEN t.name IN ('nvarchar', 'nchar') \
                THEN '(' + IIF(c.max_length = -1, 'max', CONVERT(varchar(11), c.max_length / 2)) + ')' \
                WHEN t.name IN ('decimal', 'numeric') \
                THEN '(' + CONVERT(varchar(11), c.precision) + ',' + CONVERT(varchar(11), c.scale) + ')' \
                WHEN t.name IN ('time', 'datetime2', 'datetimeoffset') \
                THEN '(' + CONVERT(varchar(11), c.scale) + ')' ELSE '' END, \
                IIF(c.default_object_id <> 0 OR c.is_nullable = 0 OR c.is_identity = 1 OR c.is_computed = 1, 1, 0) \
           FROM sys.columns c \
           JOIN sys.types t ON t.user_type_id = c.system_type_id \
          WHERE c.object_id = {} AND c.is_hidden = 0",
        object_id(table)
    )
}

/// SQL for the value every partition of `table` keeps for the rows older than `column`, as its type `declared`; no row where they keep none or not the same.
fn kept_sql(table: TableName<'_>, column: &str, declared: &str) -> String {
    format!(
        "SELECT TOP 1 CAST(p.default_value AS {declared}) \
           FROM (SELECT i.default_value, i.has_default, \
                        MIN(CONVERT(int, i.has_default)) OVER () AS held, \
                        DENSE_RANK() OVER (ORDER BY i.default_value) \
                      + DENSE_RANK() OVER (ORDER BY i.default_value DESC) AS ranks \
                   FROM sys.partitions s \
                   JOIN sys.system_internals_partition_columns i ON i.partition_id = s.partition_id \
                   JOIN sys.columns c ON c.object_id = s.object_id AND c.column_id = i.partition_column_id \
                  WHERE s.object_id = {} AND s.index_id IN (0, 1) AND c.name = N'{}') p \
          WHERE p.held = 1 AND p.ranks = 2",
        object_id(table),
        column.replace('\'', "''")
    )
}

#[cfg(test)]
mod tests {
    use crate::mssql::added_columns::{candidates_sql, kept_sql};
    use crate::sql::TableName;

    /// Both questions name the table as the login's own `SELECT` finds it, and a quote in a name stays in its literal.
    #[test]
    fn the_questions_quote_the_names_they_are_given() {
        let table = TableName::written("dbo.o'k");
        let asked = candidates_sql(table);
        assert!(asked.contains("OBJECT_ID(N'dbo.o''k')"), "{asked}");
        let kept = kept_sql(table, "it's", "decimal(10,2)");
        assert!(kept.contains("c.name = N'it''s'"), "{kept}");
        assert!(kept.contains("AS decimal(10,2))"), "{kept}");
        assert!(kept.contains("OBJECT_ID(N'dbo.o''k')"), "{kept}");
    }
}
