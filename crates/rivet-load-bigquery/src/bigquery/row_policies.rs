//! The row access policies a whole-table load carries over to the table it puts in place of the old one.

use crate::bigquery::*;
use crate::bq_rest::{RowPolicies, RowPolicy};

/// The policy that hides the staged copy from everyone but the loading credential until the real policies stand on it.
const HOLD: &str = "rivet_hold_while_loading";

/// The `CREATE ROW ACCESS POLICY` statement of `policy` on `fqtn`; a deleted principal can be granted nothing and is left out.
fn create_policy_sql(fqtn: &str, policy: &RowPolicy) -> String {
    let members: Vec<String> = policy
        .members
        .iter()
        .filter(|m| !m.starts_with("deleted:"))
        .map(|m| sql_string(m))
        .collect();
    let grant = match members.as_slice() {
        [] => String::new(),
        some => format!("\nGRANT TO ({})", some.join(", ")),
    };
    format!(
        "CREATE ROW ACCESS POLICY `{}` ON `{fqtn}`{grant}\nFILTER USING ({});",
        policy.id, policy.filter
    )
}

/// Whether a table has a row access policy, so its staged copy is hidden while it fills.
pub(super) fn any_policy(policies: &[RowPolicy]) -> bool {
    !policies.is_empty()
}

/// The statement that hides every row of the staged copy `fqtn` from everyone but the loading credential, which BigQuery lets rename a column only while it sees every row.
pub(super) fn build_hold_sql(fqtn: &str) -> String {
    format!(
        "EXECUTE IMMEDIATE FORMAT(\"CREATE ROW ACCESS POLICY `{HOLD}` ON `{fqtn}` \
         GRANT TO (%T) FILTER USING (TRUE)\", CONCAT(CASE \
         WHEN STARTS_WITH(SESSION_USER(), 'principal://') THEN '' \
         WHEN ENDS_WITH(SESSION_USER(), '.gserviceaccount.com') THEN 'serviceAccount:' \
         ELSE 'user:' END, SESSION_USER()));"
    )
}

/// The script that puts `policies` on the staged copy `fqtn`, in place of the hold when it is `held`; `None` when there is nothing to do.
pub(super) fn build_policies_sql(fqtn: &str, policies: &[RowPolicy], held: bool) -> Option<String> {
    let release = match (held, policies) {
        (false, _) => None,
        (true, []) => Some(format!("DROP ALL ROW ACCESS POLICIES ON `{fqtn}`;")),
        (true, [_, ..]) => Some(format!("DROP ROW ACCESS POLICY `{HOLD}` ON `{fqtn}`;")),
    };
    let script: Vec<String> = policies
        .iter()
        .map(|p| create_policy_sql(fqtn, p))
        .chain(release)
        .collect();
    (!script.is_empty()).then(|| script.join("\n"))
}

/// A free query over `fqtn` whose dry run says whether row access policies apply; a table that requires a partition filter gets one.
pub(super) fn build_policy_probe_sql(fqtn: &str, shape: &TableShape) -> String {
    let column = shape
        .partition
        .as_ref()
        .filter(|_| shape.require_partition_filter)
        .map(|key| key.column().unwrap_or("_PARTITIONTIME"));
    let filter = column
        .map(|c| format!(" WHERE `{c}` IS NULL"))
        .unwrap_or_default();
    format!("SELECT 1 FROM `{fqtn}`{filter} LIMIT 1")
}

impl BigQueryLoader {
    /// The row access policies on `table`; refused when it has some this credential may not read, since a load would drop them.
    pub(super) fn row_policies(
        &self,
        table: &str,
        existing: Option<&TableShape>,
    ) -> Result<Vec<RowPolicy>> {
        let Some(shape) = existing else {
            return Ok(Vec::new());
        };
        let api = self.api()?;
        let target = self.fqtn(table);
        let denied = match api.row_policies().read(&self.dataset, table)? {
            RowPolicies::Read(policies) => {
                return Ok(seeded!("load-drops-the-row-policies", Vec::new(), policies));
            }
            RowPolicies::Denied(detail) => detail,
        };
        let probe = build_policy_probe_sql(&target, shape);
        if api
            .row_policies()
            .govern(&probe, &self.labels("load", table))?
        {
            crate::rivet_bail!(
                crate::error::codes::LOAD_WAREHOUSE_ACCESS_DENIED,
                "`{target}` has row access policies this credential may not read ({denied}), and a \
                 load would drop them; no row was written and the table is unchanged. Grant it \
                 `roles/bigquery.dataOwner` on the dataset, or a role with \
                 bigquery.rowAccessPolicies.list, getIamPolicy, create, setIamPolicy and delete"
            );
        }
        Ok(Vec::new())
    }

    /// Put `policies` on the counted copy `staging` (in place of the hold when it is `held`) and clone it over `target`; on a failure the copy is dropped and the table keeps its rows and policies.
    pub(super) fn replace_by_clone(
        &self,
        table: &str,
        staging: &str,
        (policies, held): (&[RowPolicy], bool),
        expiration_ms: Option<i64>,
    ) -> Result<()> {
        let target = self.fqtn(table);
        let clone = build_clone_sql(&target, staging, expiration_ms);
        let replaced = build_policies_sql(staging, policies, held)
            .iter()
            .chain([&clone])
            .try_for_each(|sql| self.run_sql(sql, "load", table));
        let dropped = self.run_sql(&build_drop_sql(staging), "load", table);
        replaced.with_context(|| not_replaced(&target, policies))?;
        dropped
    }
}

/// What a load says when the counted copy could not be put in place of `target`.
fn not_replaced(target: &str, policies: &[RowPolicy]) -> String {
    match policies {
        [] => format!("`{target}` was not replaced"),
        [_, ..] => format!(
            "`{target}` was not replaced and keeps its rows and row access policies; the \
             credential must see every row through them (one that grants it `FILTER USING \
             (TRUE)`), and every column they filter on must still be exported"
        ),
    }
}
