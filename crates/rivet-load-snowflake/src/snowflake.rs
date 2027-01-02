//! Snowflake loader.

use crate::config::capability::EngineCapabilities as _;
use crate::host_env::EnvVar;
use crate::load::TargetLoader;
use crate::load::target::{TypeClash, Warehouse as _};
use crate::snowflake_rest::SnowflakeApi;
use crate::types::target::{SfType, TargetColumnSpec, TargetType};
use anyhow::Result;

/// Loads Rivet Parquet from GCS into Snowflake.
#[derive(Debug, Default, Clone)]
pub struct SnowflakeLoader {
    /// The account identifier: `myorg-myaccount`, or a locator such as `xy12345.us-east-1`.
    pub account: String,
    /// The user the load authenticates as, with the key pair registered on it.
    pub user: String,
    /// The role the statements run under; `None` uses the user's default.
    pub role: Option<String>,
    pub warehouse: String,
    pub database: String,
    pub schema: String,
    /// A pre-created GCS `STORAGE INTEGRATION` (grants Snowflake read on the bucket).
    pub storage_integration: String,
    /// `gcs://bucket/prefix/` — the external stage's URL (Snowflake wants the `gcs://` scheme, not `gs://`).
    pub gcs_url: String,
    /// Clustering key — column(s)/expression(s) for `CLUSTER BY`, enabling background auto-clustering.
    pub cluster_by: Vec<String>,
    /// The `load.partition` mapped to a leading clustering expression (`DATE_TRUNC('DAY', c)`), ahead of `cluster_by`.
    pub partition_expr: Option<String>,
    /// The unencrypted PKCS#8 private key file, read once when the first statement runs.
    pub private_key_path: String,
    /// Load-run correlation id, emitted in the `QUERY_TAG` JSON as `rivet_run` so every statement of one `rivet load` invocation shares a run key.
    pub run_id: Option<String>,
    /// The CDC layout: under `BaseAndBuffer`, `<table>__changes` is a per-cycle buffer `rivet compact` drops, created transient with no time travel.
    pub layout: crate::load::plan::CdcLayout,
    /// The SQL API client, built when the first statement runs.
    api: std::sync::OnceLock<SnowflakeApi>,
}

impl SnowflakeLoader {
    /// A loader for `user` at `account`, signing in with the key file at `private_key_path`.
    pub fn new(account: &str, user: &str, private_key_path: &str) -> Self {
        Self {
            account: account.to_string(),
            user: user.to_string(),
            private_key_path: private_key_path.to_string(),
            ..Self::default()
        }
    }

    /// `  "ID" NUMBER(38,0),\n  "META" VARIANT` — the native column DDL.
    fn build_schema_ddl(specs: &[TargetColumnSpec]) -> String {
        specs
            .iter()
            .map(|s| format!("  {} {}", quoted(&s.column_name), s.target_type))
            .collect::<Vec<_>>()
            .join(",\n")
    }

    /// The `COPY` transform projection: a `VARIANT` column is parsed with `PARSE_JSON` (a plain `COPY` would leave it a string), everything else is passed through `$1:"col"` (the path key preserves the Parquet field case) and coerced by the target column's type.
    fn build_copy_select(specs: &[TargetColumnSpec]) -> String {
        specs
            .iter()
            .map(|s| {
                let path = seeded!(
                    "snowflake-names-left-bare",
                    format!("$1:{}", s.column_name),
                    format!("$1:\"{}\"", s.column_name)
                );
                if seeded!("snowflake-baseline-flag-left-null", false, true)
                    && s.column_name == crate::load::cdc::DELETE_FLAG_COLUMN
                    && s.fill.is_some()
                {
                    format!("COALESCE({path}::BOOLEAN, FALSE)")
                } else if needs_parse_json(s) {
                    format!("PARSE_JSON({path})")
                } else if s.target_type == TargetType::Snowflake(SfType::Binary) {
                    seeded!(
                        "snowflake-binary-column-not-cast",
                        path,
                        format!("{path}::BINARY")
                    )
                } else {
                    path
                }
            })
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// `"ID", "META"` — the explicit column list the transform loads into.
    fn build_column_list(specs: &[TargetColumnSpec]) -> String {
        specs
            .iter()
            .map(|s| quoted(&s.column_name))
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// ` CLUSTER BY ("CREATED", "REGION")` — the clustering-key clause (empty when no key).
    fn cluster_clause(cluster_by: &[String]) -> String {
        if cluster_by.is_empty() {
            String::new()
        } else {
            format!(" CLUSTER BY ({})", cluster_by.join(", "))
        }
    }

    /// The clustering key: the partition expression first, then `cluster_by`.
    fn cluster_keys(&self) -> Vec<String> {
        self.partition_expr
            .iter()
            .cloned()
            .chain(self.cluster_by.iter().map(|c| quoted(c)))
            .collect()
    }

    /// A JSON query tag for post-hoc cost attribution in `QUERY_HISTORY`.
    fn query_tag(&self, table: &str) -> String {
        self.query_tag_for("load", table)
    }

    /// [`Self::query_tag`] for the operation `op` (`load`, `compact`).
    fn query_tag_for(&self, op: &str, table: &str) -> String {
        let run = self
            .run_id
            .as_deref()
            .map(|r| format!(r#","rivet_run":"{}""#, sanitize_tag(r)))
            .unwrap_or_default();
        format!(
            r#"{{"managed_by":"rivet","rivet_op":"{op}","rivet_table":"{}"{run}}}"#,
            sanitize_tag(table)
        )
    }

    /// The SQL API client, built once per loader.
    fn api(&self) -> Result<&SnowflakeApi> {
        if let Some(api) = self.api.get() {
            return Ok(api);
        }
        let built = SnowflakeApi::connect(
            &self.account,
            &self.user,
            &self.private_key_path,
            crate::snowflake_rest::Context {
                database: self.database.clone(),
                schema: self.schema.clone(),
                role: self.role.clone(),
            },
        )?;
        Ok(self.api.get_or_init(|| built))
    }

    /// Run a SQL script through the SQL API, returning one block of row objects per statement.
    fn run_sql(&self, sql: &str) -> Result<serde_json::Value> {
        self.api()?.run(sql)
    }
}

/// Whether a database and schema are shown to a login.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Place {
    Held,
    NoDatabase,
    NoSchema,
}

impl SnowflakeLoader {
    /// Whether `SHOW` lists `database`, then `schema` in it, to this login; both folded to upper case as an unquoted name is.
    pub fn place(&self, database: &str, schema: &str) -> Result<Place> {
        let (database, schema) = (database.to_uppercase(), schema.to_uppercase());
        if !self.shows(
            &format!("SHOW DATABASES LIKE {}", literal(&database)),
            &database,
        )? {
            return Ok(Place::NoDatabase);
        }
        let quoted = format!("\"{}\"", database.replace('"', "\"\""));
        let show = format!(
            "SHOW SCHEMAS LIKE {} IN DATABASE {quoted}",
            literal(&schema)
        );
        Ok(match self.shows(&show, &schema)? {
            true => Place::Held,
            false => Place::NoSchema,
        })
    }

    /// Whether one `SHOW` statement lists a row named exactly `name`.
    fn shows(&self, sql: &str, name: &str) -> Result<bool> {
        let answer = self.run_sql(sql)?;
        let rows = answer
            .get(0)
            .and_then(serde_json::Value::as_array)
            .ok_or_else(|| {
                crate::error::coded(
                    crate::error::codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE,
                    format!("Snowflake answered `{sql}` without a result set"),
                )
            })?;
        for row in rows {
            let listed = row
                .get("name")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| {
                    crate::error::coded(
                        crate::error::codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE,
                        format!("Snowflake answered `{sql}` with a row that has no name"),
                    )
                })?;
            if listed == name {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// The `N_` that `select` over `table` answers.
    fn counted(&self, table: &str, select: &str) -> Result<u64> {
        let sql = format!(
            "ALTER SESSION SET QUERY_TAG = '{tag}';\n\
             USE WAREHOUSE {wh};\n\
             {select};",
            tag = self.query_tag(table),
            wh = self.warehouse,
        );
        extract_named(&self.run_sql(&sql)?, "N_").ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE,
                "row count ran but N_ was not in the answer",
            )
        })
    }
}

/// A column name as Snowflake keeps it: quoted, in the upper case an unquoted name is stored under.
fn quoted(column: &str) -> String {
    seeded!(
        "snowflake-names-left-bare",
        column.to_string(),
        format!("\"{}\"", column.to_ascii_uppercase())
    )
}

/// `db.schema.table` with the table quoted in upper case; the database and schema, and a table already in quotes, stay as written.
fn quoted_table(fqtn: &str) -> String {
    match fqtn.rsplit_once('.') {
        Some((place, table))
            if !seeded!("snowflake-names-left-bare", true, table.starts_with('"')) =>
        {
            format!("{place}.\"{}\"", table.to_ascii_uppercase())
        }
        _ => fqtn.to_string(),
    }
}

/// `text` as a single-quoted SQL string.
fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\\', "\\\\").replace('\'', "''"))
}

impl TargetLoader for SnowflakeLoader {
    /// `db.schema.table`, every part unquoted.
    fn fqtn(&self, table: &str) -> String {
        format!("{}.{}.{}", self.database, self.schema, table)
    }

    fn server(&self) -> String {
        Snowflake.server_key(&self.account)
    }

    fn materialize(
        &self,
        table: &str,
        specs: &[TargetColumnSpec],
        uris: &[String],
        expected_rows: Option<u64>,
    ) -> Result<u64> {
        if uris.is_empty() {
            return Err(crate::load::refused(
                crate::error::codes::LOAD_EMPTY_RUN_UNSUPPORTED,
                format!(
                    "the newest run of `{table}` exported 0 rows; emptying a Snowflake table to \
                     match is not supported yet — TRUNCATE it by hand, or keep the previous rows \
                     knowingly"
                ),
            ));
        }
        let staging = staging_table(table);
        let sql =
            crate::load::before_write(self.build_materialize_sql(table, &staging, specs, uris))?;
        let landed = self.run_sql(&sql).and_then(|result| {
            let rows = extract_count(&result).ok_or_else(|| {
                crate::error::coded(
                    crate::error::codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE,
                    "COPY ran but the row count could not be read from the answer",
                )
            })?;
            crate::load::check_staged_rows(&self.fqtn(table), rows, expected_rows, || ())?;
            if seeded!("snowflake-full-load-empties-before-copy", false, true) {
                self.run_sql(&self.build_clone_in_sql(table, &staging))?;
            }
            Ok(rows)
        });
        if landed.is_err() {
            self.drop_staging(&staging);
        }
        landed
    }

    fn append_changelog(
        &self,
        table: &str,
        specs: &[TargetColumnSpec],
        uris: &[String],
        _pk: &[String],
        over_held: Option<i64>,
    ) -> Result<u64> {
        let sql = crate::load::before_write(self.build_append_changelog_sql(table, specs, uris))?;
        if let Some(mark) = over_held {
            let log = self.sql_name(&format!("{table}__changes"));
            self.run_sql(&format!(
                "ALTER SESSION SET QUERY_TAG = '{tag}';\nUSE WAREHOUSE {wh};\n{};",
                crate::load::cdc::rank_held_below_sql(&log, mark),
                tag = self.query_tag(table),
                wh = self.warehouse
            ))?;
        }
        let result = self.run_sql(&sql)?;
        let before = extract_named(&result, "BEFORE_").ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE,
                "CDC load ran but the pre-append count (BEFORE_) could not be read",
            )
        })?;
        let after = extract_named(&result, "AFTER_").ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE,
                "CDC load ran but the post-append count (AFTER_) could not be read",
            )
        })?;
        crate::load::rows_added(&format!("{table}__changes"), before, after)
    }

    fn changes_has_prior_changes(&self, table: &str) -> Result<bool> {
        if seeded!(
            "snowflake-change-log-told-by-error-text",
            false,
            self.object_kind(&format!("{table}__changes"))? == crate::load::ObjectKind::Absent
        ) {
            return Ok(false);
        }
        let v = self.run_sql(&self.build_prior_changes_sql(table))?;
        extract_named(&v, "PROBE_").map(|n| n > 0).ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE,
                "re-baseline probe ran but PROBE_ was not in the answer",
            )
        })
    }

    fn object_kind(&self, table: &str) -> Result<crate::load::ObjectKind> {
        let v = self.run_sql(&self.build_object_kind_sql(table))?;
        crate::load::ObjectKind::from_probe(extract_named(&v, "KIND_").ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE,
                "object-kind probe ran but KIND_ was not in the answer",
            )
        })?)
    }

    fn column_overlap(&self, table: &str, names: &[&str]) -> Result<(u64, u64)> {
        let v = self.run_sql(&self.build_column_overlap_sql(table, names))?;
        let total = extract_named(&v, "TOTAL_").ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE,
                "column probe ran but TOTAL_ was not in the answer",
            )
        })?;
        let matched = extract_named(&v, "MATCHED_").ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE,
                "column probe ran but MATCHED_ was not in the answer",
            )
        })?;
        Ok((total, matched))
    }

    fn held_types(&self, names: &[String]) -> Result<Vec<crate::load::HeldType>> {
        let answer = self.run_sql(&self.build_held_types_sql(names))?;
        read_held_types(&answer, names).ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE,
                "column type probe ran but its answer was not one row of JSON_ and TEXT_ per table",
            )
        })
    }

    fn column_names(&self, table: &str) -> Result<Vec<String>> {
        Ok(text_cells(
            &self.run_sql(&self.build_column_names_sql(table))?,
            "COLUMN_",
        ))
    }

    fn look_at(&self, table: &str) -> Result<crate::load::looks::Look> {
        crate::load::looks::Look::by_columns(self, table)
    }

    fn same_column(&self, a: &str, b: &str) -> bool {
        a.eq_ignore_ascii_case(b)
    }

    fn row_count(&self, table: &str) -> Result<u64> {
        let fqtn = self.sql_name(table);
        self.counted(table, &format!("SELECT COUNT(*) AS N_ FROM {fqtn}"))
    }

    fn rows_without(&self, table: &str, column: &str) -> Result<u64> {
        let sql = crate::load::cdc::rows_without_sql(self.warehouse(), &self.fqtn(table), column);
        self.counted(table, &sql)
    }

    fn flag_absent_from_buffer(
        &self,
        table: &str,
        specs: &[TargetColumnSpec],
        pk: &[String],
    ) -> Result<u64> {
        let sql = self.build_flag_absent_sql(table, specs, pk);
        let result = self.run_sql(&sql)?;
        let before = extract_named(&result, "BEFORE_").ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE,
                "tombstones ran but the pre-insert count (BEFORE_) could not be read",
            )
        })?;
        let after = extract_named(&result, "AFTER_").ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE,
                "tombstones ran but the post-insert count (AFTER_) could not be read",
            )
        })?;
        crate::load::rows_added(&format!("{table}__changes"), before, after)
    }

    fn compact(
        &self,
        table: &str,
        specs: &[TargetColumnSpec],
        pk: &[String],
        order: crate::load::cdc::CompactOrder,
    ) -> Result<crate::load::CompactReport> {
        let base = self.fqtn(table);
        let kinds = [
            (format!("{table}__changes"), "the buffer"),
            (merging_table(table), "the leftover of a merge"),
        ];
        let mut found = [false; 2];
        for ((name, what), is_table) in kinds.iter().zip(&mut found) {
            match crate::load::before_write(self.object_kind(name))? {
                crate::load::ObjectKind::Absent => {}
                crate::load::ObjectKind::Table => *is_table = true,
                crate::load::ObjectKind::View | crate::load::ObjectKind::Other => {
                    return Err(crate::load::refused(
                        crate::error::codes::LOAD_TARGET_OBJECT_CONFLICT,
                        format!(
                            "refusing to compact `{base}`: `{}`, {what}, exists and is not a table. \
                             Drop or rename it, then run `rivet compact` again; nothing was merged",
                            self.fqtn(name)
                        ),
                    ));
                }
            }
        }
        let [buffer, leftover] = found;
        if !buffer && !leftover {
            return Ok(crate::load::CompactReport {
                base,
                changes_rows: 0,
                merge_jobs: 0,
                had_buffer: false,
            });
        }
        if leftover {
            eprintln!(
                "  note: `{}` is left over from a compaction that did not complete — merging it \
                 before this run's buffer",
                self.fqtn(&kinds[1].0)
            );
        }
        let sql = self.build_compact_sql(table, specs, pk, &order, buffer, leftover);
        let result = self.run_sql(&sql)?;
        let named = |key: &str, wanted: bool| -> Result<u64> {
            if !wanted {
                return Ok(0);
            }
            extract_named(&result, key).ok_or_else(|| {
                crate::error::coded(
                    crate::error::codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE,
                    format!("compaction ran but {key} was not in snow's output"),
                )
            })
        };
        let rows = named("CHANGES_", buffer)?;
        let recovered = named("RECOVERED_", leftover)?;
        Ok(crate::load::CompactReport {
            base,
            changes_rows: rows,
            merge_jobs: usize::from(rows > 0),
            had_buffer: buffer,
        }
        .with_recovered(recovered, usize::from(recovered > 0)))
    }

    fn check_adoption(
        &self,
        _table: &str,
        _specs: &[TargetColumnSpec],
        _uris: &[String],
        _pk: &[String],
    ) -> Result<()> {
        Ok(())
    }

    fn adopt_as_changelog(&self, table: &str) -> Result<()> {
        self.run_sql(&self.build_adoption_sql(table))?;
        Ok(())
    }

    fn warehouse(&self) -> &'static dyn crate::load::target::Warehouse {
        &crate::snowflake::Snowflake
    }

    fn create_view(&self, table: &str, view_sql: &str) -> Result<()> {
        let sql = format!(
            "ALTER SESSION SET QUERY_TAG = '{tag}';\n{view_sql}",
            tag = self.query_tag(table),
        );
        self.run_sql(&sql)?;
        Ok(())
    }

    fn create_current_view(
        &self,
        table: &str,
        pk: &[&str],
        order: &crate::load::cdc::CompactOrder,
    ) -> Result<()> {
        crate::load::create_current_view(self, table, pk, order)
    }

    fn shape(&self) -> Option<&dyn crate::load::ShapeControl> {
        None
    }

    fn merges(&self) -> Option<&dyn crate::load::merge::MergeControl> {
        None
    }

    fn renames(&self) -> Option<&dyn crate::load::renamed::RenameControl> {
        None
    }
}

impl SnowflakeLoader {
    /// `table` qualified and quoted, as a statement names it.
    fn sql_name(&self, table: &str) -> String {
        quoted_table(&self.fqtn(table))
    }

    /// The landing script: COPY the parts into the fresh `staging` table and count it; `table` is not touched.
    fn build_materialize_sql(
        &self,
        table: &str,
        staging: &str,
        specs: &[TargetColumnSpec],
        uris: &[String],
    ) -> Result<String> {
        let staging = self.sql_name(seeded!(
            "snowflake-full-load-empties-before-copy",
            table,
            staging
        ));
        let create_table = seeded!(
            "snowflake-full-load-empties-before-copy",
            "CREATE OR REPLACE TABLE",
            "CREATE TABLE"
        );
        let ddl = Self::build_schema_ddl(specs);
        let select = Self::build_copy_select(specs);
        let columns = Self::build_column_list(specs);
        let stage = format!("rivet_stage_{}", sanitize_tag(table));
        let files = copy_files_clause(&self.gcs_url, uris)?;
        let cluster = Self::cluster_clause(&self.cluster_keys());
        let pf = parquet_format();

        let sql = format!(
            "ALTER SESSION SET QUERY_TAG = '{tag}';\n\
             ALTER SESSION SET TIMEZONE = 'UTC';\n\
             USE WAREHOUSE {wh};\n\
             USE SCHEMA {db}.{sc};\n\
             CREATE OR REPLACE STAGE {stage} URL='{url}' STORAGE_INTEGRATION={si} FILE_FORMAT={pf};\n\
             {create_table} {staging} (\n{ddl}\n){cluster};\n\
             COPY INTO {staging} ({columns})\n\
             \x20 FROM (SELECT {select} FROM @{stage})\n\
             \x20 FILE_FORMAT={pf} {files};\n\
             SELECT COUNT(*) AS ROWS_ FROM {staging};",
            tag = self.query_tag(table),
            wh = self.warehouse,
            db = self.database,
            sc = self.schema,
            si = self.storage_integration,
            url = stage_url(&self.gcs_url),
        );

        Ok(sql)
    }

    /// The publish script: `table` becomes a zero-copy clone of the loaded `staging` in one statement, keeping the grants made on it.
    fn build_clone_in_sql(&self, table: &str, staging: &str) -> String {
        format!(
            "ALTER SESSION SET QUERY_TAG = '{tag}';\n\
             CREATE OR REPLACE TABLE {fqtn} CLONE {staging} COPY GRANTS;\n\
             DROP TABLE {staging};",
            tag = self.query_tag(table),
            fqtn = self.sql_name(table),
            staging = self.sql_name(staging),
        )
    }

    /// Drop a load's staging table after a failure; one that cannot be dropped is named for the operator.
    fn drop_staging(&self, staging: &str) {
        let fq = self.sql_name(staging);
        if let Err(e) = self.run_sql(&format!("DROP TABLE IF EXISTS {fq};")) {
            eprintln!("  note: could not drop the staging table `{fq}` ({e:#}); drop it by hand");
        }
    }

    /// The re-baseline probe, as one request.
    fn build_prior_changes_sql(&self, table: &str) -> String {
        let changes_fqtn = self.sql_name(&format!("{table}__changes"));
        let tag = sanitize_tag(table);
        let filter = seeded!(
            "rebaseline-over-a-first-baseline",
            " WHERE __op IS NOT NULL",
            ""
        );
        format!(
            "ALTER SESSION SET QUERY_TAG = 'rivet_probe_{tag}';\n\
             USE WAREHOUSE {wh};\n\
             SELECT COUNT(*) AS PROBE_ FROM (SELECT 1 FROM {changes_fqtn}{filter} LIMIT 1);",
            wh = self.warehouse,
        )
    }

    /// Probe returning `KIND_` = 1·table + 2·view + 4·other for `table`, and 0 when the name is free.
    fn build_object_kind_sql(&self, table: &str) -> String {
        format!(
            "ALTER SESSION SET QUERY_TAG = '{tag}';\n\
             USE WAREHOUSE {wh};\n\
             SELECT {count_table} \
             + 2 * {count_view} \
             + 4 * {count_other} AS KIND_ \
             FROM {db}.INFORMATION_SCHEMA.TABLES \
             WHERE TABLE_SCHEMA = UPPER('{sc}') AND TABLE_NAME = UPPER('{table}');",
            tag = self.query_tag(table),
            wh = self.warehouse,
            db = self.database,
            sc = self.schema,
            count_table = seeded!(
                "snowflake-probe-counts-by-count-if",
                "COUNT_IF(TABLE_TYPE = 'BASE TABLE')",
                "COUNT(CASE WHEN TABLE_TYPE = 'BASE TABLE' THEN 1 END)"
            ),
            count_view = seeded!(
                "snowflake-probe-counts-by-count-if",
                "COUNT_IF(TABLE_TYPE = 'VIEW')",
                "COUNT(CASE WHEN TABLE_TYPE = 'VIEW' THEN 1 END)"
            ),
            count_other = seeded!(
                "snowflake-probe-counts-by-count-if",
                "COUNT_IF(TABLE_TYPE NOT IN ('BASE TABLE', 'VIEW'))",
                "COUNT(CASE WHEN TABLE_TYPE NOT IN ('BASE TABLE', 'VIEW') THEN 1 END)"
            ),
        )
    }

    /// Probe returning, for each table among `names`, its `VARIANT` columns as `JSON_` and its text columns as `TEXT_`, comma-separated.
    fn build_held_types_sql(&self, names: &[String]) -> String {
        let list = names
            .iter()
            .map(|n| format!("UPPER('{n}')"))
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "ALTER SESSION SET QUERY_TAG = '{tag}';\n\
             USE WAREHOUSE {wh};\n\
             SELECT C.TABLE_NAME AS TABLE_, \
             LISTAGG(CASE WHEN C.DATA_TYPE = 'VARIANT' THEN C.COLUMN_NAME END, ',') AS JSON_, \
             LISTAGG(CASE WHEN C.DATA_TYPE = 'TEXT' THEN C.COLUMN_NAME END, ',') AS TEXT_ \
             FROM {db}.INFORMATION_SCHEMA.COLUMNS C \
             JOIN {db}.INFORMATION_SCHEMA.TABLES T \
             ON T.TABLE_SCHEMA = C.TABLE_SCHEMA AND T.TABLE_NAME = C.TABLE_NAME \
             WHERE C.TABLE_SCHEMA = UPPER('{sc}') AND T.TABLE_TYPE = 'BASE TABLE' \
             AND C.TABLE_NAME IN ({list}) GROUP BY C.TABLE_NAME;",
            tag = self.query_tag(names.last().map_or("", String::as_str)),
            wh = self.warehouse,
            db = self.database,
            sc = self.schema,
        )
    }

    /// The `COLUMN_` names of the base table `table`; no row for a view or a free name.
    fn build_column_names_sql(&self, table: &str) -> String {
        format!(
            "ALTER SESSION SET QUERY_TAG = '{tag}';\n\
             USE WAREHOUSE {wh};\n\
             SELECT C.COLUMN_NAME AS COLUMN_ \
             FROM {db}.INFORMATION_SCHEMA.COLUMNS C \
             JOIN {db}.INFORMATION_SCHEMA.TABLES T \
             ON T.TABLE_SCHEMA = C.TABLE_SCHEMA AND T.TABLE_NAME = C.TABLE_NAME \
             WHERE C.TABLE_SCHEMA = UPPER('{sc}') AND C.TABLE_NAME = UPPER('{table}') \
             AND T.TABLE_TYPE = 'BASE TABLE';",
            tag = self.query_tag(table),
            wh = self.warehouse,
            db = self.database,
            sc = self.schema,
        )
    }

    /// Probe returning the `TOTAL_` columns of `table` and how many are `MATCHED_` in `names`.
    fn build_column_overlap_sql(&self, table: &str, names: &[&str]) -> String {
        let list = if names.is_empty() {
            "''".to_string()
        } else {
            names
                .iter()
                .map(|n| format!("'{}'", n.to_lowercase()))
                .collect::<Vec<_>>()
                .join(", ")
        };
        format!(
            "ALTER SESSION SET QUERY_TAG = '{tag}';\n\
             USE WAREHOUSE {wh};\n\
             SELECT COUNT(*) AS TOTAL_, \
             COUNT(CASE WHEN LOWER(COLUMN_NAME) IN ({list}) THEN 1 END) AS MATCHED_ \
             FROM {db}.INFORMATION_SCHEMA.COLUMNS \
             WHERE TABLE_SCHEMA = UPPER('{sc}') AND TABLE_NAME = UPPER('{table}');",
            tag = self.query_tag(table),
            wh = self.warehouse,
            db = self.database,
            sc = self.schema,
        )
    }

    /// Rename `table` to `<table>__changes` and add the meta columns (NULL on every row), keeping its rows and clustering.
    fn build_adoption_sql(&self, table: &str) -> String {
        let changes = self.sql_name(&format!("{table}__changes"));
        let meta = crate::load::cdc::meta_column_specs(&crate::snowflake::Snowflake);
        format!(
            "ALTER SESSION SET QUERY_TAG = '{tag}';\n\
             USE WAREHOUSE {wh};\n\
             ALTER TABLE {src} RENAME TO {changes};\n\
             {add}",
            tag = self.query_tag(table),
            wh = self.warehouse,
            src = self.sql_name(table),
            add = build_alter_add_columns_sql(&changes, &meta),
        )
    }

    /// The `<table>__changes` columns: rivet's meta columns ahead of the data columns.
    fn changes_specs(specs: &[TargetColumnSpec]) -> Vec<TargetColumnSpec> {
        let mut full = crate::load::cdc::meta_column_specs(&crate::snowflake::Snowflake);
        full.extend(
            specs
                .iter()
                .filter(|s| !is_meta_column(&s.column_name))
                .cloned(),
        );
        full
    }

    /// Ensure the change log exists: a permanent clustered table, or under a base and buffer a transient one with no time travel and no clustering.
    fn build_create_changes_sql(&self, changes_fqtn: &str, ddl: &str) -> String {
        if self.layout.log_is_disposable() {
            format!(
                "CREATE TRANSIENT TABLE IF NOT EXISTS {changes_fqtn} (\n{ddl}\n) \
                 DATA_RETENTION_TIME_IN_DAYS = 0;\n"
            )
        } else {
            let cluster = Self::cluster_clause(&self.cluster_keys());
            format!("CREATE TABLE IF NOT EXISTS {changes_fqtn} (\n{ddl}\n){cluster};\n")
        }
    }

    /// The re-baseline script: ensure the buffer, then buffer a tombstone for every live base row the buffer holds no key for, counting the buffer around the insert.
    fn build_flag_absent_sql(
        &self,
        table: &str,
        specs: &[TargetColumnSpec],
        pk: &[String],
    ) -> String {
        let full = Self::changes_specs(specs);
        let changes = format!("{table}__changes");
        let changes_fqtn = self.sql_name(&changes);
        let create = self.build_create_changes_sql(&changes_fqtn, &Self::build_schema_ddl(&full));
        let columns: Vec<&str> = specs
            .iter()
            .map(|s| s.column_name.as_str())
            .filter(|c| !is_meta_column(c) && *c != crate::load::cdc::DELETE_FLAG_COLUMN)
            .collect();
        let keys: Vec<&str> = pk.iter().map(String::as_str).collect();
        let insert = crate::load::cdc::absent_as_deleted_sql(
            &crate::snowflake::Snowflake,
            &self.fqtn(table),
            &changes_fqtn,
            &columns,
            &keys,
        );
        format!(
            "ALTER SESSION SET QUERY_TAG = '{tag}';\n\
             USE WAREHOUSE {wh};\n\
             USE SCHEMA {db}.{sc};\n\
             {create}{alter}\
             SELECT COUNT(*) AS BEFORE_ FROM {changes_fqtn};\n\
             {insert};\n\
             SELECT COUNT(*) AS AFTER_ FROM {changes_fqtn};",
            tag = self.query_tag(&changes),
            wh = self.warehouse,
            db = self.database,
            sc = self.schema,
            alter = build_alter_add_columns_sql(&changes_fqtn, &full),
        )
    }

    /// The compaction script, one `snow` invocation (one warehouse resume).
    fn build_compact_sql(
        &self,
        table: &str,
        specs: &[TargetColumnSpec],
        pk: &[String],
        order: &crate::load::cdc::CompactOrder,
        buffer: bool,
        leftover: bool,
    ) -> String {
        use crate::load::cdc::{merge_inputs, replace_compact_sql};
        let base = self.sql_name(table);
        let changes_fqtn = self.sql_name(&format!("{table}__changes"));
        let merging = merging_table(table);
        let merging_fqtn = self.sql_name(&merging);
        let (columns, keys, deleted_flag) = merge_inputs(specs, pk);
        let merge = replace_compact_sql(
            &crate::snowflake::Snowflake,
            &base,
            &merging_fqtn,
            &columns,
            &keys,
            order,
            deleted_flag,
        );
        let base_specs: Vec<TargetColumnSpec> = specs
            .iter()
            .filter(|s| !is_meta_column(&s.column_name))
            .cloned()
            .collect();
        let mut sql = format!(
            "ALTER SESSION SET QUERY_TAG = '{tag}';\nUSE WAREHOUSE {wh};\n{alter}",
            tag = self.query_tag_for("compact", table),
            wh = self.warehouse,
            alter = build_alter_add_columns_sql(&base, &base_specs),
        );
        if leftover {
            sql.push_str(&format!(
                "SELECT COUNT(*) AS RECOVERED_ FROM {merging_fqtn};\n{merge}DROP TABLE {merging_fqtn};\n"
            ));
        }
        if buffer {
            sql.push_str(&format!(
                "ALTER TABLE {changes_fqtn} RENAME TO {merging_fqtn};\n\
                 SELECT COUNT(*) AS CHANGES_ FROM {merging_fqtn};\n{merge}DROP TABLE {merging_fqtn};\n"
            ));
        }
        sql
    }

    /// The append script for one CDC load, separated from its EXECUTION so the schema-reconciliation step can be asserted without a Snowflake account.
    fn build_append_changelog_sql(
        &self,
        table: &str,
        specs: &[TargetColumnSpec],
        uris: &[String],
    ) -> Result<String> {
        let full = Self::changes_specs(specs);

        let changes = format!("{table}__changes");
        let changes_fqtn = self.sql_name(&changes);
        let ddl = Self::build_schema_ddl(&full);
        let select = Self::build_copy_select(&full);
        let columns = Self::build_column_list(&full);
        let create = self.build_create_changes_sql(&changes_fqtn, &ddl);
        let stage = format!("rivet_stage_{}", sanitize_tag(&changes));
        let files = copy_files_clause(&self.gcs_url, uris)?;
        let pf = parquet_format();

        let sql = format!(
            "ALTER SESSION SET QUERY_TAG = '{tag}';\n\
             ALTER SESSION SET TIMEZONE = 'UTC';\n\
             USE WAREHOUSE {wh};\n\
             USE SCHEMA {db}.{sc};\n\
             CREATE OR REPLACE STAGE {stage} URL='{url}' STORAGE_INTEGRATION={si} FILE_FORMAT={pf};\n\
             {create}{alter}\
             SELECT COUNT(*) AS BEFORE_ FROM {changes_fqtn};\n\
             COPY INTO {changes_fqtn} ({columns})\n\
             \x20 FROM (SELECT {select} FROM @{stage})\n\
             \x20 FILE_FORMAT={pf} FORCE=TRUE {files};\n\
             SELECT COUNT(*) AS AFTER_ FROM {changes_fqtn};",
            tag = self.query_tag(&changes),
            wh = self.warehouse,
            db = self.database,
            sc = self.schema,
            si = self.storage_integration,
            url = stage_url(&self.gcs_url),
            alter = build_alter_add_columns_sql(&changes_fqtn, &full),
        );
        Ok(sql)
    }
}

/// Snowflake has no partitions: a `partition:` column maps to a leading `DATE_TRUNC` clustering expression.
pub(crate) fn partition_expr(
    export: &str,
    spec: &crate::load::plan::PartitionSpec,
    column_type: &dyn Fn(&str) -> Result<TargetType>,
) -> Result<(crate::load::plan::PartitionKey, String)> {
    use crate::load::plan::{PartitionForm, PartitionKey};
    if spec.expiration_days.is_some() || spec.require_filter {
        crate::rivet_bail!(
            crate::error::codes::CONFIG_LOAD_PARTITION_UNSUPPORTED,
            "export `{export}`: Snowflake has no partition expiry or partition filter — drop \
             `expiration_days` / `require_filter` from `partition`"
        );
    }
    let PartitionForm::Column {
        column,
        granularity,
    } = &spec.form
    else {
        crate::rivet_bail!(
            crate::error::codes::CONFIG_LOAD_PARTITION_UNSUPPORTED,
            "export `{export}`: Snowflake partitions by a date column only (`column` + \
             `granularity`); it has no `range` or `ingestion` partitions"
        );
    };
    let t = column_type(column)?;
    if !matches!(
        t,
        TargetType::Snowflake(SfType::Date | SfType::TimestampTz | SfType::TimestampNtz)
    ) {
        crate::rivet_bail!(
            crate::error::codes::CONFIG_LOAD_PARTITION_UNSUPPORTED,
            "export `{export}`: cannot partition on `{column}` ({}); Snowflake clusters a DATE \
             or TIMESTAMP column by time",
            crate::load::plan::base_type(&t)
        );
    }
    Ok((
        PartitionKey::Time {
            column: Some(column.clone()),
            granularity: *granularity,
        },
        format!("DATE_TRUNC('{}', {})", granularity.as_sql(), quoted(column)),
    ))
}

/// Whether a column name is one of rivet's CDC meta columns.
fn is_meta_column(name: &str) -> bool {
    crate::load::cdc::is_meta_column(name)
}

/// Bring an EXISTING change log's schema up to the declared one by ADDING what is missing.
fn build_alter_add_columns_sql(fqtn: &str, specs: &[TargetColumnSpec]) -> String {
    if specs.is_empty() {
        return String::new();
    }
    let adds = specs
        .iter()
        .map(|s| {
            format!(
                "{}IF NOT EXISTS {} {}",
                seeded!("snowflake-add-column-per-column-keyword", "ADD COLUMN ", ""),
                quoted(&s.column_name),
                s.target_type
            )
        })
        .collect::<Vec<_>>()
        .join(",\n  ");
    format!(
        "ALTER TABLE {fqtn}{}\n  {adds};\n",
        seeded!("snowflake-add-column-per-column-keyword", "", " ADD COLUMN")
    )
}

/// The stage URL: the export prefix closed with one `/`.
fn stage_url(gcs_url: &str) -> String {
    seeded!(
        "snowflake-stage-url-left-open",
        gcs_url.to_string(),
        format!("{}/", gcs_url.trim_end_matches('/'))
    )
}

/// How every stage and `COPY` reads a part, spelled inline.
fn parquet_format() -> &'static str {
    seeded!(
        "snowflake-parquet-read-without-logical-types",
        "(TYPE=PARQUET BINARY_AS_TEXT=FALSE)",
        "(TYPE=PARQUET BINARY_AS_TEXT=FALSE USE_LOGICAL_TYPE=TRUE)"
    )
}

/// A column is loaded through `PARSE_JSON` iff its native type is `VARIANT` (Rivet's Snowflake resolver maps JSON → `VARIANT`).
fn needs_parse_json(spec: &TargetColumnSpec) -> bool {
    spec.target_type == TargetType::Snowflake(SfType::Variant)
}

/// The table a compaction of `table` moves its change log to while it merges.
fn merging_table(table: &str) -> String {
    format!("{table}__changes__merging")
}

/// A staging table name of `table` no earlier load used: `<table>__rivet_load_<16 hex>`.
fn staging_table(table: &str) -> String {
    use rand::RngExt;
    format!("{table}__rivet_load_{:016x}", rand::rng().random::<u64>())
}

/// Keep a table name safe for a stage name / query tag (alnum + underscore).
fn sanitize_tag(s: &str) -> String {
    s.chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect()
}

/// Strip either GCS URI scheme — `gcs://` (Snowflake's stage scheme) or `gs://` (what the load driver hands us).
fn strip_gcs_scheme(s: &str) -> &str {
    s.strip_prefix("gcs://")
        .or_else(|| s.strip_prefix("gs://"))
        .unwrap_or(s)
}

/// Build the COPY `FILES=('a.parquet', 'b/c.parquet', …)` clause from the driver-selected `uris`, each made relative to the stage URL (`gcs_url`).
fn copy_files_clause(gcs_url: &str, uris: &[String]) -> Result<String> {
    if uris.is_empty() {
        crate::rivet_bail!(
            crate::error::codes::INTERNAL_LOAD_INVARIANT,
            "Snowflake COPY: no Parquet URIs selected to load"
        );
    }
    if uris.len() > 1000 {
        crate::rivet_bail!(
            crate::error::codes::LOAD_FILE_LIMIT_EXCEEDED,
            "Snowflake COPY FILES=() caps at 1000 files, got {} — batch the load or reduce parallelism",
            uris.len()
        );
    }
    let base = strip_gcs_scheme(gcs_url).trim_end_matches('/');
    let files = uris
        .iter()
        .map(|u| {
            let stripped = strip_gcs_scheme(u);
            let rel = stripped
                .strip_prefix(base)
                .unwrap_or(stripped)
                .trim_start_matches('/');
            format!("'{rel}'")
        })
        .collect::<Vec<_>>()
        .join(", ");
    Ok(format!("FILES=({files})"))
}

/// Pull the `ROWS_` count out of the answer (an array of statement result blocks).
fn extract_count(value: &serde_json::Value) -> Option<u64> {
    extract_named(value, "ROWS_")
}

/// Pull a named integer column (e.g.
fn extract_named(value: &serde_json::Value, key: &str) -> Option<u64> {
    let blocks = value.as_array()?;
    for block in blocks {
        if let Some(rows) = block.as_array() {
            for row in rows {
                if let Some(n) = row.get(key).and_then(|v| v.as_u64()) {
                    return Some(n);
                }
            }
        }
    }
    None
}

/// The columns [`SnowflakeLoader::build_held_types_sql`] answered with, each under the name of `names` it was asked by.
fn read_held_types(
    answer: &serde_json::Value,
    names: &[String],
) -> Option<Vec<crate::load::HeldType>> {
    let rows = answer.as_array()?.last()?.as_array()?;
    let mut held = Vec::new();
    for row in rows {
        let stored = row.get("TABLE_")?.as_str()?;
        let table = names.iter().find(|n| n.eq_ignore_ascii_case(stored))?;
        for (key, ty) in [("JSON_", SfType::Variant), ("TEXT_", SfType::Text)] {
            let listed = row.get(key)?.as_str().unwrap_or_default();
            held.extend(listed.split(',').filter(|c| !c.is_empty()).map(|column| {
                crate::load::HeldType {
                    table: table.clone(),
                    column: column.to_string(),
                    held: ty.clone().into(),
                }
            }));
        }
    }
    Some(held)
}

/// The text of every cell under `key`, in the order of the answer.
fn text_cells(value: &serde_json::Value, key: &str) -> Vec<String> {
    let blocks = value.as_array().into_iter().flatten();
    let rows = blocks.filter_map(serde_json::Value::as_array).flatten();
    rows.filter_map(|row| Some(row.get(key)?.as_str()?.to_string()))
        .collect()
}

/// The Snowflake target.
#[derive(Debug)]
pub struct Snowflake;

impl crate::load::target::Warehouse for Snowflake {
    fn label(&self) -> &'static str {
        "Snowflake"
    }

    fn except_keyword(&self) -> &'static str {
        "EXCLUDE"
    }

    fn quote_fqtn(&self, fqtn: &str) -> String {
        quoted_table(fqtn)
    }

    fn quote_ident(&self, col: &str) -> String {
        quoted(col)
    }

    fn position_order(&self, engine: crate::config::SourceType) -> Vec<String> {
        engine
            .change_order()
            .sql(rivet_core::facade::change_order::Dialect::Snowflake)
    }

    fn parse_text(&self, text: &str, ty: &TargetType) -> Option<String> {
        match ty {
            TargetType::Snowflake(SfType::Variant | SfType::Array | SfType::Binary) => None,
            TargetType::Snowflake(t) => Some(format!("TRY_CAST({text} AS {t})")),
            TargetType::BigQuery(_)
            | TargetType::ClickHouse(_)
            | TargetType::DuckDb(_)
            | TargetType::Iceberg(_)
            | TargetType::Unmapped => None,
        }
    }

    fn sorts_null_first_descending(&self) -> bool {
        true
    }

    fn meta_types(&self) -> (TargetType, TargetType) {
        (SfType::Varchar.into(), SfType::Integer.into())
    }

    fn flag_type(&self) -> TargetType {
        SfType::Boolean.into()
    }

    fn shape_unverified_note(&self, fqtn: &str) -> String {
        crate::load::target::no_shape_control_note(self, fqtn)
    }

    fn keeps_a_full_table_as_baseline(&self) -> bool {
        true
    }

    fn partition_expr(
        &self,
        export: &str,
        spec: &crate::config::load::PartitionSpec,
        column_type: &dyn Fn(&str) -> Result<TargetType>,
    ) -> Result<(crate::load::plan::PartitionKey, String)> {
        partition_expr(export, spec, column_type)
    }

    fn cluster_limit(&self) -> Option<usize> {
        None
    }

    fn unclusterable(&self, t: &TargetType) -> Option<&'static str> {
        let refused = matches!(t, TargetType::Snowflake(SfType::Variant | SfType::Array));
        (refused && !seeded!("snowflake-clusters-on-semi-structured", true, false))
            .then_some("all but VARIANT, ARRAY, OBJECT and GEOGRAPHY")
    }

    fn dedups_within_a_partition_only(&self) -> bool {
        false
    }

    fn caps_partitions_per_table(&self) -> bool {
        false
    }

    fn orchestrated_ranges(
        &self,
        _ty: &TargetType,
    ) -> &'static [(
        crate::types::target::TemporalKind,
        crate::types::target::ValueRange,
    )] {
        &[]
    }

    fn null_list_refusal(&self, _ty: &TargetType) -> Option<&'static str> {
        None
    }

    fn asks_with_the_destination_credential(&self) -> bool {
        false
    }

    fn table_identity(&self, table: &str) -> String {
        seeded!(
            "snowflake-tables-told-apart-by-case",
            table.to_string(),
            table.to_uppercase()
        )
    }

    fn type_clash(&self, writes: &TargetType, held: &TargetType) -> Option<TypeClash> {
        use SfType::{LongText, Text, Varchar, Variant};
        let (TargetType::Snowflake(writes), TargetType::Snowflake(held)) = (writes, held) else {
            return None;
        };
        match (writes, held) {
            (Text | LongText | Varchar, Variant) => Some(TypeClash::TextIntoJson),
            (Variant, Text | LongText | Varchar) => Some(TypeClash::JsonIntoText),
            _ => None,
        }
    }

    fn scratch_tables(&self, table: &str, mode: crate::load::plan::LoadMode) -> Vec<String> {
        match mode {
            crate::load::plan::LoadMode::Full => Vec::new(),
            crate::load::plan::LoadMode::Incremental | crate::load::plan::LoadMode::Cdc => {
                vec![merging_table(table)]
            }
        }
    }

    fn place(&self, names: &[&str]) -> String {
        format!("Snowflake schema `{}`", names.join("."))
    }

    fn keeps_beside_the_parts(&self, _key: &str, _dir: &str) -> bool {
        false
    }

    fn server_key(&self, address: &str) -> String {
        crate::config::snowflake_account::Account::parse(address)
            .map(|a| a.name().to_string())
            .unwrap_or_default()
    }

    fn reads_from(&self, dest: crate::config::DestinationType) -> bool {
        dest == crate::config::DestinationType::Gcs
    }

    fn readable_destinations(&self) -> &'static str {
        "GCS only (Snowflake via storage integration, BigQuery via LOAD DATA; \
         ClickHouse also reads S3 and Azure). Stage the export to a gcs destination, \
         or drop the load block."
    }

    fn names_jobs(&self) -> bool {
        false
    }

    fn renames_lookalikes(&self) -> bool {
        false
    }

    fn budgets_partitions(&self) -> bool {
        false
    }

    fn fills_an_added_column(&self) -> bool {
        false
    }

    fn renames_a_column(&self) -> bool {
        false
    }

    fn stops_at_a_retype(&self, _was: &str, _now: &str) -> bool {
        false
    }

    fn keeps_column_types(&self, _mode: crate::load::plan::LoadMode) -> bool {
        false
    }

    fn draft(
        &self,
        flag: &dyn Fn(&str) -> Option<crate::secret::Secret>,
    ) -> Option<crate::load::target::LoadDraft> {
        use crate::load::target::{DraftLine, LoadDraft};
        Some(LoadDraft {
            intro: &[
                "# The warehouse half of the cycle: `rivet load` COPYs into Snowflake from a GCS",
                "# external stage, `rivet compact` merges.",
                "# Review every value below — they are guesses, not decisions.",
            ],
            own: vec![
                DraftLine::Value("account", flag("--snowflake-account")?, ""),
                DraftLine::Value("user", flag("--snowflake-user")?, ""),
                DraftLine::Value(
                    "private_key_path",
                    flag("--snowflake-private-key-path")?,
                    "  # unencrypted PKCS#8; its public key is registered on the user",
                ),
                flag("--snowflake-role").map_or(
                    DraftLine::Fixed("  # role: MY_ROLE  # omitted: the user's default role"),
                    |role| DraftLine::Value("role", role, ""),
                ),
                DraftLine::Value("warehouse", flag("--snowflake-warehouse")?, ""),
                DraftLine::Value("database", flag("--snowflake-database")?, ""),
                DraftLine::Value("schema", flag("--snowflake-schema")?, ""),
                DraftLine::Value(
                    "storage_integration",
                    flag("--snowflake-storage-integration")?,
                    "  # pre-created; must grant Snowflake read on the bucket",
                ),
            ],
            partition: (
                crate::config::load::Granularity::Day,
                "Snowflake has no partitions: this is a leading DATE_TRUNC clustering key, which \
                 turns on billed Automatic Clustering; drop it to cluster by the key alone",
            ),
        })
    }
}

/// A Snowflake loader signed in with the configured login, each of which RIVET_SNOWFLAKE_ACCOUNT, _USER, _KEY and _ROLE overrides when set and not blank.
pub fn snowflake_login(
    from_env: &dyn Fn(EnvVar) -> Option<String>,
    account: &str,
    user: &str,
    private_key_path: &str,
    role: Option<&str>,
) -> SnowflakeLoader {
    let set = |var: EnvVar| from_env(var).filter(|v| !v.trim().is_empty());
    let pick = |var: EnvVar, configured: &str| set(var).unwrap_or_else(|| configured.to_string());
    let mut l = SnowflakeLoader::new(
        &pick(EnvVar::SnowflakeAccount, account),
        &pick(EnvVar::SnowflakeUser, user),
        &pick(EnvVar::SnowflakeKey, private_key_path),
    );
    l.role = set(EnvVar::SnowflakeRole).or_else(|| role.map(str::to_string));
    l
}

/// The refusal of a Snowflake database or schema the login cannot see.
pub fn missing_snowflake_place(
    found: Place,
    database: &str,
    schema: &str,
) -> Option<crate::load::Missing> {
    let (what, create) = match found {
        Place::Held => return None,
        Place::NoDatabase => (
            format!("database `{database}`"),
            format!("CREATE DATABASE {database}"),
        ),
        Place::NoSchema => (
            format!("schema `{database}.{schema}`"),
            format!("CREATE SCHEMA {database}.{schema}"),
        ),
    };
    Some(crate::load::Missing {
        code: crate::error::codes::LOAD_WAREHOUSE_REJECTED,
        text: format!(
            "Snowflake {what} is not visible to this login: it does not exist or the role \
             holds no privilege on it, so `rivet load` would fail its first statement; rivet \
             does not create databases or schemas. If it does not exist, create it (`{create}`); \
             if it exists, grant the role usage on it; then re-run `rivet check`"
        ),
    })
}

#[cfg(test)]
mod tests {
    use crate::host_env::EnvVar;
    use crate::load::TargetLoader;
    use crate::snowflake::{
        Place, SnowflakeLoader, build_alter_add_columns_sql, copy_files_clause, extract_count,
        extract_named, is_meta_column, missing_snowflake_place, quoted, quoted_table,
        staging_table,
    };
    use crate::types::target::{SfType, TargetColumnSpec, TargetStatus};

    /// Every spelling of text clashes with VARIANT in both directions, and nothing else does.
    #[test]
    fn text_and_variant_cannot_share_a_snowflake_column() {
        use crate::load::target::TypeClash::{JsonIntoText, TextIntoJson};
        use crate::load::target::Warehouse as _;
        let clash = |writes: SfType, held: SfType| {
            crate::snowflake::Snowflake.type_clash(&writes.into(), &held.into())
        };
        for text in [SfType::Text, SfType::LongText, SfType::Varchar] {
            assert_eq!(clash(text.clone(), SfType::Variant), Some(TextIntoJson));
            assert_eq!(clash(SfType::Variant, text), Some(JsonIntoText));
        }
        assert_eq!(clash(SfType::LongText, SfType::Text), None);
        assert_eq!(clash(SfType::Variant, SfType::Variant), None);
        assert_eq!(clash(SfType::Array, SfType::Variant), None);
        assert_eq!(clash(SfType::Text, SfType::Binary), None);
    }

    fn spec(name: &str, ty: SfType) -> TargetColumnSpec {
        TargetColumnSpec {
            column_name: name.to_string(),
            autoload_type: ty.clone().into(),
            target_type: ty.into(),
            status: TargetStatus::Ok,
            note: None,
            cast_sql: None,
            fill: None,
            read_from: None,
        }
    }

    #[test]
    fn copy_files_clause_lists_the_selected_files_relative_to_the_stage() {
        let clause = copy_files_clause(
            "gcs://bucket/exports/orders/",
            &[
                "gs://bucket/exports/orders/part-0.parquet".to_string(),
                "gs://bucket/exports/orders/snapshot/part-1.parquet".to_string(),
            ],
        )
        .unwrap();
        assert_eq!(
            clause, "FILES=('part-0.parquet', 'snapshot/part-1.parquet')",
            "each uri stripped to a stage-relative path across schemes; no PATTERN"
        );
        assert!(!clause.contains("PATTERN"));
        assert!(
            !clause.contains("gs://") && !clause.contains("gcs://"),
            "no absolute URI may leak into FILES=() — that doubles the stage prefix"
        );
        assert_eq!(
            copy_files_clause("gcs://b/p", &["gs://b/p/f.parquet".to_string()]).unwrap(),
            "FILES=('f.parquet')"
        );
        assert!(copy_files_clause("gcs://b/p/", &[]).is_err());
        let many: Vec<String> = (0..1001)
            .map(|i| format!("gs://b/p/f{i}.parquet"))
            .collect();
        assert!(copy_files_clause("gcs://b/p/", &many).is_err());
    }

    /// The Snowflake stops before any statement runs name their codes and stay refusals.
    #[test]
    fn each_snowflake_stop_before_the_copy_carries_its_code() {
        let specs = [col("id", SfType::NumberPs(38, 0))];
        let many: Vec<String> = (0..1001)
            .map(|i| format!("gs://b/p/f{i}.parquet"))
            .collect();
        let stand = Stand::scripted(&[]);
        let l = stand.loader();
        for (uris, code, exit) in [
            (Vec::new(), "RIVET_LOAD_EMPTY_RUN_UNSUPPORTED", 5),
            (many, "RIVET_LOAD_FILE_LIMIT_EXCEEDED", 1),
        ] {
            let e = l.materialize("t", &specs, &uris, None).unwrap_err();
            assert!(stand.sent().is_empty(), "{code}: {:?}", stand.sent());
            assert!(e.is::<crate::load::Refused>(), "{code}: {e:#}");
            assert_eq!(
                (
                    crate::error::error_code(&e),
                    crate::error::classify_exit(&e)
                ),
                (Some(code), exit)
            );
        }
        let e = copy_files_clause("gcs://b/p/", &[]).unwrap_err();
        assert_eq!(
            crate::error::error_code(&e),
            Some("RIVET_INTERNAL_LOAD_INVARIANT")
        );
    }

    #[test]
    fn variant_columns_are_parsed_scalars_pass_through() {
        let specs = [
            spec("id", SfType::NumberPs(38, 0)),
            spec("meta", SfType::Variant),
            spec("created", SfType::Date),
        ];
        let sel = SnowflakeLoader::build_copy_select(&specs);
        assert_eq!(sel, r#"$1:"id", PARSE_JSON($1:"meta"), $1:"created""#);
    }

    #[test]
    fn the_delete_flag_is_false_for_a_row_the_file_does_not_flag() {
        let specs = [
            spec("id", SfType::NumberPs(38, 0)),
            crate::load::cdc::flag_spec(&crate::snowflake::Snowflake),
        ];
        assert_eq!(
            SnowflakeLoader::build_copy_select(&specs),
            r#"$1:"id", COALESCE($1:"__is_deleted"::BOOLEAN, FALSE)"#
        );
    }

    /// Fix cell: a source's own `__is_deleted` keeps its type and its NULLs.
    #[test]
    fn a_source_column_named_like_the_delete_flag_is_read_as_it_is() {
        for ty in [SfType::NumberPs(1, 0), SfType::Boolean] {
            assert_eq!(
                SnowflakeLoader::build_copy_select(&[spec("__is_deleted", ty)]),
                r#"$1:"__is_deleted""#
            );
        }
    }

    #[test]
    fn schema_ddl_and_column_list_are_quoted_in_upper_case() {
        let specs = [
            spec("id", SfType::NumberPs(38, 0)),
            spec("meta", SfType::Variant),
        ];
        assert_eq!(
            SnowflakeLoader::build_schema_ddl(&specs),
            "  \"ID\" NUMBER(38,0),\n  \"META\" VARIANT"
        );
        assert_eq!(
            SnowflakeLoader::build_column_list(&specs),
            r#""ID", "META""#
        );
    }

    #[test]
    fn a_partition_expression_leads_the_clustering_key() {
        let mut l = SnowflakeLoader::new("acct", "rivet", "/key.p8");
        l.cluster_by = vec!["customer".into()];
        l.partition_expr = Some("DATE_TRUNC('DAY', created)".into());
        assert_eq!(
            SnowflakeLoader::cluster_clause(&l.cluster_keys()),
            " CLUSTER BY (DATE_TRUNC('DAY', created), \"CUSTOMER\")"
        );
        l.database = "DB".into();
        l.schema = "SC".into();
        let append = l
            .build_append_changelog_sql(
                "t",
                &[spec("id", SfType::Number)],
                &["gs://b/p/part-0.parquet".to_string()],
            )
            .unwrap();
        assert!(
            append.contains(
                "CREATE TABLE IF NOT EXISTS DB.SC.\"T__CHANGES\" (\n  \"__OP\" VARCHAR,\n  \"__POS\" VARCHAR,\n  \"__SEQ\" INTEGER,\n  \"ID\" NUMBER\n) CLUSTER BY (DATE_TRUNC('DAY', created), \"CUSTOMER\");"
            ),
            "the change log rivet creates takes the same key:\n{append}"
        );
        l.cluster_by.clear();
        assert_eq!(
            SnowflakeLoader::cluster_clause(&l.cluster_keys()),
            " CLUSTER BY (DATE_TRUNC('DAY', created))"
        );
        l.partition_expr = None;
        assert_eq!(SnowflakeLoader::cluster_clause(&l.cluster_keys()), "");
    }

    #[test]
    fn cluster_clause_wraps_key_in_parens_and_is_empty_when_unset() {
        assert_eq!(SnowflakeLoader::cluster_clause(&[]), "");
        assert_eq!(
            SnowflakeLoader::cluster_clause(&["created".to_string(), "customer".to_string()]),
            " CLUSTER BY (created, customer)"
        );
    }

    /// An existing change log must be reconciled by ADDING what it lacks, never by a replace.
    #[test]
    fn alter_add_columns_reconciles_an_existing_log_and_never_replaces_it() {
        let specs = vec![
            spec("__op", SfType::Varchar),
            spec(crate::enrich::COL_ROW_HASH, SfType::NumberPs(38, 0)),
        ];
        let sql = build_alter_add_columns_sql("DB.SC.\"T__CHANGES\"", &specs);
        assert!(
            sql.starts_with("ALTER TABLE DB.SC.\"T__CHANGES\""),
            "must ALTER the log in place; got: {sql}"
        );
        assert!(
            sql.contains("IF NOT EXISTS \"__OP\" VARCHAR")
                && sql.contains("IF NOT EXISTS \"_RIVET_ROW_HASH\" NUMBER(38,0)"),
            "every declared column is added idempotently; got: {sql}"
        );
        assert_eq!(
            sql,
            "ALTER TABLE DB.SC.\"T__CHANGES\" ADD COLUMN\n  IF NOT EXISTS \"__OP\" VARCHAR,\n  \
             IF NOT EXISTS \"_RIVET_ROW_HASH\" NUMBER(38,0);\n",
            "one ADD COLUMN, IF NOT EXISTS per column: the form Snowflake parses"
        );
        assert!(
            !sql.to_uppercase().contains("REPLACE") && !sql.to_uppercase().contains("DROP"),
            "reconciliation must never replace or drop — the log holds history \
             rivet does not own; got: {sql}"
        );
        assert_eq!(build_alter_add_columns_sql("DB.SC.\"T\"", &[]), "");
    }

    /// The reconciliation must actually be IN the append script.
    #[test]
    fn the_append_script_alters_between_the_create_and_the_copy() {
        let specs = vec![spec("id", SfType::Number), spec("__op", SfType::Varchar)];
        let mut l = SnowflakeLoader::new("acct", "rivet", "/key.p8");
        l.database = "DB".into();
        l.schema = "SC".into();
        let sql = l
            .build_append_changelog_sql("t", &specs, &["gs://b/p/part-0.parquet".to_string()])
            .unwrap();
        let create = sql
            .find("CREATE TABLE IF NOT EXISTS")
            .expect("create present");
        let alter = sql.find("ALTER TABLE DB.SC.\"T__CHANGES\"").expect(
            "the append script must reconcile an existing log — without this the COPY \
             names columns the table lacks and the load fails after the extract",
        );
        let copy = sql.find("COPY INTO").expect("copy present");
        assert!(
            create < alter && alter < copy,
            "order must be CREATE → ALTER → COPY; got:\n{sql}"
        );
    }

    #[test]
    fn is_meta_column_matches_only_cdc_meta() {
        assert!(is_meta_column("__op"));
        assert!(is_meta_column("__pos"));
        assert!(is_meta_column("__seq"));
        assert!(!is_meta_column("id"));
        assert!(!is_meta_column("__other"));
    }

    /// A reserved word is quoted as any name is, in the upper case Snowflake stores an unquoted one under, and a table already in quotes stays as written.
    #[test]
    fn a_name_is_quoted_in_the_case_an_unquoted_one_is_stored_under() {
        for (name, want) in [
            ("id", r#""ID""#),
            ("by", r#""BY""#),
            ("Unit_Price", r#""UNIT_PRICE""#),
        ] {
            assert_eq!(quoted(name), want);
        }
        for (fqtn, want) in [
            ("db.sc.orders", r#"db.sc."ORDERS""#),
            ("db.sc.order", r#"db.sc."ORDER""#),
            (r#""my.db".sc.T"#, r#""my.db".sc."T""#),
            (r#"db.sc."Kept""#, r#"db.sc."Kept""#),
        ] {
            assert_eq!(quoted_table(fqtn), want);
            assert_eq!(quoted_table(want), want, "quoting twice changes nothing");
        }
        assert_eq!(
            SnowflakeLoader::build_copy_select(&[spec("By", SfType::Varchar)]),
            r#"$1:"By""#,
            "a path into the file keeps the file's case"
        );
    }

    #[test]
    fn fqtn_qualifies_database_schema_table() {
        let mut l = SnowflakeLoader::new("acct", "rivet", "/key.p8");
        l.database = "DB".into();
        l.schema = "SC".into();
        assert_eq!(l.fqtn("orders"), "DB.SC.orders");
    }

    #[test]
    fn query_tag_carries_run_id_when_set_and_omits_it_otherwise() {
        let mut l = SnowflakeLoader::new("acct", "rivet", "/key.p8");
        assert_eq!(
            l.query_tag("Orders"),
            r#"{"managed_by":"rivet","rivet_op":"load","rivet_table":"Orders"}"#
        );
        l.run_id = Some("r-7".to_string());
        assert_eq!(
            l.query_tag("Orders"),
            r#"{"managed_by":"rivet","rivet_op":"load","rivet_table":"Orders","rivet_run":"r_7"}"#
        );
    }

    #[test]
    fn count_is_extracted_from_snow_json() {
        let v = serde_json::json!([
            [{"status": "ok"}],
            [{"ROWS_": 50}]
        ]);
        assert_eq!(extract_count(&v), Some(50));
    }

    #[test]
    fn cdc_before_and_after_counts_are_extracted_by_name() {
        let v = serde_json::json!([
            [{"status": "Statement executed successfully."}],
            [{"BEFORE_": 10}],
            [{"status": "rows loaded"}],
            [{"AFTER_": 35}]
        ]);
        assert_eq!(extract_named(&v, "BEFORE_"), Some(10));
        assert_eq!(extract_named(&v, "AFTER_"), Some(35));
        assert_eq!(extract_named(&v, "MISSING_"), None);
    }

    /// Both load scripts read a part through the inline format (never a named object another statement could have made), under a stage URL closed with one slash, and cast a binary column.
    #[test]
    fn both_scripts_read_parts_by_an_inline_format_under_a_closed_stage_url() {
        let format = "FILE_FORMAT=(TYPE=PARQUET BINARY_AS_TEXT=FALSE USE_LOGICAL_TYPE=TRUE)";
        let specs = [
            col("id", SfType::NumberPs(38, 0)),
            col("raw", SfType::Binary),
        ];
        let uris = ["gs://bkt/exports/orders/part-0.parquet".to_string()];
        for url in ["gcs://bkt/exports/orders", "gcs://bkt/exports/orders/"] {
            let mut l = adoption_loader();
            l.gcs_url = url.into();
            l.storage_integration = "RIVET_GCS".into();
            let scripts = [
                l.build_materialize_sql("orders", "orders__rivet_load_0", &specs, &uris)
                    .unwrap(),
                l.build_append_changelog_sql("orders", &specs, &uris)
                    .unwrap(),
            ];
            for sql in scripts {
                assert_eq!(sql.matches(format).count(), 2, "stage and COPY: {sql}");
                assert!(
                    !sql.contains("rivet_pq") && !sql.contains("CREATE FILE FORMAT"),
                    "{sql}"
                );
                assert!(sql.contains("URL='gcs://bkt/exports/orders/' "), "{sql}");
                assert!(sql.contains("FILES=('part-0.parquet')"), "{sql}");
                assert!(sql.contains("$1:\"raw\"::BINARY"), "{sql}");
                assert!(sql.contains("$1:\"id\","), "{sql}");
            }
        }
    }

    fn adoption_loader() -> SnowflakeLoader {
        let mut l = SnowflakeLoader::new("acct", "rivet", "/key.p8");
        l.warehouse = "WH".into();
        l.database = "DB".into();
        l.schema = "SC".into();
        l
    }

    fn col(name: &str, ty: SfType) -> TargetColumnSpec {
        TargetColumnSpec {
            column_name: name.into(),
            autoload_type: ty.clone().into(),
            target_type: ty.into(),
            status: TargetStatus::Ok,
            note: None,
            cast_sql: None,
            fill: None,
            read_from: None,
        }
    }

    /// The re-baseline probe selects a warehouse, like every other query here.
    #[test]
    fn the_rebaseline_probe_selects_a_warehouse_like_every_other_query() {
        let sql = adoption_loader().build_prior_changes_sql("orders");
        assert!(
            sql.contains("USE WAREHOUSE WH;"),
            "the probe must select a warehouse or it fails on a connection without a \
             default — every sibling query here does: {sql}"
        );
        assert!(
            sql.contains("(SELECT 1 FROM DB.SC.\"ORDERS__CHANGES\" LIMIT 1)"),
            "and it must ask the change log for any row, a baseline's too: {sql}"
        );
    }

    /// The JSON and text columns of every asked table come from one statement over base tables, and an answer of another shape is no answer.
    #[test]
    fn the_type_of_each_json_and_text_column_is_read_from_the_catalog() {
        use crate::types::target::SfType::{Text, Variant};
        let names = ["Orders__changes", "Orders"].map(String::from);
        let asked = |row: &str| {
            let there = Stand::scripted(&[("AS JSON_", 0, &answer(row), "")]);
            (there.loader().held_types(&names), there.sent())
        };
        let (held, sent) = asked(r#"{"TABLE_":"ORDERS","JSON_":"DOC,META","TEXT_":"NOTE"}"#);
        let held: Vec<_> = held
            .unwrap()
            .into_iter()
            .map(|h| (h.table, h.column, h.held))
            .collect();
        let of = |column: &str, ty| {
            (
                "Orders".to_string(),
                column.to_string(),
                crate::types::target::TargetType::from(ty),
            )
        };
        assert_eq!(
            held,
            [of("DOC", Variant), of("META", Variant), of("NOTE", Text)]
        );
        assert_eq!(sent.len(), 1, "{sent:?}");
        for part in [
            "DATA_TYPE = 'VARIANT'",
            "DATA_TYPE = 'TEXT'",
            "T.TABLE_TYPE = 'BASE TABLE'",
            "C.TABLE_NAME IN (UPPER('Orders__changes'), UPPER('Orders'))",
        ] {
            assert!(sent[0].contains(part), "{}", sent[0]);
        }
        let nulls = asked(r#"{"TABLE_":"ORDERS","JSON_":null,"TEXT_":""}"#).0;
        assert_eq!(nulls.unwrap(), []);
        for odd in [
            r#"{"TABLE_":"OTHER","JSON_":"A","TEXT_":""}"#,
            r#"{"N_":1}"#,
        ] {
            let refused = asked(odd).0.unwrap_err();
            let code = crate::error::error_code(&refused);
            assert_eq!(code, Some("RIVET_LOAD_WAREHOUSE_ANSWER_UNREADABLE"));
        }
    }

    #[test]
    fn object_kind_probe_reads_the_schema_catalog_with_uppercased_names() {
        let sql = adoption_loader().build_object_kind_sql("orders");
        assert!(sql.contains("USE WAREHOUSE WH;"), "{sql}");
        assert!(
            sql.contains(
                "FROM DB.INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = UPPER('SC') \
                 AND TABLE_NAME = UPPER('orders')"
            ),
            "{sql}"
        );
        assert!(sql.contains("AS KIND_"), "{sql}");
        assert!(
            !sql.contains("COUNT_IF"),
            "COUNT_IF over no rows is NULL on Snowflake, and a free name must read as 0: {sql}"
        );
    }

    /// A scripted Snowflake: answers each statement by the first rule whose text the statement holds, and logs every statement it was sent.
    struct Stand {
        inner: crate::snowflake_rest::stand::Stand,
    }

    /// A rule's block as the SQL API gives it: a result set typed by column, every cell as text.
    fn result_set(block: &serde_json::Value) -> serde_json::Value {
        let rows = block.as_array().cloned().unwrap_or_default();
        let names: Vec<String> = rows
            .first()
            .and_then(|r| r.as_object())
            .map(|o| o.keys().cloned().collect())
            .unwrap_or_default();
        let row_type: Vec<_> = names
            .iter()
            .map(|n| {
                let whole = rows.iter().all(|r| r[n].is_null() || r[n].is_u64());
                serde_json::json!({ "name": n, "type": if whole { "fixed" } else { "text" }, "scale": 0 })
            })
            .collect();
        let data: Vec<Vec<serde_json::Value>> = rows
            .iter()
            .map(|r| {
                names
                    .iter()
                    .map(|n| match &r[n] {
                        serde_json::Value::Null => serde_json::Value::Null,
                        serde_json::Value::String(t) => serde_json::Value::String(t.clone()),
                        other @ (serde_json::Value::Bool(_)
                        | serde_json::Value::Number(_)
                        | serde_json::Value::Array(_)
                        | serde_json::Value::Object(_)) => {
                            serde_json::Value::String(other.to_string())
                        }
                    })
                    .collect()
            })
            .collect();
        serde_json::json!({
            "resultSetMetaData": { "numRows": data.len(), "rowType": row_type,
                                   "partitionInfo": [{ "rowCount": data.len() }] },
            "data": data,
            "statementHandle": "block",
        })
    }

    impl Stand {
        /// Answer by `rules`: `(text the statement holds, exit code, the blocks one per statement, the error text)`.
        fn scripted(rules: &[(&str, i32, &str, &str)]) -> Self {
            let rules: Vec<(String, i32, serde_json::Value, String)> = rules
                .iter()
                .map(|(when, exit, out, err)| {
                    let blocks = if out.is_empty() {
                        serde_json::json!([])
                    } else {
                        serde_json::from_str(out).expect("the rule's blocks")
                    };
                    (when.to_string(), *exit, blocks, err.to_string())
                })
                .collect();
            let inner = crate::snowflake_rest::stand::Stand::start(move |req, _| {
                let refuse = |message: &str| {
                    let body = serde_json::json!({
                        "code": "000000", "sqlState": "XX000", "message": message
                    });
                    (422, body.to_string())
                };
                if req.method == "POST" {
                    let sql = req.statement().unwrap_or_default();
                    let Some((at, rule)) =
                        rules.iter().enumerate().find(|(_, r)| sql.contains(&r.0))
                    else {
                        return refuse("stand: no rule for this statement");
                    };
                    if rule.1 != 0 {
                        return refuse(&rule.3);
                    }
                    let handles: Vec<String> = (0..rule.2.as_array().map_or(0, Vec::len))
                        .map(|b| format!("h{at}_{b}"))
                        .collect();
                    let body = serde_json::json!({ "statementHandle": "parent", "statementHandles": handles });
                    return (200, body.to_string());
                }
                let handle = req.path.rsplit('/').next().unwrap_or_default();
                let (at, block) = handle
                    .strip_prefix('h')
                    .and_then(|h| h.split_once('_'))
                    .and_then(|(a, b)| Some((a.parse::<usize>().ok()?, b.parse::<usize>().ok()?)))
                    .expect("a handle of this stand");
                (200, result_set(&rules[at].2[block]).to_string())
            });
            Self { inner }
        }

        /// A loader of `DB.SC` that talks to this stand.
        fn loader(&self) -> SnowflakeLoader {
            let l = adoption_loader();
            l.api.set(self.inner.api()).expect("a fresh loader");
            l
        }

        /// Every statement the stand was sent, in order.
        fn sent(&self) -> Vec<String> {
            self.inner.statements()
        }
    }

    /// The staging table a script names after `prefix`, up to the next `;`, space or `(`.
    fn staging_in(sql: &str, prefix: &str) -> String {
        let at = sql
            .find(prefix)
            .unwrap_or_else(|| panic!("{prefix} in {sql}"));
        sql[at..]
            .split([';', ' ', '('])
            .next()
            .expect("a name")
            .to_string()
    }

    /// The current-state view is the statement the shared view builder spells, under the run's query tag.
    #[test]
    fn the_current_view_is_sent_as_the_shared_builder_spells_it() {
        let stand = Stand::scripted(&[("VIEW", 0, "[]", "")]);
        let l = stand.loader();
        let order =
            crate::load::cdc::CompactOrder::Cursor(crate::load::cdc::CursorKey::of("ts", &[]));
        l.create_current_view("orders", &["id"], &order).unwrap();
        let want = crate::load::cdc::inc_dedup_view_sql(
            l.warehouse(),
            &l.fqtn("orders"),
            &l.fqtn("orders__changes"),
            &["id"],
            &crate::load::cdc::CursorKey::of("ts", &[]),
        );
        let sent = stand.sent();
        assert_eq!(sent.len(), 1, "{sent:?}");
        assert!(sent[0].ends_with(&want), "{sent:?}");
    }

    /// A full load lands in a fresh staging table and clones it over the table only after the COPY and the count.
    #[test]
    fn a_full_load_swaps_in_only_a_counted_copy_and_drops_its_staging_table() {
        let specs = [col("id", SfType::NumberPs(38, 0))];
        let uris = ["gs://bkt/exports/orders/part-0.parquet".to_string()];
        let rows = |n: u64| format!(r#"[[{{"status":"ok"}}],[{{"ROWS_":{n}}}]]"#);
        let (two, three) = (rows(2), rows(3));
        type Case<'a> = (&'a str, i32, i32, Option<u64>, Option<&'a str>, bool);
        let cases: [Case<'_>; 5] = [
            (&two, 0, 0, Some(2), None, true),
            (&two, 0, 0, None, None, true),
            (
                &two,
                0,
                0,
                Some(3),
                Some("RIVET_LOAD_COUNT_MISMATCH"),
                false,
            ),
            (
                "",
                1,
                0,
                Some(2),
                Some("RIVET_LOAD_WAREHOUSE_REJECTED"),
                false,
            ),
            (
                &three,
                0,
                1,
                Some(3),
                Some("RIVET_LOAD_WAREHOUSE_REJECTED"),
                true,
            ),
        ];
        for (copy_out, copy_exit, clone_exit, expected, code, cloned) in cases {
            let stand = Stand::scripted(&[
                ("CLONE", clone_exit, "[]", "clone refused"),
                ("DROP TABLE IF EXISTS", 0, "[]", ""),
                (
                    "COPY INTO",
                    copy_exit,
                    copy_out,
                    "Error parsing the parquet file",
                ),
            ]);
            let mut l = stand.loader();
            l.gcs_url = "gcs://bkt/exports/orders/".into();
            l.storage_integration = "RIVET_GCS".into();
            let got = l.materialize("orders", &specs, &uris, expected);
            let sent = stand.sent();
            let case = format!("{copy_exit}/{clone_exit}/{expected:?}: {sent:#?}");
            let staging = staging_in(&sent[0], "DB.SC.\"ORDERS__RIVET_LOAD_");
            assert_eq!(
                staging.len(),
                "DB.SC.\"ORDERS__RIVET_LOAD_\"".len() + 16,
                "{case}"
            );
            assert!(
                sent[0].contains(&format!("CREATE TABLE {staging} (\n"))
                    && sent[0].contains(&format!("COPY INTO {staging} (\"ID\")"))
                    && sent[0].contains(&format!("SELECT COUNT(*) AS ROWS_ FROM {staging};")),
                "{case}"
            );
            assert!(
                sent.iter().filter(|q| !q.contains(" CLONE ")).all(|q| !q
                    .contains("OR REPLACE TABLE")
                    && !q.contains("TRUNCATE")
                    && !q.contains("DROP TABLE DB.SC.\"ORDERS\";")
                    && !q.contains("COPY INTO DB.SC.\"ORDERS\" ")),
                "no statement but the clone writes the table: {case}"
            );
            assert_eq!(sent.iter().any(|q| q.contains(" CLONE ")), cloned, "{case}");
            if cloned {
                assert_eq!(
                    sent[1],
                    format!(
                        "ALTER SESSION SET QUERY_TAG = '{}';\n\
                         CREATE OR REPLACE TABLE DB.SC.\"ORDERS\" CLONE {staging} COPY GRANTS;\n\
                         DROP TABLE {staging};",
                        l.query_tag("orders")
                    ),
                    "{case}"
                );
            }
            match code {
                None => {
                    assert_eq!(got.unwrap(), 2, "{case}");
                    assert_eq!(sent.len(), 2, "{case}");
                }
                Some(code) => {
                    let e = got.unwrap_err();
                    assert_eq!(crate::error::error_code(&e), Some(code), "{case}: {e:#}");
                    assert_eq!(
                        sent.last().unwrap(),
                        &format!("DROP TABLE IF EXISTS {staging};"),
                        "{case}"
                    );
                }
            }
        }
    }

    /// Every full load lands in a staging table no earlier load named.
    #[test]
    fn each_full_load_names_its_own_staging_table() {
        let names: std::collections::HashSet<String> =
            (0..64).map(|_| staging_table("orders")).collect();
        assert_eq!(names.len(), 64);
        assert!(names.iter().all(|n| n.starts_with("orders__rivet_load_")
            && n.len() == "orders__rivet_load_".len() + 16
            && crate::load::is_safe_load_ident(n)));
    }

    /// What Snowflake's catalog answers for a name.
    fn answer(row: &str) -> String {
        format!(r#"[[{{"status":"ok"}}],[{{"status":"ok"}}],[{row}]]"#)
    }

    /// What an old CLI printed for a table that is not there: an 80-column box, the text wrapped by words.
    const BOXED_MISSING: &str = "╭─ Error ──────────────────────────────────────────────────────────────────────╮\n\
        │ 002003 (42S02): SQL compilation error:                                       │\n\
        │ Object 'DB.SC.\"SF_PROBE_WRAP_AAAAAAAAAA__CHANGES\"' does not                    │\n\
        │ exist or not authorized.                                                     │\n\
        ╰──────────────────────────────────────────────────────────────────────────────╯\n";

    /// The kind of an object is its catalog code, a free name is absent, and an answer without the code is an error.
    #[test]
    fn the_object_kind_is_read_from_the_catalog_answer() {
        for (row, want) in [
            (r#"{"KIND_":0}"#, crate::load::ObjectKind::Absent),
            (r#"{"KIND_":1}"#, crate::load::ObjectKind::Table),
            (r#"{"KIND_":2}"#, crate::load::ObjectKind::View),
            (r#"{"KIND_":4}"#, crate::load::ObjectKind::Other),
        ] {
            let stand = Stand::scripted(&[("INFORMATION_SCHEMA.TABLES", 0, &answer(row), "")]);
            assert_eq!(stand.loader().object_kind("orders").unwrap(), want, "{row}");
            assert_eq!(stand.sent().len(), 1);
        }
        let stand = Stand::scripted(&[(
            "INFORMATION_SCHEMA.TABLES",
            0,
            &answer(r#"{"KIND_":null}"#),
            "",
        )]);
        let err = stand.loader().object_kind("orders").unwrap_err();
        assert!(
            format!("{err:#}").contains("KIND_ was not in the answer"),
            "{err:#}"
        );
        let stand = Stand::scripted(&[("INFORMATION_SCHEMA.TABLES", 1, "", "denied")]);
        assert!(stand.loader().object_kind("orders").is_err());
    }

    /// A database and schema are read from `SHOW`, listed by exact upper-cased name, database first.
    #[test]
    fn the_place_is_read_from_show_by_exact_name() {
        let listed = |name: &str| format!(r#"[[{{"name":"{name}"}}]]"#);
        let both = Stand::scripted(&[
            ("SHOW DATABASES", 0, &listed("D"), ""),
            ("SHOW SCHEMAS", 0, &listed("S"), ""),
        ]);
        assert_eq!(both.loader().place("d", "s").unwrap(), Place::Held);
        assert_eq!(
            both.sent(),
            vec![
                "SHOW DATABASES LIKE 'D'".to_string(),
                "SHOW SCHEMAS LIKE 'S' IN DATABASE \"D\"".to_string()
            ]
        );
        let no_database = Stand::scripted(&[("SHOW DATABASES", 0, "[[]]", "")]);
        assert_eq!(
            no_database.loader().place("d", "s").unwrap(),
            Place::NoDatabase
        );
        assert_eq!(no_database.sent().len(), 1);
        let no_schema = Stand::scripted(&[
            ("SHOW DATABASES", 0, &listed("D"), ""),
            ("SHOW SCHEMAS", 0, "[[]]", ""),
        ]);
        assert_eq!(no_schema.loader().place("d", "s").unwrap(), Place::NoSchema);
    }

    /// A name that only matches the `LIKE` pattern through `_` is not the place.
    #[test]
    fn a_like_wildcard_match_is_not_the_place() {
        let stand = Stand::scripted(&[("SHOW DATABASES", 0, r#"[[{"name":"RIVETXDB"}]]"#, "")]);
        assert_eq!(
            stand.loader().place("rivet_db", "s").unwrap(),
            Place::NoDatabase
        );
    }

    /// A refusal of `SHOW` is an error to the probe, never a missing place.
    #[test]
    fn a_show_the_login_cannot_run_is_an_error_not_a_missing_place() {
        let stand = Stand::scripted(&[("SHOW DATABASES", 1, "", "denied")]);
        assert!(stand.loader().place("d", "s").is_err());
    }

    /// Whether a change log holds prior changes is asked of the catalog first.
    #[test]
    fn a_missing_change_log_is_the_first_cycle_by_the_catalog_not_by_an_error_text() {
        let absent = Stand::scripted(&[
            (
                "INFORMATION_SCHEMA.TABLES",
                0,
                &answer(r#"{"KIND_":0}"#),
                "",
            ),
            ("PROBE_", 1, "", BOXED_MISSING),
        ]);
        assert!(
            !BOXED_MISSING.contains("does not exist or"),
            "the box splits the phrase"
        );
        assert!(!absent.loader().changes_has_prior_changes("orders").unwrap());
        let sent = absent.sent();
        assert_eq!(sent.len(), 1, "the log is not selected from: {sent:?}");
        assert!(
            sent[0].contains("TABLE_NAME = UPPER('orders__changes')"),
            "{}",
            sent[0]
        );

        for (probe, want) in [(1, true), (0, false)] {
            let there = Stand::scripted(&[
                (
                    "INFORMATION_SCHEMA.TABLES",
                    0,
                    &answer(r#"{"KIND_":1}"#),
                    "",
                ),
                (
                    "PROBE_",
                    0,
                    &answer(&format!(r#"{{"PROBE_":{probe}}}"#)),
                    "",
                ),
            ]);
            assert_eq!(
                there.loader().changes_has_prior_changes("orders").unwrap(),
                want
            );
            assert_eq!(there.sent().len(), 2);
        }

        let unreadable = Stand::scripted(&[
            (
                "INFORMATION_SCHEMA.TABLES",
                0,
                &answer(r#"{"KIND_":1}"#),
                "",
            ),
            ("PROBE_", 1, "", BOXED_MISSING),
        ]);
        assert!(
            unreadable
                .loader()
                .changes_has_prior_changes("orders")
                .is_err()
        );
        let drifted = Stand::scripted(&[
            (
                "INFORMATION_SCHEMA.TABLES",
                0,
                &answer(r#"{"KIND_":1}"#),
                "",
            ),
            ("PROBE_", 0, &answer(r#"{"OTHER_":1}"#), ""),
        ]);
        let err = drifted
            .loader()
            .changes_has_prior_changes("orders")
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("PROBE_ was not in the answer"),
            "{err:#}"
        );
    }

    /// The column overlap and the row count are the catalog's and the table's own numbers.
    #[test]
    fn the_column_overlap_and_the_row_count_are_read_by_name() {
        let stand = Stand::scripted(&[
            (
                "INFORMATION_SCHEMA.COLUMNS",
                0,
                &answer(r#"{"TOTAL_":5,"MATCHED_":3}"#),
                "",
            ),
            ("AS N_", 0, &answer(r#"{"N_":42}"#), ""),
        ]);
        let l = stand.loader();
        assert_eq!(
            l.column_overlap("orders", &["Id", "amount"]).unwrap(),
            (5, 3)
        );
        assert_eq!(l.row_count("orders").unwrap(), 42);
        assert_eq!(l.fqtn("orders"), "DB.SC.orders");
        let sent = stand.sent();
        assert!(sent[0].contains("IN ('id', 'amount')"), "{}", sent[0]);
        assert!(sent[1].contains("FROM DB.SC.\"ORDERS\";"), "{}", sent[1]);
        let none = Stand::scripted(&[(
            "INFORMATION_SCHEMA.COLUMNS",
            0,
            &answer(r#"{"TOTAL_":0,"MATCHED_":0}"#),
            "",
        )]);
        assert_eq!(
            none.loader().column_overlap("absent", &["id"]).unwrap(),
            (0, 0)
        );
    }

    /// The rows an append added are the post-append count less the pre-append count, both read by name.
    #[test]
    fn an_append_reports_the_rows_it_added_from_the_two_counts() {
        let specs = vec![spec("id", SfType::Number), spec("__op", SfType::Varchar)];
        let uris = ["gs://b/p/part-0.parquet".to_string()];
        let stand =
            Stand::scripted(&[("BEFORE_", 0, &answer(r#"{"BEFORE_":10,"AFTER_":14}"#), "")]);
        assert_eq!(
            stand
                .loader()
                .append_changelog("t", &specs, &uris, &[], None)
                .unwrap(),
            4
        );
        let both = answer(r#"{"BEFORE_":10,"AFTER_":14}"#);
        let over = Stand::scripted(&[("SET __seq", 0, "[]", ""), ("BEFORE_", 0, &both, "")]);
        let loader = over.loader();
        let landed = loader.append_changelog("t", &specs, &uris, &[], Some(7));
        assert_eq!(landed.unwrap(), 4);
        let sent = over.sent();
        let held = "UPDATE DB.SC.\"T__CHANGES\" SET __seq = -9223372036854775800 + COALESCE(__seq, 0) WHERE __seq IS NULL OR __seq > 0;";
        assert!(sent[0].contains(held), "{}", sent[0]);
        assert!(sent[1].contains("BEFORE_"), "{}", sent[1]);
        let lost = Stand::scripted(&[("BEFORE_", 0, &answer(r#"{"BEFORE_":14,"AFTER_":10}"#), "")]);
        let err = lost
            .loader()
            .append_changelog("t", &specs, &uris, &[], None)
            .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_LOAD_COUNT_MISMATCH", 3);
        let unread = Stand::scripted(&[("BEFORE_", 0, &answer(r#"{"AFTER_":10}"#), "")]);
        let err = unread
            .loader()
            .append_changelog("t", &specs, &uris, &[], None)
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("pre-append count (BEFORE_)"),
            "{err:#}"
        );
    }

    /// Adopting a table and creating a view each send their statement, and a refusal comes back.
    #[test]
    fn adoption_and_a_view_send_their_statements_and_surface_a_refusal() {
        let stand = Stand::scripted(&[
            ("RENAME TO", 0, "", ""),
            ("CREATE OR REPLACE VIEW", 0, "", ""),
        ]);
        let l = stand.loader();
        l.adopt_as_changelog("orders").unwrap();
        l.create_view("orders", "CREATE OR REPLACE VIEW DB.SC.\"V\" AS SELECT 1")
            .unwrap();
        let sent = stand.sent();
        assert!(
            sent[0].contains("ALTER TABLE DB.SC.\"ORDERS\" RENAME TO DB.SC.\"ORDERS__CHANGES\";"),
            "{}",
            sent[0]
        );
        assert!(
            sent[1].starts_with("ALTER SESSION SET QUERY_TAG = '"),
            "{}",
            sent[1]
        );
        assert!(
            sent[1].ends_with("CREATE OR REPLACE VIEW DB.SC.\"V\" AS SELECT 1"),
            "{}",
            sent[1]
        );
        let refused = Stand::scripted(&[
            ("RENAME TO", 1, "", "denied"),
            ("CREATE OR REPLACE VIEW", 1, "", "denied"),
        ]);
        assert!(refused.loader().adopt_as_changelog("orders").is_err());
        assert!(
            refused
                .loader()
                .create_view("orders", "CREATE OR REPLACE VIEW v AS SELECT 1")
                .is_err()
        );
    }

    /// The column names are asked of a base table alone and read from every row of the answer.
    #[test]
    fn the_columns_of_a_table_are_read_by_name() {
        let answer = r#"[[{"COLUMN_": "ID"}, {"COLUMN_": "V"}]]"#;
        let stand = Stand::scripted(&[("AS COLUMN_", 0, answer, "")]);
        let loader = stand.loader();
        assert_eq!(loader.column_names("orders").unwrap(), ["ID", "V"]);
        assert!(loader.same_column("ID", "id") && !loader.same_column("ID", "V"));
        let sql = loader.build_column_names_sql("orders");
        for part in [
            "C.TABLE_SCHEMA = UPPER('SC') AND C.TABLE_NAME = UPPER('orders')",
            "T.TABLE_TYPE = 'BASE TABLE'",
        ] {
            assert!(sql.contains(part), "{sql}");
        }
    }

    #[test]
    fn column_overlap_probe_lowercases_the_export_names() {
        let sql = adoption_loader().build_column_overlap_sql("orders", &["Id", "amount"]);
        assert!(
            sql.contains(
                "COUNT(CASE WHEN LOWER(COLUMN_NAME) IN ('id', 'amount') THEN 1 END) AS MATCHED_"
            ),
            "{sql}"
        );
        assert!(sql.contains("COUNT(*) AS TOTAL_"), "{sql}");
    }

    #[test]
    fn adoption_renames_the_table_and_adds_the_meta_columns() {
        let sql = adoption_loader().build_adoption_sql("orders");
        assert!(
            sql.contains("ALTER TABLE DB.SC.\"ORDERS\" RENAME TO DB.SC.\"ORDERS__CHANGES\";"),
            "{sql}"
        );
        assert!(
            sql.contains("ALTER TABLE DB.SC.\"ORDERS__CHANGES\""),
            "{sql}"
        );
        for col in [
            r#""__OP" VARCHAR"#,
            r#""__POS" VARCHAR"#,
            r#""__SEQ" INTEGER"#,
        ] {
            assert!(sql.contains(col), "{sql}");
        }
        assert!(!sql.contains("SELECT"), "no query reads the table: {sql}");
    }

    #[test]
    #[ignore = "live: requires RIVET_SNOWFLAKE_ACCOUNT, RIVET_SNOWFLAKE_USER and RIVET_SNOWFLAKE_KEY"]
    fn snowflake_live_adopts_a_full_load_table_as_the_changelog_baseline() {
        let (Ok(account), Ok(user), Ok(key)) = (
            crate::host_env::EnvVar::SnowflakeAccount.var(),
            crate::host_env::EnvVar::SnowflakeUser.var(),
            crate::host_env::EnvVar::SnowflakeKey.var(),
        ) else {
            return crate::skip_log::skip_live(
                "RIVET_SNOWFLAKE_ACCOUNT, RIVET_SNOWFLAKE_USER or RIVET_SNOWFLAKE_KEY unset",
            );
        };
        let env = |k: EnvVar, d: &str| k.var().unwrap_or_else(|_| d.to_string());
        let mut loader = SnowflakeLoader::new(&account, &user, &key);
        loader.warehouse = env(EnvVar::SfTestWarehouse, "RIVET_LOAD_TEST");
        loader.database = env(EnvVar::SfTestDatabase, "RIVET_LOAD_TEST");
        loader.schema = env(EnvVar::SfTestSchema, "PUBLIC");
        let table = format!("RIVET_SF_LIVE_ADOPT_{}", std::process::id());
        let changes = format!("{table}__changes");
        let (fq, changes_fq) = (loader.fqtn(&table), loader.fqtn(&changes));

        loader
            .run_sql(&format!(
                "USE WAREHOUSE {};\nCREATE OR REPLACE TABLE {fq} AS \
                 SELECT column1 AS id, 'v' || column1 AS v FROM VALUES (1), (2), (3);",
                loader.warehouse
            ))
            .expect("fixture table");
        let specs = [col("id", SfType::Number), col("v", SfType::Varchar)];
        let adopted = crate::load::adopt_full_load_table(
            &crate::load::Append {
                loader: &loader,
                table: &table,
                specs: &specs,
                uris: &[],
                pk: &[],
                expected_delta: None,
                ownership: crate::load::Ownership::Own,
                outranks_held: false,
                renames: &Default::default(),
            },
            false,
        );
        let view_sql = crate::load::cdc::inc_dedup_view_sql(
            &crate::snowflake::Snowflake,
            &fq,
            &changes_fq,
            &["id"],
            &crate::load::cdc::CursorKey::of("id", &specs),
        );
        let view = adopted
            .as_ref()
            .ok()
            .map(|_| loader.create_view(&table, &view_sql));
        let kind = loader.object_kind(&table);
        let copied = loader.row_count(&changes);
        let viewed = loader.row_count(&table);
        for drop in [
            format!("DROP VIEW IF EXISTS {fq};"),
            format!("DROP TABLE IF EXISTS {fq};"),
            format!("DROP TABLE IF EXISTS {changes_fq};"),
        ] {
            let _ = loader.run_sql(&drop);
        }

        assert_eq!(adopted.unwrap(), Some(3));
        view.unwrap().unwrap();
        assert_eq!(kind.unwrap(), crate::load::ObjectKind::View);
        assert_eq!(copied.unwrap(), 3);
        assert_eq!(viewed.unwrap(), 3);
    }

    fn compact_specs(flag: bool) -> Vec<TargetColumnSpec> {
        let mut specs = vec![
            col("id", SfType::Number),
            col("v", SfType::Varchar),
            col("__op", SfType::Varchar),
            col("__pos", SfType::Varchar),
        ];
        if flag {
            specs.push(col("__is_deleted", SfType::Boolean));
        }
        specs
    }

    fn base_buffer_loader() -> SnowflakeLoader {
        let mut l = adoption_loader();
        l.layout = crate::load::plan::CdcLayout::BaseAndBuffer;
        l
    }

    fn order() -> crate::load::cdc::CompactOrder {
        crate::load::cdc::CompactOrder::Cdc(crate::config::SourceType::Mysql)
    }

    fn pos(sql: &str, needle: &str) -> usize {
        sql.find(needle)
            .unwrap_or_else(|| panic!("`{needle}` missing from:\n{sql}"))
    }

    /// The buffer is renamed, replaced into the base inside one transaction, and dropped only after the COMMIT.
    #[test]
    fn the_compact_script_renames_then_replaces_then_drops_after_the_commit() {
        let l = base_buffer_loader();
        let sql = l.build_compact_sql(
            "orders",
            &compact_specs(true),
            &["id".into()],
            &order(),
            true,
            false,
        );
        let steps = [
            pos(&sql, "USE WAREHOUSE WH;"),
            pos(
                &sql,
                "ALTER TABLE DB.SC.\"ORDERS__CHANGES\" RENAME TO DB.SC.\"ORDERS__CHANGES__MERGING\";",
            ),
            pos(
                &sql,
                "SELECT COUNT(*) AS CHANGES_ FROM DB.SC.\"ORDERS__CHANGES__MERGING\";",
            ),
            pos(&sql, "BEGIN;"),
            pos(&sql, "DELETE FROM DB.SC.\"ORDERS\" USING"),
            pos(&sql, "INSERT INTO DB.SC.\"ORDERS\""),
            pos(&sql, "UPDATE DB.SC.\"ORDERS\" SET \"__IS_DELETED\" = TRUE"),
            pos(&sql, "COMMIT;"),
            pos(&sql, "DROP TABLE DB.SC.\"ORDERS__CHANGES__MERGING\";"),
        ];
        assert!(steps.windows(2).all(|w| w[0] < w[1]), "{sql}");
        assert!(sql.contains(r#""rivet_op":"compact""#), "{sql}");
        assert!(
            !sql.contains("RECOVERED_"),
            "no leftover, no recovery: {sql}"
        );
        assert!(!sql.contains("MERGE"), "{sql}");
    }

    /// A leftover `__merging` table is merged and dropped before this run's buffer is renamed onto the same name.
    #[test]
    fn a_leftover_merging_table_is_merged_and_dropped_before_the_buffer_is_renamed() {
        let l = base_buffer_loader();
        let sql = l.build_compact_sql(
            "orders",
            &compact_specs(true),
            &["id".into()],
            &order(),
            true,
            true,
        );
        let recovered = pos(
            &sql,
            "SELECT COUNT(*) AS RECOVERED_ FROM DB.SC.\"ORDERS__CHANGES__MERGING\";",
        );
        let first_drop = pos(&sql, "DROP TABLE DB.SC.\"ORDERS__CHANGES__MERGING\";");
        let rename = pos(&sql, "RENAME TO DB.SC.\"ORDERS__CHANGES__MERGING\";");
        let first_commit = pos(&sql, "COMMIT;");
        assert!(
            recovered < first_commit && first_commit < first_drop && first_drop < rename,
            "{sql}"
        );
        assert_eq!(sql.matches("BEGIN;").count(), 2, "{sql}");
        assert_eq!(sql.matches("DROP TABLE").count(), 2, "{sql}");

        let only = l.build_compact_sql(
            "orders",
            &compact_specs(true),
            &["id".into()],
            &order(),
            false,
            true,
        );
        assert!(!only.contains("RENAME"), "{only}");
        assert_eq!(only.matches("BEGIN;").count(), 1, "{only}");
    }

    /// The base is reconciled to the data columns before the replace names them, and a base without the flag column never names it.
    #[test]
    fn the_compact_script_adds_new_columns_first_and_names_no_flag_without_one() {
        let l = base_buffer_loader();
        let sql = l.build_compact_sql(
            "orders",
            &compact_specs(false),
            &["id".into()],
            &order(),
            true,
            false,
        );
        let alter = pos(
            &sql,
            "ALTER TABLE DB.SC.\"ORDERS\" ADD COLUMN\n  IF NOT EXISTS \"ID\"",
        );
        assert!(alter < pos(&sql, "BEGIN;"), "{sql}");
        assert!(!sql.to_lowercase().contains("__is_deleted"), "{sql}");
        assert!(!sql.contains("UPDATE"), "{sql}");
    }

    /// A buffer is disposable under a base and buffer.
    #[test]
    fn the_buffer_is_transient_only_under_a_base_and_buffer() {
        let specs = compact_specs(false);
        let pk = vec!["id".to_string()];
        let mut buffer = base_buffer_loader();
        buffer.cluster_by = vec!["id".into()];
        let sql = buffer.build_flag_absent_sql("orders", &specs, &pk);
        assert!(
            sql.contains("CREATE TRANSIENT TABLE IF NOT EXISTS DB.SC.\"ORDERS__CHANGES\"")
                && sql.contains("DATA_RETENTION_TIME_IN_DAYS = 0;"),
            "{sql}"
        );
        assert!(!sql.contains("CLUSTER BY"), "{sql}");

        let mut log = adoption_loader();
        log.cluster_by = vec!["id".into()];
        let sql = log.build_flag_absent_sql("orders", &specs, &pk);
        assert!(
            sql.contains("CREATE TABLE IF NOT EXISTS DB.SC.\"ORDERS__CHANGES\"")
                && !sql.contains("TRANSIENT")
                && !sql.contains("DATA_RETENTION"),
            "{sql}"
        );
        assert!(sql.contains("CLUSTER BY"), "{sql}");
    }

    /// The tombstone insert names the data columns only: never the log position, the meta columns or the delete flag.
    #[test]
    fn the_tombstone_insert_names_data_columns_only() {
        let pk = vec!["id".to_string()];
        let sql = base_buffer_loader().build_flag_absent_sql("orders", &compact_specs(true), &pk);
        let insert = sql
            .lines()
            .skip_while(|l| !l.starts_with("INSERT INTO"))
            .take(2)
            .collect::<Vec<_>>()
            .join("\n");
        assert_eq!(
            insert,
            "INSERT INTO DB.SC.\"ORDERS__CHANGES\" (\"ID\", \"V\", \"__OP\")\n\
             SELECT __rivet_t.\"ID\", __rivet_t.\"V\", 'delete'",
            "{sql}"
        );
    }

    /// No buffer and no leftover is a result: no script is sent, only the two catalog probes.
    #[test]
    fn compacting_nothing_sends_no_script() {
        let stand = Stand::scripted(&[(
            "INFORMATION_SCHEMA.TABLES",
            0,
            &answer(r#"{"KIND_":0}"#),
            "",
        )]);
        let report = stand
            .loader()
            .compact("orders", &compact_specs(true), &["id".into()], order())
            .unwrap();
        assert!(!report.had_buffer && report.changes_rows == 0 && report.merge_jobs == 0);
        let sent = stand.sent();
        assert_eq!(sent.len(), 2, "{sent:?}");
        assert!(
            sent.iter().all(|s| s.contains("INFORMATION_SCHEMA.TABLES")),
            "{sent:?}"
        );
    }

    /// The counts are read by name from the script's answer, and an empty buffer is zero merge jobs.
    #[test]
    fn a_compaction_reads_its_counts_by_name() {
        let table = answer(r#"{"KIND_":1}"#);
        let absent = answer(r#"{"KIND_":0}"#);
        let stand = Stand::scripted(&[
            ("UPPER('orders__changes__merging')", 0, &absent, ""),
            ("UPPER('orders__changes')", 0, &table, ""),
            (
                "RENAME TO",
                0,
                r#"[[{"CHANGES_":7}],[{"number of rows inserted":3}]]"#,
                "",
            ),
        ]);
        let report = stand
            .loader()
            .compact("orders", &compact_specs(true), &["id".into()], order())
            .unwrap();
        assert_eq!(
            (report.changes_rows, report.merge_jobs, report.had_buffer),
            (7, 1, true)
        );
        let sent = stand.sent();
        assert_eq!(sent.len(), 3, "two probes and ONE script: {sent:?}");

        let stand = Stand::scripted(&[
            ("UPPER('orders__changes__merging')", 0, &absent, ""),
            ("UPPER('orders__changes')", 0, &table, ""),
            ("RENAME TO", 0, r#"[[{"CHANGES_":0}]]"#, ""),
        ]);
        let report = stand
            .loader()
            .compact("orders", &compact_specs(true), &["id".into()], order())
            .unwrap();
        assert_eq!((report.changes_rows, report.merge_jobs), (0, 0));
    }

    /// A leftover from an interrupted compaction is merged, and reported as recovered.
    #[test]
    fn a_leftover_is_recovered_by_the_next_compaction() {
        let table = answer(r#"{"KIND_":1}"#);
        let absent = answer(r#"{"KIND_":0}"#);
        let stand = Stand::scripted(&[
            ("UPPER('orders__changes__merging')", 0, &table, ""),
            ("UPPER('orders__changes')", 0, &absent, ""),
            ("RECOVERED_", 0, r#"[[{"RECOVERED_":4}]]"#, ""),
        ]);
        let report = stand
            .loader()
            .compact("orders", &compact_specs(true), &["id".into()], order())
            .unwrap();
        assert_eq!(
            (report.changes_rows, report.merge_jobs, report.had_buffer),
            (4, 1, true)
        );
        assert_eq!(stand.sent().len(), 3);
        let script = &stand.sent()[2];
        assert!(!script.contains("RENAME"), "{script}");
    }

    /// A view or an external table where the buffer should be is refused with its code, before any script.
    #[test]
    fn a_buffer_that_is_not_a_table_is_refused_before_any_statement_that_writes() {
        let stand = Stand::scripted(&[
            (
                "UPPER('orders__changes__merging')",
                0,
                &answer(r#"{"KIND_":0}"#),
                "",
            ),
            ("UPPER('orders__changes')", 0, &answer(r#"{"KIND_":2}"#), ""),
        ]);
        let err = stand
            .loader()
            .compact("orders", &compact_specs(true), &["id".into()], order())
            .unwrap_err();
        let text = format!("{err:#}");
        assert!(
            text.contains("is not a table") && text.contains("nothing was merged"),
            "{text}"
        );
        assert_eq!(
            stand.sent().len(),
            1,
            "the first non-table stops the probes"
        );
    }

    /// The re-baseline tombstones are counted around the insert, by name.
    #[test]
    fn the_tombstones_are_the_buffer_growth_around_the_insert() {
        let stand = Stand::scripted(&[(
            "BEFORE_",
            0,
            r#"[[{"BEFORE_":2}],[{"number of rows inserted":5}],[{"AFTER_":7}]]"#,
            "",
        )]);
        let n = stand
            .loader()
            .flag_absent_from_buffer("orders", &compact_specs(true), &["id".into()])
            .unwrap();
        assert_eq!(n, 5);
    }

    #[test]
    #[ignore = "live: requires RIVET_SNOWFLAKE_ACCOUNT, RIVET_SNOWFLAKE_USER and RIVET_SNOWFLAKE_KEY"]
    fn snowflake_live_a_multi_statement_request_is_one_transaction_and_a_failure_stops_the_rest() {
        let (Ok(account), Ok(user), Ok(key)) = (
            crate::host_env::EnvVar::SnowflakeAccount.var(),
            crate::host_env::EnvVar::SnowflakeUser.var(),
            crate::host_env::EnvVar::SnowflakeKey.var(),
        ) else {
            return crate::skip_log::skip_live(
                "RIVET_SNOWFLAKE_ACCOUNT, RIVET_SNOWFLAKE_USER or RIVET_SNOWFLAKE_KEY unset",
            );
        };
        let env = |k: EnvVar, d: &str| k.var().unwrap_or_else(|_| d.to_string());
        let make = || {
            let mut l = SnowflakeLoader::new(&account, &user, &key);
            l.warehouse = env(EnvVar::SfTestWarehouse, "RIVET_LOAD_TEST");
            l.database = env(EnvVar::SfTestDatabase, "RIVET_LOAD_TEST");
            l.schema = env(EnvVar::SfTestSchema, "PUBLIC");
            l
        };
        let (writer, reader) = (make(), make());
        let table = format!("RIVET_SF_LIVE_TXN_{}", std::process::id());
        let fq = writer.fqtn(&table);
        let wh = &writer.warehouse;
        let ids = |l: &SnowflakeLoader| -> Vec<u64> {
            let v = l
                .run_sql(&format!(
                    "USE WAREHOUSE {wh};\nSELECT id AS ID_ FROM {fq} ORDER BY id;"
                ))
                .expect("a second session reads the table");
            let rows = v
                .as_array()
                .and_then(|b| b.last())
                .and_then(|b| b.as_array());
            rows.expect("a result block")
                .iter()
                .map(|r| r["ID_"].as_u64().expect("an integer id"))
                .collect()
        };

        writer
            .run_sql(&format!(
                "USE WAREHOUSE {wh};\nCREATE OR REPLACE TABLE {fq} (id NUMBER(38,0) NOT NULL);"
            ))
            .expect("fixture table");
        let committed = writer.run_sql(&format!(
            "USE WAREHOUSE {wh};\nBEGIN;\nINSERT INTO {fq} VALUES (1);\nINSERT INTO {fq} VALUES (2);\nCOMMIT;"
        ));
        let after_commit = ids(&reader);
        let failed = writer.run_sql(&format!(
            "USE WAREHOUSE {wh};\nBEGIN;\nINSERT INTO {fq} VALUES (3);\n\
             INSERT INTO {fq} VALUES ('not a number');\nINSERT INTO {fq} VALUES (4);\nCOMMIT;"
        ));
        let after_failure = ids(&reader);
        let _ = writer.run_sql(&format!("DROP TABLE IF EXISTS {fq};"));

        committed.expect("BEGIN .. COMMIT in one request");
        assert_eq!(
            after_commit,
            vec![1, 2],
            "a committed request is visible to a second session"
        );
        assert!(failed.is_err(), "the failing statement fails the request");
        assert_eq!(
            after_failure,
            vec![1, 2],
            "a failing statement leaves the open transaction uncommitted and runs nothing after it"
        );
    }

    /// The refusal `check` raises for a missing place carries the code a load's compile error (HTTP 422) stops with.
    #[test]
    fn check_refuses_a_missing_place_with_the_code_a_statement_error_gets() {
        use crate::error::error_code;
        let body = r#"{"code":"002003","sqlState":"42S02","message":"Database 'D' does not exist or not authorized."}"#;
        let load = error_code(&crate::snowflake_rest::statement_error(422, body));
        for found in [Place::NoDatabase, Place::NoSchema] {
            let missing = missing_snowflake_place(found, "d", "s").unwrap();
            assert_eq!(Some(missing.code.id), load);
        }
        assert_eq!(load, Some("RIVET_LOAD_WAREHOUSE_REJECTED"));
    }
}
