//! ClickHouse loader (ADR-0035): rivet reads each staged Parquet part and sends it as `INSERT … FORMAT Parquet` over the HTTP interface.

mod changelog;
pub(crate) mod database;
mod ddl;
mod parts;
mod server;
mod types;
pub(crate) mod warehouse;

use crate::clickhouse::changelog::{
    ChangelogShape, canonical_types_sql, changelog_conflict, changelog_read, changelog_repeat,
    changelog_shape, changelog_specs, on_one_replica, one_replica_cause, refuse_conflict,
    restart_log, zone_less_columns,
};
use crate::clickhouse::database::DatabaseState;
use crate::clickhouse::ddl::{
    alter_add_columns_sql, columns_ddl, create_table_sql, object_kind_of, order_by, swap_in,
    table_engine, unsafe_column,
};
use crate::clickhouse::parts::{
    Part, PartRead, PartRole, checked_parts, open_checked, pull_source, pullable,
};
use crate::clickhouse::server::{Repeat, Server, parse_pair};
use crate::clickhouse::types::{DEFAULT, column_type, default_clause};
use crate::clickhouse::warehouse::{ClickHouse, clickhouse_final_view, literal, swap_table};
use crate::error::codes;
use crate::load::renamed::{HeldColumn, RenameControl};
use crate::load::target::Warehouse;
use crate::load::{GcsStore, HeldRows, ObjectKind, TargetLoader, cdc};
use crate::scalar::to_i64;
use crate::types::target::TargetColumnSpec;
use anyhow::{Context as _, OrCode as _, Result};
use std::sync::OnceLock;

/// Loads staged Parquet into ClickHouse over its HTTP interface.
pub struct ClickhouseLoader {
    server: Server,
    database: String,
    tables: TableLayout,
    parts: PartAccess,
}

/// How the tables a load creates are laid out.
#[derive(Default)]
struct TableLayout {
    /// `ORDER BY` of a full-load table; empty = `tuple()`.
    cluster_by: Vec<String>,
    /// A CDC load: the change log is a `ReplacingMergeTree(__ver)` keyed on the PK.
    cdc: bool,
    /// `PARTITION BY` of every table the load creates (ADR-0035 CH8).
    partition_by: Option<String>,
}

/// Where the staged parts are read from.
struct PartAccess {
    destination: crate::config::DestinationConfig,
    store: OnceLock<GcsStore>,
    /// Read parts server-side through this named collection instead of sending them.
    named_collection: Option<String>,
}

impl ClickhouseLoader {
    /// A loader for `database` at `url`; nothing is contacted until a method runs.
    pub(crate) fn new(
        url: &str,
        database: &str,
        user: &str,
        password_env: &str,
        destination: crate::config::DestinationConfig,
    ) -> Self {
        Self {
            server: Server::new(url, user, password_env),
            database: database.to_string(),
            tables: TableLayout::default(),
            parts: PartAccess {
                destination,
                store: OnceLock::new(),
                named_collection: None,
            },
        }
    }

    /// Record every statement this loader runs in `journal`.
    pub fn journaled(mut self, journal: crate::load::result::JobJournal) -> Self {
        self.server.journal = journal;
        self
    }

    /// Trust the root certificates in `ca_file` beside the built-in ones.
    pub(crate) fn ca_file(mut self, ca_file: Option<String>) -> Self {
        self.server.ca_file = ca_file;
        self
    }

    /// Allow an `http://` URL on a remote host (the operator's opt-in).
    pub(crate) fn allow_plaintext(mut self, allow: bool) -> Self {
        self.server.allow_plaintext = allow;
        self
    }

    /// Have ClickHouse read each part itself through `collection` (ADR-0035 CH6).
    pub fn named_collection(mut self, collection: Option<String>) -> Self {
        self.parts.named_collection = collection;
        self
    }

    /// Set the full-load table's `ORDER BY` columns.
    pub fn cluster_by(mut self, cols: Vec<String>) -> Self {
        self.tables.cluster_by = cols;
        self
    }

    /// Partition every table the load creates by `expr`.
    pub fn partition_by(mut self, expr: Option<String>) -> Self {
        self.tables.partition_by = expr;
        self
    }

    /// The role a part plays in this load: `cdc_role` for a change-data-capture export, else a plain batch part.
    fn role(&self, cdc_role: PartRole) -> PartRole {
        if self.tables.cdc {
            cdc_role
        } else {
            PartRole::Batch
        }
    }

    /// Mark this loader as writing a CDC change log.
    pub fn cdc(mut self, cdc: bool) -> Self {
        self.tables.cdc = cdc;
        self
    }

    fn quoted(&self, table: &str) -> String {
        ClickHouse.quote_fqtn(&TargetLoader::fqtn(self, table))
    }

    fn store(&self) -> Result<&GcsStore> {
        if let Some(s) = self.parts.store.get() {
            return Ok(s);
        }
        let s = crate::load::open_store(&self.parts.destination)?;
        Ok(self.parts.store.get_or_init(|| s))
    }

    /// What the server says of the loader's database to its user.
    pub fn database_state(&self) -> Result<DatabaseState> {
        database::state_of(&self.server, &self.database)
    }

    /// Insert every part in `uris` into `target`; the rows those parts hold.
    fn insert_uris(
        &self,
        target: &str,
        uris: &[String],
        parts: &[Part],
        repeat: Repeat,
        read: Option<&PartRead>,
    ) -> Result<u64> {
        uris.iter()
            .zip(parts)
            .enumerate()
            .map(|(i, (uri, part))| {
                let rows = self.insert_one(target, uri, part, repeat, read)?;
                crate::test_hook::maybe_panic_at_chunk("clickhouse_after_part", to_i64(i));
                Ok(rows)
            })
            .sum()
    }

    /// Insert one part into `target`, its row count; a pushed part is the one that was checked.
    fn insert_one(
        &self,
        target: &str,
        uri: &str,
        part: &Part,
        repeat: Repeat,
        read: Option<&PartRead>,
    ) -> Result<u64> {
        let (bucket, key) = crate::load::split_object_uri(uri)?;
        let pull = self
            .parts
            .named_collection
            .as_ref()
            .filter(|_| pullable(bucket, key));
        let query = match pull {
            Some(nc) => match read {
                Some(r) => r.insert_sql(
                    target,
                    &pull_source(
                        nc,
                        crate::load::scheme_of(uri),
                        bucket,
                        key,
                        Some(&r.structure(part)),
                    ),
                    part,
                ),
                None => format!(
                    "INSERT INTO {target} SELECT * FROM {}",
                    pull_source(nc, crate::load::scheme_of(uri), bucket, key, None)
                ),
            },
            None => match read {
                Some(r) => format!(
                    "{} FORMAT Parquet",
                    r.insert_sql(
                        target,
                        &format!("input({})", literal(&r.structure(part))),
                        part
                    )
                ),
                None => format!("INSERT INTO {target} FORMAT Parquet"),
            },
        };
        let params = [
            ("query", query.as_str()),
            ("input_format_null_as_default", "0"),
            ("async_insert", "0"),
            ("use_structure_from_insertion_table_in_table_functions", "1"),
        ];
        match pull {
            Some(_) => self.server.post(&params, bytes::Bytes::new(), repeat),
            None => {
                let open = || open_checked(self.store()?, key, uri, part);
                self.server.post_stream(&params, open, repeat)
            }
        }
        .with_context(|| format!("inserting {uri} into {target}"))?;
        Ok(part.rows)
    }

    /// Why the existing table `name` cannot take this load as its change log, read from the catalog; `restart` says how to start over without it.
    fn existing_changelog_conflict(
        &self,
        name: &str,
        restart: &str,
        shape: &ChangelogShape<'_>,
        replicated: bool,
        pk: &[String],
        full: &[TargetColumnSpec],
    ) -> Result<Option<String>> {
        let found = self.server.query(&format!(
            "SELECT engine, sorting_key, partition_key FROM system.tables WHERE {} FORMAT TSVRaw",
            self.system_filter(name, "name")
        ))?;
        let mut found = found.trim_end_matches('\n').splitn(3, '\t');
        let (Some(engine), Some(sorting_key), partition_key) =
            (found.next(), found.next(), found.next().unwrap_or(""))
        else {
            return Ok(None);
        };
        let cols = self.server.query(&format!(
            "SELECT name, type FROM system.columns WHERE {} FORMAT TSVRaw",
            self.system_filter(name, "table")
        ))?;
        let existing: Vec<(&str, &str)> = cols.lines().filter_map(|l| l.split_once('\t')).collect();
        let declared: Vec<String> = full
            .iter()
            .map(|s| column_type(s, shape.not_null.contains(&s.column_name)))
            .collect();
        let canonical = self.server.query(&canonical_types_sql(&declared))?;
        let wanted: Vec<(&str, &str)> = full
            .iter()
            .map(|s| s.column_name.as_str())
            .zip(canonical.split('\t'))
            .collect();
        let held = TargetLoader::fqtn(self, name);
        let other_fill = self.column_of_another_fill(name, full)?;
        for warning in zone_less_columns(&held, &existing, &wanted) {
            log::warn!(target: "rivet::load::clickhouse", "{warning}");
        }
        Ok(changelog_conflict(
            &held,
            restart,
            shape,
            pk,
            (engine, sorting_key, partition_key),
            &existing,
            &wanted,
        )
        .or_else(|| {
            other_fill.map(|column| {
                format!(
                    "column `{column}` of `{held}` was there before the source added the column of that \
                     name it has now, so the rows already loaded would show the old column's values. \
                     Nothing was written. {restart}"
                )
            })
        })
        .or_else(|| {
            on_one_replica(engine, replicated).then(|| {
                format!(
                    "{} Nothing was written. {restart}",
                    one_replica_cause(&held, engine)
                )
            })
        }))
    }

    /// The first column of `table` whose rows without a value of it read otherwise than `specs` say.
    fn column_of_another_fill(
        &self,
        table: &str,
        specs: &[TargetColumnSpec],
    ) -> Result<Option<String>> {
        for spec in specs {
            let wanted = default_clause(spec);
            let Some(wanted) = wanted.strip_prefix(DEFAULT) else {
                continue;
            };
            let held = self.server.query(&format!(
                "SELECT 1, default_expression FROM system.columns WHERE {} AND name = {} FORMAT TSVRaw",
                self.system_filter(table, "table"),
                literal(&spec.column_name)
            ))?;
            let same = match held.trim_end().split_once('\t') {
                None => held.trim().is_empty(),
                Some((_, held)) => {
                    let asked = format!("SELECT toString({held}) = toString({wanted}) FORMAT TSV");
                    self.server.query(&asked)?.trim() == "1"
                }
            };
            if !same {
                return Ok(Some(spec.column_name.clone()));
            }
        }
        Ok(None)
    }

    /// The columns of `table`, each with its type, that rows without a value read a default in and that `specs` no longer have.
    fn filled_columns_gone(
        &self,
        table: &str,
        specs: &[TargetColumnSpec],
    ) -> Result<Vec<(String, String)>> {
        let held = self.server.query(&format!(
            "SELECT name, type FROM system.columns WHERE {} AND default_kind = 'DEFAULT' FORMAT TSVRaw",
            self.system_filter(table, "table")
        ))?;
        let gone = |name: &str| !specs.iter().any(|s| s.column_name == name);
        Ok(held
            .lines()
            .filter_map(|l| l.split_once('\t'))
            .filter(|(name, _)| gone(name))
            .map(|(name, held_as)| (name.to_string(), held_as.to_string()))
            .collect())
    }

    /// The engine `system.tables` names for `table`; empty when there is none.
    fn engine(&self, table: &str) -> Result<String> {
        self.server.query(&format!(
            "SELECT engine FROM system.tables WHERE {} FORMAT TSV",
            self.system_filter(table, "name")
        ))
    }

    /// Whether the loader's database is a `Replicated` one, which copies table definitions to every replica and rows only of `Replicated…` tables.
    fn in_replicated_database(&self) -> Result<bool> {
        let engine = self.server.query(&format!(
            "SELECT engine FROM system.databases WHERE name = {} FORMAT TSV",
            literal(&self.database)
        ))?;
        Ok(engine.trim() == "Replicated")
    }

    /// `name = 'x' AND database = 'y'` for a `system.*` lookup of `table`.
    fn system_filter(&self, table: &str, name_col: &str) -> String {
        format!(
            "database = {} AND {name_col} = {}",
            literal(&self.database),
            literal(table)
        )
    }
}

/// The number of rows and the table's id, when it is named, of one answer line.
fn held_of(line: &str) -> Option<HeldRows> {
    let (rows, made) = line.split_once('\t').unwrap_or((line, ""));
    Some(HeldRows {
        rows: rows.trim().parse().ok()?,
        made: Some(made.trim().to_string()).filter(|made| !made.is_empty()),
    })
}

impl TargetLoader for ClickhouseLoader {
    fn fqtn(&self, table: &str) -> String {
        format!("{}.{}", self.database, table)
    }

    fn server(&self) -> String {
        self.server.key()
    }

    fn materialize(
        &self,
        table: &str,
        specs: &[TargetColumnSpec],
        uris: &[String],
        expected_rows: Option<u64>,
    ) -> Result<u64> {
        if let Some(c) = unsafe_column(&self.tables.cluster_by) {
            return Err(crate::load::refused(
                crate::error::codes::LOAD_IDENTIFIER_UNSAFE,
                format!(
                    "ClickHouse load: `cluster_by` column `{}` is not a plain SQL identifier",
                    c.escape_default()
                ),
            ));
        }
        let parts = crate::load::before_write(checked_parts(
            || self.store(),
            uris,
            self.role(PartRole::CdcBaseline),
        ))?;
        let target = self.quoted(table);
        let swap = self.quoted(&swap_table(table));
        let engine = table_engine("MergeTree", self.in_replicated_database()?);
        self.server.query(&create_table_sql(
            "CREATE OR REPLACE TABLE",
            &swap,
            &columns_ddl(specs, &[]),
            &engine,
            self.tables.partition_by.as_deref(),
            &order_by(&self.tables.cluster_by),
        ))?;
        crate::test_hook::maybe_panic_at("clickhouse_full_after_swap_created");
        let read = PartRead::of(specs, &[], None, &[]);
        self.insert_uris(&swap, uris, &parts, Repeat::Undelivered, read.as_ref())?;
        let rows = self.server.number(&format!(
            "SELECT count() FROM {swap} SETTINGS select_sequential_consistency = 1"
        ))?;
        crate::load::check_staged_rows(&self.fqtn(table), rows, expected_rows, || {
            if let Err(e) = self.server.query(&format!("DROP TABLE IF EXISTS {swap}")) {
                log::warn!(target: "rivet::load::clickhouse", "could not drop the staged table {swap}: {e:#}; the next load of the table replaces it");
            }
        })?;
        crate::test_hook::maybe_panic_at("clickhouse_full_before_swap_in");
        for (sql, repeat, hook) in swap_in(self.object_kind(table)?, &swap, &target) {
            self.server.post(&[], bytes::Bytes::from(sql), repeat)?;
            if let Some(point) = hook {
                crate::test_hook::maybe_panic_at(point);
            }
        }
        Ok(rows)
    }

    fn append_changelog(
        &self,
        table: &str,
        specs: &[TargetColumnSpec],
        uris: &[String],
        pk: &[String],
        over_held: Option<i64>,
    ) -> Result<u64> {
        let parts = crate::load::before_write(checked_parts(
            || self.store(),
            uris,
            self.role(PartRole::CdcChangeLog),
        ))?;
        let full = changelog_specs(specs);
        let changes = self.quoted(&format!("{table}__changes"));
        let shape = crate::load::before_write(changelog_shape(
            self.tables.cdc,
            table,
            pk,
            self.tables.partition_by.as_deref(),
        ))?;
        let replicated = self.in_replicated_database()?;
        let log = format!("{table}__changes");
        let restart = restart_log(
            &TargetLoader::fqtn(self, &log),
            &TargetLoader::fqtn(self, table),
        );
        refuse_conflict(
            self.existing_changelog_conflict(&log, &restart, &shape, replicated, pk, &full)?,
        )?;
        let ddl = columns_ddl(&full, shape.not_null) + &shape.version_column;
        self.server.query(&create_table_sql(
            "CREATE TABLE IF NOT EXISTS",
            &changes,
            &ddl,
            &table_engine(shape.engine, replicated),
            shape.partition,
            &shape.order_by,
        ))?;
        if let Some(alter) = alter_add_columns_sql(&changes, &full, shape.not_null) {
            self.server
                .query(&alter)
                .with_context(|| format!("adding new columns to `{table}__changes`"))?;
        }
        let gone = self.filled_columns_gone(&log, &full)?;
        let read = changelog_read(specs, shape.not_null, over_held, &gone);
        self.insert_uris(
            &changes,
            uris,
            &parts,
            changelog_repeat(self.tables.cdc),
            read.as_ref(),
        )
    }

    fn warehouse(&self) -> &'static dyn Warehouse {
        &ClickHouse
    }

    fn create_view(&self, _table: &str, view_sql: &str) -> Result<()> {
        self.server.query(view_sql).map(|_| ())
    }

    fn create_current_view(
        &self,
        table: &str,
        pk: &[&str],
        order: &cdc::CompactOrder,
    ) -> Result<()> {
        let sql = match order {
            cdc::CompactOrder::Cdc(_) => clickhouse_final_view(
                &TargetLoader::fqtn(self, table),
                &TargetLoader::fqtn(self, &format!("{table}__changes")),
            ),
            cdc::CompactOrder::Cursor(cursor) => cdc::inc_dedup_view_sql(
                &ClickHouse,
                &TargetLoader::fqtn(self, table),
                &TargetLoader::fqtn(self, &format!("{table}__changes")),
                pk,
                cursor,
            ),
        };
        self.create_view(table, &sql)
    }

    fn changes_has_prior_changes(&self, table: &str) -> Result<bool> {
        let changes = format!("{table}__changes");
        if let ObjectKind::Absent = self.object_kind(&changes)? {
            return Ok(false);
        }
        let filter = seeded!(
            "rebaseline-over-a-first-baseline",
            " WHERE __op IS NOT NULL",
            ""
        );
        let out = self.server.query(&format!(
            "SELECT if(count() > 0, 'true', 'false') FROM {}{filter}",
            self.quoted(&changes)
        ))?;
        out.parse::<bool>()
            .or_code(&codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE)
            .with_context(|| format!("ClickHouse returned `{out}` for a prior-changes probe"))
    }

    fn object_kind(&self, table: &str) -> Result<ObjectKind> {
        Ok(object_kind_of(&self.engine(table)?))
    }

    fn column_overlap(&self, table: &str, names: &[&str]) -> Result<(u64, u64)> {
        let wanted = names
            .iter()
            .map(|n| literal(&n.to_lowercase()))
            .collect::<Vec<_>>()
            .join(", ");
        let out = self.server.query(&format!(
            "SELECT count(), countIf(lower(name) IN ({})) FROM system.columns WHERE {} FORMAT TSV",
            if wanted.is_empty() { "''" } else { &wanted },
            self.system_filter(table, "table")
        ))?;
        parse_pair(&out).ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE,
                format!("ClickHouse returned `{out}` for a column-overlap probe of `{table}`"),
            )
        })
    }

    fn held_types(&self, _names: &[String]) -> Result<Vec<crate::load::HeldType>> {
        Ok(Vec::new())
    }

    fn column_names(&self, table: &str) -> Result<Vec<String>> {
        let held = self.held_columns(table)?;
        Ok(held.into_iter().map(|c| c.name).collect())
    }

    fn same_column(&self, a: &str, b: &str) -> bool {
        a == b
    }

    fn held_rows(&self, table: &str) -> Result<HeldRows> {
        let sql = format!(
            "SELECT (SELECT count() FROM {}), if(engine NOT IN ('MergeTree', \
             'ReplicatedMergeTree', 'SharedMergeTree') OR position(create_table_query, ' TTL ') > 0, \
             toString(uuid), '') FROM system.tables WHERE {} FORMAT TSVRaw",
            self.quoted(table),
            self.system_filter(table, "name")
        );
        let out = self.server.query(&sql)?;
        held_of(&out).ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE,
                format!("ClickHouse returned `{out}` for `{sql}`"),
            )
        })
    }

    fn row_count(&self, table: &str) -> Result<u64> {
        self.server
            .number(&format!("SELECT count() FROM {}", self.quoted(table)))
    }

    fn check_adoption(
        &self,
        table: &str,
        specs: &[TargetColumnSpec],
        uris: &[String],
        pk: &[String],
    ) -> Result<()> {
        let held = TargetLoader::fqtn(self, table);
        if self.tables.cdc {
            return Err(crate::load::refused(
                crate::error::codes::LOAD_TARGET_OBJECT_CONFLICT,
                format!(
                    "`{held}` is a table from an earlier whole-table load; a ClickHouse CDC change log is \
                 a ReplacingMergeTree, which a table cannot become in place (ADR-0035 CH11). \
                 Drop or rename `{held}`, set a new `destination.prefix`, then `rivet run` and \
                 `rivet load` — nothing was changed. The change log holds only changes from the \
                 stream's anchor on: to keep serving the table's existing rows, also set \
                 `cdc.initial: snapshot` (or a `cdc.backfill:`) before that run — the stream is \
                 already anchored, so the snapshot overlaps it and no change falls between them"
                ),
            ));
        }
        let shape = changelog_shape(
            self.tables.cdc,
            table,
            pk,
            self.tables.partition_by.as_deref(),
        )?;
        let restart = format!(
            "Drop `{held}`, then start the export over with `rivet state reset`, `rivet run` and \
             `rivet load`"
        );
        refuse_conflict(self.existing_changelog_conflict(
            table,
            &restart,
            &shape,
            self.in_replicated_database()?,
            pk,
            &changelog_specs(specs),
        )?)?;
        checked_parts(|| self.store(), uris, self.role(PartRole::CdcChangeLog)).map(|_| ())
    }

    fn adopt_as_changelog(&self, table: &str) -> Result<()> {
        let from = self.quoted(table);
        let to = self.quoted(&format!("{table}__changes"));
        self.server
            .query_once(&format!("RENAME TABLE {from} TO {to}"))?;
        self.server
            .query(&format!(
                "ALTER TABLE {to} ADD COLUMN IF NOT EXISTS `__op` Nullable(String) FIRST, \
             ADD COLUMN IF NOT EXISTS `__pos` Nullable(String) AFTER `__op`, \
             ADD COLUMN IF NOT EXISTS `__seq` Nullable(Int64) AFTER `__pos`"
            ))
            .map(|_| ())
    }

    fn compact(
        &self,
        table: &str,
        _specs: &[TargetColumnSpec],
        _pk: &[String],
        _order: cdc::CompactOrder,
    ) -> Result<crate::load::CompactReport> {
        crate::rivet_bail!(
            crate::error::codes::INTERNAL_LOAD_INVARIANT,
            "`rivet compact` reached `{}`, which {:?} never compacts",
            self.fqtn(table),
            self.warehouse()
        )
    }

    fn flag_absent_from_buffer(
        &self,
        table: &str,
        _specs: &[TargetColumnSpec],
        _pk: &[String],
    ) -> Result<u64> {
        crate::rivet_bail!(
            crate::error::codes::INTERNAL_LOAD_INVARIANT,
            "a base-and-buffer re-baseline reached `{}`, which {:?} never compacts",
            self.fqtn(table),
            self.warehouse()
        )
    }

    fn shape(&self) -> Option<&dyn crate::load::ShapeControl> {
        None
    }

    fn merges(&self) -> Option<&dyn crate::load::merge::MergeControl> {
        None
    }

    fn renames(&self) -> Option<&dyn RenameControl> {
        Some(self)
    }
}

impl RenameControl for ClickhouseLoader {
    fn tables_with_rows(&self, table: &str) -> Vec<String> {
        vec![format!("{table}__changes"), table.to_string()]
    }

    fn held_columns(&self, table: &str) -> Result<Vec<HeldColumn>> {
        if self.object_kind(table)? != ObjectKind::Table {
            return Ok(Vec::new());
        }
        let held = self.server.query(&format!(
            "SELECT is_in_partition_key + is_in_sorting_key + is_in_primary_key, name \
             FROM system.columns WHERE {} ORDER BY position FORMAT TSVRaw",
            self.system_filter(table, "table")
        ))?;
        let column = |(keys, name): (&str, &str)| HeldColumn {
            name: name.to_string(),
            lays_out: keys != "0",
        };
        let columns = held.lines().filter_map(|l| l.split_once('\t'));
        Ok(columns.map(column).collect())
    }

    fn rename_column(&self, table: &str, from: &str, to: &str) -> Result<()> {
        self.server
            .query(&format!(
                "ALTER TABLE {} RENAME COLUMN {} TO {}",
                self.quoted(table),
                ClickHouse.quote_ident(from),
                ClickHouse.quote_ident(to)
            ))
            .with_context(|| format!("renaming column `{from}` of `{table}`"))
            .map(|_| ())
    }
}

/// The ClickHouse loader the load and the check both build from a `load:` block.
pub fn clickhouse_loader(
    url: &crate::secret::Secret,
    database: &str,
    user: &str,
    password_env: &str,
    ca_file: &Option<String>,
    allow_plaintext: bool,
    destination: crate::config::DestinationConfig,
) -> ClickhouseLoader {
    ClickhouseLoader::new(url.expose(), database, user, password_env, destination)
        .ca_file(ca_file.clone())
        .allow_plaintext(allow_plaintext)
}

#[cfg(test)]
mod test_support;

#[cfg(test)]
mod tests {
    use crate::clickhouse::ClickhouseLoader;
    use crate::clickhouse::changelog::changelog_shape;
    use crate::clickhouse::parts::Part;
    use crate::clickhouse::server::Repeat;
    use crate::clickhouse::test_support::{part, spec};
    use crate::clickhouse::warehouse::literal;
    use crate::load::HeldRows;
    use crate::load::{TargetLoader, cdc};
    use crate::types::RivetType;

    #[test]
    #[ignore = "live: requires docker compose clickhouse"]
    fn the_change_log_keeps_the_latest_source_position_whatever_the_insert_order() {
        crate::host_env::set("RIVET_CH_VERSION_TEST_PASSWORD", "rivet");
        let db = format!("rivet_chver_{}", std::process::id());
        let loader = ClickhouseLoader::new(
            "http://127.0.0.1:8123",
            &db,
            "rivet",
            "RIVET_CH_VERSION_TEST_PASSWORD",
            crate::config::DestinationConfig::default(),
        )
        .cdc(true);
        loader
            .server
            .query(&format!("CREATE DATABASE IF NOT EXISTS {db}"))
            .unwrap();
        let specs = [spec("id", RivetType::Int64), spec("v", RivetType::String)];
        loader
            .append_changelog("t", &specs, &[], &["id".to_string()], None)
            .unwrap();
        let rows = [
            (1, r#"{"lsn":"3D/484A4908"}"#, 0, "win"),
            (1, r#"{"lsn":"A/0"}"#, -1, "snapshot"),
            (1, r#"{"lsn":"9/FFFFFFFF"}"#, 3, "old"),
            (2, r#"{"file":"mysql-bin.1000000","pos":4}"#, 0, "win"),
            (2, r#"{"file":"mysql-bin.999999","pos":999999}"#, 7, "old"),
            (3, r#"{"lsn":"0000002b000000000001"}"#, 0, "win"),
            (3, r#"{"lsn":"0000002a000001a80004"}"#, 9, "old"),
            (4, r#"{"lsn":"A/0"}"#, -1, "win"),
            (4, r#"{"lsn":"9/FFFFFFFF"}"#, 0, "old"),
            (5, r#"{"lsn":"A/0"}"#, 1, "win"),
            (5, r#"{"lsn":"A/0"}"#, -1, "snapshot"),
            (6, r#"{"low_water":"5","commit_scn":"1000"}"#, 0, "win"),
            (6, r#"{"low_water":"900","commit_scn":"999"}"#, 9, "old"),
            (7, r#"{"low_water":"5","commit_scn":"1000"}"#, 1, "win"),
            (7, r#"{"low_water":"5","commit_scn":"1000"}"#, 0, "old"),
        ];
        let changes = loader.quoted("t__changes");
        loader
            .server
            .query(&format!("SYSTEM STOP MERGES {changes}"))
            .unwrap();
        for (id, pos, seq, v) in rows {
            loader
                .server
                .query(&format!(
                    "INSERT INTO {changes} (__op, __pos, __seq, id, v) VALUES \
                     ('update', {}, {seq}, {id}, '{v}')",
                    literal(pos)
                ))
                .unwrap();
        }
        loader
            .create_current_view(
                "t",
                &["id"],
                &cdc::CompactOrder::Cdc(crate::config::SourceType::Postgres),
            )
            .unwrap();
        let got = loader
            .server
            .query(&format!(
                "SELECT id, v FROM `{db}`.`t` ORDER BY id FORMAT TSV"
            ))
            .unwrap();
        loader.server.query(&format!("DROP DATABASE {db}")).unwrap();
        assert_eq!(
            got,
            "1\twin\n2\twin\n3\twin\n4\twin\n5\twin\n6\twin\n7\twin"
        );
    }

    /// A `__pos` of no known shape, or a Mongo one without a clusterTime, fails the insert loudly.
    #[test]
    #[ignore = "live: requires docker compose clickhouse"]
    fn an_unknown_position_shape_fails_the_insert() {
        crate::host_env::set("RIVET_CH_SHAPE_TEST_PASSWORD", "rivet");
        let db = format!("rivet_chshape_{}", std::process::id());
        let loader = ClickhouseLoader::new(
            "http://127.0.0.1:8123",
            &db,
            "rivet",
            "RIVET_CH_SHAPE_TEST_PASSWORD",
            crate::config::DestinationConfig::default(),
        )
        .cdc(true);
        loader
            .server
            .query(&format!("CREATE DATABASE IF NOT EXISTS {db}"))
            .unwrap();
        loader
            .append_changelog(
                "t",
                &[spec("id", RivetType::Int64)],
                &[],
                &["id".to_string()],
                None,
            )
            .unwrap();
        let changes = loader.quoted("t__changes");
        let insert = |pos: &str| {
            loader.server.query(&format!(
                "INSERT INTO {changes} (__op, __pos, __seq, id) VALUES ('update', {}, 0, 1)",
                literal(pos)
            ))
        };
        let known = insert(r#"{"lsn":"0/1"}"#);
        let mongo = insert(r#"{"_data":"8263","ct":5,"ord":1}"#);
        let legacy = insert(r#"{"_data":"8263"}"#);
        let unknown = insert(r#"{"x":1}"#);
        loader.server.query(&format!("DROP DATABASE {db}")).unwrap();
        known.expect("a PostgreSQL LSN is versioned");
        mongo.expect("a Mongo position with a clusterTime is versioned");
        let e = format!(
            "{:#}",
            unknown.expect_err("a shape of no engine has no version")
        );
        assert!(e.contains("unrecognised __pos shape"), "{e}");
        let e = format!(
            "{:#}",
            legacy.expect_err("a Mongo token alone has no version")
        );
        assert!(e.contains("carries no clusterTime"), "{e}");
        assert!(e.contains("older than the clusterTime stamp"), "{e}");
    }

    /// Through a named collection ClickHouse reads the part itself.
    #[test]
    #[ignore = "live: requires docker compose clickhouse (with dev/clickhouse/named_collections.xml) + minio"]
    fn a_pulled_part_lands_by_column_name_and_a_null_key_refuses() {
        crate::host_env::set("RIVET_CH_PULL_TEST_PASSWORD", "rivet");
        crate::host_env::set("RIVET_CH_PULL_TEST_MINIO_KEY", "minioadmin");
        let db = format!("rivet_chpull_{}", std::process::id());
        let store: crate::config::DestinationConfig = serde_yaml_ng::from_str(
            "{ type: s3, bucket: rivet-qa-ch-pull, region: us-east-1, \
             endpoint: \"http://127.0.0.1:9000\", access_key_env: RIVET_CH_PULL_TEST_MINIO_KEY, \
             secret_key_env: RIVET_CH_PULL_TEST_MINIO_KEY }",
        )
        .expect("an S3 destination");
        let loader = ClickhouseLoader::new(
            "http://127.0.0.1:8123",
            &db,
            "rivet",
            "RIVET_CH_PULL_TEST_PASSWORD",
            store,
        )
        .cdc(true)
        .named_collection(Some("rivet_stand_minio".into()));
        let ps = std::process::Command::new("docker")
            .args(["ps", "--filter", "publish=9000", "--format", "{{.Names}}"])
            .output()
            .expect("spawn `docker ps`");
        let minio = String::from_utf8_lossy(&ps.stdout)
            .lines()
            .next()
            .map(str::to_string)
            .expect("no running container publishes host port 9000 (MinIO)");
        let made = std::process::Command::new("docker")
            .args(["exec", &minio, "sh", "-c"])
            .arg(
                "mc alias set local http://127.0.0.1:9000 minioadmin minioadmin >/dev/null \
                 && mc mb --ignore-existing local/rivet-qa-ch-pull",
            )
            .output()
            .expect("spawn `docker exec`");
        assert!(
            made.status.success(),
            "`mc mb local/rivet-qa-ch-pull` in container `{minio}` failed ({}): {}",
            made.status,
            String::from_utf8_lossy(&made.stderr)
        );
        let write = |name: &str, select: &str| {
            loader
                .server.query(&format!(
                    "INSERT INTO FUNCTION s3(rivet_stand_minio, filename = 'rivet-qa-ch-pull/{db}/{name}', \
                     format = 'Parquet') {select} SETTINGS s3_truncate_on_insert = 1"
                ))
                .unwrap();
        };
        write(
            "ok.parquet",
            "SELECT 'b' AS v, toInt64(0) AS __seq, '{\"lsn\":\"0/2\"}' AS __pos, toInt64(1) AS id, \
             'update' AS __op UNION ALL SELECT 'a', 0, '{\"lsn\":\"0/1\"}', 1, 'insert' \
             UNION ALL SELECT 'c', 0, '{\"lsn\":\"0/1\"}', 2, 'insert'",
        );
        write(
            "null_key.parquet",
            "SELECT 'x' AS v, CAST(NULL, 'Nullable(Int64)') AS id",
        );
        loader
            .server
            .query(&format!("CREATE DATABASE IF NOT EXISTS {db}"))
            .unwrap();
        let specs = [spec("id", RivetType::Int64), spec("v", RivetType::String)];
        let pk = ["id".to_string()];
        let uri = |name: &str| format!("gs://rivet-qa-ch-pull/{db}/{name}");
        let written = loader
            .append_changelog("t", &specs, &[uri("ok.parquet")], &pk, None)
            .unwrap();
        let refused = loader.append_changelog("t", &specs, &[uri("null_key.parquet")], &pk, None);
        loader
            .create_current_view(
                "t",
                &["id"],
                &cdc::CompactOrder::Cdc(crate::config::SourceType::Postgres),
            )
            .unwrap();
        let got = loader
            .server
            .query(&format!(
                "SELECT id, v FROM `{db}`.`t` ORDER BY id FORMAT TSV"
            ))
            .unwrap();
        loader.server.query(&format!("DROP DATABASE {db}")).unwrap();
        assert_eq!(written, 3, "the count is what ClickHouse wrote");
        assert_eq!(
            got, "1\tb\n2\tc",
            "columns matched by name, the later version won"
        );
        let e = format!("{:#}", refused.expect_err("a NULL key must refuse"));
        assert!(e.contains("id") && e.contains("NULL"), "{e}");
    }

    /// A full load asks the server to count its swap table before any statement names the target: a wrong count drops the swap table and leaves the target.
    #[test]
    fn a_full_load_swaps_in_only_a_table_the_server_counted_right() {
        const DROP: &str = "DROP TABLE IF EXISTS `d`.`t__rivet_swap`";
        const COUNT: &str =
            "SELECT count() FROM `d`.`t__rivet_swap` SETTINGS select_sequential_consistency = 1";
        crate::host_env::set("RIVET_CH_SWAP_PASSWORD", "x");
        for (expected, drop_status, swapped) in [
            (Some(3), 200, false),
            (Some(3), 500, false),
            (Some(2), 200, true),
            (None, 200, true),
        ] {
            let stand =
                crate::test_stub::http::Stand::start(move |seen, _| match seen.text.as_str() {
                    COUNT => (200, "2".into()),
                    DROP => (drop_status, String::new()),
                    s if s.starts_with("SELECT engine") => (200, "MergeTree".into()),
                    _ => (200, String::new()),
                });
            let loader = ClickhouseLoader::new(
                stand.endpoint(),
                "d",
                "u",
                "RIVET_CH_SWAP_PASSWORD",
                crate::config::DestinationConfig::default(),
            );
            let specs = [spec("id", RivetType::Int64)];
            let got = loader.materialize("t", &specs, &[], expected);
            let sent: Vec<String> = stand.seen().into_iter().map(|r| r.text).collect();
            let case = format!("{expected:?} {drop_status}: {sent:#?}");
            let counted = sent.iter().position(|s| s == COUNT);
            let named = sent.iter().position(|s| s.contains("`d`.`t`"));
            assert!(counted.is_some(), "{case}");
            assert_eq!(named.is_some(), swapped, "{case}");
            assert!(sent.iter().any(|s| s == DROP), "{case}");
            match swapped {
                true => {
                    assert_eq!(got.unwrap(), 2, "the server's count: {case}");
                    assert!(counted < named, "{case}");
                }
                false => assert_eq!(
                    crate::error::error_code(&got.unwrap_err()),
                    Some("RIVET_LOAD_COUNT_MISMATCH"),
                    "a drop that fails hides nothing: {case}"
                ),
            }
        }
    }

    /// The rows of a table and, when the server names it, its id come from one question; an answer without a number is an error.
    #[test]
    fn the_rows_of_a_table_and_its_id_are_one_question() {
        crate::host_env::set("RIVET_CH_HELD_PASSWORD", "x");
        for (answer, held) in [
            ("42\t", Some((42, None))),
            ("42", Some((42, None))),
            ("7\tab-1\n", Some((7, Some("ab-1")))),
            ("", None),
        ] {
            let stand = crate::test_stub::http::Stand::start(move |_, _| (200, answer.into()));
            let loader = ClickhouseLoader::new(
                stand.endpoint(),
                "d",
                "u",
                "RIVET_CH_HELD_PASSWORD",
                crate::config::DestinationConfig::default(),
            );
            let got = loader.held_rows("t").ok();
            let want = held.map(|(rows, made)| HeldRows {
                rows,
                made: made.map(str::to_string),
            });
            assert_eq!(got, want, "{answer:?}");
            assert_eq!(stand.seen().len(), 1, "{answer:?}");
        }
    }

    /// Every part is inserted into the named table by its own statement, in order, and the rows returned are the rows the parts hold.
    #[test]
    fn every_part_is_inserted_and_its_rows_are_counted() {
        crate::host_env::set("RIVET_CH_PARTS_PASSWORD", "x");
        let stand = crate::test_stub::http::Stand::start(|_, _| (200, String::new()));
        let loader = ClickhouseLoader::new(
            stand.endpoint(),
            "d",
            "u",
            "RIVET_CH_PARTS_PASSWORD",
            crate::config::DestinationConfig::default(),
        )
        .named_collection(Some("nc".into()));
        let uris = ["s3://b/one.parquet", "s3://b/two.parquet"].map(String::from);
        let parts = [2, 5].map(|rows| Part {
            rows,
            ..part(&["id"])
        });
        let rows = loader
            .insert_uris("`d`.`t`", &uris, &parts, Repeat::Undelivered, None)
            .unwrap();
        assert_eq!(rows, 7);
        let sent: Vec<String> = stand.seen().into_iter().map(|r| r.query).collect();
        assert_eq!(sent.len(), 2, "{sent:#?}");
        assert!(sent[0].contains("one.parquet"), "{sent:#?}");
        assert!(sent[1].contains("two.parquet"), "{sent:#?}");
    }

    /// In a `Replicated` database every table a load creates is a replicated one, and a plain table there is neither appended to nor renamed.
    #[test]
    fn a_replicated_database_takes_replicated_tables() {
        crate::host_env::set("RIVET_CH_REPLICA_PASSWORD", "x");
        for (database, existing, prefix, refused) in [
            ("Atomic", "MergeTree", "", false),
            ("Replicated", "MergeTree", "Replicated", true),
            ("Replicated", "ReplicatedMergeTree", "Replicated", false),
            ("Replicated", "SharedMergeTree", "Replicated", false),
        ] {
            let stand =
                crate::test_stub::http::Stand::start(move |seen, _| match seen.text.as_str() {
                    s if s.contains("system.databases") => (200, format!("{database}\n")),
                    s if s.starts_with("SELECT engine, sorting_key") => {
                        (200, format!("{existing}\t\t\n"))
                    }
                    s if s.starts_with("SELECT engine") => (200, format!("{existing}\n")),
                    s if s.starts_with("SELECT count()") => (200, "0".into()),
                    _ => (200, String::new()),
                });
            let loader = ClickhouseLoader::new(
                stand.endpoint(),
                "d",
                "u",
                "RIVET_CH_REPLICA_PASSWORD",
                crate::config::DestinationConfig::default(),
            );
            let specs = [spec("id", RivetType::Int64)];
            loader.materialize("t", &specs, &[], None).unwrap();
            let appended = loader.append_changelog("t", &specs, &[], &[], None);
            let adopted = loader.check_adoption("t", &specs, &[], &[]);
            let sent: Vec<String> = stand.seen().into_iter().map(|r| r.text).collect();
            let case = format!("{database} {existing}: {sent:#?}");
            let created: Vec<&String> = sent.iter().filter(|s| s.starts_with("CREATE")).collect();
            assert_eq!(created.len(), if refused { 1 } else { 2 }, "{case}");
            let engine = format!("ENGINE = {prefix}MergeTree ");
            assert!(created.iter().all(|s| s.contains(&engine)), "{case}");
            assert!(!sent.iter().any(|s| s.starts_with("RENAME")), "{case}");
            for (result, said) in [
                (appended.map(|_| ()), "then start the log over"),
                (adopted, "then start the export over"),
            ] {
                let Err(e) = result else {
                    assert!(!refused, "{case}");
                    continue;
                };
                assert!(refused, "{e:#}: {case}");
                assert_eq!(
                    crate::error::error_code(&e),
                    Some("RIVET_LOAD_TARGET_OBJECT_CONFLICT")
                );
                let text = format!("{e:#}");
                assert!(
                    text.contains(said) && text.contains("only on the replica"),
                    "{text}"
                );
            }
        }
    }

    /// An existing log is compared with the load whatever the catalog leaves empty: a log that sorts and partitions by nothing is checked too.
    #[test]
    fn a_log_that_sorts_by_nothing_is_checked_before_an_append() {
        crate::host_env::set("RIVET_CH_LOG_PASSWORD", "x");
        for (held, sorted, refused) in [
            ("Nullable(Int32)", "", true),
            ("Nullable(Int32)", "id", true),
            ("Nullable(Int64)", "", false),
        ] {
            let stand =
                crate::test_stub::http::Stand::start(move |seen, _| match seen.text.as_str() {
                    s if s.starts_with("SELECT engine, sorting_key") => {
                        (200, format!("MergeTree\t{sorted}\t\n"))
                    }
                    s if s.starts_with("SELECT name, type") => (200, format!("id\t{held}\n")),
                    s if s.starts_with("SELECT toTypeName") => (
                        200,
                        "Nullable(String)\tNullable(String)\tNullable(Int64)\tNullable(Int64)\n"
                            .into(),
                    ),
                    _ => (200, String::new()),
                });
            let loader = ClickhouseLoader::new(
                stand.endpoint(),
                "d",
                "u",
                "RIVET_CH_LOG_PASSWORD",
                crate::config::DestinationConfig::default(),
            );
            let specs = [spec("id", RivetType::Int64)];
            let got = loader.append_changelog("t", &specs, &[], &["id".to_string()], None);
            let sent: Vec<String> = stand.seen().into_iter().map(|r| r.text).collect();
            let case = format!("{held} sorted by {sorted:?}: {sent:#?}");
            assert_eq!(got.is_err(), refused, "{case}");
            let writes = sent.iter().any(|s| !s.starts_with("SELECT"));
            assert_eq!(writes, !refused, "{case}");
            let asked = loader.check_adoption("t", &specs, &[], &["id".to_string()]);
            assert_eq!(asked.is_err(), refused, "asked before the rename: {case}");
            for (e, held) in [(got.err(), "`d.t__changes`"), (asked.err(), "`d.t`")] {
                let Some(e) = e else { continue };
                assert_eq!(
                    crate::error::error_code(&e),
                    Some("RIVET_LOAD_TARGET_OBJECT_CONFLICT"),
                    "{case}"
                );
                let said = format!("{e:#}");
                assert!(said.contains(&format!("of {held} is")), "{said}");
            }
        }
    }

    /// The ClickHouse stops before any statement name their codes and stay refusals.
    #[test]
    fn each_clickhouse_stop_before_a_statement_carries_its_code() {
        let loader = ClickhouseLoader::new(
            "http://127.0.0.1:1",
            "d",
            "u",
            "RIVET_CH_UNSET_PASSWORD",
            crate::config::DestinationConfig::default(),
        )
        .cluster_by(vec!["a b".into()]);
        let e = loader.materialize("t", &[], &[], None).unwrap_err();
        assert!(e.is::<crate::load::Refused>(), "{e:#}");
        assert_eq!(
            crate::error::error_code(&e),
            Some("RIVET_LOAD_IDENTIFIER_UNSAFE")
        );
        let Err(e) = changelog_shape(true, "t", &[], None) else {
            panic!("a CDC log without a key is refused");
        };
        assert_eq!(
            crate::error::error_code(&e),
            Some("RIVET_LOAD_PRIMARY_KEY_MISSING")
        );
    }
    #[test]
    fn a_table_is_named_with_the_loaders_database() {
        let loader = ClickhouseLoader::new("http://ch:8123/", "raw", "u", "P", Default::default());
        assert_eq!(TargetLoader::fqtn(&loader, "orders"), "raw.orders");
        assert_eq!(loader.quoted("orders"), "`raw`.`orders`");
        assert_eq!(
            loader.system_filter("o'r", "name"),
            "database = 'raw' AND name = 'o\\'r'"
        );
    }
}
