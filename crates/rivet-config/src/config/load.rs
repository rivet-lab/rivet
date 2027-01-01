//! The `load:` block — the warehouse target and the per-table load settings.

use std::borrow::Cow;

use crate::config::snowflake_account;
use schemars::{JsonSchema, Schema, SchemaGenerator, json_schema};
use serde::Deserialize;

/// BigQuery's cap on partitions per table.
pub const MAX_TABLE_PARTITIONS: u32 = 10_000;

/// Days before an hourly-partitioned table reaches [`MAX_TABLE_PARTITIONS`].
pub const HOURLY_LIFETIME_DAYS: u32 = MAX_TABLE_PARTITIONS / 24;

/// The top-level `load:` block: one warehouse for every export, plus the per-table defaults an export's own `load:` overrides.
#[derive(Debug, Clone, Deserialize)]
#[serde(try_from = "RawLoadSection")]
pub struct LoadSection {
    pub target: LoadTarget,
    /// After a successful load, delete the staged Parquet under the export prefix. For
    /// `target: iceberg` the load deletes nothing: `rivet compact` deletes the table versions
    /// replaced over 5 days ago, and the files only they need.
    pub cleanup_source: bool,
    /// Dedup key of the incremental/CDC current-state view; ignored for `full`.
    pub pk: KeyColumns,
    /// Load even when a run manifest's source count disagrees with what it extracted.
    pub allow_source_drift: bool,
    /// After a successful load, delete staged Parquet no `Success` manifest references.
    pub gc_orphans: bool,
    /// `CLUSTER BY` of the table the load writes.
    pub cluster_by: KeyColumns,
    /// How the table the load writes is partitioned; `None` leaves it flat.
    pub partition: Option<PartitionSpec>,
    /// Where the current state lives; `None` = derive it from the export's mode.
    pub layout: Option<LayoutChoice>,
    /// Whether a base-and-buffer table carries `__is_deleted`; `None` = derive it from the export's mode.
    pub deleted_flag: Option<bool>,
}

impl JsonSchema for LoadSection {
    fn schema_name() -> Cow<'static, str> {
        "LoadSection".into()
    }

    fn json_schema(g: &mut SchemaGenerator) -> Schema {
        RawLoadSection::json_schema(g)
    }
}

/// The block as written: `target` plus the union of every warehouse's fields.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct RawLoadSection {
    /// The warehouse: `bigquery`, `snowflake` or `clickhouse`; or `iceberg`, an Iceberg v3 table
    /// whose data files are the exported parts, its metadata written beside them.
    pub target: LoadTargetKind,
    /// BigQuery: the project the dataset lives in.
    #[serde(default)]
    pub project: Option<String>,
    /// BigQuery: the dataset the tables are created in.
    #[serde(default)]
    pub dataset: Option<String>,
    /// Snowflake: the account identifier — `myorg-myaccount`, or a locator such as
    /// `xy12345.us-east-1`.
    #[serde(default)]
    pub account: Option<String>,
    /// Snowflake: the unencrypted PKCS#8 private key file of the user's key pair; a relative path is read beside the config file.
    #[serde(default)]
    pub private_key_path: Option<String>,
    /// Snowflake: the role the statements run under; the user's default when omitted.
    #[serde(default)]
    pub role: Option<String>,
    /// Snowflake: the virtual warehouse the load runs on.
    #[serde(default)]
    pub warehouse: Option<String>,
    /// Snowflake / ClickHouse: the database the tables are created in.
    #[serde(default)]
    pub database: Option<String>,
    /// Snowflake: the schema the tables are created in.
    #[serde(default)]
    pub schema: Option<String>,
    /// Snowflake: a pre-created GCS `STORAGE INTEGRATION`.
    #[serde(default)]
    pub storage_integration: Option<String>,
    /// ClickHouse: the HTTP endpoint, e.g. `http://localhost:8123`.
    #[serde(default)]
    pub url: Option<crate::secret::Secret>,
    /// Snowflake / ClickHouse: the user the load authenticates as.
    #[serde(default)]
    pub user: Option<String>,
    /// ClickHouse: the env var holding that user's password.
    #[serde(default)]
    pub password_env: Option<String>,
    /// ClickHouse: a server-side named collection holding the bucket's URL and HMAC
    /// keys; ClickHouse then reads the Parquet itself instead of rivet sending it.
    #[serde(default)]
    pub named_collection: Option<String>,
    /// ClickHouse: a PEM file of root certificates to trust for an `https://` URL signed
    /// by a private CA, beside the built-in public roots; a relative path is read beside the config file.
    #[serde(default)]
    pub ca_file: Option<String>,
    /// ClickHouse: allow an `http://` `url` on a remote host, sending the password and every row in cleartext; only for a trusted network.
    #[serde(default)]
    pub allow_plaintext: Option<bool>,
    /// After a successful load, delete the staged Parquet under the export prefix. For
    /// `target: iceberg` the load deletes nothing: `rivet compact` deletes the table versions
    /// replaced over 5 days ago, and the files only they need.
    #[serde(default)]
    pub cleanup_source: bool,
    /// Dedup key of the incremental/CDC current-state view: `auto` (the source primary
    /// key `rivet run` recorded), `none`, or explicit columns; ignored for `full`.
    #[serde(default)]
    pub pk: KeyColumns,
    /// `log_view` or `base_buffer` — where the current state lives (`log_view` is deprecated). Absent derives
    /// it from the target: on Snowflake an incremental or CDC export is base+buffer
    /// (`log_view` keeps the changelog and its view); on BigQuery a CDC stream with a
    /// `backfill:` is base+buffer, the rest changelog+view. `base_buffer` needs
    /// `target: bigquery` or `snowflake` — `rivet compact` merges the buffer into the
    /// base, and ClickHouse has none.
    #[serde(default)]
    pub layout: Option<LayoutChoice>,
    /// Whether the base carries a `__is_deleted` column. Absent derives it from the
    /// mode: a CDC stream expresses deletes and gets the flag, a query-based export
    /// cannot express one and does not — an extra column per row otherwise.
    #[serde(default)]
    pub deleted_flag: Option<bool>,
    /// Load even when a run manifest's source count disagrees with what it extracted
    /// (source→file drift): warn instead of blocking.
    #[serde(default)]
    pub allow_source_drift: bool,
    /// After a successful load, delete staged Parquet under the export prefix that no
    /// `Success` manifest references — crash leftovers. Only when no extract writes the
    /// prefix concurrently.
    #[serde(default)]
    pub gc_orphans: bool,
    /// `CLUSTER BY` of the table the load writes: `auto` (the primary key), `none`, or
    /// explicit columns (at most 4 on BigQuery).
    #[serde(default)]
    pub cluster_by: KeyColumns,
    /// How the table the load writes is partitioned: `none` (default), or exactly one of
    /// `column` (+ `granularity`), an integer `range`, or `ingestion` time.
    #[serde(default, deserialize_with = "partition_setting")]
    #[schemars(with = "Option<PartitionSetting>")]
    pub partition: Option<PartitionSpec>,
}

crate::engine::enum_with_all! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
    #[serde(rename_all = "lowercase")]
    pub enum LoadTargetKind {
        Bigquery,
        Snowflake,
        Clickhouse,
        Iceberg,
    }
}

impl LoadTargetKind {
    /// The warehouse name as spelled in `load: target:`.
    pub fn label(self) -> &'static str {
        match self {
            LoadTargetKind::Bigquery => "bigquery",
            LoadTargetKind::Snowflake => "snowflake",
            LoadTargetKind::Clickhouse => "clickhouse",
            LoadTargetKind::Iceberg => "iceberg",
        }
    }

    /// The one spelling of the server `address` names, without its scheme, login and path; empty where a table's full name says which server holds it, and for an address no client could dial.
    pub fn server_key(self, address: &str) -> String {
        match self {
            LoadTargetKind::Bigquery | LoadTargetKind::Iceberg => String::new(),
            LoadTargetKind::Snowflake => crate::config::snowflake_account::Account::parse(address)
                .map(|a| a.name().to_string())
                .unwrap_or_default(),
            LoadTargetKind::Clickhouse => clickhouse_server(address).unwrap_or_default(),
        }
    }

    /// Whether `rivet load` can show a value in rows loaded before their column was added.
    pub fn fills_an_added_column(self) -> bool {
        match self {
            LoadTargetKind::Bigquery | LoadTargetKind::Snowflake | LoadTargetKind::Iceberg => false,
            LoadTargetKind::Clickhouse => true,
        }
    }

    /// Whether `rivet load` gives a column of the loaded tables the name the source renamed it to.
    pub fn renames_a_column(self) -> bool {
        match self {
            LoadTargetKind::Snowflake | LoadTargetKind::Iceberg => false,
            LoadTargetKind::Bigquery | LoadTargetKind::Clickhouse => true,
        }
    }

    /// Whether `rivet load` stops by itself at a column whose type `was` and is `now`, both as a schema baseline records them.
    pub fn stops_at_a_retype(self, was: &str, now: &str) -> bool {
        let stamp = |label: &str| label.starts_with("Timestamp");
        match self {
            LoadTargetKind::Bigquery | LoadTargetKind::Snowflake | LoadTargetKind::Iceberg => false,
            LoadTargetKind::Clickhouse => was != now && !(stamp(was) && stamp(now)),
        }
    }
}

/// The ports ClickHouse and a proxy before it answer HTTP and HTTPS on, which name no other server.
const CLICKHOUSE_HTTP_PORTS: [u16; 4] = [80, 443, 8123, 8443];

/// The host of a ClickHouse URL, or of one written without its scheme, and its port when it is not a usual one.
fn clickhouse_server(address: &str) -> Option<String> {
    let address = address.trim();
    let url = match address.contains("://") {
        true => reqwest::Url::parse(address),
        false => reqwest::Url::parse(&format!("http://{address}")),
    }
    .ok()?;
    let host = url.host_str()?.trim_end_matches('.').to_ascii_lowercase();
    Some(
        match url
            .port()
            .filter(|port| !CLICKHOUSE_HTTP_PORTS.contains(port))
        {
            Some(port) => format!("{host}:{port}"),
            None => host,
        },
    )
}

/// Refuse a `load:` block that names another warehouse's field or misses one of its own target's.
fn refuse_foreign_fields(r: &RawLoadSection) -> Result<(), String> {
    let name = r.target.label();
    let fields: [(&str, bool, &[LoadTargetKind]); 11] = [
        ("project", r.project.is_some(), &[LoadTargetKind::Bigquery]),
        ("dataset", r.dataset.is_some(), &[LoadTargetKind::Bigquery]),
        ("account", r.account.is_some(), &[LoadTargetKind::Snowflake]),
        (
            "private_key_path",
            r.private_key_path.is_some(),
            &[LoadTargetKind::Snowflake],
        ),
        (
            "warehouse",
            r.warehouse.is_some(),
            &[LoadTargetKind::Snowflake],
        ),
        (
            "database",
            r.database.is_some(),
            &[LoadTargetKind::Snowflake, LoadTargetKind::Clickhouse],
        ),
        ("schema", r.schema.is_some(), &[LoadTargetKind::Snowflake]),
        (
            "storage_integration",
            r.storage_integration.is_some(),
            &[LoadTargetKind::Snowflake],
        ),
        ("url", r.url.is_some(), &[LoadTargetKind::Clickhouse]),
        (
            "user",
            r.user.is_some(),
            &[LoadTargetKind::Snowflake, LoadTargetKind::Clickhouse],
        ),
        (
            "password_env",
            r.password_env.is_some(),
            &[LoadTargetKind::Clickhouse],
        ),
    ];
    let optional: [(&str, bool, &[LoadTargetKind]); 3] = [
        ("role", r.role.is_some(), &[LoadTargetKind::Snowflake]),
        (
            "named_collection",
            r.named_collection.is_some(),
            &[LoadTargetKind::Clickhouse],
        ),
        (
            "ca_file",
            r.ca_file.is_some(),
            &[LoadTargetKind::Clickhouse],
        ),
    ];
    if r.allow_plaintext.is_some() && r.target != LoadTargetKind::Clickhouse {
        crate::config::ConfigRule::CrossWarehouseLoadField.note();
        return Err(format!(
            "`load:` targets `{}` but carries `allow_plaintext`, a `clickhouse` field — remove it \
             (it would be silently ignored, masking a mis-configured load)",
            r.target.label()
        ));
    }
    let foreign = fields
        .iter()
        .chain(optional.iter())
        .find(|(_, set, of)| *set && !of.contains(&r.target));
    if let Some((field, _, of)) = foreign {
        let other = of.iter().map(|k| k.label()).collect::<Vec<_>>().join("`/`");
        crate::config::ConfigRule::CrossWarehouseLoadField.note();
        return Err(format!(
            "`load:` targets `{name}` but carries `{field}`, a `{other}` field — remove it \
             (it would be silently ignored, masking a mis-configured load)"
        ));
    }
    let missing = fields
        .iter()
        .find(|(_, set, of)| !*set && of.contains(&r.target));
    if let Some((field, _, _)) = missing {
        return Err(format!("`load:` targets `{name}` but has no `{field}`"));
    }
    Ok(())
}

impl TryFrom<RawLoadSection> for LoadSection {
    type Error = String;

    /// The target's own fields must be present and the other warehouse's absent.
    fn try_from(r: RawLoadSection) -> Result<Self, String> {
        refuse_foreign_fields(&r)?;
        let take = |v: &Option<String>| v.clone().unwrap_or_default();
        let target = match r.target {
            LoadTargetKind::Bigquery => LoadTarget::Bigquery {
                project: take(&r.project),
                dataset: take(&r.dataset),
            },
            LoadTargetKind::Snowflake => {
                let account = take(&r.account);
                if let Err(why) = snowflake_account::Account::parse(&account) {
                    return Err(format!("`load.account`: {why}"));
                }
                LoadTarget::Snowflake {
                    account,
                    user: take(&r.user),
                    private_key_path: take(&r.private_key_path),
                    role: r.role.clone(),
                    warehouse: take(&r.warehouse),
                    database: take(&r.database),
                    schema: take(&r.schema),
                    storage_integration: take(&r.storage_integration),
                }
            }
            LoadTargetKind::Clickhouse => {
                if let Some(nc) = r.named_collection.as_deref()
                    && !crate::types::ident::is_safe_load_ident(nc)
                {
                    return Err(format!(
                        "`load.named_collection` `{}` is not a plain identifier",
                        nc.escape_default()
                    ));
                }
                LoadTarget::Clickhouse {
                    url: r.url.clone().unwrap_or_default(),
                    database: take(&r.database),
                    user: take(&r.user),
                    password_env: take(&r.password_env),
                    named_collection: r.named_collection.clone(),
                    ca_file: r.ca_file.clone(),
                    allow_plaintext: r.allow_plaintext.unwrap_or(false),
                }
            }
            LoadTargetKind::Iceberg => LoadTarget::Iceberg,
        };
        Ok(LoadSection {
            target,
            cleanup_source: r.cleanup_source,
            pk: r.pk,
            allow_source_drift: r.allow_source_drift,
            gc_orphans: r.gc_orphans,
            cluster_by: r.cluster_by,
            partition: r.partition,
            layout: r.layout,
            deleted_flag: r.deleted_flag,
        })
    }
}

/// [`LoadSection::overlay`] against the config's shared `load:` block; `None` when there is none.
pub fn effective_load(
    config: &crate::config::Config,
    export: &crate::config::ExportConfig,
    table: Option<&str>,
) -> Option<LoadSection> {
    config.load.as_ref().map(|s| s.overlay(export, table))
}

impl LoadSection {
    /// A table made of the exported files takes no setting that deletes them or shapes a table elsewhere.
    pub(crate) fn leaves_the_exported_files_be(
        &self,
        exports: &[crate::config::ExportConfig],
    ) -> crate::error::Result<()> {
        if !self.target.keeps_the_exported_files() {
            return Ok(());
        }
        for e in exports {
            let units: Vec<Option<&str>> = match e.multiplex_tables() {
                Some(tables) => tables.iter().map(|t| Some(t.as_str())).collect(),
                None => vec![None],
            };
            for unit in units {
                if let Some(setting) = self.overlay(e, unit).shapes_or_deletes() {
                    crate::config::rule::rule_bail!(
                        crate::config::rule::ConfigRule::TableOfTheExportedFilesTakesNoSuchSetting,
                        "export '{}': `load.{setting}` does not fit `target: {}`: the table is \
                         made of the exported files as they are, so the load deletes none of \
                         them, lays none of them out again and keeps no change log. Drop the key",
                        e.name,
                        self.target.name()
                    );
                }
            }
        }
        Ok(())
    }

    /// One export's effective settings: this section, the export's own `load:` block layered over it, then, for a captured `table` of a multiplex stream, that table's `load.tables.<name>` block over both.
    pub fn overlay(
        &self,
        export: &crate::config::ExportConfig,
        table: Option<&str>,
    ) -> LoadSection {
        let mut eff = match &export.load {
            Some(o) => self.with_override(o),
            None => self.clone(),
        };
        if let (Some(o), Some(t)) = (&export.load, table)
            && let Some(per_table) = o.tables.get(t)
        {
            eff = eff.with_override(per_table);
        }
        eff
    }

    /// The written setting, if any, that deletes files a table may be made of or shapes a table made from copies of them.
    pub(crate) fn shapes_or_deletes(&self) -> Option<&'static str> {
        [
            ("gc_orphans", self.gc_orphans),
            ("partition", self.partition.is_some()),
            (
                "cluster_by",
                matches!(self.cluster_by, KeyColumns::Columns(_)),
            ),
            ("layout", self.layout.is_some()),
            ("deleted_flag", self.deleted_flag == Some(true)),
        ]
        .into_iter()
        .find_map(|(name, written)| written.then_some(name))
    }

    /// This section with one export's [`LoadOverride`] applied: each `Some` replaces, each `None` inherits.
    pub(crate) fn with_override(&self, o: &LoadOverride) -> LoadSection {
        let mut eff = self.clone();
        if let Some(pk) = &o.pk {
            eff.pk = pk.clone();
        }
        if let Some(c) = o.cleanup_source {
            eff.cleanup_source = c;
        }
        if let Some(g) = o.gc_orphans {
            eff.gc_orphans = g;
        }
        if let Some(cb) = &o.cluster_by {
            eff.cluster_by = cb.clone();
        }
        if let Some(d) = o.allow_source_drift {
            eff.allow_source_drift = d;
        }
        if let Some(p) = &o.partition {
            eff.partition.clone_from(p);
        }
        if let Some(l) = o.layout {
            eff.layout = Some(l);
        }
        if let Some(d) = o.deleted_flag {
            eff.deleted_flag = Some(d);
        }
        eff
    }
}

/// A warehouse and its connection config.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LoadTarget {
    Bigquery {
        project: String,
        dataset: String,
    },
    Snowflake {
        account: String,
        user: String,
        private_key_path: String,
        role: Option<String>,
        warehouse: String,
        database: String,
        schema: String,
        storage_integration: String,
    },
    Clickhouse {
        url: crate::secret::Secret,
        database: String,
        user: String,
        password_env: String,
        named_collection: Option<String>,
        ca_file: Option<String>,
        allow_plaintext: bool,
    },
    /// A table made of the exported files themselves, its metadata beside them.
    Iceberg,
}

/// How far a warehouse takes the base-and-buffer layout.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BaseSupport {
    /// No compaction: the changelog and its view are the only layout.
    Never,
    /// A base for every incremental and CDC export unless `load.layout.
    Default,
    /// A written `base_buffer`, or a stream's `backfill:`, makes the base.
    Derived,
}

impl LoadTarget {
    /// The target name the type resolver is keyed on (`ExportTarget::parse`).
    pub fn name(&self) -> &'static str {
        self.kind().label()
    }

    /// The warehouse without its connection.
    pub fn kind(&self) -> LoadTargetKind {
        match self {
            LoadTarget::Bigquery { .. } => LoadTargetKind::Bigquery,
            LoadTarget::Snowflake { .. } => LoadTargetKind::Snowflake,
            LoadTarget::Clickhouse { .. } => LoadTargetKind::Clickhouse,
            LoadTarget::Iceberg => LoadTargetKind::Iceberg,
        }
    }

    /// The place the load writes to, as the warehouse names it.
    pub fn place(&self) -> String {
        match self {
            LoadTarget::Bigquery { project, dataset } => {
                format!("BigQuery dataset `{project}:{dataset}`")
            }
            LoadTarget::Snowflake {
                database, schema, ..
            } => format!("Snowflake schema `{database}.{schema}`"),
            LoadTarget::Clickhouse { database, .. } => format!("ClickHouse database `{database}`"),
            LoadTarget::Iceberg => "Iceberg tables over the exported files".to_string(),
        }
    }

    /// How far this warehouse takes a base and a buffer.
    pub fn base_support(&self) -> BaseSupport {
        match self {
            LoadTarget::Bigquery { .. } => BaseSupport::Derived,
            LoadTarget::Snowflake { .. } => BaseSupport::Default,
            LoadTarget::Clickhouse { .. } | LoadTarget::Iceberg => BaseSupport::Never,
        }
    }

    /// Whether `rivet compact` can merge a buffer into a base on this warehouse.
    pub fn compacts(&self) -> bool {
        self.base_support() != BaseSupport::Never
    }

    /// Whether this warehouse names each job or statement rivet runs (a BigQuery job id, a ClickHouse query id).
    pub fn names_jobs(&self) -> bool {
        matches!(
            self,
            LoadTarget::Bigquery { .. } | LoadTarget::Clickhouse { .. }
        )
    }

    /// Whether a load into this warehouse can read an export staged on `dest`.
    pub fn reads_from(&self, dest: crate::config::DestinationType) -> bool {
        use crate::config::DestinationType;
        match self {
            LoadTarget::Clickhouse { .. } => matches!(
                dest,
                DestinationType::Gcs | DestinationType::S3 | DestinationType::Azure
            ),
            LoadTarget::Bigquery { .. } | LoadTarget::Snowflake { .. } => {
                dest == DestinationType::Gcs
            }
            LoadTarget::Iceberg => matches!(
                dest,
                DestinationType::Local | DestinationType::Gcs | DestinationType::S3
            ),
        }
    }

    /// Where a load into this warehouse reads the exported files, as a refusal lists it.
    pub fn readable_destinations(&self) -> &'static str {
        match self {
            LoadTarget::Bigquery { .. }
            | LoadTarget::Snowflake { .. }
            | LoadTarget::Clickhouse { .. } => {
                "GCS only (Snowflake via storage integration, BigQuery via LOAD DATA; \
                 ClickHouse also reads S3 and Azure). Stage the export to a gcs destination, \
                 or drop the load block."
            }
            LoadTarget::Iceberg => {
                "a local directory, S3 or GCS. Export to one of them, or drop the load block."
            }
        }
    }

    /// Whether the loaded table is made of the exported files, so nothing may delete them after a load.
    pub fn keeps_the_exported_files(&self) -> bool {
        match self {
            LoadTarget::Bigquery { .. }
            | LoadTarget::Snowflake { .. }
            | LoadTarget::Clickhouse { .. } => false,
            LoadTarget::Iceberg => true,
        }
    }

    /// Whether a load renames a column spelled with look-alike letters (only BigQuery's does).
    pub fn renames_lookalikes(&self) -> bool {
        matches!(self, LoadTarget::Bigquery { .. })
    }

    /// Whether one load job may write only a bounded number of partitions (BigQuery: 4,000).
    pub fn budgets_partitions(&self) -> bool {
        matches!(self, LoadTarget::Bigquery { .. })
    }
}

/// Per-export overrides of the top-level [`LoadSection`]: every field optional, `None`
/// inherits. The warehouse is shared, so `target` is not among them.
#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LoadOverride {
    /// Dedup key of this table's current-state view.
    #[serde(default)]
    pub pk: Option<KeyColumns>,
    #[serde(default)]
    pub cleanup_source: Option<bool>,
    #[serde(default)]
    pub gc_orphans: Option<bool>,
    /// `CLUSTER BY` of this table.
    #[serde(default)]
    pub cluster_by: Option<KeyColumns>,
    #[serde(default)]
    pub allow_source_drift: Option<bool>,
    /// Where this table's current state lives; inherits when absent.
    #[serde(default)]
    pub layout: Option<LayoutChoice>,
    /// Whether this table's base carries `__is_deleted`; inherits when absent.
    #[serde(default)]
    pub deleted_flag: Option<bool>,
    /// This table's partitioning; `none` clears an inherited one.
    #[serde(default, deserialize_with = "partition_override")]
    #[schemars(with = "Option<PartitionSetting>")]
    pub partition: Option<Option<PartitionSpec>>,
    /// On a multiplex `tables:` CDC export: the override for ONE captured table,
    /// keyed by its name, layered over this block — six tables through one stream
    /// rarely share a partition column or a key. Every name must be one of the
    /// export's `tables:`; a nested `tables:` is refused.
    #[serde(default)]
    pub tables: std::collections::BTreeMap<String, LoadOverride>,
}

/// Where an incremental or CDC table's CURRENT STATE lives in the warehouse.
///
/// Absent keeps today's rule: a CDC stream with a `backfill:` gets the base and
/// buffer, everything else the changelog and its view. Written, it decides —
/// which is how an ordinary query-based `incremental` export gets a PHYSICAL
/// base that `rivet compact` merges into, instead of a view that re-ranks the
/// whole log on every read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum LayoutChoice {
    /// `<table>` is the dedup VIEW over `<table>__changes`.
    LogView,
    /// `<table>` is a physical base; `<table>__changes` is a disposable buffer
    /// `rivet compact` merges into it and drops.
    BaseBuffer,
}

/// A column list in a `load:` block: `auto` (from the recorded source primary key), `none`, or explicit columns.
#[derive(Debug, Clone, PartialEq, Default)]
pub enum KeyColumns {
    #[default]
    Auto,
    None,
    Columns(Vec<String>),
}

impl KeyColumns {
    /// The key a load declares: its columns, none for `none`, or `None` for `auto` (the source's).
    pub fn declared(self) -> Option<Vec<String>> {
        match self {
            KeyColumns::Columns(cols) => Some(cols),
            KeyColumns::None => Some(Vec::new()),
            KeyColumns::Auto => None,
        }
    }
}

impl<'de> Deserialize<'de> for KeyColumns {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Raw {
            Word(String),
            List(Vec<String>),
        }
        match Raw::deserialize(d)? {
            Raw::Word(w) if w == "auto" => Ok(KeyColumns::Auto),
            Raw::Word(w) if w == "none" => Ok(KeyColumns::None),
            Raw::Word(w) => Err(serde::de::Error::custom(format!(
                "expected `auto`, `none` or a list of columns, got `{w}`"
            ))),
            Raw::List(cols) => Ok(KeyColumns::Columns(cols)),
        }
    }
}

impl JsonSchema for KeyColumns {
    fn schema_name() -> Cow<'static, str> {
        "KeyColumns".into()
    }

    fn json_schema(_: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "description": "`auto` (the source primary key `rivet run` recorded), `none`, or a list of columns",
            "anyOf": [
                { "type": "string", "enum": ["auto", "none"] },
                { "type": "array", "items": { "type": "string" } }
            ]
        })
    }
}

crate::engine::enum_with_all! {
/// A partition granularity: `hour`, `day`, `month` or `year`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, serde::Serialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum Granularity {
    Hour,
    Day,
    Month,
    Year,
}
}

impl Granularity {
    /// The name BigQuery uses in `*_TRUNC(…)` and `timePartitioning.type`.
    pub fn as_sql(self) -> &'static str {
        match self {
            Granularity::Hour => "HOUR",
            Granularity::Day => "DAY",
            Granularity::Month => "MONTH",
            Granularity::Year => "YEAR",
        }
    }

    /// The name as the config writes it.
    pub fn as_str(self) -> &'static str {
        match self {
            Granularity::Hour => "hour",
            Granularity::Day => "day",
            Granularity::Month => "month",
            Granularity::Year => "year",
        }
    }

    /// `HOUR` / `DAY` / `MONTH` / `YEAR` back to a granularity.
    pub fn parse_sql(s: &str) -> Option<Self> {
        match s {
            "HOUR" => Some(Granularity::Hour),
            "DAY" => Some(Granularity::Day),
            "MONTH" => Some(Granularity::Month),
            "YEAR" => Some(Granularity::Year),
            _ => None,
        }
    }

    /// The next coarser granularity, if there is one.
    pub fn coarser(self) -> Option<Self> {
        match self {
            Granularity::Hour => Some(Granularity::Day),
            Granularity::Day => Some(Granularity::Month),
            Granularity::Month => Some(Granularity::Year),
            Granularity::Year => None,
        }
    }
}

/// A `partition:` block: one form plus the table options.
#[derive(Debug, Clone, PartialEq)]
pub struct PartitionSpec {
    pub form: PartitionForm,
    /// `partition_expiration_days`.
    pub expiration_days: Option<u32>,
    /// `require_partition_filter`.
    pub require_filter: bool,
}

crate::engine::enum_with_variant_names! {
/// The one partition form a `partition:` block names.
#[derive(Debug, Clone, PartialEq)]
pub enum PartitionForm {
    /// A DATE / DATETIME / TIMESTAMP column at a granularity.
    Column {
        column: String,
        granularity: Granularity,
    },
    /// An INT64 column in `interval`-wide buckets from `start` up to `end`.
    Range {
        column: String,
        start: i64,
        end: i64,
        interval: i64,
    },
    /// The load time, at a granularity.
    Ingestion(Granularity),
}
}

impl PartitionForm {
    /// The source column the form partitions by, `None` for ingestion time.
    pub fn column(&self) -> Option<&str> {
        match self {
            PartitionForm::Column { column, .. } | PartitionForm::Range { column, .. } => {
                Some(column)
            }
            PartitionForm::Ingestion(_) => None,
        }
    }
}

/// The schema of a `partition:` value: `none`, or a block.
#[derive(JsonSchema)]
#[schemars(untagged)]
#[allow(dead_code)]
enum PartitionSetting {
    None(NoneWord),
    Block(RawPartition),
}

/// The literal `none`.
#[derive(JsonSchema)]
#[schemars(rename_all = "lowercase")]
#[allow(dead_code)]
enum NoneWord {
    None,
}

/// A `partition:` block as written.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct RawPartition {
    /// A DATE / DATETIME / TIMESTAMP column to partition by.
    #[serde(default)]
    column: Option<String>,
    /// `hour` / `day` (default) / `month` / `year`, with `column`.
    #[serde(default)]
    granularity: Option<Granularity>,
    /// Integer-range partitioning of an INT64 column.
    #[serde(default)]
    range: Option<RawRange>,
    /// Partition by load time at this granularity.
    #[serde(default)]
    ingestion: Option<Granularity>,
    /// `partition_expiration_days`.
    #[serde(default)]
    expiration_days: Option<u32>,
    /// `require_partition_filter` on the full-load table.
    #[serde(default)]
    require_filter: bool,
}

/// `range: { column, start, end, interval }`.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct RawRange {
    column: String,
    start: i64,
    end: i64,
    interval: i64,
}

impl RawPartition {
    /// Check the block names exactly one well-formed partition form.
    fn into_spec(self) -> Result<PartitionSpec, String> {
        let one_form =
            || "`partition` takes exactly one of `column`, `range` or `ingestion`".to_string();
        let forms = [
            self.column.is_some(),
            self.range.is_some(),
            self.ingestion.is_some(),
        ]
        .iter()
        .filter(|f| **f)
        .count();
        if forms != 1 {
            return Err(one_form());
        }
        if self.granularity.is_some() && self.column.is_none() {
            return Err(
                "`granularity` goes with `column`; an `ingestion` partition names its \
                 granularity directly (`ingestion: day`)"
                    .to_string(),
            );
        }
        if self.expiration_days == Some(0) {
            return Err(
                "`expiration_days` must be positive; omit it to keep partitions forever"
                    .to_string(),
            );
        }
        if self.range.is_some() && self.expiration_days.is_some() {
            return Err(
                "`expiration_days` does not apply to a `range` partition: BigQuery has no expiry \
                 for integer ranges"
                    .to_string(),
            );
        }
        let form = if let Some(column) = self.column {
            PartitionForm::Column {
                column,
                granularity: self.granularity.unwrap_or(Granularity::Day),
            }
        } else if let Some(r) = self.range {
            if r.interval <= 0 {
                return Err(format!(
                    "`range.interval` must be positive, got {}",
                    r.interval
                ));
            }
            if r.start >= r.end {
                return Err(format!(
                    "`range.start` ({}) must be below `range.end` ({})",
                    r.start, r.end
                ));
            }
            let (span, interval) = (
                i128::from(r.end) - i128::from(r.start),
                i128::from(r.interval),
            );
            let buckets = (span + interval - 1) / interval;
            if buckets > i128::from(MAX_TABLE_PARTITIONS) {
                return Err(format!(
                    "`range` makes {buckets} partitions; BigQuery allows {MAX_TABLE_PARTITIONS} \
                     per table — widen `interval`"
                ));
            }
            PartitionForm::Range {
                column: r.column,
                start: r.start,
                end: r.end,
                interval: r.interval,
            }
        } else {
            PartitionForm::Ingestion(self.ingestion.ok_or_else(one_form)?)
        };
        Ok(PartitionSpec {
            form,
            expiration_days: self.expiration_days,
            require_filter: self.require_filter,
        })
    }
}

/// `none`, or a partition block.
fn partition_setting<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<PartitionSpec>, D::Error> {
    use serde::de::Error;
    #[expect(clippy::wildcard_enum_match_arm)]
    match serde_json::Value::deserialize(d)? {
        serde_json::Value::String(w) if w == "none" => Ok(None),
        serde_json::Value::String(w) => Err(D::Error::custom(format!(
            "expected `none` or a partition block, got `{w}`"
        ))),
        block => {
            let raw: RawPartition = serde_json::from_value(block).map_err(D::Error::custom)?;
            raw.into_spec().map(Some).map_err(D::Error::custom)
        }
    }
}

/// A per-export `partition:` — present means replace, `none` included.
fn partition_override<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<Option<PartitionSpec>>, D::Error> {
    partition_setting(d).map(Some)
}

#[cfg(test)]
mod tests {
    use crate::config::load::{
        Granularity, HOURLY_LIFETIME_DAYS, KeyColumns, LoadOverride, LoadSection, LoadTarget,
        LoadTargetKind, PartitionForm, PartitionSpec,
    };

    /// An hourly table fills its 10,000 partitions in 416 whole days.
    #[test]
    fn an_hourly_table_lasts_416_days() {
        assert_eq!(HOURLY_LIFETIME_DAYS, 416);
    }

    fn section(v: serde_json::Value) -> Result<LoadSection, String> {
        serde_json::from_value::<LoadSection>(v).map_err(|e| e.to_string())
    }

    fn bigquery(extra: serde_json::Value) -> LoadSection {
        let mut v = serde_json::json!({ "target": "bigquery", "project": "p", "dataset": "d" });
        v.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        section(v).unwrap()
    }

    /// Each target names where it writes and which exports it reads.
    #[test]
    fn a_target_names_its_place_and_what_it_reads() {
        let at = |v| section(v).unwrap().target;
        let iceberg = at(serde_json::json!({ "target": "iceberg" }));
        let bq = bigquery(serde_json::json!({})).target;
        assert_eq!(iceberg.place(), "Iceberg tables over the exported files");
        assert_eq!(bq.place(), "BigQuery dataset `p:d`");
        assert!(
            iceberg
                .readable_destinations()
                .starts_with("a local directory, S3 or GCS")
        );
        assert!(bq.readable_destinations().starts_with("GCS only"));
        let kinds = LoadTargetKind::ALL.into_iter();
        let renames: Vec<_> = kinds.filter(|k| k.renames_a_column()).collect();
        assert_eq!(
            renames,
            [LoadTargetKind::Bigquery, LoadTargetKind::Clickhouse]
        );
        let kinds = LoadTargetKind::ALL.into_iter();
        let fills: Vec<_> = kinds.filter(|k| k.fills_an_added_column()).collect();
        assert_eq!(fills, [LoadTargetKind::Clickhouse]);
    }

    /// ClickHouse sees another type; the timestamps are one type to it.
    #[test]
    fn a_load_stops_at_a_retype_only_where_the_warehouse_type_changes() {
        const MICROS: &str = "Timestamp(Microsecond, None)";
        const NANOS: &str = "Timestamp(Nanosecond, None)";
        for (was, now, stops) in [
            ("Int32", "Int64", true),
            ("Int32", "Int32", false),
            (MICROS, NANOS, false),
            (MICROS, "Utf8", true),
            ("Utf8", MICROS, true),
        ] {
            let clickhouse = LoadTargetKind::Clickhouse.stops_at_a_retype(was, now);
            assert_eq!(clickhouse, stops, "{was} to {now}");
            assert!(!LoadTargetKind::Bigquery.stops_at_a_retype(was, now));
        }
    }

    #[test]
    fn a_load_block_needs_its_own_targets_fields_and_none_of_the_others() {
        let bq = bigquery(serde_json::json!({}));
        assert_eq!(
            bq.target,
            LoadTarget::Bigquery {
                project: "p".into(),
                dataset: "d".into()
            }
        );
        let e = section(serde_json::json!({ "target": "bigquery", "project": "p" })).unwrap_err();
        assert!(e.contains("has no `dataset`"), "{e}");
        let e = section(serde_json::json!({
            "target": "snowflake", "account": "a", "user": "u", "private_key_path": "/k.p8",
            "warehouse": "w", "database": "db", "schema": "s", "storage_integration": "si",
            "project": "p"
        }))
        .unwrap_err();
        assert!(
            e.contains("targets `snowflake` but carries `project`, a `bigquery` field"),
            "{e}"
        );
        let e = section(serde_json::json!({ "project": "p", "dataset": "d" })).unwrap_err();
        assert!(e.contains("target"), "{e}");
        let e = section(serde_json::json!({ "target": "redshift" })).unwrap_err();
        assert!(e.contains("redshift"), "{e}");
    }

    fn snowflake(drop: &[&str], extra: serde_json::Value) -> Result<LoadSection, String> {
        let mut v = serde_json::json!({
            "target": "snowflake", "account": "myorg-acct", "user": "RIVET",
            "private_key_path": "/keys/rsa.p8", "warehouse": "w", "database": "db",
            "schema": "s", "storage_integration": "si"
        });
        let map = v.as_object_mut().unwrap();
        map.extend(extra.as_object().unwrap().clone());
        for key in drop {
            map.remove(*key);
        }
        section(v)
    }

    /// A Snowflake block is the key-pair login plus where the load runs; the role is optional.
    #[test]
    fn a_snowflake_block_carries_a_key_pair_login_and_an_optional_role() {
        let want = |role: Option<&str>| LoadTarget::Snowflake {
            account: "myorg-acct".into(),
            user: "RIVET".into(),
            private_key_path: "/keys/rsa.p8".into(),
            role: role.map(str::to_string),
            warehouse: "w".into(),
            database: "db".into(),
            schema: "s".into(),
            storage_integration: "si".into(),
        };
        assert_eq!(
            snowflake(&[], serde_json::json!({})).unwrap().target,
            want(None)
        );
        assert_eq!(
            snowflake(&[], serde_json::json!({ "role": "LOADER" }))
                .unwrap()
                .target,
            want(Some("LOADER"))
        );
        for field in ["account", "user", "private_key_path"] {
            let e = snowflake(&[field], serde_json::json!({})).unwrap_err();
            assert!(e.contains(&format!("has no `{field}`")), "{field}: {e}");
        }
        let e = snowflake(&[], serde_json::json!({ "account": "not an account" })).unwrap_err();
        assert!(e.contains("`load.account`: "), "{e}");
        let e = section(serde_json::json!({
            "target": "bigquery", "project": "p", "dataset": "d", "role": "R"
        }))
        .unwrap_err();
        assert!(e.contains("`role`"), "{e}");
        let e = section(serde_json::json!({
            "target": "bigquery", "project": "p", "dataset": "d", "private_key_path": "/k"
        }))
        .unwrap_err();
        assert!(e.contains("`private_key_path`"), "{e}");
    }

    #[test]
    fn a_typo_in_either_load_block_is_refused() {
        let e = section(serde_json::json!({
            "target": "bigquery", "project": "p", "dataset": "d", "gc_orphan": true
        }))
        .unwrap_err();
        assert!(e.contains("gc_orphan"), "{e}");
        let typo = serde_json::json!({ "pk": ["id"], "cluster_bye": ["x"] });
        assert!(serde_json::from_value::<LoadOverride>(typo).is_err());
        let retarget = serde_json::json!({ "target": "snowflake" });
        assert!(serde_json::from_value::<LoadOverride>(retarget).is_err());
        let ok = serde_json::json!({ "pk": ["id"], "cleanup_source": true });
        assert!(serde_json::from_value::<LoadOverride>(ok).is_ok());
    }

    #[test]
    fn key_columns_read_auto_none_and_lists_and_default_to_auto() {
        let parse = serde_json::from_value::<KeyColumns>;
        assert_eq!(parse(serde_json::json!("auto")).unwrap(), KeyColumns::Auto);
        assert_eq!(parse(serde_json::json!("none")).unwrap(), KeyColumns::None);
        assert_eq!(
            parse(serde_json::json!(["a", "b"])).unwrap(),
            KeyColumns::Columns(vec!["a".into(), "b".into()])
        );
        let err = parse(serde_json::json!("id")).unwrap_err().to_string();
        assert!(err.contains("`auto`, `none` or a list"), "{err}");
        assert_eq!(
            KeyColumns::Columns(vec!["a".into(), "b".into()]).declared(),
            Some(vec!["a".to_string(), "b".to_string()])
        );
        assert_eq!(
            (KeyColumns::Auto.declared(), KeyColumns::None.declared()),
            (None, Some(Vec::new()))
        );
        let defaults = bigquery(serde_json::json!({}));
        assert_eq!(
            (defaults.pk, defaults.cluster_by, defaults.partition),
            (KeyColumns::Auto, KeyColumns::Auto, None)
        );
    }

    #[test]
    fn with_override_replaces_some_fields_and_inherits_the_rest() {
        let top = bigquery(serde_json::json!({
            "cleanup_source": true, "gc_orphans": true, "allow_source_drift": true,
            "pk": ["a"], "cluster_by": ["a"], "partition": { "column": "ts" }
        }));
        let o: LoadOverride = serde_json::from_value(serde_json::json!({
            "pk": ["b"], "cleanup_source": false, "partition": "none"
        }))
        .unwrap();
        let eff = top.with_override(&o);
        assert_eq!(eff.pk, KeyColumns::Columns(vec!["b".into()]));
        assert!(!eff.cleanup_source);
        assert_eq!(eff.partition, None, "`none` clears the inherited partition");
        assert!(eff.gc_orphans && eff.allow_source_drift, "inherited");
        assert_eq!(eff.cluster_by, KeyColumns::Columns(vec!["a".into()]));
        assert_eq!(eff.target, top.target);
        let inherit = top.with_override(&LoadOverride::default());
        assert_eq!(inherit.partition, top.partition);
        let replaced: LoadOverride =
            serde_json::from_value(serde_json::json!({ "partition": { "ingestion": "hour" } }))
                .unwrap();
        assert_eq!(
            top.with_override(&replaced).partition.unwrap().form,
            PartitionForm::Ingestion(Granularity::Hour)
        );
    }

    fn partition_of(block: serde_json::Value) -> Result<Option<PartitionSpec>, String> {
        section(serde_json::json!({
            "target": "bigquery", "project": "p", "dataset": "d", "partition": block
        }))
        .map(|s| s.partition)
    }

    #[test]
    fn partition_block_reads_one_form_and_none() {
        assert_eq!(partition_of(serde_json::json!("none")).unwrap(), None);
        assert_eq!(
            partition_of(serde_json::json!({ "column": "ts" })).unwrap(),
            Some(PartitionSpec {
                form: PartitionForm::Column {
                    column: "ts".into(),
                    granularity: Granularity::Day
                },
                expiration_days: None,
                require_filter: false,
            }),
            "granularity defaults to day"
        );
        let full = partition_of(serde_json::json!({
            "column": "ts", "granularity": "hour", "expiration_days": 30, "require_filter": true
        }))
        .unwrap()
        .unwrap();
        assert_eq!(
            (full.expiration_days, full.require_filter),
            (Some(30), true)
        );
        assert!(matches!(
            full.form,
            PartitionForm::Column {
                granularity: Granularity::Hour,
                ..
            }
        ));
        let range = partition_of(serde_json::json!({
            "range": { "column": "n", "start": 0, "end": 1000, "interval": 10 }
        }))
        .unwrap()
        .unwrap();
        assert_eq!(
            range.form,
            PartitionForm::Range {
                column: "n".into(),
                start: 0,
                end: 1000,
                interval: 10
            }
        );
        assert_eq!(
            partition_of(serde_json::json!({ "ingestion": "month" }))
                .unwrap()
                .unwrap()
                .form,
            PartitionForm::Ingestion(Granularity::Month)
        );
    }

    #[test]
    fn partition_block_refuses_two_forms_bad_ranges_and_zero_expiry() {
        let err = |block| partition_of(block).unwrap_err();
        let e = err(serde_json::json!({ "column": "ts", "ingestion": "day" }));
        assert!(e.contains("exactly one of"), "{e}");
        let e = err(serde_json::json!({}));
        assert!(e.contains("exactly one of"), "{e}");
        let e = err(serde_json::json!({ "ingestion": "day", "granularity": "hour" }));
        assert!(e.contains("`granularity` goes with `column`"), "{e}");
        let e = err(serde_json::json!({ "column": "ts", "granularity": "week" }));
        assert!(e.contains("week"), "{e}");
        let e = err(serde_json::json!({ "column": "ts", "expiration_days": 0 }));
        assert!(e.contains("`expiration_days` must be positive"), "{e}");
        let e = err(serde_json::json!({
            "range": { "column": "n", "start": 0, "end": 100, "interval": 10 },
            "expiration_days": 30
        }));
        assert!(e.contains("does not apply to a `range` partition"), "{e}");
        let e = err(serde_json::json!({ "column": "ts", "expiration_day": 3 }));
        assert!(e.contains("expiration_day"), "{e}");
        let e = err(serde_json::json!("weekly"));
        assert!(e.contains("expected `none` or a partition block"), "{e}");
        let range = |start: i64, end: i64, interval: i64| {
            err(serde_json::json!({
                "range": { "column": "n", "start": start, "end": end, "interval": interval }
            }))
        };
        assert!(range(0, 10, 0).contains("`range.interval` must be positive"));
        assert!(range(10, 10, 1).contains("must be below `range.end`"));
        assert!(range(0, 1_000_000, 1).contains("allows 10000 per table"));
        assert!(
            partition_of(serde_json::json!({
                "range": { "column": "n", "start": 0, "end": 10000, "interval": 1 }
            }))
            .unwrap()
            .is_some(),
            "exactly the cap is allowed"
        );
        let buckets = |start: i64, end: i64, interval: i64| {
            partition_of(serde_json::json!({
                "range": { "column": "n", "start": start, "end": end, "interval": interval }
            }))
            .map(|spec| spec.is_some())
        };
        assert_eq!(
            buckets(5, 10_005, 1),
            Ok(true),
            "the span is end minus start"
        );
        assert_eq!(buckets(0, 70_000, 7), Ok(true), "10000 whole buckets");
        assert!(
            buckets(0, 70_001, 7)
                .unwrap_err()
                .contains("makes 10001 partitions"),
            "a partial last bucket counts"
        );
    }

    #[test]
    fn granularities_round_trip_and_coarsen() {
        assert_eq!(Granularity::Hour.coarser(), Some(Granularity::Day));
        assert_eq!(Granularity::Year.coarser(), None);
        for g in [
            Granularity::Hour,
            Granularity::Day,
            Granularity::Month,
            Granularity::Year,
        ] {
            assert_eq!(Granularity::parse_sql(g.as_sql()), Some(g));
        }
        assert_eq!(Granularity::parse_sql("WEEK"), None);
        assert_eq!(Granularity::Day.as_sql(), "DAY");
        assert_eq!(Granularity::Day.as_str(), "day");
        assert_eq!(HOURLY_LIFETIME_DAYS, 416);
    }

    /// Every `target:` the schema accepts is named where the recipe lists `rivet load`'s targets.
    #[test]
    fn the_idempotent_load_recipe_names_every_load_target() {
        let recipe =
            include_str!("../../../../docs/recipes/idempotent-warehouse-load.md").to_lowercase();
        let schema = serde_json::to_value(schemars::schema_for!(LoadTargetKind)).unwrap();
        let targets: Vec<String> = schema["enum"]
            .as_array()
            .expect("LoadTargetKind is a plain string enum")
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect();
        assert!(targets.len() >= 3, "{schema}");
        let line = |prefix: &str| {
            recipe
                .lines()
                .find(|l| l.starts_with(prefix))
                .unwrap_or_else(|| panic!("no line starting {prefix}"))
                .to_string()
        };
        let heading = line("## the built-in path: `rivet load`");
        let limit = line("- **load targets");
        for t in &targets {
            assert!(heading.contains(t.as_str()), "{t} missing from: {heading}");
            assert!(limit.contains(t.as_str()), "{t} missing from: {limit}");
        }
    }

    #[test]
    fn the_json_schema_documents_the_block_as_written() {
        let schema = schemars::schema_for!(LoadSection);
        let text = serde_json::to_string(&schema).unwrap();
        for key in [
            "\"target\"",
            "\"project\"",
            "\"partition\"",
            "\"cluster_by\"",
            "\"none\"",
        ] {
            assert!(text.contains(key), "{key} missing from {text}");
        }
        let over = serde_json::to_string(&schemars::schema_for!(LoadOverride)).unwrap();
        assert!(
            over.contains("\"partition\"") && !over.contains("\"target\""),
            "{over}"
        );
    }
}

#[cfg(test)]
mod partition_form_tests {

    /// Each warehouse capability, per target, against values written here — not derived from the methods.
    #[test]
    fn warehouse_capabilities_are_what_each_target_can_do() {
        use crate::config::DestinationType;
        let bq = LoadTarget::Bigquery {
            project: "p".into(),
            dataset: "d".into(),
        };
        let sf = LoadTarget::Snowflake {
            account: "a".into(),
            user: "u".into(),
            private_key_path: "/k.p8".into(),
            role: None,
            warehouse: "w".into(),
            database: "d".into(),
            schema: "s".into(),
            storage_integration: "i".into(),
        };
        let ch = LoadTarget::Clickhouse {
            url: "u".into(),
            database: "d".into(),
            user: "u".into(),
            password_env: "P".into(),
            named_collection: None,
            ca_file: None,
            allow_plaintext: false,
        };
        assert_eq!(
            [bq.compacts(), sf.compacts(), ch.compacts()],
            [true, true, false]
        );
        assert_eq!(
            [bq.names_jobs(), sf.names_jobs(), ch.names_jobs()],
            [true, false, true],
            "the Snowflake loader records no statement handle"
        );
        assert_eq!(
            [
                bq.renames_lookalikes(),
                sf.renames_lookalikes(),
                ch.renames_lookalikes()
            ],
            [true, false, false]
        );
        assert_eq!(
            [
                bq.budgets_partitions(),
                sf.budgets_partitions(),
                ch.budgets_partitions()
            ],
            [true, false, false]
        );
        for t in [&bq, &sf] {
            assert!(t.reads_from(DestinationType::Gcs));
            assert!(!t.reads_from(DestinationType::S3) && !t.reads_from(DestinationType::Azure));
        }
        assert!(ch.reads_from(DestinationType::Gcs) && ch.reads_from(DestinationType::S3));
        assert!(ch.reads_from(DestinationType::Azure) && !ch.reads_from(DestinationType::Local));
    }

    use crate::config::load::{Granularity, LoadTarget, PartitionForm};

    /// The column each `partition:` form keys on.
    #[test]
    fn a_partition_form_names_the_column_it_keys_on() {
        let column = PartitionForm::Column {
            column: "created_at".into(),
            granularity: Granularity::Day,
        };
        assert_eq!(column.column(), Some("created_at"));
        let range = PartitionForm::Range {
            column: "bucket".into(),
            start: 0,
            end: 1000,
            interval: 10,
        };
        assert_eq!(range.column(), Some("bucket"));
        assert_eq!(
            PartitionForm::Ingestion(Granularity::Day).column(),
            None,
            "ingestion time is not a source column"
        );
    }
}

#[cfg(test)]
mod server_key_tests {
    use crate::config::load::LoadTargetKind::{Bigquery, Clickhouse, Snowflake};

    /// One server has one key however its address is written, and two servers have two.
    #[test]
    fn a_server_has_one_key_however_its_address_is_written() {
        for (address, key) in [
            ("http://ch-a:8123", "ch-a"),
            ("https://CH-A.:8443/", "ch-a"),
            ("https://ch-a", "ch-a"),
            ("http://ch-a", "ch-a"),
            ("http://user:p%40ss@ch-a:8123/?database=x", "ch-a"),
            ("ch-a", "ch-a"),
            (" ch-a:8123 ", "ch-a"),
            ("http://ch-a:18123", "ch-a:18123"),
            ("ch-a:18123", "ch-a:18123"),
            ("http://[::1]:9000", "[::1]:9000"),
            ("http://ch_b:8123", "ch_b"),
            ("", ""),
            ("http://", ""),
        ] {
            assert_eq!(Clickhouse.server_key(address), key, "{address}");
        }
        for (address, key) in [
            ("MyOrg-Acct", "myorg-acct"),
            ("myorg-my_acct", "myorg-my-acct"),
            ("https://myorg-acct.snowflakecomputing.com", "myorg-acct"),
            ("xy12345.us-east-1", "xy12345.us-east-1"),
            ("not an account", ""),
        ] {
            assert_eq!(Snowflake.server_key(address), key, "{address}");
        }
        assert_eq!(
            Bigquery.server_key("project"),
            "",
            "a table's name holds it"
        );
    }
}
