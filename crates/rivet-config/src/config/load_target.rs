//! The warehouse a `load:` block names: which one it is, its connection, and how far it takes a base and a buffer.

use crate::config::load::RawLoadSection;
use crate::config::snowflake_account;
use schemars::JsonSchema;
use serde::Deserialize;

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

    /// How far this warehouse takes a base and a buffer, the one answer a config is checked against.
    pub fn base_support(self) -> BaseSupport {
        match self {
            LoadTargetKind::Bigquery => BaseSupport::Derived,
            LoadTargetKind::Snowflake => BaseSupport::Default,
            LoadTargetKind::Clickhouse => BaseSupport::Never,
            LoadTargetKind::Iceberg => BaseSupport::TheFiles,
        }
    }

    /// Connection keys a `load:` block of this target loads with, for a probe config.
    pub(super) fn sample_connection(self) -> &'static str {
        match self {
            LoadTargetKind::Bigquery => "project: p, dataset: d",
            LoadTargetKind::Snowflake => {
                "account: a, user: u, private_key_path: k.p8, warehouse: w, database: d, schema: s, \
                 storage_integration: i"
            }
            LoadTargetKind::Clickhouse => {
                "url: \"http://localhost:8123\", database: d, user: u, password_env: CH_PASSWORD"
            }
            LoadTargetKind::Iceberg => "",
        }
    }
}

/// Refuse a `load:` block that names another warehouse's field or misses one of its own target's.
pub(super) fn refuse_foreign_fields(r: &RawLoadSection) -> Result<(), String> {
    let name = r.target.label();
    let plaintext: [(&str, bool, &[LoadTargetKind]); 1] = [(
        "allow_plaintext",
        r.allow_plaintext.is_some(),
        &[LoadTargetKind::Clickhouse],
    )];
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
    let foreign = plaintext
        .iter()
        .chain(fields.iter())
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

/// The warehouse `r` names, with the connection its own fields give.
pub(super) fn target_of(r: &RawLoadSection) -> Result<LoadTarget, String> {
    let take = |v: &Option<String>| v.clone().unwrap_or_default();
    Ok(match r.target {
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
    })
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
    /// The table is made of the exported files: no base, no buffer, and nothing may delete the files after a load.
    TheFiles,
}

impl BaseSupport {
    /// Whether `rivet compact` can merge a buffer into a base.
    pub fn compacts(self) -> bool {
        match self {
            BaseSupport::Default | BaseSupport::Derived => true,
            BaseSupport::Never | BaseSupport::TheFiles => false,
        }
    }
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

    /// How far this warehouse takes a base and a buffer.
    pub fn base_support(&self) -> BaseSupport {
        self.kind().base_support()
    }

    /// The names the tables of this target stand under, outermost first.
    pub fn namespace(&self) -> Vec<&str> {
        match self {
            LoadTarget::Bigquery { project, dataset } => vec![project, dataset],
            LoadTarget::Snowflake {
                database, schema, ..
            } => vec![database, schema],
            LoadTarget::Clickhouse { database, .. } => vec![database],
            LoadTarget::Iceberg => Vec::new(),
        }
    }

    /// The files this target names, each with its key.
    pub(crate) fn files_mut(&mut self) -> Vec<(&'static str, &mut String)> {
        match self {
            LoadTarget::Bigquery { .. } | LoadTarget::Iceberg => Vec::new(),
            LoadTarget::Snowflake {
                private_key_path, ..
            } => vec![("private_key_path", private_key_path)],
            LoadTarget::Clickhouse { ca_file, .. } => {
                ca_file.iter_mut().map(|file| ("ca_file", file)).collect()
            }
        }
    }

    /// Refuse a server address that would carry the login or the data in clear text to another host.
    pub(crate) fn refuse_remote_plaintext(&self) -> crate::error::Result<()> {
        match self {
            LoadTarget::Bigquery { .. } | LoadTarget::Snowflake { .. } | LoadTarget::Iceberg => {
                Ok(())
            }
            LoadTarget::Clickhouse {
                url,
                allow_plaintext,
                ..
            } => crate::config::url::require_https_clickhouse_url(url, *allow_plaintext),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::config::load_target::{BaseSupport, LoadTargetKind};

    /// A base is taken where `rivet compact` merges one, against values written here.
    #[test]
    fn a_warehouse_takes_a_base_where_compact_merges_one() {
        let support = LoadTargetKind::ALL.map(|kind| (kind.label(), kind.base_support()));
        assert_eq!(
            support,
            [
                ("bigquery", BaseSupport::Derived),
                ("snowflake", BaseSupport::Default),
                ("clickhouse", BaseSupport::Never),
                ("iceberg", BaseSupport::TheFiles),
            ]
        );
        let compacts = support.map(|(_, support)| support.compacts());
        assert_eq!(compacts, [true, true, false, false]);
    }
}
