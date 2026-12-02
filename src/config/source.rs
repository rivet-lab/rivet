//! Source-database connection config: URL/structured fields, TLS, environment hints.

use percent_encoding::utf8_percent_encode;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize, Serializer};

use super::resolve::resolve_env_vars;
use crate::secret::Secret;
use crate::tuning::{TuningConfig, TuningProfile};
use crate::url_text::USERINFO;

#[derive(Debug, Deserialize, Serialize, JsonSchema, Clone)]
#[serde(deny_unknown_fields)]
pub struct SourceConfig {
    #[serde(rename = "type")]
    pub source_type: SourceType,

    #[serde(serialize_with = "serialize_masked_url")]
    pub url: Option<Secret>,
    pub url_env: Option<String>,
    /// File holding the URL; a relative path is read beside the config file, whatever directory rivet starts from.
    pub url_file: Option<String>,
    /// Google Secret Manager secret holding the URL: `projects/<p>/secrets/<s>[/versions/<n>]`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url_secret: Option<String>,

    pub host: Option<String>,
    pub port: Option<u16>,
    pub user: Option<String>,
    #[serde(serialize_with = "serialize_marker")]
    pub password: Option<Secret>,
    pub password_env: Option<String>,
    /// Google Secret Manager secret holding the password: `projects/<p>/secrets/<s>[/versions/<n>]`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password_secret: Option<String>,
    pub database: Option<String>,

    /// Operational profile of the source database.
    ///
    /// Selects the **default** tuning profile when none is explicitly set in
    /// `source.tuning.profile` or `export.tuning.profile`:
    ///
    /// | `environment`           | default profile |
    /// |-------------------------|------------------|
    /// | `production` (default)  | `balanced` (50 ms throttle, 10 k batch, retries) |
    /// | `replica`               | `balanced` |
    /// | `local`                 | `fast` (no throttle, 50 k batch — saves ~30% wall on localhost) |
    ///
    /// Explicit `tuning.profile:` always wins over this hint.
    #[serde(default)]
    pub environment: Option<SourceEnvironment>,

    #[serde(default)]
    pub tuning: Option<TuningConfig>,

    /// Transport security settings (ADR: SecOps). When absent, Rivet connects
    /// without TLS — a warning is emitted so operators are aware. See [`TlsConfig`].
    #[serde(default)]
    pub tls: Option<TlsConfig>,

    /// MongoDB-specific read options (`source.mongo:`). Honoured only when
    /// `type: mongo`; ignored by the SQL engines. See [`MongoConfig`].
    #[serde(default)]
    pub mongo: Option<MongoConfig>,

    /// `grants`: every export reads and delivers only the columns the source account may read: `SELECT` on MySQL, PostgreSQL, SQL Server and Oracle, the fields of a `$project` view on MongoDB.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub columns_from: Option<ColumnsFrom>,
}

/// A URL as a persisted plan holds it: credentials masked.
fn serialize_masked_url<S: Serializer>(url: &Option<Secret>, out: S) -> Result<S::Ok, S::Error> {
    match url {
        Some(u) => out.serialize_some(&crate::redact::redact_artifact_url(u.expose()).0),
        None => out.serialize_none(),
    }
}

/// A secret as a persisted plan holds it: the marker, never the value.
fn serialize_marker<S: Serializer>(value: &Option<Secret>, out: S) -> Result<S::Ok, S::Error> {
    match value {
        Some(_) => out.serialize_some(crate::secret::REDACTED),
        None => out.serialize_none(),
    }
}

/// Where the source's column list comes from.
#[derive(Debug, Deserialize, Serialize, JsonSchema, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ColumnsFrom {
    /// The columns the source account may `SELECT`, as the server judges each one.
    Grants,
}

/// MongoDB read-path knobs. All three address completeness/fidelity of a `full`
/// collection export that the SQL engines get for free from SQL semantics.
#[derive(Debug, Deserialize, Serialize, JsonSchema, Clone)]
#[serde(deny_unknown_fields)]
pub struct MongoConfig {
    /// JSON rendering of the `document` column. `relaxed` (default) keeps common
    /// scalars native (`42`, `"x"`); `canonical` wraps every number
    /// (`{"$numberLong":"…"}`) so Int64/Double round-trip losslessly through a
    /// JSON-number parser that would otherwise clamp values beyond 2^53.
    #[serde(default)]
    pub json: MongoJsonMode,

    /// Read concern for the collection scan. `snapshot` gives a **point-in-time
    /// consistent** full export (no doc missed/double-read under concurrent
    /// writes) — requires MongoDB 5.0+ on a replica set; a standalone rejects it.
    /// Default (`server`) uses the server's default read concern.
    #[serde(default)]
    pub read_concern: MongoReadConcern,

    /// Keep the scan cursor alive past the server's idle timeout (default 10 min)
    /// so a slow destination cannot let the server reap the cursor mid-scan and
    /// silently drop the tail of a large collection. Default: `true`.
    #[serde(default = "default_true")]
    pub no_cursor_timeout: bool,

    /// When set, read the collection with **keyset (seek) pagination** on `_id`
    /// instead of one long-held cursor: each page is a bounded
    /// `find({_id: {$gt: last}}).sort({_id: 1}).limit(page_size)` — an indexed
    /// range scan that becomes one output part file. Bounds longest-query time
    /// (no 35-minute cursor to hit a timeout / snapshot window) and is the base
    /// for parallel `_id`-range reads. Works with any **uniform** `_id` type
    /// (ObjectId — the default — integer, string, date, …); a collection mixing
    /// `_id` type brackets errors with a clear message pointing at the full
    /// ordered scan (Mongo's `$gt` compares only within a type bracket, so a
    /// mixed key would silently drop every bracket but one). Unset ⇒ the
    /// single-cursor full scan.
    #[serde(default)]
    pub page_size: Option<usize>,

    /// With keyset paging (`page_size`), persist the last committed `_id` and
    /// **resume** from it next run — a crashed export continues where it left
    /// off, and a re-run captures only documents inserted since (ObjectId `_id`
    /// is time-ordered), which `rivet load` appends rather than overwrites. For
    /// append-only collections: an update to a document already read is never
    /// re-read, and after a whole re-read (`rivet state reset`) the warehouse view
    /// may serve either copy of a document updated in between. Default `false`
    /// re-reads the whole collection each run (plain `mode: full` semantics). No
    /// effect without `page_size`.
    #[serde(default)]
    pub resume: bool,
}

impl Default for MongoConfig {
    fn default() -> Self {
        Self {
            json: MongoJsonMode::default(),
            read_concern: MongoReadConcern::default(),
            no_cursor_timeout: true,
            page_size: None,
            resume: false,
        }
    }
}

fn default_true() -> bool {
    true
}

/// Extended-JSON rendering mode for the `document` column.
#[derive(Debug, Deserialize, Serialize, JsonSchema, Clone, Copy, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum MongoJsonMode {
    /// Native scalars where possible; `{"$oid":…}`/`{"$date":…}` only for exotic
    /// BSON. Friendliest for `PARSE_JSON`, but Int64 renders as a bare number.
    #[default]
    Relaxed,
    /// Every value type-tagged (`{"$numberLong":…}`, `{"$numberInt":…}`) — a
    /// lossless, bulkier form that survives a double-based JSON-number parser.
    Canonical,
}

/// Read concern applied to the collection scan.
#[derive(Debug, Deserialize, Serialize, JsonSchema, Clone, Copy, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum MongoReadConcern {
    /// The server's default read concern — no point-in-time guarantee across the
    /// scan (a plain `find`, like today).
    #[default]
    Server,
    /// `snapshot` — a consistent point-in-time read for the whole cursor
    /// (MongoDB 5.0+ replica set only).
    Snapshot,
}

/// Operational environment of the source database — drives the default tuning
/// profile when none is explicitly set. Opt-in: existing configs without
/// `environment:` continue to use `balanced` as today.
#[derive(Debug, Deserialize, Serialize, JsonSchema, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum SourceEnvironment {
    /// Localhost / Docker compose / read-only container — no throttle by default
    /// (compiles to `fast` profile defaults). Use when DB load is not a concern.
    Local,
    /// Read replica — `balanced` default. Same throttle as production, but free
    /// to dial up `tuning.batch_size`.
    Replica,
    /// Live production primary — `balanced` default. Bias toward source-safety.
    Production,
}

impl SourceEnvironment {
    /// Default tuning profile selected by this environment when the user has not set `tuning.profile:` explicitly.
    pub fn default_profile(self) -> TuningProfile {
        match self {
            SourceEnvironment::Local => TuningProfile::Fast,
            SourceEnvironment::Replica | SourceEnvironment::Production => TuningProfile::Balanced,
        }
    }
}

/// Transport security for the source database connection.
///
/// Credentials and exported data cross the wire on every connection; without TLS
/// they are visible to anyone on the network path (cloud inter-VPC, cross-AZ, or
/// a compromised upstream). The default for all new connections is
/// [`TlsMode::Require`] when `tls:` is present; setting `tls: { mode: disable }`
/// is explicit opt-out.
///
/// ```yaml
/// source:
///   type: postgres
///   url_env: DATABASE_URL
///   tls:
///     mode: verify-full
///     ca_file: /etc/ssl/certs/rds-ca-2019-root.pem
/// ```
#[derive(Debug, Deserialize, Serialize, JsonSchema, Clone, Default)]
#[serde(deny_unknown_fields)]
pub struct TlsConfig {
    /// Enforcement level. See [`TlsMode`].
    #[serde(default)]
    pub mode: TlsMode,
    /// PEM CA certificate for server verification: the only trust anchor, the system store is not consulted when it is set; a relative path is read beside the config file.
    pub ca_file: Option<String>,
    /// Accept certificates not chained to a trusted CA. Dangerous — disables
    /// server authentication — and only honored when explicitly `true`.
    #[serde(default)]
    pub accept_invalid_certs: bool,
    /// Accept certificates whose subjectAltName does not match the connection
    /// hostname. Dangerous — disables hostname verification.
    #[serde(default)]
    pub accept_invalid_hostnames: bool,
}

/// TLS enforcement mode, mirroring libpq's `sslmode` semantics where possible.
#[derive(
    Debug, Deserialize, Serialize, JsonSchema, Clone, Copy, PartialEq, Eq, Default, clap::ValueEnum,
)]
#[serde(rename_all = "kebab-case")]
pub enum TlsMode {
    /// Plaintext. Use only inside trusted networks (loopback, cgroup-private).
    Disable,
    /// Require a TLS handshake; accept the server certificate without verifying
    /// issuer or hostname. Protects against passive sniffing, not MITM.
    Require,
    /// TLS + verify certificate chains to the configured / system trust store.
    /// Does not check hostname (useful for IP-addressed or internal names).
    VerifyCa,
    /// TLS + verify chain **and** hostname against the server cert's SAN/CN.
    /// Recommended default for production.
    #[default]
    VerifyFull,
}

/// The kebab-case name serde/clap already own.
impl std::fmt::Display for TlsMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            TlsMode::Disable => "disable",
            TlsMode::Require => "require",
            TlsMode::VerifyCa => "verify-ca",
            TlsMode::VerifyFull => "verify-full",
        })
    }
}

impl TlsMode {
    pub fn is_enforced(self) -> bool {
        !matches!(self, TlsMode::Disable)
    }
}

/// An IPv6 literal host in URL form: bracketed, so its colons are not read as a port.
fn bracket_ipv6(host: &str) -> std::borrow::Cow<'_, str> {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]").into()
    } else {
        host.into()
    }
}

impl SourceConfig {
    /// `columns_from: grants` — only the columns the account may read are read and delivered.
    pub fn columns_from_grants(&self) -> bool {
        self.columns_from == Some(ColumnsFrom::Grants)
    }

    /// Return a copy of this config with **all plaintext credential material stripped**, safe to embed in a persisted [`crate::plan::PlanArtifact`] (ADR-0005 PA9).
    pub fn redact_for_artifact(&self) -> (Self, bool) {
        let mut out = self.clone();
        let mut redacted = false;

        if out.password.is_some() {
            out.password = None;
            redacted = true;
        }

        if let Some(ref raw) = out.url {
            let (masked, changed) = crate::redact::redact_artifact_url(raw.expose());
            if changed {
                out.url = Some(masked.into());
                redacted = true;
            }
        }

        (out, redacted)
    }

    pub(crate) fn has_structured_fields(&self) -> bool {
        self.host.is_some()
            || self.user.is_some()
            || self.database.is_some()
            || self.password.is_some()
            || self.password_env.is_some()
            || self.password_secret.is_some()
    }

    pub(crate) fn has_url_fields(&self) -> bool {
        self.url.is_some()
            || self.url_env.is_some()
            || self.url_file.is_some()
            || self.url_secret.is_some()
    }

    fn build_url_from_fields(&self) -> crate::error::Result<Secret> {
        let host = self
            .host
            .as_deref()
            .ok_or_else(|| structured_field_missing("host"))?;
        let user = self
            .user
            .as_deref()
            .ok_or_else(|| structured_field_missing("user"))?;
        let database = self
            .database
            .as_deref()
            .ok_or_else(|| structured_field_missing("database"))?;

        let password: Secret =
            Secret::new(match (&self.password, &self.password_env, &self.password_secret) {
                (Some(p), None, None) => {
                    static WARNED: std::sync::Once = std::sync::Once::new();
                    WARNED.call_once(|| {
                        log::warn!(
                            "source config contains plaintext password -- consider using password_env"
                        );
                    });
                    resolve_env_vars(p.expose())?
                }
                (None, Some(env), None) => std::env::var(env).map_err(|_| {
                    crate::error::coded(
                        crate::error::codes::CONFIG_SECRET_UNSET,
                        format!(
                            "source: env var '{0}' is not set (referenced by password_env).\n  Hint: export the value before running, e.g.\n      export {0}='your-database-password'",
                            env
                        ),
                    )
                })?,
                (None, None, Some(secret)) => super::gcp_secret::gcp_secret(secret)?
                    .expose()
                    .trim_end_matches(['\r', '\n'])
                    .to_string(),
                (None, None, None) => String::new(),
                _ => crate::config_bail!(
                    crate::error::codes::CONFIG_SOURCE_CONNECTION_INVALID,
                    "source: specify one of 'password', 'password_env' or 'password_secret', not both"
                ),
            });

        let port = self.port.unwrap_or(default_port(self.source_type));

        let scheme = match self.source_type {
            SourceType::Postgres => "postgresql",
            SourceType::Mysql => "mysql",
            SourceType::Mssql => "sqlserver",
            SourceType::Oracle => "oracle",
            SourceType::Mongo => "mongodb",
        };

        let user_enc = utf8_percent_encode(user, USERINFO);
        let host = bracket_ipv6(host);
        if password.is_empty() {
            Ok(Secret::new(format!(
                "{}://{}@{}:{}/{}",
                scheme, user_enc, host, port, database
            )))
        } else {
            let pw_enc = utf8_percent_encode(password.expose(), USERINFO);
            Ok(Secret::new(format!(
                "{}://{}:{}@{}:{}/{}",
                scheme, user_enc, pw_enc, host, port, database
            )))
        }
    }

    /// The state key of what reads from here (cursor, crash anchor).
    pub fn state_key(&self) -> String {
        self.try_state_key().unwrap_or_default()
    }

    /// [`Self::state_key`], or why this config names no source.
    pub fn try_state_key(&self) -> crate::error::Result<String> {
        Ok(source_state_key(
            self.source_type,
            self.resolve_url()?.expose(),
        ))
    }

    /// The `search_path` this source's URL sets, which decides the schema an unqualified name is read from.
    pub fn search_path(&self) -> String {
        match self.source_type {
            SourceType::Postgres => self
                .resolve_url()
                .map(|u| url_search_path(u.expose()))
                .unwrap_or_default(),
            _ => String::new(),
        }
    }

    /// Refuse a URL whose scheme names another engine than `source.type`.
    fn require_url_scheme_matches_type(&self, url: &str) -> crate::error::Result<()> {
        if let Some(named) = SourceType::from_url_scheme(url)
            && named != self.source_type
        {
            crate::config_bail!(
                crate::error::codes::CONFIG_SOURCE_URL_SCHEME_MISMATCH,
                "source.type: {} but the url scheme names {} — the two must agree, or the run \
                 would anchor and read one engine while typing the stream as another",
                self.source_type.label(),
                named.label()
            );
        }
        Ok(())
    }

    /// The inline `url:` as text, empty when none is set.
    fn inline_url_text(&self) -> String {
        self.url
            .as_ref()
            .map(|u| u.expose().to_string())
            .unwrap_or_default()
    }

    /// The scheme check of every URL the config holds without I/O: an inline `url:`, a set `url_env` and a readable `url_file`.
    pub fn check_url_scheme_offline(&self) -> crate::error::Result<()> {
        if self.has_structured_fields() {
            return Ok(());
        }
        let raw = match (&self.url, &self.url_env, &self.url_file) {
            (Some(_), None, None) => Some(self.inline_url_text()),
            (None, Some(env), None) => std::env::var(env).ok(),
            (None, None, Some(file)) => std::fs::read_to_string(file).ok(),
            _ => None,
        };
        match raw {
            Some(raw) => self.require_url_scheme_matches_type(raw.trim()),
            None => Ok(()),
        }
    }

    pub fn resolve_url(&self) -> crate::error::Result<Secret> {
        if self.has_url_fields() && self.has_structured_fields() {
            return Err(mixed_connection_methods());
        }

        if self.has_structured_fields() {
            return self.build_url_from_fields();
        }

        #[allow(dead_code)]
        enum UrlSource<'a> {
            InlineYaml,
            EnvVar(&'a str),
            File(&'a str),
            Secret(&'a str),
        }
        let (raw, source) = match (&self.url, &self.url_env, &self.url_file, &self.url_secret) {
            (Some(_), None, None, None) => (self.inline_url_text(), UrlSource::InlineYaml),
            (None, Some(env), None, None) => (
                std::env::var(env).map_err(|_| {
                    crate::error::coded(
                        crate::error::codes::CONFIG_SECRET_UNSET,
                        format!(
                            "source: env var '{0}' is not set (referenced by url_env).\n  Hint: export the value before running, e.g.\n      export {0}='postgresql://user:pass@host:5432/dbname'\n  Or change `url_env: {0}` in your config to a different env var name.",
                            env
                        ),
                    )
                })?,
                UrlSource::EnvVar(env),
            ),
            (None, None, Some(file), None) => (
                std::fs::read_to_string(file)
                    .map_err(|e| {
                        crate::error::coded(
                            crate::error::codes::CONFIG_SECRET_UNSET,
                            format!(
                                "source: cannot read url_file '{}': {}.\n  Hint: ensure the file exists and is readable; the file should contain only the URL on a single line.",
                                file, e
                            ),
                        )
                    })?
                    .trim()
                    .to_string(),
                UrlSource::File(file),
            ),
            (None, None, None, Some(secret)) => (
                super::gcp_secret::gcp_secret(secret)?.expose().trim().to_string(),
                UrlSource::Secret(secret),
            ),
            _ => crate::config_bail!(crate::error::codes::CONFIG_SOURCE_CONNECTION_INVALID,
                "source: configure exactly one connection method:\n  url_env: DATABASE_URL                          (URL from env var — recommended)\n  url: 'postgresql://user:pass@host:5432/db'      (inline — not recommended for committed configs)\n  url_file: /etc/rivet/source.url                 (URL from file — rotation-friendly)\n  url_secret: projects/<p>/secrets/<s>            (URL from Google Secret Manager)\n  host/user/database/...                          (structured fields under `source:`)"
            ),
        };

        let resolved = resolve_env_vars(&raw)?;

        if let Some(userinfo) = crate::url_text::authority(&resolved).and_then(|a| a.userinfo)
            && userinfo.contains(':')
            && !userinfo.ends_with(':')
        {
            match source {
                UrlSource::InlineYaml => {
                    static WARNED: std::sync::Once = std::sync::Once::new();
                    WARNED.call_once(|| {
                        log::warn!(
                            "source: inline `url:` in YAML contains a plaintext password — \
                             move it to `url_env: DATABASE_URL` (or `url_file:`) to keep \
                             credentials out of committed configs"
                        );
                    });
                }
                UrlSource::EnvVar(_) | UrlSource::File(_) | UrlSource::Secret(_) => {}
            }
        }

        self.require_url_scheme_matches_type(&resolved)?;

        Ok(Secret::new(resolved))
    }
}

#[derive(Debug, Deserialize, Serialize, JsonSchema, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum SourceType {
    Postgres,
    Mysql,
    Mssql,
    /// Oracle Database 19c+, read through Oracle's pure-Rust thin driver.
    Oracle,
    /// Document store. Unlike the three SQL engines, MongoDB has no SQL, no
    /// fixed per-collection schema, and no `information_schema` — so the
    /// SQL-shaped read seam (chunked/keyset planning, incremental predicate
    /// building, catalog introspection) does not apply. The OSS source is the
    /// JSON-blob model: each document exports as `_id` + a `document` JSON
    /// column, typing punted downstream. Change streams (CDC) map onto the
    /// canonical `ChangeStream` seam separately.
    Mongo,
}

impl SourceType {
    /// Whether this engine speaks SQL (the relational read seam.
    pub fn is_sql(self) -> bool {
        !matches!(self, SourceType::Mongo)
    }

    /// The engine as `export_metrics.source_type` records it (`postgres`, `mysql`, `mssql`, `mongo`).
    pub fn ledger_label(self) -> String {
        self.label().to_string()
    }

    /// Stable lowercase engine label for metrics, run records and hints.
    pub fn label(self) -> &'static str {
        match self {
            SourceType::Postgres => "postgres",
            SourceType::Mysql => "mysql",
            SourceType::Mssql => "mssql",
            SourceType::Oracle => "oracle",
            SourceType::Mongo => "mongo",
        }
    }

    /// The engine a URL's scheme names (case-insensitive), or `None` for a scheme rivet does not read.
    pub fn from_url_scheme(url: &str) -> Option<SourceType> {
        let (scheme, _) = url.split_once("://")?;
        match scheme.to_ascii_lowercase().as_str() {
            "postgres" | "postgresql" => Some(SourceType::Postgres),
            "mysql" => Some(SourceType::Mysql),
            "sqlserver" | "mssql" => Some(SourceType::Mssql),
            "mongodb" | "mongodb+srv" => Some(SourceType::Mongo),
            "oracle" => Some(SourceType::Oracle),
            _ => None,
        }
    }
}

/// `engine://host:port/database` of `url`, credentials, query and fragment dropped.
pub(crate) fn source_state_key(source_type: SourceType, url: &str) -> String {
    let url = &seeded!(
        "source-key-cut-before-mask",
        crate::redact::redact_keyword_passwords(url),
        crate::redact::redact_query_secrets(url)
    );
    let rest = crate::url_text::server_and_path(url, crate::redact::has_keyword_password);
    let rest = seeded!(
        "source-key-cut-before-mask",
        rest.to_string(),
        crate::redact::redact_keyword_passwords(rest)
    );
    let at_host = rest.split(['?', '#']).next().unwrap_or(&rest);
    let key = format!("{source_type:?}://{}", at_host.trim_end_matches('/')).to_lowercase();
    canonical_source_key(&key)
}

/// The port an engine listens on when a URL names none.
fn default_port(source_type: SourceType) -> u16 {
    match source_type {
        SourceType::Postgres => 5432,
        SourceType::Mysql => 3306,
        SourceType::Mssql => 1433,
        SourceType::Oracle => 1521,
        SourceType::Mongo => 27017,
    }
}

/// A source key in the one spelling it is stored under.
pub(crate) fn canonical_source_key(key: &str) -> String {
    use SourceType::*;
    let key = crate::redact::redact_keyword_passwords(key);
    let Some((engine, rest)) = key.split_once("://") else {
        return key;
    };
    let Some(port) = [Postgres, Mysql, Mssql, Oracle, Mongo]
        .into_iter()
        .find(|t| format!("{t:?}").to_lowercase() == engine)
        .map(default_port)
    else {
        return key;
    };
    let (hosts, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
    if hosts.is_empty() || hosts.contains(['=', ' ', ';']) {
        return key;
    }
    let names_a_port =
        |h: &str| matches!(h.rsplit_once(':'), Some((_, p)) if !p.is_empty() && !p.contains(']'));
    let hosts: Vec<String> = hosts
        .split(',')
        .map(|h| match names_a_port(h) {
            _ if seeded!("source-key-as-spelled", port > 0, false) => h.to_string(),
            true => h.to_string(),
            false => format!("{}:{port}", h.strip_suffix(':').unwrap_or(h)),
        })
        .collect();
    format!("{engine}://{}{path}", hosts.join(","))
}

/// The value a URL (or keyword/value string) gives `search_path` through its `options`, lower-cased.
fn url_search_path(url: &str) -> String {
    let decoded = percent_encoding::percent_decode_str(url).decode_utf8_lossy();
    let Some((_, rest)) = decoded.split_once("search_path") else {
        return String::new();
    };
    let Some(value) = rest.trim_start().strip_prefix('=') else {
        return String::new();
    };
    let end = value
        .find(|c: char| c.is_whitespace() || matches!(c, '&' | '#'))
        .unwrap_or(value.len());
    value[..end].trim_matches(['\'', '"']).to_lowercase()
}

/// The structured `source:` block lacks `field` (`host`, `user` or `database`).
pub(super) fn structured_field_missing(field: &str) -> anyhow::Error {
    let hint = match field {
        "host" => {
            "add `host: localhost` (or your DB host) under `source:` in rivet.yaml.\n  Or switch to URL-based config: `url_env: DATABASE_URL`."
        }
        "user" => "add `user: <username>` under `source:` in rivet.yaml.",
        _ => "add `database: <dbname>` under `source:` in rivet.yaml.",
    };
    crate::error::coded(
        crate::error::codes::CONFIG_SOURCE_CONNECTION_INVALID,
        format!("source: structured config is missing '{field}'.\n  Hint: {hint}"),
    )
}

/// The `source:` block mixes a URL setting with structured fields.
pub(super) fn mixed_connection_methods() -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::CONFIG_SOURCE_CONNECTION_INVALID,
        "source: pick either URL-based config (url/url_env/url_file/url_secret) OR structured fields (host/user/database/port/password_env/password_secret), not both.\n  Hint: remove whichever block you don't want; mixing the two is ambiguous.",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_source_state_key_names_the_server_and_database_without_credentials() {
        use super::{SourceType, source_state_key};
        let k = source_state_key(
            SourceType::Postgres,
            "postgresql://u:secret@Db.host:5432/app?sslmode=require",
        );
        assert_eq!(k, "postgres://db.host:5432/app");
        assert_eq!(
            k,
            source_state_key(
                SourceType::Postgres,
                "postgres://other:pw@db.host:5432/app/"
            )
        );
        assert_ne!(
            k,
            source_state_key(SourceType::Mysql, "mysql://u:secret@db.host:5432/app")
        );
        assert_ne!(
            k,
            source_state_key(SourceType::Postgres, "postgresql://u@db.host:5432/other")
        );
    }

    #[test]
    fn an_at_sign_after_the_authority_does_not_make_two_hosts_one_source() {
        use super::{SourceType::*, source_state_key};
        for (engine, scheme) in [
            (Postgres, "postgresql"),
            (Mysql, "mysql"),
            (Mssql, "sqlserver"),
            (Oracle, "oracle"),
            (Mongo, "mongodb"),
        ] {
            for tail in [
                "/a?application_name=svc@corp",
                "/a?x=u:p@corp",
                "/a#frag@corp",
                "?k=v@corp",
            ] {
                let key = |host: &str, userinfo: &str| {
                    source_state_key(engine, &format!("{scheme}://{userinfo}{host}:1234{tail}"))
                };
                for userinfo in ["", "u:pw@", "u@"] {
                    let (h1, h2) = (key("h1", userinfo), key("h2", userinfo));
                    assert_ne!(h1, h2, "{scheme} {userinfo} {tail}");
                    let path = tail.split(['?', '#']).next().unwrap();
                    assert_eq!(
                        h1,
                        format!("{engine:?}://h1:1234{path}").to_lowercase(),
                        "{scheme} {userinfo} {tail}"
                    );
                }
            }
        }
    }

    #[test]
    fn a_keyword_password_holding_an_at_sign_stays_out_of_the_source_key() {
        use super::{SourceType, source_state_key};
        let k = source_state_key(
            SourceType::Mssql,
            "sqlserver://127.0.0.1:1;databaseName=app;user=sa;password=p@Sekret9;encrypt=true",
        );
        assert!(!k.to_lowercase().contains("sekret9"), "{k}");
        assert_eq!(
            k,
            source_state_key(
                SourceType::Mssql,
                "sqlserver://127.0.0.1:1;databaseName=app;user=sa;password=other;encrypt=true",
            ),
            "the key names the server, not the password"
        );
    }

    #[test]
    fn a_source_key_names_the_default_port_the_url_left_out() {
        use super::{SourceType::*, canonical_source_key, source_state_key};
        for (engine, scheme, port) in [
            (Postgres, "postgresql", 5432),
            (Mysql, "mysql", 3306),
            (Mssql, "sqlserver", 1433),
            (Oracle, "oracle", 1521),
            (Mongo, "mongodb", 27017),
        ] {
            let spelled = source_state_key(engine, &format!("{scheme}://u:pw@Db.Host:{port}/app"));
            let left_out = source_state_key(engine, &format!("{scheme}://u:pw@db.host/app"));
            assert_eq!(left_out, spelled, "{scheme}");
            assert!(
                spelled.ends_with(&format!("://db.host:{port}/app")),
                "{spelled}"
            );
            let stored = spelled.replace(&format!(":{port}"), "");
            assert_eq!(canonical_source_key(&stored), spelled, "stored without it");
            assert_eq!(canonical_source_key(&spelled), spelled);
            assert_ne!(
                source_state_key(engine, &format!("{scheme}://db.host:{}/app", port + 1)),
                spelled,
                "another port is another source"
            );
        }
        let key = |url: &str| source_state_key(Postgres, url);
        assert_eq!(key("postgresql://db.host"), "postgres://db.host:5432");
        assert_eq!(key("postgresql://[::1]/app"), "postgres://[::1]:5432/app");
        assert_eq!(
            key("postgresql://[::1]:6000/app"),
            "postgres://[::1]:6000/app"
        );
        assert_eq!(
            key("postgresql://db.host:/app"),
            "postgres://db.host:5432/app"
        );
        assert_eq!(key("postgresql:///app"), "postgres:///app");
        assert_eq!(
            source_state_key(Mongo, "mongodb://a,b:27018,c/app"),
            "mongo://a:27017,b:27018,c:27017/app"
        );
        assert_eq!(canonical_source_key("pg/db"), "pg/db");
        assert_eq!(canonical_source_key("sqlite://h/db"), "sqlite://h/db");
        assert_eq!(
            source_state_key(Mssql, "Server=tcp:h,1433;Database=app"),
            "mssql://server=tcp:h,1433;database=app"
        );
    }

    #[test]
    fn a_search_path_set_through_the_url_is_read_and_nothing_else_is() {
        use super::{SourceType::*, url_search_path as sp};
        assert_eq!(
            sp("postgresql://h/db?options=-csearch_path%3DSales"),
            "sales"
        );
        assert_eq!(
            sp("postgresql://h/db?options=-c%20search_path%3Da,b&sslmode=require"),
            "a,b"
        );
        assert_eq!(
            sp("host=h dbname=db options='-c search_path=sales'"),
            "sales"
        );
        assert_eq!(
            sp("postgresql://h/db?options=--search_path=sales#frag"),
            "sales"
        );
        assert_eq!(sp("postgresql://h/db?options=-csearch_path%3D\"S\""), "s");
        assert_eq!(sp("postgresql://h/db?sslmode=require"), "");
        assert_eq!(sp("postgresql://h/search_path"), "");
        let mut src = make_source(Postgres);
        src.url = Some("postgresql://u@h/db?options=-csearch_path%3Dsales".into());
        assert_eq!(src.search_path(), "sales");
        assert_eq!(src.try_state_key().unwrap(), "postgres://h:5432/db");
        src.source_type = Mysql;
        src.url = Some("mysql://u@h/db?options=-csearch_path%3Dsales".into());
        assert_eq!(src.search_path(), "", "only PostgreSQL has a search_path");
        src.url = None;
        assert!(src.try_state_key().is_err());
        assert_eq!(src.state_key(), "");
    }

    #[test]
    fn a_raw_query_delimiter_in_the_password_does_not_merge_two_servers_into_one_scope() {
        use super::{SourceType, source_state_key};
        let a = source_state_key(SourceType::Postgres, "postgresql://app:k?9@h1:5432/a");
        let b = source_state_key(SourceType::Postgres, "postgresql://app:k#9@h2:5432/b");
        assert_eq!(a, "postgres://h1:5432/a");
        assert_eq!(b, "postgres://h2:5432/b");
    }

    /// The engines whose URL forms reach the source key, with the scheme each is spelled by.
    const KEYED_SCHEMES: [(SourceType, &str); 5] = [
        (SourceType::Postgres, "postgresql"),
        (SourceType::Mysql, "mysql"),
        (SourceType::Mssql, "sqlserver"),
        (SourceType::Oracle, "oracle"),
        (SourceType::Mongo, "mongodb"),
    ];

    #[test]
    fn a_property_list_url_keeps_its_server_and_database_in_the_key() {
        let key = |host: &str, db: &str| {
            source_state_key(
                SourceType::Mssql,
                &format!(
                    "sqlserver://{host}.database.windows.net:1433;database={db};user=u@srv;password=p"
                ),
            )
        };
        assert_eq!(
            key("srv", "db1"),
            "mssql://srv.database.windows.net:1433;database=db1;user=u@srv;password=***"
        );
        assert_ne!(key("srv", "db1"), key("srv", "db2"));
        assert_ne!(key("srv", "db1"), key("other", "db1"));
        assert!(!key("srv", "db1").contains("password=p"));
    }

    #[test]
    fn a_raw_at_after_a_slash_in_the_password_keeps_its_tail_out_of_the_key() {
        for (engine, scheme) in KEYED_SCHEMES {
            let key = source_state_key(engine, &format!("{scheme}://u:ZQa@/bXK@db:1234/shop"));
            assert!(
                !key.contains("bxk") && !key.contains("zqa") && !key.contains('@'),
                "{scheme}: {key}"
            );
            assert!(key.ends_with("://db:1234/shop"), "{scheme}: {key}");
        }
        assert_eq!(
            source_state_key(SourceType::Postgres, "postgresql://u:p@/db?host=/tmp@x"),
            "postgres:///db"
        );
    }

    #[test]
    fn a_keyword_pair_inside_the_userinfo_is_password_text_and_the_host_survives() {
        for (engine, scheme) in KEYED_SCHEMES {
            let key = |host: &str, pw: &str| {
                source_state_key(engine, &format!("{scheme}://u:{pw}@{host}:1234/db"))
            };
            for pw in ["p;pwd=y", "5;pwd=y", "pwd=abc", "a;password=b;c", "x;k=v"] {
                let k = key("h1", pw);
                assert_eq!(
                    k,
                    format!("{engine:?}://h1:1234/db").to_lowercase(),
                    "{scheme} {pw}"
                );
                assert_ne!(k, key("h2", pw), "{scheme} {pw}");
            }
        }
    }

    #[test]
    fn a_secret_query_value_holding_an_at_is_not_the_end_of_the_userinfo() {
        for (engine, scheme) in KEYED_SCHEMES {
            let key = |host: &str, tail: &str| {
                source_state_key(engine, &format!("{scheme}://u:p/w@{host}:1234/db?{tail}"))
            };
            for tail in ["password=x@y", "token=a@b", "sslpassword=q@r"] {
                assert_eq!(
                    key("h1", tail),
                    format!("{engine:?}://h1:1234/db").to_lowercase(),
                    "{scheme} {tail}"
                );
                assert_ne!(key("h1", tail), key("h2", tail), "{scheme} {tail}");
            }
        }
    }

    #[test]
    fn the_key_of_every_url_form_the_authority_reader_handled_stays_as_it_was() {
        use SourceType::*;
        for (engine, url, want) in [
            (
                Postgres,
                "postgresql://u:pw@h1:5432/db?sslmode=require",
                "postgres://h1:5432/db",
            ),
            (Postgres, "postgresql://u@/db", "postgres:///db"),
            (Postgres, "postgresql:///db", "postgres:///db"),
            (
                Postgres,
                "host=h port=5432 user=u password=p@ss dbname=d",
                "postgres://host=h port=5432 user=u password=*** dbname=d",
            ),
            (
                Postgres,
                "postgresql://host=h password=p@ss dbname=d",
                "postgres://host=h password=*** dbname=d",
            ),
            (
                Mssql,
                "Server=tcp:h,1433;Database=app;User ID=u@srv;Password=p",
                "mssql://server=tcp:h,1433;database=app;user id=u@srv;password=***",
            ),
            (
                Mssql,
                "sqlserver://127.0.0.1:1;databaseName=app;user=sa;password=p@Sekret9;encrypt=true",
                "mssql://127.0.0.1:1;databasename=app;user=sa;password=***;encrypt=true",
            ),
            (
                Mssql,
                "sqlserver://sa:Qm4/Tz8@h:1433/db",
                "mssql://h:1433/db",
            ),
            (
                Mssql,
                "sqlserver://h:1433;database=x",
                "mssql://h:1433;database=x",
            ),
            (
                Mssql,
                "sqlserver://h:1433;database=x;user=u;password=p",
                "mssql://h:1433;database=x;user=u;password=***",
            ),
            (
                Mssql,
                "sqlserver://sa:pw@h:1433;database=x",
                "mssql://h:1433;database=x",
            ),
            (
                Mssql,
                "sqlserver://u%40srv:p@srv.database.windows.net:1433/db1",
                "mssql://srv.database.windows.net:1433/db1",
            ),
            (
                Mssql,
                "sqlserver://u@srv:p@srv.database.windows.net:1433/db1",
                "mssql://srv.database.windows.net:1433/db1",
            ),
            (
                Postgres,
                "postgresql://u:abc==@h/db",
                "postgres://h:5432/db",
            ),
            (
                Mongo,
                "mongodb://u:p@a:1,b:2/db?replicaSet=x",
                "mongo://a:1,b:2/db",
            ),
            (
                Mongo,
                "mongodb+srv://u:p@c.example.net/db",
                "mongo://c.example.net:27017/db",
            ),
            (Postgres, "postgresql://u:p@w@h/db", "postgres://h:5432/db"),
            (
                Postgres,
                "postgresql://app:k?9@h1:5432/a",
                "postgres://h1:5432/a",
            ),
            (Oracle, "oracle://u@h:1521/svc", "oracle://h:1521/svc"),
            (Mysql, "mysql://u:p@h/db?password=zz", "mysql://h:3306/db"),
            (
                Postgres,
                "postgresql://h1/db#frag@x",
                "postgres://h1:5432/db",
            ),
            (
                Postgres,
                "postgresql://h1/db?x=1;password=z",
                "postgres://h1:5432/db",
            ),
        ] {
            assert_eq!(source_state_key(engine, url), want, "{url}");
        }
    }

    #[test]
    fn a_source_key_never_holds_a_password_whatever_separators_it_has() {
        use proptest::prelude::*;
        let separator = prop::sample::select(vec![";pwd=", ";password=", ";k=", ":", "=", ";", ""]);
        proptest!(|(head in "[A-Za-z0-9]{1,4}", sep in separator, tail in "[A-Za-z0-9]{0,4}", db in "[a-z]{1,6}")| {
            let pw = format!("{head}{sep}{tail}");
            for (engine, scheme) in KEYED_SCHEMES {
                let key = source_state_key(engine, &format!("{scheme}://u:{pw}@h1:1234/{db}"));
                prop_assert_eq!(key, format!("{engine:?}://h1:1234/{db}").to_lowercase(), "{} {}", scheme, pw);
            }
        });
    }

    #[test]
    fn an_empty_host_without_a_userinfo_keeps_an_at_in_its_path() {
        for (engine, scheme) in KEYED_SCHEMES {
            let key = |url: &str| source_state_key(engine, url);
            let name = format!("{engine:?}").to_lowercase();
            assert_eq!(
                key(&format!("{scheme}:///a@b/c")),
                format!("{name}:///a@b/c")
            );
            assert_eq!(key(&format!("{scheme}:///a@b")), format!("{name}:///a@b"));
        }
    }

    #[test]
    fn a_megabyte_of_separators_in_a_url_is_keyed_in_linear_time() {
        let big = |unit: &str| unit.repeat(1_000_000 / unit.len());
        let started = std::time::Instant::now();
        for url in [
            format!("sqlserver://h:1;{}@s;password=p", big("a=b;")),
            format!("postgresql://u:{}@h/db", big("p;pwd=y")),
            format!("postgresql://u:p/w@h/db?{}", big("password=a@b&")),
            format!("postgresql://u:p@{}/db", big("@/")),
            format!("postgresql://u:p@/{}", big("a@")),
            format!("postgresql://{}", big("u:p@")),
        ] {
            let key = source_state_key(SourceType::Postgres, &url);
            assert!(key.len() <= url.len());
        }
        assert!(
            started.elapsed() < std::time::Duration::from_secs(30),
            "{:?}",
            started.elapsed()
        );
    }

    #[test]
    fn tls_mode_disable_not_enforced() {
        assert!(!TlsMode::Disable.is_enforced());
    }

    #[test]
    fn tls_mode_require_is_enforced() {
        assert!(TlsMode::Require.is_enforced());
        assert!(TlsMode::VerifyCa.is_enforced());
        assert!(TlsMode::VerifyFull.is_enforced());
    }

    fn make_source(source_type: SourceType) -> SourceConfig {
        SourceConfig {
            source_type,
            url: None,
            url_env: None,
            url_file: None,
            url_secret: None,
            host: None,
            port: None,
            user: None,
            password: None,
            password_env: None,
            password_secret: None,
            database: None,
            environment: None,
            tuning: None,
            tls: None,
            mongo: None,
            columns_from: None,
        }
    }

    /// Whatever credentials and query options a URL carries, the state key never holds them and does not change with them.
    #[test]
    fn a_source_state_key_never_carries_credentials_or_options() {
        use proptest::prelude::*;
        proptest!(|(user in "[a-z][a-z0-9]{0,8}", pw in "[A-Za-z0-9!%]{1,12}",
                    opt in "[a-z]{1,6}=[a-z0-9]{1,6}")| {
            let bare = source_state_key(SourceType::Postgres, "postgresql://db.h:5432/app");
            let full = source_state_key(
                SourceType::Postgres,
                &format!("postgresql://{user}:{pw}@db.h:5432/app?{opt}"),
            );
            prop_assert_eq!(&full, &bare);
            prop_assert!(!full.contains(&pw) || bare.contains(&pw));
        });
    }

    /// Any one structured field makes the source a structured one, so a URL beside it is refused.
    #[test]
    fn any_one_structured_field_beside_a_url_is_refused() {
        type Set = fn(&mut SourceConfig);
        let fields: [(&str, Set); 6] = [
            ("host", |s| s.host = Some("h".into())),
            ("user", |s| s.user = Some("u".into())),
            ("database", |s| s.database = Some("d".into())),
            ("password", |s| s.password = Some("p".into())),
            ("password_env", |s| s.password_env = Some("P".into())),
            ("password_secret", |s| {
                s.password_secret = Some("projects/p/secrets/s".into())
            }),
        ];
        for (name, set) in fields {
            let mut src = make_source(SourceType::Postgres);
            assert!(!src.has_structured_fields());
            set(&mut src);
            assert!(src.has_structured_fields(), "{name}");
            src.url = Some("postgresql://db.host:5432/app".into());
            let err = src.resolve_url().expect_err(name).to_string();
            assert!(err.contains("not both"), "{name}: {err}");
        }
    }

    /// `url_secret` is a URL method and `password_secret` a structured one; each value is trimmed.
    #[test]
    fn a_secret_supplies_the_url_or_the_password() {
        super::super::gcp_secret::prime(
            "projects/p/secrets/url-of-test",
            "  postgresql://u:p@db.host:5432/app\n",
        );
        super::super::gcp_secret::prime("projects/p/secrets/pw-of-test", "s3cret\r\n");

        let mut src = make_source(SourceType::Postgres);
        src.url_secret = Some("projects/p/secrets/url-of-test".into());
        assert!(src.has_url_fields() && !src.has_structured_fields());
        assert_eq!(
            src.resolve_url().unwrap().expose(),
            "postgresql://u:p@db.host:5432/app"
        );
        src.host = Some("h".into());
        let err = src.resolve_url().unwrap_err().to_string();
        assert!(err.contains("not both"), "{err}");

        let mut src = make_source(SourceType::Postgres);
        src.host = Some("db.host".into());
        src.user = Some("u".into());
        src.database = Some("app".into());
        src.password_secret = Some("projects/p/secrets/pw-of-test".into());
        let url = src.resolve_url().unwrap().expose().to_string();
        assert!(url.contains(":s3cret@db.host"), "{url}");
    }

    /// `url_file` is read from disk and trimmed; a missing file is named in the error.
    #[test]
    fn a_url_file_is_read_and_trimmed() {
        let dir = tempfile::TempDir::new().unwrap();
        let file = dir.path().join("source.url");
        std::fs::write(&file, "  postgresql://db.host:5432/app\n").unwrap();
        let mut src = make_source(SourceType::Postgres);
        src.url_file = Some(file.to_string_lossy().into_owned());
        assert_eq!(
            src.resolve_url().unwrap().expose(),
            "postgresql://db.host:5432/app"
        );
        src.url_file = Some(dir.path().join("absent.url").to_string_lossy().into_owned());
        let err = src.resolve_url().unwrap_err().to_string();
        assert!(
            err.contains("cannot read url_file") && err.contains("absent.url"),
            "{err}"
        );
    }

    #[test]
    fn a_source_state_key_is_derived_from_its_resolved_url() {
        let mut src = make_source(SourceType::Postgres);
        src.url = Some("postgresql://u:pw@db.host:5432/app".into());
        assert_eq!(src.state_key(), "postgres://db.host:5432/app");
    }

    /// A keyword/value string keeps its pairs in the key, the password masked; a rotated password keeps the key.
    #[test]
    fn a_source_state_key_masks_a_keyword_value_password() {
        let dsn = |pw: &str| format!("host=Db.Host port=5432 user=App password={pw} dbname=app");
        let key = source_state_key(SourceType::Postgres, &dsn("S3cr3tPw"));
        assert_eq!(
            key,
            "postgres://host=db.host port=5432 user=app password=*** dbname=app"
        );
        assert_eq!(key, source_state_key(SourceType::Postgres, &dsn("rotated")));
        let before_the_mask =
            "postgres://host=db.host port=5432 user=app password=s3cr3tpw dbname=app";
        assert_eq!(
            crate::redact::redact_keyword_passwords(before_the_mask),
            key,
            "a key stored before the mask must mask to today's key (the state store adopts on that)"
        );
        assert_eq!(
            source_state_key(
                SourceType::Postgres,
                "host=Db.Host port=5432 user=App dbname=app"
            ),
            "postgres://host=db.host port=5432 user=app dbname=app",
            "a string with no password is keyed as before"
        );
    }

    #[test]
    fn redact_keyword_value_url_masks_the_password_and_keeps_the_rest() {
        for (raw, want) in [
            (
                "host=h port=5432 user=u password=S3cr3tPw dbname=d",
                "host=h port=5432 user=u password=*** dbname=d",
            ),
            (
                "Server=h,1433;Database=d;User Id=u;PWD=S3cr3tPw;",
                "Server=h,1433;Database=d;User Id=u;PWD=***;",
            ),
            (
                "sqlserver://h:1433;databaseName=app;user=sa;password=p@S3cr3tPw",
                "sqlserver://h:1433;databaseName=app;user=sa;password=***",
            ),
        ] {
            let mut src = make_source(SourceType::Postgres);
            src.url = Some(raw.into());
            let (redacted, flag) = src.redact_for_artifact();
            assert!(flag, "a masked password is flagged: {raw}");
            assert_eq!(
                redacted.url.as_ref().map(|u| u.expose()),
                Some(want),
                "{raw}"
            );
        }
        let mut src = make_source(SourceType::Postgres);
        src.url = Some("host=/var/run/postgresql user=u dbname=d".into());
        let (kept, flag) = src.redact_for_artifact();
        assert!(!flag, "nothing to mask, nothing flagged");
        assert_eq!(
            kept.url.as_ref().map(|u| u.expose()),
            Some("host=/var/run/postgresql user=u dbname=d")
        );
    }

    #[test]
    fn redact_plaintext_password() {
        let mut src = make_source(SourceType::Postgres);
        src.password = Some("s3cr3t".into());
        let (redacted, flag) = src.redact_for_artifact();
        assert!(flag, "redaction should be flagged");
        assert!(
            redacted.password.is_none(),
            "plaintext password must be stripped"
        );
    }

    #[test]
    fn redact_url_with_password() {
        let mut src = make_source(SourceType::Postgres);
        src.url = Some("postgresql://user:hunter2@db.example.com:5432/app".into());
        let (redacted, flag) = src.redact_for_artifact();
        assert!(flag, "URL redaction flagged");
        let url = redacted.url.unwrap().expose().to_string();
        assert!(!url.contains("hunter2"), "password must not appear: {url}");
        assert!(url.contains("REDACTED"), "placeholder must appear: {url}");
        assert!(url.contains("@db.example.com"), "host retained: {url}");
    }

    #[test]
    fn redact_url_without_at_sign_not_flagged() {
        let mut src = make_source(SourceType::Postgres);
        src.url = Some("postgresql://db.example.com:5432/app".into());
        let (_, flag) = src.redact_for_artifact();
        assert!(!flag, "URL with no userinfo must not be flagged");
    }

    #[test]
    fn redact_url_with_user_but_no_password_is_flagged() {
        let mut src = make_source(SourceType::Postgres);
        src.url = Some("postgresql://user@db.example.com:5432/app".into());
        let (redacted, flag) = src.redact_for_artifact();
        assert!(flag, "bare user@ is still userinfo and gets redacted");
        let url = redacted.url.unwrap().expose().to_string();
        assert!(url.contains("REDACTED"), "userinfo replaced: {url}");
        assert!(!url.contains("user@"), "bare username removed: {url}");
    }

    #[test]
    fn redact_env_var_reference_kept_intact() {
        let mut src = make_source(SourceType::Mysql);
        src.url_env = Some("DB_URL".into());
        src.password_env = Some("DB_PASS".into());
        let (redacted, flag) = src.redact_for_artifact();
        assert!(!flag, "env var references are not secrets");
        assert_eq!(redacted.url_env.as_deref(), Some("DB_URL"));
        assert_eq!(redacted.password_env.as_deref(), Some("DB_PASS"));
    }

    #[test]
    fn redact_mysql_url_with_password() {
        let mut src = make_source(SourceType::Mysql);
        src.url = Some("mysql://root:pass@127.0.0.1:3306/mydb".into());
        let (redacted, flag) = src.redact_for_artifact();
        assert!(flag);
        let url = redacted.url.unwrap().expose().to_string();
        assert!(url.contains("REDACTED"), "{url}");
        assert!(!url.contains("pass"), "{url}");
    }

    #[test]
    fn resolve_url_from_structured_fields_postgres() {
        let mut src = make_source(SourceType::Postgres);
        src.host = Some("pg.internal".into());
        src.user = Some("alice".into());
        src.database = Some("warehouse".into());
        src.port = Some(5433);
        let url = src.resolve_url().unwrap().expose().to_string();
        assert_eq!(url, "postgresql://alice@pg.internal:5433/warehouse");
    }

    #[test]
    fn resolve_url_from_structured_fields_defaults_port() {
        let mut src = make_source(SourceType::Mysql);
        src.host = Some("my.internal".into());
        src.user = Some("bob".into());
        src.database = Some("orders".into());
        let url = src.resolve_url().unwrap().expose().to_string();
        assert_eq!(url, "mysql://bob@my.internal:3306/orders");
    }

    #[test]
    fn from_url_scheme_is_the_one_scheme_parser() {
        for (url, want) in [
            ("postgresql://h/db", Some(SourceType::Postgres)),
            ("postgres://h/db", Some(SourceType::Postgres)),
            ("POSTGRESQL://h/db", Some(SourceType::Postgres)),
            ("mysql://h/db", Some(SourceType::Mysql)),
            ("sqlserver://h/db", Some(SourceType::Mssql)),
            ("mssql://h/db", Some(SourceType::Mssql)),
            ("mongodb://h/db", Some(SourceType::Mongo)),
            ("mongodb+srv://h/db", Some(SourceType::Mongo)),
            ("oracle://h/db", Some(SourceType::Oracle)),
            ("ORACLE://h/db", Some(SourceType::Oracle)),
            ("postgresXYZ://h/db", None),
            ("postgres:h/db", None),
            ("redis://h", None),
        ] {
            assert_eq!(SourceType::from_url_scheme(url), want, "{url}");
        }
    }

    #[test]
    fn label_is_the_ledger_spelling_of_every_engine() {
        for (t, want) in [
            (SourceType::Postgres, "postgres"),
            (SourceType::Mysql, "mysql"),
            (SourceType::Mssql, "mssql"),
            (SourceType::Oracle, "oracle"),
            (SourceType::Mongo, "mongo"),
        ] {
            assert_eq!(t.label(), want);
            assert_eq!(t.ledger_label(), want);
        }
    }

    #[test]
    fn resolve_url_refuses_a_scheme_that_names_another_engine() {
        let mut src = make_source(SourceType::Mysql);
        src.url = Some("postgresql://carol@pg.example.com:5432/db".into());
        let err = src
            .resolve_url()
            .expect_err("type mysql, scheme postgresql");
        assert_eq!(
            err.to_string(),
            "source.type: mysql but the url scheme names postgres — the two must agree, or the \
             run would anchor and read one engine while typing the stream as another"
        );
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_CONFIG_SOURCE_URL_SCHEME_MISMATCH")
        );
    }

    #[test]
    fn offline_scheme_check_reads_url_env_and_url_file() {
        let wrong = "postgresql://carol@pg.example.com:5432/db";
        let mut env_src = make_source(SourceType::Mysql);
        env_src.url_env = Some("RIVET_TEST_I4_SCHEME_ENV".into());
        // SAFETY: a name unique to this test, set before the read and removed after.
        unsafe { std::env::set_var("RIVET_TEST_I4_SCHEME_ENV", wrong) };
        let env_err = env_src.check_url_scheme_offline();
        unsafe { std::env::remove_var("RIVET_TEST_I4_SCHEME_ENV") };
        assert_eq!(
            crate::error::error_code(&env_err.expect_err("url_env scheme")),
            Some("RIVET_CONFIG_SOURCE_URL_SCHEME_MISMATCH")
        );

        let path = std::env::temp_dir().join(format!("rivet-i4-scheme-{}.url", std::process::id()));
        std::fs::write(&path, format!("{wrong}\n")).unwrap();
        let mut file_src = make_source(SourceType::Mysql);
        file_src.url_file = Some(path.to_string_lossy().into_owned());
        let file_err = file_src.check_url_scheme_offline();
        std::fs::remove_file(&path).ok();
        assert_eq!(
            crate::error::error_code(&file_err.expect_err("url_file scheme")),
            Some("RIVET_CONFIG_SOURCE_URL_SCHEME_MISMATCH")
        );
    }

    #[test]
    fn resolve_url_admits_a_matching_or_unknown_scheme() {
        let mut src = make_source(SourceType::Mssql);
        src.url = Some("mssql://sa@db:1433/d".into());
        assert!(src.resolve_url().is_ok());
        src.url = Some("jdbc:sqlserver://db:1433".into());
        assert!(
            src.resolve_url().is_ok(),
            "an unknown scheme is the driver's to judge"
        );
    }

    #[test]
    fn resolve_url_direct_url_passthrough() {
        let mut src = make_source(SourceType::Postgres);
        src.url = Some("postgresql://carol@pg.example.com:5432/db".into());
        let url = src.resolve_url().unwrap().expose().to_string();
        assert_eq!(url, "postgresql://carol@pg.example.com:5432/db");
    }

    #[test]
    fn resolve_url_rejects_mixed_url_and_structured() {
        let mut src = make_source(SourceType::Postgres);
        src.url = Some("postgresql://carol@pg.example.com/db".into());
        src.host = Some("other".into());
        let err = src.resolve_url().unwrap_err();
        let msg = format!("{err:#}");
        assert!(
            msg.contains("URL-based") || msg.contains("structured"),
            "{msg}"
        );
    }

    #[test]
    fn resolve_url_rejects_missing_host() {
        let mut src = make_source(SourceType::Postgres);
        src.user = Some("alice".into());
        src.database = Some("warehouse".into());
        let err = src.resolve_url().unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("host"), "{msg}");
    }

    fn any_userinfo(url: &str) -> Option<(usize, usize)> {
        crate::url_text::credential_span(url, crate::url_text::Mask::AnyUserinfo)
    }

    #[test]
    fn any_userinfo_detects_password_in_url() {
        let url = "postgresql://user:pass@host/db";
        let result = any_userinfo(url);
        assert!(result.is_some(), "should detect user:pass@");
    }

    #[test]
    fn a_raw_delimiter_or_query_password_never_reaches_the_plan_artifact() {
        for (url, secret) in [
            ("postgresql://app:a/b@db.example.com:5432/prod", "a/b"),
            ("postgresql://app:a?b@db.example.com:5432/prod", "a?b"),
            ("postgresql://app:a#b@db.example.com:5432/prod", "a#b"),
            (
                "postgresql://db.example.com/prod?user=app&password=s3cret",
                "s3cret",
            ),
        ] {
            let mut src = make_source(SourceType::Postgres);
            src.url = Some(url.into());
            let (redacted, flag) = src.redact_for_artifact();
            let out = redacted.url.unwrap().expose().to_string();
            assert!(flag, "{url} must be flagged");
            assert!(!out.contains(secret), "{secret} leaked: {out}");
            assert!(out.contains("db.example.com"), "host kept: {out}");
        }
    }

    #[test]
    fn any_userinfo_no_password_no_at_returns_none() {
        assert!(any_userinfo("postgresql://host/db").is_none());
    }

    #[test]
    fn any_userinfo_user_only_at_sign_matches() {
        let url = "postgresql://user@host/db";
        assert!(any_userinfo(url).is_some(), "bare user@ should match");
    }

    #[test]
    fn any_userinfo_no_at_sign_returns_none() {
        assert!(any_userinfo("postgresql://db.example.com:5432/app").is_none());
    }

    #[test]
    fn sec_artifact_redaction_password_with_at() {
        let mut src = make_source(SourceType::Postgres);
        src.url = Some("postgresql://rivet:p@ssw0rd@db.example.com:5432/orders".into());
        let (redacted, flag) = src.redact_for_artifact();
        assert!(flag, "URL with userinfo must be flagged as redacted");
        let url = redacted
            .url
            .expect("url retained after redaction")
            .expose()
            .to_string();
        assert!(
            !url.contains("ssw0rd"),
            "password tail after embedded @ must not leak into artifact: {url}"
        );
        assert!(
            !url.contains("p@ssw0rd"),
            "full password must not leak into artifact: {url}"
        );
        assert!(url.contains("REDACTED"), "placeholder must appear: {url}");
        assert!(
            url.contains("@db.example.com:5432/orders"),
            "host and path must be retained: {url}"
        );
    }

    #[test]
    fn a_structured_ipv6_host_is_bracketed() {
        assert_eq!(bracket_ipv6("::1"), "[::1]");
        assert_eq!(bracket_ipv6("[::1]"), "[::1]");
        assert_eq!(bracket_ipv6("db.example"), "db.example");
    }

    #[test]
    fn build_url_percent_encodes_userinfo_so_delimiters_cant_leak() {
        let mut src = make_source(SourceType::Postgres);
        src.host = Some("db.example.com".into());
        src.user = Some("rivet".into());
        src.password = Some("pa/s:s@w?rd#x".into());
        src.database = Some("orders".into());
        let url = src
            .resolve_url()
            .expect("url built from fields")
            .expose()
            .to_string();
        assert!(
            !url.contains("pa/s:s@w?rd#x"),
            "raw password with delimiters must not appear un-encoded: {url}"
        );
        assert!(
            url.contains("pa%2Fs%3As%40w%3Frd%23x"),
            "userinfo must be percent-encoded: {url}"
        );
    }

    #[test]
    fn mssql_url_from_fields_roundtrips_through_parse_mssql_url() {
        let mut src = make_source(SourceType::Mssql);
        src.host = Some("db.internal".into());
        src.user = Some(r"dom\svc".into());
        src.password = Some("p:a/s@s?w#d!%x".into());
        src.database = Some("rivet".into());
        let url = src
            .resolve_url()
            .expect("mssql url built from fields")
            .expose()
            .to_string();
        let parsed =
            crate::source::mssql::parse_mssql_url(&url).expect("built mssql url must parse back");
        assert_eq!(parsed.user, r"dom\svc", "user round-trips");
        assert_eq!(
            parsed.password, "p:a/s@s?w#d!%x",
            "every URL-delimiter char must survive the encode→decode round-trip"
        );
        assert_eq!(parsed.database, "rivet");
    }

    /// A password holding every URL delimiter survives fields -> URL -> `parse_oracle_url`.
    #[cfg(feature = "oracle")]
    #[test]
    fn oracle_url_from_fields_roundtrips_through_parse_oracle_url() {
        let mut src = make_source(SourceType::Oracle);
        src.host = Some("db.internal".into());
        src.user = Some("app@x".into());
        src.password = Some("p:a/s@s?w#d!%x".into());
        src.database = Some("FREEPDB1".into());
        let url = src
            .resolve_url()
            .expect("oracle url built from fields")
            .expose()
            .to_string();
        let parsed = crate::source::oracle::parse_oracle_url(&url).expect("it parses back");
        assert_eq!(parsed.user, "app@x");
        assert_eq!(parsed.password.expose(), "p:a/s@s?w#d!%x");
        assert_eq!(parsed.service, "FREEPDB1");
    }
}
