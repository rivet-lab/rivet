//! Source-database connection config: URL/structured fields, TLS, environment hints.

use percent_encoding::utf8_percent_encode;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize, Serializer};

use crate::config::ExportConfig;
use crate::config::capability::{EngineCapabilities as _, older_limit_sized_batches, url_form};
use crate::config::gcp_secret;
use crate::config::resolve::resolve_env_vars;
use crate::secret::Secret;
use crate::tuning::TuningConfig;
use crate::url_text::{CredentialsEnd, USERINFO, credentials_end};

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

    #[schemars(skip)]
    #[serde(default, skip_serializing)]
    pub environment: Option<crate::tuning::OlderEnvironment>,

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

    /// Read every `document` text back and compare it with the document it was
    /// written from, in batch and in `mode: cdc`: a text that reads back as
    /// another value stops the run instead of being delivered. Costs time (a
    /// local export of a million small documents took 1.8 times as long), so it is off
    /// by default. The checksum of the finished text against the built column is
    /// always on and does not need it.
    #[serde(default)]
    pub verify_json: bool,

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
    /// is time-ordered), which `rivet load` appends rather than overwrites. A
    /// document that appears after a run with an `_id` below the last one read is
    /// never exported (`check` and `run` warn); `mode: cdc` delivers it. For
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
            verify_json: false,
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
#[derive(Debug, Deserialize, Serialize, JsonSchema, Clone, Default, PartialEq, Eq)]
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

impl TlsConfig {
    /// Whether the server's certificate is checked at all, so that `ca_file` has a use.
    pub fn checks_certificate(&self) -> bool {
        !self.accept_invalid_certs
            && match self.mode {
                TlsMode::Disable | TlsMode::Require => false,
                TlsMode::VerifyCa | TlsMode::VerifyFull => true,
            }
    }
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
    /// The tuning `export` runs under: its own over the source's, an older key read as today's settings.
    pub fn tuning_of(&self, export: &ExportConfig) -> Option<TuningConfig> {
        let named = export.tuning.is_some() || self.tuning.is_some();
        (named || self.environment.is_some()).then(|| self.read_tuning(export).0)
    }

    /// The tuning of `export` in today's settings, and what to write in place of each older key.
    pub(super) fn read_tuning(&self, export: &ExportConfig) -> (TuningConfig, Vec<String>) {
        let named =
            crate::tuning::merge_tuning_config(self.tuning.as_ref(), export.tuning.as_ref());
        crate::tuning::in_todays_settings(
            named.unwrap_or_default(),
            self.environment,
            older_limit_sized_batches(self.source_type),
        )
    }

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
                        log::warn!(target: "rivet::config::source", 
                            "source config contains plaintext password -- consider using password_env"
                        );
                    });
                    p.expose().to_string()
                }
                (None, Some(env), None) => crate::host_env::operator_var(env).map_err(|e| {
                    crate::error::coded(
                        crate::error::codes::CONFIG_SECRET_UNSET,
                        format!(
                            "source: env var '{0}' {1} (referenced by password_env).\n  Hint: export the value before running, e.g.\n      export {0}='your-database-password'",
                            env,
                            crate::host_env::why_unreadable(&e)
                        ),
                    )
                })?,
                (None, None, Some(secret)) => gcp_secret::gcp_secret(secret)?
                    .expose()
                    .trim_end_matches(['\r', '\n'])
                    .to_string(),
                (None, None, None) => String::new(),
                _ => crate::config_bail!(
                    crate::error::codes::CONFIG_SOURCE_CONNECTION_INVALID,
                    "source: specify one of 'password', 'password_env' or 'password_secret', not both"
                ),
            });

        let form = url_form(self.source_type);
        let port = self.port.unwrap_or(form.default_port);
        let scheme = form.scheme;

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
        crate::error::or_without("naming the source of the progress", self.try_state_key())
            .unwrap_or_default()
    }

    /// [`Self::state_key`], or why this config names no source.
    pub fn try_state_key(&self) -> crate::error::Result<String> {
        Ok(self.state_keys()?.0)
    }

    /// The key releases up to 0.34.0 stored this source's progress under, from this URL or from its credentials unencoded, where it is not [`Self::state_key`].
    pub fn superseded_state_key(&self) -> Option<String> {
        let (now, was) = self.state_keys().ok()?;
        (was != now).then_some(was)
    }

    /// The key of this source and the one releases up to 0.34.0 cut from the same URL, or from it before its credentials were percent-encoded.
    fn state_keys(&self) -> crate::error::Result<(String, String)> {
        let resolved = self.resolve_url()?;
        let url = resolved.expose();
        let now = source_state_key(self.source_type, url);
        let mut was = masked_state_key(self.source_type, url);
        if was == now
            && let Some(typed) = crate::url_text::with_typed_credentials(url)
        {
            was = masked_state_key(self.source_type, &typed);
        }
        Ok((now, was))
    }

    /// The database this source's URL names, as it is spelled there; a state key folds its case.
    pub fn database_as_spelled(&self) -> Option<String> {
        self.read_in_url(url_database).flatten()
    }

    /// What `read` finds in the resolved URL; `None` where the config names none.
    fn read_in_url<T>(&self, read: fn(&str) -> T) -> Option<T> {
        self.resolve_url().ok().map(|url| read(url.expose()))
    }

    /// The `search_path` this source's URL sets, which decides the schema an unqualified name is read from.
    pub fn search_path(&self) -> String {
        if !url_form(self.source_type).sets_search_path {
            return String::new();
        }
        self.read_in_url(url_search_path).unwrap_or_default()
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
    pub(crate) fn check_url_scheme_offline(&self) -> crate::error::Result<()> {
        if self.has_structured_fields() {
            return Ok(());
        }
        let raw = match (&self.url, &self.url_env, &self.url_file) {
            (Some(_), None, None) => Some(self.inline_url_text()),
            (None, Some(env), None) => crate::host_env::operator_var(env).ok(),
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

        let (raw, inline) = match (&self.url, &self.url_env, &self.url_file, &self.url_secret) {
            (Some(_), None, None, None) => (self.inline_url_text(), true),
            (None, Some(env), None, None) => (
                crate::host_env::operator_var(env).map_err(|e| {
                    crate::error::coded(
                        crate::error::codes::CONFIG_SECRET_UNSET,
                        format!(
                            "source: env var '{0}' {1} (referenced by url_env).\n  Hint: export the value before running, e.g.\n      export {0}='postgresql://user:pass@host:5432/dbname'\n  Or change `url_env: {0}` in your config to a different env var name.",
                            env,
                            crate::host_env::why_unreadable(&e)
                        ),
                    )
                })?,
                false,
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
                false,
            ),
            (None, None, None, Some(secret)) => (
                gcp_secret::gcp_secret(secret)?.expose().trim().to_string(),
                false,
            ),
            _ => crate::config_bail!(crate::error::codes::CONFIG_SOURCE_CONNECTION_INVALID,
                "source: configure exactly one connection method:\n  url_env: DATABASE_URL                          (URL from env var — recommended)\n  url: 'postgresql://user:pass@host:5432/db'      (inline — not recommended for committed configs)\n  url_file: /etc/rivet/source.url                 (URL from file — rotation-friendly)\n  url_secret: projects/<p>/secrets/<s>            (URL from Google Secret Manager)\n  host/user/database/...                          (structured fields under `source:`)"
            ),
        };

        let resolved = if inline { raw } else { resolve_env_vars(&raw)? };

        if let Some(userinfo) = crate::url_text::authority(&resolved).and_then(|a| a.userinfo)
            && userinfo.contains(':')
            && !userinfo.ends_with(':')
            && inline
        {
            static WARNED: std::sync::Once = std::sync::Once::new();
            WARNED.call_once(|| {
                log::warn!(target: "rivet::config::source",
                    "source: inline `url:` in YAML contains a plaintext password — \
                     move it to `url_env: DATABASE_URL` (or `url_file:`) to keep \
                     credentials out of committed configs"
                );
            });
        }

        self.require_url_scheme_matches_type(&resolved)?;
        require_one_reading(&resolved)?;

        Ok(Secret::new(resolved).with_lower_scheme())
    }
}

pub use crate::engine::SourceType;

/// Refuse a URL whose raw separators let it be read as two different servers.
fn require_one_reading(url: &str) -> crate::error::Result<()> {
    if credentials_end(url, crate::redact::has_keyword_password) == CredentialsEnd::Disputed {
        crate::config_bail!(
            crate::error::codes::CONFIG_SOURCE_URL_INVALID,
            "source: the url can be read as two different servers, because a raw `@`, `/`, `?` or \
             `;` stands where a password may hold it — nothing was read or written.\n  \
             Hint: write it as scheme://user:password@host:port/database and percent-encode \
             these characters in the user, the password and the database (`@` as %40, `/` as %2F, \
             `?` as %3F, `#` as %23, `;` as %3B); a `;key=value` property list is not \
             supported. Or use the structured fields (host, user, password_env, database), \
             which need no encoding."
        );
    }
    Ok(())
}

/// `engine://host:port/database` of `url`, credentials, query and fragment dropped.
pub fn source_state_key(source_type: SourceType, url: &str) -> String {
    if let CredentialsEnd::Server(rest) = credentials_end(url, crate::redact::has_keyword_password)
        && seeded!("source-key-password-cut-by-its-text", false, true)
    {
        return key_of_server(source_type, rest);
    }
    masked_state_key(source_type, url)
}

/// The key cut from `url` after its keyword passwords are masked, which is how every URL was read up to 0.34.0.
fn masked_state_key(source_type: SourceType, url: &str) -> String {
    let masked = seeded!(
        "source-key-keyword-password-at",
        url.to_string(),
        crate::redact::redact_keyword_passwords(url)
    );
    key_of_server(source_type, crate::url_text::server_and_path(&masked))
}

/// The state key of `rest`, the text of a URL from its server on.
fn key_of_server(source_type: SourceType, rest: &str) -> String {
    let at_host = rest.split(['?', '#']).next().unwrap_or(rest);
    let key = format!(
        "{}://{}",
        source_type.key_name(),
        at_host.trim_end_matches('/')
    )
    .to_lowercase();
    canonical_source_key(&key)
}

/// Whether a release up to 0.34.0 cut `key` inside a password that holds a `;pwd=`, so that it names no server.
pub fn key_cut_in_a_password(key: &str) -> bool {
    key.contains("://") && key.ends_with("=***")
}

/// A source key in the one spelling it is stored under.
pub fn canonical_source_key(key: &str) -> String {
    let key = crate::redact::redact_keyword_passwords(key);
    let Some((engine, rest)) = key.split_once("://") else {
        return key;
    };
    let Some(port) = SourceType::from_key_name(engine).map(|e| url_form(e).default_port) else {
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

/// The database a URL names, percent-decoded; `None` when its path is empty.
fn url_database(url: &str) -> Option<String> {
    let server = crate::url_text::server_and_path(url);
    let path = server.split(['?', '#']).next()?.split_once('/')?.1;
    let name = percent_encoding::percent_decode_str(path.trim_end_matches('/'))
        .decode_utf8_lossy()
        .into_owned();
    (!name.is_empty()).then_some(name)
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
    value
        .split(|c: char| c.is_whitespace() || matches!(c, '&' | '#'))
        .next()
        .unwrap_or(value)
        .trim_matches(['\'', '"'])
        .to_lowercase()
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
    use crate::config::capability::EngineCapabilities;
    use crate::config::gcp_secret;

    use crate::config::source::{SourceConfig, TlsMode, bracket_ipv6, source_state_key};
    use crate::engine::SourceType;

    #[test]
    fn a_source_state_key_names_the_server_and_database_without_credentials() {
        use crate::config::source::{SourceType, source_state_key};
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
        use crate::config::source::{SourceType, source_state_key, url_form};
        for engine in SourceType::ALL {
            let scheme = url_form(engine).scheme;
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
                        format!("{}://h1:1234{path}", engine.key_name()).to_lowercase(),
                        "{scheme} {userinfo} {tail}"
                    );
                }
            }
        }
    }

    #[test]
    fn a_keyword_password_holding_an_at_sign_stays_out_of_the_source_key() {
        use crate::config::source::{SourceType, source_state_key};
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
        use crate::config::source::{SourceType::*, canonical_source_key, source_state_key};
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
    fn the_database_of_the_url_keeps_its_letter_case() {
        let named = |url: &str| {
            let src: SourceConfig =
                serde_yaml_ng::from_str(&format!("{{type: mysql, url: '{url}'}}")).unwrap();
            src.database_as_spelled()
        };
        for (url, want) in [
            ("mysql://u:p@h:3306/Shop", Some("Shop")),
            ("mysql://u:p@h/shop/?ssl=true", Some("shop")),
            ("mysql://u:p@h/my%20Shop#x", Some("my Shop")),
            ("mysql://u:p@h:3306/", None),
            ("mysql://u:p@h:3306", None),
        ] {
            assert_eq!(named(url).as_deref(), want, "{url}");
        }
    }

    #[test]
    fn a_search_path_set_through_the_url_is_read_and_nothing_else_is() {
        use crate::config::source::{SourceType::*, url_search_path as sp};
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
        use crate::config::source::{SourceType, source_state_key};
        let a = source_state_key(SourceType::Postgres, "postgresql://app:k?9@h1:5432/a");
        let b = source_state_key(SourceType::Postgres, "postgresql://app:k#9@h2:5432/b");
        assert_eq!(a, "postgres://h1:5432/a");
        assert_eq!(b, "postgres://h2:5432/b");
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
        gcp_secret::prime(
            "projects/p/secrets/url-of-test",
            "  postgresql://u:p@db.host:5432/app\n",
        );
        gcp_secret::prime("projects/p/secrets/pw-of-test", "s3cret\r\n");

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

    /// A driver gets the scheme in lower case and the rest of the URL as written.
    #[test]
    fn an_upper_case_scheme_reaches_the_driver_in_lower_case() {
        let read = |url: &str| {
            let mut src = make_source(SourceType::Postgres);
            src.url = Some(url.into());
            src.resolve_url().unwrap().expose().to_string()
        };
        assert_eq!(
            read("POSTGRESQL://U:P@H/Db?X=Y"),
            "postgresql://U:P@H/Db?X=Y"
        );
        assert_eq!(read("Host=H user=U"), "Host=H user=U");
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
        crate::host_env::set("RIVET_TEST_I4_SCHEME_ENV", wrong);
        let env_err = env_src.check_url_scheme_offline();
        crate::host_env::remove("RIVET_TEST_I4_SCHEME_ENV");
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
}
