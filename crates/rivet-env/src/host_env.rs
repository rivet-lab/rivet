//! The one module of the product that reads the process environment: `EnvVar` names every fixed variable, `operator_var` reads a name the operator chose.

use std::collections::BTreeSet;
use std::env::VarError;
use std::ffi::OsString;
use std::sync::{Mutex, PoisonError};

#[cfg(any(test, feature = "testkit"))]
use std::collections::BTreeMap;

/// The variables the operator's config names as holding a credential.
static CREDENTIAL_NAMES: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());

#[cfg(any(test, feature = "testkit"))]
static OVERLAY: Mutex<BTreeMap<String, Option<String>>> = Mutex::new(BTreeMap::new());

/// Declares `EnvVar` from rows `Variant => "NAME";`, each under its one-line doc, which is also its row in docs/reference/environment.md.
macro_rules! env_vars {
    ($(#[doc = $doc:literal] $variant:ident => $name:literal;)+) => {
        /// A process environment variable the product reads by a fixed name.
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum EnvVar {
            $(#[doc = $doc] $variant),+
        }

        impl EnvVar {
            /// Every variant, in declaration order.
            pub const ALL: [EnvVar; [$($name),+].len()] = [$(EnvVar::$variant),+];

            /// The variable's name in the process environment.
            pub const fn name(self) -> &'static str {
                match self {
                    $(EnvVar::$variant => $name),+
                }
            }

            /// What the variable does, as its row in docs/reference/environment.md says it.
            pub const fn doc(self) -> &'static str {
                match self {
                    $(EnvVar::$variant => $doc),+
                }
            }
        }
    };
}

env_vars! {
    /// PostgreSQL URL (`postgres://` or `postgresql://`) or `sqlite:<path>` of the state backend; unset or empty keeps the SQLite file beside the config, any other value is refused.
    StateUrl => "RIVET_STATE_URL";
    /// Default of `--lock-wait`: seconds to wait for a run or load lease another rivet process holds.
    LockWait => "RIVET_LOCK_WAIT";
    /// Default of `--run-id` for `rivet load` and `rivet compact`: the correlation id stamped on warehouse jobs.
    RunId => "RIVET_RUN_ID";
    /// Default of `rivet-mcp --pg-url`, ignored when `--config` names a PostgreSQL source; also the name the example configs give `url_env`.
    DatabaseUrl => "DATABASE_URL";
    /// The pgBouncer admin console URL the MCP pgBouncer tools connect to.
    PgbouncerAdminUrl => "PGBOUNCER_ADMIN_URL";
    /// The BigQuery job location; unset or empty lets BigQuery choose.
    BqLocation => "RIVET_BQ_LOCATION";
    /// The BigQuery REST endpoint, in place of the Google API.
    BqApiEndpoint => "RIVET_BQ_API_ENDPOINT";
    /// A static BigQuery access token, used in place of the destination credential.
    BqAccessToken => "RIVET_BQ_ACCESS_TOKEN";
    /// Overrides the Snowflake `account` of the load config when set and not blank.
    SnowflakeAccount => "RIVET_SNOWFLAKE_ACCOUNT";
    /// Overrides the Snowflake `user` of the load config when set and not blank.
    SnowflakeUser => "RIVET_SNOWFLAKE_USER";
    /// Overrides the Snowflake `private_key_path` of the load config when set and not blank.
    SnowflakeKey => "RIVET_SNOWFLAKE_KEY";
    /// Overrides the Snowflake `role` of the load config when set and not blank.
    SnowflakeRole => "RIVET_SNOWFLAKE_ROLE";
    /// The pipelined write path: `0` turns it off, a number sets the encode channel depth.
    PipelineWrites => "RIVET_PIPELINE_WRITES";
    /// The most rows one CDC transaction may hold in memory.
    CdcMaxTxRows => "RIVET_CDC_MAX_TX_ROWS";
    /// The most bytes one CDC transaction may hold in memory.
    CdcMaxTxBytes => "RIVET_CDC_MAX_TX_BYTES";
    /// The directory a large CDC transaction spills to; `0`, `false`, `off` or `no` turns spilling off. Unset or empty: MySQL, PostgreSQL, Oracle and SQL Server spill beside the checkpoint, MongoDB holds no transaction and does not spill.
    CdcSpillDir => "RIVET_CDC_SPILL_DIR";
    /// Seconds a PostgreSQL state lease outlives its last renewal (default 30).
    StateLeaseTtlS => "RIVET_STATE_LEASE_TTL_S";
    /// Milliseconds between two samples of the adaptive governor.
    GovernorIntervalMs => "RIVET_GOVERNOR_INTERVAL_MS";
    /// The Google service-account key file of Application Default Credentials.
    GoogleApplicationCredentials => "GOOGLE_APPLICATION_CREDENTIALS";
    /// The Windows config directory that holds the gcloud ADC file.
    AppData => "APPDATA";
    /// The config directory that holds the gcloud ADC file, before `HOME`.
    XdgConfigHome => "XDG_CONFIG_HOME";
    /// The home directory whose `.config/gcloud` holds the ADC file.
    Home => "HOME";
    /// Log level: `error`, `warn` (default), `info`, `debug` or `trace`.
    RustLog => "RUST_LOG";
    /// Whether log lines are styled: `auto`, `always` or `never`.
    RustLogStyle => "RUST_LOG_STYLE";
    /// Set by a parent rivet on a child it spawns: the child emits progress events on stdout.
    IpcEvents => "RIVET_IPC_EVENTS";
    /// Set by a parent rivet on a child it spawns: sibling processes share the server-counter windows.
    ConcurrentSiblings => "RIVET_CONCURRENT_SIBLINGS";
    /// Set by a parent rivet on a child it spawns: the parent owns the run-over-run throughput self-check.
    ParentOwnsSelfCheck => "RIVET_PARENT_OWNS_SELF_CHECK";
    /// Test hook: the point at which a run panics or exits.
    TestPanicAt => "RIVET_TEST_PANIC_AT";
    /// Test hook: `point:millis`, the point at which a run pauses and for how long.
    TestPauseAt => "RIVET_TEST_PAUSE_AT";
    /// Test hook: the file a paused run writes when its pause starts.
    TestPauseMarker => "RIVET_TEST_PAUSE_MARKER";
    /// Test hook: the point at which a run returns an injected error.
    TestErrorAt => "RIVET_TEST_ERROR_AT";
    /// Test hook: the point at which a run returns one retryable error.
    TestTransientOnce => "RIVET_TEST_TRANSIENT_ONCE";
    /// Test hook: the point at which a run blocks.
    TestBlockAt => "RIVET_TEST_BLOCK_AT";
    /// Test hook: how long a run blocks at `RIVET_TEST_BLOCK_AT`, in milliseconds (default 10000).
    TestBlockMs => "RIVET_TEST_BLOCK_MS";
    /// Test hook: the retained-WAL bytes past which a replication slot fails the check.
    TestSlotWalBar => "RIVET_TEST_SLOT_WAL_BAR";
    /// Test hook of a `seeded` build: the seeded defects that are on, comma-separated.
    Seed => "RIVET_SEED";
    /// Tests only: the PostgreSQL state URL of the test stand.
    TestStateUrl => "RIVET_TEST_STATE_URL";
    /// Tests only: the BigQuery dataset of the test stand.
    BqTestDataset => "RIVET_BQ_TEST_DATASET";
    /// Tests only: the BigQuery project of the live tests.
    BigqueryTestProject => "BIGQUERY_TEST_PROJECT";
    /// Tests only: the BigQuery location of the live tests.
    BigqueryTestLocation => "BIGQUERY_TEST_LOCATION";
    /// Tests only: the Snowflake warehouse of the live tests.
    SfTestWarehouse => "RIVET_SF_TEST_WAREHOUSE";
    /// Tests only: the Snowflake database of the live tests.
    SfTestDatabase => "RIVET_SF_TEST_DATABASE";
    /// Tests only: the Snowflake schema of the live tests.
    SfTestSchema => "RIVET_SF_TEST_SCHEMA";
    /// Tests only: the file live-test skips are appended to.
    SkipLog => "RIVET_SKIP_LOG";
    /// Tests only: the cargo target directory that holds the default skip log.
    CargoTargetDir => "CARGO_TARGET_DIR";
    /// Tests only: print the CDC spill measurements.
    Measure => "RIVET_MEASURE";
    /// Tests only: `1` rewrites the CDC spill fixtures.
    RegenerateFixtures => "RIVET_REGENERATE_FIXTURES";
    /// Tests only: the AWS profile a test reads back to prove rivet left it unchanged.
    AwsProfile => "AWS_PROFILE";
}

impl EnvVar {
    /// The variable's value in the process environment, or the test overlay's value for it.
    pub fn var(self) -> Result<String, VarError> {
        operator_var(self.name())
    }

    /// The variable's raw value in the process environment, or the test overlay's value for it.
    pub fn var_os(self) -> Option<OsString> {
        #[cfg(any(test, feature = "testkit"))]
        if let Some(shown) = overlay(self.name()) {
            return shown.map(OsString::from);
        }
        std::env::var_os(self.name())
    }
}

/// The test overlay's entry for `name`: `Some(None)` when a test unset it.
#[cfg(any(test, feature = "testkit"))]
fn overlay(name: &str) -> Option<Option<String>> {
    OVERLAY
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(name)
        .cloned()
}

/// The value of the variable the operator named in config or on the command line, or the test overlay's value for it.
pub fn operator_var(name: &str) -> Result<String, VarError> {
    #[cfg(any(test, feature = "testkit"))]
    if let Some(shown) = overlay(name) {
        return shown.ok_or(VarError::NotPresent);
    }
    std::env::var(name)
}

/// Record that the variable `name` holds a credential of this config.
pub fn note_credential(name: &str) {
    CREDENTIAL_NAMES
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(name.to_string());
}

/// The variables another vendor's program has no use for: rivet's own, the two that hold a database URL, and every one the config names as a credential.
pub fn withheld_from_a_child() -> BTreeSet<String> {
    let own = EnvVar::ALL.into_iter().map(EnvVar::name).filter(|name| {
        name.starts_with("RIVET_")
            || [EnvVar::DatabaseUrl, EnvVar::PgbouncerAdminUrl]
                .iter()
                .any(|url| url.name() == *name)
    });
    let noted = CREDENTIAL_NAMES
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    own.map(str::to_string)
        .chain(noted.iter().cloned())
        .collect()
}

/// Why a variable gave no value, never quoting it: the standard library's own text prints a value that is not UTF-8.
pub fn why_unreadable(e: &VarError) -> &'static str {
    match e {
        VarError::NotPresent => "is not set",
        VarError::NotUnicode(_) => "is set to a value that is not UTF-8 text",
    }
}

/// Make `name` read as `value` for the rest of this test binary.
#[cfg(any(test, feature = "testkit"))]
pub fn set(name: impl AsRef<str>, value: impl AsRef<str>) {
    OVERLAY
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(name.as_ref().to_string(), Some(value.as_ref().to_string()));
}

/// Make `name` read as unset for the rest of this test binary.
#[cfg(any(test, feature = "testkit"))]
pub fn remove(name: impl AsRef<str>) {
    OVERLAY
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(name.as_ref().to_string(), None);
}

#[cfg(test)]
mod tests {
    use crate::host_env::{
        EnvVar, note_credential, remove, set, why_unreadable, withheld_from_a_child,
    };
    use std::env::VarError;
    use std::ffi::OsString;

    /// `var_os` returns the overlay's value for a variable and nothing once it is removed.
    #[test]
    fn var_os_reads_the_overlay_and_its_removal() {
        set(EnvVar::TestSlotWalBar.name(), "7");
        assert_eq!(EnvVar::TestSlotWalBar.var_os(), Some(OsString::from("7")));
        remove(EnvVar::TestSlotWalBar.name());
        assert_eq!(EnvVar::TestSlotWalBar.var_os(), None);
    }

    /// A set variable that is not text is not called unset, and its bytes are not quoted.
    #[test]
    fn a_child_is_denied_rivets_own_and_the_named_credentials_only() {
        note_credential("RED_NAMED_PASSWORD");
        let withheld = withheld_from_a_child();
        for name in [
            "RED_NAMED_PASSWORD",
            "RIVET_STATE_URL",
            "RIVET_BQ_ACCESS_TOKEN",
            "DATABASE_URL",
        ] {
            assert!(withheld.contains(name), "{name} would reach the child");
        }
        for name in [
            "HOME",
            "PATH",
            "GOOGLE_APPLICATION_CREDENTIALS",
            "XDG_CONFIG_HOME",
        ] {
            assert!(!withheld.contains(name), "{name} is what gcloud runs on");
        }
    }

    #[test]
    fn why_unreadable_tells_unset_from_not_text() {
        assert_eq!(why_unreadable(&VarError::NotPresent), "is not set");
        let why = why_unreadable(&VarError::NotUnicode(OsString::from("hunter2")));
        assert_eq!(why, "is set to a value that is not UTF-8 text");
    }
}
