//! The category and the remedy hint of a failed source connect, shared by `rivet doctor` and the run's connect failure.

use crate::engine::SourceType;

/// Whether rivet refused the config itself, so no connection was tried.
fn is_config_refusal(err: &anyhow::Error) -> bool {
    crate::error::error_code(err).is_some_and(|c| c.starts_with("RIVET_CONFIG_"))
}

/// The category of a failed source connect or probe, read from its code, its unreachable marker and then its words.
pub fn categorize_source_error(err: &anyhow::Error) -> &'static str {
    if is_config_refusal(err) {
        return "error";
    }
    let msg = format!("{err:#}").to_lowercase();
    if (msg.contains("does not exist") && msg.contains("database"))
        || msg.contains("cannot open database")
        || msg.contains("unknown database")
    {
        return "unknown database";
    }
    if msg.contains("ora-12514") || msg.contains("not registered with the listener") {
        return "unknown service";
    }
    if msg.contains("too many connections")
        || msg.contains("too many clients")
        || msg.contains("connection slots are reserved")
        || msg.contains("starting up")
    {
        return "transient";
    }
    if msg.contains("password")
        || msg.contains("authentication")
        || msg.contains("access denied")
        || msg.contains("login failed")
        || msg.contains("ora-01017")
        || msg.contains("logon denied")
        || msg.contains("db error")
    {
        "auth error"
    } else if msg.contains("connect")
        || msg.contains("refused")
        || msg.contains("timed out")
        || matches!(
            crate::error::unreachable_marker_kind(err),
            Some(crate::error::UnreachableKind::Unresolvable)
        )
    {
        "connectivity error"
    } else {
        "error"
    }
}

/// TLS hint for PostgreSQL and MySQL; every `tls.mode` it names must parse as a `TlsMode`.
const SQL_TLS_HINT: &str = "TLS handshake failed. Set `tls.ca_file: /path/to/ca-bundle.pem` if your DB uses a private CA, or `tls.mode: require` to encrypt without verifying the certificate; if the server has no TLS at all, `tls.mode: disable` (trusted networks only).";

/// Map a categorised source error (+ raw text) to an actionable hint.
pub fn source_error_hint(
    category: &'static str,
    err: &anyhow::Error,
    source_type: &SourceType,
) -> Option<&'static str> {
    if is_config_refusal(err) {
        return None;
    }
    let msg = err.to_string().to_lowercase();

    if (msg.contains("tls") && !msg.contains("tls required"))
        || msg.contains("ssl")
        || msg.contains("certificate")
        || msg.contains("handshake")
    {
        return Some(match source_type {
            SourceType::Postgres | SourceType::Mysql => SQL_TLS_HINT,
            SourceType::Mssql => {
                "TLS handshake failed. SQL Server forces TLS on the login handshake; set `tls.ca_file: /path/to/ca-bundle.pem` to trust a private CA, or `tls.accept_invalid_certs: true` for a self-signed dev cert."
            }
            SourceType::Oracle => {
                "TLS handshake failed. Oracle over TLS uses `tcps`: check the listener's TCPS port and that its certificate chains to a public CA in the bundle compiled into the driver (not the system trust store; a private `tls.ca_file` is not supported yet)."
            }
            SourceType::Mongo => {
                "TLS handshake failed. If the MongoDB server has no TLS, set `tls.mode: disable` (trusted networks only); for a private CA set `tls.ca_file: /path/to/ca-bundle.pem`, or `tls.accept_invalid_certs: true` for a self-signed dev cert."
            }
        });
    }

    match category {
        "unknown service" => Some(
            "The listener does not know the service named in the URL path \
             (oracle://USER@HOST:PORT/SERVICE) — the login was never attempted. \
             List the registered services with `lsnrctl services` on the server; \
             Oracle Free's pluggable database is FREEPDB1.",
        ),
        "unknown database" => Some(
            "The database named in the URL does not exist on this server. Check \
             the path segment of the connection URL — credentials are fine (the \
             server authenticated you far enough to say so).",
        ),
        "transient" => Some(
            "The server refused the connection for a TRANSIENT reason (connection \
             cap reached, or still starting up). Retry shortly; if it persists, \
             check max_connections / the pooler, not the credentials.",
        ),
        "auth error" => Some(match source_type {
            SourceType::Postgres => {
                "Verify the user/password and that pg_hba.conf permits your client IP. The user also needs SELECT on the target tables and USAGE on the schema."
            }
            SourceType::Mysql => {
                "Verify the user/password and that the user has SELECT grants on the target tables. MySQL `GRANT SELECT ON db.* TO 'user'@'host'` plus `FLUSH PRIVILEGES`."
            }
            SourceType::Mssql => {
                "Verify the SQL login/password and that the login maps to a database user with SELECT on the target tables (`GRANT SELECT ON dbo.tbl TO [user]`). Check you are pointed at the right database — contained-DB users and server logins are resolved differently."
            }
            SourceType::Oracle => {
                "Verify the user/password (ORA-01017) and that the URL path is the SERVICE name (not a SID). The user needs CREATE SESSION and SELECT on the target tables; SELECT_CATALOG_ROLE (or SELECT on V$SYSSTAT and V$SYSTEM_EVENT) lets rivet read source-harm counters and governor pressure; row estimates come from ALL_TABLES and need no extra grant."
            }
            SourceType::Mongo => {
                "Verify the user/password and `authSource`. MongoDB scopes users to an auth database — add `?authSource=admin` (or the DB where the user was created) to the connection URL, and grant the user the `read` role on the target database."
            }
        }),
        "connectivity error" => Some(
            "Verify host/port reachability from this machine. If the DB is behind a bastion or VPN, ensure the tunnel is up before running rivet. `rivet doctor` must run from the same network as `rivet run` will.",
        ),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::{categorize_source_error, source_error_hint};
    use crate::engine::SourceType;

    #[test]
    fn audit_pg_db_error_is_auth_with_hint() {
        let err = test_anyhow!("db error");
        let cat = categorize_source_error(&err);
        assert_eq!(
            cat, "auth error",
            "Postgres wrong-password surfaces as 'db error'; categorizer returned {:?} instead of 'auth error'",
            cat
        );
        let hint = source_error_hint(cat, &err, &SourceType::Postgres);
        assert!(
            hint.is_some(),
            "no actionable hint produced for Postgres 'db error' (category {:?}); operator gets no next step",
            cat
        );
    }

    #[test]
    fn the_oracle_tls_hint_names_the_compiled_in_bundle_and_skips_the_policy_refusal() {
        let handshake = test_anyhow!("oracle: TLS handshake failed: invalid peer certificate");
        let hint = source_error_hint("error", &handshake, &SourceType::Oracle).unwrap();
        assert!(
            hint.contains(
                "public CA in the bundle compiled into the driver (not the system trust store"
            ),
            "{hint}"
        );
        let policy = test_anyhow!(
            "source: TLS required — refusing to connect to a remote (non-loopback) host"
        );
        assert_ne!(
            source_error_hint("error", &policy, &SourceType::Oracle),
            Some(hint)
        );
    }

    /// A coded config refusal whose text names a connect needle keeps its own hint.
    #[test]
    fn a_config_refusal_is_not_relabelled_by_its_text() {
        let err = crate::error::coded(
            crate::error::codes::CONFIG_GCP_SECRET_UNREADABLE,
            "source: Secret Manager refused 'projects/p/secrets/s/versions/latest' (HTTP 403)",
        );
        assert_eq!(categorize_source_error(&err), "error");
        let ca_file = crate::error::coded(
            crate::error::codes::CONFIG_SOURCE_OPTION_UNSUPPORTED,
            "oracle: `tls.ca_file` is not supported yet",
        );
        assert_eq!(
            source_error_hint("error", &ca_file, &SourceType::Oracle),
            None
        );
        let uncoded = test_anyhow!("connection refused");
        assert_eq!(categorize_source_error(&uncoded), "connectivity error");
    }

    /// An unresolved-host marker is connectivity whatever its words, and connect words stay connectivity without a marker.
    #[test]
    fn an_unresolved_host_marker_and_each_connect_word_are_each_connectivity_alone() {
        use crate::error::{UnreachableKind, UnreachableTarget, codes};
        let marker = UnreachableTarget::new(
            "name did not resolve".to_string(),
            UnreachableKind::Unresolvable,
            codes::SOURCE_CONNECT_FAILED,
        );
        #[expect(
            clippy::disallowed_methods,
            reason = "the test builds an uncoded error around a typed payload"
        )]
        let marked = anyhow::Error::msg(marker);
        assert_eq!(categorize_source_error(&marked), "connectivity error");
        let marker = UnreachableTarget::new(
            "name did not resolve".to_string(),
            UnreachableKind::NoAnswer,
            codes::SOURCE_CONNECT_FAILED,
        );
        #[expect(
            clippy::disallowed_methods,
            reason = "the test builds an uncoded error around a typed payload"
        )]
        let no_answer = anyhow::Error::msg(marker);
        assert_eq!(categorize_source_error(&no_answer), "error");
        for words in ["could not connect", "refused by peer", "read timed out"] {
            assert_eq!(
                categorize_source_error(&test_anyhow!("{words}")),
                "connectivity error",
                "{words}"
            );
        }
    }

    /// Each auth needle alone makes an auth error, so no needle depends on another being present.
    #[test]
    fn every_auth_needle_alone_is_an_auth_error() {
        for words in [
            "password",
            "authentication",
            "access denied",
            "login failed",
            "ORA-01017",
            "logon denied",
            "db error",
        ] {
            assert_eq!(
                categorize_source_error(&test_anyhow!("{words}")),
                "auth error",
                "{words}"
            );
        }
    }

    #[test]
    fn oracle_bad_credentials_and_unknown_service_get_their_own_categories() {
        let auth =
            test_anyhow!("oracle: ORA-01017: invalid credential or not authorized; logon denied");
        assert_eq!(categorize_source_error(&auth), "auth error");
        let service = test_anyhow!(
            "oracle: ORA-12514: Cannot connect to database. Service FREE_NOPE is not registered \
             with the listener at host 127.0.0.1 port 1521. (CONNECTION_ID=abc)"
        );
        assert_eq!(categorize_source_error(&service), "unknown service");
        assert!(source_error_hint("unknown service", &service, &SourceType::Oracle).is_some());
    }

    #[test]
    fn audit_mssql_login_failed_is_auth_with_hint() {
        let err = test_anyhow!("login failed for user 'sa'");
        let cat = categorize_source_error(&err);
        assert_eq!(
            cat, "auth error",
            "MSSQL bad login surfaces as 'Login failed for user ...'; categorizer returned {:?} instead of 'auth error'",
            cat
        );
        let hint = source_error_hint(cat, &err, &SourceType::Mssql);
        assert!(
            hint.is_some(),
            "no actionable hint produced for MSSQL 'login failed for user' (category {:?})",
            cat
        );
    }

    #[test]
    fn audit_mysql_access_denied_is_auth_with_hint() {
        let err = test_anyhow!("access denied for user");
        let cat = categorize_source_error(&err);
        assert_eq!(
            cat, "auth error",
            "MySQL 'access denied for user' must stay auth; categorizer returned {:?}",
            cat
        );
        let hint = source_error_hint(cat, &err, &SourceType::Mysql);
        assert!(
            hint.is_some(),
            "no actionable hint produced for MySQL 'access denied for user' (category {:?})",
            cat
        );
    }

    /// One input per OR-ARM (round-10 mutants: each `||` in the needle chains was un-graded.
    #[test]
    fn every_needle_arm_has_its_own_fixture_and_a_hint() {
        for msg in [
            "FATAL: database \"nope\" does not exist",
            "Unknown database 'nope'",
            "Cannot open database \"nope\" requested by the login",
        ] {
            assert_eq!(
                categorize_source_error(&test_anyhow!("{msg}")),
                "unknown database",
                "{msg}"
            );
        }
        assert_ne!(
            categorize_source_error(&test_anyhow!("FATAL: role \"rivet\" does not exist")),
            "unknown database"
        );
        for msg in [
            "FATAL: sorry, too many clients already",
            "FATAL: remaining connection slots are reserved",
            "the database system is starting up",
        ] {
            assert_eq!(
                categorize_source_error(&test_anyhow!("{msg}")),
                "transient",
                "{msg}"
            );
        }
        for cat in ["unknown database", "transient"] {
            let err = test_anyhow!("probe");
            let hint = source_error_hint(cat, &err, &SourceType::Postgres)
                .unwrap_or_else(|| panic!("category {cat} must carry a hint"));
            assert!(hint.len() > 40, "{cat}: a one-word hint helps nobody");
        }
    }

    /// Each needle of the service and TLS chains decides alone, so no `||` in them can become `&&` unseen.
    #[test]
    fn each_service_and_tls_needle_alone_decides() {
        for msg in ["ORA-12514", "service is not registered with the listener"] {
            assert_eq!(
                categorize_source_error(&test_anyhow!("{msg}")),
                "unknown service",
                "{msg}"
            );
        }
        for msg in [
            "tls alert",
            "ssl routines",
            "bad certificate",
            "handshake eof",
        ] {
            assert_eq!(
                source_error_hint("error", &test_anyhow!("{msg}"), &SourceType::Postgres),
                Some(super::SQL_TLS_HINT),
                "{msg}"
            );
        }
    }

    /// MSSQL 4060 routes to "unknown database", NOT auth.
    #[test]
    fn mssql_wrong_database_is_not_an_auth_error() {
        let err = test_anyhow!(
            "Cannot open database \"prod_reporting\" requested by the login. \
             The login failed. Login failed for user 'rivet'."
        );
        assert_eq!(categorize_source_error(&err), "unknown database");
    }

    #[test]
    fn source_pg_nested_password_cause_via_alternate_is_auth() {
        let root = test_anyhow!("password authentication failed for user \"rivet\"");
        let wrapped = root.context("db error");
        assert_eq!(categorize_source_error(&wrapped), "auth error");
        assert_eq!(
            categorize_source_error(&test_anyhow!("db error")),
            "auth error"
        );
    }

    #[test]
    fn source_connection_refused_stays_connectivity_not_auth() {
        let err = test_anyhow!("error connecting to server: Connection refused (os error 61)");
        assert_eq!(categorize_source_error(&err), "connectivity error");
    }
}
