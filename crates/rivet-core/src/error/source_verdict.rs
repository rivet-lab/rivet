//! The category and the remedy hint of a failed source connect, shared by `rivet doctor` and the run's connect failure.

/// What an engine's operator is told when a connect fails; the capability seam answers it per engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnectHints {
    /// The TLS handshake failed; every `tls.mode` it names must parse as a `TlsMode`.
    pub tls: &'static str,
    /// The server refused the login.
    pub auth: &'static str,
}

/// Whether rivet refused the config itself, so no connection was tried.
fn is_config_refusal(err: &anyhow::Error) -> bool {
    crate::error::error_code(err).is_some_and(|c| c.starts_with("RIVET_CONFIG_"))
}

/// Whether `text` states the number `code` on its own, not as a part of a name such as `events_4000` or `day403`.
pub fn states_code(text: &str, code: &str) -> bool {
    let in_a_name = |c: char| c.is_alphanumeric() || c == '_' || c == '-';
    text.split(|c: char| !in_a_name(c)).any(|word| word == code)
}

/// Whether the types of `err` say the connection was cut, so the server never judged the login or the certificate.
fn is_cut(err: &anyhow::Error) -> bool {
    crate::error::retry::is_transient(err) && !crate::unreachable::is_tls_handshake_failure(err)
}

/// The category of a failed source connect or probe, read from its code, its type, its unreachable marker and then its words.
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
    if is_cut(err) {
        return "connectivity error";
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

/// Map a categorised source error (+ raw text) to an actionable hint; `hints` are the engine's own.
pub fn source_error_hint(
    category: &'static str,
    err: &anyhow::Error,
    hints: ConnectHints,
) -> Option<&'static str> {
    if is_config_refusal(err) {
        return None;
    }
    let msg = err.to_string().to_lowercase();

    if !is_cut(err)
        && ((msg.contains("tls") && !msg.contains("tls required"))
            || msg.contains("ssl")
            || msg.contains("certificate")
            || msg.contains("handshake"))
    {
        return Some(hints.tls);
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
        "auth error" => Some(hints.auth),
        "connectivity error" => Some(
            "Verify host/port reachability from this machine. If the DB is behind a bastion or VPN, ensure the tunnel is up before running rivet. `rivet doctor` must run from the same network as `rivet run` will.",
        ),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::{ConnectHints, categorize_source_error, source_error_hint};

    const HINTS: ConnectHints = ConnectHints {
        tls: "the engine's TLS hint",
        auth: "the engine's login hint",
    };

    #[test]
    fn audit_pg_db_error_is_auth_with_hint() {
        let err = test_anyhow!("db error");
        let cat = categorize_source_error(&err);
        assert_eq!(
            cat, "auth error",
            "Postgres wrong-password surfaces as 'db error'; categorizer returned {:?} instead of 'auth error'",
            cat
        );
        let hint = source_error_hint(cat, &err, HINTS);
        assert_eq!(
            hint,
            Some(HINTS.auth),
            "no actionable hint produced for Postgres 'db error' (category {:?}); operator gets no next step",
            cat
        );
    }

    /// A login the server cut is a matter of the connection, whatever words the driver puts around it.
    #[test]
    fn a_cut_login_is_neither_a_wrong_password_nor_a_bad_certificate() {
        for words in ["login failed", "the TLS handshake"] {
            let cut =
                crate::facade::test_stub::socket_failed(std::io::ErrorKind::UnexpectedEof, words);
            let category = categorize_source_error(&cut);
            assert_eq!(category, "connectivity error", "{words}");
            let hint = source_error_hint(category, &cut, HINTS).expect("a hint");
            assert!(hint.contains("reachability"), "{words}: {hint}");
        }
    }

    /// A refused plaintext connect is no TLS failure: its text says `TLS required`.
    #[test]
    fn the_tls_policy_refusal_gets_no_tls_hint() {
        let policy = test_anyhow!(
            "source: TLS required — refusing to connect to a remote (non-loopback) host"
        );
        assert_eq!(source_error_hint("error", &policy, HINTS), None);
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
        assert_eq!(source_error_hint("error", &ca_file, HINTS), None);
        let uncoded = test_anyhow!("connection refused");
        assert_eq!(categorize_source_error(&uncoded), "connectivity error");
    }

    /// A marker of a host never reached is connectivity whatever its words, and connect words stay connectivity without a marker.
    #[test]
    fn an_unreachable_marker_and_each_connect_word_are_each_connectivity_alone() {
        use crate::error::{UnreachableKind, UnreachableTarget, codes};
        let marker = UnreachableTarget::new(
            "name did not resolve".to_string(),
            UnreachableKind::Unresolvable,
            codes::SOURCE_CONNECT_FAILED,
        );
        let marked = anyhow::Error::new(marker);
        assert_eq!(categorize_source_error(&marked), "connectivity error");
        let marker = UnreachableTarget::new(
            "name did not resolve".to_string(),
            UnreachableKind::NoAnswer,
            codes::SOURCE_CONNECT_FAILED,
        );
        let no_answer = anyhow::Error::new(marker);
        assert_eq!(categorize_source_error(&no_answer), "connectivity error");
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
        assert!(source_error_hint("unknown service", &service, HINTS).is_some());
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
        let hint = source_error_hint(cat, &err, HINTS);
        assert_eq!(
            hint,
            Some(HINTS.auth),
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
        let hint = source_error_hint(cat, &err, HINTS);
        assert_eq!(
            hint,
            Some(HINTS.auth),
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
            let hint = source_error_hint(cat, &err, HINTS)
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
                source_error_hint("error", &test_anyhow!("{msg}"), HINTS),
                Some(HINTS.tls),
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

    #[test]
    fn a_code_is_stated_only_as_a_number_of_its_own() {
        use super::states_code;
        for said in [
            "status: 403, x",
            "403 Forbidden",
            "ERROR 403 (HY000)",
            "(#403)",
            "is 403.",
        ] {
            assert!(states_code(said, "403"), "{said}");
        }
        for named in [
            "day403",
            "403_day",
            "events-403",
            "ré403",
            "1403",
            "4030",
            "",
        ] {
            assert!(!states_code(named, "403"), "{named}");
        }
    }
}
