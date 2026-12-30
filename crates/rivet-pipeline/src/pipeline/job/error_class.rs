//! The class a failed run is recorded under, read from its error.

/// Classify a raw error message into a stable `error_class` for failure grouping.
pub(crate) fn classify_error_message(msg: &str) -> Option<&'static str> {
    let m = msg.to_ascii_lowercase();
    if m.contains("keyset could not read") || m.contains("could not read the key value") {
        Some("keyset_unreadable_key")
    } else if m.contains("parallel checkpoint worker") {
        Some("parallel_checkpoint")
    } else if m.contains("deadlock") {
        Some("deadlock")
    } else if m.contains("lock wait timeout") || m.contains("could not obtain lock") {
        Some("lock_timeout")
    } else if crate::error::states_code(&m, "3024")
        || m.contains("maximum statement execution time")
        || m.contains("statement timeout")
    {
        Some("statement_timeout")
    } else if m.contains("schema drift")
        || m.contains("schema changed")
        || m.contains("on_schema_drift")
    {
        Some("schema_drift")
    } else if m.contains("doesn't exist")
        || m.contains("does not exist")
        || m.contains("no such table")
        || m.contains("invalid object name")
        || m.contains("unknown table")
    {
        Some("relation_not_found")
    } else if m.contains("permission denied")
        || m.contains("command denied")
        || m.contains("privilege")
        || m.contains("view server state")
    {
        Some("privilege")
    } else if m.contains("access denied")
        || m.contains("authentication failed")
        || m.contains("password authentication")
    {
        Some("source_auth")
    } else if m.contains("connection reset")
        || m.contains("connection refused")
        || m.contains("connection closed")
        || m.contains("broken pipe")
        || m.contains("server has gone away")
        || m.contains("connection timed out")
    {
        Some("connection")
    } else if m.contains("certificate") || m.contains("tls handshake") || m.contains("ssl error") {
        Some("tls")
    } else if m.contains("no space left") || m.contains("disk full") || m.contains("quota exceeded")
    {
        Some("disk_full")
    } else if m.contains("out of memory") || m.contains("cannot allocate memory") {
        Some("out_of_memory")
    } else {
        None
    }
}

/// The `error_class` of a failed connect under `e`, by its cause.
pub(crate) fn connect_class(e: &anyhow::Error) -> Option<&'static str> {
    crate::error::connect_failure(e)?.history_class()
}

#[cfg(test)]
mod tests {
    use crate::pipeline::job;
    use crate::pipeline::job::error_class::classify_error_message;

    /// A failed connect gives the history its cause's class; another failure gives none.
    #[test]
    fn only_a_failed_connect_gives_the_history_a_connect_class() {
        let url = "postgresql://u@127.0.0.1:1/db";
        let refused = rivet_core::facade::unreachable::dial_failed(
            url,
            std::io::ErrorKind::ConnectionRefused,
        );
        assert_eq!(
            job::error_class::connect_class(&refused),
            Some("connection")
        );
        assert_eq!(
            job::error_class::connect_class(&rivet_core::test_anyhow!("plain")),
            None
        );
    }

    #[test]
    fn classify_error_message_maps_the_field_run_failure_classes() {
        assert_eq!(
            classify_error_message(
                "export 'aa_import_advcake': keyset could not read the 'id' value from the last row of page 0"
            ),
            Some("keyset_unreadable_key")
        );
        assert_eq!(
            classify_error_message(
                "MySqlError { ERROR 3024 (HY000): maximum statement execution time exceeded }"
            ),
            Some("statement_timeout")
        );
        assert_eq!(
            classify_error_message(
                "export 'aa_payouts_version': parallel checkpoint worker errors:\nchunk 3: MySqlError { ERROR 3024 (HY000): maximum statement execution time exceeded }"
            ),
            Some("parallel_checkpoint"),
            "the 3024-embedding wrapper must not be mis-bucketed as a bare statement_timeout"
        );
        assert_eq!(
            classify_error_message(
                "MySqlError { ERROR 1146 (42S02): Table 'rivet.ext_x' doesn't exist }"
            ),
            Some("relation_not_found")
        );
        assert_eq!(
            classify_error_message("Lock wait timeout exceeded; try restarting transaction"),
            Some("lock_timeout"),
            "a lock-wait embeds 'timeout' — must not fall through to statement_timeout"
        );
        assert_eq!(
            classify_error_message("Deadlock found when trying to get lock"),
            Some("deadlock")
        );
        assert_eq!(
            classify_error_message("Connection reset by peer"),
            Some("connection")
        );
        assert_eq!(
            classify_error_message("SELECT command denied to user 'rivet'@'%' for table 't'"),
            Some("privilege")
        );
        assert_eq!(
            classify_error_message("No space left on device"),
            Some("disk_full")
        );
        assert_eq!(
            classify_error_message("ERROR 3024 (HY000): Query execution was interrupted"),
            Some("statement_timeout")
        );
        assert_eq!(
            classify_error_message("Table 'rivet.orders_3024' doesn't exist"),
            Some("relation_not_found"),
            "a table named after a code is not that code"
        );
        assert_eq!(
            classify_error_message("some entirely novel failure with no known signature"),
            None
        );
    }

    /// Every signature phrase names its class on its own, in any letter case.
    #[test]
    fn each_error_signature_alone_names_its_class() {
        for (phrase, class) in [
            ("keyset could not read", "keyset_unreadable_key"),
            ("could not read the key value", "keyset_unreadable_key"),
            ("parallel checkpoint worker", "parallel_checkpoint"),
            ("deadlock", "deadlock"),
            ("lock wait timeout", "lock_timeout"),
            ("could not obtain lock", "lock_timeout"),
            ("maximum statement execution time", "statement_timeout"),
            ("statement timeout", "statement_timeout"),
            ("schema drift", "schema_drift"),
            ("schema changed", "schema_drift"),
            ("on_schema_drift", "schema_drift"),
            ("doesn't exist", "relation_not_found"),
            ("does not exist", "relation_not_found"),
            ("no such table", "relation_not_found"),
            ("invalid object name", "relation_not_found"),
            ("unknown table", "relation_not_found"),
            ("permission denied", "privilege"),
            ("command denied", "privilege"),
            ("privilege", "privilege"),
            ("view server state", "privilege"),
            ("access denied", "source_auth"),
            ("authentication failed", "source_auth"),
            ("password authentication", "source_auth"),
            ("connection reset", "connection"),
            ("connection refused", "connection"),
            ("connection closed", "connection"),
            ("broken pipe", "connection"),
            ("server has gone away", "connection"),
            ("connection timed out", "connection"),
            ("certificate", "tls"),
            ("tls handshake", "tls"),
            ("ssl error", "tls"),
            ("no space left", "disk_full"),
            ("disk full", "disk_full"),
            ("quota exceeded", "disk_full"),
            ("out of memory", "out_of_memory"),
            ("cannot allocate memory", "out_of_memory"),
        ] {
            let message = format!("export 'e': {} (page 7)", phrase.to_uppercase());
            assert_eq!(classify_error_message(&message), Some(class), "{phrase}");
        }
    }
}
