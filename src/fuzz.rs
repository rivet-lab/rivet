//! Fuzz-only entry points — compiled only with `--features fuzzing` and driven
//! by the cargo-fuzz targets in `fuzz/`. Each wrapper feeds a raw byte slice
//! into one of Rivet's untrusted-input parsers; the fuzz contract is simply
//! **must not panic** (a garbled input must yield a clean `Err`/`None`, never an
//! `unwrap`/slice/overflow panic). This module is never compiled into the
//! published crate — the feature is off by default and enabled by no other.
//!
//! Scope note: Rivet's genuinely untrusted *text/binary parse* surface is
//! narrow. MySQL and SQL Server CDC decode the **binary** wire protocol inside
//! their driver crates (not Rivet code); the Parquet path only *writes* from
//! already-typed Arrow (it never parses untrusted Parquet). The parsers
//! below are the real Rivet-owned surface.

/// Config YAML parser. The operator-authored config is only semi-trusted, but a
/// hostile or garbled file must produce a clean error — never a panic.
pub fn config_from_yaml(data: &[u8]) {
    if let Ok(s) = std::str::from_utf8(data) {
        drop(crate::config::Config::from_yaml(s));
    }
}

/// PostgreSQL `test_decoding` text decoder — parses adversarial-ish text off the
/// logical-replication wire (column lists, typed values, arrays, intervals,
/// timestamps). The richest Rivet-side parse surface and historically the most
/// bug-prone (timezone / datestyle / bytea rendering); see the CDC text-decode
/// rules in the project guidelines.
pub fn pg_test_decoding(data: &[u8]) {
    if let Ok(s) = std::str::from_utf8(data) {
        // A fixed valid LSN — all the parsing under test lives in `data`.
        let domains = crate::source::postgres::cdc::Domains::default();
        drop(crate::source::postgres::cdc::parse_test_decoding(
            "0/16B2D48",
            s,
            &domains,
        ));
    }
}

/// PostgreSQL `pgoutput` messages and binary cells off the replication slot; any bytes are read or refused, never a panic or an allocation of the size they claim.
pub fn pg_pgoutput(data: &[u8]) {
    let _ = crate::source::postgres::pgoutput::read_any_bytes(data);
}

/// A MySQL TIME cell of a binlog row event, read by the patched mysql_common in both storage forms; any bytes are decoded or refused, never a panic.
pub fn mysql_binlog_time(data: &[u8]) {
    let _ = crate::source::mysql::read_any_time(data);
}

/// A MySQL JSON document of a binlog row event and a partial update of it; any bytes are printed or refused, never a panic.
pub fn mysql_binlog_json(data: &[u8]) {
    drop(crate::source::mysql::read_any_json(data));
}

/// Oracle LogMiner value text (`MINE_VALUE`) read as every kind a stream captures; any UTF-8 text is read or refused, never a panic.
#[cfg(feature = "oracle")]
pub fn oracle_mine_value(data: &[u8]) {
    if let Ok(text) = std::str::from_utf8(data) {
        let _ = crate::source::oracle::cdc::read_any_text(text);
    }
}

/// MongoDB resume-token decoder — hex → BSON `Document::from_reader`, a real
/// untrusted binary-parse path reached from a JSON checkpoint field.
pub fn mongo_resume_token(data: &[u8]) {
    if let Ok(v) = serde_json::from_slice::<serde_json::Value>(data) {
        drop(crate::source::mongo::cdc::decode_resume_token(&v));
    }
}

/// CDC spill tagged-frame decoder — the length-prefixed record log a crashed
/// run leaves on DISK, i.e. a persisted, corruptible input (same standing as
/// the checkpoint row in the fuzz matrix). Round-4 found two crash-classes by
/// hand — an ARRAY nesting bomb (stack overflow, uncatchable) and a lying
/// length prefix (up to 4 GiB pre-committed) — both now refused; this target
/// holds the whole frame surface to "Err, never panic".
pub fn spill_frame_decode(data: &[u8]) {
    drop(crate::source::cdc::spill::decode_event(data));
}

/// Query-text recognisers — the operator-authored `query:` every export is read through: the table-form and plain-projection shortcuts, the outer `FROM` relation, the row-set text and the preflight relation scan. Any UTF-8 text is recognised or declined, never a panic.
pub fn sql_query_text(data: &[u8]) {
    let Ok(query) = std::str::from_utf8(data) else {
        return;
    };
    let _ = crate::sql::strip_select_star_from(query);
    drop(crate::sql::row_set(query));
    for engine in crate::sql::dialect::SqlEngine::ALL {
        drop(crate::sql::shared_text(engine, query));
    }
    drop(crate::sql::outer_from_relation(query));
    drop(crate::sql::single_relation(query, true));
    drop(crate::sql::single_relation(query, false));
    drop(crate::sql::table_from_simple_query(query));
    drop(crate::sql::relations_read(query));
    let yaml = serde_json::json!({"name": "f", "format": "csv", "destination": {"type": "stdout"}, "query": query});
    let Ok(export) = serde_json::from_value::<crate::config::ExportConfig>(yaml) else {
        return;
    };
    let asked = export.unresolved_query();
    for engine in crate::sql::dialect::SqlEngine::ALL {
        let min = crate::sql::KeyEnd::Min;
        drop(crate::sql::aggregate_sql(engine, min, "id", &asked));
        drop(crate::sql::null_key_probe_sql(engine, "id", &asked));
        drop(crate::sql::reconcile_count_sql(engine, &asked));
        drop(crate::sql::bounded_count_sql(engine, query, 6));
    }
}

/// The secret redactors and the recovery-hint stripper — every log line and error text passes through them, and that text quotes drivers, servers and operator input. Any UTF-8 text is rewritten or returned, never a panic.
pub fn redact_text(data: &[u8]) {
    if let Ok(text) = std::str::from_utf8(data) {
        drop(crate::redact::redact_secrets(text));
        let _ = crate::pipeline::strip_chunked_recovery_hint(text);
    }
}
