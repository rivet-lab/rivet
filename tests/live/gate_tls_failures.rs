//! Gate findings: an enforced-TLS connect against a server that cannot satisfy it is a
//! CONFIG error — permanent (never exit 2), fast, and reported as TLS first.

use std::time::{Duration, Instant};

use crate::common::need::*;
use crate::common::*;

/// Run the rig and return (exit code, stderr, wall time).
fn run_timed(rig: &Rig) -> (Option<i32>, String, Duration) {
    let t = Instant::now();
    let out = rig.run_args(&[]);
    (
        out.status.code(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
        t.elapsed(),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_verify_full_against_a_plaintext_server_is_permanent_not_retried() {
    let mongo = needs::<Mongo>();
    let rig = Rig::mongo_batch(&unique_name("tls_probe"))
        .source_url(&format!("{}/rivet", mongo.url()))
        .source_line("tls: { mode: verify-full }");
    let (code, stderr, took) = run_timed(&rig);
    assert!(
        code.is_some_and(|c| c != 0 && c != 2),
        "a TLS handshake failure is a config error: exit must be non-zero and NOT the \
         retryable 2, got {code:?}; stderr:\n{stderr}"
    );
    assert!(
        stderr.contains("TLS handshake with 127.0.0.1:27017 failed"),
        "the TLS cause must be named; stderr:\n{stderr}"
    );
    assert!(
        !stderr.contains("will retry") && !stderr.contains("no answer from"),
        "no retry and no host/firewall hint for a TLS failure; stderr:\n{stderr}"
    );
    // Each connect pays the driver's 30 s server-selection timeout and a run opens three
    // (harm probe, open forensics, the export): ~90 s without retries, ~194 s with them.
    assert!(
        took < Duration::from_secs(120),
        "a permanent failure must not ride out the retry budget: took {took:?}"
    );
}

/// The last `Error:` line rivet prints for a failed run.
fn error_line(stderr: &str) -> String {
    stderr
        .lines()
        .rev()
        .find(|l| l.starts_with("Error: "))
        .unwrap_or_else(|| panic!("no `Error:` line; stderr:\n{stderr}"))
        .to_string()
}

#[test]
#[ignore = "live: requires docker compose up -d postgres-cdc"]
fn pg_cdc_tls_failure_is_not_buried_behind_the_setup_hint() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let slot = unique_name("tls_slot");
    let _slot = Slot::new(slot.clone());
    let rig = Rig::pg_cdc("public.tls_probe", &slot).source_line("tls: { mode: verify-full }");
    let (code, stderr, _) = run_timed(&rig);
    assert_ne!(code, Some(0), "stderr:\n{stderr}");
    assert_eq!(
        error_line(&stderr),
        format!(
            "Error: {} (driver: error performing TLS handshake: server does not support TLS)",
            tls_verdict("127.0.0.1:5434")
        )
    );
}

/// The coded TLS refusal naming the address dialled — batch and CDC share one dial, so both name it.
fn tls_verdict(at: &str) -> String {
    format!(
        "[RIVET_SOURCE_CONNECT_FAILED] TLS handshake with {at} failed: the server does not speak \
         TLS or its certificate is not trusted \u{2014} set `tls.ca_file: /path/to/ca-bundle.pem` if \
         your DB uses a private CA, or `tls.mode: require` to encrypt without verifying the \
         certificate; if the server has no TLS at all, `tls.mode: disable` (trusted networks only)"
    )
}

#[test]
#[ignore = "live: requires docker compose up -d mysql-cdc"]
fn mysql_cdc_tls_failure_is_not_buried_behind_the_setup_hint() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let rig = Rig::mysql_cdc("tls_probe").source_line("tls: { mode: verify-full }");
    let (code, stderr, _) = run_timed(&rig);
    assert_ne!(code, Some(0), "stderr:\n{stderr}");
    // The stand's MySQL speaks TLS with a self-signed certificate, so verify-full fails on
    // the certificate; the TLS backend's own reason after `TlsError {` differs by platform.
    let line = error_line(&stderr);
    assert!(
        line.starts_with(&format!(
            "Error: {} (driver: TlsError {{ ",
            tls_verdict("127.0.0.1:3307")
        )),
        "{line}"
    );
}
