//! Shrink-only ceilings for the sites that read a credential out of its `Secret`.

use crate::module_layer_guard::Toks;
use crate::seam_bypass_guard::{
    Product, pattern_sites, pattern_tokens, product_files, src_product,
};

// Ceilings frozen at 2026-11-10 (fix/secret-newtype): each is a connect or request site that sends the credential. A raise names the new site in its PR body.
// ratchet-pin: secret-expose-sites (review 2027-02-01) sum
const CEILINGS: &[(&str, usize)] = &[
    // 2027-01-01: the two sites of src/bin/rivet-mcp.rs moved here with the connection; no new exposure.
    ("src/mcp.rs", 2),
    // 2026-12-21 1 to 3: two sites were hidden after a cfg(test) module; no new exposure.
    ("src/cli/dispatch.rs", 3),
    ("crates/rivet-config/src/config/gcp_secret.rs", 1),
    ("crates/rivet-config/src/config/source.rs", 9),
    // 2026-11-11 raise 0 to 1: the plaintext gate reads a Secret URL host once (fix/plaintext-refusal-every-sink); shrinks if the gate takes the host from the Secret.
    ("crates/rivet-config/src/config/url.rs", 1),
    ("crates/rivet-delivery/src/destination/azure.rs", 2),
    ("crates/rivet-delivery/src/destination/s3.rs", 3),
    ("crates/rivet-core/src/gcp_auth.rs", 10),
    ("src/init/yaml_scaffold/load_block.rs", 1),
    ("crates/rivet-load-bigquery/src/bq_rest.rs", 1),
    // 2026-12-17 raise 3 to 4: the url expose moved from crates/rivet-load/src/load/mod.rs (ceiling 1, deleted) into the ClickHouse target, no new exposure; closes when the loader takes the Secret and exposes only at the request.
    // 2026-12-27: three of the four sites moved with the HTTP client into clickhouse/server.rs; no new exposure.
    ("crates/rivet-load-clickhouse/src/clickhouse.rs", 1),
    ("crates/rivet-load-clickhouse/src/clickhouse/server.rs", 3),
    ("crates/rivet-load-snowflake/src/snowflake_rest.rs", 4),
    ("crates/rivet-pipeline/src/notify.rs", 1),
    ("crates/rivet-pipeline/src/pipeline/apply_cmd.rs", 1),
    ("crates/rivet-pipeline/src/pipeline/cdc/mod.rs", 1),
    ("crates/rivet-pipeline/src/pipeline/cdc_job.rs", 5),
    ("crates/rivet-pipeline/src/pipeline/cdc_release.rs", 2),
    ("crates/rivet-pipeline/src/pipeline/incarnation.rs", 1),
    ("crates/rivet-plan/src/plan/build.rs", 2),
    // 2026-12-22: the two sites of src/preflight/mod.rs became this one; no new exposure.
    ("crates/rivet-plan/src/plan/preflight.rs", 1),
    // 2026-12-22: the load capture's site moved here from src/preflight/type_report.rs (3 to 2); no new exposure.
    ("crates/rivet-plan/src/plan/type_probe.rs", 1),
    ("src/preflight/cdc_health.rs", 1),
    // 2026-12-21 0 to 3: three sites were hidden after a cfg(test) module; no new exposure.
    ("src/preflight/doctor.rs", 2),
    ("src/preflight/type_report.rs", 2),
    // 2026-12-21 0 to 2: two sites were hidden after a cfg(test) module or declaration; no new exposure.
    ("crates/rivet-access/src/sessions.rs", 1),
    ("crates/rivet-source/src/source/mod.rs", 1),
    ("crates/rivet-source/src/source/cdc/mod.rs", 1),
    ("crates/rivet-source-mssql/src/mssql/mod.rs", 1),
    ("crates/rivet-source-oracle/src/source/oracle/mod.rs", 1),
    ("crates/rivet-state/src/state/copy.rs", 5),
    ("crates/rivet-state/src/state/load_lease.rs", 1),
    ("crates/rivet-state/src/state/mod.rs", 5),
]; // ratchet-pin: end

/// The `.expose()` calls and `Secret::expose` paths in `t`.
fn expose_sites(t: &Toks) -> usize {
    let call = pattern_tokens(". expose ( )");
    let path = pattern_tokens("Secret :: expose");
    pattern_sites(&call, t).len() + pattern_sites(&path, t).len()
}

#[test]
fn a_secret_is_read_out_only_at_the_listed_sites() {
    let files = src_product();
    let mut over = Vec::new();
    for Product { rel, toks } in &files {
        if rel == "crates/rivet-core/src/secret.rs" {
            continue;
        }
        let ceiling = CEILINGS
            .iter()
            .find(|(p, _)| p == rel)
            .map_or(0, |(_, n)| *n);
        let found = expose_sites(toks);
        if found > ceiling {
            over.push(format!("{rel}: {found} .expose() sites, ceiling {ceiling}"));
        }
    }
    assert_eq!(
        over,
        Vec::<String>::new(),
        "a credential is read out of its Secret beyond the listed sites"
    );
}

#[test]
fn a_site_after_a_test_module_that_holds_a_lone_brace_is_counted() {
    let text = "#[cfg(test)]\nmod tests { const OPEN: char = '{'; fn t(s: &Secret) { s.expose(); } }\nfn after(s: &Secret) { s.expose(); s.map(Secret::expose); }\n// s.expose()\n";
    let files = product_files(&[("src/a.rs".to_string(), text.to_string())]);
    let sites: Vec<usize> = files.iter().map(|f| expose_sites(&f.toks)).collect();
    assert_eq!(sites, [2]);
}
