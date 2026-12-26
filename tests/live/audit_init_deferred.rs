//! Live E2E for the two deferred `rivet init` findings (FIX KEY: init).
//!
//! | ID  | Finding | What the test proves |
//! |-----|---------|----------------------|
//! | L0  | init could not scaffold SQL Server | `init --source sqlserver://… --table dbo.orders` exits 0 and the emitted YAML passes `rivet check` (a runnable scaffold). |
//! | L1a | whole-schema dumped everything | `init … --exclude 'bench_*'` omits every `bench_*` object from the scaffold. |
//! | L1b | (same) | `init … --include 'orders'` yields exactly the `orders` export. |
//!

use crate::common::need::{Mssql, Postgres, needs};
use crate::common::*;

// ─── L0: SQL Server single-table init → runnable scaffold (passes check) ───────

#[test]
#[ignore = "live: requires docker compose stand"]
fn init_mssql_single_table_emits_valid_config_that_passes_check() {
    let mssql = needs::<Mssql>();

    let probe_present = mssql_query_i64(
        "SELECT count(*) FROM sys.columns \
         WHERE object_id = OBJECT_ID('dbo.planning_probe') AND name = 'amount'",
    );
    assert_eq!(
        probe_present, 1,
        "`dbo.planning_probe` is absent: a stand problem, not a rivet one. seeds/mssql.sql creates it; \
         load it with `make seed-mssql`"
    );

    let cfg = InitConfig::generate(&mssql.url(), &["--table", "dbo.planning_probe"]);
    assert!(
        cfg.init.status.success(),
        "rivet init --table dbo.planning_probe must exit 0; stderr:\n{}",
        String::from_utf8_lossy(&cfg.init.stderr)
    );

    let yaml = cfg.yaml();
    // SQL Server scaffold: `type: mssql`, schema-qualified `FROM dbo.planning_probe`.
    assert!(
        yaml.contains("type: mssql"),
        "emitted YAML must declare `type: mssql`; got:\n{yaml}"
    );
    assert!(
        yaml.contains("  - name: planning_probe"),
        "dbo.planning_probe must own a dedicated export block; got:\n{yaml}"
    );
    assert!(
        yaml.contains("dbo.planning_probe"),
        "emitted YAML must reference the schema-qualified `dbo.planning_probe`; got:\n{yaml}"
    );
    // Exactly one export (single-table init).
    let export_count = yaml.matches("  - name:").count();
    assert_eq!(
        export_count, 1,
        "single-table init must emit exactly 1 export; got {export_count}:\n{yaml}"
    );
    assert!(
        yaml.contains("amount: decimal(12,2)"),
        "DECIMAL(12,2) must scaffold with its catalog precision/scale; got:\n{yaml}"
    );

    let c = cfg.run_after(&["check"], &[], Pairing::SameRefusal);
    assert!(
        c.green && c.run.status.success(),
        "rivet check on init-emitted mssql YAML must exit 0 and its run deliver; stderr:\n{}\nstdout:\n{}",
        String::from_utf8_lossy(&c.preflight.stderr),
        String::from_utf8_lossy(&c.preflight.stdout)
    );
}

// ─── L1b: --include 'orders' yields ONLY the orders export ────────────────────

#[test]
#[ignore = "live: requires docker compose stand"]
fn init_pg_include_glob_keeps_only_matching_table() {
    let pg = needs::<Postgres>();
    let pg_url = pg.url();

    let cfg = InitConfig::generate(pg_url.as_str(), &["--include", "orders"]);
    assert!(
        cfg.init.status.success(),
        "rivet init --include 'orders' must exit 0; stderr:\n{}",
        String::from_utf8_lossy(&cfg.init.stderr)
    );

    let yaml = cfg.yaml();
    let c = cfg.run_export_after_check("orders");
    assert!(
        c.green && c.run.status.success(),
        "the `orders` export must check and run; run:\n{}",
        String::from_utf8_lossy(&c.run.stderr)
    );
    // The glob `orders` is an exact (anchored) match, so sibling tables like
    // `orders_sparse` / `orders_coalesce` are excluded — exactly one export.
    let export_count = yaml.matches("  - name:").count();
    assert_eq!(
        export_count, 1,
        "`--include 'orders'` must yield exactly 1 export (anchored glob); got {export_count}:\n{yaml}"
    );
    assert!(
        yaml.contains("  - name: orders\n"),
        "the single export must be `orders`; got:\n{yaml}"
    );
}

// ─── L1a: --exclude 'bench_*' omits every bench object ────────────────────────

#[test]
#[ignore = "live: requires docker compose stand"]
fn init_pg_exclude_glob_drops_bench_tables() {
    let pg = needs::<Postgres>();
    let pg_url = pg.url();

    let cfg = InitConfig::generate(pg_url.as_str(), &["--exclude", "bench_*"]);
    assert!(
        cfg.init.status.success(),
        "rivet init --exclude 'bench_*' must exit 0; stderr:\n{}",
        String::from_utf8_lossy(&cfg.init.stderr)
    );

    let yaml = cfg.yaml();
    let c = cfg.run_export_after_check("orders");
    assert!(
        c.green && c.run.status.success(),
        "the `orders` export must check and run; run:\n{}",
        String::from_utf8_lossy(&c.run.stderr)
    );
    // No `bench_*` export survives the exclude glob. Export headers are the
    // authoritative signal (`  - name: bench_…`); a bare `bench_` substring
    // could otherwise appear in an unrelated comment.
    assert!(
        !yaml.contains("  - name: bench_"),
        "`--exclude 'bench_*'` must omit every bench object; got:\n{yaml}"
    );
    // Sanity: the exclude did not nuke the whole schema — a non-bench table
    // (the seeded `orders`) still owns an export.
    assert!(
        yaml.contains("  - name: orders\n"),
        "non-bench tables must still be scaffolded; expected an `orders` export; got:\n{yaml}"
    );
}
