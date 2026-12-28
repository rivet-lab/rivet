//! Live E2E tests for `rivet init` flag variants not covered by `live_init.rs`.
//!
//! | ID | Flag | Test |
//! |---|---|---|
//! | IE1 | `--source-env ENV` | `init_source_env_reads_url_from_env_var` |
//! | IE2 | `--source-file PATH` | `init_source_file_reads_url_from_file` |
//! | IE3 | `--schema public` | `init_schema_flag_filters_to_schema` |
//! | IE4 | `--discover` | `init_discover_flag_emits_json_artifact` |

use crate::common::need::{Azurite, ClickHouse, DuckDb, FakeGcs, Postgres, needs};
use crate::common::*;

// ─── IE1: --source-env reads the DB URL from an environment variable ───────────

#[test]
#[ignore = "live: requires docker compose stand"]
fn init_source_env_reads_url_from_env_var() {
    let pg = needs::<Postgres>();
    let pg_url = pg.url();

    let table = seed_pg_numeric_table(5);

    let result = std::process::Command::new(RIVET_BIN)
        .args([
            "init",
            "--source-env",
            "RIVET_TEST_DB_URL",
            "--table",
            table.name(),
        ])
        .env("RIVET_TEST_DB_URL", pg_url.as_str())
        .output()
        .expect("spawn rivet init --source-env");

    assert!(
        result.status.success(),
        "init --source-env must exit 0 when env var is set; stderr:\n{}",
        String::from_utf8_lossy(&result.stderr)
    );

    let yaml = String::from_utf8_lossy(&result.stdout);
    assert!(
        yaml.contains(table.name()),
        "emitted YAML must contain the seeded table name; got:\n{yaml}"
    );
    // With --source-env the scaffold embeds url_env reference, not plaintext URL.
    assert!(
        yaml.contains("url_env"),
        "scaffold must use url_env when built from --source-env; got:\n{yaml}"
    );
}

// ─── IE2: --source-file reads the DB URL from a file ──────────────────────────

#[test]
#[ignore = "live: requires docker compose stand"]
fn init_source_file_reads_url_from_file() {
    let pg = needs::<Postgres>();
    let pg_url = pg.url();

    let table = seed_pg_numeric_table(5);
    let url_file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(url_file.path(), pg_url.as_str()).expect("write url file");

    let result = std::process::Command::new(RIVET_BIN)
        .args([
            "init",
            "--source-file",
            url_file.path().to_str().unwrap(),
            "--table",
            table.name(),
        ])
        .output()
        .expect("spawn rivet init --source-file");

    assert!(
        result.status.success(),
        "init --source-file must exit 0; stderr:\n{}",
        String::from_utf8_lossy(&result.stderr)
    );

    let yaml = String::from_utf8_lossy(&result.stdout);
    assert!(
        yaml.contains(table.name()),
        "emitted YAML must contain the seeded table name; got:\n{yaml}"
    );
    assert!(
        yaml.contains("type: postgres"),
        "emitted YAML must have type: postgres; got:\n{yaml}"
    );
}

// ─── IE3: --schema filters schema-wide discovery to the named schema ──────────

#[test]
#[ignore = "live: requires docker compose stand"]
fn init_schema_flag_filters_to_schema() {
    let pg = needs::<Postgres>();
    let pg_url = pg.url();

    let table = seed_pg_numeric_table(5);

    let cfg = InitConfig::generate(pg_url.as_str(), &["--schema", "public"]);
    assert!(
        cfg.init.status.success(),
        "init --schema public must exit 0; stderr:\n{}",
        String::from_utf8_lossy(&cfg.init.stderr)
    );
    let c = cfg.run_export_after_check(table.name());
    assert!(
        c.green && c.run.status.success(),
        "the scaffold's export must check and run; run:\n{}",
        String::from_utf8_lossy(&c.run.stderr)
    );

    let yaml = cfg.yaml();
    assert!(
        yaml.contains("exports:"),
        "schema-scoped init must produce exports section; got:\n{yaml}"
    );
    assert!(
        yaml.contains(table.name()),
        "seeded table must appear in the scaffold; got:\n{yaml}"
    );
}

// ─── IE4: --discover emits a machine-readable JSON discovery artifact ──────────

#[test]
#[ignore = "live: requires docker compose stand"]
fn init_discover_flag_emits_json_artifact() {
    let pg = needs::<Postgres>();
    let pg_url = pg.url();

    let table = seed_pg_numeric_table(5);

    let result = std::process::Command::new(RIVET_BIN)
        .args(["init", "--source", pg_url.as_str(), "--discover"])
        .output()
        .expect("spawn rivet init --discover");

    assert!(
        result.status.success(),
        "init --discover must exit 0; stderr:\n{}",
        String::from_utf8_lossy(&result.stderr)
    );

    let stdout = String::from_utf8_lossy(&result.stdout);
    let json: serde_json::Value =
        serde_json::from_str(stdout.trim()).expect("--discover output must be valid JSON");

    assert_eq!(
        json["source_type"].as_str().unwrap_or(""),
        "postgres",
        "discovery JSON must have source_type = 'postgres'"
    );
    assert!(
        json["tables"].is_array(),
        "discovery JSON must have a 'tables' array"
    );

    // Seeded table must appear in the tables list.
    let tables = json["tables"].as_array().unwrap();
    let found = tables
        .iter()
        .any(|t| t["table"].as_str().unwrap_or("") == table.name());
    assert!(
        found,
        "seeded table '{}' must appear in discovery JSON tables; got: {:?}",
        table.name(),
        tables
            .iter()
            .filter_map(|t| t["table"].as_str())
            .collect::<Vec<_>>()
    );

    // Each table entry must have suggested_mode and cursor_candidates.
    let entry = tables
        .iter()
        .find(|t| t["table"].as_str().unwrap_or("") == table.name())
        .unwrap();
    assert!(
        entry["suggested_mode"].is_string(),
        "each table must have suggested_mode; got:\n{entry}"
    );
    assert!(
        entry["cursor_candidates"].is_array(),
        "each table must have cursor_candidates array; got:\n{entry}"
    );
}

// ─── IE5: --source-env with unset var → non-zero exit ─────────────────────────

#[test]
#[ignore = "live: requires docker compose (any)"]
fn init_source_env_unset_exits_nonzero() {
    let _pg = needs::<Postgres>();

    let result = std::process::Command::new(RIVET_BIN)
        .args(["init", "--source-env", "RIVET_DEFINITELY_NOT_SET_XYZ"])
        .output()
        .expect("spawn rivet init --source-env unset");

    assert!(
        !result.status.success(),
        "init --source-env with unset var must exit non-zero"
    );
    let stderr = String::from_utf8_lossy(&result.stderr);
    assert!(
        stderr.contains("RIVET_DEFINITELY_NOT_SET_XYZ")
            || stderr.contains("not set")
            || stderr.contains("Error"),
        "error must mention the missing env var; got:\n{stderr}"
    );
}

// ─── IE7: the cloud-destination scaffolding flags, and the constraints on them ──

/// `rivet init --s3-bucket/--s3-region` and `--gcs-bucket/--gcs-credentials-file`
/// — four flags with ZERO references anywhere in the tree, found by deriving the
/// flag list from `args.rs` rather than reading the list I remembered.
///
/// What they produce is the destination block of a config a user then runs
/// unmodified, so a wrong scaffold is a wrong export. And they carry clap
/// constraints (`conflicts_with`, `requires`) that fail SILENTLY when wrong: a
/// dropped `requires` lets `--gcs-credentials-file` scaffold without a bucket,
/// and a dropped `conflicts_with` lets S3 and GCS both be named, where which one
/// wins is invisible.
#[test]
#[ignore = "live: requires docker compose stand"]
fn init_cloud_destination_flags_scaffold_and_exclude_each_other() {
    let pg = needs::<Postgres>();
    let pg_url = pg.url();
    let _table = seed_pg_numeric_table(5);

    let init = |extra: &[&str]| -> std::process::Output {
        let mut args = vec!["init", "--source", pg_url.as_str()];
        args.extend_from_slice(extra);
        std::process::Command::new(RIVET_BIN)
            .args(&args)
            .output()
            .expect("spawn rivet init")
    };

    // S3: the scaffold must name the backend AND carry the region it was given —
    // asserting only "s3" would pass on a scaffold that dropped the region and
    // left the export pointing at the wrong endpoint.
    let s3 = init(&[
        "--s3-bucket",
        "qa-scaffold-bucket",
        "--s3-region",
        "eu-central-1",
    ]);
    assert!(
        s3.status.success(),
        "init --s3-bucket must exit 0; stderr:\n{}",
        String::from_utf8_lossy(&s3.stderr)
    );
    let yaml = String::from_utf8_lossy(&s3.stdout);
    assert!(
        yaml.contains("type: s3") && yaml.contains("qa-scaffold-bucket"),
        "the scaffold must declare an s3 destination with the given bucket; got:\n{yaml}"
    );
    assert!(
        yaml.contains("eu-central-1"),
        "--s3-region must reach the scaffold — a dropped region silently points the export \
         at the default endpoint; got:\n{yaml}"
    );

    // GCS: the twin backend.
    let gcs = init(&["--gcs-bucket", "qa-scaffold-gcs"]);
    assert!(
        gcs.status.success(),
        "init --gcs-bucket must exit 0; stderr:\n{}",
        String::from_utf8_lossy(&gcs.stderr)
    );
    let yaml = String::from_utf8_lossy(&gcs.stdout);
    assert!(
        yaml.contains("type: gcs") && yaml.contains("qa-scaffold-gcs"),
        "the scaffold must declare a gcs destination with the given bucket; got:\n{yaml}"
    );

    // The constraints. Both are `assert!(!success)` on purpose: the failure mode
    // they guard is a SILENT resolution, not an error message.
    let both = init(&["--s3-bucket", "a", "--gcs-bucket", "b"]);
    assert!(
        !both.status.success(),
        "naming an S3 AND a GCS bucket must be REFUSED — otherwise one wins and which is \
         invisible in the scaffold"
    );
    let creds_alone = init(&["--gcs-credentials-file", "/tmp/does-not-matter.json"]);
    assert!(
        !creds_alone.status.success(),
        "--gcs-credentials-file without --gcs-bucket must be REFUSED (clap `requires`) — a \
         credentials path with no bucket scaffolds a destination that cannot resolve"
    );
}

/// `rivet init --bigquery-project/--bigquery-dataset` — the pair that decides whether the
/// generated config carries a `load:` block at all.
///
/// Without them init scaffolds an extract and nothing else; with them the same command
/// produces the whole cycle `rivet load` and `rivet compact` run from, including the
/// per-table partition guess. That guess is load-bearing: a part written past a load job's
/// partition budget cannot be loaded at any granularity, so the block these two flags emit
/// is what the writer's budget is measured against.
///
/// The two carry `requires` on each other, and a dropped `requires` fails SILENTLY in the
/// worst direction — a `load:` block naming a project with no dataset (or the reverse)
/// scaffolds a target that cannot resolve, discovered only when a load is attempted
/// against durable artifacts.
#[test]
#[ignore = "live: requires docker compose stand"]
fn init_bigquery_flags_scaffold_the_load_block_and_require_each_other() {
    let pg = needs::<Postgres>();
    let pg_url = pg.url();
    let _table = seed_pg_numeric_table(5);

    let init = |extra: &[&str]| -> std::process::Output {
        let mut args = vec!["init", "--source", pg_url.as_str()];
        args.extend_from_slice(extra);
        std::process::Command::new(RIVET_BIN)
            .args(&args)
            .output()
            .expect("spawn rivet init")
    };

    // The pair: the scaffold must name the warehouse AND carry both halves it was given.
    // Asserting only "bigquery" would pass on a block that dropped the dataset and points
    // the load at nothing.
    // `--gcs-bucket` rides along: the load reads GCS only, so a `load:` block over a
    // local destination is a config `rivet load` refuses — init refuses first.
    let both = init(&[
        "--bigquery-project",
        "qa-scaffold-project",
        "--bigquery-dataset",
        "qa_scaffold_dataset",
        "--gcs-bucket",
        "qa-scaffold-bucket",
    ]);
    assert!(
        both.status.success(),
        "init --bigquery-project/--bigquery-dataset --gcs-bucket must exit 0; stderr:\n{}",
        String::from_utf8_lossy(&both.stderr)
    );
    let yaml = String::from_utf8_lossy(&both.stdout);
    assert!(
        yaml.contains("target: bigquery"),
        "the scaffold must declare the warehouse target; got:\n{yaml}"
    );
    assert!(
        yaml.contains("qa-scaffold-project") && yaml.contains("qa_scaffold_dataset"),
        "both halves must reach the scaffold — a dropped one leaves a load target that \
         cannot resolve; got:\n{yaml}"
    );

    // The same command WITHOUT them scaffolds an extract only. This is the half that keeps
    // the assertion above honest: without it the test would pass on a scaffold that emits
    // the load block unconditionally, which is a different product.
    let neither = init(&[]);
    assert!(
        neither.status.success(),
        "init with no warehouse flags must still exit 0; stderr:\n{}",
        String::from_utf8_lossy(&neither.stderr)
    );
    assert!(
        !String::from_utf8_lossy(&neither.stdout).contains("target: bigquery"),
        "a config scaffolded with no warehouse flags must carry no load target"
    );

    // The constraints, both `assert!(!success)`: what they guard is a half-populated
    // block, not an error message.
    let project_alone = init(&["--bigquery-project", "qa-scaffold-project"]);
    assert!(
        !project_alone.status.success(),
        "--bigquery-project without --bigquery-dataset must be REFUSED (clap `requires`) — \
         a project with no dataset names no table the load could create"
    );
    let dataset_alone = init(&["--bigquery-dataset", "qa_scaffold_dataset"]);
    assert!(
        !dataset_alone.status.success(),
        "--bigquery-dataset without --bigquery-project must be REFUSED (clap `requires`) — \
         a dataset with no project is not a resolvable target"
    );
    let no_bucket = init(&[
        "--bigquery-project",
        "qa-scaffold-project",
        "--bigquery-dataset",
        "qa_scaffold_dataset",
    ]);
    assert!(
        !no_bucket.status.success(),
        "--bigquery-* without --gcs-bucket must be REFUSED — the scaffold would pair a \
         `load:` block with a local destination, which `rivet load` refuses"
    );
}

/// `rivet init --clickhouse-url/--clickhouse-database[/--clickhouse-user]` scaffold a
/// ClickHouse `load:` block carrying every value it was given; each half without the
/// other, the user without a URL, a missing bucket and a second warehouse are refused.
#[test]
#[ignore = "live: requires docker compose stand"]
fn init_clickhouse_flags_scaffold_the_load_block_and_require_each_other() {
    let pg = needs::<Postgres>();
    let pg_url = pg.url();
    let _table = seed_pg_numeric_table(5);
    let init = |extra: &[&str]| -> std::process::Output {
        let mut args = vec!["init", "--source", pg_url.as_str()];
        args.extend_from_slice(extra);
        std::process::Command::new(RIVET_BIN)
            .args(&args)
            .output()
            .expect("spawn rivet init")
    };
    let full = [
        "--clickhouse-url",
        "http://ch.example:8123",
        "--clickhouse-database",
        "qa_raw",
        "--gcs-bucket",
        "qa-scaffold-bucket",
    ];

    let named = init(&[&full[..], &["--clickhouse-user", "qa_loader"]].concat());
    assert!(
        named.status.success(),
        "init with the ClickHouse flags must exit 0; stderr:\n{}",
        String::from_utf8_lossy(&named.stderr)
    );
    let yaml = String::from_utf8_lossy(&named.stdout);
    for want in [
        "target: clickhouse",
        "url: http://ch.example:8123",
        "database: qa_raw",
        "user: qa_loader",
        "password_env: CLICKHOUSE_PASSWORD",
    ] {
        assert!(yaml.contains(want), "missing `{want}` in:\n{yaml}");
    }
    let defaulted = String::from_utf8_lossy(&init(&full).stdout).to_string();
    assert!(
        defaulted.contains("user: default"),
        "no --clickhouse-user scaffolds ClickHouse's own default user:\n{defaulted}"
    );
    let neither = init(&[]);
    assert!(
        neither.status.success()
            && !String::from_utf8_lossy(&neither.stdout).contains("clickhouse"),
        "no warehouse flags, no load block — and the user's default must not demand a URL"
    );
    let on_s3 = init(&[
        "--clickhouse-url",
        "http://ch.example:8123",
        "--clickhouse-database",
        "qa_raw",
        "--s3-bucket",
        "qa-scaffold-s3",
    ]);
    let s3_yaml = String::from_utf8_lossy(&on_s3.stdout);
    assert!(
        on_s3.status.success()
            && s3_yaml.contains("type: s3")
            && s3_yaml.contains("target: clickhouse"),
        "ClickHouse loads an export staged on S3 too:\n{s3_yaml}"
    );

    for (refused, why) in [
        (
            &["--clickhouse-url", "http://x:8123", "--gcs-bucket", "b"][..],
            "a URL with no database",
        ),
        (
            &["--clickhouse-database", "d", "--gcs-bucket", "b"][..],
            "a database with no URL",
        ),
        (&["--clickhouse-user", "u"][..], "a user with no URL"),
        (
            &[
                "--clickhouse-url",
                "http://x:8123",
                "--clickhouse-database",
                "d",
            ][..],
            "no GCS bucket to load from",
        ),
        (
            &[
                &full[..],
                &["--bigquery-project", "p", "--bigquery-dataset", "d"],
            ]
            .concat()[..],
            "two warehouses at once",
        ),
    ] {
        assert!(
            !init(refused).status.success(),
            "must refuse {why}: {refused:?}"
        );
    }
}

/// `rivet init --azure-container --azure-account --azure-endpoint` writes a config that runs AS
/// WRITTEN into Azurite with the account key in `AZURE_STORAGE_KEY` (and the source in `DATABASE_URL`,
/// as every generated config takes it): the parts and the
/// manifest land under `exports/<table>/`, and DuckDB's azure extension reads the source's ids and
/// names back from the container.
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_azure_scaffold_runs_as_written_into_azurite() {
    let (pg, _azurite, _duckdb) = needs::<(Postgres, Azurite, DuckDb)>();
    let pg_url = pg.url();
    let table = seed_pg_numeric_table(7);
    let container = unique_name("init-az").replace('_', "-");
    ensure_azure_container(&container);
    let dir = tempfile::tempdir().expect("a config dir");
    let config = dir.path().join("rivet.yaml");
    let init = run_rivet(&[
        "init",
        "--source",
        pg_url.as_str(),
        "--table",
        table.name(),
        "--azure-container",
        &container,
        "--azure-account",
        AZURITE_ACCOUNT,
        "--azure-endpoint",
        AZURITE_ENDPOINT,
        "-o",
        config.to_str().unwrap(),
    ]);
    assert!(
        init.status.success(),
        "{}",
        String::from_utf8_lossy(&init.stderr)
    );
    let yaml = std::fs::read_to_string(&config).unwrap();
    assert!(
        !yaml.contains(AZURITE_KEY),
        "the key never reaches the config:\n{yaml}"
    );
    let run = run_rivet_in_dir(
        dir.path(),
        &["run", "-c", "rivet.yaml"],
        &[
            ("AZURE_STORAGE_KEY", AZURITE_KEY),
            ("DATABASE_URL", pg_url.as_str()),
        ],
    );
    assert!(
        run.status.success(),
        "the generated config runs as written:\n{yaml}\n{}",
        String::from_utf8_lossy(&run.stderr)
    );
    let prefix = format!("exports/{}/", table.name());
    let names = azure_blob_names(&container, &prefix);
    assert!(
        names.iter().any(|n| n.ends_with("manifest.json")),
        "{names:?}"
    );
    let landed = tempfile::tempdir().expect("a download dir");
    let fetched = std::process::Command::new("az")
        .args([
            "storage",
            "blob",
            "download-batch",
            "--source",
            &container,
            "--pattern",
            &format!("{prefix}*.parquet"),
            "--destination",
            landed.path().to_str().unwrap(),
            "--connection-string",
            AZURITE_CONN_STRING,
        ])
        .output()
        .expect("spawn az");
    assert!(
        fetched.status.success(),
        "az downloads the parts: {}",
        String::from_utf8_lossy(&fetched.stderr)
    );
    let mut c = pg_connect();
    let source_ids: Vec<i64> = c
        .query(&format!("SELECT id FROM {} ORDER BY id", table.name()), &[])
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    let parts = landed.path().join(&prefix);
    let mut ids = dir_parquet_ids(&parts);
    ids.sort_unstable();
    assert_eq!(
        ids, source_ids,
        "the parts az fetched hold the source's ids"
    );
    let source_names: std::collections::BTreeSet<String> = c
        .query(&format!("SELECT name FROM {}", table.name()), &[])
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(
        dir_parquet_distinct_strings(&parts, "name"),
        source_names,
        "and its names"
    );
}

const PARTITION_BUCKET: &str = "rivet-qa-init-partition";

/// A column type init may partition by: its SQL, whether BigQuery and ClickHouse partition by it as rivet delivers it, and the declaration that makes them.
struct Stamp {
    sql: &'static str,
    bigquery: bool,
    clickhouse: bool,
    declared: &'static str,
}

/// The stamp types of `engine` on both sides of a microsecond; PostgreSQL and MySQL hold none finer.
fn stamps(engine: SqlEngine) -> Vec<Stamp> {
    let stamp = |sql, bigquery, clickhouse, declared| Stamp {
        sql,
        bigquery,
        clickhouse,
        declared,
    };
    if engine.folds_upper() {
        return vec![
            stamp("TIMESTAMP(6)", true, true, ""),
            stamp("TIMESTAMP(9)", false, false, "timestamp"),
            stamp("TIMESTAMP(9) WITH TIME ZONE", false, false, "timestamp_tz"),
            stamp(
                "TIMESTAMP(9) WITH LOCAL TIME ZONE",
                false,
                false,
                "timestamp_tz",
            ),
        ];
    }
    vec![
        stamp("DATETIME2(6)", true, true, ""),
        stamp("DATETIME2", false, true, "timestamp"),
        stamp("DATETIMEOFFSET", false, true, "timestamp_tz"),
    ]
}

/// `rivet run` then `rivet load` of `yaml` in a directory of its own, with no Google credential to reach a cloud with; the exit and the words of the load.
fn run_and_load(engine: SqlEngine, yaml: &str) -> (bool, String) {
    let dir = tempfile::tempdir().expect("a config dir");
    std::fs::write(dir.path().join("rivet.yaml"), yaml).expect("write the config");
    let no_key = dir.path().join("no-key.json").display().to_string();
    let envs = [
        ("DATABASE_URL", engine.url()),
        ("CLICKHOUSE_PASSWORD", CLICKHOUSE_PASSWORD.get()),
        ("GOOGLE_APPLICATION_CREDENTIALS", no_key.as_str()),
        ("RIVET_BQ_ACCESS_TOKEN", ""),
    ];
    let rivet = |args: &[&str]| run_rivet_in_dir(dir.path(), args, &envs);
    let ran = rivet(&["run", "-c", "rivet.yaml"]);
    assert!(
        ran.status.success(),
        "the generated config runs:\n{yaml}\n{}",
        String::from_utf8_lossy(&ran.stderr)
    );
    let load = rivet(&["load", "-c", "rivet.yaml"]);
    let said = String::from_utf8_lossy(&load.stderr).to_string();
    (load.status.success(), said)
}

/// `yaml` with the generated `query:` over all columns of `table` as `table:`, whose catalog types the rig's oracle reads.
fn reading_the_table(yaml: &str, table: &str) -> String {
    let (head, rest) = yaml.split_once("    query: >\n").expect("a query");
    let rest: Vec<&str> = rest.lines().skip(2).collect();
    format!("{head}    table: {table}\n{}\n", rest.join("\n"))
}

/// `yaml` with its export staged under a prefix of its own and `columns` declared.
fn declaring(yaml: &str, columns: &str) -> String {
    let stage = unique_name("again");
    yaml.replacen("prefix: exports/", &format!("prefix: {stage}/"), 1)
        .replacen(
            "    format: parquet",
            &format!("    columns: {columns}\n    format: parquet"),
            1,
        )
}

/// The config `rivet init` writes over a stamp column loads: partitioned where the warehouse can, else without a partition and with a note whose declaration, once made, partitions it. BigQuery is graded up to its login, ClickHouse by its own catalog.
fn init_partitions_only_by_what_the_load_takes(engine: SqlEngine) {
    let _held = engine.alive_with::<(ClickHouse, FakeGcs)>();
    ensure_gcs_bucket(PARTITION_BUCKET);
    let written_db = crate::live_clickhouse_load::Db::new("init_part");
    let declared_db = crate::live_clickhouse_load::Db::new("init_part_declared");
    for s in stamps(engine) {
        let (table, _table) = engine.create(
            "init_part",
            &format!("id INT PRIMARY KEY, made_at {} NOT NULL", s.sql),
        );
        engine.insert_rows(&table, "id, made_at", 1..=1, |id| {
            format!(
                "({id}, {})",
                engine.timestamp_literal("2026-01-02 03:04:05")
            )
        });
        let bigquery = ["--bigquery-project", "none", "--bigquery-dataset", "none"];
        let clickhouse = [
            "--clickhouse-url",
            CLICKHOUSE_HTTP_URL.get(),
            "--clickhouse-database",
            &written_db.0,
            "--clickhouse-user",
            CLICKHOUSE_USER.get(),
        ];
        for (target, flags, partitions) in [
            ("bigquery", &bigquery[..], s.bigquery),
            ("clickhouse", &clickhouse[..], s.clickhouse),
        ] {
            let at = format!("{} into {target}", s.sql);
            let mut args = vec!["--table", &table, "--mode", "full"];
            args.extend(["--gcs-bucket", PARTITION_BUCKET]);
            args.extend(flags);
            let written = InitConfig::generate(engine.url(), &args).yaml();
            let yaml =
                reading_the_table(&crate::live_clickhouse_load::on_fake_gcs(&written), &table);
            let column = if engine.folds_upper() {
                "MADE_AT"
            } else {
                "made_at"
            };
            let grade = |yaml: &str, db: &str, partitioned: bool, at: &str| {
                let (loaded, said) = run_and_load(engine, yaml);
                if target == "bigquery" {
                    assert!(
                        said.contains("[RIVET_CONFIG_SECRET_UNSET]"),
                        "{at}: the load stops at the login, past its plan:\n{yaml}\n{said}"
                    );
                    assert_eq!(
                        said.contains(&format!("partition=`{column}`")),
                        partitioned,
                        "{at}: {said}"
                    );
                    return;
                }
                assert!(loaded, "{at}: the generated config loads:\n{yaml}\n{said}");
                let held = clickhouse_run_sql_json(&format!(
                    "SELECT partition_key, toString(total_rows) AS n FROM system.tables \
                     WHERE database = '{db}' AND lower(name) = lower('{table}')"
                ));
                assert_eq!(held.len(), 1, "{at}: {held:?}");
                assert_eq!(held[0]["n"], "1", "{at}: {held:?}");
                let key = held[0]["partition_key"].as_str().expect("a partition key");
                assert_eq!(key.contains(column), partitioned, "{at}: {held:?}");
            };
            grade(&yaml, &written_db.0, partitions, &at);
            if partitions {
                continue;
            }
            let note = written.replace('#', " ");
            let note = note.split_whitespace().collect::<Vec<_>>().join(" ");
            assert!(
                note.contains(&format!("no partition by {column}:"))
                    && note.contains(&format!("declare {column}: {} under", s.declared)),
                "{at}: the scaffold says why and what to declare:\n{written}"
            );
            let load = "    load:\n      partition: { column: COLUMN, granularity: day }\n";
            let load = load.replace("COLUMN", column);
            let declared = declaring(&yaml, &format!("{{ {column}: {} }}", s.declared));
            let declared = declared.replacen("\nload:\n", &format!("\n{load}\nload:\n"), 1);
            let declared = declared.replace(&written_db.0, &declared_db.0);
            let at = format!("{at}, declared");
            grade(&declared, &declared_db.0, true, &at);
        }
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn init_partitions_a_datetime2_only_where_the_load_does() {
    init_partitions_only_by_what_the_load_takes(SqlEngine::Mssql);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn init_partitions_an_oracle_timestamp_only_where_the_load_does() {
    init_partitions_only_by_what_the_load_takes(SqlEngine::Oracle);
}
