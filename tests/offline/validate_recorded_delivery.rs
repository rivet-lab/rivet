//! `rivet validate` of a prefix with no manifest and no `_SUCCESS`: never delivered exits 0, a recorded delivery exits 3.

use std::path::{Path, PathBuf};
use std::process::Output;

use rivet::state::StateStore;

const RIVET_BIN: &str = env!("CARGO_BIN_EXE_rivet");
const CODE: &str = "RIVET_VERIFY_DELIVERY_ABSENT";
const CODE_PART: &str = "RIVET_VERIFY_PART_MISSING";

/// A config of one local export `orders` writing to `prefix`; returns the config path.
fn write_cfg(dir: &Path, prefix: &Path) -> PathBuf {
    let cfg = dir.join("rivet.yaml");
    let yaml = format!(
        "source:\n  type: postgres\n  url: postgresql://nobody@localhost/nope\nexports:\n  - name: orders\n    query: \"SELECT 1\"\n    mode: full\n    format: parquet\n    destination:\n      type: local\n      path: \"{}\"\n",
        prefix.to_string_lossy()
    );
    std::fs::write(&cfg, yaml).unwrap();
    cfg
}

/// Record a finished run of `export` at `prefix` in the state beside `cfg`, as `rivet run` does.
fn record_run(cfg: &Path, export: &str, run_id: &str, prefix: &str, status: &str) {
    record_run_on(cfg, (export, run_id), prefix, status, "2026-11-01");
}

/// [`record_run`] of the `(export, run)` that ran on `day`.
fn record_run_on(
    cfg: &Path,
    (export, run_id): (&str, &str),
    prefix: &str,
    status: &str,
    day: &str,
) {
    let state = StateStore::open(cfg.to_str().unwrap()).unwrap();
    state
        .runs()
        .begin_run(run_id, export, prefix, &format!("{day}T00:00:00Z"))
        .unwrap();
    state
        .runs()
        .finish_run(run_id, status, &format!("{day}T00:01:00Z"))
        .unwrap();
}

fn validate(cfg: &Path, extra: &[&str]) -> Output {
    std::process::Command::new(RIVET_BIN)
        .args(["validate", "--config", cfg.to_str().unwrap()])
        .args(extra)
        .output()
        .expect("spawn rivet validate")
}

fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

fn uri(prefix: &Path) -> String {
    format!("file://{}", prefix.to_string_lossy())
}

/// A real dataset at `prefix`: manifest, `_SUCCESS` and one part, written by the product's own writer.
fn stage_dataset(prefix: &Path) {
    stage_run(prefix, "r-rec", "part-000001.parquet");
}

/// The delivery of `run_id` at `prefix`, its one part named `file`; returns the manifest it wrote.
fn stage_run(prefix: &Path, run_id: &str, file: &str) -> rivet::manifest::RunManifest {
    use rivet::manifest::{
        MANIFEST_VERSION, ManifestDestination, ManifestPart, ManifestSource, ManifestStatus,
        PartStatus, RunManifest,
    };
    use std::sync::Arc;
    std::fs::create_dir_all(prefix).unwrap();
    let part = prefix.join(file);
    let schema = Arc::new(arrow::datatypes::Schema::new(vec![
        arrow::datatypes::Field::new("id", arrow::datatypes::DataType::Int64, false),
    ]));
    let batch = arrow::record_batch::RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(arrow::array::Int64Array::from(vec![1]))],
    )
    .unwrap();
    let mut w =
        parquet::arrow::ArrowWriter::try_new(std::fs::File::create(&part).unwrap(), schema, None)
            .unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    let m = RunManifest {
        split_window: None,
        checksum_render: None,
        row_hash: None,
        mode: "batch".to_string(),
        manifest_version: MANIFEST_VERSION,
        run_id: run_id.into(),
        export_name: "orders".into(),
        export_family: String::new(),
        started_at: "2026-06-09T12:00:00Z".into(),
        finished_at: "2026-06-09T12:01:00Z".into(),
        status: ManifestStatus::Success,
        source: ManifestSource {
            engine: "postgres".into(),
            schema: Some("public".into()),
            table: Some("orders".into()),
            extraction: None,
        },
        destination: ManifestDestination {
            kind: "local".into(),
            uri: uri(prefix),
        },
        format: "parquet".into(),
        compression: "zstd".into(),
        schema_fingerprint: "xxh3:0123456789abcdef".into(),
        row_count: 1,
        part_count: 1,
        parts: vec![ManifestPart {
            part_id: 1,
            path: file.into(),
            rows: 1,
            size_bytes: std::fs::metadata(&part).unwrap().len(),
            content_fingerprint: format!(
                "xxh3:{:016x}",
                xxhash_rust::xxh3::xxh3_64(&std::fs::read(&part).unwrap())
            ),
            content_md5: String::new(),
            status: PartStatus::Committed,
        }],
        column_checksums: None,
        checksum_key_column: None,
        nulled_cells: None,
        filled_columns: None,
        renamed_columns: None,
    };
    let dest =
        rivet::destination_for_tests::create_destination(&rivet::config::DestinationConfig {
            destination_type: rivet::config::DestinationType::Local,
            path: Some(prefix.to_string_lossy().into_owned()),
            ..Default::default()
        })
        .unwrap();
    rivet::pipeline::for_tests::write_manifest(&*dest, &m).unwrap();
    m
}

/// Three recorded runs of `orders` in `mode` at the one prefix of a config, each with one part: the cursor chain of an incremental export.
struct Chain {
    dir: tempfile::TempDir,
    cfg: PathBuf,
}

impl Chain {
    fn recorded(mode: &str) -> Self {
        use rivet::state::{FilePart, MetricRow};
        let dir = tempfile::tempdir().unwrap();
        let prefix = dir.path().join("out");
        let cfg = write_cfg(dir.path(), &prefix);
        if mode == "incremental" {
            let yaml = std::fs::read_to_string(&cfg).unwrap();
            let cursor = "mode: incremental\n    cursor_column: id";
            std::fs::write(&cfg, yaml.replace("mode: full", cursor)).unwrap();
        }
        for (day, run, low, high) in [
            ("2026-11-01", "r1", None, "1"),
            ("2026-11-02", "r2", Some("1"), "2"),
            ("2026-11-03", "r3", Some("2"), "3"),
        ] {
            let m = stage_run(&prefix, run, &format!("{run}.parquet"));
            record_run_on(&cfg, ("orders", run), &uri(&prefix), "success", day);
            let state = StateStore::open(cfg.to_str().unwrap()).unwrap();
            let part = &m.parts[0];
            state
                .parts()
                .record_file(FilePart {
                    run_id: run,
                    export_name: "orders",
                    file_name: &part.path,
                    rows: part.rows,
                    bytes: i64::try_from(part.size_bytes).unwrap(),
                    format: "parquet",
                    compression: None,
                    cursor_high: None,
                    content_fingerprint: &part.content_fingerprint,
                    content_md5: "",
                })
                .unwrap();
            state
                .metrics()
                .record_metric_full(&MetricRow {
                    export_name: "orders".into(),
                    run_id: run.into(),
                    status: "success".into(),
                    mode: Some(mode.into()),
                    cursor_min: low.map(str::to_string),
                    cursor_max: Some(high.into()),
                    ..Default::default()
                })
                .unwrap();
        }
        Self { dir, cfg }
    }

    /// Take the part of `run` away, and its manifest copy when `whole`.
    fn lose(&self, run: &str, whole: bool) {
        let out = self.dir.path().join("out");
        std::fs::remove_file(out.join(format!("{run}.parquet"))).unwrap();
        if whole {
            std::fs::remove_file(out.join(format!("manifest-{run}.json"))).unwrap();
        }
    }

    /// `validate` exits `code` and prints every one of `told`; what it printed.
    fn ends(&self, extra: &[&str], code: i32, told: &[&str]) -> String {
        let o = validate(&self.cfg, extra);
        let said = text(&o);
        assert_eq!(o.status.code(), Some(code), "{extra:?}: {said}");
        for words in told {
            assert!(said.contains(words), "`{words}` is not in: {said}");
        }
        said
    }
}

#[test]
fn a_part_of_an_earlier_run_that_is_gone_exits_3_and_names_the_way_out() {
    let chain = Chain::recorded("incremental");
    chain.ends(&[], 0, &["PASSED"]);
    chain.lose("r2", false);
    let run = format!(
        "`rivet run -c {} --export orders --resume`",
        chain.cfg.display()
    );
    let way = [CODE_PART, "r2.parquet", "way out:", &run];
    chain.ends(&[], 3, &way);
    chain.ends(&["--depth", "sample"], 3, &way);
    chain.ends(&["--format", "json"], 3, &["\"way_out\"", "--resume"]);
    let light = chain.ends(&["--depth", "light"], 0, &[]);
    assert!(!light.contains("way out"), "{light}");
}

#[test]
fn an_altered_part_of_an_earlier_run_exits_3_and_is_to_be_deleted_first() {
    let chain = Chain::recorded("incremental");
    let part = chain.dir.path().join("out/r1.parquet");
    let mut bytes = std::fs::read(&part).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0xff;
    std::fs::write(&part, bytes).unwrap();
    let told = [
        "RIVET_VERIFY_PART_CHECKSUM_MISMATCH",
        "r1.parquet",
        "delete each named file that is cut or changed",
    ];
    chain.ends(&[], 3, &told);
}

#[test]
fn a_file_of_an_earlier_run_is_read_again_only_where_it_changed_after_that_run() {
    let chain = Chain::recorded("incremental");
    let part = chain.dir.path().join("out/r1.parquet");
    let mut bytes = std::fs::read(&part).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0xff;
    std::fs::write(&part, bytes).unwrap();
    let ended = |day: &str| {
        let state = StateStore::open(chain.cfg.to_str().unwrap()).unwrap();
        let at = format!("{day}T00:01:00Z");
        state.runs().finish_run("r1", "success", &at).unwrap();
    };
    ended("2099-01-01");
    chain.ends(&[], 0, &["PASSED"]);
    ended("2026-11-01");
    chain.ends(&[], 3, &["RIVET_VERIFY_PART_CHECKSUM_MISMATCH"]);
}

#[test]
fn a_file_gone_from_the_folder_of_an_earlier_day_exits_3_with_a_way_that_reads_it() {
    let chain = Chain::recorded("incremental");
    let out = chain.dir.path().join("out");
    let yaml = std::fs::read_to_string(&chain.cfg).unwrap();
    let days = format!("{}/{{date}}", out.display());
    let yaml = yaml.replace(&out.display().to_string(), &days);
    std::fs::write(&chain.cfg, yaml).unwrap();
    let state = StateStore::open(chain.cfg.to_str().unwrap()).unwrap();
    for (run, began, folder) in [
        ("r1", "2026-11-01T10:00:00Z", "2026-11-01"),
        ("r2", "2026-11-02T23:59:59.999Z", "2026-11-03"),
        ("r3", "2026-11-03T10:00:00Z", "2026-11-03"),
    ] {
        stage_run(&out.join(folder), run, &format!("{run}.parquet"));
        let at = uri(&out.join(folder));
        state.runs().begin_run(run, "orders", &at, began).unwrap();
        state.runs().finish_run(run, "success", began).unwrap();
    }
    drop(state);
    let said = chain.ends(&[], 0, &["2026-11-01", "2026-11-03"]);
    assert_eq!(said.matches("PASSED").count(), 2, "{said}");
    std::fs::remove_file(out.join("2026-11-03/r2.parquet")).unwrap();
    let asked = format!("-c {} --export orders", chain.cfg.display());
    let again = format!("run `rivet run {asked} --resume`, which reads the rows");
    let other = format!("`rivet validate {asked} --depth light`");
    let told = [CODE_PART, "r2.parquet", &again, &other];
    let said = chain.ends(&[], 3, &told);
    assert_eq!(said.matches("status:    FAILED").count(), 1, "{said}");
    chain.ends(&["--date", "2026-11-01"], 0, &["PASSED"]);
}

#[test]
fn earlier_runs_gone_with_their_manifests_exit_3_and_are_counted() {
    let chain = Chain::recorded("incremental");
    chain.lose("r1", true);
    chain.lose("r2", true);
    let told = [
        CODE,
        "the state records 2 run(s) here",
        "the oldest: manifest-r1.json",
        "2 of their 2 part(s) are missing too, 2 row(s) in all",
    ];
    chain.ends(&[], 3, &told);
}

#[test]
fn files_a_later_full_run_replaced_are_not_missed() {
    let chain = Chain::recorded("full");
    chain.lose("r1", true);
    chain.lose("r2", false);
    chain.ends(&[], 0, &["PASSED"]);
}

#[test]
fn an_unreadable_state_cannot_answer_for_the_earlier_runs_of_a_cursor_export() {
    let chain = Chain::recorded("incremental");
    let state = chain.dir.path().join(".rivet_state.db");
    std::fs::write(state, "not a sqlite database ".repeat(60)).unwrap();
    let told = ["only the last run was verified", "RIVET_STATE_FILE_CORRUPT"];
    chain.ends(&[], 1, &told);
}

#[test]
fn a_prefix_of_a_recorded_delivery_that_holds_nothing_exits_3_by_code() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().join("out");
    let cfg = write_cfg(dir.path(), &prefix);
    record_run(&cfg, "orders", "r1", &uri(&prefix), "success");
    let o = validate(&cfg, &[]);
    assert_eq!(o.status.code(), Some(3), "{}", text(&o));
    assert!(text(&o).contains(CODE), "{}", text(&o));
    assert!(
        text(&o).contains(&format!(
            "way out:   restore the files from a copy, or: run `rivet run -c {} --export orders` again",
            cfg.display()
        )),
        "the refusal names the remedy: {}",
        text(&o)
    );
}

#[test]
fn a_recorded_delivery_is_found_under_a_trailing_slash() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().join("out");
    let cfg = write_cfg(dir.path(), &prefix);
    record_run(
        &cfg,
        "orders",
        "r1",
        &format!("{}/", uri(&prefix)),
        "success",
    );
    assert_eq!(validate(&cfg, &[]).status.code(), Some(3));
}

#[test]
fn a_delivery_recorded_at_a_parent_prefix_is_not_this_prefixs_delivery() {
    let dir = tempfile::tempdir().unwrap();
    let nested = dir.path().join("out").join("orders");
    let cfg = write_cfg(dir.path(), &nested);
    record_run(
        &cfg,
        "orders",
        "r1",
        &uri(&dir.path().join("out")),
        "success",
    );
    assert_eq!(validate(&cfg, &[]).status.code(), Some(0));
}

#[test]
fn a_prefix_never_delivered_is_still_legacy_run_exit_0_and_creates_no_state() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = write_cfg(dir.path(), &dir.path().join("out"));
    let o = validate(&cfg, &[]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o));
    assert!(text(&o).contains("legacy_run"), "{}", text(&o));
    assert!(
        !dir.path().join(".rivet_state.db").exists(),
        "validate must not create a state file"
    );
}

#[test]
fn a_state_with_no_delivery_and_no_open_run_leaves_the_prefix_never_delivered() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().join("out");
    let cfg = write_cfg(dir.path(), &prefix);
    record_run(&cfg, "orders", "failed", &uri(&prefix), "failed");
    record_run(
        &cfg,
        "other",
        "success-of-another",
        &uri(&prefix),
        "success",
    );
    record_run(
        &cfg,
        "orders",
        "elsewhere",
        &uri(&dir.path().join("somewhere-else")),
        "success",
    );
    record_run(
        &cfg,
        "orders",
        "sibling",
        &uri(&dir.path().join("out-2")),
        "success",
    );
    let o = validate(&cfg, &[]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o));
    assert!(text(&o).contains("legacy_run"), "{}", text(&o));
}

#[test]
fn an_unfinished_run_without_a_manifest_exits_3_by_code_at_every_depth() {
    for status in ["interrupted", "running"] {
        let dir = tempfile::tempdir().unwrap();
        let prefix = dir.path().join("out");
        std::fs::create_dir_all(&prefix).unwrap();
        std::fs::write(prefix.join("part-000001.parquet"), "x").unwrap();
        let cfg = write_cfg(dir.path(), &prefix);
        record_run(&cfg, "orders", "r7", &uri(&prefix), status);
        for depth in ["light", "sample", "full"] {
            let o = validate(&cfg, &["--depth", depth]);
            assert_eq!(o.status.code(), Some(3), "{status}: {}", text(&o));
            assert!(
                text(&o).contains("RIVET_VERIFY_DELIVERY_UNFINISHED")
                    && text(&o).contains("the run 'r7' of `orders`"),
                "{status}: {}",
                text(&o)
            );
        }
    }
}

#[test]
fn an_unfinished_run_elsewhere_or_of_another_export_leaves_the_prefix_never_delivered() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().join("out");
    let cfg = write_cfg(dir.path(), &prefix);
    let sibling = uri(&dir.path().join("out-2"));
    record_run(&cfg, "orders", "sibling", &sibling, "running");
    record_run(&cfg, "other", "theirs", &uri(&prefix), "interrupted");
    record_run(&cfg, "orders#note", "no-unit", &uri(&prefix), "running");
    let o = validate(&cfg, &[]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o));
    assert!(text(&o).contains("legacy_run"), "{}", text(&o));
}

#[test]
fn a_split_export_with_an_unfinished_unit_exits_3_until_its_marker_is_there() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().join("out");
    let cfg = write_cfg(dir.path(), &prefix);
    record_run(&cfg, "orders#1", "u1", &uri(&prefix), "running");
    record_run(
        &cfg,
        "orders#1",
        "far",
        &uri(&dir.path().join("far")),
        "running",
    );
    let refused = |o: &Output| {
        assert_eq!(o.status.code(), Some(3), "{}", text(o));
        assert!(text(o).contains("the run 'u1' of `orders`"), "{}", text(o));
    };
    refused(&validate(&cfg, &[]));
    stage_dataset(&prefix);
    let whole = validate(&cfg, &[]);
    assert_eq!(whole.status.code(), Some(0), "{}", text(&whole));
    std::fs::remove_file(prefix.join("_SUCCESS")).unwrap();
    refused(&validate(&cfg, &[]));
    record_run(&cfg, "orders#1", "u1", &uri(&prefix), "success");
    let finished = validate(&cfg, &[]);
    assert_eq!(finished.status.code(), Some(0), "{}", text(&finished));
}

#[test]
fn an_intact_dataset_with_a_recorded_delivery_still_passes() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().join("out");
    stage_dataset(&prefix);
    let cfg = write_cfg(dir.path(), &prefix);
    record_run(&cfg, "orders", "r1", &uri(&prefix), "success");
    let o = validate(&cfg, &[]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o));
    assert!(text(&o).contains("PASSED"), "{}", text(&o));
}

#[test]
fn a_recorded_delivery_at_another_date_leaves_today_never_delivered() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("rivet.yaml");
    let base = dir.path().join("out");
    std::fs::write(
        &cfg,
        format!(
            "source:\n  type: postgres\n  url: postgresql://nobody@localhost/nope\nexports:\n  - name: orders\n    query: \"SELECT 1\"\n    mode: full\n    format: parquet\n    destination:\n      type: local\n      path: \"{}/{{date}}\"\n",
            base.to_string_lossy()
        ),
    )
    .unwrap();
    record_run(
        &cfg,
        "orders",
        "r1",
        &uri(&base.join("2026-01-01")),
        "success",
    );
    let o = validate(&cfg, &[]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o));
    let o = validate(&cfg, &["--date", "2026-01-01"]);
    assert_eq!(o.status.code(), Some(3), "{}", text(&o));
}

#[test]
fn an_unreadable_state_cannot_prove_never_delivered_and_is_refused_by_code() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = write_cfg(dir.path(), &dir.path().join("out"));
    std::fs::write(
        dir.path().join(".rivet_state.db"),
        "not a sqlite database ".repeat(60),
    )
    .unwrap();
    let o = validate(&cfg, &[]);
    assert_eq!(o.status.code(), Some(1), "{}", text(&o));
    assert!(
        text(&o).contains("RIVET_STATE_FILE_CORRUPT"),
        "{}",
        text(&o)
    );
}

#[test]
fn an_unreadable_state_is_not_read_when_the_manifest_already_decides() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().join("out");
    stage_dataset(&prefix);
    let cfg = write_cfg(dir.path(), &prefix);
    std::fs::write(
        dir.path().join(".rivet_state.db"),
        "not a sqlite database ".repeat(60),
    )
    .unwrap();
    let o = validate(&cfg, &[]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o));
    assert!(text(&o).contains("PASSED"), "{}", text(&o));
}

#[test]
fn a_success_marker_without_a_manifest_still_fails_with_or_without_a_record() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().join("out");
    std::fs::create_dir_all(&prefix).unwrap();
    std::fs::write(prefix.join("_SUCCESS"), "xxh3:0000000000000000").unwrap();
    let cfg = write_cfg(dir.path(), &prefix);
    let before = validate(&cfg, &[]);
    assert_eq!(before.status.code(), Some(3), "{}", text(&before));
    record_run(&cfg, "orders", "r1", &uri(&prefix), "success");
    let after = validate(&cfg, &[]);
    assert_eq!(after.status.code(), Some(3), "{}", text(&after));
    assert!(text(&after).contains("RIVET_VERIFY_MANIFEST_MISSING"));
}

#[test]
fn a_pinned_prefix_with_no_manifest_keeps_its_own_refusal() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().join("out");
    let cfg = write_cfg(dir.path(), &prefix);
    record_run(&cfg, "orders", "r1", &uri(&prefix), "success");
    let o = validate(
        &cfg,
        &["--export", "orders", "--prefix", prefix.to_str().unwrap()],
    );
    assert_eq!(o.status.code(), Some(3), "{}", text(&o));
    assert!(
        text(&o).contains("RIVET_VERIFY_MANIFEST_REQUIRED"),
        "{}",
        text(&o)
    );
}
