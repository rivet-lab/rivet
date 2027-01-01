//! Fields of the config no other live test is red without: each test here fails when rivet does not read its field.

use crate::common::need::{
    Alone, Azurite, ClickHouse, FakeGcs, Minio, Mongo, MongoRs, Mysql, Postgres, PostgresCdc,
    Toxiproxy, needs,
};
use crate::common::*;
use crate::live_clickhouse_load::{Db, PASSWORD_ENV, S3_BUCKET, ch, load_line, on_s3};
use mongodb::bson::doc;
use rivet::config::SourceType;
use std::process::{Command, Output};

/// The variables the MinIO keys are read from.
const KEYS: [(&str, &str); 2] = [
    ("RIVET_TEST_MINIO_AK", MINIO_ACCESS_KEY),
    ("RIVET_TEST_MINIO_SK", MINIO_SECRET_KEY),
];

/// What `out` said, once it ended with exit 0.
fn said_ok(out: &Output) -> String {
    let said = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(out.status.success(), "{:?}\n{said}", out.status.code());
    said
}

/// What a command of the stand printed, once it ended with exit 0.
fn printed(cmd: &mut Command) -> String {
    let out = cmd.output().expect("spawn a stand command");
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{cmd:?}\n{said}");
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

/// The columns of a table of keys alone.
const KEY: &str = "id BIGINT PRIMARY KEY";

/// A full export of a new PostgreSQL table of `columns`, empty, with the table's name and its guard.
fn full_of(columns: &str) -> (Rig, String, Box<dyn std::any::Any>) {
    let (table, guard) = SqlEngine::Pg.create("cfg_field", columns);
    (Rig::pg_batch(&table).mode("full"), table, guard)
}

/// A full export of a new PostgreSQL table of the keys 1 to 5.
fn five_keys() -> (Rig, String, Box<dyn std::any::Any>) {
    let (rig, table, guard) = full_of(KEY);
    SqlEngine::Pg.insert_rows(&table, "id", 1..=5, |i| format!("({i})"));
    (rig, table, guard)
}

/// A full export of what the PostgreSQL query `sql` reads.
fn full_of_query(sql: &str) -> Rig {
    Rig::pg_batch(&unique_name("cfg_query"))
        .mode("full")
        .query(sql)
}

/// A full export of `rows` rows of 1000 random hexadecimal bytes each.
fn wide(rows: u32) -> Rig {
    let text = "(SELECT string_agg(md5(i::text || k::text), '') FROM generate_series(1, 32) k)";
    let from = format!("FROM generate_series(1, {rows}) i");
    full_of_query(&format!("SELECT i AS id, {text} AS body {from}"))
}

/// The bytes of the Parquet parts `lines` write of a table of `rows` rows.
fn size_under(rig: &mut Rig, lines: &[&str]) -> u64 {
    rig.rebuilt(|r| r.restage("full", lines));
    let before = files_with_extension(&rig.out_dir(), "parquet");
    rig.run_ok();
    let parts = files_with_extension(&rig.out_dir(), "parquet");
    let new = parts.iter().filter(|p| !before.contains(p));
    new.map(|p| p.metadata().expect("a part").len()).sum()
}

/// `compression_level:` 9 writes a smaller gzip part than level 1.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_higher_compression_level_writes_a_smaller_part() {
    let _pg = needs::<Postgres>();
    let mut rig = wide(2000);
    let low = size_under(&mut rig, &["compression: gzip", "compression_level: 1"]);
    let high = size_under(&mut rig, &["compression: gzip", "compression_level: 9"]);
    assert!(high < low, "level 9: {high} bytes, level 1: {low} bytes");
}

/// Each `compression_profile:` writes the codec it stands for.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_compression_profile_names_the_codec() {
    let _pg = needs::<Postgres>();
    for (profile, codec) in [
        ("none", "UNCOMPRESSED"),
        ("fast", "SNAPPY"),
        ("balanced", "ZSTD"),
        ("compact", "ZSTD"),
    ] {
        let rig = wide(50);
        let rig = rig.export_line(&format!("compression_profile: {profile}"));
        rig.run_ok();
        let codecs = parquet_codecs(&rig.out_dir());
        assert!(
            codecs.iter().all(|c| c.starts_with(codec)),
            "{profile}: {codecs:?}"
        );
        assert!(!codecs.is_empty(), "{profile}");
    }
}

/// `compression_profile: compact` writes a smaller part than `balanced`: the two share a codec, not a level.
#[test]
#[ignore = "live: requires docker compose stand"]
fn the_compact_profile_writes_a_smaller_part_than_the_balanced_one() {
    let _pg = needs::<Postgres>();
    let words =
        "(SELECT string_agg('order ' || (i * k * k) % 9973, ', ') FROM generate_series(1, 60) k)";
    let from = "FROM generate_series(1, 2000) i";
    let mut rig = full_of_query(&format!("SELECT i AS id, {words} AS body {from}"));
    let balanced = size_under(&mut rig, &["compression_profile: balanced"]);
    let compact = size_under(&mut rig, &["compression_profile: compact"]);
    assert!(compact < balanced, "compact {compact}, balanced {balanced}");
}

/// `parquet.max_row_group_mb: 1` cuts eight megabytes of rows into groups; without it they are one.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_row_group_cap_cuts_the_part() {
    let _pg = needs::<Postgres>();
    let groups = |line: &str| {
        let rig = wide(8000);
        let rig = rig.export_line(line);
        rig.run_ok();
        parquet_row_group_bytes(&rig.out_dir()).len()
    };
    let capped = groups("parquet: { row_group_strategy: auto, max_row_group_mb: 1 }");
    let open = groups("parquet: { row_group_strategy: auto }");
    assert_eq!(open, 1, "the rows fit one group");
    assert!(capped > 4, "{capped} groups under the cap");
}

/// `query_file:` is the SQL the export reads.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_query_file_is_the_query_of_the_export() {
    let _pg = needs::<Postgres>();
    let (rig, table, _guard) = five_keys();
    let rig = rig.query_file("q.sql");
    let sql = format!("SELECT id FROM {} WHERE id > 3", table);
    let beside = rig.config_path().with_file_name("q.sql");
    std::fs::write(beside, sql).expect("write the query");
    rig.run_ok();
    let (ids, _) = ids_and_rows(&rig.read_declared_parts());
    assert_eq!(ids, (4..=5).collect());
}

/// `time_column_type: unix` compares an epoch column with the window's start in seconds.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_unix_time_column_takes_the_rows_of_the_window() {
    let _pg = needs::<Postgres>();
    let (rig, table, _guard) = full_of("id BIGINT PRIMARY KEY, at_s BIGINT");
    let at = |i| format!("({i}, extract(epoch FROM now() - make_interval(days => {i} * 10)))");
    SqlEngine::Pg.insert_rows(&table, "id, at_s", 0..=4, at);
    let rig = rig
        .mode("time_window")
        .export_line("time_column: at_s")
        .export_line("time_column_type: unix")
        .export_line("days_window: 15");
    rig.run_ok();
    let (ids, _) = ids_and_rows(&rig.read_declared_parts());
    assert_eq!(ids, (0..=1).collect(), "the rows of the last fifteen days");
}

/// `shape_drift_warn_factor: 1.2` warns about a value half as long again; the default of 2 would not.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_lower_shape_drift_factor_warns_of_a_smaller_growth() {
    let _pg = needs::<Postgres>();
    let (rig, table, _guard) = full_of("id BIGINT PRIMARY KEY, body TEXT");
    let long = |i: i64| format!("({i}, repeat('x', {}))", 50 + 50 * i);
    SqlEngine::Pg.insert_rows(&table, "id, body", 1..=1, long);
    let rig = rig.export_line("shape_drift_warn_factor: 1.2");
    rig.run_ok();
    SqlEngine::Pg.insert_rows(&table, "id, body", 2..=2, long);
    let said = said_ok(&rig.run_with_envs(&[("RUST_LOG", "warn")]));
    assert!(said.contains("shape drift in column 'body'"), "{said}");
}

/// `rivet plan` over three exports of one `source_group:` advises to stagger them, and `reconcile_required:` is a reason of the export that asks for it.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_plan_reads_the_source_group_and_the_required_reconcile() {
    let _pg = needs::<Postgres>();
    let (rig, table, _guard) = five_keys();
    let group = "source_group: replica_a";
    let mut rig = rig
        .export_line(group)
        .export_line("reconcile_required: true");
    for name in ["second", "third"] {
        rig = rig
            .also_batch_export(name, &table, "full")
            .also_export_line(group);
    }
    let out = rig.cli(&["plan", "--format", "json"]);
    said_ok(&out);
    let plan = String::from_utf8_lossy(&out.stdout);
    assert!(plan.contains("Source group 'replica_a'"), "{plan}");
    assert!(plan.contains("reconcile_required"), "{plan}");
}

/// `notifications.slack.webhook_url_env:` names the variable that holds the webhook.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_webhook_named_by_its_variable_is_told_of_the_run() {
    let _pg = needs::<Postgres>();
    let rig = full_of_query("SELECT id FROM cfg_field_never_created");
    let (url, got) = crate::live_cdc_schema_drift::one_shot_webhook();
    let rig = rig
        .top_line("notifications: { slack: { webhook_url_env: RIVET_TEST_HOOK, on: [failure] } }");
    let out = rig.run_with_envs(&[("RIVET_TEST_HOOK", &url)]);
    assert!(!out.status.success(), "there is no such table");
    let told = got.recv_timeout(std::time::Duration::from_secs(10));
    let told = told.expect("the webhook is told of the failed run");
    assert!(told.contains(rig.export_name()), "{told}");
}

/// Two exports that each hold the source for two seconds overlap when `line` asks for it.
fn exports_overlap_under(line: &str) {
    let _pg = needs::<Postgres>();
    let slow = "SELECT i AS id FROM generate_series(1, 3) i, pg_sleep(2)";
    let rig = Rig::pg_batch("first").mode("full").query(slow);
    let rig = rig.also_export("second", slow).top_line(line);
    rig.run_ok();
    let sql = "SELECT COUNT(*) FROM run_status a JOIN run_status b ON a.run_id < b.run_id \
               WHERE a.started_at < b.finished_at AND b.started_at < a.finished_at";
    assert_eq!(rig.state_count(sql), 1, "`{line}` runs the two at once");
}

/// `parallel_exports: true` runs the exports of a config at once.
#[test]
#[ignore = "live: requires docker compose stand"]
fn parallel_exports_run_at_once() {
    exports_overlap_under("parallel_exports: true");
}

/// `parallel_export_processes: true` runs them at once in processes of their own.
#[test]
#[ignore = "live: requires docker compose stand"]
fn parallel_export_processes_run_at_once() {
    exports_overlap_under("parallel_export_processes: true");
}

/// A source written as `host`, `port`, `user`, `database` and a password, inline or by its variable, is the one read; its port is not PostgreSQL's default.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_source_written_by_its_fields_is_read() {
    let _pg = needs::<PostgresCdc>();
    let table = unique_name("cfg_source");
    let _table = pg_same_table_on(postgres_cdc_url(), &table, 5);
    let url = reqwest::Url::parse(postgres_cdc_url()).expect("the stand's URL");
    let port = url.port().expect("the stand names its port");
    let batch = reqwest::Url::parse(POSTGRES_URL).expect("the batch stand's URL");
    assert_ne!(
        Some(port),
        batch.port(),
        "a default would hide an unread `port:`"
    );
    let (host, user) = (url.host_str().expect("a host"), url.username());
    let database = url.path().trim_start_matches('/');
    let secret = url.password().expect("a password");
    let at = format!("host: {host}, port: {port}, user: {user}, database: {database}");
    for password in [
        format!("password: {secret}"),
        "password_env: RIVET_TEST_FIELD_PW".to_string(),
    ] {
        let rig = Rig::pg_batch(&table).mode("full");
        let rig = rig.source_fields(&format!("{at}, {password}"));
        said_ok(&rig.run_with_envs(&[("RIVET_TEST_FIELD_PW", secret)]));
        let (ids, _) = ids_and_rows(&rig.read_declared_parts());
        assert_eq!(ids, (1..=5).collect(), "{password}");
    }
}

/// A MySQL server whose certificate its own CA signed is read with that `tls.ca_file` and `accept_invalid_hostnames`, and refused without either.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_private_ca_and_a_foreign_hostname_are_each_accepted_by_their_own_field() {
    let _mysql = needs::<Mysql>();
    let dir = tempfile::tempdir().expect("a directory for the CA");
    let ca = dir.path().join("ca.pem");
    let server = crate::common::need::container_of("mysql");
    let pem =
        printed(Command::new("docker").args(["exec", &server, "cat", "/var/lib/mysql/ca.pem"]));
    std::fs::write(&ca, pem).expect("write the CA");
    let ca = format!("ca_file: \"{}\"", ca.display());
    let names = "accept_invalid_hostnames: true";
    let read = |fields: &str| {
        let line = format!("tls: {{ {fields} }}");
        let two = "SELECT 1 AS id UNION ALL SELECT 2";
        let rig = Rig::mysql_batch(&unique_name("cfg_tls"))
            .query(two)
            .mode("full")
            .source_line(&line);
        let out = rig.run();
        (out, rig)
    };
    let (out, rig) = read(&format!("{ca}, {names}"));
    said_ok(&out);
    assert_eq!(
        ids_and_rows(&rig.read_declared_parts()).0,
        (1..=2).collect()
    );
    for alone in [ca.as_str(), names] {
        let (out, _rig) = read(alone);
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success(), "{alone} alone is not enough\n{said}");
        assert!(said.contains("certificate"), "{alone}: {said}");
    }
}

/// `destination.session_token_env:` signs an upload with temporary keys, which MinIO refuses without their token.
#[test]
#[ignore = "live: requires docker compose stand"]
fn temporary_s3_keys_upload_with_their_session_token() {
    let (_pg, minio) = needs::<(Postgres, Minio)>();
    let bucket = "rivet-qa-config-fields";
    ensure_minio_bucket(bucket);
    let keys = format!("{MINIO_ACCESS_KEY}:{MINIO_SECRET_KEY}");
    let ask = "Action=AssumeRole&Version=2011-06-15&DurationSeconds=3600";
    let sign = ["-sS", "--aws-sigv4", "aws:amz:us-east-1:sts", "--user"];
    let mut sts = Command::new("curl");
    let lent = printed(sts.args(sign).args([&keys, "-d", ask, &minio.url()]));
    let field = |name: &str| {
        let after = lent.split(&format!("<{name}>")).nth(1);
        after.and_then(|t| t.split('<').next()).expect(name)
    };
    let envs = [
        ("RIVET_TEST_TMP_AK", field("AccessKeyId")),
        ("RIVET_TEST_TMP_SK", field("SecretAccessKey")),
        ("RIVET_TEST_TMP_TOKEN", field("SessionToken")),
    ];
    let signed = format!(
        "type: s3, bucket: {bucket}, region: us-east-1, endpoint: \"{}\", \
         access_key_env: RIVET_TEST_TMP_AK, secret_key_env: RIVET_TEST_TMP_SK, \
         session_token_env: RIVET_TEST_TMP_TOKEN",
        minio.url()
    );
    let prefix = unique_name("session");
    let rig = full_of_query("SELECT generate_series(1, 5) AS id");
    said_ok(&rig.dest_fields(&signed, &prefix).run_with_envs(&envs));
    assert_eq!(minio_parquet_total_rows(bucket, &prefix), 5);
}

/// `destination.sas_token_env:` signs an upload into Azure with a shared access signature in place of the account key.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_shared_access_signature_uploads_into_azure() {
    let (_pg, _azurite) = needs::<(Postgres, Azurite)>();
    let container = "rivet-qa-config-fields";
    ensure_azure_container(container);
    let ask = ["storage", "container", "generate-sas", "--name", container];
    let may = ["--permissions", "acdlrw", "--expiry", "2099-01-01T00:00Z"];
    let to = [
        "--connection-string",
        AZURITE_CONN_STRING,
        "--output",
        "tsv",
    ];
    let sas = printed(Command::new("az").args(ask).args(may).args(to));
    let signed = format!(
        "type: azure, bucket: {container}, account_name: {AZURITE_ACCOUNT}, \
         sas_token_env: RIVET_TEST_SAS, endpoint: \"{AZURITE_ENDPOINT}\""
    );
    let prefix = unique_name("sas");
    let rig = full_of_query("SELECT generate_series(1, 5) AS id");
    said_ok(
        &rig.dest_fields(&signed, &prefix)
            .run_with_envs(&[("RIVET_TEST_SAS", &sas)]),
    );
    assert_eq!(azure_parquet_total_rows(container, &prefix), 5);
}

/// A part larger than `destination.oneshot_budget_mb:` is uploaded in pieces, and one within it in one request.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_part_over_the_one_shot_budget_is_uploaded_in_pieces() {
    let (_pg, minio) = needs::<(Postgres, Minio)>();
    let bucket = "rivet-qa-config-fields";
    ensure_minio_bucket(bucket);
    let pieces = |budget: u32| {
        let prefix = unique_name("oneshot");
        let store = format!(
            "type: s3, bucket: {bucket}, region: us-east-1, endpoint: \"{}\", \
             access_key_env: RIVET_TEST_MINIO_AK, secret_key_env: RIVET_TEST_MINIO_SK, \
             oneshot_budget_mb: {budget}",
            minio.url()
        );
        let rig = wide(12_000);
        let rig = rig
            .export_line("compression: none")
            .dest_fields(&store, &prefix);
        said_ok(&rig.run_with_envs(&KEYS));
        let names = minio_object_names(bucket, &prefix);
        let part = names.iter().find(|n| n.ends_with(".parquet"));
        let part = part.expect("a part").trim_start_matches('/');
        let at = part.find(&prefix).map_or(part, |i| &part[i..]);
        let stat = printed(&mut minio_mc(&format!(
            "mc stat --json local/{bucket}/{at}"
        )));
        let stat: serde_json::Value = serde_json::from_str(&stat).expect("`mc stat` prints JSON");
        stat["etag"].as_str().expect("an etag").contains('-')
    };
    assert!(pieces(1), "over the budget: a multipart etag");
    assert!(!pieces(64), "within the budget: the etag of one request");
}

/// `upload_parallelism: 4` uploads the files of one read four at a time: with a store that answers half a second late the run is shorter than one file after another, and delivers the same rows.
#[test]
#[ignore = "live: requires docker compose stand"]
fn several_files_of_one_read_are_uploaded_at_once() {
    let (_pg, (gcs, toxi)) = needs::<(Postgres, (FakeGcs, Alone<Toxiproxy>))>();
    let bucket = "rivet-qa-config-fields";
    ensure_gcs_bucket(bucket);
    let front = ensure_toxi_front(&toxi, &gcs);
    let took = |lines: &[&str]| {
        let prefix = unique_name("uploads");
        let rig = wide(8_000).export_line("compression: none");
        let rig = lines.iter().fold(rig, |rig, line| rig.export_line(line));
        let rig = rig.dest_gcs(bucket, &prefix, front.url());
        let late = toxi_add_latency(&front, 500);
        let started = std::time::Instant::now();
        said_ok(&rig.run());
        let took = started.elapsed();
        toxi_remove_toxic(&front, &late);
        let parts = fake_gcs_names(bucket, &prefix);
        let parts = parts.iter().filter(|n| n.ends_with(".parquet")).count();
        assert!(parts >= 8, "{parts} parts");
        assert_eq!(fake_gcs_parquet_total_rows(bucket, &prefix), 8_000);
        took
    };
    let one = took(&["max_file_size: 512KB"]);
    let four = took(&["max_file_size: 512KB", "upload_parallelism: 4"]);
    let saved = one.saturating_sub(four);
    assert!(
        saved > std::time::Duration::from_secs(2),
        "one at a time {one:?}, four at a time {four:?}"
    );
}

/// `mongo.read_concern: snapshot` and `mongo.no_cursor_timeout:` reach the server's `find`, read off its profiler; a server before 5.0 refuses the snapshot by name.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_mongo_find_carries_the_read_concern_and_the_cursor_flag() {
    let _mongo = needs::<MongoRs>();
    let port = mongo_rs_port();
    let db = unique_name("cfg_find");
    let mongo = MongoTest::connect(port, &db);
    mongo.seed_int_id("t", 5);
    let finds = |options: &str| {
        let mark = unique_name("mark");
        let profile = |level: i32| {
            let set = mongo.run_command_on(&db, doc! { "profile": level });
            set.expect("set the profiler");
        };
        profile(2);
        let rig = Rig::mongo_batch("t").source_url(&MongoTest::url(port, &db));
        rig.mongo(options).export_named(&mark).run_ok();
        profile(0);
        let of = doc! { "command.find": "t", "command.readConcern.level": "snapshot" };
        let held = doc! { "command.find": "t", "command.noCursorTimeout": true };
        let count = |query| {
            let asked = doc! { "count": "system.profile", "query": query };
            let said = mongo.run_command_on(&db, asked).expect("read the profile");
            said.get_i32("n").expect("a count")
        };
        let seen = (count(of), count(held));
        mongo.drop_collection("system.profile");
        seen
    };
    if mongo.server_major() < 5 {
        let rig = Rig::mongo_batch("t").source_url(&MongoTest::url(port, &db));
        let said = rig.mongo("read_concern: snapshot").run_expect_fail();
        assert!(
            said.contains("RIVET_SOURCE_QUERY_FAILED")
                && said.contains("read concern level snapshot"),
            "a server that serves no snapshot read is asked for one and says so: {said}"
        );
    } else {
        let (snapshot, open) = finds("read_concern: snapshot, no_cursor_timeout: false");
        assert!(snapshot > 0, "the read asks for a snapshot");
        assert_eq!(open, 0, "the cursor may time out");
    }
    let (snapshot, open) = finds("read_concern: server, no_cursor_timeout: true");
    assert_eq!(snapshot, 0, "the read asks for no snapshot");
    assert!(open > 0, "the cursor may not time out");
}

/// `mongo.json: canonical` writes each number with its BSON type, `relaxed` as a plain one.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_canonical_mongo_document_names_its_types() {
    let _mongo = needs::<Mongo>();
    let db = unique_name("cfg_json");
    let url = mongo_url(SourceType::Mongo, &db);
    let mongo = MongoTest::connect_url(&url, &db);
    mongo.append_one("t", 7_i64, "seven");
    for (json, written) in [
        ("canonical", r#""_id":{"$numberLong":"7"}"#),
        ("relaxed", r#""_id":7"#),
    ] {
        let rig = Rig::mongo_batch("t").source_url(&url);
        let rig = rig.mongo(&format!("json: {json}"));
        rig.run_ok();
        let documents = delivered_documents(&rig.read_declared_parts());
        assert_eq!(documents.len(), 1, "{json}");
        let text = documents.concat().replace(' ', "");
        assert!(text.contains(written), "{json}: {text}");
    }
}

/// `load.named_collection:` has ClickHouse read the parts from the store itself.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_named_collection_has_clickhouse_read_the_store() {
    let (clickhouse, _minio, _pg) = needs::<(ClickHouse, Minio, Postgres)>();
    ensure_minio_bucket(S3_BUCKET);
    let db = Db::new("rivet_chtest");
    let (rig, table, _guard) = five_keys();
    let collection = ", named_collection: rivet_stand_minio";
    let rig = on_s3(rig).top_line(&load_line(&clickhouse.url(), &db, collection));
    said_ok(&rig.run_with_envs(&KEYS));
    rig.load_ok(
        &[],
        &[KEYS[0], KEYS[1], (PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())],
    );
    let rows = ch(&format!("SELECT count() FROM {}.{}", db.0, table));
    assert_eq!(rows.trim(), "5");
    ch("SYSTEM FLUSH LOGS");
    let pulled = ch(&format!(
        "SELECT count() > 0 FROM system.query_log WHERE type = 'QueryFinish' \
         AND query_kind = 'Insert' AND query ILIKE '%{}%s3(rivet_stand_minio%'",
        db.0
    ));
    assert_eq!(pulled.trim(), "1", "an INSERT reads through the collection");
}

/// The variables a load from S3 into ClickHouse reads.
fn load_envs() -> [(&'static str, &'static str); 3] {
    [KEYS[0], KEYS[1], (PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]
}

/// Column `what` of ClickHouse's own description of the table `name` in `db`.
fn table_setting(db: &Db, name: &str, what: &str) -> String {
    ch(&format!(
        "SELECT {what} FROM system.tables WHERE database = '{}' AND name = '{name}' FORMAT TSVRaw",
        db.0
    ))
}

/// An export's own `load:` wins over the config's: the key and the partition of its table, and the cleaning of its prefix.
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_exports_own_load_block_wins_over_the_configs() {
    let (clickhouse, minio, _pg) = needs::<(ClickHouse, Minio, Postgres)>();
    ensure_minio_bucket(S3_BUCKET);
    let db = Db::new("rivet_chtest");
    let prefix = unique_name("cfgload");
    let columns = "id BIGINT PRIMARY KEY, code BIGINT NOT NULL, at TIMESTAMP NOT NULL";
    let (rig, table, _guard) = full_of(columns);
    let row = |i: i64| format!("({i}, 10 + {i}, TIMESTAMP '2026-0{}-05')", 1 + i / 6);
    SqlEngine::Pg.insert_rows(&table, "id, code, at", 1..=5, row);
    let own = "load: { pk: [code], partition: { column: at, granularity: month }, \
               cleanup_source: true, gc_orphans: true }";
    let rig = rig.mode("incremental").export_line("cursor_column: at");
    let rig = rig
        .export_line(own)
        .dest_s3(S3_BUCKET, &prefix, &minio.url());
    let rig = rig.top_line(&load_line(&clickhouse.url(), &db, ""));
    said_ok(&rig.run_with_envs(&KEYS));
    rig.load_ok(&[], &load_envs());
    SqlEngine::Pg.insert_rows(&table, "id, code, at", 6..=7, row);
    said_ok(&rig.run_with_envs(&KEYS));
    let part = minio_object_names(S3_BUCKET, &prefix);
    let part = part.iter().find(|n| n.ends_with(".parquet"));
    let part = part.expect("the second run's part");
    let stray = part.replace(".parquet", "_stray.parquet");
    minio_put(S3_BUCKET, &stray, b"stray");
    rig.load_ok(&[], &load_envs());

    let log = format!("{}__changes", table);
    assert_eq!(table_setting(&db, &log, "sorting_key"), "code");
    assert_eq!(table_setting(&db, &log, "partition_key"), "toYYYYMM(at)");
    let codes = ch(&format!(
        "SELECT groupArray(code) FROM (SELECT code FROM {}.{} ORDER BY code)",
        db.0, table
    ));
    assert_eq!(codes.trim(), "[11,12,13,14,15,16,17]");
    let left = minio_object_names(S3_BUCKET, &prefix);
    let left: Vec<_> = left.iter().filter(|n| n.ends_with(".parquet")).collect();
    assert!(
        left.is_empty(),
        "the loaded and the stray part are gone: {left:?}"
    );
}

/// A manifest that counts more source rows than were extracted is loaded only where `allow_source_drift:` accepts it, in the config's `load:` or in the export's own.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_source_drift_is_loaded_only_where_it_is_allowed() {
    let (clickhouse, minio, _pg) = needs::<(ClickHouse, Minio, Postgres)>();
    ensure_minio_bucket(S3_BUCKET);
    let load = |config: &str, export: &str| {
        let db = Db::new("rivet_chtest");
        let prefix = unique_name("cfgdrift");
        let (rig, _, table) = five_keys();
        let rig = rig.dest_s3(S3_BUCKET, &prefix, &minio.url());
        let rig = rig.top_line(&load_line(&clickhouse.url(), &db, config));
        let rig = if export.is_empty() {
            rig
        } else {
            rig.export_line(export)
        };
        said_ok(&rig.run_args_env(&["--reconcile"], &KEYS));
        let names = minio_object_names(S3_BUCKET, &prefix);
        for name in names.iter().filter(|n| n.ends_with(".json")) {
            let text = printed(&mut minio_mc(&format!("mc cat local/{S3_BUCKET}/{name}")));
            let more = text.replace("\"source_row_count\": 5", "\"source_row_count\": 6");
            assert_ne!(more, text, "{name} counts the source's rows");
            minio_put(S3_BUCKET, name, more.as_bytes());
        }
        let out = rig.load_args_env(&[], &load_envs());
        (out, table)
    };
    let (out, _t) = load("", "");
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{said}");
    assert!(said.contains("RIVET_LOAD_SOURCE_FILE_MISMATCH"), "{said}");
    let allowed = "allow_source_drift: true";
    for (config, export) in [
        (format!(", {allowed}"), String::new()),
        (String::new(), format!("load: {{ {allowed} }}")),
    ] {
        let (out, _t) = load(&config, &export);
        assert!(said_ok(&out).contains("source had 6 rows, extracted 5"));
    }
}

/// `row_group_strategy: fixed_rows` cuts a group every `row_group_rows` rows, however small they are.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_fixed_row_strategy_cuts_a_group_every_so_many_rows() {
    let _pg = needs::<Postgres>();
    let rig = full_of_query("SELECT generate_series(1, 500) AS id");
    let rig = rig.export_line("parquet: { row_group_strategy: fixed_rows, row_group_rows: 100 }");
    rig.run_ok();
    assert_eq!(parquet_row_group_bytes(&rig.out_dir()).len(), 5);
}

/// A `cursor_column` outside `mode: incremental` is named as unused, and `check` shows no cursor. Fix cell of #2118.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cursor_column_the_mode_does_not_use_is_named() {
    let _pg = needs::<Postgres>();
    let (rig, _table, _guard) = five_keys();
    let rig = rig.export_line("cursor_column: id");
    let out = rig.cli(&["check"]);
    let said = said_ok(&out) + &String::from_utf8_lossy(&out.stdout);
    assert!(!said.contains("Cursor col"), "{said}");
    assert!(
        said.contains("cursor_column") && said.contains("mode: incremental"),
        "{said}"
    );
    rig.run_ok();
}

/// The scheme of a source URL is read in any letter case. Fix cell of #2124.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_url_scheme_in_upper_case_reaches_the_server() {
    let _pg = needs::<Postgres>();
    let (rig, _table, _guard) = five_keys();
    let (_, rest) = POSTGRES_URL.split_once("://").expect("a scheme");
    rig.source_url(&format!("POSTGRESQL://{rest}")).run_ok();
}
