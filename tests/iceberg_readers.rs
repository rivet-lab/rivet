//! Trino and Spark read the Iceberg table `rivet load` writes, and every value in it equals the source.
//!
//! One PostgreSQL change stream goes into one table on the stand's MinIO. Each version of the table
//! (a first load, loads that hide rows, a compaction that keeps a file with its deletion vector, one
//! that writes every file again) is registered in both engines and read whole. The services are the
//! `lakehouse` stack: `python3 -m dev.release_oracle.stand_stacks up lakehouse`.
#![forbid(unsafe_code)]
#![allow(clippy::unwrap_used, clippy::expect_used)]
#![cfg_attr(test, expect(clippy::disallowed_methods))]

mod common;

use std::process::Command;

use common::need::{Minio, PostgresCdc, Spark, Trino, needs};
use common::*;

/// The bucket of the table.
const BUCKET: &str = "iceberg-readers";

const KEYS: [(&str, &str); 2] = [
    ("RIVET_TEST_MINIO_AK", MINIO_ACCESS_KEY),
    ("RIVET_TEST_MINIO_SK", MINIO_SECRET_KEY),
];

/// The step that also inserts rows.
const HIDES: &str = "a load that hides rows";

/// A column of the source table, and the text each engine gives its value.
struct Column {
    ddl: &'static str,
    source: &'static str,
    trino: &'static str,
    spark: &'static str,
}

const COLUMNS: &[Column] = &[
    Column {
        ddl: "id BIGINT PRIMARY KEY",
        source: "id::text",
        trino: "cast(id AS varchar)",
        spark: "cast(id AS string)",
    },
    Column {
        ddl: "v BIGINT",
        source: "v::text",
        trino: "cast(v AS varchar)",
        spark: "cast(v AS string)",
    },
    Column {
        ddl: "amount NUMERIC(18,4) DEFAULT (random() * 1000000 - 500000)",
        source: "amount::text",
        trino: "cast(amount AS varchar)",
        spark: "cast(amount AS string)",
    },
    Column {
        ddl: "note TEXT DEFAULT CASE WHEN random() < 0.2 THEN NULL ELSE 'né ' || md5(random()::text) END",
        source: "note",
        trino: "note",
        spark: "note",
    },
    Column {
        ddl: "ratio DOUBLE PRECISION DEFAULT floor(random() * 4096) / 1024",
        source: "(ratio * 1024)::bigint::text",
        trino: "cast(cast(ratio * 1024 AS bigint) AS varchar)",
        spark: "cast(cast(ratio * 1024 AS bigint) AS string)",
    },
    Column {
        ddl: "flag BOOLEAN DEFAULT random() < 0.5",
        source: "flag::text",
        trino: "cast(flag AS varchar)",
        spark: "cast(flag AS string)",
    },
    Column {
        ddl: "day DATE DEFAULT DATE '1960-01-01' + (random() * 40000)::int",
        source: "day::text",
        trino: "cast(day AS varchar)",
        spark: "cast(day AS string)",
    },
    Column {
        ddl: "at TIMESTAMPTZ DEFAULT TIMESTAMPTZ '1960-01-01 00:00:00.123456+02' + random() * INTERVAL '90 years'",
        source: "to_char(at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US')",
        trino: "substr(cast(at AT TIME ZONE 'UTC' AS varchar), 1, 26)",
        spark: "date_format(at, 'yyyy-MM-dd HH:mm:ss.SSSSSS')",
    },
    Column {
        ddl: "code UUID DEFAULT gen_random_uuid()",
        source: "code::text",
        trino: "cast(code AS varchar)",
        spark: "cast(code AS string)",
    },
    Column {
        ddl: "raw BYTEA DEFAULT decode(md5(random()::text), 'hex')",
        source: "encode(raw, 'hex')",
        trino: "lower(to_hex(raw))",
        spark: "lower(hex(raw))",
    },
];

/// The `concat` of every column as `of` spells it, a NULL as `~`.
fn whole_row(of: fn(&Column) -> &'static str) -> String {
    let cells: Vec<String> = COLUMNS
        .iter()
        .map(|c| format!("coalesce({}, '~')", of(c)))
        .collect();
    cells.join(", '|', ")
}

/// One version of the table: its metadata file, and the source's rows when it was written.
struct Version {
    what: &'static str,
    metadata: String,
    rows: Vec<String>,
}

/// The objects under this prefix of the bucket go when the test ends.
struct Objects(String);

impl Drop for Objects {
    fn drop(&mut self) {
        let rm = format!("mc rm --recursive --force local/{BUCKET}/{}/", self.0);
        let _ = minio_mc(&rm).output();
    }
}

/// What `command` prints, which must succeed.
fn printed(command: &mut Command) -> String {
    let out = command.output().expect("spawn docker");
    assert!(
        out.status.success(),
        "{command:?} failed:\n{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).expect("UTF-8")
}

/// The key of the table's newest metadata file, and the deletion vectors its snapshot counts.
fn newest(prefix: &str) -> (String, i64) {
    let listing = printed(&mut minio_mc(&format!(
        "mc ls --recursive local/{BUCKET}/{prefix}/"
    )));
    let (_, name) = listing
        .lines()
        .filter_map(|line| line.split_whitespace().last())
        .filter_map(|key| {
            let file = key.strip_suffix(".metadata.json")?.rsplit_once("/v")?;
            Some((file.1.parse::<u64>().ok()?, key.to_string()))
        })
        .max()
        .expect("a metadata file");
    let key = format!(
        "{prefix}/{}",
        name.trim_start_matches(&format!("{prefix}/"))
    );
    let text = printed(&mut minio_mc(&format!("mc cat local/{BUCKET}/{key}")));
    let table: serde_json::Value = serde_json::from_str(&text).expect("the metadata parses");
    let current = table["snapshots"]
        .as_array()
        .and_then(|all| {
            all.iter()
                .find(|s| s["snapshot-id"] == table["current-snapshot-id"])
        })
        .expect("a current snapshot");
    let vectors = current["summary"]["total-delete-files"].as_str();
    (key, vectors.expect("the total").parse().expect("a count"))
}

/// The rows of every version as the container `trino` reads them, each `<version>|<row>`.
fn trino_rows(trino: &str, name: &str, versions: &[Version]) -> String {
    let mut sql = String::new();
    for (i, v) in versions.iter().enumerate() {
        let (table, file) = v.metadata.split_once("/metadata/").expect("a table");
        sql += &format!(
            "CALL lake.system.register_table(schema_name => 'readers', table_name => '{name}_{i}', \
             table_location => 's3://{BUCKET}/{table}', metadata_file_name => '{file}'); \
             SELECT concat('{i}|', {}) FROM lake.readers.{name}_{i}; \
             CALL lake.system.unregister_table('readers', '{name}_{i}'); ",
            whole_row(|c| c.trino)
        );
    }
    let args = [
        "exec",
        trino,
        "trino",
        "--output-format",
        "TSV",
        "--execute",
    ];
    printed(Command::new("docker").args(args).arg(sql))
}

/// The rows of every version as the container `spark` reads them, each `<version>|<row>`.
fn spark_rows(spark: &str, schema: &str, versions: &[Version]) -> String {
    let mut sql = "USE lake; ".to_string();
    for (i, v) in versions.iter().enumerate() {
        sql += &format!(
            "CALL lake.system.register_table('{schema}.t{i}', 's3://{BUCKET}/{}'); \
             SELECT concat('{i}|', {}) FROM lake.{schema}.t{i}; ",
            v.metadata,
            whole_row(|c| c.spark)
        );
    }
    let args = ["exec", spark, "/opt/spark/bin/spark-sql", "-e"];
    printed(Command::new("docker").args(args).arg(sql))
}

/// Every version in `said` holds the rows the source held when it was written.
fn assert_equal(reader: &str, said: &str, versions: &[Version]) {
    for (i, version) in versions.iter().enumerate() {
        let mut got: Vec<&str> = said
            .lines()
            .filter_map(|line| line.strip_prefix(&format!("{i}|")))
            .collect();
        got.sort_unstable();
        assert_eq!(got, version.rows, "{reader}, {}", version.what);
    }
}

/// The text of every row of the source table, sorted.
fn source_rows(client: &mut postgres::Client, table: &str) -> Vec<String> {
    let row = whole_row(|c| c.source);
    let mut rows: Vec<String> = client
        .query(&format!("SELECT concat({row}) FROM {table}"), &[])
        .expect("the source rows")
        .iter()
        .map(|r| r.get(0))
        .collect();
    rows.sort_unstable();
    rows
}

#[test]
#[ignore = "live: needs PostgresCdc + Minio + Trino + Spark"]
fn an_iceberg_table_reads_as_its_source_in_trino_and_spark() {
    let (_, minio, (trino, spark)) = needs::<(PostgresCdc, Minio, (Trino, Spark))>();
    ensure_minio_bucket(BUCKET);
    let prefix = unique_name("readers");
    let _objects = Objects(prefix.clone());
    let cols: Vec<&str> = COLUMNS.iter().map(|c| c.ddl).collect();
    let mut scn = CdcScenario::pg_seeded_with("readers", &cols.join(", "), 1..=200, |rig, _| {
        rig.cdc("initial: snapshot")
            .dest_s3(BUCKET, &prefix, &minio.url())
            .top_line("load: { target: iceberg, pk: [id] }")
    });
    let table = scn.table.clone();
    let mut source = postgres::Client::connect(postgres_cdc_url(), postgres::NoTls).unwrap();
    let (load, compact): (&[&str], &[&str]) = (&["run", "load"], &["compact"]);
    let steps = [
        ("the first load", String::new(), load, 0),
        (
            HIDES,
            "UPDATE {t} SET v = -v, note = 'changed' WHERE id <= 4; DELETE FROM {t} WHERE id = 5"
                .to_string(),
            load,
            2,
        ),
        (
            "a second file with hidden rows",
            "DELETE FROM {t} WHERE id BETWEEN 211 AND 230".to_string(),
            load,
            3,
        ),
        ("a compaction that keeps a file", String::new(), compact, 1),
        (
            "a load after it",
            "DELETE FROM {t} WHERE id BETWEEN 50 AND 90".to_string(),
            load,
            2,
        ),
        ("a compaction of every file", String::new(), compact, 0),
    ];
    let mut versions = Vec::new();
    for (what, change, commands, vectors) in steps {
        source
            .batch_execute(&change.replace("{t}", &table))
            .unwrap();
        if what == HIDES {
            scn.insert_together(&(201..=240).collect::<Vec<i64>>());
        }
        for command in commands {
            let out = scn.rig.cli_env(&[*command], &KEYS);
            let said = String::from_utf8_lossy(&out.stderr);
            assert!(out.status.success(), "{what}, rivet {command}:\n{said}");
        }
        let (metadata, counted) = newest(&prefix);
        assert_eq!(counted, vectors, "{what}: deletion vectors");
        versions.push(Version {
            what,
            metadata,
            rows: source_rows(&mut source, &table),
        });
    }
    let read = trino_rows(&trino.entry().container, &prefix, &versions);
    assert_equal("Trino", &read, &versions);
    let read = spark_rows(&spark.entry().container, &prefix, &versions);
    assert_equal("Spark", &read, &versions);
}
