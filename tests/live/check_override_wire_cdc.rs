//! `rivet check` refuses what the baseline leg of a `mode: cdc` export refuses, with the run's code and exit class.
//!
//! The first run of an export with `initial: snapshot` writes its baseline through a synthesized `mode: full` leg
//! that the stream's own admission never sees; `check` and `doctor` admit that leg too while it is pending.

use crate::check_override_wire::{check_and_run_refuse_alike_by, check_and_run_refuse_alike_of};
use crate::common::*;
use crate::live_int_to_float_override::readback_only;
use std::collections::BTreeSet;

const WIRE: Refused<'static> = Refused::by_code("RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", 1);

fn declare(rig: Rig, column: &str, declared: &str) -> Rig {
    rig.export_line("columns:")
        .export_line(&format!("  {column}: \"{declared}\""))
}

fn as_csv(rig: Rig, column: &str) -> Rig {
    declare(rig.with_format("csv"), column, "decimal(60,10)")
}

fn pending_baseline_is_refused_by_check_like_the_run(mut scn: CdcScenario, want: Refused<'_>) {
    scn.insert(1);
    scn.settle();
    let name = scn.rig.export_name().to_string();
    let rig = a_refused_baseline_may_leave_its_schema_and_checkpoint(scn.rig);
    check_and_run_refuse_alike_by(rig, &name, want);
}

/// Declares the observed schema and range checkpoint a refused baseline leg leaves behind.
pub(crate) fn a_refused_baseline_may_leave_its_schema_and_checkpoint(rig: Rig) -> Rig {
    rig.a_failed_run_may_leave(
        &[Leftover::ObservedSchema, Leftover::ChunkCheckpoint],
        "the refused baseline leg stored the schema it observed and its range checkpoint before the baseline plan refused",
    )
}

fn both_check_spellings_accept(rig: &Rig, name: &str) {
    for args in [
        &["check", "--export", name][..],
        &["check", "--export", name, "--type-report"][..],
    ] {
        let o = rig.cli(args);
        assert_eq!(
            o.status.code(),
            Some(0),
            "{args:?}: {}",
            String::from_utf8_lossy(&o.stderr)
        );
    }
}

fn a_done_baseline_is_not_admitted_again(mut scn: CdcScenario, column: &str) {
    scn.insert(1);
    scn.settle();
    scn.rig.run_ok();
    let name = scn.rig.export_name().to_string();
    scn.rig
        .amend_export_lines(&["columns:", &format!("  {column}: \"string\"")]);
    both_check_spellings_accept(&scn.rig, &name);
}

fn a_pending_baseline_over_columns_the_run_writes_is_accepted(mut scn: CdcScenario) {
    scn.insert(1);
    scn.settle();
    let name = scn.rig.export_name().to_string();
    both_check_spellings_accept(&scn.rig, &name);
    scn.rig.run_ok();
}

fn a_stream_only_export_is_not_admitted_as_a_batch(mut scn: CdcScenario) {
    scn.insert(1);
    scn.settle();
    let name = scn.rig.export_name().to_string();
    both_check_spellings_accept(&scn.rig, &name);
    scn.rig.run_ok();
}

#[test]
#[ignore = "live: requires docker compose --profile cdc postgres-cdc"]
fn a_pending_baseline_wire_mismatch_is_refused_by_check_postgres() {
    pending_baseline_is_refused_by_check_like_the_run(
        CdcScenario::pg_with("cdcw_wire_pg", "id BIGINT PRIMARY KEY, v BIGINT", |r, _| {
            declare(r.cdc_line("initial: snapshot"), "v", "string")
        }),
        WIRE,
    );
}

#[test]
#[ignore = "live: requires docker compose --profile cdc postgres-cdc"]
fn a_pending_baseline_csv_decimal256_is_accepted_by_check_postgres() {
    a_pending_baseline_over_columns_the_run_writes_is_accepted(CdcScenario::pg_with(
        "cdcw_csv_pg",
        "id BIGINT PRIMARY KEY, v NUMERIC(10,2)",
        |r, _| as_csv(r.cdc_line("initial: snapshot"), "v"),
    ));
}

#[test]
#[ignore = "live: requires docker compose --profile cdc postgres-cdc"]
fn a_done_baseline_is_not_admitted_again_postgres() {
    a_done_baseline_is_not_admitted_again(
        CdcScenario::pg_with("cdcw_done_pg", "id BIGINT PRIMARY KEY, v BIGINT", |r, _| {
            r.cdc_line("initial: snapshot")
        }),
        "v",
    );
}

#[test]
#[ignore = "live: requires docker compose --profile cdc postgres-cdc"]
fn a_stream_only_export_is_not_admitted_as_a_batch_postgres() {
    a_stream_only_export_is_not_admitted_as_a_batch(CdcScenario::pg_with(
        "cdcw_only_pg",
        "id BIGINT PRIMARY KEY, v BIGINT",
        |r, _| declare(r, "v", "string"),
    ));
}

#[test]
#[ignore = "live: requires docker compose --profile cdc mysql-cdc"]
fn a_pending_baseline_wire_mismatch_is_refused_by_check_mysql() {
    pending_baseline_is_refused_by_check_like_the_run(
        CdcScenario::mysql_with(
            "cdcw_wire_my",
            "id BIGINT PRIMARY KEY, v VARCHAR(200)",
            |r, _| declare(r.cdc_line("initial: snapshot"), "v", "binary"),
        ),
        WIRE,
    );
}

#[test]
#[ignore = "live: requires docker compose --profile cdc mysql-cdc"]
fn a_pending_baseline_csv_decimal256_is_accepted_by_check_mysql() {
    a_pending_baseline_over_columns_the_run_writes_is_accepted(CdcScenario::mysql_with(
        "cdcw_csv_my",
        "id BIGINT PRIMARY KEY, v DECIMAL(10,2)",
        |r, _| as_csv(r.cdc_line("initial: snapshot"), "v"),
    ));
}

#[test]
#[ignore = "live: requires docker compose --profile cdc mysql-cdc"]
fn a_done_baseline_is_not_admitted_again_mysql() {
    a_done_baseline_is_not_admitted_again(
        CdcScenario::mysql_with("cdcw_done_my", "id BIGINT PRIMARY KEY, v BIGINT", |r, _| {
            r.cdc_line("initial: snapshot")
        }),
        "v",
    );
}

#[test]
#[ignore = "live: requires docker compose --profile cdc mysql-cdc"]
fn a_stream_only_export_is_not_admitted_as_a_batch_mysql() {
    a_stream_only_export_is_not_admitted_as_a_batch(CdcScenario::mysql_with(
        "cdcw_only_my",
        "id BIGINT PRIMARY KEY, v BIGINT",
        |r, _| declare(r, "v", "string"),
    ));
}

#[test]
#[ignore = "live: requires docker compose mssql (CDC)"]
fn a_pending_baseline_wire_mismatch_is_refused_by_check_mssql() {
    let _serial = cross_process_serial("mssql_cdc");
    pending_baseline_is_refused_by_check_like_the_run(
        CdcScenario::mssql_with("cdcw_wire_ms", "id BIGINT PRIMARY KEY, v BIGINT", |r, t| {
            declare(
                r.repoint(&format!("dbo.{t}")).cdc_line("initial: snapshot"),
                "v",
                "string",
            )
        }),
        WIRE,
    );
}

#[test]
#[ignore = "live: requires docker compose mssql (CDC)"]
fn a_done_baseline_is_not_admitted_again_mssql() {
    let _serial = cross_process_serial("mssql_cdc");
    a_done_baseline_is_not_admitted_again(
        CdcScenario::mssql_with("cdcw_done_ms", "id BIGINT PRIMARY KEY, v BIGINT", |r, t| {
            r.repoint(&format!("dbo.{t}")).cdc_line("initial: snapshot")
        }),
        "v",
    );
}

#[test]
#[ignore = "live: requires docker compose mssql (CDC)"]
fn a_stream_only_export_is_not_admitted_as_a_batch_mssql() {
    let _serial = cross_process_serial("mssql_cdc");
    a_stream_only_export_is_not_admitted_as_a_batch(CdcScenario::mssql_with(
        "cdcw_only_ms",
        "id BIGINT PRIMARY KEY, v BIGINT",
        |r, t| declare(r.repoint(&format!("dbo.{t}")), "v", "string"),
    ));
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle (LogMiner)"]
fn a_pending_baseline_wire_mismatch_is_refused_by_check_oracle() {
    let _serial = cross_process_serial("oracle_cdc");
    pending_baseline_is_refused_by_check_like_the_run(
        CdcScenario::oracle_with("cdcw_wire_or", |r, _| {
            declare(r.cdc_line("initial: snapshot"), "V", "decimal(50,2)")
        }),
        WIRE,
    );
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle (LogMiner)"]
fn a_done_baseline_is_not_admitted_again_oracle() {
    let _serial = cross_process_serial("oracle_cdc");
    a_done_baseline_is_not_admitted_again(
        CdcScenario::oracle_with("cdcw_done_or", |r, _| r.cdc_line("initial: snapshot")),
        "V",
    );
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle (LogMiner)"]
fn a_stream_only_export_is_not_admitted_as_a_batch_oracle() {
    let _serial = cross_process_serial("oracle_cdc");
    a_stream_only_export_is_not_admitted_as_a_batch(CdcScenario::oracle_with(
        "cdcw_only_or",
        |r, _| declare(r, "V", "string"),
    ));
}

#[test]
#[ignore = "live: requires docker compose --profile cdc postgres-cdc"]
fn a_pending_baseline_over_columns_the_run_writes_is_accepted_postgres() {
    a_pending_baseline_over_columns_the_run_writes_is_accepted(CdcScenario::pg_with(
        "cdcw_ok_pg",
        "id BIGINT PRIMARY KEY, v BIGINT",
        |r, _| r.cdc_line("initial: snapshot"),
    ));
}

#[test]
#[ignore = "live: requires docker compose --profile cdc mysql-cdc"]
fn a_pending_baseline_over_columns_the_run_writes_is_accepted_mysql() {
    a_pending_baseline_over_columns_the_run_writes_is_accepted(CdcScenario::mysql_with(
        "cdcw_ok_my",
        "id BIGINT PRIMARY KEY, v BIGINT",
        |r, _| r.cdc_line("initial: snapshot"),
    ));
}

#[test]
#[ignore = "live: requires docker compose mssql (CDC)"]
fn a_pending_baseline_over_columns_the_run_writes_is_accepted_mssql() {
    let _serial = cross_process_serial("mssql_cdc");
    a_pending_baseline_over_columns_the_run_writes_is_accepted(CdcScenario::mssql_with(
        "cdcw_ok_ms",
        "id BIGINT PRIMARY KEY, v BIGINT",
        |r, t| r.repoint(&format!("dbo.{t}")).cdc_line("initial: snapshot"),
    ));
}

#[test]
#[ignore = "live: requires docker compose mongo (replica set)"]
fn a_pending_baseline_over_columns_the_run_writes_is_accepted_mongo() {
    a_pending_baseline_over_columns_the_run_writes_is_accepted(CdcScenario::mongo_with(
        "cdcw_ok_mo",
        |r, _| r.cdc_line("initial: snapshot"),
    ));
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle (LogMiner)"]
fn a_pending_baseline_over_columns_the_run_writes_is_accepted_oracle() {
    let _serial = cross_process_serial("oracle_cdc");
    a_pending_baseline_over_columns_the_run_writes_is_accepted(CdcScenario::oracle_with(
        "cdcw_ok_or",
        |r, _| r.cdc_line("initial: snapshot"),
    ));
}

/// A numeric, float or text column under an integer override gets the one answer of the override table on the baseline leg and on a stream-only export: the run and both `check` spellings refuse it at plan time, naming the declared type and a remedy a `mode: cdc` export can take.
fn a_non_integer_under_an_integer_override_is_refused_alike_on_every_leg(
    baseline: CdcScenario,
    stream: CdcScenario,
    column: &str,
    literal: &str,
    qualified: impl Fn(&str) -> String,
) {
    for (mut scn, anchored) in [(baseline, false), (stream, true)] {
        if anchored {
            scn.rig.run_ok();
        }
        let t = qualified(&scn.table);
        scn.sql(&format!("INSERT INTO {t} (id, v) VALUES (1, {literal})"));
        scn.settle();
        if anchored {
            scn.rig
                .amend_export_lines(&["columns:", &format!("  {column}: \"int64\"")]);
        }
        let name = scn.rig.export_name().to_string();
        let rig = a_refused_baseline_may_leave_its_schema_and_checkpoint(scn.rig);
        let said = check_and_run_refuse_alike_by(rig, &name, WIRE);
        assert!(said.contains("int64"), "{said}");
        assert!(
            said.contains("a `mode: cdc` export has no `query:`: remove the override"),
            "{said}"
        );
    }
}

fn numeric_scenarios(
    make: impl Fn(&str, bool) -> CdcScenario,
    column: &str,
    literal: &str,
    qualified: impl Fn(&str) -> String,
) {
    a_non_integer_under_an_integer_override_is_refused_alike_on_every_leg(
        make("snap", true),
        make("strm", false),
        column,
        literal,
        qualified,
    );
}

#[test]
#[ignore = "live: requires docker compose --profile cdc postgres-cdc"]
fn a_numeric_under_an_integer_override_is_refused_alike_on_every_leg_postgres() {
    numeric_scenarios(
        |tag, snap| {
            CdcScenario::pg_with(
                &format!("cdcn_{tag}_pg"),
                "id BIGINT PRIMARY KEY, v NUMERIC(10,2)",
                move |r, _| {
                    if snap {
                        declare(r.cdc_line("initial: snapshot"), "v", "int64")
                    } else {
                        r
                    }
                },
            )
        },
        "v",
        "43.00",
        str::to_string,
    );
}

#[test]
#[ignore = "live: requires docker compose --profile cdc postgres-cdc"]
fn a_text_under_an_integer_override_is_refused_alike_on_every_leg_postgres() {
    numeric_scenarios(
        |tag, snap| {
            CdcScenario::pg_with(
                &format!("cdct_{tag}_pg"),
                "id BIGINT PRIMARY KEY, v TEXT",
                move |r, _| {
                    if snap {
                        declare(r.cdc_line("initial: snapshot"), "v", "int64")
                    } else {
                        r
                    }
                },
            )
        },
        "v",
        "'2'",
        str::to_string,
    );
}

#[test]
#[ignore = "live: requires docker compose --profile cdc mysql-cdc"]
fn a_numeric_under_an_integer_override_is_refused_alike_on_every_leg_mysql() {
    numeric_scenarios(
        |tag, snap| {
            CdcScenario::mysql_with(
                &format!("cdcn_{tag}_my"),
                "id BIGINT PRIMARY KEY, v DECIMAL(10,2)",
                move |r, _| {
                    if snap {
                        declare(r.cdc_line("initial: snapshot"), "v", "int64")
                    } else {
                        r
                    }
                },
            )
        },
        "v",
        "43.00",
        str::to_string,
    );
}

#[test]
#[ignore = "live: requires docker compose mssql (CDC)"]
fn a_numeric_under_an_integer_override_is_refused_alike_on_every_leg_mssql() {
    let _serial = cross_process_serial("mssql_cdc");
    numeric_scenarios(
        |tag, snap| {
            CdcScenario::mssql_with(
                &format!("cdcn_{tag}_ms"),
                "id BIGINT PRIMARY KEY, v NUMERIC(10,2)",
                move |r, t| {
                    let r = r.repoint(&format!("dbo.{t}"));
                    if snap {
                        declare(r.cdc_line("initial: snapshot"), "v", "int64")
                    } else {
                        r
                    }
                },
            )
        },
        "v",
        "43.00",
        |t| format!("dbo.{t}"),
    );
}

#[test]
#[ignore = "live: requires docker compose mssql (CDC)"]
fn a_text_under_an_integer_override_is_refused_alike_on_every_leg_mssql() {
    let _serial = cross_process_serial("mssql_cdc");
    numeric_scenarios(
        |tag, snap| {
            CdcScenario::mssql_with(
                &format!("cdct_{tag}_ms"),
                "id BIGINT PRIMARY KEY, v VARCHAR(20)",
                move |r, t| {
                    let r = r.repoint(&format!("dbo.{t}"));
                    if snap {
                        declare(r.cdc_line("initial: snapshot"), "v", "int64")
                    } else {
                        r
                    }
                },
            )
        },
        "v",
        "'2'",
        |t| format!("dbo.{t}"),
    );
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle (LogMiner)"]
fn a_numeric_under_an_integer_override_is_refused_alike_on_every_leg_oracle() {
    let _serial = cross_process_serial("oracle_cdc");
    numeric_scenarios(
        |tag, snap| {
            CdcScenario::oracle_cols_with(
                &format!("cdcn_{tag}_or"),
                "id NUMBER(18) PRIMARY KEY, v NUMBER(10,2)",
                move |r, _| {
                    if snap {
                        declare(r.cdc_line("initial: snapshot"), "V", "int64")
                    } else {
                        r
                    }
                },
            )
        },
        "V",
        "43.00",
        str::to_string,
    );
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle (LogMiner)"]
fn a_text_under_an_integer_override_is_refused_alike_on_every_leg_oracle() {
    let _serial = cross_process_serial("oracle_cdc");
    numeric_scenarios(
        |tag, snap| {
            CdcScenario::oracle_cols_with(
                &format!("cdct_{tag}_or"),
                "id NUMBER(18) PRIMARY KEY, v VARCHAR2(20)",
                move |r, _| {
                    if snap {
                        declare(r.cdc_line("initial: snapshot"), "V", "int64")
                    } else {
                        r
                    }
                },
            )
        },
        "V",
        "'2'",
        str::to_string,
    );
}

/// A json override over a column whose text is never JSON gets the one answer of the override table on the baseline leg and on a stream-only export: `check` and the run refuse it at plan time, and the remedy the refusal prints, applied over the state the refusal left, delivers the row.
fn a_json_override_over_a_never_json_column_is_refused_alike_on_every_leg(
    make: impl Fn(&str, &str, bool) -> CdcScenario,
    column: &str,
    types: &[(&str, &str, &str, bool)],
    text_is_never_json: bool,
    qualified: impl Fn(&str) -> String,
) {
    for (i, (ty, literal, needle, remedy)) in types.iter().enumerate() {
        for (mut scn, anchored) in [
            (make(&format!("snap{i}"), ty, true), false),
            (make(&format!("strm{i}"), ty, false), true),
        ] {
            if anchored {
                scn.rig.run_ok();
            }
            let t = qualified(&scn.table);
            scn.sql(&format!("INSERT INTO {t} (id, v) VALUES (1, {literal})"));
            scn.settle();
            if anchored {
                scn.rig
                    .amend_export_lines(&["columns:", &format!("  {column}: \"json\"")]);
            }
            let name = scn.rig.export_name().to_string();
            scn.rig =
                a_refused_baseline_may_leave_its_schema_and_checkpoint(readback_only(scn.rig));
            let said = check_and_run_refuse_alike_of(&scn.rig, &name, WIRE);
            let text = format!("declare `{column}: text` to deliver the column as text");
            assert_eq!(said.contains(&text), *remedy, "{ty}: {said}");
            assert_eq!(
                said.contains("its text is never JSON"),
                text_is_never_json,
                "{ty}: {said}"
            );
            apply_the_remedy(&mut scn.rig, column, *remedy);
            scn.rig.run_ok();
            if *remedy && !anchored {
                scn.sql(&format!("INSERT INTO {t} (id, v) VALUES (2, {literal})"));
                scn.settle();
                scn.rig.run_ok();
            }
            let spelled = |dir: std::path::PathBuf| -> BTreeSet<String> {
                dir_parquet_display(&dir, column)
                    .into_iter()
                    .flatten()
                    .collect()
            };
            let (baseline, stream) = (
                spelled(scn.rig.out_dir().join("snapshot")),
                spelled(scn.rig.out_dir()),
            );
            let leg = if anchored { &stream } else { &baseline };
            assert!(
                leg.iter().any(|v| v.contains(*needle)),
                "{ty} (remedy text: {remedy}): the remedy ran green and delivered no {needle}: baseline {baseline:?}, stream {stream:?}"
            );
            assert!(
                baseline.is_empty() || stream.is_empty() || baseline == stream,
                "{ty} (remedy text: {remedy}): one `__changes` log holds two spellings: baseline {baseline:?}, stream {stream:?}"
            );
            if *remedy && !anchored {
                assert!(
                    !baseline.is_empty() && !stream.is_empty(),
                    "{ty}: the text remedy must deliver both legs: baseline {baseline:?}, stream {stream:?}"
                );
            }
        }
    }
}

/// Applies the remedy a refusal printed: the column declared `text`, or the override removed.
fn apply_the_remedy(rig: &mut Rig, column: &str, text: bool) {
    let declared = if text {
        format!("  {column}: \"text\"")
    } else {
        "#".to_string()
    };
    rig.replace_export_line(&format!("  {column}:"), &declared);
    if !text {
        rig.replace_export_line("columns:", "#");
    }
}

#[test]
#[ignore = "live: requires docker compose mssql (CDC)"]
fn a_json_override_over_a_never_json_column_is_refused_alike_on_every_leg_mssql() {
    let _serial = cross_process_serial("mssql_cdc");
    a_json_override_over_a_never_json_column_is_refused_alike_on_every_leg(
        |tag, ty, snap| {
            CdcScenario::mssql_with(
                &format!("cdcj_{tag}_ms"),
                &format!("id BIGINT PRIMARY KEY, v {ty}"),
                move |r, t| {
                    let r = r.repoint(&format!("dbo.{t}"));
                    if snap {
                        declare(r.cdc_line("initial: snapshot"), "v", "json")
                    } else {
                        r
                    }
                },
            )
        },
        "v",
        &[
            ("DATETIME2", "'1999-01-02 03:04:05'", "1999-01-02", false),
            (
                "DATETIMEOFFSET",
                "'1999-01-02 03:04:05 +00:00'",
                "1999-01-02",
                false,
            ),
            ("DATE", "'1999-01-02'", "1999-01-02", false),
            (
                "UNIQUEIDENTIFIER",
                "'550e8400-e29b-41d4-a716-446655440000'",
                "550e8400e29b41d4a716446655440000",
                false,
            ),
            ("XML", "'<a>1</a>'", "<a>1</a>", true),
            (
                "GEOGRAPHY",
                "geography::STGeomFromText('POINT(1 2)', 4326)",
                "e6100000",
                true,
            ),
            (
                "GEOMETRY",
                "geometry::STGeomFromText('POINT(1 2)', 0)",
                "00000000",
                true,
            ),
            ("HIERARCHYID", "hierarchyid::Parse('/1/')", "58", true),
            ("SQL_VARIANT", "CAST(N'abc' AS SQL_VARIANT)", "abc", true),
        ],
        true,
        |t| format!("dbo.{t}"),
    );
}

#[test]
#[ignore = "live: requires docker compose mssql (CDC)"]
fn a_json_override_over_a_binary_column_is_refused_alike_on_every_leg_mssql() {
    let _serial = cross_process_serial("mssql_cdc");
    a_json_override_over_a_never_json_column_is_refused_alike_on_every_leg(
        |tag, ty, snap| {
            CdcScenario::mssql_with(
                &format!("cdcj_{tag}_msb"),
                &format!("id BIGINT PRIMARY KEY, v {ty}"),
                move |r, t| {
                    let r = r.repoint(&format!("dbo.{t}"));
                    if snap {
                        declare(r.cdc_line("initial: snapshot"), "v", "json")
                    } else {
                        r
                    }
                },
            )
        },
        "v",
        &[
            ("VARBINARY(8)", "0x01020304", "01020304", false),
            ("BINARY(4)", "0x0A0B0C0D", "0a0b0c0d", false),
        ],
        false,
        |t| format!("dbo.{t}"),
    );
}

#[test]
#[ignore = "live: requires docker compose --profile cdc mysql-cdc"]
fn a_json_override_over_a_never_json_column_is_refused_alike_on_every_leg_mysql() {
    a_json_override_over_a_never_json_column_is_refused_alike_on_every_leg(
        |tag, ty, snap| {
            CdcScenario::mysql_with(
                &format!("cdcj_{tag}_my"),
                &format!("id BIGINT PRIMARY KEY, v {ty}"),
                move |r, _| {
                    if snap {
                        declare(r.cdc_line("initial: snapshot"), "v", "json")
                    } else {
                        r
                    }
                },
            )
        },
        "v",
        &[
            ("DATE", "'1999-01-02'", "1999-01-02", true),
            ("DATETIME", "'1999-01-02 03:04:05'", "1999-01-02", true),
            (
                "TIMESTAMP NULL",
                "'1999-01-02 03:04:05'",
                "1999-01-02",
                true,
            ),
            ("TIME", "'03:04:05'", "03:04:05", false),
        ],
        true,
        str::to_string,
    );
}

#[test]
#[ignore = "live: requires docker compose --profile cdc postgres-cdc"]
fn a_json_override_over_a_never_json_column_is_refused_alike_on_every_leg_postgres() {
    a_json_override_over_a_never_json_column_is_refused_alike_on_every_leg(
        |tag, ty, snap| {
            CdcScenario::pg_with(
                &format!("cdcj_{tag}_pg"),
                &format!("id BIGINT PRIMARY KEY, v {ty}"),
                move |r, _| {
                    if snap {
                        declare(r.cdc_line("initial: snapshot"), "v", "json")
                    } else {
                        r
                    }
                },
            )
        },
        "v",
        &[
            ("DATE", "'1999-01-02'", "1999-01-02", false),
            ("TIME", "'03:04:05'", "03:04:05", false),
            ("TIMESTAMP", "'1999-01-02 03:04:05'", "1999-01-02", false),
            (
                "TIMESTAMPTZ",
                "'1999-01-02 03:04:05+00'",
                "1999-01-02",
                false,
            ),
            (
                "UUID",
                "'550e8400-e29b-41d4-a716-446655440000'",
                "550e8400e29b41d4a716446655440000",
                false,
            ),
            ("INTERVAL", "'1 day'", "P1D", true),
            ("XML", "'<a>1</a>'", "<a>1</a>", true),
        ],
        true,
        str::to_string,
    );
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle (LogMiner)"]
fn a_json_override_over_a_never_json_column_is_refused_alike_on_every_leg_oracle() {
    let _serial = cross_process_serial("oracle_cdc");
    a_json_override_over_a_never_json_column_is_refused_alike_on_every_leg(
        |tag, ty, snap| {
            CdcScenario::oracle_cols_with(
                &format!("cdcj_{tag}_or"),
                &format!("id NUMBER(18) PRIMARY KEY, v {ty}"),
                move |r, _| {
                    if snap {
                        declare(r.cdc_line("initial: snapshot"), "V", "json")
                    } else {
                        r
                    }
                },
            )
        },
        "V",
        &[
            ("DATE", "DATE '1999-01-02'", "1999-01-02", true),
            (
                "TIMESTAMP WITH LOCAL TIME ZONE",
                "TIMESTAMP '1999-01-02 03:04:05 +00:00'",
                "1999-01-02",
                true,
            ),
        ],
        true,
        str::to_string,
    );
}

#[cfg(feature = "oracle")]
const XMLTYPE_DOCUMENT: &str = "<a>1</a>";

#[cfg(feature = "oracle")]
fn an_xmltype_table(label: &str) -> OracleTable {
    let t = OracleTable::create(label, "id NUMBER(18) PRIMARY KEY, v XMLTYPE");
    ora_exec(&format!(
        "INSERT INTO {} (id, v) VALUES (1, XMLTYPE('{XMLTYPE_DOCUMENT}'))",
        t.name()
    ));
    t
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn a_json_override_over_an_xmltype_is_refused_on_batch_and_the_text_remedy_delivers_the_document_oracle()
 {
    require_alive(LiveService::Oracle);
    let t = an_xmltype_table("cdcj_xb_or");
    let rig = |declared: &str| {
        readback_only(Rig::oracle_batch(t.name()))
            .duckdb_oracle()
            .export_line(&format!("columns: {{V: {declared}}}"))
    };
    let json = rig("json");
    let name = json.export_name().to_string();
    let said = check_and_run_refuse_alike_of(&json, &name, WIRE);
    assert!(said.contains("its text is never JSON"), "{said}");
    let text = "declare `V: text` to deliver the column as text";
    assert!(said.contains(text), "{said}");
    let remedy = rig("text");
    remedy.run_ok();
    let delivered: Vec<String> = dir_parquet_display(&remedy.out_dir(), "V")
        .into_iter()
        .flatten()
        .collect();
    assert!(
        delivered.iter().any(|v| v.contains(XMLTYPE_DOCUMENT)),
        "the text remedy ran green and delivered no {XMLTYPE_DOCUMENT}: {delivered:?}"
    );
    assert_eq!(duckdb_parquet_rows(remedy.oracle_dir()), 1);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle (LogMiner)"]
fn a_cdc_export_of_an_xmltype_table_is_refused_as_unmineable_oracle() {
    let _serial = cross_process_serial("oracle_cdc");
    let unsupported = Refused::by_code("RIVET_SOURCE_CDC_TABLE_UNSUPPORTED", 1);
    let scenario = |tag: &str, snapshot_as: Option<&'static str>| {
        let mut scn = CdcScenario::oracle_cols_with(
            &format!("cdcj_x{tag}_or"),
            "id NUMBER(18) PRIMARY KEY, v XMLTYPE",
            move |r, _| match snapshot_as {
                Some(declared) => declare(r.cdc_line("initial: snapshot"), "V", declared),
                None => r,
            },
        );
        let table = scn.table.clone();
        scn.sql(&format!(
            "INSERT INTO {table} (id, v) VALUES (1, XMLTYPE('{XMLTYPE_DOCUMENT}'))"
        ));
        scn
    };
    let run_refuses = |rig: &Rig, name: &str, tag: &str| {
        let run = rig.run_args(&["--export", name]);
        assert_refused(&run, unsupported);
        let said = String::from_utf8_lossy(&run.stderr).into_owned();
        assert!(said.contains("V XMLTYPE"), "{tag}: {said}");
        assert_eq!(
            duckdb_parquet_rows(rig.oracle_dir()),
            0,
            "{tag}: a refused run delivered rows"
        );
    };
    let mut snap = scenario("snapjson", Some("json"));
    let name = snap.rig.export_name().to_string();
    snap.rig = a_refused_baseline_may_leave_its_schema_and_checkpoint(
        readback_only(snap.rig).duckdb_oracle(),
    );
    run_refuses(&snap.rig, &name, "snapshot, json");
    let checked = snap.rig.cli(&["check", "--export", &name]);
    assert_refused(&checked, WIRE);
    apply_the_remedy(&mut snap.rig, "V", true);
    run_refuses(&snap.rig, &name, "snapshot, text");
    for (tag, declared) in [("strm", None), ("strmjson", Some("json"))] {
        let mut scn = scenario(tag, None);
        if let Some(d) = declared {
            scn.rig
                .amend_export_lines(&["columns:", &format!("  V: \"{d}\"")]);
        }
        let name = scn.rig.export_name().to_string();
        run_refuses(&readback_only(scn.rig).duckdb_oracle(), &name, tag);
    }
}
