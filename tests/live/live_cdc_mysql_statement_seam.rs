//! Live MySQL CDC without `columns_from: grants`: a statement that removes a captured table's rows without row events stops the stream, spelled any way the server resolves to the table.

use std::path::Path;

use crate::common::need::*;
use crate::common::*;
use mysql::prelude::Queryable as _;

const STAND_VAR: &str = "RIVET_TEST_MYSQL_STMT_STAND";
const KELVIN: &str = "\u{212A}";
const DOTTED_I: &str = "\u{0130}";

/// Declare `N`, or the one statement-truth entry `RIVET_TEST_MYSQL_STMT_STAND` names, on which the whole cell then runs.
fn declare<N: Needs>() {
    match std::env::var(STAND_VAR).as_deref() {
        Err(_) => {
            needs::<N>();
        }
        Ok("mysql-stmt-80") => {
            needs::<MysqlStmt80>();
        }
        Ok("mysql-stmt-84") => {
            needs::<MysqlStmt84>();
        }
        Ok("mysql-stmt-84-lctn1") => {
            needs::<MysqlStmt84Lctn1>();
        }
        Ok(other) => panic!("{STAND_VAR}={other} names no statement-truth stand entry"),
    }
}

/// The stand under test: the entry `RIVET_TEST_MYSQL_STMT_STAND` names when set, else the CDC server (keeps case) or the gate's folding `mysql-stmt` stand.
fn base_url(folding: bool) -> String {
    match std::env::var(STAND_VAR) {
        Ok(service) => stand_url(&service),
        Err(_) if folding => gate_profile_url("mysql-stmt"),
        Err(_) => mysql_cdc_url()
            .replace("rivet:rivet@", "root:rivet@")
            .replace("/rivet", ""),
    }
}

fn admin(base: &str) -> mysql::Conn {
    mysql::Conn::new(mysql::Opts::from_url(base).unwrap()).unwrap_or_else(|e| {
        let text = format!("live test requires the stand at {base} ({e}); a folding one: docker compose --profile mysql-stmt up -d --wait mysql-stmt-84-lctn1");
        panic!("{}", marked(&service_of(base), &text))
    })
}

/// The stand service `base` is a DSN of, as the down mark names it.
fn service_of(base: &str) -> String {
    match std::env::var(STAND_VAR) {
        Ok(service) => service,
        Err(_) if base == gate_profile_url("mysql-stmt") => MysqlStmt84Lctn1::SERVICE.to_string(),
        Err(_) => MysqlCdc::SERVICE.to_string(),
    }
}

/// `base` with the login `user` in place of a root that has no password.
fn rig_base_url(base: &str, user: &str) -> String {
    if !base.contains("root@") {
        return base.to_string();
    }
    let mut c = admin(base);
    c.query_drop(format!(
        "CREATE USER IF NOT EXISTS '{user}'@'%' IDENTIFIED BY 'rivet'"
    ))
    .unwrap();
    c.query_drop(format!("GRANT ALL ON *.* TO '{user}'@'%'"))
        .unwrap();
    base.replace("root@", &format!("{user}:rivet@"))
}

/// A database of its own on the stand under test and the login of the same name, dropped with the value.
struct Seam {
    base: String,
    db: String,
    lctn: i64,
}

impl Seam {
    fn new(label: &str) -> Self {
        Self::on(base_url(false), label)
    }

    fn folding(label: &str) -> Self {
        Self::on(base_url(true), label)
    }

    fn on(base: String, label: &str) -> Self {
        let db = unique_name(label).to_lowercase();
        let mut c = admin(&base);
        c.query_drop(format!("CREATE DATABASE `{db}`")).unwrap();
        let lctn: i64 = c
            .query_first("SELECT @@global.lower_case_table_names")
            .unwrap()
            .unwrap();
        for ddl in [
            "CREATE TABLE kinds (id INT PRIMARY KEY, v INT)",
            "CREATE TABLE other (id INT PRIMARY KEY, v INT)",
            "CREATE TABLE swap (id INT PRIMARY KEY, v INT)",
            "CREATE TABLE parts (id INT NOT NULL, v INT, PRIMARY KEY (id)) PARTITION BY RANGE (id) \
             (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (100), \
             PARTITION pmax VALUES LESS THAN MAXVALUE)",
            "CREATE TABLE otherparts (id INT NOT NULL, v INT, PRIMARY KEY (id)) PARTITION BY RANGE (id) \
             (PARTITION p0 VALUES LESS THAN (10), PARTITION pmax VALUES LESS THAN MAXVALUE)",
        ] {
            c.query_drop(format!("USE `{db}`")).unwrap();
            c.query_drop(ddl).unwrap();
        }
        Self { base, db, lctn }
    }

    fn conn(&self) -> mysql::Conn {
        let mut c = admin(&self.base);
        c.query_drop("SET NAMES utf8mb4").unwrap();
        c.query_drop(format!("USE `{}`", self.db)).unwrap();
        c
    }

    fn url(&self) -> String {
        format!("{}/{}", rig_base_url(&self.base, &self.db), self.db)
    }

    fn rig(&self, table: &str, dir: &Path) -> Rig {
        Rig::mysql_cdc(&format!("{}.{table}", self.db))
            .source_url(&self.url())
            .checkpoint_path(dir.join(format!("{table}.ckpt")))
            .dest_path(dir.join(format!("out_{table}")))
    }

    fn folds(&self) -> bool {
        self.lctn != 0
    }
}

/// A database spelled in another case than the captured one, dropped with the value.
struct Shadow {
    base: String,
    name: String,
}

impl Shadow {
    fn new(base: &str, name: &str) -> Self {
        let mut c = admin(base);
        c.query_drop(format!("DROP DATABASE IF EXISTS `{name}`"))
            .unwrap();
        c.query_drop(format!("CREATE DATABASE `{name}`")).unwrap();
        c.query_drop(format!("USE `{name}`")).unwrap();
        for t in [
            "KINDS".to_string(),
            format!("{KELVIN}inds"),
            "kinds".to_string(),
        ] {
            c.query_drop(format!("CREATE TABLE `{t}` (id INT PRIMARY KEY, v INT)"))
                .unwrap();
        }
        Self {
            base: base.to_string(),
            name: name.to_string(),
        }
    }
}

impl Drop for Shadow {
    fn drop(&mut self) {
        let _ = admin(&self.base).query_drop(format!("DROP DATABASE IF EXISTS `{}`", self.name));
    }
}

impl Drop for Seam {
    fn drop(&mut self) {
        let _ = admin(&self.base).query_drop(format!(
            "DROP DATABASE IF EXISTS `{0}`; DROP USER IF EXISTS '{0}'@'%'",
            self.db
        ));
    }
}

fn delivered_ids(rig: &Rig) -> Vec<i64> {
    let mut ids: Vec<i64> = read_cdc_changes(&rig.out_dir())
        .iter()
        .map(|c| c.id)
        .collect();
    ids.sort_unstable();
    ids
}

/// The statement that puts `rows` into `table`.
fn insert(table: &str, rows: &str) -> String {
    format!("INSERT INTO `{table}` VALUES {rows}")
}

/// The statements `steps` run after the baseline, then one run that must stop with `code` and exit 5.
fn stops(seam: &Seam, table: &str, rows: &str, steps: &[String], code: &str) {
    stops_then(seam, table, rows, steps, code, |_| {});
}

/// [`stops`], then `after` runs on the rig that was stopped.
fn stops_then(
    seam: &Seam,
    table: &str,
    rows: &str,
    steps: &[String],
    code: &str,
    after: impl FnOnce(&mut Rig),
) {
    let d = tempfile::tempdir().unwrap();
    let mut rig = seam.rig(table, d.path());
    rig.run_ok();
    let mut c = seam.conn();
    c.query_drop(insert(table, rows)).unwrap();
    for s in steps {
        c.query_drop(s).unwrap();
    }
    let left: i64 = c
        .query_first(format!("SELECT count(*) FROM `{table}`"))
        .ok()
        .flatten()
        .unwrap_or(-1);
    let out = rig.run();
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        !out.status.success(),
        "the run exited 0 with {steps:?} in the log; the source now holds {left} rows of `{table}` \
         (-1 when the table is gone), the delivered stream holds inserts of ids {:?} and nothing that retracts them",
        delivered_ids(&rig)
    );
    assert_eq!(out.status.code(), Some(5), "{steps:?}: {said}");
    assert!(
        said.contains(code),
        "{steps:?} must be refused as {code}: {said}"
    );
    assert!(
        said.contains(REBASELINE_REMEDY),
        "{steps:?} must name the re-baseline: {said}"
    );
    after(&mut rig);
}

/// The statements `steps` touch only tables the export does not capture: the run delivers the captured table's own change.
fn passes(seam: &Seam, table: &str, steps: &[String]) {
    delivers(seam, table, steps, &[1, 2]);
}

/// Rows 1 and 2 enter the captured table, `steps` run, and the next run delivers the rows `ids`.
fn delivers(seam: &Seam, table: &str, steps: &[String], ids: &[i64]) {
    let d = tempfile::tempdir().unwrap();
    let rig = seam.rig(table, d.path());
    rig.run_ok();
    let mut c = seam.conn();
    c.query_drop(insert(table, "(1,10),(2,20)")).unwrap();
    for s in steps {
        c.query_drop(s).unwrap();
    }
    rig.run_ok();
    assert_eq!(
        delivered_ids(&rig),
        ids,
        "{steps:?}: the captured table's own rows are delivered"
    );
}

fn recreated_database(db: &str, drop: &str) -> Vec<String> {
    vec![
        drop.to_string(),
        format!("CREATE DATABASE `{db}`"),
        format!("USE `{db}`"),
        CREATE_KINDS.to_string(),
    ]
}

fn needs_a_folding_server(seam: &Seam) -> bool {
    if !seam.folds() {
        skip_live(&format!(
            "lower_case_table_names=0: another spelling is another table; {STAND_VAR} points at a stand that keeps case"
        ));
    }
    seam.folds()
}

const CREATE_KINDS: &str = "CREATE TABLE kinds (id INT PRIMARY KEY, v INT)";
const TRUNCATED: &str = "RIVET_SOURCE_CDC_TRUNCATED";
const UNDECODABLE: &str = "RIVET_SOURCE_CDC_UNDECODABLE";

#[test]
#[ignore = "live: requires docker compose --profile cdc mysql-cdc, or RIVET_TEST_MYSQL_STMT_STAND naming a statement-truth stand"]
fn a_truncate_spelled_in_another_case_stops_the_stream_on_a_folding_server_mysql() {
    declare::<MysqlStmt84Lctn1>();
    let s = Seam::folding("seam_tc");
    if !needs_a_folding_server(&s) {
        return;
    }
    let db = s.db.to_uppercase();
    stops(
        &s,
        "kinds",
        "(1,10),(2,20)",
        &[format!("TRUNCATE TABLE `{db}`.`KINDS`")],
        TRUNCATED,
    );
    let t = Seam::folding("seam_tu");
    stops(
        &t,
        "kinds",
        "(1,10),(2,20)",
        &["TRUNCATE KINDS".to_string()],
        TRUNCATED,
    );
}

#[test]
#[ignore = "live: requires docker compose --profile cdc mysql-cdc, or RIVET_TEST_MYSQL_STMT_STAND naming a statement-truth stand"]
fn a_truncate_spelled_with_a_character_the_server_folds_stops_the_stream_mysql() {
    declare::<MysqlStmt84Lctn1>();
    let s = Seam::folding("seam_tk");
    if !needs_a_folding_server(&s) {
        return;
    }
    stops(
        &s,
        "kinds",
        "(1,10),(2,20)",
        &[format!("TRUNCATE TABLE `{}`.`{KELVIN}inds`", s.db)],
        TRUNCATED,
    );
    let t = Seam::folding("seam_ti");
    stops(
        &t,
        "kinds",
        "(1,10),(2,20)",
        &[format!("TRUNCATE TABLE `{}`.`k{DOTTED_I}nds`", t.db)],
        TRUNCATED,
    );
}

#[test]
#[ignore = "live: requires docker compose --profile cdc mysql-cdc, or RIVET_TEST_MYSQL_STMT_STAND naming a statement-truth stand"]
fn a_drop_spelled_in_another_case_stops_the_stream_on_a_folding_server_mysql() {
    declare::<MysqlStmt84Lctn1>();
    let s = Seam::folding("seam_dc");
    if !needs_a_folding_server(&s) {
        return;
    }
    stops(
        &s,
        "kinds",
        "(1,10),(2,20)",
        &[
            format!("DROP TABLE `{}`.`KINDS`", s.db.to_uppercase()),
            CREATE_KINDS.to_string(),
        ],
        TRUNCATED,
    );
}

#[test]
#[ignore = "live: requires docker compose --profile cdc mysql-cdc, or RIVET_TEST_MYSQL_STMT_STAND naming a statement-truth stand"]
fn a_statement_logged_write_in_another_case_stops_the_stream_on_a_folding_server_mysql() {
    declare::<MysqlStmt84Lctn1>();
    let s = Seam::folding("seam_wc");
    if !needs_a_folding_server(&s) {
        return;
    }
    stops(
        &s,
        "kinds",
        "(1,10),(2,20)",
        &[
            "SET SESSION binlog_format = 'STATEMENT'".to_string(),
            "DELETE FROM KINDS WHERE id = 1".to_string(),
        ],
        UNDECODABLE,
    );
}

#[test]
#[ignore = "live: requires docker compose --profile cdc mysql-cdc, or RIVET_TEST_MYSQL_STMT_STAND naming a statement-truth stand"]
fn a_database_dropped_with_a_captured_table_stops_the_stream_mysql() {
    declare::<(MysqlCdc, MysqlStmt84Lctn1)>();
    for (label, verb) in [("seam_d1", "DATABASE"), ("seam_d2", "SCHEMA")] {
        let s = Seam::new(label);
        stops(
            &s,
            "kinds",
            "(1,10),(2,20)",
            &recreated_database(&s.db, &format!("DROP {verb} `{}`", s.db)),
            TRUNCATED,
        );
    }
    let s = Seam::folding("seam_d3");
    if s.folds() {
        stops(
            &s,
            "kinds",
            "(1,10),(2,20)",
            &recreated_database(
                &s.db,
                &format!("DROP DATABASE IF EXISTS `{}`", s.db.to_uppercase()),
            ),
            TRUNCATED,
        );
    }
}

#[test]
#[ignore = "live: requires docker compose --profile cdc mysql-cdc, or RIVET_TEST_MYSQL_STMT_STAND naming a statement-truth stand"]
fn a_partition_removed_from_a_captured_table_stops_the_stream_mysql() {
    declare::<MysqlCdc>();
    for (label, op) in [
        ("seam_p1", "TRUNCATE PARTITION p0"),
        ("seam_p2", "DROP PARTITION p0"),
        ("seam_p3", "EXCHANGE PARTITION p0 WITH TABLE swap"),
        (
            "seam_p4",
            "EXCHANGE PARTITION p0 WITH TABLE swap WITHOUT VALIDATION",
        ),
    ] {
        let s = Seam::new(label);
        stops(
            &s,
            "parts",
            "(1,10),(2,20)",
            &[format!("ALTER TABLE parts {op}")],
            TRUNCATED,
        );
    }
    an_imported_tablespace_stops_the_stream();
}

#[test]
#[ignore = "live: requires docker compose --profile cdc mysql-cdc, or RIVET_TEST_MYSQL_STMT_STAND naming a statement-truth stand"]
fn a_partitioned_table_exchanged_with_a_captured_table_stops_the_stream_mysql() {
    declare::<MysqlCdc>();
    let s = Seam::new("seam_px");
    stops(
        &s,
        "swap",
        "(1,10),(2,20)",
        &["ALTER TABLE parts EXCHANGE PARTITION p0 WITH TABLE swap".to_string()],
        TRUNCATED,
    );
}

/// Copy the files of InnoDB table `from` over those of `to` inside the server of `s`; `to` has its tablespace discarded.
fn copy_tablespace(s: &Seam, from: &str, to: &str) {
    let port = mysql::Opts::from_url(&s.base).unwrap().get_tcp_port();
    let script = format!(
        "cd /var/lib/mysql/{} && for x in ibd cfg; do cp -p {from}.$x {to}.$x && chown mysql:mysql {to}.$x; done",
        s.db
    );
    let out = std::process::Command::new("docker")
        .args(["exec", "-u", "root", &container_for_port(&port.to_string())])
        .args(["sh", "-c", &script])
        .output()
        .expect("docker exec on the MySQL stand");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

/// The files of `swap`, with its row 7, put in the place of those of the captured table stop the stream, its `DISCARD` in the log or not.
fn an_imported_tablespace_stops_the_stream() {
    for (label, discard_is_logged) in [("seam_t1", 1), ("seam_t2", 0)] {
        let s = Seam::new(label);
        let d = tempfile::tempdir().unwrap();
        let rig = s.rig("kinds", d.path());
        rig.run_ok();
        let (mut lender, mut c) = (s.conn(), s.conn());
        lender.query_drop(insert("swap", "(7,70)")).unwrap();
        lender.query_drop("FLUSH TABLES swap FOR EXPORT").unwrap();
        c.query_drop(format!("SET sql_log_bin = {discard_is_logged}"))
            .unwrap();
        c.query_drop("ALTER TABLE kinds DISCARD TABLESPACE")
            .unwrap();
        copy_tablespace(&s, "swap", "kinds");
        lender.query_drop("UNLOCK TABLES").unwrap();
        c.query_drop("SET sql_log_bin = 1").unwrap();
        c.query_drop("ALTER TABLE kinds IMPORT TABLESPACE").unwrap();
        let out = rig.run();
        let said = String::from_utf8_lossy(&out.stderr).into_owned();
        assert_eq!(
            out.status.code(),
            Some(5),
            "{label}: row 7 came with no row event, the stream holds {:?}: {said}",
            delivered_ids(&rig)
        );
        assert!(said.contains(TRUNCATED), "{label}: {said}");
        assert!(said.contains(REBASELINE_REMEDY), "{label}: {said}");
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_captured_table_renamed_away_or_replaced_by_a_rename_stops_the_stream() {
    declare::<MysqlCdc>();
    let away = "RENAME TABLE kinds TO kinds_o";
    let made = CREATE_KINDS.replace("kinds", "_kinds_new");
    let swap = "RENAME TABLE kinds TO _kinds_old, _kinds_new TO kinds";
    for steps in [
        vec!["RENAME TABLE kinds TO kinds_o, other TO kinds"],
        vec!["ALTER TABLE kinds RENAME TO kinds_o", CREATE_KINDS],
        vec![away, "RENAME TABLES other TO kinds"],
        vec![away, "RENAME TABLE kinds_o TO kinds"],
        vec![
            "RENAME TABLE other TO _other_gho",
            "RENAME TABLE kinds TO _kinds_del, _other_gho TO kinds",
        ],
        vec![made.as_str(), swap],
        vec!["RENAME TABLE swap TO _kinds_new", swap],
    ] {
        let s = Seam::new("seam_rn");
        let steps: Vec<String> = steps.into_iter().map(str::to_string).collect();
        stops(&s, "kinds", "(1,10),(2,20)", &steps, TRUNCATED);
    }
}

/// A copy the log read does not tell the making of leaves the stream running with a warning.
fn a_copy_made_before_the_stream_began_is_warned_of() {
    let s = Seam::new("seam_osc");
    let d = tempfile::tempdir().unwrap();
    let rig = s.rig("kinds", d.path());
    let mut c = s.conn();
    c.query_drop("RENAME TABLE swap TO _kinds_new").unwrap();
    rig.run_ok();
    c.query_drop("RENAME TABLE kinds TO _kinds_old, _kinds_new TO kinds")
        .unwrap();
    c.query_drop(insert("kinds", "(3,30)")).unwrap();
    let out = rig.run();
    let said = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(out.status.success(), "{said}");
    assert!(said.contains("shows neither the tool"), "{said}");
    assert_eq!(said.matches("The stream goes on").count(), 1, "{said}");
    assert_eq!(delivered_ids(&rig), [3]);
}

/// Who made a copy is known to a run that starts after it was made: a person's stops each run, a tool's stops and warns of none.
fn the_maker_of_a_copy_is_known_to_the_next_run() {
    for by_tool in [false, true] {
        let s = Seam::new("seam_osc");
        let d = tempfile::tempdir().unwrap();
        let rig = s.rig("kinds", d.path());
        let trigger = format!("TRIGGER pt_osc_{}_kinds_ins", s.db);
        let mut c = s.conn();
        rig.run_ok();
        c.query_drop("RENAME TABLE swap TO _kinds_new").unwrap();
        if by_tool {
            c.query_drop(format!(
                "CREATE {trigger} AFTER INSERT ON kinds FOR EACH ROW \
                 REPLACE INTO _kinds_new VALUES (NEW.id, NEW.v)"
            ))
            .unwrap();
        }
        c.query_drop(insert("kinds", "(3,30)")).unwrap();
        rig.run_ok();
        c.query_drop("RENAME TABLE kinds TO _kinds_old, _kinds_new TO kinds")
            .unwrap();
        c.query_drop(insert("kinds", "(4,40)")).unwrap();
        for _ in 0..2 {
            let out = rig.run();
            let said = String::from_utf8_lossy(&out.stderr).into_owned();
            assert_eq!(out.status.success(), by_tool, "{said}");
            assert_eq!(said.contains(TRUNCATED), !by_tool, "{said}");
            let warned = ["shows neither the tool", "The stream goes on"];
            assert!(!warned.iter().any(|w| said.contains(w)), "{said}");
        }
        let want: &[i64] = if by_tool { &[3, 4] } else { &[3] };
        assert_eq!(delivered_ids(&rig), want);
        let positions = dir_parquet_distinct_strings(&rig.out_dir(), "__pos");
        let told = |pos: &String| pos.contains("copies");
        assert!(!positions.iter().any(told), "{positions:?}");
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_cut_over_of_gh_ost_and_pt_osc_leaves_the_stream_running() {
    declare::<MysqlCdc>();
    for (copy, old, by) in [
        ("_kinds_gho", "_kinds_del", "/* gh-ost */"),
        ("_kinds_new", "_kinds_old", ""),
        ("__kinds_new", "__kinds_old", ""),
    ] {
        let s = Seam::new("seam_osc");
        let trigger = format!("TRIGGER pt_osc_{}_kinds_ins", s.db);
        let mut steps = vec![
            format!("CREATE {by} TABLE {copy} LIKE kinds"),
            format!("INSERT INTO {copy} SELECT * FROM kinds"),
            format!("RENAME {by} TABLE kinds TO {old}, {copy} TO kinds"),
            insert("kinds", "(3,30)"),
        ];
        if by.is_empty() {
            let watch = format!(
                "CREATE {trigger} AFTER INSERT ON kinds FOR EACH ROW \
                 REPLACE INTO {copy} VALUES (NEW.id, NEW.v)"
            );
            steps.insert(1, watch);
            steps.push(format!("DROP {trigger}"));
        }
        delivers(&s, "kinds", &steps, &[1, 2, 3]);
    }
    a_copy_made_before_the_stream_began_is_warned_of();
    the_maker_of_a_copy_is_known_to_the_next_run();
}

#[test]
#[ignore = "live: requires docker compose --profile cdc mysql-cdc, or RIVET_TEST_MYSQL_STMT_STAND naming a statement-truth stand"]
fn the_same_statements_on_tables_the_export_does_not_capture_leave_the_stream_running_mysql() {
    declare::<(MysqlCdc, MysqlStmt84Lctn1)>();
    for s in [Seam::new("seam_n1"), Seam::folding("seam_n5")] {
        let mut steps = vec![
            "TRUNCATE TABLE other".to_string(),
            "ALTER TABLE otherparts TRUNCATE PARTITION p0".to_string(),
            "ALTER TABLE otherparts DROP PARTITION p0".to_string(),
            "ALTER TABLE parts EXCHANGE PARTITION p0 WITH TABLE swap".to_string(),
            "DROP TABLE swap".to_string(),
        ];
        if s.folds() {
            steps.push(format!("TRUNCATE TABLE `{}`.`OTHER`", s.db.to_uppercase()));
        }
        passes(&s, "kinds", &steps);
    }
    let t = Seam::new("seam_n2");
    let other = Seam::new("seam_n3");
    let _ = &other;
    passes(&t, "kinds", &[format!("DROP DATABASE `{}`", other.db)]);
    statements_on_a_namesake_in_another_database_pass();
}

/// A bare `table: kinds` means the table of its own database: statements on `kinds` of another one, and an order by a column named like one, leave the stream running.
fn statements_on_a_namesake_in_another_database_pass() {
    let (s, other) = (Seam::new("seam_b1"), Seam::new("seam_b2"));
    let d = tempfile::tempdir().unwrap();
    let rig = Rig::mysql_cdc("kinds")
        .source_url(&s.url())
        .checkpoint_path(d.path().join("kinds.ckpt"))
        .dest_path(d.path().join("out_kinds"));
    let (mut c, mut namesake) = (s.conn(), other.conn());
    c.query_drop("ALTER TABLE kinds ADD COLUMN discard INT")
        .unwrap();
    rig.run_ok();
    for sql in [
        insert("kinds", "(7,70)").as_str(),
        format!("TRUNCATE TABLE `{}`.`kinds`", other.db).as_str(),
        "ALTER TABLE kinds RENAME COLUMN v TO w",
        "ALTER TABLE kinds MODIFY w BIGINT",
        "ALTER TABLE kinds DISCARD TABLESPACE",
        "RENAME TABLE kinds TO gone, parts TO kinds",
        "ALTER TABLE kinds TRUNCATE PARTITION p0",
    ] {
        namesake.query_drop(sql).unwrap();
    }
    c.query_drop("ALTER TABLE kinds ORDER BY v, discard")
        .unwrap();
    c.query_drop(insert("kinds", "(1,10,0),(2,20,0)")).unwrap();
    rig.run_ok();
    assert_eq!(delivered_ids(&rig), [1, 2]);
}

#[test]
#[ignore = "live: requires docker compose --profile cdc mysql-cdc, or RIVET_TEST_MYSQL_STMT_STAND naming a statement-truth stand"]
fn on_a_server_that_keeps_case_a_database_spelled_in_another_case_is_another_database_and_leaves_the_stream_running_mysql()
 {
    declare::<MysqlCdc>();
    let s = Seam::new("seam_n4");
    if s.folds() {
        skip_live(&format!(
            "lower_case_table_names={}: another spelling is the same table; point {STAND_VAR} at a case-sensitive stand",
            s.lctn
        ));
        return;
    }
    let shadow = Shadow::new(&s.base, &s.db.to_uppercase());
    passes(
        &s,
        "kinds",
        &[
            format!("TRUNCATE TABLE `{}`.`KINDS`", shadow.name),
            format!("TRUNCATE TABLE `{}`.`{KELVIN}inds`", shadow.name),
            format!("TRUNCATE TABLE `{}`.`kinds`", shadow.name),
            format!("DROP DATABASE `{}`", shadow.name),
        ],
    );
}

#[test]
#[ignore = "live: requires docker compose --profile cdc mysql-cdc, or RIVET_TEST_MYSQL_STMT_STAND naming a statement-truth stand"]
fn the_rebaseline_a_partition_stop_prints_delivers_the_rows_the_source_holds_mysql() {
    declare::<MysqlCdc>();
    let s = Seam::new("seam_rb");
    stops_then(
        &s,
        "parts",
        "(1,10),(2,20)",
        &[
            "ALTER TABLE parts TRUNCATE PARTITION p0".to_string(),
            "INSERT INTO parts VALUES (50,500)".to_string(),
        ],
        TRUNCATED,
        |rig| {
            follow_rebaseline_remedy(rig, false);
        },
    );
}
