//! The type changes an engine says keep every value, held against the values the server has after them.

use std::collections::BTreeSet;

use rivet::config::SourceType;
use rivet::source::Source;
use rivet_core::facade::sql::TableName;

use crate::common::*;

/// A type and the literals of its values.
type Declared = (String, Vec<String>);

/// Every type of the capability ledger with its samples, and the twins that round or spell one of its values anew.
fn declared_types(engine: SqlEngine) -> Vec<Declared> {
    let twins: &[(&str, &str)] = match engine {
        SqlEngine::Mysql => &[
            ("SET('c','b','a')", "'a,c'"),
            ("FLOAT(8,1)", "1.234"),
            ("DOUBLE(8,1)", "1.234"),
            ("FLOAT(10,3)", "1.234"),
            ("DOUBLE(10,3)", "1.234"),
            ("VARCHAR(9) CHARACTER SET ascii", "'a'"),
            ("VARCHAR(9) CHARACTER SET latin1", "'é'"),
            ("VARCHAR(9) CHARACTER SET latin2", "'ž'"),
            ("VARCHAR(9) CHARACTER SET sjis", "'日'"),
            ("VARCHAR(9) CHARACTER SET utf8mb3", "'€'"),
            ("VARCHAR(9) CHARACTER SET utf8mb4", "'😀'"),
            ("TEXT CHARACTER SET gb18030", "'😀'"),
        ],
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => &[("FLOAT(5)", "1.234"), ("VECTOR", "'[1,2]'")],
        SqlEngine::Pg | SqlEngine::Mssql => &[],
    };
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(path.join("docs/type-capability-matrix.yaml")).unwrap();
    let doc: serde_yaml_ng::Value = serde_yaml_ng::from_str(&text).unwrap();
    let rows = &doc["engines"][engine.source_type().label()]["rows"];
    let samples = |r: &serde_yaml_ng::Value| {
        let all = r["sample"].as_sequence().into_iter().flatten();
        all.filter_map(|v| v.as_str().map(str::to_string)).collect()
    };
    let ledger = rows.as_sequence().expect("the engine's ledger rows").iter();
    let ledger = ledger.map(|r| (r["native_type"].as_str().unwrap().to_string(), samples(r)));
    let twins = twins
        .iter()
        .map(|(t, v)| (t.to_string(), vec![v.to_string()]));
    ledger.chain(twins).collect()
}

/// One session that runs statements and tells whether the server took each.
fn session(engine: SqlEngine) -> Box<dyn FnMut(&str) -> bool> {
    use mysql::prelude::Queryable as _;
    match engine {
        SqlEngine::Mysql => {
            let mut conn = mysql_connect();
            conn.query_drop("SET sql_mode = ''").unwrap();
            Box::new(move |sql| conn.query_drop(sql).is_ok())
        }
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => {
            let conn = ora_conn();
            Box::new(move |sql| conn.execute(sql, &[]).is_ok() && conn.commit().is_ok())
        }
        SqlEngine::Pg | SqlEngine::Mssql => panic!("{engine:?} numbers its columns"),
    }
}

/// Whether `sql` selects a row, read by the test's own client.
fn finds_a_row(engine: SqlEngine, sql: &str) -> bool {
    use mysql::prelude::Queryable as _;
    match engine {
        SqlEngine::Mysql => {
            let row: Option<u8> = mysql_connect().query_first(sql).expect(sql);
            row.is_some()
        }
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => !ora_text_rows(sql).is_empty(),
        SqlEngine::Pg | SqlEngine::Mssql => panic!("{engine:?} numbers its columns"),
    }
}

/// How a column of the type `from` is held beside one altered: the type of its untouched twin, and the test that `{w}` is no longer `{c}`.
fn twin_of(engine: SqlEngine, from: &str) -> (String, &'static str) {
    let lob = "DBMS_LOB.COMPARE(TO_NCLOB(c), TO_NCLOB({w})) <> 0";
    match (engine.source_type(), from) {
        (SourceType::Mysql, text) if text.contains("CHAR") || text.contains("TEXT") => (
            from.to_string(),
            "{w} IS NOT NULL AND NOT (HEX(CONVERT(c USING utf8mb4)) <=> HEX(CONVERT({w} USING utf8mb4)))",
        ),
        (SourceType::Mysql, _) => (from.to_string(), "{w} IS NOT NULL AND NOT (c <=> {w})"),
        (_, "LONG") => ("CLOB".to_string(), lob),
        (_, "LONG RAW") => ("BLOB".to_string(), "DBMS_LOB.COMPARE(c, {w}) <> 0"),
        (_, vector) if vector.starts_with("VECTOR") => (
            from.to_string(),
            "DECODE(FROM_VECTOR(c), FROM_VECTOR({w}), 0, 1) = 1",
        ),
        _ => (from.to_string(), "DECODE(c, {w}, 0, 1) = 1"),
    }
}

/// Every type change said to keep the values keeps them, or the server refuses it: in place on Oracle, and on MySQL by writing the value into a column of the new type, which cuts what an ALTER only shows cut.
pub fn kept_types_keep_values(s: &mut dyn Source, engine: SqlEngine) {
    let types = rivet::engines::of(engine.source_type()).types();
    let declared = declared_types(engine);
    let tables: Vec<_> = declared
        .iter()
        .map(|(native, _)| engine.create("kept", &format!("c {native}")))
        .collect();
    let mut definition = |table: &str| {
        let marks = s.catalog().column_marks(TableName::written(table)).unwrap();
        marks.into_iter().next().expect("one column").definition
    };
    let defined: Vec<String> = tables.iter().map(|(t, _)| definition(t)).collect();
    drop(tables);
    let keeps = |a: usize, b: usize| a != b && types.keeps_values(&defined[a], &defined[b]);
    let mut run = session(engine);
    let (mut compared, mut lies) = (0, Vec::new());
    for (a, (from, _)) in declared.iter().enumerate() {
        let to: Vec<usize> = (0..declared.len()).filter(|&b| keeps(a, b)).collect();
        let near = (0..declared.len()).filter(|&b| a == b || keeps(a, b) || keeps(b, a));
        let samples: BTreeSet<&String> = near.flat_map(|b| &declared[b].1).collect();
        let (twin, differs) = twin_of(engine, from);
        let copies = matches!(engine, SqlEngine::Mysql);
        for to in to.chunks(if from.starts_with("LONG") { 1 } else { 40 }) {
            let column = |(i, b): (usize, &usize)| {
                let ty = if copies { &declared[*b].0 } else { from };
                format!(", w{i} {ty}")
            };
            let columns: String = to.iter().enumerate().map(column).collect();
            let (table, _guard) = engine.create("kept", &format!("n INT, c {twin}{columns}"));
            let held = if copies { 1 } else { 1 + to.len() };
            for (n, v) in samples.iter().enumerate() {
                let values = vec![v.as_str(); held].join(", ");
                let names: String = (0..held - 1).map(|i| format!(", w{i}")).collect();
                run(&insert_into(
                    &table,
                    &format!("n, c{names}"),
                    &format!("{n}, {values}"),
                ));
            }
            for (i, &b) in to.iter().enumerate() {
                let native = &declared[b].0;
                let copy = |n| format!("UPDATE {table} SET w{i} = c WHERE n = {n}");
                let taken = match copies {
                    true => {
                        (0..samples.len())
                            .map(|n| run(&copy(n)))
                            .filter(|&t| t)
                            .count()
                            > 0
                    }
                    false => run(&format!("ALTER TABLE {table} MODIFY w{i} {native}")),
                };
                if !taken {
                    continue;
                }
                let differs = differs.replace("{w}", &format!("w{i}"));
                compared += 1;
                if finds_a_row(engine, &format!("SELECT 1 FROM {table} WHERE {differs}")) {
                    lies.push(format!("{from} to {native}"));
                }
            }
        }
    }
    assert!(compared > 100, "{engine:?}: {compared} changes compared");
    assert!(lies.is_empty(), "{engine:?}: {lies:#?}");
}
