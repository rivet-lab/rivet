//! Every native type of the type ledger as a cursor and as a key, over its own edge values: the order the server sorts them in, the value a run keeps of each and the read past it are one relation, or the column is refused before the first run.

use crate::common::need::{Mongo, needs};
use crate::common::*;
use rivet::config::SourceType;
use std::path::Path;

/// The way that reads the nullable column before the key.
const COALESCED: &str = "coalesced";

/// The edge values a type is walked over, the lowest and the highest among them.
const VALUES: usize = 8;

/// The configs the types of an engine are spread over, each run beside the others.
const LANES: usize = 4;

/// A way to read a table by its key: `(name, mode, lines, whether the key needs a unique index)`.
type Way = (&'static str, &'static str, &'static [&'static str], bool);

/// The ways a run continues past the value it stored.
const CONTINUED: [Way; 3] = [
    ("cursor", "incremental", &["cursor_column: k"], false),
    (
        COALESCED,
        "incremental",
        &[
            "cursor_column: n",
            "cursor_fallback_column: k",
            "incremental_cursor_mode: coalesce",
        ],
        false,
    ),
    (
        "pages_on",
        "chunked",
        &[
            "chunk_by_key: k",
            "chunk_size: 2",
            "chunk_checkpoint: true",
            "keyset_incremental: true",
        ],
        true,
    ),
];

/// The ways one run pages over the whole table.
const PAGED: [Way; 2] = [
    (
        "pages",
        "chunked",
        &["chunk_by_key: k", "chunk_size: 1"],
        true,
    ),
    (
        "ranges",
        "chunked",
        &["chunk_by_key: k", "chunk_size: 1", "parallel: 3"],
        true,
    ),
];

/// One type of the ledger with a table of its own; `values` in the server's order of what is read, and a value's id is its place.
struct Walked {
    native: String,
    table: String,
    values: Vec<String>,
    unique: bool,
    /// Whether the table is read by [`COALESCED`], and not by the key alone.
    coalesced: bool,
    _guard: Box<dyn std::any::Any>,
}

/// The ledger's entry of `source`.
fn ledger(source: SourceType) -> serde_yaml_ng::Value {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("docs/type-capability-matrix.yaml");
    let text = std::fs::read_to_string(path).expect("the type ledger");
    let doc: serde_yaml_ng::Value = serde_yaml_ng::from_str(&text).expect("the ledger parses");
    let name = serde_yaml_ng::to_value(source).expect("a source type");
    doc["engines"][name].clone()
}

/// The literals of a ledger row that a batch run delivers, each once.
fn literals(row: &serde_yaml_ng::Value) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for value in ["sample", "edges"]
        .iter()
        .filter_map(|k| row[*k].as_sequence())
        .flatten()
    {
        let refused = value["x"]
            .as_str()
            .is_some_and(|x| x.starts_with("refuse:"));
        let literal = value.as_str().or_else(|| value["v"].as_str());
        if let Some(literal) = literal.filter(|l| !refused && *l != "NULL")
            && !out.iter().any(|o| o == literal)
        {
            out.push(literal.to_string());
        }
    }
    out
}

/// At most [`VALUES`] of `all`, evenly apart, both ends kept.
fn spread<T: Clone>(all: Vec<T>) -> Vec<T> {
    if all.len() <= VALUES {
        return all;
    }
    let last = all.len() - 1;
    (0..VALUES)
        .map(|i| all[i * last / (VALUES - 1)].clone())
        .collect()
}

/// Adds the value at `at` of `walked` to its table, also as the nullable cursor of every second row.
fn insert(engine: SqlEngine, table: &str, literal: &str, at: usize) -> Result<(), String> {
    let nullable = if at % 2 == 0 { literal } else { "NULL" };
    engine.try_exec(&add_rows_sql(
        &format!("{table} (id, k, n)"),
        &format!("VALUES ({at}, {literal}, {nullable})"),
    ))
}

/// The table of one ledger row, its values sorted by the server as the key or as the `coalesced` pair; `None` for a type the server itself does not sort so.
fn walked(engine: SqlEngine, row: &serde_yaml_ng::Value, coalesced: bool) -> Option<Walked> {
    let native = row["native_type"]
        .as_str()
        .expect("native_type")
        .to_string();
    let (table, guard) = engine.create("slw", &format!("id {}", engine.delivered_int64()));
    let bare = native.replace(" NOT NULL", "");
    let add = |rest: &str| engine.try_exec(&format!("ALTER TABLE {table} ADD {rest}"));
    let unique = add(&format!("k {bare} NOT NULL UNIQUE")).is_ok();
    if !unique {
        add(&format!("k {bare} NOT NULL")).unwrap_or_else(|e| panic!("{native}: {e}"));
    }
    let sortable = format!("SELECT id FROM {table} ORDER BY k");
    engine.try_exec(&sortable).ok()?;
    add(&format!("n {bare} NULL")).unwrap_or_else(|e| panic!("{native}: {e}"));
    let read = if coalesced { "COALESCE(n, k)" } else { "k" };
    let sorted = format!("{table} ORDER BY {read}");
    engine.try_exec(&format!("SELECT id FROM {sorted}")).ok()?;
    let all = literals(row);
    for (at, literal) in all.iter().enumerate() {
        let same = format!("{table} WHERE k = {literal}");
        let asked = || engine.try_exec(&format!("SELECT id FROM {same}"));
        let known = !unique && asked().is_ok() && !engine.ids(&same).is_empty();
        if !known {
            let taken = insert(engine, &table, literal, at);
            if taken.is_ok() && engine.differs_from_its_text(&table, at) {
                engine.exec(&format!("DELETE FROM {table} WHERE id = {at}"));
            }
        }
    }
    let order = engine.ids(&sorted);
    engine.exec(&format!("DELETE FROM {table}"));
    let values = spread(
        order
            .iter()
            .map(|id| all[usize::try_from(*id).expect("a place")].clone())
            .collect(),
    );
    Some(Walked {
        native,
        table,
        values,
        unique,
        coalesced,
        _guard: guard,
    })
}

/// A config with one export of every way in `ways` for every type in `lane`.
fn config_of(engine: SqlEngine, lane: &[Walked], ways: &[Way]) -> (Rig, Vec<(usize, String)>) {
    let schema = if matches!(engine, SqlEngine::Pg) {
        "public."
    } else {
        ""
    };
    let named = |w: &Walked| format!("{schema}{}", w.table);
    let mut rig = engine
        .rig(&named(&lane[0]))
        .no_oracle("the walk counts every id of every export itself")
        .answers_apart();
    let mut exports = Vec::new();
    for (at, walked) in lane.iter().enumerate() {
        for (way, mode, lines, unique) in ways {
            if (*unique && !walked.unique) || (*way == COALESCED) != walked.coalesced {
                continue;
            }
            let name = format!("t{at}_{way}");
            rig = rig.also_batch_export(&name, &named(walked), mode);
            for line in *lines {
                rig = rig.also_export_line(&engine.line(line));
            }
            exports.push((at, name));
        }
    }
    (rig, exports)
}

/// The ids export `name` has delivered so far, in order, repeats kept.
fn delivered(rig: &Rig, name: &str) -> Vec<i64> {
    let dir = rig.out_dir_for(name);
    if !dir.is_dir() {
        return Vec::new();
    }
    read_ids(&dir)
}

/// Runs `rig` once; the error each failed export ended with.
fn failures(rig: &Rig) -> std::collections::BTreeMap<String, String> {
    let out = rig.run_args(&["--json"]);
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout)
        .unwrap_or_else(|e| panic!("run --json: {e}: {}", String::from_utf8_lossy(&out.stderr)));
    let text = |v: &serde_json::Value| v.as_str().unwrap_or_default().to_string();
    doc["per_export"]
        .as_array()
        .expect("per_export")
        .iter()
        .filter(|e| e["status"] == "failed")
        .map(|e| (text(&e["export_name"]), text(&e["error_message"])))
        .collect()
}

/// Walks one lane: every value arrives as the newest row, an unchanged source follows, and the paged ways read the table at once; the disagreements found.
fn walk(engine: SqlEngine, lane: &[Walked]) -> Vec<String> {
    let mut red = Vec::new();
    let longest = lane.iter().map(|w| w.values.len()).max().unwrap_or(0);
    let (rig, mut open) = config_of(engine, lane, &CONTINUED);
    for step in 0..=longest {
        for w in lane.iter().filter(|w| step < w.values.len()) {
            insert(engine, &w.table, &w.values[step], step).expect("a value taken before");
        }
        grade(&rig, lane, &mut open, step, &mut red);
    }
    let mut held = open;
    let (rig, mut open) = config_of(engine, lane, &PAGED);
    if !open.is_empty() {
        let all = usize::MAX;
        grade(&rig, lane, &mut open, all, &mut red);
    }
    held.append(&mut open);
    for (at, name) in &held {
        println!(
            "LEDGER-WALK {engine:?} delivered {} {name}",
            lane[*at].native
        );
    }
    red
}

/// One run of `rig` after the value at `step`: an export in `open` has every id so far once, or is refused with a code before it read anything and leaves `open`.
fn grade(
    rig: &Rig,
    lane: &[Walked],
    open: &mut Vec<(usize, String)>,
    step: usize,
    red: &mut Vec<String>,
) {
    let failed = failures(rig);
    open.retain(|(at, name)| {
        let w = &lane[*at];
        let way = name.split_once('_').expect("a way").1;
        let want: Vec<i64> = (0i64..)
            .take(w.values.len().min(step.saturating_add(1)))
            .collect();
        let got = delivered(rig, name);
        let first = step == 0 || step == usize::MAX;
        let told = failed.get(name);
        if first && got.is_empty() && told.is_some_and(|m| m.contains("[RIVET_")) {
            println!(
                "LEDGER-WALK refused {} {way}: {}",
                w.native,
                told.expect("told")
            );
            return false;
        }
        if got == want && told.is_none() {
            return true;
        }
        let value = w.values.get(step).map_or("-", String::as_str);
        red.push(format!(
            "{} {way} at {value}: ids {got:?}, want {want:?}: {}",
            w.native,
            told.map_or("exit 0", String::as_str)
        ));
        false
    });
}

/// Every type of the ledger of `engine`, in lanes side by side; the disagreements found.
pub(crate) fn walk_the_ledger(engine: SqlEngine) -> Vec<String> {
    let ledger = ledger(engine.source_type());
    for ddl in ledger["setup"].as_sequence().into_iter().flatten() {
        engine.exec(ddl.as_str().expect("setup"));
    }
    let rows = ledger["rows"].as_sequence().expect("rows");
    let lane = |n: usize| {
        let mine: Vec<Walked> = rows
            .iter()
            .skip(n)
            .step_by(LANES)
            .flat_map(|row| [false, true].map(|coalesced| walked(engine, row, coalesced)))
            .flatten()
            .filter(|w| !w.values.is_empty())
            .collect();
        walk(engine, &mine)
    };
    std::thread::scope(|s| {
        let lanes: Vec<_> = (0..LANES).map(|n| s.spawn(move || lane(n))).collect();
        lanes
            .into_iter()
            .flat_map(|l| l.join().expect("a lane"))
            .collect()
    })
}

/// The ways MongoDB reads a collection by its `_id`, as `(the source's options, the export's line, whether a run goes on from the one before)`.
const BY_ID: [(&str, &str, bool); 3] = [
    ("page_size: 1, resume: true", "", true),
    ("page_size: 1", "", false),
    ("page_size: 1", "parallel: 3", false),
];

/// The values of one MongoDB ledger row the server takes as an `_id`, in its order.
fn document_ids(m: &MongoTest, row: &serde_yaml_ng::Value) -> Vec<mongodb::bson::Bson> {
    let parsed: Vec<mongodb::bson::Bson> = literals(row)
        .iter()
        .filter(|l| !l.starts_with("REPEAT("))
        .map(|l| {
            let json: serde_json::Value = serde_json::from_str(l).expect("extended JSON");
            json.try_into().expect("a BSON value")
        })
        .collect();
    m.drop_collection("sorted");
    for (at, id) in parsed.iter().enumerate() {
        m.put("sorted", id.clone(), at);
    }
    let order = m.sorted_by_id("sorted", "n");
    let at = |n: &String| parsed[n.parse::<usize>().expect("a place")].clone();
    order.iter().map(at).collect()
}

/// The places of the documents `rig` has delivered so far, in order, repeats kept.
fn places(rig: &Rig) -> Vec<usize> {
    let mut places: Vec<usize> = read_all_parts(&rig.out_dir())
        .iter()
        .flat_map(|b| {
            let text = b.column_by_name("document").expect("a document").clone();
            let text =
                arrow::compute::cast(&text, &arrow::datatypes::DataType::Utf8).expect("text");
            let text = text.as_any().downcast_ref::<arrow::array::StringArray>();
            let read = |t: Option<&str>| -> usize {
                let doc: serde_json::Value =
                    serde_json::from_str(t.expect("a text")).expect("json");
                doc["n"].as_str().expect("n").parse().expect("a place")
            };
            text.expect("text").iter().map(read).collect::<Vec<_>>()
        })
        .collect();
    places.sort_unstable();
    places
}

/// Walks `ids` as the `_id` of one collection in the way `(options, line, goes_on)`; the disagreement found.
fn walk_ids(
    m: &MongoTest,
    native: &str,
    ids: &[mongodb::bson::Bson],
    (options, line, goes_on): (&str, &str, bool),
) -> Option<String> {
    m.drop_collection("walked");
    let mut rig = Rig::mongo_batch("walked")
        .source_url(&mongo_url(SourceType::Mongo, m.name()))
        .mongo(options)
        .no_oracle("the walk counts every document itself")
        .answers_apart();
    if !line.is_empty() {
        rig = rig.export_line(line);
    }
    for (at, id) in ids.iter().enumerate() {
        m.put("walked", id.clone(), at);
        if !goes_on && at + 1 < ids.len() {
            continue;
        }
        let out = rig.run();
        let said = String::from_utf8_lossy(&out.stderr).into_owned();
        let got = places(&rig);
        let mixed = said.contains("[RIVET_SOURCE_KEYSET_KEY_UNORDERED]");
        let before = if goes_on { at } else { 0 };
        if mixed && !out.status.success() && got == (0..before).collect::<Vec<_>>() {
            println!("LEDGER-WALK refused {native} {options} {line}: {said}");
            return None;
        }
        if got != (0..=at).collect::<Vec<_>>() || !out.status.success() {
            return Some(format!(
                "{native} {options} {line} at {id}: {got:?}: {said}"
            ));
        }
    }
    println!("LEDGER-WALK Mongo delivered {native} {options} {line}");
    None
}

/// Every type of the MongoDB ledger as the `_id` of a collection, and all of them in one: read once by every paged read, or refused by code before a document is read by the run that meets a second type.
#[test]
#[ignore = "live: requires docker compose stand"]
fn every_ledger_type_of_a_document_id_is_read_once_or_refused() {
    let _mongo = needs::<Mongo>();
    let ledger = ledger(SourceType::Mongo);
    let mut rows = ledger["rows"].as_sequence().expect("rows").clone();
    let every: Vec<serde_yaml_ng::Value> = rows
        .iter()
        .filter_map(|row| row["sample"].as_sequence())
        .flatten()
        .cloned()
        .collect();
    let mut all = serde_yaml_ng::Mapping::new();
    all.insert("native_type".into(), "every type at once".into());
    all.insert("sample".into(), every.into());
    rows.push(all.into());
    let lane = |n: usize| -> Vec<String> {
        let db = unique_name("slw");
        let m = MongoTest::connect_url(&mongo_url(SourceType::Mongo, &db), &db);
        let mut red = Vec::new();
        for row in rows.iter().skip(n).step_by(LANES) {
            let native = row["native_type"].as_str().expect("native_type");
            let all = document_ids(&m, row);
            let numbers = all.iter().filter(|id| !id.to_string().contains("NaN"));
            let numbers: Vec<_> = numbers.cloned().collect();
            let apart = numbers.len() < all.len();
            for ids in [Some(all), apart.then_some(numbers)].into_iter().flatten() {
                let ids = spread(ids);
                let ways = BY_ID.iter().filter(|_| !ids.is_empty());
                red.extend(ways.filter_map(|way| walk_ids(&m, native, &ids, *way)));
            }
        }
        m.drop_database();
        red
    };
    let red: Vec<String> = std::thread::scope(|s| {
        let lanes: Vec<_> = (0..LANES).map(|n| s.spawn(move || lane(n))).collect();
        lanes
            .into_iter()
            .flat_map(|l| l.join().expect("a lane"))
            .collect()
    });
    assert_eq!(red.join("\n"), "");
}
