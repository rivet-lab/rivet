//! Drift guard for `docs/type-capability-matrix.yaml` (ADR-0038 CP9): its dimensions are
//! derived from the product enums, never typed in.

use std::collections::BTreeSet;

use std::collections::BTreeMap;

use rivet_core::facade::types::target::ExportTarget;
use rivet_core::facade::types::{TargetOutcome, TextForm};
use serde_yaml_ng::Value;

use super::chunking_matrix_guard::{export_target_labels, source_engine_variants};

const LEDGER: &str = "docs/type-capability-matrix.yaml";
const DELIVERY_RS: &str = "crates/rivet-core/src/types/delivery.rs";
/// The SQL Server types the DuckDB scanner cannot read: the oracle's source read closes the connection unless the row renders them server-side.
const SCANNER_BLIND_MSSQL: [&str; 4] = ["SQL_VARIANT", "HIERARCHYID", "GEOMETRY", "GEOGRAPHY"];
/// The `render.canon` values the parity driver implements, read from the driver's own canon module.
#[allow(dead_code)]
#[path = "../common/canon.rs"]
mod canon;
use canon::CANONS;
#[allow(dead_code)]
#[path = "../common/type_legs.rs"]
mod type_legs;
use type_legs::{LOAD_UNMAPPED, LegDefect, derived_leg, leg_defects, leg_delivery};

/// The ledger parsed from the repo root.
fn ledger() -> Value {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(LEDGER);
    let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {LEDGER}: {e}"));
    serde_yaml_ng::from_str(&text).unwrap_or_else(|e| panic!("parse {LEDGER}: {e}"))
}

/// The string keys of a YAML mapping at `v[key]`.
fn keys(v: &Value, key: &str) -> BTreeSet<String> {
    v.get(key)
        .and_then(Value::as_mapping)
        .unwrap_or_else(|| panic!("`{key}:` is missing or not a mapping"))
        .keys()
        .map(|k| k.as_str().expect("string key").to_string())
        .collect()
}

#[test]
fn every_text_form_has_exactly_one_ledger_entry_with_a_recovery_per_target() {
    let derived: BTreeSet<String> = TextForm::ALL
        .iter()
        .map(|f| f.label().to_string())
        .collect();
    let doc = ledger();
    let declared = keys(&doc, "forms");
    let missing: Vec<_> = derived.difference(&declared).collect();
    let unknown: Vec<_> = declared.difference(&derived).collect();
    assert!(
        missing.is_empty() && unknown.is_empty(),
        "{LEDGER} forms: out of sync with TextForm — missing {missing:?}, no such form {unknown:?}"
    );

    let targets = export_target_labels();
    let source =
        std::fs::read_to_string(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(DELIVERY_RS))
            .expect("read delivery.rs");
    for form in &declared {
        let entry = &doc["forms"][form.as_str()];
        let renderer = entry["renderer"]
            .as_str()
            .unwrap_or_else(|| panic!("forms.{form}.renderer missing"));
        assert!(
            renderer == "engine-produced" || source.contains(&format!("pub fn {renderer}(")),
            "forms.{form}.renderer names `{renderer}`, which is not a pub fn in {DELIVERY_RS}"
        );
        assert_eq!(
            keys(entry, "recover"),
            targets,
            "forms.{form}.recover must name exactly the ExportTarget variants"
        );
    }
}

#[test]
fn every_source_engine_has_one_rows_list() {
    let engines: BTreeSet<String> = source_engine_variants().into_iter().collect();
    let doc = ledger();
    assert_eq!(
        keys(&doc, "engines"),
        engines,
        "{LEDGER} engines: must list exactly the SourceType variants"
    );
    for engine in &engines {
        let mut sections = keys(&doc["engines"], engine);
        sections.remove("setup");
        sections.remove("renders");
        sections.remove("seed");
        assert_eq!(
            sections,
            BTreeSet::from(["rows".to_string()]),
            "engines.{engine} must have exactly `rows:` (plus an optional setup:, renders: and seed:)"
        );
    }
}

/// The rows of one engine, keyed by native type.
fn rows<'a>(doc: &'a Value, engine: &str) -> Vec<(String, &'a Value)> {
    doc["engines"][engine]["rows"]
        .as_sequence()
        .unwrap_or_else(|| panic!("engines.{engine}.rows must be a list of rows"))
        .iter()
        .map(|r| {
            let native = r["native_type"]
                .as_str()
                .unwrap_or_else(|| panic!("engines.{engine}.rows: a row has no native_type"));
            (native.to_string(), r)
        })
        .collect()
}

/// Every error in the engine rows of `doc`: samples, markers and their today keys, delivery spellings, renders.
fn row_violations(doc: &Value) -> Vec<String> {
    use arrow_schema::extension::{ExtensionType, Json, Uuid};
    let forms = keys(doc, "forms");
    let extensions = [<Uuid as ExtensionType>::NAME, <Json as ExtensionType>::NAME];
    let valid_delivery = |d: &str| {
        forms.contains(d)
            || extensions.contains(&d)
            || d.strip_prefix("List(")
                .and_then(|e| e.strip_suffix(')'))
                .is_some_and(|e| extensions.contains(&e))
            || d.parse::<arrow_schema::DataType>()
                .is_ok_and(|t| t.to_string() == d)
    };
    let mut bad = Vec::new();
    for engine in keys(doc, "engines") {
        let renders = &doc["engines"][engine.as_str()]["renders"];
        for (d, render) in renders.as_mapping().into_iter().flatten() {
            let d = d.as_str().unwrap_or("");
            let at = format!("engines.{engine}.renders[{d}]");
            if !valid_delivery(d) {
                bad.push(format!(
                    "{at}: `{d}` is no Arrow type, canonical extension or TextForm label"
                ));
            }
            bad.extend(render_violations(&engine, &at, render));
        }
        let (mut seen, mut arrow_rows) = (BTreeSet::new(), Vec::new());
        for (native, r) in rows(doc, &engine) {
            let at = format!("engines.{engine}.rows[{native}]");
            if !seen.insert(native.clone()) {
                bad.push(format!("{at}: listed twice"));
            }
            let matrix_only =
                r["delivery"].is_null() && r["edges"].as_sequence().is_some_and(|e| !e.is_empty());
            if !matrix_only && r["sample"].as_sequence().is_none_or(|s| s.is_empty()) {
                bad.push(format!("{at}: no sample"));
            }
            let d = r["delivery"].as_str().unwrap_or("");
            if !matrix_only && !valid_delivery(d) {
                bad.push(format!(
                    "{at}: delivery `{d}` is no Arrow type, canonical extension or TextForm \
                     label (a refused type declares its ADR target with known_defect and \
                     refuses; a row with `edges` and no delivery is matrix-only)"
                ));
            }
            if engine == "mssql"
                && SCANNER_BLIND_MSSQL.contains(&native.as_str())
                && !matrix_only
                && r["render"]["server"].as_str().is_none()
            {
                bad.push(format!(
                    "{at}: the DuckDB scanner cannot read this type; the row needs `render.server`"
                ));
            }
            let items_ok =
                r["items"].is_null() || (r["items"].as_str() == Some("json") && d == "List(Utf8)");
            if !items_ok {
                bad.push(format!(
                    "{at}: `items:` is `json` on a `List(Utf8)` delivery only (its elements are JSON documents)"
                ));
            }
            bad.extend(edge_violations(&at, r));
            bad.extend(cdc_violations(&at, r));
            bad.extend(csv_violations(&at, r));
            for key in r.as_mapping().into_iter().flat_map(|m| m.keys()) {
                let key = key.as_str().unwrap_or("");
                if !ROW_KEYS.contains(&key) {
                    bad.push(format!("{at}: `{key}:` is not a row field"));
                }
            }
            let kd = &r["known_defect"];
            if let Some(why) = kd.as_str()
                && !(why.contains("ADR-") && why.contains("step"))
            {
                bad.push(format!(
                    "{at}: known_defect must name the ADR and the step that fixes it"
                ));
            }
            if !kd.is_null() {
                match r["today_delivery"].as_str() {
                    None => bad.push(format!(
                        "{at}: known_defect needs `today_delivery:`, the type rivet ships today"
                    )),
                    Some(t) if !valid_delivery(t) => bad.push(format!(
                        "{at}: today_delivery `{t}` is no Arrow type, canonical extension or TextForm label"
                    )),
                    _ => {}
                }
            }
            for (key, val) in [
                ("today_render", &r["today_render"]),
                ("today_delivery", &r["today_delivery"]),
                ("defect_samples", &r["defect_samples"]),
            ] {
                if !val.is_null() && kd.is_null() {
                    bad.push(format!("{at}: `{key}:` belongs beside `known_defect:`"));
                }
            }
            let samples: Vec<&str> = r["sample"]
                .as_sequence()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .collect();
            for d in r["defect_samples"].as_sequence().into_iter().flatten() {
                let d = d.as_str().unwrap_or("");
                if d != "NULL" && !samples.contains(&d) {
                    bad.push(format!(
                        "{at}: defect_samples names `{d}`, neither a sample nor NULL"
                    ));
                }
            }
            if r["refuses"].is_string() && !r["delivery"].is_null() && kd.is_null() {
                bad.push(format!(
                    "{at}: `refuses` on a row with a `delivery` is a known_defect row's batch \
                     behaviour; refusal is not an ADR target"
                ));
            }
            for key in ["render", "today_render"] {
                bad.extend(render_violations(&engine, &at, &r[key]));
            }
            let (duck, rendered) = if r["today_render"].is_null() {
                (
                    r["render"]["duck"].as_str().or(renders[d]["duck"].as_str()),
                    d,
                )
            } else {
                (
                    r["today_render"]["duck"].as_str(),
                    r["today_delivery"].as_str().unwrap_or(d),
                )
            };
            if duck == Some("arrow") && !rendered.starts_with("Decimal256(") {
                arrow_rows.push(native);
            }
        }
        if !arrow_rows.is_empty() {
            bad.push(format!(
                "engines.{engine}: `duck: arrow` (Arrow's display instead of DuckDB) is for a \
                 Decimal256 delivery only, here {arrow_rows:?}"
            ));
        }
    }
    bad
}

/// Every render field in `render` the parity driver does not read for `engine`.
fn render_violations(engine: &str, at: &str, render: &Value) -> Vec<String> {
    let mut bad = Vec::new();
    for (k, v) in render.as_mapping().into_iter().flatten() {
        let (k, v) = (k.as_str().unwrap_or(""), v.as_str().unwrap_or(""));
        let known = match k {
            "source" => engine == "oracle",
            "server" => engine != "oracle",
            "duck" => true,
            "canon" => CANONS.contains(&v),
            _ => false,
        };
        if !known {
            bad.push(format!(
                "{at}: render `{k}: {v}` is not one the parity driver reads"
            ));
        }
    }
    bad
}

/// Rows per engine; a ledger may grow past these, never fall below them.
const ROW_FLOOR: [(&str, usize); 5] = [
    // ratchet-pin: type-ledger-rows (review 2027-02-01) sum min
    ("postgres", 101),
    ("mysql", 80),
    ("mssql", 55),
    ("oracle", 57),
    ("mongo", 20),
]; // ratchet-pin: end

#[test]
fn every_ledger_row_has_a_sample_and_a_real_delivery() {
    let doc = ledger();
    for (engine, floor) in ROW_FLOOR {
        let got = rows(&doc, engine).len();
        assert!(
            got >= floor,
            "engines.{engine}.rows lost rows: {got}, the floor is {floor}"
        );
    }
    let bad = row_violations(&doc);
    assert!(bad.is_empty(), "{LEDGER}:\n{}", bad.join("\n"));
}

/// A Mongo row is a BSON type inside the one `document` column: every row delivers that JSON blob and the change stream carries it as batch does.
#[test]
fn every_mongo_row_delivers_the_json_document_blob_alike_on_the_change_stream() {
    let doc = ledger();
    let bad: Vec<String> = rows(&doc, "mongo")
        .into_iter()
        .filter(|(_, r)| {
            r["delivery"].as_str() != Some("arrow.json") || r["cdc"].as_str() != Some("exact")
        })
        .map(|(native, _)| native)
        .collect();
    assert_eq!(
        bad,
        Vec::<String>::new(),
        "engines.mongo rows without `delivery: arrow.json` and `cdc: exact`"
    );
}

/// The rows and dated leg defects the parity driver expects to miss their ADR target, as `engine:native` (` (target)` for a leg defect); a fix deletes its line, a new defect is fixed, not added.
const KNOWN_DEFECTS: &[&str] = &[
    // ratchet-pin: type-known-defects (review 2027-02-01) strings
]; // ratchet-pin: end

/// The fields a ledger row may carry.
const ROW_KEYS: [&str; 16] = [
    "native_type",
    "sample",
    "delivery",
    "items",
    "render",
    "known_defect",
    "today_render",
    "today_delivery",
    "defect_samples",
    "edges",
    "refuses",
    "cdc",
    "cdc_reason",
    "cdc_delete",
    "csv",
    "csv_reason",
];

/// The fields of an edge written as a mapping: its literal and a verdict per stage or target.
const EDGE_KEYS: [&str; 6] = ["v", "x", "cdc", "bigquery", "snowflake", "clickhouse"];

/// Every error in a row's `edges:` and `refuses:`: the shape only, the verdict grammar is `dev/release_oracle/type_edges.py`'s.
fn edge_violations(at: &str, r: &Value) -> Vec<String> {
    let mut bad = Vec::new();
    let text = |v: &Value| v.as_str().is_some_and(|s| !s.trim().is_empty());
    if !r["refuses"].is_null() && !text(&r["refuses"]) {
        bad.push(format!("{at}: `refuses:` is a verdict string"));
    }
    let edges = &r["edges"];
    if edges.is_null() {
        return bad;
    }
    let Some(list) = edges.as_sequence() else {
        return vec![format!("{at}: `edges:` is a list")];
    };
    let mut seen = BTreeSet::new();
    for (i, e) in list.iter().enumerate() {
        let lit = match e {
            Value::String(s) => Some(s.as_str()),
            Value::Mapping(m) => {
                for (k, v) in m {
                    let k = k.as_str().unwrap_or("");
                    if !EDGE_KEYS.contains(&k) {
                        bad.push(format!("{at}: edges[{i}] `{k}:` is not an edge field"));
                    } else if !text(v) {
                        bad.push(format!("{at}: edges[{i}] `{k}:` is a non-empty string"));
                    }
                }
                e["v"].as_str()
            }
            Value::Null
            | Value::Bool(_)
            | Value::Number(_)
            | Value::Sequence(_)
            | Value::Tagged(_) => None,
        };
        match lit {
            Some(l) if !l.trim().is_empty() => {
                if !seen.insert(l) {
                    bad.push(format!("{at}: edges[{i}] `{l}` is listed twice"));
                }
            }
            _ => bad.push(format!(
                "{at}: edges[{i}] is a literal or a mapping with `v:`"
            )),
        }
    }
    bad
}

/// Every error in a row's `cdc:` verdict: a delivering row has one, `exact` or a registered `refuse:CODE` with a dated `cdc_reason`; the grammar of the rest is `dev/release_oracle/type_edges.py`'s.
fn cdc_violations(at: &str, r: &Value) -> Vec<String> {
    let mut bad = Vec::new();
    let reason = r["cdc_reason"].as_str();
    if r["delivery"].is_null() {
        if !r["cdc"].is_null() || reason.is_some() || !r["cdc_delete"].is_null() {
            bad.push(format!(
                "{at}: `cdc:`, `cdc_reason:` and `cdc_delete:` belong to a row with `delivery`; a matrix-only row has no CDC parity"
            ));
        }
        return bad;
    }
    let Some(verdict) = r["cdc"].as_str() else {
        return vec![format!(
            "{at}: a row with `delivery` needs `cdc:`, `exact` (as batch) or `refuse:CODE` with a dated `cdc_reason:`"
        )];
    };
    if let Some(delete) = r["cdc_delete"]
        .as_str()
        .or_else(|| (!r["cdc_delete"].is_null()).then_some(""))
    {
        let code = delete.strip_prefix("refuse:").unwrap_or("");
        if verdict != "exact"
            || !rivet_core::facade::error::codes::ALL
                .iter()
                .any(|c| c.id == code)
            || !reason.is_some_and(dated_reason)
        {
            bad.push(format!(
                "{at}: `cdc_delete:` is `refuse:CODE` (a registered code) beside `cdc: exact`, with a dated `cdc_reason: \"YYYY-MM-DD: why\"`"
            ));
        }
    }
    match verdict.strip_prefix("refuse:") {
        None if verdict == "exact" => {
            if reason.is_some() && r["cdc_delete"].is_null() {
                bad.push(format!(
                    "{at}: `cdc_reason:` belongs beside `cdc: refuse:CODE` or `cdc_delete:`"
                ));
            }
        }
        None => bad.push(format!(
            "{at}: `cdc: {verdict}` is `exact` or `refuse:CODE` (a form belongs to an edge, a known defect to known_defect)"
        )),
        Some(coded) => {
            let code = coded.strip_suffix("@extract").unwrap_or(coded);
            if !rivet_core::facade::error::codes::ALL.iter().any(|c| c.id == code) {
                bad.push(format!(
                    "{at}: `cdc: {verdict}` names `{code}`, no registered code (rivet_core::facade::error::codes::ALL)"
                ));
            }
            let dated = reason.is_some_and(|w| {
                let d = w.as_bytes();
                d.len() > 11
                    && d[..10].iter().enumerate().all(|(i, b)| {
                        if i == 4 || i == 7 {
                            *b == b'-'
                        } else {
                            b.is_ascii_digit()
                        }
                    })
                    && d[10] == b':'
            });
            if !dated {
                bad.push(format!(
                    "{at}: `cdc: {verdict}` needs `cdc_reason: \"YYYY-MM-DD: why\"`"
                ));
            }
        }
    }
    bad
}

/// Whether a delivery label is an Arrow type CSV writes as rendered text: a flat list, a wide decimal or a nanosecond timestamp.
fn csv_text_delivery(delivery: &str) -> bool {
    delivery.starts_with("List(")
        || delivery.starts_with("Decimal256(")
        || delivery.starts_with("Timestamp(ns")
}

/// Whether `w` opens with a `YYYY-MM-DD:` date and says something after it.
fn dated_reason(w: &str) -> bool {
    let d = w.as_bytes();
    d.len() > 11
        && d[..10].iter().enumerate().all(|(i, b)| {
            if i == 4 || i == 7 {
                *b == b'-'
            } else {
                b.is_ascii_digit()
            }
        })
        && d[10] == b':'
}

/// Every error in a row's `csv:` decision: a row whose delivery CSV writes as text carries `csv: text` and a dated `csv_reason`, and no other row does.
fn csv_violations(at: &str, r: &Value) -> Vec<String> {
    let mut bad = Vec::new();
    let text_row = r["delivery"].as_str().is_some_and(csv_text_delivery);
    match (r["csv"].as_str(), text_row) {
        (Some("text"), true) => {
            if !r["csv_reason"].as_str().is_some_and(dated_reason) {
                bad.push(format!("{at}: `csv: text` needs `csv_reason: \"YYYY-MM-DD: why\"`"));
            }
        }
        (None, true) => bad.push(format!(
            "{at}: a list, wide decimal or nanosecond timestamp row needs `csv: text` and a dated `csv_reason:`, the decision CSV makes for it"
        )),
        (Some(other), _) if other != "text" => bad.push(format!("{at}: `csv: {other}` is `text`")),
        (Some(_), false) => bad.push(format!("{at}: `csv:` belongs to a list, wide decimal or nanosecond timestamp row")),
        (None, false) if !r["csv_reason"].is_null() => bad.push(format!("{at}: `csv_reason:` belongs beside `csv: text`")),
        _ => {}
    }
    bad
}

/// The derived leg of every delivering row, keyed by (engine, native type, target label).
fn derived_legs(doc: &Value) -> BTreeMap<(String, String, String), (TargetOutcome, String)> {
    let mut out = BTreeMap::new();
    for engine in keys(doc, "engines") {
        for (native, r) in rows(doc, &engine) {
            let Some(delivered) = r["delivery"].as_str() else {
                continue;
            };
            let d = leg_delivery(r, delivered);
            for target in ExportTarget::ALL {
                out.insert(
                    (engine.clone(), native.clone(), target.label().to_string()),
                    derived_leg(&native, &d, target),
                );
            }
        }
    }
    out
}

/// The generated file the Python oracles read the derived legs from.
const LEGS_FILE: &str = "docs/type-warehouse-legs.json";

/// The variable that makes `the_committed_warehouse_legs_are_the_derivation` rewrite `LEGS_FILE`.
const LEGS_WRITE_ENV: &str = "RIVET_TYPE_LEGS_WRITE";

/// `LEGS_FILE` as the derivation writes it: one line per (engine, native type), the outcome and type per target, `today` beside a marker.
fn legs_json(doc: &Value) -> String {
    let legs = derived_legs(doc);
    let mut lines = vec![format!(
        "\"generated_by\": \"tests/offline/type_capability_matrix_guard.rs from {LEDGER} through TypeMapping::deliver_to; {LEGS_WRITE_ENV}=1 rewrites it\""
    )];
    for engine in keys(doc, "engines") {
        let mut entries = Vec::new();
        for (native, r) in rows(doc, &engine) {
            if r["delivery"].is_null() {
                continue;
            }
            let mut per_target = serde_json::Map::new();
            for target in ExportTarget::ALL {
                let key = (engine.clone(), native.clone(), target.label().to_string());
                let (outcome, built) = &legs[&key];
                let mut leg = serde_json::Map::new();
                leg.insert("outcome".into(), outcome.label().into());
                leg.insert("type".into(), built.clone().into());
                if let Some(today) = type_legs::row_leg_today(r, target) {
                    leg.insert("today".into(), today.into());
                }
                per_target.insert(target.label().into(), leg.into());
            }
            entries.push(format!(
                "{}: {}",
                serde_json::Value::from(native.clone()),
                serde_json::Value::from(per_target)
            ));
        }
        lines.push(format!("\"{engine}\": {{\n{}\n}}", entries.join(",\n")));
    }
    format!("{{\n{}\n}}\n", lines.join(",\n"))
}

/// The committed legs file is byte-equal to what the product derives from the ledger.
#[test]
fn the_committed_warehouse_legs_are_the_derivation() {
    let want = legs_json(&ledger());
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(LEGS_FILE);
    if std::env::var(LEGS_WRITE_ENV).as_deref() == Ok("1") {
        std::fs::write(&path, &want).unwrap_or_else(|e| panic!("write {LEGS_FILE}: {e}"));
    }
    let got = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {LEGS_FILE}: {e}"));
    assert!(
        got == want,
        "{LEGS_FILE} is not what the product derives from {LEDGER}; review the diff after `{LEGS_WRITE_ENV}=1 cargo nextest run --test offline_suite the_committed_warehouse_legs`"
    );
}

/// A delivery moved in the ledger leaves the committed legs file stale.
#[test]
fn a_stale_committed_warehouse_leg_is_refused() {
    let mut doc = ledger();
    row_mut(&mut doc, "postgres", "INET").insert("delivery".into(), "Utf8".into());
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(LEGS_FILE);
    let got = std::fs::read_to_string(path).unwrap_or_else(|e| panic!("read {LEGS_FILE}: {e}"));
    assert_ne!(
        got,
        legs_json(&doc),
        "a moved delivery left the committed legs equal"
    );
}

/// The reviewed outcome of every (engine, native type) some target does not hold as `exact`: one outcome when every target agrees, else `target=outcome` per target.
const REVIEWED_OUTCOMES: &[&str] = &[
    // ratchet-pin: type-outcomes (review 2027-03-01) strings
    "mongo array: bigquery=declared clickhouse=declared duckdb=exact snowflake=declared",
    "mongo binData (subtype 0): bigquery=declared clickhouse=declared duckdb=exact snowflake=declared",
    "mongo binData (subtypes 2, 3, 4, 5, 9, 128): bigquery=declared clickhouse=declared duckdb=exact snowflake=declared",
    "mongo bool: bigquery=declared clickhouse=declared duckdb=exact snowflake=declared",
    "mongo date: bigquery=declared clickhouse=declared duckdb=exact snowflake=declared",
    "mongo decimal: bigquery=declared clickhouse=declared duckdb=exact snowflake=declared",
    "mongo double: bigquery=declared clickhouse=declared duckdb=exact snowflake=declared",
    "mongo int: bigquery=declared clickhouse=declared duckdb=exact snowflake=declared",
    "mongo javascript: bigquery=declared clickhouse=declared duckdb=exact snowflake=declared",
    "mongo javascriptWithScope: bigquery=declared clickhouse=declared duckdb=exact snowflake=declared",
    "mongo long: bigquery=declared clickhouse=declared duckdb=exact snowflake=declared",
    "mongo maxKey: bigquery=declared clickhouse=declared duckdb=exact snowflake=declared",
    "mongo minKey: bigquery=declared clickhouse=declared duckdb=exact snowflake=declared",
    "mongo mixed types in one field: bigquery=declared clickhouse=declared duckdb=exact snowflake=declared",
    "mongo object: bigquery=declared clickhouse=declared duckdb=exact snowflake=declared",
    "mongo objectId: bigquery=declared clickhouse=declared duckdb=exact snowflake=declared",
    "mongo regex: bigquery=declared clickhouse=declared duckdb=exact snowflake=declared",
    "mongo string (a document at the 16 MB limit): bigquery=declared clickhouse=declared duckdb=exact snowflake=declared",
    "mongo string: bigquery=declared clickhouse=declared duckdb=exact snowflake=declared",
    "mongo timestamp: bigquery=declared clickhouse=declared duckdb=exact snowflake=declared",
    "mssql BINARY(16): bigquery=exact clickhouse=exact duckdb=exact snowflake=caveat",
    "mssql BINARY(8): bigquery=exact clickhouse=exact duckdb=exact snowflake=caveat",
    "mssql DATE: bigquery=exact clickhouse=caveat duckdb=exact snowflake=exact",
    "mssql DATETIME2(0): bigquery=declared clickhouse=caveat duckdb=exact snowflake=declared",
    "mssql DATETIME2(3): bigquery=declared clickhouse=caveat duckdb=exact snowflake=declared",
    "mssql DATETIME2(6): bigquery=declared clickhouse=caveat duckdb=exact snowflake=declared",
    "mssql DATETIME2: bigquery=caveat clickhouse=caveat duckdb=exact snowflake=declared",
    "mssql DATETIME: bigquery=declared clickhouse=caveat duckdb=exact snowflake=declared",
    "mssql DATETIMEOFFSET(0): bigquery=exact clickhouse=caveat duckdb=exact snowflake=declared",
    "mssql DATETIMEOFFSET(6): bigquery=exact clickhouse=caveat duckdb=exact snowflake=declared",
    "mssql DATETIMEOFFSET: bigquery=caveat clickhouse=caveat duckdb=exact snowflake=declared",
    "mssql DECIMAL(38,38): bigquery=exact clickhouse=exact duckdb=exact snowflake=refused",
    "mssql GEOGRAPHY: text:hex_bytes",
    "mssql GEOMETRY: text:hex_bytes",
    "mssql HIERARCHYID: text:hex_bytes",
    "mssql IMAGE: bigquery=exact clickhouse=exact duckdb=exact snowflake=caveat",
    "mssql SMALLDATETIME: bigquery=declared clickhouse=caveat duckdb=exact snowflake=declared",
    "mssql SQL_VARIANT: text:server_text",
    "mssql TIME(0): bigquery=exact clickhouse=declared duckdb=exact snowflake=declared",
    "mssql TIME(3): bigquery=exact clickhouse=declared duckdb=exact snowflake=declared",
    "mssql TIME(6): bigquery=exact clickhouse=declared duckdb=exact snowflake=declared",
    "mssql TIME: bigquery=caveat clickhouse=declared duckdb=exact snowflake=declared",
    "mssql UNIQUEIDENTIFIER: bigquery=caveat clickhouse=declared duckdb=exact snowflake=declared",
    "mssql VARBINARY(16): bigquery=exact clickhouse=exact duckdb=exact snowflake=caveat",
    "mssql VARBINARY(4): bigquery=exact clickhouse=exact duckdb=exact snowflake=caveat",
    "mssql VARBINARY(64): bigquery=exact clickhouse=exact duckdb=exact snowflake=caveat",
    "mssql VARBINARY(8): bigquery=exact clickhouse=exact duckdb=exact snowflake=caveat",
    "mssql VARBINARY(MAX): bigquery=exact clickhouse=exact duckdb=exact snowflake=caveat",
    "mysql BIGINT UNSIGNED: bigquery=declared clickhouse=exact duckdb=exact snowflake=declared",
    "mysql BINARY(4): bigquery=exact clickhouse=exact duckdb=exact snowflake=caveat",
    "mysql BIT(64): bigquery=declared clickhouse=exact duckdb=exact snowflake=declared",
    "mysql BLOB: bigquery=exact clickhouse=exact duckdb=exact snowflake=caveat",
    "mysql DATE: bigquery=exact clickhouse=caveat duckdb=exact snowflake=exact",
    "mysql DATETIME(3): bigquery=declared clickhouse=caveat duckdb=exact snowflake=declared",
    "mysql DATETIME(6): bigquery=declared clickhouse=caveat duckdb=exact snowflake=declared",
    "mysql DATETIME: bigquery=declared clickhouse=caveat duckdb=exact snowflake=declared",
    "mysql DECIMAL(39,0): bigquery=refused clickhouse=exact duckdb=declared snowflake=refused",
    "mysql DECIMAL(65,0): bigquery=refused clickhouse=exact duckdb=declared snowflake=refused",
    "mysql DECIMAL(65,30): bigquery=exact clickhouse=exact duckdb=declared snowflake=refused",
    "mysql GEOMETRY: text:hex_wkb",
    "mysql GEOMETRYCOLLECTION: text:hex_wkb",
    "mysql JSON: bigquery=declared clickhouse=declared duckdb=exact snowflake=declared",
    "mysql LINESTRING: text:hex_wkb",
    "mysql LONGBLOB: bigquery=exact clickhouse=exact duckdb=exact snowflake=caveat",
    "mysql MEDIUMBLOB: bigquery=exact clickhouse=exact duckdb=exact snowflake=caveat",
    "mysql MULTILINESTRING: text:hex_wkb",
    "mysql MULTIPOINT: text:hex_wkb",
    "mysql MULTIPOLYGON: text:hex_wkb",
    "mysql POINT: text:hex_wkb",
    "mysql POLYGON: text:hex_wkb",
    "mysql TIME(1): text:time_beyond_day",
    "mysql TIME(3): text:time_beyond_day",
    "mysql TIME(5): text:time_beyond_day",
    "mysql TIME(6): text:time_beyond_day",
    "mysql TIME: text:time_beyond_day",
    "mysql TIMESTAMP NULL: bigquery=exact clickhouse=caveat duckdb=exact snowflake=declared",
    "mysql TIMESTAMP(0) NULL: bigquery=exact clickhouse=caveat duckdb=exact snowflake=declared",
    "mysql TIMESTAMP(3) NULL: bigquery=exact clickhouse=caveat duckdb=exact snowflake=declared",
    "mysql TIMESTAMP(6) NULL: bigquery=exact clickhouse=caveat duckdb=exact snowflake=declared",
    "mysql TINYBLOB: bigquery=exact clickhouse=exact duckdb=exact snowflake=caveat",
    "mysql VARBINARY(255): bigquery=exact clickhouse=exact duckdb=exact snowflake=caveat",
    "mysql VARBINARY(4): bigquery=exact clickhouse=exact duckdb=exact snowflake=caveat",
    "mysql VARBINARY(8): bigquery=exact clickhouse=exact duckdb=exact snowflake=caveat",
    "oracle BLOB: bigquery=exact clickhouse=exact duckdb=exact snowflake=caveat",
    "oracle DATE: bigquery=declared clickhouse=caveat duckdb=exact snowflake=declared",
    "oracle FLOAT(10): text:decimal_plain",
    "oracle FLOAT: text:decimal_plain",
    "oracle INTERVAL DAY(0) TO SECOND(6): text:iso8601_duration",
    "oracle INTERVAL DAY(2) TO SECOND(0): text:iso8601_duration",
    "oracle INTERVAL DAY(9) TO SECOND(9): text:iso8601_duration",
    "oracle INTERVAL YEAR(2) TO MONTH: text:iso8601_duration",
    "oracle INTERVAL YEAR(9) TO MONTH: text:iso8601_duration",
    "oracle JSON: bigquery=declared clickhouse=declared duckdb=exact snowflake=declared",
    "oracle LONG RAW: bigquery=exact clickhouse=exact duckdb=exact snowflake=caveat",
    "oracle NUMBER(38,38): bigquery=exact clickhouse=exact duckdb=exact snowflake=refused",
    "oracle NUMBER: text:decimal_plain",
    "oracle RAW(16): bigquery=exact clickhouse=exact duckdb=exact snowflake=caveat",
    "oracle RAW(2000): bigquery=exact clickhouse=exact duckdb=exact snowflake=caveat",
    "oracle RAW(4): bigquery=exact clickhouse=exact duckdb=exact snowflake=caveat",
    "oracle RAW(8): bigquery=exact clickhouse=exact duckdb=exact snowflake=caveat",
    "oracle TIMESTAMP(0) WITH LOCAL TIME ZONE: bigquery=exact clickhouse=caveat duckdb=exact snowflake=declared",
    "oracle TIMESTAMP(0) WITH TIME ZONE: bigquery=exact clickhouse=caveat duckdb=exact snowflake=declared",
    "oracle TIMESTAMP(0): bigquery=declared clickhouse=caveat duckdb=exact snowflake=declared",
    "oracle TIMESTAMP(3): bigquery=declared clickhouse=caveat duckdb=exact snowflake=declared",
    "oracle TIMESTAMP(6) WITH LOCAL TIME ZONE: bigquery=exact clickhouse=caveat duckdb=exact snowflake=declared",
    "oracle TIMESTAMP(6) WITH TIME ZONE: bigquery=exact clickhouse=caveat duckdb=exact snowflake=declared",
    "oracle TIMESTAMP(6): bigquery=declared clickhouse=caveat duckdb=exact snowflake=declared",
    "oracle TIMESTAMP(9) WITH LOCAL TIME ZONE: text:iso_timestamp_nanos",
    "oracle TIMESTAMP(9) WITH TIME ZONE: text:iso_timestamp_nanos",
    "oracle TIMESTAMP(9): text:iso_timestamp_nanos",
    "postgres \"char\": text:server_text",
    "postgres BIGINT[]: bigquery=caveat clickhouse=caveat duckdb=exact snowflake=declared",
    "postgres BIT VARYING(16): text:server_text",
    "postgres BIT VARYING[]: text:server_text",
    "postgres BIT(1): text:server_text",
    "postgres BIT(5)[]: text:server_text",
    "postgres BIT(64): text:server_text",
    "postgres BIT(8): text:server_text",
    "postgres BOOLEAN[]: bigquery=caveat clickhouse=caveat duckdb=exact snowflake=declared",
    "postgres BOX: text:server_text",
    "postgres BYTEA: bigquery=exact clickhouse=exact duckdb=exact snowflake=caveat",
    "postgres BYTEA[]: bigquery=caveat clickhouse=caveat duckdb=exact snowflake=declared",
    "postgres CHAR(5)[]: bigquery=caveat clickhouse=caveat duckdb=exact snowflake=declared",
    "postgres CID: text:server_text",
    "postgres CIDR: text:server_text",
    "postgres CIRCLE: text:server_text",
    "postgres DATE: bigquery=exact clickhouse=caveat duckdb=exact snowflake=exact",
    "postgres DATERANGE: text:server_text",
    "postgres DATE[]: bigquery=caveat clickhouse=caveat duckdb=exact snowflake=declared",
    "postgres DOUBLE PRECISION[]: bigquery=caveat clickhouse=caveat duckdb=exact snowflake=declared",
    "postgres INET: text:server_text",
    "postgres INET[]: text:server_text",
    "postgres INT4MULTIRANGE: text:server_text",
    "postgres INT4RANGE: text:server_text",
    "postgres INT4RANGE[]: text:server_text",
    "postgres INT8RANGE: text:server_text",
    "postgres INTEGER[]: bigquery=caveat clickhouse=caveat duckdb=exact snowflake=declared",
    "postgres INTERVAL: text:iso8601_duration",
    "postgres INTERVAL[]: bigquery=caveat clickhouse=caveat duckdb=exact snowflake=declared",
    "postgres JSON: bigquery=declared clickhouse=declared duckdb=exact snowflake=declared",
    "postgres JSONB: bigquery=declared clickhouse=declared duckdb=exact snowflake=declared",
    "postgres JSONB[]: bigquery=caveat clickhouse=declared duckdb=exact snowflake=declared",
    "postgres JSON[]: bigquery=caveat clickhouse=declared duckdb=exact snowflake=declared",
    "postgres LINE: text:server_text",
    "postgres LSEG: text:server_text",
    "postgres MACADDR8: text:server_text",
    "postgres MACADDR: text:server_text",
    "postgres MONEY: text:server_text",
    "postgres MONEY[]: text:server_text",
    "postgres NUMERIC(10,2)[]: text:server_text",
    "postgres NUMERIC(1000,0): text:server_text",
    "postgres NUMERIC(38,38): bigquery=exact clickhouse=exact duckdb=exact snowflake=refused",
    "postgres NUMERIC(60,10): bigquery=refused clickhouse=exact duckdb=declared snowflake=refused",
    "postgres NUMERIC(76,0): bigquery=refused clickhouse=exact duckdb=declared snowflake=refused",
    "postgres NUMERIC: text:server_text",
    "postgres NUMERIC[]: text:server_text",
    "postgres NUMRANGE: text:server_text",
    "postgres OID[]: bigquery=caveat clickhouse=caveat duckdb=exact snowflake=declared",
    "postgres PATH: text:server_text",
    "postgres PG_LSN: text:server_text",
    "postgres POINT: text:server_text",
    "postgres POINT[]: text:server_text",
    "postgres POLYGON: text:server_text",
    "postgres REAL[]: bigquery=caveat clickhouse=caveat duckdb=exact snowflake=declared",
    "postgres REGCLASS: text:server_text",
    "postgres REGTYPE: text:server_text",
    "postgres SMALLINT[]: bigquery=caveat clickhouse=caveat duckdb=exact snowflake=declared",
    "postgres TEXT[]: bigquery=caveat clickhouse=caveat duckdb=exact snowflake=declared",
    "postgres TID: text:server_text",
    "postgres TIME(3): bigquery=exact clickhouse=declared duckdb=exact snowflake=declared",
    "postgres TIME: bigquery=exact clickhouse=declared duckdb=exact snowflake=declared",
    "postgres TIMESTAMP(0): bigquery=declared clickhouse=caveat duckdb=exact snowflake=declared",
    "postgres TIMESTAMP(3): bigquery=declared clickhouse=caveat duckdb=exact snowflake=declared",
    "postgres TIMESTAMP: bigquery=declared clickhouse=caveat duckdb=exact snowflake=declared",
    "postgres TIMESTAMPTZ: bigquery=exact clickhouse=caveat duckdb=exact snowflake=declared",
    "postgres TIMESTAMPTZ[]: bigquery=caveat clickhouse=caveat duckdb=exact snowflake=declared",
    "postgres TIMESTAMP[]: bigquery=caveat clickhouse=caveat duckdb=exact snowflake=declared",
    "postgres TIMETZ: text:server_text",
    "postgres TIME[]: bigquery=caveat clickhouse=declared duckdb=exact snowflake=declared",
    "postgres TSQUERY: text:server_text",
    "postgres TSRANGE: text:server_text",
    "postgres TSTZRANGE: text:server_text",
    "postgres TSVECTOR: text:server_text",
    "postgres UUID: bigquery=caveat clickhouse=declared duckdb=exact snowflake=declared",
    "postgres UUID[]: bigquery=caveat clickhouse=declared duckdb=exact snowflake=declared",
    "postgres VARCHAR(10)[]: bigquery=caveat clickhouse=caveat duckdb=exact snowflake=declared",
    "postgres XID8: text:server_text",
    "postgres XID: text:server_text",
    "postgres XML: text:server_text",
    "postgres rivet_pair: text:server_text",
    "postgres rivet_status[]: bigquery=caveat clickhouse=caveat duckdb=exact snowflake=declared",
]; // ratchet-pin: end

/// Every (engine, native type) of `doc` some target does not hold as `exact`, spelled as `REVIEWED_OUTCOMES` spells it.
fn non_exact_outcomes(doc: &Value) -> BTreeSet<String> {
    let mut per_row: BTreeMap<(String, String), Vec<(String, String)>> = BTreeMap::new();
    for ((engine, native, target), (outcome, _)) in derived_legs(doc) {
        per_row
            .entry((engine, native))
            .or_default()
            .push((target, outcome.label()));
    }
    per_row
        .into_iter()
        .filter(|(_, legs)| legs.iter().any(|(_, o)| o != "exact"))
        .map(|((engine, native), legs)| {
            let first = &legs[0].1;
            let spelled = if legs.iter().all(|(_, o)| o == first) {
                first.clone()
            } else {
                legs.iter()
                    .map(|(t, o)| format!("{t}={o}"))
                    .collect::<Vec<_>>()
                    .join(" ")
            };
            format!("{engine} {native}: {spelled}")
        })
        .collect()
}

/// Every non-exact outcome `named` does not pin and every pin the derivation no longer yields.
fn outcomes_against(doc: &Value, named: &[&str]) -> Vec<String> {
    let named: BTreeSet<String> = named.iter().map(|s| s.to_string()).collect();
    let derived = non_exact_outcomes(doc);
    derived
        .symmetric_difference(&named)
        .map(|o| {
            if derived.contains(o) {
                format!("{o}: derived, not in REVIEWED_OUTCOMES")
            } else {
                format!("{o}: pinned in REVIEWED_OUTCOMES, no longer derived")
            }
        })
        .collect()
}

/// Every non-exact outcome the product derives is pinned, and every pin is still derived.
#[test]
fn the_reviewed_outcomes_are_the_derivation() {
    let bad = outcomes_against(&ledger(), REVIEWED_OUTCOMES);
    assert_eq!(bad, Vec::<String>::new(), "{}", bad.join("\n"));
}

/// A PostgreSQL text form flipped to a native delivery turns the reviewed pin red offline.
#[test]
fn a_postgres_text_form_flipped_to_native_turns_the_reviewed_pin_red() {
    let mut doc = ledger();
    row_mut(&mut doc, "postgres", "INTERVAL")
        .insert("delivery".into(), "Timestamp(µs, \"UTC\")".into());
    assert_eq!(
        outcomes_against(&doc, REVIEWED_OUTCOMES),
        [
            "postgres INTERVAL: bigquery=exact clickhouse=caveat duckdb=exact snowflake=declared: derived, not in REVIEWED_OUTCOMES",
            "postgres INTERVAL: text:iso8601_duration: pinned in REVIEWED_OUTCOMES, no longer derived"
        ]
    );
}

/// Every error in the dated leg-defect ledger: a key off the type ledger or its targets, an undated reason, a target equal to what `rivet load` builds today, a sample off the row.
fn leg_defect_violations(doc: &Value, defects: &[LegDefect]) -> Vec<String> {
    let legs = derived_legs(doc);
    let mut seen = BTreeSet::new();
    let mut bad = Vec::new();
    for d in defects {
        let at = format!(
            "{}[{} {} {}]",
            type_legs::KNOWN_DEFECTS_LEDGER,
            d.engine,
            d.native_type,
            d.target
        );
        if !seen.insert((&d.engine, &d.native_type, &d.target)) {
            bad.push(format!("{at}: listed twice"));
        }
        let key = (d.engine.clone(), d.native_type.clone(), d.target.clone());
        let Some((_, built)) = legs.get(&key) else {
            bad.push(format!(
                "{at}: no delivering row of {LEDGER} and no target of ExportTarget::ALL"
            ));
            continue;
        };
        if !dated_reason(&format!("{}: {}", d.since, d.reason)) {
            bad.push(format!(
                "{at}: `since:` is a YYYY-MM-DD day and `reason:` says why"
            ));
        }
        if &d.ideal == built {
            bad.push(format!(
                "{at}: `ideal: {}` is what `rivet load` builds today; the defect is fixed, delete the entry",
                d.ideal
            ));
        }
        if d.ideal.starts_with("refuse:") && d.ideal != LOAD_UNMAPPED {
            bad.push(format!(
                "{at}: `ideal: {}` is not the resolver's registered refusal `{LOAD_UNMAPPED}`",
                d.ideal
            ));
        }
        let samples: Vec<String> = rows(doc, &d.engine)
            .into_iter()
            .find(|(n, _)| n == &d.native_type)
            .map(|(_, r)| {
                r["sample"]
                    .as_sequence()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();
        for s in &d.defect_samples {
            if s != "NULL" && !samples.contains(s) {
                bad.push(format!(
                    "{at}: defect_samples names `{s}`, neither a sample nor NULL"
                ));
            }
        }
    }
    bad
}

/// Every dated leg defect names a delivering row, a target and an ideal other than today's leg.
#[test]
fn every_dated_leg_defect_names_a_delivering_row_and_a_target_other_than_today() {
    let bad = leg_defect_violations(&ledger(), &leg_defects(&type_legs::known_defects_doc()));
    assert_eq!(bad, Vec::<String>::new(), "{}", bad.join("\n"));
}

/// A synthetic dated leg defect on postgres NUMERIC(38,38) in Snowflake, the fixture the leg-defect tests edit.
fn leg_defect_fixture() -> LegDefect {
    LegDefect {
        engine: "postgres".into(),
        native_type: "NUMERIC(38,38)".into(),
        target: "snowflake".into(),
        ideal: "NUMBER(38,38)".into(),
        since: "2026-12-14".into(),
        reason: "synthetic leg-defect fixture for the guard tests".into(),
        defect_samples: Vec::new(),
    }
}

/// Every marked row of `doc` as `KNOWN_DEFECTS` spells it, and every dated leg defect as `engine:native (target)`.
fn marked(doc: &Value) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for e in keys(doc, "engines") {
        for (n, r) in rows(doc, &e) {
            if !r["known_defect"].is_null() {
                out.insert(format!("{e}:{n}"));
            }
        }
    }
    for d in leg_defects(&type_legs::known_defects_doc()) {
        out.insert(format!("{}:{} ({})", d.engine, d.native_type, d.target));
    }
    out
}

/// Every marker of `doc` that `named` does not name, and every name with no marker left.
fn known_defects_against(doc: &Value, named: &[&str]) -> Vec<String> {
    let named: BTreeSet<String> = named.iter().map(|s| s.to_string()).collect();
    let marked = marked(doc);
    marked
        .symmetric_difference(&named)
        .map(|m| {
            if marked.contains(m) {
                format!("{m}: a new known defect, blessed into the ledger instead of fixed")
            } else {
                format!("{m}: fixed, its marker is gone — delete its KNOWN_DEFECTS line")
            }
        })
        .collect()
}

/// Every marker of `doc` that `KNOWN_DEFECTS` does not name, and every name with no marker left.
fn known_defect_violations(doc: &Value) -> Vec<String> {
    known_defects_against(doc, KNOWN_DEFECTS)
}

#[test]
fn known_defect_rows_only_shrink() {
    let bad = known_defect_violations(&ledger());
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}

#[test]
fn the_ledger_marks_no_known_defect() {
    assert_eq!(KNOWN_DEFECTS.len(), 0);
    assert_eq!(marked(&ledger()), BTreeSet::new());
}

/// The rows `ledger_with_marked_inet` marks, as `KNOWN_DEFECTS` would spell them.
const MARKED_FIXTURE: &[&str] = &["postgres:INET", "postgres:CIDR"];

/// The mapping of `engine`'s row `native`, for a test to edit.
fn row_mut<'a>(doc: &'a mut Value, engine: &str, native: &str) -> &'a mut serde_yaml_ng::Mapping {
    doc["engines"][engine]["rows"]
        .as_sequence_mut()
        .unwrap()
        .iter_mut()
        .find(|r| r["native_type"] == native)
        .and_then(Value::as_mapping_mut)
        .unwrap_or_else(|| panic!("no {engine} row {native}"))
}

/// The ledger with PostgreSQL INET and CIDR declared as marked rows (ADR target `inet_text`, shipped `server_text`), the fixture the known-defect tests edit.
fn ledger_with_marked_inet() -> Value {
    let mut doc = ledger();
    for native in ["INET", "CIDR"] {
        let row = row_mut(&mut doc, "postgres", native);
        row.insert("delivery".into(), "inet_text".into());
        row.insert("today_delivery".into(), "server_text".into());
        row.insert(
            "known_defect".into(),
            "synthetic fixture for the guard tests: ADR-0038 step 1".into(),
        );
    }
    doc
}

#[test]
fn a_known_defect_moved_to_another_row_is_refused() {
    let mut doc = ledger_with_marked_inet();
    let marker = row_mut(&mut doc, "postgres", "INET")
        .remove("known_defect")
        .unwrap();
    row_mut(&mut doc, "mysql", "DATETIME(6)").insert("known_defect".into(), marker);
    assert_eq!(
        known_defects_against(&doc, MARKED_FIXTURE),
        [
            "mysql:DATETIME(6): a new known defect, blessed into the ledger instead of fixed",
            "postgres:INET: fixed, its marker is gone — delete its KNOWN_DEFECTS line"
        ],
        "a marker moved to another row kept the count and went unnoticed"
    );
}

#[test]
fn a_fixed_defect_left_in_known_defects_is_refused() {
    let mut doc = ledger_with_marked_inet();
    row_mut(&mut doc, "postgres", "INET")
        .remove("known_defect")
        .unwrap();
    assert_eq!(
        known_defects_against(&doc, MARKED_FIXTURE),
        ["postgres:INET: fixed, its marker is gone — delete its KNOWN_DEFECTS line"]
    );
}

#[test]
fn a_known_defect_without_today_delivery_is_refused() {
    let mut doc = ledger_with_marked_inet();
    row_mut(&mut doc, "postgres", "INET")
        .remove("today_delivery")
        .unwrap();
    let bad = row_violations(&doc);
    assert!(
        bad.iter()
            .any(|b| b.contains("rows[INET]: known_defect needs `today_delivery:`")),
        "{bad:?}"
    );
}

/// A warehouse leg written by hand on a ledger row is refused.
#[test]
fn a_hand_warehouse_leg_on_a_ledger_row_is_refused() {
    for (engine, native, leg) in [
        ("mssql", "BIGINT", "bigquery"),
        ("postgres", "TEXT", "snowflake"),
        ("mysql", "VARCHAR(200)", "clickhouse"),
        ("oracle", "NUMBER(18)", "duckdb"),
    ] {
        let mut doc = ledger();
        row_mut(&mut doc, engine, native)
            .insert(leg.into(), serde_yaml_ng::from_str("{type: BLOB}").unwrap());
        let want = format!("engines.{engine}.rows[{native}]: `{leg}:` is not a row field");
        assert!(row_violations(&doc).contains(&want), "{want}");
    }
}

/// Every delivering row derives one leg per ExportTarget.
#[test]
fn every_delivering_row_derives_a_leg_in_every_target() {
    let doc = ledger();
    let delivering: usize = keys(&doc, "engines")
        .iter()
        .map(|e| {
            rows(&doc, e)
                .iter()
                .filter(|(_, r)| !r["delivery"].is_null())
                .count()
        })
        .sum();
    assert_eq!(
        derived_legs(&doc).len(),
        delivering * ExportTarget::ALL.len()
    );
}

/// A marked row derives its leg today from `today_delivery`.
#[test]
fn a_marked_row_derives_its_leg_today_from_today_delivery() {
    let doc = ledger_with_marked_inet();
    let row = rows(&doc, "postgres")
        .into_iter()
        .find(|(n, _)| n == "CIDR")
        .map(|(_, r)| r.clone())
        .unwrap();
    for (target, today) in [
        (ExportTarget::ClickHouse, "Nullable(String)"),
        (ExportTarget::BigQuery, "STRING"),
        (ExportTarget::Snowflake, "TEXT"),
    ] {
        assert_eq!(
            type_legs::row_leg_today(&row, target).as_deref(),
            Some(today)
        );
        assert_eq!(
            type_legs::row_leg(&row, target).map(|(o, _)| o),
            Some(TargetOutcome::Text(TextForm::InetText))
        );
    }
}

/// A leg defect without a dated reason or listed twice is refused.
#[test]
fn a_leg_defect_without_a_dated_reason_or_listed_twice_is_refused() {
    let mut undated = leg_defect_fixture();
    undated.since = "soon".into();
    let bad = leg_defect_violations(&ledger(), &[undated.clone(), undated]);
    for want in ["listed twice", "`since:` is a YYYY-MM-DD day"] {
        assert!(bad.iter().any(|b| b.contains(want)), "{want}: {bad:?}");
    }
}

/// A list of a canonical extension is a delivery label; a list of anything else is not.
#[test]
fn a_matrix_only_row_without_edges_is_refused() {
    let mut doc = ledger();
    let row = row_mut(&mut doc, "mongo", "int");
    for key in ["edges", "delivery"] {
        row.remove(key).unwrap();
    }
    row.insert("sample".into(), Value::Sequence(Vec::new()));
    let bad = row_violations(&doc);
    assert!(
        bad.iter()
            .any(|b| b.contains("engines.mongo.rows[int]") && b.contains("no sample")),
        "{bad:?}"
    );
}

#[test]
fn an_edge_listed_twice_or_with_an_unknown_key_is_refused() {
    let mut doc = ledger();
    let row = row_mut(&mut doc, "postgres", "TEXT");
    let edges = row
        .get_mut("edges")
        .and_then(Value::as_sequence_mut)
        .unwrap();
    let first = edges[0].clone();
    edges.push(first);
    let mut typo = serde_yaml_ng::Mapping::new();
    typo.insert("v".into(), "'x'".into());
    typo.insert("bigquerry".into(), "null".into());
    edges.push(Value::Mapping(typo));
    let bad = row_violations(&doc);
    for want in ["is listed twice", "`bigquerry:` is not an edge field"] {
        assert!(bad.iter().any(|b| b.contains(want)), "{want}: {bad:?}");
    }
}

#[test]
fn a_delivering_row_without_a_cdc_verdict_is_refused() {
    let mut doc = ledger();
    row_mut(&mut doc, "postgres", "TEXT").remove("cdc").unwrap();
    let bad = row_violations(&doc);
    assert!(
        bad.iter()
            .any(|b| b.contains("rows[TEXT]") && b.contains("needs `cdc:`")),
        "{bad:?}"
    );
}

#[test]
fn a_cdc_verdict_off_the_grammar_or_without_its_reason_is_refused() {
    let coded = "refuse:RIVET_TYPE_UNSAFE_MAPPING";
    for (verdict, reason, want) in [
        ("form:x", None, "is `exact` or `refuse:CODE`"),
        ("NAMED!exact", None, "is `exact` or `refuse:CODE`"),
        ("exact ", None, "is `exact` or `refuse:CODE`"),
        (
            "refuse:RIVET_NO_SUCH_CODE",
            Some("2026-11-21: why"),
            "no registered code",
        ),
        (
            "refuse:UNCODED",
            Some("2026-11-21: why"),
            "no registered code",
        ),
        (coded, None, "needs `cdc_reason:"),
        (coded, Some("why, undated"), "needs `cdc_reason:"),
        (coded, Some("2026-11-21 why"), "needs `cdc_reason:"),
        (
            "exact",
            Some("2026-11-21: why"),
            "belongs beside `cdc: refuse:CODE`",
        ),
    ] {
        let mut doc = ledger();
        let row = row_mut(&mut doc, "postgres", "TEXT");
        row.insert("cdc".into(), verdict.into());
        if let Some(r) = reason {
            row.insert("cdc_reason".into(), r.into());
        }
        let bad = row_violations(&doc);
        assert!(
            bad.iter()
                .any(|b| b.contains("rows[TEXT]") && b.contains(want)),
            "{verdict} / {reason:?}: {bad:?}"
        );
    }
    let mut doc = ledger();
    let row = row_mut(&mut doc, "postgres", "TEXT");
    row.insert("cdc".into(), coded.into());
    row.insert(
        "cdc_reason".into(),
        "2026-11-21: the stand cannot decode it".into(),
    );
    assert!(
        !row_violations(&doc)
            .iter()
            .any(|b| b.contains("rows[TEXT]")),
        "a registered code with a dated reason is a CDC verdict"
    );
}

#[test]
fn a_matrix_only_row_with_a_cdc_verdict_is_refused() {
    let mut doc = ledger();
    row_mut(&mut doc, "mongo", "int")
        .remove("delivery")
        .unwrap();
    let bad = row_violations(&doc);
    assert!(
        bad.iter()
            .any(|b| b.contains("rows[int]") && b.contains("matrix-only row has no CDC parity")),
        "{bad:?}"
    );
}

#[test]
fn a_list_delivery_label_names_a_canonical_extension_only() {
    for (label, ok) in [
        ("List(arrow.uuid)", true),
        ("List(arrow.json)", true),
        ("List(arrow.bogus)", false),
        ("List(arrow.uuid", false),
    ] {
        let mut doc = ledger();
        row_mut(&mut doc, "postgres", "UUID[]").insert("delivery".into(), label.into());
        let bad: Vec<String> = row_violations(&doc)
            .into_iter()
            .filter(|b| b.contains("rows[UUID[]]: delivery"))
            .collect();
        assert_eq!(bad.is_empty(), ok, "{label}: {bad:?}");
    }
}

/// The column types of `fn type_table` in the Oracle CDC suite, the one hand list the ledger did not replace.
fn oracle_type_table_types() -> Vec<String> {
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/live/live_cdc_oracledb.rs");
    let src = std::fs::read_to_string(path).expect("read live_cdc_oracledb.rs");
    let body = &src[src.find("fn type_table()").expect("fn type_table")..];
    // cdc_table("<prefix>", "<columns>"): the columns are the second string literal.
    let ddl: String = body
        .split('"')
        .nth(3)
        .expect("type_table's column list")
        .split("\\\n")
        .map(str::trim)
        .collect::<Vec<_>>()
        .join(" ");
    let (mut cols, mut depth, mut cur) = (Vec::new(), 0, String::new());
    for ch in ddl.chars() {
        match ch {
            '(' => depth += 1,
            ')' => depth -= 1,
            ',' if depth == 0 => {
                cols.push(std::mem::take(&mut cur));
                continue;
            }
            _ => {}
        }
        cur.push(ch);
    }
    cols.push(cur);
    cols.iter()
        .filter(|c| !c.contains("PRIMARY KEY"))
        .map(|c| {
            c.trim()
                .split_once(' ')
                .expect("name type")
                .1
                .trim()
                .to_uppercase()
        })
        .collect()
}

#[test]
fn the_oracle_cdc_type_table_is_covered_by_ledger_rows() {
    let doc = ledger();
    let declared: BTreeSet<String> = rows(&doc, "oracle")
        .into_iter()
        .map(|(n, _)| n.to_uppercase())
        .collect();
    let types = oracle_type_table_types();
    assert!(types.len() >= 15, "type_table parse produced {types:?}");
    let missing: Vec<_> = types.iter().filter(|t| !declared.contains(*t)).collect();
    assert!(
        missing.is_empty(),
        "live_cdc_oracledb.rs::type_table uses types with no oracle ledger row: {missing:?}"
    );
}

#[test]
fn duck_arrow_is_for_a_decimal256_delivery_only() {
    let arrow = || -> Value { serde_yaml_ng::from_str("{duck: arrow}").unwrap() };
    let mut doc = ledger();
    row_mut(&mut doc, "mysql", "DOUBLE").insert("render".into(), arrow());
    row_mut(&mut doc, "postgres", "NUMERIC(18,2)").insert("render".into(), arrow());
    let bad: Vec<String> = row_violations(&doc)
        .into_iter()
        .filter(|b| b.contains("duck: arrow"))
        .collect();
    assert_eq!(bad.len(), 2, "{bad:?}");
    assert!(bad[0].starts_with("engines.mysql:") && bad[1].starts_with("engines.postgres:"));
}

#[test]
fn a_json_list_row_derives_its_warehouse_legs_from_its_json_items() {
    let mut doc = ledger();
    for native in ["JSON[]", "JSONB[]"] {
        let r = row_mut(&mut doc, "postgres", native);
        assert_eq!(r["items"].as_str(), Some("json"), "{native}");
        assert_eq!(r["delivery"].as_str(), Some("List(Utf8)"), "{native}");
    }
    for (target, want) in [
        (ExportTarget::BigQuery, "ARRAY<STRUCT<item JSON>>"),
        (ExportTarget::ClickHouse, "Array(Nullable(String))"),
        (ExportTarget::Snowflake, "ARRAY"),
    ] {
        assert_eq!(derived_leg("JSON[]", "List(arrow.json)", target).1, want);
    }
}

#[test]
fn a_json_list_row_without_its_items_key_is_graded_as_a_list_of_text() {
    let mut doc = ledger();
    row_mut(&mut doc, "postgres", "JSON[]").remove("items");
    let key = (
        "postgres".to_string(),
        "JSON[]".to_string(),
        "bigquery".to_string(),
    );
    assert_eq!(derived_legs(&doc)[&key].1, "ARRAY<STRUCT<item STRING>>");
    assert_eq!(derived_legs(&ledger())[&key].1, "ARRAY<STRUCT<item JSON>>");
}

#[test]
fn an_items_key_is_json_on_a_utf8_list_only() {
    for (native, items) in [("JSON[]", "text"), ("NUMERIC(18,2)", "json")] {
        let mut doc = ledger();
        row_mut(&mut doc, "postgres", native).insert("items".into(), items.into());
        let bad: Vec<String> = row_violations(&doc)
            .into_iter()
            .filter(|b| b.contains("`items:`"))
            .collect();
        assert_eq!(bad.len(), 1, "{native} {items}: {bad:?}");
    }
}

#[test]
fn a_scanner_blind_mssql_row_without_a_server_render_is_refused() {
    let mut doc = ledger();
    row_mut(&mut doc, "mssql", "SQL_VARIANT").remove("render");
    let bad: Vec<String> = row_violations(&doc)
        .into_iter()
        .filter(|b| b.contains("cannot read this type"))
        .collect();
    assert_eq!(bad.len(), 1, "{bad:?}");
    assert!(bad[0].starts_with("engines.mssql.rows[SQL_VARIANT]:"));
}

#[test]
fn a_today_render_is_exempt_by_the_delivery_it_grades_not_the_declared_one() {
    let mut doc = ledger();
    let row = row_mut(&mut doc, "postgres", "NUMERIC(76,0)");
    row.insert("known_defect".into(), "x".into());
    row.insert("today_delivery".into(), "Float64".into());
    row.insert(
        "today_render".into(),
        serde_yaml_ng::from_str("{duck: arrow}").unwrap(),
    );
    let bad: Vec<String> = row_violations(&doc)
        .into_iter()
        .filter(|b| b.contains("duck: arrow"))
        .collect();
    assert_eq!(bad.len(), 1, "{bad:?}");
}

/// A leg defect whose ideal is what `rivet load` builds today is refused as fixed.
#[test]
fn a_leg_defect_whose_ideal_is_what_rivet_load_builds_today_is_refused() {
    let doc = ledger();
    assert_eq!(
        leg_defect_violations(&doc, &[leg_defect_fixture()]),
        Vec::<String>::new()
    );
    let mut fixed = leg_defect_fixture();
    fixed.ideal = LOAD_UNMAPPED.into();
    let bad = leg_defect_violations(&doc, &[fixed]);
    assert!(
        bad.iter()
            .any(|b| b.contains("is what `rivet load` builds today")),
        "{bad:?}"
    );
}

/// A leg defect off the ledger, off the registry or naming a non-sample is refused.
#[test]
fn a_leg_defect_off_the_ledger_off_the_registry_or_off_the_samples_is_refused() {
    let doc = ledger();
    for (field, value, want) in [
        ("engine", "db2", "no delivering row"),
        ("native_type", "NUMERIC(99,99)", "no delivering row"),
        ("target", "redshift", "no delivering row"),
        (
            "ideal",
            "refuse:RIVET_NO_SUCH_CODE",
            "is not the resolver's registered refusal",
        ),
        ("sample", "'42'", "neither a sample nor NULL"),
    ] {
        let mut d = leg_defect_fixture();
        match field {
            "engine" => d.engine = value.into(),
            "native_type" => d.native_type = value.into(),
            "target" => d.target = value.into(),
            "ideal" => d.ideal = value.into(),
            _ => d.defect_samples = vec![value.into()],
        }
        let bad = leg_defect_violations(&doc, &[d]);
        assert!(bad.iter().any(|b| b.contains(want)), "{field}: {bad:?}");
    }
}

const FIDELITY: &str = "docs/cdc-type-fidelity-matrix.yaml";

/// Every disagreement between the ledger's known_defect rows and the `known_defect:` lists of the CDC fidelity matrix.
fn fidelity_violations(ledger: &Value, fidelity: &Value) -> Vec<String> {
    let mut named = BTreeSet::new();
    let mut bad = Vec::new();
    for sc in fidelity["scenarios"].as_sequence().into_iter().flatten() {
        for (engine, cell) in sc.as_mapping().into_iter().flatten() {
            for n in cell["known_defect"].as_sequence().into_iter().flatten() {
                let key = format!(
                    "{}:{}",
                    engine.as_str().unwrap_or(""),
                    n.as_str().unwrap_or("")
                );
                if !named.insert(key.clone()) {
                    bad.push(format!("{FIDELITY}: {key} is named in two cells"));
                }
            }
        }
    }
    let marked: BTreeSet<String> = keys(ledger, "engines")
        .iter()
        .flat_map(|e| {
            rows(ledger, e)
                .into_iter()
                .filter(|(_, r)| !r["known_defect"].is_null())
                .map(move |(n, _)| format!("{e}:{n}"))
        })
        .collect();
    for k in marked.difference(&named) {
        bad.push(format!(
            "{k}: a ledger known_defect no {FIDELITY} cell names"
        ));
    }
    for k in named.difference(&marked) {
        bad.push(format!(
            "{k}: {FIDELITY} names a known_defect the ledger does not mark"
        ));
    }
    bad
}

/// The CDC fidelity matrix parsed from the repo root.
fn fidelity() -> Value {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(FIDELITY);
    serde_yaml_ng::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

#[test]
fn the_cdc_fidelity_matrix_names_exactly_the_ledger_known_defects() {
    let bad = fidelity_violations(&ledger(), &fidelity());
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}

#[test]
fn a_known_defect_fixed_in_the_ledger_only_is_refused() {
    let mut named = fidelity();
    let cell = named["scenarios"]
        .as_sequence_mut()
        .unwrap()
        .iter_mut()
        .find(|sc| sc["id"] == "type_network")
        .and_then(|sc| sc["postgres"].as_mapping_mut())
        .unwrap();
    cell.insert(
        "known_defect".into(),
        serde_yaml_ng::from_str("[INET]").unwrap(),
    );
    assert_eq!(
        fidelity_violations(&ledger(), &named),
        [format!(
            "postgres:INET: {FIDELITY} names a known_defect the ledger does not mark"
        )]
    );
}

#[test]
fn a_known_defect_no_fidelity_cell_names_is_refused() {
    assert_eq!(
        fidelity_violations(&ledger_with_marked_inet(), &fidelity()),
        [
            format!("postgres:CIDR: a ledger known_defect no {FIDELITY} cell names"),
            format!("postgres:INET: a ledger known_defect no {FIDELITY} cell names"),
        ]
    );
}

#[test]
fn a_csv_text_row_without_its_decision_or_a_stray_one_is_refused() {
    let mut doc = ledger();
    row_mut(&mut doc, "postgres", "TEXT[]")
        .remove("csv")
        .unwrap();
    row_mut(&mut doc, "postgres", "TEXT").insert("csv".into(), "text".into());
    row_mut(&mut doc, "postgres", "INTEGER[]")
        .insert("csv_reason".into(), "2026-11-23 undated".into());
    row_mut(&mut doc, "postgres", "DATE[]").insert("csv".into(), "refuse".into());
    let bad = row_violations(&doc);
    for (row, want) in [
        ("TEXT[]", "needs `csv: text`"),
        ("TEXT", "`csv:` belongs to a list"),
        ("INTEGER[]", "needs `csv_reason:"),
        ("DATE[]", "is `text`"),
    ] {
        assert!(
            bad.iter()
                .any(|b| b.contains(&format!("rows[{row}]")) && b.contains(want)),
            "{row}: {bad:?}"
        );
    }
}

#[test]
fn an_unregistered_undated_or_stray_cdc_delete_is_refused() {
    let mut doc = ledger();
    let ok = "refuse:RIVET_SOURCE_CDC_PREREQUISITE";
    row_mut(&mut doc, "mssql", "TEXT").insert("cdc_delete".into(), "refuse:RIVET_NO_SUCH".into());
    row_mut(&mut doc, "mssql", "NTEXT").remove("cdc_reason");
    row_mut(&mut doc, "mssql", "CHAR(10)").insert("cdc_delete".into(), ok.into());
    row_mut(&mut doc, "mssql", "VARCHAR(20)").insert("cdc_delete".into(), ok.into());
    row_mut(&mut doc, "mssql", "VARCHAR(20)").insert("cdc_reason".into(), "undated".into());
    let gone = row_mut(&mut doc, "mssql", "IMAGE");
    gone.insert(
        "cdc".into(),
        "refuse:RIVET_SOURCE_VALUE_UNREPRESENTABLE".into(),
    );
    let matrix_only = row_mut(&mut doc, "mysql", "FLOAT");
    matrix_only.remove("delivery");
    matrix_only.remove("cdc");
    matrix_only.insert("cdc_delete".into(), ok.into());
    let bad = row_violations(&doc);
    let refusal = "`cdc_delete:` is `refuse:CODE` (a registered code) beside `cdc: exact`, with a dated `cdc_reason: \"YYYY-MM-DD: why\"`";
    let stray = "`cdc:`, `cdc_reason:` and `cdc_delete:` belong to a row with `delivery`; a matrix-only row has no CDC parity";
    for (row, want) in [
        ("TEXT", refusal),
        ("NTEXT", refusal),
        ("IMAGE", refusal),
        ("CHAR(10)", refusal),
        ("VARCHAR(20)", refusal),
        ("FLOAT", stray),
    ] {
        assert!(
            bad.iter()
                .any(|b| b.contains(&format!("rows[{row}]")) && b.contains(want)),
            "{row}: {bad:?}"
        );
    }
}

#[test]
fn every_list_wide_decimal_and_nanosecond_row_of_the_ledger_carries_its_csv_decision() {
    let doc = ledger();
    let mut deciding = 0;
    for engine in ["postgres", "mysql", "mssql", "oracle", "mongo"] {
        for (native, r) in rows(&doc, engine) {
            if r["delivery"].as_str().is_some_and(csv_text_delivery) {
                assert_eq!(r["csv"].as_str(), Some("text"), "{engine} {native}");
                deciding += 1;
            }
        }
    }
    assert_eq!(
        deciding, 27,
        "twenty-two PostgreSQL rows, three MySQL wide decimals, DATETIME2, DATETIMEOFFSET"
    );
}
