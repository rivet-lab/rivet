//! Drift guard for `docs/type-capability-matrix.yaml` (ADR-0038 CP9): its dimensions are
//! derived from the product enums, never typed in.

use std::collections::BTreeSet;

use rivet::types::target::{ExportTarget, TargetInput, TargetStatus};
use rivet::types::{RivetType, TimeUnit, derive_fidelity, rivet_type_to_arrow};
use serde_yaml_ng::Value;

use super::chunking_matrix_guard::{enum_variants, source_engine_variants};

const LEDGER: &str = "docs/type-capability-matrix.yaml";
const DELIVERY_RS: &str = "src/types/delivery.rs";
/// The SQL Server types the DuckDB scanner cannot read: the oracle's source read closes the connection unless the row renders them server-side.
const SCANNER_BLIND_MSSQL: [&str; 4] = ["SQL_VARIANT", "HIERARCHYID", "GEOMETRY", "GEOGRAPHY"];
const KNOWN_RED: &str = "dev/release_oracle/known_red.py";
/// The `render.canon` values the parity driver implements, read from the driver's own canon module.
#[allow(dead_code)]
#[path = "../common/canon.rs"]
mod canon;
use canon::CANONS;

/// `IsoTimestampNanos` -> `iso_timestamp_nanos`, the label rule `TextForm::label` follows.
fn snake(ident: &str) -> String {
    let mut out = String::new();
    for (i, c) in ident.chars().enumerate() {
        if c.is_ascii_uppercase() && i > 0 {
            out.push('_');
        }
        out.push(c.to_ascii_lowercase());
    }
    out
}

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
    let derived: BTreeSet<String> = enum_variants(DELIVERY_RS, "TextForm")
        .iter()
        .map(|v| snake(v))
        .collect();
    assert!(
        derived.len() >= 14 && derived.contains("decimal_plain") && derived.contains("server_text"),
        "TextForm parse produced {derived:?}"
    );
    let doc = ledger();
    let declared = keys(&doc, "forms");
    let missing: Vec<_> = derived.difference(&declared).collect();
    let unknown: Vec<_> = declared.difference(&derived).collect();
    assert!(
        missing.is_empty() && unknown.is_empty(),
        "{LEDGER} forms: out of sync with TextForm — missing {missing:?}, no such form {unknown:?}"
    );

    let targets: BTreeSet<String> = enum_variants("src/types/target.rs", "ExportTarget")
        .iter()
        .map(|v| v.to_ascii_lowercase())
        .collect();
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
        assert_eq!(
            sections,
            BTreeSet::from(["rows".to_string()]),
            "engines.{engine} must have exactly `rows:` (plus an optional setup: and renders:)"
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
            bad.extend(edge_violations(&at, r));
            bad.extend(cdc_violations(&at, &engine, r));
            bad.extend(csv_violations(&at, r));
            bad.extend(live_violations(&at, r));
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
            bad.extend(leg_shape_violations(&at, r));
            let samples: Vec<&str> = r["sample"]
                .as_sequence()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .collect();
            let leg_samples = LEGS
                .iter()
                .map(|(k, _)| (format!("{k}.defect_samples"), &r[*k]["defect_samples"]));
            for (key, list) in std::iter::once(("defect_samples".to_string(), &r["defect_samples"]))
                .chain(leg_samples)
            {
                for d in list.as_sequence().into_iter().flatten() {
                    let d = d.as_str().unwrap_or("");
                    if d != "NULL" && !samples.contains(&d) {
                        bad.push(format!(
                            "{at}: {key} names `{d}`, neither a sample nor NULL"
                        ));
                    }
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

/// The type a delivery label names: a TextForm label and every text-valued column is a string, `arrow.json`/`arrow.uuid` are their kinds, anything else an Arrow display.
fn rivet_type_of(forms: &BTreeSet<String>, d: &str) -> RivetType {
    use arrow_schema::{DataType, TimeUnit as Unit};
    let unit = |u: &Unit| match u {
        Unit::Second => TimeUnit::Second,
        Unit::Millisecond => TimeUnit::Millisecond,
        Unit::Microsecond => TimeUnit::Microsecond,
        Unit::Nanosecond => TimeUnit::Nanosecond,
    };
    if forms.contains(d) {
        return RivetType::String;
    }
    match d {
        "arrow.json" => return RivetType::Json,
        "arrow.uuid" => return RivetType::Uuid,
        _ => {}
    }
    if let Some(inner) = d.strip_prefix("List(").and_then(|e| e.strip_suffix(')')) {
        return RivetType::List {
            inner: Box::new(rivet_type_of(forms, inner)),
        };
    }
    let t = match d
        .parse::<DataType>()
        .unwrap_or_else(|e| panic!("delivery `{d}`: {e}"))
    {
        DataType::Boolean => RivetType::Bool,
        DataType::Int16 => RivetType::Int16,
        DataType::Int32 => RivetType::Int32,
        DataType::Int64 => RivetType::Int64,
        DataType::UInt64 => RivetType::UInt64,
        DataType::Float32 => RivetType::Float32,
        DataType::Float64 => RivetType::Float64,
        DataType::Decimal128(precision, scale) | DataType::Decimal256(precision, scale) => {
            RivetType::Decimal { precision, scale }
        }
        DataType::Date32 => RivetType::Date,
        DataType::Time64(u) => RivetType::Time { unit: unit(&u) },
        DataType::Timestamp(u, tz) => RivetType::Timestamp {
            unit: unit(&u),
            timezone: tz.map(|z| z.to_string()),
        },
        DataType::Utf8 => RivetType::String,
        DataType::Binary => RivetType::Binary,
        other => panic!("delivery `{d}` ({other}) has no RivetType"),
    };
    assert_eq!(
        rivet_type_to_arrow(&t).map(|a| a.to_string()).as_deref(),
        Some(d),
        "delivery `{d}` does not round-trip through RivetType"
    );
    t
}

/// The code a warehouse load refuses a column no type exists for.
const LOAD_UNMAPPED: &str = "refuse:RIVET_LOAD_COLUMN_TYPE_UNSUPPORTED";

/// The column type `rivet load` builds in `leg` for a column delivered as `d`, as the ledger spells it: the resolver's own type, `Nullable` around a ClickHouse scalar, ClickHouse's own name for `Decimal64(s)`.
fn expected_leg(leg: &str, forms: &BTreeSet<String>, d: &str) -> String {
    let rt = rivet_type_of(forms, d);
    let target = match leg {
        "bigquery" => ExportTarget::BigQuery,
        "snowflake" => ExportTarget::Snowflake,
        "clickhouse" => ExportTarget::ClickHouse,
        other => panic!("no warehouse leg `{other}`"),
    };
    let spec = target.resolve_column(TargetInput {
        column_name: "c",
        rivet_type: &rt,
        arrow_type: None,
        fidelity: derive_fidelity(&rt),
    });
    if spec.status == TargetStatus::Fail {
        return LOAD_UNMAPPED.to_string();
    }
    let t = spec.target_type.to_string();
    if leg != "clickhouse" {
        return t;
    }
    let t = canonical_decimal64(&t).replace("JSON", "String");
    if t.starts_with("Array(") {
        t
    } else {
        format!("Nullable({t})")
    }
}

/// `Decimal64(s)` spelled the way `system.columns` prints it, `Decimal(18, s)`, also inside an Array.
fn canonical_decimal64(t: &str) -> String {
    match t.split_once("Decimal64(") {
        Some((head, tail)) => {
            let (s, rest) = tail.split_once(')').expect("Decimal64 closes");
            format!("{head}Decimal(18, {s}){}", canonical_decimal64(rest))
        }
        None => t.to_string(),
    }
}

/// Whether a defect leg's `type` is the one refusal the resolver emits (a registered code) or the type it builds for the row's own delivery.
fn defect_target_known(forms: &BTreeSet<String>, leg: &str, delivery: &str, got: &str) -> bool {
    match got.strip_prefix("refuse:") {
        Some(code) => got == LOAD_UNMAPPED && rivet::error::codes::ALL.iter().any(|c| c.id == code),
        None => expected_leg(leg, forms, delivery) == got,
    }
}

/// Every delivering row whose `clickhouse`, `bigquery` or `snowflake` leg is absent or names a type the resolver does not build for its delivery (and, on a `known_defect` row, for its `today_delivery`).
fn leg_violations(doc: &Value) -> Vec<String> {
    let forms = keys(doc, "forms");
    let mut bad = Vec::new();
    for engine in keys(doc, "engines") {
        for (native, r) in rows(doc, &engine) {
            let Some(d) = r["delivery"].as_str() else {
                continue;
            };
            for (leg, name) in LEGS {
                let at = format!("engines.{engine}.rows[{native}].{leg}");
                let want = expected_leg(leg, &forms, d);
                let Some(got) = r[leg]["type"].as_str() else {
                    bad.push(format!(
                        "{at}: a delivering row names its {name} type, `rivet load` builds `{want}`"
                    ));
                    continue;
                };
                if !r[leg]["defect"].is_null() {
                    if !defect_target_known(&forms, leg, d, got) {
                        bad.push(format!(
                            "{at}.type: `{got}` is neither the resolver's registered refusal `{LOAD_UNMAPPED}` nor the type `rivet load` builds for this row's delivery"
                        ));
                    }
                    let built =
                        expected_leg(leg, &forms, r["today_delivery"].as_str().unwrap_or(d));
                    match r[leg]["today"].as_str() {
                        Some(today) if today != built => bad.push(format!(
                            "{at}.today: `{today}`, `rivet load` builds `{built}`"
                        )),
                        Some(today) if got == today => bad.push(format!(
                            "{at}.type: `{got}` is what `rivet load` builds today, the target must differ"
                        )),
                        _ => {}
                    }
                    continue;
                }
                if got != want {
                    bad.push(format!("{at}.type: `{got}`, `rivet load` builds `{want}`"));
                }
                if r["known_defect"].is_null() {
                    continue;
                }
                let Some(td) = r["today_delivery"].as_str() else {
                    continue;
                };
                let want = expected_leg(leg, &forms, td);
                match r[leg]["today"].as_str() {
                    Some(today) if today == want => {}
                    Some(today) => bad.push(format!(
                        "{at}.today: `{today}`, `rivet load` builds `{want}`"
                    )),
                    None => bad.push(format!("{at}.today: missing, `rivet load` builds `{want}`")),
                }
            }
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
    let mut bad = row_violations(&doc);
    bad.extend(leg_violations(&doc));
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

/// The rows the parity driver expects to miss their ADR target, as `engine:native`
/// (` (ClickHouse)` for a clickhouse.defect). Named and marked are the same set: a fix
/// deletes its line here, and a new defect is fixed, not added here.
const KNOWN_DEFECTS: &[&str] = &[
    // ratchet-pin: type-known-defects (review 2027-02-01) strings
    "postgres:INET",
    "postgres:CIDR",
]; // ratchet-pin: end

/// The fields a ledger row may carry.
const ROW_KEYS: [&str; 19] = [
    "native_type",
    "sample",
    "delivery",
    "render",
    "known_defect",
    "today_render",
    "today_delivery",
    "defect_samples",
    "clickhouse",
    "bigquery",
    "snowflake",
    "edges",
    "refuses",
    "cdc",
    "cdc_reason",
    "cdc_caveat",
    "csv",
    "csv_reason",
    "live_unverified",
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
            _ => None,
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

/// The classes of the exact entries of the known-red ledger, read by the ledger's own `cell_key`.
fn exact_known_red_classes() -> &'static BTreeSet<String> {
    static CLASSES: std::sync::OnceLock<BTreeSet<String>> = std::sync::OnceLock::new();
    CLASSES.get_or_init(|| {
        let out = std::process::Command::new("python3")
            .args([
                "-c",
                "import json; from dev.release_oracle import known_red as k; \
                 print(json.dumps([k.cell_key(m) for e in k.KNOWN_RED if not e.by_class for m in e.keys()]))",
            ])
            .current_dir(env!("CARGO_MANIFEST_DIR"))
            .output()
            .expect("python3 is a prerequisite of every gate script in this repo");
        assert!(out.status.success(), "{KNOWN_RED}: {}", String::from_utf8_lossy(&out.stderr));
        serde_json::from_slice(&out.stdout).unwrap_or_else(|e| panic!("{KNOWN_RED} classes: {e}"))
    })
}

/// Whether the `known_red '<key>'` a `cdc_caveat` names is the exact `SILENT_NULL` class of this engine's CDC grid in the known-red ledger.
fn caveat_names_known_red(w: &str, engine: &str) -> bool {
    let key = w
        .split_once("known_red '")
        .and_then(|(_, t)| t.split_once('\''))
        .map_or("", |(k, _)| k);
    key == format!("no_silent_null_cdc[{engine}]: SILENT_NULL")
        && exact_known_red_classes().contains(key)
}

/// Every error in a row's `cdc:` verdict: a delivering row has one, `exact` or a registered `refuse:CODE` with a dated `cdc_reason`; the grammar of the rest is `dev/release_oracle/type_edges.py`'s.
fn cdc_violations(at: &str, engine: &str, r: &Value) -> Vec<String> {
    let mut bad = Vec::new();
    let reason = r["cdc_reason"].as_str();
    if r["delivery"].is_null() {
        if !r["cdc"].is_null() || reason.is_some() || !r["cdc_caveat"].is_null() {
            bad.push(format!(
                "{at}: `cdc:`, `cdc_reason:` and `cdc_caveat:` belong to a row with `delivery`; a matrix-only row has no CDC parity"
            ));
        }
        return bad;
    }
    let Some(verdict) = r["cdc"].as_str() else {
        return vec![format!(
            "{at}: a row with `delivery` needs `cdc:`, `exact` (as batch) or `refuse:CODE` with a dated `cdc_reason:`"
        )];
    };
    let caveat_ok = r["cdc_caveat"].is_null()
        || (verdict == "exact"
            && r["cdc_caveat"]
                .as_str()
                .is_some_and(|w| dated_reason(w) && caveat_names_known_red(w, engine)));
    if !caveat_ok {
        bad.push(format!(
            "{at}: `cdc_caveat:` is `\"YYYY-MM-DD: why (known_red 'KEY')\"` beside `cdc: exact`, KEY the exact `no_silent_null_cdc[<this engine>]: SILENT_NULL` entry of {KNOWN_RED}"
        ));
    }
    match verdict.strip_prefix("refuse:") {
        None if verdict == "exact" => {
            if reason.is_some() {
                bad.push(format!("{at}: `cdc_reason:` belongs beside `cdc: refuse:CODE`"));
            }
        }
        None => bad.push(format!(
            "{at}: `cdc: {verdict}` is `exact` or `refuse:CODE` (a form belongs to an edge, a known defect to known_defect)"
        )),
        Some(coded) => {
            let code = coded.strip_suffix("@extract").unwrap_or(coded);
            if !rivet::error::codes::ALL.iter().any(|c| c.id == code) {
                bad.push(format!(
                    "{at}: `cdc: {verdict}` names `{code}`, no registered code (rivet::error::codes::ALL)"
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

/// Every error in a row's `live_unverified:`: a dated reason on a delivering row, the live cell leaves such a row out.
fn live_violations(at: &str, r: &Value) -> Vec<String> {
    match &r["live_unverified"] {
        Value::Null => Vec::new(),
        Value::String(w) if dated_reason(w) && !r["delivery"].is_null() => Vec::new(),
        _ => vec![format!(
            "{at}: `live_unverified:` is `\"YYYY-MM-DD: why\"` on a delivering row"
        )],
    }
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

/// The warehouse legs of a row: ledger key and the name `KNOWN_DEFECTS` spells.
const LEGS: [(&str, &str); 3] = [
    ("clickhouse", "ClickHouse"),
    ("bigquery", "BigQuery"),
    ("snowflake", "Snowflake"),
];

/// The fields of a row's warehouse leg map.
const LEG_KEYS: [&str; 4] = ["type", "today", "defect", "defect_samples"];

/// Every error in the shape of a row's warehouse legs: fields, `type`, markers and `today`.
fn leg_shape_violations(at: &str, r: &Value) -> Vec<String> {
    let mut bad = Vec::new();
    for (key, name) in LEGS {
        let leg = &r[key];
        for field in leg.as_mapping().into_iter().flat_map(|m| m.keys()) {
            let field = field.as_str().unwrap_or("");
            if !LEG_KEYS.contains(&field) {
                bad.push(format!("{at}: `{key}.{field}:` is not a {name} field"));
            }
        }
        if !leg.is_null() && leg["type"].is_null() {
            bad.push(format!("{at}: `{key}:` names no `type:`"));
        }
        let defect = &leg["defect"];
        if let Some(why) = defect.as_str()
            && !(why.contains("ADR-") && why.contains("step"))
        {
            bad.push(format!(
                "{at}: {key}.defect must name the ADR and the step that fixes it"
            ));
        }
        let marked = !r["known_defect"].is_null() || !defect.is_null();
        match (marked, leg["today"].is_null()) {
            (true, true) if !leg.is_null() => bad.push(format!(
                "{at}: a marked row with a {name} type needs `{key}.today:`"
            )),
            (false, false) => bad.push(format!("{at}: `{key}.today:` belongs beside a marker")),
            _ => {}
        }
        if !leg["defect_samples"].is_null() && defect.is_null() {
            bad.push(format!(
                "{at}: `{key}.defect_samples:` belongs beside `{key}.defect:`"
            ));
        }
    }
    bad
}

/// Every marked row of `doc` as `KNOWN_DEFECTS` spells it.
fn marked(doc: &Value) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for e in keys(doc, "engines") {
        for (n, r) in rows(doc, &e) {
            if !r["known_defect"].is_null() {
                out.insert(format!("{e}:{n}"));
            }
            for (key, name) in LEGS {
                if !r[key]["defect"].is_null() {
                    out.insert(format!("{e}:{n} ({name})"));
                }
            }
        }
    }
    out
}

/// Every marker of `doc` that `KNOWN_DEFECTS` does not name, and every name with no marker left.
fn known_defect_violations(doc: &Value) -> Vec<String> {
    let named: BTreeSet<String> = KNOWN_DEFECTS.iter().map(|s| s.to_string()).collect();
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

#[test]
fn known_defect_rows_only_shrink() {
    let bad = known_defect_violations(&ledger());
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}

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

#[test]
fn a_known_defect_moved_to_another_row_is_refused() {
    let mut doc = ledger();
    let marker = row_mut(&mut doc, "postgres", "INET")
        .remove("known_defect")
        .unwrap();
    row_mut(&mut doc, "mysql", "DATETIME(6)").insert("known_defect".into(), marker);
    assert_eq!(
        known_defect_violations(&doc),
        [
            "mysql:DATETIME(6): a new known defect, blessed into the ledger instead of fixed",
            "postgres:INET: fixed, its marker is gone — delete its KNOWN_DEFECTS line"
        ],
        "a marker moved to another row kept the count and went unnoticed"
    );
}

#[test]
fn a_fixed_defect_left_in_known_defects_is_refused() {
    let mut doc = ledger();
    row_mut(&mut doc, "postgres", "INET")
        .remove("known_defect")
        .unwrap();
    assert_eq!(
        known_defect_violations(&doc),
        ["postgres:INET: fixed, its marker is gone — delete its KNOWN_DEFECTS line"]
    );
}

#[test]
fn a_known_defect_without_today_delivery_is_refused() {
    let mut doc = ledger();
    row_mut(&mut doc, "postgres", "INET")
        .remove("today_delivery")
        .unwrap();
    row_mut(&mut doc, "postgres", "CIDR")
        .get_mut("clickhouse")
        .and_then(Value::as_mapping_mut)
        .unwrap()
        .remove("today")
        .unwrap();
    let bad = row_violations(&doc);
    for want in ["needs `today_delivery:`", "needs `clickhouse.today:`"] {
        assert!(bad.iter().any(|b| b.contains(want)), "{want}: {bad:?}");
    }
}

/// The leg map `leg` of `engine`'s row `native`, for a test to edit.
fn leg_mut<'a>(
    doc: &'a mut Value,
    engine: &str,
    native: &str,
    leg: &str,
) -> &'a mut serde_yaml_ng::Mapping {
    row_mut(doc, engine, native)
        .get_mut(leg)
        .and_then(Value::as_mapping_mut)
        .unwrap_or_else(|| panic!("no {engine} row {native} leg {leg}"))
}

#[test]
fn a_warehouse_type_the_resolver_does_not_build_is_refused() {
    for (engine, native, leg) in [
        ("mssql", "BIGINT", "bigquery"),
        ("postgres", "TEXT", "snowflake"),
        ("mysql", "VARCHAR(200)", "clickhouse"),
        ("oracle", "NUMBER(18)", "clickhouse"),
    ] {
        let mut doc = ledger();
        leg_mut(&mut doc, engine, native, leg).insert("type".into(), "BLOB".into());
        let bad = leg_violations(&doc);
        let at = format!("engines.{engine}.rows[{native}].{leg}.type: `BLOB`");
        assert!(bad.iter().any(|b| b.starts_with(&at)), "{at}: {bad:?}");
    }
}

#[test]
fn a_delivering_row_without_a_warehouse_leg_is_refused() {
    for (engine, native, leg, name) in [
        ("mysql", "VARCHAR(200)", "snowflake", "Snowflake"),
        ("oracle", "NUMBER(18)", "clickhouse", "ClickHouse"),
        ("postgres", "NUMERIC", "bigquery", "BigQuery"),
    ] {
        let mut doc = ledger();
        row_mut(&mut doc, engine, native).remove(leg).unwrap();
        let bad = leg_violations(&doc);
        let want = format!(
            "engines.{engine}.rows[{native}].{leg}: a delivering row names its {name} type"
        );
        assert!(bad.iter().any(|b| b.starts_with(&want)), "{want}: {bad:?}");
    }
}

#[test]
fn a_leg_today_the_resolver_does_not_build_is_refused() {
    let mut doc = ledger();
    leg_mut(&mut doc, "postgres", "CIDR", "bigquery").insert("today".into(), "INT64".into());
    leg_mut(&mut doc, "postgres", "INET", "snowflake")
        .remove("today")
        .unwrap();
    let bad = leg_violations(&doc);
    for want in [
        "engines.postgres.rows[CIDR].bigquery.today: `INT64`, `rivet load` builds `STRING`",
        "engines.postgres.rows[INET].snowflake.today: missing, `rivet load` builds `TEXT`",
    ] {
        assert!(bad.iter().any(|b| b == want), "{want}: {bad:?}");
    }
}

#[test]
fn a_leg_today_without_a_marker_or_an_unknown_leg_field_is_refused() {
    let mut doc = ledger();
    let leg = leg_mut(&mut doc, "mssql", "BIGINT", "bigquery");
    leg.insert("today".into(), "INT64".into());
    leg.insert("note".into(), "x".into());
    let bad = row_violations(&doc);
    for want in [
        "`bigquery.today:` belongs beside a marker",
        "`bigquery.note:` is not a BigQuery field",
    ] {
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

/// The ledger with a synthetic defect leg on postgres NUMERIC(38,38) snowflake, the fixture the leg-defect tests edit.
fn ledger_with_leg_defect() -> Value {
    let mut doc = ledger();
    leg_mut(&mut doc, "postgres", "NUMERIC(38,38)", "snowflake").insert(
        "defect".into(),
        "2026-11-29: synthetic leg-defect fixture for the guard tests".into(),
    );
    doc
}

#[test]
fn a_leg_defect_names_what_the_resolver_builds_today_and_a_different_target() {
    let mut doc = ledger_with_leg_defect();
    let leg = leg_mut(&mut doc, "postgres", "NUMERIC(38,38)", "snowflake");
    leg.insert("today".into(), "NUMBER(38,0)".into());
    let bad = leg_violations(&doc);
    let want = "engines.postgres.rows[NUMERIC(38,38)].snowflake.today: `NUMBER(38,0)`, `rivet load` builds `refuse:RIVET_LOAD_COLUMN_TYPE_UNSUPPORTED`";
    assert!(bad.iter().any(|b| b == want), "{bad:?}");
    let leg = leg_mut(&mut doc, "postgres", "NUMERIC(38,38)", "snowflake");
    leg.insert(
        "today".into(),
        "refuse:RIVET_LOAD_COLUMN_TYPE_UNSUPPORTED".into(),
    );
    leg.insert(
        "type".into(),
        "refuse:RIVET_LOAD_COLUMN_TYPE_UNSUPPORTED".into(),
    );
    let bad = leg_violations(&doc);
    assert!(
        bad.iter().any(|b| b.contains("the target must differ")),
        "{bad:?}"
    );
}

#[test]
fn a_leg_defect_target_off_the_registry_and_the_rows_own_delivery_is_refused() {
    for target in [
        "refuse:RIVET_NO_SUCH_CODE",
        "refuse:RIVET_CONFIG_NO_EXPORTS",
        "refuse:RIVET_LOAD_WAREHOUSE_REJECTED",
        "refuse:",
        "NUMBER(38,99)",
        "garbage",
        "BOOLEAN",
        "TEXT",
        "VARIANT",
        "FLOAT",
        "NUMBER(38,0)",
    ] {
        let mut doc = ledger_with_leg_defect();
        let leg = leg_mut(&mut doc, "postgres", "NUMERIC(38,38)", "snowflake");
        leg.insert("type".into(), target.into());
        let bad = leg_violations(&doc);
        assert!(
            bad.iter().any(|b| b.contains(&format!(
                ".snowflake.type: `{target}` is neither the resolver's registered refusal"
            ))),
            "{target}: {bad:?}"
        );
    }
    let bad = leg_violations(&ledger());
    assert!(
        !bad.iter().any(|b| b.contains("is neither the resolver's")),
        "the ledger's own refusal leg: {bad:?}"
    );
    let mut doc = ledger_with_leg_defect();
    let row = row_mut(&mut doc, "postgres", "NUMERIC(38,38)");
    row.insert("today_delivery".into(), "Float64".into());
    let leg = leg_mut(&mut doc, "postgres", "NUMERIC(38,38)", "snowflake");
    leg.insert("today".into(), "FLOAT".into());
    leg.insert(
        "type".into(),
        "refuse:RIVET_LOAD_COLUMN_TYPE_UNSUPPORTED".into(),
    );
    let bad = leg_violations(&doc);
    assert!(
        !bad.iter().any(|b| b.contains("is neither the resolver's")),
        "{bad:?}"
    );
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
    let mut doc = ledger();
    row_mut(&mut doc, "postgres", "INET")
        .remove("known_defect")
        .unwrap();
    assert_eq!(
        fidelity_violations(&doc, &fidelity()),
        [format!(
            "postgres:INET: {FIDELITY} names a known_defect the ledger does not mark"
        )]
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
fn an_undated_or_stray_cdc_caveat_is_refused() {
    let mut doc = ledger();
    let named =
        "2026-11-30: a delete delivers NULL (known_red 'no_silent_null_cdc[mssql]: SILENT_NULL')";
    row_mut(&mut doc, "mssql", "TEXT").insert(
        "cdc_caveat".into(),
        "no date (known_red 'no_silent_null_cdc[mssql]: SILENT_NULL')".into(),
    );
    row_mut(&mut doc, "mssql", "NTEXT").insert("cdc_caveat".into(), named.into());
    row_mut(&mut doc, "mssql", "CHAR(10)").insert(
        "cdc_caveat".into(),
        "2026-11-30: dated, names no ledger entry".into(),
    );
    row_mut(&mut doc, "mssql", "VARCHAR(20)").insert(
        "cdc_caveat".into(),
        "2026-11-30: gone (known_red 'no_silent_null_cdc[mssql]: NO_SUCH_CLASS')".into(),
    );
    let near = |key: &str| format!("2026-11-30: a delete delivers NULL (known_red '{key}')");
    for (native, key) in [
        ("BIGINT", "no_silent_null_cdc[mssql]: SILENT"),
        ("DECIMAL(18,4)", "no_silent_null_cdc[e]: CHECK_RUN_SPLIT"),
        ("BIT", "no_silent_null_cdc[mssql]: CHECK_RUN_SPLIT"),
        ("VARCHAR(50)", "no_silent_null_load[mssql]: CHECK_RUN_SPLIT"),
        ("NVARCHAR(50)", "no"),
    ] {
        row_mut(&mut doc, "mssql", native).insert("cdc_caveat".into(), near(key).into());
    }
    row_mut(&mut doc, "mysql", "VARCHAR(200)").insert("cdc_caveat".into(), named.into());
    row_mut(&mut doc, "mysql", "VARCHAR(20)").insert(
        "cdc_caveat".into(),
        near("no_silent_null_cdc[mysql]: SILENT_NULL").into(),
    );
    let matrix_only = row_mut(&mut doc, "mysql", "FLOAT");
    matrix_only.remove("delivery");
    matrix_only.remove("cdc");
    matrix_only.insert("cdc_caveat".into(), named.into());
    let gone = row_mut(&mut doc, "mssql", "IMAGE");
    gone.insert(
        "cdc".into(),
        "refuse:RIVET_SOURCE_VALUE_UNREPRESENTABLE".into(),
    );
    gone.insert("cdc_reason".into(), "2026-11-30: refused".into());
    gone.insert("cdc_caveat".into(), named.into());
    let bad = row_violations(&doc);
    for (row, want) in [
        ("TEXT", true),
        ("IMAGE", true),
        ("NTEXT", false),
        ("CHAR(10)", true),
        ("VARCHAR(20)", true),
        ("FLOAT", true),
        ("BIGINT", true),
        ("DECIMAL(18,4)", true),
        ("BIT", true),
        ("VARCHAR(50)", true),
        ("NVARCHAR(50)", true),
    ] {
        assert_eq!(
            bad.iter()
                .any(|b| b.contains(&format!("rows[{row}]")) && b.contains("cdc_caveat")),
            want,
            "{row}: {bad:?}"
        );
    }
    assert!(
        bad.iter()
            .any(|b| b.starts_with("engines.mysql.rows[VARCHAR(200)]") && b.contains("cdc_caveat")),
        "an mssql caveat on a mysql row: {bad:?}"
    );
    assert!(
        bad.iter()
            .any(|b| b.starts_with("engines.mysql.rows[VARCHAR(20)]") && b.contains("cdc_caveat")),
        "a class of this engine the ledger holds no exact entry for: {bad:?}"
    );
}

#[test]
fn an_undated_or_stray_live_unverified_reason_is_refused() {
    let mut doc = ledger();
    row_mut(&mut doc, "mysql", "TINYINT(1) UNSIGNED")
        .insert("live_unverified".into(), "no date".into());
    row_mut(&mut doc, "mysql", "BIGINT").insert(
        "live_unverified".into(),
        "2026-11-29: stray is fine on a delivering row".into(),
    );
    let stray = row_mut(&mut doc, "mysql", "SMALLINT");
    stray.remove("delivery");
    stray.insert(
        "live_unverified".into(),
        "2026-11-29: a row that delivers nothing".into(),
    );
    let bad = row_violations(&doc);
    assert!(
        bad.iter()
            .any(|b| b.contains("rows[TINYINT(1) UNSIGNED]") && b.contains("live_unverified")),
        "{bad:?}"
    );
    assert!(
        bad.iter()
            .any(|b| b.contains("rows[SMALLINT]") && b.contains("live_unverified")),
        "{bad:?}"
    );
    assert!(
        !bad.iter()
            .any(|b| b.contains("rows[BIGINT]") && b.contains("live_unverified")),
        "{bad:?}"
    );
}

#[test]
fn exactly_one_row_of_the_ledger_opts_out_of_the_live_cdc_parity() {
    let doc = ledger();
    let mut opted = Vec::new();
    for engine in ["postgres", "mysql", "mssql", "oracle", "mongo"] {
        for (native, r) in rows(&doc, engine) {
            if !r["live_unverified"].is_null() {
                opted.push(format!("{engine} {native}"));
            }
        }
    }
    assert_eq!(
        opted,
        ["mysql TINYINT(1) UNSIGNED"],
        "`live_unverified:` leaves a row out of live_cdc_type_parity: a new one is a reviewed decision, raise this pin with it"
    );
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
