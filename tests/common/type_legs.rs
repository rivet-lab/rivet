//! The warehouse legs of the type ledger, derived from the product, and the dated known defects of a leg.

use std::path::Path;

use rivet_core::facade::types::target::ExportTarget;
use rivet_core::facade::types::{
    RivetType, SourceColumn, TargetOutcome, TextForm, TimeUnit, TypeMapping, rivet_type_to_arrow,
};
use serde_yaml_ng::Value;

/// The ledger of dated warehouse-leg defects, keyed by (engine, native type, target).
pub const KNOWN_DEFECTS_LEDGER: &str = "docs/type-known-defects.yaml";

/// The code a warehouse load refuses a column no type exists for.
pub const LOAD_UNMAPPED: &str = "refuse:RIVET_LOAD_COLUMN_TYPE_UNSUPPORTED";

/// The delivery label a ledger row's legs derive from: a `List(Utf8)` whose `items` are `json` is a list of JSON documents.
pub fn leg_delivery(row: &Value, delivery: &str) -> String {
    match (row["items"].as_str(), delivery) {
        (Some("json"), "List(Utf8)") => "List(arrow.json)".to_string(),
        _ => delivery.to_string(),
    }
}

/// The TextForm whose label is `label`.
pub fn text_form(label: &str) -> Option<TextForm> {
    TextForm::ALL.into_iter().find(|f| f.label() == label)
}

/// The type a delivery label names: `arrow.json`/`arrow.uuid` are their kinds, a `List(..)` its element's list, anything else an Arrow display.
pub fn rivet_type_of(d: &str) -> RivetType {
    use arrow_schema::{DataType, TimeUnit as Unit};
    let unit = |u: &Unit| match u {
        Unit::Second => TimeUnit::Second,
        Unit::Millisecond => TimeUnit::Millisecond,
        Unit::Microsecond => TimeUnit::Microsecond,
        Unit::Nanosecond => TimeUnit::Nanosecond,
    };
    if text_form(d).is_some() {
        return RivetType::String;
    }
    match d {
        "arrow.json" => return RivetType::Json,
        "arrow.uuid" => return RivetType::Uuid,
        _ => {}
    }
    if let Some(inner) = d.strip_prefix("List(").and_then(|e| e.strip_suffix(')')) {
        return RivetType::List {
            inner: Box::new(rivet_type_of(inner)),
        };
    }
    let parsed = d
        .parse::<DataType>()
        .unwrap_or_else(|e| panic!("delivery `{d}`: {e}"));
    let t = {
        let other = parsed;
        if let DataType::Boolean = other {
            RivetType::Bool
        } else if let DataType::Int16 = other {
            RivetType::Int16
        } else if let DataType::Int32 = other {
            RivetType::Int32
        } else if let DataType::Int64 = other {
            RivetType::Int64
        } else if let DataType::UInt64 = other {
            RivetType::UInt64
        } else if let DataType::Float32 = other {
            RivetType::Float32
        } else if let DataType::Float64 = other {
            RivetType::Float64
        } else if let DataType::Decimal128(precision, scale)
        | DataType::Decimal256(precision, scale) = other
        {
            RivetType::Decimal { precision, scale }
        } else if let DataType::Date32 = other {
            RivetType::Date
        } else if let DataType::Time64(u) = other {
            RivetType::Time { unit: unit(&u) }
        } else if let DataType::Timestamp(u, tz) = other {
            RivetType::Timestamp {
                unit: unit(&u),
                timezone: tz.map(|z| z.to_string()),
            }
        } else if let DataType::Utf8 = other {
            RivetType::String
        } else if let DataType::Binary = other {
            RivetType::Binary
        } else {
            panic!("delivery `{d}` ({other}) has no RivetType")
        }
    };
    assert_eq!(
        rivet_type_to_arrow(&t).map(|a| a.to_string()).as_deref(),
        Some(d),
        "delivery `{d}` does not round-trip through RivetType"
    );
    t
}

/// The mapping the engine's mapper produces for `native` delivered as the label `d`.
pub fn mapping_of(native: &str, d: &str) -> TypeMapping {
    let column = SourceColumn::simple("c", native, true);
    match text_form(d) {
        Some(form) => TypeMapping::from_source(&column, RivetType::String).with_text(form),
        None => TypeMapping::from_source(&column, rivet_type_of(d)),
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

/// The outcome of `native` delivered as `d` in `target`, and the column type `rivet load` builds there as the warehouse spells it.
pub fn derived_leg(native: &str, d: &str, target: ExportTarget) -> (TargetOutcome, String) {
    let delivered = mapping_of(native, d).deliver_to(target);
    let built = match (delivered.outcome, target) {
        (TargetOutcome::Refused, _) => LOAD_UNMAPPED.to_string(),
        (_, ExportTarget::ClickHouse) => {
            let t = canonical_decimal64(&delivered.spec.target_type.to_string())
                .replace("JSON", "String");
            if t.starts_with("Array(") {
                t
            } else {
                format!("Nullable({t})")
            }
        }
        (
            _,
            ExportTarget::BigQuery
            | ExportTarget::Snowflake
            | ExportTarget::DuckDb
            | ExportTarget::Iceberg,
        ) => {
            delivered.spec.target_type.to_string()
        }
    };
    (delivered.outcome, built)
}

/// The derived leg of a delivering ledger row in `target`: its declared delivery, and `today_delivery` beside a marker.
pub fn row_leg(row: &Value, target: ExportTarget) -> Option<(TargetOutcome, String)> {
    let native = row["native_type"].as_str()?;
    let d = leg_delivery(row, row["delivery"].as_str()?);
    Some(derived_leg(native, &d, target))
}

/// What `rivet load` builds today for a delivering row in `target`, from `today_delivery` when the row is marked.
pub fn row_leg_today(row: &Value, target: ExportTarget) -> Option<String> {
    let native = row["native_type"].as_str()?;
    let d = leg_delivery(row, row["today_delivery"].as_str()?);
    Some(derived_leg(native, &d, target).1)
}

/// One dated known defect of a warehouse leg.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LegDefect {
    pub engine: String,
    pub native_type: String,
    pub target: String,
    pub ideal: String,
    pub since: String,
    pub reason: String,
    pub defect_samples: Vec<String>,
}

/// The dated leg-defect ledger parsed from the repo root.
pub fn known_defects_doc() -> Value {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(KNOWN_DEFECTS_LEDGER);
    let text = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("read {KNOWN_DEFECTS_LEDGER}: {e}"));
    serde_yaml_ng::from_str(&text).unwrap_or_else(|e| panic!("parse {KNOWN_DEFECTS_LEDGER}: {e}"))
}

/// Every entry of a leg-defect ledger document.
pub fn leg_defects(doc: &Value) -> Vec<LegDefect> {
    let s = |v: &Value| v.as_str().unwrap_or("").to_string();
    doc["defects"]
        .as_sequence()
        .unwrap_or_else(|| panic!("{KNOWN_DEFECTS_LEDGER}: `defects:` must be a list"))
        .iter()
        .map(|e| LegDefect {
            engine: s(&e["engine"]),
            native_type: s(&e["native_type"]),
            target: s(&e["target"]),
            ideal: s(&e["ideal"]),
            since: s(&e["since"]),
            reason: s(&e["reason"]),
            defect_samples: e["defect_samples"]
                .as_sequence()
                .into_iter()
                .flatten()
                .map(s)
                .collect(),
        })
        .collect()
}

/// The known defect of `engine`'s `native` row in `target`, if the ledger names one.
pub fn leg_defect(engine: &str, native: &str, target: ExportTarget) -> Option<LegDefect> {
    leg_defects(&known_defects_doc())
        .into_iter()
        .find(|d| d.engine == engine && d.native_type == native && d.target == target.label())
}
