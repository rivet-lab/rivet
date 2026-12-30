//! The Arrow schema of a result set, built column by column alike for every SQL engine.

use arrow::datatypes::{DataType, Field, Schema};

use crate::error::Result;
use crate::source::{refuse_unbuildable_override, unsafe_mapping_refusal};
use crate::types::{ColumnOverrides, RivetType, TypeMapping, build_arrow_field};

/// The schema so far, and the line of every column rivet has no type for.
#[derive(Default)]
pub struct SchemaBuild {
    fields: Vec<Field>,
    refused: Vec<String>,
}

impl SchemaBuild {
    /// Take the column in and say whether it has a field; `line` words its refusal from the mapping's own reason, when it gives one.
    pub fn take(
        &mut self,
        mapping: &TypeMapping,
        line: impl FnOnce(Option<&str>) -> String,
    ) -> bool {
        let field = build_arrow_field(mapping);
        let taken = field.is_some();
        match field {
            Some(field) => self.fields.push(field),
            None => self.refused.push(line(own_reason(&mapping.rivet_type))),
        }
        taken
    }

    /// The schema, or the refusal of every column without a type under the heading `head` words from their number.
    pub fn finish(self, head: impl FnOnce(usize) -> String) -> Result<Schema> {
        if self.refused.is_empty() {
            return Ok(Schema::new(self.fields));
        }
        let (head, lines) = (head(self.refused.len()), self.refused.join("\n"));
        Err(unsafe_mapping_refusal(format!("{head}:\n{lines}")))
    }
}

/// Why `rivet` has no Arrow type, where the mapping says it.
fn own_reason(rivet: &RivetType) -> Option<&str> {
    if let RivetType::Unsupported { reason, .. } = rivet {
        Some(reason)
    } else {
        None
    }
}

/// Refuse a `columns:` override `engine` has no builder for, asked by building the column with no rows.
pub fn refuse_an_override_without_builder<T>(
    engine: &str,
    mapping: &TypeMapping,
    overrides: &ColumnOverrides,
    build: impl FnOnce(&DataType) -> Result<T>,
) -> Result<()> {
    let column = mapping.column_name.as_str();
    let declared = overrides.contains_key(column);
    let Some(arrow) = mapping.arrow_type.as_ref().filter(|_| declared) else {
        return Ok(());
    };
    let built = build(arrow);
    if seeded!("override-without-builder-internal-stop", false, true) {
        refuse_unbuildable_override(engine, column, &mapping.rivet_type, built)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::source::schema_build::{
        SchemaBuild, own_reason, refuse_an_override_without_builder,
    };
    use crate::types::{ColumnOverrides, RivetType, SourceColumn, TypeMapping};

    /// The mapping of the column `name` as `rivet`.
    fn mapping(name: &str, rivet: RivetType) -> TypeMapping {
        TypeMapping::from_source(&SourceColumn::simple(name, "native", true), rivet)
    }

    /// A type no engine maps.
    fn unsupported() -> RivetType {
        RivetType::Unsupported {
            native_type: "native".into(),
            reason: "its own reason".into(),
        }
    }

    /// Columns with a type make the schema, in their order.
    #[test]
    fn typed_columns_make_the_schema() {
        let mut build = SchemaBuild::default();
        for name in ["b", "a"] {
            assert!(build.take(&mapping(name, RivetType::Int64), |_| "none".into()));
        }
        let schema = build.finish(|_| "none".into()).unwrap();
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, ["b", "a"]);
    }

    /// One refusal names every column without a type, with the mapping's own reason.
    #[test]
    fn every_column_without_a_type_is_named_in_one_refusal() {
        let mut build = SchemaBuild::default();
        assert!(build.take(&mapping("ok", RivetType::Int64), |_| "none".into()));
        for name in ["x", "y"] {
            let line = |why: Option<&str>| format!("{name}: {}", why.unwrap());
            assert!(!build.take(&mapping(name, unsupported()), line));
        }
        let err = build.finish(|n| format!("{n} refused")).unwrap_err();
        assert_eq!(
            err.to_string(),
            "2 refused:\nx: its own reason\ny: its own reason"
        );
        assert_eq!(own_reason(&RivetType::Int64), None);
    }

    /// Only a declared column that has a type is built, and a missing builder is the coded refusal.
    #[test]
    fn only_a_declared_column_is_asked_for_its_builder() {
        let overrides = ColumnOverrides::from([("n".to_string(), RivetType::Int64)]);
        let ask = |m: TypeMapping| {
            let mut asked = false;
            let verdict = refuse_an_override_without_builder("mysql", &m, &overrides, |_| {
                asked = true;
                Err::<(), _>(crate::error::coded(
                    crate::error::codes::INTERNAL_TYPE_BUILDER,
                    "no builder",
                ))
            });
            (asked, verdict.err().and_then(|e| crate::error::code_of(&e)))
        };
        let refused = Some(crate::error::codes::SOURCE_OVERRIDE_WIRE_MISMATCH);
        assert_eq!(ask(mapping("n", RivetType::Int64)), (true, refused));
        assert_eq!(ask(mapping("other", RivetType::Int64)), (false, None));
        assert_eq!(ask(mapping("n", unsupported())), (false, None));
    }
}
