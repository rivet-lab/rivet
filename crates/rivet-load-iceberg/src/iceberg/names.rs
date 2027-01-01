//! The names the files of a table hold each of its columns under, which are found by the column's id.

use anyhow::{OrCode as _, Result};
use arrow::datatypes::Field;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use serde::{Deserialize, Serialize};

use crate::error::codes;
use crate::iceberg::metadata::TableMetadata;
use crate::iceberg::schema::{Column, Type, one_name};

/// The table property that gives files without field ids the ids of their columns.
pub(crate) const NAME_MAPPING: &str = "schema.name-mapping.default";

/// The columns of a change file the table does not have, under ids no column gets; DuckDB reads every column of a file as NULL when one of them has no id here.
const NOT_IN_THE_TABLE: [(i32, &str); 3] = [
    (2_147_483_401, "__op"),
    (2_147_483_402, "__pos"),
    (2_147_483_403, "__seq"),
];

/// An entry of the name mapping.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct Named {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    field_id: Option<i32>,
    names: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    fields: Vec<Named>,
}

/// Every name a file of the table may hold a column under, each given to one id.
#[derive(Debug, Clone, Default)]
pub(crate) struct Names(Vec<Named>);

/// The entries under a column of type `ty`.
fn nested(ty: &Type) -> Vec<Named> {
    match ty {
        Type::Primitive(_) => Vec::new(),
        Type::List(l) => vec![Named {
            field_id: Some(l.element_id),
            names: vec!["element".to_string(), "item".to_string()],
            fields: Vec::new(),
        }],
    }
}

/// The id the file's own metadata gives `field`.
fn own_id(field: &Field) -> Option<i32> {
    field
        .metadata()
        .get(PARQUET_FIELD_ID_META_KEY)?
        .parse()
        .ok()
}

impl Names {
    /// The names of `table` as it stands.
    pub(crate) fn of(table: &TableMetadata) -> Result<Self> {
        let now = table.current_schema().map_or(&[][..], |s| &s.fields);
        Self::with(now, &[], table)
    }

    /// The names of `table` once its columns are `now` and its new files hold `new`: a name goes to the column that has it now, then to the one it had in the new files, in the mapping and in the earlier schemas.
    pub(crate) fn with(now: &[Column], new: &[Column], table: &TableMetadata) -> Result<Self> {
        let entry = |c: &Column| Named {
            field_id: Some(c.id),
            names: vec![c.name.clone()],
            fields: nested(&c.ty),
        };
        let mut names = Names(now.iter().map(entry).collect());
        for c in new {
            names.give(entry(c));
        }
        let forgets = seeded!("iceberg-forgets-the-names-of-a-column", true, false);
        if let Some(text) = table.properties.get(NAME_MAPPING).filter(|_| !forgets) {
            let held: Vec<Named> =
                serde_json::from_str(text).or_code(&codes::LOAD_MANIFEST_INCONSISTENT)?;
            for entry in held {
                names.give(entry);
            }
        }
        for c in table.schema.schemas.iter().rev().flat_map(|s| &s.fields) {
            if !forgets || now.iter().any(|n| one_name(&n.name, &c.name)) {
                names.give(entry(c));
            }
        }
        for (id, name) in NOT_IN_THE_TABLE {
            names.give(Named {
                field_id: Some(id),
                names: vec![name.to_string()],
                fields: Vec::new(),
            });
        }
        Ok(names)
    }

    /// Add the names of `entry` to those of its id; a name another id has, in any letter case, stays with that one.
    fn give(&mut self, entry: Named) {
        for name in entry.names {
            let has = |e: &Named| e.names.iter().any(|n| one_name(n, &name));
            if self.0.iter().any(|e| e.names.contains(&name)) {
                continue;
            }
            let owner = self.0.iter().position(has);
            let own = || self.0.iter().position(|e| e.field_id == entry.field_id);
            match owner.or_else(own).and_then(|at| self.0.get_mut(at)) {
                Some(e) => e.names.push(name),
                None => self.0.push(Named {
                    field_id: entry.field_id,
                    names: vec![name],
                    fields: entry.fields.clone(),
                }),
            }
        }
    }

    /// The id of the column files hold under `name`.
    pub(crate) fn id_of(&self, name: &str) -> Option<i32> {
        let by = |same: fn(&str, &str) -> bool| {
            let mut all = self.0.iter();
            all.find(|e| e.names.iter().any(|n| same(n, name)))
        };
        by(|a, b| a == b).or_else(|| by(one_name))?.field_id
    }

    /// Whether `field` of a file is the column the table calls `asked`.
    pub(crate) fn is(&self, field: &Field, asked: &str) -> bool {
        let own = own_id(field).or_else(|| self.id_of(field.name()));
        match (own, self.id_of(asked)) {
            (Some(own), Some(asked)) => own == asked,
            (None, _) | (_, None) => one_name(field.name(), asked),
        }
    }

    /// The names as the value of the table's name mapping.
    pub(crate) fn mapping(&self) -> Result<String> {
        serde_json::to_string(&self.0).or_code(&codes::RUN_PART_NOT_WRITTEN)
    }
}

#[cfg(test)]
mod tests;
