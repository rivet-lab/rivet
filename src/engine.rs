//! The one engine identity: every layer names a source engine by [`SourceType`].

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Declares a unit-variant enum written out as usual and gives it `ALL`, its variants in declaration order; `test_only` first gives `ALL` to test builds alone, for an enum no product code iterates.
macro_rules! enum_with_all {
    (@all [$(#[$gate:meta])*] $(# $meta:tt)* $vis:vis enum $name:ident { $($(# $vmeta:tt)* $variant:ident),+ $(,)? }) => {
        impl $name {
            /// Every variant, in declaration order.
            $(#[$gate])*
            pub const ALL: [$name; [$(stringify!($variant)),+].len()] = [$($name::$variant),+];
        }
    };
    (test_only $($declaration:tt)*) => {
        $($declaration)*
        $crate::engine::enum_with_all!(@all [#[cfg(test)]] $($declaration)*);
    };
    ($($declaration:tt)*) => {
        $($declaration)*
        $crate::engine::enum_with_all!(@all [] $($declaration)*);
    };
}
pub(crate) use enum_with_all;

/// Declares an enum with data-carrying variants written out as usual and gives it `VARIANT_NAMES`, the variant names in declaration order; the list is read from the declaration, so a variant cannot be left out of it.
macro_rules! enum_with_variant_names {
    (@names $(# $meta:tt)* $vis:vis enum $name:ident { $($(# $vmeta:tt)* $variant:ident $({ $($field:tt)* })?),+ $(,)? }) => {
        impl $name {
            /// Every variant's name, in declaration order.
            pub const VARIANT_NAMES: [&'static str; [$(stringify!($variant)),+].len()] = [$(stringify!($variant)),+];
        }
    };
    ($($declaration:tt)*) => {
        $($declaration)*
        $crate::engine::enum_with_variant_names!(@names $($declaration)*);
    };
}
pub(crate) use enum_with_variant_names;

enum_with_all! {
#[derive(Debug, Deserialize, Serialize, JsonSchema, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum SourceType {
    Postgres,
    Mysql,
    Mssql,
    /// Oracle Database 19c+, read through Oracle's pure-Rust thin driver.
    Oracle,
    /// Document store. Unlike the three SQL engines, MongoDB has no SQL, no
    /// fixed per-collection schema, and no `information_schema` — so the
    /// SQL-shaped read seam (chunked/keyset planning, incremental predicate
    /// building, catalog introspection) does not apply. The OSS source is the
    /// JSON-blob model: each document exports as `_id` + a `document` JSON
    /// column, typing punted downstream. Change streams (CDC) map onto the
    /// canonical `ChangeStream` seam separately.
    Mongo,
}
}

impl SourceType {
    /// Whether this engine speaks SQL (the relational read seam.
    pub fn is_sql(self) -> bool {
        !matches!(self, SourceType::Mongo)
    }

    /// The engine as `export_metrics.source_type` records it (`postgres`, `mysql`, `mssql`, `mongo`).
    pub fn ledger_label(self) -> String {
        self.label().to_string()
    }

    /// Stable lowercase engine label for metrics, run records and hints.
    pub const fn label(self) -> &'static str {
        match self {
            SourceType::Postgres => "postgres",
            SourceType::Mysql => "mysql",
            SourceType::Mssql => "mssql",
            SourceType::Oracle => "oracle",
            SourceType::Mongo => "mongo",
        }
    }

    /// The engine's name inside a persisted source key; fixed forever, whatever a variant or a label is later called.
    pub(crate) fn key_name(self) -> &'static str {
        match self {
            SourceType::Postgres => "postgres",
            SourceType::Mysql => "mysql",
            SourceType::Mssql => "mssql",
            SourceType::Oracle => "oracle",
            SourceType::Mongo => "mongo",
        }
    }

    /// The engine a persisted source key names, or `None` for a name no engine has.
    pub(crate) fn from_key_name(name: &str) -> Option<SourceType> {
        Self::ALL.into_iter().find(|e| e.key_name() == name)
    }

    /// The engine a URL's scheme names (case-insensitive), or `None` for a scheme rivet does not read.
    pub fn from_url_scheme(url: &str) -> Option<SourceType> {
        let (scheme, _) = url.split_once("://")?;
        match scheme.to_ascii_lowercase().as_str() {
            "postgres" | "postgresql" => Some(SourceType::Postgres),
            "mysql" => Some(SourceType::Mysql),
            "sqlserver" | "mssql" => Some(SourceType::Mssql),
            "mongodb" | "mongodb+srv" => Some(SourceType::Mongo),
            "oracle" => Some(SourceType::Oracle),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::SourceType;

    #[test]
    fn an_engine_is_named_in_a_persisted_key_by_its_fixed_spelling() {
        for (engine, name) in [
            (SourceType::Postgres, "postgres"),
            (SourceType::Mysql, "mysql"),
            (SourceType::Mssql, "mssql"),
            (SourceType::Oracle, "oracle"),
            (SourceType::Mongo, "mongo"),
        ] {
            assert_eq!(engine.key_name(), name);
            assert_eq!(SourceType::from_key_name(name), Some(engine));
        }
        for not_a_name in [
            "",
            "Postgres",
            "POSTGRES",
            "postgresql",
            "sqlserver",
            "mongodb",
        ] {
            assert_eq!(SourceType::from_key_name(not_a_name), None, "{not_a_name}");
        }
    }

    fn declared_variant_names(v: &serde_json::Value, out: &mut std::collections::BTreeSet<String>) {
        #[expect(clippy::wildcard_enum_match_arm)]
        match v {
            serde_json::Value::Object(m) => {
                for (k, x) in m {
                    match (k.as_str(), x) {
                        ("const", serde_json::Value::String(n)) => {
                            out.insert(n.clone());
                        }
                        ("enum", serde_json::Value::Array(a)) => {
                            out.extend(a.iter().filter_map(|n| n.as_str().map(str::to_string)));
                        }
                        _ => declared_variant_names(x, out),
                    }
                }
            }
            serde_json::Value::Array(a) => a.iter().for_each(|x| declared_variant_names(x, out)),
            _ => {}
        }
    }

    #[test]
    fn all_lists_every_variant_the_type_declares_once_each() {
        let mut declared = std::collections::BTreeSet::new();
        declared_variant_names(
            &serde_json::to_value(schemars::schema_for!(SourceType)).unwrap(),
            &mut declared,
        );
        let listed: Vec<String> = SourceType::ALL
            .iter()
            .map(|e| {
                serde_json::to_value(e)
                    .unwrap()
                    .as_str()
                    .unwrap()
                    .to_string()
            })
            .collect();
        assert_eq!(listed.len(), declared.len(), "{listed:?}");
        assert_eq!(
            listed
                .iter()
                .cloned()
                .collect::<std::collections::BTreeSet<_>>(),
            declared
        );
        for engine in SourceType::ALL {
            assert_eq!(SourceType::from_key_name(engine.key_name()), Some(engine));
        }
    }
}
