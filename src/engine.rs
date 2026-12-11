//! The one engine identity: every layer names a source engine by [`SourceType`].

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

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

const _: () = {
    let _ = SourceType::ALL;
};

impl SourceType {
    /// Whether this engine speaks SQL (the relational read seam.
    pub fn is_sql(self) -> bool {
        !matches!(self, SourceType::Mongo)
    }

    /// Whether an export in `mode` can run on this engine: a SQL engine takes every mode, a document store only `full` and `cdc`.
    pub fn supports_mode(self, mode: crate::config::ExportMode) -> bool {
        use crate::config::ExportMode::{Cdc, Chunked, Full, Incremental, TimeWindow};
        match mode {
            Full | Cdc => true,
            Incremental | Chunked | TimeWindow => self.is_sql(),
        }
    }

    /// Why this engine cannot run an export in `mode`, or `None` when it can: the one refusal text every site shares.
    pub fn mode_refusal(self, mode: crate::config::ExportMode) -> Option<String> {
        if self.supports_mode(mode) {
            return None;
        }
        Some(self.refusal_text(mode.as_str()))
    }

    /// `mode_refusal` for a `mode:` spelling read from text: a spelling no mode has is refused by a non-SQL engine, left to later checks on a SQL one.
    pub fn mode_label_refusal(self, label: &str) -> Option<String> {
        match crate::config::ExportMode::from_label(label) {
            Some(mode) => self.mode_refusal(mode),
            None if self.is_sql() => None,
            None => Some(self.refusal_text(label)),
        }
    }

    /// The refusal sentence of a document store asked for `got`: the modes it runs, the spelling asked for and why the rest are absent.
    fn refusal_text(self, got: &str) -> String {
        format!(
            "source type '{self:?}' supports `mode: full` (batch) and `mode: cdc` (change streams) \
             (got `mode: {got}`). MongoDB has no SQL, so chunked / incremental / keyset / \
             time-window are not available; every document exports as `_id` + a `document` JSON \
             column."
        )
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

    /// Every engine in declaration order; a variant added without a slot here fails to compile.
    pub const ALL: [SourceType; 5] = {
        const fn slot(s: SourceType) -> usize {
            match s {
                SourceType::Postgres => 0,
                SourceType::Mysql => 1,
                SourceType::Mssql => 2,
                SourceType::Oracle => 3,
                SourceType::Mongo => 4,
            }
        }
        let all = [
            SourceType::Postgres,
            SourceType::Mysql,
            SourceType::Mssql,
            SourceType::Oracle,
            SourceType::Mongo,
        ];
        let mut i = 0;
        while i < all.len() {
            assert!(slot(all[i]) == i);
            i += 1;
        }
        all
    };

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
