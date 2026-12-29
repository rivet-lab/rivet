//! The strategy an export is given, as the catalog replay reads it.

use crate::init::{TableInfo, TableStrategy};
use crate::scalar::to_i64;

/// Whether a `chunked` export of `info` has no key to page by, given whether keyset's `table:` form is available.
pub(crate) fn chunk_key_missing(info: &TableInfo, keyset_form: bool) -> bool {
    info.best_chunk_column().is_none() && !(keyset_form && info.keysettable_pk_column().is_some())
}

/// What the scaffold DECIDED for a table, as data rather than as YAML text.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct DecidedStrategy {
    pub mode: String,
    /// Finer than `mode:` — both keyset and range are `mode: chunked`.
    pub kind: &'static str,
    pub key_column: Option<String>,
    pub chunk_size: Option<i64>,
}

pub(crate) fn decided_strategy(
    info: &crate::init::TableInfo,
    mode_override: Option<&str>,
    keyset_form: bool,
) -> DecidedStrategy {
    let mode = mode_override
        .map(str::to_string)
        .unwrap_or_else(|| info.suggest_mode().to_string());
    let mode = if mode == "chunked" && chunk_key_missing(info, keyset_form) {
        "full".to_string()
    } else {
        mode
    };
    match mode.as_str() {
        "chunked" => {
            let size = to_i64(info.suggest_chunk_size());
            if let Some(pk) = info.keysettable_pk_column().filter(|_| keyset_form) {
                DecidedStrategy {
                    mode,
                    kind: "keyset",
                    key_column: Some(pk.to_string()),
                    chunk_size: Some(size),
                }
            } else {
                DecidedStrategy {
                    mode,
                    kind: "range",
                    key_column: info.best_chunk_column().map(str::to_string),
                    chunk_size: Some(size),
                }
            }
        }
        "incremental" => DecidedStrategy {
            kind: "incremental",
            key_column: info.chosen_cursor_column(),
            chunk_size: None,
            mode,
        },
        _ => DecidedStrategy {
            kind: "full",
            key_column: None,
            chunk_size: None,
            mode,
        },
    }
}

#[cfg(test)]
mod tests {
    use crate::init::yaml_scaffold::generate_config;
    use crate::init::yaml_scaffold::strategy::decided_strategy;
    use crate::init::yaml_scaffold::test_support::{col, make_table};

    #[test]
    fn incremental_cursor_matches_between_yaml_and_snapshot() {
        let info = make_table(vec![
            col("id", "bigint"),
            col("created_at", "timestamp"),
            col("updated_at", "timestamp"),
        ]);
        let yaml = generate_config(
            &info,
            "postgresql://localhost/db",
            &crate::init::SourceProvenance::Inline,
            &Default::default(),
            Some("incremental"),
            None,
        )
        .expect("scaffold");
        let snap_col = decided_strategy(&info, Some("incremental"), true).key_column;
        let rendered = yaml
            .lines()
            .find_map(|l| l.trim().strip_prefix("cursor_column:"))
            .map(|c| c.trim().to_string());
        assert_eq!(
            rendered, snap_col,
            "YAML cursor and snapshot key_column must be the SAME picker"
        );
        assert_eq!(rendered.as_deref(), Some("updated_at"));

        let bare = make_table(vec![col("id", "bigint"), col("name", "text")]);
        let yaml2 = generate_config(
            &bare,
            "postgresql://localhost/db",
            &crate::init::SourceProvenance::Inline,
            &Default::default(),
            Some("incremental"),
            None,
        )
        .expect("scaffold");
        assert!(
            !yaml2
                .lines()
                .any(|l| l.trim().starts_with("cursor_column:")),
            "no timestamp ⇒ no phantom cursor_column, just a REVIEW note:\n{yaml2}"
        );
        assert_eq!(
            decided_strategy(&bare, Some("incremental"), true).key_column,
            None
        );
    }
}
