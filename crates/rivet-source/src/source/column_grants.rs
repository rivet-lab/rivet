//! `source.columns_from: grants`, engine-neutral: the row projection, the key-readability check and the denial coding.

use std::collections::HashMap;

use crate::error::Result;
use crate::source::cdc::ReadableColumns;
use crate::sql::dialect::SqlEngine;
use crate::sql::quote_ident;

/// How an engine compares two column names (MySQL folds ASCII case).
pub type NamesMatch = fn(&str, &str) -> bool;

/// `SELECT` of `columns` from `qualifier.table`, every name quoted for `engine`.
pub fn projection_sql(
    engine: SqlEngine,
    qualifier: Option<&str>,
    table: &str,
    columns: &[String],
) -> String {
    let quote = |name: &str| quote_ident(engine, name);
    let cols: Vec<String> = columns.iter().map(|c| quote(c)).collect();
    let rel = match qualifier {
        Some(q) => format!("{}.{}", quote(q), quote(table)),
        None => quote(table),
    };
    format!("SELECT {} FROM {rel}", cols.join(", "))
}

/// The positions in `names` of the columns in `readable`, names compared by `same`.
pub fn kept_positions(names: &[String], readable: &[String], same: NamesMatch) -> Vec<usize> {
    names
        .iter()
        .enumerate()
        .filter(|(_, n)| readable.iter().any(|r| same(r, n)))
        .map(|(i, _)| i)
        .collect()
}

/// A projected update whose images are equal and fully decoded: only a hidden column changed.
pub fn changes_only_hidden<T: PartialEq>(
    projected: bool,
    before: Option<&(Vec<T>, Vec<usize>)>,
    after: Option<&(Vec<T>, Vec<usize>)>,
) -> bool {
    projected
        && matches!((before, after), (Some((b, bb)), Some((a, ab))) if bb.is_empty() && ab.is_empty() && b == a)
}

/// A present image that does not carry one value per column of the table map.
pub fn is_partial<T>(full: usize, row: Option<&(Vec<T>, Vec<usize>)>) -> bool {
    row.is_some_and(|(vals, _)| vals.len() != full)
}

/// `row` cut to `keep`, its undecodable positions renumbered into the cut row.
pub fn project_row<T>((vals, bad): (Vec<T>, Vec<usize>), keep: &[usize]) -> (Vec<T>, Vec<usize>) {
    let bad = keep
        .iter()
        .enumerate()
        .filter(|(_, k)| bad.contains(k))
        .map(|(i, _)| i)
        .collect();
    let mut slots: Vec<Option<T>> = vals.into_iter().map(Some).collect();
    let vals = keep
        .iter()
        .filter_map(|&k| slots.get_mut(k).and_then(Option::take))
        .collect();
    (vals, bad)
}

/// The catalog reads the key-readability check asks of an engine, per configured table.
pub trait KeyCatalog {
    /// The table as the refusal names it (`db.table`).
    fn relation(&self, configured: &str) -> Result<String>;
    /// The primary key of the table in key order; empty for a table without one.
    fn primary_key(&mut self, configured: &str) -> Result<Vec<String>>;
    /// Whether the server's typed verdict refuses the account a read of `column`; any other server answer is `false`.
    fn denies(&mut self, configured: &str, column: &str) -> Result<bool>;
}

/// Refuse a table whose key (its `load.pk` or its primary key) has a column the account may not read.
pub fn require_readable_keys(
    engine: &str,
    catalog: &mut impl KeyCatalog,
    configured: &[String],
    readable: &HashMap<String, ReadableColumns>,
    declared: &HashMap<String, Vec<String>>,
    same: NamesMatch,
) -> Result<()> {
    for cfg in configured {
        let rel = catalog.relation(cfg)?;
        let (key, from) = match declared.get(cfg) {
            Some(k) => (k.clone(), "the `load.pk` of this export"),
            None => (catalog.primary_key(cfg)?, "the primary key"),
        };
        let shown = &readable[cfg].columns;
        for k in key.iter().filter(|k| !shown.iter().any(|c| same(c, k))) {
            if catalog.denies(cfg, k)?
                && seeded!("column-grants-unreadable-key-accepted", false, true)
            {
                crate::rivet_bail!(
                    crate::error::codes::SOURCE_COLUMNS_UNREADABLE,
                    "{engine}: `{rel}`: key column `{k}` ({from}) is not readable under \
                     `columns_from: grants`, so changes to a row could not be told apart; \
                     nothing was read or written. GRANT SELECT on it, or name a readable \
                     unique key in `load.pk`"
                );
            }
        }
    }
    Ok(())
}

/// What differs between the columns of `table` a run delivers and the ones its account may `SELECT` now.
pub(crate) fn grants_difference(table: &str, before: &[String], now: &[String]) -> String {
    let missing = |from: &[String], of: &[String]| -> Vec<String> {
        from.iter()
            .filter(|c| !of.contains(c))
            .map(|c| format!("`{c}`"))
            .collect()
    };
    let mut changes = Vec::new();
    let gained = missing(now, before);
    if !gained.is_empty() {
        changes.push(format!("gained {}", gained.join(", ")));
    }
    let lost = missing(before, now);
    if !lost.is_empty() {
        changes.push(format!("lost {}", lost.join(", ")));
    }
    if changes.is_empty() {
        changes.push("the same columns in another order".to_string());
    }
    format!(
        "the columns this account may SELECT of `{table}` changed ({}): a grant change, or a \
         schema change under a table-level grant",
        changes.join("; ")
    )
}

/// The first configured table whose readable columns now differ from `resolved`, with what differs.
pub fn first_grants_change(
    configured: &[String],
    resolved: &HashMap<String, ReadableColumns>,
    now: &HashMap<String, ReadableColumns>,
) -> Option<String> {
    configured.iter().find_map(|t| {
        let (before, after) = (resolved.get(t), now.get(t));
        if before.map(|c| &c.columns) == after.map(|c| &c.columns) {
            return None;
        }
        Some(grants_difference(
            t,
            before.map(|c| c.columns.as_slice()).unwrap_or(&[]),
            after.map(|c| c.columns.as_slice()).unwrap_or(&[]),
        ))
    })
}

/// The text of the first of `engines` that reads `err` as its server's typed "not yours to read" verdict.
pub(crate) fn denied_by_any(
    engines: &[&'static dyn crate::source::engine_interface::EngineInterface],
    err: &anyhow::Error,
) -> Option<String> {
    engines.iter().find_map(|e| e.column_denied_by_server(err))
}

/// Code an export error under `columns_from: grants`: a refused column is COLUMNS_UNREADABLE for a batch, GRANTS_CHANGED for a stream leg, also under the read's generic SOURCE_QUERY_FAILED.
pub fn code_a_revoked_column(
    err: anyhow::Error,
    export: &str,
    grants: Option<&[&'static dyn crate::source::engine_interface::EngineInterface]>,
    cdc_leg: bool,
) -> anyhow::Error {
    if seeded!(
        "column-grants-revoked-column-uncoded",
        true,
        grants.is_none()
            || crate::error::code_of(&err)
                .is_some_and(|c| c != crate::error::codes::SOURCE_QUERY_FAILED)
    ) {
        return err;
    }
    let Some(said) = grants.and_then(|engines| denied_by_any(engines, &err)) else {
        return err;
    };
    if cdc_leg {
        return crate::error::coded(
            crate::error::codes::SOURCE_CDC_GRANTS_CHANGED,
            format!(
                "export '{export}': the account may no longer SELECT a column this snapshot reads \
                 under `columns_from: grants` (the server said: {said}). The grants changed after \
                 this run read them; the snapshot of this table was not completed and no change \
                 stream was opened. Re-run: the run then reads the columns as they are now"
            ),
        );
    }
    crate::error::coded(
        crate::error::codes::SOURCE_COLUMNS_UNREADABLE,
        format!(
            "export '{export}': the account may no longer SELECT a column this run reads under \
             `columns_from: grants` (the server said: {said}). The grants changed after the plan \
             or the settings named that column; nothing of this run was delivered. Run `rivet plan` \
             again so the plan reads the columns the account may SELECT now, or GRANT SELECT on it"
        ),
    )
}

/// The readable columns of each named table, as the source's own `readable_columns` answers them.
pub fn readable_through_source(
    src: &mut dyn crate::source::Source,
    tables: &[String],
) -> Result<HashMap<String, ReadableColumns>> {
    let mut by_table = HashMap::new();
    for t in tables {
        if let Some(r) = src
            .catalog()
            .readable_columns(crate::sql::TableName::written(t))?
        {
            by_table.insert(t.clone(), r);
        }
    }
    Ok(by_table)
}

#[cfg(test)]
mod tests {
    use crate::error::Result;
    use crate::source::cdc::ReadableColumns;
    use crate::source::column_grants::{
        KeyCatalog, changes_only_hidden, first_grants_change, grants_difference, is_partial,
        kept_positions, project_row, projection_sql, readable_through_source,
        require_readable_keys,
    };
    use crate::sql::dialect::SqlEngine;
    use crate::sql::quote_ident;
    use std::collections::HashMap;

    fn s(v: &[&str]) -> Vec<String> {
        v.iter().map(|x| x.to_string()).collect()
    }

    /// Each table's readable columns are its catalog's answer; a table the catalog leaves unanswered is left out.
    #[test]
    fn the_readable_columns_through_a_source_keep_the_tables_its_catalog_answers() {
        use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};
        let readable = ReadableColumns {
            columns: s(&["id"]),
            select: "SELECT \"id\" FROM \"t\"".into(),
            unreadable: Vec::new(),
        };
        let mut src =
            ScriptedSource::over(ScriptedCatalog::default().readable("t", readable.clone()));
        let got = readable_through_source(&mut src, &s(&["t", "u"])).expect("readable columns");
        assert_eq!(got, HashMap::from([("t".to_string(), readable)]));
    }

    #[test]
    fn an_identifier_is_quoted_for_any_text() {
        assert_eq!(quote_ident(SqlEngine::Mysql, "a`b"), "`a``b`");
        assert_eq!(
            projection_sql(
                SqlEngine::Mysql,
                Some("d b"),
                "t",
                &s(&["id", "x`y", "ім'я"]) // allow-cyrillic
            ),
            "SELECT `id`, `x``y`, `ім'я` FROM `d b`.`t`" // allow-cyrillic
        );
        assert_eq!(
            projection_sql(SqlEngine::Mysql, None, "t", &s(&["id"])),
            "SELECT `id` FROM `t`"
        );
        assert_eq!(
            projection_sql(SqlEngine::Postgres, Some("a\"b"), "t", &s(&["id"])),
            "SELECT \"id\" FROM \"a\"\"b\".\"t\""
        );
    }

    #[test]
    fn a_row_keeps_only_readable_columns_and_their_own_poison() {
        let names = s(&["id", "secret", "Name", "pass"]);
        let keep = kept_positions(&names, &s(&["ID", "name"]), str::eq_ignore_ascii_case);
        assert_eq!(keep, vec![0, 2]);
        assert_eq!(
            kept_positions(&names, &s(&["ID", "name"]), |a, b| a == b),
            Vec::<usize>::new(),
            "the engine's own comparison decides"
        );
        let row = (vec!["1", "tok", "ann", "pw"], vec![1, 2]);
        assert_eq!(project_row(row, &keep), (vec!["1", "ann"], vec![1]));
        assert_eq!(
            project_row((vec!["1"], vec![]), &[]),
            (Vec::<&str>::new(), vec![])
        );
    }

    #[test]
    fn only_an_equal_fully_decoded_update_is_hidden_only() {
        let row = |v: &[&'static str], bad: &[usize]| (v.to_vec(), bad.to_vec());
        let same = row(&["1", "ann"], &[]);
        assert!(changes_only_hidden(true, Some(&same), Some(&same)));
        assert!(
            !changes_only_hidden(false, Some(&same), Some(&same)),
            "no projection, no hiding"
        );
        assert!(!changes_only_hidden(
            true,
            Some(&same),
            Some(&row(&["1", "bob"], &[]))
        ));
        assert!(
            !changes_only_hidden(true, None, Some(&same)),
            "an insert is delivered"
        );
        assert!(
            !changes_only_hidden(true, Some(&same), None),
            "a delete is delivered"
        );
        let poisoned = row(&["1", "ann"], &[1]);
        assert!(!changes_only_hidden(true, Some(&poisoned), Some(&poisoned)));
        assert!(!changes_only_hidden(true, Some(&same), Some(&poisoned)));
        assert!(
            !changes_only_hidden(true, Some(&row(&["1"], &[])), Some(&same)),
            "a thin before image proves nothing"
        );
    }

    #[test]
    fn the_difference_names_what_was_gained_and_what_was_lost() {
        let d = grants_difference("t", &s(&["id", "a"]), &s(&["id", "b"]));
        assert!(d.contains("gained `b`") && d.contains("lost `a`"), "{d}");
        let same = grants_difference("t", &s(&["a", "b"]), &s(&["b", "a"]));
        assert!(same.contains("the same columns in another order"), "{same}");
    }

    #[test]
    fn first_grants_change_finds_a_lost_table_and_ignores_an_equal_set() {
        let readable = |c: &[&str]| ReadableColumns {
            columns: s(c),
            select: String::new(),
            unreadable: Vec::new(),
        };
        let resolved = HashMap::from([("t".to_string(), readable(&["id", "a"]))]);
        let configured = s(&["t"]);
        assert!(first_grants_change(&configured, &resolved, &resolved.clone()).is_none());
        let gone = first_grants_change(&configured, &resolved, &HashMap::new()).unwrap();
        assert!(gone.contains("lost `id`, `a`"), "{gone}");
    }

    #[test]
    fn an_image_is_partial_when_it_holds_fewer_values_than_the_table_has_columns() {
        let full = (vec![1, 2, 3], vec![]);
        let minimal = (vec![1], vec![]);
        assert!(!is_partial(3, Some(&full)));
        assert!(is_partial(3, Some(&minimal)));
        assert!(
            !is_partial::<i32>(3, None),
            "an absent image is not a partial one"
        );
        assert!(
            is_partial(3, Some(&(vec![1, 2, 3, 4], vec![]))),
            "more values than names is not whole either"
        );
    }

    struct Catalog {
        key: Vec<String>,
        denied: Vec<&'static str>,
        asked: Vec<String>,
    }

    impl KeyCatalog for Catalog {
        fn relation(&self, configured: &str) -> Result<String> {
            Ok(format!("db.{configured}"))
        }

        fn primary_key(&mut self, _configured: &str) -> Result<Vec<String>> {
            Ok(self.key.clone())
        }

        fn denies(&mut self, _configured: &str, column: &str) -> Result<bool> {
            self.asked.push(column.to_string());
            Ok(self.denied.contains(&column))
        }
    }

    fn shown(columns: &[&str]) -> HashMap<String, ReadableColumns> {
        let columns = s(columns);
        let select = projection_sql(SqlEngine::Mysql, Some("db"), "t", &columns);
        HashMap::from([(
            "t".to_string(),
            ReadableColumns {
                columns,
                select,
                unreadable: Vec::new(),
            },
        )])
    }

    fn check(
        catalog: &mut Catalog,
        readable: &[&str],
        declared: &HashMap<String, Vec<String>>,
    ) -> Result<()> {
        require_readable_keys(
            "mysql",
            catalog,
            &s(&["t"]),
            &shown(readable),
            declared,
            str::eq_ignore_ascii_case,
        )
    }

    #[test]
    fn a_key_column_the_account_may_not_read_is_refused_naming_its_source() {
        let mut c = Catalog {
            key: s(&["id"]),
            denied: vec!["id"],
            asked: vec![],
        };
        let none = HashMap::new();
        let e = check(&mut c, &["name"], &none).expect_err("an unreadable primary key");
        assert_eq!(
            crate::error::code_of(&e),
            Some(crate::error::codes::SOURCE_COLUMNS_UNREADABLE)
        );
        let text = format!("{e:#}");
        assert!(
            text.contains("mysql: `db.t`: key column `id` (the primary key)")
                && text.contains("GRANT SELECT"),
            "{text}"
        );
        let declared = HashMap::from([("t".to_string(), s(&["id"]))]);
        let e = check(&mut c, &["name"], &declared).expect_err("an unreadable declared key");
        assert!(format!("{e:#}").contains("(the `load.pk` of this export)"));
    }

    #[test]
    fn a_readable_key_is_not_asked_of_the_server_and_a_non_denial_passes() {
        let mut c = Catalog {
            key: s(&["ID"]),
            denied: vec![],
            asked: vec![],
        };
        check(&mut c, &["id", "name"], &HashMap::new()).expect("a readable key");
        assert!(c.asked.is_empty(), "{:?}", c.asked);
        check(&mut c, &["name"], &HashMap::new()).expect("a server answer that is no denial");
        assert_eq!(c.asked, s(&["ID"]));
    }

    #[test]
    fn a_declared_key_is_used_without_reading_the_primary_key() {
        struct NoCatalogKey;
        impl KeyCatalog for NoCatalogKey {
            fn relation(&self, _: &str) -> Result<String> {
                Ok("db.t".into())
            }
            fn primary_key(&mut self, _: &str) -> Result<Vec<String>> {
                panic!("the primary key must not be read when `load.pk` names the key")
            }
            fn denies(&mut self, _: &str, _: &str) -> Result<bool> {
                Ok(false)
            }
        }
        let declared = HashMap::from([("t".to_string(), s(&["id"]))]);
        require_readable_keys(
            "mysql",
            &mut NoCatalogKey,
            &s(&["t"]),
            &shown(&["id"]),
            &declared,
            str::eq_ignore_ascii_case,
        )
        .expect("a declared readable key");
    }
}
