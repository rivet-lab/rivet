//! A source table as `rivet init` reads it from the catalog, and the steps every engine's introspection shares.

use crate::error::Result;
use crate::source::init::density;

/// Column metadata fetched from information_schema.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct ColumnInfo {
    pub name: String,
    pub data_type: String,
    pub is_primary_key: bool,
    /// `true` when the column can be NULL.
    pub is_nullable: bool,
    /// Filled for NUMERIC / DECIMAL columns from `information_schema.columns`.
    pub numeric_precision: Option<u32>,
    pub numeric_scale: Option<i32>,
    /// `true` when the column is backed by an index (PK, unique, or secondary).
    #[serde(default)]
    pub is_indexed: bool,
    /// Set when the keyset seam refuses the type the engine delivers this column as.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub not_keyset: bool,
    /// Set when a load of the warehouse init scaffolds for does not partition by the type this column is delivered as.
    #[serde(skip)]
    pub not_partition: bool,
    /// Set by an engine whose run refuses this column as an incremental cursor although its type name reads as one.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub not_cursor: bool,
    /// 1-based place in the source primary key, read from the source the way `rivet run` records it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_position: Option<u32>,
    /// How the engine delivers this column, from init's type probe; `None` where the probe did not read it.
    #[serde(skip)]
    pub delivered: Option<crate::types::TypeMapping>,
}

/// Table metadata used to generate the config scaffold and discovery artifact.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TableInfo {
    pub schema: String,
    pub table: String,
    pub row_estimate: i64,
    /// Approximate physical size in bytes (heap + indexes), if available.
    pub total_bytes: Option<i64>,
    pub columns: Vec<ColumnInfo>,
    /// First-run density probe (#148): when present, `row_estimate` above HAS BEEN REPLACED by the sampled figure (the catalog's original lives in `probe.catalog_rows`), so every downstream decision stands on the measured number automatically.
    #[serde(skip, default)]
    pub density: Option<density::DensityProbe>,
    /// The SQL Server CDC capture instance `cdc.change_tables` holds for this table (the newest when two), read at init time.
    #[serde(skip, default)]
    pub cdc_capture_instance: Option<String>,
    /// Why Oracle LogMiner cannot capture this table, read at init time; a CDC scaffold leaves it out.
    #[serde(skip, default)]
    pub cdc_unmineable: Option<String>,
    /// Whether the bare name finds another relation for this PostgreSQL login, or none.
    #[serde(skip, default)]
    pub hidden: bool,
}

impl TableInfo {
    /// Whether the bare name means this table: PostgreSQL's `public`, unless the login finds another relation there, or none.
    pub fn found_by_its_bare_name(&self) -> bool {
        self.schema == "public"
            && !seeded!("init-writes-a-hidden-public-table-bare", false, self.hidden)
    }

    /// Stand on the figure `probe` found; without one the catalog's stays, with no probe recorded.
    pub fn take_probe(&mut self, probe: Option<crate::source::init::density::DensityProbe>) {
        if let Some(probe) = &probe {
            self.row_estimate = probe.rows;
        }
        self.density = probe;
    }

    /// The range-chunk key: the integer PK, else the first INDEXED integer column (an unindexed one makes every window a full scan).
    pub fn best_chunk_column(&self) -> Option<&str> {
        self.columns
            .iter()
            .find(|c| c.is_primary_key && is_integer_type(&c.data_type))
            .or_else(|| {
                self.columns
                    .iter()
                    .find(|c| c.is_indexed && is_integer_type(&c.data_type))
            })
            .map(|c| c.name.as_str())
    }
}

pub fn is_integer_type(t: &str) -> bool {
    let t = t.to_lowercase();
    matches!(
        t.as_str(),
        "int"
            | "integer"
            | "bigint"
            | "int4"
            | "int8"
            | "int2"
            | "smallint"
            | "serial"
            | "bigserial"
            | "smallserial"
            | "tinyint"
            | "mediumint"
    )
}

/// Whether the type holds only a day or a minute.
pub fn is_coarse_stamp_type(t: &str) -> bool {
    let t = t.to_lowercase();
    t == "date" || t.contains("smalldatetime")
}

pub fn is_timestamp_type(t: &str) -> bool {
    let t = t.to_lowercase();
    t.contains("timestamp") || t.contains("datetime") || t == "date"
}

/// `SELECT *` over the identifiers `parts` (schema, table), quoted for `source`.
pub fn select_all(source: crate::sql::dialect::SqlEngine, parts: &[&str]) -> String {
    let quoted: Vec<String> = parts
        .iter()
        .map(|p| crate::sql::quote_ident(source, p))
        .collect();
    format!("SELECT * FROM {}", quoted.join("."))
}

/// A table read from the catalog, with the cause its type probe failed when the user cannot SELECT it.
pub type Introspected = (TableInfo, Option<String>);

/// `schema.table` of `info`, or the bare table when it has no schema.
fn table_label(info: &TableInfo) -> String {
    if info.schema.is_empty() {
        info.table.clone()
    } else {
        format!("{}.{}", info.schema, info.table)
    }
}

/// The stop for a table whose column types could not be read: coded, with the cause and the remedy.
fn keyset_probe_context(cause: &str, table: &str) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::INIT_TABLE_UNREADABLE,
        format!(
            "init: reading the column types of {table} to choose its keyset key failed: {cause}; grant SELECT on {table} or leave it out of init"
        ),
    )
}

/// The table of a single-table init, or the coded stop when its column types could not be read.
pub fn require_readable((info, unreadable): Introspected) -> Result<TableInfo> {
    match unreadable {
        Some(cause) => Err(keyset_probe_context(&cause, &table_label(&info))),
        None => Ok(info),
    }
}

/// The warning for a table a schema scan keeps without a keyset key because its column types could not be read.
fn unreadable_table_warning(table: &str, cause: &str) -> String {
    format!(
        "rivet: WARN [{}] init: reading the column types of {table} failed: {cause}; {table} is scaffolded without a keyset key; grant SELECT on {table} or leave it out of init\n",
        crate::error::codes::INIT_TABLE_UNREADABLE.id
    )
}

/// Record the delivered types and the keyset refusals from the probe's types; when the probe failed mark every column and return the cause.
pub fn probe_keyset_refusals(
    source: crate::config::SourceType,
    columns: &mut [ColumnInfo],
    probe: Result<Vec<crate::types::TypeMapping>>,
    declared_wider: impl FnOnce() -> Result<Vec<(String, crate::source::keyset_key::Wider)>>,
) -> Result<Option<String>> {
    match probe {
        Ok(mappings) => {
            let wider = declared_wider()?;
            mark_keyset_refusals(source, columns, &mappings, &wider);
            for c in columns {
                c.delivered = mappings.iter().find(|m| m.column_name == c.name).cloned();
            }
            Ok(None)
        }
        Err(e) => {
            for c in columns {
                c.not_keyset = true;
            }
            Ok(Some(format!("{e:#}")))
        }
    }
}

/// Set `not_keyset` on every column the keyset seam refuses, from the types the engine delivers for the table.
fn mark_keyset_refusals(
    source: crate::config::SourceType,
    columns: &mut [ColumnInfo],
    mappings: &[crate::types::TypeMapping],
    declared_wider: &[(String, crate::source::keyset_key::Wider)],
) {
    for c in columns {
        c.not_keyset = seeded!(
            "keyset-key-init-mirror",
            mappings.iter().any(|m| {
                m.column_name == c.name
                    && matches!(m.rivet_type, crate::types::RivetType::Decimal { .. })
            }),
            crate::source::keyset_key::column_refusal(
                source,
                mappings,
                declared_wider,
                crate::source::keyset_key::KeyShape::Single,
                &c.name,
            )
            .is_some()
        );
    }
}

/// The `--schema` the operator named, trimmed; `None` when it is absent or blank.
pub fn named_schema(schema: Option<&str>) -> Option<&str> {
    schema.map(str::trim).filter(|s| !s.is_empty())
}

/// The `--table` introspection found no columns for `qualified`: not there, or not readable.
pub fn table_not_found(qualified: &str) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::INIT_TABLE_NOT_FOUND,
        format!(
            "Table '{qualified}' not found or has no columns. \
             Check the table name and that the user has SELECT privilege."
        ),
    )
}

/// Whether `e` is the refusal of a table introspection found no columns for.
fn is_absent_table(e: &anyhow::Error) -> bool {
    crate::error::error_code(e) == Some(crate::error::codes::INIT_TABLE_NOT_FOUND.id)
}

/// Classify one table of a schema scan: keep it (warning when its types were unreadable), skip a vanished one, abort on any other error.
pub fn scan_step(
    res: Result<Introspected>,
    unreadable: &mut Vec<String>,
) -> Result<Option<TableInfo>> {
    match res {
        Ok((info, None)) => Ok(Some(info)),
        Ok((info, Some(cause))) => {
            let label = table_label(&info);
            eprint!("{}", unreadable_table_warning(&label, &cause));
            unreadable.push(label);
            Ok(Some(info))
        }
        Err(e) if is_absent_table(&e) => Ok(None),
        Err(e) => Err(e),
    }
}

/// The tables a catalog listed, in rivet's own order (byte order of the name).
pub fn catalog_order(mut names: Vec<String>) -> Vec<String> {
    names.sort_unstable();
    names
}

/// Keep only the discovered table names the `--include` / `--exclude` globs admit (L1).
pub fn retain_filtered(mut names: Vec<String>, filter: &TableFilter) -> Vec<String> {
    names.retain(|n| filter.matches(n));
    names
}

/// Whole-schema include/exclude filtering for `rivet init` (L1).
#[derive(Debug, Clone, Default)]
pub struct TableFilter {
    pub include: Vec<String>,
    pub exclude: Vec<String>,
}

impl TableFilter {
    /// `true` when `name` survives the filter (kept in the scaffold).
    pub fn matches(&self, name: &str) -> bool {
        if self.exclude.iter().any(|g| glob_match(g, name)) {
            return false;
        }
        self.include.is_empty() || self.include.iter().any(|g| glob_match(g, name))
    }

    /// [`matches`](Self::matches) ignoring case, for Oracle, where an unquoted name folds upper-case.
    pub fn matches_folded(&self, name: &str) -> bool {
        let up = |v: &[String]| v.iter().map(|g| g.to_uppercase()).collect();
        TableFilter {
            include: up(&self.include),
            exclude: up(&self.exclude),
        }
        .matches(&name.to_uppercase())
    }
}

/// Minimal shell-style glob over the whole `name` (anchored at both ends).
fn glob_match(pattern: &str, name: &str) -> bool {
    let pat: Vec<char> = pattern.chars().collect();
    let txt: Vec<char> = name.chars().collect();
    let (mut p, mut t) = (0usize, 0usize);
    let (mut star, mut star_t) = (None, 0usize);
    while let Some(&c) = txt.get(t) {
        let wanted = pat.get(p).copied();
        if wanted == Some('?') || wanted == Some(c) {
            p += 1;
            t += 1;
        } else if wanted == Some('*') {
            star = Some(p);
            star_t = t;
            p += 1;
        } else if let Some(sp) = star {
            p = sp + 1;
            star_t += 1;
            t = star_t;
        } else {
            return false;
        }
    }
    while pat.get(p) == Some(&'*') {
        p += 1;
    }
    p == pat.len()
}

#[cfg(test)]
mod tests {
    use crate::source::init::table::{
        ColumnInfo, TableFilter, TableInfo, catalog_order, glob_match, mark_keyset_refusals,
        probe_keyset_refusals, require_readable, scan_step, select_all, table_not_found,
        unreadable_table_warning,
    };

    fn col(name: &str) -> ColumnInfo {
        ColumnInfo {
            name: name.into(),
            data_type: "bigint".into(),
            ..Default::default()
        }
    }

    fn table(schema: &str, name: &str, columns: Vec<ColumnInfo>) -> TableInfo {
        TableInfo {
            schema: schema.into(),
            table: name.into(),
            row_estimate: 10,
            total_bytes: None,
            columns,
            density: None,
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
        }
    }

    /// A vanished table is skipped, any other error aborts the scan, a table passes through.
    #[test]
    fn scan_step_skips_only_the_vanished_table_shape() {
        let vanished = Err(table_not_found("qa_broken_v"));
        assert!(
            matches!(scan_step(vanished, &mut Vec::new()), Ok(None)),
            "a listed-but-vanished table (dropped mid-scan, or a broken view) must be \
             SKIPPED — aborting on it is how one stale view failed every schema-wide init"
        );

        let real = Err(test_anyhow!("view v: 'x' not found or has no columns"));
        assert!(
            scan_step(real, &mut Vec::new()).is_err(),
            "any other error must ABORT the scan — swallowing a connection drop emits a \
             silently truncated scaffold that reads as a small schema"
        );

        let info = TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            schema: "s".into(),
            table: "t".into(),
            row_estimate: 1,
            total_bytes: None,
            columns: Vec::new(),
            density: None,
        };
        let mut unreadable = Vec::new();
        assert!(
            matches!(scan_step(Ok((info, None)), &mut unreadable), Ok(Some(i)) if i.table == "t")
        );
        assert!(unreadable.is_empty());
    }

    /// `SELECT *` quotes every part of the name the way its engine quotes identifiers.
    #[test]
    fn select_all_quotes_each_part_for_its_engine() {
        use crate::sql::dialect::SqlEngine;
        for (source, expected) in [
            (SqlEngine::Postgres, "SELECT * FROM \"s\".\"t\""),
            (SqlEngine::Mysql, "SELECT * FROM `s`.`t`"),
            (SqlEngine::Mssql, "SELECT * FROM [s].[t]"),
            (SqlEngine::Oracle, "SELECT * FROM \"s\".\"t\""),
        ] {
            assert_eq!(select_all(source, &["s", "t"]), expected, "{source:?}");
        }
        assert_eq!(select_all(SqlEngine::Mysql, &["t"]), "SELECT * FROM `t`");
    }

    /// A single-table init stops on a table whose types could not be read, coded, naming the table, the cause and the remedy.
    #[test]
    fn a_named_table_whose_types_cannot_be_read_stops_init_with_the_cause_and_the_remedy() {
        let table = || table("public", "t", vec![col("id")]);
        let e = require_readable((
            TableInfo {
                schema: "s".into(),
                ..table()
            },
            Some("permission denied for table t".into()),
        ))
        .unwrap_err();
        crate::error::assert_coded(&e, "RIVET_INIT_TABLE_UNREADABLE", 1);
        assert_eq!(
            format!("{e:#}"),
            "init: reading the column types of s.t to choose its keyset key failed: permission denied for table t; grant SELECT on s.t or leave it out of init"
        );
        let bare = require_readable((
            TableInfo {
                schema: String::new(),
                ..table()
            },
            Some("denied".into()),
        ))
        .unwrap_err();
        assert!(
            format!("{bare:#}").contains("column types of t to choose"),
            "{bare:#}"
        );
        assert_eq!(require_readable((table(), None)).unwrap().table, "t");
    }

    /// A schema scan keeps an unreadable table, records it, and warns in coded words with the table, the cause and the remedy.
    #[test]
    fn a_scan_keeps_an_unreadable_table_and_names_it_in_a_coded_warning() {
        let mut unreadable = Vec::new();
        let kept = scan_step(
            Ok((
                table("public", "y_locked_small", vec![col("id")]),
                Some("permission denied".into()),
            )),
            &mut unreadable,
        )
        .unwrap();
        assert_eq!(kept.unwrap().table, "y_locked_small");
        assert_eq!(unreadable, vec!["public.y_locked_small".to_string()]);
        assert_eq!(
            unreadable_table_warning("public.y_locked_small", "permission denied"),
            "rivet: WARN [RIVET_INIT_TABLE_UNREADABLE] init: reading the column types of public.y_locked_small failed: permission denied; public.y_locked_small is scaffolded without a keyset key; grant SELECT on public.y_locked_small or leave it out of init\n"
        );
    }

    /// A failed probe marks every column `not_keyset` and returns the cause; a good probe returns none.
    #[test]
    fn a_failed_probe_marks_every_column_not_keyset_and_returns_the_cause() {
        let mut columns = vec![col("id"), col("n")];
        let cause = probe_keyset_refusals(
            crate::config::SourceType::Postgres,
            &mut columns,
            Err(test_anyhow!("permission denied")),
            || unreachable!("the catalog is not asked when the probe failed"),
        )
        .unwrap();
        assert_eq!(cause.as_deref(), Some("permission denied"));
        assert!(columns.iter().all(|c| c.not_keyset));
        let asked = std::cell::Cell::new(false);
        let mut readable = vec![col("id")];
        let cause = probe_keyset_refusals(
            crate::config::SourceType::Postgres,
            &mut readable,
            Ok(Vec::new()),
            || {
                asked.set(true);
                Ok(Vec::new())
            },
        )
        .unwrap();
        assert!(cause.is_none() && asked.get());
    }

    /// Each column carries the mapping the probe read for it; one the probe did not name carries none.
    #[test]
    fn a_good_probe_records_how_each_column_is_delivered() {
        use crate::types::{RivetType, SourceColumn, TypeMapping};
        let read = |name: &str| {
            let source = SourceColumn::simple(name, "int", false);
            TypeMapping::from_source(&source, RivetType::Int32)
        };
        let mut columns = vec![col("id"), col("n"), col("unread")];
        probe_keyset_refusals(
            crate::config::SourceType::Postgres,
            &mut columns,
            Ok(vec![read("n"), read("id")]),
            || Ok(Vec::new()),
        )
        .unwrap();
        let named: Vec<_> = columns
            .iter()
            .map(|c| c.delivered.as_ref().map(|m| m.column_name.as_str()))
            .collect();
        assert_eq!(named, [Some("id"), Some("n"), None]);
    }

    /// Two listings of one catalog in different orders scaffold one order.
    #[test]
    fn a_catalog_listing_is_ordered_by_rivet_whatever_order_it_came_in() {
        let names = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let want = names(&["Orders", "audit", "orders", "users"]);
        for listed in [
            names(&["users", "orders", "audit", "Orders"]),
            names(&["audit", "Orders", "users", "orders"]),
            names(&["orders", "users", "Orders", "audit"]),
        ] {
            assert_eq!(catalog_order(listed), want);
        }
    }

    #[test]
    fn glob_match_literal_star_and_question() {
        assert!(glob_match("orders", "orders"));
        assert!(!glob_match("orders", "orders2"));
        assert!(glob_match("bench_*", "bench_users"));
        assert!(glob_match("bench_*", "bench_"));
        assert!(!glob_match("bench_*", "orders"));
        assert!(glob_match("*_tmp", "orders_tmp"));
        assert!(glob_match("a*c", "abc"));
        assert!(glob_match("a*c", "ac"));
        assert!(!glob_match("a*c", "ab"));
        assert!(glob_match("order?", "orders"));
        assert!(!glob_match("order?", "order"));
        assert!(glob_match("*", "anything"));
        assert!(glob_match("*", ""));
        assert!(glob_match("*bench*", "x_bench_y"));
        assert!(!glob_match("*bench*", "orders"));
    }

    #[test]
    fn an_oracle_include_glob_matches_whatever_case_it_is_typed_in() {
        let f = TableFilter {
            include: vec!["bh2_sk_i*".into()],
            exclude: vec!["*_tmp".into()],
        };
        assert!(f.matches_folded("BH2_SK_IOT"));
        assert!(f.matches_folded("bh2_sk_Iot"));
        assert!(!f.matches_folded("BH2_SK_IOT_TMP"));
        assert!(!f.matches_folded("BH2_SK_NUM"));
        assert!(!f.matches("BH2_SK_IOT"), "the plain matcher stays exact");
    }

    /// Init marks a column `not_keyset` exactly when the planner's `admit_keyset_keys` refuses it, for every type on every engine.
    #[test]
    fn init_and_the_planner_refuse_the_same_keyset_keys() {
        use crate::config::SourceType;
        use crate::source::TableIntrospection;
        use crate::source::keyset_key::Wider;
        use crate::source::keyset_key::samples::{mapping_of, rivet_type_samples};
        for source in crate::sql::dialect::SqlEngine::ALL.map(|e| e.source_type()) {
            for fact in [
                None,
                Some(Wider::FinerTimestamp),
                Some(Wider::InexactNumber),
            ] {
                let mappings: Vec<_> = rivet_type_samples()
                    .into_iter()
                    .enumerate()
                    .map(|(i, t)| {
                        let mut m = mapping_of(t);
                        m.column_name = format!("c{i}");
                        m
                    })
                    .collect();
                let names: Vec<String> = mappings.iter().map(|m| m.column_name.clone()).collect();
                let finer_list: Vec<(String, Wider)> = fact
                    .map(|w| names.iter().map(|n| (n.clone(), w)).collect())
                    .unwrap_or_default();
                let mut columns: Vec<ColumnInfo> = names
                    .iter()
                    .map(|n| ColumnInfo {
                        name: n.clone(),
                        ..Default::default()
                    })
                    .collect();
                mark_keyset_refusals(source, &mut columns, &mappings, &finer_list);
                let mut planner = TableIntrospection {
                    keyset_keys: names.clone(),
                    declared_wider: finer_list.clone(),
                    ..Default::default()
                };
                planner.admit_keyset_keys(source, &mappings);
                for (c, m) in columns.iter().zip(&mappings) {
                    assert_eq!(
                        !c.not_keyset,
                        planner.is_usable_keyset_key(&c.name),
                        "{source:?} fact={fact:?}: init and the planner disagree on {:?}",
                        m.rivet_type
                    );
                }
                assert!(
                    columns.iter().any(|c| c.not_keyset),
                    "{source:?} fact={fact:?}: the sweep must hold refused types"
                );
                assert!(
                    source == SourceType::Oracle && fact.is_some()
                        || columns.iter().any(|c| !c.not_keyset),
                    "{source:?} fact={fact:?}: the sweep must hold admitted types"
                );
            }
        }
    }
}
