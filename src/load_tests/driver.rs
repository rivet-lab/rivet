//! The warehouse-neutral load driver over the fake loader and each warehouse dialect.

#[cfg(test)]
use crate::bq_rest::stand::StandApi as _;
use crate::destination::gcs::GcsStore;
use crate::error::Refused;
use crate::types::target::{TargetColumnSpec, TargetStatus};
use crate::{bigquery, snowflake};
use anyhow::Result;
use rivet_load::facade::load::*;
use std::sync::Arc;

/// The four login env vars win over the config when set and not blank; the config holds otherwise.
#[test]
fn the_snowflake_login_env_vars_override_the_config_unless_blank() {
    let env = |pairs: &'static [(&'static str, &'static str)]| {
        move |var: crate::host_env::EnvVar| {
            pairs
                .iter()
                .find(|(k, _)| *k == var.name())
                .map(|(_, v)| v.to_string())
        }
    };
    let seen = |l: &snowflake::SnowflakeLoader| {
        (
            l.account.clone(),
            l.user.clone(),
            l.private_key_path.clone(),
            l.role.clone(),
        )
    };
    let configured = (
        "acct".into(),
        "USR".into(),
        "/k.p8".into(),
        Some("R".into()),
    );
    let none = env(&[]);
    assert_eq!(
        seen(&snowflake::snowflake_login(
            &none,
            "acct",
            "USR",
            "/k.p8",
            Some("R")
        )),
        configured
    );
    let blank = env(&[
        ("RIVET_SNOWFLAKE_ACCOUNT", " "),
        ("RIVET_SNOWFLAKE_USER", ""),
        ("RIVET_SNOWFLAKE_KEY", "  "),
        ("RIVET_SNOWFLAKE_ROLE", ""),
    ]);
    assert_eq!(
        seen(&snowflake::snowflake_login(
            &blank,
            "acct",
            "USR",
            "/k.p8",
            Some("R")
        )),
        configured
    );
    let set = env(&[
        ("RIVET_SNOWFLAKE_ACCOUNT", "org-env"),
        ("RIVET_SNOWFLAKE_USER", "ENVUSR"),
        ("RIVET_SNOWFLAKE_KEY", "/env.p8"),
        ("RIVET_SNOWFLAKE_ROLE", "ENVROLE"),
    ]);
    assert_eq!(
        seen(&snowflake::snowflake_login(
            &set, "acct", "USR", "/k.p8", None
        )),
        (
            "org-env".into(),
            "ENVUSR".into(),
            "/env.p8".into(),
            Some("ENVROLE".into())
        )
    );
    assert_eq!(
        snowflake::snowflake_login(&none, "a", "u", "/k", None).role,
        None
    );
}

/// ClickHouse's note says what it does compare (the log's partition); the others say nothing is.
#[test]
fn the_shape_note_says_what_each_warehouse_compares() {
    let ch =
        target::Warehouse::shape_unverified_note(&crate::clickhouse::ClickHouse, "d.t__changes");
    assert!(
        ch.contains("refuses a change log whose declared partition differs")
            && !ch.contains("no shape control"),
        "{ch}"
    );
    let sf = target::Warehouse::shape_unverified_note(&crate::snowflake::Snowflake, "d.t__changes");
    assert!(sf.contains("has no shape control here"), "{sf}");
}

fn report(rows: u64, jobs: usize, had: bool) -> CompactReport {
    CompactReport {
        base: "b".into(),
        changes_rows: rows,
        merge_jobs: jobs,
        had_buffer: had,
    }
}

#[test]
fn recovered_work_is_reported_on_every_arm() {
    let r = report(5, 2, true).with_recovered(3, 1);
    assert_eq!((r.changes_rows, r.merge_jobs, r.had_buffer), (8, 3, true));
    let r = report(5, 2, true).with_recovered(0, 0);
    assert_eq!((r.changes_rows, r.merge_jobs, r.had_buffer), (5, 2, true));
    let r = report(0, 0, false).with_recovered(0, 0);
    assert!(!r.had_buffer, "no recovery, no buffer");
}

#[test]
fn a_recovered_leftover_alone_marks_had_buffer() {
    assert!(report(0, 0, false).with_recovered(3, 1).had_buffer);
}

use std::cell::RefCell;

/// A fake warehouse's record of the calls that changed it, shared with the test.
pub(crate) type Journal = std::rc::Rc<RefCell<Vec<String>>>;

/// What a fake warehouse runs when a name is probed.
type ProbeHook = Box<dyn Fn(&str)>;

/// What a test runs at the calls of a fake warehouse.
#[derive(Default)]
struct Hooks {
    /// Runs at each `object_kind` probe: what a test observes, or dies at, mid-load.
    on_probe: Option<ProbeHook>,
    /// Runs at each count of a table's rows.
    on_count: Option<ProbeHook>,
    /// Runs at each call that changes the warehouse: the extract that commits while the jobs run.
    on_write: Option<ProbeHook>,
}

/// Records every call and returns a canned row count.
#[derive(Default)]
pub(crate) struct FakeLoader {
    rows: u64,
    pub(crate) held: Held,
    seen: Seen,
    log: FakeLog,
    /// The append itself fails, which no question before the rename can tell.
    append_fails: bool,
    hooks: Hooks,
    /// The dialect the fake speaks; BigQuery when unset.
    dialect: Option<&'static dyn target::Warehouse>,
    /// The columns of each table, for a warehouse that renames them.
    columns: std::collections::HashMap<String, Vec<renamed::HeldColumn>>,
    /// The address the fake answers at.
    server: String,
}

impl crate::load::merge::MergeControl for FakeLoader {
    fn is_rivets(&self) -> Result<bool> {
        Ok(self.held.says_rivets == Some(true))
    }
    fn merge(
        &self,
        table: &str,
        change: &crate::load::merge::Merge<'_>,
    ) -> Result<crate::load::merge::Merged> {
        let whole = change.whole.as_ref().map(Vec::len);
        let runs = change.changes.len();
        self.wrote(format!("merge {table} whole {whole:?} changes {runs}"));
        Ok(crate::load::merge::Merged {
            rows: self.rows,
            hidden: 0,
        })
    }
    fn rewrite(&self) -> Result<crate::load::merge::Rewritten> {
        self.wrote("rewrite".to_string());
        Ok(crate::load::merge::Rewritten::default())
    }
    fn sweep(
        &self,
        _before_ms: i64,
        exported: &crate::load::merge::Exported,
        retire: &dyn Fn(&std::collections::BTreeSet<String>) -> Result<()>,
    ) -> Result<crate::load::merge::Swept> {
        let files: std::collections::BTreeSet<String> = exported.loaded.iter().cloned().collect();
        retire(&files)?;
        self.wrote(format!(
            "sweep {files:?}, {} pending",
            exported.pending.len()
        ));
        Ok(crate::load::merge::Swept {
            versions: 0,
            files: files.len(),
        })
    }
}

impl renamed::RenameControl for FakeLoader {
    fn tables_with_rows(&self, table: &str) -> Vec<String> {
        vec![format!("{table}__changes"), table.to_string()]
    }
    fn held_columns(&self, table: &str) -> Result<Vec<renamed::HeldColumn>> {
        Ok(self.columns.get(table).cloned().unwrap_or_default())
    }
    fn rename_column(&self, table: &str, from: &str, to: &str) -> Result<()> {
        self.wrote(format!("rename {table} {from} {to}"));
        Ok(())
    }
}

/// What the fake warehouse holds.
#[derive(Default)]
pub(crate) struct Held {
    kinds: RefCell<std::collections::HashMap<String, ObjectKind>>,
    /// Make `object_kind` FAIL — the shape a 503, a quota error or expired credentials takes at a metadata probe.
    pub(crate) kind_error: Option<String>,
    counts: RefCell<std::collections::HashMap<String, u64>>,
    overlap: Option<(u64, u64)>,
    prior_changes: bool,
    /// Whether a table that takes merges says rivet made it; no such table when unset.
    says_rivets: Option<bool>,
    /// The typed columns of its tables.
    pub(crate) types: Vec<crate::load::HeldType>,
    /// Whether the target takes two column names that differ only in letter case for one.
    folds_names: bool,
    /// Whether the target renames no column, whatever it holds.
    renames_nothing: bool,
    /// The columns that hold a NULL in some row of every table.
    with_nulls: Vec<String>,
}

/// What the load asked of the fake.
#[derive(Default)]
struct Seen {
    materialized: RefCell<Vec<String>>,
    appended: RefCell<Vec<String>>,
    over_held: RefCell<Vec<Option<i64>>>,
    views: RefCell<Vec<String>>,
    /// The column names each `column_overlap` was asked about.
    overlap_asked: RefCell<Vec<String>>,
    calls: RefCell<Vec<String>>,
    /// Every call that changes the warehouse, shared so a test keeps reading it after the loader is boxed.
    writes: Journal,
}

/// The shape of the fake's change log.
#[derive(Default)]
struct FakeLog {
    shape_conflict: Option<String>,
    drift: RefCell<Option<ChangelogDrift>>,
    leftovers: Vec<String>,
    /// A warehouse without shape control (the Snowflake shape).
    shapeless: bool,
    /// The log refuses the rows, which the loader learns by asking before the rename.
    adoption_refused: bool,
}

impl FakeLoader {
    /// Hold `table` with `columns`, in a warehouse that renames them.
    pub(crate) fn with_columns(mut self, table: &str, columns: Vec<renamed::HeldColumn>) -> Self {
        self.columns.insert(table.into(), columns);
        self
    }

    /// The same warehouse, answering at `server`.
    pub(crate) fn at(mut self, server: &str) -> Self {
        self.server = server.into();
        self
    }

    /// A loader of a target that takes merges, whose tables say rivet made them.
    pub(crate) fn that_merges(mut self) -> Self {
        self.held.says_rivets = Some(true);
        self
    }

    /// A loader of a target that renames no column.
    pub(crate) fn that_renames_nothing(mut self) -> Self {
        self.held.renames_nothing = true;
        self
    }

    /// A loader of a target whose rows hold NULL in some of `columns`.
    pub(crate) fn with_nulls_in(mut self, columns: &[&str]) -> Self {
        self.held.with_nulls = columns.iter().map(ToString::to_string).collect();
        self
    }

    /// A loader of a target that does not tell column names apart by letter case.
    pub(crate) fn that_folds_column_names(mut self) -> Self {
        self.held.folds_names = true;
        self
    }

    /// A loader whose metadata probe will not ANSWER — a 503, a quota error, an expired credential.
    pub(crate) fn with_kind(self, table: &str, kind: ObjectKind) -> Self {
        self.held.kinds.borrow_mut().insert(table.into(), kind);
        self
    }

    pub(crate) fn probe_fails(reason: &str) -> Self {
        FakeLoader {
            held: Held {
                kind_error: Some(reason.to_string()),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    /// Say how many rows `table` holds.
    pub(crate) fn with_rows(self, table: &str, rows: u64) -> Self {
        self.held.counts.borrow_mut().insert(table.into(), rows);
        self
    }

    /// Hold `rows` rows in `table`.
    pub(crate) fn holding(self, table: &str, rows: u64) -> Self {
        self.held
            .counts
            .borrow_mut()
            .insert(table.to_string(), rows);
        self
    }

    /// Speak `warehouse`'s dialect.
    pub(crate) fn speaking(mut self, warehouse: &'static dyn target::Warehouse) -> Self {
        self.dialect = Some(warehouse);
        self
    }

    /// The same warehouse, calling `hook` with each table whose rows are counted.
    pub(crate) fn counting(mut self, hook: impl Fn(&str) + 'static) -> Self {
        self.hooks.on_count = Some(Box::new(hook));
        self
    }

    /// Run `hook` at every `object_kind` probe.
    pub(crate) fn probing(mut self, hook: impl Fn(&str) + 'static) -> Self {
        self.hooks.on_probe = Some(Box::new(hook));
        self
    }

    /// The same warehouse, whose every append fails.
    pub(crate) fn failing_appends(mut self) -> Self {
        self.append_fails = true;
        self
    }

    /// Run `hook` at every call that changes the warehouse.
    pub(crate) fn writing(mut self, hook: impl Fn(&str) + 'static) -> Self {
        self.hooks.on_write = Some(Box::new(hook));
        self
    }

    /// The shared record of every call that changed the warehouse.
    pub(crate) fn writes(&self) -> Journal {
        self.seen.writes.clone()
    }

    fn wrote(&self, what: String) {
        if let Some(hook) = &self.hooks.on_write {
            hook(&what);
        }
        self.seen.writes.borrow_mut().push(what);
    }
}

impl ShapeControl for FakeLoader {
    fn table_shape_conflict(&self, _table: &str) -> Result<Option<String>> {
        Ok(self.log.shape_conflict.clone())
    }
    fn changelog_drift(&self, _table: &str) -> Result<Option<ChangelogDrift>> {
        Ok(self.log.drift.borrow().clone())
    }
    fn adoption_drift(&self, _table: &str) -> Result<Option<ChangelogDrift>> {
        Ok(self.log.drift.borrow().clone())
    }
    fn recluster_changelog(&self, table: &str) -> Result<()> {
        self.wrote(format!("recluster {table}"));
        self.seen
            .calls
            .borrow_mut()
            .push(format!("recluster {table}"));
        *self.log.drift.borrow_mut() = None;
        Ok(())
    }
    fn rebuild_changelog(&self, table: &str) -> Result<()> {
        self.wrote(format!("rebuild {table}"));
        self.seen
            .calls
            .borrow_mut()
            .push(format!("rebuild {table}"));
        *self.log.drift.borrow_mut() = None;
        Ok(())
    }
    fn rebuild_leftovers(&self, _table: &str) -> Result<Vec<String>> {
        Ok(self.log.leftovers.clone())
    }
}

impl TargetLoader for FakeLoader {
    fn shape(&self) -> Option<&dyn ShapeControl> {
        if self.log.shapeless { None } else { Some(self) }
    }

    fn merges(&self) -> Option<&dyn crate::load::merge::MergeControl> {
        let table: &dyn crate::load::merge::MergeControl = self;
        self.held.says_rivets.map(|_| table)
    }

    fn renames(&self) -> Option<&dyn renamed::RenameControl> {
        if self.columns.is_empty() || self.held.renames_nothing {
            None
        } else {
            Some(self)
        }
    }

    fn fqtn(&self, table: &str) -> String {
        format!("db.{table}")
    }
    fn server(&self) -> String {
        self.server.clone()
    }

    fn changes_has_prior_changes(&self, _table: &str) -> Result<bool> {
        Ok(self.held.prior_changes)
    }
    fn object_kind(&self, table: &str) -> Result<ObjectKind> {
        if let Some(hook) = &self.hooks.on_probe {
            hook(table);
        }
        if let Some(e) = &self.held.kind_error {
            test_bail!("{e}");
        }
        Ok(self
            .held
            .kinds
            .borrow()
            .get(table)
            .copied()
            .unwrap_or(ObjectKind::Absent))
    }
    fn column_overlap(&self, _table: &str, names: &[&str]) -> Result<(u64, u64)> {
        self.seen.overlap_asked.borrow_mut().push(names.join(","));
        let n = u64::try_from(names.len()).unwrap();
        Ok(self.held.overlap.unwrap_or((n, n)))
    }
    fn held_types(&self, names: &[String]) -> Result<Vec<crate::load::HeldType>> {
        let of_named = |held: &&crate::load::HeldType| names.contains(&held.table);
        Ok(self.held.types.iter().filter(of_named).cloned().collect())
    }

    fn column_names(&self, table: &str) -> Result<Vec<String>> {
        let held = self.columns.get(table).into_iter().flatten();
        Ok(held.map(|c| c.name.clone()).collect())
    }
    fn look_at(&self, table: &str) -> Result<crate::load::looks::Look> {
        crate::load::looks::Look::by_columns(self, table)
    }
    fn same_column(&self, a: &str, b: &str) -> bool {
        a == b || (self.held.folds_names && a.eq_ignore_ascii_case(b))
    }
    fn row_count(&self, table: &str) -> Result<u64> {
        if let Some(hook) = &self.hooks.on_count {
            hook(table);
        }
        Ok(self.held.counts.borrow().get(table).copied().unwrap_or(0))
    }
    fn rows_without(&self, _table: &str, column: &str) -> Result<u64> {
        Ok(u64::from(self.held.with_nulls.iter().any(|c| c == column)))
    }
    fn check_adoption(
        &self,
        table: &str,
        _: &[TargetColumnSpec],
        _: &[String],
        _: &[String],
    ) -> Result<()> {
        if self.log.adoption_refused {
            crate::rivet_bail!(
                crate::error::codes::LOAD_TARGET_OBJECT_CONFLICT,
                "`{table}` cannot take this load"
            );
        }
        Ok(())
    }
    fn adopt_as_changelog(&self, table: &str) -> Result<()> {
        self.wrote(format!("adopt {table}"));
        self.seen.calls.borrow_mut().push(format!("adopt {table}"));
        let rows = self.row_count(table)?;
        let changes = format!("{table}__changes");
        self.held.kinds.borrow_mut().remove(table);
        self.held
            .kinds
            .borrow_mut()
            .insert(changes.clone(), ObjectKind::Table);
        self.held.counts.borrow_mut().insert(changes, rows);
        Ok(())
    }
    fn materialize(
        &self,
        table: &str,
        _: &[TargetColumnSpec],
        _: &[String],
        _: Option<u64>,
    ) -> Result<u64> {
        self.wrote(format!("materialize {table}"));
        self.held
            .kinds
            .borrow_mut()
            .insert(table.into(), ObjectKind::Table);
        self.seen.materialized.borrow_mut().push(table.into());
        Ok(self.rows)
    }
    fn append_changelog(
        &self,
        table: &str,
        _: &[TargetColumnSpec],
        _: &[String],
        _: &[String],
        over_held: Option<i64>,
    ) -> Result<u64> {
        self.wrote(format!("append {table}"));
        self.seen.calls.borrow_mut().push(format!("append {table}"));
        if self.append_fails {
            crate::rivet_bail!(
                crate::error::codes::LOAD_WAREHOUSE_REJECTED,
                "the warehouse rejected the parts"
            );
        }
        self.seen.over_held.borrow_mut().push(over_held);
        self.seen.appended.borrow_mut().push(table.into());
        Ok(self.rows)
    }
    fn warehouse(&self) -> &'static dyn target::Warehouse {
        self.dialect.unwrap_or(&crate::bigquery::BigQuery)
    }
    fn flag_absent_from_buffer(
        &self,
        table: &str,
        _: &[TargetColumnSpec],
        _: &[String],
    ) -> Result<u64> {
        self.wrote(format!("flag absent {table}"));
        Ok(2)
    }
    fn create_view(&self, table: &str, _view_sql: &str) -> Result<()> {
        self.wrote(format!("view {table}"));
        self.seen.views.borrow_mut().push(table.into());
        Ok(())
    }
    fn compact(
        &self,
        table: &str,
        _specs: &[TargetColumnSpec],
        _pk: &[String],
        _order: cdc::CompactOrder,
    ) -> Result<CompactReport> {
        crate::rivet_bail!(
            crate::error::codes::INTERNAL_LOAD_INVARIANT,
            "`rivet compact` reached `{}`, which {:?} never compacts",
            self.fqtn(table),
            self.warehouse()
        )
    }

    fn create_current_view(
        &self,
        table: &str,
        pk: &[&str],
        order: &cdc::CompactOrder,
    ) -> Result<()> {
        crate::load::create_current_view(self, table, pk, order)
    }
}

fn full_load_left(rows: u64) -> FakeLoader {
    let f = FakeLoader {
        rows: 3,
        ..Default::default()
    };
    f.held
        .kinds
        .borrow_mut()
        .insert("t".into(), ObjectKind::Table);
    f.held.counts.borrow_mut().insert("t".into(), rows);
    f
}

fn load_incremental(f: &FakeLoader) -> Result<CdcLoadReport> {
    load_incremental_as(f, Ownership::Own)
}

fn load_incremental_as(f: &FakeLoader, ownership: Ownership) -> Result<CdcLoadReport> {
    load_incremental_with(f, ownership, false)
}

#[test]
fn a_whole_pass_is_ranked_over_the_rows_its_log_holds() {
    let ranks_of_an_append = |f: &FakeLoader, outranks_held: bool| {
        let append = Append {
            loader: f,
            table: "t",
            specs: &spec(TargetStatus::Ok),
            uris: &uris(),
            pk: &["id".to_string()],
            expected_delta: Some(3),
            ownership: Ownership::Own,
            outranks_held,
            renames: &Default::default(),
        };
        run_load_buffer(append.clone(), "incremental").unwrap();
        run_load_incremental(append, "id", false).unwrap();
        f.seen.over_held.borrow().clone()
    };
    let holding = fake_loader(3);
    let log = ("t__changes".to_string(), ObjectKind::Table);
    holding.held.kinds.borrow_mut().extend([log]);
    let ranks = ranks_of_an_append(&holding, true);
    assert!(ranks[0].is_some() && ranks[0] <= ranks[1], "{ranks:?}");
    let no_log = ranks_of_an_append(&fake_loader(3), true);
    assert_eq!(no_log, [None, None], "no log holds a row yet");
    holding.seen.over_held.borrow_mut().clear();
    let delta = ranks_of_an_append(&holding, false);
    assert_eq!(
        delta,
        [None, None],
        "a delta holds no other version of a row"
    );
}

fn load_incremental_with(
    f: &FakeLoader,
    ownership: Ownership,
    rebuild: bool,
) -> Result<CdcLoadReport> {
    run_load_incremental(
        Append {
            loader: f,
            table: "t",
            specs: &spec(TargetStatus::Ok),
            uris: &uris(),
            pk: &["id".to_string()],
            expected_delta: Some(3),
            ownership,
            outranks_held: false,
            renames: &Default::default(),
        },
        "id",
        rebuild,
    )
}

pub(crate) fn calls(f: &FakeLoader) -> Vec<String> {
    f.seen.calls.borrow().clone()
}

/// A fake for a driver-level test in a SIBLING module (`orchestrate` drives the load envelope).
pub(crate) fn fake_loader(rows: u64) -> FakeLoader {
    FakeLoader {
        rows,
        ..Default::default()
    }
}

/// [`fake_loader`] whose `table` holds `rows` rows.
pub(crate) fn fake_loader_holding(table: &str, rows: u64) -> FakeLoader {
    let f = fake_loader(0);
    f.held.counts.borrow_mut().insert(table.to_string(), rows);
    f
}

fn changelog_with(drift: ChangelogDrift) -> FakeLoader {
    let f = FakeLoader {
        rows: 3,
        ..Default::default()
    };
    f.held
        .kinds
        .borrow_mut()
        .insert("t__changes".into(), ObjectKind::Table);
    *f.log.drift.borrow_mut() = Some(drift);
    f
}

#[test]
fn a_changed_clustering_of_the_changelog_is_applied_before_the_append() {
    let f = changelog_with(ChangelogDrift::Cluster {
        existing: vec!["id".into()],
        declared: vec!["v".into()],
    });
    load_incremental(&f).unwrap();
    assert_eq!(calls(&f), ["recluster t", "append t"]);
}

#[test]
fn a_changed_partition_of_the_changelog_is_refused_until_a_rebuild_is_asked_for() {
    let drift = || ChangelogDrift::Partition {
        existing: "`ts` by day".into(),
        declared: "`ts` by month".into(),
        bytes: Some(3 * 1024 * 1024 * 1024 + 512 * 1024 * 1024),
    };
    let f = changelog_with(drift());
    let err = format!("{:#}", load_incremental(&f).unwrap_err());
    assert!(
        err.contains(
            "`db.t__changes` is partitioned by `ts` by day, the load declares `ts` by month"
        ),
        "{err}"
    );
    assert!(
        err.contains("--rebuild-changelog") && err.contains("3.5 GB"),
        "{err}"
    );
    assert!(calls(&f).is_empty(), "nothing appended: {:?}", calls(&f));
    assert!(
        load_incremental(&changelog_with(drift()))
            .unwrap_err()
            .is::<Refused>(),
        "a refusal before the write is typed"
    );

    let f = changelog_with(drift());
    load_incremental_with(&f, Ownership::Own, true).unwrap();
    assert_eq!(calls(&f), ["rebuild t", "append t"]);
}

/// The ledger tells a stop before the write (never makes the table rivet's own) from a failure after it (may have) by the error's type.
#[test]
fn a_stop_before_the_write_is_typed_and_a_failure_after_it_is_not() {
    let stops: Vec<(&str, anyhow::Error)> = vec![
        (
            "foreign full table",
            full_load(&full_load_left(5), Ownership::Foreign).unwrap_err(),
        ),
        (
            "shape conflict",
            full_load(
                &FakeLoader {
                    log: FakeLog {
                        shape_conflict: Some("it is clustered on `v`".into()),
                        ..Default::default()
                    },
                    ..full_load_left(5)
                },
                Ownership::Own,
            )
            .unwrap_err(),
        ),
        (
            "foreign table on the append path",
            load_incremental_as(&full_load_left(5), Ownership::Foreign).unwrap_err(),
        ),
        (
            "rebuild leftovers",
            load_incremental(&FakeLoader {
                rows: 3,
                log: FakeLog {
                    leftovers: vec!["db.t__changes__old".into()],
                    ..Default::default()
                },
                ..Default::default()
            })
            .unwrap_err(),
        ),
        (
            "no key",
            run_load_incremental(
                Append {
                    loader: &FakeLoader::default(),
                    table: "t",
                    specs: &spec(TargetStatus::Ok),
                    uris: &uris(),
                    pk: &[],
                    expected_delta: None,
                    ownership: Ownership::Own,
                    outranks_held: false,
                    renames: &Default::default(),
                },
                "updated_at",
                false,
            )
            .unwrap_err(),
        ),
    ];
    for (what, err) in &stops {
        assert!(err.is::<Refused>(), "{what} must stop as Refused: {err:#}");
    }
    let foreign = format!("{:#}", stops[0].1);
    assert!(
        foreign.contains("no record of a successful rivet load"),
        "{foreign}"
    );

    let wrote = FakeLoader {
        rows: 3,
        ..Default::default()
    };
    let err = run_load(
        &wrote,
        "t",
        &spec(TargetStatus::Ok),
        &uris(),
        Some(99),
        Ownership::Own,
    )
    .unwrap_err();
    assert_eq!(*wrote.seen.materialized.borrow(), ["t"]);
    assert!(
        !err.is::<Refused>(),
        "the count gate fails AFTER the write: {err:#}"
    );
    assert!(format!("{err:#}").contains("count validation failed"));
}

/// A first append over a full load that cannot land leaves the readers their rows under the table's name: refused beforehand it renames nothing, failing at the write it has put the view there already.
#[test]
fn an_append_that_cannot_land_leaves_the_full_load_readable() {
    let refused = FakeLoader {
        log: FakeLog {
            adoption_refused: true,
            ..Default::default()
        },
        ..full_load_left(5)
    };
    let e = load_incremental_as(&refused, Ownership::Own).unwrap_err();
    assert!(e.is::<Refused>(), "{e:#}");
    assert!(calls(&refused).is_empty() && refused.seen.views.borrow().is_empty());
    assert_eq!(refused.object_kind("t").unwrap(), ObjectKind::Table);

    let broken = FakeLoader {
        append_fails: true,
        ..full_load_left(5)
    };
    let e = load_incremental_as(&broken, Ownership::Own).unwrap_err();
    assert!(!e.is::<Refused>(), "{e:#}");
    assert_eq!(calls(&broken), ["adopt t", "append t"]);
    assert_eq!(*broken.seen.views.borrow(), ["t"]);
}

#[test]
fn an_interrupted_rebuild_is_refused_before_anything_else() {
    let f = FakeLoader {
        rows: 3,
        log: FakeLog {
            leftovers: vec!["db.t__changes__old".into()],
            ..Default::default()
        },
        ..Default::default()
    };
    let err = format!("{:#}", load_incremental(&f).unwrap_err());
    assert!(
        err.contains("interrupted") && err.contains("`db.t__changes__old`"),
        "{err}"
    );
    assert!(calls(&f).is_empty());
}

#[test]
fn a_warehouse_without_shape_control_proceeds_and_never_reshapes() {
    let f = FakeLoader {
        rows: 3,
        log: FakeLog {
            shapeless: true,
            shape_conflict: Some("would conflict".into()),
            leftovers: vec!["db.t__changes__old".into()],
            ..Default::default()
        },
        ..Default::default()
    };
    *f.log.drift.borrow_mut() = Some(ChangelogDrift::Partition {
        existing: "`ts` by day".into(),
        declared: "`ts` by month".into(),
        bytes: None,
    });
    f.held
        .kinds
        .borrow_mut()
        .insert("t".into(), ObjectKind::Table);
    f.held.counts.borrow_mut().insert("t".into(), 3);
    full_load(&f, Ownership::Own).unwrap();
    assert_eq!(
        *f.seen.materialized.borrow(),
        ["t"],
        "no shape to compare, the overwrite proceeds"
    );
    let f = FakeLoader {
        rows: 3,
        log: FakeLog {
            shapeless: true,
            ..Default::default()
        },
        ..Default::default()
    };
    *f.log.drift.borrow_mut() = Some(ChangelogDrift::Cluster {
        existing: vec!["id".into()],
        declared: vec!["v".into()],
    });
    f.held
        .kinds
        .borrow_mut()
        .insert("t__changes".into(), ObjectKind::Table);
    load_incremental(&f).unwrap();
    assert_eq!(
        calls(&f),
        ["append t"],
        "no recluster or rebuild without shape control"
    );
}

#[test]
fn a_full_load_table_becomes_the_changelog_before_the_first_append() {
    let f = full_load_left(5);
    load_incremental(&f).unwrap();
    assert_eq!(calls(&f), ["adopt t", "append t"]);
    assert_eq!(
        *f.seen.views.borrow(),
        ["t", "t"],
        "at the rename, then over the new rows"
    );
    assert_eq!(f.object_kind("t").unwrap(), ObjectKind::Absent);
    assert_eq!(f.object_kind("t__changes").unwrap(), ObjectKind::Table);
}

/// A whole-table load whose partition the append cannot re-shape is refused BEFORE the rename, so the table keeps its name and the operator's next command starts from an unchanged warehouse.
#[test]
fn a_partition_drift_is_refused_before_the_full_load_table_is_adopted() {
    let f = full_load_left(5);
    *f.log.drift.borrow_mut() = Some(ChangelogDrift::Partition {
        existing: "`ts` by day".into(),
        declared: "`ts` by month".into(),
        bytes: None,
    });
    let err = format!("{:#}", load_incremental(&f).unwrap_err());
    assert!(
        err.contains("nothing was changed") && err.contains("--rebuild-changelog"),
        "{err}"
    );
    assert!(
        calls(&f).is_empty(),
        "no rename, no append: {:?}",
        calls(&f)
    );
    assert_eq!(
        f.object_kind("t").unwrap(),
        ObjectKind::Table,
        "the table keeps its name"
    );
    assert_eq!(f.object_kind("t__changes").unwrap(), ObjectKind::Absent);

    let f = full_load_left(5);
    *f.log.drift.borrow_mut() = Some(ChangelogDrift::Partition {
        existing: "`ts` by day".into(),
        declared: "`ts` by month".into(),
        bytes: None,
    });
    load_incremental_with(&f, Ownership::Own, true).unwrap();
    assert_eq!(calls(&f), ["adopt t", "rebuild t", "append t"]);
}

#[test]
fn a_table_rivet_did_not_load_is_not_taken_over() {
    let f = full_load_left(5);
    let err = format!(
        "{:#}",
        load_incremental_as(&f, Ownership::Foreign).unwrap_err()
    );
    assert!(
        err.contains("no record of a successful rivet load"),
        "{err}"
    );
    assert!(calls(&f).is_empty(), "nothing renamed or appended");
}

/// A ledger that cannot answer stops a load before the warehouse is touched.
#[test]
fn an_unreadable_ledger_refuses_every_load_over_a_table() {
    let f = full_load_left(5);
    let err = load_incremental_as(&f, Ownership::Unreadable)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("the load ledger could not be read"),
        "the refusal must name the ledger, not the table's owner: {err}"
    );
    assert!(
        calls(&f).is_empty(),
        "and it must stop BEFORE the warehouse is touched: {:?}",
        calls(&f)
    );

    assert!(
        full_load(&full_load_left(5), Ownership::Unreadable).is_err(),
        "a full load overwrites; an unreadable ledger must not license that"
    );
}

fn full_load(f: &FakeLoader, ownership: Ownership) -> Result<LoadReport> {
    run_load(f, "t", &spec(TargetStatus::Ok), &uris(), Some(3), ownership)
}

#[test]
fn a_full_load_overwrites_its_own_table_and_refuses_the_rest() {
    let fresh = FakeLoader {
        rows: 3,
        ..Default::default()
    };
    full_load(&fresh, Ownership::Foreign).unwrap();
    assert_eq!(
        *fresh.seen.materialized.borrow(),
        ["t"],
        "an absent table is created"
    );

    full_load(&full_load_left(5), Ownership::Own).unwrap();

    let reshaped = FakeLoader {
        log: FakeLog {
            shape_conflict: Some("it is clustered on `v`, the config clusters on `id`".into()),
            ..Default::default()
        },
        ..full_load_left(5)
    };
    let err = format!("{:#}", full_load(&reshaped, Ownership::Own).unwrap_err());
    assert!(err.contains("clustered on `v`"), "{err}");
    assert!(reshaped.seen.materialized.borrow().is_empty());

    let foreign = full_load_left(5);
    let err = format!("{:#}", full_load(&foreign, Ownership::Foreign).unwrap_err());
    assert!(
        err.contains("no record of a successful rivet load"),
        "{err}"
    );
    assert!(foreign.seen.materialized.borrow().is_empty());

    let viewed = FakeLoader {
        rows: 3,
        ..Default::default()
    };
    viewed
        .held
        .kinds
        .borrow_mut()
        .insert("t".into(), ObjectKind::View);
    let err = format!("{:#}", full_load(&viewed, Ownership::Own).unwrap_err());
    assert!(err.contains("it is a view over `db.t__changes`"), "{err}");
    assert!(viewed.seen.materialized.borrow().is_empty());
}

#[test]
fn a_full_load_table_is_adopted_on_the_cdc_path_too() {
    let f = full_load_left(5);
    run_load_cdc(
        Append {
            loader: &f,
            table: "t",
            specs: &spec(TargetStatus::Ok),
            uris: &uris(),
            pk: &["id".to_string()],
            expected_delta: Some(3),
            ownership: Ownership::Own,
            outranks_held: false,
            renames: &Default::default(),
        },
        crate::config::SourceType::Mysql,
        false,
    )
    .unwrap();
    assert_eq!(calls(&f), ["adopt t", "append t"]);
}

/// The table to adopt is compared with the export's own columns.
#[test]
fn an_adopted_table_is_compared_by_the_exports_columns_without_the_meta_ones() {
    let f = full_load_left(5);
    let mut specs = spec(TargetStatus::Ok);
    specs.extend(cdc::meta_column_specs(&crate::bigquery::BigQuery));
    assert!(adoptable(&f, "t", &specs, Ownership::Own).unwrap());
    assert_eq!(*f.seen.overlap_asked.borrow(), ["id"]);
}

/// A column the table to adopt lacks is let through only when the runs tell its older value.
#[test]
fn an_adopted_table_may_lack_a_column_whose_older_value_is_told() {
    let column = |name: &str, fill: Option<&str>| TargetColumnSpec {
        column_name: name.into(),
        fill: fill.map(|v| crate::types::FillValue::Text(v.into())),
        ..spec_ok().remove(0)
    };
    let held = |name: &str| rivet_load::facade::load::renamed::HeldColumn {
        name: name.into(),
        lays_out: false,
    };
    let adopts = |specs: &[TargetColumnSpec], overlap: (u64, u64)| {
        let mut f = full_load_left(5).with_columns("t", vec![held("id"), held("n")]);
        f.held.overlap = Some(overlap);
        adoptable(&f, "t", specs, Ownership::Own)
    };
    let (id, n) = (column("id", None), column("n", Some("1")));
    let told = [id.clone(), n.clone(), column("d", Some("7"))];
    assert!(adopts(&told, (2, 2)).unwrap());
    for (specs, overlap) in [
        (&told[..], (3, 2)),
        (&[id.clone(), n, column("d", None)], (2, 2)),
        (&[id, column("d", None), column("e", Some("7"))], (2, 1)),
    ] {
        let err = adopts(specs, overlap).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_LOAD_ADOPTION_COLUMN_MISMATCH", 5);
    }
}

/// A target table name is spliced into DDL: each dotted part must be a plain identifier.
#[test]
fn a_target_table_name_that_is_not_a_plain_identifier_is_refused() {
    let specs = spec(TargetStatus::Ok);
    for table in ["t", "orders_2026", "ds.orders", "_t"] {
        validate_specs(table, &specs).unwrap_or_else(|e| panic!("{table}: {e:#}"));
    }
    for table in [
        "",
        "t; DROP TABLE x",
        "ds.or`ders",
        "a b",
        "ds..t",
        ".t",
        "1t",
        "t-1",
        "t'--",
    ] {
        let err = validate_specs(table, &specs).expect_err(table).to_string();
        assert!(
            err.contains("not a plain (optionally dotted) SQL identifier"),
            "{table:?}: {err}"
        );
    }
}

/// The loader takes the plan's clustering when it names columns or was written, even as an empty list.
#[test]
fn the_bigquery_loader_takes_the_clustering_the_plan_states() {
    use plan::Clustering::{Auto, Written};
    let taken = |c: plan::Clustering| {
        let built = bigquery::build_bigquery_loader("p", "d", None, &c, "run").clustering;
        (built.columns().to_vec(), built.is_written())
    };
    let own = bigquery::BigQueryLoader::new("p", "d").clustering;
    assert_eq!(
        taken(Auto(vec![])),
        (own.columns().to_vec(), own.is_written())
    );
    assert_eq!(
        taken(Auto(vec!["a".into()])),
        (vec!["a".to_string()], false)
    );
    assert_eq!(taken(Written(vec![])), (vec![], true));
    assert_eq!(
        taken(Written(vec!["a".into()])),
        (vec!["a".to_string()], true)
    );
}

#[test]
fn a_full_load_table_with_other_columns_is_refused_untouched() {
    let f = FakeLoader {
        held: Held {
            overlap: Some((3, 1)),
            ..full_load_left(5).held
        },
        ..full_load_left(5)
    };
    let stop = load_incremental(&f).unwrap_err();
    assert_eq!(
        crate::error::error_code(&stop),
        Some("RIVET_LOAD_ADOPTION_COLUMN_MISMATCH")
    );
    assert_eq!(crate::error::classify_exit(&stop), 5);
    let err = format!("{stop:#}");
    assert!(
        err.contains("baseline") && err.contains("3 column"),
        "{err}"
    );
    assert!(calls(&f).is_empty(), "nothing renamed or appended");
}

#[test]
fn a_second_baseline_is_refused_only_over_a_log_that_holds_changes() {
    for (prior_changes, want) in [
        (true, Some("RIVET_LOAD_REBASELINE_OVER_CHANGES")),
        (false, None),
    ] {
        let f = FakeLoader {
            held: Held {
                prior_changes,
                ..full_load_left(5).held
            },
            ..full_load_left(5)
        };
        let told = crate::load::orchestrate::refuse_a_second_baseline(&f, "t");
        assert_eq!(told.err().and_then(|e| crate::error::error_code(&e)), want);
    }
}

#[test]
fn a_table_beside_an_existing_changelog_is_refused_untouched() {
    for (changes_rows, prior) in [(5, false), (9, false), (5, true)] {
        let f = FakeLoader {
            held: Held {
                prior_changes: prior,
                ..full_load_left(5).held
            },
            ..full_load_left(5)
        };
        f.held
            .kinds
            .borrow_mut()
            .insert("t__changes".into(), ObjectKind::Table);
        f.held
            .counts
            .borrow_mut()
            .insert("t__changes".into(), changes_rows);
        let err = format!("{:#}", load_incremental(&f).unwrap_err());
        assert!(err.contains("already exists"), "{err}");
        assert!(
            calls(&f).is_empty(),
            "{changes_rows}/{prior}: nothing touched"
        );
    }
}

/// A warehouse that never compacts has no base to merge into or flag rows in: its loader refuses both as a bug.
#[test]
fn a_compact_or_rebaseline_flag_on_a_warehouse_that_never_compacts_is_an_internal_stop() {
    let mut plan = crate::load_tests::test_plan(crate::load::plan::LoadMode::Cdc, "gs://b/p/");
    let never: Vec<_> = crate::targets::tests::every_target()
        .into_iter()
        .filter(|t| !t.base_support().compacts())
        .collect();
    assert!(!never.is_empty(), "a warehouse that never compacts");
    for target in never {
        plan.load.target = target;
        let loader = crate::targets::build_loader(&plan, "run", &Default::default());
        let pk = ["id".to_string()];
        let order = cdc::CompactOrder::Cursor(cdc::CursorKey::of("ts", &[]));
        for err in [
            loader.compact("t", &spec_ok(), &pk, order).map(|_| ()),
            loader
                .flag_absent_from_buffer("t", &spec_ok(), &pk)
                .map(|_| ()),
        ]
        .map(Result::unwrap_err)
        {
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_INTERNAL_LOAD_INVARIANT"),
                "{err:#}"
            );
        }
    }
}

#[test]
fn a_rename_that_loses_rows_is_reported() {
    struct ShortCopy(FakeLoader);
    impl TargetLoader for ShortCopy {
        fn fqtn(&self, t: &str) -> String {
            self.0.fqtn(t)
        }
        fn server(&self) -> String {
            self.0.server()
        }
        fn changes_has_prior_changes(&self, t: &str) -> Result<bool> {
            self.0.changes_has_prior_changes(t)
        }
        fn object_kind(&self, t: &str) -> Result<ObjectKind> {
            self.0.object_kind(t)
        }
        fn column_overlap(&self, t: &str, n: &[&str]) -> Result<(u64, u64)> {
            self.0.column_overlap(t, n)
        }
        fn held_types(&self, names: &[String]) -> Result<Vec<crate::load::HeldType>> {
            self.0.held_types(names)
        }

        fn look_at(&self, t: &str) -> Result<crate::load::looks::Look> {
            self.0.look_at(t)
        }
        fn column_names(&self, t: &str) -> Result<Vec<String>> {
            self.0.column_names(t)
        }
        fn same_column(&self, a: &str, b: &str) -> bool {
            self.0.same_column(a, b)
        }
        fn row_count(&self, t: &str) -> Result<u64> {
            Ok(self.0.row_count(t)? - u64::from(t.ends_with("__changes")))
        }
        fn rows_without(&self, t: &str, c: &str) -> Result<u64> {
            self.0.rows_without(t, c)
        }
        fn check_adoption(
            &self,
            t: &str,
            s: &[TargetColumnSpec],
            u: &[String],
            p: &[String],
        ) -> Result<()> {
            self.0.check_adoption(t, s, u, p)
        }
        fn adopt_as_changelog(&self, t: &str) -> Result<()> {
            self.0.adopt_as_changelog(t)
        }
        fn materialize(
            &self,
            t: &str,
            s: &[TargetColumnSpec],
            u: &[String],
            n: Option<u64>,
        ) -> Result<u64> {
            self.0.materialize(t, s, u, n)
        }
        fn append_changelog(
            &self,
            t: &str,
            s: &[TargetColumnSpec],
            u: &[String],
            p: &[String],
            over_held: Option<i64>,
        ) -> Result<u64> {
            self.0.append_changelog(t, s, u, p, over_held)
        }
        fn warehouse(&self) -> &'static dyn target::Warehouse {
            self.0.warehouse()
        }
        fn create_view(&self, t: &str, v: &str) -> Result<()> {
            self.0.create_view(t, v)
        }

        fn compact(
            &self,
            table: &str,
            _specs: &[TargetColumnSpec],
            _pk: &[String],
            _order: cdc::CompactOrder,
        ) -> Result<CompactReport> {
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_LOAD_INVARIANT,
                "`rivet compact` reached `{}`, which {:?} never compacts",
                self.fqtn(table),
                self.warehouse()
            )
        }

        fn flag_absent_from_buffer(
            &self,
            table: &str,
            _specs: &[TargetColumnSpec],
            _pk: &[String],
        ) -> Result<u64> {
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_LOAD_INVARIANT,
                "a base-and-buffer re-baseline reached `{}`, which {:?} never compacts",
                self.fqtn(table),
                self.warehouse()
            )
        }

        fn create_current_view(
            &self,
            table: &str,
            pk: &[&str],
            order: &cdc::CompactOrder,
        ) -> Result<()> {
            crate::load::create_current_view(self, table, pk, order)
        }

        fn shape(&self) -> Option<&dyn ShapeControl> {
            None
        }

        fn merges(&self) -> Option<&dyn crate::load::merge::MergeControl> {
            None
        }

        fn renames(&self) -> Option<&dyn renamed::RenameControl> {
            None
        }
    }
    let f = ShortCopy(full_load_left(5));
    let append = Append {
        loader: &f,
        table: "t",
        specs: &spec(TargetStatus::Ok),
        uris: &uris(),
        pk: &["id".to_string()],
        expected_delta: None,
        ownership: Ownership::Own,
        outranks_held: false,
        renames: &Default::default(),
    };
    let e = adopt_full_load_table(&append, false).unwrap_err();
    assert_eq!(
        (
            crate::error::error_code(&e),
            crate::error::classify_exit(&e)
        ),
        (Some("RIVET_LOAD_COPY_COUNT_MISMATCH"), 3)
    );
    let err = format!("{e:#}");
    assert!(err.contains("before the rename"), "{err}");
    assert_eq!(
        calls(&f.0),
        ["adopt t"],
        "nothing is appended after a short rename"
    );
}

#[test]
fn a_view_or_an_absent_name_is_not_adopted() {
    for kind in [ObjectKind::View, ObjectKind::Absent, ObjectKind::Other] {
        let f = FakeLoader {
            rows: 3,
            ..Default::default()
        };
        f.held.kinds.borrow_mut().insert("t".into(), kind);
        load_incremental(&f).unwrap();
        assert_eq!(calls(&f), ["append t"], "{kind:?}");
    }
}

/// What may stand at an append's two names: `(label, kind of <table>, kind of the log)`.
fn append_targets() -> Vec<(&'static str, ObjectKind, ObjectKind)> {
    use ObjectKind::{Absent, Other, Table, View};
    vec![
        ("view", View, Absent),
        ("view + log", View, Table),
        ("log only", Absent, Table),
        ("other object", Other, Absent),
    ]
}

/// The two append drivers over a fake holding `at_table` and `at_log`, in `dialect`.
fn appends_over(
    dialect: &'static dyn target::Warehouse,
    at_table: ObjectKind,
    at_log: ObjectKind,
    ownership: Ownership,
) -> Vec<(&'static str, FakeLoader, Result<CdcLoadReport>)> {
    let fake = || {
        FakeLoader {
            rows: 3,
            ..Default::default()
        }
        .speaking(dialect)
        .with_kind("t", at_table)
        .with_kind("t__changes", at_log)
        .with_rows("t__changes", 7)
    };
    let (inc, cdc) = (fake(), fake());
    let inc_out = load_incremental_as(&inc, ownership.clone());
    let cdc_out = run_load_cdc(
        Append {
            loader: &cdc,
            table: "t",
            specs: &spec(TargetStatus::Ok),
            uris: &uris(),
            pk: &["id".to_string()],
            expected_delta: Some(3),
            ownership: ownership.clone(),
            outranks_held: false,
            renames: &Default::default(),
        },
        crate::config::SourceType::Mysql,
        false,
    );
    vec![("incremental", inc, inc_out), ("cdc", cdc, cdc_out)]
}

const DIALECTS: [&dyn target::Warehouse; 3] = [
    &crate::bigquery::BigQuery,
    &crate::snowflake::Snowflake,
    &crate::clickhouse::ClickHouse,
];

/// An append never writes a view, a log or another object this ledger has no record of.
#[test]
fn an_append_onto_a_name_the_ledger_has_no_record_of_is_refused_untouched() {
    let mut wrote = Vec::new();
    for dialect in DIALECTS {
        for ownership in [Ownership::Foreign, Ownership::Unreadable] {
            for (label, at_table, at_log) in append_targets() {
                for (driver, f, out) in appends_over(dialect, at_table, at_log, ownership.clone()) {
                    let typed = out.as_ref().err().is_some_and(|e| e.is::<Refused>());
                    let writes = f.writes().borrow().clone();
                    if !(typed && writes.is_empty()) {
                        wrote.push((dialect, ownership.clone(), driver, label, writes));
                    }
                }
            }
        }
    }
    assert!(
        wrote.is_empty(),
        "(dialect, ownership, driver, what stands at the target, warehouse writes): {wrote:?}"
    );
}

/// The same targets under a ledger that vouches for them load as before.
#[test]
fn an_append_onto_its_own_names_or_free_ones_is_unchanged() {
    let landed = vec!["append t".to_string(), "view t".to_string()];
    for dialect in DIALECTS {
        for (label, at_table, at_log) in append_targets() {
            for (driver, f, out) in appends_over(dialect, at_table, at_log, Ownership::Own) {
                out.unwrap_or_else(|e| panic!("{driver} {label}: {e:#}"));
                assert_eq!(*f.writes().borrow(), landed, "{driver} {label}");
            }
        }
        for ownership in [Ownership::Foreign, Ownership::Unreadable] {
            for (driver, f, out) in appends_over(
                dialect,
                ObjectKind::Absent,
                ObjectKind::Absent,
                ownership.clone(),
            ) {
                out.unwrap_or_else(|e| panic!("{driver} free names {ownership:?}: {e:#}"));
                assert_eq!(*f.writes().borrow(), landed, "{driver} free names");
            }
        }
    }
}

/// The question's own answers: who is asked, which names, and the words of each refusal.
#[test]
fn the_pre_write_question_names_the_object_the_verb_and_the_way_out() {
    let holding = |names: &[&str]| {
        names.iter().fold(FakeLoader::default(), |f, name| {
            f.with_kind(name, ObjectKind::View)
        })
    };
    let said = |names: &[&str], appends, ownership| {
        ensure_target_own(&holding(names), "t", appends, ownership)
            .map_err(|e| (crate::error::classify_exit(&e), format!("{e:#}")))
    };
    let foreign = |verb: &str, name: &str| {
        Err((
            5,
            format!(
                "refusing to {verb} `db.{name}`: it exists, and this state DB's load ledger \
                 has no record of a successful rivet load into it — it may hold someone else's \
                 data, or what a first rivet load that never completed left behind (such a \
                 load consumed no run, so the next load delivers its rows again), or what rivet \
                 loaded before this state was put back from an older copy (then `rivet state \
                 reset -c <config> --export <name>` and `rivet run` deliver the whole table \
                 again for the next load). It is a view and holds no rows of its own: drop it, do not rename it, and then drop or \
                 rename its change log `db.{name}__changes` when there is one. Or load into \
                 another table"
            ),
        ))
    };
    assert_eq!(
        said(&["t"], true, Ownership::Foreign),
        foreign("replace", "t")
    );
    let table = FakeLoader::default().with_kind("t", ObjectKind::Table);
    let of_table = ensure_target_own(&table, "t", false, Ownership::Foreign).unwrap_err();
    assert!(
        format!("{of_table:#}").ends_with("Drop or rename it, or load into another table"),
        "{of_table:#}"
    );
    assert_eq!(
        said(&["t__changes"], true, Ownership::Foreign),
        foreign("append to", "t__changes")
    );
    assert_eq!(
        said(&["t"], false, Ownership::Foreign),
        foreign("overwrite", "t")
    );
    assert_eq!(
        said(&["t__changes"], false, Ownership::Foreign),
        Ok(()),
        "a whole-table load does not write the log"
    );
    assert_eq!(said(&[], true, Ownership::Foreign), Ok(()), "free names");
    let (exit, unreadable) = said(&["t__changes"], true, Ownership::Unreadable).unwrap_err();
    assert_eq!(
        exit, 1,
        "an unanswering ledger is the environment's failure"
    );
    assert!(
        unreadable.starts_with(
            "refusing to append to `db.t__changes`: it exists, and the load ledger could \
             not be read to confirm rivet loaded it, so"
        ),
        "{unreadable}"
    );
    ensure_target_own(&FakeLoader::probe_fails("503"), "t", true, Ownership::Own)
        .expect("a ledger that vouches costs no warehouse probe");
    assert!(
        ensure_target_own(
            &FakeLoader::probe_fails("503"),
            "t",
            true,
            Ownership::Foreign
        )
        .is_err(),
        "a probe that will not answer is not a free name"
    );
}

/// A table that itself says rivet made it is rivet's whatever the ledger knows, and one that does not say so is refused.
#[test]
fn a_table_that_says_rivet_made_it_needs_no_ledger_row() {
    let table = |says| {
        let mut held = FakeLoader::default().with_kind("t", ObjectKind::Table);
        held.held.says_rivets = Some(says);
        held
    };
    for ownership in [Ownership::Foreign, Ownership::Unreadable] {
        let ask = |says| ensure_target_own(&table(says), "t", true, ownership.clone());
        ask(true).expect("the table vouches for itself");
        assert!(ask(false).is_err(), "{ownership:?}");
    }
    ensure_target_own(&table(false), "t", true, Ownership::Own).expect("the ledger vouches");
}

/// The buffer append asks the same question.
#[test]
fn a_buffer_append_onto_a_base_or_buffer_the_ledger_has_no_record_of_is_refused() {
    let buffer = |f: &FakeLoader, ownership| {
        run_load_buffer(
            Append {
                loader: f,
                table: "t",
                specs: &spec(TargetStatus::Ok),
                uris: &uris(),
                pk: &["id".into()],
                expected_delta: Some(3),
                ownership,
                outranks_held: false,
                renames: &Default::default(),
            },
            "CDC",
        )
    };
    let fake = |name: &str| {
        FakeLoader {
            rows: 3,
            ..Default::default()
        }
        .with_kind(name, ObjectKind::Table)
    };
    for ownership in [Ownership::Foreign, Ownership::Unreadable] {
        for name in ["t", "t__changes"] {
            let f = fake(name);
            let err = buffer(&f, ownership.clone()).unwrap_err();
            assert!(err.is::<Refused>(), "{name} {ownership:?}: {err:#}");
            assert!(
                format!("{err:#}").contains(&format!("`db.{name}`: it exists")),
                "{err:#}"
            );
            assert!(f.writes().borrow().is_empty(), "{name} {ownership:?}");
        }
    }
    for name in ["t", "t__changes"] {
        let f = fake(name);
        buffer(&f, Ownership::Own).unwrap();
        assert_eq!(*f.writes().borrow(), ["append t"], "{name}");
    }
    let free = FakeLoader {
        rows: 3,
        ..Default::default()
    };
    buffer(&free, Ownership::Foreign).unwrap();
    assert_eq!(*free.writes().borrow(), ["append t"], "free names");
}

/// A base replaced while its buffer still holds rows is refused by name.
#[test]
fn a_whole_table_pass_over_a_buffered_base_is_refused_until_the_buffer_is_dealt_with() {
    let first_cycle = FakeLoader::default();
    refuse_stale_buffer(&first_cycle, "t", true).unwrap();

    let compacted = FakeLoader {
        held: Held {
            kinds: RefCell::new([("t__changes".to_string(), ObjectKind::Table)].into()),
            ..Default::default()
        },
        ..Default::default()
    };
    refuse_stale_buffer(&compacted, "t", true).unwrap();

    let buffered = FakeLoader {
        held: Held {
            kinds: RefCell::new([("t__changes".to_string(), ObjectKind::Table)].into()),
            counts: RefCell::new([("t__changes".to_string(), 7)].into()),
            ..Default::default()
        },
        ..Default::default()
    };
    refuse_stale_buffer(&buffered, "t", false)
        .expect("a changelog + view layout has no base to replace");
    let stop =
        refuse_stale_buffer(&buffered, "t", true).expect_err("a buffered base refuses the pass");
    assert!(stop.is::<Refused>(), "the stop is typed where it is raised");
    assert!(
        refuse_stale_buffer(&FakeLoader::probe_fails("503"), "t", true)
            .unwrap_err()
            .is::<Refused>(),
        "a probe that will not answer stops before the write too"
    );
    let why = format!("{stop:#}");
    assert!(
        why.contains("`db.t__changes` still holds 7 change row(s) from BEFORE it")
            && why.contains("run `rivet compact` first")
            && why.contains("drop `db.t__changes`")
            && why.contains("nothing was consumed"),
        "{why}"
    );
}

#[test]
fn object_kind_probe_codes_decode_and_unknown_codes_fail() {
    assert_eq!(ObjectKind::from_probe(0).unwrap(), ObjectKind::Absent);
    assert_eq!(ObjectKind::from_probe(1).unwrap(), ObjectKind::Table);
    assert_eq!(ObjectKind::from_probe(2).unwrap(), ObjectKind::View);
    assert_eq!(ObjectKind::from_probe(4).unwrap(), ObjectKind::Other);
    assert!(ObjectKind::from_probe(3).is_err());
}

/// Whether the fs store still holds an object under bucket-relative `rel`.
fn prefix_populated(store: &GcsStore, rel: &str) -> bool {
    !store.list_files(rel).unwrap().is_empty()
}

#[test]
fn gc_orphans_refuses_the_bucket_root_and_spares_siblings() {
    let dir = tempfile::tempdir().unwrap();
    for rel in ["exportA/part.parquet", "innocent-neighbour/keep.parquet"] {
        let obj = dir.path().join(rel);
        std::fs::create_dir_all(obj.parent().unwrap()).unwrap();
        std::fs::write(obj, b"x").unwrap();
    }
    let store = GcsStore::open_fs(dir.path().to_str().unwrap()).unwrap();

    assert!(
        reconcile::gc_orphans(&store, "gs://bucket/", &[], false, &Default::default()).is_err(),
        "gc_orphans must REFUSE a bucket-root prefix, not list+delete the whole bucket"
    );
    assert!(prefix_populated(&store, "exportA"), "exportA must survive");
    assert!(
        prefix_populated(&store, "innocent-neighbour"),
        "an unrelated neighbour export must survive the refused root cleanup"
    );
}

/// A committed run `run` whose one part is `part`.
pub(crate) fn run_manifest(run: &str, part: &str) -> crate::manifest::RunManifest {
    use crate::manifest::*;
    RunManifest {
        manifest_version: MANIFEST_VERSION,
        run_id: run.into(),
        export_name: "orders".into(),
        export_family: "orders".into(),
        mode: "cdc".into(),
        started_at: "2026-08-21T00:00:00Z".into(),
        finished_at: "2026-08-21T00:01:00Z".into(),
        status: ManifestStatus::Success,
        source: ManifestSource {
            engine: "postgres".into(),
            schema: Some("public".into()),
            table: Some("orders".into()),
            extraction: None,
        },
        destination: ManifestDestination {
            kind: "gcs".into(),
            uri: "gs://b/base".into(),
        },
        format: "parquet".into(),
        compression: "zstd".into(),
        schema_fingerprint: "xxh3:0123456789abcdef".into(),
        row_count: 1,
        part_count: 1,
        parts: vec![ManifestPart {
            part_id: 0,
            path: part.into(),
            rows: 1,
            size_bytes: 1,
            content_fingerprint: "xxh3:0123456789abcdef".into(),
            content_md5: String::new(),
            status: PartStatus::Committed,
        }],
        column_checksums: None,
        checksum_render: None,
        checksum_key_column: None,
        nulled_cells: None,
        filled_columns: None,
        renamed_columns: None,
        row_hash: None,
        split_window: None,
    }
}

/// The one-column spec, for a driver-level test in a sibling module.
pub(crate) fn spec_ok() -> Vec<TargetColumnSpec> {
    spec(TargetStatus::Ok)
}

fn spec(status: TargetStatus) -> Vec<TargetColumnSpec> {
    vec![TargetColumnSpec {
        column_name: "id".into(),
        target_type: crate::types::target::BqType::Int64.into(),
        autoload_type: crate::types::target::BqType::Int64.into(),
        status,
        note: None,
        cast_sql: None,
        fill: None,
        read_from: None,
    }]
}
fn uris() -> Vec<String> {
    vec!["gs://b/p/x.parquet".into()]
}
/// Runs that declare rows but whose files are gone must never empty the table.
#[test]
fn missing_files_for_declared_rows_refuse_before_any_write() {
    for expected in [Some(50), None] {
        let f = FakeLoader::default();
        let err = run_load(
            &f,
            "t",
            &spec(TargetStatus::Ok),
            &[],
            expected,
            Ownership::Own,
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("refusing rather than emptying the table"),
            "{err}"
        );
        assert!(
            f.seen.materialized.borrow().is_empty(),
            "nothing may be written"
        );
    }
}

/// A full load whose newest run exported nothing hands the loader an empty file list, and the count gate still holds the table to the run's own total.
#[test]
fn an_empty_file_list_reaches_the_loader_and_the_count_gate_still_applies() {
    let empty = FakeLoader::default();
    run_load(
        &empty,
        "t",
        &spec(TargetStatus::Ok),
        &[],
        Some(0),
        Ownership::Own,
    )
    .expect("an empty newest run empties the table");
    assert_eq!(*empty.seen.materialized.borrow(), ["t"]);
    let stale = FakeLoader {
        rows: 3,
        ..Default::default()
    };
    assert!(
        run_load(
            &stale,
            "t",
            &spec(TargetStatus::Ok),
            &[],
            Some(0),
            Ownership::Own
        )
        .is_err(),
        "a table left holding rows the run says are gone fails the gate"
    );
}

#[test]
fn fail_spec_bails_before_materialize() {
    let f = FakeLoader::default();
    assert!(
        run_load(
            &f,
            "t",
            &spec(TargetStatus::Fail),
            &uris(),
            Some(10),
            Ownership::Own
        )
        .is_err()
    );
    assert!(f.seen.materialized.borrow().is_empty());
}

#[test]
fn count_mismatch_bails() {
    let f = FakeLoader {
        rows: 7,
        ..Default::default()
    };
    let err = run_load(
        &f,
        "t",
        &spec(TargetStatus::Ok),
        &uris(),
        Some(10),
        Ownership::Own,
    )
    .unwrap_err()
    .to_string();
    assert!(err.contains("count validation failed"), "{err}");
}

#[test]
fn an_exact_count_reports_the_table_it_landed() {
    let r = run_load(
        &fake_loader(10),
        "t",
        &spec(TargetStatus::Ok),
        &uris(),
        Some(10),
        Ownership::Own,
    )
    .unwrap();
    assert_eq!((r.rows_loaded, r.target_table.as_str()), (10, "db.t"));
}

#[test]
fn none_expected_skips_the_gate() {
    let f = FakeLoader {
        rows: 999,
        ..Default::default()
    };
    assert!(
        run_load(
            &f,
            "t",
            &spec(TargetStatus::Ok),
            &uris(),
            None,
            Ownership::Own
        )
        .is_ok()
    );
}

#[test]
fn cdc_delta_mismatch_bails_without_view() {
    let f = FakeLoader {
        rows: 3,
        ..Default::default()
    };
    let err = run_load_cdc(
        Append {
            loader: &f,
            table: "t",
            specs: &spec(TargetStatus::Ok),
            uris: &uris(),
            pk: &["id".into()],
            expected_delta: Some(5),
            ownership: Ownership::Own,
            outranks_held: false,
            renames: &Default::default(),
        },
        crate::config::SourceType::Mysql,
        false,
    )
    .unwrap_err();
    assert_eq!(
        crate::error::error_code(&err),
        Some("RIVET_LOAD_COUNT_MISMATCH")
    );
    let err = err.to_string();
    assert!(err.contains("CDC count validation failed"), "{err}");
    assert!(
        f.seen.views.borrow().is_empty(),
        "view must not be built on a failed gate"
    );
}

/// A count mismatch is an integrity failure on every load path, whatever the table is called.
#[test]
fn a_buffer_count_mismatch_exits_as_integrity_even_on_a_table_named_like_a_network_error() {
    let f = FakeLoader {
        rows: 3,
        ..Default::default()
    };
    let err = run_load_buffer(
        Append {
            loader: &f,
            table: "dns_log",
            specs: &spec(TargetStatus::Ok),
            uris: &uris(),
            pk: &["id".into()],
            expected_delta: Some(5),
            ownership: Ownership::Own,
            outranks_held: false,
            renames: &Default::default(),
        },
        "incremental",
    )
    .unwrap_err();
    assert_eq!(
        crate::error::classify_exit(&err),
        3,
        "an uncoded mismatch read `dns` in the table name as a network error and exited 2 \
         (retry): {err:#}"
    );
    assert!(format!("{err:#}").contains("incremental count validation failed"));
}

/// The buffer append has the same count gate as the changelog append.
#[test]
fn buffer_delta_mismatch_bails_and_an_exact_delta_reports() {
    let f = FakeLoader {
        rows: 3,
        ..Default::default()
    };
    let err = run_load_buffer(
        Append {
            loader: &f,
            table: "t",
            specs: &spec(TargetStatus::Ok),
            uris: &uris(),
            pk: &["id".into()],
            expected_delta: Some(5),
            ownership: Ownership::Own,
            outranks_held: false,
            renames: &Default::default(),
        },
        "CDC",
    )
    .unwrap_err();
    assert_eq!(
        crate::error::error_code(&err),
        Some("RIVET_LOAD_COUNT_MISMATCH")
    );
    let err = err.to_string();
    assert!(err.contains("CDC count validation failed"), "{err}");

    let ok = run_load_buffer(
        Append {
            loader: &f,
            table: "t",
            specs: &spec(TargetStatus::Ok),
            uris: &uris(),
            pk: &["id".into()],
            expected_delta: Some(3),
            ownership: Ownership::Own,
            outranks_held: false,
            renames: &Default::default(),
        },
        "CDC",
    )
    .expect("an exact delta passes the gate");
    assert_eq!(ok.rows_appended, 3);
    assert!(
        f.seen.views.borrow().is_empty(),
        "the buffer layout builds no view"
    );
}

#[test]
fn cdc_match_builds_the_view() {
    let f = FakeLoader {
        rows: 5,
        ..Default::default()
    };
    let r = run_load_cdc(
        Append {
            loader: &f,
            table: "t",
            specs: &spec(TargetStatus::Ok),
            uris: &uris(),
            pk: &["id".into()],
            expected_delta: Some(5),
            ownership: Ownership::Own,
            outranks_held: false,
            renames: &Default::default(),
        },
        crate::config::SourceType::Mysql,
        false,
    )
    .unwrap();
    assert_eq!(r.rows_appended, 5);
    assert_eq!(*f.seen.views.borrow(), vec!["t".to_string()]);
    assert_eq!(r.changes_table, "db.t__changes");
}

#[test]
fn build_bigquery_loader_wires_partition_and_cluster_keys() {
    let daily = plan::TablePartition {
        key: plan::PartitionKey::Time {
            column: Some("ts".into()),
            granularity: plan::Granularity::Day,
        },
        expr: "TIMESTAMP_TRUNC(ts, DAY)".into(),
        expiration_days: None,
        require_filter: false,
    };
    let written = plan::Clustering::Written(vec!["customer_id".into(), "region".into()]);
    let l = bigquery::build_bigquery_loader("proj", "ds", Some(&daily), &written, "run-1");
    assert_eq!(l.cluster_by(), ["customer_id", "region"]);
    assert!(l.clustering.is_written());
    assert_eq!(l.partition.as_ref(), Some(&daily));

    let auto = plan::Clustering::Auto(vec![]);
    let bare = bigquery::build_bigquery_loader("proj", "ds", None, &auto, "run-1");
    assert!(bare.cluster_by().is_empty());
    assert!(!bare.clustering.is_written());
    assert!(bare.partition.is_none());
}

#[test]
fn split_object_uri_parses_bucket_and_bucket_relative_key() {
    assert_eq!(split_object_uri("gs://b/p").unwrap(), ("b", "p"));
    assert_eq!(
        split_object_uri("gs://bucket/a/b/c.parquet").unwrap(),
        ("bucket", "a/b/c.parquet"),
        "only the FIRST '/' splits bucket from key; the rest is the key"
    );
    assert_eq!(
        split_object_uri("s3://b/p").unwrap(),
        ("b", "p"),
        "an S3 part"
    );
    assert_eq!(
        split_object_uri("az://c/p").unwrap(),
        ("c", "p"),
        "an Azure part"
    );
    assert!(
        split_object_uri("http://b/p").is_err(),
        "a scheme no store writes is rejected"
    );
    assert!(
        split_object_uri("gs://bucket-only").is_err(),
        "a bucket with no '/' has no (bucket, key) split"
    );
    for root in ["gs://bucket/", "gs://bucket//", "gs://bucket///"] {
        assert!(
            split_object_uri(root).is_err(),
            "bucket-root prefix {root:?} must be refused, not parsed to an empty (root) key"
        );
    }
    assert_eq!(
        split_object_uri("gs://b/exports/").unwrap(),
        ("b", "exports/")
    );
}

#[test]
fn cdc_empty_pk_bails() {
    let f = FakeLoader::default();
    assert!(
        run_load_cdc(
            Append {
                loader: &f,
                table: "t",
                specs: &spec(TargetStatus::Ok),
                uris: &uris(),
                pk: &[],
                expected_delta: None,
                ownership: Ownership::Own,
                outranks_held: false,
                renames: &Default::default(),
            },
            crate::config::SourceType::Mysql,
            false
        )
        .is_err()
    );
    assert!(f.seen.appended.borrow().is_empty());
}

#[test]
fn a_uri_with_a_quote_backslash_or_control_char_bails_before_the_driver_runs() {
    for bad in [
        "gs://b/p/x'; drop table t --.parquet",
        "gs://b/p/x\\.parquet",
        "gs://b/p/x\n.parquet",
    ] {
        let f = FakeLoader {
            rows: 1,
            ..Default::default()
        };
        let uris = vec![bad.to_string()];
        assert!(
            run_load(
                &f,
                "t",
                &spec(TargetStatus::Ok),
                &uris,
                Some(1),
                Ownership::Own
            )
            .is_err(),
            "run_load must reject the injection URI {bad:?}"
        );
        assert!(
            f.seen.materialized.borrow().is_empty(),
            "the driver must not be reached for {bad:?}"
        );
        assert!(
            run_load_cdc(
                Append {
                    loader: &f,
                    table: "t",
                    specs: &spec(TargetStatus::Ok),
                    uris: &uris,
                    pk: &["id".to_string()],
                    expected_delta: Some(1),
                    ownership: Ownership::Own,
                    outranks_held: false,
                    renames: &Default::default(),
                },
                crate::config::SourceType::Mysql,
                false
            )
            .is_err(),
            "run_load_cdc must reject the injection URI {bad:?}"
        );
        assert!(
            f.seen.appended.borrow().is_empty(),
            "the CDC driver must not be reached for {bad:?}"
        );
    }
    assert!(ensure_safe_load_uris(&uris()).is_ok());
}

#[test]
fn incremental_cursor_not_in_specs_bails_before_append() {
    let f = FakeLoader::default();
    let err = run_load_incremental(
        Append {
            loader: &f,
            table: "t",
            specs: &spec(TargetStatus::Ok),
            uris: &uris(),
            pk: &["id".to_string()],
            expected_delta: None,
            ownership: Ownership::Own,
            outranks_held: false,
            renames: &Default::default(),
        },
        "updated_at",
        false,
    )
    .unwrap_err()
    .to_string();
    assert!(
        err.contains("updated_at") && err.contains("not one of the exported columns"),
        "{err}"
    );
    assert!(
        f.seen.appended.borrow().is_empty(),
        "nothing appended before the bail"
    );
}

#[test]
fn incremental_hostile_pk_is_refused_before_the_view_splice() {
    let f = FakeLoader::default();
    let err = run_load_incremental(
        Append {
            loader: &f,
            table: "t",
            specs: &spec(TargetStatus::Ok),
            uris: &uris(),
            pk: &["id) OR (1=1) --".to_string()],
            expected_delta: None,
            ownership: Ownership::Own,
            outranks_held: false,
            renames: &Default::default(),
        },
        "id",
        false,
    )
    .unwrap_err()
    .to_string();
    assert!(
        err.contains("not a plain SQL identifier") && err.contains("PARTITION BY"),
        "incremental load must refuse a non-identifier PK before splicing it into the view; got: {err}"
    );
    assert!(
        f.seen.appended.borrow().is_empty() && f.seen.views.borrow().is_empty(),
        "must bail before appending or building the view"
    );
}

/// The code and exit class a failed driver call carries.
fn coded<T: std::fmt::Debug>(r: Result<T>) -> (Option<&'static str>, i32) {
    let e = r.unwrap_err();
    (
        crate::error::error_code(&e),
        crate::error::classify_exit(&e),
    )
}

/// A Snowflake decimal(38,38) is refused by its code before any warehouse write.
#[test]
fn a_snowflake_decimal_past_scale_37_is_refused_before_any_write() {
    let rivet_type = crate::types::RivetType::Decimal {
        precision: 38,
        scale: 38,
    };
    let specs = vec![
        crate::types::target::ExportTarget::Snowflake.resolve_column(
            crate::types::target::TargetInput {
                column_name: "c",
                rivet_type: &rivet_type,
                arrow_type: None,
                fidelity: crate::types::derive_fidelity(&rivet_type),
                declared_json: false,
            },
        ),
    ];
    let f = fake_loader(3);
    let err = run_load(&f, "t", &specs, &uris(), Some(3), Ownership::Own).unwrap_err();
    assert!(err.is::<Refused>(), "{err:#}");
    assert_eq!(
        (
            crate::error::error_code(&err),
            crate::error::classify_exit(&err)
        ),
        (Some("RIVET_LOAD_COLUMN_TYPE_UNSUPPORTED"), 1)
    );
    assert!(f.seen.materialized.borrow().is_empty());
}

/// Every stop of the whole-table driver before its write names its code, and stays a `Refused`.
#[test]
fn each_whole_table_stop_carries_its_code() {
    let full = |f: &FakeLoader, specs: &[TargetColumnSpec], uris: &[String]| {
        run_load(f, "t", specs, uris, Some(3), Ownership::Own)
    };
    let mut odd = spec(TargetStatus::Ok);
    odd[0].column_name = "a b".into();
    let cases: [(Result<LoadReport>, &str, i32); 6] = [
        (
            full(&fake_loader(3), &odd, &uris()),
            "RIVET_LOAD_IDENTIFIER_UNSAFE",
            1,
        ),
        (
            full(&fake_loader(3), &spec(TargetStatus::Fail), &uris()),
            "RIVET_LOAD_COLUMN_TYPE_UNSUPPORTED",
            1,
        ),
        (
            full(&fake_loader(3), &[], &uris()),
            "RIVET_INTERNAL_LOAD_INVARIANT",
            6,
        ),
        (
            full(&fake_loader(3), &spec(TargetStatus::Ok), &[]),
            "RIVET_LOAD_RUN_NOT_LOADABLE",
            5,
        ),
        (
            full(
                &fake_loader(3),
                &spec(TargetStatus::Ok),
                &["gs://b/p/x'.parquet".to_string()],
            ),
            "RIVET_LOAD_STAGING_OBJECT_UNSAFE",
            5,
        ),
        (
            full(
                &fake_loader(3).with_kind("t", ObjectKind::View),
                &spec(TargetStatus::Ok),
                &uris(),
            ),
            "RIVET_LOAD_TARGET_OBJECT_CONFLICT",
            5,
        ),
    ];
    for (r, code, exit) in cases {
        let e = r.unwrap_err();
        assert!(e.is::<Refused>(), "{code}: a stop before the write: {e:#}");
        assert_eq!(
            (
                crate::error::error_code(&e),
                crate::error::classify_exit(&e)
            ),
            (Some(code), exit),
            "{e:#}"
        );
    }
}

/// Every stop of the append drivers before their write names its code.
#[test]
fn each_append_stop_carries_its_code() {
    let cdc = |f: &FakeLoader, pk: &[String]| {
        run_load_cdc(
            Append {
                loader: f,
                table: "t",
                specs: &spec(TargetStatus::Ok),
                uris: &uris(),
                pk,
                expected_delta: Some(3),
                ownership: Ownership::Own,
                outranks_held: false,
                renames: &Default::default(),
            },
            crate::config::SourceType::Postgres,
            false,
        )
    };
    assert_eq!(
        coded(cdc(&fake_loader(3), &[])),
        (Some("RIVET_LOAD_PRIMARY_KEY_MISSING"), 1)
    );
    assert_eq!(
        coded(cdc(&fake_loader(3), &["a b".to_string()])),
        (Some("RIVET_LOAD_IDENTIFIER_UNSAFE"), 1)
    );
    let inc = run_load_incremental(
        Append {
            loader: &fake_loader(3),
            table: "t",
            specs: &spec(TargetStatus::Ok),
            uris: &uris(),
            pk: &["id".to_string()],
            expected_delta: Some(3),
            ownership: Ownership::Own,
            outranks_held: false,
            renames: &Default::default(),
        },
        "updated_at",
        false,
    );
    assert_eq!(coded(inc), (Some("RIVET_LOAD_KEY_COLUMN_INVALID"), 1));
    let drifted = changelog_with(ChangelogDrift::Partition {
        existing: "`ts` by day".into(),
        declared: "`ts` by month".into(),
        bytes: None,
    });
    assert_eq!(
        coded(load_incremental(&drifted)),
        (Some("RIVET_LOAD_CHANGELOG_PARTITION_CHANGED"), 5)
    );
    let both = full_load_left(3).with_kind("t__changes", ObjectKind::Table);
    assert_eq!(
        coded(load_incremental(&both)),
        (Some("RIVET_LOAD_TARGET_OBJECT_CONFLICT"), 5)
    );
}

/// The ownership and buffer checks every load asks before its first write name their codes.
#[test]
fn the_pre_write_ownership_and_buffer_checks_carry_their_codes() {
    let table = || fake_loader(3).with_kind("t", ObjectKind::Table);
    assert_eq!(
        coded(ensure_target_own(
            &table(),
            "t",
            false,
            Ownership::Unreadable
        )),
        (Some("RIVET_LOAD_LEDGER_UNREADABLE"), 1)
    );
    assert_eq!(
        coded(ensure_target_own(&table(), "t", false, Ownership::Foreign)),
        (Some("RIVET_LOAD_TARGET_NOT_RIVETS"), 5)
    );
    let buffered = fake_loader(3)
        .with_kind("t__changes", ObjectKind::Table)
        .with_rows("t__changes", 2);
    let e = refuse_stale_buffer(&buffered, "t", true).unwrap_err();
    assert!(e.is::<Refused>());
    assert_eq!(
        crate::error::error_code(&e),
        Some("RIVET_LOAD_BUFFER_NOT_COMPACTED")
    );
    assert_eq!(crate::error::classify_exit(&e), 5);
}

fn probe_config(load: &str, second_credentials: Option<&str>) -> crate::config::Config {
    let second = second_credentials
        .map(|f| format!("      credentials_file: {f}\n"))
        .unwrap_or_default();
    crate::config::Config::from_yaml(&format!(
        "source:\n  type: postgres\n  url: \"postgresql://localhost/test\"\nexports:\n  \
         - name: a\n    table: a\n    mode: full\n    format: parquet\n    destination:\n      \
         type: gcs\n      bucket: b\n      prefix: a/\n  \
         - name: b\n    table: b\n    mode: full\n    format: parquet\n    destination:\n      \
         type: gcs\n      bucket: b\n      prefix: b/\n{second}{load}"
    ))
    .unwrap()
}

const BQ_LOAD: &str = "load:\n  target: bigquery\n  project: p\n  dataset: d\n";
const SF_LOAD: &str = "load:\n  target: snowflake\n  account: a\n  user: u\n  \
                       private_key_path: /k.p8\n  warehouse: w\n  database: d\n  schema: s\n  \
                       storage_integration: si\n";
const TEST_BUDGET: std::time::Duration = std::time::Duration::from_secs(10);

const DATASET_BODY: &str = "{\"location\":\"US\"}";
const ACCESS_DENIED_BODY: &str = "{\"error\":{\"code\":403,\"message\":\"Access Denied: Dataset p:d: \
     Permission bigquery.datasets.get denied\",\"errors\":[{\"reason\":\"accessDenied\"}]}}";
const RATE_LIMITED_BODY: &str = "{\"error\":{\"code\":403,\"message\":\"slow down\",\"errors\":[{\"reason\":\"rateLimitExceeded\"}]}}";

fn probed(cfg: &crate::config::Config, status: u16) -> (Result<()>, usize) {
    probed_with(cfg, status, DATASET_BODY)
}

fn probed_with(
    cfg: &crate::config::Config,
    status: u16,
    body: &'static str,
) -> (Result<()>, usize) {
    use crate::bq_rest::stand::{Stand, json};
    let stand = Arc::new(Stand::start(move |_, _| json(status, body)));
    let api = Arc::clone(&stand);
    let ask: Arc<dyn Ask> = Arc::new(move |_, _| {
        Ok(bigquery::refused_bigquery_dataset(
            api.api().dataset_state("d")?,
            "p",
            "d",
        ))
    });
    let out = probe_with(
        cfg,
        &cfg.exports,
        TEST_BUDGET,
        crate::targets::targets().as_ref(),
        ask,
    );
    (out, stand.asked("/datasets/d"))
}

/// `probe_with` over an `ask` that counts its questions and answers `answer` to each.
fn counted(
    cfg: &crate::config::Config,
    answer: impl Fn() -> Result<Option<Missing>> + Send + Sync + 'static,
) -> (Result<()>, usize) {
    let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = Arc::clone(&count);
    let ask: Arc<dyn Ask> = Arc::new(move |_, _| {
        seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        answer()
    });
    let out = probe_with(
        cfg,
        &cfg.exports,
        TEST_BUDGET,
        crate::targets::targets().as_ref(),
        ask,
    );
    (out, count.load(std::sync::atomic::Ordering::SeqCst))
}

/// A dataset the project does not hold is refused with the load's code and the pinned text.
#[test]
fn a_missing_bigquery_dataset_is_refused_by_check_with_the_loads_code() {
    let (out, asked) = probed(&probe_config(BQ_LOAD, None), 404);
    let e = out.unwrap_err();
    assert_eq!(
        crate::error::error_code(&e),
        Some("RIVET_LOAD_WAREHOUSE_REJECTED")
    );
    assert_eq!(
        e.to_string(),
        "BigQuery dataset `p:d` does not exist, so `rivet load` would fail its first job with \
         `Not found: Dataset`; rivet does not create datasets. Create it in the location of \
         the staging bucket (`bq mk -d p:d`), then re-run `rivet check`"
    );
    assert_eq!(asked, 1);
}

/// An existing dataset passes; an answer that cannot say (401, a 403 that is not `accessDenied`) is a warning, never a refusal.
#[test]
fn a_held_dataset_passes_and_an_answer_that_cannot_say_is_not_a_refusal() {
    for (status, body) in [
        (200, DATASET_BODY),
        (403, DATASET_BODY),
        (403, RATE_LIMITED_BODY),
        (401, DATASET_BODY),
    ] {
        let (out, asked) = probed_with(&probe_config(BQ_LOAD, None), status, body);
        assert!(out.is_ok(), "{status}: {out:?}");
        assert_eq!(asked, 1, "{status}");
    }
}

/// A dataset that exists and refuses the credential is refused with the code of the load's first request, and its remedy is a grant.
#[test]
fn a_bigquery_dataset_that_refuses_the_credential_is_refused_with_a_grant_remedy() {
    let (out, asked) = probed_with(&probe_config(BQ_LOAD, None), 403, ACCESS_DENIED_BODY);
    let e = out.unwrap_err();
    let loaded = crate::bq_rest::stand::Stand::start(|_, _| {
        crate::bq_rest::stand::json(403, ACCESS_DENIED_BODY)
    })
    .api()
    .table_metadata("d", "t")
    .unwrap_err();
    assert_eq!(
        crate::error::error_code(&e),
        crate::error::error_code(&loaded),
        "check and the load's first request carry one code"
    );
    assert_eq!(
        crate::error::classify_exit(&e),
        crate::error::classify_exit(&loaded),
        "check and the load's first request exit in one class"
    );
    assert_eq!(
        e.to_string(),
        "BigQuery dataset `p:d` refuses this credential (`datasets.get` answered \
         `accessDenied`), so `rivet load` would be refused on its first request with `Access \
         Denied`; the dataset is not missing and `bq mk` is not the remedy. Grant the credential's \
         principal `roles/bigquery.dataEditor` on the dataset (it holds \
         `bigquery.datasets.get` and `bigquery.tables.create`) and `roles/bigquery.jobUser` \
         on the project, then re-run `rivet check`"
    );
    assert_eq!(asked, 1);
}

/// One question per distinct credential, not per export.
#[test]
fn the_dataset_is_asked_once_per_distinct_credential() {
    assert_eq!(probed(&probe_config(BQ_LOAD, None), 200).1, 1);
    assert_eq!(
        probed(&probe_config(BQ_LOAD, Some("/k.json")), 200).1,
        2,
        "a key file is another identity"
    );
}

/// A config with no `load:` block or a destination the warehouse cannot read asks nothing.
#[test]
fn a_config_without_a_readable_load_asks_the_warehouse_nothing() {
    let (out, asked) = counted(&probe_config("", None), || Ok(None));
    assert!(out.is_ok() && asked == 0, "{out:?} {asked}");
    let s3 = crate::config::Config::from_yaml(&format!(
        "source:\n  type: postgres\n  url: \"postgresql://localhost/test\"\nexports:\n  \
         - name: a\n    table: a\n    mode: full\n    format: parquet\n    destination:\n      \
         type: s3\n      bucket: b\n      prefix: a/\n{BQ_LOAD}"
    ))
    .unwrap();
    let (out, asked) = counted(&s3, || Ok(None));
    assert!(out.is_ok() && asked == 0, "{out:?} {asked}");
}

/// A Snowflake or ClickHouse warehouse is asked once however many exports load into it.
#[test]
fn a_snowflake_or_clickhouse_warehouse_is_asked_once() {
    let clickhouse = "load:\n  target: clickhouse\n  url: \"http://127.0.0.1:1\"\n  database: d\n  \
                      user: u\n  password_env: P\n";
    for load in [SF_LOAD, clickhouse] {
        let (out, asked) = counted(&probe_config(load, None), || Ok(None));
        assert!(out.is_ok() && asked == 1, "{load}: {out:?} {asked}");
    }
}

/// A Snowflake place the login cannot see is refused by the code and sentence `rivet load` stops with.
#[test]
fn a_snowflake_place_the_login_cannot_see_is_refused_by_check() {
    let cfg = probe_config(SF_LOAD, None);
    for (found, text) in [
        (
            snowflake::Place::NoDatabase,
            "Snowflake database `d` is not visible to this login: it does not exist or the role \
             holds no privilege on it, so `rivet load` would fail its first statement; rivet \
             does not create databases or schemas. If it does not exist, create it (`CREATE \
             DATABASE d`); if it exists, grant the role usage on it; then re-run `rivet check`",
        ),
        (
            snowflake::Place::NoSchema,
            "Snowflake schema `d.s` is not visible to this login: it does not exist or the role \
             holds no privilege on it, so `rivet load` would fail its first statement; rivet \
             does not create databases or schemas. If it does not exist, create it (`CREATE \
             SCHEMA d.s`); if it exists, grant the role usage on it; then re-run `rivet check`",
        ),
    ] {
        let (out, asked) = counted(&cfg, move || {
            Ok(snowflake::missing_snowflake_place(found, "d", "s"))
        });
        let e = out.unwrap_err();
        assert_eq!(
            crate::error::error_code(&e),
            Some("RIVET_LOAD_WAREHOUSE_REJECTED")
        );
        assert_eq!(e.to_string(), text);
        assert_eq!(asked, 1);
    }
    assert!(snowflake::missing_snowflake_place(snowflake::Place::Held, "d", "s").is_none());
}

/// A warehouse that does not answer within the budget is a warning, and the check goes on.
#[test]
fn a_warehouse_that_never_answers_costs_the_budget_and_is_not_a_refusal() {
    let cfg = probe_config(SF_LOAD, None);
    let ask: Arc<dyn Ask> = Arc::new(|_, _| {
        std::thread::sleep(std::time::Duration::from_secs(30));
        Ok(None)
    });
    let started = std::time::Instant::now();
    let out = probe_with(
        &cfg,
        &cfg.exports,
        std::time::Duration::from_millis(200),
        crate::targets::targets().as_ref(),
        ask,
    );
    assert!(out.is_ok(), "{out:?}");
    assert!(started.elapsed() < std::time::Duration::from_secs(10));
}

/// One budget covers every question of a check: a first question that spends it leaves the second unasked.
#[test]
fn the_budget_is_shared_by_every_question_of_the_check() {
    let cfg = probe_config(BQ_LOAD, Some("/k.json"));
    let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = Arc::clone(&count);
    let ask: Arc<dyn Ask> = Arc::new(move |_, _| {
        seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        std::thread::sleep(std::time::Duration::from_secs(30));
        Ok(None)
    });
    let started = std::time::Instant::now();
    let out = probe_with(
        &cfg,
        &cfg.exports,
        std::time::Duration::from_millis(200),
        crate::targets::targets().as_ref(),
        ask,
    );
    assert!(out.is_ok(), "{out:?}");
    assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(started.elapsed() < std::time::Duration::from_secs(10));
}

const COUNT: &str = "SELECT count() FROM system.databases WHERE name = 'd'";
const SHOW: &str = "SHOW TABLES FROM `d`";
const EXISTS: &str = "EXISTS DATABASE `d`";
const UNKNOWN_DB: &str = "Code: 81. DB::Exception: Database d does not exist. (UNKNOWN_DATABASE)";
const NO_GRANT: &str = "Code: 497. DB::Exception: u: Not enough privileges. (ACCESS_DENIED)";

/// A ClickHouse database that is not there is refused with the code the load's `UNKNOWN_DATABASE` answer gets.
#[test]
fn a_missing_clickhouse_database_is_refused_by_check_with_the_loads_code() {
    let (out, seen) = clickhouse_probed(|sql| match sql {
        COUNT => (200, "0\n".into()),
        _ => (404, UNKNOWN_DB.into()),
    });
    let e = out.unwrap_err();
    assert_eq!(
        crate::error::error_code(&e),
        Some("RIVET_LOAD_WAREHOUSE_OBJECT_NOT_FOUND")
    );
    assert_eq!(
        e.to_string(),
        "ClickHouse database `d` does not exist, so `rivet load` would fail its first \
         statement with `UNKNOWN_DATABASE`; rivet does not create databases. Create it \
         (`CREATE DATABASE d`) and grant user `u` the privileges the load needs, then re-run \
         `rivet check`"
    );
    assert_eq!(seen, vec![COUNT, SHOW]);
}

/// A database the server holds and the user has no grant on is refused with the load's code for that answer, and its remedy is a grant.
#[test]
fn a_clickhouse_database_without_a_grant_is_refused_with_a_grant_remedy() {
    for (status, code) in [
        (500, "RIVET_LOAD_WAREHOUSE_REJECTED"),
        (403, "RIVET_LOAD_WAREHOUSE_ACCESS_DENIED"),
    ] {
        let (out, seen) = clickhouse_probed(move |sql| match sql {
            COUNT => (200, "0\n".into()),
            SHOW => (200, String::new()),
            _ => (status, NO_GRANT.into()),
        });
        let e = out.unwrap_err();
        assert_eq!(crate::error::error_code(&e), Some(code), "{status}");
        let load = warehouse_http_error(status, String::new());
        assert_eq!(crate::error::error_code(&load), Some(code), "{status}");
        assert_eq!(
            crate::error::classify_exit(&e),
            crate::error::classify_exit(&load),
            "{status}"
        );
        assert_eq!(crate::error::classify_exit(&e), 1, "{status}");
        assert_eq!(
            e.to_string(),
            "ClickHouse database `d` exists but user `u` holds no grant on it (the server \
             answers `ACCESS_DENIED`), so `rivet load` would fail its first statement with \
             the same refusal; the database is not missing and `CREATE DATABASE` is not the \
             remedy. Grant the user the privileges the load needs (`GRANT SELECT, INSERT, \
             ALTER ADD COLUMN, CREATE TABLE, DROP TABLE, CREATE VIEW, DROP VIEW ON d.* TO \
             u`), then re-run `rivet check`"
        );
        assert_eq!(seen, vec![COUNT, SHOW, EXISTS], "{status}");
    }
}

/// A database the user sees passes, and an answer that cannot say is a warning.
#[test]
fn a_held_clickhouse_database_passes_and_an_answer_that_cannot_say_is_not_a_refusal() {
    let (out, seen) = clickhouse_probed(|_| (200, "1\n".into()));
    assert!(out.is_ok(), "{out:?}");
    assert_eq!(seen, vec![COUNT]);
    let (out, seen) = clickhouse_probed(|sql| match sql {
        COUNT => (200, "0\n".into()),
        _ => (200, "1\n".into()),
    });
    assert!(out.is_ok(), "{out:?}");
    assert_eq!(seen, vec![COUNT, SHOW, EXISTS]);
    for status in [401, 403] {
        let (out, seen) = clickhouse_probed(move |_| (status, "Code: 516".into()));
        assert!(out.is_ok(), "{status}: {out:?}");
        assert_eq!(seen, vec![COUNT], "{status}");
    }
    let (out, seen) = clickhouse_probed(|sql| match sql {
        COUNT => (200, "0\n".into()),
        _ => (500, "Code: 999. DB::Exception: Keeper".into()),
    });
    assert!(out.is_ok(), "{out:?}");
    assert_eq!(seen, vec![COUNT, SHOW]);
    let (out, seen) = clickhouse_probed(|sql| match sql {
        COUNT => (200, "0\n".into()),
        SHOW => (200, String::new()),
        _ => (500, UNKNOWN_DB.into()),
    });
    let e = out.unwrap_err();
    assert_eq!(
        crate::error::error_code(&e),
        Some("RIVET_LOAD_WAREHOUSE_REJECTED")
    );
    assert!(e.to_string().contains("does not exist"), "{e:#}");
    assert_eq!(seen, vec![COUNT, SHOW, EXISTS]);
}

/// `rivet check`'s probe of a ClickHouse at a loopback stand that answers each statement by `answer`, and the statements it was sent.
fn clickhouse_probed(
    answer: impl Fn(&str) -> (u16, String) + Send + 'static,
) -> (Result<()>, Vec<String>) {
    use crate::bq_rest::stand::Stand;
    crate::host_env::set("RIVET_CH_PROBE_TEST_PASSWORD", "x");
    let stand = Stand::start(move |r, _| answer(&r.text));
    let load = format!(
        "load:\n  target: clickhouse\n  url: \"{}\"\n  database: d\n  user: u\n  \
         password_env: RIVET_CH_PROBE_TEST_PASSWORD\n",
        stand.endpoint()
    );
    let cfg = probe_config(&load, None);
    let out = probe_load_target(&cfg, &cfg.exports, &crate::targets::targets());
    let seen = stand.seen();
    assert!(
        seen.iter().all(|r| r.authorization == "Basic dTp4"),
        "every statement is sent as `u` with the password the env names: {seen:?}"
    );
    let sent = seen.into_iter().map(|r| r.text).collect();
    (out, sent)
}

/// A bucket-root staging prefix, an unreadable probe answer and a warehouse HTTP status name their codes.
#[test]
fn prefix_probe_and_http_failures_carry_their_codes() {
    assert_eq!(
        coded(split_object_uri("gs://b/")),
        (Some("RIVET_LOAD_STAGING_PREFIX_INVALID"), 1)
    );
    assert_eq!(
        coded(ObjectKind::from_probe(3)),
        (Some("RIVET_LOAD_WAREHOUSE_ANSWER_UNREADABLE"), 6)
    );
    for (status, code) in [
        (401, "RIVET_LOAD_WAREHOUSE_AUTH_FAILED"),
        (403, "RIVET_LOAD_WAREHOUSE_ACCESS_DENIED"),
        (404, "RIVET_LOAD_WAREHOUSE_OBJECT_NOT_FOUND"),
        (400, "RIVET_LOAD_WAREHOUSE_REJECTED"),
        (500, "RIVET_LOAD_WAREHOUSE_REJECTED"),
        (429, "RIVET_LOAD_WAREHOUSE_UNAVAILABLE"),
        (502, "RIVET_LOAD_WAREHOUSE_UNAVAILABLE"),
        (503, "RIVET_LOAD_WAREHOUSE_UNAVAILABLE"),
        (504, "RIVET_LOAD_WAREHOUSE_UNAVAILABLE"),
    ] {
        let e = warehouse_http_error(status, format!("HTTP {status}: no"));
        let exit = if code.ends_with("UNAVAILABLE") { 2 } else { 1 };
        assert_eq!(crate::error::classify_exit(&e), exit, "{status}");
        assert_eq!(crate::error::error_code(&e), Some(code));
        assert_eq!(e.to_string(), format!("HTTP {status}: no"));
    }
}

/// A stop held by another live rivet process exits retryable (2) with its code, bare and through a load's pre-write seam; no refusal's remedy is to wait.
#[test]
fn a_stop_held_by_a_live_holder_exits_retryable_with_its_code() {
    use crate::error::{Code, CodedError, ErrorKind, assert_coded, codes};
    let busy: Vec<Code> = codes::ALL
        .iter()
        .copied()
        .filter(|c| c.kind == ErrorKind::Busy)
        .collect();
    assert_eq!(
        busy.iter().map(|c| c.id).collect::<Vec<_>>(),
        [
            "RIVET_STATE_RUN_IN_PROGRESS",
            "RIVET_STATE_UPGRADE_BESIDE_LIVE_RUN",
            "RIVET_STATE_LOCK_TIMEOUT",
            "RIVET_STATE_LEASE_LOST",
            "RIVET_STATE_RUN_LEASE_LOST",
            "RIVET_LOAD_TABLE_BUSY",
            "RIVET_STATE_COPY_BESIDE_LIVE_RUN"
        ]
    );
    let waits_refused: Vec<&str> = codes::ALL
        .iter()
        .filter(|c| c.kind == ErrorKind::Refusal && c.action.starts_with("wait for"))
        .map(|c| c.id)
        .collect();
    assert_eq!(
        waits_refused,
        Vec::<&str>::new(),
        "a refusal whose remedy is to wait"
    );
    for code in busy {
        let bare = || anyhow::Error::new(CodedError::new(code, "held"));
        assert_coded(&bare().context("export 'orders'"), code.id, 2);
        let stop = crate::load::before_write::<()>(Err(bare())).unwrap_err();
        assert_coded(&stop, code.id, 2);
    }
}

/// A stop before the warehouse write exits as what stopped it, and names its code.
#[test]
fn a_stop_before_the_write_keeps_the_code_and_the_exit_class_of_its_cause() {
    use crate::error::{CodedError, classify_exit, codes, error_code};
    type Cause = fn() -> anyhow::Error;
    let causes: Vec<(Cause, i32, Option<&str>)> = vec![
        (
            || anyhow::Error::new(CodedError::new(codes::LOAD_TARGET_NOT_RIVETS, "foreign")),
            5,
            Some("RIVET_LOAD_TARGET_NOT_RIVETS"),
        ),
        (
            || {
                anyhow::Error::new(CodedError::new(
                    codes::LOAD_ADOPTION_COLUMN_MISMATCH,
                    "columns",
                ))
            },
            5,
            Some("RIVET_LOAD_ADOPTION_COLUMN_MISMATCH"),
        ),
        (
            || crate::manifest::ManifestInconsistency::DuplicatePartId(1).into(),
            3,
            Some("RIVET_LOAD_MANIFEST_INCONSISTENT"),
        ),
        (
            || {
                rivet_core::facade::test_stub::socket_failed(
                    std::io::ErrorKind::ConnectionReset,
                    "connection reset by peer",
                )
            },
            2,
            None,
        ),
        (|| test_anyhow!("no partition statistics"), 1, None),
    ];
    for (cause, exit, code) in causes {
        let stop = crate::load::before_write::<()>(Err(cause()))
            .unwrap_err()
            .context("loading orders");
        assert!(stop.is::<crate::load::Refused>());
        assert_eq!(
            (classify_exit(&stop), error_code(&stop)),
            (exit, code),
            "{stop:#}"
        );
        assert_eq!(
            (classify_exit(&cause()), error_code(&cause())),
            (exit, code),
            "the bare cause reads the same"
        );
    }
}
