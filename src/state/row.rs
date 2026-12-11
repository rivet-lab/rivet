//! The SQLite-vs-Postgres dispatch seam for the state layer.

use crate::error::Result;

use super::{StateConn, StateStore, pg_sql};

/// A bound parameter, dispatched to whichever backend runs the statement.
#[derive(Debug)]
pub(super) enum StateParam {
    I64(i64),
    OptI64(Option<i64>),
    Text(String),
    OptText(Option<String>),
    Bool(bool),
    OptBool(Option<bool>),
    OptF64(Option<f64>),
}

impl From<i64> for StateParam {
    fn from(v: i64) -> Self {
        StateParam::I64(v)
    }
}
impl From<Option<i64>> for StateParam {
    fn from(v: Option<i64>) -> Self {
        StateParam::OptI64(v)
    }
}
impl From<String> for StateParam {
    fn from(v: String) -> Self {
        StateParam::Text(v)
    }
}
impl From<&str> for StateParam {
    fn from(v: &str) -> Self {
        StateParam::Text(v.to_string())
    }
}
impl From<Option<String>> for StateParam {
    fn from(v: Option<String>) -> Self {
        StateParam::OptText(v)
    }
}
impl From<Option<&str>> for StateParam {
    fn from(v: Option<&str>) -> Self {
        StateParam::OptText(v.map(str::to_string))
    }
}
impl From<bool> for StateParam {
    fn from(v: bool) -> Self {
        StateParam::Bool(v)
    }
}
impl From<Option<bool>> for StateParam {
    fn from(v: Option<bool>) -> Self {
        StateParam::OptBool(v)
    }
}
impl From<Option<f64>> for StateParam {
    fn from(v: Option<f64>) -> Self {
        StateParam::OptF64(v)
    }
}

impl rusqlite::types::ToSql for StateParam {
    fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
        match self {
            StateParam::I64(v) => v.to_sql(),
            StateParam::OptI64(v) => v.to_sql(),
            StateParam::Text(v) => v.to_sql(),
            StateParam::OptText(v) => v.to_sql(),
            StateParam::Bool(v) => v.to_sql(),
            StateParam::OptBool(v) => v.to_sql(),
            StateParam::OptF64(v) => v.to_sql(),
        }
    }
}

/// Borrow a `StateParam` slice as Postgres bind parameters.
fn pg_params(params: &[StateParam]) -> Vec<&(dyn postgres::types::ToSql + Sync)> {
    params
        .iter()
        .map(|p| -> &(dyn postgres::types::ToSql + Sync) {
            match p {
                StateParam::I64(v) => v,
                StateParam::OptI64(v) => v,
                StateParam::Text(v) => v,
                StateParam::OptText(v) => v,
                StateParam::Bool(v) => v,
                StateParam::OptBool(v) => v,
                StateParam::OptF64(v) => v,
            }
        })
        .collect()
}

/// Column access over either backend's row.
pub(super) trait StateRow {
    fn text(&self, i: usize) -> String;
    fn opt_text(&self, i: usize) -> Option<String>;
    fn i64(&self, i: usize) -> i64;
    fn opt_i64(&self, i: usize) -> Option<i64>;
    fn opt_bool(&self, i: usize) -> Option<bool>;
    fn bool(&self, i: usize) -> bool;
}

/// The first column a state row could not give, kept so the statement fails with it and the placeholder returned meanwhile never leaves the mapper.
#[derive(Default)]
struct Unread(std::cell::RefCell<Option<String>>);

impl Unread {
    fn note(&self, why: impl std::fmt::Display) {
        self.0.borrow_mut().get_or_insert_with(|| why.to_string());
    }

    /// The statement's coded error when a column was unreadable.
    fn finish(self) -> Result<()> {
        match self.0.into_inner() {
            None => Ok(()),
            Some(why) => Err(crate::error::coded(
                crate::error::codes::INTERNAL_STATE_INVARIANT,
                format!("a state row cannot be read: {why}"),
            )),
        }
    }
}

/// A SQLite state row read through [`Unread`].
struct SqliteRow<'r, 's> {
    row: &'r rusqlite::Row<'s>,
    unread: Unread,
}

impl<'r, 's> SqliteRow<'r, 's> {
    fn new(row: &'r rusqlite::Row<'s>) -> Self {
        Self {
            row,
            unread: Unread::default(),
        }
    }

    /// Column `i` as `T`, or `T`'s empty value after noting why it could not be read.
    fn read<T: rusqlite::types::FromSql + Default>(&self, i: usize) -> T {
        self.row.get(i).unwrap_or_else(|e| {
            self.unread.note(e);
            T::default()
        })
    }
}

impl StateRow for SqliteRow<'_, '_> {
    fn text(&self, i: usize) -> String {
        self.read(i)
    }
    fn opt_text(&self, i: usize) -> Option<String> {
        self.read(i)
    }
    fn i64(&self, i: usize) -> i64 {
        self.read(i)
    }
    fn opt_i64(&self, i: usize) -> Option<i64> {
        self.read(i)
    }
    fn opt_bool(&self, i: usize) -> Option<bool> {
        self.read(i)
    }
    fn bool(&self, i: usize) -> bool {
        self.read(i)
    }
}

/// Typed cell reads of one Postgres row.
pub(super) trait PgCells {
    /// The name and type of column `i`, if the row has it.
    fn column(&self, i: usize) -> Option<(String, postgres::types::Type)>;
    /// Cell `i` as `T`, or why it cannot be one.
    fn cell<T: for<'a> postgres::types::FromSql<'a>>(
        &self,
        i: usize,
    ) -> std::result::Result<T, String>;
}

impl PgCells for postgres::Row {
    fn column(&self, i: usize) -> Option<(String, postgres::types::Type)> {
        self.columns()
            .get(i)
            .map(|c| (c.name().to_string(), c.type_().clone()))
    }
    fn cell<T: for<'a> postgres::types::FromSql<'a>>(
        &self,
        i: usize,
    ) -> std::result::Result<T, String> {
        self.try_get(i).map_err(|e| super::pg_detail(&e))
    }
}

/// A Postgres state row read through [`Unread`], so a corrupt row fails as a SQLite one does.
struct PgRow<'r, C: PgCells> {
    cells: &'r C,
    unread: Unread,
}

impl<'r, C: PgCells> PgRow<'r, C> {
    fn new(cells: &'r C) -> Self {
        Self {
            cells,
            unread: Unread::default(),
        }
    }

    /// The name of column `i`, or its index when the row has no such column.
    fn label(&self, i: usize) -> String {
        self.cells
            .column(i)
            .map_or_else(|| i.to_string(), |(name, _)| name)
    }

    /// Cell `i` as `T`, or `T`'s empty value after noting why it could not be read.
    fn read<T: for<'a> postgres::types::FromSql<'a> + Default>(&self, i: usize) -> T {
        self.cells.cell(i).unwrap_or_else(|e| {
            self.unread.note(format!("column {}: {e}", self.label(i)));
            T::default()
        })
    }

    /// Integer column `i` of any width (INT2/INT4/INT8) as i64, `None` for NULL or after noting why it is not one.
    fn int(&self, i: usize) -> Option<i64> {
        use postgres::types::Type;
        let Some((name, ty)) = self.cells.column(i) else {
            self.unread.note(format!("column {i} does not exist"));
            return None;
        };
        match ty {
            Type::INT2 => self.read::<Option<i16>>(i).map(i64::from),
            Type::INT4 => self.read::<Option<i32>>(i).map(i64::from),
            Type::INT8 => self.read(i),
            other => {
                self.unread.note(format!(
                    "column {name} is {other}, not an integer (INT2/INT4/INT8)"
                ));
                None
            }
        }
    }
}

impl<C: PgCells> StateRow for PgRow<'_, C> {
    fn text(&self, i: usize) -> String {
        self.read(i)
    }
    fn opt_text(&self, i: usize) -> Option<String> {
        self.read(i)
    }
    fn i64(&self, i: usize) -> i64 {
        self.int(i).unwrap_or_else(|| {
            self.unread
                .note(format!("column {} is NULL", self.label(i)));
            0
        })
    }
    fn opt_i64(&self, i: usize) -> Option<i64> {
        self.int(i)
    }
    fn opt_bool(&self, i: usize) -> Option<bool> {
        self.read(i)
    }
    fn bool(&self, i: usize) -> bool {
        self.read(i)
    }
}

/// Map one Postgres row, failing with the coded error of the first column it could not read.
pub(super) fn pg_mapped<C: PgCells, T>(cells: &C, map: &impl Fn(&dyn StateRow) -> T) -> Result<T> {
    let row = PgRow::new(cells);
    let mapped = map(&row);
    row.unread.finish().map(|()| mapped)
}

impl StateStore {
    /// Run a SELECT on the active backend and map every row through `map`.
    pub(super) fn query<T>(
        &self,
        sql: &str,
        params: &[StateParam],
        map: impl Fn(&dyn StateRow) -> T,
    ) -> Result<Vec<T>> {
        match &self.conn {
            StateConn::Sqlite(c) => {
                let mut stmt = c.prepare(sql)?;
                let rows = stmt.query_map(rusqlite::params_from_iter(params.iter()), |row| {
                    let row = SqliteRow::new(row);
                    let mapped = map(&row);
                    Ok(row.unread.finish().map(|()| mapped))
                })?;
                rows.collect::<rusqlite::Result<Vec<_>>>()?
                    .into_iter()
                    .collect()
            }
            StateConn::Postgres(client) => {
                let mut c = client.borrow_mut();
                let rows = c.query(&pg_sql(sql), &pg_params(params))?;
                rows.iter().map(|row| pg_mapped(row, &map)).collect()
            }
        }
    }

    /// `query` for at-most-one row — the first row, or `None`.
    pub(super) fn query_opt<T>(
        &self,
        sql: &str,
        params: &[StateParam],
        map: impl Fn(&dyn StateRow) -> T,
    ) -> Result<Option<T>> {
        Ok(self.query(sql, params, map)?.into_iter().next())
    }

    /// Run an INSERT/UPDATE/DELETE on the active backend; returns rows affected.
    pub(super) fn execute(&self, sql: &str, params: &[StateParam]) -> Result<usize> {
        match &self.conn {
            StateConn::Sqlite(c) => {
                let _turn = self.write_turn();
                Ok(c.execute(sql, rusqlite::params_from_iter(params.iter()))?)
            }
            StateConn::Postgres(client) => {
                let mut c = client.borrow_mut();
                #[expect(clippy::as_conversions)]
                Ok(c.execute(&pg_sql(sql), &pg_params(params))? as usize)
            }
        }
    }

    /// Run `work` as one unit of work: its statements commit together on `Ok` and roll back on `Err` or panic.
    pub(super) fn transaction<T>(&self, work: impl FnOnce() -> Result<T>) -> Result<T> {
        if self.in_tx.get() {
            return work();
        }
        let _turn = self.write_turn();
        self.batch(match &self.conn {
            StateConn::Sqlite(_) => {
                seeded!("unit-of-work-begins-deferred", "BEGIN", "BEGIN IMMEDIATE")
            }
            StateConn::Postgres(_) => "BEGIN",
        })?;
        self.in_tx.set(true);
        let open = OpenTx(self);
        let out = work()?;
        self.batch("COMMIT")?;
        self.in_tx.set(false);
        drop(open);
        Ok(out)
    }

    /// Run `work` inside a unit of work that is always rolled back, so what it decides is read and nothing it would write stays.
    pub(super) fn rehearsal<T>(&self, work: impl FnOnce() -> Result<T>) -> Result<T> {
        if self.in_tx.get() {
            return work();
        }
        self.batch("BEGIN")?;
        self.in_tx.set(true);
        let open = OpenTx(self);
        let out = work();
        drop(open);
        out
    }

    /// This process's turn at the SQLite file's write lock (see [`super::write_turn`]).
    pub(super) fn write_turn(&self) -> Option<super::write_turn::Turn> {
        let super::StateRef::Sqlite(db) = &self.state_ref else {
            return None;
        };
        if self.in_tx.get() {
            return None;
        }
        super::write_turn::take(db, super::write_turn::PATIENCE)
    }

    /// Run a parameterless statement on the active backend.
    fn batch(&self, sql: &str) -> Result<()> {
        match &self.conn {
            StateConn::Sqlite(c) => Ok(c.execute_batch(sql)?),
            StateConn::Postgres(client) => Ok(client.borrow_mut().batch_execute(sql)?),
        }
    }
}

/// An open unit of work; dropping it before `COMMIT` succeeded rolls the transaction back.
struct OpenTx<'a>(&'a StateStore);

impl Drop for OpenTx<'_> {
    /// Roll back when the unit of work did not commit.
    fn drop(&mut self) {
        if self.0.in_tx.replace(false) {
            let _ = self.0.batch("ROLLBACK");
        }
    }
}

/// One Postgres row as the wire holds it: a name, a type and the cell bytes (`None` is NULL).
#[cfg(test)]
pub(super) struct WireRow(pub(super) Vec<(&'static str, postgres::types::Type, Option<Vec<u8>>)>);

#[cfg(test)]
impl PgCells for WireRow {
    fn column(&self, i: usize) -> Option<(String, postgres::types::Type)> {
        self.0.get(i).map(|(n, t, _)| ((*n).to_string(), t.clone()))
    }
    fn cell<T: for<'a> postgres::types::FromSql<'a>>(
        &self,
        i: usize,
    ) -> std::result::Result<T, String> {
        let (_, ty, raw) = self.0.get(i).ok_or("no such column")?;
        if !T::accepts(ty) {
            return Err(format!(
                "cannot convert between the Rust type `{}` and the Postgres type `{ty}`",
                std::any::type_name::<T>()
            ));
        }
        match raw {
            Some(b) => T::from_sql(ty, b),
            None => T::from_sql_null(ty),
        }
        .map_err(|e| super::pg_detail(e.as_ref()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A SQLite state column the mapper cannot read fails the statement with the coded state invariant, and no mapped row leaves `query`.
    #[test]
    fn a_state_column_that_cannot_be_read_fails_the_statement() {
        let dir = tempfile::tempdir().unwrap();
        let s = StateStore::open_at_path(&dir.path().join("state.db")).unwrap();
        let null_text = s.query("SELECT NULL", &[], |r| r.text(0)).unwrap_err();
        crate::error::assert_coded(&null_text, "RIVET_INTERNAL_STATE_INVARIANT", 6);
        assert!(
            format!("{null_text:#}").contains("column"),
            "a NULL where text was expected must name the column: {null_text:#}"
        );
        let text_int = s.query("SELECT 'x'", &[], |r| r.i64(0)).unwrap_err();
        crate::error::assert_coded(&text_int, "RIVET_INTERNAL_STATE_INVARIANT", 6);
        assert!(format!("{text_int:#}").contains("Invalid column type"));
        let read = s
            .query("SELECT 'x', 7, NULL", &[], |r| {
                (r.text(0), r.i64(1), r.opt_text(2))
            })
            .unwrap();
        assert_eq!(read, vec![("x".to_string(), 7, None)]);
    }

    /// A Postgres state column the mapper cannot read fails the statement with the same coded state invariant as SQLite, never a panic.
    #[test]
    fn a_postgres_state_column_that_cannot_be_read_fails_the_statement_with_the_same_code() {
        use postgres::types::Type;
        let text = |v: &str| Some(v.as_bytes().to_vec());
        let int8 = |v: i64| Some(v.to_be_bytes().to_vec());
        let int4 = |v: i32| Some(v.to_be_bytes().to_vec());

        let good = WireRow(vec![
            ("a", Type::TEXT, text("x")),
            ("b", Type::INT4, int4(7)),
            ("c", Type::INT8, int8(9)),
            ("d", Type::TEXT, None),
        ]);
        let read = pg_mapped(&good, &|r| (r.text(0), r.i64(1), r.i64(2), r.opt_text(3))).unwrap();
        assert_eq!(read, ("x".to_string(), 7, 9, None));

        let null_text = WireRow(vec![("a", Type::TEXT, None)]);
        let null_int = WireRow(vec![("n", Type::INT8, None)]);
        let text_as_int = WireRow(vec![("t", Type::TEXT, text("x"))]);
        let past_the_end = WireRow(vec![]);
        let int_as_text = WireRow(vec![("n", Type::INT8, int8(1))]);
        let refused: [anyhow::Error; 6] = [
            pg_mapped(&null_text, &|r| r.text(0)).unwrap_err(),
            pg_mapped(&null_int, &|r| r.i64(0)).unwrap_err(),
            pg_mapped(&text_as_int, &|r| r.i64(0)).unwrap_err(),
            pg_mapped(&text_as_int, &|r| r.opt_i64(0)).unwrap_err(),
            pg_mapped(&past_the_end, &|r| r.opt_i64(0)).unwrap_err(),
            pg_mapped(&int_as_text, &|r| r.text(0)).unwrap_err(),
        ];
        for err in &refused {
            crate::error::assert_coded(err, "RIVET_INTERNAL_STATE_INVARIANT", 6);
        }
        assert!(format!("{:#}", refused[1]).contains("NULL"));
        assert!(format!("{:#}", refused[2]).contains("not an integer"));
        assert!(
            format!("{:#}", refused[5]).contains("column n: cannot convert between the Rust type"),
            "the refusal names the column and the type mismatch: {:#}",
            refused[5]
        );
    }

    /// A unit of work that reads before it writes holds the write lock from its start.
    #[test]
    fn a_unit_of_work_that_reads_first_writes_beside_another_writer() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("rivet.yaml");
        std::fs::write(&cfg, "# test").unwrap();
        let s = StateStore::open(cfg.to_str().unwrap()).unwrap();
        let other = rusqlite::Connection::open(dir.path().join(".rivet_state.db")).unwrap();
        let row = "INSERT INTO export_state (export_name, last_cursor_value, last_run_at) \
                   VALUES (?1, '1', 'now')";
        let done = s.transaction(|| {
            s.query_opt("SELECT COUNT(*) FROM export_state", &[], |r| r.i64(0))?;
            let other_is_held = other.execute(row, ["theirs"]).is_err();
            s.execute(row, &["ours".into()])?;
            Ok(other_is_held)
        });
        assert!(
            matches!(done, Ok(true)),
            "a unit of work that read first lost its write to another writer, or let that writer in: {done:?}"
        );
    }

    #[test]
    fn query_execute_round_trip_over_the_seam() {
        let s = StateStore::open_in_memory().unwrap();
        let n = s
            .execute(
                "INSERT INTO export_state (export_name, last_cursor_value, last_run_at) \
                 VALUES (?1, ?2, ?3)",
                &[
                    "orders".into(),
                    Some("100".to_string()).into(),
                    "now".into(),
                ],
            )
            .unwrap();
        assert_eq!(n, 1);

        let got: Option<(String, Option<String>)> = s
            .query_opt(
                "SELECT export_name, last_cursor_value FROM export_state WHERE export_name = ?1",
                &["orders".into()],
                |r| (r.text(0), r.opt_text(1)),
            )
            .unwrap();
        assert_eq!(got, Some(("orders".to_string(), Some("100".to_string()))));

        let none: Option<i64> = s
            .query_opt(
                "SELECT 1 FROM export_state WHERE export_name = ?1",
                &["nope".into()],
                |r| r.i64(0),
            )
            .unwrap();
        assert_eq!(none, None);
    }

    /// The Postgres accessor reads every integer width, NULL as None, and refuses a non-integer by name and type.
    #[test]
    fn pg_accessor_reads_every_integer_width_and_refuses_other_types() {
        let Ok(url) = std::env::var("RIVET_TEST_STATE_URL") else {
            return crate::test_hook::skip_live("RIVET_TEST_STATE_URL unset");
        };
        if !url.starts_with("postgres") {
            return crate::test_hook::skip_live("RIVET_TEST_STATE_URL is not a postgres URL");
        }
        let mut client = super::super::connect_pg(&url).expect("connect pg state");
        let row = client
            .query_one(
                "SELECT CAST(-7 AS INT2) AS a, 70000 AS b, CAST(5000000000 AS INT8) AS c, \
                 CAST(NULL AS INT4) AS d, 'x' AS e",
                &[],
            )
            .unwrap();
        let read = pg_mapped(&row, &|r| {
            (r.i64(0), r.i64(1), r.i64(2), r.opt_i64(1), r.opt_i64(3))
        })
        .unwrap();
        assert_eq!(read, (-7, 70000, 5_000_000_000, Some(70000), None));
        let null_int = pg_mapped(&row, &|r| r.i64(3)).unwrap_err();
        crate::error::assert_coded(&null_int, "RIVET_INTERNAL_STATE_INVARIANT", 6);
        assert!(format!("{null_int:#}").contains("column d is NULL"));
        let text = pg_mapped(&row, &|r| r.opt_i64(4)).unwrap_err();
        crate::error::assert_coded(&text, "RIVET_INTERNAL_STATE_INVARIANT", 6);
        assert!(format!("{text:#}").contains("column e is text, not an integer (INT2/INT4/INT8)"));
        let mismatch = pg_mapped(&row, &|r| r.text(0)).unwrap_err();
        crate::error::assert_coded(&mismatch, "RIVET_INTERNAL_STATE_INVARIANT", 6);
        assert!(
            format!("{mismatch:#}")
                .contains("error deserializing column 0: cannot convert between"),
            "the live driver's refusal keeps the type mismatch, not only the column index: {mismatch:#}"
        );
    }

    /// A `state_lease` table whose key column is not text stops the lease read with the coded state invariant, never a panic.
    #[test]
    fn pg_a_state_lease_table_of_the_wrong_column_type_stops_with_the_state_invariant() {
        let Ok(url) = std::env::var("RIVET_TEST_STATE_URL") else {
            return crate::test_hook::skip_live("RIVET_TEST_STATE_URL unset");
        };
        if !url.starts_with("postgres") {
            return crate::test_hook::skip_live("RIVET_TEST_STATE_URL is not a postgres URL");
        }
        let mut client = crate::state::connect_pg(&url).expect("connect pg state");
        client
            .batch_execute(
                "CREATE TEMP TABLE state_lease (lease_key INT NOT NULL, holder TEXT NOT NULL, \
                 expires_at TIMESTAMPTZ NOT NULL); \
                 INSERT INTO state_lease VALUES (7, 'pid 1 on elsewhere', now() + INTERVAL '1 hour')",
            )
            .unwrap();
        let err = crate::state::load_lease::pg_lease_held(&mut client, |e| anyhow::anyhow!("{e}"))
            .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_INTERNAL_STATE_INVARIANT", 6);
        assert!(
            format!("{err:#}").contains("error deserializing column 0: cannot convert between"),
            "{err:#}"
        );
    }

    const INSERT: &str = "INSERT INTO export_state (export_name, last_cursor_value, last_run_at) \
                          VALUES (?1, NULL, 'now')";

    /// Rows in `export_state`, as `store` sees them.
    fn count(store: &StateStore) -> i64 {
        store
            .query_opt("SELECT COUNT(*) FROM export_state", &[], |r| r.i64(0))
            .unwrap()
            .unwrap()
    }

    #[test]
    fn a_committed_unit_of_work_is_visible_to_another_connection() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.db");
        let a = StateStore::open_at_path(&path).unwrap();
        a.transaction(|| {
            a.execute(INSERT, &["x".into()])?;
            a.execute(INSERT, &["y".into()])?;
            Ok(())
        })
        .unwrap();
        assert_eq!(count(&StateStore::open_at_path(&path).unwrap()), 2);
    }

    #[test]
    fn a_failed_unit_of_work_rolls_back_its_earlier_statements() {
        let s = StateStore::open_in_memory().unwrap();
        let r = s.transaction(|| -> Result<()> {
            s.execute(INSERT, &["a".into()])?;
            Err(anyhow::anyhow!("the second statement failed"))
        });
        assert!(r.is_err());
        assert_eq!(count(&s), 0, "the first statement must not survive");
        s.transaction(|| s.execute(INSERT, &["b".into()]).map(drop))
            .unwrap();
        assert_eq!(count(&s), 1, "the store opens a fresh unit afterwards");
    }

    #[test]
    fn a_nested_unit_of_work_joins_the_outer_one() {
        let s = StateStore::open_in_memory().unwrap();
        let r = s.transaction(|| -> Result<()> {
            s.transaction(|| s.execute(INSERT, &["inner".into()]).map(drop))?;
            Err(anyhow::anyhow!(
                "the outer unit fails after the inner one returned"
            ))
        });
        assert!(r.is_err());
        assert_eq!(
            count(&s),
            0,
            "the inner write rolls back with the outer unit"
        );
    }

    #[test]
    fn a_panicking_unit_of_work_rolls_back_and_the_store_stays_usable() {
        let s = StateStore::open_in_memory().unwrap();
        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = s.transaction(|| -> Result<()> {
                s.execute(INSERT, &["p".into()])?;
                panic!("worker panicked mid-unit")
            });
        }));
        assert!(r.is_err());
        assert_eq!(count(&s), 0);
        s.transaction(|| s.execute(INSERT, &["after".into()]).map(drop))
            .unwrap();
        assert_eq!(count(&s), 1);
    }
}
