//! The SQLite-vs-Postgres dispatch seam for the state layer.

use crate::config::dial::postgres::Pg as _;
use crate::error::Result;
use crate::error::codes;
use crate::scalar::to_usize;
use crate::state::lite::Lite as _;
use crate::state::write_turn;

use crate::state::{Db, StateConn, pg_sql};

/// A bound parameter, dispatched to whichever backend runs the statement.
#[derive(Clone, Debug)]
pub(super) enum StateParam {
    I64(i64),
    OptI64(Option<i64>),
    Text(StateText),
    OptText(Option<StateText>),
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
        StateParam::Text(StateText(v))
    }
}
impl From<&str> for StateParam {
    fn from(v: &str) -> Self {
        StateParam::Text(StateText(v.to_string()))
    }
}
impl From<Option<String>> for StateParam {
    fn from(v: Option<String>) -> Self {
        StateParam::OptText(v.map(StateText))
    }
}
impl From<Option<&str>> for StateParam {
    fn from(v: Option<&str>) -> Self {
        StateParam::OptText(v.map(|v| StateText(v.to_string())))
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
            StateParam::Text(StateText(v)) => v.to_sql(),
            StateParam::OptText(Some(StateText(v))) => v.to_sql(),
            StateParam::OptText(None) => rusqlite::types::Null.to_sql(),
            StateParam::Bool(v) => v.to_sql(),
            StateParam::OptBool(v) => v.to_sql(),
            StateParam::OptF64(v) => v.to_sql(),
        }
    }
}

/// A text of the state. PostgreSQL text holds no U+0000, so there such a text is stored escaped behind [`StateText::ESCAPED`].
#[derive(Clone, Debug)]
pub(super) struct StateText(pub(super) String);

impl StateText {
    /// What an escaped text starts with; a text that starts with it is escaped too.
    const ESCAPED: &str = "rivet:escaped:";

    /// The text as PostgreSQL stores it.
    fn to_pg(&self) -> std::borrow::Cow<'_, str> {
        let Self(text) = self;
        let plain = !text.contains('\0') && !text.starts_with(Self::ESCAPED);
        if seeded!("nul-text-refused-by-the-pg-state", true, plain) {
            return text.as_str().into();
        }
        let escaped = text.replace('\\', r"\\").replace('\0', r"\0");
        format!("{}{escaped}", Self::ESCAPED).into()
    }

    /// The text PostgreSQL holds as `stored`.
    fn from_pg(stored: String) -> String {
        let Some(escaped) = stored.strip_prefix(Self::ESCAPED) else {
            return stored;
        };
        let mut text = String::with_capacity(escaped.len());
        let mut chars = escaped.chars();
        while let Some(c) = chars.next() {
            text.push(match c {
                '\\' if chars.next() == Some('0') => '\0',
                c => c,
            });
        }
        text
    }
}

impl postgres::types::ToSql for StateText {
    fn to_sql(
        &self,
        ty: &postgres::types::Type,
        out: &mut postgres::types::private::BytesMut,
    ) -> std::result::Result<postgres::types::IsNull, Box<dyn std::error::Error + Sync + Send>>
    {
        self.to_pg().to_sql(ty, out)
    }

    fn accepts(ty: &postgres::types::Type) -> bool {
        <&str as postgres::types::ToSql>::accepts(ty)
    }

    postgres::types::to_sql_checked!();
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

/// One row of either backend; a column its reader cannot hold is kept as the read's failure.
pub(super) struct StateRow<'a> {
    row: BackendRow<'a>,
    refused: std::cell::RefCell<Option<anyhow::Error>>,
}

enum BackendRow<'a> {
    Sqlite(&'a rusqlite::Row<'a>),
    Postgres(&'a postgres::Row),
}

impl<'a> StateRow<'a> {
    /// `map` over `row`, or the coded refusal of the first column it could not read.
    fn mapped<T>(row: BackendRow<'a>, map: impl Fn(&StateRow<'_>) -> T) -> Result<T> {
        let read = StateRow {
            row,
            refused: std::cell::RefCell::default(),
        };
        let value = map(&read);
        match read.refused.into_inner() {
            Some(e) => Err(e),
            None => Ok(value),
        }
    }

    /// The value read, or the type's default with the failure kept for [`Self::mapped`].
    fn keep<T: Default>(&self, i: usize, read: Result<T>) -> T {
        read.unwrap_or_else(|cause| {
            self.refused
                .borrow_mut()
                .get_or_insert_with(|| unreadable_column(&self.name(i), &cause));
            T::default()
        })
    }

    /// The name of column `i`, or its position when the row has no such column.
    fn name(&self, i: usize) -> String {
        match self.row {
            BackendRow::Sqlite(r) => r.as_ref().column_name(i).ok().map(str::to_string),
            BackendRow::Postgres(r) => r.columns().get(i).map(|c| c.name().to_string()),
        }
        .unwrap_or_else(|| format!("#{i}"))
    }

    /// Column `i` as the backend's own reader of `T` gives it.
    fn get<T>(&self, i: usize) -> T
    where
        T: Default + rusqlite::types::FromSql + for<'b> postgres::types::FromSql<'b>,
    {
        self.keep(
            i,
            match self.row {
                BackendRow::Sqlite(r) => r.get(i).lite(),
                BackendRow::Postgres(r) => r.try_get(i).pg_as(&codes::STATE_BACKEND_FAILED),
            },
        )
    }

    pub(super) fn text(&self, i: usize) -> String {
        let stored = self.get(i);
        match self.row {
            BackendRow::Sqlite(_) => stored,
            BackendRow::Postgres(_) => StateText::from_pg(stored),
        }
    }
    pub(super) fn opt_text(&self, i: usize) -> Option<String> {
        let stored: Option<String> = self.get(i);
        match self.row {
            BackendRow::Sqlite(_) => stored,
            BackendRow::Postgres(_) => stored.map(StateText::from_pg),
        }
    }
    pub(super) fn i64(&self, i: usize) -> i64 {
        match self.row {
            BackendRow::Sqlite(_) => self.get(i),
            BackendRow::Postgres(r) => self.keep(
                i,
                pg_int(r, i).and_then(|v| v.ok_or_else(|| pg_mismatch("it is NULL"))),
            ),
        }
    }
    pub(super) fn opt_i64(&self, i: usize) -> Option<i64> {
        match self.row {
            BackendRow::Sqlite(_) => self.get(i),
            BackendRow::Postgres(r) => self.keep(i, pg_int(r, i)),
        }
    }
    pub(super) fn opt_bool(&self, i: usize) -> Option<bool> {
        self.get(i)
    }
}

/// The coded refusal of a state column that does not hold what rivet stores there.
fn unreadable_column(name: &str, cause: &anyhow::Error) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::STATE_BACKEND_FAILED,
        format!("state column {name} cannot be read: {cause:#}"),
    )
}

/// Why a PostgreSQL state column holds no integer.
fn pg_mismatch(why: &str) -> anyhow::Error {
    crate::error::coded(crate::error::codes::STATE_BACKEND_FAILED, why)
}

/// Read Postgres column `i` of any integer width (INT2/INT4/INT8) as i64.
fn pg_int(row: &postgres::Row, i: usize) -> Result<Option<i64>> {
    use postgres::types::Type;
    let col = row
        .columns()
        .get(i)
        .ok_or_else(|| pg_mismatch("the row has no such column"))?;
    Ok(match *col.type_() {
        Type::INT2 => row
            .try_get::<_, Option<i16>>(i)
            .pg_as(&codes::STATE_BACKEND_FAILED)?
            .map(i64::from),
        Type::INT4 => row
            .try_get::<_, Option<i32>>(i)
            .pg_as(&codes::STATE_BACKEND_FAILED)?
            .map(i64::from),
        Type::INT8 => row.try_get(i).pg_as(&codes::STATE_BACKEND_FAILED)?,
        ref other => {
            return Err(pg_mismatch(&format!(
                "it is {other}, not an integer (INT2/INT4/INT8)"
            )));
        }
    })
}

#[cfg(any(test, feature = "testkit"))]
thread_local! {
    static SENT: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Keep a statement of this thread for [`StateStore::sent_by`].
#[cfg(any(test, feature = "testkit"))]
fn note_sent(sql: &str) {
    SENT.with_borrow_mut(|sent| sent.push(sql.split_whitespace().collect::<Vec<_>>().join(" ")));
}

/// The product keeps no list of its statements.
#[cfg(not(any(test, feature = "testkit")))]
fn note_sent(_: &str) {}

#[cfg(any(test, feature = "testkit"))]
impl crate::state::StateStore {
    /// The statements `work` sends to a state on this thread, in order.
    pub fn sent_by(work: impl FnOnce()) -> Vec<String> {
        SENT.take();
        work();
        SENT.take()
    }
}

/// How many rows [`Db::query_first`] asks for before it asks for all.
const FIRST_ROWS: usize = 16;

/// How long a repeated unit of work waits for a lock, in PostgreSQL's words.
const GHOST_WAIT: &str = "5s";

impl Db {
    /// Run a SELECT on the active backend and map every row through `map`.
    pub(super) fn query<T>(
        &self,
        sql: &str,
        params: &[StateParam],
        map: impl Fn(&StateRow<'_>) -> T,
    ) -> Result<Vec<T>> {
        let rows = self.rows_of(sql, params, map);
        self.wrote(sql);
        rows
    }

    /// The rows `sql` returns.
    fn rows_of<T>(
        &self,
        sql: &str,
        params: &[StateParam],
        map: impl Fn(&StateRow<'_>) -> T,
    ) -> Result<Vec<T>> {
        note_sent(sql);
        match &self.conn {
            StateConn::Sqlite(c) => {
                let mut stmt = c.prepare(sql).lite()?;
                let mut rows = stmt
                    .query(rusqlite::params_from_iter(params.iter()))
                    .lite()?;
                let mut out = Vec::new();
                while let Some(row) = rows.next().lite()? {
                    out.push(StateRow::mapped(BackendRow::Sqlite(row), &map)?);
                }
                Ok(out)
            }
            StateConn::Postgres(session) => {
                let (sql, params) = (pg_sql(sql), params.to_vec());
                let rows = self
                    .ask(session, move |c| c.query(&sql, &pg_params(&params)))?
                    .pg_as(&codes::STATE_BACKEND_FAILED)?;
                rows.iter()
                    .map(|row| StateRow::mapped(BackendRow::Postgres(row), &map))
                    .collect()
            }
        }
    }

    /// Whether the rows of `tables` are the ones the command was told: not in a transaction, whose reads decide what it writes, nor in a rehearsal that wrote them.
    fn told_before(&self, tables: &[&str]) -> bool {
        let wrote = |sql: &String| tables.iter().any(|table| sql.contains(table));
        !self.in_tx.get() || (self.rehearses.get() && !self.writes.borrow().iter().any(wrote))
    }

    /// [`Self::query`] of `tables`, answered from what the command was told before.
    pub(super) fn query_kept<T: Clone + Send + 'static>(
        &self,
        tables: &'static [&'static str],
        sql: &str,
        params: &[StateParam],
        map: impl Fn(&StateRow<'_>) -> T,
    ) -> Result<Vec<T>> {
        if !self.told_before(tables) {
            return self.query(sql, params, map);
        }
        match self.kept.rows(sql, params) {
            Ok(rows) => Ok(rows),
            Err(asked) => {
                let rows = self.query(sql, params, map)?;
                self.kept.keep(asked, tables, &rows);
                Ok(rows)
            }
        }
    }

    /// Drop what `sql` may have changed from what the command was told; a transaction does so at its commit.
    fn wrote(&self, sql: &str) {
        if sql.trim_start().starts_with("SELECT") {
            return;
        }
        match self.in_tx.get() {
            true => self.writes.borrow_mut().push(sql.to_string()),
            false => self.kept.written(sql),
        }
    }

    /// What `pick` takes from the first row of `sql` it accepts; the rows after the first [`FIRST_ROWS`] are read only when it accepted none of those.
    pub(super) fn query_first<R, T>(
        &self,
        sql: &str,
        params: &[StateParam],
        map: impl Fn(&StateRow<'_>) -> R,
        pick: impl Fn(R) -> Option<T>,
    ) -> Result<Option<T>> {
        let few = self.query(&format!("{sql} LIMIT {FIRST_ROWS}"), params, &map)?;
        let all_read = few.len() < FIRST_ROWS;
        match few.into_iter().find_map(&pick) {
            None if !all_read => Ok(self.query(sql, params, map)?.into_iter().find_map(pick)),
            found => Ok(found),
        }
    }

    /// `query` for at-most-one row — the first row, or `None`.
    pub(super) fn query_opt<T>(
        &self,
        sql: &str,
        params: &[StateParam],
        map: impl Fn(&StateRow<'_>) -> T,
    ) -> Result<Option<T>> {
        Ok(self.query(sql, params, map)?.into_iter().next())
    }

    /// Run an INSERT/UPDATE/DELETE on the active backend; returns rows affected.
    pub(super) fn execute(&self, sql: &str, params: &[StateParam]) -> Result<usize> {
        let changed = self.changed_by(sql, params);
        self.wrote(sql);
        changed
    }

    /// How many rows `sql` changes.
    fn changed_by(&self, sql: &str, params: &[StateParam]) -> Result<usize> {
        note_sent(sql);
        match &self.conn {
            StateConn::Sqlite(c) => {
                let _turn = self.write_turn();
                c.execute(sql, rusqlite::params_from_iter(params.iter()))
                    .lite()
            }
            StateConn::Postgres(session) => {
                let (sql, params) = (pg_sql(sql), params.to_vec());
                let rows = self
                    .ask(session, move |c| c.execute(&sql, &pg_params(&params)))?
                    .pg_as(&codes::STATE_BACKEND_FAILED)?;
                Ok(to_usize(rows))
            }
        }
    }

    /// The statement that opens a unit of work: SQLite takes the write lock at once, because a transaction that has read is refused it without a wait.
    fn begin_to_write(&self) -> &'static str {
        match &self.conn {
            StateConn::Sqlite(_) => {
                seeded!("unit-of-work-begins-deferred", "BEGIN", "BEGIN IMMEDIATE")
            }
            StateConn::Postgres(_) => "BEGIN",
        }
    }

    /// Run `work` as one unit of work: its statements commit together on `Ok` and roll back on `Err` or panic.
    pub(super) fn transaction<T>(&self, work: impl FnOnce() -> Result<T>) -> Result<T> {
        if self.in_tx.get() {
            return work();
        }
        let _turn = self.write_turn();
        self.batch(self.begin_to_write())?;
        self.in_tx.set(true);
        let open = OpenTx(self);
        let out = work()?;
        let committed = self.batch("COMMIT");
        for sql in self.writes.take() {
            self.kept.written(&sql);
        }
        committed?;
        self.in_tx.set(false);
        drop(open);
        Ok(out)
    }

    /// [`Db::transaction`] of a `work` that leaves the same rows however often it runs: begun once more when its session ended under it, waiting [`GHOST_WAIT`] at most for the rows a server still holds for that session.
    pub(super) fn repeatable<T>(&self, work: impl Fn() -> Result<T>) -> Result<T> {
        let done = self.transaction(&work);
        let cut = done.is_err()
            && !self.in_tx.get()
            && seeded!(
                "ledger-row-lost-with-its-session",
                false,
                self.session_ended()
            );
        match cut {
            true => self.transaction(|| {
                self.batch(&format!("SET LOCAL lock_timeout = '{GHOST_WAIT}'"))?;
                work()
            }),
            false => done,
        }
    }

    /// Whether the session with a state server is gone.
    fn session_ended(&self) -> bool {
        match &self.conn {
            StateConn::Sqlite(_) => false,
            StateConn::Postgres(session) => !session.is_open().unwrap_or(false),
        }
    }

    /// Run `work` inside a unit of work that is always rolled back, so what it decides is read and nothing it would write stays.
    pub(super) fn rehearsal<T>(&self, work: impl FnOnce() -> Result<T>) -> Result<T> {
        if self.in_tx.get() {
            return work();
        }
        let _turn = self.write_turn();
        self.batch(self.begin_to_write())?;
        self.in_tx.set(true);
        self.rehearses.set(true);
        let open = OpenTx(self);
        let out = work();
        drop(open);
        out
    }

    /// This process's turn at the SQLite file's write lock (see [`super::write_turn`]).
    pub(super) fn write_turn(&self) -> Option<write_turn::Turn> {
        let crate::state::StateRef::Sqlite(db) = &self.state_ref else {
            return None;
        };
        if self.in_tx.get() {
            return None;
        }
        write_turn::take(db, write_turn::PATIENCE)
    }

    /// What `statement` answers on `session`, opened again first only when no unit of work is open.
    pub(super) fn ask<T: Send + 'static, E: Send + 'static>(
        &self,
        session: &crate::state::pg_session::PgSession,
        statement: impl FnOnce(&mut postgres::Client) -> std::result::Result<T, E> + Send + 'static,
    ) -> Result<std::result::Result<T, E>> {
        session.ask(!self.in_tx.get(), statement)
    }

    /// Run a parameterless statement on the active backend.
    pub(super) fn batch(&self, sql: &str) -> Result<()> {
        let done = self.sent(sql);
        self.wrote(sql);
        done
    }

    /// Send `sql`, which has no parameters and no rows.
    fn sent(&self, sql: &str) -> Result<()> {
        note_sent(sql);
        match &self.conn {
            StateConn::Sqlite(c) => c.execute_batch(sql).lite(),
            StateConn::Postgres(session) => {
                let sql = sql.to_string();
                self.ask(session, move |c| c.batch_execute(&sql))?
                    .pg_as(&codes::STATE_BACKEND_FAILED)
            }
        }
    }
}

/// An open unit of work; dropping it before `COMMIT` succeeded rolls the transaction back.
struct OpenTx<'a>(&'a Db);

impl Drop for OpenTx<'_> {
    /// Roll back when the unit of work did not commit.
    fn drop(&mut self) {
        if self.0.in_tx.get() {
            crate::error::best_effort("rolling a transaction back", self.0.batch("ROLLBACK"));
            self.0.in_tx.set(false);
            self.0.rehearses.set(false);
            self.0.writes.take();
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::error::{Result, codes};
    use crate::state::row::{BackendRow, StateRow, StateText};
    use crate::state::{Db, StateStore};

    /// Every text comes back from its PostgreSQL form, which holds no NUL, and a text without one is stored as it is.
    #[test]
    fn a_text_with_a_nul_survives_its_pg_form() {
        for text in ["", "a", r"a\0b", "\\", "rivet:escaped", "é 😀"] {
            assert_eq!(StateText(text.into()).to_pg(), text);
        }
        for text in [
            "\0",
            "a\0b",
            "a\\\0",
            "\\0\0\\",
            "\0\0é",
            "rivet:escaped:",
            r"rivet:escaped:a\0\\",
            "rivet:escaped:rivet:escaped:\0",
        ] {
            let stored = StateText(text.into()).to_pg().into_owned();
            assert!(!stored.contains('\0'), "{stored:?}");
            assert_ne!(stored, text);
            assert_eq!(StateText::from_pg(stored), text);
        }
        assert_eq!(StateText::from_pg(r"a\0b".into()), r"a\0b");
    }

    /// Whether `unit`, which reads and then writes, kept another writer of the file out from its start, or the error its own write met.
    fn reads_then_writes_beside_another_writer(
        unit: impl FnOnce(&Db, &dyn Fn() -> Result<bool>) -> Result<bool>,
    ) -> Result<bool> {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("rivet.yaml");
        std::fs::write(&cfg, "# test").unwrap();
        let s = StateStore::open(cfg.to_str().unwrap()).unwrap();
        let other = rusqlite::Connection::open(dir.path().join(".rivet_state.db")).unwrap();
        other.busy_timeout(std::time::Duration::ZERO).unwrap();
        let row = "INSERT INTO export_state (export_name, last_cursor_value, last_run_at) \
                   VALUES (?1, '1', 'now')";
        unit(&s.db, &|| {
            s.db.query_opt("SELECT COUNT(*) FROM export_state", &[], |r| r.i64(0))?;
            let other_is_held = other.execute(row, ["theirs"]).is_err();
            s.db.execute(row, &["ours".into()])?;
            Ok(other_is_held)
        })
    }

    /// A unit of work that reads before it writes holds the write lock from its start.
    #[test]
    fn a_unit_of_work_that_reads_first_writes_beside_another_writer() {
        let done = reads_then_writes_beside_another_writer(|db, work| db.transaction(work));
        assert!(
            matches!(done, Ok(true)),
            "a unit of work that read first lost its write to another writer, or let that writer in: {done:?}"
        );
    }

    /// A rehearsal of a run's writes holds the write lock from its start, as the run's own unit of work does.
    #[test]
    fn a_rehearsal_that_reads_first_writes_beside_another_writer() {
        let done = reads_then_writes_beside_another_writer(|db, work| db.rehearsal(work));
        assert!(
            matches!(done, Ok(true)),
            "a rehearsal that read first lost its write to another writer, or let that writer in: {done:?}"
        );
    }

    #[test]
    fn query_execute_round_trip_over_the_seam() {
        let s = StateStore::open_in_memory().unwrap();
        let n =
            s.db.execute(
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

        let got: Option<(String, Option<String>)> =
            s.db.query_opt(
                "SELECT export_name, last_cursor_value FROM export_state WHERE export_name = ?1",
                &["orders".into()],
                |r| (r.text(0), r.opt_text(1)),
            )
            .unwrap();
        assert_eq!(got, Some(("orders".to_string(), Some("100".to_string()))));

        let none: Option<i64> =
            s.db.query_opt(
                "SELECT 1 FROM export_state WHERE export_name = ?1",
                &["nope".into()],
                |r| r.i64(0),
            )
            .unwrap();
        assert_eq!(none, None);
    }

    /// A unit of work on Postgres that fails after a write leaves none of it, and the next one commits.
    #[test]
    fn pg_a_unit_of_work_that_fails_leaves_nothing_of_it() {
        let url = match crate::host_env::EnvVar::TestStateUrl.var() {
            Ok(url) if url.starts_with("postgres") => url,
            _ => return crate::skip_log::skip_live("RIVET_TEST_STATE_URL names no postgres URL"),
        };
        let s = StateStore::open_at_ref(&crate::state::StateRef::Postgres(url.as_str().into()))
            .unwrap();
        let name = format!("pg_uow_{}", std::process::id());
        let write = || {
            s.db.execute(
                "INSERT INTO export_state (export_name, last_cursor_value, last_run_at) \
                 VALUES (?1, '1', 'now')",
                &[name.as_str().into()],
            )
        };
        let held = || {
            let mut other = crate::state::connect_pg(&url).unwrap();
            let sql = "SELECT COUNT(*) FROM export_state WHERE export_name = $1";
            other.query_one(sql, &[&name]).unwrap().get::<_, i64>(0)
        };
        let failed: Result<()> = s.db.transaction(|| {
            write()?;
            crate::rivet_bail!(codes::STATE_BACKEND_FAILED, "the second half of the work")
        });
        assert!(failed.is_err());
        assert_eq!(held(), 0, "a failed unit of work was committed");
        s.db.transaction(write).unwrap();
        assert_eq!(held(), 1);
        s.db.execute(
            "DELETE FROM export_state WHERE export_name = ?1",
            &[name.as_str().into()],
        )
        .unwrap();
    }

    /// A repeat meets the rows of its own lost session, which the server still holds, and gives up instead of waiting for it.
    #[test]
    fn pg_a_repeated_unit_of_work_does_not_wait_for_its_lost_session() {
        let url = match crate::host_env::EnvVar::TestStateUrl.var() {
            Ok(url) if url.starts_with("postgres") => url,
            _ => return crate::skip_log::skip_live("RIVET_TEST_STATE_URL names no postgres URL"),
        };
        let s = StateStore::open_at_ref(&crate::state::StateRef::Postgres(url.as_str().into()))
            .unwrap();
        let name = format!("pg_ghost_{}", std::process::id());
        let insert = format!(
            "INSERT INTO export_state (export_name, last_cursor_value, last_run_at) \
             VALUES ('{name}', '1', 'now')"
        );
        let (tell, told) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let held = insert.clone();
        let ghost = std::thread::spawn(move || {
            let mut lost = crate::state::connect_pg(&url).unwrap();
            lost.batch_execute(&format!("BEGIN; {held}")).unwrap();
            tell.send(()).unwrap();
            released
                .recv_timeout(std::time::Duration::from_secs(30))
                .ok();
            lost.batch_execute("ROLLBACK").unwrap();
        });
        told.recv().unwrap();
        let ran = std::cell::Cell::new(0);
        let out = s.db.repeatable(|| {
            ran.set(ran.get() + 1);
            match ran.get() {
                1 => s.db.batch("SELECT pg_terminate_backend(pg_backend_pid())"),
                _ => s.db.batch(&insert),
            }
        });
        release.send(()).ok();
        ghost.join().unwrap();
        let said = format!("{:#}", out.expect_err("the row is held by another session"));
        assert!(said.contains("lock timeout"), "{said}");
        assert_eq!(ran.get(), 2);
        s.db.batch("SELECT 1")
            .expect("the session goes on after the refusal");
    }

    /// The Postgres accessor reads every integer width, NULL as None, and refuses a non-integer by name and type.
    #[test]
    fn pg_accessor_reads_every_integer_width_and_refuses_other_types() {
        let Ok(url) = crate::host_env::EnvVar::TestStateUrl.var() else {
            return crate::skip_log::skip_live("RIVET_TEST_STATE_URL unset");
        };
        if !url.starts_with("postgres") {
            return crate::skip_log::skip_live("RIVET_TEST_STATE_URL is not a postgres URL");
        }
        let mut client = crate::state::connect_pg(&url).expect("connect pg state");
        let row = client
            .query_one(
                "SELECT CAST(-7 AS INT2) AS a, 70000 AS b, CAST(5000000000 AS INT8) AS c, \
                 CAST(NULL AS INT4) AS d, 'x' AS e",
                &[],
            )
            .unwrap();
        let read = |i: usize| StateRow::mapped(BackendRow::Postgres(&row), |r| r.i64(i));
        let opt = |i: usize| StateRow::mapped(BackendRow::Postgres(&row), |r| r.opt_i64(i));
        assert_eq!(
            (read(0).unwrap(), read(1).unwrap(), read(2).unwrap()),
            (-7, 70000, 5_000_000_000)
        );
        assert_eq!((opt(1).unwrap(), opt(3).unwrap()), (Some(70000), None));
        for (got, says) in [
            (read(3).map(|_| ()), "state column d cannot be read: "),
            (opt(4).map(|_| ()), "state column e cannot be read: "),
            (read(9).map(|_| ()), "state column #9 cannot be read: "),
        ] {
            let e = got.unwrap_err();
            crate::error::assert_coded(&e, "RIVET_STATE_BACKEND_FAILED", 1);
            assert!(format!("{e:#}").contains(says), "{e:#}");
        }
    }

    /// A SQLite column holding another type than rivet stores is a coded refusal that names it, never a panic.
    #[test]
    fn a_state_column_of_another_type_is_refused_by_name() {
        let s = StateStore::open_in_memory().unwrap();
        let read = |sql: &str| {
            s.db.query(sql, &[], |r| (r.text(0), r.i64(1), r.opt_bool(2)))
        };
        assert_eq!(
            read("SELECT 'a', 1, NULL").unwrap(),
            [("a".to_string(), 1, None)]
        );
        for (sql, column) in [
            ("SELECT x'ff' AS name, 1, NULL", "name"),
            ("SELECT 'a', 'many' AS total, NULL", "total"),
            ("SELECT 'a', NULL AS total, 'no' AS done", "total"),
            ("SELECT 'a', 1", "#2"),
        ] {
            let e = read(sql).unwrap_err();
            assert_eq!(
                crate::error::code_of(&e),
                Some(crate::error::codes::STATE_BACKEND_FAILED),
                "{sql}"
            );
            assert!(
                format!("{e:#}").contains(&format!("state column {column} cannot be read")),
                "{sql}: {e:#}"
            );
        }
    }

    const INSERT: &str = "INSERT INTO export_state (export_name, last_cursor_value, last_run_at) \
                          VALUES (?1, NULL, 'now')";

    /// Rows in `export_state`, as `store` sees them.
    fn count(store: &StateStore) -> i64 {
        store
            .db
            .query_opt("SELECT COUNT(*) FROM export_state", &[], |r| r.i64(0))
            .unwrap()
            .unwrap()
    }

    #[test]
    fn a_committed_unit_of_work_is_visible_to_another_connection() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.db");
        let a = StateStore::open_at_path(&path).unwrap();
        a.db.transaction(|| {
            a.db.execute(INSERT, &["x".into()])?;
            a.db.execute(INSERT, &["y".into()])?;
            Ok(())
        })
        .unwrap();
        assert_eq!(count(&StateStore::open_at_path(&path).unwrap()), 2);
    }

    #[test]
    fn a_failed_unit_of_work_rolls_back_its_earlier_statements() {
        let s = StateStore::open_in_memory().unwrap();
        let r = s.db.transaction(|| -> Result<()> {
            s.db.execute(INSERT, &["a".into()])?;
            Err(test_anyhow!("the second statement failed"))
        });
        assert!(r.is_err());
        assert_eq!(count(&s), 0, "the first statement must not survive");
        s.db.transaction(|| s.db.execute(INSERT, &["b".into()]).map(drop))
            .unwrap();
        assert_eq!(count(&s), 1, "the store opens a fresh unit afterwards");
    }

    #[test]
    fn a_nested_unit_of_work_joins_the_outer_one() {
        let s = StateStore::open_in_memory().unwrap();
        let r = s.db.transaction(|| -> Result<()> {
            s.db.transaction(|| s.db.execute(INSERT, &["inner".into()]).map(drop))?;
            Err(test_anyhow!(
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
        let unit = || {
            let _ = s.db.transaction(|| -> Result<()> {
                s.db.execute(INSERT, &["p".into()])?;
                panic!("worker panicked mid-unit")
            });
        };
        #[expect(
            clippy::disallowed_methods,
            reason = "the test catches the panic it provokes"
        )]
        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(unit));
        assert!(r.is_err());
        assert_eq!(count(&s), 0);
        s.db.transaction(|| s.db.execute(INSERT, &["after".into()]).map(drop))
            .unwrap();
        assert_eq!(count(&s), 1);
    }
}
