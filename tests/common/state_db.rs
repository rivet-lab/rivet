//! The one reader of rivet's state, over either backend.
//!
//! A test names the state it graded through [`StateAt::resolve`] (the `RIVET_STATE_URL` it passed to
//! rivet, else the backend under test, else the SQLite file beside the config) and reads it through a
//! [`StateDb`]: one SQL text per question, `$n` placeholders, the same typed cells from SQLite and
//! Postgres. A query the backend refuses panics here; nothing a test reads is swallowed into "no rows".

use std::cell::RefCell;
use std::path::{Path, PathBuf};

use crate::common::cells;
use crate::common::state;
use rivet::state::StateRef;
use rusqlite::{Connection, types::ValueRef};

/// Where a run keeps its state.
#[derive(Clone, Debug)]
pub enum StateAt {
    Sqlite(PathBuf),
    Postgres(String),
}

/// Declares [`StateBackend`] with `ALL` and each backend's `StateRef` variant name read from the declaration.
macro_rules! state_backends {
    ($($variant:ident),+ $(,)?) => {
        /// The state backends rivet has: one per [`StateRef`] variant.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum StateBackend {
            $($variant),+
        }

        impl StateBackend {
            /// Every backend, in [`StateRef`] declaration order; its length is the number of `StateRef` variants.
            pub const ALL: [StateBackend; StateRef::VARIANT_NAMES.len()] = [$(StateBackend::$variant),+];

            /// The `StateRef` variant this backend is.
            pub const fn variant_name(self) -> &'static str {
                match self {
                    $(StateBackend::$variant => stringify!($variant)),+
                }
            }
        }
    };
}

state_backends!(Sqlite, Postgres);

const _: () = {
    let mut i = 0;
    while i < StateBackend::ALL.len() {
        let b = StateBackend::ALL[i];
        assert!(
            cells::same(b.variant_name(), StateRef::VARIANT_NAMES[i]),
            "StateBackend::ALL follows the StateRef variants in declaration order"
        );
        assert!(
            b.label().eq_ignore_ascii_case(b.variant_name()),
            "a backend's label is its StateRef variant name in lower case"
        );
        i += 1;
    }
};

impl StateBackend {
    /// The backend a `RIVET_STATE_URL` value selects: a `postgres` URL is Postgres, an empty or `sqlite:` value is SQLite.
    pub fn of_url(url: &str) -> Self {
        if url.starts_with("postgres") {
            StateBackend::Postgres
        } else {
            StateBackend::Sqlite
        }
    }

    /// The word a verdict line names it by.
    pub const fn label(self) -> &'static str {
        match self {
            StateBackend::Sqlite => "sqlite",
            StateBackend::Postgres => "postgres",
        }
    }
}

impl From<&StateRef> for StateBackend {
    /// The backend of the product's own state reference.
    fn from(r: &StateRef) -> Self {
        match r {
            StateRef::Sqlite(_) => StateBackend::Sqlite,
            StateRef::Postgres(_) => StateBackend::Postgres,
        }
    }
}

impl StateAt {
    /// The product's reference to this state.
    pub fn state_ref(&self) -> StateRef {
        match self {
            StateAt::Sqlite(file) => StateRef::Sqlite(file.clone()),
            StateAt::Postgres(url) => {
                StateRef::Postgres(rivet_core::facade::secret::Secret::new(url.as_str()))
            }
        }
    }

    /// Its backend, read through the product's own type.
    pub fn backend(&self) -> StateBackend {
        StateBackend::from(&self.state_ref())
    }

    /// The state a `RIVET_STATE_URL` value names for a run in `config_dir`: `sqlite:<path>` (a relative path anchored there, as rivet anchors it) or empty is SQLite, a `postgres` URL is Postgres.
    pub fn from_url(url: &str, config_dir: &Path) -> StateAt {
        match StateBackend::of_url(url) {
            StateBackend::Postgres => StateAt::Postgres(url.to_string()),
            StateBackend::Sqlite => match url.strip_prefix("sqlite:") {
                Some(path) => {
                    let path = Path::new(path.strip_prefix("//").unwrap_or(path));
                    StateAt::Sqlite(if path.is_absolute() {
                        path.to_path_buf()
                    } else {
                        config_dir.join(path)
                    })
                }
                None => StateAt::Sqlite(config_dir.join(".rivet_state.db")),
            },
        }
    }

    /// The state a rivet child spawned with `envs` in `config_dir` uses: the last `RIVET_STATE_URL` (empty pins SQLite), else the backend under test, else `.rivet_state.db` beside the config.
    pub fn resolve(envs: &[(&str, &str)], config_dir: &Path) -> StateAt {
        let url = envs
            .iter()
            .rev()
            .find(|(k, _)| *k == "RIVET_STATE_URL")
            .map(|(_, v)| v.to_string())
            .or_else(state::state_url_under_test)
            .unwrap_or_default();
        StateAt::from_url(&url, config_dir)
    }
}

/// One value read from a state row.
#[derive(Clone, Debug, PartialEq)]
pub enum Cell {
    Null,
    Int(i64),
    Bool(bool),
    Text(String),
}

/// A Rust type a [`Cell`] reads as.
pub trait FromCell: Sized {
    fn from_cell(cell: &Cell) -> Result<Self, String>;
}

impl FromCell for String {
    fn from_cell(cell: &Cell) -> Result<Self, String> {
        match cell {
            Cell::Text(s) => Ok(s.clone()),
            other @ (Cell::Null | Cell::Int(_) | Cell::Bool(_)) => {
                Err(format!("{other:?} is not text"))
            }
        }
    }
}

impl FromCell for i64 {
    fn from_cell(cell: &Cell) -> Result<Self, String> {
        match cell {
            Cell::Int(n) => Ok(*n),
            other @ (Cell::Null | Cell::Bool(_) | Cell::Text(_)) => {
                Err(format!("{other:?} is not an integer"))
            }
        }
    }
}

impl FromCell for bool {
    fn from_cell(cell: &Cell) -> Result<Self, String> {
        match cell {
            Cell::Bool(b) => Ok(*b),
            Cell::Int(0) => Ok(false),
            Cell::Int(1) => Ok(true),
            other @ (Cell::Null | Cell::Int(_) | Cell::Text(_)) => {
                Err(format!("{other:?} is not a flag"))
            }
        }
    }
}

impl<T: FromCell> FromCell for Option<T> {
    fn from_cell(cell: &Cell) -> Result<Self, String> {
        match cell {
            Cell::Null => Ok(None),
            other @ (Cell::Int(_) | Cell::Bool(_) | Cell::Text(_)) => T::from_cell(other).map(Some),
        }
    }
}

/// One row, its cells in the order the query selected them.
#[derive(Debug)]
pub struct Row(Vec<Cell>);

impl Row {
    /// Column `i` read as `T`; panics when the row has no such column or it is not a `T`.
    pub fn get<T: FromCell>(&self, i: usize) -> T {
        let cell = self
            .0
            .get(i)
            .unwrap_or_else(|| panic!("state row {self:?} has no column {i}"));
        T::from_cell(cell).unwrap_or_else(|why| panic!("state row {self:?}, column {i}: {why}"))
    }
}

enum Conn {
    Sqlite(Connection),
    Postgres(Box<RefCell<postgres::Client>>),
}

/// A handle to one state backend. Open once, query many.
pub struct StateDb {
    at: StateAt,
    conn: Conn,
}

/// `$n` placeholders as SQLite spells them.
fn for_sqlite(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut chars = sql.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '$' && chars.peek().is_some_and(char::is_ascii_digit) {
            out.push('?');
        } else {
            out.push(c);
        }
    }
    out
}

fn sqlite_cell(v: ValueRef<'_>) -> Result<Cell, String> {
    match v {
        ValueRef::Null => Ok(Cell::Null),
        ValueRef::Integer(n) => Ok(Cell::Int(n)),
        ValueRef::Text(t) => String::from_utf8(t.to_vec())
            .map(Cell::Text)
            .map_err(|e| e.to_string()),
        other @ (ValueRef::Real(_) | ValueRef::Blob(_)) => Err(format!(
            "a {:?} cell: cast it in the query",
            other.data_type()
        )),
    }
}

fn postgres_cell(row: &postgres::Row, i: usize) -> Result<Cell, String> {
    use postgres::types::Type;
    let col = &row.columns()[i];
    let read = |why: postgres::Error| format!("column `{}`: {why}", col.name());
    let ty = col.type_();
    if *ty == Type::BOOL {
        let v: Option<bool> = row.try_get(i).map_err(read)?;
        Ok(v.map_or(Cell::Null, Cell::Bool))
    } else if *ty == Type::INT2 {
        let v: Option<i16> = row.try_get(i).map_err(read)?;
        Ok(v.map_or(Cell::Null, |n| Cell::Int(i64::from(n))))
    } else if *ty == Type::INT4 {
        let v: Option<i32> = row.try_get(i).map_err(read)?;
        Ok(v.map_or(Cell::Null, |n| Cell::Int(i64::from(n))))
    } else if *ty == Type::INT8 {
        let v: Option<i64> = row.try_get(i).map_err(read)?;
        Ok(v.map_or(Cell::Null, Cell::Int))
    } else if *ty == Type::TEXT || *ty == Type::VARCHAR || *ty == Type::BPCHAR {
        let v: Option<String> = row.try_get(i).map_err(read)?;
        Ok(v.map_or(Cell::Null, Cell::Text))
    } else {
        Err(format!(
            "column `{}` is {ty}: cast it in the query",
            col.name()
        ))
    }
}

impl StateDb {
    /// Open the state `at` names.
    pub fn open(at: StateAt) -> Self {
        let conn = match &at {
            StateAt::Sqlite(file) => Conn::Sqlite(
                Connection::open(file)
                    .unwrap_or_else(|e| panic!("open state db {}: {e}", file.display())),
            ),
            StateAt::Postgres(url) => Conn::Postgres(Box::new(RefCell::new(
                postgres::Client::connect(url, postgres::NoTls)
                    .unwrap_or_else(|e| panic!("connect to the Postgres state: {e}")),
            ))),
        };
        Self { at, conn }
    }

    /// The state a rivet child spawned with `envs` next to `cfg` uses (see [`StateAt::resolve`]).
    pub fn for_run(cfg: &Path, envs: &[(&str, &str)]) -> Self {
        Self::open(StateAt::resolve(envs, config_dir(cfg)))
    }

    /// The state rivet wrote for a run of the config `cfg` that passed no `RIVET_STATE_URL` of its own: the backend under test.
    pub fn next_to_config(cfg: &Path) -> Self {
        Self::for_run(cfg, &[])
    }

    /// Where it reads.
    pub fn at(&self) -> &StateAt {
        &self.at
    }

    /// Its backend.
    pub fn backend(&self) -> StateBackend {
        self.at.backend()
    }

    /// The rows of `sql` (`$n` placeholders bound to `params`), or the backend's refusal.
    pub fn try_rows(&self, sql: &str, params: &[&str]) -> Result<Vec<Row>, String> {
        match &self.conn {
            Conn::Sqlite(c) => {
                let mut stmt = c.prepare(&for_sqlite(sql)).map_err(|e| e.to_string())?;
                let width = stmt.column_count();
                let mut rows = stmt
                    .query(rusqlite::params_from_iter(params))
                    .map_err(|e| e.to_string())?;
                let mut out = Vec::new();
                while let Some(r) = rows.next().map_err(|e| e.to_string())? {
                    let cells = (0..width)
                        .map(|i| sqlite_cell(r.get_ref(i).map_err(|e| e.to_string())?))
                        .collect::<Result<Vec<_>, _>>()?;
                    out.push(Row(cells));
                }
                Ok(out)
            }
            Conn::Postgres(c) => {
                let args: Vec<&(dyn postgres::types::ToSql + Sync)> = params
                    .iter()
                    .map(|p| -> &(dyn postgres::types::ToSql + Sync) { p })
                    .collect();
                let rows = c
                    .borrow_mut()
                    .query(sql, &args)
                    .map_err(|e| format!("{e}: {:?}", std::error::Error::source(&e)))?;
                rows.iter()
                    .map(|r| {
                        (0..r.len())
                            .map(|i| postgres_cell(r, i))
                            .collect::<Result<Vec<_>, _>>()
                            .map(Row)
                    })
                    .collect()
            }
        }
    }

    /// The rows of `sql`; panics when the backend refuses it.
    pub fn rows(&self, sql: &str, params: &[&str]) -> Vec<Row> {
        self.try_rows(sql, params).unwrap_or_else(|why| {
            panic!(
                "state read on {} refused: `{sql}`: {why}",
                self.backend().label()
            )
        })
    }

    /// The first row of `sql`, or `None` when it returns none; panics when the backend refuses it.
    pub fn row(&self, sql: &str, params: &[&str]) -> Option<Row> {
        self.rows(sql, params).into_iter().next()
    }

    /// Run one statement; returns how many rows it changed, and panics when the backend refuses it.
    pub fn execute(&self, sql: &str, params: &[&str]) -> u64 {
        let refused = |why: String| -> ! {
            panic!(
                "state write on {} refused: `{sql}`: {why}",
                self.backend().label()
            )
        };
        match &self.conn {
            Conn::Sqlite(c) => c
                .execute(&for_sqlite(sql), rusqlite::params_from_iter(params))
                .map(|n| u64::try_from(n).expect("a row count"))
                .unwrap_or_else(|e| refused(e.to_string())),
            Conn::Postgres(c) => {
                let args: Vec<&(dyn postgres::types::ToSql + Sync)> = params
                    .iter()
                    .map(|p| -> &(dyn postgres::types::ToSql + Sync) { p })
                    .collect();
                c.borrow_mut().execute(sql, &args).unwrap_or_else(|e| {
                    refused(format!("{e}: {:?}", std::error::Error::source(&e)))
                })
            }
        }
    }

    /// Whether no rivet made its tables in this PostgreSQL database yet; a SQLite file is made with them.
    pub fn is_new(&self) -> bool {
        let sql = "SELECT to_regclass('rivet_schema_version')::text";
        self.backend() == StateBackend::Postgres
            && self
                .row(sql, &[])
                .is_none_or(|row| row.get::<Option<String>>(0).is_none())
    }

    /// The highest state schema version this state holds.
    pub fn schema_version(&self) -> i64 {
        let table = match self.backend() {
            StateBackend::Sqlite => "schema_version",
            StateBackend::Postgres => "rivet_schema_version",
        };
        self.row(&format!("SELECT MAX(version) FROM {table}"), &[])
            .expect("an aggregate returns a row")
            .get(0)
    }
}

/// The directory a config sits in, where rivet keeps its SQLite state.
pub fn config_dir(cfg: &Path) -> &Path {
    cfg.parent().expect("config path has a parent dir")
}
