//! What a load saw of its tables before it writes, so that no check asks the warehouse for it again.

use std::cell::RefCell;
use std::collections::BTreeMap;

use crate::error::Result;
use crate::load::{ObjectKind, TargetLoader, before_write};

/// What a warehouse object is, and the names of its columns when it is a table.
#[derive(Debug, Clone)]
pub struct Look {
    pub kind: ObjectKind,
    pub columns: Vec<String>,
}

impl Look {
    /// A look at `table` by its columns, asking what it is only when it has none: only a table has.
    pub fn by_columns(loader: &dyn TargetLoader, table: &str) -> Result<Self> {
        let columns = loader.column_names(table)?;
        let kind = match columns.is_empty() {
            true => loader.object_kind(table)?,
            false => ObjectKind::Table,
        };
        Ok(Self { kind, columns })
    }
}

/// The tables `loader` was asked about, each once.
pub struct Looks<'a> {
    pub(crate) loader: &'a dyn TargetLoader,
    seen: RefCell<BTreeMap<String, Look>>,
    kinds: RefCell<BTreeMap<String, ObjectKind>>,
}

impl<'a> Looks<'a> {
    /// Nothing seen of the tables of `loader` yet.
    pub fn through(loader: &'a dyn TargetLoader) -> Self {
        Self {
            loader,
            seen: RefCell::default(),
            kinds: RefCell::default(),
        }
    }

    /// What `table` was at the first look, which is taken now when there was none.
    pub fn at(&self, table: &str) -> Result<Look> {
        if let Some(seen) = self.seen.borrow().get(table) {
            return Ok(seen.clone());
        }
        let look = before_write(self.loader.look_at(table))?;
        self.seen.borrow_mut().insert(table.into(), look.clone());
        Ok(look)
    }

    /// What `table` is, asked only when neither a look nor an earlier question told it.
    pub fn kind_of(&self, table: &str) -> Result<ObjectKind> {
        let looked = self.seen.borrow().get(table).map(|look| look.kind);
        if let Some(kind) = looked.or_else(|| self.kinds.borrow().get(table).copied()) {
            return Ok(kind);
        }
        let kind = before_write(self.loader.object_kind(table))?;
        self.kinds.borrow_mut().insert(table.into(), kind);
        Ok(kind)
    }
}
