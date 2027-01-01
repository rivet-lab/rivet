//! The capture instances of one table, and the way a stream takes through them: an instance keeps the columns it was created with, so a column added later is captured by a second one.

use crate::mssql::instance_catalog::literal;
use crate::sql::dialect::SqlEngine;
use crate::sql::quote_ident;
use tiberius::Row;

/// The longest name the server gives a capture instance.
const LONGEST_NAME: usize = 100;

/// A column by the number the server gave it, which no later column of the table gets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Numbered {
    pub(super) id: i32,
    pub(super) name: String,
}

/// One capture instance of the table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Instance {
    pub(super) name: String,
    /// The lowest position it holds, in bare lower-case hex.
    pub(super) start: String,
    role: Option<String>,
    columns: Vec<Numbered>,
}

impl Instance {
    /// The highest column number it captures.
    fn last(&self) -> i32 {
        self.columns.iter().map(|c| c.id).max().unwrap_or(0)
    }

    /// Whether it holds the first change after `from`.
    fn covers(&self, from: &str) -> bool {
        next_lsn(from).is_some_and(|next| self.start <= next)
    }
}

/// A table's columns and capture instances, the oldest instance first.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Instances {
    /// The schema and the name of the table.
    pub(super) relation: Option<(String, String)>,
    table: Vec<Numbered>,
    /// The columns of the table the login may not read.
    unreadable: Vec<Numbered>,
    of: Vec<Instance>,
}

/// Where a stream starts.
#[derive(Debug, Clone, Copy)]
pub(super) struct From<'a> {
    /// The position it has read, in bare lower-case hex.
    pub(super) lsn: &'a str,
    /// The highest column number it has delivered the values of, when its checkpoint says so.
    pub(super) columns_through: Option<i32>,
}

/// The point where a stream takes up columns its instance so far does not carry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Turn {
    /// The instance read from here on.
    pub(super) to: String,
    /// The position of the rows read again, past every change delivered before them.
    pub(super) at: String,
    /// The position a run resumes from once they are delivered.
    pub(super) resumes: String,
    /// The columns `to` carries and the stream has not delivered.
    pub(super) added: Vec<String>,
    /// What is selected of a row read again.
    columns: Vec<String>,
    /// Whether a row without a value in an added column is read again too: the stream delivered one before.
    every: bool,
}

/// The way of a stream through the instances of its table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Route {
    /// The instance the first poll reads.
    pub(super) first: String,
    pub(super) turn: Option<Turn>,
    /// The instance the stream ends up on.
    pub(super) last: String,
    /// The highest column number delivered before the turn, or by the whole way when there is none; `None` when the login may not read it.
    pub(super) columns_through: Option<i32>,
    /// The same after the turn.
    pub(super) through_after: Option<i32>,
}

/// The position `by` places from `lsn`; `None` for text that is no LSN and for a place no LSN has.
fn beside(lsn: &str, by: i128) -> Option<String> {
    let at = i128::from_str_radix(lsn, 16).ok()?.checked_add(by)?;
    (at >= 0).then(|| format!("{at:0width$x}", width = lsn.len()))
}

/// The position after `lsn`.
fn next_lsn(lsn: &str) -> Option<String> {
    beside(lsn, 1)
}

impl Route {
    /// The way of a stream that stays on the instance `named`, whose columns delivered so far are `through`.
    pub(super) fn only(named: &str, through: Option<i32>) -> Self {
        Self {
            first: named.to_string(),
            turn: None,
            last: named.to_string(),
            columns_through: through,
            through_after: through,
        }
    }

    /// The position a checkpoint at `lsn` resumes from, and the highest column number delivered up to it.
    pub(super) fn resumes(&self, lsn: &str) -> (String, Option<i32>) {
        match &self.turn {
            Some(turn) if lsn < turn.at.as_str() => (lsn.to_string(), self.columns_through),
            Some(turn) if lsn == turn.at => (turn.resumes.clone(), self.through_after),
            _ => (lsn.to_string(), self.through_after),
        }
    }
}

impl Instances {
    /// The instances the rows of [`catalog_sql`] describe.
    pub(super) fn of(rows: &[Row]) -> Self {
        let mut read = Self::default();
        let mut owners = Vec::new();
        for row in rows {
            let text = |i: usize| row.get::<&str, _>(i).map(str::to_string);
            let (Some(kind), Some(owner), Some(name)) = (text(0), row.get::<i32, _>(1), text(2))
            else {
                continue;
            };
            let id = row.get::<i32, _>(3).unwrap_or_default();
            match kind.as_str() {
                TABLE => read.relation = text(5).map(|schema| (schema, name)),
                INSTANCE => {
                    owners.push(owner);
                    read.of.push(Instance {
                        name,
                        start: crate::mssql::cdc::bare_lsn(&text(4).unwrap_or_default()),
                        role: text(5),
                        columns: Vec::new(),
                    });
                }
                CAPTURED => {
                    let of = owners.iter().position(|o| *o == owner);
                    if let Some(instance) = of.and_then(|at| read.of.get_mut(at)) {
                        instance.columns.push(Numbered { id, name });
                    }
                }
                _ => read.table.push(Numbered { id, name }),
            }
        }
        read
    }

    /// These instances for a login that may not read the columns `unreadable` of the table.
    pub(super) fn without(mut self, unreadable: &[String]) -> Self {
        let (kept, denied) = self
            .table
            .into_iter()
            .partition(|c| !unreadable.contains(&c.name));
        self.table = kept;
        self.unreadable = denied;
        self
    }

    /// The instance named `name`.
    fn named(&self, name: &str) -> Option<&Instance> {
        self.of.iter().find(|i| i.name == name)
    }

    /// Whether `instance` carries the table's columns up to its own last one, none of them replaced since and none the login may not read.
    fn fits(&self, instance: &Instance) -> bool {
        let last = instance.last();
        let replaced = |c: &Numbered| self.table.iter().any(|t| t.name == c.name && t.id != c.id);
        self.table
            .iter()
            .filter(|t| t.id <= last)
            .all(|t| instance.columns.contains(t))
            && !instance.columns.iter().any(replaced)
            && !self.unreadable.iter().any(|c| instance.columns.contains(c))
    }

    /// The columns of the table added after the last one `instance` carries.
    fn added_after(&self, instance: &Instance) -> Vec<String> {
        let last = instance.last();
        let later = self.table.iter().filter(|t| t.id > last);
        later.map(|t| t.name.clone()).collect()
    }

    /// The instance a stream configured with `named` ends up on: that one while it carries every column, else the newest created after it that carries more.
    fn target(&self, named: &str) -> Option<&Instance> {
        let at = self.of.iter().position(|i| i.name == named)?;
        let own = self.of.get(at)?;
        if !self.fits(own) || self.added_after(own).is_empty() {
            return Some(own);
        }
        let newer = self.of.iter().skip(at).skip(1).rev();
        Some(
            newer
                .filter(|i| self.fits(i) && i.last() > own.last())
                .find(|_| seeded!("mssql-newer-capture-instance-not-followed", false, true))
                .unwrap_or(own),
        )
    }

    /// Whether `instance` carries every column of the table the login may read.
    fn whole(&self, instance: &Instance) -> bool {
        self.fits(instance) && self.added_after(instance).is_empty()
    }

    /// The way of a stream configured with the instance `named` that has read up to `from`, or nothing yet; `None` when there is no such instance.
    pub(super) fn route(&self, named: &str, from: Option<From<'_>>) -> Option<Route> {
        let own = self.named(named)?;
        let last = self.target(named)?;
        let stays = Route::only(&last.name, Some(last.last()));
        let before_own = beside(&own.start, -1);
        let from = match (from, &before_own) {
            (Some(from), _) => from,
            (None, Some(lsn)) if last.name != own.name => From {
                lsn,
                columns_through: None,
            },
            (None, _) => return Some(stays),
        };
        let others = self.of.iter().filter(|i| i.name != last.name);
        let mut older = others.filter(|i| self.fits(i) && self.fits(last));
        if last.covers(from.lsn) {
            let sibling = older.find(|i| i.last() < last.last());
            let known = from.columns_through.or(sibling.map(Instance::last));
            return Some(
                match self.turn(last, known.unwrap_or(last.last()), from.lsn) {
                    Some(turn) if !turn.added.is_empty() => Route {
                        turn: Some(turn),
                        columns_through: known,
                        ..stays
                    },
                    _ => stays,
                },
            );
        }
        let Some(first) = older.find(|i| i.covers(from.lsn) && i.start < last.start) else {
            return Some(stays);
        };
        let turn = self.turn(last, first.last(), &last.start)?;
        Some(Route {
            first: first.name.clone(),
            columns_through: Some(first.last()),
            turn: Some(Turn {
                every: from.columns_through.is_some_and(|told| told > first.last()),
                ..turn
            }),
            ..stays
        })
    }

    /// The turn to the instance `to` of a stream that has read up to `resumes` and delivered the columns up to the number `known`.
    fn turn(&self, to: &Instance, known: i32, resumes: &str) -> Option<Turn> {
        let unseen = self.table.is_empty();
        let kept = || {
            to.columns
                .iter()
                .filter(|c| unseen || self.table.contains(c))
        };
        Some(Turn {
            to: to.name.clone(),
            at: next_lsn(resumes)?,
            resumes: resumes.to_string(),
            added: kept()
                .filter(|c| c.id > known)
                .map(|c| c.name.clone())
                .collect(),
            columns: kept().map(|c| c.name.clone()).collect(),
            every: false,
        })
    }

    /// What to do about an instance that leaves out columns added after it was created, for a stream configured with `named` that has read up to `lsn`; `None` when others are missing too. The new instance is made over the columns of `list`, or over all of them.
    pub(super) fn remedy(
        &self,
        named: &str,
        lsn: Option<&str>,
        list: Option<&[String]>,
    ) -> Option<String> {
        let last = self.target(named)?;
        if self.whole(last) {
            return Some(format!(
                "Capture instance '{}' carries them: run again, and the stream goes over to it",
                last.name
            ));
        }
        let (schema, table) = self.relation.as_ref()?;
        let read = |lsn: &str| self.of.iter().find(|i| self.fits(i) && i.covers(lsn));
        let kept = match lsn {
            Some(lsn) if !last.covers(lsn) => read(lsn)?,
            Some(_) => last,
            None => self.named(named)?,
        };
        if !self.fits(kept) {
            return None;
        }
        let of_table = format!(
            "@source_schema = {}, @source_name = {}",
            literal(schema),
            literal(table)
        );
        let only = list.map_or_else(String::new, |columns| {
            let quoted = columns.iter().map(|c| quote_ident(SqlEngine::Mssql, c));
            let list = quoted.collect::<Vec<_>>().join(", ");
            format!(", @captured_column_list = {}", literal(&list))
        });
        let role = kept.role.as_deref().map_or("NULL".to_string(), literal);
        let kept = &kept.name;
        let spare = self.of.iter().find(|i| i.name != *kept);
        let room = spare.map_or_else(String::new, |spare| {
            format!(
                "SQL Server keeps at most two instances of a table, and the stream does not need \
                 '{}': first `EXEC sys.sp_cdc_disable_table {of_table}, @capture_instance = {}`. ",
                spare.name,
                literal(&spare.name)
            )
        });
        let point = if kept == named {
            String::new()
        } else {
            format!(", with `cdc.capture_instance: {kept}` in the config")
        };
        Some(format!(
            "Keep '{kept}' and create a second instance beside it. {room}`EXEC \
             sys.sp_cdc_enable_table {of_table}, @role_name = {role}, @capture_instance = {}{only}`. \
             Then run again{point}: the stream reads '{kept}' up to the start of the new instance, \
             takes the values of the added column(s) [{}] from the table and goes on from the new \
             instance. No new baseline is needed",
            literal(&self.free_name(kept)),
            self.named(kept)
                .map_or_else(Vec::new, |i| self.added_after(i))
                .join(", "),
        ))
    }

    /// A name like `taken` that no instance of the table has.
    fn free_name(&self, taken: &str) -> String {
        let stem = match taken.rsplit_once('_') {
            Some((stem, number)) if number.parse::<u32>().is_ok() => stem,
            Some(_) | None => taken,
        };
        (2..100)
            .map(|n: u32| {
                let tail = format!("_{n}");
                let room = LONGEST_NAME.checked_sub(tail.len()).unwrap_or(LONGEST_NAME);
                format!("{}{tail}", stem.chars().take(room).collect::<String>())
            })
            .find(|name| self.named(name).is_none())
            .unwrap_or_default()
    }
}

/// What a row of the answer of [`catalog_sql`] describes: the table, a capture instance, or a column it captures; any other is a column of the table.
const TABLE: &str = "r";
const INSTANCE: &str = "i";
const CAPTURED: &str = "c";

/// The reads behind [`Instances::of`] for the table of `capture_instance`, each of one table and in its own statement.
pub(super) fn catalog_sql(capture_instance: &str) -> String {
    format!(
        "DECLARE @source int; \
         SELECT @source = source_object_id FROM cdc.change_tables WHERE capture_instance = {}; \
         DECLARE @of TABLE (id int, name sysname, start varchar(24), role sysname NULL, made datetime); \
         INSERT @of SELECT object_id, capture_instance, CONVERT(varchar(24), start_lsn, 1), role_name, create_date \
           FROM cdc.change_tables WHERE source_object_id = @source; \
         SELECT '{TABLE}', @source, OBJECT_NAME(@source), 0, '', OBJECT_SCHEMA_NAME(@source); \
         SELECT '{INSTANCE}', id, name, 0, start, role FROM @of ORDER BY made, id; \
         SELECT '{CAPTURED}', object_id, column_name, column_id, '', '' \
           FROM cdc.captured_columns WHERE object_id IN (SELECT id FROM @of) \
          ORDER BY object_id, column_ordinal; \
         SELECT 't', object_id, name, column_id, '', '' \
           FROM sys.columns WHERE object_id = @source ORDER BY column_id;",
        literal(capture_instance)
    )
}

/// The query for the capture instances of the configured `table`, by name.
pub(super) fn names_sql(table: &str) -> String {
    format!(
        "SELECT capture_instance FROM cdc.change_tables \
          WHERE source_object_id = OBJECT_ID({}) ORDER BY capture_instance",
        literal(table)
    )
}

impl Turn {
    /// The read of the rows of `schema.table` the added columns have values in, as updates at the turn; `top` bounds it.
    pub(super) fn rows_sql(&self, (schema, table): (&str, &str), top: &str) -> String {
        let quoted = |name: &String| quote_ident(SqlEngine::Mssql, name);
        let columns: Vec<String> = self.columns.iter().map(quoted).collect();
        let holds: Vec<String> = self
            .added
            .iter()
            .map(|name| format!("{} IS NOT NULL", quoted(name)))
            .collect();
        let rows = if self.every {
            String::new()
        } else {
            format!(" WHERE {}", holds.join(" OR "))
        };
        format!(
            "SELECT {top} CAST(0x{} AS binary(10)) AS [__$start_lsn], CAST(4 AS int) AS [__$operation], {} \
               FROM {}.{}{rows}",
            self.at,
            columns.join(", "),
            quote_ident(SqlEngine::Mssql, schema),
            quote_ident(SqlEngine::Mssql, table),
        )
    }
}
