//! A cell written before its column's type was altered, cast by the server to the type the column has now.

use crate::config::dial::postgres::Pg as _;
use std::collections::{HashMap, HashSet};

use postgres::Client;
use postgres::types::{FromSql, ToSql, Type};

use crate::connect::postgres::read_pinned_text;
use crate::error::Result;
use crate::source::postgres::pgoutput::{Cell, Column, Message};
use crate::source::postgres::wire_types::{RawCell, bound_type};

/// The type a column has in the catalog now.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct TypeNow {
    pub(crate) oid: u32,
    pub(crate) modifier: i32,
    /// The type as SQL names it on the session's path, its modifier included.
    pub(crate) name: String,
}

/// The columns of `$1`, the relations of a batch, as the catalog holds them.
const COLUMNS_NOW_SQL: &str = "\
    SELECT a.attrelid, a.attname::pg_catalog.text, a.atttypid, a.atttypmod, \
           pg_catalog.format_type(a.atttypid, a.atttypmod) \
      FROM pg_catalog.pg_attribute a \
     WHERE a.attrelid = ANY($1::pg_catalog.oid[]) AND a.attnum > 0 AND NOT a.attisdropped";

/// The SQL names of the types of `$1` that still exist.
const TYPE_NAMES_SQL: &str = "\
    SELECT t.oid, pg_catalog.format_type(t.oid, -1) FROM pg_catalog.pg_type t \
     WHERE t.oid = ANY($1::pg_catalog.oid[])";

/// The most cells one casting statement carries.
const CAST_CHUNK: usize = 1_000;

/// The most bytes one casting statement carries, a single larger cell aside.
const CAST_BYTES: usize = 16 << 20;

/// What the stream knows of the columns' types now.
#[derive(Debug, Default)]
pub(crate) struct Retyped {
    now: HashMap<u32, HashMap<String, TypeNow>>,
}

/// The type a cell was written as and the one its column has now.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct Cast {
    pub(crate) from: u32,
    pub(crate) from_name: String,
    pub(crate) to: TypeNow,
}

/// The form a cast value is wanted in.
#[derive(Debug, Clone, Copy)]
enum Form {
    Binary,
    Printed,
}

/// One cell to cast: the cast's place in the batch's list, whether it was sent as text, its bytes.
pub(crate) type Asked = (usize, bool, Vec<u8>);

/// The column's own bytes of any type.
struct AnyBytes(Vec<u8>);

impl<'a> FromSql<'a> for AnyBytes {
    fn from_sql(
        _: &Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(raw.to_vec()))
    }
    fn accepts(_: &Type) -> bool {
        true
    }
}

/// The function that gives a value of `oid` its length as an ALTER does: one too long is refused, not cut.
fn length_function(oid: u32) -> Option<&'static str> {
    [
        (Type::VARCHAR, "\"varchar\""),
        (Type::BPCHAR, "bpchar"),
        (Type::VARBIT, "varbit"),
        (Type::BIT, "\"bit\""),
    ]
    .iter()
    .find_map(|(t, f)| (t.oid() == oid).then_some(*f))
}

/// The element type of an array whose elements a cast cuts to their length.
fn cut_elements(oid: u32) -> Option<&'static str> {
    [
        (Type::VARCHAR_ARRAY, "varchar"),
        (Type::BPCHAR_ARRAY, "bpchar"),
        (Type::VARBIT_ARRAY, "varbit"),
    ]
    .iter()
    .find_map(|(t, elem)| (t.oid() == oid).then_some(*elem))
}

/// Whether a cell of `from` has the same bytes under `to`.
fn same_bytes(from: &Column, to: &TypeNow) -> bool {
    let plain_text = |oid: u32| oid == Type::TEXT.oid() || oid == Type::VARCHAR.oid();
    let grows = |oid: u32| oid == Type::VARCHAR.oid() || oid == Type::VARBIT.oid();
    if from.type_oid != to.oid {
        return to.modifier == -1 && plain_text(from.type_oid) && plain_text(to.oid);
    }
    to.modifier == -1
        || (grows(to.oid) && from.type_modifier != -1 && from.type_modifier <= to.modifier)
}

/// The SQL that casts `value` as an ALTER does; NULL for an array with an element too long.
fn cast_sql(value: &str, cast: &Cast) -> String {
    let to = &cast.to;
    let number_to_bits =
        to.oid == Type::BIT.oid() && ![Type::BIT.oid(), Type::VARBIT.oid()].contains(&cast.from);
    if to.modifier >= 0 && !number_to_bits {
        if let Some(f) = length_function(to.oid) {
            let bare = if to.oid == Type::BIT.oid() {
                "varbit"
            } else {
                f
            };
            return format!(
                "pg_catalog.{f}({value}::pg_catalog.{bare}, {}, false)",
                to.modifier
            );
        }
        if let Some(elem) = cut_elements(to.oid) {
            return format!(
                "CASE WHEN {value}::{0} = {value}::pg_catalog.{elem}[] THEN {value}::{0} END",
                to.name
            );
        }
    }
    format!("{value}::{}", to.name)
}

/// The statement that casts `chunk`, one column per cell.
fn cast_statement(casts: &[Cast], chunk: &[Asked], form: Form) -> String {
    let cells: Vec<String> = chunk
        .iter()
        .enumerate()
        .filter_map(|(i, (cast, as_text, _))| {
            let cast = casts.get(*cast)?;
            let value = if *as_text {
                format!("${}::pg_catalog.text::{}", i + 1, cast.from_name)
            } else {
                format!("${}", i + 1)
            };
            let now = cast_sql(&value, cast);
            Some(match form {
                Form::Binary => now,
                Form::Printed if cut_elements(cast.to.oid).is_some() => {
                    format!("CASE WHEN {now} IS NOT NULL THEN pg_catalog.format('%s', {now}) END")
                }
                Form::Printed => format!("pg_catalog.format('%s', {now})"),
            })
        })
        .collect();
    format!("SELECT {}", cells.join(", "))
}

/// Whether the server refused the value itself, by its SQLSTATE class, and not the statement or the session.
fn is_value_refusal(e: &postgres::Error) -> bool {
    e.code().is_some_and(|c| {
        ["0A", "22", "23", "42", "P0"]
            .iter()
            .any(|class| c.code().starts_with(class))
    })
}

/// Why a cell cannot be had under the column's type now.
fn no_cast(from: &str, to: &str, e: &postgres::Error) -> String {
    let state = e.code().map_or("", postgres::error::SqlState::code);
    format!("written as {from}, now {to}, SQLSTATE {state}")
}

/// Cast one statement's worth of cells; a NULL result is no value of the cell's. The statement is described before it runs: the driver asks the server about a type it has not met, which a refused cast would leave unanswered.
fn cast_chunk(
    client: &mut Client,
    casts: &[Cast],
    chunk: &[Asked],
    form: Form,
) -> std::result::Result<Vec<Cell>, postgres::Error> {
    let raw: Vec<(RawCell<'_>, Type)> = chunk
        .iter()
        .filter_map(|(cast, as_text, raw)| {
            let from = casts.get(*cast)?.from;
            let ty = if *as_text {
                Type::TEXT
            } else {
                bound_type(from)
            };
            Some((RawCell(raw), ty))
        })
        .collect();
    let types: Vec<Type> = raw.iter().map(|(_, ty)| ty.clone()).collect();
    let cells: Vec<&(dyn ToSql + Sync)> = raw
        .iter()
        .map(|(cell, _)| -> &(dyn ToSql + Sync) { cell })
        .collect();
    let sql = cast_statement(casts, chunk, form);
    let row = read_pinned_text(client, |c| {
        let described = c.prepare_typed(&sql, &types)?;
        c.query_one(&described, &cells)
    })?;
    (0..row.len())
        .map(|i| {
            row.try_get::<_, Option<AnyBytes>>(i)
                .map(|v| match (v, form) {
                    (None, _) => Cell::Refused("too long for the column's type now".to_string()),
                    (Some(b), Form::Binary) => Cell::Binary(b.0),
                    (Some(b), Form::Printed) => Cell::Text(b.0),
                })
        })
        .collect()
}

/// Cast `chunk` into `done`, halving it to the cells the server refuses.
fn cast_or_refuse(
    client: &mut Client,
    casts: &[Cast],
    chunk: &[Asked],
    form: Form,
    done: &mut HashMap<Asked, Cell>,
) -> Result<()> {
    match cast_chunk(client, casts, chunk, form) {
        Ok(cells) => {
            done.extend(chunk.iter().cloned().zip(cells));
            Ok(())
        }
        Err(e) if !is_value_refusal(&e) => Err(e).pg(),
        Err(e) => {
            if let [one] = chunk {
                let why = casts
                    .get(one.0)
                    .map(|c| no_cast(&c.from_name, &c.to.name, &e))
                    .unwrap_or_default();
                done.insert(one.clone(), Cell::Refused(why));
                return Ok(());
            }
            let (left, right) = chunk.split_at(chunk.len() / 2);
            cast_or_refuse(client, casts, left, form, done)?;
            cast_or_refuse(client, casts, right, form, done)
        }
    }
}

/// `cells` in runs of at most [`CAST_CHUNK`] cells and [`CAST_BYTES`] bytes.
fn chunks(cells: Vec<Asked>) -> Vec<Vec<Asked>> {
    let mut out: Vec<Vec<Asked>> = Vec::new();
    let mut bytes = 0usize;
    for cell in cells {
        let size = cell.2.len();
        match out.last_mut() {
            Some(run) if run.len() < CAST_CHUNK && bytes + size <= CAST_BYTES => {
                bytes += size;
                run.push(cell);
            }
            _ => {
                bytes = size;
                out.push(vec![cell]);
            }
        }
    }
    out
}

/// The relation a row message names and its images.
fn images(msg: &mut Message) -> Option<(u32, [Option<&mut Vec<Cell>>; 2])> {
    match msg {
        Message::Insert { relation_id, after } => Some((*relation_id, [Some(after), None])),
        Message::Update {
            relation_id,
            before,
            after,
        } => Some((*relation_id, [Some(after), before.as_mut()])),
        Message::Delete {
            relation_id,
            before,
        } => Some((*relation_id, [Some(before), None])),
        Message::Begin { .. }
        | Message::Commit { .. }
        | Message::Relation { .. }
        | Message::Truncate { .. }
        | Message::Logical { .. }
        | Message::Other(_) => None,
    }
}

/// Run `visit` on every cell of `batch` whose column is cast, with the cast's place in the list.
fn each_cast_cell(
    batch: &mut [(String, Message)],
    plans: &[Option<Vec<Option<usize>>>],
    mut visit: impl FnMut(usize, &mut Cell),
) {
    let mut in_force: HashMap<u32, &[Option<usize>]> = HashMap::new();
    for ((_, msg), plan) in batch.iter_mut().zip(plans) {
        if let Message::Relation { relation_id, .. } = msg {
            in_force.insert(*relation_id, plan.as_deref().unwrap_or(&[]));
            continue;
        }
        let Some((relation, images)) = images(msg) else {
            continue;
        };
        let Some(plan) = in_force.get(&relation) else {
            continue;
        };
        for (cell, cast) in images
            .into_iter()
            .flatten()
            .flat_map(|i| i.iter_mut().zip(*plan))
        {
            if let Some(cast) = cast {
                visit(*cast, cell);
            }
        }
    }
}

impl Retyped {
    /// Whether `columns` of a relation were written under other types than the ones known now.
    fn is_stale(&self, relation: u32, columns: &[Column]) -> bool {
        self.now.get(&relation).is_some_and(|now| {
            columns.iter().any(|c| {
                now.get(&c.name)
                    .is_some_and(|n| (n.oid, n.modifier) != (c.type_oid, c.type_modifier))
            })
        })
    }

    /// Read the types now of the relations of `batch` that `captured` keeps: once each, or, when `follow`, again for one written under other types.
    fn learn(
        &mut self,
        client: &mut Client,
        batch: &[(String, Message)],
        captured: &dyn Fn(&str, &str) -> bool,
        follow: bool,
    ) -> Result<()> {
        let unread: HashSet<u32> = batch
            .iter()
            .filter_map(|(_, m)| {
                if let Message::Relation {
                    relation_id,
                    namespace,
                    name,
                    columns,
                } = m
                    && captured(namespace, name)
                    && (!self.now.contains_key(relation_id)
                        || (follow && self.is_stale(*relation_id, columns)))
                {
                    Some(*relation_id)
                } else {
                    None
                }
            })
            .collect();
        if unread.is_empty() {
            return Ok(());
        }
        let unread: Vec<u32> = unread.into_iter().collect();
        let rows = read_pinned_text(client, |c| {
            c.query_typed(COLUMNS_NOW_SQL, &[(&unread, Type::OID_ARRAY)])
        })
        .pg()?;
        for relation in unread {
            self.now.insert(relation, HashMap::new());
        }
        for r in rows {
            let now = TypeNow {
                oid: r.get(2),
                modifier: r.get(3),
                name: r.get(4),
            };
            self.now.entry(r.get(0)).or_default().insert(r.get(1), now);
        }
        Ok(())
    }

    /// Bring `batch` under the types its columns have now: the relations are renamed and their cells cast by the server, a cell it refuses marked so.
    pub(crate) fn bring_up(
        &mut self,
        client: &mut Client,
        batch: &mut [(String, Message)],
        captured: &dyn Fn(&str, &str) -> bool,
        hidden: &dyn Fn(&str, &str, &str) -> bool,
        follow: bool,
    ) -> Result<()> {
        self.learn(client, batch, captured, follow)?;
        let mut from: Vec<u32> = Vec::new();
        for (_, m) in batch.iter() {
            if let Message::Relation {
                relation_id,
                columns,
                ..
            } = m
                && self.is_stale(*relation_id, columns)
            {
                from.extend(columns.iter().map(|c| c.type_oid));
            }
        }
        if from.is_empty() || seeded!("cdc-retyped-cell-lands-as-written", true, false) {
            return Ok(());
        }
        let names: HashMap<u32, String> =
            read_pinned_text(client, |c| c.query(TYPE_NAMES_SQL, &[&from]))
                .pg()?
                .iter()
                .map(|r| (r.get(0), r.get(1)))
                .collect();
        let mut casts: Vec<Cast> = Vec::new();
        let plans: Vec<Option<Vec<Option<usize>>>> = batch
            .iter_mut()
            .map(|(_, m)| {
                let Message::Relation {
                    relation_id,
                    namespace,
                    name,
                    columns,
                } = m
                else {
                    return None;
                };
                let now = self.now.get(relation_id)?;
                let hidden = |c: &Column| hidden(namespace, name, &c.name);
                let plan = columns
                    .iter_mut()
                    .map(|c| {
                        let to = now.get(&c.name).filter(|_| !hidden(c))?;
                        let cast = cast_of(c, to, &names)?;
                        (c.type_oid, c.type_modifier) = (to.oid, to.modifier);
                        cast.map(|cast| place(&mut casts, cast))
                    })
                    .collect();
                Some(plan)
            })
            .collect();
        let mut asked: HashSet<Asked> = HashSet::new();
        each_cast_cell(batch, &plans, |cast, cell| {
            asked.extend(ask(cast, cell));
        });
        let mut done: HashMap<Asked, Cell> = HashMap::new();
        for chunk in chunks(asked.into_iter().collect()) {
            cast_or_refuse(client, &casts, &chunk, Form::Binary, &mut done)?;
        }
        each_cast_cell(batch, &plans, |cast, cell| {
            if let Some(now) = ask(cast, cell).and_then(|a| done.get(&a)) {
                *cell = now.clone();
            }
        });
        Ok(())
    }
}

/// The question `cell` puts to the server under `cast`; `None` for a cell with no value.
fn ask(cast: usize, cell: &Cell) -> Option<Asked> {
    match cell {
        Cell::Binary(raw) => Some((cast, false, raw.clone())),
        Cell::Text(raw) => Some((cast, true, raw.clone())),
        Cell::Null | Cell::ToastUnchanged | Cell::Refused(_) => None,
    }
}

/// The place of `cast` in `casts`, added when new.
pub(crate) fn place(casts: &mut Vec<Cast>, cast: Cast) -> usize {
    casts.iter().position(|c| *c == cast).unwrap_or_else(|| {
        casts.push(cast);
        casts.len() - 1
    })
}

/// The cast a column needs: `None` when it stays as written, `Some(None)` when only its type is renamed.
fn cast_of(c: &Column, to: &TypeNow, names: &HashMap<u32, String>) -> Option<Option<Cast>> {
    if (c.type_oid, c.type_modifier) == (to.oid, to.modifier) {
        return None;
    }
    let from_name = names.get(&c.type_oid)?.clone();
    Some((!same_bytes(c, to)).then(|| Cast {
        from: c.type_oid,
        from_name,
        to: to.clone(),
    }))
}

/// The server's text of `cells` under `casts`, each printed cell under the type its column has now.
pub(crate) fn print_casts(
    client: &mut Client,
    casts: &[Cast],
    cells: Vec<Asked>,
) -> Result<HashMap<Asked, Cell>> {
    let mut done = HashMap::new();
    for chunk in chunks(cells) {
        cast_or_refuse(client, casts, &chunk, Form::Printed, &mut done)?;
    }
    Ok(done)
}

#[cfg(test)]
mod tests {
    use crate::source::postgres::retyped::{CAST_BYTES, CAST_CHUNK, chunks};

    /// A run is full at its cell count or at its bytes, whichever comes first, and no cell is lost.
    #[test]
    fn a_run_of_casts_is_cut_at_its_cells_and_at_its_bytes() {
        let runs = |sizes: Vec<usize>| -> Vec<usize> {
            let cells = sizes.into_iter().map(|n| (0, false, vec![b'1'; n]));
            chunks(cells.collect()).iter().map(Vec::len).collect()
        };
        assert_eq!(runs(vec![1; CAST_CHUNK + 1]), [CAST_CHUNK, 1]);
        let half = CAST_BYTES / 2;
        assert_eq!(runs(vec![half, half, 1]), [2, 1]);
        assert_eq!(runs(vec![1, 1, CAST_BYTES - 1]), [2, 1]);
        assert_eq!(runs(vec![CAST_BYTES + 1, 1]), [1, 1]);
        assert!(runs(Vec::new()).is_empty());
    }
}
