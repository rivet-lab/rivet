//! The `pgoutput` logical-decoding message format — PURE bytes-in, message-out.

use crate::error::Result;
use crate::scalar::to_usize;
use crate::source::cdc::tx_buffer::{SpooledTail, TxBuffer};
use crate::source::postgres::arrow_convert;
use crate::source::postgres::cdc::TX_TERMS;
use crate::source::postgres::cdc::decode::lost_value_steps;
use crate::source::postgres::column_grants;
use crate::source::postgres::wire_types;

/// An LSN as PostgreSQL prints it (`X/X`, hex halves).
fn lsn_text(lsn: u64) -> String {
    format!("{:X}/{:X}", lsn >> 32, lsn & 0xFFFF_FFFF)
}

/// One cell of a row image.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Cell {
    Null,
    /// The column was not transmitted because its TOASTed value did not change.
    ToastUnchanged,
    /// `t` — the type's TEXT output.
    Text(Vec<u8>),
    /// `b` — the type's BINARY output, decodable with `postgres_types::FromSql` against the OID `Relation` gave for this column.
    Binary(Vec<u8>),
    /// The server has no value for the cell under the type the column has now, and why.
    Refused(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Column {
    pub name: String,
    pub(crate) type_oid: u32,
    pub(crate) type_modifier: i32,
    /// Part of the replica identity — the wire says so, so rivet never has to ask the catalog which columns identify a row.
    pub(crate) is_key: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Message {
    Begin {
        final_lsn: u64,
        xid: u32,
    },
    Commit {
        commit_lsn: u64,
        end_lsn: u64,
    },
    Relation {
        relation_id: u32,
        namespace: String,
        name: String,
        columns: Vec<Column>,
    },
    Insert {
        relation_id: u32,
        after: Vec<Cell>,
    },
    Update {
        relation_id: u32,
        /// Present only when the table's replica identity supplies one (`FULL`, or `DEFAULT` when a key column changed).
        before: Option<Vec<Cell>>,
        after: Vec<Cell>,
    },
    Delete {
        relation_id: u32,
        /// The key under `DEFAULT`, the whole row under `FULL`.
        before: Vec<Cell>,
    },
    Truncate {
        relation_ids: Vec<u32>,
    },
    /// A logical message — `pg_logical_emit_message()`; read with `messages=true`, a non-transactional one only once flushed.
    Logical {
        transactional: bool,
        prefix: String,
        content: Vec<u8>,
    },
    /// `O`rigin, `Y` type, and the streaming variants.
    Other(char),
}

struct Reader<'a> {
    b: &'a [u8],
    i: usize,
}

impl<'a> Reader<'a> {
    fn new(b: &'a [u8]) -> Self {
        Self { b, i: 0 }
    }
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self.i + n;
        let Some(s) = self.b.get(self.i..end) else {
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                "pgoutput: message truncated — wanted {n} byte(s) at offset {}, have {}",
                self.i,
                self.b.len()
            );
        };
        self.i = end;
        Ok(s)
    }
    /// The next `N` bytes.
    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        self.take(N)?.try_into().map_err(|_other_length| {
            crate::error::coded(
                crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                format!("pgoutput: a read of {N} bytes returned another length"),
            )
        })
    }
    fn u8(&mut self) -> Result<u8> {
        let [byte] = self.array()?;
        Ok(byte)
    }
    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_be_bytes(self.array()?))
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.array()?))
    }
    fn i32(&mut self) -> Result<i32> {
        Ok(i32::from_be_bytes(self.array()?))
    }
    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(self.array()?))
    }
    /// A NUL-terminated string.
    fn cstr(&mut self) -> Result<String> {
        let start = self.i;
        let tail = self.b.get(start..).unwrap_or_default();
        let mut ends = tail.splitn(2, |b| *b == 0);
        let (Some(text), Some(_)) = (ends.next(), ends.next()) else {
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                "pgoutput: unterminated string at offset {start}"
            );
        };
        self.i += text.len() + 1;
        Ok(String::from_utf8_lossy(text).into_owned())
    }
    /// `n` when that many items of at least `each` bytes can still follow, so a claimed count reserves no more than the message holds.
    fn claimed(&self, n: u32, each: usize, what: &str) -> Result<usize> {
        let left = self.b.len() - self.i;
        match usize::try_from(n) {
            Ok(n) if n <= left / each => Ok(n),
            _ => crate::rivet_bail!(
                crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                "pgoutput: message truncated — it claims {n} {what} and {left} byte(s) follow"
            ),
        }
    }
    fn tuple(&mut self) -> Result<Vec<Cell>> {
        let n = self.u16()?;
        let n = self.claimed(n.into(), 1, "cell(s)")?;
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            out.push(match self.u8()? {
                b'n' => Cell::Null,
                b'u' => Cell::ToastUnchanged,
                tag @ (b't' | b'b') => {
                    let len = self.i32()?;
                    if len < 0 {
                        crate::rivet_bail!(
                            crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                            "pgoutput: negative value length {len}"
                        );
                    }
                    let raw = self.take(to_usize(len))?.to_vec();
                    if tag == b'b' {
                        Cell::Binary(raw)
                    } else {
                        Cell::Text(raw)
                    }
                }
                other => crate::rivet_bail!(
                    crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                    "pgoutput: unknown tuple cell tag {:?} — the protocol version \
                     may be newer than this decoder",
                    char::from(other)
                ),
            });
        }
        Ok(out)
    }
}

/// The columns a relation message declares for the rows that follow it.
fn decode_relation(r: &mut Reader<'_>) -> Result<Message> {
    let relation_id = r.u32()?;
    let namespace = r.cstr()?;
    let name = r.cstr()?;
    let _replica_identity = r.u8()?;
    let n = r.u16()?;
    let n = r.claimed(n.into(), 10, "column(s)")?;
    let mut columns = Vec::with_capacity(n);
    for _ in 0..n {
        let flags = r.u8()?;
        columns.push(Column {
            name: r.cstr()?,
            type_oid: r.u32()?,
            type_modifier: r.i32()?,
            is_key: flags & 1 == 1,
        });
    }
    Ok(Message::Relation {
        relation_id,
        namespace,
        name,
        columns,
    })
}

/// Decode ONE `pgoutput` message.
pub(crate) fn decode(bytes: &[u8]) -> Result<Message> {
    let mut r = Reader::new(bytes);
    Ok(match r.u8()? {
        b'B' => {
            let final_lsn = r.u64()?;
            let _commit_time = r.u64()?;
            Message::Begin {
                final_lsn,
                xid: r.u32()?,
            }
        }
        b'C' => {
            let _flags = r.u8()?;
            let commit_lsn = r.u64()?;
            let end_lsn = r.u64()?;
            Message::Commit {
                commit_lsn,
                end_lsn,
            }
        }
        b'R' => decode_relation(&mut r)?,
        b'I' => {
            let relation_id = r.u32()?;
            expect_tag(&mut r, b'N')?;
            Message::Insert {
                relation_id,
                after: r.tuple()?,
            }
        }
        b'U' => {
            let relation_id = r.u32()?;
            let mut before = None;
            let mut tag = r.u8()?;
            if tag == b'K' || tag == b'O' {
                before = Some(r.tuple()?);
                tag = r.u8()?;
            }
            if tag != b'N' {
                crate::rivet_bail!(
                    crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                    "pgoutput: UPDATE without a new tuple (tag {:?})",
                    char::from(tag)
                );
            }
            Message::Update {
                relation_id,
                before,
                after: r.tuple()?,
            }
        }
        b'D' => {
            let relation_id = r.u32()?;
            let tag = r.u8()?;
            if tag != b'K' && tag != b'O' {
                crate::rivet_bail!(
                    crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                    "pgoutput: DELETE without an old tuple (tag {:?})",
                    char::from(tag)
                );
            }
            Message::Delete {
                relation_id,
                before: r.tuple()?,
            }
        }
        b'T' => {
            let n = r.u32()?;
            let _flags = r.u8()?;
            let n = r.claimed(n, 4, "relation(s)")?;
            let mut relation_ids = Vec::with_capacity(n);
            for _ in 0..n {
                relation_ids.push(r.u32()?);
            }
            Message::Truncate { relation_ids }
        }
        b'M' => {
            let transactional = r.u8()? != 0;
            let _lsn = r.u64()?;
            let prefix = r.cstr()?;
            let len = to_usize(r.u32()?);
            Message::Logical {
                transactional,
                prefix,
                content: r.take(len)?.to_vec(),
            }
        }
        other => Message::Other(char::from(other)),
    })
}

fn expect_tag(r: &mut Reader<'_>, want: u8) -> Result<()> {
    let got = r.u8()?;
    if got != want {
        crate::rivet_bail!(
            crate::error::codes::INTERNAL_SOURCE_INVARIANT,
            "pgoutput: expected tuple tag {:?}, got {:?}",
            char::from(want),
            char::from(got)
        );
    }
    Ok(())
}

/// Turn one BINARY `pgoutput` cell into a [`RivetValue`], dispatching on the type OID the `Relation` message carried.
pub(crate) fn value_from_binary(
    oid: u32,
    raw: &[u8],
) -> Result<crate::source::cdc::value::RivetValue> {
    use crate::source::cdc::value::RivetValue as V;
    use postgres_types::{FromSql, Type};

    let Some(ty) = Type::from_oid(oid) else {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_CELL_UNSUPPORTED,
            "pgoutput: no PostgreSQL type for OID {oid}"
        );
    };
    fn de<'a, T: FromSql<'a>>(ty: &Type, raw: &'a [u8], what: &str) -> Result<T> {
        T::from_sql(ty, raw).map_err(|e| {
            crate::error::coded(
                crate::error::codes::SOURCE_CDC_CELL_UNSUPPORTED,
                format!("pgoutput: decoding {what} (oid {}): {e}", ty.oid()),
            )
        })
    }
    fn array_of<'a, T: FromSql<'a>>(
        ty: &Type,
        raw: &'a [u8],
        what: &str,
        item: impl Fn(T) -> V,
    ) -> Result<V> {
        if !holds_its_elements(raw) {
            crate::rivet_bail!(
                crate::error::codes::SOURCE_CDC_CELL_UNSUPPORTED,
                "pgoutput: decoding {what} (oid {}): the array claims more elements than its {} byte(s) hold",
                ty.oid(),
                raw.len()
            );
        }
        let items = de::<Vec<Option<T>>>(ty, raw, what)?;
        Ok(V::Array(
            items
                .into_iter()
                .map(|o| o.map_or(V::Null, &item))
                .collect(),
        ))
    }
    Ok(match oid {
        16 => V::Bool(de::<bool>(&ty, raw, "bool")?),
        20 => V::Int(de::<i64>(&ty, raw, "int8")?),
        21 => V::Int(i64::from(de::<i16>(&ty, raw, "int2")?)),
        23 => V::Int(i64::from(de::<i32>(&ty, raw, "int4")?)),
        700 => V::Float(float4_shortest(de::<f32>(&ty, raw, "float4")?)),
        701 => V::Float(de::<f64>(&ty, raw, "float8")?),
        1184 => {
            V::DateTime(de::<chrono::DateTime<chrono::Utc>>(&ty, raw, "timestamptz")?.naive_utc())
        }
        1114 => V::DateTime(de::<chrono::NaiveDateTime>(&ty, raw, "timestamp")?),
        1082 => {
            V::DateTime(de::<chrono::NaiveDate>(&ty, raw, "date")?.and_time(chrono::NaiveTime::MIN))
        }
        2950 => V::Bytes(de::<uuid::Uuid>(&ty, raw, "uuid")?.as_bytes().to_vec()),
        17 => V::Bytes(de::<Vec<u8>>(&ty, raw, "bytea")?),
        114 | 3802 => V::Bytes(
            de::<arrow_convert::PgJsonRawText<'_>>(&ty, raw, "json")?
                .0
                .as_bytes()
                .to_vec(),
        ),
        19 | 25 | 1042 | 1043 => V::Bytes(de::<String>(&ty, raw, "text")?.into_bytes()),
        26 => V::Int(i64::from(de::<u32>(&ty, raw, "oid")?)),
        1700 => V::Bytes(numeric_text(raw)?.into_bytes()),
        1083 => V::TimeMicros(time_micros(de::<i64>(&Type::INT8, raw, "time")?)?),
        1186 => {
            let iv = de::<arrow_convert::PgInterval>(&ty, raw, "interval")?;
            V::Bytes(
                crate::source::interval_iso::pg_interval_to_iso8601(
                    iv.months,
                    iv.days,
                    iv.microseconds,
                )
                .into_bytes(),
            )
        }
        1005 => array_of(&ty, raw, "int2[]", |v: i16| V::Int(v.into()))?,
        1007 => array_of(&ty, raw, "int4[]", |v: i32| V::Int(v.into()))?,
        1016 => array_of(&ty, raw, "int8[]", V::Int)?,
        1000 => array_of(&ty, raw, "bool[]", V::Bool)?,
        1021 => array_of(&ty, raw, "float4[]", |v| V::Float(float4_shortest(v)))?,
        1022 => array_of(&ty, raw, "float8[]", V::Float)?,
        1009 | 1014 | 1015 => array_of(&ty, raw, "text[]", |v: String| V::Bytes(v.into_bytes()))?,
        _ => crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_CELL_UNSUPPORTED,
            "pgoutput: column type `{}` (oid {oid}) has no binary decoder. Refusing \
             rather than passing the raw bytes through as text — an unmapped type \
             that ships as hex is a column every count and sum agrees with and no \
             consumer can read. Enums and domains have no fixed OID and are not \
             decoded here yet.",
            ty.name()
        ),
    })
}

/// A `float4` as the double its shortest decimal text names: 1.1, not 1.100000023841858.
fn float4_shortest(v: f32) -> f64 {
    v.to_string().parse().unwrap_or_else(|_| f64::from(v))
}

/// Raw `time` microseconds, refusing 24:00:00 (a day-length value no time-of-day can hold).
fn time_micros(us: i64) -> Result<i64> {
    if !crate::types::is_time_of_day(us) {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_CELL_UNSUPPORTED,
            "pgoutput: a `time` of {us} microseconds is outside 00:00:00..24:00:00 \
             (24:00:00 has no time-of-day reading); map it to a representable value \
             in the source"
        );
    }
    Ok(us)
}

/// Whether a binary array is long enough for the elements its dimensions claim, each at least a 4-byte length; the driver reserves room for the claim.
fn holds_its_elements(raw: &[u8]) -> bool {
    let word = |at: usize| -> Option<usize> {
        let b = raw.get(at..at.checked_add(4)?)?;
        usize::try_from(i32::from_be_bytes(b.try_into().ok()?)).ok()
    };
    let claimed = || -> Option<bool> {
        let dimensions = word(0)?;
        let mut elements = usize::from(dimensions > 0);
        for d in 0..dimensions {
            elements = elements.checked_mul(word(d.checked_mul(8)?.checked_add(12)?)?)?;
        }
        let header = dimensions.checked_mul(8)?.checked_add(12)?;
        Some(elements <= raw.len().checked_sub(header)? / 4)
    };
    claimed().unwrap_or(false)
}

/// PostgreSQL binary `numeric` -> the batch reader's decimal text (NaN/±Infinity by name).
fn numeric_text(raw: &[u8]) -> Result<String> {
    use crate::source::pg_numeric_wire::{
        numeric_wire_plain_at_display_scale, numeric_wire_special_text,
    };
    numeric_wire_special_text(raw)
        .map(str::to_string)
        .or_else(|| numeric_wire_plain_at_display_scale(raw))
        .ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                format!("pgoutput: malformed numeric payload ({} bytes)", raw.len()),
            )
        })
}

/// The prefix rivet stamps on its own logical messages, so a barrier emitted by something else on the same database is never mistaken for ours.
pub(crate) const BARRIER_PREFIX: &str = "rivet";

/// Is this message OUR barrier, carrying `nonce`?
pub(crate) fn is_our_barrier(msg: &Message, nonce: &str) -> bool {
    matches!(
        msg,
        Message::Logical { prefix, content, .. }
            if prefix == BARRIER_PREFIX && content == nonce.as_bytes()
    )
}

/// Fill an UPDATE's unchanged-TOAST cells from the pre-image, where it has them: a large value is never NULL, so a NULL there is a column the pre-image does not carry.
fn merge_unchanged_toast(after: &[Cell], before: Option<&[Cell]>) -> Vec<Cell> {
    let Some(before) = before else {
        return after.to_vec();
    };
    after
        .iter()
        .enumerate()
        .map(|(i, cell)| match (cell, before.get(i)) {
            (Cell::ToastUnchanged, Some(pre))
                if *pre != Cell::Null
                    || seeded!("pg-unsent-old-value-read-as-null", true, false) =>
            {
                pre.clone()
            }
            _ => cell.clone(),
        })
        .collect()
}

/// Assembles [`Message`]s into [`ChangeEvent`]s, holding the relation cache the protocol requires.
pub(crate) struct Assembler {
    relations: std::collections::HashMap<u32, RelationInfo>,
    /// The open transaction's events: in memory to the cap, then on disk, until its `Commit`.
    tx: TxBuffer,
    /// How a cell of each type met on the stream is read.
    pub(crate) types: wire_types::WireTypes,
    /// The columns a captured table may deliver; `None` delivers all of them.
    keep: Option<KeepColumns>,
    /// Whether `(schema, table)` is a relation the run does not mean.
    foreign: Option<ForeignTwin>,
    /// Whether a change says the type each cell was written under: only a run whose columns can change under it needs it.
    says_types: bool,
    /// A refusal inside the CURRENT transaction poisons the rest of it.
    poisoned: Option<(crate::error::Code, String)>,
    /// The open transaction's commit LSN as text, for the spill log lines.
    at: String,
    /// The slot the messages come from, named in a refusal.
    slot: String,
}

/// Whether a `schema`, `table` is a relation no capture names but shares a name with one.
pub(crate) type ForeignTwin = Box<dyn Fn(&str, &str) -> bool>;

/// The columns `(schema, table)` may deliver, or `None` for all of them.
pub(crate) type KeepColumns = Box<dyn Fn(&str, &str) -> Option<Vec<String>>>;

/// One decoded row image: the delivered columns, and why the change may not be written.
#[derive(Default)]
struct Image {
    names: Vec<String>,
    values: Vec<crate::source::cdc::value::RivetValue>,
    unrecovered: Vec<String>,
    unrepresentable: Vec<String>,
    broken_text: Vec<String>,
    gone: Vec<String>,
    retyped: Vec<String>,
}

struct RelationInfo {
    schema: String,
    table: String,
    columns: Vec<Column>,
    /// Built once per relation, shared by every event that references it.
    names: std::sync::Arc<[String]>,
    /// The type each of `names` is written under, when the run says it.
    types: Option<std::sync::Arc<[String]>>,
    /// The columns the run may not deliver, by position.
    hidden: Vec<bool>,
    /// The columns declared text, by position.
    as_text: Vec<bool>,
    /// A relation the run does not mean.
    foreign: bool,
}

/// The type a column's cells are written under, its modifier included.
fn written_type(c: &Column) -> String {
    format!("{}:{}", c.type_oid, c.type_modifier)
}

impl RelationInfo {
    /// The types of an old image's columns `names`, when the run says them.
    fn types_under(&self, names: Option<&[String]>) -> Option<std::sync::Arc<[String]>> {
        self.types.as_ref()?;
        names?
            .iter()
            .map(|n| self.columns.iter().find(|c| c.name == *n).map(written_type))
            .collect()
    }
}

/// A committed transaction: its in-memory head, then a tail on disk when it crossed the cap.
pub(crate) struct Closed {
    pub head: Vec<crate::source::cdc::ChangeEvent>,
    pub(crate) tail: Option<SpooledTail>,
}

impl std::fmt::Debug for Closed {
    /// The head's length and whether a spilled tail follows, never the rows.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Closed {{ head: {} event(s), spilled: {} }}",
            self.head.len(),
            self.tail.is_some()
        )
    }
}

impl Default for Assembler {
    /// An assembler with no spill directory: a transaction past the cap is refused.
    fn default() -> Self {
        Self::new(None)
    }
}

impl Assembler {
    /// An assembler whose oversized transactions spill under `spill_dir` (`None` refuses them).
    pub(crate) fn new(spill_dir: Option<std::path::PathBuf>) -> Self {
        Self {
            relations: std::collections::HashMap::new(),
            tx: TxBuffer::new(&TX_TERMS, spill_dir),
            types: wire_types::WireTypes::default(),
            keep: None,
            foreign: None,
            says_types: false,
            poisoned: None,
            at: String::new(),
            slot: String::new(),
        }
    }

    /// The same assembler for the messages of `slot`.
    pub(crate) fn of_slot(mut self, slot: &str) -> Self {
        self.slot = slot.to_string();
        self
    }

    /// The same assembler delivering only the columns `keep` names and no change of a `foreign` relation.
    pub(crate) fn keeping(mut self, keep: Option<KeepColumns>, foreign: ForeignTwin) -> Self {
        self.keep = keep;
        self.foreign = Some(foreign);
        self
    }

    /// The same assembler for a run of `mode`: an unbounded run's changes name their types.
    pub(crate) fn draining(mut self, mode: crate::source::cdc::DrainMode) -> Self {
        self.says_types = !mode.is_bounded();
        self
    }

    /// Whether the run may not deliver `column` of `schema.table`.
    pub(crate) fn hides(&self, schema: &str, table: &str, column: &str) -> bool {
        self.keep
            .as_ref()
            .and_then(|of| of(schema, table))
            .is_some_and(|k| !k.iter().any(|c| c == column))
    }

    /// Drop what a batch left open: the next one is read from the slot again.
    pub(crate) fn reopen(&mut self) {
        self.tx.clear();
        self.poisoned = None;
    }

    /// The `schema.table` of each relation id a TRUNCATE names, as far as the stream has described them.
    pub(crate) fn relation_names(&self, ids: &[u32]) -> Vec<(String, String)> {
        ids.iter()
            .filter_map(|id| self.relations.get(id))
            .map(|r| (r.schema.clone(), r.table.clone()))
            .collect()
    }

    /// Feed one message. Returns the transaction when it COMMITS, and `None` before then.
    pub(crate) fn push(&mut self, msg: Message) -> Result<Option<Closed>> {
        if let Some((code, why)) = self.poisoned.clone()
            && !matches!(msg, Message::Begin { .. })
        {
            if matches!(msg, Message::Commit { .. }) {
                self.tx.clear();
            }
            crate::rivet_bail!(code, "{why}");
        }
        let out = self.push_inner(msg);
        if let Err(e) = &out {
            self.poisoned = Some((
                crate::error::code_of(e).unwrap_or(crate::error::codes::INTERNAL_SOURCE_INVARIANT),
                format!("{e:#}"),
            ));
            self.tx.clear();
        }
        out
    }

    /// Keep what a relation message says of its columns, for the rows that follow it.
    fn learn_relation(
        &mut self,
        relation_id: u32,
        namespace: String,
        name: String,
        columns: Vec<Column>,
    ) {
        let keep = self.keep.as_ref().and_then(|of| of(&namespace, &name));
        let hidden: Vec<bool> = columns
            .iter()
            .map(|c| keep.as_ref().is_some_and(|k| !k.contains(&c.name)))
            .collect();
        let names: std::sync::Arc<[String]> = columns
            .iter()
            .zip(&hidden)
            .filter(|(_, hidden)| !**hidden)
            .map(|(c, _)| c.name.clone())
            .collect();
        let types = self.says_types.then(|| {
            columns
                .iter()
                .zip(&hidden)
                .filter(|(_, hidden)| !**hidden)
                .map(|(c, _)| written_type(c))
                .collect()
        });
        let as_text = self.types.declared_text_of(&name, &columns);
        let foreign = self.foreign.as_ref().is_some_and(|f| f(&namespace, &name));
        self.relations.insert(
            relation_id,
            RelationInfo {
                schema: namespace,
                table: name,
                columns,
                names,
                types,
                hidden,
                as_text,
                foreign,
            },
        );
    }

    fn push_inner(&mut self, msg: Message) -> Result<Option<Closed>> {
        use crate::source::cdc::ChangeOp;
        match msg {
            Message::Begin { final_lsn, .. } => {
                self.poisoned = None;
                let open = self.tx.head().len() + self.tx.spilled_rows().unwrap_or(0);
                if open != 0 {
                    crate::rivet_bail!(
                        crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                        "pgoutput: BEGIN with {open} row(s) still open from an uncommitted \
                         transaction — refusing rather than shipping a partial one"
                    );
                }
                self.at = lsn_text(final_lsn);
                Ok(None)
            }
            Message::Relation {
                relation_id,
                namespace,
                name,
                columns,
            } => {
                self.learn_relation(relation_id, namespace, name, columns);
                Ok(None)
            }
            Message::Insert { relation_id, after } => {
                let after = self.decode_tuple(relation_id, &after, false)?;
                self.buffer(ChangeOp::Insert, relation_id, None, Some(after))
            }
            Message::Update {
                relation_id,
                before,
                after,
            } => {
                let after = merge_unchanged_toast(&after, before.as_deref());
                let before = before
                    .as_deref()
                    .map(|t| self.decode_tuple(relation_id, t, true))
                    .transpose()?;
                let after = self.decode_tuple(relation_id, &after, false)?;
                self.buffer(ChangeOp::Update, relation_id, before, Some(after))
            }
            Message::Delete {
                relation_id,
                before,
            } => {
                let before = self.decode_tuple(relation_id, &before, true)?;
                self.buffer(ChangeOp::Delete, relation_id, Some(before), None)
            }
            Message::Commit { end_lsn, .. } => self.close(end_lsn).map(Some),
            Message::Truncate { relation_ids } => {
                let named: Vec<String> = relation_ids
                    .iter()
                    .map(|id| {
                        self.relations.get(id).map_or_else(
                            || format!("oid {id}"),
                            |r| format!("{}.{}", r.schema, r.table),
                        )
                    })
                    .collect();
                Err(crate::source::cdc::checkpoint_identity::truncated(format!(
                    "pgoutput: TRUNCATE of {} — this reader cannot represent it as a \
                     change. Every row the truncate removed would sit in the \
                     destination with no DELETE to retract it. {}",
                    named.join(", "),
                    crate::source::cdc::checkpoint_identity::RECOVER
                )))
            }
            Message::Logical { .. } | Message::Other(_) => Ok(None),
        }
    }

    /// Decode-time event of the open transaction: the relation in force NOW names it, so a relation re-sent mid-transaction cannot rename a spilled row.
    fn buffer(
        &mut self,
        op: crate::source::cdc::ChangeOp,
        relation_id: u32,
        before: Option<Image>,
        after: Option<Image>,
    ) -> Result<Option<Closed>> {
        use crate::source::cdc::ChangeOp;
        let rel = self.relations.get(&relation_id).ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                format!("pgoutput: relation {relation_id} vanished between decode and buffer"),
            )
        })?;
        if rel.foreign {
            return Ok(None);
        }
        let refusal = |img: &Image| img.refusal(&self.slot, &rel.schema, &rel.table);
        let before_poison = before.as_ref().and_then(refusal);
        let (poison, before_poison) = match op {
            ChangeOp::Delete => (before_poison, None),
            ChangeOp::Insert | ChangeOp::Update => {
                (after.as_ref().and_then(refusal), before_poison)
            }
        };
        let (before, old_names) = before
            .map(|i| (i.values, std::sync::Arc::<[String]>::from(i.names)))
            .unzip();
        let after = after.map(|i| i.values);
        let image_types = match op {
            ChangeOp::Delete => rel.types_under(old_names.as_deref()),
            ChangeOp::Insert | ChangeOp::Update => rel.types.clone(),
        };
        let (image_names, before_names) = match op {
            ChangeOp::Delete => (old_names, None),
            ChangeOp::Insert | ChangeOp::Update => (Some(rel.names.clone()), old_names),
        };
        if self.keep.is_some()
            && op == ChangeOp::Update
            && poison.is_none()
            && before_poison.is_none()
            && let (Some(b), Some(a), Some(bn)) = (&before, &after, &before_names)
            && column_grants::only_unread_columns_changed(&rel.names, a, bn, b)
        {
            return Ok(None);
        }
        let ev = crate::source::cdc::ChangeEvent {
            op,
            schema: rel.schema.clone(),
            table: rel.table.clone(),
            before,
            after,
            position: crate::source::cdc::Position::new(serde_json::Value::Null),
            committed: false,
            image_names,
            seq: 0,
            poison,
            row_id: None,
            before_names,
            before_poison,
            image_labels: None,
            image_types,
        };
        self.tx
            .push(ev, crate::source::cdc::spill::encode_event, &self.at)?;
        Ok(None)
    }

    /// Close the open transaction at `end_lsn`, the position a slot advanced to it does not send again: the position on every row, `committed` on the LAST only (on disk when it spilled).
    fn close(&mut self, end_lsn: u64) -> Result<Closed> {
        let text = lsn_text(end_lsn);
        let position = crate::source::cdc::Position::new(serde_json::json!({ "lsn": text }));
        let (head, tail) = self.tx.close_transaction(&position, &text)?;
        Ok(Closed { head, tail })
    }

    fn decode_tuple(&self, relation_id: u32, cells: &[Cell], old: bool) -> Result<Image> {
        use crate::source::cdc::value::RivetValue as V;
        use crate::source::postgres::wire_types::CellRead;
        let Some(rel) = self.relations.get(&relation_id) else {
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                "pgoutput: a row referenced relation {relation_id} before its \
                 Relation message — the protocol sends one first, so this means a \
                 message was dropped"
            );
        };
        if cells.len() != rel.columns.len() {
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                "pgoutput: {}.{}: a row image carries {} value(s) under {} column(s)",
                rel.schema,
                rel.table,
                cells.len(),
                rel.columns.len()
            );
        }
        let mut img = Image::default();
        let columns = rel.columns.iter().zip(&rel.hidden).zip(&rel.as_text);
        for (cell, ((col, hidden), as_text)) in cells.iter().zip(columns) {
            let sent = !old || (col.is_key && *cell != Cell::ToastUnchanged);
            if *hidden || !sent {
                continue;
            }
            let value = match cell {
                Cell::Null => V::Null,
                Cell::ToastUnchanged => {
                    img.unrecovered.push(col.name.clone());
                    V::Null
                }
                Cell::Refused(why) => {
                    img.retyped.push(format!("{} ({why})", col.name));
                    V::Null
                }
                Cell::Binary(raw) => match self.types.read(col.type_oid, raw, *as_text) {
                    CellRead::Value(v) => v,
                    CellRead::Unrepresentable => {
                        img.unrepresentable.push(col.name.clone());
                        V::Null
                    }
                    CellRead::BrokenText => {
                        img.broken_text.push(col.name.clone());
                        V::Null
                    }
                    CellRead::Gone => {
                        img.gone
                            .push(format!("{} (oid {})", col.name, col.type_oid));
                        V::Null
                    }
                    CellRead::NeedsServer(oid) => crate::rivet_bail!(
                        crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                        "pgoutput: {}.{}: column `{}` (oid {oid}) was not rendered before \
                         its row was assembled",
                        rel.schema,
                        rel.table,
                        col.name
                    ),
                },
                Cell::Text(raw) if self.types.may_arrive_as_text(col.type_oid) => {
                    if std::str::from_utf8(raw).is_err() {
                        img.broken_text.push(col.name.clone());
                    }
                    V::Bytes(raw.clone())
                }
                Cell::Text(_) => crate::rivet_bail!(
                    crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                    "pgoutput: {}.{}: column `{}` arrived in TEXT form. The slot must \
                     be read with `binary=true`; the text rendering is shaped by the \
                     session's datestyle/bytea_output/TimeZone, which is the defect \
                     class this reader exists to remove.",
                    rel.schema,
                    rel.table,
                    col.name
                ),
            };
            img.values.push(value);
            if old {
                img.names.push(col.name.clone());
            }
        }
        Ok(img)
    }
}

/// The refusal of values the server does not convert to the type their columns have now.
pub(crate) fn retyped_refusal(schema: &str, table: &str, columns: &[String]) -> String {
    format!(
        "pg cdc: {schema}.{table}: column(s) [{}] were altered to another type after the change \
         was written, and PostgreSQL does not convert the written value to it. {} {}",
        columns.join(", "),
        crate::source::cdc::checkpoint_identity::ALTER_BACK,
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// The refusal of captured texts whose bytes are not UTF-8.
pub(crate) fn broken_text_refusal(
    slot: &str,
    schema: &str,
    table: &str,
    columns: &[String],
) -> String {
    format!(
        "pg cdc: {schema}.{table}: column(s) [{}] hold a text that is not valid UTF-8, which a \
         SQL_ASCII database stores unchecked, so it has no UTF-8 form, and rivet does not replace \
         characters. Correct the value at the source; the log keeps the old one, so then drop the \
         stream's slot (`SELECT pg_drop_replication_slot('{slot}')`). {}",
        columns.join(", "),
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

impl Image {
    /// Why a change carrying this image may not be written, or `None`.
    fn refusal(&self, slot: &str, schema: &str, table: &str) -> Option<String> {
        if !self.unrecovered.is_empty() {
            return Some(format!(
                "pgoutput: {schema}.{table}: column(s) [{}] are an unchanged-TOAST value this \
                 UPDATE did not carry, and no pre-image holds it. {}",
                self.unrecovered.join(", "),
                lost_value_steps(schema, table, slot)
            ));
        }
        if !self.unrepresentable.is_empty() {
            return Some(format!(
                "pg cdc: {schema}.{table}: column(s) [{}] hold a value rivet cannot decode \
                 faithfully (e.g. `infinity`, a time of 24:00:00). rivet refuses rather than \
                 writing NULL. Map such values to representable ones in the source, or exclude \
                 the column from capture.",
                self.unrepresentable.join(", ")
            ));
        }
        if !self.broken_text.is_empty() {
            return Some(broken_text_refusal(slot, schema, table, &self.broken_text));
        }
        if !self.retyped.is_empty() {
            return Some(retyped_refusal(schema, table, &self.retyped));
        }
        (!self.gone.is_empty()).then(|| {
            format!(
                "pg cdc: {schema}.{table}: column(s) [{}] hold a value of a type that was dropped \
                 after the change was written, so nothing says how to read it. \
                 Drop the stream's slot (`SELECT pg_drop_replication_slot('{slot}')`), then {}",
                self.gone.join(", "),
                crate::source::cdc::checkpoint_identity::RECOVER
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::source::cdc::tx_buffer::replay;

    /// Every event of a closed transaction in order, the spilled tail replayed after the head.
    fn events(closed: Option<Closed>) -> Vec<crate::source::cdc::ChangeEvent> {
        let Some(Closed { head, mut tail }) = closed else {
            return Vec::new();
        };
        let mut out = head;
        while let Some(ev) =
            replay(&mut tail, crate::source::cdc::spill::decode_event).expect("replay")
        {
            out.push(ev);
        }
        out
    }

    use crate::source::cdc::tx_buffer::TxBuffer;
    use crate::source::postgres::cdc::TX_TERMS;
    use crate::source::postgres::pgoutput::{
        Assembler, BARRIER_PREFIX, Cell, Closed, Column, KeepColumns, Message, decode,
        is_our_barrier, value_from_binary,
    };

    /// Commit the open transaction and return the refusal its only change carries.
    fn only_poison(a: &mut Assembler) -> String {
        let commit = Message::Commit {
            commit_lsn: 1,
            end_lsn: 2,
        };
        let mut evs = events(a.push(commit).expect("commit"));
        assert_eq!(evs.len(), 1);
        evs.remove(0).poison.expect("a refusal")
    }

    /// Real bytes from a real server, not a hand-built fixture.
    fn fixture() -> Vec<Vec<u8>> {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/fixtures/pgoutput/messages.hex");
        let text = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
        let out: Vec<Vec<u8>> = text
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| {
                (0..l.len() / 2)
                    .map(|i| u8::from_str_radix(&l[i * 2..i * 2 + 2], 16).expect("hex"))
                    .collect()
            })
            .collect();
        assert!(
            out.len() >= 15,
            "the fixture is inert: {} messages is fewer than the capture recorded, \
             so the assertions below would grade almost nothing",
            out.len()
        );
        out
    }

    /// Every message in the capture decodes, and the SHAPE is what the wire said.
    #[test]
    fn every_captured_message_decodes_and_the_counts_match_the_capture() {
        let msgs: Vec<Message> = fixture()
            .iter()
            .map(|b| decode(b).unwrap_or_else(|e| panic!("decode {b:02x?}: {e}")))
            .collect();
        let count = |f: fn(&Message) -> bool| msgs.iter().filter(|m| f(m)).count();
        assert_eq!(count(|m| matches!(m, Message::Begin { .. })), 4);
        assert_eq!(count(|m| matches!(m, Message::Commit { .. })), 4);
        assert_eq!(count(|m| matches!(m, Message::Relation { .. })), 3);
        assert_eq!(count(|m| matches!(m, Message::Insert { .. })), 3);
        assert_eq!(count(|m| matches!(m, Message::Update { .. })), 2);
        assert_eq!(count(|m| matches!(m, Message::Delete { .. })), 1);
        assert_eq!(count(|m| matches!(m, Message::Truncate { .. })), 1);
        assert_eq!(
            count(|m| matches!(m, Message::Other(_))),
            0,
            "an unrecognised message in a capture of ordinary DML means the decoder \
             is behind the protocol, which is exactly how a bump becomes a gap"
        );
    }

    /// `Relation` carries the column TYPES and the replica-identity flags.
    #[test]
    fn relation_names_the_columns_their_type_oids_and_which_ones_are_the_key() {
        let rel = fixture()
            .iter()
            .filter_map(|b| decode(b).ok())
            .find_map(|m| match m {
                Message::Relation {
                    namespace,
                    name,
                    columns,
                    ..
                } => Some((namespace, name, columns)),
                Message::Begin { .. }
                | Message::Commit { .. }
                | Message::Insert { .. }
                | Message::Update { .. }
                | Message::Delete { .. }
                | Message::Truncate { .. }
                | Message::Logical { .. }
                | Message::Other(_) => None,
            })
            .expect("the capture contains a Relation");
        assert_eq!(
            (rel.0.as_str(), rel.1.as_str()),
            ("public", "rivet_pgout_fx")
        );
        let names: Vec<&str> = rel.2.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(
            names,
            [
                "id", "txt", "arr", "ts", "u", "b", "n", "f", "ok", "d", "j", "big"
            ]
        );
        let oids: Vec<u32> = rel.2.iter().map(|c| c.type_oid).collect();
        assert_eq!(
            oids,
            [20, 25, 1007, 1184, 2950, 17, 1700, 701, 16, 1082, 3802, 25]
        );
        let keys: Vec<&str> = rel
            .2
            .iter()
            .filter(|c| c.is_key)
            .map(|c| c.name.as_str())
            .collect();
        assert_eq!(
            keys,
            ["id"],
            "the wire states the replica identity; rivet asking the catalog for it \
             is the `names are labels, catalogs are truth` detour this removes"
        );
    }

    /// The two cases `test_decoding` renders as ordinary text, and so cannot tell from a column that genuinely holds that text.
    #[test]
    fn a_null_and_an_unchanged_toast_are_their_own_tags_not_strings() {
        let msgs: Vec<Message> = fixture().iter().filter_map(|b| decode(b).ok()).collect();

        let nulls = msgs.iter().any(|m| match m {
            Message::Insert { after, .. } => {
                after.iter().filter(|c| **c == Cell::Null).count() >= 7
            }
            Message::Begin { .. }
            | Message::Commit { .. }
            | Message::Relation { .. }
            | Message::Update { .. }
            | Message::Delete { .. }
            | Message::Truncate { .. }
            | Message::Logical { .. }
            | Message::Other(_) => false,
        });
        assert!(
            nulls,
            "the capture's all-NULL INSERT must decode to `Cell::Null` cells. \
             `test_decoding` writes the string `null` here, indistinguishable from a \
             text column whose value is `null`"
        );

        let toast = msgs.iter().any(|m| match m {
            Message::Update { after, .. } => after.contains(&Cell::ToastUnchanged),
            Message::Begin { .. }
            | Message::Commit { .. }
            | Message::Relation { .. }
            | Message::Insert { .. }
            | Message::Delete { .. }
            | Message::Truncate { .. }
            | Message::Logical { .. }
            | Message::Other(_) => false,
        });
        assert!(
            toast,
            "the capture's DEFAULT-identity UPDATE must carry an unchanged-TOAST \
             cell. `test_decoding` writes the STRING `unchanged-toast-datum` here, \
             which a column holding that text produces identically — the collision \
             this format removes"
        );

        for m in &msgs {
            let cells: Vec<&Cell> = match m {
                Message::Insert { after, .. } => after.iter().collect(),
                Message::Update { before, after, .. } => {
                    before.iter().flatten().chain(after.iter()).collect()
                }
                Message::Delete { before, .. } => before.iter().collect(),
                Message::Begin { .. }
                | Message::Commit { .. }
                | Message::Relation { .. }
                | Message::Truncate { .. }
                | Message::Logical { .. }
                | Message::Other(_) => vec![],
            };
            for c in cells {
                if let Cell::Text(v) | Cell::Binary(v) = c {
                    assert!(
                        !String::from_utf8_lossy(v).contains("unchanged-toast-datum"),
                        "a VALUE cell must never carry the text marker"
                    );
                }
            }
        }
    }

    /// An UPDATE's pre-image is OPTIONAL, and absent is not empty.
    #[test]
    fn an_update_reports_a_missing_pre_image_as_none_not_as_an_empty_tuple() {
        let updates: Vec<Option<Vec<Cell>>> = fixture()
            .iter()
            .filter_map(|b| decode(b).ok())
            .filter_map(|m| match m {
                Message::Update { before, .. } => Some(before),
                Message::Begin { .. }
                | Message::Commit { .. }
                | Message::Relation { .. }
                | Message::Insert { .. }
                | Message::Delete { .. }
                | Message::Truncate { .. }
                | Message::Logical { .. }
                | Message::Other(_) => None,
            })
            .collect();
        assert_eq!(updates.len(), 2, "the capture has one UPDATE per identity");
        assert!(
            updates.iter().any(|b| b.is_none()),
            "the DEFAULT-identity UPDATE must report NO pre-image"
        );
        let full = updates
            .iter()
            .flatten()
            .next()
            .expect("the FULL-identity UPDATE must carry one");
        assert_eq!(
            full.len(),
            12,
            "REPLICA IDENTITY FULL sends every column, so the pre-image is the whole \
             row — an empty tuple here would read as `the row had no values`"
        );
    }

    /// A DELETE names its old tuple by key (`K`) or whole (`O`); any other tag is refused.
    #[test]
    fn a_delete_reads_a_key_or_a_whole_old_tuple() {
        let read = |tag: u8| decode(&[b'D', 0, 0, 0, 7, tag, 0, 1, b'n']);
        let deleted = Message::Delete {
            relation_id: 7,
            before: vec![Cell::Null],
        };
        assert_eq!(read(b'K').unwrap(), deleted);
        assert_eq!(read(b'O').unwrap(), deleted);
        let refused = read(b'N').unwrap_err().to_string();
        assert!(refused.contains("(tag 'N')"), "{refused}");
    }

    /// A DELETE carries its values in the pre-image, and nothing after.
    #[test]
    fn a_delete_carries_only_a_before_image() {
        let del = fixture()
            .iter()
            .filter_map(|b| decode(b).ok())
            .find_map(|m| match m {
                Message::Delete { before, .. } => Some(before),
                Message::Begin { .. }
                | Message::Commit { .. }
                | Message::Relation { .. }
                | Message::Insert { .. }
                | Message::Update { .. }
                | Message::Truncate { .. }
                | Message::Logical { .. }
                | Message::Other(_) => None,
            })
            .expect("the capture contains a DELETE");
        assert_eq!(del.len(), 12, "a tuple is always as wide as its relation");
        assert!(
            del.iter().filter(|c| **c == Cell::Null).count() >= 10,
            "under DEFAULT identity only the key carries a value; the rest are the \
             NULL tag, not absent cells"
        );
    }

    /// Truncation is its OWN message, not a DDL statement to be string-matched.
    #[test]
    fn truncate_is_a_typed_message_carrying_relation_ids() {
        let ids = fixture()
            .iter()
            .filter_map(|b| decode(b).ok())
            .find_map(|m| match m {
                Message::Truncate { relation_ids } => Some(relation_ids),
                Message::Begin { .. }
                | Message::Commit { .. }
                | Message::Relation { .. }
                | Message::Insert { .. }
                | Message::Update { .. }
                | Message::Delete { .. }
                | Message::Logical { .. }
                | Message::Other(_) => None,
            })
            .expect("the capture contains a TRUNCATE");
        assert_eq!(ids.len(), 1, "one table was truncated");
        assert_ne!(ids[0], 0, "a relation OID is never zero");
    }

    /// Every value type, decoded from the type's OWN BINARY FORM.
    #[test]
    fn every_binary_value_decodes_through_its_type_oid() {
        use crate::source::cdc::value::RivetValue as V;

        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/fixtures/pgoutput/binary_values.hex");
        let msgs: Vec<Message> = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("read {}: {e}", path.display()))
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| {
                let b: Vec<u8> = (0..l.len() / 2)
                    .map(|i| u8::from_str_radix(&l[i * 2..i * 2 + 2], 16).expect("hex"))
                    .collect();
                decode(&b).expect("decode")
            })
            .collect();

        let cols = msgs
            .iter()
            .find_map(|m| match m {
                Message::Relation { columns, .. } => Some(columns.clone()),
                Message::Begin { .. }
                | Message::Commit { .. }
                | Message::Insert { .. }
                | Message::Update { .. }
                | Message::Delete { .. }
                | Message::Truncate { .. }
                | Message::Logical { .. }
                | Message::Other(_) => None,
            })
            .expect("a Relation");
        let inserts: Vec<&Vec<Cell>> = msgs
            .iter()
            .filter_map(|m| match m {
                Message::Insert { after, .. } => Some(after),
                Message::Begin { .. }
                | Message::Commit { .. }
                | Message::Relation { .. }
                | Message::Update { .. }
                | Message::Delete { .. }
                | Message::Truncate { .. }
                | Message::Logical { .. }
                | Message::Other(_) => None,
            })
            .collect();
        assert_eq!(
            inserts.len(),
            3,
            "three rows in one transaction — see the framing test for why"
        );

        let decoded: Vec<V> = inserts[0]
            .iter()
            .zip(&cols)
            .map(|(cell, col)| match cell {
                Cell::Null => V::Null,
                Cell::Binary(raw) => value_from_binary(col.type_oid, raw)
                    .unwrap_or_else(|e| panic!("{}: {e}", col.name)),
                other @ (Cell::ToastUnchanged | Cell::Text(_) | Cell::Refused(_)) => {
                    panic!("{}: expected a BINARY cell, got {other:?}", col.name)
                }
            })
            .collect();

        let by = |name: &str| -> &V {
            let i = cols.iter().position(|c| c.name == name).expect("column");
            &decoded[i]
        };
        assert_eq!(
            by("id"),
            &V::Int(52),
            "the binary capture re-seeds with 52/53/54"
        );
        assert_eq!(by("txt"), &V::Bytes(br#"a,b "q""#.to_vec()));
        assert_eq!(by("ok"), &V::Bool(true));
        assert_eq!(by("f"), &V::Float(2.5));
        assert_eq!(
            by("arr"),
            &V::Array(vec![V::Int(1), V::Null, V::Int(3)]),
            "the array's inner NULL is a real NULL, not the four letters `NULL` that \
             the text form is indistinguishable from"
        );
        assert_eq!(
            by("u"),
            &V::Bytes(vec![
                0x11, 0x11, 0x11, 0x11, 0x22, 0x22, 0x33, 0x33, 0x44, 0x44, 0x55, 0x55, 0x55, 0x55,
                0x55, 0x55
            ]),
            "16 raw bytes — the text form is 36 chars, which is what turned a whole \
             uuid column NULL when a builder guarded on length"
        );
        assert_eq!(
            by("b"),
            &V::Bytes(vec![0x00, 0xff]),
            "raw bytes, no `\\x` prefix"
        );
        assert_eq!(
            by("n"),
            &V::Bytes(b"-12345.6789".to_vec()),
            "numeric is exact decimal text, sign and scale preserved"
        );
        assert_eq!(
            by("j"),
            &V::Bytes(br#"{"k": [1, 2]}"#.to_vec()),
            "jsonb is the server's own text, as the batch reader emits it"
        );
        assert_eq!(
            by("ts"),
            &V::DateTime(
                chrono::NaiveDate::from_ymd_opt(2026, 3, 1)
                    .unwrap()
                    .and_hms_opt(7, 0, 0)
                    .unwrap()
            )
        );
        assert_eq!(
            by("d"),
            &V::DateTime(
                chrono::NaiveDate::from_ymd_opt(2026, 3, 2)
                    .unwrap()
                    .and_hms_opt(0, 0, 0)
                    .unwrap()
            )
        );

        assert!(
            inserts[1].iter().skip(1).all(|c| *c == Cell::Null),
            "every nullable column of the all-NULL row must be `Cell::Null`"
        );

        let err = value_from_binary(3220, b"\x00\x00\x00\x01").expect_err("pg_lsn has no arm");
        assert!(
            format!("{err:#}").contains("no binary decoder"),
            "an unmapped type must name itself and refuse: {err:#}"
        );
    }

    /// Hand-built wire bytes against hand-written literals, per arm the fixture lacks.
    #[test]
    fn binary_arms_decode_hand_built_wire_bytes_to_literal_values() {
        use crate::source::cdc::value::RivetValue as V;
        let bytes = |oid: u32, raw: &[u8]| match value_from_binary(oid, raw).unwrap() {
            V::Bytes(b) => String::from_utf8(b).unwrap(),
            other @ (V::Null
            | V::Bool(_)
            | V::Int(_)
            | V::UInt(_)
            | V::Float(_)
            | V::DateTime(_)
            | V::TimeMicros(_)
            | V::TimeNanos(_)
            | V::Array(_)) => panic!("oid {oid}: expected Bytes, got {other:?}"),
        };

        assert_eq!(
            value_from_binary(21, &(-7i16).to_be_bytes()).unwrap(),
            V::Int(-7)
        );
        assert_eq!(
            bytes(1700, &[0, 1, 0xFF, 0xFF, 0, 0, 0, 1, 0x13, 0x88]),
            "0.5"
        );
        assert_eq!(
            bytes(1700, &[0, 1, 0xFF, 0xFE, 0, 0, 0, 5, 0x13, 0x88]),
            "0.00005"
        );
        assert_eq!(bytes(1700, &[0, 0, 0, 0, 0xC0, 0, 0, 0]), "NaN");
        assert_eq!(
            bytes(1700, &[0, 2, 0, 0, 0, 0, 0, 2, 0, 1, 0x13, 0x88]),
            "1.50",
            "numeric keeps its display scale: 1.50 renders as 1.50"
        );
        assert!(
            value_from_binary(1700, &[0, 1]).is_err(),
            "truncated numeric"
        );

        let doc = br#"{"b":1,  "a":0.12345678901234567890}"#;
        assert_eq!(bytes(114, doc).as_bytes(), doc, "json is byte-identical");
        let mut jb = vec![1u8];
        jb.extend_from_slice(doc);
        assert_eq!(
            bytes(3802, &jb).as_bytes(),
            doc,
            "jsonb version byte stripped"
        );
        jb[0] = 2;
        assert!(
            value_from_binary(3802, &jb).is_err(),
            "jsonb version 2 refused"
        );

        let mut iv = vec![0u8; 8];
        iv.extend_from_slice(&3i32.to_be_bytes());
        iv.extend_from_slice(&14i32.to_be_bytes());
        assert_eq!(bytes(1186, &iv), "P1Y2M3D");

        assert_eq!(
            value_from_binary(1083, &43_200_500_000i64.to_be_bytes()).unwrap(),
            V::TimeMicros(43_200_500_000)
        );
        assert_eq!(
            value_from_binary(1083, &86_399_999_999i64.to_be_bytes()).unwrap(),
            V::TimeMicros(86_399_999_999)
        );
        let err = value_from_binary(1083, &86_400_000_000i64.to_be_bytes())
            .expect_err("24:00:00 must be refused, never wrapped to midnight");
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_SOURCE_CDC_CELL_UNSUPPORTED"),
            "{err:#}"
        );
        assert_eq!(
            value_from_binary(26, &12345u32.to_be_bytes()).unwrap(),
            V::Int(12345)
        );
        assert_eq!(bytes(19, b"pg_class"), "pg_class");

        let mut arr = Vec::new();
        for w in [1u32, 0, 1043, 1, 1, 2] {
            arr.extend_from_slice(&w.to_be_bytes());
        }
        arr.extend_from_slice(b"xy");
        assert_eq!(
            value_from_binary(1015, &arr).unwrap(),
            V::Array(vec![V::Bytes(b"xy".to_vec())])
        );

        let mut f8 = Vec::new();
        for w in [1u32, 0, 701, 1, 1, 8] {
            f8.extend_from_slice(&w.to_be_bytes());
        }
        f8.extend_from_slice(&2.5f64.to_be_bytes());
        assert_eq!(
            value_from_binary(1022, &f8).unwrap(),
            V::Array(vec![V::Float(2.5)])
        );
    }

    /// A transaction yields nothing until its commit, and `committed` marks only its last event.
    #[test]
    fn a_transaction_yields_nothing_until_its_commit_and_marks_only_its_last_event() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/fixtures/pgoutput/binary_values.hex");
        let msgs: Vec<Message> = std::fs::read_to_string(&path)
            .expect("fixture")
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| {
                let b: Vec<u8> = (0..l.len() / 2)
                    .map(|i| u8::from_str_radix(&l[i * 2..i * 2 + 2], 16).expect("hex"))
                    .collect();
                decode(&b).expect("decode")
            })
            .collect();

        let mut a = Assembler::default();
        let mut yielded: Vec<Vec<crate::source::cdc::ChangeEvent>> = Vec::new();
        let mut refused: Vec<String> = Vec::new();
        for m in msgs {
            let is_commit = matches!(m, Message::Commit { .. });
            match a.push(m) {
                Ok(out) if is_commit => yielded.push(events(out)),
                Ok(out) => assert!(
                    out.is_none(),
                    "nothing may be yielded before the COMMIT — an event released \
                     early cannot carry the transaction's own commit position"
                ),
                Err(e) => refused.push(format!("{e:#}")),
            }
        }

        let causes: std::collections::BTreeSet<&str> = refused.iter().map(String::as_str).collect();
        assert_eq!(
            causes.len(),
            1,
            "the TRUNCATE is the only refusal of a message: {causes:#?}"
        );
        assert!(
            yielded.iter().flatten().any(|e| e
                .poison
                .as_ref()
                .is_some_and(|w| w.contains("unchanged-TOAST"))),
            "the DEFAULT-identity UPDATE carries its refusal, naming the column"
        );
        assert!(
            causes.iter().any(|e| e.contains("TRUNCATE")),
            "a TRUNCATE has no per-row representation: {refused:?}"
        );

        let real: Vec<&Vec<crate::source::cdc::ChangeEvent>> =
            yielded.iter().filter(|t| !t.is_empty()).collect();
        assert_eq!(
            real.iter().map(|t| t.len()).collect::<Vec<_>>(),
            vec![3, 2, 1],
            "MULTI-row transactions, deliberately: with one row per transaction \
             `i == last`, `true` and `i == 0` are the same answer and every one of \
             those mutants survives — measured, and the sixth time this session a \
             fixture had to cross a threshold before the assertion could bite"
        );

        for tx in &real {
            let flags: Vec<bool> = tx.iter().map(|e| e.committed).collect();
            let want: Vec<bool> = (0..tx.len()).map(|i| i == tx.len() - 1).collect();
            assert_eq!(
                flags, want,
                "exactly the LAST event of a transaction is `committed`; setting it \
                 on every event is what let a crash advance the slot past a commit \
                 whose tail was never flushed"
            );
            let first = &tx[0].position;
            assert!(
                tx.iter().all(|e| &e.position == first),
                "one transaction, one commit position — a per-event position would \
                 let the checkpoint land mid-transaction"
            );
        }

        let ev = &real[0][0];
        assert_eq!(
            (ev.schema.as_str(), ev.table.as_str()),
            ("public", "rivet_pgout_fx")
        );
        assert_eq!(
            ev.image_names.as_deref().map(|n| n.len()),
            Some(12),
            "the image is name-addressed from the Relation message, so the sink maps \
             by NAME and the positional-corruption class cannot arise"
        );
    }

    fn assembler_capped_at(
        spill_dir: Option<std::path::PathBuf>,
        caps: (usize, usize),
    ) -> Assembler {
        Assembler {
            tx: TxBuffer::with_caps(&TX_TERMS, spill_dir, caps),
            ..Assembler::new(None)
        }
    }

    fn rel_msg(names: &[&str]) -> Message {
        Message::Relation {
            relation_id: 1,
            namespace: "public".into(),
            name: "t".into(),
            columns: names
                .iter()
                .enumerate()
                .map(|(i, n)| Column {
                    name: n.to_string(),
                    type_oid: if i == 0 { 20 } else { 25 },
                    type_modifier: -1,
                    is_key: i == 0,
                })
                .collect(),
        }
    }

    fn row_msg(id: i64, text: &str) -> Message {
        Message::Insert {
            relation_id: 1,
            after: vec![
                Cell::Binary(id.to_be_bytes().to_vec()),
                Cell::Binary(text.as_bytes().to_vec()),
            ],
        }
    }

    /// A transaction past the cap spills, replays in order, and keeps each row's own relation across a mid-transaction re-send.
    #[test]
    fn a_spilled_transaction_replays_in_order_under_the_relation_each_row_arrived_with() {
        let d = tempfile::tempdir().expect("dir");
        let mut a = assembler_capped_at(Some(d.path().to_path_buf()), (2, usize::MAX));
        a.push(rel_msg(&["id", "name"])).expect("relation");
        a.push(Message::Begin {
            final_lsn: 0x1_0000_00A0,
            xid: 7,
        })
        .expect("begin");
        a.push(row_msg(1, "a")).expect("row 1");
        a.push(row_msg(2, "b")).expect("row 2");
        a.push(rel_msg(&["id", "renamed"]))
            .expect("relation re-sent");
        a.push(row_msg(3, "c")).expect("row 3");
        a.push(row_msg(4, "d")).expect("row 4");
        let closed = a
            .push(Message::Commit {
                commit_lsn: 0x1_0000_00A0,
                end_lsn: 0x1_0000_00B0,
            })
            .expect("commit");
        assert!(
            closed.as_ref().is_some_and(|c| c.tail.is_some()),
            "four rows at a cap of two must spill: {closed:?}"
        );
        let got = events(closed);
        let seen: Vec<(i64, String, bool, String)> = got
            .iter()
            .map(|e| {
                let id = match e.after.as_ref().and_then(|v| v.first()) {
                    Some(crate::source::cdc::value::RivetValue::Int(i)) => *i,
                    other => panic!("id cell: {other:?}"),
                };
                (
                    id,
                    e.image_names.as_ref().expect("names")[1].clone(),
                    e.committed,
                    format!("{:?}", e.position),
                )
            })
            .collect();
        let pos = format!("{:?}", got[0].position);
        assert!(pos.contains("1/B0"), "the end of the commit: {pos}");
        assert_eq!(
            seen,
            vec![
                (1, "name".to_string(), false, pos.clone()),
                (2, "name".to_string(), false, pos.clone()),
                (3, "renamed".to_string(), false, pos.clone()),
                (4, "renamed".to_string(), true, pos),
            ]
        );
    }

    /// Past the cap with no spill directory the transaction is refused naming the cap, and the next one assembles.
    #[test]
    fn a_transaction_past_the_cap_without_a_spill_dir_is_refused_then_the_next_assembles() {
        let mut a = assembler_capped_at(None, (1, usize::MAX));
        a.push(rel_msg(&["id", "name"])).expect("relation");
        a.push(Message::Begin {
            final_lsn: 1,
            xid: 1,
        })
        .expect("begin");
        a.push(row_msg(1, "a")).expect("row 1");
        let err = a.push(row_msg(2, "b")).expect_err("past the cap");
        assert!(format!("{err:#}").contains("more than 1 rows"), "{err:#}");
        a.push(Message::Commit {
            commit_lsn: 1,
            end_lsn: 1,
        })
        .expect_err("a poisoned transaction refuses its commit");
        a.push(Message::Begin {
            final_lsn: 2,
            xid: 2,
        })
        .expect("begin");
        a.push(row_msg(3, "c")).expect("row");
        let got = events(
            a.push(Message::Commit {
                commit_lsn: 2,
                end_lsn: 2,
            })
            .expect("commit"),
        );
        assert_eq!(got.len(), 1);
        assert!(got[0].committed);
    }

    /// The relation cache is REQUIRED by the protocol, and its absence is an error.
    #[test]
    fn a_row_before_its_relation_message_is_refused_not_guessed() {
        let mut a = Assembler::default();
        let err = a
            .push(Message::Insert {
                relation_id: 999,
                after: vec![Cell::Null],
            })
            .expect_err("a row with no known relation must fail");
        assert!(
            format!("{err:#}").contains("before its Relation message"),
            "the error must name the cause; guessing a schema/table here routes \
             events to a relation nobody configured: {err:#}"
        );
    }

    /// An unchanged-TOAST cell is refused with the column named, not written out.
    #[test]
    fn an_unchanged_toast_cell_is_refused_and_names_the_column() {
        let mut a = Assembler::default();
        a.push(Message::Relation {
            relation_id: 1,
            namespace: "public".into(),
            name: "t".into(),
            columns: vec![Column {
                name: "big".into(),
                type_oid: 25,
                type_modifier: -1,
                is_key: false,
            }],
        })
        .expect("relation");
        a.push(Message::Update {
            relation_id: 1,
            before: None,
            after: vec![Cell::ToastUnchanged],
        })
        .expect("the refusal waits for the change's turn");
        let text = only_poison(&mut a);
        assert!(
            text.contains("big") && text.contains("REPLICA IDENTITY FULL"),
            "{text}"
        );
    }

    /// A `bigint` column, and a relation of them.
    fn bigints(names: &[&str]) -> Message {
        let columns = names
            .iter()
            .map(|n| Column {
                name: n.to_string(),
                type_oid: 20,
                type_modifier: -1,
                is_key: true,
            })
            .collect();
        Message::Relation {
            relation_id: 1,
            namespace: "public".into(),
            name: "t".into(),
            columns,
        }
    }

    /// A row of `bigint` cells.
    fn cells(values: &[i64]) -> Vec<Cell> {
        let cell = |v: &i64| Cell::Binary(v.to_be_bytes().to_vec());
        values.iter().map(cell).collect()
    }

    /// Under column grants only the readable columns arrive, each with its type, and an update of an unreadable one alone is no change.
    #[test]
    fn a_column_the_run_may_not_read_never_leaves_the_assembler() {
        let keep: KeepColumns = Box::new(|_, _| Some(vec!["id".to_string(), "v".to_string()]));
        let mut a = Assembler::default()
            .draining(crate::source::cdc::DrainMode::Continuous)
            .keeping(Some(keep), Box::new(|_, _| false));
        a.push(bigints(&["id", "secret", "v"])).unwrap();
        let update = |before: &[i64], after: &[i64]| Message::Update {
            relation_id: 1,
            before: Some(cells(before)),
            after: cells(after),
        };
        a.push(update(&[1, 7, 3], &[1, 8, 3])).unwrap();
        a.push(update(&[1, 8, 3], &[1, 8, 4])).unwrap();
        a.push(Message::Delete {
            relation_id: 1,
            before: cells(&[1, 8, 4]),
        })
        .unwrap();
        let commit = Message::Commit {
            commit_lsn: 1,
            end_lsn: 2,
        };
        let seen = events(a.push(commit).unwrap());
        let ops: Vec<_> = seen.iter().map(|e| e.op).collect();
        use crate::source::cdc::ChangeOp;
        assert_eq!(ops, [ChangeOp::Update, ChangeOp::Delete]);
        for ev in &seen {
            assert_eq!(ev.image_names.as_deref().unwrap(), ["id", "v"]);
            assert_eq!(ev.image_types.as_deref().unwrap(), ["20:-1", "20:-1"]);
        }
    }

    /// A batch read again starts clean: what the last one left open is not in its way.
    #[test]
    fn a_reopened_assembler_forgets_the_open_transaction() {
        let begin = || Message::Begin {
            final_lsn: 1,
            xid: 1,
        };
        let insert = |id: i64| Message::Insert {
            relation_id: 1,
            after: cells(&[id]),
        };
        let mut a = Assembler::default();
        a.push(bigints(&["id"])).unwrap();
        a.push(begin()).unwrap();
        a.push(insert(1)).unwrap();
        a.reopen();
        a.push(begin()).unwrap();
        a.push(insert(2)).unwrap();
        let commit = Message::Commit {
            commit_lsn: 1,
            end_lsn: 2,
        };
        assert_eq!(events(a.push(commit).unwrap()).len(), 1);
    }

    /// A cell of a type with a binary form that arrives as text is refused, not delivered in the session's format.
    #[test]
    fn a_text_cell_of_a_binary_type_is_refused() {
        let mut a = Assembler::default();
        a.push(bigints(&["id"])).unwrap();
        let err = a
            .push(Message::Insert {
                relation_id: 1,
                after: vec![Cell::Text(b"1".to_vec())],
            })
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("arrived in TEXT form"),
            "{err:#}"
        );
    }

    /// A barrier is recognised by rivet's prefix and the run's nonce, and by nothing else.
    #[test]
    fn a_barrier_is_recognised_by_prefix_and_nonce_and_by_nothing_else() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/fixtures/pgoutput/binary_values.hex");
        let msgs: Vec<Message> = std::fs::read_to_string(&path)
            .expect("fixture")
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| {
                let b: Vec<u8> = (0..l.len() / 2)
                    .map(|i| u8::from_str_radix(&l[i * 2..i * 2 + 2], 16).expect("hex"))
                    .collect();
                decode(&b).expect("decode")
            })
            .collect();

        let barrier = msgs
            .iter()
            .find(|m| matches!(m, Message::Logical { .. }))
            .expect("the capture must carry a barrier — it is emitted with `messages=true`");
        let Message::Logical {
            transactional,
            prefix,
            content,
        } = barrier
        else {
            unreachable!()
        };
        assert!(
            !transactional,
            "a barrier is emitted non-transactionally, so it \
             lands at a definite point rather than at some commit's"
        );
        assert_eq!(prefix, BARRIER_PREFIX);
        assert_eq!(content, b"fixture-barrier-nonce");

        assert!(is_our_barrier(barrier, "fixture-barrier-nonce"));
        assert!(
            !is_our_barrier(barrier, "some-other-nonce"),
            "a PREVIOUS cycle's barrier must not end THIS drain — every cycle shares \
             the prefix, so the nonce is the only thing separating them"
        );
        assert!(
            !is_our_barrier(
                &Message::Logical {
                    transactional: false,
                    prefix: "someone_else".into(),
                    content: b"fixture-barrier-nonce".to_vec(),
                },
                "fixture-barrier-nonce"
            ),
            "the slot decodes the WHOLE database; another tool's marker carrying the \
             same bytes must not end a rivet drain"
        );
        assert!(
            msgs.iter()
                .filter(|m| !matches!(m, Message::Logical { .. }))
                .all(|m| !is_our_barrier(m, "fixture-barrier-nonce")),
            "only a logical message can be a barrier"
        );
    }

    /// A tuple whose width disagrees with the relation is refused.
    #[test]
    fn a_tuple_wider_or_narrower_than_its_relation_is_refused() {
        let rel = || Message::Relation {
            relation_id: 1,
            namespace: "public".into(),
            name: "t".into(),
            columns: vec![
                Column {
                    name: "id".into(),
                    type_oid: 20,
                    type_modifier: -1,
                    is_key: true,
                },
                Column {
                    name: "v".into(),
                    type_oid: 20,
                    type_modifier: -1,
                    is_key: false,
                },
            ],
        };
        let cell = |n: i64| Cell::Binary(n.to_be_bytes().to_vec());

        for (label, cells) in [
            ("too narrow", vec![cell(1)]),
            ("too wide", vec![cell(1), cell(2), cell(3)]),
        ] {
            let mut a = Assembler::default();
            a.push(rel()).expect("relation");
            let err = a
                .push(Message::Insert {
                    relation_id: 1,
                    after: cells,
                })
                .expect_err(
                    "a tuple that disagrees with its relation must be REFUSED — \
                     mapping it by position puts values into the wrong columns, \
                     which is the class a name-addressed image exists to remove",
                );
            let text = format!("{err:#}");
            assert!(
                text.contains("public.t") && text.contains("column(s)"),
                "{label}: the refusal must name the relation and both widths: {text}"
            );
        }
    }

    /// A pre-image cell that is ITSELF a marker is not a recovery source.
    #[test]
    fn a_pre_image_cell_that_is_also_a_marker_cannot_recover_anything() {
        let mut a = Assembler::default();
        a.push(Message::Relation {
            relation_id: 1,
            namespace: "public".into(),
            name: "t".into(),
            columns: vec![
                Column {
                    name: "id".into(),
                    type_oid: 20,
                    type_modifier: -1,
                    is_key: true,
                },
                Column {
                    name: "big".into(),
                    type_oid: 25,
                    type_modifier: -1,
                    is_key: false,
                },
            ],
        })
        .expect("relation");
        let id = Cell::Binary(7i64.to_be_bytes().to_vec());
        let mut refused = |unsent: Cell| {
            let open = Message::Begin {
                final_lsn: 1,
                xid: 1,
            };
            a.push(open).expect("begin");
            a.push(Message::Update {
                relation_id: 1,
                before: Some(vec![id.clone(), unsent]),
                after: vec![id.clone(), Cell::ToastUnchanged],
            })
            .expect("the refusal waits for the change's turn");
            only_poison(&mut a)
        };
        assert!(
            refused(Cell::Null).contains("no pre-image holds it"),
            "a key-only pre-image writes NULL for every other column"
        );
        let text = refused(Cell::ToastUnchanged);
        assert!(
            text.contains("big") && text.contains("no pre-image holds it"),
            "the refusal must name the column and say the pre-image is no help — \
             copying the marker across reports a clean recovery and writes the \
             placeholder where data belongs: {text}"
        );

        let mut b = Assembler::default();
        b.push(Message::Relation {
            relation_id: 1,
            namespace: "public".into(),
            name: "t".into(),
            columns: vec![
                Column {
                    name: "id".into(),
                    type_oid: 20,
                    type_modifier: -1,
                    is_key: true,
                },
                Column {
                    name: "big".into(),
                    type_oid: 25,
                    type_modifier: -1,
                    is_key: false,
                },
            ],
        })
        .expect("relation");
        b.push(Message::Begin {
            final_lsn: 1,
            xid: 1,
        })
        .expect("begin");
        let id = Cell::Binary(7i64.to_be_bytes().to_vec());
        b.push(Message::Update {
            relation_id: 1,
            before: Some(vec![id.clone(), Cell::Binary(b"real".to_vec())]),
            after: vec![id, Cell::ToastUnchanged],
        })
        .expect("a real pre-image value IS a recovery source");
        let out = events(
            b.push(Message::Commit {
                commit_lsn: 16,
                end_lsn: 16,
            })
            .expect("commit"),
        );
        assert_eq!(out.len(), 1);
        assert_eq!(
            out[0].after.as_ref().and_then(|v| v.get(1)),
            Some(&crate::source::cdc::value::RivetValue::Bytes(
                b"real".to_vec()
            )),
            "the unchanged column takes the pre-image's REAL value"
        );
    }

    /// A BEGIN while rows are still open means a transaction never committed.
    #[test]
    fn a_begin_over_an_uncommitted_transaction_is_refused() {
        let mut a = Assembler::default();
        a.push(Message::Relation {
            relation_id: 1,
            namespace: "public".into(),
            name: "t".into(),
            columns: vec![Column {
                name: "id".into(),
                type_oid: 20,
                type_modifier: -1,
                is_key: true,
            }],
        })
        .expect("relation");
        a.push(Message::Begin {
            final_lsn: 1,
            xid: 1,
        })
        .expect("begin");
        a.push(Message::Insert {
            relation_id: 1,
            after: vec![Cell::Binary(42i64.to_be_bytes().to_vec())],
        })
        .expect("insert");
        let err = a
            .push(Message::Begin {
                final_lsn: 2,
                xid: 2,
            })
            .expect_err("a second BEGIN with rows open must fail");
        assert!(
            format!("{err:#}").contains("still open"),
            "dropping the open rows silently ships a partial transaction: {err:#}"
        );
    }

    /// A BEGIN over a spilled open transaction counts the rows on disk too, and a closed one prints its shape.
    #[test]
    fn a_begin_over_a_spilled_transaction_counts_every_open_row() {
        let d = tempfile::tempdir().expect("dir");
        let mut a = assembler_capped_at(Some(d.path().to_path_buf()), (2, usize::MAX));
        a.push(rel_msg(&["id", "name"])).expect("relation");
        a.push(Message::Begin {
            final_lsn: 1,
            xid: 1,
        })
        .expect("begin");
        for i in 0..5 {
            a.push(row_msg(i, "x")).expect("row");
        }
        let err = a
            .push(Message::Begin {
                final_lsn: 2,
                xid: 2,
            })
            .expect_err("a second BEGIN with rows open must fail");
        assert!(
            format!("{err:#}").contains("BEGIN with 5 row(s) still open"),
            "{err:#}"
        );
        let mut b = assembler_capped_at(Some(d.path().to_path_buf()), (2, usize::MAX));
        b.push(rel_msg(&["id", "name"])).expect("relation");
        b.push(Message::Begin {
            final_lsn: 1,
            xid: 1,
        })
        .expect("begin");
        for i in 0..5 {
            b.push(row_msg(i, "x")).expect("row");
        }
        let closed = b
            .push(Message::Commit {
                commit_lsn: 0x1_0000_0001,
                end_lsn: 0x1_0000_0002,
            })
            .expect("commit")
            .expect("closed");
        assert_eq!(
            format!("{closed:?}"),
            format!(
                "Closed {{ head: {} event(s), spilled: true }}",
                closed.head.len()
            )
        );
        assert!(!closed.head.is_empty());
    }

    /// Truncated input FAILS rather than returning a half-read message.
    #[test]
    fn a_count_the_message_cannot_hold_is_refused_by_code_before_room_is_reserved() {
        let relation = [b"R\0\0\0\x01n\0t\0d".as_slice(), &[0xff, 0xff]].concat();
        for (message, what) in [
            (
                vec![b'T', 0xff, 0xff, 0xff, 0xff, 0],
                "4294967295 relation(s)",
            ),
            (
                vec![b'T', 0, 0, 0, 2, 0, 0, 0, 0, 1, 0, 0, 0],
                "2 relation(s)",
            ),
            (relation, "65535 column(s)"),
            (vec![b'I', 0, 0, 0, 1, b'N', 0xff, 0xff], "65535 cell(s)"),
        ] {
            let refused = decode(&message).unwrap_err();
            assert_eq!(
                crate::error::error_code(&refused),
                Some("RIVET_INTERNAL_SOURCE_INVARIANT")
            );
            assert!(refused.to_string().contains(what), "{refused}");
        }
    }

    #[test]
    fn an_array_that_claims_more_elements_than_it_holds_is_refused_by_code() {
        use crate::source::cdc::value::RivetValue as V;
        let claims = |sizes: &[i32], tail: &[u8]| -> Vec<u8> {
            let dimensions = i32::try_from(sizes.len()).unwrap();
            let mut raw = [dimensions, 0, 23].map(i32::to_be_bytes).concat();
            raw.extend(
                sizes
                    .iter()
                    .flat_map(|n| [*n, 1].map(i32::to_be_bytes).concat()),
            );
            raw.extend(tail);
            raw
        };
        for oid in [1000, 1005, 1007, 1009, 1014, 1015, 1016, 1021, 1022] {
            for raw in [
                claims(&[i32::MAX], &[]),
                claims(&[2], &[0xff; 4]),
                claims(&[-1], &[]),
                claims(&[65_536, 65_536], &[]),
                vec![0x7f; 12],
                Vec::new(),
            ] {
                let refused = value_from_binary(oid, &raw).unwrap_err();
                assert_eq!(
                    crate::error::error_code(&refused),
                    Some("RIVET_SOURCE_CDC_CELL_UNSUPPORTED"),
                    "{oid} {raw:?}"
                );
                let why = refused.to_string();
                assert!(why.contains("claims more elements"), "{oid} {raw:?}: {why}");
            }
            let nulls = value_from_binary(oid, &claims(&[2], &[0xff; 8])).unwrap();
            assert_eq!(nulls, V::Array(vec![V::Null, V::Null]), "{oid}");
            let empty = value_from_binary(oid, &claims(&[], &[])).unwrap();
            assert_eq!(empty, V::Array(Vec::new()), "{oid}");
        }
    }

    proptest::proptest! {
        #[test]
        fn any_bytes_are_a_message_and_a_value_or_an_error(
            raw in proptest::collection::vec(proptest::prop_oneof![
                proptest::prelude::Just(0u8), proptest::prelude::Just(1), proptest::prelude::Just(0xff), proptest::prelude::any::<u8>()
            ], 0..64),
            tag in proptest::sample::select(b"BCRIUDTM".as_slice()),
        ) {
            let coded = |e: &anyhow::Error| crate::error::error_code(e).is_some();
            let message = decode(&[&[tag], raw.as_slice()].concat());
            proptest::prop_assert!(message.as_ref().err().is_none_or(coded), "{message:?}");
            for oid in 16..=3802 {
                let cell = value_from_binary(oid, &raw);
                proptest::prop_assert!(cell.as_ref().err().is_none_or(coded), "{oid}: {cell:?}");
            }
        }
    }

    #[test]
    fn a_truncated_message_is_an_error_not_a_partial_decode() {
        let full = &fixture()[0];
        for cut in 1..full.len().min(12) {
            let err = decode(&full[..cut]);
            if let Ok(m) = err {
                assert!(
                    matches!(m, Message::Other(_)),
                    "a {cut}-byte prefix decoded as {m:?}; a partial read is how a \
                     protocol desync becomes silent corruption"
                );
            }
        }
        assert!(decode(&[]).is_err(), "an empty message must error");
        assert!(
            decode(&[b'I', 0, 0, 0, 1, b'N', 0, 1, b't', 0x7f, 0xff, 0xff, 0xff]).is_err(),
            "a length that exceeds the buffer must error, never read out of bounds"
        );
    }
}

#[cfg(test)]
mod error_code_tests {
    use crate::source::postgres::pgoutput::{Assembler, Cell, Message, decode};

    /// A truncated message and a row before its Relation are reader invariants (exit 6), and a poisoned transaction re-raises the ORIGINAL cause with its code.
    #[test]
    fn protocol_invariants_and_a_poisoned_transaction_carry_their_codes() {
        let err = decode(&[b'B', 0, 0]).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_INTERNAL_SOURCE_INVARIANT", 6);
        let mut a = Assembler::default();
        a.push(Message::Begin {
            final_lsn: 1,
            xid: 1,
        })
        .unwrap();
        let err = a
            .push(Message::Insert {
                relation_id: 7,
                after: vec![Cell::Null],
            })
            .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_INTERNAL_SOURCE_INVARIANT", 6);
        let again = a
            .push(Message::Commit {
                commit_lsn: 2,
                end_lsn: 3,
            })
            .unwrap_err();
        crate::error::assert_coded(&again, "RIVET_INTERNAL_SOURCE_INVARIANT", 6);
        assert_eq!(again.to_string(), format!("{err:#}"));
    }
}
