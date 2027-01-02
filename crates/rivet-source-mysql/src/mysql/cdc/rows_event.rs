//! One rows event: the table map it is read with, its images, and the refusal of one that cannot be decoded.

use crate::error::Result;
use crate::mysql::cdc::routing::undecodable_event_is_ours;
use crate::mysql::cdc::session::Dial;
use crate::mysql::column_charset::{
    Charset, ColumnCharsets, HeldByTable, HeldNow, foreign_collations, foreign_in, held_by_table,
    held_now, held_since, into_utf8, read_by,
};
use crate::mysql::table_map_labels;
use crate::source::cdc::ChangeOp;
use crate::source::cdc::value::{RivetValue, WireLabels};
use crate::source::column_grants as grants;
use mysql::binlog::events::{RowsEventData, TableMapEvent};
use std::collections::HashMap;

/// One table map and what its optional metadata says of the columns, parsed once.
pub(super) type CachedTableMap = (
    std::sync::Arc<TableMapEvent<'static>>,
    Option<std::sync::Arc<[String]>>,
    Option<std::sync::Arc<[WireLabels]>>,
    Option<std::sync::Arc<[String]>>,
);

/// What `tme` says of its columns, read once.
fn cached_table_map(
    tme: TableMapEvent<'static>,
    charsets: &HashMap<u16, std::sync::Arc<Charset>>,
    utc: bool,
) -> CachedTableMap {
    let names = table_map_labels::column_names(&tme);
    let labels = names
        .as_deref()
        .and_then(|n| table_map_labels::of(&tme, n, charsets));
    let types = names
        .as_deref()
        .map(|n| table_map_labels::types(&tme, n.len(), utc));
    (std::sync::Arc::new(tme), names, labels, types)
}

/// The column names of a row image and, when the table map tells them, the column types.
pub(super) type NamesAndTypes = (std::sync::Arc<[String]>, Option<std::sync::Arc<[String]>>);

/// The `names` and the `types` at the positions `keep`; all of them when there is no projection.
pub(super) fn kept_of(
    names: std::sync::Arc<[String]>,
    types: Option<std::sync::Arc<[String]>>,
    keep: Option<&[usize]>,
) -> Result<NamesAndTypes> {
    let Some(keep) = keep else {
        return Ok((names, types));
    };
    let types = types.map(|t| project_names(&t, keep)).transpose()?;
    Ok((project_names(&names, keep)?, types))
}

/// The table maps of the dump and the character sets their text reads by.
pub(super) struct TableMaps {
    /// TABLE_MAP cache: the event (Arc — rows-event decode borrows it) plus the column names parsed from its optional metadata ONCE.
    pub(super) by_id: HashMap<u64, CachedTableMap>,
    /// The character sets read so far, by collation.
    charsets: HashMap<u16, std::sync::Arc<Charset>>,
    /// The captured tables with a column whose text is not UTF-8, by the id of the table map.
    pub(super) foreign_text: HashMap<u64, ColumnCharsets>,
    /// What the text and binary columns of a captured table are now, by the id of the table map.
    held_now: HashMap<u64, HashMap<String, HeldNow>>,
    /// The same, read as the stream was opened: it answers for what was written before, and after for a table whose columns are still written that way.
    at_open: HeldByTable,
    /// The log is read past the place it ended at when the stream was opened.
    past_the_open: bool,
    /// The server's time zone is UTC.
    utc: bool,
    /// The connection the questions about the table maps are asked on, kept for the run.
    asked_on: Option<mysql::Conn>,
}

impl TableMaps {
    /// No table map yet, on a server whose time zone is UTC when `utc`.
    pub(super) fn new(utc: bool) -> Self {
        Self {
            by_id: HashMap::new(),
            charsets: HashMap::new(),
            foreign_text: HashMap::new(),
            held_now: HashMap::new(),
            at_open: HeldByTable::new(),
            past_the_open: false,
            utc,
            asked_on: None,
        }
    }

    /// No table map yet, with what the columns of `tables` are and the character sets they read by asked on `conn`.
    pub(super) fn asked_at_open(
        conn: &mut mysql::Conn,
        tables: &[(String, String)],
        utc: bool,
    ) -> Result<Self> {
        let at_open = held_by_table(conn, tables)?;
        let mut maps = Self::new(utc);
        for collation in foreign_in(&at_open) {
            let read = std::sync::Arc::new(Charset::read(conn, collation)?);
            maps.charsets.insert(collation, read);
        }
        maps.at_open = at_open;
        Ok(maps)
    }

    /// What is read from here on was written after the open: a table may have been altered since.
    pub(super) fn pass_the_open(&mut self) {
        self.past_the_open = true;
    }

    /// Forgets what the open read of `configured` when its `columns`, read since, hold bytes where it saw text or text where it saw bytes: the table was altered in between, and is asked about again.
    pub(super) fn compare_with_read(
        &mut self,
        configured: &str,
        columns: &[crate::types::TypeMapping],
    ) {
        if seeded!("mysql-cdc-open-answer-not-compared", true, false) {
            return;
        }
        let configured = [configured.to_string()];
        self.at_open.retain(|(schema, table), held| {
            let agrees = |column: &crate::types::TypeMapping| {
                held.get(&column.column_name)
                    .is_none_or(|now| now.agrees_with(&column.rivet_type))
            };
            !undecodable_event_is_ours(Some((schema, table)), &configured)
                || columns.iter().all(agrees)
        });
    }

    /// What the open read of `named` says of the columns of a table map, `foreign` by position and written as `names`; `None` when one of them was altered since.
    fn known_at_open(
        &self,
        named: &(String, String),
        foreign: &[(usize, u16)],
        names: &[String],
    ) -> Option<&HashMap<String, HeldNow>> {
        let held = self.at_open.get(named)?;
        let as_written = |(at, written): &(usize, u16)| {
            held_since(*written, names.get(*at).and_then(|n| held.get(n)).copied())
        };
        (!self.past_the_open || foreign.iter().all(as_written)).then_some(held)
    }

    /// Keeps `tme` for the rows that follow under its id, with the character sets they read by.
    pub(super) fn keep(
        &mut self,
        tme: TableMapEvent<'static>,
        configured: &[String],
        dial: &Dial,
    ) -> Result<()> {
        self.note_foreign_text(&tme, configured, dial)?;
        let map = (
            tme.table_id(),
            cached_table_map(tme, &self.charsets, self.utc),
        );
        self.by_id.extend([map]);
        Ok(())
    }

    /// Keeps the character sets `tme`'s text and labels read by, when the table is captured.
    pub(super) fn note_foreign_text(
        &mut self,
        tme: &TableMapEvent<'_>,
        configured: &[String],
        dial: &Dial,
    ) -> Result<()> {
        let id = tme.table_id();
        self.foreign_text.remove(&id);
        let (schema, table) = (tme.database_name(), tme.table_name());
        if !undecodable_event_is_ours(Some((&schema, &table)), configured) {
            return Ok(());
        }
        let names = table_map_labels::column_names(tme).unwrap_or_default();
        if seeded!("mysql-cdc-question-connection-per-table", true, false) {
            self.asked_on = None;
            self.at_open.clear();
        }
        if !seeded!("mysql-cdc-foreign-label-from-the-catalog", true, false) {
            for collation in table_map_labels::foreign_label_collations(tme, &names) {
                self.charset(dial, collation)?;
            }
        }
        let foreign = foreign_collations(tme);
        let Some((last, _)) = foreign.last() else {
            return Ok(());
        };
        if seeded!("mysql-cdc-column-charset-unread", true, false) {
            return Ok(());
        }
        if !self.held_now.contains_key(&id) {
            let named = (schema.to_string(), table.to_string());
            let now = match self.known_at_open(&named, &foreign, &names) {
                Some(held) => held.clone(),
                None => held_now(dial.question(&mut self.asked_on)?, &schema, &table)?,
            };
            self.held_now.insert(id, now);
        }
        let mut columns = vec![None; last + 1];
        for (at, written) in foreign {
            let held = self.held_now.get(&id);
            let now = names.get(at).and_then(|n| held?.get(n)).copied();
            if let Some(collation) = read_by(written, now) {
                let charset = self.charset(dial, collation)?;
                *columns.get_mut(at).ok_or_else(|| {
                    crate::error::coded(
                        crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                        format!(
                            "column {at} of `{schema}`.`{table}` stands after the last text column"
                        ),
                    )
                })? = Some(charset);
            }
        }
        if columns.iter().any(Option::is_some) {
            self.foreign_text.insert(id, columns.into());
        }
        Ok(())
    }

    /// The character set of `collation`, read from the server when it is met for the first time.
    fn charset(&mut self, dial: &Dial, collation: u16) -> Result<std::sync::Arc<Charset>> {
        if let Some(known) = self.charsets.get(&collation) {
            return Ok(known.clone());
        }
        let read = std::sync::Arc::new(Charset::read(
            dial.question(&mut self.asked_on)?,
            collation,
        )?);
        self.charsets.insert(collation, read.clone());
        Ok(read)
    }
}

/// The captured table an open transaction changed first, `first` when it is known already.
pub(super) fn first_captured(
    first: Option<(String, String)>,
    schema: &str,
    table: &str,
    configured: &[String],
) -> Option<(String, String)> {
    first.or_else(|| {
        undecodable_event_is_ours(Some((schema, table)), configured)
            .then(|| (schema.to_string(), table.to_string()))
    })
}

/// One rendered row image: its values and the positions no decoder read.
pub(super) type RenderedImage = Option<(Vec<RivetValue>, Vec<usize>)>;

/// The positions no decoder read in a row whose images hold all `arity` columns; a row with an image that lacks columns is refused as such where its table is captured.
pub(super) fn unread_cells(images: [&RenderedImage; 2], arity: usize) -> Vec<usize> {
    let images = images.into_iter().flatten();
    if images.clone().any(|(values, _)| values.len() != arity) {
        return Vec::new();
    }
    images.flat_map(|(_, unread)| unread.clone()).collect()
}

/// Refuses a row image that lacks columns of its table.
pub(super) fn refuse_partial_images(
    images: &[RenderedImage; 2],
    full_arity: usize,
    (schema, table): (&str, &str),
) -> Result<()> {
    for image in images.iter().map(Option::as_ref) {
        if grants::is_partial(full_arity, image) {
            let n = image.map_or(0, |(values, _)| values.len());
            return Err(crate::source::cdc::partial_image_refusal(
                schema, table, n, full_arity,
            ));
        }
    }
    Ok(())
}

/// Turns the text of each column `charsets` names into UTF-8 in the whole images of a row, or refuses the value by its column in `names`; an image that lacks columns is left for its own refusal.
pub(super) fn images_into_utf8(
    images: &mut [RenderedImage; 2],
    charsets: &ColumnCharsets,
    names: &[String],
    (schema, table): (&str, &str),
) -> Result<()> {
    let whole = |(values, _): &&mut (Vec<RivetValue>, Vec<usize>)| values.len() == names.len();
    for (values, _) in images.iter_mut().flatten().filter(whole) {
        into_utf8(values, charsets).map_err(|at| {
            no_text_refusal(schema, table, names.get(at).map_or("", String::as_str))
        })?;
    }
    Ok(())
}

/// The refusal of a value that is no text of its column's character set.
fn no_text_refusal(schema: &str, table: &str, column: &str) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
        format!(
            "mysql cdc: {schema}.{table}: column '{column}' holds bytes that are no text of the column's character set, so they have no UTF-8. \
             Correct the value at the source, then: {}",
            crate::source::cdc::checkpoint_identity::RECOVER
        ),
    )
}

/// The refusal text for a row whose JSON column holds a document rivet cannot read, or None when every column is read.
pub(super) fn unreadable_json_poison(
    undecodable: &[usize],
    image_names: &[String],
    schema: &str,
    table: &str,
) -> Option<String> {
    (!undecodable.is_empty()).then(|| {
        let cols: Vec<String> = undecodable
            .iter()
            .map(|i| {
                image_names
                    .get(*i)
                    .cloned()
                    .unwrap_or_else(|| format!("column {i}"))
            })
            .collect();
        format!(
            "mysql cdc: {schema}.{table}: column(s) [{}] hold a JSON document \
             whose bytes in the binlog rivet cannot read. It refuses rather than \
             writing NULL, which would discard the whole document while every \
             count agrees. A snapshot read takes the document as the server \
             prints it, so: {}",
            cols.join(", "),
            crate::source::cdc::checkpoint_identity::RECOVER
        )
    })
}

/// The stream-time sibling of [`compression_refusal`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UndecodableRows {
    /// Pre-5.6 row format.
    V1,
    Other,
}

fn classify_rows_event(ev: &RowsEventData<'_>) -> UndecodableRows {
    match ev {
        RowsEventData::WriteRowsEventV1(_)
        | RowsEventData::UpdateRowsEventV1(_)
        | RowsEventData::DeleteRowsEventV1(_) => UndecodableRows::V1,
        RowsEventData::WriteRowsEvent(_)
        | RowsEventData::UpdateRowsEvent(_)
        | RowsEventData::PartialUpdateRowsEvent(_)
        | RowsEventData::DeleteRowsEvent(_) => UndecodableRows::Other,
    }
}

/// Refuse a rows event this reader cannot decode, naming WHICH one and what to do.
pub(crate) fn undecodable_rows_refusal_message(kind: UndecodableRows) -> String {
    let (what, cause) = match kind {
        UndecodableRows::V1 => (
            "a v1 rows event",
            "the source writes the pre-5.6 row format — MariaDB emits only v1 rows events. \
             Point rivet at a MySQL replica, or use a MariaDB-native CDC reader",
        ),
        UndecodableRows::Other => (
            "an unrecognised rows event",
            "this reader decodes only the v2 write/update/delete rows events",
        ),
    };
    format!(
        "mysql cdc: encountered {what} in the binlog and this reader cannot decode it. \
         Skipping it would capture NOTHING for those rows while the surrounding \
         transaction commits and the checkpoint advances past them — a silent, \
         unrecoverable loss reported as success. {cause}: the un-acked span is re-read \
         from the checkpoint."
    )
}

pub(super) fn undecodable_rows_event_refusal(ev: &RowsEventData<'_>) -> anyhow::Error {
    anyhow::Error::new(crate::error::CodedError::new(
        crate::error::codes::SOURCE_CDC_PREREQUISITE,
        undecodable_rows_refusal_message(classify_rows_event(ev)),
    ))
}

/// Refuse a captured table's rows event whose TABLE_MAP carries no column names (written under MINIMAL).
pub(super) fn nameless_rows_refusal(
    schema: &str,
    table: &str,
    file: &str,
    log_pos: u64,
) -> anyhow::Error {
    anyhow::Error::new(crate::error::CodedError::new(
        crate::error::codes::SOURCE_CDC_UNDECODABLE,
        format!(
            "mysql cdc: `{schema}`.`{table}`: the rows event ending at binlog position \
             {file}:{log_pos} has a TABLE_MAP with no column names: it was written while the \
             server had binlog_row_metadata = MINIMAL, and the events keep the setting in force \
             when they were WRITTEN. rivet never maps values by position, which puts them under \
             the wrong names after a column reorder or ALTER. Make sure the server now has \
             `binlog_row_metadata = FULL` (`SET PERSIST binlog_row_metadata = FULL;`), then: {}",
            crate::source::cdc::checkpoint_identity::RECOVER
        ),
    ))
}

pub(super) fn compressed_payload_refusal() -> anyhow::Error {
    anyhow::Error::new(crate::error::CodedError::new(
        crate::error::codes::SOURCE_CDC_PREREQUISITE,
        "mysql cdc: encountered a Transaction_payload_event in the binlog — the source has \
         binlog_transaction_compression enabled (turned on after this run opened, or a compressed \
         span already in the binlog written while it was on), and this reader cannot expand it. \
         Skipping it would capture NOTHING for that transaction while the checkpoint advanced past \
         it — a silent data loss. Turn compression off for the replica rivet reads \
         (SET GLOBAL binlog_transaction_compression = OFF; and remove it from my.cnf), then \
         re-run: the un-acked span is re-read from the checkpoint.",
    ))
}

/// The column `names` at the positions `keep`.
fn project_names(names: &[String], keep: &[usize]) -> Result<std::sync::Arc<[String]>> {
    keep.iter()
        .map(|&i| names.get(i).cloned())
        .collect::<Option<_>>()
        .ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                format!(
                    "positions {keep:?} were kept of a row of {} columns",
                    names.len()
                ),
            )
        })
}

/// The change a rows event writes, or the event back when this reader cannot decode it.
pub(super) fn rows_operation<'e, 'a>(
    re: &'e RowsEventData<'a>,
) -> std::result::Result<ChangeOp, &'e RowsEventData<'a>> {
    match re {
        RowsEventData::WriteRowsEvent(_) => Ok(ChangeOp::Insert),
        RowsEventData::UpdateRowsEvent(_) | RowsEventData::PartialUpdateRowsEvent(_) => {
            Ok(ChangeOp::Update)
        }
        RowsEventData::DeleteRowsEvent(_) => Ok(ChangeOp::Delete),
        undecoded @ (RowsEventData::WriteRowsEventV1(_)
        | RowsEventData::UpdateRowsEventV1(_)
        | RowsEventData::DeleteRowsEventV1(_)) => Err(undecoded),
    }
}

#[cfg(test)]
mod tests {
    use crate::mysql::cdc;
    use crate::mysql::cdc::rows_event::{
        UndecodableRows, compressed_payload_refusal, first_captured, images_into_utf8, kept_of,
        nameless_rows_refusal, project_names, refuse_partial_images,
        undecodable_rows_refusal_message, unread_cells, unreadable_json_poison,
    };
    use crate::mysql::column_charset::{Charset, ColumnCharsets};
    use crate::source::cdc::value::RivetValue;
    use std::collections::HashMap;

    /// An image with fewer values than its table has columns is refused, whichever of the two it is.
    #[test]
    fn a_row_image_that_lacks_a_column_is_refused() {
        let image = |n: usize| Some((vec![RivetValue::Null; n], Vec::new()));
        let refused = |images| refuse_partial_images(&images, 2, ("s", "t")).is_err();
        assert!(!refused([None, image(2)]));
        assert!(refused([image(1), image(2)]));
        assert!(refused([None, image(1)]));
        let unread = Some((vec![RivetValue::Null, RivetValue::Null], vec![1]));
        assert_eq!(unread_cells([&image(2), &unread], 2), [1]);
        assert_eq!(unread_cells([&unread, &None], 2), [1]);
        assert!(unread_cells([&unread, &unread], 3).is_empty());
        assert!(unread_cells([&image(1), &unread], 2).is_empty());
    }

    /// A whole image reads by its columns' character sets and a bad value is refused by its column; an image that lacks columns is left as it is.
    #[test]
    fn only_a_whole_image_is_turned_into_utf8() {
        let latin1 = Charset::Table(HashMap::from([(vec![0xE9], "\u{e9}".to_string())]));
        let charsets: ColumnCharsets = vec![None, Some(std::sync::Arc::new(latin1))].into();
        let names = ["id", "v"].map(str::to_string);
        let bytes = |b: &[u8]| RivetValue::Bytes(b.to_vec());
        let read = |values: &[RivetValue]| {
            let mut images = [None, Some((values.to_vec(), Vec::new()))];
            images_into_utf8(&mut images, &charsets, &names, ("s", "t"))
                .map(|()| images[1].take().unwrap().0)
        };
        let whole = read(&[RivetValue::Int(1), bytes(b"\xe9")]).unwrap();
        assert_eq!(whole[1], bytes("\u{e9}".as_bytes()));
        let partial = [bytes(b"\xe9")];
        assert_eq!(read(&partial).unwrap(), partial);
        let refused = read(&[RivetValue::Int(1), bytes(b"\xfe")]).unwrap_err();
        assert!(refused.to_string().contains("s.t: column 'v'"), "{refused}");
    }

    /// The words of the tx-buffer refusal, the spill lines and the spill file, which live tests and the soak parse.
    #[test]
    fn a_projection_keeps_the_entries_at_its_positions() {
        let all: std::sync::Arc<[String]> = vec!["a".to_string(), "b".into(), "c".into()].into();
        let both = Some(all.clone());
        assert_eq!(
            kept_of(all.clone(), both.clone(), None).unwrap(),
            (all.clone(), both.clone())
        );
        let (names, types) = kept_of(all.clone(), both, Some(&[0, 2])).unwrap();
        assert_eq!(names[..], ["a", "c"]);
        assert_eq!(types.unwrap()[..], ["a", "c"]);
        let refused = kept_of(all, None, Some(&[0, 3])).unwrap_err();
        assert_eq!(
            crate::error::code_of(&refused),
            Some(crate::error::codes::INTERNAL_SOURCE_INVARIANT)
        );
    }

    #[test]
    fn an_unreadable_json_document_is_refused_naming_the_table_and_every_undecodable_column() {
        let names = vec!["id".to_string(), "doc".to_string()];
        assert_eq!(unreadable_json_poison(&[], &names, "shop", "orders"), None);
        let text = unreadable_json_poison(&[1, 7], &names, "shop", "orders").unwrap();
        assert!(
            text.starts_with(
                "mysql cdc: shop.orders: column(s) [doc, column 7] hold a JSON document whose bytes in the binlog rivet cannot read"
            ),
            "{text}"
        );
        assert!(
            text.ends_with(crate::source::cdc::checkpoint_identity::RECOVER),
            "{text}"
        );
    }

    /// A nameless rows event is refused as UNDECODABLE, naming the table and the binlog position.
    #[test]
    fn a_nameless_rows_event_refusal_names_table_position_and_code() {
        let err = nameless_rows_refusal("shop", "orders", "binlog.000007", 4321);
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_SOURCE_CDC_UNDECODABLE")
        );
        let text = err.to_string();
        assert!(text.contains("`shop`.`orders`"), "{text}");
        assert!(text.contains("binlog.000007:4321"), "{text}");
        assert!(text.contains("binlog_row_metadata = MINIMAL"), "{text}");
        assert!(
            text.contains("`SET PERSIST binlog_row_metadata = FULL;`"),
            "{text}"
        );
    }

    /// The refusal of an XA branch names the first captured table it changed, and nothing for a branch of other tables.
    #[test]
    fn an_open_transaction_remembers_the_first_captured_table_it_changed() {
        let cfg = ["orders".to_string(), "users".to_string()];
        let pair = |t: &str| Some(("rivet".to_string(), t.to_string()));
        assert_eq!(first_captured(None, "rivet", "audit", &cfg), None);
        assert_eq!(
            first_captured(None, "rivet", "orders", &cfg),
            pair("orders")
        );
        let first = pair("orders");
        assert_eq!(
            first_captured(first, "rivet", "users", &cfg),
            pair("orders")
        );
        assert_eq!(
            first_captured(pair("orders"), "rivet", "audit", &cfg),
            pair("orders")
        );
    }

    #[test]
    fn an_undecodable_rows_event_refusal_names_the_cause_and_the_way_out() {
        let v1 = undecodable_rows_refusal_message(UndecodableRows::V1);
        assert!(v1.contains("v1 rows event"), "must name the variant: {v1}");
        assert!(v1.contains("MariaDB"), "must name who emits it: {v1}");

        for msg in [
            &v1,
            &undecodable_rows_refusal_message(UndecodableRows::Other),
        ] {
            assert!(
                msg.contains("re-read"),
                "must say the un-acked span is re-read — an operator who believes the data \
                 is already gone has no reason to fix the source and re-run: {msg}"
            );
            assert!(
                msg.contains("checkpoint advances"),
                "must say WHY silence was unacceptable: the surrounding transaction \
                 commits and the checkpoint moves past the dropped rows: {msg}"
            );
        }
    }

    /// #200-2: the open-time guard is not the whole story.
    #[test]
    fn compressed_payload_refusal_names_the_setting_and_the_harm() {
        let msg = compressed_payload_refusal().to_string();
        assert!(
            msg.contains("Transaction_payload_event")
                && msg.contains("binlog_transaction_compression")
                && msg.contains("capture NOTHING"),
            "the stream-time refusal must name the event, the setting, and the harm: {msg}"
        );
    }

    /// Names are cut to the kept positions in order, and a position past the row is refused with a code.
    #[test]
    fn names_follow_the_kept_positions_and_a_position_past_the_row_is_refused() {
        let names = ["id", "secret", "note"].map(str::to_string);
        assert_eq!(*project_names(&names, &[0, 2]).unwrap(), ["id", "note"]);
        let err = project_names(&names, &[0, 3]).unwrap_err();
        assert_eq!(
            crate::error::code_of(&err),
            Some(crate::error::codes::INTERNAL_SOURCE_INVARIANT)
        );
    }

    /// What the open read answers without another connection for a table map written before it, and for one written after as long as its columns are written as they were.
    #[test]
    fn a_table_map_the_open_knows_asks_nothing_more() {
        use crate::mysql::table_map_labels::tests::{table_map, tlv};
        let url = crate::mysql::fake_server::scripted(&[(
            "c.COLUMN_NAME",
            Ok(&["db", "t", "c", "blob", "63"]),
        )]);
        let nowhere = cdc::Dial::of("mysql://root@127.0.0.1:1/db", None);
        let of = [("db".to_string(), "t".to_string())];
        for (past, name, noted) in [
            (false, b'c', true),
            (true, b'c', true),
            (false, b'd', true),
            (true, b'd', false),
        ] {
            let mut conn = crate::mysql::dial_conn(&url, None).unwrap();
            let mut maps = cdc::TableMaps::asked_at_open(&mut conn, &of, true).unwrap();
            if past {
                maps.pass_the_open();
            }
            let blob = table_map("v", [tlv(2, vec![63]), tlv(4, vec![1, name])].concat());
            let told = maps.note_foreign_text(&blob, &["db.t".to_string()], &nowhere);
            assert_eq!(told.is_ok(), noted, "past the open {past}, column {name}");
        }
    }

    /// An open answer stands while the columns read since hold bytes or text as it does, and is forgotten for the one table they contradict.
    #[test]
    fn an_open_answer_the_read_columns_contradict_is_forgotten() {
        use crate::mysql::column_charset::HeldNow;
        use crate::types::{RivetType, SourceColumn, TypeMapping};
        let named = |table: &str| ("db".to_string(), table.to_string());
        for (held, read, stands) in [
            (HeldNow::Bytes, RivetType::Binary, true),
            (HeldNow::Bytes, RivetType::Uuid, true),
            (HeldNow::Bytes, RivetType::String, false),
            (HeldNow::Bytes, RivetType::Text, false),
            (HeldNow::Text(8), RivetType::String, true),
            (HeldNow::Text(8), RivetType::Enum, true),
            (HeldNow::Text(8), RivetType::Binary, false),
        ] {
            let mut maps = cdc::TableMaps::new(true);
            for table in ["t", "other"] {
                let columns = [("c".to_string(), held)].into();
                maps.at_open.insert(named(table), columns);
            }
            let columns = [("id", RivetType::Int64), ("c", read.clone())].map(|(name, ty)| {
                TypeMapping::from_source(&SourceColumn::simple(name, "x", true), ty)
            });
            maps.compare_with_read("db.t", &columns);
            let kept = [named("t"), named("other")].map(|t| maps.at_open.contains_key(&t));
            assert_eq!(kept, [stands, true], "{held:?} read as {read:?}");
        }
    }

    /// The questions about every table map are asked on one connection, opened again only once the server has closed it.
    #[test]
    fn the_questions_about_table_maps_share_one_connection_reopened_when_the_server_closed_it() {
        use crate::mysql::fake_server::{HANGS_UP, scripted};
        use crate::mysql::table_map_labels::tests::{table_map, tlv};
        use mysql::prelude::Queryable as _;
        let url = scripted(&[
            ("PROXYSQL", Err(1064)),
            ("c.COLUMN_NAME", Err(1142)),
            ("hang up", Err(HANGS_UP)),
        ]);
        let (server, nowhere) = (
            cdc::Dial::of(&url, None),
            cdc::Dial::of("mysql://root@127.0.0.1:1/db", None),
        );
        let mut maps = cdc::TableMaps::new(true);
        let mut answer = |dial: &cdc::Dial| {
            let blob = table_map("v", [tlv(2, vec![63]), tlv(4, vec![1, b'c'])].concat());
            let refused = maps.note_foreign_text(&blob, &["db.t".to_string()], dial);
            format!("{:#}", refused.unwrap_err())
        };
        for dial in [&server, &nowhere] {
            let said = answer(dial);
            assert!(said.contains("needs the REPLICATION CLIENT"), "{said}");
        }
        drop(maps);
        let mut kept = None;
        let asked = server.question(&mut kept).unwrap().query_drop("hang up");
        assert!(asked.is_err(), "the server closed the connection");
        let reopened = server.question(&mut kept).unwrap();
        assert!(reopened.ping().is_ok(), "a new connection");
    }
}
