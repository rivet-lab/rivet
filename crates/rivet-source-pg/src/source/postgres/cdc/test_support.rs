//! Lines, types and a server the tests of the change stream share.

use crate::source::cdc::row_log::RowLog;
use crate::source::cdc::tx_buffer::Committed;
use crate::source::cdc::value::RivetValue;
use crate::source::postgres::cdc::peek::Peek;
use crate::source::postgres::cdc::spill::encode_wire_row;
use crate::source::postgres::cdc::types::{ColumnNow, ReachedType, TypeKnowledge, absorb_types};
use crate::source::postgres::cdc::window::Window;
use crate::source::postgres::cdc::{PgChangeStream, Scope, SlotReads, TX_TERMS, TextCells};
use crate::source::postgres::pgoutput_stream::Wire;
use crate::source::postgres::td_line;
use postgres::Client;

pub(super) const CONN: &str = "postgresql://rivet:rivet@127.0.0.1:5434/rivet";

pub(super) fn reached(
    oid: u32,
    label: &str,
    base: Option<&str>,
    elem: Option<&str>,
) -> ReachedType {
    ReachedType {
        oid,
        label: label.to_string(),
        base: base.map(String::from),
        elem_typtype: elem.map(String::from),
    }
}

pub(super) fn absorbed(types: Vec<ReachedType>) -> TypeKnowledge {
    let mut k = TypeKnowledge::default();
    absorb_types(&mut k.domains, &mut k.known, &mut k.decided, types);
    k
}

pub(super) fn tokenized(line: &str) -> td_line::Line<'_> {
    td_line::tokenize(line).expect("a line")
}

pub(super) fn column(label: &str, list: bool, text: bool) -> Option<ColumnNow> {
    Some(ColumnNow {
        label: label.to_string(),
        base: label.to_string(),
        list,
        text,
        text_elems: false,
        settled: false,
    })
}

pub(super) fn row(cells: &[Option<&str>]) -> Vec<Option<String>> {
    cells.iter().map(|c| c.map(str::to_string)).collect()
}

pub(super) fn text_list(items: &[&str]) -> RivetValue {
    RivetValue::Array(
        items
            .iter()
            .map(|i| RivetValue::Bytes(i.as_bytes().to_vec()))
            .collect(),
    )
}

/// A stream over `client` on a slot it never opened.
pub(in crate::source::postgres) fn stream_on(client: Client) -> PgChangeStream {
    PgChangeStream {
        client,
        wire: Some(Wire::TestDecoding),
        slot: SlotReads {
            name: "s".into(),
            checkpoint: None,
            position: None,
            batch_limit: 10,
        },
        scope: Scope::default(),
        window: Window::default(),
        cells: TextCells::default(),
        spill_dir: None,
        peek: None,
        held: Committed::default(),
        truncated: None,
    }
}

/// The peek that gave `rows` when asked for `limit` of them after the commit `before`.
pub(in crate::source::postgres) fn peek_of<T>(
    rows: Vec<(String, Vec<u8>)>,
    limit: i32,
    before: u64,
) -> Peek<T> {
    let mut log = RowLog::new(&TX_TERMS, None);
    for (lsn, payload) in rows {
        log.push(encode_wire_row(&lsn, &payload)).unwrap();
    }
    Peek::of(log.close().unwrap(), limit, before)
}
