//! Lines, types and a server the tests of the change stream share.

use crate::source::cdc::value::RivetValue;
use crate::source::postgres::cdc::types::{ColumnNow, ReachedType, TypeKnowledge, absorb_types};
use crate::source::postgres::td_line;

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
