//! What a binlog TABLE_MAP says of the columns as they stood at the write: names, types, ENUM and SET labels.

use std::sync::Arc;

use mysql::binlog::events::{OptionalMetaExtractor, OptionalMetadataField, TableMapEvent};
use mysql::consts::ColumnType;

use super::folded_name::Spelling;
use crate::source::cdc::value::WireLabels;

/// One ENUM or SET column as its table map describes it.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct EnumSetColumn {
    pub name: String,
    pub charset: Option<u16>,
    pub labels: Option<Vec<Vec<u8>>>,
}

/// The labels of the columns whose table map spells them in UTF-8 or ASCII, and the UTF-8 columns whose table map has none; another column is read by the catalog's labels.
pub(super) fn readable_columns(columns: Vec<EnumSetColumn>) -> Vec<WireLabels> {
    columns
        .into_iter()
        .filter_map(|c| {
            let utf8 = c.charset.is_none_or(|id| {
                matches!(
                    Spelling::of_collation(Some(id)),
                    Spelling::Utf8 | Spelling::Unknown
                )
            });
            let Some(raw) = c.labels else {
                return utf8.then_some(WireLabels {
                    column: c.name,
                    labels: None,
                });
            };
            let ascii = |b: &u8| b.is_ascii() && *b != 0;
            if !utf8 && !raw.iter().all(|l| l.iter().all(ascii)) {
                return None;
            }
            let labels = raw
                .into_iter()
                .map(|b| String::from_utf8(b).ok())
                .collect::<Option<Vec<String>>>()?;
            if seeded!("mysql-cdc-enum-label-from-the-catalog", true, false)
                && labels
                    .iter()
                    .all(|l| l.chars().all(|ch| u16::try_from(u32::from(ch)).is_ok()))
            {
                return None;
            }
            Some(WireLabels {
                column: c.name,
                labels: Some(labels),
            })
        })
        .collect()
}

/// The labels of `tme`'s ENUM and SET columns, named by `names`.
pub(super) fn of(tme: &TableMapEvent<'_>, names: &[String]) -> Option<Arc<[WireLabels]>> {
    let kinds: Vec<(usize, bool)> = (0..names.len())
        .filter_map(|i| match tme.get_column_type(i) {
            Ok(Some(t)) if t.is_enum_or_set_type() => Some((i, t.is_set_type())),
            Ok(_) | Err(_) => None,
        })
        .collect();
    if kinds.is_empty() {
        return None;
    }
    let (mut enums, mut sets) = (None, None);
    for field in tme.iter_optional_meta() {
        match field {
            Ok(OptionalMetadataField::EnumStrValue(v)) => {
                enums = v
                    .iter_values()
                    .map(|e| e.map(|e| e.values().iter().map(|l| l.value_raw().to_vec()).collect()))
                    .collect::<std::io::Result<Vec<Vec<Vec<u8>>>>>()
                    .ok();
            }
            Ok(OptionalMetadataField::SetStrValue(v)) => {
                sets = v
                    .iter_values()
                    .map(|e| e.map(|e| e.values().iter().map(|l| l.value_raw().to_vec()).collect()))
                    .collect::<std::io::Result<Vec<Vec<Vec<u8>>>>>()
                    .ok();
            }
            _ => {}
        }
    }
    let charsets: Vec<Option<u16>> = OptionalMetaExtractor::new(tme.iter_optional_meta())
        .map(|x| {
            x.iter_enum_and_set_charset()
                .take(kinds.len())
                .map(|c| c.ok())
                .collect()
        })
        .unwrap_or_default();
    let (mut next_enum, mut next_set) = (0, 0);
    let columns = kinds
        .iter()
        .enumerate()
        .map(|(k, &(i, set))| {
            let (list, n) = if set {
                (&sets, &mut next_set)
            } else {
                (&enums, &mut next_enum)
            };
            let labels = list.as_ref().and_then(|l| l.get(*n)).cloned();
            *n += 1;
            EnumSetColumn {
                name: names[i].clone(),
                charset: charsets.get(k).copied().flatten(),
                labels,
            }
        })
        .collect();
    let readable = readable_columns(columns);
    (!readable.is_empty()).then(|| readable.into())
}

/// The type of each of `tme`'s `n` columns as the catalog spells it, as far as a cell's encoding depends on it.
pub(super) fn types(tme: &TableMapEvent<'_>, n: usize) -> Arc<[String]> {
    let meta = OptionalMetaExtractor::new(tme.iter_optional_meta()).ok();
    let mut unsigned = meta.iter().flat_map(|m| m.iter_signedness());
    let mut charsets = meta.iter().flat_map(|m| m.iter_charset());
    (0..n)
        .map(|i| {
            let Ok(Some(ty)) = tme.get_column_type(i) else {
                return String::new();
            };
            let unsigned = ty.is_numeric_type() && unsigned.next().unwrap_or(false);
            let binary = ty.is_character_type()
                && charsets
                    .next()
                    .and_then(Result::ok)
                    .is_some_and(|c| c == BINARY_COLLATION);
            let native = wire_type_name(ty, tme.get_column_metadata(i).unwrap_or_default(), binary);
            if unsigned && ty != ColumnType::MYSQL_TYPE_YEAR {
                format!("{native} unsigned")
            } else {
                native
            }
        })
        .collect()
}

/// The collation id of the `binary` character set.
const BINARY_COLLATION: u16 = 63;

/// The catalog's spelling of a table map column type.
fn wire_type_name(ty: ColumnType, meta: &[u8], binary: bool) -> String {
    use ColumnType as T;
    let at = |i: usize| meta.get(i).copied().map_or(0, u32::from);
    match ty {
        T::MYSQL_TYPE_TINY => "tinyint".into(),
        T::MYSQL_TYPE_SHORT => "smallint".into(),
        T::MYSQL_TYPE_INT24 => "mediumint".into(),
        T::MYSQL_TYPE_LONG => "int".into(),
        T::MYSQL_TYPE_LONGLONG => "bigint".into(),
        T::MYSQL_TYPE_FLOAT => "float".into(),
        T::MYSQL_TYPE_DOUBLE => "double".into(),
        T::MYSQL_TYPE_NEWDECIMAL => format!("decimal({},{})", at(0), at(1)),
        T::MYSQL_TYPE_YEAR => "year".into(),
        T::MYSQL_TYPE_TIMESTAMP | T::MYSQL_TYPE_TIMESTAMP2 => "timestamp".into(),
        T::MYSQL_TYPE_DATE | T::MYSQL_TYPE_NEWDATE => "date".into(),
        T::MYSQL_TYPE_DATETIME | T::MYSQL_TYPE_DATETIME2 => "datetime".into(),
        T::MYSQL_TYPE_TIME | T::MYSQL_TYPE_TIME2 => "time".into(),
        T::MYSQL_TYPE_BIT => format!("bit({})", at(1) * 8 + at(0)),
        T::MYSQL_TYPE_ENUM => "enum()".into(),
        T::MYSQL_TYPE_SET => "set()".into(),
        T::MYSQL_TYPE_GEOMETRY => "geometry".into(),
        T::MYSQL_TYPE_JSON => "json".into(),
        T::MYSQL_TYPE_STRING if binary => format!("binary({})", at(1)),
        T::MYSQL_TYPE_STRING => "char".into(),
        T::MYSQL_TYPE_VARCHAR | T::MYSQL_TYPE_VAR_STRING if binary => "varbinary".into(),
        T::MYSQL_TYPE_VARCHAR | T::MYSQL_TYPE_VAR_STRING => "varchar".into(),
        T::MYSQL_TYPE_BLOB if binary => "blob".into(),
        T::MYSQL_TYPE_BLOB => "text".into(),
        T::MYSQL_TYPE_DECIMAL
        | T::MYSQL_TYPE_NULL
        | T::MYSQL_TYPE_TYPED_ARRAY
        | T::MYSQL_TYPE_VECTOR
        | T::MYSQL_TYPE_UNKNOWN
        | T::MYSQL_TYPE_TINY_BLOB
        | T::MYSQL_TYPE_MEDIUM_BLOB
        | T::MYSQL_TYPE_LONG_BLOB => format!("{ty:?}"),
    }
}

/// The column names the table map's optional metadata carries, when the server sent them.
pub(super) fn column_names(tme: &TableMapEvent<'_>) -> Option<Arc<[String]>> {
    tme.iter_optional_meta().find_map(|f| match f {
        Ok(OptionalMetadataField::ColumnName(names)) => Some(
            names
                .iter_names()
                .filter_map(|n| n.ok())
                .map(|n| String::from_utf8_lossy(n.name_raw()).into_owned())
                .collect(),
        ),
        Ok(_) | Err(_) => None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use mysql_common::binlog::BinlogCtx;
    use mysql_common::binlog::consts::{BinlogVersion, EventType};
    use mysql_common::binlog::events::FormatDescriptionEvent;
    use mysql_common::io::ParseBuf;
    use mysql_common::proto::MyDeserialize;

    const GRIN: &str = "\u{1F600}";

    fn col(name: &str, charset: Option<u16>, labels: Option<&[&str]>) -> EnumSetColumn {
        EnumSetColumn {
            name: name.into(),
            charset,
            labels: labels.map(|l| l.iter().map(|s| s.as_bytes().to_vec()).collect()),
        }
    }

    fn wire(column: &str, labels: Option<&[&str]>) -> WireLabels {
        WireLabels {
            column: column.into(),
            labels: labels.map(|l| l.iter().map(|s| s.to_string()).collect()),
        }
    }

    #[test]
    fn a_column_whose_labels_read_as_utf8_or_ascii_is_listed() {
        let got = readable_columns(vec![
            col("bmp", Some(255), Some(&["a", "\u{43f}", "\u{20ac}"])),
            col("grin", Some(255), Some(&["a", GRIN])),
            col("bare", None, Some(&["x", GRIN])),
            col("unlisted", Some(45), None),
            col("latin1", Some(8), Some(&[GRIN])),
            col("latin1_ascii", Some(8), Some(&["on", "off"])),
            col("latin1_unlisted", Some(8), None),
            col("utf16_ascii", Some(54), Some(&["\0a"])),
            col("gbk", Some(28), Some(&[GRIN])),
        ]);
        assert_eq!(
            got,
            vec![
                wire("bmp", Some(&["a", "\u{43f}", "\u{20ac}"])),
                wire("grin", Some(&["a", GRIN])),
                wire("bare", Some(&["x", GRIN])),
                wire("unlisted", None),
                wire("latin1_ascii", Some(&["on", "off"])),
            ]
        );
        let bad = readable_columns(vec![EnumSetColumn {
            name: "bad".into(),
            charset: Some(255),
            labels: Some(vec![vec![0xE9], GRIN.as_bytes().to_vec()]),
        }]);
        assert_eq!(bad, Vec::<WireLabels>::new());
    }

    #[test]
    fn a_label_on_either_side_of_the_basic_multilingual_plane_edge_is_listed() {
        let edge = "\u{FFFF}";
        let past = "\u{10000}";
        let got = readable_columns(vec![
            col("edge", Some(255), Some(&[edge])),
            col("past", Some(255), Some(&[past])),
        ]);
        assert_eq!(
            got,
            vec![wire("edge", Some(&[edge])), wire("past", Some(&[past]))]
        );
    }

    fn lenenc(n: usize) -> Vec<u8> {
        assert!(n < 251);
        vec![u8::try_from(n).unwrap()]
    }

    fn tlv(ty: u8, value: Vec<u8>) -> Vec<u8> {
        [vec![ty], lenenc(value.len()), value].concat()
    }

    fn strings(per_column: &[&[&str]]) -> Vec<u8> {
        per_column
            .iter()
            .flat_map(|labels| {
                let mut out = lenenc(labels.len());
                for l in *labels {
                    out.extend(lenenc(l.len()));
                    out.extend(l.as_bytes());
                }
                out
            })
            .collect()
    }

    /// A table map of `kinds` (`'e'` ENUM, `'s'` SET, `'i'` INT, `'y'` YEAR, `'v'` VARCHAR, `'b'` BLOB) with the optional metadata `optional`.
    fn table_map(kinds: &str, optional: Vec<u8>) -> TableMapEvent<'static> {
        let mut types = Vec::new();
        let mut meta = Vec::new();
        for k in kinds.chars() {
            match k {
                'i' => types.push(3),
                'y' => types.push(13),
                'v' => {
                    types.push(15);
                    meta.extend([8, 0]);
                }
                'b' => {
                    types.push(252);
                    meta.push(2);
                }
                'e' => {
                    types.push(254);
                    meta.extend([247, 1]);
                }
                's' => {
                    types.push(254);
                    meta.extend([248, 1]);
                }
                other => panic!("{other}"),
            }
        }
        let mut raw = vec![7, 0, 0, 0, 0, 0, 0, 0];
        raw.extend([2, b'd', b'b', 0, 1, b't', 0]);
        raw.extend(lenenc(types.len()));
        raw.extend(&types);
        raw.extend(lenenc(meta.len()));
        raw.extend(&meta);
        raw.extend(vec![0u8; types.len().div_ceil(8)]);
        raw.extend(optional);
        let fde = FormatDescriptionEvent::new(BinlogVersion::Version4);
        let ctx = BinlogCtx::new(
            raw.len(),
            &fde,
            crate::mysql::fake_server::event_type_byte(EventType::TABLE_MAP_EVENT),
        );
        TableMapEvent::deserialize(ctx, &mut ParseBuf(&raw))
            .expect("a table map")
            .into_owned()
    }

    fn names(n: &[&str]) -> Vec<String> {
        n.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn a_table_map_lists_the_labels_of_every_enum_and_set_column() {
        let optional = [
            tlv(6, strings(&[&["a", "b"], &["c", GRIN], &["m"]])),
            tlv(5, strings(&[&["x", GRIN], &["p", "q"]])),
            tlv(10, vec![255]),
        ]
        .concat();
        let tme = table_map("iesese", optional);
        let got = of(&tme, &names(&["id", "e1", "s1", "e2", "s2", "e3"]));
        assert_eq!(
            got.as_deref(),
            Some(
                &[
                    wire("e1", Some(&["a", "b"])),
                    wire("s1", Some(&["x", GRIN])),
                    wire("e2", Some(&["c", GRIN])),
                    wire("s2", Some(&["p", "q"])),
                    wire("e3", Some(&["m"])),
                ][..]
            )
        );
    }

    #[test]
    fn a_table_map_without_labels_lists_each_utf8_column_as_unlisted() {
        let tme = table_map("ies", tlv(10, vec![255]));
        let got = of(&tme, &names(&["id", "e", "s"]));
        assert_eq!(
            got.as_deref(),
            Some(&[wire("e", None), wire("s", None)][..])
        );
        let latin1 = table_map("ie", tlv(10, vec![8]));
        assert_eq!(of(&latin1, &names(&["id", "e"])), None);
    }

    #[test]
    fn a_column_charset_other_than_utf8_is_left_to_the_catalog() {
        let optional = [
            tlv(6, strings(&[&[GRIN], &[GRIN]])),
            tlv(10, vec![255, 1, 8]),
        ]
        .concat();
        let tme = table_map("ee", optional);
        let got = of(&tme, &names(&["a", "b"]));
        assert_eq!(got.as_deref(), Some(&[wire("a", Some(&[GRIN]))][..]));
    }

    /// A text column is foreign unless its collation is of UTF-8 (45) or ASCII (11), and keeps its place among the table's columns.
    #[test]
    fn a_text_column_that_is_not_utf8_is_named_with_its_collation() {
        let foreign = crate::mysql::column_charset::foreign_collations;
        let tme = table_map("ivvevv", tlv(2, vec![8, 1, 45, 2, 11, 3, 28]));
        assert_eq!(foreign(&tme), [(1, 8), (5, 28)]);
        assert_eq!(foreign(&table_map("ie", tlv(10, vec![8]))), []);
        assert_eq!(foreign(&table_map("iv", Vec::new())), []);
    }

    #[test]
    fn a_table_map_with_no_enum_or_set_column_lists_nothing() {
        let plain = table_map("ii", Vec::new());
        assert_eq!(of(&plain, &names(&["a", "b"])), None);
    }

    #[test]
    fn a_wire_type_is_spelled_as_the_catalog_spells_it() {
        use ColumnType as T;
        for (ty, meta, binary, want) in [
            (T::MYSQL_TYPE_TINY, &[][..], false, "tinyint"),
            (T::MYSQL_TYPE_SHORT, &[], false, "smallint"),
            (T::MYSQL_TYPE_INT24, &[], false, "mediumint"),
            (T::MYSQL_TYPE_LONG, &[], false, "int"),
            (T::MYSQL_TYPE_LONGLONG, &[], false, "bigint"),
            (T::MYSQL_TYPE_FLOAT, &[4], false, "float"),
            (T::MYSQL_TYPE_DOUBLE, &[8], false, "double"),
            (T::MYSQL_TYPE_NEWDECIMAL, &[10, 2], false, "decimal(10,2)"),
            (T::MYSQL_TYPE_YEAR, &[], false, "year"),
            (T::MYSQL_TYPE_TIMESTAMP2, &[6], false, "timestamp"),
            (T::MYSQL_TYPE_DATE, &[], false, "date"),
            (T::MYSQL_TYPE_DATETIME2, &[0], false, "datetime"),
            (T::MYSQL_TYPE_TIME2, &[0], false, "time"),
            (T::MYSQL_TYPE_BIT, &[1, 0], false, "bit(1)"),
            (T::MYSQL_TYPE_BIT, &[3, 2], false, "bit(19)"),
            (T::MYSQL_TYPE_ENUM, &[247, 1], false, "enum()"),
            (T::MYSQL_TYPE_SET, &[248, 1], false, "set()"),
            (T::MYSQL_TYPE_GEOMETRY, &[4], false, "geometry"),
            (T::MYSQL_TYPE_JSON, &[4], false, "json"),
            (T::MYSQL_TYPE_STRING, &[254, 4], true, "binary(4)"),
            (T::MYSQL_TYPE_STRING, &[254, 4], false, "char"),
            (T::MYSQL_TYPE_VARCHAR, &[8, 0], true, "varbinary"),
            (T::MYSQL_TYPE_VARCHAR, &[8, 0], false, "varchar"),
            (T::MYSQL_TYPE_BLOB, &[2], true, "blob"),
            (T::MYSQL_TYPE_BLOB, &[2], false, "text"),
            (T::MYSQL_TYPE_NULL, &[], false, "MYSQL_TYPE_NULL"),
        ] {
            assert_eq!(wire_type_name(ty, meta, binary), want);
        }
    }

    /// The signedness bits count the numeric columns only, the charsets the character ones only, and YEAR is never spelled unsigned.
    #[test]
    fn the_types_of_a_table_map_take_their_sign_and_charset_in_column_order() {
        let tme = table_map(
            "ivyibv",
            [tlv(1, vec![0b1110_0000]), tlv(3, vec![63, 63, 255])].concat(),
        );
        let got = types(&tme, 6);
        assert_eq!(
            got.join(" | "),
            "int unsigned | varbinary | year | int unsigned | blob | varchar"
        );
    }

    #[test]
    fn the_column_names_of_a_table_map_are_read_in_order_and_absent_without_them() {
        let named = table_map("ie", tlv(4, strings(&[&["id", "mood"]])[1..].to_vec()));
        assert_eq!(
            column_names(&named).as_deref(),
            Some(&["id".to_string(), "mood".to_string()][..])
        );
        let unnamed = table_map("ie", tlv(10, vec![255]));
        assert_eq!(column_names(&unnamed), None);
        assert_eq!(column_names(&table_map("i", Vec::new())), None);
    }
}
