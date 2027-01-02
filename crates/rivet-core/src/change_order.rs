//! What a change position's order is, per source engine, as data.

use serde_json::Value as Json;

/// One comparable component of a position.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Val {
    Absent,
    Num(u64),
    Text(String),
}

/// A position as its ordered components; the derived order is the engine's log order.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Key(pub Vec<Val>);

/// How one field of a position is read and ordered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartKind {
    /// A binlog file name, ordered by its numeric suffix.
    BinlogOrdinal,
    /// A JSON unsigned integer.
    Number,
    /// A JSON unsigned integer that an older position may lack; absent ranks below every number.
    Stamp,
    /// A decimal integer written as a JSON string.
    DecimalText,
    /// A PostgreSQL `hi/lo` LSN, two hex halves.
    PgLsn,
    /// Fixed-width hex text, lexical order equals numeric.
    FixedHex,
    /// Variable-length order-preserving text; no integer packing exists.
    KeyString,
}

/// A named field of the position JSON and how it orders.
#[derive(Debug, Clone, Copy)]
pub struct Part {
    pub field: &'static str,
    pub kind: PartKind,
}

/// The SQL dialects that order a log by `ROW_NUMBER` over text expressions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dialect {
    BigQuery,
    Snowflake,
}

/// How a position's JSON shape selects its row.
#[derive(Debug, Clone, Copy)]
enum Sniff {
    Str(&'static str),
    StrWithKey(&'static str, &'static str),
    StrContaining(&'static str, char),
}

/// When the ClickHouse version expression takes this row's arm.
#[derive(Debug, Clone, Copy)]
pub(crate) enum ChWhen {
    HasField(&'static str),
    Contains(&'static str, &'static str),
    Otherwise,
}

/// How a row's parts pack into the 128-bit position half of `__ver`.
#[derive(Debug, Clone, Copy)]
pub(crate) enum ChPack {
    Single(Part),
    Pair(Part, Part),
}

/// An older position shape of a row that has no integer form, refused with its own message.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ChLegacy {
    pub field: &'static str,
    pub refusal: &'static str,
}

/// A row's contribution to the ClickHouse version expression.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ChArm {
    pub when: ChWhen,
    pub pack: ChPack,
    pub legacy: Option<ChLegacy>,
}

/// One engine's position order.
#[derive(Debug)]
pub struct Row {
    /// The engine's name in the CDC load's progress line.
    pub name: &'static str,
    sniff: Sniff,
    pub parts: &'static [Part],
    /// The fields that name the log a position stands in; positions of two logs have no order.
    log: &'static [&'static str],
    pub(crate) clickhouse: Option<ChArm>,
}

const FILE: Part = Part {
    field: "file",
    kind: PartKind::BinlogOrdinal,
};
const POS: Part = Part {
    field: "pos",
    kind: PartKind::Number,
};
const MONGO_CT: Part = Part {
    field: "ct",
    kind: PartKind::Number,
};
const MONGO_ORD: Part = Part {
    field: "ord",
    kind: PartKind::Number,
};
const MONGO_STAMP_CT: Part = Part {
    field: "ct",
    kind: PartKind::Stamp,
};
const MONGO_STAMP_ORD: Part = Part {
    field: "ord",
    kind: PartKind::Stamp,
};
const MONGO_DATA: Part = Part {
    field: "_data",
    kind: PartKind::KeyString,
};
const PG_LSN: Part = Part {
    field: "lsn",
    kind: PartKind::PgLsn,
};
const COMMIT_SCN: Part = Part {
    field: "commit_scn",
    kind: PartKind::DecimalText,
};
const MSSQL_LSN: Part = Part {
    field: "lsn",
    kind: PartKind::FixedHex,
};

/// MySQL `{file, pos}`.
pub const MYSQL: Row = Row {
    name: "MySql",
    sniff: Sniff::StrWithKey("file", "pos"),
    parts: &[FILE, POS],
    log: &["server_uuid"],
    clickhouse: Some(ChArm {
        when: ChWhen::HasField("file"),
        pack: ChPack::Pair(FILE, POS),
        legacy: None,
    }),
};

/// Oracle `{low_water, commit_scn}`, ordered by the commit SCN.
pub const ORACLE: Row = Row {
    name: "Oracle",
    sniff: Sniff::Str("commit_scn"),
    parts: &[COMMIT_SCN],
    log: &["dbid", "resetlogs_change", "con_dbid", "pdb_incarnation"],
    clickhouse: Some(ChArm {
        when: ChWhen::HasField("commit_scn"),
        pack: ChPack::Single(COMMIT_SCN),
        legacy: None,
    }),
};

/// Mongo `{_data, rt, ct, ord}`: every consumer orders by `(ct, ord)`, the warehouse views then by the resume token keystring.
pub const MONGO: Row = Row {
    name: "Mongo",
    sniff: Sniff::Str("_data"),
    parts: &[MONGO_STAMP_CT, MONGO_STAMP_ORD, MONGO_DATA],
    log: &[],
    clickhouse: Some(ChArm {
        when: ChWhen::HasField("ct"),
        pack: ChPack::Pair(MONGO_CT, MONGO_ORD),
        legacy: Some(ChLegacy {
            field: "_data",
            refusal: MONGO_LEGACY_REFUSAL,
        }),
    }),
};

const MONGO_LEGACY_REFUSAL: &str = "rivet: this MongoDB __pos carries no clusterTime (the part was written by a rivet older than the clusterTime stamp), so ClickHouse cannot order it against its neighbours (ADR-0035 CH7)";

/// PostgreSQL `{lsn: "hi/lo"}`.
pub const POSTGRES: Row = Row {
    name: "Postgres",
    sniff: Sniff::StrContaining("lsn", '/'),
    parts: &[PG_LSN],
    log: &[],
    clickhouse: Some(ChArm {
        when: ChWhen::Contains("lsn", "/"),
        pack: ChPack::Single(PG_LSN),
        legacy: None,
    }),
};

/// SQL Server `{lsn: <fixed-width hex>}`.
pub const SQL_SERVER: Row = Row {
    name: "SqlServer",
    sniff: Sniff::Str("lsn"),
    parts: &[MSSQL_LSN],
    log: &[],
    clickhouse: Some(ChArm {
        when: ChWhen::Otherwise,
        pack: ChPack::Single(MSSQL_LSN),
        legacy: None,
    }),
};

/// Every row, in the order a position's shape is matched.
pub(crate) const ROWS: [&Row; 5] = [&MYSQL, &ORACLE, &MONGO, &POSTGRES, &SQL_SERVER];

/// The numeric suffix of a binlog file name (`mysql-bin.000042` is 42).
pub fn binlog_ordinal(name: &str) -> Option<u64> {
    name.rsplit_once('.')?.1.parse().ok()
}

/// A PostgreSQL `hi/lo` LSN as one number; a half wider than 32 bits is malformed.
fn pg_lsn(lsn: &str) -> Option<u64> {
    let (hi, lo) = lsn.split_once('/')?;
    let hi = u64::from_str_radix(hi, 16).ok()?;
    let lo = u64::from_str_radix(lo, 16).ok()?;
    if hi >> 32 != 0 || lo >> 32 != 0 {
        return None;
    }
    Some((hi << 32) + lo)
}

/// The position's order key, matching its shape to a row; `None` when no row reads it.
pub fn key(v: &Json) -> Option<Key> {
    row_of(v)?.key(v)
}

/// The first row that reads the shape of `v`.
fn row_of(v: &Json) -> Option<&'static Row> {
    ROWS.into_iter().find(|r| r.sniff.matches(v))
}

/// Whether `to` stands before `kept` in one log; `false` for positions of two logs and for one no row reads.
pub fn stands_before(to: &Json, kept: &Json) -> bool {
    let (Some(row), Some(same)) = (row_of(to), row_of(kept)) else {
        return false;
    };
    let one_log = row.log.iter().all(|f| to.get(f) == kept.get(f));
    row.name == same.name
        && one_log
        && matches!((row.log_key(to), row.log_key(kept)), (Some(to), Some(kept)) if to < kept)
}

impl Sniff {
    /// Whether `v` has this shape.
    fn matches(self, v: &Json) -> bool {
        let text = |f: &str| v.get(f).and_then(Json::as_str);
        match self {
            Sniff::Str(f) => text(f).is_some(),
            Sniff::StrWithKey(f, k) => text(f).is_some() && v.get(k).is_some(),
            Sniff::StrContaining(f, c) => text(f).is_some_and(|s| s.contains(c)),
        }
    }
}

impl Row {
    /// The parts the order is read from.
    fn ordered(&self) -> impl Iterator<Item = &Part> {
        self.parts.iter().filter(|p| {
            p.kind != PartKind::Stamp || seeded!("mongo-warehouse-order-by-token", false, true)
        })
    }

    /// The order key of a position of this row's shape.
    pub fn key(&self, v: &Json) -> Option<Key> {
        self.ordered()
            .map(|p| p.kind.value(v.get(p.field)))
            .collect::<Option<Vec<_>>>()
            .map(Key)
    }

    /// The place of a position in its log: its order without the stamps, which a position read from no row lacks.
    fn log_key(&self, v: &Json) -> Option<Key> {
        let parts = self.parts.iter().filter(|p| p.kind != PartKind::Stamp);
        let values = parts.map(|p| p.kind.value(v.get(p.field)));
        values.collect::<Option<Vec<_>>>().map(Key)
    }

    /// The raw text of one of this row's text parts, as the bounded drains compare it.
    pub fn text(&self, v: &Json, field: &str) -> Option<String> {
        let part = self.parts.iter().find(|p| p.field == field)?;
        v.get(part.field)?.as_str().map(String::from)
    }

    /// The `ORDER BY` expressions for the dedup view, most significant first.
    pub fn sql(&self, dialect: Dialect) -> Vec<String> {
        self.ordered()
            .flat_map(|p| p.kind.sql(dialect, p.field))
            .collect()
    }
}

impl PartKind {
    /// The comparable value of a field.
    fn value(self, v: Option<&Json>) -> Option<Val> {
        if self == PartKind::Stamp {
            return match v {
                None => Some(Val::Absent),
                Some(v) => v.as_u64().map(Val::Num),
            };
        }
        let v = v?;
        match self {
            PartKind::Stamp => None,
            PartKind::BinlogOrdinal => {
                let name = v.as_str()?;
                Some(match binlog_ordinal(name) {
                    Some(ord) => Val::Num(ord),
                    None => Val::Text(name.to_string()),
                })
            }
            PartKind::Number => v.as_u64().map(Val::Num),
            PartKind::DecimalText => v.as_str()?.parse().ok().map(Val::Num),
            PartKind::PgLsn => pg_lsn(v.as_str()?).map(Val::Num),
            PartKind::FixedHex | PartKind::KeyString => v.as_str().map(|s| Val::Text(s.into())),
        }
    }

    /// The SQL expressions ordering this field in a dialect.
    fn sql(self, dialect: Dialect, f: &str) -> Vec<String> {
        use Dialect::{BigQuery, Snowflake};
        match (dialect, self) {
            (BigQuery, PartKind::BinlogOrdinal) => vec![format!(
                "CAST(REGEXP_EXTRACT(JSON_VALUE(__pos,'$.{f}'), r'[0-9]+$') AS INT64)"
            )],
            (Snowflake, PartKind::BinlogOrdinal) => vec![format!(
                "TO_NUMBER(REGEXP_SUBSTR(PARSE_JSON(__pos):{f}::string, '[0-9]+$'))"
            )],
            (BigQuery, PartKind::Number | PartKind::DecimalText) => {
                vec![format!("CAST(JSON_VALUE(__pos,'$.{f}') AS INT64)")]
            }
            (Snowflake, PartKind::Number | PartKind::DecimalText) => {
                vec![format!("PARSE_JSON(__pos):{f}::integer")]
            }
            (BigQuery, PartKind::Stamp) => vec![format!(
                "COALESCE(CAST(JSON_VALUE(__pos,'$.{f}') AS NUMERIC), -1)"
            )],
            (Snowflake, PartKind::Stamp) => {
                vec![format!("COALESCE(PARSE_JSON(__pos):{f}::NUMBER(38,0), -1)")]
            }
            (BigQuery, PartKind::PgLsn) => (0..2)
                .map(|i| format!("LPAD(SPLIT(JSON_VALUE(__pos,'$.{f}'),'/')[OFFSET({i})],8,'0')"))
                .collect(),
            (Snowflake, PartKind::PgLsn) => (1..=2)
                .map(|i| format!("LPAD(SPLIT_PART(PARSE_JSON(__pos):{f}::string,'/',{i}),8,'0')"))
                .collect(),
            (BigQuery, PartKind::FixedHex | PartKind::KeyString) => {
                vec![format!("JSON_VALUE(__pos,'$.{f}')")]
            }
            (Snowflake, PartKind::FixedHex | PartKind::KeyString) => {
                vec![format!("PARSE_JSON(__pos):{f}::string")]
            }
        }
    }

    /// The ClickHouse `UInt128` expression for this field, or `None` when it has no integer form.
    fn clickhouse(self, f: &str) -> Option<String> {
        let text = format!("JSONExtractString(ifNull(__pos, ''), '{f}')");
        match self {
            PartKind::BinlogOrdinal => Some(format!(
                "toUInt128(toUInt64OrZero(extract({text}, '[0-9]+$')))"
            )),
            PartKind::DecimalText => Some(format!("toUInt128(toUInt64OrZero({text}))")),
            PartKind::Number | PartKind::Stamp => Some(format!(
                "toUInt128(JSONExtractUInt(ifNull(__pos, ''), '{f}'))"
            )),
            PartKind::PgLsn => Some(format!(
                "toUInt128(reinterpretAsUInt64(reverse(unhex(concat(\
leftPad(splitByChar('/', {text})[1], 8, '0'), \
leftPad(splitByChar('/', {text})[2], 8, '0'))))))"
            )),
            PartKind::FixedHex => Some(format!(
                "reinterpretAsUInt128(reverse(unhex(leftPad({text}, 32, '0'))))"
            )),
            PartKind::KeyString => None,
        }
    }
}

impl ChArm {
    /// The arm's `UInt128` value, or `None` when a part has no integer form.
    fn value(self) -> Option<String> {
        match self.pack {
            ChPack::Single(p) => p.kind.clickhouse(p.field),
            ChPack::Pair(hi, lo) => Some(format!(
                "bitOr(bitShiftLeft({}, 64), {})",
                hi.kind.clickhouse(hi.field)?,
                lo.kind.clickhouse(lo.field)?
            )),
        }
    }

    /// The field whose presence marks this arm's shape.
    fn marker(self) -> &'static str {
        match self.when {
            ChWhen::HasField(f) | ChWhen::Contains(f, _) => f,
            ChWhen::Otherwise => match self.pack {
                ChPack::Single(p) | ChPack::Pair(p, _) => p.field,
            },
        }
    }
}

/// The refusal for a `__pos` of an older shape ClickHouse cannot version, or `None` when the position can be ordered.
pub fn clickhouse_legacy_refusal(pos: &str) -> Option<&'static str> {
    let json: Json = serde_json::from_str(pos).ok()?;
    let object = json.as_object()?;
    ROWS.iter()
        .filter_map(|r| r.clickhouse)
        .filter_map(|arm| Some((arm.legacy?, arm.marker())))
        .find(|(l, marker)| object.contains_key(l.field) && !object.contains_key(*marker))
        .map(|(l, _)| l.refusal)
        .filter(|_| {
            seeded!(
                "clickhouse-load-legacy-mongo-position-reaches-the-insert",
                false,
                true
            )
        })
}

/// The ClickHouse change log's version: `(source position << 128) | (__seq + 1)`, the position decoded from the `__pos` JSON's own shape.
pub fn clickhouse_version_expr() -> String {
    let arms: Vec<(ChArm, String)> = ROWS
        .iter()
        .filter_map(|r| r.clickhouse)
        .filter_map(|a| Some((a, a.value()?)))
        .collect();
    let mut cases = String::new();
    for (arm, value) in &arms {
        match arm.when {
            ChWhen::HasField(f) => {
                cases += &format!("JSONHas(ifNull(__pos, ''), '{f}'), {value}, ");
            }
            ChWhen::Contains(f, needle) => {
                cases += &format!(
                    "position(JSONExtractString(ifNull(__pos, ''), '{f}'), '{needle}') > 0, \
{value}, "
                );
            }
            ChWhen::Otherwise => cases += value,
        }
    }
    let mut markers: Vec<&str> = Vec::new();
    for (arm, _) in &arms {
        if !markers.contains(&arm.marker()) {
            markers.push(arm.marker());
        }
        if let Some(l) = arm.legacy
            && !markers.contains(&l.field)
        {
            markers.push(l.field);
        }
    }
    let known = markers
        .iter()
        .map(|f| format!("JSONHas(ifNull(__pos, ''), '{f}')"))
        .collect::<Vec<_>>()
        .join(" OR ");
    let mut legacy = String::new();
    for (arm, _) in &arms {
        if let Some(l) = arm.legacy {
            legacy += &format!(
                " + toUInt256(throwIf(JSONHas(ifNull(__pos, ''), '{}') AND NOT JSONHas(ifNull(__pos, ''), '{}'), '{}'))",
                l.field,
                arm.marker(),
                l.refusal
            );
        }
    }
    format!(
        "bitOr(bitShiftLeft(toUInt256(multiIf(__pos IS NULL, toUInt128(0), {cases})), 128), \
toUInt256(ifNull(__seq, -1) + 1)) + toUInt256(throwIf(\
__pos IS NOT NULL AND NOT ({known}), \
'rivet: unrecognised __pos shape — no source position to version this row by (ADR-0035 CH3)')){legacy}"
    )
}

#[cfg(test)]
mod tests {
    use crate::change_order::{
        ChArm, ChPack, ChWhen, Dialect, Key, MONGO, MONGO_LEGACY_REFUSAL, MYSQL, ORACLE, POSTGRES,
        Part, PartKind, ROWS, Row, SQL_SERVER, Val, binlog_ordinal, clickhouse_legacy_refusal,
        clickhouse_version_expr, key, stands_before,
    };
    use serde_json::Value as Json;

    const VERSION_EXPR: &str = concat!(
        "bitOr(bitShiftLeft(toUInt256(multiIf(__pos IS NULL, toUInt128(0), ",
        "JSONHas(ifNull(__pos, ''), 'file'), bitOr(bitShiftLeft(toUInt128(toUInt64OrZero(extract(",
        "JSONExtractString(ifNull(__pos, ''), 'file'), '[0-9]+$'))), 64), ",
        "toUInt128(JSONExtractUInt(ifNull(__pos, ''), 'pos'))), ",
        "JSONHas(ifNull(__pos, ''), 'commit_scn'), toUInt128(toUInt64OrZero(",
        "JSONExtractString(ifNull(__pos, ''), 'commit_scn'))), ",
        "JSONHas(ifNull(__pos, ''), 'ct'), bitOr(bitShiftLeft(",
        "toUInt128(JSONExtractUInt(ifNull(__pos, ''), 'ct')), 64), ",
        "toUInt128(JSONExtractUInt(ifNull(__pos, ''), 'ord'))), ",
        "position(JSONExtractString(ifNull(__pos, ''), 'lsn'), '/') > 0, ",
        "toUInt128(reinterpretAsUInt64(reverse(unhex(concat(",
        "leftPad(splitByChar('/', JSONExtractString(ifNull(__pos, ''), 'lsn'))[1], 8, '0'), ",
        "leftPad(splitByChar('/', JSONExtractString(ifNull(__pos, ''), 'lsn'))[2], 8, '0')))))), ",
        "reinterpretAsUInt128(reverse(unhex(leftPad(",
        "JSONExtractString(ifNull(__pos, ''), 'lsn'), 32, '0')))))), 128), ",
        "toUInt256(ifNull(__seq, -1) + 1)) + toUInt256(throwIf(__pos IS NOT NULL AND NOT (",
        "JSONHas(ifNull(__pos, ''), 'file') OR JSONHas(ifNull(__pos, ''), 'commit_scn') OR ",
        "JSONHas(ifNull(__pos, ''), 'ct') OR ",
        "JSONHas(ifNull(__pos, ''), '_data') OR JSONHas(ifNull(__pos, ''), 'lsn')), ",
        "'rivet: unrecognised __pos shape — no source position to version this row by ",
        "(ADR-0035 CH3)')) + toUInt256(throwIf(JSONHas(ifNull(__pos, ''), '_data') AND NOT ",
        "JSONHas(ifNull(__pos, ''), 'ct'), '",
        "rivet: this MongoDB __pos carries no clusterTime (the part was written by a rivet older ",
        "than the clusterTime stamp), so ClickHouse cannot order it against its neighbours ",
        "(ADR-0035 CH7)'))",
    );

    fn k(s: &str) -> Option<Key> {
        key(&serde_json::from_str::<Json>(s).unwrap())
    }

    #[test]
    fn only_a_mongo_position_without_cluster_time_is_legacy() {
        for legacy in [r#"{"_data":"82","rt":"82"}"#, r#"{"_data":"82"}"#] {
            assert_eq!(
                clickhouse_legacy_refusal(legacy),
                Some(MONGO_LEGACY_REFUSAL)
            );
        }
        for fine in [
            r#"{"_data":"82","rt":"82","ct":0,"ord":0}"#,
            r#"{"_data":"82","ct":9,"ord":3}"#,
            r#"{"file":"binlog.000001","pos":4}"#,
            r#"{"lsn":"0/1"}"#,
            r#"{"x":1}"#,
            "not json",
            "[1]",
        ] {
            assert_eq!(clickhouse_legacy_refusal(fine), None, "{fine}");
        }
    }

    #[test]
    fn binlog_ordinal_parses_the_numeric_suffix() {
        assert_eq!(binlog_ordinal("mysql-bin.000042"), Some(42));
        assert_eq!(binlog_ordinal("binlog.1000000"), Some(1_000_000));
        assert_eq!(binlog_ordinal("my.replica.000007"), Some(7));
        assert_eq!(binlog_ordinal("no-suffix"), None);
        assert_eq!(binlog_ordinal("binlog.notanum"), None);
    }

    #[test]
    fn the_clickhouse_version_is_the_pinned_expression() {
        assert_eq!(clickhouse_version_expr(), VERSION_EXPR);
    }

    #[test]
    fn every_clickhouse_arm_has_an_integer_form_and_otherwise_is_last() {
        let arms: Vec<ChArm> = ROWS.iter().filter_map(|r| r.clickhouse).collect();
        assert_eq!(arms.len(), ROWS.len());
        assert!(arms.iter().all(|a| a.value().is_some()));
        let otherwise: Vec<usize> = arms
            .iter()
            .enumerate()
            .filter(|(_, a)| matches!(a.when, ChWhen::Otherwise))
            .map(|(i, _)| i)
            .collect();
        assert_eq!(otherwise, vec![arms.len() - 1]);
    }

    #[test]
    fn a_key_string_has_no_clickhouse_integer_form() {
        assert!(PartKind::KeyString.clickhouse("_data").is_none());
    }

    #[test]
    fn the_mongo_clickhouse_arm_orders_by_cluster_time_then_ordinal_like_the_key() {
        let arm = MONGO.clickhouse.unwrap();
        assert!(matches!(arm.when, ChWhen::HasField("ct")));
        assert!(matches!(
            arm.pack,
            ChPack::Pair(
                Part {
                    field: "ct",
                    kind: PartKind::Number
                },
                Part {
                    field: "ord",
                    kind: PartKind::Number
                }
            )
        ));
        assert_eq!(arm.legacy.map(|l| l.field), Some("_data"));
        assert_eq!(
            k(r#"{"_data":"826A","rt":"0e","ct":7,"ord":3}"#),
            Some(Key(vec![
                Val::Num(7),
                Val::Num(3),
                Val::Text("826A".into())
            ]))
        );
    }

    #[test]
    fn each_row_renders_its_order_for_both_dialects() {
        let sql = |r: &Row, d| r.sql(d);
        assert_eq!(
            sql(&MYSQL, Dialect::BigQuery),
            [
                "CAST(REGEXP_EXTRACT(JSON_VALUE(__pos,'$.file'), r'[0-9]+$') AS INT64)",
                "CAST(JSON_VALUE(__pos,'$.pos') AS INT64)"
            ]
        );
        assert_eq!(
            sql(&MYSQL, Dialect::Snowflake),
            [
                "TO_NUMBER(REGEXP_SUBSTR(PARSE_JSON(__pos):file::string, '[0-9]+$'))",
                "PARSE_JSON(__pos):pos::integer"
            ]
        );
        assert_eq!(
            sql(&POSTGRES, Dialect::BigQuery),
            [
                "LPAD(SPLIT(JSON_VALUE(__pos,'$.lsn'),'/')[OFFSET(0)],8,'0')",
                "LPAD(SPLIT(JSON_VALUE(__pos,'$.lsn'),'/')[OFFSET(1)],8,'0')"
            ]
        );
        assert_eq!(
            sql(&POSTGRES, Dialect::Snowflake),
            [
                "LPAD(SPLIT_PART(PARSE_JSON(__pos):lsn::string,'/',1),8,'0')",
                "LPAD(SPLIT_PART(PARSE_JSON(__pos):lsn::string,'/',2),8,'0')"
            ]
        );
        assert_eq!(
            sql(&SQL_SERVER, Dialect::BigQuery),
            ["JSON_VALUE(__pos,'$.lsn')"]
        );
        assert_eq!(
            sql(&SQL_SERVER, Dialect::Snowflake),
            ["PARSE_JSON(__pos):lsn::string"]
        );
        assert_eq!(
            sql(&MONGO, Dialect::BigQuery),
            [
                "COALESCE(CAST(JSON_VALUE(__pos,'$.ct') AS NUMERIC), -1)",
                "COALESCE(CAST(JSON_VALUE(__pos,'$.ord') AS NUMERIC), -1)",
                "JSON_VALUE(__pos,'$._data')"
            ]
        );
        assert_eq!(
            sql(&MONGO, Dialect::Snowflake),
            [
                "COALESCE(PARSE_JSON(__pos):ct::NUMBER(38,0), -1)",
                "COALESCE(PARSE_JSON(__pos):ord::NUMBER(38,0), -1)",
                "PARSE_JSON(__pos):_data::string"
            ]
        );
        assert_eq!(
            sql(&ORACLE, Dialect::BigQuery),
            ["CAST(JSON_VALUE(__pos,'$.commit_scn') AS INT64)"]
        );
        assert_eq!(
            sql(&ORACLE, Dialect::Snowflake),
            ["PARSE_JSON(__pos):commit_scn::integer"]
        );
    }

    #[test]
    fn a_position_matches_the_first_row_that_reads_its_shape() {
        let mysql = r#"{"file":"binlog.000007","pos":4,"server_uuid":"u"}"#;
        assert_eq!(k(mysql), Some(Key(vec![Val::Num(7), Val::Num(4)])));
        assert_eq!(
            k(r#"{"low_water":"5","commit_scn":"9"}"#),
            Some(Key(vec![Val::Num(9)]))
        );
        assert_eq!(
            k(r#"{"_data":"826A","rt":"0e"}"#),
            Some(Key(vec![
                Val::Absent,
                Val::Absent,
                Val::Text("826A".into())
            ]))
        );
        assert_eq!(
            k(r#"{"lsn":"3C/1A"}"#),
            Some(Key(vec![Val::Num(0x3C_0000_001A)]))
        );
        assert_eq!(
            k(r#"{"lsn":"0000002a000001f80003","pinned":true}"#),
            Some(Key(vec![Val::Text("0000002a000001f80003".into())]))
        );
        assert_eq!(k(r#"{"nope":1}"#), None);
        assert_eq!(k("[]"), None);
    }

    #[test]
    fn a_matched_shape_with_an_unreadable_part_is_unparseable_not_re_matched() {
        assert_eq!(k(r#"{"file":"binlog.000001","pos":"4","lsn":"0/1"}"#), None);
        assert_eq!(
            k(r#"{"file":"binlog.000001","lsn":"0/1"}"#),
            Some(Key(vec![Val::Num(1)]))
        );
        assert_eq!(k(r#"{"commit_scn":"x","_data":"82"}"#), None);
        assert_eq!(
            k(r#"{"commit_scn":9,"_data":"82"}"#),
            Some(Key(vec![Val::Absent, Val::Absent, Val::Text("82".into())]))
        );
        assert_eq!(k(r#"{"lsn":"1/1FFFFFFFFF"}"#), None);
        assert_eq!(k(r#"{"lsn":"zz/1"}"#), None);
        assert_eq!(k(r#"{"lsn":"1/zz"}"#), None);
    }

    #[test]
    fn a_binlog_name_without_a_suffix_keeps_its_name() {
        assert_eq!(
            k(r#"{"file":"binlog","pos":1}"#),
            Some(Key(vec![Val::Text("binlog".into()), Val::Num(1)]))
        );
        assert_ne!(
            k(r#"{"file":"binlog","pos":1}"#),
            k(r#"{"file":"binlog.000001","pos":1}"#)
        );
    }

    #[test]
    fn numbers_compare_as_numbers_and_keystrings_as_text() {
        let scn = |n: &str| k(&format!(r#"{{"commit_scn":"{n}"}}"#));
        assert!(scn("999") < scn("1000"));
        assert!(k(r#"{"lsn":"0/FFFFFFFF"}"#) < k(r#"{"lsn":"1/0"}"#));
        assert!(k(r#"{"lsn":"FFFFFFFF/0"}"#).is_some());
        assert_eq!(
            k(r#"{"lsn":"100000000/1"}"#),
            None,
            "a high half of 33 bits"
        );
        assert!(k(r#"{"lsn":"3C/9"}"#) < k(r#"{"lsn":"3C/1A"}"#));
        assert!(
            k(r#"{"file":"binlog.999999","pos":9}"#) < k(r#"{"file":"binlog.1000000","pos":1}"#)
        );
        assert!(k(r#"{"_data":"8264AA"}"#) < k(r#"{"_data":"8264AB"}"#));
    }

    #[test]
    fn a_text_part_is_read_raw_by_its_field_and_other_fields_are_not_text_parts() {
        let v = serde_json::json!({"_data": "82AB", "rt": "0e", "ct": 7});
        assert_eq!(MONGO.text(&v, "_data"), Some("82AB".to_string()));
        assert_eq!(MONGO.text(&v, "rt"), None);
        assert_eq!(MONGO.text(&v, "ct"), None);
        assert_eq!(MONGO.text(&serde_json::json!({"_data": 5}), "_data"), None);
        assert_eq!(MONGO.text(&serde_json::json!({}), "_data"), None);
    }

    fn mongo(ct: Option<&str>, ord: Option<&str>, data: &str) -> Option<Key> {
        let mut o = format!(r#"{{"_data":"{data}","rt":"{data}""#);
        if let Some(c) = ct {
            o += &format!(r#","ct":{c}"#);
        }
        if let Some(c) = ord {
            o += &format!(r#","ord":{c}"#);
        }
        k(&(o + "}"))
    }

    #[test]
    fn a_mongo_position_orders_by_cluster_time_then_ordinal_then_token() {
        let max = u64::MAX.to_string();
        assert!(mongo(Some("7"), Some("0"), "FF") < mongo(Some("8"), Some("0"), "00"));
        assert!(mongo(Some("7"), Some("9"), "FF") < mongo(Some("7"), Some("10"), "00"));
        assert!(mongo(Some("7"), Some("1"), "00") < mongo(Some("7"), Some("1"), "01"));
        assert!(mongo(Some("9"), Some("0"), "FF") < mongo(Some(&max), Some("0"), "00"));
        assert!(mongo(Some(&max), Some("0"), "00") < mongo(Some(&max), Some("1"), "00"));
        assert_eq!(
            mongo(Some(&max), Some("3"), "A"),
            Some(Key(vec![
                Val::Num(u64::MAX),
                Val::Num(3),
                Val::Text("A".into())
            ]))
        );
    }

    #[test]
    fn a_mongo_position_without_a_stamp_ranks_below_every_stamped_one_and_among_its_kind_by_token()
    {
        let old = |d| mongo(None, None, d);
        assert!(old("FF") < mongo(Some("0"), Some("0"), "00"));
        assert!(old("8264") < old("8265"));
        assert!(old("FF") < mongo(Some("1"), Some("0"), "00"));
        assert!(mongo(Some("0"), Some("0"), "FF") < mongo(Some("1"), Some("0"), "00"));
    }

    #[test]
    fn a_mongo_stamp_that_is_present_but_not_an_unsigned_integer_is_unparseable() {
        for bad in [r#""7""#, "-1", "1.5", "null", "18446744073709551616"] {
            assert_eq!(mongo(Some(bad), Some("0"), "82"), None, "{bad}");
            assert_eq!(mongo(Some("0"), Some(bad), "82"), None, "{bad}");
        }
    }

    #[test]
    fn a_re_snapshot_row_ranks_below_older_stream_rows_of_its_key() {
        let stream = mongo(Some("100"), Some("0"), "82FF");
        let re_snapshot = mongo(Some("0"), Some("0"), "83AA");
        assert!(re_snapshot < stream);
    }

    #[test]
    fn the_clickhouse_arm_of_a_stamp_renders_as_a_number() {
        assert_eq!(
            PartKind::Stamp.clickhouse("ct"),
            PartKind::Number.clickhouse("ct")
        );
    }

    #[test]
    fn a_position_stands_before_a_later_one_of_its_own_log_only() {
        let before = |to: &str, kept: &str| {
            let json = |s| serde_json::from_str::<Json>(s).unwrap();
            stands_before(&json(to), &json(kept))
        };
        for (earlier, later) in [
            (r#"{"lsn":"0/FF"}"#, r#"{"lsn":"1/0","confirmed":true}"#),
            (
                r#"{"lsn":"0000002a01"}"#,
                r#"{"lsn":"0000002a02","pinned":true}"#,
            ),
            (
                r#"{"file":"b.999999","pos":900,"server_uuid":"u"}"#,
                r#"{"file":"b.1000000","pos":4,"server_uuid":"u"}"#,
            ),
            (r#"{"file":"b.1","pos":900}"#, r#"{"file":"b.1","pos":901}"#),
            (
                r#"{"commit_scn":"99","dbid":"1"}"#,
                r#"{"commit_scn":"100","dbid":"1"}"#,
            ),
            (
                r#"{"_data":"8264AA","ct":7,"ord":0}"#,
                r#"{"_data":"8264AB"}"#,
            ),
            (
                r#"{"_data":"8264AA"}"#,
                r#"{"_data":"8264AB","ct":7,"ord":0}"#,
            ),
        ] {
            assert!(before(earlier, later), "{earlier} before {later}");
            assert!(!before(later, earlier), "{later} before {earlier}");
            assert!(!before(later, later), "{later} before itself");
        }
        for (to, kept) in [
            (
                r#"{"file":"b.1","pos":4,"server_uuid":"u"}"#,
                r#"{"file":"b.2","pos":4,"server_uuid":"v"}"#,
            ),
            (
                r#"{"file":"b.1","pos":4,"server_uuid":"u"}"#,
                r#"{"file":"b.2","pos":4}"#,
            ),
            (
                r#"{"commit_scn":"9","resetlogs_change":"1"}"#,
                r#"{"commit_scn":"10","resetlogs_change":"2"}"#,
            ),
            (r#"{"lsn":"0/1"}"#, r#"{"lsn":"0000002a02"}"#),
            (r#"{"lsn":"0/1"}"#, r#"{"lsn":"zz/2"}"#),
            (r#"{"x":1}"#, r#"{"x":2}"#),
        ] {
            assert!(!before(to, kept), "{to} has no order to {kept}");
        }
    }
}
