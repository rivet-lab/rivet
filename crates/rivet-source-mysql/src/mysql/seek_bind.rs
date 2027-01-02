//! The value a seek binds for its cursor: typed as the cursor column, so an expression over it is not compared as a double or as text.

use mysql::consts::{ColumnFlags, ColumnType};
use mysql::{Column, Value};

use crate::source::cursor_plan::IncrementalCursorPlan;

/// What a statement of `markers` markers over `columns` binds: the cursor at every marker, or nothing for a run that has none.
pub(super) fn seek_binds(
    columns: &[Column],
    markers: u16,
    plan: Option<&IncrementalCursorPlan>,
    cursor: Option<&str>,
) -> Vec<Value> {
    cursor.map_or_else(Vec::new, |text| {
        vec![seek_value(columns, plan, text); usize::from(markers)]
    })
}

/// `text` typed as the cursor column of `plan` among the result `columns`, or the text itself where the server compares that exactly.
fn seek_value(columns: &[Column], plan: Option<&IncrementalCursorPlan>, text: &str) -> Value {
    plan.map(IncrementalCursorPlan::column_for_storage_extract)
        .and_then(|name| columns.iter().find(|c| c.name_str() == name))
        .filter(|_| seeded!("mysql-seek-binds-text", false, true))
        .and_then(|column| typed(column, text))
        .unwrap_or_else(|| Value::from(text))
}

/// `text` as the integer or the time of day `column` holds; `None` for any other column or a text that is none.
fn typed(column: &Column, text: &str) -> Option<Value> {
    let kind = column.column_type();
    if matches!(
        kind,
        ColumnType::MYSQL_TYPE_TIME | ColumnType::MYSQL_TYPE_TIME2
    ) {
        time_of_day(text)
    } else if kind != ColumnType::MYSQL_TYPE_LONGLONG {
        None
    } else if column.flags().contains(ColumnFlags::UNSIGNED_FLAG) {
        text.parse().ok().map(Value::UInt)
    } else {
        text.parse().ok().map(Value::Int)
    }
}

/// A `[-]H:MM:SS[.ffffff]` text as the time value it prints.
fn time_of_day(text: &str) -> Option<Value> {
    let (negative, clock) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (clock, fraction) = clock.split_once('.').unwrap_or((clock, "0"));
    let mut parts = clock.split(':');
    let hours: u32 = parts.next()?.parse().ok()?;
    let minutes: u8 = parts.next()?.parse().ok()?;
    let seconds: u8 = parts.next()?.parse().ok()?;
    if parts.next().is_some() || fraction.len() > 6 {
        return None;
    }
    let micros: u32 = format!("{fraction:0<6}").parse().ok()?;
    let hour = u8::try_from(hours % 24).ok()?;
    Some(Value::Time(
        negative,
        hours / 24,
        hour,
        minutes,
        seconds,
        micros,
    ))
}

#[cfg(test)]
mod tests {
    use crate::config::IncrementalCursorMode;
    use crate::mysql::seek_bind::{seek_binds, seek_value};
    use crate::source::cursor_plan::IncrementalCursorPlan;
    use mysql::consts::{ColumnFlags, ColumnType};
    use mysql::{Column, Value};

    fn column(name: &str, ty: ColumnType, flags: ColumnFlags) -> Column {
        Column::new(ty).with_name(name.as_bytes()).with_flags(flags)
    }

    fn plan(mode: IncrementalCursorMode) -> IncrementalCursorPlan {
        IncrementalCursorPlan {
            primary_column: "k".into(),
            fallback_column: Some("f".into()),
            mode,
            settle: None,
        }
    }

    /// The bind of `text` for a cursor column of type `ty`.
    fn bound(ty: ColumnType, flags: ColumnFlags, text: &str) -> Value {
        let columns = [
            column(
                "other",
                ColumnType::MYSQL_TYPE_VAR_STRING,
                ColumnFlags::empty(),
            ),
            column("k", ty, flags),
        ];
        let single = plan(IncrementalCursorMode::SingleColumn);
        seek_value(&columns, Some(&single), text)
    }

    /// A 64-bit integer and a time of day are bound as such, every other type and an unreadable text as the text.
    #[test]
    fn a_cursor_is_bound_as_its_column_holds_it() {
        use ColumnType::{MYSQL_TYPE_LONGLONG, MYSQL_TYPE_TIME, MYSQL_TYPE_VAR_STRING};
        let (signed, unsigned) = (ColumnFlags::empty(), ColumnFlags::UNSIGNED_FLAG);
        let text = |t: &str| Value::from(t);
        let time = |negative, d, h, m, s, us| Value::Time(negative, d, h, m, s, us);
        for (ty, flags, given, want) in [
            (
                MYSQL_TYPE_LONGLONG,
                signed,
                "-9007199254740993",
                Value::Int(-9_007_199_254_740_993),
            ),
            (
                MYSQL_TYPE_LONGLONG,
                unsigned,
                "18446744073709551615",
                Value::UInt(u64::MAX),
            ),
            (MYSQL_TYPE_LONGLONG, signed, "abc", text("abc")),
            (MYSQL_TYPE_VAR_STRING, signed, "9", text("9")),
            (
                MYSQL_TYPE_TIME,
                signed,
                "100:00:00",
                time(false, 4, 4, 0, 0, 0),
            ),
            (
                MYSQL_TYPE_TIME,
                signed,
                "-01:02:03.5",
                time(true, 0, 1, 2, 3, 500_000),
            ),
            (
                MYSQL_TYPE_TIME,
                signed,
                "00:00:01.000007",
                time(false, 0, 0, 0, 1, 7),
            ),
            (MYSQL_TYPE_TIME, signed, "1:2", text("1:2")),
            (MYSQL_TYPE_TIME, signed, "1:2:3:4", text("1:2:3:4")),
            (
                MYSQL_TYPE_TIME,
                signed,
                "1:2:3.1234567",
                text("1:2:3.1234567"),
            ),
        ] {
            assert_eq!(bound(ty, flags, given), want, "{ty:?} {given}");
        }
    }

    /// The cursor fills every marker of the statement, and a first run binds nothing.
    #[test]
    fn a_cursor_fills_every_marker() {
        let columns = [column(
            "k",
            ColumnType::MYSQL_TYPE_LONGLONG,
            ColumnFlags::empty(),
        )];
        let single = plan(IncrementalCursorMode::SingleColumn);
        let binds = |cursor| seek_binds(&columns, 2, Some(&single), cursor);
        assert_eq!(binds(Some("7")), [Value::Int(7), Value::Int(7)]);
        assert!(binds(None).is_empty());
    }

    /// A coalesced cursor is typed by the column `COALESCE` answers in, and a read with no plan binds the text.
    #[test]
    fn a_coalesced_cursor_is_typed_by_the_coalesced_column() {
        let name = IncrementalCursorPlan::RIVET_COALESCE_CURSOR_COL;
        let columns = [
            column("k", ColumnType::MYSQL_TYPE_VAR_STRING, ColumnFlags::empty()),
            column(name, ColumnType::MYSQL_TYPE_LONGLONG, ColumnFlags::empty()),
        ];
        let coalesce = plan(IncrementalCursorMode::Coalesce);
        assert_eq!(seek_value(&columns, Some(&coalesce), "7"), Value::Int(7));
        assert_eq!(seek_value(&columns, None, "7"), Value::from("7"));
    }
}
