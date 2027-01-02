//! The warning for a warehouse table put back from an older copy: it no longer holds what the last load left in it.

use crate::error::findings;
use crate::load::missing_tables::remedy;
use crate::load::plan::{LoadMode, LoadPlan};
use crate::state::HeldRows;

/// What a load found in the table it adds to, before it wrote.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Before {
    pub(crate) held: HeldRows,
    /// Whether the rows of this load are added to that table, and not to a buffer beside it.
    pub(crate) grows: bool,
}

impl Before {
    /// What the table holds once the load added `rows`.
    pub(crate) fn and(&self, rows: u64) -> HeldRows {
        let added = if self.grows { rows } else { 0 };
        HeldRows {
            rows: self.held.rows + added,
            made: self.held.made.clone(),
        }
    }
}

/// Whether `now` is not what the last load `left`: another table where the warehouse removes rows by itself, fewer rows in any other.
fn is_older(left: &HeldRows, now: &HeldRows) -> bool {
    match (&left.made, &now.made) {
        (None, None) => now.rows < left.rows,
        (Some(left), Some(now)) => left != now,
        (None, Some(_)) | (Some(_), None) => false,
    }
}

/// The warning that `fqtn` is not what the last load `left`, when it is not.
pub(crate) fn older_copy_note(
    fqtn: &str,
    plan: &LoadPlan,
    left: &HeldRows,
    now: &HeldRows,
) -> Option<String> {
    if seeded!(
        "load-over-an-older-table-is-silent",
        true,
        !is_older(left, now)
    ) {
        return None;
    }
    let again = remedy(plan.mode, &plan.export_name);
    let again = match plan.mode {
        LoadMode::Full | LoadMode::Incremental => again,
        LoadMode::Cdc => format!(
            "give the export `cdc.initial: snapshot` if it has neither that nor `cdc.backfill:`, \
             then {again}. With that baseline exported, empty `{fqtn}` (TRUNCATE TABLE) right \
             before that load"
        ),
    };
    let found = match now.made {
        None => format!(
            "holds {} rows, and the last load left {} in it: it was put back from an older copy, \
             or rows were deleted from it",
            now.rows, left.rows
        ),
        Some(_) => "is not the table the last load wrote: another one was put in its place, as \
                    when it is restored from an older copy"
            .to_string(),
    };
    Some(format!(
        "[{}] `{fqtn}` {found}. Rows loaded after that copy are missing, and no load brings them \
         again by itself. If nothing is missing, or the rows were deleted on purpose, nothing is \
         needed; otherwise {again}",
        findings::LOAD_TABLE_OLDER.id,
    ))
}

#[cfg(test)]
mod tests {
    use crate::load::older_copy::{Before, is_older};
    use crate::state::HeldRows;

    fn held(rows: u64, made: Option<&str>) -> HeldRows {
        HeldRows {
            rows,
            made: made.map(str::to_string),
        }
    }

    /// Fewer rows tell an older copy only where the warehouse removes none by itself; there another table does.
    #[test]
    fn an_older_copy_is_told_by_its_rows_or_by_its_table() {
        for (left, now, older) in [
            (held(6, None), held(5, None), true),
            (held(6, None), held(6, None), false),
            (held(6, None), held(7, None), false),
            (held(6, Some("a")), held(5, Some("a")), false),
            (held(6, Some("a")), held(9, Some("b")), true),
            (held(6, None), held(5, Some("a")), false),
            (held(6, Some("a")), held(5, None), false),
        ] {
            assert_eq!(is_older(&left, &now), older, "{left:?} {now:?}");
        }
    }

    /// Only a load into the counted table itself adds its rows to what that table holds.
    #[test]
    fn a_load_adds_its_rows_to_the_table_it_writes() {
        for (grows, rows) in [(true, 9), (false, 6)] {
            let before = Before {
                held: held(6, Some("a")),
                grows,
            };
            assert_eq!(before.and(3), held(rows, Some("a")));
        }
    }
}
