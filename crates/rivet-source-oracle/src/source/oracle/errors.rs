//! What an Oracle error number means: its retry class, the relation it says is missing, a value it refused.

use crate::error::retry::{
    PERMANENT, RetryClass, TRANSIENT_RECONNECT, TRANSIENT_SAME_CONN, transient,
};
use crate::error::{AbsentObject, FailureGroup};

/// The class of an Oracle number: a lost or killed session reconnects, a session or process cap waits, a lock or resource wait that timed out and a deadlock clear on their own; any other number is final.
pub(super) fn oracle_number_class(code: usize) -> RetryClass {
    match code {
        28 | 3113 | 3114 | 3135 | 12170 | 12535 | 12537 | 12541 | 12606 | 12608 | 12609 => {
            TRANSIENT_RECONNECT
        }
        18 | 20 | 2391 | 12516 | 12519 | 12520 => transient(true, 15_000),
        51 | 54 | 2049 | 30006 => TRANSIENT_SAME_CONN,
        60 => transient(false, 1_000),
        _ => seeded!("stop-class-number", TRANSIENT_RECONNECT, PERMANENT),
    }
}

/// Whether an Oracle number refuses a value: ORA-01722 (number), ORA-01858 and ORA-01861 (date format), ORA-01841 (year).
pub(super) fn oracle_refuses_a_value(code: usize) -> bool {
    matches!(code, 1722 | 1841 | 1858 | 1861)
}

/// The cause an Oracle number names (<https://docs.oracle.com/en/error-help/db/>).
pub(super) fn oracle_group(code: usize) -> Option<FailureGroup> {
    FailureGroup::filed(
        &code,
        &[
            (&[60], FailureGroup::Deadlock),
            (&[54, 2049, 30006], FailureGroup::LockTimeout),
            (&[1031], FailureGroup::Privilege),
            (&[1017, 1045, 28000], FailureGroup::SourceAuth),
            (&[12505, 12514], FailureGroup::DatabaseNotFound),
            (&[1652, 1653, 1654], FailureGroup::DiskFull),
            (&[4030, 4031], FailureGroup::OutOfMemory),
        ],
    )
}

/// The object an Oracle error number names as absent: ORA-00942.
pub(super) fn oracle_absent(code: usize) -> Option<AbsentObject> {
    (code == 942).then_some(AbsentObject::Relation)
}

#[cfg(test)]
mod tests {
    use crate::error::AbsentObject;
    use crate::error::retry::{PERMANENT, TRANSIENT_RECONNECT, TRANSIENT_SAME_CONN, transient};
    use crate::source::oracle::errors::{
        oracle_absent, oracle_number_class, oracle_refuses_a_value,
    };

    /// Only ORA-00942 names an absent object.
    #[test]
    fn a_number_names_the_absent_object() {
        for (code, want) in [
            (942, Some(AbsentObject::Relation)),
            (904, None),
            (1031, None),
        ] {
            assert_eq!(oracle_absent(code), want, "{code}");
        }
    }

    /// Each Oracle number maps to its class by number, and one the table does not list is final.
    #[test]
    fn each_oracle_number_maps_to_its_class() {
        for code in [
            28, 3113, 3114, 3135, 12170, 12535, 12537, 12541, 12606, 12608, 12609,
        ] {
            assert_eq!(oracle_number_class(code), TRANSIENT_RECONNECT, "{code}");
        }
        for code in [18, 20, 2391, 12516, 12519, 12520] {
            assert_eq!(oracle_number_class(code), transient(true, 15_000), "{code}");
        }
        for code in [51, 54, 2049, 30006] {
            assert_eq!(oracle_number_class(code), TRANSIENT_SAME_CONN, "{code}");
        }
        assert_eq!(oracle_number_class(60), transient(false, 1_000));
        for code in [
            0, 1, 900, 903, 904, 923, 933, 936, 942, 943, 1013, 1017, 1031, 1555, 12514,
        ] {
            assert_eq!(oracle_number_class(code), PERMANENT, "{code}");
        }
    }

    /// Each Oracle number that refuses a value is told, and its neighbours are not.
    #[test]
    fn an_oracle_value_conversion_is_recognised_by_its_number() {
        for code in [1722, 1841, 1858, 1861] {
            assert!(oracle_refuses_a_value(code), "{code}");
        }
        for code in [942, 1721, 1840, 1860] {
            assert!(!oracle_refuses_a_value(code), "{code}");
        }
    }

    /// The history files a failure under the cause its number names, and a neighbour of it under none.
    #[test]
    fn a_number_names_the_group_of_a_failure() {
        use crate::error::FailureGroup as G;
        use crate::source::oracle::errors::oracle_group;
        for (group, codes) in [
            (Some(G::Deadlock), &[60][..]),
            (Some(G::LockTimeout), &[54, 2049, 30006]),
            (Some(G::Privilege), &[1031]),
            (Some(G::SourceAuth), &[1017, 1045, 28000]),
            (Some(G::DatabaseNotFound), &[12505, 12514]),
            (Some(G::DiskFull), &[1652, 1653, 1654]),
            (Some(G::OutOfMemory), &[4030, 4031]),
            (None, &[0, 61, 904, 1013, 1651, 1655]),
        ] {
            for code in codes {
                assert_eq!(oracle_group(*code), group, "{code}");
            }
        }
    }
}
