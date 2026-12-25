//! Which object a source statement named that the server does not hold, told by the server's own number.

use super::CodedError;

/// The kind of object the server said does not exist.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AbsentObject {
    Relation,
    Database,
}

/// The object `err` says the server does not hold: the driver error's own number, or what a coded stop kept of it; `None` for any other failure.
pub fn absent_object(err: &anyhow::Error) -> Option<AbsentObject> {
    err.downcast_ref::<CodedError>()
        .and_then(CodedError::absent)
        .or_else(|| err.chain().find_map(of_link))
}

/// The absent object one link of an error chain names.
fn of_link(e: &(dyn std::error::Error + 'static)) -> Option<AbsentObject> {
    if let Some(coded) = e.downcast_ref::<CodedError>() {
        return coded.absent();
    }
    if let Some(pg) = e.downcast_ref::<postgres::Error>() {
        return (pg.code() == Some(&postgres::error::SqlState::UNDEFINED_TABLE))
            .then_some(AbsentObject::Relation);
    }
    if let Some(mysql::Error::MySqlError(my)) = e.downcast_ref::<mysql::Error>() {
        return mysql_absent(my.code);
    }
    match e.downcast_ref::<tiberius::error::Error>() {
        Some(tiberius::error::Error::Server(token)) => mssql_absent(token.code()),
        _ => None,
    }
}

/// The object a MySQL error number names as absent: ER_NO_SUCH_TABLE, ER_BAD_DB_ERROR.
fn mysql_absent(code: u16) -> Option<AbsentObject> {
    match code {
        1146 => Some(AbsentObject::Relation),
        1049 => Some(AbsentObject::Database),
        _ => None,
    }
}

/// The object a SQL Server error number names as absent: "Invalid object name".
fn mssql_absent(code: u32) -> Option<AbsentObject> {
    (code == 208).then_some(AbsentObject::Relation)
}

/// The object an Oracle error number names as absent: ORA-00942.
#[cfg(feature = "oracle")]
pub fn oracle_absent(code: usize) -> Option<AbsentObject> {
    (code == 942).then_some(AbsentObject::Relation)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{coded_flat, codes, recoded};

    fn mysql(code: u16) -> anyhow::Error {
        anyhow::Error::new(mysql::Error::MySqlError(mysql::error::MySqlError {
            state: "42S02".into(),
            message: "said".into(),
            code,
        }))
    }

    /// Each engine's number for a missing table or database is told by number, and its neighbours are not.
    #[test]
    fn each_engines_number_names_the_absent_object() {
        let (relation, database) = (Some(AbsentObject::Relation), Some(AbsentObject::Database));
        for (code, want) in [
            (1146, relation),
            (1049, database),
            (1054, None),
            (1051, None),
        ] {
            assert_eq!(absent_object(&mysql(code)), want, "{code}");
        }
        for (code, want) in [(208, relation), (207, None), (4060, None)] {
            assert_eq!(mssql_absent(code), want, "{code}");
        }
        #[cfg(feature = "oracle")]
        for (code, want) in [(942, relation), (904, None), (1031, None)] {
            assert_eq!(oracle_absent(code), want, "{code}");
        }
    }

    /// A stop built around a driver error keeps the object it names through every wrapper, and a text that quotes the number names none.
    #[test]
    fn a_stop_keeps_the_absent_object_of_its_cause() {
        let database = Some(AbsentObject::Database);
        let flat = coded_flat(codes::SOURCE_QUERY_FAILED, mysql(1049));
        assert_eq!(absent_object(&flat), database);
        let paged = recoded(&flat, codes::RUN_UNITS_FAILED, format!("page 3: {flat:#}"));
        assert_eq!(absent_object(&paged), database);
        let outer = paged.context("export 'orders'");
        assert_eq!(absent_object(&outer), database);
        let coded_over_it = mysql(1049).context(CodedError::new(codes::RUN_UNITS_FAILED, "x"));
        assert_eq!(absent_object(&coded_over_it), database);
        let quoted = crate::error::coded(codes::RUN_UNITS_FAILED, format!("{:#}", mysql(1049)));
        assert_eq!(absent_object(&quoted), None);
    }
}
