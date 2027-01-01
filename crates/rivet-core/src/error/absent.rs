//! Which object a source statement named that the server does not hold, told by the server's own number.

use crate::error::CodedError;

pub use anyhow::AbsentObject;
use anyhow::Driver;

/// The object `err` says the server does not hold: the driver error's own number, or what a coded stop kept of it; `None` for any other failure.
pub fn absent_object(err: &anyhow::Error) -> Option<AbsentObject> {
    err.downcast_ref::<CodedError>()
        .and_then(CodedError::absent)
        .or_else(|| {
            err.chain()
                .find_map(|e| of_link(crate::error::driver_of(err), e))
        })
}

/// The absent object one link of an error chain names.
fn of_link(driver: &Driver, e: &(dyn std::error::Error + 'static)) -> Option<AbsentObject> {
    e.downcast_ref::<CodedError>()
        .map_or_else(|| (driver.absent)(e), CodedError::absent)
}

#[cfg(test)]
mod tests {
    use crate::error::absent::absent_object;
    use crate::error::{CodedError, coded_flat, codes, recoded};
    use anyhow::{AbsentObject, Driver};

    /// The reader of a server whose every error names a missing database.
    static GONE: Driver = Driver {
        absent: |e| e.is::<std::fmt::Error>().then_some(AbsentObject::Database),
        ..anyhow::NO_DRIVER
    };

    /// An error of that server.
    fn gone() -> anyhow::Error {
        anyhow::Error::met(&codes::SOURCE_QUERY_FAILED, &GONE, std::fmt::Error)
    }

    /// A stop built around a driver error keeps the object it names through every wrapper, and a text that quotes it names none.
    #[test]
    fn a_stop_keeps_the_absent_object_of_its_cause() {
        let database = Some(AbsentObject::Database);
        let flat = coded_flat(codes::SOURCE_QUERY_FAILED, gone());
        assert_eq!(absent_object(&flat), database);
        let paged = recoded(&flat, codes::RUN_UNITS_FAILED, format!("page 3: {flat:#}"));
        assert_eq!(absent_object(&paged), database);
        let outer = paged.context("export 'orders'");
        assert_eq!(absent_object(&outer), database);
        let coded_over_it = gone().context(CodedError::new(codes::RUN_UNITS_FAILED, "x"));
        assert_eq!(absent_object(&coded_over_it), database);
        let quoted = crate::error::coded(codes::RUN_UNITS_FAILED, format!("{:#}", gone()));
        assert_eq!(absent_object(&quoted), None);
    }
}
