//! A check that guards data and could not be made.

/// What a server that does not answer for now means to a check that guards data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outage {
    /// The run stops before it writes.
    Stops,
    /// A command that writes nothing goes on.
    IsTold,
}

/// The answer of a check that guards data, or none when it cannot be made, which the operator is told; `outage` decides over a server that does not answer for now.
pub fn or_unguarded<T>(
    what: &str,
    done: crate::error::Result<T>,
    outage: Outage,
) -> crate::error::Result<Option<T>> {
    match done {
        Ok(answer) => Ok(Some(answer)),
        Err(e)
            if seeded!(
                "guard-passes-over-an-outage",
                false,
                outage == Outage::Stops && crate::error::retry::is_outage(&e)
            ) =>
        {
            Err(e.context(format!("{what} failed")))
        }
        Err(e) => {
            log::warn!("{what} failed, and the check is not made: {e:#}");
            Ok(None)
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::error::guard::{Outage, or_unguarded};
    use crate::error::{classify_exit, coded, coded_io, codes};

    #[test]
    fn a_guard_that_cannot_be_asked_stops_a_run_on_an_outage_and_is_told_otherwise() {
        for outage in [Outage::Stops, Outage::IsTold] {
            assert_eq!(or_unguarded("a check", Ok(1), outage).unwrap(), Some(1));
            let refused = coded(codes::DEST_CONTROL_ARTIFACT_INVALID, "not a manifest");
            let told = or_unguarded::<i32>("a check", Err(refused), outage);
            assert_eq!(told.unwrap(), None);
        }
        let cut = || {
            let cut = std::io::Error::from(std::io::ErrorKind::ConnectionReset);
            Err(coded_io(codes::DEST_REQUEST_FAILED, "reading", cut))
        };
        let told = or_unguarded::<i32>("a check", cut(), Outage::IsTold);
        assert_eq!(told.unwrap(), None);
        let stop = or_unguarded::<i32>("a check", cut(), Outage::Stops).unwrap_err();
        assert!(
            format!("{stop:#}").starts_with("a check failed"),
            "{stop:#}"
        );
        assert_eq!(classify_exit(&stop), 2);
    }
}
