//! What a change stream may still do as the holder of its export lease.

use crate::error::Result;
use crate::state::LoadLease;

/// The export lease a change stream runs under; free for a stream outside a config, which takes none.
pub struct Hold<'a>(Option<(&'a LoadLease<'a>, &'a str)>);

impl<'a> Hold<'a> {
    /// The hold of a stream that takes no lease.
    pub const FREE: Self = Self(None);

    /// The hold of the stream of `export` under `lease`.
    pub(in crate::pipeline) fn of(lease: Option<&'a LoadLease<'a>>, export: &'a str) -> Self {
        Self(lease.map(|lease| (lease, export)))
    }

    /// Refuse to go on once another run took the export lease; one that only ran out is taken again.
    pub(in crate::pipeline) fn check(&self) -> Result<()> {
        self.unless_lost(|lease| held_by_either(|| lease.is_held(), || lease.confirm()))
    }

    /// [`Hold::check`] that asks the state and not the clock of this host, which stands still while the host is suspended.
    pub(in crate::pipeline) fn confirm(&self) -> Result<()> {
        self.unless_lost(LoadLease::confirm)
    }

    /// The refusal of a run whose lease is not `held`.
    fn unless_lost(&self, held: impl Fn(&LoadLease<'a>) -> bool) -> Result<()> {
        match &self.0 {
            Some((lease, export))
                if !held(lease) && !seeded!("stalled-stream-publishes", true, false) =>
            {
                crate::rivet_bail!(
                    crate::error::codes::STATE_RUN_LEASE_LOST,
                    "export '{export}': this run no longer holds this export's lease (another run took it over while this one was stalled, or the state does not answer and the lease expired), so it publishes no further manifest and does not move the position of the stream; the changes it did not publish are read again by the next run. Run the export again."
                )
            }
            _ => Ok(()),
        }
    }
}

/// Whether a lease is held by the clock of this host or, asked only once that one ran out, by the state.
fn held_by_either(clock: impl FnOnce() -> bool, state: impl FnOnce() -> bool) -> bool {
    clock() || state()
}

#[cfg(test)]
mod tests {
    use crate::pipeline::cdc::hold::held_by_either;

    /// The state is asked only once the clock ran out, and then it alone decides.
    #[test]
    fn the_state_decides_once_the_clock_ran_out() {
        for (clock, state, held, asked) in [
            (true, false, true, false),
            (true, true, true, false),
            (false, true, true, true),
            (false, false, false, true),
        ] {
            let mut was_asked = false;
            let said = held_by_either(
                || clock,
                || {
                    was_asked = true;
                    state
                },
            );
            assert_eq!((said, was_asked), (held, asked), "{clock} {state}");
        }
    }
}
