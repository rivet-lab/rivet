- **A PostgreSQL publication made after its `pgoutput` slot passed `rivet check` and `rivet doctor`, and `rivet run`
  refused it.** With a change of any table written between the two, the server cannot send that change, so the run stopped
  with `RIVET_SOURCE_CDC_LOG_GAP` (exit 5); no row was lost. **Now** `check` and `doctor` give the same answer and the
  same way out. They read the first changes of a temporary copy of the slot, only while the publication is newer
  than what the slot holds, and for at most 2 seconds; the slot is neither moved nor held. **What to do:** nothing; make
  the publication before the slot.
