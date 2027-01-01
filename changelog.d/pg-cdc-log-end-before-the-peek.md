- **PostgreSQL CDC with `cdc.until_current: false` no longer stops over its own slot.** Since 0.35.0, when a
  commit landed between the question for the end of the log and the read of the slot, the run delivered
  the commit and then saved the older end over its position. Every later run stopped with
  `RIVET_SOURCE_CDC_LOG_GAP`, which said that another reader had advanced the slot. No row was lost.
  **Now** the end of the log is released only when it is not behind the last commit delivered. **What
  to do:** nothing for a stream that runs. For one that already stops this way and whose slot no other
  reader uses, run the `rivet state reset` the refusal prints: the stream goes on from the slot, which
  stands at the last commit delivered.
