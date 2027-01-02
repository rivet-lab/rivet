- **A table that leaves a CDC export for an export of its own loses nothing.** With `shop: [t1, t2]` edited
  into `shop: [t1]` and `moved: [t2]`, the new export started at the current position with at most a
  warning, exit 0, so every change to `t2` since the last run of `shop` was never delivered (MySQL,
  PostgreSQL, Oracle, MongoDB). **Now** the state keeps where `shop` last read each table it gave up, and
  the export that reads the table goes on from there, whichever of the two runs first and wherever it
  delivers; a table put back into `shop` does the same, and so does an export that gets a new name and a new
  destination in one edit, or takes over the table of an export that was deleted. On PostgreSQL the new export reads another slot,
  which does not hold those changes, so a changes-only export is refused with `RIVET_SOURCE_CDC_LOG_GAP`
  (exit 5). **What to do there:** give the new export `initial: snapshot`, or accept the gap with
  `rivet state reset -c <config> -e <export>`; the gap is empty when nothing wrote to the table since the
  last run of the old export. On every source, upgrade first, run every export once, and only then move tables.
