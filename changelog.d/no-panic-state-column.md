- **A state database column of another type than rivet stores there crashed the command.** A value edited by hand or damaged in the SQLite or PostgreSQL state ended `rivet state show`, `run` and the other commands with a panic and exit 101. **Now** the command stops with `RIVET_STATE_BACKEND_FAILED` and names the column. **What to do:** nothing, or repair the named column.
- **A number past what rivet can count was wrapped or crashed the command.** **Now** the command stops and names
  it: a manifest whose rows add up past the largest count or whose part ids are used up, a date window past the
  calendar, and a Google token whose lifetime no clock can hold. A PostgreSQL log position whose first half is
  over 32 bits is malformed. A log line whose secrets rivet cannot place is masked whole. **What to do:**
  nothing.
