- **Behaviour change: `rivet check` refuses a `load:` block that `rivet load` would refuse after the run.** It
  said "Looks good" over a `partition` on a column the warehouse cannot partition by (for one, a config an earlier
  `rivet init` wrote over a SQL Server `datetime2(7)`), a `partition`, `cluster_by` or `pk` column the export does
  not deliver, a destination the target cannot read, or a dated prefix. `rivet run` then succeeded and `rivet load`
  stopped. **Now** `check` plans the load from the columns the source delivers and ends with the code and the reason
  of `rivet load`, exit 1, in every mode and for each table of a CDC stream; it also prints the notes of that plan.
  `rivet run` does not change. **What to do:** correct the `load:` block as the message says, or run `rivet check`
  with `--export` for the exports you load.
