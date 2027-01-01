- **A delivered file that was removed cost the whole export, or was lost in silence.** `rivet run --resume` and
  `rivet apply --resume` refused a finished export with a gone file of its last run
  (`RIVET_DEST_COMMITTED_PART_GONE`), and the only way out was a full export into another prefix. A gone file of an
  **earlier** run of an `incremental`, `keyset_incremental` or MongoDB `resume: true` export was not looked for at
  all: the run ended with exit 0 and the rows stayed missing. **Now** `--resume` reads what is missing, whichever run
  delivered it: the chunk, the page, or the rows of that one run, as the source holds them now. A cursor export then
  goes on with its new rows. It does so also where every file of a run is gone with its manifest, or
  where the bucket was set back to an older version, and in the folders of earlier days where the destination is
  written with `{date}`. The `quality:`
  rules, `--validate` and `--reconcile` are checked over the restored delivery. The refusal stays where no record
  tells which rows the file held, for example `mode: full`. **What to do:** after a file is lost, run
  `rivet run --resume`. A row deleted from the source since is then absent, and a row changed since has its new
  values.
- **WARNING, a changed behaviour: do not take delivered files away from a cursor export that runs with `--resume`.**
  If your own job or a lifecycle rule of the bucket moves or deletes files of an `incremental`, `keyset_incremental`
  or MongoDB `resume: true` export, and the export always runs with `--resume`, each such run now reads those rows
  again and delivers them a second time. **What to do:** run such an export without `--resume` (a cursor export goes
  on from its cursor either way), and use `--resume` only after a crash or a loss. Files `rivet load` has loaded are
  not read again, also when `cleanup_source: true` removed them.
- **A cloud `destination.prefix` with two slashes in a row (`exports//orders/`) hid every delivered file from rivet.**
  The store writes the keys with one slash and rivet looked for two, so `--validate` and `rivet validate` called every
  part missing, `--resume` refused, and the parts of a killed run stayed and were counted twice. rivet now reads the
  prefix as the store spells it. **What to do:** nothing; the files stay where they are.
