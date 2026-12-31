- **A name with a line break forged lines of a report.** A source table named with a line break or a
  terminal control character, which `rivet init` writes into the config as it is, was printed raw by
  `check`, `doctor`, `plan`, `run`, `validate`, `metrics`, `journal` and `state`, so a table's name could
  read as the verdict of another export. JSON output and exit codes were right. **Now** those reports
  print such a name on its own line with the break escaped (`\n`). **What to do:** nothing.
