- **`rivet check` and `rivet doctor` said five more kinds of export were good, or named another error, and
  `rivet run` then refused them.** They were a `cursor_column` spelled in another case, a `settle.column` the
  table does not have, an Oracle cursor finer than a microsecond, a change stream whose `load.pk` names a column
  the table does not have, and a MongoDB export with `query:` instead of `table:`. **Now** `check`, `doctor`,
  `plan` and `run` give one answer, one error code and one exit code. When a probe of `check` fails over a
  config `run` refuses, `check` names the refusal of `run`. **What to do:** nothing; a CI job that passed on such
  a config now fails at `check`.
