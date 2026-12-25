- **`rivet check` and `rivet doctor` said five more kinds of export were good, or named another error, and
  `rivet run` then refused them.** They were a `cursor_column` spelled in another case, a `settle.column` the
  table does not have, an Oracle cursor finer than a microsecond, a change stream whose `load.pk` names a column
  the table does not have, and a MongoDB export with `query:` instead of `table:`. **Now** `check`, `doctor`,
  `plan` and `run` give one answer, one error code and one exit code. When a probe of `check` fails over a
  config `run` refuses, `check` names the refusal of `run`. **What to do:** nothing; a CI job that passed on such
  a config now fails at `check`.
- **`rivet plan` exited 0 over an `s3`, `gcs` or `azure` destination without `bucket`, and `rivet doctor` named a
  failed probe instead of the missing setting.** **Now** the config is refused when it is read, so every command
  answers `RIVET_CONFIG_DESTINATION_SETTING_MISSING`. `rivet check --strict` over a MySQL URL without a database
  names the URL, as `rivet run` does. **What to do:** nothing.
