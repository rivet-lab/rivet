- **A `columns:` key that names no column was ignored.** A typing mistake in the key, or a column dropped
  from the source, left the column with its own type at exit 0. **Now** `check`, `doctor`, `plan` and `run`
  stop with `RIVET_CONFIG_COLUMN_OVERRIDE_UNKNOWN` (exit 1) before anything is written, for a batch export
  and a change stream on every source, and the message lists the columns. On a `tables:` export a key
  without a table passes when one captured table has the column. **What to do:** correct the key, or
  remove it when the column is gone.
- **The value of a `${name}` placeholder could change the config around it.** `--param t='text, id: text'`
  added a key, a line break added a setting, ` #` cut the rest of the value off, and a password with `: `
  or a quote was a YAML error. A `${...}` inside the value of a query parameter was substituted again.
  **Now** `--param` and the environment supply one value, used exactly as given. **What to do:** write keys
  and lists out in the config: `tables: ${TABLES}` with `[a, b]`, or a placeholder that stands for whole
  lines, is refused with `RIVET_CONFIG_YAML_INVALID`. Remove quotes and YAML
  escapes you added to a value, such as a doubled backslash for a placeholder in double quotes, and spaces
  around a number. Leave a value empty for null: `~` is now text.
- **A `${name}` in a YAML comment was processed.** Its variable had to be set, and a `--param` named only in
  a comment counted as used. **Now** a comment is left alone, and such a `--param` gets the usual warning.
- **`rivet init` could write a config that rivet refuses.** It used the table's name as the export name as it
  was, so one table named `a/b` or `.a` made `check` and `run` refuse the whole file, and a table name with a
  line break or a space at its end gave an export name nobody can read. **Now** such a table gets an export
  name and a directory of its letters and digits with a short hash, as `a_b_75860604`; `table:` and `query:`
  keep the real name. Every other table is named as before.
- **An export name with a control character, or a space at an end, passed without a word.** **Now** it is
  refused with `RIVET_CONFIG_PATH_UNSAFE`, like a name with `/`. **What to do:** correct `name:`. The progress
  of an incremental export is stored under its name, so a renamed one starts from the beginning.
