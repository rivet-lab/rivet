- **A query with a quote inside an escaped string or a comment could be read as reading another table.**
  PostgreSQL `E'it\'s from x'` and `$$...$$`, MySQL `'it\'s from x'` and `# ...`, and Oracle `q'[...]'`
  were not understood when rivet looked for the table of a filtered `query:`. An incremental export
  then compared its cursor with a table named only inside that text: a refilled source could pass
  unnoticed and its rows were not exported at exit 0, or a healthy export was refused with
  `RIVET_STATE_CURSOR_PAST_SOURCE`. **Now** each engine's strings and comments are read as the engine
  reads them. **What to do:** nothing.
- **`rivet init` on MySQL could record the primary key of another table.** For a table with a backslash
  in its name the server was asked about the name without it, and a later `rivet load` would merge rows
  by that key. **Now** the name is asked as it is. **What to do:** run `rivet init` again for such a table.
- **`rivet check` passed a SQL Server `capture_instance` that `rivet run` refused.** A name with anything
  but ASCII letters, digits and `_` stopped the run with `RIVET_CONFIG_VALUE_OUT_OF_RANGE`. **Now** `run`
  reads any capture instance the server has. **What to do:** nothing.
