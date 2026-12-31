- **`rivet check` said "Looks good" about a table `rivet load` refuses by its name.** A warehouse table takes the name of
  the source table, or of the export when it reads by `query:`, and `rivet load` takes only letters, digits and `_`
  there. A name like `order items` was exported, and only the load stopped with `RIVET_LOAD_IDENTIFIER_UNSAFE`. **Now**
  `rivet check` stops with the same code (exit 1), and `rivet load` and `rivet compact` refuse that table before their
  first question to the warehouse; the other tables of the config load as before. **What to do:** export the table with
  `query:` under a plain `name:`, or rename it in the source.
