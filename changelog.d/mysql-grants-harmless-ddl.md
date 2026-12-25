- **MySQL CDC with `columns_from: grants` no longer stops on an `ALTER` that changes no column.** Behaviour change. Any
  statement that named a captured table, an added index included, ended the run with `RIVET_SOURCE_CDC_UNDECODABLE`
  (exit 5), a re-run stopped at the same place, and only a new baseline got past it. **Now** the stream reads past a
  statement when every part of it is known to leave the columns and the stored values as they were: an index added,
  renamed, hidden or dropped, `ANALYZE` and `OPTIMIZE TABLE`, table options such as a comment, and a nullable column
  added without a default. A column renamed, dropped, retyped or added with a default, a change of the primary key and a
  table swap still stop it. A stream already stopped at such a statement goes on at its next run, without a new baseline.
