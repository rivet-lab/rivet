- **MySQL CDC kept old values in the warehouse after some type changes.** Three were taken for
  changes that keep every value: a `SET` whose members were put in another order, a `FLOAT` or
  `DOUBLE` given digits (`DOUBLE(5,1)`), which gh-ost and pt-online-schema-change cut where they
  write a value as a literal, and one made `UNSIGNED` without strict mode. The rows not changed
  since held what the source no longer does, exit 0. 0.35.0 does this. **Now** the run stops with
  `RIVET_SOURCE_CDC_COLUMN_NOT_LOGGED`, as after any type change that may alter values. An `ALTER`
  in place that gives digits stops as well: the stream cannot tell it from the copy. **What to
  do:** take a new snapshot, or run `rivet state accept` where the delivered values are right. A
  wider type, `DOUBLE(10,2)` to `DOUBLE(12,4)` included, new `SET` members that leave the others
  in order, and `DOUBLE(5,1)` changed to `DOUBLE` go on as before.
