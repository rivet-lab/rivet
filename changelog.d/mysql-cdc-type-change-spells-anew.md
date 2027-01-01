
- **MySQL CDC kept old values in the warehouse after some type changes.** A `SET` whose members were
  put in another order, a `FLOAT` or `DOUBLE` given digits (`DOUBLE(5,1)`) by a table copy as gh-ost
  and pt-online-schema-change make, and one made `UNSIGNED` without strict mode were taken for
  changes that keep every value: the rows not changed since held what the source no longer does,
  exit 0. 0.35.0 does this. **Now** the run stops with `RIVET_SOURCE_CDC_COLUMN_NOT_LOGGED`, as
  after any type change that may alter values. **What to do:** take a new snapshot, or run
  `rivet state accept` where the delivered values are right. A wider type, new `SET` members that
  leave the others in order, and `DOUBLE(5,1)` changed to `DOUBLE` go on as before.
