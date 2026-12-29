- **A MongoDB sub-document whose key names an extended JSON type was changed or stopped the run.** Since
  MongoDB support began, a stored `{"$numberLong": "5"}` was delivered as `5`, and
  `{"$numberLong": "5", "note": "x"}` as `5` too, without `note` and at exit 0; one that does not parse, such as
  `{"$date": "no"}`, ended the run with `RIVET_SOURCE_QUERY_FAILED`. In `mode: cdc` such a document in any
  collection of the database stopped every run. All keys of extended JSON were concerned (`$oid`, `$date`,
  `$binary`, `$uuid` and the others), in batch and CDC. **Now** every document is delivered as it is stored.
  Real numbers, dates and ids are delivered as before. **What to do:** nothing, unless a collection holds such
  sub-documents (MongoDB stores them from 5.0 on): export it again, and expect the sub-document where a plain
  value stood.
