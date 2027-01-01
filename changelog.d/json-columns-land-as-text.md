- **A long number inside a JSON column was rounded in BigQuery and Snowflake.** `rivet load` built a source JSON column
  (`json`, `jsonb`, MySQL and Oracle `JSON`, the MongoDB `document`) as `JSON` or `VARIANT`, and those types hold a
  number as a 64-bit integer (BigQuery), about 38 digits (Snowflake) or a double. **Now** the column lands as text,
  `STRING` or `VARCHAR`, with every digit; ClickHouse and Iceberg already did so. `columns: {doc: json}` still builds the
  warehouse's own type, at your own risk. **What to do:** in queries over a newly loaded table read a field with
  `JSON_VALUE(doc, '$.field')` in BigQuery, where `PARSE_JSON` refuses a document with such a number, or
  `PARSE_JSON(doc):field` in Snowflake. An incremental or CDC load into a table of 0.35 or older stops with
  `RIVET_LOAD_TARGET_OBJECT_CONFLICT` before it writes anything: declare the column `json` to keep that table as it is, or drop it
  and deliver the whole table again to have the text. A `mode: full` load replaces the table, so its column
  becomes text with the next load. See "JSON columns in the warehouse" in docs/type-mapping.md, which also says which
  function reads a long number exactly in each store.
