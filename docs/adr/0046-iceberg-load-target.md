# ADR-0046: Iceberg as a Load Target: a Table over the Exported Files

- **Status:** Accepted
- **Date:** 2026-12-31
- **Context:** `rivet load` fills a warehouse through SQL. An Iceberg table has no server: it is the Parquet files in a store plus metadata files that name them. The files `rivet run` writes are already valid data files of such a table, so a load has only the metadata to write. The Rust library `iceberg` 0.11.0 needs arrow and parquet 58 (rivet pins `=59.0.0`) and only appends, so it cannot serve a change stream.

---

## Decision

`load: { target: iceberg }` keeps an Iceberg **format v3** table at the export's own load prefix.

| ID | Name | Statement |
|----|------|-----------|
| **IC1** | The files | The exported Parquet parts are the data files, untouched: no copy, no rewrite. The table is `<load prefix>/metadata/`. Columns are matched by name through `schema.name-mapping.default`; rivet's own `__op`, `__pos` and `__seq` are mapped to ids no table column has, since a reader that meets a column without an id may read the whole file as NULL (DuckDB 2.0.1 did). |
| **IC2** | Format | v3 only. v2 has neither deletion vectors nor row lineage; v4 is not adopted. |
| **IC3** | One load, one commit | A load writes its manifests and vectors under names with a fresh uuid, then `v<N>.metadata.json` with create-if-absent. Two loads at once cannot both write version N: the second is refused with `RIVET_LOAD_TARGET_OBJECT_CONFLICT` and changes nothing. `version-hint.text` follows and may lag; a reader and rivet look for later versions themselves. A crash before the commit leaves unnamed files, never a half table. |
| **IC4** | Full load | A whole-table load replaces the table's files in one snapshot. The files of the earlier run stay in the store, since earlier snapshots name them. |
| **IC5** | Merge | A change stream and an incremental export merge by primary key: the load adds its parts and hides every older version of a changed key, and every deleted key, by a deletion vector. Equality deletes are never written: v4 bans new ones, and each reader pays for them on every read. The table holds the source's current rows and no `__is_deleted`. Each vector has a Puffin file of its own: DuckDB 1.5.5 with its file cache on reads the first vector of a shared file in place of the others, and rows disappear without an error. |
| **IC6** | Which version wins | In a stream the order of `(__pos, __seq)`, an unset position the lowest; in an incremental export the later run, then the cursor. A row of this load always wins over a row the table holds. |
| **IC7** | A baseline | A stream's fresh baseline takes the table's place, and with it only the changes of runs that ended after it. A row deleted at the source while the stream was down is therefore gone, so the refusal of ADR-0034 for a baseline over a change log does not arise. |
| **IC8** | Repeat | A part the table already names is not added again. A load that died between its commit and the load ledger is repeated without effect: the table carries the property `written-by: rivet`, which says whose it is when the ledger does not. |
| **IC9** | Cost | A merge reads the key columns of the table's files, skipping row groups whose key range holds no change. At most 262,144 changed keys are in memory; a larger load reads the key columns once more for each further share. |
| **IC10** | What protects the files | `cleanup_source`, `gc_orphans`, `partition`, `cluster_by` columns, `layout` and `deleted_flag` are refused at config load: the first two delete the table's data, the others have no meaning over files already written. `rivet run --resume` moves nothing out of a prefix that holds a table. |
| **IC11** | Schema | A new column and a widened type are taken. A renamed column is refused, since the parts carry names and no ids. |

`MergeControl` (`crates/rivet-load/src/load/merge.rs`) is the seam of a target that merges by itself: `TargetLoader::merges()` hands it out, and the driver then plans no change log, view or compaction.

## Consequences

- **No catalog.** A reader opens the table by its path. A REST catalog is the next step.
- **Nothing expires.** Every load adds a snapshot, its manifests and its vectors, and `metadata.json` grows by one entry; expiry and compaction are left to another tool or a later release.
- **Stores.** Local disk, S3 and GCS. Azure is refused.
- **Dependencies.** `roaring` for the vectors. The Avro container is written by rivet: `apache-avro` would bring about 19 crates, one of them in a second version.
- **Readers.** Checked with DuckDB 1.5.5 and 2.0.1 and ClickHouse 26.10 and 26.12. ClickHouse 25.8 and 26.3 refuse a table with deletion vectors.

## Sources

- Apache Iceberg table spec, format versions 3 and 4, and the Puffin spec (read 2026-12-31).
