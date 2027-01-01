use crate::error::Result;
use crate::scalar::to_i64;

use crate::state::StateStore;
use crate::state::row::StateParam;

/// One row from `file_log` (formerly `file_manifest`; renamed in schema v8).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct FileRecord {
    pub run_id: String,
    pub export_name: String,
    pub file_name: String,
    pub row_count: i64,
    pub bytes: i64,
    pub format: String,
    pub compression: Option<String>,
    pub created_at: String,
    /// v41: the fingerprint of the body as rivet wrote it; empty on a row an older release wrote.
    #[serde(skip)]
    pub content_fingerprint: String,
    /// v41: the MD5 of the body as rivet wrote it; empty on a row an older release wrote.
    #[serde(skip)]
    pub content_md5: String,
}

/// File log store — reads and writes `file_log`.
pub struct FilePart<'a> {
    pub run_id: &'a str,
    pub export_name: &'a str,
    pub file_name: &'a str,
    pub rows: i64,
    pub bytes: i64,
    pub format: &'a str,
    pub compression: Option<&'a str>,
    /// v25: page high-water key (keyset cursor-atomic checkpoint); `None` for non-keyset parts.
    pub cursor_high: Option<&'a str>,
    /// The fingerprint of the body as rivet wrote it; empty where none was computed.
    pub content_fingerprint: &'a str,
    /// The MD5 of the body as rivet wrote it; empty where none was computed.
    pub content_md5: &'a str,
}

/// One part of one run, as it lands.
pub struct DurablePart<'a> {
    pub run_id: &'a str,
    pub export_name: &'a str,
    pub file_name: &'a str,
    pub rows: i64,
    pub bytes: i64,
    pub format: &'a str,
    pub compression: Option<&'a str>,
    /// The extraction strategy that produced it (`full`, `chunked`, `cdc`, …).
    pub mode: &'a str,
    /// v25: the page's high-water key, for the keyset checkpoint's cursor-atomic resume.
    pub cursor_high: Option<&'a str>,
    /// The fingerprint of the body as rivet wrote it; empty where none was computed.
    pub content_fingerprint: &'a str,
    /// The MD5 of the body as rivet wrote it; empty where none was computed.
    pub content_md5: &'a str,
}

/// The files the runs wrote.
pub struct PartLog<'a> {
    pub(super) store: &'a StateStore,
}

impl PartLog<'_> {
    /// ONE part became durable: record the part AND the run's aggregate.
    pub fn record_durable_part(&self, p: DurablePart<'_>) -> Result<()> {
        let DurablePart {
            run_id,
            export_name,
            file_name,
            rows,
            bytes,
            format,
            compression,
            mode,
            cursor_high,
            content_fingerprint,
            content_md5,
        } = p;
        self.forget_part(run_id, file_name)?;
        self.record_file(FilePart {
            run_id,
            export_name,
            file_name,
            rows,
            bytes,
            format,
            compression,
            cursor_high,
            content_fingerprint,
            content_md5,
        })?;
        self.store
            .metrics()
            .project_running_aggregate(run_id, export_name, mode, format)
    }

    /// Drop any prior row for this run's part, so re-recording replaces rather than accumulates.
    fn forget_part(&self, run_id: &str, file_name: &str) -> Result<()> {
        self.store.db.execute(
            "DELETE FROM file_log WHERE run_id = ?1 AND file_name = ?2",
            &[run_id.into(), file_name.into()],
        )?;
        Ok(())
    }

    pub fn record_file(&self, p: FilePart<'_>) -> Result<()> {
        let FilePart {
            run_id,
            export_name,
            file_name,
            rows: row_count,
            bytes,
            format,
            compression,
            cursor_high,
            content_fingerprint,
            content_md5,
        } = p;
        self.store.db.execute(
            "INSERT INTO file_log (run_id, export_name, file_name, row_count, bytes, format, compression, created_at, cursor_high, content_fingerprint, content_md5) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            &[
                run_id.into(),
                export_name.into(),
                file_name.into(),
                row_count.into(),
                bytes.into(),
                format.into(),
                compression.into(),
                chrono::Utc::now().to_rfc3339().into(),
                cursor_high.into(),
                recorded(content_fingerprint).into(),
                recorded(content_md5).into(),
            ],
        )?;
        Ok(())
    }

    pub fn get_files(&self, export_name: Option<&str>, limit: usize) -> Result<Vec<FileRecord>> {
        match export_name {
            Some(name) => self.store.db.query(
                &format!(
                    "SELECT {FILE_RECORD_COLUMNS} FROM file_log WHERE export_name = ?1 ORDER BY id DESC LIMIT ?2"
                ),
                &[name.into(), to_i64(limit).into()],
                file_record,
            ),
            None => self.store.db.query(
                &format!("SELECT {FILE_RECORD_COLUMNS} FROM file_log ORDER BY id DESC LIMIT ?1"),
                &[to_i64(limit).into()],
                file_record,
            ),
        }
    }

    /// Every `file_log` row for one `run_id`, in write order.
    pub fn list_files_for_run(&self, run_id: &str) -> Result<Vec<FileRecord>> {
        self.store.db.query(
            &format!(
                "SELECT {FILE_RECORD_COLUMNS} FROM file_log WHERE run_id = ?1 ORDER BY id ASC"
            ),
            &[run_id.into()],
            file_record,
        )
    }

    /// The parts of every run the query `runs` selects, in write order, each with the high-water key its keyset page recorded.
    pub(super) fn files_of_runs(
        &self,
        runs: &str,
        params: &[StateParam],
    ) -> Result<Vec<(FileRecord, Option<String>)>> {
        self.store.db.query(
            &format!(
                "SELECT {FILE_RECORD_COLUMNS}, cursor_high FROM file_log \
                 WHERE run_id IN ({runs}) ORDER BY id ASC"
            ),
            params,
            |r| (file_record(r), r.opt_text(10)),
        )
    }

    /// Each part `run_id` logged, in write order, with the high-water key its keyset page recorded.
    pub fn page_cursor_highs(&self, run_id: &str) -> Result<Vec<(String, Option<String>)>> {
        self.store.db.query(
            "SELECT file_name, cursor_high FROM file_log WHERE run_id = ?1 ORDER BY id ASC",
            &[run_id.into()],
            |r| (r.text(0), r.opt_text(1)),
        )
    }

    /// v25: the high-water key of the LAST committed keyset page for `run_id`.
    pub fn last_committed_cursor_high(&self, run_id: &str) -> Result<Option<String>> {
        let rows = self.store.db.query(
            "SELECT cursor_high FROM file_log \
             WHERE run_id = ?1 AND cursor_high IS NOT NULL ORDER BY id DESC LIMIT 1",
            &[run_id.into()],
            |r| r.text(0),
        )?;
        Ok(rows.into_iter().next())
    }

    /// The high-water key of every keyset page `run_id` committed.
    pub fn committed_cursor_highs(&self, run_id: &str) -> Result<Vec<String>> {
        self.store.db.query(
            "SELECT cursor_high FROM file_log WHERE run_id = ?1 AND cursor_high IS NOT NULL",
            &[run_id.into()],
            |r| r.text(0),
        )
    }

    /// Whether `value` is the high-water key of a keyset page `run_id` committed.
    pub(super) fn is_committed_cursor_high(&self, run_id: &str, value: &str) -> Result<bool> {
        let rows = self.store.db.query(
            "SELECT 1 FROM file_log WHERE run_id = ?1 AND cursor_high = ?2 LIMIT 1",
            &[run_id.into(), value.into()],
            |r| r.i64(0),
        )?;
        Ok(!rows.is_empty())
    }

    /// A format other than `format` among the parts `run_id` logged.
    pub(super) fn another_format_of_run(
        &self,
        run_id: &str,
        format: &str,
    ) -> Result<Option<String>> {
        if seeded!(
            "unfinished-run-finished-in-another-format",
            !format.is_empty(),
            format.is_empty()
        ) {
            return Ok(None);
        }
        self.store.db.query_opt(
            "SELECT format FROM file_log WHERE run_id = ?1 AND format <> ?2 ORDER BY id LIMIT 1",
            &[run_id.into(), format.into()],
            |r| r.text(0),
        )
    }

    /// Forget the named parts of `run_id`, so a resume that reads their rows again does not declare them too.
    pub fn forget_parts(&self, run_id: &str, file_names: &[String]) -> Result<()> {
        self.store.db.transaction(|| {
            file_names
                .iter()
                .try_for_each(|name| self.forget_part(run_id, name))
        })
    }

    /// Put `part` in the place of the `old` parts of one keyset page: the row with the page's last key keeps it and its order, the others go.
    pub fn replace_page(&self, old: &[String], part: FilePart<'_>) -> Result<()> {
        let Some((last, others)) = old.split_last() else {
            return Ok(());
        };
        self.store.db.transaction(|| {
            for name in others {
                self.forget_part(part.run_id, name)?;
            }
            self.store.db.execute(
                "UPDATE file_log SET file_name = ?1, row_count = ?2, bytes = ?3, \
                 content_fingerprint = ?4, content_md5 = ?5 WHERE run_id = ?6 AND file_name = ?7",
                &[
                    part.file_name.into(),
                    part.rows.into(),
                    part.bytes.into(),
                    recorded(part.content_fingerprint).into(),
                    recorded(part.content_md5).into(),
                    part.run_id.into(),
                    last.as_str().into(),
                ],
            )?;
            Ok(())
        })
    }

    /// Forget the parts a keyset page logged before it finished.
    pub fn forget_unfinished_page_parts(&self, run_id: &str) -> Result<usize> {
        self.store.db.execute(
            "DELETE FROM file_log WHERE run_id = ?1 AND id > COALESCE( \
             (SELECT MAX(id) FROM file_log WHERE run_id = ?1 AND cursor_high IS NOT NULL), 0)",
            &[run_id.into()],
        )
    }
}

/// The columns `file_record` reads, in its order.
const FILE_RECORD_COLUMNS: &str = "run_id, export_name, file_name, row_count, bytes, format, compression, created_at, content_fingerprint, content_md5";

/// A checksum as its column holds it: NULL where none was computed.
pub(super) fn recorded(checksum: &str) -> Option<&str> {
    Some(checksum).filter(|c| !c.is_empty())
}

/// The `FileRecord` projection, written once for both backends.
fn file_record(r: &crate::state::row::StateRow<'_>) -> FileRecord {
    FileRecord {
        run_id: r.text(0),
        export_name: r.text(1),
        file_name: r.text(2),
        row_count: r.i64(3),
        bytes: r.i64(4),
        format: r.text(5),
        compression: r.opt_text(6),
        created_at: r.text(7),
        content_fingerprint: r.opt_text(8).unwrap_or_default(),
        content_md5: r.opt_text(9).unwrap_or_default(),
    }
}

#[cfg(test)]
mod tests {

    /// Recording a durable part writes BOTH records, and the aggregate is a PROJECTION of the parts rather than a second opinion.
    #[test]
    fn recording_a_durable_part_projects_the_run_aggregate_from_the_parts() {
        let s = StateStore::open_in_memory().expect("in-memory state");
        for (i, rows) in [(0, 10i64), (1, 25), (2, 7)] {
            s.parts()
                .record_durable_part(DurablePart {
                    run_id: "r1",
                    export_name: "orders",
                    file_name: &format!("orders_{i}.parquet"),
                    rows,
                    bytes: 100 * i64::from(i + 1),
                    format: "parquet",
                    compression: Some("zstd"),
                    mode: "chunked",
                    cursor_high: None,
                    content_fingerprint: "",
                    content_md5: "",
                })
                .expect("record");
        }

        let rows = s
            .metrics()
            .get_metrics(Some(crate::state::RunScope::new("orders", "")), 10)
            .expect("metrics");
        assert_eq!(
            rows.len(),
            1,
            "ONE aggregate per run — a row per part would make every sum over \
             export_metrics count this run three times"
        );
        assert_eq!(rows[0].status, "running", "the run has not finished");
        assert_eq!(
            rows[0].total_rows, 42,
            "the aggregate must equal the SUM of the parts (10+25+7), because it is \
             computed from them"
        );
        assert_eq!(s.parts().list_files_for_run("r1").expect("files").len(), 3);

        s.parts()
            .record_durable_part(DurablePart {
                run_id: "r1",
                export_name: "orders",
                file_name: "orders_0.parquet",
                rows: 10,
                bytes: 100,
                format: "parquet",
                compression: Some("zstd"),
                mode: "chunked",
                cursor_high: None,
                content_fingerprint: "",
                content_md5: "",
            })
            .expect("re-record");
        let again = s
            .metrics()
            .get_metrics(Some(crate::state::RunScope::new("orders", "")), 10)
            .expect("metrics");
        assert_eq!(
            again[0].total_rows, 42,
            "a re-recorded part must not inflate the aggregate — that is the difference \
             between a projection and an accumulator"
        );
    }

    use crate::state::StateStore;
    use crate::state::file_log::{DurablePart, FilePart};

    /// A page that rotated into parts and crashed before its last one is not committed.
    #[test]
    fn a_resume_forgets_only_the_parts_of_an_unfinished_page() {
        let s = StateStore::open_in_memory().expect("in-memory state");
        let part = |run: &'static str, name: &'static str, high: Option<&'static str>| {
            s.parts()
                .record_durable_part(DurablePart {
                    run_id: run,
                    export_name: "orders",
                    file_name: name,
                    rows: 1,
                    bytes: 1,
                    format: "parquet",
                    compression: None,
                    mode: "chunked",
                    cursor_high: high,
                    content_fingerprint: "",
                    content_md5: "",
                })
                .expect("record");
        };
        part("r1", "p0a", None);
        part("r1", "p0b", Some("k300"));
        part("r1", "p1a", None);
        part("r1", "p1b", None);
        part("r2", "other", None);
        assert!(s.parts().is_committed_cursor_high("r1", "k300").unwrap());
        assert!(
            !s.parts().is_committed_cursor_high("r2", "k300").unwrap(),
            "another run's page"
        );
        assert!(
            !s.parts().is_committed_cursor_high("r1", "k200").unwrap(),
            "no page of r1 ends there"
        );
        assert_eq!(
            s.parts()
                .forget_unfinished_page_parts("r1")
                .expect("forget"),
            2
        );
        let kept: Vec<String> = s
            .parts()
            .list_files_for_run("r1")
            .unwrap()
            .into_iter()
            .map(|f| f.file_name)
            .collect();
        assert_eq!(kept, vec!["p0a", "p0b"]);
        assert_eq!(s.parts().list_files_for_run("r2").unwrap().len(), 1);
        part("r3", "q0a", None);
        assert_eq!(
            s.parts()
                .forget_unfinished_page_parts("r3")
                .expect("forget"),
            1
        );
    }

    fn store() -> StateStore {
        StateStore::open_in_memory().expect("in-memory store")
    }

    #[test]
    fn a_run_names_another_format_among_its_parts_and_forgets_the_parts_it_is_told_to() {
        let s = store();
        let part = |run_id: &str, file_name: &str, format: &str| {
            s.parts()
                .record_file(FilePart {
                    run_id,
                    export_name: "orders",
                    file_name,
                    rows: 1,
                    bytes: 1,
                    format,
                    compression: None,
                    cursor_high: None,
                    content_fingerprint: "",
                    content_md5: "",
                })
                .unwrap();
        };
        part("r1", "a.parquet", "parquet");
        part("r1", "b.parquet", "parquet");
        part("r2", "a.parquet", "parquet");
        part("r2", "c.csv", "csv");
        let other = |run: &str, format: &str| s.parts().another_format_of_run(run, format).unwrap();
        assert_eq!(other("r1", "parquet"), None);
        assert_eq!(other("r1", "csv").as_deref(), Some("parquet"));
        assert_eq!(other("r1", ""), None, "a caller that names no format");
        assert_eq!(other("r2", "parquet").as_deref(), Some("csv"));
        assert_eq!(other("r3", "csv"), None, "a run that logged no part");

        s.parts()
            .forget_parts("r1", &["a.parquet".to_string(), "c.csv".to_string()])
            .unwrap();
        let names = |run: &str| -> Vec<String> {
            let files = s.parts().list_files_for_run(run).unwrap();
            files.into_iter().map(|f| f.file_name).collect()
        };
        assert_eq!(names("r1"), ["b.parquet"]);
        assert_eq!(names("r2"), ["a.parquet", "c.csv"], "another run's parts");
    }

    #[test]
    fn record_and_query_files() {
        let s = store();
        s.parts()
            .record_file(FilePart {
                run_id: "run_001",
                export_name: "orders",
                file_name: "orders_20260329.parquet",
                rows: 50000,
                bytes: 4096,
                format: "parquet",
                compression: Some("zstd"),
                cursor_high: None,
                content_fingerprint: "",
                content_md5: "",
            })
            .unwrap();
        s.parts()
            .record_file(FilePart {
                run_id: "run_001",
                export_name: "orders",
                file_name: "orders_20260329_chunk1.parquet",
                rows: 25000,
                bytes: 2048,
                format: "parquet",
                compression: Some("zstd"),
                cursor_high: None,
                content_fingerprint: "",
                content_md5: "",
            })
            .unwrap();
        s.parts()
            .record_file(FilePart {
                run_id: "run_002",
                export_name: "users",
                file_name: "users_20260329.csv",
                rows: 1000,
                bytes: 500,
                format: "csv",
                compression: None,
                cursor_high: None,
                content_fingerprint: "",
                content_md5: "",
            })
            .unwrap();

        let files = s.parts().get_files(Some("orders"), 10).unwrap();
        assert_eq!(files.len(), 2);
        assert_eq!(files[0].run_id, "run_001");
        assert_eq!(files[0].row_count, 25000);

        let all = s.parts().get_files(None, 10).unwrap();
        assert_eq!(all.len(), 3);
    }

    #[test]
    fn files_limit_works() {
        let s = store();
        for i in 0..10 {
            s.parts()
                .record_file(FilePart {
                    run_id: &format!("r{}", i),
                    export_name: "t",
                    file_name: &format!("f{}.parquet", i),
                    rows: i,
                    bytes: i * 100,
                    format: "parquet",
                    compression: None,
                    cursor_high: None,
                    content_fingerprint: "",
                    content_md5: "",
                })
                .unwrap();
        }
        let files = s.parts().get_files(Some("t"), 3).unwrap();
        assert_eq!(files.len(), 3);
    }

    /// The part that replaces a page keeps the page's place and last key, so the pages after it still start where they did.
    #[test]
    fn a_replaced_page_keeps_its_place_and_its_last_key() {
        let s = StateStore::open_in_memory().unwrap();
        let part = |file_name, cursor_high| FilePart {
            run_id: "r1",
            export_name: "orders",
            file_name,
            rows: 1,
            bytes: 1,
            format: "parquet",
            compression: None,
            cursor_high,
            content_fingerprint: "xxh3:1",
            content_md5: "m",
        };
        for (file, high) in [("a0", None), ("a1", Some("10")), ("b", Some("20"))] {
            s.parts().record_file(part(file, high)).unwrap();
        }
        let old = ["a0".to_string(), "a1".to_string()];
        s.parts().replace_page(&old, part("a-again", None)).unwrap();
        let held = s.parts().page_cursor_highs("r1").unwrap();
        let want = [("a-again", "10"), ("b", "20")];
        assert_eq!(
            held,
            want.map(|(f, hi)| (f.to_string(), Some(hi.to_string())))
        );
        s.parts().replace_page(&[], part("c", None)).unwrap();
        assert_eq!(s.parts().page_cursor_highs("r1").unwrap(), held);
    }
}
