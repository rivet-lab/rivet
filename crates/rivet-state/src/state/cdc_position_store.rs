use crate::config::destination::continues_at;
use crate::error::Result;
use crate::state::StateStore;

/// The change stream a position belongs to: two configs of one state and one export name differ by where they deliver.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcStream {
    pub export: String,
    pub source: String,
    pub destination: String,
}

/// A position as the state keeps it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcPositionRow {
    pub stream: CdcStream,
    /// The config that wrote it; `None` for a row 0.35 left, which named none.
    pub config: Option<String>,
    /// The engine's position as JSON text; `None` once the stream was told to start over.
    pub position: Option<String>,
}

/// The columns [`row_of`] reads, in its order.
const COLUMNS: &str = "export_name, source, destination, config, position";

/// One row of `cdc_position`.
fn row_of(r: &crate::state::row::StateRow<'_>) -> CdcPositionRow {
    CdcPositionRow {
        stream: CdcStream {
            export: r.text(0),
            source: r.text(1),
            destination: r.text(2),
        },
        config: r.opt_text(3),
        position: r.opt_text(4),
    }
}

/// What the store knows of the log positions its change streams read up to.
pub struct CdcPositions<'a> {
    pub(super) store: &'a StateStore,
}

impl CdcPositions<'_> {
    /// The row of `stream`.
    pub fn of(&self, stream: &CdcStream) -> Result<Option<CdcPositionRow>> {
        self.store.db.query_opt(
            &format!(
                "SELECT {COLUMNS} FROM cdc_position
                 WHERE export_name = ?1 AND source = ?2 AND destination = ?3"
            ),
            &[
                stream.export.as_str().into(),
                stream.source.as_str().into(),
                stream.destination.as_str().into(),
            ],
            row_of,
        )
    }

    /// The rows release 0.35 left of `stream`, which name no config: it kept one under the destination as written and one under each day or name a run filled in.
    pub fn of_0_35(&self, stream: &CdcStream) -> Result<Vec<CdcPositionRow>> {
        let mut rows = self.store.db.query(
            &format!(
                "SELECT {COLUMNS} FROM cdc_position
                 WHERE export_name = ?1 AND source = ?2 AND config IS NULL
                   AND position IS NOT NULL"
            ),
            &[stream.export.as_str().into(), stream.source.as_str().into()],
            row_of,
        )?;
        rows.retain(|row| {
            continues_at(&row.stream.destination, &stream.destination, &stream.export)
        });
        Ok(rows)
    }

    /// The positions `stream` may have kept before its destination, its source or its name was changed, the last written first.
    pub fn before_a_change_of(&self, stream: &CdcStream) -> Result<Vec<CdcPositionRow>> {
        let rows = self.store.db.query(
            &format!(
                "SELECT {COLUMNS} FROM cdc_position
                 WHERE position IS NOT NULL
                   AND ((export_name = ?1 AND (source = ?2 OR destination = ?3))
                        OR (source = ?2 AND destination = ?3))
                 ORDER BY updated_at DESC, export_name, source, destination"
            ),
            &[
                stream.export.as_str().into(),
                stream.source.as_str().into(),
                stream.destination.as_str().into(),
            ],
            row_of,
        )?;
        Ok(rows.into_iter().filter(|r| &r.stream != stream).collect())
    }

    /// Record `position` as where `stream`, read by the config at `config`, goes on from.
    pub fn record(&self, stream: &CdcStream, config: &str, position: &str) -> Result<()> {
        self.write(stream, config, Some(position))
    }

    /// Record that `stream` starts over: it has no position, and none of an earlier place or name is looked for.
    pub fn start_over(&self, stream: &CdcStream, config: &str) -> Result<()> {
        self.write(stream, config, None)
    }

    /// Write the row of `stream` and drop the ones 0.35 left of it, which it replaces.
    fn write(&self, stream: &CdcStream, config: &str, position: Option<&str>) -> Result<()> {
        self.store.db.execute(
            "INSERT INTO cdc_position
                (export_name, source, destination, config, position, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT (export_name, source, destination) DO UPDATE SET
                config     = excluded.config,
                position   = excluded.position,
                updated_at = excluded.updated_at",
            &[
                stream.export.as_str().into(),
                stream.source.as_str().into(),
                stream.destination.as_str().into(),
                config.into(),
                position.into(),
                chrono::Utc::now().to_rfc3339().into(),
            ],
        )?;
        for CdcPositionRow { stream: old, .. } in self.of_0_35(stream)? {
            self.store.db.execute(
                "DELETE FROM cdc_position
                 WHERE export_name = ?1 AND source = ?2 AND destination = ?3 AND config IS NULL",
                &[
                    old.export.as_str().into(),
                    old.source.as_str().into(),
                    old.destination.as_str().into(),
                ],
            )?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::state::StateStore;
    use crate::state::cdc_position_store::{CdcPositionRow, CdcStream};

    /// The stream `export` of the source `host`, delivered to `destination`.
    fn stream(export: &str, host: &str, destination: &str) -> CdcStream {
        CdcStream {
            export: export.into(),
            source: format!("mysql://{host}:3306/db"),
            destination: destination.into(),
        }
    }

    /// Both state backends this process reaches, and a name no other run uses.
    fn stores() -> (Vec<StateStore>, String) {
        let mut stores = vec![StateStore::open_in_memory().unwrap()];
        stores.extend(StateStore::postgres_for_test());
        (stores, format!("pos_{}", std::process::id()))
    }

    /// A position is read back for its own stream only, the last record wins, and a stream told to start over keeps a row without one.
    #[test]
    fn a_position_belongs_to_one_stream() {
        let (stores, e) = stores();
        for s in &stores {
            let (a, b) = (stream(&e, "h", "out/a"), stream(&e, "h", "out/b"));
            let p = s.cdc_positions();
            let at = |of: &CdcStream| p.of(of).unwrap().map(|r| (r.config, r.position));
            assert_eq!(at(&a), None);
            p.record(&a, "/a.yaml", "1").unwrap();
            p.record(&b, "/b.yaml", "2").unwrap();
            p.record(&a, "/c.yaml", "3").unwrap();
            assert_eq!(at(&a), Some((Some("/c.yaml".into()), Some("3".into()))));
            p.start_over(&a, "/c.yaml").unwrap();
            assert_eq!(at(&a), Some((Some("/c.yaml".into()), None)));
            assert_eq!(at(&b), Some((Some("/b.yaml".into()), Some("2".into()))));
        }
    }

    /// The rows that share two of a stream's three parts with its name or its place, the last written first, are what it kept before one of them changed.
    #[test]
    fn a_changed_stream_finds_what_it_kept_before() {
        let (stores, e) = stores();
        for s in &stores {
            let (x, y) = (format!("{e}_x"), format!("{e}_y"));
            let p = s.cdc_positions();
            let stream =
                |export: &str, host: &str, to: &str| stream(export, host, &format!("{e}/{to}"));
            let moved = stream(&x, "h", "a");
            let respelled = stream(&x, "h2", "b");
            let renamed = stream(&y, "h", "b");
            let started_over = stream(&x, "h", "c");
            for (i, of) in [&moved, &respelled, &renamed].into_iter().enumerate() {
                p.record(of, "c", &i.to_string()).unwrap();
            }
            p.record(&stream(&y, "h", "z"), "c", "9").unwrap();
            p.record(&stream(&y, "h3", "b"), "c", "9").unwrap();
            p.start_over(&started_over, "c").unwrap();
            let now = stream(&x, "h", "b");
            let found = || -> Vec<CdcStream> {
                let rows: Vec<CdcPositionRow> = p.before_a_change_of(&now).unwrap();
                rows.into_iter().map(|r| r.stream).collect()
            };
            assert_eq!(found(), [renamed.clone(), respelled.clone(), moved.clone()]);
            p.record(&now, "c", "7").unwrap();
            assert_eq!(found(), [renamed, respelled, moved], "its own row is none");
        }
    }

    /// `rivet state reset` of an export clears its position on that source, and no other export's.
    #[test]
    fn a_reset_clears_the_position_of_its_export() {
        let (stores, e) = stores();
        for s in &stores {
            let (e, f) = (format!("{e}_r"), format!("{e}_s"));
            let (gone, kept) = (stream(&e, "h", "out"), stream(&f, "h", "out"));
            let elsewhere = stream(&e, "other", "out");
            for of in [&gone, &kept, &elsewhere] {
                s.cdc_positions().record(of, "c", "1").unwrap();
            }
            s.cursors().reset(&e, &gone.source).unwrap();
            let at = |of: &CdcStream| s.cdc_positions().of(of).unwrap().unwrap().position;
            assert_eq!(at(&gone), None);
            assert_eq!(at(&kept).as_deref(), Some("1"));
            assert_eq!(at(&elsewhere).as_deref(), Some("1"));
        }
    }
}
