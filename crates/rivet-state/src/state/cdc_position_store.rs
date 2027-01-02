use crate::config::destination::{continues_at, in_any_store};
use crate::error::Result;
use crate::state::StateStore;
use crate::state::row::StateParam;

/// The change stream a position belongs to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcStream {
    pub export: String,
    pub source: String,
    /// What the config calls the position: its `checkpoint:` line with the variables filled in, else `into` and the destination.
    pub kept_as: String,
}

/// Who reads a stream, and where to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcReader {
    /// The path of the config, inside the folder of a SQLite state as it lies there.
    pub config: String,
    pub destination: String,
    /// The tables it captures, as written.
    pub tables: Vec<String>,
}

/// A position as the state keeps it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcPositionRow {
    pub stream: CdcStream,
    /// Who wrote it; `None` for a row 0.35 left, which named nobody.
    pub reader: Option<CdcReader>,
    /// The engine's position as JSON text; `None` once the stream was told to start over.
    pub position: Option<String>,
}

/// The rows a stream may go on from.
#[derive(Debug, Clone, Default)]
pub struct CdcRows {
    /// Its own.
    pub own: Option<CdcPositionRow>,
    /// Those release 0.35 left of it, which name no config: it kept one under the destination as written and one under each day or name a run filled in.
    pub of_0_35: Vec<CdcPositionRow>,
    /// Those of other streams a config wrote under its line, or under its name and source into its destination, the last written first.
    pub alike: Vec<CdcPositionRow>,
}

/// The columns [`row_of`] reads, in its order.
const COLUMNS: &str = "export_name, source, kept_as, config, destination, tables, position";

/// One row of `cdc_position`.
fn row_of(r: &crate::state::row::StateRow<'_>) -> CdcPositionRow {
    CdcPositionRow {
        stream: CdcStream {
            export: r.text(0),
            source: r.text(1),
            kept_as: r.text(2),
        },
        reader: r.opt_text(3).map(|config| CdcReader {
            config,
            destination: r.text(4),
            tables: r
                .opt_text(5)
                .and_then(|names| serde_json::from_str(&names).ok())
                .unwrap_or_default(),
        }),
        position: r.opt_text(6),
    }
}

/// The three parts of the key of `of`.
fn key(of: &CdcStream) -> [StateParam; 3] {
    [&of.export, &of.source, &of.kept_as].map(|part| part.as_str().into())
}

/// What the store knows of the log positions its change streams read up to.
pub struct CdcPositions<'a> {
    pub(super) store: &'a StateStore,
}

impl CdcPositions<'_> {
    /// What the state keeps that `stream` into `destination` may go on from, by one question.
    pub fn of(&self, stream: &CdcStream, destination: &str) -> Result<CdcRows> {
        let rows = self.store.db.query(
            &format!(
                "SELECT {COLUMNS}, destination FROM cdc_position
                 WHERE (export_name = ?1 AND source = ?2)
                    OR (kept_as = ?3 AND config IS NOT NULL)
                 ORDER BY updated_at DESC, export_name, source, kept_as"
            ),
            &key(stream),
            |r| (row_of(r), r.text(7)),
        )?;
        let now = in_any_store(destination);
        let mut found = CdcRows::default();
        for (row, place) in rows {
            if row.reader.is_none() {
                if continues_at(&place, now, &stream.export) {
                    found.of_0_35.push(row);
                }
            } else if row.stream == *stream {
                found.own = Some(row);
            } else if row.stream.kept_as == stream.kept_as || place == destination {
                found.alike.push(row);
            }
        }
        Ok(found)
    }

    /// The other streams of the export and the source of `stream` that go on from a position.
    pub fn beside(&self, stream: &CdcStream) -> Result<Vec<String>> {
        self.store.db.query(
            "SELECT kept_as FROM cdc_position
             WHERE export_name = ?1 AND source = ?2 AND kept_as <> ?3 AND position IS NOT NULL
             ORDER BY kept_as",
            &key(stream),
            |r| r.text(0),
        )
    }

    /// Name `reader` as the one that reads `stream`, whose position stays.
    pub fn read_by(&self, stream: &CdcStream, reader: &CdcReader) -> Result<()> {
        let [export, source, kept_as] = key(stream);
        let tables = serde_json::json!(reader.tables).to_string();
        self.store.db.execute(
            "UPDATE cdc_position SET config = ?4, destination = ?5, tables = ?6
             WHERE export_name = ?1 AND source = ?2 AND kept_as = ?3",
            &[
                export,
                source,
                kept_as,
                reader.config.as_str().into(),
                reader.destination.as_str().into(),
                tables.into(),
            ],
        )?;
        Ok(())
    }

    /// Move `stream` from `was` to `position`, in one statement; whether it still stood there.
    pub fn move_on(&self, stream: &CdcStream, was: &str, position: &str) -> Result<bool> {
        let [export, source, kept_as] = key(stream);
        let moved = self.store.db.execute(
            "UPDATE cdc_position SET position = ?5, updated_at = ?6
             WHERE export_name = ?1 AND source = ?2 AND kept_as = ?3 AND position = ?4",
            &[
                export,
                source,
                kept_as,
                was.into(),
                position.into(),
                chrono::Utc::now().to_rfc3339().into(),
            ],
        )?;
        Ok(moved == 1)
    }

    /// Record `position` as where `stream` goes on from, `None` when it starts over, in the place of the rows `before`, which it was until now.
    pub fn record(
        &self,
        stream: &CdcStream,
        reader: &CdcReader,
        position: Option<&str>,
        before: &[CdcStream],
    ) -> Result<()> {
        if before.is_empty() {
            return self.write(stream, reader, position);
        }
        self.store.db.transaction(|| {
            for was in before {
                self.store.db.execute(
                    "DELETE FROM cdc_position
                     WHERE export_name = ?1 AND source = ?2 AND kept_as = ?3",
                    &key(was),
                )?;
            }
            self.write(stream, reader, position)
        })
    }

    /// Write the row of `stream`.
    fn write(&self, stream: &CdcStream, reader: &CdcReader, position: Option<&str>) -> Result<()> {
        let [export, source, kept_as] = key(stream);
        let tables = serde_json::json!(reader.tables).to_string();
        self.store.db.execute(
            "INSERT INTO cdc_position
                (export_name, source, kept_as, config, destination, tables, position, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT (export_name, source, kept_as) DO UPDATE SET
                config      = excluded.config,
                destination = excluded.destination,
                tables      = excluded.tables,
                position    = excluded.position,
                updated_at  = excluded.updated_at",
            &[
                export,
                source,
                kept_as,
                reader.config.as_str().into(),
                reader.destination.as_str().into(),
                tables.into(),
                position.into(),
                chrono::Utc::now().to_rfc3339().into(),
            ],
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::state::StateStore;
    use crate::state::cdc_position_store::{CdcReader, CdcStream};

    /// The stream `export` of the source `host`, kept as `kept_as`.
    fn stream(export: &str, host: &str, kept_as: &str) -> CdcStream {
        CdcStream {
            export: export.into(),
            source: format!("mysql://{host}:3306/db"),
            kept_as: kept_as.into(),
        }
    }

    /// The reader of `t` into `destination` that `config` describes.
    fn by(config: &str, destination: &str) -> CdcReader {
        CdcReader {
            config: config.into(),
            destination: destination.into(),
            tables: vec!["t".into()],
        }
    }

    /// Both state backends this process reaches, and a name no other run uses.
    fn stores() -> (Vec<StateStore>, String) {
        let mut stores = vec![StateStore::open_in_memory().unwrap()];
        stores.extend(StateStore::postgres_for_test());
        (stores, format!("pos_{}", std::process::id()))
    }

    /// A position is read back for its own stream only, the last record wins, a stream told to start over keeps a row without one, and a new reader leaves it where it stands.
    #[test]
    fn a_position_belongs_to_one_stream() {
        let (stores, e) = stores();
        for s in &stores {
            let (a, b) = (stream(&e, "h", "./a"), stream(&e, "h", "./b"));
            let p = s.cdc_positions();
            let at = |of: &CdcStream| p.of(of, "").unwrap().own.map(|r| (r.reader, r.position));
            let (x, y) = (by("/x.yaml", "out/x"), by("/y.yaml", "out/y"));
            assert_eq!(at(&a), None);
            p.record(&a, &x, Some("1"), &[]).unwrap();
            p.record(&b, &y, Some("2"), &[]).unwrap();
            p.record(&a, &y, Some("3"), &[]).unwrap();
            assert_eq!(at(&a), Some((Some(y.clone()), Some("3".into()))));
            p.read_by(&a, &x).unwrap();
            assert_eq!(at(&a), Some((Some(x.clone()), Some("3".into()))));
            assert_eq!(p.beside(&a).unwrap(), ["./b"]);
            p.record(&a, &x, None, &[]).unwrap();
            assert_eq!(at(&a), Some((Some(x), None)));
            assert_eq!(at(&b), Some((Some(y), Some("2".into()))));
            assert_eq!(p.beside(&b).unwrap(), [""; 0]);
        }
    }

    /// A row is moved on only from where the writer left it.
    #[test]
    fn a_position_moves_on_from_where_it_stood() {
        let (stores, e) = stores();
        for s in &stores {
            let a = stream(&format!("{e}_m"), "h", "./a");
            let p = s.cdc_positions();
            assert!(!p.move_on(&a, "1", "2").unwrap(), "there is no row");
            p.record(&a, &by("c", "out"), Some("1"), &[]).unwrap();
            assert!(p.move_on(&a, "1", "2").unwrap());
            assert!(!p.move_on(&a, "1", "3").unwrap());
            let kept = p.of(&a, "").unwrap().own.unwrap().position;
            assert_eq!(kept.as_deref(), Some("2"));
        }
    }

    /// The rows of one line, and those of one name and source into one place, are alike, the last written first; a row written in the place of another leaves one.
    #[test]
    fn a_changed_stream_finds_what_it_kept_before() {
        let (stores, e) = stores();
        for s in &stores {
            let (x, y, line) = (format!("{e}_x"), format!("{e}_y"), format!("./{e}"));
            let to = |place: &str| by("c", &format!("{e}/{place}"));
            let p = s.cdc_positions();
            let renamed = stream(&y, "h", &line);
            let respelled = stream(&x, "h2", &line);
            let relined = stream(&x, "h", "./other");
            p.record(&renamed, &to("a"), Some("1"), &[]).unwrap();
            p.record(&respelled, &to("b"), Some("2"), &[]).unwrap();
            p.record(&relined, &to("now"), None, &[]).unwrap();
            p.record(&stream(&x, "h", "./far"), &to("z"), Some("9"), &[])
                .unwrap();
            p.record(&stream(&y, "h", "./far"), &to("now"), Some("9"), &[])
                .unwrap();
            let now = stream(&x, "h", &line);
            let found = || -> (bool, Vec<CdcStream>) {
                let rows = p.of(&now, &format!("{e}/now")).unwrap();
                let alike = rows.alike.into_iter().map(|r| r.stream);
                (rows.own.is_some(), alike.collect())
            };
            let others = vec![relined.clone(), respelled.clone(), renamed.clone()];
            assert_eq!(found(), (false, others));
            p.record(&now, &to("now"), Some("3"), &[respelled]).unwrap();
            assert_eq!(
                found(),
                (true, vec![relined, renamed]),
                "in the place of one"
            );
        }
    }
}
