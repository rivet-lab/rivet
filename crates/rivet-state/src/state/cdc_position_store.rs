use crate::config::Spelling;
use crate::config::destination::{continues_at, in_any_store};
use crate::error::Result;
use crate::state::StateStore;
use crate::state::row::StateParam;

/// The change stream a position belongs to: two configs of one state and one export name differ by where they deliver.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcStream {
    pub export: String,
    pub source: String,
    pub destination: String,
    /// The checkpoint the config names, its variables filled in: inside the folder of the state as it lies there, else in full, and in a state several hosts share the id of its mark; empty where none is named.
    pub checkpoint: String,
}

/// A row another stream went on from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WentOnFrom {
    pub stream: CdcStream,
    /// When that row was written; one written since is of a stream that is read on.
    pub written: String,
}

/// `rows` as `came_from` names them.
fn names_of(rows: &[WentOnFrom]) -> String {
    let parts = |WentOnFrom {
                     stream: of,
                     written,
                 }: &WentOnFrom| {
        [
            &of.export,
            &of.source,
            &of.destination,
            &of.checkpoint,
            written,
        ]
        .map(String::from)
    };
    serde_json::json!(rows.iter().map(parts).collect::<Vec<_>>()).to_string()
}

/// The rows a `came_from` names.
fn named_in(names: &str) -> Vec<WentOnFrom> {
    let named: Vec<[String; 5]> = serde_json::from_str(names).unwrap_or_default();
    let row = |[export, source, destination, checkpoint, written]: [String; 5]| WentOnFrom {
        stream: CdcStream {
            export,
            source,
            destination,
            checkpoint,
        },
        written,
    };
    named.into_iter().map(row).collect()
}

/// Who reads a stream, and what of the source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcReader {
    /// The path of the config.
    pub config: String,
    /// How the config spells what names the stream.
    pub spelling: Spelling,
    /// The tables it captures, as written.
    pub tables: Vec<String>,
    /// The PostgreSQL slot it reads through, by its default where none is named.
    pub slot: String,
}

/// `spelling` as a `config_mark` holds it.
fn mark_of(spelling: &Spelling) -> String {
    let [name, source, destination] = &spelling.parts;
    let mut marks = vec![name.clone(), source.clone(), destination.clone()];
    let taken = spelling.variables.iter();
    marks.extend(taken.map(|(name, value)| format!("{name}={value}")));
    marks.join(" ")
}

/// The spelling a `config_mark` holds.
fn spelled_in(mark: &str) -> Spelling {
    let mut marks = mark.split(' ').map(String::from);
    let mut next = || marks.next().unwrap_or_default();
    let parts = [next(), next(), next()];
    Spelling {
        parts,
        variables: marks
            .filter_map(|taken| {
                let (name, value) = taken.split_once('=')?;
                Some((name.into(), value.into()))
            })
            .collect(),
        ..Spelling::default()
    }
}

impl CdcPositionRow {
    /// Whether this stream went on from `row` as it stands, so what `row` left is its to read; a row written since is of a stream that is read on.
    pub fn went_on_from(&self, row: &Self) -> bool {
        let mut from = self.came_from.iter();
        from.any(|was| was.stream == row.stream && was.written >= row.updated_at)
    }

    /// Whether this stream was `stream` once.
    pub fn was_once(&self, stream: &CdcStream) -> bool {
        self.came_from.iter().any(|was| &was.stream == stream)
    }

    /// Whether the config `reader` names spelled the three parts of this stream as it spells those of its own, so only values of variables tell the two apart.
    fn is_spelled_as(&self, reader: &CdcReader) -> bool {
        let by = self.reader.as_ref();
        by.is_some_and(|by| {
            by.config == reader.config && by.spelling.parts == reader.spelling.parts
        })
    }

    /// Whether `reader` reads this stream on under another value of a variable that does not tell streams apart, in a config nobody edited.
    pub fn takes_turns_with(&self, reader: &CdcReader) -> bool {
        let ours = &reader.spelling;
        let by = self.reader.as_ref();
        self.is_spelled_as(reader)
            && by.is_some_and(|by| ours.is_beside(&by.spelling) && ours.takes_all_of(&by.spelling))
    }

    /// The rows of `rows` an edit or the next value of a variable made from this one, or from one so made from it.
    pub fn led_to(&self, rows: Vec<Self>) -> Vec<Self> {
        let (mut made, mut left) = (Vec::new(), rows);
        left.retain(|row| row.stream != self.stream);
        loop {
            let of_these = |row: &Self, made: &[Self]| {
                let edit_of = |was: &Self| {
                    let by = was.reader.as_ref();
                    row.was_once(&was.stream)
                        && by.is_some_and(|by| {
                            row.is_an_edit_of(&was.stream, by) || row.is_spelled_as(by)
                        })
                };
                edit_of(self) || made.iter().any(edit_of)
            };
            let (more, rest): (Vec<_>, Vec<_>) =
                left.into_iter().partition(|row| of_these(row, &made));
            if more.is_empty()
                || seeded!("cdc-edit-taken-back-goes-on-from-the-old-row", true, false)
            {
                return made;
            }
            made.extend(more);
            left = rest;
        }
    }

    /// Whether an edit of one config lies between this stream and `stream` as `reader` reads it: each part that tells the two apart is spelled another way. Two values of a variable are two streams.
    pub fn is_an_edit_of(&self, stream: &CdcStream, reader: &CdcReader) -> bool {
        let Some(by) = self.reader.as_ref().filter(|by| by.config == reader.config) else {
            return false;
        };
        let (was, is) = (&self.stream, stream);
        let same = [
            was.export == is.export,
            was.source == is.source,
            was.destination == is.destination,
        ];
        let mut parts = by
            .spelling
            .parts
            .iter()
            .zip(&reader.spelling.parts)
            .zip(same);
        seeded!("cdc-variable-taken-for-an-edit", true, false)
            || !by.spelling.is_beside(&reader.spelling)
                && parts.all(|((was, is), same)| same || was != is)
    }
}

/// A position as the state keeps it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcPositionRow {
    pub stream: CdcStream,
    /// Who wrote it; `None` for a row 0.35 left, which named nobody.
    pub reader: Option<CdcReader>,
    /// The engine's position as JSON text; `None` once the stream was told to start over.
    pub position: Option<String>,
    /// The rows the stream went on from.
    pub came_from: Vec<WentOnFrom>,
    /// When it was written, later in the order of the text.
    pub updated_at: String,
}

/// The columns [`row_of`] reads, in its order.
const COLUMNS: &str = "export_name, source, destination, config, config_mark, tables, slot, position, came_from, updated_at, checkpoint";

/// One row of `cdc_position`.
fn row_of(r: &crate::state::row::StateRow<'_>) -> CdcPositionRow {
    CdcPositionRow {
        stream: CdcStream {
            export: r.text(0),
            source: r.text(1),
            destination: r.text(2),
            checkpoint: r.text(10),
        },
        reader: r.opt_text(3).map(|config| CdcReader {
            config,
            spelling: r.opt_text(4).as_deref().map(spelled_in).unwrap_or_default(),
            tables: r
                .opt_text(5)
                .and_then(|names| serde_json::from_str(&names).ok())
                .unwrap_or_default(),
            slot: r.opt_text(6).unwrap_or_default(),
        }),
        position: r.opt_text(7),
        came_from: r.opt_text(8).as_deref().map(named_in).unwrap_or_default(),
        updated_at: r.text(9),
    }
}

/// The four parts of the key of `of`.
fn key(of: &CdcStream) -> [StateParam; 4] {
    [&of.export, &of.source, &of.destination, &of.checkpoint].map(|part| part.as_str().into())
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
                 WHERE export_name = ?1 AND source = ?2 AND destination = ?3 AND checkpoint = ?4"
            ),
            &key(stream),
            row_of,
        )
    }

    /// The row of the stream that keeps its position at `checkpoint`, whatever its name, source and destination are.
    pub fn at_checkpoint(&self, checkpoint: &str) -> Result<Option<CdcPositionRow>> {
        self.store.db.query_opt(
            &format!(
                "SELECT {COLUMNS} FROM cdc_position
                 WHERE checkpoint = ?1 AND config IS NOT NULL
                 ORDER BY updated_at DESC, export_name, source, destination LIMIT 1"
            ),
            &[checkpoint.into()],
            row_of,
        )
    }

    /// The last row written under the name, source and destination of `stream` that is kept at a checkpoint, whichever that is.
    pub fn of_another_checkpoint(&self, stream: &CdcStream) -> Result<Option<CdcPositionRow>> {
        let [export, source, destination, _] = key(stream);
        self.store.db.query_opt(
            &format!(
                "SELECT {COLUMNS} FROM cdc_position
                 WHERE export_name = ?1 AND source = ?2 AND destination = ?3
                   AND checkpoint <> '' AND config IS NOT NULL
                 ORDER BY updated_at DESC, checkpoint LIMIT 1"
            ),
            &[export, source, destination],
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
            let now = in_any_store(&stream.destination);
            continues_at(&row.stream.destination, now, &stream.export)
        });
        Ok(rows)
    }

    /// The rows `stream` may have had before its destination, its source or its name was changed, the last written first.
    pub fn before_a_change_of(&self, stream: &CdcStream) -> Result<Vec<CdcPositionRow>> {
        let rows = self.store.db.query(
            &format!(
                "SELECT {COLUMNS} FROM cdc_position
                 WHERE (export_name = ?1 AND (source = ?2 OR destination = ?3))
                    OR (source = ?2 AND destination = ?3)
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

    /// Every row the config at `config` wrote.
    pub fn of_config(&self, config: &str) -> Result<Vec<CdcPositionRow>> {
        self.store.db.query(
            &format!("SELECT {COLUMNS} FROM cdc_position WHERE config = ?1"),
            &[config.into()],
            row_of,
        )
    }

    /// Have every stream of `export` on `source` start over but those `kept`; which of those go on from a position.
    pub fn start_over(
        &self,
        export: &str,
        source: &str,
        kept: impl Fn(&CdcStream) -> bool,
    ) -> Result<Vec<CdcStream>> {
        let rows = self.store.db.query(
            &format!("SELECT {COLUMNS} FROM cdc_position WHERE export_name = ?1 AND source = ?2"),
            &[export.into(), source.into()],
            row_of,
        )?;
        let (others, own): (Vec<_>, Vec<_>) = rows.into_iter().partition(|r| kept(&r.stream));
        for row in own {
            let [export, source, destination, checkpoint] = key(&row.stream);
            let now = chrono::Utc::now().to_rfc3339().into();
            self.store.db.execute(
                "UPDATE cdc_position SET position = NULL, updated_at = ?5
                 WHERE export_name = ?1 AND source = ?2 AND destination = ?3 AND checkpoint = ?4",
                &[export, source, destination, checkpoint, now],
            )?;
        }
        let goes_on = others.into_iter().filter(|row| row.position.is_some());
        Ok(goes_on.map(|row| row.stream).collect())
    }

    /// Move `stream` of the config at `config` from `was` to `position`, in one statement; whether it still stood there.
    pub fn move_on(
        &self,
        stream: &CdcStream,
        config: &str,
        was: &str,
        position: &str,
    ) -> Result<bool> {
        let [export, source, destination, checkpoint] = key(stream);
        let now = chrono::Utc::now().to_rfc3339().into();
        let moved = self.store.db.execute(
            "UPDATE cdc_position SET position = ?7, updated_at = ?8
             WHERE export_name = ?1 AND source = ?2 AND destination = ?3 AND checkpoint = ?4
               AND config = ?5 AND position = ?6",
            &[
                export,
                source,
                destination,
                checkpoint,
                config.into(),
                was.into(),
                position.into(),
                now,
            ],
        )?;
        Ok(moved == 1)
    }

    /// Record `position` as where `stream` goes on from, in the place of what its checkpoint held under another name, source or destination, `None` when it starts over, and `came_from` as the rows it went on from.
    pub fn record(
        &self,
        stream: &CdcStream,
        reader: &CdcReader,
        position: Option<&str>,
        came_from: &[WentOnFrom],
    ) -> Result<()> {
        let [export, source, destination, checkpoint] = key(stream);
        let tables = serde_json::json!(reader.tables).to_string();
        self.store.db.transaction(|| {
            self.store.db.execute(
                "INSERT INTO cdc_position
                    (export_name, source, destination, config, config_mark, tables, slot,
                     position, updated_at, came_from, checkpoint)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
                 ON CONFLICT (export_name, source, destination, checkpoint) DO UPDATE SET
                    config      = excluded.config,
                    config_mark = excluded.config_mark,
                    tables      = excluded.tables,
                    slot        = excluded.slot,
                    position    = excluded.position,
                    came_from   = excluded.came_from,
                    updated_at  = excluded.updated_at",
                &[
                    export,
                    source,
                    destination,
                    reader.config.as_str().into(),
                    mark_of(&reader.spelling).into(),
                    tables.as_str().into(),
                    reader.slot.as_str().into(),
                    position.into(),
                    chrono::Utc::now().to_rfc3339().into(),
                    (!came_from.is_empty()).then(|| names_of(came_from)).into(),
                    checkpoint,
                ],
            )?;
            if !stream.checkpoint.is_empty() {
                self.store.db.execute(
                    "DELETE FROM cdc_position
                     WHERE NOT (export_name = ?1 AND source = ?2 AND destination = ?3)
                       AND checkpoint = ?4 AND config IS NOT NULL",
                    &key(stream),
                )?;
            }
            for CdcPositionRow { stream: old, .. } in self.of_0_35(stream)? {
                self.store.db.execute(
                    "DELETE FROM cdc_position
                     WHERE export_name = ?1 AND source = ?2 AND destination = ?3
                       AND checkpoint = ?4 AND config IS NULL",
                    &key(&old),
                )?;
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::state::StateStore;
    use crate::state::cdc_position_store::{CdcPositionRow, CdcReader, CdcStream, WentOnFrom};

    /// The stream `export` of the source `host`, delivered to `destination`.
    fn stream(export: &str, host: &str, destination: &str) -> CdcStream {
        CdcStream {
            export: export.into(),
            source: format!("mysql://{host}:3306/db"),
            destination: destination.into(),
            checkpoint: String::new(),
        }
    }

    /// The reader of `t` through the slot `s` that `config` describes.
    fn by(config: &str) -> CdcReader {
        CdcReader {
            config: config.into(),
            spelling: crate::config::Spelling::default(),
            tables: vec!["t".into()],
            slot: "s".into(),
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
            let at = |of: &CdcStream| {
                p.of(of)
                    .unwrap()
                    .map(|r| (r.reader.map(|by| by.config), r.position))
            };
            assert_eq!(at(&a), None);
            p.record(&a, &by("/a.yaml"), Some("1"), &[]).unwrap();
            p.record(&b, &by("/b.yaml"), Some("2"), &[]).unwrap();
            p.record(&a, &by("/c.yaml"), Some("3"), &[]).unwrap();
            assert_eq!(at(&a), Some((Some("/c.yaml".into()), Some("3".into()))));
            p.record(&a, &by("/c.yaml"), None, &[]).unwrap();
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
                p.record(of, &by("c"), Some(&i.to_string()), &[]).unwrap();
            }
            p.record(&stream(&y, "h", "z"), &by("c"), Some("9"), &[])
                .unwrap();
            p.record(&stream(&y, "h3", "b"), &by("c"), Some("9"), &[])
                .unwrap();
            p.record(&started_over, &by("c"), None, &[]).unwrap();
            let now = stream(&x, "h", "b");
            let found = || -> Vec<CdcStream> {
                let rows: Vec<CdcPositionRow> = p.before_a_change_of(&now).unwrap();
                rows.into_iter().map(|r| r.stream).collect()
            };
            assert_eq!(
                found(),
                [
                    started_over.clone(),
                    renamed.clone(),
                    respelled.clone(),
                    moved.clone()
                ]
            );
            p.record(&now, &by("c"), Some("7"), &[]).unwrap();
            assert_eq!(
                found(),
                [started_over, renamed, respelled, moved],
                "its own row is none"
            );
        }
    }

    /// A start over clears the positions of an export on that source, and no other export's and none kept by another.
    #[test]
    fn a_start_over_clears_the_position_of_its_export() {
        let (stores, e) = stores();
        for s in &stores {
            let (e, f) = (format!("{e}_r"), format!("{e}_s"));
            let (gone, kept) = (stream(&e, "h", "out"), stream(&f, "h", "out"));
            let elsewhere = stream(&e, "other", "out");
            let mut another = stream(&e, "h", "out");
            another.checkpoint = "ck".into();
            for of in [&gone, &kept, &elsewhere, &another] {
                s.cdc_positions()
                    .record(of, &by("c"), Some("1"), &[])
                    .unwrap();
            }
            let left = s.cdc_positions();
            let left = left.start_over(&e, &gone.source, |of| !of.checkpoint.is_empty());
            assert_eq!(left.unwrap(), std::slice::from_ref(&another));
            let at = |of: &CdcStream| s.cdc_positions().of(of).unwrap().unwrap().position;
            assert_eq!(at(&gone), None);
            assert_eq!(at(&kept).as_deref(), Some("1"));
            assert_eq!(at(&elsewhere).as_deref(), Some("1"));
            assert_eq!(at(&another).as_deref(), Some("1"));
        }
    }

    /// A row names the streams it was before an edit, and a reset is the last word on its export.
    #[test]
    fn a_row_names_the_streams_an_edit_made_it_from() {
        let (stores, e) = stores();
        for s in &stores {
            let config = format!("/{e}.yaml");
            let [a, b, c] = ["a", "b", "c"].map(|to| stream(&format!("{e}_l"), "h", to));
            let p = s.cdc_positions();
            let from = || p.of(&c).unwrap().unwrap().came_from;
            p.record(&a, &by(&config), Some("1"), &[]).unwrap();
            p.record(&c, &by(&config), Some("2"), &[]).unwrap();
            assert_eq!(from(), []);
            let both = [&a, &b].map(|stream| WentOnFrom {
                stream: stream.clone(),
                written: "2027".into(),
            });
            p.record(&c, &by(&config), Some("3"), &both).unwrap();
            assert_eq!(from(), both);
            p.record(&a, &by(&config), Some("5"), &[]).unwrap();
            let last = || {
                let rows = p.of_config(&config).unwrap();
                assert_eq!(rows.len(), 2);
                rows.into_iter()
                    .max_by(|x, y| x.updated_at.cmp(&y.updated_at))
            };
            assert_eq!(last().unwrap().stream, a);
            p.start_over(&a.export, &a.source, |_| false).unwrap();
            assert!(last().unwrap().position.is_none());
        }
    }
}
