use crate::config::destination::continues_at;
use crate::error::Result;
use crate::state::StateStore;

/// The change stream a slot position belongs to: two configs of one state and one export name differ by where they deliver.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotStream {
    pub export: String,
    pub source: String,
    pub destination: String,
}

/// One recorded position of a stream.
struct Row {
    destination: String,
    slot: String,
    at: String,
}

/// What the store knows of the replication slots its change streams read.
pub struct SlotPositions<'a> {
    pub(super) store: &'a StateStore,
}

impl SlotPositions<'_> {
    /// Every position rivet recorded on `slot` for `stream`, in no order; 0.35.0 kept one more under each day of a dated destination.
    pub fn confirmed(&self, stream: &SlotStream, slot: &str) -> Result<Vec<String>> {
        let rows = self.rows(stream)?.into_iter();
        Ok(rows
            .filter(|row| row.slot == slot)
            .map(|row| row.at)
            .collect())
    }

    /// The rows of `stream`: those whose destination its own continues.
    fn rows(&self, stream: &SlotStream) -> Result<Vec<Row>> {
        let mut rows = self.store.db.query(
            "SELECT destination, slot, lsn FROM cdc_slot_position
             WHERE export_name = ?1 AND source = ?2",
            &[stream.export.as_str().into(), stream.source.as_str().into()],
            |r| Row {
                destination: r.text(0),
                slot: r.text(1),
                at: r.text(2),
            },
        )?;
        rows.retain(|row| continues_at(&row.destination, &stream.destination, &stream.export));
        Ok(rows)
    }

    /// Record `position` as the one position rivet confirmed on `slot` for `stream`.
    pub fn record(&self, stream: &SlotStream, slot: &str, position: &str) -> Result<()> {
        let others = self.store.db.query_opt(
            "INSERT INTO cdc_slot_position (export_name, source, destination, slot, lsn)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT (export_name, source, destination) DO UPDATE SET
                slot = excluded.slot,
                lsn  = excluded.lsn
             RETURNING (SELECT COUNT(*) FROM cdc_slot_position o
                        WHERE o.export_name = ?1 AND o.source = ?2 AND o.destination <> ?3)",
            &[
                stream.export.as_str().into(),
                stream.source.as_str().into(),
                stream.destination.as_str().into(),
                slot.into(),
                position.into(),
            ],
            |r| r.i64(0),
        )?;
        if others == Some(0) {
            return Ok(());
        }
        let mut before = self.rows(stream)?;
        before.retain(|row| row.destination != stream.destination);
        self.drop_rows(stream, &before)
    }

    /// Forget every position recorded for `stream`.
    pub fn forget(&self, stream: &SlotStream) -> Result<()> {
        self.drop_rows(stream, &self.rows(stream)?)
    }

    /// Delete `rows` of `stream`.
    fn drop_rows(&self, stream: &SlotStream, rows: &[Row]) -> Result<()> {
        for row in rows {
            self.store.db.execute(
                "DELETE FROM cdc_slot_position
                 WHERE export_name = ?1 AND source = ?2 AND destination = ?3",
                &[
                    stream.export.as_str().into(),
                    stream.source.as_str().into(),
                    row.destination.as_str().into(),
                ],
            )?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::state::StateStore;
    use crate::state::slot_position_store::SlotStream;

    /// The stream `export` of one source, delivered to `destination`.
    fn stream(export: &str, destination: &str) -> SlotStream {
        SlotStream {
            export: export.into(),
            source: "postgres://h:5432/db".into(),
            destination: destination.into(),
        }
    }

    /// A position is read back for its own stream and slot only, the last record wins, and `forget` drops one stream.
    #[test]
    fn a_slot_position_belongs_to_one_stream_and_one_slot() {
        let s = StateStore::open_in_memory().unwrap();
        let (a, b) = (stream("e", "out/a"), stream("e", "out/b"));
        let at = |of: &SlotStream, slot: &str| s.slot_positions().confirmed(of, slot).unwrap();
        assert!(at(&a, "s").is_empty());
        s.slot_positions().record(&a, "s", "0/10").unwrap();
        s.slot_positions().record(&b, "s", "0/20").unwrap();
        s.slot_positions().record(&a, "s", "0/30").unwrap();
        assert_eq!(at(&a, "s"), ["0/30"]);
        assert_eq!(at(&b, "s"), ["0/20"]);
        assert!(at(&stream("other", "out/a"), "s").is_empty());
        assert!(at(&a, "s2").is_empty());
        s.slot_positions().record(&a, "s2", "0/5").unwrap();
        assert_eq!((at(&a, "s"), at(&a, "s2")), (vec![], vec!["0/5".into()]));
        s.slot_positions().forget(&a).unwrap();
        assert_eq!((at(&a, "s2"), at(&b, "s")), (vec![], vec!["0/20".into()]));
    }

    /// The rows 0.35.0 left under the days of a dated destination are the stream's own: read with it and forgotten with it, and a fixed folder's row is not.
    #[test]
    fn the_days_of_a_dated_destination_belong_to_its_stream() {
        let s = StateStore::open_in_memory().unwrap();
        let dated = stream("e", "/out/{date}/{export}");
        let fixed = stream("e", "/out/main/e");
        let day = stream("e", "/out/2026-12-31/e");
        for (of, at) in [(&dated, "0/10"), (&day, "0/20"), (&fixed, "0/30")] {
            s.slot_positions().record(of, "s", at).unwrap();
        }
        let at = |of: &SlotStream| {
            let mut kept = s.slot_positions().confirmed(of, "s").unwrap();
            kept.sort();
            kept
        };
        assert_eq!(at(&dated), ["0/10", "0/20"]);
        assert_eq!(at(&fixed), ["0/30"]);
        s.slot_positions().record(&dated, "s", "0/15").unwrap();
        assert_eq!(at(&dated), ["0/15"], "one record replaces them all");
        let again = StateStore::sent_by(|| {
            let alone = stream("alone", "/out");
            s.slot_positions().record(&alone, "s", "0/16").unwrap();
        });
        assert_eq!(again.len(), 1, "{again:?}");
        s.slot_positions().record(&day, "s", "0/20").unwrap();
        s.slot_positions().forget(&dated).unwrap();
        assert!(at(&dated).is_empty());
        assert_eq!(at(&fixed), ["0/30"]);
    }

    /// `rivet state reset` of an export forgets its slot position on that source, and no other export's.
    #[test]
    fn a_reset_forgets_the_slot_position_of_its_export() {
        let s = StateStore::open_in_memory().unwrap();
        let (gone, kept) = (stream("e", "out"), stream("f", "out"));
        let elsewhere = SlotStream {
            source: "postgres://other:5432/db".into(),
            ..gone.clone()
        };
        for of in [&gone, &kept, &elsewhere] {
            s.slot_positions().record(of, "s", "0/10").unwrap();
        }
        s.cursors().reset("e", &gone.source).unwrap();
        let at = |of: &SlotStream| s.slot_positions().confirmed(of, "s").unwrap();
        assert!(at(&gone).is_empty());
        assert_eq!(at(&kept), ["0/10"]);
        assert_eq!(at(&elsewhere), ["0/10"]);
    }
}
