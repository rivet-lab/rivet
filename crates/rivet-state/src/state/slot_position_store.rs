use crate::error::Result;
use crate::state::StateStore;

/// The change stream a slot position belongs to: two configs of one state and one export name differ by where they deliver.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotStream {
    pub export: String,
    pub source: String,
    pub destination: String,
}

/// What the store knows of the replication slots its change streams read.
pub struct SlotPositions<'a> {
    pub(super) store: &'a StateStore,
}

impl SlotPositions<'_> {
    /// The last position rivet confirmed on `slot` for `stream`; `None` when it read another slot or none.
    pub fn confirmed(&self, stream: &SlotStream, slot: &str) -> Result<Option<String>> {
        self.store.db.query_opt(
            "SELECT lsn FROM cdc_slot_position
             WHERE export_name = ?1 AND source = ?2 AND destination = ?3 AND slot = ?4",
            &[
                stream.export.as_str().into(),
                stream.source.as_str().into(),
                stream.destination.as_str().into(),
                slot.into(),
            ],
            |r| r.text(0),
        )
    }

    /// Record `position` as the last position rivet confirmed on `slot` for `stream`.
    pub fn record(&self, stream: &SlotStream, slot: &str, position: &str) -> Result<()> {
        self.store.db.execute(
            "INSERT INTO cdc_slot_position (export_name, source, destination, slot, lsn)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT (export_name, source, destination) DO UPDATE SET
                slot = excluded.slot,
                lsn  = excluded.lsn",
            &[
                stream.export.as_str().into(),
                stream.source.as_str().into(),
                stream.destination.as_str().into(),
                slot.into(),
                position.into(),
            ],
        )?;
        Ok(())
    }

    /// Forget the position recorded for `stream`.
    pub fn forget(&self, stream: &SlotStream) -> Result<()> {
        self.store.db.execute(
            "DELETE FROM cdc_slot_position
             WHERE export_name = ?1 AND source = ?2 AND destination = ?3",
            &[
                stream.export.as_str().into(),
                stream.source.as_str().into(),
                stream.destination.as_str().into(),
            ],
        )?;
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
        assert_eq!(at(&a, "s"), None);
        s.slot_positions().record(&a, "s", "0/10").unwrap();
        s.slot_positions().record(&b, "s", "0/20").unwrap();
        s.slot_positions().record(&a, "s", "0/30").unwrap();
        assert_eq!(at(&a, "s").as_deref(), Some("0/30"));
        assert_eq!(at(&b, "s").as_deref(), Some("0/20"));
        assert_eq!(at(&stream("other", "out/a"), "s"), None);
        assert_eq!(at(&a, "s2"), None);
        s.slot_positions().record(&a, "s2", "0/5").unwrap();
        assert_eq!((at(&a, "s"), at(&a, "s2")), (None, Some("0/5".into())));
        s.slot_positions().forget(&a).unwrap();
        assert_eq!((at(&a, "s2"), at(&b, "s")), (None, Some("0/20".into())));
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
        assert_eq!(at(&gone), None);
        assert_eq!(at(&kept).as_deref(), Some("0/10"));
        assert_eq!(at(&elsewhere).as_deref(), Some("0/10"));
    }
}
