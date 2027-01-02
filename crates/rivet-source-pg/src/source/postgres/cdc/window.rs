//! Where in the log the stream stands, and where a bounded run stops.

use crate::config::dial::postgres::Pg;
use crate::error::Result;
use crate::source::cdc::{DrainMode, PositionStore, ReadTo};
use crate::source::postgres::cdc::checkpoint::confirmed_at;
use crate::source::postgres::pgoutput::BARRIER_PREFIX;
use crate::source::postgres::td_line;
use postgres::Client;
use postgres::types::Type;

/// How far the drain went, and where it stops.
#[derive(Default)]
pub(in crate::source::postgres) struct Window {
    /// Open-time COMMIT-LSN ceiling for a bounded run.
    pub(in crate::source::postgres) bound: Option<u64>,
    /// The nonce of the BARRIER this bounded run emitted at open, if it could.
    pub(in crate::source::postgres) barrier: Option<String>,
    /// Largest COMMIT LSN already yielded THIS run.
    pub(in crate::source::postgres) frontier: u64,
    /// Rendered LSN of the last frontier advance — the zero-yield release target.
    pub(in crate::source::postgres) frontier_text: Option<String>,
    /// COMMIT LSN of the last DATA-bearing transaction yielded and not yet covered by an ack.
    pub(super) owed_through: Option<u64>,
    /// The last peek drained everything readable *from the current slot position*; moving the slot opens the drain again.
    pub(in crate::source::postgres) exhausted: bool,
    /// The slot was advanced since the peek in hand was taken, so it may hold more than that peek showed.
    pub(in crate::source::postgres) moved: bool,
}

/// Where one decoded transaction goes, given its COMMIT LSN.
#[derive(Debug, PartialEq)]
pub(crate) enum TxDisposition {
    /// New and in-bound — yield it and advance the frontier.
    Yield,
    /// At/below the frontier: an un-acked re-read from a prior peek — drop.
    AlreadyYielded,
    /// Past the open-time bound: the bounded run stops here.
    PastBound,
}

/// Bound check FIRST: a commit past the ceiling must stop the run even on the very first peek (frontier still 0).
pub(crate) fn tx_disposition(commit_lsn: u64, frontier: u64, bound: Option<u64>) -> TxDisposition {
    if bound.is_some_and(|b| commit_lsn > b) {
        TxDisposition::PastBound
    } else if commit_lsn > frontier {
        TxDisposition::Yield
    } else {
        TxDisposition::AlreadyYielded
    }
}

/// What is owed downstream once a transaction is yielded.
pub(crate) fn owed_after_yield(
    owed_through: Option<u64>,
    commit_lsn: u64,
    buffered_rows: usize,
    spilled: bool,
) -> Option<u64> {
    if buffered_rows > 0 || spilled {
        Some(commit_lsn)
    } else {
        owed_through
    }
}

/// What stays owed downstream after the sink acked `acked`.
pub(super) fn owed_after_ack(owed_through: Option<u64>, acked: Option<u64>) -> Option<u64> {
    owed_through.filter(|owed| {
        seeded!(
            "ack-past-unwritten",
            acked.is_none(),
            acked.is_none_or(|a| a < *owed)
        )
    })
}

/// A per-run nonce for the drain barrier.
fn run_nonce() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static SEQ: AtomicU64 = AtomicU64::new(0);
    format!(
        "{}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_micros())
    )
}

/// Is this `test_decoding` line rivet's own barrier, carrying `nonce`?
pub(crate) fn is_barrier_line(line: &str, nonce: &str) -> bool {
    let Some((head, content)) = td_line::message_parts(line) else {
        return false;
    };
    head.contains(&format!("prefix: {BARRIER_PREFIX},")) && content.trim_end() == nonce
}

/// The later of the release target held and a message's position: a re-peek reads a message again, and the target must stay past the commits read after it.
pub(in crate::source::postgres) fn later_lsn(held: Option<String>, message: String) -> String {
    match held {
        Some(held)
            if seeded!(
                "re-read-message-lowers-the-release-target",
                false,
                parse_lsn(&held) > parse_lsn(&message)
            ) =>
        {
            held
        }
        _ => message,
    }
}

/// Whether a WAL position lies past a bounded drain's open-time ceiling; an unbounded drain has none.
pub(crate) fn past_the_bound(lsn: &str, bound: Option<u64>) -> bool {
    tx_disposition(parse_lsn(lsn).unwrap_or(0), 0, bound) == TxDisposition::PastBound
}

/// Whether a `test_decoding` line is a logical message emitted outside any transaction.
pub(crate) fn is_standalone_message(line: &str) -> bool {
    line.starts_with("message: transactional: 0 ")
}

/// Parse a `pg_lsn` rendering `X/Y` (two hex halves of a 64-bit position) into a comparable `u64`.
pub(crate) fn parse_lsn(lsn: &str) -> Option<u64> {
    let (hi, lo) = lsn.split_once('/')?;
    let hi = u32::from_str_radix(hi.trim(), 16).ok()?;
    let lo = u32::from_str_radix(lo.trim(), 16).ok()?;
    Some((u64::from(hi) << 32) | u64::from(lo))
}

/// The same events, each closing a transaction of its own.
#[cfg(feature = "seeded")]
pub(super) fn every_event_committed(
    events: Vec<crate::source::cdc::ChangeEvent>,
) -> Vec<crate::source::cdc::ChangeEvent> {
    let committed = |e: crate::source::cdc::ChangeEvent| crate::source::cdc::ChangeEvent {
        committed: true,
        ..e
    };
    events.into_iter().map(committed).collect()
}

/// The end of the write-ahead log now: where a bounded run stops.
fn log_end(client: &mut Client) -> Result<Option<u64>> {
    use anyhow::Context as _;
    let lsn: String = client
        .query_typed_one("SELECT pg_current_wal_lsn()::pg_catalog.text", &[])
        .pg()
        .context(
            "bounded (until_current) CDC pins its ceiling with pg_current_wal_lsn(), \
             which is unavailable during recovery — on a standby, stream continuously \
             (until_current: false) or point the source at the primary",
        )?
        .get(0);
    Ok(parse_lsn(&lsn))
}

/// How long to wait before asking again whether the older transactions have ended.
const OLDER_TX_WAIT: std::time::Duration = std::time::Duration::from_millis(100);

/// The end of the log now, returned once every transaction open at that moment has ended, as the creation of a slot waits.
fn visible_log_end(client: &mut Client) -> Result<String> {
    let end: String = client
        .query_typed_one(
            "SELECT (CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn() \
             ELSE pg_current_wal_lsn() END)::pg_catalog.text",
            &[],
        )
        .pg()?
        .get(0);
    let next: i64 = client
        .query_typed_one("SELECT txid_snapshot_xmax(txid_current_snapshot())", &[])
        .pg()?
        .get(0);
    let mut told = false;
    loop {
        let ended: bool = client
            .query_typed_one(
                "SELECT txid_snapshot_xmin(txid_current_snapshot()) >= $1",
                &[(&next, Type::INT8)],
            )
            .pg()?
            .get(0);
        if ended {
            return Ok(end);
        }
        if !told {
            told = true;
            log::warn!(target: "rivet::source::postgres::cdc",
                "pg cdc: the baseline waits for the transactions that were open when the run began");
        }
        std::thread::sleep(OLDER_TX_WAIT);
    }
}

/// Move the slot of `stream` past every change committed so far, once a new snapshot sees them all.
pub(in crate::source::postgres) fn skip_to_now(
    stream: &mut crate::source::postgres::cdc::PgChangeStream,
    kept: Option<&dyn PositionStore>,
) -> Result<()> {
    let now = visible_log_end(&mut stream.client)?;
    if let Some(kept) = kept {
        kept.save(&ReadTo::anchor(confirmed_at(&now)))?;
    }
    stream.advance_slot(&now)
}

/// Where a stream opened now stops: a bounded one at the log's end and its marker, another nowhere.
pub(super) fn opening_window(client: &mut Client, slot: &str, mode: DrainMode) -> Result<Window> {
    let (bound, barrier) = match mode.is_bounded() {
        true => (log_end(client)?, emit_barrier(client, slot)),
        false => (None, None),
    };
    Ok(Window {
        bound,
        barrier,
        frontier: 0,
        frontier_text: None,
        owed_through: None,
        exhausted: false,
        moved: false,
    })
}

/// Write the marker a bounded run drains to; `None` when the server refuses it and the log's end has to do.
fn emit_barrier(client: &mut Client, slot: &str) -> Option<String> {
    let nonce = format!("{}-{}", slot, run_nonce());
    match client.query_typed(
        "SELECT pg_logical_emit_message(false, $1, $2), txid_current()",
        &[(&BARRIER_PREFIX, Type::TEXT), (&nonce, Type::TEXT)],
    ) {
        Ok(_) => Some(nonce),
        Err(e) => {
            log::warn!(target: "rivet::source::postgres::cdc",
                "pg cdc: could not emit the drain barrier ({e}); falling back to \
             the pg_current_wal_lsn() ceiling, which stops at the first commit \
             past an open-time snapshot rather than at an exact marker. The \
             run still terminates and loses nothing — the boundary is just \
             approximate."
            );
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::source::cdc::DrainMode;
    use crate::source::postgres::cdc::window::{
        TxDisposition, is_barrier_line, is_standalone_message, later_lsn, opening_window,
        owed_after_ack, owed_after_yield, past_the_bound, tx_disposition,
    };

    /// A position is past the bound only when there is one and it lies strictly beyond it.
    #[test]
    fn a_position_is_past_the_bound_only_strictly_beyond_one() {
        assert!(past_the_bound("0/11", Some(0x10)));
        assert!(!past_the_bound("0/10", Some(0x10)));
        assert!(!past_the_bound("0/F", Some(0x10)));
        assert!(!past_the_bound("FF/0", None));
        assert!(!past_the_bound("not an lsn", Some(0x10)));
    }

    /// Only a message outside a transaction is a span of its own; a transactional one rides its commit.
    #[test]
    fn only_a_non_transactional_message_stands_alone() {
        assert!(is_standalone_message(
            "message: transactional: 0 prefix: rivet, sz: 20 content:rivet-barrier-abc123"
        ));
        assert!(is_standalone_message(
            "message: transactional: 0 prefix: other-tool, sz: 1 content:x"
        ));
        assert!(!is_standalone_message(
            "message: transactional: 1 prefix: rivet, sz: 1 content:x"
        ));
        assert!(!is_standalone_message(
            "table public.t: INSERT: v[text]:'message: transactional: 0 prefix'"
        ));
    }

    #[test]
    fn only_rivets_own_barrier_with_this_nonce_ends_a_drain() {
        let real = "message: transactional: 0 prefix: rivet, sz: 20 content:rivet-barrier-abc123";
        assert!(is_barrier_line(real, "rivet-barrier-abc123"));

        assert!(
            !is_barrier_line(real, "rivet-barrier-DIFFERENT"),
            "the nonce is the only thing separating one cycle's barrier from the next"
        );

        assert!(
            !is_barrier_line(
                "message: transactional: 0 prefix: someone_else, sz: 20 content:rivet-barrier-abc123",
                "rivet-barrier-abc123"
            ),
            "a foreign prefix must never end a rivet drain, whatever it carries"
        );

        assert!(!is_barrier_line(
            "message: transactional: 0 prefix: rivet_other, sz: 20 content:rivet-barrier-abc123",
            "rivet-barrier-abc123"
        ));

        for line in [
            "table public.t: INSERT: id[integer]:1",
            "BEGIN 12345",
            "COMMIT 12345",
            "table public.t: UPDATE: old-key: id[integer]:1 new-tuple: id[integer]:2",
        ] {
            assert!(!is_barrier_line(line, "rivet-barrier-abc123"), "{line}");
        }

        assert!(
            !is_barrier_line(
                "table public.t: INSERT: id[integer]:1 note[text]:'prefix: rivet, sz: 20 content:rivet-barrier-abc123'",
                "rivet-barrier-abc123"
            ),
            "a ROW is never a barrier, however its values are spelled"
        );
        assert!(
            !is_barrier_line(
                "table public.t: INSERT: note[text]:'prefix: rivet, sz: 1 content:x'",
                "x"
            ),
            "even a minimal row rendering keeps its closing quote"
        );

        assert!(
            !is_barrier_line(
                "message: transactional: 0 prefix: rivet, sz: 24 content:rivet-barrier-abc123-x",
                "rivet-barrier-abc123"
            ),
            "a prefix-match on the content would let a longer nonce end the wrong drain"
        );
    }

    #[test]
    fn tx_disposition_bound_frontier_matrix() {
        use TxDisposition::*;
        assert_eq!(tx_disposition(10, 0, None), Yield);
        assert_eq!(tx_disposition(10, 10, None), AlreadyYielded);
        assert_eq!(tx_disposition(9, 10, None), AlreadyYielded);
        assert_eq!(tx_disposition(10, 0, Some(10)), Yield);
        assert_eq!(tx_disposition(11, 0, Some(10)), PastBound);
        assert_eq!(tx_disposition(11, 11, Some(10)), PastBound);
        assert_eq!(tx_disposition(0, 0, Some(10)), AlreadyYielded);
        assert_eq!(tx_disposition(0, 0, None), AlreadyYielded);
    }

    #[test]
    fn a_message_read_again_never_lowers_the_release_target() {
        let later = |held: Option<&str>, m: &str| later_lsn(held.map(str::to_string), m.into());
        assert_eq!(later(None, "0/10"), "0/10");
        assert_eq!(later(Some("0/20"), "0/10"), "0/20");
        assert_eq!(later(Some("0/10"), "0/20"), "0/20");
        assert_eq!(
            later(Some("1/0"), "0/FFFFFFFF"),
            "1/0",
            "ordered as positions, not as text"
        );
        assert_eq!(later(Some("0/9"), "0/10"), "0/10");
    }

    #[test]
    fn a_yielded_transaction_is_owed_only_when_it_carried_data() {
        assert_eq!(owed_after_yield(None, 7, 1, false), Some(7));
        assert_eq!(
            owed_after_yield(None, 7, 0, true),
            Some(7),
            "a spilled tail is data"
        );
        assert_eq!(owed_after_yield(Some(3), 7, 2, false), Some(7));
        assert_eq!(
            owed_after_yield(None, 7, 0, false),
            None,
            "an empty transaction owes nothing"
        );
        assert_eq!(
            owed_after_yield(Some(3), 7, 0, false),
            Some(3),
            "and keeps what was owed"
        );
    }

    #[test]
    fn an_ack_discharges_only_what_it_covers() {
        assert_eq!(
            owed_after_ack(Some(5), Some(4)),
            Some(5),
            "a mid-window ack leaves the rest owed"
        );
        assert_eq!(owed_after_ack(Some(5), Some(5)), None);
        assert_eq!(owed_after_ack(Some(5), Some(6)), None);
        assert_eq!(
            owed_after_ack(Some(5), None),
            Some(5),
            "an unparseable ack discharges nothing"
        );
        assert_eq!(owed_after_ack(None, Some(9)), None);
    }

    /// A bounded run stops at the log's end and at its marker, at the log's end alone when the marker is refused, and an endless one asks nothing.
    #[test]
    fn a_bounded_run_opens_with_the_end_of_the_log_and_its_marker() {
        use crate::connect::postgres::wire_recorder::{Answer, Script, answering_server, sent};
        let end = || Script {
            statement: "pg_current_wal_lsn()",
            params: vec![],
            columns: vec![25],
            rows: vec![vec![Some(b"1/2A".to_vec())]],
        };
        let marker = || Script {
            statement: "pg_logical_emit_message",
            params: vec![25, 25],
            columns: vec![25, 20],
            rows: vec![vec![Some(b"1/30".to_vec()), Some(vec![0; 8])]],
        };
        let end_at = Some(0x1_0000_002A);
        for (scripts, until_current, bound, marked, asked) in [
            (vec![end(), marker()], true, end_at, true, 2),
            (vec![end()], true, end_at, false, 2),
            (vec![], false, None, false, 0),
        ] {
            let (url, queries) = answering_server(Answer::Scripted(scripts));
            let mut client = crate::source::postgres::connect_client(&url, None).unwrap();
            let mode = DrainMode::from_until_current(until_current);
            let window = opening_window(&mut client, "orders_slot", mode).unwrap();
            drop(client);
            assert_eq!(window.bound, bound);
            let marker = window.barrier.unwrap_or_default();
            assert_eq!(marker.starts_with("orders_slot-"), marked, "{marker}");
            assert_eq!(sent(queries).len(), asked);
        }
    }
}
