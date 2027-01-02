//! A held row as it is written to disk and read back.

use crate::error::Result;
use crate::scalar::{to_u32, to_usize};

/// Wire budget per peek: the sink's ack cadence (the part rollover), clamped to the `pg_logical_slot_peek_changes` int4 arg.
pub(super) fn wire_budget(peek: crate::source::cdc::PeekBound) -> i32 {
    i32::try_from(peek.rows_capped()).unwrap_or(i32::MAX)
}

/// Frame one raw wire row — `(lsn, data)` — as spill bytes.
pub(super) fn encode_wire_row(lsn: &str, data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + lsn.len() + data.len());
    out.extend_from_slice(&to_u32(lsn.len()).to_be_bytes());
    out.extend_from_slice(lsn.as_bytes());
    out.extend_from_slice(data);
    out
}

/// Inverse of [`encode_wire_row`].
pub(super) fn wire_frame(rec: &[u8]) -> Result<(String, &[u8])> {
    let Some((width, body)) = rec.split_first_chunk() else {
        crate::rivet_bail!(
            crate::error::codes::INTERNAL_SPILL,
            "pg cdc spill: a record of {} bytes holds no frame",
            rec.len()
        );
    };
    let n = to_usize(u32::from_be_bytes(*width));
    let (lsn, data) = body.split_at_checked(n).ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::INTERNAL_SPILL,
            format!(
                "pg cdc spill: a record declares a {n}-byte lsn the {}-byte frame \
                 does not hold",
                rec.len()
            ),
        )
    })?;
    let lsn = std::str::from_utf8(lsn).map_err(|e| {
        crate::error::coded(
            crate::error::codes::INTERNAL_SPILL,
            format!("pg cdc spill: the lsn is not utf-8: {e}"),
        )
    })?;
    Ok((lsn.to_string(), data))
}

/// What stands in a line for bytes that are not UTF-8: characters Unicode gives no meaning.
pub(in crate::source::postgres) const BROKEN: &str = "\u{FDD0}\u{10FFFF}\u{FDD0}";

/// The text of a `test_decoding` row's payload, [`BROKEN`] in place of bytes that are not UTF-8.
pub(super) fn wire_text(data: &[u8]) -> Result<String> {
    let mut text = String::with_capacity(data.len());
    for chunk in data.utf8_chunks() {
        text.push_str(chunk.valid());
        if !chunk.invalid().is_empty() {
            text.push_str(BROKEN);
        }
    }
    Ok(text)
}

/// A framed `test_decoding` row.
pub(super) fn decode_wire_row(rec: &[u8]) -> Result<(String, String)> {
    let (lsn, data) = wire_frame(rec)?;
    Ok((lsn, wire_text(data)?))
}

#[cfg(test)]
mod tests {
    use crate::source::postgres::cdc::spill::{decode_wire_row, encode_wire_row, wire_budget};

    #[test]
    fn wire_budget_is_the_ack_cadence_clamped_to_int4() {
        use crate::source::cdc::PeekBound;
        assert_eq!(wire_budget(PeekBound::Sized(100_000)), 100_000);
        assert_eq!(wire_budget(PeekBound::Sized(0)), 1);
        assert_eq!(wire_budget(PeekBound::Unbounded), i32::MAX);
    }

    /// The wire-row codec round-trips text that would break any delimiter.
    #[test]
    fn a_wire_row_round_trips_through_the_spill_frame() {
        let cases: &[(&str, &str)] = &[
            ("0/16B2E00", "table public.t: INSERT: id[integer]:1"),
            (
                "0/16B2E00",
                "table public.t: INSERT: v[text]:'line1\nline2\tand\u{0}more'",
            ),
            ("0/1", "table public.t: INSERT: v[text]:'Ω≈ç√∫˜µ 日本語'"),
            ("0/1", ""),
        ];
        for (lsn, data) in cases {
            let back = decode_wire_row(&encode_wire_row(lsn, data.as_bytes())).expect("decode");
            assert_eq!(
                (back.0.as_str(), back.1.as_str()),
                (*lsn, *data),
                "the frame must be transparent to the payload"
            );
        }
    }

    /// A frame that does not hold what it declares is an ERROR, never a partial row.
    #[test]
    fn a_malformed_spill_frame_is_refused() {
        assert!(
            decode_wire_row(b"\x00\x00").is_err(),
            "too short to hold a length at all"
        );
        assert!(
            decode_wire_row(&[0, 0, 0, 99, b'a', b'b']).is_err(),
            "declares a 99-byte lsn in a 6-byte record"
        );
    }
}
