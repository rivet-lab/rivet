//! Deletion vectors: the row numbers of a data file that readers skip, as blobs of a Puffin file.

use anyhow::{OrCode as _, Result};
use roaring::RoaringTreemap;
use serde::Serialize;

use crate::error::codes;

/// The four bytes a Puffin file begins and ends with.
const PUFFIN: &[u8; 4] = b"PFA1";

/// The four bytes before the bitmap of a deletion vector.
const VECTOR: [u8; 4] = [0xD1, 0xD3, 0x39, 0x64];

/// The reserved field id of a row's number in its file.
const ROW_NUMBER_FIELD: i32 = 2_147_483_645;

/// The rows of one data file that readers skip.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Mask {
    pub(crate) data_file: String,
    pub(crate) rows: RoaringTreemap,
}

/// Where a vector is in its Puffin file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Place {
    pub(crate) offset: i64,
    pub(crate) len: i64,
}

/// The footer of a Puffin file.
#[derive(Serialize)]
struct Footer<'a> {
    blobs: [Blob<'a>; 1],
}

/// One blob of a Puffin file.
#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct Blob<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    fields: [i32; 1],
    snapshot_id: i64,
    sequence_number: i64,
    offset: i64,
    length: i64,
    properties: BlobProperties<'a>,
}

/// What a deletion vector's blob says of itself.
#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct BlobProperties<'a> {
    referenced_data_file: &'a str,
    cardinality: String,
}

/// The refusal of a vector that is not what its format says.
fn broken<T>(why: &str) -> Result<T> {
    rivet_bail!(
        codes::LOAD_MANIFEST_INCONSISTENT,
        "a deletion vector of the Iceberg table cannot be read: {why}"
    )
}

/// `rows` as the blob the Iceberg specification gives a deletion vector.
fn blob_of(rows: &RoaringTreemap) -> Result<Vec<u8>> {
    let mut body = VECTOR.to_vec();
    rows.serialize_into(&mut body)
        .or_code(&codes::RUN_PART_NOT_WRITTEN)?;
    let len = u32::try_from(body.len()).or_code(&codes::LOAD_FILE_LIMIT_EXCEEDED)?;
    let sum = crc32fast::hash(&body);
    let mut blob = len.to_be_bytes().to_vec();
    blob.append(&mut body);
    blob.extend_from_slice(&sum.to_be_bytes());
    Ok(blob)
}

/// The rows the blob `bytes` holds.
pub(crate) fn rows_of(bytes: &[u8]) -> Result<RoaringTreemap> {
    let Some((len, rest)) = bytes.split_first_chunk::<4>() else {
        return broken("it is shorter than its length field");
    };
    let Some((body, sum)) = rest.split_last_chunk::<4>() else {
        return broken("it is shorter than its checksum");
    };
    if usize::try_from(u32::from_be_bytes(*len)).ok() != Some(body.len()) {
        return broken("its length is not the one it states");
    }
    if crc32fast::hash(body) != u32::from_be_bytes(*sum) {
        return broken("its checksum does not match its bytes");
    }
    let Some(bitmap) = body.strip_prefix(&VECTOR) else {
        return broken("it does not begin with the magic bytes of a deletion vector");
    };
    RoaringTreemap::deserialize_from(bitmap).or_code(&codes::LOAD_MANIFEST_INCONSISTENT)
}

/// The Puffin file of `mask` alone, and where the vector is in it; DuckDB 1.5.5 reads the first vector of a file in place of the others.
pub(crate) fn puffin(mask: &Mask) -> Result<(Vec<u8>, Place)> {
    let size = |n: usize| i64::try_from(n).or_code(&codes::LOAD_FILE_LIMIT_EXCEEDED);
    let mut blob = blob_of(&mask.rows)?;
    let mut file = PUFFIN.to_vec();
    let place = Place {
        offset: size(file.len())?,
        len: size(blob.len())?,
    };
    file.append(&mut blob);
    let blobs = [Blob {
        kind: "deletion-vector-v1",
        fields: [ROW_NUMBER_FIELD],
        snapshot_id: -1,
        sequence_number: -1,
        offset: place.offset,
        length: place.len,
        properties: BlobProperties {
            referenced_data_file: &mask.data_file,
            cardinality: mask.rows.len().to_string(),
        },
    }];
    let footer = serde_json::to_vec(&Footer { blobs }).or_code(&codes::RUN_PART_NOT_WRITTEN)?;
    let footer_len = i32::try_from(footer.len()).or_code(&codes::LOAD_FILE_LIMIT_EXCEEDED)?;
    file.extend_from_slice(PUFFIN);
    file.extend_from_slice(&footer);
    file.extend_from_slice(&footer_len.to_le_bytes());
    file.extend_from_slice(&[0; 4]);
    file.extend_from_slice(PUFFIN);
    Ok((file, place))
}

#[cfg(test)]
mod tests {
    use roaring::RoaringTreemap;

    use crate::error::{codes, registered_code};
    use crate::iceberg::vector::{Mask, blob_of, puffin, rows_of};

    /// A vector is read back from the place given for it.
    #[test]
    fn a_vector_is_read_back_from_its_place() {
        for rows in [&[0, 7][..], &[1, 1 << 33]] {
            let mask = Mask {
                data_file: "a".to_string(),
                rows: rows.iter().copied().collect(),
            };
            let (file, place) = puffin(&mask).unwrap();
            let from = usize::try_from(place.offset).unwrap();
            let to = from + usize::try_from(place.len).unwrap();
            assert_eq!(rows_of(&file[from..to]).unwrap(), mask.rows);
            assert!(file.starts_with(b"PFA1") && file.ends_with(b"PFA1"));
        }
    }

    /// A vector with a changed byte or a missing tail is refused, never read as fewer rows.
    #[test]
    fn a_damaged_vector_is_refused() {
        let blob = blob_of(&RoaringTreemap::from_iter([3, 5])).unwrap();
        let mut flipped = blob.clone();
        *flipped.last_mut().unwrap() ^= 1;
        let mut magic = blob.clone();
        magic[4] ^= 1;
        for bad in [&flipped[..], &magic, &blob[..blob.len() - 1], &blob[..3]] {
            let code = registered_code(&rows_of(bad).unwrap_err()).unwrap().id;
            assert_eq!(code, codes::LOAD_MANIFEST_INCONSISTENT.id);
        }
    }

    /// The footer describes the vector as the Puffin specification asks: no snapshot, its file and its count.
    #[test]
    fn the_footer_describes_the_vector() {
        let mask = Mask {
            data_file: "gs://b/a.parquet".to_string(),
            rows: [1, 4].into_iter().collect(),
        };
        let (file, place) = puffin(&mask).unwrap();
        let end = file.len() - 12;
        let from = 8 + usize::try_from(place.len).unwrap();
        let footer: serde_json::Value = serde_json::from_slice(&file[from..end]).unwrap();
        let want = serde_json::json!({"blobs": [{
            "type": "deletion-vector-v1",
            "fields": [2_147_483_645],
            "snapshot-id": -1,
            "sequence-number": -1,
            "offset": place.offset,
            "length": place.len,
            "properties": {"referenced-data-file": "gs://b/a.parquet", "cardinality": "2"},
        }]});
        assert_eq!(footer, want);
    }
}
