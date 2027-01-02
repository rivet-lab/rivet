//! One manifest part against the object a listing shows at its key: the one comparison `validate`, `--resume` and `load` share.

use crate::destination::ObjectMeta;
use crate::manifest::ManifestPart;

/// Normalise a stored MD5 to its 16 raw digest bytes so encodings from different backends compare equal.
pub fn md5_digest_bytes(s: &str) -> Option<[u8; 16]> {
    if s.len() == 32 && s.bytes().all(|b| b.is_ascii_hexdigit()) {
        let mut out = [0u8; 16];
        for (i, slot) in out.iter_mut().enumerate() {
            *slot = u8::from_str_radix(s.get(i * 2..i * 2 + 2)?, 16).ok()?;
        }
        return Some(out);
    }
    use base64::Engine as _;
    let decoded = base64::engine::general_purpose::STANDARD.decode(s).ok()?;
    decoded.try_into().ok()
}

/// Presence verdict for one committed manifest part against the listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartPresence {
    /// Object exists and its size matches the manifest.
    Present { md5_verified: bool },
    /// Manifest declares the part but no object exists at its key.
    Missing,
    /// Object exists but its size differs from the manifest's record.
    SizeMismatch { expected: u64, actual: u64 },
    /// Object exists at the recorded size, but the listing reports another content MD5.
    ChecksumMismatch { expected: String, actual: String },
}

impl ManifestPart {
    /// What the destination holds of this part: `object` is the listed object at its key, if any.
    pub fn presence_of(&self, object: Option<&ObjectMeta>) -> PartPresence {
        let Some(object) = object else {
            return PartPresence::Missing;
        };
        if object.size_bytes != self.size_bytes {
            return PartPresence::SizeMismatch {
                expected: self.size_bytes,
                actual: object.size_bytes,
            };
        }
        let recorded = md5_digest_bytes(&self.content_md5);
        let stored = object.content_md5.as_deref().and_then(md5_digest_bytes);
        match (recorded, stored) {
            (Some(a), Some(b)) if a != b => PartPresence::ChecksumMismatch {
                expected: self.content_md5.clone(),
                actual: object.content_md5.clone().unwrap_or_default(),
            },
            (Some(_), Some(_)) => PartPresence::Present { md5_verified: true },
            _ => PartPresence::Present {
                md5_verified: false,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::manifest::presence::md5_digest_bytes;

    /// Hex and base64 of one digest read the same; a text of the length of a hex digest that is not one reads as none.
    #[test]
    fn a_digest_is_read_from_hex_and_base64_only() {
        let digest: [u8; 16] = *b"\x0a\x0a\x0a\x0a\x0a\x0a\x0a\x0a\x0a\x0a\x0a\x0a\x0a\x0a\x0a\x0a";
        for text in ["0a".repeat(16), "CgoKCgoKCgoKCgoKCgoKCg==".to_string()] {
            assert_eq!(md5_digest_bytes(&text), Some(digest), "{text}");
        }
        for text in ["+a".repeat(16), "0a".repeat(15), String::new()] {
            assert_eq!(md5_digest_bytes(&text), None, "{text}");
        }
    }
}
