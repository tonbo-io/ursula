//! The 56-byte prefix of a `USS4` snapshot index ([`super::packed_snapshot`]), published at
//! `{stream}/snapshot/{W}`: what a replay of the stream after the snapshot needs.
//!
//! ```text
//! "USS4" | u64 W | u64 epoch | [16] lineage | u64 position | u32 pages | u32 crc32c(rest)
//!        | u32 crc32c(prefix)
//! ```
//!
//! `W` is the stream offset the image reflects: every frame before it applied, none after.
//! `epoch` is the highest producer epoch claimed before `W` (retention may trim the claims
//! themselves). `(lineage, position)` is the last commit included. The image is `pages` x 4 KiB,
//! byte-identical to a file built by replaying the stream up to `W`. The prefix carries its own
//! checksum, so the `410` rule verifies it without reading the rest of the index.

use ursula_headers::Epoch;
use ursula_headers::Offset;

use super::Take;
use crate::ids::CommitId;
use crate::ids::Lineage;
use crate::ids::Position;

const MAGIC: &[u8; 4] = b"USS4";
/// The prefix's length.
pub const HEADER: usize = 56;

/// What the snapshot thread knows of a snapshot before it reads the image.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotFields {
    /// `W`, the stream offset the image reflects.
    pub offset: Offset,
    /// The highest epoch claimed before `offset`.
    pub epoch: Epoch,
    /// The last commit included.
    pub last: CommitId,
}

/// A prefix: the fields, the image's page count and the checksum of the rest of the index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotHeader {
    pub fields: SnapshotFields,
    pub pages: u32,
    pub crc: u32,
}

#[derive(Debug, thiserror::Error)]
pub enum SnapshotError {
    /// A snapshot of another minor version's format (an incompatible change bumps the magic).
    #[error(
        "snapshot magic \"{}\": this extension reads \"USS4\" snapshots, and \"USS3\" ones of \
         the 0.11 extension, so the snapshot was taken by an extension of another minor version",
        .found.escape_ascii()
    )]
    Magic { found: Vec<u8> },
    #[error("snapshot header cut short: {len} bytes")]
    HeaderTruncated { len: usize },
    #[error("snapshot header: epoch {0}")]
    Epoch(#[source] ursula_headers::HeaderError),
    #[error("snapshot header checksum {found:#010x}, expected {expected:#010x}")]
    HeaderChecksum { expected: u32, found: u32 },
}

/// The prefix of `h`, with its own checksum.
pub(super) fn encode_prefix(h: &SnapshotHeader) -> Vec<u8> {
    let mut out = Vec::with_capacity(HEADER);
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&h.fields.offset.get().to_le_bytes());
    out.extend_from_slice(&h.fields.epoch.get().to_le_bytes());
    out.extend_from_slice(&h.fields.last.lineage.0);
    out.extend_from_slice(&h.fields.last.position.0.to_le_bytes());
    out.extend_from_slice(&h.pages.to_le_bytes());
    out.extend_from_slice(&h.crc.to_le_bytes());
    let crc = crc32c::crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    out
}

/// The prefix's fields and where the rest of the index starts, its own checksum verified.
pub fn read_prefix(body: &[u8]) -> Result<(SnapshotHeader, usize), SnapshotError> {
    read_prefix_of(body, MAGIC)
}

/// The fields of a snapshot's first 56 bytes, its own checksum verified, whether a `USS4` index or
/// a `USS3` body of one image ([`super::snapshot_v3`]), whose header has the same layout. It is all
/// the `410` rule reads of a snapshot.
pub fn read_any_prefix(body: &[u8]) -> Result<(SnapshotHeader, usize), SnapshotError> {
    match body.get(..4) {
        Some(magic) if magic == super::snapshot_v3::MAGIC => {
            read_prefix_of(body, super::snapshot_v3::MAGIC)
        }
        _ => read_prefix_of(body, MAGIC),
    }
}

/// [`read_prefix`] of a header that starts with `magic`.
pub(crate) fn read_prefix_of(
    body: &[u8],
    expected_magic: &[u8; 4],
) -> Result<(SnapshotHeader, usize), SnapshotError> {
    let truncated = || SnapshotError::HeaderTruncated { len: body.len() };
    let mut t = Take(body);
    let Some(magic) = t.array::<4>() else {
        return Err(if expected_magic.starts_with(body) {
            truncated()
        } else {
            SnapshotError::Magic {
                found: body.to_vec(),
            }
        });
    };
    if &magic != expected_magic {
        return Err(SnapshotError::Magic {
            found: magic.to_vec(),
        });
    }
    let mut take = || {
        let offset = Offset::from_u64(t.u64()?);
        let epoch = t.u64()?;
        let last = CommitId {
            lineage: Lineage(t.array()?),
            position: Position(t.u64()?),
        };
        Some((offset, epoch, last, t.u32()?, t.u32()?, t.u32()?))
    };
    let (offset, epoch, last, pages, crc, found) = take().ok_or_else(truncated)?;
    let expected = crc32c::crc32c(body.get(..HEADER.saturating_sub(4)).unwrap_or_default());
    if found != expected {
        return Err(SnapshotError::HeaderChecksum { expected, found });
    }
    let header = SnapshotHeader {
        fields: SnapshotFields {
            offset,
            epoch: Epoch::try_from(epoch).map_err(SnapshotError::Epoch)?,
            last,
        },
        pages,
        crc,
    };
    Ok((header, HEADER))
}
