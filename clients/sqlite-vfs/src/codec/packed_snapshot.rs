//! USS4 snapshot indexes. Pack trailers use the server's shared UPKL codec.

use ursula_headers::PackTrailer;

use super::Take;
use super::snapshot;
use super::snapshot::SnapshotFields;
use super::snapshot::SnapshotHeader;

pub const PREFIX: usize = snapshot::HEADER;
pub const HEADER: usize = 6;
pub const SEGMENT: usize = 21;
pub const PAGES_PER_SEGMENT: u16 = 64;

/// One independently compressed segment, in database page order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Segment {
    pub pack: u32,
    pub offset: u64,
    pub length: u32,
    pub pages: u8,
    pub crc: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Index {
    pub fields: SnapshotFields,
    pub pages: u32,
    pub segments: Vec<Segment>,
    pub packs: PackTrailer,
}

#[derive(Debug, thiserror::Error)]
pub enum IndexError {
    #[error("snapshot prefix: {0}")]
    Prefix(#[from] snapshot::SnapshotError),
    #[error("pack trailer: {0}")]
    Trailer(#[from] ursula_headers::HeaderError),
    #[error("invalid USS4 length or segment count")]
    Length,
    #[error("USS4 requires 64 pages per segment")]
    SegmentSize,
    #[error("invalid USS4 segment {index}")]
    Segment { index: usize },
    #[error("USS4 rest checksum {found:#010x}, expected {expected:#010x}")]
    Checksum { expected: u32, found: u32 },
}

pub fn segment_count(pages: u32) -> u32 {
    pages.div_ceil(u32::from(PAGES_PER_SEGMENT))
}

impl Index {
    fn validate(&self) -> Result<(), IndexError> {
        let length = self
            .segments
            .len()
            .checked_mul(SEGMENT)
            .and_then(|n| n.checked_add(PREFIX + HEADER))
            .and_then(|n| n.checked_add(self.packs.render().len()));
        if length.is_none_or(|n| n as u64 > ursula_headers::MAX_SNAPSHOT_BYTES)
            || u32::try_from(self.segments.len()).ok() != Some(segment_count(self.pages))
        {
            return Err(IndexError::Length);
        }
        let mut remaining = self.pages;
        for (index, segment) in self.segments.iter().enumerate() {
            let pages = remaining.min(u32::from(PAGES_PER_SEGMENT));
            if u32::from(segment.pages) != pages
                || segment.length == 0
                || usize::try_from(segment.pack)
                    .ok()
                    .is_none_or(|p| p >= self.packs.packs().len())
                || segment
                    .offset
                    .checked_add(u64::from(segment.length))
                    .is_none_or(|end| end > ursula_headers::MAX_SNAPSHOT_BYTES)
            {
                return Err(IndexError::Segment { index });
            }
            remaining = remaining.saturating_sub(pages);
        }
        Ok(())
    }

    pub fn encode(&self) -> Result<Vec<u8>, IndexError> {
        self.validate()?;
        let mut rest = Vec::new();
        rest.extend_from_slice(&PAGES_PER_SEGMENT.to_le_bytes());
        rest.extend_from_slice(&segment_count(self.pages).to_le_bytes());
        for segment in &self.segments {
            rest.extend_from_slice(&segment.pack.to_le_bytes());
            rest.extend_from_slice(&segment.offset.to_le_bytes());
            rest.extend_from_slice(&segment.length.to_le_bytes());
            rest.push(segment.pages);
            rest.extend_from_slice(&segment.crc.to_le_bytes());
        }
        rest.extend_from_slice(&self.packs.render());
        let mut out = snapshot::encode_prefix(
            &SnapshotHeader {
                fields: self.fields,
                pages: self.pages,
                crc: crc32c::crc32c(&rest),
            },
            b"USS4",
        );
        out.extend_from_slice(&rest);
        Ok(out)
    }

    pub fn decode(body: &[u8]) -> Result<Self, IndexError> {
        if body.len() as u64 > ursula_headers::MAX_SNAPSHOT_BYTES {
            return Err(IndexError::Length);
        }
        let (prefix, at) = snapshot::read_prefix_magic(body, b"USS4")?;
        let rest = body.get(at..).ok_or(IndexError::Length)?;
        let found = crc32c::crc32c(rest);
        if found != prefix.crc {
            return Err(IndexError::Checksum {
                expected: prefix.crc,
                found,
            });
        }
        let mut t = Take(rest);
        if t.u16().ok_or(IndexError::Length)? != PAGES_PER_SEGMENT {
            return Err(IndexError::SegmentSize);
        }
        let count = t.u32().ok_or(IndexError::Length)?;
        if count != segment_count(prefix.pages) {
            return Err(IndexError::Length);
        }
        let bytes = usize::try_from(count)
            .ok()
            .and_then(|n| n.checked_mul(SEGMENT))
            .ok_or(IndexError::Length)?;
        // Check every count against actual bytes before allocating.
        let mut entries = Take(t.bytes(bytes).ok_or(IndexError::Length)?);
        let trailer = t.rest();
        let (entries_bytes, end) = trailer
            .split_last_chunk::<{ ursula_headers::PACK_TRAILER_FIXED_BYTES }>()
            .ok_or(IndexError::Length)?;
        let end = PackTrailer::locate(end, trailer.len() as u64)?;
        let packs = PackTrailer::parse(end, entries_bytes)?;
        let mut segments = Vec::new();
        for _ in 0..count {
            segments.push(Segment {
                pack: entries.u32().ok_or(IndexError::Length)?,
                offset: entries.u64().ok_or(IndexError::Length)?,
                length: entries.u32().ok_or(IndexError::Length)?,
                pages: entries.u8().ok_or(IndexError::Length)?,
                crc: entries.u32().ok_or(IndexError::Length)?,
            });
        }
        let index = Self {
            fields: prefix.fields,
            pages: prefix.pages,
            segments,
            packs,
        };
        index.validate()?;
        Ok(index)
    }
}

#[cfg(test)]
pub(crate) mod tests;
