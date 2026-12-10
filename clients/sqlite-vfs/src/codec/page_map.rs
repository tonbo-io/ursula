//! UPM1 durable page presence and snapshot reference. Callers fsync the db before publishing
//! this map, then append BASE only after this map and its directory are durable (F2).

use std::fs::File;
use std::fs::OpenOptions;
use std::io;
use std::io::Write;
use std::path::Path;

use ursula_headers::Incarnation;
use ursula_headers::Offset;
use ursula_headers::SnapshotDigest;
use ursula_headers::SnapshotRef;

use super::Take;
use super::packed_snapshot::segment_count;
use crate::ids::GenId;
use crate::ids::Lineage;
use crate::ids::Position;

pub const HEADER: usize = 129;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Reference {
    pub snapshot: SnapshotRef,
    pub token: Incarnation,
    pub position: Position,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageMap {
    pub lineage: Lineage,
    pub base: SnapshotRef,
    pub reference: Option<Reference>,
    pub pages: u32,
    pub fetch_limit: u32,
    /// Page 1 is the least significant bit of the first byte. Padding bits are zero.
    pub present: Vec<u8>,
    pub last_written: Vec<Position>,
}

#[derive(Debug, thiserror::Error)]
pub enum PageMapError {
    #[error("invalid UPM1 magic, length, count or field")]
    Invalid,
    #[error("UPM1 header checksum mismatch")]
    HeaderChecksum,
    #[error("UPM1 body checksum mismatch")]
    BodyChecksum,
    #[error("UPM1 token: {0}")]
    Token(#[from] ursula_headers::HeaderError),
    #[error("publish page map: {0}")]
    Io(#[from] io::Error),
}

fn bitmap_len(pages: u32) -> usize {
    // u32 / 8 fits even a 32-bit usize.
    pages.div_ceil(8) as usize
}

impl PageMap {
    pub fn is_present(&self, page: u32) -> bool {
        page > 0
            && self
                .present
                .get((page.saturating_sub(1) / 8) as usize)
                .is_some_and(|b| b & (1 << (page.saturating_sub(1) % 8)) != 0)
    }

    pub fn set_present(&mut self, page: u32) {
        if page > 0
            && page <= self.pages
            && let Some(b) = self.present.get_mut((page.saturating_sub(1) / 8) as usize)
        {
            *b |= 1 << (page.saturating_sub(1) % 8);
        }
    }

    /// Changes applied by one log record, including zero-filled regrowth.
    pub fn record(
        &mut self,
        pages: u32,
        written: impl IntoIterator<Item = u32>,
        position: Position,
    ) {
        let previous = self.pages;
        self.present.resize(bitmap_len(pages), 0);
        self.last_written
            .resize(segment_count(pages) as usize, position);
        self.pages = pages;
        self.fetch_limit = self.fetch_limit.min(pages);
        if pages != previous {
            let first = previous.min(pages) / 64;
            for segment in first..segment_count(pages) {
                if let Some(p) = self.last_written.get_mut(segment as usize) {
                    *p = (*p).max(position);
                }
            }
            for page in previous.saturating_add(1)..=pages {
                self.set_present(page);
            }
            if pages > 0
                && let Some(p) = self
                    .last_written
                    .get_mut((pages.saturating_sub(1) / 64) as usize)
            {
                *p = (*p).max(position);
            }
        }
        for page in written {
            self.set_present(page);
            if page > 0
                && let Some(p) = self
                    .last_written
                    .get_mut((page.saturating_sub(1) / 64) as usize)
            {
                *p = (*p).max(position);
            }
        }
        if !pages.is_multiple_of(8)
            && let Some(b) = self.present.last_mut()
        {
            *b &= (1_u8 << (pages % 8)).saturating_sub(1);
        }
    }

    fn validate(&self) -> Result<(), PageMapError> {
        if self.fetch_limit > self.pages
            || self.present.len() != bitmap_len(self.pages)
            || u32::try_from(self.last_written.len()).ok() != Some(segment_count(self.pages))
        {
            return Err(PageMapError::Invalid);
        }
        // Absent pages must have a base source; bits beyond the image are not pages.
        for (index, byte) in self.present.iter().enumerate() {
            let first = (index as u64).saturating_mul(8);
            for bit in 0..8_u32 {
                let page = first.saturating_add(u64::from(bit)).saturating_add(1);
                let present = byte & (1_u8 << bit) != 0;
                if (page > u64::from(self.pages) && present)
                    || (page > u64::from(self.fetch_limit)
                        && page <= u64::from(self.pages)
                        && !present)
                {
                    return Err(PageMapError::Invalid);
                }
            }
        }
        Ok(())
    }

    pub fn encode(&self) -> Result<Vec<u8>, PageMapError> {
        self.validate()?;
        let mut out = Vec::new();
        out.extend_from_slice(b"UPM1");
        out.extend_from_slice(&self.lineage.0);
        out.extend_from_slice(&self.base.offset.get().to_le_bytes());
        out.extend_from_slice(self.base.digest.as_bytes());
        out.push(u8::from(self.reference.is_some()));
        match self.reference {
            Some(reference) => {
                out.extend_from_slice(&reference.snapshot.offset.get().to_le_bytes());
                out.extend_from_slice(reference.snapshot.digest.as_bytes());
                out.extend_from_slice(&reference.token.get().to_le_bytes());
                out.extend_from_slice(&reference.position.0.to_le_bytes());
            }
            None => out.extend_from_slice(&[0; 56]),
        }
        out.extend_from_slice(&self.pages.to_le_bytes());
        out.extend_from_slice(&self.fetch_limit.to_le_bytes());
        out.extend_from_slice(&crc32c::crc32c(&out).to_le_bytes());
        let mut body = self.present.clone();
        for position in &self.last_written {
            body.extend_from_slice(&position.0.to_le_bytes());
        }
        let crc = crc32c::crc32c(&body);
        out.extend_from_slice(&body);
        out.extend_from_slice(&crc.to_le_bytes());
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, PageMapError> {
        let (header, rest) = bytes
            .split_at_checked(HEADER)
            .ok_or(PageMapError::Invalid)?;
        let (checked, crc) = header
            .split_last_chunk::<4>()
            .ok_or(PageMapError::Invalid)?;
        if crc32c::crc32c(checked) != u32::from_le_bytes(*crc) {
            return Err(PageMapError::HeaderChecksum);
        }
        let mut t = Take(checked);
        if t.array::<4>() != Some(*b"UPM1") {
            return Err(PageMapError::Invalid);
        }
        let lineage = Lineage(t.array().ok_or(PageMapError::Invalid)?);
        let base = SnapshotRef {
            offset: Offset::from_u64(t.u64().ok_or(PageMapError::Invalid)?),
            digest: SnapshotDigest::from_bytes(t.array().ok_or(PageMapError::Invalid)?),
        };
        let has_ref = t.u8().ok_or(PageMapError::Invalid)?;
        let reference_bytes = t.bytes(56).ok_or(PageMapError::Invalid)?;
        let reference = match has_ref {
            0 if reference_bytes.iter().all(|b| *b == 0) => None,
            1 => {
                let mut r = Take(reference_bytes);
                Some(Reference {
                    snapshot: SnapshotRef {
                        offset: Offset::from_u64(r.u64().ok_or(PageMapError::Invalid)?),
                        digest: SnapshotDigest::from_bytes(r.array().ok_or(PageMapError::Invalid)?),
                    },
                    token: Incarnation::try_from(r.u64().ok_or(PageMapError::Invalid)?)?,
                    position: Position(r.u64().ok_or(PageMapError::Invalid)?),
                })
            }
            _ => return Err(PageMapError::Invalid),
        };
        let pages = t.u32().ok_or(PageMapError::Invalid)?;
        let fetch_limit = t.u32().ok_or(PageMapError::Invalid)?;
        let (body, crc) = rest.split_last_chunk::<4>().ok_or(PageMapError::Invalid)?;
        let expected_len = bitmap_len(pages)
            .checked_add(
                (segment_count(pages) as usize)
                    .checked_mul(8)
                    .ok_or(PageMapError::Invalid)?,
            )
            .ok_or(PageMapError::Invalid)?;
        if body.len() != expected_len {
            return Err(PageMapError::Invalid);
        }
        if crc32c::crc32c(body) != u32::from_le_bytes(*crc) {
            return Err(PageMapError::BodyChecksum);
        }
        let mut t = Take(body);
        let present = t
            .bytes(bitmap_len(pages))
            .ok_or(PageMapError::Invalid)?
            .to_vec();
        let mut last_written = Vec::new();
        for _ in 0..segment_count(pages) {
            last_written.push(Position(t.u64().ok_or(PageMapError::Invalid)?));
        }
        let map = Self {
            lineage,
            base,
            reference,
            pages,
            fetch_limit,
            present,
            last_written,
        };
        map.validate()?;
        Ok(map)
    }

    /// Temp file in the target directory, fsync, atomic replace, then directory fsync.
    /// The caller serializes map writers for this generation.
    pub fn write_atomic(&self, path: &Path) -> Result<(), PageMapError> {
        Self::write_encoded(&self.encode()?, path)
    }

    /// Writes `bytes`, an [`encode`](Self::encode)d map, to `path` atomically: a synced temp file
    /// renamed over it, then the directory synced. Callers encode under the lock that guards the
    /// map and write without it.
    pub fn write_encoded(bytes: &[u8], path: &Path) -> Result<(), PageMapError> {
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let dir = File::open(parent)?;
        let temp = parent.join(format!(".upm-{}.tmp", GenId::random()?.hex()));
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp)?;
        let result = (|| -> io::Result<()> {
            file.write_all(bytes)?;
            file.sync_all()?;
            std::fs::rename(&temp, path)?;
            crate::config::abort_at(crate::config::Step::MapRenamed);
            dir.sync_all()
        })();
        if result.is_err() {
            // The temp file has no authority; preserve the original operation's error.
            if let Err(_cleanup) = std::fs::remove_file(&temp) {}
        }
        result.map_err(PageMapError::Io)
    }
}

#[cfg(test)]
pub(crate) mod tests;
