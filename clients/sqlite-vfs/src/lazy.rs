//! Sparse generation cache. The fill lock serializes fills with main-db writes and resets.
//! Fills publish presence only after all their writes are fdatasynced.

#![expect(
    clippy::arithmetic_side_effects,
    reason = "page and segment arithmetic is bounded by the validated USS4 and UPM1 codecs"
)]

use std::fs::File;
use std::io;
use std::io::Read;
use std::os::unix::fs::FileExt;
use std::path::Path;

use ursula_headers::Incarnation;
use ursula_headers::Offset;
use ursula_headers::SnapshotRef;

use crate::codec::PAGE;
use crate::codec::digest::SnapshotDigester;
use crate::codec::marker;
use crate::codec::packed_snapshot::Index;
use crate::codec::packed_snapshot::Segment;
use crate::codec::page_map::PageMap;
use crate::codec::page_map::Reference;
use crate::error::ErrorKind;
use crate::generation::Generation;
use crate::ids::Lineage;
use crate::ids::Position;
use crate::replicator::ResetKind;

pub(crate) const DEFAULT_PAGE_FETCH_MS: u64 = 30_000;

/// Database bytes of a segment, 64 pages.
pub(crate) const SEGMENT_BYTES: u64 = 64 * PAGE as u64;

/// The most neighbouring segments one fill reads, 4 MiB of pages: a read costs a round trip and an
/// object read whatever its size, so one segment at a time fetches a large database at 256 KiB per
/// round trip.
pub(crate) const RUN_SEGMENTS: u32 = 16;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum FetchError {
    #[error(
        "the reader's absent pages no longer have a snapshot at its acknowledged offset; reopen"
    )]
    Stale,
    #[error("the binding retired")]
    Retired,
    #[error("page fetch unavailable: {0}")]
    Unavailable(String),
    #[error("the binding reset ({0:?})")]
    Reset(ResetKind),
}

impl FetchError {
    pub(crate) fn kind(&self) -> ErrorKind {
        match self {
            Self::Stale => ErrorKind::Reset(ResetKind::Stale),
            Self::Unavailable(_) | Self::Retired => ErrorKind::Unavailable,
            Self::Reset(kind) => ErrorKind::Reset(*kind),
        }
    }

    /// The reset this error leaves its binding in. A reader whose absent pages lost their snapshot
    /// is `stale`, so its reopen builds or catches up a new generation instead of reviving this one.
    pub(crate) fn resets(&self) -> Option<ResetKind> {
        match self {
            Self::Stale => Some(ResetKind::Stale),
            Self::Unavailable(_) | Self::Retired => None,
            Self::Reset(kind) => Some(*kind),
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct Cache {
    pub(crate) map: Option<PageMap>,
    /// A re-key owns absent-page sourcing until its map and new log token are durable.
    pub(crate) rekeying: bool,
    /// WAL size transitions not covered by a complete checkpoint yet. Checkpoints may coalesce
    /// a shrink and regrow to the same final size, so their low water must survive that coalescing.
    size_changes: Vec<(Position, u32)>,
    logical_pages: Option<u32>,
    /// A damaged map must never make holes look like present zero pages.
    pub(crate) invalid: Option<String>,
    pub(crate) fetched_bytes: u64,
    pub(crate) errors: u64,
    pub(crate) error: Option<FetchError>,
    /// The last index a fill verified, so later segments of its snapshot fetch only their pack
    /// range: no HEAD and no index download until a refusal or a release.
    pub(crate) index: Option<CachedIndex>,
    pub(crate) reads: Reads,
}

/// How many neighbouring segments the binding's next fill reads. A large read makes the most of a
/// round trip, and whoever waits for one of its pages waits for all of it: so it grows with what
/// the link carries in [`FAST_READ_MS`], and a page read by itself reads its one segment.
#[derive(Debug)]
pub(crate) struct Reads {
    /// The most segments a fill reads now.
    most: u32,
    /// The segment after the last run a read waited for, and the length that read asked for.
    next: u32,
    length: u32,
}

/// A pack read of [`Reads::most`] segments this quick doubles it. Twice as long is still no slow
/// read, so a link that limits the bytes settles; and a lone segment from another continent, about
/// 300 ms with its object read, is quick.
const FAST_READ_MS: u64 = 400;
/// A pack read this slow leaves half of what it read as the most.
const SLOW_READ_MS: u64 = 1_000;

impl Default for Reads {
    fn default() -> Self {
        Self {
            most: 1,
            next: 0,
            length: 1,
        }
    }
}

impl Reads {
    /// A pack read of `count` segments took `ms`.
    pub(crate) fn read(&mut self, count: u32, ms: u64) {
        if ms >= SLOW_READ_MS {
            self.most = self.most.min(count / 2).max(1);
        } else if ms <= FAST_READ_MS && count >= self.most {
            self.most = self.most.saturating_mul(2).min(RUN_SEGMENTS);
        }
    }

    /// A fill failed: the next one asks for little.
    pub(crate) fn failed(&mut self) {
        self.most = 1;
    }

    /// The run a background fill reads, at most a quarter of a second of its byte rate.
    pub(crate) fn background(&self, rate: u64) -> u32 {
        let paced = u32::try_from(rate / (4 * SEGMENT_BYTES)).unwrap_or(u32::MAX);
        self.most.min(paced.max(1))
    }

    /// The run a read of `segment` asks for. Reads in order ask for twice as much each time; the
    /// caller says where what it gets ends ([`Self::passed`]).
    pub(crate) fn demanded(&mut self, segment: u32) -> u32 {
        let ahead = segment.checked_sub(self.next);
        self.length = if ahead.is_some_and(|n| n < RUN_SEGMENTS) {
            self.length.saturating_mul(2).min(self.most)
        } else {
            1
        };
        self.length
    }

    /// A read waits for a run that ends before segment `next`.
    pub(crate) fn passed(&mut self, next: u32) {
        self.next = next;
    }
}

/// A USS4 index of the binding's stream whose digest matched `snapshot`, and the request limit of
/// the HEAD that named it.
#[derive(Debug, Clone)]
pub(crate) struct CachedIndex {
    pub(crate) snapshot: SnapshotRef,
    /// The token it was read under: the binding's, or one whose history inherits it.
    pub(crate) token: Incarnation,
    pub(crate) index: std::sync::Arc<Index>,
    pub(crate) limit: u64,
}

impl Cache {
    pub(crate) fn note_size(&mut self, pages: u32, position: Position) {
        if self.map.is_none() {
            return;
        }
        let previous = self
            .logical_pages
            .or_else(|| self.map.as_ref().map(|m| m.pages));
        if previous != Some(pages) {
            self.size_changes.push((position, pages));
        }
        self.logical_pages = Some(pages);
    }

    /// Only a complete checkpoint may publish WAL size changes into the main-db map.
    pub(crate) fn checkpointed(&mut self, through: Position) {
        if let Some(map) = &mut self.map {
            let final_pages = map.pages;
            let mut minimum = final_pages;
            let mut position = Position(0);
            for &(p, pages) in &self.size_changes {
                if p <= through {
                    minimum = minimum.min(pages);
                    position = position.max(p);
                }
            }
            if position > Position(0) {
                map.record(minimum, [], position);
                map.record(final_pages, [], position);
            }
        }
        self.size_changes.retain(|(p, _)| *p > through);
    }

    /// [`checkpointed`](Self::checkpointed) through `through`, then the map encoded for a write
    /// outside the fill lock: `None` without a map, an error for a damaged one.
    pub(crate) fn checkpointed_encoding(
        &mut self,
        through: Position,
    ) -> Result<Option<Vec<u8>>, crate::codec::page_map::PageMapError> {
        self.checkpointed(through);
        match (&self.map, &self.invalid) {
            (_, Some(_)) => Err(crate::codec::page_map::PageMapError::Invalid),
            (Some(map), None) => map.encode().map(Some),
            (None, None) => Ok(None),
        }
    }

    pub(crate) fn load(g: &Generation) -> Self {
        let result = match std::fs::read(g.dir.join("db-upm")) {
            Ok(bytes) => PageMap::decode(&bytes).map(Some).map_err(|e| e.to_string()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.to_string()),
        };
        match result {
            Ok(map) if map.as_ref().is_none_or(|m| m.lineage == g.lineage) => Self {
                map,
                ..Self::default()
            },
            Ok(_) => Self {
                invalid: Some("page map belongs to another lineage".into()),
                ..Self::default()
            },
            Err(e) => Self {
                invalid: Some(e),
                ..Self::default()
            },
        }
    }

    pub(crate) fn absent_pages(&self) -> u32 {
        self.map.as_ref().map_or(0, |map| {
            let whole = (map.fetch_limit / 8) as usize;
            let present: u32 = map
                .present
                .get(..whole)
                .unwrap_or_default()
                .iter()
                .map(|b| b.count_ones())
                .sum();
            let partial = map.fetch_limit % 8;
            let present = present
                + map
                    .present
                    .get(whole)
                    .map_or(0, |b| (b & ((1_u8 << partial) - 1)).count_ones());
            map.fetch_limit.saturating_sub(present)
        })
    }

    pub(crate) fn segments(&self, off: u64, len: u64) -> Result<Vec<u32>, FetchError> {
        if let Some(e) = &self.invalid {
            return Err(FetchError::Unavailable(e.clone()));
        }
        let Some(map) = &self.map else {
            return Ok(Vec::new());
        };
        if len == 0 {
            return Ok(Vec::new());
        }
        let first = off / PAGE as u64 + 1;
        let last = off.saturating_add(len.saturating_sub(1)) / PAGE as u64 + 1;
        let mut segments = Vec::new();
        for page in first..=last.min(u64::from(map.fetch_limit)) {
            let page = page as u32;
            if !map.is_present(page) {
                let segment = (page - 1) / 64;
                if segments.last() != Some(&segment) {
                    segments.push(segment);
                }
            }
        }
        Ok(segments)
    }

    /// The first run of neighbours among the `count` segments from `first` on that lack a page,
    /// as its first segment and its length: `first` alone when none lacks one.
    pub(crate) fn absent_run(&self, first: u32, count: u32) -> (u32, u32) {
        let end = first.saturating_add(count);
        let Some(start) = (first..end).find(|s| self.lacks(*s)) else {
            return (first, 1);
        };
        let stop = (start..end).find(|s| !self.lacks(*s)).unwrap_or(end);
        (start, stop - start)
    }

    /// Of the `count` segments from `first` on, how many one fill reads at once: those before the
    /// first that lacks no page, and, when the index is known, that one range of a pack holds.
    pub(crate) fn run(&self, first: u32, count: u32) -> u32 {
        let absent = (first..first.saturating_add(count))
            .take_while(|s| self.lacks(*s))
            .count() as u32;
        let together = self.index.as_ref().map_or(absent, |cached| {
            neighbours(&cached.index, first, absent).len() as u32
        });
        together.max(1)
    }

    /// Whether a page of `segment` is still to be fetched.
    pub(crate) fn lacks(&self, segment: u32) -> bool {
        self.map.as_ref().is_some_and(|map| {
            let first = segment.saturating_mul(64).saturating_add(1);
            (first..=first.saturating_add(63).min(map.fetch_limit)).any(|p| !map.is_present(p))
        })
    }

    pub(crate) fn failed(&mut self, error: FetchError) {
        self.errors = self.errors.saturating_add(1);
        self.error = Some(error);
    }
}

pub(crate) fn qualifies(base: Offset, candidate: Offset, acknowledged: Offset) -> bool {
    base <= candidate && candidate <= acknowledged
}

pub(crate) fn check_index(bytes: &[u8], snapshot: SnapshotRef) -> Result<Index, String> {
    let mut digest = SnapshotDigester::new(crate::codec::frame::CONTENT_TYPE);
    digest.update(bytes);
    if digest.finalize() != snapshot.digest {
        return Err("snapshot index digest mismatch".into());
    }
    let index = Index::decode(bytes).map_err(|e| e.to_string())?;
    if index.fields.offset != snapshot.offset {
        return Err("snapshot index offset mismatch".into());
    }
    Ok(index)
}

pub(crate) fn new_map(
    index: &Index,
    snapshot: SnapshotRef,
    token: Incarnation,
    lineage: Lineage,
    position: Position,
) -> PageMap {
    PageMap {
        lineage,
        base: snapshot,
        reference: Some(Reference {
            snapshot,
            token,
            position,
        }),
        pages: index.pages,
        fetch_limit: index.pages,
        present: vec![0; index.pages.div_ceil(8) as usize],
        last_written: vec![position; index.segments.len()],
    }
}

/// Check one complete, independently checksummed zstd frame before allowing any disk write.
pub(crate) fn decode_segment(segment: &Segment, bytes: &[u8]) -> Result<Vec<u8>, String> {
    if bytes.len() != segment.length as usize || crc32c::crc32c(bytes) != segment.crc {
        return Err("pack segment crc32c mismatch".into());
    }
    let expected = u64::from(segment.pages) * PAGE as u64;
    if bytes.get(4).is_none_or(|descriptor| descriptor & 4 == 0)
        || zstd::zstd_safe::get_frame_content_size(bytes)
            .ok()
            .flatten()
            != Some(expected)
        || zstd::zstd_safe::find_frame_compressed_size(bytes).ok() != Some(bytes.len())
    {
        return Err("pack segment must be one checksummed zstd frame of the declared size".into());
    }
    let mut decoder = zstd::stream::read::Decoder::new(bytes).map_err(|e| e.to_string())?;
    decoder
        .window_log_max(crate::codec::frame::ZSTD_WINDOW_LOG_MAX)
        .map_err(|e| e.to_string())?;
    let mut image = Vec::new();
    decoder
        .take(expected + 1)
        .read_to_end(&mut image)
        .map_err(|e| e.to_string())?;
    if image.len() as u64 != expected {
        return Err("pack segment image length mismatch".into());
    }
    Ok(image)
}

/// The image of neighbouring segments from their bytes in the pack, each checked as by
/// [`decode_segment`] before any of them reaches the disk.
pub(crate) fn decode_segments(segments: &[Segment], bytes: &[u8]) -> Result<Vec<u8>, String> {
    let mut image = Vec::new();
    let mut rest = bytes;
    for segment in segments {
        let (one, after) = rest
            .split_at_checked(segment.length as usize)
            .ok_or("pack range ends inside a segment")?;
        image.extend_from_slice(&decode_segment(segment, one)?);
        rest = after;
    }
    if !rest.is_empty() {
        return Err("pack range goes past its segments".into());
    }
    Ok(image)
}

/// `image` holds the pages from `segment`'s first on, of one segment or of several neighbours.
/// Caller holds the generation's fill lock. Write only pages that are still absent (V4).
/// A disk error leaves every bit unset, even for pages whose write reached the file.
pub(crate) fn install(map: &mut PageMap, db: &File, segment: u32, image: &[u8]) -> io::Result<()> {
    let mut written = Vec::new();
    for (i, bytes) in image.chunks_exact(PAGE).enumerate() {
        let page = segment
            .saturating_mul(64)
            .saturating_add(i as u32)
            .saturating_add(1);
        if page <= map.fetch_limit && !map.is_present(page) {
            let mut bytes = bytes.to_vec();
            if page == 1 {
                marker::stamp(&mut bytes, map.lineage).map_err(io::Error::other)?;
            }
            db.write_all_at(&bytes, u64::from(page - 1) * PAGE as u64)?;
            written.push(page);
        }
    }
    crate::config::abort_at(crate::config::Step::FillWritten);
    db.sync_data()?;
    crate::config::abort_at(crate::config::Step::FillSynced);
    for page in written {
        map.set_present(page);
    }
    Ok(())
}

pub(crate) fn map_path(db: &Path) -> std::path::PathBuf {
    db.with_file_name("db-upm")
}

/// Of the `count` segments from `first` on, the leading ones that lie one after the other in one
/// pack.
fn neighbours(index: &Index, first: u32, count: u32) -> &[Segment] {
    let rest = index.segments.get(first as usize..).unwrap_or_default();
    let rest = rest.get(..count as usize).unwrap_or(rest);
    let apart = rest.windows(2).position(|pair| {
        !matches!(pair, [a, b]
            if a.pack == b.pack && a.offset.saturating_add(u64::from(a.length)) == b.offset)
    });
    rest.get(..apart.map_or(rest.len(), |at| at + 1))
        .unwrap_or(rest)
}

/// Bounded range download of neighbouring segments that lie one after the other in one pack. Each
/// answer must cover exactly the requested bytes.
#[derive(Debug)]
pub(crate) struct PackDownload {
    snapshot: SnapshotRef,
    token: Incarnation,
    pack: ursula_headers::PackId,
    first: u32,
    segments: Vec<Segment>,
    /// The range's first byte in the pack and its length.
    offset: u64,
    length: u64,
    limit: u64,
    bytes: Vec<u8>,
    total: Option<u64>,
}

impl PackDownload {
    pub(crate) fn new(
        index: &Index,
        snapshot: SnapshotRef,
        token: Incarnation,
        segment: u32,
        limit: u64,
    ) -> Result<Self, String> {
        Self::run(index, snapshot, token, segment, 1, limit)
    }

    /// Of the `count` segments from `first` on, those that one range of `first`'s pack holds.
    pub(crate) fn run(
        index: &Index,
        snapshot: SnapshotRef,
        token: Incarnation,
        first: u32,
        count: u32,
        limit: u64,
    ) -> Result<Self, String> {
        let entry = index
            .segments
            .get(first as usize)
            .ok_or("snapshot lacks requested segment")?;
        let pack = index
            .packs
            .packs()
            .get(entry.pack as usize)
            .ok_or("snapshot lacks pack")?
            .clone();
        let segments = neighbours(index, first, count.max(1)).to_vec();
        Ok(Self {
            snapshot,
            token,
            pack,
            first,
            offset: entry.offset,
            length: segments.iter().map(|s| u64::from(s.length)).sum(),
            segments,
            limit: limit.max(1),
            bytes: Vec::new(),
            total: None,
        })
    }

    /// The snapshot whose pack this reads.
    pub(crate) fn snapshot(&self) -> SnapshotRef {
        self.snapshot
    }

    /// The first segment this reads.
    pub(crate) fn first(&self) -> u32 {
        self.first
    }

    /// Reads only the first `count` of its segments, unless a part of the range is here already.
    pub(crate) fn shorten(&mut self, count: u32) {
        if !self.started() {
            self.segments.truncate((count as usize).max(1));
            self.length = self.segments.iter().map(|s| u64::from(s.length)).sum();
        }
    }

    /// Whether a part of the range is here already.
    pub(crate) fn started(&self) -> bool {
        !self.bytes.is_empty()
    }

    pub(crate) fn segments(&self) -> &[Segment] {
        &self.segments
    }

    pub(crate) fn request(&self) -> crate::wire::Request {
        use crate::wire::Method;
        use crate::wire::Request;
        use crate::wire::Target;
        let first = self.offset + self.bytes.len() as u64;
        let last = (first + self.limit.min(self.length) - 1).min(self.offset + self.length - 1);
        let mut request = Request::new(Method::Get, Target::Pack {
            offset: self.snapshot.offset,
            pack: Box::new(self.pack.clone()),
        });
        request.keys.precondition = Some(ursula_headers::IncarnationPrecondition {
            incarnation: self.token,
        });
        request.range = Some(ursula_headers::ByteRange::Bounded { first, last });
        request.answer_bytes = last - first + 1;
        request.split_part = true;
        request
    }

    pub(crate) fn feed(&mut self, answer: &crate::wire::Answer) -> Result<Option<Vec<u8>>, String> {
        let request = self.request();
        let Ok(crate::wire::Typed::PackRead {
            incarnation,
            range: Some(span),
        }) = &answer.typed
        else {
            return Err("pack answer lacks its range or token".into());
        };
        if answer.status != 206
            || *incarnation != self.token
            || request.range
                != Some(ursula_headers::ByteRange::Bounded {
                    first: span.first(),
                    last: span.last(),
                })
            || span.len() != answer.body.len() as u64
            || self.total.is_some_and(|total| total != span.total())
        {
            return Err("pack answer does not continue the segment".into());
        }
        self.total = Some(span.total());
        self.bytes.extend_from_slice(&answer.body);
        Ok((self.bytes.len() as u64 == self.length).then(|| std::mem::take(&mut self.bytes)))
    }
}

/// Reads a map before replay. Missing means a generation built from a complete image; a
/// malformed or foreign map fails closed instead of interpreting holes as zero pages.
pub(crate) fn load_map(
    db: &Path,
    lineage: Lineage,
) -> Result<Option<PageMap>, crate::codec::page_map::PageMapError> {
    use crate::codec::page_map::PageMapError;
    match std::fs::read(map_path(db)) {
        Ok(bytes) => {
            let map = PageMap::decode(&bytes)?;
            if map.lineage != lineage {
                return Err(PageMapError::Invalid);
            }
            Ok(Some(map))
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}
