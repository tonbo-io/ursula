//! Packed snapshots (extensions Section 2.6): the pack batch that turns
//! staged parts into pending packs, the packed commit whose index names its
//! packs in a trailer, and the pack reads.
//!
//! - A batch is `PUT {stream}/snapshot/packs` with
//!   `Stream-Snapshot-Pack-Batch: <key>` ([`PackBatchKey`]) and a body of
//!   `pack <n>` lines, each followed by its `n` part ids
//!   ([`PackBatchManifest`]). Its `201` lists the new pack ids, one per line
//!   ([`PacksStaged`]). A key whose packs are no longer all pending answers
//!   `409` with `Stream-Snapshot-Pack-Batch-State: consumed`
//!   ([`PackBatchConsumed`]).
//! - A packed commit is `PUT {stream}/snapshot/{offset}` with
//!   `Stream-Snapshot-Packs`, an optional `Stream-Snapshot-Base` and
//!   `Stream-Snapshot-Digest` ([`PackedCommit`]), and a body of `index <k>`
//!   followed by the `k` part ids holding the index ([`IndexManifest`]).
//!   The index ends with a trailer listing its packs ([`PackTrailer`]).
//! - A pack is read at `{stream}/snapshot/{offset}/pack/{id}` or, immutable,
//!   at `{stream}/incarnation/{token}/pack/{id}` ([`ImmutablePack`]).

use std::collections::HashSet;
use std::fmt;

use crate::error::HeaderError;
use crate::fields;
use crate::limit::MAX_PENDING_PACKS;
use crate::names;
use crate::snapshot::MAX_SNAPSHOT_PARTS;
use crate::snapshot::PartCount;
use crate::snapshot::PartId;
use crate::snapshot::PartsManifest;
use crate::value::Incarnation;
use crate::value::Offset;
use crate::value::SnapshotDigest;
use crate::value::parse_decimal;

/// The most packs a packed snapshot lists, `MAX_SNAPSHOT_PACKS`: the range
/// of `Stream-Snapshot-Packs`.
pub const MAX_SNAPSHOT_PACKS: u32 = 4096;

/// Pending packs expire one day after their batch (extensions Section 2.6).
pub const PENDING_PACK_TTL_MS: u64 = 86_400_000;
/// Consumed keys retained before folding their times into the admission floor.
pub const CONSUMED_BATCH_RING: usize = 1024;
/// New parts must be strictly newer than the forgotten-key floor plus this margin.
pub const PACK_BATCH_FLOOR_MARGIN_MS: u64 = 300_000;
/// Released snapshot objects stay available to already planned reads for this long.
pub const SNAPSHOT_RELEASE_GRACE_MS: u64 = 300_000;

/// The longest pack id, in bytes.
pub const PACK_ID_MAX_BYTES: usize = 64;

/// The magic that ends an index's pack trailer.
pub const PACK_TRAILER_MAGIC: [u8; 4] = *b"UPKL";

/// The fixed end of a pack trailer: `u32 m`, `u32 n` and the magic.
pub const PACK_TRAILER_FIXED_BYTES: usize = 12;

/// The longest trailer entry: a length byte and the longest pack id.
const ENTRY_MAX_BYTES: u64 = 1 + PACK_ID_MAX_BYTES as u64;

/// The longest pack trailer: [`MAX_SNAPSHOT_PACKS`] entries of a length
/// byte and [`PACK_ID_MAX_BYTES`], and the fixed end.
pub const MAX_PACK_TRAILER_BYTES: usize =
    (MAX_SNAPSHOT_PACKS as usize) * (1 + PACK_ID_MAX_BYTES) + PACK_TRAILER_FIXED_BYTES;

/// The most parts one batch body names, all its packs together.
const MAX_BATCH_PARTS: usize = MAX_SNAPSHOT_PARTS as usize;

/// The `Stream-Snapshot-Pack-Batch-State` of a key that is consumed.
pub const PACK_BATCH_CONSUMED: &str = "consumed";

/// A pack id the server issues: 1 to [`PACK_ID_MAX_BYTES`] visible ASCII
/// characters other than `/`, so that it is one path segment and one line.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PackId(String);

impl PackId {
    pub fn new(id: impl Into<String>) -> Result<Self, HeaderError> {
        let id = id.into();
        if !Self::valid(id.as_bytes()) {
            return Err(HeaderError::InvalidPackId);
        }
        Ok(Self(id))
    }

    /// Whether `bytes` are a pack id. The one definition of the grammar:
    /// the server's state machine checks the ids it stores with it.
    pub fn valid(bytes: &[u8]) -> bool {
        (1..=PACK_ID_MAX_BYTES).contains(&bytes.len())
            && bytes
                .iter()
                .all(|byte| byte.is_ascii_graphic() && *byte != b'/')
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The id with every byte other than an unreserved character (RFC 3986:
    /// letters, digits, `-`, `.`, `_` and `~`) percent-encoded, so it is one
    /// path segment and holds no `"`: what a pack's URL and `ETag` carry.
    pub fn encoded(&self) -> String {
        let mut encoded = String::with_capacity(self.0.len());
        for byte in self.0.bytes() {
            if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
                encoded.push(char::from(byte));
            } else {
                encoded.push('%');
                encoded.push(hex_digit(byte >> 4));
                encoded.push(hex_digit(byte & 0x0f));
            }
        }
        encoded
    }
}

/// The uppercase hex digit of a nibble, as RFC 3986 recommends for
/// percent-encoding.
fn hex_digit(nibble: u8) -> char {
    char::from_digit(u32::from(nibble), 16)
        .unwrap_or('0')
        .to_ascii_uppercase()
}

impl fmt::Display for PackId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A pack batch's key: 32 lowercase hexadecimal characters the client draws
/// at random and repeats only to repeat the same batch.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PackBatchKey(String);

impl PackBatchKey {
    pub fn new(key: impl Into<String>) -> Result<Self, HeaderError> {
        let key = key.into();
        if !Self::valid(key.as_bytes()) {
            return Err(HeaderError::InvalidPackBatchKey);
        }
        Ok(Self(key))
    }

    /// Whether `bytes` are a batch key. The one definition of the grammar:
    /// the server's state machine checks the keys it stores with it.
    pub fn valid(bytes: &[u8]) -> bool {
        bytes.len() == 32
            && bytes
                .iter()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(byte))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Parses the headers of a pack batch: `Stream-Snapshot-Pack-Batch` is
    /// required.
    pub fn parse<'a, I>(headers: I) -> Result<Self, HeaderError>
    where I: IntoIterator<Item = (&'a str, &'a [u8])> {
        let [key] = fields::collect(headers, [names::STREAM_SNAPSHOT_PACK_BATCH])?;
        let key = fields::required(
            names::STREAM_SNAPSHOT_PACK_BATCH,
            fields::text(names::STREAM_SNAPSHOT_PACK_BATCH, key)?,
        )?;
        Self::new(key)
    }

    /// Emits `Stream-Snapshot-Pack-Batch`.
    pub fn render(&self, mut emit: impl FnMut(&'static str, &str)) {
        emit(names::STREAM_SNAPSHOT_PACK_BATCH, self.as_str());
    }
}

impl fmt::Display for PackBatchKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// The body of a pack batch: the packs in order, each the part ids it
/// concatenates.
///
/// Grammar: `batch = 1*( "pack " count LF count( part-id LF ) )`, where
/// `count` is a canonical decimal from 1 to 4096 ([`PartCount`]) and
/// `part-id` a [`PartId`]. Every line ends with a single LF. No part id
/// appears twice in the batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackBatchManifest(Vec<Vec<PartId>>);

impl PackBatchManifest {
    /// At least one pack of 1 to 4096 parts, at most 4096 parts in all
    /// ([`MAX_SNAPSHOT_PARTS`]), no part named twice.
    pub fn new(packs: Vec<Vec<PartId>>) -> Result<Self, HeaderError> {
        if packs.is_empty() {
            return Err(HeaderError::InvalidPackBatchLine { line: 1 });
        }
        let mut parts = 0_usize;
        for pack in &packs {
            PartCount::try_from(pack.len())?;
            parts = parts.saturating_add(pack.len());
        }
        if parts > MAX_BATCH_PARTS {
            return Err(HeaderError::PackBatchParts { parts });
        }
        Self::check_distinct(&packs)?;
        Ok(Self(packs))
    }

    fn check_distinct(packs: &[Vec<PartId>]) -> Result<(), HeaderError> {
        let mut seen = HashSet::new();
        let mut line = 0_usize;
        for pack in packs {
            line = line.saturating_add(1);
            for part in pack {
                line = line.saturating_add(1);
                if !seen.insert(part.as_str()) {
                    return Err(HeaderError::DuplicateManifestPart { line });
                }
            }
        }
        Ok(())
    }

    pub fn packs(&self) -> &[Vec<PartId>] {
        &self.0
    }

    /// Every part the batch names, in order.
    pub fn parts(&self) -> impl Iterator<Item = &PartId> {
        self.0.iter().flatten()
    }

    pub fn parse(body: &[u8]) -> Result<Self, HeaderError> {
        let Some(lines) = body.strip_suffix(b"\n") else {
            return Err(HeaderError::ManifestUnterminated);
        };
        let mut packs: Vec<Vec<PartId>> = Vec::new();
        let mut owed = 0_usize;
        let mut parts = 0_usize;
        for (index, line) in lines.split(|byte| *byte == b'\n').enumerate() {
            let number = index.saturating_add(1);
            if owed == 0 {
                owed = count_line(line, b"pack ")
                    .ok_or(HeaderError::InvalidPackBatchLine { line: number })?;
                parts = parts.saturating_add(owed);
                if parts > MAX_BATCH_PARTS {
                    return Err(HeaderError::PackBatchParts { parts });
                }
                packs.push(Vec::with_capacity(owed.min(64)));
                continue;
            }
            let id = std::str::from_utf8(line)
                .ok()
                .and_then(|id| PartId::new(id).ok())
                .ok_or(HeaderError::InvalidPackBatchLine { line: number })?;
            if let Some(pack) = packs.last_mut() {
                pack.push(id);
            }
            owed = owed.saturating_sub(1);
        }
        if owed != 0 {
            return Err(HeaderError::InvalidPackBatchLine {
                line: lines.split(|byte| *byte == b'\n').count().saturating_add(1),
            });
        }
        Self::new(packs)
    }

    pub fn render(&self) -> String {
        let mut body = String::new();
        for pack in &self.0 {
            body.push_str("pack ");
            body.push_str(&pack.len().to_string());
            body.push('\n');
            for part in pack {
                body.push_str(part.as_str());
                body.push('\n');
            }
        }
        body
    }
}

/// `<prefix><count>` with a canonical count from 1 to 4096, as a length.
fn count_line(line: &[u8], prefix: &[u8]) -> Option<usize> {
    let count = std::str::from_utf8(line.strip_prefix(prefix)?).ok()?;
    let count = parse_decimal(names::STREAM_SNAPSHOT_PARTS, count).ok()?;
    let count = PartCount::try_from(u32::try_from(count).ok()?).ok()?;
    usize::try_from(count.get()).ok()
}

/// The body of a pack batch's `201`: the new pack ids in the order of the
/// request, each followed by one LF.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PacksStaged(pub Vec<PackId>);

impl PacksStaged {
    pub fn parse(body: &[u8]) -> Result<Self, HeaderError> {
        pack_lines(body, |line| HeaderError::InvalidPacksStagedLine { line }).map(Self)
    }

    pub fn render(&self) -> String {
        render_pack_lines(&self.0)
    }
}

/// Pack ids, each followed by one LF; `invalid` names the line (from 1)
/// that is not one.
fn pack_lines(
    body: &[u8],
    invalid: impl Fn(usize) -> HeaderError,
) -> Result<Vec<PackId>, HeaderError> {
    let Some(lines) = body.strip_suffix(b"\n") else {
        return Err(HeaderError::ManifestUnterminated);
    };
    lines
        .split(|byte| *byte == b'\n')
        .enumerate()
        .map(|(index, line)| {
            std::str::from_utf8(line)
                .ok()
                .and_then(|id| PackId::new(id).ok())
                .ok_or_else(|| invalid(index.saturating_add(1)))
        })
        .collect()
}

fn render_pack_lines(packs: &[PackId]) -> String {
    let mut body = String::new();
    for pack in packs {
        body.push_str(pack.as_str());
        body.push('\n');
    }
    body
}

/// The longest pack release body: [`MAX_PENDING_PACKS`] ids of
/// [`PACK_ID_MAX_BYTES`], each with its LF.
pub const MAX_PACK_RELEASE_BYTES: usize = (MAX_PENDING_PACKS as usize) * (PACK_ID_MAX_BYTES + 1);

/// The body of a pack release (`DELETE {stream}/snapshot/packs`): 1 to
/// [`MAX_PENDING_PACKS`] pack ids, each followed by one LF.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackRelease(Vec<PackId>);

impl PackRelease {
    pub fn new(packs: Vec<PackId>) -> Result<Self, HeaderError> {
        if packs.is_empty() || packs.len() as u64 > MAX_PENDING_PACKS {
            return Err(HeaderError::InvalidPackReleaseCount);
        }
        Ok(Self(packs))
    }

    pub fn packs(&self) -> &[PackId] {
        &self.0
    }

    pub fn parse(body: &[u8]) -> Result<Self, HeaderError> {
        Self::new(pack_lines(body, |line| {
            HeaderError::InvalidPackReleaseLine { line }
        })?)
    }

    pub fn render(&self) -> String {
        render_pack_lines(&self.0)
    }
}

/// The body of a pack release's `200`: how many of the named packs were
/// pending and are released, and how many it skipped (visible, gone or
/// never staged), as `released <n>` and `skipped <m>` lines. It names no
/// pack.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PacksReleased {
    pub released: u64,
    pub skipped: u64,
}

impl PacksReleased {
    pub fn parse(body: &[u8]) -> Result<Self, HeaderError> {
        let text = std::str::from_utf8(body).map_err(|_utf8| HeaderError::InvalidPacksReleased)?;
        let count = |line: Option<&str>, prefix: &str| {
            line.and_then(|line| line.strip_prefix(prefix))
                .filter(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
                .filter(|n| n.len() == 1 || !n.starts_with('0'))
                .and_then(|n| n.parse::<u64>().ok())
                .ok_or(HeaderError::InvalidPacksReleased)
        };
        let mut lines = text
            .strip_suffix('\n')
            .ok_or(HeaderError::InvalidPacksReleased)?
            .split('\n');
        let released = count(lines.next(), "released ")?;
        let skipped = count(lines.next(), "skipped ")?;
        if lines.next().is_some() {
            return Err(HeaderError::InvalidPacksReleased);
        }
        Ok(Self { released, skipped })
    }

    pub fn render(&self) -> String {
        format!("released {}\nskipped {}\n", self.released, self.skipped)
    }
}

/// The `409` of a pack batch whose key is consumed: its packs are no longer
/// all pending, or the server can no longer tell it from a new batch. A
/// refusal of a key the server forgot may carry `Retry-After`, in seconds,
/// when staging new parts after it makes a new batch admissible.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PackBatchConsumed {
    pub retry_after_secs: Option<u64>,
}

impl PackBatchConsumed {
    pub const STATUS: u16 = 409;

    /// `Ok(None)` for any other status, or a `409` without the state.
    pub fn parse<'a, I>(status: u16, headers: I) -> Result<Option<Self>, HeaderError>
    where I: IntoIterator<Item = (&'a str, &'a [u8])> {
        if status != Self::STATUS {
            return Ok(None);
        }
        let [state, retry_after] = fields::collect(headers, [
            names::STREAM_SNAPSHOT_PACK_BATCH_STATE,
            names::RETRY_AFTER,
        ])?;
        match fields::text(names::STREAM_SNAPSHOT_PACK_BATCH_STATE, state)? {
            None => Ok(None),
            Some(PACK_BATCH_CONSUMED) => Ok(Some(Self {
                retry_after_secs: fields::decimal(names::RETRY_AFTER, retry_after)?,
            })),
            Some(_) => Err(HeaderError::InvalidPackBatchState),
        }
    }

    /// Emits `Stream-Snapshot-Pack-Batch-State: consumed`, and
    /// `Retry-After` when set.
    pub fn render(&self, mut emit: impl FnMut(&'static str, &str)) {
        emit(names::STREAM_SNAPSHOT_PACK_BATCH_STATE, PACK_BATCH_CONSUMED);
        if let Some(secs) = self.retry_after_secs {
            emit(names::RETRY_AFTER, &secs.to_string());
        }
    }
}

/// The number of packs a packed snapshot lists: 1 to
/// [`MAX_SNAPSHOT_PACKS`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PackCount(u32);

impl PackCount {
    pub const fn get(self) -> u32 {
        self.0
    }

    fn checked(value: u64) -> Result<Self, HeaderError> {
        u32::try_from(value)
            .ok()
            .filter(|count| (1..=MAX_SNAPSHOT_PACKS).contains(count))
            .map(Self)
            .ok_or(HeaderError::OutOfRange {
                name: names::STREAM_SNAPSHOT_PACKS,
                value,
            })
    }
}

impl TryFrom<u32> for PackCount {
    type Error = HeaderError;

    fn try_from(value: u32) -> Result<Self, Self::Error> {
        Self::checked(u64::from(value))
    }
}

impl TryFrom<usize> for PackCount {
    type Error = HeaderError;

    fn try_from(value: usize) -> Result<Self, Self::Error> {
        Self::checked(u64::try_from(value).unwrap_or(u64::MAX))
    }
}

impl fmt::Display for PackCount {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// The headers of a packed commit, `PUT {stream}/snapshot/{offset}` whose
/// body is an [`IndexManifest`]: how many packs its index lists, the latest
/// snapshot whose packs it keeps, and the digest of the content type and
/// the index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PackedCommit {
    pub packs: PackCount,
    pub base: Option<Offset>,
    pub digest: SnapshotDigest,
}

impl PackedCommit {
    /// `Ok(None)` when the request has no `Stream-Snapshot-Packs`. A
    /// `Stream-Snapshot-Base` without it, or `Stream-Snapshot-Parts` with
    /// it, is malformed.
    pub fn parse<'a, I>(headers: I) -> Result<Option<Self>, HeaderError>
    where I: IntoIterator<Item = (&'a str, &'a [u8])> {
        let [packs, base, digest, parts] = fields::collect(headers, [
            names::STREAM_SNAPSHOT_PACKS,
            names::STREAM_SNAPSHOT_BASE,
            names::STREAM_SNAPSHOT_DIGEST,
            names::STREAM_SNAPSHOT_PARTS,
        ])?;
        let base = fields::offset(names::STREAM_SNAPSHOT_BASE, base)?;
        let Some(count) = fields::decimal(names::STREAM_SNAPSHOT_PACKS, packs)? else {
            if base.is_some() {
                return Err(HeaderError::Missing {
                    name: names::STREAM_SNAPSHOT_PACKS,
                });
            }
            return Ok(None);
        };
        if parts.is_some() {
            return Err(HeaderError::PackedWithParts);
        }
        let packs = PackCount::checked(count)?;
        let digest = fields::required(
            names::STREAM_SNAPSHOT_DIGEST,
            fields::parsed(names::STREAM_SNAPSHOT_DIGEST, digest, SnapshotDigest::parse)?,
        )?;
        Ok(Some(Self {
            packs,
            base,
            digest,
        }))
    }

    /// Emits `Stream-Snapshot-Packs`, `Stream-Snapshot-Base` when set, and
    /// `Stream-Snapshot-Digest`.
    pub fn render(&self, mut emit: impl FnMut(&'static str, &str)) {
        emit(names::STREAM_SNAPSHOT_PACKS, &self.packs.to_string());
        if let Some(base) = self.base {
            emit(names::STREAM_SNAPSHOT_BASE, &base.to_string());
        }
        emit(names::STREAM_SNAPSHOT_DIGEST, &self.digest.to_string());
    }
}

/// The body of a packed commit: `index <k>` and the `k` part ids that
/// hold the index, in order, every line ending in one LF.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexManifest(PartsManifest);

impl IndexManifest {
    pub fn new(parts: PartsManifest) -> Self {
        Self(parts)
    }

    pub fn parts(&self) -> &PartsManifest {
        &self.0
    }

    pub fn parse(body: &[u8]) -> Result<Self, HeaderError> {
        let split = body
            .iter()
            .position(|byte| *byte == b'\n')
            .ok_or(HeaderError::InvalidIndexLine)?;
        let (first, rest) = body.split_at(split);
        let count = count_line(first, b"index ").ok_or(HeaderError::InvalidIndexLine)?;
        let count = PartCount::try_from(count)?;
        let rest = rest.get(1..).unwrap_or_default();
        PartsManifest::parse(count, rest).map(Self)
    }

    pub fn render(&self) -> String {
        format!("index {}\n{}", self.0.count(), self.0.render())
    }
}

/// The trailer at the end of a packed snapshot's index, which lists its
/// packs and is read from the end:
///
/// ```text
/// trailer = entries | u32 m (LE) | u32 n (LE) | "UPKL"
/// entries = n x (u8 length | pack id)
/// ```
///
/// `m` is the byte length of `entries`. A server reads the last
/// [`PACK_TRAILER_FIXED_BYTES`] with [`PackTrailer::locate`], then the `m`
/// bytes before them with [`PackTrailer::parse`], and nothing else of the
/// index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackTrailer(Vec<PackId>);

/// Where a trailer's entries are: `m`, their length, and `n`, how many.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TrailerEnd {
    pub entries_len: u32,
    pub count: PackCount,
}

impl TrailerEnd {
    /// The trailer's whole length, `m + 12`.
    pub fn trailer_len(self) -> u64 {
        u64::from(self.entries_len).saturating_add(PACK_TRAILER_FIXED_BYTES as u64)
    }
}

impl PackTrailer {
    /// At least one and at most [`MAX_SNAPSHOT_PACKS`] distinct packs.
    pub fn new(packs: Vec<PackId>) -> Result<Self, HeaderError> {
        PackCount::try_from(packs.len())?;
        Self::check_distinct(&packs)?;
        Ok(Self(packs))
    }

    fn check_distinct(packs: &[PackId]) -> Result<(), HeaderError> {
        let mut seen = HashSet::with_capacity(packs.len());
        for (index, pack) in packs.iter().enumerate() {
            if !seen.insert(pack.as_str()) {
                return Err(HeaderError::DuplicatePack { entry: index });
            }
        }
        Ok(())
    }

    pub fn packs(&self) -> &[PackId] {
        &self.0
    }

    /// Reads the fixed end of the trailer, the last
    /// [`PACK_TRAILER_FIXED_BYTES`] of an index of `index_len` bytes. The
    /// magic must match, `n` must be a pack count and `m` must be the length
    /// of `n` entries and fit in the index.
    pub fn locate(
        end: &[u8; PACK_TRAILER_FIXED_BYTES],
        index_len: u64,
    ) -> Result<TrailerEnd, HeaderError> {
        let [m0, m1, m2, m3, n0, n1, n2, n3, magic @ ..] = *end;
        if magic != PACK_TRAILER_MAGIC {
            return Err(HeaderError::InvalidPackTrailer);
        }
        let entries_len = u32::from_le_bytes([m0, m1, m2, m3]);
        let count = PackCount::try_from(u32::from_le_bytes([n0, n1, n2, n3]))
            .map_err(|_out_of_range| HeaderError::InvalidPackTrailer)?;
        let fewest = u64::from(count.get()).saturating_mul(2);
        let most = u64::from(count.get()).saturating_mul(ENTRY_MAX_BYTES);
        let located = TrailerEnd { entries_len, count };
        if !(fewest..=most).contains(&u64::from(entries_len)) || located.trailer_len() > index_len {
            return Err(HeaderError::InvalidPackTrailer);
        }
        Ok(located)
    }

    /// Parses the `m` entry bytes [`PackTrailer::locate`] found: exactly
    /// `n` entries with nothing after the last, each a pack id, none twice.
    pub fn parse(end: TrailerEnd, entries: &[u8]) -> Result<Self, HeaderError> {
        if u64::try_from(entries.len()).ok() != Some(u64::from(end.entries_len)) {
            return Err(HeaderError::InvalidPackTrailer);
        }
        let mut packs = Vec::new();
        let mut rest = entries;
        while let [len, tail @ ..] = rest {
            let len = usize::from(*len);
            let (id, tail) = tail
                .split_at_checked(len)
                .ok_or(HeaderError::InvalidPackTrailer)?;
            let id = std::str::from_utf8(id)
                .ok()
                .and_then(|id| PackId::new(id).ok())
                .ok_or(HeaderError::InvalidPackTrailer)?;
            packs.push(id);
            rest = tail;
        }
        if u32::try_from(packs.len()).ok() != Some(end.count.get()) {
            return Err(HeaderError::InvalidPackTrailer);
        }
        Self::check_distinct(&packs)?;
        Ok(Self(packs))
    }

    /// The trailer's bytes, to end an index with.
    pub fn render(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        for pack in &self.0 {
            // A pack id is at most 64 bytes.
            bytes.push(u8::try_from(pack.as_str().len()).unwrap_or(u8::MAX));
            bytes.extend_from_slice(pack.as_str().as_bytes());
        }
        let entries_len = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
        let count = u32::try_from(self.0.len()).unwrap_or(u32::MAX);
        bytes.extend_from_slice(&entries_len.to_le_bytes());
        bytes.extend_from_slice(&count.to_le_bytes());
        bytes.extend_from_slice(&PACK_TRAILER_MAGIC);
        bytes
    }
}

/// The path segment of a pack, after a snapshot's offset or a token.
pub const PACK_SEGMENT: &str = "pack";

/// A pack of one incarnation: `{stream_url}/incarnation/{token}/pack/{id}`.
/// One URL names the same bytes for as long as it answers `200`, whichever
/// snapshots keep the pack.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ImmutablePack {
    pub incarnation: Incarnation,
    pub pack: PackId,
}

impl ImmutablePack {
    pub fn parse(token: &str, pack: &str) -> Result<Self, HeaderError> {
        Ok(Self {
            incarnation: Incarnation::parse(names::STREAM_INCARNATION, token)?,
            pack: PackId::new(pack)?,
        })
    }

    /// The path after `{stream_url}`, starting with `/`, with the id
    /// percent-encoded ([`PackId::encoded`]).
    pub fn path(&self) -> String {
        format!(
            "/{}/{}/{PACK_SEGMENT}/{}",
            crate::immutable::INCARNATION_SEGMENT,
            self.incarnation,
            self.pack.encoded()
        )
    }
}

/// A pack answer's `ETag`: a strong tag of the pack alone, its token and its
/// encoded id ([`PackId::encoded`]) in quotes, the same on `200`, `206` and
/// both pack resources. An id is never reused within an incarnation.
pub fn pack_etag(incarnation: Incarnation, pack: &PackId) -> String {
    format!("\"{incarnation}-{}\"", pack.encoded())
}

#[cfg(test)]
mod tests {
    use super::ImmutablePack;
    use super::IndexManifest;
    use super::MAX_PACK_TRAILER_BYTES;
    use super::PACK_TRAILER_FIXED_BYTES;
    use super::PackBatchConsumed;
    use super::PackBatchKey;
    use super::PackBatchManifest;
    use super::PackCount;
    use super::PackId;
    use super::PackRelease;
    use super::PackTrailer;
    use super::PackedCommit;
    use super::PacksReleased;
    use super::PacksStaged;
    use crate::error::HeaderError;
    use crate::names;
    use crate::snapshot::PartId;
    use crate::snapshot::PartsManifest;

    const KEY: &str = "0123456789abcdef0123456789abcdef";
    const DIGEST: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    fn part(id: &str) -> PartId {
        PartId::new(id).unwrap()
    }

    fn pack(id: &str) -> PackId {
        PackId::new(id).unwrap()
    }

    fn headers<'a>(pairs: &'a [(&'a str, &'a str)]) -> impl Iterator<Item = (&'a str, &'a [u8])> {
        pairs.iter().map(|(name, value)| (*name, value.as_bytes()))
    }

    #[test]
    fn a_pack_id_is_one_path_segment_of_visible_ascii() {
        assert!(PackId::valid(b"p-1.bin"));
        assert!(PackId::valid(&[b'a'; 64]));
        assert!(!PackId::valid(b""));
        assert!(!PackId::valid(&[b'a'; 65]));
        assert!(!PackId::valid(b"a/b"));
        assert!(!PackId::valid(b"a b"));
        assert!(!PackId::valid("é".as_bytes()));
    }

    #[test]
    fn a_batch_key_is_32_lowercase_hex() {
        assert!(PackBatchKey::valid(KEY.as_bytes()));
        assert!(!PackBatchKey::valid(KEY.to_uppercase().as_bytes()));
        assert!(!PackBatchKey::valid(&KEY.as_bytes()[1..]));
        assert_eq!(
            PackBatchKey::parse(headers(&[("Stream-Snapshot-Pack-Batch", KEY)])),
            Ok(PackBatchKey::new(KEY).unwrap())
        );
        assert_eq!(
            PackBatchKey::parse(headers(&[])),
            Err(HeaderError::Missing {
                name: names::STREAM_SNAPSHOT_PACK_BATCH
            })
        );
    }

    #[test]
    fn a_batch_body_round_trips_and_refuses_what_the_grammar_does_not_allow() {
        let batch =
            PackBatchManifest::new(vec![vec![part("a"), part("b")], vec![part("c")]]).unwrap();
        assert_eq!(batch.render(), "pack 2\na\nb\npack 1\nc\n");
        assert_eq!(
            PackBatchManifest::parse(batch.render().as_bytes()),
            Ok(batch)
        );
        for (body, err) in [
            (&b""[..], HeaderError::ManifestUnterminated),
            (b"\n", HeaderError::InvalidPackBatchLine { line: 1 }),
            (b"pack 2\na\n", HeaderError::InvalidPackBatchLine {
                line: 3,
            }),
            (b"pack 02\na\nb\n", HeaderError::InvalidPackBatchLine {
                line: 1,
            }),
            (b"pack 0\n", HeaderError::InvalidPackBatchLine { line: 1 }),
            (b"pack 4097\n", HeaderError::InvalidPackBatchLine {
                line: 1,
            }),
            (b"pack 1\na\na\n", HeaderError::InvalidPackBatchLine {
                line: 3,
            }),
            (
                b"pack 1\na\npack 1\na\n",
                HeaderError::DuplicateManifestPart { line: 4 },
            ),
            (b"pack 1\na b\n", HeaderError::InvalidPackBatchLine {
                line: 2,
            }),
            (b"pack 4096\n", HeaderError::InvalidPackBatchLine {
                line: 2,
            }),
        ] {
            assert_eq!(PackBatchManifest::parse(body), Err(err), "{body:?}");
        }
    }

    #[test]
    fn a_batch_names_at_most_4096_parts_in_all() {
        let mut body = String::from("pack 4096\n");
        for index in 0..4096 {
            body.push_str(&format!("p{index}\n"));
        }
        PackBatchManifest::parse(body.as_bytes()).expect("4096 parts in all");
        body.push_str("pack 1\nlast\n");
        assert_eq!(
            PackBatchManifest::parse(body.as_bytes()),
            Err(HeaderError::PackBatchParts { parts: 4097 })
        );
        let mut packs = vec![vec![part("a")], vec![part("b")]];
        packs.push((0..4095).map(|index| part(&format!("q{index}"))).collect());
        assert_eq!(
            PackBatchManifest::new(packs),
            Err(HeaderError::PackBatchParts { parts: 4097 })
        );
    }

    #[test]
    fn the_staged_answer_lists_one_pack_per_line() {
        let staged = PacksStaged(vec![pack("p1"), pack("p2")]);
        assert_eq!(staged.render(), "p1\np2\n");
        assert_eq!(PacksStaged::parse(b"p1\np2\n"), Ok(staged));
        assert_eq!(
            PacksStaged::parse(b"p1\n\n"),
            Err(HeaderError::InvalidPacksStagedLine { line: 2 })
        );
    }

    #[test]
    fn a_consumed_key_is_typed_with_its_retry() {
        let mut rendered = Vec::new();
        PackBatchConsumed {
            retry_after_secs: Some(300),
        }
        .render(|name, value| rendered.push((name, value.to_owned())));
        let pairs = rendered
            .iter()
            .map(|(name, value)| (*name, value.as_str()))
            .collect::<Vec<_>>();
        assert_eq!(
            PackBatchConsumed::parse(409, headers(&pairs)),
            Ok(Some(PackBatchConsumed {
                retry_after_secs: Some(300)
            }))
        );
        assert_eq!(PackBatchConsumed::parse(503, headers(&pairs)), Ok(None));
        assert_eq!(PackBatchConsumed::parse(409, headers(&[])), Ok(None));
        assert_eq!(
            PackBatchConsumed::parse(
                409,
                headers(&[("stream-snapshot-pack-batch-state", "pending")])
            ),
            Err(HeaderError::InvalidPackBatchState)
        );
    }

    #[test]
    fn a_packed_commit_names_its_pack_count_its_base_and_its_digest() {
        let base = "00000000000000000042";
        let commit = PackedCommit::parse(headers(&[
            ("stream-snapshot-packs", "3"),
            ("stream-snapshot-base", base),
            ("stream-snapshot-digest", DIGEST),
        ]))
        .unwrap()
        .unwrap();
        assert_eq!(commit.packs, PackCount::try_from(3_u32).unwrap());
        assert_eq!(commit.base.map(|base| base.get()), Some(42));
        let mut rendered = Vec::new();
        commit.render(|name, value| rendered.push((name, value.to_owned())));
        let pairs = rendered
            .iter()
            .map(|(name, value)| (*name, value.as_str()))
            .collect::<Vec<_>>();
        assert_eq!(PackedCommit::parse(headers(&pairs)), Ok(Some(commit)));
        assert_eq!(
            PackedCommit::parse(headers(&[("stream-snapshot-digest", DIGEST)])),
            Ok(None)
        );
        for (pairs, err) in [
            (
                vec![
                    ("stream-snapshot-packs", "4097"),
                    ("stream-snapshot-digest", DIGEST),
                ],
                HeaderError::OutOfRange {
                    name: names::STREAM_SNAPSHOT_PACKS,
                    value: 4097,
                },
            ),
            (
                vec![
                    ("stream-snapshot-packs", "0"),
                    ("stream-snapshot-digest", DIGEST),
                ],
                HeaderError::OutOfRange {
                    name: names::STREAM_SNAPSHOT_PACKS,
                    value: 0,
                },
            ),
            (
                vec![
                    ("stream-snapshot-base", base),
                    ("stream-snapshot-digest", DIGEST),
                ],
                HeaderError::Missing {
                    name: names::STREAM_SNAPSHOT_PACKS,
                },
            ),
            (
                vec![
                    ("stream-snapshot-packs", "1"),
                    ("stream-snapshot-parts", "1"),
                    ("stream-snapshot-digest", DIGEST),
                ],
                HeaderError::PackedWithParts,
            ),
            (vec![("stream-snapshot-packs", "1")], HeaderError::Missing {
                name: names::STREAM_SNAPSHOT_DIGEST,
            }),
        ] {
            assert_eq!(PackedCommit::parse(headers(&pairs)), Err(err), "{pairs:?}");
        }
    }

    #[test]
    fn an_index_manifest_starts_with_its_part_count() {
        let index = IndexManifest::new(PartsManifest::new(vec![part("a"), part("b")]).unwrap());
        assert_eq!(index.render(), "index 2\na\nb\n");
        assert_eq!(IndexManifest::parse(b"index 2\na\nb\n"), Ok(index));
        assert_eq!(
            IndexManifest::parse(b"index 2\na\n"),
            Err(HeaderError::ManifestPartCount {
                declared: crate::snapshot::PartCount::try_from(2_u32).unwrap()
            })
        );
        assert_eq!(
            IndexManifest::parse(b"pack 1\na\n"),
            Err(HeaderError::InvalidIndexLine)
        );
        assert_eq!(
            IndexManifest::parse(b"index 1"),
            Err(HeaderError::InvalidIndexLine)
        );
    }

    fn located(index: &[u8]) -> Result<PackTrailer, HeaderError> {
        let invalid = |_: std::num::TryFromIntError| HeaderError::InvalidPackTrailer;
        let len = u64::try_from(index.len()).map_err(invalid)?;
        let end: [u8; PACK_TRAILER_FIXED_BYTES] = index
            .get(index.len().saturating_sub(PACK_TRAILER_FIXED_BYTES)..)
            .and_then(|end| end.try_into().ok())
            .ok_or(HeaderError::InvalidPackTrailer)?;
        let end = PackTrailer::locate(&end, len)?;
        let start = index
            .len()
            .saturating_sub(usize::try_from(end.trailer_len()).map_err(invalid)?);
        let entries =
            &index[start..start.saturating_add(usize::try_from(end.entries_len).map_err(invalid)?)];
        PackTrailer::parse(end, entries)
    }

    #[test]
    fn a_trailer_is_read_from_the_end_of_the_index() {
        let trailer = PackTrailer::new(vec![pack("p1"), pack(&"x".repeat(64))]).unwrap();
        let mut index = b"client bytes".to_vec();
        index.extend(trailer.render());
        assert_eq!(located(&index), Ok(trailer.clone()));
        // The trailer alone is an index.
        assert_eq!(located(&trailer.render()), Ok(trailer));
    }

    #[test]
    fn a_trailer_that_does_not_parse_is_refused() {
        let good = PackTrailer::new(vec![pack("p1"), pack("p2")])
            .unwrap()
            .render();
        let mut bad_magic = good.clone();
        *bad_magic.last_mut().unwrap() = b'X';
        let mut short_m = good.clone();
        short_m[6] = 5; // m = 5: the entries are 6 bytes
        let mut zero_n = good.clone();
        zero_n[10..14].copy_from_slice(&0_u32.to_le_bytes());
        let mut one_n = good.clone();
        one_n[10..14].copy_from_slice(&1_u32.to_le_bytes());
        let mut slash = good.clone();
        slash[1] = b'/';
        let duplicate = {
            let mut bytes = b"\x02p1\x02p1".to_vec();
            bytes.extend(6_u32.to_le_bytes());
            bytes.extend(2_u32.to_le_bytes());
            bytes.extend(b"UPKL");
            bytes
        };
        for (name, index) in [
            ("magic", bad_magic),
            ("m", short_m),
            ("n zero", zero_n),
            ("n short", one_n),
            ("slash", slash),
            (
                "index shorter than the trailer",
                good[good.len().saturating_sub(13)..].to_vec(),
            ),
        ] {
            assert_eq!(
                located(&index),
                Err(HeaderError::InvalidPackTrailer),
                "{name}"
            );
        }
        assert_eq!(
            located(&duplicate),
            Err(HeaderError::DuplicatePack { entry: 1 })
        );
    }

    #[test]
    fn the_longest_trailer_lists_4096_packs_of_64_bytes() {
        let packs = (0..4096)
            .map(|index| pack(&format!("{index:064}")))
            .collect::<Vec<_>>();
        let rendered = PackTrailer::new(packs).unwrap().render();
        assert_eq!(rendered.len(), MAX_PACK_TRAILER_BYTES);
        assert_eq!(
            located(&rendered).map(|trailer| trailer.packs().len()),
            Ok(4096)
        );
    }

    #[test]
    fn an_immutable_pack_path_names_its_token_and_its_id() {
        let resource = ImmutablePack::parse("4503599627370497", "p1").unwrap();
        assert_eq!(resource.path(), "/incarnation/4503599627370497/pack/p1");
        ImmutablePack::parse("4503599627370497", "a/b").unwrap_err();
        let reserved = ImmutablePack::parse("4503599627370497", "a?b\"%").unwrap();
        assert_eq!(
            reserved.path(),
            "/incarnation/4503599627370497/pack/a%3Fb%22%25"
        );
        assert_eq!(
            super::pack_etag(reserved.incarnation, &reserved.pack),
            "\"4503599627370497-a%3Fb%22%25\""
        );
        ImmutablePack::parse("04503599627370497", "p1").unwrap_err();
    }

    #[test]
    fn a_pack_release_names_one_to_the_pending_bound_of_packs() {
        let release = PackRelease::parse(b"p1\np-2\n").unwrap();
        assert_eq!(release.packs(), &[pack("p1"), pack("p-2")]);
        assert_eq!(release.render(), "p1\np-2\n");
        assert_eq!(
            PackRelease::parse(b""),
            Err(HeaderError::ManifestUnterminated)
        );
        assert_eq!(
            PackRelease::parse(b"\n"),
            Err(HeaderError::InvalidPackReleaseLine { line: 1 })
        );
        assert_eq!(
            PackRelease::parse(b"p1\na/b\n"),
            Err(HeaderError::InvalidPackReleaseLine { line: 2 })
        );
        assert_eq!(
            PackRelease::parse(b"p1"),
            Err(HeaderError::ManifestUnterminated)
        );
        let most = (0..crate::MAX_PENDING_PACKS)
            .map(|n| format!("{n:064}\n"))
            .collect::<String>();
        assert_eq!(most.len(), super::MAX_PACK_RELEASE_BYTES);
        assert!(PackRelease::parse(most.as_bytes()).is_ok());
        assert_eq!(
            PackRelease::parse(format!("{most}x\n").as_bytes()),
            Err(HeaderError::InvalidPackReleaseCount)
        );
        assert_eq!(
            PackRelease::new(Vec::new()),
            Err(HeaderError::InvalidPackReleaseCount)
        );
    }

    #[test]
    fn a_pack_release_answers_counts_only() {
        let answer = PacksReleased {
            released: 3,
            skipped: 0,
        };
        assert_eq!(answer.render(), "released 3\nskipped 0\n");
        assert_eq!(PacksReleased::parse(answer.render().as_bytes()), Ok(answer));
        for body in [
            &b"released 03\nskipped 0\n"[..],
            b"released 3\nskipped 0",
            b"released 3\n",
            b"skipped 0\nreleased 3\n",
            b"released 3\nskipped 0\np1\n",
            b"released -1\nskipped 0\n",
        ] {
            assert_eq!(
                PacksReleased::parse(body),
                Err(HeaderError::InvalidPacksReleased),
                "{body:?}"
            );
        }
    }
}
