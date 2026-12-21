//! Incremental USS4 publication. The caller supplies a read view fixed at k and the UPM1
//! captured at that boundary. This module never writes pages or changes the fill lock's rules.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

use ursula_headers::ByteRange;
use ursula_headers::IndexManifest;
use ursula_headers::MAX_SNAPSHOT_PACKS;
use ursula_headers::PackBatchKey;
use ursula_headers::PackBatchManifest;
use ursula_headers::PackCount;
use ursula_headers::PackId;
use ursula_headers::PackTrailer;
use ursula_headers::PackedCommit;
use ursula_headers::PacksStaged;
use ursula_headers::PartsManifest;
use ursula_headers::SnapshotRef;
use ursula_headers::StreamHead;

use super::Budget;
use super::COMMIT_DEADLINE;
use super::COMMIT_RESTAGES;
use super::Lengths;
use super::Outcome;
use super::PUBLISH;
use super::Remote;
use super::SizeBound;
use super::SnapshotFailure;
use super::Until;
use super::size_bound;
use super::transient;
use super::transient_part;
use crate::codec::PAGE;
use crate::codec::digest::SnapshotDigester;
use crate::codec::frame::CONTENT_TYPE;
use crate::codec::packed_snapshot::Index;
use crate::codec::packed_snapshot::Segment;
use crate::codec::packed_snapshot::segment_count;
use crate::codec::page_map::PageMap;
use crate::codec::snapshot::SnapshotFields;
use crate::log;
use crate::log::Level;
use crate::wire::Answer;
use crate::wire::Method;
use crate::wire::Request;
use crate::wire::SnapshotPart;
use crate::wire::Target;
use crate::wire::Typed;

mod minted;

pub(crate) use minted::Minted;

const PACK_BYTES: u64 = 8 << 20;

/// The encoded segments of one publish, in the directory it is given.
pub(crate) const SPOOL: &str = "snapshot.packs";

#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    #[error("USS4 index: {0}")]
    Index(#[from] crate::codec::packed_snapshot::IndexError),
    #[error("packed manifest: {0}")]
    Header(#[from] ursula_headers::HeaderError),
    #[error("compress segment: {0}")]
    Compress(#[source] std::io::Error),
    #[error("pack {0} is neither from the checked base nor this publish's batch receipts")]
    UnknownPack(PackId),
}

/// All sizes come from the same HEAD. P is conservative for the protocol's 64-byte part ids,
/// including the control line and LF; data and control bodies both fit L.
struct Limits {
    request: u64,
    parts: u64,
    pack: u64,
    packed: u64,
    pending_packs: u64,
    pending_bytes: u64,
}

impl Limits {
    fn new(head: &StreamHead, configured: u64) -> Result<Self, SnapshotFailure> {
        let missing = || SnapshotFailure::Malformed {
            what: "packed HEAD bounds",
        };
        let request = configured.min(head.max_request_bytes());
        let parts = request
            .saturating_sub(11)
            .checked_div(65)
            .unwrap_or(0)
            .min(u64::from(ursula_headers::MAX_SNAPSHOT_PARTS));
        let packed = head.max_packed_snapshot_bytes().ok_or_else(missing)?;
        let pending_packs = head.max_pending_packs().ok_or_else(missing)?;
        let pending_bytes = head.max_pending_pack_bytes().ok_or_else(missing)?;
        let pack = PACK_BYTES
            .min(parts.saturating_mul(request))
            .min(head.max_snapshot_bytes().unwrap_or(packed))
            .min(pending_bytes);
        if parts == 0 || pack == 0 || pending_packs == 0 {
            return Err(too_large(0, SizeBound::Request(request)));
        }
        Ok(Self {
            request,
            parts,
            pack,
            packed,
            pending_packs,
            pending_bytes,
        })
    }

    fn body(&self, bytes: u64) -> Result<(), SnapshotFailure> {
        if bytes > self.parts.saturating_mul(self.request) {
            return Err(too_large(bytes, SizeBound::Parts {
                part_bytes: self.request,
            }));
        }
        Ok(())
    }
}

fn too_large(bytes: u64, bound: SizeBound) -> SnapshotFailure {
    SnapshotFailure::TooLarge { bytes, bound }
}

/// V3 requires the token and offset chain, a map of this lineage and a reference at or before k.
fn reference_holds(
    map: &PageMap,
    index: &Index,
    fields: &SnapshotFields,
    remote: &Remote<'_>,
) -> bool {
    map.lineage == fields.last.lineage
        && map.reference.is_some_and(|r| {
            r.token == remote.incarnation
                && r.position <= fields.last.position
                && r.snapshot.offset <= index.fields.offset
                && index.fields.offset <= fields.offset
        })
}

fn dirty_segments(map: Option<&PageMap>, base: Option<&Index>, pages: u32) -> Vec<bool> {
    (0..segment_count(pages))
        .map(|j| {
            let count = pages.saturating_sub(j.saturating_mul(64)).min(64) as u8;
            match (map.and_then(|m| m.reference), map, base) {
                // A map that did not follow the database to `pages` missed a write path: it proves
                // no segment clean.
                (Some(reference), Some(map), Some(base)) if map.pages == pages => {
                    map.last_written
                        .get(j as usize)
                        .is_none_or(|p| *p > reference.position)
                        || base
                            .segments
                            .get(j as usize)
                            .is_none_or(|s| s.pages != count)
                }
                _ => true,
            }
        })
        .collect()
}

/// Rewrites under-half-full packs first, then smallest packs to repay twice this publish's dead
/// bytes and to keep the pack count bounded. Whole packs are selected so no dead bytes survive
/// in a selected pack. `live` includes the freshly encoded dirty segments.
fn compact(base: &Index, sizes: &[u64], dirty: &mut [bool], live: u64, pack_bytes: u64) {
    let mut kept = vec![0_u64; sizes.len()];
    let mut dead = vec![0_u64; sizes.len()];
    for (j, segment) in base.segments.iter().enumerate() {
        if let Some(bytes) = if dirty.get(j).copied().unwrap_or(true) {
            dead.get_mut(segment.pack as usize)
        } else {
            kept.get_mut(segment.pack as usize)
        } {
            *bytes = bytes.saturating_add(u64::from(segment.length));
        }
    }
    // The bound follows the packs this publish writes, which `limits.pack` sizes: a small request
    // limit makes small packs, and a cap counted in 8 MiB packs would rewrite every one of them.
    let cap = 2_u64
        .saturating_mul(live.div_ceil(pack_bytes.max(1)))
        .saturating_add(16);
    let mut selected = BTreeSet::new();
    for (p, (live, size)) in kept.iter().zip(sizes).enumerate() {
        if *live > 0 && live.saturating_mul(2) < *size {
            selected.insert(p);
        }
    }
    let mut order: Vec<_> = kept
        .iter()
        .enumerate()
        .filter(|(_, n)| **n > 0)
        .map(|(p, _)| p)
        .collect();
    order.sort_by_key(|p| sizes.get(*p).copied().unwrap_or(0));
    loop {
        let rewritten = selected
            .iter()
            .filter_map(|p| kept.get(*p))
            .fold(0_u64, |a, b| a.saturating_add(*b));
        let debt = dead
            .iter()
            .enumerate()
            .filter(|(p, _)| !selected.contains(p) && kept.get(*p).is_some_and(|n| *n > 0))
            .fold(0_u64, |a, (_, n)| a.saturating_add(*n));
        let kept_count = order.iter().filter(|p| !selected.contains(*p)).count() as u64;
        // At most one extra pack for the partly filled final output pack.
        let new_count = live
            .saturating_sub(
                kept.iter()
                    .enumerate()
                    .filter(|(p, _)| !selected.contains(p))
                    .fold(0_u64, |a, (_, n)| a.saturating_add(*n)),
            )
            .div_ceil(pack_bytes.max(1));
        if rewritten >= debt.saturating_mul(2) && kept_count.saturating_add(new_count) <= cap {
            break;
        }
        let Some(p) = order.iter().find(|p| !selected.contains(*p)) else {
            break;
        };
        selected.insert(*p);
    }
    for (j, segment) in base.segments.iter().enumerate() {
        if selected.contains(&(segment.pack as usize))
            && let Some(d) = dirty.get_mut(j)
        {
            *d = true;
        }
    }
}

/// The segment lengths of the latest snapshot, or none without a `USS4` one, within `budget`.
pub(super) fn latest_lengths(
    remote: &Remote<'_>,
    configured: u64,
    budget: Budget,
) -> Result<Option<Lengths>, SnapshotFailure> {
    let head = remote.head_in(budget)?;
    let Some(snapshot) = head.snapshot() else {
        return Ok(None);
    };
    let limit = Limits::new(&head, configured)?.request;
    let index = read_index(remote, snapshot, limit, budget)?;
    Ok(Some(Lengths::of(snapshot, &index)))
}

/// Reads a bounded index, checking every range's token, snapshot, total and length before V3.
fn read_index(
    remote: &Remote<'_>,
    snapshot: SnapshotRef,
    limit: u64,
    budget: Budget,
) -> Result<Index, SnapshotFailure> {
    let mut bytes = Vec::new();
    let mut total = None;
    loop {
        let first = bytes.len() as u64;
        let last = first
            .saturating_add(limit.saturating_sub(1))
            .min(total.unwrap_or(u64::MAX).saturating_sub(1));
        let mut request =
            Request::snapshot_read(snapshot.offset, remote.incarnation, SnapshotPart::Chunk {
                first,
                last,
            });
        // An initial range may end at EOF. Subsequent ranges are exact.
        request.split_part = total.is_some();
        let answer = remote.send_in("snapshot index", &request, budget)?;
        match &answer.typed {
            Ok(Typed::SnapshotRead { read, range })
                if read.snapshot == snapshot && read.incarnation == remote.incarnation =>
            {
                let end = match range {
                    Some(span)
                        if span.first() == first
                            && span.len() == answer.body.len() as u64
                            && total.is_none_or(|n| n == span.total()) =>
                    {
                        total = Some(span.total());
                        span.last().saturating_add(1)
                    }
                    None if first == 0 && answer.status == 200 => {
                        total = Some(answer.body.len() as u64);
                        answer.body.len() as u64
                    }
                    _ => {
                        return Err(SnapshotFailure::Malformed {
                            what: "snapshot index range",
                        });
                    }
                };
                if total.is_none_or(|n| n > ursula_headers::MAX_SNAPSHOT_BYTES) || end <= first {
                    return Err(SnapshotFailure::Malformed {
                        what: "snapshot index length",
                    });
                }
                bytes.extend_from_slice(&answer.body);
                if Some(end) == total {
                    break;
                }
            }
            _ => return Err(refusal("snapshot index", &answer, bytes.len() as u64)),
        }
    }
    let mut digest = SnapshotDigester::new(CONTENT_TYPE);
    digest.update(&bytes);
    if digest.finalize() != snapshot.digest {
        return Err(SnapshotFailure::Malformed {
            what: "snapshot index digest",
        });
    }
    let index = Index::decode(&bytes).map_err(Error::from)?;
    if index.fields.offset != snapshot.offset {
        return Err(SnapshotFailure::Malformed {
            what: "snapshot index offset",
        });
    }
    Ok(index)
}

/// USS4 stores live ranges, not physical sizes; Content-Range supplies each kept pack's exact
/// size, including dead suffixes. Inferring its size from live segments undercounts compaction.
fn pack_sizes(
    remote: &Remote<'_>,
    base: &Index,
    known: &mut BTreeMap<PackId, u64>,
) -> Result<Vec<u64>, SnapshotFailure> {
    base.packs
        .packs()
        .iter()
        .map(|pack| {
            if let Some(size) = known.get(pack) {
                return Ok(*size);
            }
            let mut request = Request::new(Method::Get, Target::Pack {
                offset: base.fields.offset,
                pack: Box::new(pack.clone()),
            });
            request.keys = remote.keys();
            request.range = Some(ByteRange::Bounded { first: 0, last: 0 });
            request.answer_bytes = 1;
            request.split_part = true;
            let answer = remote.send("pack size", &request)?;
            match answer.typed {
                Ok(Typed::PackRead {
                    incarnation,
                    range: Some(span),
                }) if incarnation == remote.incarnation
                    && span.first() == 0
                    && span.last() == 0
                    && answer.body.len() == 1 =>
                {
                    known.insert(pack.clone(), span.total());
                    Ok(span.total())
                }
                _ => Err(refusal("pack size", &answer, 0)),
            }
        })
        .collect()
}

fn refusal(what: &'static str, answer: &Answer, bytes: u64) -> SnapshotFailure {
    match &answer.typed {
        Ok(Typed::IncarnationMismatch(_)) => SnapshotFailure::TokenChanged,
        Ok(Typed::TooLarge(bound)) => too_large(bytes, size_bound(*bound)),
        Ok(Typed::PendingPacksFull(bound)) => too_large(bytes, SizeBound::Pending(*bound)),
        Ok(Typed::PackBatchConsumed(_)) => SnapshotFailure::Replan {
            retry_after: answer.retry_after,
        },
        Ok(Typed::StagedPartsFull) => SnapshotFailure::StagedPartsFull {
            status: answer.status,
        },
        Err(_malformed) => SnapshotFailure::Malformed { what },
        _ if answer.status == 404 || answer.status == 409 => SnapshotFailure::Replan {
            retry_after: answer.retry_after,
        },
        _ => SnapshotFailure::Status {
            what,
            status: answer.status,
        },
    }
}

fn stage(
    remote: &Remote<'_>,
    fields: &SnapshotFields,
    bytes: &[u8],
    limits: &Limits,
) -> Result<PartsManifest, SnapshotFailure> {
    limits.body(bytes.len() as u64)?;
    let mut parts = Vec::new();
    for chunk in bytes.chunks(usize::try_from(limits.request).unwrap_or(usize::MAX)) {
        if remote.snapper.stopped() {
            return Err(SnapshotFailure::Reset);
        }
        let request = Request {
            keys: remote.keys(),
            body: Arc::from(chunk),
            ..Request::new(Method::Post, Target::SnapshotParts {
                offset: fields.offset,
            })
        };
        let answer = remote.send_until("packed part", &request, PUBLISH, transient_part)?;
        match answer.typed {
            Ok(Typed::PartStaged(staged)) => parts.push(staged.part),
            _ => return Err(refusal("packed part", &answer, bytes.len() as u64)),
        }
    }
    PartsManifest::new(parts)
        .map_err(Error::from)
        .map_err(Into::into)
}

fn retry_batch(answer: &Answer) -> bool {
    transient(answer)
        || ((200..300).contains(&answer.status)
            && (!matches!(answer.typed, Ok(Typed::PacksStaged { .. }))
                || !PacksStaged::parse(&answer.body).is_ok_and(|packs| packs.0.len() == 1)))
}

fn retry_commit(answer: &Answer) -> bool {
    transient(answer)
        || ((200..300).contains(&answer.status)
            && !matches!(
                answer.typed,
                Ok(Typed::Snapshot(
                    ursula_headers::SnapshotPublishAnswer::Published { .. }
                ))
            ))
}

fn send_keyed(
    remote: &Remote<'_>,
    what: &'static str,
    request: &Request,
    retry: fn(&Answer) -> bool,
) -> Result<Answer, SnapshotFailure> {
    let now = std::time::Instant::now();
    remote.send_until(
        what,
        request,
        Until::Deadline(now.checked_add(COMMIT_DEADLINE).unwrap_or(now)),
        retry,
    )
}

fn upload_pack(
    remote: &Remote<'_>,
    fields: &SnapshotFields,
    bytes: &[u8],
    limits: &Limits,
) -> Result<PackId, SnapshotFailure> {
    for restage in 0..=COMMIT_RESTAGES {
        let manifest =
            PackBatchManifest::new(vec![stage(remote, fields, bytes, limits)?.parts().to_vec()])
                .map_err(Error::from)?;
        let key = crate::ids::GenId::random().map_err(super::io(
            "draw batch key",
            std::path::Path::new(crate::ids::URANDOM),
        ))?;
        let body = manifest.render().into_bytes();
        if body.len() as u64 > limits.request {
            return Err(too_large(
                body.len() as u64,
                SizeBound::Request(limits.request),
            ));
        }
        let request = Request {
            keys: remote.keys(),
            pack_batch: Some(Box::new(PackBatchKey::new(key.hex()).map_err(Error::from)?)),
            body: Arc::from(body),
            ..Request::new(Method::Put, Target::PackBatch)
        };
        let answer = send_keyed(remote, "pack batch", &request, retry_batch)?;
        if answer.status == 400 && restage < COMMIT_RESTAGES {
            continue;
        }
        if let Ok(Typed::PacksStaged { incarnation }) = answer.typed {
            if incarnation != remote.incarnation {
                return Err(SnapshotFailure::TokenChanged);
            }
            let staged = PacksStaged::parse(&answer.body).map_err(Error::from)?;
            if let [id] = staged.0.as_slice() {
                return Ok(id.clone());
            }
            return Err(SnapshotFailure::Malformed {
                what: "pack batch receipt count",
            });
        }
        return Err(refusal("pack batch", &answer, bytes.len() as u64));
    }
    Err(SnapshotFailure::Malformed { what: "pack batch" })
}

fn compress(image: &[u8]) -> Result<Vec<u8>, SnapshotFailure> {
    use std::io::Write;
    let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), 3).map_err(Error::Compress)?;
    encoder.include_contentsize(true).map_err(Error::Compress)?;
    encoder.include_checksum(true).map_err(Error::Compress)?;
    encoder
        .window_log(crate::codec::frame::ZSTD_WINDOW_LOG_MAX)
        .map_err(Error::Compress)?;
    encoder
        .set_pledged_src_size(Some(image.len() as u64))
        .map_err(Error::Compress)?;
    encoder.write_all(image).map_err(Error::Compress)?;
    encoder
        .finish()
        .map_err(Error::Compress)
        .map_err(Into::into)
}

pub(crate) struct Published {
    pub(crate) outcome: Outcome,
    pub(crate) snapshot: SnapshotRef,
    pub(crate) index: Option<Index>,
    pub(crate) bytes: u64,
}

/// Only this attempt's receipts and the checked latest base can reach the trailer (P2, P5).
fn check_references(
    index: &Index,
    base: Option<&Index>,
    minted: &BTreeSet<PackId>,
) -> Result<(), Error> {
    for pack in index.packs.packs() {
        if !minted.contains(pack) && base.is_none_or(|b| !b.packs.packs().contains(pack)) {
            return Err(Error::UnknownPack(pack.clone()));
        }
    }
    Ok(())
}

/// Publishes only dirty/compacted segments. `confirmed` durably moves the local reference before
/// retention, preserving a conservative dirty set across a crash after the remote 204 (V3).
pub(crate) fn publish(
    remote: &Remote<'_>,
    spool: &Path,
    fields: SnapshotFields,
    pages: u32,
    map: Option<&PageMap>,
    configured: u64,
    read: impl FnMut(u32, u32) -> Result<Vec<u8>, SnapshotFailure>,
    encoded: impl FnOnce() -> Result<(), SnapshotFailure>,
    confirmed: impl FnMut(SnapshotRef) -> Result<(), SnapshotFailure>,
) -> Result<Published, SnapshotFailure> {
    publish_cached(
        remote,
        &Minted::new(spool, "", remote.incarnation),
        fields,
        pages,
        map,
        configured,
        &mut BTreeMap::new(),
        read,
        encoded,
        confirmed,
    )
}

/// [`publish`] in the spool directory of `minted`, with the pack sizes `known` from earlier
/// attempts. It releases the ids earlier attempts left in `minted` first, and after the attempt
/// every id no published snapshot names.
pub(crate) fn publish_cached(
    remote: &Remote<'_>,
    minted: &Minted<'_>,
    fields: SnapshotFields,
    pages: u32,
    map: Option<&PageMap>,
    configured: u64,
    known: &mut BTreeMap<PackId, u64>,
    mut read: impl FnMut(u32, u32) -> Result<Vec<u8>, SnapshotFailure>,
    encoded: impl FnOnce() -> Result<(), SnapshotFailure>,
    mut confirmed: impl FnMut(SnapshotRef) -> Result<(), SnapshotFailure>,
) -> Result<Published, SnapshotFailure> {
    // An earlier attempt that ended without its own release (a crash) left its ids.
    minted.release(remote, &BTreeSet::new())?;
    let mut release = Some(encoded);
    let result = publish_inner(
        remote,
        minted,
        fields,
        pages,
        map,
        configured,
        known,
        &mut read,
        &mut || release.take().map_or(Ok(()), |release| release()),
        &mut confirmed,
    );
    if result.is_err() {
        discard_staged(remote);
    }
    // The packs a published index names are visible; the server skips them anyway. A
    // superseded attempt's own index was never published: none of its packs are.
    let visible = match &result {
        Ok(Published {
            outcome: Outcome::Published { .. },
            index: Some(index),
            ..
        }) => index.packs.packs().iter().cloned().collect(),
        _ => BTreeSet::new(),
    };
    let released = minted.release(remote, &visible);
    let published = result?;
    // The snapshot is published either way; ids the file still holds go with the next attempt.
    if let Err(failure) = released {
        log::emit(Level::Warn, "snapshot_packs_release_failed", &[(
            "error", &failure,
        )]);
    }
    Ok(published)
}

/// Discards the parts this attempt staged and no commit consumed (`DELETE {stream}/snapshot/parts`),
/// once. Pending packs a pack batch already made are not parts: [`Minted::release`] gives them
/// back.
fn discard_staged(remote: &Remote<'_>) {
    let request = Request {
        keys: remote.keys(),
        ..Request::new(Method::Delete, Target::StagedParts)
    };
    let _discard = remote.send_until("parts discard", &request, Until::Attempts(1), transient);
}

fn publish_inner(
    remote: &Remote<'_>,
    minted_ids: &Minted<'_>,
    fields: SnapshotFields,
    pages: u32,
    map: Option<&PageMap>,
    configured: u64,
    known: &mut BTreeMap<PackId, u64>,
    read: &mut impl FnMut(u32, u32) -> Result<Vec<u8>, SnapshotFailure>,
    release: &mut impl FnMut() -> Result<(), SnapshotFailure>,
    confirmed: &mut impl FnMut(SnapshotRef) -> Result<(), SnapshotFailure>,
) -> Result<Published, SnapshotFailure> {
    let spool_dir = minted_ids.dir();
    let head = remote.head()?;
    let limits = Limits::new(&head, configured)?;
    if let Some(latest) = head
        .snapshot()
        .filter(|snapshot| snapshot.offset >= fields.offset)
    {
        if latest.offset > fields.offset {
            return Ok(Published {
                outcome: Outcome::Superseded {
                    offset: latest.offset,
                },
                snapshot: latest,
                index: None,
                bytes: 0,
            });
        }
        // A crash or failed local fsync after 204 may leave the same boundary due again. Pack
        // ids are minted, so uploading again would create a different digest at the same W.
        let index = read_index(remote, latest, limits.request, Budget::Publish)?;
        if index.fields != fields || index.pages != pages {
            return Err(SnapshotFailure::Conflict {
                offset: fields.offset,
            });
        }
        confirmed(latest)?;
        return Ok(Published {
            outcome: Outcome::Published {
                offset: fields.offset,
            },
            snapshot: latest,
            index: Some(index),
            bytes: 0,
        });
    }
    let base = match (head.snapshot(), map.and_then(|m| m.reference)) {
        (Some(snapshot), Some(reference))
            if reference.token == remote.incarnation
                && reference.snapshot.offset <= snapshot.offset
                && snapshot.offset <= fields.offset =>
        {
            let index = read_index(remote, snapshot, limits.request, Budget::Publish)?;
            map.filter(|map| reference_holds(map, &index, &fields, remote))
                .map(|_| index)
        }
        _ => None,
    };
    known.retain(|id, _size| base.as_ref().is_some_and(|b| b.packs.packs().contains(id)));
    let sizes = base
        .as_ref()
        .map(|base| pack_sizes(remote, base, known))
        .transpose()?
        .unwrap_or_default();
    let mut dirty = dirty_segments(map.filter(|_| base.is_some()), base.as_ref(), pages);
    // Compression lengths for the dirty set give the compactor a size-independent live-byte
    // estimate. Encoded segments spill to one file of a fixed name in `spool_dir` (the
    // generation's directory), never a whole image in memory: one name per directory, so a crash
    // leaves at most one, which the next attempt truncates.
    let spool = super::Temp(spool_dir.join(SPOOL));
    use std::os::unix::fs::OpenOptionsExt;
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .mode(0o600)
        .read(true)
        .write(true)
        .open(&spool.0)
        .map_err(super::io("create", &spool.0))?;
    let mut encoded: BTreeMap<usize, (u64, u32, u32)> = BTreeMap::new();
    let mut end = 0_u64;
    {
        let mut encode = |j: usize| -> Result<(), SnapshotFailure> {
            if encoded.contains_key(&j) {
                return Ok(());
            }
            let first = (j as u32).saturating_mul(64);
            let n = pages.saturating_sub(first).min(64);
            let image = read(first, n)?;
            if image.len() != (n as usize).saturating_mul(PAGE) {
                return Err(SnapshotFailure::Malformed {
                    what: "segment image size",
                });
            }
            let bytes = compress(&image)?;
            let len =
                u32::try_from(bytes.len()).map_err(|_overflow| SnapshotFailure::Malformed {
                    what: "segment length",
                })?;
            use std::io::Write;
            file.write_all(&bytes)
                .map_err(super::io("write", &spool.0))?;
            encoded.insert(j, (end, len, crc32c::crc32c(&bytes)));
            end = end.saturating_add(u64::from(len));
            Ok(())
        };
        for (j, dirty) in dirty.iter().enumerate() {
            if *dirty {
                encode(j)?;
            }
        }
    }
    let live = (0..dirty.len()).fold(0_u64, |total, j| {
        total.saturating_add(
            encoded
                .get(&j)
                .map(|(_, len, _)| u64::from(*len))
                .or_else(|| {
                    base.as_ref()
                        .and_then(|b| b.segments.get(j))
                        .map(|s| u64::from(s.length))
                })
                .unwrap_or(0),
        )
    });
    if let Some(base) = &base {
        compact(base, &sizes, &mut dirty, live, limits.pack);
    }
    // The second pass encodes only compaction's additions.
    for (j, dirty) in dirty.iter().enumerate() {
        if *dirty && !encoded.contains_key(&j) {
            let first = (j as u32).saturating_mul(64);
            let image = read(first, pages.saturating_sub(first).min(64))?;
            let bytes = compress(&image)?;
            use std::io::Write;
            file.write_all(&bytes)
                .map_err(super::io("write", &spool.0))?;
            encoded.insert(j, (end, bytes.len() as u32, crc32c::crc32c(&bytes)));
            end = end.saturating_add(bytes.len() as u64);
        }
    }
    // Every page this publish needs is in the spool: the caller's read view at k can end before
    // the uploads, so a long upload neither holds back checkpoints nor keeps the binding alive.
    release()?;
    let mut packs = base
        .as_ref()
        .map_or_else(Vec::new, |b| b.packs.packs().to_vec());
    let mut pack_sizes = sizes;
    let mut minted = BTreeSet::new();
    let mut segments = Vec::new();
    let mut pending_bytes = 0_u64;
    let mut pack = Vec::new();
    let mut waiting: Vec<usize> = Vec::new();
    {
        let mut flush = |pack: &mut Vec<u8>,
                         waiting: &mut Vec<usize>,
                         segments: &mut Vec<Segment>|
         -> Result<(), SnapshotFailure> {
            if pack.is_empty() {
                return Ok(());
            }
            pending_bytes = pending_bytes.saturating_add(pack.len() as u64);
            if pending_bytes > limits.pending_bytes {
                return Err(too_large(
                    pending_bytes,
                    SizeBound::Pending(ursula_headers::PendingPacksLimit::Bytes(
                        limits.pending_bytes,
                    )),
                ));
            }
            if minted.len() as u64 >= limits.pending_packs {
                return Err(too_large(
                    (minted.len() as u64).saturating_add(1),
                    SizeBound::Pending(ursula_headers::PendingPacksLimit::Packs(
                        limits.pending_packs,
                    )),
                ));
            }
            let id = upload_pack(remote, &fields, pack, &limits)?;
            minted_ids.record(&id)?;
            if packs.contains(&id) || !minted.insert(id.clone()) {
                return Err(SnapshotFailure::Malformed {
                    what: "reused pack id",
                });
            }
            for j in waiting.drain(..) {
                if let Some(segment) = segments.get_mut(j) {
                    segment.pack = packs.len() as u32;
                }
            }
            known.insert(id.clone(), pack.len() as u64);
            packs.push(id);
            pack_sizes.push(pack.len() as u64);
            pack.clear();
            Ok(())
        };
        use std::os::unix::fs::FileExt;
        for j in 0..dirty.len() {
            if let Some((at, length, crc)) = encoded.get(&j) {
                if u64::from(*length) > limits.pack {
                    return Err(too_large(u64::from(*length), SizeBound::Parts {
                        part_bytes: limits.request,
                    }));
                }
                if (pack.len() as u64).saturating_add(u64::from(*length)) > limits.pack {
                    flush(&mut pack, &mut waiting, &mut segments)?;
                }
                let offset = pack.len() as u64;
                let mut bytes = vec![0; *length as usize];
                file.read_exact_at(&mut bytes, *at)
                    .map_err(super::io("read", &spool.0))?;
                pack.extend_from_slice(&bytes);
                waiting.push(j);
                segments.push(Segment {
                    pack: 0,
                    offset,
                    length: *length,
                    pages: pages.saturating_sub((j as u32).saturating_mul(64)).min(64) as u8,
                    crc: *crc,
                });
            } else {
                segments.push(
                    base.as_ref()
                        .and_then(|b| b.segments.get(j))
                        .ok_or(SnapshotFailure::Malformed {
                            what: "reused segment",
                        })?
                        .clone(),
                );
            }
        }
        flush(&mut pack, &mut waiting, &mut segments)?;
    }
    // Remove dead packs and translate segment slots, including packs removed by shrinking.
    let used: BTreeSet<_> = segments.iter().map(|s| s.pack).collect();
    let mut remap = BTreeMap::new();
    let mut kept = Vec::new();
    let mut stored = 0_u64;
    for (p, id) in packs.into_iter().enumerate() {
        if used.contains(&(p as u32)) {
            remap.insert(p as u32, kept.len() as u32);
            kept.push(id);
            stored = stored.saturating_add(pack_sizes.get(p).copied().unwrap_or(0));
        }
    }
    for segment in &mut segments {
        segment.pack = *remap
            .get(&segment.pack)
            .ok_or(SnapshotFailure::Malformed { what: "pack remap" })?;
    }
    if kept.len() as u64 > u64::from(MAX_SNAPSHOT_PACKS) {
        return Err(too_large(kept.len() as u64, SizeBound::Packs));
    }
    let index = Index {
        fields,
        pages,
        segments,
        packs: PackTrailer::new(kept).map_err(Error::from)?,
    };
    check_references(&index, base.as_ref(), &minted)?;
    let body = index.encode().map_err(Error::from)?;
    stored = stored.saturating_add(body.len() as u64);
    if stored > limits.packed {
        return Err(too_large(stored, SizeBound::Packed(limits.packed)));
    }
    let mut digester = SnapshotDigester::new(CONTENT_TYPE);
    digester.update(&body);
    let snapshot = SnapshotRef {
        offset: fields.offset,
        digest: digester.finalize(),
    };
    let latest = remote.head()?;
    if latest.snapshot() != head.snapshot() {
        return Err(SnapshotFailure::Replan { retry_after: None });
    }
    let mut answer = None;
    for restage in 0..=COMMIT_RESTAGES {
        let manifest = IndexManifest::new(stage(remote, &fields, &body, &limits)?);
        let manifest = manifest.render().into_bytes();
        if manifest.len() as u64 > limits.request {
            return Err(too_large(
                manifest.len() as u64,
                SizeBound::Request(limits.request),
            ));
        }
        let request = Request {
            keys: remote.keys(),
            content_type: Some(CONTENT_TYPE.to_owned()),
            packed: Some(Box::new(PackedCommit {
                packs: PackCount::try_from(index.packs.packs().len()).map_err(Error::from)?,
                base: base.as_ref().map(|b| b.fields.offset),
                digest: snapshot.digest,
            })),
            body: Arc::from(manifest),
            ..Request::new(Method::Put, Target::Snapshot {
                offset: fields.offset,
            })
        };
        let received = send_keyed(remote, "packed commit", &request, retry_commit)?;
        let restage_again = received.status == 400 && restage < COMMIT_RESTAGES;
        answer = Some(received);
        if !restage_again {
            break;
        }
    }
    let answer = answer.ok_or(SnapshotFailure::Malformed {
        what: "packed commit",
    })?;
    if matches!(&answer.typed, Ok(Typed::Snapshot(ursula_headers::SnapshotPublishAnswer::Published { incarnation, .. })) if *incarnation != remote.incarnation)
    {
        return Err(SnapshotFailure::TokenChanged);
    }
    if answer.status == 410 {
        // The commit consumed nothing: the parts of its index go.
        discard_staged(remote);
        let latest = remote.head()?.snapshot();
        if let Some(latest) = latest.filter(|s| s.offset > fields.offset) {
            return Ok(Published {
                outcome: Outcome::Superseded {
                    offset: latest.offset,
                },
                snapshot,
                bytes: stored,
                index: None,
            });
        }
        return Err(SnapshotFailure::Replan {
            retry_after: answer.retry_after,
        });
    }
    let outcome = match &answer.typed {
        Ok(Typed::Snapshot(
            ursula_headers::SnapshotPublishAnswer::Published {
                snapshot: found, ..
            }
            | ursula_headers::SnapshotPublishAnswer::Conflict { latest: found },
        )) if *found == snapshot => Outcome::Published {
            offset: fields.offset,
        },
        Ok(Typed::Snapshot(ursula_headers::SnapshotPublishAnswer::Conflict { latest }))
            if latest.offset > fields.offset =>
        {
            Outcome::Superseded {
                offset: latest.offset,
            }
        }
        // An earlier attempt of this boundary, whose commit applied late, published at the same
        // W. Its pack ids were minted, so its digest differs: its index names this boundary,
        // which is then published, as at the start of a publish.
        Ok(Typed::Snapshot(ursula_headers::SnapshotPublishAnswer::Conflict { latest }))
            if latest.offset == fields.offset =>
        {
            let latest = *latest;
            let earlier = read_index(remote, latest, limits.request, Budget::Publish)?;
            if earlier.fields != fields || earlier.pages != pages {
                return Err(SnapshotFailure::Conflict {
                    offset: fields.offset,
                });
            }
            confirmed(latest)?;
            // This attempt's commit was refused: the parts it staged for its index go. Its
            // pending packs, which the earlier index names none of, are released after it.
            discard_staged(remote);
            known.retain(|id, _size| earlier.packs.packs().contains(id));
            return Ok(Published {
                outcome: Outcome::Published {
                    offset: fields.offset,
                },
                snapshot: latest,
                index: Some(earlier),
                bytes: 0,
            });
        }
        _ => return Err(refusal("packed commit", &answer, stored)),
    };
    if matches!(outcome, Outcome::Published { .. }) {
        confirmed(snapshot)?;
        if let Some(previous) = head
            .snapshot()
            .map(|s| s.offset)
            .filter(|w| *w < fields.offset && *w > head.retained_offset())
        {
            let request = Request {
                keys: remote.keys(),
                ..Request::new(Method::Put, Target::Retention { offset: previous })
            };
            let _retention = remote.send("retention move", &request);
        }
    }
    known.retain(|id, _size| index.packs.packs().contains(id));
    Ok(Published {
        outcome,
        snapshot,
        bytes: stored,
        index: Some(index),
    })
}

#[cfg(test)]
mod tests;
