//! Independent evaluation of extensions Section 2.6, sharing syntax and bounds with the server.

use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::sync::Arc;

use ursula_headers::IndexManifest;
use ursula_headers::PackBatchConsumed;
use ursula_headers::PackBatchManifest;
use ursula_headers::PackId;
use ursula_headers::PackRelease;
use ursula_headers::PackTrailer;
use ursula_headers::PackedCommit;
use ursula_headers::PacksReleased;
use ursula_headers::PacksStaged;
use ursula_headers::PendingPacksLimit;
use ursula_headers::SnapshotRef;
use ursula_headers::packs::pack_etag;

use super::ACCEPT_RANGES_BYTES;
use super::CACHE_CONTROL;
use super::CONTENT_TYPE;
use super::ContentRange;
use super::ErrorCode;
use super::Incarnation;
use super::IncarnationMismatch;
use super::ModelServer;
use super::Offset;
use super::PartId;
use super::Ranges;
use super::RawAnswer;
use super::Request;
use super::SizeLimit;
use super::SnapshotDigester;
use super::SnapshotPublishAnswer;
use super::Stream;
use super::names;
use super::out_of_range;
use super::precondition;
use super::publish_answer;
use super::read_refused;
use super::refusal;
use super::size_refusal;
use super::stream::Snapshot;
use crate::wire::Target;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Pending {
    pub(super) body: Arc<[u8]>,
    expires_ms: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Packs {
    pub(super) pending: BTreeMap<PackId, Pending>,
    batches: BTreeMap<String, Vec<PackId>>,
    consumed: VecDeque<(String, u64)>,
    floor_ms: Option<u64>,
}

impl Packs {
    fn consume_empty(&mut self, now_ms: u64) {
        let empty: Vec<_> = self
            .batches
            .iter()
            .filter(|(_, ids)| ids.iter().all(|id| !self.pending.contains_key(id)))
            .map(|(key, _)| key.clone())
            .collect();
        for key in empty {
            self.batches.remove(&key);
            self.consumed.push_back((key, now_ms));
            while self.consumed.len() > ursula_headers::CONSUMED_BATCH_RING {
                if let Some((_, time)) = self.consumed.pop_front() {
                    self.floor_ms = Some(self.floor_ms.map_or(time, |old| old.max(time)));
                }
            }
        }
    }

    fn pending_bytes(&self) -> u64 {
        self.pending
            .values()
            .fold(0_u64, |n, p| n.saturating_add(p.body.len() as u64))
    }
}

/// Released bytes are held physically for planned responses, but never resolved by new reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Released {
    pub(super) body: Arc<[u8]>,
    pub(super) delete_at_ms: u64,
}

impl ModelServer {
    pub(super) fn packed_limit(&self) -> u64 {
        if self.limits.max_snapshot_bytes.is_some() {
            ursula_headers::MAX_PACKED_SNAPSHOT_BYTES
        } else {
            ursula_headers::MAX_INLINE_PACKED_SNAPSHOT_BYTES
        }
    }

    pub(super) fn batch_limit(&self) -> u64 {
        self.limits
            .max_snapshot_bytes
            .unwrap_or(ursula_headers::MAX_INLINE_PACKED_SNAPSHOT_BYTES)
    }

    pub(super) fn sweep_packs(&mut self) {
        let now = self.clock_ms;
        for stream in self.streams.values_mut() {
            let expired: Vec<_> = stream
                .packs
                .pending
                .iter()
                .filter(|(_, pending)| pending.expires_ms <= now)
                .map(|(id, _)| id.clone())
                .collect();
            for id in expired {
                if let Some(pack) = stream.packs.pending.remove(&id) {
                    self.released.push(Released {
                        body: pack.body,
                        delete_at_ms: now.saturating_add(ursula_headers::SNAPSHOT_RELEASE_GRACE_MS),
                    });
                }
            }
            stream.packs.consume_empty(now);
        }
        self.released.retain(|pack| pack.delete_at_ms > now);
    }

    pub(super) fn pack_batch(&mut self, path: &str, request: &Request) -> RawAnswer {
        self.sweep_parts();
        let history = self.history;
        let (now, batch_limit, packed_limit) =
            (self.clock_ms, self.batch_limit(), self.packed_limit());
        let Some(key) = &request.pack_batch else {
            return refusal(400, ErrorCode::InvalidHeader);
        };
        let stream = match self.stream(path, request) {
            Ok(s) => s,
            Err(answer) => return answer,
        };
        let token = stream.token_in(history);
        // The receipt precedes all body and part resolution, including a lost reply retry.
        if let Some(ids) = stream.packs.batches.get(key.as_str()) {
            return if ids.iter().all(|id| stream.packs.pending.contains_key(id)) {
                staged(token, ids.clone())
            } else {
                consumed(None)
            };
        }
        if stream
            .packs
            .consumed
            .iter()
            .any(|(batch, _)| batch == key.as_str())
        {
            return consumed(None);
        }
        let floor = stream.packs.floor_ms;
        let Ok(manifest) = PackBatchManifest::parse(&request.body) else {
            return refusal(400, ErrorCode::InvalidPartsCommit);
        };
        // A forgotten repeat is refused even if all of its parts have already been swept.
        if let Some(floor) = floor {
            let after = floor.saturating_add(ursula_headers::PACK_BATCH_FLOOR_MARGIN_MS);
            let oldest = manifest.parts().filter_map(part_time).min();
            if oldest.is_none_or(|time| time <= after) {
                return consumed(Some(
                    after.saturating_sub(now).saturating_add(1).div_ceil(1000),
                ));
            }
        }
        let mut bodies = Vec::new();
        let mut total = 0_u64;
        for parts in manifest.packs() {
            let mut body = Vec::new();
            for id in parts {
                let Some(part) = self
                    .parts
                    .get(id.as_str())
                    .filter(|p| p.path == path && p.token == token)
                else {
                    return refusal(400, ErrorCode::UnknownPart);
                };
                total = total.saturating_add(part.body.len() as u64);
                if total > batch_limit {
                    return size_refusal(SizeLimit::Snapshot(batch_limit));
                }
                body.extend_from_slice(&part.body);
            }
            bodies.push(Arc::<[u8]>::from(body));
        }
        let Some(stream) = self.streams.get_mut(path) else {
            return refusal(404, ErrorCode::StreamNotFound);
        };
        if stream.packs.pending.len().saturating_add(bodies.len()) as u64
            > ursula_headers::MAX_PENDING_PACKS
        {
            return pending_full(PendingPacksLimit::Packs(ursula_headers::MAX_PENDING_PACKS));
        }
        if stream.packs.pending_bytes().saturating_add(total) > packed_limit {
            return pending_full(PendingPacksLimit::Bytes(packed_limit));
        }
        let mut ids = Vec::new();
        for body in bodies {
            self.minted = self.minted.saturating_add(1);
            let id =
                PackId::new(format!("model-{:016x}", self.minted)).expect("minted visible ASCII");
            stream.packs.pending.insert(id.clone(), Pending {
                body,
                expires_ms: now.saturating_add(ursula_headers::PENDING_PACK_TTL_MS),
            });
            ids.push(id);
        }
        stream
            .packs
            .batches
            .insert(key.as_str().to_owned(), ids.clone());
        for id in manifest.parts() {
            self.parts.remove(id.as_str());
        }
        staged(token, ids)
    }

    /// `DELETE {stream}/snapshot/packs`: releases the named packs that are pending, as their
    /// expiry would, skips every other id, and answers only how many of each.
    pub(super) fn pack_release(&mut self, path: &str, request: &Request) -> RawAnswer {
        let history = self.history;
        let now = self.clock_ms;
        let Ok(release) = PackRelease::parse(&request.body) else {
            return refusal(400, ErrorCode::InvalidRequest);
        };
        let stream = match self.stream(path, request) {
            Ok(s) => s,
            Err(answer) => return answer,
        };
        let token = stream.token_in(history);
        let mut released = Vec::new();
        for id in release.packs() {
            if let Some(pack) = stream.packs.pending.remove(id) {
                released.push(Released {
                    body: pack.body,
                    delete_at_ms: now.saturating_add(ursula_headers::SNAPSHOT_RELEASE_GRACE_MS),
                });
            }
        }
        stream.packs.consume_empty(now);
        let counts = PacksReleased {
            released: released.len() as u64,
            skipped: release.packs().len().saturating_sub(released.len()) as u64,
        };
        self.released.extend(released);
        let mut answer = RawAnswer::new(200);
        answer.header(names::STREAM_INCARNATION, token.to_string());
        answer.header(CONTENT_TYPE, "text/plain".to_owned());
        answer.body = counts.render().into_bytes();
        answer
    }

    pub(super) fn packed_commit(
        &mut self,
        path: &str,
        request: &Request,
        offset: Offset,
        commit: PackedCommit,
    ) -> RawAnswer {
        self.sweep_parts();
        let history = self.history;
        let (batch_limit, packed_limit) = (self.batch_limit(), self.packed_limit());
        let ours = SnapshotRef {
            offset,
            digest: commit.digest,
        };
        let stream = match self.stream(path, request) {
            Ok(s) => s,
            Err(answer) => return answer,
        };
        let token = stream.token_in(history);
        if let Some(latest) = stream.snapshot.as_ref().map(|s| s.snapshot) {
            if latest == ours {
                return publish_answer(&SnapshotPublishAnswer::Published {
                    snapshot: ours,
                    incarnation: token,
                });
            }
            if latest.offset >= offset {
                return publish_answer(&SnapshotPublishAnswer::Conflict { latest });
            }
        }
        if let Some(answer) = out_of_range(offset, stream.retained, stream.tail()) {
            return answer;
        }
        let Some(content_type) = &request.content_type else {
            return refusal(400, ErrorCode::MissingContentType);
        };
        let Ok(manifest) = IndexManifest::parse(&request.body) else {
            return refusal(400, ErrorCode::InvalidPartsCommit);
        };
        let mut index = Vec::new();
        for id in manifest.parts().parts() {
            let Some(part) = self
                .parts
                .get(id.as_str())
                .filter(|p| p.path == path && p.token == token)
            else {
                return refusal(400, ErrorCode::UnknownPart);
            };
            if (index.len() as u64).saturating_add(part.body.len() as u64) > batch_limit {
                return size_refusal(SizeLimit::Snapshot(batch_limit));
            }
            index.extend_from_slice(&part.body);
        }
        // Assembly consumes the index parts even when later content checks refuse it.
        for id in manifest.parts().parts() {
            self.parts.remove(id.as_str());
        }
        let mut digester = SnapshotDigester::new(content_type);
        digester.update(&index);
        if digester.finalize() != commit.digest {
            return refusal(400, ErrorCode::SnapshotDigestMismatch);
        }
        let trailer = match trailer(&index) {
            Ok(t) => t,
            Err(_malformed) => return refusal(400, ErrorCode::InvalidPartsCommit),
        };
        if trailer.packs().len() as u32 != commit.packs.get() {
            return refusal(400, ErrorCode::InvalidPartsCommit);
        }
        let Some(stream) = self.streams.get_mut(path) else {
            return refusal(404, ErrorCode::StreamNotFound);
        };
        let latest = stream.snapshot.as_ref();
        // Missing base is malformed before a stale-base or foreign-pack conflict.
        if commit.base.is_none()
            && trailer
                .packs()
                .iter()
                .any(|id| latest.is_some_and(|s| s.packs.contains_key(id)))
        {
            return refusal(400, ErrorCode::InvalidPartsCommit);
        }
        if commit
            .base
            .is_some_and(|base| latest.is_none_or(|s| s.snapshot.offset != base))
        {
            return pack_conflict(latest, stream.tail());
        }
        let mut packs = BTreeMap::new();
        for id in trailer.packs() {
            let body = stream
                .packs
                .pending
                .get(id)
                .map(|p| Arc::clone(&p.body))
                .or_else(|| {
                    commit
                        .base
                        .and_then(|_| latest.and_then(|s| s.packs.get(id).cloned()))
                });
            let Some(body) = body else {
                return pack_conflict(latest, stream.tail());
            };
            packs.insert(id.clone(), body);
        }
        let total = packs
            .values()
            .fold(index.len() as u64, |n, b| n.saturating_add(b.len() as u64));
        if total > packed_limit {
            return size_refusal(SizeLimit::PackedSnapshot(packed_limit));
        }
        for id in packs.keys() {
            stream.packs.pending.remove(id);
        }
        stream.packs.consume_empty(self.clock_ms);
        let snapshot = Snapshot {
            snapshot: ours,
            content_type: content_type.clone(),
            body: Arc::from(index),
            packs,
        };
        self.released
            .extend(replace_snapshot(stream, snapshot, self.clock_ms));
        publish_answer(&SnapshotPublishAnswer::Published {
            snapshot: ours,
            incarnation: token,
        })
    }

    pub(super) fn pack_read(
        &self,
        path: &str,
        request: &Request,
        target: &Target,
        ranges: Ranges,
    ) -> RawAnswer {
        let (offset, id, immutable_token) = match target {
            Target::Pack { offset, pack } => (Some(*offset), pack.as_ref(), None),
            Target::ImmutablePack(resource) => (None, &resource.pack, Some(resource.incarnation)),
            _ => return refusal(400, ErrorCode::InvalidResource),
        };
        let Some(stream) = self.streams.get(path) else {
            return refusal(404, ErrorCode::StreamNotFound);
        };
        let token = stream.token_in(self.history);
        let Some(snapshot) = stream
            .snapshot
            .as_ref()
            .filter(|s| offset.is_none_or(|o| o == s.snapshot.offset))
        else {
            return read_refused(404, ErrorCode::SnapshotNotFound, token);
        };
        let Some(body) = snapshot.packs.get(id) else {
            return read_refused(404, ErrorCode::SnapshotNotFound, token);
        };
        let range = match ranges {
            Ranges::Honored => request.range.and_then(|r| r.resolve(body.len() as u64)),
            Ranges::Ignored => None,
        };
        if let Some(unsatisfied @ ContentRange::Unsatisfied { .. }) = range {
            let mut answer = read_refused(416, ErrorCode::RangeNotSatisfiable, token);
            unsatisfied.render(answer.emit());
            return answer;
        }
        if immutable_token.is_some_and(|given| given != token) {
            let mut answer = refusal(412, ErrorCode::IncarnationMismatch);
            IncarnationMismatch {
                current: Some(token),
            }
            .render(answer.emit());
            return answer;
        }
        if let Err(answer) = precondition(stream, request, self.history) {
            return answer;
        }
        let mut answer = RawAnswer::new(if range.is_some() { 206 } else { 200 });
        answer.header(names::STREAM_INCARNATION, token.to_string());
        answer.header(names::ACCEPT_RANGES, ACCEPT_RANGES_BYTES);
        answer.header("etag", pack_etag(token, id));
        answer.header(CONTENT_TYPE, "application/octet-stream");
        if immutable_token.is_some() {
            answer.header(CACHE_CONTROL, "public, max-age=31536000, immutable");
        } else {
            answer.header(
                names::STREAM_SNAPSHOT_OFFSET,
                snapshot.snapshot.offset.to_string(),
            );
            answer.header(
                names::STREAM_SNAPSHOT_DIGEST,
                snapshot.snapshot.digest.to_string(),
            );
        }
        answer.body = match range {
            Some(ContentRange::Partial(span)) => {
                ContentRange::Partial(span).render(answer.emit());
                let start = usize::try_from(span.first()).unwrap_or(usize::MAX);
                let end = usize::try_from(span.last()).unwrap_or(usize::MAX);
                body.get(start..=end).unwrap_or_default().to_vec()
            }
            _ => body.to_vec(),
        };
        answer
    }
}

pub(super) fn replace_snapshot(stream: &mut Stream, snapshot: Snapshot, now: u64) -> Vec<Released> {
    let mut released = Vec::new();
    if let Some(old) = stream.snapshot.replace(snapshot) {
        for (id, body) in old.packs {
            if stream
                .snapshot
                .as_ref()
                .is_none_or(|s| !s.packs.contains_key(&id))
            {
                released.push(Released {
                    body,
                    delete_at_ms: now.saturating_add(ursula_headers::SNAPSHOT_RELEASE_GRACE_MS),
                });
            }
        }
    }
    released
}

fn trailer(index: &[u8]) -> Result<PackTrailer, ursula_headers::HeaderError> {
    let (before, end) = index
        .split_last_chunk::<{ ursula_headers::PACK_TRAILER_FIXED_BYTES }>()
        .ok_or(ursula_headers::HeaderError::InvalidPackTrailer)?;
    let end = PackTrailer::locate(end, index.len() as u64)?;
    let start = before
        .len()
        .checked_sub(end.entries_len as usize)
        .ok_or(ursula_headers::HeaderError::InvalidPackTrailer)?;
    PackTrailer::parse(end, before.get(start..).unwrap_or_default())
}

fn part_time(id: &PartId) -> Option<u64> {
    id.as_str()
        .get(..16)
        .and_then(|s| u64::from_str_radix(s, 16).ok())
}

fn consumed(retry_after_secs: Option<u64>) -> RawAnswer {
    let mut answer = refusal(409, ErrorCode::PackBatchConsumed);
    PackBatchConsumed { retry_after_secs }.render(answer.emit());
    answer
}

fn staged(token: Incarnation, ids: Vec<PackId>) -> RawAnswer {
    let mut answer = RawAnswer::new(201);
    answer.header(names::STREAM_INCARNATION, token.to_string());
    answer.body = PacksStaged(ids).render().into_bytes();
    answer
}

fn pending_full(limit: PendingPacksLimit) -> RawAnswer {
    let mut answer = refusal(413, ErrorCode::PendingPacksLimit);
    limit.render(answer.emit());
    answer
}

fn pack_conflict(latest: Option<&Snapshot>, tail: Offset) -> RawAnswer {
    match latest {
        Some(latest) => publish_answer(&SnapshotPublishAnswer::Conflict {
            latest: latest.snapshot,
        }),
        None => {
            let mut answer = refusal(409, ErrorCode::SnapshotConflict);
            answer.header(names::STREAM_NEXT_OFFSET, tail.to_string());
            answer
        }
    }
}

#[cfg(test)]
mod tests;
