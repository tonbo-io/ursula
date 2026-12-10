//! Packed snapshots (docs/architecture/packed-snapshots.md): pending packs,
//! batch receipts and the consumed ring, and the pack rules of a packed
//! publish. Part of the apply semantics, frozen with the format epoch.

use std::collections::BTreeSet;

use super::BucketStreamId;
use super::ColdGcTarget;
use super::StreamErrorCode;
use super::StreamErrorContext;
use super::StreamResponse;
use super::StreamStateMachine;
use super::StreamVisibleSnapshot;
use super::cold::RETENTION_COLD_GC_GRACE_MS;
use super::stream_is_expired;
use crate::model::ConsumedBatch;
use crate::model::PackRef;
use crate::model::PendingPack;
use crate::model::StreamPackState;
use crate::usage::StreamEnd;

/// The most packs one packed snapshot lists, and one batch creates
/// (`ursula_headers::MAX_SNAPSHOT_PACKS`).
pub const MAX_SNAPSHOT_PACKS: usize = ursula_headers::MAX_SNAPSHOT_PACKS as usize;

/// The most pending packs a stream holds (`ursula_headers::MAX_PENDING_PACKS`).
pub const MAX_PENDING_PACKS: usize = ursula_headers::MAX_PENDING_PACKS as usize;

/// The most bytes a packed snapshot's index and the packs it lists hold
/// (decision D4: twice a 10 GiB promise plus slack;
/// `ursula_headers::MAX_PACKED_SNAPSHOT_BYTES`).
pub const MAX_PACKED_SNAPSHOT_BYTES: u64 = ursula_headers::MAX_PACKED_SNAPSHOT_BYTES;

/// The most bytes of a stream's pending packs: equal to
/// [`MAX_PACKED_SNAPSHOT_BYTES`], so every publish within that bound can
/// stage its packs.
pub const MAX_PENDING_PACK_BYTES: u64 = MAX_PACKED_SNAPSHOT_BYTES;

/// The most bytes a stream holds inline for packed snapshots on a node
/// without a cold backend: its pending packs, and separately a packed
/// snapshot's inline index and packs.
pub const MAX_INLINE_PACKED_BYTES: u64 = ursula_headers::MAX_INLINE_PACKED_SNAPSHOT_BYTES;

/// The consumed batch keys a stream remembers.
pub const CONSUMED_BATCH_RING: usize = ursula_headers::CONSUMED_BATCH_RING;

/// The margin past the floor that every part of a batch the stream does not
/// remember must be staged after: the clock skew between leaders it covers.
pub const PACK_BATCH_FLOOR_MARGIN_MS: u64 = ursula_headers::PACK_BATCH_FLOOR_MARGIN_MS;

/// How long a pending pack lives before the leader's sweep releases it.
pub const PENDING_PACK_TTL_MS: u64 = ursula_headers::PENDING_PACK_TTL_MS;

/// The pack rules of a packed publish: the snapshot whose packs it keeps,
/// and its packs in the order of the index's trailer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PackedPublish {
    pub base: Option<u64>,
    pub pack_ids: Vec<String>,
}

/// A batch key, by the protocol's one grammar.
pub(super) fn is_batch_key(key: &str) -> bool {
    ursula_headers::PackBatchKey::valid(key.as_bytes())
}

/// A pack id, by the protocol's one grammar.
pub(super) fn is_pack_id(id: &str) -> bool {
    ursula_headers::PackId::valid(id.as_bytes())
}

fn invalid(message: impl Into<String>) -> StreamResponse {
    StreamResponse::error(StreamErrorCode::InvalidSnapshot, message)
}

fn consumed(batch: &str, retry_after_ms: Option<u64>) -> StreamResponse {
    StreamResponse::error_with_context(
        StreamErrorCode::PackBatchConsumed,
        format!("pack batch '{batch}' is consumed"),
        retry_after_ms
            .map(|ms| vec![StreamErrorContext::RetryAfterMs { ms }])
            .unwrap_or_default(),
    )
}

impl StreamPackState {
    /// Moves `batch` to the consumed ring at `now_ms`, folding the key the
    /// ring forgets into the floor, which never moves back.
    pub(super) fn consume_batch(&mut self, batch: String, now_ms: u64) {
        self.consumed.push_back(ConsumedBatch {
            batch,
            consumed_at_ms: now_ms,
        });
        while self.consumed.len() > CONSUMED_BATCH_RING {
            let Some(forgotten) = self.consumed.pop_front() else {
                break;
            };
            self.batch_floor_ms = Some(
                self.batch_floor_ms
                    .map_or(forgotten.consumed_at_ms, |floor| {
                        floor.max(forgotten.consumed_at_ms)
                    }),
            );
        }
    }

    /// Consumes each of `batches` that no pending pack carries any more.
    pub(super) fn consume_emptied(&mut self, batches: BTreeSet<String>, now_ms: u64) {
        for batch in batches {
            if !self.pending.iter().any(|pending| pending.batch == batch) {
                self.consume_batch(batch, now_ms);
            }
        }
    }
}

impl StreamStateMachine {
    /// `StagePacks`: adds a batch's packs as pending, or answers a repeat
    /// of a batch whose packs are all pending with their ids.
    pub(super) fn stage_packs(
        &mut self,
        stream_id: BucketStreamId,
        batch: String,
        packs: Vec<PackRef>,
        oldest_part_ms: u64,
        now_ms: u64,
    ) -> StreamResponse {
        if let Err(response) = self.validate_stream_scope(&stream_id) {
            return response;
        }
        let Some(stream) = self.stream_metadata(&stream_id) else {
            return StreamResponse::error(
                StreamErrorCode::StreamNotFound,
                format!("stream '{stream_id}' does not exist"),
            );
        };
        if stream_is_expired(stream, now_ms) {
            self.remove_stream_state(&stream_id, StreamEnd::Expired, now_ms);
            return StreamResponse::error(
                StreamErrorCode::StreamNotFound,
                format!("stream '{stream_id}' does not exist"),
            );
        }
        if !is_batch_key(&batch) {
            return invalid("a pack batch key is 32 lowercase hexadecimal characters");
        }
        let slot = self
            .stream_slot(&stream_id)
            .expect("stream existence checked before staging packs");
        let state = &slot.packs;

        // A batch's receipt lives on its pending packs.
        let mut receipt = state
            .pending
            .iter()
            .filter(|pending| pending.batch == batch)
            .collect::<Vec<_>>();
        if let Some(first) = receipt.first() {
            if receipt.len() != usize::from(first.batch_len) {
                return consumed(&batch, None);
            }
            receipt.sort_by_key(|pending| pending.place);
            let pack_ids = receipt
                .iter()
                .map(|pending| pending.pack.id.clone())
                .collect::<Vec<_>>();
            // This attempt's objects are referenced by nothing.
            let unreferenced = packs
                .iter()
                .filter_map(PackRef::object_path)
                .filter(|path| {
                    !receipt
                        .iter()
                        .any(|pending| pending.pack.object_path() == Some(*path))
                })
                .map(str::to_owned)
                .collect::<Vec<_>>();
            if !unreferenced.is_empty() {
                self.cold_gc.enqueue_after(
                    stream_id.bucket_id.clone(),
                    ColdGcTarget::Paths(unreferenced),
                    now_ms.saturating_add(RETENTION_COLD_GC_GRACE_MS),
                );
            }
            return StreamResponse::PacksStaged { pack_ids };
        }
        if state.consumed.iter().any(|entry| entry.batch == batch) {
            return consumed(&batch, None);
        }
        // A key the stream does not remember may be a late repeat of one
        // the ring forgot: only parts staged past the floor's margin are new.
        if let Some(floor) = state.batch_floor_ms {
            let admit_after = floor.saturating_add(PACK_BATCH_FLOOR_MARGIN_MS);
            if oldest_part_ms <= admit_after {
                return consumed(
                    &batch,
                    Some(admit_after.saturating_sub(now_ms).saturating_add(1)),
                );
            }
        }
        // A repeat whose parts are gone proposes no packs, with the times its
        // part ids carry: it learns the receipt, the consumed key or the
        // floor above, and nothing else.
        if packs.is_empty() || packs.len() > MAX_SNAPSHOT_PACKS {
            return invalid(format!(
                "a pack batch creates 1 to {MAX_SNAPSHOT_PACKS} packs"
            ));
        }
        let mut ids = BTreeSet::new();
        for pack in &packs {
            if !is_pack_id(&pack.id) || !ids.insert(pack.id.as_str()) {
                return invalid(format!("pack id '{}' is malformed or repeated", pack.id));
            }
        }

        let visible = slot.visible_snapshot.as_ref();
        if packs.iter().any(|pack| {
            state
                .pending
                .iter()
                .any(|pending| pending.pack.id == pack.id)
                || visible
                    .is_some_and(|visible| visible.packs.iter().any(|kept| kept.id == pack.id))
        }) {
            return invalid("a pack id is already in use in the stream");
        }
        if state.pending.len().saturating_add(packs.len()) > MAX_PENDING_PACKS {
            return StreamResponse::error(
                StreamErrorCode::PendingPacksLimit,
                format!("stream '{stream_id}' holds at most {MAX_PENDING_PACKS} pending packs"),
            );
        }
        let added_bytes = packs.iter().map(PackRef::size).fold(0, u64::saturating_add);
        let added_inline = packs
            .iter()
            .map(PackRef::inline_len)
            .fold(0, u64::saturating_add);
        if state.pending_bytes().saturating_add(added_bytes) > MAX_PENDING_PACK_BYTES
            || state.pending_inline_bytes().saturating_add(added_inline) > MAX_INLINE_PACKED_BYTES
        {
            return StreamResponse::error_with_context(
                StreamErrorCode::PendingPacksLimit,
                format!("stream '{stream_id}' pending pack bytes would exceed their bound"),
                vec![StreamErrorContext::PendingPackBytes],
            );
        }

        let batch_len = u16::try_from(packs.len()).expect("at most MAX_SNAPSHOT_PACKS packs");
        let pack_ids = packs.iter().map(|pack| pack.id.clone()).collect::<Vec<_>>();
        let expires_at_ms = now_ms.saturating_add(PENDING_PACK_TTL_MS);
        let slot = self
            .stream_slot_mut(&stream_id)
            .expect("stream existence checked before staging packs");
        for (place, pack) in packs.into_iter().enumerate() {
            slot.packs.pending.push(PendingPack {
                pack,
                batch: batch.clone(),
                place: u16::try_from(place).expect("at most MAX_SNAPSHOT_PACKS packs"),
                batch_len,
                expires_at_ms,
            });
        }
        self.usage_on_size_change(&stream_id);
        StreamResponse::PacksStaged { pack_ids }
    }

    /// `ExpirePendingPacks`: releases the stream's pending packs whose time
    /// passed at `now_ms`, and consumes the batches they emptied.
    pub(super) fn expire_pending_packs(
        &mut self,
        stream_id: BucketStreamId,
        now_ms: u64,
    ) -> StreamResponse {
        if let Err(response) = self.validate_stream_scope(&stream_id) {
            return response;
        }
        let Some(slot) = self.stream_slot_mut(&stream_id) else {
            return StreamResponse::error(
                StreamErrorCode::StreamNotFound,
                format!("stream '{stream_id}' does not exist"),
            );
        };
        let (expired, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut slot.packs.pending)
            .into_iter()
            .partition(|pending| pending.expires_at_ms <= now_ms);
        slot.packs.pending = kept;
        let released = self.release_taken(&stream_id, expired, now_ms);
        StreamResponse::PendingPacksExpired { released }
    }

    /// `ReleasePendingPacks`: releases the named packs that are pending, as
    /// their expiry would, and skips the others: a visible pack, one a
    /// release or an expiry took, and an id never staged. Up to
    /// [`MAX_PENDING_PACKS`] ids, each a pack id.
    pub(super) fn release_pending_packs(
        &mut self,
        stream_id: BucketStreamId,
        pack_ids: Vec<String>,
        now_ms: u64,
    ) -> StreamResponse {
        if let Err(response) = self.validate_stream_scope(&stream_id) {
            return response;
        }
        if pack_ids.is_empty()
            || pack_ids.len() > MAX_PENDING_PACKS
            || pack_ids
                .iter()
                .any(|id| !ursula_headers::PackId::valid(id.as_bytes()))
        {
            return invalid(format!(
                "a pack release names 1 to {MAX_PENDING_PACKS} pack ids"
            ));
        }
        let Some(stream) = self.stream_metadata(&stream_id) else {
            return StreamResponse::error(
                StreamErrorCode::StreamNotFound,
                format!("stream '{stream_id}' does not exist"),
            );
        };
        if stream_is_expired(stream, now_ms) {
            return StreamResponse::error(
                StreamErrorCode::StreamNotFound,
                format!("stream '{stream_id}' does not exist"),
            );
        }
        let named = pack_ids.into_iter().collect::<BTreeSet<_>>();
        let slot = self
            .stream_slot_mut(&stream_id)
            .expect("stream existence checked before releasing packs");
        let (taken, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut slot.packs.pending)
            .into_iter()
            .partition(|pending| named.contains(&pending.pack.id));
        slot.packs.pending = kept;
        let released = self.release_taken(&stream_id, taken, now_ms);
        StreamResponse::PendingPacksReleased { released }
    }

    /// Releases pending packs already taken out of `stream_id`'s pending
    /// list: consumes the batches they emptied, deletes their objects after
    /// the grace, and recounts the stream's bytes. Answers how many.
    fn release_taken(
        &mut self,
        stream_id: &BucketStreamId,
        taken: Vec<PendingPack>,
        now_ms: u64,
    ) -> u64 {
        if taken.is_empty() {
            return 0;
        }
        let released = u64::try_from(taken.len()).unwrap_or(u64::MAX);
        let batches = taken
            .iter()
            .map(|pending| pending.batch.clone())
            .collect::<BTreeSet<_>>();
        self.stream_slot_mut(stream_id)
            .expect("the stream holds the packs it released")
            .packs
            .consume_emptied(batches, now_ms);
        let paths = taken
            .iter()
            .filter_map(|pending| pending.pack.object_path())
            .map(str::to_owned)
            .collect::<Vec<_>>();
        if !paths.is_empty() {
            self.cold_gc.enqueue_after(
                stream_id.bucket_id.clone(),
                ColdGcTarget::Paths(paths),
                now_ms.saturating_add(RETENTION_COLD_GC_GRACE_MS),
            );
        }
        self.usage_on_size_change(stream_id);
        released
    }

    /// Checks the pack rules of a packed publish against `stream_id`'s
    /// state, in the order the protocol answers them, and returns the new
    /// snapshot's pack set. `index_len` and `index_inline` describe the
    /// index. Changes nothing.
    pub(super) fn check_packed_publish(
        &self,
        stream_id: &BucketStreamId,
        packed: &PackedPublish,
        index_len: u64,
        index_inline: bool,
        tail_offset: u64,
    ) -> Result<Vec<PackRef>, StreamResponse> {
        let slot = self
            .stream_slot(stream_id)
            .expect("stream existence checked before a packed publish");
        let current = slot.visible_snapshot.as_ref();
        if packed.pack_ids.is_empty() || packed.pack_ids.len() > MAX_SNAPSHOT_PACKS {
            return Err(invalid(format!(
                "a packed snapshot lists 1 to {MAX_SNAPSHOT_PACKS} packs"
            )));
        }
        let mut seen = BTreeSet::new();
        for id in &packed.pack_ids {
            if !is_pack_id(id) || !seen.insert(id.as_str()) {
                return Err(invalid(format!("pack id '{id}' is malformed or repeated")));
            }
        }
        let kept_in = |snapshot: &StreamVisibleSnapshot, id: &str| -> Option<PackRef> {
            snapshot.packs.iter().find(|pack| pack.id == id).cloned()
        };
        if packed.base.is_none()
            && let Some(current) = current
            && packed
                .pack_ids
                .iter()
                .any(|id| kept_in(current, id).is_some())
        {
            return Err(invalid(
                "a packed snapshot that keeps packs of the latest snapshot names it as its base",
            ));
        }
        let conflict = |message: String| match current {
            Some(current) => StreamResponse::error_with_next_offset_and_context(
                StreamErrorCode::SnapshotConflict,
                message,
                tail_offset,
                vec![StreamErrorContext::LatestSnapshot {
                    offset: current.offset,
                    digest: current.digest.clone(),
                }],
            ),
            None => StreamResponse::error_with_next_offset(
                StreamErrorCode::SnapshotConflict,
                message,
                tail_offset,
            ),
        };
        let base = match packed.base {
            Some(base) => match current {
                Some(current) if current.offset == base => Some(current),
                _ => {
                    return Err(conflict(format!(
                        "packed snapshot base {base} is not the latest snapshot"
                    )));
                }
            },
            None => None,
        };
        let mut packs = Vec::with_capacity(packed.pack_ids.len());
        for id in &packed.pack_ids {
            let pending = slot
                .packs
                .pending
                .iter()
                .find(|pending| &pending.pack.id == id)
                .map(|pending| pending.pack.clone());
            let Some(pack) = pending.or_else(|| base.and_then(|base| kept_in(base, id))) else {
                return Err(conflict(format!(
                    "pack '{id}' is neither pending nor kept from the base"
                )));
            };
            packs.push(pack);
        }
        let stored = packs
            .iter()
            .map(PackRef::size)
            .fold(index_len, u64::saturating_add);
        let inline = packs.iter().map(PackRef::inline_len).fold(
            if index_inline { index_len } else { 0 },
            u64::saturating_add,
        );
        if stored > MAX_PACKED_SNAPSHOT_BYTES || inline > MAX_INLINE_PACKED_BYTES {
            return Err(StreamResponse::error(
                StreamErrorCode::SnapshotTooLarge,
                format!("packed snapshot of {stored} bytes exceeds its bound"),
            ));
        }
        Ok(packs)
    }

    /// Takes the packs of a publish out of the pending set and consumes the
    /// batches that emptied, at the publish's `now_ms`.
    pub(super) fn take_published_pending(
        &mut self,
        stream_id: &BucketStreamId,
        packs: &[PackRef],
        now_ms: u64,
    ) {
        let slot = self
            .stream_slot_mut(stream_id)
            .expect("stream existence checked before a packed publish");
        let ids = packs
            .iter()
            .map(|pack| pack.id.as_str())
            .collect::<BTreeSet<_>>();
        let mut batches = BTreeSet::new();
        slot.packs.pending.retain(|pending| {
            let published = ids.contains(pending.pack.id.as_str());
            if published {
                batches.insert(pending.batch.clone());
            }
            !published
        });
        slot.packs.consume_emptied(batches, now_ms);
    }
}

/// The object paths of `superseded`'s packs that `kept` does not list.
pub(super) fn released_pack_paths(superseded: &[PackRef], kept: &[PackRef]) -> Vec<String> {
    superseded
        .iter()
        .filter(|pack| !kept.iter().any(|kept| kept.id == pack.id))
        .filter_map(PackRef::object_path)
        .map(str::to_owned)
        .collect()
}
