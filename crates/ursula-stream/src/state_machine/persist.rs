//! Snapshot / restore serialization for the Raft state machine, and the
//! import that restores a backup as a history event (#581 section 4.4).

use std::num::NonZeroU64;

use super::BucketStreamId;
use super::ColdChunkRef;
use super::ColdGcQueue;
use super::HashMap;
use super::HistoryEvent;
use super::HotBuffer;
use super::HotPayloadSegment;
use super::ObjectPayloadRef;
use super::ProducerSnapshot;
use super::ProducerState;
use super::StreamColdState;
use super::StreamErrorCode;
use super::StreamResponse;
use super::StreamSlot;
use super::StreamSnapshot;
use super::StreamSnapshotEntry;
use super::StreamSnapshotError;
use super::StreamStateMachine;
use super::compare_stream_ids;
use super::usage_ledger::UsageLedger;
use super::usage_ledger::committed_by_bucket;
use crate::usage::UsageSnapshot;
use crate::usage::UsageSnapshotError;

impl StreamStateMachine {
    pub fn snapshot(&self) -> StreamSnapshot {
        let mut buckets = self.buckets.iter().cloned().collect::<Vec<_>>();
        buckets.sort();
        let mut erased_buckets = self.erased_buckets.iter().cloned().collect::<Vec<_>>();
        erased_buckets.sort();

        let mut streams = self
            .registry
            .slots()
            .map(|slot| {
                let metadata = slot.metadata.clone();
                let stream_id = metadata.stream_id.clone();
                let payload = slot.hot_buffer.payload();
                let producer_states = producer_snapshot(&slot.producers);
                StreamSnapshotEntry {
                    metadata,
                    hot_start_offset: self.hot_start_offset(&stream_id),
                    payload,
                    hot_segments: slot.hot_buffer.hot_segments(),
                    cold_index_generation: slot.cold.cold_generation(),
                    cold_chunks: slot.cold.cold_chunks().to_vec(),
                    external_segments: slot.cold.external_segments().to_vec(),
                    retained_offset: slot.retained_offset,
                    visible_snapshot: slot.visible_snapshot.clone(),
                    packs: slot.packs.clone(),
                    inline_parts: slot.inline_parts.values().cloned().collect(),
                    producer_states,
                    retired_epoch_watermark: slot.retired_epoch_watermark,
                    history: slot.history,
                    inherited: slot.inherited,
                }
            })
            .collect::<Vec<_>>();
        streams.sort_by(|left, right| {
            compare_stream_ids(&left.metadata.stream_id, &right.metadata.stream_id)
        });

        StreamSnapshot {
            format_version: crate::BACKUP_FORMAT_VERSION,
            buckets,
            erased_buckets,
            streams,
            pending_cold_gc: self.cold_gc.entries().cloned().collect(),
            next_cold_gc_seq: self.cold_gc.next_seq(),
            bucket_usage: self.bucket_usage_report(),
            last_created_at_ms: self.last_created_at_ms,
            history: self.history,
        }
    }

    /// Applies a whole-group state import (`StreamCommand::ImportSnapshot`)
    /// of the entry at `index`, a history event (#581 section 4.4).
    ///
    /// 1. A group that already holds the import of `backup_digest` answers
    ///    it again with `already`, so a repeat after an unknown outcome is
    ///    safe.
    /// 2. Restore-only by design: importing over live state would silently
    ///    merge two histories, so a non-empty group fails closed with
    ///    [`StreamErrorCode::ImportConflict`] and an invalid payload with
    ///    [`StreamErrorCode::ImportInvalid`]. A group that applied only its
    ///    genesis is empty.
    /// 3. The restore replaces the whole state. Producer records keep the
    ///    history they were claimed in, so each is history-fenced (G2).
    ///    Each stream names the history its current one began from: the
    ///    source's, with the restored tail, or for a stream not written
    ///    since the source's latest event, the history it was last written
    ///    in (W5).
    /// 4. The new history starts in the same entry, so no restored stream
    ///    is ever served under an earlier token.
    pub(crate) fn import_snapshot(
        &mut self,
        index: u64,
        snapshot: StreamSnapshot,
        history: NonZeroU64,
        backup_digest: crate::history::BackupDigest,
        now_ms: u64,
    ) -> StreamResponse {
        if let Some(current) = self.history
            && current.imported == Some(backup_digest)
            && !crate::sim_controls::off(crate::sim_controls::Defence::ImportKey)
        {
            return StreamResponse::SnapshotImported {
                buckets: u64::try_from(self.buckets.len()).unwrap_or(u64::MAX),
                streams: u64::try_from(self.registry.slots().count()).unwrap_or(u64::MAX),
                history: current.id,
                already: true,
            };
        }
        if !self.buckets.is_empty() || !self.erased_buckets.is_empty() || !self.registry.is_empty()
        {
            return StreamResponse::error(
                StreamErrorCode::ImportConflict,
                format!(
                    "group already holds {} bucket(s); snapshot import requires an empty group",
                    self.buckets.len()
                ),
            );
        }
        let buckets = u64::try_from(snapshot.buckets.len()).unwrap_or(u64::MAX);
        let streams = u64::try_from(snapshot.streams.len()).unwrap_or(u64::MAX);
        // Each stream keeps the history it was last written in. One written
        // since the source's latest history event names the source's
        // current history, so it inherits its token there with the restored
        // tail. One not written since names an earlier history, so two
        // rewrites with no write between them report the token from before
        // both, as any other pair of events does (#581 section 4.8,
        // extensions section 2.4).
        // Every restored version counts from zero in the new history, so it
        // takes a new key: a backup holds its bucket totals, which retire,
        // and no per-version usage (F20).
        match Self::restore_counted_since(snapshot, history) {
            Ok(mut restored) => {
                // C7: the counter never goes backwards, so a later create
                // never reuses an incarnation this group already assigned.
                restored.last_created_at_ms = restored
                    .last_created_at_ms
                    .max(self.last_created_at_ms)
                    .max(now_ms);
                restored.normalize_last_created_at_ms();
                restored.history = Some(HistoryEvent {
                    id: history,
                    event_index: index,
                    previous: self.history_id(),
                    kept: index.saturating_sub(1),
                    leader: crate::HistoryLeader {
                        term: 0,
                        node_id: 0,
                    },
                    imported: Some(backup_digest),
                });
                restored.usage.keep_genesis(&self.usage);
                *self = restored;
                StreamResponse::SnapshotImported {
                    buckets,
                    streams,
                    history,
                    already: false,
                }
            }
            Err(error) => StreamResponse::error(
                StreamErrorCode::ImportInvalid,
                format!("snapshot import failed validation: {error}"),
            ),
        }
    }

    /// Keeps C7's invariant after a restore or import: `last_created_at_ms`
    /// is at least every live stream's `created_at_ms`, so the next create is
    /// unique whatever the snapshot recorded.
    fn normalize_last_created_at_ms(&mut self) {
        self.last_created_at_ms = self.max_live_created_at_ms(self.last_created_at_ms);
    }

    /// A backup's state (`ImportSnapshot`, `ursulactl backup-verify`, the
    /// cold check): every bucket total retired, and every version at zero
    /// counters and history baseline with
    /// [`LastWrite::Imported`](crate::usage::LastWrite::Imported), counted
    /// since the backup's own history and stamped `1..=n` in
    /// `compare_stream_ids` order, with no end records (F20).
    pub fn restore(snapshot: StreamSnapshot) -> Result<Self, StreamSnapshotError> {
        Self::restore_with(snapshot, RestoredUsage::Backup)
    }

    /// A group snapshot's state (F20): `snapshot` with its ledger `usage`
    /// attached, one version usage per stream in the snapshot's order, and
    /// checked exactly against the snapshot's bucket totals. Every install
    /// and every restart restores through it, so a replica keeps each
    /// version's counters, its seqs, its end records and the group's
    /// genesis.
    pub fn restore_group(
        snapshot: StreamSnapshot,
        usage: UsageSnapshot,
    ) -> Result<Self, StreamSnapshotError> {
        Self::restore_with(snapshot, RestoredUsage::Group(usage))
    }

    /// [`Self::restore`], every version counted since `counted_since`: the
    /// history of the import that restores the backup.
    fn restore_counted_since(
        snapshot: StreamSnapshot,
        counted_since: NonZeroU64,
    ) -> Result<Self, StreamSnapshotError> {
        Self::restore_with(snapshot, RestoredUsage::Imported { counted_since })
    }

    /// The one restore behind [`Self::restore`] and [`Self::restore_group`].
    fn restore_with(
        snapshot: StreamSnapshot,
        usage: RestoredUsage,
    ) -> Result<Self, StreamSnapshotError> {
        StreamSnapshot::check_format(Some(snapshot.format_version))?;
        let totals = committed_by_bucket(&snapshot.bucket_usage)?;
        // A group snapshot's totals are checked against its parts once the
        // state is built. A backup's become its retired usage.
        let (ledger, versions, imported_since, checked_totals) = match usage {
            RestoredUsage::Backup => (UsageLedger::retiring(totals), None, None, None),
            RestoredUsage::Imported { counted_since } => (
                UsageLedger::retiring(totals),
                None,
                Some(counted_since),
                None,
            ),
            // A negative control's install restores as a backup restores,
            // in the group's genesis.
            RestoredUsage::Group(usage)
                if crate::sim_controls::off(crate::sim_controls::Defence::SnapshotUsage) =>
            {
                let mut ledger = UsageLedger::retiring(totals);
                if let Some(genesis) = NonZeroU64::new(usage.genesis) {
                    ledger.record_genesis(genesis);
                }
                (ledger, None, None, None)
            }
            RestoredUsage::Group(usage) => {
                if usage.streams.len() != snapshot.streams.len() {
                    return Err(UsageSnapshotError::StreamCount {
                        streams: u64::try_from(snapshot.streams.len()).unwrap_or(u64::MAX),
                        usages: u64::try_from(usage.streams.len()).unwrap_or(u64::MAX),
                    }
                    .into());
                }
                let ledger = UsageLedger::of_group(
                    usage.genesis,
                    usage.usage_seq,
                    usage.retired_through,
                    usage.retired,
                    usage.ends,
                )?;
                (ledger, Some(usage.streams), None, Some(totals))
            }
        };
        let mut machine = Self {
            last_created_at_ms: snapshot.last_created_at_ms,
            history: snapshot.history,
            usage: ledger,
            ..Self::default()
        };
        for bucket_id in &snapshot.buckets {
            if !machine.buckets.insert(bucket_id.clone()) {
                return Err(StreamSnapshotError::DuplicateBucket(bucket_id.clone()));
            }
        }
        for bucket_id in &snapshot.erased_buckets {
            if machine.buckets.contains(bucket_id) {
                return Err(StreamSnapshotError::ActiveBucketErased(bucket_id.clone()));
            }
            if !machine.erased_buckets.insert(bucket_id.clone()) {
                return Err(StreamSnapshotError::DuplicateErasedBucket(
                    bucket_id.clone(),
                ));
            }
        }

        // A backup's seqs follow the stream-id order, whatever the order of
        // the entries. A group snapshot's usages pair with their entries
        // first.
        let mut entries = match versions {
            Some(versions) => snapshot
                .streams
                .into_iter()
                .zip(versions.into_iter().map(Some))
                .collect::<Vec<_>>(),
            None => snapshot
                .streams
                .into_iter()
                .map(|entry| (entry, None))
                .collect(),
        };
        entries.sort_by(|(left, _), (right, _)| {
            compare_stream_ids(&left.metadata.stream_id, &right.metadata.stream_id)
        });
        for (entry, version) in entries {
            let stream_id = entry.metadata.stream_id.clone();
            // Every version counts in a history (F20).
            let Some(history) = machine.history.map(|history| history.id) else {
                return Err(StreamSnapshotError::StreamWithoutHistory(stream_id));
            };
            if !machine.buckets.contains(&stream_id.bucket_id) {
                return Err(StreamSnapshotError::MissingBucket(stream_id));
            }
            if let Some(snapshot) = entry.visible_snapshot.as_ref()
                && snapshot.offset > entry.metadata.tail_offset
            {
                return Err(StreamSnapshotError::SnapshotOffsetOutOfRange {
                    stream_id,
                    snapshot_offset: snapshot.offset,
                    tail_offset: entry.metadata.tail_offset,
                });
            }
            if entry.retained_offset > entry.metadata.tail_offset {
                return Err(StreamSnapshotError::SnapshotOffsetOutOfRange {
                    stream_id,
                    snapshot_offset: entry.retained_offset,
                    tail_offset: entry.metadata.tail_offset,
                });
            }
            if !hot_segments_match_payload(&entry.hot_segments, entry.payload.len())
                || !payload_sources_cover_retained_suffix(
                    &entry.cold_chunks,
                    &entry.external_segments,
                    &entry.hot_segments,
                    entry.retained_offset,
                    entry.metadata.tail_offset,
                )
            {
                return Err(StreamSnapshotError::PayloadLengthMismatch {
                    stream_id,
                    tail_offset: entry.metadata.tail_offset,
                    payload_len: u64::try_from(entry.payload.len()).unwrap_or(u64::MAX),
                });
            }
            if machine.registry.contains_key(&stream_id) {
                return Err(StreamSnapshotError::DuplicateStream(stream_id));
            }
            if !super::inline_parts::valid_snapshot_parts(&entry.inline_parts) {
                return Err(StreamSnapshotError::InvalidInlineSnapshotParts(stream_id));
            }
            let producer_states = restore_producer_states(&stream_id, entry.producer_states)?;
            let shared_cold_paths = entry
                .cold_chunks
                .iter()
                .filter(|chunk| chunk.shared_object)
                .map(|chunk| chunk.s3_path.clone())
                .collect::<Vec<_>>();
            let hot_buffer = HotBuffer::from_snapshot(entry.payload, &entry.hot_segments);
            let usage = match version {
                Some(usage) => {
                    machine.usage.insert_bucket(&stream_id.bucket_id);
                    usage
                }
                None => machine
                    .usage
                    .restored_version(&stream_id.bucket_id, imported_since.unwrap_or(history)),
            };
            let slot = StreamSlot {
                metadata: entry.metadata,
                hot_buffer,
                cold: StreamColdState::restore(
                    entry.cold_index_generation,
                    entry.cold_chunks,
                    entry.external_segments,
                ),
                retained_offset: entry.retained_offset,
                visible_snapshot: entry.visible_snapshot,
                packs: entry.packs,
                inline_parts: entry
                    .inline_parts
                    .into_iter()
                    .map(|part| (part.id.clone(), part))
                    .collect(),
                producers: producer_states,
                retired_epoch_watermark: entry.retired_epoch_watermark,
                history: entry.history,
                inherited: entry.inherited,
                usage,
            };
            if machine.insert_stream_slot(slot).is_none() {
                return Err(StreamSnapshotError::DuplicateStream(stream_id));
            }
            for path in shared_cold_paths {
                machine.retain_shared_cold_object(&path);
            }
        }

        for entry in &snapshot.pending_cold_gc {
            if entry.bucket_id.is_empty() {
                return Err(StreamSnapshotError::UnattributedColdGc { seq: entry.seq });
            }
            if matches!(entry.target, super::ColdGcTarget::Stream(_))
                && entry.cold_generation.is_none()
            {
                return Err(StreamSnapshotError::ColdGcWithoutGeneration { seq: entry.seq });
            }
        }
        machine.cold_gc =
            ColdGcQueue::from_parts(snapshot.pending_cold_gc, snapshot.next_cold_gc_seq);
        machine.normalize_last_created_at_ms();
        if let Some(totals) = checked_totals {
            machine.check_restored_usage(&totals)?;
        }
        // The gauges of the bucket totals derive from the restored slots, so
        // a snapshot never carries gauge drift forward.
        Ok(machine)
    }
}

/// Where a restore takes each version's usage from.
enum RestoredUsage {
    /// A backup's, which holds only bucket totals: they retire, and every
    /// version counts from zero since the backup's own history.
    Backup,
    /// A backup's that an import restores: as [`Self::Backup`], every
    /// version counted since the import's history `counted_since`.
    Imported { counted_since: NonZeroU64 },
    /// A group snapshot's ledger, checked against its totals.
    Group(UsageSnapshot),
}

fn producer_snapshot(states: &HashMap<String, ProducerState>) -> Vec<ProducerSnapshot> {
    let mut producer_states = states
        .iter()
        .map(|(producer_id, state)| ProducerSnapshot {
            producer_id: producer_id.clone(),
            epoch: state.epoch,
            last_seq: state.last_seq,
            claim_digest: state.claim_digest,
            newest: state.newest.clone(),
            closed_epoch: state.closed_epoch,
            opened: state.opened,
            history: state.history,
            last_seen_ms: state.last_seen_ms,
        })
        .collect::<Vec<_>>();
    producer_states.sort_by(|left, right| left.producer_id.cmp(&right.producer_id));
    producer_states
}

fn restore_producer_states(
    stream_id: &BucketStreamId,
    snapshots: Vec<ProducerSnapshot>,
) -> Result<HashMap<String, ProducerState>, StreamSnapshotError> {
    let mut states = HashMap::with_capacity(snapshots.len());
    for snapshot in snapshots {
        if states
            .insert(snapshot.producer_id.clone(), ProducerState {
                epoch: snapshot.epoch,
                last_seq: snapshot.last_seq,
                claim_digest: snapshot.claim_digest,
                newest: snapshot.newest,
                closed_epoch: snapshot.closed_epoch,
                opened: snapshot.opened,
                history: snapshot.history,
                last_seen_ms: snapshot.last_seen_ms,
            })
            .is_some()
        {
            return Err(StreamSnapshotError::DuplicateProducer {
                stream_id: stream_id.clone(),
                producer_id: snapshot.producer_id,
            });
        }
    }
    Ok(states)
}

fn valid_cold_chunk_ref(chunk: &ColdChunkRef) -> bool {
    let logical_len = chunk.end_offset.saturating_sub(chunk.start_offset);
    chunk.end_offset > chunk.start_offset
        && !chunk.s3_path.trim().is_empty()
        && chunk
            .object_offset
            .checked_add(logical_len)
            .is_some_and(|end| end <= chunk.object_size)
}

fn valid_object_payload_ref(object: &ObjectPayloadRef) -> bool {
    let logical_len = object.end_offset.saturating_sub(object.start_offset);
    object.end_offset > object.start_offset
        && !object.s3_path.trim().is_empty()
        && object
            .object_offset
            .checked_add(logical_len)
            .is_some_and(|end| end <= object.object_size)
}

fn hot_segments_match_payload(segments: &[HotPayloadSegment], payload_len: usize) -> bool {
    let mut expected_payload_start = 0;
    for segment in segments {
        if segment.end_offset <= segment.start_offset
            || segment.payload_start != expected_payload_start
            || segment.payload_end <= segment.payload_start
            || segment.payload_end > payload_len
        {
            return false;
        }
        let (Some(logical_span), Some(stored_len)) = (
            segment.end_offset.checked_sub(segment.start_offset),
            segment.payload_end.checked_sub(segment.payload_start),
        ) else {
            return false;
        };
        let Ok(logical_len) = usize::try_from(logical_span) else {
            return false;
        };
        if logical_len != stored_len {
            return false;
        }
        expected_payload_start = segment.payload_end;
    }
    expected_payload_start == payload_len
}

/// F18 step 1: coverage is the complement of the hot buffer, so every byte
/// of `[retained, tail)` that no hot segment holds is cold and served by
/// state refs or cold-index pages. Restore therefore no longer requires the
/// replicated scalar frontier to reach the hot buffer or the tail; snapshots
/// that carry a regressed frontier (bounded-state D1) restore and install.
/// What remains checked is that every source is well formed: refs are
/// valid, and hot segments are non-empty, ordered, disjoint and end at or
/// below the tail.
fn payload_sources_cover_retained_suffix(
    cold_chunks: &[ColdChunkRef],
    external_segments: &[ObjectPayloadRef],
    hot_segments: &[HotPayloadSegment],
    retained_offset: u64,
    tail_offset: u64,
) -> bool {
    if tail_offset < retained_offset {
        return false;
    }
    if !cold_chunks.iter().all(valid_cold_chunk_ref)
        || !external_segments.iter().all(valid_object_payload_ref)
    {
        return false;
    }
    let mut previous_end = 0;
    for segment in hot_segments {
        if segment.end_offset <= segment.start_offset
            || segment.start_offset < previous_end
            || segment.end_offset > tail_offset
        {
            return false;
        }
        previous_end = segment.end_offset;
    }
    true
}
