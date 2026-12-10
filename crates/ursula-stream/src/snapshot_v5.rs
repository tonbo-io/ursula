//! Backup format 5, which Ursula 0.9, 0.10 and 0.11 write: a 0.12 restore
//! reads it so a cluster's data moves from 0.11 by backup and restore.
//!
//! Format 5 differs from format 8 only in what format 8 added for packed
//! snapshots: a stream entry has no `packs` and no `inline_parts`, and a
//! visible snapshot no `packs`. Everything else a group object holds encodes
//! alike, so these types mirror the format-5 field order with the current
//! types inside, and [`decode`] fills the added fields empty: a format-5
//! stream has no pending packs, no consumed batch keys, no staged inline
//! parts and a snapshot that is one body.

use serde::Deserialize;
use serde::Serialize;

use crate::history::HistoryEvent;
use crate::history::InheritedHistory;
use crate::model::BucketUsageSnapshot;
use crate::model::ColdChunkRef;
use crate::model::ColdGcEntry;
use crate::model::ExternalPayloadRef;
use crate::model::HotPayloadSegment;
use crate::model::ObjectPayloadRef;
use crate::model::ProducerSnapshot;
use crate::model::StreamMetadata;
use crate::model::StreamPackState;
use crate::model::StreamVisibleSnapshot;
use crate::snapshot::StreamSnapshot;
use crate::snapshot::StreamSnapshotEntry;

/// A group object of backup format 5.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct StreamSnapshotV5 {
    pub(crate) format_version: u32,
    pub(crate) buckets: Vec<String>,
    pub(crate) erased_buckets: Vec<String>,
    pub(crate) streams: Vec<StreamSnapshotEntryV5>,
    pub(crate) pending_cold_gc: Vec<ColdGcEntry>,
    pub(crate) next_cold_gc_seq: u64,
    pub(crate) bucket_usage: Vec<BucketUsageSnapshot>,
    pub(crate) last_created_at_ms: u64,
    pub(crate) history: Option<HistoryEvent>,
}

/// A stream entry of backup format 5.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct StreamSnapshotEntryV5 {
    pub(crate) metadata: StreamMetadata,
    pub(crate) hot_start_offset: u64,
    pub(crate) payload: Vec<u8>,
    pub(crate) hot_segments: Vec<HotPayloadSegment>,
    pub(crate) cold_index_generation: u64,
    pub(crate) cold_chunks: Vec<ColdChunkRef>,
    pub(crate) external_segments: Vec<ObjectPayloadRef>,
    pub(crate) retained_offset: u64,
    pub(crate) visible_snapshot: Option<StreamVisibleSnapshotV5>,
    pub(crate) producer_states: Vec<ProducerSnapshot>,
    pub(crate) retired_epoch_watermark: Option<u64>,
    pub(crate) history: u64,
    pub(crate) inherited: Option<InheritedHistory>,
}

/// A visible snapshot of backup format 5: one body, inline or in one object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct StreamVisibleSnapshotV5 {
    pub(crate) offset: u64,
    pub(crate) content_type: String,
    pub(crate) payload: Vec<u8>,
    pub(crate) digest: String,
    pub(crate) object: Option<ExternalPayloadRef>,
}

/// Decodes a group object of backup format 5 into a stream snapshot of this
/// binary's backup format, with the fields format 8 added empty. The caller
/// read its backup format first.
pub(crate) fn decode(bytes: &[u8]) -> Result<StreamSnapshot, crate::msgpack::DecodeError> {
    let v5: StreamSnapshotV5 = crate::msgpack::decode(bytes)?;
    Ok(StreamSnapshot::from(v5))
}

impl From<StreamSnapshotV5> for StreamSnapshot {
    fn from(v5: StreamSnapshotV5) -> Self {
        Self {
            format_version: crate::BACKUP_FORMAT_VERSION,
            buckets: v5.buckets,
            erased_buckets: v5.erased_buckets,
            streams: v5
                .streams
                .into_iter()
                .map(StreamSnapshotEntry::from)
                .collect(),
            pending_cold_gc: v5.pending_cold_gc,
            next_cold_gc_seq: v5.next_cold_gc_seq,
            bucket_usage: v5.bucket_usage,
            last_created_at_ms: v5.last_created_at_ms,
            history: v5.history,
        }
    }
}

impl From<StreamSnapshotEntryV5> for StreamSnapshotEntry {
    fn from(v5: StreamSnapshotEntryV5) -> Self {
        Self {
            metadata: v5.metadata,
            hot_start_offset: v5.hot_start_offset,
            payload: v5.payload,
            hot_segments: v5.hot_segments,
            cold_index_generation: v5.cold_index_generation,
            cold_chunks: v5.cold_chunks,
            external_segments: v5.external_segments,
            retained_offset: v5.retained_offset,
            visible_snapshot: v5.visible_snapshot.map(StreamVisibleSnapshot::from),
            packs: StreamPackState::default(),
            inline_parts: Vec::new(),
            producer_states: v5.producer_states,
            retired_epoch_watermark: v5.retired_epoch_watermark,
            history: v5.history,
            inherited: v5.inherited,
        }
    }
}

impl From<StreamVisibleSnapshotV5> for StreamVisibleSnapshot {
    fn from(v5: StreamVisibleSnapshotV5) -> Self {
        Self {
            offset: v5.offset,
            content_type: v5.content_type,
            payload: v5.payload,
            digest: v5.digest,
            object: v5.object,
            packs: Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use bytes::Bytes;
    use ursula_shard::BucketStreamId;

    use super::StreamSnapshotEntryV5;
    use super::StreamSnapshotV5;
    use super::StreamVisibleSnapshotV5;
    use crate::StreamCommand;
    use crate::StreamSnapshot;
    use crate::StreamStateMachine;
    use crate::decode_backup_snapshot;
    use crate::model::ColdChunkRef;
    use crate::model::ProducerRequest;
    use crate::model::StreamStatus;
    use crate::msgpack;

    /// The group object Ursula 0.11 wrote as its backup format 5 fixture: its
    /// wire sample, with a value in every field.
    fn group_object() -> Vec<u8> {
        let fixture: BTreeMap<String, Vec<u8>> =
            serde_json::from_str(include_str!("fixtures/backup-format-5.json"))
                .expect("the fixture parses");
        fixture
            .get("stream_snapshot")
            .expect("the fixture holds a group object")
            .clone()
    }

    /// A 0.11 group object (backup format 5) decodes on this release: every
    /// field it holds reaches the decoded snapshot, which is of this backup
    /// format with what format 8 added empty. The fixture is a wire sample, a
    /// value in every field rather than a consistent group, so the state
    /// machine's restore checks are not its subject here.
    #[test]
    fn a_backup_format_5_group_object_decodes_with_what_format_8_added_empty() {
        let bytes = group_object();
        // The format-5 types hold every field of the document, in order.
        let v5: StreamSnapshotV5 = msgpack::decode(&bytes).expect("format 5 decodes");
        assert_eq!(v5.format_version, 5);
        assert_eq!(
            msgpack::encode(&v5).expect("format 5 encodes"),
            bytes,
            "the format-5 types lose or reorder a field"
        );
        assert!(!v5.streams.is_empty(), "the fixture holds a stream");
        assert!(
            v5.streams.iter().any(|s| s.visible_snapshot.is_some()),
            "the fixture holds a visible snapshot"
        );

        let restored = decode_backup_snapshot(&bytes).expect("backup format 5 restores");
        assert_eq!(restored.format_version, crate::BACKUP_FORMAT_VERSION);
        assert_eq!(restored, crate::StreamSnapshot::from(v5.clone()));
        assert_eq!(restored.streams.len(), v5.streams.len());
        for (stream, old) in restored.streams.iter().zip(&v5.streams) {
            assert!(stream.packs.is_empty());
            assert!(stream.inline_parts.is_empty());
            assert_eq!(stream.metadata, old.metadata);
            assert_eq!(stream.payload, old.payload);
            assert_eq!(stream.cold_chunks, old.cold_chunks);
            assert_eq!(stream.retained_offset, old.retained_offset);
            match (&stream.visible_snapshot, &old.visible_snapshot) {
                (Some(new), Some(old)) => {
                    assert!(new.packs.is_empty());
                    assert_eq!(
                        (new.offset, &new.digest, &new.payload, &new.object),
                        (old.offset, &old.digest, &old.payload, &old.object)
                    );
                }
                (None, None) => {}
                other => panic!("the visible snapshot changed: {other:?}"),
            }
        }
    }

    /// `snapshot` as Ursula 0.11 wrote it, in backup format 5: without what
    /// format 8 added, which must be empty.
    fn as_format_5(snapshot: &StreamSnapshot) -> StreamSnapshotV5 {
        StreamSnapshotV5 {
            format_version: 5,
            buckets: snapshot.buckets.clone(),
            erased_buckets: snapshot.erased_buckets.clone(),
            streams: snapshot
                .streams
                .iter()
                .map(|s| {
                    assert!(s.packs.is_empty() && s.inline_parts.is_empty());
                    StreamSnapshotEntryV5 {
                        metadata: s.metadata.clone(),
                        hot_start_offset: s.hot_start_offset,
                        payload: s.payload.clone(),
                        hot_segments: s.hot_segments.clone(),
                        cold_index_generation: s.cold_index_generation,
                        cold_chunks: s.cold_chunks.clone(),
                        external_segments: s.external_segments.clone(),
                        retained_offset: s.retained_offset,
                        visible_snapshot: s.visible_snapshot.as_ref().map(|v| {
                            assert!(v.packs.is_empty());
                            StreamVisibleSnapshotV5 {
                                offset: v.offset,
                                content_type: v.content_type.clone(),
                                payload: v.payload.clone(),
                                digest: v.digest.clone(),
                                object: v.object.clone(),
                            }
                        }),
                        producer_states: s.producer_states.clone(),
                        retired_epoch_watermark: s.retired_epoch_watermark,
                        history: s.history,
                        inherited: s.inherited,
                    }
                })
                .collect(),
            pending_cold_gc: snapshot.pending_cold_gc.clone(),
            next_cold_gc_seq: snapshot.next_cold_gc_seq,
            bucket_usage: snapshot.bucket_usage.clone(),
            last_created_at_ms: snapshot.last_created_at_ms,
            history: snapshot.history,
        }
    }

    /// Applies `command` and checks the response is `expected`.
    fn apply(machine: &mut StreamStateMachine, command: StreamCommand, expected: &str) {
        let response = machine.apply(command);
        assert!(
            format!("{response:?}").starts_with(expected),
            "expected {expected}, got {response:?}"
        );
    }

    fn create(machine: &mut StreamStateMachine, name: &str, initial: &'static [u8]) {
        apply(
            machine,
            StreamCommand::CreateStream {
                stream_id: BucketStreamId::new("tenant", name),
                content_type: OCTET.to_owned(),
                initial_payload: Bytes::from_static(initial),
                close_after: false,
                stream_seq: None,
                stream_ttl_seconds: None,
                stream_expires_at_ms: None,
                now_ms: 1,
            },
            "Created",
        );
    }

    /// Flushes `[start, end)` cold: into an object of its own, which the cold
    /// index records, or into a shared object, which the stream's state keeps
    /// as a cold chunk ref.
    fn flush(machine: &mut StreamStateMachine, name: &str, start: u64, end: u64, shared: bool) {
        let stream_id = BucketStreamId::new("tenant", name);
        let cold_generation = machine
            .cold_index_generation(&stream_id)
            .unwrap_or_default();
        apply(
            machine,
            StreamCommand::FlushCold {
                stream_id,
                chunk: ColdChunkRef {
                    start_offset: start,
                    end_offset: end,
                    s3_path: format!("tenant/cold/{name}-{start}"),
                    object_size: end.saturating_sub(start),
                    object_offset: 0,
                    shared_object: shared,
                    payload_digest: String::new(),
                },
                cold_generation,
            },
            "ColdFlushed",
        );
    }

    const OCTET: &str = "application/octet-stream";

    /// A consistent group as 0.11 would back it up, written in backup
    /// format 5, restores on this release into the same state: the restored
    /// group's snapshot and its bucket usage equal the ones it was taken
    /// from. The group holds what a 0.11 cell holds: a stream with data both
    /// cold and hot, a visible snapshot and a producer's state, a closed
    /// stream, a stream trimmed by retention, and non-zero usage counters.
    #[test]
    fn a_consistent_format_5_group_restores_into_the_same_state() {
        let mut machine = StreamStateMachine::with_genesis(std::num::NonZeroU64::MIN);
        apply(
            &mut machine,
            StreamCommand::CreateBucket {
                bucket_id: "tenant".to_owned(),
            },
            "BucketCreated",
        );

        // Data across cold and hot refs, a visible snapshot, a producer.
        create(&mut machine, "orders", b"0.11 bytes");
        apply(
            &mut machine,
            StreamCommand::Append {
                stream_id: BucketStreamId::new("tenant", "orders"),
                content_type: Some(OCTET.to_owned()),
                payload: Bytes::from_static(b"from a producer"),
                close_after: false,
                stream_seq: None,
                producer: Some(ProducerRequest {
                    producer_id: "writer".to_owned(),
                    producer_epoch: 1,
                    producer_seq: 0,
                    digest: None,
                    ..Default::default()
                }),
                now_ms: 2,
            },
            "Appended",
        );
        flush(&mut machine, "orders", 0, 10, true);
        apply(
            &mut machine,
            StreamCommand::PublishSnapshot {
                stream_id: BucketStreamId::new("tenant", "orders"),
                snapshot_offset: 10,
                content_type: OCTET.to_owned(),
                payload: Bytes::from_static(b"state at 10"),
                now_ms: 3,
                expected_incarnation: None,
            },
            "SnapshotPublished",
        );

        // A closed stream.
        create(&mut machine, "done", b"last bytes");
        apply(
            &mut machine,
            StreamCommand::Close {
                stream_id: BucketStreamId::new("tenant", "done"),
                stream_seq: None,
                producer: None,
                now_ms: 4,
            },
            "Closed",
        );

        // A stream trimmed by retention, its cold bytes in an object of its own.
        create(&mut machine, "trimmed", b"aaaabbbbcccc");
        flush(&mut machine, "trimmed", 0, 8, false);
        apply(
            &mut machine,
            StreamCommand::PublishSnapshot {
                stream_id: BucketStreamId::new("tenant", "trimmed"),
                snapshot_offset: 8,
                content_type: OCTET.to_owned(),
                payload: Bytes::from_static(b"state at 8"),
                now_ms: 5,
                expected_incarnation: None,
            },
            "SnapshotPublished",
        );
        let incarnation = machine.stream_incarnation(&BucketStreamId::new("tenant", "trimmed"));
        apply(
            &mut machine,
            StreamCommand::AdvanceRetention {
                stream_id: BucketStreamId::new("tenant", "trimmed"),
                retained_offset: 8,
                now_ms: 6,
                expected_incarnation: incarnation,
            },
            "RetentionAdvanced",
        );

        let snapshot = machine.snapshot();
        let orders = snapshot
            .streams
            .iter()
            .find(|s| s.metadata.stream_id.stream_id == "orders")
            .expect("orders");
        assert!(!orders.cold_chunks.is_empty() && !orders.payload.is_empty());
        assert!(orders.visible_snapshot.is_some());
        assert!(!orders.producer_states.is_empty());
        assert!(
            snapshot
                .streams
                .iter()
                .any(|s| matches!(s.metadata.status, StreamStatus::Closed))
        );
        let trimmed = snapshot
            .streams
            .iter()
            .find(|s| s.metadata.stream_id.stream_id == "trimmed")
            .expect("trimmed");
        assert_eq!(trimmed.retained_offset, 8);
        let usage = machine.bucket_usage_report();
        assert!(
            usage.iter().any(|row| row.usage.committed_append_bytes > 0
                && row.usage.committed_records > 0
                && row.usage.stream_count == 3),
            "{usage:?}"
        );

        let bytes = msgpack::encode(&as_format_5(&snapshot)).expect("format 5 encodes");
        let restored = decode_backup_snapshot(&bytes).expect("backup format 5 restores");
        assert_eq!(restored, snapshot);
        let restored = StreamStateMachine::restore(restored).expect("the group restores");
        assert_eq!(restored.snapshot(), snapshot);
        assert_eq!(restored.bucket_usage_report(), usage);
    }
}
