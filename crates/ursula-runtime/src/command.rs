use ursula_shard::ShardPlacement;
use ursula_stream::StreamCommand;
use ursula_stream::StreamSnapshot;
use ursula_stream::UsageSnapshot;

use crate::request::AdvanceRetentionRequest;
use crate::request::AppendExternalRequest;
use crate::request::AppendRequest;
use crate::request::CloseStreamRequest;
use crate::request::CompactColdRequest;
use crate::request::CreateStreamExternalRequest;
use crate::request::CreateStreamRequest;
use crate::request::DeleteStreamRequest;
use crate::request::FlushColdRequest;
use crate::request::PublishSnapshotRequest;
use crate::request::PurgeBucketRequest;
use crate::request::StagePacksRequest;

/// A group's state as its snapshot holds it. The snapshot codec writes it
/// as protobuf frames, so it has no serde form, and a backup exports only
/// its `stream_snapshot` (backup format 8).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupSnapshot {
    pub placement: ShardPlacement,
    pub group_commit_index: u64,
    pub stream_snapshot: StreamSnapshot,
    /// The usage ledger beside the stream snapshot (F20): one version usage
    /// per stream of `stream_snapshot`, in its order, the end records, the
    /// retired rows, the seqs and the genesis.
    pub usage: UsageSnapshot,
}

impl From<crate::request::ImportGroupStateRequest> for StreamCommand {
    fn from(request: crate::request::ImportGroupStateRequest) -> Self {
        Self::ImportSnapshot {
            snapshot: request.snapshot,
            history: request.history,
            backup_digest: request.backup_digest,
            now_ms: request.now_ms,
        }
    }
}

/// Wraps `command` in the `Stream-Incarnation` precondition (D12) when the
/// request carried one; a request without it proposes `command` unchanged.
fn if_incarnation(command: StreamCommand, incarnation: Option<u64>) -> StreamCommand {
    match incarnation {
        Some(incarnation) => StreamCommand::IfIncarnation {
            incarnation,
            command: Box::new(command),
        },
        None => command,
    }
}

impl From<CreateStreamRequest> for StreamCommand {
    fn from(request: CreateStreamRequest) -> Self {
        let command = Self::CreateStream {
            stream_id: request.stream_id,
            content_type: request.content_type,
            initial_payload: request.initial_payload,
            close_after: request.close_after,
            stream_seq: request.stream_seq,
            stream_ttl_seconds: request.stream_ttl_seconds,
            stream_expires_at_ms: request.stream_expires_at_ms,
            now_ms: request.now_ms,
        };
        if_incarnation(command, request.if_incarnation)
    }
}

impl From<CreateStreamExternalRequest> for StreamCommand {
    fn from(request: CreateStreamExternalRequest) -> Self {
        let command = Self::CreateExternal {
            stream_id: request.stream_id,
            content_type: request.content_type,
            initial_payload: request.initial_payload,
            message_count: request.message_count,
            close_after: request.close_after,
            stream_seq: request.stream_seq,
            stream_ttl_seconds: request.stream_ttl_seconds,
            stream_expires_at_ms: request.stream_expires_at_ms,
            now_ms: request.now_ms,
        };
        if_incarnation(command, request.if_incarnation)
    }
}

impl From<AppendRequest> for StreamCommand {
    fn from(request: AppendRequest) -> Self {
        let command = Self::Append {
            stream_id: request.stream_id,
            content_type: Some(request.content_type),
            payload: request.payload,
            close_after: request.close_after,
            stream_seq: request.stream_seq,
            producer: request.producer,
            now_ms: request.now_ms,
        };
        if_incarnation(command, request.if_incarnation)
    }
}

impl From<AppendExternalRequest> for StreamCommand {
    fn from(request: AppendExternalRequest) -> Self {
        let command = Self::AppendExternal {
            stream_id: request.stream_id,
            content_type: Some(request.content_type),
            payload: request.payload,
            message_count: request.message_count,
            close_after: request.close_after,
            stream_seq: request.stream_seq,
            producer: request.producer,
            now_ms: request.now_ms,
        };
        if_incarnation(command, request.if_incarnation)
    }
}

impl From<PublishSnapshotRequest> for StreamCommand {
    fn from(request: PublishSnapshotRequest) -> Self {
        if let Some(packed) = request.packed {
            let command = Self::PublishSnapshotPacked {
                stream_id: request.stream_id,
                snapshot_offset: request.snapshot_offset,
                content_type: request.content_type,
                index: request.payload,
                index_object: request.cold_body.map(|body| body.object),
                digest: packed.digest,
                base: packed.base,
                pack_ids: packed.pack_ids,
                now_ms: request.now_ms,
                expected_incarnation: request.expected_incarnation,
            };
            return if_incarnation(command, request.if_incarnation);
        }
        let command = match request.cold_body {
            Some(body) => Self::PublishSnapshotExternal {
                stream_id: request.stream_id,
                snapshot_offset: request.snapshot_offset,
                content_type: request.content_type,
                object: body.object,
                digest: body.digest,
                now_ms: request.now_ms,
                expected_incarnation: request.expected_incarnation,
            },
            None => Self::PublishSnapshot {
                stream_id: request.stream_id,
                snapshot_offset: request.snapshot_offset,
                content_type: request.content_type,
                payload: request.payload,
                now_ms: request.now_ms,
                expected_incarnation: request.expected_incarnation,
            },
        };
        if_incarnation(command, request.if_incarnation)
    }
}

impl From<crate::request::StageInlineSnapshotPartRequest> for StreamCommand {
    fn from(request: crate::request::StageInlineSnapshotPartRequest) -> Self {
        let command = Self::StageInlineSnapshotPart {
            stream_id: request.stream_id,
            part_id: request.part_id,
            payload: request.payload,
            staged_at_ms: request.staged_at_ms,
            now_ms: request.now_ms,
        };
        if_incarnation(command, Some(request.incarnation))
    }
}

impl From<crate::request::RemoveInlineSnapshotPartsRequest> for StreamCommand {
    fn from(request: crate::request::RemoveInlineSnapshotPartsRequest) -> Self {
        let command = Self::RemoveInlineSnapshotParts {
            stream_id: request.stream_id,
            part_ids: request.part_ids,
            now_ms: request.now_ms,
        };
        if_incarnation(command, Some(request.incarnation))
    }
}

impl From<crate::request::ReleasePendingPacksRequest> for StreamCommand {
    fn from(request: crate::request::ReleasePendingPacksRequest) -> Self {
        let command = Self::ReleasePendingPacks {
            stream_id: request.stream_id,
            pack_ids: request.pack_ids,
            now_ms: request.now_ms,
        };
        if_incarnation(command, Some(request.incarnation))
    }
}

impl From<StagePacksRequest> for StreamCommand {
    fn from(request: StagePacksRequest) -> Self {
        let command = Self::StagePacks {
            stream_id: request.stream_id,
            batch: request.batch,
            packs: request.packs,
            oldest_part_ms: request.oldest_part_ms,
            now_ms: request.now_ms,
        };
        if_incarnation(command, request.if_incarnation)
    }
}

impl From<AdvanceRetentionRequest> for StreamCommand {
    fn from(request: AdvanceRetentionRequest) -> Self {
        let command = Self::AdvanceRetention {
            stream_id: request.stream_id,
            retained_offset: request.retained_offset,
            now_ms: request.now_ms,
            expected_incarnation: request.expected_incarnation,
        };
        if_incarnation(command, request.if_incarnation)
    }
}

impl From<CloseStreamRequest> for StreamCommand {
    fn from(request: CloseStreamRequest) -> Self {
        let command = Self::Close {
            stream_id: request.stream_id,
            stream_seq: request.stream_seq,
            producer: request.producer,
            now_ms: request.now_ms,
        };
        if_incarnation(command, request.if_incarnation)
    }
}

impl From<DeleteStreamRequest> for StreamCommand {
    fn from(request: DeleteStreamRequest) -> Self {
        let command = Self::DeleteStream {
            stream_id: request.stream_id,
            now_ms: request.now_ms,
        };
        if_incarnation(command, request.if_incarnation)
    }
}

impl From<PurgeBucketRequest> for StreamCommand {
    fn from(request: PurgeBucketRequest) -> Self {
        Self::PurgeBucket {
            bucket_id: request.bucket_id,
            now_ms: request.now_ms,
        }
    }
}

impl From<FlushColdRequest> for StreamCommand {
    fn from(request: FlushColdRequest) -> Self {
        Self::FlushCold {
            stream_id: request.stream_id,
            chunk: request.chunk,
            cold_generation: request.cold_generation,
        }
    }
}

impl From<CompactColdRequest> for StreamCommand {
    fn from(request: CompactColdRequest) -> Self {
        Self::CompactCold {
            stream_id: request.stream_id,
            old_chunks: request.old_chunks,
            replacement: request.replacement,
            gc_not_before_ms: request.gc_not_before_ms,
        }
    }
}
