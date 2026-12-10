use std::fmt;
use std::num::NonZeroU32;
use std::num::NonZeroU64;

use bytes::Bytes;
use serde::Deserialize;
use serde::Serialize;
use ursula_shard::BucketStreamId;

use crate::history::BackupDigest;
use crate::model::ColdChunkRef;
use crate::model::ExternalPayloadRef;
use crate::model::ObjectPayloadRef;
use crate::model::PackRef;
use crate::model::ProducerRequest;
use crate::snapshot::StreamSnapshot;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum StreamCommand {
    CreateBucket {
        bucket_id: String,
    },
    /// Creates a stream. A create carries no producer headers (#581 section
    /// 3): keyed bytes enter a stream only through claims and appends.
    CreateStream {
        stream_id: BucketStreamId,
        content_type: String,
        initial_payload: Bytes,
        close_after: bool,
        stream_seq: Option<String>,
        stream_ttl_seconds: Option<u64>,
        stream_expires_at_ms: Option<u64>,
        now_ms: u64,
    },
    CreateExternal {
        stream_id: BucketStreamId,
        content_type: String,
        initial_payload: ExternalPayloadRef,
        /// The JSON messages in the staged payload, one per LF, counted by
        /// the proposer while staging. Zero on any other stream. The
        /// payload's LF bytes are its boundaries, so the entry carries no
        /// per-message data.
        message_count: u64,
        close_after: bool,
        stream_seq: Option<String>,
        stream_ttl_seconds: Option<u64>,
        stream_expires_at_ms: Option<u64>,
        now_ms: u64,
    },
    Append {
        stream_id: BucketStreamId,
        content_type: Option<String>,
        payload: Bytes,
        close_after: bool,
        stream_seq: Option<String>,
        producer: Option<ProducerRequest>,
        now_ms: u64,
    },
    AppendExternal {
        stream_id: BucketStreamId,
        content_type: Option<String>,
        payload: ExternalPayloadRef,
        /// The JSON messages in the staged payload, one per LF, counted by
        /// the proposer while staging. Zero on any other stream. The
        /// payload's LF bytes are its boundaries, so the entry carries no
        /// per-message data.
        message_count: u64,
        close_after: bool,
        stream_seq: Option<String>,
        producer: Option<ProducerRequest>,
        now_ms: u64,
    },
    /// `expected_incarnation` (JSON streams only): the stream incarnation
    /// whose byte before `snapshot_offset` the proposer read and found LF.
    /// Apply needs it when that byte is not hot, and refuses a mismatch.
    PublishSnapshot {
        stream_id: BucketStreamId,
        snapshot_offset: u64,
        content_type: String,
        payload: Bytes,
        now_ms: u64,
        expected_incarnation: Option<u64>,
    },
    /// Publishes a snapshot whose body the proposer staged as a cold-tier
    /// object (bounded-state F16). The proposer computed
    /// `digest` with [`crate::SnapshotDigest`] while staging; replicated
    /// state keeps the reference, never the body.
    PublishSnapshotExternal {
        stream_id: BucketStreamId,
        snapshot_offset: u64,
        content_type: String,
        object: ExternalPayloadRef,
        digest: String,
        now_ms: u64,
        expected_incarnation: Option<u64>,
    },
    /// Acknowledges a part only once its bounded inline payload is replicated.
    StageInlineSnapshotPart {
        stream_id: BucketStreamId,
        part_id: String,
        payload: Bytes,
        staged_at_ms: u64,
        now_ms: u64,
    },
    /// Removes an exact bounded selection, preserving parts staged later.
    RemoveInlineSnapshotParts {
        stream_id: BucketStreamId,
        part_ids: Vec<String>,
        now_ms: u64,
    },
    /// Expires parts using their original staging times.
    ExpireInlineSnapshotParts {
        stream_id: BucketStreamId,
        now_ms: u64,
    },
    /// Turns staged parts the proposer assembled into a batch's pending
    /// packs (docs/architecture/packed-snapshots.md). `oldest_part_ms` is
    /// the earliest staging time of the parts the batch names.
    StagePacks {
        stream_id: BucketStreamId,
        batch: String,
        packs: Vec<PackRef>,
        oldest_part_ms: u64,
        now_ms: u64,
    },
    /// Releases the stream's pending packs whose time passed at `now_ms`.
    ExpirePendingPacks {
        stream_id: BucketStreamId,
        now_ms: u64,
    },
    /// Releases the named pending packs at once, as their expiry would: a
    /// publisher gives back the packs of an attempt no commit names. An id
    /// that is not pending (visible, released or never staged) is skipped.
    ReleasePendingPacks {
        stream_id: BucketStreamId,
        pack_ids: Vec<String>,
        now_ms: u64,
    },
    /// Publishes a packed snapshot: an index, inline in `index` or staged as
    /// the cold-tier `index_object` with the digest its proposer computed,
    /// and the packs its trailer lists, pending or kept from `base`.
    PublishSnapshotPacked {
        stream_id: BucketStreamId,
        snapshot_offset: u64,
        content_type: String,
        index: Bytes,
        index_object: Option<ExternalPayloadRef>,
        digest: String,
        base: Option<u64>,
        pack_ids: Vec<String>,
        now_ms: u64,
        expected_incarnation: Option<u64>,
    },
    /// `expected_incarnation` as on [`Self::PublishSnapshot`].
    AdvanceRetention {
        stream_id: BucketStreamId,
        retained_offset: u64,
        now_ms: u64,
        expected_incarnation: Option<u64>,
    },
    TouchStreamAccess {
        stream_id: BucketStreamId,
        now_ms: u64,
        renew_ttl: bool,
    },
    FlushCold {
        stream_id: BucketStreamId,
        chunk: ColdChunkRef,
        /// Cold generation of the incarnation the chunk was planned from
        /// (F14g). Apply rejects the flush as stale when it differs from the
        /// live stream's, so a flush racing a delete and recreate cannot
        /// publish one incarnation's chunk into another.
        cold_generation: u64,
    },
    /// Replaces a contiguous run of immutable cold chunks with one equivalent
    /// object. The external cold-index page update is completed before this
    /// command is replicated; applying it schedules the old paths for delayed
    /// reclamation.
    CompactCold {
        stream_id: BucketStreamId,
        old_chunks: Vec<ColdChunkRef>,
        replacement: ColdChunkRef,
        gc_not_before_ms: u64,
    },
    Close {
        stream_id: BucketStreamId,
        stream_seq: Option<String>,
        producer: Option<ProducerRequest>,
        now_ms: u64,
    },
    /// Deletes a stream. `now_ms` is the proposer's clock: a stream expired
    /// at it is already gone, so the delete removes it and answers 404, as
    /// for a missing stream.
    DeleteStream {
        stream_id: BucketStreamId,
        now_ms: u64,
    },
    /// Administrator-triggered tenant offboarding: removes every stream the
    /// bucket owns in this group, in stream-id order, each ending `Purged`
    /// at `now_ms`, then the bucket, and installs its erasure fence.
    /// Monotonic aggregate usage is retained for asynchronous accounting.
    /// Idempotent: purging an absent bucket reports zero removals.
    PurgeBucket {
        bucket_id: String,
        /// The admin request's clock, one value for every group of one
        /// purge: the purged versions' `ended_at_ms`.
        now_ms: u64,
    },
    /// Confirms the leader's background worker has physically reclaimed every
    /// queued cold-GC entry with `seq <= up_to_seq`; removes them from the
    /// replicated queue. Idempotent under replay.
    AckColdGc {
        up_to_seq: u64,
    },
    /// Bounded-state F14b: moves the pending cold-GC entry
    /// `seq`, whose reclamation failed, to the tail of the queue under a new
    /// sequence number, due no earlier than `not_before_ms`, so one failing
    /// entry no longer blocks every entry behind it. An absent `seq` is a
    /// no-op success, which keeps replays idempotent.
    DeferColdGc {
        seq: u64,
        not_before_ms: u64,
    },
    /// Replaces this group's entire state with a backup snapshot, and starts
    /// a new history in the same entry (#581 section 4.4): every restored
    /// stream gets a new token, and every restored producer record is
    /// history-fenced.
    ///
    /// Restore-only: the target group must be empty, or already hold this
    /// import (`backup_digest`), which answers `already`. Travelling as a
    /// normal replicated command keeps every replica of the restored cluster
    /// deterministic while the cluster retains its own raft identity and
    /// membership -- nothing from the backed-up cluster's raft metadata is
    /// reused.
    ImportSnapshot {
        snapshot: Box<StreamSnapshot>,
        /// The new history's id, drawn by the proposer.
        history: NonZeroU64,
        /// The BLAKE3-256 digest of the backup, the import's key.
        backup_digest: BackupDigest,
        now_ms: u64,
    },
    /// Group-scoped: a new history starts here (#581 section 4.3). Bytes
    /// served under an earlier history may differ. It starts every group
    /// (genesis) and follows an accepted loss of acknowledged writes. Apply
    /// is O(1): every token of the group changes and every producer record
    /// is history-fenced because both are derived from the history id.
    NewHistory {
        /// The new history's id, drawn by the proposer.
        history: NonZeroU64,
        now_ms: u64,
        /// The id of the history this one replaces, as the proposer applied
        /// it; 0 at the genesis, which replaces none (#613). An event whose
        /// `previous` is not the group's current history applies nothing.
        previous: u64,
        /// The last log index the new history keeps from the one it
        /// replaces: a recovery plan's point, below which every entry stays
        /// and above which the plan's leader replaced them, or at the
        /// genesis the last entry the proposer applied (#613).
        kept: u64,
        /// The proposer's term and node id: the leader id of the entry that
        /// carries the event (#613).
        leader: crate::HistoryLeader,
    },
    /// Bounded normalization of one stream's replicated state (bounded-state
    /// F0): expires idle producers and evicts producers over the cap (F3).
    /// Each command does bounded work; a leader-side driver repeats it while
    /// debt remains. Idempotent.
    TidyStream {
        stream_id: BucketStreamId,
        now_ms: u64,
    },
    /// The group's sweep (bounded-state F0, F20). Removes up to `limit`
    /// streams expired at `now_ms`, earliest expiry first, then by bucket
    /// and stream id, each ending `Expired`. Then folds into their buckets'
    /// retired usage up to `limit` end records whose seqs are at or below
    /// `retire_through`, lowest seq first. Only end records that the group
    /// held before the entry fold, so the entry never folds its own
    /// removals. A group's leader proposes it in its tidy pass: `now_ms` is
    /// its wall clock less a grace, `retire_through` the usage seq its
    /// monotonic clock saw half of its `raft.deleted_data_max_age` ago. The
    /// effect is a function of replicated state and the three fields, so
    /// every replica, replayed or restored, removes and folds the same.
    /// Group-scoped: it names no stream and refuses nothing. No other
    /// command removes a stream it does not name.
    Sweep {
        now_ms: u64,
        limit: NonZeroU32,
        retire_through: u64,
    },
    /// Bounded-state F5: removes `refs` from the stream's
    /// state-held external payload locators after the leader wrote their
    /// cold-index page entries. Apply removes exactly the listed refs that are
    /// still present and queues no GC, because the pages now reference the
    /// objects; refs already gone (replay, retention, delete) are skipped, so
    /// replays are idempotent.
    OffloadColdRefs {
        stream_id: BucketStreamId,
        refs: Vec<ObjectPayloadRef>,
    },
    /// The `Stream-Incarnation` request precondition (D12): `command` (a
    /// create, append, close, delete, snapshot publish or retention move)
    /// applies only if its stream's token in the group's current history is
    /// `incarnation` when this entry applies; otherwise apply refuses it
    /// with [`crate::StreamErrorCode::IncarnationMismatch`] and changes
    /// nothing (see [`crate::StreamStateMachine::incarnation_precondition`]).
    /// A request without the header is never wrapped, so its command and log
    /// encoding are unchanged.
    IfIncarnation {
        incarnation: u64,
        command: Box<StreamCommand>,
    },
}

/// Fixed per-command allowance of [`StreamCommand::log_bytes_estimate`]:
/// ids, offsets, headers and framing.
pub const COMMAND_LOG_OVERHEAD_BYTES: u64 = 128;
/// Allowance per object reference (cold chunk or staged payload) a command
/// carries.
const CHUNK_REF_LOG_BYTES: u64 = 160;

/// Allowance per pack id a packed publish carries: up to 64 bytes and its
/// length.
const PACK_ID_LOG_BYTES: u64 = 72;

pub(crate) fn len_u64(len: usize) -> u64 {
    u64::try_from(len).unwrap_or(u64::MAX)
}

impl StreamCommand {
    /// Approximate bytes this command occupies in the Raft log: its payload
    /// bytes plus a fixed allowance per command and per object reference.
    /// Snapshot cadence (bounded-state F12e) counts log bytes with it, so it
    /// needs to track payload volume, not exact encodings.
    /// A log read also weighs entries with it to bound each Append call to a
    /// follower (#507).
    pub fn log_bytes_estimate(&self) -> u64 {
        let variable = match self {
            Self::CreateStream {
                initial_payload, ..
            } => len_u64(initial_payload.len()),
            Self::CreateExternal { .. }
            | Self::AppendExternal { .. }
            | Self::PublishSnapshotExternal { .. }
            | Self::FlushCold { .. } => CHUNK_REF_LOG_BYTES,
            Self::Append { payload, .. } | Self::PublishSnapshot { payload, .. } => {
                len_u64(payload.len())
            }
            Self::StageInlineSnapshotPart {
                payload, part_id, ..
            } => len_u64(payload.len()).saturating_add(len_u64(part_id.len())),
            Self::RemoveInlineSnapshotParts { part_ids, .. }
            | Self::ReleasePendingPacks {
                pack_ids: part_ids, ..
            } => part_ids
                .iter()
                .map(|id| len_u64(id.len()))
                .fold(0, u64::saturating_add),
            Self::StagePacks { packs, .. } => packs
                .iter()
                .map(|pack| pack.inline_len().saturating_add(CHUNK_REF_LOG_BYTES))
                .fold(0, u64::saturating_add),
            Self::PublishSnapshotPacked {
                index, pack_ids, ..
            } => len_u64(index.len())
                .saturating_add(CHUNK_REF_LOG_BYTES)
                .saturating_add(len_u64(pack_ids.len()).saturating_mul(PACK_ID_LOG_BYTES)),
            Self::CompactCold { old_chunks, .. } => len_u64(old_chunks.len())
                .saturating_add(1)
                .saturating_mul(CHUNK_REF_LOG_BYTES),
            // Each stream's allowance, hot payload, inline snapshot body and
            // chunk references: a restored group's import is one entry. The
            // `Vec<u8>` bodies encode as arrays of integers, two bytes for
            // each byte from 0x80 up. Binary staged parts use the same
            // conservative allowance. The rest of a
            // stream, such as its names and producer receipts, has only the
            // allowance, so many streams with small bodies weigh less than
            // they encode to.
            Self::ImportSnapshot { snapshot, .. } => snapshot
                .streams
                .iter()
                .map(|stream| {
                    let visible = stream.visible_snapshot.as_ref().map_or(0, |visible| {
                        visible
                            .packs
                            .iter()
                            .map(PackRef::inline_len)
                            .fold(len_u64(visible.payload.len()), u64::saturating_add)
                    });
                    let bodies = len_u64(stream.payload.len())
                        .saturating_add(visible)
                        .saturating_add(stream.packs.pending_inline_bytes())
                        .saturating_add(
                            stream
                                .inline_parts
                                .iter()
                                .map(|part| len_u64(part.payload.len()))
                                .fold(0, u64::saturating_add),
                        );
                    COMMAND_LOG_OVERHEAD_BYTES
                        .saturating_add(bodies.saturating_mul(2))
                        .saturating_add(
                            len_u64(stream.cold_chunks.len()).saturating_mul(CHUNK_REF_LOG_BYTES),
                        )
                })
                .fold(0, u64::saturating_add),
            // The wrapped command plus the expected incarnation (a u64).
            Self::IfIncarnation { command, .. } => {
                return command.log_bytes_estimate().saturating_add(8);
            }
            _ => 0,
        };
        COMMAND_LOG_OVERHEAD_BYTES.saturating_add(variable)
    }
}

impl fmt::Display for StreamCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CreateBucket { bucket_id } => write!(f, "create_bucket:{bucket_id}"),
            Self::CreateStream { stream_id, .. } => write!(f, "create_stream:{stream_id}"),
            Self::CreateExternal {
                stream_id,
                initial_payload,
                ..
            } => write!(
                f,
                "create_external:{stream_id}:{} bytes",
                initial_payload.payload_len
            ),
            Self::Append {
                stream_id, payload, ..
            } => write!(f, "append:{stream_id}:{} bytes", payload.len()),
            Self::AppendExternal {
                stream_id, payload, ..
            } => write!(
                f,
                "append_external:{stream_id}:{} bytes",
                payload.payload_len
            ),
            Self::PublishSnapshot {
                stream_id,
                snapshot_offset,
                payload,
                ..
            } => write!(
                f,
                "publish_snapshot:{stream_id}:{snapshot_offset}:{} bytes",
                payload.len()
            ),
            Self::PublishSnapshotExternal {
                stream_id,
                snapshot_offset,
                object,
                ..
            } => write!(
                f,
                "publish_snapshot_external:{stream_id}:{snapshot_offset}:{} bytes",
                object.payload_len
            ),
            Self::StageInlineSnapshotPart {
                stream_id, part_id, ..
            } => write!(f, "stage_inline_part:{stream_id}:{part_id}"),
            Self::RemoveInlineSnapshotParts {
                stream_id,
                part_ids,
                ..
            } => write!(f, "remove_inline_parts:{stream_id}:{}", part_ids.len()),
            Self::ExpireInlineSnapshotParts { stream_id, now_ms } => {
                write!(f, "expire_inline_parts:{stream_id}:{now_ms}")
            }
            Self::StagePacks {
                stream_id,
                batch,
                packs,
                ..
            } => write!(f, "stage_packs:{stream_id}:{batch}:{} packs", packs.len()),
            Self::ExpirePendingPacks { stream_id, now_ms } => {
                write!(f, "expire_pending_packs:{stream_id}:now_ms={now_ms}")
            }
            Self::ReleasePendingPacks {
                stream_id,
                pack_ids,
                ..
            } => write!(f, "release_pending_packs:{stream_id}:{}", pack_ids.len()),
            Self::PublishSnapshotPacked {
                stream_id,
                snapshot_offset,
                pack_ids,
                ..
            } => write!(
                f,
                "publish_snapshot_packed:{stream_id}:{snapshot_offset}:{} packs",
                pack_ids.len()
            ),
            Self::AdvanceRetention {
                stream_id,
                retained_offset,
                ..
            } => write!(f, "advance_retention:{stream_id}:{retained_offset}"),
            Self::TouchStreamAccess {
                stream_id,
                renew_ttl,
                ..
            } => write!(f, "touch_stream_access:{stream_id}:renew_ttl={renew_ttl}"),
            Self::FlushCold {
                stream_id, chunk, ..
            } => write!(
                f,
                "flush_cold:{stream_id}:{}..{}",
                chunk.start_offset, chunk.end_offset
            ),
            Self::CompactCold {
                stream_id,
                old_chunks,
                replacement,
                ..
            } => write!(
                f,
                "compact_cold:{stream_id}:{} chunks:{}..{}",
                old_chunks.len(),
                replacement.start_offset,
                replacement.end_offset
            ),
            Self::Close { stream_id, .. } => write!(f, "close_stream:{stream_id}"),
            Self::DeleteStream { stream_id, .. } => write!(f, "delete_stream:{stream_id}"),
            Self::PurgeBucket { bucket_id, .. } => write!(f, "purge_bucket:{bucket_id}"),
            Self::AckColdGc { up_to_seq } => write!(f, "ack_cold_gc:up_to_seq={up_to_seq}"),
            Self::DeferColdGc { seq, .. } => write!(f, "defer_cold_gc:seq={seq}"),
            Self::ImportSnapshot {
                snapshot, history, ..
            } => write!(
                f,
                "import_snapshot:buckets={}:streams={}:history={history:#x}",
                snapshot.buckets.len(),
                snapshot.streams.len()
            ),
            Self::NewHistory { history, .. } => write!(f, "new_history:{history:#x}"),
            Self::TidyStream { stream_id, .. } => write!(f, "tidy_stream:{stream_id}"),
            Self::Sweep {
                now_ms,
                limit,
                retire_through,
            } => write!(
                f,
                "sweep:now_ms={now_ms}:limit={limit}:retire_through={retire_through}"
            ),
            Self::OffloadColdRefs { stream_id, refs } => {
                write!(f, "offload_cold_refs:{stream_id}:{} refs", refs.len())
            }
            Self::IfIncarnation {
                incarnation,
                command,
            } => write!(f, "{command}:if_incarnation={incarnation}"),
        }
    }
}
