use serde::Deserialize;
use serde::Serialize;
use ursula_proto::ColdChunkRefV1;
use ursula_proto::ExternalPayloadRefV1;
use ursula_proto::ProducerRequestV1;
use ursula_shard::BucketStreamId;

pub const COLD_INDEX_PAGE_SPAN_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum StreamStatus {
    Open,
    Closed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamMetadata {
    pub stream_id: BucketStreamId,
    pub content_type: String,
    pub status: StreamStatus,
    pub tail_offset: u64,
    pub last_stream_seq: Option<String>,
    pub stream_ttl_seconds: Option<u64>,
    pub stream_expires_at_ms: Option<u64>,
    pub created_at_ms: u64,
    pub last_ttl_touch_at_ms: u64,
}

pub type ProducerRequest = ProducerRequestV1;

/// What the proposer found wrong with a keyed write's body. Apply answers
/// it only for a write that would apply, after the producer rows and the
/// closed check (#581 section 5.3, step 5), so a repeat of an applied key
/// gets its receipt on every transport.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContentFault {
    /// A body without a `Content-Type`.
    MissingContentType,
    /// The body's BLAKE3-256 differs from the `Producer-Digest` header.
    DigestMismatch,
    /// A JSON body that is not valid JSON message text.
    MalformedJson,
}

/// Whether a write's `Stream-Incarnation` precondition matched. A write that
/// carries it is "tokened"; the epoch floor binds tokened writes (#581
/// section 2.3.1, row 1, and the decision on PR #592). A mismatch is refused
/// before evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IncarnationCheck {
    /// The request carried no `Stream-Incarnation`.
    Absent,
    /// The request carried `Stream-Incarnation`, and it matched.
    Matched,
}

/// Whether a producer record holds a lineage of epochs that opened above the
/// stream's epoch floor of its time. A record opened above the floor holds
/// epochs above every epoch its producer ever had retired, so no claim on it
/// reopens a forgotten epoch. A record opened at or below the floor, by a
/// claim without `Stream-Incarnation` (the base protocol treats a forgotten
/// producer as new), may hold a forgotten epoch: a tokened write on it is
/// `producer-expired` until it claims above the floor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Opened {
    AboveFloor,
    BelowFloor,
}

/// What a write asks for, which fixes its answer's shape: an append (a
/// body, perhaps closing the stream) or a close-only request. A keyed append
/// whose body the proposer found faulty is proposed without its bytes, so
/// the payload's emptiness does not tell the two apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WriteKind {
    Append,
    CloseOnly,
}

#[derive(Debug)]
pub(crate) struct AppendStreamInput<'a> {
    pub(crate) stream_id: BucketStreamId,
    pub(crate) content_type: Option<&'a str>,
    pub(crate) payload: &'a [u8],
    pub(crate) close_after: bool,
    pub(crate) stream_seq: Option<String>,
    pub(crate) producer: Option<ProducerRequest>,
    pub(crate) now_ms: u64,
    pub(crate) kind: WriteKind,
    pub(crate) check: IncarnationCheck,
}

#[derive(Debug)]
pub(crate) struct AppendExternalInput<'a> {
    pub(crate) stream_id: BucketStreamId,
    pub(crate) content_type: Option<&'a str>,
    pub(crate) payload: ExternalPayloadRef,
    pub(crate) message_count: u64,
    pub(crate) close_after: bool,
    pub(crate) stream_seq: Option<String>,
    pub(crate) producer: Option<ProducerRequest>,
    pub(crate) now_ms: u64,
    pub(crate) check: IncarnationCheck,
}

/// BLAKE3-256 of a producer write's body (`Producer-Digest`), part of the
/// write's identity when the write carries it (#581 W1).
pub type WriteDigest = [u8; 32];

/// The range and closure of one write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteReceipt {
    pub start_offset: u64,
    pub next_offset: u64,
    /// The write closed the stream.
    pub closed: bool,
}

/// An epoch a claim closed, with its last applied seq: every seq at or below
/// `seq` applied, and no seq above it ever will.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClosedEpoch {
    pub epoch: u64,
    pub seq: u64,
}

/// A producer's newest applied write: its receipt and its identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProducerReceipt {
    pub receipt: WriteReceipt,
    pub digest: Option<WriteDigest>,
}

/// The persisted producer record (#581 section 2.3). It holds one state, the
/// open epoch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProducerSnapshot {
    pub producer_id: String,
    /// The current epoch, opened by a claim.
    pub epoch: u64,
    /// The highest applied seq of `epoch`.
    pub last_seq: u64,
    /// The digest the claim of `epoch` carried; `None` when it carried none.
    pub claim_digest: Option<WriteDigest>,
    /// The write at `last_seq`.
    pub newest: ProducerReceipt,
    /// The epoch the claim of `epoch` closed, with its last seq.
    pub closed_epoch: Option<ClosedEpoch>,
    /// Whether the record's lineage opened above the epoch floor.
    pub opened: Opened,
    /// The group's history id when the claim of `epoch` applied. A record
    /// of another history than the group's is history-fenced (G2): its
    /// epoch is closed at `last_seq` (#581 section 4.6).
    pub history: u64,
    /// `now_ms` of the producer's newest accepted write (F3 idle expiry).
    pub last_seen_ms: u64,
}

/// [`ProducerSnapshot`] without the id, as the stream's producer map holds
/// it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ProducerState {
    pub(crate) epoch: u64,
    pub(crate) last_seq: u64,
    pub(crate) claim_digest: Option<WriteDigest>,
    pub(crate) newest: ProducerReceipt,
    pub(crate) closed_epoch: Option<ClosedEpoch>,
    pub(crate) opened: Opened,
    pub(crate) history: u64,
    pub(crate) last_seen_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamRead {
    pub offset: u64,
    pub next_offset: u64,
    pub content_type: String,
    pub payload: Vec<u8>,
    pub up_to_date: bool,
    pub closed: bool,
}

pub type ColdChunkRef = ColdChunkRefV1;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectPayloadRef {
    pub start_offset: u64,
    pub end_offset: u64,
    pub s3_path: String,
    pub object_size: u64,
    pub object_offset: u64,
}

impl From<&ColdChunkRef> for ObjectPayloadRef {
    fn from(chunk: &ColdChunkRef) -> Self {
        Self {
            start_offset: chunk.start_offset,
            end_offset: chunk.end_offset,
            s3_path: chunk.s3_path.clone(),
            object_size: chunk.object_size,
            object_offset: chunk.object_offset,
        }
    }
}

pub type ExternalPayloadRef = ExternalPayloadRefV1;

/// One unit of deferred cold-storage reclamation. Enqueued deterministically in
/// the state machine when a stream's cold objects become unreferenced, drained
/// asynchronously by the leader's background GC worker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColdGcEntry {
    pub seq: u64,
    /// Bucket-scoped erasure domain owning every byte referenced by `target`.
    /// Physical packs never cross this boundary.
    pub bucket_id: String,
    /// Earliest wall-clock timestamp at which the physical object may be
    /// reclaimed. Zero means immediately.
    pub not_before_ms: u64,
    pub target: ColdGcTarget,
    /// Cold generation of the removed incarnation for a
    /// [`ColdGcTarget::Stream`] entry (F14g step 2): the worker deletes only
    /// that generation's cold-index pages, the objects they reference, and
    /// chunk names scoped to it. Always set for `Stream` targets and always
    /// `None` for `Paths` targets; the worker refuses a `Stream` entry
    /// without a generation as corrupt and deletes nothing.
    pub cold_generation: Option<u64>,
    /// How many times the leader's GC worker deferred this entry after a
    /// failure (`DeferColdGc`, F14b). The worker backs off
    /// exponentially in it.
    pub defer_attempts: u32,
}

/// A pending GC entry as planned for the leader's GC worker, with the cold
/// generation of the live stream that currently holds the entry's name, if
/// any. Not replicated: the worker uses it to avoid deleting a live
/// incarnation's objects (F14g step 1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColdGcPlanEntry {
    pub entry: ColdGcEntry,
    pub live_cold_generation: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ColdGcTarget {
    /// Every cold object owned by a fully removed stream incarnation. The
    /// worker deletes only object names Ursula writes for that stream and
    /// never recurses into another stream's namespace (F14g).
    Stream(BucketStreamId),
    /// Specific cold object paths dropped while the stream lives on (snapshot
    /// retention compaction).
    Paths(Vec<String>),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HotPayloadSegment {
    pub start_offset: u64,
    pub end_offset: u64,
    pub payload_start: usize,
    pub payload_end: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColdFlushCandidate {
    pub stream_id: BucketStreamId,
    /// Cold generation of the planned incarnation (F14g); the chunk name
    /// and cold-index pages written for this candidate use it.
    pub cold_generation: u64,
    pub start_offset: u64,
    pub end_offset: u64,
    pub payload: Vec<u8>,
    pub payload_digest: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamReadColdSegment {
    pub chunk: ColdChunkRef,
    pub read_start_offset: u64,
    pub len: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamReadObjectSegment {
    pub object: ObjectPayloadRef,
    pub read_start_offset: u64,
    pub len: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamReadColdIndexSegment {
    pub generation: u64,
    pub page_id: u64,
    pub read_start_offset: u64,
    pub len: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamReadSegment {
    ColdIndex(StreamReadColdIndexSegment),
    Object(StreamReadObjectSegment),
    Hot(Vec<u8>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamReadPlan {
    /// The token of the stream that served the plan, rendered as
    /// `Stream-Incarnation` and checked against a read's precondition (D12).
    pub incarnation: u64,
    pub offset: u64,
    pub next_offset: u64,
    pub content_type: String,
    pub segments: Vec<StreamReadSegment>,
    pub up_to_date: bool,
    pub closed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamMessageRecord {
    pub start_offset: u64,
    pub end_offset: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamVisibleSnapshot {
    pub offset: u64,
    pub content_type: String,
    /// Inline body. Empty when `object` holds the body.
    pub payload: Vec<u8>,
    /// BLAKE3 digest over the content type and body.
    pub digest: String,
    /// Cold-tier object holding the whole body (bounded-state F16). `payload_len` is the body length.
    pub object: Option<ExternalPayloadRef>,
    /// The packs a packed snapshot's index names, in the order of its
    /// trailer. Empty for a snapshot that is one body.
    pub packs: Vec<PackRef>,
}

/// An acknowledged part of the current stream incarnation. Its staging time
/// comes from its immutable id and survives retries, snapshots and restores.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InlineSnapshotPart {
    pub id: String,
    pub payload: bytes::Bytes,
    pub staged_at_ms: u64,
}

/// A bounded selection of staged parts and the stream's complete staged usage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InlineSnapshotParts {
    pub parts: Vec<InlineSnapshotPart>,
    pub staged_parts: u64,
    pub staged_bytes: u64,
}

/// The most unused parts one stream holds: two manifests' worth.
pub const MAX_STAGED_SNAPSHOT_PARTS: usize = 2 * ursula_headers::MAX_SNAPSHOT_PARTS as usize;
/// The separate bound on replicated staged payload, visible payload and pending packs.
pub const MAX_INLINE_SNAPSHOT_PART_BYTES: u64 = ursula_headers::MAX_INLINE_PACKED_SNAPSHOT_BYTES;
/// Staged parts expire one day after their id was minted.
pub const SNAPSHOT_PART_TTL_MS: u64 = 86_400_000;

/// The staging time encoded by Ursula's part-id grammar. This is shared by
/// cold paths, inline apply and restore; a client cannot supply a fresh age.
pub fn snapshot_part_staged_ms(id: &str) -> Option<u64> {
    let bytes = id.as_bytes();
    if bytes.len() != 54 || bytes.get(32) != Some(&b'-') || !id.ends_with(".part") {
        return None;
    }
    for field in [bytes.get(..32)?, bytes.get(33..49)?] {
        if !field
            .iter()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(byte))
        {
            return None;
        }
    }
    let nanos = u128::from_str_radix(id.get(..32)?, 16).ok()?;
    u64::try_from(nanos.checked_div(1_000_000)?).ok()
}

/// One immutable pack of a packed snapshot: its logical id, unique within
/// the stream's incarnation and never reused in it, and where its bytes are.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackRef {
    pub id: String,
    pub body: PackBody,
}

/// Where a pack's bytes are: a cold-tier object, or inline in replicated
/// state on a node without a cold backend.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PackBody {
    Object(ExternalPayloadRef),
    Inline(Vec<u8>),
}

impl PackRef {
    /// The pack's length in bytes.
    pub fn size(&self) -> u64 {
        match &self.body {
            PackBody::Object(object) => object.payload_len,
            PackBody::Inline(bytes) => u64::try_from(bytes.len()).unwrap_or(u64::MAX),
        }
    }

    /// The bytes the pack holds inline in replicated state.
    pub fn inline_len(&self) -> u64 {
        match &self.body {
            PackBody::Object(_) => 0,
            PackBody::Inline(bytes) => u64::try_from(bytes.len()).unwrap_or(u64::MAX),
        }
    }

    /// The cold-tier path of the pack's object, if it has one.
    pub fn object_path(&self) -> Option<&str> {
        match &self.body {
            PackBody::Object(object) => Some(object.s3_path.as_str()),
            PackBody::Inline(_) => None,
        }
    }
}

/// A pack a batch created that no snapshot names yet. It carries its
/// batch's receipt: the batch key, its place in the batch and the batch's
/// pack count.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingPack {
    pub pack: PackRef,
    pub batch: String,
    pub place: u16,
    pub batch_len: u16,
    pub expires_at_ms: u64,
}

/// A batch key whose last pending pack left, with the `now_ms` of the
/// replicated command that consumed it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsumedBatch {
    pub batch: String,
    pub consumed_at_ms: u64,
}

/// A stream's pack staging state: its pending packs, the ring of the most
/// recently consumed batch keys and the floor of the keys the ring forgot.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamPackState {
    pub pending: Vec<PendingPack>,
    pub consumed: std::collections::VecDeque<ConsumedBatch>,
    /// The latest consumption time of a key the ring forgot, a running
    /// maximum. `None` while the ring forgot none.
    pub batch_floor_ms: Option<u64>,
}

impl StreamPackState {
    pub fn is_empty(&self) -> bool {
        self.pending.is_empty() && self.consumed.is_empty() && self.batch_floor_ms.is_none()
    }

    /// The bytes of the pending packs.
    pub fn pending_bytes(&self) -> u64 {
        self.pending
            .iter()
            .map(|pending| pending.pack.size())
            .fold(0, u64::saturating_add)
    }

    /// The pending bytes held inline in replicated state.
    pub fn pending_inline_bytes(&self) -> u64 {
        self.pending
            .iter()
            .map(|pending| pending.pack.inline_len())
            .fold(0, u64::saturating_add)
    }
}

/// Incremental form of the snapshot digest: BLAKE3 over the content type's
/// length, the content type and the body. The HTTP layer feeds a staged
/// body through it piece by piece; apply uses it for inline bodies.
#[derive(Debug, Clone)]
pub struct SnapshotDigest(blake3::Hasher);

impl SnapshotDigest {
    pub fn new(content_type: &str) -> Self {
        let mut hasher = blake3::Hasher::new();
        hasher.update(&(content_type.len() as u64).to_le_bytes());
        hasher.update(content_type.as_bytes());
        Self(hasher)
    }

    pub fn update(&mut self, body: &[u8]) {
        self.0.update(body);
    }

    pub fn finalize(&self) -> String {
        self.0.finalize().to_hex().to_string()
    }
}

/// Default cap on the update bytes one `/bootstrap` response carries
/// (bounded-stream-state F11, the 8 MiB server read cap).
pub const BOOTSTRAP_MAX_UPDATE_BYTES: u64 = 8 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamBootstrapPlan {
    pub snapshot: Option<StreamVisibleSnapshot>,
    pub updates: Vec<StreamMessageRecord>,
    pub next_offset: u64,
    pub content_type: String,
    pub up_to_date: bool,
    pub closed: bool,
}

/// Per-bucket committed usage inside one Raft group's replicated state.
///
/// `committed_append_bytes`, `committed_records`, and
/// `committed_write_units` are monotonic: they count
/// committed (non-deduplicated) appends and survive restarts through the
/// snapshot. `retained_bytes` and `stream_count` are gauges derived from live
/// stream state and are recomputed from the restored slots, so drift cannot
/// accumulate across snapshot cycles. Purging a bucket zeros the gauges but
/// retains the monotonic counters: otherwise committed writes can disappear
/// before an asynchronous accounting reader observes them. A bucket-wide total
/// is the sum of this value across every Raft group.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BucketUsage {
    pub committed_append_bytes: u64,
    pub committed_records: u64,
    /// Committed write operations measured in the unit declared by the usage
    /// API, rounded up per operation and never below one. The API describes
    /// the unit separately so this state is a usage fact rather than a price
    /// name. Kept in replicated state because a gateway cannot distinguish
    /// "commit succeeded, response was lost" from "the write never committed".
    pub committed_write_units: u64,
    pub retained_bytes: u64,
    pub stream_count: u64,
}

/// One bucket's usage as reported by a group or persisted in a snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BucketUsageSnapshot {
    pub bucket_id: String,
    pub usage: BucketUsage,
}
