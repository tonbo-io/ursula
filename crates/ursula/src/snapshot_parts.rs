//! Snapshots uploaded in parts (#581 section 3.1, W4; extensions Section
//! 2.2).
//!
//! Every request is bounded by the request limit. A part belongs to one stream
//! incarnation: a cold `.part` object when a cold store is configured, or
//! acknowledged bytes replicated with their original staging age otherwise.
//! Both modes share routing, incarnation and key checks, manifests, digest and
//! trailer validation, node-owned assembly tasks and final-answer cleanup.
//! Inline staging, pending packs and visible indexes plus packs each have a
//! separate 32 MiB bound. The leader's tidy pass expires replicated staging;
//! cold orphan sweeping reclaims unreferenced objects.
//!
//! A node runs at most [`SNAPSHOT_ASSEMBLIES`] assemblies and one commit or
//! discard per stream incarnation at a time. Assembly buffers stay charged
//! through proposal. Cleanup removes exactly the selected ids after a final
//! answer; retryable or unknown outcomes keep their parts.

use std::collections::HashSet;
use std::io;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::sync::atomic::Ordering;

use axum::body::Body;
use axum::body::Bytes;
use axum::extract::OriginalUri;
use axum::extract::Path;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::http::StatusCode;
use axum::http::Version;
use axum::response::IntoResponse;
use axum::response::Response;
use futures_util::StreamExt;
use futures_util::stream;
use ursula_headers::ErrorCode;
use ursula_headers::HeaderError;
use ursula_headers::IndexManifest;
use ursula_headers::MAX_MANIFEST_BYTES;
use ursula_headers::MAX_SNAPSHOT_BYTES;
use ursula_headers::PACK_TRAILER_FIXED_BYTES;
use ursula_headers::PackTrailer;
use ursula_headers::PackedCommit;
use ursula_headers::PartId;
use ursula_headers::PartStaged;
use ursula_headers::PartsCommit;
use ursula_headers::PartsManifest;
use ursula_headers::SnapshotPublishAnswer;
use ursula_headers::StagedPartsLimit;
use ursula_headers::names;
use ursula_headers::value::SnapshotDigest as DigestValue;
use ursula_runtime::COLD_OBJECT_WRITE_CONCURRENCY;
use ursula_runtime::ColdSnapshotBody;
use ursula_runtime::ColdStoreHandle;
use ursula_runtime::ExternalPayloadRef;
use ursula_runtime::HeadStreamRequest;
use ursula_runtime::HeadStreamResponse;
use ursula_runtime::PackedPublishRequest;
use ursula_runtime::ProposedUpload;
use ursula_runtime::SnapshotDigest;
use ursula_runtime::UploadFence;
use ursula_runtime::is_snapshot_part_id;
use ursula_runtime::new_external_payload_path;
use ursula_runtime::new_snapshot_part_id;
use ursula_runtime::snapshot_part_path;
use ursula_shard::BucketStreamId;

use crate::HttpState;
use crate::PublishTarget;
use crate::SnapshotPath;
use crate::admission::AdmissionPermit;
use crate::admission::BodyBudget;
use crate::admission::PendingAdmission;
use crate::admission::retry_after_json;
use crate::cold_snapshot::COLD_SNAPSHOT_READ_PIECE_BYTES;
use crate::cold_snapshot::SnapshotUpload;
use crate::cold_snapshot::StreamIntoObjectError;
use crate::cold_snapshot::piece_len;
use crate::cold_snapshot::read_piece;
use crate::cold_snapshot::stream_into_object;
use crate::front_door;
use crate::front_door::BodyState;
use crate::front_door::HeadDecision;
use crate::limits;
use crate::render::error_answer;
use crate::render::error_response;
use crate::render::fixed_error_response;
use crate::render::insert_default_response_headers;
use crate::render::insert_header_str;
use crate::render::insert_offset;
use crate::render::snapshot_published_response;
use crate::render::snapshot_ref;
use crate::staged_parts::StagedOwner;

/// Parts commits a node copies at once. A commit past them answers `503`
/// with `Retry-After` and the code `SnapshotCommitsBusy`.
pub(crate) const SNAPSHOT_ASSEMBLIES: usize = 2;

/// The most pieces a commit reads ahead of the one it hashes and writes.
const MAX_PIECES_IN_FLIGHT: u64 = 4;

/// The fewest: a small node still overlaps one read with the write.
const MIN_PIECES_IN_FLIGHT: u64 = 1;

/// Part sizes a commit checks at once.
const STATS_IN_FLIGHT: usize = 16;

/// What a copy holds besides the pieces it reads ahead: the piece it
/// writes and the writer's upload parts in flight.
const COPY_FIXED_PIECES: u64 = 1 + COLD_OBJECT_WRITE_CONCURRENCY as u64;

/// The charge of a copy at the fewest pieces in flight: what the in-flight
/// body budget must hold besides one request, which configuration checks
/// (`ursula_config::ServerConfig::MIN_INFLIGHT_BODY_SIZE`).
pub(crate) const MIN_COPY_BYTES: u64 =
    COLD_SNAPSHOT_READ_PIECE_BYTES * (MIN_PIECES_IN_FLIGHT + COPY_FIXED_PIECES);

const _: () = assert!(
    limits::MAX_REQUEST_BYTES + ursula_headers::MAX_INLINE_PACKED_SNAPSHOT_BYTES
        <= ursula_config::ServerConfig::MIN_INFLIGHT_BODY_SIZE,
    "without a cold store, the smallest budget configuration admits must hold a request and a whole inline assembly"
);

const _: () = assert!(
    limits::MAX_REQUEST_BYTES + MIN_COPY_BYTES
        <= ursula_config::ServerConfig::MIN_INFLIGHT_BODY_SIZE,
    "the smallest budget configuration admits must hold a request and a copy"
);

/// A copy reads ahead from a share of `budget / (2 * SNAPSHOT_ASSEMBLIES)`.
const COPIES_SHARE_DIVISOR: u64 = 2 * SNAPSHOT_ASSEMBLIES as u64;

/// How a copy runs on a node whose in-flight body budget is `capacity`:
/// the pieces it reads ahead and what it charges the budget. Its read-ahead
/// comes from a share of `capacity / (2 * SNAPSHOT_ASSEMBLIES)`, and its
/// charge is never less than [`MIN_COPY_BYTES`], so on a small budget the
/// share does not bound it. What bounds the copies is their reservation: a
/// copy starts only while one request's worth of the budget stays free
/// beside it ([`BodyBudget::reserve_leaving`]).
pub(crate) fn copy_plan(capacity: u64) -> (usize, u64) {
    let share = capacity.checked_div(COPIES_SHARE_DIVISOR).unwrap_or(0);
    let pieces = share
        .checked_div(COLD_SNAPSHOT_READ_PIECE_BYTES)
        .unwrap_or(0)
        .saturating_sub(COPY_FIXED_PIECES)
        .clamp(MIN_PIECES_IN_FLIGHT, MAX_PIECES_IN_FLIGHT);
    // At most 7 pieces of 8 MiB.
    let charge =
        COLD_SNAPSHOT_READ_PIECE_BYTES.saturating_mul(pieces.saturating_add(COPY_FIXED_PIECES));
    (usize::try_from(pieces).unwrap_or(1), charge)
}

/// The commits a node runs: its copy slots, and the stream incarnations it
/// runs a commit or a discard of now. One runs per stream incarnation at a
/// time, so a repeat of a running commit is answered instead of copied
/// again, and two commits never spend the same parts.
#[derive(Clone)]
pub(crate) struct SnapshotCommits {
    slots: Arc<tokio::sync::Semaphore>,
    running: Arc<Mutex<HashSet<CommitKey>>>,
    /// Test pause point: how many commits have ended.
    #[cfg(test)]
    ended: Arc<tokio::sync::watch::Sender<u64>>,
}

impl Default for SnapshotCommits {
    fn default() -> Self {
        Self {
            slots: Arc::new(tokio::sync::Semaphore::new(SNAPSHOT_ASSEMBLIES)),
            running: Arc::default(),
            #[cfg(test)]
            ended: Arc::new(tokio::sync::watch::Sender::new(0)),
        }
    }
}

/// What a commit or a discard claims: the stream incarnation whose parts
/// it uses.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct CommitKey {
    pub(crate) stream_id: BucketStreamId,
    pub(crate) incarnation: u64,
}

impl SnapshotCommits {
    /// Marks a commit or a discard of `key` as running, or `None` when one
    /// runs already.
    pub(crate) fn claim(&self, key: CommitKey) -> Option<RunningCommit> {
        let mut running = self.running.lock().unwrap_or_else(PoisonError::into_inner);
        running.insert(key.clone()).then(|| RunningCommit {
            running: Arc::clone(&self.running),
            key,
            #[cfg(test)]
            ended: Arc::clone(&self.ended),
        })
    }

    /// A copy slot, or `None` when the node copies as many commits as it
    /// may.
    pub(crate) fn try_slot(&self) -> Option<tokio::sync::OwnedSemaphorePermit> {
        self.slots.clone().try_acquire_owned().ok()
    }

    /// How many commits have ended, for a test to wait on.
    #[cfg(test)]
    pub(crate) fn ended(&self) -> tokio::sync::watch::Receiver<u64> {
        self.ended.subscribe()
    }
}

/// A running commit or discard, until it ends.
pub(crate) struct RunningCommit {
    running: Arc<Mutex<HashSet<CommitKey>>>,
    key: CommitKey,
    #[cfg(test)]
    ended: Arc<tokio::sync::watch::Sender<u64>>,
}

impl Drop for RunningCommit {
    fn drop(&mut self) {
        self.running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.key);
        #[cfg(test)]
        self.ended
            .send_modify(|ended| *ended = ended.saturating_add(1));
    }
}

/// Why a part upload or a parts commit was refused before it proposed
/// anything.
#[derive(Debug, thiserror::Error)]
pub(crate) enum PartsRefusal {
    #[error("replicated snapshot parts: {0}")]
    Runtime(#[source] ursula_runtime::RuntimeError),
    #[error("the inline snapshot is above its bound")]
    InlineTooLarge,
    /// A commit's headers or manifest are malformed, or the manifest repeats
    /// a part (`400`).
    #[error("malformed parts commit: {0}")]
    Malformed(#[from] HeaderError),
    /// A manifest is longer than any valid one (`400`).
    #[error("a parts manifest is at most {MAX_MANIFEST_BYTES} bytes")]
    ManifestTooLarge,
    /// A manifest names a part that is not staged for this incarnation of
    /// this stream, or that is gone (`400`).
    #[error("part {part} is not a staged part of this stream")]
    UnknownPart { part: PartId },
    /// The assembled snapshot's digest is not `Stream-Snapshot-Digest`
    /// (`400`).
    #[error("the assembled snapshot's digest {assembled} differs from Stream-Snapshot-Digest")]
    DigestMismatch { assembled: DigestValue },
    /// The assembled snapshot is above the snapshot limit (`413` naming it).
    #[error("the assembled snapshot is above the snapshot limit")]
    SnapshotTooLarge,
    /// A packed commit's index ends in no trailer that parses, or its
    /// trailer lists another number of packs than `Stream-Snapshot-Packs`
    /// (`400`).
    #[error("the index's pack trailer: {0}")]
    InvalidTrailer(String),
    /// A part's body is above the request limit (`413` naming it).
    #[error("a part's body is above the request limit")]
    PartTooLarge,
    /// A part's body could not be read (`400`).
    #[error("read part body: {0}")]
    Body(#[source] axum::Error),
    /// The node copies as many commits as it may (`503`,
    /// `SnapshotCommitsBusy`).
    #[error("this node copies as many snapshot commits as it may; retry")]
    Busy,
    /// The node runs a commit or a discard of this stream incarnation
    /// already (`503`, `SnapshotCommitInProgress`): a repeat answers once it
    /// ends.
    #[error("a commit or discard of this stream runs; repeat it")]
    InProgress,
    /// The stream holds as many staged, unused parts, or bytes of them, as
    /// it may (`429` naming the limit and the stream's `incarnation`,
    /// `STAGED_PARTS_LIMIT`).
    #[error("this stream holds as many staged snapshot parts as it may; commit or discard them")]
    StagedLimit {
        limit: StagedPartsLimit,
        incarnation: u64,
    },
    /// The cold store failed (`502`).
    #[error("snapshot parts in the cold store: {0}")]
    ColdStore(#[source] io::Error),
    /// A value the server produced is outside the protocol: a part id it
    /// named or a digest it computed (`500`).
    #[error("a value the server produced is outside the protocol: {0}")]
    Invariant(#[source] HeaderError),
}

impl IntoResponse for PartsRefusal {
    fn into_response(self) -> Response {
        let (status, code) = match &self {
            Self::Runtime(_) => {
                if let Self::Runtime(err) = self {
                    return crate::runtime_error_response(err);
                }
                unreachable!("matched runtime refusal");
            }
            Self::InlineTooLarge => {
                return limits::size_refusal(ursula_headers::SizeLimit::Snapshot(
                    ursula_stream::MAX_INLINE_SNAPSHOT_PART_BYTES,
                ));
            }
            Self::SnapshotTooLarge => return limits::size_refusal(limits::SNAPSHOT_LIMIT),
            Self::PartTooLarge => return limits::size_refusal(limits::REQUEST_LIMIT),
            Self::Malformed(_) | Self::ManifestTooLarge => {
                (StatusCode::BAD_REQUEST, ErrorCode::InvalidPartsCommit)
            }
            Self::UnknownPart { .. } => (StatusCode::BAD_REQUEST, ErrorCode::UnknownPart),
            Self::DigestMismatch { .. } => {
                (StatusCode::BAD_REQUEST, ErrorCode::SnapshotDigestMismatch)
            }
            Self::InvalidTrailer(_) => (StatusCode::BAD_REQUEST, ErrorCode::InvalidSnapshot),
            Self::Body(_) => (StatusCode::BAD_REQUEST, ErrorCode::BodyUnreadable),
            Self::Busy => return retry_after_json(ErrorCode::SnapshotCommitsBusy),
            Self::InProgress => return retry_after_json(ErrorCode::SnapshotCommitInProgress),
            Self::StagedLimit { limit, incarnation } => {
                return staged_limit_response(*limit, *incarnation);
            }
            Self::ColdStore(err) => {
                tracing::warn!(error = %err, "snapshot parts in the cold store failed");
                return fixed_error_response(StatusCode::BAD_GATEWAY, ErrorCode::ColdStoreFailed);
            }
            Self::Invariant(err) => {
                tracing::error!(error = %err, "a snapshot part value is outside the protocol");
                return fixed_error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    ErrorCode::Internal,
                );
            }
        };
        error_response(status, code, self.to_string())
    }
}

/// `429` naming the staged-parts limit a part passed and the stream's
/// incarnation, with no `Retry-After`: a short wait does not release it, a
/// commit, a discard or the sweep does.
fn staged_limit_response(limit: StagedPartsLimit, incarnation: u64) -> Response {
    let mut headers = HeaderMap::new();
    crate::render::insert_incarnation(&mut headers, incarnation);
    limit.render(|name, value| insert_header_str(&mut headers, name, value));
    error_answer(
        StatusCode::TOO_MANY_REQUESTS,
        limit.error_code(),
        format!(
            "the stream holds as many staged snapshot parts as it may: {} {}",
            limit.header_name(),
            limit.value()
        ),
        headers,
    )
}

impl From<StreamIntoObjectError> for PartsRefusal {
    fn from(err: StreamIntoObjectError) -> Self {
        match err {
            StreamIntoObjectError::TooLarge => Self::PartTooLarge,
            StreamIntoObjectError::Body(err) => Self::Body(err),
            StreamIntoObjectError::ColdStore(err) => Self::ColdStore(err),
        }
    }
}

/// Whether a commit's answer is final for its key, so that no repeat needs
/// its parts again: the publish (`204`), or a refusal that a repeat gets
/// again (`400`, `404`, `409`, `410`, `412`). After any other answer, a
/// `503` above all, the client repeats the commit and its parts stay.
pub(crate) fn final_for_key(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::NO_CONTENT
            | StatusCode::BAD_REQUEST
            | StatusCode::NOT_FOUND
            | StatusCode::CONFLICT
            | StatusCode::GONE
            | StatusCode::PRECONDITION_FAILED
    )
}

/// A publish whose body lists staged parts: a parts commit, whose parts
/// are the snapshot, or a packed commit (extensions Section 2.6), whose
/// parts are the index of a packed snapshot.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Commit {
    Parts(PartsCommit),
    Packed(PackedCommit),
}

/// The `index <k>` line of the longest packed commit body.
const INDEX_LINE_MAX_BYTES: usize = "index 4096\n".len();

impl Commit {
    pub(crate) fn digest(&self) -> DigestValue {
        match self {
            Self::Parts(commit) => commit.digest,
            Self::Packed(commit) => commit.digest,
        }
    }

    /// The longest body a valid commit of this kind has.
    pub(crate) fn max_body_bytes(&self) -> usize {
        match self {
            Self::Parts(_) => MAX_MANIFEST_BYTES,
            Self::Packed(_) => MAX_MANIFEST_BYTES.saturating_add(INDEX_LINE_MAX_BYTES),
        }
    }

    fn manifest(&self, body: &[u8]) -> Result<PartsManifest, HeaderError> {
        match self {
            Self::Parts(commit) => PartsManifest::parse(commit.parts, body),
            Self::Packed(_) => IndexManifest::parse(body).map(|index| index.parts().clone()),
        }
    }
}

/// The commit a publish carries: `None` for a publish whose body is the
/// snapshot itself. Both storage modes share the same HTTP contract.
pub(crate) fn parts_commit(
    _state: &HttpState,
    headers: &HeaderMap,
) -> Result<Option<Commit>, PartsRefusal> {
    let fields = || {
        headers
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_bytes()))
    };
    // A packed commit refuses `Stream-Snapshot-Parts` beside it.
    let commit = match PackedCommit::parse(fields())? {
        Some(packed) => Some(Commit::Packed(packed)),
        None => PartsCommit::parse(fields())?.map(Commit::Parts),
    };
    Ok(commit)
}

/// What a commit's key decides before its body is read.
pub(crate) enum KeyCheck {
    /// The answer: `204` for the stream's latest snapshot, `409` naming the
    /// latest when another snapshot is at the offset or a later one
    /// supersedes it, or the stream's own refusal (`404`, `412`).
    Answered(Response),
    /// The key is open: the commit assembles its parts for the stream's
    /// incarnation `incarnation`.
    Open { incarnation: u64 },
}

/// Checks a commit's key against the stream's latest snapshot, on the
/// leader's linearizable `HEAD`, so a deposed leader never answers from a
/// stale state (A2 of the #581 addendum on the VFS client asks). A
/// superseded or conflicting commit copies nothing. `body` says whether
/// the commit's body was read: after it, a leadership refusal answers `503`,
/// never a redirect (extensions Section 5.7).
pub(crate) async fn key_check(
    target: &PublishTarget,
    commit: &Commit,
    body: BodyState,
) -> KeyCheck {
    let state = &target.state;
    let head = match state
        .runtime
        .head_stream(HeadStreamRequest {
            stream_id: target.stream_id.clone(),
            now_ms: state.unix_time_ms(),
            linearizable: true,
            read_index: None,
        })
        .await
    {
        Ok(head) => head,
        Err(err) => {
            return KeyCheck::Answered(
                front_door::write_error_response(state, err, &target.request_target, body).await,
            );
        }
    };
    if let Some(refused) = crate::read_precondition_failed(target.if_incarnation, head.incarnation)
    {
        return KeyCheck::Answered(refused);
    }
    let digest = commit.digest().to_string();
    let Some((latest_offset, latest_digest)) =
        head.snapshot_offset.zip(head.snapshot_digest.clone())
    else {
        return open_unless_out_of_range(target, &head);
    };
    if latest_offset == target.snapshot_offset && latest_digest == digest {
        return KeyCheck::Answered(snapshot_published_response(
            target.snapshot_offset,
            &digest,
            head.incarnation,
        ));
    }
    if latest_offset < target.snapshot_offset {
        return open_unless_out_of_range(target, &head);
    }
    KeyCheck::Answered(match snapshot_ref(latest_offset, &latest_digest) {
        Ok(latest) => {
            let mut headers = HeaderMap::new();
            SnapshotPublishAnswer::Conflict { latest }
                .render(|name, value| insert_header_str(&mut headers, name, value));
            error_answer(
                StatusCode::CONFLICT,
                ErrorCode::SnapshotConflict,
                "another snapshot is the latest at or after this offset",
                headers,
            )
        }
        Err(err) => PartsRefusal::Invariant(err).into_response(),
    })
}

/// The publish's own range refusals, from the same `HEAD`, so that a repeat
/// of one of these final answers gets it again with no part left: `410`
/// below the earliest retained offset, `409` beyond the tail. Each carries
/// `Stream-Next-Offset` as the publish's refusal does. Otherwise the key is
/// open.
fn open_unless_out_of_range(target: &PublishTarget, head: &HeadStreamResponse) -> KeyCheck {
    // The codes of the publish's own refusals (`StreamGone` and
    // `SnapshotConflict`).
    let (status, next_offset, code, message) = if target.snapshot_offset < head.retained_offset {
        (
            StatusCode::GONE,
            head.retained_offset,
            ErrorCode::StreamGone,
            "snapshot offset is older than the stream's retained offset",
        )
    } else if target.snapshot_offset > head.tail_offset {
        (
            StatusCode::CONFLICT,
            head.tail_offset,
            ErrorCode::SnapshotConflict,
            "snapshot offset is beyond the stream's tail",
        )
    } else {
        return KeyCheck::Open {
            incarnation: head.incarnation,
        };
    };
    let mut headers = HeaderMap::new();
    insert_offset(&mut headers, next_offset);
    KeyCheck::Answered(error_answer(status, code, message, headers))
}

/// Commits a snapshot uploaded in parts, staged for the stream's
/// incarnation `incarnation`: reads the manifest, then hands the commit to a
/// task the node owns, which holds a copy slot and runs the copy, the
/// publish and the deletion of the parts. The answer goes out as soon as
/// the publish answers, before the parts are deleted. A client that goes
/// away, or a gateway that times out, cancels none of it: the repeat finds
/// the snapshot published and answers `204` from its key, and a repeat, or
/// any other commit or discard of the stream incarnation, while the commit
/// runs answers `503` with `SnapshotCommitInProgress`.
///
/// The leader routed the commit and found its key open. `budget` is the
/// node's in-flight body budget, which the copy is charged against once it
/// holds its slot, until the copy ends. The publish carries the incarnation
/// the parts were found for as its precondition, so a stream recreated
/// meanwhile is not published to. The copy is fenced to `fence`, the
/// leadership this node led in after the key check (F14j).
pub(crate) async fn commit(
    mut target: PublishTarget,
    commit: Commit,
    incarnation: u64,
    budget: Option<BodyBudget>,
    manifest_permit: Option<AdmissionPermit>,
    body: Body,
    fence: UploadFence,
) -> Response {
    let sent_token = target.if_incarnation.is_some();
    target.if_incarnation = Some(incarnation);
    let manifest = match axum::body::to_bytes(body, commit.max_body_bytes()).await {
        Ok(manifest) => manifest,
        Err(err) => {
            let over_limit = std::error::Error::source(&err)
                .is_some_and(|source| source.is::<http_body_util::LengthLimitError>());
            return if over_limit {
                PartsRefusal::ManifestTooLarge
            } else {
                PartsRefusal::Body(err)
            }
            .into_response();
        }
    };
    // The manifest is read: its share of the budget goes back.
    drop(manifest_permit);
    let manifest = match commit.manifest(&manifest) {
        Ok(manifest) => manifest,
        Err(err) => return PartsRefusal::from(err).into_response(),
    };
    let cold_store = target.state.runtime.cold_store();
    let commits = target.state.snapshot_commits.clone();
    let Some(running) = commits.claim(CommitKey {
        stream_id: target.stream_id.clone(),
        incarnation,
    }) else {
        target
            .state
            .http_metrics
            .snapshot_commits_in_progress
            .fetch_add(1, Ordering::Relaxed);
        return PartsRefusal::InProgress.into_response();
    };
    let Some(slot) = commits.try_slot() else {
        target
            .state
            .http_metrics
            .snapshot_commits_busy
            .fetch_add(1, Ordering::Relaxed);
        return PartsRefusal::Busy.into_response();
    };
    let (answer, answered) = tokio::sync::oneshot::channel();
    // The node owns the commit from here, as it owns an admitted admin
    // mutation: dropping the request does not cancel it.
    let task = tokio::spawn(async move {
        let _running = running;
        let _slot = slot;
        let (response, spent) = run_commit(
            cold_store.as_ref(),
            &target,
            &commit,
            &manifest,
            budget.as_ref(),
            sent_token,
            fence,
        )
        .await;
        if answer.send(response).is_err() {
            tracing::debug!(
                stream = %target.stream_id,
                "the client of a snapshot commit went away; the commit ran to its end"
            );
        }
        if let Some(parts) = spent {
            cleanup_parts(
                &target.state,
                PartOwner {
                    stream_id: &target.stream_id,
                    raft_group_id: target
                        .state
                        .runtime
                        .locate(&target.stream_id)
                        .raft_group_id
                        .0,
                    incarnation,
                },
                parts,
            )
            .await;
        }
    });
    match answered.await {
        Ok(response) => response,
        Err(_closed) => {
            if let Err(err) = task.await {
                tracing::error!(error = %err, "a snapshot commit task failed");
            }
            error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                ErrorCode::Internal,
                "the snapshot commit failed",
            )
        }
    }
}

/// Runs a commit: resolves its parts, copies them under its budget charge,
/// and publishes. Returns the answer and the parts to delete after it: the
/// parts of an answer final for the key, and of a digest mismatch, whose
/// copy consumed them. The parts of a refusal that copied nothing, or of a
/// retryable answer, stay for the repeat.
async fn run_commit(
    cold_store: Option<&ColdStoreHandle>,
    target: &PublishTarget,
    commit: &Commit,
    manifest: &PartsManifest,
    budget: Option<&BodyBudget>,
    sent_token: bool,
    fence: UploadFence,
) -> (Response, Option<Vec<ResolvedPart>>) {
    let owner = PartOwner {
        stream_id: &target.stream_id,
        raft_group_id: target
            .state
            .runtime
            .locate(&target.stream_id)
            .raft_group_id
            .0,
        incarnation: target.if_incarnation.unwrap_or(0),
    };
    let parts = match resolve_parts(&target.state, owner, manifest.parts()).await {
        Ok(parts) => parts,
        // A part is gone: a commit of the same key may have published the
        // snapshot and deleted its parts after this one's key check.
        Err(PartsRefusal::UnknownPart { part }) => {
            return (recheck_key(target, commit, sent_token, part).await, None);
        }
        Err(refusal) => return (refusal.into_response(), None),
    };
    let (pieces, charge) = if cold_store.is_some() {
        copy_plan(budget.map_or(u64::MAX, BodyBudget::capacity))
    } else {
        (
            1,
            parts
                .iter()
                .map(ResolvedPart::size)
                .fold(0, u64::saturating_add),
        )
    };
    // A copy never takes the room of the node's next request: on the 64 MiB
    // floor one copy runs at a time, beside a request of the full limit.
    let charged = match budget
        .map(|budget| {
            if cold_store.is_some() {
                budget.reserve_leaving(charge, limits::MAX_REQUEST_BYTES)
            } else {
                budget.reserve(charge)
            }
        })
        .transpose()
    {
        Ok(charged) => charged,
        Err(_no_room) => {
            target
                .state
                .http_metrics
                .snapshot_commits_busy
                .fetch_add(1, Ordering::Relaxed);
            return (PartsRefusal::Busy.into_response(), None);
        }
    };
    let assembled = match cold_store {
        Some(cold) => assemble(cold, target, &parts, commit.digest(), pieces, fence)
            .await
            .map(SnapshotUpload::Cold),
        None => assemble_inline(&parts).and_then(|bytes| {
            let mut digest = SnapshotDigest::new(&target.content_type);
            digest.update(&bytes);
            let assembled = DigestValue::parse(names::STREAM_SNAPSHOT_DIGEST, &digest.finalize())
                .map_err(PartsRefusal::Invariant)?;
            if assembled != commit.digest() {
                return Err(PartsRefusal::DigestMismatch { assembled });
            }
            Ok(SnapshotUpload::Inline(bytes))
        }),
    };
    let assembled = match assembled {
        Ok(assembled) => assembled,
        // A part went away during the copy: a concurrent identical commit
        // may have published the snapshot and deleted it.
        Err(PartsRefusal::UnknownPart { part }) => {
            return (recheck_key(target, commit, sent_token, part).await, None);
        }
        Err(refusal @ PartsRefusal::DigestMismatch { .. }) => {
            return (refusal.into_response(), Some(parts));
        }
        Err(refusal) => return (refusal.into_response(), None),
    };
    let packed = match commit {
        Commit::Parts(_) => None,
        Commit::Packed(packed) => {
            match read_trailer(IndexSource::of(cold_store, &assembled), packed).await {
                Ok(pack_ids) => Some(PackedPublishRequest {
                    base: packed.base.map(|base| base.get()),
                    pack_ids,
                    digest: commit.digest().to_string(),
                }),
                // The copy consumed the parts, as a digest mismatch's does.
                Err(refusal) => {
                    if let (Some(cold), SnapshotUpload::Cold(body)) = (cold_store, &assembled) {
                        delete_object(cold, &body.object.s3_path).await;
                    }
                    let spent = matches!(refusal, PartsRefusal::InvalidTrailer(_)).then_some(parts);
                    return (refusal.into_response(), spent);
                }
            }
        }
    };
    let response = target.publish(assembled, packed).await;
    drop(charged);
    let response = match parts.first() {
        Some(part) => untokened(response, sent_token, &part.id),
        None => response,
    };
    let spent = final_for_key(response.status()).then_some(parts);
    (response, spent)
}

/// The answer to a commit one of whose parts is gone, from its key again:
/// `204` when a commit of the same key published the snapshot, `409` or
/// `410` when another one decides it, `400` for the unknown `part`
/// otherwise.
async fn recheck_key(
    target: &PublishTarget,
    commit: &Commit,
    sent_token: bool,
    part: PartId,
) -> Response {
    match key_check(target, commit, BodyState::Read).await {
        KeyCheck::Answered(answer) => untokened(answer, sent_token, &part),
        KeyCheck::Open { .. } => PartsRefusal::UnknownPart { part }.into_response(),
    }
}

/// A `412` for the token a commit was forced to (the incarnation its parts
/// were staged for), when its client named no token: the stream was
/// recreated meanwhile, and the client gets what a commit arriving after
/// the recreate gets, a `400` for an unknown part. A client that named the
/// token keeps its `412`.
fn untokened(response: Response, sent_token: bool, part: &PartId) -> Response {
    if response.status() == StatusCode::PRECONDITION_FAILED && !sent_token {
        return PartsRefusal::UnknownPart { part: part.clone() }.into_response();
    }
    response
}

/// The incarnation of a stream that parts are staged for.
#[derive(Clone, Copy)]
pub(crate) struct PartOwner<'a> {
    pub(crate) stream_id: &'a BucketStreamId,
    pub(crate) raft_group_id: u32,
    pub(crate) incarnation: u64,
}

impl PartOwner<'_> {
    fn path(&self, id: &str) -> String {
        snapshot_part_path(self.stream_id, self.raft_group_id, self.incarnation, id)
    }
}

/// One part a manifest names: its id, object and size.
pub(crate) struct ResolvedPart {
    pub(crate) id: PartId,
    pub(crate) body: PartBody,
}

pub(crate) enum PartBody {
    Object { path: String, size: u64 },
    Inline(Bytes),
}

impl ResolvedPart {
    pub(crate) fn size(&self) -> u64 {
        match &self.body {
            PartBody::Object { size, .. } => *size,
            PartBody::Inline(bytes) => u64::try_from(bytes.len()).unwrap_or(u64::MAX),
        }
    }
    fn object_path(&self) -> &str {
        match &self.body {
            PartBody::Object { path, .. } => path,
            PartBody::Inline(_) => unreachable!("cold copy only reads object parts"),
        }
    }
}

/// Resolves every id of `manifest` for `owner` alone, so that a manifest
/// cannot name another stream's part, and checks their sizes, a few at a
/// time, against `limit` before anything is copied.
pub(crate) async fn resolve(
    cold_store: &ColdStoreHandle,
    owner: PartOwner<'_>,
    parts: &[PartId],
    limit: u64,
) -> Result<Vec<ResolvedPart>, PartsRefusal> {
    if let Some(part) = parts
        .iter()
        .find(|part| !is_snapshot_part_id(part.as_str()))
    {
        return Err(PartsRefusal::UnknownPart { part: part.clone() });
    }
    // Owned inputs and futures: a stream of futures that borrow does not
    // prove `Send` for the handler.
    let lookups = parts
        .iter()
        .map(|part| (part.clone(), owner.path(part.as_str())))
        .collect::<Vec<_>>();
    let parts = stream::iter(lookups)
        .map(|(id, path)| {
            let cold_store = cold_store.clone();
            async move {
                match cold_store.object_size(&path).await {
                    Ok(size) => Ok(ResolvedPart {
                        id,
                        body: PartBody::Object { path, size },
                    }),
                    Err(err) if err.kind() == io::ErrorKind::NotFound => {
                        Err(PartsRefusal::UnknownPart { part: id })
                    }
                    Err(err) => Err(PartsRefusal::ColdStore(err)),
                }
            }
        })
        .buffered(STATS_IN_FLIGHT)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    parts.iter().try_fold(0_u64, |total, part| {
        total
            .checked_add(part.size())
            .filter(|total| *total <= limit)
            .ok_or(PartsRefusal::SnapshotTooLarge)
    })?;
    Ok(parts)
}

/// Resolves through the active storage implementation after shared admission.
pub(crate) async fn resolve_parts(
    state: &HttpState,
    owner: PartOwner<'_>,
    names: &[PartId],
) -> Result<Vec<ResolvedPart>, PartsRefusal> {
    if let Some(cold) = state.runtime.cold_store() {
        return resolve(&cold, owner, names, MAX_SNAPSHOT_BYTES).await;
    }
    let read = state
        .runtime
        .read_inline_snapshot_parts(ursula_runtime::ReadInlineSnapshotPartsRequest {
            stream_id: owner.stream_id.clone(),
            incarnation: owner.incarnation,
            part_ids: Some(names.iter().map(ToString::to_string).collect()),
            now_ms: state.unix_time_ms(),
        })
        .await
        .map_err(|err| {
            // Resolve raced a recreate: use the shared key/receipt recheck so
            // untokened clients get UnknownPart and tokened clients keep 412.
            if err.stream_error_code() == Some(ursula_stream::StreamErrorCode::IncarnationMismatch)
                && let Some(part) = names.first()
            {
                return PartsRefusal::UnknownPart { part: part.clone() };
            }
            if err.stream_error_code() == Some(ursula_stream::StreamErrorCode::SnapshotPartNotFound)
                && let Some(id) =
                    err.stream_error_context()
                        .iter()
                        .find_map(|context| match context {
                            ursula_stream::StreamErrorContext::SnapshotPart { part_id } => {
                                PartId::new(part_id.clone()).ok()
                            }
                            _ => None,
                        })
            {
                return PartsRefusal::UnknownPart { part: id };
            }
            PartsRefusal::Runtime(err)
        })?;
    read.parts
        .into_iter()
        .map(|part| {
            Ok(ResolvedPart {
                id: PartId::new(part.id).map_err(PartsRefusal::Invariant)?,
                body: PartBody::Inline(part.payload),
            })
        })
        .collect()
}

/// Deletes exactly the ids a final answer consumed. A later upload survives.
pub(crate) async fn cleanup_parts(
    state: &HttpState,
    owner: PartOwner<'_>,
    parts: Vec<ResolvedPart>,
) {
    if let Some(cold) = state.runtime.cold_store() {
        let paths = parts
            .into_iter()
            .filter_map(|part| match part.body {
                PartBody::Object { path, .. } => Some(path),
                PartBody::Inline(_) => None,
            })
            .collect();
        state
            .staged_parts
            .delete_spent(&cold, owner.stream_id, owner.raft_group_id, paths)
            .await;
    } else if let Err(err) = state
        .runtime
        .remove_inline_snapshot_parts(ursula_runtime::RemoveInlineSnapshotPartsRequest {
            stream_id: owner.stream_id.clone(),
            incarnation: owner.incarnation,
            part_ids: parts.into_iter().map(|part| part.id.to_string()).collect(),
            now_ms: state.unix_time_ms(),
        })
        .await
    {
        tracing::debug!(error = %err, "inline parts cleanup incomplete; replicated expiry reclaims them");
    }
}

/// One bounded assembly buffer, charged by its caller through proposal.
pub(crate) fn assemble_inline(parts: &[ResolvedPart]) -> Result<Bytes, PartsRefusal> {
    assemble_inline_body(parts).map(Bytes::from)
}

pub(crate) fn assemble_inline_body(parts: &[ResolvedPart]) -> Result<Vec<u8>, PartsRefusal> {
    let size = parts
        .iter()
        .map(ResolvedPart::size)
        .fold(0_u64, u64::saturating_add);
    if size > ursula_stream::MAX_INLINE_SNAPSHOT_PART_BYTES {
        return Err(PartsRefusal::InlineTooLarge);
    }
    let mut assembled = Vec::with_capacity(usize::try_from(size).unwrap_or(usize::MAX));
    for part in parts {
        match &part.body {
            PartBody::Inline(bytes) => assembled.extend_from_slice(bytes),
            PartBody::Object { .. } => unreachable!("inline assembly only reads replicated parts"),
        }
    }
    Ok(assembled)
}

/// Copies `parts` in order into one new object under the stream's external
/// prefix while computing the snapshot digest, and keeps the object only
/// when the digest is the one the commit names. Up to `pieces_in_flight`
/// pieces are read ahead of the one hashed and written, which stay in
/// order. A part that is gone answers [`PartsRefusal::UnknownPart`]. The
/// copy's upload is fenced to `fence` (F14j).
async fn assemble(
    cold_store: &ColdStoreHandle,
    target: &PublishTarget,
    parts: &[ResolvedPart],
    expected: DigestValue,
    pieces_in_flight: usize,
    fence: UploadFence,
) -> Result<ColdSnapshotBody, PartsRefusal> {
    let path = new_external_payload_path(&target.stream_id);
    let mut digest = SnapshotDigest::new(&target.content_type);
    let (size, object_size) = copy_parts(
        cold_store,
        &path,
        parts,
        pieces_in_flight,
        Some(&mut digest),
    )
    .await?;
    let assembled = DigestValue::parse(names::STREAM_SNAPSHOT_DIGEST, &digest.finalize())
        .map_err(PartsRefusal::Invariant)?;
    if assembled != expected {
        delete_object(cold_store, &path).await;
        return Err(PartsRefusal::DigestMismatch { assembled });
    }
    Ok(ColdSnapshotBody {
        object: ExternalPayloadRef {
            s3_path: path,
            payload_len: size,
            object_size,
        },
        digest: assembled.to_string(),
        upload: ProposedUpload::new(fence),
    })
}

/// Copies `parts` in order into the new object `path`, feeding `digest`
/// when given, and returns the bytes written and the object's size. Up to
/// `pieces_in_flight` pieces are read ahead of the one written, which stay
/// in order. A part that is gone answers [`PartsRefusal::UnknownPart`].
pub(crate) async fn copy_parts(
    cold_store: &ColdStoreHandle,
    path: &str,
    parts: &[ResolvedPart],
    pieces_in_flight: usize,
    digest: Option<&mut SnapshotDigest>,
) -> Result<(u64, u64), PartsRefusal> {
    // Pack assembly needs no body digest. A single part can stay wholly
    // inside S3; index assembly still streams to verify its digest.
    if digest.is_none()
        && let [part] = parts
    {
        match cold_store.copy_object(part.object_path(), path).await {
            Ok(Some(size)) if size == part.size() => return Ok((size, size)),
            Ok(Some(_)) => {
                return Err(PartsRefusal::ColdStore(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "copied part size changed",
                )));
            }
            Ok(None) => {}
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                return Err(PartsRefusal::UnknownPart {
                    part: part.id.clone(),
                });
            }
            Err(err) => return Err(PartsRefusal::ColdStore(err)),
        }
    }
    let piece_bytes = usize::try_from(COLD_SNAPSHOT_READ_PIECE_BYTES).unwrap_or(usize::MAX);
    let pieces = parts
        .iter()
        .flat_map(|part| {
            (0..part.size()).step_by(piece_bytes).map(move |start| {
                (
                    part.id.clone(),
                    part.object_path().to_owned(),
                    part.size(),
                    start,
                    piece_len(part.size().saturating_sub(start)),
                )
            })
        })
        .collect::<Vec<_>>();
    let reads = stream::iter(pieces)
        .map(|(id, path, size, start, len)| {
            let cold_store = cold_store.clone();
            async move {
                read_piece(&cold_store, &path, size, start, len)
                    .await
                    .map_err(|err| match err.kind() {
                        io::ErrorKind::NotFound => PartsRefusal::UnknownPart { part: id },
                        _ => PartsRefusal::ColdStore(err),
                    })
            }
        })
        .buffered(pieces_in_flight);
    match stream_into_object(cold_store, path, Bytes::new(), reads, digest, u64::MAX).await {
        Ok(written) => Ok(written),
        Err(StreamIntoObjectError::Body(refusal)) => Err(refusal),
        Err(StreamIntoObjectError::ColdStore(err)) => Err(PartsRefusal::ColdStore(err)),
        // `resolve` checked the sizes against the snapshot limit.
        Err(StreamIntoObjectError::TooLarge) => Err(PartsRefusal::SnapshotTooLarge),
    }
}

enum IndexSource<'a> {
    Object(&'a ColdStoreHandle, &'a ExternalPayloadRef),
    Inline(&'a Bytes),
}
impl<'a> IndexSource<'a> {
    fn of(cold: Option<&'a ColdStoreHandle>, upload: &'a SnapshotUpload) -> Self {
        match upload {
            SnapshotUpload::Cold(body) => {
                Self::Object(cold.expect("cold upload has a store"), &body.object)
            }
            SnapshotUpload::Inline(bytes) => Self::Inline(bytes),
        }
    }
    fn len(&self) -> u64 {
        match self {
            Self::Object(_, object) => object.payload_len,
            Self::Inline(bytes) => u64::try_from(bytes.len()).unwrap_or(u64::MAX),
        }
    }
    async fn range(&self, start: u64, len: u64) -> Result<Bytes, PartsRefusal> {
        match self {
            Self::Object(cold, object) => read_range(cold, object, start, len).await,
            Self::Inline(bytes) => {
                let start = usize::try_from(start).unwrap_or(usize::MAX);
                let len = usize::try_from(len).unwrap_or(usize::MAX);
                let end = start.saturating_add(len);
                if bytes.get(start..end).is_some() {
                    Ok(bytes.slice(start..end))
                } else {
                    Err(PartsRefusal::InvalidTrailer("short read".to_owned()))
                }
            }
        }
    }
}

/// The packs the trailer of the index source lists: its last
/// [`PACK_TRAILER_FIXED_BYTES`], then the entries before them, and nothing
/// else of the index. Their number must be the commit's
/// `Stream-Snapshot-Packs`.
async fn read_trailer(
    source: IndexSource<'_>,
    commit: &PackedCommit,
) -> Result<Vec<String>, PartsRefusal> {
    let invalid = |err: HeaderError| PartsRefusal::InvalidTrailer(err.to_string());
    let index_len = source.len();
    let fixed = PACK_TRAILER_FIXED_BYTES as u64;
    let Some(end_start) = index_len.checked_sub(fixed) else {
        return Err(PartsRefusal::InvalidTrailer(
            "the index is shorter than a trailer".to_owned(),
        ));
    };
    let end = source.range(end_start, fixed).await?;
    let end = <[u8; PACK_TRAILER_FIXED_BYTES]>::try_from(end.as_ref())
        .map_err(|_short| PartsRefusal::InvalidTrailer("short read".to_owned()))?;
    let located = PackTrailer::locate(&end, index_len).map_err(invalid)?;
    if located.count != commit.packs {
        return Err(PartsRefusal::InvalidTrailer(format!(
            "the trailer lists {} packs and Stream-Snapshot-Packs {}",
            located.count, commit.packs
        )));
    }
    let entries_len = u64::from(located.entries_len);
    let entries = source
        .range(end_start.saturating_sub(entries_len), entries_len)
        .await?;
    let trailer = PackTrailer::parse(located, &entries).map_err(invalid)?;
    Ok(trailer
        .packs()
        .iter()
        .map(|pack| pack.as_str().to_owned())
        .collect())
}

/// `len` bytes of `object` from `start`, which lie inside it.
async fn read_range(
    cold_store: &ColdStoreHandle,
    object: &ExternalPayloadRef,
    start: u64,
    len: u64,
) -> Result<Bytes, PartsRefusal> {
    read_piece(
        cold_store,
        &object.s3_path,
        object.payload_len,
        start,
        piece_len(len),
    )
    .await
    .map_err(PartsRefusal::ColdStore)
}

pub(crate) async fn delete_object(cold_store: &ColdStoreHandle, path: &str) {
    if let Err(err) = cold_store.delete_chunk(path).await {
        tracing::warn!(
            path = %path,
            error = %err,
            "failed to delete a snapshot part or copy; the orphan sweep reclaims it"
        );
    }
}

/// `POST {stream}/snapshot/{offset}/parts`: stages one part of a snapshot
/// and answers `201` with its id. It is routed before its body like every
/// write, and the stream must exist (and hold the token a
/// `Stream-Incarnation` precondition names): the part is staged for that
/// incarnation. A stream that holds as many staged parts as it may answers
/// `429` naming the limit ([`crate::staged_parts`]). It meets the in-flight
/// body budget but no WAL or Raft-log pressure check, since it touches
/// neither until it is committed. The
/// offset in the path is checked and otherwise unused: a part is bound to
/// its stream, not to an offset.
#[tracing::instrument(
    name = "http.snapshot_part",
    skip_all,
    fields(bucket = %path.bucket, stream = %path.stream, snapshot_offset = %path.snapshot_offset),
)]
pub(crate) async fn stage_snapshot_part(
    State(state): State<HttpState>,
    OriginalUri(uri): OriginalUri,
    version: Version,
    Path(path): Path<SnapshotPath>,
    headers: HeaderMap,
    admission: PendingAdmission,
    body: Body,
) -> Response {
    let (stream_id, snapshot_offset) = path.into_parts();
    if let Err(response) = crate::parse_snapshot_offset(&snapshot_offset) {
        return crate::answer_before_body(*response, version, &headers, body).await;
    }
    let if_incarnation = match crate::incarnation_precondition(&headers) {
        Ok(if_incarnation) => if_incarnation,
        Err(response) => {
            return crate::answer_before_body(*response, version, &headers, body).await;
        }
    };
    let cold_store = state.runtime.cold_store();
    let request_target = crate::request_target(&uri);
    let decision =
        front_door::route_before_body(&state, &stream_id, &request_target, None, None).await;
    if let HeadDecision::Answer(answer) = decision {
        return crate::answer_before_body(answer, version, &headers, body).await;
    }
    // The anchor of the retirement rule: read before the HEAD that names
    // the incarnation.
    let anchor_ms = state.unix_time_ms();
    let head = state
        .runtime
        .head_stream(HeadStreamRequest {
            stream_id: stream_id.clone(),
            now_ms: anchor_ms,
            linearizable: true,
            read_index: None,
        })
        .await;
    let incarnation = match head {
        Ok(head) => match crate::read_precondition_failed(if_incarnation, head.incarnation) {
            Some(refused) => {
                return crate::answer_before_body(refused, version, &headers, body).await;
            }
            None => head.incarnation,
        },
        Err(err) => {
            let refused =
                crate::write_error_or_leader_redirect_async(&state, err, &request_target).await;
            return crate::answer_before_body(refused, version, &headers, body).await;
        }
    };
    let raft_group_id = state.runtime.locate(&stream_id).raft_group_id;
    // The count is valid for the term this node leads in. A node that lost
    // the lead since routing answers as the routing does now.
    let Some(term) = front_door::leader_term(&state, raft_group_id) else {
        let answer = front_door::not_leading(&state, &stream_id, &request_target).await;
        return crate::answer_before_body(answer, version, &headers, body).await;
    };
    let Some(cold_store) = cold_store else {
        return stage_inline_part(
            &state,
            &stream_id,
            incarnation,
            &request_target,
            version,
            headers,
            admission,
            body,
        )
        .await;
    };
    // The stream's staged parts are an answer of the leader's own state,
    // decided before the pressure checks, so a listing holds no budget.
    let reservation = match state
        .staged_parts
        .reserve(
            &cold_store,
            StagedOwner {
                stream_id: &stream_id,
                raft_group_id: raft_group_id.0,
                incarnation,
                term,
            },
            part_reservation(&headers, &body),
            anchor_ms,
        )
        .await
    {
        Ok(reservation) => reservation,
        Err(refusal) => {
            if matches!(refusal, PartsRefusal::StagedLimit { .. }) {
                state
                    .http_metrics
                    .snapshot_parts_staged_limit
                    .fetch_add(1, Ordering::Relaxed);
            }
            return crate::answer_before_body(refusal.into_response(), version, &headers, body)
                .await;
        }
    };
    let _permit = match admission
        .0
        .map(crate::admission::DeferredAdmission::admit_budget)
    {
        None => None,
        Some(Ok(permit)) => Some(permit),
        Some(Err(refusal)) => {
            return crate::answer_before_body(refusal.into_response(), version, &headers, body)
                .await;
        }
    };
    let owner = PartOwner {
        stream_id: &stream_id,
        raft_group_id: raft_group_id.0,
        incarnation,
    };
    match stage(&cold_store, owner, body).await {
        Ok((part, size)) => {
            reservation.staged(size);
            let mut headers = HeaderMap::new();
            insert_default_response_headers(&mut headers);
            PartStaged { part }.render(|name, value| insert_header_str(&mut headers, name, value));
            (StatusCode::CREATED, headers).into_response()
        }
        Err(refusal) => refusal.into_response(),
    }
}

/// What a part reserves of its stream's staged bytes before its body is
/// read: its declared size, which ingress admission held to the request
/// limit, or the request limit when it declares none.
fn part_reservation(headers: &HeaderMap, body: &Body) -> u64 {
    crate::admission::declared_body_bytes(headers, body).min(limits::MAX_REQUEST_BYTES)
}

/// Streams a part's body, at most the request limit, into a new part
/// object for `owner`, and returns its id and size.
async fn stage(
    cold_store: &ColdStoreHandle,
    owner: PartOwner<'_>,
    body: Body,
) -> Result<(PartId, u64), PartsRefusal> {
    let id = PartId::new(new_snapshot_part_id()).map_err(PartsRefusal::Invariant)?;
    let (_written, size) = stream_into_object(
        cold_store,
        &owner.path(id.as_str()),
        Bytes::new(),
        body.into_data_stream(),
        None,
        limits::MAX_REQUEST_BYTES,
    )
    .await?;
    Ok((id, size))
}

/// `DELETE {stream}/snapshot/parts`: discards every staged part of the
/// stream's current incarnation, and the retired parts of earlier ones, and
/// answers `204` with `Stream-Incarnation`. It honors a `Stream-Incarnation`
/// precondition, is answered by the stream's leader (`307` elsewhere), and
/// waits for no commit: one that runs answers `503` with
/// `SnapshotCommitInProgress`. A part still uploading is not discarded.
pub(crate) async fn discard_snapshot_parts(
    State(state): State<HttpState>,
    OriginalUri(uri): OriginalUri,
    Path(path): Path<crate::StreamPath>,
    headers: HeaderMap,
) -> Response {
    let stream_id = path.into_stream_id();
    let if_incarnation = match crate::incarnation_precondition(&headers) {
        Ok(if_incarnation) => if_incarnation,
        Err(response) => return *response,
    };
    let cold_store = state.runtime.cold_store();
    let request_target = crate::request_target(&uri);
    if let HeadDecision::Answer(answer) =
        front_door::route_before_body(&state, &stream_id, &request_target, None, None).await
    {
        return answer;
    }
    let anchor_ms = state.unix_time_ms();
    let incarnation = match state
        .runtime
        .head_stream(HeadStreamRequest {
            stream_id: stream_id.clone(),
            now_ms: anchor_ms,
            linearizable: true,
            read_index: None,
        })
        .await
    {
        Ok(head) => match crate::read_precondition_failed(if_incarnation, head.incarnation) {
            Some(refused) => return refused,
            None => head.incarnation,
        },
        Err(err) => {
            return crate::write_error_or_leader_redirect_async(&state, err, &request_target).await;
        }
    };
    let raft_group_id = state.runtime.locate(&stream_id).raft_group_id;
    let Some(term) = front_door::leader_term(&state, raft_group_id) else {
        return front_door::not_leading(&state, &stream_id, &request_target).await;
    };
    let Some(_running) = state.snapshot_commits.claim(CommitKey {
        stream_id: stream_id.clone(),
        incarnation,
    }) else {
        state
            .http_metrics
            .snapshot_commits_in_progress
            .fetch_add(1, Ordering::Relaxed);
        return PartsRefusal::InProgress.into_response();
    };
    let Some(cold_store) = cold_store else {
        let read = state
            .runtime
            .read_inline_snapshot_parts(ursula_runtime::ReadInlineSnapshotPartsRequest {
                stream_id: stream_id.clone(),
                incarnation,
                part_ids: None,
                now_ms: anchor_ms,
            })
            .await;
        return match read {
            Ok(read) => {
                match state
                    .runtime
                    .remove_inline_snapshot_parts(
                        ursula_runtime::RemoveInlineSnapshotPartsRequest {
                            stream_id: stream_id.clone(),
                            incarnation,
                            part_ids: read.parts.into_iter().map(|part| part.id).collect(),
                            now_ms: state.unix_time_ms(),
                        },
                    )
                    .await
                {
                    Ok(_) => {
                        let mut headers = HeaderMap::new();
                        insert_default_response_headers(&mut headers);
                        crate::render::insert_incarnation(&mut headers, incarnation);
                        (StatusCode::NO_CONTENT, headers).into_response()
                    }
                    Err(err) => crate::runtime_error_after_body(&state, err),
                }
            }
            Err(err) => crate::runtime_error_after_body(&state, err),
        };
    };
    let discarded = state
        .staged_parts
        .discard(
            &cold_store,
            StagedOwner {
                stream_id: &stream_id,
                raft_group_id: raft_group_id.0,
                incarnation,
                term,
            },
            anchor_ms,
        )
        .await;
    match discarded {
        Ok(listed) => {
            tracing::debug!(
                stream = %stream_id,
                discarded = listed.deleted,
                "discarded a stream's staged snapshot parts"
            );
            let mut headers = HeaderMap::new();
            insert_default_response_headers(&mut headers);
            crate::render::insert_incarnation(&mut headers, incarnation);
            (StatusCode::NO_CONTENT, headers).into_response()
        }
        Err(refusal) => refusal.into_response(),
    }
}

/// Stages replicated bytes after the common route and incarnation admission.
async fn stage_inline_part(
    state: &HttpState,
    stream_id: &BucketStreamId,
    incarnation: u64,
    request_target: &str,
    version: Version,
    headers: HeaderMap,
    admission: PendingAdmission,
    body: Body,
) -> Response {
    let counts = state
        .runtime
        .read_inline_snapshot_parts(ursula_runtime::ReadInlineSnapshotPartsRequest {
            stream_id: stream_id.clone(),
            incarnation,
            part_ids: Some(Vec::new()),
            now_ms: state.unix_time_ms(),
        })
        .await;
    let counts = match counts {
        Ok(counts) => counts,
        Err(err) => {
            let response =
                crate::write_error_or_leader_redirect_async(state, err, request_target).await;
            return crate::answer_before_body(response, version, &headers, body).await;
        }
    };
    let count_limit = ursula_stream::MAX_STAGED_SNAPSHOT_PARTS as u64;
    let byte_limit = ursula_stream::MAX_INLINE_SNAPSHOT_PART_BYTES;
    let limit = if counts.staged_parts >= count_limit {
        Some(StagedPartsLimit::Parts(count_limit))
    } else if counts
        .staged_bytes
        .saturating_add(part_reservation(&headers, &body))
        > byte_limit
    {
        Some(StagedPartsLimit::Bytes(byte_limit))
    } else {
        None
    };
    if let Some(limit) = limit {
        return crate::answer_before_body(
            staged_limit_response(limit, incarnation),
            version,
            &headers,
            body,
        )
        .await;
    }
    let _permit = match admission
        .0
        .map(crate::admission::DeferredAdmission::admit)
        .transpose()
    {
        Ok(permit) => permit,
        Err(refusal) => {
            return crate::answer_before_body(refusal.into_response(), version, &headers, body)
                .await;
        }
    };
    let payload = match axum::body::to_bytes(
        body,
        usize::try_from(limits::MAX_REQUEST_BYTES).unwrap_or(usize::MAX),
    )
    .await
    {
        Ok(payload) => payload,
        Err(err) => {
            let over_limit = std::error::Error::source(&err)
                .is_some_and(|source| source.is::<http_body_util::LengthLimitError>());
            return if over_limit {
                PartsRefusal::PartTooLarge
            } else {
                PartsRefusal::Body(err)
            }
            .into_response();
        }
    };
    let part = match PartId::new(new_snapshot_part_id()) {
        Ok(part) => part,
        Err(err) => return PartsRefusal::Invariant(err).into_response(),
    };
    let staged_at_ms =
        ursula_stream::snapshot_part_staged_ms(part.as_str()).expect("minted part id");
    match state
        .runtime
        .stage_inline_snapshot_part(ursula_runtime::StageInlineSnapshotPartRequest {
            stream_id: stream_id.clone(),
            incarnation,
            part_id: part.to_string(),
            payload,
            staged_at_ms,
            now_ms: state.unix_time_ms().max(staged_at_ms),
        })
        .await
    {
        Ok(_) => {
            let mut headers = HeaderMap::new();
            insert_default_response_headers(&mut headers);
            PartStaged { part }.render(|name, value| insert_header_str(&mut headers, name, value));
            (StatusCode::CREATED, headers).into_response()
        }
        Err(err)
            if err.stream_error_code()
                == Some(ursula_stream::StreamErrorCode::StagedPartsLimit) =>
        {
            let limit = if err
                .stream_error_context()
                .contains(&ursula_stream::StreamErrorContext::StagedPartBytes)
            {
                StagedPartsLimit::Bytes(byte_limit)
            } else {
                StagedPartsLimit::Parts(count_limit)
            };
            staged_limit_response(limit, incarnation)
        }
        Err(err) => crate::runtime_error_after_body(state, err),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use axum::response::IntoResponse;
    use ursula_headers::ErrorCode;
    use ursula_headers::MAX_SNAPSHOT_BYTES;
    use ursula_headers::PartId;
    use ursula_headers::PartsManifest;
    use ursula_headers::SizeLimit;
    use ursula_runtime::ColdStore;
    use ursula_runtime::new_snapshot_part_id;
    use ursula_shard::BucketStreamId;

    use super::MIN_COPY_BYTES;
    use super::PartOwner;
    use super::PartsRefusal;
    use super::ResolvedPart;
    use super::copy_plan;
    use super::resolve;

    const MIB: u64 = 1024 * 1024;

    /// The copy's read-ahead follows the budget: a 64 MiB node (the tiny and
    /// small presets) reads one piece ahead and charges 32 MiB, leaving room
    /// for one request; the default 256 MiB reads four ahead.
    #[test]
    fn the_read_ahead_follows_the_budget() {
        assert_eq!(copy_plan(64 * MIB), (1, MIN_COPY_BYTES));
        assert_eq!(MIN_COPY_BYTES, 32 * MIB);
        assert_eq!(copy_plan(128 * MIB), (1, 32 * MIB));
        assert_eq!(copy_plan(256 * MIB), (4, 56 * MIB));
        assert_eq!(copy_plan(u64::MAX), (4, 56 * MIB));
    }

    /// The snapshot limit is checked from the parts' sizes, before anything
    /// is copied, and its refusal names the snapshot limit. A limit of a few
    /// bytes stands in for 1 GiB, which a test cannot stage in memory.
    #[tokio::test]
    async fn the_assembled_size_is_checked_from_the_parts_before_any_copy() {
        let cold_store = Arc::new(ColdStore::memory().expect("memory cold store"));
        let stream_id = BucketStreamId::new("parts", "s");
        let owner = PartOwner {
            stream_id: &stream_id,
            raft_group_id: 0,
            incarnation: 1,
        };
        let mut ids = Vec::new();
        for _ in 0..3 {
            let id = new_snapshot_part_id();
            cold_store
                .write_chunk(&owner.path(&id), &[7; 10])
                .await
                .expect("stage part");
            ids.push(PartId::new(id).unwrap());
        }
        let manifest = PartsManifest::new(ids).unwrap();
        let resolved = resolve(&cold_store, owner, manifest.parts(), 30)
            .await
            .expect("30 bytes fit");
        assert_eq!(resolved.iter().map(ResolvedPart::size).sum::<u64>(), 30);
        let refused = resolve(&cold_store, owner, manifest.parts(), 29).await;
        assert!(matches!(refused, Err(PartsRefusal::SnapshotTooLarge)));
        let response = PartsRefusal::SnapshotTooLarge.into_response();
        assert_eq!(
            SizeLimit::parse(
                413,
                response
                    .headers()
                    .iter()
                    .map(|(name, value)| (name.as_str(), value.as_bytes()))
            ),
            Ok(Some(SizeLimit::Snapshot(MAX_SNAPSHOT_BYTES)))
        );
        assert_eq!(
            crate::render::error_code_of(response).await,
            ErrorCode::SnapshotTooLarge
        );
        // Another incarnation of the stream finds none of them.
        let other = PartOwner {
            incarnation: 2,
            ..owner
        };
        assert!(matches!(
            resolve(&cold_store, other, manifest.parts(), 30).await,
            Err(PartsRefusal::UnknownPart { .. })
        ));
    }
}
