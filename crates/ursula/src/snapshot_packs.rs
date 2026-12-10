//! Pack batches and pack reads of packed snapshots (extensions Section 2.6).
//!
//! - `PUT {stream}/snapshot/packs` with `Stream-Snapshot-Pack-Batch` turns
//!   staged parts into pending packs. Its body lists the packs, each a
//!   `pack <n>` line and the ids of its parts. On a node with a cold store
//!   the leader resolves every part for the stream's incarnation, checks
//!   their bytes against the snapshot limit, copies each pack's parts into
//!   one new object, and proposes `StagePacks` with the batch's key and the
//!   time of its oldest part. The answer is `201` with one pack id per line.
//!   A pack's id hashes the path of its first assembly, so it
//!   is never reused in the stream. The proposal is fenced to the
//!   leadership that copied (F14j), and a definite refusal deletes the
//!   attempt's objects.
//! - A repeat finds its parts gone once the first attempt answered. It then
//!   proposes the key alone, with no packs: the state answers the receipt of
//!   a batch whose packs are all pending, `409` with `consumed` for a key it
//!   consumed or cannot tell from a forgotten one, and `400` naming the
//!   unknown part otherwise.
//! - `DELETE {stream}/snapshot/packs` releases the pending packs its body
//!   names, skipping any that are not pending, and answers with counts
//!   ([`release_pending_packs`]).
//! - `GET {stream}/snapshot/{offset}/pack/{id}` and the immutable
//!   `GET {stream}/incarnation/{token}/pack/{id}` (Section 4.1) read a pack
//!   of the latest visible snapshot, with byte ranges, and answer `404` with
//!   `Stream-Incarnation` for a pack it does not list.
//!
//! A batch runs like a parts commit ([`crate::snapshot_parts`]): one per
//! stream incarnation at a time, in a copy slot, charged against the
//! in-flight body budget, owned by the node once its body is read, and its
//! parts are deleted after an answer that is final for its key (`201` and
//! `409`). Without a cold store, assemblies and pending packs use bounded
//! replicated inline bytes with the same HTTP contract.

use std::sync::atomic::Ordering;

use axum::body::Body;
use axum::extract::OriginalUri;
use axum::extract::Path;
use axum::extract::RawQuery;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::http::HeaderValue;
use axum::http::Method;
use axum::http::StatusCode;
use axum::http::Version;
use axum::http::header::CONTENT_LENGTH;
use axum::http::header::ETAG;
use axum::response::IntoResponse;
use axum::response::Response;
use serde::Deserialize;
use ursula_headers::ACCEPT_RANGES_BYTES;
use ursula_headers::ByteRange;
use ursula_headers::ContentRange;
use ursula_headers::ErrorCode;
use ursula_headers::HeaderError;
use ursula_headers::ImmutablePack;
use ursula_headers::Incarnation;
use ursula_headers::MAX_MANIFEST_BYTES;
use ursula_headers::MAX_PACK_RELEASE_BYTES;
use ursula_headers::MAX_PENDING_PACKS;
use ursula_headers::MAX_SNAPSHOT_PACKS;
use ursula_headers::PackBatchConsumed;
use ursula_headers::PackBatchKey;
use ursula_headers::PackBatchManifest;
use ursula_headers::PackId;
use ursula_headers::PackRelease;
use ursula_headers::PacksReleased;
use ursula_headers::PacksStaged;
use ursula_headers::PartId;
use ursula_headers::PendingPacksLimit;
use ursula_headers::names;
use ursula_headers::packs::pack_etag;
use ursula_runtime::ColdStoreHandle;
use ursula_runtime::ExternalPayloadRef;
use ursula_runtime::HeadStreamRequest;
use ursula_runtime::ProposedUpload;
use ursula_runtime::ReadSnapshotRequest;
use ursula_runtime::ReadSnapshotResponse;
use ursula_runtime::ReleasePendingPacksRequest;
use ursula_runtime::RuntimeError;
use ursula_runtime::StagePacksRequest;
use ursula_runtime::StagePacksResponse;
use ursula_runtime::StreamErrorCode;
use ursula_runtime::StreamErrorContext;
use ursula_runtime::UploadFence;
use ursula_runtime::new_snapshot_pack_path;
use ursula_shard::BucketStreamId;
use ursula_stream::PackBody;
use ursula_stream::PackRef;

use crate::HttpState;
use crate::admission::BodyBudget;
use crate::admission::PendingAdmission;
use crate::admission::ReadBudget;
use crate::front_door;
use crate::front_door::HeadDecision;
use crate::limits;
use crate::render::error_answer;
use crate::render::error_response;
use crate::render::if_none_match;
use crate::render::insert_content_type;
use crate::render::insert_default_response_headers;
use crate::render::insert_header_str;
use crate::render::insert_incarnation;
use crate::render::insert_static;
use crate::render::snapshot_ref;
use crate::render::uncompressed;
use crate::snapshot_parts::CommitKey;
use crate::snapshot_parts::PartOwner;
use crate::snapshot_parts::PartsRefusal;
use crate::snapshot_parts::ResolvedPart;

/// The longest valid batch body: every part id with its LF, and a
/// `pack <n>` line for each of the most packs.
const MAX_BATCH_BYTES: usize = MAX_MANIFEST_BYTES
    .saturating_add((MAX_SNAPSHOT_PACKS as usize).saturating_mul("pack 4096\n".len()));

const OCTET_STREAM: &str = "application/octet-stream";

/// `PUT {stream}/snapshot/packs`: turns staged parts into pending packs
/// (module docs). It is routed before its body like every write, and its
/// body is charged at most [`MAX_BATCH_BYTES`]; the copy is charged once it
/// holds a copy slot.
#[tracing::instrument(
    name = "http.pack_batch",
    skip_all,
    fields(bucket = %path.bucket, stream = %path.stream),
)]
pub(crate) async fn stage_pack_batch(
    State(state): State<HttpState>,
    OriginalUri(uri): OriginalUri,
    version: Version,
    Path(path): Path<crate::StreamPath>,
    headers: HeaderMap,
    admission: PendingAdmission,
    body: Body,
) -> Response {
    let stream_id = path.into_stream_id();
    let if_incarnation = match crate::incarnation_precondition(&headers) {
        Ok(if_incarnation) => if_incarnation,
        Err(response) => {
            return crate::answer_before_body(*response, version, &headers, body).await;
        }
    };
    let batch = match PackBatchKey::parse(
        headers
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_bytes())),
    ) {
        Ok(batch) => batch,
        Err(err) => {
            let refused = PartsRefusal::Malformed(err).into_response();
            return crate::answer_before_body(refused, version, &headers, body).await;
        }
    };
    let cold_store = state.runtime.cold_store();
    let request_target = crate::request_target(&uri);
    if let HeadDecision::Answer(answer) =
        front_door::route_before_body(&state, &stream_id, &request_target, None, None).await
    {
        return crate::answer_before_body(answer, version, &headers, body).await;
    }
    // The parts are found for the incarnation the leader's linearizable
    // `HEAD` names, as a parts commit finds them.
    let head = state
        .runtime
        .head_stream(HeadStreamRequest {
            stream_id: stream_id.clone(),
            now_ms: state.unix_time_ms(),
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
    let Some(fence) = front_door::upload_fence(&state, raft_group_id) else {
        let answer = front_door::not_leading(&state, &stream_id, &request_target).await;
        return crate::answer_before_body(answer, version, &headers, body).await;
    };
    let budget = admission
        .0
        .as_ref()
        .map(crate::admission::DeferredAdmission::budget);
    let batch_bytes = u64::try_from(MAX_BATCH_BYTES).unwrap_or(u64::MAX);
    let admission = admission.0.map(|admission| admission.capped(batch_bytes));
    let manifest_permit = match front_door::admit(admission, fence) {
        HeadDecision::Answer(answer) => {
            return crate::answer_before_body(answer, version, &headers, body).await;
        }
        HeadDecision::Read { permit, .. } => permit,
    };
    let manifest = match axum::body::to_bytes(body, MAX_BATCH_BYTES).await {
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
    drop(manifest_permit);
    let manifest = match PackBatchManifest::parse(&manifest) {
        Ok(manifest) => manifest,
        Err(err) => return PartsRefusal::Malformed(err).into_response(),
    };
    let commits = state.snapshot_commits.clone();
    let Some(running) = commits.claim(CommitKey {
        stream_id: stream_id.clone(),
        incarnation,
    }) else {
        state
            .http_metrics
            .snapshot_commits_in_progress
            .fetch_add(1, Ordering::Relaxed);
        return PartsRefusal::InProgress.into_response();
    };
    let Some(slot) = commits.try_slot() else {
        state
            .http_metrics
            .snapshot_commits_busy
            .fetch_add(1, Ordering::Relaxed);
        return PartsRefusal::Busy.into_response();
    };
    let batch = Batch {
        state,
        stream_id,
        raft_group_id: raft_group_id.0,
        incarnation,
        sent_token: if_incarnation.is_some(),
        key: batch,
        manifest,
    };
    let (answer, answered) = tokio::sync::oneshot::channel();
    // The node owns the batch from here, as it owns a parts commit.
    let task = tokio::spawn(async move {
        let _running = running;
        let _slot = slot;
        let (response, spent) = batch.run(cold_store.as_ref(), budget.as_ref(), fence).await;
        if answer.send(response).is_err() {
            tracing::debug!(
                stream = %batch.stream_id,
                "the client of a pack batch went away; the batch ran to its end"
            );
        }
        if let Some(parts) = spent {
            crate::snapshot_parts::cleanup_parts(&batch.state, batch.owner(), parts).await;
        }
    });
    match answered.await {
        Ok(response) => response,
        Err(_closed) => {
            if let Err(err) = task.await {
                tracing::error!(error = %err, "a pack batch task failed");
            }
            error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                ErrorCode::Internal,
                "the pack batch failed",
            )
        }
    }
}

/// A pack batch whose body is read, for the incarnation its parts are
/// staged for.
struct Batch {
    state: HttpState,
    stream_id: BucketStreamId,
    raft_group_id: u32,
    incarnation: u64,
    /// Whether the client named the incarnation (`Stream-Incarnation`).
    sent_token: bool,
    key: PackBatchKey,
    manifest: PackBatchManifest,
}

impl Batch {
    fn owner(&self) -> PartOwner<'_> {
        PartOwner {
            stream_id: &self.stream_id,
            raft_group_id: self.raft_group_id,
            incarnation: self.incarnation,
        }
    }

    /// Resolves, copies and proposes the batch. Returns the answer and the
    /// parts to delete after it: those of an answer final for the key.
    async fn run(
        &self,
        cold_store: Option<&ColdStoreHandle>,
        budget: Option<&BodyBudget>,
        fence: UploadFence,
    ) -> (Response, Option<Vec<ResolvedPart>>) {
        let names = self.manifest.parts().cloned().collect::<Vec<_>>();
        let parts =
            match crate::snapshot_parts::resolve_parts(&self.state, self.owner(), &names).await {
                Ok(parts) => parts,
                // A part is gone: the batch may have answered already and
                // deleted its parts.
                Err(PartsRefusal::UnknownPart { part }) => return (self.probe(part).await, None),
                Err(refusal) => return (refusal.into_response(), None),
            };
        let (pieces, charge) = if cold_store.is_some() {
            crate::snapshot_parts::copy_plan(budget.map_or(u64::MAX, BodyBudget::capacity))
        } else {
            (
                1,
                parts
                    .iter()
                    .map(ResolvedPart::size)
                    .fold(0, u64::saturating_add),
            )
        };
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
                self.state
                    .http_metrics
                    .snapshot_commits_busy
                    .fetch_add(1, Ordering::Relaxed);
                return (PartsRefusal::Busy.into_response(), None);
            }
        };
        let packs = match cold_store {
            Some(cold) => self.copy(cold, &parts, pieces).await,
            None => self.copy_inline(&parts),
        };
        let packs = match packs {
            Ok(packs) => packs,
            Err(PartsRefusal::UnknownPart { part }) => return (self.probe(part).await, None),
            Err(refusal) => return (refusal.into_response(), None),
        };
        let written = packs
            .iter()
            .filter_map(PackRef::object_path)
            .map(str::to_owned)
            .collect::<Vec<_>>();
        let result = self
            .propose(packs, oldest_part_ms(&parts), cold_store.map(|_| fence))
            .await;
        if let Err(err) = &result
            && crate::staged_external_definitely_unreferenced(err)
            && let Some(cold) = cold_store
        {
            delete_all(cold, &written).await;
        }
        drop(charged);
        let response = self.answer(result);
        let spent = final_for_key(&response).then_some(parts);
        (response, spent)
    }

    fn copy_inline(&self, parts: &[ResolvedPart]) -> Result<Vec<PackRef>, PartsRefusal> {
        let mut rest = parts;
        let mut packs = Vec::with_capacity(self.manifest.packs().len());
        for group in self.manifest.packs() {
            let Some((these, tail)) = rest.split_at_checked(group.len()) else {
                return Err(PartsRefusal::Invariant(HeaderError::PackBatchParts {
                    parts: parts.len(),
                }));
            };
            rest = tail;
            let payload = crate::snapshot_parts::assemble_inline_body(these)?;
            packs.push(PackRef {
                id: pack_id_of(&new_snapshot_pack_path(
                    &self.stream_id,
                    self.raft_group_id,
                    self.incarnation,
                )),
                body: PackBody::Inline(payload),
            });
        }
        Ok(packs)
    }

    /// Copies each pack's parts, in order, into one new object. A failure
    /// deletes the objects the batch wrote.
    async fn copy(
        &self,
        cold_store: &ColdStoreHandle,
        parts: &[ResolvedPart],
        pieces: usize,
    ) -> Result<Vec<PackRef>, PartsRefusal> {
        let mut packs = Vec::with_capacity(self.manifest.packs().len());
        let mut written = Vec::new();
        let mut rest = parts;
        for pack in self.manifest.packs() {
            let Some((these, tail)) = rest.split_at_checked(pack.len()) else {
                delete_all(cold_store, &written).await;
                return Err(PartsRefusal::Invariant(HeaderError::PackBatchParts {
                    parts: parts.len(),
                }));
            };
            rest = tail;
            let path =
                new_snapshot_pack_path(&self.stream_id, self.raft_group_id, self.incarnation);
            match crate::snapshot_parts::copy_parts(cold_store, &path, these, pieces, None).await {
                Ok((payload_len, object_size)) => {
                    written.push(path.clone());
                    packs.push(PackRef {
                        id: pack_id_of(&path),
                        body: PackBody::Object(ExternalPayloadRef {
                            s3_path: path,
                            payload_len,
                            object_size,
                        }),
                    });
                }
                Err(refusal) => {
                    written.push(path);
                    delete_all(cold_store, &written).await;
                    return Err(refusal);
                }
            }
        }
        Ok(packs)
    }

    async fn propose(
        &self,
        packs: Vec<PackRef>,
        oldest_part_ms: u64,
        fence: Option<UploadFence>,
    ) -> Result<StagePacksResponse, RuntimeError> {
        self.state
            .runtime
            .stage_packs(StagePacksRequest {
                stream_id: self.stream_id.clone(),
                batch: self.key.as_str().to_owned(),
                packs,
                oldest_part_ms,
                now_ms: self.state.unix_time_ms(),
                upload: fence.map(ProposedUpload::new),
                if_incarnation: Some(self.incarnation),
            })
            .await
    }

    /// The answer to a batch one of whose parts is gone, from its key and
    /// the times its part ids carry: the receipt of a batch whose packs are
    /// all pending, `409` with `consumed` for a consumed key or one the
    /// floor cannot tell from a forgotten one, and `400` for the unknown
    /// `part` otherwise.
    async fn probe(&self, part: PartId) -> Response {
        let oldest = self
            .manifest
            .parts()
            .filter_map(|part| part_staged_ms(part.as_str()))
            .min()
            .unwrap_or(0);
        let result = self.propose(Vec::new(), oldest, None).await;
        let unknown = match &result {
            Err(err) => match err.stream_error_code() {
                Some(StreamErrorCode::InvalidSnapshot) => true,
                // The stream was recreated: a client that named no token
                // gets what a batch after the recreate gets.
                Some(StreamErrorCode::IncarnationMismatch) => !self.sent_token,
                _ => false,
            },
            Ok(_) => false,
        };
        if unknown {
            return PartsRefusal::UnknownPart { part }.into_response();
        }
        self.answer(result)
    }

    fn answer(&self, result: Result<StagePacksResponse, RuntimeError>) -> Response {
        match result {
            Ok(staged) => staged_response(staged),
            Err(err) => batch_refusal(&self.state, err),
        }
    }
}

/// Whether a batch's answer is final for its key, so that no repeat needs
/// its parts again: its packs (`201`) or `consumed` (`409`). Any other
/// answer keeps them for the repeat, and the orphan sweep reclaims them.
fn final_for_key(response: &Response) -> bool {
    matches!(
        response.status(),
        StatusCode::CREATED | StatusCode::CONFLICT
    )
}

/// `201` with `Stream-Incarnation` and one pack id per line.
fn staged_response(staged: StagePacksResponse) -> Response {
    let ids = staged
        .pack_ids
        .into_iter()
        .map(PackId::new)
        .collect::<Result<Vec<_>, _>>();
    let ids = match ids {
        Ok(ids) => ids,
        Err(err) => {
            tracing::error!(error = %err, "a pack id is outside the protocol");
            return error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                ErrorCode::Internal,
                "a pack id is outside the protocol",
            );
        }
    };
    let mut headers = HeaderMap::new();
    insert_default_response_headers(&mut headers);
    insert_incarnation(&mut headers, staged.incarnation);
    (StatusCode::CREATED, headers, PacksStaged(ids).render()).into_response()
}

/// A batch's refusal: `409` with `consumed` (and `Retry-After` when waiting
/// admits a new batch), `413` naming the pending-pack bound, or the
/// runtime's answer.
fn batch_refusal(state: &HttpState, err: RuntimeError) -> Response {
    let context = err.stream_error_context();
    match err.stream_error_code() {
        Some(StreamErrorCode::PackBatchConsumed) => {
            let retry_after_secs = context.iter().find_map(|context| match context {
                StreamErrorContext::RetryAfterMs { ms } => Some(ms.div_ceil(1000).max(1)),
                _ => None,
            });
            let mut headers = HeaderMap::new();
            PackBatchConsumed { retry_after_secs }
                .render(|name, value| insert_header_str(&mut headers, name, value));
            error_answer(
                StatusCode::CONFLICT,
                ErrorCode::PackBatchConsumed,
                "the pack batch is consumed; start the publish over with new parts and a new key",
                headers,
            )
        }
        Some(StreamErrorCode::PendingPacksLimit) => {
            let limit = if context.contains(&StreamErrorContext::PendingPackBytes) {
                PendingPacksLimit::Bytes(limits::packed_snapshot_bytes(
                    state.runtime.has_cold_store(),
                ))
            } else {
                PendingPacksLimit::Packs(MAX_PENDING_PACKS)
            };
            let mut headers = HeaderMap::new();
            limit.render(|name, value| insert_header_str(&mut headers, name, value));
            error_answer(
                StatusCode::PAYLOAD_TOO_LARGE,
                limit.error_code(),
                format!(
                    "the stream's pending packs would exceed {} {}",
                    limit.header_name(),
                    limit.value()
                ),
                headers,
            )
        }
        _ => crate::runtime_error_after_body(state, err),
    }
}

/// A logical pack id hashes its unique physical path into the protocol's
/// 64-byte bound, independent of the owner prefix's width.
fn pack_id_of(path: &str) -> String {
    blake3::hash(path.as_bytes()).to_hex().to_string()
}

/// When the oldest of `parts` was staged, in milliseconds, from the time
/// its id carries (`{nanos:032x}-{nonce:016x}.part`).
fn oldest_part_ms(parts: &[ResolvedPart]) -> u64 {
    parts
        .iter()
        .filter_map(|part| part_staged_ms(part.id.as_str()))
        .min()
        .unwrap_or(0)
}

fn part_staged_ms(id: &str) -> Option<u64> {
    ursula_stream::snapshot_part_staged_ms(id)
}

async fn delete_all(cold_store: &ColdStoreHandle, paths: &[String]) {
    for path in paths {
        crate::snapshot_parts::delete_object(cold_store, path).await;
    }
}

/// The route of a pack of a snapshot.
pub(crate) const PACK_ROUTE: &str = "/{bucket}/{stream}/snapshot/{snapshot_offset}/pack/{pack_id}";

/// The route of an immutable pack (extensions Section 4.1).
pub(crate) const IMMUTABLE_PACK_ROUTE: &str =
    "/{bucket}/{stream}/incarnation/{token}/pack/{pack_id}";

/// The path of a pack of a snapshot: `{stream}/snapshot/{offset}/pack/{id}`.
#[derive(Debug, Deserialize)]
pub(crate) struct PackPath {
    bucket: String,
    stream: String,
    snapshot_offset: String,
    pack_id: String,
}

/// The path of an immutable pack: `{stream}/incarnation/{token}/pack/{id}`.
#[derive(Debug, Deserialize)]
pub(crate) struct ImmutablePackPath {
    bucket: String,
    stream: String,
    token: String,
    pack_id: String,
}

/// Which resource a pack read answers for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PackResource {
    /// `{stream}/snapshot/{offset}/pack/{id}`: names the snapshot it read.
    Snapshot,
    /// `{stream}/incarnation/{token}/pack/{id}`: marked immutable, and its
    /// headers depend on the pack alone.
    Immutable,
}

/// `DELETE {stream}/snapshot/packs`: releases the pending packs its body
/// names (`PackRelease`), as their expiry would, and answers `200` with
/// `Stream-Incarnation` and how many it released and skipped
/// (`PacksReleased`). It skips, silently, an id that is not pending: a
/// visible pack, one already released or expired, and one never staged,
/// so it is idempotent and names no pack. A publisher sends it for the
/// packs of an attempt no commit names. It honors a `Stream-Incarnation`
/// precondition, which apply checks again, and is routed like a write
/// (`307` off the leader). A commit that names a released pack is refused
/// as for any pack that is neither pending nor kept.
#[tracing::instrument(
    name = "http.pack_release",
    skip_all,
    fields(bucket = %path.bucket, stream = %path.stream),
)]
pub(crate) async fn release_pending_packs(
    State(state): State<HttpState>,
    OriginalUri(uri): OriginalUri,
    version: Version,
    Path(path): Path<crate::StreamPath>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let stream_id = path.into_stream_id();
    let if_incarnation = match crate::incarnation_precondition(&headers) {
        Ok(if_incarnation) => if_incarnation,
        Err(response) => {
            return crate::answer_before_body(*response, version, &headers, body).await;
        }
    };
    let request_target = crate::request_target(&uri);
    if let HeadDecision::Answer(answer) =
        front_door::route_before_body(&state, &stream_id, &request_target, None, None).await
    {
        return crate::answer_before_body(answer, version, &headers, body).await;
    }
    let malformed = |err: HeaderError| {
        error_response(
            StatusCode::BAD_REQUEST,
            ErrorCode::InvalidRequest,
            format!("malformed pack release: {err}"),
        )
    };
    let release = match axum::body::to_bytes(body, MAX_PACK_RELEASE_BYTES).await {
        Ok(body) => match PackRelease::parse(&body) {
            Ok(release) => release,
            Err(err) => return malformed(err),
        },
        Err(err) => {
            let over_limit = std::error::Error::source(&err)
                .is_some_and(|source| source.is::<http_body_util::LengthLimitError>());
            return if over_limit {
                malformed(HeaderError::InvalidPackReleaseCount)
            } else {
                PartsRefusal::Body(err).into_response()
            };
        }
    };
    let incarnation = match state
        .runtime
        .head_stream(HeadStreamRequest {
            stream_id: stream_id.clone(),
            now_ms: state.unix_time_ms(),
            linearizable: true,
            read_index: None,
        })
        .await
    {
        Ok(head) => match crate::read_precondition_failed(if_incarnation, head.incarnation) {
            Some(refused) => return refused,
            None => head.incarnation,
        },
        Err(err) => return crate::runtime_error_after_body(&state, err),
    };
    let named = u64::try_from(release.packs().len()).unwrap_or(u64::MAX);
    let released = state
        .runtime
        .release_pending_packs(ReleasePendingPacksRequest {
            stream_id: stream_id.clone(),
            incarnation,
            pack_ids: release
                .packs()
                .iter()
                .map(|pack| pack.as_str().to_owned())
                .collect(),
            now_ms: state.unix_time_ms(),
        })
        .await;
    match released {
        Ok(released) => {
            tracing::debug!(
                stream = %stream_id,
                released = released.released,
                named,
                "released pending packs"
            );
            let mut headers = HeaderMap::new();
            insert_default_response_headers(&mut headers);
            insert_incarnation(&mut headers, incarnation);
            insert_content_type(&mut headers, "text/plain");
            let answer = PacksReleased {
                released: released.released,
                skipped: named.saturating_sub(released.released),
            };
            (StatusCode::OK, headers, answer.render()).into_response()
        }
        Err(err) => crate::runtime_error_after_body(&state, err),
    }
}

/// `GET` or `HEAD {stream}/snapshot/{offset}/pack/{id}`.
#[tracing::instrument(
    name = "http.pack_read",
    skip_all,
    fields(bucket = %path.bucket, stream = %path.stream, snapshot_offset = %path.snapshot_offset),
)]
pub(crate) async fn read_pack(
    State(state): State<HttpState>,
    method: Method,
    OriginalUri(uri): OriginalUri,
    Path(path): Path<PackPath>,
    budget: ReadBudget,
    headers: HeaderMap,
) -> Response {
    let snapshot_offset = match crate::parse_snapshot_offset(&path.snapshot_offset) {
        Ok(offset) => offset,
        Err(response) => return *response,
    };
    let pack = match PackId::new(path.pack_id) {
        Ok(pack) => pack,
        Err(err) => return malformed(&err),
    };
    let if_incarnation = match crate::incarnation_precondition(&headers) {
        Ok(if_incarnation) => if_incarnation,
        Err(response) => return *response,
    };
    pack_answer(
        &state,
        PackRead {
            stream_id: BucketStreamId::new(path.bucket, path.stream),
            snapshot_offset: Some(snapshot_offset),
            pack,
            if_incarnation,
            resource: PackResource::Snapshot,
            body: crate::SnapshotBody::of(&method),
            budget,
        },
        &headers,
        &crate::request_target(&uri),
    )
    .await
}

/// `GET` or `HEAD {stream}/incarnation/{token}/pack/{id}` (extensions
/// Section 4.1): the pack of the latest visible snapshot, with the path's
/// token as the precondition.
#[tracing::instrument(
    name = "http.immutable_pack_read",
    skip_all,
    fields(bucket = %path.bucket, stream = %path.stream),
)]
pub(crate) async fn read_immutable_pack(
    State(state): State<HttpState>,
    method: Method,
    OriginalUri(uri): OriginalUri,
    Path(path): Path<ImmutablePackPath>,
    budget: ReadBudget,
    headers: HeaderMap,
    RawQuery(raw_query): RawQuery,
) -> Response {
    if raw_query.is_some() {
        return error_response(
            StatusCode::BAD_REQUEST,
            ErrorCode::QueryNotAccepted,
            "immutable resources take no query",
        );
    }
    let resource = match ImmutablePack::parse(&path.token, &path.pack_id) {
        Ok(resource) => resource,
        Err(err) => return malformed(&err),
    };
    pack_answer(
        &state,
        PackRead {
            stream_id: BucketStreamId::new(path.bucket, path.stream),
            snapshot_offset: None,
            pack: resource.pack,
            if_incarnation: Some(resource.incarnation.get()),
            resource: PackResource::Immutable,
            body: crate::SnapshotBody::of(&method),
            budget,
        },
        &headers,
        &crate::request_target(&uri),
    )
    .await
}

fn malformed(err: &HeaderError) -> Response {
    error_response(
        StatusCode::BAD_REQUEST,
        ErrorCode::InvalidResource,
        format!("malformed pack resource: {err}"),
    )
}

/// What a pack read asks for.
struct PackRead {
    stream_id: BucketStreamId,
    /// The snapshot the path names, or the latest for an immutable pack.
    snapshot_offset: Option<u64>,
    pack: PackId,
    if_incarnation: Option<u64>,
    resource: PackResource,
    body: crate::SnapshotBody,
    /// What a cold pack's read-ahead is charged to.
    budget: ReadBudget,
}

/// The answer of a pack read, in the order of a snapshot read: `404` and
/// `410` (the runtime's errors, and a pack the snapshot does not list),
/// then `416`, then the `Stream-Incarnation` precondition (`412`), then a
/// revalidation (`304`), then the bytes or their range.
async fn pack_answer(
    state: &HttpState,
    read: PackRead,
    headers: &HeaderMap,
    request_target: &str,
) -> Response {
    let response = match state
        .runtime
        .read_snapshot(ReadSnapshotRequest {
            stream_id: read.stream_id,
            snapshot_offset: read.snapshot_offset,
            now_ms: state.unix_time_ms(),
            read_index: None,
        })
        .await
    {
        Ok(response) => response,
        Err(err) => {
            return crate::read_error_or_leader_redirect_async(state, err, request_target).await;
        }
    };
    let Some(pack) = response
        .packs
        .iter()
        .find(|pack| pack.id == read.pack.as_str())
        .cloned()
    else {
        let mut headers = HeaderMap::new();
        insert_incarnation(&mut headers, response.incarnation);
        return error_answer(
            StatusCode::NOT_FOUND,
            ErrorCode::SnapshotNotFound,
            "the latest visible snapshot lists no such pack",
            headers,
        );
    };
    let total = pack.size();
    let (etag, mut response_headers) = match pack_head(&response, &read.pack, read.resource) {
        Ok(head) => head,
        Err(err) => {
            tracing::error!(error = %err, "a pack answer outside the protocol's range");
            return error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                ErrorCode::Internal,
                "pack answer outside the protocol's range",
            );
        }
    };
    let revalidated = if_none_match(headers, &etag);
    let range = if revalidated {
        None
    } else {
        ByteRange::parse(
            headers
                .iter()
                .map(|(name, value)| (name.as_str(), value.as_bytes())),
        )
        .and_then(|range| range.resolve(total))
    };
    let status = match range {
        None => StatusCode::OK,
        Some(ContentRange::Partial(_)) => StatusCode::PARTIAL_CONTENT,
        Some(ContentRange::Unsatisfied { .. }) => StatusCode::RANGE_NOT_SATISFIABLE,
    };
    // A `416` is no answer for the URL, so it carries no marker.
    if read.resource == PackResource::Immutable && status.is_success() {
        insert_static(&mut response_headers, names::STREAM_IMMUTABLE, "true");
    }
    if let Some(range) = range {
        range.render(|name, value| insert_header_str(&mut response_headers, name, value));
    }
    if let Some(ContentRange::Unsatisfied { .. }) = range {
        return error_answer(
            status,
            ErrorCode::RangeNotSatisfiable,
            "the range lies outside the pack",
            response_headers,
        );
    }
    if let Some(refused) =
        crate::read_precondition_failed(read.if_incarnation, response.incarnation)
    {
        return refused;
    }
    if revalidated {
        return uncompressed((StatusCode::NOT_MODIFIED, response_headers).into_response());
    }
    let (start, len) = match range {
        None => (0, total),
        Some(ContentRange::Partial(span)) => (span.first(), span.len()),
        Some(ContentRange::Unsatisfied { .. }) => (0, 0),
    };
    response_headers.insert(CONTENT_LENGTH, HeaderValue::from(len));
    if read.body == crate::SnapshotBody::Omitted {
        return uncompressed((status, response_headers).into_response());
    }
    let body = match pack.body {
        PackBody::Object(object) if len > 0 => {
            match crate::cold_snapshot::cold_snapshot_body(state, &read.budget, object, start, len)
                .await
            {
                Ok(body) => body,
                Err(response) => return response,
            }
        }
        PackBody::Object(_) => Body::empty(),
        PackBody::Inline(bytes) => {
            let slice = usize::try_from(start)
                .ok()
                .zip(usize::try_from(start.saturating_add(len)).ok())
                .and_then(|(start, end)| bytes.get(start..end));
            match slice {
                Some(slice) => Body::from(slice.to_vec()),
                None => {
                    tracing::error!(start, len, total, "a pack range outside its bytes");
                    return error_response(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        ErrorCode::Internal,
                        "pack range outside its bytes",
                    );
                }
            }
        }
    };
    uncompressed((status, response_headers, body).into_response())
}

/// A pack answer's `ETag` and headers before the range: `Content-Type`,
/// `Stream-Incarnation`, `Accept-Ranges` and the `ETag`, which depend on the
/// pack alone, and for [`PackResource::Snapshot`] the snapshot it read.
fn pack_head(
    response: &ReadSnapshotResponse,
    pack: &PackId,
    resource: PackResource,
) -> Result<(String, HeaderMap), HeaderError> {
    let incarnation = Incarnation::try_from(response.incarnation)?;
    let etag = pack_etag(incarnation, pack);
    let mut headers = HeaderMap::new();
    insert_default_response_headers(&mut headers);
    insert_content_type(&mut headers, OCTET_STREAM);
    insert_incarnation(&mut headers, response.incarnation);
    if resource == PackResource::Snapshot {
        let snapshot = snapshot_ref(response.snapshot_offset, &response.snapshot_digest)?;
        insert_header_str(
            &mut headers,
            names::STREAM_SNAPSHOT_OFFSET,
            &snapshot.offset.to_string(),
        );
        insert_header_str(
            &mut headers,
            names::STREAM_SNAPSHOT_DIGEST,
            &snapshot.digest.to_string(),
        );
    }
    if let Ok(value) = HeaderValue::from_str(&etag) {
        headers.insert(ETAG, value);
    }
    insert_static(&mut headers, names::ACCEPT_RANGES, ACCEPT_RANGES_BYTES);
    Ok((etag, headers))
}

#[cfg(test)]
mod tests {
    use super::pack_id_of;
    use super::part_staged_ms;

    #[test]
    fn a_pack_id_fits_the_protocol_and_a_part_carries_its_time() {
        let stream = ursula_shard::BucketStreamId::new("b", "s");
        let first = ursula_runtime::new_snapshot_pack_path(&stream, 1, 7);
        let second = ursula_runtime::new_snapshot_pack_path(&stream, 1, 7);
        let first_id = pack_id_of(&first);
        ursula_headers::PackId::new(first_id.clone())
            .expect("physical names yield protocol-sized ids");
        assert_ne!(
            first_id,
            pack_id_of(&second),
            "independent attempts have independent logical ids"
        );
        let id = format!("{:032x}-{:016x}.part", 1_700_000_000_123_456_789_u128, 7);
        assert_eq!(part_staged_ms(&id), Some(1_700_000_000_123));
        assert_eq!(part_staged_ms("short"), None);
    }
}
