//! Typed HTTP headers of the Ursula protocol, of the release line
//! [`PROTOCOL_LINE`] (`Ursula-Protocol`).
//!
//! The server renders its headers with this crate and its clients (the
//! gateway, `clients/sqlite-vfs`) parse them with it, so the two sides share
//! one implementation and cannot drift. It covers:
//!
//! - the write-key headers of a producer request and every typed answer to
//!   it (extensions Section 5);
//! - HEAD metadata: the server's identity (`Ursula-Protocol`,
//!   `Ursula-Cluster-Id`), sent on every HEAD answer, `404` included, and a
//!   stream's metadata (`Stream-Incarnation`, `Stream-Next-Offset`,
//!   `Stream-Retained-Offset`, `Stream-Closed`, the latest snapshot, the
//!   request and snapshot limits, and what the current history inherited
//!   after a history event) (Sections 2.4 and 10);
//! - snapshot headers: the answers of a snapshot read and a snapshot publish,
//!   and a snapshot uploaded in parts, with the grammar of the commit body
//!   (Section 2.2);
//! - packed snapshots: the pack batch, its answers, the packed commit, the
//!   trailer that lists an index's packs, and the immutable pack resource
//!   (Section 2.6);
//! - byte ranges on a snapshot read: the one `Range` it honors and the
//!   `Content-Range` of its `206` or `416` (Section 2.5);
//! - the typed `413`, which names the limit it applied, and the `429` of a
//!   stream that holds as many staged snapshot parts as it may (Sections
//!   2.2 and 10);
//! - the routing answers a node sends before it reads the body (Section
//!   5.7), and the liveness route the gateway probes;
//! - the `412` of the incarnation precondition, the `409` of a closed
//!   stream, and the `409` of a `Stream-Seq` conflict, which echoes the
//!   stream's last one;
//! - the JSON body of every error answer,
//!   `{"error":{"code":"<code>","message":"<detail>"}}`, with its stable
//!   code (Section 11);
//! - what an answer says about a write: [`classify`] reads every write
//!   answer of the node and the gateway as one [`WriteOutcome`], and, with
//!   the `test-support` feature, `write_outcome::inventory` lists them;
//! - immutable reads: the path of a chunk or a snapshot of one incarnation,
//!   the headers of their answers with the `Stream-Immutable` marker, and the
//!   deployment's `Stream-Read-Origin` hint (Section 4).
//!
//! Not yet typed: the `400` of a `Producer-Digest` mismatch and the answer
//! of a retention request (`Stream-Retained-Offset`).
//!
//! Every value is valid by construction: the value types check their range
//! when built, and the structs whose fields constrain each other keep them
//! private behind checked constructors. So every value renders headers that
//! parse back to it, and rendering cannot fail. Every rendered value is
//! visible ASCII, with inner spaces or tabs only in `Producer-Id`.
//!
//! Field syntax is strict. Offsets ([`Offset`]) are `u64` rendered as 20
//! zero-padded decimal digits and parsed only in that form. Tokens
//! ([`Incarnation`]), limits, counts and every integer of an answer are
//! canonical decimal: no sign, no inner whitespace, no leading zero. Only a
//! request's `Producer-Epoch` and `Producer-Seq`, which base-protocol
//! clients choose, may carry leading zeros. Digests are 64 lowercase hex
//! digits. Flags are exactly `true`.
//!
//! The crate uses the standard library only, so a standalone client
//! workspace can depend on it by path. Headers come in as `(name, value)`
//! pairs, with names compared case-insensitively and values as raw bytes,
//! which is what every HTTP library's header map iterates as. They go out
//! through a callback that receives a lowercase name and a value.
//!
//! Module map:
//!
//! - [`names`]: the lowercase header names.
//! - [`value`]: field syntax and the value types: [`Offset`],
//!   [`Incarnation`], [`Epoch`], [`Seq`], [`ProducerId`], [`StreamSeq`],
//!   [`BodyDigest`] and [`SnapshotDigest`].
//! - [`request`]: [`ProducerRequestHeaders`], the key, digest and
//!   [`IncarnationPrecondition`] a write carries.
//! - [`answer`]: [`ProducerAnswer`], every typed answer to a producer write.
//! - [`head`]: [`ServerIdentity`] on every HEAD and [`StreamHead`] on a
//!   stream's successful HEAD.
//! - [`snapshot`]: [`SnapshotRead`], [`SnapshotPublishAnswer`], and the parts
//!   upload: [`PartStaged`], [`PartsCommit`] and [`PartsManifest`].
//! - [`packs`]: [`PackId`], [`PackBatchKey`], [`PackBatchManifest`],
//!   [`PacksStaged`], [`PackBatchConsumed`], [`PackedCommit`],
//!   [`IndexManifest`], [`PackTrailer`] and [`ImmutablePack`].
//! - [`immutable`]: [`ImmutableResource`], the path of a chunk or a snapshot
//!   of one incarnation, [`ChunkRead`] and [`ImmutableSnapshotRead`], their
//!   answers, and [`ReadOrigin`], the read-origin hint.
//! - [`range`]: [`ByteRange`], the range a snapshot read honors, and
//!   [`ContentRange`], its answer.
//! - [`limit`]: [`MAX_REQUEST_BYTES`], the protocol's request limit,
//!   [`MAX_SNAPSHOT_BYTES`], a node's snapshot limit,
//!   [`answer_allowance`], the time a node's answer may take for the bytes
//!   it stores first, at [`STORE_FLOOR_BYTES_PER_SECOND`],
//!   [`MAX_PACKED_SNAPSHOT_BYTES`] and [`MAX_INLINE_PACKED_SNAPSHOT_BYTES`],
//!   its packed-snapshot limit with and without a cold store,
//!   [`MAX_PENDING_PACKS`], its pending-pack count bound,
//!   [`SizeLimit`], the limit a `413` applied, [`PendingPacksLimit`], the
//!   pending-pack bound a `413` of a batch applied,
//!   [`StagedPartsLimit`], the staged-parts limit a `429` applied, and
//!   [`lowered_request_limit`], the request limit an intermediary forwards.
//! - [`routing`]: [`RoutingAnswer`], the `307` or `503` of a node that does
//!   not lead the stream's group, and [`routing::LIVENESS_PATH`], the node
//!   route the gateway probes.
//! - [`refusal`]: [`IncarnationMismatch`] (`412`) and
//!   [`StreamClosedConflict`] and [`StreamSeqConflict`] (`409`).
//! - [`error_body`]: [`ErrorBody`], the body of every error answer, and its
//!   [`ErrorCode`].
//! - [`write_outcome`]: [`classify`] and [`WriteOutcome`], what an answer
//!   says about a write, with the inventory of every write answer (as data
//!   with the `test-support` feature).
//! - [`error`]: the one error, [`HeaderError`].

pub mod answer;
pub mod error;
pub mod error_body;
pub mod head;
pub mod immutable;
pub mod limit;
pub mod names;
pub mod packs;
pub mod range;
pub mod refusal;
pub mod request;
pub mod routing;
pub mod snapshot;
pub mod value;
pub mod write_outcome;

mod fields;

#[cfg(test)]
mod proptests;

pub use answer::ClosedBy;
pub use answer::ClosedEpoch;
pub use answer::CurrentEpoch;
pub use answer::Delivery;
pub use answer::EpochClosure;
pub use answer::Outcome;
pub use answer::ProducerAnswer;
pub use answer::Receipt;
pub use error::HeaderError;
pub use error_body::ErrorBody;
pub use error_body::ErrorCode;
pub use head::CLUSTER_ID_MAX_BYTES;
pub use head::ClusterId;
pub use head::Inherited;
pub use head::PROTOCOL_LINE;
pub use head::ReleaseLine;
pub use head::ServerIdentity;
pub use head::StreamHead;
pub use immutable::ChunkMark;
pub use immutable::ChunkRead;
pub use immutable::ImmutableResource;
pub use immutable::ImmutableSnapshotRead;
pub use immutable::OriginScheme;
pub use immutable::ReadOrigin;
pub use immutable::ResourceKind;
pub use limit::MAX_INLINE_PACKED_SNAPSHOT_BYTES;
pub use limit::MAX_PACKED_SNAPSHOT_BYTES;
pub use limit::MAX_PENDING_PACKS;
pub use limit::MAX_REQUEST_BYTES;
pub use limit::MAX_SNAPSHOT_BYTES;
pub use limit::PendingPacksLimit;
pub use limit::STORE_FLOOR_BYTES_PER_SECOND;
pub use limit::SizeLimit;
pub use limit::StagedPartsLimit;
pub use limit::answer_allowance;
pub use limit::lowered_request_limit;
pub use packs::CONSUMED_BATCH_RING;
pub use packs::ImmutablePack;
pub use packs::IndexManifest;
pub use packs::MAX_PACK_RELEASE_BYTES;
pub use packs::MAX_PACK_TRAILER_BYTES;
pub use packs::MAX_SNAPSHOT_PACKS;
pub use packs::PACK_BATCH_FLOOR_MARGIN_MS;
pub use packs::PACK_ID_MAX_BYTES;
pub use packs::PACK_TRAILER_FIXED_BYTES;
pub use packs::PENDING_PACK_TTL_MS;
pub use packs::PackBatchConsumed;
pub use packs::PackBatchKey;
pub use packs::PackBatchManifest;
pub use packs::PackCount;
pub use packs::PackId;
pub use packs::PackRelease;
pub use packs::PackTrailer;
pub use packs::PackedCommit;
pub use packs::PacksReleased;
pub use packs::PacksStaged;
pub use packs::SNAPSHOT_RELEASE_GRACE_MS;
pub use packs::TrailerEnd;
pub use range::ACCEPT_RANGES_BYTES;
pub use range::ByteRange;
pub use range::ByteSpan;
pub use range::ContentRange;
pub use refusal::IncarnationMismatch;
pub use refusal::StreamClosedConflict;
pub use refusal::StreamSeqConflict;
pub use request::IncarnationPrecondition;
pub use request::ProducerRequestHeaders;
pub use request::ProducerWrite;
pub use routing::NodeId;
pub use routing::RaftGroup;
pub use routing::RaftTerm;
pub use routing::RoutingAnswer;
pub use snapshot::MAX_MANIFEST_BYTES;
pub use snapshot::MAX_SNAPSHOT_PARTS;
pub use snapshot::PART_ID_MAX_BYTES;
pub use snapshot::PartCount;
pub use snapshot::PartId;
pub use snapshot::PartStaged;
pub use snapshot::PartsCommit;
pub use snapshot::PartsManifest;
pub use snapshot::SnapshotPublishAnswer;
pub use snapshot::SnapshotRead;
pub use snapshot::SnapshotRef;
pub use value::BodyDigest;
pub use value::Epoch;
pub use value::Incarnation;
pub use value::MAX_INCARNATION;
pub use value::MAX_PRODUCER_INTEGER;
pub use value::OFFSET_WIDTH;
pub use value::Offset;
pub use value::PRODUCER_ID_MAX_BYTES;
pub use value::ProducerId;
pub use value::STREAM_SEQ_MAX_BYTES;
pub use value::Seq;
pub use value::SnapshotDigest;
pub use value::StreamSeq;
pub use write_outcome::WriteKind;
pub use write_outcome::WriteOutcome;
pub use write_outcome::classify;
