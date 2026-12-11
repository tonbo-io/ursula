//! Per-core actor runtime for Ursula.
//!
//! Module map:
//!
//! - [`cold_store`]: opendal-backed cold tier handle and object path helpers.
//! - [`cold_index`]: cold-index pages (binary format, stores, cache), their
//!   writes with the clip rule and rollback, and leader-side page repair.
//! - [`cold_references`]: the cold objects a stream snapshot references and
//!   whether a cold store holds them, checked before a backup restore.
//! - [`cold_refs`]: value types of the shared pack-reference compaction driver
//!   (F2), the cold orphan sweep (F14h) and the external-locator offload
//!   (F5), and object-name age parsing.
//! - [`cold_uploads`]: the leadership a cold upload is fenced to (F14j), the
//!   one value its proposals reach that fence through, and the object a
//!   command names as new.
//! - [`cold_worker`]: background flush, compaction, GC, page-repair,
//!   orphan-sweep and external-locator offload loops.
//! - [`request`]: HTTP/gRPC request and response value types for each engine op.
//! - [`command`]: [`GroupSnapshot`] and the `From` conversions from request
//!   values into the canonical [`ursula_stream::StreamCommand`], the command
//!   a data group's Raft entry carries.
//! - [`error`]: runtime-level error type [`RuntimeError`].
//! - [`engine`]: the `GroupEngine` trait, factory, metrics, and the boxed-future
//!   type aliases that form the replaceable per-group engine boundary, its
//!   serializable error [`GroupEngineError`] with its one classification, plus
//!   the in-memory implementation under [`engine::in_memory`].
//! - [`runtime`]: `ShardRuntime`, `RuntimeConfig`, and per-core worker spawn.
//! - [`core_worker`]: single-thread actor that owns groups for one core.
//! - [`group_actor`]: per-group mailbox actor running inside a core worker.
//! - [`ops`]: declarative manifest of the uniform runtime operations; expands
//!   into the per-operation actor and client plumbing.
//! - [`metrics`]: runtime metrics shared across cores; lock-free counters.
//! - [`node_fence`]: the node fence, whose disk lease and predecessor wait
//!   decide whether this process takes part in Raft and writes objects.
//! - [`read_index`]: the per-group ReadIndex barrier that linearizes reads
//!   before they are queued to the group actor (D10).
//! - [`tidy_worker`]: leader-side tidy driver (bounded-state F0): the
//!   group sweep and `TidyStream`.
//! - [`expiry_sweep`]: the leader's background group sweep through the
//!   dedicated `Sweep` command, which removes expired streams (F0, #669)
//!   and folds the end records each replica's retirement clock finds due
//!   (F20).
//! - [`key_holds`]: in-memory holds on object keys, which a deleter that
//!   lists the store leaves alone, with a drop behaviour per set.
//! - `wire_samples` (tests and `test-support` only): one sample of every
//!   replicated command, write response, forwarded read response and a
//!   fully populated backup snapshot, for the MessagePack fixtures.
//! - `snapshot_harness` (madsim, tests and `test-support` only): a faulty
//!   in-memory snapshot store, a store wrapper with named gates, and the
//!   checkers of the snapshot ownership invariants I1 to I5 (#687).
//! - `split_mix` (madsim, tests and `test-support` only): the seeded
//!   generator of the snapshot store harness and of the cold object nonces
//!   under madsim.

mod admission;
pub mod cold_index;
mod cold_references;
mod cold_refs;
mod cold_store;
pub mod cold_uploads;
pub mod cold_worker;
mod command;
mod core_worker;
mod engine;

mod error;
pub mod expiry_sweep;
pub mod format_marker;
mod group_actor;
pub mod key_holds;
mod metrics;
pub mod node_fence;
mod ops;
mod read_index;
mod request;
mod retention_gc;
mod rt;
mod runtime;
mod s3_sse;
mod snapshot_store;
#[cfg(any(madsim, test, feature = "test-support"))]
mod split_mix;
pub mod tidy_worker;
mod trace;
#[cfg(any(test, feature = "test-support"))]
pub mod wire_samples;

pub use admission::RaftUncommittedAdmission;
pub use cold_index::ColdIndexPage;
pub use cold_index::ColdIndexPageCache;
pub use cold_index::ColdIndexPageKey;
pub use cold_index::ColdIndexPageStore;
pub use cold_index::ColdIndexRepairInput;
pub use cold_index::ColdIndexRepairReport;
pub use cold_index::ColdStoreColdIndexPageStore;
pub use cold_index::InMemoryColdIndexPageStore;
pub use cold_index::RepairColdIndexRequest;
pub use cold_index::RepairColdIndexResponse;
pub use cold_index::clipped_entries;
pub use cold_index::cold_index_generation_dir;
pub use cold_index::cold_index_prefix;
pub use cold_index::load_cold_chunks_from_pages;
pub use cold_index::repair_cold_index_streams;
pub use cold_index::replace_cold_chunk_index_pages_with_rollback_in_generation;
pub use cold_index::rollback_cold_index_pages;
pub use cold_index::select_cold_chunk_compaction;
pub use cold_index::write_cold_chunk_index_pages_in_generation;
pub use cold_index::write_cold_chunk_index_pages_with_rollback_in_generation;
pub use cold_index::write_proven_external_index_pages;
pub use cold_references::ColdReferenceError;
pub use cold_references::ColdReferenceReport;
pub use cold_references::check_cold_references;
pub use cold_refs::ColdOrphanSweepPlan;
pub use cold_refs::ColdOrphanSweepReport;
pub use cold_refs::ColdOrphanSweepRequest;
pub use cold_refs::ColdOrphanSweepStream;
pub use cold_refs::OffloadColdRefsRequest;
pub use cold_refs::OffloadColdRefsResponse;
pub use cold_refs::OffloadStreamColdRefsResponse;
pub use cold_refs::SharedRefCompactionConfig;
pub use cold_refs::SharedRefCompactionReport;
pub use cold_refs::cold_object_written_unix_ms;
pub use cold_store::COLD_OBJECT_WRITE_CONCURRENCY;
pub use cold_store::COLD_OBJECT_WRITE_PART_BYTES;
pub use cold_store::ColdObjectWriter;
pub use cold_store::ColdReadCacheParams;
pub use cold_store::ColdStore;
pub use cold_store::ColdStoreEvent;
pub use cold_store::ColdStoreFault;
pub use cold_store::ColdStoreFaultContext;
pub use cold_store::ColdStoreFaultEffect;
pub use cold_store::ColdStoreHandle;
pub use cold_store::ColdStoreInfo;
pub use cold_store::ColdStoreOperation;
pub use cold_store::cold_bucket_prefix;
pub use cold_store::cold_chunk_dir;
pub use cold_store::cold_external_dir;
pub use cold_store::cold_pack_dir;
pub use cold_store::is_cold_pack_file_name;
pub use cold_store::is_snapshot_part_id;
pub use cold_store::is_snapshot_part_object_name;
pub use cold_store::new_cold_chunk_path_in_generation;
pub use cold_store::new_cold_pack_path;
pub use cold_store::new_external_payload_path;
pub use cold_store::new_snapshot_pack_path;
pub use cold_store::new_snapshot_part_id;
pub use cold_store::snapshot_part_dir;
pub use cold_store::snapshot_part_object_incarnation;
pub use cold_store::snapshot_part_owner_prefix;
pub use cold_store::snapshot_part_path;
pub use cold_store::snapshot_part_stream_prefix;
pub use cold_uploads::CommittedLeader;
pub use cold_uploads::ProposedUpload;
pub use cold_uploads::UploadFence;
pub use cold_uploads::upload_not_leading;
pub use cold_uploads::uploaded_objects;
pub use cold_worker::spawn_cold_compaction_worker_if_configured;
pub use cold_worker::spawn_cold_flush_worker_if_configured;
pub use cold_worker::spawn_cold_gc_worker_if_configured;
pub use cold_worker::spawn_cold_index_repair_worker;
pub use cold_worker::spawn_cold_orphan_sweep_worker;
pub use cold_worker::spawn_cold_ref_offload_worker;
pub use command::GroupSnapshot;
pub use engine::AnswerProblem;
pub use engine::ApplyStopKind;
pub use engine::ColdOperation;
pub use engine::EngineOperation;
pub use engine::ForwardFailure;
pub use engine::ForwardedRpc;
pub use engine::GroupAckColdGcFuture;
pub use engine::GroupAdvanceRetentionFuture;
pub use engine::GroupAppendBatchFuture;
pub use engine::GroupAppendFuture;
pub use engine::GroupBootstrapStreamFuture;
pub use engine::GroupBucketUsage;
pub use engine::GroupBucketUsageFuture;
pub use engine::GroupCloseStreamFuture;
pub use engine::GroupColdHotBacklogFuture;
pub use engine::GroupCompactColdFuture;
pub use engine::GroupCreateStreamFuture;
pub use engine::GroupDeferColdGcFuture;
pub use engine::GroupDeleteStreamFuture;
pub use engine::GroupEngine;
pub use engine::GroupEngineCreateFuture;
pub use engine::GroupEngineError;
pub use engine::GroupEngineFactory;
pub use engine::GroupEngineMetrics;
pub use engine::GroupFlushColdFuture;
pub use engine::GroupHeadStreamFuture;
pub use engine::GroupImportGroupStateFuture;
pub use engine::GroupInfraError;
pub use engine::GroupInlineSnapshotPartUsageFuture;
pub use engine::GroupInstallSnapshotFuture;
pub use engine::GroupLeaderReadFuture;
pub use engine::GroupOffloadColdRefsFuture;
pub use engine::GroupOpenLiveReadFuture;
pub use engine::GroupPlanColdFlushFuture;
pub use engine::GroupPlanColdGcFuture;
pub use engine::GroupPlanColdOrphanSweepFuture;
pub use engine::GroupPlanNextColdFlushBatchFuture;
pub use engine::GroupPlanSharedRefCompactionFuture;
pub use engine::GroupPublishSnapshotFuture;
pub use engine::GroupPurgeBucketFuture;
pub use engine::GroupReadInlineSnapshotPartsFuture;
pub use engine::GroupReadRoute;
pub use engine::GroupReadSnapshotFuture;
pub use engine::GroupReadStreamFuture;
pub use engine::GroupReadStreamPartsFuture;
pub use engine::GroupReleasePendingPacksFuture;
pub use engine::GroupRemoveInlineSnapshotPartsFuture;
pub use engine::GroupRepairColdIndexFuture;
pub use engine::GroupRouteHeadStreamFuture;
pub use engine::GroupRouteReadStreamFuture;
pub use engine::GroupRouteWriteFuture;
pub use engine::GroupShutdownFuture;
pub use engine::GroupSnapshotError;
pub use engine::GroupSnapshotFuture;
pub use engine::GroupStageInlineSnapshotPartFuture;
pub use engine::GroupStagePacksFuture;
pub use engine::GroupStateGaugesFuture;
pub use engine::GroupStreamUsageFuture;
pub use engine::GroupTidyStreamFuture;
pub use engine::GroupTidyStreamsFuture;
pub use engine::GroupTouchStreamAccessFuture;
pub use engine::GroupWriteResponse;
pub use engine::HistoryPublisher;
pub use engine::HistoryWatch;
pub use engine::KnownLeader;
pub use engine::LeadershipReason;
pub use engine::LeadershipRefusal;
pub use engine::LogPosition;
pub use engine::MembershipInitRefusal;
pub use engine::Proposal;
pub use engine::ResponseKind;
pub use engine::SnapshotObjectCheck;
pub use engine::SnapshotStoreOperation;
pub use engine::StreamRefusal;
pub use engine::UnproposableCommand;
pub use engine::WalOpenFailureKind;
pub use engine::WriteEffect;
pub use engine::cold_store_failure;
#[cfg(any(test, feature = "test-support"))]
pub use engine::group_engine_error_samples;
pub use engine::in_memory::InMemoryGroupEngine;
pub use engine::in_memory::InMemoryGroupEngineFactory;
pub use engine::in_memory::next_repair_cursor;
pub use engine::in_memory::repair_cold_index_response;
pub use error::ErrorChain;
pub use error::ErrorStatus;
pub use error::RuntimeError;
pub use key_holds::DropPolicy;
pub use key_holds::Keep;
pub use key_holds::KeyHold;
pub use key_holds::KeyHolds;
pub use key_holds::Release;
pub use metrics::RaftDeletedDataSample;
pub use metrics::RaftLogPressureSample;
pub use metrics::RuntimeMailboxSnapshot;
pub use metrics::RuntimeMetrics;
pub use metrics::RuntimeMetricsSnapshot;
pub use metrics::SnapshotGcSample;
pub use node_fence::NodeFence;
pub use read_index::LinearizableReadBarrier;
pub use read_index::ReadIndexFuture;
pub use request::AckColdGcResponse;
pub use request::AdvanceRetentionRequest;
pub use request::AdvanceRetentionResponse;
pub use request::AppendExternalRequest;
pub use request::AppendRequest;
pub use request::AppendResponse;
pub use request::BootstrapStreamRequest;
pub use request::BootstrapStreamResponse;
pub use request::BootstrapUpdate;
pub use request::CloseStreamRequest;
pub use request::CloseStreamResponse;
pub use request::ColdHotBacklog;
pub use request::ColdSnapshotBody;
pub use request::ColdWriteAdmission;
pub use request::CompactColdRequest;
pub use request::CompactColdResponse;
pub use request::CreateStreamExternalRequest;
pub use request::CreateStreamRequest;
pub use request::CreateStreamResponse;
pub use request::DeferColdGcResponse;
pub use request::DeleteStreamRequest;
pub use request::DeleteStreamResponse;
pub use request::EarlyAnswerQuery;
pub use request::ExpireInlineSnapshotPartsResponse;
pub use request::ExpirePendingPacksResponse;
pub use request::FlushColdRequest;
pub use request::FlushColdResponse;
pub use request::FollowerRead;
pub use request::GroupReadStreamBody;
pub use request::GroupReadStreamParts;
pub use request::HeadStreamRequest;
pub use request::HeadStreamResponse;
pub use request::ImportGroupStateRequest;
pub use request::ImportGroupStateResponse;
pub use request::LiveReadOwner;
pub use request::NewHistoryResponse;
pub use request::PackedPublishRequest;
pub use request::PlanColdFlushRequest;
pub use request::PlanGroupColdFlushRequest;
pub use request::ProducerEarlyAnswerRequest;
pub use request::PublishSnapshotRequest;
pub use request::PublishSnapshotResponse;
pub use request::PurgeBucketRequest;
pub use request::PurgeBucketResponse;
pub use request::ReadEnd;
pub use request::ReadInlineSnapshotPartsRequest;
pub use request::ReadSnapshotRequest;
pub use request::ReadSnapshotResponse;
pub use request::ReadStreamRequest;
pub use request::ReadStreamResponse;
pub use request::ReleasePendingPacksRequest;
pub use request::ReleasePendingPacksResponse;
pub use request::RemoveInlineSnapshotPartsRequest;
pub use request::RemoveInlineSnapshotPartsResponse;
pub use request::RouteWriteRequest;
pub use request::RoutedWrite;
pub use request::StageInlineSnapshotPartRequest;
pub use request::StageInlineSnapshotPartResponse;
pub use request::StagePacksRequest;
pub use request::StagePacksResponse;
pub use request::SweepResponse;
pub use request::TidyStreamResponse;
pub use request::TidyStreamsPass;
pub use request::TidyStreamsRequest;
pub use request::TidyStreamsResponse;
pub use request::TouchStreamAccessResponse;
pub use request::WriteHotBacklog;
pub use request::WriteRoute;
pub use request::immutable_read;
pub use retention_gc::RetentionGcReport;
pub use retention_gc::RetentionGcTarget;
pub use retention_gc::RetentionGcTracker;
#[expect(
    deprecated,
    reason = "the 0.11 API keeps collect_retained_cold_objects until the next minor"
)]
pub use retention_gc::collect_retained_cold_objects;
pub use retention_gc::collect_retained_cold_objects_with_metrics;
pub use runtime::COLD_ORPHAN_SWEEP_GRACE_MS;
pub use runtime::COLD_ORPHAN_SWEEP_MAX_PACKS_PER_DIR;
pub use runtime::COLD_ORPHAN_SWEEP_MAX_PARTS_PER_DIR;
pub use runtime::ColdIndexRepairStep;
pub use runtime::EXCLUSIVE_FLUSH_MIN_BYTES;
pub use runtime::GroupPurge;
pub use runtime::PurgeBucketReport;
pub use runtime::RuntimeConfig;
pub use runtime::RuntimeThreading;
pub use runtime::ShardRuntime;
pub use runtime::StreamUsageGroups;
pub use runtime::SweptPart;
pub use runtime::SweptPartsObserver;
pub use runtime::unix_time_ms;
pub use snapshot_store::FencedSnapshotStore;
pub use snapshot_store::InlineSnapshotStore;
pub use snapshot_store::NodeListing;
pub use snapshot_store::NodeObject;
pub use snapshot_store::NotOwned;
pub use snapshot_store::OwnListing;
pub use snapshot_store::OwnedKey;
pub use snapshot_store::OwnedKeyError;
pub use snapshot_store::OwnedKeyProblem;
pub use snapshot_store::OwnedLocation;
pub use snapshot_store::OwnedNamespace;
pub use snapshot_store::OwnedObject;
pub use snapshot_store::OwnedPointer;
#[cfg(not(madsim))]
pub use snapshot_store::S3SnapshotStore;
pub use snapshot_store::SharedSnapshotStore;
pub use snapshot_store::SnapshotBackend;
pub use snapshot_store::SnapshotBytesIterator;
pub use snapshot_store::SnapshotCompression;
pub use snapshot_store::SnapshotLocation;
pub use snapshot_store::SnapshotLocationKind;
pub use snapshot_store::SnapshotOwner;
pub use snapshot_store::SnapshotPointer;
pub use snapshot_store::SnapshotPrefix;
pub use snapshot_store::SnapshotStore;
pub use snapshot_store::SnapshotStoreConfigProblem;
pub use snapshot_store::SnapshotStoreError;
pub use snapshot_store::SnapshotStoreFuture;
pub use snapshot_store::StagedObject;
pub use snapshot_store::StagedSnapshot;
pub use snapshot_store::StoredSnapshot;
pub use snapshot_store::decode_snapshot_envelope;
pub use snapshot_store::default_snapshot_store;
pub use snapshot_store::encode_binary_envelope;
#[cfg(any(madsim, test, feature = "test-support"))]
pub use snapshot_store::harness as snapshot_harness;
pub use snapshot_store::resolved_snapshot_backend;
pub use snapshot_store::snapshot_store_from_config;
pub use ursula_config::config::ColdConfig;
pub use ursula_stream::BACKUP_FORMAT_VERSION;
pub use ursula_stream::BackupDigest;
pub use ursula_stream::COMMITTED_WRITE_UNIT_BYTES;
pub use ursula_stream::ClosedBy;
pub use ursula_stream::ClosedEpoch;
pub use ursula_stream::ColdChunkRef;
pub use ursula_stream::ColdFlushCandidate;
pub use ursula_stream::ColdFlushPressure;
pub use ursula_stream::ColdGcEntry;
pub use ursula_stream::ColdGcPlanEntry;
pub use ursula_stream::ColdGcTarget;
pub use ursula_stream::ExternalPayloadRef;
pub use ursula_stream::FORMAT_EPOCH;
pub use ursula_stream::GroupStateGauges;
pub use ursula_stream::HistoryEvent;
pub use ursula_stream::HistoryLeader;
pub use ursula_stream::InheritedReport;
pub use ursula_stream::ProducerAck;
pub use ursula_stream::ProducerDelivery;
pub use ursula_stream::ProducerEarlyAnswer;
pub use ursula_stream::ProducerRefusal;
pub use ursula_stream::ProducerRequest;
pub use ursula_stream::SnapshotDigest;
pub use ursula_stream::StreamErrorCode;
pub use ursula_stream::StreamErrorContext;
pub use ursula_stream::StreamSnapshot;
pub use ursula_stream::WriteReceipt;
pub use ursula_stream::draw_history_id;
pub use ursula_stream::incarnation_token;
pub use ursula_stream::validate_bucket_id;

#[cfg(test)]
mod cold_drivers_tests;
#[cfg(all(test, not(madsim)))]
mod cold_gc_hygiene_tests;
#[cfg(test)]
mod cold_page_repair_tests;
#[cfg(all(test, not(madsim)))]
mod cold_upload_fence_tests;
#[cfg(test)]
mod external_offload_tests;
#[cfg(test)]
mod incarnation_gc_tests;
#[cfg(all(test, not(madsim)))]
mod snapshot_pack_gc_tests;
#[cfg(test)]
mod stream_usage_groups_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod tidy_driver_tests;

pub use metrics::WalJournalSample;
pub use metrics::WalMemorySample;
pub use metrics::WalReadSample;
pub use metrics::WalStorageSample;
