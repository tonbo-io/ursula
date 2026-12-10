use std::collections::HashSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::Notify;
use tokio::sync::Semaphore;
use tokio::sync::oneshot;
use ursula_shard::BucketStreamId;
use ursula_shard::CoreId;
use ursula_shard::RaftGroupId;
use ursula_shard::ShardId;
use ursula_shard::ShardPlacement;
use ursula_stream::ExternalPayloadRef;
use ursula_stream::ObjectPayloadRef;
use ursula_stream::StreamCommand;
use ursula_stream::StreamReadColdIndexSegment;
use ursula_stream::StreamReadPlan;
use ursula_stream::StreamReadSegment;
use ursula_stream::StreamSnapshot;
use ursula_stream::StreamStateMachine;

use super::*;
use crate::ColdReadCacheParams;
use crate::cold_store::ColdStoreEvent;
use crate::cold_store::DEFAULT_CONTENT_TYPE;
use crate::core_worker::CoreWorker;
use crate::core_worker::ReadWatcher;
use crate::core_worker::ReadWatchers;
use crate::error::ErrorStatus;
use crate::metrics::RuntimeMetricsInner;

/// C7/F14g: the incarnation generation a stream's chunks and pages live
/// under (its `created_at_ms`), read from the group's snapshot. `0` when
/// the stream does not exist.
pub(crate) async fn live_cold_generation(
    runtime: &ShardRuntime,
    stream_id: &BucketStreamId,
) -> u64 {
    let group = runtime.locate(stream_id).raft_group_id;
    runtime
        .snapshot_group(group)
        .await
        .expect("snapshot group")
        .stream_snapshot
        .streams
        .into_iter()
        .find(|entry| entry.metadata.stream_id == *stream_id)
        .map_or(0, |entry| entry.cold_index_generation)
}

fn runtime(core_count: usize, group_count: usize) -> ShardRuntime {
    ShardRuntime::spawn(test_config(core_count, group_count, 128)).expect("spawn runtime")
}

/// The shared hosted-tokio test config; only the knobs that vary across
/// tests are parameters.
fn test_config(
    core_count: usize,
    raft_group_count: usize,
    mailbox_capacity: usize,
) -> RuntimeConfig {
    RuntimeConfig {
        cpu_affinity: None,
        core_count,
        raft_group_count,
        mailbox_capacity,
        threading: RuntimeThreading::HostedTokio,
        cold_max_hot_bytes_per_group: None,
        raft_max_uncommitted_bytes_per_group: None,
        live_read_max_waiters_per_core: Some(65_536),
    }
}

async fn append_bytes(runtime: &ShardRuntime, stream: &BucketStreamId, payload: &[u8]) {
    runtime
        .append(AppendRequest::from_bytes(stream.clone(), payload.to_vec()))
        .await
        .expect("append");
}

/// The applied appends of the stream's version (F9), as its group's
/// snapshot carries them.
async fn applied_appends(runtime: &ShardRuntime, stream: &BucketStreamId) -> u64 {
    let snapshot = runtime
        .snapshot_group(runtime.locate(stream).raft_group_id)
        .await
        .expect("snapshot group");
    snapshot
        .stream_snapshot
        .streams
        .iter()
        .zip(&snapshot.usage.streams)
        .find(|(entry, _)| &entry.metadata.stream_id == stream)
        .map_or(0, |(_, usage)| usage.counters.appends)
}

fn memory_cold_store() -> ColdStore {
    ColdStore::memory().expect("memory cold store")
}

fn read_req(stream_id: BucketStreamId, offset: u64, max_len: usize) -> ReadStreamRequest {
    ReadStreamRequest {
        stream_id,
        offset,
        max_len,
        now_ms: 0,
        leader_only: false,
        read_index: None,
        follower: FollowerRead::Prefix,
    }
}

fn spawn_with_cold_store(config: RuntimeConfig, cold_store: Arc<ColdStore>) -> ShardRuntime {
    ShardRuntime::spawn_with_engine_factory_and_cold_store(
        config,
        InMemoryGroupEngineFactory::with_cold_store(Some(cold_store.clone())),
        Some(cold_store),
    )
    .expect("spawn runtime")
}

fn spawn_in_memory(config: RuntimeConfig) -> ShardRuntime {
    ShardRuntime::spawn_with_engine_factory(config, InMemoryGroupEngineFactory::default())
        .expect("spawn runtime")
}

fn stream_on_group(runtime: &ShardRuntime, group_id: RaftGroupId, prefix: &str) -> BucketStreamId {
    stream_in_bucket_on_group(runtime, group_id, "benchcmp", prefix)
}

fn stream_in_bucket_on_group(
    runtime: &ShardRuntime,
    group_id: RaftGroupId,
    bucket_id: &str,
    prefix: &str,
) -> BucketStreamId {
    for index in 0..10_000 {
        let stream = BucketStreamId::new(bucket_id, format!("{prefix}-{index}"));
        if runtime.locate(&stream).raft_group_id == group_id {
            return stream;
        }
    }
    panic!("could not find stream for group {}", group_id.0);
}

async fn create_stream(runtime: &ShardRuntime, stream: &BucketStreamId) -> CreateStreamResponse {
    runtime
        .create_stream(CreateStreamRequest::new(
            stream.clone(),
            DEFAULT_CONTENT_TYPE,
        ))
        .await
        .expect("create stream")
}

fn producer(id: &str, epoch: u64, seq: u64) -> ProducerRequest {
    ProducerRequest {
        producer_id: id.to_owned(),
        producer_epoch: epoch,
        producer_seq: seq,
        digest: None,
        ..Default::default()
    }
}

#[test]
fn a_stream_refusal_keeps_its_text_apart_from_its_code() {
    let err = GroupEngineError::stream_with_context(
        StreamErrorCode::ProducerSeqConflict,
        "producer conflict",
        Some(11),
        vec![StreamErrorContext::ProducerSeqConflict {
            expected_seq: 10,
            received_seq: 7,
        }],
    );

    assert_eq!(err.refusal_text(), Some("producer conflict"));
    assert_eq!(err.to_string(), "ProducerSeqConflict: producer conflict");
    assert_eq!(err.code(), Some(StreamErrorCode::ProducerSeqConflict));
    assert_eq!(err.next_offset(), Some(11));
    assert_eq!(err.context(), &[StreamErrorContext::ProducerSeqConflict {
        expected_seq: 10,
        received_seq: 7,
    }]);

    let not_leader = GroupEngineError::NotLeader(LeadershipRefusal {
        leader: None,
        proposal: Proposal::NotProposed,
        reason: LeadershipReason::Follower,
    });
    assert_eq!(not_leader.refusal_text(), None);
    assert_eq!(not_leader.code(), None);
}

#[test]
fn runtime_error_status_classifies_retryable_and_permanent_errors() {
    let backpressure = RuntimeError::LiveReadBackpressure {
        core_id: CoreId(0),
        current_waiters: 65_536,
        limit: 65_536,
    };
    assert_eq!(backpressure.status(), ErrorStatus::Temporary);

    let conflict = RuntimeError::GroupEngine {
        core_id: CoreId(0),
        raft_group_id: RaftGroupId(0),
        error: GroupEngineError::stream(
            StreamErrorCode::StreamSeqConflict,
            "expected sequence 1 received 0",
        ),
    };
    assert_eq!(conflict.status(), ErrorStatus::Permanent);

    let outcome_unknown = RuntimeError::GroupEngine {
        core_id: CoreId(0),
        raft_group_id: RaftGroupId(0),
        error: GroupEngineError::Infra(GroupInfraError::OutcomeUnknown),
    };
    assert_eq!(outcome_unknown.status(), ErrorStatus::Persistent);
}

#[test]
fn group_engine_error_variants_separate_stream_infra_and_forwarding() {
    let stream = GroupEngineError::stream_with_context(
        StreamErrorCode::ProducerSeqConflict,
        "producer conflict",
        Some(9),
        vec![StreamErrorContext::ProducerSeqConflict {
            expected_seq: 8,
            received_seq: 3,
        }],
    );
    assert!(matches!(stream, GroupEngineError::Stream(_)));

    let infra = GroupEngineError::from(GroupInfraError::OutcomeUnknown);
    assert!(matches!(
        infra,
        GroupEngineError::Infra(GroupInfraError::OutcomeUnknown)
    ));

    let forward = GroupEngineError::NotLeader(LeadershipRefusal {
        leader: Some(KnownLeader {
            node_id: 2,
            term: 3,
        }),
        proposal: Proposal::MayHaveCommitted,
        reason: LeadershipReason::SteppedDown,
    });
    assert!(forward.not_leader().is_some());
    assert!(!forward.applied_nothing());
}

#[test]
fn stale_cold_flush_candidate_classification_uses_context_not_message_text() {
    let placement = ShardPlacement {
        core_id: CoreId(0),
        shard_id: ShardId(0),
        raft_group_id: RaftGroupId(0),
    };
    let message = "cold chunk end 18 is beyond stream 'benchcmp/stale' tail 17";
    let without_context = RuntimeError::group_engine(
        placement,
        GroupEngineError::stream(StreamErrorCode::InvalidColdFlush, message),
    );
    assert!(
        !crate::metrics::is_stale_cold_flush_candidate_error(&without_context),
        "stale classification must not be inferred from message text"
    );

    let with_context = RuntimeError::group_engine(
        placement,
        GroupEngineError::stream_with_context(
            StreamErrorCode::InvalidColdFlush,
            "cold flush candidate is stale",
            None,
            vec![StreamErrorContext::StaleColdFlushCandidate],
        ),
    );
    assert!(crate::metrics::is_stale_cold_flush_candidate_error(
        &with_context
    ));
}

fn placement() -> ShardPlacement {
    ShardPlacement {
        core_id: CoreId(0),
        shard_id: ShardId(0),
        raft_group_id: RaftGroupId(0),
    }
}

#[test]
fn stream_command_round_trips_as_log_payload() {
    let command = StreamCommand::Append {
        stream_id: BucketStreamId::new("benchcmp", "raft-log"),
        content_type: Some(DEFAULT_CONTENT_TYPE.to_owned()),
        payload: Bytes::from_static(b"abcd"),
        close_after: false,
        stream_seq: None,
        producer: Some(producer("writer-1", 7, 42)),
        now_ms: 0,
    };

    let encoded = serde_json::to_vec(&command).expect("encode command");
    let decoded = serde_json::from_slice::<StreamCommand>(&encoded).expect("decode command");

    assert_eq!(decoded, command);
}

#[test]
fn committed_write_command_is_state_machine_apply_boundary() {
    let placement = ShardPlacement {
        core_id: CoreId(0),
        shard_id: ShardId(0),
        raft_group_id: RaftGroupId(0),
    };
    let stream = BucketStreamId::new("benchcmp", "apply-command");
    let mut engine = InMemoryGroupEngine::started();

    let created = engine
        .apply_committed_write(
            StreamCommand::CreateStream {
                stream_id: stream.clone(),
                content_type: DEFAULT_CONTENT_TYPE.to_owned(),
                initial_payload: Bytes::new(),
                close_after: false,
                stream_seq: None,
                stream_ttl_seconds: None,
                stream_expires_at_ms: None,
                now_ms: 0,
            },
            placement,
        )
        .expect("create stream");
    assert_eq!(
        created,
        GroupWriteResponse::CreateStream(CreateStreamResponse {
            placement,
            next_offset: 0,
            closed: false,
            already_exists: false,
            // The genesis is the group's first entry.
            group_commit_index: 2,
            hot_backlog: Some(crate::request::WriteHotBacklog::default()),
            // The first incarnation of an empty group (C7), in the history
            // its genesis started.
            incarnation: ursula_stream::incarnation_token(
                1,
                engine
                    .subscribe_history()
                    .current()
                    .expect("the genesis applied")
                    .id
                    .get(),
            ),
        })
    );

    let appended = engine
        .apply_committed_write(
            StreamCommand::Append {
                stream_id: stream.clone(),
                content_type: Some(DEFAULT_CONTENT_TYPE.to_owned()),
                payload: Bytes::from_static(b"abc"),
                close_after: false,
                stream_seq: None,
                producer: None,
                now_ms: 0,
            },
            placement,
        )
        .expect("append");
    assert_eq!(
        appended,
        GroupWriteResponse::Append(AppendResponse {
            placement,
            start_offset: 0,
            next_offset: 3,
            group_commit_index: 3,
            closed: false,
            producer: None,
            // F6c: a binary stream's real hot bytes are its payload.
            stream_hot_bytes: 3,
            group_hot_bytes: 3,
            incarnation: ursula_stream::incarnation_token(
                1,
                engine
                    .subscribe_history()
                    .current()
                    .expect("the genesis applied")
                    .id
                    .get(),
            ),
        })
    );

    let flushed = engine
        .apply_committed_write(
            StreamCommand::FlushCold {
                cold_generation: engine
                    .state_machine
                    .cold_index_generation(&stream)
                    .expect("live stream"),
                stream_id: stream.clone(),
                chunk: ColdChunkRef {
                    start_offset: 0,
                    end_offset: 2,
                    s3_path: "s3://bucket/apply-command/000000".to_owned(),
                    object_size: 2,
                    ..Default::default()
                },
            },
            placement,
        )
        .expect("flush cold");
    assert_eq!(
        flushed,
        GroupWriteResponse::FlushCold(FlushColdResponse {
            placement,
            hot_start_offset: 2,
            group_commit_index: 4,
            // F6a: the write response carries the backlog it left. F6c: a
            // binary stream keeps nothing per message, so the hot fragment
            // [2, 3) costs its payload only; a replica restored from a
            // snapshot counts the same.
            hot_backlog: Some(crate::request::WriteHotBacklog {
                stream_hot_bytes: 1,
                group_hot_bytes: 1,
            }),
        })
    );

    let read = engine
        .state_machine
        .read(&stream, 2, 16)
        .expect("read applied command");
    assert_eq!(read.payload, b"c");
    let plan = engine
        .state_machine
        .read_plan(&stream, 0, 16)
        .expect("read plan");
    assert_eq!(plan.segments.len(), 2);
    assert!(matches!(plan.segments[0], StreamReadSegment::ColdIndex(_)));
    assert_eq!(plan.segments[1], StreamReadSegment::Hot(b"c".to_vec()));
}

#[tokio::test]
async fn cold_store_read_reassembles_cold_and_hot_segments() {
    let placement = placement();
    let stream = BucketStreamId::new("benchcmp", "cold-read");
    let cold_store = Arc::new(memory_cold_store());
    cold_store
        .write_chunk("benchcmp/cold-read/chunks/000000.bin", b"abcd")
        .await
        .expect("write cold object");
    let mut engine = InMemoryGroupEngine::started_with_cold_store(cold_store);

    engine
        .apply_committed_write(
            StreamCommand::CreateStream {
                stream_id: stream.clone(),
                content_type: DEFAULT_CONTENT_TYPE.to_owned(),
                initial_payload: Bytes::new(),
                close_after: false,
                stream_seq: None,
                stream_ttl_seconds: None,
                stream_expires_at_ms: None,
                now_ms: 0,
            },
            placement,
        )
        .expect("create stream");
    engine
        .apply_committed_write(
            StreamCommand::Append {
                stream_id: stream.clone(),
                content_type: Some(DEFAULT_CONTENT_TYPE.to_owned()),
                payload: Bytes::from_static(b"abcdef"),
                close_after: false,
                stream_seq: None,
                producer: None,
                now_ms: 0,
            },
            placement,
        )
        .expect("append");
    engine
        .flush_cold(
            FlushColdRequest {
                cold_generation: engine
                    .state_machine
                    .cold_index_generation(&stream)
                    .expect("live stream"),
                stream_id: stream.clone(),
                chunk: ColdChunkRef {
                    start_offset: 0,
                    end_offset: 4,
                    s3_path: "benchcmp/cold-read/chunks/000000.bin".to_owned(),
                    object_size: 4,
                    ..Default::default()
                },
                upload: crate::ProposedUpload::new(crate::UploadFence::Unreplicated),
            },
            placement,
        )
        .await
        .expect("flush cold");

    let read = engine
        .read_stream(read_req(stream, 2, 4), placement)
        .await
        .expect("read cold and hot segments");
    assert_eq!(read.payload, b"cdef");
    assert_eq!(read.next_offset, 6);
    assert!(read.up_to_date);
}

#[tokio::test]
async fn cold_index_read_materializes_overlapping_flush_objects_once() {
    let stream = BucketStreamId::new("benchcmp", "overlapping-cold-read");
    let cold_store = Arc::new(memory_cold_store());
    let first = ColdChunkRef {
        start_offset: 0,
        end_offset: 4,
        s3_path: "benchcmp/overlapping-cold-read/chunks/first.bin".to_owned(),
        object_size: 4,
        ..Default::default()
    };
    let second = ColdChunkRef {
        start_offset: 2,
        end_offset: 6,
        s3_path: "benchcmp/overlapping-cold-read/chunks/second.bin".to_owned(),
        object_size: 4,
        ..Default::default()
    };
    cold_store
        .write_chunk(&first.s3_path, b"abcd")
        .await
        .expect("write first cold object");
    cold_store
        .write_chunk(&second.s3_path, b"cdef")
        .await
        .expect("write second cold object");
    // Pages written before the clip rule (bounded-state F19) can hold
    // overlapping chunk entries; the clip rule now removes them on write, so
    // the legacy page is stored directly.
    let page_store = ColdStoreColdIndexPageStore::new(cold_store.clone());
    page_store
        .put_page(
            &ColdIndexPageKey {
                stream_id: stream.clone(),
                generation: 0,
                page_id: 0,
            },
            &ColdIndexPage {
                start_offset: 0,
                end_offset: ursula_stream::COLD_INDEX_PAGE_SPAN_BYTES,
                cold_chunks: vec![first, second],
                external_segments: Vec::new(),
            },
        )
        .await
        .expect("store legacy page with overlapping cold objects");
    let cache = Arc::new(ColdIndexPageCache::new(Arc::new(page_store), 8));
    let plan = StreamReadPlan {
        offset: 0,
        next_offset: 6,
        content_type: DEFAULT_CONTENT_TYPE.to_owned(),
        segments: vec![StreamReadSegment::ColdIndex(StreamReadColdIndexSegment {
            generation: 0,
            page_id: 0,
            read_start_offset: 0,
            len: 6,
        })],
        up_to_date: true,
        closed: false,
        incarnation: 0,
    };

    let payload = InMemoryGroupEngine::read_payload_from_plan(
        Some(&cold_store),
        Some(&cache),
        &stream,
        &plan,
    )
    .await
    .expect("materialize overlapping cold objects");
    assert_eq!(payload, b"abcdef");
}

/// RT2: a cached cold-index page can name a chunk that a compaction already
/// replaced and garbage-collected. The read refreshes the page once on a
/// missing object instead of failing until the page is evicted.
#[tokio::test]
async fn cold_read_refreshes_page_when_its_object_was_collected() {
    let stream = BucketStreamId::new("benchcmp", "collected-cold-read");
    let cold_store = Arc::new(memory_cold_store());
    let old = ColdChunkRef {
        start_offset: 0,
        end_offset: 4,
        s3_path: "benchcmp/collected-cold-read/chunks/old.bin".to_owned(),
        object_size: 4,
        ..Default::default()
    };
    let replacement = ColdChunkRef {
        s3_path: "benchcmp/collected-cold-read/chunks/replacement.bin".to_owned(),
        ..old.clone()
    };
    cold_store
        .write_chunk(&old.s3_path, b"abcd")
        .await
        .expect("write old cold object");
    let page_store = Arc::new(ColdStoreColdIndexPageStore::new(cold_store.clone()));
    let key = ColdIndexPageKey {
        stream_id: stream.clone(),
        generation: 0,
        page_id: 0,
    };
    let page = |chunk: ColdChunkRef| ColdIndexPage {
        start_offset: 0,
        end_offset: ursula_stream::COLD_INDEX_PAGE_SPAN_BYTES,
        cold_chunks: vec![chunk],
        external_segments: Vec::new(),
    };
    page_store
        .put_page(&key, &page(old.clone()))
        .await
        .expect("store old page");
    let cache = Arc::new(ColdIndexPageCache::new(page_store.clone(), 8));
    let plan = StreamReadPlan {
        offset: 0,
        next_offset: 4,
        content_type: DEFAULT_CONTENT_TYPE.to_owned(),
        segments: vec![StreamReadSegment::ColdIndex(StreamReadColdIndexSegment {
            generation: 0,
            page_id: 0,
            read_start_offset: 0,
            len: 4,
        })],
        up_to_date: true,
        closed: false,
        incarnation: 0,
    };
    let read = || {
        InMemoryGroupEngine::read_payload_from_plan(Some(&cold_store), Some(&cache), &stream, &plan)
    };
    assert_eq!(read().await.expect("read old chunk"), b"abcd");

    // Compaction rewrites the page and GC deletes the input chunk; this
    // cache missed the invalidation and still holds the old page.
    cold_store
        .write_chunk(&replacement.s3_path, b"abcd")
        .await
        .expect("write replacement");
    page_store
        .put_page(&key, &page(replacement))
        .await
        .expect("rewrite page");
    cold_store
        .delete_chunk(&old.s3_path)
        .await
        .expect("collect old chunk");

    assert_eq!(read().await.expect("read after collection"), b"abcd");
}

#[tokio::test]
async fn stale_cold_flush_rolls_back_index_page_entry() {
    let placement = placement();
    let stream = BucketStreamId::new("benchcmp", "stale-cold-index");
    let live_path = "benchcmp/stale-cold-index/chunks/live.bin";
    let stale_path = "benchcmp/stale-cold-index/chunks/stale.bin";
    let cold_store = Arc::new(memory_cold_store());
    cold_store
        .write_chunk(live_path, b"abcd")
        .await
        .expect("write live cold object");
    cold_store
        .write_chunk(stale_path, b"abcd")
        .await
        .expect("write stale cold object");
    let mut engine = InMemoryGroupEngine::started_with_cold_store(cold_store.clone());

    engine
        .create_stream(
            CreateStreamRequest::new(stream.clone(), DEFAULT_CONTENT_TYPE),
            placement,
            ColdWriteAdmission::default(),
        )
        .await
        .expect("create stream");
    engine
        .append(
            AppendRequest::from_bytes(stream.clone(), b"abcdef".to_vec()),
            placement,
            ColdWriteAdmission::default(),
        )
        .await
        .expect("append");
    engine
        .flush_cold(
            FlushColdRequest {
                cold_generation: engine
                    .state_machine
                    .cold_index_generation(&stream)
                    .expect("live stream"),
                stream_id: stream.clone(),
                chunk: ColdChunkRef {
                    start_offset: 0,
                    end_offset: 4,
                    s3_path: live_path.to_owned(),
                    object_size: 4,
                    ..Default::default()
                },
                upload: crate::ProposedUpload::new(crate::UploadFence::Unreplicated),
            },
            placement,
        )
        .await
        .expect("flush live cold chunk");

    let stale_flush = engine
        .flush_cold(
            FlushColdRequest {
                cold_generation: engine
                    .state_machine
                    .cold_index_generation(&stream)
                    .expect("live stream"),
                stream_id: stream.clone(),
                chunk: ColdChunkRef {
                    start_offset: 0,
                    end_offset: 4,
                    s3_path: stale_path.to_owned(),
                    object_size: 4,
                    ..Default::default()
                },
                upload: crate::ProposedUpload::new(crate::UploadFence::Unreplicated),
            },
            placement,
        )
        .await
        .expect_err("duplicate cold flush should be stale");
    assert_eq!(stale_flush.code(), Some(StreamErrorCode::InvalidColdFlush));
    assert_eq!(stale_flush.context(), &[
        StreamErrorContext::StaleColdFlushCandidate
    ]);
    cold_store
        .delete_chunk(stale_path)
        .await
        .expect("delete stale cold object");

    let read = engine
        .read_stream(read_req(stream, 0, 6), placement)
        .await
        .expect("read should still use live cold index entry");
    assert_eq!(read.payload, b"abcdef");
}

#[tokio::test]
async fn failed_cold_compaction_publish_rolls_back_index_replacement() {
    let placement = placement();
    let stream = BucketStreamId::new("benchcmp", "failed-compact-index");
    let cold_store = Arc::new(memory_cold_store());
    let page_store = ColdStoreColdIndexPageStore::new(cold_store.clone());
    let first = ColdChunkRef {
        start_offset: 0,
        end_offset: 4,
        s3_path: "benchcmp/failed-compact-index/chunks/first.bin".to_owned(),
        object_size: 4,
        ..Default::default()
    };
    let second = ColdChunkRef {
        start_offset: 4,
        end_offset: 8,
        s3_path: "benchcmp/failed-compact-index/chunks/second.bin".to_owned(),
        object_size: 4,
        ..Default::default()
    };
    let replacement = ColdChunkRef {
        start_offset: 0,
        end_offset: 8,
        s3_path: "benchcmp/failed-compact-index/chunks/replacement.bin".to_owned(),
        object_size: 8,
        ..Default::default()
    };
    for chunk in [&first, &second] {
        write_cold_chunk_index_pages_in_generation(&page_store, &stream, 0, chunk)
            .await
            .expect("index input chunk");
    }
    let mut engine = InMemoryGroupEngine::started_with_cold_store(cold_store);

    engine
        .compact_cold(
            CompactColdRequest {
                stream_id: stream.clone(),
                old_chunks: vec![first.clone(), second.clone()],
                replacement,
                gc_not_before_ms: 0,
                upload: crate::ProposedUpload::new(crate::UploadFence::Unreplicated),
            },
            placement,
        )
        .await
        .expect_err("missing stream must reject compaction publish");

    let chunks = load_cold_chunks_from_pages(&page_store, &[ColdIndexPageKey {
        stream_id: stream,
        generation: 0,
        page_id: 0,
    }])
    .await
    .expect("load rolled-back index");
    assert_eq!(chunks, vec![first, second]);
}

/// A compaction whose input chunks the cold index no longer holds is refused
/// before it is proposed, so its caller deletes the replacement object.
#[tokio::test]
async fn stale_cold_compaction_input_is_refused_before_proposal() {
    let placement = placement();
    let stream = BucketStreamId::new("benchcmp", "stale-compact-index");
    let cold_store = Arc::new(memory_cold_store());
    let chunk = |start_offset, end_offset, object_size, name: &str| ColdChunkRef {
        start_offset,
        end_offset,
        s3_path: format!("benchcmp/stale-compact-index/chunks/{name}.bin"),
        object_size,
        ..Default::default()
    };
    let mut engine = InMemoryGroupEngine::started_with_cold_store(cold_store);

    let err = engine
        .compact_cold(
            CompactColdRequest {
                stream_id: stream.clone(),
                old_chunks: vec![chunk(0, 4, 4, "first"), chunk(4, 8, 4, "second")],
                replacement: chunk(0, 8, 8, "replacement"),
                gc_not_before_ms: 0,
                upload: crate::ProposedUpload::new(crate::UploadFence::Unreplicated),
            },
            placement,
        )
        .await
        .expect_err("an unindexed input is stale");

    assert_eq!(
        err,
        GroupEngineError::Infra(GroupInfraError::ColdCompactionStale { stream_id: stream })
    );
    assert!(err.applied_nothing());
}

/// An operation a test double leaves to the trait's default is refused as
/// unsupported, before anything is proposed.
#[tokio::test]
async fn default_engine_operations_are_unsupported() {
    let mut engine = FailingEngine;
    let err = engine
        .ack_cold_gc(1, placement())
        .await
        .expect_err("FailingEngine keeps the default");

    assert_eq!(
        err,
        GroupEngineError::Infra(GroupInfraError::Unsupported {
            operation: EngineOperation::AckColdGc,
        })
    );
    assert!(err.refused_before_proposal());
}

/// A core worker of core 0 over `engine_factory`, for a test that drives
/// it by hand. The test keeps `_tx` so the worker's mailbox stays open.
fn core_worker(
    engine_factory: Arc<dyn GroupEngineFactory>,
) -> (
    tokio::sync::mpsc::Sender<crate::trace::Traced<crate::core_worker::CoreCommand>>,
    CoreWorker,
) {
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    let worker = CoreWorker {
        core_id: CoreId(0),
        reopens: std::collections::BTreeSet::new(),
        tasks: futures_util::stream::FuturesUnordered::new(),
        open_permits: Arc::new(Semaphore::new(1)),
        rx,
        engine_factory,
        groups: std::collections::HashMap::new(),
        metrics: Arc::new(RuntimeMetricsInner::new(1, 1)),
        group_mailbox_capacity: 1,
        cold_write_admission: ColdWriteAdmission {
            max_hot_bytes_per_group: None,
        },
        raft_uncommitted_admission: RaftUncommittedAdmission {
            max_uncommitted_bytes_per_group: None,
        },
        raft_uncommitted_bytes: Arc::new(crate::admission::RaftUncommittedBytesTracker::new(1)),
        live_read_max_waiters_per_core: None,
        read_materialization: Arc::new(Semaphore::new(1)),
        read_barriers: crate::read_index::ReadIndexBarriers::default(),
    };
    (tx, worker)
}

/// A core refuses a second engine for a group it already runs.
#[tokio::test]
async fn second_engine_install_for_a_group_is_refused() {
    let (_tx, mut worker) = core_worker(Arc::new(InMemoryGroupEngineFactory::default()));
    worker
        .install_group_engine(placement(), Box::new(InMemoryGroupEngine::started()))
        .await
        .expect("first install");

    let err = worker
        .install_group_engine(placement(), Box::new(InMemoryGroupEngine::started()))
        .await
        .expect_err("second install");

    assert_eq!(err, RuntimeError::GroupAlreadyInstalled {
        core_id: CoreId(0),
        raft_group_id: RaftGroupId(0),
    });
}

#[tokio::test]
async fn external_payload_index_pages_are_not_kept_in_snapshot_memory() {
    let cold_store = Arc::new(memory_cold_store());
    let runtime = spawn_with_cold_store(RuntimeConfig::new(1, 1), cold_store.clone());
    let stream = BucketStreamId::new("benchcmp", "external-index");

    cold_store
        .write_chunk("benchcmp/external-index/external/initial.bin", b"ab")
        .await
        .expect("write initial external payload");
    runtime
        .create_stream_external(CreateStreamExternalRequest {
            stream_id: stream.clone(),
            content_type: DEFAULT_CONTENT_TYPE.to_owned(),
            initial_payload: ExternalPayloadRef {
                s3_path: "benchcmp/external-index/external/initial.bin".to_owned(),
                payload_len: 2,
                object_size: 2,
            },
            message_count: 0,
            close_after: false,
            stream_seq: None,
            stream_ttl_seconds: None,
            stream_expires_at_ms: None,
            now_ms: 0,
            if_incarnation: None,
            upload: crate::ProposedUpload::new(crate::UploadFence::Unreplicated),
        })
        .await
        .expect("create external stream");
    append_bytes(&runtime, &stream, b"cd").await;
    cold_store
        .write_chunk("benchcmp/external-index/external/tail.bin", b"ef")
        .await
        .expect("write tail external payload");
    runtime
        .append_external(AppendExternalRequest {
            stream_id: stream.clone(),
            content_type: DEFAULT_CONTENT_TYPE.to_owned(),
            payload: ExternalPayloadRef {
                s3_path: "benchcmp/external-index/external/tail.bin".to_owned(),
                payload_len: 2,
                object_size: 2,
            },
            message_count: 0,
            close_after: false,
            stream_seq: None,
            producer: None,
            now_ms: 0,
            if_incarnation: None,
            upload: crate::ProposedUpload::new(crate::UploadFence::Unreplicated),
        })
        .await
        .expect("append external payload");

    let read = runtime
        .read_stream(read_req(stream.clone(), 0, 6))
        .await
        .expect("read mixed external and hot payload");
    assert_eq!(read.payload, b"abcdef");
    assert_eq!(read.next_offset, 6);

    // F5: both locators stay in state until the offload pass indexes them,
    // and then leave it.
    let group = runtime.locate(&stream).raft_group_id;
    let entry_of = |snapshot: GroupSnapshot| {
        snapshot
            .stream_snapshot
            .streams
            .into_iter()
            .find(|entry| entry.metadata.stream_id == stream)
            .expect("snapshot entry")
    };
    let entry = entry_of(runtime.snapshot_group(group).await.expect("snapshot group"));
    assert_eq!(entry.external_segments.len(), 2);
    let report = runtime
        .offload_cold_refs(group, crate::cold_refs::OffloadColdRefsRequest {
            min_age_ms: 0,
            ..crate::cold_refs::OffloadColdRefsRequest::new(0, 16)
        })
        .await
        .expect("offload pass");
    assert_eq!(report.refs_offloaded, 2);
    let entry = entry_of(runtime.snapshot_group(group).await.expect("snapshot group"));
    assert!(entry.cold_chunks.is_empty());
    assert!(entry.external_segments.is_empty());
    let read = runtime
        .read_stream(read_req(stream.clone(), 0, 6))
        .await
        .expect("read after the offload");
    assert_eq!(read.payload, b"abcdef");
}

/// bounded-stream-state F11: JSON bootstrap plans one read window for all
/// hot record parts instead of one plan per record (O(hot records²) before).
#[tokio::test]
async fn bootstrap_issues_one_read_plan_for_all_updates() {
    let placement = placement();
    let stream = BucketStreamId::new("benchcmp", "bootstrap-one-plan");
    let mut engine = InMemoryGroupEngine::started();
    engine
        .create_stream(
            CreateStreamRequest::new(stream.clone(), "application/json"),
            placement,
            ColdWriteAdmission::default(),
        )
        .await
        .expect("create stream");
    let payloads = (0..64)
        .map(|index| format!("{{\"i\":{index}}}\n").into_bytes())
        .collect::<Vec<_>>();
    for payload in &payloads {
        let mut request = AppendRequest::from_bytes(stream.clone(), payload.clone());
        request.content_type = "application/json".to_owned();
        engine
            .append(request, placement, ColdWriteAdmission::default())
            .await
            .expect("append");
    }

    let plans_before = engine.bootstrap_read_plans;
    let bootstrap = engine
        .bootstrap_stream(
            BootstrapStreamRequest {
                stream_id: stream.clone(),
                now_ms: 0,
                read_index: None,
            },
            placement,
        )
        .await
        .expect("bootstrap");
    assert_eq!(engine.bootstrap_read_plans - plans_before, 1);
    assert!(bootstrap.up_to_date);
    assert_eq!(bootstrap.updates.len(), payloads.len());
    let mut offset = 0u64;
    for (update, payload) in bootstrap.updates.iter().zip(&payloads) {
        assert_eq!(&update.payload, payload);
        assert_eq!(update.start_offset, offset);
        offset += u64::try_from(payload.len()).expect("len fits u64");
        assert_eq!(update.next_offset, offset);
    }
    assert_eq!(bootstrap.next_offset, offset);
}

#[tokio::test]
async fn cold_store_reads_only_requested_range() {
    let cold_store = memory_cold_store();
    cold_store
        .write_chunk("benchcmp/cold-range/chunks/000000.bin", b"abcdefgh")
        .await
        .expect("write cold object");
    let bytes = cold_store
        .read_chunk_range(
            &ColdChunkRef {
                start_offset: 10,
                end_offset: 18,
                s3_path: "benchcmp/cold-range/chunks/000000.bin".to_owned(),
                object_size: 8,
                ..Default::default()
            },
            12,
            3,
        )
        .await
        .expect("read range");
    assert_eq!(bytes, b"cde");
}

#[tokio::test]
async fn cold_store_prefetches_sequential_stream_blocks() {
    let cold_store = memory_cold_store().with_read_cache(ColdReadCacheParams {
        max_bytes: 32,
        block_bytes: 4,
        max_readahead_blocks: 2,
    });
    let path = "benchcmp/cold-cache/chunks/000000.bin";
    cold_store
        .write_chunk(path, b"abcdefghijklmnop")
        .await
        .expect("write cold object");
    let stream = BucketStreamId::new("benchcmp", "cold-cache");
    let object = ObjectPayloadRef {
        start_offset: 0,
        end_offset: 16,
        s3_path: path.to_owned(),
        object_size: 16,
        ..Default::default()
    };

    let first = cold_store
        .read_object_range_for_stream(&stream, &object, 0, 4)
        .await
        .expect("read first block");
    assert_eq!(first, b"abcd");
    let second = cold_store
        .read_object_range_for_stream(&stream, &object, 4, 4)
        .await
        .expect("read second block");
    assert_eq!(second, b"efgh");

    for _ in 0..20 {
        if cold_store.cached_block_count() >= 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(cold_store.cached_block_count() >= 3);

    cold_store
        .delete_chunk(path)
        .await
        .expect("delete cold object");
    assert_eq!(cold_store.cached_block_count(), 0);
}

#[tokio::test]
async fn ttl_read_access_is_committed_and_expiry_removes_stream() {
    let placement = placement();
    let stream = BucketStreamId::new("benchcmp", "runtime-ttl");
    let mut engine = InMemoryGroupEngine::started();

    let mut create = CreateStreamRequest::new(stream.clone(), DEFAULT_CONTENT_TYPE);
    create.initial_payload = Bytes::from_static(b"abc");
    create.stream_ttl_seconds = Some(1);
    create.now_ms = 1_000;
    engine
        .create_stream(create, placement, ColdWriteAdmission::default())
        .await
        .expect("create ttl stream");

    let read = engine
        .read_stream(
            ReadStreamRequest {
                stream_id: stream.clone(),
                offset: 0,
                max_len: 16,
                now_ms: 1_500,
                leader_only: false,
                read_index: None,
                follower: FollowerRead::Prefix,
            },
            placement,
        )
        .await
        .expect("read renews ttl");
    assert_eq!(read.payload, b"abc");
    assert_eq!(
        engine
            .snapshot(placement)
            .await
            .expect("snapshot")
            .group_commit_index,
        3
    );

    engine
        .head_stream(
            HeadStreamRequest {
                stream_id: stream.clone(),
                now_ms: 2_499,
                linearizable: true,
                read_index: None,
            },
            placement,
        )
        .await
        .expect("head does not renew but stream is still live");
    assert_eq!(
        engine
            .snapshot(placement)
            .await
            .expect("snapshot")
            .group_commit_index,
        3
    );

    let err = engine
        .read_stream(
            ReadStreamRequest {
                stream_id: stream.clone(),
                offset: 0,
                max_len: 16,
                now_ms: 2_500,
                leader_only: false,
                read_index: None,
                follower: FollowerRead::Prefix,
            },
            placement,
        )
        .await
        .expect_err("expired stream read is not found");
    assert_eq!(err.code(), Some(StreamErrorCode::StreamNotFound));
    assert_eq!(
        engine
            .snapshot(placement)
            .await
            .expect("snapshot")
            .group_commit_index,
        4
    );

    let mut recreate = CreateStreamRequest::new(stream, "text/plain");
    recreate.now_ms = 2_501;
    let recreated = engine
        .create_stream(recreate, placement, ColdWriteAdmission::default())
        .await
        .expect("recreate expired stream");
    assert!(!recreated.already_exists);
}

/// Poll `current` until it equals `expected` (up to ~1s), then panic with
/// `what` in the message if it never converges.
async fn wait_for_eq<T, F>(what: &str, expected: T, current: F)
where
    T: PartialEq + std::fmt::Display + Copy,
    F: Fn() -> T,
{
    for _ in 0..100 {
        if current() == expected {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("expected {what} {expected}, got {}", current());
}

async fn wait_for_live_waiters(runtime: &ShardRuntime, expected: u64) {
    wait_for_eq("live waiters", expected, || {
        runtime.metrics().snapshot().live_read_waiters
    })
    .await;
}

async fn wait_for_mailbox_depth(runtime: &ShardRuntime, core_index: usize, expected: usize) {
    wait_for_eq(
        &format!("core {core_index} mailbox depth"),
        expected,
        || runtime.mailbox_snapshot().depths[core_index],
    )
    .await;
}

async fn wait_for_mailbox_full_events(runtime: &ShardRuntime, expected: u64) {
    wait_for_eq("mailbox full events", expected, || {
        runtime.metrics().snapshot().mailbox_full_events
    })
    .await;
}

async fn wait_for_group_mailbox_full_events(runtime: &ShardRuntime, expected: u64) {
    wait_for_eq("group mailbox full events", expected, || {
        runtime.metrics().snapshot().group_mailbox_full_events
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repeated_appends_to_one_stream_are_ordered() {
    let runtime = runtime(4, 32);
    let stream = BucketStreamId::new("benchcmp", "one-stream");
    create_stream(&runtime, &stream).await;
    for index in 0..100 {
        let response = runtime
            .append(AppendRequest::new(stream.clone(), 7))
            .await
            .expect("append");
        assert_eq!(response.start_offset, index * 7);
        assert_eq!(response.next_offset, (index + 1) * 7);
    }
    assert_eq!(applied_appends(&runtime, &stream).await, 100);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn independent_streams_reach_all_cores_and_many_groups() {
    let runtime = runtime(4, 64);
    const STREAM_COUNT: usize = 4096;
    const MAX_IN_FLIGHT: usize = 64;

    for chunk_start in (0..STREAM_COUNT).step_by(MAX_IN_FLIGHT) {
        let chunk_end = (chunk_start + MAX_IN_FLIGHT).min(STREAM_COUNT);
        let mut tasks = Vec::with_capacity(chunk_end - chunk_start);
        for index in chunk_start..chunk_end {
            let runtime = runtime.clone();
            tasks.push(tokio::spawn(async move {
                let stream = BucketStreamId::new("benchcmp", format!("stream-{index}"));
                create_stream(&runtime, &stream).await;
                runtime
                    .append(AppendRequest::new(stream, 1))
                    .await
                    .expect("append")
            }));
        }

        for task in tasks {
            let response = task.await.expect("task");
            assert_eq!(response.start_offset, 0);
            assert_eq!(response.next_offset, 1);
        }
    }

    let snapshot = runtime.metrics().snapshot();
    assert_eq!(snapshot.accepted_appends, STREAM_COUNT as u64);
    assert!(snapshot.per_core_appends.iter().all(|value| *value > 0));
    let active_groups = snapshot
        .per_group_appends
        .iter()
        .filter(|value| **value > 0)
        .count();
    assert!(active_groups > 48, "active_groups={active_groups}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_empty_append_is_refused_by_the_state_machine() {
    // The emptiness check is a content check (#581 section 5.3, step 5),
    // so it runs at apply after the stream checks.
    let runtime = runtime(2, 8);
    let stream = BucketStreamId::new("benchcmp", "empty-append");
    let missing = runtime
        .append(AppendRequest::new(stream.clone(), 0))
        .await
        .expect_err("empty append on a missing stream");
    // The bucket does not exist yet either.
    assert_eq!(
        missing.stream_error_code(),
        Some(StreamErrorCode::BucketNotFound)
    );
    runtime
        .create_stream(CreateStreamRequest::new(
            stream.clone(),
            DEFAULT_CONTENT_TYPE,
        ))
        .await
        .expect("create stream");
    let err = runtime
        .append(AppendRequest::new(stream, 0))
        .await
        .expect_err("empty append refused");
    assert_eq!(err.stream_error_code(), Some(StreamErrorCode::EmptyAppend));
    assert_eq!(runtime.metrics().snapshot().accepted_appends, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn producer_duplicate_append_returns_prior_offsets_without_mutating_metrics() {
    let runtime = runtime(2, 8);
    let stream = BucketStreamId::new("benchcmp", "producer-runtime");
    create_stream(&runtime, &stream).await;

    let mut first = AppendRequest::from_bytes(stream.clone(), b"a".to_vec());
    first.producer = Some(producer("writer-1", 0, 0));
    let first = runtime.append(first).await.expect("first append");
    assert_eq!(first.start_offset, 0);
    assert_eq!(first.next_offset, 1);
    assert!(!first.deduplicated());

    let mut duplicate = AppendRequest::from_bytes(stream.clone(), b"ignored".to_vec());
    duplicate.producer = Some(producer("writer-1", 0, 0));
    let duplicate = runtime.append(duplicate).await.expect("duplicate append");
    assert_eq!(duplicate.start_offset, 0);
    assert_eq!(duplicate.next_offset, 1);
    assert!(duplicate.deduplicated());

    let mut next = AppendRequest::from_bytes(stream.clone(), b"b".to_vec());
    next.producer = Some(producer("writer-1", 0, 1));
    let next = runtime.append(next).await.expect("next append");
    assert_eq!(next.start_offset, 1);
    assert_eq!(next.next_offset, 2);
    assert!(!next.deduplicated());

    let read = runtime
        .read_stream(read_req(stream.clone(), 0, 16))
        .await
        .expect("read");
    assert_eq!(read.payload, b"ab");

    let metrics = runtime.metrics().snapshot();
    assert_eq!(metrics.accepted_appends, 2);
    assert_eq!(metrics.applied_mutations, 3);
    assert_eq!(metrics.routed_requests, 5);
    // The repeat counted no append.
    assert_eq!(applied_appends(&runtime, &stream).await, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn snapshot_group_routes_to_owner_core_and_captures_only_group_state() {
    let runtime = runtime(2, 8);
    let first_stream = BucketStreamId::new("benchcmp", "snapshot-first");
    let first_placement = runtime.locate(&first_stream);
    let second_stream = (0..512)
        .map(|index| BucketStreamId::new("benchcmp", format!("snapshot-other-{index}")))
        .find(|stream| runtime.locate(stream).core_id != first_placement.core_id)
        .expect("stream on another core");

    create_stream(&runtime, &first_stream).await;
    append_bytes(&runtime, &first_stream, b"first").await;
    create_stream(&runtime, &second_stream).await;
    append_bytes(&runtime, &second_stream, b"second").await;

    let snapshot = runtime
        .snapshot_group(first_placement.raft_group_id)
        .await
        .expect("snapshot group");
    assert_eq!(snapshot.placement, first_placement);
    // The genesis history event, the create and the append.
    assert_eq!(snapshot.group_commit_index, 3);
    assert_eq!(snapshot.stream_snapshot.buckets, vec!["benchcmp"]);
    assert_eq!(
        snapshot
            .stream_snapshot
            .streams
            .iter()
            .map(|entry| entry.metadata.stream_id.clone())
            .collect::<Vec<_>>(),
        vec![first_stream.clone()]
    );

    let restored =
        StreamStateMachine::restore(snapshot.stream_snapshot).expect("restore group snapshot");
    let read = restored
        .read(&first_stream, 0, 16)
        .expect("read restored snapshot");
    assert_eq!(read.payload, b"first");
    assert_eq!(read.next_offset, 5);
    let missing = restored.read(&second_stream, 0, 16);
    assert!(
        matches!(
            missing,
            Err(ursula_stream::StreamResponse::Error {
                code: StreamErrorCode::StreamNotFound,
                ..
            })
        ),
        "{missing:?}"
    );

    let metrics = runtime.metrics().snapshot();
    assert_eq!(metrics.routed_requests, 5);
    assert_eq!(
        metrics.per_core_routed_requests[usize::from(first_placement.core_id.0)],
        3
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn snapshot_group_rejects_out_of_range_group_before_routing() {
    let runtime = runtime(2, 8);
    let err = runtime
        .snapshot_group(RaftGroupId(8))
        .await
        .expect_err("invalid group");
    assert_eq!(err, RuntimeError::InvalidRaftGroup {
        raft_group_id: RaftGroupId(8),
        raft_group_count: 8,
    });
    assert_eq!(runtime.metrics().snapshot().routed_requests, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn install_group_snapshot_restores_group_state_and_usage() {
    let source = runtime(2, 8);
    let stream = BucketStreamId::new("benchcmp", "install-snapshot");
    let placement = source.locate(&stream);
    create_stream(&source, &stream).await;
    append_bytes(&source, &stream, b"ab").await;
    append_bytes(&source, &stream, b"cd").await;

    let snapshot = source
        .snapshot_group(placement.raft_group_id)
        .await
        .expect("snapshot group");
    // The genesis history event, the create and two appends.
    assert_eq!(snapshot.group_commit_index, 4);
    let snapshot_commit_index = snapshot.group_commit_index;
    let usage = snapshot.usage.clone();
    assert_eq!(usage.streams.len(), 1);
    assert_eq!(usage.streams[0].counters.appends, 2);

    let target = runtime(2, 8);
    target
        .install_group_snapshot(snapshot)
        .await
        .expect("install snapshot");
    // The installed replica holds the source's ledger exactly (F20).
    assert_eq!(
        target
            .snapshot_group(placement.raft_group_id)
            .await
            .expect("snapshot installed group")
            .usage,
        usage
    );

    let read = target
        .read_stream(read_req(stream.clone(), 0, 16))
        .await
        .expect("read restored stream");
    assert_eq!(read.placement, placement);
    assert_eq!(read.payload, b"abcd");
    assert_eq!(read.next_offset, 4);

    let appended = target
        .append(AppendRequest::from_bytes(stream.clone(), b"ef".to_vec()))
        .await
        .expect("append after restore");
    assert_eq!(appended.start_offset, 4);
    assert_eq!(appended.next_offset, 6);
    assert_eq!(appended.group_commit_index, snapshot_commit_index + 1);
    assert_eq!(applied_appends(&target, &stream).await, 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn snapshot_after_stream_delete_installs_with_its_end_record() {
    // A deleted stream's usage leaves with its slot into an end record, so
    // no usage of a stream the snapshot does not hold can fail an install
    // (F9, F20), and the installed replica keeps the end record.
    let source = runtime(2, 8);
    let stream = BucketStreamId::new("benchcmp", "churn-delete");
    let placement = source.locate(&stream);
    create_stream(&source, &stream).await;
    append_bytes(&source, &stream, b"ab").await;
    source
        .delete_stream(DeleteStreamRequest {
            stream_id: stream.clone(),
            now_ms: 0,
            if_incarnation: None,
        })
        .await
        .expect("delete");

    let snapshot = source
        .snapshot_group(placement.raft_group_id)
        .await
        .expect("snapshot group");
    assert!(snapshot.usage.streams.is_empty(), "{:?}", snapshot.usage);
    let ends = snapshot
        .usage
        .ends
        .iter()
        .map(|record| {
            (
                record.stream_id.clone(),
                record.end,
                record.counters.appends,
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(ends, [(
        stream.clone(),
        ursula_stream::StreamEnd::Deleted,
        1
    )]);
    let usage = snapshot.usage.clone();

    let target = runtime(2, 8);
    target
        .install_group_snapshot(snapshot)
        .await
        .expect("install snapshot after delete");
    assert_eq!(
        target
            .snapshot_group(placement.raft_group_id)
            .await
            .expect("snapshot installed group")
            .usage,
        usage
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn install_group_snapshot_rejects_mismatched_placement_before_routing() {
    let runtime = runtime(2, 8);
    let snapshot = GroupSnapshot {
        placement: ShardPlacement {
            core_id: CoreId(1),
            shard_id: ShardId(0),
            raft_group_id: RaftGroupId(0),
        },
        group_commit_index: 0,
        stream_snapshot: StreamSnapshot {
            buckets: Vec::new(),
            erased_buckets: Vec::new(),
            streams: Vec::new(),
            pending_cold_gc: Vec::new(),
            next_cold_gc_seq: 0,
            bucket_usage: Vec::new(),
            last_created_at_ms: 0,
            history: None,
            format_version: ursula_stream::BACKUP_FORMAT_VERSION,
        },
        usage: ursula_stream::UsageSnapshot::default(),
    };

    let err = runtime
        .install_group_snapshot(snapshot)
        .await
        .expect_err("mismatched placement rejected");
    assert_eq!(err, RuntimeError::SnapshotPlacementMismatch {
        expected: ShardPlacement {
            core_id: CoreId(0),
            shard_id: ShardId(0),
            raft_group_id: RaftGroupId(0),
        },
        actual: ShardPlacement {
            core_id: CoreId(1),
            shard_id: ShardId(0),
            raft_group_id: RaftGroupId(0),
        },
    });
    assert_eq!(runtime.metrics().snapshot().routed_requests, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mailbox_snapshot_reports_per_core_depths_and_capacities() {
    let runtime = ShardRuntime::spawn(test_config(3, 9, 7)).expect("spawn runtime");

    let snapshot = runtime.mailbox_snapshot();
    assert_eq!(snapshot.depths, vec![0, 0, 0]);
    assert_eq!(snapshot.capacities, vec![7, 7, 7]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_metrics_track_owner_core_routing_and_mailbox_wait() {
    let runtime = runtime(2, 8);
    let stream = BucketStreamId::new("benchcmp", "routing-metrics");
    let owner_core = usize::from(runtime.locate(&stream).core_id.0);

    create_stream(&runtime, &stream).await;
    append_bytes(&runtime, &stream, b"hello").await;
    runtime
        .read_stream(read_req(stream.clone(), 0, 16))
        .await
        .expect("read");

    let snapshot = runtime.metrics().snapshot();
    assert_eq!(snapshot.accepted_appends, 1);
    assert_eq!(snapshot.applied_mutations, 2);
    assert_eq!(snapshot.routed_requests, 3);
    assert_eq!(snapshot.per_core_routed_requests.len(), 2);
    assert_eq!(snapshot.per_core_routed_requests[owner_core], 3);
    assert_eq!(snapshot.per_core_applied_mutations[owner_core], 2);
    assert_eq!(
        snapshot.per_group_applied_mutations
            [usize::try_from(runtime.locate(&stream).raft_group_id.0).expect("u32 fits usize")],
        2
    );
    assert_eq!(
        snapshot.mutation_apply_ns,
        snapshot.per_core_mutation_apply_ns.iter().sum::<u64>()
    );
    assert_eq!(
        snapshot.mutation_apply_ns,
        snapshot.per_group_mutation_apply_ns.iter().sum::<u64>()
    );
    assert_eq!(
        snapshot.group_lock_wait_ns,
        snapshot.per_core_group_lock_wait_ns.iter().sum::<u64>()
    );
    assert_eq!(
        snapshot.group_lock_wait_ns,
        snapshot.per_group_group_lock_wait_ns.iter().sum::<u64>()
    );
    assert_eq!(
        snapshot.group_engine_exec_ns,
        snapshot.per_core_group_engine_exec_ns.iter().sum::<u64>()
    );
    assert_eq!(
        snapshot.group_engine_exec_ns,
        snapshot.per_group_group_engine_exec_ns.iter().sum::<u64>()
    );
    assert_eq!(
        snapshot.raft_apply_entries,
        snapshot.per_core_raft_apply_entries.iter().sum::<u64>()
    );
    assert_eq!(
        snapshot.raft_apply_entries,
        snapshot.per_group_raft_apply_entries.iter().sum::<u64>()
    );
    assert_eq!(
        snapshot.raft_apply_ns,
        snapshot.per_core_raft_apply_ns.iter().sum::<u64>()
    );
    assert_eq!(
        snapshot.raft_apply_ns,
        snapshot.per_group_raft_apply_ns.iter().sum::<u64>()
    );
    assert_eq!(
        snapshot.mailbox_send_wait_ns,
        snapshot.per_core_mailbox_send_wait_ns.iter().sum::<u64>()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn append_before_stream_setup_uses_stream_state_machine_error() {
    let runtime = runtime(2, 8);
    let stream = BucketStreamId::new("benchcmp", "missing-stream");
    let placement = runtime.locate(&stream);
    let err = runtime
        .append(AppendRequest::new(stream, 1))
        .await
        .expect_err("missing stream rejected");

    match err {
        RuntimeError::GroupEngine {
            core_id,
            raft_group_id,
            error,
            ..
        } => {
            assert_eq!(core_id, placement.core_id);
            assert_eq!(raft_group_id, placement.raft_group_id);
            assert_eq!(error.code(), Some(StreamErrorCode::BucketNotFound));
        }
        other => panic!("expected group engine error, got {other:?}"),
    }
    assert_eq!(runtime.metrics().snapshot().accepted_appends, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn group_engine_errors_use_operation_wording_for_non_append_paths() {
    let runtime = runtime(2, 8);
    let stream = BucketStreamId::new("benchcmp", "missing-read-stream");
    let err = runtime
        .read_stream(read_req(stream, 0, 16))
        .await
        .expect_err("missing stream read rejected");
    let message = err.to_string();
    assert!(message.contains("operation failed"), "message={message}");
    assert!(!message.contains("append failed"), "message={message}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_stream_is_routed_and_idempotent_for_matching_metadata() {
    let runtime = runtime(2, 8);
    let stream = BucketStreamId::new("benchcmp", "create-stream");
    let placement = runtime.locate(&stream);

    let created = create_stream(&runtime, &stream).await;
    assert_eq!(created.placement, placement);
    assert_eq!(created.next_offset, 0);
    assert!(!created.closed);
    assert!(!created.already_exists);

    let existing = create_stream(&runtime, &stream).await;
    assert_eq!(existing.placement, placement);
    assert_eq!(existing.next_offset, 0);
    assert!(!existing.closed);
    assert!(existing.already_exists);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn head_stream_reflects_append_and_closed_state_on_owner_group() {
    let runtime = runtime(2, 8);
    let stream = BucketStreamId::new("benchcmp", "head-stream");
    let placement = runtime.locate(&stream);
    runtime
        .create_stream(CreateStreamRequest::new(stream.clone(), "text/plain"))
        .await
        .expect("create stream");

    let mut append = AppendRequest::new(stream.clone(), 3);
    append.content_type = "text/plain".to_owned();
    append.close_after = true;
    let response = runtime.append(append).await.expect("append");
    assert_eq!(response.start_offset, 0);
    assert_eq!(response.next_offset, 3);

    let head = runtime
        .head_stream(HeadStreamRequest {
            stream_id: stream,
            now_ms: 0,
            linearizable: true,
            read_index: None,
        })
        .await
        .expect("head stream");
    assert_eq!(head.placement, placement);
    assert_eq!(head.content_type, "text/plain");
    assert_eq!(head.tail_offset, 3);
    assert!(head.closed);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_stream_returns_payload_slice_from_owner_group() {
    let runtime = runtime(2, 8);
    let stream = BucketStreamId::new("benchcmp", "read-stream");
    let placement = runtime.locate(&stream);
    create_stream(&runtime, &stream).await;
    append_bytes(&runtime, &stream, b"abcdefg").await;

    let read = runtime
        .read_stream(read_req(stream.clone(), 2, 3))
        .await
        .expect("read stream");
    assert_eq!(read.placement, placement);
    assert_eq!(read.offset, 2);
    assert_eq!(read.next_offset, 5);
    assert_eq!(read.payload, b"cde");
    assert!(!read.up_to_date);
    assert!(!read.closed);

    let tail = runtime
        .read_stream(read_req(stream, 7, 16))
        .await
        .expect("tail read");
    assert_eq!(tail.next_offset, 7);
    assert!(tail.payload.is_empty());
    assert!(tail.up_to_date);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flush_cold_publishes_chunk_metadata_on_owner_group() {
    let runtime = runtime(2, 8);
    let stream = BucketStreamId::new("benchcmp", "cold-runtime");
    let placement = runtime.locate(&stream);
    create_stream(&runtime, &stream).await;
    append_bytes(&runtime, &stream, b"abcdef").await;

    let flushed = runtime
        .flush_cold(FlushColdRequest {
            cold_generation: live_cold_generation(&runtime, &stream).await,
            stream_id: stream.clone(),
            chunk: ColdChunkRef {
                start_offset: 0,
                end_offset: 4,
                s3_path: "s3://bucket/cold-runtime/000000".to_owned(),
                object_size: 4,
                ..Default::default()
            },
            upload: crate::ProposedUpload::new(crate::UploadFence::Unreplicated),
        })
        .await
        .expect("flush cold");
    assert_eq!(flushed.placement, placement);
    assert_eq!(flushed.hot_start_offset, 4);

    let hot = runtime
        .read_stream(read_req(stream.clone(), 4, 16))
        .await
        .expect("hot read");
    assert_eq!(hot.payload, b"ef");

    let err = runtime
        .read_stream(read_req(stream, 0, 16))
        .await
        .expect_err("cold read needs store");
    match err {
        RuntimeError::GroupEngine { error, .. } => {
            assert_eq!(error.code(), Some(StreamErrorCode::InvalidColdFlush));
            assert_eq!(error.next_offset(), Some(6));
        }
        other => panic!("expected cold read error, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flush_cold_once_uploads_outside_group_and_reads_back() {
    let cold_store = Arc::new(memory_cold_store());
    let runtime = spawn_with_cold_store(RuntimeConfig::new(2, 8), cold_store);
    let stream = BucketStreamId::new("benchcmp", "cold-once");
    create_stream(&runtime, &stream).await;
    append_bytes(&runtime, &stream, b"abcdef").await;

    let flushed = runtime
        .flush_cold_once(PlanColdFlushRequest {
            stream_id: stream.clone(),
            min_hot_bytes: 4,
            max_flush_bytes: 4,
        })
        .await
        .expect("flush once")
        .expect("candidate flushed");
    assert_eq!(flushed.hot_start_offset, 4);
    let metrics = runtime.metrics().snapshot();
    assert_eq!(metrics.cold_flush_uploads, 1);
    assert_eq!(metrics.cold_flush_upload_bytes, 4);
    assert_eq!(metrics.cold_pack_uploads, 0);
    assert_eq!(metrics.cold_flush_publishes, 1);
    assert_eq!(metrics.cold_flush_publish_bytes, 4);
    assert_eq!(metrics.cold_orphan_cleanup_attempts, 0);

    let read = runtime
        .read_stream(read_req(stream, 0, 6))
        .await
        .expect("read cold and hot");
    assert_eq!(read.payload, b"abcdef");
    assert_eq!(read.next_offset, 6);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flush_cold_group_batch_once_publishes_multiple_chunks() {
    let cold_store = Arc::new(memory_cold_store());
    let runtime = spawn_with_cold_store(RuntimeConfig::new(2, 8), cold_store);
    let stream = BucketStreamId::new("benchcmp", "cold-batch");
    let placement = runtime.locate(&stream);
    create_stream(&runtime, &stream).await;
    append_bytes(&runtime, &stream, b"abcd").await;

    let flushed = runtime
        .flush_cold_group_batch_once(
            placement.raft_group_id,
            PlanGroupColdFlushRequest {
                min_hot_bytes: 1,
                max_flush_bytes: 1,
                max_batch_bytes: 4,
                pressure: None,
                max_hot_age: None,
            },
            4,
        )
        .await
        .expect("flush batch");
    assert_eq!(flushed.len(), 4);
    assert!(
        flushed
            .iter()
            .all(|response| response.placement == placement)
    );
    assert_eq!(
        flushed
            .iter()
            .map(|response| response.hot_start_offset)
            .collect::<Vec<_>>(),
        vec![1, 2, 3, 4]
    );

    let metrics = runtime.metrics().snapshot();
    assert_eq!(metrics.cold_flush_uploads, 1);
    assert_eq!(metrics.cold_flush_upload_bytes, 4);
    assert_eq!(metrics.cold_pack_uploads, 1);
    assert_eq!(metrics.cold_pack_bytes, 4);
    assert_eq!(metrics.cold_pack_slices, 4);
    assert_eq!(metrics.cold_flush_publishes, 4);
    assert_eq!(metrics.cold_flush_publish_bytes, 4);
    assert_eq!(metrics.cold_hot_bytes, 0);

    let snapshot = runtime
        .snapshot_group(placement.raft_group_id)
        .await
        .expect("snapshot group");
    let entry = snapshot
        .stream_snapshot
        .streams
        .iter()
        .find(|entry| entry.metadata.stream_id == stream)
        .expect("stream snapshot");
    assert_eq!(entry.cold_chunks.len(), 4);
    assert!(
        entry
            .cold_chunks
            .iter()
            .all(|chunk| chunk.shared_object && chunk.object_size == 4)
    );
    assert_eq!(
        entry
            .cold_chunks
            .iter()
            .map(|chunk| chunk.object_offset)
            .collect::<Vec<_>>(),
        vec![0, 1, 2, 3]
    );
    assert!(entry.payload.is_empty());

    let read = runtime
        .read_stream(read_req(stream, 0, 4))
        .await
        .expect("read cold chunks");
    assert_eq!(read.payload, b"abcd");
    assert_eq!(read.next_offset, 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn packed_cold_object_survives_until_last_stream_is_deleted() {
    let cold_store = Arc::new(memory_cold_store());
    let runtime = spawn_with_cold_store(RuntimeConfig::new(2, 8), cold_store.clone());
    let group_id = RaftGroupId(3);
    let first = stream_on_group(&runtime, group_id, "pack-first");
    let second = stream_on_group(&runtime, group_id, "pack-second");
    assert_ne!(first, second);
    for (stream, payload) in [(&first, b"abcd".as_slice()), (&second, b"efgh".as_slice())] {
        create_stream(&runtime, stream).await;
        append_bytes(&runtime, stream, payload).await;
    }

    let flushed = runtime
        .flush_cold_group_batch_once(
            group_id,
            PlanGroupColdFlushRequest {
                min_hot_bytes: 4,
                max_flush_bytes: 4,
                max_batch_bytes: 8,
                pressure: None,
                max_hot_age: None,
            },
            8,
        )
        .await
        .expect("flush shared pack");
    assert_eq!(flushed.len(), 2);
    assert_eq!(runtime.metrics().snapshot().cold_flush_uploads, 1);

    let snapshot = runtime
        .snapshot_group(group_id)
        .await
        .expect("snapshot packed group");
    let chunks = snapshot
        .stream_snapshot
        .streams
        .iter()
        .filter_map(|entry| entry.cold_chunks.first().cloned())
        .collect::<Vec<_>>();
    assert_eq!(chunks.len(), 2);
    assert_eq!(chunks[0].s3_path, chunks[1].s3_path);

    runtime
        .delete_stream(DeleteStreamRequest {
            stream_id: first,
            now_ms: 0,
            if_incarnation: None,
        })
        .await
        .expect("delete first packed stream");
    runtime
        .run_cold_gc_all_groups_once(256)
        .await
        .expect("gc first packed stream");
    assert_eq!(
        cold_store
            .read_chunk_range(&chunks[1], chunks[1].start_offset, 4)
            .await
            .expect("shared pack remains readable"),
        b"efgh"
    );

    runtime
        .delete_stream(DeleteStreamRequest {
            stream_id: second,
            now_ms: 0,
            if_incarnation: None,
        })
        .await
        .expect("delete second packed stream");
    runtime
        .run_cold_gc_all_groups_once(256)
        .await
        .expect("gc final packed stream");
    cold_store
        .read_chunk_range(&chunks[1], chunks[1].start_offset, 4)
        .await
        .expect_err("the reclaimed cold chunk is no longer readable");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cold_packs_are_bucket_scoped_erasure_domains_within_one_raft_group() {
    let cold_store = Arc::new(memory_cold_store());
    let runtime = spawn_with_cold_store(RuntimeConfig::new(2, 8), cold_store.clone());
    let group_id = RaftGroupId(3);
    let bucket_a = "erasure-a";
    let bucket_b = "erasure-b";
    let streams = [
        stream_in_bucket_on_group(&runtime, group_id, bucket_a, "a-first"),
        stream_in_bucket_on_group(&runtime, group_id, bucket_a, "a-second"),
        stream_in_bucket_on_group(&runtime, group_id, bucket_b, "b-first"),
        stream_in_bucket_on_group(&runtime, group_id, bucket_b, "b-second"),
    ];
    for (index, stream) in streams.iter().enumerate() {
        create_stream(&runtime, stream).await;
        append_bytes(
            &runtime,
            stream,
            &[b'a' + u8::try_from(index).expect("small index"); 4],
        )
        .await;
    }

    let flushed = runtime
        .flush_cold_group_batch_once(
            group_id,
            PlanGroupColdFlushRequest {
                min_hot_bytes: 4,
                max_flush_bytes: 4,
                max_batch_bytes: 16,
                pressure: None,
                max_hot_age: None,
            },
            16,
        )
        .await
        .expect("flush bucket-scoped packs");
    assert_eq!(flushed.len(), 4);
    assert_eq!(runtime.metrics().snapshot().cold_flush_uploads, 2);

    let snapshot = runtime
        .snapshot_group(group_id)
        .await
        .expect("snapshot packed group");
    let chunk_for = |stream: &BucketStreamId| {
        snapshot
            .stream_snapshot
            .streams
            .iter()
            .find(|entry| entry.metadata.stream_id == *stream)
            .and_then(|entry| entry.cold_chunks.first())
            .cloned()
            .expect("cold chunk")
    };
    let a_chunks = streams[..2].iter().map(chunk_for).collect::<Vec<_>>();
    let b_chunks = streams[2..].iter().map(chunk_for).collect::<Vec<_>>();
    assert_eq!(a_chunks[0].s3_path, a_chunks[1].s3_path);
    assert_eq!(b_chunks[0].s3_path, b_chunks[1].s3_path);
    assert_ne!(a_chunks[0].s3_path, b_chunks[0].s3_path);
    assert!(a_chunks[0].s3_path.starts_with("erasure-a/_packs/"));
    assert!(b_chunks[0].s3_path.starts_with("erasure-b/_packs/"));

    let purge = runtime
        .purge_bucket_all_groups(&PurgeBucketRequest {
            bucket_id: bucket_a.to_owned(),
            now_ms: 10_000,
        })
        .await
        .expect("purge first bucket");
    assert_eq!(purge.removed_streams, 2);
    assert_eq!(purge.pending_cold_gc_entries, 3);
    runtime
        .run_cold_gc_all_groups_once(256)
        .await
        .expect("reclaim first bucket");
    let proof = runtime
        .purge_bucket_all_groups(&PurgeBucketRequest {
            bucket_id: bucket_a.to_owned(),
            now_ms: 10_000,
        })
        .await
        .expect("prove first bucket absence");
    assert_eq!(proof.pending_cold_gc_entries, 0);
    cold_store
        .read_chunk_range(&a_chunks[0], a_chunks[0].start_offset, 4)
        .await
        .expect_err("the reclaimed cold chunk is no longer readable");
    assert_eq!(
        cold_store
            .read_chunk_range(&b_chunks[0], b_chunks[0].start_offset, 4)
            .await
            .expect("other bucket pack remains readable"),
        b"cccc"
    );
}

async fn node_hot_bytes(runtime: &ShardRuntime, group_count: u32) -> u64 {
    let mut total = 0u64;
    for group_id in 0..group_count {
        let snapshot = runtime
            .snapshot_group(RaftGroupId(group_id))
            .await
            .expect("snapshot group");
        total = total.saturating_add(
            snapshot
                .stream_snapshot
                .streams
                .iter()
                .map(|entry| u64::try_from(entry.payload.len()).expect("len fits u64"))
                .sum::<u64>(),
        );
    }
    total
}

/// bounded-stream-state F10: node pressure with many small groups (each far
/// below flush_size) brings node hot bytes under three quarters of the
/// watermark by draining the largest streams, instead of being a no-op for
/// small groups or flushing every stream that holds a byte.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn node_pressure_drains_small_groups_below_the_watermark() {
    const GROUPS: u32 = 8;
    const FLUSH_SIZE: usize = 8 * 1024;
    const WATERMARK: u64 = 10 * 1024;
    let cold_store = Arc::new(memory_cold_store());
    let runtime = spawn_with_cold_store(RuntimeConfig::new(2, GROUPS as usize), cold_store);
    for group_id in 0..GROUPS {
        for (index, len) in [256usize, 512, 768].into_iter().enumerate() {
            let stream = stream_on_group(
                &runtime,
                RaftGroupId(group_id),
                &format!("pressure-{index}"),
            );
            create_stream(&runtime, &stream).await;
            append_bytes(&runtime, &stream, &vec![b'p'; len]).await;
        }
    }
    let before = node_hot_bytes(&runtime, GROUPS).await;
    assert_eq!(before, u64::from(GROUPS) * 1536);
    assert!(before >= WATERMARK);

    // Without pressure, groups far below flush_size plan nothing.
    let request = PlanGroupColdFlushRequest {
        min_hot_bytes: FLUSH_SIZE,
        max_flush_bytes: FLUSH_SIZE,
        max_batch_bytes: FLUSH_SIZE,
        pressure: None,
        max_hot_age: None,
    };
    assert_eq!(
        runtime
            .flush_cold_all_groups_once_bounded(request.clone(), 1)
            .await
            .expect("flush pass"),
        0
    );

    let target = WATERMARK / 4 * 3;
    let flushed = runtime
        .flush_cold_all_groups_once_bounded(
            PlanGroupColdFlushRequest {
                pressure: Some(ColdFlushPressure {
                    node_hot_bytes: before,
                    node_target_bytes: target,
                }),
                ..request
            },
            1,
        )
        .await
        .expect("pressure pass");
    let after = node_hot_bytes(&runtime, GROUPS).await;
    assert!(after <= target, "node hot {after} above target {target}");
    // Largest first: each group flushed only its largest stream.
    assert_eq!(flushed, usize::try_from(GROUPS).expect("fits"));
    assert_eq!(after, u64::from(GROUPS) * 768);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn all_stale_packed_candidates_reclaim_unpublished_object() {
    let cold_store = Arc::new(memory_cold_store());
    let events = Arc::new(Mutex::new(Vec::new()));
    let observed = events.clone();
    cold_store.set_observer(move |event| {
        observed.lock().expect("event mutex").push(event);
    });
    let runtime = spawn_with_cold_store(RuntimeConfig::new(2, 8), cold_store);
    let group_id = RaftGroupId(3);
    let streams = [
        stream_on_group(&runtime, group_id, "stale-pack-first"),
        stream_on_group(&runtime, group_id, "stale-pack-second"),
    ];
    for stream in &streams {
        create_stream(&runtime, stream).await;
        append_bytes(&runtime, stream, b"abcd").await;
    }
    let candidates = runtime
        .plan_next_cold_flush_batch(
            group_id,
            PlanGroupColdFlushRequest {
                min_hot_bytes: 4,
                max_flush_bytes: 4,
                max_batch_bytes: 8,
                pressure: None,
                max_hot_age: None,
            },
            8,
        )
        .await
        .expect("plan shared pack");
    assert_eq!(candidates.len(), 2);

    for stream in &streams {
        runtime
            .delete_stream(DeleteStreamRequest {
                stream_id: stream.clone(),
                now_ms: 0,
                if_incarnation: None,
            })
            .await
            .expect("delete planned stream");
        create_stream(&runtime, stream).await;
        append_bytes(&runtime, stream, b"new!").await;
    }
    assert!(
        runtime
            .flush_cold_candidates_batch(candidates)
            .await
            .expect("stale pack is classified")
            .is_empty()
    );

    let events = events.lock().expect("event mutex");
    let written = events.iter().find_map(|event| match event {
        ColdStoreEvent::WriteChunkComplete { path, .. } if path.starts_with("benchcmp/_packs/") => {
            Some(path)
        }
        _ => None,
    });
    let deleted = events.iter().find_map(|event| match event {
        ColdStoreEvent::DeleteChunkComplete { path } if path.starts_with("benchcmp/_packs/") => {
            Some(path)
        }
        _ => None,
    });
    assert!(written.is_some());
    assert_eq!(written, deleted);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cold_gc_worker_physically_reclaims_deleted_stream_chunks() {
    let cold_store = Arc::new(memory_cold_store());
    let runtime = spawn_with_cold_store(RuntimeConfig::new(2, 8), cold_store.clone());
    let stream = BucketStreamId::new("benchcmp", "cold-gc");
    create_stream(&runtime, &stream).await;
    append_bytes(&runtime, &stream, b"abcd").await;
    let chunk = ColdChunkRef {
        start_offset: 0,
        end_offset: 4,
        // C7/F14g: stream GC deletes the names its incarnation owns.
        s3_path: new_cold_chunk_path_in_generation(
            &stream,
            live_cold_generation(&runtime, &stream).await,
            0,
            4,
        ),
        object_size: 4,
        ..Default::default()
    };
    cold_store
        .write_chunk(&chunk.s3_path, b"abcd")
        .await
        .expect("write cold chunk");
    runtime
        .flush_cold(FlushColdRequest {
            cold_generation: live_cold_generation(&runtime, &stream).await,
            stream_id: stream.clone(),
            chunk: chunk.clone(),
            upload: crate::ProposedUpload::new(crate::UploadFence::Unreplicated),
        })
        .await
        .expect("flush cold");

    assert!(
        cold_store
            .read_chunk_range(&chunk, chunk.start_offset, 4)
            .await
            .is_ok(),
        "chunk must exist before GC"
    );

    runtime
        .delete_stream(DeleteStreamRequest {
            stream_id: stream.clone(),
            now_ms: 0,
            if_incarnation: None,
        })
        .await
        .expect("delete stream");

    // A GC tick reclaims exactly the one queued prefix and drains the queue.
    let reclaimed = runtime
        .run_cold_gc_all_groups_once(256)
        .await
        .expect("run cold gc");
    assert_eq!(reclaimed, 1);
    assert_eq!(runtime.metrics().snapshot().cold_gc_reclaimed, 1);

    // The physical object is gone, and a second tick finds nothing to do.
    assert!(
        cold_store
            .read_chunk_range(&chunk, chunk.start_offset, 4)
            .await
            .is_err(),
        "chunk must be physically reclaimed after GC"
    );
    assert_eq!(
        runtime
            .run_cold_gc_all_groups_once(256)
            .await
            .expect("idempotent gc tick"),
        0
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn purge_report_proves_cold_gc_queue_is_empty_only_after_reclamation() {
    let cold_store = Arc::new(memory_cold_store());
    let runtime = spawn_with_cold_store(RuntimeConfig::new(2, 8), cold_store.clone());
    let stream = BucketStreamId::new("offboard-tenant", "cold-payload");
    create_stream(&runtime, &stream).await;
    append_bytes(&runtime, &stream, b"abcd").await;
    let chunk = ColdChunkRef {
        start_offset: 0,
        end_offset: 4,
        // C7/F14g: stream GC deletes the names its incarnation owns.
        s3_path: new_cold_chunk_path_in_generation(
            &stream,
            live_cold_generation(&runtime, &stream).await,
            0,
            4,
        ),
        object_size: 4,
        ..Default::default()
    };
    cold_store
        .write_chunk(&chunk.s3_path, b"abcd")
        .await
        .expect("write cold chunk");
    runtime
        .flush_cold(FlushColdRequest {
            cold_generation: live_cold_generation(&runtime, &stream).await,
            stream_id: stream,
            chunk: chunk.clone(),
            upload: crate::ProposedUpload::new(crate::UploadFence::Unreplicated),
        })
        .await
        .expect("flush cold");

    let purge = runtime
        .purge_bucket_all_groups(&PurgeBucketRequest {
            bucket_id: "offboard-tenant".to_owned(),
            now_ms: 10_000,
        })
        .await
        .expect("purge bucket");
    assert_eq!(purge.removed_streams, 1);
    assert_eq!(purge.pending_cold_gc_entries, 1);

    runtime
        .run_cold_gc_all_groups_once(256)
        .await
        .expect("reclaim cold payload");
    let proof = runtime
        .purge_bucket_all_groups(&PurgeBucketRequest {
            bucket_id: "offboard-tenant".to_owned(),
            now_ms: 10_000,
        })
        .await
        .expect("prove purge");
    assert_eq!(proof.removed_streams, 0);
    assert_eq!(proof.pending_cold_gc_entries, 0);
    cold_store
        .read_chunk_range(&chunk, chunk.start_offset, 4)
        .await
        .expect_err("the reclaimed cold chunk is no longer readable");
}

/// Publishes two 4-byte cold chunks, `{name}-0` and `{name}-4`, over the
/// first 8 bytes of `stream`, in its live cold generation.
async fn flush_two_chunks(
    runtime: &ShardRuntime,
    cold_store: &ColdStore,
    stream: &BucketStreamId,
    name: &str,
) {
    for (start, end, payload) in [(0, 4, b"abcd".as_slice()), (4, 8, b"efgh".as_slice())] {
        let chunk = ColdChunkRef {
            start_offset: start,
            end_offset: end,
            s3_path: format!("{}/chunks/{name}-{start}.bin", stream.stream_id),
            object_size: 4,
            ..Default::default()
        };
        cold_store
            .write_chunk(&chunk.s3_path, payload)
            .await
            .expect("write input chunk");
        runtime
            .flush_cold(FlushColdRequest {
                cold_generation: live_cold_generation(runtime, stream).await,
                stream_id: stream.clone(),
                chunk,
                upload: crate::ProposedUpload::new(crate::UploadFence::Unreplicated),
            })
            .await
            .expect("flush input chunk");
    }
}

/// A compaction pass whose input chunks are no longer in the stream's cold
/// index (the stream was recreated and its new index holds other chunks)
/// deletes the replacement it wrote and goes on with the next stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_cold_compaction_deletes_its_replacement_and_goes_on() {
    let cold_store = Arc::new(memory_cold_store());
    let runtime = spawn_with_cold_store(RuntimeConfig::new(2, 8), cold_store.clone());
    let stale_group = RaftGroupId(1);
    let live_group = RaftGroupId(2);
    let stale = stream_on_group(&runtime, stale_group, "stale-compact");
    let live = stream_on_group(&runtime, live_group, "live-compact");
    for stream in [&stale, &live] {
        create_stream(&runtime, stream).await;
        append_bytes(&runtime, stream, b"abcdefgh").await;
        flush_two_chunks(&runtime, &cold_store, stream, "old").await;
    }
    for group in [stale_group, live_group] {
        runtime
            .repair_cold_index_group_once(group, 16)
            .await
            .expect("repair step");
    }
    assert_eq!(runtime.compaction_debt_pages(), 2);

    // The recorded debt names the stale stream's first incarnation. Its
    // second one indexes other chunks over the same offsets.
    let stale_generation = live_cold_generation(&runtime, &stale).await;
    runtime
        .delete_stream(DeleteStreamRequest {
            stream_id: stale.clone(),
            now_ms: 0,
            if_incarnation: None,
        })
        .await
        .expect("delete stream");
    create_stream(&runtime, &stale).await;
    append_bytes(&runtime, &stale, b"abcdefgh").await;
    flush_two_chunks(&runtime, &cold_store, &stale, "new").await;
    assert_ne!(
        live_cold_generation(&runtime, &stale).await,
        stale_generation
    );

    let events = Arc::new(Mutex::new(Vec::new()));
    let observed = events.clone();
    cold_store.set_observer(move |event| {
        observed.lock().expect("event mutex").push(event);
    });
    assert_eq!(
        runtime
            .compact_cold_once(8, 16, 2, 0)
            .await
            .expect("a stale input does not stop the pass"),
        1
    );

    let stale_dir = crate::cold_store::cold_chunk_dir(&stale, stale_generation);
    let events = events.lock().expect("event mutex").clone();
    let written = events
        .iter()
        .find_map(|event| match event {
            ColdStoreEvent::WriteChunkComplete { path, .. } if path.starts_with(&stale_dir) => {
                Some(path.clone())
            }
            _ => None,
        })
        .expect("the stale stream's replacement was written");
    assert!(
        events.iter().any(|event| matches!(
            event,
            ColdStoreEvent::DeleteChunkComplete { path } if *path == written
        )),
        "the stale replacement was not deleted: {events:?}"
    );
    let read = runtime
        .read_stream(read_req(live, 0, 8))
        .await
        .expect("read compacted stream");
    assert_eq!(read.payload, b"abcdefgh");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cold_compaction_preserves_reads_and_reclaims_inputs_after_grace() {
    let cold_store = Arc::new(memory_cold_store());
    let runtime = spawn_with_cold_store(RuntimeConfig::new(2, 8), cold_store.clone());
    let stream = BucketStreamId::new("benchcmp", "compact-runtime");
    create_stream(&runtime, &stream).await;
    append_bytes(&runtime, &stream, b"abcdefgh").await;
    // G1: the cold GC deletes a compacted input only under the name the
    // flush worker gives it.
    let generation = live_cold_generation(&runtime, &stream).await;
    let input_paths = [(0, 4), (4, 8)]
        .map(|(start, end)| new_cold_chunk_path_in_generation(&stream, generation, start, end));
    for ((start, end, payload), path) in [(0, 4, b"abcd".as_slice()), (4, 8, b"efgh".as_slice())]
        .into_iter()
        .zip(&input_paths)
    {
        let chunk = ColdChunkRef {
            start_offset: start,
            end_offset: end,
            s3_path: path.clone(),
            object_size: end - start,
            ..Default::default()
        };
        cold_store
            .write_chunk(&chunk.s3_path, payload)
            .await
            .expect("write input chunk");
        runtime
            .flush_cold(FlushColdRequest {
                cold_generation: live_cold_generation(&runtime, &stream).await,
                stream_id: stream.clone(),
                chunk,
                upload: crate::ProposedUpload::new(crate::UploadFence::Unreplicated),
            })
            .await
            .expect("flush input chunk");
    }

    // F14d: chunks published outside the flush worker record no debt, so
    // the compactor finds nothing until the repair cursor reads the
    // stream's pages, and discovery issues no LIST either way.
    let lists_before = cold_store.list_request_count();
    assert_eq!(
        runtime
            .compact_cold_once(8, 16, 1, 0)
            .await
            .expect("compact without debt"),
        0
    );
    let group = runtime.locate(&stream).raft_group_id;
    runtime
        .repair_cold_index_group_once(group, 16)
        .await
        .expect("repair step");
    assert_eq!(runtime.compaction_debt_pages(), 1);
    let lists_before_compaction = cold_store.list_request_count();
    assert_eq!(
        runtime
            .compact_cold_once(8, 16, 1, 0)
            .await
            .expect("compact cold chunks"),
        1
    );
    assert_eq!(cold_store.list_request_count(), lists_before_compaction);
    assert_eq!(lists_before_compaction, lists_before);
    // The small replacement is debt again; the next pass finds nothing left
    // to merge and drops it.
    assert_eq!(runtime.compaction_debt_pages(), 1);
    assert_eq!(
        runtime
            .compact_cold_once(8, 16, 1, 0)
            .await
            .expect("drain debt"),
        0
    );
    assert_eq!(runtime.compaction_debt_pages(), 0);
    let read = runtime
        .read_stream(read_req(stream.clone(), 0, 8))
        .await
        .expect("read compacted stream");
    assert_eq!(read.payload, b"abcdefgh");
    assert_eq!(
        runtime
            .run_cold_gc_all_groups_once(256)
            .await
            .expect("reclaim compacted inputs"),
        1
    );
    for (start, path) in [0, 4].into_iter().zip(&input_paths) {
        let old = ColdChunkRef {
            start_offset: start,
            end_offset: start + 4,
            s3_path: path.clone(),
            object_size: 4,
            ..Default::default()
        };
        cold_store
            .read_chunk_range(&old, old.start_offset, 4)
            .await
            .expect_err("the compacted input chunk is reclaimed");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_cold_flush_batch_after_delete_recreate_is_classified_for_cleanup() {
    let cold_store = Arc::new(memory_cold_store());
    let runtime = spawn_with_cold_store(RuntimeConfig::new(2, 8), cold_store);
    let stream = BucketStreamId::new("benchcmp", "stale-cold-runtime");
    let placement = runtime.locate(&stream);
    create_stream(&runtime, &stream).await;
    append_bytes(&runtime, &stream, b"abcdefghijklmnopqr").await;
    let candidates = runtime
        .plan_next_cold_flush_batch(
            placement.raft_group_id,
            PlanGroupColdFlushRequest {
                min_hot_bytes: 18,
                max_flush_bytes: 18,
                max_batch_bytes: 18,
                pressure: None,
                max_hot_age: None,
            },
            1,
        )
        .await
        .expect("plan candidate");
    assert_eq!(candidates.len(), 1);

    runtime
        .delete_stream(DeleteStreamRequest {
            stream_id: stream.clone(),
            now_ms: 0,
            if_incarnation: None,
        })
        .await
        .expect("delete old stream");
    create_stream(&runtime, &stream).await;
    append_bytes(&runtime, &stream, b"abcdefghijklmnopq").await;

    let flushed = runtime
        .flush_cold_candidates_batch(candidates)
        .await
        .expect("stale candidate should be skipped");
    assert!(flushed.is_empty());
    let metrics = runtime.metrics().snapshot();
    assert_eq!(metrics.cold_flush_uploads, 1);
    assert_eq!(metrics.cold_flush_publishes, 0);
    assert_eq!(metrics.cold_orphan_cleanup_attempts, 0);
    assert_eq!(metrics.cold_orphan_cleanup_errors, 0);

    let read = runtime
        .read_stream(read_req(stream, 0, 32))
        .await
        .expect("read recreated stream");
    assert_eq!(read.payload, b"abcdefghijklmnopq");
    assert_eq!(read.next_offset, 17);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cold_write_admission_rejects_new_bytes_until_flush_catches_up() {
    let cold_store = Arc::new(memory_cold_store());
    let runtime = spawn_with_cold_store(
        RuntimeConfig::new(2, 8).with_cold_max_hot_bytes_per_group(Some(4)),
        cold_store,
    );
    // F6c: admission counts real hot bytes (payload only for binary).
    let stream = BucketStreamId::new("benchcmp", "cold-admission");
    create_stream(&runtime, &stream).await;
    append_bytes(&runtime, &stream, b"abcd").await;

    let err = runtime
        .append(AppendRequest::from_bytes(stream.clone(), b"e".to_vec()))
        .await
        .expect_err("append should be backpressured");
    match err {
        RuntimeError::GroupEngine {
            error:
                GroupEngineError::Infra(GroupInfraError::ColdBackpressure {
                    stream_id,
                    before_group_hot_bytes,
                    after_group_hot_bytes,
                    limit,
                    ..
                }),
            ..
        } => {
            assert_eq!(stream_id, stream);
            assert_eq!(before_group_hot_bytes, 4);
            assert_eq!(after_group_hot_bytes, 5);
            assert_eq!(limit, 4);
        }
        other => panic!("expected cold backpressure, got {other:?}"),
    }
    let metrics = runtime.metrics().snapshot();
    let group_index = usize::try_from(runtime.locate(&stream).raft_group_id.0).unwrap();
    assert_eq!(metrics.accepted_appends, 1);
    assert_eq!(metrics.cold_hot_bytes, 4);
    assert_eq!(metrics.per_group_cold_hot_bytes[group_index], 4);
    assert_eq!(metrics.cold_hot_group_bytes_max, 4);
    assert_eq!(metrics.cold_hot_stream_bytes_max, 4);
    assert_eq!(metrics.cold_backpressure_events, 1);
    assert_eq!(metrics.per_group_cold_backpressure_events[group_index], 1);
    assert_eq!(metrics.cold_backpressure_bytes, 1);

    runtime
        .flush_cold_once(PlanColdFlushRequest {
            stream_id: stream.clone(),
            min_hot_bytes: 4,
            max_flush_bytes: 4,
        })
        .await
        .expect("flush once")
        .expect("candidate flushed");
    let metrics_after_flush = runtime.metrics().snapshot();
    assert_eq!(metrics_after_flush.cold_hot_bytes, 0);
    assert_eq!(metrics_after_flush.cold_hot_group_bytes_max, 0);
    assert_eq!(
        metrics_after_flush.per_group_cold_hot_bytes_max[group_index], 4,
        "the diagnostic high-water mark remains monotonic"
    );

    append_bytes(&runtime, &stream, b"e").await;
    let read = runtime
        .read_stream(read_req(stream, 0, 5))
        .await
        .expect("read cold and hot");
    assert_eq!(read.payload, b"abcde");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cold_write_admission_allows_deduplicated_append_retry_at_hot_limit() {
    let cold_store = Arc::new(memory_cold_store());
    let runtime = spawn_with_cold_store(
        RuntimeConfig::new(2, 8).with_cold_max_hot_bytes_per_group(Some(4)),
        cold_store,
    );
    let stream = BucketStreamId::new("benchcmp", "cold-admission-dedup-append");
    create_stream(&runtime, &stream).await;

    let mut first = AppendRequest::from_bytes(stream.clone(), b"abcd".to_vec());
    first.producer = Some(producer("writer", 0, 0));
    runtime.append(first).await.expect("append at hot limit");

    let mut retry = AppendRequest::from_bytes(stream.clone(), b"ignored".to_vec());
    retry.producer = Some(producer("writer", 0, 0));
    let retry = runtime
        .append(retry)
        .await
        .expect("deduplicated retry should bypass cold admission");
    assert!(retry.deduplicated());
    assert_eq!(retry.start_offset, 0);
    assert_eq!(retry.next_offset, 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cold_write_admission_allows_existing_create_retry_at_hot_limit() {
    let cold_store = Arc::new(memory_cold_store());
    let runtime = spawn_with_cold_store(
        RuntimeConfig::new(2, 8).with_cold_max_hot_bytes_per_group(Some(4)),
        cold_store,
    );
    let stream = BucketStreamId::new("benchcmp", "cold-admission-existing-create");
    let mut request = CreateStreamRequest::new(stream.clone(), DEFAULT_CONTENT_TYPE);
    request.initial_payload = Bytes::from_static(b"abcd");

    runtime
        .create_stream(request.clone())
        .await
        .expect("create at hot limit");
    let retry = runtime
        .create_stream(request)
        .await
        .expect("existing create should bypass cold admission");
    assert!(retry.already_exists);
    assert_eq!(retry.next_offset, 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn raft_uncommitted_admission_disabled_by_default_lets_writes_through() {
    // Disabled admission must not interfere with the existing accept path
    // (acceptance criterion 6: existing cold behaviour unchanged when the
    // raft admission is disabled).
    let runtime =
        spawn_in_memory(RuntimeConfig::new(2, 4).with_raft_max_uncommitted_bytes_per_group(None));
    let stream = BucketStreamId::new("benchcmp", "raft-uncommitted-disabled");
    create_stream(&runtime, &stream).await;
    for _ in 0..4 {
        append_bytes(&runtime, &stream, b"payload").await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn raft_uncommitted_admission_rejects_when_incoming_would_exceed_limit() {
    // With a 4-byte cap and a 5-byte append on an empty stream, the
    // CoreWorker-level admission rejects the request before reaching the
    // actor since `current (0) + incoming (5) > limit (4)`.
    let runtime = spawn_in_memory(
        RuntimeConfig::new(2, 4).with_raft_max_uncommitted_bytes_per_group(Some(4)),
    );
    let stream = BucketStreamId::new("benchcmp", "raft-uncommitted-trip");
    create_stream(&runtime, &stream).await;

    let err = runtime
        .append(AppendRequest::from_bytes(stream.clone(), vec![b'x'; 5]))
        .await
        .expect_err("oversized append should trip raft uncommitted admission");
    match err {
        RuntimeError::GroupEngine {
            error:
                GroupEngineError::Infra(GroupInfraError::RaftUncommittedBackpressure {
                    current,
                    incoming,
                    limit,
                    ..
                }),
            ..
        } => {
            assert_eq!(current, 0);
            assert_eq!(incoming, 5);
            assert_eq!(limit, 4);
        }
        other => panic!("expected raft uncommitted backpressure, got {other:?}"),
    }

    // A within-budget append still succeeds.
    append_bytes(&runtime, &stream, b"abcd").await;

    // A single-PUT snapshot above the cap arrives whole and cannot be split:
    // on the idle group it is admitted rather than refused forever.
    runtime
        .publish_snapshot(crate::PublishSnapshotRequest {
            stream_id: stream.clone(),
            snapshot_offset: 4,
            content_type: DEFAULT_CONTENT_TYPE.to_owned(),
            payload: Bytes::from_static(b"state-above-cap"),
            cold_body: None,
            now_ms: crate::runtime::unix_time_ms(),
            expected_incarnation: None,
            if_incarnation: None,
            packed: None,
        })
        .await
        .expect("a whole snapshot above the cap is admitted on an idle group");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cold_write_admission_does_not_preempt_non_local_write_engine() {
    let factory = RecordingFactory::without_local_writes().with_cold_hot_bytes(8);
    let runtime = ShardRuntime::spawn_with_engine_factory(
        RuntimeConfig::new(2, 8).with_cold_max_hot_bytes_per_group(Some(4)),
        factory,
    )
    .expect("spawn runtime");
    let stream = BucketStreamId::new("benchcmp", "cold-admission-non-local");

    runtime
        .create_stream(CreateStreamRequest::new(
            stream.clone(),
            DEFAULT_CONTENT_TYPE,
        ))
        .await
        .expect("create reaches non-local engine");
    assert_eq!(runtime.metrics().snapshot().cold_hot_bytes, 8);

    runtime
        .append(AppendRequest::from_bytes(stream, b"x".to_vec()))
        .await
        .expect("append reaches non-local engine despite local cold backlog");

    let metrics = runtime.metrics().snapshot();
    assert_eq!(metrics.accepted_appends, 1);
    assert_eq!(metrics.cold_backpressure_events, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flush_cold_group_once_selects_stream_inside_owner_group() {
    let cold_store = Arc::new(memory_cold_store());
    let runtime = spawn_with_cold_store(RuntimeConfig::new(2, 8), cold_store);
    let group_id = RaftGroupId(3);
    let stream = stream_on_group(&runtime, group_id, "cold-group");
    create_stream(&runtime, &stream).await;
    append_bytes(&runtime, &stream, b"abcdef").await;

    let flushed = runtime
        .flush_cold_group_once(group_id, PlanGroupColdFlushRequest {
            min_hot_bytes: 4,
            max_flush_bytes: 4,
            max_batch_bytes: 4,
            pressure: None,
            max_hot_age: None,
        })
        .await
        .expect("flush group")
        .expect("candidate flushed");
    assert_eq!(flushed.hot_start_offset, 4);

    let read = runtime
        .read_stream(read_req(stream, 0, 6))
        .await
        .expect("read cold and hot");
    assert_eq!(read.payload, b"abcdef");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flush_cold_all_groups_once_bounded_flushes_multiple_groups() {
    let cold_store = Arc::new(memory_cold_store());
    let runtime = spawn_with_cold_store(RuntimeConfig::new(2, 8), cold_store);
    let first = stream_on_group(&runtime, RaftGroupId(1), "cold-bounded-a");
    let second = stream_on_group(&runtime, RaftGroupId(6), "cold-bounded-b");
    for stream in [&first, &second] {
        create_stream(&runtime, stream).await;
        append_bytes(&runtime, stream, b"abcdef").await;
    }

    let flushed = runtime
        .flush_cold_all_groups_once_bounded(
            PlanGroupColdFlushRequest {
                min_hot_bytes: 4,
                max_flush_bytes: 4,
                max_batch_bytes: 8,
                pressure: None,
                max_hot_age: None,
            },
            2,
        )
        .await
        .expect("flush all bounded");
    assert_eq!(flushed, 4);
    let metrics = runtime.metrics().snapshot();
    assert_eq!(metrics.cold_flush_uploads, 2);
    assert_eq!(metrics.cold_flush_upload_bytes, 12);
    assert_eq!(metrics.cold_pack_uploads, 2);
    assert_eq!(metrics.cold_pack_slices, 4);
    assert_eq!(metrics.cold_flush_publishes, 4);
    assert_eq!(metrics.cold_flush_publish_bytes, 12);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repeated_cold_flush_keeps_hot_bytes_bounded_while_writes_continue() {
    let cold_store = Arc::new(memory_cold_store());
    let runtime = spawn_with_cold_store(
        RuntimeConfig::new(2, 8).with_cold_max_hot_bytes_per_group(Some(16)),
        cold_store,
    );
    let streams = [
        stream_on_group(&runtime, RaftGroupId(0), "cold-steady-a"),
        stream_on_group(&runtime, RaftGroupId(3), "cold-steady-b"),
        stream_on_group(&runtime, RaftGroupId(5), "cold-steady-c"),
        stream_on_group(&runtime, RaftGroupId(7), "cold-steady-d"),
    ];
    for stream in &streams {
        create_stream(&runtime, stream).await;
    }

    let mut expected = Vec::new();
    for round in 0..8u8 {
        let payload = vec![b'a' + round; 4];
        expected.extend_from_slice(&payload);
        for stream in &streams {
            runtime
                .append(AppendRequest::from_bytes(stream.clone(), payload.clone()))
                .await
                .expect("append while cold worker keeps up");
        }

        let metrics_before_flush = runtime.metrics().snapshot();
        assert!(
            metrics_before_flush.cold_hot_bytes <= 4 * 16,
            "hot bytes should stay within one unflushed batch per group before flush: {}",
            metrics_before_flush.cold_hot_bytes
        );

        let flushed = runtime
            .flush_cold_all_groups_once_bounded(
                PlanGroupColdFlushRequest {
                    min_hot_bytes: 4,
                    max_flush_bytes: 4,
                    max_batch_bytes: 4,
                    pressure: None,
                    max_hot_age: None,
                },
                streams.len(),
            )
            .await
            .expect("flush all bounded");
        assert_eq!(flushed, streams.len());
        let metrics_after_flush = runtime.metrics().snapshot();
        assert_eq!(
            metrics_after_flush.cold_hot_bytes, 0,
            "all newly appended bytes should be offloaded after round {round}"
        );
        assert_eq!(
            metrics_after_flush.cold_flush_uploads,
            u64::try_from((usize::from(round) + 1) * streams.len()).expect("count fits u64")
        );
        assert_eq!(metrics_after_flush.cold_orphan_cleanup_attempts, 0);
        assert_eq!(metrics_after_flush.cold_backpressure_events, 0);
    }

    for stream in streams {
        let read = runtime
            .read_stream(read_req(stream, 0, expected.len()))
            .await
            .expect("read cold-backed stream");
        assert_eq!(read.payload, expected);
        assert_eq!(read.next_offset, u64::try_from(expected.len()).unwrap());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wait_read_stream_completes_after_owner_append() {
    let runtime = runtime(2, 8);
    let stream = BucketStreamId::new("benchcmp", "wait-read");
    create_stream(&runtime, &stream).await;

    let wait = {
        let runtime = runtime.clone();
        let stream = stream.clone();
        tokio::spawn(async move {
            runtime
                .wait_read_stream(read_req(stream, 0, 16))
                .await
                .expect("wait read")
        })
    };
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    append_bytes(&runtime, &stream, b"hello").await;

    let read = tokio::time::timeout(std::time::Duration::from_secs(1), wait)
        .await
        .expect("wait read timeout")
        .expect("wait task");
    assert_eq!(read.payload, b"hello");
    assert_eq!(read.next_offset, 5);
    assert!(read.up_to_date);
    assert!(!read.closed);
    assert_eq!(runtime.metrics().snapshot().live_read_waiters, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wait_read_stream_completes_on_close_at_tail() {
    let runtime = runtime(2, 8);
    let stream = BucketStreamId::new("benchcmp", "wait-close");
    create_stream(&runtime, &stream).await;

    let wait = {
        let runtime = runtime.clone();
        let stream = stream.clone();
        tokio::spawn(async move {
            runtime
                .wait_read_stream(read_req(stream, 0, 16))
                .await
                .expect("wait read")
        })
    };
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    runtime
        .close_stream(CloseStreamRequest {
            stream_id: stream,
            stream_seq: None,
            producer: None,
            now_ms: 0,
            if_incarnation: None,
        })
        .await
        .expect("close stream");

    let read = tokio::time::timeout(std::time::Duration::from_secs(1), wait)
        .await
        .expect("wait read timeout")
        .expect("wait task");
    assert!(read.payload.is_empty());
    assert_eq!(read.next_offset, 0);
    assert!(read.up_to_date);
    assert!(read.closed);
    assert_eq!(runtime.metrics().snapshot().live_read_waiters, 0);
}

/// A delete of a stream that had expired at its clock answers that the
/// stream was already gone, but it removed the stream like any delete, so
/// the runtime wakes a reader waiting on it at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deleting_an_expired_stream_wakes_its_waiting_reader() {
    let runtime = runtime(2, 8);
    let stream = BucketStreamId::new("benchcmp", "wait-expired-delete");
    let mut create = CreateStreamRequest::new(stream.clone(), DEFAULT_CONTENT_TYPE);
    create.stream_expires_at_ms = Some(5_000);
    create.now_ms = 1;
    runtime.create_stream(create).await.expect("create stream");

    let wait = {
        let runtime = runtime.clone();
        let stream = stream.clone();
        tokio::spawn(async move { runtime.wait_read_stream(read_req(stream, 0, 16)).await })
    };
    wait_for_live_waiters(&runtime, 1).await;
    let deleted = runtime
        .delete_stream(DeleteStreamRequest {
            stream_id: stream,
            now_ms: 10_000,
            if_incarnation: None,
        })
        .await
        .expect("delete the expired stream");
    assert!(deleted.expired);

    let read = tokio::time::timeout(std::time::Duration::from_secs(1), wait)
        .await
        .expect("the waiting reader wakes")
        .expect("wait task");
    assert!(
        matches!(&read, Err(err) if err.stream_error_code() == Some(StreamErrorCode::StreamNotFound)),
        "{read:?}"
    );
    wait_for_live_waiters(&runtime, 0).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn canceled_wait_read_stream_removes_owner_waiter() {
    let runtime = runtime(2, 8);
    let stream = BucketStreamId::new("benchcmp", "wait-cancel");
    create_stream(&runtime, &stream).await;

    let wait = {
        let runtime = runtime.clone();
        let stream = stream.clone();
        tokio::spawn(async move { runtime.wait_read_stream(read_req(stream, 0, 16)).await })
    };
    wait_for_live_waiters(&runtime, 1).await;
    wait.abort();
    if let Err(err) = wait.await
        && !err.is_cancelled()
    {
        panic!("waiter failed: {err}");
    }
    wait_for_live_waiters(&runtime, 0).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_read_waiter_limit_rejects_excess_waiters_on_owner_core() {
    let runtime =
        ShardRuntime::spawn(RuntimeConfig::new(1, 1).with_live_read_max_waiters_per_core(Some(1)))
            .expect("spawn runtime");
    let stream = BucketStreamId::new("benchcmp", "wait-limit");
    create_stream(&runtime, &stream).await;

    let first = {
        let runtime = runtime.clone();
        let stream = stream.clone();
        tokio::spawn(async move { runtime.wait_read_stream(read_req(stream, 0, 16)).await })
    };
    wait_for_live_waiters(&runtime, 1).await;

    let err = runtime
        .wait_read_stream(read_req(stream.clone(), 0, 16))
        .await
        .expect_err("second waiter should hit owner-core limit");
    assert_eq!(err, RuntimeError::LiveReadBackpressure {
        core_id: CoreId(0),
        current_waiters: 1,
        limit: 1,
    });
    let snapshot = runtime.metrics().snapshot();
    assert_eq!(snapshot.live_read_waiters, 1);
    assert_eq!(snapshot.live_read_backpressure_events, 1);
    assert_eq!(snapshot.per_core_live_read_backpressure_events, vec![1]);

    first.abort();
    if let Err(err) = first.await
        && !err.is_cancelled()
    {
        panic!("first waiter failed: {err}");
    }
    wait_for_live_waiters(&runtime, 0).await;
}

#[test]
fn cancel_read_watcher_removes_group_local_waiter() {
    let stream = BucketStreamId::new("benchcmp", "watcher-cancel-local");
    let mut read_watchers = ReadWatchers::new();
    let (first_tx, _first_rx) = oneshot::channel();
    let (second_tx, _second_rx) = oneshot::channel();
    read_watchers.insert(stream.clone(), vec![
        ReadWatcher {
            waiter_id: 1,
            request: read_req(stream.clone(), 0, 16),
            response_tx: first_tx,
            incarnation: None,
        },
        ReadWatcher {
            waiter_id: 2,
            request: read_req(stream.clone(), 0, 16),
            response_tx: second_tx,
            incarnation: None,
        },
    ]);

    let metrics = Arc::new(RuntimeMetricsInner::new(1, 1));
    metrics.record_read_watchers_added(CoreId(0), 2);
    CoreWorker::cancel_read_watcher(
        &mut read_watchers,
        metrics.clone(),
        CoreId(0),
        stream.clone(),
        1,
    );

    let watcher_ids = read_watchers
        .get(&stream)
        .expect("one watcher remains")
        .iter()
        .map(|watcher| watcher.waiter_id)
        .collect::<Vec<_>>();
    assert_eq!(watcher_ids, vec![2]);
    assert_eq!(metrics.per_core_live_read_waiters[0].load_relaxed(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn notify_read_watchers_shares_identical_reads_across_watchers() {
    let factory = BlockingReadFactory::default();
    let runtime = ShardRuntime::spawn_with_engine_factory(test_config(1, 1, 8), factory.clone())
        .expect("spawn runtime");
    let stream = BucketStreamId::new("benchcmp", "watcher-shared-read");
    let placement = runtime.locate(&stream);
    let request = read_req(stream.clone(), 0, 16);
    let mut read_watchers = ReadWatchers::new();
    let (first_tx, _first_rx) = oneshot::channel();
    let (second_tx, _second_rx) = oneshot::channel();
    read_watchers.insert(stream.clone(), vec![
        ReadWatcher {
            waiter_id: 1,
            request: request.clone(),
            response_tx: first_tx,
            incarnation: None,
        },
        ReadWatcher {
            waiter_id: 2,
            request,
            response_tx: second_tx,
            incarnation: None,
        },
    ]);

    let metrics = Arc::new(RuntimeMetricsInner::new(1, 1));
    let mut engine = factory
        .create(placement, GroupEngineMetrics {
            inner: metrics.clone(),
        })
        .await
        .expect("create engine");
    let notify = {
        let stream = stream.clone();
        tokio::spawn(async move {
            CoreWorker::notify_read_watchers(
                &mut engine,
                metrics,
                Arc::new(Semaphore::new(8)),
                &mut read_watchers,
                &stream,
                placement,
            )
            .await;
            read_watchers
        })
    };
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        factory.entered.notified(),
    )
    .await
    .expect("notify issued one grouped read");
    factory.release.notify_one();
    let read_watchers = tokio::time::timeout(std::time::Duration::from_secs(1), notify)
        .await
        .expect("notify should finish after one read")
        .expect("notify task");

    let watcher_ids = read_watchers
        .get(&stream)
        .expect("pending watchers reinserted")
        .iter()
        .map(|watcher| watcher.waiter_id)
        .collect::<Vec<_>>();
    assert_eq!(watcher_ids, vec![1, 2]);
    assert_eq!(factory.read_count.load(Ordering::Relaxed), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_stream_allows_close_only_and_rejects_later_appends() {
    let runtime = runtime(2, 8);
    let stream = BucketStreamId::new("benchcmp", "close-only");
    let placement = runtime.locate(&stream);
    create_stream(&runtime, &stream).await;

    let closed = runtime
        .close_stream(CloseStreamRequest {
            stream_id: stream.clone(),
            stream_seq: None,
            producer: None,
            now_ms: 0,
            if_incarnation: None,
        })
        .await
        .expect("close stream");
    assert_eq!(closed.placement, placement);
    assert_eq!(closed.next_offset, 0);

    let err = runtime
        .append(AppendRequest::new(stream.clone(), 1))
        .await
        .expect_err("append after close rejected");
    match err {
        RuntimeError::GroupEngine { error, .. } => {
            assert_eq!(error.code(), Some(StreamErrorCode::StreamClosed));
        }
        other => panic!("expected group engine error, got {other:?}"),
    }

    let head = runtime
        .head_stream(HeadStreamRequest {
            stream_id: stream,
            now_ms: 0,
            linearizable: true,
            read_index: None,
        })
        .await
        .expect("head stream");
    assert_eq!(head.tail_offset, 0);
    assert!(head.closed);
    assert_eq!(runtime.metrics().snapshot().accepted_appends, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_stream_removes_state_on_owner_group() {
    let runtime = runtime(2, 8);
    let stream = BucketStreamId::new("benchcmp", "delete-stream");
    let placement = runtime.locate(&stream);
    create_stream(&runtime, &stream).await;
    append_bytes(&runtime, &stream, b"payload").await;

    let deleted = runtime
        .delete_stream(DeleteStreamRequest {
            stream_id: stream.clone(),
            now_ms: 0,
            if_incarnation: None,
        })
        .await
        .expect("delete stream");
    assert_eq!(deleted.placement, placement);

    let err = runtime
        .head_stream(HeadStreamRequest {
            stream_id: stream.clone(),
            now_ms: 0,
            linearizable: true,
            read_index: None,
        })
        .await
        .expect_err("head after delete rejected");
    match err {
        RuntimeError::GroupEngine { error, .. } => {
            assert_eq!(error.code(), Some(StreamErrorCode::StreamNotFound));
        }
        other => panic!("expected group engine error, got {other:?}"),
    }

    let err = runtime
        .append(AppendRequest::new(stream, 1))
        .await
        .expect_err("append after delete rejected");
    match err {
        RuntimeError::GroupEngine { error, .. } => {
            assert_eq!(error.code(), Some(StreamErrorCode::StreamNotFound));
        }
        other => panic!("expected group engine error, got {other:?}"),
    }
}

#[cfg(not(madsim))]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn thread_per_core_runtime_reaches_all_configured_cores() {
    let mut config = RuntimeConfig::new(4, 32);
    config.mailbox_capacity = 128;
    assert_eq!(config.threading, RuntimeThreading::ThreadPerCore);
    let runtime = ShardRuntime::spawn(config).expect("spawn runtime");

    let mut tasks = Vec::new();
    for index in 0..1024 {
        let runtime = runtime.clone();
        tasks.push(tokio::spawn(async move {
            let stream = BucketStreamId::new("benchcmp", format!("thread-core-{index}"));
            create_stream(&runtime, &stream).await;
            runtime
                .append(AppendRequest::new(stream, 1))
                .await
                .expect("append");
        }));
    }

    for task in tasks {
        task.await.expect("task");
    }

    let snapshot = runtime.metrics().snapshot();
    assert_eq!(snapshot.accepted_appends, 1024);
    assert!(snapshot.per_core_appends.iter().all(|value| *value > 0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn custom_group_engine_is_created_once_per_touched_group_on_owner_core() {
    let factory = RecordingFactory::default();
    let runtime = ShardRuntime::spawn_with_engine_factory(test_config(4, 32, 128), factory.clone())
        .expect("spawn runtime");

    let mut touched_groups = HashSet::new();
    for index in 0..4096 {
        let stream = BucketStreamId::new("benchcmp", format!("engine-{index}"));
        let placement = runtime.locate(&stream);
        runtime
            .create_stream(CreateStreamRequest::new(stream, DEFAULT_CONTENT_TYPE))
            .await
            .expect("create stream");
        touched_groups.insert(placement.raft_group_id);
        if touched_groups.len() == 16 {
            break;
        }
    }

    let created = factory.created();
    let created_groups = created
        .iter()
        .map(|placement| placement.raft_group_id)
        .collect::<HashSet<_>>();
    assert_eq!(created_groups, touched_groups);
    for placement in created {
        assert_eq!(
            u32::from(placement.core_id.0),
            placement.raft_group_id.0 % 4
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn background_cold_flush_skips_groups_that_cannot_accept_local_writes() {
    let factory = RecordingFactory::without_local_writes();
    let cold_store = Arc::new(memory_cold_store());
    let runtime = ShardRuntime::spawn_with_engine_factory_and_cold_store(
        test_config(2, 4, 128),
        factory.clone(),
        Some(cold_store),
    )
    .expect("spawn runtime");

    let flushed = runtime
        .flush_cold_all_groups_once_bounded(
            PlanGroupColdFlushRequest {
                min_hot_bytes: 1,
                max_flush_bytes: 1,
                max_batch_bytes: 4,
                pressure: None,
                max_hot_age: None,
            },
            4,
        )
        .await
        .expect("flush all groups");

    assert_eq!(flushed, 0);
    assert_eq!(factory.created().len(), 4);
    let metrics = runtime.metrics().snapshot();
    assert_eq!(metrics.cold_flush_uploads, 0);
    assert_eq!(metrics.cold_flush_publishes, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn warm_group_instantiates_engine_on_owner_core_without_stream_mutation() {
    let factory = RecordingFactory::default();
    let runtime = ShardRuntime::spawn_with_engine_factory(test_config(2, 4, 128), factory.clone())
        .expect("spawn runtime");

    let warmed = runtime
        .warm_group(RaftGroupId(3))
        .await
        .expect("warm group");
    assert_eq!(warmed.core_id, CoreId(1));
    assert_eq!(warmed.raft_group_id, RaftGroupId(3));

    runtime
        .warm_group(RaftGroupId(3))
        .await
        .expect("second warm is idempotent");

    let created = factory.created();
    assert_eq!(created, vec![warmed]);

    runtime.warm_all_groups().await.expect("warm all groups");
    let created_groups = factory
        .created()
        .into_iter()
        .map(|placement| placement.raft_group_id)
        .collect::<HashSet<_>>();
    assert_eq!(
        created_groups,
        [
            RaftGroupId(0),
            RaftGroupId(1),
            RaftGroupId(2),
            RaftGroupId(3)
        ]
        .into_iter()
        .collect()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn warm_all_groups_warms_owner_cores_concurrently() {
    let factory = BlockingWarmFactory::default();
    let runtime = ShardRuntime::spawn_with_engine_factory(test_config(2, 2, 128), factory.clone())
        .expect("spawn runtime");
    let blocked_entered = factory.blocked_entered.notified();
    let other_created = factory.other_created.notified();
    let warm = tokio::spawn(async move { runtime.warm_all_groups().await });

    tokio::time::timeout(Duration::from_secs(1), blocked_entered)
        .await
        .expect("group zero started warming");
    tokio::time::timeout(Duration::from_secs(1), other_created)
        .await
        .expect("other owner core should warm while group zero is blocked");

    factory.release.notify_one();
    warm.await.expect("warm task").expect("warm all groups");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn warm_all_groups_warms_groups_within_one_core_concurrently() {
    let factory = BlockingWarmFactory::default();
    let runtime = ShardRuntime::spawn_with_engine_factory(test_config(1, 2, 128), factory.clone())
        .expect("spawn runtime");
    let blocked_entered = factory.blocked_entered.notified();
    let other_created = factory.other_created.notified();
    let warm = tokio::spawn(async move { runtime.warm_all_groups().await });

    tokio::time::timeout(Duration::from_secs(1), blocked_entered)
        .await
        .expect("group zero started warming");
    tokio::time::timeout(Duration::from_secs(1), other_created)
        .await
        .expect("another group on the same core should warm concurrently");

    factory.release.notify_one();
    warm.await.expect("warm task").expect("warm all groups");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn core_worker_dispatches_other_groups_while_one_group_waits() {
    let factory = BlockingFirstCreateEngineFactory::default();
    let runtime = ShardRuntime::spawn_with_engine_factory(test_config(1, 2, 128), factory.clone())
        .expect("spawn runtime");

    let blocked_stream = stream_on_group(&runtime, RaftGroupId(0), "blocked-group");
    let free_stream = stream_on_group(&runtime, RaftGroupId(1), "free-group");
    let entered_wait = factory.entered.notified();
    let blocked_runtime = runtime.clone();
    let blocked =
        tokio::spawn(async move { create_stream(&blocked_runtime, &blocked_stream).await });

    tokio::time::timeout(std::time::Duration::from_secs(1), entered_wait)
        .await
        .expect("first group entered blocking create");

    let completed = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        create_stream(&runtime, &free_stream),
    )
    .await
    .expect("other group should complete while first group is blocked");
    assert_eq!(completed.placement.raft_group_id, RaftGroupId(1));

    factory.release.notify_one();
    blocked.await.expect("blocked task");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_read_uses_group_read_parts_fast_path() {
    let factory = BlockingReadFactory::default();
    let runtime = ShardRuntime::spawn_with_engine_factory(test_config(1, 1, 128), factory.clone())
        .expect("spawn runtime");
    let stream = BucketStreamId::new("benchcmp", "read-offload");
    create_stream(&runtime, &stream).await;

    let read = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        runtime.read_stream(read_req(stream.clone(), 0, 16)),
    )
    .await
    .expect("runtime read should not use blocking legacy read_stream")
    .expect("read stream");
    assert_eq!(read.placement.raft_group_id, RaftGroupId(0));
    assert_eq!(factory.read_count.load(Ordering::Relaxed), 1);

    let head = runtime
        .head_stream(HeadStreamRequest {
            stream_id: stream,
            now_ms: 0,
            linearizable: true,
            read_index: None,
        })
        .await
        .expect("head stream");
    assert_eq!(head.placement.raft_group_id, RaftGroupId(0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_materialization_is_bounded_without_blocking_group_actor() {
    let factory = BlockingReadFactory::block_materialization();
    let mut config = RuntimeConfig::new(1, 1);
    config.mailbox_capacity = 1;
    config.threading = RuntimeThreading::HostedTokio;
    let runtime =
        ShardRuntime::spawn_with_engine_factory(config, factory.clone()).expect("spawn runtime");
    let first_stream = BucketStreamId::new("benchcmp", "materialize-bound-1");
    let second_stream = BucketStreamId::new("benchcmp", "materialize-bound-2");
    create_stream(&runtime, &first_stream).await;
    create_stream(&runtime, &second_stream).await;

    let first_runtime = runtime.clone();
    let first_stream_for_read = first_stream.clone();
    let first_read = tokio::spawn(async move {
        first_runtime
            .read_stream(read_req(first_stream_for_read, 0, 16))
            .await
    });
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        factory.materialized.notified(),
    )
    .await
    .expect("first materialization acquired the only permit");

    let second_runtime = runtime.clone();
    let second_stream_for_read = second_stream.clone();
    let second_read = tokio::spawn(async move {
        second_runtime
            .read_stream(read_req(second_stream_for_read, 0, 16))
            .await
    });

    let head = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        runtime.head_stream(HeadStreamRequest {
            stream_id: first_stream,
            now_ms: 0,
            linearizable: true,
            read_index: None,
        }),
    )
    .await
    .expect("group actor should keep serving metadata while materialization waits")
    .expect("head stream");
    assert_eq!(head.placement.raft_group_id, RaftGroupId(0));
    assert!(!second_read.is_finished());

    factory.release.notify_one();
    let first = first_read
        .await
        .expect("first read task")
        .expect("first read");
    assert_eq!(first.payload, b"ready");
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        factory.materialized.notified(),
    )
    .await
    .expect("second materialization acquired permit after first released it");
    factory.release.notify_one();
    let second = second_read
        .await
        .expect("second read task")
        .expect("second read");
    assert_eq!(second.payload, b"ready");
}

/// A read the engine forwards to its group leader waits for the answer
/// outside the group actor, and is dropped once its caller stops waiting.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_forwarded_read_waits_outside_the_group_actor_and_ends_with_its_caller() {
    let factory = BlockingReadFactory::forward_reads();
    let runtime = ShardRuntime::spawn_with_engine_factory(test_config(1, 1, 128), factory.clone())
        .expect("spawn runtime");
    let stream = BucketStreamId::new("benchcmp", "forwarded-read");
    create_stream(&runtime, &stream).await;

    let read = tokio::spawn({
        let runtime = runtime.clone();
        let request = read_req(stream.clone(), 0, 16);
        async move { runtime.read_stream(request).await }
    });
    tokio::time::timeout(Duration::from_secs(1), factory.entered.notified())
        .await
        .expect("the read was forwarded");
    let head = tokio::time::timeout(
        Duration::from_secs(1),
        runtime.head_stream(HeadStreamRequest {
            stream_id: stream.clone(),
            now_ms: 0,
            linearizable: false,
            read_index: None,
        }),
    )
    .await
    .expect("the group actor serves the next command while the leader answers")
    .expect("head stream");
    assert_eq!(head.placement.raft_group_id, RaftGroupId(0));
    assert!(!read.is_finished());
    factory.release.notify_one();
    let read = read.await.expect("read task").expect("the leader's answer");
    assert_eq!(read.payload, b"leader");

    let abandoned = tokio::spawn({
        let runtime = runtime.clone();
        let request = read_req(stream, 0, 16);
        async move { runtime.read_stream(request).await }
    });
    tokio::time::timeout(Duration::from_secs(1), factory.entered.notified())
        .await
        .expect("the read was forwarded");
    abandoned.abort();
    tokio::time::timeout(Duration::from_secs(1), factory.forward_abandoned.notified())
        .await
        .expect("a caller that stops waiting drops its forwarded RPC");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn group_engine_errors_include_group_context_and_do_not_record_success_metrics() {
    let runtime = ShardRuntime::spawn_with_engine_factory(test_config(2, 8, 128), FailingFactory)
        .expect("spawn runtime");

    let stream = BucketStreamId::new("benchcmp", "failing-stream");
    let placement = runtime.locate(&stream);
    let err = runtime
        .append(AppendRequest::new(stream, 1))
        .await
        .expect_err("engine failure");

    assert_eq!(err, RuntimeError::GroupEngine {
        core_id: placement.core_id,
        raft_group_id: placement.raft_group_id,
        error: outcome_unknown(),
    });
    assert_eq!(runtime.metrics().snapshot().accepted_appends, 0);
}

/// A core waits only on a full group mailbox, never on an open (#741). A
/// group engine that blocks its first create fills the group's mailbox,
/// the core waits to hand it the next command, and its own mailbox fills
/// behind it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mailbox_full_events_record_owner_core_backpressure() {
    let factory = BlockingFirstCreateEngineFactory::default();
    let runtime = ShardRuntime::spawn_with_engine_factory(test_config(1, 1, 1), factory.clone())
        .expect("spawn runtime");
    let create = |name: &'static str| {
        let runtime = runtime.clone();
        tokio::spawn(async move {
            create_stream(&runtime, &BucketStreamId::new("benchcmp", name)).await
        })
    };

    let entered = factory.entered.notified();
    let first = create("backpressure-1");
    tokio::time::timeout(std::time::Duration::from_secs(1), entered)
        .await
        .expect("first create entered the blocking group engine");
    // Fills the group mailbox.
    let second = create("backpressure-2");
    wait_for_eq("group mailbox depth", 1, || {
        runtime.metrics().snapshot().group_mailbox_depth
    })
    .await;
    // Holds the core, which waits for room in the group mailbox.
    let third = create("backpressure-3");
    wait_for_eq("group mailbox full events", 1, || {
        runtime
            .metrics()
            .snapshot()
            .per_group_group_mailbox_full_events[0]
    })
    .await;
    // Fills the core mailbox.
    let fourth = create("backpressure-4");
    wait_for_mailbox_depth(&runtime, 0, 1).await;
    let fifth = create("backpressure-5");
    wait_for_mailbox_full_events(&runtime, 1).await;
    assert_eq!(
        runtime.metrics().snapshot().per_core_mailbox_full_events[0],
        1
    );

    factory.release.notify_one();
    for task in [first, second, third, fourth, fifth] {
        task.await.expect("create task");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn group_mailbox_full_events_record_inner_actor_backpressure() {
    let factory = BlockingFirstCreateEngineFactory::default();
    let runtime = ShardRuntime::spawn_with_engine_factory(test_config(1, 1, 1), factory.clone())
        .expect("spawn runtime");

    let first_runtime = runtime.clone();
    let first = tokio::spawn(async move {
        create_stream(
            &first_runtime,
            &BucketStreamId::new("benchcmp", "group-backpressure-1"),
        )
        .await
    });
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        factory.entered.notified(),
    )
    .await
    .expect("first append entered blocking group engine");

    let second_runtime = runtime.clone();
    let second = tokio::spawn(async move {
        create_stream(
            &second_runtime,
            &BucketStreamId::new("benchcmp", "group-backpressure-2"),
        )
        .await
    });
    for _ in 0..100 {
        if runtime.metrics().snapshot().group_mailbox_depth == 1 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    let third_runtime = runtime.clone();
    let third = tokio::spawn(async move {
        create_stream(
            &third_runtime,
            &BucketStreamId::new("benchcmp", "group-backpressure-3"),
        )
        .await
    });
    wait_for_group_mailbox_full_events(&runtime, 1).await;
    assert_eq!(
        runtime
            .metrics()
            .snapshot()
            .per_group_group_mailbox_full_events[0],
        1
    );

    factory.release.notify_one();
    first.await.expect("first task");
    second.await.expect("second task");
    third.await.expect("third task");
}

#[derive(Debug, Clone)]
struct RecordingFactory {
    created: Arc<Mutex<Vec<ShardPlacement>>>,
    accepts_local_writes: bool,
    cold_hot_bytes: u64,
}

impl Default for RecordingFactory {
    fn default() -> Self {
        Self {
            created: Arc::default(),
            accepts_local_writes: true,
            cold_hot_bytes: 0,
        }
    }
}

impl RecordingFactory {
    fn without_local_writes() -> Self {
        Self {
            accepts_local_writes: false,
            ..Self::default()
        }
    }

    fn with_cold_hot_bytes(mut self, bytes: u64) -> Self {
        self.cold_hot_bytes = bytes;
        self
    }

    fn created(&self) -> Vec<ShardPlacement> {
        self.created.lock().expect("lock created groups").clone()
    }
}

impl GroupEngineFactory for RecordingFactory {
    fn create<'a>(
        &'a self,
        placement: ShardPlacement,
        _metrics: GroupEngineMetrics,
    ) -> GroupEngineCreateFuture<'a> {
        Box::pin(async move {
            self.created
                .lock()
                .expect("lock created groups")
                .push(placement);
            let engine: Box<dyn GroupEngine> = Box::new(RecordingEngine {
                placement,
                commit_index: 0,
                accepts_local_writes: self.accepts_local_writes,
                cold_hot_bytes: self.cold_hot_bytes,
            });
            Ok(engine)
        })
    }
}

struct RecordingEngine {
    placement: ShardPlacement,
    commit_index: u64,
    accepts_local_writes: bool,
    cold_hot_bytes: u64,
}

#[derive(Debug, Clone)]
struct BlockingWarmFactory {
    blocked_entered: Arc<Notify>,
    other_created: Arc<Notify>,
    release: Arc<Notify>,
}

impl Default for BlockingWarmFactory {
    fn default() -> Self {
        Self {
            blocked_entered: Arc::new(Notify::new()),
            other_created: Arc::new(Notify::new()),
            release: Arc::new(Notify::new()),
        }
    }
}

impl GroupEngineFactory for BlockingWarmFactory {
    fn create<'a>(
        &'a self,
        placement: ShardPlacement,
        _metrics: GroupEngineMetrics,
    ) -> GroupEngineCreateFuture<'a> {
        Box::pin(async move {
            if placement.raft_group_id == RaftGroupId(0) {
                self.blocked_entered.notify_one();
                self.release.notified().await;
            } else {
                self.other_created.notify_one();
            }
            let engine: Box<dyn GroupEngine> = Box::new(RecordingEngine {
                placement,
                commit_index: 0,
                accepts_local_writes: true,
                cold_hot_bytes: 0,
            });
            Ok(engine)
        })
    }
}

#[derive(Clone)]
struct BlockingReadFactory {
    entered: Arc<Notify>,
    materialized: Arc<Notify>,
    release: Arc<Notify>,
    read_count: Arc<AtomicU64>,
    block_parts: bool,
    /// Every read is forwarded to a leader that answers once `release`d.
    forward_reads: bool,
    /// Notified when a forwarded read is dropped unanswered.
    forward_abandoned: Arc<Notify>,
}

impl Default for BlockingReadFactory {
    fn default() -> Self {
        Self {
            entered: Arc::new(Notify::new()),
            materialized: Arc::new(Notify::new()),
            release: Arc::new(Notify::new()),
            read_count: Arc::new(AtomicU64::new(0)),
            block_parts: false,
            forward_reads: false,
            forward_abandoned: Arc::new(Notify::new()),
        }
    }
}

impl BlockingReadFactory {
    fn block_materialization() -> Self {
        Self {
            block_parts: true,
            ..Self::default()
        }
    }

    fn forward_reads() -> Self {
        Self {
            forward_reads: true,
            ..Self::default()
        }
    }
}

/// Notifies when dropped while armed: a forwarded read dropped unanswered.
struct AbandonedForward(Option<Arc<Notify>>);

impl Drop for AbandonedForward {
    fn drop(&mut self) {
        if let Some(abandoned) = self.0.take() {
            abandoned.notify_one();
        }
    }
}

impl GroupEngineFactory for BlockingReadFactory {
    fn create<'a>(
        &'a self,
        placement: ShardPlacement,
        _metrics: GroupEngineMetrics,
    ) -> GroupEngineCreateFuture<'a> {
        Box::pin(async move {
            let engine: Box<dyn GroupEngine> = Box::new(BlockingReadEngine {
                inner: InMemoryGroupEngine::started(),
                placement,
                entered: self.entered.clone(),
                materialized: self.materialized.clone(),
                release: self.release.clone(),
                read_count: self.read_count.clone(),
                block_parts: self.block_parts,
                forward_reads: self.forward_reads,
                forward_abandoned: self.forward_abandoned.clone(),
            });
            Ok(engine)
        })
    }
}

struct BlockingReadEngine {
    inner: InMemoryGroupEngine,
    placement: ShardPlacement,
    entered: Arc<Notify>,
    materialized: Arc<Notify>,
    release: Arc<Notify>,
    read_count: Arc<AtomicU64>,
    block_parts: bool,
    forward_reads: bool,
    forward_abandoned: Arc<Notify>,
}

impl GroupEngine for BlockingReadEngine {
    fn upload_fence(&self) -> Option<crate::cold_uploads::UploadFence> {
        Some(crate::cold_uploads::UploadFence::Unreplicated)
    }

    fn route_write<'a>(
        &'a mut self,
        request: RouteWriteRequest,
        placement: ShardPlacement,
    ) -> GroupRouteWriteFuture<'a> {
        self.inner.route_write(request, placement)
    }

    fn create_stream<'a>(
        &'a mut self,
        request: CreateStreamRequest,
        placement: ShardPlacement,
        admission: ColdWriteAdmission,
    ) -> GroupCreateStreamFuture<'a> {
        self.inner.create_stream(request, placement, admission)
    }

    fn head_stream<'a>(
        &'a mut self,
        request: HeadStreamRequest,
        placement: ShardPlacement,
    ) -> GroupHeadStreamFuture<'a> {
        self.inner.head_stream(request, placement)
    }

    fn bucket_usage<'a>(&'a mut self, placement: ShardPlacement) -> GroupBucketUsageFuture<'a> {
        self.inner.bucket_usage(placement)
    }

    fn stream_usage<'a>(
        &'a mut self,
        read: ursula_stream::StreamUsageRead,
        placement: ShardPlacement,
    ) -> GroupStreamUsageFuture<'a> {
        self.inner.stream_usage(read, placement)
    }

    fn read_stream<'a>(
        &'a mut self,
        request: ReadStreamRequest,
        placement: ShardPlacement,
    ) -> GroupReadStreamFuture<'a> {
        let entered = self.entered.clone();
        let release = self.release.clone();
        let read_count = self.read_count.clone();
        Box::pin(async move {
            assert_eq!(placement, self.placement);
            read_count.fetch_add(1, Ordering::Relaxed);
            entered.notify_one();
            release.notified().await;
            Ok(ReadStreamResponse {
                placement,
                offset: request.offset,
                next_offset: request.offset,
                content_type: DEFAULT_CONTENT_TYPE.to_owned(),
                payload: Vec::new(),
                up_to_date: true,
                closed: false,
                incarnation: 0,
            })
        })
    }

    fn route_read_stream<'a>(
        &'a mut self,
        request: ReadStreamRequest,
        placement: ShardPlacement,
    ) -> GroupRouteReadStreamFuture<'a> {
        if !self.forward_reads {
            return Box::pin(async move {
                self.read_stream_parts(request, placement)
                    .await
                    .map(GroupReadRoute::Local)
            });
        }
        let entered = self.entered.clone();
        let release = self.release.clone();
        let abandoned = self.forward_abandoned.clone();
        Box::pin(async move {
            Ok(GroupReadRoute::Leader(Box::pin(async move {
                let mut abandoned = AbandonedForward(Some(abandoned));
                entered.notify_one();
                release.notified().await;
                abandoned.0 = None;
                Ok(GroupReadStreamParts::from_response(ReadStreamResponse {
                    placement,
                    offset: request.offset,
                    next_offset: request.offset.saturating_add(6),
                    content_type: DEFAULT_CONTENT_TYPE.to_owned(),
                    payload: b"leader".to_vec(),
                    up_to_date: true,
                    closed: false,
                    incarnation: 0,
                }))
            })))
        })
    }

    fn read_stream_parts<'a>(
        &'a mut self,
        request: ReadStreamRequest,
        placement: ShardPlacement,
    ) -> GroupReadStreamPartsFuture<'a> {
        let entered = self.entered.clone();
        let read_count = self.read_count.clone();
        Box::pin(async move {
            assert_eq!(placement, self.placement);
            read_count.fetch_add(1, Ordering::Relaxed);
            entered.notify_one();
            if self.block_parts {
                return Ok(GroupReadStreamParts {
                    placement,
                    offset: request.offset,
                    next_offset: request.offset.saturating_add(
                        u64::try_from(b"ready".len()).expect("payload len fits u64"),
                    ),
                    content_type: DEFAULT_CONTENT_TYPE.to_owned(),
                    up_to_date: true,
                    closed: false,
                    body: GroupReadStreamBody::Blocking {
                        entered: self.entered.clone(),
                        materialized: self.materialized.clone(),
                        release: self.release.clone(),
                        payload: b"ready".to_vec(),
                    },
                    incarnation: 0,
                });
            }
            let response = ReadStreamResponse {
                placement,
                offset: request.offset,
                next_offset: request.offset,
                content_type: DEFAULT_CONTENT_TYPE.to_owned(),
                payload: Vec::new(),
                up_to_date: true,
                closed: false,
                incarnation: 0,
            };
            Ok(GroupReadStreamParts::from_response(response))
        })
    }

    fn touch_stream_access<'a>(
        &'a mut self,
        stream_id: BucketStreamId,
        now_ms: u64,
        renew_ttl: bool,
        placement: ShardPlacement,
    ) -> GroupTouchStreamAccessFuture<'a> {
        self.inner
            .touch_stream_access(stream_id, now_ms, renew_ttl, placement)
    }

    fn close_stream<'a>(
        &'a mut self,
        request: CloseStreamRequest,
        placement: ShardPlacement,
    ) -> GroupCloseStreamFuture<'a> {
        self.inner.close_stream(request, placement)
    }

    fn delete_stream<'a>(
        &'a mut self,
        request: DeleteStreamRequest,
        placement: ShardPlacement,
    ) -> GroupDeleteStreamFuture<'a> {
        self.inner.delete_stream(request, placement)
    }

    fn append<'a>(
        &'a mut self,
        request: AppendRequest,
        placement: ShardPlacement,
        admission: ColdWriteAdmission,
    ) -> GroupAppendFuture<'a> {
        self.inner.append(request, placement, admission)
    }

    fn snapshot<'a>(&'a mut self, placement: ShardPlacement) -> GroupSnapshotFuture<'a> {
        Box::pin(async move {
            Ok(GroupSnapshot {
                placement,
                group_commit_index: 0,
                stream_snapshot: StreamSnapshot {
                    buckets: Vec::new(),
                    erased_buckets: Vec::new(),
                    streams: Vec::new(),
                    pending_cold_gc: Vec::new(),
                    next_cold_gc_seq: 0,
                    bucket_usage: Vec::new(),
                    last_created_at_ms: 0,
                    history: None,
                    format_version: ursula_stream::BACKUP_FORMAT_VERSION,
                },
                usage: ursula_stream::UsageSnapshot::default(),
            })
        })
    }

    fn install_snapshot<'a>(
        &'a mut self,
        _snapshot: GroupSnapshot,
    ) -> GroupInstallSnapshotFuture<'a> {
        Box::pin(async { Ok(()) })
    }
}

impl GroupEngine for RecordingEngine {
    fn upload_fence(&self) -> Option<crate::cold_uploads::UploadFence> {
        self.accepts_local_writes
            .then_some(crate::cold_uploads::UploadFence::Unreplicated)
    }

    fn route_write<'a>(
        &'a mut self,
        _request: RouteWriteRequest,
        _placement: ShardPlacement,
    ) -> GroupRouteWriteFuture<'a> {
        Box::pin(async {
            Ok(WriteRoute::Leader {
                early_answer: None,
                fence: crate::cold_uploads::UploadFence::Unreplicated,
            })
        })
    }

    fn bucket_usage<'a>(&'a mut self, _placement: ShardPlacement) -> GroupBucketUsageFuture<'a> {
        Box::pin(async { Ok(crate::GroupBucketUsage::default()) })
    }

    fn stream_usage<'a>(
        &'a mut self,
        _read: ursula_stream::StreamUsageRead,
        _placement: ShardPlacement,
    ) -> GroupStreamUsageFuture<'a> {
        // No state machine, so no genesis applied.
        Box::pin(async { Ok(ursula_stream::GroupUsageView::NoHistory) })
    }

    fn accepts_local_writes(&self) -> bool {
        self.accepts_local_writes
    }

    fn create_stream<'a>(
        &'a mut self,
        request: CreateStreamRequest,
        placement: ShardPlacement,
        _admission: ColdWriteAdmission,
    ) -> GroupCreateStreamFuture<'a> {
        Box::pin(async move {
            assert_eq!(placement, self.placement);
            self.commit_index = self.commit_index.saturating_add(1);
            Ok(CreateStreamResponse {
                placement,
                next_offset: u64::try_from(request.initial_payload.len())
                    .expect("payload len fits u64"),
                closed: request.close_after,
                already_exists: false,
                group_commit_index: self.commit_index,
                hot_backlog: None,
                incarnation: 0,
            })
        })
    }

    fn head_stream<'a>(
        &'a mut self,
        request: HeadStreamRequest,
        placement: ShardPlacement,
    ) -> GroupHeadStreamFuture<'a> {
        Box::pin(async move {
            assert_eq!(placement, self.placement);
            Ok(HeadStreamResponse {
                placement,
                content_type: DEFAULT_CONTENT_TYPE.to_owned(),
                tail_offset: request.stream_id.stream_id.len() as u64,
                cold_hot_start_offset: 0,
                closed: false,
                stream_ttl_seconds: None,
                stream_expires_at_ms: None,
                snapshot_offset: None,
                snapshot_digest: None,
                retained_offset: 0,
                incarnation: ursula_stream::incarnation_token(1, 1),
                inherited: None,
            })
        })
    }

    fn read_stream<'a>(
        &'a mut self,
        request: ReadStreamRequest,
        placement: ShardPlacement,
    ) -> GroupReadStreamFuture<'a> {
        Box::pin(async move {
            assert_eq!(placement, self.placement);
            Ok(ReadStreamResponse {
                placement,
                offset: request.offset,
                next_offset: request.offset,
                content_type: DEFAULT_CONTENT_TYPE.to_owned(),
                payload: Vec::new(),
                up_to_date: true,
                closed: false,
                incarnation: 0,
            })
        })
    }

    fn touch_stream_access<'a>(
        &'a mut self,
        _stream_id: BucketStreamId,
        _now_ms: u64,
        _renew_ttl: bool,
        placement: ShardPlacement,
    ) -> GroupTouchStreamAccessFuture<'a> {
        Box::pin(async move {
            assert_eq!(placement, self.placement);
            Ok(TouchStreamAccessResponse {
                placement,
                changed: false,
                expired: false,
                group_commit_index: self.commit_index,
            })
        })
    }

    fn close_stream<'a>(
        &'a mut self,
        _request: CloseStreamRequest,
        placement: ShardPlacement,
    ) -> GroupCloseStreamFuture<'a> {
        Box::pin(async move {
            assert_eq!(placement, self.placement);
            self.commit_index = self.commit_index.saturating_add(1);
            Ok(CloseStreamResponse {
                placement,
                next_offset: self.commit_index,
                group_commit_index: self.commit_index,
                producer: None,
                incarnation: 0,
            })
        })
    }

    fn delete_stream<'a>(
        &'a mut self,
        _request: DeleteStreamRequest,
        placement: ShardPlacement,
    ) -> GroupDeleteStreamFuture<'a> {
        Box::pin(async move {
            assert_eq!(placement, self.placement);
            self.commit_index = self.commit_index.saturating_add(1);
            Ok(DeleteStreamResponse {
                placement,
                group_commit_index: self.commit_index,
                expired: false,
                hot_backlog: None,
            })
        })
    }

    fn append<'a>(
        &'a mut self,
        request: AppendRequest,
        placement: ShardPlacement,
        _admission: ColdWriteAdmission,
    ) -> GroupAppendFuture<'a> {
        Box::pin(async move {
            assert_eq!(placement, self.placement);
            let start_offset = self.commit_index;
            let next_offset = start_offset.saturating_add(request.payload_len());
            self.commit_index = self.commit_index.saturating_add(1);
            Ok(AppendResponse {
                placement,
                start_offset,
                next_offset,
                group_commit_index: self.commit_index,
                closed: request.close_after,
                producer: None,
                stream_hot_bytes: 0,
                group_hot_bytes: 0,
                incarnation: 0,
            })
        })
    }

    fn cold_hot_backlog<'a>(
        &'a mut self,
        stream_id: BucketStreamId,
        placement: ShardPlacement,
    ) -> GroupColdHotBacklogFuture<'a> {
        Box::pin(async move {
            assert_eq!(placement, self.placement);
            Ok(ColdHotBacklog {
                stream_id,
                stream_hot_bytes: self.cold_hot_bytes,
                group_hot_bytes: self.cold_hot_bytes,
            })
        })
    }

    fn snapshot<'a>(&'a mut self, placement: ShardPlacement) -> GroupSnapshotFuture<'a> {
        Box::pin(async move {
            assert_eq!(placement, self.placement);
            Ok(GroupSnapshot {
                placement,
                group_commit_index: self.commit_index,
                stream_snapshot: StreamSnapshot {
                    buckets: Vec::new(),
                    erased_buckets: Vec::new(),
                    streams: Vec::new(),
                    pending_cold_gc: Vec::new(),
                    next_cold_gc_seq: 0,
                    bucket_usage: Vec::new(),
                    last_created_at_ms: 0,
                    history: None,
                    format_version: ursula_stream::BACKUP_FORMAT_VERSION,
                },
                usage: ursula_stream::UsageSnapshot::default(),
            })
        })
    }

    fn install_snapshot<'a>(
        &'a mut self,
        snapshot: GroupSnapshot,
    ) -> GroupInstallSnapshotFuture<'a> {
        Box::pin(async move {
            assert_eq!(snapshot.placement, self.placement);
            self.commit_index = snapshot.group_commit_index;
            Ok(())
        })
    }
}

#[derive(Debug, Clone)]
struct BlockingFirstCreateEngineFactory {
    first_create_blocks: Arc<AtomicBool>,
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl Default for BlockingFirstCreateEngineFactory {
    fn default() -> Self {
        Self {
            first_create_blocks: Arc::new(AtomicBool::new(true)),
            entered: Arc::new(Notify::new()),
            release: Arc::new(Notify::new()),
        }
    }
}

impl GroupEngineFactory for BlockingFirstCreateEngineFactory {
    fn create<'a>(
        &'a self,
        _placement: ShardPlacement,
        _metrics: GroupEngineMetrics,
    ) -> GroupEngineCreateFuture<'a> {
        Box::pin(async move {
            let engine: Box<dyn GroupEngine> = Box::new(BlockingFirstCreateEngine {
                inner: InMemoryGroupEngine::started(),
                first_create_blocks: self.first_create_blocks.clone(),
                entered: self.entered.clone(),
                release: self.release.clone(),
            });
            Ok(engine)
        })
    }
}

struct BlockingFirstCreateEngine {
    inner: InMemoryGroupEngine,
    first_create_blocks: Arc<AtomicBool>,
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl GroupEngine for BlockingFirstCreateEngine {
    fn upload_fence(&self) -> Option<crate::cold_uploads::UploadFence> {
        Some(crate::cold_uploads::UploadFence::Unreplicated)
    }

    fn route_write<'a>(
        &'a mut self,
        request: RouteWriteRequest,
        placement: ShardPlacement,
    ) -> GroupRouteWriteFuture<'a> {
        self.inner.route_write(request, placement)
    }

    fn create_stream<'a>(
        &'a mut self,
        request: CreateStreamRequest,
        placement: ShardPlacement,
        admission: ColdWriteAdmission,
    ) -> GroupCreateStreamFuture<'a> {
        let should_block = self.first_create_blocks.swap(false, Ordering::SeqCst);
        let entered = self.entered.clone();
        let release = self.release.clone();
        Box::pin(async move {
            if should_block {
                entered.notify_one();
                release.notified().await;
            }
            self.inner
                .create_stream(request, placement, admission)
                .await
        })
    }

    fn head_stream<'a>(
        &'a mut self,
        request: HeadStreamRequest,
        placement: ShardPlacement,
    ) -> GroupHeadStreamFuture<'a> {
        self.inner.head_stream(request, placement)
    }

    fn bucket_usage<'a>(&'a mut self, placement: ShardPlacement) -> GroupBucketUsageFuture<'a> {
        self.inner.bucket_usage(placement)
    }

    fn stream_usage<'a>(
        &'a mut self,
        read: ursula_stream::StreamUsageRead,
        placement: ShardPlacement,
    ) -> GroupStreamUsageFuture<'a> {
        self.inner.stream_usage(read, placement)
    }

    fn read_stream<'a>(
        &'a mut self,
        request: ReadStreamRequest,
        placement: ShardPlacement,
    ) -> GroupReadStreamFuture<'a> {
        self.inner.read_stream(request, placement)
    }

    fn touch_stream_access<'a>(
        &'a mut self,
        stream_id: BucketStreamId,
        now_ms: u64,
        renew_ttl: bool,
        placement: ShardPlacement,
    ) -> GroupTouchStreamAccessFuture<'a> {
        self.inner
            .touch_stream_access(stream_id, now_ms, renew_ttl, placement)
    }

    fn close_stream<'a>(
        &'a mut self,
        request: CloseStreamRequest,
        placement: ShardPlacement,
    ) -> GroupCloseStreamFuture<'a> {
        self.inner.close_stream(request, placement)
    }

    fn delete_stream<'a>(
        &'a mut self,
        request: DeleteStreamRequest,
        placement: ShardPlacement,
    ) -> GroupDeleteStreamFuture<'a> {
        self.inner.delete_stream(request, placement)
    }

    fn append<'a>(
        &'a mut self,
        request: AppendRequest,
        placement: ShardPlacement,
        admission: ColdWriteAdmission,
    ) -> GroupAppendFuture<'a> {
        self.inner.append(request, placement, admission)
    }

    fn snapshot<'a>(&'a mut self, placement: ShardPlacement) -> GroupSnapshotFuture<'a> {
        self.inner.snapshot(placement)
    }

    fn install_snapshot<'a>(
        &'a mut self,
        snapshot: GroupSnapshot,
    ) -> GroupInstallSnapshotFuture<'a> {
        self.inner.install_snapshot(snapshot)
    }
}

#[derive(Debug, Clone, Copy)]
struct FailingFactory;

impl GroupEngineFactory for FailingFactory {
    fn create<'a>(
        &'a self,
        _placement: ShardPlacement,
        _metrics: GroupEngineMetrics,
    ) -> GroupEngineCreateFuture<'a> {
        Box::pin(async {
            let engine: Box<dyn GroupEngine> = Box::new(FailingEngine);
            Ok(engine)
        })
    }
}

struct FailingEngine;

/// What every operation of [`FailingEngine`] answers: a write whose outcome
/// is unknown.
fn outcome_unknown() -> GroupEngineError {
    GroupEngineError::Infra(GroupInfraError::OutcomeUnknown)
}

impl GroupEngine for FailingEngine {
    fn upload_fence(&self) -> Option<crate::cold_uploads::UploadFence> {
        Some(crate::cold_uploads::UploadFence::Unreplicated)
    }

    fn route_write<'a>(
        &'a mut self,
        _request: RouteWriteRequest,
        _placement: ShardPlacement,
    ) -> GroupRouteWriteFuture<'a> {
        Box::pin(async {
            Ok(WriteRoute::Leader {
                early_answer: None,
                fence: crate::cold_uploads::UploadFence::Unreplicated,
            })
        })
    }

    fn bucket_usage<'a>(&'a mut self, _placement: ShardPlacement) -> GroupBucketUsageFuture<'a> {
        Box::pin(async { Ok(crate::GroupBucketUsage::default()) })
    }

    fn stream_usage<'a>(
        &'a mut self,
        _read: ursula_stream::StreamUsageRead,
        _placement: ShardPlacement,
    ) -> GroupStreamUsageFuture<'a> {
        // No state machine, so no genesis applied.
        Box::pin(async { Ok(ursula_stream::GroupUsageView::NoHistory) })
    }

    fn create_stream<'a>(
        &'a mut self,
        _request: CreateStreamRequest,
        _placement: ShardPlacement,
        _admission: ColdWriteAdmission,
    ) -> GroupCreateStreamFuture<'a> {
        Box::pin(async { Err(outcome_unknown()) })
    }

    fn head_stream<'a>(
        &'a mut self,
        _request: HeadStreamRequest,
        _placement: ShardPlacement,
    ) -> GroupHeadStreamFuture<'a> {
        Box::pin(async { Err(outcome_unknown()) })
    }

    fn read_stream<'a>(
        &'a mut self,
        _request: ReadStreamRequest,
        _placement: ShardPlacement,
    ) -> GroupReadStreamFuture<'a> {
        Box::pin(async { Err(outcome_unknown()) })
    }

    fn touch_stream_access<'a>(
        &'a mut self,
        _stream_id: BucketStreamId,
        _now_ms: u64,
        _renew_ttl: bool,
        _placement: ShardPlacement,
    ) -> GroupTouchStreamAccessFuture<'a> {
        Box::pin(async { Err(outcome_unknown()) })
    }

    fn close_stream<'a>(
        &'a mut self,
        _request: CloseStreamRequest,
        _placement: ShardPlacement,
    ) -> GroupCloseStreamFuture<'a> {
        Box::pin(async { Err(outcome_unknown()) })
    }

    fn delete_stream<'a>(
        &'a mut self,
        _request: DeleteStreamRequest,
        _placement: ShardPlacement,
    ) -> GroupDeleteStreamFuture<'a> {
        Box::pin(async { Err(outcome_unknown()) })
    }

    fn append<'a>(
        &'a mut self,
        _request: AppendRequest,
        _placement: ShardPlacement,
        _admission: ColdWriteAdmission,
    ) -> GroupAppendFuture<'a> {
        Box::pin(async { Err(outcome_unknown()) })
    }

    fn snapshot<'a>(&'a mut self, _placement: ShardPlacement) -> GroupSnapshotFuture<'a> {
        Box::pin(async { Err(outcome_unknown()) })
    }

    fn install_snapshot<'a>(
        &'a mut self,
        _snapshot: GroupSnapshot,
    ) -> GroupInstallSnapshotFuture<'a> {
        Box::pin(async { Err(outcome_unknown()) })
    }
}

/// bounded-stream-state F14c and F14d: a lone flush candidate below 1 MiB is
/// packed alone instead of becoming a tiny exclusive object, and a larger
/// exclusive chunk below the compaction target becomes compaction debt.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lone_small_flush_is_packed_and_small_exclusive_chunk_is_compaction_debt() {
    let cold_store = Arc::new(memory_cold_store());
    let runtime = spawn_with_cold_store(RuntimeConfig::new(2, 8), cold_store.clone());
    let stream = BucketStreamId::new("benchcmp", "f14c-lone");
    create_stream(&runtime, &stream).await;
    let request = PlanGroupColdFlushRequest {
        min_hot_bytes: 1,
        max_flush_bytes: 8 << 20,
        max_batch_bytes: 8 << 20,
        pressure: None,
        max_hot_age: None,
    };

    append_bytes(&runtime, &stream, &[b'a'; 100]).await;
    assert_eq!(
        runtime
            .flush_cold_all_groups_once_bounded(request.clone(), 1)
            .await
            .expect("flush small"),
        1
    );
    let metrics = runtime.metrics().snapshot();
    assert_eq!(metrics.cold_pack_uploads, 1, "the lone candidate is packed");
    assert_eq!(metrics.cold_pack_slices, 1);
    assert_eq!(runtime.compaction_debt_pages(), 0);

    let large = vec![b'b'; (1 << 20) + 10];
    append_bytes(&runtime, &stream, &large).await;
    assert_eq!(
        runtime
            .flush_cold_all_groups_once_bounded(request, 1)
            .await
            .expect("flush large"),
        1
    );
    let metrics = runtime.metrics().snapshot();
    assert_eq!(
        metrics.cold_pack_uploads, 1,
        "a 1 MiB candidate is exclusive"
    );
    assert_eq!(runtime.compaction_debt_pages(), 1);

    let read = runtime
        .read_stream(read_req(stream, 0, 100 + large.len()))
        .await
        .expect("read flushed stream");
    assert_eq!(&read.payload[..100], &[b'a'; 100]);
    assert_eq!(&read.payload[100..], large.as_slice());
}

/// The refusal of a group's open whose snapshot store did not answer the
/// restore.
fn store_did_not_answer(placement: ShardPlacement) -> GroupEngineError {
    GroupEngineError::Infra(crate::engine::GroupInfraError::Snapshot(
        crate::engine::GroupSnapshotError::StoreUnavailable {
            raft_group_id: placement.raft_group_id,
            key: "snapshots/node-1/group-0/00000000000000000001-0000000000000001.snap".to_owned(),
            operation: crate::SnapshotStoreOperation::Get,
        },
    ))
}

/// A factory whose opens fail as a snapshot store that does not answer the
/// restore while `store_down` is set, counting every open.
#[derive(Clone, Default)]
struct UnreachableStoreFactory {
    store_down: Arc<AtomicBool>,
    opens: Arc<std::sync::atomic::AtomicUsize>,
}

impl GroupEngineFactory for UnreachableStoreFactory {
    fn create<'a>(
        &'a self,
        placement: ShardPlacement,
        _metrics: GroupEngineMetrics,
    ) -> GroupEngineCreateFuture<'a> {
        Box::pin(async move {
            self.opens.fetch_add(1, Ordering::SeqCst);
            if self.store_down.load(Ordering::SeqCst) {
                return Err(store_did_not_answer(placement));
            }
            let engine: Box<dyn GroupEngine> = Box::new(InMemoryGroupEngine::started());
            Ok(engine)
        })
    }
}

/// A group whose snapshot store did not answer its restore stays closed for
/// a back-off that doubles per failed open: a request meanwhile gets the
/// same `StoreUnavailable` at once, with no restore on the core's loop. When
/// the wait ends the core opens the group again by itself, with no request,
/// and an open that succeeds clears the back-off. `open_backoff_groups`
/// counts the group while it waits.
#[tokio::test(start_paused = true)]
async fn a_group_whose_store_did_not_answer_its_restore_backs_off_its_reopens() {
    let factory = UnreachableStoreFactory::default();
    factory.store_down.store(true, Ordering::SeqCst);
    let runtime = ShardRuntime::spawn_with_engine_factory(test_config(1, 1, 16), factory.clone())
        .expect("spawn runtime");
    let stream = BucketStreamId::new("benchcmp", "store-down");
    let refused = |result: Result<CreateStreamResponse, RuntimeError>| {
        matches!(
            result,
            Err(RuntimeError::GroupEngine {
                error: GroupEngineError::Infra(crate::engine::GroupInfraError::Snapshot(
                    crate::engine::GroupSnapshotError::StoreUnavailable { .. }
                )),
                ..
            })
        )
    };
    async fn try_create(
        runtime: &ShardRuntime,
        stream: &BucketStreamId,
    ) -> Result<CreateStreamResponse, RuntimeError> {
        runtime
            .create_stream(CreateStreamRequest::new(
                stream.clone(),
                "application/octet-stream",
            ))
            .await
    }
    let waiting = |runtime: &ShardRuntime| runtime.metrics().snapshot().open_backoff_groups;
    let just_after = |wait: Duration| wait.checked_add(Duration::from_millis(1)).unwrap();
    assert!(refused(try_create(&runtime, &stream).await));
    assert_eq!(factory.opens.load(Ordering::SeqCst), 1);
    assert_eq!(waiting(&runtime), 1);
    // Within the first wait: refused at once, no open.
    assert!(refused(try_create(&runtime, &stream).await));
    assert_eq!(factory.opens.load(Ordering::SeqCst), 1);
    // The wait ends: the core opens the group again, and it fails again.
    tokio::time::sleep(just_after(crate::core_worker::open_backoff(1))).await;
    assert_eq!(
        factory.opens.load(Ordering::SeqCst),
        2,
        "the core reopens without a request"
    );
    assert_eq!(waiting(&runtime), 1);
    // The second wait is twice the first.
    tokio::time::sleep(just_after(crate::core_worker::open_backoff(1))).await;
    assert!(refused(try_create(&runtime, &stream).await));
    assert_eq!(factory.opens.load(Ordering::SeqCst), 2);
    factory.store_down.store(false, Ordering::SeqCst);
    tokio::time::sleep(crate::core_worker::open_backoff(1)).await;
    assert_eq!(
        factory.opens.load(Ordering::SeqCst),
        3,
        "the store answers again and the core opens the group"
    );
    assert_eq!(waiting(&runtime), 0);
    try_create(&runtime, &stream)
        .await
        .expect("the open group serves");
    assert_eq!(factory.opens.load(Ordering::SeqCst), 3);
}

/// A snapshot store that does not answer at startup leaves the node up: the
/// warm-up keeps the group closed in back-off instead of failing, and the
/// core opens it once the store answers.
#[tokio::test(start_paused = true)]
async fn a_store_down_at_startup_leaves_the_group_in_back_off() {
    let factory = UnreachableStoreFactory::default();
    factory.store_down.store(true, Ordering::SeqCst);
    let runtime = ShardRuntime::spawn_with_engine_factory(test_config(1, 1, 16), factory.clone())
        .expect("spawn runtime");
    runtime
        .warm_all_groups()
        .await
        .expect("the warm-up does not fail on a store that does not answer");
    assert_eq!(factory.opens.load(Ordering::SeqCst), 1);
    assert_eq!(runtime.metrics().snapshot().open_backoff_groups, 1);
    factory.store_down.store(false, Ordering::SeqCst);
    tokio::time::sleep(
        crate::core_worker::open_backoff(1)
            .checked_add(Duration::from_millis(1))
            .unwrap(),
    )
    .await;
    assert_eq!(factory.opens.load(Ordering::SeqCst), 2);
    assert_eq!(runtime.metrics().snapshot().open_backoff_groups, 0);
    runtime
        .create_stream(CreateStreamRequest::new(
            BucketStreamId::new("benchcmp", "store-back"),
            "application/octet-stream",
        ))
        .await
        .expect("the reopened group serves");
}

/// A snapshot store that does not answer: an open of a group in `stalled`
/// waits until `release` hands it a permit, and then fails as a store that
/// did not answer while `store_down` is set. Every other open succeeds at
/// once. Counts every open.
#[derive(Clone)]
struct StalledStoreFactory {
    stalled: Arc<Mutex<HashSet<RaftGroupId>>>,
    release: Arc<Semaphore>,
    store_down: Arc<AtomicBool>,
    opens: Arc<std::sync::atomic::AtomicUsize>,
}

impl StalledStoreFactory {
    fn stalling(groups: impl IntoIterator<Item = RaftGroupId>) -> Self {
        Self {
            stalled: Arc::new(Mutex::new(groups.into_iter().collect())),
            release: Arc::new(Semaphore::new(0)),
            store_down: Arc::new(AtomicBool::new(false)),
            opens: Arc::default(),
        }
    }

    fn opens(&self) -> usize {
        self.opens.load(Ordering::SeqCst)
    }

    fn answer(&self, group: RaftGroupId) {
        self.stalled.lock().unwrap().remove(&group);
    }
}

impl GroupEngineFactory for StalledStoreFactory {
    fn create<'a>(
        &'a self,
        placement: ShardPlacement,
        _metrics: GroupEngineMetrics,
    ) -> GroupEngineCreateFuture<'a> {
        Box::pin(async move {
            self.opens.fetch_add(1, Ordering::SeqCst);
            let stalled = self
                .stalled
                .lock()
                .unwrap()
                .contains(&placement.raft_group_id);
            if stalled {
                self.release
                    .acquire()
                    .await
                    .expect("open released")
                    .forget();
                if self.store_down.load(Ordering::SeqCst) {
                    return Err(store_did_not_answer(placement));
                }
            }
            let engine: Box<dyn GroupEngine> = Box::new(InMemoryGroupEngine::started());
            Ok(engine)
        })
    }
}

/// Yields until `done` holds, for a step that a task of the runtime takes.
async fn until(mut done: impl FnMut() -> bool) {
    for _ in 0..10_000 {
        if done() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("the runtime did not get there");
}

/// #741: a group's open runs off its core's loop. While one group's restore
/// hangs on a store that does not answer, the core's other groups serve
/// reads and writes, and a request to the opening group waits for its
/// first open and is served once it opened.
#[tokio::test]
async fn a_stalled_restore_holds_only_its_own_group() {
    let factory = StalledStoreFactory::stalling([RaftGroupId(0)]);
    let runtime = ShardRuntime::spawn_with_engine_factory(test_config(1, 4, 16), factory.clone())
        .expect("spawn runtime");
    let stalled = stream_on_group(&runtime, RaftGroupId(0), "stalled");
    let serving = stream_on_group(&runtime, RaftGroupId(1), "serving");
    let waiting = tokio::spawn({
        let runtime = runtime.clone();
        let stalled = stalled.clone();
        async move { create_stream(&runtime, &stalled).await }
    });
    until(|| factory.opens() == 1).await;

    create_stream(&runtime, &serving).await;
    append_bytes(&runtime, &serving, b"served").await;
    let read = runtime
        .read_stream(read_req(serving.clone(), 0, 6))
        .await
        .expect("the core's other group serves");
    assert_eq!(read.payload, b"served");
    assert!(!waiting.is_finished(), "the stalled open still runs");

    factory.release.add_permits(1);
    waiting.await.expect("the waiting create");
    append_bytes(&runtime, &stalled, b"opened").await;
    assert_eq!(factory.opens(), 2);
}

/// #741: the review's case of a snapshot store that stays silent. Two
/// groups in open back-off reopen in tasks of their core, both of which
/// hang. The core keeps serving its other groups, answers the reopening
/// groups at once with `GroupOpening` (`503 GROUP_RESTARTING`), and a
/// shutdown of a reopening group drops its open at once, after which the
/// group opens again.
#[tokio::test(start_paused = true)]
async fn reopens_on_a_silent_store_never_hold_the_core() {
    let factory = StalledStoreFactory::stalling([RaftGroupId(0), RaftGroupId(1)]);
    factory.store_down.store(true, Ordering::SeqCst);
    let runtime = ShardRuntime::spawn_with_engine_factory(test_config(1, 4, 16), factory.clone())
        .expect("spawn runtime");
    let first = stream_on_group(&runtime, RaftGroupId(0), "first");
    let second = stream_on_group(&runtime, RaftGroupId(1), "second");
    let serving = stream_on_group(&runtime, RaftGroupId(2), "serving");
    let try_create = |stream: BucketStreamId| {
        let runtime = runtime.clone();
        async move {
            runtime
                .create_stream(CreateStreamRequest::new(stream, DEFAULT_CONTENT_TYPE))
                .await
        }
    };
    // Both first opens get an answer: the store did not answer them.
    factory.release.add_permits(2);
    for stream in [&first, &second] {
        let err = try_create(stream.clone())
            .await
            .expect_err("the store is down");
        assert!(err.leaves_group_closed(), "{err}");
    }
    assert_eq!(runtime.metrics().snapshot().open_backoff_groups, 2);
    // Their back-offs end and both reopens hang.
    tokio::time::sleep(
        crate::core_worker::open_backoff(1)
            .checked_add(Duration::from_millis(1))
            .unwrap(),
    )
    .await;
    until(|| factory.opens() == 4).await;
    assert_eq!(runtime.metrics().snapshot().open_backoff_groups, 2);

    let started = tokio::time::Instant::now();
    for stream in [&first, &second] {
        let err = try_create(stream.clone())
            .await
            .expect_err("a reopening group is refused");
        assert!(
            matches!(err, RuntimeError::GroupOpening { raft_group_id, .. }
                if raft_group_id == runtime.locate(stream).raft_group_id),
            "{err}"
        );
    }
    create_stream(&runtime, &serving).await;
    append_bytes(&runtime, &serving, b"served").await;
    let read = runtime
        .read_stream(read_req(serving.clone(), 0, 6))
        .await
        .expect("the core's other group serves");
    assert_eq!(read.payload, b"served");
    assert_eq!(
        tokio::time::Instant::now(),
        started,
        "nothing waited on the hanging reopens"
    );

    // The open holds no engine work yet, so the shutdown drops it and ends
    // with no time passing, though the store stays silent.
    runtime
        .shutdown_group_engine(runtime.locate(&first))
        .await
        .expect("the shutdown drops the open");
    assert_eq!(
        tokio::time::Instant::now(),
        started,
        "the shutdown waited on the silent store"
    );
    append_bytes(&runtime, &serving, b"!").await;

    // The store answers again: the other reopening group opens.
    factory.store_down.store(false, Ordering::SeqCst);
    factory.release.add_permits(1);
    until(|| runtime.metrics().snapshot().open_backoff_groups == 0).await;
    try_create(second.clone())
        .await
        .expect("the reopened group serves");
    let opens = factory.opens();
    factory.answer(RaftGroupId(0));
    try_create(first.clone())
        .await
        .expect("a later open of the shut-down group serves");
    assert_eq!(factory.opens(), opens.checked_add(1).unwrap());
}

/// The per-stream usage export reads a node's groups one by one, and a
/// group that reopens after an open back-off refuses its read at once with
/// `GroupOpening`. That refusal is the group's own answer: the node's other
/// groups are read in the same answer.
#[tokio::test(start_paused = true)]
async fn a_reopening_group_does_not_fail_the_usage_export() {
    let factory = StalledStoreFactory::stalling([RaftGroupId(0)]);
    factory.store_down.store(true, Ordering::SeqCst);
    let runtime = ShardRuntime::spawn_with_engine_factory(test_config(1, 4, 16), factory.clone())
        .expect("spawn runtime");
    let stalled = stream_on_group(&runtime, RaftGroupId(0), "stalled");
    let serving = stream_on_group(&runtime, RaftGroupId(2), "serving");
    // The first open gets an answer: the store did not answer it.
    factory.release.add_permits(1);
    let err = runtime
        .create_stream(CreateStreamRequest::new(stalled, DEFAULT_CONTENT_TYPE))
        .await
        .expect_err("the store is down");
    assert!(err.leaves_group_closed(), "{err}");
    // Its back-off ends and the reopen hangs.
    tokio::time::sleep(
        crate::core_worker::open_backoff(1)
            .checked_add(Duration::from_millis(1))
            .unwrap(),
    )
    .await;
    until(|| factory.opens() == 2).await;
    create_stream(&runtime, &serving).await;

    let reads = (0..4)
        .map(|group| {
            (RaftGroupId(group), ursula_stream::StreamUsageRead {
                cursor: ursula_stream::UsageCursor::Start,
                limit: std::num::NonZeroUsize::new(10).unwrap(),
            })
        })
        .collect();
    let answer = runtime
        .stream_usage_groups(reads, 100)
        .await
        .expect("one group's refusal does not fail the answer");
    assert_eq!(
        answer
            .groups
            .iter()
            .map(|(group, _)| *group)
            .collect::<Vec<_>>(),
        [
            RaftGroupId(0),
            RaftGroupId(1),
            RaftGroupId(2),
            RaftGroupId(3)
        ]
    );
    assert!(
        matches!(
            &answer.groups[0].1,
            Err(RuntimeError::GroupOpening {
                raft_group_id: RaftGroupId(0),
                ..
            })
        ),
        "{answer:?}"
    );
    let Ok(ursula_stream::GroupUsageView::Listed(listing)) = &answer.groups[2].1 else {
        panic!("the serving group is listed: {answer:?}");
    };
    assert_eq!(listing.entries.len(), 1, "{listing:?}");
    assert!(answer.omitted.is_empty());
}

/// #741: an engine that opened before its core saw the group's shutdown
/// never installs. The core shuts it down and only then answers the
/// shutdown. A later open installs its engine.
#[tokio::test]
async fn an_engine_that_opens_after_its_shutdown_began_never_installs() {
    use futures_util::StreamExt as _;

    let factory = StalledStoreFactory::stalling(std::iter::empty::<RaftGroupId>());
    let (_tx, mut worker) = core_worker(Arc::new(factory.clone()));
    let group = placement().raft_group_id;
    let (warm_tx, warm_rx) = oneshot::channel();
    worker.warm_group(placement(), warm_tx);
    // The open's task ends with an engine before the core takes its end.
    let opened = worker.tasks.next().await.expect("the open's end");
    assert!(matches!(
        worker.groups.get(&group),
        Some(crate::core_worker::GroupSlot::Opening(_))
    ));
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel();
    worker.shutdown_group_engine(placement(), shutdown_tx).await;
    assert!(matches!(
        warm_rx.await.expect("the warm-up's answer"),
        Err(RuntimeError::GroupOpening { .. })
    ));
    assert!(
        matches!(
            shutdown_rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ),
        "the open's end is not yet taken"
    );

    worker.task_done(opened).await;
    assert!(
        !worker.groups.contains_key(&group),
        "the engine is not installed"
    );
    assert!(worker.read_barriers.get(group).is_none());
    let closed = worker.tasks.next().await.expect("the engine's shutdown");
    worker.task_done(closed).await;
    shutdown_rx
        .await
        .expect("the shutdown's answer")
        .expect("the shutdown succeeds");
    assert!(worker.tasks.is_empty());

    let (warm_tx, warm_rx) = oneshot::channel();
    worker.warm_group(placement(), warm_tx);
    let opened = worker.tasks.next().await.expect("the open's end");
    worker.task_done(opened).await;
    assert_eq!(
        warm_rx.await.expect("the warm-up's answer"),
        Ok(placement())
    );
    assert!(matches!(
        worker.groups.get(&group),
        Some(crate::core_worker::GroupSlot::Running(_))
    ));
    assert_eq!(factory.opens(), 2);
}

/// #741 review: a shutdown drops an open that has not opened its engine,
/// one that waits on a silent store and one that waits for the core's
/// open permit, so the shutdown is answered once the open's task ended,
/// without waiting for the store. Its warm-up gets `GroupOpening`, and a
/// later open installs the engine.
#[tokio::test]
async fn a_shutdown_drops_an_open_that_has_not_opened() {
    use futures_util::StreamExt as _;

    let group = placement().raft_group_id;
    let factory = StalledStoreFactory::stalling([group]);
    let (_tx, mut worker) = core_worker(Arc::new(factory.clone()));

    // An open that waits on the store.
    let (warm_tx, warm_rx) = oneshot::channel();
    worker.warm_group(placement(), warm_tx);
    until(|| factory.opens() == 1).await;
    shut_down_opening_group(&mut worker).await;
    assert!(matches!(
        warm_rx.await.expect("the warm-up's answer"),
        Err(RuntimeError::GroupOpening { .. })
    ));

    // An open that waits for the core's only open permit never reaches
    // the factory.
    let permit = worker
        .open_permits
        .clone()
        .try_acquire_owned()
        .expect("the core's open permit");
    let (warm_tx, warm_rx) = oneshot::channel();
    worker.warm_group(placement(), warm_tx);
    tokio::task::yield_now().await;
    shut_down_opening_group(&mut worker).await;
    assert!(matches!(
        warm_rx.await.expect("the warm-up's answer"),
        Err(RuntimeError::GroupOpening { .. })
    ));
    assert_eq!(factory.opens(), 1);
    drop(permit);

    factory.answer(group);
    let (warm_tx, warm_rx) = oneshot::channel();
    worker.warm_group(placement(), warm_tx);
    let opened = worker.tasks.next().await.expect("the open's end");
    worker.task_done(opened).await;
    assert_eq!(
        warm_rx.await.expect("the warm-up's answer"),
        Ok(placement())
    );
    assert_eq!(factory.opens(), 2);
}

/// Shuts down `placement()`'s opening group on `worker`, which drops its
/// open, and checks that the shutdown is answered once the open's task
/// ended at once.
async fn shut_down_opening_group(worker: &mut CoreWorker) {
    use futures_util::StreamExt as _;

    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    worker.shutdown_group_engine(placement(), shutdown_tx).await;
    let ended = tokio::time::timeout(Duration::from_secs(5), worker.tasks.next())
        .await
        .expect("the dropped open ends at once")
        .expect("the open's end");
    worker.task_done(ended).await;
    shutdown_rx
        .await
        .expect("the shutdown's answer")
        .expect("the shutdown succeeds");
    assert!(worker.tasks.is_empty());
    assert!(!worker.groups.contains_key(&placement().raft_group_id));
}

/// #741 review: a core whose mailbox closed while an open waits on a
/// silent store drops the open and ends at once. What waited for the open
/// gets `GroupOpening`.
#[tokio::test]
async fn a_closed_mailbox_drops_an_open_and_ends_the_core() {
    let factory = StalledStoreFactory::stalling([placement().raft_group_id]);
    let (tx, mut worker) = core_worker(Arc::new(factory.clone()));
    let (warm_tx, warm_rx) = oneshot::channel();
    worker.warm_group(placement(), warm_tx);
    until(|| factory.opens() == 1).await;
    drop(tx);
    tokio::time::timeout(Duration::from_secs(5), worker.run())
        .await
        .expect("the core ends though its open waits on the store");
    assert!(matches!(
        warm_rx.await.expect("the warm-up's answer"),
        Err(RuntimeError::GroupOpening { .. })
    ));
}

/// #741: during a group's first open, requests wait for it up to the group
/// mailbox's capacity, here one, and a request past it gets `GroupOpening`
/// at once, refused before proposal. The waiting request is served once
/// the open ends.
#[tokio::test]
async fn a_request_past_the_mailbox_capacity_during_an_open_is_refused() {
    let factory = StalledStoreFactory::stalling([RaftGroupId(0)]);
    let runtime = ShardRuntime::spawn_with_engine_factory(test_config(1, 1, 1), factory.clone())
        .expect("spawn runtime");
    let create = |name: &str| {
        let runtime = runtime.clone();
        let stream = BucketStreamId::new("benchcmp", name);
        async move {
            runtime
                .create_stream(CreateStreamRequest::new(stream, DEFAULT_CONTENT_TYPE))
                .await
        }
    };
    let parked = tokio::spawn(create("parked"));
    // The core took the first request: it started the open and parked it.
    until(|| factory.opens() == 1).await;
    let refused = create("refused")
        .await
        .expect_err("past the group mailbox's capacity");
    assert!(
        matches!(refused, RuntimeError::GroupOpening {
            raft_group_id: RaftGroupId(0),
            ..
        }),
        "{refused}"
    );
    assert_eq!(refused.status(), ErrorStatus::Temporary);
    assert!(!parked.is_finished());

    factory.release.add_permits(1);
    parked
        .await
        .expect("the parked create")
        .expect("served once the group opened");
}

/// A factory whose open panics.
#[derive(Debug, Clone, Copy)]
struct PanickingFactory;

impl GroupEngineFactory for PanickingFactory {
    fn create<'a>(
        &'a self,
        placement: ShardPlacement,
        _metrics: GroupEngineMetrics,
    ) -> GroupEngineCreateFuture<'a> {
        Box::pin(async move {
            // Every group's open panics.
            if placement.raft_group_id.0 < u32::MAX {
                panic!("the open of group {} panics", placement.raft_group_id.0);
            }
            Err(outcome_unknown())
        })
    }
}

/// #741 review: an open whose task ends without an answer, here by a
/// panic, answers what waited for it with `GroupOpening`: the group did not
/// open, so nothing was proposed. A later request opens the group again.
#[tokio::test]
async fn an_aborted_open_answers_group_opening() {
    let runtime = ShardRuntime::spawn_with_engine_factory(test_config(1, 1, 4), PanickingFactory)
        .expect("spawn runtime");
    let stream = BucketStreamId::new("benchcmp", "aborted-open");
    for _ in 0..2 {
        let err = runtime
            .create_stream(CreateStreamRequest::new(
                stream.clone(),
                DEFAULT_CONTENT_TYPE,
            ))
            .await
            .expect_err("the open panics");
        assert!(matches!(err, RuntimeError::GroupOpening { .. }), "{err}");
        assert_eq!(err.status(), ErrorStatus::Temporary);
    }
    assert_eq!(runtime.metrics().snapshot().open_backoff_groups, 0);
}
