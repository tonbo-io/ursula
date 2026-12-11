//! Declarative manifest of every uniform runtime operation.
//!
//! Each entry describes one operation that flows `ShardRuntime` → core worker
//! → group actor and expands, via the generator macro passed to
//! [`runtime_operations!`], into the per-operation plumbing that used to be
//! hand-written four times per operation:
//!
//! - the `GroupCommand` enum variant (`group_actor.rs`),
//! - the reject-on-error arm in `GroupCommand::send_error`,
//! - the dispatch arm in `GroupActor::handle` calling the `CoreWorker` method,
//! - the public `ShardRuntime` client method (`runtime.rs`).
//!
//! `runtime_operations!(generator)` invokes `generator!` with the manifest, so
//! each module expands only the sites it owns (`group_operations!` in
//! `group_actor.rs`, `shard_runtime_operations!` in `runtime.rs`).
//!
//! Entry grammar (all sections required, in this order):
//!
//! ```text
//! op VariantName {
//!     fields { name: Type, ... }
//!     reply { response_tx: ResponseType } | reply { none }
//!     guard { raft_uncommitted } | guard { none }
//!     handle { KIND callee(arg, ...) }
//!     client { CLIENT }
//! }
//! ```
//!
//! - `fields` are the payload fields carried by the `GroupCommand` variant.
//! - `reply` names the oneshot sender field and its success type; `none`
//!   means the command carries no response channel (fire-and-forget).
//! - `guard` names the raft-uncommitted admission guard field for
//!   backpressure-guarded writes; the guard is attached on the owning core
//!   after the early admission check and dropped once apply completes.
//! - `handle` picks the dispatch-arm shape:
//!   - `call f(args)`: `CoreWorker::f(args).await` then send the result on
//!     the reply channel (dropping the guard first when one is present),
//!   - `tail f(args)`: `CoreWorker::f(args).await` where `f` consumes the
//!     reply channel itself,
//!   - `sync f(args)`: synchronous `CoreWorker::f(args)`, no reply channel,
//!   - `actor f(args)`: delegate to the hand-written `GroupActor::f`, which
//!     returns the loop `ControlFlow` (used by the genuinely non-uniform
//!     arms: read-watcher registration, append completion, engine
//!     shutdown).
//!
//!   Arguments are context keywords resolved by `group_op_arg!` (`engine`,
//!   `metrics`, `read_materialization`, `read_watchers`, `placement`,
//!   `core_id`, `cold_admission`) or the name of a `fields`
//!   entry, the `reply` channel, or the `guard`, so per-operation
//!   differences in what a dispatch arm passes stay explicit here.
//! - `client` picks the generated `ShardRuntime` method, or `none` to keep
//!   the client method hand-written:
//!   - `VIS stream fn name`: route by `request.stream_id`,
//!   - `VIS stream fn name, admit: EXPR`: same, and submit `EXPR` (over the
//!     single `request` field) as the incoming-bytes admission debit,
//!   - `VIS group fn name`: route by an explicit `RaftGroupId` argument
//!     followed by the `fields` in declaration order.
//!
//! Operations that do not fit these shapes (wait-read registration and
//! cancellation, group warm-up, snapshot install placement checks, and the
//! madsim engine swap commands) keep hand-written client methods or
//! `CoreCommand` variants next to the generated code.
macro_rules! runtime_operations {
    ($generate:ident) => {
        $generate! {
            op CreateStream {
                fields { request: CreateStreamRequest }
                reply { response_tx: CreateStreamResponse }
                guard { raft_uncommitted }
                handle {
                    call create_stream(
                        engine,
                        metrics,
                        read_materialization,
                        read_watchers,
                        request,
                        placement,
                        cold_admission
                    )
                }
                client {
                    pub stream fn create_stream,
                    admit: u64::try_from(request.initial_payload.len())
                        .expect("payload len fits u64")
                }
            }
            op CreateExternal {
                fields { request: CreateStreamExternalRequest }
                reply { response_tx: CreateStreamResponse }
                guard { none }
                handle {
                    call create_stream_external(
                        engine,
                        metrics,
                        read_materialization,
                        read_watchers,
                        request,
                        placement
                    )
                }
                client { pub stream fn create_stream_external }
            }
            op HeadStream {
                fields { request: HeadStreamRequest }
                reply { response_tx: HeadStreamResponse }
                guard { none }
                handle {
                    tail head_stream(
                        engine,
                        metrics,
                        read_materialization,
                        request,
                        placement,
                        response_tx
                    )
                }
                client { stream fn queue_head_stream }
            }
            op ReadStream {
                fields { request: ReadStreamRequest }
                reply { response_tx: ReadStreamResponse }
                guard { none }
                handle {
                    tail read_stream(
                        engine,
                        metrics,
                        read_materialization,
                        request,
                        placement,
                        response_tx
                    )
                }
                client { stream fn queue_read_stream }
            }
            op PublishSnapshot {
                fields { request: PublishSnapshotRequest }
                reply { response_tx: PublishSnapshotResponse }
                guard { raft_uncommitted }
                handle {
                    call publish_snapshot(
                        engine,
                        metrics,
                        read_materialization,
                        read_watchers,
                        request,
                        placement
                    )
                }
                client { pub stream fn publish_snapshot, admit: u64::try_from(request.payload.len()).unwrap_or(u64::MAX) }
            }
            op ReadInlineSnapshotParts {
                fields { request: crate::request::ReadInlineSnapshotPartsRequest }
                reply { response_tx: ursula_stream::InlineSnapshotParts }
                guard { none }
                handle { call read_inline_snapshot_parts(engine, metrics, request, placement) }
                client { pub stream fn read_inline_snapshot_parts }
            }
            op StageInlineSnapshotPart {
                fields { request: crate::request::StageInlineSnapshotPartRequest }
                reply { response_tx: crate::request::StageInlineSnapshotPartResponse }
                guard { raft_uncommitted }
                handle { call stage_inline_snapshot_part(engine, metrics, request, placement) }
                client { pub stream fn stage_inline_snapshot_part, admit: u64::try_from(request.payload.len()).unwrap_or(u64::MAX) }
            }
            op RemoveInlineSnapshotParts {
                fields { request: crate::request::RemoveInlineSnapshotPartsRequest }
                reply { response_tx: crate::request::RemoveInlineSnapshotPartsResponse }
                guard { none }
                handle { call remove_inline_snapshot_parts(engine, metrics, request, placement) }
                client { pub stream fn remove_inline_snapshot_parts }
            }
            op ReleasePendingPacks {
                fields { request: crate::request::ReleasePendingPacksRequest }
                reply { response_tx: crate::request::ReleasePendingPacksResponse }
                guard { none }
                handle { call release_pending_packs(engine, metrics, request, placement) }
                client { pub stream fn release_pending_packs }
            }
            op InlineSnapshotPartUsage {
                fields {}
                reply { response_tx: Option<std::collections::BTreeMap<String, u64>> }
                guard { none }
                handle { call inline_snapshot_part_usage(engine, placement) }
                client { pub group fn inline_snapshot_part_usage }
            }
            op StagePacks {
                fields { request: StagePacksRequest }
                reply { response_tx: StagePacksResponse }
                guard { raft_uncommitted }
                handle { call stage_packs(engine, metrics, request, placement) }
                client { pub stream fn stage_packs, admit: request.packs.iter().map(ursula_stream::PackRef::inline_len).fold(0, u64::saturating_add) }
            }
            op AdvanceRetention {
                fields { request: AdvanceRetentionRequest }
                reply { response_tx: AdvanceRetentionResponse }
                guard { none }
                handle {
                    call advance_retention(
                        engine,
                        metrics,
                        read_materialization,
                        read_watchers,
                        request,
                        placement
                    )
                }
                client { pub stream fn advance_retention }
            }
            op ReadSnapshot {
                fields { request: ReadSnapshotRequest }
                reply { response_tx: ReadSnapshotResponse }
                guard { none }
                handle { call read_snapshot(engine, metrics, request, placement) }
                client { stream fn queue_read_snapshot }
            }
            op BootstrapStream {
                fields { request: BootstrapStreamRequest }
                reply { response_tx: BootstrapStreamResponse }
                guard { none }
                handle { call bootstrap_stream(engine, metrics, request, placement) }
                client { stream fn queue_bootstrap_stream }
            }
            op WaitRead {
                fields { request: ReadStreamRequest, waiter_id: u64, incarnation: Option<u64> }
                reply { response_tx: ReadStreamResponse }
                guard { none }
                handle { actor handle_wait_read(request, waiter_id, incarnation, response_tx) }
                client { none }
            }
            op CancelWaitRead {
                fields { stream_id: BucketStreamId, waiter_id: u64 }
                reply { none }
                guard { none }
                handle {
                    sync cancel_read_watcher(read_watchers, metrics, core_id, stream_id, waiter_id)
                }
                client { none }
            }
            op OpenLiveRead {
                fields { request: HeadStreamRequest }
                reply { response_tx: LiveReadOwner }
                guard { none }
                handle { call open_live_read(engine, metrics, request, placement) }
                client { stream fn queue_open_live_read }
            }
            op RouteWrite {
                fields { request: RouteWriteRequest }
                reply { response_tx: RoutedWrite }
                guard { none }
                handle { call route_write(engine, request, placement) }
                client { pub stream fn route_write }
            }
            op UploadFence {
                fields {}
                reply { response_tx: Option<UploadFence> }
                guard { none }
                handle { call upload_fence(engine) }
                client { none }
            }
            op CloseStream {
                fields { request: CloseStreamRequest }
                reply { response_tx: CloseStreamResponse }
                guard { none }
                handle {
                    call close_stream(
                        engine,
                        metrics,
                        read_materialization,
                        read_watchers,
                        request,
                        placement
                    )
                }
                client { pub stream fn close_stream }
            }
            op DeleteStream {
                fields { request: DeleteStreamRequest }
                reply { response_tx: DeleteStreamResponse }
                guard { none }
                handle {
                    call delete_stream(
                        engine,
                        metrics,
                        read_materialization,
                        read_watchers,
                        request,
                        placement
                    )
                }
                client { pub stream fn delete_stream }
            }
            op FlushCold {
                fields { request: FlushColdRequest }
                reply { response_tx: FlushColdResponse }
                guard { none }
                handle {
                    call flush_cold(
                        engine,
                        metrics,
                        read_materialization,
                        read_watchers,
                        request,
                        placement
                    )
                }
                client { pub stream fn flush_cold }
            }
            op CompactCold {
                fields { request: CompactColdRequest }
                reply { response_tx: CompactColdResponse }
                guard { none }
                handle {
                    call compact_cold(
                        engine,
                        metrics,
                        read_materialization,
                        read_watchers,
                        request,
                        placement
                    )
                }
                client { pub stream fn compact_cold }
            }
            op PlanColdFlush {
                fields { request: PlanColdFlushRequest }
                reply { response_tx: Option<ColdFlushCandidate> }
                guard { none }
                handle { call plan_cold_flush(engine, metrics, request, placement) }
                client { pub stream fn plan_cold_flush }
            }
            op PlanNextColdFlushBatch {
                fields { request: PlanGroupColdFlushRequest, max_candidates: usize }
                reply { response_tx: Vec<ColdFlushCandidate> }
                guard { none }
                handle {
                    call plan_next_cold_flush_batch(
                        engine,
                        metrics,
                        request,
                        placement,
                        max_candidates
                    )
                }
                client { pub group fn plan_next_cold_flush_batch }
            }
            op PlanColdGc {
                fields { max: usize }
                reply { response_tx: Vec<ColdGcPlanEntry> }
                guard { none }
                handle { call plan_cold_gc(engine, max, placement) }
                client { group fn plan_cold_gc }
            }
            op RepairColdIndex {
                fields { request: RepairColdIndexRequest }
                reply { response_tx: RepairColdIndexResponse }
                guard { none }
                handle { call repair_cold_index(engine, request, placement) }
                client { group fn repair_cold_index }
            }
            op PlanSharedRefCompaction {
                fields { request: ursula_stream::SharedRefCompactionRequest }
                reply { response_tx: Vec<ursula_stream::SharedRefCandidate> }
                guard { none }
                handle { call plan_shared_ref_compaction(engine, request, placement) }
                client { group fn plan_shared_ref_compaction }
            }
            op PlanColdOrphanSweep {
                fields {
                    request: ColdOrphanSweepRequest,
                    candidates: std::collections::BTreeSet<String>
                }
                reply { response_tx: ColdOrphanSweepPlan }
                guard { none }
                handle { call plan_cold_orphan_sweep(engine, request, candidates, placement) }
                client { group fn plan_cold_orphan_sweep }
            }
            op BucketUsage {
                fields {}
                reply { response_tx: crate::engine::GroupBucketUsage }
                guard { none }
                handle { call bucket_usage(engine, metrics, placement) }
                client { pub group fn bucket_usage }
            }
            op StreamUsage {
                fields { read: ursula_stream::StreamUsageRead }
                reply { response_tx: ursula_stream::GroupUsageView }
                guard { none }
                handle { call stream_usage(engine, metrics, read, placement) }
                client { pub group fn stream_usage }
            }
            op StateGauges {
                fields {}
                reply { response_tx: ursula_stream::GroupStateGauges }
                guard { none }
                handle { call state_gauges(engine, metrics, placement) }
                client { pub group fn state_gauges }
            }
            op OffloadColdRefs {
                fields { request: crate::cold_refs::OffloadColdRefsRequest }
                reply { response_tx: crate::cold_refs::OffloadColdRefsResponse }
                guard { none }
                handle { call offload_cold_refs(engine, metrics, request, placement) }
                client { pub group fn offload_cold_refs }
            }
            op TidyStreams {
                fields { request: TidyStreamsRequest }
                reply { response_tx: TidyStreamsPass<RuntimeError> }
                guard { none }
                handle { call tidy_streams(engine, metrics, request, placement) }
                client { pub group fn tidy_streams }
            }
            op AckColdGc {
                fields { up_to_seq: u64 }
                reply { response_tx: AckColdGcResponse }
                guard { none }
                handle { call ack_cold_gc(engine, up_to_seq, placement) }
                client { group fn ack_cold_gc }
            }
            op DeferColdGc {
                fields { seq: u64, not_before_ms: u64 }
                reply { response_tx: DeferColdGcResponse }
                guard { none }
                handle { call defer_cold_gc(engine, seq, not_before_ms, placement) }
                client { group fn defer_cold_gc }
            }
            op PurgeBucket {
                fields { request: PurgeBucketRequest }
                reply { response_tx: PurgeBucketResponse }
                guard { none }
                handle { call purge_bucket(engine, request, placement) }
                client { pub group fn purge_bucket }
            }
            op Append {
                fields { request: AppendRequest }
                reply { response_tx: AppendResponse }
                guard { raft_uncommitted }
                handle { actor handle_append(request, response_tx, raft_uncommitted) }
                client {
                    pub stream fn append,
                    admit: request.payload_len()
                }
            }
            op AppendExternal {
                fields { request: AppendExternalRequest }
                reply { response_tx: AppendResponse }
                guard { none }
                handle {
                    call apply_append_external(
                        engine,
                        metrics,
                        read_materialization,
                        read_watchers,
                        request,
                        placement
                    )
                }
                client { pub stream fn append_external }
            }
            op SnapshotGroup {
                fields {}
                reply { response_tx: GroupSnapshot }
                guard { none }
                handle { call snapshot_group(engine, metrics, placement) }
                client { pub group fn snapshot_group }
            }
            op ImportGroupState {
                fields { request: ImportGroupStateRequest }
                reply { response_tx: ImportGroupStateResponse }
                guard { none }
                handle { call import_group_state(engine, metrics, request, placement) }
                client { pub group fn import_group_state }
            }
            op InstallGroupSnapshot {
                fields { snapshot: GroupSnapshot }
                reply { response_tx: () }
                guard { none }
                handle { call install_group_snapshot(engine, metrics, snapshot) }
                client { none }
            }
            op ShutdownEngine {
                fields {}
                reply { response_tx: () }
                guard { none }
                handle { actor handle_shutdown_engine(response_tx) }
                client { none }
            }
        }
    };
}

pub(crate) use runtime_operations;
