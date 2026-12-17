#[cfg(all(test, not(madsim)))]
mod cold_drivers_tests;
#[cfg(all(test, not(madsim)))]
mod cold_upload_fence_tests;
#[cfg(all(test, not(madsim)))]
mod compact_tests;
#[cfg(all(test, not(madsim)))]
mod external_index_after_commit_tests;
mod factory;
#[cfg(all(test, not(madsim)))]
mod history_pending_cold_tests;
#[cfg(all(test, not(madsim)))]
pub(crate) mod test_support;
mod wal_error;

use std::collections::BTreeSet;
use std::io;
use std::sync::Arc;
use std::time::Duration;

pub use factory::PEER_ANSWER_TIMEOUT;
pub use factory::PlacedRaftGroupEngineFactory;
pub use factory::RaftEngineConfig;
pub(crate) use factory::cluster_raft_config;
pub use factory::with_group_election_protocol;
use openraft::Config;
use openraft::OptionalSend;
use openraft::Raft;
use openraft::RaftNetworkFactory;
use openraft::impls::ProgressResponder;
use openraft::impls::leader_id_adv::LeaderId;
use openraft::rt::WatchReceiver;
use openraft::storage::RaftLogStorage;
use openraft::storage::RaftStateMachine;
use ursula_runtime::AdvanceRetentionRequest;
use ursula_runtime::AdvanceRetentionResponse;
use ursula_runtime::AppendExternalRequest;
use ursula_runtime::AppendRequest;
use ursula_runtime::AppendResponse;
use ursula_runtime::BootstrapStreamRequest;
use ursula_runtime::CloseStreamRequest;
use ursula_runtime::CloseStreamResponse;
use ursula_runtime::ColdIndexPageCache;
use ursula_runtime::ColdOperation;
use ursula_runtime::ColdOrphanSweepPlan;
use ursula_runtime::ColdOrphanSweepRequest;
use ursula_runtime::ColdStoreColdIndexPageStore;
use ursula_runtime::ColdStoreHandle;
use ursula_runtime::ColdWriteAdmission;
use ursula_runtime::CompactColdRequest;
use ursula_runtime::CompactColdResponse;
use ursula_runtime::CreateStreamExternalRequest;
use ursula_runtime::CreateStreamRequest;
use ursula_runtime::CreateStreamResponse;
use ursula_runtime::DeleteStreamRequest;
use ursula_runtime::DeleteStreamResponse;
use ursula_runtime::FlushColdRequest;
use ursula_runtime::FlushColdResponse;
use ursula_runtime::FollowerRead;
use ursula_runtime::GroupAckColdGcFuture;
use ursula_runtime::GroupAdvanceRetentionFuture;
use ursula_runtime::GroupAppendFuture;
use ursula_runtime::GroupBootstrapStreamFuture;
use ursula_runtime::GroupBucketUsageFuture;
use ursula_runtime::GroupCloseStreamFuture;
use ursula_runtime::GroupColdHotBacklogFuture;
use ursula_runtime::GroupCompactColdFuture;
use ursula_runtime::GroupCreateStreamFuture;
use ursula_runtime::GroupDeferColdGcFuture;
use ursula_runtime::GroupDeleteStreamFuture;
use ursula_runtime::GroupEngine;
use ursula_runtime::GroupEngineError;
use ursula_runtime::GroupEngineMetrics;
use ursula_runtime::GroupFlushColdFuture;
use ursula_runtime::GroupHeadStreamFuture;
use ursula_runtime::GroupInfraError;
use ursula_runtime::GroupInstallSnapshotFuture;
use ursula_runtime::GroupPlanColdFlushFuture;
use ursula_runtime::GroupPlanColdGcFuture;
use ursula_runtime::GroupPlanColdOrphanSweepFuture;
use ursula_runtime::GroupPlanNextColdFlushBatchFuture;
use ursula_runtime::GroupPlanSharedRefCompactionFuture;
use ursula_runtime::GroupPublishSnapshotFuture;
use ursula_runtime::GroupPurgeBucketFuture;
use ursula_runtime::GroupReadRoute;
use ursula_runtime::GroupReadSnapshotFuture;
use ursula_runtime::GroupReadStreamFuture;
use ursula_runtime::GroupReadStreamParts;
use ursula_runtime::GroupReadStreamPartsFuture;
use ursula_runtime::GroupRepairColdIndexFuture;
use ursula_runtime::GroupRouteHeadStreamFuture;
use ursula_runtime::GroupRouteReadStreamFuture;
use ursula_runtime::GroupRouteWriteFuture;
use ursula_runtime::GroupSnapshot;
use ursula_runtime::GroupSnapshotFuture;
use ursula_runtime::GroupStateGaugesFuture;
use ursula_runtime::GroupStreamUsageFuture;
use ursula_runtime::GroupTidyStreamFuture;
use ursula_runtime::GroupTidyStreamsFuture;
use ursula_runtime::GroupTouchStreamAccessFuture;
use ursula_runtime::GroupWriteResponse;
use ursula_runtime::HeadStreamRequest;
use ursula_runtime::LeadershipReason;
use ursula_runtime::LinearizableReadBarrier;
use ursula_runtime::PlanColdFlushRequest;
use ursula_runtime::PlanGroupColdFlushRequest;
use ursula_runtime::Proposal;
use ursula_runtime::ProposedUpload;
use ursula_runtime::PublishSnapshotRequest;
use ursula_runtime::PublishSnapshotResponse;
use ursula_runtime::PurgeBucketRequest;
use ursula_runtime::ReadEnd;
use ursula_runtime::ReadSnapshotRequest;
use ursula_runtime::ReadStreamRequest;
use ursula_runtime::RepairColdIndexRequest;
use ursula_runtime::RepairColdIndexResponse;
use ursula_runtime::ResponseKind;
use ursula_runtime::RouteWriteRequest;
use ursula_runtime::SharedSnapshotStore;
use ursula_runtime::StreamErrorCode;
use ursula_runtime::TidyStreamsPass;
use ursula_runtime::TidyStreamsRequest;
use ursula_runtime::TidyStreamsResponse;
use ursula_runtime::TouchStreamAccessResponse;
use ursula_runtime::UploadFence;
use ursula_runtime::WriteRoute;
use ursula_runtime::clipped_entries;
use ursula_runtime::cold_store_failure;
use ursula_runtime::collect_retained_cold_objects_with_metrics;
use ursula_runtime::default_snapshot_store;
use ursula_runtime::expiry_sweep;
use ursula_runtime::immutable_read;
use ursula_runtime::repair_cold_index_response;
use ursula_runtime::repair_cold_index_streams;
use ursula_runtime::replace_cold_chunk_index_pages_with_rollback_in_generation;
use ursula_runtime::rollback_cold_index_pages;
use ursula_runtime::write_cold_chunk_index_pages_with_rollback_in_generation;
use ursula_shard::BucketStreamId;
use ursula_shard::RaftTarget;
use ursula_shard::ShardPlacement;
use ursula_stream::SharedRefCompactionRequest;
use ursula_stream::StreamCommand;
use ursula_stream::StreamReadPlan;

use crate::GroupLeadership;
use crate::forward::LeaderRoute;
use crate::forward::ProposalFence;
use crate::forward::forward_head_stream_to_leader;
use crate::forward::forward_purge_bucket_to_leader;
use crate::forward::forward_read_stream_to_leader;
use crate::forward::leadership_refusal;
use crate::forward::write_result_from_raft_response;
use crate::openraft_error;
use crate::read_index::ReadIndexBarrier;
use crate::state_machine::RaftGroupStateMachine;
use crate::state_machine::RecordSite;
use crate::state_machine::SnapshotBuildCoordinator;
use crate::state_machine::SnapshotInstallCoordinator;
use crate::types::RaftCommand;
use crate::types::SnapshotData;
use crate::types::UrsulaRaftTypeConfig;

/// The capabilities of a group engine, independent of its transport and
/// log store: its recovery gate, which every engine carries, and the
/// optional rest ([`Self::gated`]).
pub struct RaftGroupEngineOptions {
    pub(crate) apply_stop_signal: Option<Arc<std::sync::atomic::AtomicBool>>,
    /// Faulty code for tests and simulations; production has none.
    #[cfg(any(test, madsim, feature = "fault-injection"))]
    pub apply_fault: Option<crate::apply_failure::ApplyFault>,
    pub metrics: Option<GroupEngineMetrics>,
    pub cold_store: Option<ColdStoreHandle>,
    pub snapshot_store: Option<SharedSnapshotStore>,
    pub snapshot_build: Option<SnapshotBuildCoordinator>,
    pub snapshot_install: Option<SnapshotInstallCoordinator>,
    /// Where the group's snapshot record lives, beside the core journal
    /// of its log store ([`RaftGroupFileLogStore::snapshot_record`]): a
    /// record is published only after the journal synced, and a restored
    /// one is checked against the log. `None` keeps no snapshot record.
    ///
    /// [`RaftGroupFileLogStore::snapshot_record`]: crate::RaftGroupFileLogStore::snapshot_record
    pub snapshot_record: Option<crate::SnapshotRecord>,
    /// The replica's recovery gate, which every engine carries. Its
    /// recovery plan fences the history before the Raft core starts, so a
    /// plan's leader that restarts never leads without it (N1, #581
    /// review). The engine runs OpenRaft with log reversion allowed, so its
    /// leader rewinds a follower that lost entries in place
    /// (`config_for_recovery`). The gate is bound later by
    /// [`RaftGroupEngine::publish_recovery`], which binds no other gate.
    pub recovery: Arc<crate::GroupRejoin>,
    /// This node's side of the cluster-id check: its identity, stamped on
    /// the reads and purges it forwards to a leader, and where a leader's
    /// refusal is recorded. `None` for a replica without a gRPC transport.
    pub peer_cluster: Option<crate::PeerCluster>,
    /// The node fence the replica's one leader predicate reads
    /// ([`crate::GroupLeadership::of`]): its WAL's ([`crate::RaftWal::fence`]),
    /// which every engine factory passes. `None`, for an engine a test
    /// builds by hand, is an unleased fence.
    pub fence: Option<ursula_runtime::NodeFence>,
    /// How long the engine's shutdown waits for OpenRaft's work, for tests;
    /// [`crate::openraft_work::ENGINE_WORK_STOP_TIMEOUT`] otherwise.
    #[cfg(test)]
    pub(crate) work_stop_timeout: Option<Duration>,
    /// The WAL's ledger of each group's latest engine (#709). The engine
    /// records its OpenRaft work as soon as its Raft starts, so a start that
    /// fails after that still keeps the group closed until the work ended.
    pub(crate) engine_work: Option<crate::openraft_work::EngineWorkLedger>,
}

impl RaftGroupEngineOptions {
    /// The options of an engine behind `recovery`, with none of the
    /// optional capabilities.
    pub fn gated(recovery: Arc<crate::GroupRejoin>) -> Self {
        Self {
            apply_stop_signal: None,
            #[cfg(any(test, madsim, feature = "fault-injection"))]
            apply_fault: None,
            metrics: None,
            cold_store: None,
            snapshot_store: None,
            snapshot_build: None,
            snapshot_install: None,
            snapshot_record: None,
            recovery,
            peer_cluster: None,
            fence: None,
            #[cfg(test)]
            work_stop_timeout: None,
            engine_work: None,
        }
    }

    /// The options of `node_id`'s engine of `placement`'s group on `store`,
    /// behind the recovery gate the engine factories open from the store,
    /// for a test that starts the engine below the recovery drivers.
    #[cfg(test)]
    pub(crate) async fn gated_on(
        node_id: u64,
        placement: ShardPlacement,
        store: &Arc<crate::RaftGroupFileLogStore>,
    ) -> Self {
        Self::gated(Arc::new(
            crate::GroupRejoin::durable(node_id, RaftTarget::Data(placement.raft_group_id), store)
                .await
                .expect("open the recovery gate"),
        ))
    }

    /// These options, with the engine recording its OpenRaft work in
    /// `wal`'s ledger as the node's engine factories record theirs (#709),
    /// for simulations that build their engines themselves.
    #[cfg(madsim)]
    pub fn recording_work_in(self, wal: &crate::RaftWal) -> Self {
        Self {
            engine_work: Some(wal.engine_work_ledger()),
            fence: Some(wal.fence()),
            ..self
        }
    }
}

/// A start of an engine that fails once its Raft started, for tests
/// ([`RaftGroupEngine::fail_start`]).
#[cfg(test)]
#[derive(Debug, Clone)]
pub(crate) struct StartupFault {
    pub(crate) release: Arc<crate::rt::sync::Notify>,
}

pub struct RaftGroupEngine {
    /// The recovery gate the engine started with
    /// ([`RaftGroupEngineOptions::recovery`]), the only one
    /// [`Self::publish_recovery`] binds. `None` only for a forwarded read's
    /// engine, which binds none.
    pub(crate) built_with_gate: Option<Arc<crate::GroupRejoin>>,
    pub(crate) rejoin: std::sync::Mutex<Option<Arc<crate::GroupRejoin>>>,
    /// The group's history on this replica, and the leader's fence while it
    /// is pending (#581 sections 4.3 and 4.5).
    pub(crate) history: Arc<crate::history::GroupHistory>,
    pub(crate) apply_health: crate::apply_failure::ApplyHealth,
    /// Admits the snapshot installs peers send and the snapshot GC passes
    /// the registry runs on this engine's holds, each holding the engine's
    /// token until it ends (#709, #687).
    pub(crate) snapshot_installs: Arc<crate::openraft_work::WorkAdmission>,
    pub(crate) metadata_serial:
        Arc<crate::rt::sync::Mutex<crate::state_machine::MetadataPublicationState>>,
    pub(crate) recovery_tasks: crate::rejoin::RecoveryGate,
    pub(crate) raft: Raft<UrsulaRaftTypeConfig, RaftGroupStateMachine>,
    pub(crate) placement: ShardPlacement,
    pub(crate) cold_store: Option<ColdStoreHandle>,
    pub(crate) cold_index_cache: Option<Arc<ColdIndexPageCache<ColdStoreColdIndexPageStore>>>,
    /// The group's coalescing ReadIndex barrier, shared with the runtime and
    /// with forwarded gRPC reads (through the registry).
    pub(crate) read_barrier: Arc<ReadIndexBarrier>,
    /// See [`RaftGroupEngineOptions::peer_cluster`].
    pub(crate) peer_cluster: Option<crate::PeerCluster>,
    /// The state machine's log gauge, which also holds its applied
    /// membership (#613).
    pub(crate) log_gauge: Arc<crate::snapshot_cadence::GroupLogGauge>,
    /// The engine's snapshot store, install coordinator and holds, which
    /// the registry copies incoming snapshots and runs GC passes with
    /// (#687).
    pub(crate) snapshots: crate::registry::GroupSnapshots,
    /// The status the replica's reconcile shell publishes, which the
    /// registry serves in the group's metrics. `None` only for a forwarded
    /// read's engine, which runs no shell.
    pub(crate) reconcile:
        Option<crate::rt::sync::watch::Sender<ursula_proto::placement::ReconcileStatus>>,
    /// The work OpenRaft runs for this engine on tasks of its own, which
    /// [`Self::shutdown`] waits for (#709).
    pub(crate) openraft_work: crate::openraft_work::OpenRaftWork,
    /// The snapshot sends of the engine's network clients that run.
    pub(crate) snapshot_sends: crate::openraft_work::SnapshotSends,
    /// What the target of each leadership transfer of the engine answered.
    pub(crate) transfer_answers: crate::openraft_work::TransferAnswers,
    /// What dropping the engine stops, until its shutdown ran (#709).
    pub(crate) drop_stop: std::sync::Mutex<DropStop>,
    /// How long [`Self::shutdown`] waits for that work.
    pub(crate) work_stop_timeout: Duration,
}

/// What dropping a group engine stops (#709).
pub(crate) enum DropStop {
    /// Nothing: the engine recorded no work, as a forwarded read's engine
    /// value, or its shutdown already ran.
    Nothing,
    /// The engine's Raft and the work OpenRaft runs for it, in a shutdown
    /// in the background whose task the ledger keeps. An engine dropped
    /// before its shutdown, as one whose start failed or one a group actor
    /// that panicked dropped, otherwise runs on, its Raft held by the
    /// registry, and its group would never open again.
    InBackground(crate::openraft_work::EngineWorkLedger),
}

/// What a replica's shutdown stops, of either plane, owning nothing of the
/// replica, so that one dropped before its shutdown runs the same steps in
/// the background.
pub(crate) struct EngineStopper<SM: RaftStateMachine<UrsulaRaftTypeConfig> = RaftGroupStateMachine>
{
    pub(crate) snapshot_installs: Arc<crate::openraft_work::WorkAdmission>,
    pub(crate) raft: Raft<UrsulaRaftTypeConfig, SM>,
    pub(crate) metadata_serial:
        Arc<crate::rt::sync::Mutex<crate::state_machine::MetadataPublicationState>>,
    pub(crate) openraft_work: crate::openraft_work::OpenRaftWork,
    pub(crate) group: RaftTarget,
    pub(crate) work_stop_timeout: Duration,
}

impl<SM: RaftStateMachine<UrsulaRaftTypeConfig>> EngineStopper<SM> {
    pub(crate) async fn stop(
        self,
        recovery_tasks: &crate::rejoin::RecoveryGate,
    ) -> Result<(), GroupEngineError> {
        // No snapshot install is admitted any more. One already admitted
        // holds the engine's token, so the wait below covers it.
        self.snapshot_installs.close();
        recovery_tasks.shutdown().await;
        let result = self
            .raft
            .shutdown()
            .await
            .map_err(crate::owner::owner_stopped);
        // OpenRaft's shutdown leaves its state-machine worker and the
        // snapshot builds it spawned running, so the publication closes
        // here: a publication already running ends first, since
        // cancellation cannot stop an admitted blocking fsync, and none
        // runs after (#489).
        crate::state_machine::close_snapshot_metadata(&self.metadata_serial).await;
        // Then the worker finishes what it already received, a build stops
        // its write and its GC pass, network clients stop their RPCs, and an
        // admitted install or GC pass stops. Only once all of it ended may
        // the WAL close or the group open again: nothing of this engine
        // changes the group's state, its gauges or its snapshot objects
        // after this, sends nothing, and holds nothing of its
        // log store (#709). A simulation's negative control skips the wait.
        if ursula_stream::sim_controls::off(ursula_stream::sim_controls::Defence::EngineWorkWait) {
            return result;
        }
        self.openraft_work
            .stop(self.group, self.work_stop_timeout)
            .await
            .map_err(GroupEngineError::Infra)?;
        result
    }
}

impl Drop for RaftGroupEngine {
    /// Stops an engine dropped before its shutdown ([`DropStop`]).
    fn drop(&mut self) {
        let drop_stop = std::mem::replace(
            self.drop_stop
                .get_mut()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            DropStop::Nothing,
        );
        let DropStop::InBackground(ledger) = drop_stop else {
            return;
        };
        let raft_group_id = self.placement.raft_group_id;
        let stopper = self.stopper();
        let recovery_tasks = std::mem::take(&mut self.recovery_tasks);
        let stopping = crate::rt::try_spawn(async move {
            if let Err(error) = stopper.stop(&recovery_tasks).await {
                tracing::warn!(
                    raft_group_id = raft_group_id.0,
                    %error,
                    "failed to stop a group engine dropped before its shutdown"
                );
            }
        });
        match stopping {
            Some(stopping) => {
                tracing::info!(
                    raft_group_id = raft_group_id.0,
                    "stopping a group engine dropped before its shutdown"
                );
                ledger.keep_stopping(raft_group_id, stopping);
            }
            None => tracing::error!(
                raft_group_id = raft_group_id.0,
                "a group engine was dropped before its shutdown outside a runtime, so its group \
                 stays closed until its process restarts"
            ),
        }
    }
}

/// A request-scoped engine over a registered group's shared handles, for
/// one read a follower forwarded (`group_read`). It is not the group's
/// engine: it hands OpenRaft nothing and has no shutdown, so it reads and
/// goes away with the request.
pub(crate) struct ForwardedReadEngine {
    pub(crate) history: Arc<crate::history::GroupHistory>,
    pub(crate) apply_health: crate::apply_failure::ApplyHealth,
    pub(crate) raft: Raft<UrsulaRaftTypeConfig, RaftGroupStateMachine>,
    pub(crate) placement: ShardPlacement,
    pub(crate) read_barrier: Arc<ReadIndexBarrier>,
    pub(crate) cold_store: Option<ColdStoreHandle>,
    pub(crate) cold_index_cache: Option<Arc<ColdIndexPageCache<ColdStoreColdIndexPageStore>>>,
    pub(crate) peer_cluster: Option<crate::PeerCluster>,
    pub(crate) log_gauge: Arc<crate::snapshot_cadence::GroupLogGauge>,
    pub(crate) snapshots: crate::registry::GroupSnapshots,
}

impl ForwardedReadEngine {
    /// The engine value the read runs on. Its lifecycle parts own nothing.
    fn reader(self) -> RaftGroupEngine {
        RaftGroupEngine {
            built_with_gate: None,
            rejoin: Default::default(),
            history: self.history,
            apply_health: self.apply_health,
            snapshot_installs: Arc::default(),
            metadata_serial: Arc::default(),
            recovery_tasks: crate::rejoin::RecoveryGate::default(),
            raft: self.raft,
            placement: self.placement,
            cold_store: self.cold_store,
            cold_index_cache: self.cold_index_cache,
            read_barrier: self.read_barrier,
            peer_cluster: self.peer_cluster,
            log_gauge: self.log_gauge,
            snapshots: self.snapshots,
            reconcile: None,
            openraft_work: crate::openraft_work::OpenRaftWork::none(),
            snapshot_sends: Default::default(),
            transfer_answers: Default::default(),
            drop_stop: std::sync::Mutex::new(DropStop::Nothing),
            work_stop_timeout: crate::openraft_work::ENGINE_WORK_STOP_TIMEOUT,
        }
    }

    pub(crate) async fn head_stream(
        self,
        request: HeadStreamRequest,
        placement: ShardPlacement,
    ) -> Result<ursula_runtime::HeadStreamResponse, GroupEngineError> {
        let mut reader = self.reader();
        GroupEngine::head_stream(&mut reader, request, placement).await
    }

    pub(crate) async fn read_stream(
        self,
        request: ReadStreamRequest,
        placement: ShardPlacement,
    ) -> Result<ursula_runtime::ReadStreamResponse, GroupEngineError> {
        let mut reader = self.reader();
        GroupEngine::read_stream(&mut reader, request, placement).await
    }
}

/// Whether a read's error may hold only for a replica's lagging state: a
/// missing stream, an offset beyond the tail and an offset below the
/// retained offset may all be the answer of an incarnation the replica has
/// not seen replaced, or of a tail it has not applied yet. A follower
/// forwards such a read to the leader, and the leader answers it only after
/// a ReadIndex round, so none of these comes from a state that lags. They
/// are rare, and the rounds coalesce.
pub(crate) fn may_hold_only_for_a_lagging_state(error: &GroupEngineError) -> bool {
    matches!(
        error.code(),
        Some(
            StreamErrorCode::StreamNotFound
                | StreamErrorCode::OffsetOutOfRange
                | StreamErrorCode::StreamGone
        )
    )
}

/// Records that a leader's read barrier (`Defence::ImmutableLeaderBarrier`)
/// starts a ReadIndex round for a read it would otherwise answer from its
/// own state, so a simulation shows the barrier decided that read.
fn barrier_round() {
    ursula_stream::sim_controls::note_fired(
        ursula_stream::sim_controls::Defence::ImmutableLeaderBarrier,
    );
}

/// The OpenRaft config a replica runs with behind its recovery gate: it
/// allows log reversion. A follower that lost entries it had acknowledged
/// answers a conflict below the index its leader saw it match, and the
/// leader rewinds its progress for that follower and replicates its log to
/// it again, in place. The gate is what makes that safe. A replica that may
/// have lost acknowledged entries starts with its gate closed, votes for no
/// candidate until it applied a fresh leader barrier, and the leader holds
/// every committed entry. Every replica, data or meta, runs behind a gate.
pub(crate) fn config_for_recovery(config: Arc<Config>) -> Arc<Config> {
    let rewind =
        !ursula_stream::sim_controls::off(ursula_stream::sim_controls::Defence::FollowerRewind);
    Arc::new(Config {
        allow_log_reversion: Some(rewind),
        // The startup campaign is independent of enable_elect in OpenRaft.
        // A replica held out by election policy must skip that campaign too.
        enable_leader_restore: Some(
            config.enable_elect && config.enable_leader_restore.unwrap_or(true),
        ),
        ..(*config).clone()
    })
}

impl RaftGroupEngine {
    /// The node fence this replica's leadership reads.
    pub(crate) fn fence(&self) -> &ursula_runtime::NodeFence {
        self.read_barrier.owner().fence()
    }

    /// This replica's last contact with its leader, which its leadership
    /// reads too.
    pub(crate) fn contact(&self) -> &crate::LeaderContact {
        self.read_barrier.owner().contact()
    }

    /// This replica's view of its group's leadership, by the one leader
    /// predicate, which reads the node fence.
    fn leadership(&self) -> GroupLeadership {
        self.read_barrier.owner().leadership()
    }

    /// Whether this replica leads, by the one leader predicate. Every
    /// leader-gated job of the engine stops here while the node is fenced.
    fn leads(&self) -> bool {
        self.leadership().leads()
    }

    /// Whether this replica counts as a voter, by the one voter predicate
    /// ([`crate::GroupRejoin::counts`]). A forwarded read's engine binds no
    /// gate and reads as one that counts, as it did before placement.
    fn counts_as_voter(&self) -> bool {
        self.built_with_gate
            .as_ref()
            .is_none_or(|gate| gate.counts() == ursula_control::Counts::Voter)
    }

    /// Fails a start once its Raft runs, for tests: the state-machine
    /// worker runs an external function that waits for `fault.release`
    /// first, so the failed engine's work outlives its start.
    #[cfg(test)]
    pub(crate) async fn fail_start(&self, fault: &StartupFault) -> GroupEngineError {
        let release = Arc::clone(&fault.release);
        if let Err(error) = self
            .raft
            .external_state_machine_request(move |_state_machine| {
                Box::pin(async move { release.notified().await })
            })
            .await
        {
            return crate::owner::owner_stopped(error);
        }
        GroupEngineError::Infra(ursula_runtime::GroupInfraError::LeaderWaitTimedOut {
            group: RaftTarget::Data(self.placement.raft_group_id),
            timeout_ms: 0,
        })
    }

    /// An engine behind `recovery` on a node of the test cluster with no
    /// configured peers, for a test of the engine and its gate below the
    /// recovery drivers: it starts no driver, so the test binds the gate
    /// and initializes the group itself.
    #[cfg(test)]
    pub(crate) async fn new_node_with_log_store_and_network<NF, LS>(
        placement: ShardPlacement,
        node_id: u64,
        config: Arc<Config>,
        network_factory: NF,
        log_store: LS,
        recovery: Arc<crate::GroupRejoin>,
    ) -> Result<Self, GroupEngineError>
    where
        NF: RaftNetworkFactory<UrsulaRaftTypeConfig>,
        NF::Network: openraft::RaftNetworkV2<UrsulaRaftTypeConfig, SnapshotData = SnapshotData>,
        LS: RaftLogStorage<UrsulaRaftTypeConfig>,
    {
        Self::new_node_with_log_store_network_and_options(
            placement,
            node_id,
            config,
            network_factory,
            log_store,
            RaftGroupEngineOptions::gated(recovery),
        )
        .await
    }

    /// [`Self::new_node_with_log_store_and_network`] with `options`, on a
    /// node of the test cluster with no configured peers unless `options`
    /// names its peer cluster.
    #[cfg(test)]
    pub(crate) async fn new_node_with_log_store_network_and_options<NF, LS>(
        placement: ShardPlacement,
        node_id: u64,
        config: Arc<Config>,
        network_factory: NF,
        log_store: LS,
        options: RaftGroupEngineOptions,
    ) -> Result<Self, GroupEngineError>
    where
        NF: RaftNetworkFactory<UrsulaRaftTypeConfig>,
        NF::Network: openraft::RaftNetworkV2<UrsulaRaftTypeConfig, SnapshotData = SnapshotData>,
        LS: RaftLogStorage<UrsulaRaftTypeConfig>,
    {
        Self::new_node(
            placement,
            node_id,
            config,
            network_factory,
            log_store,
            RaftGroupEngineOptions {
                peer_cluster: Some(
                    options
                        .peer_cluster
                        .clone()
                        .unwrap_or_else(|| crate::peer_cluster::test_peer_cluster(node_id)),
                ),
                ..options
            },
        )
        .await
    }

    pub async fn new_node<NF, LS>(
        placement: ShardPlacement,
        node_id: u64,
        config: Arc<Config>,
        network_factory: NF,
        log_store: LS,
        options: RaftGroupEngineOptions,
    ) -> Result<Self, GroupEngineError>
    where
        NF: RaftNetworkFactory<UrsulaRaftTypeConfig>,
        NF::Network: openraft::RaftNetworkV2<UrsulaRaftTypeConfig, SnapshotData = SnapshotData>,
        LS: RaftLogStorage<UrsulaRaftTypeConfig>,
    {
        Self::new_node_observed(
            placement,
            node_id,
            config,
            network_factory,
            log_store,
            options,
            Default::default(),
        )
        .await
    }

    pub(crate) async fn new_node_observed<NF, LS>(
        placement: ShardPlacement,
        node_id: u64,
        config: Arc<Config>,
        network_factory: NF,
        log_store: LS,
        options: RaftGroupEngineOptions,
        apply_health: crate::apply_failure::ApplyHealth,
    ) -> Result<Self, GroupEngineError>
    where
        NF: RaftNetworkFactory<UrsulaRaftTypeConfig>,
        NF::Network: openraft::RaftNetworkV2<UrsulaRaftTypeConfig, SnapshotData = SnapshotData>,
        LS: RaftLogStorage<UrsulaRaftTypeConfig>,
    {
        let RaftGroupEngineOptions {
            apply_stop_signal,
            #[cfg(any(test, madsim, feature = "fault-injection"))]
            apply_fault,
            metrics,
            cold_store,
            snapshot_store,
            snapshot_build,
            snapshot_install,
            snapshot_record,
            recovery,
            peer_cluster,
            fence,
            #[cfg(test)]
            work_stop_timeout,
            engine_work,
        } = options;
        #[cfg(test)]
        let work_stop_timeout =
            work_stop_timeout.unwrap_or(crate::openraft_work::ENGINE_WORK_STOP_TIMEOUT);
        #[cfg(not(test))]
        let work_stop_timeout = crate::openraft_work::ENGINE_WORK_STOP_TIMEOUT;
        let snapshot_store = snapshot_store.unwrap_or_else(default_snapshot_store);
        let snapshot_build = snapshot_build.unwrap_or_default();
        let log_gauge = snapshot_build.log_gauge(placement.raft_group_id.0);
        // A purge an earlier incarnation of the group's Raft held its builds
        // for is not pending in the new one (#669).
        snapshot_build.release_purge(placement.raft_group_id.0);
        // A purge through a snapshot holds the group's builds until the log
        // is purged or as many entries applied past it as OpenRaft keeps.
        log_gauge.set_log_keep(config.max_in_snapshot_log_to_keep);
        let snapshot_install = snapshot_install.unwrap_or_default();
        let mut state_machine = RaftGroupStateMachine::new_with_stores_and_snapshot_install(
            placement,
            metrics,
            cold_store.clone(),
            snapshot_store.clone(),
            snapshot_build,
            snapshot_install.clone(),
            snapshot_record.map_or(RecordSite::NoRecord, RecordSite::Store),
        );
        state_machine.apply_stop_signal = apply_stop_signal;
        state_machine.apply_health = apply_health.clone();
        #[cfg(any(test, madsim, feature = "fault-injection"))]
        {
            state_machine.apply_fault = apply_fault;
        }
        state_machine
            .restore_persisted_snapshot()
            .await
            .map_err(GroupEngineError::from)?;
        let snapshots = crate::registry::GroupSnapshots {
            store: snapshot_store,
            install: snapshot_install,
            holds: state_machine.holds.clone(),
        };
        // One page cache per group, shared by the read path and the state
        // machine: invalidations on apply (FlushCold, CompactCold, snapshot
        // install) then reach reads on every replica, followers included.
        let cold_index_cache = state_machine.engine.cold_index_cache();
        let history = crate::history::GroupHistory::new(
            RaftTarget::Data(placement.raft_group_id),
            state_machine.engine.subscribe_history(),
        );
        history.set_plan(recovery.recovery_record());
        let metadata_serial = state_machine.metadata_serial.clone();
        let apply_health = state_machine.apply_health.clone();
        // Everything OpenRaft runs the engine's work with holds the
        // engine's token: the state machine, with the snapshot builders it
        // creates, the network factory, with the clients it creates, and the
        // log store, with the readers it hands out. So do the snapshot
        // installs the engine admits (#709).
        let (openraft_work, work) = crate::openraft_work::OpenRaftWork::start();
        let snapshot_installs = Arc::new(crate::openraft_work::WorkAdmission::new(
            work.as_kind(crate::openraft_work::WorkKind::Install),
        ));
        let snapshot_sends = crate::openraft_work::SnapshotSends::default();
        let transfer_answers = crate::openraft_work::TransferAnswers::default();
        let network_factory = crate::openraft_work::TrackedNetworkFactory::new(
            network_factory,
            work.as_kind(crate::openraft_work::WorkKind::Client),
            snapshot_sends.clone(),
            transfer_answers.clone(),
        );
        let log_store = crate::openraft_work::TrackedLogStore::new(
            log_store,
            work.as_kind(crate::openraft_work::WorkKind::Reader),
        );
        state_machine.work = work;
        let config = config_for_recovery(config);
        let raft = Raft::<UrsulaRaftTypeConfig, RaftGroupStateMachine>::new(
            node_id,
            config,
            network_factory,
            log_store,
            state_machine,
        )
        .await
        .map_err(|err| {
            tracing::error!(raft_group_id = placement.raft_group_id.0, error = %err, "Raft initialization failed");
            apply_health
                .check(RaftTarget::Data(placement.raft_group_id))
                .err()
                .unwrap_or_else(|| crate::owner::owner_stopped(&err))
        })?;
        // From here the Raft runs: the group opens again only once its work
        // ended, whether this engine starts or not (#709).
        let drop_stop = match engine_work {
            Some(ledger) => {
                ledger.record(placement.raft_group_id, openraft_work.ended());
                DropStop::InBackground(ledger)
            }
            None => DropStop::Nothing,
        };
        // `Raft::new` applied the log the restored snapshot does not cover:
        // a removal it applied again is due at once (#669).
        log_gauge.replay_ended();

        // Every replica runs the history driver: a leader proposes the
        // event it owes, and every replica retires a satisfied plan.
        let recovery_tasks = crate::rejoin::RecoveryGate::default();
        recovery_tasks.push(crate::rt::spawn(crate::history::run_history_driver(
            raft.clone(),
            history.clone(),
        )));
        Ok(Self {
            built_with_gate: Some(recovery),
            rejoin: Default::default(),
            history,
            apply_health,
            recovery_tasks,
            snapshot_installs,
            metadata_serial,
            read_barrier: Arc::new(ReadIndexBarrier::new(
                raft.clone(),
                fence.unwrap_or_else(ursula_runtime::NodeFence::unleased),
            )),
            raft,
            placement,
            cold_store,
            cold_index_cache,
            peer_cluster,
            log_gauge,
            snapshots,
            reconcile: Some(
                crate::rt::sync::watch::channel(crate::rejoin::initial_status(
                    ursula_runtime::unix_time_ms(),
                ))
                .0,
            ),
            openraft_work,
            snapshot_sends,
            transfer_answers,
            drop_stop: std::sync::Mutex::new(drop_stop),
            work_stop_timeout,
        })
    }

    /// The replica's barrier, recovery gate, history, apply health and
    /// reconcile status, which every plane's replica has: what the registry
    /// publishes and the reconcile shell runs on.
    pub(crate) fn replica_core(&self) -> crate::replica::ReplicaCore {
        crate::replica::ReplicaCore {
            barrier: self.read_barrier.clone(),
            recovery: self
                .rejoin
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone(),
            history: self.history.clone(),
            apply_health: self.apply_health.clone(),
            reconcile: self
                .reconcile
                .as_ref()
                .map(crate::rt::sync::watch::Sender::subscribe),
            snapshot_sends: self.snapshot_sends.clone(),
            transfer_answers: self.transfer_answers.clone(),
        }
    }

    /// The voter configs of the membership this replica keeps when a
    /// recovery plan cuts its log back to its committed entry (#613).
    pub fn kept_voter_configs(&self) -> Vec<BTreeSet<u64>> {
        let committed = openraft::rt::WatchReceiver::borrow_watched(&self.raft.metrics())
            .local_committed
            .map(|id| id.index);
        let rejoin = self
            .rejoin
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        crate::rejoin::kept_membership_of(
            rejoin.as_deref(),
            committed,
            self.log_gauge.applied_membership(),
        )
        .membership()
        .get_joint_config()
        .clone()
    }

    /// Initializes the group with the voters `nodes`, for a unit test that
    /// runs no bootstrap driver. Everywhere else the replica's bootstrap
    /// driver initializes a fresh group, once every voter reported it empty.
    #[cfg(all(test, not(madsim)))]
    pub(crate) async fn initialize_membership(
        &self,
        nodes: BTreeSet<u64>,
    ) -> Result<(), GroupEngineError> {
        let initialized = self
            .raft
            .is_initialized()
            .await
            .map_err(crate::owner::owner_stopped)?;
        if initialized {
            return Ok(());
        }
        self.raft
            .initialize(nodes)
            .await
            .map_err(|err| openraft_error::initialize_error(self.placement.raft_group_id, err))
    }

    pub async fn wait_for_current_leader(
        &self,
        node_id: u64,
        timeout: Duration,
    ) -> Result<(), GroupEngineError> {
        self.raft
            .wait(Some(timeout))
            .current_leader(node_id, "OpenRaft group should observe expected leader")
            .await
            .map(|_| ())
            .map_err(|err| {
                openraft_error::leader_wait_error(self.placement.raft_group_id, timeout, err)
            })
    }

    /// Starts a new term with this leader's own campaign: it steps down to
    /// `target`, another node, as a stalled leadership transfer's step-down
    /// does, and campaigns at once, without that step-down's pre-vote
    /// round. A single-voter group, or
    /// a campaign the other voters grant, re-elects this node in a new term,
    /// as a fault that ends a leadership without moving it.
    #[cfg(any(test, madsim, feature = "fault-injection"))]
    pub async fn step_down_and_campaign(
        &self,
        target: u64,
    ) -> Result<crate::StepDown, crate::StepDownError> {
        let vote = self.raft.metrics().borrow_watched().vote;
        crate::owner::step_down_and_campaign(&self.raft, vote, target).await
    }

    pub fn raft_handle(&self) -> Raft<UrsulaRaftTypeConfig, RaftGroupStateMachine> {
        self.raft.clone()
    }

    /// The group's history on this replica (#581 section 4.3).
    pub fn history(&self) -> &crate::GroupHistory {
        &self.history
    }

    /// Bind one recovery gate to this exact engine and publish its complete
    /// resources. Re-publication preserves that gate; another gate is refused.
    pub fn publish_recovery(
        &self,
        gate: Arc<crate::GroupRejoin>,
        registry: &crate::RaftGroupHandleRegistry,
    ) -> Result<(), GroupEngineError> {
        if gate.group() != RaftTarget::Data(self.placement.raft_group_id) {
            return Err(GroupEngineError::Infra(
                ursula_runtime::GroupInfraError::RecoveryGroupMismatch {
                    expected: RaftTarget::Data(self.placement.raft_group_id),
                    actual: gate.group(),
                },
            ));
        }
        // Only the gate the engine started with, whose OpenRaft runs with
        // log reversion. A forwarded read's engine started with none and
        // binds none.
        if !self
            .built_with_gate
            .as_ref()
            .is_some_and(|built| Arc::ptr_eq(built, &gate))
        {
            return Err(GroupEngineError::Infra(
                ursula_runtime::GroupInfraError::RecoveryAlreadyBound {
                    group: RaftTarget::Data(self.placement.raft_group_id),
                },
            ));
        }
        let mut binding = self
            .rejoin
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(bound) = binding.as_ref() {
            if !Arc::ptr_eq(bound, &gate) {
                return Err(GroupEngineError::Infra(
                    ursula_runtime::GroupInfraError::RecoveryAlreadyBound {
                        group: RaftTarget::Data(self.placement.raft_group_id),
                    },
                ));
            }
        } else {
            gate.bind(&self.raft_handle())?;
            self.history.bind_rejoin(&gate);
            *binding = Some(gate);
        }
        drop(binding);
        registry.register_engine(self);
        Ok(())
    }

    /// Attach production recovery drivers with an injected transport, over
    /// the group's placement `inputs`.
    pub fn attach_recovery<T: crate::RecoveryTransport>(
        &self,
        gate: Arc<crate::GroupRejoin>,
        registry: &crate::RaftGroupHandleRegistry,
        inputs: &dyn crate::PlacementInputs,
        transport: T,
        config: crate::RecoveryConfig,
    ) -> Result<(), GroupEngineError> {
        self.recovery_tasks
            .attach(self, gate, registry, inputs, transport, config)
    }

    pub async fn shutdown(&self) -> Result<(), GroupEngineError> {
        let stopped = self.stopper().stop(&self.recovery_tasks).await;
        // Dropping the engine stops nothing more, whether the shutdown
        // waited for all of its work or not: its Raft stopped, and the
        // ledger keeps the group closed until the work ended (#709).
        *self
            .drop_stop
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = DropStop::Nothing;
        stopped
    }

    /// What the engine's shutdown stops ([`EngineStopper`]).
    fn stopper(&self) -> EngineStopper {
        EngineStopper {
            snapshot_installs: Arc::clone(&self.snapshot_installs),
            raft: self.raft.clone(),
            metadata_serial: Arc::clone(&self.metadata_serial),
            openraft_work: self.openraft_work.clone(),
            group: RaftTarget::Data(self.placement.raft_group_id),
            work_stop_timeout: self.work_stop_timeout,
        }
    }

    /// This replica's applied group state, leader or follower (simulation
    /// introspection: replicas compare producer state, bounded-state
    /// Invariant 12).
    #[cfg(madsim)]
    pub async fn sim_local_group_snapshot(
        &self,
    ) -> Result<ursula_runtime::GroupSnapshot, GroupEngineError> {
        self.with_applied_state(move |state_machine| {
            Box::pin(async move { state_machine.group_snapshot().await })
        })
        .await?
    }

    /// What this replica's applied state holds for a stream, read past every
    /// fence: simulation introspection only, never a client answer.
    #[cfg(madsim)]
    pub async fn sim_read_local_stream(
        &self,
        request: ReadStreamRequest,
        placement: ShardPlacement,
    ) -> Result<ursula_runtime::ReadStreamResponse, GroupEngineError> {
        let stream_id = request.stream_id.clone();
        let read_request = request.clone();
        let plan = self
            .with_applied_state(move |state_machine| {
                Box::pin(async move {
                    state_machine
                        .engine
                        .read_stream_plan_after_access(&read_request)
                })
            })
            .await??;
        GroupReadStreamParts::from_plan(
            placement,
            stream_id,
            plan,
            self.cold_store.clone(),
            self.cold_index_cache.clone(),
        )
        .into_response()
        .await
    }

    /// Proposes `command`, which names no object this node uploaded, under
    /// any leadership. An upload command goes through
    /// [`Self::write_upload`], and one proposed here is refused (F14j).
    pub(crate) async fn write(
        &self,
        command: StreamCommand,
    ) -> Result<GroupWriteResponse, GroupEngineError> {
        self.propose(command, ProposalFence::Unfenced).await
    }

    /// Proposes `command`, which names the object of `upload` as new, only
    /// under the leadership `upload` is fenced to (F14j). OpenRaft refuses
    /// it before it appends anything once that leadership ended, a
    /// re-election of this node included, and the refusal says that nothing
    /// was proposed, so the uploader deletes its object.
    pub(crate) async fn write_upload(
        &self,
        command: StreamCommand,
        upload: &ProposedUpload,
    ) -> Result<GroupWriteResponse, GroupEngineError> {
        let fence = match upload.fence() {
            UploadFence::Leader(leader) => {
                #[cfg(madsim)]
                {
                    for object in ursula_runtime::uploaded_objects(&command) {
                        ursula_runtime::cold_uploads::fence_ledger::note_proposed(object, leader);
                    }
                }
                ProposalFence::Leadership(leader)
            }
            // A Raft group has no leadership without replication: the
            // proposal guard refuses the upload as unfenced.
            UploadFence::Unreplicated => ProposalFence::Unfenced,
        };
        self.propose(command, fence).await
    }

    /// The one path a command of this engine takes to OpenRaft. The checks
    /// before the submission refuse it with nothing proposed. A submission
    /// that does not reach RaftCore proposed nothing either. One that
    /// reached it and lost its answer has an unknown outcome.
    async fn propose(
        &self,
        command: StreamCommand,
        fence: ProposalFence,
    ) -> Result<GroupWriteResponse, GroupEngineError> {
        // Refused before proposal: nothing was written.
        self.apply_health
            .check(RaftTarget::Data(self.placement.raft_group_id))?;
        let command = RaftCommand::Stream(command);
        self.history.admit_proposal(&self.raft, &command).await?;
        crate::forward::await_first_quorum_ack(&self.raft).await;
        crate::forward::refuse_unless_leader(&self.raft, self.fence(), self.contact())?;
        let expected_leader = crate::forward::proposal_leader(&command, fence)?;
        let expected = crate::forward::answer_kind(&command);
        let (responder, complete) = ProgressResponder::<UrsulaRaftTypeConfig, _>::complete_only();
        let request = self.raft.write(command).responder(responder);
        let request = match expected_leader {
            Some(leader) => request.with_leader(LeaderId {
                term: leader.term(),
                node_id: leader.node_id(),
            }),
            None => request,
        };
        // The send fails only when RaftCore is gone, and then it hands the
        // message back unsent: nothing was proposed.
        request.await.map_err(openraft_error::write_not_submitted)?;
        // RaftCore took the command: a group that stops now may already
        // have committed it, and applies it after repair. A leader that
        // lapses meanwhile may never answer it.
        let lease = crate::leadership::leader_lease(self.raft.config());
        let answer = crate::rt::select! {
            biased;
            answer = complete => answer.map_err(|_closed| openraft_error::write_answer_lost())?,
            () = crate::leadership::until_lapsed(self.raft.metrics(), self.fence(), lease) => {
                return openraft_error::write_outlived_leadership();
            }
        };
        match answer {
            Ok(response) => write_result_from_raft_response(response.data, expected)?,
            Err(refusal) => Err(openraft_error::client_write_refusal(
                &refusal,
                &self.leadership(),
            )),
        }
    }

    pub(crate) async fn forward_write_to_leader_if_follower(
        &self,
        _command: StreamCommand,
    ) -> Result<Option<GroupWriteResponse>, GroupEngineError> {
        crate::forward::refuse_unless_leader(&self.raft, self.fence(), self.contact())?;
        Ok(None)
    }

    pub(crate) async fn with_state_machine<V>(
        &self,
        f: impl FnOnce(&mut RaftGroupStateMachine) -> openraft::base::BoxFuture<V>
        + OptionalSend
        + 'static,
    ) -> Result<V, GroupEngineError>
    where
        V: OptionalSend + 'static,
    {
        self.apply_health
            .check(RaftTarget::Data(self.placement.raft_group_id))?;
        // A leader whose history is pending serves nothing (#581 section
        // 4.5); this covers every engine read and the early answers.
        self.history.admit(&self.raft).await?;
        self.with_applied_state(f).await
    }

    /// The applied state, without the leader's history fence: replica
    /// introspection only, never a client answer.
    pub(crate) async fn with_applied_state<V>(
        &self,
        f: impl FnOnce(&mut RaftGroupStateMachine) -> openraft::base::BoxFuture<V>
        + OptionalSend
        + 'static,
    ) -> Result<V, GroupEngineError>
    where
        V: OptionalSend + 'static,
    {
        self.apply_health
            .check(RaftTarget::Data(self.placement.raft_group_id))?;
        self.raft
            .with_state_machine(f)
            .await
            .map_err(crate::owner::owner_stopped)
    }

    /// Run faulty code from now on, as a deployment of a buggy binary does.
    #[cfg(any(test, madsim, feature = "fault-injection"))]
    pub async fn inject_apply_fault(
        &self,
        fault: crate::apply_failure::ApplyFault,
    ) -> Result<(), GroupEngineError> {
        self.with_state_machine(move |state| {
            Box::pin(async move {
                state.apply_fault = Some(fault);
            })
        })
        .await
    }

    /// The live stream's cold-index generation (F14g; 0 when absent).
    /// Pre-proposal cold-index page writes use it; it is what apply later
    /// sees for the same incarnation.
    pub(crate) async fn local_cold_index_generation(
        &self,
        stream_id: BucketStreamId,
    ) -> Result<u64, GroupEngineError> {
        self.with_state_machine(move |state_machine| {
            Box::pin(async move {
                state_machine
                    .engine
                    .cold_index_generation(&stream_id)
                    .unwrap_or(0)
            })
        })
        .await
    }

    pub(crate) async fn access_requires_write(
        &self,
        stream_id: BucketStreamId,
        now_ms: u64,
        renew_ttl: bool,
    ) -> Result<bool, GroupEngineError> {
        self.with_state_machine(move |state_machine| {
            Box::pin(async move {
                state_machine
                    .access_requires_write(&stream_id, now_ms, renew_ttl)
                    .await
            })
        })
        .await?
    }

    pub(crate) async fn ensure_stream_access(
        &self,
        stream_id: BucketStreamId,
        now_ms: u64,
        renew_ttl: bool,
    ) -> Result<Option<TouchStreamAccessResponse>, GroupEngineError> {
        if !self
            .access_requires_write(stream_id.clone(), now_ms, renew_ttl)
            .await?
        {
            return Ok(None);
        }
        let response = TouchStreamAccessResponse::try_from(
            self.write(StreamCommand::TouchStreamAccess {
                stream_id: stream_id.clone(),
                now_ms,
                renew_ttl,
            })
            .await?,
        )?;
        if response.expired {
            return Err(GroupEngineError::stream(
                StreamErrorCode::StreamNotFound,
                format!("stream '{stream_id}' does not exist"),
            ));
        }
        Ok(Some(response))
    }

    /// This replica's sample of its group's retirement clock in one tidy
    /// pass (F20, [`ursula_runtime::expiry_sweep::RetirementClock`]), taken
    /// on every replica from the applied state, so that a new leader
    /// retires on time: the usage seq through which the group's end records
    /// are due. 0, which folds nothing, when the applied state cannot be
    /// read: a leader's sweep then reports that error itself, and a
    /// follower logs it at debug.
    async fn sample_retirement(&self, request: TidyStreamsRequest) -> u64 {
        let now = crate::rt::time::Instant::now();
        let sampled = self
            .with_applied_state(move |state_machine| {
                Box::pin(async move {
                    state_machine.engine.sample_retirement(
                        now,
                        request.now_ms,
                        request.deleted_data_max_age,
                    )
                })
            })
            .await;
        match sampled {
            Ok(retire_through) => retire_through,
            Err(_reported_by_sweep) if self.leads() => 0,
            Err(error) => {
                tracing::debug!(
                    raft_group_id = self.placement.raft_group_id.0,
                    %error,
                    "retirement clock: the applied state cannot be read"
                );
                0
            }
        }
    }

    /// The leader's group sweep of one tidy pass (#669, F20,
    /// [`ursula_runtime::expiry_sweep`]): while the group is due at the
    /// pass's sweep clock and `retire_through`, proposes `Sweep`, at most
    /// `request.max_expiry_sweeps` entries and for at most
    /// `request.expiry_sweep_budget`. Each entry applies through
    /// [`Self::write`], with its apply-health, history and leadership
    /// checks. An error ends the sweep until the next pass, keeps the
    /// entries committed so far in the report, and lets the pass go on to
    /// `TidyStream`.
    async fn sweep(&self, request: TidyStreamsRequest, retire_through: u64) -> TidyStreamsResponse {
        let mut report = TidyStreamsResponse::default();
        if request.max_expiry_sweeps == 0 || !expiry_sweep::enabled() {
            return report;
        }
        let max = u64::try_from(request.max_expiry_sweeps).unwrap_or(u64::MAX);
        let now_ms = expiry_sweep::sweep_now_ms(request.now_ms);
        let started = crate::rt::time::Instant::now();
        loop {
            let due = match self
                .with_state_machine(move |state_machine| {
                    Box::pin(async move { state_machine.engine.sweep_due(now_ms, retire_through) })
                })
                .await
            {
                Ok(due) => due,
                Err(err) => {
                    expiry_sweep::interrupted(self.placement.raft_group_id, &err, &mut report);
                    break;
                }
            };
            if !due {
                break;
            }
            if report.expiry_sweeps >= max || started.elapsed() >= request.expiry_sweep_budget {
                expiry_sweep::capped(&mut report);
                break;
            }
            match expiry_sweep::settle(
                self.write(expiry_sweep::command(now_ms, retire_through))
                    .await,
            ) {
                Ok(swept) => expiry_sweep::applied(&mut report, &swept),
                Err(err) => {
                    expiry_sweep::interrupted(self.placement.raft_group_id, &err, &mut report);
                    break;
                }
            }
        }
        report
    }

    pub(crate) async fn require_local_leader_for_read(
        &self,
        operation: &str,
    ) -> Result<(), GroupEngineError> {
        if self.leads() {
            return Ok(());
        }
        Err(self.not_leader_for_read(operation).await)
    }

    async fn not_leader_for_read(&self, operation: &str) -> GroupEngineError {
        tracing::debug!(operation, "OpenRaft read has to run on the leader");
        let leadership = self.leadership();
        leadership_refusal(
            leadership.refusal_reason(),
            Proposal::NotProposed,
            self.read_barrier.owner().current_leader(),
            &leadership,
        )
    }

    /// Linearizable leader read (ReadIndex, D10): the read that follows
    /// cannot miss a write any leader acknowledged before it started. A
    /// deposed leader cut off from the quorum answers a forward (or 503)
    /// instead of a stale view; a follower gets the plain forward error.
    ///
    /// `read_index` is the index the runtime confirmed for this request
    /// before queueing it. While this replica leads and has applied
    /// it, the read needs no further round trip. Otherwise (forwarded gRPC
    /// reads, direct engine calls, an engine swapped since) the engine joins
    /// the group's coalescing barrier itself; see [`ReadIndexBarrier`].
    pub(crate) async fn require_linearizable_leader_read(
        &self,
        operation: &str,
        read_index: Option<u64>,
    ) -> Result<(), GroupEngineError> {
        self.linearizable_read_index(operation, read_index)
            .await
            .map(|_| ())
    }

    /// The plan of `request` against this replica's applied state. The
    /// outer error is the state machine's; the inner one is the read's.
    async fn plan_read(
        &self,
        request: &ReadStreamRequest,
    ) -> Result<Result<StreamReadPlan, GroupEngineError>, GroupEngineError> {
        let read_request = request.clone();
        self.with_state_machine(move |state_machine| {
            Box::pin(async move {
                state_machine
                    .engine
                    .read_stream_plan_after_access(&read_request)
            })
        })
        .await
    }

    /// [`Self::require_linearizable_leader_read`] that also returns the
    /// read index the read is served at: `read_index` itself when it was
    /// already confirmed and applied, otherwise the index of a new round.
    pub(crate) async fn linearizable_read_index(
        &self,
        operation: &str,
        read_index: Option<u64>,
    ) -> Result<u64, GroupEngineError> {
        self.require_local_leader_for_read(operation).await?;
        if let Some(read_index) = read_index
            && self.applied_index() >= read_index
        {
            return Ok(read_index);
        }
        match self.read_barrier.confirm_read_log_id().await? {
            Some(read_log_id) => Ok(read_log_id.index()),
            None => Err(self.not_leader_for_read(operation).await),
        }
    }

    fn applied_index(&self) -> u64 {
        self.raft
            .metrics()
            .borrow_watched()
            .last_applied
            .as_ref()
            .map_or(0, |log_id| log_id.index())
    }

    /// Where this follower forwards a leader RPC, when it follows a live
    /// leader ([`LeaderRole::Follows`]) and `raft.peers` lists it. A leader
    /// that `raft.peers` does not list gets nothing forwarded and no
    /// redirect. A replica that names itself leader but does not lead, a
    /// lapsed leader ([`LeaderRole::Lapsed`]), forwards nowhere: the RPC
    /// would come back to it. Nor does a follower that no longer hears its
    /// leader: a forward to a leader cut off from it would only wait.
    ///
    /// [`LeaderRole::Follows`]: crate::LeaderRole::Follows
    /// [`LeaderRole::Lapsed`]: crate::LeaderRole::Lapsed
    pub(crate) async fn leader_route(&self) -> Option<LeaderRoute> {
        let crate::LeaderRole::Follows { leader_id } = self.leadership().role else {
            return None;
        };
        let peer_cluster = self.peer_cluster.clone()?;
        let address = peer_cluster.cluster_url(leader_id)?;
        Some(LeaderRoute {
            peer_cluster,
            leader_id,
            address,
        })
    }
}

/// A read the group leader answers: the forwarded RPC, which the runtime
/// awaits outside the group actor.
fn leader_read(
    route: LeaderRoute,
    placement: ShardPlacement,
    request: ReadStreamRequest,
) -> GroupReadRoute<GroupReadStreamParts> {
    GroupReadRoute::Leader(Box::pin(async move {
        forward_read_stream_to_leader(route, placement, request)
            .await
            .map(GroupReadStreamParts::from_response)
    }))
}

impl GroupEngine for RaftGroupEngine {
    fn accepts_local_writes(&self) -> bool {
        self.leads()
    }

    fn upload_fence(&self) -> Option<UploadFence> {
        self.leadership().upload_fence()
    }

    fn history_watch(&self) -> Option<ursula_runtime::HistoryWatch> {
        Some(self.history.subscribe())
    }

    fn linearizable_read_barrier(&self) -> Option<Arc<dyn LinearizableReadBarrier>> {
        Some(self.read_barrier.clone())
    }

    fn create_stream<'a>(
        &'a mut self,
        request: CreateStreamRequest,
        placement: ShardPlacement,
        admission: ColdWriteAdmission,
    ) -> GroupCreateStreamFuture<'a> {
        if admission.max_hot_bytes_per_group.is_none() {
            return Box::pin(async move {
                CreateStreamResponse::try_from(self.write(StreamCommand::from(request)).await?)
            });
        }
        Box::pin(async move {
            let command = StreamCommand::from(request.clone());
            if let Some(response) = self.forward_write_to_leader_if_follower(command).await? {
                return CreateStreamResponse::try_from(response);
            }
            self.with_state_machine({
                let request = request.clone();
                move |state_machine| {
                    Box::pin(async move {
                        state_machine
                            .check_create_stream_cold_admission(request, placement, admission)
                            .await
                    })
                }
            })
            .await??;
            CreateStreamResponse::try_from(self.write(StreamCommand::from(request)).await?)
        })
    }

    fn create_stream_external<'a>(
        &'a mut self,
        request: CreateStreamExternalRequest,
        _placement: ShardPlacement,
    ) -> GroupCreateStreamFuture<'a> {
        Box::pin(async move {
            // The state keeps the initial payload as a direct reference
            // (F14g), so the engine writes no page entry before proposing.
            let upload = request.upload.clone();
            CreateStreamResponse::try_from(
                self.write_upload(StreamCommand::from(request), &upload)
                    .await?,
            )
        })
    }

    fn head_stream<'a>(
        &'a mut self,
        request: HeadStreamRequest,
        placement: ShardPlacement,
    ) -> GroupHeadStreamFuture<'a> {
        Box::pin(async move {
            self.route_head_stream(request, placement)
                .await?
                .resolve()
                .await
        })
    }

    fn route_write<'a>(
        &'a mut self,
        request: RouteWriteRequest,
        _placement: ShardPlacement,
    ) -> GroupRouteWriteFuture<'a> {
        Box::pin(async move {
            // The one leadership policy the front door routes by too.
            let route = self.leadership().write_route();
            let WriteRoute::Leader { fence, .. } = route else {
                return Ok(route);
            };
            // Only the leader answers early (#581 section 2.5). Applied
            // entries are committed, so a leader that was deposed a moment
            // ago still answers truly under the request's token.
            let Some(early) = request.early_answer_request() else {
                return Ok(route);
            };
            let early_answer = self
                .with_state_machine(move |state_machine| {
                    Box::pin(async move { state_machine.engine.producer_early_answer_now(&early) })
                })
                .await?;
            Ok(WriteRoute::Leader {
                early_answer,
                fence,
            })
        })
    }

    fn route_head_stream<'a>(
        &'a mut self,
        request: HeadStreamRequest,
        placement: ShardPlacement,
    ) -> GroupRouteHeadStreamFuture<'a> {
        Box::pin(async move {
            // #613: a replica holding an unsatisfied plan serves no client read.
            self.history
                .refuse_planned_read(&self.raft.metrics().borrow_watched())?;
            // A follower never answers a HEAD itself, so a replica that does
            // not count as a voter already reads like a leader-only read
            // here (design 9).
            if !self.leads()
                && let Some(route) = self.leader_route().await
            {
                return Ok(GroupReadRoute::Leader(Box::pin(
                    forward_head_stream_to_leader(route, placement, request),
                )));
            }
            if request.linearizable {
                self.require_linearizable_leader_read("head_stream", request.read_index)
                    .await?;
            } else {
                self.require_local_leader_for_read("head_stream").await?;
            }
            self.ensure_stream_access(request.stream_id.clone(), request.now_ms, false)
                .await?;
            self.with_state_machine(move |state_machine| {
                Box::pin(async move {
                    state_machine
                        .engine
                        .head_stream_after_access(&request, placement)
                })
            })
            .await?
            .map(GroupReadRoute::Local)
        })
    }

    fn bucket_usage<'a>(&'a mut self, _placement: ShardPlacement) -> GroupBucketUsageFuture<'a> {
        Box::pin(async move {
            // Served from the local applied state machine, follower or
            // leader: usage export tolerates replication lag, and a
            // leadership requirement would break node-local aggregation
            // whenever any group is led elsewhere.
            self.with_state_machine(move |state_machine| {
                Box::pin(async move {
                    Ok(ursula_runtime::GroupBucketUsage {
                        applied_index: state_machine
                            .last_applied_log_id
                            .map_or(0, |log_id| log_id.index()),
                        buckets: state_machine.engine.bucket_usage_report(),
                        snapshot_bytes: state_machine.engine.snapshot_bytes_by_bucket(),
                    })
                })
            })
            .await?
        })
    }

    fn stream_usage<'a>(
        &'a mut self,
        read: ursula_stream::StreamUsageRead,
        _placement: ShardPlacement,
    ) -> GroupStreamUsageFuture<'a> {
        Box::pin(async move {
            // Local applied state, follower or leader, like `bucket_usage`.
            // One call reads the last applied log id with the state it
            // applied, so the page and its log id come from one state.
            self.with_state_machine(move |state_machine| {
                Box::pin(async move {
                    let applied = state_machine.last_applied_log_id.map_or(
                        ursula_stream::UsageLogId { term: 0, index: 0 },
                        |log_id| ursula_stream::UsageLogId {
                            term: log_id.committed_leader_id().term,
                            index: log_id.index(),
                        },
                    );
                    Ok(state_machine.engine.stream_usage_view(&read, applied))
                })
            })
            .await?
        })
    }

    fn state_gauges<'a>(&'a mut self, _placement: ShardPlacement) -> GroupStateGaugesFuture<'a> {
        Box::pin(async move {
            // Local applied state, follower or leader, like `bucket_usage`.
            self.with_state_machine(move |state_machine| {
                Box::pin(async move { Ok(state_machine.engine.state_gauges()) })
            })
            .await?
        })
    }

    fn read_stream<'a>(
        &'a mut self,
        request: ReadStreamRequest,
        placement: ShardPlacement,
    ) -> GroupReadStreamFuture<'a> {
        Box::pin(async move {
            self.read_stream_parts(request, placement)
                .await?
                .into_response()
                .await
        })
    }

    fn read_stream_parts<'a>(
        &'a mut self,
        request: ReadStreamRequest,
        placement: ShardPlacement,
    ) -> GroupReadStreamPartsFuture<'a> {
        Box::pin(async move {
            self.route_read_stream(request, placement)
                .await?
                .resolve()
                .await
        })
    }

    fn route_read_stream<'a>(
        &'a mut self,
        request: ReadStreamRequest,
        placement: ShardPlacement,
    ) -> GroupRouteReadStreamFuture<'a> {
        Box::pin(async move {
            // #613: a replica holding an unsatisfied plan serves no client read.
            self.history
                .refuse_planned_read(&self.raft.metrics().borrow_watched())?;
            // A replica that does not count as a voter, such as an incoming
            // learner or a voter its group dropped, answers every client
            // read like a leader-only read (design 9): it forwards to a
            // known leader or refuses as a follower that knows none. A live
            // read pinned to its owner's read index keeps its own rule
            // below: every follower refuses it, and none forwards it.
            let mut request = request;
            if !request.leader_only
                && request.read_index.is_none()
                && !self.leads()
                && !self.counts_as_voter()
            {
                request.leader_only = true;
            }
            let original_request = request.clone();
            // A live read pinned to its owner's confirmed read index is
            // served only here, while this replica leads and has applied
            // that index; it is never forwarded (a just-elected leader may
            // not have applied what the owner confirmed).
            let owner_pinned = !request.leader_only && request.read_index.is_some();
            if owner_pinned {
                self.require_linearizable_leader_read("live read_stream", request.read_index)
                    .await?;
            }
            if request.leader_only {
                // A follower forwards with `leader_only` set, so the leader
                // linearizes the read too (field 6 of `ReadStreamReadV1`).
                if !self.leads()
                    && let Some(route) = self.leader_route().await
                {
                    return Ok(leader_read(route, placement, request));
                }
                self.require_linearizable_leader_read(
                    "leader-only read_stream",
                    request.read_index,
                )
                .await?;
            }
            if owner_pinned && !self.leads() {
                return Err(self.not_leader_for_read("live read_stream").await);
            }
            if !self.leads() {
                match self
                    .access_requires_write(request.stream_id.clone(), request.now_ms, true)
                    .await
                {
                    Ok(false) => {}
                    Ok(true) | Err(_) => {
                        if let Some(route) = self.leader_route().await {
                            return Ok(leader_read(route, placement, request));
                        }
                        self.require_local_leader_for_read("read_stream").await?;
                    }
                }
            }
            let stream_id = request.stream_id.clone();
            // The barrier below for what may hold only for a lagging state,
            // which this check's 404 is too.
            let linearize = !original_request.leader_only
                && !owner_pinned
                && !ursula_stream::sim_controls::off(
                    ursula_stream::sim_controls::Defence::ImmutableLeaderBarrier,
                );
            if self.leads() {
                match self
                    .ensure_stream_access(request.stream_id.clone(), request.now_ms, true)
                    .await
                {
                    Ok(_) => {}
                    Err(error) if linearize && may_hold_only_for_a_lagging_state(&error) => {
                        barrier_round();
                        self.require_linearizable_leader_read("read_stream", None)
                            .await?;
                        self.ensure_stream_access(request.stream_id.clone(), request.now_ms, true)
                            .await?;
                    }
                    Err(error) => return Err(error),
                }
            }
            let mut plan = self.plan_read(&request).await?;
            // A leader answers a read that may hold only for a lagging state
            // (a 404, 410 or 416), and an immutable-read chunk it cannot
            // mark, only from state that reflects every acknowledged write
            // (#581 section 5.3): one that was just elected, or was deposed
            // without knowing it, may not have applied them yet. Its 404 or
            // 410 could be for the stream before a recreate, and its chunk
            // short of one another replica marked. A markable answer holds
            // committed bytes and needs no round.
            if self.leads()
                && linearize
                && match &plan {
                    Ok(plan) => {
                        original_request.follower == FollowerRead::Immutable
                            && !immutable_read(
                                plan.offset,
                                plan.next_offset,
                                original_request.max_len,
                                ReadEnd::of(plan.up_to_date, plan.closed),
                            )
                    }
                    Err(error) => may_hold_only_for_a_lagging_state(error),
                }
            {
                barrier_round();
                self.require_linearizable_leader_read("read_stream", None)
                    .await?;
                plan = self.plan_read(&request).await?;
            }
            let plan = match plan {
                Ok(plan) => plan,
                // A follower may be behind a write that the leader has
                // already acknowledged. In that window, a read-after-write
                // cursor is beyond only the follower's local tail. Forward
                // instead of exposing a false permanent boundary error.
                Err(error)
                    if !owner_pinned
                        && !self.leads()
                        && may_hold_only_for_a_lagging_state(&error) =>
                {
                    if let Some(route) = self.leader_route().await {
                        // A stale local boundary is not authoritative. Confirm
                        // the leader and its applied prefix before deciding
                        // whether this stream/cursor actually exists.
                        let mut authoritative_request = original_request;
                        authoritative_request.leader_only = true;
                        return Ok(leader_read(route, placement, authoritative_request));
                    }
                    return Err(self.not_leader_for_read("read_stream boundary").await);
                }
                Err(error) => return Err(error),
            };
            let mut parts = GroupReadStreamParts::from_plan(
                placement,
                stream_id,
                plan,
                self.cold_store.clone(),
                self.cold_index_cache.clone(),
            );
            if owner_pinned && !self.leads() {
                return Err(self.not_leader_for_read("live read_stream").await);
            }
            if !self.leads() {
                match original_request.follower {
                    FollowerRead::Prefix => {
                        if parts.end() == ReadEnd::OpenTail {
                            if parts.payload_is_empty()
                                && let Some(route) = self.leader_route().await
                            {
                                return Ok(leader_read(route, placement, original_request));
                            }
                            parts.up_to_date = false;
                        }
                    }
                    // A follower answers an immutable-read chunk only when
                    // the answer is marked (#581 section 5.3): a chunk that
                    // reaches the follower's own open tail, or stops short of
                    // its end, may hold fewer bytes than the leader's, so the
                    // leader answers it. The leader never forwards.
                    FollowerRead::Immutable
                        if ursula_stream::sim_controls::off(
                            ursula_stream::sim_controls::Defence::FollowerMarkCheck,
                        ) =>
                    {
                        if parts.end() == ReadEnd::OpenTail {
                            parts.up_to_date = false;
                        }
                    }
                    FollowerRead::Immutable => {
                        if !parts.is_immutable(original_request.max_len) {
                            if let Some(route) = self.leader_route().await {
                                return Ok(leader_read(route, placement, original_request));
                            }
                            return Err(self.not_leader_for_read("immutable read_stream").await);
                        }
                    }
                }
            }
            Ok(GroupReadRoute::Local(parts))
        })
    }

    fn open_live_read<'a>(
        &'a mut self,
        request: HeadStreamRequest,
        placement: ShardPlacement,
    ) -> ursula_runtime::GroupOpenLiveReadFuture<'a> {
        Box::pin(async move {
            // #613: a replica holding an unsatisfied plan serves no client read.
            self.history
                .refuse_planned_read(&self.raft.metrics().borrow_watched())?;
            let read_index = self
                .linearizable_read_index("live_read", request.read_index)
                .await?;
            self.ensure_stream_access(request.stream_id.clone(), request.now_ms, false)
                .await?;
            let head = self
                .with_state_machine(move |state_machine| {
                    Box::pin(async move {
                        state_machine
                            .engine
                            .head_stream_after_access(&request, placement)
                    })
                })
                .await??;
            Ok(ursula_runtime::LiveReadOwner {
                read_index: Some(read_index),
                head,
            })
        })
    }

    fn publish_snapshot<'a>(
        &'a mut self,
        request: PublishSnapshotRequest,
        _placement: ShardPlacement,
    ) -> GroupPublishSnapshotFuture<'a> {
        Box::pin(async move {
            let command = StreamCommand::from(request.clone());
            if let Some(response) = self.forward_write_to_leader_if_follower(command).await? {
                return PublishSnapshotResponse::try_from(response);
            }
            self.ensure_stream_access(request.stream_id.clone(), request.now_ms, false)
                .await?;
            let response = match request.cold_body.as_ref().map(|body| body.upload.clone()) {
                Some(upload) => {
                    self.write_upload(StreamCommand::from(request), &upload)
                        .await?
                }
                None => self.write(StreamCommand::from(request)).await?,
            };
            PublishSnapshotResponse::try_from(response)
        })
    }

    fn stage_inline_snapshot_part<'a>(
        &'a mut self,
        request: ursula_runtime::StageInlineSnapshotPartRequest,
        _placement: ShardPlacement,
    ) -> ursula_runtime::GroupStageInlineSnapshotPartFuture<'a> {
        Box::pin(async move {
            ursula_runtime::StageInlineSnapshotPartResponse::try_from(
                self.write(StreamCommand::from(request)).await?,
            )
        })
    }

    fn remove_inline_snapshot_parts<'a>(
        &'a mut self,
        request: ursula_runtime::RemoveInlineSnapshotPartsRequest,
        _placement: ShardPlacement,
    ) -> ursula_runtime::GroupRemoveInlineSnapshotPartsFuture<'a> {
        Box::pin(async move {
            ursula_runtime::RemoveInlineSnapshotPartsResponse::try_from(
                self.write(StreamCommand::from(request)).await?,
            )
        })
    }

    fn release_pending_packs<'a>(
        &'a mut self,
        request: ursula_runtime::ReleasePendingPacksRequest,
        _placement: ShardPlacement,
    ) -> ursula_runtime::GroupReleasePendingPacksFuture<'a> {
        Box::pin(async move {
            ursula_runtime::ReleasePendingPacksResponse::try_from(
                self.write(StreamCommand::from(request)).await?,
            )
        })
    }

    fn read_inline_snapshot_parts<'a>(
        &'a mut self,
        request: ursula_runtime::ReadInlineSnapshotPartsRequest,
        _placement: ShardPlacement,
    ) -> ursula_runtime::GroupReadInlineSnapshotPartsFuture<'a> {
        Box::pin(async move {
            self.history
                .refuse_planned_read(&self.raft.metrics().borrow_watched())?;
            self.require_linearizable_leader_read("read_inline_snapshot_parts", None)
                .await?;
            self.with_state_machine(move |state_machine| {
                Box::pin(async move {
                    state_machine
                        .engine
                        .read_inline_snapshot_parts_local(request)
                })
            })
            .await?
        })
    }

    fn inline_snapshot_part_usage<'a>(
        &'a mut self,
        _placement: ShardPlacement,
    ) -> ursula_runtime::GroupInlineSnapshotPartUsageFuture<'a> {
        Box::pin(async move {
            if !self.leads() {
                return Ok(None);
            }
            let counts = self
                .with_state_machine(move |state_machine| {
                    Box::pin(async move { state_machine.engine.inline_snapshot_part_usage_local() })
                })
                .await?;
            Ok(self.leads().then_some(counts))
        })
    }

    fn stage_packs<'a>(
        &'a mut self,
        request: ursula_runtime::StagePacksRequest,
        _placement: ShardPlacement,
    ) -> ursula_runtime::GroupStagePacksFuture<'a> {
        Box::pin(async move {
            let stream_id = request.stream_id.clone();
            let now_ms = request.now_ms;
            let upload = request.upload.clone();
            let command = StreamCommand::from(request);
            if !self.leads()
                && let Some(response) = self
                    .forward_write_to_leader_if_follower(command.clone())
                    .await?
            {
                return ursula_runtime::StagePacksResponse::try_from(response);
            }
            self.ensure_stream_access(stream_id, now_ms, false).await?;
            let response = match upload {
                Some(upload) => self.write_upload(command, &upload).await?,
                None => self.write(command).await?,
            };
            ursula_runtime::StagePacksResponse::try_from(response)
        })
    }

    fn advance_retention<'a>(
        &'a mut self,
        request: AdvanceRetentionRequest,
        _placement: ShardPlacement,
    ) -> GroupAdvanceRetentionFuture<'a> {
        Box::pin(async move {
            let command = StreamCommand::from(request.clone());
            if let Some(response) = self.forward_write_to_leader_if_follower(command).await? {
                return AdvanceRetentionResponse::try_from(response);
            }
            self.ensure_stream_access(request.stream_id.clone(), request.now_ms, false)
                .await?;
            AdvanceRetentionResponse::try_from(self.write(StreamCommand::from(request)).await?)
        })
    }

    fn import_group_state<'a>(
        &'a mut self,
        request: ursula_runtime::ImportGroupStateRequest,
        _placement: ShardPlacement,
    ) -> ursula_runtime::GroupImportGroupStateFuture<'a> {
        Box::pin(async move {
            let command = ursula_stream::StreamCommand::from(request);
            if let Some(response) = self
                .forward_write_to_leader_if_follower(command.clone())
                .await?
            {
                return ursula_runtime::ImportGroupStateResponse::try_from(response);
            }
            ursula_runtime::ImportGroupStateResponse::try_from(self.write(command).await?)
        })
    }

    fn tidy_stream<'a>(
        &'a mut self,
        stream_id: BucketStreamId,
        now_ms: u64,
        _placement: ShardPlacement,
    ) -> GroupTidyStreamFuture<'a> {
        Box::pin(async move {
            let command = StreamCommand::TidyStream { stream_id, now_ms };
            if let Some(response) = self
                .forward_write_to_leader_if_follower(command.clone())
                .await?
            {
                return ursula_runtime::TidyStreamResponse::try_from(response);
            }
            ursula_runtime::TidyStreamResponse::try_from(self.write(command).await?)
        })
    }

    fn offload_cold_refs<'a>(
        &'a mut self,
        request: ursula_runtime::OffloadColdRefsRequest,
        _placement: ShardPlacement,
    ) -> ursula_runtime::GroupOffloadColdRefsFuture<'a> {
        Box::pin(async move {
            let mut report = ursula_runtime::OffloadColdRefsResponse::default();
            // Leader-side driver: followers write no pages and propose nothing.
            let Some(cold_store) = self.cold_store.clone() else {
                return Ok(report);
            };
            // A pass planned under one leadership acts only under it, as
            // the uploads do (F14j).
            let Some(UploadFence::Leader(leader)) = self.upload_fence() else {
                return Ok(report);
            };
            let candidates = self
                .with_state_machine(move |state_machine| {
                    Box::pin(async move {
                        state_machine
                            .engine
                            .staged_external_ref_candidates(&request)
                    })
                })
                .await?;
            let store = ColdStoreColdIndexPageStore::new(cold_store);
            for candidate in candidates {
                // Index after commit: every ref is committed, so its entries
                // are correct whatever happens to the proposal below, and a
                // retried pass rewrites them unchanged.
                for object in &candidate.refs {
                    let clipped = ursula_runtime::write_proven_external_index_pages(
                        &store,
                        &candidate.stream_id,
                        candidate.cold_generation,
                        object,
                    )
                    .await
                    .map_err(|err| {
                        cold_store_failure(
                            ColdOperation::IndexExternalObject {
                                stream_id: candidate.stream_id.clone(),
                            },
                            err,
                        )
                    })?;
                    report.page_entries_clipped =
                        report.page_entries_clipped.saturating_add(clipped);
                }
                if let Some(cache) = self.cold_index_cache.as_ref() {
                    cache.invalidate_stream(&candidate.stream_id);
                }
                let command = StreamCommand::OffloadColdRefs {
                    stream_id: candidate.stream_id,
                    refs: candidate.refs,
                };
                match self
                    .propose(command, ProposalFence::Leadership(leader))
                    .await
                    .and_then(ursula_runtime::OffloadStreamColdRefsResponse::try_from)
                {
                    Ok(response) => {
                        report.streams = report.streams.saturating_add(1);
                        report.refs_offloaded =
                            report.refs_offloaded.saturating_add(response.removed);
                    }
                    Err(err) if err.code().is_some() => {
                        report.rejected = report.rejected.saturating_add(1);
                    }
                    // Ambiguous (lost leadership, transport): the refs stay
                    // in state until a later pass; the pages are correct.
                    Err(err) => return Err(err),
                }
            }
            Ok(report)
        })
    }

    fn tidy_streams<'a>(
        &'a mut self,
        request: TidyStreamsRequest,
        placement: ShardPlacement,
    ) -> GroupTidyStreamsFuture<'a> {
        Box::pin(async move {
            // Every replica keeps its clock, so a new leader retires on time.
            let retire_through = self.sample_retirement(request).await;
            // Leader-side driver: followers propose nothing.
            if !self.leads() {
                return TidyStreamsPass::empty();
            }
            // The sweep's report survives a failure of the `TidyStream`
            // step, so a capped sweep still runs again soon.
            let mut report = self.sweep(request, retire_through).await;
            let expiry = self
                .with_state_machine(move |state_machine| {
                    Box::pin(async move {
                        state_machine
                            .engine
                            .snapshot_staging_expiry_commands(request.now_ms, request.max_streams)
                    })
                })
                .await;
            let commands = match expiry {
                Ok(commands) => commands,
                Err(err) => {
                    return TidyStreamsPass {
                        report,
                        error: Some(err),
                    };
                }
            };
            for command in commands {
                if let Err(err) = self.write(command).await {
                    return TidyStreamsPass {
                        report,
                        error: Some(err),
                    };
                }
            }
            let candidates = match self
                .with_state_machine(move |state_machine| {
                    Box::pin(async move {
                        state_machine
                            .engine
                            .tidy_candidates(request.now_ms, request.max_streams)
                    })
                })
                .await
            {
                Ok(candidates) => candidates,
                Err(err) => {
                    return TidyStreamsPass {
                        report,
                        error: Some(err),
                    };
                }
            };
            for stream_id in candidates {
                match self.tidy_stream(stream_id, request.now_ms, placement).await {
                    Ok(response) => {
                        report.tidied = report.tidied.saturating_add(1);
                        if response.debt_remaining {
                            report.debt_remaining = report.debt_remaining.saturating_add(1);
                        }
                    }
                    Err(err) => {
                        return TidyStreamsPass {
                            report,
                            error: Some(err),
                        };
                    }
                }
            }
            TidyStreamsPass {
                report,
                error: None,
            }
        })
    }

    fn read_snapshot<'a>(
        &'a mut self,
        request: ReadSnapshotRequest,
        placement: ShardPlacement,
    ) -> GroupReadSnapshotFuture<'a> {
        Box::pin(async move {
            // #613: a replica holding an unsatisfied plan serves no client read.
            self.history
                .refuse_planned_read(&self.raft.metrics().borrow_watched())?;
            self.require_linearizable_leader_read("read_snapshot", request.read_index)
                .await?;
            self.ensure_stream_access(request.stream_id.clone(), request.now_ms, true)
                .await?;
            self.with_state_machine(move |state_machine| {
                Box::pin(async move { state_machine.read_snapshot(request, placement).await })
            })
            .await?
        })
    }

    fn bootstrap_stream<'a>(
        &'a mut self,
        request: BootstrapStreamRequest,
        placement: ShardPlacement,
    ) -> GroupBootstrapStreamFuture<'a> {
        Box::pin(async move {
            // #613: a replica holding an unsatisfied plan serves no client read.
            self.history
                .refuse_planned_read(&self.raft.metrics().borrow_watched())?;
            self.require_linearizable_leader_read("bootstrap_stream", request.read_index)
                .await?;
            self.ensure_stream_access(request.stream_id.clone(), request.now_ms, true)
                .await?;
            self.with_state_machine(move |state_machine| {
                Box::pin(async move { state_machine.bootstrap_stream(request, placement).await })
            })
            .await?
        })
    }

    fn touch_stream_access<'a>(
        &'a mut self,
        stream_id: BucketStreamId,
        now_ms: u64,
        renew_ttl: bool,
        _placement: ShardPlacement,
    ) -> GroupTouchStreamAccessFuture<'a> {
        Box::pin(async move {
            TouchStreamAccessResponse::try_from(
                self.write(StreamCommand::TouchStreamAccess {
                    stream_id,
                    now_ms,
                    renew_ttl,
                })
                .await?,
            )
        })
    }

    fn plan_cold_flush<'a>(
        &'a mut self,
        request: PlanColdFlushRequest,
        placement: ShardPlacement,
    ) -> GroupPlanColdFlushFuture<'a> {
        Box::pin(async move {
            self.with_state_machine(move |state_machine| {
                Box::pin(async move { state_machine.plan_cold_flush(request, placement).await })
            })
            .await?
        })
    }

    fn plan_next_cold_flush_batch<'a>(
        &'a mut self,
        request: PlanGroupColdFlushRequest,
        placement: ShardPlacement,
        max_candidates: usize,
    ) -> GroupPlanNextColdFlushBatchFuture<'a> {
        Box::pin(async move {
            self.with_state_machine(move |state_machine| {
                Box::pin(async move {
                    state_machine
                        .plan_next_cold_flush_batch(request, placement, max_candidates)
                        .await
                })
            })
            .await?
        })
    }

    fn cold_hot_backlog<'a>(
        &'a mut self,
        stream_id: BucketStreamId,
        placement: ShardPlacement,
    ) -> GroupColdHotBacklogFuture<'a> {
        Box::pin(async move {
            self.with_state_machine(move |state_machine| {
                Box::pin(async move { state_machine.cold_hot_backlog(stream_id, placement).await })
            })
            .await?
        })
    }

    fn close_stream<'a>(
        &'a mut self,
        request: CloseStreamRequest,
        _placement: ShardPlacement,
    ) -> GroupCloseStreamFuture<'a> {
        Box::pin(async move {
            let command = StreamCommand::from(request.clone());
            if let Some(response) = self.forward_write_to_leader_if_follower(command).await? {
                return CloseStreamResponse::try_from(response);
            }
            self.ensure_stream_access(request.stream_id.clone(), request.now_ms, false)
                .await?;
            CloseStreamResponse::try_from(self.write(StreamCommand::from(request)).await?)
        })
    }

    fn delete_stream<'a>(
        &'a mut self,
        request: DeleteStreamRequest,
        _placement: ShardPlacement,
    ) -> GroupDeleteStreamFuture<'a> {
        Box::pin(async move {
            DeleteStreamResponse::try_from(self.write(StreamCommand::from(request)).await?)
        })
    }

    fn purge_bucket<'a>(
        &'a mut self,
        request: PurgeBucketRequest,
        _placement: ShardPlacement,
    ) -> GroupPurgeBucketFuture<'a> {
        Box::pin(async move {
            if !self.leads() {
                let leader_id = self.read_barrier.owner().current_leader();
                let route = self.leader_route().await;
                let leadership = self.leadership();
                let Some(route) = route else {
                    return Err(leadership_refusal(
                        LeadershipReason::Follower,
                        Proposal::NotProposed,
                        leader_id,
                        &leadership,
                    ));
                };
                return forward_purge_bucket_to_leader(&route, self.placement, request).await;
            }
            ursula_runtime::PurgeBucketResponse::try_from(
                self.write(StreamCommand::from(request)).await?,
            )
        })
    }

    fn ack_cold_gc<'a>(
        &'a mut self,
        up_to_seq: u64,
        _placement: ShardPlacement,
    ) -> GroupAckColdGcFuture<'a> {
        Box::pin(async move {
            ursula_runtime::AckColdGcResponse::try_from(
                self.write(StreamCommand::AckColdGc { up_to_seq }).await?,
            )
        })
    }

    fn defer_cold_gc<'a>(
        &'a mut self,
        seq: u64,
        not_before_ms: u64,
        _placement: ShardPlacement,
    ) -> GroupDeferColdGcFuture<'a> {
        Box::pin(async move {
            ursula_runtime::DeferColdGcResponse::try_from(
                self.write(StreamCommand::DeferColdGc { seq, not_before_ms })
                    .await?,
            )
        })
    }

    fn plan_cold_gc<'a>(
        &'a mut self,
        max: usize,
        placement: ShardPlacement,
    ) -> GroupPlanColdGcFuture<'a> {
        Box::pin(async move {
            self.with_state_machine(move |state_machine| {
                Box::pin(async move { state_machine.plan_cold_gc(max, placement).await })
            })
            .await?
        })
    }

    fn plan_shared_ref_compaction<'a>(
        &'a mut self,
        request: SharedRefCompactionRequest,
        _placement: ShardPlacement,
    ) -> GroupPlanSharedRefCompactionFuture<'a> {
        Box::pin(async move {
            if !self.leads() {
                return Ok(Vec::new());
            }
            self.with_state_machine(move |state_machine| {
                Box::pin(async move {
                    state_machine
                        .engine
                        .plan_shared_ref_compaction_candidates(&request)
                })
            })
            .await
        })
    }

    #[expect(
        deprecated,
        reason = "the 0.12 API keeps the whole-group plan until 0.13"
    )]
    fn plan_cold_orphan_sweep<'a>(
        &'a mut self,
        request: ColdOrphanSweepRequest,
        placement: ShardPlacement,
    ) -> GroupPlanColdOrphanSweepFuture<'a> {
        Box::pin(async move {
            if self.cold_store.is_none() || !self.leads() {
                return Ok(ColdOrphanSweepPlan::default());
            }
            let raft_group_id = placement.raft_group_id.0;
            self.with_state_machine(move |state_machine| {
                Box::pin(async move {
                    state_machine
                        .engine
                        .cold_orphan_sweep_plan(&request, raft_group_id)
                })
            })
            .await
        })
    }

    fn plan_cold_orphan_sweep_among<'a>(
        &'a mut self,
        request: ColdOrphanSweepRequest,
        candidates: BTreeSet<String>,
        placement: ShardPlacement,
    ) -> GroupPlanColdOrphanSweepFuture<'a> {
        Box::pin(async move {
            if self.cold_store.is_none() || !self.leads() {
                return Ok(ColdOrphanSweepPlan::default());
            }
            let raft_group_id = placement.raft_group_id.0;
            self.with_state_machine(move |state_machine| {
                Box::pin(async move {
                    state_machine.engine.cold_orphan_sweep_plan_among(
                        &request,
                        &candidates,
                        raft_group_id,
                    )
                })
            })
            .await
        })
    }

    fn repair_cold_index<'a>(
        &'a mut self,
        request: RepairColdIndexRequest,
        _placement: ShardPlacement,
    ) -> GroupRepairColdIndexFuture<'a> {
        Box::pin(async move {
            let Some(cold_store) = self.cold_store.clone() else {
                return Ok(RepairColdIndexResponse::default());
            };
            if !self.leads() {
                return Ok(RepairColdIndexResponse::default());
            }
            let step = request.clone();
            let (inputs, retention_targets, metrics) = self
                .with_state_machine(move |state_machine| {
                    Box::pin(async move {
                        let engine = &mut state_machine.engine;
                        let inputs = engine.cold_index_repair_inputs_for(&step);
                        let retention_targets = engine.retention_gc_targets(&step, &inputs);
                        (inputs, retention_targets, engine.metrics())
                    })
                })
                .await?;
            let store = ColdStoreColdIndexPageStore::new(cold_store.clone());
            let (report, compaction_pages) =
                repair_cold_index_streams(&store, self.cold_index_cache.as_deref(), &inputs)
                    .await
                    .map_err(|err| cold_store_failure(ColdOperation::RepairIndex, err))?;
            // F14f: reclaim objects wholly below each visited stream's
            // retained offset once the retention grace has passed.
            if !retention_targets.is_empty() {
                let (_, completed) = collect_retained_cold_objects_with_metrics(
                    &cold_store,
                    self.cold_index_cache.as_deref(),
                    metrics.as_ref(),
                    &retention_targets,
                )
                .await;
                if !completed.is_empty() {
                    self.with_state_machine(move |state_machine| {
                        Box::pin(async move {
                            state_machine.engine.retention_gc_collected(&completed);
                        })
                    })
                    .await?;
                }
            }
            Ok(repair_cold_index_response(
                &request,
                &inputs,
                report,
                compaction_pages,
            ))
        })
    }

    fn supports_append_batch(&self) -> bool {
        true
    }

    fn append_batch<'a>(
        &'a mut self,
        requests: Vec<AppendRequest>,
        placement: ShardPlacement,
        admission: ColdWriteAdmission,
    ) -> ursula_runtime::GroupAppendBatchFuture<'a> {
        Box::pin(async move {
            if !self.leads() {
                let mut results = Vec::with_capacity(requests.len());
                for request in requests {
                    results.push(self.append(request, placement, admission).await);
                }
                return results;
            }

            // Check the entire burst against applied hot bytes plus conservative
            // reservations for earlier accepted entries. Do not admit every item
            // against the same stale applied total.
            let count = requests.len();
            let checked = if admission.max_hot_bytes_per_group.is_none() {
                Ok((
                    requests
                        .into_iter()
                        .map(|request| RaftCommand::Stream(StreamCommand::from(request)))
                        .collect(),
                    vec![Ok(()); count],
                ))
            } else {
                self.with_state_machine(move |state_machine| {
                    Box::pin(async move {
                        let mut reserved = 0_u64;
                        let mut commands = Vec::new();
                        let mut slots = Vec::with_capacity(count);
                        for request in requests {
                            match state_machine.engine.check_cold_write_admission(
                                &request.stream_id,
                                admission,
                                request.payload_len().saturating_add(reserved),
                            ) {
                                Ok(()) => {
                                    reserved = reserved.saturating_add(request.payload_len());
                                    commands
                                        .push(RaftCommand::Stream(StreamCommand::from(request)));
                                    slots.push(Ok(()));
                                }
                                Err(error) => slots.push(Err(error)),
                            }
                        }
                        (commands, slots)
                    })
                })
                .await
            };
            let (commands, slots) = match checked {
                Ok(checked) => checked,
                Err(error) => return vec![Err(error); count],
            };
            let responses = crate::forward::write_commands_on_raft(
                self.raft.clone(),
                self.fence(),
                self.contact(),
                &self.history,
                commands,
            )
            .await;
            let mut responses = match responses {
                Ok(responses) => responses.into_iter(),
                Err(error) => {
                    return slots
                        .into_iter()
                        .map(|slot| slot.and(Err(error.clone())))
                        .collect();
                }
            };
            slots
                .into_iter()
                .map(|slot| {
                    slot?;
                    match responses.next() {
                        Some(response) => AppendResponse::try_from(response?),
                        None => Err(GroupEngineError::Infra(
                            GroupInfraError::UnexpectedResponse {
                                expected: ResponseKind::Append,
                                actual: ResponseKind::Missing,
                            },
                        )),
                    }
                })
                .collect()
        })
    }

    fn append_external<'a>(
        &'a mut self,
        request: AppendExternalRequest,
        _placement: ShardPlacement,
    ) -> GroupAppendFuture<'a> {
        Box::pin(async move {
            let command = StreamCommand::from(request.clone());
            if let Some(response) = self.forward_write_to_leader_if_follower(command).await? {
                return AppendResponse::try_from(response);
            }
            self.ensure_stream_access(request.stream_id.clone(), request.now_ms, false)
                .await?;
            // F5: commit first, index after. Apply keeps the locator in
            // state and the offload pass writes the page entry once the
            // append committed.
            let upload = request.upload.clone();
            AppendResponse::try_from(
                self.write_upload(StreamCommand::from(request), &upload)
                    .await?,
            )
        })
    }

    fn append<'a>(
        &'a mut self,
        request: AppendRequest,
        placement: ShardPlacement,
        admission: ColdWriteAdmission,
    ) -> GroupAppendFuture<'a> {
        Box::pin(async move {
            let command = StreamCommand::from(request.clone());
            if let Some(response) = self.forward_write_to_leader_if_follower(command).await? {
                return AppendResponse::try_from(response);
            }
            if admission.max_hot_bytes_per_group.is_some() {
                self.with_state_machine({
                    let request = request.clone();
                    move |state_machine| {
                        Box::pin(async move {
                            state_machine
                                .check_append_cold_admission(request, placement, admission)
                                .await
                        })
                    }
                })
                .await??;
            }
            AppendResponse::try_from(self.write(StreamCommand::from(request)).await?)
        })
    }

    fn flush_cold<'a>(
        &'a mut self,
        request: FlushColdRequest,
        _placement: ShardPlacement,
    ) -> GroupFlushColdFuture<'a> {
        Box::pin(async move {
            let mut index_rollback = None;
            if !request.chunk.shared_object
                && let Some(cold_store) = self.cold_store.as_ref()
            {
                // The group actor runs this flush's check, page write and
                // proposal one at a time with every other page writer, so a
                // passing check proves the range is hot when the write clips.
                let check = request.clone();
                self.with_state_machine(move |state_machine| {
                    Box::pin(async move { state_machine.engine.check_cold_flush(&check) })
                })
                .await??;
                let generation = self
                    .local_cold_index_generation(request.stream_id.clone())
                    .await?;
                let store = ColdStoreColdIndexPageStore::new(cold_store.clone());
                let rollback = write_cold_chunk_index_pages_with_rollback_in_generation(
                    &store,
                    &request.stream_id,
                    generation,
                    &request.chunk,
                )
                .await
                .map_err(|err| {
                    cold_store_failure(
                        ColdOperation::IndexFlushedChunk {
                            stream_id: request.stream_id.clone(),
                        },
                        err,
                    )
                })?;
                // The clip rule may have removed stale entries that a cached
                // page still holds.
                if clipped_entries(&rollback) > 0
                    && let Some(cache) = self.cold_index_cache.as_ref()
                {
                    cache.invalidate_stream(&request.stream_id);
                }
                index_rollback = Some((store, rollback));
            }
            let stream_id = request.stream_id.clone();
            let upload = request.upload.clone();
            let (result, rollback_safe) = match self
                .write_upload(StreamCommand::from(request), &upload)
                .await
            {
                Ok(response) => (FlushColdResponse::try_from(response), false),
                Err(err) => {
                    // F14e: a refusal before proposal means the write was never
                    // proposed (RT1: only an entry OpenRaft appended and then
                    // discarded may commit), and a typed stream error means apply
                    // rejected it (a stale flush), so the page entry is
                    // definitely unreferenced. Other failures are ambiguous:
                    // the flush may still commit, so the entry stays.
                    let rollback_safe = err.applied_nothing();
                    (Err(err), rollback_safe)
                }
            };
            if rollback_safe && let Some((store, rollback)) = index_rollback {
                rollback_cold_index_pages(&store, rollback)
                    .await
                    .map_err(|err| {
                        cold_store_failure(ColdOperation::RollbackIndex { stream_id }, err)
                    })?;
            }
            result
        })
    }

    fn compact_cold<'a>(
        &'a mut self,
        request: CompactColdRequest,
        _placement: ShardPlacement,
    ) -> GroupCompactColdFuture<'a> {
        Box::pin(async move {
            self.require_local_leader_for_read("cold_compaction")
                .await?;
            // As for a flush, the group actor runs this check, the page write
            // and the proposal one at a time with every other page writer.
            let check = request.clone();
            self.with_state_machine(move |state_machine| {
                Box::pin(async move { state_machine.engine.check_cold_compaction(&check) })
            })
            .await??;
            let mut index_rollback = None;
            if let Some(cold_store) = self.cold_store.as_ref() {
                let generation = self
                    .local_cold_index_generation(request.stream_id.clone())
                    .await?;
                let store = ColdStoreColdIndexPageStore::new(cold_store.clone());
                // Shared pack slices live only in replicated state, never in
                // cold-index pages, so an all-shared input has nothing to
                // replace: index the replacement as a fresh entry instead.
                let rollback = if request.old_chunks.iter().all(|chunk| chunk.shared_object) {
                    write_cold_chunk_index_pages_with_rollback_in_generation(
                        &store,
                        &request.stream_id,
                        generation,
                        &request.replacement,
                    )
                    .await
                    .map_err(|err| index_compacted(&request.stream_id, err))?
                } else {
                    let Some(rollback) =
                        replace_cold_chunk_index_pages_with_rollback_in_generation(
                            &store,
                            &request.stream_id,
                            generation,
                            &request.old_chunks,
                            &request.replacement,
                        )
                        .await
                        .map_err(|err| index_compacted(&request.stream_id, err))?
                    else {
                        return Err(GroupEngineError::Infra(
                            GroupInfraError::ColdCompactionStale {
                                stream_id: request.stream_id.clone(),
                            },
                        ));
                    };
                    rollback
                };
                index_rollback = Some((store, rollback));
            }
            let stream_id = request.stream_id.clone();
            let upload = request.upload.clone();
            let (result, rollback_safe) = match self
                .write_upload(StreamCommand::from(request), &upload)
                .await
            {
                Ok(response) => (CompactColdResponse::try_from(response), false),
                Err(err) => {
                    // A refusal before proposal means the write was never
                    // proposed (RT1). A typed stream error was committed but the
                    // state machine rejected it without enqueueing GC. Other
                    // Raft failures have an ambiguous commit outcome, so keep
                    // the replacement index rather than risk restoring inputs
                    // that a committed GC command will later delete.
                    let rollback_safe = err.applied_nothing();
                    (Err(err), rollback_safe)
                }
            };
            if rollback_safe && let Some((store, rollback)) = index_rollback {
                rollback_cold_index_pages(&store, rollback)
                    .await
                    .map_err(|err| {
                        cold_store_failure(ColdOperation::RollbackIndex { stream_id }, err)
                    })?;
            }
            result
        })
    }

    fn snapshot<'a>(&'a mut self, _placement: ShardPlacement) -> GroupSnapshotFuture<'a> {
        Box::pin(async move {
            self.with_state_machine(move |state_machine| {
                Box::pin(async move { state_machine.group_snapshot().await })
            })
            .await?
        })
    }

    fn install_snapshot<'a>(
        &'a mut self,
        snapshot: GroupSnapshot,
    ) -> GroupInstallSnapshotFuture<'a> {
        Box::pin(async move {
            self.with_state_machine(move |state_machine| {
                Box::pin(async move { state_machine.install_group_snapshot(snapshot).await })
            })
            .await?
        })
    }

    fn shutdown<'a>(&'a mut self) -> ursula_runtime::GroupShutdownFuture<'a> {
        Box::pin(async move { RaftGroupEngine::shutdown(self).await })
    }
}

/// A cold-index write of a compaction's replacement chunk that failed.
fn index_compacted(stream_id: &BucketStreamId, err: io::Error) -> GroupEngineError {
    cold_store_failure(
        ColdOperation::IndexCompactedChunk {
            stream_id: stream_id.clone(),
        },
        err,
    )
}

pub(crate) fn group_engine_io_error(err: ursula_runtime::GroupEngineError) -> io::Error {
    // OpenRaft requires io::Error; retain the typed application source.
    io::Error::other(err)
}

pub(crate) fn invalid_data(err: impl std::error::Error + Send + Sync + 'static) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, err)
}
