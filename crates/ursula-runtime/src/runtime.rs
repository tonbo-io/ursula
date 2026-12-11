use std::collections::BTreeSet;
use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
#[cfg(not(madsim))]
use std::time::SystemTime;
#[cfg(not(madsim))]
use std::time::UNIX_EPOCH;

#[cfg(not(madsim))]
use tokio::task::JoinSet;
use ursula_shard::BucketStreamId;
use ursula_shard::CoreId;
use ursula_shard::RaftGroupId;
use ursula_shard::ShardPlacement;
use ursula_shard::StaticShardMap;
use ursula_stream::ColdChunkRef;
use ursula_stream::ColdFlushCandidate;
use ursula_stream::ColdGcPlanEntry;
use ursula_stream::ColdGcTarget;

use crate::admission::RaftUncommittedAdmission;
use crate::admission::RaftUncommittedBytesTracker;
use crate::cold_index::ColdIndexPageKey;
use crate::cold_index::ColdIndexPageStore;
use crate::cold_index::ColdIndexRepairReport;
use crate::cold_index::ColdStoreColdIndexPageStore;
use crate::cold_index::RepairColdIndexRequest;
use crate::cold_index::RepairColdIndexResponse;
use crate::cold_index::cold_index_generation_dir;
use crate::cold_index::load_cold_chunks_from_pages;
use crate::cold_index::parse_cold_index_page_file_name;
use crate::cold_index::select_cold_chunk_compaction;
use crate::cold_refs::ColdOrphanSweepPlan;
use crate::cold_refs::ColdOrphanSweepRequest;
use crate::cold_store::ColdGcRefusal;
use crate::cold_store::ColdStore;
use crate::cold_store::ColdStoreHandle;
use crate::cold_store::ColdStoreInfo;
use crate::cold_store::check_cold_gc_path;
use crate::cold_store::check_cold_gc_stream;
use crate::cold_store::cold_chunk_dir;
use crate::cold_store::cold_external_dir;
use crate::cold_store::is_cold_chunk_file_name;
use crate::cold_store::is_external_payload_file_name;
use crate::cold_store::new_cold_chunk_path_in_generation;
use crate::cold_store::new_cold_pack_path;
use crate::cold_uploads::ProposedUpload;
use crate::cold_uploads::UploadFence;
use crate::cold_uploads::upload_not_leading;
use crate::command::GroupSnapshot;
use crate::core_worker::CoreCommand;
use crate::core_worker::CoreMailbox;
use crate::core_worker::CoreWorker;
use crate::core_worker::WaitReadCancel;
use crate::engine::GroupEngineFactory;
use crate::engine::in_memory::InMemoryGroupEngineFactory;
use crate::error::RuntimeError;
use crate::group_actor::GroupCommand;
use crate::metrics::COLD_FLUSH_GROUP_BATCH_MAX_CHUNKS;
use crate::metrics::RuntimeMailboxSnapshot;
use crate::metrics::RuntimeMetrics;
use crate::metrics::RuntimeMetricsInner;
use crate::metrics::elapsed_ns;
use crate::metrics::is_stale_cold_flush_candidate_error;
use crate::read_index::ReadIndexBarriers;
use crate::request::AckColdGcResponse;
use crate::request::AdvanceRetentionRequest;
use crate::request::AdvanceRetentionResponse;
use crate::request::AppendExternalRequest;
use crate::request::AppendRequest;
use crate::request::AppendResponse;
use crate::request::BootstrapStreamRequest;
use crate::request::BootstrapStreamResponse;
use crate::request::CloseStreamRequest;
use crate::request::CloseStreamResponse;
use crate::request::ColdWriteAdmission;
use crate::request::CompactColdRequest;
use crate::request::CompactColdResponse;
use crate::request::CreateStreamExternalRequest;
use crate::request::CreateStreamRequest;
use crate::request::CreateStreamResponse;
use crate::request::DeferColdGcResponse;
use crate::request::DeleteStreamRequest;
use crate::request::DeleteStreamResponse;
use crate::request::FlushColdRequest;
use crate::request::FlushColdResponse;
use crate::request::HeadStreamRequest;
use crate::request::HeadStreamResponse;
use crate::request::ImportGroupStateRequest;
use crate::request::ImportGroupStateResponse;
use crate::request::LiveReadOwner;
use crate::request::PlanColdFlushRequest;
use crate::request::PlanGroupColdFlushRequest;
use crate::request::PublishSnapshotRequest;
use crate::request::PublishSnapshotResponse;
use crate::request::PurgeBucketRequest;
use crate::request::PurgeBucketResponse;
use crate::request::ReadSnapshotRequest;
use crate::request::ReadSnapshotResponse;
use crate::request::ReadStreamRequest;
use crate::request::ReadStreamResponse;
use crate::request::RouteWriteRequest;
use crate::request::RoutedWrite;
use crate::request::StagePacksRequest;
use crate::request::StagePacksResponse;
use crate::request::TidyStreamsPass;
use crate::request::TidyStreamsRequest;
use crate::request::TidyStreamsResponse;
use crate::rt::sync::Semaphore;
use crate::rt::sync::mpsc;
use crate::rt::sync::oneshot;
use crate::rt::time::Instant;
use crate::trace::Traced;

mod compaction_debt;
mod orphan_sweep;
mod shared_ref_compaction;

use compaction_debt::CompactionDebt;

/// A lone flush candidate below this size goes down the pack path as a pack
/// of one instead of becoming a tiny exclusive object (F14c): its shared ref
/// is compacted by the pack-reference driver, and the flush rewrites no
/// cold-index page.
pub const EXCLUSIVE_FLUSH_MIN_BYTES: usize = 1 << 20;

/// Default size below which an exclusive chunk is compaction debt (F14d);
/// the compaction worker replaces it with its configured target.
const DEFAULT_COMPACTION_DEBT_CHUNK_BYTES: u64 = 8 << 20;

/// Debt pages one compaction pass takes; pages of streams the pass does not
/// reach go back into the debt.
const COMPACTION_DEBT_PAGES_PER_PASS: usize = 4_096;

pub use orphan_sweep::COLD_ORPHAN_SWEEP_GRACE_MS;
pub use orphan_sweep::COLD_ORPHAN_SWEEP_MAX_PACKS_PER_DIR;
pub use orphan_sweep::COLD_ORPHAN_SWEEP_MAX_PARTS_PER_DIR;

/// Backoff before the cold GC retries an entry it deferred after its first
/// failure (bounded-state F14b). Each further deferral
/// doubles it, up to [`COLD_GC_DEFER_MAX_BACKOFF_MS`].
pub const COLD_GC_DEFER_BACKOFF_MS: u64 = 60_000;

/// Longest backoff between retries of a failing cold GC entry (one hour).
pub const COLD_GC_DEFER_MAX_BACKOFF_MS: u64 = 60 * 60 * 1_000;

/// What the cold GC worker did with an entry it acknowledges.
enum ColdGcEntryOutcome {
    /// Its objects are deleted, apart from any path G1 refused.
    Reclaimed,
    /// G1 refused the whole entry, so nothing of it is deleted.
    Refused,
}

/// Backoff for an entry that has already been deferred `attempts` times:
/// 1 min, 2 min, 4 min, ... capped at one hour.
pub fn cold_gc_defer_backoff_ms(attempts: u32) -> u64 {
    COLD_GC_DEFER_BACKOFF_MS
        .checked_shl(attempts.min(32))
        .unwrap_or(u64::MAX)
        .min(COLD_GC_DEFER_MAX_BACKOFF_MS)
}

#[derive(Debug, Clone)]
pub struct RuntimeConfig {
    pub core_count: usize,
    pub cpu_affinity: Option<bool>,
    pub raft_group_count: usize,
    pub mailbox_capacity: usize,
    pub threading: RuntimeThreading,
    pub cold_max_hot_bytes_per_group: Option<u64>,
    /// Per-group cap on raft-submitted-but-not-yet-applied payload bytes.
    /// `None` disables the admission (default). Catches "raft replication slow"
    /// before in-memory queues grow unbounded.
    pub raft_max_uncommitted_bytes_per_group: Option<u64>,
    pub live_read_max_waiters_per_core: Option<u64>,
}

impl RuntimeConfig {
    pub fn new(core_count: usize, raft_group_count: usize) -> Self {
        #[cfg(not(madsim))]
        let threading = RuntimeThreading::ThreadPerCore;
        #[cfg(madsim)]
        let threading = RuntimeThreading::HostedTokio;
        Self {
            core_count,
            cpu_affinity: None,
            raft_group_count,
            mailbox_capacity: 1024,
            threading,
            cold_max_hot_bytes_per_group: None,
            raft_max_uncommitted_bytes_per_group: None,
            live_read_max_waiters_per_core: Some(65_536),
        }
    }

    pub fn with_cold_max_hot_bytes_per_group(mut self, value: Option<u64>) -> Self {
        self.cold_max_hot_bytes_per_group = value;
        self
    }

    pub fn with_raft_max_uncommitted_bytes_per_group(mut self, value: Option<u64>) -> Self {
        self.raft_max_uncommitted_bytes_per_group = value;
        self
    }

    pub fn with_live_read_max_waiters_per_core(mut self, value: Option<u64>) -> Self {
        self.live_read_max_waiters_per_core = value;
        self
    }

    /// Build runtime configuration from a typed `ursula_config::RuntimeConfig`.
    pub fn from_ursula_config(cfg: &ursula_config::RuntimeConfig, raft_group_count: usize) -> Self {
        let mut config = Self::new(cfg.core_count, raft_group_count);
        config.cpu_affinity = cfg.cpu_affinity;
        config.live_read_max_waiters_per_core = cfg
            .live_read_max_waiters_per_core
            .and_then(|n| if n == 0 { None } else { Some(n as u64) });
        config
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeThreading {
    #[cfg(not(madsim))]
    ThreadPerCore,
    HostedTokio,
}

#[derive(Debug, Clone)]
pub struct ShardRuntime {
    shard_map: StaticShardMap,
    mailboxes: Vec<CoreMailbox>,
    metrics: Arc<RuntimeMetricsInner>,
    next_waiter_id: Arc<AtomicU64>,
    cold_store: Option<ColdStoreHandle>,
    cold_index_repair: Arc<std::sync::Mutex<HashMap<RaftGroupId, ColdIndexRepairCursor>>>,
    /// Node-local cursor of each group's cold orphan sweep (F14h).
    cold_orphan_sweep: Arc<std::sync::Mutex<HashMap<RaftGroupId, Option<BucketStreamId>>>>,
    /// Per pack or snapshot part directory, the last name the orphan sweep
    /// listed, so the next cycle lists the page after it.
    cold_dir_sweep: Arc<std::sync::Mutex<HashMap<String, String>>>,
    /// Cold-index pages that may hold compactable small chunks (F14d).
    compaction_debt: Arc<std::sync::Mutex<CompactionDebt>>,
    /// Exclusive chunks below this many bytes are compaction debt (F14d).
    compaction_debt_chunk_bytes: Arc<AtomicU64>,
    /// Each started group's ReadIndex barrier, installed by its core worker.
    read_barriers: ReadIndexBarriers,
    /// Told of the staged snapshot parts the orphan sweep deletes.
    swept_parts: Arc<std::sync::RwLock<Option<Arc<dyn SweptPartsObserver>>>>,
    /// Whether this node hosts a group, as its cores decide it.
    hosting: Hosting,
}

/// One staged snapshot part the orphan sweep deleted: its object path and
/// size.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SweptPart {
    pub path: String,
    pub bytes: u64,
}

/// Told of the staged snapshot parts the orphan sweep deletes, so a node
/// that counts staged parts gives them back (#639). Called on the sweep's
/// task once per sweep step that deleted parts. It must not block.
pub trait SweptPartsObserver: std::fmt::Debug + Send + Sync + 'static {
    fn swept(&self, parts: &[SweptPart]);
}

/// Node-local position of one group's cold-index repair cursor.
#[derive(Debug, Clone, Default)]
struct ColdIndexRepairCursor {
    after: Option<BucketStreamId>,
}

/// Result of one repair step for one group.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ColdIndexRepairStep {
    pub report: ColdIndexRepairReport,
    /// The step reached the end of the group's streams on its leader.
    pub cycle_completed: bool,
}

/// A bucket purge's answers across the Raft groups, summed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PurgeBucketReport {
    pub removed_streams: u64,
    /// The groups whose purge removed a stream, ascending.
    pub groups_with_streams: Vec<RaftGroupId>,
    pub pending_cold_gc_entries: u64,
    /// Every group the purge reached, ascending, with the entry that
    /// purged the bucket there.
    pub purges: Vec<GroupPurge>,
    /// The groups this node hosts no replica of, which the pass did not
    /// purge. The caller purges each through its leader and adds the
    /// answer ([`Self::add`]).
    pub not_hosted: Vec<ShardPlacement>,
}

impl PurgeBucketReport {
    /// Adds one group's purge answer.
    pub fn add(&mut self, response: &PurgeBucketResponse) {
        let group = response.placement.raft_group_id;
        if response.removed_streams > 0
            && let Err(at) = self.groups_with_streams.binary_search(&group)
        {
            self.groups_with_streams.insert(at, group);
        }
        self.removed_streams = self
            .removed_streams
            .saturating_add(response.removed_streams);
        self.pending_cold_gc_entries = self
            .pending_cold_gc_entries
            .saturating_add(response.pending_cold_gc_entries);
        let purged = GroupPurge {
            raft_group_id: group,
            entry_index: response.entry_index,
            history: response.history,
        };
        match self
            .purges
            .binary_search_by_key(&group, |purge| purge.raft_group_id)
        {
            Ok(at) => {
                if let Some(seen) = self.purges.get_mut(at)
                    && purged.entry_index > seen.entry_index
                {
                    *seen = purged;
                }
            }
            Err(at) => self.purges.insert(at, purged),
        }
    }
}

/// The entry that purged a bucket in one group: its index, and the group's
/// history it applied in, which together name the purge on one lineage of
/// the group's log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GroupPurge {
    pub raft_group_id: RaftGroupId,
    pub entry_index: u64,
    pub history: std::num::NonZeroU64,
}

/// One answer of [`ShardRuntime::stream_usage_groups`].
#[derive(Debug, Default)]
pub struct StreamUsageGroups {
    /// Each requested group this node hosts and read, ascending: its page,
    /// or why the read was refused.
    pub groups: Vec<(
        RaftGroupId,
        Result<ursula_stream::GroupUsageView, RuntimeError>,
    )>,
    /// Requested groups this node hosts that the answer's item budget left
    /// unread, ascending.
    pub omitted: Vec<RaftGroupId>,
}

/// The limit of one group's read in [`ShardRuntime::stream_usage_groups`]:
/// the requested limit, capped at what the answer has left of `max_items`
/// once it holds `items`. `None` when nothing is left: the group is
/// omitted.
pub(crate) fn group_read_limit(
    requested: std::num::NonZeroUsize,
    max_items: usize,
    items: usize,
) -> Option<std::num::NonZeroUsize> {
    std::num::NonZeroUsize::new(requested.get().min(max_items.saturating_sub(items)))
}

/// The engine factory the cores open groups with, kept to ask whether this
/// node hosts a group without opening it.
#[derive(Clone)]
struct Hosting(Arc<dyn GroupEngineFactory>);

impl std::fmt::Debug for Hosting {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Hosting")
    }
}

/// One group's answer in a node-wide pass, which covers the groups this
/// node hosts: `None` for a group it hosts no replica of, which
/// [`RuntimeError::GroupNotHosted`] answers at once. Placement decides
/// which groups a node hosts, so a pass meets such groups on every node of
/// a cluster larger than its replication factor.
pub(crate) fn hosted<T>(answer: Result<T, RuntimeError>) -> Result<Option<T>, RuntimeError> {
    match answer {
        Ok(answer) => Ok(Some(answer)),
        Err(RuntimeError::GroupNotHosted { .. }) => Ok(None),
        Err(err) => Err(err),
    }
}

impl ShardRuntime {
    pub fn spawn(config: RuntimeConfig) -> Result<Self, RuntimeError> {
        Self::spawn_with_engine_factory(config, InMemoryGroupEngineFactory::default())
    }

    pub fn spawn_with_engine_factory(
        config: RuntimeConfig,
        engine_factory: impl GroupEngineFactory,
    ) -> Result<Self, RuntimeError> {
        Self::spawn_with_engine_factory_and_cold_store(config, engine_factory, None)
    }

    pub fn spawn_with_engine_factory_and_cold_store(
        config: RuntimeConfig,
        engine_factory: impl GroupEngineFactory,
        cold_store: Option<ColdStoreHandle>,
    ) -> Result<Self, RuntimeError> {
        let shard_map = StaticShardMap::new(config.core_count, config.raft_group_count)?;
        let metrics = Arc::new(RuntimeMetricsInner::new(
            usize::from(shard_map.core_count()),
            config.raft_group_count,
        ));
        let cold_write_admission = ColdWriteAdmission {
            max_hot_bytes_per_group: config.cold_max_hot_bytes_per_group,
        };
        let raft_uncommitted_admission = RaftUncommittedAdmission {
            max_uncommitted_bytes_per_group: config.raft_max_uncommitted_bytes_per_group,
        };
        let raft_uncommitted_bytes =
            Arc::new(RaftUncommittedBytesTracker::new(config.raft_group_count));
        let engine_factory: Arc<dyn GroupEngineFactory> = Arc::new(engine_factory);
        let read_materialization = Arc::new(Semaphore::new(config.mailbox_capacity.max(1)));
        let read_barriers = ReadIndexBarriers::default();
        let mut mailboxes = Vec::with_capacity(usize::from(shard_map.core_count()));
        for raw_core_id in 0..shard_map.core_count() {
            let core_id = CoreId(raw_core_id);
            let (tx, rx) = mpsc::channel(config.mailbox_capacity.max(1));
            let worker = CoreWorker {
                core_id,
                reopens: BTreeSet::new(),
                tasks: futures_util::stream::FuturesUnordered::new(),
                open_permits: Arc::new(Semaphore::new(
                    crate::core_worker::OPEN_CONCURRENCY_PER_CORE,
                )),
                rx,
                engine_factory: engine_factory.clone(),
                groups: HashMap::new(),
                metrics: metrics.clone(),
                group_mailbox_capacity: config.mailbox_capacity.max(1),
                cold_write_admission,
                raft_uncommitted_admission,
                raft_uncommitted_bytes: raft_uncommitted_bytes.clone(),
                live_read_max_waiters_per_core: config.live_read_max_waiters_per_core,
                read_materialization: read_materialization.clone(),
                read_barriers: read_barriers.clone(),
            };
            spawn_core_worker(&config, worker)?;
            mailboxes.push(CoreMailbox { core_id, tx });
        }
        Ok(Self {
            shard_map,
            mailboxes,
            metrics,
            next_waiter_id: Arc::new(AtomicU64::new(1)),
            cold_store,
            cold_index_repair: Arc::new(std::sync::Mutex::new(HashMap::new())),
            cold_orphan_sweep: Arc::new(std::sync::Mutex::new(HashMap::new())),
            cold_dir_sweep: Arc::new(std::sync::Mutex::new(HashMap::new())),
            compaction_debt: Arc::default(),
            compaction_debt_chunk_bytes: Arc::new(AtomicU64::new(
                DEFAULT_COMPACTION_DEBT_CHUNK_BYTES,
            )),
            read_barriers,
            swept_parts: Arc::default(),
            hosting: Hosting(engine_factory),
        })
    }

    /// Installs the observer the orphan sweep tells of the staged parts it
    /// deletes, in place of any earlier one.
    pub fn observe_swept_parts(&self, observer: Arc<dyn SweptPartsObserver>) {
        *self
            .swept_parts
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(observer);
    }

    fn report_swept_parts(&self, parts: &[SweptPart]) {
        if parts.is_empty() {
            return;
        }
        let observer = self
            .swept_parts
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        if let Some(observer) = observer {
            observer.swept(parts);
        }
    }

    /// Sets the size below which exclusive chunks are compaction debt; the
    /// compaction worker passes its target (F14d).
    pub fn set_compaction_debt_chunk_bytes(&self, bytes: u64) {
        self.compaction_debt_chunk_bytes
            .store(bytes.max(1), Ordering::Relaxed);
    }

    /// Pages currently held as compaction debt (F14d).
    pub fn compaction_debt_pages(&self) -> usize {
        self.compaction_debt.lock().map_or(0, |debt| debt.len())
    }

    /// Records `[start_offset, end_offset)` of one incarnation as compaction
    /// debt when its exclusive object is below the debt size (F14d).
    pub(crate) fn record_compaction_debt(
        &self,
        stream_id: &BucketStreamId,
        generation: u64,
        start_offset: u64,
        end_offset: u64,
        object_bytes: u64,
    ) {
        if object_bytes >= self.compaction_debt_chunk_bytes.load(Ordering::Relaxed) {
            return;
        }
        if let Ok(mut debt) = self.compaction_debt.lock() {
            debt.record_pages_of_range(stream_id, generation, start_offset, end_offset);
        }
    }

    fn record_compaction_debt_pages(&self, pages: Vec<ColdIndexPageKey>) {
        if pages.is_empty() {
            return;
        }
        if let Ok(mut debt) = self.compaction_debt.lock() {
            for key in pages {
                debt.record_page(key);
            }
        }
    }

    fn take_compaction_debt(&self, max: usize) -> Vec<ColdIndexPageKey> {
        self.compaction_debt
            .lock()
            .map_or_else(|_| Vec::new(), |mut debt| debt.take(max))
    }

    pub fn locate(&self, stream_id: &BucketStreamId) -> ShardPlacement {
        self.shard_map.locate(stream_id)
    }

    pub fn has_cold_store(&self) -> bool {
        self.cold_store.is_some()
    }

    pub fn cold_store(&self) -> Option<ColdStoreHandle> {
        self.cold_store.clone()
    }

    pub fn cold_store_info(&self) -> Option<ColdStoreInfo> {
        self.cold_store
            .as_ref()
            .map(|cold_store| cold_store.info().clone())
    }

    pub async fn wait_read_stream(
        &self,
        request: ReadStreamRequest,
    ) -> Result<ReadStreamResponse, RuntimeError> {
        self.wait_read_stream_pinned(request, None).await
    }

    /// [`Self::wait_read_stream`] for a live read opened against stream
    /// incarnation `incarnation` (D12): the wait also ends, with a read of
    /// whatever the stream now is, when the stream is recreated, so the
    /// caller sees the changed `ReadStreamResponse::incarnation`. A delete
    /// ends every wait already (the re-read finds no stream).
    pub async fn wait_read_stream_pinned(
        &self,
        request: ReadStreamRequest,
        incarnation: Option<u64>,
    ) -> Result<ReadStreamResponse, RuntimeError> {
        let placement = self.shard_map.locate(&request.stream_id);
        let mailbox = self.mailbox(placement.core_id)?;
        let waiter_id = self.next_waiter_id.fetch_add(1, Ordering::Relaxed);
        let stream_id = request.stream_id.clone();
        let (response_tx, response_rx) = oneshot::channel();
        self.enqueue_core_command(mailbox, CoreCommand::Group {
            placement,
            admission: None,
            command: GroupCommand::WaitRead {
                request,
                waiter_id,
                incarnation,
                response_tx,
            },
        })
        .await?;
        let mut cancel = WaitReadCancel::new(mailbox.tx.clone(), stream_id, placement, waiter_id);
        let response = response_rx
            .await
            .map_err(|_dropped| RuntimeError::ResponseDropped {
                core_id: mailbox.core_id,
            })?;
        cancel.disarm();
        response
    }

    /// The leadership a cold upload of `placement`'s group planned now is
    /// fenced to (F14j), or `None` while the local replica does not lead, by
    /// its own view. It takes no quorum round trip: OpenRaft checks the
    /// fence again when it takes the upload's proposal. Background
    /// leader-side uploads take it after their plan and before their PUT.
    pub async fn cold_upload_fence(
        &self,
        placement: ShardPlacement,
    ) -> Result<Option<UploadFence>, RuntimeError> {
        let (response_tx, response_rx) = oneshot::channel();
        self.group_rpc(
            placement,
            None,
            GroupCommand::UploadFence { response_tx },
            response_rx,
        )
        .await
    }

    /// [`Self::cold_upload_fence`], refusing an upload whose replica does
    /// not lead, as its proposal would be.
    async fn require_cold_upload_fence(
        &self,
        placement: ShardPlacement,
    ) -> Result<UploadFence, RuntimeError> {
        self.cold_upload_fence(placement)
            .await?
            .ok_or_else(|| RuntimeError::group_engine(placement, upload_not_leading()))
    }

    /// Confirms a read index for `placement`'s group before a linearizable
    /// read is queued (D10), so the group actor never waits on the
    /// quorum round trip and commands behind the read are not held by it.
    /// `None` when the group has no barrier yet or this replica does not
    /// lead: the engine then forwards, refuses, or linearizes the read
    /// itself, as before.
    async fn confirm_read_index(
        &self,
        placement: ShardPlacement,
    ) -> Result<Option<u64>, RuntimeError> {
        let Some(barrier) = self.read_barriers.get(placement.raft_group_id) else {
            return Ok(None);
        };
        barrier
            .confirm()
            .await
            .map_err(|err| RuntimeError::group_engine(placement, err))
    }

    /// Client HEAD (linearizable) or an internal one that reads the
    /// leader's applied state (`request.linearizable == false`).
    pub async fn head_stream(
        &self,
        mut request: HeadStreamRequest,
    ) -> Result<HeadStreamResponse, RuntimeError> {
        let placement = self.shard_map.locate(&request.stream_id);
        request.read_index = if request.linearizable {
            self.confirm_read_index(placement).await?
        } else {
            None
        };
        self.queue_head_stream(request).await
    }

    /// A `leader_only` (`consistency=leader`) read is linearized before it
    /// is queued. Other reads are served from local state as before, except
    /// a live read pinned to its owner's read index
    /// ([`ReadStreamRequest::read_index`]), which keeps that index.
    pub async fn read_stream(
        &self,
        mut request: ReadStreamRequest,
    ) -> Result<ReadStreamResponse, RuntimeError> {
        if request.leader_only {
            let placement = self.shard_map.locate(&request.stream_id);
            request.read_index = self.confirm_read_index(placement).await?;
        }
        self.queue_read_stream(request).await
    }

    pub async fn read_snapshot(
        &self,
        mut request: ReadSnapshotRequest,
    ) -> Result<ReadSnapshotResponse, RuntimeError> {
        let placement = self.shard_map.locate(&request.stream_id);
        request.read_index = self.confirm_read_index(placement).await?;
        self.queue_read_snapshot(request).await
    }

    pub async fn bootstrap_stream(
        &self,
        mut request: BootstrapStreamRequest,
    ) -> Result<BootstrapStreamResponse, RuntimeError> {
        let placement = self.shard_map.locate(&request.stream_id);
        request.read_index = self.confirm_read_index(placement).await?;
        self.queue_bootstrap_stream(request).await
    }

    /// Live-read registration (SSE, long-poll): this replica must be the
    /// linearizable leader of the stream's group. Confirms a read index and
    /// reads the stream's state on this replica at or after it, without
    /// forwarding; see [`LiveReadOwner`]. A replica that does not lead
    /// answers the leader redirect (or 503). When the group has no barrier
    /// yet, the engine confirms the index itself.
    pub async fn open_live_read(
        &self,
        stream_id: BucketStreamId,
        now_ms: u64,
    ) -> Result<LiveReadOwner, RuntimeError> {
        let placement = self.shard_map.locate(&stream_id);
        let read_index = self.confirm_read_index(placement).await?;
        self.queue_open_live_read(HeadStreamRequest {
            stream_id,
            now_ms,
            linearizable: true,
            read_index,
        })
        .await
    }

    pub async fn flush_cold_once(
        &self,
        request: PlanColdFlushRequest,
    ) -> Result<Option<FlushColdResponse>, RuntimeError> {
        let Some(candidate) = self.plan_cold_flush(request).await? else {
            return Ok(None);
        };
        self.flush_cold_candidate(candidate).await.map(Some)
    }

    pub async fn flush_cold_group_once(
        &self,
        raft_group_id: RaftGroupId,
        request: PlanGroupColdFlushRequest,
    ) -> Result<Option<FlushColdResponse>, RuntimeError> {
        let mut candidates = self
            .plan_next_cold_flush_batch(raft_group_id, request, 1)
            .await?;
        let Some(candidate) = candidates.pop() else {
            return Ok(None);
        };
        match self.flush_cold_candidate(candidate).await {
            Ok(response) => Ok(Some(response)),
            Err(err) if is_stale_cold_flush_candidate_error(&err) => Ok(None),
            Err(err) => Err(err),
        }
    }

    pub async fn flush_cold_group_batch_once(
        &self,
        raft_group_id: RaftGroupId,
        request: PlanGroupColdFlushRequest,
        max_candidates: usize,
    ) -> Result<Vec<FlushColdResponse>, RuntimeError> {
        let candidates = self
            .plan_next_cold_flush_batch(raft_group_id, request, max_candidates)
            .await?;
        if candidates.is_empty() {
            return Ok(Vec::new());
        }
        self.flush_cold_candidates_batch(candidates).await
    }

    async fn flush_cold_candidate(
        &self,
        candidate: ColdFlushCandidate,
    ) -> Result<FlushColdResponse, RuntimeError> {
        let fence = self
            .require_cold_upload_fence(self.shard_map.locate(&candidate.stream_id))
            .await?;
        self.flush_cold_candidate_under(candidate, fence).await
    }

    /// Flushes `candidate` into an exclusive chunk whose proposal is fenced
    /// to `fence`, taken before the chunk's PUT (F14j).
    async fn flush_cold_candidate_under(
        &self,
        candidate: ColdFlushCandidate,
        fence: UploadFence,
    ) -> Result<FlushColdResponse, RuntimeError> {
        let Some(cold_store) = self.cold_store.as_ref() else {
            return Err(RuntimeError::ColdStoreConfig {
                message: "cold backend must be configured before flushing cold chunks".to_owned(),
            });
        };
        let path = new_cold_chunk_path_in_generation(
            &candidate.stream_id,
            candidate.cold_generation,
            candidate.start_offset,
            candidate.end_offset,
        );
        let upload_started_at = Instant::now();
        let object_size = match cold_store.write_chunk(&path, &candidate.payload).await {
            Ok(object_size) => object_size,
            Err(err) => {
                // Surfaces "this node can't write to S3" to the snapshot driver's
                // health/yield logic, which drives leadership-yield off real cold
                // flush failures rather than a stat probe a keep-alive connection
                // can mask.
                self.metrics.record_cold_flush_write_error();
                return Err(RuntimeError::ColdStoreIo {
                    message: err.to_string(),
                });
            }
        };
        self.metrics
            .record_cold_upload(object_size, elapsed_ns(upload_started_at));
        let chunk = ColdChunkRef {
            start_offset: candidate.start_offset,
            end_offset: candidate.end_offset,
            s3_path: path.clone(),
            object_size,
            object_offset: 0,
            shared_object: false,
            payload_digest: candidate.payload_digest,
        };
        let publish_started_at = Instant::now();
        let debt_stream = candidate.stream_id.clone();
        let publish = self
            .flush_cold(FlushColdRequest {
                stream_id: candidate.stream_id,
                chunk,
                cold_generation: candidate.cold_generation,
                upload: ProposedUpload::new(fence),
            })
            .await;
        match publish {
            Ok(response) => {
                self.metrics
                    .record_cold_publish(object_size, elapsed_ns(publish_started_at));
                self.record_compaction_debt(
                    &debt_stream,
                    candidate.cold_generation,
                    candidate.start_offset,
                    candidate.end_offset,
                    object_size,
                );
                Ok(response)
            }
            Err(err) => {
                // F14e: a flush that applied nothing (a typed stream error,
                // such as a stale candidate, or a refusal before proposal,
                // its leadership fence's included) definitely did not
                // commit, and the engine rolled back or never wrote its page
                // entry, so nothing references the chunk. Any other failure
                // is ambiguous and keeps the chunk.
                if err.applied_nothing()
                    && let Err(cleanup_err) = cold_store.delete_chunk(&path).await
                {
                    tracing::warn!(
                        path = %path,
                        error = %cleanup_err,
                        "failed to remove the chunk of a rejected cold flush"
                    );
                }
                Err(err)
            }
        }
    }

    pub(crate) async fn flush_cold_candidates_batch(
        &self,
        candidates: Vec<ColdFlushCandidate>,
    ) -> Result<Vec<FlushColdResponse>, RuntimeError> {
        let Some(first) = candidates.first() else {
            return Ok(Vec::new());
        };
        // One plan, one group: its uploads are fenced to one leadership.
        let fence = self
            .require_cold_upload_fence(self.shard_map.locate(&first.stream_id))
            .await?;
        // A bucket is the physical erasure domain. Keep encounter order while
        // partitioning one Raft group's flush plan so no pack can retain bytes
        // for a purged bucket merely because another bucket is still live.
        let mut bucket_batches: Vec<Vec<ColdFlushCandidate>> = Vec::new();
        for candidate in candidates {
            if let Some(batch) = bucket_batches.iter_mut().find(|batch| {
                batch
                    .first()
                    .is_some_and(|first| first.stream_id.bucket_id == candidate.stream_id.bucket_id)
            }) {
                batch.push(candidate);
            } else {
                bucket_batches.push(vec![candidate]);
            }
        }

        let mut responses = Vec::new();
        for mut batch in bucket_batches {
            // F14c: a lone candidate below 1 MiB is packed alone rather
            // than written as a tiny exclusive object.
            let small_single = batch
                .first()
                .is_some_and(|candidate| candidate.payload.len() < EXCLUSIVE_FLUSH_MIN_BYTES);
            if batch.len() > 1 || small_single {
                responses.extend(self.flush_cold_candidates_pack(batch, fence).await?);
                continue;
            }
            let candidate = batch.pop().expect("single-candidate batch");
            match self.flush_cold_candidate_under(candidate, fence).await {
                Ok(response) => responses.push(response),
                Err(err) if is_stale_cold_flush_candidate_error(&err) => {}
                Err(err) => return Err(err),
            }
        }
        Ok(responses)
    }

    async fn flush_cold_candidates_pack(
        &self,
        candidates: Vec<ColdFlushCandidate>,
        fence: UploadFence,
    ) -> Result<Vec<FlushColdResponse>, RuntimeError> {
        let Some(cold_store) = self.cold_store.as_ref() else {
            return Err(RuntimeError::ColdStoreConfig {
                message: "cold backend must be configured before flushing cold chunks".to_owned(),
            });
        };
        let first = candidates
            .first()
            .expect("packed cold flush requires at least one candidate");
        let placement = self.shard_map.locate(&first.stream_id);
        if candidates
            .iter()
            .any(|candidate| self.shard_map.locate(&candidate.stream_id) != placement)
        {
            return Err(RuntimeError::ColdStoreConfig {
                message: "packed cold flush candidates must belong to one Raft group".to_owned(),
            });
        }
        if candidates
            .iter()
            .any(|candidate| candidate.stream_id.bucket_id != first.stream_id.bucket_id)
        {
            return Err(RuntimeError::ColdStoreConfig {
                message: "packed cold flush candidates must belong to one bucket erasure domain"
                    .to_owned(),
            });
        }
        let payload_len = candidates.iter().try_fold(0usize, |total, candidate| {
            total.checked_add(candidate.payload.len())
        });
        let Some(payload_len) = payload_len else {
            return Err(RuntimeError::ColdStoreConfig {
                message: "packed cold flush payload size overflow".to_owned(),
            });
        };
        let mut payload = Vec::with_capacity(payload_len);
        let mut object_offsets = Vec::with_capacity(candidates.len());
        for candidate in &candidates {
            object_offsets.push(u64::try_from(payload.len()).expect("pack offset fits u64"));
            payload.extend_from_slice(&candidate.payload);
        }
        let path = new_cold_pack_path(&first.stream_id.bucket_id, placement.raft_group_id.0);
        // The pack's slices are proposals of one upload.
        let upload = ProposedUpload::new(fence);
        let upload_started_at = Instant::now();
        let object_size = match cold_store.write_chunk(&path, &payload).await {
            Ok(object_size) => object_size,
            Err(err) => {
                self.metrics.record_cold_flush_write_error();
                return Err(RuntimeError::ColdStoreIo {
                    message: err.to_string(),
                });
            }
        };
        self.metrics
            .record_cold_upload(object_size, elapsed_ns(upload_started_at));
        self.metrics.record_cold_pack(
            object_size,
            u64::try_from(candidates.len()).expect("candidate count fits u64"),
        );

        let mut responses = Vec::with_capacity(candidates.len());
        let mut published = 0usize;
        for (candidate, object_offset) in candidates.into_iter().zip(object_offsets) {
            let logical_size = candidate.end_offset.saturating_sub(candidate.start_offset);
            let publish_started_at = Instant::now();
            let publish = self
                .flush_cold(FlushColdRequest {
                    stream_id: candidate.stream_id,
                    chunk: ColdChunkRef {
                        start_offset: candidate.start_offset,
                        end_offset: candidate.end_offset,
                        s3_path: path.clone(),
                        object_size,
                        object_offset,
                        shared_object: true,
                        payload_digest: candidate.payload_digest,
                    },
                    cold_generation: candidate.cold_generation,
                    upload: upload.clone(),
                })
                .await;
            match publish {
                Ok(response) => {
                    published = published.saturating_add(1);
                    self.metrics
                        .record_cold_publish(logical_size, elapsed_ns(publish_started_at));
                    responses.push(response);
                }
                Err(err) if is_stale_cold_flush_candidate_error(&err) => {}
                // A definite refusal, such as the pack's leadership fence:
                // the remaining slices are not proposed. If no slice was
                // published, nothing references the pack.
                Err(err) if err.applied_nothing() => {
                    if published == 0 {
                        delete_rejected_pack(cold_store, &path).await;
                    }
                    return Err(err);
                }
                // A transport or leadership error may happen after the Raft
                // commit became durable. Never delete the pack on an
                // ambiguous response; a later orphan sweep may prove it
                // unreferenced, while eager deletion could corrupt a
                // successfully published slice.
                Err(err) => return Err(err),
            }
        }
        // Every candidate was definitely rejected as stale, so nothing
        // references the pack. Cleanup is best effort, as for an exclusive
        // chunk: a failed delete leaves an orphan for the sweep (F14h), and
        // since F14c this path also carries lone small candidates.
        if published == 0 {
            delete_rejected_pack(cold_store, &path).await;
        }
        Ok(responses)
    }

    #[cfg(madsim)]
    pub async fn flush_cold_candidates_batch_for_simulation(
        &self,
        candidates: Vec<ColdFlushCandidate>,
    ) -> Result<Vec<FlushColdResponse>, RuntimeError> {
        self.flush_cold_candidates_batch(candidates).await
    }

    /// Purges one tenant bucket from every Raft group this node hosts:
    /// streams, bucket, and usage entries, every group with the request's
    /// one `now_ms`. The report lists the groups it hosts no replica of,
    /// which the caller purges through their leaders with the same request.
    /// Idempotent: a re-run over an already purged bucket reports zero
    /// removals. Cold objects are reclaimed by the enqueued GC entries;
    /// callers wanting synchronous reclamation run the cold GC pass
    /// afterwards.
    pub async fn purge_bucket_all_groups(
        &self,
        request: &PurgeBucketRequest,
    ) -> Result<PurgeBucketReport, RuntimeError> {
        let mut report = PurgeBucketReport::default();
        for group_id in 0..self.shard_map.raft_group_count() {
            let group = RaftGroupId(group_id);
            match hosted(self.purge_bucket(group, request.clone()).await)? {
                Some(response) => report.add(&response),
                None => report.not_hosted.push(self.placement_for_group(group)?),
            }
        }
        Ok(report)
    }

    /// Removes the entire bucket erasure domain, including external payloads
    /// and stage-before-commit orphans, then verifies the authoritative store
    /// no longer lists an object below the prefix. Call only after every
    /// group has durably installed the bucket tombstone.
    pub async fn erase_bucket_cold_prefix_and_prove(
        &self,
        bucket_id: &str,
    ) -> Result<(), RuntimeError> {
        let Some(cold_store) = self.cold_store.as_ref() else {
            return Ok(());
        };
        erase_prefix_and_prove(cold_store, &crate::cold_bucket_prefix(bucket_id)).await
    }

    /// The per-bucket committed usage of every Raft group this node hosts,
    /// by group in ascending order.
    ///
    /// Groups are read serially from their local applied state (leader or
    /// follower); usage export consumers tolerate replication lag, so this
    /// never requires leadership and never blocks on quorum. A group this
    /// node hosts no replica of is left out.
    pub async fn bucket_usage_all_groups(
        &self,
    ) -> Result<Vec<(RaftGroupId, crate::engine::GroupBucketUsage)>, RuntimeError> {
        let mut groups = Vec::new();
        for group_id in 0..self.shard_map.raft_group_count() {
            let group = RaftGroupId(group_id);
            if let Some(usage) = hosted(self.bucket_usage(group).await)? {
                groups.push((group, usage));
            }
        }
        Ok(groups)
    }

    /// One page of the per-stream usage export (F20) of each group of
    /// `reads` this node hosts, read serially in ascending group order from
    /// local applied state, leader or follower. A group this node hosts no
    /// replica of is left out.
    ///
    /// The answer holds at most `max_items` items, entries and bucket rows
    /// together: each group's read gets its own limit capped at what the
    /// groups before it left of `max_items`, and a hosted group that would
    /// get none is not read but listed in [`StreamUsageGroups::omitted`].
    /// With `max_items` at least the largest limit, the first hosted group
    /// gets its whole limit, so it is never omitted.
    ///
    /// A group the read is refused for keeps its refusal, whether its engine
    /// refused it or its core did (a group that opens or reopens, or whose
    /// restart did not finish), so one group never fails the others. Only a
    /// core that does not serve at all ends the answer.
    pub async fn stream_usage_groups(
        &self,
        mut reads: Vec<(RaftGroupId, ursula_stream::StreamUsageRead)>,
        max_items: usize,
    ) -> Result<StreamUsageGroups, RuntimeError> {
        reads.sort_by_key(|(group, _)| *group);
        let mut answer = StreamUsageGroups::default();
        let mut items = 0_usize;
        for (group, mut read) in reads {
            let Some(limit) = group_read_limit(read.limit, max_items, items) else {
                // Asked of the engine factory, so the group is not opened
                // for a read the answer does not make.
                if self
                    .placement_for_group(group)
                    .is_ok_and(|placement| self.hosting.0.hosts_group(placement))
                {
                    answer.omitted.push(group);
                }
                continue;
            };
            read.limit = limit;
            match self.stream_usage(group, read).await {
                Ok(view) => {
                    if let ursula_stream::GroupUsageView::Listed(listing) = &view {
                        items = items
                            .saturating_add(listing.rows.len())
                            .saturating_add(listing.entries.len());
                    }
                    answer.groups.push((group, Ok(view)));
                }
                Err(RuntimeError::GroupNotHosted { .. }) => {}
                Err(
                    err @ (RuntimeError::MailboxClosed { .. }
                    | RuntimeError::ResponseDropped { .. }),
                ) => return Err(err),
                Err(err) => answer.groups.push((group, Err(err))),
            }
        }
        Ok(answer)
    }

    /// Bounded-state gauges (`docs/architecture/bounded-stream-state.md`
    /// Gauges) of every Raft group as held by this node's applied replica state.
    /// Groups are asked concurrently; per-group results, so a group this
    /// node does not host reports its own error instead of hiding the others.
    pub async fn state_gauges_all_groups(
        &self,
    ) -> Vec<(
        RaftGroupId,
        Result<ursula_stream::GroupStateGauges, RuntimeError>,
    )> {
        let group_count = self.shard_map.raft_group_count();
        let requests = (0..group_count).map(|group_id| {
            let group = RaftGroupId(group_id);
            async move { (group, self.state_gauges(group).await) }
        });
        futures_util::future::join_all(requests).await
    }

    /// One leader-side external-locator offload pass (bounded-state F5) in
    /// every group this node leads: each offloads up to
    /// `max_streams_per_group` streams whose state-held external refs are
    /// due. A failing group is logged and skipped, so it cannot stall the
    /// others.
    pub async fn offload_cold_refs_all_groups_once(
        &self,
        max_streams_per_group: usize,
        now_ms: u64,
    ) -> crate::cold_refs::OffloadColdRefsResponse {
        let mut report = crate::cold_refs::OffloadColdRefsResponse::default();
        if self.cold_store.is_none() {
            return report;
        }
        for group_id in 0..self.shard_map.raft_group_count() {
            let request =
                crate::cold_refs::OffloadColdRefsRequest::new(now_ms, max_streams_per_group);
            match hosted(self.offload_cold_refs(RaftGroupId(group_id), request).await) {
                Ok(Some(step)) => report.add(&step),
                Ok(None) => {}
                Err(err) => tracing::warn!(
                    raft_group_id = group_id,
                    error = %err,
                    "external-locator offload pass failed; continuing with remaining groups"
                ),
            }
        }
        report
    }

    /// One tidy pass over every Raft group this node hosts (bounded-state
    /// F0, F20): every group samples its retirement clock, and each group
    /// this node leads first sweeps with at most `request.max_expiry_sweeps`
    /// `Sweep` entries ([`crate::expiry_sweep`]), then proposes `TidyStream`
    /// for at most `request.max_streams` streams with normalization debt. A failing
    /// group does not stop the others. The pass returns the totals of every
    /// group, those whose pass failed included, with the first error.
    pub async fn tidy_streams_all_groups_once(
        &self,
        request: TidyStreamsRequest,
    ) -> TidyStreamsPass<RuntimeError> {
        let mut total = TidyStreamsResponse::default();
        let mut first_error = None;
        for group_id in 0..self.shard_map.raft_group_count() {
            let error = match hosted(self.tidy_streams(RaftGroupId(group_id), request).await) {
                Ok(Some(pass)) => {
                    total.add(&pass.report);
                    pass.error
                }
                Ok(None) => None,
                Err(err) => Some(err),
            };
            if let Some(err) = error {
                tracing::warn!(
                    raft_group_id = group_id,
                    error = %err,
                    "tidy pass failed; continuing with remaining groups"
                );
                first_error.get_or_insert(err);
            }
        }
        if request.max_expiry_sweeps > 0 {
            self.metrics.record_ttl_expiry_sweep(&total);
        }
        TidyStreamsPass {
            report: total,
            error: first_error,
        }
    }

    /// One cold flush pass over every Raft group this node hosts: each
    /// group's leader flushes its candidates, and a group the node hosts no
    /// replica of is skipped.
    pub async fn flush_cold_all_groups_once(
        &self,
        request: PlanGroupColdFlushRequest,
    ) -> Result<usize, RuntimeError> {
        self.flush_cold_all_groups_once_bounded(request, 1).await
    }

    pub async fn flush_cold_all_groups_once_bounded(
        &self,
        request: PlanGroupColdFlushRequest,
        max_concurrency: usize,
    ) -> Result<usize, RuntimeError> {
        let max_concurrency = max_concurrency.max(1);
        if max_concurrency == 1 {
            return self.flush_cold_all_groups_once_serial(request).await;
        }
        #[cfg(madsim)]
        {
            return self.flush_cold_all_groups_once_serial(request).await;
        }
        #[cfg(not(madsim))]
        {
            let mut flushed = 0_usize;
            let mut next_group_id = 0;
            let group_count = self.shard_map.raft_group_count();
            let mut tasks = JoinSet::new();

            while next_group_id < group_count || !tasks.is_empty() {
                while next_group_id < group_count && tasks.len() < max_concurrency {
                    let runtime = self.clone();
                    let request = request.clone();
                    let group_id = RaftGroupId(next_group_id);
                    next_group_id = next_group_id.saturating_add(1);
                    tasks.spawn(async move {
                        hosted(
                            runtime
                                .flush_cold_group_batch_once(
                                    group_id,
                                    request,
                                    COLD_FLUSH_GROUP_BATCH_MAX_CHUNKS,
                                )
                                .await,
                        )
                        .map(|responses| responses.map_or(0, |responses| responses.len()))
                    });
                }
                if let Some(result) = tasks.join_next().await {
                    match result {
                        Ok(Ok(count)) => flushed = flushed.saturating_add(count),
                        Ok(Err(err)) => return Err(err),
                        Err(err) => {
                            return Err(RuntimeError::ColdStoreIo {
                                message: format!("cold flush task failed: {err}"),
                            });
                        }
                    }
                }
            }
            Ok(flushed)
        }
    }

    async fn flush_cold_all_groups_once_serial(
        &self,
        request: PlanGroupColdFlushRequest,
    ) -> Result<usize, RuntimeError> {
        let mut flushed = 0_usize;
        for group_id in 0..self.shard_map.raft_group_count() {
            let group_flushed = hosted(
                self.flush_cold_group_batch_once(
                    RaftGroupId(group_id),
                    request.clone(),
                    COLD_FLUSH_GROUP_BATCH_MAX_CHUNKS,
                )
                .await,
            )?
            .map_or(0, |responses| responses.len());
            flushed = flushed.saturating_add(group_flushed);
        }
        Ok(flushed)
    }

    /// Rewrites undersized, contiguous objects from the same stream into
    /// target-sized immutable chunks. Discovery drains the compaction debt
    /// that flushes, compaction outputs and the repair cursor record, and
    /// reads only those cold-index pages, by key: it lists nothing (F14d).
    pub async fn compact_cold_once(
        &self,
        target_bytes: u64,
        max_bytes: u64,
        max_streams: usize,
        gc_grace_ms: u64,
    ) -> Result<usize, RuntimeError> {
        let Some(cold_store) = self.cold_store.as_ref() else {
            return Ok(0);
        };
        let pages = self.take_compaction_debt(COMPACTION_DEBT_PAGES_PER_PASS);
        // Pages are grouped per stream incarnation (F14g). The engine
        // republishes into the live incarnation's generation, so inputs from
        // a deleted incarnation fail the page match and are skipped.
        let mut pages_by_stream: Vec<((BucketStreamId, u64), Vec<ColdIndexPageKey>)> = Vec::new();
        for page in pages {
            let identity = (page.stream_id.clone(), page.generation);
            match pages_by_stream
                .iter_mut()
                .find(|(existing, _)| *existing == identity)
            {
                Some((_, stream_pages)) => stream_pages.push(page),
                None => pages_by_stream.push((identity, vec![page])),
            }
        }
        let mut pages_by_stream = pages_by_stream.into_iter();
        let result = self
            .compact_cold_debt(
                cold_store,
                &mut pages_by_stream,
                target_bytes,
                max_bytes,
                max_streams,
                gc_grace_ms,
            )
            .await;
        // Streams this pass did not reach stay debt for the next one.
        for (_, stream_pages) in pages_by_stream {
            self.record_compaction_debt_pages(stream_pages);
        }
        result
    }

    async fn compact_cold_debt(
        &self,
        cold_store: &ColdStoreHandle,
        pages_by_stream: &mut impl Iterator<Item = ((BucketStreamId, u64), Vec<ColdIndexPageKey>)>,
        target_bytes: u64,
        max_bytes: u64,
        max_streams: usize,
        gc_grace_ms: u64,
    ) -> Result<usize, RuntimeError> {
        let store = ColdStoreColdIndexPageStore::new(cold_store.clone());
        let mut compacted = 0_usize;
        while compacted < max_streams {
            let Some(((stream_id, generation), stream_pages)) = pages_by_stream.next() else {
                break;
            };
            // Only the local Raft leader may publish a replacement, fenced to
            // the leadership it leads in now (F14j). A plain leadership
            // check: compaction gains no quorum round trip, and the
            // replacement's own commit is what proves leadership.
            let Ok(Some(fence)) = self
                .cold_upload_fence(self.shard_map.locate(&stream_id))
                .await
            else {
                continue;
            };
            let chunks = load_cold_chunks_from_pages(&store, &stream_pages)
                .await
                .map_err(|err| RuntimeError::ColdStoreIo {
                    message: err.to_string(),
                })?;
            let Some(old_chunks) = select_cold_chunk_compaction(&chunks, target_bytes, max_bytes)
            else {
                continue;
            };
            let total_bytes = old_chunks
                .iter()
                .try_fold(0_u64, |total, chunk| {
                    total.checked_add(chunk.end_offset.saturating_sub(chunk.start_offset))
                })
                .ok_or_else(|| RuntimeError::ColdStoreIo {
                    message: "cold compaction byte count overflow".to_owned(),
                })?;
            let capacity =
                usize::try_from(total_bytes).map_err(|_overflow| RuntimeError::ColdStoreIo {
                    message: "cold compaction object exceeds addressable memory".to_owned(),
                })?;
            let mut payload = Vec::with_capacity(capacity);
            for chunk in &old_chunks {
                let len = usize::try_from(chunk.end_offset.saturating_sub(chunk.start_offset))
                    .map_err(|_overflow| RuntimeError::ColdStoreIo {
                        message: "cold chunk exceeds addressable memory".to_owned(),
                    })?;
                let bytes = cold_store
                    .read_chunk_range(chunk, chunk.start_offset, len)
                    .await
                    .map_err(|err| RuntimeError::ColdStoreIo {
                        message: err.to_string(),
                    })?;
                payload.extend_from_slice(&bytes);
            }
            let first = old_chunks
                .first()
                .expect("candidate contains at least two chunks");
            let last = old_chunks
                .last()
                .expect("candidate contains at least two chunks");
            let path = new_cold_chunk_path_in_generation(
                &stream_id,
                generation,
                first.start_offset,
                last.end_offset,
            );
            let object_size = cold_store
                .write_chunk(&path, &payload)
                .await
                .map_err(|err| RuntimeError::ColdStoreIo {
                    message: err.to_string(),
                })?;
            let replacement = ColdChunkRef {
                start_offset: first.start_offset,
                end_offset: last.end_offset,
                object_size,
                s3_path: path,
                object_offset: 0,
                shared_object: false,
                payload_digest: blake3::hash(&payload).to_hex().to_string(),
            };
            let replacement_path = replacement.s3_path.clone();
            let replacement_range = (
                replacement.start_offset,
                replacement.end_offset,
                replacement.object_size,
            );
            let gc_not_before_ms = unix_time_ms().saturating_add(gc_grace_ms);
            let compact_result = self
                .compact_cold(CompactColdRequest {
                    stream_id: stream_id.clone(),
                    old_chunks,
                    replacement,
                    gc_not_before_ms,
                    upload: ProposedUpload::new(fence),
                })
                .await;
            if let Err(err) = compact_result {
                if !err.applied_nothing() {
                    return Err(err);
                }
                if let Err(cleanup_err) = cold_store.delete_chunk(&replacement_path).await {
                    tracing::warn!(
                        stream = %stream_id,
                        path = %replacement_path,
                        error = %cleanup_err,
                        "failed to remove unpublished cold compaction replacement"
                    );
                }
                tracing::warn!(
                    stream = %stream_id,
                    error = %err,
                    "cold compaction publish failed; continuing with remaining streams"
                );
                continue;
            }
            // A replacement still below the debt size may merge further.
            self.record_compaction_debt(
                &stream_id,
                generation,
                replacement_range.0,
                replacement_range.1,
                replacement_range.2,
            );
            compacted = compacted.saturating_add(1);
        }
        Ok(compacted)
    }

    /// Drains the leader-side cold-GC queue for one group: physically reclaims
    /// each queued target from cold storage, then replicates an ack that pops
    /// the reclaimed entries. Deletions are idempotent, so a crash or leader
    /// change between reclaim and ack simply re-runs them next tick.
    pub async fn run_cold_gc_group_once(
        &self,
        raft_group_id: RaftGroupId,
        max_entries: usize,
    ) -> Result<usize, RuntimeError> {
        let Some(cold_store) = self.cold_store.as_ref() else {
            return Ok(0);
        };
        let planned = self.plan_cold_gc(raft_group_id, max_entries).await?;
        if planned.is_empty() {
            return Ok(0);
        }
        // F14b: a failing entry is moved to the tail with a backoff, so it
        // no longer blocks every entry behind it.
        let mut acked_seq = None;
        let mut reclaimed = 0usize;
        let mut deferred = 0usize;
        let mut first_error = None;
        let locate = |stream: &BucketStreamId| self.shard_map.locate(stream).raft_group_id;
        // Entries are FIFO by seq; the ack pops a prefix, so it never skips
        // past an object that is still present in cold storage: a failing
        // entry is either deferred (restamped behind the acked prefix) before
        // the ack, or ends the pass.
        for planned_entry in planned {
            let entry = &planned_entry.entry;
            if entry.not_before_ms > unix_time_ms() {
                break;
            }
            let result = match &entry.target {
                // G1: only a stream of the entry's bucket that this group
                // owns. A refused entry deletes nothing and is acknowledged,
                // so it cannot stall the queue (F14b).
                ColdGcTarget::Stream(stream_id) => {
                    match check_cold_gc_stream(raft_group_id, entry, stream_id, locate) {
                        Ok(()) => self
                            .reclaim_stream_incarnation(
                                cold_store,
                                raft_group_id,
                                max_entries,
                                &planned_entry,
                                stream_id,
                            )
                            .await
                            .map(|()| ColdGcEntryOutcome::Reclaimed),
                        Err(refusal) => {
                            self.record_cold_gc_refusal(&refusal);
                            Ok(ColdGcEntryOutcome::Refused)
                        }
                    }
                }
                ColdGcTarget::Paths(paths) => {
                    let mut outcome = Ok(ColdGcEntryOutcome::Reclaimed);
                    for path in paths {
                        // G1: only an exclusive chunk, a pack or an external
                        // payload of the entry's bucket that this group owns.
                        // A refused path is not deleted and does not fail the
                        // entry, so it cannot stall the queue (F14b).
                        if let Err(refusal) = check_cold_gc_path(raft_group_id, entry, path, locate)
                        {
                            self.record_cold_gc_refusal(&refusal);
                            continue;
                        }
                        // Every path names one object (F14g containment).
                        if let Err(err) = cold_store.delete_chunk(path).await {
                            outcome = Err(err);
                            break;
                        }
                    }
                    outcome
                }
            };
            match result {
                Ok(ColdGcEntryOutcome::Reclaimed) => {
                    acked_seq = Some(entry.seq);
                    reclaimed = reclaimed.saturating_add(1);
                }
                // Acknowledged so the queue moves on, but nothing was
                // reclaimed.
                Ok(ColdGcEntryOutcome::Refused) => acked_seq = Some(entry.seq),
                Err(err) => {
                    self.metrics.record_cold_gc_error();
                    let error = RuntimeError::ColdStoreIo {
                        message: err.to_string(),
                    };
                    let not_before_ms = unix_time_ms()
                        .saturating_add(cold_gc_defer_backoff_ms(entry.defer_attempts));
                    match self
                        .defer_cold_gc(raft_group_id, entry.seq, not_before_ms)
                        .await
                    {
                        Ok(_) => {
                            tracing::warn!(
                                raft_group_id = raft_group_id.0,
                                seq = entry.seq,
                                error = %err,
                                "cold GC entry failed; deferred to the tail of the queue"
                            );
                            deferred = deferred.saturating_add(1);
                            first_error.get_or_insert(error);
                            continue;
                        }
                        Err(defer_err) => {
                            tracing::warn!(
                                raft_group_id = raft_group_id.0,
                                seq = entry.seq,
                                error = %defer_err,
                                "failed to defer a failing cold GC entry"
                            );
                        }
                    }
                    if acked_seq.is_none() {
                        return Err(error);
                    }
                    break;
                }
            }
        }
        if let Some(up_to_seq) = acked_seq {
            self.ack_cold_gc(raft_group_id, up_to_seq).await?;
            self.metrics
                .record_cold_gc_reclaimed(u64::try_from(reclaimed).expect("reclaimed fits u64"));
        }
        // A pass that only deferred entries reports the failure, so the
        // all-groups runner and its callers still see it.
        if reclaimed == 0
            && deferred > 0
            && let Some(error) = first_error
        {
            return Err(error);
        }
        Ok(reclaimed)
    }

    /// Counts and logs what the cold GC worker refused to delete (G1). The
    /// refusal is a leader-local decision: the entry is still acknowledged.
    fn record_cold_gc_refusal(&self, refusal: &ColdGcRefusal) {
        self.metrics.record_cold_gc_refusal();
        tracing::error!(
            raft_group_id = refusal.raft_group_id().0,
            seq = refusal.seq(),
            error = %refusal,
            "cold GC refused to delete objects outside the entry's bucket, stream or group"
        );
    }

    /// Reclaims the cold objects of one removed stream incarnation (F14a,
    /// F14g). The sweep deletes only object names Ursula writes for that
    /// stream, one directory level at a time, so it never reaches another
    /// stream's namespace. It never deletes objects of the generation a live
    /// stream of the same name uses, and checks that again before deleting
    /// pages, which are the last objects removed.
    ///
    /// An entry naming generation `g` deletes the external payloads that
    /// generation's pages reference inside `{stream}/external/` (F14a), the
    /// chunks under `{stream}/chunks/{g:016x}/`, and its pages. An entry
    /// without a generation is corrupt: it fails and deletes nothing.
    async fn reclaim_stream_incarnation(
        &self,
        cold_store: &ColdStoreHandle,
        raft_group_id: RaftGroupId,
        max_entries: usize,
        planned: &ColdGcPlanEntry,
        stream_id: &BucketStreamId,
    ) -> io::Result<()> {
        let Some(generation) = planned.entry.cold_generation else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "cold GC entry {} for stream '{stream_id}' has no cold generation; \
                     refusing to delete anything",
                    planned.entry.seq
                ),
            ));
        };
        if planned.live_cold_generation == Some(generation) {
            tracing::debug!(
                stream = %stream_id,
                seq = planned.entry.seq,
                "stream gc entry acknowledged without deletion: the name is live again"
            );
            return Ok(());
        }

        let store = ColdStoreColdIndexPageStore::new(cold_store.clone());
        let external_dir = cold_external_dir(stream_id);
        let mut referenced = BTreeSet::new();
        for page_id in list_cold_index_page_ids(cold_store, stream_id, generation).await? {
            let key = ColdIndexPageKey {
                stream_id: stream_id.clone(),
                generation,
                page_id,
            };
            let Some(page) = store.get_page(&key).await? else {
                continue;
            };
            referenced.extend(
                page.external_segments
                    .iter()
                    .filter(|object| {
                        object
                            .s3_path
                            .strip_prefix(&external_dir)
                            .is_some_and(is_external_payload_file_name)
                    })
                    .map(|object| object.s3_path.clone()),
            );
        }
        for path in referenced {
            cold_store.delete_chunk(&path).await?;
        }

        let chunk_dir = cold_chunk_dir(stream_id, generation);
        for name in cold_store.list_file_names(&chunk_dir).await? {
            if is_cold_chunk_file_name(&name) {
                cold_store
                    .delete_chunk(&format!("{chunk_dir}{name}"))
                    .await?;
            }
        }

        // The pages are the discovery surface for referenced objects, so
        // they go last, after checking the name once more.
        let live = self
            .plan_cold_gc(raft_group_id, max_entries)
            .await
            .map_err(|err| io::Error::other(err.to_string()))?
            .into_iter()
            .find(|candidate| candidate.entry.seq == planned.entry.seq)
            .and_then(|candidate| candidate.live_cold_generation);
        if live == Some(generation) {
            return Ok(());
        }
        let page_dir = cold_index_generation_dir(stream_id, generation);
        for page_id in list_cold_index_page_ids(cold_store, stream_id, generation).await? {
            cold_store
                .delete_chunk(&format!("{page_dir}{page_id:020}.idx"))
                .await?;
        }
        Ok(())
    }

    /// One step of the leader-side cold-index page repair cursor for one
    /// group (bounded-state F19 step 2): repairs the pages of up to
    /// `max_streams` streams after the cursor and advances it. A step that
    /// reaches the end of the group's streams records a completed cycle. On
    /// a follower the step repairs nothing and restarts the cursor.
    pub async fn repair_cold_index_group_once(
        &self,
        raft_group_id: RaftGroupId,
        max_streams: usize,
    ) -> Result<ColdIndexRepairStep, RuntimeError> {
        if self.cold_store.is_none() {
            return Ok(ColdIndexRepairStep::default());
        }
        let after = self
            .cold_index_repair
            .lock()
            .map_err(|_poisoned| RuntimeError::ColdStoreConfig {
                message: "cold-index repair cursor lock poisoned".to_owned(),
            })?
            .get(&raft_group_id)
            .and_then(|cursor| cursor.after.clone());
        let response = self
            .repair_cold_index(raft_group_id, RepairColdIndexRequest {
                after,
                max_streams: max_streams.max(1),
                stream: None,
                retention_gc_now_ms: Some(unix_time_ms()),
            })
            .await?;
        let mut cursors =
            self.cold_index_repair
                .lock()
                .map_err(|_poisoned| RuntimeError::ColdStoreConfig {
                    message: "cold-index repair cursor lock poisoned".to_owned(),
                })?;
        cursors.entry(raft_group_id).or_default().after = response.next_after;
        drop(cursors);
        self.record_compaction_debt_pages(response.compaction_pages);
        Ok(ColdIndexRepairStep {
            report: response.report,
            cycle_completed: response.cycle_completed,
        })
    }

    /// One repair step in every group this node hosts. A failing group is
    /// logged and skipped, so it cannot stall the others.
    pub async fn repair_cold_index_all_groups_once(
        &self,
        max_streams_per_group: usize,
    ) -> ColdIndexRepairReport {
        let mut report = ColdIndexRepairReport::default();
        if self.cold_store.is_none() {
            return report;
        }
        for group_id in 0..self.shard_map.raft_group_count() {
            match hosted(
                self.repair_cold_index_group_once(RaftGroupId(group_id), max_streams_per_group)
                    .await,
            ) {
                Ok(None) => {}
                Ok(Some(step)) => {
                    report.add(&step.report);
                    if step.cycle_completed {
                        tracing::debug!(
                            raft_group_id = group_id,
                            "cold-index repair cycle completed"
                        );
                    }
                }
                Err(err) => tracing::warn!(
                    raft_group_id = group_id,
                    error = %err,
                    "cold-index repair step failed; continuing with remaining groups"
                ),
            }
        }
        report
    }

    pub async fn run_cold_gc_all_groups_once(
        &self,
        max_entries_per_group: usize,
    ) -> Result<usize, RuntimeError> {
        if self.cold_store.is_none() {
            return Ok(0);
        }
        // F14b: one group's failure must not stall reclamation in the groups
        // after it. Every group this node hosts runs; the first error is
        // reported once all have had their pass.
        let mut reclaimed = 0_usize;
        let mut first_error = None;
        for group_id in 0..self.shard_map.raft_group_count() {
            match hosted(
                self.run_cold_gc_group_once(RaftGroupId(group_id), max_entries_per_group)
                    .await,
            ) {
                Ok(None) => {}
                Ok(Some(group_reclaimed)) => {
                    reclaimed = reclaimed.saturating_add(group_reclaimed);
                }
                Err(err) => {
                    tracing::warn!(
                        raft_group_id = group_id,
                        error = %err,
                        "cold GC pass failed; continuing with remaining groups"
                    );
                    first_error.get_or_insert(err);
                }
            }
        }
        match first_error {
            Some(err) => Err(err),
            None => Ok(reclaimed),
        }
    }

    /// Number of raft groups this runtime is sharded into. Backup tooling
    /// iterates `0..raft_group_count()` to cover the whole keyspace.
    pub fn raft_group_count(&self) -> u32 {
        self.shard_map.raft_group_count()
    }

    pub async fn install_group_snapshot(
        &self,
        snapshot: GroupSnapshot,
    ) -> Result<(), RuntimeError> {
        let expected = self.placement_for_group(snapshot.placement.raft_group_id)?;
        if snapshot.placement != expected {
            return Err(RuntimeError::SnapshotPlacementMismatch {
                expected,
                actual: snapshot.placement,
            });
        }
        let (response_tx, response_rx) = oneshot::channel();
        self.group_rpc(
            expected,
            None,
            GroupCommand::InstallGroupSnapshot {
                snapshot,
                response_tx,
            },
            response_rx,
        )
        .await
    }

    /// Shut down and remove one hosted group engine, waiting for its durable
    /// resources (including an exclusive WAL lock) to be released.
    pub async fn shutdown_group_engine(
        &self,
        placement: ShardPlacement,
    ) -> Result<(), RuntimeError> {
        let expected = self.placement_for_group(placement.raft_group_id)?;
        if placement != expected {
            return Err(RuntimeError::SnapshotPlacementMismatch {
                expected,
                actual: placement,
            });
        }
        let mailbox = self.mailbox(placement.core_id)?;
        let (response_tx, response_rx) = oneshot::channel();
        self.send_core_command(
            mailbox,
            CoreCommand::ShutdownGroupEngine {
                placement,
                response_tx,
            },
            response_rx,
        )
        .await
    }

    /// Forgets the gauges of `raft_group_id`, a group whose engine the node
    /// shut down and no longer hosts, so the node reports nothing of it. A
    /// group its core opened again since keeps them.
    pub async fn forget_group(&self, raft_group_id: RaftGroupId) -> Result<(), RuntimeError> {
        let placement = self.placement_for_group(raft_group_id)?;
        let mailbox = self.mailbox(placement.core_id)?;
        let (response_tx, response_rx) = oneshot::channel();
        self.send_core_command(
            mailbox,
            CoreCommand::ForgetGroup {
                placement,
                response_tx,
            },
            response_rx,
        )
        .await
    }

    /// Stops one hosted group's engine, waiting for its durable resources to
    /// be released, and starts it again from its durable state through the
    /// engine factory. A recovery plan's cut runs in between (#581 section
    /// 4.5).
    ///
    /// The restart runs in a task of its own (m3, #581 review): a caller that
    /// stops waiting, such as an HTTP request whose client went away, never
    /// leaves the group stopped between the two steps.
    pub async fn restart_group_engine(
        &self,
        raft_group_id: RaftGroupId,
    ) -> Result<(), RuntimeError> {
        let placement = self.placement_for_group(raft_group_id)?;
        let runtime = self.clone();
        let restart = crate::rt::spawn(async move {
            runtime.shutdown_group_engine(placement).await?;
            runtime.warm_group(raft_group_id).await.map(|_placement| ())
        });
        restart
            .await
            .map_err(|_join| RuntimeError::GroupRestartAborted { raft_group_id })?
    }

    /// Shuts down every hosted group engine, one per group concurrently,
    /// waiting for each to release its durable resources. A group that was
    /// never created is skipped. Returns the first failure after every group
    /// has been asked to stop.
    pub async fn shutdown_group_engines(&self) -> Result<(), RuntimeError> {
        let shutdowns = (0..self.raft_group_count()).map(|raw_group_id| async move {
            let placement = self.placement_for_group(RaftGroupId(raw_group_id))?;
            self.shutdown_group_engine(placement).await
        });
        futures_util::future::join_all(shutdowns)
            .await
            .into_iter()
            .collect::<Result<Vec<()>, _>>()
            .map(|_stopped| ())
    }

    #[cfg(madsim)]
    pub async fn shutdown_group_engine_for_simulation(
        &self,
        placement: ShardPlacement,
    ) -> Result<(), RuntimeError> {
        self.shutdown_group_engine(placement).await
    }

    #[cfg(madsim)]
    pub async fn install_group_engine_for_simulation(
        &self,
        placement: ShardPlacement,
        engine: Box<dyn crate::engine::GroupEngine>,
    ) -> Result<(), RuntimeError> {
        let expected = self.placement_for_group(placement.raft_group_id)?;
        if placement != expected {
            return Err(RuntimeError::SnapshotPlacementMismatch {
                expected,
                actual: placement,
            });
        }
        let mailbox = self.mailbox(placement.core_id)?;
        let (response_tx, response_rx) = oneshot::channel();
        self.send_core_command(
            mailbox,
            CoreCommand::InstallGroupEngine {
                placement,
                engine,
                response_tx,
            },
            response_rx,
        )
        .await
    }

    pub async fn warm_group(
        &self,
        raft_group_id: RaftGroupId,
    ) -> Result<ShardPlacement, RuntimeError> {
        let placement = self.placement_for_group(raft_group_id)?;
        let mailbox = self.mailbox(placement.core_id)?;
        let (response_tx, response_rx) = oneshot::channel();
        self.send_core_command(
            mailbox,
            CoreCommand::WarmGroup {
                placement,
                response_tx,
            },
            response_rx,
        )
        .await
    }

    /// Opens every group's engine and waits for the opens to end. A group
    /// whose replay stopped, or whose snapshot store did not answer its
    /// restore, stays closed on its core and does not fail the warm-up.
    pub async fn warm_all_groups(&self) -> Result<(), RuntimeError> {
        let mut responses = Vec::new();
        for raw_group_id in 0..self.shard_map.raft_group_count() {
            let placement = self.placement_for_group(RaftGroupId(raw_group_id))?;
            let mailbox = self.mailbox(placement.core_id)?;
            let (response_tx, response_rx) = oneshot::channel();
            self.enqueue_core_command(mailbox, CoreCommand::WarmGroup {
                placement,
                response_tx,
            })
            .await?;
            responses.push((placement.core_id, response_rx));
        }
        for (core_id, response_rx) in responses {
            match response_rx
                .await
                .map_err(|_dropped| RuntimeError::ResponseDropped { core_id })?
            {
                Ok(_placement) => {}
                Err(error) if error.leaves_group_closed() => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// The mailbox of `core_id`. Placements come from the same shard map that
    /// sized `mailboxes`, so a missing core means its worker is gone.
    fn mailbox(&self, core_id: CoreId) -> Result<&CoreMailbox, RuntimeError> {
        self.mailboxes
            .get(usize::from(core_id.0))
            .ok_or(RuntimeError::MailboxClosed { core_id })
    }

    /// Where `raft_group_id` runs, by the runtime's shard map.
    pub fn placement_for_group(
        &self,
        raft_group_id: RaftGroupId,
    ) -> Result<ShardPlacement, RuntimeError> {
        self.shard_map
            .placement(raft_group_id)
            .ok_or(RuntimeError::InvalidRaftGroup {
                raft_group_id,
                raft_group_count: self.shard_map.raft_group_count(),
            })
    }

    /// Routes a group command to its owning core and awaits the reply.
    /// `admission` carries the incoming payload bytes for
    /// raft-uncommitted-backpressure-guarded writes; the check itself runs on
    /// the owning core.
    async fn group_rpc<T>(
        &self,
        placement: ShardPlacement,
        admission: Option<u64>,
        command: GroupCommand,
        response_rx: oneshot::Receiver<Result<T, RuntimeError>>,
    ) -> Result<T, RuntimeError> {
        let mailbox = self.mailbox(placement.core_id)?;
        self.send_core_command(
            mailbox,
            CoreCommand::Group {
                placement,
                admission,
                command,
            },
            response_rx,
        )
        .await
    }

    async fn send_core_command<T>(
        &self,
        mailbox: &CoreMailbox,
        command: CoreCommand,
        response_rx: oneshot::Receiver<Result<T, RuntimeError>>,
    ) -> Result<T, RuntimeError> {
        self.enqueue_core_command(mailbox, command).await?;
        response_rx
            .await
            .map_err(|_dropped| RuntimeError::ResponseDropped {
                core_id: mailbox.core_id,
            })?
    }

    async fn enqueue_core_command(
        &self,
        mailbox: &CoreMailbox,
        command: CoreCommand,
    ) -> Result<(), RuntimeError> {
        if mailbox.tx.capacity() == 0 {
            self.metrics.record_mailbox_full(mailbox.core_id);
        }
        let started_at = Instant::now();
        mailbox
            .tx
            .send(Traced::capture(command))
            .await
            .map_err(|_closed| RuntimeError::MailboxClosed {
                core_id: mailbox.core_id,
            })?;
        self.metrics
            .record_routed_request(mailbox.core_id, elapsed_ns(started_at));
        Ok(())
    }

    pub fn metrics(&self) -> RuntimeMetrics {
        RuntimeMetrics {
            inner: self.metrics.clone(),
        }
    }

    pub fn mailbox_snapshot(&self) -> RuntimeMailboxSnapshot {
        let depths = self
            .mailboxes
            .iter()
            .map(CoreMailbox::depth)
            .collect::<Vec<_>>();
        let capacities = self
            .mailboxes
            .iter()
            .map(CoreMailbox::capacity)
            .collect::<Vec<_>>();
        RuntimeMailboxSnapshot { depths, capacities }
    }
}

/// Deletes the pack of a flush none of whose slices was published. Best
/// effort: a failed delete leaves an orphan for the sweep (F14h).
async fn delete_rejected_pack(cold_store: &ColdStoreHandle, path: &str) {
    if let Err(cleanup_err) = cold_store.delete_chunk(path).await {
        tracing::warn!(
            path = %path,
            error = %cleanup_err,
            "failed to remove the pack of a rejected cold flush"
        );
    }
}

/// Page ids present in one generation directory of a stream, ignoring any
/// name Ursula does not write there.
async fn list_cold_index_page_ids(
    cold_store: &ColdStoreHandle,
    stream_id: &BucketStreamId,
    generation: u64,
) -> io::Result<Vec<u64>> {
    let dir = cold_index_generation_dir(stream_id, generation);
    Ok(cold_store
        .list_file_names(&dir)
        .await?
        .iter()
        .filter_map(|name| parse_cold_index_page_file_name(name))
        .collect())
}

#[cfg(not(madsim))]
pub fn unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

#[cfg(madsim)]
pub fn unix_time_ms() -> u64 {
    0
}

/// Expands the operation manifest into the uniform `ShardRuntime` client
/// methods: locate the placement (by stream id or raft group id), open the
/// reply channel, and submit the `GroupCommand` through [`ShardRuntime::
/// group_rpc`]. Entries with `client { none }` keep hand-written methods; see
/// the manifest grammar in [`crate::ops`].
macro_rules! shard_runtime_operations {
    // Stream-routed write with admission.
    (@munch
        methods { $($methods:tt)* }
        rest {
            $(#[$attr:meta])*
            op $Variant:ident {
                fields { $req:ident: $Req:ty $(,)? }
                reply { $tx:ident: $Resp:ty }
                guard { $g:ident }
                handle { $($handle:tt)* }
                client { $vis:vis stream fn $method:ident, admit: $incoming:expr }
            }
            $($rest:tt)*
        }
    ) => {
        shard_runtime_operations! {
            @munch
            methods {
                $($methods)*
                $(#[$attr])*
                $vis async fn $method(&self, $req: $Req) -> Result<$Resp, RuntimeError> {
                    let placement = self.shard_map.locate(&$req.stream_id);
                    let incoming_bytes = $incoming;
                    let (response_tx, response_rx) = oneshot::channel();
                    self.group_rpc(
                        placement,
                        Some(incoming_bytes),
                        GroupCommand::$Variant {
                            $req,
                            $tx: response_tx,
                            $g: None,
                        },
                        response_rx,
                    )
                    .await
                }
            }
            rest { $($rest)* }
        }
    };
    // Stream-routed operation without admission.
    (@munch
        methods { $($methods:tt)* }
        rest {
            $(#[$attr:meta])*
            op $Variant:ident {
                fields { $req:ident: $Req:ty $(,)? }
                reply { $tx:ident: $Resp:ty }
                guard { none }
                handle { $($handle:tt)* }
                client { $vis:vis stream fn $method:ident }
            }
            $($rest:tt)*
        }
    ) => {
        shard_runtime_operations! {
            @munch
            methods {
                $($methods)*
                $(#[$attr])*
                $vis async fn $method(&self, $req: $Req) -> Result<$Resp, RuntimeError> {
                    let placement = self.shard_map.locate(&$req.stream_id);
                    let (response_tx, response_rx) = oneshot::channel();
                    self.group_rpc(
                        placement,
                        None,
                        GroupCommand::$Variant {
                            $req,
                            $tx: response_tx,
                        },
                        response_rx,
                    )
                    .await
                }
            }
            rest { $($rest)* }
        }
    };
    // Group-routed operation: an explicit `RaftGroupId` followed by the
    // manifest fields in declaration order.
    (@munch
        methods { $($methods:tt)* }
        rest {
            $(#[$attr:meta])*
            op $Variant:ident {
                fields { $($field:ident: $field_ty:ty),* $(,)? }
                reply { $tx:ident: $Resp:ty }
                guard { none }
                handle { $($handle:tt)* }
                client { $vis:vis group fn $method:ident }
            }
            $($rest:tt)*
        }
    ) => {
        shard_runtime_operations! {
            @munch
            methods {
                $($methods)*
                $(#[$attr])*
                $vis async fn $method(
                    &self,
                    raft_group_id: RaftGroupId,
                    $($field: $field_ty),*
                ) -> Result<$Resp, RuntimeError> {
                    let placement = self.placement_for_group(raft_group_id)?;
                    let (response_tx, response_rx) = oneshot::channel();
                    self.group_rpc(
                        placement,
                        None,
                        GroupCommand::$Variant {
                            $($field,)*
                            $tx: response_tx,
                        },
                        response_rx,
                    )
                    .await
                }
            }
            rest { $($rest)* }
        }
    };
    // Hand-written client method: nothing to generate.
    (@munch
        methods { $($methods:tt)* }
        rest {
            $(#[$attr:meta])*
            op $Variant:ident {
                fields { $($fields:tt)* }
                reply { $($reply:tt)* }
                guard { $($guard:tt)* }
                handle { $($handle:tt)* }
                client { none }
            }
            $($rest:tt)*
        }
    ) => {
        shard_runtime_operations! {
            @munch
            methods { $($methods)* }
            rest { $($rest)* }
        }
    };
    (@munch
        methods { $($methods:tt)* }
        rest {}
    ) => {
        impl ShardRuntime {
            $($methods)*
        }
    };
    ($($manifest:tt)*) => {
        shard_runtime_operations! {
            @munch
            methods {}
            rest { $($manifest)* }
        }
    };
}

crate::ops::runtime_operations!(shard_runtime_operations);

fn spawn_core_worker(config: &RuntimeConfig, worker: CoreWorker) -> Result<(), RuntimeError> {
    match config.threading {
        RuntimeThreading::HostedTokio => {
            crate::rt::spawn(worker.run());
            Ok(())
        }
        #[cfg(not(madsim))]
        RuntimeThreading::ThreadPerCore => {
            let core_id = worker.core_id;
            #[cfg(target_os = "linux")]
            let affinity = (config.cpu_affinity, config.core_count);
            std::thread::Builder::new()
                .name(format!("ursula-core-{}", core_id.0))
                .spawn(move || {
                    #[cfg(target_os = "linux")]
                    if let Some(cpus) = core_affinity::get_core_ids() {
                        let enabled = affinity.0.unwrap_or(cpus.len() == affinity.1);
                        // Respect the inherited cpuset; explicit oversubscription
                        // maps workers round-robin onto the allowed CPUs.
                        if enabled
                            && let Some(cpu) = usize::from(core_id.0)
                                .checked_rem(cpus.len())
                                .and_then(|index| cpus.get(index))
                            && !core_affinity::set_for_current(*cpu)
                        {
                            tracing::warn!(
                                core_id = core_id.0,
                                cpu = cpu.id,
                                "could not set worker CPU affinity"
                            );
                        }
                    } else {
                        tracing::warn!(
                            core_id = core_id.0,
                            "could not discover allowed CPUs; worker is not pinned"
                        );
                    }
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .expect("build per-core tokio runtime");
                    runtime.block_on(worker.run());
                })
                .map(|_| ())
                .map_err(|err| RuntimeError::SpawnCoreThread {
                    core_id,
                    message: err.to_string(),
                })
        }
    }
}

/// Removes every object below `prefix`, then proves the store lists none.
async fn erase_prefix_and_prove(cold_store: &ColdStore, prefix: &str) -> Result<(), RuntimeError> {
    cold_store
        .remove_all(prefix)
        .await
        .map_err(|err| RuntimeError::ColdStoreIo {
            message: err.to_string(),
        })?;
    let absent =
        cold_store
            .prefix_is_empty(prefix)
            .await
            .map_err(|err| RuntimeError::ColdStoreIo {
                message: err.to_string(),
            })?;
    if !absent {
        return Err(RuntimeError::ColdStoreIo {
            message: format!("bucket prefix '{prefix}' still contains objects after erasure"),
        });
    }
    Ok(())
}
