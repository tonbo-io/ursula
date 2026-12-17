//! In-process fault-injection network for tests and deterministic simulation.
//!
//! The registry and the network are generic over the state machine: each
//! one delivers to the replicas of one plane, through what the plane's
//! state machine registers to answer RPCs ([`InProcessEndpoint`]). The data
//! plane keeps its names ([`InProcessRaftRegistry`],
//! [`InProcessRaftNetworkFactory`], [`InProcessRaftNetwork`]).

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt::Debug;
use std::future::Future;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use openraft::EmptyNode;
use openraft::OptionalSend;
use openraft::Raft;
use openraft::RaftNetworkFactory;
use openraft::RaftNetworkV2;
use openraft::alias::VoteOf;
use openraft::error::NetworkError;
use openraft::error::RPCError;
use openraft::error::ReplicationClosed;
use openraft::error::StreamingError;
use openraft::error::Unreachable;
use openraft::network::RPCOption;
use openraft::raft::AppendEntriesRequest;
use openraft::raft::AppendResult;
use openraft::raft::SnapshotResponse;
use openraft::raft::TransferLeaderRequest;
use openraft::raft::VoteRequest;
use openraft::raft::VoteResponse;
use openraft::rt::WatchReceiver;
use openraft::storage::RaftStateMachine;
use ursula_proto::placement::NodeId;

use crate::registry::SnapshotInstallError;
use crate::rejoin::GroupRejoin;
use crate::rejoin::RecoveryGateStatus;
use crate::state_machine::RaftGroupStateMachine;
use crate::types::SnapshotData;
use crate::types::UrsulaRaftTypeConfig;
use crate::types::UrsulaSnapshot;
use crate::types::VoteRound;

/// How the in-process network delivers RPCs to the replicas of one state
/// machine: what a node registers to answer them, and the production entry
/// point each RPC goes through on it.
pub trait InProcessEndpoint:
    RaftStateMachine<UrsulaRaftTypeConfig, SnapshotData = SnapshotData>
{
    /// What a node registers to answer this plane's RPCs.
    type Endpoint: Clone + Send + Sync + 'static;

    /// The target's recovery gate, as status reports show it.
    fn gate(endpoint: &Self::Endpoint) -> Option<RecoveryGateStatus>;

    fn append_entries(
        endpoint: &Self::Endpoint,
        rpc: AppendEntriesRequest<UrsulaRaftTypeConfig>,
    ) -> impl Future<
        Output = Result<AppendResult<UrsulaRaftTypeConfig>, ursula_runtime::GroupEngineError>,
    > + Send;

    fn vote(
        endpoint: &Self::Endpoint,
        round: VoteRound,
        rpc: VoteRequest<UrsulaRaftTypeConfig>,
    ) -> impl Future<
        Output = Result<
            (
                VoteResponse<UrsulaRaftTypeConfig>,
                Option<RecoveryGateStatus>,
            ),
            ursula_runtime::GroupEngineError,
        >,
    > + Send;

    fn install_full_snapshot(
        endpoint: &Self::Endpoint,
        vote: VoteOf<UrsulaRaftTypeConfig>,
        snapshot: UrsulaSnapshot,
    ) -> impl Future<Output = Result<SnapshotResponse<UrsulaRaftTypeConfig>, SnapshotInstallError>> + Send;

    /// The peer cluster of the node that registered `endpoint`: its fence,
    /// identity and table of its peers' processes.
    fn peer_cluster(endpoint: &Self::Endpoint) -> crate::PeerCluster;

    /// The target's own check of a leadership transfer to `target`, before
    /// OpenRaft sees it.
    fn validate_incoming_transfer(
        endpoint: &Self::Endpoint,
        target: u64,
        request: &TransferLeaderRequest<UrsulaRaftTypeConfig>,
    ) -> Result<(), crate::IncomingTransferError>;
}

/// The data plane delivers through each node's production registry.
impl InProcessEndpoint for RaftGroupStateMachine {
    type Endpoint = (ursula_shard::RaftGroupId, crate::RaftGroupHandleRegistry);

    fn gate((group, registry): &Self::Endpoint) -> Option<RecoveryGateStatus> {
        registry.rejoin(*group).map(|rejoin| rejoin.status())
    }

    fn append_entries(
        (group, registry): &Self::Endpoint,
        rpc: AppendEntriesRequest<UrsulaRaftTypeConfig>,
    ) -> impl Future<
        Output = Result<AppendResult<UrsulaRaftTypeConfig>, ursula_runtime::GroupEngineError>,
    > + Send {
        registry.append_entries(*group, rpc)
    }

    fn vote(
        (group, registry): &Self::Endpoint,
        round: VoteRound,
        rpc: VoteRequest<UrsulaRaftTypeConfig>,
    ) -> impl Future<
        Output = Result<
            (
                VoteResponse<UrsulaRaftTypeConfig>,
                Option<RecoveryGateStatus>,
            ),
            ursula_runtime::GroupEngineError,
        >,
    > + Send {
        registry.observed_vote(*group, round, rpc)
    }

    fn install_full_snapshot(
        (group, registry): &Self::Endpoint,
        vote: VoteOf<UrsulaRaftTypeConfig>,
        snapshot: UrsulaSnapshot,
    ) -> impl Future<Output = Result<SnapshotResponse<UrsulaRaftTypeConfig>, SnapshotInstallError>> + Send
    {
        registry.install_full_snapshot(*group, vote, snapshot)
    }

    fn peer_cluster((_, registry): &Self::Endpoint) -> crate::PeerCluster {
        registry.peer_cluster().clone()
    }

    fn validate_incoming_transfer(
        (group, registry): &Self::Endpoint,
        target: u64,
        request: &TransferLeaderRequest<UrsulaRaftTypeConfig>,
    ) -> Result<(), crate::IncomingTransferError> {
        registry.election_policy().validate_incoming_transfer(
            *group,
            target,
            request,
            registry.rejoin(*group).as_deref(),
            crate::election::TransferAsk::Handoff,
        )
    }
}

/// Why a barrier ask on the in-process seam got no answer.
#[derive(Debug, thiserror::Error)]
pub enum InProcessBarrierError {
    /// The node asked confirmed no barrier.
    #[error(transparent)]
    Refused(#[from] crate::QuorumProofError),
    /// Its answer failed the check every seam runs.
    #[error(transparent)]
    Answer(#[from] crate::BarrierAnswerRefusal),
    /// The ask did not reach the leader's handler, or its answer was lost.
    #[error(transparent)]
    Lost(#[from] InProcessCallLost),
}

/// Classified as the same failure over gRPC is: a call the process fence
/// lost, or one that reached nobody, is unreachable
/// (`RecoveryProbeError::OtherIncarnation` over gRPC).
impl From<InProcessBarrierError> for crate::meta::confirm::BarrierFailure {
    fn from(error: InProcessBarrierError) -> Self {
        match error {
            InProcessBarrierError::Refused(error) => error.into(),
            InProcessBarrierError::Answer(refusal) => refusal.failure(),
            InProcessBarrierError::Lost(_) => Self::Unreachable,
        }
    }
}

/// How the process fence lost an in-process call, as the gRPC plane loses
/// it.
#[derive(Debug, thiserror::Error)]
pub enum FenceLoss {
    /// The sending process is fenced: nothing was sent.
    #[error("its sender is fenced")]
    SenderFenced,
    /// The receiving process refused the request, or is fenced and sends
    /// no answer.
    #[error(transparent)]
    Refused(crate::PeerClusterError),
    /// The sender discarded the answer unread.
    #[error("its answer was discarded")]
    Discarded(#[source] crate::incarnation::Discarded),
}

/// Why an in-process recovery call (a barrier, a probe, a forwarded control
/// command) got no answer.
#[derive(Debug, thiserror::Error)]
pub enum InProcessCallLost {
    /// The target node registered nothing to answer it.
    #[error("node {node} is not registered")]
    NotRegistered { node: NodeId },
    /// The caller's route to the target node is cut.
    #[error("the route to node {node} is cut")]
    Cut { node: NodeId },
    /// The process fence lost the request or its answer.
    #[error("the process fence lost a call to node {node}")]
    Fence {
        node: NodeId,
        #[source]
        loss: FenceLoss,
    },
}

/// The process an in-process recovery call comes from: its node and, for a
/// node that runs behind the process fence, the simulation's tag for the
/// process and its peer cluster. A call of such a process carries the
/// process's fence and incarnation, follows the routes the simulation set
/// for it ([`InProcessRegistry::pin_route`]), meets the target process's
/// fence and judges the answer's stamp, as the gRPC recovery transport
/// does. A call without a process reaches the process the target node
/// registered last and checks nothing.
#[derive(Clone)]
pub struct InProcessCaller {
    node: u64,
    process: Option<(u64, crate::PeerCluster)>,
    policy: Option<InProcessRaftNetworkPolicy>,
}

impl Debug for InProcessCaller {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InProcessCaller")
            .field("node", &self.node)
            .field(
                "process",
                &self.process.as_ref().map(|(process, _)| *process),
            )
            .finish_non_exhaustive()
    }
}

impl InProcessCaller {
    /// A call from `node`, as the process it registered last.
    pub fn node(node: u64) -> Self {
        Self {
            node,
            process: None,
            policy: None,
        }
    }

    /// A call from `node`'s process tagged `process`, whose peer cluster is
    /// `cluster`.
    pub fn process(node: u64, process: u64, cluster: crate::PeerCluster) -> Self {
        Self {
            node,
            process: Some((process, cluster)),
            policy: None,
        }
    }

    /// Reports each answer the caller accepts to `policy`'s observer
    /// ([`InProcessRaftNetworkEvent::AnswerAccepted`]).
    pub fn with_policy(mut self, policy: InProcessRaftNetworkPolicy) -> Self {
        self.policy = Some(policy);
        self
    }

    /// The caller's node.
    pub fn node_id(&self) -> u64 {
        self.node
    }

    fn sender(&self) -> Option<&crate::PeerCluster> {
        self.process.as_ref().map(|(_, cluster)| cluster)
    }

    /// The request's fence, sent to node `target`'s process `receiver` as
    /// a call of kind `rpc` ([`fence_request`]).
    fn request(
        &self,
        target: u64,
        receiver: &crate::PeerCluster,
        rpc: crate::incarnation::Rpc,
    ) -> Result<(), InProcessCallLost> {
        if self.process.is_none() {
            return Ok(());
        }
        fence_request(Some(self.node), self.sender(), target, Some(receiver), rpc).map_err(|loss| {
            InProcessCallLost::Fence {
                node: NodeId::new(target),
                loss,
            }
        })
    }

    /// The answer's fence, from node `target`'s process `receiver`
    /// ([`fence_answer`]): reported to the policy's observer when accepted.
    fn answer(&self, target: u64, receiver: &crate::PeerCluster) -> Result<(), InProcessCallLost> {
        if self.process.is_none() {
            return Ok(());
        }
        let responder = fence_answer(self.sender(), target, Some(receiver)).map_err(|loss| {
            InProcessCallLost::Fence {
                node: NodeId::new(target),
                loss,
            }
        })?;
        if let (Some(policy), Some(responder)) = (&self.policy, responder) {
            policy.notify(InProcessRaftNetworkEvent::AnswerAccepted {
                source: Some(self.node),
                target,
                responder,
                promise: false,
            });
        }
        Ok(())
    }
}

/// The process fence of a request from node `source`, sent by the process
/// whose peer cluster is `sender`, to node `target`'s process `receiver`,
/// as the gRPC plane runs it: the sender's fence before it sends, then the
/// target's check of the sender and target processes the request names
/// ([`crate::PeerCluster::receive`]). A refusal from the process the sender
/// accepts takes its effect on the sender.
fn fence_request(
    source: Option<u64>,
    sender: Option<&crate::PeerCluster>,
    target: u64,
    receiver: Option<&crate::PeerCluster>,
    rpc: crate::incarnation::Rpc,
) -> Result<(), FenceLoss> {
    if let Some(sender) = sender {
        crate::peer_cluster::check_sender_fence(&sender.fence())
            .map_err(|_fenced| FenceLoss::SenderFenced)?;
    }
    let Some(receiver) = receiver else {
        return Ok(());
    };
    let admitted = source
        .zip(sender)
        .map(|(node, sender)| crate::peer_cluster::AdmittedPeer {
            node,
            sender: sender
                .identity()
                .and_then(|identity| identity.incarnation()),
            target: sender.target_incarnation(target),
        });
    let Err(refused) = receiver.receive(admitted.as_ref(), rpc) else {
        return Ok(());
    };
    if let (Some(sender), crate::PeerClusterError::Fence { refusal, .. }) = (sender, &refused)
        && sender.accept_responder(target, receiver.stamp()).is_ok()
    {
        sender.observe_fence_refusal(target, *refusal);
    }
    Err(FenceLoss::Refused(refused))
}

/// The process fence of an answer from node `target`'s process `receiver`
/// to the process whose peer cluster is `sender`: the receiver's fence
/// before the answer leaves, then the sender's reading of its stamp at the
/// arrival ([`crate::PeerCluster::accept_responder`]). Answers the
/// responder's incarnation when the sender, a process with an incarnation
/// of its own, accepted a stamp naming one.
fn fence_answer(
    sender: Option<&crate::PeerCluster>,
    target: u64,
    receiver: Option<&crate::PeerCluster>,
) -> Result<Option<ursula_proto::placement::ProcessIncarnation>, FenceLoss> {
    if let Some(receiver) = receiver {
        receiver
            .check_receiver_fence()
            .map_err(FenceLoss::Refused)?;
    }
    let Some(sender) = sender else {
        return Ok(None);
    };
    let stamp = receiver.map(crate::PeerCluster::stamp).unwrap_or_default();
    sender
        .accept_responder(target, stamp)
        .map_err(FenceLoss::Discarded)?;
    let judged = sender
        .identity()
        .and_then(|identity| identity.incarnation())
        .is_some();
    Ok(stamp.incarnation.filter(|_| judged))
}

/// The in-process registry of one plane's replicas, by node id.
///
/// A node may run two processes at once, as when its volume moved while
/// its old process still runs. The process registered last answers for
/// the node, and a route ([`Self::pin_route`], [`Self::cut_route`]) sends
/// the RPCs of one sending process to another process of the node, or
/// drops them.
pub struct InProcessRegistry<SM: InProcessEndpoint> {
    endpoints: Arc<Mutex<BTreeMap<u64, SM::Endpoint>>>,
    nodes: Arc<Mutex<BTreeMap<u64, Raft<UrsulaRaftTypeConfig, SM>>>>,
    barriers: Arc<Mutex<BTreeMap<u64, Arc<crate::read_index::ReadIndexBarrier<SM>>>>>,
    full_snapshot_calls: Arc<Mutex<BTreeMap<u64, usize>>>,
    /// The route of each (sending process, target node) the simulation set.
    routes: Arc<Mutex<Routes<SM>>>,
}

/// The routes of a registry, by (sending process, target node).
type Routes<SM> = BTreeMap<(u64, u64), Route<SM>>;

/// Where the RPCs of one sending process to one node go
/// ([`InProcessRegistry::pin_route`], [`InProcessRegistry::cut_route`]).
enum Route<SM: InProcessEndpoint> {
    /// To the process of the node registered when the route was pinned.
    To {
        endpoint: SM::Endpoint,
        raft: Option<Raft<UrsulaRaftTypeConfig, SM>>,
    },
    /// Nowhere, as to a peer that cannot be reached.
    Cut,
}

impl<SM: InProcessEndpoint> Clone for Route<SM> {
    fn clone(&self) -> Self {
        match self {
            Self::To { endpoint, raft } => Self::To {
                endpoint: endpoint.clone(),
                raft: raft.clone(),
            },
            Self::Cut => Self::Cut,
        }
    }
}

/// The process an in-process network sends from: the simulation's tag for
/// it, and what it registered to answer RPCs, whose fence and incarnation
/// its requests carry ([`InProcessNetworkFactory::with_process`]).
struct InProcessSender<SM: InProcessEndpoint> {
    process: u64,
    endpoint: SM::Endpoint,
}

impl<SM: InProcessEndpoint> Clone for InProcessSender<SM> {
    fn clone(&self) -> Self {
        Self {
            process: self.process,
            endpoint: self.endpoint.clone(),
        }
    }
}

/// The data plane's in-process registry.
pub type InProcessRaftRegistry = InProcessRegistry<RaftGroupStateMachine>;

impl<SM: InProcessEndpoint> Clone for InProcessRegistry<SM> {
    fn clone(&self) -> Self {
        Self {
            endpoints: self.endpoints.clone(),
            nodes: self.nodes.clone(),
            barriers: self.barriers.clone(),
            full_snapshot_calls: self.full_snapshot_calls.clone(),
            routes: self.routes.clone(),
        }
    }
}

impl<SM: InProcessEndpoint> Default for InProcessRegistry<SM> {
    fn default() -> Self {
        Self {
            endpoints: Arc::default(),
            nodes: Arc::default(),
            barriers: Arc::default(),
            full_snapshot_calls: Arc::default(),
            routes: Arc::default(),
        }
    }
}

impl<SM: InProcessEndpoint> Debug for InProcessRegistry<SM> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InProcessRegistry").finish_non_exhaustive()
    }
}

impl<SM: InProcessEndpoint> InProcessRegistry<SM> {
    pub fn unregister(&self, node_id: u64) -> Option<Raft<UrsulaRaftTypeConfig, SM>> {
        self.barriers
            .lock()
            .expect("in-process barrier mutex")
            .remove(&node_id);
        self.endpoints
            .lock()
            .expect("endpoint registry")
            .remove(&node_id);
        self.nodes
            .lock()
            .expect("in-process raft registry mutex")
            .remove(&node_id)
    }

    pub fn get(&self, node_id: u64) -> Option<Raft<UrsulaRaftTypeConfig, SM>> {
        self.nodes
            .lock()
            .expect("in-process raft registry mutex")
            .get(&node_id)
            .cloned()
    }

    fn endpoint(&self, node_id: u64) -> Option<SM::Endpoint> {
        self.endpoints
            .lock()
            .expect("endpoint registry")
            .get(&node_id)
            .cloned()
    }

    pub fn full_snapshot_count(&self, node_id: u64) -> usize {
        self.full_snapshot_calls
            .lock()
            .expect("in-process raft full snapshot calls mutex")
            .get(&node_id)
            .copied()
            .unwrap_or(0)
    }

    /// Pins the RPCs that the sending process `process` sends to node
    /// `target` to the target's process registered now, so they keep
    /// reaching it once another process of the node registers. Answers
    /// whether one is registered.
    pub fn pin_route(&self, process: u64, target: u64) -> bool {
        let Some(endpoint) = self.endpoint(target) else {
            return false;
        };
        let raft = self.get(target);
        self.routes
            .lock()
            .expect("in-process routes mutex")
            .insert((process, target), Route::To { endpoint, raft });
        true
    }

    /// Drops the RPCs that the sending process `process` sends to node
    /// `target`, as to a peer it cannot reach.
    pub fn cut_route(&self, process: u64, target: u64) {
        self.routes
            .lock()
            .expect("in-process routes mutex")
            .insert((process, target), Route::Cut);
    }

    /// Forgets every route: each RPC reaches the process its target
    /// registered last.
    pub fn clear_routes(&self) {
        self.routes.lock().expect("in-process routes mutex").clear();
    }

    fn route(&self, process: u64, target: u64) -> Option<Route<SM>> {
        self.routes
            .lock()
            .expect("in-process routes mutex")
            .get(&(process, target))
            .cloned()
    }

    /// The process of node `target` a recovery call of `caller` reaches:
    /// the one its process's route pins, else the one the node registered
    /// last.
    fn reached(
        &self,
        caller: &InProcessCaller,
        target: u64,
    ) -> Result<SM::Endpoint, InProcessCallLost> {
        let route = caller
            .process
            .as_ref()
            .and_then(|(process, _)| self.route(*process, target));
        match route {
            Some(Route::To { endpoint, .. }) => Ok(endpoint),
            Some(Route::Cut) => Err(InProcessCallLost::Cut {
                node: NodeId::new(target),
            }),
            None => self
                .endpoint(target)
                .ok_or(InProcessCallLost::NotRegistered {
                    node: NodeId::new(target),
                }),
        }
    }

    fn record_full_snapshot(&self, node_id: u64) {
        let mut calls = self
            .full_snapshot_calls
            .lock()
            .expect("in-process raft full snapshot calls mutex");
        let count = calls.entry(node_id).or_insert(0);
        *count = count.saturating_add(1);
    }
}

impl InProcessRegistry<RaftGroupStateMachine> {
    pub fn register(&self, node_id: u64, engine: &crate::RaftGroupEngine) {
        let endpoint = crate::RaftGroupHandleRegistry::default();
        endpoint.register_engine(engine);
        self.register_through(node_id, engine, endpoint);
    }

    /// Registers `engine` as node `node_id`'s replica, answering through
    /// `registry`, the production registry of the process that runs it, in
    /// which the engine published its recovery: RPCs to it meet that
    /// process's fence and incarnation, as over gRPC.
    pub fn register_process(
        &self,
        node_id: u64,
        engine: &crate::RaftGroupEngine,
        registry: &crate::RaftGroupHandleRegistry,
    ) {
        self.register_through(node_id, engine, registry.clone());
    }

    fn register_through(
        &self,
        node_id: u64,
        engine: &crate::RaftGroupEngine,
        endpoint: crate::RaftGroupHandleRegistry,
    ) {
        let raft = engine.raft_handle();
        self.barriers
            .lock()
            .expect("in-process barrier mutex")
            .insert(node_id, engine.read_barrier.clone());
        self.endpoints
            .lock()
            .expect("endpoint registry")
            .insert(node_id, (engine.placement.raft_group_id, endpoint));
        self.nodes
            .lock()
            .expect("in-process raft registry mutex")
            .insert(node_id, raft);
    }

    /// The barrier RPC's server side on `node_id` for `target`, through the
    /// node's production registry: a leader whose history is pending
    /// confirms none, and a node that runs no meta replica confirms no meta
    /// barrier.
    pub async fn confirm_recovery_barrier(
        &self,
        node_id: u64,
        target: crate::RaftTarget,
    ) -> Result<crate::BarrierAnswer, crate::QuorumProofError> {
        let group = match target {
            crate::RaftTarget::Data(group) => group,
            crate::RaftTarget::Meta => crate::meta::state_machine::META_GROUP,
        };
        let (_, endpoint) = self
            .endpoint(node_id)
            .ok_or(crate::QuorumProofError::NotRegistered { group })?;
        confirm_barrier_on(&endpoint, target).await
    }

    /// The barrier `leader` answers `caller` about `target` on the
    /// in-process seam: the request's fence, the RPC's server side
    /// ([`Self::confirm_recovery_barrier`]) on the process `caller`
    /// reaches, the answer's fence, then the check every seam runs
    /// ([`crate::BarrierAnswer::accept`]).
    pub async fn barrier(
        &self,
        caller: &InProcessCaller,
        leader: u64,
        target: crate::RaftTarget,
    ) -> Result<crate::BarrierAnswer, InProcessBarrierError> {
        let (_, endpoint) = self.reached(caller, leader)?;
        let receiver = endpoint.peer_cluster();
        caller.request(leader, receiver, crate::incarnation::Rpc::Raft)?;
        let answer = confirm_barrier_on(&endpoint, target).await?;
        caller.answer(leader, receiver)?;
        Ok(answer.accept(leader, target, target.into())?)
    }

    /// The genesis probe RPC of `caller` on `node_id`, through the
    /// production registry of the process it reaches
    /// ([`genesis_probe_in_process`]), fenced as the barrier is. A lost
    /// call is no answer.
    pub async fn genesis_probe(
        &self,
        caller: &InProcessCaller,
        node_id: u64,
        probe: crate::meta::genesis::GenesisProbe,
    ) -> Option<crate::PeerGroupLog> {
        let (_, endpoint) = self.reached(caller, node_id).ok()?;
        genesis_probe_fenced(caller, node_id, &endpoint, probe).await
    }

    /// The bootstrap probe vote of `caller` on `node_id`, screened by the
    /// gate of the replica it reaches and fenced as the barrier is. A lost
    /// call is no answer.
    pub async fn probe(
        &self,
        caller: &InProcessCaller,
        node_id: u64,
    ) -> Option<crate::PeerGroupLog> {
        let (group, endpoint) = self.reached(caller, node_id).ok()?;
        let receiver = endpoint.peer_cluster();
        caller
            .request(node_id, receiver, crate::incarnation::Rpc::Raft)
            .ok()?;
        let response = endpoint
            .vote(group, VoteRound::Vote, crate::bootstrap_probe_vote())
            .await
            .ok()?;
        caller.answer(node_id, receiver).ok()?;
        Some(crate::PeerGroupLog::from_vote_response(&response))
    }

    /// A control command `caller` forwards to the meta leader `node_id`,
    /// through the production registry of the process it reaches
    /// ([`forward_control_in_process`]), fenced as a forwarded `GroupWrite`
    /// is ([`forward_control_fenced`]). A node that is not registered is a
    /// leader that cannot be reached.
    pub async fn write_meta(
        &self,
        caller: &InProcessCaller,
        node_id: u64,
        command: ursula_control::ControlCommand,
    ) -> Result<ursula_control::ControlResponse, crate::meta::MetaForwardError> {
        let Ok((_, endpoint)) = self.reached(caller, node_id) else {
            return Err(crate::meta::MetaForwardError::leader_unreachable());
        };
        forward_control_fenced(caller, node_id, &endpoint, command).await
    }

    /// The `accept-unsynced-loss` admin route on `node_id`, through the
    /// node's production registry: the replica takes the recovery plan.
    pub async fn accept_recovery_plan(
        &self,
        node_id: u64,
        plan: &ursula_proto::admin::RecoveryPlanRequest,
        restart: &mut dyn crate::ReplicaRestart,
    ) -> Result<ursula_proto::admin::RecoveryPlanReport, crate::RecoveryGateError> {
        let (group, endpoint) =
            self.endpoint(node_id)
                .ok_or(crate::RecoveryGateError::NotRegistered {
                    group: crate::RaftTarget::Data(ursula_shard::RaftGroupId(0)),
                })?;
        endpoint.accept_recovery_plan(group, plan, restart).await
    }

    /// Production inbound vote dispatch, also used by simulated recovery probes.
    pub async fn vote(
        &self,
        node_id: u64,
        request: crate::UrsulaVoteRequest,
    ) -> Result<crate::UrsulaVoteResponse, ursula_runtime::GroupEngineError> {
        let (group, endpoint) =
            self.endpoint(node_id)
                .ok_or(ursula_runtime::GroupEngineError::Infra(
                    ursula_runtime::GroupInfraError::OwnerStopped,
                ))?;
        endpoint.vote(group, VoteRound::Vote, request).await
    }

    pub fn rejoin(&self, node_id: u64) -> Option<Arc<GroupRejoin>> {
        let (group, endpoint) = self.endpoint(node_id)?;
        endpoint.rejoin(group)
    }
}

/// The meta plane delivers through each node's production registry, to the
/// meta replica it publishes when the RPC arrives ([`ActiveMeta`]), as the
/// gRPC service routes the meta plane's RPCs. A node whose registry
/// publishes no meta replica answers as an engine that stopped. A full
/// snapshot goes through [`ActiveMeta::install_full_snapshot`], which
/// refuses a pointer that is not inline before OpenRaft sees it.
///
/// The registry holds no meta Raft by node, since a meta replica restarts
/// under its node's registry for a recovery plan. So the network delivers
/// no meta leadership transfer and records no meta conflict below a matched
/// index: nothing in a simulation transfers meta's leadership.
///
/// [`ActiveMeta`]: crate::meta::replica::ActiveMeta
/// [`ActiveMeta::install_full_snapshot`]: crate::meta::replica::ActiveMeta::install_full_snapshot
impl InProcessEndpoint for crate::meta::MetaStateMachine {
    type Endpoint = crate::RaftGroupHandleRegistry;

    fn gate(registry: &Self::Endpoint) -> Option<RecoveryGateStatus> {
        registry
            .meta()?
            .core
            .recovery
            .as_ref()
            .map(|gate| gate.status())
    }

    fn append_entries(
        registry: &Self::Endpoint,
        rpc: AppendEntriesRequest<UrsulaRaftTypeConfig>,
    ) -> impl Future<
        Output = Result<AppendResult<UrsulaRaftTypeConfig>, ursula_runtime::GroupEngineError>,
    > + Send {
        let meta = registry.meta();
        async move {
            match meta {
                Some(meta) => meta.append_entries(rpc).await,
                None => Err(no_meta_replica()),
            }
        }
    }

    fn vote(
        registry: &Self::Endpoint,
        round: VoteRound,
        rpc: VoteRequest<UrsulaRaftTypeConfig>,
    ) -> impl Future<
        Output = Result<
            (
                VoteResponse<UrsulaRaftTypeConfig>,
                Option<RecoveryGateStatus>,
            ),
            ursula_runtime::GroupEngineError,
        >,
    > + Send {
        let meta = registry.meta();
        async move {
            match meta {
                Some(meta) => meta.observed_vote(round, rpc).await,
                None => Err(no_meta_replica()),
            }
        }
    }

    fn install_full_snapshot(
        registry: &Self::Endpoint,
        vote: VoteOf<UrsulaRaftTypeConfig>,
        snapshot: UrsulaSnapshot,
    ) -> impl Future<Output = Result<SnapshotResponse<UrsulaRaftTypeConfig>, SnapshotInstallError>> + Send
    {
        let meta = registry.meta();
        async move {
            match meta {
                Some(meta) => meta.install_full_snapshot(vote, snapshot).await,
                None => Err(SnapshotInstallError::Group(no_meta_replica())),
            }
        }
    }

    /// The node's one peer cluster, fence and table, which its data plane
    /// shares.
    fn peer_cluster(registry: &Self::Endpoint) -> crate::PeerCluster {
        registry.peer_cluster().clone()
    }

    fn validate_incoming_transfer(
        _registry: &Self::Endpoint,
        _target: u64,
        _request: &TransferLeaderRequest<UrsulaRaftTypeConfig>,
    ) -> Result<(), crate::IncomingTransferError> {
        // Never asked: the registry holds no meta Raft to transfer to.
        Ok(())
    }
}

/// The refusal of a node whose registry publishes no meta replica.
fn no_meta_replica() -> ursula_runtime::GroupEngineError {
    ursula_runtime::GroupEngineError::Infra(ursula_runtime::GroupInfraError::OwnerStopped)
}

/// The meta plane's in-process registry: each node's production registry.
pub type InProcessMetaRegistry = InProcessRegistry<crate::meta::MetaStateMachine>;

impl crate::meta::liveness::WalDiskSheds for InProcessMetaRegistry {
    fn shedding(&self) -> crate::meta::liveness::Shedding<'_> {
        let shedding = self.wal_disk_shedding();
        Box::pin(std::future::ready(shedding))
    }
}

/// The meta plane's in-process network factory.
pub type InProcessMetaNetworkFactory = InProcessNetworkFactory<crate::meta::MetaStateMachine>;

impl InProcessRegistry<crate::meta::MetaStateMachine> {
    /// Makes `registry`, node `node_id`'s production registry, the one the
    /// meta plane's RPCs to the node go through.
    pub fn register(&self, node_id: u64, registry: &crate::RaftGroupHandleRegistry) {
        self.endpoints
            .lock()
            .expect("endpoint registry")
            .insert(node_id, registry.clone());
    }

    /// Every registered node's WAL-disk state, `true` when its registry
    /// sheds leadership for WAL disk pressure: the simulation's source of
    /// the meta leader's liveness ([`crate::meta::liveness::WalDiskSheds`]).
    fn wal_disk_shedding(&self) -> BTreeMap<ursula_proto::placement::NodeId, bool> {
        self.endpoints
            .lock()
            .expect("endpoint registry")
            .iter()
            .map(|(node_id, registry)| {
                let sheds = registry
                    .leadership_shed_state()
                    .contains(crate::LeadershipShedState::WAL_DISK_PRESSURE);
                (ursula_proto::placement::NodeId::new(*node_id), sheds)
            })
            .collect()
    }

    /// The genesis probe RPC of `caller` on `node_id`
    /// ([`genesis_probe_in_process`]), fenced as the barrier is.
    pub async fn genesis_probe(
        &self,
        caller: &InProcessCaller,
        node_id: u64,
        probe: crate::meta::genesis::GenesisProbe,
    ) -> Option<crate::PeerGroupLog> {
        let endpoint = self.reached(caller, node_id).ok()?;
        genesis_probe_fenced(caller, node_id, &endpoint, probe).await
    }

    /// The bootstrap probe vote of `caller` on `node_id`'s meta replica,
    /// screened by its gate and fenced as the barrier is: no answer from a
    /// node that runs none.
    pub async fn probe(
        &self,
        caller: &InProcessCaller,
        node_id: u64,
    ) -> Option<crate::PeerGroupLog> {
        let endpoint = self.reached(caller, node_id).ok()?;
        let meta = endpoint.meta()?;
        let receiver = endpoint.peer_cluster();
        caller
            .request(node_id, receiver, crate::incarnation::Rpc::Raft)
            .ok()?;
        let response = meta
            .vote(VoteRound::Vote, crate::bootstrap_probe_vote())
            .await
            .ok()?;
        caller.answer(node_id, receiver).ok()?;
        Some(crate::PeerGroupLog::from_vote_response(&response))
    }

    /// The meta barrier RPC's server side on `node_id`: a node that runs no
    /// meta replica confirms none.
    pub async fn confirm_recovery_barrier(
        &self,
        node_id: u64,
    ) -> Result<crate::BarrierAnswer, crate::QuorumProofError> {
        let not_registered = crate::QuorumProofError::NotRegistered {
            group: crate::meta::state_machine::META_GROUP,
        };
        let meta = self
            .endpoint(node_id)
            .and_then(|registry| registry.meta())
            .ok_or(not_registered)?;
        meta.confirm_recovery_barrier().await
    }

    /// The meta barrier `leader` answers `caller` on the in-process seam,
    /// fenced and checked as a data barrier is
    /// ([`InProcessRaftRegistry::barrier`]).
    pub async fn barrier(
        &self,
        caller: &InProcessCaller,
        leader: u64,
    ) -> Result<crate::BarrierAnswer, InProcessBarrierError> {
        let endpoint = self.reached(caller, leader)?;
        let receiver = endpoint.peer_cluster();
        caller.request(leader, receiver, crate::incarnation::Rpc::Raft)?;
        let target = crate::RaftTarget::Meta;
        let answer = confirm_barrier_on(&endpoint, target).await?;
        caller.answer(leader, receiver)?;
        Ok(answer.accept(leader, target, target.into())?)
    }

    /// A control command `caller` forwards to the meta leader `node_id`
    /// ([`forward_control_fenced`]). A node that is not registered is a
    /// leader that cannot be reached.
    pub async fn write_meta(
        &self,
        caller: &InProcessCaller,
        node_id: u64,
        command: ursula_control::ControlCommand,
    ) -> Result<ursula_control::ControlResponse, crate::meta::MetaForwardError> {
        let Ok(endpoint) = self.reached(caller, node_id) else {
            return Err(crate::meta::MetaForwardError::leader_unreachable());
        };
        forward_control_fenced(caller, node_id, &endpoint, command).await
    }
}

/// The barrier RPC's server side on the node whose production registry is
/// `registry`, for `target`: a leader whose history is pending confirms
/// none, and a node that runs no meta replica confirms no meta barrier.
async fn confirm_barrier_on(
    registry: &crate::RaftGroupHandleRegistry,
    target: crate::RaftTarget,
) -> Result<crate::BarrierAnswer, crate::QuorumProofError> {
    match target {
        crate::RaftTarget::Data(group) => registry.confirm_recovery_barrier(group).await,
        crate::RaftTarget::Meta => match registry.meta() {
            Some(meta) => meta.confirm_recovery_barrier().await,
            None => Err(crate::QuorumProofError::NotRegistered {
                group: crate::meta::state_machine::META_GROUP,
            }),
        },
    }
}

/// The genesis probe of `caller` on node `node_id`, whose reached process's
/// registry is `registry`: the request's fence (a Raft RPC), the answer
/// ([`genesis_probe_in_process`]), then the answer's fence. A lost call is
/// no answer, as over gRPC.
async fn genesis_probe_fenced(
    caller: &InProcessCaller,
    node_id: u64,
    registry: &crate::RaftGroupHandleRegistry,
    probe: crate::meta::genesis::GenesisProbe,
) -> Option<crate::PeerGroupLog> {
    let receiver = registry.peer_cluster();
    caller
        .request(node_id, receiver, crate::incarnation::Rpc::Raft)
        .ok()?;
    let answer = genesis_probe_in_process(registry, probe).await;
    caller.answer(node_id, receiver).ok()?;
    answer
}

/// A control command `caller` forwards to the meta leader `leader`, whose
/// reached process's registry is `registry`, fenced as the gRPC sender
/// fences a forwarded `GroupWrite` (design 2.8 of the identity fence): the
/// leader never refuses a forward for its sender, a refusal before the
/// handler is not applied, and an answer discarded after the handler may
/// have run may have applied.
async fn forward_control_fenced(
    caller: &InProcessCaller,
    leader: u64,
    registry: &crate::RaftGroupHandleRegistry,
    command: ursula_control::ControlCommand,
) -> Result<ursula_control::ControlResponse, crate::meta::MetaForwardError> {
    let rpc = ursula_runtime::ForwardedRpc::GroupWrite;
    let address = || format!("in-process node {leader}");
    let receiver = registry.peer_cluster();
    match caller.request(leader, receiver, crate::incarnation::Rpc::Forward) {
        Ok(()) => {}
        Err(InProcessCallLost::Fence {
            loss: FenceLoss::SenderFenced,
            ..
        }) => {
            return Err(crate::meta::MetaForwardError::Transport(
                crate::forward::ForwardError::Fenced { rpc },
            ));
        }
        Err(InProcessCallLost::Fence {
            loss: FenceLoss::Refused(crate::PeerClusterError::Fence { refusal, .. }),
            ..
        }) => {
            return Err(crate::meta::MetaForwardError::Transport(
                crate::forward::ForwardError::OtherIncarnation {
                    rpc,
                    address: address(),
                    refusal,
                },
            ));
        }
        Err(_lost) => return Err(crate::meta::MetaForwardError::leader_unreachable()),
    }
    let answered = forward_control_in_process(
        registry,
        leader,
        command,
        ursula_proto::placement::NodeId::new(caller.node),
    )
    .await;
    match caller.answer(leader, receiver) {
        Ok(()) => answered,
        Err(InProcessCallLost::Fence {
            loss: FenceLoss::Discarded(discarded),
            ..
        }) => Err(crate::meta::MetaForwardError::Transport(
            crate::forward::ForwardError::Discarded {
                rpc,
                address: address(),
                discarded,
            },
        )),
        // The leader fenced itself while it answered: its answer never
        // left, after its handler may have run.
        Err(_lost) => Err(crate::meta::MetaForwardError::Transport(
            crate::forward::ForwardError::Discarded {
                rpc,
                address: address(),
                discarded: crate::incarnation::Discarded::Fenced,
            },
        )),
    }
}

/// The genesis probe as the node whose production registry is `registry`
/// answers it, and as the gRPC sender reads the answer: no answer from a
/// node that runs no meta replica or whose replica refuses the probe vote.
pub(crate) async fn genesis_probe_in_process(
    registry: &crate::RaftGroupHandleRegistry,
    probe: crate::meta::genesis::GenesisProbe,
) -> Option<crate::PeerGroupLog> {
    let meta = registry.meta()?;
    meta.answer_genesis_probe(probe)
        .await
        .ok()
        .map(crate::PeerGroupLog::from)
}

/// A control command `sender` forwards to the meta leader `leader`, whose
/// production registry is `registry`, answered through the same forwarded
/// write as `GroupWrite` ([`crate::meta::replica::ActiveMeta`]) and
/// classified as the gRPC sender classifies the same answer: the guard's
/// refusal of a `RegisterNode` naming another node, and the refusal of a
/// node that runs no meta replica, are the leader's refusals of the request
/// ([`crate::meta::MetaForwardError::refused_in_process`]).
pub(crate) async fn forward_control_in_process(
    registry: &crate::RaftGroupHandleRegistry,
    leader: u64,
    command: ursula_control::ControlCommand,
    sender: ursula_proto::placement::NodeId,
) -> Result<ursula_control::ControlResponse, crate::meta::MetaForwardError> {
    let refused = |status| crate::meta::MetaForwardError::refused_in_process(leader, status);
    let meta = registry
        .meta()
        .ok_or_else(|| refused(crate::grpc::no_meta_replica("GroupWrite").into()))?;
    let answers = meta
        .write_forwarded(
            vec![crate::RaftCommand::Meta(crate::meta::MetaCommand::Control(
                command,
            ))],
            sender,
        )
        .await
        .map_err(refused)?;
    crate::forward::single_control_answer(answers).map_err(crate::meta::MetaForwardError::Leader)
}

/// The in-process network factory of one plane.
pub struct InProcessNetworkFactory<SM: InProcessEndpoint> {
    registry: InProcessRegistry<SM>,
    source: Option<u64>,
    sender: Option<InProcessSender<SM>>,
    policy: InProcessRaftNetworkPolicy,
}

/// The data plane's in-process network factory.
pub type InProcessRaftNetworkFactory = InProcessNetworkFactory<RaftGroupStateMachine>;

impl<SM: InProcessEndpoint> Clone for InProcessNetworkFactory<SM> {
    fn clone(&self) -> Self {
        Self {
            registry: self.registry.clone(),
            source: self.source,
            sender: self.sender.clone(),
            policy: self.policy.clone(),
        }
    }
}

impl<SM: InProcessEndpoint> Debug for InProcessNetworkFactory<SM> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InProcessNetworkFactory")
            .field("source", &self.source)
            .finish_non_exhaustive()
    }
}

impl<SM: InProcessEndpoint> InProcessNetworkFactory<SM> {
    pub fn new(registry: InProcessRegistry<SM>) -> Self {
        Self {
            registry,
            source: None,
            sender: None,
            policy: InProcessRaftNetworkPolicy::default(),
        }
    }

    pub fn with_source(mut self, source: u64) -> Self {
        self.source = Some(source);
        self
    }

    /// Sends as the process the simulation tags `process`, whose RPCs carry
    /// the fence and incarnation of `endpoint`, what that process registers
    /// to answer RPCs, and follow its routes
    /// ([`InProcessRegistry::pin_route`]). Without it a network sends as the
    /// process its source node registered last.
    pub fn with_process(mut self, process: u64, endpoint: SM::Endpoint) -> Self {
        self.sender = Some(InProcessSender { process, endpoint });
        self
    }

    pub fn with_policy(mut self, policy: InProcessRaftNetworkPolicy) -> Self {
        self.policy = policy;
        self
    }
}

impl<SM: InProcessEndpoint> RaftNetworkFactory<UrsulaRaftTypeConfig>
    for InProcessNetworkFactory<SM>
{
    type Network = InProcessNetwork<SM>;

    async fn new_client(&mut self, target: u64, _node: &EmptyNode) -> Self::Network {
        InProcessNetwork {
            source: self.source,
            sender: self.sender.clone(),
            target,
            registry: self.registry.clone(),
            policy: self.policy.clone(),
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum InProcessRaftRpcKind {
    AppendEntries,
    Vote,
    PreVote,
    FullSnapshot,
    TransferLeader,
}

impl From<VoteRound> for InProcessRaftRpcKind {
    fn from(round: VoteRound) -> Self {
        match round {
            VoteRound::Vote => Self::Vote,
            VoteRound::PreVote => Self::PreVote,
        }
    }
}

#[derive(Debug, Clone)]
pub enum InProcessRaftNetworkPolicyEvent {
    SetDelay(Option<Duration>),
    /// [`InProcessRaftNetworkPolicy::partition_one_way`].
    PartitionOneWay {
        source: u64,
        target: u64,
    },
    PartitionBidirectional {
        a: u64,
        b: u64,
    },
    /// [`InProcessRaftNetworkPolicy::heal_one_way`].
    HealOneWay {
        source: u64,
        target: u64,
    },
    HealBidirectional {
        a: u64,
        b: u64,
    },
    Clear,
}

#[derive(Debug, Clone)]
pub enum InProcessRaftNetworkEvent {
    PolicyChanged {
        action: InProcessRaftNetworkPolicyEvent,
    },
    RpcDecision {
        source: Option<u64>,
        target: u64,
        kind: InProcessRaftRpcKind,
        delay: Option<Duration>,
        partitioned: bool,
    },
    RpcDelivered {
        source: Option<u64>,
        target: u64,
        kind: InProcessRaftRpcKind,
    },
    RpcMissingTarget {
        source: Option<u64>,
        target: u64,
        kind: InProcessRaftRpcKind,
    },
    /// The target answered a vote request; `granted` when it accepted and
    /// saved the candidate's vote. `target_gate` is the target's recovery
    /// vote gate when the owner screens the request, if it has one.
    VoteAnswered {
        source: Option<u64>,
        target: u64,
        granted: bool,
        target_gate: Option<RecoveryGateStatus>,
    },
    /// The target answered `Conflict` to an append whose previous entry is
    /// at or below the index the sender's leadership saw it match: the
    /// target lost entries it had acknowledged. `target_gate` is the
    /// target's recovery gate when the request reached it. Only a replica
    /// whose gate is closed may lose acknowledged entries, so a simulation
    /// fails on one whose gate was `Open`.
    ConflictBelowMatching {
        source: Option<u64>,
        target: u64,
        conflict_index: u64,
        matched_index: u64,
        target_gate: Option<RecoveryGateStatus>,
    },
    /// A full snapshot reached its target, which reads the object `key`
    /// names, if its pointer names one, while the RPC runs. The sender
    /// holds that object until [`Self::FullSnapshotEnded`] (#687).
    FullSnapshotStarted {
        source: Option<u64>,
        target: u64,
        key: Option<String>,
    },
    /// The full snapshot of the matching [`Self::FullSnapshotStarted`]
    /// returned or was cancelled. It is sent before the sender's hold on
    /// the object drops.
    FullSnapshotEnded {
        source: Option<u64>,
        target: u64,
        key: Option<String>,
    },
    /// A sender with a process incarnation of its own counted an answer of
    /// the target's process `responder`: its stamp passed the sender's
    /// table. A `promise` grants a vote or installs a snapshot, what a
    /// predecessor wait holds. An acknowledgement of entries is none, since
    /// a successor acknowledges during its wait, and recovery answers
    /// (barriers, probes, forwards) are none either.
    AnswerAccepted {
        source: Option<u64>,
        target: u64,
        responder: ursula_proto::placement::ProcessIncarnation,
        promise: bool,
    },
}

/// Sends [`InProcessRaftNetworkEvent::FullSnapshotEnded`] when the RPC of a
/// full snapshot returns or is cancelled.
struct FullSnapshotWindow {
    policy: InProcessRaftNetworkPolicy,
    source: Option<u64>,
    target: u64,
    key: Option<String>,
}

impl Drop for FullSnapshotWindow {
    fn drop(&mut self) {
        self.policy
            .notify(InProcessRaftNetworkEvent::FullSnapshotEnded {
                source: self.source,
                target: self.target,
                key: self.key.take(),
            });
    }
}

/// The object key the encoded pointer of a full snapshot names, if it
/// names one.
fn sent_object_key(pointer_bytes: &[u8]) -> Option<String> {
    match ursula_runtime::SnapshotPointer::decode(pointer_bytes)
        .ok()?
        .location
    {
        ursula_runtime::SnapshotLocation::S3 { key, .. } => Some(key),
        ursula_runtime::SnapshotLocation::Inline { .. }
        | ursula_runtime::SnapshotLocation::Local { .. } => None,
    }
}

type InProcessRaftNetworkObserver = Arc<dyn Fn(InProcessRaftNetworkEvent) + Send + Sync>;

#[derive(Clone, Default)]
pub struct InProcessRaftNetworkPolicy {
    inner: Arc<Mutex<InProcessRaftNetworkPolicyState>>,
    observer: Arc<Mutex<Option<InProcessRaftNetworkObserver>>>,
}

#[derive(Debug, Default)]
struct InProcessRaftNetworkPolicyState {
    delay: Option<Duration>,
    partitions: BTreeSet<(u64, u64)>,
    /// How long appends that carry entries take from one node to another
    /// ([`InProcessRaftNetworkPolicy::set_entries_delay`]).
    entries_delays: BTreeMap<(u64, u64), Duration>,
    /// Targets whose `Conflict` answers the sender gets as unreachable
    /// ([`InProcessRaftNetworkPolicy::hide_conflicts`]).
    hidden_conflicts: BTreeSet<u64>,
}

impl Debug for InProcessRaftNetworkPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InProcessRaftNetworkPolicy")
            .finish_non_exhaustive()
    }
}

impl InProcessRaftNetworkPolicy {
    pub fn set_observer(
        &self,
        observer: impl Fn(InProcessRaftNetworkEvent) + Send + Sync + 'static,
    ) {
        *self
            .observer
            .lock()
            .expect("in-process raft network observer mutex") = Some(Arc::new(observer));
    }

    pub fn set_delay(&self, delay: Option<Duration>) {
        self.inner
            .lock()
            .expect("in-process raft network policy mutex")
            .delay = delay;
        self.notify_policy_changed(InProcessRaftNetworkPolicyEvent::SetDelay(delay));
    }

    /// Holds every append that carries entries from `source` to `target`
    /// for `delay`, or no longer with `None`. Heartbeats carry none and pass
    /// at once, so `target` keeps its leader while its log falls behind, and
    /// a leader's request to it stays in flight for `delay`.
    pub fn set_entries_delay(&self, source: u64, target: u64, delay: Option<Duration>) {
        let mut inner = self
            .inner
            .lock()
            .expect("in-process raft network policy mutex");
        match delay {
            Some(delay) => {
                inner.entries_delays.insert((source, target), delay);
            }
            None => {
                inner.entries_delays.remove(&(source, target));
            }
        }
    }

    /// Answers every `Conflict` that `target` delivers as an unreachable
    /// target, or no longer with `false`, as a network that hides a
    /// follower's conflicts from its leader would. OpenRaft counts a
    /// conflict as the follower's acknowledgement of the leader, and an
    /// error as none, so a negative control shows what hiding them costs.
    pub fn hide_conflicts(&self, target: u64, hide: bool) {
        let mut inner = self
            .inner
            .lock()
            .expect("in-process raft network policy mutex");
        if hide {
            inner.hidden_conflicts.insert(target);
        } else {
            inner.hidden_conflicts.remove(&target);
        }
    }

    fn hides_conflicts(&self, target: u64) -> bool {
        self.inner
            .lock()
            .expect("in-process raft network policy mutex")
            .hidden_conflicts
            .contains(&target)
    }

    /// How long an append that carries entries takes from `source` to
    /// `target`.
    fn entries_delay(&self, source: Option<u64>, target: u64) -> Option<Duration> {
        let source = source?;
        self.inner
            .lock()
            .expect("in-process raft network policy mutex")
            .entries_delays
            .get(&(source, target))
            .copied()
    }

    pub fn partition_bidirectional(&self, a: u64, b: u64) {
        let mut inner = self
            .inner
            .lock()
            .expect("in-process raft network policy mutex");
        inner.partitions.insert((a, b));
        inner.partitions.insert((b, a));
        self.notify_policy_changed(InProcessRaftNetworkPolicyEvent::PartitionBidirectional {
            a,
            b,
        });
    }

    /// Fails every RPC that `source` sends to `target`, its answer
    /// included, while `target`'s RPCs to `source` still pass. A leader
    /// whose peers' RPCs to it fail still reaches them, and hears of a
    /// newer term only through the answer to an RPC it sends itself.
    /// Only the Raft RPCs ask by direction: the calls
    /// that ask [`Self::partitioned`], such as the recovery-gate barrier,
    /// bootstrap probes and meta calls, find the pair cut both ways.
    pub fn partition_one_way(&self, source: u64, target: u64) {
        let mut inner = self
            .inner
            .lock()
            .expect("in-process raft network policy mutex");
        inner.partitions.insert((source, target));
        self.notify_policy_changed(InProcessRaftNetworkPolicyEvent::PartitionOneWay {
            source,
            target,
        });
    }

    /// Lets `source`'s RPCs to `target` pass again.
    pub fn heal_one_way(&self, source: u64, target: u64) {
        let mut inner = self
            .inner
            .lock()
            .expect("in-process raft network policy mutex");
        inner.partitions.remove(&(source, target));
        self.notify_policy_changed(InProcessRaftNetworkPolicyEvent::HealOneWay { source, target });
    }

    pub fn heal_bidirectional(&self, a: u64, b: u64) {
        let mut inner = self
            .inner
            .lock()
            .expect("in-process raft network policy mutex");
        inner.partitions.remove(&(a, b));
        inner.partitions.remove(&(b, a));
        self.notify_policy_changed(InProcessRaftNetworkPolicyEvent::HealBidirectional { a, b });
    }

    pub fn clear(&self) {
        let mut inner = self
            .inner
            .lock()
            .expect("in-process raft network policy mutex");
        inner.delay = None;
        inner.partitions.clear();
        inner.entries_delays.clear();
        inner.hidden_conflicts.clear();
        self.notify_policy_changed(InProcessRaftNetworkPolicyEvent::Clear);
    }

    /// Whether `source` and `target` are cut off from each other in either
    /// direction. Calls that reach a peer outside the Raft network, such as
    /// the recovery gate's barrier and bootstrap probes, ask it so a
    /// partition stops them too.
    pub fn partitioned(&self, source: u64, target: u64) -> bool {
        let inner = self
            .inner
            .lock()
            .expect("in-process raft network policy mutex");
        inner.partitions.contains(&(source, target)) || inner.partitions.contains(&(target, source))
    }

    fn decision(
        &self,
        source: Option<u64>,
        target: u64,
        kind: InProcessRaftRpcKind,
    ) -> InProcessRaftNetworkDecision {
        let inner = self
            .inner
            .lock()
            .expect("in-process raft network policy mutex");
        let partitioned = source.is_some_and(|source| inner.partitions.contains(&(source, target)));
        InProcessRaftNetworkDecision {
            source,
            target,
            kind,
            delay: inner.delay,
            partitioned,
        }
    }

    fn notify(&self, event: InProcessRaftNetworkEvent) {
        let observer = self
            .observer
            .lock()
            .expect("in-process raft network observer mutex")
            .clone();
        if let Some(observer) = observer {
            observer(event);
        }
    }

    fn notify_policy_changed(&self, action: InProcessRaftNetworkPolicyEvent) {
        self.notify(InProcessRaftNetworkEvent::PolicyChanged { action });
    }
}

#[derive(Debug, Clone)]
pub struct InProcessRaftFaultScript {
    seed: u64,
    steps: Vec<InProcessRaftFaultStep>,
}

impl InProcessRaftFaultScript {
    pub fn new(seed: u64) -> Self {
        Self {
            seed,
            steps: Vec::new(),
        }
    }

    pub fn seed(&self) -> u64 {
        self.seed
    }

    pub fn push(&mut self, phase: impl Into<String>, action: InProcessRaftFaultAction) {
        self.steps.push(InProcessRaftFaultStep {
            phase: phase.into(),
            action,
        });
    }

    pub fn apply_phase(&self, phase: &str, policy: &InProcessRaftNetworkPolicy) {
        for step in &self.steps {
            if step.phase == phase {
                step.action.apply(policy);
            }
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct InProcessRaftFaultStep {
    pub phase: String,
    pub action: InProcessRaftFaultAction,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum InProcessRaftFaultAction {
    SetDelay(Option<Duration>),
    PartitionBidirectional { a: u64, b: u64 },
    HealBidirectional { a: u64, b: u64 },
    Clear,
}

impl InProcessRaftFaultAction {
    fn apply(self, policy: &InProcessRaftNetworkPolicy) {
        match self {
            Self::SetDelay(delay) => policy.set_delay(delay),
            Self::PartitionBidirectional { a, b } => policy.partition_bidirectional(a, b),
            Self::HealBidirectional { a, b } => policy.heal_bidirectional(a, b),
            Self::Clear => policy.clear(),
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct InProcessRaftNetworkDecision {
    source: Option<u64>,
    target: u64,
    kind: InProcessRaftRpcKind,
    delay: Option<Duration>,
    partitioned: bool,
}

impl InProcessRaftNetworkDecision {
    fn partition_error(&self) -> String {
        format!(
            "in-process raft {:?} from {} to {} is partitioned",
            self.kind,
            self.source
                .map(|source| source.to_string())
                .unwrap_or_else(|| "unknown".to_owned()),
            self.target
        )
    }
}

/// The in-process network of one plane, from one source to one target.
pub struct InProcessNetwork<SM: InProcessEndpoint> {
    source: Option<u64>,
    sender: Option<InProcessSender<SM>>,
    target: u64,
    registry: InProcessRegistry<SM>,
    policy: InProcessRaftNetworkPolicy,
}

/// The data plane's in-process network.
pub type InProcessRaftNetwork = InProcessNetwork<RaftGroupStateMachine>;

impl<SM: InProcessEndpoint> Clone for InProcessNetwork<SM> {
    fn clone(&self) -> Self {
        Self {
            source: self.source,
            sender: self.sender.clone(),
            target: self.target,
            registry: self.registry.clone(),
            policy: self.policy.clone(),
        }
    }
}

impl<SM: InProcessEndpoint> Debug for InProcessNetwork<SM> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InProcessNetwork")
            .field("source", &self.source)
            .field("target", &self.target)
            .finish_non_exhaustive()
    }
}

impl<SM: InProcessEndpoint> InProcessNetwork<SM> {
    fn missing_target_error(&self) -> Unreachable<UrsulaRaftTypeConfig> {
        Unreachable::from_string(format!(
            "in-process raft node {} is not registered",
            self.target
        ))
    }

    /// The index the sender's leadership under `leader` saw the target
    /// match, if it did.
    fn matched_by_sender(&self, leader: &VoteOf<UrsulaRaftTypeConfig>) -> Option<u64> {
        let raft = self.registry.get(self.source?)?;
        let metrics = raft.metrics();
        let metrics = metrics.borrow_watched();
        if &metrics.vote != leader {
            return None;
        }
        metrics
            .replication
            .as_ref()?
            .get(&self.target)?
            .as_ref()
            .map(|log_id| log_id.index)
    }

    async fn before_rpc(
        &self,
        kind: InProcessRaftRpcKind,
    ) -> Result<(), Unreachable<UrsulaRaftTypeConfig>> {
        let decision = self.policy.decision(self.source, self.target, kind);
        self.policy.notify(InProcessRaftNetworkEvent::RpcDecision {
            source: decision.source,
            target: decision.target,
            kind: decision.kind,
            delay: decision.delay,
            partitioned: decision.partitioned,
        });
        if decision.partitioned {
            return Err(Unreachable::from_string(decision.partition_error()));
        }
        if let Some(delay) = decision.delay {
            sleep_in_process_raft_network(delay).await;
        }
        Ok(())
    }

    async fn before_streaming_rpc<F>(
        &self,
        kind: InProcessRaftRpcKind,
        cancel: std::pin::Pin<&mut F>,
    ) -> Result<(), StreamingError<UrsulaRaftTypeConfig>>
    where
        F: Future<Output = ReplicationClosed> + OptionalSend,
    {
        let decision = self.policy.decision(self.source, self.target, kind);
        self.policy.notify(InProcessRaftNetworkEvent::RpcDecision {
            source: decision.source,
            target: decision.target,
            kind: decision.kind,
            delay: decision.delay,
            partitioned: decision.partitioned,
        });
        if decision.partitioned {
            return Err(StreamingError::Unreachable(Unreachable::from_string(
                decision.partition_error(),
            )));
        }
        if let Some(delay) = decision.delay {
            let sleep = sleep_in_process_raft_network(delay);
            futures_util::pin_mut!(sleep);
            match futures_util::future::select(sleep, cancel).await {
                futures_util::future::Either::Left((_done, _cancel)) => {}
                futures_util::future::Either::Right((closed, _sleep)) => {
                    return Err(StreamingError::Closed(closed));
                }
            }
        }
        Ok(())
    }
}

impl<SM: InProcessEndpoint> InProcessNetwork<SM> {
    fn sender(&self) -> Option<crate::PeerCluster> {
        match &self.sender {
            Some(sender) => Some(SM::peer_cluster(&sender.endpoint)),
            None => self
                .source
                .and_then(|source| self.registry.endpoint(source))
                .map(|endpoint| SM::peer_cluster(&endpoint)),
        }
    }

    /// The sending process's route to the target, if the simulation set one.
    fn route(&self) -> Option<Route<SM>> {
        let sender = self.sender.as_ref()?;
        self.registry.route(sender.process, self.target)
    }

    /// The target's process this RPC goes to: the one its route pins, else
    /// the one the target registered last. A cut route loses the RPC.
    fn target_endpoint(&self) -> Result<Option<SM::Endpoint>, Unreachable<UrsulaRaftTypeConfig>> {
        match self.route() {
            Some(Route::To { endpoint, .. }) => Ok(Some(endpoint)),
            Some(Route::Cut) => Err(self.lost("its route is cut")),
            None => Ok(self.registry.endpoint(self.target)),
        }
    }

    /// The target's Raft this RPC goes to, routed as [`Self::target_endpoint`].
    fn target_raft(
        &self,
    ) -> Result<Option<Raft<UrsulaRaftTypeConfig, SM>>, Unreachable<UrsulaRaftTypeConfig>> {
        match self.route() {
            Some(Route::To { raft, .. }) => Ok(raft),
            Some(Route::Cut) => Err(self.lost("its route is cut")),
            None => Ok(self.registry.get(self.target)),
        }
    }

    fn lost(&self, why: impl std::fmt::Display) -> Unreachable<UrsulaRaftTypeConfig> {
        Unreachable::from_string(format!(
            "in-process raft: an RPC to node {} is lost: {why}",
            self.target
        ))
    }

    /// The process fence of a request ([`fence_request`]). A refused
    /// request is lost, as to an unreachable peer.
    fn deliver(
        &self,
        target: Option<&SM::Endpoint>,
    ) -> Result<(), Unreachable<UrsulaRaftTypeConfig>> {
        let sender = self.sender();
        let receiver = target.map(SM::peer_cluster);
        fence_request(
            self.source,
            sender.as_ref(),
            self.target,
            receiver.as_ref(),
            crate::incarnation::Rpc::Raft,
        )
        .map_err(|loss| self.lost(loss))
    }

    /// The process fence of an answer ([`fence_answer`]). A discarded
    /// answer is lost. An accepted one is reported to the policy's observer
    /// ([`InProcessRaftNetworkEvent::AnswerAccepted`]), as a `promise` when
    /// it grants a vote or installs a snapshot.
    fn answer(
        &self,
        target: Option<&SM::Endpoint>,
        promise: bool,
    ) -> Result<(), Unreachable<UrsulaRaftTypeConfig>> {
        let receiver = target.map(SM::peer_cluster);
        let responder = fence_answer(self.sender().as_ref(), self.target, receiver.as_ref())
            .map_err(|loss| self.lost(loss))?;
        if let Some(responder) = responder {
            self.policy
                .notify(InProcessRaftNetworkEvent::AnswerAccepted {
                    source: self.source,
                    target: self.target,
                    responder,
                    promise,
                });
        }
        Ok(())
    }

    /// Delivers a vote or a pre-vote (`round`) through the target's
    /// production entry point, as the gRPC plane delivers both. Only a
    /// real vote's grant saves anything, so only its answer is a promise
    /// and an [`InProcessRaftNetworkEvent::VoteAnswered`].
    async fn deliver_vote(
        &self,
        round: VoteRound,
        rpc: VoteRequest<UrsulaRaftTypeConfig>,
    ) -> Result<VoteResponse<UrsulaRaftTypeConfig>, RPCError<UrsulaRaftTypeConfig>> {
        let kind = InProcessRaftRpcKind::from(round);
        self.before_rpc(kind).await.map_err(RPCError::Unreachable)?;
        let target = self
            .target_endpoint()
            .map_err(RPCError::Unreachable)?
            .ok_or_else(|| {
                self.policy
                    .notify(InProcessRaftNetworkEvent::RpcMissingTarget {
                        source: self.source,
                        target: self.target,
                        kind,
                    });
                RPCError::Unreachable(self.missing_target_error())
            })?;
        self.policy.notify(InProcessRaftNetworkEvent::RpcDelivered {
            source: self.source,
            target: self.target,
            kind,
        });
        self.deliver(Some(&target)).map_err(RPCError::Unreachable)?;
        let (response, target_gate) = SM::vote(&target, round, rpc).await.map_err(|err| {
            RPCError::Network(NetworkError::from_string(format!(
                "remote {}: {err}",
                round.rpc()
            )))
        })?;
        let saved = round == VoteRound::Vote && response.vote_granted;
        self.answer(Some(&target), saved)
            .map_err(RPCError::Unreachable)?;
        if round == VoteRound::Vote {
            self.policy.notify(InProcessRaftNetworkEvent::VoteAnswered {
                source: self.source,
                target: self.target,
                granted: response.vote_granted,
                target_gate,
            });
        }
        Ok(response)
    }
}

impl<SM: InProcessEndpoint> RaftNetworkV2<UrsulaRaftTypeConfig> for InProcessNetwork<SM> {
    type SnapshotData = SnapshotData;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<UrsulaRaftTypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendResult<UrsulaRaftTypeConfig>, RPCError<UrsulaRaftTypeConfig>> {
        self.before_rpc(InProcessRaftRpcKind::AppendEntries)
            .await
            .map_err(RPCError::Unreachable)?;
        if !rpc.entries.is_empty()
            && let Some(delay) = self.policy.entries_delay(self.source, self.target)
        {
            sleep_in_process_raft_network(delay).await;
        }
        let target = self
            .target_endpoint()
            .map_err(RPCError::Unreachable)?
            .ok_or_else(|| {
                self.policy
                    .notify(InProcessRaftNetworkEvent::RpcMissingTarget {
                        source: self.source,
                        target: self.target,
                        kind: InProcessRaftRpcKind::AppendEntries,
                    });
                RPCError::Unreachable(self.missing_target_error())
            })?;
        self.policy.notify(InProcessRaftNetworkEvent::RpcDelivered {
            source: self.source,
            target: self.target,
            kind: InProcessRaftRpcKind::AppendEntries,
        });
        self.deliver(Some(&target)).map_err(RPCError::Unreachable)?;
        let matched = self.matched_by_sender(&rpc.vote);
        let conflict_index = rpc.prev_log_id.map(|log_id| log_id.index);
        let target_gate = SM::gate(&target);
        let response = SM::append_entries(&target, rpc).await.map_err(|err| {
            let message = format!("remote AppendEntries on node {}: {err}", self.target);
            if refuses_overwrite(&err) {
                RPCError::Unreachable(Unreachable::from_string(message))
            } else {
                RPCError::Network(NetworkError::from_string(message))
            }
        })?;
        self.answer(Some(&target), false)
            .map_err(RPCError::Unreachable)?;
        if matches!(response, Err(openraft::raft::AppendError::Conflict { .. })) {
            if let (Some(conflict_index), Some(matched_index)) = (conflict_index, matched)
                && conflict_index <= matched_index
            {
                self.policy
                    .notify(InProcessRaftNetworkEvent::ConflictBelowMatching {
                        source: self.source,
                        target: self.target,
                        conflict_index,
                        matched_index,
                        target_gate,
                    });
            }
            if self.policy.hides_conflicts(self.target) {
                return Err(RPCError::Unreachable(Unreachable::from_string(format!(
                    "in-process raft hides the conflicts of node {}",
                    self.target
                ))));
            }
        }
        Ok(response)
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<UrsulaRaftTypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<UrsulaRaftTypeConfig>, RPCError<UrsulaRaftTypeConfig>> {
        self.deliver_vote(VoteRound::Vote, rpc).await
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<UrsulaRaftTypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<UrsulaRaftTypeConfig>, RPCError<UrsulaRaftTypeConfig>> {
        self.deliver_vote(VoteRound::PreVote, rpc).await
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<UrsulaRaftTypeConfig>,
        snapshot: UrsulaSnapshot,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<UrsulaRaftTypeConfig>, StreamingError<UrsulaRaftTypeConfig>> {
        let mut cancel = std::pin::pin!(cancel);
        self.before_streaming_rpc(InProcessRaftRpcKind::FullSnapshot, cancel.as_mut())
            .await?;
        self.registry.record_full_snapshot(self.target);
        let target = self
            .target_endpoint()
            .map_err(StreamingError::Unreachable)?
            .ok_or_else(|| {
                self.policy
                    .notify(InProcessRaftNetworkEvent::RpcMissingTarget {
                        source: self.source,
                        target: self.target,
                        kind: InProcessRaftRpcKind::FullSnapshot,
                    });
                StreamingError::Unreachable(self.missing_target_error())
            })?;
        self.policy.notify(InProcessRaftNetworkEvent::RpcDelivered {
            source: self.source,
            target: self.target,
            kind: InProcessRaftRpcKind::FullSnapshot,
        });
        // The lease keeps the object the pointer names until this RPC
        // returns, as the gRPC network keeps it: the receiver gets the
        // pointer only, and an install task that outlives the RPC finds the
        // object gone once the sender replaced it (#687).
        let UrsulaSnapshot { meta, snapshot } = snapshot;
        let (pointer_bytes, _lease) = snapshot.into_parts();
        let key = sent_object_key(&pointer_bytes);
        self.policy
            .notify(InProcessRaftNetworkEvent::FullSnapshotStarted {
                source: self.source,
                target: self.target,
                key: key.clone(),
            });
        // Dropped before the lease, so the send's window ends while the
        // sender still holds the object.
        let _window = FullSnapshotWindow {
            policy: self.policy.clone(),
            source: self.source,
            target: self.target,
            key,
        };
        let snapshot = UrsulaSnapshot {
            meta,
            snapshot: crate::types::SnapshotData::new(pointer_bytes),
        };
        self.deliver(Some(&target))
            .map_err(StreamingError::Unreachable)?;
        // RaftCore cancels a send it no longer wants, and every send once it
        // stops, as the gRPC network honours it (#709).
        let install = std::pin::pin!(SM::install_full_snapshot(&target, vote, snapshot));
        let installed = match futures_util::future::select(install, cancel).await {
            futures_util::future::Either::Left((installed, _cancel)) => installed,
            futures_util::future::Either::Right((closed, _install)) => {
                return Err(StreamingError::Closed(closed));
            }
        };
        self.answer(Some(&target), installed.is_ok())
            .map_err(StreamingError::Unreachable)?;
        installed.map_err(|err| {
            let message = format!(
                "remote full snapshot on node {}: {}",
                self.target,
                ursula_runtime::ErrorChain(&err)
            );
            if install_error_backs_off(&err) {
                StreamingError::Unreachable(Unreachable::from_string(message))
            } else {
                StreamingError::Network(NetworkError::from_string(message))
            }
        })
    }

    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<UrsulaRaftTypeConfig>,
        _option: RPCOption,
    ) -> Result<
        openraft::raft::TransferLeaderResponse<UrsulaRaftTypeConfig>,
        RPCError<UrsulaRaftTypeConfig>,
    > {
        self.before_rpc(InProcessRaftRpcKind::TransferLeader)
            .await
            .map_err(RPCError::Unreachable)?;
        // A target that runs no Raft is a peer nothing listens for: the
        // transfer never left this node, as a gRPC dial that fails, so it
        // fails as `Network` (`crate::grpc::Delivery::Unsent`).
        let target = self
            .target_raft()
            .map_err(RPCError::Unreachable)?
            .ok_or_else(|| {
                self.policy
                    .notify(InProcessRaftNetworkEvent::RpcMissingTarget {
                        source: self.source,
                        target: self.target,
                        kind: InProcessRaftRpcKind::TransferLeader,
                    });
                RPCError::Network(NetworkError::new(&self.missing_target_error()))
            })?;
        self.policy.notify(InProcessRaftNetworkEvent::RpcDelivered {
            source: self.source,
            target: self.target,
            kind: InProcessRaftRpcKind::TransferLeader,
        });
        let endpoint = self.target_endpoint().map_err(RPCError::Unreachable)?;
        self.deliver(endpoint.as_ref())
            .map_err(RPCError::Unreachable)?;
        if let Some(endpoint) = &endpoint
            && let Err(refusal) = SM::validate_incoming_transfer(endpoint, self.target, &req)
        {
            return Err(RPCError::Network(NetworkError::new(&refusal)));
        }
        let response = target.handle_transfer_leader(req).await.map_err(|err| {
            RPCError::Network(NetworkError::from_string(format!(
                "remote TransferLeader on node {}: {err}",
                self.target
            )))
        })?;
        self.answer(endpoint.as_ref(), false)
            .map_err(RPCError::Unreachable)?;
        Ok(response)
    }
}

#[cfg(madsim)]
async fn sleep_in_process_raft_network(delay: Duration) {
    sim_tokio::time::sleep(delay).await;
}

#[cfg(not(madsim))]
async fn sleep_in_process_raft_network(delay: Duration) {
    std::thread::sleep(delay);
}

/// Whether a full snapshot refused with `error` backs the sender off, as an
/// unreachable target, rather than failing as a network error. A refused
/// overwrite backs it off, as does every typed refusal of the prefetch that
/// the gRPC plane answers `UNAVAILABLE`. Admission and publication failures
/// stay network errors, as on this network before, and so does every other
/// group refusal, `Group(OwnerStopped)` among them. Unifying this with
/// [`SnapshotInstallError::peer_backs_off`] shifts the simulation's seeds,
/// so it waits for a change that records them anew (#725).
pub(crate) fn install_error_backs_off(error: &SnapshotInstallError) -> bool {
    match error {
        SnapshotInstallError::Group(group) => refuses_overwrite(group),
        SnapshotInstallError::NotRegistered { .. }
        | SnapshotInstallError::ShuttingDown { .. }
        | SnapshotInstallError::Task(_) => false,
        SnapshotInstallError::GateClosed { .. }
        | SnapshotInstallError::PointerUndecodable { .. }
        | SnapshotInstallError::SourceMissing { .. }
        | SnapshotInstallError::SourceRead { .. }
        | SnapshotInstallError::Undecodable { .. }
        | SnapshotInstallError::CopyWrite { .. }
        | SnapshotInstallError::CopyVerify { .. }
        | SnapshotInstallError::NameCollision { .. }
        | SnapshotInstallError::PointerEncode { .. }
        | SnapshotInstallError::MetaPointer { .. }
        | SnapshotInstallError::MetaState { .. } => error.peer_backs_off(),
    }
}

/// Whether the commit screen refused the request: it would replace entries
/// the replica knows are committed, or the replica's log lags what OpenRaft
/// committed (#613). The gRPC network answers it `Unavailable`,
/// which the client reports as unreachable, so OpenRaft backs off instead of
/// resending at once; this network classifies it the same.
fn refuses_overwrite(error: &ursula_runtime::GroupEngineError) -> bool {
    matches!(
        error.infra(),
        Some(
            ursula_runtime::GroupInfraError::CommittedOverwrite { .. }
                | ursula_runtime::GroupInfraError::UnrelatedHistory { .. }
                | ursula_runtime::GroupInfraError::LogBehindCommit { .. }
        )
    )
}
