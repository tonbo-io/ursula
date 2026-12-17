//! Recovery gates of simulated nodes over the in-process network: the
//! production gate, barrier driver and reconcile shell, wired the way the
//! placed engine factory wires them, over a [`FixedPlacement`] or, in the
//! placement family, a node's `MetaPlacement`.

use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use ursula_control::ControlCommand;
use ursula_control::ControlResponse;
use ursula_raft::BarrierAnswer;
use ursula_raft::FixedPlacement;
use ursula_raft::GroupRejoin;
use ursula_raft::InProcessCaller;
use ursula_raft::InProcessRaftNetworkEvent;
use ursula_raft::InProcessRaftNetworkPolicy;
use ursula_raft::InProcessRaftRegistry;
use ursula_raft::PeerGroupLog;
use ursula_raft::PlacementInputs;
use ursula_raft::RaftGroupEngine;
use ursula_raft::RaftGroupHandleRegistry;
use ursula_raft::RaftTarget;
use ursula_raft::RecoveryGateStatus;
use ursula_raft::meta::MetaForwardError;
use ursula_raft::meta::confirm::BarrierFailure;
use ursula_raft::meta::genesis::GenesisProbe;
use ursula_runtime::snapshot_harness::MemorySnapshotBucket;
use ursula_shard::ShardPlacement;

use crate::madsim_harness::SimTrace;
use crate::madsim_harness::introspect::sim_event_from_network_event;

/// How often the recovery drivers re-read their group.
pub(super) const RECOVERY_DRIVER_INTERVAL: Duration = Duration::from_millis(50);
/// How long a simulated gated replica sees no leader before it reports its
/// group stalled. Simulated runs end after 30 s, so this is far shorter than
/// production's `RECOVERY_STALL_AFTER`.
pub(super) const RECOVERY_STALL_AFTER: Duration = Duration::from_secs(2);

/// The placement inputs of `node_id` in a simulated cluster whose groups
/// all run on `voters`: node 1 initializes every group, and every other
/// node waits for it.
pub(super) fn fixed_placement(
    node_id: u64,
    voters: impl IntoIterator<Item = u64>,
) -> FixedPlacement {
    FixedPlacement {
        node: node_id,
        voters: voters.into_iter().collect(),
        initializer: 1,
    }
}

#[derive(Debug)]
pub(super) enum RecoveryProbeError {
    Partitioned,
    Proof(ursula_raft::InProcessBarrierError),
}
impl From<RecoveryProbeError> for BarrierFailure {
    fn from(error: RecoveryProbeError) -> Self {
        match error {
            RecoveryProbeError::Partitioned => Self::Unreachable,
            RecoveryProbeError::Proof(error) => error.into(),
        }
    }
}

impl std::fmt::Display for RecoveryProbeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Partitioned => f.write_str("partitioned from leader"),
            Self::Proof(error) => std::fmt::Display::fmt(error, f),
        }
    }
}

/// A fresh outbound ReadIndex barrier of `target` from `leader_id`,
/// confirmed the way the barrier RPC confirms one: a new ReadIndex round
/// with a quorum, applied by the leader, while it still leads, and its
/// answer checked as every seam checks one
/// ([`ursula_raft::BarrierAnswer::accept`]). `caller`'s process fence and
/// routes apply to it as to the gRPC barrier, and `policy` cuts it off as it
/// cuts off the Raft RPCs between the caller's node and the leader.
pub(super) async fn in_process_barrier(
    registry: &InProcessRaftRegistry,
    policy: &InProcessRaftNetworkPolicy,
    caller: &InProcessCaller,
    leader_id: u64,
    target: RaftTarget,
) -> Result<BarrierAnswer, RecoveryProbeError> {
    if policy.partitioned(caller.node_id(), leader_id) {
        return Err(RecoveryProbeError::Partitioned);
    }
    registry
        .barrier(caller, leader_id, target)
        .await
        .map_err(RecoveryProbeError::Proof)
}

/// The bootstrap probe vote of `caller` to `peer_id`, screened by the
/// peer's gate, fenced as the barrier is and cut off by `policy` as the
/// network would.
pub(super) async fn in_process_probe(
    registry: &InProcessRaftRegistry,
    policy: &InProcessRaftNetworkPolicy,
    caller: &InProcessCaller,
    peer_id: u64,
) -> Option<PeerGroupLog> {
    if policy.partitioned(caller.node_id(), peer_id) {
        return None;
    }
    registry.probe(caller, peer_id).await
}

/// Binds `rejoin` to `caller`'s replica of `placement`, puts it in front of
/// the votes and appends the network delivers to that replica, and spawns
/// the node's recovery drivers over `inputs`, as the engine factory does:
/// the barrier driver, the reconcile shell, the vote floor task and, on the
/// initializer, the bootstrap driver. The drivers belong to the node's
/// process, whose recovery calls `caller` makes, and must be aborted with
/// it.
pub(super) fn wire_recovery(
    caller: InProcessCaller,
    _placement: ShardPlacement,
    engine: &RaftGroupEngine,
    rejoin: &Arc<GroupRejoin>,
    registry: &InProcessRaftRegistry,
    policy: &InProcessRaftNetworkPolicy,
    inputs: &dyn PlacementInputs,
    recovery_registry: &RaftGroupHandleRegistry,
) {
    engine
        .attach_recovery(
            rejoin.clone(),
            recovery_registry,
            inputs,
            InProcessRecoveryTransport {
                registry: registry.clone(),
                policy: policy.clone(),
                caller,
            },
            ursula_raft::RecoveryConfig {
                interval: RECOVERY_DRIVER_INTERVAL,
                barrier_timeout: Duration::from_secs(1),
                stall_after: RECOVERY_STALL_AFTER,
                bootstrap_interval: RECOVERY_DRIVER_INTERVAL,
                bootstrap_warn_after: Duration::from_secs(5),
            },
        )
        .expect("bind and publish recovery before network registration");
}

/// Starts `node_id`'s replica of `placement` on `store` over the group's
/// in-process network, as the placed engine factory starts one: the
/// recovery gate from the store first, then the Raft core, which campaigns
/// only once the gate lets it, then the node's recovery drivers over
/// `inputs` ([`wire_recovery`]). The bootstrap driver of `inputs`'
/// initializer forms a fresh group once every voter reported it empty, so
/// nothing initializes it by hand. `options` adds the engine's other
/// capabilities to the gated ones. The drivers are the engine's and stop
/// with it, and each start is a process of its own, with a registry of its
/// own. The caller registers the engine on the network.
pub(super) async fn start_gated_replica(
    node_id: u64,
    placement: ShardPlacement,
    config: &openraft::Config,
    store: Arc<ursula_raft::RaftGroupFileLogStore>,
    options: impl FnOnce(ursula_raft::RaftGroupEngineOptions) -> ursula_raft::RaftGroupEngineOptions,
    registry: &InProcessRaftRegistry,
    policy: &InProcessRaftNetworkPolicy,
    inputs: &FixedPlacement,
) -> Result<RaftGroupEngine, ursula_runtime::GroupEngineError> {
    let rejoin = Arc::new(
        GroupRejoin::durable(node_id, RaftTarget::Data(placement.raft_group_id), &store)
            .await
            .expect("open the recovery gate"),
    );
    let recovery_registry = RaftGroupHandleRegistry::default();
    let config = openraft::Config {
        enable_elect: recovery_registry
            .election_policy()
            .may_campaign(Some(&rejoin)),
        ..config.clone()
    };
    let engine = RaftGroupEngine::new_node(
        placement,
        node_id,
        Arc::new(config),
        ursula_raft::InProcessRaftNetworkFactory::new(registry.clone())
            .with_source(node_id)
            .with_policy(policy.clone()),
        store,
        options(ursula_raft::RaftGroupEngineOptions::gated(Arc::clone(
            &rejoin,
        ))),
    )
    .await?;
    wire_recovery(
        InProcessCaller::node(node_id),
        placement,
        &engine,
        &rejoin,
        registry,
        policy,
        inputs,
        &recovery_registry,
    );
    Ok(engine)
}

/// Waits until the replicas of `nodes` on `registry` opened their recovery
/// gates, so the group formed as a node's readiness sees it: every voter
/// applied a fresh leader barrier. Until then a voter that holds only the
/// first leader's entries keeps its gate closed and does not campaign, so a
/// scenario that took that leader away at once would wait for it forever,
/// as a production group would.
pub(super) async fn wait_gates_open(
    registry: &InProcessRaftRegistry,
    nodes: impl IntoIterator<Item = u64>,
    timeout: Duration,
) {
    let deadline = madsim::time::Instant::now() + timeout;
    for node_id in nodes {
        while let Some(rejoin) = registry
            .rejoin(node_id)
            .filter(|rejoin| !rejoin.vote_gate_open())
        {
            assert!(
                madsim::time::Instant::now() < deadline,
                "node {node_id}: the recovery gate never opened ({:?})",
                rejoin.status()
            );
            madsim::time::sleep(Duration::from_millis(25)).await;
        }
    }
}

/// The recovery transport of one replica's process over its group's
/// in-process registry: every call is the process's ([`InProcessCaller`]).
#[derive(Clone)]
struct InProcessRecoveryTransport {
    registry: InProcessRaftRegistry,
    policy: InProcessRaftNetworkPolicy,
    caller: InProcessCaller,
}

impl InProcessRecoveryTransport {
    fn node_id(&self) -> u64 {
        self.caller.node_id()
    }
}

impl ursula_raft::RecoveryTransport for InProcessRecoveryTransport {
    type Error = RecoveryProbeError;
    async fn probe(&self, peer: u64) -> Option<PeerGroupLog> {
        in_process_probe(&self.registry, &self.policy, &self.caller, peer).await
    }
    async fn genesis_probe(&self, peer: u64, probe: &GenesisProbe) -> Option<PeerGroupLog> {
        if self.policy.partitioned(self.node_id(), peer) {
            return None;
        }
        self.registry
            .genesis_probe(&self.caller, peer, probe.clone())
            .await
    }
    async fn barrier(&self, leader: u64, target: RaftTarget) -> Result<BarrierAnswer, Self::Error> {
        in_process_barrier(&self.registry, &self.policy, &self.caller, leader, target).await
    }
    async fn forward_control(
        &self,
        leader: u64,
        command: ControlCommand,
    ) -> Result<ControlResponse, MetaForwardError> {
        if self.policy.partitioned(self.node_id(), leader) {
            return Err(MetaForwardError::leader_unreachable());
        }
        self.registry
            .write_meta(&self.caller, leader, command)
            .await
    }
}

/// One vote request a replica answered over the in-process network.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct VoteAnswer {
    pub(super) source: Option<u64>,
    pub(super) target: u64,
    pub(super) granted: bool,
    /// The target's vote gate when the owner screens the request.
    pub(super) target_gate: Option<RecoveryGateStatus>,
}

#[cfg(test)]
impl VoteAnswer {
    fn granted_while_gated(&self) -> bool {
        self.granted
            && self
                .target_gate
                .is_some_and(|gate| gate != RecoveryGateStatus::Open)
    }
}

/// Every vote answer a simulated network delivered.
#[derive(Debug, Clone, Default)]
pub(super) struct VoteLog(Arc<Mutex<Vec<VoteAnswer>>>);

impl VoteLog {
    fn push(&self, answer: VoteAnswer) {
        self.0
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .push(answer);
    }

    #[cfg(test)]
    fn answers(&self) -> Vec<VoteAnswer> {
        self.0
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone()
    }

    /// Forgets every answer so far, such as the first election of a new
    /// group, which a gate with an unknown history may join.
    pub(super) fn clear(&self) {
        self.0
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .clear();
    }

    /// The votes a replica granted while its recovery gate was closed.
    #[cfg(test)]
    pub(super) fn granted_while_gated(&self) -> Vec<VoteAnswer> {
        self.answers()
            .into_iter()
            .filter(VoteAnswer::granted_while_gated)
            .collect()
    }

    /// How many vote requests `target` answered while its gate was closed.
    #[cfg(test)]
    pub(super) fn answered_while_gated(&self, target: u64) -> usize {
        self.answers()
            .iter()
            .filter(|answer| {
                answer.target == target
                    && answer
                        .target_gate
                        .is_some_and(|gate| gate != RecoveryGateStatus::Open)
            })
            .count()
    }
}

/// One conflict a replica answered below the index its leader had seen it
/// match: it lost entries it had acknowledged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ReversionAnswer {
    pub(super) source: Option<u64>,
    pub(super) target: u64,
    pub(super) conflict_index: u64,
    pub(super) matched_index: u64,
    /// The target's vote gate when the owner screens the request.
    pub(super) target_gate: Option<RecoveryGateStatus>,
}

/// The invariant a conflict below a matched index from a replica whose gate
/// was open breaks ([`ReversionLog::unaccounted`]).
pub(super) const REVERSION_INVARIANT: &str = "follower_reversion_needs_a_closed_gate";

/// Every conflict below a matched index a simulated network delivered.
#[derive(Debug, Clone, Default)]
pub(super) struct ReversionLog(Arc<Mutex<Vec<ReversionAnswer>>>);

impl ReversionLog {
    fn push(&self, answer: ReversionAnswer) {
        self.0
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .push(answer);
    }

    /// How many conflicts below a matched index `target` answered.
    #[cfg(test)]
    pub(super) fn from(&self, target: u64) -> usize {
        self.0
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .iter()
            .filter(|answer| answer.target == target)
            .count()
    }

    /// The conflicts below a matched index that came from a replica whose
    /// recovery gate was open, or that has none. Only a replica that may
    /// have lost acknowledged entries starts gated (closed, or held by a
    /// recovery plan), so each of these is a reversion nothing accounts for
    /// ([`REVERSION_INVARIANT`]).
    pub(super) fn unaccounted(&self) -> Vec<ReversionAnswer> {
        self.0
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .iter()
            .filter(|answer| {
                answer
                    .target_gate
                    .is_none_or(|gate| gate == RecoveryGateStatus::Open)
            })
            .copied()
            .collect()
    }
}

/// One answer a sender with a process incarnation counted
/// ([`InProcessRaftNetworkEvent::AnswerAccepted`]), when.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct AcceptedAnswer {
    pub(super) at: madsim::time::Instant,
    pub(super) source: Option<u64>,
    pub(super) target: u64,
    pub(super) responder: ursula_proto::placement::ProcessIncarnation,
    pub(super) promise: bool,
}

/// Every answer a simulated network's senders with a process incarnation
/// counted, for I17 of the identity-fence family.
#[derive(Debug, Clone, Default)]
pub(super) struct AnswerLog(Arc<Mutex<Vec<AcceptedAnswer>>>);

impl AnswerLog {
    fn push(&self, answer: AcceptedAnswer) {
        self.0
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .push(answer);
    }

    /// Every answer counted so far.
    pub(super) fn answers(&self) -> Vec<AcceptedAnswer> {
        self.since(0)
    }

    /// The answers counted after the first `from`.
    pub(super) fn since(&self, from: usize) -> Vec<AcceptedAnswer> {
        self.0
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .get(from..)
            .map(<[AcceptedAnswer]>::to_vec)
            .unwrap_or_default()
    }
}

/// What a recording network keeps: every vote answer, every conflict below
/// a matched index and every answer a process counted.
pub(super) struct NetworkRecords {
    pub(super) votes: VoteLog,
    pub(super) reversions: ReversionLog,
    pub(super) answers: AnswerLog,
}

/// A simulated network that traces as `sim_network_policy` does and also
/// records every vote answer, every conflict below a matched index and
/// every answer a process with an incarnation counted. With `sends`, it
/// opens a window in that bucket for each full snapshot it delivers, while
/// its sender holds the object it names (I3 of #687).
pub(super) fn vote_recording_network_policy(
    sends: Option<MemorySnapshotBucket>,
) -> (InProcessRaftNetworkPolicy, NetworkRecords) {
    let policy = InProcessRaftNetworkPolicy::default();
    let votes = VoteLog::default();
    let reversions = ReversionLog::default();
    let answers = AnswerLog::default();
    let recorded = votes.clone();
    let reverted = reversions.clone();
    let counted = answers.clone();
    policy.set_observer(move |event| {
        match &event {
            InProcessRaftNetworkEvent::AnswerAccepted {
                source,
                target,
                responder,
                promise,
            } => counted.push(AcceptedAnswer {
                at: madsim::time::Instant::now(),
                source: *source,
                target: *target,
                responder: *responder,
                promise: *promise,
            }),
            InProcessRaftNetworkEvent::VoteAnswered {
                source,
                target,
                granted,
                target_gate,
            } => recorded.push(VoteAnswer {
                source: *source,
                target: *target,
                granted: *granted,
                target_gate: *target_gate,
            }),
            InProcessRaftNetworkEvent::ConflictBelowMatching {
                source,
                target,
                conflict_index,
                matched_index,
                target_gate,
            } => reverted.push(ReversionAnswer {
                source: *source,
                target: *target,
                conflict_index: *conflict_index,
                matched_index: *matched_index,
                target_gate: *target_gate,
            }),
            // The windows in which a sender holds a sent object, for I3.
            InProcessRaftNetworkEvent::FullSnapshotStarted {
                target,
                key: Some(key),
                ..
            } => {
                if let Some(bucket) = &sends {
                    bucket.send_started(*target, key);
                }
            }
            InProcessRaftNetworkEvent::FullSnapshotEnded {
                target,
                key: Some(key),
                ..
            } => {
                if let Some(bucket) = &sends {
                    bucket.send_ended(*target, key);
                }
            }
            _ => {}
        }
        if let Some(event) = sim_event_from_network_event(event) {
            SimTrace::record(event);
        }
    });
    (policy, NetworkRecords {
        votes,
        reversions,
        answers,
    })
}
