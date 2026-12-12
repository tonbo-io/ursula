//! Typed administrative HTTP requests, responses and identity preconditions.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::btree_map::Entry;

use serde::Deserialize;
use serde::Serialize;

/// A wire schema version validated during decoding; unsupported versions cannot
/// enter the operation's typed state.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "u32", into = "u32")]
pub struct SchemaVersion<const VERSION: u32>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnsupportedSchemaVersion {
    pub expected: u32,
    pub observed: u32,
}
impl std::fmt::Display for UnsupportedSchemaVersion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "unsupported schema version {}; expected {}",
            self.observed, self.expected
        )
    }
}
impl std::error::Error for UnsupportedSchemaVersion {}
impl<const V: u32> TryFrom<u32> for SchemaVersion<V> {
    type Error = UnsupportedSchemaVersion;
    fn try_from(observed: u32) -> Result<Self, Self::Error> {
        if observed == V {
            Ok(Self)
        } else {
            Err(UnsupportedSchemaVersion {
                expected: V,
                observed,
            })
        }
    }
}
impl<const V: u32> From<SchemaVersion<V>> for u32 {
    fn from(_: SchemaVersion<V>) -> Self {
        V
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ApplyFailure {
    pub term: u64,
    pub index: u64,
    pub kind: ApplyFailureKind,
    pub message: String,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApplyFailureKind {
    Panic,
    InvariantViolation,
    /// A kind this build does not know, which an admin-plane reader of
    /// another minor's metrics may meet. The group is still stopped. It does
    /// not round-trip: it encodes as `unknown`, not as the kind it stands
    /// for. Admin JSON only: `GroupEngineError::ApplyStopped` carries the
    /// closed `ursula_runtime::ApplyStopKind` over the Raft RPC, since
    /// `#[serde(other)]` is never allowed in the MessagePack closure.
    #[serde(other)]
    Unknown,
}

/// A mutation must carry the process incarnation
/// ([`crate::placement::ProcessIncarnation`]) it observed before its plan.
pub const PROCESS_INCARNATION_HEADER: &str = "x-ursula-process-incarnation";

/// A replica's log as the recovery tool read it in `GET /__ursula/metrics`:
/// what a recovery plan expects each member to still hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplicaLogView {
    /// The group's `last_log.index` on the replica, `null` for an empty log.
    /// Required, also when `null`.
    #[serde(deserialize_with = "required_option")]
    pub last_log_index: Option<u64>,
    /// The group's `last_log.term` on the replica, `null` for an empty log.
    /// Required, also when `null`.
    #[serde(deserialize_with = "required_option")]
    pub last_log_term: Option<u64>,
    /// The group's `current_term` on the replica.
    pub current_term: u64,
}

/// The body of `POST /__ursula/raft/{target}/recovery/accept-unsynced-loss`,
/// where `target` is `meta` or a data group's id: a recovery plan that
/// accepts the loss of the group's unsynced tail (#581 section 4.5). The tool reads every reachable member and refuses
/// unless a majority of the voters answer. It sends the plan to the leader
/// first ([`PlanStep::Lead`]), which answers its plan term, and then to every
/// other reachable member ([`PlanStep::Follow`] with that term). A member
/// that takes it votes only for `leader`, and only at a term above the plan
/// term, until it applied a history event at a log index above `point`. The
/// leader proposes that event first and serves nothing before it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecoveryPlanRequest {
    /// The member the plan elects: the greatest last log id, or with a cut
    /// the greatest committed index.
    pub leader: u64,
    /// The leader's last log index after the plan (its committed index
    /// with a cut).
    pub point: u64,
    /// Whether every member keeps only the entries it knew were committed:
    /// the leader's last log term is below the highest vote term a gated
    /// member holds, so its log may hold a stale entry.
    pub cut: bool,
    /// Whether this replica leads the plan or follows it.
    pub step: PlanStep,
    /// What the plan keeps at least, by the plane it is for. A replica
    /// refuses a floor of the other plane
    /// ([`RecoveryPlanRefusal::FloorOtherPlane`]).
    pub floor: PlanFloor,
    /// With a cut whose `point` is above the plan leader's own commit
    /// marker: the id of the entry at `point`, which another replica reported
    /// committed (#613), or under a `certified` floor the certified entry.
    /// The leader keeps its log up to `point` only if it holds exactly that
    /// entry. Every other member cuts to its own commit marker, except that
    /// under a `certified` floor a member whose marker lies below the
    /// certified entry and that holds it at or below `point` keeps its log
    /// up to it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub point_entry: Option<EntryId>,
    /// This replica's log as the tool read it.
    pub expected: ReplicaLogView,
}

/// What a recovery plan keeps at least, by the plane it is for. Required in
/// every plan: the tool decides it before it sends anything.
///
/// - `meta`: a plan of the meta group. Meta is planned first, since the
///   floor of a data group is read from a confirmed meta view.
/// - `seeded`: a plan of a data group that a confirmed meta view shows
///   seeded, so no membership change of the group was ever certified and
///   nothing above the plan's own cut needs keeping.
/// - `certified`: a plan of a data group that a confirmed meta view shows
///   live, with the membership entry its last convergence certified
///   committed (`converged_at`). The plan keeps it: its leader must hold
///   it at or below the plan's point
///   ([`RecoveryPlanRefusal::FloorNotHeld`]), and every member that holds
///   it keeps it through a cut as if its commit marker reached it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlanFloor {
    Meta,
    Seeded,
    Certified(crate::placement::MembershipLogId),
}

impl PlanFloor {
    /// The membership entry the plan keeps, for a `certified` floor.
    pub fn certified(self) -> Option<crate::placement::MembershipLogId> {
        match self {
            Self::Certified(entry) => Some(entry),
            Self::Meta | Self::Seeded => None,
        }
    }
}

/// The id of one log entry: its leader's term and node, and its index is
/// given with it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EntryId {
    pub term: u64,
    pub node_id: u64,
}

/// Which part of a recovery plan a request carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[serde(deny_unknown_fields)]
pub enum PlanStep {
    /// To the plan's leader, first: it takes the plan and answers its plan
    /// term ([`RecoveryPlanReport::leader_term`]). `highest_term` is the
    /// highest `current_term` the tool read on any replica it reached. The
    /// plan term is the higher of it and the leader's own vote term: a
    /// leader at or below it gets nothing applied after the plan, and one
    /// above it cannot make the plan's leader win, since every replica that
    /// may vote for it either holds the plan or is open and unplanned and
    /// refuses a log behind its own.
    Lead { highest_term: u64 },
    /// To every other member, after the leader took the plan: it votes for
    /// the leader only at a term above `leader_term`, which only campaigns
    /// the leader starts after it took the plan reach.
    Follow { leader_term: u64 },
}

/// The body of a `409 Conflict` from `accept-unsynced-loss`: why the replica
/// refused the plan. It changed nothing, except after `cut_refused`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryPlanRefused {
    pub raft_group_id: u64,
    pub node_id: u64,
    pub refusal: RecoveryPlanRefusal,
    /// The refusal in words, for a person.
    pub message: String,
}

/// Why a replica refused a recovery plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "reason", rename_all = "snake_case")]
pub enum RecoveryPlanRefusal {
    /// The replica lost its vote and holds no vote floor yet.
    MissingVoteFloor,
    /// The replica leads the group with a live quorum.
    LeadsLive,
    /// The replica follows a live leader, `leader`.
    FollowsLeader { leader: u64 },
    /// The request's `step` is not this replica's.
    StepMismatch,
    /// The plan's leader is not a voter of the membership it would campaign
    /// under: its effective membership, or with a cut the one it keeps.
    /// Only the plan's leader answers it, and it changed nothing. The tool
    /// reads the replicas again and plans again.
    LeaderNotVoter,
    /// The replica's gate may still open without a plan, or runs a cut.
    NotStalled { status: RecoveryGateStatus },
    /// The replica no longer holds the log the plan's `expected` names.
    ReplicaChanged,
    /// The replica committed or applied an entry above the plan's point.
    RecoveryPointBehind,
    /// The plan's leader does not continue from the plan's point.
    PointMismatch,
    /// The plan cuts and the replica knows no committed entry.
    NothingCommitted,
    /// The plan cuts and the replica no longer holds the entry it keeps.
    CommittedEntryMissing,
    /// The plan's cut could not run at the group's restart: the plan was
    /// dropped, the log recorded recovering and the gate stays closed. The
    /// one refusal that changed the replica: it took the plan first.
    CutRefused,
    /// The plan's cut left its leader, this replica, no voter of the
    /// membership it keeps: it could never campaign. Like `cut_refused`, the
    /// plan was dropped, the log recorded recovering and the gate stays
    /// closed. Read the replicas again and plan again.
    CutLeftNoVote,
    /// The plan's cut restarted its leader, this replica, and the restarted
    /// core never showed the membership it keeps in time. Like
    /// `cut_left_no_vote`, the plan was dropped. Read the replicas again and
    /// plan again.
    CutMembershipUnknown,
    /// The replica's log store closed.
    StoreClosed,
    /// The replica is taking another recovery plan.
    PlanInFlight,
    /// The plan cuts a replica whose voter sets name only itself
    /// ([`single_voter`]): no other voter could have overwritten an entry it
    /// holds, so its log is kept whole.
    SingleVoterCut,
    /// A `follow` names a plan term below the vote term the tool read on
    /// this replica: the term did not come from the plan's leader.
    PlanTermBelowVote,
    /// The plan's `floor` is of the other plane: `meta` sent to a data
    /// group, or `seeded` or `certified` sent to the meta group. It changed
    /// nothing.
    FloorOtherPlane,
    /// The plan's floor is `certified` and this replica, the plan's leader,
    /// does not hold that membership entry at or below the plan's point. It
    /// changed nothing. Another replica may hold it: the tool leaves this
    /// one out and plans again.
    FloorNotHeld,
}

/// Whether a replica's voter sets, of its effective membership and of the
/// one it keeps after a cut, name a single voter (#581 section 4.5, #613).
/// Every entry above its commit marker was then written while it was the
/// only voter, so no other voter could have overwritten one, and a recovery
/// plan never cuts its log. The planner and the server both decide with it.
pub fn single_voter<'a>(sets: impl IntoIterator<Item = &'a BTreeSet<u64>>) -> bool {
    let mut voters = sets.into_iter().flatten();
    match voters.next() {
        Some(first) => voters.all(|voter| voter == first),
        None => false,
    }
}

impl RecoveryPlanRefusal {
    /// Whether no plan can fix the refusal: a replica that lost its vote
    /// needs a quorum's proof first, and a step that is not the replica's
    /// is a bug in the tool, as is a floor of the other plane.
    /// `leader_not_voter` is not one: a plan read from the current
    /// membership names another leader (#613). Nor is `floor_not_held`:
    /// another replica may hold the certified entry and lead.
    pub fn no_plan_fixes(&self) -> bool {
        matches!(
            self,
            Self::MissingVoteFloor | Self::StepMismatch | Self::FloorOtherPlane
        )
    }
}

/// What a recovery plan did on one replica.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecoveryPlanOutcome {
    /// The replica is the plan's leader: it campaigns and proposes the
    /// history event once elected.
    Leads,
    /// The replica votes only for the plan's leader until the event applies.
    Follows,
}

/// The answer of `POST /__ursula/raft/{target}/recovery/accept-unsynced-loss`
/// on one node. The meta group answers as group 0.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryPlanReport {
    pub raft_group_id: u32,
    pub node_id: u64,
    pub outcome: RecoveryPlanOutcome,
    /// The plan this replica holds.
    pub leader: u64,
    pub point: u64,
    /// The plan term: the leader's vote term when it took the plan.
    pub leader_term: u64,
}

/// Deserializes an `Option` field that must be present, so that a missing
/// field is an error rather than `None`. Every admin JSON type's `Option`
/// fields decode through it.
pub fn required_option<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::deserialize(deserializer)
}

#[cfg(test)]
mod tests {
    use super::ApplyFailure;
    use super::ApplyFailureKind;
    use super::RaftMaintenanceIssue;
    use super::RaftMaintenanceReport;
    use super::TransferRejection;

    /// An admin-plane reader of another minor's metrics may meet a failure
    /// kind it does not know. The stopped group's diagnostics still decode.
    #[test]
    fn unknown_apply_failure_kinds_decode() {
        let failure: ApplyFailure = serde_json::from_str(
            r#"{"term": 2, "index": 9, "kind": "a_future_kind", "message": "stopped"}"#,
        )
        .unwrap();
        assert_eq!(failure.kind, ApplyFailureKind::Unknown);
        assert_eq!(
            serde_json::from_str::<ApplyFailureKind>(r#""invariant_violation""#).unwrap(),
            ApplyFailureKind::InvariantViolation
        );
    }

    /// A newer server of the same minor version may report an issue or a
    /// rejection this build does not know. It decodes, never reads as ready
    /// and is never retried.
    #[test]
    fn unknown_issues_and_rejections_decode_and_fail_closed() {
        let report: RaftMaintenanceReport = serde_json::from_str(
            r#"{"version": 2, "node_id": 1, "lag_tolerance": 0, "placement": null,
                "expected_groups": {}, "unplaced": {},
                "node_issues": ["a_future_issue"], "group_issues": {}}"#,
        )
        .unwrap();
        assert_eq!(report.node_issues, vec![RaftMaintenanceIssue::Unknown]);
        assert!(!report.ready());
        assert!(!report.serving_ready());
        let rejection: TransferRejection = serde_json::from_str(r#""a_future_rejection""#).unwrap();
        assert_eq!(rejection, TransferRejection::Unknown);
        assert!(!rejection.should_replan());
        assert_eq!(
            serde_json::from_str::<TransferRejection>(r#""not_leader""#).unwrap(),
            TransferRejection::NotLeader
        );
    }

    /// Golden JSON (#581 sections 4.4 and 4.5): the recovery plan, its
    /// report and the import's answer are the admin API between `ursulactl`
    /// and the server, so their wire form never changes within a minor.
    #[test]
    fn recovery_plans_and_import_answers_keep_their_wire_form() {
        use super::BackupImportResponse;
        use super::PlanStep;
        use super::RecoveryPlanOutcome;
        use super::RecoveryPlanReport;
        use super::RecoveryPlanRequest;
        use super::ReplicaLogView;
        let plan = RecoveryPlanRequest {
            point_entry: None,
            leader: 2,
            point: 12,
            cut: true,
            step: PlanStep::Follow { leader_term: 9 },
            floor: super::PlanFloor::Seeded,
            expected: ReplicaLogView {
                last_log_index: Some(14),
                last_log_term: Some(3),
                current_term: 5,
            },
        };
        assert_eq!(
            serde_json::to_string(&plan).unwrap(),
            r#"{"leader":2,"point":12,"cut":true,"step":{"follow":{"leader_term":9}},"floor":"seeded","expected":{"last_log_index":14,"last_log_term":3,"current_term":5}}"#
        );
        let lead = RecoveryPlanRequest {
            point_entry: None,
            step: PlanStep::Lead { highest_term: 8 },
            floor: super::PlanFloor::Meta,
            ..plan
        };
        assert_eq!(
            serde_json::to_string(&lead).unwrap(),
            r#"{"leader":2,"point":12,"cut":true,"step":{"lead":{"highest_term":8}},"floor":"meta","expected":{"last_log_index":14,"last_log_term":3,"current_term":5}}"#
        );
        // A live group's floor names the membership entry its last
        // convergence certified, as the placement view writes it.
        let certified = RecoveryPlanRequest {
            floor: super::PlanFloor::Certified(crate::placement::MembershipLogId::new(
                crate::placement::RaftLogId {
                    term: 6,
                    leader: crate::placement::NodeId::new(4),
                    index: 11,
                },
            )),
            ..plan
        };
        assert_eq!(
            serde_json::to_string(&certified).unwrap(),
            r#"{"leader":2,"point":12,"cut":true,"step":{"follow":{"leader_term":9}},"floor":{"certified":{"term":6,"leader":4,"index":11}},"expected":{"last_log_index":14,"last_log_term":3,"current_term":5}}"#
        );
        for request in [plan, lead, certified] {
            assert_eq!(
                serde_json::from_str::<RecoveryPlanRequest>(
                    &serde_json::to_string(&request).unwrap()
                )
                .unwrap(),
                request
            );
        }
        let refused = super::RecoveryPlanRefused {
            raft_group_id: 4,
            node_id: 3,
            refusal: super::RecoveryPlanRefusal::FollowsLeader { leader: 2 },
            message: "follows".to_owned(),
        };
        assert_eq!(
            serde_json::to_string(&refused).unwrap(),
            r#"{"raft_group_id":4,"node_id":3,"refusal":{"reason":"follows_leader","leader":2},"message":"follows"}"#
        );
        assert_eq!(
            serde_json::to_string(&super::RecoveryPlanRefusal::ReplicaChanged).unwrap(),
            r#"{"reason":"replica_changed"}"#
        );
        assert_eq!(
            serde_json::to_string(&super::RecoveryPlanRefusal::FloorOtherPlane).unwrap(),
            r#"{"reason":"floor_other_plane"}"#
        );
        assert_eq!(
            serde_json::to_string(&super::RecoveryPlanRefusal::FloorNotHeld).unwrap(),
            r#"{"reason":"floor_not_held"}"#
        );
        let report = RecoveryPlanReport {
            raft_group_id: 4,
            node_id: 2,
            outcome: RecoveryPlanOutcome::Follows,
            leader: 2,
            point: 12,
            leader_term: 9,
        };
        assert_eq!(
            serde_json::to_string(&report).unwrap(),
            r#"{"raft_group_id":4,"node_id":2,"outcome":"follows","leader":2,"point":12,"leader_term":9}"#
        );
        let answer = BackupImportResponse {
            buckets: 1,
            streams: 3,
            group_commit_index: 9,
            history: super::HistoryId::new(
                std::num::NonZeroU64::new(0x0123_4567_89ab_cdef).unwrap(),
            ),
            already: false,
        };
        assert_eq!(
            serde_json::to_string(&answer).unwrap(),
            r#"{"buckets":1,"streams":3,"group_commit_index":9,"history":"0123456789abcdef","already":false}"#
        );
        assert_eq!(
            serde_json::from_str::<BackupImportResponse>(&serde_json::to_string(&answer).unwrap())
                .unwrap(),
            answer
        );
    }

    /// A recovery plan states every member's expected log, also when it is
    /// empty, and nothing else.
    #[test]
    fn a_recovery_plan_names_the_observed_log_explicitly() {
        use super::RecoveryPlanRequest;
        use super::ReplicaLogView;
        assert_eq!(
            serde_json::from_str::<RecoveryPlanRequest>(
                r#"{"leader": 2, "point": 12, "cut": false, "step": {"lead": {"highest_term": 4}},
                    "floor": "seeded",
                    "expected": {"last_log_index": 12, "last_log_term": 3, "current_term": 4}}"#
            )
            .unwrap(),
            RecoveryPlanRequest {
                point_entry: None,
                leader: 2,
                point: 12,
                cut: false,
                step: super::PlanStep::Lead { highest_term: 4 },
                floor: super::PlanFloor::Seeded,
                expected: ReplicaLogView {
                    last_log_index: Some(12),
                    last_log_term: Some(3),
                    current_term: 4,
                },
            }
        );
        assert_eq!(
            serde_json::from_str::<ReplicaLogView>(
                r#"{"last_log_index": null, "last_log_term": null, "current_term": 0}"#
            )
            .unwrap(),
            ReplicaLogView {
                last_log_index: None,
                last_log_term: None,
                current_term: 0,
            }
        );
        for invalid in [
            r#"{"expected_last_log_index": 12, "expected_current_term": 3}"#,
            r#"{"leader": 2, "point": 12, "expected":
                {"last_log_index": 12, "last_log_term": 3, "current_term": 4}}"#,
            r#"{"leader": 2, "point": 12, "cut": false, "expected":
                {"last_log_index": 12, "current_term": 4}}"#,
            r#"{"leader": 2, "point": 12, "cut": false, "floor": "seeded", "force": true,
                "step": {"lead": {"highest_term": 4}}, "expected":
                {"last_log_index": 12, "last_log_term": 3, "current_term": 4}}"#,
            // A 0.9 plan names no floor.
            r#"{"leader": 2, "point": 12, "cut": false, "step": {"lead": {"highest_term": 4}},
                "expected": {"last_log_index": 12, "last_log_term": 3, "current_term": 4}}"#,
            r#"{"leader": 2, "point": 12, "cut": false, "step": {"lead": {"highest_term": 4}},
                "floor": "certified",
                "expected": {"last_log_index": 12, "last_log_term": 3, "current_term": 4}}"#,
        ] {
            serde_json::from_str::<RecoveryPlanRequest>(invalid).expect_err(
                "a 0.7 or 0.9 body, an incomplete plan, an unknown floor or an unknown field is \
                 refused",
            );
        }
    }
}

/// Machine-readable reason for a rejected leadership handoff.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransferRejection {
    NotRegistered,
    NotLeader,
    InvalidTarget,
    /// The target has not answered the leader recently or lacks committed
    /// entries, so the handoff could not complete now.
    UnreadyTarget,
    RaftStopped,
    /// A rejection a newer server of the same minor version reports that this
    /// build does not know. It is not retried.
    #[serde(other)]
    Unknown,
}
impl TransferRejection {
    pub fn should_replan(self) -> bool {
        matches!(self, Self::NotLeader | Self::UnreadyTarget)
    }
}

/// Result of submitting a planned leadership transfer.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransferLeaderResponse {
    pub raft_group_id: u64,
    #[serde(default)]
    pub from: Option<u64>,
    #[serde(default)]
    pub to: Option<u64>,
    #[serde(default)]
    pub current_leader: Option<u64>,
    pub transferred: bool,
    pub rejection: Option<TransferRejection>,
    #[serde(default)]
    pub reason: Option<String>,
}

/// Request a local election against an observed term.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SelfElectionRequest {
    pub current_term: u64,
}

/// One reason a node is not ready, in a maintenance report's node or group
/// issues. Each issue is a unit variant, and its details sit in the report's
/// maps. Which readiness an issue blocks is [`RaftMaintenanceReport`]'s
/// rule ([`RaftMaintenanceReport::serving_ready`],
/// [`RaftMaintenanceReport::ready`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RaftMaintenanceIssue {
    /// The node does not know its groups: no view was confirmed in this
    /// run, it holds no replica, its meta replica holds no bootstrapped
    /// state and no registration was answered `forming` or `unreferenced`,
    /// as on a wiped voter. A Raft node without a meta runtime reports it
    /// too.
    PlacementUnknown,
    /// The node holds replicas and its view has not bootstrapped. The
    /// replicas keep their voter checks.
    PlacementNotBootstrapped,
    /// A peer's genesis claim differs from this node's.
    GenesisMismatch,
    /// The node's meta replica has known no leader for 30 s, while the node
    /// holds or may hold replicas.
    MetaUnavailable,
    /// The node runs no meta replica in this run. It replaces every issue
    /// the view gives: the replicas keep only their voter checks.
    MetaDamaged,
    /// The node's view or the meta group's answer to its registration says
    /// it is removed. It replaces every other node issue and blocks
    /// neither readiness. The node's replicas keep their group checks.
    NodeRemoved,
    /// `raft.group_count` differs from the cluster's.
    GroupCountMismatch,
    /// The configured effective replication factor, `raft.placement.
    /// replication_factor` capped at the `raft.peers` count, differs from
    /// the cluster's.
    ReplicationFactorMismatch,
    /// The view gives the node the role `voter` or `incoming` in the group
    /// and no replica runs.
    MissingGroup,
    /// A replica runs or is held while the view gives the node no role in
    /// the group.
    UnplacedReplica,
    /// The view shows a move of a group in which it gives the node a role.
    /// It blocks maintenance on a replica that does not count as a voter
    /// too.
    MoveInProgress,
    DuplicateGroup,
    WrongNodeIdentity,
    RaftStopped,
    ApplyStopped,
    RecoveryBarrier,
    StoppedForOperator,
    JointMembership,
    /// The effective membership is not the placement's target voters with
    /// no learner.
    IncompleteVoterSet,
    /// The group's membership names a node that has no role in the group's
    /// placement, as a voter or a learner. No node dials a member that
    /// `raft.peers` does not list. The leader removes such a learner once
    /// the group is seeded or its voters equal the target, and such a voter
    /// only by a move or by leaving a joint configuration.
    UnplacedMember,
    LocalReplicaNotVoter,
    /// The replica has not applied the membership entry it holds committed.
    MembershipNotApplied,
    /// The replica's effective membership is an entry its group has not
    /// committed yet: the group's quorum decides it, not this node.
    MembershipUncommitted,
    /// The replica knows no leader of its group.
    LeaderUnknown,
    LeaderOutsideVoters,
    /// The replica has not acknowledged a leader of its group since it
    /// opened in this run, and a leader's append reached it lately or it
    /// opened less than the contact grace ago
    /// ([`LeaderAcknowledgement::Awaiting`]).
    LeaderNotAcknowledged,
    NotApplied,
    ApplyLag,
    /// The node leads a moving group whose reconciler made no progress
    /// for five minutes (`ReconcileStatus::progress_ms`).
    MoveStalled,
    /// An issue a newer server of the same minor version reports that this
    /// build does not know. It blocks both readinesses.
    #[serde(other)]
    Unknown,
}

impl RaftMaintenanceIssue {
    /// Whether the issue keeps the node from serving, on a replica that
    /// counts as a voter in the role `role`, `None` for a node issue or a
    /// replica outside the inventory.
    fn blocks_serving(&self, role: Option<crate::placement::ReplicaRole>) -> bool {
        match self {
            Self::PlacementUnknown
            | Self::GroupCountMismatch
            | Self::DuplicateGroup
            | Self::WrongNodeIdentity
            | Self::RaftStopped
            | Self::RecoveryBarrier
            | Self::StoppedForOperator
            | Self::LocalReplicaNotVoter
            | Self::MembershipNotApplied
            | Self::LeaderNotAcknowledged
            | Self::NotApplied
            | Self::ApplyLag
            | Self::Unknown => true,
            // Only a voter's missing replica: an incoming one is a learner.
            Self::MissingGroup => role != Some(crate::placement::ReplicaRole::Incoming),
            // A stopped group answers its own requests with a typed 503
            // while the node serves the others.
            Self::PlacementNotBootstrapped
            | Self::GenesisMismatch
            | Self::MetaUnavailable
            | Self::MetaDamaged
            | Self::NodeRemoved
            | Self::ReplicationFactorMismatch
            | Self::UnplacedReplica
            | Self::MoveInProgress
            | Self::JointMembership
            | Self::IncompleteVoterSet
            | Self::UnplacedMember
            | Self::MoveStalled
            | Self::ApplyStopped => false,
            // The group's state, decided by its quorum on other nodes: a
            // group whose quorum is lost elsewhere never takes a node out of
            // service. They block maintenance.
            Self::MembershipUncommitted | Self::LeaderUnknown | Self::LeaderOutsideVoters => false,
        }
    }

    /// Whether the issue keeps a second disruption from being safe.
    fn blocks_ready(&self) -> bool {
        !matches!(
            self,
            Self::MetaUnavailable | Self::MetaDamaged | Self::NodeRemoved
        )
    }

    /// Whether the issue is one a replica that does not count as a voter
    /// reports: such a replica is checked only for being stopped, and
    /// those checks block nothing while the report lists the replica as
    /// not counting (`RaftMaintenanceReport::replica`).
    fn of_a_non_voter(&self) -> bool {
        matches!(self, Self::RaftStopped | Self::ApplyStopped)
    }
}

/// What a maintenance report says of the node's placement.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodePlacementReport {
    /// The stage of the node's latest view.
    pub view: crate::placement::ClusterStage,
    /// The last meta entry the view includes, `null` for an empty view.
    #[serde(deserialize_with = "required_option")]
    pub applied: Option<crate::placement::MetaLogId>,
    /// The node's role in meta's effective membership, `null` while no meta
    /// replica runs.
    #[serde(deserialize_with = "required_option")]
    pub meta_role: Option<crate::placement::MetaRole>,
    /// The meta leader the node's meta replica knows.
    #[serde(deserialize_with = "required_option")]
    pub meta_leader: Option<crate::placement::NodeId>,
    /// The node's lifecycle in the bootstrapped view.
    #[serde(deserialize_with = "required_option")]
    pub lifecycle: Option<crate::placement::NodeLifecycle>,
    /// The meta group's last answer to the node's registration in this
    /// run, `null` before one or after a refusal.
    #[serde(deserialize_with = "required_option")]
    pub registration: Option<crate::placement::Registered>,
}

/// `raft_maintenance` of readiness and metrics, schema version 2: a node's
/// replicas checked against its placement view (the inventory) and their
/// effective memberships (the voter checks).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftMaintenanceReport {
    pub version: SchemaVersion<2>,
    pub node_id: u64,
    pub lag_tolerance: u64,
    /// `null` on a Raft node without a meta runtime.
    #[serde(deserialize_with = "required_option")]
    pub placement: Option<NodePlacementReport>,
    /// The groups in which the bootstrapped view gives the node a role.
    /// Empty before a bootstrapped view and while meta is damaged.
    pub expected_groups: BTreeMap<u32, crate::placement::ExpectedReplica>,
    /// The replicas the node holds or runs that the bootstrapped view gives
    /// no role.
    pub unplaced: BTreeMap<u32, crate::placement::UnplacedReplica>,
    pub node_issues: Vec<RaftMaintenanceIssue>,
    pub group_issues: BTreeMap<u32, Vec<RaftMaintenanceIssue>>,
}

impl RaftMaintenanceReport {
    /// Local serving eligibility. A node with no group is eligible.
    /// Maintenance ([`Self::ready`]) also requires the full placed voter
    /// set, no member outside the placement and no stopped group.
    pub fn serving_ready(&self) -> bool {
        self.eligible(|issue, role| issue.blocks_serving(role))
    }

    /// Whether a second disruption is safe while this node is down: no
    /// issue blocks it. A node with no group is ready.
    pub fn ready(&self) -> bool {
        self.eligible(|issue, _role| issue.blocks_ready())
    }

    fn eligible(
        &self,
        blocks: impl Fn(&RaftMaintenanceIssue, Option<crate::placement::ReplicaRole>) -> bool,
    ) -> bool {
        !self.node_issues.iter().any(|issue| blocks(issue, None))
            && !self.group_issues.iter().any(|(group, issues)| {
                let (role, counts) = self.replica(*group);
                issues
                    .iter()
                    .any(|issue| blocks(issue, role) && (counts || !issue.of_a_non_voter()))
            })
    }

    /// The node's role in `group` and whether its replica counts as a
    /// voter. A replica in neither map counts, so its issues block: before
    /// a bootstrapped view and while meta is damaged the maps list no
    /// replica, and a stopped replica blocks as a voter's would.
    fn replica(&self, group: u32) -> (Option<crate::placement::ReplicaRole>, bool) {
        match (self.expected_groups.get(&group), self.unplaced.get(&group)) {
            (Some(expected), _) => (Some(expected.role), expected.counts_as_voter),
            (None, Some(unplaced)) => (None, unplaced.counts_as_voter),
            (None, None) => (None, true),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftGroupMaintenanceState {
    pub running: bool,
    pub recovery_ready: bool,
    pub accepting_transfers: bool,
    pub membership_joint: bool,
    #[serde(deserialize_with = "Option::deserialize")]
    pub membership_log_index: Option<u64>,
    pub stopped_for_operator: bool,
    /// Whether the replica acknowledges its group's leader again since it
    /// opened in this run.
    pub leader_acknowledgement: LeaderAcknowledgement,
}

/// Whether a replica acknowledges its group's leader since it opened in
/// this run: the restart half of serving readiness. A node is ready only
/// once none of its replicas that count as voters is `awaiting`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LeaderAcknowledgement {
    /// The replica has not acknowledged a leader in this run, and a
    /// leader's append reached it lately or it opened a short while ago.
    #[default]
    Awaiting,
    /// In this run the replica accepted a leader's append that took its log
    /// to the leader's commit index, so the leader counts it toward its
    /// quorum, or it leads with a live quorum.
    Acknowledged,
    /// The replica has not acknowledged a leader in this run, and for the
    /// contact grace since it opened no leader's append reached it: its
    /// group has no leader that could count it.
    NoLeaderContact,
}

/// One fresh, outbound ReadIndex confirmation bound to its committed leader.
/// Callers must wait for every required replica to apply that prefix.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct QuorumPrefix {
    pub raft_group_id: u32,
    pub leader_id: u64,
    pub leader_term: u64,
    pub required_applied_index: u64,
}

/// A group's recovery gate on this replica, as status reports show it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecoveryGateStatus {
    /// The replica votes and campaigns.
    Open,
    /// Gated; no leader has confirmed a barrier yet.
    AwaitingBarrier,
    /// Gated, and for the configured stall timeout no leader confirmed a barrier
    /// and nothing was applied: the group waits for an operator to accept
    /// the loss of the unsynced tail.
    Stalled,
    /// Gated; a leader confirmed a barrier and the replica catches up.
    CatchingUp,
    /// A recovery plan holds the replica: it votes only for the plan's
    /// leader until the plan's history event applies (#581 section 4.5).
    Planned,
    /// A recovery plan elects this replica: it campaigns and votes for no
    /// other candidate until the plan's history event applies.
    LeadsPlan,
    /// The replica took a plan that cuts its log and its group restarts to
    /// run the cut: it votes for no one and takes no replication.
    Cutting,
}

impl RecoveryGateStatus {
    pub fn is_stalled(self) -> bool {
        self == Self::Stalled
    }
}

/// A Raft group of either plane as admin JSON names it: the meta group as
/// `"meta"`, a data group by its id, a number. As a JSON object key the id
/// is a string, like every key. The kernel's form is
/// `ursula_shard::RaftTarget`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RaftTargetKey {
    Data(u32),
    Meta,
}

/// The admin JSON name of the meta group.
const META_KEY: &str = "meta";

/// `meta`, or the group id: the key's JSON form, as an admin route names it.
impl std::fmt::Display for RaftTargetKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Data(group) => write!(f, "{group}"),
            Self::Meta => f.write_str(META_KEY),
        }
    }
}

impl Serialize for RaftTargetKey {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Data(group) => serializer.serialize_u32(*group),
            Self::Meta => serializer.serialize_str(META_KEY),
        }
    }
}

impl<'de> Deserialize<'de> for RaftTargetKey {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;

        impl serde::de::Visitor<'_> for Visitor {
            type Value = RaftTargetKey;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("\"meta\" or a raft group id")
            }

            fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<Self::Value, E> {
                u32::try_from(value)
                    .map(RaftTargetKey::Data)
                    .map_err(|_overflow| {
                        E::invalid_value(serde::de::Unexpected::Unsigned(value), &self)
                    })
            }

            fn visit_i64<E: serde::de::Error>(self, value: i64) -> Result<Self::Value, E> {
                u32::try_from(value)
                    .map(RaftTargetKey::Data)
                    .map_err(|_overflow| {
                        E::invalid_value(serde::de::Unexpected::Signed(value), &self)
                    })
            }

            /// `"meta"`, or a group id as an object key carries it.
            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
                if value == META_KEY {
                    return Ok(RaftTargetKey::Meta);
                }
                value
                    .bytes()
                    .all(|byte| byte.is_ascii_digit())
                    .then(|| value.parse().ok())
                    .flatten()
                    .map(RaftTargetKey::Data)
                    .ok_or_else(|| E::invalid_value(serde::de::Unexpected::Str(value), &self))
            }
        }

        deserializer.deserialize_any(Visitor)
    }
}

/// The recovery gates of this node's replicas that are not open, the meta
/// replica's under `"meta"`, and the groups among them that stalled.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryGatesReport {
    pub gated: BTreeMap<RaftTargetKey, RecoveryGateStatus>,
    pub stalled: Vec<RaftTargetKey>,
}
impl RecoveryGatesReport {
    pub fn new(gates: BTreeMap<RaftTargetKey, RecoveryGateStatus>) -> Self {
        let gated: BTreeMap<_, _> = gates
            .into_iter()
            .filter(|(_, status)| *status != RecoveryGateStatus::Open)
            .collect();
        let stalled = gated
            .iter()
            .filter(|(_, status)| status.is_stalled())
            .map(|(group, _)| *group)
            .collect();
        Self { gated, stalled }
    }
}

/// What a node's last cluster-egress probe found (`governance.cluster_probe`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EgressProbeStatus {
    /// The node has not probed: its gate is off, or it votes in no group
    /// with a peer that `raft.peers` lists.
    Unprobed,
    /// Enough peers answered for a quorum of every group the node votes in.
    Clean,
    /// Too few peers answered for a quorum of some group the node votes in.
    Degraded,
}

/// Answer of `GET /__ursula/leadership-shed`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeadershipShedStatus {
    /// The answering node's `server.cluster_id`. A poller trusts only an
    /// answer of its own cluster.
    pub cluster_id: ursula_headers::ClusterId,
    pub bits: u8,
    pub state: String,
    pub should_accept_transfer: bool,
    pub should_campaign: bool,
    pub recovery_barriers_ready: bool,
    pub should_shed_current_leaders: bool,
    /// The replicas whose group's leadership the node may take from a
    /// leader now, the meta replica's as `"meta"`: each one the node's
    /// policy and the replica's own state admit (it may campaign and
    /// acknowledged a leader of its group in this run), none while the node
    /// takes no planned handoff. A leader hands a leadership only to a
    /// replica listed here, and the replica checks the same rule when the
    /// transfer arrives.
    pub takes_leadership: BTreeSet<RaftTargetKey>,
    /// The recovery gate of every replica the node runs with one, open
    /// gates included, the meta replica's under `"meta"`. A group the map
    /// leaves out has no running gated replica on the node. A leader
    /// promotes a learner only while this map shows its gate `open`.
    pub recovery_gates: BTreeMap<RaftTargetKey, RecoveryGateStatus>,
    /// How many data groups the node leads. The leadership balancer reads
    /// its peers' counts here.
    pub leader_count: u32,
    /// Whether the node is serving-ready, as `GET /__ursula/ready` answers.
    /// The leadership balancer moves leaderships only to serving-ready
    /// nodes, so it pulls none onto a node that restarted before its
    /// replicas caught up with their leaders.
    pub serving_ready: bool,
    /// What the node's last cluster-egress probe found. A node whose own
    /// probe is degraded sheds its leaderships only while a peer answers
    /// `clean`, a node that can do better.
    pub egress: EgressProbeStatus,
}
/// Answer of `POST /__ursula/backup/group/{group}/import`. The import is a
/// history event keyed by the backup's BLAKE3 digest (#581 section 4.4): a
/// repeat of an import the group already holds answers `already: true` and
/// changes nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackupImportResponse {
    pub buckets: u64,
    pub streams: u64,
    pub group_commit_index: u64,
    /// The id of the history the import started: every restored stream has
    /// a new token, and every restored producer record is history-fenced.
    pub history: HistoryId,
    /// The group already held this import.
    pub already: bool,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackupInfo {
    pub format_version: u32,
    pub raft_group_count: u32,
}
/// Answer of `POST /__ursula/backup/group/{group}/cold-check`, whose body is
/// one backup group object: whether the answering node's cold store holds
/// every cold object the group references. `ursulactl restore` asks it for
/// every group before the first import. A group that already holds the backup
/// answers with both counts at zero.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupColdCheck {
    pub raft_group_id: u32,
    /// Distinct cold objects the group references, index pages included.
    pub referenced_objects: u64,
    /// How many of them the cold store does not hold.
    pub missing_objects: u64,
    /// Some missing keys, relative to `storage.cold.root`.
    pub missing_sample: Vec<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotResponse {
    pub raft_group_id: u32,
    pub snapshot_index: Option<u64>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PurgeResponse {
    pub raft_group_id: u32,
    pub purged_index: Option<u64>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PurgeQuery {
    pub upto: u64,
}

/// Shared operational metrics. Diagnostic extensions are intentionally ignored
/// by readers, so new server diagnostics cannot break maintenance tooling.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeMetrics {
    /// The node's `server.cluster_id` (`Ursula-Cluster-Id`): every node of
    /// one deployment reports the same.
    pub cluster_id: ursula_headers::ClusterId,
    pub process_incarnation: crate::placement::ProcessIncarnation,
    #[serde(deserialize_with = "Option::deserialize")]
    pub process_node_id: Option<u64>,
    #[serde(rename = "raft_groups")]
    pub groups: Vec<RaftGroupMetrics>,
    /// This node's meta replica, `null` when it runs none. Apart from
    /// `raft_groups`, where its group 0 would meet data group 0.
    #[serde(deserialize_with = "Option::deserialize")]
    pub meta: Option<RaftGroupMetrics>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub raft_maintenance: Option<RaftMaintenanceReport>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftGroupMetrics {
    pub raft_group_id: u64,
    pub node_id: u64,
    pub current_term: u64,
    #[serde(deserialize_with = "Option::deserialize")]
    pub current_leader: Option<u64>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub committed_index: Option<u64>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub last_applied_index: Option<u64>,
    pub voter_ids: Vec<u64>,
    /// The voter configs of the effective membership: one, or two while a
    /// change is joint. A recovery plan needs a majority of each (#613).
    pub voter_configs: Vec<BTreeSet<u64>>,
    /// The voter configs of the membership the replica keeps when a
    /// recovery plan cuts its log back to its committed entry: the
    /// effective one once it is committed, else the one before it.
    pub committed_voter_configs: Vec<BTreeSet<u64>>,
    pub learner_ids: Vec<u64>,
    pub maintenance: RaftGroupMaintenanceState,
    #[serde(deserialize_with = "Option::deserialize")]
    pub last_log_index: Option<u64>,
    /// The term of the last log entry, `null` only for an empty log. With
    /// `last_log_index` it is the last log id an election compares.
    #[serde(deserialize_with = "Option::deserialize")]
    pub last_log_term: Option<u64>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub committed_term: Option<u64>,
    /// The node that led the term of the committed entry: with
    /// `committed_term` and `committed_index`, the entry's id.
    #[serde(deserialize_with = "Option::deserialize")]
    pub committed_node: Option<u64>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub last_applied_term: Option<u64>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub snapshot_term: Option<u64>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub snapshot_index: Option<u64>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub purged_term: Option<u64>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub purged_index: Option<u64>,
    pub log_bytes_since_snapshot: u64,
    pub log_entries_since_snapshot: u64,
    pub last_snapshot_bytes: u64,
    pub has_snapshot: bool,
    /// Set once a committed command failed to apply: the replica stopped.
    #[serde(deserialize_with = "Option::deserialize")]
    pub apply_failure: Option<ApplyFailure>,
    /// The history event this replica applied last (#581 section 4.3),
    /// `null` before the group's genesis.
    #[serde(deserialize_with = "Option::deserialize")]
    pub history: Option<RaftGroupHistory>,
    /// The recovery plan this replica holds until its history event
    /// applies (#581 section 4.5).
    #[serde(deserialize_with = "Option::deserialize")]
    pub recovery: Option<RaftGroupRecovery>,
    /// The replica's recovery gate for this group: `open` when it has none.
    pub recovery_gate: RecoveryGateStatus,
    /// The replica leads the group, and a quorum acknowledged it within the
    /// last 3 seconds. A leader that lost its quorum stays a leader in its
    /// own metrics; this says it is not live (m2, #581 review).
    pub leads_live: bool,
    /// What the replica's membership reconcile shell does: on a leader, the
    /// step it takes toward the group's placement, or why it waits. `null`
    /// for a replica that runs no shell, such as one stopped by an apply
    /// failure.
    #[serde(deserialize_with = "Option::deserialize")]
    pub reconcile: Option<crate::placement::ReconcileStatus>,
    /// The replica lost its vote and holds no vote floor yet: it refuses
    /// every recovery plan (`missing_vote_floor`) until a live leader's
    /// barrier proves a vote, so a plan never counts it.
    pub needs_vote_floor: bool,
}

/// The history event a replica applied last.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftGroupHistory {
    /// The log index of the entry that applied it. A recovery plan is
    /// satisfied on a replica once this is above the plan's point.
    pub event_index: u64,
    /// The group was restored from a backup.
    pub imported: bool,
}

/// A recovery plan a replica holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftGroupRecovery {
    pub leader: u64,
    pub point: u64,
    /// The plan term members require on the leader's vote requests.
    pub leader_term: u64,
    /// The plan's cut has not run yet.
    pub cut_pending: bool,
}
impl RaftGroupMetrics {
    pub fn participation_ready(&self) -> bool {
        let health = &self.maintenance;
        self.apply_failure.is_none()
            && health.running
            && health.recovery_ready
            && !health.membership_joint
            && !health.stopped_for_operator
            && health.membership_log_index.is_some()
            && self.last_applied_index >= health.membership_log_index
            && self.committed_index.is_some()
    }
}

#[cfg(test)]
mod metrics_contract_tests {
    use super::*;

    fn complete() -> NodeMetrics {
        NodeMetrics {
            cluster_id: ursula_headers::ClusterId::new("prod-eu-1").unwrap(),
            process_incarnation: crate::placement::ProcessIncarnation {
                root: crate::placement::RootId::new(std::num::NonZeroU64::MIN),
                run: 1,
                nonce: 2,
            },
            process_node_id: Some(1),
            meta: None,
            raft_maintenance: Some(super::serving_readiness_tests::report()),
            groups: vec![RaftGroupMetrics {
                raft_group_id: 0,
                node_id: 1,
                current_term: 1,
                current_leader: Some(1),
                committed_index: Some(5),
                last_applied_index: Some(5),
                voter_ids: vec![1],
                voter_configs: vec![BTreeSet::from([1])],
                committed_voter_configs: vec![BTreeSet::from([1])],
                learner_ids: vec![],
                maintenance: RaftGroupMaintenanceState {
                    running: true,
                    recovery_ready: true,
                    accepting_transfers: true,
                    membership_joint: false,
                    membership_log_index: Some(0),
                    stopped_for_operator: false,
                    leader_acknowledgement: LeaderAcknowledgement::Acknowledged,
                },
                last_log_index: Some(5),
                last_log_term: Some(1),
                committed_term: Some(1),
                committed_node: Some(1),
                last_applied_term: Some(1),
                snapshot_term: None,
                snapshot_index: None,
                purged_term: None,
                purged_index: None,
                log_bytes_since_snapshot: 0,
                log_entries_since_snapshot: 0,
                last_snapshot_bytes: 0,
                has_snapshot: false,
                apply_failure: None,
                history: None,
                recovery: None,
                recovery_gate: RecoveryGateStatus::Open,
                leads_live: false,
                reconcile: None,
                needs_vote_floor: false,
            }],
        }
    }

    #[test]
    fn every_emitted_operational_field_is_required() {
        let wire = serde_json::to_value(complete()).unwrap();
        for path in [
            "",
            "/raft_groups/0",
            "/raft_groups/0/maintenance",
            "/raft_maintenance",
        ] {
            for key in wire.pointer(path).unwrap().as_object().unwrap().keys() {
                let mut damaged = wire.clone();
                damaged
                    .pointer_mut(path)
                    .unwrap()
                    .as_object_mut()
                    .unwrap()
                    .remove(key);
                let error = serde_json::from_value::<NodeMetrics>(damaged).unwrap_err();
                assert!(error.is_data(), "missing {path}/{key}: {error}");
            }
        }
    }

    #[test]
    fn null_is_only_accepted_for_explicitly_nullable_fields() {
        let wire = serde_json::to_value(complete()).unwrap();
        for path in [
            "/process_incarnation",
            "/raft_groups",
            "/raft_groups/0/current_term",
            "/raft_groups/0/maintenance",
            "/raft_groups/0/voter_ids",
            "/raft_groups/0/voter_configs",
            "/raft_groups/0/committed_voter_configs",
            "/raft_groups/0/has_snapshot",
            "/raft_groups/0/log_bytes_since_snapshot",
            "/raft_groups/0/log_entries_since_snapshot",
            "/raft_groups/0/last_snapshot_bytes",
        ] {
            let mut damaged = wire.clone();
            *damaged.pointer_mut(path).unwrap() = serde_json::Value::Null;
            assert!(
                serde_json::from_value::<NodeMetrics>(damaged)
                    .unwrap_err()
                    .is_data(),
                "{path}"
            );
        }
        let mut nullable = complete();
        nullable.process_node_id = None;
        nullable.raft_maintenance = None;
        nullable.groups[0].committed_index = None;
        let decoded: NodeMetrics =
            serde_json::from_value(serde_json::to_value(nullable).unwrap()).unwrap();
        assert!(!decoded.groups[0].participation_ready());
    }

    #[test]
    fn diagnostic_extensions_do_not_participate_in_operational_decoding() {
        let mut wire = serde_json::to_value(complete()).unwrap();
        wire["wal_recovery"] =
            serde_json::json!({"fsync":"future-policy", "previous_run":"future-variant"});
        wire["runtime_future_counter"] = serde_json::json!({"arbitrary": [1,2]});
        let decoded: NodeMetrics = serde_json::from_value(wire).unwrap();
        assert!(decoded.groups[0].participation_ready());
        assert!(decoded.raft_maintenance.unwrap().ready());
    }

    #[test]
    fn schema_versions_are_validated_at_the_wire_boundary() {
        assert_eq!(
            SchemaVersion::<2>::try_from(1),
            Err(UnsupportedSchemaVersion {
                expected: 2,
                observed: 1
            })
        );
        let mut wire = serde_json::to_value(complete()).unwrap();
        wire["raft_maintenance"]["version"] = serde_json::json!(1);
        assert!(
            serde_json::from_value::<NodeMetrics>(wire)
                .unwrap_err()
                .is_data()
        );
    }
}

/// Local serving health, distinct from complete maintenance redundancy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ServingReadinessReason {
    /// Another process may answer as this node: the meta group binds this
    /// node id to another root or released this one, or a peer saw a newer
    /// run of this root. The process takes part in nothing again until it
    /// exits.
    Superseded,
    /// No probe of the WAL disk synced within `raft.wal.lease`: the node
    /// takes part in no Raft traffic until one does.
    DiskLeaseLost,
    /// The meta group binds this node id to another root than the unbound
    /// one this node runs on: its data replicas grant no vote and keep
    /// their recovery gates closed until an operator releases that root
    /// and the predecessor wait from the binding ends. The placement status
    /// names it.
    RootRefused,
    /// This node's id is removed and its removal has not completed, and
    /// this node runs on an unbound root: its data replicas grant no vote
    /// and keep their recovery gates closed until the meta leader marks the
    /// id vacant, and the node then binds with no restart. The placement
    /// status names it, and the meta leader's report what the removal waits
    /// for.
    RemovalPending,
    /// A process of an earlier run of this root may still run: this node
    /// grants no vote and opens no recovery gate until the wait ends.
    PredecessorWait,
    FormatEpochMismatch,
    WalDiskPressure,
    RecoveryStalled,
    RecoveryGateClosed,
    RaftReplicaUnready,
    /// A reason a newer server of the same minor version reports that this
    /// build does not know. The response status still decides readiness.
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServingReadiness {
    pub ready: bool,
    #[serde(deserialize_with = "Option::deserialize")]
    pub reason: Option<ServingReadinessReason>,
    /// The node's `server.cluster_id`.
    pub cluster_id: ursula_headers::ClusterId,
    /// Configured peers whose Raft traffic was refused for another cluster
    /// id within the last minute, either way. Never a `reason` and never a
    /// cause of unreadiness: a misconfigured node must not take its healthy
    /// peers out of service, nor hide why a node is unready.
    pub peer_cluster_mismatches: Vec<PeerClusterMismatch>,
    pub format_epoch_mismatch: bool,
    pub recovery_barriers_ready: bool,
    #[serde(deserialize_with = "Option::deserialize")]
    pub raft_maintenance: Option<RaftMaintenanceReport>,
    pub recovery_stalled_groups: Vec<u32>,
    pub wal_disk_pressure: bool,
    pub wal_available_bytes: u64,
    pub wal_min_available_bytes: u64,
    pub wal_resume_available_bytes: u64,
    pub wal_disk_stat_errors: u64,
}

/// A configured peer seen with another cluster id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerClusterMismatch {
    pub node_id: u64,
    /// The cluster id the peer sent or answered with.
    pub cluster_id: ursula_headers::ClusterId,
}

#[cfg(test)]
mod serving_readiness_tests {
    use super::*;

    #[test]
    fn readiness_reasons_keep_their_wire_names_and_unknown_reasons_decode() {
        for (reason, name) in [
            (
                ServingReadinessReason::FormatEpochMismatch,
                "format_epoch_mismatch",
            ),
            (ServingReadinessReason::WalDiskPressure, "wal_disk_pressure"),
            (ServingReadinessReason::DiskLeaseLost, "disk_lease_lost"),
            (ServingReadinessReason::Superseded, "superseded"),
            (ServingReadinessReason::RootRefused, "root_refused"),
            (ServingReadinessReason::RemovalPending, "removal_pending"),
            (ServingReadinessReason::PredecessorWait, "predecessor_wait"),
            (ServingReadinessReason::RecoveryStalled, "recovery_stalled"),
            (
                ServingReadinessReason::RecoveryGateClosed,
                "recovery_gate_closed",
            ),
            (
                ServingReadinessReason::RaftReplicaUnready,
                "raft_replica_unready",
            ),
        ] {
            assert_eq!(serde_json::to_value(&reason).unwrap(), name);
            assert_eq!(
                serde_json::from_value::<ServingReadinessReason>(name.into()).unwrap(),
                reason
            );
        }
        let newer: ServingReadinessReason =
            serde_json::from_str("\"reason_from_a_newer_server\"").unwrap();
        assert_eq!(newer, ServingReadinessReason::Unknown);
    }

    use crate::placement::ClusterStage;
    use crate::placement::ExpectedReplica;
    use crate::placement::MembershipAnswer;
    use crate::placement::MetaLogId;
    use crate::placement::MetaRole;
    use crate::placement::NodeId;
    use crate::placement::NodeLifecycle;
    use crate::placement::NodeRecord;
    use crate::placement::PlacementEpoch;
    use crate::placement::RaftLogId;
    use crate::placement::Registered;
    use crate::placement::ReplicaRole;
    use crate::placement::RootId;
    use crate::placement::RootSlot;
    use crate::placement::TeardownStage;
    use crate::placement::UnplacedReplica;
    use crate::placement::VoterSet;

    /// A ready report of node 1, whose every field has a distinct value:
    /// group 0 placed on {1, 2, 3} and group 5 held without a role.
    pub(super) fn report() -> RaftMaintenanceReport {
        let log = |term, index| RaftLogId {
            term,
            leader: NodeId::new(2),
            index,
        };
        RaftMaintenanceReport {
            version: SchemaVersion,
            node_id: 1,
            lag_tolerance: 16,
            placement: Some(NodePlacementReport {
                view: ClusterStage::Bootstrapped,
                applied: Some(MetaLogId::new(log(3, 40))),
                meta_role: Some(MetaRole::Learner),
                meta_leader: Some(NodeId::new(2)),
                lifecycle: Some(NodeLifecycle::Cordoned),
                registration: Some(Registered::Referenced(NodeRecord {
                    lifecycle: NodeLifecycle::Active,
                    since_ms: 7,
                    root: RootSlot::Bound(RootId::new(std::num::NonZeroU64::MIN)),
                })),
            }),
            expected_groups: BTreeMap::from([(0, ExpectedReplica {
                role: ReplicaRole::Voter,
                since: PlacementEpoch::new(MetaLogId::new(log(1, 9))),
                target: VoterSet::new(BTreeSet::from([1, 2, 3].map(NodeId::new))).unwrap(),
                counts_as_voter: true,
            })]),
            unplaced: BTreeMap::from([(5, UnplacedReplica {
                counts_as_voter: false,
                last_answer: Some(MembershipAnswer::NotMember),
                stage: Some(TeardownStage::Fence),
            })]),
            node_issues: vec![],
            group_issues: BTreeMap::new(),
        }
    }

    /// Report v2 is admin JSON: its golden form pins every field's name and
    /// encoding, and every `Option` field is required, also when `null`.
    #[test]
    fn report_v2_keeps_its_wire_form_and_refuses_a_missing_field() {
        let report = report();
        let wire = serde_json::to_value(&report).unwrap();
        assert_eq!(
            wire,
            serde_json::json!({
                "version": 2, "node_id": 1, "lag_tolerance": 16,
                "placement": {
                    "view": "bootstrapped",
                    "applied": {"term": 3, "leader": 2, "index": 40},
                    "meta_role": "learner",
                    "meta_leader": 2,
                    "lifecycle": "cordoned",
                    "registration": {"referenced": {
                        "lifecycle": "active", "since_ms": 7,
                        "root": {"bound": "0000000000000001"}
                    }}
                },
                "expected_groups": {"0": {
                    "role": "voter",
                    "since": {"term": 1, "leader": 2, "index": 9},
                    "target": [1, 2, 3],
                    "counts_as_voter": true
                }},
                "unplaced": {"5": {
                    "counts_as_voter": false, "last_answer": "not_member", "stage": "fence"
                }},
                "node_issues": [], "group_issues": {}
            })
        );
        assert_eq!(
            serde_json::from_value::<RaftMaintenanceReport>(wire.clone()).unwrap(),
            report
        );
        for (path, field) in [
            ("", "placement"),
            ("", "expected_groups"),
            ("", "unplaced"),
            ("/placement", "view"),
            ("/placement", "applied"),
            ("/placement", "meta_role"),
            ("/placement", "meta_leader"),
            ("/placement", "lifecycle"),
            ("/placement", "registration"),
            ("/expected_groups/0", "role"),
            ("/expected_groups/0", "since"),
            ("/expected_groups/0", "target"),
            ("/expected_groups/0", "counts_as_voter"),
            ("/unplaced/5", "counts_as_voter"),
            ("/unplaced/5", "last_answer"),
            ("/unplaced/5", "stage"),
        ] {
            let mut missing = wire.clone();
            missing
                .pointer_mut(path)
                .and_then(serde_json::Value::as_object_mut)
                .unwrap()
                .remove(field)
                .unwrap();
            assert!(
                serde_json::from_value::<RaftMaintenanceReport>(missing)
                    .unwrap_err()
                    .is_data(),
                "{path}/{field}"
            );
        }
        for (stage, name) in [
            (ClusterStage::MetaGenesis, "meta_genesis"),
            (ClusterStage::MetaCatchingUp, "meta_catching_up"),
            (ClusterStage::Registering, "registering"),
            (ClusterStage::FormationCut, "formation_cut"),
            (ClusterStage::Bootstrapped, "bootstrapped"),
        ] {
            assert_eq!(serde_json::to_value(stage).unwrap(), name);
        }
        for (role, name) in [
            (MetaRole::Voter, "voter"),
            (MetaRole::Learner, "learner"),
            (MetaRole::NotMember, "not_member"),
        ] {
            assert_eq!(serde_json::to_value(role).unwrap(), name);
        }
    }

    /// Which readiness each issue blocks (design 10's table): the bug each
    /// case catches is an issue that blocks the wrong readiness.
    #[test]
    fn each_issue_blocks_the_readiness_its_row_names() {
        use RaftMaintenanceIssue as Issue;
        // (issue, blocks serving, blocks ready) as a node issue.
        for (issue, serving, ready) in [
            (Issue::PlacementUnknown, true, true),
            (Issue::PlacementNotBootstrapped, false, true),
            (Issue::GenesisMismatch, false, true),
            (Issue::MetaUnavailable, false, false),
            (Issue::MetaDamaged, false, false),
            (Issue::NodeRemoved, false, false),
            (Issue::GroupCountMismatch, true, true),
            (Issue::ReplicationFactorMismatch, false, true),
            (Issue::Unknown, true, true),
        ] {
            let mut report = report();
            report.node_issues = vec![issue.clone()];
            assert_eq!(report.serving_ready(), !serving, "{issue:?}");
            assert_eq!(report.ready(), !ready, "{issue:?}");
        }
        // As an issue of group 0, whose replica counts as a voter.
        for (issue, serving) in [
            (Issue::IncompleteVoterSet, false),
            (Issue::UnplacedMember, false),
            (Issue::JointMembership, false),
            (Issue::ApplyStopped, false),
            (Issue::UnplacedReplica, false),
            (Issue::MoveInProgress, false),
            (Issue::MoveStalled, false),
            (Issue::LocalReplicaNotVoter, true),
            (Issue::RecoveryBarrier, true),
            (Issue::RaftStopped, true),
            (Issue::ApplyLag, true),
            (Issue::MembershipNotApplied, true),
            (Issue::MissingGroup, true),
            (Issue::MembershipUncommitted, false),
            (Issue::LeaderUnknown, false),
            (Issue::LeaderOutsideVoters, false),
            (Issue::LeaderNotAcknowledged, true),
            (Issue::NotApplied, true),
            (Issue::DuplicateGroup, true),
            (Issue::WrongNodeIdentity, true),
            (Issue::StoppedForOperator, true),
            (Issue::Unknown, true),
        ] {
            let mut report = report();
            report.group_issues.insert(0, vec![issue.clone()]);
            assert_eq!(report.serving_ready(), !serving, "{issue:?}");
            assert!(!report.ready(), "{issue:?}");
        }
        // An incoming replica's absence blocks only maintenance.
        let mut incoming = report();
        incoming.expected_groups.get_mut(&0).unwrap().role = ReplicaRole::Incoming;
        incoming.group_issues.insert(0, vec![Issue::MissingGroup]);
        assert!(incoming.serving_ready());
        assert!(!incoming.ready());
        // A replica that does not count blocks nothing by being stopped,
        // while an inventory issue of it still blocks maintenance.
        for group in [0, 5] {
            let mut non_voter = report();
            if let Some(expected) = non_voter.expected_groups.get_mut(&0) {
                expected.counts_as_voter = false;
            }
            for issue in [Issue::RaftStopped, Issue::ApplyStopped] {
                non_voter.group_issues.insert(group, vec![issue]);
                assert!(non_voter.serving_ready());
                assert!(non_voter.ready());
            }
            for issue in [Issue::UnplacedReplica, Issue::MoveInProgress] {
                non_voter.group_issues.insert(group, vec![issue]);
                assert!(non_voter.serving_ready());
                assert!(!non_voter.ready());
            }
            non_voter.group_issues.insert(group, vec![Issue::Unknown]);
            assert!(!non_voter.serving_ready());
        }
        // A replica in neither map counts: its stop blocks.
        let mut outside = report();
        outside.group_issues.insert(9, vec![Issue::RaftStopped]);
        assert!(!outside.serving_ready());
        assert_eq!(
            serde_json::to_value(Issue::MoveInProgress).unwrap(),
            serde_json::json!("move_in_progress")
        );
        // A node with no group is ready.
        let mut empty = report();
        empty.expected_groups.clear();
        empty.unplaced.clear();
        assert!(empty.serving_ready());
        assert!(empty.ready());
    }
}

/// Answer of `GET /__ursula/usage`: the per-bucket usage of each group the
/// answering node hosts, and the staged snapshot parts of the groups it
/// leads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageReport {
    pub version: SchemaVersion<2>,
    /// The answering node's id, when it has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<u64>,
    /// The unit of `committed_write_units`, in bytes.
    pub write_unit_bytes: u64,
    /// From replicated state, one entry per group the node hosts a replica
    /// of, in group order. A collector keeps, per group, the report with
    /// the highest `applied_index` ([`Self::bucket_usage`]).
    pub groups: Vec<GroupUsage>,
    /// How many Raft groups the cluster has, numbered from 0.
    pub raft_group_count: u32,
    /// The staged, unused snapshot parts of each group the node leads, in
    /// group order. Node-local, not replicated: a collector keeps, per
    /// group, the report of the highest term, and treats as partial a group
    /// whose counting has not finished or that no report names.
    #[serde(default)]
    pub staged_snapshot_parts: Vec<GroupStagedParts>,
}

/// Answer of `DELETE /__ursula/purge/{bucket}`: what the purge removed from
/// every Raft group, and whether the bucket's cold objects are gone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BucketPurgeReport {
    pub bucket: String,
    /// Streams the purge removed, across every group. A purge is
    /// idempotent, so it may undercount for a group: a purge that committed
    /// before a `503`, or through a leader candidate whose answer was lost
    /// before the next candidate repeated it, counts its streams nowhere.
    pub removed_streams: u64,
    /// The groups in which it removed a stream, ascending.
    pub groups_with_streams: Vec<u32>,
    /// Cold-GC entries the answering node's GC pass after the purge
    /// reclaimed, in the groups it hosts. Diagnostic only.
    pub cold_gc_entries_reclaimed: u64,
    /// Cold-GC entries every group still holds for the bucket, as a second
    /// purge after that pass read them.
    pub cold_gc_pending_entries: u64,
    /// No group holds a cold-GC entry of the bucket, the pass failed
    /// nowhere and `bucket_prefix_absent` holds.
    pub cold_gc_complete: bool,
    /// Why the GC pass or the erasure of the bucket's prefix failed.
    pub cold_gc_error: Option<String>,
    /// The cold store lists no object below `{bucket}/`.
    pub bucket_prefix_absent: bool,
    /// Every group the purge reached, ascending, with the entry that purged
    /// the bucket there. A usage consumer holds the purge complete once it
    /// read each group past it in the history it applied in.
    pub groups: Vec<GroupPurgeIndex>,
}

/// One group's usage in a [`UsageReport`], as the answering node's replica
/// applied it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupUsage {
    pub raft_group_id: u32,
    /// The index of the last entry the replica applied: of two reports of
    /// the group, the one with the higher index is the newer.
    pub applied_index: u64,
    pub buckets: BTreeMap<String, BucketUsageReport>,
}

/// One bucket's usage in a [`UsageReport`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BucketUsageReport {
    pub committed_append_bytes: u64,
    pub committed_records: u64,
    pub committed_write_units: u64,
    pub retained_bytes: u64,
    pub stream_count: u64,
    /// Summed body length of the latest visible snapshot of each of the
    /// bucket's live streams, as uploaded: the stored image, not the bytes
    /// published over time. Derived from applied state at read time, so a
    /// replaced body during its GC grace, staged parts (see
    /// `staged_snapshot_parts`) and Raft group snapshots do not count.
    /// Bounded by streams times 1 GiB, saturating.
    ///
    /// `None` means unknown, never zero: a node of 0.10.1 or later always
    /// reports `Some`, so `None` only comes from a report without the field,
    /// such as a 0.10.0 node's, or from a sum with such a part
    /// ([`Self::add`]). `None` is skipped when serialized, so an unknown
    /// value has the shape of a 0.10.0 report. A consumer must not bill
    /// `None` as `0`. The derived [`Default`] is `None` as well.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_bytes: Option<u64>,
}

impl BucketUsageReport {
    /// Adds `other`'s counters and gauges to these. `snapshot_bytes` stays
    /// known only when both are known: the saturating sum of two `Some`,
    /// otherwise `None`, so a sum with an unknown part is unknown.
    pub fn add(&mut self, other: &Self) {
        self.committed_append_bytes = self
            .committed_append_bytes
            .saturating_add(other.committed_append_bytes);
        self.committed_records = self
            .committed_records
            .saturating_add(other.committed_records);
        self.committed_write_units = self
            .committed_write_units
            .saturating_add(other.committed_write_units);
        self.retained_bytes = self.retained_bytes.saturating_add(other.retained_bytes);
        self.stream_count = self.stream_count.saturating_add(other.stream_count);
        self.snapshot_bytes = match (self.snapshot_bytes, other.snapshot_bytes) {
            (Some(ours), Some(theirs)) => Some(ours.saturating_add(theirs)),
            _ => None,
        };
    }
}

/// The staged snapshot parts of one group, as its leader counts them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupStagedParts {
    pub raft_group_id: u32,
    /// The Raft term the answering node leads the group in.
    pub term: u64,
    /// The leader finished its listing of the group's parts. Until then
    /// `bytes` holds only what it counted so far.
    pub counting_finished: bool,
    /// Bytes of staged, unused parts per bucket.
    pub bytes: BTreeMap<String, u64>,
}

impl UsageReport {
    /// The usage per bucket across `reports`, one per node, as a collector
    /// sums it: for each group the report with the highest `applied_index`
    /// counts, and `false` beside the sum when no report names one of the
    /// cluster's groups. Of two reports at the same `applied_index`, which
    /// describe the same applied state, the one that carries
    /// `snapshot_bytes` for every bucket counts, whatever their order.
    pub fn bucket_usage(reports: &[Self]) -> (BTreeMap<String, BucketUsageReport>, bool) {
        fn knows_snapshot_bytes(group: &GroupUsage) -> bool {
            group
                .buckets
                .values()
                .all(|usage| usage.snapshot_bytes.is_some())
        }
        let mut newest = BTreeMap::<u32, &GroupUsage>::new();
        for group in reports.iter().flat_map(|report| &report.groups) {
            let newer = match newest.get(&group.raft_group_id) {
                None => true,
                Some(seen) => {
                    group.applied_index > seen.applied_index
                        || (group.applied_index == seen.applied_index
                            && knows_snapshot_bytes(group)
                            && !knows_snapshot_bytes(seen))
                }
            };
            if newer {
                newest.insert(group.raft_group_id, group);
            }
        }
        let group_count = reports
            .iter()
            .map(|report| report.raft_group_count)
            .max()
            .unwrap_or(0);
        let complete = (0..group_count).all(|group| newest.contains_key(&group));
        let mut buckets = BTreeMap::<String, BucketUsageReport>::new();
        for (bucket_id, usage) in newest.values().flat_map(|group| &group.buckets) {
            // The first part starts the sum: the default's unknown
            // `snapshot_bytes` would make every sum unknown.
            match buckets.entry(bucket_id.clone()) {
                Entry::Vacant(entry) => {
                    entry.insert(*usage);
                }
                Entry::Occupied(mut entry) => entry.get_mut().add(usage),
            }
        }
        (buckets, complete)
    }

    /// The staged-part bytes per bucket across `reports`, one per node, as
    /// a collector sums them: for each group the report of the highest term
    /// counts, and `false` beside the sum when one of those has not finished
    /// counting, or when no report names one of the cluster's groups.
    pub fn staged_part_bytes(reports: &[Self]) -> (BTreeMap<String, u64>, bool) {
        let mut newest = BTreeMap::<u32, &GroupStagedParts>::new();
        for group in reports
            .iter()
            .flat_map(|report| &report.staged_snapshot_parts)
        {
            match newest.get(&group.raft_group_id) {
                Some(seen) if seen.term >= group.term => {}
                _ => {
                    newest.insert(group.raft_group_id, group);
                }
            }
        }
        let mut buckets = BTreeMap::<String, u64>::new();
        let group_count = reports
            .iter()
            .map(|report| report.raft_group_count)
            .max()
            .unwrap_or(0);
        let mut complete = (0..group_count).all(|group| newest.contains_key(&group));
        for group in newest.values() {
            complete &= group.counting_finished;
            for (bucket_id, bytes) in &group.bytes {
                let total = buckets.entry(bucket_id.clone()).or_default();
                *total = total.saturating_add(*bytes);
            }
        }
        (buckets, complete)
    }
}

/// The most items, entries and bucket rows together, one group's page of
/// `POST /__ursula/usage/streams` holds.
pub const MAX_STREAM_USAGE_GROUP_ENTRIES: u32 = 10_000;
/// The most items one answer of `POST /__ursula/usage/streams` holds over
/// all its groups. An entry takes about 470 B of JSON at short ids and
/// small counters, so a full answer about 9 MiB. At most it takes about
/// 1.4 KiB, with 20-digit counters and a stream id of control characters
/// that JSON escapes into six bytes each, and a listed group's header about
/// 0.6 KiB, so an answer holds at most about 29 MiB: 20,000 such entries
/// and the headers of up to 4,096 groups.
pub const MAX_STREAM_USAGE_ANSWER_ITEMS: u32 = 20_000;

/// A history id: 16 lowercase hex digits, never zero. The one JSON encoding
/// of a history id, in the usage export and in
/// [`BackupImportResponse::history`], and one that a JavaScript `Number`
/// does not round. Its order is the ids' values, so that it keys a map:
/// it says nothing about which history came first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct HistoryId(std::num::NonZeroU64);

/// Why a string is not a [`HistoryId`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum InvalidHistoryId {
    #[error("a history id is 16 lowercase hex digits")]
    NotSixteenHexDigits,
    #[error("a history id is never 0")]
    Zero,
}

impl HistoryId {
    pub const fn new(id: std::num::NonZeroU64) -> Self {
        Self(id)
    }

    pub const fn get(self) -> std::num::NonZeroU64 {
        self.0
    }
}

impl From<std::num::NonZeroU64> for HistoryId {
    fn from(id: std::num::NonZeroU64) -> Self {
        Self(id)
    }
}

impl std::fmt::Display for HistoryId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:016x}", self.0)
    }
}

impl std::str::FromStr for HistoryId {
    type Err = InvalidHistoryId;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        if text.len() != 16
            || !text
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        {
            return Err(InvalidHistoryId::NotSixteenHexDigits);
        }
        let id = u64::from_str_radix(text, 16)
            .map_err(|_not_hex| InvalidHistoryId::NotSixteenHexDigits)?;
        std::num::NonZeroU64::new(id)
            .map(Self)
            .ok_or(InvalidHistoryId::Zero)
    }
}

impl TryFrom<String> for HistoryId {
    type Error = InvalidHistoryId;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        text.parse()
    }
}

impl From<HistoryId> for String {
    fn from(id: HistoryId) -> Self {
        id.to_string()
    }
}

/// The log id of a Raft entry. Ordered by `term`, then `index`: of two
/// answers of one group, the higher is the newer state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct UsageLogId {
    /// The term of the leader that wrote the entry.
    pub term: u64,
    /// The entry's index in the group's log.
    pub index: u64,
}

/// Items per group of a [`StreamUsageRequest`], 1 to
/// [`MAX_STREAM_USAGE_GROUP_ENTRIES`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "u32", into = "u32")]
pub struct UsageEntryLimit(std::num::NonZeroU32);

/// A `limit` of 0 or above [`MAX_STREAM_USAGE_GROUP_ENTRIES`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("limit {limit} is not 1 to {MAX_STREAM_USAGE_GROUP_ENTRIES}")]
pub struct UsageEntryLimitOutOfRange {
    pub limit: u32,
}

impl UsageEntryLimit {
    pub const fn get(self) -> std::num::NonZeroU32 {
        self.0
    }
}

impl TryFrom<u32> for UsageEntryLimit {
    type Error = UsageEntryLimitOutOfRange;

    fn try_from(limit: u32) -> Result<Self, Self::Error> {
        std::num::NonZeroU32::new(limit)
            .filter(|limit| limit.get() <= MAX_STREAM_USAGE_GROUP_ENTRIES)
            .map(Self)
            .ok_or(UsageEntryLimitOutOfRange { limit })
    }
}

impl From<UsageEntryLimit> for u32 {
    fn from(limit: UsageEntryLimit) -> Self {
        limit.0.get()
    }
}

/// The groups of a [`StreamUsageRequest`]: at least one, each named once,
/// at most [`crate::placement::MAX_GROUP_COUNT`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Vec<GroupUsageRequest>", into = "Vec<GroupUsageRequest>")]
pub struct UsageGroups(Vec<GroupUsageRequest>);

/// Why a request's `groups` is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum InvalidUsageGroups {
    #[error("a usage request names at least one group")]
    Empty,
    #[error("group {raft_group_id} is named twice")]
    Repeated { raft_group_id: u32 },
    #[error("{count} groups, above the most a cluster has, {max}")]
    TooMany { count: usize, max: u32 },
}

impl UsageGroups {
    pub fn as_slice(&self) -> &[GroupUsageRequest] {
        &self.0
    }

    pub fn into_inner(self) -> Vec<GroupUsageRequest> {
        self.0
    }
}

impl TryFrom<Vec<GroupUsageRequest>> for UsageGroups {
    type Error = InvalidUsageGroups;

    fn try_from(groups: Vec<GroupUsageRequest>) -> Result<Self, Self::Error> {
        if groups.is_empty() {
            return Err(InvalidUsageGroups::Empty);
        }
        let max = crate::placement::MAX_GROUP_COUNT;
        if usize::try_from(max).is_ok_and(|max| groups.len() > max) {
            return Err(InvalidUsageGroups::TooMany {
                count: groups.len(),
                max,
            });
        }
        let mut named = BTreeSet::new();
        for group in &groups {
            if !named.insert(group.raft_group_id) {
                return Err(InvalidUsageGroups::Repeated {
                    raft_group_id: group.raft_group_id,
                });
            }
        }
        Ok(Self(groups))
    }
}

impl From<UsageGroups> for Vec<GroupUsageRequest> {
    fn from(groups: UsageGroups) -> Self {
        groups.0
    }
}

/// Body of `POST /__ursula/usage/streams`, the per-stream usage export.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamUsageRequest {
    /// Always 1.
    pub version: SchemaVersion<1>,
    /// The groups to read, each with its cursor.
    pub groups: UsageGroups,
    /// The most items each group's page may hold. The server caps it
    /// further at what the answer has left of
    /// [`MAX_STREAM_USAGE_ANSWER_ITEMS`].
    pub limit: UsageEntryLimit,
}

/// One group of a [`StreamUsageRequest`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupUsageRequest {
    /// The group, below `raft_group_count`.
    pub raft_group_id: u32,
    /// Where the caller's listing of the group stands.
    pub cursor: UsageCursor,
}

/// Where a caller's listing of a group stands.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum UsageCursor {
    /// The caller holds nothing of the group: the answer relists it
    /// (`start`).
    Start,
    /// Continues the caller's listing, from the last page it kept.
    After {
        /// `genesis` of that page: which cluster's instance of the group.
        genesis: HistoryId,
        /// `history.id` of that page.
        history: HistoryId,
        /// `applied` of that page: a replica below it answers `behind`.
        applied: UsageLogId,
        /// `retired_through` of that page.
        retired_through: u64,
        /// `page.next` of a `more` page, else entries after `usage_seq`.
        position: UsagePosition,
    },
}

/// Where a listing continues.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum UsagePosition {
    /// Bucket rows after `after_bucket`, then entries from seq 0: a
    /// relisting. Without `after_bucket` it asks for a new relisting
    /// (`requested`).
    Rows {
        /// The last bucket row the caller holds of this relisting. Never
        /// empty.
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "non_empty_bucket"
        )]
        after_bucket: Option<String>,
    },
    /// Entries with a seq above `after_seq`.
    Entries {
        /// The highest seq the caller has listed.
        after_seq: u64,
    },
}

/// `after_bucket` of a [`UsagePosition::Rows`]: absent, or a bucket id,
/// which is never empty.
fn non_empty_bucket<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    let bucket = Option::<String>::deserialize(deserializer)?;
    if bucket.as_deref() == Some("") {
        return Err(serde::de::Error::custom(
            "after_bucket names a bucket and is never empty",
        ));
    }
    Ok(bucket)
}

/// Answer of `POST /__ursula/usage/streams`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamUsageReport {
    /// Always 1.
    pub version: SchemaVersion<1>,
    /// The answering node's id, when it has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<u64>,
    /// The unit of `committed_write_units`: 10240 bytes.
    pub write_unit_bytes: u64,
    /// How long, at least, an end record stays listed after its removal,
    /// by this node's configuration (half of `raft.deleted_data_max_age`).
    /// Read every group within a third of the smallest value among nodes.
    pub end_record_retention_ms: u64,
    /// The cluster's group count. Groups are numbered from 0.
    pub raft_group_count: u32,
    /// One answer per requested group this node hosts and read, ascending.
    pub groups: Vec<GroupStreamUsage>,
    /// Requested groups this node hosts that the answer budget left
    /// unread, ascending: ask again for them.
    pub omitted: Vec<u32>,
}

/// One group's answer in a [`StreamUsageReport`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum GroupStreamUsage {
    /// One page of the group, read from one applied state.
    Listed(GroupUsagePage),
    /// The replica has not applied the entry the cursor's page was read
    /// at. Nothing is listed: use another node's answer, or ask later.
    Behind {
        raft_group_id: u32,
        /// The replica's genesis history id.
        genesis: HistoryId,
        /// The replica's current history id.
        history: HistoryId,
        /// The replica's last applied entry.
        applied: UsageLogId,
    },
    /// The replica could not be read: use another node's answer.
    Unavailable {
        raft_group_id: u32,
        reason: UsageUnavailable,
    },
    /// A variant of a later release: no answer.
    #[serde(other)]
    Unknown,
}

impl GroupStreamUsage {
    /// The group the answer is of, `None` for [`Self::Unknown`].
    pub fn raft_group_id(&self) -> Option<u32> {
        match self {
            Self::Listed(page) => Some(page.raft_group_id),
            Self::Behind { raft_group_id, .. } | Self::Unavailable { raft_group_id, .. } => {
                Some(*raft_group_id)
            }
            Self::Unknown => None,
        }
    }
}

/// One page of a group's per-stream usage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupUsagePage {
    pub raft_group_id: u32,
    /// The id of the group's genesis history: fixed for the life of this
    /// cluster's instance of the group. Different values mean different
    /// clusters.
    pub genesis: HistoryId,
    /// The group's latest history event at this read.
    pub history: UsageHistory,
    /// The replica's last applied entry, read with everything else on the
    /// page. Keep the page with the highest.
    pub applied: UsageLogId,
    /// The latest seq the group assigned.
    pub usage_seq: u64,
    /// The seq of the newest folded end record: every end record at or
    /// below it is in its bucket's retired usage, every one above it is
    /// held.
    pub retired_through: u64,
    /// Live versions the group holds at this read.
    pub live_versions: u64,
    /// Unretired end records the group holds at this read.
    pub end_records: u64,
    /// Set on the page that starts a relisting, with why.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relist: Option<RelistReason>,
    /// Bucket rows, on relisting pages only, by bucket id.
    pub rows: Vec<BucketUsageRow>,
    /// Entries in seq order, each version once at its newest seq.
    pub entries: Vec<StreamUsageEntry>,
    /// Whether the listing is complete at this read.
    pub page: UsagePage,
}

impl GroupUsagePage {
    /// The cursor that continues the listing after this page: its genesis,
    /// history, log id and fold watermark, and `page.next` of a `more`
    /// page, else the entries after `usage_seq`. `None` for a page whose
    /// status or next position this build does not know, which is no
    /// answer.
    pub fn next_cursor(&self) -> Option<UsageCursor> {
        let position = match &self.page {
            UsagePage::Complete => UsagePosition::Entries {
                after_seq: self.usage_seq,
            },
            UsagePage::More { next } => match next {
                UsageNext::Rows { after_bucket } => UsagePosition::Rows {
                    after_bucket: after_bucket.clone(),
                },
                UsageNext::Entries { after_seq } => UsagePosition::Entries {
                    after_seq: *after_seq,
                },
                UsageNext::Unknown => return None,
            },
            UsagePage::Unknown => return None,
        };
        Some(UsageCursor::After {
            genesis: self.genesis,
            history: self.history.id,
            applied: self.applied,
            retired_through: self.retired_through,
            position,
        })
    }
}

/// A group's latest history event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageHistory {
    /// The history id. It changes at a restore and at an accepted loss.
    pub id: HistoryId,
    /// The log index of the entry that started it. For display, and for
    /// the purge rule: never use it to order answers.
    pub event_index: u64,
    /// The history it replaced. Absent for the genesis.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous: Option<HistoryId>,
}

/// Why a page starts a relisting.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RelistReason {
    /// The cursor was `start`.
    Start,
    /// The cursor asked for it (`rows` without a bucket).
    Requested,
    /// An end record the caller had not listed was folded: same history.
    Retired,
    /// Another history than the cursor's, or another cluster's group.
    History,
    /// A reason of a later release: no answer.
    #[serde(other)]
    Unknown,
}

/// One bucket of a relisting, at the page's read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BucketUsageRow {
    pub bucket_id: String,
    /// The usage of every folded end record and every restored version.
    pub retired: CommittedUsageReport,
    /// The bucket's `/__ursula/usage` v2 counters and gauges at this read,
    /// `snapshot_bytes` always present.
    pub totals: BucketUsageReport,
}

/// Whether a listing is complete at a page's read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum UsagePage {
    /// Nothing remains after this page: the next cursor lists entries
    /// after `usage_seq`.
    Complete,
    /// The limit cut the listing: send `next` as the cursor's position.
    More { next: UsageNext },
    /// A status of a later release: no answer.
    #[serde(other)]
    Unknown,
}

/// Where a `more` page's listing continues: the position its next cursor
/// sends ([`GroupUsagePage::next_cursor`]). The answer's own type, so a
/// position kind of a later release reads as [`Self::Unknown`] rather than
/// failing the whole answer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum UsageNext {
    /// The relisting's bucket rows after `after_bucket`, the last row the
    /// page listed.
    Rows {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        after_bucket: Option<String>,
    },
    /// Entries with a seq above `after_seq`, the last entry the page
    /// listed.
    Entries { after_seq: u64 },
    /// A position of a later release: no answer.
    #[serde(other)]
    Unknown,
}

/// The committed counters of the usage contract, as v2 names them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommittedUsageReport {
    /// Payload bytes of counted writes.
    pub committed_append_bytes: u64,
    /// Records of counted writes (JSON messages, or 1 per byte append).
    pub committed_records: u64,
    /// Units of `write_unit_bytes`: `max(1, ceil(bytes / 10240))` per
    /// counted write.
    pub committed_write_units: u64,
}

/// One version's counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionCountersReport {
    pub committed_append_bytes: u64,
    pub committed_records: u64,
    pub committed_write_units: u64,
    /// Applied, non-deduplicated appends, inline and external.
    pub appends: u64,
}

/// One stream version of a page: live, at its newest seq, or ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamUsageEntry {
    /// The version's or end record's seq. Of two entries of one version in
    /// one history, the higher is the newer.
    pub seq: u64,
    pub bucket_id: String,
    pub stream_id: String,
    /// With `bucket_id`, `stream_id` and `counted_since`, the version's
    /// key.
    pub created_at_ms: u64,
    /// The history the version's counters began in: its create's, or the
    /// restore's that restored it. A restore therefore gives a new key.
    pub counted_since: HistoryId,
    /// Its `Stream-Incarnation` token, the join with `PUT` and `HEAD`: the
    /// one the server answers now for a live version, the one it answered
    /// when the version ended for an end record. Never a key.
    pub incarnation: u64,
    /// What the version committed since `counted_since`. Within one
    /// history it never falls.
    pub counters: VersionCountersReport,
    /// Its counters when the group's current history began. On a history
    /// change, lower your billed level for the version to this.
    pub history_baseline: VersionCountersReport,
    /// `now_ms` of its newest counted write. Absent for a restored version
    /// with no write since the restore.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_write_at_ms: Option<u64>,
    /// Live, with gauges, or ended.
    pub lifecycle: VersionLifecycle,
}

/// A listed version's state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum VersionLifecycle {
    Live {
        /// `tail_offset - retained_offset` at this read.
        retained_bytes: u64,
        /// Body length of the latest visible snapshot at this read, 0
        /// without one.
        snapshot_bytes: u64,
    },
    Ended {
        end: StreamUsageEnd,
        /// `now_ms` of the removal, by the removing node's clock.
        ended_at_ms: u64,
    },
    /// A state of a later release: no answer.
    #[serde(other)]
    Unknown,
}

/// How a version ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StreamUsageEnd {
    Deleted,
    Expired,
    Purged,
    /// An end of a later release: no answer.
    #[serde(other)]
    Unknown,
}

/// Why a replica could not be read for the usage export.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageUnavailable {
    /// The replica stopped applying after a failed entry.
    ApplyStopped,
    /// A leader whose history event is pending serves nothing yet.
    RecoveryPending,
    /// The group's Raft is not running on this node.
    RaftStopped,
    /// The group's genesis has not applied on this replica.
    NoHistory,
    /// Any other failure, and a reason this build does not know.
    #[serde(other)]
    Other,
}

/// One group a bucket purge reached, in [`BucketPurgeReport::groups`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupPurgeIndex {
    pub raft_group_id: u32,
    /// The index of the entry that purged the bucket in this group.
    pub commit_index: u64,
    /// The group's history that entry applied in. The purge is complete
    /// for metering once a kept complete page of the group has this
    /// `history.id` and `applied.index` at or above `commit_index`. A page
    /// of another history may come from a lineage that replaced the purge:
    /// purge again and use the new report.
    pub history: HistoryId,
}

#[cfg(test)]
mod usage_tests {
    use std::collections::BTreeMap;

    use super::BucketUsageReport;
    use super::GroupStagedParts;
    use super::GroupUsage;
    use super::SchemaVersion;
    use super::UsageReport;

    fn report(node_id: u64, groups: Vec<GroupStagedParts>) -> UsageReport {
        UsageReport {
            version: SchemaVersion,
            node_id: Some(node_id),
            write_unit_bytes: 10_240,
            groups: Vec::new(),
            raft_group_count: 2,
            staged_snapshot_parts: groups,
        }
    }

    fn usage(raft_group_id: u32, applied_index: u64, streams: u64) -> GroupUsage {
        GroupUsage {
            raft_group_id,
            applied_index,
            buckets: BTreeMap::from([("tenant".to_owned(), BucketUsageReport {
                committed_append_bytes: streams.saturating_mul(10),
                committed_records: streams.saturating_mul(2),
                committed_write_units: streams.saturating_mul(3),
                retained_bytes: streams.saturating_mul(7),
                stream_count: streams,
                snapshot_bytes: Some(streams.saturating_mul(11)),
            })]),
        }
    }

    fn usage_report(node_id: u64, groups: Vec<GroupUsage>) -> UsageReport {
        UsageReport {
            groups,
            ..report(node_id, Vec::new())
        }
    }

    /// Each group counts once, by the replica that applied the most: a
    /// lagging replica's older report of a group is not added to the newer
    /// one, and a group no node reports makes the sum partial.
    #[test]
    fn a_collector_keeps_the_newest_replica_per_group() {
        let reports = [
            usage_report(1, vec![usage(0, 9, 4), usage(1, 3, 1)]),
            usage_report(2, vec![usage(0, 12, 5)]),
            usage_report(3, vec![usage(1, 3, 1)]),
        ];
        let (buckets, complete) = UsageReport::bucket_usage(&reports);
        assert!(complete);
        assert_eq!(buckets["tenant"], BucketUsageReport {
            committed_append_bytes: 60,
            committed_records: 12,
            committed_write_units: 18,
            retained_bytes: 42,
            stream_count: 6,
            snapshot_bytes: Some(66),
        });
        let (buckets, complete) = UsageReport::bucket_usage(&reports[1..2]);
        assert!(!complete);
        assert_eq!(buckets["tenant"].stream_count, 5);
    }

    /// A 0.10.1 report carries `snapshot_bytes` for every bucket, and a
    /// known value, zero included, round-trips as a number.
    #[test]
    fn a_reported_snapshot_bytes_round_trips_as_known() {
        let json = serde_json::json!({
            "committed_append_bytes": 10,
            "committed_records": 2,
            "committed_write_units": 3,
            "retained_bytes": 7,
            "stream_count": 1,
            "snapshot_bytes": 0,
        });
        let bucket: BucketUsageReport =
            serde_json::from_value(json.clone()).expect("a 0.10.1 bucket entry decodes");
        assert_eq!(bucket.snapshot_bytes, Some(0));
        assert_eq!(serde_json::to_value(bucket).expect("encodes"), json);
    }

    /// A bucket entry from a node that does not report `snapshot_bytes`,
    /// such as a 0.10.0 node, decodes as unknown, not as zero, and an
    /// unknown value is skipped again when encoded.
    #[test]
    fn a_bucket_without_snapshot_bytes_decodes_as_unknown() {
        let json = serde_json::json!({
            "committed_append_bytes": 10,
            "committed_records": 2,
            "committed_write_units": 3,
            "retained_bytes": 7,
            "stream_count": 1,
        });
        let bucket: BucketUsageReport = serde_json::from_value(json.clone())
            .expect("a bucket entry without snapshot_bytes decodes");
        assert_eq!(bucket.snapshot_bytes, None);
        assert_eq!(bucket.stream_count, 1);
        assert_eq!(serde_json::to_value(bucket).expect("encodes"), json);
    }

    fn bucket(snapshot_bytes: Option<u64>) -> BucketUsageReport {
        BucketUsageReport {
            stream_count: 1,
            snapshot_bytes,
            ..BucketUsageReport::default()
        }
    }

    /// A sum of known parts is known and saturates.
    #[test]
    fn adding_known_snapshot_bytes_stays_known() {
        let mut sum = bucket(Some(4));
        sum.add(&bucket(Some(5)));
        assert_eq!(sum.snapshot_bytes, Some(9));
        assert_eq!(sum.stream_count, 2);
        sum.add(&bucket(Some(u64::MAX)));
        assert_eq!(sum.snapshot_bytes, Some(u64::MAX));
    }

    /// One unknown part makes the sum unknown, on either side and for every
    /// later part, and the other fields still add up.
    #[test]
    fn adding_an_unknown_snapshot_bytes_is_unknown() {
        let mut sum = bucket(Some(4));
        sum.add(&bucket(None));
        assert_eq!(sum.snapshot_bytes, None);
        assert_eq!(sum.stream_count, 2);
        sum.add(&bucket(Some(5)));
        assert_eq!(sum.snapshot_bytes, None);
        let mut sum = bucket(None);
        sum.add(&bucket(Some(5)));
        assert_eq!(sum.snapshot_bytes, None);
    }

    /// A collector's total is unknown when a kept group's report lacks the
    /// field, as a 0.10.0 replica's does during a rolling upgrade, and known
    /// once every kept report carries it.
    #[test]
    fn a_collector_total_with_a_0_10_0_group_is_unknown() {
        let mut old = usage(1, 3, 1);
        for usage in old.buckets.values_mut() {
            usage.snapshot_bytes = None;
        }
        let reports = [
            usage_report(1, vec![usage(0, 9, 4)]),
            usage_report(2, vec![old]),
        ];
        let (buckets, complete) = UsageReport::bucket_usage(&reports);
        assert!(complete);
        assert_eq!(buckets["tenant"].snapshot_bytes, None);
        assert_eq!(buckets["tenant"].stream_count, 5);
        let reports = [
            usage_report(1, vec![usage(0, 9, 4)]),
            usage_report(2, vec![usage(1, 3, 1)]),
        ];
        let (buckets, _complete) = UsageReport::bucket_usage(&reports);
        assert_eq!(buckets["tenant"].snapshot_bytes, Some(55));
    }

    /// During a rolling upgrade a 0.10.0 and a 0.10.1 replica of one group
    /// can report the same `applied_index`, the same applied state. The
    /// collector keeps the report that carries `snapshot_bytes`, in either
    /// order.
    #[test]
    fn a_tied_report_with_snapshot_bytes_wins_in_either_order() {
        let mut old = usage(1, 3, 1);
        for usage in old.buckets.values_mut() {
            usage.snapshot_bytes = None;
        }
        let new = usage(1, 3, 1);
        for groups in [[old.clone(), new.clone()], [new, old]] {
            let [first, second] = groups;
            let reports = [
                usage_report(1, vec![usage(0, 9, 4)]),
                usage_report(2, vec![first]),
                usage_report(3, vec![second]),
            ];
            let (buckets, complete) = UsageReport::bucket_usage(&reports);
            assert!(complete);
            assert_eq!(buckets["tenant"].snapshot_bytes, Some(55));
            assert_eq!(buckets["tenant"].stream_count, 5);
        }
    }

    fn group(raft_group_id: u32, term: u64, finished: bool, bytes: u64) -> GroupStagedParts {
        GroupStagedParts {
            raft_group_id,
            term,
            counting_finished: finished,
            bytes: BTreeMap::from([("tenant".to_owned(), bytes)]),
        }
    }

    /// A deposed leader that has not seen the new term still reports its
    /// group. The collector keeps the higher term per group, so nothing is
    /// counted twice, and a group whose counting has not finished makes the
    /// sum partial.
    #[test]
    fn a_collector_keeps_the_newest_term_per_group() {
        let reports = [
            report(1, vec![group(0, 7, true, 100), group(1, 3, true, 5)]),
            report(2, vec![group(0, 8, true, 40)]),
        ];
        assert_eq!(
            UsageReport::staged_part_bytes(&reports),
            (BTreeMap::from([("tenant".to_owned(), 45)]), true)
        );
        let reports = [
            report(1, vec![group(0, 7, true, 100), group(1, 3, true, 5)]),
            report(2, vec![group(0, 8, false, 40)]),
        ];
        assert_eq!(
            UsageReport::staged_part_bytes(&reports),
            (BTreeMap::from([("tenant".to_owned(), 45)]), false)
        );
        // Group 1 has no leader any report names: the sum is partial.
        let reports = [report(1, vec![group(0, 7, true, 100)])];
        assert_eq!(
            UsageReport::staged_part_bytes(&reports),
            (BTreeMap::from([("tenant".to_owned(), 100)]), false)
        );
    }
}

#[cfg(test)]
mod recovery_gates_report_tests {
    use std::collections::BTreeMap;

    use super::RaftTargetKey;
    use super::RecoveryGateStatus;
    use super::RecoveryGatesReport;

    /// The report names the meta group `"meta"` and a data group by its id,
    /// a string as an object key and a number in the stalled list, and
    /// decodes back to itself. Meta's gate is never read as data group 0's.
    #[test]
    fn the_report_names_each_plane_and_round_trips() {
        let report = RecoveryGatesReport::new(BTreeMap::from([
            (RaftTargetKey::Data(0), RecoveryGateStatus::Open),
            (RaftTargetKey::Data(7), RecoveryGateStatus::AwaitingBarrier),
            (RaftTargetKey::Data(9), RecoveryGateStatus::Stalled),
            (RaftTargetKey::Meta, RecoveryGateStatus::Stalled),
        ]));
        let json = serde_json::to_string(&report).expect("the report renders");
        assert_eq!(
            json,
            r#"{"gated":{"7":"awaiting_barrier","9":"stalled","meta":"stalled"},"stalled":[9,"meta"]}"#
        );
        let decoded: RecoveryGatesReport = serde_json::from_str(&json).expect("the report decodes");
        assert_eq!(decoded, report);
    }

    #[test]
    fn a_key_that_names_no_group_does_not_decode() {
        for key in [
            r#""Meta""#,
            r#""+7""#,
            r#""-1""#,
            "4294967296",
            "-1",
            r#""""#,
        ] {
            assert!(
                serde_json::from_str::<RaftTargetKey>(key).is_err(),
                "{key} decoded"
            );
        }
        assert_eq!(
            serde_json::from_str::<RaftTargetKey>("4294967295").expect("a group id"),
            RaftTargetKey::Data(u32::MAX)
        );
    }
}

#[cfg(test)]
mod stream_usage_tests {
    use super::GroupStreamUsage;
    use super::HistoryId;
    use super::InvalidHistoryId;
    use super::RelistReason;
    use super::StreamUsageEnd;
    use super::StreamUsageReport;
    use super::StreamUsageRequest;
    use super::UsageCursor;
    use super::UsageLogId;
    use super::UsageNext;
    use super::UsagePage;
    use super::UsagePosition;
    use super::UsageUnavailable;
    use super::VersionLifecycle;

    const ANSWER: &str = r#"{
        "version": 1,
        "node_id": 1,
        "write_unit_bytes": 10240,
        "end_record_retention_ms": 1800000,
        "raft_group_count": 4,
        "groups": [
            {
                "state": "listed",
                "raft_group_id": 1,
                "genesis": "5d0e9f3a71c2b864",
                "history": { "id": "5d0e9f3a71c2b864", "event_index": 1 },
                "applied": { "term": 3, "index": 57 },
                "usage_seq": 43,
                "retired_through": 37,
                "live_versions": 1,
                "end_records": 1,
                "rows": [],
                "entries": [
                    {
                        "seq": 43,
                        "bucket_id": "tenant-a",
                        "stream_id": "notes",
                        "created_at_ms": 1700000000100,
                        "counted_since": "5d0e9f3a71c2b864",
                        "incarnation": 5124095576030430,
                        "counters": { "committed_append_bytes": 10250, "committed_records": 2, "committed_write_units": 3, "appends": 1 },
                        "history_baseline": { "committed_append_bytes": 0, "committed_records": 0, "committed_write_units": 0, "appends": 0 },
                        "last_write_at_ms": 1700000000200,
                        "lifecycle": { "state": "ended", "end": "deleted", "ended_at_ms": 1700000000300 }
                    }
                ],
                "page": { "status": "complete" }
            },
            { "state": "behind", "raft_group_id": 2, "genesis": "0000000000000001", "history": "0000000000000002", "applied": { "term": 1, "index": 4 } },
            { "state": "unavailable", "raft_group_id": 3, "reason": "no_history" }
        ],
        "omitted": []
    }"#;

    fn id(text: &str) -> HistoryId {
        text.parse().unwrap()
    }

    /// The answer decodes into its typed shape and encodes back to the same
    /// JSON, absent optional fields left out rather than written as `null`.
    #[test]
    fn an_answer_round_trips_without_nulls() {
        let report: StreamUsageReport = serde_json::from_str(ANSWER).unwrap();
        let GroupStreamUsage::Listed(page) = &report.groups[0] else {
            panic!("a listed page: {report:?}");
        };
        assert_eq!(page.history.previous, None);
        assert_eq!(page.relist, None);
        assert_eq!(page.applied, UsageLogId { term: 3, index: 57 });
        assert_eq!(page.entries[0].lifecycle, VersionLifecycle::Ended {
            end: StreamUsageEnd::Deleted,
            ended_at_ms: 1_700_000_000_300,
        });
        assert_eq!(
            page.next_cursor(),
            Some(UsageCursor::After {
                genesis: id("5d0e9f3a71c2b864"),
                history: id("5d0e9f3a71c2b864"),
                applied: UsageLogId { term: 3, index: 57 },
                retired_through: 37,
                position: UsagePosition::Entries { after_seq: 43 },
            })
        );
        assert_eq!(report.groups[2], GroupStreamUsage::Unavailable {
            raft_group_id: 3,
            reason: UsageUnavailable::NoHistory,
        });
        let encoded = serde_json::to_string(&report).unwrap();
        assert!(!encoded.contains("null"), "{encoded}");
        assert_eq!(
            serde_json::from_str::<StreamUsageReport>(&encoded).unwrap(),
            report
        );
        assert_eq!(
            serde_json::to_value(&report).unwrap(),
            serde_json::from_str::<serde_json::Value>(ANSWER).unwrap()
        );
    }

    /// A reader of one patch survives the next: every answer enum reads a
    /// variant it does not know as unknown.
    #[test]
    fn answer_enums_read_a_later_variant_as_unknown() {
        let later = ANSWER
            .replace(r#""state": "behind""#, r#""state": "later""#)
            .replace(r#""end": "deleted""#, r#""end": "later""#)
            .replace(r#""reason": "no_history""#, r#""reason": "later""#)
            .replace(r#""status": "complete""#, r#""status": "later""#)
            .replace(r#""rows": []"#, r#""relist": "later", "rows": []"#);
        let report: StreamUsageReport = serde_json::from_str(&later).unwrap();
        assert_eq!(report.groups[1], GroupStreamUsage::Unknown);
        assert_eq!(report.groups[2], GroupStreamUsage::Unavailable {
            raft_group_id: 3,
            reason: UsageUnavailable::Other,
        });
        let GroupStreamUsage::Listed(page) = &report.groups[0] else {
            panic!("a listed page: {report:?}");
        };
        assert_eq!(page.relist, Some(RelistReason::Unknown));
        assert_eq!(page.page, UsagePage::Unknown);
        assert_eq!(page.next_cursor(), None);
        assert_eq!(page.entries[0].lifecycle, VersionLifecycle::Ended {
            end: StreamUsageEnd::Unknown,
            ended_at_ms: 1_700_000_000_300,
        });
        let lifecycle: VersionLifecycle =
            serde_json::from_str(r#"{"state": "later", "since_ms": 1}"#).unwrap();
        assert_eq!(lifecycle, VersionLifecycle::Unknown);
    }

    /// A `more` page whose next position is of a later release reads it as
    /// unknown and gives no cursor, while the answer's other groups still
    /// decode. A known next position continues the listing.
    #[test]
    fn a_later_next_position_reads_as_unknown() {
        let more = |next: &str| {
            ANSWER.replace(
                r#""status": "complete""#,
                &format!(r#""status": "more", "next": {next}"#),
            )
        };
        let report: StreamUsageReport =
            serde_json::from_str(&more(r#"{"kind": "later", "after": 1}"#)).unwrap();
        let GroupStreamUsage::Listed(page) = &report.groups[0] else {
            panic!("a listed page: {report:?}");
        };
        assert_eq!(page.page, UsagePage::More {
            next: UsageNext::Unknown,
        });
        assert_eq!(page.next_cursor(), None);
        assert!(
            matches!(report.groups[1], GroupStreamUsage::Behind { .. }),
            "{report:?}"
        );

        let report: StreamUsageReport =
            serde_json::from_str(&more(r#"{"kind": "rows", "after_bucket": "tenant-a"}"#)).unwrap();
        let GroupStreamUsage::Listed(page) = &report.groups[0] else {
            panic!("a listed page: {report:?}");
        };
        assert!(
            matches!(
                page.next_cursor(),
                Some(UsageCursor::After {
                    position: UsagePosition::Rows {
                        after_bucket: Some(ref bucket),
                    },
                    ..
                }) if bucket == "tenant-a"
            ),
            "{page:?}"
        );
    }

    #[test]
    fn a_history_id_is_sixteen_lowercase_hex_digits_and_never_zero() {
        assert_eq!(id("00000000000000ff").get().get(), 0xff);
        assert_eq!(id("00000000000000ff").to_string(), "00000000000000ff");
        assert_eq!(
            "0000000000000000".parse::<HistoryId>(),
            Err(InvalidHistoryId::Zero)
        );
        for refused in [
            "ff",
            "00000000000000FF",
            "000000000000000g",
            "+00000000000000f",
        ] {
            assert_eq!(
                refused.parse::<HistoryId>(),
                Err(InvalidHistoryId::NotSixteenHexDigits),
                "{refused}"
            );
        }
    }

    /// The request decodes only in its typed shape: each refusal is the
    /// decode error that the route answers `422` with.
    #[test]
    fn a_request_out_of_shape_does_not_decode() {
        let request = |groups: &str, limit: &str| {
            format!(r#"{{"version": 1, "groups": {groups}, "limit": {limit}}}"#)
        };
        let after = |position: &str| {
            format!(
                r#"[{{"raft_group_id": 0, "cursor": {{"kind": "after", "genesis": "0000000000000001", "history": "0000000000000002", "applied": {{"term": 1, "index": 2}}, "retired_through": 0, "position": {position}}}}}]"#
            )
        };
        let start = r#"[{"raft_group_id": 0, "cursor": {"kind": "start"}}]"#;
        let decoded: StreamUsageRequest = serde_json::from_str(&request(
            &after(r#"{"kind": "rows", "after_bucket": "b"}"#),
            "10000",
        ))
        .unwrap();
        assert_eq!(decoded.limit.get().get(), 10_000);
        assert_eq!(decoded.groups.as_slice()[0].cursor, UsageCursor::After {
            genesis: id("0000000000000001"),
            history: id("0000000000000002"),
            applied: UsageLogId { term: 1, index: 2 },
            retired_through: 0,
            position: UsagePosition::Rows {
                after_bucket: Some("b".to_owned()),
            },
        });
        let rows: StreamUsageRequest =
            serde_json::from_str(&request(&after(r#"{"kind": "rows"}"#), "1")).unwrap();
        assert!(matches!(
            rows.groups.as_slice()[0].cursor,
            UsageCursor::After {
                position: UsagePosition::Rows { after_bucket: None },
                ..
            }
        ));
        for refused in [
            request(start, "1").replace(r#""version": 1"#, r#""version": 2"#),
            request(start, "0"),
            request(start, "10001"),
            request("[]", "1"),
            request(
                r#"[{"raft_group_id": 0, "cursor": {"kind": "start"}}, {"raft_group_id": 0, "cursor": {"kind": "start"}}]"#,
                "1",
            ),
            request(
                r#"[{"raft_group_id": 0, "cursor": {"kind": "later"}}]"#,
                "1",
            ),
            request(&after(r#"{"kind": "later"}"#), "1"),
            request(&after(r#"{"kind": "rows", "after_bucket": ""}"#), "1"),
            request(
                &after(r#"{"kind": "entries", "after_seq": 1}"#)
                    .replace("0000000000000002", "0000000000000000"),
                "1",
            ),
            request(
                &after(r#"{"kind": "entries", "after_seq": 1}"#).replace("0000000000000002", "2"),
                "1",
            ),
        ] {
            if let Ok(decoded) = serde_json::from_str::<StreamUsageRequest>(&refused) {
                panic!("{refused} decoded as {decoded:?}");
            }
        }
    }
}
