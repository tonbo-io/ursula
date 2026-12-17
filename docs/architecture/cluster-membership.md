# Cluster membership and maintenance

This document describes how Ursula decides which nodes replicate each Raft
group, how a group moves and a node leaves, how a node tears down a replica
it no longer holds a role for, how a group recovers a replica that lost its
log, and how operators and Kubernetes replace a voter without losing quorum.

## 1. Membership model

`raft.peers` lists every node and its cluster URL. `raft.group_count` fixes
the number of data groups, and streams hash to a group by that count. The meta
group places every data group at its `Bootstrap`, by the seed rule over the
`raft.peers` ids at genesis (`crates/ursula-control/src/placement/seed.rs`):
group `g` runs on `min(raft.placement.replication_factor, N)` consecutive nodes
in ascending id from index `g mod N`, and the first of them initializes it.
With `N` at most the replication factor, every node votes in every group.

Placement decides what each node hosts. The engine factory takes every input
placement decides through one seam, `PlacementInputs`
(`crates/ursula-raft/src/placement_wiring.rs`): which groups the node hosts
and how each may open, the replica's seed role, the voters its recovery
drivers ask and initialize, and the membership target its reconcile shell
pursues (section 2), read at each use. On a server node it is
`MetaPlacement`. The node's view gives the seed role, the voters and the
target, and the hosting set gives the admission. Only the hosting driver writes that
set (`crates/ursula-raft/src/hosting.rs`, started by
`crates/ursula/src/bootstrap/hosting.rs`). The runtime starts with an empty
set, so no replica opens before the driver admits it. The driver starts once
the meta runtime has published its first view. Before, the node opens the
cores its journals hold, in parallel. The driver's first plan then reopens
every group a journal holds, unconfirmed and without a meta leader. It
creates a group only from a view a meta read barrier confirmed, on a node
that view places in the group. No open failure stops the start: such a group
stays closed under its open back-off, and the driver opens it again. The
back-off holds back only the group's opens and closes, not the membership
asker, so a replica whose open keeps failing still asks and learns that it
left its group. A node
that `raft.peers` gained after genesis is in no group's seeds, so it hosts
nothing until a move places a group on it.

A node tears a replica down when a confirmed view gives it no role in the
group (`crates/ursula-raft/src/hosting/teardown.rs`, over the kernel's
`Teardown`). Local Raft state never starts a teardown, and the group decides
it. The teardown first asks the group's leader whether the node is still a
member, through the node's membership asker, and goes on only on a live
leader's `not_member`. Until then nothing is fenced, and a view that gives
the node a role again cancels it. Then the hosting set drops the group, the
replica closes, its engine's OpenRaft work ends, and the node asks again. A
second `not_member` retires the log ([Raft WAL](raft-wal.md)). Any other
answer, or none, admits the replica again with its log intact. Last the node
forgets the group's gauges, its snapshot coordinators' entries, so its log
leaves the hard limit, and its left mark, and reports the retirement to the
meta group (`ReportTornDown`). A node runs at most 8 teardowns at once and
none while its fence refuses. The snapshot objects under
`node-{id}/group-{gid}/` of a group whose log the node no longer holds, or
retired, go by a pass that lists them and deletes every one: at startup, for
each group the node's directory names, after each retirement, and again one
`raft.install_snapshot_timeout` later of each, since a failed PUT may still
land. A pass runs only while the node admits no open of the group, as an
action of the group, so a replica placed back on the node opens after it
ends. Cold objects belong to the group and stay.

The voters each group's placement gives are also what the node's maintenance
inventory expects, none before a bootstrapped view. A node that hosts no
replica of a group, or whose replica knows no leader and does not count as a
voter, answers `307` (`NotHosted`) toward a node of the first tier of the
group's leader candidates in its latest view (`ursula_control::leader_candidates`):
the voters of both sides of a move, or the current voters, rotating per
answer so that successive answers name different nodes. Without a view the
only tier is every other `raft.peers` node. A replica that counts as a voter
and knows no leader answers `503` with `Retry-After`, since its group has
none. The admin plane never answers `NotHosted`, whose `Location` would name
a client-plane URL: it answers that `503`, and `ursulactl`, which follows no
redirect, asks its next node.

The node-wide passes cover the groups the node hosts. The cold flush, cold
GC, cold-index repair, orphan sweep, shared-ref compaction, external-locator
offload and tidy passes, and `/__ursula/usage`, skip a group the node hosts
no replica of, which its core refuses at once (`RuntimeError::GroupNotHosted`),
so one such group stops no pass. Each group's own replicas run its passes.
`/__ursula/usage` reports each hosted group apart, with the index its replica
applied, and a collector keeps the newest replica's report per group
(`UsageReport::bucket_usage`). A bucket purge covers every group from any
node: it purges the groups the node hosts in place and sends each other
group's purge to the group's leader candidates in turn, following the leader
a refusal names, until a node answers as the group's leader
(`RaftGroupHandleRegistry::purge_bucket_through_leader`). A candidate that
refuses for its leadership, or that the node cannot reach, passes the purge
on, so a silent node holds no purge. A purge is idempotent, so a purge whose
answer was lost and that the next candidate repeats is safe, though its
streams are not counted in `removed_streams`.

The egress probe judges each voter config of the effective membership of every
replica that counts as a voter, when one of the configs lists the node
([Raft WAL](raft-wal.md#recovery-gate)), and probes each peer once per tick.
A degraded probe sheds the node only for a fault of its own
(`EgressFault` in `crates/ursula/src/bootstrap/egress.rs`): the
participation answer of a voter of a config the probe found short of a
quorum reports a clean probe, or fewer peers answer than a quorum of each of
its configs needs, so a node cut off from its peers stops campaigning, while
a delay on every node's path sheds none. A peer whose probe is clean over
other groups says nothing of the short config, so stopped voters, whose
groups keep no quorum on any node, move no leadership of the groups that
still have one. A node that hears
a quorum of one config keeps campaigning, since its elections stop in every
group at once. Too few answers
shed on the first tick that sees them, so a cut-off node campaigns at most once
in each group it follows before its elections stop.

`raft.peers` is the only source of peer addresses, and Raft membership is the
electorate. The server builds one `PeerDirectory` from `raft.peers` at config
load (`crates/ursula-raft/src/peer_directory.rs`), lends it at startup (the
format-epoch probe and meta's genesis node set) and moves it into the node's
one bind. Every other reader of a peer
address reads the bound directory at each use (`PeerCluster::directory`): the
Raft network client, leader forwarding, recovery probes, the egress probe, the
leadership-shed polls, the shutdown handoff and leader redirects. The directory
is not `Clone`, so no reader duplicates it, and a reader takes it per use. Membership and recovery code deal in
node IDs only. A node that a group's membership names but `raft.peers` does not
list is never dialed: its network client answers unreachable without dialing,
followers neither forward to it nor redirect to it, and each node logs it once
(`PeerCluster::cluster_url` in `crates/ursula-raft/src/peer_cluster.rs`). The
server binds the directory with the node's identity before its runtime starts
(`crates/ursula/src/bootstrap/meta.rs`). Every node with a WAL path lists
itself in `raft.peers`, a single node included. A node on a temporary WAL
with an empty `raft.peers` runs with an entry of itself, at its cluster
listener, else its client listener (`complete_temporary_node` in
`crates/ursula/src/server.rs`). To move a node, change `raft.peers` on every node and restart them. Membership
entries, snapshot records and installed snapshots name each member by node ID
only: OpenRaft's `Node` is `EmptyNode` in `crates/ursula-raft/src/types.rs`.

The meta Raft group forms over the nodes of `raft.peers` and records the
cluster's bootstrap and every group's placement. Every node that runs Raft
runs a replica of it, unless its meta journal or replica is damaged. A
group moves to other nodes only on a move request, an operator's or the
decommission driver's, which keeps its voter count (section 3).
`GET /__ursula/placement`, on the client and the admin listener, reports what
the node's meta replica applied, its role and leader, and its registration
(`crates/ursula-raft/src/meta/status.rs`). With `?confirmed=true`, on the
admin listener only, a meta read barrier confirms the view first. A node that
runs no meta replica marks the `placement-unavailable` leadership shed. It
still campaigns, so a group whose every voter lacks meta still elects, but it
takes no leadership transfer and hands the leaderships it holds to its peers,
again every 30 seconds (`crates/ursula/src/bootstrap/meta_shed.rs`). A node
that sheds for a reason that refuses transfers, such as the maintenance
drain, hands its meta leadership away too. A node that sheds only for cold
health keeps it, so an object store outage that every node sheds for does
not pass meta from voter to voter. A data group's leader reports the voters
it formed on to the meta group, which makes the group `Live` (section 2).
No admin route changes a data group's OpenRaft membership directly.

### Node lifecycle

Each node record in meta carries a lifecycle, `active`, `cordoned`,
`decommissioning`, `removed` or `vacant`, which `SetNodeLifecycle` changes
(`plan_lifecycle` in `crates/ursula-control/src/placement/apply.rs`). A
node registers `active`. A cordon makes an active node `cordoned`, a
decommission makes an active or cordoned node `decommissioning`, and an
uncordon makes either `active` again, which ends a decommission. A cordon of
a decommissioning node is refused (`decommissioning`), and so is the
decommission of a meta voter (`meta_voter`), which is only ever replaced
under its id. A move's target may hold a cordoned or decommissioning node
only where the node already is a voter of the group, so neither gains a
group (`ineligible_target`). A target never holds a removed node
(`node_removed`), nor a node whose retirement of the group is still pending
(`retirement_pending`). Every entry that leaves a decommissioning node
without a role in any group marks the node `removed` in that same entry and
drops its retirement records, so the decommission of a node with no role
removes it at once. A life of a node id is its root, and a removed life is
final: the node's registration, a release of its root, a teardown report of
it, a seeded group's convergence report that names it and every lifecycle
change of it are refused with `node_removed`. A removal deletes nothing, and
the node's replicas close as their groups answer. The id itself comes back:
`ReportRemovalComplete` of the meta leader, a compare-and-set on the removed
record and its root, turns it `vacant` on that root released, and a vacant
id refuses the same commands with `node_vacant`. `NodeLifecycle::has_life`
is the one predicate of both refusals and of every reader that skips an id
with no life (`meta_target`, `ursulactl`'s members). A registration of an
`empty` root other than the released one begins a new life on a fresh
`active` record, through the same slot rule a released slot binds by. The
old root, and any root that holds state, stays refused (`other_root`).

The meta leader runs the decommission driver
(`crates/ursula-raft/src/meta/decommission.rs`). While it leads under a
committed vote with a settled history, every second and on each new view, it
plans with `plan_decommission`
(`crates/ursula-control/src/placement/decommission.rs`): it takes the
decommissioning nodes in ascending id and each of their stable groups in
ascending id, and moves the leaving voter to the eligible active node outside
the group with the fewest roles, the smallest id on a tie. A pass plans at
most the free move slots and leaves one to operators when the move limit is
two or more. It submits the planned moves as `RequestMove`, which the meta
state machine decides as it decides an operator's, through the same target
check. The first refusal ends the pass, and a
refusal of a plan made from an old view confirms the view and plans again. A
node is an eligible move target when it acknowledged the meta leader's
heartbeats within 10 seconds and its leadership-shed answer says it does not
shed leadership for its WAL disk (`crates/ursula-raft/src/meta/liveness.rs`).
A node the leader has not heard from in that time, or whose answer did not
arrive, is not live and gets no group. On the meta leader `GET /__ursula/placement` carries the leader's
report in `leader_report`: each live node's eligibility, the groups the last
pass could not move with the reason, the age of the oldest move and what
each removed node's removal still waits for (`removal_pending`). Every
other node answers `null` there. A node reads its own record only where the
record's slot names the root the run runs on (`Cluster::own_record`), so a
new disk catching up through the meta log never takes the removed life's
record, or its roles, for its own. A node whose own record shows it with no
life, or whose bound root's registration the meta group refused as removed,
stays removed for the rest of the run, even when a later view no longer
shows it (a damaged meta replica, a restored older snapshot). The latch also
ends the run's snapshot deletes (`NodeFence::removed`). It marks the `placement-unavailable`
leadership shed, which refuses leadership transfers to it, and its hosting
driver closes each replica once it stops counting as a voter. No group
places a removed node, whatever its view shows
(`Standing::placed_role` in `crates/ursula-control/src/placement/hosting.rs`):
restarted with its disk, it keeps the view it had before its removal, since
it hears no more meta entries, and that view still places it. So the voter
predicate, the membership asker and the readiness inventory read no role
for it, the asker asks about every replica it does not lead, and a group's
`not_member` answer stops the replica counting, which closes it. A replica
whose objects the sweep took fails every open, asks in the open's back-off,
and its `not_member` answer keeps it closed. A replica whose group's leader
still lists the node stays open until a move takes it off.

A node deletes only its own snapshot objects, with one exception: the meta
leader's removal pass (`crates/ursula-raft/src/meta/sweep.rs`). No run
deletes a snapshot object before the meta group answered its registration in
that run, and none once it knows itself removed (`NodeFence::check_snapshot_delete`,
behind every DELETE of the fenced snapshot store). An old disk of a removed
id, started again where it reaches the store but not the meta group, so
deletes nothing under the node directory a new life of the id shares.

While the meta leader leads and its node fence admits, a pass runs at the
start of its leadership, on the first view that shows a removed node the
last pass did not, and every 30 seconds while a node is removed. It confirms
its view by a meta read barrier it answered itself in the term it leads, so
a deposed meta leader does nothing. For each node that view shows removed on
a root `r`, it asks every data group whose live leader has not confirmed the
node no member in this leadership for a fresh quorum barrier, its own
replica first and then the group's leader candidates, eight groups at a
time, and keeps each `not_member` answer for the leadership: no placement
gives a removed node a role, so the answer stays true while the record
stays removed on `r`. Per confirmed group whose objects the node's directory
holds, it lists the node's objects of it, confirms the view again, and
deletes exactly the objects it listed while the view still shows the node
removed on `r` (`sweep_removed_group` in
`crates/ursula-raft/src/snapshot_holds.rs`), so every object it deletes was
written before any new life of the id bound. Then it reads whether its own
committed or effective meta membership lists the node, and sends the node a
genesis probe, whose answer counts only when stamped by a process of the
root the view binds the id to. Once every group confirmed, the directory
lists nothing, the meta memberships do not list the node and no process of
`r` answers, it submits `ReportRemovalComplete { node, root: r }`. Each
removal's progress is the report's `removal_pending`. The pass keeps no
replicated state. A late PUT of the old life that lands after the
completion stays until a new life of the id collects it at its start.

## 2. Replica loss and rejoin

A replica can lose acknowledged entries in two ways. Its host crashes under
`raft.wal.fsync = never`, or a journal I/O failure poisons it, and it keeps
only the verified prefix of its journal. Or its journal is wiped or replaced,
for example by a new volume. The same mechanism covers both
(`crates/ursula-raft/src/rejoin.rs`). [Raft WAL](raft-wal.md#recovery-gate) describes how the
journal records the `Recovering` and `Empty` log states that close the gate.

While the gate is closed, the replica does not campaign or take a leadership
transfer, starts as a follower even if it led the group, and refuses votes once
it knows the group holds entries. It still accepts appends from a leader whose
vote is not lower than its persisted vote. It opens the gate after it applies a
fresh ReadIndex barrier from the current leader, and it records the open gate
before it votes again.

The leader repairs the log in place. When a follower answers `Conflict` at or
below an index it had already matched in this leadership, the follower lost
entries. Every group with a recovery gate runs OpenRaft with log reversion
allowed, so the leader rewinds its progress for that follower on the first
such conflict and replicates its log to it again
([Raft WAL](raft-wal.md#recovery-gate)). The follower stays a voter and no
membership changes. Its conflict counts as its acknowledgement of the leader,
so the leader keeps its quorum, and this holds when the followers that lost
entries are a majority too. The replica's membership reconcile shell
(`crates/ursula-raft/src/rejoin/reconcile.rs`) observes and counts each
reversion.

Every replica runs that shell, and plans only while it leads live under a
committed vote: a quorum acknowledged it within 3 s, or it is the group's
only voter and so its own quorum (`leads_live` in
`crates/ursula-raft/src/rejoin.rs`), so a group of one voter moves too. On
the leader it reads the group's target
from its placement in the node's latest view: the placement's target voters,
`Seeded` or `Moving` at the placement's key, or `Settled` for a live group
that does not move. It asks the pure planner
(`crates/ursula-control/src/placement/reconcile.rs`) for one step and runs it
under a compare-and-set on the leadership and the membership it was planned
from. A joint configuration is first flattened onto one of its sides, the
target when that side has a live majority, else the side with more live
voters, and a leader that is not on that side hands its leadership off
first. A uniform membership whose voters equal the target, or any uniform
membership under a seeded target, only loses the learners the target does
not keep and then reports. Under a settled target a membership of other
voters waits (`target_settled`): a settled group changes no voter. Under a
moving target the leader adds the missing target voters as learners,
confirms its view, and then changes one voter per step. OpenRaft writes
the target directly if it can prove quorum intersection, including a
single addition or removal. Otherwise it commits a joint entry first.
When the
committed uniform membership has the target's voters under a seeded or
moving target, the leader proves it still leads with a fresh quorum barrier,
reads its vote and committed membership again, and submits
`ReportConverged` with the placement's key, the voters and the membership's
log id. The meta group accepts it only while the placement is still at that
key, so a report from a deposed leader or of an older placement changes
nothing. An accepted report makes the group `Live` and stable on those
voters, certified at that membership. A refused stale report publishes
`stale_view`, and a report that may have applied makes the shell confirm
its view before it plans again. Each group's metrics on `GET
/__ursula/metrics` carry the shell's status under `reconcile`: its state
(`stepping`, `waiting` with its reason, `reporting`, `stale_view` or
`converged`), its last failed step, and the placement and meta entry it
read. The status also carries `progress_ms`, when the shell last made
progress: a new state, or in a `catching_up` wait a learner gap that shrinks
below its smallest since then or a snapshot being sent to one of its
learners. The leader of a moving group whose progress is five minutes old
reports `move_stalled`. A learner catches up in rounds, the rule of the Raft
thesis (section 4.2.1, `crates/ursula-control/src/placement/reconcile/catch_up.rs`).
Each round asks it to match the leader's commit index as it stood when the
round started. The learner is caught up once a round ends within the group's
leader lease (`election_timeout_max`, 3 s) of its start, and stays so while
the round after it has not run longer. Under steady writes the commit index
moves on while the learner replicates, so the commit index of the moment may
stay ahead of the learner over a long round trip, while a round's fixed index
is matched one round trip later. A learner that cannot match an index within
one lease of its commit never catches up, since a voter that answers later
than that does not keep its leader's lease either. The rounds start again
under a new leadership. A caught-up learner is promoted only once its gate is
open, since a promoted learner whose gate is closed refuses the votes a new
leader would need. Right before it decides, the shell asks each such
learner's node for its participation answer (`GET
/__ursula/leadership-shed`), which lists the recovery gate of every replica
the node runs. It waits one minimum election timeout for the answer
(`ursula_raft::PEER_ANSWER_TIMEOUT`, 1.5 s), as every question a node asks
its peers does and as a Raft append call does. A question over a fresh
connection takes a handshake round trip more than an append on an open gRPC
stream, so from round trips of about half that wait the control plane may give
up on a peer that Raft still keeps a leader with. A learner whose
answer shows a gated state waits as
`gate_closed`, and one that does not answer, answers for another cluster or
lists no gate of the group waits as `gate_unknown`. A group placed by hand in
tests and the simulation (`FixedPlacement`) has no target, and its shell only
observes.

Each node's leadership balancer moves leaderships off a node that leads more
than its fair share (`crates/ursula/src/bootstrap/leadership.rs`). The share
is every data group of the bootstrapped view divided among the nodes that may
campaign, answered that they are serving-ready (`serving_ready`, what
`/__ursula/ready` answers) and have a voter or incoming role somewhere,
rounded up. Each peer's participation answer says how many data groups it
leads (`leader_count`). A node hands one of its groups to a voter `t` only
while it leads more than its share, `t` leads fewer than its share and `t`
would still lead fewer than this node, so every transfer lowers the spread
and the balancer settles. It moves a leadership only to a serving-ready
node, so it pulls none onto a node that restarted before each of its
replicas acknowledged its leader again.

One rule decides whether a replica may take its group's leadership from a
leader (`ElectionPolicy::may_take_leadership`): its node takes transfers,
its recovery gate lets it campaign, and it acknowledged a leader of its group
in this run (`rejoin/acknowledge.rs`), so it holds what that leader
committed. A node answers the rule for each of its replicas
(`takes_leadership` in its participation answer, none while the node takes
no planned handoff), a leader reads the answer before it hands a leadership
over, and the replica checks the same rule when the transfer arrives. The
balancer, the shutdown handoff, the shedding gates, the meta shed and
`ursulactl drain` pick their targets through it, and under a bootstrapped
view only a replica whose role in the group is `voter` or `incoming`, never
an outgoing or abandoned one. Two handoffs keep only part of it. The WAL-disk
pressure handoff takes any voter whose role is `voter` or `incoming`, and the
commit-stall watchdog, which escapes a leader whose log stopped committing,
takes any other voter, a leaving one included.

A leader that started a transfer serves nothing until another node leads:
OpenRaft forwards its writes to the target, sends no heartbeat and never
abandons the transfer. Its network clients record what the target answered
(`openraft_work::TransferOutcome`). A target that refuses the transfer ends
it at once, and one that took it has one minimum election timeout to win. A
target that already holds another vote, or whose answer does not arrive,
leaves the transfer one leader lease, since a newer election may be under
way, and without any answer the transfer ends at two maximum election
timeouts. The leader then steps down and campaigns with a pre-vote round
(`OwnerRaftHandle::abandon_stalled_transfer`), so it never raises the term
past a leader a quorum follows. It repeats the round every minimum election
timeout until a leader is known, whatever its election switch says. A voter
that handled the transfer's broadcast dropped its lease of the leader and
grants the round at once. A target that refused the transfer never handed it
to OpenRaft, so it keeps its lease and grants the round only once the lease
has lapsed, one maximum election timeout after the leader's last heartbeat.
A refused transfer costs the group one election, and at most one lease when
no other voter took the broadcast.

A meta outage leaves the layout as meta left it. While the meta group has no
live quorum no meta read barrier passes, and every voter change and every
leadership move by choice waits for one. A leader's reconcile shell holds a
confirmation for `CONFIRMATION_LIFETIME` from the start of its barrier
(`crates/ursula-raft/src/rejoin/reconcile.rs`, the 3 s window in which a
leader is live), so within it the shell stops adding voters, promoting
learners and handing leaderships toward a target. Only leaving a joint
configuration, which adds no voter, goes on. The balancer confirms the view
before each tick's handoffs and plans them again from the confirmed view, so
it moves nothing during the outage. The hosting driver starts a teardown or
creates a group only from a confirmation less than one plan interval old, and
the decommission driver and the removed-node sweep act through meta writes and
barriers. What goes on without meta is what keeps the data groups available:
Raft failover when a leader is gone, the disk lease, the egress gate's shed
for a fault of the node's own egress, an isolated node's included, and a
stopping node's handoff, one pod at a time.

A replica that lost its vote history, such as one on a wiped disk, answers
errors until a quorum without it proves a vote. Two such replicas of three
therefore never heal on their own. If the leader is among the replicas that
lost entries and a majority of a group's voters are gated, no leader can be
elected. The group refuses writes and readiness reports `recovery_stalled`. An
operator who accepts the loss of the unsynced tail calls
`accept-unsynced-loss` on the gated replicas with the longest logs until a
leader is elected.

A group's seed initializer runs `Initialize` only when every seed voter
reports an empty log, no leader and a persisted genesis floor, and it confirms
its seed role right before it does. A replica writes its genesis floor only
once it confirmed a seed role. A replica that
ever held the group never initializes it again.

### Roots in meta and disk replacement

Each node id's record in meta holds a root slot: the root (the WAL disk,
named by the id `topology.bin` drew) the id is bound to, `bound` or
`released`. A node registers its root at every start, and says whether meta
never bound that root (`empty`). The root's identity file records how it
stands: `unbound` from its creation until meta first answers a
registration of it, and `bound` from then on. The run records the binding,
synced, before it acts on the answer, so a root whose data replicas took
part is always recorded bound. What the root's journals hold decides
nothing. The first registration of an id binds its root, and a registration
of the bound root changes nothing. A released slot binds only an `empty`
root other than the released one, and the released root never binds again
(`crates/ursula-control/src/placement/apply.rs`). The
placement status shows every slot: the bootstrapped cluster's node records,
and before Bootstrap the `registering` view's map from each registered id to
its slot.

The registration judges a refusal for another root by how the run stands on
its root (`crates/ursula-raft/src/meta/registration.rs`,
`crates/ursula-raft/src/meta/root.rs`). An unbound root never fences
itself, and a restart keeps it unbound whatever its meta replica wrote
before, a vote floor for example. Its data replicas open with the run
but are held out from its open until meta binds the root and then through
the predecessor wait (`crates/ursula-raft/src/predecessor_wait.rs`): they
grant no vote, run no gate driver, write no vote floor and no snapshot
object, so their gates stay closed and they take no replication. Its meta
replica's votes and genesis vote floor are not held before an answer, so a
forming cluster's meta group elects. Its meta barrier rounds are held until
the binding and through the wait, as the data replicas are. A meta leader
whose peer table binds the id to another root refuses such a barrier
anyway, and the hold also covers a meta leader with no slot or entry for
the id yet. A barrier needs a meta leader, which answers the registration
too, so a forming cluster still forms. A new node of a bootstrapped cluster
joins meta's barrier rounds a predecessor wait after its binding. A fresh
cluster's data groups therefore form only once meta answered its nodes'
registrations, and genesis values that disagree, which keep meta from
forming, keep the data groups from forming too. A run of an
unbound root whose meta journal or meta replica does not open gets no
answer, so its data replicas stay held for that whole run. That is safe, and
it is the one meta failure that stops a node from serving data. A bound root
does not wait for meta. A refusal for another root makes the run owe the
predecessor wait:
from then on its meta replica grants no vote and writes no floor, and the
node sheds every leadership. Its registration status is `root_refused` with
the slot, readiness reports `root_refused`, and it registers again at most
5 seconds apart. When the meta leader is the running process of the same
id, the refusal comes only if the address `raft.peers` lists for the id, on
the new run, reaches that process: a peer names the id as the leader, the
run's own meta replica refuses the write before proposing it since it does
not lead, so the run sends its registration to that address
(`crates/ursula-raft/src/meta/handle.rs`). When the address reaches the new
run itself, as when a replacement takes over the id's DNS name while the old
process keeps its disk and its meta leadership, the registration gets the
same not-leader answer back. While that holds the run gets no answer and no
`root_refused`, and its data replicas stay held as for any run without an
answer. Once an operator released the old root it binds with no
restart, waits out its predecessor (readiness `predecessor_wait`), and its
replicas rejoin through their gates as in the rest of this section.

A bound root is superseded for good on a registration refused for another
root, on any applied view that
shows its root released, and on a view a meta read barrier confirmed that
binds its id to another root. An unconfirmed view may show the slot of a
replica still applying history, so only a release counts there. A
superseded process takes part in no Raft traffic, writes nothing more to
its WAL, never records a clean end, answers clients `503` and reports
readiness `superseded` until it exits.

A new disk under a removed id is refused with `node_removed` until the
removal completes. Its run judges that by its standing too: an unbound root
is held out as a refused one is (registration and readiness
`removal_pending`), registers again with a back-off capped at 30 seconds,
since each refusal is a meta entry, and binds with no restart once the id is
vacant. A bound root refused as removed is the removed life's own process.
A vacant id's new life then runs through the same binding, predecessor wait,
meta learner join, vote floor and recovery gate as any new node: its
replicas are created only by moves, and an empty replica refuses every vote
and acknowledgement until a live leader's barrier gave it a floor and it
caught up to the barrier. An empty log whose persisted vote is committed
above genesis, a live leader's (such a floor, or the vote OpenRaft saves
before it appends a leader's entries), opens with its gate refusing every
candidate, across a restart too (`GroupRejoin::durable`). A seed follower at
genesis that saved a leader's vote before its first entry opens so as well:
safe, at the cost of liveness in a narrow genesis corner.

`ursulactl node replace-disk --node N --expect-root R` releases `R`
through `POST /__ursula/placement/nodes/{node}/replace-disk` on another
node's admin plane, a compare-and-set on the expected root that answers the
node's record and `409` (`stale_root`) for a slot on another root. It reads
`N`'s slot from a confirmed view first. Without `--force` it refuses when
`N`'s own process still runs on `R` or reports ready. A release is safe only
once the old disk is revoked: the old process ended, its volume was detached
or destroyed, or its host is shut down. A process without its disk stops
within its disk lease, and the new root waits longer than any lease from its
binding, so the old process falls silent first.

## 3. Admin surface

The admin plane binds `server.admin_listen`, which is pod loopback by default
(`admin_router` in `crates/ursula/src/lib.rs`). Its per-group routes name a
`{target}`, a data group's id or `meta`, the meta group
(`parse_raft_target`). The purge route serves data groups only and answers
`400` for `meta`. The placement routes
(`crates/ursula/src/placement_status.rs`) submit to the meta group:

| Route | Purpose |
| --- | --- |
| `POST /__ursula/raft/{target}/leader/transfer/{node}` | Transfer leadership. |
| `GET /__ursula/raft/{target}/quorum` | Confirm a fresh quorum prefix for this group. |
| `POST /__ursula/raft/{target}/self-election` | Start an election on this replica while its term is unchanged. |
| `POST /__ursula/raft/{target}/recovery/accept-unsynced-loss` | Take a recovery plan for a stalled group. Its `floor` names the plane (`meta`, or `seeded` or `certified` for a data group), and a floor of the other plane is refused with `floor_other_plane` before the plan runs. A `certified` floor names the membership entry the group's last convergence certified: the plan's leader refuses unless it holds it (`floor_not_held`), and every replica that holds it keeps it through a cut. |
| `POST /__ursula/raft/{target}/snapshot`, `.../purge` | Build a snapshot or purge the log. |
| `POST`/`DELETE /__ursula/leadership-shed/maintenance` | Set or clear the maintenance-drain mark. |
| `POST /__ursula/placement/groups/{group}/move` | Move a live group to `to`, as many voters as it has, while its placement is at `expected` (`RequestMove`). A move of a moving group retargets it, and a move to its source cancels it. |
| `POST /__ursula/placement/move-limit` | Set how many groups may move at once (`SetMoveLimit`). |
| `POST /__ursula/placement/nodes/{node}/replace-disk` | Release the root the node id is bound to, given as `{"expect_root": R}` (section 2). |
| `POST /__ursula/placement/nodes/{node}/cordon`, `.../uncordon`, `.../decommission` | Change the node's lifecycle (`SetNodeLifecycle`), with no body. The answer is `{"lifecycle": L}`, the lifecycle after the change, `removed` for a decommission of a node with no role. A meta voter's decommission answers `409` (`meta_voter`). |

`GET /__ursula/placement/groups/{group}`, on the client and the admin
listener, answers the group's placement in the node's view, confirmed by a
meta read barrier with `?confirmed=true` on the admin listener only, and the
node's replica of the group as its metrics show it, with the reconcile
shell's status. Every refusal of a placement route is one
`PlacementApiError`, built from the meta write's error or the view's
refusal (`crates/ursula-raft/src/meta/api.rs`), with its reason, whether the
write may have applied, and for a stale placement the placement as
`current`. It answers `404` for an unknown group or node, `409` for another
refusal of the meta state machine, `503` while the meta group cannot answer,
and `504` when the write may have applied. A move's leader adds its learners
and promotes each once it caught up and its node's participation answer
shows its recovery gate open (section 2). The shells count their steps in
`ursula.placement.reconcile_steps_total{step, outcome}`, and
`ursula.placement.reconcile_waiting{reason}` and
`ursula.placement.oldest_move_age_seconds` show why replicas wait and how
long the oldest move runs.

`ursulactl placement move` and `cancel` (`crates/ursula-ctl/src/placement/moves.rs`)
send these moves. Each pass reads a confirmed view and decides every group
with the kernel's own `ControlPlaneState::check`, so the tool holds no copy
of a rule. A group already stable at or moving to its target counts as done,
a moving group keeps its target unless the move retargets, cancels or names
the move's key, and a refusal that `ControlError::requeue` classes as retry,
such as `move_limit`, queues the group for the next pass. An accepted move is
applied to the pass's view at the entry that answered it, so the pass counts
it against the limit. A write that may have applied is decided again from
the next confirmed view. `ursulactl placement status` finds each moving
group's leader by asking every node the group moves from or to for its
replica, and flags a leader whose `target_since` trails the view's
placement.

Every server generates a fresh process incarnation at startup and publishes
it on all listeners. Every mutating admin request, and the quorum proof, must
carry it in `x-ursula-process-incarnation`. A missing header answers
`428 Precondition Required` and a different incarnation answers
`412 Precondition Failed`. A maintenance plan therefore stops when its target
process restarts instead of acting on a new process it never observed.
`ursulactl` remembers the incarnation it first observed for each node and
sends it with every mutation of the same command.

The maintenance-drain mark makes a node shed its leaderships, stop
campaigning and refuse leadership transfers. `ursulactl drain` sets it and
waits until the node leads nothing, the meta group included, and `undrain`
clears it. The node hands its meta leadership away itself, and `ursulactl`
reads it from the `meta` field of the node's metrics, apart from
`raft_groups`. The mark lives in the process, so a restarted server starts
without it.

Readiness and maintenance eligibility are two answers from one report
(`check_raft_maintenance` in `crates/ursula-raft/src/maintenance.rs`, schema
version 2). The inventory comes from the node's placement view: the groups in
which its bootstrapped view gives the node a role, each with its role, its
target voters and whether the replica counts as a voter by the one voter
predicate. The voter checks come from each replica's effective membership. A
replica that does not count as a voter, such as an incoming learner, is
checked only for being stopped. That blocks nothing while the report lists
the replica in `expected_groups` or `unplaced`. Before a bootstrapped view
and while meta is damaged the report lists no replica, so a stopped replica
blocks as a voter's would. Node issues come
from the view, the meta replica's status and the hosting driver's: a node
that does not know its groups (`placement_unknown`, a wiped voter before meta
answers), a view that has not bootstrapped, a genesis mismatch, a meta group
without a leader for 30 s, a damaged meta replica, which replaces every issue
the view gives, a configured group count or replication factor the cluster
does not share, and a removed node (`node_removed`), which replaces every
other node issue. A removed node has no expected group, so each replica it
still runs is `unplaced_replica` and keeps its voter checks. Group issues name a missing placed replica, a replica
held without a role (`unplaced_replica`, listed with the last answer the
node's membership asker got about it and the stage of its teardown), an incomplete voter set, a member
without a role (`unplaced_member`: the leader removes such a learner once the
group is seeded or its voters equal the target, and such a voter only by a
move or by leaving a joint configuration),
a move of the group in the view (`move_in_progress`, for every role, a
replica that does not count as a voter included), `joint_membership`,
`apply_lag`, `apply_stopped` or `move_stalled` on the leader of a stalled
move. A replica that counts as a voter also reports
`leader_not_acknowledged` until it acknowledges its group's leader in this
run (`crates/ursula-raft/src/rejoin/acknowledge.rs`): it accepted an append
that took its log to the leader's commit index, or it leads with a live
quorum. A restarted replica may know its leader from its persisted vote
before the leader counts it, and a node ready in that gap would let a roll
stop the group's next voter while the group has no live quorum. The wait
ends without an acknowledgement once no leader's append reached the replica
within `LEADER_CONTACT_GRACE` (10 s) of its open, nor within the last 3 s
(`no_leader_contact`): its group has no leader that could count it. The
acknowledgement holds for the run, so a leader lost later on other nodes
never takes the node out of service. Each group's metrics carry it as
`maintenance.leader_acknowledgement`. A voter missing from an incomplete voter set comes back only under a
moving target that holds it, since the leader of a moving group adds every
target voter its membership lacks as a learner. A node with no group is
ready. `GET /__ursula/ready` uses
`serving_ready()`, which reads only the node's own state. It ignores
incomplete voter sets, members and replicas without a role, moves, joint
membership, stopped apply and a stalled move, so healthy survivors keep
serving while a peer catches up. It also ignores what a group's quorum on
other nodes decides: `leader_unknown`, `leader_outside_voters` and
`membership_uncommitted` (an effective membership entry above the replica's
commit index). A meta outage, or a group whose quorum is lost on other
nodes, therefore never makes a node unready, and Kubernetes never replaces
healthy pods for a remote fault. Maintenance tooling uses `ready()`, which
ignores only a meta group without a leader, a damaged meta replica and a
removal, so a second disruption waits for full redundancy. `ursulactl
wait-ready` also reads every node's `GET /__ursula/ready`, so it waits for
the same acknowledgements. The readiness body includes the full report.

## 4. Kubernetes integration

The chart's StatefulSet always updates by `RollingUpdate` under the `Parallel`
pod management policy. The controller replaces one pod at a time, from the
highest ordinal down, and moves on only once the replaced pod passes its
readiness probe (`GET /__ursula/ready`), which the chart always renders. The
chart renders `rollingUpdate.partition: 0`, so a pod the controller recreates
mid-roll takes the update revision: with no `rollingUpdate`, the controller
creates a missing pod whose ordinal is below the count of old-revision pods at
the old revision, and under `Parallel` (Kubernetes 1.37 and later) it deletes
an unready old-revision pod at once, so the two loop. The same release of the
controller first replaces every pod already unready on the old revision, all
at once, and a ready pod only while every other pod is ready. A
replaced voter runs the graceful shutdown on `SIGTERM`: it hands off its
leaderships, then records a clean shutdown, so its restart reads its journals
strictly. Between the two it drains its HTTP listeners
(`serve_until_shutdown` in `crates/ursula-observability/src/serve.rs`): a
listener refuses new connections, every HTTP/1 answer it starts from then on
carries `Connection: close`, and a connection that was idle when the drain began stays
open for up to `CLOSE_NOTICE` (1 s), so a request sent on it is answered. The
gateway reuses an idle upstream connection for at most `CLIENT_IDLE_BOUND`
(0.5 s). A gateway request can still fail with `502` on a connection the node's
kernel completed but the node had not accepted when its listener closed, and
on one whose last answer started before the drain, which closes without
`Connection: close`. The controller does not look at the other pods, so an upgrade starts
only once `ursulactl verify-cluster` passes, and the default
PodDisruptionBudget limits evictions to one server pod at a time.

`Parallel` matters for a fresh install and for a listener move
(`server.clusterListen`, `server.ports.cluster`). A fresh cluster forms only
once every pod is up, and after a listener move every server pod is deleted at
once and the controller recreates them together. Under `OrderedReady` it would
create one at a time, each waiting for a readiness that needs the others.

The gateway Deployment's upstream list names every server pod, so a change of
`server.replicaCount` rolls the gateway pods too. A terminating gateway pod
keeps serving for `gateway.preStopDelaySeconds` in a preStop hook, so that
every node's Service proxy stops sending it new connections before it gets
`SIGTERM`. It then drains through the same `serve_until_shutdown` as a node,
within `gateway.gracefulShutdownTimeoutSeconds`, which the chart keeps inside
the pod's grace period.

A pod's node id is its ordinal plus one, so `server.replicaCount` names the
node ids. A higher count adds nodes that host nothing until groups move onto
them, and a lower count drops the highest ids, whose removals complete once
their pods are gone. Before every upgrade and rollback that changes the
count, the chart's `scale-check` hook
(`charts/ursula/templates/scale-check.yaml`) reads the live StatefulSet's
count and runs `ursulactl node verify-removed` for every id a lower count
drops, against the meta leader's view. For every id a higher count starts it
runs `verify-joinable`, which waits for a pending removal, then, for each
started ordinal whose PVC still exists, `verify-vacant`, and acts on its
exit status alone: it deletes the PVC of a vacant id, keeps the PVC of an id
in a life and refuses the raise otherwise. The StatefulSet keeps its PVCs on
a scale-down (`Retain`), so a scale-down that skipped the hook comes back on
its volumes. It refuses a raise from one pod. That cluster
recorded one meta voter and a replication factor of 1 at its bootstrap, and
the chart sets neither `raft.meta_voters` nor
`raft.placement.replication_factor`, so the pods of a raised count would
claim the defaults and report `replication_factor_mismatch`.
