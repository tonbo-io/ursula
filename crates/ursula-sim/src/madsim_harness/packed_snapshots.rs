//! Packed batches, publications and reads on real journal-backed OpenRaft.
//! The driver owns assembly/definite-refusal cleanup as the HTTP layer does;
//! it checks P1-P5 from applied state and the shared cold store after every
//! acknowledgement, churn and reopen. HTTP framing is covered by `ursula`.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use bytes::Bytes;
use ursula_raft::RaftCommand;
use ursula_raft::RaftGroupEngine;
use ursula_runtime::ColdSnapshotBody;
use ursula_runtime::ColdStore;
use ursula_runtime::ColdWriteAdmission;
use ursula_runtime::CreateStreamRequest;
use ursula_runtime::ExternalPayloadRef;
use ursula_runtime::GroupEngine;
use ursula_runtime::PackedPublishRequest;
use ursula_runtime::ProposedUpload;
use ursula_runtime::PublishSnapshotRequest;
use ursula_runtime::ReadSnapshotRequest;
use ursula_runtime::SnapshotDigest;
use ursula_runtime::StagePacksRequest;
use ursula_runtime::StreamErrorCode;
use ursula_runtime::cold_uploads::fence_ledger;
use ursula_runtime::cold_uploads::fence_ledger::UnfencedNaming;
use ursula_runtime::new_external_payload_path;
use ursula_runtime::new_snapshot_pack_path;
use ursula_shard::BucketStreamId;
use ursula_stream::ColdGcTarget;
use ursula_stream::PackBody;
use ursula_stream::PackRef;
use ursula_stream::StreamCommand;
use ursula_stream::sim_controls::Defence;
use ursula_stream::sim_controls::set_off;

use super::build_restartable_three_node_cluster_with_cold_store;
use super::cold_upload_fence::change_leader;
use super::cold_upload_fence::engine_index;
use super::cold_upload_fence::reelect;
use super::cold_upload_fence::settled_leader;
use super::leader_upload;
use super::placement;
use super::raft_scenarios::apply_barrier;
use super::run_with_madsim;
use super::sim_cold_store;
use super::sim_network_policy;
use super::standalone_wal_metrics;

const OCTET: &str = "application/octet-stream";
const DEFAULT_SEEDS: [u64; 4] = [11, 29, 47, 61];
const ROUNDS: u64 = 6;
const OLD_PART_MS: u64 = 1_000_000;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Control {
    Production,
    Unfenced,
    SharedName,
}

struct Reset;
impl Drop for Reset {
    fn drop(&mut self) {
        set_off(Defence::UploadFence, false);
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Report {
    unfenced: Vec<UnfencedNaming>,
    missing_live: BTreeSet<String>,
    refused: u64,
    reads: u64,
    restarts: u64,
}

/// An independent accounting/reference view of acknowledged operations.
#[derive(Default)]
struct Expected {
    visible: Vec<String>,
    pending: BTreeMap<String, PackRef>,
    released: BTreeSet<String>,
    bytes: BTreeMap<String, Vec<u8>>,
    floor: BTreeMap<usize, u64>,
    index: Option<(String, usize)>,
}

fn batch(round: u64, attempt: u64) -> String {
    format!("{:032x}", round.saturating_mul(10).saturating_add(attempt))
}

async fn assemble(store: &ColdStore, path: &str, source: &str) -> PackRef {
    // Two pieces force ordered assembly rather than the one-part copy shortcut.
    let mut writer = store.open_object_writer(path).await.expect("open assembly");
    for _ in 0..2 {
        let bytes = store
            .read_whole_object_range(source, 4, 0, 4)
            .await
            .expect("read staged part");
        writer
            .write(bytes.into())
            .await
            .expect("copy part in order");
    }
    let size = writer.close().await.expect("finish assembly");
    PackRef {
        id: blake3::hash(path.as_bytes()).to_hex().to_string(),
        body: PackBody::Object(ExternalPayloadRef {
            s3_path: path.to_owned(),
            payload_len: size,
            object_size: size,
        }),
    }
}

fn stage(
    stream: &BucketStreamId,
    key: String,
    packs: Vec<PackRef>,
    upload: Option<Arc<ProposedUpload>>,
) -> StagePacksRequest {
    StagePacksRequest {
        stream_id: stream.clone(),
        batch: key,
        packs,
        oldest_part_ms: OLD_PART_MS,
        now_ms: 1,
        upload,
        if_incarnation: None,
    }
}

impl Expected {
    fn staged(&mut self, packs: &[PackRef]) {
        for pack in packs {
            self.bytes
                .insert(pack.object_path().unwrap().to_owned(), b"packpack".to_vec());
            self.pending.insert(pack.id.clone(), pack.clone());
        }
    }

    fn published(&mut self, ids: Vec<String>, index: String, size: usize) {
        for id in &self.visible {
            if !ids.contains(id) {
                self.released.insert(id.clone());
            }
        }
        for id in &ids {
            self.pending.remove(id);
        }
        self.visible = ids;
        self.index = Some((index, size));
    }

    /// P1/P2/P4 and the monotonic floor of P5, on every caught-up replica.
    async fn check(
        &mut self,
        engines: &mut [RaftGroupEngine],
        store: &ColdStore,
        stream: &BucketStreamId,
        report: &mut Report,
    ) {
        let leader = settled_leader(engines).await;
        apply_barrier(
            engines,
            engine_index(leader),
            "packed acknowledgements applied",
        )
        .await;
        for (node, engine) in engines.iter_mut().enumerate() {
            let snapshot = engine
                .snapshot(placement())
                .await
                .expect("read applied snapshot");
            let entry = snapshot
                .stream_snapshot
                .streams
                .iter()
                .find(|entry| entry.metadata.stream_id == *stream)
                .expect("stream exists");
            let floor = entry.packs.batch_floor_ms.unwrap_or(0);
            let previous = self.floor.entry(node).or_default();
            assert!(floor >= *previous, "P5: batch floor moved backwards");
            *previous = floor;
            let visible = entry
                .visible_snapshot
                .as_ref()
                .map(|s| s.packs.iter().map(|p| p.id.clone()).collect::<Vec<_>>())
                .unwrap_or_default();
            assert_eq!(
                visible, self.visible,
                "P2: visible set differs from acknowledged publishes"
            );
            let pending = entry
                .packs
                .pending
                .iter()
                .map(|p| (p.pack.id.clone(), p.pack.clone()))
                .collect::<BTreeMap<_, _>>();
            assert_eq!(
                pending, self.pending,
                "P5: batch staged twice or lost pending packs"
            );
            for id in visible.iter().chain(pending.keys()) {
                assert!(
                    !self.released.contains(id),
                    "P2: released pack {id} was named again"
                );
            }
            let expected_bytes = self
                .pending
                .values()
                .map(PackRef::size)
                .fold(0, u64::saturating_add)
                .saturating_add((self.visible.len() as u64).saturating_mul(8))
                .saturating_add(self.index.as_ref().map_or(0, |(_, size)| *size as u64));
            let usage = engine
                .bucket_usage(placement())
                .await
                .expect("read billed bytes");
            assert_eq!(
                usage
                    .snapshot_bytes
                    .get(&stream.bucket_id)
                    .copied()
                    .unwrap_or(0),
                expected_bytes,
                "P4: billed bytes differ"
            );
            let mut objects = entry
                .packs
                .pending
                .iter()
                .map(|p| &p.pack)
                .collect::<Vec<_>>();
            if let Some(visible) = &entry.visible_snapshot {
                objects.extend(&visible.packs);
            }
            // Over-release: no queued cold GC path may name a pack that this
            // replica still holds as visible or pending.
            let live = objects
                .iter()
                .filter_map(|pack| pack.object_path())
                .collect::<BTreeSet<_>>();
            for gc in &snapshot.stream_snapshot.pending_cold_gc {
                if let ColdGcTarget::Paths(paths) = &gc.target {
                    for path in paths {
                        assert!(
                            !live.contains(path.as_str()),
                            "P1: GC queue names live pack {path} on node {node}"
                        );
                    }
                }
            }
            for pack in objects {
                let path = pack.object_path().expect("cold pack");
                match store.object_size(path).await {
                    Ok(size) => assert_eq!(size, pack.size(), "P1: pack size"),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                        report.missing_live.insert(path.to_owned());
                        continue;
                    }
                    Err(error) => panic!("P1: pack stat failed: {error}"),
                }
                let bytes = store
                    .read_whole_object_range(path, pack.size(), 0, pack.size() as usize)
                    .await
                    .expect("P1: live pack reads");
                assert_eq!(bytes, self.bytes[path], "P1: live pack bytes changed");
                report.reads = report.reads.saturating_add(1);
            }
            // A release does not delete until grace; the test leaves reclamation
            // to runtime coverage and requires the held objects to remain here.
            for gc in &snapshot.stream_snapshot.pending_cold_gc {
                if let ColdGcTarget::Paths(paths) = &gc.target {
                    for path in paths {
                        if self.bytes.contains_key(path) {
                            assert!(
                                store.object_size(path).await.is_ok(),
                                "P1: released pack lost before grace"
                            );
                        }
                    }
                }
            }
            // A snapshot read is linearizable and served by the leader only; a
            // follower answers NotLeader. Every replica's applied set is
            // checked above.
            if node == engine_index(leader) && !self.visible.is_empty() {
                let read = engine
                    .read_snapshot(
                        ReadSnapshotRequest {
                            stream_id: stream.clone(),
                            snapshot_offset: None,
                            now_ms: 1,
                            read_index: None,
                        },
                        placement(),
                    )
                    .await
                    .expect("read latest pack set");
                assert_eq!(
                    read.packs.iter().map(|p| p.id.clone()).collect::<Vec<_>>(),
                    self.visible
                );
            }
        }
    }
}

async fn run(seed: u64, control: Control) -> Report {
    let _reset = Reset;
    set_off(Defence::UploadFence, control == Control::Unfenced);
    fence_ledger::arm();
    let store = Arc::new(sim_cold_store());
    let policy = sim_network_policy();
    let (registry, mut engines, wals, config, leader) =
        build_restartable_three_node_cluster_with_cold_store(policy.clone(), Some(store.clone()))
            .await;
    let stream = BucketStreamId::new("simulated", "packed-snapshots");
    let created = engines[engine_index(leader)]
        .create_stream(
            CreateStreamRequest::new(stream.clone(), OCTET),
            placement(),
            ColdWriteAdmission::default(),
        )
        .await
        .expect("create packed stream");
    let source = ursula_runtime::snapshot_part_path(
        &stream,
        placement().raft_group_id.0,
        created.incarnation,
        &ursula_runtime::new_snapshot_part_id(),
    );
    store
        .write_chunk(&source, b"pack")
        .await
        .expect("stage part");
    let mut expected = Expected::default();
    let mut report = Report {
        unfenced: Vec::new(),
        missing_live: BTreeSet::new(),
        refused: 0,
        reads: 0,
        restarts: 0,
    };
    let mut latest = None;
    for round in 0..ROUNDS {
        let uploader = settled_leader(&engines).await;
        let old_upload = leader_upload(&engines[engine_index(uploader)]);
        let old_path =
            new_snapshot_pack_path(&stream, placement().raft_group_id.0, created.incarnation);
        let old_pack = assemble(&store, &old_path, &source).await;
        // Churn happens after assembly and before either proposal.
        let churn = seed.wrapping_add(round) % 3;
        match churn {
            0 => {}
            1 => reelect(&engines, uploader, old_upload.fence()).await,
            _ => change_leader(&engines, &policy, uploader).await,
        }
        let winner = settled_leader(&engines).await;
        let path = if control == Control::SharedName && churn != 0 {
            old_path.clone()
        } else {
            new_snapshot_pack_path(&stream, placement().raft_group_id.0, created.incarnation)
        };
        let pack = assemble(&store, &path, &source).await;
        let pending_path =
            new_snapshot_pack_path(&stream, placement().raft_group_id.0, created.incarnation);
        let pending = assemble(&store, &pending_path, &source).await;
        let key = batch(round, 1);
        let packs = vec![pack.clone(), pending];
        let winner_upload = leader_upload(&engines[engine_index(winner)]);
        engines[engine_index(winner)]
            .stage_packs(
                stage(&stream, key.clone(), packs.clone(), Some(winner_upload)),
                placement(),
            )
            .await
            .expect("stage batch");
        expected.staged(&packs);
        // Repeat while all pending returns the original ids, without new objects.
        let repeated = engines[engine_index(winner)]
            .stage_packs(stage(&stream, key.clone(), Vec::new(), None), placement())
            .await
            .expect("repeat pending batch");
        assert_eq!(
            repeated.pack_ids,
            packs.iter().map(|p| p.id.clone()).collect::<Vec<_>>(),
            "P5: pending receipt"
        );
        expected
            .check(&mut engines, &store, &stream, &mut report)
            .await;
        let offset = round.saturating_mul(2).saturating_add(1);
        engines[engine_index(winner)]
            .append(
                ursula_runtime::AppendRequest::from_bytes(stream.clone(), vec![b'x']),
                placement(),
                ColdWriteAdmission::default(),
            )
            .await
            .expect("advance snapshot offset");
        let mut ids = vec![pack.id.clone()];
        if round % 2 == 1 {
            ids.extend(expected.visible.iter().cloned());
        }
        let index = format!("index-{round}").into_bytes();
        let index_path = new_external_payload_path(&stream);
        let index_upload = leader_upload(&engines[engine_index(winner)]);
        store
            .write_chunk(&index_path, &index)
            .await
            .expect("upload index");
        let mut digest = SnapshotDigest::new(OCTET);
        digest.update(&index);
        let digest = digest.finalize();
        engines[engine_index(winner)]
            .publish_snapshot(
                PublishSnapshotRequest {
                    stream_id: stream.clone(),
                    snapshot_offset: offset,
                    content_type: OCTET.to_owned(),
                    payload: Bytes::new(),
                    cold_body: Some(ColdSnapshotBody {
                        object: ExternalPayloadRef {
                            s3_path: index_path.clone(),
                            payload_len: index.len() as u64,
                            object_size: index.len() as u64,
                        },
                        digest: digest.clone(),
                        upload: index_upload,
                    }),
                    now_ms: 1,
                    expected_incarnation: None,
                    if_incarnation: Some(created.incarnation),
                    packed: Some(PackedPublishRequest {
                        base: latest,
                        pack_ids: ids.clone(),
                        digest,
                    }),
                },
                placement(),
            )
            .await
            .expect("publish packed snapshot");
        expected.published(ids, index_path, index.len());
        latest = Some(offset);
        engines[engine_index(winner)]
            .append(
                ursula_runtime::AppendRequest::from_bytes(stream.clone(), vec![b'x']),
                placement(),
                ColdWriteAdmission::default(),
            )
            .await
            .expect("advance for a resurrection attempt");
        if let Some(released) = expected.released.iter().next() {
            let mut digest = SnapshotDigest::new(OCTET);
            digest.update(b"revive");
            let refused = engines[engine_index(winner)]
                .publish_snapshot(
                    PublishSnapshotRequest {
                        stream_id: stream.clone(),
                        snapshot_offset: offset.saturating_add(1),
                        content_type: OCTET.to_owned(),
                        payload: Bytes::from_static(b"revive"),
                        cold_body: None,
                        now_ms: 1,
                        expected_incarnation: None,
                        if_incarnation: Some(created.incarnation),
                        packed: Some(PackedPublishRequest {
                            base: Some(offset),
                            pack_ids: vec![released.clone()],
                            digest: digest.finalize(),
                        }),
                    },
                    placement(),
                )
                .await
                .expect_err("released pack cannot be named again");
            assert_eq!(
                refused.code(),
                Some(StreamErrorCode::SnapshotConflict),
                "P2"
            );
        }

        let refused = engines[engine_index(winner)]
            .stage_packs(stage(&stream, key.clone(), Vec::new(), None), placement())
            .await
            .expect_err("partly consumed batch cannot stage again");
        assert_eq!(
            refused.code(),
            Some(StreamErrorCode::PackBatchConsumed),
            "P5"
        );

        let stale = engines[engine_index(uploader)]
            .stage_packs(
                stage(
                    &stream,
                    batch(round, 2),
                    vec![old_pack.clone()],
                    Some(old_upload),
                ),
                placement(),
            )
            .await;
        match stale {
            Ok(_) => expected.staged(&[old_pack]),
            Err(error) if error.applied_nothing() => {
                store
                    .delete_chunk(&old_path)
                    .await
                    .expect("delete only refused attempt");
                report.refused = report.refused.saturating_add(1);
            }
            Err(error) => panic!("unexpected ambiguous assembly: {error}"),
        }
        expected
            .check(&mut engines, &store, &stream, &mut report)
            .await;
        if control == Control::SharedName && !report.missing_live.is_empty() {
            break;
        }
        // A follower closes and reopens the real journal, preserving visible
        // and pending refs, receipts and snapshot-byte accounting.
        let follower = (winner % 3).saturating_add(1);
        let index = engine_index(follower);
        registry.unregister(follower);
        engines[index].shutdown().await.expect("stop follower");
        let restarted = super::recovery_wiring::start_gated_replica(
            follower,
            placement(),
            &config,
            wals[index]
                .open(placement(), standalone_wal_metrics(placement()))
                .await,
            |mut options| {
                options.cold_store = Some(store.clone());
                options
            },
            &registry,
            &policy,
            &super::recovery_wiring::fixed_placement(follower, 1..=3),
        )
        .await
        .expect("reopen follower journal");
        registry.register(follower, &restarted);
        engines[index] = restarted;
        report.restarts = report.restarts.saturating_add(1);
        expected
            .check(&mut engines, &store, &stream, &mut report)
            .await;
        // A late duplicate under the new leadership still sees partial consumption.
        let leader = settled_leader(&engines).await;
        let duplicate = engines[engine_index(leader)]
            .stage_packs(stage(&stream, key, Vec::new(), None), placement())
            .await
            .expect_err("late duplicate stays consumed");
        assert_eq!(
            duplicate.code(),
            Some(StreamErrorCode::PackBatchConsumed),
            "P5 after restart"
        );
    }
    if control != Control::SharedName {
        let leader = settled_leader(&engines).await;
        let _expired = engines[engine_index(leader)]
            .raft_handle()
            .client_write(RaftCommand::Stream(StreamCommand::ExpirePendingPacks {
                stream_id: stream.clone(),
                now_ms: 100_000_000,
            }))
            .await
            .expect("commit pending expiry");
        expected.released.extend(expected.pending.keys().cloned());
        expected.pending.clear();
        expected
            .check(&mut engines, &store, &stream, &mut report)
            .await;
        let duplicate = engines[engine_index(leader)]
            .stage_packs(stage(&stream, batch(0, 1), Vec::new(), None), placement())
            .await
            .expect_err("fully consumed batch stays consumed");
        assert_eq!(
            duplicate.code(),
            Some(StreamErrorCode::PackBatchConsumed),
            "P5 after expiry"
        );
    }
    report.unfenced = fence_ledger::disarm();
    report
}

fn seeds() -> Vec<u64> {
    std::env::var("PACKED_SNAPSHOT_SEEDS")
        .ok()
        .and_then(|range| {
            let (start, end) = range.split_once("..=")?;
            Some((start.parse().ok()?..=end.parse().ok()?).collect())
        })
        .unwrap_or_else(|| DEFAULT_SEEDS.to_vec())
}

#[test]
fn packed_snapshots_under_churn_partitions_and_restarts() {
    let _guard = super::tests::sim_test_guard();
    for seed in seeds() {
        let report = run_with_madsim(seed, run(seed, Control::Production));
        assert!(report.unfenced.is_empty(), "P3 / Invariant 13: {report:?}");
        assert!(report.missing_live.is_empty(), "P1: {report:?}");
        assert_eq!(report.restarts, ROUNDS);
        assert!(
            report.reads > 0 && report.refused > 0,
            "scenario exercised no read/refusal"
        );
    }
}

#[test]
fn packed_snapshots_replay() {
    let _guard = super::tests::sim_test_guard();
    let seed = DEFAULT_SEEDS[0];
    assert_eq!(
        run_with_madsim(seed, run(seed, Control::Production)),
        run_with_madsim(seed, run(seed, Control::Production))
    );
}

#[test]
fn negative_control_packed_assembly_commits_under_later_leadership() {
    let _guard = super::tests::sim_test_guard();
    let seed = DEFAULT_SEEDS[0];
    let report = run_with_madsim(seed, run(seed, Control::Unfenced));
    assert!(
        !report.unfenced.is_empty(),
        "P3 / Invariant 13 did not catch unfenced assembly: {report:?}"
    );
}

#[test]
fn negative_control_shared_pack_name_deletes_live_pack() {
    let _guard = super::tests::sim_test_guard();
    let seed = DEFAULT_SEEDS[0];
    let report = run_with_madsim(seed, run(seed, Control::SharedName));
    assert!(
        !report.missing_live.is_empty(),
        "P1 did not catch refused attempt deleting live pack: {report:?}"
    );
    assert!(report.refused > 0);
}

/// More than a ring's worth of real committed batches expire together. Their
/// parts survive, and a late replay after churn must be refused by the floor.
#[test]
fn packed_batch_floor_refuses_forgotten_duplicates_after_churn() {
    let _guard = super::tests::sim_test_guard();
    run_with_madsim(11, async {
        let store = Arc::new(sim_cold_store());
        let policy = sim_network_policy();
        let (_registry, mut engines, _wals, _config, leader) =
            build_restartable_three_node_cluster_with_cold_store(policy.clone(), Some(store)).await;
        let stream = BucketStreamId::new("simulated", "packed-floor");
        engines[engine_index(leader)]
            .create_stream(
                CreateStreamRequest::new(stream.clone(), OCTET),
                placement(),
                ColdWriteAdmission::default(),
            )
            .await
            .unwrap();
        for n in 0..1026 {
            let leader = settled_leader(&engines).await;
            let pack = PackRef {
                id: format!("pack-{n}"),
                body: PackBody::Inline(b"p".to_vec()),
            };
            engines[engine_index(leader)]
                .stage_packs(stage(&stream, batch(n, 1), vec![pack], None), placement())
                .await
                .unwrap();
        }
        let leader = settled_leader(&engines).await;
        let expire = StreamCommand::ExpirePendingPacks {
            stream_id: stream.clone(),
            now_ms: 100_000_000,
        };
        let _expired = engines[engine_index(leader)]
            .raft_handle()
            .client_write(RaftCommand::Stream(expire))
            .await
            .unwrap();
        change_leader(&engines, &policy, leader).await;
        let leader = settled_leader(&engines).await;
        let forgotten = engines[engine_index(leader)]
            .stage_packs(
                stage(
                    &stream,
                    batch(0, 1),
                    vec![PackRef {
                        id: "duplicate".to_owned(),
                        body: PackBody::Inline(b"p".to_vec()),
                    }],
                    None,
                ),
                placement(),
            )
            .await
            .expect_err("forgotten key's old parts are below floor");
        assert_eq!(forgotten.code(), Some(StreamErrorCode::PackBatchConsumed));
        apply_barrier(
            &engines,
            engine_index(leader),
            "expired receipt floor applied",
        )
        .await;
        for engine in &mut engines {
            let snapshot = engine.snapshot(placement()).await.unwrap();
            let entry = snapshot
                .stream_snapshot
                .streams
                .iter()
                .find(|e| e.metadata.stream_id == stream)
                .unwrap();
            assert!(entry.packs.pending.is_empty());
            assert_eq!(entry.packs.consumed.len(), 1024);
            assert_eq!(entry.packs.batch_floor_ms, Some(100_000_000));
            assert!(
                !entry
                    .packs
                    .consumed
                    .iter()
                    .any(|receipt| receipt.batch == batch(0, 1))
            );
        }
    });
}
