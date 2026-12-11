//! Snapshot packs share group directories, so every sweep page must protect
//! all streams' visible and pending packs, plus the GC queue's grace.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use ursula_shard::BucketStreamId;
use ursula_shard::RaftGroupId;
use ursula_stream::PackBody;
use ursula_stream::PackRef;

use crate::COLD_ORPHAN_SWEEP_MAX_PACKS_PER_DIR;
use crate::ColdStore;
use crate::CreateStreamRequest;
use crate::DeleteStreamRequest;
use crate::ExternalPayloadRef;
use crate::InMemoryGroupEngineFactory;
use crate::PackedPublishRequest;
use crate::ProposedUpload;
use crate::PublishSnapshotRequest;
use crate::RuntimeConfig;
use crate::ShardRuntime;
use crate::StagePacksRequest;
use crate::UploadFence;
use crate::new_snapshot_pack_path;

#[tokio::test]
async fn sweep_and_gc_protect_visible_pending_and_deleted_incarnations() {
    let store = Arc::new(ColdStore::memory().unwrap());
    let runtime = ShardRuntime::spawn_with_engine_factory_and_cold_store(
        RuntimeConfig::new(1, 1),
        InMemoryGroupEngineFactory::with_cold_store(Some(store.clone())),
        Some(store.clone()),
    )
    .unwrap();
    let group = RaftGroupId(0);
    // Only one stream is visited per step. The group directory contains both.
    let mut paths = Vec::new();
    let mut streams = Vec::new();
    for name in ["a", "z"] {
        let stream = BucketStreamId::new("packs", name);
        let created = runtime
            .create_stream(CreateStreamRequest::new(
                stream.clone(),
                "application/octet-stream",
            ))
            .await
            .unwrap();
        let mut packs = Vec::new();
        for id in ["visible", "pending"] {
            let path = new_snapshot_pack_path(&stream, group.0, created.incarnation);
            store.write_chunk(&path, b"pack").await.unwrap();
            paths.push(path.clone());
            packs.push(PackRef {
                id: id.to_owned(),
                body: PackBody::Object(ExternalPayloadRef {
                    s3_path: path,
                    payload_len: 4,
                    object_size: 4,
                }),
            });
        }
        runtime
            .stage_packs(StagePacksRequest {
                stream_id: stream.clone(),
                batch: format!("{:032x}", 1),
                packs,
                oldest_part_ms: 1_000_000,
                now_ms: 1,
                upload: Some(ProposedUpload::new(UploadFence::Unreplicated)),
                if_incarnation: Some(created.incarnation),
            })
            .await
            .unwrap();
        let mut digest = crate::SnapshotDigest::new("application/octet-stream");
        digest.update(b"index");
        runtime
            .publish_snapshot(PublishSnapshotRequest {
                stream_id: stream.clone(),
                snapshot_offset: 0,
                content_type: "application/octet-stream".to_owned(),
                payload: Bytes::from_static(b"index"),
                cold_body: None,
                now_ms: 1,
                expected_incarnation: None,
                if_incarnation: Some(created.incarnation),
                packed: Some(PackedPublishRequest {
                    base: None,
                    pack_ids: vec!["visible".to_owned()],
                    digest: digest.finalize().to_string(),
                }),
            })
            .await
            .unwrap();
        streams.push(stream);
    }
    let deleted = BucketStreamId::new("packs", "deleted");
    runtime
        .create_stream(CreateStreamRequest::new(
            deleted.clone(),
            "application/octet-stream",
        ))
        .await
        .unwrap();
    let orphan = new_snapshot_pack_path(&deleted, group.0, 999);
    store.write_chunk(&orphan, b"orphan").await.unwrap();
    runtime
        .delete_stream(DeleteStreamRequest {
            stream_id: deleted,
            now_ms: 0,
            if_incarnation: None,
        })
        .await
        .unwrap();
    let young = runtime
        .sweep_cold_orphans_group_once(group, 1, 86_400_000)
        .await
        .unwrap();
    assert_eq!(young.orphans_deleted, 0);
    tokio::time::sleep(Duration::from_millis(5)).await;
    let mut reclaimed = 0;
    for _ in 0..4 {
        reclaimed += runtime
            .sweep_cold_orphans_group_once(group, 1, 0)
            .await
            .unwrap()
            .orphans_deleted;
    }
    assert_eq!(
        reclaimed, 1,
        "only the deleted stream's orphan is reclaimed"
    );
    for path in &paths {
        assert_eq!(store.object_size(path).await.unwrap(), 4);
    }

    // A delete releases visible AND pending packs by exact path. The orphan
    // sweep must respect this queue even when its own grace has elapsed.
    let now = crate::unix_time_ms();
    for stream in &streams {
        runtime
            .delete_stream(DeleteStreamRequest {
                stream_id: stream.clone(),
                now_ms: now,
                if_incarnation: None,
            })
            .await
            .unwrap();
    }
    runtime
        .sweep_cold_orphans_group_once(group, 1, 0)
        .await
        .unwrap();
    runtime.run_cold_gc_group_once(group, 64).await.unwrap();
    for path in &paths {
        assert_eq!(
            store.object_size(path).await.unwrap(),
            4,
            "GC grace protects {path}"
        );
    }
    // Advance only the test snapshot's release deadlines; no wall-clock wait.
    let mut snapshot = runtime.snapshot_group(group).await.unwrap();
    for entry in &mut snapshot.stream_snapshot.pending_cold_gc {
        entry.not_before_ms = 0;
    }
    runtime.install_group_snapshot(snapshot).await.unwrap();
    runtime.run_cold_gc_group_once(group, 64).await.unwrap();
    for path in &paths {
        assert_eq!(
            store.object_size(path).await.unwrap_err().kind(),
            std::io::ErrorKind::NotFound
        );
    }
    assert_eq!(
        runtime.metrics().snapshot().cold_gc_foreign_paths_refused,
        0
    );
}

/// Stages one batch of the stream's packs, each `(id, path)` an object.
async fn stage_object_packs(
    runtime: &ShardRuntime,
    stream: &BucketStreamId,
    incarnation: u64,
    batch: u32,
    packs: &[(&str, &str)],
) {
    runtime
        .stage_packs(StagePacksRequest {
            stream_id: stream.clone(),
            batch: format!("{batch:032x}"),
            packs: packs
                .iter()
                .map(|(id, path)| PackRef {
                    id: (*id).to_owned(),
                    body: PackBody::Object(ExternalPayloadRef {
                        s3_path: (*path).to_owned(),
                        payload_len: 4,
                        object_size: 4,
                    }),
                })
                .collect(),
            oldest_part_ms: 1_000_000,
            now_ms: 1,
            upload: Some(ProposedUpload::new(UploadFence::Unreplicated)),
            if_incarnation: Some(incarnation),
        })
        .await
        .expect("stage packs");
}

/// Runs one whole sweep cycle, one stream a step, and returns how many
/// objects it deleted.
async fn sweep_cycle(runtime: &ShardRuntime, group: RaftGroupId) -> u64 {
    let mut deleted: u64 = 0;
    loop {
        let step = runtime
            .sweep_cold_orphans_group_once(group, 1, 0)
            .await
            .expect("sweep step");
        deleted = deleted.saturating_add(step.orphans_deleted);
        if step.cycle_completed {
            return deleted;
        }
    }
}

/// The pack listing is paged. Across a page boundary, and for a pack that
/// gains a reference after an earlier page's step, the sweep never deletes
/// a referenced pack; across cycles it reaches every unreferenced one. The
/// packs' stream is never in the step that lists the packs, so only the
/// group-wide references protect them.
#[tokio::test]
async fn paged_pack_sweep_never_deletes_a_referenced_pack() {
    const PAGE: usize = COLD_ORPHAN_SWEEP_MAX_PACKS_PER_DIR;
    let store = Arc::new(ColdStore::memory().unwrap());
    let runtime = ShardRuntime::spawn_with_engine_factory_and_cold_store(
        RuntimeConfig::new(1, 1),
        InMemoryGroupEngineFactory::with_cold_store(Some(store.clone())),
        Some(store.clone()),
    )
    .unwrap();
    let group = RaftGroupId(0);
    // The cycle's first step, which lists the pack directory, visits only
    // this stream.
    runtime
        .create_stream(CreateStreamRequest::new(
            BucketStreamId::new("packs", "a"),
            "application/octet-stream",
        ))
        .await
        .unwrap();
    let stream = BucketStreamId::new("packs", "paged");
    let created = runtime
        .create_stream(CreateStreamRequest::new(
            stream.clone(),
            "application/octet-stream",
        ))
        .await
        .unwrap();
    let mut paths = (0..PAGE + 3)
        .map(|_| new_snapshot_pack_path(&stream, group.0, created.incarnation))
        .collect::<Vec<_>>();
    paths.sort();
    paths.dedup();
    assert_eq!(paths.len(), PAGE + 3);
    for path in &paths {
        store.write_chunk(path, b"pack").await.unwrap();
    }
    // The last pack of the first page is visible, the first of the second
    // pending; the next one gains its reference between the two pages.
    let last_of_first = paths[PAGE - 1].clone();
    let first_of_second = paths[PAGE].clone();
    let late = paths[PAGE + 1].clone();
    let kept = [&last_of_first, &first_of_second, &late];
    stage_object_packs(&runtime, &stream, created.incarnation, 1, &[
        ("visible", &last_of_first),
        ("pending", &first_of_second),
    ])
    .await;
    let mut digest = crate::SnapshotDigest::new("application/octet-stream");
    digest.update(b"index");
    runtime
        .publish_snapshot(PublishSnapshotRequest {
            stream_id: stream.clone(),
            snapshot_offset: 0,
            content_type: "application/octet-stream".to_owned(),
            payload: Bytes::from_static(b"index"),
            cold_body: None,
            now_ms: 1,
            expected_incarnation: None,
            if_incarnation: Some(created.incarnation),
            packed: Some(PackedPublishRequest {
                base: None,
                pack_ids: vec!["visible".to_owned()],
                digest: digest.finalize().to_string(),
            }),
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;

    assert_eq!(
        sweep_cycle(&runtime, group).await,
        u64::try_from(PAGE - 1).unwrap(),
        "the first page loses every pack but the visible one"
    );
    for path in kept {
        assert_eq!(store.object_size(path).await.unwrap(), 4);
    }

    stage_object_packs(&runtime, &stream, created.incarnation, 2, &[(
        "late", &late,
    )])
    .await;
    assert_eq!(
        sweep_cycle(&runtime, group).await,
        1,
        "the second page loses only its unreferenced pack"
    );
    assert_eq!(
        sweep_cycle(&runtime, group).await,
        0,
        "the next walk starts over"
    );

    for path in &paths {
        let size = store.object_size(path).await;
        if kept.contains(&path) {
            assert_eq!(size.unwrap(), 4, "referenced pack {path} is kept");
        } else {
            assert_eq!(
                size.unwrap_err().kind(),
                std::io::ErrorKind::NotFound,
                "unreferenced pack {path} is reclaimed"
            );
        }
    }
}
