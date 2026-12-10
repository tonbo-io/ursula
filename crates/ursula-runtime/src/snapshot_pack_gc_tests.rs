//! Snapshot packs share group directories, so every sweep page must protect
//! all streams' visible and pending packs, plus the GC queue's grace.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use ursula_shard::BucketStreamId;
use ursula_shard::RaftGroupId;
use ursula_stream::PackBody;
use ursula_stream::PackRef;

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
