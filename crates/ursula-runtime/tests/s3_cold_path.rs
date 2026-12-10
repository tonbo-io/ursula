use std::sync::Arc;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use ursula_config::ColdBackend;
use ursula_runtime::AppendRequest;
use ursula_runtime::ColdStore;
use ursula_runtime::CreateStreamRequest;
use ursula_runtime::FollowerRead;
use ursula_runtime::InMemoryGroupEngineFactory;
use ursula_runtime::PlanColdFlushRequest;
use ursula_runtime::ReadStreamRequest;
use ursula_runtime::RuntimeConfig;
use ursula_runtime::ShardRuntime;
use ursula_shard::BucketStreamId;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s3_cold_path_flushes_reads_and_cleans_up_object() {
    if std::env::var("URSULA_COLD_S3_INTEGRATION").ok().as_deref() != Some("1") {
        tracing::warn!(
            "skipping S3 cold-path integration; set URSULA_COLD_S3_INTEGRATION=1 and URSULA_COLD_S3_BUCKET"
        );
        return;
    }

    let suffix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system time after unix epoch")
        .as_nanos();
    let cold_cfg = ursula_runtime::ColdConfig {
        backend: ColdBackend::S3,
        // CI scopes each job's credentials to URSULA_S3_PREFIX.
        root: Some(match std::env::var("URSULA_S3_PREFIX") {
            Ok(prefix) => format!("{prefix}/ursula-runtime-s3-cold-{suffix}"),
            Err(_) => format!("ursula-runtime-s3-cold-{suffix}"),
        }),
        s3: Some(ursula_config::S3Config {
            bucket: std::env::var("URSULA_COLD_S3_BUCKET").ok(),
            region: std::env::var("URSULA_COLD_S3_REGION").ok(),
            endpoint: std::env::var("URSULA_COLD_S3_ENDPOINT").ok(),
            access_key_id: std::env::var("URSULA_COLD_S3_ACCESS_KEY_ID").ok(),
            secret_access_key: std::env::var("URSULA_COLD_S3_SECRET_ACCESS_KEY").ok(),
            session_token: std::env::var("URSULA_COLD_S3_SESSION_TOKEN").ok(),
            // SSE-S3 by default (#149); URSULA_COLD_S3_SSE=none opts out for
            // MinIO targets without a configured KMS.
            server_side_encryption: match std::env::var("URSULA_COLD_S3_SSE").ok().as_deref() {
                Some("none") => ursula_config::S3ServerSideEncryption::None,
                Some("aws-kms") => ursula_config::S3ServerSideEncryption::AwsKms,
                _ => ursula_config::S3ServerSideEncryption::Aes256,
            },
            ..Default::default()
        }),
        ..Default::default()
    };
    let cold_store = Arc::new(
        ColdStore::try_new(&cold_cfg)
            .unwrap_or_else(|err| panic!("cold store creation failed: {err}")),
    );
    let runtime = ShardRuntime::spawn_with_engine_factory_and_cold_store(
        RuntimeConfig::new(2, 8).with_cold_max_hot_bytes_per_group(Some(8 * 1024 * 1024)),
        InMemoryGroupEngineFactory::with_cold_store(Some(cold_store.clone())),
        Some(cold_store.clone()),
    )
    .expect("spawn runtime");

    let suffix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system time after unix epoch")
        .as_nanos();
    let stream = BucketStreamId::new("benchcmp", format!("s3-cold-{suffix}"));
    runtime
        .create_stream(CreateStreamRequest::new(
            stream.clone(),
            "application/octet-stream",
        ))
        .await
        .expect("create stream");
    runtime
        .append(AppendRequest::from_bytes(
            stream.clone(),
            b"abcdef".to_vec(),
        ))
        .await
        .expect("append hot bytes");

    runtime
        .flush_cold_once(PlanColdFlushRequest {
            stream_id: stream.clone(),
            min_hot_bytes: 4,
            max_flush_bytes: 4,
        })
        .await
        .expect("flush to S3")
        .expect("candidate flushed");

    let read = runtime
        .read_stream(ReadStreamRequest {
            stream_id: stream.clone(),
            offset: 0,
            max_len: 6,
            now_ms: 0,
            leader_only: false,
            read_index: None,
            follower: FollowerRead::Prefix,
        })
        .await
        .expect("read cold and hot bytes");
    assert_eq!(read.payload, b"abcdef");
    assert_eq!(read.next_offset, 6);

    let metrics = runtime.metrics().snapshot();
    assert_eq!(metrics.cold_flush_uploads, 1);
    assert_eq!(metrics.cold_flush_upload_bytes, 4);
    assert_eq!(metrics.cold_flush_publishes, 1);
    assert_eq!(metrics.cold_flush_publish_bytes, 4);

    // C7/F14: the flushed chunk is indexed by the stream's cold-index pages
    // (under its incarnation generation), not held in replicated state.
    let keys = cold_store
        .list_cold_index_pages()
        .await
        .expect("list cold index pages")
        .into_iter()
        .filter(|key| key.stream_id == stream)
        .collect::<Vec<_>>();
    let chunks = ursula_runtime::load_cold_chunks_from_pages(
        &ursula_runtime::ColdStoreColdIndexPageStore::new(cold_store.clone()),
        &keys,
    )
    .await
    .expect("load cold chunks");
    assert_eq!(chunks.len(), 1);
    // Assemble a multipart pack with the same bounded writer used by HTTP
    // assembly. Every piece exceeds S3's multipart minimum (including SSE).
    let group = runtime.locate(&stream).raft_group_id.0;
    let staged = ursula_runtime::snapshot_part_path(
        &stream,
        group,
        1,
        &ursula_runtime::new_snapshot_part_id(),
    );
    let piece = vec![0x5a; ursula_runtime::COLD_OBJECT_WRITE_PART_BYTES];
    cold_store
        .write_chunk(&staged, &piece)
        .await
        .expect("stage S3 pack part");
    let assembled = ursula_runtime::new_snapshot_pack_path(&stream, group, 1);
    let mut writer = cold_store
        .open_object_writer(&assembled)
        .await
        .expect("open multipart pack");
    for _ in 0..2 {
        let bytes = cold_store
            .read_whole_object_range(&staged, piece.len() as u64, 0, piece.len())
            .await
            .expect("read part for assembly");
        writer.write(bytes.into()).await.expect("assemble in order");
    }
    let size = writer.close().await.expect("complete multipart assembly");
    assert_eq!(size, (piece.len() as u64).saturating_mul(2));
    let boundary = cold_store
        .read_whole_object_range(&assembled, size, (piece.len() as u64).saturating_sub(8), 16)
        .await
        .expect("read across assembly boundary");
    assert_eq!(boundary, vec![0x5a; 16]);
    // A one-part pack uses native CopyObject. The source survives, and an
    // exact-path delete cannot affect the source or another attempt's copy.
    let copied = ursula_runtime::new_snapshot_pack_path(&stream, group, 1);
    assert_eq!(
        cold_store
            .copy_object(&staged, &copied)
            .await
            .expect("S3 server-side copy"),
        Some(piece.len() as u64)
    );
    assert_eq!(
        cold_store
            .read_whole_object_range(&copied, piece.len() as u64, 0, piece.len())
            .await
            .unwrap(),
        piece
    );
    cold_store
        .delete_chunk(&copied)
        .await
        .expect("delete copied pack");
    assert_eq!(
        cold_store.object_size(&copied).await.unwrap_err().kind(),
        std::io::ErrorKind::NotFound
    );
    assert_eq!(cold_store.object_size(&assembled).await.unwrap(), size);
    assert_eq!(
        cold_store.object_size(&staged).await.unwrap(),
        piece.len() as u64
    );
    cold_store
        .remove_all("")
        .await
        .expect("cleanup the per-run S3 root");
}
