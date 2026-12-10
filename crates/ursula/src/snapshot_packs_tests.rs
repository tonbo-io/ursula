//! Packed snapshots over HTTP (extensions Section 2.6): a pack batch and
//! its repeat, a packed commit, the index read, pack reads on both routes,
//! a consumed batch, and the limit `HEAD` advertises.

use std::sync::Arc;

use axum::body::Body;
use axum::body::to_bytes;
use axum::http::Request;
use axum::http::header::ETAG;
use axum::http::header::RANGE;
use tower::ServiceExt;
use ursula_headers::Incarnation;
use ursula_headers::MAX_PACKED_SNAPSHOT_BYTES;
use ursula_headers::PackBatchConsumed;
use ursula_headers::PackId;
use ursula_headers::PackTrailer;
use ursula_headers::PacksReleased;
use ursula_headers::PacksStaged;
use ursula_headers::PartId;
use ursula_headers::PartStaged;
use ursula_headers::StreamHead;
use ursula_headers::names;
use ursula_headers::packs::pack_etag;
use ursula_runtime::ColdStore;
use ursula_runtime::InMemoryGroupEngineFactory;
use ursula_runtime::RuntimeConfig;
use ursula_runtime::ShardRuntime;
use ursula_runtime::SnapshotDigest;

use super::*;

const OCTET: &str = "application/octet-stream";
const STREAM: &str = "/packs/s";
const KEY: &str = "0123456789abcdef0123456789abcdef";

fn cold_app() -> HttpState {
    let cold_store = Arc::new(ColdStore::memory().expect("memory cold store"));
    let runtime = ShardRuntime::spawn_with_engine_factory_and_cold_store(
        RuntimeConfig::new(1, 1),
        InMemoryGroupEngineFactory::with_cold_store(Some(cold_store.clone())),
        Some(cold_store),
    )
    .expect("runtime");
    HttpState::new(runtime)
}

async fn send(app: &Router, request: Request<Body>) -> Response {
    app.clone().oneshot(request).await.expect("response")
}

fn pairs(response: &Response) -> impl Iterator<Item = (&str, &[u8])> {
    response
        .headers()
        .iter()
        .map(|(name, value)| (name.as_str(), value.as_bytes()))
}

fn header<'a>(response: &'a Response, name: &str) -> Option<&'a str> {
    response
        .headers()
        .get(name)
        .and_then(|value| value.to_str().ok())
}

async fn body_of(response: Response) -> Vec<u8> {
    to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body")
        .to_vec()
}

async fn stage(app: &Router, body: &[u8]) -> PartId {
    let response = send(
        app,
        Request::post(format!("{STREAM}/snapshot/3/parts"))
            .header(CONTENT_LENGTH, body.len())
            .body(Body::from(body.to_vec()))
            .expect("request"),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    PartStaged::parse(pairs(&response)).expect("a part id").part
}

async fn batch(app: &Router, body: &str) -> Response {
    send(
        app,
        Request::put(format!("{STREAM}/snapshot/packs"))
            .header(names::STREAM_SNAPSHOT_PACK_BATCH, KEY)
            .body(Body::from(body.to_owned()))
            .expect("request"),
    )
    .await
}

async fn get(app: &Router, uri: &str, range: Option<&str>) -> Response {
    let mut request = Request::get(uri);
    if let Some(range) = range {
        request = request.header(RANGE, range);
    }
    send(app, request.body(Body::empty()).expect("request")).await
}

/// The contract of a packed snapshot from staged parts to pack reads.
#[tokio::test]
async fn a_packed_snapshot_publishes_from_a_batch_and_reads_its_packs() {
    packed_flow(cold_app(), None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inline_packs_survive_a_real_raft_restart() {
    let root = crate::tests::TestWalRoot::new();
    let registry = ursula_raft::RaftGroupHandleRegistry::default();
    let wal = ursula_raft::RaftWal::start(
        root.path(),
        ursula_config::WalFsync::Never,
        &ursula_shard::StaticShardMap::new(1, 1).unwrap(),
    )
    .unwrap();
    let factory =
        ursula_raft::PlacedRaftGroupEngineFactory::single_node(wal.clone(), registry.clone(), 1);
    let runtime =
        ShardRuntime::spawn_with_engine_factory(RuntimeConfig::new(1, 1), factory).unwrap();
    runtime.warm_all_groups().await.unwrap();
    wait_leader(&registry).await;
    let state = HttpState::with_raft_cluster(runtime.clone(), registry.clone());
    packed_flow(state, Some((&runtime, &registry))).await;
    crate::tests::shutdown_test_wal(&runtime, &wal).await;
}

async fn wait_leader(registry: &ursula_raft::RaftGroupHandleRegistry) {
    registry
        .get(ursula_shard::RaftGroupId(0))
        .unwrap()
        .wait(Some(std::time::Duration::from_secs(5)))
        .current_leader(1, "single voter leads")
        .await
        .unwrap();
}

async fn packed_flow(
    state: HttpState,
    recovery: Option<(&ShardRuntime, &ursula_raft::RaftGroupHandleRegistry)>,
) {
    let mut ended = state.snapshot_commits.ended();
    let app = router_with_http_state(state);
    let created = send(
        &app,
        Request::put(STREAM)
            .header(CONTENT_TYPE, OCTET)
            .body(Body::from("abc"))
            .expect("request"),
    )
    .await;
    assert_eq!(created.status(), StatusCode::CREATED);
    let head = send(&app, Request::head(STREAM).body(Body::empty()).unwrap()).await;
    let head = StreamHead::parse(pairs(&head)).expect("head");
    assert_eq!(
        head.max_packed_snapshot_bytes(),
        Some(if recovery.is_some() {
            ursula_headers::MAX_INLINE_PACKED_SNAPSHOT_BYTES
        } else {
            MAX_PACKED_SNAPSHOT_BYTES
        })
    );
    // A client sizes its pending packs from these two, so a HEAD without them is unusable.
    assert_eq!(
        head.max_pending_packs(),
        Some(ursula_headers::MAX_PENDING_PACKS)
    );
    // Pending bytes are bounded like the snapshot: inline on a node without a cold store, as the
    // pack state machine and its `413` have them.
    assert_eq!(
        head.max_pending_pack_bytes(),
        Some(if recovery.is_some() {
            ursula_headers::MAX_INLINE_PACKED_SNAPSHOT_BYTES
        } else {
            ursula_stream::MAX_PENDING_PACK_BYTES
        })
    );
    let token = head.incarnation();

    let first = stage(&app, b"hello ").await;
    let second = stage(&app, b"world").await;
    let third = stage(&app, b"xyz").await;
    if let Some((runtime, registry)) = recovery {
        runtime
            .restart_group_engine(ursula_shard::RaftGroupId(0))
            .await
            .unwrap();
        wait_leader(registry).await;
    }
    let body = format!("pack 2\n{first}\n{second}\npack 1\n{third}\n");
    let staged = batch(&app, &body).await;
    assert_eq!(staged.status(), StatusCode::CREATED);
    assert_eq!(
        header(&staged, names::STREAM_INCARNATION),
        Some(token.to_string().as_str())
    );
    let ids = PacksStaged::parse(&body_of(staged).await)
        .expect("pack ids")
        .0;
    assert_eq!(ids.len(), 2);
    ended.wait_for(|count| *count >= 1).await.unwrap();
    // A repeat answers the same packs and stages nothing.
    let repeat = batch(&app, &body).await;
    assert_eq!(repeat.status(), StatusCode::CREATED);
    assert_eq!(
        PacksStaged::parse(&body_of(repeat).await)
            .expect("pack ids")
            .0,
        ids
    );

    ended.wait_for(|count| *count >= 2).await.unwrap();
    let mut index = b"page map".to_vec();
    index.extend(PackTrailer::new(ids.clone()).expect("trailer").render());
    let part = stage(&app, &index).await;
    let mut digest = SnapshotDigest::new(OCTET);
    digest.update(&index);
    let digest = digest.finalize();
    let commit = |packs: &str, part: &PartId| {
        Request::put(format!("{STREAM}/snapshot/3"))
            .header(CONTENT_TYPE, OCTET)
            .header(names::STREAM_SNAPSHOT_PACKS, packs)
            .header(names::STREAM_SNAPSHOT_DIGEST, digest.as_str())
            .body(Body::from(format!("index 1\n{part}\n")))
            .expect("request")
    };
    // The trailer lists two packs; the refusal spends the index's part.
    let miscounted = send(&app, commit("3", &part)).await;
    assert_eq!(miscounted.status(), StatusCode::BAD_REQUEST);
    ended.wait_for(|count| *count >= 3).await.unwrap();
    let part = stage(&app, &index).await;
    let published = send(&app, commit("2", &part)).await;
    assert_eq!(published.status(), StatusCode::NO_CONTENT);
    ended.wait_for(|count| *count >= 4).await.unwrap();

    // The snapshot's body is its index.
    let read = get(&app, &format!("{STREAM}/snapshot/3"), None).await;
    assert_eq!(read.status(), StatusCode::OK);
    assert_eq!(header(&read, names::STREAM_SNAPSHOT_PACKS), Some("2"));
    assert_eq!(body_of(read).await, index);

    let [kept, last] = ids.as_slice() else {
        panic!("two packs");
    };
    let pack_uri = format!("{STREAM}/snapshot/3/pack/{}", kept.encoded());
    let ranged = get(&app, &pack_uri, Some("bytes=6-10")).await;
    assert_eq!(ranged.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(header(&ranged, CONTENT_TYPE.as_str()), Some(OCTET));
    assert_eq!(
        header(&ranged, ETAG.as_str()),
        Some(pack_etag(token, kept).as_str())
    );
    assert_eq!(header(&ranged, names::STREAM_IMMUTABLE), None);
    assert_eq!(body_of(ranged).await, b"world");

    let immutable = get(
        &app,
        &format!("{STREAM}/incarnation/{token}/pack/{}", last.encoded()),
        None,
    )
    .await;
    assert_eq!(immutable.status(), StatusCode::OK);
    assert_eq!(header(&immutable, names::STREAM_IMMUTABLE), Some("true"));
    assert_eq!(header(&immutable, names::STREAM_SNAPSHOT_OFFSET), None);
    assert_eq!(body_of(immutable).await, b"xyz");

    for uri in [
        &pack_uri,
        &format!("{STREAM}/incarnation/{token}/pack/{}", kept.encoded()),
    ] {
        let full = get(&app, uri, None).await;
        assert_eq!(full.status(), StatusCode::OK);
        assert_eq!(body_of(full).await, b"hello world");
        let ranged = get(&app, uri, Some("bytes=0-4")).await;
        assert_eq!(ranged.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(body_of(ranged).await, b"hello");
        assert_eq!(
            get(&app, uri, Some("bytes=99-100")).await.status(),
            StatusCode::RANGE_NOT_SATISFIABLE
        );
    }

    // A pack the latest snapshot does not list.
    let missing = get(&app, &format!("{STREAM}/snapshot/3/pack/nope"), None).await;
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        header(&missing, names::STREAM_INCARNATION),
        Some(token.to_string().as_str())
    );
    let other = Incarnation::try_from(token.get().wrapping_add(1).max(1)).expect("token");
    let refused = get(
        &app,
        &format!("{STREAM}/incarnation/{other}/pack/{}", last.encoded()),
        None,
    )
    .await;
    assert_eq!(refused.status(), StatusCode::PRECONDITION_FAILED);

    // The publish consumed the batch.
    let consumed = batch(&app, &body).await;
    assert_eq!(consumed.status(), StatusCode::CONFLICT);
    assert_eq!(
        PackBatchConsumed::parse(409, pairs(&consumed)).expect("state"),
        Some(PackBatchConsumed {
            retry_after_secs: None
        })
    );
    ended.wait_for(|count| *count >= 5).await.unwrap();
    // A supersede keeps one pack and releases the other in either storage mode.
    assert_eq!(
        send(
            &app,
            Request::post(STREAM)
                .header(CONTENT_TYPE, OCTET)
                .body(Body::from("d"))
                .unwrap()
        )
        .await
        .status(),
        StatusCode::NO_CONTENT
    );
    let next_index = PackTrailer::new(vec![kept.clone()]).unwrap().render();
    let index_part = stage(&app, &next_index).await;
    let mut next_digest = SnapshotDigest::new(OCTET);
    next_digest.update(&next_index);
    let next = send(
        &app,
        Request::put(format!("{STREAM}/snapshot/4"))
            .header(CONTENT_TYPE, OCTET)
            .header(names::STREAM_SNAPSHOT_PACKS, "1")
            .header(
                names::STREAM_SNAPSHOT_BASE,
                ursula_headers::value::Offset::from_u64(3).to_string(),
            )
            .header(names::STREAM_SNAPSHOT_DIGEST, next_digest.finalize())
            .body(Body::from(format!("index 1\n{index_part}\n")))
            .unwrap(),
    )
    .await;
    assert_eq!(next.status(), StatusCode::NO_CONTENT);
    ended.wait_for(|count| *count >= 6).await.unwrap();
    assert_eq!(
        get(
            &app,
            &format!("{STREAM}/snapshot/4/pack/{}", kept.encoded()),
            None
        )
        .await
        .status(),
        StatusCode::OK
    );
    assert_eq!(
        get(
            &app,
            &format!("{STREAM}/incarnation/{token}/pack/{}", last.encoded()),
            None
        )
        .await
        .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(batch(&app, &body).await.status(), StatusCode::CONFLICT);
    ended.wait_for(|count| *count >= 7).await.unwrap();
    // Pack ids are the server's, never reused.
    assert!(ids.iter().all(|id| PackId::new(id.as_str()).is_ok()));
}

/// Public refusal headers always name the active storage mode's byte bounds.
#[tokio::test]
async fn inline_staged_pending_and_total_refusals_name_32_mib() {
    let runtime = ShardRuntime::spawn(RuntimeConfig::new(1, 1)).unwrap();
    let state = HttpState::new(runtime.clone());
    let mut ended = state.snapshot_commits.ended();
    let app = router_with_http_state(state);
    let created = send(
        &app,
        Request::put(STREAM)
            .header(CONTENT_TYPE, OCTET)
            .body(Body::from("abc"))
            .unwrap(),
    )
    .await;
    assert_eq!(created.status(), StatusCode::CREATED);
    let head = runtime
        .head_stream(ursula_runtime::HeadStreamRequest {
            stream_id: ursula_shard::BucketStreamId::new("packs", "s"),
            now_ms: 0,
            linearizable: true,
            read_index: None,
        })
        .await
        .unwrap();
    let stream_id = ursula_shard::BucketStreamId::new("packs", "s");
    let max = ursula_headers::MAX_INLINE_PACKED_SNAPSHOT_BYTES;
    let part_id = ursula_runtime::new_snapshot_part_id();
    let at = ursula_stream::snapshot_part_staged_ms(&part_id).unwrap();
    runtime
        .stage_inline_snapshot_part(ursula_runtime::StageInlineSnapshotPartRequest {
            stream_id: stream_id.clone(),
            incarnation: head.incarnation,
            part_id,
            payload: Bytes::from(vec![0x80; usize::try_from(max).unwrap()]),
            staged_at_ms: at,
            now_ms: at,
        })
        .await
        .unwrap();
    let refused = send(
        &app,
        Request::post(format!("{STREAM}/snapshot/3/parts"))
            .header(CONTENT_LENGTH, 1)
            .body(Body::from("x"))
            .unwrap(),
    )
    .await;
    assert_eq!(refused.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        ursula_headers::StagedPartsLimit::parse(429, pairs(&refused)),
        Ok(Some(ursula_headers::StagedPartsLimit::Bytes(max)))
    );
    assert_eq!(
        send(
            &app,
            Request::delete(format!("{STREAM}/snapshot/parts"))
                .body(Body::empty())
                .unwrap()
        )
        .await
        .status(),
        StatusCode::NO_CONTENT
    );
    let pack_id = "inline-full";
    runtime
        .stage_packs(ursula_runtime::StagePacksRequest {
            stream_id,
            batch: "11111111111111111111111111111111".to_owned(),
            packs: vec![ursula_stream::PackRef {
                id: pack_id.to_owned(),
                body: ursula_stream::PackBody::Inline(vec![0x81; usize::try_from(max).unwrap()]),
            }],
            oldest_part_ms: at,
            now_ms: at,
            upload: None,
            if_incarnation: Some(head.incarnation),
        })
        .await
        .unwrap();
    let part = stage(&app, b"x").await;
    let refused = batch(&app, &format!("pack 1\n{part}\n")).await;
    assert_eq!(refused.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        ursula_headers::PendingPacksLimit::parse(413, pairs(&refused)),
        Ok(Some(ursula_headers::PendingPacksLimit::Bytes(max)))
    );
    ended.wait_for(|count| *count >= 1).await.unwrap();
    let index = PackTrailer::new(vec![PackId::new(pack_id).unwrap()])
        .unwrap()
        .render();
    let part = stage(&app, &index).await;
    let mut digest = SnapshotDigest::new(OCTET);
    digest.update(&index);
    let refused = send(
        &app,
        Request::put(format!("{STREAM}/snapshot/3"))
            .header(CONTENT_TYPE, OCTET)
            .header(names::STREAM_SNAPSHOT_PACKS, "1")
            .header(names::STREAM_SNAPSHOT_DIGEST, digest.finalize())
            .body(Body::from(format!("index 1\n{part}\n")))
            .unwrap(),
    )
    .await;
    assert_eq!(refused.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        ursula_headers::SizeLimit::parse(413, pairs(&refused)),
        Ok(Some(ursula_headers::SizeLimit::PackedSnapshot(max)))
    );
    ended.wait_for(|count| *count >= 2).await.unwrap();
}

async fn release(app: &Router, token: Option<String>, body: &str) -> Response {
    let mut request = Request::delete(format!("{STREAM}/snapshot/packs"));
    if let Some(token) = token {
        request = request.header(names::STREAM_INCARNATION, token);
    }
    send(app, request.body(Body::from(body.to_owned())).unwrap()).await
}

/// A pack release frees the pending packs it names under the stream's
/// incarnation and answers only counts. A commit naming a released pack is
/// refused and publishes nothing.
#[tokio::test]
async fn a_pack_release_frees_pending_packs_and_a_commit_naming_one_publishes_nothing() {
    let state = cold_app();
    let mut ended = state.snapshot_commits.ended();
    let app = router_with_http_state(state);
    let created = send(
        &app,
        Request::put(STREAM)
            .header(CONTENT_TYPE, OCTET)
            .body(Body::from("abc"))
            .unwrap(),
    )
    .await;
    assert_eq!(created.status(), StatusCode::CREATED);
    let head = send(&app, Request::head(STREAM).body(Body::empty()).unwrap()).await;
    let token = StreamHead::parse(pairs(&head)).expect("head").incarnation();
    let first = stage(&app, b"one").await;
    let second = stage(&app, b"two").await;
    let staged = batch(&app, &format!("pack 1\n{first}\npack 1\n{second}\n")).await;
    assert_eq!(staged.status(), StatusCode::CREATED);
    let ids = PacksStaged::parse(&body_of(staged).await).unwrap().0;
    ended.wait_for(|count| *count >= 1).await.unwrap();
    let [released, kept] = ids.as_slice() else {
        panic!("two packs");
    };

    // Another incarnation's release changes nothing.
    let other = Incarnation::try_from(token.get().wrapping_add(1).max(1)).unwrap();
    let refused = release(&app, Some(other.to_string()), &format!("{released}\n")).await;
    assert_eq!(refused.status(), StatusCode::PRECONDITION_FAILED);
    for body in ["", "\n", "a/b\n"] {
        let malformed = release(&app, Some(token.to_string()), body).await;
        assert_eq!(malformed.status(), StatusCode::BAD_REQUEST, "{body:?}");
    }

    let answer = release(
        &app,
        Some(token.to_string()),
        &format!("{released}\nnever\n"),
    )
    .await;
    assert_eq!(answer.status(), StatusCode::OK);
    assert_eq!(
        header(&answer, names::STREAM_INCARNATION),
        Some(token.to_string().as_str())
    );
    assert_eq!(
        PacksReleased::parse(&body_of(answer).await),
        Ok(PacksReleased {
            released: 1,
            skipped: 1
        })
    );
    let repeat = release(&app, Some(token.to_string()), &format!("{released}\n")).await;
    assert_eq!(
        PacksReleased::parse(&body_of(repeat).await),
        Ok(PacksReleased {
            released: 0,
            skipped: 1
        })
    );

    let mut index = b"page map".to_vec();
    index.extend(PackTrailer::new(ids.clone()).unwrap().render());
    let part = stage(&app, &index).await;
    let mut digest = SnapshotDigest::new(OCTET);
    digest.update(&index);
    let commit = send(
        &app,
        Request::put(format!("{STREAM}/snapshot/3"))
            .header(CONTENT_TYPE, OCTET)
            .header(names::STREAM_SNAPSHOT_PACKS, "2")
            .header(names::STREAM_SNAPSHOT_DIGEST, digest.finalize())
            .body(Body::from(format!("index 1\n{part}\n")))
            .unwrap(),
    )
    .await;
    assert_eq!(commit.status(), StatusCode::CONFLICT);
    let head = send(&app, Request::head(STREAM).body(Body::empty()).unwrap()).await;
    assert_eq!(
        StreamHead::parse(pairs(&head)).expect("head").snapshot(),
        None
    );
    // The pack the release did not name is still pending.
    let rest = release(&app, None, &format!("{kept}\n")).await;
    assert_eq!(
        PacksReleased::parse(&body_of(rest).await),
        Ok(PacksReleased {
            released: 1,
            skipped: 0
        })
    );
}
