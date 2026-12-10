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

fn cold_app() -> Router {
    let cold_store = Arc::new(ColdStore::memory().expect("memory cold store"));
    let runtime = ShardRuntime::spawn_with_engine_factory_and_cold_store(
        RuntimeConfig::new(1, 1),
        InMemoryGroupEngineFactory::with_cold_store(Some(cold_store.clone())),
        Some(cold_store),
    )
    .expect("runtime");
    router(runtime)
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
    let app = router_with_http_state(HttpState::with_raft_cluster(
        runtime.clone(),
        registry.clone(),
    ));
    packed_flow(app, Some((&runtime, &registry))).await;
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
    app: Router,
    recovery: Option<(&ShardRuntime, &ursula_raft::RaftGroupHandleRegistry)>,
) {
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
    // A repeat answers the same packs and stages nothing.
    let repeat = batch(&app, &body).await;
    assert_eq!(repeat.status(), StatusCode::CREATED);
    assert_eq!(
        PacksStaged::parse(&body_of(repeat).await)
            .expect("pack ids")
            .0,
        ids
    );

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
    let part = stage(&app, &index).await;
    let published = send(&app, commit("2", &part)).await;
    assert_eq!(published.status(), StatusCode::NO_CONTENT);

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
            .header(names::STREAM_SNAPSHOT_BASE, "3")
            .header(names::STREAM_SNAPSHOT_DIGEST, next_digest.finalize())
            .body(Body::from(format!("index 1\n{index_part}\n")))
            .unwrap(),
    )
    .await;
    assert_eq!(next.status(), StatusCode::NO_CONTENT);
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
    // Pack ids are the server's, never reused.
    assert!(ids.iter().all(|id| PackId::new(id.as_str()).is_ok()));
}
