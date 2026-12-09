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
    let app = cold_app();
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
        Some(MAX_PACKED_SNAPSHOT_BYTES)
    );
    let token = head.incarnation();

    let first = stage(&app, b"hello ").await;
    let second = stage(&app, b"world").await;
    let third = stage(&app, b"xyz").await;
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
    // Pack ids are the server's, never reused.
    assert!(ids.iter().all(|id| PackId::new(id.as_str()).is_ok()));
}
