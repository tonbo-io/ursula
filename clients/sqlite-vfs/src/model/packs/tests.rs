#![expect(
    clippy::arithmetic_side_effects,
    reason = "tests compute bounded offsets, times and ids"
)]

use std::collections::BTreeMap;
use std::sync::Arc;

use proptest::prelude::any;
use proptest::prop_assert_eq;
use proptest::proptest;
use ursula_headers::ByteRange;
use ursula_headers::ClusterId;
use ursula_headers::ImmutablePack;
use ursula_headers::IndexManifest;
use ursula_headers::Offset;
use ursula_headers::PackBatchKey;
use ursula_headers::PackBatchManifest;
use ursula_headers::PackCount;
use ursula_headers::PackId;
use ursula_headers::PackTrailer;
use ursula_headers::PackedCommit;
use ursula_headers::PacksStaged;
use ursula_headers::PartId;
use ursula_headers::PartStaged;
use ursula_headers::PartsManifest;
use ursula_headers::SnapshotDigest;
use ursula_headers::names;

use crate::codec::digest::SnapshotDigester;
use crate::model::ModelServer;
use crate::wire::Method;
use crate::wire::RawAnswer;
use crate::wire::Request;
use crate::wire::Target;

const PATH: &str = "/b/db";
const TYPE: &str = "application/octet-stream";

fn server(cold: bool) -> ModelServer {
    let mut server = ModelServer::new(ClusterId::new("packs-model").unwrap(), 42);
    if cold {
        server.limits.max_snapshot_bytes = Some(ursula_headers::MAX_SNAPSHOT_BYTES);
    }
    assert_eq!(
        server
            .handle(PATH, &Request::new(Method::Put, Target::Stream))
            .status,
        201
    );
    server.foreign_append(PATH, &[0; 10000]).unwrap();
    server
}

fn headers(answer: &RawAnswer) -> impl Iterator<Item = (&str, &[u8])> {
    answer.headers.iter().map(|(k, v)| (*k, v.as_bytes()))
}

fn part(server: &mut ModelServer, body: &[u8]) -> PartId {
    let request = Request {
        body: Arc::from(body),
        ..Request::new(Method::Post, Target::SnapshotParts {
            offset: Offset::ZERO,
        })
    };
    let answer = server.handle(PATH, &request);
    assert_eq!(answer.status, 201);
    PartStaged::parse(headers(&answer)).unwrap().part
}

fn batch(server: &mut ModelServer, key: u64, bodies: &[&[u8]]) -> (Request, Vec<PackId>) {
    let parts = bodies.iter().map(|body| vec![part(server, body)]).collect();
    let request = Request {
        pack_batch: Some(Box::new(PackBatchKey::new(format!("{key:032x}")).unwrap())),
        body: Arc::from(PackBatchManifest::new(parts).unwrap().render().into_bytes()),
        ..Request::new(Method::Put, Target::PackBatch)
    };
    let answer = server.handle(PATH, &request);
    assert_eq!(answer.status, 201);
    (request, PacksStaged::parse(&answer.body).unwrap().0)
}

fn commit(server: &mut ModelServer, offset: u64, base: Option<u64>, ids: Vec<PackId>) -> Request {
    let mut index = b"opaque index".to_vec();
    index.extend(PackTrailer::new(ids.clone()).unwrap().render());
    let mut digest = SnapshotDigester::new(TYPE);
    digest.update(&index);
    let id = part(server, &index);
    Request {
        content_type: Some(TYPE.to_owned()),
        packed: Some(Box::new(PackedCommit {
            packs: PackCount::try_from(ids.len()).unwrap(),
            base: base.map(Offset::from_u64),
            digest: digest.finalize(),
        })),
        body: Arc::from(
            IndexManifest::new(PartsManifest::new(vec![id]).unwrap())
                .render()
                .into_bytes(),
        ),
        ..Request::new(Method::Put, Target::Snapshot {
            offset: Offset::from_u64(offset),
        })
    }
}

fn read(server: &mut ModelServer, offset: u64, id: &PackId, range: Option<ByteRange>) -> RawAnswer {
    server.handle(PATH, &Request {
        range,
        ..Request::new(Method::Get, Target::Pack {
            offset: Offset::from_u64(offset),
            pack: Box::new(id.clone()),
        })
    })
}

#[test]
fn batches_commits_ranges_reuse_release_and_retries_in_both_modes() {
    for cold in [false, true] {
        let mut server = server(cold);
        let (request, ids) = batch(&mut server, 1, &[b"abcdef", b"second"]);
        let minted = server.minted;
        let mut repeat = request.clone();
        repeat.body = Arc::from(b"not a manifest".as_slice());
        assert_eq!(
            PacksStaged::parse(&server.handle(PATH, &repeat).body)
                .unwrap()
                .0,
            ids
        );
        assert_eq!(server.minted, minted);
        assert_eq!(read(&mut server, 1, &ids[0], None).status, 404);
        let first = commit(&mut server, 1, None, ids.clone());
        assert_eq!(server.handle(PATH, &first).status, 204);
        assert_eq!(server.handle(PATH, &first).status, 204); // no index parts remain
        assert_eq!(server.handle(PATH, &request).status, 409);
        let whole = read(&mut server, 1, &ids[0], None);
        assert_eq!((whole.status, whole.body), (200, b"abcdef".to_vec()));
        let range = read(
            &mut server,
            1,
            &ids[0],
            Some(ByteRange::Bounded { first: 1, last: 3 }),
        );
        assert_eq!((range.status, range.body), (206, b"bcd".to_vec()));
        assert_eq!(
            read(&mut server, 1, &ids[0], Some(ByteRange::From { first: 6 })).status,
            416
        );
        let token = server.token(PATH).unwrap();
        let immutable = Request::new(
            Method::Get,
            Target::ImmutablePack(Box::new(ImmutablePack {
                incarnation: token,
                pack: ids[0].clone(),
            })),
        );
        let before = server.handle(PATH, &immutable);
        let mut planned = read(&mut server, 1, &ids[1], None);
        let next = commit(&mut server, 2, Some(1), vec![ids[0].clone()]);
        assert_eq!(server.handle(PATH, &next).status, 204);
        let after = server.handle(PATH, &immutable);
        assert_eq!(before, after); // no changing snapshot metadata on immutable answers
        assert_eq!(read(&mut server, 1, &ids[0], None).status, 404);
        assert_eq!(read(&mut server, 2, &ids[1], None).status, 404);
        assert_eq!(server.released.len(), 1);
        assert_eq!(server.released[0].body.as_ref(), b"second");
        server.advance(ursula_headers::SNAPSHOT_RELEASE_GRACE_MS - 1);
        assert_eq!(server.released.len(), 1);
        assert_eq!(planned.body, b"second");
        planned.body.clear();
        server.advance(1);
        assert!(server.released.is_empty());
        let head = server.handle(PATH, &Request::new(Method::Head, Target::Stream));
        assert!(head.headers.contains(&(
            names::URSULA_MAX_PACKED_SNAPSHOT_BYTES,
            server.packed_limit().to_string()
        )));
        let snapshot = server.handle(
            PATH,
            &Request::new(Method::Get, Target::Snapshot {
                offset: Offset::from_u64(2),
            }),
        );
        assert!(
            snapshot
                .headers
                .contains(&(names::STREAM_SNAPSHOT_PACKS, "1".into()))
        );
        server.delete(PATH).unwrap();
        assert_eq!(server.released.len(), 1);
    }
}

#[test]
fn expiry_partial_batch_consumption_and_forgotten_key_floor() {
    let mut server = server(false);
    let (request, ids) = batch(&mut server, 1, &[b"one", b"two"]);
    let first = commit(&mut server, 1, None, vec![ids[0].clone()]);
    assert_eq!(server.handle(PATH, &first).status, 204);
    assert_eq!(server.handle(PATH, &request).status, 409); // some still pending
    server.advance(ursula_headers::PENDING_PACK_TTL_MS);
    assert_eq!(server.handle(PATH, &request).status, 409); // none pending
    assert!(server.streams[PATH].packs.pending.is_empty());
    assert_eq!(server.streams[PATH].packs.consumed.len(), 1);
    // Fill and overflow the receipt ring, retaining a real old part to try under an unknown key.
    let old = part(&mut server, b"old");
    for key in 2..=ursula_headers::CONSUMED_BATCH_RING as u64 + 1 {
        let (_, ids) = batch(&mut server, key, &[b"x"]);
        let stream = server.streams.get_mut(PATH).unwrap();
        stream.packs.pending.remove(&ids[0]);
        stream.packs.consume_empty(server.clock_ms);
    }
    assert!(server.streams[PATH].packs.floor_ms.is_some());
    assert_eq!(server.handle(PATH, &request).status, 409); // forgotten repeat, swept parts
    let unknown = Request {
        pack_batch: Some(Box::new(
            PackBatchKey::new(format!("{:032x}", 99999)).unwrap(),
        )),
        body: Arc::from(
            PackBatchManifest::new(vec![vec![old]])
                .unwrap()
                .render()
                .into_bytes(),
        ),
        ..Request::new(Method::Put, Target::PackBatch)
    };
    assert_eq!(server.handle(PATH, &unknown).status, 409);
    server.advance(ursula_headers::PACK_BATCH_FLOOR_MARGIN_MS + 1);
    assert_eq!(batch(&mut server, 100000, &[b"new"]).1.len(), 1);
}

#[test]
fn malformed_digest_trailer_base_foreign_pack_and_byte_bounds() {
    let mut server = server(false);
    let (_, ids) = batch(&mut server, 1, &[b"first"]);
    let first = commit(&mut server, 1, None, ids.clone());
    assert_eq!(server.handle(PATH, &first).status, 204);
    let missing_base = commit(&mut server, 2, None, ids.clone());
    assert_eq!(server.handle(PATH, &missing_base).status, 400);
    let stale_base = commit(&mut server, 2, Some(0), ids.clone());
    assert_eq!(server.handle(PATH, &stale_base).status, 409);
    let foreign = commit(&mut server, 2, Some(1), vec![
        PackId::new("foreign").unwrap(),
    ]);
    assert_eq!(server.handle(PATH, &foreign).status, 409);
    let mut wrong = commit(&mut server, 2, Some(1), ids.clone());
    wrong.packed.as_mut().unwrap().digest = SnapshotDigest::from_bytes([0; 32]);
    assert_eq!(server.handle(PATH, &wrong).status, 400);
    let mut malformed = commit(&mut server, 2, Some(1), ids);
    let bad_index = b"bad UPKL";
    let mut digest = SnapshotDigester::new(TYPE);
    digest.update(bad_index);
    malformed.packed.as_mut().unwrap().digest = digest.finalize();
    let bad_part = part(&mut server, bad_index);
    malformed.body = Arc::from(
        IndexManifest::new(PartsManifest::new(vec![bad_part]).unwrap())
            .render()
            .into_bytes(),
    );
    assert_eq!(server.handle(PATH, &malformed).status, 400);
    server.limits.max_snapshot_bytes = Some(2);
    let a = part(&mut server, b"abc");
    let request = Request {
        pack_batch: Some(Box::new(PackBatchKey::new(format!("{:032x}", 2)).unwrap())),
        body: Arc::from(
            PackBatchManifest::new(vec![vec![a]])
                .unwrap()
                .render()
                .into_bytes(),
        ),
        ..Request::new(Method::Put, Target::PackBatch)
    };
    assert_eq!(server.handle(PATH, &request).status, 413);
}

#[test]
fn wire_routes_and_request_headers_round_trip() {
    let mut server = server(false);
    let (batch, ids) = batch(&mut server, 1, &[b"x"]);
    let commit = commit(&mut server, 1, None, ids);
    let token = server.token(PATH).unwrap();
    for request in [
        batch,
        commit,
        Request::new(Method::Get, Target::Pack {
            offset: Offset::from_u64(1),
            pack: Box::new(PackId::new("a?#%+\"").unwrap()),
        }),
        Request::new(
            Method::Get,
            Target::ImmutablePack(Box::new(ImmutablePack {
                incarnation: token,
                pack: PackId::new("p1").unwrap(),
            })),
        ),
    ] {
        let url = format!("{PATH}{}", request.target.suffix());
        let (path, target) = Target::split(request.method, &url).unwrap();
        assert_eq!(path, PATH);
        assert_eq!(target, request.target);
        let mut pairs = Vec::new();
        request.render_headers(|k, v| pairs.push((k, v.to_owned())));
        let parsed = Request::parse(
            request.method,
            target,
            pairs.iter().map(|(k, v)| (*k, v.as_bytes())),
            request.body.to_vec(),
        )
        .unwrap();
        assert_eq!(parsed.packed, request.packed);
        assert_eq!(parsed.pack_batch, request.pack_batch);
    }
}

proptest! {
    #[test]
    fn visible_packs_keep_their_bytes(steps in proptest::collection::vec(any::<u8>(), 1..40)) {
        let mut server = server(false);
        let mut expected = BTreeMap::<PackId, Vec<u8>>::new();
        let mut offset = 0;
        for (n, seed) in steps.into_iter().enumerate() {
            let body = vec![seed; 1 + usize::from(seed)];
            let (_, ids) = batch(&mut server, n as u64 + 1, &[&body]);
            if seed.is_multiple_of(2) { expected.retain(|_, bytes| bytes.first().is_some_and(|b| b.is_multiple_of(2))); }
            expected.insert(ids[0].clone(), body);
            let request = commit(&mut server, offset + 1, (offset > 0).then_some(offset), expected.keys().cloned().collect());
            prop_assert_eq!(server.handle(PATH, &request).status, 204);
            offset += 1;
            for (id, bytes) in &expected { prop_assert_eq!(read(&mut server, offset, id, None).body, bytes.clone()); }
            prop_assert_eq!(server.streams[PATH].snapshot.as_ref().unwrap().packs.len(), expected.len());
        }
    }
}

#[test]
fn pack_lookup_range_and_incarnation_refusals_keep_their_order() {
    let mut server = server(false);
    let (_, ids) = batch(&mut server, 1, &[b"bytes"]);
    let publish = commit(&mut server, 1, None, ids.clone());
    assert_eq!(server.handle(PATH, &publish).status, 204);
    let stale = server.token(PATH).unwrap();
    server
        .history_event(crate::model::HistoryEvent::NewHistory)
        .unwrap();
    let mut request = Request::new(
        Method::Get,
        Target::ImmutablePack(Box::new(ImmutablePack {
            incarnation: stale,
            pack: ids[0].clone(),
        })),
    );
    request.range = Some(ByteRange::From { first: 5 });
    assert_eq!(server.handle(PATH, &request).status, 416);
    request.range = None;
    assert_eq!(server.handle(PATH, &request).status, 412);
    request.target = Target::ImmutablePack(Box::new(ImmutablePack {
        incarnation: stale,
        pack: PackId::new("missing").unwrap(),
    }));
    assert_eq!(server.handle(PATH, &request).status, 404);
}

#[test]
fn inline_pending_and_published_bytes_apply_the_shared_bound() {
    let mut server = server(false);
    let limit = ursula_headers::MAX_INLINE_PACKED_SNAPSHOT_BYTES as usize;
    let payload = vec![0x5a; limit];
    let (_, ids) = batch(&mut server, 1, &[&payload]);
    let extra = part(&mut server, b"x");
    let request = Request {
        pack_batch: Some(Box::new(PackBatchKey::new(format!("{:032x}", 2)).unwrap())),
        body: Arc::from(
            PackBatchManifest::new(vec![vec![extra]])
                .unwrap()
                .render()
                .into_bytes(),
        ),
        ..Request::new(Method::Put, Target::PackBatch)
    };
    let refused = server.handle(PATH, &request);
    assert_eq!(refused.status, 413);
    assert_eq!(
        ursula_headers::PendingPacksLimit::parse(413, headers(&refused)).unwrap(),
        Some(ursula_headers::PendingPacksLimit::Bytes(limit as u64))
    );
    let publish = commit(&mut server, 1, None, ids);
    let refused = server.handle(PATH, &publish);
    assert_eq!(refused.status, 413);
    assert_eq!(
        ursula_headers::SizeLimit::parse(413, headers(&refused)).unwrap(),
        Some(ursula_headers::SizeLimit::PackedSnapshot(limit as u64))
    );
    assert!(server.streams[PATH].snapshot.is_none());
    assert_eq!(server.streams[PATH].packs.pending.len(), 1);
}
