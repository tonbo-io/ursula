#![expect(
    clippy::arithmetic_side_effects,
    reason = "bounded test images and protocol assertions"
)]

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;

use ursula_headers::ByteRange;
use ursula_headers::ClusterId;
use ursula_headers::Epoch;
use ursula_headers::Incarnation;
use ursula_headers::Offset;
use ursula_headers::PackId;
use ursula_headers::PackTrailer;

use super::Error;
use super::Index;
use super::Minted;
use super::PACK_BYTES;
use super::PageMap;
use super::Published;
use super::Remote;
use super::Segment;
use super::SizeBound;
use super::SnapshotFailure;
use super::SnapshotFields;
use super::check_references;
use super::compact;
use super::latest_lengths;
use super::publish;
use super::reference_holds;
use super::refusal;
use super::retry_batch;
use crate::codec::PAGE;
use crate::codec::frame::CONTENT_TYPE;
use crate::ids::CommitId;
use crate::ids::Lineage;
use crate::ids::Position;
use crate::model::ModelServer;
use crate::snapshotter::Budget;
use crate::snapshotter::Dirty;
use crate::snapshotter::Snapper;
use crate::transport::Attempt;
use crate::transport::Transport;
use crate::transport::model::ModelTransport;
use crate::wire::Exchange;
use crate::wire::Method;
use crate::wire::NoAnswer;
use crate::wire::RawAnswer;
use crate::wire::Request;
use crate::wire::Target;

const PATH: &str = "/b/packed";

struct World {
    server: Arc<Mutex<ModelServer>>,
    transport: ModelTransport,
    snapper: Snapper,
    token: Incarnation,
    dir: crate::testdir::TempDir,
}

impl World {
    fn new(limit: u64) -> Self {
        let mut server = ModelServer::new(ClusterId::new("packed-test").unwrap(), 7);
        server.set_limits(crate::model::Limits {
            max_request_bytes: limit,
            ..server.limits()
        });
        let create = Request {
            content_type: Some(CONTENT_TYPE.into()),
            ..Request::new(Method::Put, Target::Stream)
        };
        assert_eq!(server.handle(PATH, &create).status, 201);
        // Offset bytes are opaque to publication. These tests pin the packed contract, not USQ2.
        server.foreign_append(PATH, &vec![0; 10000]).unwrap();
        let token = server.token(PATH).unwrap();
        let server = Arc::new(Mutex::new(server));
        let transport = ModelTransport::new(Arc::clone(&server), PATH);
        Self {
            server,
            transport,
            snapper: Snapper::default(),
            token,
            dir: crate::testdir::TempDir::new("packed-spool"),
        }
    }

    fn remote<'a>(&'a self, transport: &'a dyn Transport) -> Remote<'a> {
        Remote {
            transport,
            snapper: &self.snapper,
            cluster_id: "packed-test",
            incarnation: self.token,
        }
    }

    fn publish(&self, fields: SnapshotFields, source: &[u8], map: Option<&PageMap>) -> Published {
        publish(
            &self.remote(&self.transport),
            self.dir.path(),
            fields,
            (source.len() / PAGE) as u32,
            map,
            u64::MAX,
            |first, count| {
                Ok(source[first as usize * PAGE..(first + count) as usize * PAGE].to_vec())
            },
            || Ok(()),
            |_snapshot| Ok(()),
        )
        .unwrap()
    }

    fn image(&self, index: &Index) -> Vec<u8> {
        index
            .segments
            .iter()
            .flat_map(|segment| {
                let request = Request {
                    range: Some(ByteRange::Bounded {
                        first: segment.offset,
                        last: segment.offset + u64::from(segment.length) - 1,
                    }),
                    ..Request::new(Method::Get, Target::Pack {
                        offset: index.fields.offset,
                        pack: Box::new(index.packs.packs()[segment.pack as usize].clone()),
                    })
                };
                let answer = self.server.lock().unwrap().handle(PATH, &request);
                assert_eq!(answer.status, 206);
                crate::lazy::decode_segment(segment, &answer.body).unwrap()
            })
            .collect()
    }
}

fn fields(offset: u64, position: u64) -> SnapshotFields {
    SnapshotFields {
        offset: Offset::from_u64(offset),
        epoch: Epoch::ZERO,
        last: CommitId {
            lineage: Lineage([5; 16]),
            position: Position(position),
        },
    }
}

fn map(world: &World, published: &Published) -> PageMap {
    let index = published.index.as_ref().unwrap();
    let mut map = crate::lazy::new_map(
        index,
        published.snapshot,
        world.token,
        index.fields.last.lineage,
        index.fields.last.position,
    );
    for page in 1..=map.pages {
        map.set_present(page);
    }
    map
}

/// V3: reuse follows the reference, including a later base; size changes dirty boundary segments.
/// P2: the next index names only the latest base's packs and this attempt's receipts.
#[test]
fn incremental_reuse_size_changes_and_crash_before_reference_move_equal_full_images() {
    let world = World::new(64 << 10);
    let mut state = 0x2545_f491_4f6c_dd1d_u64;
    let mut source: Vec<u8> = (0..64 * 40 * PAGE)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect();
    let first = world.publish(fields(1, 1), &source, None);
    let mut map = map(&world, &first);
    source[PAGE * 64..PAGE * 65].fill(8);
    map.record(2560, [65], Position(2));
    let second = world.publish(fields(2, 2), &source, Some(&map));
    let index = second.index.as_ref().unwrap();
    assert_eq!(world.image(index), source);
    assert_eq!(index.segments[0], first.index.as_ref().unwrap().segments[0]);
    assert_eq!(
        index.packs.packs()[index.segments[0].pack as usize],
        first.index.as_ref().unwrap().packs.packs()[0]
    );
    // No local reference move after the second publication: a crash leaves the old dirty superset.
    source.truncate(130 * PAGE);
    map.record(130, [], Position(3));
    let third = world.publish(fields(3, 3), &source, Some(&map));
    assert_eq!(world.image(third.index.as_ref().unwrap()), source);
    source.resize(260 * PAGE, 0);
    map.record(260, [], Position(4));
    let fourth = world.publish(fields(4, 4), &source, Some(&map));
    assert_eq!(world.image(fourth.index.as_ref().unwrap()), source);
    assert_eq!(
        fourth
            .index
            .as_ref()
            .unwrap()
            .segments
            .last()
            .unwrap()
            .pages,
        4
    );
}

/// V3: no reuse under a changed token, a reference ahead of latest, or a base above W.
#[test]
fn invalid_references_upload_the_whole_image() {
    let world = World::new(64 << 10);
    let source = vec![9; 128 * PAGE];
    let first = world.publish(fields(1, 1), &source, None);
    let original = map(&world, &first);
    let mut wrong_token = original.clone();
    wrong_token.reference.as_mut().unwrap().token =
        Incarnation::try_from((1_u64 << 52) + 1).unwrap();
    assert!(!reference_holds(
        &wrong_token,
        first.index.as_ref().unwrap(),
        &fields(2, 2),
        &world.remote(&world.transport)
    ));
    let mut ahead = original.clone();
    ahead.reference.as_mut().unwrap().snapshot.offset = Offset::from_u64(3);
    assert!(!reference_holds(
        &ahead,
        first.index.as_ref().unwrap(),
        &fields(2, 2),
        &world.remote(&world.transport)
    ));
    assert!(!reference_holds(
        &original,
        first.index.as_ref().unwrap(),
        &fields(0, 2),
        &world.remote(&world.transport)
    ));
    let second = world.publish(fields(2, 2), &source, Some(&wrong_token));
    assert_eq!(world.image(second.index.as_ref().unwrap()), source);
    assert!(
        second
            .index
            .as_ref()
            .unwrap()
            .packs
            .packs()
            .iter()
            .all(|id| !first.index.as_ref().unwrap().packs.packs().contains(id))
    );
}

/// Storage bound: dead suffix bytes count; under-half packs are rewritten and small-pack debt
/// is repaid. A planner that derives size from max live offset fails this case.
#[test]
fn compaction_rewrites_sparse_packs_and_reduces_small_pack_count() {
    let mut segments = Vec::new();
    let mut packs = Vec::new();
    for j in 0..40 {
        packs.push(PackId::new(format!("p{j}")).unwrap());
        segments.push(Segment {
            pack: j,
            offset: 0,
            length: 100,
            pages: 64,
            crc: 0,
        });
    }
    let index = Index {
        fields: fields(1, 1),
        pages: 40 * 64,
        segments,
        packs: PackTrailer::new(packs).unwrap(),
    };
    let mut dirty = vec![false; 40];
    compact(&index, &vec![100; 40], &mut dirty, 4000, PACK_BYTES);
    assert!(dirty.iter().filter(|d| !**d).count() <= 17);
    let mut sparse = vec![false; 40];
    compact(&index, &vec![300; 40], &mut sparse, 4000, PACK_BYTES);
    assert!(sparse.iter().all(|d| *d));
}

/// The pack-count cap counts packs of the size this publish writes. With small packs (a small
/// request limit) and no dead bytes, a full, live database keeps every pack.
#[test]
fn compaction_keeps_full_small_packs_under_a_cap_of_their_own_size() {
    let count = 300_u32;
    let pack_bytes = 1000_u64;
    let index = Index {
        fields: fields(1, 1),
        pages: count * 64,
        segments: (0..count)
            .map(|j| Segment {
                pack: j,
                offset: 0,
                length: 1000,
                pages: 64,
                crc: 0,
            })
            .collect(),
        packs: PackTrailer::new(
            (0..count)
                .map(|j| PackId::new(format!("p{j}")).unwrap())
                .collect(),
        )
        .unwrap(),
    };
    let mut dirty = vec![false; count as usize];
    compact(
        &index,
        &vec![pack_bytes; count as usize],
        &mut dirty,
        u64::from(count) * pack_bytes,
        pack_bytes,
    );
    assert!(
        dirty.iter().all(|d| !*d),
        "a full database of full packs is rewritten"
    );
}

/// The encoded segments spill to one file of a fixed name in the directory the publish is given,
/// never the system temp directory: a crash's leftover is truncated by the next attempt, and a
/// finished publish leaves none.
#[test]
fn the_spool_lives_in_the_given_directory_and_a_leftover_is_replaced() {
    let world = World::new(64 << 10);
    let spool = world.dir.path().join(super::SPOOL);
    std::fs::write(&spool, vec![0xee; 3 * PAGE]).unwrap();
    let source: Vec<u8> = (0..130 * PAGE).map(|i| (i / PAGE) as u8).collect();
    let published = world.publish(fields(1, 1), &source, None);
    assert!(!spool.exists(), "the publish left its spool behind");
    assert_eq!(world.image(published.index.as_ref().unwrap()), source);
}

/// Hides the stream's snapshot from every HEAD until this attempt's commit: the attempt then
/// meets an earlier attempt's publish only as the commit's `409`.
struct HiddenSnapshot<'a> {
    world: &'a World,
    committed: Mutex<bool>,
    /// Discards of staged parts sent after the commit.
    discards: Mutex<u32>,
}

impl Transport for HiddenSnapshot<'_> {
    fn send(&self, request: &Request, attempt: Attempt) -> Exchange {
        if matches!(request.target, Target::Snapshot { .. }) && request.method == Method::Put {
            *self.committed.lock().unwrap() = true;
        }
        if request.method == Method::Delete
            && request.target == Target::StagedParts
            && *self.committed.lock().unwrap()
        {
            *self.discards.lock().unwrap() += 1;
        }
        if request.method == Method::Head && !*self.committed.lock().unwrap() {
            let mut raw = self.world.server.lock().unwrap().handle(PATH, request);
            raw.headers
                .retain(|(name, _)| !name.starts_with("stream-snapshot"));
            return raw.received(request);
        }
        self.world.transport.send(request, attempt)
    }
}

/// An earlier attempt of the same boundary whose commit applied late makes this attempt's commit
/// answer `409` at the same W with another digest, its pack ids being minted. The earlier
/// index names this boundary, so the boundary is published and snapshots go on.
#[test]
fn a_409_at_the_same_w_from_an_earlier_attempt_is_published() {
    let world = World::new(64 << 10);
    let source: Vec<u8> = (0..130 * PAGE).map(|i| (i / PAGE) as u8).collect();
    let earlier = world.publish(fields(1, 1), &source, None);
    let hidden = HiddenSnapshot {
        world: &world,
        committed: Mutex::new(false),
        discards: Mutex::new(0),
    };
    let mut confirmed = Vec::new();
    let again = publish(
        &world.remote(&hidden),
        world.dir.path(),
        fields(1, 1),
        130,
        None,
        u64::MAX,
        |first, count| Ok(source[first as usize * PAGE..(first + count) as usize * PAGE].to_vec()),
        || Ok(()),
        |snapshot| {
            confirmed.push(snapshot);
            Ok(())
        },
    )
    .unwrap();
    assert!(
        *hidden.committed.lock().unwrap(),
        "the attempt never reached its commit"
    );
    assert!(matches!(again.outcome, super::Outcome::Published { .. }));
    assert_eq!(again.snapshot, earlier.snapshot);
    assert_eq!(confirmed, vec![earlier.snapshot]);
    assert_eq!(world.image(again.index.as_ref().unwrap()), source);
    assert_eq!(
        *hidden.discards.lock().unwrap(),
        1,
        "the refused commit's staged parts are discarded"
    );
}

struct LostBatch<'a> {
    inner: &'a dyn Transport,
    requests: Mutex<Vec<Request>>,
    lost: Mutex<bool>,
}

impl Transport for LostBatch<'_> {
    fn send(&self, request: &Request, attempt: Attempt) -> Exchange {
        self.requests.lock().unwrap().push(request.clone());
        let answer = self.inner.send(request, attempt);
        if request.target == Target::PackBatch
            && !std::mem::replace(&mut *self.lost.lock().unwrap(), true)
        {
            return Exchange::NoAnswer(NoAnswer::Lost {
                reason: "batch reply lost after apply".into(),
            });
        }
        answer
    }
}

/// P5 and Section 11.1: a lost batch answer repeats exactly its key/manifest, not new parts.
/// Every data and control body remains within the advertised L.
#[test]
fn a_lost_batch_receipt_repeats_its_key_and_all_bodies_fit_head() {
    let world = World::new(64 << 10);
    let recorder = LostBatch {
        inner: &world.transport,
        requests: Mutex::new(Vec::new()),
        lost: Mutex::new(false),
    };
    let source = vec![3; 128 * PAGE];
    let result = publish(
        &world.remote(&recorder),
        world.dir.path(),
        fields(1, 1),
        128,
        None,
        u64::MAX,
        |first, count| Ok(source[first as usize * PAGE..(first + count) as usize * PAGE].to_vec()),
        || Ok(()),
        |_snapshot| Ok(()),
    )
    .unwrap();
    assert_eq!(world.image(result.index.as_ref().unwrap()), source);
    let requests = recorder.requests.lock().unwrap();
    assert!(requests.iter().all(|r| r.body.len() <= 64 << 10));
    let batches: Vec<_> = requests
        .iter()
        .filter(|r| r.method == Method::Put && r.target == Target::PackBatch)
        .collect();
    assert_eq!(batches.len(), 2);
    assert_eq!(batches[0], batches[1]);
}

/// P2/P5: no unknown or released id may reach the trailer even if it has a valid grammar.
#[test]
fn reference_checks_refuse_unknown_packs() {
    let index = Index {
        fields: fields(1, 1),
        pages: 64,
        segments: vec![Segment {
            pack: 0,
            offset: 0,
            length: 1,
            pages: 64,
            crc: 0,
        }],
        packs: PackTrailer::new(vec![PackId::new("released").unwrap()]).unwrap(),
    };
    assert!(matches!(
        check_references(&index, None, &BTreeSet::new()),
        Err(Error::UnknownPack(_))
    ));
}

/// Refusal classification is typed: pending bounds retain their header, consumed restarts,
/// and an incarnation mismatch cannot be interpreted as a stale base.
#[test]
fn packed_refusals_keep_their_action_and_named_bound() {
    let request = Request::new(Method::Put, Target::PackBatch);
    let mut raw = RawAnswer::new(413);
    raw.header("ursula-max-pending-pack-bytes", "100");
    assert!(matches!(
        refusal("batch", &raw.parse(&request), 101),
        SnapshotFailure::TooLarge {
            bound: SizeBound::Pending(ursula_headers::PendingPacksLimit::Bytes(100)),
            ..
        }
    ));
    let mut raw = RawAnswer::new(409);
    raw.header("stream-snapshot-pack-batch-state", "consumed");
    raw.header("retry-after", "17");
    assert!(
        matches!(refusal("batch", &raw.parse(&request), 0), SnapshotFailure::Replan { retry_after: Some(after) } if after.as_secs() == 17)
    );
    let mut raw = RawAnswer::new(412);
    raw.header("stream-incarnation", ((1_u64 << 52) + 10).to_string());
    assert!(matches!(
        refusal("batch", &raw.parse(&request), 0),
        SnapshotFailure::TokenChanged
    ));
    let mut raw = RawAnswer::new(503);
    raw.header("retry-after", "3");
    let answer = raw.parse(&request);
    assert!(retry_batch(&answer));
    assert_eq!(answer.retry_after.unwrap().as_secs(), 3);
    assert!(retry_batch(&RawAnswer::new(201).parse(&request)));
}

/// A publish waits past 64 MiB only for what it would upload again, at four times the tail, and
/// never past the most a fresh open replays.
#[test]
fn due_threshold_follows_what_a_publish_uploads_again() {
    let due = |new: u64, again: u64| super::super::default_due_bytes(Dirty { new, again }) >> 20;
    assert_eq!(due(0, 0), 8);
    assert_eq!(due(16 << 20, 16 << 20), 16);
    // Changes in few places, appended data, or a snapshot whose index is not known.
    assert_eq!(due(200 << 20, 200 << 20), 64);
    assert_eq!(due(10 << 30, 0), 64);
    // Changes all over a database of 256 MiB, 512 MiB, 1 GiB and 10 GiB.
    assert_eq!(due(256 << 20, 256 << 20), 64);
    assert_eq!(due(512 << 20, 512 << 20), 128);
    assert_eq!(due(1 << 30, 1 << 30), 256);
    assert_eq!(due(10 << 30, 10 << 30), 256);
}

/// The estimate takes the dirty segments' lengths from the latest snapshot's index, which a
/// binding that has not published reads, counts a segment it lacks as new only, and uses them
/// only against a page map that refers to that very snapshot.
#[test]
fn dirty_bytes_come_from_the_latest_index() {
    let world = World::new(64 << 10);
    let remote = world.remote(&world.transport);
    assert!(
        latest_lengths(&remote, u64::MAX, Budget::Publish)
            .unwrap()
            .is_none()
    );
    let source = vec![5; 128 * PAGE];
    let published = world.publish(fields(1, 1), &source, None);
    let learned = latest_lengths(&remote, u64::MAX, Budget::Publish)
        .unwrap()
        .unwrap();
    let index = published.index.as_ref().unwrap();
    assert_eq!(learned.snapshot, published.snapshot);
    assert_eq!(
        learned.segments,
        index.segments.iter().map(|s| s.length).collect::<Vec<_>>()
    );
    // The second segment rewritten, and a third appended.
    let mut map = map(&world, &published);
    map.record(192, [70, 130], Position(2));
    let reference = map.reference.unwrap();
    let lengths = learned.for_reference(reference);
    assert_eq!(lengths, &learned.segments[..]);
    let mut other = reference;
    other.snapshot.offset = Offset::from_u64(reference.snapshot.offset.get() + 1);
    assert!(learned.for_reference(other).is_empty());
    let dirty = Dirty::since(&map, reference, lengths);
    let again = u64::from(lengths[1]);
    assert_eq!(dirty, Dirty {
        new: again + (64 * PAGE) as u64,
        again,
    });
}

/// V3: a confirmed remote commit whose local reference write failed is recovered by HEAD at
/// the same boundary, without minting different packs/digest at that W.
#[test]
fn publication_recovers_a_failed_reference_write_without_republishing() {
    let world = World::new(64 << 10);
    let source = vec![4; PAGE];
    let first = publish(
        &world.remote(&world.transport),
        world.dir.path(),
        fields(1, 1),
        1,
        None,
        u64::MAX,
        |_, _| Ok(source.clone()),
        || Ok(()),
        |_| Err(SnapshotFailure::Replan { retry_after: None }),
    );
    assert!(matches!(first, Err(SnapshotFailure::Replan { .. })));
    let request = Request::new(Method::Head, Target::Stream);
    let before = world.server.lock().unwrap().handle(PATH, &request);
    let second = publish(
        &world.remote(&world.transport),
        world.dir.path(),
        fields(1, 1),
        1,
        None,
        u64::MAX,
        |_, _| panic!("an already published boundary must not be read or uploaded again"),
        || Ok(()),
        |_| Ok(()),
    )
    .unwrap();
    let after = world.server.lock().unwrap().handle(PATH, &request);
    assert_eq!(before, after);
    assert_eq!(second.index.as_ref().unwrap().fields, fields(1, 1));
}

proptest::proptest! {
    #![proptest_config(proptest::test_runner::Config::with_cases(16))]
    /// V3: size changes and writes tracked since an older reference always reproduce the image.
    #[test]
    fn dirty_maps_equal_full_images_across_size_transitions(
        changes in proptest::collection::vec((1_u32..260, 0_u8..=255, 0_u32..260), 1..12)
    ) {
        let world = World::new(64 << 10);
        let mut source = vec![5; 128 * PAGE];
        let first = world.publish(fields(1, 1), &source, None);
        let mut map = map(&world, &first);
        for (step, (pages, byte, page)) in changes.into_iter().enumerate() {
            let position = step as u64 + 2;
            source.resize(pages as usize * PAGE, 0);
            let page = page % pages;
            source[page as usize * PAGE..(page + 1) as usize * PAGE].fill(byte);
            map.record(pages, [page + 1], Position(position));
            let published = world.publish(fields(position, position), &source, Some(&map));
            proptest::prop_assert_eq!(world.image(published.index.as_ref().unwrap()), source.clone());
        }
    }
}

/// The stream's retained offset and its latest snapshot's offset, as HEAD names them.
fn retention(world: &World) -> (u64, Option<u64>) {
    let request = Request::new(Method::Head, Target::Stream);
    let answer = world
        .server
        .lock()
        .unwrap()
        .handle(PATH, &request)
        .parse(&request);
    match answer.typed {
        Ok(crate::wire::Typed::Head {
            stream: Some(head), ..
        }) => (
            head.retained_offset().get(),
            head.snapshot().map(|s| s.offset.get()),
        ),
        other => panic!("HEAD answered {other:?}"),
    }
}

/// A publish moves retention to the snapshot before it, one behind, and never before a first
/// snapshot. The same boundary again is published; another body at that boundary conflicts.
#[test]
fn publishes_keep_retention_one_snapshot_behind() {
    let world = World::new(64 << 10);
    let source: Vec<u8> = (0..130 * PAGE).map(|i| (i / PAGE) as u8).collect();
    let first = world.publish(fields(1, 1), &source, None);
    assert_eq!(first.outcome, super::Outcome::Published {
        offset: Offset::from_u64(1),
    });
    assert_eq!(retention(&world), (0, Some(1)));
    let again = world.publish(fields(1, 1), &source, None);
    assert_eq!(again.outcome, first.outcome);
    assert_eq!(again.snapshot, first.snapshot);
    assert_eq!(retention(&world), (0, Some(1)));
    world.publish(fields(2, 2), &source, None);
    assert_eq!(retention(&world), (1, Some(2)));
    world.publish(fields(3, 3), &source, None);
    assert_eq!(retention(&world), (2, Some(3)));
    let Err(other) = publish(
        &world.remote(&world.transport),
        world.dir.path(),
        fields(3, 9),
        130,
        None,
        u64::MAX,
        |first, count| Ok(source[first as usize * PAGE..(first + count) as usize * PAGE].to_vec()),
        || Ok(()),
        |_snapshot| Ok(()),
    ) else {
        panic!("another body at a published boundary was published");
    };
    assert!(matches!(other, SnapshotFailure::Conflict { .. }), "{other}");
    assert_eq!(retention(&world), (2, Some(3)));
}

/// A publish behind a later snapshot is superseded and moves nothing: whether HEAD names the
/// later snapshot before the upload, or the commit finds it.
#[test]
fn a_publish_behind_a_later_snapshot_is_superseded() {
    let world = World::new(64 << 10);
    let source: Vec<u8> = (0..130 * PAGE).map(|i| (i / PAGE) as u8).collect();
    world.publish(fields(5, 5), &source, None);
    assert_eq!(retention(&world), (0, Some(5)));
    let seen = world.publish(fields(2, 2), &source, None);
    assert_eq!(seen.outcome, super::Outcome::Superseded {
        offset: Offset::from_u64(5),
    });
    assert_eq!(retention(&world), (0, Some(5)));
    let hidden = HiddenSnapshot {
        world: &world,
        committed: Mutex::new(false),
        discards: Mutex::new(0),
    };
    let mut confirmed = Vec::new();
    let found = publish(
        &world.remote(&hidden),
        world.dir.path(),
        fields(2, 2),
        130,
        None,
        u64::MAX,
        |first, count| Ok(source[first as usize * PAGE..(first + count) as usize * PAGE].to_vec()),
        || Ok(()),
        |snapshot| {
            confirmed.push(snapshot);
            Ok(())
        },
    )
    .unwrap();
    assert!(
        *hidden.committed.lock().unwrap(),
        "the attempt never reached its commit"
    );
    assert_eq!(found.outcome, super::Outcome::Superseded {
        offset: Offset::from_u64(5),
    });
    assert!(
        confirmed.is_empty(),
        "a superseded publish confirms nothing"
    );
    assert_eq!(retention(&world), (0, Some(5)));
    // Its own index was never published: the packs it minted go back.
    assert_eq!(world.server.lock().unwrap().pending_packs(PATH), 0);
}

/// Records every request; refuses every packed commit (`403`) while `refuse_commits`, and gets
/// no answer to a pack release while `drop_releases`.
struct Faulty<'a> {
    inner: &'a dyn Transport,
    refuse_commits: bool,
    drop_releases: bool,
    requests: Mutex<Vec<Request>>,
}

impl<'a> Faulty<'a> {
    fn new(inner: &'a dyn Transport, refuse_commits: bool, drop_releases: bool) -> Self {
        Self {
            inner,
            refuse_commits,
            drop_releases,
            requests: Mutex::new(Vec::new()),
        }
    }
}

impl Transport for Faulty<'_> {
    fn send(&self, request: &Request, attempt: Attempt) -> Exchange {
        self.requests.lock().unwrap().push(request.clone());
        if self.refuse_commits
            && request.method == Method::Put
            && matches!(request.target, Target::Snapshot { .. })
        {
            return RawAnswer::new(403).received(request);
        }
        if self.drop_releases && is_release(request) {
            return Exchange::NoAnswer(NoAnswer::Lost {
                reason: "release reply lost".into(),
            });
        }
        self.inner.send(request, attempt)
    }
}

fn is_release(request: &Request) -> bool {
    request.method == Method::Delete && request.target == Target::PackBatch
}

fn releases(requests: &Mutex<Vec<Request>>) -> usize {
    requests
        .lock()
        .unwrap()
        .iter()
        .filter(|r| is_release(r))
        .count()
}

fn publish_through(
    world: &World,
    transport: &dyn Transport,
    source: &[u8],
) -> Result<Published, SnapshotFailure> {
    publish(
        &world.remote(transport),
        world.dir.path(),
        fields(1, 1),
        (source.len() / PAGE) as u32,
        None,
        u64::MAX,
        |first, count| Ok(source[first as usize * PAGE..(first + count) as usize * PAGE].to_vec()),
        || Ok(()),
        |_snapshot| Ok(()),
    )
}

/// A failed attempt whose release got no answer: its packs pending, its ids in the file.
fn leftover(world: &World) -> (usize, Vec<u8>) {
    let refused = Faulty::new(&world.transport, true, true);
    let source = vec![5; 128 * PAGE];
    let Err(_refused) = publish_through(world, &refused, &source) else {
        panic!("the commit is refused");
    };
    let pending = world.server.lock().unwrap().pending_packs(PATH);
    assert!(pending > 0);
    let file = std::fs::read(world.dir.path().join(super::minted::MINTED)).unwrap();
    assert_eq!(file.iter().filter(|b| **b == b'\n').count(), pending);
    (pending, file)
}

/// A failed attempt gives its pending packs back at once; a publish names none of the packs it
/// releases, and a successful one releases nothing.
#[test]
fn a_failed_attempt_releases_its_pending_packs() {
    let world = World::new(64 << 10);
    let refused = Faulty::new(&world.transport, true, false);
    let source = vec![7; 128 * PAGE];
    let Err(_refused) = publish_through(&world, &refused, &source) else {
        panic!("the commit is refused");
    };
    assert_eq!(releases(&refused.requests), 1);
    assert_eq!(world.server.lock().unwrap().pending_packs(PATH), 0);
    assert!(!world.dir.path().join(super::minted::MINTED).exists());

    let recorder = Faulty::new(&world.transport, false, false);
    let published = publish_through(&world, &recorder, &source).unwrap();
    assert_eq!(world.image(published.index.as_ref().unwrap()), source);
    assert_eq!(releases(&recorder.requests), 0);
    assert!(!world.dir.path().join(super::minted::MINTED).exists());
}

/// The file changes only after an answer. An unanswered release keeps the ids, the
/// next one releases them, and one sent again after a crash before the rewrite is skipped.
#[test]
fn an_unanswered_release_keeps_its_ids_and_a_repeat_is_harmless() {
    let world = World::new(64 << 10);
    let (_pending, file) = leftover(&world);
    let path = world.dir.path().join(super::minted::MINTED);
    let minted = Minted::new(world.dir.path(), "", world.token);
    minted
        .release(&world.remote(&world.transport), &BTreeSet::new())
        .unwrap();
    assert_eq!(world.server.lock().unwrap().pending_packs(PATH), 0);
    assert!(!path.exists());
    // A crash after the answer and before the rewrite: the ids go out again and are skipped.
    std::fs::write(&path, &file).unwrap();
    let recorder = Faulty::new(&world.transport, false, false);
    minted
        .release(&world.remote(&recorder), &BTreeSet::new())
        .unwrap();
    assert_eq!(releases(&recorder.requests), 1);
    assert!(!path.exists());
}

/// State found by name: the same file name holding ids of another incarnation or stream releases
/// nothing and is not sent again.
#[test]
fn minted_ids_of_another_incarnation_or_stream_release_nothing() {
    let world = World::new(64 << 10);
    let (pending, file) = leftover(&world);
    let path = world.dir.path().join(super::minted::MINTED);
    let text = String::from_utf8(file).unwrap();
    let other = Incarnation::try_from(world.token.get() + 1).unwrap();
    let foreign = text
        .lines()
        .flat_map(|line| {
            let (token, rest) = line.split_once(' ').unwrap();
            assert_eq!(token, world.token.to_string());
            let (id, _stream) = rest.split_once(' ').unwrap();
            [
                format!("{other} {id} \n"),
                format!("{token} {id} /b/another\n"),
                format!("{token} {id}\n"),
            ]
        })
        .collect::<String>();
    std::fs::write(&path, foreign).unwrap();
    let recorder = Faulty::new(&world.transport, false, false);
    let minted = Minted::new(world.dir.path(), "", world.token);
    for _ in 0..2 {
        minted
            .release(&world.remote(&recorder), &BTreeSet::new())
            .unwrap();
    }
    assert_eq!(releases(&recorder.requests), 0);
    assert_eq!(world.server.lock().unwrap().pending_packs(PATH), pending);
    assert!(!path.exists());
}

/// A release refused because the incarnation moved (`412`) drops its ids: they are not sent
/// again.
#[test]
fn a_release_after_the_incarnation_moved_drops_its_ids() {
    let world = World::new(64 << 10);
    leftover(&world);
    {
        let mut server = world.server.lock().unwrap();
        server.delete(PATH).unwrap();
        let create = Request {
            content_type: Some(CONTENT_TYPE.into()),
            ..Request::new(Method::Put, Target::Stream)
        };
        assert_eq!(server.handle(PATH, &create).status, 201);
        assert_ne!(server.token(PATH), Some(world.token));
    }
    let recorder = Faulty::new(&world.transport, false, false);
    let minted = Minted::new(world.dir.path(), "", world.token);
    for _ in 0..2 {
        minted
            .release(&world.remote(&recorder), &BTreeSet::new())
            .unwrap();
    }
    assert_eq!(releases(&recorder.requests), 1);
    assert!(!world.dir.path().join(super::minted::MINTED).exists());
}
