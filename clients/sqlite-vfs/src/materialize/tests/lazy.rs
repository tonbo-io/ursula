//! The lazy and full builders consume the same model stream at the same boundary. The oracle
//! reads every page, including pages not yet fetched, after tail writes and size changes.
#![expect(
    clippy::arithmetic_side_effects,
    reason = "bounded generated pages and offsets"
)]

use std::fs;
use std::io::Write;
use std::os::unix::fs::FileExt;
use std::sync::Arc;

use proptest::proptest;
use ursula_headers::ClusterId;
use ursula_headers::IndexManifest;
use ursula_headers::PackBatchKey;
use ursula_headers::PackBatchManifest;
use ursula_headers::PackCount;
use ursula_headers::PackTrailer;
use ursula_headers::PackedCommit;
use ursula_headers::PacksStaged;
use ursula_headers::PartId;
use ursula_headers::PartStaged;
use ursula_headers::PartsManifest;
use ursula_headers::SnapshotRef;

use super::*;
use crate::codec::digest::SnapshotDigester;
use crate::codec::frame::CONTENT_TYPE;
use crate::codec::packed_snapshot::Index;
use crate::codec::packed_snapshot::Segment;
use crate::codec::snapshot::SnapshotFields;
use crate::driver::Bind;
use crate::driver::BindingHandle;
use crate::driver::Role;
use crate::driver::disk::NewBuild;
use crate::driver::fill::Fill;
use crate::driver::fill::Step;
use crate::lazy::FetchError;
use crate::materialize::Materialized;
use crate::model::ModelServer;
use crate::open::BuildStep;
use crate::open::Published;
use crate::wire::Method;
use crate::wire::Request;
use crate::wire::Target;

const PATH: &str = "/v1/stream/db";

fn part(server: &mut ModelServer, bytes: &[u8]) -> PartId {
    let request = Request {
        body: Arc::from(bytes),
        ..Request::new(Method::Post, Target::SnapshotParts {
            offset: Offset::ZERO,
        })
    };
    let answer = server.handle(PATH, &request);
    assert_eq!(answer.status, 201);
    PartStaged::parse(answer.headers.iter().map(|(k, v)| (*k, v.as_bytes())))
        .unwrap()
        .part
}

fn publish(
    server: &mut ModelServer,
    image: &[u8],
    offset: Offset,
    position: u64,
    base: Option<Offset>,
) -> SnapshotRef {
    let mut body = Vec::new();
    let mut segments = Vec::new();
    for bytes in image.chunks(64 * PAGE) {
        let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), 1).unwrap();
        encoder.include_checksum(true).unwrap();
        encoder
            .set_pledged_src_size(Some(bytes.len() as u64))
            .unwrap();
        encoder.write_all(bytes).unwrap();
        let compressed = encoder.finish().unwrap();
        segments.push(Segment {
            pack: 0,
            offset: body.len() as u64,
            length: compressed.len() as u32,
            pages: (bytes.len() / PAGE) as u8,
            crc: crc32c::crc32c(&compressed),
        });
        body.extend(compressed);
    }
    let parts: Vec<_> = body.chunks(4096).map(|bytes| part(server, bytes)).collect();
    let request = Request {
        pack_batch: Some(Box::new(
            PackBatchKey::new(format!("{position:032x}")).unwrap(),
        )),
        body: Arc::from(
            PackBatchManifest::new(vec![parts])
                .unwrap()
                .render()
                .into_bytes(),
        ),
        ..Request::new(Method::Put, Target::PackBatch)
    };
    let answer = server.handle(PATH, &request);
    assert_eq!(answer.status, 201);
    let packs = PacksStaged::parse(&answer.body).unwrap().0;
    let index = Index {
        fields: SnapshotFields {
            offset,
            epoch: epoch(1),
            last: CommitId {
                lineage: LINEAGE,
                position: Position(position),
            },
        },
        pages: (image.len() / PAGE) as u32,
        segments,
        packs: PackTrailer::new(packs).unwrap(),
    }
    .encode()
    .unwrap();
    let mut digest = SnapshotDigester::new(CONTENT_TYPE);
    digest.update(&index);
    let snapshot = SnapshotRef {
        offset,
        digest: digest.finalize(),
    };
    let part = part(server, &index);
    let request = Request {
        content_type: Some(CONTENT_TYPE.into()),
        packed: Some(Box::new(PackedCommit {
            packs: PackCount::try_from(1usize).unwrap(),
            base,
            digest: snapshot.digest,
        })),
        body: Arc::from(
            IndexManifest::new(PartsManifest::new(vec![part]).unwrap())
                .render()
                .into_bytes(),
        ),
        ..Request::new(Method::Put, Target::Snapshot { offset })
    };
    assert_eq!(server.handle(PATH, &request).status, 204);
    snapshot
}

fn build(server: &mut ModelServer, dir: &TempDir) -> (Arc<Root>, Published) {
    let root = Arc::new(
        Root::lock(
            dir.path(),
            &canonical_path("http://model/v1/stream/db").unwrap(),
        )
        .unwrap(),
    );
    let mut build = crate::open::new_build(NewBuild {
        root: Arc::clone(&root),
        name: canonical_path("http://model/v1/stream/db").unwrap(),
        lineage: LINEAGE,
        cluster_id: ClusterId::new("cluster").unwrap(),
        incarnation: server.token(PATH).unwrap(),
        first: Position(1),
        claim: None,
        end: Offset::ZERO,
        fate: Fate::Trash,
    })
    .unwrap();
    let mut step = build.next();
    for _ in 0..10000 {
        step = match step {
            BuildStep::Send { request, .. } => {
                build.answered(server.handle(PATH, &request).received(&request), 0)
            }
            BuildStep::Download { chunk, bytes } => {
                build.download(chunk, &bytes).unwrap();
                build.next()
            }
            BuildStep::Apply(frames) => {
                build.apply(&frames).unwrap();
                build.next()
            }
            BuildStep::Done => return (root, build.publish().unwrap()),
            other => panic!("unexpected build step {other:?}"),
        };
    }
    panic!("build did not finish")
}

fn handle(root: Arc<Root>, published: Published, token: Incarnation) -> Arc<BindingHandle> {
    let m = published.m;
    let dir = m.generation.dir.parent().unwrap().to_owned();
    Arc::new(BindingHandle::new(
        Bind {
            name: canonical_path("http://model/v1/stream/db").unwrap(),
            cluster_id: "cluster".into(),
            incarnation: token,
            acked: m.log.acked(),
            log: m.log,
            generation: m.generation,
            pending_bytes: 0,
            max_pending_bytes: 0,
            max_commit_bytes: 0,
            attach: published.attach,
            provisional: false,
            dir,
            role: Role::Reader,
            closed: false,
        },
        root,
    ))
}

#[expect(
    clippy::panic_in_result_fn,
    reason = "the deterministic test driver panics on an unexpected state, and returns the production fill result"
)]
fn fill(
    server: &mut ModelServer,
    handle: &Arc<BindingHandle>,
    segment: u32,
    future: bool,
) -> Result<(), FetchError> {
    fill_traced(server, handle, segment, future).0
}

/// Drives one fill against the model: its result, and the requests it sent. At each wait the clock
/// moves to the end of its range (the driver picks a time in it), which is later than the clock,
/// so no HEAD goes again at round-trip speed.
fn fill_traced(
    server: &mut ModelServer,
    handle: &Arc<BindingHandle>,
    segment: u32,
    future: bool,
) -> (Result<(), FetchError>, Vec<Request>) {
    let mut fill = match Fill::new(
        Arc::clone(handle),
        Arc::from("http://model/v1/stream/db"),
        segment,
        0,
    ) {
        Ok(fill) => fill,
        Err(e) => return (Err(e), Vec::new()),
    };
    if future {
        fill.ignore_ack_bound();
    }
    let mut sent = Vec::new();
    let mut now = 0;
    let mut step = fill.next();
    for _ in 0..10000 {
        step = match step {
            Step::Send(request, _) => {
                let answer = server.handle(PATH, &request).received(&request);
                sent.push(*request);
                fill.answered(answer, now)
            }
            Step::Disk(job) => fill.disk_done(job.run(), now),
            Step::Done(result) => return (result, sent),
            Step::Wait { at_ms, jitter_ms } => {
                let wake = at_ms.saturating_add(jitter_ms);
                assert!(wake > now, "a recheck waits for the backoff");
                now = wake;
                fill.next()
            }
        }
    }
    (
        Err(FetchError::Unavailable(
            "fill fixture did not finish".into(),
        )),
        sent,
    )
}

fn source(pages: u32, salt: u8) -> (ModelServer, Vec<u8>, Offset) {
    let mut server = ModelServer::new(ClusterId::new("cluster").unwrap(), 1);
    let mut limits = server.limits();
    limits.max_request_bytes = 4096;
    limits.max_snapshot_bytes = Some(ursula_headers::MAX_SNAPSHOT_BYTES);
    server.set_limits(limits);
    let create = Request {
        content_type: Some(CONTENT_TYPE.into()),
        ..Request::new(Method::Put, Target::Stream)
    };
    assert_eq!(server.handle(PATH, &create).status, 201);
    let claim = crate::codec::frame::encode(&Frame::Claim {
        epoch: epoch(1),
        activation: Activation([1; 16]),
    })
    .unwrap();
    server.foreign_append(PATH, &claim).unwrap();
    let images: Vec<_> = (1..=pages)
        .map(|page| (page, image(page, salt.wrapping_add(page as u8))))
        .collect();
    let image = images
        .iter()
        .flat_map(|(_, bytes)| bytes.as_slice().iter().copied())
        .collect();
    let commit = encode_commit(
        CommitId {
            lineage: LINEAGE,
            position: Position(1),
        },
        &CommitRecord {
            db_pages_after: pages,
            pages: images,
        },
    )
    .unwrap();
    let offset = server.foreign_append(PATH, &commit).unwrap();
    (server, image, offset)
}

proptest! {
    #![proptest_config(proptest::prelude::ProptestConfig::with_cases(24))]
    // Catches fetching over a tail write, filling beyond a shrink, and losing zero-filled regrowth.
    #[test]
    fn every_lazy_page_equals_a_full_build_at_the_same_position(pages in 65u32..160, salt in 1u8..200, changes in proptest::collection::vec((1u32..180, 1u8..255), 0..8)) {
        let (mut server, image, offset) = source(pages, salt);
        let mut position = 1;
        let mut size = pages;
        for (page, salt) in changes {
            position += 1;
            size = page.max(1);
            let commit = encode_commit(CommitId { lineage: LINEAGE, position: Position(position) }, &CommitRecord { db_pages_after: size, pages: vec![(page, super::image(page, salt))] }).unwrap();
            server.foreign_append(PATH, &commit).unwrap();
        }
        let full_dir = TempDir::new("full-build");
        let (_full_root, full) = build(&mut server, &full_dir);
        let expected = fs::read(full.m.generation.db()).unwrap();
        publish(&mut server, &image, offset, 1, None);
        let lazy_dir = TempDir::new("lazy-build");
        let (root, lazy) = build(&mut server, &lazy_dir);
        let token = server.token(PATH).unwrap();
        let handle = handle(root, lazy, token);
        let db = File::open(handle.generation.db()).unwrap();
        for page in (1..=size).rev() {
            fill(&mut server, &handle, (page - 1) / 64, false).unwrap();
            let mut found = [0; PAGE];
            db.read_exact_at(&mut found, page_offset(page)).unwrap();
            let at = page_offset(page) as usize;
            proptest::prop_assert_eq!(found.as_slice(), &expected[at..at + PAGE]);
        }
    }
}

// Disabling the acknowledged-offset bound makes the same page oracle fail: the latest
// snapshot contains a future write to page 65 which this bound reader has never applied.
#[test]
fn trusting_a_snapshot_above_acknowledged_fails_the_page_oracle() {
    for future in [false, true] {
        let (mut server, image, offset) = source(65, 1);
        publish(&mut server, &image, offset, 1, None);
        let dir = TempDir::new("future-snapshot");
        let (root, lazy) = build(&mut server, &dir);
        let token = server.token(PATH).unwrap();
        let handle = handle(root, lazy, token);
        release_under(&mut server, &image, offset);
        let result = fill(&mut server, &handle, 1, future);
        if future {
            result.unwrap();
            let found = fs::read(handle.generation.db()).unwrap();
            assert_ne!(&found[64 * PAGE..], &image[64 * PAGE..]);
        } else {
            assert_eq!(result, Err(FetchError::Stale));
        }
    }
}

#[test]
fn the_driver_deduplicates_segments_and_a_timed_out_read_keeps_its_binding_usable() {
    use crate::driver::BindingId;
    use crate::driver::Io;
    use crate::driver::core::Core;
    use crate::wire::Exchange;
    use crate::wire::NoAnswer;

    let (mut server, image, offset) = source(130, 1);
    publish(&mut server, &image, offset, 1, None);
    let dir = TempDir::new("fill-retry");
    let (root, lazy) = build(&mut server, &dir);
    let handle = handle(root, lazy, server.token(PATH).unwrap());
    let mut core = Core::new([1; 32]);
    let (send, recv) = std::sync::mpsc::channel();
    let (send2, recv2) = std::sync::mpsc::channel();
    let mut ios = core.fetch_page(
        BindingId(1),
        Arc::clone(&handle),
        Arc::from("http://model/v1/stream/db"),
        1,
        send,
        0,
    );
    assert!(
        core.fetch_page(
            BindingId(1),
            Arc::clone(&handle),
            Arc::from("http://model/v1/stream/db"),
            1,
            send2,
            0
        )
        .is_empty()
    );
    let Io::Http(io) = ios.pop().unwrap() else {
        panic!("expected HTTP");
    };
    core.completed(
        io.id,
        Exchange::NoAnswer(NoAnswer::Lost {
            reason: "outage".into(),
        }),
        0,
    );
    core.tick(crate::lazy::DEFAULT_PAGE_FETCH_MS);
    assert!(matches!(
        recv.recv().unwrap(),
        Err(FetchError::Unavailable(_))
    ));
    assert!(matches!(
        recv2.recv().unwrap(),
        Err(FetchError::Unavailable(_))
    ));
    assert_eq!(handle.reset(), None);
    assert!(handle.fill.lock().unwrap().absent_pages() > 0);

    let (send, recv) = std::sync::mpsc::channel();
    let mut ios = core.fetch_page(
        BindingId(1),
        Arc::clone(&handle),
        Arc::from("http://model/v1/stream/db"),
        1,
        send,
        40_000,
    );
    let mut packs = 0;
    while let Some(io) = ios.pop() {
        let next = match io {
            Io::Http(io) => {
                if matches!(io.request.target, Target::Pack { .. }) {
                    packs += 1;
                }
                core.completed(
                    io.id,
                    server.handle(PATH, &io.request).received(&io.request),
                    40_000,
                )
            }
            Io::Disk(io) => core.disk_done(io.id, io.job.run(), 40_000),
        };
        ios.extend(next);
    }
    assert_eq!(recv.recv().unwrap(), Ok(()));
    assert_eq!(packs, 1, "a segment fitting L takes one pack range");
    assert_eq!(handle.reset(), None);
}

#[test]
fn corrupt_segments_and_failed_disk_writes_never_mark_pages_present() {
    let (_, image, offset) = source(65, 1);
    let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), 1).unwrap();
    encoder.include_checksum(true).unwrap();
    encoder.set_pledged_src_size(Some(PAGE as u64)).unwrap();
    encoder.write_all(&image[..PAGE]).unwrap();
    let bytes = encoder.finish().unwrap();
    let entry = Segment {
        pack: 0,
        offset: 0,
        length: bytes.len() as u32,
        pages: 1,
        crc: crc32c::crc32c(&bytes),
    };
    assert_eq!(
        crate::lazy::decode_segment(&entry, &bytes).unwrap(),
        image[..PAGE]
    );
    let mut corrupt = bytes.clone();
    let last = corrupt.len() - 1;
    corrupt[last] ^= 1;
    let _crc_error = crate::lazy::decode_segment(&entry, &corrupt).unwrap_err();
    let changed_crc = Segment {
        crc: crc32c::crc32c(&corrupt),
        ..entry
    };
    // zstd's checksum is checked even when crc32c matches.
    let _zstd_error = crate::lazy::decode_segment(&changed_crc, &corrupt).unwrap_err();

    let dir = TempDir::new("fill-write-failure");
    let path = dir.path().join("db");
    fs::write(&path, [0; PAGE]).unwrap();
    let readonly = File::open(&path).unwrap();
    let mut map = crate::codec::page_map::PageMap {
        lineage: LINEAGE,
        base: SnapshotRef {
            offset,
            digest: ursula_headers::SnapshotDigest::from_bytes([1; 32]),
        },
        reference: None,
        pages: 1,
        fetch_limit: 1,
        present: vec![0],
        last_written: vec![Position(0)],
    };
    let _write_error = crate::lazy::install(&mut map, &readonly, 0, &image[..PAGE]).unwrap_err();
    assert!(!map.is_present(1));
}

/// Publishes a snapshot whose page 65 is 222s, above a reader's acknowledged offset. The older
/// snapshot's packs, which the reader's absent page 65 needs, are released.
fn release_under(server: &mut ModelServer, image: &[u8], offset: Offset) {
    let mut changed = image.to_vec();
    changed[64 * PAGE..].fill(222);
    let commit = encode_commit(
        CommitId {
            lineage: LINEAGE,
            position: Position(2),
        },
        &CommitRecord {
            db_pages_after: 65,
            pages: vec![(65, Box::new([222; PAGE]))],
        },
    )
    .unwrap();
    let end = server.foreign_append(PATH, &commit).unwrap();
    publish(server, &changed, end, 2, Some(offset));
}

// A `stale` read that left the binding alive would be revived by the next open, with the same base
// and acknowledged offset, and fail every absent read again. The reset is what makes the open build
// anew; a fresh build from the newer snapshot then serves the read.
#[test]
fn a_stale_reader_resets_and_a_fresh_build_serves_the_read() {
    use crate::driver::BindingId;
    use crate::driver::Io;
    use crate::driver::core::Core;
    use crate::replicator::ResetKind;

    let (mut server, image, offset) = source(65, 1);
    publish(&mut server, &image, offset, 1, None);
    let dir = TempDir::new("stale-reset");
    let (root, lazy) = build(&mut server, &dir);
    let token = server.token(PATH).unwrap();
    let handle = handle(root, lazy, token);
    release_under(&mut server, &image, offset);

    let mut core = Core::new([1; 32]);
    core.adopt_reader(BindingId(1), Arc::clone(&handle));
    let (send, recv) = std::sync::mpsc::channel();
    let mut ios = core.fetch_page(
        BindingId(1),
        Arc::clone(&handle),
        Arc::from("http://model/v1/stream/db"),
        1,
        send,
        0,
    );
    let mut now = 0;
    let result = loop {
        while let Some(io) = ios.pop() {
            let next = match io {
                Io::Http(io) => core.completed(
                    io.id,
                    server.handle(PATH, &io.request).received(&io.request),
                    now,
                ),
                Io::Disk(io) => core.disk_done(io.id, io.job.run(), now),
            };
            ios.extend(next);
        }
        if let Ok(result) = recv.try_recv() {
            break result;
        }
        assert!(now < 60_000, "the fill never answered");
        now += 1_000;
        ios.extend(core.tick(now));
    };
    assert_eq!(result, Err(FetchError::Stale));
    assert_eq!(handle.reset(), Some(ResetKind::Stale));

    // A new generation built from the newer snapshot serves the read.
    let dir = TempDir::new("stale-reopen");
    let (root, lazy) = build(&mut server, &dir);
    let reopened = self::handle(root, lazy, token);
    fill(&mut server, &reopened, 1, false).unwrap();
    let mut found = [0; PAGE];
    File::open(reopened.generation.db())
        .unwrap()
        .read_exact_at(&mut found, page_offset(65))
        .unwrap();
    assert_eq!(found, [222; PAGE]);
    assert_eq!(reopened.reset(), None);
}

// Without a cap and a backoff, a deleted stream's `404` sends HEADs back to back for the whole
// page fetch time, per absent segment.
#[test]
fn a_fill_of_a_deleted_stream_backs_off_and_gives_up() {
    let (mut server, image, offset) = source(65, 1);
    publish(&mut server, &image, offset, 1, None);
    let dir = TempDir::new("deleted-fill");
    let (root, lazy) = build(&mut server, &dir);
    let handle = handle(root, lazy, server.token(PATH).unwrap());
    // Far past the backoff of every recheck, so the cap ends the fill, not the deadline.
    handle
        .page_fetch_ms
        .store(u64::MAX / 4, std::sync::atomic::Ordering::Release);
    server.delete(PATH).unwrap();
    let (result, sent) = fill_traced(&mut server, &handle, 1, false);
    let heads = sent
        .iter()
        .filter(|r| matches!(r.method, Method::Head))
        .count();
    assert_eq!(
        heads,
        crate::open::MAX_BUILD_RECHECKS as usize + 1,
        "{sent:?}"
    );
    assert!(
        matches!(&result, Err(FetchError::Unavailable(m)) if m.contains("gave up")),
        "{result:?}"
    );
}

// Downloading and digesting the whole index per segment makes a full scan move index bytes
// quadratic in the database's size.
#[test]
fn later_segments_reuse_the_verified_index_without_a_head() {
    let (mut server, image, offset) = source(130, 1);
    publish(&mut server, &image, offset, 1, None);
    let dir = TempDir::new("index-cache");
    let (root, lazy) = build(&mut server, &dir);
    let handle = handle(root, lazy, server.token(PATH).unwrap());
    let (first, sent) = fill_traced(&mut server, &handle, 1, false);
    first.unwrap();
    assert!(sent.iter().any(|r| matches!(r.method, Method::Head)));
    assert!(
        sent.iter()
            .any(|r| matches!(r.target, Target::Snapshot { .. }))
    );
    let (second, sent) = fill_traced(&mut server, &handle, 2, false);
    second.unwrap();
    assert!(!sent.is_empty());
    assert!(
        sent.iter().all(|r| matches!(r.target, Target::Pack { .. })),
        "{sent:?}"
    );
}

fn rebound(root: Arc<Root>, m: Materialized, token: Incarnation) -> Arc<BindingHandle> {
    handle(
        root,
        Published {
            m: Box::new(m),
            highest: None,
            attach: crate::driver::Attach::Resumed,
            head: None,
        },
        token,
    )
}

fn prepare_rekey(server: &mut ModelServer, root: Arc<Root>, handle: &Arc<BindingHandle>) {
    use crate::driver::donor::Donor;
    use crate::driver::donor::Step as DonorStep;
    use crate::driver::donor::TargetGeneration;
    handle.fill.lock().unwrap().rekeying = true;
    let target = TargetGeneration {
        generation: handle.generation.clone(),
        handle: Some(Arc::clone(handle)),
        root,
    };
    let mut donor = Donor::new(
        target,
        Arc::from("http://model/v1/stream/db"),
        ClusterId::new("cluster").unwrap(),
        server.token(PATH).unwrap(),
        handle.log().unwrap().acknowledged_offset(),
    );
    let mut now = 0;
    let mut step = donor.next(now);
    for _ in 0..10000 {
        step = match step {
            DonorStep::Send(request, _) => {
                donor.answered(server.handle(PATH, &request).received(&request), now)
            }
            DonorStep::Disk(job) => donor.disk_done(job.run(), now),
            DonorStep::Wait { at_ms, .. } => {
                now = at_ms;
                donor.next(now)
            }
            DonorStep::Done(result) => {
                result.unwrap();
                return;
            }
        };
    }
    panic!("donor did not finish")
}

fn assert_pages(server: &mut ModelServer, handle: &Arc<BindingHandle>, expected: &[u8]) {
    let db = File::open(handle.generation.db()).unwrap();
    assert_eq!(db.metadata().unwrap().len(), expected.len() as u64);
    for (i, page) in expected.chunks_exact(PAGE).enumerate() {
        fill(server, handle, (i / 64) as u32, false).unwrap();
        let mut found = [0; PAGE];
        db.read_exact_at(&mut found, (i * PAGE) as u64).unwrap();
        assert_eq!(found.as_slice(), page, "page {}", i + 1);
    }
}

proptest! {
    #![proptest_config(proptest::prelude::ProptestConfig::with_cases(20))]
    #[test]
    fn sparse_replay_copies_rekeys_and_crashes_equal_the_full_generation(
        initial in 65u32..150,
        operations in proptest::collection::vec((0u8..6, 1u32..160, 1u8..240), 1..15),
    ) {
        let (mut server, image, offset) = source(initial, 7);
        let full_dir = TempDir::new("durability-full");
        let (_full_root, full) = build(&mut server, &full_dir);
        let mut full = *full.m;
        publish(&mut server, &image, offset, 1, None);
        let lazy_dir = TempDir::new("durability-lazy");
        let (root, lazy) = build(&mut server, &lazy_dir);
        let mut m = *lazy.m;
        let mut remote_position = 1;
        for (op, size, salt) in operations {
            match op {
                0..=2 => {
                    remote_position += 1;
                    let record = CommitRecord { db_pages_after: size, pages: vec![(size, super::image(size, salt))] };
                    let bytes = encode_commit(CommitId { lineage: LINEAGE, position: Position(remote_position) }, &record).unwrap();
                    let end = server.foreign_append(PATH, &bytes).unwrap();
                    let crate::codec::frame::Decoded::Frame { frame, .. } = crate::codec::frame::decode(&bytes, bytes.len() as u64).unwrap() else { panic!("whole commit"); };
                    let frames = [ForeignFrame { frame, end_offset: end }];
                    super::super::catch_up_in_place(&mut full, &frames).unwrap();
                    if op == 2 {
                        let position = m.log.append(&RecordBody::Commit { frame: bytes }).unwrap();
                        m.log.append(&RecordBody::Ack { acked: position, acked_offset: end, log_bytes: m.log.log_bytes() }).unwrap();
                        m.log.sync().unwrap();
                        let generation = m.generation.clone();
                        drop(m);
                        super::super::CRASH_AFTER_PAGES.set(Some(u64::from(salt % 3)));
                        let _interrupted = materialize(&generation);
                        super::super::CRASH_AFTER_PAGES.set(None);
                        m = materialize(&generation).unwrap();
                    } else {
                        super::super::catch_up_in_place(&mut m, &frames).unwrap();
                    }
                }
                3 => {
                    let copy = root.copy(&m.generation).unwrap();
                    drop(m);
                    let generation = copy.publish(Fate::Trash).unwrap();
                    m = materialize(&generation).unwrap();
                }
                4 => {
                    server.history_event(crate::model::HistoryEvent::NewHistory).unwrap();
                    let generation = m.generation.clone();
                    let cache = rebound(Arc::clone(&root), m, full.recovered.header.incarnation);
                    prepare_rekey(&mut server, Arc::clone(&root), &cache);
                    cache.log().unwrap().rekey(server.token(PATH).unwrap(), epoch(2), Activation([2; 16])).unwrap();
                    drop(cache);
                    m = materialize(&generation).unwrap();
                    full.log.rekey(server.token(PATH).unwrap(), epoch(2), Activation([2; 16])).unwrap();
                }
                _ => {},
            }
            let expected = fs::read(full.generation.db()).unwrap();
            let generation = m.generation.clone();
            let cache = rebound(Arc::clone(&root), m, server.token(PATH).unwrap());
            assert_pages(&mut server, &cache, &expected);
            drop(cache);
            m = materialize(&generation).unwrap();
        }
    }
}

// Restoring a backup can keep the same acknowledged byte history while making an older
// snapshot (or no snapshot) latest. The donor reconstructs A, not that older snapshot's image.
#[test]
fn a_restore_below_the_base_or_before_the_first_snapshot_requires_a_donor() {
    for older_snapshot in [false, true] {
        for skip_donor in [false, true] {
            let (mut server, image, offset) = source(130, 4);
            if older_snapshot {
                publish(&mut server, &image, offset, 1, None);
            }
            let changed = encode_commit(
                CommitId {
                    lineage: LINEAGE,
                    position: Position(2),
                },
                &CommitRecord {
                    db_pages_after: 130,
                    pages: vec![(65, Box::new([222; PAGE]))],
                },
            )
            .unwrap();
            let end = server.foreign_append(PATH, &changed).unwrap();
            let checkpoint = server.checkpoint();
            let mut current = image.clone();
            current[64 * PAGE..65 * PAGE].fill(222);
            publish(
                &mut server,
                &current,
                end,
                2,
                older_snapshot.then_some(offset),
            );
            let dir = TempDir::new("restore-donor");
            let (root, published) = build(&mut server, &dir);
            let generation = published.m.generation.clone();
            let old_token = server.token(PATH).unwrap();
            let cache = handle(Arc::clone(&root), published, old_token);
            server
                .history_event(crate::model::HistoryEvent::Restore(checkpoint))
                .unwrap();
            if !skip_donor {
                prepare_rekey(&mut server, Arc::clone(&root), &cache);
            }
            cache
                .log()
                .unwrap()
                .rekey(server.token(PATH).unwrap(), epoch(2), Activation([2; 16]))
                .unwrap();
            drop(cache);
            let m = materialize(&generation).unwrap();
            let cache = rebound(Arc::clone(&root), m, server.token(PATH).unwrap());
            if skip_donor {
                // The original base is absent from the restored history, and the older latest
                // does not qualify. The page oracle cannot obtain the correct page at A.
                assert!(matches!(
                    fill(&mut server, &cache, 1, false),
                    Err(FetchError::Stale)
                ));
            } else {
                assert_eq!(cache.fill.lock().unwrap().absent_pages(), 0);
                assert!(
                    cache
                        .fill
                        .lock()
                        .unwrap()
                        .map
                        .as_ref()
                        .unwrap()
                        .reference
                        .is_none()
                );
                let mut marked = current.clone();
                marked[..16].copy_from_slice(&crate::codec::marker::mark(LINEAGE));
                assert_pages(&mut server, &cache, &marked);
            }
        }
    }
}

// A BASE that encoded the map before a re-key's donor wrote its own cannot rename that older
// encoding over the donor's: both hold the map writer lock from encoding through rename, so the
// donor's write waits for the BASE's and lands last.
#[test]
fn a_base_encoding_never_lands_over_a_donors_newer_map() {
    use crate::driver::disk::DiskJob;
    use crate::driver::donor::Donor;
    use crate::driver::donor::Step as DonorStep;
    use crate::driver::donor::TargetGeneration;

    let (mut server, image, _offset) = source(130, 4);
    let changed = encode_commit(
        CommitId {
            lineage: LINEAGE,
            position: Position(2),
        },
        &CommitRecord {
            db_pages_after: 130,
            pages: vec![(65, Box::new([222; PAGE]))],
        },
    )
    .unwrap();
    let end = server.foreign_append(PATH, &changed).unwrap();
    let checkpoint = server.checkpoint();
    let mut current = image.clone();
    current[64 * PAGE..65 * PAGE].fill(222);
    publish(&mut server, &current, end, 2, None);
    let dir = TempDir::new("base-vs-donor");
    let (root, published) = build(&mut server, &dir);
    let handle = handle(Arc::clone(&root), published, server.token(PATH).unwrap());
    server
        .history_event(crate::model::HistoryEvent::Restore(checkpoint))
        .unwrap();
    handle.fill.lock().unwrap().rekeying = true;
    let mut donor = Donor::new(
        TargetGeneration {
            generation: handle.generation.clone(),
            handle: Some(Arc::clone(&handle)),
            root,
        },
        Arc::from("http://model/v1/stream/db"),
        ClusterId::new("cluster").unwrap(),
        server.token(PATH).unwrap(),
        handle.log().unwrap().acknowledged_offset(),
    );
    let map_path = crate::lazy::map_path(&handle.generation.db());
    let mut interleaved = false;
    let mut now = 0;
    let mut step = donor.next(now);
    for _ in 0..10000 {
        step = match step {
            DonorStep::Send(request, _) => {
                donor.answered(server.handle(PATH, &request).received(&request), now)
            }
            DonorStep::Disk(job @ DiskJob::DonorFinish(_)) => {
                // The BASE, as `persist_map` runs it: the writer lock, then the encoding of the
                // map as it stands, the old reference with absent pages.
                let writer = handle.map_writer.lock().unwrap();
                let stale = handle
                    .fill
                    .lock()
                    .unwrap()
                    .checkpointed_encoding(Position(0))
                    .unwrap()
                    .unwrap();
                let (send, recv) = std::sync::mpsc::channel();
                let worker = std::thread::spawn(move || {
                    let done = job.run();
                    let _sent = send.send(());
                    done
                });
                assert!(
                    recv.recv_timeout(std::time::Duration::from_millis(300))
                        .is_err(),
                    "the donor's map write waits for the BASE's"
                );
                crate::codec::page_map::PageMap::write_encoded(&stale, &map_path).unwrap();
                drop(writer);
                interleaved = true;
                donor.disk_done(worker.join().unwrap(), now)
            }
            DonorStep::Disk(job) => donor.disk_done(job.run(), now),
            DonorStep::Wait { at_ms, .. } => {
                now = at_ms;
                donor.next(now)
            }
            DonorStep::Done(result) => {
                result.unwrap();
                break;
            }
        };
    }
    assert!(interleaved, "the donor finished through its disk job");
    let on_disk = crate::lazy::load_map(&handle.generation.db(), LINEAGE)
        .unwrap()
        .unwrap();
    assert!(
        on_disk.reference.is_none(),
        "the donor's map is the last one"
    );
    assert!((1..=on_disk.fetch_limit).all(|p| on_disk.is_present(p)));
}

#[test]
fn ignoring_size_changes_in_last_written_breaks_segment_reuse() {
    for ignore_size in [false, true] {
        let (mut server, image, offset) = source(130, 3);
        publish(&mut server, &image, offset, 1, None);
        let dir = TempDir::new("size-negative-control");
        let (root, lazy) = build(&mut server, &dir);
        let mut map = crate::lazy::load_map(&lazy.m.generation.db(), LINEAGE)
            .unwrap()
            .unwrap();
        map.record(64, [], Position(10));
        map.record(130, [], Position(11));
        if ignore_size {
            map.last_written.fill(Position(0));
        }
        lazy.m.db.set_len(64 * PAGE as u64).unwrap();
        lazy.m.db.set_len(130 * PAGE as u64).unwrap();
        lazy.m.db.sync_all().unwrap();
        map.write_atomic(&crate::lazy::map_path(&lazy.m.generation.db()))
            .unwrap();
        let cache = handle(root, lazy, server.token(PATH).unwrap());
        fill(&mut server, &cache, 1, false).unwrap();
        let current = fs::read(cache.generation.db()).unwrap();
        assert!(current[64 * PAGE..].iter().all(|b| *b == 0));
        // The UPM1 dirty-set contract consumed by PR 12: any segment eligible for reuse
        // must equal its reference's segment. This isolates last_written from presence.
        let map = cache.fill.lock().unwrap();
        let map = map.map.as_ref().unwrap();
        let reference_position = map.reference.unwrap().position;
        let mut reference = image.clone();
        reference[..16].copy_from_slice(&crate::codec::marker::mark(LINEAGE));
        let clean_segments_equal =
            map.last_written
                .iter()
                .enumerate()
                .all(|(segment, position)| {
                    let start = segment * 64 * PAGE;
                    let end = (start + 64 * PAGE).min(current.len());
                    *position > reference_position || reference[start..end] == current[start..end]
                });
        assert_eq!(clean_segments_equal, !ignore_size);
    }
}

#[test]
fn copying_the_db_before_the_map_fails_the_page_oracle() {
    for reversed in [false, true] {
        let (mut server, source, offset) = source(130, 2);
        publish(&mut server, &source, offset, 1, None);
        let dir = TempDir::new("copy-map-order");
        let (root, lazy) = build(&mut server, &dir);
        let generation = lazy.m.generation.clone();
        let original = generation.clone();
        let image = source.clone();
        crate::generation::COPY_DB_FIRST.set(reversed);
        crate::generation::COPY_INTERLEAVE.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                let db = File::options()
                    .read(true)
                    .write(true)
                    .open(original.db())
                    .unwrap();
                let mut map = crate::lazy::load_map(&original.db(), original.lineage)
                    .unwrap()
                    .unwrap();
                crate::lazy::install(&mut map, &db, 1, &image[64 * PAGE..128 * PAGE]).unwrap();
                map.write_atomic(&crate::lazy::map_path(&original.db()))
                    .unwrap();
            }))
        });
        let copy = root.copy(&generation).unwrap();
        crate::generation::COPY_DB_FIRST.set(false);
        drop(lazy);
        let copy = copy.publish(Fate::Trash).unwrap();
        let cache = rebound(
            root,
            materialize(&copy).unwrap(),
            server.token(PATH).unwrap(),
        );
        fill(&mut server, &cache, 1, false).unwrap();
        let found = fs::read(cache.generation.db()).unwrap();
        assert_eq!(
            found[64 * PAGE..128 * PAGE] == source[64 * PAGE..128 * PAGE],
            !reversed
        );
    }
}

/// Entry point of the SIGKILL subprocess matrix below. With no fixture it is a no-op test.
#[test]
fn sparse_crash_child() {
    let Some(dir) = std::env::var_os("URSULA_TEST_SPARSE_CRASH_DIR") else {
        return;
    };
    let name = canonical_path("http://model/v1/stream/db").unwrap();
    let root = Root::lock(std::path::Path::new(&dir), &name).unwrap();
    let generation = root.current().unwrap().unwrap();
    let m = materialize(&generation).unwrap();
    match std::env::var("URSULA_VFS_ABORT_AT").unwrap().as_str() {
        "fill_written" | "fill_synced" => {
            let source = fs::read(std::path::Path::new(&dir).join("source.image")).unwrap();
            let mut map = crate::lazy::load_map(&generation.db(), LINEAGE)
                .unwrap()
                .unwrap();
            crate::lazy::install(&mut map, &m.db, 1, &source[64 * PAGE..128 * PAGE]).unwrap();
        }
        "copy_map" => {
            let _copy = root.copy(&generation).unwrap();
        }
        "map_renamed" => {} // materialize above must already have killed this process.
        _ => panic!("unknown crash step"),
    }
    panic!("crash step was not reached")
}

#[test]
fn sparse_sigkill_crash_matrix_recovers_the_same_pages_as_a_full_build() {
    use std::os::unix::process::ExitStatusExt;
    use std::process::Command;
    for step in ["fill_written", "fill_synced", "map_renamed", "copy_map"] {
        let (mut server, source, offset) = source(130, 5);
        let full_dir = TempDir::new("sparse-crash-full");
        let (_full_root, full) = build(&mut server, &full_dir);
        let mut full = *full.m;
        publish(&mut server, &source, offset, 1, None);
        let dir = TempDir::new("sparse-crash-lazy");
        let (root, lazy) = build(&mut server, &dir);
        let mut m = *lazy.m;
        if step == "map_renamed" {
            let mut frames = Vec::new();
            for (position, size) in [(2, 64), (3, 130)] {
                let bytes = encode_commit(
                    CommitId {
                        lineage: LINEAGE,
                        position: Position(position),
                    },
                    &CommitRecord {
                        db_pages_after: size,
                        pages: Vec::new(),
                    },
                )
                .unwrap();
                let end = server.foreign_append(PATH, &bytes).unwrap();
                let crate::codec::frame::Decoded::Frame { frame, .. } =
                    crate::codec::frame::decode(&bytes, bytes.len() as u64).unwrap()
                else {
                    panic!("whole frame");
                };
                frames.push(ForeignFrame {
                    frame,
                    end_offset: end,
                });
                let position = m.log.append(&RecordBody::Commit { frame: bytes }).unwrap();
                m.log
                    .append(&RecordBody::Ack {
                        acked: position,
                        acked_offset: end,
                        log_bytes: 0,
                    })
                    .unwrap();
            }
            m.log.sync().unwrap();
            super::super::catch_up_in_place(&mut full, &frames).unwrap();
        }
        let generation = m.generation.clone();
        fs::write(dir.path().join("source.image"), &source).unwrap();
        drop(m);
        drop(root);
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "materialize::tests::lazy::sparse_crash_child",
                "--nocapture",
            ])
            .env("URSULA_TEST_SPARSE_CRASH_DIR", dir.path())
            .env("URSULA_VFS_ABORT_AT", step)
            .output()
            .unwrap();
        assert_eq!(
            output.status.signal(),
            Some(libc::SIGKILL),
            "{step}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let root = Arc::new(
            Root::lock(
                dir.path(),
                &canonical_path("http://model/v1/stream/db").unwrap(),
            )
            .unwrap(),
        );
        let current = root.current().unwrap().unwrap();
        assert_eq!(current.id, generation.id);
        let cache = rebound(
            root,
            materialize(&current).unwrap(),
            server.token(PATH).unwrap(),
        );
        assert_pages(
            &mut server,
            &cache,
            &fs::read(full.generation.db()).unwrap(),
        );
    }
}

#[test]
fn a_checkpoint_preserves_the_low_water_of_coalesced_size_changes() {
    let mut cache = crate::lazy::Cache::default();
    let mut map = crate::codec::page_map::tests::sample(130, true);
    map.present.fill(0);
    map.set_present(1);
    cache.map = Some(map);
    cache.note_size(64, Position(10));
    cache.note_size(130, Position(11));
    cache.checkpointed(Position(11));
    let map = cache.map.unwrap();
    assert_eq!(map.fetch_limit, 64);
    assert!((65..=130).all(|p| map.is_present(p)));
    assert_eq!(map.last_written[1], Position(11));
}

#[test]
fn tail_pages_stay_present_after_catch_up_or_materialize_and_restart() {
    use crate::driver::disk::DiskDone;
    use crate::driver::disk::DiskJob;

    for replay_from_log in [false, true] {
        let (mut server, original, offset) = source(130, 6);
        publish(&mut server, &original, offset, 1, None);
        let dir = TempDir::new("tail-presence-restart");
        let (root, lazy) = build(&mut server, &dir);
        let mut m = lazy.m;
        let generation = m.generation.clone();
        let initial = crate::lazy::load_map(&generation.db(), LINEAGE)
            .unwrap()
            .unwrap();
        assert!(!initial.is_present(65));
        assert!(!initial.is_present(66));

        let tail = Box::new([233; PAGE]);
        let bytes = encode_commit(
            CommitId {
                lineage: LINEAGE,
                position: Position(2),
            },
            &CommitRecord {
                db_pages_after: 130,
                pages: vec![(65, tail.clone())],
            },
        )
        .unwrap();
        let end = server.foreign_append(PATH, &bytes).unwrap();
        if replay_from_log {
            let position = m.log.append(&RecordBody::Commit { frame: bytes }).unwrap();
            m.log
                .append(&RecordBody::Ack {
                    acked: position,
                    acked_offset: end,
                    log_bytes: 0,
                })
                .unwrap();
            m.log.sync().unwrap();
            drop(m);
            m = Box::new(materialize(&generation).unwrap());
        } else {
            let crate::codec::frame::Decoded::Frame { frame, .. } =
                crate::codec::frame::decode(&bytes, bytes.len() as u64).unwrap()
            else {
                panic!("whole tail commit");
            };
            let done = DiskJob::CatchUp {
                m,
                frames: vec![ForeignFrame {
                    frame,
                    end_offset: end,
                }],
                root: Arc::clone(&root),
            }
            .run();
            let DiskDone::CaughtUp {
                m: applied,
                outcome,
            } = done
            else {
                panic!("catch-up completion");
            };
            outcome.unwrap();
            m = applied;
        }
        // Inspect the durable map, not the in-memory binding cache, before restarting.
        let persisted = crate::lazy::load_map(&generation.db(), LINEAGE)
            .unwrap()
            .unwrap();
        assert!(persisted.is_present(65));
        assert!(
            !persisted.is_present(66),
            "an adjacent hole must still require a real fill"
        );
        drop(m);
        drop(root);

        let root = Arc::new(
            Root::lock(
                dir.path(),
                &canonical_path("http://model/v1/stream/db").unwrap(),
            )
            .unwrap(),
        );
        let restarted = materialize(&root.current().unwrap().unwrap()).unwrap();
        let cache = rebound(root, restarted, server.token(PATH).unwrap());
        fill(&mut server, &cache, 1, false).unwrap();
        let found = fs::read(cache.generation.db()).unwrap();
        assert_eq!(&found[64 * PAGE..65 * PAGE], tail.as_slice());
        assert_eq!(
            &found[65 * PAGE..66 * PAGE],
            &original[65 * PAGE..66 * PAGE]
        );
        assert!(
            cache
                .fill
                .lock()
                .unwrap()
                .map
                .as_ref()
                .unwrap()
                .is_present(66)
        );
    }
}
