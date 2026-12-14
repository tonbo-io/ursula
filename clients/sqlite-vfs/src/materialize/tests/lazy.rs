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
use crate::codec::marker;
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

pub(crate) const PATH: &str = "/v1/stream/db";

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
        deadline_ms: None,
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
    handle_role(root, published, token, Role::Reader)
}

fn handle_role(
    root: Arc<Root>,
    published: Published,
    token: Incarnation,
    role: Role,
) -> Arc<BindingHandle> {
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
            head_snapshot: None,
            dir,
            role,
            closed: false,
        },
        root,
    ))
}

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

/// [`fill_traced`] with `event` on the server once the fill's first request was answered: a
/// history event while the fill is in flight. After the event, `head` may answer a HEAD in the
/// server's place. Its result and the number of HEADs it sent after the event.
fn fill_across(
    server: &mut ModelServer,
    handle: &Arc<BindingHandle>,
    segment: u32,
    event: crate::model::HistoryEvent,
    mut head: impl FnMut(&Request) -> Option<crate::wire::Exchange>,
) -> (Result<(), FetchError>, usize) {
    let mut fill = Fill::new(
        Arc::clone(handle),
        Arc::from("http://model/v1/stream/db"),
        segment,
        0,
    )
    .unwrap();
    let mut event = Some(event);
    let mut heads = 0;
    let mut now = 0;
    let mut step = fill.next();
    for _ in 0..10000 {
        step = match step {
            Step::Send(request, _) => {
                let answer = if event.is_none() && request.method == Method::Head {
                    heads += 1;
                    head(&request)
                } else {
                    None
                }
                .unwrap_or_else(|| server.handle(PATH, &request).received(&request));
                if let Some(event) = event.take() {
                    server.history_event(event).unwrap();
                }
                fill.answered(answer, now)
            }
            Step::Disk(job) => fill.disk_done(job.run(), now),
            Step::Done(result) => return (result, heads),
            Step::Wait { at_ms, jitter_ms } => {
                now = at_ms.saturating_add(jitter_ms).max(now + 1);
                fill.next()
            }
        }
    }
    panic!("the fill did not finish")
}

fn source(pages: u32, salt: u8) -> (ModelServer, Vec<u8>, Offset) {
    let mut server = ModelServer::new(ClusterId::new("cluster").unwrap(), 1);
    server.set_limits(crate::model::Limits {
        max_request_bytes: 4096,
        max_snapshot_bytes: Some(ursula_headers::MAX_SNAPSHOT_BYTES),
        ..server.limits()
    });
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
    // The tick at the deadline answers both readers: a fill it never woke would leave them waiting.
    assert!(matches!(
        recv.try_recv().expect("answered by the tick"),
        Err(FetchError::Unavailable(_))
    ));
    assert!(matches!(
        recv2.try_recv().expect("answered by the tick"),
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

#[test]
fn background_fill_matches_the_full_image_and_obeys_its_byte_budget() {
    use crate::driver::BindingId;
    use crate::driver::Io;
    use crate::driver::core::Core;

    let (mut server, image, offset) = source(258, 7);
    publish(&mut server, &image, offset, 1, None);
    let dir = TempDir::new("background-fill");
    let (root, lazy) = build(&mut server, &dir);
    let handle = handle(root, lazy, server.token(PATH).unwrap());
    let mut core = Core::new([1; 32]);
    let rate = 4096;
    let mut now = 0;
    let mut bytes = 0u64;
    let mut ios = core.start_fill(
        BindingId(1),
        Arc::clone(&handle),
        Arc::from("http://model/v1/stream/db"),
        rate,
        now,
    );
    let mut first_segments = Vec::new();
    let mut heads = 0;
    let mut indexes = 0;
    let mut index_bytes = 0;
    let mut index_total = None;
    for _ in 0..10000 {
        if let Some(io) = ios.pop() {
            let next = match io {
                Io::Http(io) => {
                    heads += usize::from(io.request.method == Method::Head);
                    indexes += usize::from(
                        matches!(io.request.target, Target::Snapshot { .. })
                            && matches!(
                                io.request.range,
                                Some(ursula_headers::ByteRange::Bounded { first: 0, .. })
                            ),
                    );
                    if matches!(io.request.target, Target::Pack { .. }) {
                        bytes += io.request.answer_bytes;
                    }
                    assert!(
                        u128::from(bytes) * 1000 <= u128::from(now) * u128::from(rate),
                        "ranges are paced before dispatch"
                    );
                    let answer = server.handle(PATH, &io.request);
                    if matches!(io.request.target, Target::Snapshot { .. }) {
                        index_bytes += answer.body.len() as u64;
                        if let Ok(crate::wire::Typed::SnapshotRead {
                            range: Some(span), ..
                        }) = answer.parse(&io.request).typed
                        {
                            index_total = Some(span.total());
                        }
                    }
                    core.completed(io.id, answer.received(&io.request), now)
                }
                Io::Disk(io) => {
                    let before = handle.fill.lock().unwrap().absent_pages();
                    let next = core.disk_done(io.id, io.job.run(), now);
                    let after = handle.fill.lock().unwrap().absent_pages();
                    first_segments.push(before - after);
                    next
                }
            };
            ios.extend(next);
            assert!(ios.len() <= 3, "at most three background operations");
        } else if handle.fill.lock().unwrap().absent_pages() == 0 {
            break;
        } else {
            now = core.next_deadline().expect("background work has a wake-up");
            ios.extend(core.tick(now));
        }
    }
    assert_eq!(handle.fill.lock().unwrap().absent_pages(), 0);
    assert_eq!(heads, 1, "one bootstrap HEAD for N background segments");
    assert_eq!(
        indexes, 1,
        "later background segments reuse the verified index"
    );
    assert_eq!(
        Some(index_bytes),
        index_total,
        "the prefix plus rest is one index download"
    );
    assert_eq!(first_segments.iter().sum::<u32>(), 258 - 64);
    let mut expected = image;
    marker::stamp(&mut expected, LINEAGE).unwrap();
    assert_eq!(fs::read(handle.generation.db()).unwrap(), expected);
}

/// Reads `segment` through the core as a statement does, every request answered at once, and
/// counts its pack reads.
fn demand(
    core: &mut crate::driver::core::Core,
    server: &mut ModelServer,
    handle: &Arc<BindingHandle>,
    segment: u32,
) -> usize {
    use crate::driver::Io;

    let (send, recv) = std::sync::mpsc::channel();
    let mut ios = core.fetch_page(
        crate::driver::BindingId(1),
        Arc::clone(handle),
        Arc::from("http://model/v1/stream/db"),
        segment,
        send,
        0,
    );
    let mut packs = 0;
    while let Some(io) = ios.pop() {
        ios.extend(match io {
            Io::Http(io) => {
                packs += usize::from(matches!(io.request.target, Target::Pack { .. }));
                let answer = server.handle(PATH, &io.request).received(&io.request);
                core.completed(io.id, answer, 0)
            }
            Io::Disk(io) => core.disk_done(io.id, io.job.run(), 0),
        });
    }
    assert_eq!(recv.recv().unwrap(), Ok(()));
    packs
}

/// CLD-2503: at one segment a round trip, a 900 MiB database took two minutes.
#[test]
fn reads_in_order_fetch_growing_runs_and_a_lone_read_fetches_one_segment() {
    let segments = 33;
    let (mut server, image, offset) = source(segments * 64, 1);
    publish(&mut server, &image, offset, 1, None);
    server.set_limits(crate::model::Limits {
        max_request_bytes: 32 << 20,
        ..server.limits()
    });
    let dir = TempDir::new("fill-runs");
    let (root, lazy) = build(&mut server, &dir);
    let handle = handle(root, lazy, server.token(PATH).unwrap());
    let mut core = crate::driver::core::Core::new([1; 32]);
    let absent = || handle.fill.lock().unwrap().absent_pages();

    let before = absent();
    assert_eq!(demand(&mut core, &mut server, &handle, 30), 1);
    assert_eq!(before - absent(), 64, "a lone read takes its segment only");

    let mut packs = 0;
    for segment in 0..segments {
        let off = u64::from(segment) * 64 * PAGE as u64;
        let lacks = !handle
            .fill
            .lock()
            .unwrap()
            .segments(off, 1)
            .unwrap()
            .is_empty();
        if lacks {
            packs += demand(&mut core, &mut server, &handle, segment);
        }
    }
    assert!(packs <= 7, "{packs} pack reads for {segments} segments");
    assert_eq!(absent(), 0);
    let mut expected = image;
    marker::stamp(&mut expected, LINEAGE).unwrap();
    assert_eq!(fs::read(handle.generation.db()).unwrap(), expected);
}

#[test]
fn a_background_fill_yields_between_requests_to_a_demand_read() {
    use crate::driver::BindingId;
    use crate::driver::Io;
    use crate::driver::core::Core;

    let (mut server, image, offset) = source(258, 7);
    publish(&mut server, &image, offset, 1, None);
    let dir = TempDir::new("fill-priority");
    let (root, lazy) = build(&mut server, &dir);
    let handle = handle(root, lazy, server.token(PATH).unwrap());
    let mut core = Core::new([1; 32]);
    let background = core.start_fill(
        BindingId(1),
        Arc::clone(&handle),
        Arc::from("http://model/v1/stream/db"),
        4096,
        0,
    );
    assert_eq!(background.len(), 1);
    let (send, recv) = std::sync::mpsc::channel();
    let mut demand = core.fetch_page(
        BindingId(1),
        Arc::clone(&handle),
        Arc::from("http://model/v1/stream/db"),
        4,
        send,
        0,
    );
    for io in background {
        let Io::Http(io) = io else {
            panic!("head");
        };
        assert!(
            core.completed(
                io.id,
                server.handle(PATH, &io.request).received(&io.request),
                0
            )
            .is_empty(),
            "background cannot continue while a read waits"
        );
    }
    while let Some(io) = demand.pop() {
        demand.extend(match io {
            Io::Http(io) => core.completed(
                io.id,
                server.handle(PATH, &io.request).received(&io.request),
                0,
            ),
            Io::Disk(io) => core.disk_done(io.id, io.job.run(), 0),
        });
    }
    assert_eq!(recv.recv().unwrap(), Ok(()));
    // Once the demand is served, the parked background work has an immediate wake-up.
    assert_eq!(core.next_deadline(), Some(0));
    assert!(
        core.tick(0).iter().all(
            |io| matches!(io, Io::Http(http) if !matches!(http.request.target, Target::Pack { .. }))
        ),
        "only pack reads wait on their byte reservation"
    );
}

/// A reader whose link carries the largest runs, over a server without a small request limit.
fn fast_reader(server: &mut ModelServer, dir: &TempDir) -> Arc<BindingHandle> {
    server.set_limits(crate::model::Limits {
        max_request_bytes: 32 << 20,
        ..server.limits()
    });
    let (root, lazy) = build(server, dir);
    let handle = handle(root, lazy, server.token(PATH).unwrap());
    for _ in 0..5 {
        handle
            .fill
            .lock()
            .unwrap()
            .reads
            .read(crate::lazy::RUN_SEGMENTS, 0);
    }
    handle
}

/// Two connections of one database read at once. The second read falls into a background run that
/// waits for the first: it must not wait for itself until its deadline.
#[test]
fn a_read_inside_a_parked_background_run_starts_it_again() {
    use crate::driver::BindingId;
    use crate::driver::Io;
    use crate::driver::core::Core;

    let (mut server, image, offset) = source(33 * 64, 3);
    publish(&mut server, &image, offset, 1, None);
    let dir = TempDir::new("read-parked-run");
    let handle = fast_reader(&mut server, &dir);
    let url: Arc<str> = Arc::from("http://model/v1/stream/db");
    let mut core = Core::new([1; 32]);
    let background = core.start_fill(
        BindingId(1),
        Arc::clone(&handle),
        Arc::clone(&url),
        1 << 30,
        0,
    );
    let read = |core: &mut Core, segment| {
        let (send, recv) = std::sync::mpsc::channel();
        let ios = core.fetch_page(
            BindingId(1),
            Arc::clone(&handle),
            Arc::clone(&url),
            segment,
            send,
            0,
        );
        (ios, recv)
    };
    let (mut ios, first) = read(&mut core, 30);
    for io in background {
        let Io::Http(io) = io else {
            panic!("the bootstrap HEAD");
        };
        let answer = server.handle(PATH, &io.request).received(&io.request);
        assert!(core.completed(io.id, answer, 0).is_empty(), "it parks");
    }

    let (none, second) = read(&mut core, 5);
    assert!(none.is_empty(), "the read joins the run");
    assert_eq!(core.next_deadline(), Some(0), "the run wakes for it");
    ios.extend(core.tick(0));
    while let Some(io) = ios.pop() {
        ios.extend(match io {
            Io::Http(io) => {
                let answer = server.handle(PATH, &io.request).received(&io.request);
                core.completed(io.id, answer, 0)
            }
            Io::Disk(io) => core.disk_done(io.id, io.job.run(), 0),
        });
    }
    assert_eq!(second.try_recv(), Ok(Ok(())));
    assert_eq!(first.try_recv(), Ok(Ok(())));
}

/// Some middleboxes cut a large answer off. The same fill goes on with smaller ranges.
#[test]
fn a_run_whose_large_answers_are_lost_comes_in_smaller_ranges() {
    use crate::driver::BindingId;
    use crate::driver::Io;
    use crate::driver::core::Core;

    let (mut server, image, offset) = source(33 * 64, 5);
    publish(&mut server, &image, offset, 1, None);
    let dir = TempDir::new("fill-cut-answers");
    let handle = fast_reader(&mut server, &dir);
    let mut core = Core::new([1; 32]);
    let mut now = 0;
    let mut ios = core.start_fill(
        BindingId(1),
        Arc::clone(&handle),
        Arc::from("http://model/v1/stream/db"),
        1 << 30,
        now,
    );
    let mut largest = 0;
    for _ in 0..10_000 {
        let Some(io) = ios.pop() else {
            if handle.fill.lock().unwrap().absent_pages() == 0 {
                break;
            }
            now = core.next_deadline().expect("a wake-up").max(now);
            ios.extend(core.tick(now));
            continue;
        };
        ios.extend(match io {
            Io::Http(io) => {
                let pack = matches!(io.request.target, Target::Pack { .. });
                if pack {
                    largest = largest.max(io.request.answer_bytes);
                }
                let answer = if pack && io.request.answer_bytes > largest / 3 {
                    crate::wire::Exchange::NoAnswer(crate::wire::NoAnswer::Lost {
                        reason: "cut off".into(),
                    })
                } else {
                    server.handle(PATH, &io.request).received(&io.request)
                };
                core.completed(io.id, answer, now)
            }
            Io::Disk(io) => core.disk_done(io.id, io.job.run(), now),
        });
    }
    let cache = handle.fill.lock().unwrap();
    assert_eq!(cache.absent_pages(), 0);
    assert_eq!(cache.errors, 0, "no fill failed");
    drop(cache);
    let mut expected = image;
    marker::stamp(&mut expected, LINEAGE).unwrap();
    assert_eq!(fs::read(handle.generation.db()).unwrap(), expected);
}

/// A link that became slow cannot bring a long run in time: the read that waits for it asks for
/// its own segment while there is time. The request it left counts until its answer ends, and the
/// rest of the run still arrives.
#[test]
fn a_read_leaves_a_run_too_long_for_its_link_and_reads_its_own_segment() {
    use crate::driver::BindingId;
    use crate::driver::Io;
    use crate::driver::core::Core;

    let (mut server, image, offset) = source(33 * 64, 6);
    publish(&mut server, &image, offset, 1, None);
    let dir = TempDir::new("read-leaves-run");
    let handle = fast_reader(&mut server, &dir);
    let url: Arc<str> = Arc::from("http://model/v1/stream/db");
    let mut core = Core::new([1; 32]);
    let spare = core.spare_segments();
    let mut ios = core.start_fill(
        BindingId(1),
        Arc::clone(&handle),
        Arc::clone(&url),
        1 << 30,
        0,
    );
    let mut now = 0;
    let mut left = None;
    let mut read = None;
    for _ in 0..10_000 {
        let Some(io) = ios.pop() else {
            if handle.fill.lock().unwrap().absent_pages() == 0 {
                break;
            }
            now = core.next_deadline().expect("a wake-up").max(now);
            ios.extend(core.tick(now));
            continue;
        };
        ios.extend(match io {
            Io::Http(io) if left.is_none() && matches!(io.request.target, Target::Pack { .. }) => {
                left = Some(io);
                let (send, recv) = std::sync::mpsc::channel();
                read = Some((now, recv));
                core.fetch_page(
                    BindingId(1),
                    Arc::clone(&handle),
                    Arc::clone(&url),
                    3,
                    send,
                    now,
                )
            }
            Io::Http(io) => {
                let answer = server.handle(PATH, &io.request).received(&io.request);
                core.completed(io.id, answer, now)
            }
            Io::Disk(io) => {
                let ios = core.disk_done(io.id, io.job.run(), now);
                if let Some((since, recv)) = &read
                    && let Ok(result) = recv.try_recv()
                {
                    assert_eq!(result, Ok(()));
                    assert_eq!(now - since, crate::lazy::DEFAULT_PAGE_FETCH_MS / 2);
                    read = None;
                }
                ios
            }
        });
    }
    assert!(read.is_none(), "the read was answered");
    assert_eq!(handle.fill.lock().unwrap().absent_pages(), 0);
    let left = left.unwrap();
    assert_eq!(
        core.spare_segments(),
        spare - (crate::lazy::RUN_SEGMENTS - 1)
    );
    let answer = server.handle(PATH, &left.request).received(&left.request);
    assert!(core.completed(left.id, answer, now).is_empty());
    assert_eq!(core.spare_segments(), spare);
}

/// A process may open many databases at once: what their runs hold is bounded for all of them
/// together, and each of them still fills.
#[test]
fn the_runs_of_all_databases_share_one_bound() {
    use crate::driver::BindingId;
    use crate::driver::Io;
    use crate::driver::core::Core;

    const DATABASES: u64 = 6;
    let (mut server, image, offset) = source(40 * 64, 9);
    publish(&mut server, &image, offset, 1, None);
    let mut core = Core::new([1; 32]);
    let mut ios = Vec::new();
    let mut opened = Vec::new();
    for id in 1..=DATABASES {
        let dir = TempDir::new(&format!("fill-bound-{id}"));
        let handle = fast_reader(&mut server, &dir);
        ios.extend(core.start_fill(
            BindingId(id),
            Arc::clone(&handle),
            Arc::from(format!("http://model/v1/stream/db-{id}")),
            1 << 30,
            0,
        ));
        opened.push((dir, handle));
    }
    // Every pack read stays out.
    let mut held = Vec::new();
    for now in 0..200 {
        while let Some(io) = ios.pop() {
            let Io::Http(io) = io else {
                panic!("no pack was answered");
            };
            if matches!(io.request.target, Target::Pack { .. }) {
                held.push(io);
            } else {
                let answer = server.handle(PATH, &io.request).received(&io.request);
                ios.extend(core.completed(io.id, answer, now));
            }
        }
        ios.extend(core.tick(now));
    }
    let (_, handle) = opened.first().unwrap();
    let cache = handle.fill.lock().unwrap();
    let segment = cache.index.as_ref().unwrap().index.segments.iter();
    let segment = segment.map(|s| u64::from(s.length)).max().unwrap();
    let reading: u64 = held.iter().map(|io| io.request.answer_bytes).sum();
    assert_eq!(held.len() as u64, 3 * DATABASES, "every database fills");
    assert!(reading <= (64 + 3 * DATABASES) * segment, "{reading} bytes");
}

#[test]
fn released_pack_refusals_reach_head_and_recover_only_at_a_qualifying_offset() {
    for role in [Role::Owner, Role::Reader] {
        let (mut server, image, offset) = source(65, 1);
        publish(&mut server, &image, offset, 1, None);
        let dir = TempDir::new("released-fill");
        let (root, lazy) = build(&mut server, &dir);
        let handle = handle_role(root, lazy, server.token(PATH).unwrap(), role);
        let frame = encode_commit(
            CommitId {
                lineage: LINEAGE,
                position: Position(2),
            },
            &CommitRecord {
                db_pages_after: 65,
                pages: vec![(1, super::image(1, 2))],
            },
        )
        .unwrap();
        let end = server.foreign_append(PATH, &frame).unwrap();
        if role == Role::Owner {
            // The owner already has this identical page-one write. Its durable ACK may use
            // the new snapshot; the open-time reader has never caught up to it.
            let mut log = handle.log().unwrap();
            let acked = log.append(&RecordBody::Commit { frame }).unwrap();
            log.append(&RecordBody::Ack {
                acked,
                acked_offset: end,
                log_bytes: 0,
            })
            .unwrap();
        }
        let mut fetch = Fill::new(
            Arc::clone(&handle),
            Arc::from("http://model/v1/stream/db"),
            1,
            0,
        )
        .unwrap();
        let mut now = 0;
        let mut step = fetch.next();
        let mut released = false;
        let mut fallback = false;
        let mut result = None;
        for _ in 0..1000 {
            step = match step {
                Step::Send(request, _) => {
                    if matches!(request.target, Target::Pack { .. }) && !released {
                        publish(&mut server, &image, end, 2, Some(offset));
                        server.advance(ursula_headers::SNAPSHOT_RELEASE_GRACE_MS + 1);
                        released = true;
                        let answer = server.handle(PATH, &request);
                        assert_eq!(answer.status, 404);
                        fetch.answered(answer.received(&request), now)
                    } else {
                        if released && request.method == Method::Head {
                            fallback = true;
                        }
                        fetch.answered(server.handle(PATH, &request).received(&request), now)
                    }
                }
                Step::Disk(job) => fetch.disk_done(job.run(), now),
                Step::Done(done) => {
                    result = Some(done);
                    break;
                }
                Step::Wait { at_ms, jitter_ms } => {
                    now = at_ms.saturating_add(jitter_ms);
                    fetch.next()
                }
            };
        }
        assert!(released && fallback);
        if role == Role::Owner {
            assert_eq!(result, Some(Ok(())));
            assert_eq!(handle.fill.lock().unwrap().absent_pages(), 0);
            assert_eq!(
                &fs::read(handle.generation.db()).unwrap()[64 * PAGE..],
                &image[64 * PAGE..]
            );
        } else {
            assert_eq!(result, Some(Err(FetchError::Stale)));
            assert_eq!(handle.fill.lock().unwrap().absent_pages(), 1);
        }
    }
}

#[test]
fn a_sparse_generation_is_hydrated_before_salvage_or_kept_incomplete_on_failure() {
    // `blips`: one lost answer and one `401` mid-hydration, which the build's own retry policy
    // rides out (a fresh connection, then a token reread), so the salvage still ends plain.
    // `outage`: every salvage request is lost until the hydration's cutoff.
    // `diverged`: the first salvage HEAD adopts the new token by its exact base; then a writer
    // under that token publishes a snapshot with other bytes for page 65 and the base's packs go.
    // The read's 404 sends the HEAD again, and that snapshot, which the old token's history never
    // held, is not installed: the salvage stays incomplete.
    for (outage, blips, diverged) in [
        (false, false, false),
        (true, false, false),
        (false, true, false),
        (false, false, true),
    ] {
        let dir = TempDir::new("sparse-salvage");
        let (mut server, image, offset, root, lazy) = sparse_pending(&dir);
        let old_token = server.token(PATH).unwrap();
        server
            .history_event(crate::model::HistoryEvent::NewHistory)
            .unwrap();
        assert_ne!(server.token(PATH).unwrap(), old_token);
        let manifest = crate::open::salvage_manifest(
            &lazy.m,
            crate::salvage::Reason::HistoryChanged,
            Some(server.token(PATH).unwrap()),
        );
        assert!(!manifest.plain);
        assert_eq!(manifest.absent_pages, 1);
        let mut manifest = manifest;
        if diverged {
            // Acknowledgments past the base, beyond where the diverged snapshot lands: an offset
            // check alone would take it.
            let acknowledged = manifest.acknowledged.as_mut().unwrap();
            acknowledged.offset = Offset::from_u64(acknowledged.offset.get() + (1 << 20));
        }
        drop(lazy);
        let mut rebuilding = crate::open::new_build(NewBuild {
            root: Arc::clone(&root),
            name: canonical_path("http://model/v1/stream/db").unwrap(),
            lineage: Lineage([5; 16]),
            cluster_id: ClusterId::new("cluster").unwrap(),
            incarnation: server.token(PATH).unwrap(),
            first: Position(100),
            claim: None,
            end: offset,
            fate: Fate::Salvage(manifest),
            deadline_ms: Some(60_000),
        })
        .unwrap();
        let mut now = 0;
        let mut step = rebuilding.next();
        let mut salvage_requests = 0;
        let mut flags = Vec::new();
        let mut published = false;
        let mut heads = 0;
        let mut released = false;
        for _ in 0..1000 {
            step = match step {
                BuildStep::Send { request, attempt } => {
                    // As both drivers do: the first salvage request starts the cutoff.
                    rebuilding.sending(now);
                    if request.method == Method::Head {
                        heads += 1;
                    } else if diverged && heads > 1 && !released {
                        release_under(&mut server, &image, offset);
                        released = true;
                    }
                    if heads > 1 {
                        salvage_requests += 1;
                        flags.push((attempt.fresh_connection, attempt.refresh_token));
                        if outage || (blips && salvage_requests == 2) {
                            rebuilding.answered(
                                crate::wire::Exchange::NoAnswer(crate::wire::NoAnswer::Lost {
                                    reason: "outage during salvage".into(),
                                }),
                                now,
                            )
                        } else if blips && salvage_requests == 4 {
                            rebuilding
                                .answered(crate::wire::RawAnswer::new(401).received(&request), now)
                        } else {
                            rebuilding
                                .answered(server.handle(PATH, &request).received(&request), now)
                        }
                    } else {
                        rebuilding.answered(server.handle(PATH, &request).received(&request), now)
                    }
                }
                BuildStep::Timer { at_ms, jitter_ms } => {
                    now = now.max(at_ms + jitter_ms);
                    rebuilding.next()
                }
                BuildStep::Download { chunk, bytes } => {
                    rebuilding.download(chunk, &bytes).unwrap();
                    rebuilding.next()
                }
                BuildStep::Salvage(bytes) => {
                    rebuilding.salvage_install(&bytes);
                    rebuilding.next()
                }
                BuildStep::Apply(frames) => {
                    rebuilding.apply(&frames).unwrap();
                    rebuilding.next()
                }
                BuildStep::Done => {
                    rebuilding.publish().unwrap();
                    published = true;
                    break;
                }
                other => panic!("unexpected salvage build step {other:?}"),
            };
        }
        assert!(published && salvage_requests > 0);
        assert_eq!(released, diverged);
        let incomplete = outage || diverged;
        if blips {
            assert_eq!(
                flags[2],
                (true, false),
                "a fresh connection after the lost answer"
            );
            assert_eq!(flags[4], (false, true), "the token reread after the 401");
        }
        let salvages = crate::salvage::list(root.path()).unwrap();
        let [saved] = salvages.as_slice() else {
            panic!("one salvage");
        };
        assert_eq!(saved.manifest.plain, !incomplete);
        assert_eq!(saved.manifest.absent_pages, u32::from(incomplete));
        let bytes = fs::read(saved.dir.join("db")).unwrap();
        if incomplete {
            assert!(marker::is_marked(&bytes[..marker::LEN], LINEAGE));
        } else {
            assert_eq!(bytes, image);
        }
        crate::salvage::complete(&saved.dir, saved.manifest.clone()).unwrap();
        assert_eq!(fs::read(saved.dir.join("db")).unwrap(), bytes);
    }
}

/// The model stream of a 65-page database published as one packed snapshot, and a generation of
/// it in `dir` built from that snapshot: sparse (page 65 absent), with a commit pending after its
/// acknowledged position, which makes it a production salvage case after a history event. The
/// commit writes an already-present page to its current bytes.
pub(crate) fn sparse_pending(
    dir: &TempDir,
) -> (ModelServer, Vec<u8>, Offset, Arc<Root>, Published) {
    let (mut server, image, offset) = source(65, 1);
    publish(&mut server, &image, offset, 1, None);
    let (root, mut lazy) = build(&mut server, dir);
    let mut page = Box::new([0; PAGE]);
    page.copy_from_slice(&image[PAGE..2 * PAGE]);
    let frame = encode_commit(
        CommitId {
            lineage: LINEAGE,
            position: lazy.m.log.next_position(),
        },
        &CommitRecord {
            db_pages_after: 65,
            pages: vec![(2, page)],
        },
    )
    .unwrap();
    lazy.m.log.append(&RecordBody::Commit { frame }).unwrap();
    lazy.m.log.sync().unwrap();
    lazy.m = Box::new(materialize(&lazy.m.generation).unwrap());
    assert!(crate::materialize::holds_data(&lazy.m));
    assert_eq!(lazy.m.recovered.pending().len(), 1);
    (server, image, offset, root, lazy)
}

/// The URL of the model stream [`sparse_pending`] serves.
pub(crate) const URL: &str = "http://model/v1/stream/db";

/// An owner's open of [`URL`] in `dir` that may take `timeout_ms`.
pub(crate) fn owner_spec(dir: &std::path::Path, timeout_ms: u64) -> crate::open::OpenSpec {
    crate::open::OpenSpec {
        url: URL.to_owned(),
        dir: dir.to_owned(),
        activation: Activation([7; 16]),
        max_pending_bytes: 1 << 20,
        max_request_bytes: None,
        max_commit_bytes: crate::capture::DEFAULT_MAX_COMMIT_BYTES,
        timeout_ms,
        access: crate::options::Access::Owner {
            mode: crate::options::OwnerMode::Open { recreate: false },
        },
    }
}

/// Runs `core` against `server` from `ios`, `now` moving 100 ms between rounds, until `done`
/// holds after a round. The requests `hold` matches are never sent: they come back, in order.
pub(crate) fn run_core(
    core: &mut crate::driver::core::Core,
    server: &mut ModelServer,
    mut ios: Vec<crate::driver::Io>,
    now: &mut u64,
    mut hold: impl FnMut(&Request) -> bool,
    mut done: impl FnMut(&mut crate::driver::core::Core) -> bool,
) -> Vec<crate::driver::HttpIo> {
    use crate::driver::Io;
    let mut held = Vec::new();
    loop {
        while let Some(io) = ios.pop() {
            let next = match io {
                Io::Http(io) if hold(&io.request) => {
                    held.push(io);
                    continue;
                }
                Io::Http(io) => core.completed(
                    io.id,
                    server.handle(PATH, &io.request).received(&io.request),
                    *now,
                ),
                Io::Disk(io) => core.disk_done(io.id, io.job.run(), *now),
            };
            ios.extend(next);
        }
        if done(core) {
            return held;
        }
        assert!(*now < 600_000, "the core never got there");
        *now += 100;
        ios.extend(core.tick(*now));
    }
}

/// Holds a salvage's first request: the first HEAD after a read went out, as the build reads
/// before its salvage does.
pub(crate) fn salvage_head() -> impl FnMut(&Request) -> bool {
    let mut read = false;
    let mut held = false;
    move |request| {
        if request.method == Method::Get {
            read = true;
        }
        let hold = !held && read && request.method == Method::Head;
        held |= hold;
        hold
    }
}

// A salvage request that never answers: the hydration ends at its cutoff, halfway to the open's
// deadline, the build publishes an incomplete salvage, and the open binds before its deadline.
// The answer that comes later is never handed to the open.
#[test]
fn a_salvage_request_that_never_answers_ends_at_the_cutoff_and_the_open_binds() {
    use crate::driver::OpenId;
    use crate::driver::core::Core;

    let dir = TempDir::new("salvage-cutoff");
    let (mut server, _image, _offset, root, lazy) = sparse_pending(&dir);
    let salvages = root.path().to_owned();
    drop(lazy);
    drop(root);
    server
        .history_event(crate::model::HistoryEvent::NewHistory)
        .unwrap();
    let deadline = 30_000;
    let mut core = Core::new([1; 32]);
    let mut now = 0;
    let ios = core.open(OpenId(1), owner_spec(dir.path(), deadline), now);
    let mut result = None;
    let held = run_core(
        &mut core,
        &mut server,
        ios,
        &mut now,
        salvage_head(),
        |core| {
            result = core.take_opened(OpenId(1));
            result.is_some()
        },
    );
    let bound = result.unwrap().expect("the open binds");
    assert!(now < deadline, "bound at {now}");
    assert!(now >= deadline / 2, "bound at {now}, before the cutoff");
    let [late] = held.as_slice() else {
        panic!("one salvage HEAD held: {held:?}");
    };
    let late = core.completed(
        late.id,
        server.handle(PATH, &late.request).received(&late.request),
        now,
    );
    assert!(late.is_empty(), "{late:?}");
    assert!(
        matches!(bound.handle.attach, crate::driver::Attach::Built {
            salvaged: Some(crate::salvage::Reason::HistoryChanged),
            ..
        }),
        "{:?}",
        bound.handle.attach
    );
    let salvages = crate::salvage::list(&salvages).unwrap();
    let [saved] = salvages.as_slice() else {
        panic!("one salvage: {salvages:?}");
    };
    assert!(!saved.manifest.plain);
    assert_eq!(saved.manifest.absent_pages, 1);
    let bytes = fs::read(saved.dir.join("db")).unwrap();
    assert!(marker::is_marked(&bytes[..marker::LEN], LINEAGE));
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

/// V4: retirement fences the old lock, cancels HTTP/rate waits, and releases the root without
/// waiting for disk jobs, which refuse under the fence. Reopening the same generation and checkpointing cannot be overwritten by
/// an old job, even when that job still holds a stale map where the new page is absent.
#[test]
fn retired_background_work_cannot_overwrite_a_reopened_generations_checkpoint() {
    use crate::driver::BindingId;
    use crate::driver::Io;
    use crate::driver::core::Core;
    use crate::driver::disk::DiskJob;

    for phase in ["http", "rate", "disk"] {
        let (mut server, image, offset) = source(65, 1);
        publish(&mut server, &image, offset, 1, None);
        let dir = TempDir::new("fill-retirement-fence");
        let (root, lazy) = build(&mut server, &dir);
        let old = handle(root, lazy, server.token(PATH).unwrap());
        let mut core = Core::new([1; 32]);
        let binding = BindingId(1);
        core.adopt_reader(binding, Arc::clone(&old));
        let mut now = 0;
        let mut ios = core.start_fill(
            binding,
            Arc::clone(&old),
            Arc::from("http://model/v1/stream/db"),
            4096,
            now,
        );
        let mut held = None;
        for _ in 0..10000 {
            if let Some(io) = ios.pop() {
                if matches!(&io, Io::Http(http) if phase == "http" && matches!(http.request.target, Target::Pack { .. }))
                    || (phase == "disk" && matches!(&io, Io::Disk(_)))
                {
                    held = Some(io);
                    break;
                }
                ios.extend(match io {
                    Io::Http(http) => core.completed(
                        http.id,
                        server.handle(PATH, &http.request).received(&http.request),
                        now,
                    ),
                    Io::Disk(disk) => core.disk_done(disk.id, disk.job.run(), now),
                });
            } else {
                let next = core.next_deadline().expect("unfinished background fill");
                if phase == "rate" && next > now {
                    break;
                }
                now = next;
                ios.extend(core.tick(now));
            }
        }
        // A second, already decoded disk job models a delayed old worker. It deliberately keeps
        // its old handle/map across the new handle's checkpoint, pinning the fill-lock fence.
        let mut fetch = Fill::new(
            Arc::clone(&old),
            Arc::from("http://model/v1/stream/db"),
            1,
            now,
        )
        .unwrap();
        let mut step = fetch.next();
        let late_job = loop {
            step = match step {
                Step::Send(request, _) => {
                    fetch.answered(server.handle(PATH, &request).received(&request), now)
                }
                Step::Wait { at_ms, jitter_ms } => {
                    now = at_ms + jitter_ms;
                    fetch.next()
                }
                Step::Disk(job) => break job,
                Step::Done(other) => panic!("missing old disk job: {other:?}"),
            };
        };
        assert!(core.retire_untaken(binding, now).is_empty());
        assert!(old.fills_retired());
        assert!(
            !old.holds_root(),
            "retirement releases the root at once: an outstanding job refuses under the fence"
        );
        if phase == "disk" {
            let Io::Disk(disk) = held.take().expect("disk outstanding") else {
                panic!("disk");
            };
            assert!(matches!(disk.job, DiskJob::Fill(_)));
            core.disk_done(disk.id, disk.job.run(), now);
        }
        let root = Arc::new(
            Root::lock(
                dir.path(),
                &canonical_path("http://model/v1/stream/db").unwrap(),
            )
            .unwrap(),
        );
        let generation = root.current().unwrap().unwrap();
        let reopened = handle(
            root,
            Published {
                m: Box::new(materialize(&generation).unwrap()),
                highest: None,
                attach: old.attach,
                head: None,
            },
            server.token(PATH).unwrap(),
        );
        let position = {
            let mut log = reopened.log().unwrap();
            let frame = encode_commit(
                CommitId {
                    lineage: LINEAGE,
                    position: log.next_position(),
                },
                &CommitRecord {
                    db_pages_after: 65,
                    pages: vec![(65, Box::new([123; PAGE]))],
                },
            )
            .unwrap();
            let position = log.append(&RecordBody::Commit { frame }).unwrap();
            log.sync().unwrap();
            position
        };
        let db = File::options()
            .read(true)
            .write(true)
            .open(reopened.generation.db())
            .unwrap();
        {
            let mut cache = reopened.fill.lock().unwrap();
            let mut checkpoint = crate::applier::PageBatch::default();
            checkpoint.commit(65, [(65, Box::new([123; PAGE]))]);
            checkpoint
                .flush(&db, &reopened.generation.db(), LINEAGE, || Ok(()))
                .unwrap();
            db.sync_all().unwrap();
            let map = cache.map.as_mut().unwrap();
            map.record(65, [65], position);
            map.write_atomic(&reopened.generation.dir.join("db-upm"))
                .unwrap();
        }
        {
            let mut log = reopened.log().unwrap();
            log.append(&RecordBody::Base { position }).unwrap();
            log.sync().unwrap();
        }
        assert_eq!(late_job.run(), Err(FetchError::Retired));
        if let Some(Io::Http(http)) = held {
            assert!(
                core.completed(
                    http.id,
                    server.handle(PATH, &http.request).received(&http.request),
                    now
                )
                .is_empty()
            );
        }
        assert!(
            core.tick(now + 60_000).is_empty(),
            "cancelled rate waits do not restart"
        );
        let mut page = [0; PAGE];
        db.read_exact_at(&mut page, page_offset(65)).unwrap();
        assert_eq!(page, [123; PAGE], "{phase}");
    }
}

/// next_deadline must not contend with a checkpoint's page-map lock while work is already out.
#[test]
fn background_deadlines_do_not_lock_the_page_map() {
    use crate::driver::BindingId;
    use crate::driver::core::Core;
    let (mut server, image, offset) = source(65, 1);
    publish(&mut server, &image, offset, 1, None);
    let dir = TempDir::new("fill-deadline-lock");
    let (root, lazy) = build(&mut server, &dir);
    let handle = handle(root, lazy, server.token(PATH).unwrap());
    let mut core = Core::new([1; 32]);
    core.start_fill(
        BindingId(1),
        Arc::clone(&handle),
        Arc::from("http://model/v1/stream/db"),
        4096,
        0,
    );
    let guard = handle.fill.lock().unwrap();
    let (send, recv) = std::sync::mpsc::channel();
    let thread = std::thread::spawn(move || {
        let _sent = send.send(core.next_deadline());
    });
    let deadline = recv.recv_timeout(std::time::Duration::from_secs(1));
    drop(guard);
    thread.join().unwrap();
    assert_eq!(deadline.unwrap(), None);
}

/// The VFS read path counts foreground failures. The core must not count them a second time.
#[test]
fn foreground_fill_failure_is_not_counted_by_the_background_driver() {
    use crate::driver::BindingId;
    use crate::driver::Io;
    use crate::driver::core::Core;
    let (mut server, image, offset) = source(130, 1);
    publish(&mut server, &image, offset, 1, None);
    let dir = TempDir::new("fill-error-owner");
    let (root, lazy) = build(&mut server, &dir);
    let handle = handle(root, lazy, server.token(PATH).unwrap());
    let mut core = Core::new([1; 32]);
    let background = core.start_fill(
        BindingId(1),
        Arc::clone(&handle),
        Arc::from("http://model/v1/stream/db"),
        4096,
        0,
    );
    let (send, recv) = std::sync::mpsc::channel();
    let ios = core.fetch_page(
        BindingId(1),
        Arc::clone(&handle),
        Arc::from("http://model/v1/stream/db"),
        2,
        send,
        0,
    );
    for io in background {
        let Io::Http(http) = io else {
            panic!("bootstrap HEAD");
        };
        assert!(
            core.completed(
                http.id,
                server.handle(PATH, &http.request).received(&http.request),
                0
            )
            .is_empty(),
            "background parks behind the demand read"
        );
    }
    for io in ios {
        let Io::Http(http) = io else {
            panic!("HEAD");
        };
        core.completed(
            http.id,
            crate::wire::Exchange::NoAnswer(crate::wire::NoAnswer::Lost {
                reason: "timeout".into(),
            }),
            30_000,
        );
    }
    let error = recv.recv().unwrap().unwrap_err();
    assert_eq!(handle.fill.lock().unwrap().errors, 0);
    handle.fill.lock().unwrap().failed(error);
    assert_eq!(handle.fill.lock().unwrap().errors, 1);
    core.tick(30_000);
    assert_eq!(
        handle.fill.lock().unwrap().errors,
        1,
        "a parked fill does not time out with the demand read"
    );
}

/// The owner cannot trust a snapshot above its ACK. Repeated background attempts after a release
/// use Policy's growing jitter span, rather than a fixed one-second retry forever.
#[test]
fn a_background_owner_without_a_qualifying_snapshot_backs_off_between_attempts() {
    use crate::driver::BindingId;
    use crate::driver::Io;
    use crate::driver::core::Core;
    let (mut server, image, offset) = source(65, 1);
    publish(&mut server, &image, offset, 1, None);
    let dir = TempDir::new("fill-owner-backoff");
    let (root, lazy) = build(&mut server, &dir);
    let handle = handle_role(root, lazy, server.token(PATH).unwrap(), Role::Owner);
    release_under(&mut server, &image, offset);
    let mut core = Core::new([1; 32]);
    let mut now = 0;
    let mut ios = core.start_fill(
        BindingId(1),
        Arc::clone(&handle),
        Arc::from("http://model/v1/stream/db"),
        4096,
        now,
    );
    let mut failures = 0;
    let mut waits = Vec::new();
    for _ in 0..10000 {
        if let Some(io) = ios.pop() {
            ios.extend(match io {
                Io::Http(http) => core.completed(
                    http.id,
                    server.handle(PATH, &http.request).received(&http.request),
                    now,
                ),
                Io::Disk(disk) => core.disk_done(disk.id, disk.job.run(), now),
            });
        } else {
            let errors = handle.fill.lock().unwrap().errors;
            let deadline = core.next_deadline().expect("background retry");
            if errors > failures {
                failures = errors;
                let wait = deadline.saturating_sub(now);
                assert!(
                    wait <= crate::replicator::backoff::backoff_ms(errors as u32),
                    "Policy's jitter span"
                );
                waits.push(wait);
                if failures >= 8 {
                    break;
                }
            }
            now = deadline;
            ios.extend(core.tick(now));
        }
    }
    assert_eq!(failures, 8);
    assert!(
        waits
            .iter()
            .any(|wait| *wait > crate::replicator::backoff::BACKOFF_START_MS)
    );
    assert_eq!(handle.fill.lock().unwrap().absent_pages(), 1);
    assert_eq!(handle.reset(), None);
}

/// An owner closed with a fill disk job still out reopens in the same process at once: its
/// retirement (settle, then retire) releases the root without waiting for the job, which then
/// refuses under the fence and leaves the new binding alone.
#[test]
fn an_owner_closed_with_a_fill_disk_job_out_reopens_at_once() {
    use crate::driver::DiskIo;
    use crate::driver::DriverEvent;
    use crate::driver::Holder;
    use crate::driver::Io;
    use crate::driver::OpenId;
    use crate::driver::core::Core;
    use crate::driver::disk::DiskDone;
    use crate::driver::disk::DiskJob;

    const URL: &str = "http://model/v1/stream/db";
    let (mut server, image, offset) = source(65, 1);
    publish(&mut server, &image, offset, 1, None);
    let dir = TempDir::new("owner-close-reopen");
    let spec = || crate::open::OpenSpec {
        url: URL.to_owned(),
        dir: dir.path().to_owned(),
        activation: crate::ids::Activation([1; 16]),
        max_pending_bytes: 1 << 20,
        max_request_bytes: None,
        max_commit_bytes: crate::capture::DEFAULT_MAX_COMMIT_BYTES,
        timeout_ms: 30_000,
        access: crate::options::Access::Owner {
            mode: crate::options::OwnerMode::Open { recreate: false },
        },
    };
    // Runs the core's work against the server, keeping every fill disk job out.
    let run = |core: &mut Core,
               server: &mut ModelServer,
               ios: Vec<Io>,
               held: &mut Vec<DiskIo>,
               now: u64| {
        let mut ios = ios;
        while let Some(io) = ios.pop() {
            let next = match io {
                Io::Http(http) => core.completed(
                    http.id,
                    server.handle(PATH, &http.request).received(&http.request),
                    now,
                ),
                Io::Disk(disk) if matches!(disk.job, DiskJob::Fill(_)) => {
                    held.push(disk);
                    Vec::new()
                }
                Io::Disk(disk) => core.disk_done(disk.id, disk.job.run(), now),
            };
            ios.extend(next);
        }
    };
    let open = |core: &mut Core,
                server: &mut ModelServer,
                held: &mut Vec<DiskIo>,
                id: u64,
                now: &mut u64| {
        let ios = core.open(OpenId(id), spec(), *now);
        run(core, server, ios, held, *now);
        for _ in 0..1000 {
            if let Some(result) = core.take_opened(OpenId(id)) {
                return result;
            }
            *now = core.next_deadline().unwrap_or(*now + 100).max(*now + 1);
            let ios = core.tick(*now);
            run(core, server, ios, held, *now);
        }
        panic!("the open never resolved");
    };

    let mut core = Core::new([1; 32]);
    let mut held = Vec::new();
    let mut now = 0;
    let bound = open(&mut core, &mut server, &mut held, 1, &mut now).unwrap();
    assert!(bound.handle.connect(Holder::Host).is_some());
    assert!(
        bound.handle.fill.lock().unwrap().absent_pages() > 0,
        "built lazily"
    );
    let (send, _recv) = std::sync::mpsc::channel();
    let ios = core.fetch_page(
        bound.binding,
        Arc::clone(&bound.handle),
        Arc::from(URL),
        1,
        send,
        now,
    );
    run(&mut core, &mut server, ios, &mut held, now);
    assert_eq!(held.len(), 1, "the fill's disk job is out");

    // The last connection closes: the binding settles and retires with the job still out.
    assert!(bound.handle.disconnect(Holder::Host), "the last connection");
    let ios = core.retire(bound.binding, now);
    run(&mut core, &mut server, ios, &mut held, now);
    for _ in 0..100 {
        if core
            .events_since(0)
            .0
            .iter()
            .any(|e| matches!(e, DriverEvent::Retired { binding } if *binding == bound.binding))
        {
            break;
        }
        now = core.next_deadline().unwrap_or(now + 100).max(now + 1);
        let ios = core.tick(now);
        run(&mut core, &mut server, ios, &mut held, now);
    }
    assert!(
        core.events_since(0)
            .0
            .iter()
            .any(|e| matches!(e, DriverEvent::Retired { binding } if *binding == bound.binding)),
        "the binding retired with its fill disk job out"
    );
    assert!(!bound.handle.holds_root());
    assert_eq!(held.len(), 1);

    let reopened = open(&mut core, &mut server, &mut held, 2, &mut now)
        .expect("a same-process reopen after a close is not in_use");
    assert!(reopened.handle.holds_root());
    let disk = held.remove(0);
    let done = disk.job.run();
    assert!(matches!(&done, DiskDone::Filled(Err(FetchError::Retired))));
    assert!(core.disk_done(disk.id, done, now).is_empty());
    assert_eq!(reopened.handle.reset(), None);
    assert!(reopened.handle.holds_root());
}

/// A demand read of a segment whose earlier demand timed out while its disk job was out (a
/// tombstone) waits for that job, sending nothing of its own, and is served by its result: the
/// read gets no error for a condition that clears when the job returns.
#[test]
fn a_demand_behind_a_tombstone_is_served_when_its_disk_job_returns() {
    use crate::driver::BindingId;
    use crate::driver::Io;
    use crate::driver::core::Core;
    use crate::driver::disk::DiskDone;

    let (mut server, image, offset) = source(129, 1);
    publish(&mut server, &image, offset, 1, None);
    let dir = TempDir::new("demand-behind-tombstone");
    let (root, lazy) = build(&mut server, &dir);
    let handle = handle(root, lazy, server.token(PATH).unwrap());
    let binding = BindingId(1);
    let mut core = Core::new([1; 32]);
    core.adopt_reader(binding, Arc::clone(&handle));
    // The earlier demand reads the two segments from 1 on, the later one asks for the second.
    handle.fill.lock().unwrap().reads.read(1, 0);
    let (send, recv) = std::sync::mpsc::channel();
    let mut ios = core.fetch_page(
        binding,
        Arc::clone(&handle),
        Arc::from("http://model/v1/stream/db"),
        1,
        send,
        0,
    );
    let disk = loop {
        let io = ios.pop().expect("demand fill work");
        match io {
            Io::Http(http) => ios.extend(core.completed(
                http.id,
                server.handle(PATH, &http.request).received(&http.request),
                0,
            )),
            Io::Disk(disk) => break disk,
        }
    };
    assert!(core.tick(30_000).is_empty());
    assert!(matches!(
        recv.recv().unwrap(),
        Err(FetchError::Unavailable(_))
    ));
    let (send, recv) = std::sync::mpsc::channel();
    assert!(
        core.fetch_page(
            binding,
            Arc::clone(&handle),
            Arc::from("http://model/v1/stream/db"),
            2,
            send,
            30_001
        )
        .is_empty(),
        "the demand sends nothing while the tombstone's job is out"
    );
    assert!(recv.try_recv().is_err(), "it waits for the job");
    let done = disk.job.run();
    assert!(matches!(&done, DiskDone::Filled(Ok(()))));
    assert!(
        core.disk_done(disk.id, done, 30_002).is_empty(),
        "the job's result answers the demand"
    );
    assert_eq!(recv.recv().unwrap(), Ok(()));
    assert!(
        handle
            .fill
            .lock()
            .unwrap()
            .map
            .as_ref()
            .unwrap()
            .is_present(129)
    );
    let found = fs::read(handle.generation.db()).unwrap();
    assert_eq!(&found[64 * PAGE..], &image[64 * PAGE..]);
    assert_eq!(core.next_deadline(), None, "no Fill remains");
}

/// V4 also covers a disk job whose demand Fill no longer exists: the deadline drops the Fill,
/// the disk tombstone survives cancellation, and once retired the job refuses to write.
#[test]
fn a_timed_out_demand_disk_job_cannot_write_after_its_binding_retires() {
    use crate::driver::BindingId;
    use crate::driver::Io;
    use crate::driver::core::Core;
    use crate::driver::disk::DiskDone;

    let (mut server, image, offset) = source(65, 1);
    publish(&mut server, &image, offset, 1, None);
    let dir = TempDir::new("demand-disk-timeout-retire");
    let (root, lazy) = build(&mut server, &dir);
    let handle = handle(root, lazy, server.token(PATH).unwrap());
    let binding = BindingId(1);
    let mut core = Core::new([1; 32]);
    core.adopt_reader(binding, Arc::clone(&handle));
    let (send, recv) = std::sync::mpsc::channel();
    let mut ios = core.fetch_page(
        binding,
        Arc::clone(&handle),
        Arc::from("http://model/v1/stream/db"),
        1,
        send,
        0,
    );
    let disk = loop {
        let io = ios.pop().expect("demand fill work");
        match io {
            Io::Http(http) => ios.extend(core.completed(
                http.id,
                server.handle(PATH, &http.request).received(&http.request),
                0,
            )),
            Io::Disk(disk) => break disk,
        }
    };
    let before_db = fs::read(handle.generation.db()).unwrap();
    let before_map = fs::read(handle.generation.dir.join("db-upm")).unwrap();
    assert!(
        !handle
            .fill
            .lock()
            .unwrap()
            .map
            .as_ref()
            .unwrap()
            .is_present(65)
    );
    assert_eq!(core.next_deadline(), Some(30_000));
    assert!(core.tick(30_000).is_empty());
    assert!(
        matches!(recv.recv().unwrap(), Err(FetchError::Unavailable(_))),
        "the demand Fill was dropped on its deadline while its disk job stayed out"
    );
    assert_eq!(
        core.next_deadline(),
        None,
        "no live Fill remains to time out again"
    );
    // A new request waits for the old job's result, sending nothing of its own.
    let (send, recv) = std::sync::mpsc::channel();
    assert!(
        core.fetch_page(
            binding,
            Arc::clone(&handle),
            Arc::from("http://model/v1/stream/db"),
            1,
            send,
            30_001
        )
        .is_empty()
    );
    assert!(recv.try_recv().is_err(), "it waits for the job");
    assert_eq!(core.next_deadline(), Some(60_001), "under its own deadline");
    assert!(core.retire_untaken(binding, 30_002).is_empty());
    assert_eq!(recv.recv().unwrap(), Err(FetchError::Retired));
    assert!(handle.fills_retired());
    assert!(
        !handle.holds_root(),
        "retirement does not wait for the orphan disk job"
    );
    let done = disk.job.run();
    assert!(matches!(&done, DiskDone::Filled(Err(FetchError::Retired))));
    assert_eq!(fs::read(handle.generation.db()).unwrap(), before_db);
    assert_eq!(
        fs::read(handle.generation.dir.join("db-upm")).unwrap(),
        before_map
    );
    assert!(
        !handle
            .fill
            .lock()
            .unwrap()
            .map
            .as_ref()
            .unwrap()
            .is_present(65)
    );
    assert!(core.disk_done(disk.id, done, 30_003).is_empty());
}

/// A fill whose disk job read its segment under the old token and returns only after the binding
/// re-keyed (its donor finished, the fills were rebuilt under the new token) never resets the
/// binding: the stale result is a retryable failure, and the rebuilt fill serves the read under
/// the new token.
#[test]
fn a_fill_disk_result_from_before_a_rekey_never_resets_the_rekeyed_binding() {
    use crate::driver::DiskIo;
    use crate::driver::DriverEvent;
    use crate::driver::Holder;
    use crate::driver::Io;
    use crate::driver::OpenId;
    use crate::driver::Ticket;
    use crate::driver::core::Core;
    use crate::driver::disk::DiskJob;
    use crate::replicator::Pending;

    const URL: &str = "http://model/v1/stream/db";
    let (mut server, image, offset) = source(65, 1);
    publish(&mut server, &image, offset, 1, None);
    let dir = TempDir::new("rekey-late-fill");
    let spec = crate::open::OpenSpec {
        url: URL.to_owned(),
        dir: dir.path().to_owned(),
        activation: crate::ids::Activation([1; 16]),
        max_pending_bytes: 1 << 20,
        max_request_bytes: None,
        max_commit_bytes: crate::capture::DEFAULT_MAX_COMMIT_BYTES,
        timeout_ms: 30_000,
        access: crate::options::Access::Owner {
            mode: crate::options::OwnerMode::Open { recreate: false },
        },
    };
    // Runs the core's work against the server; while `hold`, fill disk jobs stay out.
    let run = |core: &mut Core,
               server: &mut ModelServer,
               ios: Vec<Io>,
               held: &mut Vec<DiskIo>,
               hold: bool,
               now: u64| {
        let mut ios = ios;
        while let Some(io) = ios.pop() {
            let next = match io {
                Io::Http(http) => core.completed(
                    http.id,
                    server.handle(PATH, &http.request).received(&http.request),
                    now,
                ),
                Io::Disk(disk) if hold && matches!(disk.job, DiskJob::Fill(_)) => {
                    held.push(disk);
                    Vec::new()
                }
                Io::Disk(disk) => core.disk_done(disk.id, disk.job.run(), now),
            };
            ios.extend(next);
        }
    };
    // Ticks the core until `done` holds.
    let settle = |core: &mut Core,
                  server: &mut ModelServer,
                  held: &mut Vec<DiskIo>,
                  hold: bool,
                  now: &mut u64,
                  done: &mut dyn FnMut(&mut Core) -> bool| {
        for _ in 0..1000 {
            if done(&mut *core) {
                return;
            }
            *now = core.next_deadline().unwrap_or(*now + 100).max(*now + 1);
            let ios = core.tick(*now);
            run(&mut *core, &mut *server, ios, &mut *held, hold, *now);
        }
        panic!("the core never settled");
    };

    let mut core = Core::new([1; 32]);
    let mut held = Vec::new();
    let mut now = 0;
    let ios = core.open(OpenId(1), spec, now);
    run(&mut core, &mut server, ios, &mut held, true, now);
    let mut opened = None;
    settle(
        &mut core,
        &mut server,
        &mut held,
        true,
        &mut now,
        &mut |core: &mut Core| {
            opened = opened.take().or_else(|| core.take_opened(OpenId(1)));
            opened.is_some()
        },
    );
    let bound = opened.unwrap().unwrap();
    assert!(bound.handle.connect(Holder::Host).is_some());
    assert!(
        bound.handle.fill.lock().unwrap().absent_pages() > 0,
        "built lazily"
    );
    // The demand outlives the re-key below.
    bound
        .handle
        .page_fetch_ms
        .store(600_000, std::sync::atomic::Ordering::Release);
    let before = bound.handle.incarnation();
    let (send, recv) = std::sync::mpsc::channel();
    let ios = core.fetch_page(
        bound.binding,
        Arc::clone(&bound.handle),
        Arc::from(URL),
        1,
        send,
        now,
    );
    run(&mut core, &mut server, ios, &mut held, true, now);
    assert_eq!(held.len(), 1, "segment 1 was read under the old token");
    let stale = held.remove(0);

    // A history event the generation inherits; the next append meets the new token and re-keys.
    server
        .history_event(crate::model::HistoryEvent::NewHistory)
        .unwrap();
    let pending = {
        let handle = &bound.handle;
        let mut log = handle.log().unwrap();
        let position = log.next_position();
        let id = CommitId {
            lineage: handle.generation.lineage,
            position,
        };
        let frame = encode_commit(id, &CommitRecord {
            db_pages_after: 65,
            pages: vec![(2, super::image(2, 0x77))],
        })
        .unwrap();
        handle.admit(frame.len() as u64).unwrap();
        log.append(&RecordBody::Commit {
            frame: frame.clone(),
        })
        .unwrap();
        handle.record_commit(position);
        handle.add_pending(frame.len() as u64);
        Pending {
            id,
            frame: Arc::from(frame),
        }
    };
    let ios = core.logged(bound.binding, pending, now);
    run(&mut core, &mut server, ios, &mut held, true, now);
    let ios = core.sync(Ticket(1), bound.binding, None, now);
    run(&mut core, &mut server, ios, &mut held, true, now);
    settle(
        &mut core,
        &mut server,
        &mut held,
        true,
        &mut now,
        &mut |core: &mut Core| {
            core.events_since(0).0.iter().any(|e| {
                matches!(e, DriverEvent::Synced { binding, through }
                if *binding == bound.binding && *through >= Ticket(1))
            })
        },
    );
    let token = server.token(PATH).unwrap();
    assert_ne!(token, before);
    assert_eq!(bound.handle.incarnation(), token, "the binding re-keyed");

    // The disk job read under the old token returns only now.
    let done = stale.job.run();
    let ios = core.disk_done(stale.id, done, now);
    run(&mut core, &mut server, ios, &mut held, false, now);
    for disk in std::mem::take(&mut held) {
        let ios = core.disk_done(disk.id, disk.job.run(), now);
        run(&mut core, &mut server, ios, &mut held, false, now);
    }
    let mut served = None;
    settle(
        &mut core,
        &mut server,
        &mut held,
        false,
        &mut now,
        &mut |_: &mut Core| {
            served = served.take().or_else(|| recv.try_recv().ok());
            served.is_some()
        },
    );
    assert_eq!(served, Some(Ok(())));
    assert_eq!(bound.handle.reset(), None);
    assert!(
        !core
            .events_since(0)
            .0
            .iter()
            .any(|e| matches!(e, DriverEvent::Reset { .. })),
        "no reset"
    );
    assert!(
        bound
            .handle
            .fill
            .lock()
            .unwrap()
            .map
            .as_ref()
            .unwrap()
            .is_present(65)
    );
    let found = fs::read(bound.handle.generation.db()).unwrap();
    assert_eq!(&found[64 * PAGE..65 * PAGE], &image[64 * PAGE..65 * PAGE]);
}

/// A history event while a fill is in flight (design: History): one that inherits the history the
/// fill reads from (an accepted loss that lost nothing) carries the fill on under its token, for a
/// lazy reader and a lazy owner alike. The HEAD decides it, the page lands, and nothing resets or
/// re-keys: the binding keeps its token until its own re-key.
#[test]
fn a_fill_across_an_inheriting_history_carries_on_under_its_token() {
    for role in [Role::Reader, Role::Owner] {
        let (mut server, image, offset) = source(65, 1);
        publish(&mut server, &image, offset, 1, None);
        let dir = TempDir::new("fill-across-inheriting");
        let (root, lazy) = build(&mut server, &dir);
        let before = server.token(PATH).unwrap();
        let handle = handle_role(root, lazy, before, role);
        let (result, heads) = fill_across(
            &mut server,
            &handle,
            1,
            crate::model::HistoryEvent::NewHistory,
            |_| None,
        );
        assert_eq!(result, Ok(()), "{role:?}");
        assert_ne!(server.token(PATH).unwrap(), before);
        assert!(heads >= 1, "a HEAD decided the new token: {role:?}");
        assert_eq!(handle.reset(), None, "{role:?}");
        assert_eq!(handle.incarnation(), before, "{role:?}");
        assert!(
            handle
                .fill
                .lock()
                .unwrap()
                .map
                .as_ref()
                .unwrap()
                .is_present(65)
        );
        let found = fs::read(handle.generation.db()).unwrap();
        assert_eq!(&found[64 * PAGE..65 * PAGE], &image[64 * PAGE..65 * PAGE]);
    }
}

/// A history event while a fill is in flight that does not inherit the fill's history (a restore
/// that lost an acknowledged frame): a reader's fill, whose HEAD is its binding's decision, resets
/// it `rewound`. An owner's fill never resets its binding: the decision is its replicator's (here
/// there is none), so the fill fails `unavailable` and the binding stays as it was.
#[test]
fn a_fill_across_a_restore_that_lost_an_acknowledged_frame_resets_rewound() {
    for role in [Role::Reader, Role::Owner] {
        let (mut server, mut image, _) = source(65, 1);
        let checkpoint = server.checkpoint();
        let page = super::image(1, 0x5c);
        let commit = encode_commit(
            CommitId {
                lineage: LINEAGE,
                position: Position(2),
            },
            &CommitRecord {
                db_pages_after: 65,
                pages: vec![(1, page.clone())],
            },
        )
        .unwrap();
        let offset = server.foreign_append(PATH, &commit).unwrap();
        image[..PAGE].copy_from_slice(&page[..]);
        publish(&mut server, &image, offset, 2, None);
        let dir = TempDir::new("fill-across-rewound");
        let (root, lazy) = build(&mut server, &dir);
        let handle = handle_role(root, lazy, server.token(PATH).unwrap(), role);
        let (result, _) = fill_across(
            &mut server,
            &handle,
            1,
            crate::model::HistoryEvent::Restore(checkpoint),
            |_| None,
        );
        if role == Role::Reader {
            assert_eq!(
                result,
                Err(FetchError::Reset(crate::replicator::ResetKind::Rewound)),
                "{role:?}"
            );
        } else {
            assert!(
                matches!(result, Err(FetchError::Unavailable(_))),
                "{role:?}: {result:?}"
            );
            assert_eq!(handle.reset(), None);
        }
    }
}

/// A fill that meets another token and cannot get a HEAD to decide it (none answers, or each
/// answers from another server) never carries on under it, for a reader and an owner alike, even
/// when the history did inherit. It fails `unavailable`, not `rewound`, which would tell the
/// application that acknowledged commits were lost. Nothing is installed or cached under the new
/// token, and the next fill, whose HEAD answers, decides it and carries on.
#[test]
fn a_fill_whose_token_change_no_head_decides_never_carries_on() {
    for role in [Role::Reader, Role::Owner] {
        for unreachable in [true, false] {
            let (mut server, image, offset) = source(65, 1);
            publish(&mut server, &image, offset, 1, None);
            let dir = TempDir::new("fill-across-undecided");
            let (root, lazy) = build(&mut server, &dir);
            let before = server.token(PATH).unwrap();
            let handle = handle_role(root, lazy, before, role);
            let mut other = ModelServer::new(ClusterId::new("cluster-b").unwrap(), 9);
            let (result, heads) = fill_across(
                &mut server,
                &handle,
                1,
                crate::model::HistoryEvent::NewHistory,
                |request| {
                    Some(if unreachable {
                        crate::wire::Exchange::NoAnswer(crate::wire::NoAnswer::Lost {
                            reason: "unreachable".into(),
                        })
                    } else {
                        other.handle(PATH, request).received(request)
                    })
                },
            );
            let case = format!("{role:?}, unreachable: {unreachable}");
            assert!(
                matches!(result, Err(FetchError::Unavailable(_))),
                "{case}: {result:?}"
            );
            assert!(heads >= 1, "{case}: it tried a HEAD");
            assert_ne!(server.token(PATH).unwrap(), before);
            assert_eq!(handle.reset(), None, "{case}");
            assert!(
                !handle
                    .fill
                    .lock()
                    .unwrap()
                    .map
                    .as_ref()
                    .unwrap()
                    .is_present(65),
                "{case}: nothing installed"
            );
            assert!(
                handle
                    .fill
                    .lock()
                    .unwrap()
                    .index
                    .as_ref()
                    .is_none_or(|c| c.token == before),
                "{case}: no index under the new token"
            );
            // A later fill whose HEAD answers decides the token and carries on.
            assert_eq!(fill(&mut server, &handle, 1, false), Ok(()), "{case}");
        }
    }
}

/// Opens `spec` on `core` against `server`, and connects the host to the binding.
fn open_core(
    core: &mut crate::driver::core::Core,
    server: &mut ModelServer,
    spec: crate::open::OpenSpec,
    now: &mut u64,
) -> crate::driver::Bound {
    use crate::driver::Holder;
    use crate::driver::OpenId;

    let ios = core.open(OpenId(1), spec, *now);
    let mut opened = None;
    run_core(
        core,
        server,
        ios,
        now,
        |_| false,
        |core| {
            opened = opened.take().or_else(|| core.take_opened(OpenId(1)));
            opened.is_some()
        },
    );
    let bound = opened.unwrap().unwrap();
    assert!(bound.handle.connect(Holder::Host).is_some());
    bound
}

/// Fetches segment `segment` of `bound` on `core`, never sending the requests `hold` matches:
/// they are dropped, never answered, so a caller that holds a request another test step needs
/// keeps its own copy.
fn fetch_core(
    core: &mut crate::driver::core::Core,
    server: &mut ModelServer,
    bound: &crate::driver::Bound,
    now: &mut u64,
    segment: u32,
    hold: impl FnMut(&Request) -> bool,
) -> Result<(), FetchError> {
    let (send, recv) = std::sync::mpsc::channel();
    let ios = core.fetch_page(
        bound.binding,
        Arc::clone(&bound.handle),
        Arc::from(URL),
        segment,
        send,
        *now,
    );
    let mut served = None;
    run_core(core, server, ios, now, hold, |_| {
        served = served.take().or_else(|| recv.try_recv().ok());
        served.is_some()
    });
    served.unwrap()
}

/// Logs a commit that writes page 2 and leaves the db at `db_pages` pages on `bound`, and asks
/// for its sync as ticket 1: the requests that send it.
fn commit_core(
    core: &mut crate::driver::core::Core,
    bound: &crate::driver::Bound,
    db_pages: u32,
    now: u64,
) -> Vec<crate::driver::Io> {
    use crate::driver::Ticket;

    let mut ios = log_commit(core, bound, db_pages, now);
    ios.extend(core.sync(Ticket(1), bound.binding, None, now));
    ios
}

/// Logs a commit that writes page 2 and leaves the db at `db_pages` pages on `bound`: the
/// requests that send it.
fn log_commit(
    core: &mut crate::driver::core::Core,
    bound: &crate::driver::Bound,
    db_pages: u32,
    now: u64,
) -> Vec<crate::driver::Io> {
    use crate::replicator::Pending;

    let handle = &bound.handle;
    let pending = {
        let mut log = handle.log().unwrap();
        let position = log.next_position();
        let id = CommitId {
            lineage: handle.generation.lineage,
            position,
        };
        let frame = encode_commit(id, &CommitRecord {
            db_pages_after: db_pages,
            pages: vec![(2, super::image(2, 0x77))],
        })
        .unwrap();
        handle.admit(frame.len() as u64).unwrap();
        log.append(&RecordBody::Commit {
            frame: frame.clone(),
        })
        .unwrap();
        handle.record_commit(position);
        handle.add_pending(frame.len() as u64);
        Pending {
            id,
            frame: Arc::from(frame),
        }
    };
    core.logged(bound.binding, pending, now)
}

/// Whether `core` reported ticket 1 of `bound` synced.
fn synced(core: &mut crate::driver::core::Core, bound: &crate::driver::Bound) -> bool {
    use crate::driver::DriverEvent;
    use crate::driver::Ticket;

    core.events_since(0).0.iter().any(|e| {
        matches!(e, DriverEvent::Synced { binding, through }
            if *binding == bound.binding && *through >= Ticket(1))
    })
}

/// Whether `core` reported any reset.
fn any_reset(core: &mut crate::driver::core::Core) -> bool {
    core.events_since(0)
        .0
        .iter()
        .any(|e| matches!(e, crate::driver::DriverEvent::Reset { .. }))
}

/// Whether page `page` (1-based) of `handle` is present.
fn present(handle: &BindingHandle, page: u32) -> bool {
    handle
        .fill
        .lock()
        .unwrap()
        .map
        .as_ref()
        .unwrap()
        .is_present(page)
}

/// The history the stream's HEAD on `server` says it inherited from.
fn inherited(server: &mut ModelServer) -> Option<ursula_headers::Inherited> {
    let request = Request::new(Method::Head, Target::Stream);
    match server.handle(PATH, &request).received(&request) {
        crate::wire::Exchange::Answered(answer) => match &answer.typed {
            Ok(crate::wire::Typed::Head {
                stream: Some(head), ..
            }) => head.inherited(),
            other => panic!("not a HEAD: {other:?}"),
        },
        other => panic!("no HEAD: {other:?}"),
    }
}

/// A lazy owner whose index cache holds the old token re-keys (an accepted loss that lost
/// nothing) and acknowledges a commit under the new token, past the offset the new history
/// inherited. A fill of an absent segment after that is served under the binding's own token and
/// nothing resets: the re-key dropped the cached index, and a HEAD naming the binding's own token
/// is never taken for a rewind.
#[test]
fn a_fill_after_the_owners_own_rekey_is_served_under_its_token() {
    use crate::driver::core::Core;

    let (mut server, image, offset) = source(129, 1);
    publish(&mut server, &image, offset, 1, None);
    let dir = TempDir::new("fill-after-own-rekey");
    let mut core = Core::new([1; 32]);
    let mut now = 0;
    let bound = open_core(
        &mut core,
        &mut server,
        owner_spec(dir.path(), 30_000),
        &mut now,
    );
    // Segment 1 caches the index under the old token.
    assert_eq!(
        fetch_core(&mut core, &mut server, &bound, &mut now, 1, |_| false),
        Ok(())
    );
    let before = bound.handle.incarnation();
    assert_eq!(
        bound
            .handle
            .fill
            .lock()
            .unwrap()
            .index
            .as_ref()
            .map(|c| c.token),
        Some(before)
    );

    server
        .history_event(crate::model::HistoryEvent::NewHistory)
        .unwrap();
    let ios = commit_core(&mut core, &bound, 129, now);
    run_core(
        &mut core,
        &mut server,
        ios,
        &mut now,
        |_| false,
        |core| synced(core, &bound),
    );
    let token = server.token(PATH).unwrap();
    assert_ne!(token, before);
    assert_eq!(bound.handle.incarnation(), token, "the owner re-keyed");

    // Segment 2 is absent: served under the binding's own token, with no reset.
    assert!(!present(&bound.handle, 129));
    assert_eq!(
        fetch_core(&mut core, &mut server, &bound, &mut now, 2, |_| false),
        Ok(())
    );
    assert_eq!(bound.handle.reset(), None);
    assert!(!any_reset(&mut core), "no reset");
    let found = fs::read(bound.handle.generation.db()).unwrap();
    assert_eq!(
        &found[128 * PAGE..129 * PAGE],
        &image[128 * PAGE..129 * PAGE]
    );
}

/// A lazy owner re-keys after a history event (an accepted loss that lost nothing) and, before
/// its claim under the new token applies, the stream has a second one: with no write between, the
/// HEAD names the token from before both (extensions: Snapshot Metadata on HEAD and Stream
/// Incarnation). The replicator would re-key from it, so a fill in that window carries on and
/// nothing resets. Once a claim under the newest token applies, the token from before is no
/// longer taken.
#[test]
fn a_fill_in_a_rekeys_claim_window_after_a_second_history_event_carries_on() {
    use crate::driver::core::Core;

    let (mut server, image, offset) = source(129, 1);
    publish(&mut server, &image, offset, 1, None);
    let dir = TempDir::new("fill-in-claim-window");
    let mut core = Core::new([1; 32]);
    let mut now = 0;
    let bound = open_core(
        &mut core,
        &mut server,
        owner_spec(dir.path(), 30_000),
        &mut now,
    );
    assert_eq!(
        fetch_core(&mut core, &mut server, &bound, &mut now, 1, |_| false),
        Ok(())
    );
    let first = bound.handle.incarnation();
    assert_eq!(bound.handle.previous(), None);

    server
        .history_event(crate::model::HistoryEvent::NewHistory)
        .unwrap();
    let second = server.token(PATH).unwrap();
    // The commit's append meets the new token and the owner re-keys; its claim under the new
    // token is never sent, so no write lands under it.
    let ios = commit_core(&mut core, &bound, 129, now);
    let handle = Arc::clone(&bound.handle);
    let held = run_core(
        &mut core,
        &mut server,
        ios,
        &mut now,
        |request| request.method == Method::Post && handle.incarnation() == second,
        |_| bound.handle.incarnation() == second,
    );
    assert!(!held.is_empty(), "the claim under the new token is out");
    assert_eq!(
        bound.handle.previous().map(|p| p.previous_incarnation),
        Some(first)
    );

    server
        .history_event(crate::model::HistoryEvent::NewHistory)
        .unwrap();
    let third = server.token(PATH).unwrap();
    assert_eq!(
        inherited(&mut server).map(|i| i.previous_incarnation),
        Some(first),
        "the HEAD names the token from before both events"
    );

    assert!(!present(&bound.handle, 129));
    assert_eq!(
        fetch_core(&mut core, &mut server, &bound, &mut now, 2, |request| {
            request.method == Method::Post
        }),
        Ok(())
    );
    assert_eq!(
        bound.handle.incarnation(),
        second,
        "the fill ran in the claim window"
    );
    assert_eq!(bound.handle.reset(), None);
    assert!(!any_reset(&mut core), "no reset");
    let found = fs::read(bound.handle.generation.db()).unwrap();
    assert_eq!(
        &found[128 * PAGE..129 * PAGE],
        &image[128 * PAGE..129 * PAGE]
    );

    // The claim is sent now and meets the newest token: the owner re-keys to it from the token
    // before both, and once its claim applies, that token is dropped.
    let mut ios = Vec::new();
    for io in held {
        let answer = server.handle(PATH, &io.request).received(&io.request);
        ios.extend(core.completed(io.id, answer, now));
    }
    run_core(
        &mut core,
        &mut server,
        ios,
        &mut now,
        |_| false,
        |core| synced(core, &bound),
    );
    assert_eq!(bound.handle.incarnation(), third);
    assert_eq!(bound.handle.previous(), None);
    assert!(!any_reset(&mut core), "no reset");
}

/// A lazy reader bound from a HEAD whose history inherits the one before (an accepted loss that
/// lost nothing) meets a second history event. With no write between the events, the HEAD names
/// the token from before both, and the reader's fill carries on under it. With a write since the
/// first event, the HEAD names the token the write landed under, the reader's own, and its fill
/// carries on under that. Nothing resets either way.
#[test]
fn a_readers_fill_after_a_second_history_event_with_no_write_between_carries_on() {
    use crate::driver::core::Core;

    for written in [false, true] {
        let (mut server, image, offset) = source(129, 1);
        publish(&mut server, &image, offset, 1, None);
        let first = server.token(PATH).unwrap();
        server
            .history_event(crate::model::HistoryEvent::NewHistory)
            .unwrap();
        let second = server.token(PATH).unwrap();
        if written {
            let commit = encode_commit(
                CommitId {
                    lineage: LINEAGE,
                    position: Position(2),
                },
                &CommitRecord {
                    db_pages_after: 129,
                    pages: vec![(1, super::image(1, 0x5c))],
                },
            )
            .unwrap();
            server.foreign_append(PATH, &commit).unwrap();
        }
        let dir = TempDir::new("reader-two-events");
        let mut core = Core::new([1; 32]);
        let mut now = 0;
        let spec = crate::open::OpenSpec {
            access: crate::options::Access::Reader,
            ..owner_spec(dir.path(), 30_000)
        };
        let bound = open_core(&mut core, &mut server, spec, &mut now);
        assert_eq!(bound.handle.incarnation(), second, "written: {written}");
        assert_eq!(
            bound.handle.previous().map(|p| p.previous_incarnation),
            Some(first),
            "written: {written}"
        );

        server
            .history_event(crate::model::HistoryEvent::NewHistory)
            .unwrap();
        assert_eq!(
            inherited(&mut server).map(|i| i.previous_incarnation),
            Some(if written { second } else { first }),
            "written: {written}: the token the stream was last written under"
        );

        assert!(!present(&bound.handle, 129), "written: {written}");
        assert_eq!(
            fetch_core(&mut core, &mut server, &bound, &mut now, 2, |_| false),
            Ok(()),
            "written: {written}"
        );
        assert_eq!(bound.handle.reset(), None, "written: {written}");
        assert!(!any_reset(&mut core), "written: {written}: no reset");
        assert!(present(&bound.handle, 129), "written: {written}");
        let found = fs::read(bound.handle.generation.db()).unwrap();
        assert_eq!(
            &found[128 * PAGE..129 * PAGE],
            &image[128 * PAGE..129 * PAGE],
            "written: {written}"
        );
    }
}

/// A lazy reader bound after a restore (second, inheriting first up to the restored tail) and a
/// write under it caught up past that offset: those bytes are the second history's only. A later
/// restore of a backup of first taken past the reader's acknowledged offset names first, from an
/// offset the reader's bytes lie within, yet holds first's write there, not second's. The reader's
/// fill takes first only within what second inherited of it, so it resets `rewound` and installs
/// nothing.
#[test]
fn a_readers_fill_after_a_restore_of_the_token_before_past_what_it_inherited_resets_rewound() {
    use crate::driver::core::Core;

    let commit = |salt: u8| {
        encode_commit(
            CommitId {
                lineage: LINEAGE,
                position: Position(2),
            },
            &CommitRecord {
                db_pages_after: 129,
                pages: vec![(1, super::image(1, salt))],
            },
        )
        .unwrap()
    };
    let (mut server, image, offset) = source(129, 1);
    publish(&mut server, &image, offset, 1, None);
    let first = server.token(PATH).unwrap();
    let published = server.checkpoint();
    server.foreign_append(PATH, &commit(0x5c)).unwrap();
    let written = server.checkpoint();
    server
        .history_event(crate::model::HistoryEvent::Restore(published))
        .unwrap();
    let second = server.token(PATH).unwrap();
    let inherited_of_first = inherited(&mut server).unwrap();
    assert_eq!(inherited_of_first.previous_incarnation, first);
    let tail = server.foreign_append(PATH, &commit(0x6d)).unwrap();

    let dir = TempDir::new("reader-restore-past-inherited");
    let mut core = Core::new([1; 32]);
    let mut now = 0;
    let spec = crate::open::OpenSpec {
        access: crate::options::Access::Reader,
        ..owner_spec(dir.path(), 30_000)
    };
    let bound = open_core(&mut core, &mut server, spec, &mut now);
    assert_eq!(bound.handle.incarnation(), second);
    assert_eq!(bound.handle.previous(), Some(inherited_of_first));
    let acknowledged = bound.handle.log().unwrap().acknowledged_offset();
    assert!(inherited_of_first.offset < acknowledged);

    server
        .history_event(crate::model::HistoryEvent::Restore(written))
        .unwrap();
    let restored = inherited(&mut server).unwrap();
    assert_eq!(restored.previous_incarnation, first);
    assert!(acknowledged <= restored.offset, "{tail:?}");

    assert!(!present(&bound.handle, 129));
    assert_eq!(
        fetch_core(&mut core, &mut server, &bound, &mut now, 2, |_| false),
        Err(FetchError::Reset(crate::replicator::ResetKind::Rewound))
    );
    assert!(!present(&bound.handle, 129), "nothing installed");
}

/// Opens an owner of `server`'s stream lazily in `dir` on `core`, and closes it cleanly: every
/// claim and commit of it acknowledged, its generation sparse.
fn sparse_owner_closed(
    core: &mut crate::driver::core::Core,
    server: &mut ModelServer,
    dir: &TempDir,
    now: &mut u64,
) {
    use crate::driver::DriverEvent;
    use crate::driver::Holder;

    let bound = open_core(core, server, owner_spec(dir.path(), 30_000), now);
    assert!(bound.handle.fill.lock().unwrap().absent_pages() > 0);
    assert!(bound.handle.disconnect(Holder::Host), "the last connection");
    let ios = core.retire(bound.binding, *now);
    run_core(
        core,
        server,
        ios,
        now,
        |_| false,
        |core| {
            core.events_since(0)
                .0
                .iter()
                .any(|e| matches!(e, DriverEvent::Retired { binding } if *binding == bound.binding))
        },
    );
}

/// Reopens the owner in `dir` on `core` as open 2, with its own activation as every open has,
/// holding the requests `hold` matches; the open's outcome and the held requests.
fn reopen_owner(
    core: &mut crate::driver::core::Core,
    server: &mut ModelServer,
    dir: &TempDir,
    now: &mut u64,
    mut hold: impl FnMut(&Request) -> bool,
) -> (
    Option<Result<crate::driver::Bound, Arc<crate::open::OpenError>>>,
    Vec<crate::driver::HttpIo>,
) {
    use crate::driver::OpenId;

    let spec = crate::open::OpenSpec {
        activation: Activation([8; 16]),
        ..owner_spec(dir.path(), 30_000)
    };
    let ios = core.open(OpenId(2), spec, *now);
    let mut opened = None;
    let held_any = std::cell::Cell::new(false);
    let held = run_core(
        core,
        server,
        ios,
        now,
        |request| {
            let held = hold(request);
            held_any.set(held_any.get() || held);
            held
        },
        |core| {
            opened = opened.take().or_else(|| core.take_opened(OpenId(2)));
            opened.is_some() || held_any.get()
        },
    );
    (opened, held)
}

/// A commit of page 1 with `salt` at `position`, by another writer.
fn page_one_commit(position: u64, salt: u8) -> Vec<u8> {
    encode_commit(
        CommitId {
            lineage: LINEAGE,
            position: Position(position),
        },
        &CommitRecord {
            db_pages_after: 129,
            pages: vec![(1, super::image(1, salt))],
        },
    )
    .unwrap()
}

/// A sparse owner closes cleanly, and the stream moves to a history that inherits it and has a
/// snapshot past the generation's acknowledged offset: the reopen catches up to that snapshot
/// before it re-keys (packed snapshots: Re-key of a generation with absent pages, case 3). The
/// catch-up logs what it reads under the old token, so it does so only when the snapshot lies
/// within what the new history inherited: a commit and a snapshot under the old token before the
/// event re-key (`rekeyed`). A commit and a snapshot under the new token after the event lie past
/// it, bytes only the new history holds, so the reopen rebuilds and salvages instead.
#[test]
fn a_sparse_reopen_catches_up_before_its_rekey_only_within_the_inherited_offset() {
    use crate::driver::Attach;
    use crate::driver::core::Core;

    for beyond in [false, true] {
        let (mut server, mut image, offset) = source(129, 1);
        publish(&mut server, &image, offset, 1, None);
        let dir = TempDir::new("sparse-reopen-catch-up");
        let mut core = Core::new([1; 32]);
        let mut now = 0;
        sparse_owner_closed(&mut core, &mut server, &dir, &mut now);

        image[..PAGE].copy_from_slice(&super::image(1, 0x5c)[..]);
        if beyond {
            server
                .history_event(crate::model::HistoryEvent::NewHistory)
                .unwrap();
        }
        let tail = server
            .foreign_append(PATH, &page_one_commit(2, 0x5c))
            .unwrap();
        publish(&mut server, &image, tail, 2, None);
        if !beyond {
            server
                .history_event(crate::model::HistoryEvent::NewHistory)
                .unwrap();
        }
        let token = server.token(PATH).unwrap();
        let inherited = inherited(&mut server).unwrap();
        assert_eq!(tail <= inherited.offset, !beyond, "beyond: {beyond}");

        let (opened, _) = reopen_owner(&mut core, &mut server, &dir, &mut now, |_| false);
        let reopened = opened.unwrap().unwrap();
        assert_eq!(reopened.handle.incarnation(), token, "beyond: {beyond}");
        assert_eq!(reopened.handle.reset(), None, "beyond: {beyond}");
        if beyond {
            assert!(
                matches!(reopened.handle.attach, Attach::Built {
                    salvaged: Some(crate::salvage::Reason::HistoryChanged),
                    ..
                }),
                "{:?}",
                reopened.handle.attach
            );
        } else {
            assert_eq!(reopened.handle.attach, Attach::ReKeyed);
        }
    }
}

/// The catch-up before a sparse re-key at open has acknowledged a commit of the new history
/// (within what it inherited, so the old token's too) when a restore of the old token from before
/// that commit refuses its next read. The open decides again on what the catch-up acknowledged,
/// as a reopen after a crash would: the restored history lacks that commit, so the generation is
/// salvaged and rebuilt, never re-keyed onto it.
#[test]
fn a_sparse_reopens_catch_up_refused_midway_decides_on_what_it_acknowledged() {
    use crate::driver::Attach;
    use crate::driver::core::Core;

    let (mut server, mut image, offset) = source(129, 1);
    publish(&mut server, &image, offset, 1, None);
    let dir = TempDir::new("sparse-reopen-catch-up-refused");
    let mut core = Core::new([1; 32]);
    let mut now = 0;
    sparse_owner_closed(&mut core, &mut server, &dir, &mut now);

    // The owner's acknowledged tail, and two commits under the old token past it, the snapshot
    // past both. Each read of the catch-up returns one commit.
    let closed = server.checkpoint();
    let first = page_one_commit(2, 0x5c);
    server.foreign_append(PATH, &first).unwrap();
    let second = page_one_commit(3, 0x6d);
    let tail = server.foreign_append(PATH, &second).unwrap();
    image[..PAGE].copy_from_slice(&super::image(1, 0x6d)[..]);
    publish(&mut server, &image, tail, 3, None);
    server
        .history_event(crate::model::HistoryEvent::NewHistory)
        .unwrap();
    server.set_limits(crate::model::Limits {
        read_chunk: u64::try_from(first.len()).unwrap(),
        ..server.limits()
    });

    // The catch-up's second read is held: its first read and apply are done.
    let mut reads = 0;
    let (opened, held) = reopen_owner(&mut core, &mut server, &dir, &mut now, |request| {
        if matches!(request.target, Target::Read { .. }) {
            reads += 1;
        }
        reads == 2 && matches!(request.target, Target::Read { .. })
    });
    assert!(opened.is_none(), "the open waits on its catch-up");
    assert_eq!(held.len(), 1);

    server
        .history_event(crate::model::HistoryEvent::Restore(closed))
        .unwrap();
    let restored = server.token(PATH).unwrap();
    let ios = held
        .into_iter()
        .flat_map(|io| {
            let answer = server.handle(PATH, &io.request).received(&io.request);
            core.completed(io.id, answer, now)
        })
        .collect();
    let mut opened = None;
    run_core(
        &mut core,
        &mut server,
        ios,
        &mut now,
        |_| false,
        |core| {
            opened = opened
                .take()
                .or_else(|| core.take_opened(crate::driver::OpenId(2)));
            opened.is_some()
        },
    );
    let reopened = opened.unwrap().unwrap();
    assert_eq!(reopened.handle.incarnation(), restored);
    assert_eq!(reopened.handle.reset(), None);
    assert!(
        matches!(reopened.handle.attach, Attach::Built {
            salvaged: Some(crate::salvage::Reason::HistoryChanged),
            ..
        }),
        "{:?}",
        reopened.handle.attach
    );
}

/// What [`run_answering`] does with a request.
enum Answering {
    /// The server answers it.
    Server,
    /// It is never sent: it comes back from [`run_answering`].
    Hold,
    /// This answer, in the server's place.
    With(crate::wire::Exchange),
}

/// [`run_core`] with `answer` choosing, per request, the server's answer, another one, or none.
fn run_answering(
    core: &mut crate::driver::core::Core,
    server: &mut ModelServer,
    mut ios: Vec<crate::driver::Io>,
    now: &mut u64,
    mut answer: impl FnMut(&mut ModelServer, &Request) -> Answering,
    mut done: impl FnMut(&mut crate::driver::core::Core) -> bool,
) -> Vec<crate::driver::HttpIo> {
    use crate::driver::Io;
    let mut held = Vec::new();
    loop {
        while let Some(io) = ios.pop() {
            let next = match io {
                Io::Http(io) => match answer(server, &io.request) {
                    Answering::Hold => {
                        held.push(io);
                        continue;
                    }
                    Answering::Server => {
                        let exchange = server.handle(PATH, &io.request).received(&io.request);
                        core.completed(io.id, exchange, *now)
                    }
                    Answering::With(exchange) => core.completed(io.id, exchange, *now),
                },
                Io::Disk(io) => core.disk_done(io.id, io.job.run(), *now),
            };
            ios.extend(next);
        }
        if done(core) {
            return held;
        }
        assert!(*now < 600_000, "the core never got there");
        *now += 100;
        ios.extend(core.tick(*now));
    }
}

/// The server's answers to `held`, handed to `core`: the requests that follow.
fn answer_held(
    core: &mut crate::driver::core::Core,
    server: &mut ModelServer,
    held: Vec<crate::driver::HttpIo>,
    now: u64,
) -> Vec<crate::driver::Io> {
    held.into_iter()
        .flat_map(|io| {
            let exchange = server.handle(PATH, &io.request).received(&io.request);
            core.completed(io.id, exchange, now)
        })
        .collect()
}

/// A request for `segment` of `bound`: the requests it sends and where its result arrives.
fn fetch_started(
    core: &mut crate::driver::core::Core,
    bound: &crate::driver::Bound,
    segment: u32,
    now: u64,
) -> (
    Vec<crate::driver::Io>,
    std::sync::mpsc::Receiver<Result<(), FetchError>>,
) {
    let (send, recv) = std::sync::mpsc::channel();
    let ios = core.fetch_page(
        bound.binding,
        Arc::clone(&bound.handle),
        Arc::from(URL),
        segment,
        send,
        now,
    );
    (ios, recv)
}

/// Two history events with a write between them (A to C, a commit under C by another writer, C
/// to D): D's HEAD names C, so it cannot show that D inherits A. An owner's fills that meet it never
/// reset the binding: they ask the replicator, which sends one probe read from its tail however
/// many fills ask, and wait on their recheck backoff. The probe's `412` sends the replicator's own
/// HEAD, which does not inherit the generation and resets it `rewound`; the waiting fills then fail
/// with that reset, and nothing is installed.
#[test]
fn an_owners_fills_leave_a_history_they_cannot_decide_to_one_probe_of_its_replicator() {
    use crate::driver::core::Core;
    use crate::replicator::ResetKind;

    let (mut server, image, offset) = source(193, 1);
    publish(&mut server, &image, offset, 1, None);
    let dir = TempDir::new("owner-fill-history-check");
    let mut core = Core::new([1; 32]);
    let mut now = 0;
    let bound = open_core(
        &mut core,
        &mut server,
        owner_spec(dir.path(), 30_000),
        &mut now,
    );
    assert_eq!(
        fetch_core(&mut core, &mut server, &bound, &mut now, 1, |_| false),
        Ok(())
    );
    server
        .history_event(crate::model::HistoryEvent::NewHistory)
        .unwrap();
    let between = server.token(PATH).unwrap();
    server
        .foreign_append(PATH, &page_one_commit(2, 0x5c))
        .unwrap();
    server
        .history_event(crate::model::HistoryEvent::NewHistory)
        .unwrap();
    assert_eq!(
        inherited(&mut server).map(|i| i.previous_incarnation),
        Some(between)
    );

    let (mut ios, second) = fetch_started(&mut core, &bound, 2, now);
    let (more, third) = fetch_started(&mut core, &bound, 3, now);
    ios.extend(more);
    let heads = std::cell::Cell::new(0);
    let held = run_answering(
        &mut core,
        &mut server,
        ios,
        &mut now,
        |_, request| {
            if matches!(request.target, Target::Read { .. }) {
                return Answering::Hold;
            }
            if request.method == Method::Head {
                heads.set(heads.get() + 1);
            }
            Answering::Server
        },
        |_| heads.get() >= 4,
    );
    assert_eq!(held.len(), 1, "one probe read, however many fills asked");
    assert_eq!(bound.handle.reset(), None, "no fill reset the binding");
    assert!(second.try_recv().is_err() && third.try_recv().is_err());

    let ios = answer_held(&mut core, &mut server, held, now);
    let mut results = Vec::new();
    run_core(
        &mut core,
        &mut server,
        ios,
        &mut now,
        |_| false,
        |_| {
            results.extend(second.try_recv().ok());
            results.extend(third.try_recv().ok());
            results.len() == 2
        },
    );
    assert_eq!(bound.handle.reset(), Some(ResetKind::Rewound));
    for result in results {
        assert_eq!(result, Err(FetchError::Reset(ResetKind::Rewound)));
    }
    assert!(!present(&bound.handle, 129));
}

/// An owner's fill whose HEAD names a history it cannot show inheriting asks the replicator, whose
/// own HEAD finds the history inheriting the generation and re-keys it. The fill then goes on under
/// the binding's new token (a sparse re-key's donor starts it again under that token), and the
/// read completes with no action of the application. (The fill's first HEAD is answered here as if
/// from a chain whose previous token the fill never held.)
#[test]
fn an_owners_fill_completes_once_its_replicator_rekeys_the_binding() {
    use crate::driver::core::Core;

    let (mut server, image, offset) = source(129, 1);
    publish(&mut server, &image, offset, 1, None);
    let dir = TempDir::new("owner-fill-waits-for-rekey");
    let mut core = Core::new([1; 32]);
    let mut now = 0;
    let bound = open_core(
        &mut core,
        &mut server,
        owner_spec(dir.path(), 30_000),
        &mut now,
    );
    assert_eq!(
        fetch_core(&mut core, &mut server, &bound, &mut now, 1, |_| false),
        Ok(())
    );
    let before = bound.handle.incarnation();
    server
        .history_event(crate::model::HistoryEvent::NewHistory)
        .unwrap();
    let token = server.token(PATH).unwrap();

    let unseen = Incarnation::try_from((1 << 52) | 0xdead).unwrap();
    let (ios, recv) = fetch_started(&mut core, &bound, 2, now);
    let mut first_head = true;
    let mut served = None;
    let held = run_answering(
        &mut core,
        &mut server,
        ios,
        &mut now,
        |server, request| {
            if request.method != Method::Head || !std::mem::take(&mut first_head) {
                return Answering::Server;
            }
            let mut exchange = server.handle(PATH, request).received(request);
            if let crate::wire::Exchange::Answered(answer) = &mut exchange
                && let Ok(crate::wire::Typed::Head {
                    stream: Some(head), ..
                }) = &mut answer.typed
            {
                let offset = head.inherited().unwrap().offset;
                *head = head
                    .with_inherited(Some(ursula_headers::Inherited {
                        previous_incarnation: unseen,
                        offset,
                    }))
                    .unwrap();
            }
            Answering::With(exchange)
        },
        |_| {
            served = served.take().or_else(|| recv.try_recv().ok());
            served.is_some()
        },
    );
    assert!(held.is_empty());
    assert!(
        !first_head,
        "the fill's first HEAD was answered from the unseen chain"
    );
    assert_eq!(served, Some(Ok(())));
    assert_ne!(token, before);
    assert_eq!(bound.handle.incarnation(), token, "the replicator re-keyed");
    assert_eq!(bound.handle.reset(), None);
    assert!(present(&bound.handle, 129));
    let found = fs::read(bound.handle.generation.db()).unwrap();
    assert_eq!(
        &found[128 * PAGE..129 * PAGE],
        &image[128 * PAGE..129 * PAGE]
    );
}

/// An owner's fill meets a history it cannot decide while the replicator has an append out: the
/// replicator sends no probe, since the append meets the change itself. Its `412` sends the
/// replicator's HEAD, which resets the binding `rewound`, and the waiting fill fails with it.
#[test]
fn an_owners_fill_leaves_the_history_to_the_append_its_replicator_has_out() {
    use crate::driver::core::Core;
    use crate::replicator::ResetKind;

    let (mut server, image, offset) = source(129, 1);
    publish(&mut server, &image, offset, 1, None);
    let dir = TempDir::new("owner-fill-append-out");
    let mut core = Core::new([1; 32]);
    let mut now = 0;
    let bound = open_core(
        &mut core,
        &mut server,
        owner_spec(dir.path(), 30_000),
        &mut now,
    );
    assert_eq!(
        fetch_core(&mut core, &mut server, &bound, &mut now, 1, |_| false),
        Ok(())
    );
    // A commit whose append goes out and stays out.
    let ios = log_commit(&mut core, &bound, 129, now);
    let mut appends = run_answering(
        &mut core,
        &mut server,
        ios,
        &mut now,
        |_, request| {
            if request.method == Method::Post {
                Answering::Hold
            } else {
                Answering::Server
            }
        },
        |_| true,
    );
    assert_eq!(appends.len(), 1, "the append is out");

    server
        .history_event(crate::model::HistoryEvent::NewHistory)
        .unwrap();
    server
        .foreign_append(PATH, &page_one_commit(2, 0x5c))
        .unwrap();
    server
        .history_event(crate::model::HistoryEvent::NewHistory)
        .unwrap();

    let (ios, recv) = fetch_started(&mut core, &bound, 2, now);
    let heads = std::cell::Cell::new(0);
    let mut reads = 0;
    let held = run_answering(
        &mut core,
        &mut server,
        ios,
        &mut now,
        |_, request| {
            if matches!(request.target, Target::Read { .. }) {
                reads += 1;
                return Answering::Hold;
            }
            if request.method == Method::Post {
                return Answering::Hold;
            }
            if request.method == Method::Head {
                heads.set(heads.get() + 1);
            }
            Answering::Server
        },
        |_| heads.get() >= 2,
    );
    assert_eq!(reads, 0, "no probe beside the append");
    assert_eq!(bound.handle.reset(), None);
    assert!(recv.try_recv().is_err(), "the fill waits");
    appends.extend(held);

    let ios = answer_held(&mut core, &mut server, appends, now);
    let mut served = None;
    run_core(
        &mut core,
        &mut server,
        ios,
        &mut now,
        |_| false,
        |_| {
            served = served.take().or_else(|| recv.try_recv().ok());
            served.is_some()
        },
    );
    assert_eq!(served, Some(Err(FetchError::Reset(ResetKind::Rewound))));
    assert_eq!(bound.handle.reset(), Some(ResetKind::Rewound));
    assert!(!present(&bound.handle, 129));
}

/// A lazy reader meets two history events with a write between them, whether the chain inherits
/// what it read (an accepted loss that lost nothing) or not (a restore to before a commit it read).
/// Its fill's HEAD names a previous token it never held, so it cannot tell which: it resets the
/// reader `stale`, never `rewound`. The reopen builds from the current history with nothing of the
/// refused binding (its generation, its index, its tokens) and reads.
#[test]
fn a_readers_fill_after_a_chain_it_cannot_see_through_resets_stale_and_the_reopen_reads() {
    use crate::driver::Holder;
    use crate::driver::OpenId;
    use crate::driver::core::Core;
    use crate::replicator::ResetKind;

    for inherits in [true, false] {
        let (mut server, image, offset) = source(129, 1);
        publish(&mut server, &image, offset, 1, None);
        let published = server.checkpoint();
        if !inherits {
            server
                .foreign_append(PATH, &page_one_commit(2, 0x5c))
                .unwrap();
        }
        let dir = TempDir::new("reader-chain-stale");
        let mut core = Core::new([1; 32]);
        let mut now = 0;
        let spec = || crate::open::OpenSpec {
            access: crate::options::Access::Reader,
            ..owner_spec(dir.path(), 30_000)
        };
        let bound = open_core(&mut core, &mut server, spec(), &mut now);
        let first = bound.handle.incarnation();
        server
            .history_event(if inherits {
                crate::model::HistoryEvent::NewHistory
            } else {
                crate::model::HistoryEvent::Restore(published)
            })
            .unwrap();
        let between = server.token(PATH).unwrap();
        server
            .foreign_append(PATH, &page_one_commit(2, 0x6d))
            .unwrap();
        server
            .history_event(crate::model::HistoryEvent::NewHistory)
            .unwrap();
        let token = server.token(PATH).unwrap();
        assert_eq!(
            inherited(&mut server).map(|i| i.previous_incarnation),
            Some(between),
            "inherits: {inherits}"
        );
        assert_ne!(between, first);

        assert!(!present(&bound.handle, 129));
        assert_eq!(
            fetch_core(&mut core, &mut server, &bound, &mut now, 2, |_| false),
            Err(FetchError::Stale),
            "inherits: {inherits}"
        );
        assert_eq!(bound.handle.reset(), Some(ResetKind::Stale));
        assert!(!present(&bound.handle, 129));
        // A reset binding: its last connection releases its root.
        bound.handle.disconnect(Holder::Host);

        let ios = core.open(OpenId(2), spec(), now);
        let mut opened = None;
        run_core(
            &mut core,
            &mut server,
            ios,
            &mut now,
            |_| false,
            |core| {
                opened = opened.take().or_else(|| core.take_opened(OpenId(2)));
                opened.is_some()
            },
        );
        let reopened = opened.unwrap().unwrap();
        assert!(reopened.handle.connect(Holder::Host).is_some());
        assert_eq!(reopened.handle.incarnation(), token, "inherits: {inherits}");
        assert_ne!(reopened.handle.generation.dir, bound.handle.generation.dir);
        assert!(
            reopened
                .handle
                .fill
                .lock()
                .unwrap()
                .index
                .as_ref()
                .is_none_or(|c| c.token == token)
        );
        assert_eq!(
            fetch_core(&mut core, &mut server, &reopened, &mut now, 2, |_| false),
            Ok(()),
            "inherits: {inherits}"
        );
        assert_eq!(reopened.handle.reset(), None);
        let found = fs::read(reopened.handle.generation.db()).unwrap();
        assert_eq!(
            &found[128 * PAGE..129 * PAGE],
            &image[128 * PAGE..129 * PAGE],
            "inherits: {inherits}"
        );
    }
}

/// A database restored from a 0.11 backup: its stream's visible snapshot is a `USS3` body of one
/// image, as 0.11's extension wrote it. A 0.12 owner builds it whole (no page map, no absent page,
/// the image's pages). Its next snapshot, of a generation with no page map and so no reference,
/// publishes a `USS4` index, and a fresh reader then opens the database packed, fetching an absent
/// page lazily.
#[test]
fn a_0_11_uss3_snapshot_opens_whole_and_the_next_snapshot_is_packed() {
    use std::sync::Mutex;

    use crate::driver::Attach;
    use crate::driver::OpenId;
    use crate::driver::core::Core;

    let (mut server, image, offset) = source(129, 1);
    let fields = SnapshotFields {
        offset,
        epoch: epoch(1),
        last: CommitId {
            lineage: LINEAGE,
            position: Position(1),
        },
    };
    let body = crate::codec::snapshot_v3::encode_body(&fields, &image).unwrap();
    let mut digest = SnapshotDigester::new(CONTENT_TYPE);
    digest.update(&body);
    let request = Request {
        content_type: Some(CONTENT_TYPE.into()),
        snapshot_digest: Some(digest.finalize()),
        body: Arc::from(body),
        ..Request::new(Method::Put, Target::Snapshot { offset })
    };
    assert!(server.handle(PATH, &request).status < 300);

    let dir = TempDir::new("uss3-owner");
    let mut core = Core::new([1; 32]);
    let mut now = 0;
    let bound = open_core(
        &mut core,
        &mut server,
        owner_spec(dir.path(), 30_000),
        &mut now,
    );
    assert!(
        matches!(bound.handle.attach, Attach::Built { snapshot: Some(at), .. } if at == offset),
        "{:?}",
        bound.handle.attach
    );
    assert_eq!(bound.handle.fill.lock().unwrap().absent_pages(), 0);
    let map = crate::lazy::load_map(
        &bound.handle.generation.db(),
        bound.handle.generation.lineage,
    )
    .unwrap();
    assert!(map.is_none(), "a whole generation has no page map");
    let db = fs::read(bound.handle.generation.db()).unwrap();
    assert_eq!(db.len(), image.len());
    assert_eq!(&db[PAGE..], &image[PAGE..]);
    assert!(marker::is_marked(
        &db[..marker::LEN],
        bound.handle.generation.lineage
    ));

    // The owner's next snapshot, as its snapshot thread publishes it from this generation.
    struct Inline<'a>(Mutex<&'a mut ModelServer>);
    impl crate::transport::Transport for Inline<'_> {
        fn send(
            &self,
            request: &Request,
            _attempt: crate::transport::Attempt,
        ) -> crate::wire::Exchange {
            let mut server = self.0.lock().unwrap();
            server.handle(PATH, request).received(request)
        }
    }
    let tail = Offset::from_u64(server.frames(PATH).unwrap().len() as u64);
    let next = SnapshotFields {
        offset: tail,
        ..fields
    };
    let token = server.token(PATH).unwrap();
    {
        let transport = Inline(Mutex::new(&mut server));
        let snapper = crate::snapshotter::Snapper::default();
        let spool = TempDir::new("uss3-owner-spool");
        crate::snapshotter::packed::publish(
            &crate::snapshotter::Remote {
                transport: &transport,
                snapper: &snapper,
                cluster_id: "cluster",
                incarnation: token,
            },
            spool.path(),
            next,
            129,
            map.as_ref(),
            u64::MAX,
            |first, count| {
                Ok(image[first as usize * PAGE..(first + count) as usize * PAGE].to_vec())
            },
            || Ok(()),
            |_snapshot| Ok(()),
        )
        .unwrap();
    }
    let read = Request::new(Method::Get, Target::Snapshot { offset: tail });
    let latest = server.handle(PATH, &read).received(&read);
    let crate::wire::Exchange::Answered(answer) = latest else {
        panic!("no answer to the snapshot read");
    };
    assert_eq!(&answer.body[..4], b"USS4", "the next snapshot is packed");

    let reader_dir = TempDir::new("uss3-reader");
    let spec = crate::open::OpenSpec {
        access: crate::options::Access::Reader,
        ..owner_spec(reader_dir.path(), 30_000)
    };
    let ios = core.open(OpenId(2), spec, now);
    let mut opened = None;
    run_core(
        &mut core,
        &mut server,
        ios,
        &mut now,
        |_| false,
        |core| {
            opened = opened.take().or_else(|| core.take_opened(OpenId(2)));
            opened.is_some()
        },
    );
    let reader = opened.unwrap().unwrap();
    assert!(reader.handle.connect(crate::driver::Holder::Host).is_some());
    assert!(
        reader.handle.fill.lock().unwrap().absent_pages() > 0,
        "opened lazily"
    );
    assert!(!present(&reader.handle, 129));
    assert_eq!(
        fetch_core(&mut core, &mut server, &reader, &mut now, 2, |_| false),
        Ok(())
    );
    let found = fs::read(reader.handle.generation.db()).unwrap();
    assert_eq!(
        &found[128 * PAGE..129 * PAGE],
        &image[128 * PAGE..129 * PAGE]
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

/// One start of release 0.11 in the folder, after a rollback: it replays the log into the db and
/// appends a BASE, as this line does for a generation with no page map, and leaves the map as it
/// was. The server then refuses it, so it acknowledges and trims nothing.
fn one_start_of_0_11(generation: &crate::generation::Generation) {
    let map = crate::lazy::map_path(&generation.db());
    let aside = map.with_extension("aside");
    fs::rename(&map, &aside).unwrap();
    drop(materialize(generation).unwrap());
    fs::rename(&aside, &map).unwrap();
}

// A commit only the log holds when the process dies, then one start of release 0.11, which knows
// no page map. Catches a fill that puts the snapshot's older image over the commit's page, and a
// next snapshot that takes the commit's segment from its reference, also when every page is local.
#[test]
fn a_start_of_release_0_11_leaves_no_commit_out_of_the_page_map() {
    for (local, acknowledged) in [(false, false), (false, true), (true, false), (true, true)] {
        let (mut server, mut expected, offset) = source(130, 6);
        publish(&mut server, &expected, offset, 1, None);
        expected[..marker::LEN].copy_from_slice(&marker::mark(LINEAGE));
        let dir = TempDir::new("start-of-0-11");
        let (root, lazy) = build(&mut server, &dir);
        let generation = lazy.m.generation.clone();
        let path = crate::lazy::map_path(&generation.db());
        let cache = handle(Arc::clone(&root), lazy, server.token(PATH).unwrap());
        if local {
            assert_pages(&mut server, &cache, &expected);
            let cached = cache.fill.lock().unwrap();
            cached.map.as_ref().unwrap().write_atomic(&path).unwrap();
        }
        drop(cache);

        let mut m = materialize(&generation).unwrap();
        let position = m.log.next_position();
        let tail = Box::new([233; PAGE]);
        expected[64 * PAGE..65 * PAGE].copy_from_slice(tail.as_slice());
        let frame = encode_commit(
            CommitId {
                lineage: LINEAGE,
                position,
            },
            &CommitRecord {
                db_pages_after: 130,
                pages: vec![(65, tail)],
            },
        )
        .unwrap();
        let end = acknowledged.then(|| server.foreign_append(PATH, &frame).unwrap());
        m.log.append(&RecordBody::Commit { frame }).unwrap();
        if let Some(acked_offset) = end {
            m.log
                .append(&RecordBody::Ack {
                    acked: position,
                    acked_offset,
                    log_bytes: 0,
                })
                .unwrap();
        }
        m.log.sync().unwrap();
        drop(m);
        one_start_of_0_11(&generation);

        let stale = crate::lazy::load_map(&generation.db(), LINEAGE)
            .unwrap()
            .unwrap();
        assert_eq!(stale.is_present(65), local, "0.11 changed the page map");

        let m = materialize(&generation).unwrap();
        // The BASE that 0.11 appended, and no commit.
        let after = m.recovered.after_base();
        let commits = after.filter(|r| matches!(r.body, RecordBody::Commit { .. }));
        assert_eq!(commits.count(), 0, "0.11 left the log as it was");
        let map = crate::lazy::load_map(&generation.db(), LINEAGE)
            .unwrap()
            .unwrap();
        assert!(map.is_present(65));
        assert!(map.last_written[1] > map.reference.unwrap().position);
        assert_eq!(map.is_present(66), local, "a hole must still be filled");
        let cache = rebound(root, m, server.token(PATH).unwrap());
        assert_pages(&mut server, &cache, &expected);
    }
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
