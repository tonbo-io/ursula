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
    let mut fill = Fill::new(
        Arc::clone(handle),
        Arc::from("http://model/v1/stream/db"),
        segment,
        0,
    )?;
    if future {
        fill.ignore_ack_bound();
    }
    let mut step = fill.next();
    for _ in 0..10000 {
        step = match step {
            Step::Send(request, _) => {
                fill.answered(server.handle(PATH, &request).received(&request), 0)
            }
            Step::Disk(job) => fill.disk_done(job.run(), 0),
            Step::Done(result) => return result,
            Step::Wait { .. } => panic!("unexpected retry"),
        }
    }
    panic!("fill did not finish")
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
        let mut changed = image.clone();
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
        publish(&mut server, &changed, end, 2, Some(offset));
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
    crate::lazy::decode_segment(&entry, &corrupt).unwrap_err();
    let changed_crc = Segment {
        crc: crc32c::crc32c(&corrupt),
        ..entry
    };
    assert!(
        crate::lazy::decode_segment(&changed_crc, &corrupt).is_err(),
        "zstd checksum is checked even when crc32c matches"
    );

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
    assert!(crate::lazy::install(&mut map, &readonly, 0, &image[..PAGE]).is_err());
    assert!(!map.is_present(1));
}
