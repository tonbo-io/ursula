//! Packed snapshots (docs/architecture/packed-snapshots.md): the apply rules
//! of `StagePacks`, `ExpirePendingPacks`, `ReleasePendingPacks` and
//! `PublishSnapshotPacked`, which
//! replicas must agree on, and the bytes they release.

use super::*;
use crate::model::PackBody;
use crate::model::PackRef;

const BUCKET: &str = "packs";
const OCTET: &str = "application/octet-stream";
const GRACE: u64 = super::cold::RETENTION_COLD_GC_GRACE_MS;
/// A part staging time after the floor's margin in every test.
const LATE_PART_MS: u64 = 1_000_000_000;

fn stream() -> BucketStreamId {
    BucketStreamId::new(BUCKET, "db")
}

fn fresh_machine() -> StreamStateMachine {
    let mut machine = StreamStateMachine::with_genesis(std::num::NonZeroU64::MIN);
    machine.apply(StreamCommand::CreateBucket {
        bucket_id: BUCKET.to_owned(),
    });
    let response = machine.apply(StreamCommand::CreateStream {
        stream_id: stream(),
        content_type: OCTET.to_owned(),
        initial_payload: bytes::Bytes::from_static(b"abcd"),
        close_after: false,
        stream_seq: None,
        stream_ttl_seconds: None,
        stream_expires_at_ms: None,
        now_ms: 1,
    });
    assert!(
        matches!(response, StreamResponse::Created { .. }),
        "{response:?}"
    );
    machine
}

fn key(n: u32) -> String {
    format!("{n:032x}")
}

fn object_pack(id: &str, size: u64) -> PackRef {
    PackRef {
        id: id.to_owned(),
        body: PackBody::Object(ExternalPayloadRef {
            s3_path: format!("_packs/{id}.bin"),
            payload_len: size,
            object_size: size,
        }),
    }
}

fn stage(
    machine: &mut StreamStateMachine,
    batch: &str,
    packs: Vec<PackRef>,
    oldest_part_ms: u64,
    now_ms: u64,
) -> StreamResponse {
    machine.apply(StreamCommand::StagePacks {
        stream_id: stream(),
        batch: batch.to_owned(),
        packs,
        oldest_part_ms,
        now_ms,
    })
}

/// A packed publish whose inline index is `index-{tag}`, keyed by its
/// digest.
fn publish(
    machine: &mut StreamStateMachine,
    offset: u64,
    tag: &str,
    base: Option<u64>,
    pack_ids: &[&str],
    now_ms: u64,
) -> StreamResponse {
    let index = format!("index-{tag}");
    let digest = super::snapshot_digest(OCTET, index.as_bytes());
    publish_keyed(machine, offset, &index, &digest, base, pack_ids, now_ms)
}

fn publish_keyed(
    machine: &mut StreamStateMachine,
    offset: u64,
    index: &str,
    digest: &str,
    base: Option<u64>,
    pack_ids: &[&str],
    now_ms: u64,
) -> StreamResponse {
    machine.apply(StreamCommand::PublishSnapshotPacked {
        stream_id: stream(),
        snapshot_offset: offset,
        content_type: OCTET.to_owned(),
        index: bytes::Bytes::from(index.to_owned()),
        index_object: None,
        digest: digest.to_owned(),
        base,
        pack_ids: pack_ids.iter().map(|id| (*id).to_owned()).collect(),
        now_ms,
        expected_incarnation: None,
    })
}

fn append(machine: &mut StreamStateMachine, now_ms: u64) {
    let response = machine.apply(StreamCommand::Append {
        stream_id: stream(),
        content_type: Some(OCTET.to_owned()),
        payload: bytes::Bytes::from_static(b"ef"),
        close_after: false,
        stream_seq: None,
        producer: None,
        now_ms,
    });
    assert!(
        matches!(response, StreamResponse::Appended { .. }),
        "{response:?}"
    );
}

fn code(response: &StreamResponse) -> Option<StreamErrorCode> {
    match response {
        StreamResponse::Error { code, .. } => Some(*code),
        _ => None,
    }
}

/// The bound a `PendingPacksLimit` refusal names: `true` for the bytes.
fn names_bytes(response: &StreamResponse) -> bool {
    match response {
        StreamResponse::Error { context, .. } => {
            context.contains(&StreamErrorContext::PendingPackBytes)
        }
        _ => false,
    }
}

fn staged(ids: &[&str]) -> StreamResponse {
    StreamResponse::PacksStaged {
        pack_ids: ids.iter().map(|id| (*id).to_owned()).collect(),
    }
}

fn gc_paths(machine: &StreamStateMachine) -> Vec<(String, u64)> {
    machine
        .pending_cold_gc_batch(64)
        .into_iter()
        .flat_map(|entry| match entry.target {
            ColdGcTarget::Paths(paths) => paths
                .into_iter()
                .map(|path| (path, entry.not_before_ms))
                .collect(),
            ColdGcTarget::Stream(_) => Vec::new(),
        })
        .collect()
}

fn pending_ids(machine: &StreamStateMachine) -> Vec<String> {
    machine
        .stream_slot(&stream())
        .expect("stream")
        .packs
        .pending
        .iter()
        .map(|pending| pending.pack.id.clone())
        .collect()
}

fn visible_ids(machine: &StreamStateMachine) -> Vec<String> {
    machine
        .stream_slot(&stream())
        .expect("stream")
        .visible_snapshot
        .as_ref()
        .map(|visible| visible.packs.iter().map(|pack| pack.id.clone()).collect())
        .unwrap_or_default()
}

#[test]
fn a_batch_answers_its_repeat_while_pending_and_consumed_after_publish() {
    let mut machine = fresh_machine();
    let packs = vec![object_pack("p1", 100), object_pack("p2", 50)];
    assert_eq!(
        stage(&mut machine, &key(1), packs, LATE_PART_MS, 20),
        staged(&["p1", "p2"])
    );
    // A repeat answers the ids state holds and releases its own objects.
    let retry = vec![object_pack("r1", 100), object_pack("r2", 50)];
    assert_eq!(
        stage(&mut machine, &key(1), retry, LATE_PART_MS, 21),
        staged(&["p1", "p2"])
    );
    assert_eq!(gc_paths(&machine), vec![
        ("_packs/r1.bin".to_owned(), 21 + GRACE),
        ("_packs/r2.bin".to_owned(), 21 + GRACE),
    ]);
    assert_eq!(pending_ids(&machine), ["p1", "p2"]);
    // Pending packs count in the stream's snapshot bytes.
    assert_eq!(machine.snapshot_bytes_by_bucket().get(BUCKET), Some(&150));

    let response = publish(&mut machine, 4, "d1", None, &["p2", "p1"], 30);
    assert!(
        matches!(response, StreamResponse::SnapshotPublished { .. }),
        "{response:?}"
    );
    assert!(pending_ids(&machine).is_empty());
    assert_eq!(visible_ids(&machine), ["p2", "p1"]);
    let index_len = u64::try_from("index-d1".len()).expect("fits");
    assert_eq!(
        machine.snapshot_bytes_by_bucket().get(BUCKET),
        Some(&(150 + index_len))
    );
    // The batch is consumed: its key never stages again.
    assert_eq!(
        code(&stage(
            &mut machine,
            &key(1),
            vec![object_pack("p3", 1)],
            LATE_PART_MS,
            31
        )),
        Some(StreamErrorCode::PackBatchConsumed)
    );
    // The publish answers its repeat by its key, though its packs moved and
    // whatever index bytes the repeat carries.
    let key_digest = super::snapshot_digest(OCTET, b"index-d1");
    assert!(matches!(
        publish_keyed(
            &mut machine,
            4,
            "other bytes",
            &key_digest,
            None,
            &["p2", "p1"],
            32
        ),
        StreamResponse::SnapshotPublished { .. }
    ));
    // Every pack object is referenced by state.
    let refs = machine.stream_referenced_cold_paths(&stream());
    assert!(refs.contains(&"_packs/p1.bin".to_owned()), "{refs:?}");
    assert!(refs.contains(&"_packs/p2.bin".to_owned()), "{refs:?}");

    // A group snapshot carries packs, pending packs and the ring.
    stage(
        &mut machine,
        &key(2),
        vec![object_pack("p4", 7)],
        LATE_PART_MS,
        33,
    );
    let restored = StreamStateMachine::restore(machine.snapshot()).expect("restore");
    assert_eq!(restored.snapshot(), machine.snapshot());
}

#[test]
fn a_repeat_without_packs_learns_its_receipt_or_consumed_key() {
    // A repeat whose parts the first attempt deleted proposes no packs.
    let mut machine = fresh_machine();
    assert_eq!(
        code(&stage(&mut machine, &key(1), Vec::new(), 0, 20)),
        Some(StreamErrorCode::InvalidSnapshot)
    );
    stage(
        &mut machine,
        &key(1),
        vec![object_pack("p1", 1), object_pack("p2", 1)],
        LATE_PART_MS,
        21,
    );
    assert_eq!(
        stage(&mut machine, &key(1), Vec::new(), 0, 22),
        staged(&["p1", "p2"])
    );
    assert_eq!(pending_ids(&machine), ["p1", "p2"]);
    assert!(gc_paths(&machine).is_empty());
    publish(&mut machine, 4, "d1", None, &["p1", "p2"], 30);
    assert_eq!(
        code(&stage(&mut machine, &key(1), Vec::new(), 0, 31)),
        Some(StreamErrorCode::PackBatchConsumed)
    );
}

#[test]
fn a_new_inline_index_must_match_its_digest() {
    let mut machine = fresh_machine();
    stage(
        &mut machine,
        &key(1),
        vec![object_pack("p1", 1)],
        LATE_PART_MS,
        20,
    );
    let wrong = super::snapshot_digest(OCTET, b"something else");
    assert_eq!(
        code(&publish_keyed(
            &mut machine,
            4,
            "index-d1",
            &wrong,
            None,
            &["p1"],
            30
        )),
        Some(StreamErrorCode::InvalidSnapshot)
    );
    assert_eq!(pending_ids(&machine), ["p1"]);
}

#[test]
fn a_partly_published_batch_is_consumed() {
    let mut machine = fresh_machine();
    stage(
        &mut machine,
        &key(1),
        vec![object_pack("p1", 1), object_pack("p2", 1)],
        LATE_PART_MS,
        20,
    );
    publish(&mut machine, 4, "d1", None, &["p1"], 30);
    assert_eq!(pending_ids(&machine), ["p2"]);
    assert_eq!(
        code(&stage(
            &mut machine,
            &key(1),
            vec![object_pack("x", 1), object_pack("y", 1)],
            LATE_PART_MS,
            31
        )),
        Some(StreamErrorCode::PackBatchConsumed)
    );
}

#[test]
fn a_publish_keeps_packs_of_its_base_and_releases_the_rest_after_the_grace() {
    let mut machine = fresh_machine();
    stage(
        &mut machine,
        &key(1),
        vec![object_pack("p1", 1), object_pack("p2", 1)],
        LATE_PART_MS,
        20,
    );
    publish(&mut machine, 4, "d1", None, &["p1", "p2"], 30);
    append(&mut machine, 31);
    stage(
        &mut machine,
        &key(2),
        vec![object_pack("p3", 1)],
        LATE_PART_MS,
        32,
    );

    // Keeping a pack needs the base.
    assert_eq!(
        code(&publish(&mut machine, 6, "d2", None, &["p1", "p3"], 40)),
        Some(StreamErrorCode::InvalidSnapshot)
    );
    // A stale base conflicts and names the latest.
    let stale = publish(&mut machine, 6, "d2", Some(2), &["p1", "p3"], 40);
    assert_eq!(code(&stale), Some(StreamErrorCode::SnapshotConflict));
    // A pack that is neither pending nor kept conflicts.
    assert_eq!(
        code(&publish(
            &mut machine,
            6,
            "d2",
            Some(4),
            &["p1", "gone"],
            40
        )),
        Some(StreamErrorCode::SnapshotConflict)
    );
    // A repeated pack id is malformed.
    assert_eq!(
        code(&publish(&mut machine, 6, "d2", Some(4), &["p1", "p1"], 40)),
        Some(StreamErrorCode::InvalidSnapshot)
    );
    assert!(gc_paths(&machine).is_empty());

    let response = publish(&mut machine, 6, "d2", Some(4), &["p1", "p3"], 40);
    assert!(
        matches!(response, StreamResponse::SnapshotPublished { .. }),
        "{response:?}"
    );
    assert_eq!(visible_ids(&machine), ["p1", "p3"]);
    assert_eq!(gc_paths(&machine), vec![(
        "_packs/p2.bin".to_owned(),
        40 + GRACE
    )]);

    // A plain publish releases every pack.
    append(&mut machine, 41);
    machine.apply(StreamCommand::PublishSnapshot {
        stream_id: stream(),
        snapshot_offset: 8,
        content_type: OCTET.to_owned(),
        payload: bytes::Bytes::from_static(b"plain"),
        now_ms: 50,
        expected_incarnation: None,
    });
    let released = gc_paths(&machine);
    assert!(released.contains(&("_packs/p1.bin".to_owned(), 50 + GRACE)));
    assert!(released.contains(&("_packs/p3.bin".to_owned(), 50 + GRACE)));
}

#[test]
fn expiry_releases_pending_packs_and_consumes_their_batch() {
    let mut machine = fresh_machine();
    stage(
        &mut machine,
        &key(1),
        vec![object_pack("p1", 1)],
        LATE_PART_MS,
        20,
    );
    let early = machine.apply(StreamCommand::ExpirePendingPacks {
        stream_id: stream(),
        now_ms: 20 + PENDING_PACK_TTL_MS - 1,
    });
    assert_eq!(early, StreamResponse::PendingPacksExpired { released: 0 });
    let at = 20 + PENDING_PACK_TTL_MS;
    let response = machine.apply(StreamCommand::ExpirePendingPacks {
        stream_id: stream(),
        now_ms: at,
    });
    assert_eq!(response, StreamResponse::PendingPacksExpired {
        released: 1
    });
    assert_eq!(gc_paths(&machine), vec![(
        "_packs/p1.bin".to_owned(),
        at + GRACE
    )]);
    // A publish naming the released pack conflicts; the batch is consumed.
    assert_eq!(
        code(&publish(&mut machine, 4, "d1", None, &["p1"], at + 1)),
        Some(StreamErrorCode::SnapshotConflict)
    );
    assert_eq!(
        code(&stage(
            &mut machine,
            &key(1),
            vec![object_pack("p2", 1)],
            LATE_PART_MS,
            at + 2
        )),
        Some(StreamErrorCode::PackBatchConsumed)
    );
}

#[test]
fn a_key_the_ring_forgot_is_refused_unless_its_parts_follow_the_floor() {
    let mut machine = fresh_machine();
    // Consume one more batch than the ring holds; the first, consumed at
    // `PENDING_PACK_TTL_MS`, is the one the ring forgets.
    for n in 0..=CONSUMED_BATCH_RING {
        let n = u32::try_from(n).expect("fits");
        let id = format!("p{n}");
        stage(
            &mut machine,
            &key(n),
            vec![object_pack(&id, 1)],
            LATE_PART_MS,
            0,
        );
        let response = machine.apply(StreamCommand::ExpirePendingPacks {
            stream_id: stream(),
            now_ms: PENDING_PACK_TTL_MS + u64::from(n),
        });
        assert_eq!(response, StreamResponse::PendingPacksExpired {
            released: 1
        });
    }
    let floor = machine
        .stream_slot(&stream())
        .expect("stream")
        .packs
        .batch_floor_ms;
    assert_eq!(floor, Some(PENDING_PACK_TTL_MS));

    // A late repeat of the forgotten key, whose parts predate the floor, is
    // refused, and so is a new key with parts inside the margin.
    let margin_end = PENDING_PACK_TTL_MS + PACK_BATCH_FLOOR_MARGIN_MS;
    let now = PENDING_PACK_TTL_MS + 2_000;
    let refused = stage(
        &mut machine,
        &key(0),
        vec![object_pack("late", 1)],
        500,
        now,
    );
    assert_eq!(code(&refused), Some(StreamErrorCode::PackBatchConsumed));
    // So is that repeat once its parts are gone: it proposes no packs.
    assert_eq!(
        code(&stage(&mut machine, &key(0), Vec::new(), 500, now)),
        Some(StreamErrorCode::PackBatchConsumed)
    );
    let inside = stage(
        &mut machine,
        &key(9_999),
        vec![object_pack("inside", 1)],
        margin_end,
        now,
    );
    assert_eq!(code(&inside), Some(StreamErrorCode::PackBatchConsumed));
    assert!(matches!(
        &inside,
        StreamResponse::Error { context, .. }
            if context == &vec![StreamErrorContext::RetryAfterMs { ms: margin_end - now + 1 }]
    ));
    // Parts staged strictly after the margin are new.
    assert_eq!(
        stage(
            &mut machine,
            &key(9_999),
            vec![object_pack("fresh", 1)],
            margin_end + 1,
            now
        ),
        staged(&["fresh"])
    );
}

#[test]
fn pending_packs_are_bounded() {
    let mut machine = fresh_machine();
    let packs = (0..MAX_PENDING_PACKS)
        .map(|n| object_pack(&format!("p{n}"), 1))
        .collect::<Vec<_>>();
    assert!(matches!(
        stage(&mut machine, &key(1), packs, LATE_PART_MS, 20),
        StreamResponse::PacksStaged { .. }
    ));
    let over = stage(
        &mut machine,
        &key(2),
        vec![object_pack("over", 1)],
        LATE_PART_MS,
        21,
    );
    assert_eq!(code(&over), Some(StreamErrorCode::PendingPacksLimit));
    assert!(!names_bytes(&over), "{over:?}");
    let mut machine = fresh_machine();
    let huge = stage(
        &mut machine,
        &key(3),
        vec![object_pack("huge", MAX_PENDING_PACK_BYTES + 1)],
        LATE_PART_MS,
        22,
    );
    assert_eq!(code(&huge), Some(StreamErrorCode::PendingPacksLimit));
    assert!(names_bytes(&huge), "{huge:?}");
    let inline = PackRef {
        id: "inline".to_owned(),
        body: PackBody::Inline(vec![
            0;
            usize::try_from(MAX_INLINE_PACKED_BYTES).expect("fits")
                + 1
        ]),
    };
    assert_eq!(
        code(&stage(
            &mut machine,
            &key(4),
            vec![inline],
            LATE_PART_MS,
            23
        )),
        Some(StreamErrorCode::PendingPacksLimit)
    );
}

#[test]
fn a_delete_releases_pending_and_visible_packs() {
    let mut machine = fresh_machine();
    stage(
        &mut machine,
        &key(1),
        vec![object_pack("p1", 1)],
        LATE_PART_MS,
        20,
    );
    publish(&mut machine, 4, "d1", None, &["p1"], 30);
    stage(
        &mut machine,
        &key(2),
        vec![object_pack("p2", 1)],
        LATE_PART_MS,
        31,
    );
    machine.apply(StreamCommand::DeleteStream {
        stream_id: stream(),
        now_ms: 40,
    });
    // A read planned while a pack was visible keeps it for the grace.
    let released = gc_paths(&machine);
    assert!(
        released.contains(&("_packs/p1.bin".to_owned(), 40 + GRACE)),
        "{released:?}"
    );
    assert!(
        released.contains(&("_packs/p2.bin".to_owned(), 40 + GRACE)),
        "{released:?}"
    );
}

/// The visible inline bound includes the index, separately from pending bytes.
#[test]
fn inline_visible_bytes_include_the_index_at_the_exact_boundary() {
    let mut machine = fresh_machine();
    let index_len = "index-a".len();
    let pack = PackRef {
        id: "inline".to_owned(),
        body: PackBody::Inline(vec![
            0x80;
            usize::try_from(MAX_INLINE_PACKED_BYTES).unwrap()
                - index_len
        ]),
    };
    assert_eq!(
        stage(&mut machine, &key(1), vec![pack], LATE_PART_MS, 10),
        staged(&["inline"])
    );
    assert!(matches!(
        publish(&mut machine, 4, "a", None, &["inline"], 11),
        StreamResponse::SnapshotPublished { .. }
    ));
    append(&mut machine, 12);
    assert_eq!(
        stage(
            &mut machine,
            &key(2),
            vec![PackRef {
                id: "extra".to_owned(),
                body: PackBody::Inline(vec![1])
            }],
            LATE_PART_MS,
            13
        ),
        staged(&["extra"])
    );
    assert_eq!(
        code(&publish(
            &mut machine,
            6,
            "b",
            Some(4),
            &["inline", "extra"],
            14
        )),
        Some(StreamErrorCode::SnapshotTooLarge)
    );
}

fn release(machine: &mut StreamStateMachine, ids: &[&str], now_ms: u64) -> StreamResponse {
    machine.apply(StreamCommand::ReleasePendingPacks {
        stream_id: stream(),
        pack_ids: ids.iter().map(|id| (*id).to_owned()).collect(),
        now_ms,
    })
}

/// P2: a released pack is never named again. A commit naming it after the
/// release is refused and publishes nothing; its batch is consumed.
#[test]
fn a_released_pack_fails_a_later_commit_and_publishes_nothing() {
    let mut machine = fresh_machine();
    stage(
        &mut machine,
        &key(1),
        vec![object_pack("p1", 7)],
        LATE_PART_MS,
        20,
    );
    assert_eq!(
        release(&mut machine, &["p1"], 30),
        StreamResponse::PendingPacksReleased { released: 1 }
    );
    assert!(pending_ids(&machine).is_empty());
    assert_eq!(gc_paths(&machine), vec![(
        "_packs/p1.bin".to_owned(),
        30 + GRACE
    )]);
    assert_eq!(
        code(&publish(&mut machine, 4, "d1", None, &["p1"], 31)),
        Some(StreamErrorCode::SnapshotConflict)
    );
    assert!(visible_ids(&machine).is_empty());
    assert!(
        machine
            .stream_slot(&stream())
            .expect("stream")
            .visible_snapshot
            .is_none()
    );
    assert_eq!(
        code(&stage(
            &mut machine,
            &key(1),
            vec![object_pack("p2", 1)],
            LATE_PART_MS,
            32
        )),
        Some(StreamErrorCode::PackBatchConsumed)
    );
    // A repeat of the release finds nothing pending and changes nothing.
    assert_eq!(
        release(&mut machine, &["p1"], 33),
        StreamResponse::PendingPacksReleased { released: 0 }
    );
    assert_eq!(gc_paths(&machine).len(), 1);
}

/// A release that applies after the commit naming its packs skips them,
/// as it skips ids never staged, and releases only what is still pending.
#[test]
fn a_release_after_an_applied_commit_skips_the_visible_packs() {
    let mut machine = fresh_machine();
    stage(
        &mut machine,
        &key(1),
        vec![object_pack("p1", 7)],
        LATE_PART_MS,
        20,
    );
    stage(
        &mut machine,
        &key(2),
        vec![object_pack("p2", 5), object_pack("p3", 3)],
        LATE_PART_MS,
        21,
    );
    assert!(matches!(
        publish(&mut machine, 4, "d1", None, &["p1"], 22),
        StreamResponse::SnapshotPublished { .. }
    ));
    assert_eq!(
        release(&mut machine, &["p1", "p2", "never-staged"], 23),
        StreamResponse::PendingPacksReleased { released: 1 }
    );
    assert_eq!(visible_ids(&machine), vec!["p1".to_owned()]);
    assert_eq!(pending_ids(&machine), vec!["p3".to_owned()]);
    assert_eq!(gc_paths(&machine), vec![(
        "_packs/p2.bin".to_owned(),
        23 + GRACE
    )]);
    // The rest of a partly released batch still publishes; its key no
    // longer repeats.
    assert_eq!(
        code(&stage(&mut machine, &key(2), Vec::new(), LATE_PART_MS, 24)),
        Some(StreamErrorCode::PackBatchConsumed)
    );
    append(&mut machine, 25);
    assert!(matches!(
        publish(&mut machine, 6, "d2", Some(4), &["p1", "p3"], 26),
        StreamResponse::SnapshotPublished { .. }
    ));
}

#[test]
fn a_release_names_one_to_the_pending_bound_of_pack_ids() {
    let mut machine = fresh_machine();
    stage(
        &mut machine,
        &key(1),
        vec![object_pack("p1", 7)],
        LATE_PART_MS,
        20,
    );
    let too_many = (0..=MAX_PENDING_PACKS)
        .map(|n| format!("x{n}"))
        .collect::<Vec<_>>();
    for ids in [
        Vec::new(),
        vec!["a/b".to_owned()],
        vec![String::new()],
        too_many,
    ] {
        let response = machine.apply(StreamCommand::ReleasePendingPacks {
            stream_id: stream(),
            pack_ids: ids,
            now_ms: 30,
        });
        assert_eq!(code(&response), Some(StreamErrorCode::InvalidSnapshot));
    }
    assert_eq!(pending_ids(&machine), vec!["p1".to_owned()]);
}

/// The `Stream-Incarnation` precondition is checked at apply: a release
/// proposed against another incarnation frees nothing.
#[test]
fn a_release_of_another_incarnation_frees_nothing() {
    let mut machine = fresh_machine();
    stage(
        &mut machine,
        &key(1),
        vec![object_pack("p1", 7)],
        LATE_PART_MS,
        20,
    );
    let current = machine.stream_incarnation(&stream()).unwrap();
    let response = machine.apply(StreamCommand::IfIncarnation {
        incarnation: current.wrapping_add(1),
        command: Box::new(StreamCommand::ReleasePendingPacks {
            stream_id: stream(),
            pack_ids: vec!["p1".to_owned()],
            now_ms: 30,
        }),
    });
    assert_eq!(code(&response), Some(StreamErrorCode::IncarnationMismatch));
    assert_eq!(pending_ids(&machine), vec!["p1".to_owned()]);
}
