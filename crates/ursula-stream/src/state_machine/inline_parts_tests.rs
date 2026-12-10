//! Inline staging's durable identity, bounds, fencing, expiry and backup contract.
use bytes::Bytes;
use ursula_shard::BucketStreamId;

use super::StreamStateMachine;
use crate::InlineSnapshotPart;
use crate::MAX_INLINE_SNAPSHOT_PART_BYTES;
use crate::MAX_STAGED_SNAPSHOT_PARTS;
use crate::SNAPSHOT_PART_TTL_MS;
use crate::StreamCommand;
use crate::StreamErrorCode;
use crate::StreamErrorContext;
use crate::StreamResponse;
use crate::StreamSnapshotError;

fn stream() -> BucketStreamId {
    BucketStreamId::new("parts", "db")
}
fn id(time: u64, nonce: usize) -> String {
    format!(
        "{:032x}-{nonce:016x}.part",
        u128::from(time).saturating_mul(1_000_000)
    )
}
fn fresh() -> StreamStateMachine {
    let mut machine = StreamStateMachine::with_genesis(std::num::NonZeroU64::MIN);
    machine.apply(StreamCommand::CreateBucket {
        bucket_id: "parts".to_owned(),
    });
    assert!(matches!(
        machine.apply(StreamCommand::CreateStream {
            stream_id: stream(),
            content_type: "application/octet-stream".to_owned(),
            initial_payload: Bytes::new(),
            close_after: false,
            stream_seq: None,
            stream_ttl_seconds: None,
            stream_expires_at_ms: None,
            now_ms: 1,
        }),
        StreamResponse::Created { .. }
    ));
    machine
}
fn apply(machine: &mut StreamStateMachine, command: StreamCommand) -> StreamResponse {
    machine.apply(StreamCommand::IfIncarnation {
        incarnation: machine.stream_incarnation(&stream()).unwrap(),
        command: Box::new(command),
    })
}
fn stage(
    machine: &mut StreamStateMachine,
    time: u64,
    nonce: usize,
    payload: Bytes,
    now_ms: u64,
) -> StreamResponse {
    apply(machine, StreamCommand::StageInlineSnapshotPart {
        stream_id: stream(),
        part_id: id(time, nonce),
        payload,
        staged_at_ms: time,
        now_ms,
    })
}
fn code(response: StreamResponse) -> StreamErrorCode {
    match response {
        StreamResponse::Error { code, .. } => code,
        other => panic!("expected refusal, got {other:?}"),
    }
}
fn parts(machine: &StreamStateMachine, now_ms: u64) -> crate::InlineSnapshotParts {
    machine
        .inline_snapshot_parts(
            &stream(),
            machine.stream_incarnation(&stream()).unwrap(),
            None,
            now_ms,
        )
        .unwrap()
}

#[test]
fn a_repeat_keeps_its_original_age_through_backup_and_expiry() {
    let mut machine = fresh();
    let payload = Bytes::from_static(&[0x80, 0xff, 0x03]);
    assert_eq!(
        stage(&mut machine, 10, 1, payload.clone(), 10),
        StreamResponse::InlineSnapshotPartStaged
    );
    assert_eq!(
        stage(&mut machine, 10, 1, payload, 99),
        StreamResponse::InlineSnapshotPartStaged
    );
    assert_eq!(
        code(stage(
            &mut machine,
            10,
            1,
            Bytes::from_static(b"different"),
            100
        )),
        StreamErrorCode::SnapshotPartConflict
    );
    let encoded = crate::msgpack::encode(&machine.snapshot()).unwrap();
    let mut machine =
        StreamStateMachine::restore(crate::decode_backup_snapshot(&encoded).unwrap()).unwrap();
    assert_eq!(parts(&machine, 100).staged_bytes, 3);
    assert_eq!(parts(&machine, 100).parts[0].staged_at_ms, 10);
    assert_eq!(machine.inline_snapshot_part_usage().get("parts"), Some(&3));
    assert_eq!(
        apply(&mut machine, StreamCommand::ExpireInlineSnapshotParts {
            stream_id: stream(),
            now_ms: 9 + SNAPSHOT_PART_TTL_MS
        }),
        StreamResponse::InlineSnapshotPartsExpired { expired: 0 }
    );
    assert_eq!(
        apply(&mut machine, StreamCommand::ExpireInlineSnapshotParts {
            stream_id: stream(),
            now_ms: 10 + SNAPSHOT_PART_TTL_MS
        }),
        StreamResponse::InlineSnapshotPartsExpired { expired: 1 }
    );
    assert!(machine.inline_snapshot_part_usage().is_empty());
}

#[test]
fn exact_cleanup_preserves_later_uploads_and_cannot_cross_incarnations() {
    let mut machine = fresh();
    stage(&mut machine, 10, 1, Bytes::from_static(b"first"), 10);
    let selected = parts(&machine, 10)
        .parts
        .into_iter()
        .map(|part| part.id)
        .collect();
    stage(&mut machine, 11, 2, Bytes::from_static(b"later"), 11);
    let old = machine.stream_incarnation(&stream()).unwrap();
    let remove = StreamCommand::RemoveInlineSnapshotParts {
        stream_id: stream(),
        part_ids: selected,
        now_ms: 12,
    };
    assert_eq!(
        apply(&mut machine, remove.clone()),
        StreamResponse::InlineSnapshotPartsRemoved { removed: 1 }
    );
    assert_eq!(parts(&machine, 12).parts[0].payload, b"later".as_slice());
    let before = machine.removed_state();
    apply(&mut machine, StreamCommand::DeleteStream {
        stream_id: stream(),
        now_ms: 13,
    });
    assert_eq!(
        machine.removed_state().since(before).bytes,
        crate::COMMAND_LOG_OVERHEAD_BYTES + 5
    );
    assert!(machine.inline_snapshot_part_usage().is_empty());
    machine.apply(StreamCommand::CreateStream {
        stream_id: stream(),
        content_type: "application/octet-stream".to_owned(),
        initial_payload: Bytes::new(),
        close_after: false,
        stream_seq: None,
        stream_ttl_seconds: None,
        stream_expires_at_ms: None,
        now_ms: 14,
    });
    assert_eq!(
        code(machine.apply(StreamCommand::IfIncarnation {
            incarnation: old,
            command: Box::new(remove)
        })),
        StreamErrorCode::IncarnationMismatch
    );
}

#[test]
fn count_and_payload_bounds_are_apply_and_restore_contracts() {
    let mut machine = fresh();
    let mut snapshot = machine.snapshot();
    snapshot.streams[0].inline_parts = (0..MAX_STAGED_SNAPSHOT_PARTS)
        .map(|nonce| InlineSnapshotPart {
            id: id(10, nonce),
            payload: Bytes::new(),
            staged_at_ms: 10,
        })
        .collect();
    machine = StreamStateMachine::restore(snapshot.clone()).unwrap();
    assert_eq!(
        code(stage(&mut machine, 11, 0, Bytes::new(), 11)),
        StreamErrorCode::StagedPartsLimit
    );
    snapshot.streams[0].inline_parts.push(InlineSnapshotPart {
        id: id(11, 0),
        payload: Bytes::new(),
        staged_at_ms: 11,
    });
    assert!(matches!(
        StreamStateMachine::restore(snapshot),
        Err(StreamSnapshotError::InvalidInlineSnapshotParts(_))
    ));
    let mut machine = fresh();
    let max = usize::try_from(MAX_INLINE_SNAPSHOT_PART_BYTES).unwrap();
    assert_eq!(
        stage(&mut machine, 10, 0, Bytes::from(vec![0xfe; max]), 10),
        StreamResponse::InlineSnapshotPartStaged
    );
    let refusal = stage(&mut machine, 11, 0, Bytes::from_static(b"x"), 11);
    assert!(
        matches!(refusal, StreamResponse::Error { code: StreamErrorCode::StagedPartsLimit, context, .. } if context == vec![StreamErrorContext::StagedPartBytes])
    );
    let mut snapshot = machine.snapshot();
    snapshot.streams[0].inline_parts[0].staged_at_ms = 20;
    assert!(matches!(
        StreamStateMachine::restore(snapshot),
        Err(StreamSnapshotError::InvalidInlineSnapshotParts(_))
    ));
}

#[test]
fn a_part_cannot_refresh_its_age_or_use_a_malformed_identity() {
    let mut machine = fresh();
    for part_id in ["short".to_owned(), id(10, 0).to_uppercase(), id(10, 0)] {
        assert_eq!(
            code(apply(
                &mut machine,
                StreamCommand::StageInlineSnapshotPart {
                    stream_id: stream(),
                    part_id,
                    payload: Bytes::new(),
                    staged_at_ms: 11,
                    now_ms: 11
                }
            )),
            StreamErrorCode::InvalidSnapshot
        );
    }
    assert_eq!(
        code(stage(
            &mut machine,
            10,
            0,
            Bytes::new(),
            10 + SNAPSHOT_PART_TTL_MS
        )),
        StreamErrorCode::SnapshotPartNotFound
    );
    assert!(parts(&machine, 11).parts.is_empty());
}
