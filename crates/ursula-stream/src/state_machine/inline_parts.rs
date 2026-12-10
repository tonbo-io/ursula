//! Replicated staging for a stream without a cold store. Parts have a separate
//! payload bound from visible snapshots and pending packs; they never bill as
//! snapshot bytes and disappear with their owning incarnation.

use bytes::Bytes;
use ursula_shard::BucketStreamId;

use super::StreamStateMachine;
use super::stream_is_expired;
use crate::InlineSnapshotPart;
use crate::InlineSnapshotParts;
use crate::MAX_INLINE_SNAPSHOT_PART_BYTES;
use crate::MAX_STAGED_SNAPSHOT_PARTS;
use crate::SNAPSHOT_PART_TTL_MS;
use crate::StreamCommand;
use crate::StreamErrorCode;
use crate::StreamErrorContext;
use crate::StreamResponse;
use crate::snapshot_part_staged_ms;

pub(super) fn staged_bytes<'a>(parts: impl Iterator<Item = &'a InlineSnapshotPart>) -> u64 {
    parts
        .map(|part| u64::try_from(part.payload.len()).unwrap_or(u64::MAX))
        .fold(0, u64::saturating_add)
}

pub(super) fn valid_snapshot_parts(parts: &[InlineSnapshotPart]) -> bool {
    parts.len() <= MAX_STAGED_SNAPSHOT_PARTS
        && staged_bytes(parts.iter()) <= MAX_INLINE_SNAPSHOT_PART_BYTES
        && parts
            .iter()
            .all(|part| snapshot_part_staged_ms(&part.id) == Some(part.staged_at_ms))
        && parts.windows(2).all(|pair| match pair {
            [left, right] => left.id < right.id,
            _ => true,
        })
}

fn absent() -> StreamResponse {
    StreamResponse::error(StreamErrorCode::StreamNotFound, "stream does not exist")
}

fn invalid() -> StreamResponse {
    StreamResponse::error(
        StreamErrorCode::InvalidSnapshot,
        "invalid staged part identity or selection",
    )
}

impl StreamStateMachine {
    /// A bounded read from authoritative state. The runtime establishes a read
    /// index and supplies the incarnation from admission before calling this.
    /// `None` selects all parts for discard; an empty selection reads counts.
    pub fn inline_snapshot_parts(
        &self,
        stream_id: &BucketStreamId,
        incarnation: u64,
        part_ids: Option<&[String]>,
        now_ms: u64,
    ) -> Result<InlineSnapshotParts, StreamResponse> {
        self.validate_stream_scope(stream_id)?;
        let slot = self.stream_slot(stream_id).ok_or_else(absent)?;
        if stream_is_expired(&slot.metadata, now_ms) {
            return Err(absent());
        }
        if self.token_of(&slot.metadata) != incarnation {
            return Err(StreamResponse::error_with_context(
                StreamErrorCode::IncarnationMismatch,
                "staged parts belong to another incarnation",
                vec![StreamErrorContext::StreamIncarnation {
                    incarnation: self.token_of(&slot.metadata),
                }],
            ));
        }
        let parts = match part_ids {
            None => slot.inline_parts.values().cloned().collect(),
            Some(ids) => {
                if ids.len() > MAX_STAGED_SNAPSHOT_PARTS {
                    return Err(invalid());
                }
                ids.iter()
                    .map(|id| {
                        slot.inline_parts
                            .get(id)
                            .filter(|part| {
                                now_ms < part.staged_at_ms.saturating_add(SNAPSHOT_PART_TTL_MS)
                            })
                            .cloned()
                            .ok_or_else(|| {
                                StreamResponse::error_with_context(
                                    StreamErrorCode::SnapshotPartNotFound,
                                    "snapshot part is absent or expired",
                                    vec![StreamErrorContext::SnapshotPart {
                                        part_id: id.clone(),
                                    }],
                                )
                            })
                    })
                    .collect::<Result<Vec<_>, _>>()?
            }
        };
        Ok(InlineSnapshotParts {
            parts,
            staged_parts: u64::try_from(slot.inline_parts.len()).unwrap_or(u64::MAX),
            staged_bytes: staged_bytes(slot.inline_parts.values()),
        })
    }

    pub(super) fn stage_inline_snapshot_part(
        &mut self,
        stream_id: BucketStreamId,
        part_id: String,
        payload: Bytes,
        staged_at_ms: u64,
        now_ms: u64,
    ) -> StreamResponse {
        if let Err(response) = self.validate_stream_scope(&stream_id) {
            return response;
        }
        let Some(slot) = self.stream_slot(&stream_id) else {
            return absent();
        };
        if stream_is_expired(&slot.metadata, now_ms) {
            return absent();
        }
        if snapshot_part_staged_ms(&part_id) != Some(staged_at_ms) || staged_at_ms > now_ms {
            return invalid();
        }
        if now_ms >= staged_at_ms.saturating_add(SNAPSHOT_PART_TTL_MS) {
            return StreamResponse::error(
                StreamErrorCode::SnapshotPartNotFound,
                "snapshot part expired",
            );
        }
        if let Some(part) = slot.inline_parts.get(&part_id) {
            return if part.payload == payload {
                StreamResponse::InlineSnapshotPartStaged
            } else {
                StreamResponse::error(
                    StreamErrorCode::SnapshotPartConflict,
                    "snapshot part id already has different bytes",
                )
            };
        }
        if slot.inline_parts.len() >= MAX_STAGED_SNAPSHOT_PARTS {
            return StreamResponse::error(
                StreamErrorCode::StagedPartsLimit,
                "staged part count exceeds its bound",
            );
        }
        if staged_bytes(slot.inline_parts.values())
            .saturating_add(u64::try_from(payload.len()).unwrap_or(u64::MAX))
            > MAX_INLINE_SNAPSHOT_PART_BYTES
        {
            return StreamResponse::error_with_context(
                StreamErrorCode::StagedPartsLimit,
                "staged part bytes exceed their bound",
                vec![StreamErrorContext::StagedPartBytes],
            );
        }
        let slot = self
            .stream_slot_mut(&stream_id)
            .expect("stream checked above");
        slot.inline_parts
            .insert(part_id.clone(), InlineSnapshotPart {
                id: part_id,
                payload,
                staged_at_ms,
            });
        StreamResponse::InlineSnapshotPartStaged
    }

    pub(super) fn remove_inline_snapshot_parts(
        &mut self,
        stream_id: BucketStreamId,
        part_ids: Vec<String>,
        now_ms: u64,
    ) -> StreamResponse {
        if let Err(response) = self.validate_stream_scope(&stream_id) {
            return response;
        }
        if part_ids.len() > MAX_STAGED_SNAPSHOT_PARTS
            || part_ids
                .iter()
                .any(|id| snapshot_part_staged_ms(id).is_none())
        {
            return invalid();
        }
        let Some(slot) = self.stream_slot_mut(&stream_id) else {
            return absent();
        };
        if stream_is_expired(&slot.metadata, now_ms) {
            return absent();
        }
        let mut removed = 0_u64;
        for id in part_ids {
            if slot.inline_parts.remove(&id).is_some() {
                removed = removed.saturating_add(1);
            }
        }
        StreamResponse::InlineSnapshotPartsRemoved { removed }
    }

    pub(super) fn expire_inline_snapshot_parts(
        &mut self,
        stream_id: BucketStreamId,
        now_ms: u64,
    ) -> StreamResponse {
        if let Err(response) = self.validate_stream_scope(&stream_id) {
            return response;
        }
        let Some(slot) = self.stream_slot_mut(&stream_id) else {
            return absent();
        };
        let before = slot.inline_parts.len();
        slot.inline_parts
            .retain(|_, part| now_ms < part.staged_at_ms.saturating_add(SNAPSHOT_PART_TTL_MS));
        StreamResponse::InlineSnapshotPartsExpired {
            expired: u64::try_from(before.saturating_sub(slot.inline_parts.len()))
                .unwrap_or(u64::MAX),
        }
    }

    /// At most `limit` expiry entries, derived afresh from replicated state.
    /// The leader proposes them under the incarnation it observed. No cold
    /// store is needed, including when the pending packs use objects.
    pub fn snapshot_staging_expiry_commands(
        &self,
        now_ms: u64,
        limit: usize,
    ) -> Vec<StreamCommand> {
        let mut commands = Vec::new();
        for slot in self.registry.slots() {
            if stream_is_expired(&slot.metadata, now_ms) {
                continue;
            }
            let stream_id = &slot.metadata.stream_id;
            let incarnation = self.token_of(&slot.metadata);
            let mut push = |command| {
                if commands.len() < limit {
                    commands.push(StreamCommand::IfIncarnation {
                        incarnation,
                        command: Box::new(command),
                    });
                }
            };
            if slot
                .inline_parts
                .values()
                .any(|part| now_ms >= part.staged_at_ms.saturating_add(SNAPSHOT_PART_TTL_MS))
            {
                push(StreamCommand::ExpireInlineSnapshotParts {
                    stream_id: stream_id.clone(),
                    now_ms,
                });
            }
            if slot
                .packs
                .pending
                .iter()
                .any(|pack| now_ms >= pack.expires_at_ms)
            {
                push(StreamCommand::ExpirePendingPacks {
                    stream_id: stream_id.clone(),
                    now_ms,
                });
            }
            if commands.len() >= limit {
                break;
            }
        }
        commands
    }

    /// Staged usage is distinct from visible and pending snapshot bytes.
    pub fn inline_snapshot_part_usage(&self) -> std::collections::BTreeMap<String, u64> {
        let mut buckets = std::collections::BTreeMap::<String, u64>::new();
        for slot in self.registry.slots() {
            let bytes = staged_bytes(slot.inline_parts.values());
            if bytes > 0 {
                let total = buckets
                    .entry(slot.metadata.stream_id.bucket_id.clone())
                    .or_default();
                *total = total.saturating_add(bytes);
            }
        }
        buckets
    }
}
