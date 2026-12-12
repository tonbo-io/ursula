//! The cold objects a stream snapshot references, and whether a cold store
//! holds them.
//!
//! A backup carries hot bytes and references to cold objects, not the cold
//! objects themselves. Before a restore imports anything, the target checks
//! that its cold store holds every object a read of the restored streams can
//! reach: the cold-index pages covering each stream's cold ranges, the chunks
//! and external payloads those pages and the stream state name, and the
//! objects holding published snapshot bodies. The ranges come from the
//! production read planner over each stream's whole retained range, so the
//! check follows the same rules a read does.
//!
//! Pages are rewritten in place, so a copied page can be newer or older than
//! the backup, and then every read passes and bytes are lost later. The check
//! therefore also holds each page against the state ([`ColdPageMismatch`]).

use std::collections::BTreeSet;
use std::io;
use std::ops::Range;
use std::sync::Arc;

use futures_util::StreamExt;
use futures_util::TryStreamExt;
use ursula_shard::BucketStreamId;
use ursula_stream::ColdGcTarget;
use ursula_stream::ObjectPayloadRef;
use ursula_stream::StreamReadPlan;
use ursula_stream::StreamReadSegment;
use ursula_stream::StreamResponse;
use ursula_stream::StreamSnapshot;
use ursula_stream::StreamSnapshotError;
use ursula_stream::StreamStateMachine;

use crate::cold_index::ColdIndexPageCache;
use crate::cold_index::ColdIndexPageKey;
use crate::cold_index::ColdStoreColdIndexPageStore;
use crate::cold_store::ColdStoreHandle;

/// How many missing object keys a check reports by name.
const MISSING_COLD_OBJECT_SAMPLE: usize = 10;
/// Object stats a check keeps in flight at once.
const COLD_REFERENCE_CHECK_CONCURRENCY: usize = 32;
/// Pages the check keeps cached while it resolves one stream's ranges.
const COLD_REFERENCE_PAGE_CACHE_PAGES: usize = 64;

/// What a check of one stream snapshot against a cold store found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ColdReferenceReport {
    /// Distinct cold objects the snapshot references, index pages included.
    pub referenced: u64,
    /// How many of them the cold store does not hold.
    pub missing: u64,
    /// Missing keys relative to the cold root, at most ten: index pages
    /// first, then other objects in key order.
    pub missing_sample: Vec<String>,
}

impl ColdReferenceReport {
    fn record_missing(&mut self, key: String) {
        self.missing = self.missing.saturating_add(1);
        if self.missing_sample.len() < MISSING_COLD_OBJECT_SAMPLE {
            self.missing_sample.push(key);
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ColdReferenceError {
    #[error("stream snapshot failed validation")]
    InvalidSnapshot(#[from] StreamSnapshotError),
    #[error(
        "stream '{stream_id}' has no read plan over its retained range: {}",
        plan_refusal(.response)
    )]
    Unplannable {
        stream_id: BucketStreamId,
        response: Box<StreamResponse>,
    },
    #[error("cold store could not answer for '{key}'")]
    ColdStore {
        key: String,
        #[source]
        source: io::Error,
    },
}

/// Why a page that covers every byte it should does not belong to the
/// snapshot. It is the source of a [`ColdReferenceError::ColdStore`] of kind
/// [`io::ErrorKind::InvalidData`]: the store and the snapshot were copied at
/// different moments, and only another backup or copy helps.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
enum ColdPageMismatch {
    /// The source flushed and compacted after the backup: one entry now holds
    /// bytes the snapshot holds itself together with bytes only this page
    /// describes. The restored group's next flush of the former clips the
    /// whole entry (bounded-state F19), and the latter are in no page.
    #[error(
        "its entry [{start}, {end}) also covers bytes the snapshot holds itself, so page and \
         snapshot are of different moments"
    )]
    EntryCrossesState { start: u64, end: u64 },
    /// The source compacted between the page copy and the backup: the
    /// snapshot's GC queue deletes an object the restored streams read.
    #[error("the snapshot reads this object and also queues it for deletion")]
    QueuedForDeletion,
}

impl ColdPageMismatch {
    fn at(self, key: String) -> ColdReferenceError {
        ColdReferenceError::ColdStore {
            key,
            source: io::Error::new(io::ErrorKind::InvalidData, self),
        }
    }
}

/// The ranges of `plan` that the stream's state does not hold, neither hot
/// nor by a reference of its own, so only cold-index pages describe them.
/// Ranges that meet at a page boundary are one.
fn page_only_ranges(plan: &StreamReadPlan) -> Vec<Range<u64>> {
    let mut ranges = Vec::<Range<u64>>::new();
    for segment in &plan.segments {
        let StreamReadSegment::ColdIndex(segment) = segment else {
            continue;
        };
        let start = segment.read_start_offset;
        let end = start.saturating_add(u64::try_from(segment.len).unwrap_or(u64::MAX));
        match ranges.last_mut() {
            Some(last) if last.end == start => last.end = end,
            _ => ranges.push(start..end),
        }
    }
    ranges
}

/// Refuses an entry that also covers bytes the state holds, or bytes past the
/// snapshot's tail. Bytes below `retained` are gone and do not count.
fn check_entry(
    entry: &ObjectPayloadRef,
    retained: u64,
    page_only: &[Range<u64>],
) -> Result<(), ColdPageMismatch> {
    let start = entry.start_offset.max(retained);
    if page_only
        .iter()
        .any(|range| range.start <= start && entry.end_offset <= range.end)
    {
        return Ok(());
    }
    Err(ColdPageMismatch::EntryCrossesState {
        start: entry.start_offset,
        end: entry.end_offset,
    })
}

fn plan_refusal(response: &StreamResponse) -> String {
    match response {
        StreamResponse::Error { code, message, .. } => format!("{code:?}: {message}"),
        other => format!("unexpected planner answer {other:?}"),
    }
}

/// Checks that `cold_store` holds every cold object `snapshot` references,
/// and that its index pages belong to this snapshot ([`ColdPageMismatch`]).
/// Without a cold store, every reference is missing.
pub async fn check_cold_references(
    cold_store: Option<&ColdStoreHandle>,
    snapshot: StreamSnapshot,
) -> Result<ColdReferenceReport, ColdReferenceError> {
    let mut objects = BTreeSet::new();
    let mut stream_ids = Vec::with_capacity(snapshot.streams.len());
    for entry in &snapshot.streams {
        stream_ids.push(entry.metadata.stream_id.clone());
        if let Some(object) = entry
            .visible_snapshot
            .as_ref()
            .and_then(|visible| visible.object.as_ref())
        {
            objects.insert(object.s3_path.clone());
        }
    }
    let queued = snapshot
        .pending_cold_gc
        .iter()
        .flat_map(|entry| match &entry.target {
            ColdGcTarget::Paths(paths) => paths.as_slice(),
            // A removed stream. One that has its name again has another
            // generation, which the GC leaves alone (F14g).
            ColdGcTarget::Stream(_) => &[],
        })
        .cloned()
        .collect::<BTreeSet<_>>();
    let machine = StreamStateMachine::restore(snapshot)?;

    let pages = cold_store.map(|cold_store| {
        ColdIndexPageCache::new(
            Arc::new(ColdStoreColdIndexPageStore::new(Arc::clone(cold_store))),
            COLD_REFERENCE_PAGE_CACHE_PAGES,
        )
    });
    let mut report = ColdReferenceReport::default();
    let mut page_keys = BTreeSet::new();
    for stream_id in &stream_ids {
        let Some(tail) = machine.head(stream_id).map(|stream| stream.tail_offset) else {
            continue;
        };
        let retained = machine.retained_offset(stream_id);
        let Some(len) = tail.checked_sub(retained).filter(|len| *len > 0) else {
            continue;
        };
        let plan = machine
            .read_plan(
                stream_id,
                retained,
                usize::try_from(len).unwrap_or(usize::MAX),
            )
            .map_err(|response| ColdReferenceError::Unplannable {
                stream_id: stream_id.clone(),
                response: Box::new(response),
            })?;
        let page_only = page_only_ranges(&plan);
        for segment in plan.segments {
            match segment {
                StreamReadSegment::Hot(_) => {}
                StreamReadSegment::Object(segment) => {
                    objects.insert(segment.object.s3_path);
                }
                StreamReadSegment::ColdIndex(segment) => {
                    let key = ColdIndexPageKey {
                        stream_id: stream_id.clone(),
                        generation: segment.generation,
                        page_id: segment.page_id,
                    };
                    let path = key.path();
                    let new_page = page_keys.insert(path.clone());
                    let Some(pages) = &pages else {
                        if new_page {
                            report.record_missing(path);
                        }
                        continue;
                    };
                    match pages.object_segments_for_read(stream_id, &segment).await {
                        Ok(page_objects) => {
                            for entry in page_objects {
                                check_entry(&entry, retained, &page_only)
                                    .map_err(|mismatch| mismatch.at(path.clone()))?;
                                objects.insert(entry.s3_path);
                            }
                        }
                        Err(err) if err.kind() == io::ErrorKind::NotFound => {
                            if new_page {
                                report.record_missing(path);
                            }
                        }
                        Err(source) => {
                            return Err(ColdReferenceError::ColdStore { key: path, source });
                        }
                    }
                }
            }
        }
    }
    if let Some(key) = objects.intersection(&queued).next() {
        return Err(ColdPageMismatch::QueuedForDeletion.at(key.clone()));
    }
    report.referenced =
        u64::try_from(page_keys.len().saturating_add(objects.len())).unwrap_or(u64::MAX);

    let Some(cold_store) = cold_store else {
        for key in objects {
            report.record_missing(key);
        }
        return Ok(report);
    };
    let found = futures_util::stream::iter(objects)
        .map(|key| async move {
            match cold_store.object_size(&key).await {
                Ok(_) => Ok((key, true)),
                Err(err) if err.kind() == io::ErrorKind::NotFound => Ok((key, false)),
                Err(source) => Err(ColdReferenceError::ColdStore { key, source }),
            }
        })
        .buffered(COLD_REFERENCE_CHECK_CONCURRENCY)
        .try_collect::<Vec<_>>()
        .await?;
    for (key, present) in found {
        if !present {
            report.record_missing(key);
        }
    }
    Ok(report)
}
