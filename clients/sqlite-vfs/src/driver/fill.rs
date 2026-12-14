//! On-demand segment fetches, driven through the same HTTP, disk and timer paths as opens.

use std::sync::Arc;
use std::sync::PoisonError;
use std::sync::mpsc::Sender;

use ursula_headers::Incarnation;
use ursula_headers::Offset;
use ursula_headers::SnapshotRef;

use super::BindingHandle;
use super::Role;
use crate::lazy::CachedIndex;
use crate::lazy::FetchError;
use crate::lazy::PackDownload;
use crate::open::Download;
use crate::open::Failure;
use crate::open::MAX_BUILD_RECHECKS;
use crate::open::Retry;
use crate::replicator::ResetKind;
use crate::replicator::backoff::Next;
use crate::replicator::backoff::Policy;
use crate::transport::Attempt;
use crate::wire::Exchange;
use crate::wire::Method;
use crate::wire::Request;
use crate::wire::Target;
use crate::wire::Typed;

#[derive(Debug)]
enum Stage {
    Head { released: bool },
    Index { download: Download, bytes: Vec<u8> },
    Pack(PackDownload),
    Disk,
}

#[derive(Debug)]
pub(crate) struct Fill {
    pub(crate) background: bool,
    pub(crate) parked: bool,
    pub(crate) reserved: Option<u64>,
    pub(crate) handle: Arc<BindingHandle>,
    pub(crate) url: Arc<str>,
    /// The fill's segments, `segment` the first of `count`. It is done once none of them lacks a
    /// page, so every waiter's segment is one of them.
    pub(crate) segment: u32,
    pub(crate) count: u32,
    /// The most of them its next range holds, half as many after each failure.
    most: u32,
    /// When its pack read went out.
    sent_ms: u64,
    /// The reads that wait for it, each with its segment.
    pub(crate) waiters: Vec<(u32, Sender<Result<(), FetchError>>)>,
    pub(crate) deadline: u64,
    /// When the reads waiting for a longer run give it up, each for its own segment: half of
    /// their time is left, and a link that became slow still brings one segment in it.
    pub(crate) split_at: Option<u64>,
    pub(crate) wake_at: Option<u64>,
    base: SnapshotRef,
    acknowledged: Offset,
    /// The token its requests carry: the binding's, or one whose history inherits it (a re-key
    /// the binding has not made yet, or a reader's, which never re-keys).
    token: Incarnation,
    /// The binding's token when the fill began. Under the fill lock only a re-key changes it, so
    /// a disk job that finds another one returns after a re-key ([`Job::run`]).
    binding_token: Incarnation,
    limit: u64,
    stage: Stage,
    retry: Retry,
    attempt: Attempt,
    /// HEADs sent again after a `404`, a `412` or a `416` so far, at most [`MAX_BUILD_RECHECKS`],
    /// each after the open's backoff ([`Fill::recheck`]).
    rechecks: u32,
    recheck: Policy,
    /// An owner's HEAD named a history this fill could not show inheriting the binding's: the
    /// driver asks the replicator to decide ([`crate::replicator::Event::HistoryCheck`]).
    history_check: bool,
}

pub(crate) enum Step {
    Send(Box<Request>, Attempt),
    Wait { at_ms: u64, jitter_ms: u64 },
    Disk(Job),
    Done(Result<(), FetchError>),
}

impl Fill {
    #[cfg(test)]
    pub(crate) fn ignore_ack_bound(&mut self) {
        self.acknowledged = Offset::from_u64(u64::MAX);
    }

    pub(crate) fn new(
        handle: Arc<BindingHandle>,
        url: Arc<str>,
        segment: u32,
        now_ms: u64,
    ) -> Result<Self, FetchError> {
        Self::run(handle, url, segment, 1, now_ms)
    }

    /// A fill of the `count` segments from `segment` on.
    pub(crate) fn run(
        handle: Arc<BindingHandle>,
        url: Arc<str>,
        segment: u32,
        count: u32,
        now_ms: u64,
    ) -> Result<Self, FetchError> {
        if handle.fills_retired() {
            return Err(FetchError::Retired);
        }
        let base = {
            let cache = handle.fill.lock().unwrap_or_else(PoisonError::into_inner);
            cache
                .map
                .as_ref()
                .ok_or_else(|| FetchError::Unavailable("missing page map".into()))?
                .base
        };
        // A lazy ACK may only be in the page cache. Its snapshot bound becomes durable before
        // the first request, and never includes a frame a reader has not caught up to.
        let acknowledged = {
            let mut log = handle
                .log()
                .map_err(|e| FetchError::Unavailable(e.to_string()))?;
            log.sync()
                .map_err(|e| FetchError::Unavailable(e.to_string()))?;
            log.acknowledged_offset()
        };
        let binding_token = handle.incarnation();
        // A verified index of a snapshot that still qualifies serves the segment from its pack at
        // once, under the token it was read under. The HEAD and the index come back only after a
        // refusal or a release.
        let cached = Self::cached(&handle, base, acknowledged, segment, count, count);
        let (stage, limit, token) = match cached {
            Some((pack, limit, token)) => (Stage::Pack(pack), limit, token),
            None => (
                Stage::Head { released: false },
                handle.replication().request_limit.max(4096),
                binding_token,
            ),
        };
        let deadline = now_ms.saturating_add(
            handle
                .page_fetch_ms
                .load(std::sync::atomic::Ordering::Acquire),
        );
        Ok(Self {
            background: false,
            parked: false,
            reserved: None,
            handle,
            url,
            segment,
            count,
            most: count,
            sent_ms: 0,
            waiters: Vec::new(),
            deadline,
            split_at: None,
            wake_at: None,
            base,
            acknowledged,
            token,
            binding_token,
            limit,
            stage,
            retry: Retry::default(),
            attempt: Attempt::default(),
            rechecks: 0,
            recheck: Policy::default(),
            history_check: false,
        })
    }

    /// The run's next range from the binding's verified index, of `most` segments at most, with the
    /// request limit and the token it was read under.
    fn cached(
        handle: &BindingHandle,
        base: SnapshotRef,
        acknowledged: Offset,
        segment: u32,
        count: u32,
        most: u32,
    ) -> Option<(PackDownload, u64, Incarnation)> {
        let cache = handle.fill.lock().unwrap_or_else(PoisonError::into_inner);
        let index = cache
            .index
            .as_ref()
            .filter(|c| crate::lazy::qualifies(base.offset, c.snapshot.offset, acknowledged))?;
        let (first, count) = cache.absent_run(segment, count);
        PackDownload::run(
            &index.index,
            index.snapshot,
            index.token,
            first,
            count.min(most),
            index.limit,
        )
        .ok()
        .map(|pack| (pack, index.limit, index.token))
    }

    /// A read of `segment`, one of the fill's, waits for it from now on.
    pub(crate) fn wait(
        &mut self,
        segment: u32,
        waiter: Sender<Result<(), FetchError>>,
        now_ms: u64,
    ) {
        self.waiters.push((segment, waiter));
        if self.count > 1 && self.split_at.is_none() {
            let time = self
                .handle
                .page_fetch_ms
                .load(std::sync::atomic::Ordering::Acquire);
            self.split_at = Some(now_ms.saturating_add(time / 2));
        }
    }

    /// Its request went out: a pack read is timed from its first one.
    pub(crate) fn sent(&mut self, now_ms: u64) {
        if !matches!(&self.stage, Stage::Pack(pack) if pack.started()) {
            self.sent_ms = now_ms;
        }
    }

    /// Its result, once none of its segments lacks a page or the map is gone.
    fn over(&self) -> Option<Result<(), FetchError>> {
        let absent = self
            .handle
            .fill
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .segments(
                u64::from(self.segment).saturating_mul(crate::lazy::SEGMENT_BYTES),
                u64::from(self.count).saturating_mul(crate::lazy::SEGMENT_BYTES),
            );
        match absent {
            Ok(absent) if absent.is_empty() => Some(Ok(())),
            Ok(_) => None,
            Err(error) => Some(Err(error)),
        }
    }

    pub(crate) fn next(&self) -> Step {
        if self.handle.fills_retired() {
            return Step::Done(Err(FetchError::Retired));
        }
        if let Some(kind) = self.handle.reset() {
            return Step::Done(Err(FetchError::Reset(kind)));
        }
        if self
            .handle
            .fill
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .rekeying
        {
            return Step::Wait {
                at_ms: self.deadline,
                jitter_ms: 0,
            };
        }
        if let Some(result) = self.over() {
            return Step::Done(result);
        }
        let request = match &self.stage {
            Stage::Head { .. } => Request::new(Method::Head, Target::Stream),
            Stage::Index { download, .. } => download.index_request(self.token),
            Stage::Pack(pack) => pack.request(),
            Stage::Disk => {
                return Step::Done(Err(FetchError::Unavailable(
                    "fill disk job is still running".into(),
                )));
            }
        };
        Step::Send(Box::new(request), self.attempt)
    }

    pub(crate) fn token_changed(&mut self) {
        self.retry.token_changed();
        if self.wake_at.is_some() && self.retry.wakes() {
            self.wake_at = Some(0);
        }
    }

    pub(crate) fn answered(&mut self, exchange: Exchange, now_ms: u64) -> Step {
        if self.handle.fills_retired() {
            return Step::Done(Err(FetchError::Retired));
        }
        if self
            .handle
            .fill
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .rekeying
        {
            return Step::Wait {
                at_ms: self.deadline,
                jitter_ms: 0,
            };
        }
        if now_ms >= self.deadline {
            return Step::Done(Err(FetchError::Unavailable(
                "page fetch deadline exceeded".into(),
            )));
        }
        if let Exchange::Answered(answer) = &exchange {
            let other_token = match &answer.typed {
                Ok(Typed::IncarnationMismatch(mismatch)) => mismatch.current,
                Ok(Typed::ReadRefused { incarnation }) => *incarnation,
                Ok(Typed::PackRead { incarnation, .. }) => Some(*incarnation),
                Ok(Typed::SnapshotRead { read, .. }) => Some(read.incarnation),
                _ => None,
            };
            // The history changed: the HEAD decides between a history that inherits this one and
            // a rewind. The fill carries on under no other token until a HEAD decides it: a fill
            // that gives up first fails `unavailable` (a HEAD that did not answer shows no loss),
            // and the next fill decides again.
            if other_token.is_some_and(|token| token != self.token) {
                return self.recheck(false, now_ms);
            }
            match &mut self.stage {
                Stage::Head { released } => {
                    if let Ok(Typed::Head {
                        identity,
                        stream: Some(head),
                    }) = &answer.typed
                        && answer.status == 200
                    {
                        if crate::open::table::check_identity(
                            identity.as_ref(),
                            Some(&self.handle.cluster_id),
                        )
                        .is_err()
                        {
                            return Step::Done(Err(FetchError::Unavailable(
                                "page fetch HEAD belongs to another server".into(),
                            )));
                        }
                        // Another token: the binding's own (it re-keyed since this fill began), or
                        // one whose history inherits the fill's, the binding's or the one before
                        // the binding's ([`BindingHandle::previous`], while the acknowledged offset
                        // lies within what the binding's history inherited of it) from at or after
                        // the acknowledged offset, as the replicator decides a re-key. The bytes
                        // this fill reads (a snapshot at or below that offset) are the same under
                        // it, so the fill carries on under it. Any other history is the binding's
                        // to decide ([`Fill::undecided`]).
                        let binding = self.handle.incarnation();
                        if head.incarnation() != self.token {
                            let previous = crate::replicator::answer::previous_token(
                                self.handle.previous(),
                                self.acknowledged,
                            );
                            if head.incarnation() != binding
                                && ![Some(self.token), Some(binding), previous]
                                    .into_iter()
                                    .flatten()
                                    .any(|ours| {
                                        crate::replicator::answer::inherits(
                                            head,
                                            ours,
                                            self.acknowledged,
                                        )
                                    })
                            {
                                return self.undecided(head, binding, now_ms);
                            }
                            self.token = head.incarnation();
                        }
                        self.limit = head.max_request_bytes().max(1);
                        let snapshot = match head.snapshot().filter(|s| {
                            crate::lazy::qualifies(self.base.offset, s.offset, self.acknowledged)
                        }) {
                            Some(snapshot) => snapshot,
                            None if *released => {
                                return Step::Done(Err(if self.handle.role == Role::Reader {
                                    FetchError::Stale
                                } else {
                                    FetchError::Unavailable(
                                        "released pack has no qualifying snapshot".into(),
                                    )
                                }));
                            }
                            None => self.base,
                        };
                        self.stage = Stage::Index {
                            download: Download {
                                snapshot,
                                at: 0,
                                total: None,
                                chunk: self.limit,
                                whole: head.max_snapshot_bytes().unwrap_or(self.limit),
                                retried: false,
                            },
                            bytes: Vec::new(),
                        };
                        return self.next();
                    }
                }
                Stage::Index { download, bytes } => {
                    if let Ok(Typed::SnapshotRead { read, range }) = &answer.typed
                        && matches!(answer.status, 200 | 206)
                        && read.incarnation == self.token
                        && let Some(chunk) =
                            download.continued(read, *range, answer.body.len() as u64)
                    {
                        if chunk.at == 0 {
                            bytes.clear();
                        }
                        bytes.extend_from_slice(&answer.body);
                        if chunk.complete {
                            let (first, count) = self
                                .handle
                                .fill
                                .lock()
                                .unwrap_or_else(PoisonError::into_inner)
                                .absent_run(self.segment, self.count);
                            let result = crate::lazy::check_index(bytes, download.snapshot)
                                .and_then(|index| {
                                    PackDownload::run(
                                        &index,
                                        download.snapshot,
                                        self.token,
                                        first,
                                        count.min(self.most),
                                        self.limit,
                                    )
                                    .map(|pack| (index, pack))
                                });
                            match result {
                                Ok((index, pack)) => {
                                    self.handle
                                        .fill
                                        .lock()
                                        .unwrap_or_else(PoisonError::into_inner)
                                        .index = Some(CachedIndex {
                                        snapshot: download.snapshot,
                                        token: self.token,
                                        index: Arc::new(index),
                                        limit: self.limit,
                                    });
                                    self.stage = Stage::Pack(pack);
                                    return self.next();
                                }
                                Err(_) => {
                                    download.at = 0;
                                    download.total = None;
                                    bytes.clear();
                                }
                            }
                        } else {
                            return self.next();
                        }
                    } else if answer.status == 404 {
                        let released = download.snapshot;
                        self.forget_index(released);
                        return self.recheck(true, now_ms);
                    }
                }
                Stage::Pack(pack) => {
                    if answer.status == 404 {
                        let released = pack.snapshot();
                        self.forget_index(released);
                        return self.recheck(true, now_ms);
                    }
                    if let Ok(result) = pack.feed(answer) {
                        match result {
                            Some(bytes) => {
                                self.handle
                                    .fill
                                    .lock()
                                    .unwrap_or_else(PoisonError::into_inner)
                                    .reads
                                    .read(
                                        pack.segments().len() as u32,
                                        now_ms.saturating_sub(self.sent_ms),
                                    );
                                let job = Job {
                                    handle: Arc::clone(&self.handle),
                                    token: self.binding_token,
                                    segment: pack.first(),
                                    segments: pack.segments().to_vec(),
                                    bytes,
                                };
                                self.stage = Stage::Disk;
                                return Step::Disk(job);
                            }
                            None => return self.next(),
                        }
                    }
                }
                Stage::Disk => {}
            }
        }
        if matches!(&exchange, Exchange::Answered(answer) if (200..300).contains(&answer.status)) {
            return self.failed(
                &Exchange::NoAnswer(crate::wire::NoAnswer::Lost {
                    reason: "invalid index or pack response".into(),
                }),
                now_ms,
            );
        }
        self.failed(&exchange, now_ms)
    }

    pub(crate) fn disk_done(&mut self, result: Result<(), FetchError>, now_ms: u64) -> Step {
        match result {
            Ok(()) => {
                if let Some(result) = self.over() {
                    return Step::Done(result);
                }
                // A run whose segments are not all in one range of a pack goes on with the rest.
                let cached = Self::cached(
                    &self.handle,
                    self.base,
                    self.acknowledged,
                    self.segment,
                    self.count,
                    self.most,
                );
                self.stage = match cached {
                    Some((pack, limit, token)) => {
                        (self.limit, self.token) = (limit, token);
                        Stage::Pack(pack)
                    }
                    None => Stage::Head { released: false },
                };
                self.next()
            }
            Err(FetchError::Retired) => Step::Done(Err(FetchError::Retired)),
            Err(FetchError::Reset(kind)) => Step::Done(Err(FetchError::Reset(kind))),
            Err(_) => {
                // Corrupt pack bytes are retried from an index, with the ordinary backoff.
                self.stage = Stage::Head { released: false };
                self.most = (self.most / 2).max(1);
                self.failed(
                    &Exchange::NoAnswer(crate::wire::NoAnswer::Lost {
                        reason: "segment decode or disk fill failed".into(),
                    }),
                    now_ms,
                )
            }
        }
    }

    fn failed(&mut self, exchange: &Exchange, now_ms: u64) -> Step {
        // A path that cuts large answers off still carries small ones.
        if let Stage::Pack(pack) = &mut self.stage {
            self.most = (self.most / 2).max(1);
            pack.shorten(self.most);
        }
        match self.retry.failed(exchange, now_ms) {
            Failure::Again {
                at_ms,
                jitter_ms,
                attempt,
            } => {
                self.attempt = attempt;
                Step::Wait { at_ms, jitter_ms }
            }
            Failure::Restart => self.recheck(false, now_ms),
            Failure::Closed => {
                Step::Done(Err(FetchError::Unavailable("page fetch refused".into())))
            }
        }
    }

    /// Whether the driver should ask the replicator to decide a history this fill met, once.
    pub(crate) fn take_history_check(&mut self) -> bool {
        std::mem::take(&mut self.history_check)
    }

    /// A HEAD named a history this fill could not show inheriting its own, the binding's or the
    /// one before the binding's (design: History). One HEAD names one previous token, so after
    /// two history events with a write between them it cannot tell an inheriting chain from a
    /// loss: a fill never resets an owner, whose `rewound` comes from its replicator's HEAD or
    /// the donor of its sparse re-key.
    ///
    /// An owner's replicator decides with its HEAD ([`crate::replicator::Event::HistoryCheck`]),
    /// and the fill sends its HEAD again after the recheck backoff: a re-key leaves the binding's
    /// token in it and the fill carries on, a reset ends the fill with that reset, and a fill that
    /// gives up first fails `unavailable` as any other. A reader has no replicator, so its HEAD
    /// is its binding's decision: a history whose previous token is one the reader holds, or
    /// that names none, did not keep what it acknowledged and resets it `rewound`; one that names
    /// a token the reader never held may be a chain it cannot see through, so it resets `stale`,
    /// and the reopen builds from the current history.
    fn undecided(
        &mut self,
        head: &ursula_headers::StreamHead,
        binding: Incarnation,
        now_ms: u64,
    ) -> Step {
        if self.handle.role == Role::Owner {
            self.history_check = true;
            return self.recheck(false, now_ms);
        }
        let held = [
            Some(self.token),
            Some(binding),
            self.handle.previous().map(|p| p.previous_incarnation),
        ];
        let lost = head
            .inherited()
            .is_none_or(|i| held.contains(&Some(i.previous_incarnation)));
        Step::Done(Err(if lost {
            FetchError::Reset(ResetKind::Rewound)
        } else {
            FetchError::Stale
        }))
    }

    /// After the open's backoff, the HEAD again (`released`: the snapshot's index or pack answered
    /// `404`), at most [`MAX_BUILD_RECHECKS`] times. A deleted stream or a route that keeps
    /// refusing then fails `unavailable` instead of sending HEADs at round-trip speed.
    fn recheck(&mut self, released: bool, now_ms: u64) -> Step {
        self.rechecks = self.rechecks.saturating_add(1);
        if self.rechecks > MAX_BUILD_RECHECKS {
            return Step::Done(Err(FetchError::Unavailable(format!(
                "page fetch gave up after {MAX_BUILD_RECHECKS} HEADs that disagreed with its reads"
            ))));
        }
        self.stage = Stage::Head { released };
        match self.recheck.backoff(None, Attempt::default(), now_ms) {
            Next::Wait {
                at_ms, jitter_ms, ..
            } => Step::Wait { at_ms, jitter_ms },
            Next::Resend(_) | Next::Head(_) | Next::Reset(_) => self.next(),
        }
    }

    /// Drops the cached index of `snapshot`, whose index or pack the server no longer serves.
    fn forget_index(&self, snapshot: SnapshotRef) {
        let mut cache = self
            .handle
            .fill
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if cache.index.as_ref().is_some_and(|c| c.snapshot == snapshot) {
            cache.index = None;
        }
    }
}

/// The most segments a job writes before it lets go of the fill lock: commits and reads of the
/// database wait for the lock, and a write is followed by an fdatasync.
const LOCKED_SEGMENTS: usize = 4;

#[derive(Debug)]
pub(crate) struct Job {
    handle: Arc<BindingHandle>,
    /// The binding's token when its fill began.
    token: Incarnation,
    /// The first of `segments`, which are neighbours.
    segment: u32,
    segments: Vec<crate::codec::packed_snapshot::Segment>,
    bytes: Vec<u8>,
}

impl Job {
    pub(crate) fn run(self) -> Result<(), FetchError> {
        let db = std::fs::File::options()
            .read(true)
            .write(true)
            .open(self.handle.generation.db())
            .map_err(|e| FetchError::Unavailable(e.to_string()))?;
        let mut first = self.segment;
        let mut rest = self.bytes.as_slice();
        for segments in self.segments.chunks(LOCKED_SEGMENTS) {
            let length = segments.iter().map(|s| s.length as usize).sum();
            let (bytes, after) = rest.split_at_checked(length).ok_or_else(|| {
                FetchError::Unavailable("pack range ends inside a segment".into())
            })?;
            let image =
                crate::lazy::decode_segments(segments, bytes).map_err(FetchError::Unavailable)?;
            self.install(&db, first, &image, length)?;
            first = first.saturating_add(segments.len() as u32);
            rest = after;
        }
        Ok(())
    }

    /// Writes the pages of `image`, whose first segment is `first` and which came as `fetched`
    /// bytes, and only then counts them present. What held when the fill began may have ended
    /// since the last call.
    fn install(
        &self,
        db: &std::fs::File,
        first: u32,
        image: &[u8],
        fetched: usize,
    ) -> Result<(), FetchError> {
        let mut cache = self
            .handle
            .fill
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if self.handle.fills_retired() {
            return Err(FetchError::Retired);
        }
        if let Some(kind) = self.handle.reset() {
            return Err(FetchError::Reset(kind));
        }
        if cache.rekeying {
            return Err(FetchError::Unavailable(
                "sparse re-key is preparing its source".into(),
            ));
        }
        // Under the fill lock only a re-key changes the binding's token (a rewind marks a reset,
        // checked above): the binding re-keyed since this fill began, so the fill reads again
        // under the new token and nothing resets.
        if self.handle.incarnation() != self.token {
            return Err(FetchError::Unavailable(
                "the binding re-keyed since this fill began".into(),
            ));
        }
        let map = cache
            .map
            .as_mut()
            .ok_or_else(|| FetchError::Unavailable("missing page map".into()))?;
        crate::lazy::install(map, db, first, image)
            .map_err(|e| FetchError::Unavailable(e.to_string()))?;
        cache.fetched_bytes = cache.fetched_bytes.saturating_add(fetched as u64);
        cache.error = None;
        Ok(())
    }
}
