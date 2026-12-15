//! The snapshot thread of a bound database (design: Snapshots): snapshots published keyed by offset
//! and digest, and retention one snapshot behind.
//!
//! A snapshot is due past [`default_due_bytes`] of acknowledged frames. The private connection
//! fixes a read view at k, waits for its durable ACK(k, W), then publishes dirty segments through
//! [`packed`]. The UPM1 reference moves only after confirmed publication and before retention moves
//! one snapshot behind. Fills and main-db durability belong to the generation's existing fill lock
//! and F2 path.

pub(crate) mod packed;

use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::hash::Hasher;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::OnceLock;
use std::sync::PoisonError;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::thread::JoinHandle;
use std::time::Duration;
use std::time::Instant;

use ursula_headers::ClusterId;
use ursula_headers::Epoch;
use ursula_headers::ErrorCode;
use ursula_headers::Incarnation;
use ursula_headers::IncarnationPrecondition;
use ursula_headers::MAX_SNAPSHOT_PARTS;
use ursula_headers::Offset;
use ursula_headers::ProducerRequestHeaders;
use ursula_headers::ReleaseLine;
use ursula_headers::SizeLimit;
use ursula_headers::SnapshotDigest;
use ursula_headers::SnapshotRef;
use ursula_headers::StreamHead;
use ursula_headers::WriteOutcome;

use crate::codec::PAGE;
use crate::codec::packed_snapshot::Index;
use crate::codec::page_map::PageMap;
use crate::codec::page_map::Reference;
use crate::codec::segment::RecordBody;
use crate::codec::snapshot::SnapshotError;
use crate::codec::snapshot::SnapshotFields;
use crate::config::SnapshotHold;
use crate::db::Binding;
use crate::db::LogRefused;
use crate::db::Window;
use crate::driver::Role;
use crate::driver::runtime::DriverGone;
use crate::driver::runtime::driver;
use crate::host::Checkpoint;
use crate::host::HostError;
use crate::host::Private;
use crate::ids::CommitId;
use crate::ids::Position;
use crate::log;
use crate::log::Level;
use crate::open::table::IdentityRefused;
use crate::open::table::check_identity;
use crate::replicator::BoundaryReceipt;
use crate::replicator::ResetKind;
use crate::replicator::backoff::BACKOFF_CAP_MS;
use crate::replicator::backoff::RETRY_AFTER_CAP_MS;
use crate::replicator::backoff::backoff_ms;
use crate::transport::Attempt;
use crate::transport::Transport;
use crate::wire::Answer;
use crate::wire::Exchange;
use crate::wire::Method;
use crate::wire::NoAnswer;
use crate::wire::Request;
use crate::wire::Target;
use crate::wire::Typed;

/// The minimum acknowledged tail that justifies a publish.
const DUE_MIN_BYTES: u64 = 8 << 20;
/// The tail that makes a publish due however much is dirty, unless most of it is uploaded again.
const DUE_NEW_BYTES: u64 = 64 << 20;
/// The tail that always makes a publish due, and so the larger part of what a fresh open replays.
const DUE_MAX_BYTES: u64 = 256 << 20;
/// What a publish may upload again for each byte of the tail, while that is below
/// [`DUE_MAX_BYTES`].
const DUE_REWRITE_RATIO: u64 = 4;

/// The compressed length of each segment of `snapshot`'s index.
#[derive(Debug, Clone)]
pub(crate) struct Lengths {
    snapshot: SnapshotRef,
    segments: Vec<u32>,
}

impl Lengths {
    pub(crate) fn of(snapshot: SnapshotRef, index: &Index) -> Self {
        Self {
            snapshot,
            segments: index.segments.iter().map(|s| s.length).collect(),
        }
    }

    /// Only for a page map whose reference is this snapshot (offset and digest): the segments of
    /// any other snapshot may hold other pages, in other lengths.
    fn for_reference(&self, reference: Reference) -> &[u32] {
        if self.snapshot == reference.snapshot {
            &self.segments
        } else {
            &[]
        }
    }
}

/// The estimated compressed bytes of the segments a publish uploads.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Dirty {
    /// All of them.
    new: u64,
    /// Those the latest snapshot holds an older version of, by its index: uploaded again. Zero
    /// where the index is not known, or there is none to reuse.
    again: u64,
}

impl Dirty {
    /// The segments of `map` written since `reference`, whose lengths are those of the latest
    /// snapshot's index. A segment it does not hold counts uncompressed.
    fn since(map: &PageMap, reference: Reference, lengths: &[u32]) -> Self {
        map.last_written
            .iter()
            .enumerate()
            .filter(|(_, written)| **written > reference.position)
            .fold(Self::default(), |sum, (j, _)| {
                let held = lengths.get(j).copied().map(u64::from);
                Self {
                    new: sum
                        .new
                        .saturating_add(held.unwrap_or(64_u64.saturating_mul(PAGE as u64))),
                    again: sum.again.saturating_add(held.unwrap_or(0)),
                }
            })
    }
}

/// The acknowledged frame threshold from the estimated dirty compressed bytes.
fn due_bytes(dirty: Dirty) -> u64 {
    crate::config::snapshot_due_bytes().unwrap_or_else(|| default_due_bytes(dirty))
}

/// The tail grows past 64 MiB only while a publish would upload more than four times the tail
/// again: changes spread over a large database touch most of its segments, and every publish
/// uploads those whole. Appended data is uploaded once whenever the publish runs, so it never
/// lengthens the tail.
fn default_due_bytes(dirty: Dirty) -> u64 {
    dirty
        .new
        .clamp(DUE_MIN_BYTES, DUE_NEW_BYTES)
        .max((dirty.again / DUE_REWRITE_RATIO).min(DUE_MAX_BYTES))
}

/// What the snapshot thread waits on: a request, a reschedule, the stop, and the receipts of the
/// boundaries it asked the driver for.
#[derive(Debug, Default)]
struct WakeState {
    requested: bool,
    rescheduled: bool,
    stopped: bool,
    receipts: Vec<BoundaryReceipt>,
}

/// Wakes a bound database's snapshot thread, and hands it the receipts of its boundaries.
#[derive(Debug, Default)]
pub(crate) struct Snapper {
    state: Mutex<WakeState>,
    cv: Condvar,
}

impl Snapper {
    fn lock(&self) -> MutexGuard<'_, WakeState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A snapshot is due.
    pub(crate) fn request(&self) {
        self.lock().requested = true;
        self.cv.notify_all();
    }

    /// The wait after a failure moved: a sleep ends early to look at it again.
    pub(crate) fn reschedule(&self) {
        self.lock().rescheduled = true;
        self.cv.notify_all();
    }

    pub(crate) fn stopped(&self) -> bool {
        self.lock().stopped
    }

    /// The binding retired or reset: the thread ends after its attempt.
    pub(crate) fn stop(&self) {
        self.lock().stopped = true;
        self.cv.notify_all();
    }

    /// The driver acknowledged (or passed) a boundary.
    pub(crate) fn receipt(&self, receipt: BoundaryReceipt) {
        self.lock().receipts.push(receipt);
        self.cv.notify_all();
    }

    /// Waits for a request (true) or the stop (false).
    pub(crate) fn wait(&self) -> bool {
        let mut s = self.lock();
        loop {
            if s.stopped {
                return false;
            }
            if std::mem::take(&mut s.requested) {
                return true;
            }
            s = self.cv.wait(s).unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// Sleeps until `deadline` or a reschedule (true), or the stop (false). Requests do not end
    /// it: they stay for the next [`Snapper::wait`].
    pub(crate) fn sleep_until(&self, deadline: Instant) -> bool {
        let mut s = self.lock();
        loop {
            if s.stopped {
                return false;
            }
            if std::mem::take(&mut s.rescheduled) {
                return true;
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return true;
            }
            s = self
                .cv
                .wait_timeout(s, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }

    /// Forgets the receipts of earlier attempts.
    fn clear_receipts(&self) {
        self.lock().receipts.clear();
    }

    /// Waits for the receipt of boundary `position`; `None` once stopped.
    pub(crate) fn wait_receipt(&self, position: Position) -> Option<BoundaryReceipt> {
        let mut s = self.lock();
        loop {
            if s.stopped {
                return None;
            }
            if let Some(at) = s.receipts.iter().position(|r| r.position == position) {
                return Some(s.receipts.swap_remove(at));
            }
            s = self.cv.wait(s).unwrap_or_else(PoisonError::into_inner);
        }
    }
}

/// What status reports of a binding's snapshots (design: Status).
#[derive(Debug, Clone, Default)]
pub(crate) struct SnapshotStatus {
    /// The latest snapshot this binding published, and when.
    pub(crate) published: Option<(Offset, Instant)>,
    /// The run of failed attempts since the last that published.
    pub(crate) failing: Option<SnapshotFailing>,
    /// Snapshots stopped for good: why.
    pub(crate) stopped: Option<String>,
}

impl SnapshotStatus {
    /// What `snapshot.error` reports.
    pub(crate) fn error(&self) -> Option<&str> {
        self.stopped
            .as_deref()
            .or(self.failing.as_ref().map(|f| f.error.as_str()))
    }
}

/// A bound database's snapshots, shared by its snapshot thread, the driver and status.
#[derive(Debug)]
pub(crate) struct Snapshots {
    pub(crate) snapper: Snapper,
    /// The threshold the thread last computed ([`due_bytes`]).
    due_bytes: AtomicU64,
    status: Mutex<SnapshotStatus>,
    /// The compressed length of each segment in a snapshot's index, and that snapshot. None
    /// until this binding publishes one or reads the latest ([`learn_lengths`]).
    compressed_lengths: Mutex<Option<Lengths>>,
    /// Whether [`learn_lengths`] has tried since the last publish.
    lengths_tried: AtomicBool,
    pack_sizes: Mutex<
        Option<(
            Incarnation,
            std::collections::BTreeMap<ursula_headers::PackId, u64>,
        )>,
    >,
    /// The snapshot an owner's open bound over while its generation owes a packed snapshot
    /// ([`owed`]): set at bind, cleared once an attempt publishes or is superseded.
    force: Mutex<Option<SnapshotRef>>,
}

impl Default for Snapshots {
    fn default() -> Self {
        Self {
            snapper: Snapper::default(),
            due_bytes: AtomicU64::new(due_bytes(Dirty::default())),
            status: Mutex::new(SnapshotStatus::default()),
            compressed_lengths: Mutex::new(None),
            lengths_tried: AtomicBool::new(false),
            pack_sizes: Mutex::new(None),
            force: Mutex::new(None),
        }
    }
}

impl Snapshots {
    pub(crate) fn due_bytes(&self) -> u64 {
        self.due_bytes.load(Ordering::Acquire)
    }

    fn set_due_bytes(&self, bytes: u64) {
        self.due_bytes.store(bytes, Ordering::Release);
    }

    /// The binding owes a packed snapshot in place of `bound` ([`owed`]): one is due at once,
    /// with no threshold, until an attempt publishes or is superseded.
    pub(crate) fn force(&self, bound: SnapshotRef) {
        *self.force.lock().unwrap_or_else(PoisonError::into_inner) = Some(bound);
        self.set_due_bytes(0);
    }

    /// The snapshot a forced attempt replaces, while the binding owes one.
    pub(crate) fn forced(&self) -> Option<SnapshotRef> {
        *self.force.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// An attempt published, or another snapshot superseded it: nothing is owed any more.
    fn settle(&self) {
        *self.force.lock().unwrap_or_else(PoisonError::into_inner) = None;
    }

    fn lock(&self) -> MutexGuard<'_, SnapshotStatus> {
        self.status.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn status(&self) -> SnapshotStatus {
        self.lock().clone()
    }

    /// `log_bytes` frame bytes are acknowledged since the latest snapshot: due past the
    /// threshold, the thread wakes.
    pub(crate) fn acknowledged(&self, log_bytes: u64) {
        let rescheduled = self
            .lock()
            .failing
            .as_mut()
            .is_some_and(|f| f.commit_acknowledged(Instant::now()));
        if rescheduled {
            self.snapper.reschedule();
        }
        if log_bytes > self.due_bytes() {
            self.snapper.request();
        }
    }

    /// The token requests carry changed (design: Transport): an attempt a `401` failed goes again
    /// at once.
    pub(crate) fn token_changed(&self) {
        let rescheduled = self
            .lock()
            .failing
            .as_mut()
            .is_some_and(|f| f.token_changed(Instant::now()));
        if rescheduled {
            self.snapper.reschedule();
        }
    }
}

/// What an owner's binding owes at bind: a packed snapshot in place of `head_snapshot`, the one its
/// open's HEAD named, when its generation has no packed reference (for example a whole build from
/// a 0.11 `USS3` body, a generation built whole under 0.12.0, a donor's fill, a packed publish that
/// never confirmed, or a generation built before the stream had a snapshot). Without a reference
/// the threshold's estimate is the whole database, so each fresh open would download it whole
/// until 8 to 64 MiB of commits. A reader owes nothing, nor does a stream with no snapshot (it
/// waits for the threshold), nor a provisional bind, which had no open HEAD.
pub(crate) fn owed(
    role: Role,
    head_snapshot: Option<SnapshotRef>,
    reference: Option<Reference>,
) -> Option<SnapshotRef> {
    head_snapshot.filter(|_| role == Role::Owner && reference.is_none())
}

/// Whether a forced attempt keyed at `offset` waits (`Busy`): the HEAD it sent first names, at
/// that very offset, the snapshot the open bound over (by digest). A publish there would meet a
/// body that is not its own, a `Conflict` that stops snapshots for the binding's life; the
/// binding's claim moves its acknowledged offset past it. Equality only: an owner below another
/// owner's later snapshot goes on to be superseded, and our own packed snapshot at `offset` (a
/// retry after a publish that never confirmed) has another digest, so the retry confirms it.
fn waits_for_claim(forced: Option<SnapshotRef>, head: Option<SnapshotRef>, offset: Offset) -> bool {
    forced.is_some_and(|bound| {
        head.is_some_and(|head| head.offset == offset && head.digest == bound.digest)
    })
}

/// What [`durable_ack`] writes before the snapshot of `k` keyed at `offset`, the log's latest ACK
/// being (`acked`, `acked_offset`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AckWrite {
    /// The latest ACK covers `k` at `offset` or past it: an fsync makes it durable.
    Sync,
    /// `ACK(k, offset)`, then an fsync.
    Append,
    /// The latest ACK and the snapshot disagree: past `k` at an offset short of `offset`, or below
    /// `k` at an offset past it. Positions and offsets rise together, so this is never reached;
    /// if it were, publishing would run ahead of the durable ACK or appending would lower its
    /// offset, so the attempt writes nothing and publishes nothing.
    Inconsistent,
}

/// Never lowers either field. An ACK past `k` carries an offset at or past `offset` (positions and
/// offsets rise together), so it only needs its fsync, as does one at `k` whose offset reaches
/// `offset`. One at `k` short of `offset` (ACK records are written lazily, so the latest can
/// trail the acknowledgement) or below `k` (whose offset is at most `offset`) gets
/// `ACK(k, offset)`.
fn ack_write(acked: Position, acked_offset: Offset, k: Position, offset: Offset) -> AckWrite {
    if (acked > k && acked_offset < offset) || (acked < k && acked_offset > offset) {
        AckWrite::Inconsistent
    } else if acked > k || (acked == k && acked_offset >= offset) {
        AckWrite::Sync
    } else {
        AckWrite::Append
    }
}

/// Whether the ACK the snapshot of `k` relies on is durable ([`durable_ack`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Acked {
    Durable,
    /// [`AckWrite::Inconsistent`]: the attempt is skipped.
    Inconsistent,
}

/// The snapshot threads of the process, joined as they end.
fn threads() -> MutexGuard<'static, Vec<JoinHandle<()>>> {
    static T: OnceLock<Mutex<Vec<JoinHandle<()>>>> = OnceLock::new();
    T.get_or_init(Default::default)
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
}

/// Starts the snapshot thread of `b`, which ends once the binding retires or resets.
pub(crate) fn spawn(b: &Arc<Binding>) {
    // A binding that owes a packed snapshot takes it at once ([`owed`]).
    if b.handle.snapshots.forced().is_some() {
        b.handle.snapshots.snapper.request();
    }
    let binding = Arc::clone(b);
    let spawned = std::thread::Builder::new()
        .name("ursula-vfs-snapshot".to_owned())
        .spawn(move || {
            crate::guard::contain("snapshot_thread", || (), || run(&binding));
        });
    match spawned {
        Ok(handle) => {
            let mut threads = threads();
            let (done, running): (Vec<_>, Vec<_>) =
                threads.drain(..).partition(JoinHandle::is_finished);
            *threads = running;
            threads.push(handle);
            drop(threads);
            for handle in done {
                if handle.join().is_err() {
                    log::emit(Level::Error, "snapshot_thread_panicked", &[]);
                }
            }
        }
        Err(e) => log::emit(Level::Error, "snapshot_thread_failed", &[
            ("file", &b.path),
            ("error", &e),
        ]),
    }
}

/// The db file's size in pages, and whether a snapshot is due (recording the threshold): at once
/// while the binding owes one ([`owed`]).
fn due(b: &Binding) -> (u32, bool) {
    let db_bytes = std::fs::metadata(b.handle.generation.db()).map_or(0, |m| m.len());
    let pages = u32::try_from(db_bytes.checked_div(PAGE as u64).unwrap_or(0)).unwrap_or(u32::MAX);
    if b.handle.snapshots.forced().is_some() {
        b.handle.snapshots.set_due_bytes(0);
        return (pages, true);
    }
    let dirty = {
        let cache = b.handle.fill.lock().unwrap_or_else(PoisonError::into_inner);
        let lengths = snapshots_lengths(b);
        cache
            .map
            .as_ref()
            .and_then(|map| {
                let reference = map.reference?;
                let known = lengths
                    .as_ref()
                    .map_or(&[][..], |l| l.for_reference(reference));
                Some(Dirty::since(map, reference, known))
            })
            .unwrap_or(Dirty {
                new: db_bytes,
                again: 0,
            })
    };
    let threshold = due_bytes(dirty);
    let snapshots = &b.handle.snapshots;
    snapshots.set_due_bytes(threshold);
    (pages, b.handle.replication().log_bytes > threshold)
}

/// How long [`learn_lengths`] may take in all.
const LEARN_LIMIT: Duration = Duration::from_secs(10);

/// Reads the segment lengths of the latest snapshot's index for a binding that has a reference
/// and has not published yet: without them [`Dirty::again`] is unknown and the tail stays at most
/// 64 MiB. Returns whether it read them. It only refines the threshold, so it holds back a
/// snapshot that is due by [`LEARN_LIMIT`] at most, once between publishes. A failure changes
/// nothing: the attempt goes on, and makes its own checks.
fn learn_lengths(b: &Binding) -> bool {
    let has_reference = b
        .handle
        .fill
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .map
        .as_ref()
        .is_some_and(|map| map.reference.is_some());
    if crate::config::snapshot_due_bytes().is_some()
        || b.handle.snapshots.forced().is_some()
        || !has_reference
        || snapshots_lengths(b).is_some()
        || b.handle
            .snapshots
            .lengths_tried
            .swap(true, Ordering::AcqRel)
    {
        return false;
    }
    let transport = driver().transport(&b.url);
    let remote = Remote {
        transport: transport.as_ref(),
        snapper: &b.handle.snapshots.snapper,
        cluster_id: &b.handle.cluster_id,
        incarnation: b.handle.incarnation(),
    };
    let Some(deadline) = Instant::now().checked_add(LEARN_LIMIT) else {
        return false;
    };
    let budget = Budget::By(deadline);
    match packed::latest_lengths(&remote, b.handle.replication().request_limit, budget) {
        Ok(Some(lengths)) => {
            *snapshots_lengths(b) = Some(lengths);
            true
        }
        _ => false,
    }
}

/// The snapshot thread's loop.
fn run(b: &Binding) {
    let snapshots = &b.handle.snapshots;
    let snapper = &snapshots.snapper;
    let mut busy = Duration::from_millis(10);
    while snapper.wait() {
        // After a failure, the next attempt waits, unless the database shrank.
        loop {
            let (pages, _) = due(b);
            let hold = snapshots
                .status()
                .failing
                .filter(|f| f.holds_back(pages, Instant::now()))
                .map(|f| f.until);
            match hold {
                Some(until) if !snapper.sleep_until(until) => return,
                Some(_) => {}
                None => break,
            }
        }
        if b.handle.reset().is_some() || snapper.stopped() {
            return;
        }
        let (pages, is_due) = due(b);
        if !is_due || (learn_lengths(b) && !due(b).1) {
            continue;
        }
        if b.handle.reset().is_some() || snapper.stopped() {
            return;
        }
        let attempt = attempt(b);
        let now = Instant::now();
        match attempt {
            Ok(Outcome::Busy) => {
                let until = now.checked_add(busy).unwrap_or(now);
                if !snapper.sleep_until(until) {
                    return;
                }
                busy = busy.saturating_mul(2).min(Duration::from_secs(1));
                snapper.request();
            }
            Ok(Outcome::Skipped) => {}
            Ok(Outcome::Published { offset } | Outcome::Superseded { offset }) => {
                busy = Duration::from_millis(10);
                snapshots.settle();
                let mut status = snapshots.lock();
                status.failing = None;
                status.published = Some((offset, now));
                drop(status);
                log::emit(Level::Info, "snapshot_published", &[
                    ("file", &b.path),
                    ("offset", &offset),
                ]);
                if due(b).1 {
                    snapper.request();
                }
            }
            Err(e) if e.stops() => {
                log::emit(Level::Error, "snapshots_stopped", &[
                    ("file", &b.path),
                    ("reason", &e),
                ]);
                snapshots.lock().stopped = Some(e.to_string());
                return;
            }
            Err(e) => {
                let kind = e.kind();
                let failing = {
                    let mut status = snapshots.lock();
                    let failing = SnapshotFailing::failed(
                        status.failing.as_ref(),
                        kind,
                        e.to_string(),
                        pages,
                        e.retry_after(),
                        now,
                    );
                    status.failing = Some(failing.clone());
                    failing
                };
                log::emit(Level::Warn, "snapshot_failed", &[
                    ("file", &b.path),
                    ("stream", &b.url),
                    ("failures", &failing.count),
                    (
                        "retry_ms",
                        &failing.until.saturating_duration_since(now).as_millis(),
                    ),
                    ("kind", &kind.name()),
                    ("reason", &e),
                ]);
                // Taken once the wait ends, if still due then.
                snapper.request();
            }
        }
    }
}

/// What an attempt came to, short of a failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Outcome {
    Published {
        offset: Offset,
    },
    /// A later snapshot was published first: it covers this one.
    Superseded {
        offset: Offset,
    },
    /// Another connection's checkpoint, or a reader, kept frames out of the db file: soon again.
    Busy,
    /// Stopped, or no longer bound: nothing to do.
    Skipped,
}

/// Why an attempt failed.
/// What the last attempt of a request that never got a definite answer met.
#[derive(Debug, thiserror::Error)]
pub(crate) enum OutageCause {
    #[error("no answer: {0:?}")]
    NoAnswer(NoAnswer),
    #[error("status {0}")]
    Status(u16),
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum SnapshotFailure {
    #[error("the private connection: {0}")]
    Host(#[from] HostError),
    #[error("{op} {}: {source}", .path.display())]
    Io {
        op: &'static str,
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("packed snapshot: {0}")]
    Packed(#[from] packed::Error),
    #[error("the snapshot base or batch changed; restart with a fresh HEAD and fresh batches")]
    Replan { retry_after: Option<Duration> },
    #[error("page map: {0}")]
    PageMap(#[from] crate::codec::page_map::PageMapError),
    #[error("the snapshot body: {0}")]
    Body(#[from] SnapshotError),
    #[error("request_too_large: a snapshot body of {bytes} bytes is not published: {bound}")]
    TooLarge { bytes: u64, bound: SizeBound },
    #[error("stream_state: the stream holds another snapshot at offset {offset}")]
    Conflict { offset: Offset },
    #[error("the stream answered {status} to the {what}")]
    Status { what: &'static str, status: u16 },
    #[error("the stream answered the {what} with malformed headers")]
    Malformed { what: &'static str },
    /// The stream answered under another token: the binding re-keys or resets meanwhile, and the
    /// next attempt runs under the token it has then.
    #[error("the stream answered under another token")]
    TokenChanged,
    /// A HEAD answered as another deployment: the binding blocks `wrong_cluster` until a routing
    /// fix (design: Identity).
    #[error("wrong_cluster: the stream answers as cluster {found}, not {expected}")]
    WrongCluster { expected: String, found: ClusterId },
    /// A HEAD answered without the server's identity (design: Identity): nothing is published.
    #[error(
        "no_server_identity: the stream's HEAD answer carries no Ursula-Protocol and \
         Ursula-Cluster-Id"
    )]
    NoServerIdentity,
    /// A HEAD answered as a server of another release line (design: Identity): nothing is
    /// published.
    #[error(
        "protocol_mismatch: the server runs release {}, this extension is {}",
        ReleaseLine(*.found),
        ReleaseLine(ursula_headers::PROTOCOL_LINE)
    )]
    ProtocolMismatch { found: u32 },
    #[error("unavailable: the {what} got no definite answer: {cause}")]
    Outage {
        what: &'static str,
        cause: OutageCause,
        retry_after: Option<Duration>,
    },
    /// A part met the stream's limit of staged parts (`429`): the parts were discarded, and the
    /// next attempt stages again.
    #[error("unavailable: the stream holds as many staged parts as it takes (status {status})")]
    StagedPartsFull { status: u16 },
    #[error("the binding reset")]
    Reset,
    #[error(transparent)]
    Driver(#[from] DriverGone),
}

/// The bound a snapshot body that cannot be published passes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum SizeBound {
    /// The request limit `L` of a single request, which a `413` named.
    #[error("above the request limit of {0} bytes")]
    Request(u64),
    /// The snapshot limit of a commit in parts, which the HEAD or a `413` named.
    #[error("above the snapshot limit of {0} bytes")]
    Snapshot(u64),
    /// More than `MAX_SNAPSHOT_PARTS` parts of `L` bytes.
    #[error("more than {MAX_SNAPSHOT_PARTS} parts of the request limit of {part_bytes} bytes")]
    Parts { part_bytes: u64 },
    #[error("above the packed snapshot limit of {0} bytes")]
    Packed(u64),
    #[error("above the pending pack bound {0:?}")]
    Pending(ursula_headers::PendingPacksLimit),
    #[error("more than {} packs", ursula_headers::MAX_SNAPSHOT_PACKS)]
    Packs,
    /// A `413` that named no limit.
    #[error("above a limit the stream did not name")]
    Unnamed,
}

impl From<IdentityRefused> for SnapshotFailure {
    fn from(refused: IdentityRefused) -> Self {
        match refused {
            IdentityRefused::NoServerIdentity => Self::NoServerIdentity,
            IdentityRefused::ProtocolMismatch { found } => Self::ProtocolMismatch { found },
            IdentityRefused::WrongCluster { local, stream } => Self::WrongCluster {
                expected: local,
                found: stream,
            },
        }
    }
}

impl SnapshotFailure {
    fn kind(&self) -> FailureKind {
        match self {
            Self::TooLarge { .. } => FailureKind::Size,
            Self::Outage { .. } | Self::StagedPartsFull { .. } => FailureKind::Outage,
            Self::Status { status: 401, .. } => FailureKind::Unauthorized,
            _ => FailureKind::Other,
        }
    }

    /// Whether snapshots stop for this binding: it reset, or the stream holds another snapshot
    /// at the offset this one would take.
    pub(crate) fn stops(&self) -> bool {
        matches!(self, Self::Reset | Self::Conflict { .. } | Self::Driver(_))
    }

    fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::Outage { retry_after, .. } | Self::Replan { retry_after } => *retry_after,
            _ => None,
        }
    }
}

pub(crate) fn io(op: &'static str, path: &Path) -> impl FnOnce(std::io::Error) -> SnapshotFailure {
    let path = path.to_owned();
    move |source| SnapshotFailure::Io { op, path, source }
}

/// The window, closed when dropped, which wakes the commits waiting on it.
struct WindowGuard<'a>(&'a Binding);

impl Drop for WindowGuard<'_> {
    fn drop(&mut self) {
        self.0.lock().window = Window::Closed;
        self.0.notify_decided();
    }
}

/// How often the snapshot thread looks at a window it wants again: decisions and checkpoint
/// ends wake it, this only bounds a missed wake-up.
const WINDOW_POLL: Duration = Duration::from_millis(100);

/// Opens the window once no logged commit is undecided and no other connection checkpoints, and
/// returns `k`, the last logged commit. `None` when the binding stopped meanwhile.
fn open_window(b: &Binding) -> Option<(WindowGuard<'_>, Position)> {
    let mut c = b.lock();
    c.window = Window::Wanted;
    // Wanted, a commit point waits for it at most a second: wake those waiting.
    b.notify_decided();
    loop {
        if b.reset_kind().is_some() || b.handle.snapshots.snapper.stopped() {
            c.window = Window::Closed;
            drop(c);
            b.notify_decided();
            return None;
        }
        if c.undecided.is_empty() && c.checkpoint.is_none() {
            break;
        }
        c = b.wait_decided(c, WINDOW_POLL);
    }
    c.window = Window::Open;
    let k = b.handle.last_commit();
    drop(c);
    Some((WindowGuard(b), k))
}

/// The temp files of an attempt, in the generation's directory, removed when dropped.
struct Temp(PathBuf);

impl Drop for Temp {
    fn drop(&mut self) {
        match std::fs::remove_file(&self.0) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => log::emit(Level::Warn, "snapshot_temp_left", &[
                ("path", &self.0.display()),
                ("error", &e),
            ]),
        }
    }
}

/// One snapshot attempt (see the module docs).
fn attempt(b: &Binding) -> Result<Outcome, SnapshotFailure> {
    let snapper = &b.handle.snapshots.snapper;
    let transport = driver().transport(&b.url);
    let remote = Remote {
        transport: transport.as_ref(),
        snapper,
        cluster_id: &b.handle.cluster_id,
        incarnation: b.handle.incarnation(),
    };
    // Before the checkpoint, the copy and the compression: an idle binding learns of a history
    // change or a misroute only when it sends, so the HEAD finds out first, and a probe makes the
    // replicator re-key, reset or block meanwhile.
    let head = match remote.head() {
        Ok(head) => head,
        Err(e) => {
            if matches!(e, SnapshotFailure::TokenChanged) {
                driver().sync(b.id, None, false)?;
            }
            return Err(e);
        }
    };
    let forced = b.handle.snapshots.forced();
    let hosts = b.handle.connections();
    let conn = match Private::open(&b.path) {
        Ok(conn) => conn,
        // No connection of the host held the binding as it opened: it is retiring, or the host has
        // not connected yet (its first connection asks again). Nothing to snapshot now.
        Err(HostError::SqliteOpen { .. }) if hosts == 0 || b.handle.connections() == 0 => {
            return Ok(Outcome::Skipped);
        }
        Err(e) => return Err(e.into()),
    };
    // Outside the window, so the checkpoint inside it (which commits wait for) only covers the
    // frames committed in between.
    conn.checkpoint()?;
    let Some((window, k)) = open_window(b) else {
        return Ok(Outcome::Skipped);
    };
    // A binding that owes a packed snapshot publishes one even with no commit of its own.
    if k == Position(0) && forced.is_none() {
        return Ok(Outcome::Skipped);
    }
    snapper.clear_receipts();
    driver().boundary(b.id, k)?;
    // A checkpoint another connection started after the window opened makes this one busy (it
    // gets no busy handler): retried briefly, it only covers frames up to `k` too.
    let mut tries: u32 = 0;
    loop {
        match conn.checkpoint()? {
            Checkpoint::Done => break,
            Checkpoint::Busy if tries < 50 => {
                tries = tries.saturating_add(1);
                std::thread::sleep(Duration::from_millis(2));
            }
            Checkpoint::Busy | Checkpoint::Pinned => return Ok(Outcome::Busy),
        }
    }
    // The read transaction sees exactly `k`. While it lasts no checkpoint writes newer frames into
    // the db file (a reader at mark 0 blocks backfill) and no closing connection checkpoints (that
    // needs an EXCLUSIVE lock), so the pages copied are those of `k`.
    conn.exec(c"BEGIN")?;
    conn.query(c"SELECT count(*) FROM sqlite_schema")?;
    let pages = conn
        .query(c"PRAGMA page_count")?
        .first()
        .and_then(|n| u32::try_from(*n).ok())
        .unwrap_or(0);
    let dir = &b.handle.generation.dir;
    // The checkpoint has applied all records through k. Capture this map before the window
    // opens to later commits. A complete generation starts tracking with no reusable reference.
    let map = {
        let mut cache = b.handle.fill.lock().unwrap_or_else(PoisonError::into_inner);
        if cache.invalid.is_some() {
            return Err(crate::codec::page_map::PageMapError::Invalid.into());
        }
        let map = cache.map.get_or_insert_with(|| {
            let mut map = PageMap {
                lineage: b.handle.generation.lineage,
                base: SnapshotRef {
                    offset: Offset::ZERO,
                    digest: SnapshotDigest::from_bytes([0; 32]),
                },
                reference: None,
                pages,
                fetch_limit: 0,
                present: vec![0; pages.div_ceil(8) as usize],
                last_written: vec![k; crate::codec::packed_snapshot::segment_count(pages) as usize],
            };
            for page in 1..=pages {
                map.set_present(page);
            }
            map
        });
        map.clone()
    };
    drop(window);
    if let Err(e) = conn.sync_db() {
        b.reset(ResetKind::LocalDamage, &format_args!("snapshot: {e}"));
        return Err(SnapshotFailure::Reset);
    }
    // Written under the map writer lock, never from the copy above: a donor's or a BASE's newer
    // map may already be on disk, and an older copy written over it would lose its pages.
    b.handle.persist_map(k)?;
    // While the private connection is open the binding cannot retire: the log is still its own.
    base(b, k, &conn)?;
    let hold = SnapshotHold::begin();
    drop(hold);
    let Some(receipt) = snapper.wait_receipt(k) else {
        return Ok(Outcome::Skipped);
    };
    let Some(offset) = receipt.offset else {
        // Acknowledged without a receipt ending at `k`: nothing to key a snapshot by this time.
        log::emit(Level::Info, "snapshot_skipped", &[
            ("file", &b.path),
            ("position", &k.0),
            ("reason", &"acknowledged without a receipt ending there"),
        ]);
        return Ok(Outcome::Skipped);
    };
    if waits_for_claim(forced, head.snapshot(), offset) {
        return Ok(Outcome::Busy);
    }
    // The snapshot never runs ahead of the durable acknowledged position: the 410 rule trusts a
    // snapshot of our lineage only at or below it (design: Reconcile).
    if durable_ack(b, k, offset, receipt.log_bytes)? == Acked::Inconsistent {
        return Ok(Outcome::Skipped);
    }
    let fields = SnapshotFields {
        offset,
        epoch: receipt.epoch.unwrap_or(Epoch::ZERO),
        last: CommitId {
            lineage: b.handle.generation.lineage,
            position: k,
        },
    };
    let mut known_sizes = b
        .handle
        .snapshots
        .pack_sizes
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take()
        .filter(|(token, _sizes)| *token == remote.incarnation)
        .map(|(_token, sizes)| sizes)
        .unwrap_or_default();
    // The read view at `k` ends once every page the publish needs is encoded (`encoded`), before
    // the uploads.
    let ended = std::cell::Cell::new(false);
    let published = packed::publish_cached(
        &remote,
        &packed::Minted::new(dir, &b.url, remote.incarnation),
        fields,
        pages,
        Some(&map),
        b.handle.replication().request_limit,
        &mut known_sizes,
        |first, count| {
            let mut image = Vec::with_capacity((count as usize).saturating_mul(PAGE));
            conn.copy_page_range(first, count, &mut image)?;
            Ok(image)
        },
        || {
            conn.exec(c"COMMIT")?;
            ended.set(true);
            Ok(())
        },
        |snapshot| {
            let _commits = b.lock();
            conn.sync_db()?;
            if b.reset_kind().is_some() {
                return Err(SnapshotFailure::Reset);
            }
            if b.handle.incarnation() != remote.incarnation {
                return Err(SnapshotFailure::TokenChanged);
            }
            // Lock order as in `BindingHandle::persist_map`: the commit lock, the map writer, then
            // fill, which is held only to encode; the write is outside it.
            let _writer = b
                .handle
                .map_writer
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let reference = Reference {
                snapshot,
                token: remote.incarnation,
                position: k,
            };
            let encoded = {
                let cache = b.handle.fill.lock().unwrap_or_else(PoisonError::into_inner);
                let mut next = cache
                    .map
                    .clone()
                    .ok_or(crate::codec::page_map::PageMapError::Invalid)?;
                next.reference = Some(reference);
                next.encode()?
            };
            PageMap::write_encoded(&encoded, &dir.join("db-upm"))?;
            if let Some(map) = b
                .handle
                .fill
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .map
                .as_mut()
            {
                map.reference = Some(reference);
            }
            Ok(())
        },
    );
    *b.handle
        .snapshots
        .pack_sizes
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some((remote.incarnation, known_sizes));
    let published = published?;
    if !ended.get() {
        conn.exec(c"COMMIT")?;
    }
    // A later snapshot than ours superseded it: its index is not known here.
    *snapshots_lengths(b) = published
        .index
        .as_ref()
        .map(|index| Lengths::of(published.snapshot, index));
    b.handle
        .snapshots
        .lengths_tried
        .store(false, Ordering::Release);
    driver().snapshotted(b.id, receipt.log_bytes)?;
    Ok(published.outcome)
}

fn snapshots_lengths(b: &Binding) -> MutexGuard<'_, Option<Lengths>> {
    b.handle
        .snapshots
        .compressed_lengths
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
}

/// Makes ACK(`k`, `offset`) durable before the snapshot of `k` is published: appends it unless
/// the log's latest ACK covers it ([`ack_write`]), then fsyncs the log. A latest ACK that disagrees
/// with the snapshot is logged and nothing is written ([`Acked::Inconsistent`]). A failure resets
/// the binding `local_damage`. The reset is checked under the log's lock
/// ([`Binding::log_unless_reset`]): an open that copies the generation after a reset finds every
/// ACK a published snapshot relies on in the copy.
fn durable_ack(
    b: &Binding,
    k: Position,
    offset: Offset,
    log_bytes: u64,
) -> Result<Acked, SnapshotFailure> {
    let commits = b.lock();
    let written = match b.log_unless_reset() {
        Err(LogRefused::Reset(_)) => return Err(SnapshotFailure::Reset),
        Ok(mut log) => match ack_write(log.acked(), log.acknowledged_offset(), k, offset) {
            AckWrite::Sync => log.sync(),
            AckWrite::Append => log
                .append(&RecordBody::Ack {
                    acked: k,
                    acked_offset: offset,
                    log_bytes,
                })
                .and_then(|_position| log.sync()),
            AckWrite::Inconsistent => {
                log::emit(Level::Error, "snapshot_ack_inconsistent", &[
                    ("file", &b.path),
                    ("position", &k.0),
                    ("offset", &offset),
                    ("log_acked", &log.acked().0),
                    ("log_offset", &log.acknowledged_offset()),
                ]);
                return Ok(Acked::Inconsistent);
            }
        },
        Err(LogRefused::Poisoned(_)) => {
            drop(commits);
            b.reset(
                ResetKind::Internal,
                &"snapshot: the log's lock was poisoned",
            );
            return Err(SnapshotFailure::Reset);
        }
    };
    if let Err(e) = written {
        drop(commits);
        b.reset(
            ResetKind::LocalDamage,
            &format_args!("snapshot: the ACK record: {e}"),
        );
        return Err(SnapshotFailure::Reset);
    }
    Ok(Acked::Durable)
}

/// Appends BASE(`k`) once the db file holds every commit up to `k` durably. A failure resets the
/// binding `local_damage`.
fn base(b: &Binding, k: Position, conn: &Private) -> Result<(), SnapshotFailure> {
    let mut c = b.lock();
    if b.reset_kind().is_some() {
        return Err(SnapshotFailure::Reset);
    }
    if c.based >= k {
        return Ok(());
    }
    // As in `vfs::base`: the fsync under `c` alone, then the map under the map writer lock.
    if let Err(e) = conn.sync_db() {
        drop(c);
        b.reset(ResetKind::LocalDamage, &e);
        return Err(SnapshotFailure::Reset);
    }
    let persisted = b.handle.persist_map(k);
    if let Err(e) = persisted {
        drop(c);
        b.reset(ResetKind::LocalDamage, &e);
        return Err(SnapshotFailure::Reset);
    }
    let appended = match b.log_unless_reset() {
        Ok(mut log) => log.append(&RecordBody::Base { position: k }).map(drop),
        Err(LogRefused::Reset(_)) => return Err(SnapshotFailure::Reset),
        Err(LogRefused::Poisoned(_)) => {
            drop(c);
            b.reset(
                ResetKind::Internal,
                &"snapshot: the log's lock was poisoned",
            );
            return Err(SnapshotFailure::Reset);
        }
    };
    if let Err(e) = appended {
        drop(c);
        b.reset(
            ResetKind::LocalDamage,
            &format_args!("snapshot: the BASE record: {e}"),
        );
        return Err(SnapshotFailure::Reset);
    }
    c.based = k;
    Ok(())
}

/// The stream as the snapshot thread reaches it: under the binding's cluster and token.
pub(crate) struct Remote<'a> {
    pub(crate) transport: &'a dyn Transport,
    /// Ends the retries once stopped, and sleeps between them.
    pub(crate) snapper: &'a Snapper,
    /// The deployment the binding's generation was built on.
    pub(crate) cluster_id: &'a str,
    pub(crate) incarnation: Incarnation,
}

/// Attempts per request before a publish fails as an outage. A parts commit is repeated for
/// [`COMMIT_DEADLINE`] instead.
const PUBLISH_ATTEMPTS: u32 = 6;
/// What a publish's requests are sent under.
pub(crate) const PUBLISH: Until = Until::Attempts(PUBLISH_ATTEMPTS);

/// How long a parts commit is repeated after answers that decide nothing: copying up to 1 GiB
/// on a node whose copy slots other commits hold can take long, and giving up means staging every
/// part again on the next attempt.
const COMMIT_DEADLINE: Duration = Duration::from_secs(30 * 60);

/// The stagings a commit repeats after a `400`, before it fails.
const COMMIT_RESTAGES: u32 = 1;

/// Whether an answer decides nothing, so the request goes out again. A write's answer goes by
/// what `ursula_headers::classify` read from it ([`Answer::outcome`]):
///
/// - `Unknown` at a `408`, a `429` or a `5xx` is sent again, but at a `501`, which no repeat
///   changes. `classify` reads every `429` as `Refused` today. The `429` here keeps an untyped
///   rate limit transient whatever it reads, since a snapshot write repeats safely by its offset
///   and digest. An unknown `1xx`, `2xx` or `3xx` is no answer of Ursula's, and the snapshotter
///   decides on it: a success never counts as published without the typed snapshot.
/// - `Refused` for load or routing is sent again: a `408` cut before any of the body was
///   forwarded, a `429`, and a `5xx` whose code proves nothing applied (`NO_LEADER` and the
///   pressure codes), but `NO_COLD_STORE`, which no repeat changes. Every other refusal decides.
/// - `Applied`, `Repeat` and `Redirected` decide.
///
/// A HEAD's answer, which is no write's, goes by the same statuses alone.
pub(crate) fn transient(answer: &Answer) -> bool {
    match &answer.outcome {
        Some(WriteOutcome::Unknown) => matches!(answer.status, 408 | 429 | 500 | 502..=599),
        Some(WriteOutcome::Refused(code)) => match answer.status {
            408 | 429 => true,
            500..=599 => code != &ErrorCode::NoColdStore,
            _ => false,
        },
        Some(WriteOutcome::Applied | WriteOutcome::Repeat | WriteOutcome::Redirected) => false,
        None => matches!(answer.status, 408 | 429 | 500 | 502..=599),
    }
}

/// [`transient`] for a part: a `429` naming the stream's limit of staged parts decides, since no
/// repeat of the part lifts it. Any other `429` (a rate limit) is sent again.
pub(crate) fn transient_part(answer: &Answer) -> bool {
    !matches!(answer.typed, Ok(Typed::StagedPartsFull)) && transient(answer)
}

impl Remote<'_> {
    fn keys(&self) -> ProducerRequestHeaders {
        ProducerRequestHeaders {
            producer: None,
            precondition: Some(IncarnationPrecondition {
                incarnation: self.incarnation,
            }),
        }
    }

    /// The stream's HEAD, when it answers as the binding's cluster under the binding's token.
    pub(crate) fn head(&self) -> Result<StreamHead, SnapshotFailure> {
        self.head_in(Budget::Publish)
    }

    /// [`Self::head`], sent under `budget`.
    pub(crate) fn head_in(&self, budget: Budget) -> Result<StreamHead, SnapshotFailure> {
        let head = self.send_in("HEAD", &Request::new(Method::Head, Target::Stream), budget)?;
        if let Ok(Typed::Head { identity, .. }) = &head.typed
            && matches!(head.status, 200 | 404)
        {
            // The open's identity check: a binding publishes only to its own line and cluster.
            check_identity(identity.as_ref(), Some(self.cluster_id))?;
        }
        match &head.typed {
            Ok(Typed::Head {
                stream: Some(head), ..
            }) if head.incarnation() == self.incarnation => Ok(*head),
            Ok(Typed::Head {
                stream: Some(_), ..
            }) => Err(SnapshotFailure::TokenChanged),
            _ => Err(SnapshotFailure::Status {
                what: "HEAD",
                status: head.status,
            }),
        }
    }

    /// Sends `request` until a definite answer: no answer and [`transient`] answers are sent
    /// again after backoff, at most [`PUBLISH_ATTEMPTS`] times.
    fn send(&self, what: &'static str, request: &Request) -> Result<Answer, SnapshotFailure> {
        self.send_until(what, request, PUBLISH, transient)
    }

    /// Sends `request` under `budget`. Past its deadline nothing more goes out.
    pub(crate) fn send_in(
        &self,
        what: &'static str,
        request: &Request,
        budget: Budget,
    ) -> Result<Answer, SnapshotFailure> {
        let Budget::By(deadline) = budget else {
            return self.send(what, request);
        };
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(SnapshotFailure::Outage {
                what,
                cause: OutageCause::NoAnswer(NoAnswer::NotSent {
                    reason: "past the caller's deadline".to_owned(),
                }),
                retry_after: None,
            });
        }
        let request = Request {
            within: Some(left),
            ..request.clone()
        };
        self.send_until(what, &request, Until::Attempts(1), transient)
    }

    /// Sends `request` until an answer that `retry` does not send again, or until `until` gives
    /// up: the same request every time, after backoff (at least the `Retry-After` asked for, up to
    /// a minute).
    pub(crate) fn send_until(
        &self,
        what: &'static str,
        request: &Request,
        until: Until,
        retry: fn(&Answer) -> bool,
    ) -> Result<Answer, SnapshotFailure> {
        let mut attempt = Attempt::default();
        let mut failures: u32 = 0;
        loop {
            let (cause, retry_after) = match self.transport.send(request, attempt) {
                Exchange::Answered(answer) if !retry(&answer) => return Ok(*answer),
                Exchange::Answered(answer) => {
                    attempt = Attempt::default();
                    (OutageCause::Status(answer.status), answer.retry_after)
                }
                Exchange::NoAnswer(no) => {
                    attempt = Attempt {
                        fresh_connection: true,
                        refresh_token: false,
                    };
                    (OutageCause::NoAnswer(no), None)
                }
            };
            failures = failures.saturating_add(1);
            let floor = retry_after.map_or(0, |after| {
                u64::try_from(after.as_millis())
                    .unwrap_or(u64::MAX)
                    .min(RETRY_AFTER_CAP_MS)
            });
            let wait = floor.max(backoff_ms(failures).min(BACKOFF_CAP_MS));
            let now = Instant::now();
            let next = now.checked_add(Duration::from_millis(wait)).unwrap_or(now);
            let gives_up = match until {
                Until::Attempts(attempts) => failures >= attempts,
                Until::Deadline(deadline) => next >= deadline,
            };
            if gives_up {
                return Err(SnapshotFailure::Outage {
                    what,
                    cause,
                    retry_after,
                });
            }
            if !self.snapper.sleep_until(next) {
                return Err(SnapshotFailure::Reset);
            }
        }
    }
}

/// How much time a sequence of requests may take.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Budget {
    /// A publish's: each request retried as [`PUBLISH`] allows.
    Publish,
    /// Until then in all: each request goes out once, within the time left, and none after.
    By(Instant),
}

/// When a request that gets no definite answer gives up.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Until {
    /// After this many attempts.
    Attempts(u32),
    /// Before an attempt that would go out after this.
    Deadline(Instant),
}

/// The bound a `413` named.
fn size_bound(limit: Option<SizeLimit>) -> SizeBound {
    match limit {
        Some(SizeLimit::Request(bytes)) => SizeBound::Request(bytes),
        Some(SizeLimit::Snapshot(bytes)) => SizeBound::Snapshot(bytes),
        Some(SizeLimit::PackedSnapshot(bytes)) => SizeBound::Packed(bytes),
        None => SizeBound::Unnamed,
    }
}

/// The wait after a first failed attempt.
const FIRST_RETRY: Duration = Duration::from_millis(100);

/// The longest wait between failed attempts: an hour while the body is too large for a layer in
/// front of the stream, which fails the same way until the database shrinks, and five minutes
/// after any other failure, so that a snapshot follows soon after its cause goes away.
const SIZE_RETRY_MAX: Duration = Duration::from_secs(3600);
const RETRY_MAX: Duration = Duration::from_secs(300);

/// What a failed snapshot attempt failed on, for the wait before the next one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FailureKind {
    /// The body is over a size limit in front of the stream.
    Size,
    /// No answer, or a 5xx: the server or a layer in front of it is unavailable.
    Outage,
    /// A `401`: the endpoint refused the token, until it changes.
    Unauthorized,
    /// Anything else.
    Other,
}

impl FailureKind {
    fn retry_max(self) -> Duration {
        match self {
            FailureKind::Size => SIZE_RETRY_MAX,
            FailureKind::Outage | FailureKind::Unauthorized | FailureKind::Other => RETRY_MAX,
        }
    }

    /// What the `snapshot_failed` log calls it.
    pub(crate) fn name(self) -> &'static str {
        match self {
            FailureKind::Size => "size",
            FailureKind::Outage => "outage",
            FailureKind::Unauthorized => "unauthorized",
            FailureKind::Other => "other",
        }
    }
}

/// Snapshot attempts that failed in a row, since the last one that published.
///
/// Each failure doubles the wait before the next attempt, from 100 ms up to the kind's limit, give
/// or take a fifth, so the owners a cluster-wide outage failed together do not try again together.
/// An attempt does not wait once the database is below three quarters of the image that last
/// failed. After an outage, the first acknowledged commit brings the next attempt forward, once a
/// run. After a `401`, a token change brings it forward to at once ([`Snapshots::token_changed`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SnapshotFailing {
    /// How many failed in a row.
    pub(crate) count: u32,
    /// Why the last one failed.
    pub(crate) error: String,
    pub(crate) kind: FailureKind,
    /// The size, in pages, of the image the last failure took.
    pub(crate) pages: u32,
    /// The wait after the last failure, before the jitter.
    pub(crate) wait: Duration,
    /// The next attempt starts no sooner, unless the database shrank (`holds_back`).
    pub(crate) until: Instant,
    /// A commit brought the next attempt forward in this run already.
    pub(crate) brought_forward: bool,
}

impl SnapshotFailing {
    /// The run after one more failure at `now`, after `last` (`None`: the first of a run). It
    /// waits at least `retry_after`, what the stream asked for.
    pub(crate) fn failed(
        last: Option<&SnapshotFailing>,
        kind: FailureKind,
        error: String,
        pages: u32,
        retry_after: Option<Duration>,
        now: Instant,
    ) -> SnapshotFailing {
        let first = FIRST_RETRY.min(kind.retry_max());
        let (count, wait, brought_forward) = match last {
            Some(last) => (
                last.count.saturating_add(1),
                last.wait.saturating_mul(2).clamp(first, kind.retry_max()),
                last.brought_forward,
            ),
            None => (1, first, false),
        };
        let until = [Some(jittered(wait)), retry_after]
            .into_iter()
            .flatten()
            .max()
            .and_then(|after| now.checked_add(after))
            .unwrap_or(now);
        SnapshotFailing {
            count,
            error,
            kind,
            pages,
            wait,
            until,
            brought_forward,
        }
    }

    /// Whether an attempt at `now`, with the database at `pages`, waits: until `until`, unless it
    /// is below three quarters of the image that last failed.
    pub(crate) fn holds_back(&self, pages: u32, now: Instant) -> bool {
        let shrank = u64::from(pages).saturating_mul(4) < u64::from(self.pages).saturating_mul(3);
        now < self.until && !shrank
    }

    /// A commit was acknowledged at `now`: after an outage the next attempt moves to a random
    /// point within `BROUGHT_FORWARD_SPREAD`, once a run. Whether it moved.
    pub(crate) fn commit_acknowledged(&mut self, now: Instant) -> bool {
        if self.kind != FailureKind::Outage || self.brought_forward || now >= self.until {
            return false;
        }
        let spread = self
            .until
            .saturating_duration_since(now)
            .min(BROUGHT_FORWARD_SPREAD);
        self.until = now
            .checked_add(spread.mul_f64(random_fraction()))
            .unwrap_or(now);
        self.brought_forward = true;
        true
    }

    /// The token requests carry changed at `now`: after a `401`, the next attempt starts at once.
    /// Whether it moved.
    pub(crate) fn token_changed(&mut self, now: Instant) -> bool {
        if self.kind != FailureKind::Unauthorized || now >= self.until {
            return false;
        }
        self.until = now;
        true
    }
}

/// How far after the commit that brings it forward an attempt may start.
const BROUGHT_FORWARD_SPREAD: Duration = Duration::from_secs(30);

/// A random number from 0 to 1, from the standard library's randomly keyed hasher.
fn random_fraction() -> f64 {
    RandomState::new().build_hasher().finish() as f64 / u64::MAX as f64
}

/// `wait` give or take a fifth.
fn jittered(wait: Duration) -> Duration {
    wait.mul_f64(0.8 + 0.4 * random_fraction())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;
    use std::time::Instant;

    use ursula_headers::Incarnation;
    use ursula_headers::Offset;
    use ursula_headers::SnapshotDigest;
    use ursula_headers::SnapshotRef;

    use super::AckWrite;
    use super::BROUGHT_FORWARD_SPREAD;
    use super::BoundaryReceipt;
    use super::FailureKind;
    use super::Position;
    use super::RETRY_MAX;
    use super::SIZE_RETRY_MAX;
    use super::Snapper;
    use super::SnapshotFailing;
    use super::SnapshotFailure;
    use super::Snapshots;
    use super::ack_write;
    use super::jittered;
    use super::owed;
    use super::waits_for_claim;
    use crate::codec::page_map::Reference;
    use crate::driver::Role;

    fn run(kind: FailureKind, n: usize, pages: u32, now: Instant) -> SnapshotFailing {
        let mut last: Option<SnapshotFailing> = None;
        for _ in 0..n {
            last = Some(SnapshotFailing::failed(
                last.as_ref(),
                kind,
                "e".into(),
                pages,
                None,
                now,
            ));
        }
        last.unwrap()
    }

    // Each failure doubles the wait, up to an hour for a body too large and five minutes
    // otherwise, and never less than the stream asked for.
    #[test]
    fn failures_double_the_wait_up_to_their_kinds_limit() {
        let now = Instant::now();
        assert_eq!(
            run(FailureKind::Other, 1, 0, now).wait,
            Duration::from_millis(100)
        );
        assert_eq!(
            run(FailureKind::Other, 3, 0, now).wait,
            Duration::from_millis(400)
        );
        assert_eq!(run(FailureKind::Other, 30, 0, now).wait, RETRY_MAX);
        assert_eq!(run(FailureKind::Size, 30, 0, now).wait, SIZE_RETRY_MAX);
        let asked = SnapshotFailing::failed(
            None,
            FailureKind::Outage,
            "e".into(),
            0,
            Some(Duration::from_secs(9)),
            now,
        );
        assert!(asked.until >= now + Duration::from_secs(9));
        assert_eq!(
            [
                FailureKind::Size,
                FailureKind::Outage,
                FailureKind::Unauthorized,
                FailureKind::Other
            ]
            .map(FailureKind::name),
            ["size", "outage", "unauthorized", "other"]
        );
    }

    #[test]
    fn a_failure_holds_the_next_attempt_back_until_its_wait_ends_or_the_database_shrinks() {
        let now = Instant::now();
        let failing = run(FailureKind::Size, 1, 400, now);
        for pages in [400, 401, 4000, 300] {
            assert!(failing.holds_back(pages, now), "{pages}");
        }
        assert!(!failing.holds_back(299, now));
        assert!(!failing.holds_back(400, failing.until));
    }

    // After an outage, the first commit acknowledged brings the next attempt forward, once a run,
    // and not after a failure about the body's size or anything else.
    #[test]
    fn a_commit_after_an_outage_brings_the_next_attempt_forward_once() {
        let now = Instant::now();
        let mut failing = run(FailureKind::Outage, 12, 0, now);
        assert!(failing.until.duration_since(now) > BROUGHT_FORWARD_SPREAD);
        assert!(failing.commit_acknowledged(now));
        assert!(failing.until.duration_since(now) <= BROUGHT_FORWARD_SPREAD);
        assert!(!failing.commit_acknowledged(now));
        let next = SnapshotFailing::failed(
            Some(&failing),
            FailureKind::Outage,
            "e".into(),
            0,
            None,
            now,
        );
        assert!(next.brought_forward);
        assert!(!run(FailureKind::Size, 1, 0, now).commit_acknowledged(now));
        assert!(!run(FailureKind::Other, 1, 0, now).commit_acknowledged(now));
    }

    // A `401` waits like any other failure, until the token changes: the next attempt then starts
    // at once. A token change brings no other failure forward.
    #[test]
    fn a_token_change_brings_an_attempt_a_401_failed_forward() {
        let now = Instant::now();
        let refused = SnapshotFailure::Status {
            what: "commit",
            status: 401,
        };
        assert_eq!(refused.kind(), FailureKind::Unauthorized);
        let forbidden = SnapshotFailure::Status {
            what: "commit",
            status: 403,
        };
        assert_eq!(forbidden.kind(), FailureKind::Other);
        let mut failing = run(FailureKind::Unauthorized, 30, 0, now);
        assert_eq!(failing.wait, RETRY_MAX);
        assert!(failing.holds_back(0, now));
        assert!(failing.token_changed(now));
        assert!(!failing.holds_back(0, now));
        assert!(!failing.token_changed(now), "due already");
        for kind in [FailureKind::Size, FailureKind::Outage, FailureKind::Other] {
            assert!(!run(kind, 1, 0, now).token_changed(now));
        }
    }

    #[test]
    fn waits_are_spread_by_a_fifth() {
        let wait = Duration::from_secs(10);
        let spread: Vec<Duration> = (0..200).map(|_| jittered(wait)).collect();
        assert!(
            spread
                .iter()
                .all(|d| *d >= wait.mul_f64(0.8) && *d <= wait.mul_f64(1.2))
        );
        assert!(spread.iter().any(|d| *d < wait.mul_f64(0.95)));
        assert!(spread.iter().any(|d| *d > wait.mul_f64(1.05)));
    }

    // A sleep ends at its deadline, a reschedule or the stop, never at a request, which stays for
    // the next wait.
    #[test]
    fn a_sleep_ends_at_its_deadline_a_reschedule_or_the_stop() {
        let snapper = Snapper::default();
        let later = Instant::now() + Duration::from_secs(3600);
        snapper.request();
        let started = Instant::now();
        assert!(snapper.sleep_until(started + Duration::from_millis(20)));
        assert!(started.elapsed() >= Duration::from_millis(20));
        assert!(snapper.wait());
        snapper.reschedule();
        assert!(snapper.sleep_until(later));
        snapper.stop();
        assert!(!snapper.sleep_until(later));
        assert!(!snapper.wait());
        assert!(snapper.stopped());
    }

    // A boundary's receipt waits for the thread, and a stop ends the wait.
    #[test]
    fn receipts_reach_the_waiting_attempt() {
        let snapper = std::sync::Arc::new(Snapper::default());
        let receipt = BoundaryReceipt {
            position: Position(7),
            offset: Some(Offset::from_u64(99)),
            epoch: None,
            log_bytes: 5,
        };
        let sender = std::sync::Arc::clone(&snapper);
        let other = BoundaryReceipt {
            position: Position(3),
            ..receipt
        };
        let thread = std::thread::spawn(move || {
            sender.receipt(other);
            sender.receipt(receipt);
        });
        assert_eq!(snapper.wait_receipt(Position(7)), Some(receipt));
        thread.join().unwrap();
        snapper.clear_receipts();
        snapper.stop();
        assert_eq!(snapper.wait_receipt(Position(3)), None);
    }

    fn snapshot_ref(offset: u64, digest: u8) -> SnapshotRef {
        SnapshotRef {
            offset: Offset::from_u64(offset),
            digest: SnapshotDigest::from_bytes([digest; 32]),
        }
    }

    // An owner's binding owes a packed snapshot when its open's HEAD named a snapshot and its
    // generation has no packed reference: a whole build from a 0.11 body, a generation built whole
    // under 0.12.0, or a donor's fill, which drops the reference. A reader, a stream with no
    // snapshot (or a provisional bind, which binds with none) and a generation with a reference owe
    // nothing.
    #[test]
    fn an_owner_without_a_packed_reference_owes_a_snapshot() {
        let bound = snapshot_ref(4096, 3);
        let reference = Reference {
            snapshot: snapshot_ref(8192, 4),
            token: Incarnation::try_from(1 << 52).unwrap(),
            position: Position(5),
        };
        assert_eq!(owed(Role::Owner, Some(bound), None), Some(bound));
        assert_eq!(owed(Role::Owner, Some(bound), Some(reference)), None);
        assert_eq!(owed(Role::Owner, None, None), None);
        assert_eq!(owed(Role::Reader, Some(bound), None), None);
    }

    // While owed, a snapshot is due at once (no threshold) until an attempt publishes or is
    // superseded.
    #[test]
    fn a_forced_snapshot_is_due_at_once_until_settled() {
        let snapshots = Snapshots::default();
        assert_eq!(snapshots.forced(), None);
        assert!(snapshots.due_bytes() > 0);
        let bound = snapshot_ref(4096, 3);
        snapshots.force(bound);
        assert_eq!(snapshots.forced(), Some(bound));
        assert_eq!(snapshots.due_bytes(), 0);
        snapshots.settle();
        assert_eq!(snapshots.forced(), None);
    }

    // A forced attempt waits only when the HEAD names, at the very offset it keys at, the snapshot
    // the open bound over. Below another owner's later snapshot it goes on (to be superseded), at
    // its own packed snapshot at that offset it goes on (to confirm it), and above the bound
    // snapshot it publishes. An attempt nothing forced never waits.
    #[test]
    fn a_forced_attempt_waits_only_at_the_bound_snapshot_itself() {
        let bound = snapshot_ref(4096, 3);
        let at = Offset::from_u64(4096);
        assert!(waits_for_claim(Some(bound), Some(bound), at));
        assert!(!waits_for_claim(None, Some(bound), at));
        assert!(!waits_for_claim(
            Some(bound),
            Some(bound),
            Offset::from_u64(5000)
        ));
        assert!(!waits_for_claim(
            Some(bound),
            Some(snapshot_ref(9000, 7)),
            at
        ));
        assert!(!waits_for_claim(
            Some(bound),
            Some(snapshot_ref(4096, 8)),
            at
        ));
        assert!(!waits_for_claim(Some(bound), None, at));
    }

    // The ACK a snapshot relies on is never lowered: one past `k`, or at `k` reaching the
    // snapshot's offset, needs only its fsync; one at `k` short of the offset (ACKs are written
    // lazily) or below `k` gets ACK(k, offset). One that disagrees with the snapshot (past `k`
    // short of its offset, or below `k` past it) writes nothing, so nothing is published.
    #[test]
    fn the_snapshot_ack_is_appended_unless_the_log_covers_it() {
        let k = Position(7);
        let w = Offset::from_u64(500);
        let short = Offset::from_u64(400);
        let past = Offset::from_u64(600);
        assert_eq!(ack_write(Position(8), past, k, w), AckWrite::Sync);
        assert_eq!(ack_write(k, w, k, w), AckWrite::Sync);
        assert_eq!(ack_write(k, past, k, w), AckWrite::Sync);
        assert_eq!(ack_write(k, short, k, w), AckWrite::Append);
        assert_eq!(ack_write(Position(6), short, k, w), AckWrite::Append);
        assert_eq!(ack_write(Position(6), w, k, w), AckWrite::Append);
        assert_eq!(ack_write(Position(8), short, k, w), AckWrite::Inconsistent);
        assert_eq!(ack_write(Position(6), past, k, w), AckWrite::Inconsistent);
    }
}
