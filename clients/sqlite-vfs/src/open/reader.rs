//! A reader's open after its HEAD (design: Readers): the reader rows ([`table::decide_reader`])
//! carried out, a catch-up in place of a trusted reader generation, and the row of an unreachable
//! stream.
//!
//! A reader holds no commit of its own, so its generation is the stream as of its open and nothing
//! else. A trusted one of the stream's token is caught up in place: the stream is read from the
//! log's acknowledged offset to the tail the HEAD named, under the token's precondition, and each
//! read's frames are logged, acknowledged and fsynced, then applied (a disk job,
//! [`crate::materialize::catch_up_files`]), so a crash midway replays. A `410` (retention passed
//! the acknowledged offset) builds anew, the old generation trashed, and a `412` or `404` sends the
//! HEAD again, which decides by the reader rows once more. Nothing is ever claimed or appended.
//!
//! When the first HEAD got no answer with nothing sent, a trusted reader generation opens as it
//! is, the stream as of its last open. Without one the open retries until its deadline.

use std::sync::Arc;

use ursula_headers::ClusterId;
use ursula_headers::Incarnation;
use ursula_headers::StreamHead;

use super::Failure;
use super::Fetch;
use super::OpenError;
use super::OpenStep;
use super::Opening;
use super::Phase;
use super::StreamState;
use super::head_request;
use super::local;
use super::summary;
use super::table;
use super::table::HeadSeen;
use super::table::Local;
use super::table::ReaderRow;
use super::table::ReaderUnreachableRow;
use crate::driver::Attach;
use crate::driver::disk::DiskJob;
use crate::generation::CanonicalPath;
use crate::generation::Fate;
use crate::generation::Root;
use crate::ids::Lineage;
use crate::ids::Position;
use crate::materialize::ForeignFrame;
use crate::materialize::LocalError;
use crate::materialize::Materialized;
use crate::replicator::answer::ReadDecision;
use crate::replicator::answer::decide_read;
use crate::transport::Attempt;
use crate::wire::Exchange;
use crate::wire::NoAnswer;
use crate::wire::Typed;

/// A reader's open, done: what its binding starts from.
#[derive(Debug)]
pub(crate) struct ReaderReady {
    pub(crate) name: CanonicalPath,
    /// The cache root the open was asked for, as its spec named it.
    pub(crate) dir: std::path::PathBuf,
    /// The reader directory, locked.
    pub(crate) root: Arc<Root>,
    pub(crate) m: Box<Materialized>,
    /// The cluster id of the HEAD the open read, or of the generation's log when the stream was
    /// unreachable.
    pub(crate) cluster_id: String,
    /// The stream's token, the same way.
    pub(crate) incarnation: Incarnation,
    /// The token the open's HEAD inherited from, if nothing was written since that event: a HEAD
    /// after a later history event with no write between names it again.
    pub(crate) previous_incarnation: Option<Incarnation>,
    /// The HEAD the open read named the stream closed: a reader reads a closed stream.
    pub(crate) closed: bool,
    pub(crate) attach: Attach,
}

/// A catch-up in place: the reads from the reader generation's acknowledged offset to the tail.
#[derive(Debug)]
pub(crate) struct CatchUp {
    fetch: Fetch,
    cluster_id: ClusterId,
    head: StreamHead,
    /// An owner catches up to a newer snapshot before its sparse re-key.
    rekey_from: Option<Incarnation>,
}

/// A catch-up in place whose generation a disk job holds, applying one read's frames.
#[derive(Debug)]
pub(crate) struct Applying(CatchUp);

impl Opening {
    /// The reader's HEAD answered, or got no answer.
    pub(super) fn reader_head_answered(
        mut self: Box<Self>,
        exchange: &Exchange,
        lineage: Lineage,
        now_ms: u64,
    ) -> OpenStep {
        let answer = match exchange {
            Exchange::Answered(answer) => answer,
            // The first request got no answer and nothing went out: the stream is unreachable.
            Exchange::NoAnswer(NoAnswer::NotSent { .. }) if self.retry.seen().is_none() => {
                return self.reader_unreachable(exchange, now_ms);
            }
            Exchange::NoAnswer(_) => return self.failed(exchange, now_ms),
        };
        let (identity, stream) = match &answer.typed {
            Ok(Typed::Head { identity, stream }) if matches!(answer.status, 200 | 404) => {
                (identity.clone(), *stream)
            }
            _ => return self.failed(exchange, now_ms),
        };
        self.retry.succeeded();
        let Some(prepared) = &mut self.prepared else {
            return OpenStep::Fail(OpenError::Panicked);
        };
        let found = std::mem::replace(&mut prepared.found, Local::None);
        let seen = HeadSeen {
            identity: identity.as_ref(),
            stream: stream.as_ref(),
            content_type: answer.content_type.as_deref(),
        };
        match table::decide_reader(found, seen) {
            ReaderRow::Refuse(refused) => OpenStep::Fail(refused.into()),
            ReaderRow::Build { cluster_id, head } => {
                self.build(lineage, cluster_id, head, Fate::Trash)
            }
            ReaderRow::CatchUp {
                local: m,
                cluster_id,
                head,
            } => {
                let fetch = Fetch::new(
                    head.incarnation(),
                    m.recovered.acked_offset,
                    head.next_offset(),
                    None,
                );
                let catch_up = CatchUp {
                    fetch,
                    cluster_id,
                    head,
                    rekey_from: None,
                };
                self.catch_up_next(m, catch_up)
            }
        }
    }

    /// Case 3 of sparse re-key: with no pending commits, read the retained log up to the
    /// newer snapshot first. A lost prefix uses the existing rebuild and salvage path.
    pub(super) fn catch_up_before_rekey(
        self: Box<Self>,
        m: Box<Materialized>,
        cluster_id: ClusterId,
        head: StreamHead,
        from: Incarnation,
    ) -> OpenStep {
        let end = head.snapshot().map_or(head.next_offset(), |s| s.offset);
        let fetch = Fetch::new(head.incarnation(), m.log.acknowledged_offset(), end, None);
        self.catch_up_next(m, CatchUp {
            fetch,
            cluster_id,
            head,
            rekey_from: Some(from),
        })
    }

    /// The reader's first HEAD got no answer with nothing sent: a trusted reader generation opens
    /// as it is, and otherwise the open retries until its deadline.
    fn reader_unreachable(mut self: Box<Self>, exchange: &Exchange, now_ms: u64) -> OpenStep {
        let Some(prepared) = &mut self.prepared else {
            return OpenStep::Fail(OpenError::Panicked);
        };
        let found = std::mem::replace(&mut prepared.found, Local::None);
        match table::decide_reader_unreachable(found) {
            ReaderUnreachableRow::Open { local: m } => {
                let header = &m.recovered.header;
                let (cluster_id, incarnation) = (header.cluster_id.clone(), header.incarnation);
                // Whether the stream closed since is unknown: reported open.
                self.reader_ready(m, &cluster_id, (incarnation, None), false, Attach::Resumed)
            }
            ReaderUnreachableRow::Wait { local: found } => {
                prepared.found = found;
                self.failed(exchange, now_ms)
            }
        }
    }

    /// The catch-up's next read, or the reader done once the tail is read.
    fn catch_up_next(mut self: Box<Self>, mut m: Box<Materialized>, catch_up: CatchUp) -> OpenStep {
        if catch_up.fetch.done() {
            if let Some(from) = catch_up.rekey_from {
                // This catch-up started without pending commits and every applied read was
                // acknowledged before BASE. Refresh the open-time summary for the takeover.
                m.recovered.acked = m.log.acked();
                m.recovered.acked_offset = m.log.acknowledged_offset();
                m.recovered.log_bytes = m.log.log_bytes();
                m.recovered.records.clear();
                return self.takeover(
                    m,
                    catch_up.cluster_id,
                    &catch_up.head,
                    catch_up.fetch.highest_epoch,
                    Attach::ReKeyed,
                    Some(from),
                );
            }
            let cluster_id = catch_up.cluster_id.as_str().to_owned();
            let tokens = tokens(&catch_up.head);
            let closed = catch_up.head.closed();
            return self.reader_ready(m, &cluster_id, tokens, closed, Attach::CaughtUp);
        }
        let request = catch_up.fetch.request();
        self.phase = Phase::CatchingUp { m, catch_up };
        OpenStep::Send {
            opening: self,
            request,
            attempt: Attempt::default(),
        }
    }

    /// The answer to a read of the catch-up.
    pub(super) fn catch_up_answered(
        mut self: Box<Self>,
        m: Box<Materialized>,
        mut catch_up: CatchUp,
        exchange: &Exchange,
        lineage: Lineage,
        now_ms: u64,
    ) -> OpenStep {
        match decide_read(exchange, catch_up.head.incarnation()) {
            ReadDecision::Bytes { next } => {
                self.retry.succeeded();
                let body = match exchange {
                    Exchange::Answered(answer) => answer.body.as_slice(),
                    Exchange::NoAnswer(_) => &[],
                };
                match catch_up.fetch.feed(body, next) {
                    Ok(frames) if frames.is_empty() => self.catch_up_next(m, catch_up),
                    Ok(frames) => self.catch_up_apply(m, catch_up, frames),
                    Err(e) => OpenStep::Fail(e),
                }
            }
            // Retention passed what the reader generation acknowledged: a build replaces it, from
            // a HEAD whatever token the `410` names.
            ReadDecision::Gone { .. } => {
                self.retry.succeeded();
                let fate = if catch_up.rekey_from.is_some() {
                    Fate::Salvage(super::salvage_manifest(
                        &m,
                        crate::salvage::Reason::HistoryChanged,
                        Some(catch_up.head.incarnation()),
                    ))
                } else {
                    Fate::Trash
                };
                drop(m);
                let CatchUp {
                    cluster_id, head, ..
                } = catch_up;
                self.build(lineage, cluster_id, head, fate)
            }
            ReadDecision::Common(_) => match self.retry.failed(exchange, now_ms) {
                Failure::Again {
                    at_ms,
                    jitter_ms,
                    attempt,
                } => {
                    self.resend = Some((catch_up.fetch.request(), attempt));
                    self.phase = Phase::CatchingUp { m, catch_up };
                    OpenStep::Timer {
                        opening: self,
                        at_ms,
                        jitter_ms,
                    }
                }
                // A `412` or `404`: the HEAD decides again, by the reader rows.
                Failure::Restart => {
                    let Some(prepared) = &mut self.prepared else {
                        return OpenStep::Fail(OpenError::Panicked);
                    };
                    prepared.found = Local::Trusted(summary(&m), m);
                    self.phase = Phase::Head;
                    OpenStep::Send {
                        opening: self,
                        request: head_request(),
                        attempt: Attempt::default(),
                    }
                }
                Failure::Closed => OpenStep::Fail(OpenError::StreamState(StreamState::Closed)),
            },
        }
    }

    /// One read's frames into the reader generation, a disk job.
    fn catch_up_apply(
        mut self: Box<Self>,
        m: Box<Materialized>,
        catch_up: CatchUp,
        frames: Vec<ForeignFrame>,
    ) -> OpenStep {
        let Some(prepared) = &self.prepared else {
            return OpenStep::Fail(OpenError::Panicked);
        };
        let job = DiskJob::CatchUp {
            m,
            frames,
            root: Arc::clone(&prepared.root),
        };
        self.phase = Phase::CatchUpApplying(Applying(catch_up));
        OpenStep::Disk { opening: self, job }
    }

    /// A read's frames are applied: the next read.
    pub(super) fn caught_up(
        self: Box<Self>,
        m: Box<Materialized>,
        Applying(catch_up): Applying,
        outcome: Result<(Position, u64), LocalError>,
    ) -> OpenStep {
        match outcome {
            Ok(_) => self.catch_up_next(m, catch_up),
            Err(e) => OpenStep::Fail(local(e)),
        }
    }

    /// The reader done with `m`, bound under `cluster_id` and `incarnation` (of a stream the open
    /// found `closed` or not) in the reader directory the open prepared.
    pub(super) fn reader_ready(
        self: Box<Self>,
        m: Box<Materialized>,
        cluster_id: &str,
        (incarnation, previous_incarnation): (Incarnation, Option<Incarnation>),
        closed: bool,
        attach: Attach,
    ) -> OpenStep {
        let this = *self;
        let Some(prepared) = this.prepared else {
            return OpenStep::Fail(OpenError::Panicked);
        };
        OpenStep::Reader(Box::new(ReaderReady {
            name: this.name,
            dir: this.spec.dir,
            root: prepared.root,
            m,
            cluster_id: cluster_id.to_owned(),
            incarnation,
            previous_incarnation,
            closed,
            attach,
        }))
    }
}

/// The token `head` names, and the one its history inherited from while nothing was written
/// since that event, for a reader bound from it. The reader caught up to `head`'s next offset, so
/// with a write since, it holds bytes only the current history has, above the inherited offset: a
/// later history of the token from before (a restore) may differ there.
pub(super) fn tokens(head: &StreamHead) -> (Incarnation, Option<Incarnation>) {
    (
        head.incarnation(),
        head.inherited()
            .filter(|i| head.next_offset() <= i.offset)
            .map(|i| i.previous_incarnation),
    )
}
