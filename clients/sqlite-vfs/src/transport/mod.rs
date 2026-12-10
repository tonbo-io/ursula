//! Transports: one attempt of a [`Request`], and what came of it ([`Exchange`]).
//!
//! A transport never retries, never follows a redirect and keeps no state about writes: the
//! replicator decides what to send again and when. The driver calls [`send`] from blocking workers.
//! A proven ranged snapshot read can cover up to 32 MiB: [`send_all`] fetches its request-limit-sized
//! sub-ranges on at most four scoped threads and keeps their exchanges in input order. Only
//! contiguous `206` answers naming the same snapshot, incarnation, total and ETag merge; otherwise
//! the machine sees the first non-conforming answer, or a lost attempt if any answer is missing.
//! Each sub-answer has a hard buffer bound equal to its range: a whole body or an invalid range
//! is lost before reading its body, and excess bytes lose the attempt after a one-byte probe.
//!
//! Module map:
//!
//! - [`http`]: [`http::HttpTransport`] over blocking HTTP/1.1, and the agents, TLS and failure
//!   classes the 0.7 client shares with it.
//! - `model`: `ModelTransport`, the model server in process (tests and the `model` feature).

pub(crate) mod http;
#[cfg(any(test, feature = "model"))]
pub(crate) mod model;

use std::io::Read;

use ursula_headers::ByteRange;
use ursula_headers::ByteSpan;

use crate::wire::Answer;
use crate::wire::Exchange;
use crate::wire::Method;
use crate::wire::NoAnswer;
use crate::wire::Request;
use crate::wire::Target;
use crate::wire::Typed;

/// How an attempt goes out, after the attempts before it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Attempt {
    /// The attempt before got no answer: take a new connection rather than a pooled one that may
    /// be dead.
    pub(crate) fresh_connection: bool,
    /// The token was refused: read it again before sending.
    pub(crate) refresh_token: bool,
}

/// Sends one attempt of a request to one stream.
pub(crate) trait Transport: Send + Sync {
    fn send(&self, request: &Request, attempt: Attempt) -> Exchange;
}

/// The most attempts one blocking worker fans out at once.
const MAX_IN_FLIGHT: usize = 4;

/// Sends independent attempts concurrently, returning their exchanges in input order. Scoped
/// threads call the transport directly, never the driver's queues: the lane worker may wait
/// here without holding up work its children need. A model transport locks only its exchange.
pub(crate) fn send_all<T: Transport + ?Sized>(
    transport: &T,
    requests: &[(Request, Attempt)],
) -> Vec<Exchange> {
    let slots: Vec<std::sync::OnceLock<Exchange>> = requests
        .iter()
        .map(|_| std::sync::OnceLock::new())
        .collect();
    std::thread::scope(|scope| {
        let mut handles = Vec::new();
        for worker in 0..MAX_IN_FLIGHT.min(requests.len()) {
            let slots = &slots;
            let spawned = std::thread::Builder::new()
                .name("ursula-vfs-range".to_owned())
                .spawn_scoped(scope, move || {
                    for ((request, attempt), slot) in requests
                        .iter()
                        .zip(slots)
                        .skip(worker)
                        .step_by(MAX_IN_FLIGHT)
                    {
                        slot.get_or_init(|| transport.send(request, *attempt));
                    }
                });
            match spawned {
                Ok(handle) => handles.push(handle),
                Err(error) => {
                    for slot in slots.iter().skip(worker).step_by(MAX_IN_FLIGHT) {
                        slot.get_or_init(|| {
                            Exchange::NoAnswer(NoAnswer::NotSent {
                                reason: format!("could not start a transport worker: {error}"),
                            })
                        });
                    }
                }
            }
        }
        // Joining explicitly contains panics; any slot a failed worker leaves is lost.
        for handle in handles {
            handle.join().unwrap_or_default();
        }
    });
    slots
        .into_iter()
        .map(|slot| slot.into_inner().unwrap_or_else(lost))
        .collect()
}

fn lost() -> Exchange {
    Exchange::NoAnswer(NoAnswer::Lost {
        reason: "a split read lost an answer".to_owned(),
    })
}

/// Sends a machine request through any transport. Only a proven ranged snapshot download
/// carries a split; each sub-request has its own answer allowance and HTTP time limits.
pub(crate) fn send<T: Transport + ?Sized>(
    transport: &T,
    request: &Request,
    attempt: Attempt,
) -> Exchange {
    let Some(requests) = split_requests(request, attempt) else {
        return transport.send(request, attempt);
    };
    merge(&requests, send_all(transport, &requests))
}

/// Combines a split attempt. The virtual-time model driver uses the same merge after delivering
/// its sub-requests in order; the runtime delivers them through `send_all`.
pub(crate) fn merge(requests: &[(Request, Attempt)], exchanges: Vec<Exchange>) -> Exchange {
    // A partly answered fan-out is never NotSent: some of it may have gone out. Lost takes
    // precedence even over a definite refusal, so the machine retries with its whole-body wait.
    if exchanges.iter().any(|e| matches!(e, Exchange::NoAnswer(_))) {
        if exchanges
            .iter()
            .all(|e| matches!(e, Exchange::NoAnswer(NoAnswer::NotSent { .. })))
        {
            return exchanges.into_iter().next().unwrap_or_else(lost);
        }
        return lost();
    }
    merge_answers(requests, exchanges)
}

/// The bounded sub-requests of a split snapshot range, or an ordinary request. Kept separate
/// so the virtual-time model driver can deliver the same sub-requests deterministically.
pub(crate) fn split_requests(
    request: &Request,
    attempt: Attempt,
) -> Option<Vec<(Request, Attempt)>> {
    let size = request.split.filter(|size| *size > 0)?;
    let (Method::Get, Target::Snapshot { .. }, Some(ByteRange::Bounded { first, last })) =
        (request.method, request.target.clone(), request.range)
    else {
        return None;
    };
    let mut requests = Vec::new();
    let mut at = first;
    while at <= last {
        let end = at.saturating_add(size.saturating_sub(1)).min(last);
        let mut part = request.clone();
        part.range = Some(ByteRange::Bounded {
            first: at,
            last: end,
        });
        part.answer_bytes = end.saturating_sub(at).saturating_add(1);
        part.split_part = true;
        part.split = None;
        requests.push((part, attempt));
        let Some(next) = end.checked_add(1) else {
            break;
        };
        at = next;
    }
    Some(requests)
}

/// Reads a split sub-answer at the transport boundary. A whole-body answer or a `206` for
/// another range is lost without reading its body. A matching range buffers at most `limit`
/// bytes, then probes for overflow with one stack byte. Only an unsplit retry can read a whole
/// snapshot, so fan-out cannot multiply its memory use when a layer starts ignoring `Range`.
/// HTTP and the model use this same reader; receiving a response never proves NotSent.
pub(crate) fn read_split_answer(
    request: &Request,
    mut answer: Answer,
    limit: u64,
    mut body: impl Read,
) -> Exchange {
    // A bounded body read must still expose refusals to the driver's state machine. In
    // particular a released pack's 404 triggers HEAD rather than retrying a lost answer.
    if !(200..300).contains(&answer.status) {
        return Exchange::Answered(Box::new(answer));
    }
    let matches_range = matches!(&answer.typed,
        Ok(Typed::SnapshotRead { range: Some(span), .. } | Typed::PackRead { range: Some(span), .. })
            if request.range == Some(ByteRange::Bounded { first: span.first(), last: span.last() })
                && span.len() == limit
    );
    if answer.status != 206 || !matches_range {
        return lost();
    }
    let Ok(capacity) = usize::try_from(limit) else {
        return lost();
    };
    let mut bytes = Vec::with_capacity(capacity);
    let read = body.by_ref().take(limit).read_to_end(&mut bytes);
    if let Err(error) = read {
        return Exchange::NoAnswer(NoAnswer::Lost {
            reason: format!("the split answer's body broke off: {error}"),
        });
    }
    let mut extra = [0_u8; 1];
    match body.read(&mut extra) {
        Ok(0) => {
            answer.body = bytes;
            Exchange::Answered(Box::new(answer))
        }
        Ok(_) => lost(),
        Err(error) => Exchange::NoAnswer(NoAnswer::Lost {
            reason: format!("the split answer's body broke off: {error}"),
        }),
    }
}

/// Coalesces only exact, contiguous partial answers of the same snapshot, incarnation and
/// validator. A non-conforming answer goes back unchanged, through the machine's existing
/// restart, whole-body, recheck and retry paths.
fn merge_answers(requests: &[(Request, Attempt)], exchanges: Vec<Exchange>) -> Exchange {
    let mut first: Option<(
        ursula_headers::SnapshotRef,
        ursula_headers::Incarnation,
        Option<String>,
    )> = None;
    let mut span: Option<ByteSpan> = None;
    let mut answers = Vec::with_capacity(exchanges.len());
    for ((request, _), exchange) in requests.iter().zip(exchanges) {
        let Exchange::Answered(answer) = exchange else {
            return lost();
        };
        let Ok(Typed::SnapshotRead {
            read,
            range: Some(range),
        }) = &answer.typed
        else {
            return Exchange::Answered(answer);
        };
        let matches_request = request.range
            == Some(ByteRange::Bounded {
                first: range.first(),
                last: range.last(),
            });
        let same = first.as_ref().is_none_or(|(snapshot, incarnation, etag)| {
            read.snapshot == *snapshot && read.incarnation == *incarnation && answer.etag == *etag
        });
        let continues = span.is_none_or(|previous| {
            previous.last().checked_add(1) == Some(range.first())
                && previous.total() == range.total()
        });
        if answer.status != 206
            || !matches_request
            || !same
            || !continues
            || u64::try_from(answer.body.len()).ok() != Some(range.len())
        {
            return Exchange::Answered(answer);
        }
        first.get_or_insert((read.snapshot, read.incarnation, answer.etag.clone()));
        span = Some(match span {
            None => *range,
            Some(previous) => match ByteSpan::new(previous.first(), range.last(), range.total()) {
                Ok(union) => union,
                Err(_invalid) => return Exchange::Answered(answer),
            },
        });
        answers.push(answer);
    }
    let mut answers = answers.into_iter();
    let Some(mut answer) = answers.next() else {
        return lost();
    };
    for mut next in answers {
        answer.body.append(&mut next.body);
    }
    if let Ok(Typed::SnapshotRead { range, .. }) = &mut answer.typed {
        *range = span;
    }
    Exchange::Answered(answer)
}
