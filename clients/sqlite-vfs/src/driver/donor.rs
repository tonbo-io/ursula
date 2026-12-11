//! Sparse re-key preparation. A donor uses the ordinary lazy builder and on-demand fetcher
//! under a disposable root, bounded by the inherited acknowledged offset. No new-token claim
//! is sent until its absent pages and dropped reference are durable.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::PoisonError;

use ursula_headers::ClusterId;
use ursula_headers::Incarnation;
use ursula_headers::Offset;

use super::Bind;
use super::BindingHandle;
use super::Role;
use super::disk::DiskDone;
use super::disk::DiskJob;
use super::disk::NewBuild;
use super::fill::Fill;
use crate::generation::Fate;
use crate::generation::Generation;
use crate::generation::Root;
use crate::ids::GenId;
use crate::ids::Position;
use crate::lazy::FetchError;
use crate::open::Build;
use crate::open::BuildStep;
use crate::open::Failure;
use crate::open::OpenError;
use crate::open::Retry;
use crate::replicator::ResetKind;
use crate::transport::Attempt;
use crate::wire::Exchange;
use crate::wire::Method;
use crate::wire::Request;
use crate::wire::Target;
use crate::wire::Typed;

#[derive(Debug, Clone)]
pub(crate) struct TargetGeneration {
    pub(crate) generation: Generation,
    pub(crate) handle: Option<Arc<BindingHandle>>,
    /// Keep the original root locked even if an open gives up while a disk job is out.
    pub(crate) root: Arc<Root>,
}

impl TargetGeneration {
    pub(crate) fn map(&self) -> Result<Option<crate::codec::page_map::PageMap>, FetchError> {
        if let Some(handle) = &self.handle {
            let cache = handle.fill.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(error) = &cache.invalid {
                return Err(FetchError::Unavailable(error.clone()));
            }
            Ok(cache.map.clone())
        } else {
            crate::lazy::load_map(&self.generation.db(), self.generation.lineage)
                .map_err(|e| FetchError::Unavailable(e.to_string()))
        }
    }
}

#[derive(Debug)]
struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        if let Err(e) = std::fs::remove_dir_all(&self.0)
            && e.kind() != std::io::ErrorKind::NotFound
        {
            crate::log::emit(crate::log::Level::Warn, "donor_leftover", &[
                ("dir", &self.0.display()),
                ("error", &e),
            ]);
        }
    }
}

#[derive(Debug)]
enum Stage {
    Head,
    Building(Box<Build>),
    Filling {
        handle: Arc<BindingHandle>,
        segment: u32,
        fill: Option<Box<Fill>>,
    },
    Disk,
}

#[derive(Debug)]
pub(crate) struct Donor {
    pub(crate) url: Arc<str>,
    pub(crate) wake_at: Option<u64>,
    target: TargetGeneration,
    token: Incarnation,
    acknowledged: Offset,
    cluster: ClusterId,
    stage: Stage,
    retry: Retry,
    attempt: Attempt,
    donor_root: Option<Arc<Root>>,
    scratch: Option<Scratch>,
}

pub(crate) enum Step {
    Send(Request, Attempt),
    Disk(DiskJob),
    Wait { at_ms: u64, jitter_ms: u64 },
    Done(Result<(), FetchError>),
}

impl Donor {
    pub(crate) fn new(
        target: TargetGeneration,
        url: Arc<str>,
        cluster: ClusterId,
        token: Incarnation,
        acknowledged: Offset,
    ) -> Self {
        Self {
            target,
            url,
            cluster,
            token,
            acknowledged,
            stage: Stage::Head,
            retry: Retry::default(),
            attempt: Attempt::default(),
            wake_at: None,
            donor_root: None,
            scratch: None,
        }
    }

    pub(crate) fn next(&mut self, now_ms: u64) -> Step {
        match &mut self.stage {
            Stage::Head => {
                match self.target.map() {
                    Ok(Some(map)) if (1..=map.fetch_limit).any(|p| !map.is_present(p)) => {}
                    Ok(_) => return self.finish(None),
                    Err(e) => return Step::Done(Err(e)),
                }
                Step::Send(Request::new(Method::Head, Target::Stream), self.attempt)
            }
            Stage::Building(build) => {
                let step = build.next();
                self.build_step(step)
            }
            Stage::Filling {
                handle,
                segment,
                fill,
            } => {
                let segments = handle
                    .fill
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .segments(0, u64::MAX);
                match segments {
                    Ok(segments) => match segments.first() {
                        None => {
                            let donor = Arc::clone(handle);
                            return self.finish(Some(donor));
                        }
                        Some(next) => *segment = *next,
                    },
                    Err(e) => return Step::Done(Err(e)),
                }
                if fill.is_none() {
                    match Fill::new(Arc::clone(handle), Arc::clone(&self.url), *segment, now_ms) {
                        Ok(f) => *fill = Some(Box::new(f)),
                        Err(e) => return Step::Done(Err(e)),
                    }
                }
                let Some(fill) = fill else {
                    return Step::Done(Err(FetchError::Unavailable("missing donor fill".into())));
                };
                let step = fill.next();
                self.fill_step(step, now_ms)
            }
            Stage::Disk => Step::Done(Err(FetchError::Unavailable(
                "donor disk job is running".into(),
            ))),
        }
    }

    pub(crate) fn answered(&mut self, exchange: Exchange, now_ms: u64) -> Step {
        if let Exchange::Answered(answer) = &exchange
            && let Ok(Typed::Head {
                stream: Some(head), ..
            }) = &answer.typed
            && head.incarnation() != self.token
        {
            return Step::Done(Err(FetchError::Reset(ResetKind::Rewound)));
        }
        match &mut self.stage {
            Stage::Head => {
                if let Exchange::Answered(answer) = &exchange
                    && let Ok(Typed::Head {
                        identity,
                        stream: Some(head),
                    }) = &answer.typed
                    && answer.status == 200
                    && crate::open::table::check_identity(
                        identity.as_ref(),
                        Some(self.cluster.as_str()),
                    )
                    .is_ok()
                    && head.incarnation() == self.token
                {
                    let map = match self.target.map() {
                        Ok(Some(map)) => map,
                        Ok(None) => return self.finish(None),
                        Err(e) => return Step::Done(Err(e)),
                    };
                    if head.snapshot().is_some_and(|s| {
                        crate::lazy::qualifies(map.base.offset, s.offset, self.acknowledged)
                    }) {
                        return self.finish(None);
                    }
                    // A snapshot beyond A cannot supply A's absent pages. The normal history
                    // path must catch up or rebuild before this generation can be re-keyed.
                    if head
                        .snapshot()
                        .is_some_and(|s| s.offset > self.acknowledged)
                    {
                        return Step::Done(Err(FetchError::Reset(ResetKind::Stale)));
                    }
                    self.stage = Stage::Disk;
                    return Step::Disk(DiskJob::DonorStart(Start {
                        target: self.target.clone(),
                        url: Arc::clone(&self.url),
                        cluster: self.cluster.clone(),
                        token: self.token,
                        acknowledged: self.acknowledged,
                    }));
                }
                self.failed(&exchange, now_ms)
            }
            Stage::Building(build) => {
                let step = build.answered(exchange, now_ms);
                self.build_step(step)
            }
            Stage::Filling {
                fill: Some(fill), ..
            } => {
                let step = fill.answered(exchange, now_ms);
                self.fill_step(step, now_ms)
            }
            _ => Step::Done(Err(FetchError::Unavailable(
                "unexpected donor answer".into(),
            ))),
        }
    }

    fn build_step(&mut self, step: BuildStep) -> Step {
        match step {
            BuildStep::Send { request, attempt } => Step::Send(request, attempt),
            BuildStep::Timer { at_ms, jitter_ms } => Step::Wait { at_ms, jitter_ms },
            BuildStep::Fail(OpenError::Reset(kind)) => Step::Done(Err(FetchError::Reset(kind))),
            BuildStep::Fail(e) => Step::Done(Err(FetchError::Unavailable(e.to_string()))),
            BuildStep::Missing => {
                Step::Done(Err(FetchError::Unavailable("donor stream missing".into())))
            }
            step => {
                let Stage::Building(build) = std::mem::replace(&mut self.stage, Stage::Disk) else {
                    return Step::Done(Err(FetchError::Unavailable("missing donor build".into())));
                };
                Step::Disk(match step {
                    BuildStep::Download { chunk, bytes } => DiskJob::Download {
                        build,
                        chunk,
                        bytes,
                    },
                    BuildStep::Apply(frames) => DiskJob::Chunk { build, frames },
                    BuildStep::Restart => DiskJob::Restart(build),
                    BuildStep::Done => DiskJob::Publish(build),
                    _ => {
                        return Step::Done(Err(FetchError::Unavailable(
                            "unexpected donor build step".into(),
                        )));
                    }
                })
            }
        }
    }

    fn fill_step(&mut self, step: super::fill::Step, now_ms: u64) -> Step {
        match step {
            super::fill::Step::Send(request, attempt) => Step::Send(*request, attempt),
            super::fill::Step::Disk(job) => Step::Disk(DiskJob::Fill(job)),
            super::fill::Step::Wait { at_ms, jitter_ms } => Step::Wait { at_ms, jitter_ms },
            super::fill::Step::Done(Err(e)) => Step::Done(Err(e)),
            super::fill::Step::Done(Ok(())) => {
                if let Stage::Filling { fill, .. } = &mut self.stage {
                    *fill = None;
                }
                self.next(now_ms)
            }
        }
    }

    pub(crate) fn disk_done(&mut self, done: DiskDone, now_ms: u64) -> Step {
        match done {
            DiskDone::DonorStarted(Ok(started)) => {
                let Started {
                    root,
                    build,
                    scratch,
                } = *started;
                self.donor_root = Some(root);
                self.scratch = Some(scratch);
                self.stage = Stage::Building(build);
                self.next(now_ms)
            }
            DiskDone::Built(Ok(build))
            | DiskDone::Chunk {
                build,
                result: Ok(()),
            } => {
                self.stage = Stage::Building(build);
                self.next(now_ms)
            }
            DiskDone::Published(Ok(published)) => {
                let Some(root) = &self.donor_root else {
                    return Step::Done(Err(FetchError::Unavailable("missing donor root".into())));
                };
                let m = published.m;
                let handle = Arc::new(BindingHandle::new(
                    Bind {
                        name: crate::generation::canonical_path(&self.url)
                            .expect("already canonical stream URL"),
                        cluster_id: self.cluster.to_string(),
                        incarnation: self.token,
                        acked: m.log.acked(),
                        log: m.log,
                        generation: m.generation,
                        pending_bytes: 0,
                        max_pending_bytes: 0,
                        max_commit_bytes: 0,
                        attach: published.attach,
                        provisional: false,
                        head_snapshot: None,
                        dir: self
                            .scratch
                            .as_ref()
                            .expect("donor scratch exists")
                            .0
                            .clone(),
                        role: Role::Reader,
                        closed: false,
                    },
                    Arc::clone(root),
                ));
                self.stage = Stage::Filling {
                    handle,
                    segment: 0,
                    fill: None,
                };
                self.next(now_ms)
            }
            DiskDone::Filled(result) => {
                let Stage::Filling {
                    fill: Some(fill), ..
                } = &mut self.stage
                else {
                    return Step::Done(Err(FetchError::Unavailable("missing donor fill".into())));
                };
                let step = fill.disk_done(result, now_ms);
                self.fill_step(step, now_ms)
            }
            DiskDone::DonorFinished(result) => Step::Done(result),
            DiskDone::DonorStarted(Err(e)) => Step::Done(Err(e)),
            DiskDone::Built(Err(e))
            | DiskDone::Chunk { result: Err(e), .. }
            | DiskDone::Published(Err(e)) => {
                Step::Done(Err(FetchError::Unavailable(e.to_string())))
            }
            _ => Step::Done(Err(FetchError::Unavailable("donor disk job failed".into()))),
        }
    }

    fn finish(&mut self, donor: Option<Arc<BindingHandle>>) -> Step {
        self.stage = Stage::Disk;
        Step::Disk(DiskJob::DonorFinish(Finish {
            target: self.target.clone(),
            donor,
        }))
    }

    pub(crate) fn retry(&mut self, now_ms: u64) -> Step {
        self.stage = Stage::Head;
        self.donor_root = None;
        self.scratch = None;
        self.failed(
            &Exchange::NoAnswer(crate::wire::NoAnswer::Lost {
                reason: "donor incomplete".into(),
            }),
            now_ms,
        )
    }

    fn failed(&mut self, exchange: &Exchange, now_ms: u64) -> Step {
        match self.retry.failed(exchange, now_ms) {
            Failure::Again {
                at_ms,
                jitter_ms,
                attempt,
            } => {
                self.attempt = attempt;
                Step::Wait { at_ms, jitter_ms }
            }
            Failure::Restart => self.next(now_ms),
            Failure::Closed => Step::Done(Err(FetchError::Unavailable("donor refused".into()))),
        }
    }
}

#[derive(Debug)]
pub(crate) struct Start {
    target: TargetGeneration,
    url: Arc<str>,
    cluster: ClusterId,
    token: Incarnation,
    acknowledged: Offset,
}
#[derive(Debug)]
pub(crate) struct Started {
    root: Arc<Root>,
    build: Box<Build>,
    scratch: Scratch,
}

impl Start {
    pub(crate) fn run(self) -> Result<Box<Started>, FetchError> {
        let fail = |e: OpenError| FetchError::Unavailable(e.to_string());
        let parent = self
            .target
            .generation
            .dir
            .parent()
            .ok_or_else(|| FetchError::Unavailable("generation has no root".into()))?;
        let scratch = Scratch(parent.join(format!(
                "gen-{}.tmp",
                GenId::random()
                    .map_err(|e| FetchError::Unavailable(e.to_string()))?
                    .hex()
            )));
        let name = crate::generation::canonical_path(&self.url)
            .map_err(|e| FetchError::Unavailable(e.to_string()))?;
        let root = Arc::new(
            Root::lock(&scratch.0, &name).map_err(|e| FetchError::Unavailable(e.to_string()))?,
        );
        let mut build = crate::open::new_build(NewBuild {
            root: Arc::clone(&root),
            name,
            lineage: self.target.generation.lineage,
            cluster_id: self.cluster,
            incarnation: self.token,
            first: Position(1),
            claim: None,
            end: self.acknowledged,
            fate: Fate::Trash,
            // A donor serves no open: it has no deadline to stop short of.
            deadline_ms: None,
        })
        .map_err(fail)?;
        build.bound_to(self.acknowledged);
        Ok(Box::new(Started {
            root,
            build: Box::new(build),
            scratch,
        }))
    }
}

#[derive(Debug)]
pub(crate) struct Finish {
    target: TargetGeneration,
    donor: Option<Arc<BindingHandle>>,
}

impl Finish {
    pub(crate) fn run(self) -> Result<(), FetchError> {
        use std::os::unix::fs::FileExt;
        let _root = &self.target.root;
        let db = std::fs::File::options()
            .read(true)
            .write(true)
            .open(self.target.generation.db())
            .map_err(|e| FetchError::Unavailable(e.to_string()))?;
        // The map writer lock first, as the BASE paths take it, held through the rename: an
        // encoding they made before this write cannot land over it.
        let _writer = self
            .target
            .handle
            .as_ref()
            .map(|h| h.map_writer.lock().unwrap_or_else(PoisonError::into_inner));
        let mut cache = self
            .target
            .handle
            .as_ref()
            .map(|h| h.fill.lock().unwrap_or_else(PoisonError::into_inner));
        if let Some(handle) = &self.target.handle {
            // Retirement fences the binding's disk jobs under the fill lock, this one with them.
            if handle.fills_retired() {
                return Err(FetchError::Retired);
            }
            if let Some(kind) = handle.reset() {
                return Err(FetchError::Reset(kind));
            }
        }
        let mut local_map;
        let map = if let Some(cache) = &mut cache {
            &mut cache.map
        } else {
            local_map =
                crate::lazy::load_map(&self.target.generation.db(), self.target.generation.lineage)
                    .map_err(|e| FetchError::Unavailable(e.to_string()))?;
            &mut local_map
        };
        if let Some(map) = map {
            if let Some(donor) = &self.donor {
                let source = std::fs::File::open(donor.generation.db())
                    .map_err(|e| FetchError::Unavailable(e.to_string()))?;
                // Every still-absent page is unchanged since the base, including local commits
                // after A. A donor at A therefore supplies exactly those pages, never their future.
                let mut written = Vec::new();
                for page in 1..=map.fetch_limit {
                    if !map.is_present(page) {
                        let mut image = [0; crate::codec::PAGE];
                        source
                            .read_exact_at(&mut image, crate::capture::page_offset(page))
                            .map_err(|e| FetchError::Unavailable(e.to_string()))?;
                        db.write_all_at(&image, crate::capture::page_offset(page))
                            .map_err(|e| FetchError::Unavailable(e.to_string()))?;
                        written.push(page);
                    }
                }
                crate::config::abort_at(crate::config::Step::FillWritten);
                db.sync_data()
                    .map_err(|e| FetchError::Unavailable(e.to_string()))?;
                crate::config::abort_at(crate::config::Step::FillSynced);
                for page in written {
                    map.set_present(page);
                }
            }
            db.sync_all()
                .map_err(|e| FetchError::Unavailable(e.to_string()))?;
            map.reference = None;
            map.write_atomic(&crate::lazy::map_path(&self.target.generation.db()))
                .map_err(|e| FetchError::Unavailable(e.to_string()))?;
        }
        Ok(())
    }
}
