//! The pack ids publish attempts minted that no published snapshot is known to name
//! (docs/architecture/packed-snapshots.md, Pack release). They live in one file of a
//! fixed name in the spool directory, one line per pack: `<incarnation> <pack id> <stream>`. A
//! line names the stream and the incarnation it was minted under, and only lines of this stream
//! and incarnation are ever released. Any other line is dropped unsent, since a stream's other
//! incarnation took its pending packs with it.
//!
//! A pack's line is written, durably, once its batch answers and before any index names it. A
//! release sends the lines' ids (`DELETE {stream}/snapshot/packs`) and rewrites the file only
//! after the answer, keeping the ids that got none. A crash between the answer and the rewrite
//! sends them again; the server skips ids that are no longer pending. A definite refusal (`412`
//! after the incarnation moved, `404`, any other but `401`) drops them too, so no id is sent forever. The
//! server orders a release and a commit naming the same pack: either the commit applies first
//! and the pack is visible, which the release skips, or the release does and the commit is
//! refused.

use std::collections::BTreeSet;
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use ursula_headers::Incarnation;
use ursula_headers::PackId;
use ursula_headers::PackRelease;
use ursula_headers::PacksReleased;
use ursula_headers::WriteOutcome;

use crate::log;
use crate::log::Level;
use crate::snapshotter::Remote;
use crate::snapshotter::SnapshotFailure;
use crate::snapshotter::Until;
use crate::snapshotter::io;
use crate::snapshotter::transient;
use crate::wire::Method;
use crate::wire::Request;
use crate::wire::Target;

/// The file of minted pack ids, in the spool directory.
pub(crate) const MINTED: &str = "snapshot.minted";

/// The ids one release request names: far below every request limit.
const RELEASE_BATCH: usize = 512;

/// The minted ids of one stream incarnation, in a spool directory.
pub(crate) struct Minted<'a> {
    dir: &'a Path,
    path: PathBuf,
    stream: &'a str,
    incarnation: Incarnation,
}

impl<'a> Minted<'a> {
    /// The ids `stream` minted under `incarnation`, in `dir`. `stream` names the stream (its
    /// URL); a publish in a directory of its own, as an import's, may name it `""`.
    pub(crate) fn new(dir: &'a Path, stream: &'a str, incarnation: Incarnation) -> Self {
        Self {
            dir,
            path: dir.join(MINTED),
            stream,
            incarnation,
        }
    }

    /// The spool directory the file is in.
    pub(crate) fn dir(&self) -> &'a Path {
        self.dir
    }

    /// Adds `id`, durably.
    pub(crate) fn record(&self, id: &PackId) -> Result<(), SnapshotFailure> {
        let created = !self.path.exists();
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(&self.path)
            .map_err(io("open", &self.path))?;
        file.write_all(self.line(id).as_bytes())
            .map_err(io("write", &self.path))?;
        file.sync_data().map_err(io("sync", &self.path))?;
        if created {
            crate::replog::sync_dir(self.dir).map_err(io("sync", self.dir))?;
        }
        Ok(())
    }

    fn line(&self, id: &PackId) -> String {
        format!("{} {} {}\n", self.incarnation, id.as_str(), self.stream)
    }

    /// The file's ids of this stream and incarnation, in order and once each; `None` without a
    /// file.
    fn read(&self) -> Result<Option<Vec<PackId>>, SnapshotFailure> {
        let text = match std::fs::read(&self.path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(io("read", &self.path)(e)),
        };
        let token = self.incarnation.to_string();
        let mut seen = BTreeSet::new();
        let mut ids = Vec::new();
        for line in text.split(|byte| *byte == b'\n') {
            let Ok(line) = std::str::from_utf8(line) else {
                continue;
            };
            let Some((incarnation, rest)) = line.split_once(' ') else {
                continue;
            };
            let Some((id, stream)) = rest.split_once(' ') else {
                continue;
            };
            if incarnation != token || stream != self.stream {
                continue;
            }
            if let Ok(id) = PackId::new(id)
                && seen.insert(id.clone())
            {
                ids.push(id);
            }
        }
        Ok(Some(ids))
    }

    /// Makes the file hold exactly `keep`, or removes it when `keep` is empty.
    fn rewrite(&self, keep: &[PackId]) -> Result<(), SnapshotFailure> {
        if keep.is_empty() {
            return match std::fs::remove_file(&self.path) {
                Ok(()) => Ok(()),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(e) => Err(io("remove", &self.path)(e)),
            };
        }
        let next = self.path.with_extension("minted.next");
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .mode(0o600)
            .open(&next)
            .map_err(io("create", &next))?;
        let body = keep.iter().map(|id| self.line(id)).collect::<String>();
        file.write_all(body.as_bytes())
            .map_err(io("write", &next))?;
        file.sync_data().map_err(io("sync", &next))?;
        std::fs::rename(&next, &self.path).map_err(io("rename", &self.path))?;
        crate::replog::sync_dir(self.dir).map_err(io("sync", self.dir))
    }

    /// Releases every recorded id of this stream and incarnation but those in `visible`, which a
    /// published snapshot names, and keeps only the ids no answer decided.
    pub(crate) fn release(
        &self,
        remote: &Remote<'_>,
        visible: &BTreeSet<PackId>,
    ) -> Result<(), SnapshotFailure> {
        let Some(recorded) = self.read()? else {
            return Ok(());
        };
        let mut keep = Vec::new();
        let unnamed = recorded
            .into_iter()
            .filter(|id| !visible.contains(id))
            .collect::<Vec<_>>();
        for ids in unnamed.chunks(RELEASE_BATCH) {
            // After an outage the rest waits for the next attempt.
            if !keep.is_empty() || !send(remote, ids) {
                keep.extend_from_slice(ids);
            }
        }
        self.rewrite(&keep)
    }
}

/// Sends one release of `ids`, once: whether an answer decided it.
fn send(remote: &Remote<'_>, ids: &[PackId]) -> bool {
    let Ok(release) = PackRelease::new(ids.to_vec()) else {
        return true;
    };
    let request = Request {
        keys: remote.keys(),
        body: Arc::from(release.render().into_bytes()),
        ..Request::new(Method::Delete, Target::PackBatch)
    };
    let answer = match remote.send_until("pack release", &request, Until::Attempts(1), transient) {
        Ok(answer) => answer,
        Err(_undecided) => return false,
    };
    match answer.outcome {
        Some(WriteOutcome::Applied) => {
            if let Ok(counts) = PacksReleased::parse(&answer.body) {
                log::emit(Level::Info, "snapshot_packs_released", &[
                    ("released", &counts.released),
                    ("skipped", &counts.skipped),
                ]);
            }
            true
        }
        // Credentials that lapsed decide nothing: the ids go with the next attempt.
        Some(WriteOutcome::Refused(_code)) if answer.status == 401 => false,
        Some(WriteOutcome::Refused(code)) => {
            log::emit(Level::Warn, "snapshot_packs_release_refused", &[
                ("status", &answer.status),
                ("code", &code.as_str()),
                ("packs", &ids.len()),
            ]);
            true
        }
        _ => false,
    }
}
