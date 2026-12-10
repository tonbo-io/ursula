//! Best-effort hydration of the generation a build will salvage. Network work stays on the
//! driver's HTTP lane; installation stays on its disk lane. The old generation is unbound and
//! its root locked, so no writer or filler can change it during this attempt.

use std::fs::File;
use std::path::PathBuf;

use ursula_headers::Incarnation;
use ursula_headers::Offset;

use crate::codec::page_map::PageMap;
use crate::generation::Fate;
use crate::generation::Root;
use crate::lazy::Cache;
use crate::lazy::PackDownload;
use crate::open::Download;
use crate::wire::Exchange;
use crate::wire::Request;
use crate::wire::Typed;

#[derive(Debug)]
pub(crate) struct Fill {
    dir: PathBuf,
    map: PageMap,
    /// The old generation's token, from its MANIFEST: the only token whose history the salvage
    /// trusts beyond its exact base.
    #[expect(dead_code, reason = "mutant of c8a08d808")]
    anchor: Incarnation,
    /// The token its reads carry: the anchor, or the one a HEAD naming the exact base adopted.
    token: Incarnation,
    download: Download,
    index_bytes: Vec<u8>,
    index: Option<crate::codec::packed_snapshot::Index>,
    pack: Option<PackDownload>,
    segment: u32,
    head: bool,
    acknowledged: Offset,
    cluster_id: String,
}

pub(crate) enum Outcome {
    Continue,
    Install(Vec<u8>),
    /// The exchange decided nothing (no answer, or a status that is not a success): the build's
    /// retry policy decides what follows.
    Again,
    /// An answer under another token: the HEAD again, after the recheck backoff.
    Recheck,
    /// The stream no longer serves the base: the salvage stays as it is.
    Failed,
}

pub(crate) fn prepare(root: &Root, fate: &mut Fate) -> Option<Fill> {
    let Fate::Salvage(manifest) = fate else {
        return None;
    };
    if manifest.reason == super::Reason::Replaced {
        return None;
    }
    let generation = match root.current_or_unreadable() {
        Ok(Some(Ok(g))) => g,
        _ => {
            manifest.plain = false;
            manifest.absent_pages = u32::MAX;
            return None;
        }
    };
    let cache = Cache::load(&generation);
    manifest.absent_pages = if cache.invalid.is_some() {
        u32::MAX
    } else {
        cache.absent_pages()
    };
    manifest.plain = manifest.absent_pages == 0;
    if manifest.plain || cache.invalid.is_some() {
        return None;
    }
    let map = cache.map?;
    let anchor = manifest.incarnation?;
    Some(Fill {
        dir: generation.dir,
        anchor,
        token: anchor,
        download: Download {
            snapshot: map.base,
            at: 0,
            total: None,
            chunk: 4 << 10,
            whole: ursula_headers::MAX_SNAPSHOT_BYTES,
            retried: false,
        },
        map,
        index_bytes: Vec::new(),
        index: None,
        pack: None,
        segment: 0,
        head: true,
        acknowledged: manifest.acknowledged?.offset,
        cluster_id: manifest.cluster_id.clone()?,
    })
}

impl Fill {
    pub(crate) fn request(&self) -> Option<Request> {
        if self.head {
            Some(Request::new(
                crate::wire::Method::Head,
                crate::wire::Target::Stream,
            ))
        } else if self.index.is_none() {
            Some(self.download.index_request(self.token))
        } else {
            self.pack.as_ref().map(PackDownload::request)
        }
    }

    /// After a [`Outcome::Recheck`]: the HEAD again, then the index and packs it names.
    pub(crate) fn recheck(&mut self) {
        self.head = true;
        self.index = None;
        self.index_bytes.clear();
        self.pack = None;
        self.download.at = 0;
        self.download.total = None;
    }

    pub(crate) fn answered(&mut self, exchange: &Exchange) -> Outcome {
        let Exchange::Answered(answer) = exchange else {
            return Outcome::Again;
        };
        // A 401, 404, 412, 429 or 5xx: the build's retry policy decides.
        if !(200..300).contains(&answer.status) {
            return Outcome::Again;
        }
        if self.head {
            let Ok(Typed::Head {
                identity,
                stream: Some(head),
            }) = &answer.typed
            else {
                return Outcome::Failed;
            };
            if answer.status != 200
                || crate::open::table::check_identity(identity.as_ref(), Some(&self.cluster_id))
                    .is_err()
            {
                return Outcome::Failed;
            }
            // Measured from the anchor on every HEAD, never from a token an exact-base match
            // adopted: that token's later snapshots may hold a diverged history.
            // MUTANT (DO NOT MERGE): inheritance measured from the adopted token, as before c8a08d808.
            let inherited = head.incarnation() == self.token
                || head.inherited().is_some_and(|h| {
                    h.previous_incarnation == self.token && h.offset >= self.acknowledged
                });
            let Some(snapshot) = head.snapshot().filter(|s| {
                *s == self.map.base
                    || (inherited
                        && crate::lazy::qualifies(
                            self.map.base.offset,
                            s.offset,
                            self.acknowledged,
                        ))
            }) else {
                return Outcome::Failed;
            };
            // A history rewrite may retain the exact index and its packs under a new token.
            // Its digest, not just an offset in a different history, proves the old base bytes.
            self.token = head.incarnation();
            self.download.snapshot = snapshot;
            self.download.chunk = head.max_request_bytes().max(1);
            self.head = false;
            return Outcome::Continue;
        }
        if let Some(pack) = &mut self.pack {
            if matches!(&answer.typed, Ok(Typed::PackRead { incarnation, .. }) if *incarnation != self.token)
            {
                return Outcome::Recheck;
            }
            return match pack.feed(answer) {
                Ok(Some(bytes)) => Outcome::Install(bytes),
                Ok(None) => Outcome::Continue,
                Err(_) => Outcome::Failed,
            };
        }
        let Ok(Typed::SnapshotRead { read, range }) = &answer.typed else {
            return Outcome::Failed;
        };
        if read.incarnation != self.token {
            return Outcome::Recheck;
        }
        if !matches!(answer.status, 200 | 206) {
            return Outcome::Failed;
        }
        let Some(chunk) = self
            .download
            .continued(read, *range, answer.body.len() as u64)
        else {
            return Outcome::Failed;
        };
        if chunk.at == 0 {
            self.index_bytes.clear();
        }
        self.index_bytes.extend_from_slice(&answer.body);
        if chunk.complete {
            let Ok(index) = crate::lazy::check_index(&self.index_bytes, self.download.snapshot)
            else {
                return Outcome::Failed;
            };
            self.index = Some(index);
            self.index_bytes.clear();
            if !self.advance() {
                return Outcome::Failed;
            }
        }
        Outcome::Continue
    }

    fn advance(&mut self) -> bool {
        let Some(index) = &self.index else {
            return false;
        };
        let segment = (1..=self.map.fetch_limit)
            .find(|p| !self.map.is_present(*p))
            .map(|p| p.saturating_sub(1) / 64);
        let Some(segment) = segment else {
            self.pack = None;
            return true;
        };
        let Ok(pack) = PackDownload::new(
            index,
            self.download.snapshot,
            self.token,
            segment,
            self.download.chunk,
        ) else {
            return false;
        };
        self.segment = segment;
        self.pack = Some(pack);
        true
    }

    pub(crate) fn install(&mut self, bytes: &[u8]) -> Result<(), String> {
        let pack = self.pack.as_ref().ok_or("missing salvage pack")?;
        let image = crate::lazy::decode_segment(&pack.segment, bytes)?;
        let db = File::options()
            .read(true)
            .write(true)
            .open(self.dir.join("db"))
            .map_err(|e| e.to_string())?;
        crate::lazy::install(&mut self.map, &db, self.segment, &image)
            .map_err(|e| e.to_string())?;
        self.map
            .write_atomic(&self.dir.join("db-upm"))
            .map_err(|e| e.to_string())?;
        if !self.advance() {
            return Err("missing salvage segment".into());
        }
        Ok(())
    }
}
