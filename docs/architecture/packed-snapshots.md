# Packed snapshots and on-demand pages (design)

This is a design under review (CLD-2026), not a description of the code. Per [the architecture index](README.md), a plan does not merge into `docs/architecture`: this file lives in its pull request, and each implementation PR moves the part it makes true into [sqlite-vfs.md](sqlite-vfs.md), [bounded-stream-state.md](bounded-stream-state.md) and the [extensions specification](../web/src/content/docs/pages/specs/extensions.mdx).

**Goal.** A SQLite database on Ursula (the `@tonbo/sqlite-ursula` VFS) can reach the size class of a Cloudflare Durable Object, 10 GB, and a fresh open costs time independent of the database's size.

**Design in one paragraph.** A snapshot becomes a small **index** plus immutable **packs**. A pack is an object of up to one request limit holding **segments**, each one zstd frame of 64 consecutive pages. A new snapshot uploads only the segments whose pages changed since the latest snapshot, packed into new packs, and references every other segment in the packs of the latest snapshot, which the server keeps alive by a pack set in replicated state. Superseding a snapshot releases the packs the new one no longer names, through the existing cold GC with its grace. A fresh open reads the index, the segment holding page 1 and the tail, and then serves SQLite: a read of a page the generation does not hold fetches its segment with a ranged read, while a background filler fetches the rest. A durable page map records which pages the generation holds, which ones may be fetched, and which segments changed since the latest snapshot.

## Today

- **One snapshot is the whole compressed image.** `USS3` is a 56-byte header and one zstd frame of every page (`clients/sqlite-vfs/src/codec/snapshot.rs:1-14`). A reader checks the whole body's BLAKE3 digest against `Stream-Snapshot-Digest` (`codec/snapshot.rs:252-288`) and requires the first zstd frame to declare the whole image's size (`codec/snapshot.rs:293-316`), so neither random access nor a body made of several frames is possible in this format.
- **Every snapshot re-uploads the whole image.** A snapshot is due when the frame bytes acknowledged since the latest one exceed `max(db size, 8 MiB)` (`clients/sqlite-vfs/src/snapshotter.rs:131-136`). The thread copies every page and compresses all of them (`snapshotter.rs:1-40`), so a snapshot's cost follows the database's size, not its changes.
- **Size limits.** A body above the request limit goes up in parts, at most `MAX_SNAPSHOT_PARTS` = 4,096 (`crates/ursula-headers/src/snapshot.rs:19`), assembled by a server-side copy into one object of at most `MAX_SNAPSHOT_BYTES` = 1 GiB (`crates/ursula-headers/src/limit.rs:21-26`; `crates/ursula/src/snapshot_parts.rs:1-35`). The stream holds at most 2 GiB of staged parts (`crates/ursula/src/staged_parts.rs:73`). The constant the brief calls `MAX_COLD_SNAPSHOT_BYTES` is `ursula_headers::MAX_SNAPSHOT_BYTES`. The cloud promises 256 MiB compressed.
- **A fresh open downloads the whole snapshot.** A build reads the snapshot in ranges of the request limit, checks it, decompresses it into the new generation and replays the tail ([sqlite-vfs.md, Snapshots and Materialize](sqlite-vfs.md#snapshots)). At 256 MiB that took 8.7 s on the cell path (cloud `docs/operations/measured-numbers.md:65`, `docs/operations/streams-acceptance.md` "The large-database check", `docs/operations/ursula-operations.md` "Snapshots in parts"); extrapolated, 1 GiB is about 35 s and 10 GB about 6 minutes.
- **Server state.** The visible snapshot is one `StreamVisibleSnapshot`: an inline body or one cold object reference, and its digest (`crates/ursula-stream/src/model.rs:323-333`). Publishing one replaces it and queues the superseded object for cold GC after `RETENTION_COLD_GC_GRACE_MS` = 300 s, so a read planned before the publish still finds it (`crates/ursula-stream/src/state_machine/cold.rs:18-22`, `:101-246`). Only the latest snapshot is readable: a read of any other offset answers `404` with the token (extensions Sections 2.5 and 4.1; `crates/ursula/src/lib.rs:4732-4830`).
- **Billing.** `snapshot_bytes` is the length of each live stream's latest visible snapshot body as uploaded (`crates/ursula-stream/src/state_machine/usage_ledger.rs:632-639`, `state_machine.rs:440`), which the cloud bills at the retention price (cloud `docs/design/streams-pricing-model.md:32`).

## Goals and non-goals

Goals:

- A snapshot's upload cost follows the pages changed since the latest snapshot, not the database's size.
- A fresh open (a new host, a replaced host, a reader, a rebuild after a `410`) serves its first query after fetching the index, the segment that holds page 1, the tail since the snapshot, and the segments its queries touch.
- Stored bytes stay within twice the live compressed image, and the server's state per stream stays bounded.
- Every guarantee of [sqlite-vfs.md](sqlite-vfs.md) holds: single writer by claims and fencing, every commit acknowledged or discarded, the `410` rule, crash recovery with no manual step.
- Billing counts every stored byte of a snapshot.

Non-goals of this design:

- Evicting pages to hold less than the database on local disk. The generation's db file stays a full-size sparse file, filled lazily. Eviction of clean pages is a later step this format allows.
- Imports above 1 GiB compressed. An import publishes its first snapshot whole; the first packed snapshot of a database therefore carries at most `MAX_SNAPSHOT_BYTES` of new packs (decision D5).
- Changing commit frames (`USQ2`), claims, the replicator or the reconcile.

## Terms

| term | meaning |
| --- | --- |
| page | 4 KiB, as in `USQ2` frames |
| segment | pages `[64·j + 1, 64·j + 64]` of the image, compressed as one zstd frame that declares its content size and carries a checksum; segment `j` is the `j`-th; the last one may hold fewer pages |
| pack | an immutable cold object of at most the request limit `L`, holding whole segments back to back; named by the id the server minted when its bytes were staged |
| index | the snapshot body: a header like `USS3`'s, the snapshot's pack list, and for each segment its pack, offset, length and checksum |
| pack set | the packs a visible snapshot references, held in replicated state with their sizes |
| page map | the generation's local file recording, per page, whether the db file holds it, and per segment, the last log position that wrote it |

## Packed snapshots on the server

The server feature is generic: it knows indexes and packs, not pages. A packed snapshot's body is its index; its packs are separate immutable resources.

### Protocol

Packs are staged exactly as parts are today (`POST {stream}/snapshot/{W}/parts`, `201` with a part id; the same staged-parts bounds, discard and sweep). The index is staged as a part too. The commit is the parts commit with two more headers:

```text
PUT {stream}/snapshot/{W}
Stream-Snapshot-Packs: <n>                  1 to 4096
Stream-Snapshot-Index: <part id>            the staged part that holds the index
Stream-Snapshot-Base: <offset>              the latest snapshot whose packs it reuses, absent for none
Stream-Snapshot-Digest: <digest>            BLAKE3 of the content type and the index
Content-Type: <the snapshot's content type>
Stream-Incarnation: <token>

body = n lines, in the index's pack order:
  "new " <part id>        a staged part that becomes a pack
  "keep " <pack id>       a pack of the base snapshot
```

- The leader answers from the key `(W, digest)` first, as a parts commit does today: a repeat of the published snapshot is `204`, another snapshot at `W` or a later one is `409` naming the latest.
- `Stream-Snapshot-Base` must name the latest visible snapshot, and every `keep` must be in its pack set; otherwise `409` naming the latest. A `keep` without a base is `400`.
- The leader copies each `new` part to `{stream}/packs/{id}.bin` with a server-side copy (one request per pack, no bytes through the node; a backend without copy reads and writes it), and the index to `{stream}/external/` as today's bodies. Both uploads are fenced to the leadership that admitted the commit (F14j). It checks the index's digest, then proposes `PublishSnapshotPacked`.
- Bounds: at most 4,096 packs per snapshot, the index at most `L`, the new packs at most `MAX_SNAPSHOT_BYTES` (1 GiB) per commit, and the stored total at most `MAX_PACKED_SNAPSHOT_BYTES` (16 GiB, decision D4). A bound past is `413` naming it.
- `HEAD` advertises `Ursula-Max-Packed-Snapshot-Bytes` on every node of the release that serves packed snapshots, with or without a cold store. Without a cold store, packs and the index are held inline in state, at most 32 MiB in all, as inline bodies are today; this keeps one client path.

Reads:

```text
GET {stream}/snapshot/{W}                               the index (today's route; Stream-Snapshot-Packs: n)
GET {stream}/snapshot/{W}/pack/{id}                     a pack, honoring one byte range
GET {stream}/incarnation/{token}/pack/{id}              the same, immutable and cacheable (Section 4)
```

A pack answers `200` or `206` only while it is in the latest visible snapshot's pack set, so its bytes and its id never change while served. Any other pack answers `404` with `Stream-Incarnation`, as a superseded snapshot does. The immutable form keys the cache by token and pack id alone, so a pack that many snapshots reuse is one cache entry. A read whose answer started before the pack was released completes, because the object is deleted only after the grace.

### Replicated state and apply

`StreamVisibleSnapshot` gains its pack set: `packs: Vec<PackRef { id, object, size }>`, empty for an unpacked body. `StreamCommand::PublishSnapshotPacked { stream, offset, content_type, index: ExternalPayloadRef, digest, base: Option<u64>, packs: Vec<PackRef>, now_ms, expected_incarnation }` applies by the rules of `publish_snapshot` (`cold.rs:101-246`), plus:

1. **Base.** When `base` is set it must equal the visible snapshot's offset, and every pack the command keeps must be in that snapshot's pack set; otherwise `SnapshotConflict` naming the latest. The leader checked it before copying; apply checks it again, so a publish that raced another never reuses a pack it no longer holds.
2. **Release.** The packs of the superseded snapshot that the new pack set does not name, and the superseded index, are queued for cold GC with `RETENTION_COLD_GC_GRACE_MS`, exactly as a superseded body is today (`cold.rs:235-245`).
3. **Repeat.** An idempotent repeat whose copies are new objects queues those copies, not the published ones, as the inline repeat does (`cold.rs:185-202`).
4. **Usage.** `visible_snapshot_bytes` is the index's length plus the sum of the pack sizes, so `snapshot_bytes` counts every stored byte, dead segments in partly live packs included.

Because a publish may keep only packs of the snapshot that is latest when it applies, a pack's references are one contiguous run of snapshots: once released it is never named again. Release by set difference is therefore exact, and no reference count is needed.

### GC, sweep, delete and fencing

- **Cold GC** deletes released packs after the grace, through the existing queue, worker and deferral (F14b, F14i).
- **Orphan sweep** (F14h) treats every pack of a visible pack set as a state ref, and reclaims a `packs/` object no state ref or GC entry names once it is older than a day: a copy whose proposal was refused and whose delete failed, or a crash between the copy and the proposal.
- **Stream delete and purge** reclaim `packs/` with the incarnation's other objects (F14a, F14g), and a bucket purge removes them with the bucket's prefix.
- **Fenced uploads** (F14j): the copies and the index are uploads of the commit's leadership. A proposal its fence refuses deletes them at once.
- **Bounded state** (I1): a stream's pack set holds at most 4,096 refs of about 100 B, at most about 400 KiB, the same order as an inline snapshot body of the default 1 MiB threshold. The client keeps it far lower by packing (below).
- **Backups and import.** A backup holds the pack set with the visible snapshot and references the pack objects as it references snapshot objects today; `ImportSnapshot` copies the references.

## The VFS's snapshot format: `USS4`

```text
index   = header | packs | segments
header  = "USS4" | u64 W | u64 epoch | [16] lineage | u64 position | u32 pages | u16 pages_per_segment=64
        | u32 segment_count | u32 pack_count | u32 crc32c(header)
packs   = pack_count x (u8 len | pack id)                     in the commit's order
segment = u32 pack | u32 offset | u32 length | u32 crc32c(compressed)
```

- The header's first 56 bytes carry the same fields as `USS3`'s, so the `410` rule reads a snapshot's header with one ranged read as it does now ([Reconcile](sqlite-vfs.md#reconcile)).
- Each segment is a zstd frame that declares `64 x 4096` bytes (fewer for the last) and carries a content checksum, with a window of at most 2^22, as commit frames. A segment of pages beyond `pages` does not exist.
- The index's integrity is the snapshot digest the server and the client check. A segment's integrity is its crc32c in the index and its zstd checksum.
- At 10 GiB the index holds 40,960 segments, about 640 KiB, plus its pack list.

## Incremental publish

The snapshot thread keeps its window, its batch boundary at `k`, ACK(`k`, `W`) before the publish, retention one behind, the backoff and the answers of [Snapshots](sqlite-vfs.md#snapshots). What changes is the body:

1. **Reference.** The generation's page map names a reference snapshot `R` (offset, digest, the last position `pos_R` at which the generation's state equalled `R`'s image) and, per segment, `last_written`, the highest log position of a record that wrote one of its pages.
2. **Dirty.** Segment `j` is dirty at `k` when `last_written[j] > pos_R`, or when the latest snapshot `B` lists no segment `j` in a pack the publish can keep, or when compaction picks it (below). Every other segment is reused from `B`.
3. **Body.** The thread reads the dirty segments' pages through its read transaction at `k`, fetching any page the generation does not hold (On-demand pages), compresses each segment, and packs them in index order into packs of at most `L`. Packs and the index are staged as parts; the commit names `B` as its base.
4. **After the `204`.** The page map's reference becomes the published snapshot with `pos_R = k`, written and fsynced before retention moves. A crash before that leaves the older reference, whose dirty set is a superset: the next publish uploads more, never less.
5. **Superseded or another base.** A `409` naming a later snapshot means superseded, as today. A `409` because `B` is no longer the latest reads the latest's index and publishes again against it, with the same dirty set (V3 shows it is still a superset).

**Compaction.** A publish also rewrites, as dirty, the live segments of every kept pack whose live bytes are below half its size, and of the smallest packs while the snapshot would hold more than `2 · ceil(live / L) + 16` packs, up to 64 MiB of rewrite per publish. So stored bytes stay below twice the live compressed image and the pack count near `2 · live / L`.

**Due rule.** A snapshot is due when the frame bytes acknowledged since the latest one exceed `max(8 MiB, min(new, 64 MiB))`, where `new` estimates the compressed bytes of the dirty segments, or when `new` reaches 512 MiB. The tail a fresh open replays is then at most about 64 MiB of frames whatever the database's size, and a commit's new packs stay below `MAX_SNAPSHOT_BYTES`. The constants are decided by the measurements (M3).

**The first packed snapshot** of a database has no base and uploads every segment, at most `MAX_SNAPSHOT_BYTES` compressed. A database grows past that only through incremental snapshots.

## On-demand pages

### The page map

Each generation gains `db-upm` beside `db`, `db-uwal` and `db-shm`:

```text
page map = "UPM1" | [16] lineage | u64 base_offset | [32] base_digest | u64 ref_offset | [32] ref_digest
         | u64 pos_R | u32 pages | u32 fetch_limit | u32 crc32c(header)
         | bitmap: present, one bit per page
         | segments: u64 last_written per segment
         | u32 crc32c(body)
```

- **present**: the db file holds the page's bytes for the generation's current state. A page SQLite writes (`xWrite` on the main db), the Applier applies (materialize, catch-up, build tail) or the filler stores is present.
- **fetch_limit**: the lowest page count the database had since its base snapshot. A truncate lowers it. A page above it is never fetched: it reads as the db file holds it, as plain SQLite would.
- **base**: the snapshot the generation was built from. **ref**: the reference of the incremental publish (`R`).
- The map is written whole to a temp file, fsynced and renamed (at 10 GiB it is about 400 KiB), on the ordering of F2: the db file is fsynced, then the map, then the BASE record is appended. Pages written after the BASE come back as present when materialization replays their records.
- A fill writes its pages, fdatasyncs the db file, and only then sets their bits; a crash between leaves the pages absent and they are fetched again, with the same bytes (V2).

### Open and build

A build of a fresh generation from a packed snapshot:

1. Reads the index (one request), checks its digest, header and offset as `check_file` does today.
2. Creates `gen-<id32>.tmp` with a sparse db file of `pages x 4096` bytes, fetches the segment holding page 1, writes it, and writes the page map with every other page absent and `fetch_limit = pages`.
3. Replays the tail from `W` as today (marking pages present), fsyncs, writes its first segment and publishes the generation.

Its time is a `HEAD`, the index, one segment, the tail (at most about 64 MiB by the due rule) and the publish, independent of the database's size except for the index, about 16 bytes per 256 KiB of database.

A trusted generation that still has absent pages resumes, catches up and re-keys as today; its page map travels with it (a copy for [Reopen from a copy](sqlite-vfs.md#materialize) copies `db-upm` after the db file, with the db's holes). A build from a `USS3` snapshot (decision D1) downloads it whole as today and starts with every page present.

### Reads

- `xRead` of the main db at a page that is absent and at or below `fetch_limit` asks the driver for its segment and waits. The driver dedupes concurrent requests for one segment, reads it with one ranged read of its pack, checks its crc32c and zstd checksum, and has a disk job write every absent page of it, fdatasync, and set their bits; the read then proceeds from the db file. Page 1 is stamped with the marker as the Applier does.
- `xFetch` maps nothing while any page at or below `fetch_limit` is absent, so SQLite reads every page through `xRead`.
- **Which snapshot.** An absent page may be fetched from any snapshot `S` of the stream's current incarnation with `base_offset ≤ W_S ≤` the generation's durable acknowledged offset (V2). The driver uses the latest snapshot when it qualifies, else the base.
- **A pack that answers `404`** (released after a newer snapshot): `HEAD`; when the latest snapshot qualifies, fetch from its index; when it is past the acknowledged offset, a reader catches up first (a `410` there builds the reader anew, as today), and an owner finds itself superseded, which only another owner causes, so its next request is fenced.
- **Network failure mid-read.** The fetch retries with the replicator's backoff for at most `pageFetchMs` (30 s by default, an `open` option). Past it, `xRead` returns `SQLITE_IOERR_READ` and records `refused: { kind: "unavailable", action: "retry" }`: the statement fails, SQLite rolls back its transaction, nothing is logged, nothing resets and the database stays usable. A provisional open on an unreachable stream reads the pages it holds and fails the same way on the ones it does not.
- A token change or a `401` follows [Transport](sqlite-vfs.md#transport); `412` or a `404` naming another token is a history event and takes the history path.

### Background fill

Each binding's filler fetches the absent segments in page order, at most two ranged reads at a time, at most `fillBytesPerSecond` (32 MiB/s by default), and yields to on-demand reads. `fill: "background" | "lazy"` (an `open` option, `background` by default) chooses whether it runs. When the map has no absent page left, the generation no longer depends on any snapshot. Status gains `fill: { absent_pages, fetched_bytes, errors, error }`.

### The local cache

The generation's db file is the cache: a sparse file of the database's full size, so local disk follows what was fetched until the fill completes, then the whole database, as today. The page map is its only other state. Eviction of clean pages (present, in a segment not written since `R`) by punching holes is a later step; the format already allows it, since a clean page is fetchable from `R`.

## Invariants

Server:

- **P1, live packs exist.** Every pack in a visible pack set, and every pack released less than the grace ago, exists in the cold store. Release happens only at apply, by set difference, with the grace; the sweep counts pack sets as refs.
- **P2, released is dead.** A released pack is never named again: a publish keeps only packs of the snapshot latest at its apply (apply rule 1).
- **P3, fenced.** A pack or index is named by state only through a proposal of the leadership that copied it (F14j).
- **P4, billed.** `snapshot_bytes` equals the index length plus the sizes of the visible pack set.

VFS:

- **V1, present means current.** A present page's bytes in the db file are the page's value in the generation's state at the db's durable point, by L3 and the page map's ordering on F2.
- **V2, absent means base.** A page that is absent and at or below `fetch_limit` has not been written since the generation's base snapshot. So its value equals its value in every snapshot `S` of the same incarnation with `base_offset ≤ W_S ≤` the durable acknowledged offset: every frame below that offset reached the generation through the Applier or its own commits, each write marks the page present, and none did. A snapshot above the acknowledged offset is never trusted, as the `410` rule already holds for clones.
- **V3, reuse is exact.** If no record in `(pos_R, k]` wrote segment `j`, segment `j` of the latest snapshot `B` equals the generation's segment `j` at `k`, whenever `W_R ≤ W_B ≤ W_k`. The generation's state at `pos_R` equals `R`'s image (built from it, or published it); every frame between `W_R` and `W_k` reached the generation as a record after `pos_R` (own commits and catch-up are logged; a rebuild starts a new reference), so none wrote `j`; and `B`'s image is the fold of the stream below `W_B`.
- **V4, no fetch over a write.** A fill writes a page only while it is absent, under the same lock as `xWrite` and the Applier for that page, so it never overwrites newer bytes.

Unchanged: single writer by claims, the output gate, L1 to L5, F1 to F3, the `410` rule (it reads the same header fields), retention one behind, and the [Crashes](sqlite-vfs.md#crashes) table, which gains the rows below.

## Compatibility and rollout

**This is a new minor.** The pack set is a new field of a replicated and backed-up type and `PublishSnapshotPacked` a new command, so by the format policy (`crates/ursula-stream/src/format.rs:193-215`) the server change bumps `FORMAT_EPOCH` to 8 and the backup format, and ships in Ursula 0.12. `USS4`, `db-upm` and the sparse generation are new VFS formats, which [Formats](sqlite-vfs.md#formats) freezes within a line. Within 0.12, patches interoperate as always.

- **Old and new clients.** A 0.11 extension refuses a 0.12 server (`protocol_mismatch`) and a 0.12 extension a 0.11 server, by the existing line rule. They never meet a stream's other format. A 0.11 extension that read a `USS4` body would refuse it with its `Magic` error and fail closed (`codec/snapshot.rs:72-78`).
- **Reading today's full-image snapshots.** A 0.12 server holds no `USS3` snapshot, because 0.12 data starts fresh and 0.11 backups do not restore into epoch 8. So by Ursula's clean-break rule the 0.12 extension writes and reads only `USS4`, and a database moves from a 0.11 cell to a 0.12 cell by export and import through its application (open on 0.11, `importSqlite` into 0.12), whose import publishes the first packed snapshot (D1).
- **Rollout order within the 0.12 line:** voters first (every node serves packs once installed), then `ursula-gateway` (it forwards the new pack routes and headers and lowers `L` as today), then clients. A 0.12 extension uses packed snapshots whenever `HEAD` advertises `Ursula-Max-Packed-Snapshot-Bytes`, which every 0.12 node does.
- **The cells.** The cells are frozen on the 0.11 line by the founder's G-V signature of 2026-11-10 (cloud `contracts/infra/ursula-freeze-v1.json`): "a new minor is released but not deployed", and a cross-line move of the cells was a wipe and rebuild (cloud `docs/operations/gitops.md:244`). So the cells gain 10 GB databases only through a founder decision (D2). Meanwhile nothing in the cells changes, and the cloud's promise can rise toward the engine's 1 GiB on 0.11 with no code, after a large-database check at 512 MiB and 1 GiB (D3).

## Failure modes

| failure | effect | handled by |
| --- | --- | --- |
| crash after copies, before the proposal | orphan pack objects | F14e delete on a refused fence; F14h sweep after a day |
| leader change during a packed commit | the proposal is refused by its fence, copies deleted | F14j; the client repeats the commit, whose parts the node keeps after a retryable answer |
| a publish races another | apply refuses the stale base | apply rule 1; the client rebases (V3) |
| a reader fetches a released pack | `404` with the token | re-read `HEAD`, fetch from the latest or catch up (Reads) |
| an in-flight ranged read when the pack is released | the read completes | the GC grace |
| cold store or network down during a fetch | the statement fails `unavailable`, the binding stays live | `pageFetchMs`, retry by the application |
| cold store down during a publish | the attempt fails `outage`, backs off | today's backoff; the tail grows until the store returns |
| crash during a fill | pages written, bits unset | V2: fetched again with the same bytes |
| crash between db fsync and map rename | older map, pages after BASE replayed and marked | F2 ordering, materialize |
| crash after `204`, before the map's reference moves | older reference, larger dirty set | step 4 of Incremental publish |
| power loss reorders the db and the map | a bit set for unwritten bytes is impossible: the db is fsynced before the map | the map's write order |
| truncate then regrow by `ftruncate` | regrown pages read as holes, never fetched | `fetch_limit` |
| corrupt pack bytes | crc32c or zstd checksum fails, the read is retried, then `IOERR_READ` | segment checks |
| history event during a fill | `412`: history path | [History](sqlite-vfs.md#history) |
| a fenced owner's snapshot thread publishes | `409` superseded, its base is stale | apply rules; only the new owner's snapshots are later |
| too many packs or too many stored bytes | `413` naming the bound | compaction keeps the snapshot below it |
| disk full during a fill | the fill fails, the read returns `IOERR_READ`, nothing marked | page map order |

## Test plan

Ursula CI and its deterministic simulation; no cloud staging slot.

- **ursula-stream** (unit and proptest in `state_machine/tests.rs`): publish packed with and without base; stale base and foreign keep refused; release by set difference with the grace; repeats queue only their own copies; `snapshot_bytes` equals index plus packs; bounds. A proptest over publish sequences checks P1, P2 and P4 against a model of live packs. Negative control: a release without the grace fails P1 for a planned read. Fixtures in `crates/ursula-raft/src/fixtures` regenerated for epoch 8, every new variant sampled.
- **ursula** (HTTP): the commit's answers in order (key, base, bounds, digest); copies fenced and deleted on refusal (`upload_fence_tests.rs`); pack reads `200`, `206`, `404` after release, `416`; the immutable route; `HEAD` advertising; no cold store keeps packs inline.
- **ursula-runtime**: sweep keeps visible packs and reclaims orphans older than the grace; stream delete and purge reclaim `packs/`; the S3 cold-path test (`s3_cold_path.rs`) exercises server-side copy on real S3.
- **DST** (`ursula-sim`, DST Nightly): a scenario of packed publishes and pack reads under leader churn, partitions and node restarts, with invariants P1 (every read of a pack in the visible set succeeds), P2, P3 (Invariant 13 extended to copies) and P4. Negative controls: `Defence::UploadFence` off commits a copy under a later leadership; reuse from a non-latest base deletes a live pack.
- **VFS unit and proptest** (`clients/sqlite-vfs`): `USS4` and `UPM1` codecs with frozen vectors and every header bit flip refused; the materialization proptest extended with lazy builds, fills, truncates and crashes, asserting that every page read equals the same page of a full build at the same position (V1, V2, V4); a dirty-set proptest asserting that a packed snapshot's image equals a full image at `k` across rebases and crashes before the reference moves (V3). Negative controls: fetching from a snapshot above the acknowledged offset, and dropping `fetch_limit`.
- **Model server** (`clients/sqlite-vfs/src/model`): packed commits, bases, pack reads, release and `404`, so the replicator world and every e2e suite run against it.
- **e2e** (`clients/sqlite-ursula/test`): a lazy open serves a query before the fill; fill to completion equals a full build; a reader behind a released pack recovers; `unavailable` during an outage then recovery; the crash matrix gains `fill_written`, `fill_synced`, `map_renamed`, `ref_moved`; `sqlite-vfs-e2e-ursula-parts` runs packed snapshots through the gateway with a 4 MiB limit and S3.
- **Size bench** (a dispatched workflow on Ursula's runners with the CI S3): open time, first-query time, fetch latency and fill rate at 1, 4 and 10 GiB, incremental publish cost per changed page, and stored-bytes amplification under random and Pi-shaped writes. It reports and does not gate.

## Measurements before raising the promise

The cloud's promise rises toward 10 GB only on these, measured on the cell path once the cells run 0.12 (cloud runs, out of scope here), after the same measurements on Ursula's runners:

- **M1, open independent of size.** Time to the first query of a fresh open at 1, 4 and 10 GiB: within 20% of each other, and under 2 s on the cell path.
- **M2, fetch latency.** A page miss (one ranged pack read through the gateway): p50 and p99, against the bar of a tiered Volume's miss (cloud `measured-numbers.md`: p50 about 100 ms, p99 about 220 ms).
- **M3, incremental cost.** Upload bytes and publish time per snapshot against changed pages, flat across database sizes; write amplification under random single-page commits and Pi-shaped commits, to set the due rule's constants.
- **M4, storage.** Stored bytes over live compressed bytes stay at or below 2 over 1,000 snapshots of random writes; the pack count stays near `2 · live / L`.
- **M5, fill.** Full-fill time and throughput at 10 GiB, and the node's memory and the gateway's working set during concurrent fills and packed commits.
- **M6, correctness under faults.** Zero mismatches between filled generations and full builds across the crash matrix and an outage, and DST Nightly green with the new scenario.
- **M7, cost.** Cold-store requests per open, per fill and per snapshot, priced, for the cloud's pricing review.

## Decisions

- **D1, read `USS3` in 0.12?** (a) No: 0.12 starts fresh, databases move by export and import, one client format. (b) Yes: keep the whole-image build beside the packed one. Recommendation: (a), Ursula's clean-break rule; (b) only matters if 0.11 data moves into 0.12 by restore, which the backup format change rules out.
- **D2, how the cells get 10 GB** (founder). (a) The cells stay frozen on 0.11; packed snapshots ship in Ursula 0.12 and reach the cells at their next planned line move, databases moved by export and import. (b) Lift the freeze for 0.12 once it is released and measured, with a per-database export and import run. (c) Backport into 0.11 behind a one-way cluster activation and an opt-in client, which the format policy allows only as "a narrowly scoped gate" and which needs dual encodings of the state machine before activation: about 12 more engineer-days and a one-way switch on customer cells. Recommendation: (a), with D3 meanwhile.
- **D3, the promise on 0.11 meanwhile.** Run the large-database check at 512 MiB and 1 GiB and raise the promise to what passes (cold open about 35 s at 1 GiB by extrapolation). Recommendation: yes; it needs no code.
- **D4, constants.** 64 pages per segment, `MAX_PACKED_SNAPSHOT_BYTES` 16 GiB, 4,096 packs, the due rule's 64 MiB tail and 512 MiB new bytes, 32 MiB/s fill. Recommendation: these, revised by M3 to M5.
- **D5, imports above 1 GiB compressed.** (a) Out of scope now. (b) Pending packs: committed pack batches held in state, billed, released if no snapshot names them within a day. Recommendation: (a), then (b) when a customer needs it.
- **D6, where main develops.** Main moves to 0.12 with the first format PR, and 0.11 patches the cells take come from `release/0.11` from then on. Recommendation: yes, at PR 2 below; the preparatory PRs land on 0.11 main without format changes.

## Rejected alternatives

- **Segments as stream frames** (a log-structured snapshot): reuses cold flush and retention, but sends every segment through Raft, which snapshots bypass on purpose (F16), and an unchanged old segment pins retention, so the client must clean the log forever.
- **Delta layers** (each snapshot holds only changed pages, reads merge layers): reads cost layers, compaction becomes mandatory and depends on read amplification, and the server cannot release anything without merging.
- **One object per page or per segment:** 2.6 million or 40,960 objects at 10 GiB, one request each to stage and to copy; packs keep requests near size divided by `L`.
- **Reusing segments of any earlier snapshot:** needs reference counts across snapshots in state; reusing only the latest makes release a set difference.
- **A body that old clients read as `USS3`** (concatenated zstd frames): a 0.11 reader requires the first frame to declare the whole image and checks the whole body's BLAKE3, which no incremental publish can produce without reading every byte.
- **Zero pages as "absent":** a page written as zeros after the base would be fetched back to older bytes. The page map is explicit.
- **Pack sizes outside replicated state:** usage is computed from replicated state, so a pack set the state does not hold would bill only the index.

## Implementation PRs and effort

One owner Codex review each; merged on green; released through Ursula's release flow. Engineer-days include tests and docs of the PR.

| # | PR | days |
| --- | --- | --- |
| 1 | `docs(spec)`: extensions Section 2.6, packed snapshots, and the pack resources of Section 4 | 1.5 |
| 2 | `chore`: workspace to 0.12, `FORMAT_EPOCH` 8, backup format 8, `release/0.11` cut (D6) | 0.5 |
| 3 | `feat(ursula-stream)`: pack set, `PublishSnapshotPacked`, apply rules, usage, bounds, proptest, fixtures | 4 |
| 4 | `feat(ursula)`: packed commit (copies, fence, index), pack reads and immutable route, `HEAD`, inline without a cold store | 5 |
| 5 | `feat(ursula-runtime)`: sweep, delete and purge of `packs/`, server-side copy in the cold store | 2 |
| 6 | `test(ursula-sim)`: packed scenario, invariants P1 to P4, negative controls | 3 |
| 7 | `feat(ursula-gateway)`: forward pack routes and headers, sizing | 1 |
| 8 | `feat(sqlite-vfs)`: `USS4` codec and `UPM1` page map, frozen vectors | 2 |
| 9 | `feat(sqlite-vfs)`: model server packed snapshots | 3 |
| 10 | `feat(sqlite-vfs)`: lazy build, `xRead` fetch through the driver, `xFetch`, errors, status | 5 |
| 11 | `feat(sqlite-vfs)`: page map durability with F2, materialize, copies, crash steps | 4 |
| 12 | `feat(sqlite-vfs)`: incremental publish, packing, compaction, due rule, rebase | 4 |
| 13 | `feat(sqlite-vfs)`: background filler, rate limit, `404` fallback | 2.5 |
| 14 | `test(sqlite-ursula)`: e2e suites, crash matrix, parts job with packs | 3 |
| 15 | `ci`: size bench workflow (M1 to M5 on Ursula's runners) | 2 |
| 16 | `docs`: architecture, user docs, upgrade notes | 2 |
| | total | 44.5 |

With review rounds (about a fifth), about 53 engineer-days. PRs 3 to 7 (server) and 8 to 13 (client) can run in two parallel lanes after PR 2, with PR 9 unblocking the client lane's tests early.
