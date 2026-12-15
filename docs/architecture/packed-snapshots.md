# Packed snapshots and on-demand pages (design)

This is a design under review (CLD-2026), not a description of the code. Per [the architecture index](README.md), a plan does not merge into `docs/architecture`: this file lives in its pull request, and each implementation PR moves the part it makes true into [sqlite-vfs.md](sqlite-vfs.md), [bounded-stream-state.md](bounded-stream-state.md) and the [extensions specification](../web/src/content/docs/pages/specs/extensions.mdx).

**Goal.** A SQLite database on Ursula (the `@tonbo/sqlite-ursula` VFS) can reach the size class of a Cloudflare Durable Object, 10 GB, and a fresh open costs time independent of the database's size.

**Design in one paragraph.** A snapshot becomes a small **index** plus immutable **packs**. A pack is a cold object holding **segments**, each one zstd frame of 64 consecutive pages. Packs are uploaded in batches that become **pending packs** in replicated state, and a snapshot names pending packs and packs it keeps from the latest snapshot. So a new snapshot uploads only the segments whose pages, or whose length, changed since the latest snapshot. Superseding a snapshot releases the packs the new one no longer names, through the existing cold GC with its grace. A fresh open reads the index, the segment holding page 1 and the tail, and then serves SQLite: a read of a page the generation does not hold fetches its segment with a ranged read, while a background filler fetches the rest. A durable page map records which pages the generation holds and which segments changed since the snapshot it last published or was built from.

## Today

The 0.11 line, which this design replaces; the citations name its code.

- **One snapshot is the whole compressed image.** `USS3` is a 56-byte header and one zstd frame of every page (`clients/sqlite-vfs/src/codec/snapshot.rs:1-14`, `:38`). A reader checks the whole body's BLAKE3 digest against `Stream-Snapshot-Digest` (`codec/snapshot.rs:252-288`) and requires the first zstd frame to declare the whole image's size (`codec/snapshot.rs:293-316`), so neither random access nor a body made of several frames is possible in this format.
- **Every snapshot re-uploads the whole image.** A snapshot is due when the frame bytes acknowledged since the latest one exceed `max(db size, 8 MiB)` (`clients/sqlite-vfs/src/snapshotter.rs:131-136`). The thread copies every page and compresses all of them (`snapshotter.rs:1-40`), so a snapshot's cost follows the database's size, not its changes.
- **Size limits.** A body above the request limit goes up in parts, at most `MAX_SNAPSHOT_PARTS` = 4,096 (`crates/ursula-headers/src/snapshot.rs:19`), assembled by a server-side copy into one object of at most `MAX_SNAPSHOT_BYTES` = 1 GiB (`crates/ursula-headers/src/limit.rs:21-26`; `crates/ursula/src/snapshot_parts.rs:1-35`). The stream holds at most 2 GiB of staged parts (`crates/ursula/src/staged_parts.rs:73`). The constant the brief calls `MAX_COLD_SNAPSHOT_BYTES` is `ursula_headers::MAX_SNAPSHOT_BYTES`. The cloud promises 256 MiB compressed.
- **A fresh open downloads the whole snapshot.** A build reads the snapshot in ranges of the request limit, checks it, decompresses it into the new generation and replays the tail ([sqlite-vfs.md, Snapshots and Materialize](sqlite-vfs.md#snapshots)). At 256 MiB that took 8.7 s on the cell path (cloud `docs/operations/measured-numbers.md:65`, `docs/operations/streams-acceptance.md` "The large-database check", `docs/operations/ursula-operations.md` "Snapshots in parts"); extrapolated, 1 GiB is about 35 s and 10 GB about 6 minutes.
- **Server state.** The visible snapshot is one `StreamVisibleSnapshot`: an inline body or one cold object reference, and its digest (`crates/ursula-stream/src/model.rs:323-333`). Publishing one replaces it and queues the superseded object for cold GC after `RETENTION_COLD_GC_GRACE_MS` = 300 s, so a read planned before the publish still finds it (`crates/ursula-stream/src/state_machine/cold.rs:18-22`, `:101-246`). Only the latest snapshot is readable: a read of any other offset answers `404` with the token (extensions Sections 2.5 and 4.1; `crates/ursula/src/lib.rs:4732-4830`).
- **Billing.** `snapshot_bytes` is the length of each live stream's latest visible snapshot body as uploaded (`crates/ursula-stream/src/state_machine/usage_ledger.rs:632-639`, `state_machine.rs:440`), which the cloud bills at the retention price (cloud `docs/design/streams-pricing-model.md:32`).

## Goals and non-goals

Goals:

- A snapshot's upload cost follows the segments changed since the latest snapshot, not the database's size.
- A fresh open (a new host, a replaced host, a reader, a rebuild after a `410`) serves its first query after fetching the index, the segment that holds page 1, the tail since the snapshot, and the segments its queries touch.
- Stored bytes stay within a stated bound of the live compressed image, and the server's state per stream stays bounded.
- The guarantees of [sqlite-vfs.md](sqlite-vfs.md) hold, with the two contract changes this design names: an incomplete salvage (Salvage) and a lazy reader's lifetime (Reads).
- Billing counts every stored byte of a snapshot and of its pending packs.

Non-goals of this design:

- Evicting pages to hold less than the database on local disk. The generation's db file stays a full-size sparse file, filled lazily. Eviction of clean pages is a later step this format allows.
- Changing commit frames (`USQ2`), claims, the replicator's appends or the reconcile table.

## Terms

| term | meaning |
| --- | --- |
| page | 4 KiB, as in `USQ2` frames |
| segment | pages `[64·j + 1, 64·j + 64]` of the image (fewer for the last), compressed as one zstd frame that declares its content size and carries a checksum |
| pack | an immutable cold object holding whole segments back to back; it has a logical id the server mints and a physical object name unique to the upload attempt that wrote it |
| pending pack | a pack committed into the stream's replicated state by a pack batch, not yet named by a visible snapshot |
| index | the snapshot body: a header, the snapshot's pack list, and per segment its pack, offset, length, page count and checksum |
| pack set | the packs a visible snapshot references, held in replicated state with their sizes |
| page map | the generation's local file recording, per page, whether the db file holds it, and per segment, the last log position that changed it |

## Packed snapshots on the server

The server feature is generic: it knows indexes and packs, not pages. A packed snapshot's body is its index; its packs are separate immutable resources.

### Protocol

A pack is one or more parts staged exactly as today (`POST {stream}/snapshot/{W}/parts`, `201` with a part id; the same staged-parts bounds, discard and sweep): a pack or an index larger than the request limit `L` is several parts, assembled by the existing in-order copy (`snapshot_parts.rs`), and a pack of one part may use the store's server-side copy instead.

**Control bodies fit `L`.** Every request body, the batch and commit manifests included, is at most `L`, as a parts commit's id list is today. Ursula's part ids are 54 characters, 55 bytes with the newline, so a client that sizes conservatively plans `P = min(4,096, floor((L - 64) / 56))` parts per manifest: a pack and an index each of at most `P · L` bytes. `P` is the client's sizing, not the protocol's bound: a manifest may name more parts when they fit in `L`, up to 4,096. The commit names no packs in its body; the server reads them from the index object's trailer (below). So the largest packed snapshot a client behind limit `L` plans with `P` has stored bytes `min(MAX_PACKED_SNAPSHOT_BYTES, 4,096 · P · L)` and an index of up to `P · L`. At `L` = 8 MiB (the cloud's smallest plan) and at 1 MiB this is `MAX_PACKED_SNAPSHOT_BYTES`; at 64 KiB, about 4 GiB of packs; at 4 KiB, packs of 288 KiB and about 1.1 GiB in all as planned, with an index for about 2.9 GiB of database. A client whose database outgrows the capacity at its `L` fails the publish `too_large` naming `L`, as a snapshot above `MAX_SNAPSHOT_BYTES` fails today; the database stays usable and its tail grows. The 10 GB promise assumes `L` of at least 1 MiB.

**Pack batch.** Commits staged parts into pending packs:

```text
PUT {stream}/snapshot/packs
Stream-Snapshot-Pack-Batch: <batch id>      client-chosen, 16 random bytes in hex: the batch's key
Stream-Incarnation: <token>
body = lines "pack <n>" followed by n part ids, one pack after another; at most L bytes
answer 201: one line per pack, its logical pack id
```

- The leader assembles each pack into a new physical object of the stream's pack directory (below), fenced to the leadership that admitted the batch (F14j), and proposes `StagePacks { batch, packs: [PackRef { id, object, size }] }`.
- **Repeats.** A batch has a receipt while it lives: its pending packs carry the batch key, their place in the batch and the batch's pack count. When the last of them leaves the pending set (published, expired or released), the batch's key moves to the stream's **consumed ring**, the 1,024 most recently consumed keys with the time each was consumed; when the ring is full, the oldest key leaves it and the stream's `batch_floor_ms` becomes the larger of itself and that key's consumption time, so it never moves back. A consumption time is the `now_ms` of the replicated command that consumed the batch (the publish or the expiry), stamped by the proposing leader and carried in the proposal as `publish_snapshot` carries its time today (`crates/ursula-runtime/src/command.rs:119-137`); apply never reads a clock. A delayed expiry carrying an old time therefore cannot lower the floor.
  - A repeat of a batch whose packs are all pending answers `201` with the same ids; one while the batch runs answers `503` with `Retry-After`, as a parts commit does.
  - A key some of whose packs left, or a key in the ring, answers `409` with `Stream-Snapshot-Pack-Batch-State: consumed`.
  - A key with no receipt is new only if every part it names was staged after `batch_floor_ms` plus five minutes (a part id carries the time its leader staged it, `{nanos:032x}-{nonce:016x}.part`, `cold_store.rs:1957-1964`; the five minutes cover clock skew between leaders). Otherwise it answers `409 consumed` too, with `Retry-After` set to the time until the floor plus five minutes passes. A key that left the ring belongs to a batch consumed at or before the floor (the floor is a running maximum), and its parts were staged before its consumption, so its late duplicate is refused even when its parts survived their best-effort deletion. A new batch whose parts are not past the floor's margin is refused as well: its parts' times never change, so the client waits out `Retry-After` and stages new parts. With the floor standing still, that pause is at most five minutes plus the clock skew the cluster already assumes between leaders (one minute, [bounded-stream-state.md](bounded-stream-state.md)), since the floor may carry a faster leader's time; it happens only when more than 1,024 batches of the stream were consumed within about five minutes, which a mass expiry of abandoned batches can cause and an owner publishing normally cannot.
  - So every key is decided from bounded state: at most 4,096 pending receipts and 1,024 ring entries of 24 bytes. A client repeats a batch only when it has no answer and names packs in a commit only after the batch's `201`, so `409 consumed` means an earlier attempt of its own was abandoned (expired after a day, or a crash): it restarts the publish with new batch keys and new parts.
**Pack release.** Gives back pending packs that no commit will name:

```text
DELETE {stream}/snapshot/packs
Stream-Incarnation: <token>
body = 1 to 4,096 pack ids, one per line
answer 200: "released <n>" and "skipped <m>" lines, Stream-Incarnation
```

- The handler, authorized as a snapshot publish of the stream, proposes `ReleasePendingPacks { pack_ids }` under the token. Apply releases each named pack that is pending exactly as expiry does: it consumes the batches the release emptied and deletes the objects after the grace. It skips every other id silently, whether visible, already released or expired, or never issued. The answer counts and names no pack.
- A pending pack is in no published snapshot, and a commit checks its packs at apply. So a release and a commit naming the same pack are ordered in the group's log: if the commit is first, the release skips the now-visible pack; if the release is first, the commit is refused (`409`) and publishes nothing. P2 holds as for expiry.
- The client records each pack id its batches mint, durably, in `snapshot.minted` in its spool directory, one line `<token> <pack id> <stream>` per pack. It releases the file's ids of its stream and token at the start of a publish and again at its end, except those the published index names; a superseded attempt's index is not published, so all of its ids go. It drops lines of another stream or token unsent. It rewrites the file only after an answer, keeping the ids that got none. A crash between the answer and the rewrite sends them again, which the server skips. A refusal, `412` after the token moved included, drops them, so no id is sent forever and the file never outgrows what one token's attempts minted; their pending packs expire.
- Bounds: pending packs per stream at most 4,096 and `MAX_PENDING_PACK_BYTES`, equal to `MAX_PACKED_SNAPSHOT_BYTES` (decision D4); past either, `413` naming it. Since a publish never uploads more than the whole image, which stays under `MAX_PACKED_SNAPSHOT_BYTES`, every publish the commit bound admits, a first snapshot, an import or a full upload after a re-key included, fits the pending bound. A batch moves at most `MAX_SNAPSHOT_BYTES` (1 GiB), so a copy stays within today's allowance and the parts it consumes within today's staged bounds.

**Packed commit.**

```text
PUT {stream}/snapshot/{W}
Stream-Snapshot-Packs: <n>                  1 to 4096
Stream-Snapshot-Base: <offset>              the latest snapshot whose packs it keeps, absent for none
Stream-Snapshot-Digest: <digest>            BLAKE3 of the content type and the index
Content-Type: <the snapshot's content type>
Stream-Incarnation: <token>

body = "index <k>" and the k part ids holding the index; at most L bytes
```

- The leader answers from the key `(W, digest)` first, as a parts commit does today: a repeat of the published snapshot is `204`, another snapshot at `W` or a later one is `409` naming the latest.
- The leader assembles the index into a new object under the stream's `external/` prefix as it assembles bodies today, checks its digest, and reads the snapshot's pack list from the object's **trailer**: the index ends with `n x (u8 len | pack id)`, `u32 m` (the byte length of those entries, so the trailer is found from the end), `u32 n` and the magic `UPKL`, a server-defined section the server parses without knowing the client's format. Every pack must be pending or in the pack set of the snapshot `Stream-Snapshot-Base` names, which must be the latest visible snapshot; otherwise `409` naming the latest. A pack of the latest snapshot named without a base, a trailer that does not parse, or `n` other than `Stream-Snapshot-Packs`, is `400`; the `400`s come before the `409`s of base and membership. Then it proposes `PublishSnapshotPacked`, fenced (F14j).
- Bounds: at most 4,096 packs, a protocol constant (a larger `Stream-Snapshot-Packs` is malformed, `400`), and stored bytes (index plus packs) at most `MAX_PACKED_SNAPSHOT_BYTES` (D4); past it, `413` naming it.
- `HEAD` advertises `Ursula-Max-Packed-Snapshot-Bytes` on every node of the release, with or without a cold store. Without a cold store, parts, packs and the index are held inline in replicated state, and the advertised bound, the pending-byte bound and the staged-part bytes are separately 32 MiB; this keeps one client path. At most 8,192 parts belong to the current incarnation. A part's immutable id fixes its staging time; idempotent repeats preserve its original one-day expiry. Snapshots and backups preserve the bytes and ages. Cleanup removes exact ids, and the leader's bounded tidy pass expires staged parts and pending packs in either storage mode. Inline assembly buffers stay charged through the proposal.

Reads:

```text
GET {stream}/snapshot/{W}                               the index (today's route; Stream-Snapshot-Packs: n)
GET {stream}/snapshot/{W}/pack/{id}                     a pack, honoring one byte range
GET {stream}/incarnation/{token}/pack/{id}              the same, immutable and cacheable (Section 4)
```

A pack answers `200` or `206` only while it is in the latest visible snapshot's pack set, so its bytes never change while served. Any other pack answers `404` with `Stream-Incarnation`, as a superseded snapshot does. The immutable form keys the cache by token and pack id, so a pack that many snapshots keep is one cache entry. A response that started before its pack was released completes if it ends within the grace: a pack range a client reads is at most `L`, which the VFS's response-body limit (`10 s + m / 256 KiB/s`, at most about 140 s for 32 MiB) keeps below the 300 s grace. A response stalled past the grace is cut, and the client's retry meets the `404`.

### Pack namespace

Packs live in the group's pack directory of the bucket, as parts do (`cold_store.rs:1975-2003`): `{bucket}/_packs/{group:08x}/{stream:032x}-{incarnation:016x}-{nanos:032x}-{nonce:016x}.bin`, with the stream hash of `snapshot_part_stream_prefix`.

- The name carries the incarnation, as exclusive chunk names do (F14g), and a fresh `nanos-nonce` per physical write, so two assemblies of the same parts, by an old leader and its successor, write two objects. A refused proposal deletes only the object its own attempt wrote. The logical pack id is separate from the object name and appears in state and in indexes.
- The cold store's path parser (`cold_store.rs:2079`) gains this shape, and nothing else may name it. So do the orphan sweep's file-name filter (`orphan_sweep.rs:137-140`, today `is_external_payload_file_name`) and its age decoder (`cold_refs.rs:197-208`, which today refuses a `.bin` name of widths `[32, 16, 32, 16]`); without both, the sweep would skip pack orphans or fail to date them.
- Release is by exact path through `ColdGcTarget::Paths`, as superseded snapshot bodies are today.
- The orphan sweep (F14h) lists one page of each pack directory, at most 4,096 names after a cursor per directory, with the part directories at the start of a cycle, so it finds the packs of deleted and recreated streams as it finds their parts, and deletes those older than a day that no state ref or GC entry names. A stream delete releases the deleted incarnation's pending packs and pack set by exact path at apply, as it releases its snapshot body (`lifecycle.rs:509`).

### Replicated state and apply

`StreamVisibleSnapshot` gains its pack set, `packs: Vec<PackRef { id, object, size }>`, empty for an unpacked body, and the stream slot gains `pending_packs: Vec<PendingPack { pack: PackRef, batch, place: u16, batch_len: u16, expires_at_ms }>`, `consumed_batches: VecDeque<(batch, consumed_at_ms)>` (at most 1,024) and `batch_floor_ms`.

- **`StagePacks`** adds the batch's packs as pending with `expires_at_ms = now_ms + 1 day`. A batch key whose packs are all pending changes nothing and answers with their ids; one with some of its packs gone, one in the consumed ring, or one naming a part staged before the floor's margin answers `consumed` (Repeats). Apply checks the floor again with the part times the proposal carries, against the floor as of that apply. Publication, expiry and release move a batch's key to the ring when its last pending pack leaves, and evict the oldest into `batch_floor_ms`. The leader's sweep proposes `ExpirePendingPacks` for packs past their time, which releases them with the grace. `ReleasePendingPacks` releases the named pending packs the same way and skips the other ids.
- **`PublishSnapshotPacked`** applies by the rules of `publish_snapshot` (`cold.rs:101-246`), plus:
  1. **Base.** When `base` is set it must equal the visible snapshot's offset; every pack must be pending or in that snapshot's pack set; otherwise `SnapshotConflict` naming the latest. The leader checked this before assembling the index; apply checks it again.
  2. **Pending to visible.** The pending packs the snapshot names leave `pending_packs`.
  3. **Release.** The superseded snapshot's packs that the new pack set does not name, and the superseded index, are queued for cold GC with `RETENTION_COLD_GC_GRACE_MS`, as a superseded body is today (`cold.rs:235-245`).
  4. **Repeat.** An idempotent repeat queues its own new index object, not the published one, as the inline repeat does (`cold.rs:185-202`).
- **Usage.** `visible_snapshot_bytes` becomes the index's length plus the sizes of the pack set and of the pending packs, so `snapshot_bytes` counts every stored byte, dead segments in partly live packs included.

A publish names only pending packs and packs of the snapshot latest at its apply, so a pack's references are one contiguous run of snapshots: once released, never named again. Release by set difference is therefore exact, and no reference count is needed.

### GC, fencing and bounds

- **Cold GC** deletes released packs after the grace, through the existing queue, worker and deferral (F14b, F14i).
- **Fenced uploads** (F14j): every pack and index object is written by one attempt of one leadership and named in state only by that leadership's proposal. A refused proposal deletes the attempt's own objects (F14e); an unknown outcome leaves them to the sweep.
- **Bounded state** (I1): a stream holds at most 4,096 visible and 4,096 pending pack refs of about 140 B, batch receipts included, and 1,024 consumed keys of 24 B, at most about 1.2 MiB, the same order as an inline snapshot body of the default 1 MiB threshold. Packing keeps it far lower.
- **Backups and import.** A backup holds the pack set and the pending packs with the stream and references their objects as it references snapshot objects today; `ImportSnapshot` copies the references.

## The VFS's snapshot format: `USS4`

```text
index   = prefix | header | segments | trailer
prefix  = "USS4" | u64 W | u64 epoch | [16] lineage | u64 position | u32 pages | u32 crc32c(rest)
        | u32 crc32c(prefix)                                                       56 bytes
header  = u16 pages_per_segment=64 | u32 segment_count
segment = u32 pack | u64 offset | u32 length | u8 pages | u32 crc32c(compressed)   21 bytes
trailer = n x (u8 len | pack id) | u32 m | u32 n | "UPKL"    the server's pack list (Protocol)
```

A segment's `pack` is its pack's place in the trailer's list.

- The 56-byte prefix keeps `USS3`'s field offsets and its own checksum, with the image checksum's slot holding the checksum of the rest of the index. The `410` rule's ranged read of bytes 0 to 55 (`wire.rs:64`, `replicator/mod.rs:1940`) is unchanged; its parser takes a `USS4` prefix or a 0.11 `USS3` header (D1).
- Each segment is a zstd frame that declares `pages x 4096` bytes and carries a content checksum, with a window of at most 2^22, as commit frames. A segment records its own page count, so the last segment of a shrunk database is a segment of its own length.
- The index's integrity is the snapshot digest the server and the client check. A segment's integrity is its crc32c in the index and its zstd checksum.
- At 10 GiB the index holds 40,960 segments of 21 bytes, about 840 KiB, plus its pack list.

## Incremental publish

The snapshot thread keeps its window, its batch boundary at `k`, ACK(`k`, `W`) before the publish, retention one behind, the backoff and the answers of [Snapshots](sqlite-vfs.md#snapshots). What changes is the body.

1. **Reference.** The page map names a reference `R`: a snapshot (offset, digest, the stream token at the time) whose image equalled the generation's state at log position `pos_R`, because the generation was built from it or published it. Per segment it keeps `last_written`, the highest log position that changed the segment: a record that wrote one of its pages, or a size change that cut, grew or shortened it (below). A generation with no valid reference has none, and every segment is dirty.
2. **When the reference holds.** Before reuse the thread checks that the latest snapshot `B` has `W_R ≤ W_B ≤ W`, that the stream's token equals `R`'s token (no history event since `R`), and that `B`'s index has 64 pages per segment. Otherwise there is no reference, and the snapshot uploads every segment.
3. **Dirty.** Segment `j` is dirty when `last_written[j] > pos_R`, when `B` lists no segment `j` of the same page count, or when compaction picks it. Every other segment is kept from `B`.
4. **Body.** The thread reads the dirty segments' pages through its read transaction at `k`, fetching any page the generation does not hold (On-demand pages), compresses each segment, packs them in index order into packs of about 8 MiB, uploads the packs in batches of at most 1 GiB, and commits the snapshot naming `B` as its base. Batches whose snapshot is never committed expire.
5. **After the `204`.** The page map's reference becomes the published snapshot with `pos_R = k`, written and fsynced before retention moves. A crash before that leaves the older reference, whose dirty set is a superset: the next publish uploads more, never less.
6. **Superseded or another base.** A `409` naming a later snapshot means superseded, as today. A `409` because `B` is no longer the latest re-reads `HEAD` and the latest index, and runs step 2 again.

**Size changes.** A commit or a caught-up frame carries `db_pages_after`, and the Applier truncates and regrows the db file without page images (`applier.rs:74-80`, `:116-118`). When the page count changes from `a` to `b` at position `c`, every segment holding a page above `min(a, b)` and the segment holding page `b` get `last_written = c`, and the pages in `(min(a, b), b]` that no image wrote become present (they read as zeros, as in plain SQLite). This is recorded with the record that carries the size, so the page map's ordering on F2 covers it.

**Compaction, pay as you go.** Each publish rewrites, as dirty, live segments of kept packs whose live bytes are below half their size, and of the smallest packs while the snapshot holds more than `2 · ceil(live / 8 MiB) + 16` packs, at least twice as many bytes as the publish leaves dead in kept packs. So stored bytes stay below twice the live compressed image plus one publish's dead bytes, and the pack count near `2 · live / 8 MiB`. `MAX_PACKED_SNAPSHOT_BYTES` is set above twice the promised size, so compaction keeps every publish under it.

**Due rule.** A snapshot is due when the frame bytes acknowledged since the latest one exceed `max(clamp(new, 8 MiB, 64 MiB), min(again / 4, 256 MiB))`. `new` estimates the compressed bytes of the dirty segments, and `again` those of the dirty segments the latest snapshot holds an older version of, which a publish uploads again. Changes spread over a large database touch most of its segments: with a tail of 64 MiB, a database of 1 GiB uploads 16 times its changes and one of 5 GiB about 76 times. Past 64 MiB the tail therefore grows until a publish uploads at most about four times the tail, or the tail reaches 256 MiB. Appended segments are uploaded once whenever the publish runs, so they count in `new` only and never lengthen the tail. The threshold is where a publish starts, not a bound on what a fresh open replays: an open replays the frames after the latest published boundary, which are the threshold, what was acknowledged while that publish encoded and uploaded, and everything acknowledged while publishes fail. The threshold is at most 256 MiB whatever the database's size, and at most 64 MiB below 256 MiB of compressed size. It sets the larger part of what an open takes: it replays scattered changes of 4 KiB pages at about a thousand page writes per MiB, 16 MiB a second on a disk of 16,000 writes a second. A snapshot's new bytes have no per-snapshot limit below the whole image: a legal commit (128 MiB by default) that changes one page in each of 32,768 segments needs about 8 GiB of new segments, which go up in eight batches and fit the pending bound. A binding that has published nothing yet reads the segment lengths from the latest index once, when its first snapshot falls due, once between publishes, each request sent once and all of them within 10 s; the lengths count only against a page map that refers to that snapshot. M3 decides the constants.

## On-demand pages

### The page map

Each generation gains `db-upm` beside `db`, `db-uwal` and `db-shm`:

```text
page map = "UPM1" | [16] lineage | u64 base_offset | [32] base_digest
         | u8 has_ref | u64 ref_offset | [32] ref_digest | u64 ref_token | u64 pos_R
         | u32 pages | u32 fetch_limit | u32 crc32c(header)
         | bitmap: present, one bit per page
         | segments: u64 last_written per segment
         | u32 crc32c(body)
```

All integers are little-endian. Page 1 uses the least significant bit of the first bitmap byte; the bitmap is exactly `ceil(pages / 8)` bytes with zero padding bits, and the segment array has `ceil(pages / 64)` entries. `has_ref` is 0 or 1; when 0, all reference fields are zero. `fetch_limit` is at most `pages`, and every page above it is present. The header checksum covers the bytes before it; the body checksum covers the bitmap and segment array.

- **present**: the db file holds the page's bytes for the generation's current state. A page SQLite writes (`xWrite` on the main db), the Applier applies or zero-fills (materialize, catch-up, build tail), or the filler stores, is present.
- **fetch_limit**: the lowest page count the database had since its base snapshot. A page above it is never fetched.
- **base**: the snapshot the generation was built from. **ref**: the reference `R`.
- The map is written whole to a temp file, fsynced and renamed (at 10 GiB about 400 KiB), on the ordering of F2: the db file is fsynced, then the map, then the BASE record is appended. Pages and size changes after the BASE come back when materialization replays their records.
- A fill writes its pages, fdatasyncs the db file, and only then sets their bits; a crash between leaves the pages absent and they are fetched again, with the same bytes (V2).

### Open and build

A build of a fresh generation from a packed snapshot:

1. Reads the index (one request; ranges of `L` when it is larger), checks its digest, prefix and offset as `check_file` does today.
2. Creates `gen-<id32>.tmp` with a sparse db file of `pages x 4096` bytes, fetches the segment holding page 1, writes it, and writes the page map with every other page absent, `fetch_limit = pages`, and the snapshot as base and reference with `pos_R` the position before the generation's first record.
3. Replays the tail from `W` as today, marking pages present and segments written, fsyncs, writes its first segment and publishes the generation.

Its time is a `HEAD`, the index, one segment, the tail (the frames after the latest published boundary, see the due rule) and the publish, independent of the database's size except for the index, about 21 bytes per 256 KiB of database.

A trusted generation with absent pages resumes and catches up as today. 0.12 writes only `USS4`, and builds a 0.11 `USS3` snapshot whole (D1).

**Re-key of a generation with absent pages.** A re-key keeps the generation's pages and drops its reference (`has_ref = 0`), since a history event may make an older snapshot latest again; its next snapshot uploads every segment. Its absent pages also need a source under the new token, because the packs of its base may be gone. The history inherits the generation, so the new stream's bytes below the inherited offset, and with them the state at every offset up to the generation's acknowledged offset `A`, are the old stream's. Before the re-key:

1. When the new latest snapshot `S` has `base_offset ≤ W_S ≤ A`, it qualifies (V2) and the re-key proceeds: absent pages are fetched from `S`.
2. When `W_S < base_offset`, or the new history has no snapshot at all (a restore of a backup taken before the first snapshot), the driver builds a **donor**: a lazy generation in a temporary directory from `S` and the stream from `W_S` to `A`, or with no snapshot from the empty image and the stream from its start to `A`, as a build of a stream without a snapshot does today (`open.rs:921`), for which `S`, when there is one, qualifies. It fills the generation's absent pages from the donor's pages at `A` (the donor fetching its own absent ones from `S`; with no snapshot it has none), fdatasyncs, sets their bits, removes the donor, and then re-keys with no absent page left. Meanwhile `synced()` waits as for any re-key, and a read of an absent page waits for the donor within `pageFetchMs`. A donor that cannot finish (the stream refuses or is unreachable) is retried with backoff, and the re-key does not happen until it completes; at open, the open's signal bounds it.
3. When `W_S > A`, the generation first catches up to `S` as any trusted generation behind a snapshot does: through the log when it is retained and `W_S` is at or below the inherited offset, after which case 1 holds, otherwise by the rebuild and salvage of [History](sqlite-vfs.md#history), whose salvage of a sparse generation is D7. The catch-up logs and acknowledges what it reads before the re-key rolls the log, so under the old token: only bytes the new history inherited are the old token's too, and a restart or a crash before the re-key then leaves a generation of the old token that the next HEAD decides on as on any other. Past the inherited offset the bytes are the new history's only, which a later restore of the old token need not hold.

So no re-key leaves an absent page without a qualifying source.

**Copies.** [Reopen from a copy](sqlite-vfs.md#materialize) runs after the binding reset, which stops the old binding's filler and refuses fills for it, and then copies the page map before the db file, so a page filled between the two copies is present in the copy's db but absent in its map and is fetched again with the same bytes (V2). A fill that a reader of the old handles asks for after the reset fails its read; the old handles serve only pages they hold.

### Reads

- `xRead` of the main db at a page that is absent and at or below `fetch_limit` asks the driver for its segment and waits. The driver dedupes requests for one segment, reads it with ranged reads of its pack (one when the segment's encoded length is at most `L`), checks its crc32c and zstd checksum, and has a disk job write every absent page of it, fdatasync and set their bits; the read then proceeds from the db file. Page 1 is stamped with the marker as the Applier does.
- `xFetch` maps nothing while any page at or below `fetch_limit` is absent, so SQLite reads every page through `xRead`.
- **Which snapshot.** An absent page may be fetched from any snapshot `S` of the generation's token, or of a token whose history inherits it from at or after the acknowledged offset, with `base_offset ≤ W_S ≤` the generation's durable acknowledged offset (a reader's: the offset it caught up to) (V2). The driver uses the latest snapshot when it qualifies, else the base.
- **A pack that answers `404`** (released after a newer snapshot): `HEAD`, and fetch from the latest index when it qualifies. Within one token an owner's latest snapshot always qualifies: snapshots of a token only move forward from the base, and the owner acknowledged every frame below its own snapshots; another owner's snapshot needs a takeover, and then this owner's requests are fenced. Across a token change, the re-key rules above leave a qualifying source or no absent page. A reader's latest qualifies only if the reader caught up to it, which a bound reader does not do: the read fails with `refused: { kind: "stale", action: "reopen" }`, and a reopen builds or catches up a reader generation as today. So a lazy reader keeps its open-time view only while its base or a later qualifying snapshot holds the pages it lacks; `fill: "background"` makes that window short.
- **Network failure mid-read.** The fetch retries with the replicator's backoff for at most `pageFetchMs` (30 s by default, an `open` option). Past it, `xRead` returns `SQLITE_IOERR_READ` and records `refused: { kind: "unavailable", action: "retry" }`: the statement fails, SQLite rolls back its transaction, nothing is logged, nothing resets and the database stays usable. A provisional open on an unreachable stream reads the pages it holds and fails the same way on the others. A read whose fetch met a history its binding has not decided within that time fails the same way ([History](sqlite-vfs.md#history)).
- A token change or a `401` follows [Transport](sqlite-vfs.md#transport); `412`, or a `404` naming another token, is a history event and takes the history path.

### Background fill

Each binding's filler fetches the absent segments in page order, at most three ranged reads at a time, at most `fillBytesPerSecond` (128 MiB/s by default), and yields to on-demand reads. One read takes up to 16 neighbouring segments of a pack (4 MiB of pages): a binding starts at one, doubles while such a read answers within 400 ms, halves past a second, and starts again at one after a failure. Statements that read the file in order ask for runs the same way, and a page read by itself fetches its one segment. `fill: "background" | "lazy"` (an `open` option, `background` by default) chooses whether it runs. When the map has no absent page left, the generation depends on no snapshot. Status gains `fill: { absent_pages, fetched_bytes, errors, error }`.

### The local cache

The generation's db file is the cache: a sparse file of the database's full size, so local disk follows what was fetched until the fill completes, then the whole database, as today. Eviction of clean pages by punching holes is a later step; the format allows it, since a clean page is fetchable from `R`.

### Salvage

A salvage moves a generation aside so its commits are not lost ([History](sqlite-vfs.md#history); `salvage.rs:1-21`), and today its db is a plain SQLite database. A generation with absent pages is not: its missing pages live only in packs a history event may already have released. So a salvage of such a generation first fetches its absent pages while the stream still serves them (before the publish that supersedes it), and when that fails records `plain: false` with `absent_pages` in `manifest.json`. The fetch trusts only the token in the old generation's manifest: a HEAD under another token serves it only by naming the generation's exact base, and a later snapshot qualifies only under the manifest's token or through an inheritance from it at or past the generation's acknowledged offset, measured on every HEAD. The fetch follows the build's retry policy and ends at its cutoff, halfway from its first request to the open's deadline, even with a request still out, whose answer is then ignored; the build publishes what it holds, so the publish and the takeover keep the other half of the open's time. An incomplete salvage keeps its log and its present pages, and it is not a database SQLite can open alone. Its db file keeps the generation's marker in place of SQLite's magic, so nothing opens it as SQLite: salvage completion (`salvage.rs:421-438`), which today restores the magic whenever the marker is there, restores it only when `plain` is true, also when it runs again after a crash. This is a contract change of [History](sqlite-vfs.md#history), named in decision D7.

## Invariants

Server:

- **P1, live packs exist.** Every pack in a visible pack set or pending, and every pack released less than the grace ago, exists in the cold store. Release happens only at apply, by set difference, expiry or a pack release, with the grace; the sweep counts pack sets and pending packs as refs.
- **P2, released is dead.** A released pack is never named again: a publish names only pending packs and packs of the snapshot latest at its apply.
- **P3, owned objects.** Every pack and index object is written by one upload attempt under a unique name and named in state only by that attempt's fenced proposal; a refused attempt deletes only its own objects (F14j).
- **P4, billed.** `snapshot_bytes` equals the index length plus the sizes of the visible pack set and the pending packs.
- **P5, a batch stages once.** No batch key whose packs left the pending set is staged again: it is in the consumed ring, or its parts are not past `batch_floor_ms` plus the margin, and the floor never decreases.

VFS:

- **V1, present means current.** A present page's bytes in the db file are the page's value in the generation's state at the db's durable point, by L3 and the page map's ordering on F2.
- **V2, absent means base.** A page that is absent and at or below `fetch_limit` has not been written, cut or zero-filled since the generation's base snapshot. So its value equals its value in every snapshot `S` of the same token, or of a token whose history inherits it from at or after the acknowledged offset, with `base_offset ≤ W_S ≤` the durable acknowledged offset: every frame below that offset reached the generation through the Applier or its own commits, each write or size change below `fetch_limit` marks the page, and none did. A snapshot above the acknowledged offset is never trusted, as the `410` rule already holds for clones.
- **V3, reuse is exact.** If no record in `(pos_R, k]` changed segment `j` (a page written, or its length changed), segment `j` of the latest snapshot `B` equals the generation's segment `j` at `k`, whenever `R` and `B` are of the current token and `W_R ≤ W_B ≤ W_k`. The generation's state at `pos_R` equals `R`'s image; every frame between `W_R` and `W_k` reached the generation as a record after `pos_R` (own commits and catch-up are logged; a rebuild starts a new reference; a re-key drops it); so none changed `j`; and `B`'s image is the fold of the stream below `W_B`.
- **V4, no fetch over a write.** A fill writes a page only while it is absent, under the same lock as `xWrite` and the Applier for that page, and never for a binding that reset.

Unchanged: single writer by claims, the output gate, L1 to L5, F1 to F3, the `410` rule (it reads the same prefix), retention one behind, and the [Crashes](sqlite-vfs.md#crashes) table, which gains the rows below.

## Compatibility and rollout

**This is a new minor.** The pack set and pending packs are new fields of replicated and backed-up types, and `StagePacks`, `ExpirePendingPacks`, `ReleasePendingPacks` and `PublishSnapshotPacked` new commands, so by the format policy (`crates/ursula-stream/src/format.rs:193-215`) the server change bumps `FORMAT_EPOCH` to 8 and the backup format, and ships in Ursula 0.12. `USS4`, `UPM1` and the sparse generation are new VFS formats, which [Formats](sqlite-vfs.md#formats) freezes within a line. Within 0.12, patches interoperate as always.

- **Old and new clients.** A 0.11 extension refuses a 0.12 server (`protocol_mismatch`) and a 0.12 extension a 0.11 server, by the existing line rule, so neither meets the other's snapshots. A 0.11 extension that read a `USS4` body would refuse it with its `Magic` error and fail closed (`codec/snapshot.rs:72-78`).
- **Reading full-image snapshots.** A 0.12 restore reads a 0.11 backup (backup format 5), so a database restored from 0.11 holds a `USS3` snapshot: one body with the whole image. The 0.12 extension writes only `USS4` and reads both (D1). A `USS3` snapshot builds a whole, non-sparse generation with no page map and no reference, the `410` rule reads its header (the layout of a `USS4` prefix with its own magic), and the owner publishes a `USS4` index that uploads every segment at its first bind, with no commit needed ([SQLite VFS](sqlite-vfs.md#snapshots)). From then on the database's snapshots are packed, and a fresh open is lazy.
- **Rollout order within the 0.12 line:** voters first (every node serves packs once installed), then `ursula-gateway` (it forwards the new routes and headers and lowers `L` as today), then clients. A 0.12 extension uses packed snapshots whenever `HEAD` advertises `Ursula-Max-Packed-Snapshot-Bytes`, which every 0.12 node does.
- **The cells.** The cells are frozen on the 0.11 line by the founder's G-V signature of 2026-11-10 (cloud `contracts/infra/ursula-freeze-v1.json`): "a new minor is released but not deployed", and they move to 0.12 with their data, by backup and restore, once that migration passes in staging (D2). Meanwhile nothing in the cells changes, and the cloud's promise can rise toward the engine's 1 GiB on 0.11 with no code, after a large-database check at 512 MiB and 1 GiB (D3).

## Failure modes

| failure | effect | handled by |
| --- | --- | --- |
| crash after an assembly, before its proposal | orphan pack object | F14e delete on a refused fence; F14h sweep of the pack directory after a day |
| an old leader and its successor assemble the same parts | two objects of two names; only the applied proposal's is named | unique physical names (P3) |
| leader change during a batch or a commit | the proposal is refused by its fence, its own objects deleted | F14j; the client repeats under the same key |
| a publish attempt fails or is superseded after its batches | pending packs held, billed | the client's pack release at the attempt's end, or at the next attempt's start after a crash; expiry after a day for ids it never recorded |
| a publish races another | apply refuses the stale base | apply rule 1; the client re-reads `HEAD` (step 6) |
| a backup restore or accepted loss makes an older snapshot latest | the reference no longer covers the dirty set; a sparse generation's base packs may be gone | the token check of step 2, a re-key drops the reference; a donor fills absent pages before the re-key (Re-key of a generation with absent pages) |
| a batch repeated after its packs were published or expired | its receipt is in the consumed ring, or gone with its parts older than the floor | `409 consumed`; the client restarts the publish |
| a database larger than the capacity at the client's `L` | the publish fails `too_large` | Control bodies fit `L`; the tail grows, the database stays usable |
| shrink, regrow without images | segment lengths and zero pages change | size changes mark segments written and pages present |
| an owner reads a released pack | `404` with the token | fetch from the latest index |
| a bound reader reads a released pack | the read fails `stale`, action `reopen` | Reads |
| a response stalled past the grace | cut; the retry gets `404` | Reads |
| cold store or network down during a fetch | the statement fails `unavailable`, the binding stays live | `pageFetchMs`, retry by the application |
| cold store down during a publish | the attempt fails `outage`, backs off | today's backoff; the tail grows until the store returns |
| crash during a fill | pages written, bits unset | V2: fetched again with the same bytes |
| a fill during a reset's copy | the copy's map older than its db | map copied first, fills stopped by the reset |
| crash between db fsync and map rename | older map, pages after BASE replayed and marked | F2 ordering, materialize |
| crash after `204`, before the map's reference moves | older reference, larger dirty set | step 5 of Incremental publish |
| power loss reorders the db and the map | a bit set for unwritten bytes is impossible: the db is fsynced before the map | the map's write order |
| a salvage of a sparse generation whose packs are gone | an incomplete salvage | `plain: false`, `absent_pages` (D7) |
| corrupt pack bytes | crc32c or zstd checksum fails, the read is retried, then `IOERR_READ` | segment checks |
| history event during a fill | a read under the old token is refused, and the fill's HEAD decides: a history that inherits the fill's goes on under its token; any other is the binding's to decide (an owner's replicator re-keys or resets it, a reader resets `rewound`, or `stale` for a previous token it never held); a fill that gives up before a HEAD decided fails `unavailable` | [History](sqlite-vfs.md#history) |
| a fenced owner's snapshot thread publishes | `409` superseded | apply rules; only the new owner's snapshots are later |
| a commit naming more than 4,096 packs | `400`: the count is malformed | compaction keeps the count far below it |
| too many stored bytes in a commit, or too many pending packs or pending bytes | `413` naming the bound | compaction, sized against the bound |
| disk full during a fill | the fill fails, the read returns `IOERR_READ`, nothing marked | page map order |

## Test plan

Ursula CI and its deterministic simulation; no cloud staging slot.

- **ursula-stream** (unit and proptest in `state_machine/tests.rs`): batches and their keys, a repeat answered while all its packs are pending and `consumed` after one left, after all left, and after its key left the ring with its parts surviving, a delayed expiry with an old time that must not lower the floor, the refusal and `Retry-After` of fresh parts inside the floor's margin, including after a leader change to a leader whose clock is a minute behind the one that stamped the floor, expiry, publish with and without base, a stale base and a foreign pack refused, release by set difference with the grace, repeats queue only their own objects, `snapshot_bytes`, bounds, delete releasing visible and pending packs. A proptest over batches, publishes, expiries and deletes, with proposal times out of apply order and duplicates replayed late, checks P1, P2, P4 and P5 against a model of live packs and consumed keys. Negative control: a release without the grace fails P1 for a planned read. Fixtures in `crates/ursula-raft/src/fixtures` regenerated for epoch 8, every new variant sampled.
- **ursula** (HTTP): batch and commit answers in order (key, base, bounds, digest, the index trailer, manifests at `L`); assemblies fenced and deleting only their own objects (`upload_fence_tests.rs`), including two leaders assembling the same parts; pack reads `200`, `206`, `404` after release, `416`; the immutable route; `HEAD`; no cold store keeps packs inline.
- **ursula-runtime**: the pack path shape in the path parser, the sweep's name filter and its age decoder, the sweep of pack directories (visible and pending kept, orphans and a deleted stream's packs reclaimed after the grace); the S3 cold-path test (`s3_cold_path.rs`) exercises assembly and server-side copy on real S3.
- **DST** (`ursula-sim`, DST Nightly): a scenario of batches, packed publishes and pack reads under leader churn, partitions and restarts, with invariants P1 (every read of a pack in the visible set succeeds), P2, P3 (Invariant 13 extended to pack assemblies), P4 and P5 (late duplicate batches under leader churn). Negative controls: `Defence::UploadFence` off commits an assembly under a later leadership; a shared physical name lets a refused attempt delete a live pack.
- **VFS unit and proptest** (`clients/sqlite-vfs`): `USS4` and `UPM1` codecs with frozen vectors and every prefix and header bit flip refused; the materialization proptest extended with lazy builds, fills, shrinks, regrows, re-keys, copies and crashes, asserting that every page read equals the same page of a full build at the same position (V1, V2, V4); a dirty-set proptest asserting that a packed snapshot's image equals a full image at `k` across shrinks, rebases, re-keys, restores that make an older snapshot latest, and crashes before the reference moves (V3). Negative controls: fetching from a snapshot above the acknowledged offset, ignoring size changes in `last_written`, keeping the reference across a re-key, re-keying a sparse generation behind a restore to a snapshot below its base, or to a history with no snapshot, without a donor, copying the db before the map, restoring SQLite's magic in a sparse salvage.
- **Model server** (`clients/sqlite-vfs/src/model`): batches, pending packs, packed commits, pack reads, release and `404`, so the replicator world and every e2e suite run against it.
- **e2e** (`clients/sqlite-ursula/test`): a lazy open serves a query before the fill; a full fill equals a full build; an owner behind a released pack recovers; a reader behind one fails `stale` and its reopen works; `unavailable` during an outage then recovery; a salvage of a sparse generation; the crash matrix gains `fill_written`, `fill_synced`, `map_renamed`, `ref_moved`, `copy_map`; the parts job runs packed snapshots through the gateway with a 4 MiB limit and S3, and one suite with a 64 KiB limit.
- **Size bench** (a dispatched workflow on Ursula's runners with the CI S3): open time, first-query time, fetch latency and fill rate at 1, 4 and 10 GiB, incremental publish cost per changed page, and stored bytes under random and Pi-shaped writes. It reports and does not gate.

## Measurements before raising the promise

The cloud's promise rises toward 10 GB only on these, measured on the cell path once the cells run 0.12 (cloud runs, out of scope here), after the same measurements on Ursula's runners:

- **M1, open independent of size.** Time to the first query of a fresh open at 1, 4 and 10 GiB: within 20% of each other, and under 2 s on the cell path.
- **M2, fetch latency.** A page miss (one ranged pack read through the gateway): p50 and p99, against the bar of a tiered Volume's miss (cloud `measured-numbers.md`: p50 about 100 ms, p99 about 220 ms).
- **M3, incremental cost.** Upload bytes and publish time per snapshot against changed segments, flat across database sizes; write amplification under random single-page commits and Pi-shaped commits, to set the due rule's constants.
- **M4, storage.** Stored bytes over live compressed bytes at or below 2 plus one publish over 1,000 snapshots of random writes; the pack count near `2 · live / 8 MiB`.
- **M5, fill.** Full-fill time and throughput at 10 GiB, and the node's memory and the gateway's working set during concurrent fills, batches and commits.
- **M6, correctness under faults.** Zero mismatches between filled generations and full builds across the crash matrix and an outage, and DST Nightly green with the new scenario.
- **M7, cost.** Cold-store requests per open, per fill and per snapshot, priced, for the cloud's pricing review.

## Decisions

- **D1, read `USS3` in 0.12?** (a) No: databases move from 0.11 by export and import, one client format. (b) Yes: a whole-image build beside the packed one, for the `USS3` snapshots a restore of a 0.11 backup (backup format 5) brings into 0.12. In force: (b), since the cells move from 0.11 by backup and restore with their data (CLD-2137): the extension reads `USS3` and writes `USS4` only.
- **D2, how the cells get 10 GB** (founder). (a) The cells stay frozen on 0.11; packed snapshots ship in Ursula 0.12 and reach the cells at their next planned line move. (b) Lift the freeze for 0.12 once it is released and measured. (c) Backport into 0.11 behind a one-way cluster activation and an opt-in client, which the format policy allows only as "a narrowly scoped gate" and which needs dual encodings of the state machine before activation: about 12 more engineer-days and a one-way switch on customer cells. Decided (CLD-2137): the cells move to 0.12 with their data, by backup and restore (D1(b)) through a reviewed migration, and the 0.11 freeze stays until that migration passes in staging; D3 meanwhile.
- **D3, the promise on 0.11 meanwhile.** Run the large-database check at 512 MiB and 1 GiB and raise the promise to what passes (cold open about 35 s at 1 GiB by extrapolation). Recommendation: yes; it needs no code.
- **D4, constants.** 64 pages per segment, packs of about 8 MiB, `MAX_PACKED_SNAPSHOT_BYTES` 24 GiB (twice a 10 GiB promise plus slack), `MAX_PENDING_PACK_BYTES` equal to it, 4,096 packs, the due rule's 64 MiB tail (256 MiB where changes spread over a large database), a fill of 128 MiB/s. Recommendation: these, revised by M3 to M5.
- **D5, pending packs.** Needed for imports and first snapshots above 1 GiB, for full uploads after a re-key, and for commits whose dirty segments exceed 1 GiB; bounded like a whole snapshot, receipts only while their packs are pending, billed as snapshot bytes and expired after a day. Recommendation: in scope, as designed.
- **D6, where main develops.** Main moves to 0.12 with the first format PR, and 0.11 patches the cells take come from `release/0.11` from then on. Recommendation: yes, at PR 2 below; preparatory PRs without format changes may land on 0.11 main.
- **D7, sparse salvage.** (a) Fetch before salvaging, else an incomplete salvage (`plain: false`, `absent_pages`), a change of the salvage contract. (b) Pin a generation's base packs on the server while any sparse generation of it may exist, which the server cannot know. Recommendation: (a), with `fill: "background"` by default so most generations are complete.

## Rejected alternatives

- **Segments as stream frames** (a log-structured snapshot): reuses cold flush and retention, but sends every segment through Raft, which snapshots bypass on purpose (F16), and an unchanged old segment pins retention, so the client must clean the log forever.
- **Delta layers** (each snapshot holds only changed pages, reads merge layers): reads cost layers, compaction becomes mandatory and depends on read amplification, and the server cannot release anything without merging.
- **One object per page or per segment:** 2.6 million or 40,960 objects at 10 GiB, one request each; packs keep requests near the size divided by 8 MiB.
- **Keeping packs of any earlier snapshot:** needs reference counts across snapshots in state; keeping only the latest's makes release a set difference.
- **Part ids as physical pack names:** two leaders assembling the same parts would write one name, and a refused attempt's cleanup could delete the published pack.
- **A body that old clients read as `USS3`** (concatenated zstd frames): a 0.11 reader requires the first frame to declare the whole image and checks the whole body's BLAKE3, which no incremental publish can produce without reading every byte.
- **Zero pages as "absent":** a page written as zeros after the base would be fetched back to older bytes. The page map is explicit.
- **Pack sizes outside replicated state:** usage is computed from replicated state, so a pack set the state does not hold would bill only the index.
- **A per-snapshot new-bytes cap with a due rule to stay under it:** one legal commit can dirty more segments than any cap; pending packs remove the need.

## Implementation PRs and effort

One owner Codex review each; merged on green; released through Ursula's release flow. Engineer-days include tests and docs of the PR.

| # | PR | days |
| --- | --- | --- |
| 1 | `docs(spec)`: extensions Section 2.6, packed snapshots, pack batches, and the pack resources of Section 4 | 2 |
| 2 | `chore`: workspace to 0.12, `FORMAT_EPOCH` 8, backup format 8, `release/0.11` cut (D6) | 0.5 |
| 3 | `feat(ursula-stream)`: pack set, pending packs, `StagePacks`, `ExpirePendingPacks`, `PublishSnapshotPacked`, apply rules, usage, bounds, proptest, fixtures | 5 |
| 4 | `feat(ursula)`: pack batches and packed commit (assembly, unique names, fence, index), pack reads and immutable route, `HEAD`, inline without a cold store | 6 |
| 5 | `feat(ursula-runtime)`: pack path shape (parser, sweep filter, age decoder), sweep of pack directories, delete, server-side copy | 2.5 |
| 6 | `test(ursula-sim)`: packed scenario, invariants P1 to P5, negative controls | 3 |
| 7 | `feat(ursula-gateway)`: forward pack routes and headers, sizing | 1 |
| 8 | `feat(sqlite-vfs)`: `USS4` codec, `410` prefix parser, `UPM1` page map, frozen vectors | 2.5 |
| 9 | `feat(sqlite-vfs)`: model server batches, pending packs and packed snapshots | 3.5 |
| 10 | `feat(sqlite-vfs)`: lazy build, `xRead` fetch through the driver, `xFetch`, errors, reader `stale`, status | 5 |
| 11 | `feat(sqlite-vfs)`: page map durability with F2, size changes, materialize, copies, re-key with the donor, crash steps | 6 |
| 12 | `feat(sqlite-vfs)`: incremental publish, batches, compaction, due rule, reference checks | 5 |
| 13 | `feat(sqlite-vfs)`: background filler, rate limit, `404` fallback, sparse salvage and its completion | 3 |
| 14 | `test(sqlite-ursula)`: e2e suites, crash matrix, parts jobs with packs | 3 |
| 15 | `ci`: size bench workflow (M1 to M5 on Ursula's runners) | 2 |
| 16 | `docs`: architecture, user docs, upgrade notes | 2 |
| | total | 52 |

With review rounds (about a fifth), about 62 engineer-days. PRs 3 to 7 (server) and 8 to 13 (client) can run in two parallel lanes after PR 2, with PR 9 unblocking the client lane's tests early.
