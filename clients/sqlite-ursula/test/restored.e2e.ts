// A database restored from a 0.11 backup, against the model server only (its `/__model/uss3` writes
// such a stream): the stream holds 0.11's one-body `USS3` snapshot, which a 0.12 open installs whole,
// with no packed reference. The owner replaces it with a packed snapshot at its first bind, so fresh
// opens stop downloading the database whole:
// - An owner's first bind, with no commit of its own, publishes a packed snapshot above the restored
//   one, and a fresh reader then builds from it, with the same rows.
// - Reopening that owner, warm or in a fresh cache, publishes nothing more.
// - A warm cache with no packed reference (built whole, its publish never confirmed: the process was
//   killed while the model held it) publishes one at its reopen.
// - A stream with no snapshot gets none at an owner's reopen: it waits for its threshold.
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { afterEach, describe, expect, it } from "vitest";
import { Child, directUrl, frames, freshDir, head, killChildren, onModel, report, stream } from "./kit.ts";

afterEach(killChildren);

const READ_ONLY = JSON.stringify({ read_only: true });
const ROWS_SQL = "SELECT i, length(b) AS n, hex(substr(b, 1, 64)) AS head, hex(substr(b, -64)) AS tail FROM t ORDER BY i";
/** How long a test watches for a snapshot that must not come. */
const QUIET_MS = 3_000;

interface Status {
	attach: { local: string; snapshot_offset: number | null };
	commits: { logged: number; acknowledged: number };
	snapshot: { offset: number | null; error: string | null; failures: number; due_bytes: number };
}

/** A plain WAL database of `rows` rows of 64 KiB of random bytes, in 4096-byte pages: its image and rows. */
function plainImage(rows: number): { image: Uint8Array; rows: unknown[] } {
	const file = join(freshDir(), "restored.db");
	const db = new DatabaseSync(file);
	db.exec("PRAGMA page_size = 4096; PRAGMA journal_mode = WAL; CREATE TABLE t(i INTEGER PRIMARY KEY, b BLOB)");
	const values = Array.from({ length: rows }, (_, k) => `(${k + 1}, randomblob(65536))`).join(", ");
	db.exec(`INSERT INTO t VALUES ${values}`);
	const read = db
		.prepare(ROWS_SQL)
		.all()
		.map((row) => ({ ...row }));
	// The last connection's close checkpoints the WAL into the file and removes it.
	db.close();
	return { image: new Uint8Array(readFileSync(file)), rows: read };
}

/** A stream as a restore from a 0.11 backup leaves it: its `USS3` snapshot's offset, and the rows it holds. */
async function restored(label: string): Promise<{ url: string; path: string; restoredAt: number; rows: unknown[] }> {
	const s = stream(label);
	const { image, rows } = plainImage(8);
	const r = await fetch(`${directUrl()}/__model/uss3?path=${s.path}`, { method: "POST", body: image });
	const text = await r.text();
	expect(r.status, text).toBe(200);
	return { ...s, restoredAt: Number(text), rows };
}

/** A model control route's answer body, which must be a success. */
async function control(method: "GET" | "POST", route: string): Promise<string> {
	const r = await fetch(`${directUrl()}/__model/${route}`, { method });
	expect(r.ok, `${method} ${route}: ${r.status}`).toBe(true);
	return r.text();
}

async function status(child: Child): Promise<Status> {
	return (await child.send({ status: true })).status as Status;
}

/** The magic of the latest snapshot of the stream at `path`, which must be at `offset`. */
async function magic(path: string, offset: number): Promise<string> {
	// The path names the offset as HEAD writes it, zero-padded.
	const latest = (await fetch(`${directUrl()}${path}`, { method: "HEAD" })).headers.get("stream-snapshot-offset");
	expect(Number(latest)).toBe(offset);
	const r = await fetch(`${directUrl()}${path}/snapshot/${latest}`, { headers: { range: "bytes=0-3" } });
	const body = new Uint8Array(await r.arrayBuffer());
	expect(r.status).toBe(206);
	return new TextDecoder().decode(body);
}

/** The latest snapshot of the stream at `path`, once it is above `above`, within 30 s. */
async function snapshotAbove(path: string, above: number): Promise<number> {
	const deadline = Date.now() + 30_000;
	for (;;) {
		const { snapshot } = await head(path);
		if (snapshot !== null && snapshot > above) return snapshot;
		if (Date.now() > deadline) throw new Error(`no snapshot above ${above}: the latest is ${snapshot}`);
		await new Promise((r) => setTimeout(r, 50));
	}
}

const quiet = (): Promise<void> => new Promise((r) => setTimeout(r, QUIET_MS));

describe.skipIf(!onModel())("a database restored from a 0.11 backup", () => {
	it("publishes a packed snapshot at the owner's first bind, with no commit of its own, and a fresh reader builds from it", async () => {
		const s = await restored("first-bind");
		const owner = new Child(s.url, freshDir());
		await owner.opened();
		expect((await status(owner)).attach).toEqual({ local: "built", snapshot_offset: s.restoredAt });
		const packed = await snapshotAbove(s.path, s.restoredAt);
		expect(await magic(s.path, packed)).toBe("USS4");
		// 0.11's claim and commit, then the owner's claim: no commit of the owner's.
		expect(await frames(s.path)).toEqual({ claims: 2, commits: 1 });
		const st = await status(owner);
		expect(st.snapshot).toMatchObject({ offset: packed, error: null, failures: 0 });
		report(`restored owner: packed snapshot at ${packed} over the USS3 at ${s.restoredAt}, logged ${st.commits.logged}, acknowledged ${st.commits.acknowledged}`);
		expect(await owner.rows(ROWS_SQL)).toEqual(s.rows);

		const reader = new Child(s.url, freshDir(), {}, "core-child.mjs", [READ_ONLY]);
		await reader.opened();
		expect((await status(reader)).attach).toMatchObject({ snapshot_offset: packed });
		expect(await reader.rows(ROWS_SQL)).toEqual(s.rows);
		await reader.stop();
		await owner.stop();
	});

	it("publishes nothing more when its owner reopens, warm or in a fresh cache", async () => {
		const s = await restored("reopen");
		const dir = freshDir();
		const owner = new Child(s.url, dir);
		await owner.opened();
		const packed = await snapshotAbove(s.path, s.restoredAt);
		expect((await status(owner)).snapshot.offset).toBe(packed);
		await owner.stop();

		for (const [how, at] of [
			["warm", dir],
			["fresh", freshDir()],
		] as const) {
			const again = new Child(s.url, at);
			await again.opened();
			await quiet();
			const st = await status(again);
			expect(st.snapshot, how).toMatchObject({ offset: null, error: null });
			expect((await head(s.path)).snapshot, how).toBe(packed);
			await again.stop();
		}
	});

	it("publishes a packed snapshot at the reopen of a warm cache whose publish never confirmed", async () => {
		const s = await restored("warm-unconfirmed");
		const dir = freshDir();
		await control("POST", "hold");
		try {
			const first = new Child(s.url, dir);
			await first.opened();
			const deadline = Date.now() + 30_000;
			while (Number(await control("GET", "held")) < 1) {
				if (Date.now() > deadline) throw new Error("the first owner's publish never came");
				await new Promise((r) => setTimeout(r, 50));
			}
			// Killed before the publish's answer, the cache keeps no packed reference.
			await first.stop("SIGKILL");
		} finally {
			await control("POST", "release");
		}
		while (Number(await control("GET", "held")) > 0) await new Promise((r) => setTimeout(r, 50));
		// The held publish applies once released, or not at all.
		const before = (await head(s.path)).snapshot ?? s.restoredAt;

		const again = new Child(s.url, dir);
		await again.opened();
		expect((await status(again)).attach.local).toBe("resumed");
		const packed = await snapshotAbove(s.path, before);
		expect(await magic(s.path, packed)).toBe("USS4");
		expect((await status(again)).snapshot).toMatchObject({ offset: packed, error: null });
		expect(await again.rows(ROWS_SQL)).toEqual(s.rows);
		await again.stop();
	});

	it("publishes no snapshot at an owner's reopen of a stream with none", async () => {
		const s = stream("no-snapshot");
		const dir = freshDir();
		const owner = new Child(s.url, dir);
		await owner.opened();
		await owner.exec("CREATE TABLE t(x); INSERT INTO t VALUES (1)");
		expect((await owner.send({ synced: 10_000 })).synced).toMatchObject({ synced: true });
		await owner.stop();

		const again = new Child(s.url, dir);
		await again.opened();
		await quiet();
		const st = await status(again);
		expect(st.snapshot).toMatchObject({ offset: null, error: null });
		expect(st.snapshot.due_bytes).toBeGreaterThan(0);
		expect((await head(s.path)).snapshot).toBeNull();
		await again.stop();
	});
});
