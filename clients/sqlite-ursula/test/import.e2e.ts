// `ursula_import` (clients/sqlite-vfs/src/import.rs): a plain SQLite file becomes the first snapshot
// of a new stream. Against the e2e server (test/stack.ts), with a cold store (the model's set for
// the test, the real server's in memory):
// - A plain database of a few MiB, written by `VACUUM INTO`, imported under a 64 KiB request limit
//   (so its snapshot goes up in parts), opens in a fresh cache root with the same rows, an
//   integrity check that passes, the snapshot as where it was built from, and an epoch above the
//   import's. A commit then reaches `synced()`. A server without a cold store (no
//   `Ursula-Max-Snapshot-Bytes`) gets a small file that fits one request instead.
// - Model only: the model holds the import's publish (`/__model/hold`) until the test releases it,
//   and an owner's and a reader's open in that window, after the claim, refuse `stream_state` and
//   build nothing. Once the import is done, a fresh open works.
// - A second import into that stream fails with `stream_state` and changes nothing.
// - On every server, with or without a cold store: after an import, an owner's updates publish two
//   packed snapshots in turn, and a fresh open from the second alone reads every update.
// - A file with 8192-byte pages, or with a `-wal` beside it, is refused before anything is sent:
//   the stream is never created.
import { existsSync, readdirSync } from "node:fs";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { afterEach, describe, expect, it } from "vitest";
import { Child, directUrl, freshDir, killChildren, onModel, stream } from "./kit.ts";

afterEach(killChildren);

const ROWS_SQL = "SELECT i, length(b) AS n, hex(substr(b, 1, 64)) AS head, hex(substr(b, -64)) AS tail FROM t ORDER BY i";

/** A plain database at `<dir>/<name>`, written by `VACUUM INTO` from one of `rows` rows of 64 KiB of random bytes, in pages of `pageSize`. */
function plainDb(dir: string, name: string, rows: number, pageSize = 4096): string {
	const source = new DatabaseSync(join(dir, `${name}.source`));
	source.exec(`PRAGMA page_size = ${pageSize}; CREATE TABLE t(i INTEGER PRIMARY KEY, b BLOB)`);
	const values = Array.from({ length: rows }, (_, k) => `(${k + 1}, randomblob(65536))`).join(", ");
	source.exec(`INSERT INTO t VALUES ${values}`);
	const file = join(dir, name);
	source.prepare("VACUUM INTO ?").run(file);
	source.close();
	return file;
}

function rowsOf(file: string): unknown[] {
	const db = new DatabaseSync(file, { readOnly: true });
	try {
		return db
			.prepare(ROWS_SQL)
			.all()
			.map((row) => ({ ...row }));
	} finally {
		db.close();
	}
}

interface Imported {
	offset: number;
	digest: string;
	pages: number;
	bytes: number;
}

/** Runs `ursula_import` of `file` into `url` in a process of its own, with `env`. */
async function runImport(url: string, file: string, env: NodeJS.ProcessEnv = {}): Promise<Record<string, unknown>> {
	const c = new Child(url, file, env, "import-child.mjs");
	const reply = await c.first();
	await c.stop();
	return reply;
}

/** The kind of a failed import's error: `ursula_import: <kind>: ...`. */
function kindOf(reply: Record<string, unknown>): string | undefined {
	expect(reply.ok, JSON.stringify(reply)).toBe(false);
	return /ursula_import: ([a-z_]+): /.exec(String(reply.error))?.[1];
}

/** The stream's HEAD: its status, tail and snapshot. */
async function head(path: string): Promise<{ status: number; tail: string | null; snapshot: string | null }> {
	const r = await fetch(`${directUrl()}${path}`, { method: "HEAD" });
	return { status: r.status, tail: r.headers.get("stream-next-offset"), snapshot: r.headers.get("stream-snapshot-offset") };
}

/** Whether the server takes snapshots in parts: a stream's HEAD advertises `Ursula-Max-Snapshot-Bytes` (1 GiB with a cold store, 32 MiB inline without one). */
async function takesParts(): Promise<boolean> {
	const probe = stream("import-probe");
	const created = await fetch(`${directUrl()}${probe.path}`, { method: "PUT", headers: { "content-type": "application/octet-stream" } });
	expect(created.status).toBeLessThan(300);
	const r = await fetch(`${directUrl()}${probe.path}`, { method: "HEAD" });
	return r.headers.get("ursula-max-snapshot-bytes") !== null;
}

/** Waits until `c` has published a snapshot other than the one at `after` and none is due. */
async function snapshotAfter(c: Child, after: number): Promise<number> {
	const deadline = Date.now() + 60_000;
	for (;;) {
		const { snapshot } = (await c.send({ status: true })).status as { snapshot: { offset: number | null; log_bytes: number; due_bytes: number; error: string | null } };
		if (snapshot.offset !== null && snapshot.offset !== after && snapshot.log_bytes <= snapshot.due_bytes) return snapshot.offset;
		expect(Date.now(), JSON.stringify(snapshot)).toBeLessThan(deadline);
		await new Promise((r) => setTimeout(r, 50));
	}
}

/** Whether the cache root `dir` holds a published generation of any stream. */
function built(dir: string): boolean {
	return readdirSync(dir, { withFileTypes: true })
		.filter((e) => e.isDirectory())
		.some((root) => readdirSync(join(dir, root.name)).some((name) => name.startsWith("gen-") && !name.endsWith(".tmp")));
}

const READ_ONLY = JSON.stringify({ read_only: true });

/** A model control route's answer body, which must be a success. */
async function control(method: "GET" | "POST", route: string): Promise<string> {
	const r = await fetch(`${directUrl()}/__model/${route}`, { method });
	expect(r.ok, `${method} ${route}: ${r.status}`).toBe(true);
	return r.text();
}

/** On the model, a cold store for the test's run (`fn`): snapshots in parts. */
async function withColdStore<T>(fn: () => Promise<T>): Promise<T> {
	if (!onModel()) return fn();
	const set = async (cold: "cold" | "none"): Promise<void> => {
		const r = await fetch(`${directUrl()}/__model/limits?max_request_bytes=${32 << 20}&max_snapshot_bytes=${cold}`, { method: "PUT" });
		expect(r.status).toBe(204);
	};
	await set("cold");
	try {
		return await fn();
	} finally {
		await set("none");
	}
}

describe("ursula_import", () => {
	it("imports a plain database as the first snapshot of a new stream, in parts under a 64 KiB limit", async () => {
		await withColdStore(async () => {
			const parts = await takesParts();
			const s = stream("import");
			const file = plainDb(freshDir(), "plain.db", parts ? 48 : 3);
			const expected = rowsOf(file);
			expect((await head(s.path)).status).toBe(404);
			const reply = await runImport(s.url, file, parts ? { URSULA_VFS_MAX_REQUEST_BYTES: "65536" } : {});
			expect(reply.ok, JSON.stringify(reply)).toBe(true);
			const imported = reply.imported as Imported;
			expect(imported.offset).toBeGreaterThan(0);
			// Above the request limit: only parts could carry it.
			if (parts) expect(imported.bytes).toBeGreaterThan(65536);
			expect(await head(s.path)).toEqual({ status: 200, tail: expect.any(String), snapshot: expect.any(String) });
			expect(rowsOf(file), "the source is unchanged").toEqual(expected);

			const owner = new Child(s.url, freshDir());
			await owner.opened();
			expect(await owner.rows(ROWS_SQL)).toEqual(expected);
			expect(await owner.rows("PRAGMA integrity_check")).toEqual([{ integrity_check: "ok" }]);
			expect((await owner.send({ synced: 60_000 })).synced).toMatchObject({ synced: true });
			const status = (await owner.send({ status: true })).status as { epoch: number | null; attach: { snapshot_offset: number | null } };
			expect(status.attach.snapshot_offset).toBe(imported.offset);
			expect(status.epoch).toBeGreaterThanOrEqual(2);
			await owner.exec("INSERT INTO t VALUES (1000, x'01')");
			expect((await owner.send({ synced: 60_000 })).synced).toMatchObject({ synced: true });
			await owner.stop();

			const settled = await head(s.path);
			const again = await runImport(s.url, file);
			expect(kindOf(again)).toBe("stream_state");
			expect(await head(s.path)).toEqual(settled);
		});
	});

	// Incremental packed snapshots (clients/sqlite-vfs/src/snapshotter/packed.rs) after an import,
	// on every server, with or without a cold store. The owner's updates rewrite existing pages
	// through SQLite and publish two snapshots in turn. A fresh open from the second, with no log
	// after it, reads every update: a publisher that reused an earlier snapshot's segments for pages
	// written since reads back the old rows.
	it("publishes the updates of an imported database in two snapshots that a fresh open reads", async () => {
		const s = stream("import-packed");
		const file = plainDb(freshDir(), "plain.db", 3);
		const reply = await runImport(s.url, file);
		expect(reply.ok, JSON.stringify(reply)).toBe(true);
		const owner = new Child(s.url, freshDir(), { URSULA_VFS_SNAPSHOT_DUE_BYTES: "100000" });
		await owner.opened();
		let published = (reply.imported as Imported).offset;
		for (let round = 1; round <= 2; round++) {
			await owner.exec(`UPDATE t SET b = randomblob(65536) WHERE i <= ${round + 1}`);
			expect((await owner.send({ synced: 60_000 })).synced).toMatchObject({ synced: true });
			published = await snapshotAfter(owner, published);
		}
		const expected = await owner.rows(ROWS_SQL);
		await owner.stop();
		expect(Number((await head(s.path)).snapshot), "the second snapshot is the latest").toBe(published);
		const fresh = new Child(s.url, freshDir());
		await fresh.opened();
		expect(await fresh.rows(ROWS_SQL)).toEqual(expected);
		expect(await fresh.rows("PRAGMA integrity_check")).toEqual([{ integrity_check: "ok" }]);
		await fresh.stop();
	});

	it.runIf(onModel())("refuses an owner's and a reader's open between the claim and the publish", async () => {
		const s = stream("import-window");
		const file = plainDb(freshDir(), "plain.db", 3);
		// The window stays open until the release: the model holds the import's publish (a snapshot
		// PUT) before it sees it, after the claim.
		await control("POST", "hold");
		let imp: Child | undefined;
		try {
			imp = new Child(s.url, file, {}, "import-child.mjs");
			for (let i = 0; (await control("GET", "held")) !== "1"; i++) {
				if (i > 6_000) throw new Error("the import's publish never came");
				await new Promise((r) => setTimeout(r, 10));
			}
			const window = await head(s.path);
			expect(window.status).toBe(200);
			expect(BigInt(window.tail ?? "0"), "the claim landed").toBeGreaterThan(0n);
			expect(window.snapshot, "nothing published").toBeNull();
			for (const options of [READ_ONLY, "{}"]) {
				const dir = freshDir();
				const c = new Child(s.url, dir, {}, "core-child.mjs", [options]);
				const reply = await c.first();
				await c.stop();
				expect(reply.ok, JSON.stringify(reply)).toBe(false);
				expect(String(reply.error)).toMatch(/^Error: ursula_open: stream_state: the stream up to \d+ is the claim of an import/);
				expect(built(dir), "nothing built").toBe(false);
			}
		} finally {
			await control("POST", "release");
		}
		const reply = await imp.first();
		await imp.stop();
		expect(reply.ok, JSON.stringify(reply)).toBe(true);

		const fresh = new Child(s.url, freshDir());
		await fresh.opened();
		expect(await fresh.rows("SELECT count(*) AS n FROM t")).toEqual([{ n: 3 }]);
		expect(await fresh.rows("PRAGMA integrity_check")).toEqual([{ integrity_check: "ok" }]);
		await fresh.stop();
	}, 120_000);

	it("refuses a file with 8192-byte pages before anything is sent", async () => {
		const s = stream("import-8k");
		const file = plainDb(freshDir(), "big-pages.db", 2, 8192);
		expect(kindOf(await runImport(s.url, file))).toBe("invalid_argument");
		expect((await head(s.path)).status).toBe(404);
	});

	it("refuses a file with a -wal beside it before anything is sent", async () => {
		const s = stream("import-wal");
		const file = join(freshDir(), "live.db");
		const live = new DatabaseSync(file);
		try {
			live.exec("PRAGMA journal_mode = WAL; CREATE TABLE t(x); INSERT INTO t VALUES (1)");
			expect(existsSync(`${file}-wal`)).toBe(true);
			const reply = await runImport(s.url, file);
			expect(kindOf(reply)).toBe("invalid_argument");
			expect(String(reply.error)).toContain("-wal");
		} finally {
			live.close();
		}
		expect((await head(s.path)).status).toBe(404);
	});
});
