// One start of release 0.11 in a 0.12 folder (README, Releases): an application rolled back for a
// moment, whose copy died with commits only its log held. The server refuses 0.11, after it applied
// those commits to the db file and left db-upm, the page map it does not know, as it was. The next
// start of this line must still hold them:
// - where the folder did not hold their pages before, so a read would take the snapshot's older ones
// - where it held every page, so the next snapshot would keep the older segments of the last one;
//   the database there has several packs, since a snapshot of a single one writes all of it again
// 0.11 is its last release, from npm.
import { execFileSync } from "node:child_process";
import { readdirSync } from "node:fs";
import { join } from "node:path";
import { afterEach, beforeAll, describe, expect, it } from "vitest";
import { Child, fromStream, freshDir, killChildren, stream } from "./kit.ts";

afterEach(killChildren);

const ROWS = "SELECT i, length(b) AS n, hex(substr(b, 1, 32)) AS head, hex(substr(b, -32)) AS tail FROM t";
/** `rows` rows of 3000 random bytes, each on a page of its own, into `table`. */
const fill = (table: string, rows: number): string => `WITH RECURSIVE n(v) AS (SELECT 1 UNION ALL SELECT v + 1 FROM n WHERE v < ${rows}) INSERT INTO ${table}(b) SELECT randomblob(3000) FROM n`;

interface Status {
	reset: unknown;
	snapshot: { offset: number | null; log_bytes: number };
	fill: { absent_pages: number };
}

async function until(c: Child, ready: (s: Status) => boolean): Promise<Status> {
	for (const deadline = Date.now() + 30_000; ; ) {
		const st = (await c.send({ status: true })).status as Status;
		if (ready(st)) return st;
		expect(Date.now(), JSON.stringify(st)).toBeLessThan(deadline);
		await new Promise((r) => setTimeout(r, 50));
	}
}

async function synced(c: Child): Promise<void> {
	expect((await c.send({ synced: 30_000 })).synced).toMatchObject({ synced: true });
}

describe("one start of release 0.11 in the folder", () => {
	let older = "";
	beforeAll(() => {
		const dest = freshDir();
		const arch = process.arch === "arm64" ? "arm64" : "x64";
		const platform = process.platform === "darwin" ? `darwin-${arch}` : `linux-${arch}-gnu`;
		execFileSync("npm", ["pack", `@tonbo/sqlite-ursula-${platform}@0.11.11`, "--pack-destination", dest]);
		const tarball = readdirSync(dest).find((n) => n.endsWith(".tgz"));
		expect(tarball).toBeDefined();
		execFileSync("tar", ["-xzf", join(dest, tarball as string), "-C", dest]);
		const library = readdirSync(join(dest, "package")).find((n) => n.startsWith("libsqlite_ursula_vfs."));
		expect(library).toBeDefined();
		older = join(dest, "package", library as string);
	});

	for (const held of [false, true]) {
		it(`loses no commit of a folder that held ${held ? "every page" : "few of the pages"}`, async () => {
			// The rows of the commit that only the log holds.
			const lost = held ? `${ROWS} WHERE i % 100 = 0 ORDER BY i` : `${ROWS} ORDER BY i`;
			const s = stream(`rolled-back-${held ? "held" : "absent"}`);
			const snapshots = { URSULA_VFS_SNAPSHOT_DUE_BYTES: "1" };
			const first = new Child(s.url, freshDir(), snapshots);
			await first.opened();
			await first.exec("CREATE TABLE t(i INTEGER PRIMARY KEY, b BLOB); CREATE TABLE gone(b BLOB)");
			if (held) for (let i = 0; i < 8; i++) await first.exec(fill("t", 1000));
			// Dropped, the pages of `gone` are free, and SQLite writes a free page without reading it:
			// a commit reaches pages the folder never held.
			else await first.exec(`${fill("gone", 1200)}; DROP TABLE gone`);
			await synced(first);
			await until(first, (st) => st.snapshot.offset !== null && st.snapshot.log_bytes === 0);
			await first.stop();

			const dir = freshDir();
			const doomed = new Child(s.url, dir, {}, "core-child.mjs", [JSON.stringify({ fill: held ? "background" : "lazy" })]);
			await doomed.opened();
			if (held) {
				await until(doomed, (st) => st.fill.absent_pages === 0);
				// Checkpointed, so the file db-upm says it as well.
				await doomed.exec("CREATE TABLE here(x)");
				await doomed.exec("PRAGMA wal_checkpoint(TRUNCATE)");
			}
			await doomed.exec("PRAGMA wal_autocheckpoint=0");
			await doomed.exec(held ? "UPDATE t SET b = randomblob(3000) WHERE i % 100 = 0" : fill("t", 600));
			await synced(doomed);
			const st = await until(doomed, () => true);
			expect(st.fill.absent_pages > 0, JSON.stringify(st)).toBe(!held);
			const rows = await doomed.rows(lost);
			expect(rows).toHaveLength(held ? 80 : 600);
			await doomed.stop("SIGKILL");

			const rolledBack = new Child(s.url, dir, {}, "core-child.mjs", [], older);
			const refused = await rolledBack.first();
			expect(refused.ok, JSON.stringify(refused)).toBe(false);
			expect(String(refused.error)).toContain("protocol_mismatch");
			await rolledBack.exit;

			const again = new Child(s.url, dir, snapshots);
			await again.opened();
			expect(await again.rows(lost)).toEqual(rows);
			expect(await again.rows("PRAGMA integrity_check")).toEqual([{ integrity_check: "ok" }]);
			// A snapshot of this folder, and a new folder built from it.
			const before = (await until(again, () => true)).snapshot.offset ?? 0;
			await again.exec("CREATE TABLE after(x)");
			await synced(again);
			const published = await until(again, (st) => (st.snapshot.offset ?? 0) > before && st.snapshot.log_bytes === 0);
			expect(published.reset).toBeNull();
			await again.stop();
			expect(await fromStream(s.url, lost)).toEqual(rows);
			expect(await fromStream(s.url, "PRAGMA integrity_check")).toEqual([{ integrity_check: "ok" }]);
		});
	}
});
