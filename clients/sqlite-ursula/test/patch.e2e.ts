// A folder passes between this release and an earlier patch of its line, in both directions: the
// release that opens it next keeps every commit. The copy dies while the rest of a large database
// still arrives. Its last checkpoint recorded the pages that had arrived by then, several segments
// of them, and the next release reads those from the folder; commits after it may be in the log only.
// On the first release of a line there is no earlier patch. Exercise crash recovery with the
// current build then. Later patches exchange the folder with the line's first release from npm.
import { readFileSync } from "node:fs";
import { afterEach, beforeAll, describe, expect, it } from "vitest";
import { Child, ext, fromStream, freshDir, killChildren, released, stream } from "./kit.ts";

afterEach(killChildren);

const { version } = JSON.parse(readFileSync(new URL("../package.json", import.meta.url), "utf8")) as { version: string };
const baseline = version.replace(/\.\d+$/, ".0");
const firstRelease = version === baseline;
const SLOW = JSON.stringify({ fill_bytes_per_second: 2 << 20 });
const ROWS = "SELECT i, length(b) AS n, hex(substr(b, 1, 32)) AS head, hex(substr(b, -32)) AS tail FROM t ORDER BY i";
const CHECK = "PRAGMA integrity_check";
/** Six segments of 64 pages: more than the first requests bring, which ask for one segment each. */
const ARRIVED = 6 * 64;

const absent = async (c: Child): Promise<number> => ((await c.send({ status: true })).status as { fill: { absent_pages: number } }).fill.absent_pages;

describe("recovery of a partially filled folder", () => {
	let earlier = "";
	beforeAll(() => {
		earlier = firstRelease ? ext() : released(baseline);
	});

	const cases = firstRelease
		? [[false, "reopens with this build after a crash"]] as const
		: [[false, `opens with this release after ${baseline}`], [true, `opens with ${baseline} after this release`]] as const;
	for (const [back, title] of cases) {
		it(title, async () => {
			const [before, after] = back ? [ext(), earlier] : [earlier, ext()];
			const s = stream(`patch-${back ? "back" : "forward"}`);
			const seed = new Child(s.url, freshDir(), { URSULA_VFS_SNAPSHOT_DUE_BYTES: "1" });
			await seed.opened();
			await seed.exec("CREATE TABLE t(i INTEGER PRIMARY KEY, b BLOB)");
			for (let i = 0; i < 8; i++) {
				await seed.exec("WITH RECURSIVE n(v) AS (SELECT 1 UNION ALL SELECT v + 1 FROM n WHERE v < 1000) INSERT INTO t(b) SELECT randomblob(3000) FROM n");
			}
			expect((await seed.send({ synced: 30_000 })).synced).toMatchObject({ synced: true });
			for (const deadline = Date.now() + 30_000; ; ) {
				const { snapshot } = (await seed.send({ status: true })).status as { snapshot: { offset: number | null; log_bytes: number } };
				if (snapshot.offset !== null && snapshot.log_bytes === 0) break;
				expect(Date.now(), JSON.stringify(snapshot)).toBeLessThan(deadline);
				await new Promise((r) => setTimeout(r, 50));
			}
			const seeded = await seed.rows(ROWS);
			await seed.stop();

			const dir = freshDir();
			const doomed = new Child(s.url, dir, {}, "core-child.mjs", [SLOW], before);
			await doomed.opened();
			const first = await absent(doomed);
			expect(first).toBeGreaterThan(0);
			for (const deadline = Date.now() + 30_000; (await absent(doomed)) > first - ARRIVED; ) {
				expect(Date.now()).toBeLessThan(deadline);
				await new Promise((r) => setTimeout(r, 20));
			}
			// What arrived is in memory until a checkpoint writes the page map, db-upm.
			await doomed.exec("CREATE TABLE here(x)");
			expect(await doomed.rows("PRAGMA wal_checkpoint(TRUNCATE)")).toMatchObject([{ busy: 0 }]);
			await doomed.exec("UPDATE t SET b = randomblob(3000) WHERE i IN (5, 4000, 7995)");
			await doomed.exec("INSERT INTO t(b) VALUES (randomblob(3000))");
			const written = await doomed.rows(ROWS.replace("ORDER", "WHERE i IN (5, 4000, 7995, 8001) ORDER"));
			expect(written).toHaveLength(4);
			expect(await absent(doomed)).toBeGreaterThan(0);
			await doomed.stop("SIGKILL");

			const changed = new Map(written.map((row) => [(row as { i: number }).i, row]));
			const wanted = [...seeded.map((row) => changed.get((row as { i: number }).i) ?? row), changed.get(8001)];
			const again = new Child(s.url, dir, {}, "core-child.mjs", [JSON.stringify({ fill: "lazy" })], after);
			await again.opened();
			// It took the folder over with those pages, instead of building a new one.
			expect(await absent(again)).toBeLessThanOrEqual(first - ARRIVED);
			expect(await again.rows(ROWS)).toEqual(wanted);
			expect(await again.rows(CHECK)).toEqual([{ integrity_check: "ok" }]);
			await again.exec("CREATE TABLE after(x)");
			expect((await again.send({ synced: 30_000 })).synced).toMatchObject({ synced: true });
			await again.stop();
			expect(await fromStream(s.url, ROWS)).toEqual(wanted);
			expect(await fromStream(s.url, CHECK)).toEqual([{ integrity_check: "ok" }]);
		});
	}
});
