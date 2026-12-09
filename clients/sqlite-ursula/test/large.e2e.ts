// The large-database measurement (runs only with LARGE_SIZES set, against a real Ursula with a cold
// store; .github/workflows/sqlite-vfs-large.yml dispatches it): for each size in LARGE_SIZES, MiB of
// compressed snapshot, test/large-child.mjs generates a database whose snapshot is about that size,
// imports it into a stream of its own, opens it cold in an empty cache root, opens it as the owner
// and measures commits until the extension's own rule makes a snapshot due and it is published,
// and opens it cold again. It reports each size's numbers in the job summary and, with LARGE_OUT,
// one JSON line per size there. It asserts only that each step completes and that every open sees
// every row: the numbers are the result.
import { appendFileSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { Child, directUrl, freshDir, killChildren, onModel, report, stream } from "./kit.ts";

const sizes = (process.env.LARGE_SIZES ?? "").split(/\s+/).filter((s) => s.length > 0).map(Number);
const LIMIT_MS = 60 * 60_000;

afterEach(killChildren);

type Events = (name: string) => Record<string, unknown>;

/** Runs test/large-child.mjs with `args` until it is done, and returns its events by name. */
async function run(url: string, dir: string, args: string[]): Promise<Events> {
	const child = new Child(url, dir, {}, "large-child.mjs", args);
	const events: Record<string, Record<string, unknown>> = {};
	for (;;) {
		const line = await child.line(LIMIT_MS);
		if (line === undefined) throw new Error(`${args[0]}: the child exited before done`);
		if (line.event === "error") throw new Error(`${args[0]}: ${String(line.error)}`);
		events[String(line.event)] = line;
		if (line.event === "done") break;
	}
	await child.exit;
	return (name) => {
		const event = events[name];
		if (event === undefined) throw new Error(`${args[0]}: no ${name} event`);
		return event;
	};
}

/** The latest snapshot's offset and body length, from a HEAD and a one-byte ranged read. */
async function snapshot(path: string): Promise<{ offset: number; bytes: number }> {
	const head = await fetch(`${directUrl()}${path}`, { method: "HEAD" });
	const offset = head.headers.get("stream-snapshot-offset");
	if (offset === null) throw new Error("no snapshot");
	const r = await fetch(`${directUrl()}${path}/snapshot/${offset}`, { headers: { range: "bytes=0-0" } });
	await r.arrayBuffer();
	expect(r.status).toBe(206);
	return { offset: Number(offset), bytes: Number((r.headers.get("content-range") ?? "").split("/")[1]) };
}

const mib = (bytes: number): string => `${(bytes / (1 << 20)).toFixed(0)} MiB`;
const p = (s: unknown): string => {
	const { p50, p99 } = s as { p50: number; p99: number };
	return `${p50} / ${p99}`;
};

describe.runIf(sizes.length > 0 && !onModel())("a large database on a real Ursula (LARGE_SIZES)", () => {
	for (const size of sizes) {
		it(
			`${size} MiB of snapshot: import, cold open, commits, snapshot publish, cold open`,
			async () => {
				const s = stream(`large-${size}`);
				const work = mkdtempSync(join(tmpdir(), "sqlite-ursula-large-"));
				const file = join(work, "source.db");
				try {
					const generated = (await run(s.url, work, ["generate", file, String(size * (1 << 20))]))("generated");
					const imported = (await run(s.url, work, ["import", file]))("imported");
					rmSync(file, { force: true });
					const first = await snapshot(s.path);
					const coldDir = freshDir();
					const cold1 = (await run(s.url, coldDir, ["cold"]))("opened");
					rmSync(coldDir, { recursive: true, force: true });
					expect(cold1.rows).toBe(generated.rows);
					const ownerDir = freshDir();
					const ownerEvents = await run(s.url, ownerDir, ["owner"]);
					const owner = { opened: ownerEvents("opened"), small: ownerEvents("small"), due: ownerEvents("due"), published: ownerEvents("published") };
					rmSync(ownerDir, { recursive: true, force: true });
					expect(owner.opened.rows).toBe(generated.rows);
					const second = await snapshot(s.path);
					expect(second.offset).toBeGreaterThan(first.offset);
					const coldDir2 = freshDir();
					const cold2 = (await run(s.url, coldDir2, ["cold"]))("opened");
					rmSync(coldDir2, { recursive: true, force: true });
					expect(cold2.rows).toBe(generated.rows);
					const result = { size_mib: size, generated, imported, first, cold1, owner, second, cold2 };
					if (process.env.LARGE_OUT) appendFileSync(process.env.LARGE_OUT, `${JSON.stringify(result)}\n`);
					report(
						[
							`### ${size} MiB`,
							"",
							"| measure | value |",
							"| --- | --- |",
							`| snapshot after import / after churn | ${mib(first.bytes)} / ${mib(second.bytes)} |`,
							`| database file | ${mib(Number(generated.db_bytes))} (${generated.rows} rows) |`,
							`| import (first snapshot published) | ${imported.ms} ms |`,
							`| cold open in an empty root, after import | ${cold1.ms} ms |`,
							`| owner open in an empty root | ${owner.opened.ms} ms |`,
							`| small commit, local p50 / p99 | ${p(owner.small.local)} ms |`,
							`| small commit + synced(), p50 / p99 | ${p(owner.small.synced)} ms |`,
							`| 3.5 MiB churn commit + synced(), p50 / p99 (${(owner.due.synced as { n: number }).n} until due) | ${p(owner.due.synced)} ms |`,
							`| snapshot publish, due to offset moved | ${owner.published.ms} ms |`,
							`| small commit + synced() during publish, p50 / p99 | ${p(owner.published.during)} ms |`,
							`| cold open in an empty root, after publish | ${cold2.ms} ms |`,
							"",
						].join("\n"),
					);
				} finally {
					rmSync(work, { recursive: true, force: true });
					await fetch(`${directUrl()}${s.path}`, { method: "DELETE" }).catch(() => undefined);
				}
			},
			4 * LIMIT_MS,
		);
	}
});
