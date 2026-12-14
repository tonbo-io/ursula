// The large-database measurement (runs only with LARGE_SIZES set, against a real Ursula with a cold
// store; .github/workflows/sqlite-vfs-large.yml dispatches it): for each size in LARGE_SIZES, MiB of
// compressed snapshot, test/large-child.mjs generates a database whose snapshot is about that size,
// imports it into a stream of its own, opens it cold in an empty cache root and reads it through,
// opens it in another and waits until it is all there, opens it as the owner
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
async function run(url: string, dir: string, args: string[], env: NodeJS.ProcessEnv = {}): Promise<Events> {
	const child = new Child(url, dir, env, "large-child.mjs", args);
	const events: Record<string, Record<string, unknown>> = {};
	for (;;) {
		const line = await child.line(LIMIT_MS);
		if (line === undefined) throw new Error(`${args[0]}: the child exited before done`);
		if (line.event === "error") throw new Error(`${args[0]}: ${String(line.error)}`);
		events[String(line.event)] = line;
		if (line.event === "done") break;
	}
	const exit = await child.exit;
	if (exit.code !== 0 || exit.signal !== null) throw new Error(`${args[0]}: the child failed after done: ${JSON.stringify(exit)}`);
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
	const { n, p50, p99 } = s as { n: number; p50: number | null; p99: number | null };
	return n === 0 ? "not observed (0 samples)" : `${p50} / ${p99} ms (${n} samples)`;
};
/** A later publish: its bounds, the commits that made it due and what the cold store gained. */
const later = (event: Record<string, unknown>): string => {
	const { due, published, stored } = event as { due: Record<string, unknown>; published: Record<string, unknown>; stored: Record<"before" | "after", { objects: number; bytes: number } | null> };
	const gain = stored.before && stored.after ? `, cold store ${mib(stored.before.bytes)} in ${stored.before.objects} objects to ${mib(stored.after.bytes)} in ${stored.after.objects}` : "";
	return `${bounds(published)} after ${due.commits} commits, small commit meanwhile ${p(published.during)}${gain}`;
};
const bounds = (event: Record<string, unknown>): string => {
	const { min, max } = event.ms_bounds as { min: number; max: number };
	return `${Math.floor(min)}–${Math.ceil(max)} ms`;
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
					const fillDir = freshDir();
					const filled = (await run(s.url, fillDir, ["fill"]))("filled");
					rmSync(fillDir, { recursive: true, force: true });
					const tails = [];
					const never = { URSULA_VFS_SNAPSHOT_DUE_BYTES: String(2 ** 50) };
					const work2 = freshDir();
					for (const tail of [...new Set([16, 64, 128, 256, 512, 1024, size / 4])].filter((t) => t <= Math.max(256, size / 4)).sort((a, b) => a - b)) {
						const tailed = (await run(s.url, work2, ["tail", String(tail * (1 << 20))], never))("tailed");
						const opens: Record<string, unknown> = {};
						for (const [name, env] of [["synced", {}], ["again", {}], ["nosync", { LD_PRELOAD: "libeatmydata.so" }]] as const) {
							const dir = freshDir();
							const opened = (await run(s.url, dir, ["first"], { ...never, ...env }))("opened");
							expect(opened.rows).toBe(generated.rows);
							opens[name] = { ms: opened.ms, query_ms: opened.query_ms };
							rmSync(dir, { recursive: true, force: true });
						}
						const row = { size_mib: size, tail_mib: tail, log_bytes: tailed.log_bytes, commits: tailed.commits, tailed_ms: tailed.ms, opens };
						tails.push(row);
						console.log(`TAIL ${JSON.stringify(row)}`);
					}
					const published = (await run(s.url, work2, ["publish"], { URSULA_VFS_SNAPSHOT_DUE_BYTES: "1" }))("published");
					rmSync(work2, { recursive: true, force: true });
					console.log(`PUBLISH ${JSON.stringify({ size_mib: size, ...published })}`);
					const result = { size_mib: size, generated, imported, first, cold1, filled, tails, published };
					if (process.env.LARGE_OUT) appendFileSync(process.env.LARGE_OUT, `${JSON.stringify(result)}\n`);
					report(
						[
							`### ${size} MiB`,
							"",
							"| log after the snapshot | open | open again | open without fsync |",
							"| --- | --- | --- | --- |",
							...tails.map((t) => `| ${mib(Number(t.log_bytes))} | ${(["synced", "again", "nosync"] as const).map((n) => `${(t.opens[n] as { ms: number }).ms} ms`).join(" | ")} |`),
							"",
							`publish after the last: ${JSON.stringify(published)}`,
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
