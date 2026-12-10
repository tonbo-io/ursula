import { appendFileSync } from "node:fs";
import { join } from "node:path";
import { beforeEach, expect, inject } from "vitest";
import { directUrl, testStreams } from "./kit.ts";

// With no cold flush, live streams keep their retained log tails in the group's hot budget.
// Run after the test's own teardown, including closing databases and restarting killed nodes.
if (process.env.E2E_SERVER === "ursula" && process.env.E2E_NODES === "3" && process.env.URSULA_COLD === "none") {
	beforeEach(({ onTestFinished }) => {
		testStreams.clear();
		const test = expect.getState().currentTestName;
		onTestFinished(async () => {
			const nodes = await Promise.all(inject("ursulaNodes").map(async (node) => {
				try {
					const r = await fetch(`${node.admin}/__ursula/metrics`, { signal: AbortSignal.timeout(5000) });
					if (!r.ok) throw new Error(`metrics: HTTP ${r.status}`);
					const m = await r.json() as { per_group_cold_hot_bytes: number[] };
					if (!Array.isArray(m.per_group_cold_hot_bytes)) throw new Error("missing per_group_cold_hot_bytes");
					return { node: node.id, group_hot_bytes: m.per_group_cold_hot_bytes };
				} catch (error) {
					return { node: node.id, error: String(error) };
				}
			}));
			const streams = await Promise.all([...testStreams].map(async (path) => {
				try {
					const r = await fetch(`${directUrl()}${path}`, { method: "HEAD", signal: AbortSignal.timeout(5000) });
					return { path, status: r.status, retained: r.headers.get("stream-retained-offset"), tail: r.headers.get("stream-next-offset"), snapshot: r.headers.get("stream-snapshot-offset") };
				} catch (error) {
					return { path, error: String(error) };
				}
			}));
			const line = JSON.stringify({ test, nodes, streams });
			console.log(`group-hot-bytes ${line}`);
			if (process.env.E2E_LOG_DIR) appendFileSync(join(process.env.E2E_LOG_DIR, "group-hot-bytes.jsonl"), `${line}\n`);
		});
	});
}
