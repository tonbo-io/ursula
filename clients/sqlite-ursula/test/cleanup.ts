import { beforeEach } from "vitest";
import { directUrl, testStreams } from "./kit.ts";

// Without a cold backend nothing flushes a group's hot window: each Raft group holds at most
// `storage.cold.max_hot_size_per_group` (64 MiB) of log no snapshot covers, summed over its
// streams. The suite's streams land in groups by their random names, so a test deletes its
// streams once it ends, after its own teardown, and no placement of earlier tests' logs can
// leave a later test's group without room.
if (process.env.E2E_SERVER === "ursula" && process.env.URSULA_COLD === "none") {
	beforeEach(({ onTestFinished }) => {
		testStreams.clear();
		onTestFinished(async () => {
			await Promise.all(
				[...testStreams].map((path) =>
					fetch(`${directUrl()}${path}`, { method: "DELETE", signal: AbortSignal.timeout(10_000) }).catch(() => undefined),
				),
			);
		});
	});
}
