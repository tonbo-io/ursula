// A second process for test/large.e2e.ts: argv[2] the extension, argv[3] the stream URL, argv[4] a
// cache root or work directory, argv[5] the command, the rest its arguments. It prints one JSON line
// per event and ends with `{"event": "done", ...}`, or `{"event": "error", ...}` and status 1.
// The package comes from dist/ (`npm run build`).
// - `generate <file> <compressed bytes>`: builds, with plain node:sqlite and no extension, a
//   rollback journal database of 4096-byte pages whose zstd level 3 image is about the given bytes:
//   `blobs` rows of ROW_BYTES, RANDOM_BYTES random and then zeros, one per leaf page (the shape of
//   the Streams large-database check, about four to one); one `churn` row of CHURN_BYTES that does
//   not compress; and an empty `small`.
// - `import <file>`: `importSqlite` into the missing stream, which publishes its first snapshot.
// - `cold`: opens the stream as its owner in the empty cache root, which builds the database from
//   the latest snapshot and the log after it, counts `blobs` and exits: `opened`, with the open's
//   epoch start_ms and end_ms for the runner samples (test/large-sample.py). The count reads every
//   leaf page in order while the rest of the database still arrives: `scan_ms`.
// - `fill`: opens like `cold` and waits, reading nothing, until no page is absent: `filled`.
// - `owner`: opens like `cold`, then measures commits: SMALL_COMMITS small commits each followed by
//   `synced()` (`small`), then rewrites the churn row, each commit followed by `synced()`, until the
//   snapshot is due by the extension's own rule, `log_bytes` past `due_bytes`, then makes a small
//   commit every 250 ms until the snapshot's offset moves. `due` and `published` report timing
//   bounds between status polls: a commit can hide the crossing, and the published log count and
//   offset are not updated atomically. `during` counts only small commits followed by a poll that
//   still sees the old offset; a publish with no observed crossing has no such samples.
// - `owner` goes on with two more publishes in the same open: `again` after the same churn, which
//   shows what only the first publish of an open costs, and `scattered` after commits that rewrite
//   SCATTERED_ROWS rows at random each, the worst case for what one snapshot uploads. Each reports
//   the objects and bytes in MinIO before and after it (null on AWS).
// - `tail <bytes>` (throwaway, CLD-2209): opens like `fill`, then rewrites TAIL_ROWS rows at random
//   per commit until the log after the latest snapshot holds the given bytes: `tailed`. The runner
//   raises the threshold with URSULA_VFS_SNAPSHOT_DUE_BYTES.
// - `publish` (throwaway): opens with a threshold of 1 byte and reports the snapshot it publishes.
import { execFileSync } from "node:child_process";
import { randomBytes, randomInt } from "node:crypto";
import { readFileSync, rmSync, statSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";
import * as zlib from "node:zlib";
import { importSqlite, open } from "../dist/index.js";

const [, url, dir, command, ...args] = process.argv.slice(2);
const say = (m) => process.stdout.write(`${JSON.stringify(m)}\n`);
const LIMIT_MS = 60 * 60_000;
const ROW_BYTES = 4000;
const RANDOM_BYTES = 1000;
const CHURN_BYTES = 3.5 * (1 << 20);
const SMALL_COMMITS = 200;
const SCATTERED_ROWS = 256;
const TAIL_ROWS = 2048;
const since = (t) => Math.round((performance.now() - t) * 100) / 100;
const pct = (xs, p) => {
	const s = [...xs].sort((a, b) => a - b);
	return s.length === 0 ? null : s[Math.min(s.length - 1, Math.floor((p / 100) * s.length))];
};
const summary = (xs) => ({ n: xs.length, p50: pct(xs, 50), p99: pct(xs, 99), max: pct(xs, 100) });

/** `rows` rows of the `blobs` shape, in transactions of at most 20,000. */
function fill(db, rows) {
	const insert = db.prepare(
		`INSERT INTO blobs(b) WITH RECURSIVE n(v) AS (SELECT 1 UNION ALL SELECT v + 1 FROM n WHERE v < ?) SELECT randomblob(${RANDOM_BYTES}) || zeroblob(${ROW_BYTES - RANDOM_BYTES}) FROM n`,
	);
	for (let left = rows; left > 0; left -= 20_000) {
		db.exec("BEGIN");
		insert.run(Math.min(left, 20_000));
		db.exec("COMMIT");
	}
}

function create(file) {
	rmSync(file, { force: true });
	const db = new DatabaseSync(file);
	db.exec("PRAGMA page_size=4096; PRAGMA journal_mode=DELETE; CREATE TABLE blobs(i INTEGER PRIMARY KEY, b BLOB); CREATE TABLE churn(i INTEGER PRIMARY KEY, b BLOB); CREATE TABLE small(i INTEGER PRIMARY KEY, v BLOB)");
	return db;
}

/** zstd level 3 bytes per `blobs` row, from a sample of 4096 rows. */
function bytesPerRow(file) {
	const db = create(file);
	fill(db, 4096);
	db.close();
	const image = statSync(file).size;
	const compressed = zlib.zstdCompressSync(readFileSync(file), { params: { [zlib.constants.ZSTD_c_compressionLevel]: 3 } }).length;
	rmSync(file, { force: true });
	return { perRow: compressed / 4096, ratio: image / compressed };
}

async function cold(owner) {
	const start_ms = Date.now();
	const t = performance.now();
	const db = await open(url, { dir, signal: AbortSignal.timeout(LIMIT_MS) });
	const ms = since(t);
	const end_ms = Date.now();
	const scan = performance.now();
	const rows = db.prepare("SELECT count(*) AS n FROM blobs").get().n;
	say({ event: "opened", ms, rows, scan_ms: since(scan), owner, start_ms, end_ms });
	return db;
}

async function filled() {
	const t = performance.now();
	const db = await open(url, { dir, signal: AbortSignal.timeout(LIMIT_MS) });
	const absent = db.status().fill.absent_pages;
	while (db.status().fill.absent_pages > 0) {
		if (since(t) > LIMIT_MS) throw new Error(`still filling: ${JSON.stringify(db.status().fill)}`);
		await new Promise((r) => setTimeout(r, 20));
	}
	say({ event: "filled", ms: since(t), absent, fill: db.status().fill });
	db.close();
}

async function commit(db, sql, ...params) {
	const t = performance.now();
	db.prepare(sql).run(...params);
	const local = since(t);
	await db.synced({ signal: AbortSignal.timeout(LIMIT_MS) });
	return { local, synced: since(t) };
}

/** The objects and bytes the cold store holds, in MinIO mode. */
function stored() {
	const endpoint = process.env.URSULA_S3_ENDPOINT;
	if (!endpoint) return null;
	const env = { ...process.env, AWS_ACCESS_KEY_ID: process.env.URSULA_S3_ACCESS_KEY, AWS_SECRET_ACCESS_KEY: process.env.URSULA_S3_SECRET_KEY, AWS_DEFAULT_REGION: "us-east-1" };
	const aws = (...a) => execFileSync("aws", ["--endpoint-url", endpoint, "s3", "ls", ...a], { env, encoding: "utf8", maxBuffer: 1 << 28 });
	const total = { objects: 0, bytes: 0 };
	for (const line of aws().split("\n").filter(Boolean)) {
		for (const object of aws("--recursive", `s3://${line.split(/\s+/).at(-1)}`).split("\n").filter(Boolean)) {
			total.objects += 1;
			total.bytes += Number(object.trim().split(/\s+/)[2]);
		}
	}
	return total;
}

async function owner() {
	const db = await cold(true);
	const local = [];
	const synced = [];
	for (let i = 0; i < SMALL_COMMITS; i++) {
		const c = await commit(db, "INSERT INTO small(v) VALUES (?)", randomBytes(64));
		local.push(c.local);
		synced.push(c.synced);
	}
	say({ event: "small", local: summary(local), synced: summary(synced) });
	const churned = () => commit(db, "UPDATE churn SET b = ? WHERE i = 1", randomBytes(CHURN_BYTES));
	const first = await untilPublished(db, churned);
	say({ event: "due", ...first.due });
	say({ event: "published", ...first.published });
	while (db.status().fill.absent_pages > 0) await new Promise((r) => setTimeout(r, 100));
	const rows = db.prepare("SELECT max(i) AS n FROM blobs").get().n;
	const scatter = () => {
		const ids = Array.from({ length: SCATTERED_ROWS }, () => randomInt(1, rows + 1));
		return commit(db, `UPDATE blobs SET b = randomblob(${RANDOM_BYTES}) || zeroblob(${ROW_BYTES - RANDOM_BYTES}) WHERE i IN (${ids.join(",")})`);
	};
	for (const [event, write] of [["again", churned], ["scattered", scatter]]) {
		const before = stored();
		const publish = await untilPublished(db, write);
		say({ event, ...publish, stored: { before, after: stored() } });
	}
	db.close();
}

const full = async (db) => {
	while (db.status().fill.absent_pages > 0) await new Promise((r) => setTimeout(r, 100));
};

async function tail(target) {
	const db = await open(url, { dir, signal: AbortSignal.timeout(LIMIT_MS) });
	await full(db);
	const rows = db.prepare("SELECT max(i) AS n FROM blobs").get().n;
	const offset = db.status().snapshot.offset;
	const t = performance.now();
	let commits = 0;
	while (db.status().snapshot.log_bytes < target) {
		const ids = Array.from({ length: TAIL_ROWS }, () => randomInt(1, rows + 1));
		await commit(db, `UPDATE blobs SET b = randomblob(${RANDOM_BYTES}) || zeroblob(${ROW_BYTES - RANDOM_BYTES}) WHERE i IN (${ids.join(",")})`);
		commits += 1;
	}
	const status = db.status().snapshot;
	if (status.offset !== offset) throw new Error(`a snapshot moved: ${JSON.stringify(status)}`);
	say({ event: "tailed", ms: since(t), commits, log_bytes: status.log_bytes });
	db.close();
}

/** The open and one row, without reading the database through. */
async function first() {
	const t = performance.now();
	const db = await open(url, { dir, signal: AbortSignal.timeout(LIMIT_MS) });
	const ms = since(t);
	const rows = db.prepare("SELECT max(i) AS n FROM blobs").get().n;
	const query_ms = since(t);
	say({ event: "opened", ms, query_ms, rows });
	db.close();
}

async function publish() {
	const before = stored();
	const db = await open(url, { dir, signal: AbortSignal.timeout(LIMIT_MS) });
	await full(db);
	const { offset, log_bytes } = db.status().snapshot;
	const t = performance.now();
	await commit(db, "INSERT INTO small(v) VALUES (?)", randomBytes(64));
	for (let s = db.status().snapshot; s.offset === offset || s.offset === null; s = db.status().snapshot) {
		if (s.error !== null || since(t) > LIMIT_MS) throw new Error(`no snapshot: ${JSON.stringify(s)}`);
		await new Promise((r) => setTimeout(r, 100));
	}
	const ms = since(t);
	say({ event: "published", ms, log_bytes, stored: { before, after: stored() } });
	db.close();
}

/** Commits with `write` until a snapshot is due, then small commits until it is published. */
async function untilPublished(db, write) {
	const before = db.status().snapshot;
	const churn = [];
	const during = [];
	const t = performance.now();
	// Times are relative to t. A status read is itself an interval, not an atomic view of the
	// snapshot thread and driver. Keep the last lower bound even if a commit hides publication.
	let notDue = 0;
	let unpublished = 0;
	let due = null;
	let status = before;
	let pending = null;
	let published;
	let publishing = false;
	for (;;) {
		const started = performance.now() - t;
		const previous = status;
		status = db.status().snapshot;
		const observed = performance.now() - t;
		if (status.error !== null) throw new Error(`snapshot failed: ${JSON.stringify(status)}`);
		// The initial 8 MiB threshold is provisional. A higher threshold can invalidate the
		// observed crossing, including in a read that also sees publication. Discard its samples.
		if (due !== null && status.due_bytes > due.status.due_bytes && due.status.log_bytes <= status.due_bytes) {
			due = null;
			during.length = 0;
			pending = null;
		}
		if (status.offset !== before.offset && status.offset !== null) {
			published = observed;
			break;
		}
		unpublished = started;
		if (observed > LIMIT_MS) throw new Error(`no snapshot after ${LIMIT_MS} ms: ${JSON.stringify(status)}`);
		// attempt() subtracts the covered log bytes after publish(), before run() records the new
		// offset. That fall preserves the crossing and its samples. Wait for the offset rather than
		// adding a churn commit in the gap. Status can also combine an old log count with a new offset.
		const logFell = status.log_bytes < previous.log_bytes;
		if (pending !== null) during.push(pending);
		pending = null;
		publishing ||= logFell;
		if (publishing) {
			await new Promise((r) => setTimeout(r, 10));
			continue;
		}
		if (due === null && status.log_bytes <= status.due_bytes) {
			notDue = started;
			if (churn.length > 10_000) throw new Error(`no snapshot due after ${churn.length} churn commits: ${JSON.stringify(status)}`);
			churn.push((await write()).synced);
			continue;
		}
		if (due === null) {
			due = { min: notDue, max: observed, status };
		}
		pending = (await commit(db, "INSERT INTO small(v) VALUES (?)", randomBytes(64))).synced;
		await new Promise((r) => setTimeout(r, 250));
	}
	// No observed crossing means it lies somewhere after the last below-threshold poll and before
	// the changed offset. Do not invent an instant or latency samples for that unobserved window.
	const crossing = due ?? { min: notDue, max: published, status: null };
	return {
		due: { ms: null, ms_bounds: { min: crossing.min, max: crossing.max }, observed: due !== null, commits: churn.length, synced: summary(churn), status: crossing.status },
		published: { ms: null, ms_bounds: { min: Math.max(0, unpublished - crossing.max), max: published - crossing.min }, during: summary(during), status },
	};
}

try {
	if (command === "generate") {
		const [file, target] = args;
		const sample = bytesPerRow(file);
		// 97% of the target: a snapshot must stay under the node's 1 GiB snapshot limit.
		const rows = Math.floor((Number(target) * 0.97 - CHURN_BYTES) / sample.perRow);
		const t = performance.now();
		const db = create(file);
		fill(db, rows);
		db.prepare("INSERT INTO churn VALUES (1, ?)").run(randomBytes(CHURN_BYTES));
		db.close();
		say({ event: "generated", ms: since(t), rows, db_bytes: statSync(file).size, sample });
	} else if (command === "import") {
		const t = performance.now();
		const imported = importSqlite(url, args[0], { timeoutMs: LIMIT_MS });
		say({ event: "imported", ms: since(t), imported });
	} else if (command === "cold") {
		(await cold(false)).close();
	} else if (command === "fill") {
		await filled();
	} else if (command === "owner") {
		await owner();
	} else if (command === "first") {
		await first();
	} else if (command === "tail") {
		await tail(Number(args[0]));
	} else if (command === "publish") {
		await publish();
	} else {
		throw new Error(`unknown command ${command}`);
	}
	say({ event: "done" });
	process.exit(0);
} catch (error) {
	say({ event: "error", error: String(error?.stack ?? error) });
	process.exit(1);
}
