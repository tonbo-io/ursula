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
//   epoch start_ms and end_ms for the runner samples (test/large-sample.py).
// - `owner`: opens like `cold`, then measures commits: SMALL_COMMITS small commits each followed by
//   `synced()` (`small`), then rewrites the churn row, each commit followed by `synced()`, until the
//   snapshot is due by the extension's own rule, `log_bytes` past `due_bytes` (`due`, the last such
//   crossing), then makes a small commit every 250 ms until the snapshot's offset moves
//   (`published`, its time from the crossing, observed to within one commit and 250 ms).
import { randomBytes } from "node:crypto";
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
	const rows = db.prepare("SELECT count(*) AS n FROM blobs").get().n;
	say({ event: "opened", ms, rows, owner, start_ms, end_ms });
	return db;
}

async function commit(db, sql, ...params) {
	const t = performance.now();
	db.prepare(sql).run(...params);
	const local = since(t);
	await db.synced({ signal: AbortSignal.timeout(LIMIT_MS) });
	return { local, synced: since(t) };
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
	const before = db.status().snapshot;
	// Churns until the snapshot is due by the extension's rule, then makes small commits until it is
	// published. The rule's `due_bytes` starts at 8 MiB and moves to the database's size once the
	// snapshot thread wakes, so a crossing it later withdraws resumes the churn.
	const churn = [];
	const during = [];
	const t = performance.now();
	let due = null;
	let status = before;
	for (;;) {
		status = db.status().snapshot;
		if (status.error !== null) throw new Error(`snapshot failed: ${JSON.stringify(status)}`);
		if (status.offset !== before.offset && status.offset !== null) break;
		if (status.log_bytes <= status.due_bytes) {
			if (due !== null) during.length = 0;
			due = null;
			if (churn.length > 10_000) throw new Error(`no snapshot due after ${churn.length} churn commits: ${JSON.stringify(status)}`);
			churn.push((await commit(db, "UPDATE churn SET b = ? WHERE i = 1", randomBytes(CHURN_BYTES))).synced);
			continue;
		}
		if (due === null) {
			due = performance.now();
			say({ event: "due", ms: since(t), commits: churn.length, synced: summary(churn), status });
		}
		if (performance.now() - due > LIMIT_MS) throw new Error(`no snapshot after ${LIMIT_MS} ms: ${JSON.stringify(status)}`);
		during.push((await commit(db, "INSERT INTO small(v) VALUES (?)", randomBytes(64))).synced);
		await new Promise((r) => setTimeout(r, 250));
	}
	if (due === null) throw new Error(`published before due: ${JSON.stringify(status)}`);
	say({ event: "published", ms: since(due), during: summary(during), status });
	db.close();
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
	} else if (command === "owner") {
		await owner();
	} else {
		throw new Error(`unknown command ${command}`);
	}
	say({ event: "done" });
	process.exit(0);
} catch (error) {
	say({ event: "error", error: String(error?.stack ?? error) });
	process.exit(1);
}
