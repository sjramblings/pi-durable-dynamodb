// The durable commit log of one session: an ordered run of items in one DynamoDB partition, bodies over 350 KB in S3.
//
// Items (pk = session id, sk = "c#" + seq padded to 15 digits), every seq stored at most once (attribute_not_exists):
//   kind "batch": one pi-durable commit. epoch (the writer's claim seq), enc, n (write count), a (attempt id), and
//                 either body (B, gzip JSON) or s3Key + sha256 + bytes. Optional ttl.
//   kind "claim": a claim marker. owner (this writer's unique id), w0 and w1 (the window it was placed in). Optional ttl.
//
// The fence. Writers write seqs contiguously, and stop at their first failure. To open, a writer reads the newest seq
// L and places markers on every seq of the window L+1 .. L+W in parallel, each with a conditional put. Every window seq
// ends up occupied (by its marker or by whoever got there first), so once it holds at least one marker m, every seq
// below m is taken: an older writer, whose next seq is at most m, fails at its next write (WriterFenced). A busy old
// writer can take only the few seqs it commits during one round trip, so a window of 8 (doubling per retry) wins in
// one round (the single-seq claim of the earlier design could starve). The opener then reads the log and writes
// after everything it read.
//
// Holes. A process killed while placing its window can leave a seq empty below its markers. Each marker records its
// window, so a hole inside a recorded window is a known leftover: a writer fills it with a marker before replaying (so
// no older writer can slip a commit into it later), and a reader skips it. A hole anywhere else means items were
// deleted (for example by TTL) and the log is refused as corrupt.

import {
	type AttributeValue,
	type DynamoDBClient,
	GetItemCommand,
	PutItemCommand,
	QueryCommand,
	type QueryCommandOutput,
	TransactWriteItemsCommand,
} from "@aws-sdk/client-dynamodb";
import { DeleteObjectCommand, GetObjectCommand, PutObjectCommand, type S3Client } from "@aws-sdk/client-s3";
import type { Seq, StorageWrite } from "@earendil-works/pi-durable";
import { decodeBatch, ENCODING, encodeBatch, sha256Base64, sha256Hex } from "./codec.js";
import { AppendFailed, AppendOutcomeUnknown, ClaimFailed, LogCorrupt, SessionExpired, UnsupportedClient, WriterFenced } from "./errors.js";
import { nonce } from "./nonce.js";
import { backoff, COMMIT_DEADLINE_PASSED, classify, errorName, retrying } from "./retry.js";

/** Largest compressed body stored inline. DynamoDB caps an item at 400 KB, attribute names and values included. */
export const INLINE_MAX_BYTES = 350_000;
/** Transaction limits are 100 actions and 4 MB; keep a margin on the size for keys and attribute names. */
const TX_MAX_ITEMS = 100;
const TX_MAX_BYTES = 3_500_000;
const ITEM_OVERHEAD_BYTES = 300;
/** Claim window: first width, and the cap it doubles to while an old writer keeps outrunning it. */
const WINDOW_FIRST = 8;
const WINDOW_MAX = 256;
/** Parallel S3 reads when a session holds many spilled bodies. */
const S3_READ_CONCURRENCY = 8;
/** Rounds of hole filling before giving up (each round can only be lost to a commit that then fences its writer). */
const HOLE_FILL_ROUNDS = 5;

const COMMIT_PREFIX = "c#";
const MARKER_CONDITION = "attribute_not_exists(pk) OR (#owner = :owner AND #kind = :claim)";
const NEW_ITEM_CONDITION = "attribute_not_exists(pk)";

export function commitSk(seq: number): string {
	return `${COMMIT_PREFIX}${seq.toString().padStart(15, "0")}`;
}

/** The S3 key prefix under which a session's spilled bodies live. */
export function spillPrefix(prefix: string, sessionId: string): string {
	return `${prefix}${encodeURIComponent(sessionId)}/`;
}

export interface LogSettings {
	readonly client: DynamoDBClient;
	readonly s3: S3Client;
	readonly table: string;
	readonly bucket: string;
	readonly prefix: string;
	readonly sessionId: string;
	readonly ttl: number | undefined;
	/** This writer's identity, unique per open. */
	readonly owner: string;
	readonly commitTimeoutMs: number;
	readonly claimTimeoutMs: number;
}

export interface LoggedBatch {
	readonly seq: Seq;
	readonly writes: readonly StorageWrite[];
}

export interface ReadResult {
	readonly batches: LoggedBatch[];
	/** Newest seq of any item (batch or marker); 0 for an empty session. */
	readonly lastSeq: number;
	readonly items: number;
	readonly holesFilled: number;
}

type Item = Record<string, AttributeValue>;

interface Encoded {
	readonly batch: LoggedBatch;
	readonly body: Uint8Array;
	s3Key?: string;
}

const seqOf = (item: Item): number => Number(item.seq?.N);

/** Thrown by the per-request deadline check; never leaves this module (it becomes AppendFailed or AppendOutcomeUnknown). */
class CommitDeadlinePassed extends Error {
	static readonly NAME = COMMIT_DEADLINE_PASSED;
	override name = CommitDeadlinePassed.NAME;
}

/** The AWS SDK v3 middleware the commit-deadline check is attached after. */
const SIGNING_MIDDLEWARE = "httpSigningMiddleware";

/** Whether `client`'s middleware stack has the SDK's signing step (identify() lists "name [(a.k.a. ...)] - step"). */
export function hasSigningStep(client: DynamoDBClient): boolean {
	const stack = (client as { middlewareStack?: { identify?: () => string[] } }).middlewareStack;
	if (typeof stack?.identify !== "function") return false;
	return stack.identify().some((entry) => entry.split(" ")[0] === SIGNING_MIDDLEWARE);
}

export function unsupportedClient(): UnsupportedClient {
	return new UnsupportedClient(
		`The DynamoDB client has no "${SIGNING_MIDDLEWARE}" middleware step. pi-durable-dynamodb attaches its commit ` +
			"deadline check right after request signing, so it needs a DynamoDBClient from the AWS SDK for JavaScript v3 " +
			"(3.x, as listed in its dependencies) with its standard signing middleware.",
	);
}

export class DynamoLog {
	readonly #settings: LogSettings;
	/** Seq of the lowest marker this writer holds; 0 until it has claimed. */
	#epoch = 0;
	/** Seq of the highest marker this writer holds: another writer's marker above it means a newer claim. */
	#top = 0;

	constructor(settings: LogSettings) {
		this.#settings = settings;
	}

	get sessionId(): string {
		return this.#settings.sessionId;
	}

	get epoch(): number {
		return this.#epoch;
	}

	// ---- claim -------------------------------------------------------------------------------------------------------

	/** Makes this process the session's writer; returns its epoch (the seq of its lowest marker). */
	async claim(): Promise<number> {
		const deadline = Date.now() + this.#settings.claimTimeoutMs;
		let width = WINDOW_FIRST;
		for (let round = 0; ; round++) {
			const newest = await this.#claimStep(deadline, () => this.#newest());
			// Checked before any marker is written: an expired session is left as it is, and a session keeps one ttl, so
			// DynamoDB TTL removes all of it together (an item expiring early inside a claim window would look like a hole).
			if (newest.ttl !== undefined && newest.ttl <= Date.now() / 1000) throw new SessionExpired(this.sessionId, newest.ttl);
			if (newest.seq > 0 && newest.ttl !== this.#settings.ttl) {
				throw new RangeError(
					`Session ${this.sessionId}: its items carry ttl ${newest.ttl ?? "none"}; open it as a writer with that same ttl`,
				);
			}
			const last = newest.seq;
			const low = last + 1;
			const high = last + width;
			const seqs = Array.from({ length: width }, (_, index) => low + index);
			const outcomes = await Promise.all(seqs.map((seq) => this.#placeMarker(seq, low, high, deadline)));
			const held = seqs.filter((_, index) => outcomes[index] === "ours");
			const lowest = held[0];
			const highest = held.at(-1);
			if (lowest !== undefined && highest !== undefined) {
				this.#epoch = lowest;
				this.#top = highest;
				return lowest;
			}
			width = Math.min(width * 2, WINDOW_MAX);
			if (!(await backoff(round, deadline))) {
				throw new ClaimFailed(`Session ${this.sessionId}: another writer kept every seq of ${round + 1} claim windows`);
			}
		}
	}

	/** The newest item's seq (0 for an empty session) and ttl. */
	async #newest(): Promise<{ seq: number; ttl: number | undefined }> {
		const output = await this.#settings.client.send(
			new QueryCommand({
				TableName: this.#settings.table,
				KeyConditionExpression: "pk = :pk AND begins_with(sk, :prefix)",
				ExpressionAttributeValues: { ":pk": { S: this.sessionId }, ":prefix": { S: COMMIT_PREFIX } },
				// TTL is a DynamoDB reserved word.
				ExpressionAttributeNames: { "#ttl": "ttl" },
				ScanIndexForward: false,
				Limit: 1,
				ConsistentRead: true,
				ProjectionExpression: "seq, #ttl",
			}),
		);
		const newest = output.Items?.[0];
		if (newest === undefined) return { seq: 0, ttl: undefined };
		const seq = seqOf(newest);
		if (!Number.isSafeInteger(seq) || seq < 1) throw new LogCorrupt(`Session ${this.sessionId}: newest seq unreadable`);
		return { seq, ttl: newest.ttl?.N === undefined ? undefined : Number(newest.ttl.N) };
	}

	/** A claim step's errors: retryable ones are retried to the deadline, the rest end the claim. */
	async #claimStep<T>(deadline: number, operation: () => Promise<T>): Promise<T> {
		try {
			return await retrying(deadline, operation);
		} catch (error) {
			if (error instanceof LogCorrupt) throw error;
			throw new ClaimFailed(`Session ${this.sessionId}: claim failed (${errorName(error) ?? "error"})`, { cause: error });
		}
	}

	/** Places a marker on `seq` unless another item holds it. Idempotent: a retry that finds its own marker is ours. */
	async #placeMarker(seq: number, w0: number, w1: number, deadline: number): Promise<"ours" | "taken"> {
		try {
			await retrying(deadline, () => this.#settings.client.send(this.#markerPut(seq, w0, w1, MARKER_CONDITION)));
			return "ours";
		} catch (error) {
			if (errorName(error) === "ConditionalCheckFailedException") return "taken";
			throw new ClaimFailed(`Session ${this.sessionId}: claim marker on seq ${seq} failed (${errorName(error) ?? "error"})`, {
				cause: error,
			});
		}
	}

	#markerPut(seq: number, w0: number, w1: number, condition: string): PutItemCommand {
		const item: Item = {
			pk: { S: this.sessionId },
			sk: { S: commitSk(seq) },
			seq: { N: String(seq) },
			kind: { S: "claim" },
			owner: { S: this.#settings.owner },
			w0: { N: String(w0) },
			w1: { N: String(w1) },
			claimedAt: { N: String(Date.now()) },
		};
		if (this.#settings.ttl !== undefined) item.ttl = { N: String(this.#settings.ttl) };
		return new PutItemCommand({
			TableName: this.#settings.table,
			Item: item,
			ConditionExpression: condition,
			...(condition === MARKER_CONDITION
				? {
						ExpressionAttributeNames: { "#owner": "owner", "#kind": "kind" },
						ExpressionAttributeValues: { ":owner": { S: this.#settings.owner }, ":claim": { S: "claim" } },
					}
				: {}),
		});
	}

	// ---- read --------------------------------------------------------------------------------------------------------

	/**
	 * Reads every item with strong consistency and decodes the batches in seq order. A writer (after its claim) fills
	 * leftover holes first; a reader skips them. Throws SessionExpired when any item's ttl has passed and LogCorrupt
	 * when a seq is missing outside a recorded claim window or a body does not read back as written.
	 *
	 * A writer also throws WriterFenced when another writer claimed above it between its claim and this read: a claim
	 * marker of another owner above this writer's highest marker, or a hole above it (a claim still being placed).
	 * Writing after such a claim would fence the newer writer; among writers claiming at the same time, only the one
	 * holding the highest marker passes, and a writer that claims later always does.
	 */
	async read(mode: "writer" | "reader"): Promise<ReadResult> {
		const deadline = Date.now() + this.#settings.claimTimeoutMs;
		let holesFilled = 0;
		for (let round = 0; ; round++) {
			const items = await retrying(deadline, () => this.#allItems());
			this.#checkExpiry(items);
			const holes = this.#holes(items);
			if (mode === "writer") this.#checkNoNewerClaim(items, holes);
			if (holes.length === 0 || mode === "reader") {
				return { ...(await this.#decode(items)), items: items.length, holesFilled };
			}
			if (round >= HOLE_FILL_ROUNDS) throw new LogCorrupt(`Session ${this.sessionId}: holes keep reappearing`);
			// Fill every hole with a marker; one that someone else filled first is read back on the next round.
			await Promise.all(
				holes.map(async ({ seq, w0, w1 }) => {
					try {
						await retrying(deadline, () => this.#settings.client.send(this.#markerPut(seq, w0, w1, NEW_ITEM_CONDITION)));
						holesFilled++;
					} catch (error) {
						if (errorName(error) !== "ConditionalCheckFailedException") throw error;
					}
				}),
			);
		}
	}

	#checkNoNewerClaim(items: readonly Item[], holes: readonly { seq: number }[]): void {
		const newer = items.find(
			(item) => item.kind?.S === "claim" && item.owner?.S !== this.#settings.owner && seqOf(item) > this.#top,
		);
		if (newer !== undefined) {
			throw new WriterFenced(this.sessionId, `a newer writer claimed seq ${seqOf(newer)} above this writer's claim`);
		}
		// A hole above this claim is another writer's window still being placed: not ours to fill, and that writer is newer.
		const above = holes.find((hole) => hole.seq > this.#top);
		if (above !== undefined) {
			throw new WriterFenced(this.sessionId, `another writer is claiming seq ${above.seq} above this writer's claim`);
		}
	}

	async #allItems(): Promise<Item[]> {
		const items: Item[] = [];
		let startKey: Item | undefined;
		do {
			const page: QueryCommandOutput = await this.#settings.client.send(
				new QueryCommand({
					TableName: this.#settings.table,
					KeyConditionExpression: "pk = :pk AND begins_with(sk, :prefix)",
					ExpressionAttributeValues: { ":pk": { S: this.sessionId }, ":prefix": { S: COMMIT_PREFIX } },
					ConsistentRead: true,
					ExclusiveStartKey: startKey,
				}),
			);
			items.push(...(page.Items ?? []));
			startKey = page.LastEvaluatedKey;
		} while (startKey !== undefined);
		let previous = 0;
		for (const item of items) {
			const seq = seqOf(item);
			const where = `Session ${this.sessionId} seq ${item.seq?.N ?? "?"}`;
			if (!Number.isSafeInteger(seq) || seq <= previous) throw new LogCorrupt(`${where}: seq out of order`);
			if (item.sk?.S !== commitSk(seq)) throw new LogCorrupt(`${where}: sort key does not match seq`);
			const kind = item.kind?.S;
			if (kind !== "batch" && kind !== "claim") throw new LogCorrupt(`${where}: unknown item kind ${kind ?? "(none)"}`);
			previous = seq;
		}
		return items;
	}

	#checkExpiry(items: readonly Item[]): void {
		let earliest: number | undefined;
		for (const item of items) {
			const ttl = item.ttl?.N === undefined ? undefined : Number(item.ttl.N);
			if (ttl !== undefined && Number.isFinite(ttl) && (earliest === undefined || ttl < earliest)) earliest = ttl;
		}
		if (earliest !== undefined && earliest <= Date.now() / 1000) throw new SessionExpired(this.sessionId, earliest);
	}

	/** Missing seqs below the newest item, each with the claim window that explains it; LogCorrupt for any other. */
	#holes(items: readonly Item[]): { seq: number; w0: number; w1: number }[] {
		const windows = items
			.filter((item) => item.kind?.S === "claim")
			.map((item) => ({ w0: Number(item.w0?.N), w1: Number(item.w1?.N) }));
		const holes: { seq: number; w0: number; w1: number }[] = [];
		let expected = 1;
		for (const item of items) {
			for (; expected < seqOf(item); expected++) {
				const seq = expected;
				const window = windows.find(({ w0, w1 }) => w0 <= seq && seq <= w1);
				if (window === undefined) {
					throw new LogCorrupt(`Session ${this.sessionId}: seq ${seq} is missing (items deleted or expired)`);
				}
				holes.push({ seq, ...window });
			}
			expected = seqOf(item) + 1;
		}
		return holes;
	}

	async #decode(items: readonly Item[]): Promise<{ batches: LoggedBatch[]; lastSeq: number }> {
		const batchItems = items.filter((item) => item.kind?.S === "batch");
		const bodies = await this.#bodies(batchItems);
		const batches: LoggedBatch[] = [];
		for (const [index, item] of batchItems.entries()) {
			const where = `Session ${this.sessionId} seq ${seqOf(item)}`;
			const encoding = item.enc?.S;
			if (encoding === undefined) throw new LogCorrupt(`${where}: no encoding`);
			batches.push({ seq: seqOf(item) as Seq, writes: await decodeBatch(bodies[index] as Uint8Array, encoding, where) });
		}
		const newest = items.at(-1);
		return { batches, lastSeq: newest === undefined ? 0 : seqOf(newest) };
	}

	/** Inline bodies as stored; spilled bodies fetched from S3 with bounded concurrency and checked against size and digest. */
	async #bodies(items: readonly Item[]): Promise<Uint8Array[]> {
		const bodies: Uint8Array[] = new Array(items.length);
		const pending: number[] = [];
		for (const [index, item] of items.entries()) {
			const inline = item.body?.B;
			if (inline !== undefined) bodies[index] = inline;
			else if (item.s3Key?.S !== undefined) pending.push(index);
			else throw new LogCorrupt(`Session ${this.sessionId} seq ${seqOf(item)}: neither body nor s3Key`);
		}
		const deadline = Date.now() + this.#settings.claimTimeoutMs;
		let next = 0;
		const worker = async (): Promise<void> => {
			while (next < pending.length) {
				const index = pending[next++] as number;
				const item = items[index] as Item;
				const key = item.s3Key?.S as string;
				const where = `Session ${this.sessionId} seq ${seqOf(item)} (s3://${this.#settings.bucket}/${key})`;
				let body: Uint8Array;
				try {
					body = await retrying(deadline, async () => {
						const object = await this.#settings.s3.send(new GetObjectCommand({ Bucket: this.#settings.bucket, Key: key }));
						if (object.Body === undefined) throw new LogCorrupt(`${where}: empty response body`);
						return object.Body.transformToByteArray();
					});
				} catch (error) {
					throw new LogCorrupt(`${where}: body object cannot be read`, { cause: error });
				}
				if (String(body.byteLength) !== item.bytes?.N) throw new LogCorrupt(`${where}: size mismatch`);
				if (sha256Hex(body) !== item.sha256?.S) throw new LogCorrupt(`${where}: checksum mismatch`);
				bodies[index] = body;
			}
		};
		await Promise.all(Array.from({ length: Math.min(S3_READ_CONCURRENCY, pending.length) }, worker));
		return bodies;
	}

	// ---- append ------------------------------------------------------------------------------------------------------

	/**
	 * Durably stores `batches` in order. One batch is one conditional PutItem; several are TransactWriteItems groups (each
	 * all or nothing; `onDurable(count)` reports the stored prefix after each group). Retries transient failures with the
	 * same idempotency identity until the commit deadline. Throws WriterFenced when a newer writer holds a seq,
	 * AppendFailed when the write is definitively refused, AppendOutcomeUnknown when the deadline passes unresolved.
	 */
	async append(batches: readonly LoggedBatch[], onDurable: (count: number) => void): Promise<void> {
		if (this.#epoch === 0) throw new Error(`Session ${this.sessionId}: append before claim`);
		const deadline = Date.now() + this.#settings.commitTimeoutMs;
		const attempt = nonce();
		const encoded: Encoded[] = await Promise.all(batches.map(async (batch) => ({ batch, body: await encodeBatch(batch.writes) })));
		await this.#spill(encoded, attempt, deadline);

		let durable = 0;
		try {
			if (encoded.length === 1) {
				await this.#putBatch(encoded[0] as Encoded, attempt, deadline);
				durable = 1;
				onDurable(1);
				return;
			}
			for (const group of this.#groups(encoded)) {
				await this.#transact(group, attempt, deadline);
				durable += group.length;
				onDurable(durable);
			}
		} catch (error) {
			// Only a definite "not stored" frees the bodies: after an unknown outcome an item may point at them.
			if (error instanceof AppendFailed || error instanceof WriterFenced) await this.#deleteSpilled(encoded.slice(durable));
			throw error;
		}
	}

	/** Bodies over the inline limit go to S3 first, so an item can never point at a missing object. */
	async #spill(encoded: readonly Encoded[], attempt: string, deadline: number): Promise<void> {
		const large = encoded.filter((entry) => entry.body.byteLength > INLINE_MAX_BYTES);
		const results = await Promise.allSettled(
			large.map(async (entry) => {
				const key = `${spillPrefix(this.#settings.prefix, this.sessionId)}${entry.batch.seq}-${attempt}.json.gz`;
				entry.s3Key = key;
				await retrying(deadline, () =>
					this.#settings.s3.send(
						new PutObjectCommand({
							Bucket: this.#settings.bucket,
							Key: key,
							Body: entry.body,
							ContentType: "application/gzip",
							ChecksumSHA256: sha256Base64(entry.body),
							...(this.#settings.ttl === undefined ? {} : { Metadata: { ttl: String(this.#settings.ttl) } }),
						}),
					),
				);
			}),
		);
		const failed = results.find((result) => result.status === "rejected");
		if (failed !== undefined) {
			// No item refers to any of them yet: every body of this commit can go.
			await this.#deleteSpilled(large);
			throw new AppendFailed(`Session ${this.sessionId}: a batch body could not be stored in S3; nothing was stored`, {
				cause: (failed as PromiseRejectedResult).reason,
			});
		}
	}

	async #deleteSpilled(entries: readonly Encoded[]): Promise<void> {
		await Promise.allSettled(
			entries
				.filter((entry) => entry.s3Key !== undefined)
				.map((entry) =>
					retrying(Date.now() + 5_000, () =>
						this.#settings.s3.send(new DeleteObjectCommand({ Bucket: this.#settings.bucket, Key: entry.s3Key as string })),
					),
				),
		);
	}

	*#groups(encoded: readonly Encoded[]): Generator<Encoded[]> {
		let group: Encoded[] = [];
		let bytes = 0;
		for (const entry of encoded) {
			const size = (entry.s3Key === undefined ? entry.body.byteLength : 0) + ITEM_OVERHEAD_BYTES;
			if (group.length > 0 && (group.length >= TX_MAX_ITEMS || bytes + size > TX_MAX_BYTES)) {
				yield group;
				group = [];
				bytes = 0;
			}
			group.push(entry);
			bytes += size;
		}
		if (group.length > 0) yield group;
	}

	#item(entry: Encoded, attempt: string): Item {
		const seq = entry.batch.seq as number;
		const item: Item = {
			pk: { S: this.sessionId },
			sk: { S: commitSk(seq) },
			seq: { N: String(seq) },
			kind: { S: "batch" },
			epoch: { N: String(this.#epoch) },
			enc: { S: ENCODING },
			n: { N: String(entry.batch.writes.length) },
			a: { S: attempt },
		};
		if (entry.s3Key === undefined) item.body = { B: entry.body };
		else {
			item.s3Key = { S: entry.s3Key };
			item.sha256 = { S: sha256Hex(entry.body) };
			item.bytes = { N: String(entry.body.byteLength) };
		}
		if (this.#settings.ttl !== undefined) item.ttl = { N: String(this.#settings.ttl) };
		return item;
	}

	/**
	 * Makes `command` refuse to go out once the commit deadline has passed, checked after the request is signed (so a
	 * process frozen anywhere before that point cannot send it late; one frozen after it is bounded by how long AWS
	 * accepts a signed request). sweepSpill() relies on this: a body older than the deadline plus that window can no
	 * longer become referenced.
	 */
	#guard<C extends PutItemCommand | TransactWriteItemsCommand>(command: C, deadline: number): C {
		command.middlewareStack.addRelativeTo(
			((next: (args: unknown) => Promise<unknown>) => async (args: unknown) => {
				if (Date.now() > deadline) throw new CommitDeadlinePassed("the commit deadline passed before the request was sent");
				return next(args);
			}) as never,
			{ relation: "after", toMiddleware: SIGNING_MIDDLEWARE, name: "piDurableCommitDeadline", override: true },
		);
		return command;
	}

	/** Before every attempt: the guard above can only be attached to a client that still has the signing step. */
	#checkClient(): void {
		if (!hasSigningStep(this.#settings.client)) throw unsupportedClient();
	}

	/**
	 * The error for a write that did not succeed. AppendFailed (not stored, so its bodies can go) only when no attempt
	 * can have been applied; otherwise AppendOutcomeUnknown, whatever the last attempt said. Either names its cause and
	 * the last error.
	 */
	#fail(error: unknown, maybeApplied: boolean, cause: string): Error {
		const last = describeError(error);
		if (maybeApplied) {
			return new AppendOutcomeUnknown(
				`Session ${this.sessionId}: commit outcome unknown: an attempt may have been applied, then ${cause} (last error: ${last})`,
				{ cause: error },
			);
		}
		return new AppendFailed(`Session ${this.sessionId}: not stored: ${cause} (last error: ${last})`, { cause: error });
	}

	async #putBatch(entry: Encoded, attempt: string, deadline: number): Promise<void> {
		const command = new PutItemCommand({
			TableName: this.#settings.table,
			Item: this.#item(entry, attempt),
			ConditionExpression: NEW_ITEM_CONDITION,
			ReturnValuesOnConditionCheckFailure: "ALL_OLD",
		});
		let guarded = false;
		let maybeApplied = false;
		for (let retry = 0; ; retry++) {
			if (Date.now() > deadline) throw this.#fail(undefined, maybeApplied, "the commit deadline passed before the next attempt");
			try {
				this.#checkClient();
				if (!guarded) {
					this.#guard(command, deadline);
					guarded = true;
				}
				await this.#settings.client.send(command);
				return;
			} catch (error) {
				// Every failure first records what it says about this and the SDK's earlier attempts, before any branch decides.
				const outcome = classify(error);
				maybeApplied ||= outcome.mayHaveApplied;
				if (errorName(error) === "ConditionalCheckFailedException") {
					// A retry of a request that was in fact applied finds its own item: stored. Any other item holds the seq,
					// so no attempt of this write can have been applied.
					if ((error as { Item?: Item }).Item?.a?.S === attempt) return;
					throw new WriterFenced(this.sessionId, `seq ${entry.batch.seq} is taken`, { cause: error });
				}
				if (!outcome.retry) throw this.#fail(error, maybeApplied, failureCause(error));
				if (!(await backoff(retry, deadline))) throw this.#fail(error, maybeApplied, "retries ran out at the commit deadline");
			}
		}
	}

	async #transact(group: readonly Encoded[], attempt: string, deadline: number): Promise<void> {
		const items = group.map((entry) => ({
			Put: { TableName: this.#settings.table, Item: this.#item(entry, attempt), ConditionExpression: NEW_ITEM_CONDITION },
		}));
		// The token makes a resend of a request that was in fact applied a no-op success (DynamoDB keeps it 10 minutes;
		// the commit deadline is far shorter). A new token is drawn only after a definite cancellation.
		let token = nonce();
		let maybeApplied = false;
		for (let retry = 0; ; retry++) {
			if (Date.now() > deadline) throw this.#fail(undefined, maybeApplied, "the commit deadline passed before the next attempt");
			try {
				this.#checkClient();
				await this.#settings.client.send(this.#guard(new TransactWriteItemsCommand({ TransactItems: items, ClientRequestToken: token }), deadline));
				return;
			} catch (error) {
				// Every failure first records what it says about this and the SDK's earlier attempts, before any branch decides.
				const outcome = classify(error);
				maybeApplied ||= outcome.mayHaveApplied;
				if (errorName(error) === "TransactionCanceledException") {
					const codes = ((error as { CancellationReasons?: { Code?: string }[] }).CancellationReasons ?? []).map(
						(reason) => reason.Code ?? "None",
					);
					if (codes.includes("ConditionalCheckFailed")) {
						// Either a newer writer holds a seq, or an earlier attempt of this very request was applied.
						if (await this.#appliedEarlier(group[0] as Encoded, attempt, deadline)) return;
						throw new WriterFenced(this.sessionId, `a seq of ${group[0]?.batch.seq}..${group.at(-1)?.batch.seq} is taken`, {
							cause: error,
						});
					}
					const transient = codes.every((code) => ["None", "TransactionConflict", "ThrottlingError", "ProvisionedThroughputExceeded"].includes(code));
					if (!transient) throw this.#fail(error, maybeApplied, `the transaction was refused (${codes.join(",")})`);
					token = nonce();
					if (!(await backoff(retry, deadline))) throw this.#fail(error, maybeApplied, "retries ran out at the commit deadline");
					continue;
				}
				if (!outcome.retry) throw this.#fail(error, maybeApplied, failureCause(error));
				if (!(await backoff(retry, deadline))) throw this.#fail(error, maybeApplied, "retries ran out at the commit deadline");
			}
		}
	}

	/** Whether the first item of a group holds this attempt: a transaction is all or nothing, so then the group does. */
	async #appliedEarlier(first: Encoded, attempt: string, deadline: number): Promise<boolean> {
		try {
			const output = await retrying(deadline, () =>
				this.#settings.client.send(
					new GetItemCommand({
						TableName: this.#settings.table,
						Key: { pk: { S: this.sessionId }, sk: { S: commitSk(first.batch.seq as number) } },
						ConsistentRead: true,
						ProjectionExpression: "a",
					}),
				),
			);
			return output.Item?.a?.S === attempt;
		} catch (error) {
			throw this.#fail(error, true, "checking whether it was applied failed");
		}
	}
}

/** "Name: message" of an error, for messages that must say what actually happened. */
function describeError(error: unknown): string {
	if (error === undefined) return "none";
	if (error instanceof Error) return `${error.name}: ${error.message}`;
	return String(error);
}

/** Why an attempt that will not be retried failed, in words. */
function failureCause(error: unknown): string {
	const name = errorName(error);
	if (name === CommitDeadlinePassed.NAME) return "the commit deadline passed before the request was sent";
	if (name === UnsupportedClient.name) return "the client cannot be guarded";
	return "the write was refused";
}
