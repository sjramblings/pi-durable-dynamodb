// A pi-durable Storage over the DynamoDB commit log of one session.
//
// Reads are served by pi-durable's own MemoryStorage (the reference implementation), rebuilt on open by replaying the
// log. A commit is checked and applied by MemoryStorage first, so refusals behave exactly as the reference's, and then
// appended to the log; receipts are issued only once the append is durable. While an append is in flight every read
// waits for it, so no read observes a batch before it is durable. If an append fails the storage is poisoned (memory
// may be ahead of the table): every later call rejects and the host reopens, which replays the truth.

import type { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import type { S3Client } from "@aws-sdk/client-s3";
import {
	type CommitResult,
	type ConversationId,
	type ConversationQuery,
	type ConversationRecord,
	type Cursor,
	type DocumentAddress,
	type DocumentId,
	type DocumentPoint,
	type DocumentQuery,
	type DocumentRecord,
	type EntryId,
	type EntryQuery,
	type EntryRecord,
	type Id,
	MemoryStorage,
	type Page,
	type Seq,
	type Storage,
	type StorageWrite,
	type StoredDocument,
	type SubmissionId,
	type SubmissionQuery,
	type SubmissionRecord,
	type TaskId,
	type TaskQuery,
} from "@earendil-works/pi-durable";
import { DynamoLog, hasSigningStep, type LoggedBatch, unsupportedClient } from "./dynamo-log.js";
import { LogCorrupt, StoragePoisoned, StorageReadOnly } from "./errors.js";
import { nonce } from "./nonce.js";

type Context = Parameters<Storage["close"]>[0];
type StoredTask = NonNullable<Awaited<ReturnType<Storage["task"]>>>;

export { INLINE_MAX_BYTES } from "./dynamo-log.js";

export interface DynamoDBStorageOptions {
	/** DynamoDB client for the table's region. Give it bounded timeouts (see the README). */
	readonly client: DynamoDBClient;
	/** S3 client for the bucket's region; used only for batch bodies over 350 KB and their cleanup. */
	readonly s3: S3Client;
	/** Table with a string partition key `pk` and string sort key `sk`. */
	readonly table: string;
	/** Bucket for large batch bodies. */
	readonly bucket: string;
	/** The pi-durable session: one partition of the table. */
	readonly sessionId: string;
	/** Key prefix for large bodies in `bucket`; default "batches/". Match the bucket's lifecycle rule to it. */
	readonly prefix?: string;
	/**
	 * Expiry in epoch seconds, written on every item and every large body this storage stores (DynamoDB TTL attribute
	 * `ttl`). Give every writer of a session the same value, for example the session's start plus your retention.
	 * Once the earliest ttl on a session's items has passed, open throws SessionExpired.
	 */
	readonly ttl?: number;
	/** A viewer: never claims the session, never writes; `commit()` throws StorageReadOnly. */
	readonly readOnly?: boolean;
	/**
	 * The host's name for this writer, kept in its claim markers for diagnosis (for example the runtime session id).
	 * A per-open random suffix from crypto.getRandomValues is always added, so two writers never share an identity,
	 * even when they pass the same value.
	 */
	readonly writerId?: string;
	/** How long one commit keeps retrying transient failures before throwing AppendOutcomeUnknown; default 15,000 ms. */
	readonly commitTimeoutMs?: number;
	/** How long open keeps trying to claim and read the session before throwing; default 20,000 ms. */
	readonly claimTimeoutMs?: number;
}

export interface OpenStats {
	/** Items read (batches and claim markers). */
	readonly items: number;
	readonly batches: number;
	/** Leftover holes from an interrupted claim that this open filled. */
	readonly holesFilled: number;
	readonly claimMs: number;
	readonly readMs: number;
	readonly replayMs: number;
}

const DEFAULT_PREFIX = "batches/";
const DEFAULT_COMMIT_TIMEOUT_MS = 15_000;
const DEFAULT_CLAIM_TIMEOUT_MS = 20_000;
const MAX_WRITER_ID_LENGTH = 200;

/** The MemoryStorage behind each storage, for the test-only fingerprint in testing.ts. */
export const memoryOf = new WeakMap<DynamoDBStorage, MemoryStorage>();

function positive(name: string, value: number | undefined, fallback: number): number {
	if (value === undefined) return fallback;
	if (!Number.isFinite(value) || value <= 0) throw new RangeError(`${name} must be a positive number of milliseconds`);
	return value;
}

function checkOptions(options: DynamoDBStorageOptions): void {
	for (const name of ["table", "bucket", "sessionId"] as const) {
		if (typeof options[name] !== "string" || options[name] === "") throw new TypeError(`${name} must be a non-empty string`);
	}
	if (options.ttl !== undefined && (!Number.isSafeInteger(options.ttl) || options.ttl <= 0)) {
		throw new RangeError("ttl must be a positive whole number of epoch seconds");
	}
	if (options.writerId !== undefined && (options.writerId === "" || options.writerId.length > MAX_WRITER_ID_LENGTH)) {
		throw new RangeError(`writerId must be 1 to ${MAX_WRITER_ID_LENGTH} characters`);
	}
}

/**
 * Opens a session. A writer (the default) first claims it, which makes the next commit of any older writer of the same
 * session throw WriterFenced, then reads and replays every stored batch.
 */
export async function openDynamoDBStorage(options: DynamoDBStorageOptions): Promise<DynamoDBStorage> {
	checkOptions(options);
	const log = new DynamoLog({
		client: options.client,
		s3: options.s3,
		table: options.table,
		bucket: options.bucket,
		prefix: options.prefix ?? DEFAULT_PREFIX,
		sessionId: options.sessionId,
		ttl: options.ttl,
		owner: `${options.writerId ?? "writer"}/${nonce()}`,
		commitTimeoutMs: positive("commitTimeoutMs", options.commitTimeoutMs, DEFAULT_COMMIT_TIMEOUT_MS),
		claimTimeoutMs: positive("claimTimeoutMs", options.claimTimeoutMs, DEFAULT_CLAIM_TIMEOUT_MS),
	});
	const readOnly = options.readOnly === true;
	const claimStart = performance.now();
	// A writer needs the SDK signing step its commit-deadline check is attached after; refuse before writing anything.
	if (!readOnly && !hasSigningStep(options.client)) throw unsupportedClient();
	if (!readOnly) await log.claim();
	const readStart = performance.now();
	const read = await log.read(readOnly ? "reader" : "writer");
	const replayStart = performance.now();
	const memory = new MemoryStorage();
	for (const batch of read.batches) {
		let prepared: ReturnType<MemoryStorage["prepareCommit"]>;
		try {
			prepared = memory.prepareCommit(batch.writes, batch.seq);
		} catch (error) {
			throw new LogCorrupt(`Session ${options.sessionId}: stored batch seq ${batch.seq} does not replay`, { cause: error });
		}
		prepared.apply();
	}
	const end = performance.now();
	return new DynamoDBStorage(memory, log, readOnly, read.lastSeq + 1, {
		items: read.items,
		batches: read.batches.length,
		holesFilled: read.holesFilled,
		claimMs: readStart - claimStart,
		readMs: replayStart - readStart,
		replayMs: end - replayStart,
	});
}

export class DynamoDBStorage implements Storage {
	readonly openStats: OpenStats;
	readonly #memory: MemoryStorage;
	readonly #log: DynamoLog;
	readonly #readOnly: boolean;
	#nextSeq: number;
	#barrier: Promise<void> = Promise.resolve();
	#failure: unknown;
	#closed = false;

	/** Use openDynamoDBStorage(). */
	constructor(memory: MemoryStorage, log: DynamoLog, readOnly: boolean, nextSeq: number, openStats: OpenStats) {
		this.#memory = memory;
		this.#log = log;
		this.#readOnly = readOnly;
		this.#nextSeq = nextSeq;
		this.openStats = openStats;
		memoryOf.set(this, memory);
	}

	get sessionId(): string {
		return this.#log.sessionId;
	}

	/** The seq of this writer's lowest claim marker (it grows with every new writer); undefined when read-only. */
	get epoch(): number | undefined {
		return this.#readOnly ? undefined : this.#log.epoch;
	}

	commit(
		batches: readonly (readonly StorageWrite[])[],
		receive: (index: number, seq: Seq) => void,
		_context: Context,
	): Promise<CommitResult> {
		const run = this.#commit(batches, receive, this.#barrier);
		this.#barrier = run.then(
			() => undefined,
			() => undefined,
		);
		return run;
	}

	async #commit(
		batches: readonly (readonly StorageWrite[])[],
		receive: (index: number, seq: Seq) => void,
		previous: Promise<void>,
	): Promise<CommitResult> {
		await previous;
		this.#assertUsable();
		if (this.#readOnly) throw new StorageReadOnly(`Session ${this.sessionId} is open read-only`);

		// Check and apply each batch against the state the earlier ones left; MemoryStorage refuses without changing state.
		const logged: LoggedBatch[] = [];
		let refused: { error: unknown } | undefined;
		for (const writes of batches) {
			let prepared: ReturnType<MemoryStorage["prepareCommit"]>;
			try {
				prepared = this.#memory.prepareCommit(writes, this.#nextSeq as Seq);
			} catch (error) {
				refused = { error };
				break;
			}
			prepared.apply();
			this.#nextSeq = prepared.seq + 1;
			logged.push({ seq: prepared.seq, writes: prepared.writes });
		}

		if (logged.length > 0) {
			let durable = 0;
			try {
				await this.#log.append(logged, (count) => {
					durable = count;
				});
			} catch (error) {
				// Memory now holds batches the table may not: nothing this instance serves can be trusted any more.
				this.#failure = error;
				for (let index = 0; index < durable; index++) receive(index, (logged[index] as LoggedBatch).seq);
				throw error;
			}
			for (const [index, batch] of logged.entries()) receive(index, batch.seq);
		}
		return refused === undefined
			? { kind: "stored", stored: logged.length }
			: { kind: "refused", stored: logged.length, refused: refused.error };
	}

	/** Waits until no commit is in flight; the caller then reads memory synchronously. */
	async #settled(): Promise<void> {
		for (;;) {
			const barrier = this.#barrier;
			await barrier;
			if (barrier === this.#barrier) break;
		}
		this.#assertUsable();
	}

	#assertUsable(): void {
		if (this.#closed) throw new Error(`Storage for session ${this.sessionId} is closed`);
		if (this.#failure !== undefined) {
			throw new StoragePoisoned(`Storage for session ${this.sessionId} failed a commit earlier; reopen it`, { cause: this.#failure });
		}
	}

	async mintId<I extends Id<string>>(): Promise<I> {
		this.#assertUsable();
		return this.#memory.mintId<I>();
	}

	async conversation(id: ConversationId, context: Context): Promise<ConversationRecord | undefined> {
		await this.#settled();
		return this.#memory.conversation(id, context);
	}

	async scanConversations(
		query: ConversationQuery,
		limit: number,
		cursor: Cursor | undefined,
		context: Context,
	): Promise<Page<ConversationRecord, Cursor>> {
		await this.#settled();
		return this.#memory.scanConversations(query, limit, cursor, context);
	}

	entry(id: EntryId, context: Context): Promise<{ readonly entry: EntryRecord; readonly commitSeq: Seq } | undefined>;
	entry(
		conversationId: ConversationId,
		id: EntryId,
		context: Context,
	): Promise<{ readonly entry: EntryRecord; readonly commitSeq: Seq } | undefined>;
	async entry(
		first: EntryId | ConversationId,
		second: EntryId | Context,
		third?: Context,
	): Promise<{ readonly entry: EntryRecord; readonly commitSeq: Seq } | undefined> {
		await this.#settled();
		if (third === undefined) return this.#memory.entry(first as EntryId, second as Context);
		return this.#memory.entry(first as ConversationId, second as EntryId, third);
	}

	async findLatestHeadMarker(
		conversationId: ConversationId,
		atOrBeforeEntryId: EntryId | undefined,
		context: Context,
	): Promise<(EntryRecord & { readonly head: EntryId }) | undefined> {
		await this.#settled();
		return this.#memory.findLatestHeadMarker(conversationId, atOrBeforeEntryId, context);
	}

	async scanEntries(query: EntryQuery, limit: number, cursor: Cursor | undefined, context: Context): Promise<Page<EntryRecord, Cursor>> {
		await this.#settled();
		return this.#memory.scanEntries(query, limit, cursor, context);
	}

	async task(id: TaskId, context: Context): Promise<StoredTask | undefined> {
		await this.#settled();
		return this.#memory.task(id, context);
	}

	async scanTasks(query: TaskQuery, limit: number, cursor: Cursor | undefined, context: Context): Promise<Page<StoredTask, Cursor>> {
		await this.#settled();
		return this.#memory.scanTasks(query, limit, cursor, context);
	}

	async submission(id: SubmissionId, context: Context): Promise<SubmissionRecord | undefined> {
		await this.#settled();
		return this.#memory.submission(id, context);
	}

	async scanSubmissions(
		query: SubmissionQuery,
		limit: number,
		cursor: Cursor | undefined,
		context: Context,
	): Promise<Page<SubmissionRecord, Cursor>> {
		await this.#settled();
		return this.#memory.scanSubmissions(query, limit, cursor, context);
	}

	async submissionByRequest(conversationId: ConversationId, requestId: string, context: Context): Promise<SubmissionRecord | undefined> {
		await this.#settled();
		return this.#memory.submissionByRequest(conversationId, requestId, context);
	}

	async findDocument(address: DocumentAddress, at: DocumentPoint, context: Context): Promise<DocumentRecord | undefined> {
		await this.#settled();
		return this.#memory.findDocument(address, at, context);
	}

	async document(id: DocumentId, at: DocumentPoint, context: Context): Promise<StoredDocument | undefined> {
		await this.#settled();
		return this.#memory.document(id, at, context);
	}

	async scanDocuments(
		query: DocumentQuery,
		limit: number,
		cursor: Cursor | undefined,
		context: Context,
	): Promise<Page<DocumentRecord, Cursor>> {
		await this.#settled();
		return this.#memory.scanDocuments(query, limit, cursor, context);
	}

	async close(context: Context): Promise<void> {
		if (this.#closed) return;
		await this.#barrier;
		this.#closed = true;
		await this.#memory.close(context);
	}
}
