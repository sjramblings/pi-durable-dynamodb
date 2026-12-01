// Behaviour of the storage over the in-process doubles: the fence, retries and unknown outcomes, holes, expiry, large
// bodies and their cleanup, group commits, read-only opens and option checks.
import { describe, expect, test } from "bun:test";
import { randomBytes } from "node:crypto";
import {
	type AttributeValue,
	InternalServerError,
	PutItemCommand,
	QueryCommand,
	TransactWriteItemsCommand,
} from "@aws-sdk/client-dynamodb";
import { PutObjectCommand, S3ServiceException } from "@aws-sdk/client-s3";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { type EntryId, ROOT_CONVERSATION_ID, type StorageWrite } from "@earendil-works/pi-durable";
import { commitWrites } from "@earendil-works/pi-durable/testing";
import { commitSk, INLINE_MAX_BYTES } from "../../src/dynamo-log.js";
import { openDynamoDBStorage, sweepSpill } from "../../src/index.js";
import { storageFingerprint } from "../../src/testing.js";
import { FakeDynamo, FakeS3 } from "../support/fake-aws.js";

const context = BACKGROUND_CONTEXT;
type Item = Record<string, AttributeValue>;

function setup() {
	const dynamo = new FakeDynamo();
	const s3 = new FakeS3();
	const base = { client: dynamo.client, s3: s3.client, table: "table", bucket: "bucket", sessionId: "s" };
	const items = (): Item[] =>
		[...dynamo.items.values()].filter((item) => item.pk?.S === "s").sort((a, b) => Number(a.seq?.N) - Number(b.seq?.N));
	return { dynamo, s3, base, items };
}

const root: StorageWrite = { type: "conversation", value: { id: ROOT_CONVERSATION_ID } };
const message = (id: EntryId, text = "hello"): StorageWrite => ({
	type: "entry",
	value: { id, conversationId: ROOT_CONVERSATION_ID, kind: "message", text } as never,
});
const bulk = (bytes: number): string => randomBytes(Math.ceil((bytes * 3) / 4)).toString("base64").slice(0, bytes);
/** Base64 text gzips to about three quarters of its size; this stays above the inline limit after compression. */
const LARGE = Math.ceil(INLINE_MAX_BYTES * 1.6);
/** A service error of the shape the SDK throws for a definitive client-side refusal. */
const clientFault = (name: string, message: string): Error =>
	Object.assign(new Error(message), { name, $fault: "client", $metadata: { httpStatusCode: 400 } });
const errorOf = (promise: Promise<unknown>): Promise<Error | undefined> =>
	promise.then(
		() => undefined,
		(error: unknown) => error as Error,
	);

describe("claim and fence", () => {
	test("a writer claims a window of markers and commits after it", async () => {
		const { base, items } = setup();
		const storage = await openDynamoDBStorage(base);
		expect(storage.epoch).toBe(1);
		await commitWrites(storage, [root], context);
		const kinds = items().map((item) => item.kind?.S);
		expect(kinds).toEqual([...Array(8).fill("claim"), "batch"]);
		expect(items().at(-1)?.seq?.N).toBe("9");
	});

	test("a second opener fences the first: its next commit throws WriterFenced and stores nothing", async () => {
		const { base, items } = setup();
		const first = await openDynamoDBStorage(base);
		await commitWrites(first, [root], context);
		const second = await openDynamoDBStorage(base);
		expect(second.epoch).toBeGreaterThan(first.epoch as number);
		const before = items().length;
		const error = await errorOf(commitWrites(first, [message(await first.mintId<EntryId>())], context));
		expect(error?.name).toBe("WriterFenced");
		expect(items()).toHaveLength(before);
		await expect(first.conversation(ROOT_CONVERSATION_ID, context)).rejects.toThrow("failed a commit earlier");
		await commitWrites(second, [message(await second.mintId<EntryId>())], context);
	});

	test("a claim whose window is fully taken widens it and retries", async () => {
		const { dynamo, base } = setup();
		// Every marker put of the first window finds its seq taken (as if a busy writer filled it).
		let firstWindow = true;
		dynamo.onSend = (command) => {
			if (command instanceof PutItemCommand && command.input.Item?.kind?.S === "claim" && firstWindow) {
				const seq = Number(command.input.Item?.seq?.N);
				dynamo.items.set(`s\u0000${commitSk(seq)}`, { pk: { S: "s" }, sk: { S: commitSk(seq) }, seq: { N: String(seq) }, kind: { S: "claim" }, owner: { S: "other" }, w0: { N: "1" }, w1: { N: "8" } });
				if (seq === 8) firstWindow = false;
			}
			return undefined;
		};
		const storage = await openDynamoDBStorage(base);
		expect(storage.epoch).toBe(9);
	});

	test("a definitive error during the claim fails the open with ClaimFailed", async () => {
		const { dynamo, base } = setup();
		dynamo.onSend = (command) =>
			command instanceof PutItemCommand ? { before: clientFault("ValidationException", "bad item") } : undefined;
		expect((await errorOf(openDynamoDBStorage(base)))?.name).toBe("ClaimFailed");
	});

	/** Holds the first full read of the log (a Query without Limit) until the returned release is called. */
	function holdFirstRead(dynamo: FakeDynamo): { held: () => boolean; release: () => void } {
		let release: () => void = () => undefined;
		const gate = new Promise<void>((resolve) => {
			release = resolve;
		});
		let held = false;
		dynamo.onSend = (command) => {
			if (held || !(command instanceof QueryCommand) || command.input.Limit !== undefined) return undefined;
			held = true;
			return { pause: gate };
		};
		return { held: () => held, release };
	}

	test("an opener held between its claim and its read refuses when a newer writer claimed meanwhile", async () => {
		const { dynamo, base, items } = setup();
		const seed = await openDynamoDBStorage(base);
		await commitWrites(seed, [root], context);
		const hold = holdFirstRead(dynamo);
		const older = errorOf(openDynamoDBStorage({ ...base, writerId: "older" }));
		while (!hold.held()) await new Promise((resolve) => setTimeout(resolve, 1));
		const newer = await openDynamoDBStorage({ ...base, writerId: "newer" });
		await commitWrites(newer, [message(await newer.mintId<EntryId>(), "from newer")], context);
		hold.release();
		expect((await older)?.name).toBe("WriterFenced");
		await commitWrites(newer, [message(await newer.mintId<EntryId>(), "newer again")], context);
		const newerLowest = Math.min(
			...items().filter((item) => item.owner?.S?.startsWith("newer/")).map((item) => Number(item.seq?.N)),
		);
		expect(items().filter((item) => item.owner?.S?.startsWith("older/") && Number(item.seq?.N) > newerLowest)).toEqual([]);
	});

	test("a newer claim window still being placed above this claim is never filled: the open refuses", async () => {
		const { dynamo, base, items } = setup();
		const seed = await openDynamoDBStorage(base);
		await commitWrites(seed, [root], context);
		const hold = holdFirstRead(dynamo);
		const opening = errorOf(openDynamoDBStorage({ ...base, writerId: "older" }));
		while (!hold.held()) await new Promise((resolve) => setTimeout(resolve, 1));
		// Another writer's window 18..25: only its marker on 19 has landed so far, so 18 is a hole above this claim (10..17).
		dynamo.items.set(`s\u0000${commitSk(19)}`, { pk: { S: "s" }, sk: { S: commitSk(19) }, seq: { N: "19" }, kind: { S: "claim" }, owner: { S: "newer/1" }, w0: { N: "18" }, w1: { N: "25" } });
		hold.release();
		expect((await opening)?.name).toBe("WriterFenced");
		expect(items().some((item) => item.seq?.N === "18")).toBe(false);
	});
});

describe("unknown outcomes", () => {
	test("a lost PutItem response is resolved by the retry finding its own item", async () => {
		const { dynamo, base, items } = setup();
		const storage = await openDynamoDBStorage(base);
		let lost = 0;
		dynamo.onSend = (command) =>
			command instanceof PutItemCommand && command.input.Item?.kind?.S === "batch" && lost++ === 0
				? { after: Object.assign(new Error("socket hang up"), { name: "TimeoutError" }) }
				: undefined;
		const receipts: number[] = [];
		expect(await storage.commit([[root]], (index) => receipts.push(index), context)).toEqual({ kind: "stored", stored: 1 });
		expect(receipts).toEqual([0]);
		expect(items().filter((item) => item.kind?.S === "batch")).toHaveLength(1);
	});

	test("a lost transaction response is resolved by resending with the same token", async () => {
		const { dynamo, base, items } = setup();
		const storage = await openDynamoDBStorage(base);
		await commitWrites(storage, [root], context);
		let lost = 0;
		const tokens: (string | undefined)[] = [];
		dynamo.onSend = (command) => {
			if (!(command instanceof TransactWriteItemsCommand)) return undefined;
			tokens.push(command.input.ClientRequestToken);
			return lost++ === 0 ? { after: new InternalServerError({ message: "lost", $metadata: {} }) } : undefined;
		};
		const ids = [await storage.mintId<EntryId>(), await storage.mintId<EntryId>()];
		const result = await storage.commit(ids.map((id) => [message(id)]), () => undefined, context);
		expect(result).toEqual({ kind: "stored", stored: 2 });
		expect(tokens).toHaveLength(2);
		expect(tokens[0]).toBe(tokens[1]);
		expect(items().filter((item) => item.kind?.S === "batch")).toHaveLength(3);
	});

	test("when every attempt is lost the commit throws AppendOutcomeUnknown and poisons the storage", async () => {
		const { dynamo, base } = setup();
		const storage = await openDynamoDBStorage({ ...base, commitTimeoutMs: 200 });
		dynamo.onSend = (command) =>
			command instanceof PutItemCommand ? { after: Object.assign(new Error("socket hang up"), { name: "TimeoutError" }) } : undefined;
		const receipts: number[] = [];
		const error = await errorOf(storage.commit([[root]], (index) => receipts.push(index), context));
		expect(error?.name).toBe("AppendOutcomeUnknown");
		expect(receipts).toEqual([]);
		expect((await errorOf(storage.mintId()))?.name).toBe("StoragePoisoned");
		dynamo.onSend = undefined;
		const reopened = await openDynamoDBStorage({ ...base, readOnly: true });
		expect(await reopened.conversation(ROOT_CONVERSATION_ID, context)).toBeDefined();
	});

	test("a definitive refusal throws AppendFailed", async () => {
		const { dynamo, base } = setup();
		const storage = await openDynamoDBStorage(base);
		dynamo.onSend = (command) =>
			command instanceof PutItemCommand ? { before: clientFault("ValidationException", "too large") } : undefined;
		expect((await errorOf(commitWrites(storage, [root], context)))?.name).toBe("AppendFailed");
	});
});

describe("holes", () => {
	test("a hole inside a recorded claim window is filled by a writer and skipped by a reader", async () => {
		const { dynamo, base, items } = setup();
		const storage = await openDynamoDBStorage(base);
		await commitWrites(storage, [root], context);
		await storage.close(context);
		// An opener killed mid-claim: markers 11 and 13 of its window 10..17 landed, 10 and 12 did not.
		for (const seq of [11, 13]) {
			dynamo.items.set(`s\u0000${commitSk(seq)}`, { pk: { S: "s" }, sk: { S: commitSk(seq) }, seq: { N: String(seq) }, kind: { S: "claim" }, owner: { S: "dead" }, w0: { N: "10" }, w1: { N: "17" } });
		}
		const reader = await openDynamoDBStorage({ ...base, readOnly: true });
		expect(await reader.conversation(ROOT_CONVERSATION_ID, context)).toBeDefined();
		const writer = await openDynamoDBStorage(base);
		expect(writer.openStats.holesFilled).toBe(2);
		const seqs = items().map((item) => Number(item.seq?.N));
		expect(seqs).toEqual(Array.from({ length: seqs.length }, (_, index) => index + 1));
	});

	test("a missing seq outside any claim window is refused as corrupt", async () => {
		const { dynamo, base } = setup();
		const storage = await openDynamoDBStorage(base);
		await commitWrites(storage, [root], context);
		await commitWrites(storage, [message(await storage.mintId<EntryId>())], context);
		dynamo.items.delete(`s\u0000${commitSk(9)}`);
		for (const readOnly of [false, true]) {
			expect((await errorOf(openDynamoDBStorage({ ...base, readOnly })))?.name).toBe("LogCorrupt");
		}
	});
});

describe("retention", () => {
	test("ttl is written on every item and spilled object; an expired session is refused", async () => {
		const { s3, base, items } = setup();
		const ttl = Math.floor(Date.now() / 1000) + 60;
		const storage = await openDynamoDBStorage({ ...base, ttl });
		await commitWrites(storage, [root], context);
		await commitWrites(storage, [message(await storage.mintId<EntryId>(), bulk(LARGE))], context);
		expect(items().every((item) => item.ttl?.N === String(ttl))).toBe(true);
		expect([...s3.objects.values()].map((object) => object.metadata.ttl)).toEqual([String(ttl)]);
		await storage.close(context);
		// Time passes: the session's ttl is now behind us (some items may already be gone).
		for (const item of items()) item.ttl = { N: String(Math.floor(Date.now() / 1000) - 1) };
		for (const readOnly of [false, true]) {
			expect((await errorOf(openDynamoDBStorage({ ...base, readOnly })))?.name).toBe("SessionExpired");
		}
	});

	test("bodies of a fenced commit are deleted; a failed S3 write stores nothing", async () => {
		const { s3, base, items } = setup();
		const first = await openDynamoDBStorage(base);
		await commitWrites(first, [root], context);
		await openDynamoDBStorage(base);
		expect((await errorOf(commitWrites(first, [message(await first.mintId<EntryId>(), bulk(LARGE))], context)))?.name).toBe(
			"WriterFenced",
		);
		expect(s3.objects.size).toBe(0);

		const writer = await openDynamoDBStorage(base);
		const before = items().length;
		s3.onSend = (command) =>
			command instanceof PutObjectCommand
				? { before: new S3ServiceException({ name: "AccessDenied", $fault: "client", message: "denied", $metadata: {} }) }
				: undefined;
		expect((await errorOf(commitWrites(writer, [message(await writer.mintId<EntryId>(), bulk(LARGE))], context)))?.name).toBe(
			"AppendFailed",
		);
		expect(items()).toHaveLength(before);
		expect(s3.objects.size).toBe(0);
	});

	test("sweepSpill keeps referenced and young objects and deletes old orphans", async () => {
		const { s3, base } = setup();
		const storage = await openDynamoDBStorage(base);
		await commitWrites(storage, [root], context);
		await commitWrites(storage, [message(await storage.mintId<EntryId>(), bulk(LARGE))], context);
		const referenced = [...s3.objects.keys()][0] as string;
		s3.objects.set("bucket/batches/s/orphan-old", { body: new Uint8Array([1]), metadata: {}, lastModified: new Date(Date.now() - 7_200_000) });
		s3.objects.set("bucket/batches/s/orphan-new", { body: new Uint8Array([1]), metadata: {}, lastModified: new Date() });
		for (const object of s3.objects.values()) if (object.metadata.ttl === undefined) object.lastModified ??= new Date();
		(s3.objects.get(referenced) as { lastModified: Date }).lastModified = new Date(Date.now() - 7_200_000);
		const result = await sweepSpill({ ...base });
		expect(result).toEqual({ scanned: 3, referenced: 1, deleted: ["batches/s/orphan-old"] });
	});
});

describe("large bodies and group commits", () => {
	test("a body over the inline limit is spilled to S3 and read back intact; a checksum mismatch is corrupt", async () => {
		const { s3, base, items } = setup();
		const storage = await openDynamoDBStorage(base);
		await commitWrites(storage, [root], context);
		const id = await storage.mintId<EntryId>();
		const text = bulk(LARGE);
		await commitWrites(storage, [message(id, text)], context);
		expect(items().at(-1)?.s3Key?.S).toStartWith("batches/s/");
		const reopened = await openDynamoDBStorage({ ...base, readOnly: true });
		expect(((await reopened.entry(id, context))?.entry as unknown as { text: string }).text).toBe(text);
		const object = [...s3.objects.values()][0];
		object?.body.set([0], 20);
		expect((await errorOf(openDynamoDBStorage({ ...base, readOnly: true })))?.name).toBe("LogCorrupt");
	});

	test("250 batches in one call are stored as three transactions, each prefix receipted", async () => {
		const { dynamo, base } = setup();
		const storage = await openDynamoDBStorage(base);
		await commitWrites(storage, [root], context);
		const ids: EntryId[] = [];
		for (let index = 0; index < 250; index++) ids.push(await storage.mintId<EntryId>());
		const receipts: number[] = [];
		const result = await storage.commit(ids.map((id) => [message(id)]), (index) => receipts.push(index), context);
		expect(result).toEqual({ kind: "stored", stored: 250 });
		expect(receipts).toEqual(ids.map((_, index) => index));
		expect(dynamo.sent.filter((command) => command instanceof TransactWriteItemsCommand)).toHaveLength(3);
		const reopened = await openDynamoDBStorage({ ...base, readOnly: true });
		expect(storageFingerprint(reopened)).toBe(storageFingerprint(storage));
	});
});

describe("read-only and options", () => {
	test("a read-only open writes nothing and refuses commits", async () => {
		const { dynamo, base } = setup();
		const reader = await openDynamoDBStorage({ ...base, readOnly: true });
		expect(reader.epoch).toBeUndefined();
		expect(dynamo.items.size).toBe(0);
		expect((await errorOf(commitWrites(reader, [root], context)))?.name).toBe("StorageReadOnly");
	});

	test("bad options are refused before any request", async () => {
		const { dynamo, base } = setup();
		for (const bad of [{ table: "" }, { sessionId: "" }, { ttl: 1.5 }, { ttl: -1 }, { writerId: "" }, { commitTimeoutMs: 0 }]) {
			expect(await errorOf(openDynamoDBStorage({ ...base, ...bad }))).toBeInstanceOf(Error);
		}
		expect(dynamo.sent).toHaveLength(0);
	});
});
