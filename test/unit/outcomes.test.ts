// How failures are classified, and what a commit does with a body when an earlier attempt may have been applied or
// its deadline passed before the item could be written.
import { describe, expect, test } from "bun:test";
import { randomBytes } from "node:crypto";
import { type AttributeValue, PutItemCommand, TransactWriteItemsCommand } from "@aws-sdk/client-dynamodb";
import { PutObjectCommand } from "@aws-sdk/client-s3";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { type EntryId, ROOT_CONVERSATION_ID, type StorageWrite } from "@earendil-works/pi-durable";
import { commitWrites } from "@earendil-works/pi-durable/testing";
import { INLINE_MAX_BYTES } from "../../src/dynamo-log.js";
import { openDynamoDBStorage, sweepSpill } from "../../src/index.js";
import { classify } from "../../src/retry.js";
import { FakeDynamo, FakeS3 } from "../support/fake-aws.js";

const context = BACKGROUND_CONTEXT;
const root: StorageWrite = { type: "conversation", value: { id: ROOT_CONVERSATION_ID } };
const large = (id: EntryId): StorageWrite => ({
	type: "entry",
	value: { id, conversationId: ROOT_CONVERSATION_ID, kind: "tool-output", text: randomBytes(INLINE_MAX_BYTES).toString("base64") } as never,
});
const service = (name: string, status: number, attempts = 1): Error =>
	Object.assign(new Error(name), { name, $fault: status >= 500 ? "server" : "client", $metadata: { httpStatusCode: status, attempts } });
const network = (): Error => Object.assign(new Error("socket hang up"), { name: "Error", code: "ECONNRESET" });
const errorOf = (promise: Promise<unknown>): Promise<Error | undefined> =>
	promise.then(
		() => undefined,
		(error: unknown) => error as Error,
	);

describe("classify", () => {
	test.each([
		["a 4xx refusal", service("ValidationException", 400), { retry: false, mayHaveApplied: false }],
		["throttling", service("ThrottlingException", 400), { retry: true, mayHaveApplied: false }],
		["a 4xx after earlier SDK attempts", service("ExpiredTokenException", 400, 2), { retry: false, mayHaveApplied: true }],
		["a 5xx", service("InternalServerError", 500), { retry: true, mayHaveApplied: true }],
		["a socket error", network(), { retry: true, mayHaveApplied: true }],
		["a timeout", Object.assign(new Error("timed out"), { name: "TimeoutError" }), { retry: true, mayHaveApplied: true }],
		["a TypeError", new TypeError("x is undefined"), { retry: false, mayHaveApplied: false }],
		["an unknown error", new Error("something"), { retry: false, mayHaveApplied: true }],
	])("%s", (_label, error, expected) => {
		expect(classify(error)).toEqual(expected);
	});
});

describe("bodies after uncertain or late commits", () => {
	async function writer(commitTimeoutMs = 15_000) {
		const dynamo = new FakeDynamo();
		const s3 = new FakeS3();
		const storage = await openDynamoDBStorage({ client: dynamo.client, s3: s3.client, table: "t", bucket: "b", sessionId: "s", commitTimeoutMs });
		await commitWrites(storage, [root], context);
		return { dynamo, s3, storage };
	}
	const batchPut = (command: object): boolean => command instanceof PutItemCommand && command.input.Item?.kind?.S === "batch";

	test("a refusal after a possibly applied attempt is AppendOutcomeUnknown and keeps the body", async () => {
		const { dynamo, s3, storage } = await writer();
		let puts = 0;
		dynamo.onSend = (command) => (batchPut(command) ? (puts++ === 0 ? { after: network() } : { before: service("ExpiredTokenException", 400) }) : undefined);
		const error = await errorOf(commitWrites(storage, [large(await storage.mintId<EntryId>())], context));
		expect(error?.name).toBe("AppendOutcomeUnknown");
		expect(s3.objects.size).toBe(1);
		dynamo.onSend = undefined;
		const reopened = await openDynamoDBStorage({ client: dynamo.client, s3: s3.client, table: "t", bucket: "b", sessionId: "s", readOnly: true });
		expect(reopened.openStats.batches).toBe(2);
	});

	test("the same for a group commit", async () => {
		const { dynamo, s3, storage } = await writer();
		let sends = 0;
		dynamo.onSend = (command) =>
			command instanceof TransactWriteItemsCommand ? (sends++ === 0 ? { after: network() } : { before: service("AccessDeniedException", 400) }) : undefined;
		const ids = [await storage.mintId<EntryId>(), await storage.mintId<EntryId>()];
		const error = await errorOf(storage.commit(ids.map((id) => [large(id)]), () => undefined, context));
		expect(error?.name).toBe("AppendOutcomeUnknown");
		expect(s3.objects.size).toBe(2);
	});

	test("a commit whose deadline passes before its item is written fails AppendFailed, deletes the body and sends nothing", async () => {
		const { dynamo, s3, storage } = await writer(300);
		let release: () => void = () => undefined;
		s3.onSend = (command) =>
			command instanceof PutObjectCommand ? { pause: new Promise<void>((resolve) => { release = resolve; setTimeout(resolve, 500); }) } : undefined;
		const sentBefore = dynamo.sent.filter(batchPut).length;
		const error = await errorOf(commitWrites(storage, [large(await storage.mintId<EntryId>())], context));
		release();
		expect(error?.name).toBe("AppendFailed");
		expect(dynamo.sent.filter(batchPut).length).toBe(sentBefore);
		expect(s3.objects.size).toBe(0);
	});

	test("a TypeError fails the commit at once", async () => {
		const { dynamo, storage } = await writer(5_000);
		dynamo.onSend = (command) => (batchPut(command) ? { before: new TypeError("bad") } : undefined);
		const started = performance.now();
		expect((await errorOf(commitWrites(storage, [large(await storage.mintId<EntryId>())], context)))?.name).toBe("AppendFailed");
		expect(performance.now() - started).toBeLessThan(100);
	});
});

describe("sweep bounds and session ttl", () => {
	test("sweepSpill refuses a bound below commitTimeoutMs plus requestWindowMs", async () => {
		const dynamo = new FakeDynamo();
		const s3 = new FakeS3();
		const base = { client: dynamo.client, s3: s3.client, table: "t", bucket: "b", sessionId: "s" };
		expect(await errorOf(sweepSpill({ ...base, olderThanMs: 600_000 }))).toBeInstanceOf(RangeError);
		expect(await errorOf(sweepSpill({ ...base, olderThanMs: 999, commitTimeoutMs: 500, requestWindowMs: 500 }))).toBeInstanceOf(RangeError);
		expect(await sweepSpill({ ...base, olderThanMs: 1_000, commitTimeoutMs: 500, requestWindowMs: 500 })).toEqual({ scanned: 0, referenced: 0, deleted: [] });
		expect(dynamo.sent.length + s3.sent.length).toBe(2);
	});

	test("a writer must open a session with the ttl its items carry; readers need none", async () => {
		const dynamo = new FakeDynamo();
		const s3 = new FakeS3();
		const base = { client: dynamo.client, s3: s3.client, table: "t", bucket: "b", sessionId: "s" };
		const ttl = Math.floor(Date.now() / 1000) + 3_600;
		await commitWrites(await openDynamoDBStorage({ ...base, ttl }), [root], context);
		const items = (): Record<string, AttributeValue>[] => [...dynamo.items.values()];
		const before = items().length;
		expect(await errorOf(openDynamoDBStorage({ ...base, ttl: ttl + 1 }))).toBeInstanceOf(RangeError);
		expect(await errorOf(openDynamoDBStorage(base))).toBeInstanceOf(RangeError);
		expect(items()).toHaveLength(before);
		expect((await openDynamoDBStorage({ ...base, readOnly: true })).openStats.batches).toBe(1);
		expect((await openDynamoDBStorage({ ...base, ttl })).epoch).toBeGreaterThan(0);
	});
});
