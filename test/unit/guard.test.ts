// The commit-deadline guard: which clients it can be attached to, and how a failure that hides earlier SDK attempts is
// reported.
import { expect, test } from "bun:test";
import { randomBytes } from "node:crypto";
import { DynamoDBClient, PutItemCommand, TransactWriteItemsCommand } from "@aws-sdk/client-dynamodb";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { type EntryId, ROOT_CONVERSATION_ID, type StorageWrite } from "@earendil-works/pi-durable";
import { commitWrites } from "@earendil-works/pi-durable/testing";
import { hasSigningStep, INLINE_MAX_BYTES } from "../../src/dynamo-log.js";
import { openDynamoDBStorage } from "../../src/index.js";
import { FakeDynamo, FakeS3 } from "../support/fake-aws.js";

const context = BACKGROUND_CONTEXT;
const large = (id: EntryId): StorageWrite => ({
	type: "entry",
	value: { id, conversationId: ROOT_CONVERSATION_ID, kind: "tool-output", text: randomBytes(INLINE_MAX_BYTES).toString("base64") } as never,
});
/** What the SDK surfaces when its own retry of an applied-but-unanswered attempt meets the deadline check. */
const deadlineAfterSdkRetry = (): Error =>
	Object.assign(new Error("the commit deadline passed before the request was sent"), { name: "CommitDeadlinePassed", $metadata: { attempts: 2 } });

test("a real DynamoDBClient has the signing step; one without it does not", () => {
	const client = new DynamoDBClient({ region: "us-east-1", credentials: { accessKeyId: "x", secretAccessKey: "y" } });
	expect(hasSigningStep(client)).toBe(true);
	client.middlewareStack.remove("httpSigningMiddleware");
	expect(hasSigningStep(client)).toBe(false);
	expect(hasSigningStep({} as DynamoDBClient)).toBe(false);
});

for (const shape of ["single", "group"] as const) {
	test(`a deadline stop after an SDK-internal retry is an unknown outcome and keeps the bodies (${shape} commit)`, async () => {
		const dynamo = new FakeDynamo();
		const s3 = new FakeS3();
		const storage = await openDynamoDBStorage({ client: dynamo.client, s3: s3.client, table: "t", bucket: "b", sessionId: "s" });
		await commitWrites(storage, [{ type: "conversation", value: { id: ROOT_CONVERSATION_ID } }], context);
		const target = (command: object): boolean =>
			shape === "single" ? command instanceof PutItemCommand && command.input.Item?.kind?.S === "batch" : command instanceof TransactWriteItemsCommand;
		dynamo.onSend = (command) => (target(command) ? { after: deadlineAfterSdkRetry() } : undefined);
		const ids = shape === "single" ? [await storage.mintId<EntryId>()] : [await storage.mintId<EntryId>(), await storage.mintId<EntryId>()];
		const error = await storage.commit(ids.map((id) => [large(id)]), () => undefined, context).then(
			() => undefined,
			(thrown: unknown) => thrown as Error,
		);
		expect(error?.name).toBe("AppendOutcomeUnknown");
		expect(error?.message).toContain("CommitDeadlinePassed");
		expect(s3.objects.size).toBe(ids.length);
	});
}
