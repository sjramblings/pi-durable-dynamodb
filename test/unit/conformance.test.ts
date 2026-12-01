// pi-durable's own storage conformance suite over the in-process doubles, with a read-only reopen after every case
// that must replay to the same state. The same suite runs against a real table in test/aws/.
import { describe, expect, it } from "bun:test";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { registerStorageConformance } from "@earendil-works/pi-durable/testing";
import { openDynamoDBStorage } from "../../src/index.js";
import { storageFingerprint } from "../../src/testing.js";
import { FakeDynamo, FakeS3 } from "../support/fake-aws.js";

const dynamo = new FakeDynamo();
const s3 = new FakeS3();
const base = { client: dynamo.client, s3: s3.client, table: "table", bucket: "bucket" };
let cases = 0;

registerStorageConformance({ describe, expect: expect as never, it }, "DynamoDBStorage (in-process doubles)", async (use) => {
	const sessionId = `conformance-${++cases}`;
	const storage = await openDynamoDBStorage({ ...base, sessionId });
	let before: string | undefined;
	try {
		await use(storage);
		before = storageFingerprint(storage);
	} finally {
		await storage.close(BACKGROUND_CONTEXT);
	}
	const reopened = await openDynamoDBStorage({ ...base, sessionId, readOnly: true });
	expect(storageFingerprint(reopened)).toBe(before as string);
	await reopened.close(BACKGROUND_CONTEXT);
});
