// pi-durable's storage conformance suite against your own table and bucket, with a read-only reopen after every case.
// Skipped unless PI_DURABLE_DDB_TABLE, PI_DURABLE_DDB_BUCKET and AWS_REGION are set; credentials come from the default
// provider chain (AWS_PROFILE works). Each case writes one small session; set a TTL on the table to clean them up.
import { describe, expect, it } from "bun:test";
import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { S3Client } from "@aws-sdk/client-s3";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { registerStorageConformance } from "@earendil-works/pi-durable/testing";
import { openDynamoDBStorage } from "../../src/index.js";
import { nonce } from "../../src/nonce.js";
import { storageFingerprint } from "../../src/testing.js";

const table = process.env.PI_DURABLE_DDB_TABLE;
const bucket = process.env.PI_DURABLE_DDB_BUCKET;
const configured = Boolean(table && bucket && process.env.AWS_REGION);

describe.skipIf(!configured)("against a real table", () => {
	const requestHandler = { connectionTimeout: 3_000, requestTimeout: 10_000 };
	const base = {
		client: new DynamoDBClient({ requestHandler }),
		s3: new S3Client({ requestHandler }),
		table: table as string,
		bucket: bucket as string,
	};
	const run = nonce(8);
	let cases = 0;
	const timed = (name: string, test: () => Promise<void>) => it(name, test, 60_000);
	registerStorageConformance({ describe, expect: expect as never, it: timed }, "DynamoDBStorage", async (use) => {
		const sessionId = `conformance/${run}/${++cases}`;
		const storage = await openDynamoDBStorage({ ...base, sessionId, ttl: Math.floor(Date.now() / 1000) + 86_400 });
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
});
