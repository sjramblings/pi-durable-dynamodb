// One chat turn on a pi-durable Harness stored in DynamoDB, then a reopen that restores it.
// Run: TABLE_NAME=... BUCKET_NAME=... SESSION_ID=... AWS_REGION=... node examples/minimal.ts
// The model is pi-ai's scripted faux provider, so this runs without model access; use your own provider in its place.
import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { S3Client } from "@aws-sdk/client-s3";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { fauxAssistantMessage, fauxProvider } from "@earendil-works/pi-ai";
import { createModels } from "@earendil-works/pi-ai/models";
import { createRegistry, Harness } from "@earendil-works/pi-durable";
import { openDynamoDBStorage } from "@sjramblings/pi-durable-dynamodb";

const context = BACKGROUND_CONTEXT;
const table = process.env.TABLE_NAME;
const bucket = process.env.BUCKET_NAME;
const sessionId = process.env.SESSION_ID;
if (!table || !bucket || !sessionId) throw new Error("set TABLE_NAME, BUCKET_NAME and SESSION_ID");

// Bounded timeouts, so a stalled request fails and is retried instead of hanging a commit.
const requestHandler = { connectionTimeout: 3_000, requestTimeout: 10_000 };
const client = new DynamoDBClient({ requestHandler });
const s3 = new S3Client({ requestHandler });

const faux = fauxProvider();
const models = createModels();
models.setProvider(faux.provider);
const model = faux.getModel();

// Expire the session's items and large bodies 30 days after it starts (DynamoDB TTL and the bucket's lifecycle rule).
// A session keeps one ttl: fix it when the session starts, keep it with your session record, pass it on every open.
const ttl = Math.floor(Date.now() / 1000) + 30 * 24 * 3600;

async function openHarness(): Promise<Harness> {
	const storage = await openDynamoDBStorage({ client, s3, table: table as string, bucket: bucket as string, sessionId: sessionId as string, ttl });
	return Harness.open(storage, { models, registry: createRegistry() }, context);
}

// First process: one turn.
const harness = await openHarness();
const root = await harness.root(context, { agent: { model: { provider: model.provider, modelId: model.id } } });
faux.appendResponses([fauxAssistantMessage("Stored in DynamoDB.")]);
const submission = await root.submit({ type: "input", content: "Where are you stored?" }, context);
await submission.wait(context);
const lastAnswer = async (conversation: typeof root): Promise<string> => {
	const page = await conversation.entries({ order: "descending" }, 10, undefined, context);
	const answer = page.items.find((entry) => entry.kind === "pi.assistant");
	return JSON.stringify((answer as { model?: unknown } | undefined)?.model ?? null);
};
console.log(`answer: ${await lastAnswer(root)}`);
await harness.close(context);

// A later process (or another microVM): reopen and read the same conversation back.
const again = await openHarness();
const restored = await again.root(context);
console.log(`restored: ${await lastAnswer(restored)}`);
await again.close(context);
