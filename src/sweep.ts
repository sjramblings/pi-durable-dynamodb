// Cleanup of spilled bodies no item refers to. A commit removes the bodies of batches it knows were not stored; a body
// is left behind only when a commit's outcome stayed unknown (it may be referenced) or a process died between writing
// the body and its item. sweepSpill() removes those once they are old enough that no commit can still refer to them.

import { type AttributeValue, type DynamoDBClient, QueryCommand, type QueryCommandOutput } from "@aws-sdk/client-dynamodb";
import { DeleteObjectCommand, ListObjectsV2Command, type ListObjectsV2CommandOutput, type S3Client } from "@aws-sdk/client-s3";
import { spillPrefix } from "./dynamo-log.js";
import { retrying } from "./retry.js";

export interface SweepSpillOptions {
	readonly client: DynamoDBClient;
	readonly s3: S3Client;
	readonly table: string;
	readonly bucket: string;
	readonly sessionId: string;
	/** The storage's `prefix` option; default "batches/". */
	readonly prefix?: string;
	/**
	 * Only objects at least this old are deleted; default one hour. It must be at least `commitTimeoutMs` plus
	 * `requestWindowMs`: a writer never sends the item that points at a body once its commit deadline has passed (the
	 * check runs after signing), and AWS refuses a signed request older than the window, so no body older than that can
	 * still become referenced, even by a process paused mid-commit.
	 */
	readonly olderThanMs?: number;
	/** The writers' `commitTimeoutMs` (the largest any writer of the session uses); default 15,000. */
	readonly commitTimeoutMs?: number;
	/** How long after signing AWS still accepts a request; default 900,000 (15 minutes). */
	readonly requestWindowMs?: number;
}

export interface SweepSpillResult {
	/** Objects found under the session's spill prefix. */
	readonly scanned: number;
	/** Of those, objects an item refers to (always kept). */
	readonly referenced: number;
	/** Keys deleted. */
	readonly deleted: readonly string[];
}

const DEFAULT_OLDER_THAN_MS = 3_600_000;
const DEFAULT_COMMIT_TIMEOUT_MS = 15_000;
const DEFAULT_REQUEST_WINDOW_MS = 900_000;
const SWEEP_DEADLINE_MS = 60_000;

function nonNegative(name: string, value: number): number {
	if (!Number.isFinite(value) || value < 0) throw new RangeError(`${name} must be zero or more milliseconds`);
	return value;
}

export async function sweepSpill(options: SweepSpillOptions): Promise<SweepSpillResult> {
	const olderThanMs = nonNegative("olderThanMs", options.olderThanMs ?? DEFAULT_OLDER_THAN_MS);
	const commitTimeoutMs = nonNegative("commitTimeoutMs", options.commitTimeoutMs ?? DEFAULT_COMMIT_TIMEOUT_MS);
	const requestWindowMs = nonNegative("requestWindowMs", options.requestWindowMs ?? DEFAULT_REQUEST_WINDOW_MS);
	if (olderThanMs < commitTimeoutMs + requestWindowMs) {
		throw new RangeError(
			`olderThanMs (${olderThanMs}) must be at least commitTimeoutMs plus requestWindowMs (${commitTimeoutMs + requestWindowMs}): a younger body can still become referenced`,
		);
	}
	const started = Date.now();
	const deadline = started + SWEEP_DEADLINE_MS;
	const prefix = spillPrefix(options.prefix ?? "batches/", options.sessionId);
	// Fixed before anything is read: only a body already older than the bound when the sweep starts can be deleted, so no
	// commit can still come to reference it, however long the listing or the reference read below takes.
	const cutoff = started - olderThanMs;

	// Objects first, then items: an object written after the listing is not considered; one whose item is written
	// after the item read is protected by its age at the start of the sweep.
	const objects: { key: string; modified: number }[] = [];
	let token: string | undefined;
	do {
		const page: ListObjectsV2CommandOutput = await retrying(deadline, () =>
			options.s3.send(new ListObjectsV2Command({ Bucket: options.bucket, Prefix: prefix, ContinuationToken: token })),
		);
		for (const object of page.Contents ?? []) {
			if (object.Key !== undefined) objects.push({ key: object.Key, modified: object.LastModified?.getTime() ?? Date.now() });
		}
		token = page.IsTruncated === true ? page.NextContinuationToken : undefined;
	} while (token !== undefined);

	const referenced = new Set<string>();
	let startKey: Record<string, AttributeValue> | undefined;
	do {
		const page: QueryCommandOutput = await retrying(deadline, () =>
			options.client.send(
				new QueryCommand({
					TableName: options.table,
					KeyConditionExpression: "pk = :pk AND begins_with(sk, :prefix)",
					ExpressionAttributeValues: { ":pk": { S: options.sessionId }, ":prefix": { S: "c#" } },
					ConsistentRead: true,
					ProjectionExpression: "s3Key",
					ExclusiveStartKey: startKey,
				}),
			),
		);
		for (const item of page.Items ?? []) if (item.s3Key?.S !== undefined) referenced.add(item.s3Key.S);
		startKey = page.LastEvaluatedKey;
	} while (startKey !== undefined);

	const deleted: string[] = [];
	for (const object of objects) {
		if (referenced.has(object.key) || object.modified > cutoff) continue;
		await retrying(deadline, () => options.s3.send(new DeleteObjectCommand({ Bucket: options.bucket, Key: object.key })));
		deleted.push(object.key);
	}
	return { scanned: objects.length, referenced: objects.filter((object) => referenced.has(object.key)).length, deleted };
}
