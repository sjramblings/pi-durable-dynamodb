// In-process doubles of the DynamoDB and S3 clients, evaluating exactly the requests this package sends, with fault
// injection. An expression the double does not know throws, so a change to the real requests cannot pass unnoticed.

import {
	type AttributeValue,
	ConditionalCheckFailedException,
	type DynamoDBClient,
	GetItemCommand,
	PutItemCommand,
	type PutItemCommandInput,
	QueryCommand,
	TransactionCanceledException,
	TransactWriteItemsCommand,
} from "@aws-sdk/client-dynamodb";
import {
	DeleteObjectCommand,
	GetObjectCommand,
	ListObjectsV2Command,
	NoSuchKey,
	PutObjectCommand,
	type S3Client,
} from "@aws-sdk/client-s3";

type Item = Record<string, AttributeValue>;

/**
 * What a fault hook asks for: throw before the request is applied, apply it and then throw (a lost response), or answer
 * with `replace` without applying it (a stale read).
 */
export interface Fault {
	readonly before?: unknown;
	readonly after?: unknown;
	readonly replace?: unknown;
	/** Hold the request until this resolves, then carry on (an interleaving point). */
	readonly pause?: Promise<void>;
}

export type FaultHook = (command: object) => Fault | undefined;

const NOT_EXISTS = "attribute_not_exists(pk)";
const MARKER_CONDITION = "attribute_not_exists(pk) OR (#owner = :owner AND #kind = :claim)";

function key(pk: string, sk: string): string {
	return `${pk}\u0000${sk}`;
}

function conditionHolds(input: PutItemCommandInput, existing: Item | undefined): boolean {
	const condition = input.ConditionExpression;
	if (condition === undefined) return true;
	if (condition === NOT_EXISTS) return existing === undefined;
	if (condition === MARKER_CONDITION) {
		if (existing === undefined) return true;
		const owner = input.ExpressionAttributeValues?.[":owner"]?.S;
		const claim = input.ExpressionAttributeValues?.[":claim"]?.S;
		return existing.owner?.S === owner && existing.kind?.S === claim;
	}
	throw new Error(`fake DynamoDB: unknown condition ${condition}`);
}

export class FakeDynamo {
	readonly items = new Map<string, Item>();
	readonly sent: object[] = [];
	readonly tokens = new Set<string>();
	onSend: FaultHook | undefined;
	/** Whether the client's middleware stack has the SDK's signing step (false: a client the storage cannot guard). */
	signing = true;

	/** The part of a client's middleware stack the storage inspects, in the SDK's identify() format. */
	get middlewareStack(): { identify(): string[] } {
		return {
			identify: () => [
				"retryMiddleware - finalizeRequest",
				...(this.signing ? ["httpSigningMiddleware (a.k.a. awsAuthMiddleware) - finalizeRequest"] : []),
			],
		};
	}

	/** Cast for code that takes a DynamoDBClient. */
	get client(): DynamoDBClient {
		return this as unknown as DynamoDBClient;
	}

	async send(command: object): Promise<unknown> {
		this.sent.push(command);
		await Promise.resolve();
		const fault = this.onSend?.(command);
		if (fault?.pause !== undefined) await fault.pause;
		if (fault?.before !== undefined) throw fault.before;
		if (fault?.replace !== undefined) return fault.replace;
		// A lost response is lost whether the request succeeded or was refused.
		let output: unknown;
		try {
			output = this.#apply(command);
		} catch (error) {
			if (fault?.after !== undefined) throw fault.after;
			throw error;
		}
		if (fault?.after !== undefined) throw fault.after;
		return output;
	}

	#apply(command: object): unknown {
		if (command instanceof PutItemCommand) {
			const input = command.input;
			const item = input.Item as Item;
			const id = key(item.pk?.S as string, item.sk?.S as string);
			const existing = this.items.get(id);
			if (!conditionHolds(input, existing)) {
				throw new ConditionalCheckFailedException({
					message: "The conditional request failed",
					$metadata: {},
					...(input.ReturnValuesOnConditionCheckFailure === "ALL_OLD" && existing !== undefined ? { Item: existing } : {}),
				});
			}
			this.items.set(id, structuredClone(item));
			return { $metadata: {} };
		}
		if (command instanceof TransactWriteItemsCommand) {
			const input = command.input;
			if (input.ClientRequestToken !== undefined && this.tokens.has(input.ClientRequestToken)) return { $metadata: {} };
			const puts = (input.TransactItems ?? []).map((action) => {
				if (action.Put === undefined) throw new Error("fake DynamoDB: only Put actions are supported in transactions");
				return action.Put;
			});
			const reasons = puts.map((put) => {
				const item = put.Item as Item;
				const existing = this.items.get(key(item.pk?.S as string, item.sk?.S as string));
				return conditionHolds(put as PutItemCommandInput, existing) ? { Code: "None" } : { Code: "ConditionalCheckFailed" };
			});
			if (reasons.some((reason) => reason.Code !== "None")) {
				throw new TransactionCanceledException({ message: "Transaction cancelled", $metadata: {}, CancellationReasons: reasons });
			}
			for (const put of puts) {
				const item = put.Item as Item;
				this.items.set(key(item.pk?.S as string, item.sk?.S as string), structuredClone(item));
			}
			if (input.ClientRequestToken !== undefined) this.tokens.add(input.ClientRequestToken);
			return { $metadata: {} };
		}
		if (command instanceof GetItemCommand) {
			const k = command.input.Key as Item;
			const item = this.items.get(key(k.pk?.S as string, k.sk?.S as string));
			return { $metadata: {}, ...(item === undefined ? {} : { Item: structuredClone(item) }) };
		}
		if (command instanceof QueryCommand) return this.#query(command);
		throw new Error(`fake DynamoDB: unsupported command ${command.constructor.name}`);
	}

	#query(command: QueryCommand): unknown {
		const input = command.input;
		const values = input.ExpressionAttributeValues ?? {};
		const pk = values[":pk"]?.S;
		let matches: (sk: string) => boolean;
		if (input.KeyConditionExpression === "pk = :pk AND begins_with(sk, :prefix)") {
			const prefix = values[":prefix"]?.S ?? "";
			matches = (sk) => sk.startsWith(prefix);
		} else if (input.KeyConditionExpression === "pk = :pk AND sk BETWEEN :lo AND :hi") {
			const lo = values[":lo"]?.S ?? "";
			const hi = values[":hi"]?.S ?? "";
			matches = (sk) => sk >= lo && sk <= hi;
		} else {
			throw new Error(`fake DynamoDB: unknown key condition ${input.KeyConditionExpression}`);
		}
		let rows = [...this.items.values()]
			.filter((item) => item.pk?.S === pk && matches(item.sk?.S as string))
			.sort((a, b) => ((a.sk?.S as string) < (b.sk?.S as string) ? -1 : 1));
		if (input.ScanIndexForward === false) rows.reverse();
		const start = input.ExclusiveStartKey?.sk?.S;
		if (start !== undefined) {
			const index = rows.findIndex((item) => item.sk?.S === start);
			rows = rows.slice(index + 1);
		}
		// Pages of at most 25 items, so pagination is exercised.
		const limit = Math.min(input.Limit ?? 25, 25);
		const page = rows.slice(0, limit);
		const more = rows.length > limit;
		const projected = page.map((item) => {
			if (input.ProjectionExpression === undefined) return structuredClone(item);
			const out: Item = {};
			for (const token of input.ProjectionExpression.split(",").map((part) => part.trim())) {
				const name = input.ExpressionAttributeNames?.[token] ?? token;
				const attribute = item[name];
				if (attribute !== undefined) out[name] = structuredClone(attribute);
			}
			return out;
		});
		const last = page.at(-1);
		return {
			$metadata: {},
			Items: projected,
			...(more && last !== undefined ? { LastEvaluatedKey: { pk: last.pk as AttributeValue, sk: last.sk as AttributeValue } } : {}),
		};
	}
}

export interface FakeObject {
	readonly body: Uint8Array;
	readonly metadata: Record<string, string>;
	lastModified: Date;
}

export class FakeS3 {
	readonly objects = new Map<string, FakeObject>();
	readonly sent: object[] = [];
	onSend: FaultHook | undefined;

	get client(): S3Client {
		return this as unknown as S3Client;
	}

	async send(command: object): Promise<unknown> {
		this.sent.push(command);
		await Promise.resolve();
		const fault = this.onSend?.(command);
		if (fault?.pause !== undefined) await fault.pause;
		if (fault?.before !== undefined) throw fault.before;
		const output = this.#apply(command);
		if (fault?.after !== undefined) throw fault.after;
		return output;
	}

	#apply(command: object): unknown {
		if (command instanceof PutObjectCommand) {
			const input = command.input;
			const body = input.Body;
			if (!(body instanceof Uint8Array)) throw new Error("fake S3: body must be a Uint8Array");
			this.objects.set(`${input.Bucket}/${input.Key}`, {
				body: new Uint8Array(body),
				metadata: { ...(input.Metadata ?? {}) },
				lastModified: new Date(),
			});
			return { $metadata: {} };
		}
		if (command instanceof GetObjectCommand) {
			const object = this.objects.get(`${command.input.Bucket}/${command.input.Key}`);
			if (object === undefined) throw new NoSuchKey({ message: "The specified key does not exist.", $metadata: {} });
			const bytes = object.body;
			return { $metadata: {}, Metadata: object.metadata, Body: { transformToByteArray: async () => new Uint8Array(bytes) } };
		}
		if (command instanceof DeleteObjectCommand) {
			this.objects.delete(`${command.input.Bucket}/${command.input.Key}`);
			return { $metadata: {} };
		}
		if (command instanceof ListObjectsV2Command) {
			const bucket = command.input.Bucket;
			const prefix = command.input.Prefix ?? "";
			const all = [...this.objects.entries()]
				.filter(([id]) => id.startsWith(`${bucket}/${prefix}`))
				.map(([id, object]) => ({ Key: id.slice(`${bucket}/`.length), LastModified: object.lastModified, Size: object.body.byteLength }))
				.sort((a, b) => (a.Key < b.Key ? -1 : 1));
			const start = command.input.ContinuationToken === undefined ? 0 : Number(command.input.ContinuationToken);
			const page = all.slice(start, start + 10);
			const next = start + 10 < all.length ? String(start + 10) : undefined;
			return { $metadata: {}, Contents: page, IsTruncated: next !== undefined, ...(next === undefined ? {} : { NextContinuationToken: next }) };
		}
		throw new Error(`fake S3: unsupported command ${command.constructor.name}`);
	}
}
