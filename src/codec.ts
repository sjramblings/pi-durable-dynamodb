// Batch body encoding: the prepared writes as JSON (as pi-durable's own JSONL and SQLite backends store them),
// gzip-compressed to cut DynamoDB write units. Compression runs on libuv's thread pool, so a multi-megabyte body never
// blocks the event loop (only the JSON step runs on the calling thread).

import { createHash } from "node:crypto";
import { promisify } from "node:util";
import { gunzip, gzip } from "node:zlib";
import type { StorageWrite } from "@earendil-works/pi-durable";
import { LogCorrupt } from "./errors.js";

export const ENCODING = "json+gzip";

const gzipAsync = promisify(gzip);
const gunzipAsync = promisify(gunzip);

export async function encodeBatch(writes: readonly StorageWrite[]): Promise<Uint8Array> {
	const compressed = await gzipAsync(Buffer.from(JSON.stringify(writes), "utf8"));
	return new Uint8Array(compressed.buffer, compressed.byteOffset, compressed.byteLength);
}

/** Decodes and shape-checks a stored body; `where` names it in the LogCorrupt error. */
export async function decodeBatch(body: Uint8Array, encoding: string, where: string): Promise<StorageWrite[]> {
	if (encoding !== ENCODING) throw new LogCorrupt(`${where}: unknown encoding ${encoding}`);
	let parsed: unknown;
	try {
		parsed = JSON.parse((await gunzipAsync(body)).toString("utf8"));
	} catch (error) {
		throw new LogCorrupt(`${where}: body does not decode`, { cause: error });
	}
	if (!Array.isArray(parsed) || parsed.length === 0) throw new LogCorrupt(`${where}: body is not a non-empty write list`);
	for (const write of parsed) {
		if (write === null || typeof write !== "object" || typeof (write as { type?: unknown }).type !== "string") {
			throw new LogCorrupt(`${where}: body holds a write without a type`);
		}
	}
	return parsed as StorageWrite[];
}

export function sha256Hex(body: Uint8Array): string {
	return createHash("sha256").update(body).digest("hex");
}

export function sha256Base64(body: Uint8Array): string {
	return createHash("sha256").update(body).digest("base64");
}
