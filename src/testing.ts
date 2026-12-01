// Test support, not part of the public API: a canonical rendering of the state every read is served from, so two
// storages can be compared (equal fingerprints answer every read identically). It reads MemoryStorage's private fields.
import { type DynamoDBStorage, memoryOf } from "./storage.js";

export function storageFingerprint(storage: DynamoDBStorage): string {
	const memory = memoryOf.get(storage);
	if (memory === undefined) throw new Error("not a DynamoDBStorage");
	const internals = memory as unknown as { state: unknown; nextSeq: number };
	return JSON.stringify({ state: internals.state, nextSeq: internals.nextSeq }, (_key, value: unknown) =>
		value instanceof Map ? { map: [...value.entries()] } : value,
	);
}
