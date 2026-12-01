// Errors the storage throws. Every one of them fails the pi-durable Session that sees it, by pi-durable's design:
// a Storage that cannot be sure of its state must not keep serving it.

/** Another writer has opened the session since this one did: this writer must stop. Thrown from `commit()`. */
export class WriterFenced extends Error {
	override name = "WriterFenced";
	readonly sessionId: string;
	constructor(sessionId: string, detail: string, options?: ErrorOptions) {
		super(`Session ${sessionId}: this writer was fenced by a newer one (${detail})`, options);
		this.sessionId = sessionId;
	}
}

/** The outcome of a write is unknown after every retry inside the commit deadline: it may or may not be stored. */
export class AppendOutcomeUnknown extends Error {
	override name = "AppendOutcomeUnknown";
}

/** A write was refused for a reason retrying cannot fix (permissions, validation, a missing table): it is not stored. */
export class AppendFailed extends Error {
	override name = "AppendFailed";
}

/** Opening could not claim the session as its writer within the claim deadline. Nothing of the session was changed. */
export class ClaimFailed extends Error {
	override name = "ClaimFailed";
}

/** Stored data cannot be read back as written: a missing seq, a missing body object, a checksum or encoding mismatch. */
export class LogCorrupt extends Error {
	override name = "LogCorrupt";
}

/** The session's `ttl` has passed. Its items may be partly deleted by DynamoDB TTL, so it is never replayed. */
export class SessionExpired extends Error {
	override name = "SessionExpired";
	readonly sessionId: string;
	/** The earliest `ttl` (epoch seconds) found on the session's items. */
	readonly ttl: number;
	constructor(sessionId: string, ttl: number) {
		super(`Session ${sessionId} expired at ${new Date(ttl * 1000).toISOString()}`);
		this.sessionId = sessionId;
		this.ttl = ttl;
	}
}

/** An earlier write failed, so memory may be ahead of the table: every later call rejects until the storage is reopened. */
export class StoragePoisoned extends Error {
	override name = "StoragePoisoned";
}

/** `commit()` on a storage opened with `readOnly: true`. */
export class StorageReadOnly extends Error {
	override name = "StorageReadOnly";
}

/**
 * The DynamoDB client cannot be used for writing: it lacks the AWS SDK v3 signing middleware step the storage attaches
 * its commit-deadline check after (for example a client built from an incompatible SDK). Thrown by a writer's open.
 */
export class UnsupportedClient extends Error {
	override name = "UnsupportedClient";
}
