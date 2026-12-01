// Which AWS errors are worth retrying, and a bounded, jittered backoff against a deadline.
import { unitRandom } from "./nonce.js";

/** Error names that mean "not done, or not known to be done; trying again can succeed". */
const RETRYABLE_NAMES = new Set([
	"TransactionConflictException",
	"TransactionInProgressException",
	"ProvisionedThroughputExceededException",
	"RequestLimitExceeded",
	"ThrottlingException",
	"Throttling",
	"TooManyRequestsException",
	"LimitExceededException",
	"SlowDown",
	"InternalServerError",
	"InternalFailure",
	"InternalError",
	"ServiceUnavailable",
	"ServiceUnavailableException",
	"TimeoutError",
	"RequestTimeout",
	"RequestTimeoutException",
]);

/** Socket-level error codes: the connection failed, so the request may or may not have reached the service. */
const NETWORK_CODES = new Set([
	"ECONNRESET",
	"ECONNREFUSED",
	"ECONNABORTED",
	"ETIMEDOUT",
	"EPIPE",
	"ENOTFOUND",
	"EAI_AGAIN",
	"ENETUNREACH",
	"ENETDOWN",
	"EHOSTUNREACH",
	"EHOSTDOWN",
	"UND_ERR_SOCKET",
	"UND_ERR_CONNECT_TIMEOUT",
]);

/** Errors JavaScript itself throws for a programming mistake; they happen before anything is sent. */
const LOCAL_ERRORS = [TypeError, RangeError, ReferenceError, SyntaxError] as const;

/** Name of the error the storage's own per-request deadline check throws (it stops a request before it is sent). */
export const COMMIT_DEADLINE_PASSED = "CommitDeadlinePassed";

/** The storage's own errors that stop a request before it is sent. */
const NOT_SENT = new Set([COMMIT_DEADLINE_PASSED, "UnsupportedClient"]);

interface ServiceErrorShape {
	readonly name?: string;
	readonly code?: string;
	readonly $fault?: string;
	readonly $retryable?: unknown;
	readonly $metadata?: { readonly httpStatusCode?: number; readonly attempts?: number };
}

export interface ErrorOutcome {
	/** Trying again can succeed. */
	readonly retry: boolean;
	/** The request (or an earlier attempt the SDK made of it) may have been applied. */
	readonly mayHaveApplied: boolean;
}

/**
 * How a failed request ended. A service's 4xx answer means not applied (retryable when it is throttling or a
 * conflict); a 5xx answer, a timeout or a socket error may have been applied and is retried; a programming error is
 * neither. Anything else is treated as possibly applied and not retried. An error the SDK returns after more than one
 * attempt may hide an earlier attempt that was applied.
 */
export function classify(error: unknown): ErrorOutcome {
	if (error === null || typeof error !== "object") return { retry: false, mayHaveApplied: true };
	const shape = error as ServiceErrorShape;
	const status = shape.$metadata?.httpStatusCode;
	const earlierAttempts = (shape.$metadata?.attempts ?? 1) > 1;
	// Stopped before it was sent: this attempt was not applied, but the SDK may have sent earlier ones (attempts > 1).
	if (shape.name !== undefined && NOT_SENT.has(shape.name)) return { retry: false, mayHaveApplied: earlierAttempts };
	if (status === undefined && LOCAL_ERRORS.some((type) => error instanceof type)) return { retry: false, mayHaveApplied: earlierAttempts };
	const named = shape.name !== undefined && RETRYABLE_NAMES.has(shape.name);
	if (status !== undefined && status < 500) {
		return { retry: named || status === 429 || shape.$retryable !== undefined, mayHaveApplied: earlierAttempts };
	}
	if (status !== undefined || shape.$fault === "server") return { retry: true, mayHaveApplied: true };
	if (named || shape.$retryable !== undefined || (shape.code !== undefined && NETWORK_CODES.has(shape.code))) {
		return { retry: true, mayHaveApplied: true };
	}
	return { retry: false, mayHaveApplied: true };
}

/** True when retrying can succeed (see classify). */
export function isRetryable(error: unknown): boolean {
	return classify(error).retry;
}

export function errorName(error: unknown): string | undefined {
	return error !== null && typeof error === "object" ? (error as ServiceErrorShape).name : undefined;
}

const BASE_DELAY_MS = 20;
const MAX_DELAY_MS = 1_000;

/**
 * Sleeps a full-jitter exponential delay for retry number `attempt` (0-based). Resolves false without sleeping when the
 * delay would pass `deadline` (epoch ms): the caller must stop retrying.
 */
export async function backoff(attempt: number, deadline: number): Promise<boolean> {
	const ceiling = Math.min(MAX_DELAY_MS, BASE_DELAY_MS * 2 ** Math.min(attempt, 10));
	const delay = Math.max(1, unitRandom() * ceiling);
	if (Date.now() + delay > deadline) return false;
	await new Promise((resolve) => setTimeout(resolve, delay));
	return true;
}

/**
 * Runs `operation` until it succeeds, retrying retryable errors with backoff until `deadline`. A definitive error, or
 * the last retryable one once the deadline is reached, is rethrown as is.
 */
export async function retrying<T>(deadline: number, operation: () => Promise<T>): Promise<T> {
	for (let attempt = 0; ; attempt++) {
		try {
			return await operation();
		} catch (error) {
			if (!isRetryable(error) || !(await backoff(attempt, deadline))) throw error;
		}
	}
}
