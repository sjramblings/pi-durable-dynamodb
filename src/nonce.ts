// Identifiers that must differ between processes. They come from crypto.getRandomValues only: microVMs restored from
// one snapshot have been seen to return the same crypto.randomUUID() and Math.random() sequences, which would let two
// writers take each other's items for their own.

/** `bytes` random bytes from the platform CSPRNG, as lowercase hex. */
export function nonce(bytes = 16): string {
	const buffer = new Uint8Array(bytes);
	globalThis.crypto.getRandomValues(buffer);
	return Array.from(buffer, (byte) => byte.toString(16).padStart(2, "0")).join("");
}

/** A uniform random number in [0, 1) from the CSPRNG, for backoff jitter. */
export function unitRandom(): number {
	const buffer = new Uint32Array(1);
	globalThis.crypto.getRandomValues(buffer);
	return (buffer[0] as number) / 2 ** 32;
}
