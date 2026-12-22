/** Default cumulative byte budget for a raw streaming response (1 GiB). */
export const DEFAULT_MAX_STREAM_RESPONSE_BYTES = 1024 * 1024 * 1024;

/** Default total body-transfer budget for a raw streaming response (30 minutes). */
export const DEFAULT_STREAM_RESPONSE_TIMEOUT_MS = 30 * 60 * 1_000;

export interface StreamResponseLimits {
	maxBytes: number;
	timeoutMs: number;
}

const streamResponseLimits = new WeakMap<Response, StreamResponseLimits>();

/** Carry the client's validated limits to downstream file writers. */
export function setStreamResponseLimits(
	response: Response,
	limits: StreamResponseLimits,
): Response {
	streamResponseLimits.set(response, limits,);
	return response;
}

export function getStreamResponseLimits(response: Response,): StreamResponseLimits | undefined {
	return streamResponseLimits.get(response,);
}

export type ContentLengthCheck = "absent" | "invalid" | "within_limit" | "exceeds_limit";

/** Compare an untrusted decimal Content-Length without converting an oversized value to Number. */
export function checkContentLength(headers: Headers, maxBytes: number,): ContentLengthCheck {
	const value = headers.get("content-length",);
	if (value === null) return "absent";
	const trimmed = value.trim();
	if (!/^\d+$/.test(trimmed,)) return "invalid";
	const normalized = trimmed.replace(/^0+(?=\d)/, "",);
	const limit = String(maxBytes,);
	if (
		normalized.length > limit.length
		|| (normalized.length === limit.length && normalized > limit)
	) return "exceeds_limit";
	return "within_limit";
}
