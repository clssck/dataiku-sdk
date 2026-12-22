import { chmod, type FileHandle, mkdir, open, rename, rm, stat, } from "node:fs/promises";
import { basename, dirname, join, resolve, } from "node:path";
import {
	checkContentLength,
	DEFAULT_MAX_STREAM_RESPONSE_BYTES,
	DEFAULT_STREAM_RESPONSE_TIMEOUT_MS,
	getStreamResponseLimits,
} from "./stream-limits.js";

export interface ResponseFileLimits {
	/** Cumulative bytes allowed before the temporary download is discarded. */
	maxBytes?: number;
	/** Total copy duration in milliseconds, including time spent writing chunks. */
	timeoutMs?: number;
}

function responseFileLimitError(message: string,): Error {
	return new Error(`Response file limit exceeded: ${message}`,);
}

async function readResponseChunk(
	reader: ReadableStreamDefaultReader<Uint8Array>,
	remainingMs: number,
	timeoutMs: number,
): Promise<Bun.ReadableStreamDefaultReadResult<Uint8Array>> {
	const { promise, resolve, reject, } = Promise.withResolvers<
		Bun.ReadableStreamDefaultReadResult<Uint8Array>
	>();
	const error = responseFileLimitError(
		`response body was still arriving after the ${timeoutMs}ms total timeout`,
	);
	const timer = setTimeout(() => {
		void reader.cancel(error,).catch(() => {},);
		reject(error,);
	}, remainingMs,);
	reader.read().then(
		(result,) => {
			clearTimeout(timer,);
			resolve(result,);
		},
		(readError,) => {
			clearTimeout(timer,);
			reject(readError,);
		},
	);
	return promise;
}

/** Stream with backpressure; publish only a complete download, preserving existing output on failure. */
export async function writeResponseToFile(
	path: string,
	response: Response,
	permissions: "private" | "preserve" = "private",
	options: ResponseFileLimits = {},
): Promise<number> {
	const inherited = getStreamResponseLimits(response,);
	const maxBytes = options.maxBytes ?? inherited?.maxBytes ?? DEFAULT_MAX_STREAM_RESPONSE_BYTES;
	const timeoutMs = options.timeoutMs ?? inherited?.timeoutMs ?? DEFAULT_STREAM_RESPONSE_TIMEOUT_MS;
	if (!Number.isSafeInteger(maxBytes,) || maxBytes < 1) {
		await response.body?.cancel().catch(() => {},);
		throw new TypeError("Response file maxBytes must be a positive safe integer.",);
	}
	if (!Number.isInteger(timeoutMs,) || timeoutMs < 1 || timeoutMs > 2_147_483_647) {
		await response.body?.cancel().catch(() => {},);
		throw new TypeError(
			"Response file timeoutMs must be a positive integer no greater than 2147483647.",
		);
	}
	const contentLength = checkContentLength(response.headers, maxBytes,);
	if (contentLength === "invalid") {
		await response.body?.cancel().catch(() => {},);
		throw responseFileLimitError("response Content-Length was not a non-negative decimal integer",);
	}
	if (contentLength === "exceeds_limit") {
		await response.body?.cancel().catch(() => {},);
		throw responseFileLimitError(
			`response Content-Length exceeded the ${maxBytes}-byte maximum before writing`,
		);
	}
	const startedAt = Date.now();
	let mode: number | undefined;
	if (permissions === "preserve") {
		try {
			mode = (await stat(path,)).mode & 0o777;
		} catch (error) {
			if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
			mode = 0o666 & ~process.umask();
		}
	}
	const temporaryPath = join(dirname(path,), `.${basename(path,)}.tmp-${crypto.randomUUID()}`,);
	// Exclusive, private temp file. The body is copied chunk by chunk with an
	// awaited write per chunk (backpressure). Not Bun.write(Bun.file(fd), response):
	// on Windows, Bun 1.4.3 let the process exit 0 mid-copy with nothing written.
	let handle: FileHandle;
	try {
		// Resolved: for a bare file name the parent is ".", and Bun 1.4.3 on Windows
		// rejects mkdir(".", { recursive: true }) with EEXIST.
		await mkdir(resolve(dirname(path,),), { recursive: true, },);
		handle = await open(temporaryPath, "wx", 0o600,);
	} catch (error) {
		// Nothing will read the body; release the connection before surfacing the error.
		await response.body?.cancel().catch(() => {},);
		throw error;
	}
	try {
		let bytes = 0;
		try {
			if (response.body) {
				const reader = response.body.getReader();
				try {
					while (true) {
						const remainingMs = timeoutMs - (Date.now() - startedAt);
						if (remainingMs <= 0) {
							throw responseFileLimitError(
								`response body was still arriving after the ${timeoutMs}ms total timeout`,
							);
						}
						const { done, value, } = await readResponseChunk(reader, remainingMs, timeoutMs,);
						if (done) break;
						if (value.byteLength > maxBytes - bytes) {
							throw responseFileLimitError(
								`response body exceeded the ${maxBytes}-byte maximum`,
							);
						}
						await handle.write(value,);
						bytes += value.byteLength;
					}
				} catch (error) {
					await reader.cancel(error,).catch(() => {},);
					throw error;
				} finally {
					reader.releaseLock();
				}
			}
		} finally {
			await handle.close();
		}
		// Keep partial contents private; restore publication permissions only after completion.
		if (mode !== undefined) await chmod(temporaryPath, mode,);
		await rename(temporaryPath, path,);
		return bytes;
	} finally {
		await rm(temporaryPath, { force: true, },);
	}
}
