import { describe, expect, it, } from "bun:test";
import { createServer, type IncomingMessage, type ServerResponse, } from "node:http";
import { type AddressInfo, } from "node:net";
import { DataikuClient, } from "../src/client.js";
import { DataikuError, RESPONSE_TOO_LARGE_STATUS_TEXT, } from "../src/errors.js";
import { ProjectGitResource, } from "../src/resources/project-git.js";

async function withDataikuServer(
	handler: (req: IncomingMessage, res: ServerResponse,) => Promise<void> | void,
	run: (client: DataikuClient,) => Promise<void>,
	config: {
		requestTimeoutMs?: number;
		maxResponseBodyBytes?: number;
		maxStreamResponseBytes?: number;
		streamResponseTimeoutMs?: number;
	} = {},
): Promise<void> {
	const server = createServer((req, res,) => {
		void Promise.resolve(handler(req, res,),).catch(() => {
			// A cancelled body may make the server-side write fail; that is
			// expected in timeout/overflow tests and must not crash the test.
		},);
	},);
	await new Promise<void>((resolvePromise, rejectPromise,) => {
		server.listen(0, "127.0.0.1", (error?: Error,) => {
			if (error) {
				rejectPromise(error,);
				return;
			}
			resolvePromise();
		},);
	},);

	const { port, } = server.address() as AddressInfo;
	const client = new DataikuClient({
		url: `http://127.0.0.1:${String(port,)}`,
		apiKey: "test",
		projectKey: "TEST",
		...(config.requestTimeoutMs !== undefined ? { requestTimeoutMs: config.requestTimeoutMs, } : {}),
		...(config.maxResponseBodyBytes !== undefined
			? { maxResponseBodyBytes: config.maxResponseBodyBytes, }
			: {}),
		...(config.maxStreamResponseBytes !== undefined
			? { maxStreamResponseBytes: config.maxStreamResponseBytes, }
			: {}),
		...(config.streamResponseTimeoutMs !== undefined
			? { streamResponseTimeoutMs: config.streamResponseTimeoutMs, }
			: {}),
	},);
	try {
		await run(client,);
	} finally {
		await new Promise<void>((resolvePromise, rejectPromise,) => {
			server.close((error,) => {
				if (error) {
					rejectPromise(error,);
					return;
				}
				resolvePromise();
			},);
		},);
	}
}

describe("DataikuClient bounded response bodies", () => {
	for (const format of ["seconds", "date",] as const) {
		it(`honors Retry-After expressed as ${format}`, async () => {
			let attempts = 0;
			let earliestRetry = 0;
			let actualRetry = 0;
			await withDataikuServer((_req, res,) => {
				attempts++;
				if (attempts === 1) {
					const header = format === "seconds" ? "3" : new Date(Date.now() + 4_000,).toUTCString();
					earliestRetry = format === "seconds" ? Date.now() + 3_000 : Date.parse(header,);
					res.writeHead(429, { "Retry-After": header, },);
					res.end("rate limited",);
				} else {
					actualRetry = Date.now();
					res.end('{"recovered":true}',);
				}
			}, async client => {
				expect(await client.get("/server-backoff",),).toEqual({ recovered: true, },);
				expect(attempts,).toBe(2,);
				expect(actualRetry,).toBeGreaterThanOrEqual(earliestRetry - 20,);
			},);
		}, 10_000,);
	}

	it("does not extend a total deadline to honor Retry-After", async () => {
		let attempts = 0;
		await withDataikuServer((_req, res,) => {
			attempts++;
			res.writeHead(503, { "Retry-After": "30", },);
			res.end("busy",);
		}, async client => {
			const failure = await client.get("/deadline", { timeoutMs: 100, },).catch((error: unknown,) =>
				error,
			);
			if (!(failure instanceof DataikuError)) throw new Error("Expected timeout",);
			expect(failure.retry?.timedOut,).toBe(true,);
			expect(attempts,).toBe(1,);
		},);
	});

	it("declines excessive server waits instead of overflowing the timer into an early retry", async () => {
		let attempts = 0;
		await withDataikuServer((_req, res,) => {
			attempts++;
			res.writeHead(429, { "Retry-After": "999999999999999999999", },);
			res.end("rate limited",);
		}, async client => {
			const failure = await client.get("/excessive-backoff",).catch((error: unknown,) => error,);
			if (!(failure instanceof DataikuError)) throw new Error("Expected original error",);
			expect(failure.status,).toBe(429,);
			expect(failure.retry?.delaysMs,).toEqual([],);
			expect(attempts,).toBe(1,);
		},);
	});

	it("bounds mutation errors at UTF-8 boundaries without retrying or losing request identity", async () => {
		let attempts = 0;
		await withDataikuServer((_req, res,) => {
			attempts++;
			res.writeHead(503, { "x-request-id": "bounded-error-request", "Retry-After": "1", },);
			res.end("😀".repeat(2_000,),);
		}, async (client,) => {
			const failure = await client.post("/oversized-mutation-error", {},).catch((error: unknown,) =>
				error,
			);
			if (!(failure instanceof DataikuError)) throw new Error("Expected a DataikuError",);
			expect(failure.status,).toBe(503,);
			expect(failure.requestId,).toBe("bounded-error-request",);
			expect(failure.body,).toBe("😀".repeat(128,),);
			expect(Buffer.byteLength(failure.body,),).toBeLessThanOrEqual(513,);
			expect(failure.bodyTruncated,).toBe(true,);
			expect(failure.retry?.enabled,).toBe(false,);
			expect(attempts,).toBe(1,);
		}, { maxResponseBodyBytes: 513, },);
	});

	it("still retries an idempotent request after a bounded transient error body", async () => {
		let attempts = 0;
		await withDataikuServer((_req, res,) => {
			attempts++;
			res.statusCode = attempts === 1 ? 503 : 200;
			res.end(attempts === 1 ? "busy ".repeat(2_000,) : JSON.stringify({ recovered: true, },),);
		}, async (client,) => {
			expect(await client.get("/retry-large-error",),).toEqual({ recovered: true, },);
			expect(attempts,).toBe(2,);
		}, { maxResponseBodyBytes: 512, },);
	});

	it("retains transport retries when an error response stalls after headers", async () => {
		let attempts = 0;
		await withDataikuServer((_req, res,) => {
			attempts++;
			if (attempts === 1) {
				res.writeHead(500,);
				res.write("partial error",);
			} else {
				res.end(JSON.stringify({ recovered: true, },),);
			}
		}, async (client,) => {
			expect(await client.get("/retry-stalled-error",),).toEqual({ recovered: true, },);
			expect(attempts,).toBe(2,);
		}, { requestTimeoutMs: 500, },);
	});

	it("reports the real status when an error body stalls past the deadline", async () => {
		await withDataikuServer((_req, res,) => {
			res.writeHead(503,);
			res.write("partial error",);
		}, async (client,) => {
			const failure = await client.post("/stalled-mutation", {},).catch((error: unknown,) => error,);
			expect(failure,).toBeInstanceOf(DataikuError,);
			expect((failure as DataikuError).status,).toBe(503,);
		}, { requestTimeoutMs: 500, },);
	});

	it("getText rejects a body exceeding maxResponseBodyBytes", async () => {
		await withDataikuServer(async (_req, res,) => {
			res.statusCode = 200;
			res.end("x".repeat(2_000,),);
		}, async (client,) => {
			const failure = await client.getText("/big",).catch((error: unknown,) => error,);
			expect(failure,).toBeInstanceOf(DataikuError,);
			expect((failure as DataikuError).status,).toBe(200,);
			expect((failure as Error).message,).toContain("exceeded the 512-byte limit",);
		}, { maxResponseBodyBytes: 512, },);
	});

	it("getText returns bodies within the configured cap unchanged", async () => {
		const body = "hello bounded world";
		await withDataikuServer(async (_req, res,) => {
			res.statusCode = 200;
			res.end(body,);
		}, async (client,) => {
			expect(await client.getText("/ok",),).toBe(body,);
		}, { maxResponseBodyBytes: 512, },);
	});

	it("postText rejects an oversized body instead of buffering it unbounded", async () => {
		await withDataikuServer(async (_req, res,) => {
			res.statusCode = 200;
			res.end("y".repeat(2_000,),);
		}, async (client,) => {
			const failure = await client.postText("/big-post", {},).catch((error: unknown,) => error,);
			expect(failure,).toBeInstanceOf(DataikuError,);
			expect((failure as Error).message,).toContain("exceeded the 512-byte limit",);
		}, { maxResponseBodyBytes: 512, },);
	});

	it("bounds plain-text comparison acknowledgements before parsing", async () => {
		await withDataikuServer(async (_req, res,) => {
			res.end("x".repeat(513,),);
		}, async (client,) => {
			await expect(client.modelComparisons.update("c", {}, "P",),)
				.rejects.toThrow("exceeded the 512-byte limit",);
		}, { maxResponseBodyBytes: 512, },);
	});

	it("JSON consumers reject oversized bodies as DataikuError, not a JSON parse error", async () => {
		const oversizedJson = JSON.stringify({ items: Array.from({ length: 500, }, (_v, i,) => i,), },);
		await withDataikuServer(async (_req, res,) => {
			res.statusCode = 200;
			res.setHeader("content-type", "application/json",);
			res.end(oversizedJson,);
		}, async (client,) => {
			const failure = await client.get("/big-json",).catch((error: unknown,) => error,);
			expect(failure,).toBeInstanceOf(DataikuError,);
			expect((failure as Error).message,).toContain("exceeded the 512-byte limit",);
		}, { maxResponseBodyBytes: 512, },);
	});

	it("times out a stalled body after headers instead of waiting forever", async () => {
		// Genuine platform-clock integration: the client's deadline races a real
		// TCP connection, so deterministic fake timers cannot model the socket
		// stall. Server delays are kept far above the client budget to bound
		// runtime and avoid flake.
		await withDataikuServer((_req, res,) => {
			res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8", },);
			res.flushHeaders();
			setTimeout(() => res.end("late body",), 3000,);
		}, async (client,) => {
			const started = Date.now();
			const failure = await client.getText("/stalled",).catch((error: unknown,) => error,);
			const elapsed = Date.now() - started;
			expect(failure,).toBeInstanceOf(DataikuError,);
			expect((failure as DataikuError).status,).toBe(0,);
			expect((failure as Error).message,).toContain("timed out after 80ms",);
			// Well below the 3s body delay: the client gave up instead of waiting.
			expect(elapsed,).toBeLessThan(1500,);
		}, { requestTimeoutMs: 80, },);
	});

	it("getTextLimited still truncates within the deadline", async () => {
		await withDataikuServer(async (_req, res,) => {
			res.statusCode = 200;
			res.end("abcdefghij".repeat(100,),);
		}, async (client,) => {
			const { text, truncated, } = await client.getTextLimited("/limited", 64,);
			expect(truncated,).toBe(true,);
			expect(text,).toBe("abcdefghij".repeat(6,).concat("abcd",),); // 64 bytes = 6×10 + 4
		},);
	});

	it("getTextTailLimited keeps the last bytes of an oversized body", async () => {
		const body = "0123456789".repeat(200,); // 2 000 bytes
		await withDataikuServer(async (_req, res,) => {
			res.statusCode = 200;
			res.end(body,);
		}, async (client,) => {
			const { text, truncated, } = await client.getTextTailLimited("/log", 64,);
			expect(truncated,).toBe(true,);
			expect(text,).toBe(body.slice(-64,),);
		},);
	});

	it("getTextTailLimited keeps the tail when the body arrives in multiple chunks", async () => {
		const body = "chunked-log-line-".repeat(200,); // 3 200 bytes
		await withDataikuServer((_req, res,) => {
			res.statusCode = 200;
			res.write(body.slice(0, 1_000,),);
			res.write(body.slice(1_000, 2_000,),);
			res.end(body.slice(2_000,),);
		}, async (client,) => {
			const { text, truncated, } = await client.getTextTailLimited("/log", 100,);
			expect(truncated,).toBe(true,);
			expect(text,).toBe(body.slice(-100,),);
		},);
	});

	it("getTextTailLimited stays bounded across many one-byte chunks", async () => {
		const body = Array.from(
			{ length: 20_000, },
			(_, index,) => String.fromCharCode(97 + index % 26,),
		).join("",);
		await withDataikuServer(async (_req, res,) => {
			res.statusCode = 200;
			res.flushHeaders();
			for (const character of body) {
				res.write(character,);
				await new Promise<void>((resolvePromise,) => setImmediate(resolvePromise,),);
			}
			res.end();
		}, async (client,) => {
			const { text, truncated, } = await client.getTextTailLimited("/tiny-chunks", 64,);
			expect(truncated,).toBe(true,);
			expect(text,).toBe(body.slice(-64,),);
		},);
	});

	it("getTextTailLimited never emits replacement characters when cutting multibyte text", async () => {
		// é = 2 bytes, € = 3 bytes, 😀 = 4 bytes (9-byte multibyte prefix).
		const body = "é€😀".repeat(200,);
		await withDataikuServer(async (_req, res,) => {
			res.statusCode = 200;
			res.end(body,);
		}, async (client,) => {
			for (let cap = 1; cap <= 32; cap++) {
				const { text, truncated, } = await client.getTextTailLimited("/log", cap,);
				expect(truncated, `cap ${cap} truncated`,).toBe(true,);
				expect(text.includes("\uFFFD",), `cap ${cap} replacement char`,).toBe(false,);
				expect(Buffer.byteLength(text, "utf-8",), `cap ${cap} byte budget`,).toBeLessThanOrEqual(
					cap,
				);
				// A byte-based cut may split a character; the kept text is still a
				// suffix of the original (characters may only be dropped at the cut).
				expect(body.endsWith(text,), `cap ${cap} suffix`,).toBe(true,);
			}
		},);
	});

	it("getTextTailLimited returns the whole body below the cap", async () => {
		const body = "small log";
		await withDataikuServer(async (_req, res,) => {
			res.statusCode = 200;
			res.end(body,);
		}, async (client,) => {
			const { text, truncated, } = await client.getTextTailLimited("/log", 1_024,);
			expect(text,).toBe(body,);
			expect(truncated,).toBe(false,);
		},);
	});

	it("stream() preserves raw Response semantics", async () => {
		const body = "raw streaming bytes";
		await withDataikuServer(async (_req, res,) => {
			res.statusCode = 200;
			res.end(body,);
		}, async (client,) => {
			const res = await client.stream("/raw",);
			expect(res,).toBeInstanceOf(Response,);
			expect(await res.text(),).toBe(body,);
		},);
	});

	for (const method of ["stream", "postStream",] as const) {
		it(`${method} cancels a progressing body at the cumulative stream cap`, async () => {
			await withDataikuServer((_req, res,) => {
				res.writeHead(200, { "Content-Type": "application/octet-stream", },);
				res.write("1234",);
				res.end("5678",);
			}, async (client,) => {
				const response = await client[method]("/oversized-stream",);
				const failure = await response.arrayBuffer().catch((error: unknown,) => error,);
				expect(failure,).toBeInstanceOf(DataikuError,);
				expect((failure as DataikuError).statusText,).toBe(RESPONSE_TOO_LARGE_STATUS_TEXT,);
				expect((failure as Error).message,).toContain("5-byte maxStreamResponseBytes limit",);
			}, { maxStreamResponseBytes: 5, },);
		});
	}

	it("rejects an excessive Content-Length before returning a stream", async () => {
		await withDataikuServer((_req, res,) => {
			res.writeHead(200, { "Content-Length": "100", },);
			res.end("short",);
		}, async (client,) => {
			const failure = await client.stream("/advertised-oversize",).catch((error: unknown,) => error,);
			expect(failure,).toBeInstanceOf(DataikuError,);
			expect((failure as DataikuError).statusText,).toBe(RESPONSE_TOO_LARGE_STATUS_TEXT,);
			expect((failure as Error).message,).toContain("advertised more than the 10-byte",);
		}, { maxStreamResponseBytes: 10, },);
	});

	it("caps a stream that keeps progressing within the idle timeout", async () => {
		await withDataikuServer(async (_req, res,) => {
			res.writeHead(200, { "Content-Type": "application/octet-stream", },);
			while (!res.destroyed) {
				res.write("x",);
				await Bun.sleep(20,);
			}
		}, async (client,) => {
			const response = await client.stream("/endless-stream",);
			const failure = await response.arrayBuffer().catch((error: unknown,) => error,);
			expect(failure,).toBeInstanceOf(DataikuError,);
			expect((failure as Error).message,).toContain("120ms streamResponseTimeoutMs total limit",);
		}, { requestTimeoutMs: 500, streamResponseTimeoutMs: 120, },);
	});

	it("preserves a legitimate transfer within explicitly raised stream limits", async () => {
		const body = "intentionally larger transfer";
		await withDataikuServer((_req, res,) => {
			res.writeHead(200, { "Content-Length": String(Buffer.byteLength(body,),), },);
			res.end(body,);
		}, async (client,) => {
			const response = await client.stream("/raised-limits",);
			expect(await response.text(),).toBe(body,);
		}, {
			maxStreamResponseBytes: Buffer.byteLength(body,),
			streamResponseTimeoutMs: 1_000,
		},);
	});

	for (const method of ["stream", "postStream",] as const) {
		it(`${method} rejects a stalled body after headers`, async () => {
			await withDataikuServer((_req, res,) => {
				res.writeHead(200, { "Content-Type": "application/octet-stream", },);
				res.write("first chunk",);
			}, async (client,) => {
				const res = await client[method]("/stalled",);
				try {
					await res.arrayBuffer();
					throw new Error("expected stalled read to fail",);
				} catch (error) {
					expect(error,).toBeInstanceOf(DataikuError,);
					expect((error as DataikuError).status,).toBe(0,);
				}
				// Real socket: at 100 ms a loaded parallel run timed out before the headers arrived.
			}, { requestTimeoutMs: 500, },);
		});
	}

	for (const method of ["stream", "postStream",] as const) {
		it(`readBoundedBytes returns a multi-chunk ${method} body byte for byte`, async () => {
			const payload = Uint8Array.from({ length: 300, }, (_, index,) => index % 256,);
			await withDataikuServer(async (_req, res,) => {
				res.writeHead(200, { "Content-Type": "application/octet-stream", },);
				const flushed = Promise.withResolvers<void>();
				res.write(payload.subarray(0, 100,), () => flushed.resolve(),);
				await flushed.promise;
				res.end(payload.subarray(100,),);
			}, async (client,) => {
				const bytes = await client.readBoundedBytes(await client[method]("/binary",),);
				expect(Array.from(bytes,),).toEqual(Array.from(payload,),);
			}, { maxResponseBodyBytes: 300, },);
		});

		it(`readBoundedBytes rejects an oversized ${method} body with Response Too Large`, async () => {
			await withDataikuServer((_req, res,) => {
				res.writeHead(200, { "Content-Type": "application/octet-stream", },);
				res.end(Buffer.alloc(2_000, 7,),);
			}, async (client,) => {
				const failure = await client.readBoundedBytes(await client[method]("/big",),).catch((
					error: unknown,
				) => error,);
				expect(failure,).toBeInstanceOf(DataikuError,);
				expect((failure as DataikuError).statusText,).toBe(RESPONSE_TOO_LARGE_STATUS_TEXT,);
				expect((failure as Error).message,).toContain("exceeded the 512-byte limit",);
			}, { maxResponseBodyBytes: 512, },);
		});

		it(`readBoundedBytes rejects a stalled ${method} body after headers`, async () => {
			await withDataikuServer((_req, res,) => {
				res.writeHead(200, { "Content-Type": "application/octet-stream", },);
				res.write("first chunk",);
			}, async (client,) => {
				const res = await client[method]("/stalled",);
				const failure = await client.readBoundedBytes(res,).catch((error: unknown,) => error,);
				expect(failure,).toBeInstanceOf(DataikuError,);
				expect((failure as DataikuError).status,).toBe(0,);
			}, { requestTimeoutMs: 500, },);
		});
	}

	it("readBoundedBytes accepts a body exactly at the cap and returns empty bytes for no body", async () => {
		await withDataikuServer((req, res,) => {
			res.writeHead(200, { "Content-Type": "application/octet-stream", },);
			res.end(req.url === "/empty" ? "" : Buffer.alloc(64, 1,),);
		}, async (client,) => {
			expect((await client.readBoundedBytes(await client.stream("/exact",),)).byteLength,).toBe(64,);
			expect((await client.readBoundedBytes(await client.stream("/empty",),)).byteLength,).toBe(0,);
		}, { maxResponseBodyBytes: 64, },);
	});

	it("streams a healthy transfer beyond the timeout without buffering or truncation", async () => {
		await withDataikuServer(async (_req, res,) => {
			res.writeHead(206, { "Content-Type": "application/octet-stream", "X-Stream": "intact", },);
			res.write("one",);
			await Bun.sleep(120,);
			res.write("two",);
			await Bun.sleep(120,);
			res.end("three",);
		}, async (client,) => {
			const res = await client.stream("/long",);
			expect(res.status,).toBe(206,);
			expect(res.headers.get("x-stream",),).toBe("intact",);
			expect(res.url,).toBe(`${client.getBaseUrl()}/long`,);
			expect(await res.text(),).toBe("onetwothree",);
		}, { requestTimeoutMs: 200, maxResponseBodyBytes: 1, },);
	});

	it("getTextTailLimited applies the timeout per chunk, not to the whole transfer", async () => {
		// Real-socket integration (like the stall tests above): fake timers cannot
		// model a trickling TCP body. Each chunk arrives far inside the 400ms stall
		// budget (5x margin for loaded runners), but the whole transfer takes
		// ~640ms: a total-transfer deadline of the request timeout would fail it.
		await withDataikuServer(async (_req, res,) => {
			res.writeHead(200, { "Content-Type": "text/plain", },);
			for (const chunk of ["aaaa", "bbbb", "cccc", "dddd", "ffff", "gggg", "hhhh", "iiii",]) {
				res.write(chunk,);
				await Bun.sleep(80,);
			}
			res.end("eeee",);
		}, async (client,) => {
			const started = Date.now();
			const { text, truncated, } = await client.getTextTailLimited("/slow-log", 10,);
			expect(Date.now() - started,).toBeGreaterThan(400,);
			expect(truncated,).toBe(true,);
			expect(text,).toBe("hhiiiieeee",);
		}, { requestTimeoutMs: 400, },);
	});

	// Real-socket integration: the stall is a genuine idle TCP body.
	it("getTextTailLimited still fails with the body-read timeout when the body stalls", async () => {
		await withDataikuServer((_req, res,) => {
			res.writeHead(200, { "Content-Type": "text/plain", },);
			res.write("first",);
			setTimeout(() => res.end("late",), 600,);
		}, async (client,) => {
			const started = Date.now();
			const failure = await client.getTextTailLimited("/stalled-log", 64,).catch((
				error: unknown,
			) => error,);
			expect(failure,).toBeInstanceOf(DataikuError,);
			expect((failure as DataikuError).status,).toBe(0,);
			expect((failure as Error).message,).toContain(
				"timed out after 200ms while reading the response body",
			);
			expect(Date.now() - started,).toBeLessThan(500,);
		}, { requestTimeoutMs: 200, },);
	});

	// Real-socket integration (fake timers cannot model a trickling TCP body):
	// each chunk beats the 300ms stall deadline by a wide margin even on a loaded
	// machine, but the body keeps trickling past the 10x total budget (3000ms).
	it("getTextTailLimited caps a body that never stops trickling and names the total limit", async () => {
		await withDataikuServer(async (_req, res,) => {
			res.writeHead(200, { "Content-Type": "text/plain", },);
			while (!res.destroyed) {
				res.write("x",);
				await Bun.sleep(10,);
			}
		}, async (client,) => {
			const started = Date.now();
			const failure = await client.getTextTailLimited("/endless-log", 64,).catch((
				error: unknown,
			) => error,);
			expect(failure,).toBeInstanceOf(DataikuError,);
			expect((failure as Error).message,).toContain("still arriving after 3000ms",);
			expect((failure as Error).message,).toContain("10x --request-timeout",);
			expect(Date.now() - started,).toBeLessThan(6000,);
		}, { requestTimeoutMs: 300, },);
	});

	it("Git requests reject a 2xx body that stalls after headers", async () => {
		await withDataikuServer((_req, res,) => {
			res.writeHead(200, { "Content-Type": "application/json", },);
			res.write('{"currentBranch":',);
		}, async (client,) => {
			const failure = await new ProjectGitResource(client,).status("PROJ",).catch((
				error: unknown,
			) => error,);
			expect(failure,).toBeInstanceOf(DataikuError,);
			expect((failure as DataikuError).status,).toBe(0,);
			expect((failure as DataikuError).statusText,).toBe("Request Timeout",);
		}, { requestTimeoutMs: 150, },);
	});

	it("Git body reads honor the caller's absolute deadline over the request timeout", async () => {
		await withDataikuServer((_req, res,) => {
			res.writeHead(200, { "Content-Type": "application/json", },);
			res.write("{",);
		}, async (client,) => {
			const failure = await client.requestGitText("GET", "/git", undefined, Date.now() + 150,)
				.catch((error: unknown,) => error,);
			expect(failure,).toBeInstanceOf(DataikuError,);
			expect((failure as DataikuError).statusText,).toBe("Request Timeout",);
		}, { requestTimeoutMs: 30_000, },);
	}, 10_000,);

	it("Git requests reject an oversized 2xx body with the too-large error", async () => {
		await withDataikuServer((_req, res,) => {
			res.writeHead(200, { "Content-Type": "application/json", },);
			res.end(JSON.stringify({ currentBranch: "x".repeat(500,), },),);
		}, async (client,) => {
			const failure = await new ProjectGitResource(client,).status("PROJ",).catch((
				error: unknown,
			) => error,);
			expect(failure,).toBeInstanceOf(DataikuError,);
			expect((failure as DataikuError).statusText,).toBe(RESPONSE_TOO_LARGE_STATUS_TEXT,);
			expect((failure as DataikuError).retryable,).toBe(false,);
		}, { maxResponseBodyBytes: 64, },);
	});

	it("postRawBody rejects an acknowledgement body that stalls after 2xx headers", async () => {
		await withDataikuServer((_req, res,) => {
			res.writeHead(200,);
			res.write("ok",);
		}, async (client,) => {
			const failure = await client.postRawBody("/upload", "payload",).catch((
				error: unknown,
			) => error,);
			expect(failure,).toBeInstanceOf(DataikuError,);
			expect((failure as DataikuError).status,).toBe(0,);
			expect((failure as DataikuError).statusText,).toBe("Request Timeout",);
		}, { requestTimeoutMs: 150, },);
	});
});
