import { describe, expect, it } from "bun:test";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { type AddressInfo } from "node:net";
import { DataikuClient } from "../src/client.js";
import { ClientValidationError, DataikuError } from "../src/errors.js";
import { SqlResource } from "../src/resources/sql.js";

class TestHttpClient {
	constructor(private readonly baseUrl: string) {}

	async get<T = unknown>(path: string): Promise<T> {
		const res = await fetch(`${this.baseUrl}${path}`);
		return this.parseJsonResponse<T>(res);
	}

	async post<T = unknown>(path: string, body?: unknown): Promise<T> {
		const res = await fetch(`${this.baseUrl}${path}`, {
			method: "POST",
			headers: { "content-type": "application/json" },
			body: body === undefined ? undefined : JSON.stringify(body),
		});
		return this.parseJsonResponse<T>(res);
	}

	async getText(path: string): Promise<string> {
		const res = await fetch(`${this.baseUrl}${path}`);
		if (!res.ok) {
			throw new DataikuError(res.status, res.statusText, await res.text());
		}
		return res.text();
	}

	getMaxResponseBodyBytes(): number {
		return Number.MAX_SAFE_INTEGER;
	}

	async getTextLimited(
		path: string,
		maxBytes: number,
	): Promise<{ text: string; truncated: boolean }> {
		const res = await fetch(`${this.baseUrl}${path}`);
		if (!res.ok) {
			throw new DataikuError(res.status, res.statusText, await res.text());
		}
		const bytes = new Uint8Array(await res.arrayBuffer());
		const limit = Math.max(0, Math.floor(maxBytes));
		if (bytes.byteLength <= limit) {
			return { text: new TextDecoder().decode(bytes), truncated: false };
		}
		return { text: new TextDecoder().decode(bytes.subarray(0, limit)), truncated: true };
	}

	private async parseJsonResponse<T>(res: Response): Promise<T> {
		const text = await res.text();
		if (!res.ok) {
			throw new DataikuError(res.status, res.statusText, text);
		}
		return JSON.parse(text) as T;
	}
}

async function readJsonBody(req: IncomingMessage): Promise<unknown> {
	const chunks: Buffer[] = [];
	for await (const chunk of req) {
		chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
	}
	const text = Buffer.concat(chunks).toString("utf8");
	return text ? JSON.parse(text) : undefined;
}

async function withSqlServer(
	handler: (req: IncomingMessage, res: ServerResponse) => Promise<void> | void,
	run: (sql: SqlResource) => Promise<void>,
): Promise<void> {
	const server = createServer((req, res) => {
		void Promise.resolve(handler(req, res)).catch((error: unknown) => {
			res.statusCode = 500;
			res.end(error instanceof Error ? error.message : String(error));
		});
	});
	await new Promise<void>((resolvePromise, rejectPromise) => {
		server.listen(0, "127.0.0.1", (error?: Error) => {
			if (error) {
				rejectPromise(error);
				return;
			}
			resolvePromise();
		});
	});

	const { port } = server.address() as AddressInfo;
	const sql = new SqlResource(new TestHttpClient(`http://127.0.0.1:${String(port)}`) as never);
	try {
		await run(sql);
	} finally {
		await new Promise<void>((resolvePromise, rejectPromise) => {
			server.close((error) => {
				if (error) {
					rejectPromise(error);
					return;
				}
				resolvePromise();
			});
		});
	}
}

describe("SqlResource", () => {
	it("startQuery uses the trailing-slash endpoint and defaults type to sql", async () => {
		await withSqlServer(
			async (req, res) => {
				expect(req.method).toBe("POST");
				expect(req.url).toBe("/public/api/sql/queries/");
				expect(await readJsonBody(req)).toEqual({
					query: "SELECT 1",
					type: "sql",
				});
				res.setHeader("content-type", "application/json");
				res.end(JSON.stringify({ queryId: "q-1", hasResults: true, schema: [] }));
			},
			async (sql) => {
				const result = await sql.startQuery({ query: "SELECT 1" });
				expect(result).toEqual({ queryId: "q-1", hasResults: true, schema: [] });
			},
		);
	});

	it("startQuery forwards database and projectKey when provided", async () => {
		await withSqlServer(
			async (req, res) => {
				expect(req.url).toBe("/public/api/sql/queries/");
				expect(await readJsonBody(req)).toEqual({
					query: "SELECT * FROM workbook",
					connection: "ATHENA_CONN",
					database: "analytics",
					projectKey: "PROJECT",
					type: "sql",
				});
				res.setHeader("content-type", "application/json");
				res.end(JSON.stringify({ queryId: "q-db", hasResults: true, schema: [] }));
			},
			async (sql) => {
				const result = await sql.startQuery({
					query: "SELECT * FROM workbook",
					connection: "ATHENA_CONN",
					database: "analytics",
					projectKey: "PROJECT",
				});
				expect(result.queryId).toBe("q-db");
			},
		);
	});

	it("startQuery preserves a caller-provided type", async () => {
		await withSqlServer(
			async (req, res) => {
				expect(req.url).toBe("/public/api/sql/queries/");
				expect(await readJsonBody(req)).toEqual({
					query: "SELECT * FROM files",
					type: "hdfs",
				});
				res.setHeader("content-type", "application/json");
				res.end(JSON.stringify({ queryId: "q-2", hasResults: true, schema: [] }));
			},
			async (sql) => {
				await sql.startQuery({ query: "SELECT * FROM files", type: "hdfs" });
			},
		);
	});

	it("query retries unsupported dataset queries via the dataset connection", async () => {
		let startCalls = 0;
		await withSqlServer(
			async (req, res) => {
				if (req.method === "POST" && req.url === "/public/api/sql/queries/") {
					startCalls += 1;
					const body = await readJsonBody(req);
					if (startCalls === 1) {
						expect(body).toEqual({
							query: "SELECT * FROM workbook LIMIT 5",
							datasetFullName: "PROJECT.dataset_orders",
							projectKey: "PROJECT",
							type: "sql",
						});
						res.statusCode = 400;
						res.statusMessage = "Bad Request";
						res.end("Connection is neither of SQL nor HDFS type");
						return;
					}

					expect(body).toEqual({
						query: "SELECT * FROM workbook LIMIT 5",
						connection: "ATHENA_CONN",
						database: "analytics",
						projectKey: "PROJECT",
						type: "sql",
					});
					res.setHeader("content-type", "application/json");
					res.end(
						JSON.stringify({
							queryId: "q-3",
							hasResults: true,
							schema: [{ name: "id", type: "int" }],
						}),
					);
					return;
				}

				if (
					req.method === "GET" &&
					req.url === "/public/api/projects/PROJECT/datasets/dataset_orders"
				) {
					res.setHeader("content-type", "application/json");
					res.end(
						JSON.stringify({
							name: "dataset_orders",
							params: { connection: "ATHENA_CONN", schema: "analytics" },
						}),
					);
					return;
				}

				if (req.method === "GET" && req.url === "/public/api/sql/queries/q-3/stream?format=json") {
					res.setHeader("content-type", "application/json");
					res.end("[[1],[2]]");
					return;
				}

				if (req.method === "GET" && req.url === "/public/api/sql/queries/q-3/finish-streaming") {
					res.end("");
					return;
				}

				res.statusCode = 404;
				res.end("unexpected request");
			},
			async (sql) => {
				const result = await sql.query({
					query: "SELECT * FROM workbook LIMIT 5",
					datasetFullName: "PROJECT.dataset_orders",
					projectKey: "PROJECT",
				});
				expect(result).toEqual({
					queryId: "q-3",
					schema: [{ name: "id", type: "int" }],
					columns: [{ name: "id", type: "int" }],
					rows: [[1], [2]],
				});
			},
		);
	});

	it("reports unsupported dataset connections without a usable fallback as validation", async () => {
		await withSqlServer(
			async (req, res) => {
				if (req.method === "POST" && req.url === "/public/api/sql/queries/") {
					res.statusCode = 400;
					res.statusMessage = "Bad Request";
					res.end("Connection is neither of SQL nor HDFS type");
					return;
				}
				if (
					req.method === "GET" &&
					req.url === "/public/api/projects/PROJECT/datasets/dataset_orders"
				) {
					res.setHeader("content-type", "application/json");
					res.end(JSON.stringify({ name: "dataset_orders", params: {} }));
					return;
				}
				res.statusCode = 404;
				res.end("unexpected request");
			},
			async (sql) => {
				const failure = await sql
					.query({
						query: "SELECT 1",
						datasetFullName: "PROJECT.dataset_orders",
					})
					.catch((error: unknown) => error);
				expect(failure).toBeInstanceOf(ClientValidationError);
				expect(failure).toMatchObject({
					code: "validation_failed",
					message:
						'Dataset "PROJECT.dataset_orders" uses a connection that DSS does not support for direct SQL queries. Use --connection with a SQL-compatible connection instead.',
				});
			},
		);
	});

	it("propagates dataset metadata not-found errors during SQL fallback", async () => {
		await withSqlServer(
			async (req, res) => {
				if (req.method === "POST" && req.url === "/public/api/sql/queries/") {
					res.statusCode = 400;
					res.statusMessage = "Bad Request";
					res.end("Connection is neither of SQL nor HDFS type");
					return;
				}
				res.statusCode = 404;
				res.statusMessage = "Not Found";
				res.end("dataset lookup failed");
			},
			async (sql) => {
				const failure = await sql
					.query({
						query: "SELECT 1",
						datasetFullName: "PROJECT.dataset_orders",
					})
					.catch((error: unknown) => error);
				expect(failure).toBeInstanceOf(DataikuError);
				expect(failure).toMatchObject({
					status: 404,
					category: "not_found",
					message: expect.stringContaining("dataset lookup failed"),
				});
			},
		);
	});

	it("propagates dataset metadata forbidden errors during SQL fallback", async () => {
		await withSqlServer(
			async (req, res) => {
				if (req.method === "POST" && req.url === "/public/api/sql/queries/") {
					res.statusCode = 400;
					res.statusMessage = "Bad Request";
					res.end("Connection is neither of SQL nor HDFS type");
					return;
				}
				res.statusCode = 403;
				res.statusMessage = "Forbidden";
				res.end("dataset access denied");
			},
			async (sql) => {
				const failure = await sql
					.query({
						query: "SELECT 1",
						datasetFullName: "PROJECT.dataset_orders",
					})
					.catch((error: unknown) => error);
				expect(failure).toBeInstanceOf(DataikuError);
				expect(failure).toMatchObject({
					status: 403,
					category: "forbidden",
					message: expect.stringContaining("dataset access denied"),
				});
			},
		);
	});

	it("query rethrows unrelated errors unchanged", async () => {
		await withSqlServer(
			async (_req, res) => {
				res.statusCode = 400;
				res.statusMessage = "Bad Request";
				res.end("Some other DSS validation failure");
			},
			async (sql) => {
				const failure = await sql.query({ query: "SELECT 1" }).catch((error: unknown) => error);
				expect(failure).toBeInstanceOf(DataikuError);
				expect(failure).toMatchObject({ category: "validation" });
				expect(failure).toHaveProperty(
					"message",
					expect.stringContaining("Some other DSS validation failure"),
				);
			},
		);
	});

	it("surfaces nested Athena errors in SQL failures", async () => {
		await withSqlServer(
			async (_req, res) => {
				res.statusCode = 500;
				res.statusMessage = "Internal Server Error";
				res.setHeader("content-type", "application/json");
				res.end(
					JSON.stringify({
						message: "Backend failed",
						requestId: "req-sql",
						details: {
							message: "COLUMN_NOT_FOUND: line 1:8: Column 'task_name' cannot be resolved",
						},
					}),
				);
			},
			async (sql) => {
				await expect(sql.query({ query: "SELECT task_name FROM tasks" })).rejects.toThrow(
					"SQL query failed: COLUMN_NOT_FOUND: line 1:8: Column 'task_name' cannot be resolved",
				);
			},
		);
	});
});

/**
 * Harness that exercises SqlResource against the real DataikuClient so the
 * body caps and deadlines take effect.
 */
async function withSqlDataikuServer(
	handler: (req: IncomingMessage, res: ServerResponse) => Promise<void> | void,
	run: (sql: SqlResource) => Promise<void>,
	maxResponseBodyBytes = 512,
	requestTimeoutMs?: number,
): Promise<void> {
	const server = createServer((req, res) => {
		void Promise.resolve(handler(req, res)).catch(() => {
			// A cancelled body may make the server-side write fail; that is
			// expected in overflow tests and must not crash the test.
		});
	});
	await new Promise<void>((resolvePromise, rejectPromise) => {
		server.listen(0, "127.0.0.1", (error?: Error) => {
			if (error) {
				rejectPromise(error);
				return;
			}
			resolvePromise();
		});
	});

	const { port } = server.address() as AddressInfo;
	const client = new DataikuClient({
		url: `http://127.0.0.1:${String(port)}`,
		apiKey: "test",
		projectKey: "TEST",
		maxResponseBodyBytes,
		requestTimeoutMs,
	});
	const sql = new SqlResource(client);
	try {
		await run(sql);
	} finally {
		await new Promise<void>((resolvePromise, rejectPromise) => {
			server.close((error) => {
				if (error) {
					rejectPromise(error);
					return;
				}
				resolvePromise();
			});
			server.closeAllConnections();
		});
	}
}

describe("SqlResource bounded bodies", () => {
	it("streamResults parses bodies within the client's response limit", async () => {
		await withSqlDataikuServer(
			async (req, res) => {
				expect(req.url).toBe("/public/api/sql/queries/q-ok/stream?format=json");
				res.setHeader("content-type", "application/json");
				res.end("[[1],[2]]");
			},
			async (sql) => {
				expect(await sql.streamResults("q-ok")).toEqual([[1], [2]]);
			},
		);
	});

	it("streamResults rejects oversized result sets instead of parsing them", async () => {
		const oversized = JSON.stringify(Array.from({ length: 200 }, (_v, i) => [i, String(i)])); // ~4 KB, well above the 512-byte harness cap
		await withSqlDataikuServer(
			async (req, res) => {
				expect(req.url).toBe("/public/api/sql/queries/q-big/stream?format=json");
				res.setHeader("content-type", "application/json");
				res.end(oversized);
			},
			async (sql) => {
				const failure = await sql.streamResults("q-big").catch((error: unknown) => error);
				expect(failure).toBeInstanceOf(DataikuError);
				expect((failure as DataikuError).status).toBe(0);
				expect((failure as Error).message).toContain("exceeded the 512-byte response limit");
			},
		);
	});

	it("finishStreaming rejects oversized status bodies", async () => {
		await withSqlDataikuServer(
			async (req, res) => {
				expect(req.url).toBe("/public/api/sql/queries/q-fin/finish-streaming");
				res.end(`status ${"x".repeat(2_000)}`);
			},
			async (sql) => {
				const failure = await sql.finishStreaming("q-fin").catch((error: unknown) => error);
				expect(failure).toBeInstanceOf(DataikuError);
				expect((failure as Error).message).toContain("exceeded the 512-byte response limit");
			},
		);
	});

	it("streamResults classifies a non-JSON 200 body as unexpected_response", async () => {
		await withSqlDataikuServer(
			(_req, res) => {
				res.end("<html>login</html>");
			},
			async (sql) => {
				const failure = await sql.streamResults("q-html").catch((error: unknown) => error);
				expect(failure).toBeInstanceOf(DataikuError);
				expect((failure as DataikuError).category).toBe("unexpected_response");
			},
		);
	});

	it("finishStreaming reports a server-side query failure as a DSS validation error", async () => {
		await withSqlDataikuServer(
			(_req, res) => {
				res.end("syntax error");
			},
			async (sql) => {
				const failure = await sql.finishStreaming("q-bad").catch((error: unknown) => error);
				expect(failure).toBeInstanceOf(DataikuError);
				expect((failure as DataikuError).category).toBe("validation");
				expect((failure as DataikuError).status).toBe(200);
			},
		);
	});
});

describe("SqlResource query lifecycle", () => {
	const startPath = "/public/api/sql/queries/";
	const streamPath = `${startPath}q-started/stream?format=json`;
	const finishPath = `${startPath}q-started/finish-streaming`;
	const query = { query: "SELECT 1", datasetFullName: "TEST.orders" };
	const calls = [`POST ${startPath}`, `GET ${streamPath}`, `GET ${finishPath}`];

	function queryServer(
		requests: string[],
		stream: (res: ServerResponse) => void,
		finish: (res: ServerResponse) => void,
	) {
		return (req: IncomingMessage, res: ServerResponse): void => {
			requests.push(`${req.method} ${req.url}`);
			switch (req.url) {
				case startPath:
					res.end(JSON.stringify({ queryId: "q-started", schema: [] }));
					break;
				case streamPath:
					stream(res);
					break;
				case finishPath:
					finish(res);
					break;
				default:
					// Make fallback possible so a replay after start cannot pass unnoticed.
					res.end(JSON.stringify({ params: { connection: "CONN" } }));
			}
		};
	}

	for (const [body, statusText, message] of [
		["[[", "Invalid JSON response", "Expected JSON response body"],
		['[[1],{"id":2}]', "Unexpected Response", "Expected SQL stream results as an array of rows"],
		[
			JSON.stringify([["x".repeat(1_000)]]),
			"Response Too Large",
			"exceeded the 512-byte response limit",
		],
	] as const) {
		it(`finishes once after a stream failure: ${message}`, async () => {
			const requests: string[] = [];
			await withSqlDataikuServer(
				queryServer(
					requests,
					(res) => res.end(body),
					(res) => res.end(),
				),
				async (sql) => {
					await expect(sql.query(query)).rejects.toMatchObject({
						statusText,
						message: expect.stringContaining(message),
					});
				},
			);
			expect(requests).toEqual(calls);
		});
	}

	for (const [status, body] of [
		[502, "Bad Gateway"],
		[504, "SYNTAX_ERROR: gateway could not parse the query service response"],
		[500, "Query service overloaded"],
		[500, "GATEWAY_ERROR: upstream failed while loading table metadata"],
		[503, JSON.stringify({ message: "SQL service unavailable" })],
		[
			500,
			JSON.stringify({ message: "Upstream failure", details: { message: "Column service busy" } }),
		],
		[500, JSON.stringify({ errorType: "SqlGatewayException", message: "Athena offline" })],
		[500, JSON.stringify({ errorType: "java.sql.SQLException", message: "Query gateway timeout" })],
	] as const) {
		it(`keeps an unconfirmed start transient and one-shot: ${status} ${body}`, async () => {
			const requests: string[] = [];
			await withSqlDataikuServer(
				(req, res) => {
					requests.push(`${req.method} ${req.url}`);
					res.statusCode = status;
					res.end(body);
				},
				async (sql) => {
					await expect(sql.query(query)).rejects.toMatchObject({
						status,
						category: "transient",
						retryable: true,
						body,
						retry: { attempts: 1, enabled: false },
					});
				},
			);
			expect(requests).toEqual([`POST ${startPath}`]);
		});
	}

	it("retries a recoverable SQL start but stops on a database rejection", async () => {
		const requests: string[] = [];
		const rejection = 'ERROR: function "missing_fn"(integer) does not exist';
		await withSqlDataikuServer(
			(req, res) => {
				requests.push(`${req.method} ${req.url}`);
				res.statusCode = 500;
				res.end(
					JSON.stringify(
						requests.length === 1
							? { errorType: "java.sql.SQLRecoverableException", message: "SQL connection lost" }
							: { message: rejection },
					),
				);
			},
			async (sql) => {
				await expect(sql.query({ ...query, retryMaxAttempts: 3 })).rejects.toMatchObject({
					category: "validation",
					definiteFailure: true,
					retryable: false,
					retry: { attempts: 2 },
					message: expect.stringContaining(rejection),
				});
			},
		);
		expect(requests).toEqual([`POST ${startPath}`, `POST ${startPath}`]);
	});

	it("does not stream or finish without a query id", async () => {
		const requests: string[] = [];
		await withSqlDataikuServer(
			(req, res) => {
				requests.push(`${req.method} ${req.url}`);
				res.end(JSON.stringify({ queryId: " " }));
			},
			async (sql) => {
				await expect(sql.query(query)).rejects.toMatchObject({
					category: "unexpected_response",
					retryable: false,
				});
			},
		);
		expect(requests).toEqual([`POST ${startPath}`]);
	});

	it("reports a stream SQL rejection once, without retrying or masking it with a finish error", async () => {
		const requests: string[] = [];
		await withSqlDataikuServer(
			queryServer(
				requests,
				(res) => {
					res.statusCode = 500;
					res.end("SQL syntax error near SELECT");
				},
				(res) => res.end("cursor not available"),
			),
			async (sql) => {
				await expect(sql.query(query)).rejects.toMatchObject({
					status: 500,
					message: "500 Internal Server Error: SQL query failed: SQL syntax error near SELECT",
					category: "validation",
					retryable: false,
				});
			},
		);
		expect(requests).toEqual(calls);
	});

	it("does not fallback when an invalid SQL start response merely mentions the unsupported dataset error", async () => {
		const requests: string[] = [];
		await withSqlDataikuServer(
			(req, res) => {
				requests.push(`${req.method} ${req.url}`);
				res.end("Connection is neither of SQL nor HDFS type");
			},
			async (sql) => {
				await expect(sql.query(query)).rejects.toMatchObject({
					category: "unexpected_response",
					status: 200,
				});
			},
		);
		expect(requests).toEqual([`POST ${startPath}`]);
	});

	it("does not retry a failing finish or replay a started dataset query", async () => {
		const requests: string[] = [];
		await withSqlDataikuServer(
			queryServer(
				requests,
				(res) => res.end("[[1]]"),
				(res) => {
					res.statusCode = 500;
					res.setHeader("x-request-id", "req-finish");
					res.end(
						JSON.stringify({
							message: "Connection is neither of SQL nor HDFS type",
							errorType: "java.sql.SQLException",
						}),
					);
				},
			),
			async (sql) => {
				await expect(sql.query(query)).rejects.toMatchObject({
					status: 500,
					requestId: "req-finish",
					category: "validation",
					retry: { attempts: 1 },
					body: expect.stringContaining("java.sql.SQLException"),
					message: expect.stringContaining("Connection is neither of SQL nor HDFS type"),
				});
			},
		);
		expect(requests).toEqual(calls);
	});

	it("keeps the original stream read timeout when finish also fails", async () => {
		const requests: string[] = [];
		await withSqlDataikuServer(
			queryServer(
				requests,
				(res) => res.write("[["),
				(res) => {
					res.statusCode = 503;
					res.end("Finish endpoint unavailable");
				},
			),
			async (sql) => {
				await expect(sql.query(query)).rejects.toMatchObject({
					status: 0,
					statusText: "Request Timeout",
					message: expect.stringContaining("while reading the response body"),
				});
			},
			512,
			300,
		);
		expect(requests).toEqual(calls);
	});

	it("bounds cleanup even when the finish response body stalls", async () => {
		const requests: string[] = [];
		// Exercise the real transport deadline: the finish body never ends.
		await withSqlDataikuServer(
			queryServer(
				requests,
				(res) => res.end("[["),
				(res) => res.write("partial status"),
			),
			async (sql) => {
				const start = performance.now();
				await expect(sql.query(query)).rejects.toMatchObject({
					statusText: "Invalid JSON response",
					message: expect.stringContaining("Expected JSON response body"),
				});
				expect(performance.now() - start).toBeLessThan(9_000);
			},
			512,
			10_000,
		);
		expect(requests).toEqual(calls);
	}, 15_000);
});
