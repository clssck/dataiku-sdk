import { describe, expect, it } from "bun:test";

import * as fs from "node:fs";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { type AddressInfo } from "node:net";
import * as os from "node:os";
import * as path from "node:path";
import { gunzipSync } from "node:zlib";
import { ClientValidationError, DataikuError } from "../src/errors.js";
import {
	DataikuClient,
	type JupyterNotebookContent,
	type SqlNotebookContent,
} from "../src/index.js";
import { buildDatasetCloneSettings, DatasetsResource } from "../src/resources/datasets.js";
import { stableHash } from "../src/utils/stable-hash.js";

const FINISH_STREAMING_PATH = /\/finish-streaming\/\?readSessionId=[0-9a-f-]{36}$/;

/**
 * Starts a mock DSS server. Dataset finish-streaming checks answer 200 with an
 * empty body unless `handleFinishStreaming` routes them to the handler.
 */
async function withTestServer(
	handler: (req: IncomingMessage, res: ServerResponse) => Promise<void> | void,
	run: (url: string) => Promise<void>,
	options: { handleFinishStreaming?: boolean } = {},
): Promise<void> {
	const server = createServer((req, res) => {
		if (!options.handleFinishStreaming && FINISH_STREAMING_PATH.test(req.url ?? "")) {
			res.statusCode = 200;
			res.end();
			return;
		}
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
	const url = `http://127.0.0.1:${String(port)}`;

	try {
		await run(url);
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

async function readRequestBody(req: IncomingMessage): Promise<string> {
	let body = "";
	for await (const chunk of req) {
		body += chunk.toString();
	}
	return body;
}

describe("DatasetsResource.preview", () => {
	it("returns structured preview rows", async () => {
		await withTestServer(
			(req, res) => {
				expect(req.method).toBe("GET");
				// One probe row beyond the requested cap is streamed to detect
				// truncation; a dataset with exactly maxRows rows still reports
				// truncated:false and the probe row is discarded.
				expect(req.url).toContain(
					"/public/api/projects/TEST/datasets/sample/data/?format=tsv-excel-header&limit=3",
				);
				res.statusCode = 200;
				res.setHeader("Content-Type", "text/tab-separated-values; charset=utf-8");
				res.end("name\tcity\nAlice\tParis\nBob\tBerlin\n");
			},
			async (url) => {
				const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
				const preview = await client.datasets.preview("sample", { maxRows: 2 });
				expect(preview).toEqual({
					columns: [{ name: "name" }, { name: "city" }],
					rows: [
						["Alice", "Paris"],
						["Bob", "Berlin"],
					],
					rowCount: 2,
					truncated: false,
					limit: 2,
				});
			},
		);
	});

	it("reports truncated when the dataset holds more rows than requested", async () => {
		await withTestServer(
			(req, res) => {
				res.statusCode = 200;
				res.setHeader("Content-Type", "text/tab-separated-values; charset=utf-8");
				res.end("name\tcity\nAlice\tParis\nBob\tBerlin\nCarole\tLyon\n");
			},
			async (url) => {
				const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
				const preview = await client.datasets.preview("sample", { maxRows: 2 });
				expect(preview).toEqual({
					columns: [{ name: "name" }, { name: "city" }],
					rows: [
						["Alice", "Paris"],
						["Bob", "Berlin"],
					],
					rowCount: 2,
					truncated: true,
					limit: 2,
				});
			},
		);
	});

	it("times out stalled preview bodies after headers", async () => {
		await withTestServer(
			(req, res) => {
				expect(req.method).toBe("GET");
				expect(req.url).toContain("/public/api/projects/TEST/datasets/sample/data/");
				res.writeHead(200, { "Content-Type": "text/tab-separated-values; charset=utf-8" });
				res.flushHeaders();
				setTimeout(() => res.end(""), 200);
			},
			async (url) => {
				const client = new DataikuClient({
					url,
					apiKey: "test-key",
					projectKey: "TEST",
					requestTimeoutMs: 50,
				});
				const error = await client.datasets.preview("sample").catch((caught: unknown) => caught);
				expect(error).toBeInstanceOf(DataikuError);
				expect((error as DataikuError).status).toBe(0);
				expect((error as Error).message).toContain("timed out after 50ms");
			},
		);
	});
});

async function withDownloadDir(
	run: (outputPath: string, tempDir: string) => Promise<void>,
): Promise<void> {
	const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), "dataiku-dataset-download-"));
	const outputPath = path.join(tempDir, "sample.csv");
	fs.writeFileSync(outputPath, "previous export\n");
	try {
		await run(outputPath, tempDir);
	} finally {
		fs.rmSync(tempDir, { recursive: true, force: true });
	}
}

describe("DatasetsResource.download", () => {
	it("writes an uncompressed CSV when the output path ends in .csv", async () => {
		const warnings: { method: string; errors: string[] }[] = [];

		await withTestServer(
			(req, res) => {
				expect(req.method).toBe("GET");
				expect(req.url).toContain("/public/api/projects/TEST/datasets/sample/data/");
				res.statusCode = 200;
				res.setHeader("Content-Type", "text/tab-separated-values; charset=utf-8");
				res.end("name\tcity\nAlice\tParis\n");
			},
			async (url) => {
				const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), "dataiku-dataset-download-"));
				const outputPath = path.join(tempDir, "sample.csv");

				try {
					const client = new DataikuClient({
						url,
						apiKey: "test-key",
						projectKey: "TEST",
						onValidationWarning: (method, errors) => {
							warnings.push({ method, errors });
						},
					});

					const { path: writtenPath } = await client.datasets.download("sample", {
						outputPath,
						validateColumns: [{ name: "name" }, { name: "city" }],
					});
					const fileBuffer = fs.readFileSync(writtenPath);

					expect(path.resolve(writtenPath)).toBe(path.resolve(outputPath));
					expect(fileBuffer[0]).not.toBe(0x1f);
					expect(fileBuffer[1]).not.toBe(0x8b);
					expect(fileBuffer.toString("utf8")).toBe("name,city\nAlice,Paris\n");
					expect(warnings).toEqual([]);
				} finally {
					fs.rmSync(tempDir, { recursive: true, force: true });
				}
			},
		);
	});

	it("emits validation warnings when downloaded columns do not match the header row", async () => {
		const warnings: { method: string; errors: string[] }[] = [];

		await withTestServer(
			(req, res) => {
				expect(req.method).toBe("GET");
				expect(req.url).toContain("/public/api/projects/TEST/datasets/sample/data/");
				res.statusCode = 200;
				res.setHeader("Content-Type", "text/tab-separated-values; charset=utf-8");
				res.end("name\tcountry\nAlice\tFrance\n");
			},
			async (url) => {
				const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), "dataiku-dataset-download-"));
				const outputPath = path.join(tempDir, "sample.csv");

				try {
					const client = new DataikuClient({
						url,
						apiKey: "test-key",
						projectKey: "TEST",
						onValidationWarning: (method, errors) => {
							warnings.push({ method, errors });
						},
					});

					const { path: writtenPath } = await client.datasets.download("sample", {
						outputPath,
						validateColumns: [{ name: "name" }, { name: "city" }],
					});

					expect(fs.readFileSync(writtenPath, "utf8")).toBe("name,country\nAlice,France\n");
				} finally {
					fs.rmSync(tempDir, { recursive: true, force: true });
				}
			},
		);

		expect(warnings).toEqual([
			{
				method: "datasets.download(sample)",
				errors: ['Missing expected column: "city"', 'Unexpected column in stream: "country"'],
			},
		]);
	});

	it("keeps the default .csv.gz naming and gzip compression for directory outputs", async () => {
		await withTestServer(
			(req, res) => {
				expect(req.method).toBe("GET");
				expect(req.url).toContain("/public/api/projects/TEST/datasets/sample%20dataset/data/");
				res.statusCode = 200;
				res.setHeader("Content-Type", "text/tab-separated-values; charset=utf-8");
				res.end("name\tcity\nAlice\tParis\n");
			},
			async (url) => {
				const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), "dataiku-dataset-download-"));

				try {
					const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
					const { path: writtenPath } = await client.datasets.download("sample dataset", {
						outputPath: tempDir,
					});
					const fileBuffer = fs.readFileSync(writtenPath);

					expect(writtenPath).toBe(path.join(tempDir, "sample dataset.csv.gz"));
					expect(fileBuffer[0]).toBe(0x1f);
					expect(fileBuffer[1]).toBe(0x8b);
					expect(gunzipSync(fileBuffer).toString("utf8")).toBe("name,city\nAlice,Paris\n");
				} finally {
					fs.rmSync(tempDir, { recursive: true, force: true });
				}
			},
		);
	});

	it("reports truncated=true and the written row count when data exceeds the limit", async () => {
		await withTestServer(
			(_req, res) => {
				res.statusCode = 200;
				res.setHeader("Content-Type", "text/tab-separated-values; charset=utf-8");
				res.end("name\nA\nB\nC\nD\nE\n");
			},
			async (url) => {
				const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), "dataiku-dataset-download-"));
				try {
					const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
					const result = await client.datasets.download("sample", {
						outputPath: path.join(tempDir, "out.csv"),
						limit: 2,
					});
					expect(result.truncated).toBe(true);
					expect(result.rows).toBe(2);
					expect(result.limit).toBe(2);
					expect(fs.readFileSync(result.path, "utf-8")).toBe("name\nA\nB\n");
				} finally {
					fs.rmSync(tempDir, { recursive: true, force: true });
				}
			},
		);
	});

	it("creates a missing output directory before writing the download", async () => {
		const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), "dataiku-dataset-download-"));
		const outputPath = path.join(tempDir, "nested", "missing", "sample.csv");
		let observedUrl = "";

		try {
			expect(fs.existsSync(path.dirname(outputPath))).toBe(false);
			const resource = new DatasetsResource({
				resolveProjectKey: (projectKey?: string) => projectKey ?? "TEST",
				stream: async (url: string) => {
					observedUrl = url;
					return {
						body: new ReadableStream<Uint8Array>({
							start(controller) {
								controller.enqueue(new TextEncoder().encode("name\tcity\nAlice\tParis\n"));
								controller.close();
							},
						}),
					};
				},
				getTextLimited: async () => "",
			} as unknown as DataikuClient);

			const result = await resource.download("sample", { outputPath, projectKey: "TEST" });

			expect(observedUrl).toMatch(
				/^\/public\/api\/projects\/TEST\/datasets\/sample\/data\/\?format=tsv-excel-header&limit=100001&readSessionId=[0-9a-f-]{36}$/,
			);
			expect(result).toEqual({
				path: path.resolve(outputPath),
				rows: 1,
				truncated: false,
				limit: 100_000,
			});
			expect(fs.readFileSync(outputPath, "utf8")).toBe("name,city\nAlice,Paris\n");
		} finally {
			fs.rmSync(tempDir, { recursive: true, force: true });
		}
	});

	it("fails when the server rejects finish-streaming after a complete stream", async () => {
		const dataSessionIds: string[] = [];
		const finishSessionIds: string[] = [];
		await withTestServer(
			(req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				const sessionId = url.searchParams.get("readSessionId") ?? "";
				if (url.pathname === "/public/api/projects/TEST/datasets/sample/finish-streaming/") {
					finishSessionIds.push(sessionId);
					res.statusCode = 500;
					res.setHeader("Content-Type", "application/json");
					res.end(JSON.stringify({ message: "Stream was interrupted on the server" }));
					return;
				}
				expect(url.pathname).toBe("/public/api/projects/TEST/datasets/sample/data/");
				dataSessionIds.push(sessionId);
				res.statusCode = 200;
				res.setHeader("Content-Type", "text/tab-separated-values; charset=utf-8");
				res.end("name\tcity\nAlice\tParis\nBob\tBerlin\n");
			},
			async (url) => {
				const client = new DataikuClient({
					url,
					apiKey: "test-key",
					projectKey: "TEST",
					retryMaxAttempts: 1,
				});
				const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), "dataiku-dataset-download-"));
				const outputPath = path.join(tempDir, "sample.csv");
				try {
					await expect(client.datasets.preview("sample", { maxRows: 5 })).rejects.toBeInstanceOf(
						DataikuError,
					);
					await expect(client.datasets.assertRowCount("sample", 2)).rejects.toBeInstanceOf(
						DataikuError,
					);
					await expect(client.datasets.download("sample", { outputPath })).rejects.toBeInstanceOf(
						DataikuError,
					);
					expect(fs.existsSync(outputPath)).toBe(false);

					// A preview truncated at its cap never reaches the natural end, so
					// no finish-streaming check is sent and the preview succeeds.
					const truncated = await client.datasets.preview("sample", { maxRows: 1 });
					expect(truncated.truncated).toBe(true);
				} finally {
					fs.rmSync(tempDir, { recursive: true, force: true });
				}
			},
			{ handleFinishStreaming: true },
		);

		expect(dataSessionIds).toHaveLength(4);
		expect(finishSessionIds).toEqual(dataSessionIds.slice(0, 3));
		for (const id of dataSessionIds) expect(id).toMatch(/^[0-9a-f-]{36}$/);
		expect(new Set(dataSessionIds).size).toBe(4);
	});

	describe("preserving the destination", () => {
		it("keeps the previous file when the stream breaks mid-response", async () => {
			await withTestServer(
				(_req, res) => {
					res.statusCode = 200;
					res.setHeader("Content-Type", "text/tab-separated-values; charset=utf-8");
					res.setHeader("Content-Length", "1000");
					res.write("name\tcity\nAlice\tParis\n", () => res.socket?.destroy());
				},
				async (url) => {
					const client = new DataikuClient({
						url,
						apiKey: "test-key",
						projectKey: "TEST",
						retryMaxAttempts: 1,
					});
					await withDownloadDir(async (outputPath, tempDir) => {
						await expect(client.datasets.download("sample", { outputPath })).rejects.toThrow();
						expect(fs.readFileSync(outputPath, "utf8")).toBe("previous export\n");
						expect(fs.readdirSync(tempDir)).toEqual(["sample.csv"]);
					});
				},
			);
		});

		it("keeps the previous file when finish-streaming fails", async () => {
			await withTestServer(
				(req, res) => {
					if (req.url?.includes("/finish-streaming/")) {
						res.statusCode = 500;
						res.setHeader("Content-Type", "application/json");
						res.end(JSON.stringify({ message: "Stream was interrupted on the server" }));
						return;
					}
					res.statusCode = 200;
					res.setHeader("Content-Type", "text/tab-separated-values; charset=utf-8");
					res.end("name\tcity\nAlice\tParis\n");
				},
				async (url) => {
					const client = new DataikuClient({
						url,
						apiKey: "test-key",
						projectKey: "TEST",
						retryMaxAttempts: 1,
					});
					await withDownloadDir(async (outputPath, tempDir) => {
						await expect(client.datasets.download("sample", { outputPath })).rejects.toBeInstanceOf(
							DataikuError,
						);
						expect(fs.readFileSync(outputPath, "utf8")).toBe("previous export\n");
						expect(fs.readdirSync(tempDir)).toEqual(["sample.csv"]);
					});
				},
				{ handleFinishStreaming: true },
			);
		});

		it("replaces the previous file after a complete download and leaves no temp file", async () => {
			await withTestServer(
				(_req, res) => {
					res.statusCode = 200;
					res.setHeader("Content-Type", "text/tab-separated-values; charset=utf-8");
					res.end("name\tcity\nAlice\tParis\n");
				},
				async (url) => {
					const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
					await withDownloadDir(async (outputPath, tempDir) => {
						const result = await client.datasets.download("sample", { outputPath });
						expect(result.rows).toBe(1);
						expect(fs.readFileSync(outputPath, "utf8")).toBe("name,city\nAlice,Paris\n");
						expect(fs.readdirSync(tempDir)).toEqual(["sample.csv"]);
					});
				},
			);
		});
	});
});

function buildBatchedTsv(rowCount: number): { tsv: string; expectedCsv: string } {
	const tsv: string[] = ["id\tname\tamount\tnote\n"];
	const csv: string[] = ["id,name,amount,note\n"];
	for (let i = 0; i < rowCount; i++) {
		const name = `user-${String(i).padStart(7, "0")}`;
		const note = `row-payload-${"x".repeat(120)}-${String(i).padStart(7, "0")}`;
		tsv.push(`${String(i)}\t${name}\t${String(i * 7)}\t${note}\n`);
		csv.push(`${String(i)},${name},${String(i * 7)},${note}\n`);
	}
	return { tsv: tsv.join(""), expectedCsv: csv.join("") };
}

describe("DatasetsResource.download CSV batching", () => {
	// ~162 bytes per row: 2k rows span several full 64 KiB output batches and
	// still leave a partial batch at EOF. The truncation limit below stops after
	// a flushed batch with rows still pending in the batch being filled.
	const rows = 2_000;
	const truncatedRows = 1_500;

	it("writes batched plain exports byte-identically across batch boundaries", async () => {
		const { tsv, expectedCsv } = buildBatchedTsv(rows);
		// Guard: at least four full 64 KiB batches plus a partial tail, so the
		// boundary/truncation behavior below is genuinely exercised.
		expect(tsv.length).toBeGreaterThan(4 * 64 * 1024);
		const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), "dataiku-dataset-download-"));
		try {
			await withTestServer(
				(_req, res) => {
					res.statusCode = 200;
					res.setHeader("Content-Type", "text/tab-separated-values; charset=utf-8");
					res.end(tsv);
				},
				async (url) => {
					const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
					const result = await client.datasets.download("sample", {
						outputPath: path.join(tempDir, "out.csv"),
						limit: rows,
					});
					expect(result.rows).toBe(rows);
					expect(result.truncated).toBe(false);
					expect(fs.readFileSync(result.path, "utf8")).toBe(expectedCsv);
				},
			);
		} finally {
			fs.rmSync(tempDir, { recursive: true, force: true });
		}
	});

	it("decompresses gzip exports to the same batched bytes", async () => {
		const { tsv, expectedCsv } = buildBatchedTsv(rows);
		const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), "dataiku-dataset-download-"));
		try {
			await withTestServer(
				(_req, res) => {
					res.statusCode = 200;
					res.setHeader("Content-Type", "text/tab-separated-values; charset=utf-8");
					res.end(tsv);
				},
				async (url) => {
					const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
					const result = await client.datasets.download("sample", {
						outputPath: path.join(tempDir, "out.csv.gz"),
						limit: rows,
					});
					const unpacked = gunzipSync(fs.readFileSync(result.path)).toString("utf8");
					expect(result.rows).toBe(rows);
					expect(unpacked).toBe(expectedCsv);
				},
			);
		} finally {
			fs.rmSync(tempDir, { recursive: true, force: true });
		}
	});

	it("flushes rows queued before truncation and never writes beyond the limit", async () => {
		const { tsv } = buildBatchedTsv(rows);
		const expectedCsv = buildBatchedTsv(truncatedRows).expectedCsv;
		const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), "dataiku-dataset-download-"));
		try {
			await withTestServer(
				(_req, res) => {
					res.statusCode = 200;
					res.setHeader("Content-Type", "text/tab-separated-values; charset=utf-8");
					res.end(tsv);
				},
				async (url) => {
					const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
					const result = await client.datasets.download("sample", {
						outputPath: path.join(tempDir, "out.csv"),
						limit: truncatedRows,
					});
					expect(result.rows).toBe(truncatedRows);
					expect(result.truncated).toBe(true);
					expect(fs.readFileSync(result.path, "utf8")).toBe(expectedCsv);
				},
			);
		} finally {
			fs.rmSync(tempDir, { recursive: true, force: true });
		}
	});

	it("stops reading the response once the row limit is reached", async () => {
		const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), "dataiku-dataset-download-"));
		try {
			// A server that ignores the requested limit and never ends the body:
			// the export must cancel the response instead of draining it forever.
			let closed: () => void;
			const connectionClosed = new Promise<void>((resolve) => {
				closed = resolve;
			});
			await withTestServer(
				(_req, res) => {
					res.statusCode = 200;
					res.setHeader("Content-Type", "text/tab-separated-values; charset=utf-8");
					res.write("name\tcity\n");
					// Refill whenever the socket drains, until the client hangs up.
					const pump = () => {
						while (!res.destroyed && res.write("Alice\tParis\n".repeat(100)));
					};
					res.on("drain", pump);
					res.on("close", () => {
						res.off("drain", pump);
						closed();
					});
					pump();
				},
				async (url) => {
					const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
					const result = await client.datasets.download("sample", {
						outputPath: path.join(tempDir, "out.csv"),
						limit: 3,
					});
					expect(result).toMatchObject({ rows: 3, truncated: true });
					expect(fs.readFileSync(result.path, "utf8")).toBe(
						"name,city\nAlice,Paris\nAlice,Paris\nAlice,Paris\n",
					);
					await connectionClosed;
				},
			);
		} finally {
			fs.rmSync(tempDir, { recursive: true, force: true });
		}
	}, 5_000);

	it("flushes an unterminated final row queued below the batch budget", async () => {
		const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), "dataiku-dataset-download-"));
		try {
			await withTestServer(
				(_req, res) => {
					res.statusCode = 200;
					res.setHeader("Content-Type", "text/tab-separated-values; charset=utf-8");
					// No trailing newline: the last row exists only in the decoder
					// tail and in the pending partial batch at EOF.
					res.end("name\tcity\nAlice\tParis");
				},
				async (url) => {
					const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
					const result = await client.datasets.download("sample", {
						outputPath: path.join(tempDir, "out.csv"),
					});
					expect(result.rows).toBe(1);
					expect(result.truncated).toBe(false);
					expect(fs.readFileSync(result.path, "utf8")).toBe("name,city\nAlice,Paris\n");
				},
			);
		} finally {
			fs.rmSync(tempDir, { recursive: true, force: true });
		}
	});

	it("exports header-only and empty responses without extra rows", async () => {
		const cases = [
			{ body: "name\tcity\n", expected: "name,city\n" },
			{ body: "", expected: "" },
		];
		for (const testCase of cases) {
			const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), "dataiku-dataset-download-"));
			try {
				await withTestServer(
					(_req, res) => {
						res.statusCode = 200;
						res.setHeader("Content-Type", "text/tab-separated-values; charset=utf-8");
						res.end(testCase.body);
					},
					async (url) => {
						const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
						const result = await client.datasets.download("sample", {
							outputPath: path.join(tempDir, "out.csv"),
						});
						expect(result.rows).toBe(0);
						expect(result.truncated).toBe(false);
						expect(fs.readFileSync(result.path, "utf8")).toBe(testCase.expected);
					},
				);
			} finally {
				fs.rmSync(tempDir, { recursive: true, force: true });
			}
		}
	});
});

describe("DatasetsResource TSV stream bounds", () => {
	const oversizedField = "x".repeat(16 * 1024 * 1024 + 9);
	const previewServer = (_req: IncomingMessage, res: ServerResponse): void => {
		res.statusCode = 200;
		res.setHeader("Content-Type", "text/tab-separated-values; charset=utf-8");
		res.end(`name\tblob\tcity\nAlice\t${oversizedField}\tParis\n`);
	};

	it("fails closed on preview when a field exceeds the decoded-byte limit", async () => {
		await withTestServer(
			(_req, res) => {
				res.statusCode = 200;
				res.setHeader("Content-Type", "text/tab-separated-values; charset=utf-8");
				res.end(`name\tcity\nAlice\t${oversizedField}\n`);
			},
			async (url) => {
				const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
				const error = await client.datasets
					.preview("sample", { maxRows: 2 })
					.catch((caught: unknown) => caught);
				expect(error).toMatchObject({ name: "ClientValidationError", code: "validation_failed" });
				expect((error as Error).message).toContain("TSV field exceeded");
			},
		);
	});

	it("fails closed on assert-count when an oversized field arrives", async () => {
		await withTestServer(
			(_req, res) => {
				res.statusCode = 200;
				res.setHeader("Content-Type", "text/tab-separated-values; charset=utf-8");
				res.end(`name\n${oversizedField}\n`);
			},
			async (url) => {
				const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
				const error = await client.datasets
					.assertRowCount("sample", 5)
					.catch((caught: unknown) => caught);
				expect(error).toBeInstanceOf(ClientValidationError);
				expect((error as Error).message).toContain("TSV field exceeded");
			},
		);
	});

	it("names the oversized column and suggests --columns in the field error", async () => {
		await withTestServer(previewServer, async (url) => {
			const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
			const error = await client.datasets
				.preview("sample", { maxRows: 2 })
				.catch((caught: unknown) => caught);
			expect(error).toBeInstanceOf(ClientValidationError);
			const message = (error as Error).message;
			expect(message).toContain('column "blob"');
			expect(message).toContain("--columns");
			expect(message).toContain("a single cell is limited to 16 MiB");

			const countError = await client.datasets
				.assertRowCount("sample", 5)
				.catch((caught: unknown) => caught);
			expect((countError as Error).message).toContain('column "blob"');
			expect((countError as Error).message).toContain("--columns");
		});
	});

	it("reports the column index when the header row is not known yet", async () => {
		await withTestServer(
			(_req, res) => {
				res.statusCode = 200;
				res.setHeader("Content-Type", "text/tab-separated-values; charset=utf-8");
				res.end(`a\t${oversizedField}\n`);
			},
			async (url) => {
				const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
				const error = await client.datasets
					.preview("sample", { maxRows: 2 })
					.catch((caught: unknown) => caught);
				expect((error as Error).message).toContain("column index 1");
				expect((error as Error).message).toContain("--columns");
			},
		);
	});

	it("names the column and hints --columns when a row exceeds the row cap", async () => {
		const resource = new DatasetsResource({
			resolveProjectKey: (projectKey?: string) => projectKey ?? "TEST",
			getRequestTimeoutMs: () => 30_000,
			stream: async () => ({
				body: new ReadableStream<Uint8Array>({
					start(controller) {
						const cell = "y".repeat(15 * 1024 * 1024);
						controller.enqueue(new TextEncoder().encode("c0\tc1\tc2\tc3\tc4\tc5\n"));
						// Six cells of 15 MiB stay under the 16 MiB field cap but pass 64 MiB per row.
						controller.enqueue(
							new TextEncoder().encode(`${[cell, cell, cell, cell, cell, cell].join("\t")}\n`),
						);
						controller.close();
					},
				}),
			}),
			getTextLimited: async () => "",
		} as unknown as DataikuClient);
		const error = await resource
			.preview("sample", { maxRows: 1, projectKey: "TEST" })
			.catch((caught: unknown) => caught);
		expect(error).toBeInstanceOf(ClientValidationError);
		const message = (error as Error).message;
		expect(message).toContain("TSV row exceeded 64 MiB");
		expect(message).toContain('column "c4"');
		expect(message).toContain("--columns");
	});

	it("downloads successfully when --columns excludes the oversized column", async () => {
		await withTestServer(
			async (req, res) => {
				expect(req.method).toBe("POST");
				const body = JSON.parse(await readRequestBody(req)) as { columns?: string[] };
				res.statusCode = 200;
				res.setHeader("Content-Type", "text/tab-separated-values; charset=utf-8");
				if (body.columns?.includes("blob")) {
					res.end(`name\tblob\nAlice\t${oversizedField}\n`);
					return;
				}
				res.end("name\tcity\nAlice\tParis\n");
			},
			async (url) => {
				const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), "dataiku-dataset-download-"));
				try {
					const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
					const failed = await client.datasets
						.download("sample", {
							outputPath: path.join(tempDir, "all.csv"),
							columns: ["name", "blob"],
						})
						.catch((caught: unknown) => caught);
					expect((failed as Error).message).toContain('column "blob"');

					const result = await client.datasets.download("sample", {
						outputPath: path.join(tempDir, "slim.csv"),
						columns: ["name", "city"],
					});
					expect(result.rows).toBe(1);
					expect(fs.readFileSync(result.path, "utf8")).toBe("name,city\nAlice,Paris\n");
				} finally {
					fs.rmSync(tempDir, { recursive: true, force: true });
				}
			},
		);
	});

	it("removes the partial download and fails closed on an unterminated quoted field", async () => {
		await withTestServer(
			(_req, res) => {
				res.statusCode = 200;
				res.setHeader("Content-Type", "text/tab-separated-values; charset=utf-8");
				res.end(`name\tcity\n"${oversizedField}`);
			},
			async (url) => {
				const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), "dataiku-dataset-download-"));
				const outputPath = path.join(tempDir, "sample.csv");
				try {
					const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
					const error = await client.datasets
						.download("sample", { outputPath })
						.catch((caught: unknown) => caught);
					expect(error).toBeInstanceOf(ClientValidationError);
					expect((error as Error).message).toContain("TSV field exceeded");
					expect(fs.existsSync(outputPath)).toBe(false);
				} finally {
					fs.rmSync(tempDir, { recursive: true, force: true });
				}
			},
		);
	});

	it("preserves multi-byte characters split across response chunks in preview", async () => {
		const resource = new DatasetsResource({
			resolveProjectKey: (projectKey?: string) => projectKey ?? "TEST",
			getRequestTimeoutMs: () => 30_000,
			stream: async () => ({
				body: new ReadableStream<Uint8Array>({
					start(controller) {
						// "café" is split between the 0xC3 and 0xA9 bytes so the
						// decoder state must survive the chunk boundary.
						controller.enqueue(new TextEncoder().encode("name\tcity\ncaf"));
						controller.enqueue(new Uint8Array([0xc3]));
						controller.enqueue(new Uint8Array([0xa9]));
						controller.enqueue(new TextEncoder().encode("\tParis\n"));
						controller.close();
					},
				}),
			}),
			getTextLimited: async () => "",
		} as unknown as DataikuClient);

		const preview = await resource.preview("sample", { maxRows: 1, projectKey: "TEST" });
		expect(preview).toEqual({
			columns: [{ name: "name" }, { name: "city" }],
			rows: [["café", "Paris"]],
			rowCount: 1,
			truncated: false,
			limit: 1,
		});
	});

	it("preserves multi-byte characters split across response chunks in downloads", async () => {
		const resource = new DatasetsResource({
			resolveProjectKey: (projectKey?: string) => projectKey ?? "TEST",
			stream: async () => ({
				body: new ReadableStream<Uint8Array>({
					start(controller) {
						controller.enqueue(new TextEncoder().encode("name\tcity\ncaf"));
						controller.enqueue(new Uint8Array([0xc3]));
						controller.enqueue(new Uint8Array([0xa9]));
						controller.enqueue(new TextEncoder().encode("\tParis\n"));
						controller.close();
					},
				}),
			}),
			getTextLimited: async () => "",
		} as unknown as DataikuClient);
		const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), "dataiku-dataset-download-"));
		const outputPath = path.join(tempDir, "sample.csv");
		try {
			await resource.download("sample", { outputPath, projectKey: "TEST" });
			expect(fs.readFileSync(outputPath, "utf8")).toBe("name,city\ncafé,Paris\n");
		} finally {
			fs.rmSync(tempDir, { recursive: true, force: true });
		}
	});
});

describe("DatasetsResource spreadsheet-safe export", () => {
	const tsv = "=name\t+sum\t-x\t@tag\n x\t=A\t@B\t=1+2\n\x01=ctrl\t=a,b\tplain\n";

	function downloadBoth(): Promise<{ raw: string; safe: string }> {
		const results = { raw: "", safe: "" };
		return withTestServer(
			(_req, res) => {
				res.statusCode = 200;
				res.setHeader("Content-Type", "text/tab-separated-values; charset=utf-8");
				res.end(tsv);
			},
			async (url) => {
				const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), "dataiku-dataset-download-"));
				try {
					const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
					const safePath = path.join(tempDir, "safe.csv");
					await client.datasets.download("sample", { outputPath: safePath });
					results.safe = fs.readFileSync(safePath, "utf8");
					const rawPath = path.join(tempDir, "raw.csv");
					await client.datasets.download("sample", { outputPath: rawPath, rawData: true });
					results.raw = fs.readFileSync(rawPath, "utf8");
				} finally {
					fs.rmSync(tempDir, { recursive: true, force: true });
				}
			},
		).then(() => results);
	}

	it("neutralizes formula sigils in headers and cells by default", async () => {
		const { safe } = await downloadBoth();
		expect(safe).toBe("'=name,'+sum,'-x,'@tag\n x,'=A,'@B,'=1+2\n'\u0001=ctrl,\"'=a,b\",plain\n");
	});

	it("keeps exact bytes with rawData", async () => {
		const { raw } = await downloadBoth();
		expect(raw).toBe('=name,+sum,-x,@tag\n x,=A,@B,=1+2\n\u0001=ctrl,"=a,b",plain\n');
	});
});

describe("DatasetsResource.create", () => {
	it("uses a non-root project path for managed filesystem datasets", async () => {
		let createBody: Record<string, unknown> | undefined;

		await withTestServer(
			async (req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				if (req.method === "POST" && url.pathname === "/public/api/projects/TEST/datasets/") {
					createBody = JSON.parse(await readRequestBody(req)) as Record<string, unknown>;
					res.statusCode = 200;
					res.setHeader("Content-Type", "application/json");
					res.end(JSON.stringify({ name: "output_ds" }));
					return;
				}

				res.statusCode = 404;
				res.end("unexpected request");
			},
			async (url) => {
				const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
				await client.datasets.create({
					datasetName: "output_ds",
					connection: "s3_conn",
				});
			},
		);

		expect(createBody).toMatchObject({
			projectKey: "TEST",
			name: "output_ds",
			type: "Filesystem",
			params: {
				connection: "s3_conn",
				path: "/dataiku/TEST/output_ds",
			},
			managed: true,
		});
	});

	it("uses the DSS uploaded-files request shape", async () => {
		let createBody: Record<string, unknown> | undefined;

		await withTestServer(
			async (req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				if (req.method === "POST" && url.pathname === "/public/api/projects/TEST/datasets/") {
					createBody = JSON.parse(await readRequestBody(req)) as Record<string, unknown>;
					res.statusCode = 200;
					res.setHeader("Content-Type", "application/json");
					res.end(JSON.stringify({ name: "uploaded_input" }));
					return;
				}

				res.statusCode = 404;
				res.end("unexpected request");
			},
			async (url) => {
				const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
				await client.datasets.create({
					datasetName: "uploaded_input",
					connection: "Default (in DSS data dir.)",
					dsType: "UploadedFiles",
				});
			},
		);

		expect(createBody).toEqual({
			projectKey: "TEST",
			name: "uploaded_input",
			type: "UploadedFiles",
			params: { uploadConnection: "Default (in DSS data dir.)" },
		});
	});
	it("uses the server default when an uploaded-files connection is omitted", async () => {
		let createBody: Record<string, unknown> | undefined;

		await withTestServer(
			async (req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				if (req.method === "POST" && url.pathname === "/public/api/projects/TEST/datasets/") {
					createBody = JSON.parse(await readRequestBody(req)) as Record<string, unknown>;
					res.statusCode = 200;
					res.setHeader("Content-Type", "application/json");
					res.end(JSON.stringify({ name: "uploaded_input" }));
					return;
				}

				res.statusCode = 404;
				res.end("unexpected request");
			},
			async (url) => {
				const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
				await client.datasets.create({
					datasetName: "uploaded_input",
					dsType: "UploadedFiles",
				});
			},
		);

		expect(createBody).toEqual({
			projectKey: "TEST",
			name: "uploaded_input",
			type: "UploadedFiles",
			params: {},
		});
	});
	it("resolves managed storage when DSS has no default upload target", async () => {
		const createBodies: Record<string, unknown>[] = [];

		await withTestServer(
			async (req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				if (req.method === "POST" && url.pathname === "/public/api/projects/TEST/datasets/") {
					createBodies.push(JSON.parse(await readRequestBody(req)) as Record<string, unknown>);
					res.setHeader("Content-Type", "application/json");
					if (createBodies.length === 1) {
						res.statusCode = 500;
						res.end(
							JSON.stringify({
								message: "Cannot create dataset TEST.uploaded_input without a target connection",
							}),
						);
						return;
					}
					res.statusCode = 200;
					res.end(JSON.stringify({ name: "uploaded_input" }));
					return;
				}

				if (req.method === "GET" && url.pathname === "/public/api/admin/connections/") {
					res.setHeader("Content-Type", "application/json");
					res.end(
						JSON.stringify({
							archive: {
								allowWrite: true,
								allowManagedDatasets: false,
							},
							"dataiku-managed-storage": {
								allowWrite: true,
								allowManagedDatasets: true,
							},
						}),
					);
					return;
				}

				res.statusCode = 404;
				res.end("unexpected request");
			},
			async (url) => {
				const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
				await client.datasets.create({
					datasetName: "uploaded_input",
					dsType: "UploadedFiles",
				});
			},
		);

		expect(createBodies).toEqual([
			{
				projectKey: "TEST",
				name: "uploaded_input",
				type: "UploadedFiles",
				params: {},
			},
			{
				projectKey: "TEST",
				name: "uploaded_input",
				type: "UploadedFiles",
				params: { uploadConnection: "dataiku-managed-storage" },
			},
		]);
	});
});

describe("buildDatasetCloneSettings", () => {
	it("omits server-managed params while preserving cloneable storage fields", () => {
		const settings = buildDatasetCloneSettings(
			{
				name: "source_ds",
				type: "Filesystem",
				projectKey: "TEST",
				managed: true,
				params: {
					connection: "filesystem",
					path: "/dataiku/TEST/source_ds",
					table: "source_table",
					schema: "analytics",
					catalog: "prod",
					folderSmartId: "folder-id",
					metastoreTableName: "source_ds",
					mode: "table",
					internalX: "server-managed",
				} as Record<string, unknown>,
				formatType: "csv",
			},
			"target_ds",
			"TEST",
			{
				path: "/dataiku/TEST/target_ds",
				metastoreTableName: "target_ds",
			},
		);

		expect(settings.params).toEqual({
			connection: "filesystem",
			path: "/dataiku/TEST/target_ds",
			table: "source_table",
			schema: "analytics",
			catalog: "prod",
			folderSmartId: "folder-id",
			metastoreTableName: "target_ds",
			mode: "table",
		});
	});

	it("preserves UploadedFiles upload connections while cloning dataset params", () => {
		const settings = buildDatasetCloneSettings(
			{
				name: "source_uploads",
				type: "UploadedFiles",
				projectKey: "TEST",
				managed: false,
				params: {
					uploadConnection: "uploads-connection",
					internalX: "server-managed",
				} as Record<string, unknown>,
			},
			"target_uploads",
			"TEST",
			{},
		);

		expect(settings.params).toEqual({ uploadConnection: "uploads-connection" });
	});
});

describe("NotebooksResource.create", () => {
	it("posts new Jupyter notebooks to the encoded notebook path", async () => {
		const requests: string[] = [];
		let observedBody: JupyterNotebookContent | undefined;
		const notebookName = "analysis notebook";
		const notebookPath = `/public/api/projects/TEST/jupyter-notebooks/${encodeURIComponent(
			notebookName,
		)}`;
		const notebook: JupyterNotebookContent = {
			metadata: { kernelspec: { name: "python3" } },
			nbformat: 4,
			nbformat_minor: 5,
			cells: [
				{
					cell_type: "code",
					source: ["print('created')\n"],
					metadata: {},
					outputs: [],
					execution_count: null,
				},
			],
		};

		await withTestServer(
			async (req, res) => {
				requests.push(`${req.method} ${req.url}`);
				observedBody = JSON.parse(await readRequestBody(req)) as JupyterNotebookContent;
				res.statusCode = 204;
				res.end();
			},
			async (url) => {
				const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
				await expect(
					client.notebooks.createJupyter(notebookName, notebook),
				).resolves.toBeUndefined();
			},
		);

		expect(requests).toEqual([`POST ${notebookPath}`]);
		expect(observedBody).toEqual(notebook);
	});

	it("posts new SQL notebooks without an id and returns the server-allocated id", async () => {
		const requests: string[] = [];
		let observedBody: Record<string, unknown> | undefined;
		// Stale identity from a previously spread notebook record: the create
		// body must strip `id` (DSS rejects it) and override projectKey.
		const notebook: SqlNotebookContent & { id: string; projectKey: string } = {
			connection: "postgres",
			cells: [{ id: "cell-1", type: "QUERY", code: "select 1" }],
			id: "stale-id",
			projectKey: "OTHER",
		};

		await withTestServer(
			async (req, res) => {
				requests.push(`${req.method} ${req.url}`);
				observedBody = JSON.parse(await readRequestBody(req)) as Record<string, unknown>;
				res.setHeader("Content-Type", "application/json");
				res.statusCode = 200;
				res.end(JSON.stringify({ id: "gen-1", name: "sql/slash" }));
			},
			async (url) => {
				const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
				await expect(
					client.notebooks.createSql(notebook, undefined, { name: "sql/slash" }),
				).resolves.toEqual({ id: "gen-1" });
			},
		);

		expect(requests).toEqual(["POST /public/api/projects/TEST/sql-notebooks/"]);
		// DSS rejects a request-supplied `id`; the requested handle is only the name.
		expect(observedBody).toEqual({
			connection: "postgres",
			cells: [{ id: "cell-1", type: "QUERY", code: "select 1" }],
			name: "sql/slash",
			projectKey: "TEST",
		});
	});
});

describe("NotebooksResource.clearJupyterOutputs", () => {
	it("clears outputs with the official single DELETE of the outputs endpoint", async () => {
		const requests: string[] = [];
		const notebookName = "analysis notebook";
		const outputsPath =
			"/public/api/projects/TEST/jupyter-notebooks/" +
			`${encodeURIComponent(notebookName)}/outputs`;

		await withTestServer(
			async (req, res) => {
				requests.push(`${req.method} ${req.url}`);
				if (req.method === "DELETE" && req.url === outputsPath) {
					res.statusCode = 204;
					res.end();
					return;
				}
				res.statusCode = 500;
				res.end(`unexpected ${req.method} ${req.url}`);
			},
			async (url) => {
				const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
				await expect(client.notebooks.clearJupyterOutputs(notebookName)).resolves.toBeUndefined();
			},
		);

		// Atomic: exactly one request, no GET/PUT round trip.
		expect(requests).toEqual([`DELETE ${outputsPath}`]);
	});

	it("rejects the legacy GET-strip-PUT path: no notebook read or write occurs", async () => {
		const notebookName = "analysis notebook";
		const notebookPath = `/public/api/projects/TEST/jupyter-notebooks/${encodeURIComponent(
			notebookName,
		)}`;
		const outputsPath = `${notebookPath}/outputs`;
		const requests: string[] = [];

		await withTestServer(
			async (req, res) => {
				requests.push(`${req.method} ${req.url}`);
				if (req.method === "DELETE" && req.url === outputsPath) {
					res.statusCode = 204;
					res.end();
					return;
				}
				res.statusCode = 404;
				res.end(`unexpected ${req.method} ${req.url}`);
			},
			async (url) => {
				const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
				await client.notebooks.clearJupyterOutputs(notebookName);
			},
		);

		expect(requests.some((request) => request.startsWith(`GET ${notebookPath}`))).toBe(false);
		expect(requests.some((request) => request.startsWith(`PUT ${notebookPath}`))).toBe(false);
	});
});

describe("NotebooksResource.listJupyter active filter", () => {
	it("requests the official ?active=true filter when active is true", async () => {
		const requests: string[] = [];

		await withTestServer(
			async (req, res) => {
				requests.push(`${req.method} ${req.url}`);
				if (
					req.method === "GET" &&
					req.url === "/public/api/projects/TEST/jupyter-notebooks/?active=true"
				) {
					res.setHeader("Content-Type", "application/json");
					res.end(JSON.stringify([{ name: "running", projectKey: "TEST", language: "python" }]));
					return;
				}
				res.statusCode = 500;
				res.end(`unexpected ${req.method} ${req.url}`);
			},
			async (url) => {
				const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
				const list = await client.notebooks.listJupyter(undefined, { active: true });
				expect(list).toEqual([{ name: "running", projectKey: "TEST", language: "python" }]);
			},
		);

		expect(requests).toEqual(["GET /public/api/projects/TEST/jupyter-notebooks/?active=true"]);
	});

	it("passes ?active=false for the inactive filter and omits the query without a filter", async () => {
		const requests: string[] = [];

		await withTestServer(
			async (req, res) => {
				requests.push(`${req.method} ${req.url}`);
				if (
					req.method === "GET" &&
					req.url === "/public/api/projects/TEST/jupyter-notebooks/?active=false"
				) {
					res.setHeader("Content-Type", "application/json");
					res.end(JSON.stringify([]));
					return;
				}
				if (req.method === "GET" && req.url === "/public/api/projects/TEST/jupyter-notebooks/") {
					res.setHeader("Content-Type", "application/json");
					res.end(JSON.stringify([{ name: "any", projectKey: "TEST", language: "python" }]));
					return;
				}
				res.statusCode = 500;
				res.end(`unexpected ${req.method} ${req.url}`);
			},
			async (url) => {
				const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
				expect(await client.notebooks.listJupyter(undefined, { active: false })).toEqual([]);
				expect(await client.notebooks.listJupyter()).toEqual([
					{ name: "any", projectKey: "TEST", language: "python" },
				]);
			},
		);

		expect(requests).toEqual([
			"GET /public/api/projects/TEST/jupyter-notebooks/?active=false",
			"GET /public/api/projects/TEST/jupyter-notebooks/",
		]);
	});
});

describe("NotebooksResource.unloadJupyterAll", () => {
	it("unloads every session of every active notebook through per-session DELETEs", async () => {
		const requests: string[] = [];

		await withTestServer(
			async (req, res) => {
				requests.push(`${req.method} ${req.url}`);
				if (
					req.method === "GET" &&
					req.url === "/public/api/projects/TEST/jupyter-notebooks/?active=true"
				) {
					res.setHeader("Content-Type", "application/json");
					res.end(
						JSON.stringify([
							{ name: "busy", projectKey: "TEST", language: "python" },
							{ name: "idle", projectKey: "TEST", language: "python" },
						]),
					);
					return;
				}
				if (
					req.method === "GET" &&
					req.url === "/public/api/projects/TEST/jupyter-notebooks/busy/sessions"
				) {
					res.setHeader("Content-Type", "application/json");
					res.end(
						JSON.stringify([
							{ sessionId: "s1", notebookName: "busy" },
							{ sessionId: "s2", notebookName: "busy" },
						]),
					);
					return;
				}
				if (
					req.method === "GET" &&
					req.url === "/public/api/projects/TEST/jupyter-notebooks/idle/sessions"
				) {
					res.setHeader("Content-Type", "application/json");
					res.end(JSON.stringify([]));
					return;
				}
				if (
					req.method === "DELETE" &&
					req.url === "/public/api/projects/TEST/jupyter-notebooks/busy/sessions/s1"
				) {
					res.statusCode = 204;
					res.end();
					return;
				}
				if (
					req.method === "DELETE" &&
					req.url === "/public/api/projects/TEST/jupyter-notebooks/busy/sessions/s2"
				) {
					res.statusCode = 404;
					res.setHeader("Content-Type", "application/json");
					res.end(JSON.stringify({ message: "Session s2 not found" }));
					return;
				}
				res.statusCode = 500;
				res.end(`unexpected ${req.method} ${req.url}`);
			},
			async (url) => {
				const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
				// A session that vanished between listing and unloading counts as
				// already unloaded instead of failing the sweep.
				expect(await client.notebooks.unloadJupyterAll()).toEqual([
					{ name: "busy", unloadedSessionIds: ["s1"] },
					{ name: "idle", unloadedSessionIds: [] },
				]);
			},
		);

		expect(requests).toEqual([
			"GET /public/api/projects/TEST/jupyter-notebooks/?active=true",
			"GET /public/api/projects/TEST/jupyter-notebooks/busy/sessions",
			"DELETE /public/api/projects/TEST/jupyter-notebooks/busy/sessions/s1",
			"DELETE /public/api/projects/TEST/jupyter-notebooks/busy/sessions/s2",
			"GET /public/api/projects/TEST/jupyter-notebooks/idle/sessions",
		]);
	});
});

describe("NotebooksResource.saveOrCreateJupyter", () => {
	const notebookName = "analysis notebook";
	const notebookPath = `/public/api/projects/TEST/jupyter-notebooks/${encodeURIComponent(
		notebookName,
	)}`;
	const content: JupyterNotebookContent = {
		metadata: { kernelspec: { name: "python3" } },
		nbformat: 4,
		nbformat_minor: 5,
		cells: [
			{
				cell_type: "code",
				source: "print('saved')",
				metadata: {},
				outputs: [],
				execution_count: null,
			},
		],
	};

	function notebookServer(
		requests: string[],
		state: { stored?: JupyterNotebookContent },
	): (req: IncomingMessage, res: ServerResponse) => Promise<void> {
		return async (req, res) => {
			requests.push(`${req.method} ${req.url}`);
			if (req.method === "GET" && req.url === notebookPath) {
				if (state.stored === undefined) {
					res.statusCode = 404;
					res.setHeader("Content-Type", "application/json");
					res.end(JSON.stringify({ message: "Jupyter notebook not found" }));
					return;
				}
				res.setHeader("Content-Type", "application/json");
				res.end(JSON.stringify(state.stored));
				return;
			}
			if (req.method === "POST" && req.url === notebookPath) {
				state.stored = JSON.parse(await readRequestBody(req)) as JupyterNotebookContent;
				res.statusCode = 204;
				res.end();
				return;
			}
			if (req.method === "PUT" && req.url === notebookPath) {
				state.stored = JSON.parse(await readRequestBody(req)) as JupyterNotebookContent;
				res.statusCode = 204;
				res.end();
				return;
			}
			res.statusCode = 500;
			res.end(`unexpected ${req.method} ${req.url}`);
		};
	}

	it("creates a missing notebook, exposes created, and hashes the persisted content", async () => {
		const requests: string[] = [];
		const state: { stored?: JupyterNotebookContent } = {};

		await withTestServer(notebookServer(requests, state), async (url) => {
			const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
			const result = await client.notebooks.saveOrCreateJupyter(notebookName, content);
			expect(result.created).toBe(true);
			expect(result.hash).toMatch(/^[0-9a-f]{64}$/);
			expect(result.hash).toBe(stableHash(state.stored));
			// Fresh read decides create vs update; POST then a confirming read.
			expect(requests).toEqual([
				`GET ${notebookPath}`,
				`POST ${notebookPath}`,
				`GET ${notebookPath}`,
			]);
			expect(state.stored).toEqual(content);
		});
	});

	it("updates an existing notebook and reports created=false with a stable hash", async () => {
		const requests: string[] = [];
		const state: { stored?: JupyterNotebookContent } = { stored: content };

		await withTestServer(notebookServer(requests, state), async (url) => {
			const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
			const first = await client.notebooks.saveOrCreateJupyter(notebookName, content);
			const second = await client.notebooks.saveOrCreateJupyter(notebookName, content);
			expect(first.created).toBe(false);
			expect(second.created).toBe(false);
			// Deterministic: identical persisted content yields the same hash.
			expect(first.hash).toBe(second.hash);
		});
	});

	it("aborts with a stale-read error when --expect-hash does not match the stored content", async () => {
		const requests: string[] = [];
		const state: { stored?: JupyterNotebookContent } = { stored: content };

		await withTestServer(notebookServer(requests, state), async (url) => {
			const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
			await expect(
				client.notebooks.saveOrCreateJupyter(notebookName, content, undefined, {
					expectHash: "0".repeat(64),
				}),
			).rejects.toThrow(/changed since it was read/);
			// Only the fresh read happened: no PUT, no create.
			expect(requests).toEqual([`GET ${notebookPath}`]);
		});
	});

	it("verifies the stored hash before saving when --expect-hash matches", async () => {
		const requests: string[] = [];
		const state: { stored?: JupyterNotebookContent } = { stored: content };

		await withTestServer(notebookServer(requests, state), async (url) => {
			const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
			const result = await client.notebooks.saveOrCreateJupyter(notebookName, content, undefined, {
				expectHash: stableHash(state.stored),
			});
			expect(result.created).toBe(false);
			expect(requests).toEqual([
				`GET ${notebookPath}`,
				`PUT ${notebookPath}`,
				`GET ${notebookPath}`,
			]);
		});
	});

	it("rejects a malformed --expect-hash before any request", async () => {
		const requests: string[] = [];
		const state: { stored?: JupyterNotebookContent } = {};

		await withTestServer(notebookServer(requests, state), async (url) => {
			const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
			await expect(
				client.notebooks.saveOrCreateJupyter(notebookName, content, undefined, {
					expectHash: "not-a-hash",
				}),
			).rejects.toThrow(/64-character SHA-256 hex digest/);
			expect(requests).toEqual([]);
		});
	});

	it("treats an expect-hash on a missing notebook as a stale read and never creates", async () => {
		const requests: string[] = [];
		const state: { stored?: JupyterNotebookContent } = {};

		await withTestServer(notebookServer(requests, state), async (url) => {
			const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
			await expect(
				client.notebooks.saveOrCreateJupyter(notebookName, content, undefined, {
					expectHash: "a".repeat(64),
				}),
			).rejects.toThrow(/changed since it was read/);
			expect(requests).toEqual([`GET ${notebookPath}`]);
			expect(state.stored).toBeUndefined();
		});
	});
});

describe("NotebooksResource.getJupyter cell source forms", () => {
	it("accepts valid nbformat cells whose source is a single string or an array", async () => {
		const requests: string[] = [];
		const notebookPath = "/public/api/projects/TEST/jupyter-notebooks/nb";
		const notebook = {
			metadata: {},
			nbformat: 4,
			nbformat_minor: 5,
			cells: [
				{ cell_type: "code", source: "print('string source')", metadata: {} },
				{ cell_type: "markdown", source: ["# Title\n"], metadata: {} },
			],
		};

		await withTestServer(
			async (req, res) => {
				requests.push(`${req.method} ${req.url}`);
				if (req.method === "GET" && req.url === notebookPath) {
					res.setHeader("Content-Type", "application/json");
					res.end(JSON.stringify(notebook));
					return;
				}
				res.statusCode = 500;
				res.end(`unexpected ${req.method} ${req.url}`);
			},
			async (url) => {
				const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST" });
				const parsed = await client.notebooks.getJupyter("nb");
				expect(parsed.cells[0]?.source).toBe("print('string source')");
				expect(parsed.cells[1]?.source).toEqual(["# Title\n"]);
			},
		);

		expect(requests).toEqual([`GET ${notebookPath}`]);
	});
});
