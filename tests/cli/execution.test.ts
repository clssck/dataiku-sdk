import { describe, expect, it } from "bun:test";
import { mkdtempSync } from "node:fs";
import type { IncomingMessage, ServerResponse } from "./_harness.js";
import {
	cliEnv,
	dss,
	dssFailure,
	dssWithInput,
	join,
	readBody,
	readFileExists,
	readFileSync,
	rmSync,
	sendJson,
	tmpdir,
	withCliServer,
	writeFileSync,
} from "./_harness.js";

function sqlPreviewServer(queryId: string, rows: number[][], finishMessage = "") {
	return (req: IncomingMessage, res: ServerResponse): void => {
		const url = new URL(req.url ?? "/", "http://localhost");
		if (req.method === "POST" && url.pathname === "/public/api/sql/queries/") {
			sendJson(res, { queryId, hasResults: true, schema: [{ name: "id", type: "bigint" }] });
			return;
		}
		if (req.method === "GET" && url.pathname === `/public/api/sql/queries/${queryId}/stream`) {
			res.statusCode = 200;
			res.setHeader("Content-Type", "application/json");
			res.end(JSON.stringify(rows));
			return;
		}
		if (
			req.method === "GET" &&
			url.pathname === `/public/api/sql/queries/${queryId}/finish-streaming`
		) {
			res.statusCode = 200;
			res.end(finishMessage);
			return;
		}
		res.statusCode = 404;
		res.end("not found");
	};
}

describe("CLI execution behavior", () => {
	it("prints { ok: true } for void commands", async () => {
		await withCliServer(
			async (req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				expect(req.method).toBe("DELETE");
				expect(url.pathname).toBe("/public/api/projects/TEST/datasets/sample");
				res.statusCode = 204;
				res.end();
			},
			async (url) => {
				const { stdout, stderr } = await dss(["dataset", "delete", "sample"], { env: cliEnv(url) });
				expect(JSON.parse(stdout)).toEqual({ deleted: "sample", resource: "dataset" });
				expect(stderr).toBe("");
			},
		);
	});

	it("prints string results as JSON strings", async () => {
		await withCliServer(
			(req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				expect(req.method).toBe("GET");
				expect(url.pathname).toBe("/public/api/projects/TEST/jobs/job-1/log/");
				res.statusCode = 200;
				res.setHeader("Content-Type", "text/plain");
				res.end("line 1\nline 2\n");
			},
			async (url) => {
				const { stdout, stderr } = await dss(["job", "log", "job-1"], { env: cliEnv(url) });
				expect(JSON.parse(stdout)).toBe("line 1\nline 2\n");
				expect(stderr).toBe("");
			},
		);
	});

	it("routes --log-id through the public activity log endpoint", async () => {
		await withCliServer(
			(req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				expect(req.method).toBe("GET");
				expect(url.pathname).toBe("/public/api/projects/TEST/jobs/job-1/log/");
				expect(url.searchParams.get("activity")).toBe("activity-1");
				expect(url.searchParams.has("logId")).toBe(false);
				res.statusCode = 200;
				res.setHeader("Content-Type", "text/plain");
				res.end("activity stdout\n");
			},
			async (url) => {
				const { stdout, stderr } = await dss(
					[
						"job",
						"log",
						"job-1",
						"--activity",
						"activity-1",
						"--log-id",
						"/python-recipe/python-output.log",
					],
					{ env: cliEnv(url) },
				);
				expect(JSON.parse(stdout)).toBe("activity stdout\n");
				expect(stderr).toBe("");
			},
		);
	});

	it("filters to error and traceback lines with --errors-only", async () => {
		await withCliServer(
			(req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				expect(url.pathname).toBe("/public/api/projects/TEST/jobs/job-1/log/");
				res.statusCode = 200;
				res.setHeader("Content-Type", "text/plain");
				res.end("starting build\nERROR: boom\nprocessing\nTraceback (most recent call last):\n");
			},
			async (url) => {
				const { stdout } = await dss(["job", "log", "job-1", "--errors-only"], {
					env: cliEnv(url),
				});
				expect(JSON.parse(stdout)).toBe("ERROR: boom\nTraceback (most recent call last):");
			},
		);
	});

	it("tails job log stdout to 100 lines with a log_truncated warning", async () => {
		const lines = Array.from({ length: 250 }, (_, i) => `line ${i + 1}`);
		await withCliServer(
			(_req, res) => {
				res.statusCode = 200;
				res.setHeader("Content-Type", "text/plain");
				res.end(`${lines.join("\n")}\n`);
			},
			async (url) => {
				const { stdout, stderr } = await dss(["job", "log", "job-1"], { env: cliEnv(url) });
				const shown = (JSON.parse(stdout) as string).split("\n").filter(Boolean);
				expect(shown).toHaveLength(100);
				expect(shown[0]).toBe("line 151");
				expect(shown[99]).toBe("line 250");
				const warning = JSON.parse(stderr) as { warnings: Array<Record<string, unknown>> };
				expect(warning.warnings).toContainEqual(
					expect.objectContaining({
						code: "log_truncated",
						shown: 100,
						total: 250,
					}),
				);

				const explicit = await dss(["job", "log", "job-1", "--max-lines", "5"], {
					env: cliEnv(url),
				});
				expect((JSON.parse(explicit.stdout) as string).split("\n").filter(Boolean)).toEqual(
					lines.slice(-5),
				);
				expect(explicit.stderr).toContain("log_truncated");

				const all = await dss(["job", "log", "job-1", "--max-lines", "0"], { env: cliEnv(url) });
				expect((JSON.parse(all.stdout) as string).split("\n").filter(Boolean)).toEqual(lines);
				expect(all.stderr).toBe("");
			},
		);
	});

	it("does not warn when the job log fits in 100 lines", async () => {
		const body = `${Array.from({ length: 100 }, (_, i) => `l${i}`).join("\n")}\n`;
		await withCliServer(
			(_req, res) => {
				res.statusCode = 200;
				res.setHeader("Content-Type", "text/plain");
				res.end(body);
			},
			async (url) => {
				const { stdout, stderr } = await dss(["job", "log", "job-1"], { env: cliEnv(url) });
				expect(JSON.parse(stdout)).toBe(body);
				expect(stderr).toBe("");
			},
		);
	});

	it("writes the log to --output and returns the path", async () => {
		const tmpFile = join(tmpdir(), `dss-cli-job-log-${Date.now()}.txt`);
		await withCliServer(
			(req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				expect(url.pathname).toBe("/public/api/projects/TEST/jobs/job-1/log/");
				res.statusCode = 200;
				res.setHeader("Content-Type", "text/plain");
				res.end("line 1\nline 2\n");
			},
			async (url) => {
				try {
					const { stdout } = await dss(["job", "log", "job-1", "--output", tmpFile], {
						env: cliEnv(url),
					});
					expect(JSON.parse(stdout)).toBe(tmpFile);
					expect(readFileSync(tmpFile, "utf-8")).toBe("line 1\nline 2\n");
				} finally {
					rmSync(tmpFile, { force: true });
				}
			},
		);
	});

	it("supports --data-file JSON input", async () => {
		let capturedBody: Record<string, unknown> | undefined;
		const tmpFile = join(tmpdir(), `dss-cli-data-file-${Date.now()}.json`);
		writeFileSync(tmpFile, `\ufeff${JSON.stringify({ nested: { added: "from-file" } })}`, "utf-8");
		try {
			await withCliServer(
				async (req, res) => {
					const url = new URL(req.url ?? "/", "http://localhost");
					if (
						req.method === "GET" &&
						url.pathname === "/public/api/projects/TEST/datasets/sample"
					) {
						sendJson(res, { nested: { preserved: true } });
						return;
					}
					if (
						req.method === "PUT" &&
						url.pathname === "/public/api/projects/TEST/datasets/sample"
					) {
						capturedBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
						sendJson(res, { updated: true });
						return;
					}
					res.statusCode = 404;
					res.end("not found");
				},
				async (url) => {
					const { stdout } = await dss(["dataset", "update", "sample", "--data-file", tmpFile], {
						env: cliEnv(url),
					});
					expect(JSON.parse(stdout)).toEqual({ updated: "sample", resource: "dataset" });
				},
			);
			const nested = capturedBody?.nested as Record<string, unknown> | undefined;
			expect(nested?.preserved).toBe(true);
			expect(nested?.added).toBe("from-file");
		} finally {
			rmSync(tmpFile, { force: true });
		}
	});

	it("normalizes scenario rawParams dry-run to canonical params", async () => {
		const step = { type: "build_flowitem", name: "Build FRG" };
		await withCliServer(
			(req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				if (
					req.method === "GET" &&
					url.pathname === "/public/api/projects/TEST/scenarios/BUILD_FRG/"
				) {
					sendJson(res, {
						id: "BUILD_FRG",
						type: "step_based",
						params: { steps: [] },
						rawParams: { params: { steps: [] } },
					});
					return;
				}
				res.statusCode = 404;
				res.end("not found");
			},
			async (url) => {
				const args = [
					"scenario",
					"update",
					"BUILD_FRG",
					"--data",
					JSON.stringify({ rawParams: { params: { steps: [step] } } }),
					"--dry-run",
				];
				const { stdout, stderr } = await dss(args, { env: cliEnv(url) });
				expect(stderr).toBe("");
				const result = JSON.parse(stdout) as Record<string, unknown>;
				expect(result.normalization).toEqual([
					{
						from: "rawParams.params",
						to: "params",
						action: "promoted",
						message: expect.stringContaining("editable scenario definition uses params"),
					},
				]);
				expect(result.normalizedData).toEqual({ params: { steps: [step] } });
				expect(result.changes).toEqual([
					{
						path: "params.steps",
						before: [],
						after: [step],
					},
				]);
				expect(result).not.toHaveProperty("current");
				expect(result).not.toHaveProperty("next");
				const nextOnly = await dss([...args, "--fields", "next"], { env: cliEnv(url) });
				expect(JSON.parse(nextOnly.stdout)).toHaveProperty("next.params.steps", [step]);
			},
		);
	});

	it("fails scenario update when refetch does not include requested fields", async () => {
		let capturedBody: Record<string, unknown> | undefined;
		await withCliServer(
			async (req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				if (
					req.method === "GET" &&
					url.pathname === "/public/api/projects/TEST/scenarios/BUILD_FRG/"
				) {
					sendJson(res, { id: "BUILD_FRG", type: "step_based", params: { steps: [] } });
					return;
				}
				if (
					req.method === "PUT" &&
					url.pathname === "/public/api/projects/TEST/scenarios/BUILD_FRG/"
				) {
					capturedBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					sendJson(res, { ok: true }, 204);
					return;
				}
				res.statusCode = 404;
				res.end("not found");
			},
			async (url) => {
				const failure = await dssFailure(
					[
						"scenario",
						"update",
						"BUILD_FRG",
						"--data",
						JSON.stringify({ params: { steps: [{ type: "build_flowitem" }] } }),
					],
					{ env: cliEnv(url) },
				);
				expect(failure.code).toBe(2);
				expect(failure.stderr).toBe("");
				expect(capturedBody).toHaveProperty("params.steps.0.type", "build_flowitem");
				const report = JSON.parse(failure.stdout) as Record<string, unknown>;
				expect(report).toMatchObject({
					code: "validation_failed",
					category: "dss",
					status: 400,
				});
				expect(report.error).toBe(
					"400 Bad Request: Scenario update did not persist requested fields after refetch: params.steps",
				);
				// Paths only: values can carry webhook URLs or credentials.
				expect(report.details).toMatchObject({
					mismatches: [{ path: "params.steps", differingPaths: ["params.steps.0"] }],
				});
				expect(failure.stdout).not.toContain("build_flowitem");
			},
		);
	});

	it("supports --stdin JSON input", async () => {
		let capturedBody: Record<string, unknown> | undefined;
		await withCliServer(
			async (req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				if (req.method === "GET" && url.pathname === "/public/api/projects/TEST/datasets/sample") {
					sendJson(res, { nested: { preserved: true } });
					return;
				}
				if (req.method === "PUT" && url.pathname === "/public/api/projects/TEST/datasets/sample") {
					capturedBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					sendJson(res, { updated: true });
					return;
				}
				res.statusCode = 404;
				res.end("not found");
			},
			async (url) => {
				const { stdout } = await dssWithInput(
					["dataset", "update", "sample", "--stdin"],
					JSON.stringify({ nested: { added: "from-stdin" } }),
					{ env: cliEnv(url) },
				);
				expect(JSON.parse(stdout)).toEqual({ updated: "sample", resource: "dataset" });
			},
		);
		const nested = capturedBody?.nested as Record<string, unknown> | undefined;
		expect(nested?.preserved).toBe(true);
		expect(nested?.added).toBe("from-stdin");
	});

	it("supports positional SQL input", async () => {
		let capturedBody: Record<string, unknown> | undefined;
		await withCliServer(
			async (req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				if (req.method === "POST" && url.pathname === "/public/api/sql/queries/") {
					capturedBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					sendJson(res, { queryId: "q-positional", hasResults: true, schema: [] });
					return;
				}
				if (
					req.method === "GET" &&
					url.pathname === "/public/api/sql/queries/q-positional/stream"
				) {
					res.statusCode = 200;
					res.setHeader("Content-Type", "application/json");
					res.end("[]");
					return;
				}
				if (
					req.method === "GET" &&
					url.pathname === "/public/api/sql/queries/q-positional/finish-streaming"
				) {
					res.statusCode = 200;
					res.end("");
					return;
				}
				res.statusCode = 404;
				res.end("not found");
			},
			async (url) => {
				const { stdout } = await dss(["sql", "query", "SELECT 1", "--connection", "CONN"], {
					env: cliEnv(url),
				});
				expect(JSON.parse(stdout)).toEqual({
					queryId: "q-positional",
					schema: [],
					columns: [],
					rows: [],
				});
			},
		);
		expect(capturedBody).toMatchObject({
			query: "SELECT 1",
			connection: "CONN",
			projectKey: "TEST",
		});
	});

	it("classifies unsupported dataset SQL fallback as usage validation", async () => {
		await withCliServer(
			async (req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				if (req.method === "POST" && url.pathname === "/public/api/sql/queries/") {
					res.statusCode = 400;
					res.statusMessage = "Bad Request";
					res.end("Connection is neither of SQL nor HDFS type");
					return;
				}
				if (req.method === "GET" && url.pathname === "/public/api/projects/TEST/datasets/orders") {
					sendJson(res, { name: "orders", params: {} });
					return;
				}
				res.statusCode = 404;
				res.end("unexpected request");
			},
			async (url) => {
				const failure = await dssFailure(["sql", "query", "SELECT 1", "--dataset", "TEST.orders"], {
					env: cliEnv(url),
				});
				expect(failure.code).toBe(1);
				expect(failure.stderr).toBe("");
				const report = JSON.parse(failure.stdout) as Record<string, unknown>;
				expect(report).toMatchObject({
					code: "validation_failed",
					category: "usage",
					exitCode: 1,
				});
				expect(report.error).toContain('Dataset "TEST.orders" uses a connection');
			},
		);
	});

	it("propagates dataset metadata not-found errors from SQL fallback", async () => {
		await withCliServer(
			async (req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				if (req.method === "POST" && url.pathname === "/public/api/sql/queries/") {
					res.statusCode = 400;
					res.statusMessage = "Bad Request";
					res.end("Connection is neither of SQL nor HDFS type");
					return;
				}
				res.statusCode = 404;
				res.statusMessage = "Not Found";
				res.end("dataset lookup failed");
			},
			async (url) => {
				const failure = await dssFailure(["sql", "query", "SELECT 1", "--dataset", "TEST.orders"], {
					env: cliEnv(url),
				});
				expect(failure.code).toBe(2);
				expect(failure.stderr).toBe("");
				const report = JSON.parse(failure.stdout) as Record<string, unknown>;
				expect(report).toMatchObject({
					code: "not_found",
					category: "dss",
					status: 404,
					exitCode: 2,
				});
				// The DSS message says what failed; the hint says what to check.
				expect(report.error).toBe("404 Not Found: dataset lookup failed");
			},
		);
	});

	it("propagates dataset metadata forbidden errors from SQL fallback", async () => {
		await withCliServer(
			async (req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				if (req.method === "POST" && url.pathname === "/public/api/sql/queries/") {
					res.statusCode = 400;
					res.statusMessage = "Bad Request";
					res.end("Connection is neither of SQL nor HDFS type");
					return;
				}
				res.statusCode = 403;
				res.statusMessage = "Forbidden";
				res.end("dataset access denied");
			},
			async (url) => {
				const failure = await dssFailure(["sql", "query", "SELECT 1", "--dataset", "TEST.orders"], {
					env: cliEnv(url),
				});
				expect(failure.code).toBe(2);
				expect(failure.stderr).toBe("");
				const report = JSON.parse(failure.stdout) as Record<string, unknown>;
				expect(report).toMatchObject({
					code: "permission_denied",
					category: "dss",
					status: 403,
					exitCode: 2,
				});
				expect(report.error).toBe("403 Forbidden: dataset access denied");
			},
		);
	});

	it("supports --sql-file input", async () => {
		let capturedBody: Record<string, unknown> | undefined;
		const tmpFile = join(tmpdir(), `dss-cli-sql-${Date.now()}.sql`);
		writeFileSync(tmpFile, 'SELECT * FROM "analytics".orders LIMIT 5', "utf-8");
		try {
			await withCliServer(
				async (req, res) => {
					const url = new URL(req.url ?? "/", "http://localhost");
					if (req.method === "POST" && url.pathname === "/public/api/sql/queries/") {
						capturedBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
						sendJson(res, { queryId: "q-file", hasResults: true, schema: [] });
						return;
					}
					if (req.method === "GET" && url.pathname === "/public/api/sql/queries/q-file/stream") {
						res.statusCode = 200;
						res.setHeader("Content-Type", "application/json");
						res.end("[]");
						return;
					}
					if (
						req.method === "GET" &&
						url.pathname === "/public/api/sql/queries/q-file/finish-streaming"
					) {
						res.statusCode = 200;
						res.end("");
						return;
					}
					res.statusCode = 404;
					res.end("not found");
				},
				async (url) => {
					const { stdout } = await dss(
						["sql", "query", "--sql-file", tmpFile, "--connection", "CONN"],
						{ env: cliEnv(url) },
					);
					expect(JSON.parse(stdout)).toEqual({
						queryId: "q-file",
						schema: [],
						columns: [],
						rows: [],
					});
				},
			);
			expect(capturedBody?.query).toBe('SELECT * FROM "analytics".orders LIMIT 5');
		} finally {
			rmSync(tmpFile, { force: true });
		}
	});

	it("strips a UTF-8 BOM from --sql-file input", async () => {
		let capturedBody: Record<string, unknown> | undefined;
		const tmpFile = join(tmpdir(), `dss-cli-sql-bom-${Date.now()}.sql`);
		writeFileSync(tmpFile, '\ufeffSELECT * FROM "prod-icmc-dg-ilab-db".workbook LIMIT 5', "utf-8");
		try {
			await withCliServer(
				async (req, res) => {
					const url = new URL(req.url ?? "/", "http://localhost");
					if (req.method === "POST" && url.pathname === "/public/api/sql/queries/") {
						capturedBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
						sendJson(res, { queryId: "q-file-bom", hasResults: true, schema: [] });
						return;
					}
					if (
						req.method === "GET" &&
						url.pathname === "/public/api/sql/queries/q-file-bom/stream"
					) {
						res.statusCode = 200;
						res.setHeader("Content-Type", "application/json");
						res.end("[]");
						return;
					}
					if (
						req.method === "GET" &&
						url.pathname === "/public/api/sql/queries/q-file-bom/finish-streaming"
					) {
						res.statusCode = 200;
						res.end("");
						return;
					}
					res.statusCode = 404;
					res.end("not found");
				},
				async (url) => {
					await dss(["sql", "query", "--sql-file", tmpFile, "--connection", "CONN"], {
						env: cliEnv(url),
					});
				},
			);
			expect(capturedBody?.query).toBe('SELECT * FROM "prod-icmc-dg-ilab-db".workbook LIMIT 5');
		} finally {
			rmSync(tmpFile, { force: true });
		}
	});

	it("writes SQL query results to --output", async () => {
		const outputPath = join(tmpdir(), `dss-cli-sql-output-${Date.now()}.json`);
		try {
			await withCliServer(
				async (req, res) => {
					const url = new URL(req.url ?? "/", "http://localhost");
					if (req.method === "POST" && url.pathname === "/public/api/sql/queries/") {
						sendJson(res, {
							queryId: "q-output",
							hasResults: true,
							schema: [{ name: "id", type: "bigint" }],
						});
						return;
					}
					if (req.method === "GET" && url.pathname === "/public/api/sql/queries/q-output/stream") {
						res.statusCode = 200;
						res.setHeader("Content-Type", "application/json");
						res.end("[[1],[2]]");
						return;
					}
					if (
						req.method === "GET" &&
						url.pathname === "/public/api/sql/queries/q-output/finish-streaming"
					) {
						res.statusCode = 200;
						res.end("");
						return;
					}
					res.statusCode = 404;
					res.end("not found");
				},
				async (url) => {
					const { stdout } = await dss(
						[
							"sql",
							"query",
							"SELECT id FROM orders",
							"--connection",
							"CONN",
							"--output",
							outputPath,
						],
						{ env: cliEnv(url) },
					);
					const result = JSON.parse(stdout) as {
						outputPath: string;
						rowCount: number;
						written: string;
					};
					expect(result).toMatchObject({
						outputPath,
						written: outputPath,
						rowCount: 2,
					});
					expect(JSON.parse(readFileSync(outputPath, "utf-8"))).toEqual({
						queryId: "q-output",
						schema: [{ name: "id", type: "bigint" }],
						columns: [{ name: "id", type: "bigint" }],
						rows: [[1], [2]],
					});
				},
			);
		} finally {
			rmSync(outputPath, { force: true });
		}
	});

	it("does not retry the SQL start POST without explicit opt-in", async () => {
		let startAttempts = 0;
		await withCliServer(
			(req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				if (req.method === "POST" && url.pathname === "/public/api/sql/queries/") {
					startAttempts++;
					sendJson(res, { message: "SQL service unavailable" }, 503);
					return;
				}
				res.statusCode = 404;
				res.end("not found");
			},
			async (url) => {
				const failure = await dssFailure(
					["sql", "query", "SELECT 1", "--connection", "CONN", "--retries", "2"],
					{ env: cliEnv(url) },
				);
				expect(failure.code).toBe(2);
				expect(failure.stderr).toBe("");
				expect(startAttempts).toBe(1);
				const report = JSON.parse(failure.stdout) as {
					code: string;
					retryable: boolean;
					hint: string;
					details?: { retry?: { enabled?: boolean; maxAttempts?: number } };
				};
				expect(report).toMatchObject({
					code: "ambiguous_outcome",
					retryable: false,
					status: 503,
					details: { dssMessage: "SQL service unavailable" },
				});
				expect(report.hint).toContain("verify whether the mutation took effect");
				expect(report.details?.retry).toMatchObject({ enabled: false, maxAttempts: 1 });
			},
		);
	});

	it("preserves the bounded DSS diagnostic on ambiguous mutation failures", async () => {
		let startAttempts = 0;
		await withCliServer(
			(req, res) => {
				if (req.method === "POST" && req.url === "/public/api/sql/queries/") {
					startAttempts++;
					sendJson(
						res,
						{
							errorType: "java.lang.IllegalStateException",
							message: "Streaming is not available on this instance",
						},
						500,
					);
					return;
				}
				res.statusCode = 404;
				res.end("not found");
			},
			async (url) => {
				const failure = await dssFailure(
					["sql", "query", "SELECT 1", "--connection", "CONN", "--retries", "2"],
					{ env: cliEnv(url) },
				);
				expect(failure.code).toBe(2);
				expect(failure.stderr).toBe("");
				expect(startAttempts).toBe(1);
				const report = JSON.parse(failure.stdout) as {
					code: string;
					error: string;
					retryable: boolean;
					details?: {
						idempotency?: string;
						dssMessage?: string;
						dssErrorType?: string;
						retry?: { enabled?: boolean; maxAttempts?: number };
					};
				};
				expect(report).toMatchObject({
					code: "ambiguous_outcome",
					retryable: false,
					error: "The POST request failed after dispatch; the mutation outcome is unknown.",
				});
				expect(report.details).toEqual({
					idempotency: "none",
					dssMessage: "Streaming is not available on this instance",
					dssErrorType: "java.lang.IllegalStateException",
					retry: expect.objectContaining({ enabled: false, maxAttempts: 1 }),
				});
				expect(failure.stdout).toContain("Streaming is not available on this instance");
			},
		);
	});

	it("redacts credentials echoed in a preserved DSS diagnostic message", async () => {
		await withCliServer(
			(req, res) => {
				if (req.method === "POST" && req.url === "/public/api/sql/queries/") {
					sendJson(
						res,
						{
							errorType: "java.lang.SecurityException",
							message:
								'Invalid API key "test-key" for https://user:hunter2@dss.example.com/public/api/',
						},
						500,
					);
					return;
				}
				res.statusCode = 404;
				res.end("not found");
			},
			async (url) => {
				const failure = await dssFailure(["sql", "query", "SELECT 1", "--connection", "CONN"], {
					env: cliEnv(url),
				});
				const report = JSON.parse(failure.stdout) as {
					code: string;
					details?: { dssMessage?: string };
				};
				expect(report).toMatchObject({ code: "ambiguous_outcome" });
				expect(report.details?.dssMessage).toContain("[redacted]");
				expect(failure.stdout).not.toContain("test-key");
				expect(failure.stdout).not.toContain("hunter2");
			},
		);
	});

	it("bounds the preserved DSS diagnostic text", async () => {
		await withCliServer(
			(req, res) => {
				if (req.method === "POST" && req.url === "/public/api/sql/queries/") {
					sendJson(
						res,
						{
							errorType: "java.lang.IllegalStateException",
							message: "S".repeat(400),
						},
						500,
					);
					return;
				}
				res.statusCode = 404;
				res.end("not found");
			},
			async (url) => {
				const failure = await dssFailure(["sql", "query", "SELECT 1", "--connection", "CONN"], {
					env: cliEnv(url),
				});
				const report = JSON.parse(failure.stdout) as { details?: { dssMessage?: string } };
				const dssMessage = report.details?.dssMessage ?? "";
				expect(dssMessage.length).toBe(301);
				expect(dssMessage.endsWith("…")).toBe(true);
			},
		);
	});

	it("does not replay database rejections despite explicit start retries", async () => {
		for (const detail of [
			"[SQLITE_ERROR] no such column: missing_column",
			"[SQLITE_ERROR] no such table: missing_table",
			'[SQLITE_ERROR] near "SELEC": syntax error',
			"org.sqlite.SQLiteException: [SQLITE_ERROR] SQL error or missing database (incomplete input)",
			"org.sqlite.SQLiteException: [SQLITE_ERROR] SQL error or missing database (no such function: foo)",
			'org.postgresql.util.PSQLException: ERROR: syntax error at or near "FROM"',
			'org.postgresql.util.PSQLException: ERROR: syntax error at or near "network"',
			'org.postgresql.util.PSQLException: ERROR: syntax error at or near "socket"',
		]) {
			let startAttempts = 0;
			await withCliServer(
				(req, res) => {
					if (req.method === "POST" && req.url === "/public/api/sql/queries/") {
						startAttempts++;
						sendJson(res, { message: detail }, 500);
						return;
					}
					res.statusCode = 404;
					res.end();
				},
				async (url) => {
					const failure = await dssFailure(
						[
							"sql",
							"query",
							"SELECT missing_column FROM missing_table",
							"--connection",
							"CONN",
							"--start-retries",
							"2",
						],
						{ env: cliEnv(url) },
					);
					expect(startAttempts).toBe(1);
					expect(failure.code).toBe(2);
					expect(JSON.parse(failure.stdout)).toMatchObject({
						code: "validation_failed",
						retryable: false,
						error: expect.stringContaining(detail),
					});
					expect(JSON.parse(failure.stdout).code).not.toBe("ambiguous_outcome");
				},
			);
		}
	});

	it("reports a database-rejected SQL start as a definite validation failure, not an ambiguous write", async () => {
		const message =
			"SQL compilation error: Schema 'DF_CMC_PROD.CMP_ULM' does not exist or not authorized.";
		let startAttempts = 0;
		await withCliServer(
			(req, res) => {
				if (req.method === "POST" && req.url === "/public/api/sql/queries/") {
					startAttempts++;
					sendJson(
						res,
						{
							errorType: "net.snowflake.client.jdbc.SnowflakeSQLException",
							message,
						},
						500,
					);
					return;
				}
				res.statusCode = 404;
				res.end();
			},
			async (url) => {
				const failure = await dssFailure(
					["sql", "query", "select * from DF_CMC_PROD.CMP_ULM.T", "--connection", "CONN"],
					{ env: cliEnv(url) },
				);
				expect(startAttempts).toBe(1);
				expect(failure.code).toBe(2);
				const report = JSON.parse(failure.stdout) as {
					code: string;
					error: string;
					retryable: boolean;
					hint: string;
					status: number;
					details?: { dssErrorType?: string };
				};
				expect(report.code).toBe("validation_failed");
				expect(report.retryable).toBe(false);
				expect(report.status).toBe(500);
				expect(report.error).toContain("DF_CMC_PROD.CMP_ULM");
				expect(report.error).toContain("not authorized");
				expect(report.hint).not.toContain("verify whether the mutation took effect");
				expect(report.details?.dssErrorType).toBe(
					"net.snowflake.client.jdbc.SnowflakeSQLException",
				);
			},
		);
	});

	it("reports a SQL permission error without SQL wording in the message as definite", async () => {
		await withCliServer(
			(req, res) => {
				if (req.method === "POST" && req.url === "/public/api/sql/queries/") {
					sendJson(
						res,
						{
							errorType: "org.postgresql.util.PSQLException",
							message: "ERROR: permission denied for schema cmp_ulm",
						},
						500,
					);
					return;
				}
				res.statusCode = 404;
				res.end();
			},
			async (url) => {
				const failure = await dssFailure(
					["sql", "query", "DELETE FROM cmp_ulm.t", "--connection", "CONN"],
					{ env: cliEnv(url) },
				);
				const report = JSON.parse(failure.stdout) as { code: string; error: string };
				expect(report.code).not.toBe("ambiguous_outcome");
				expect(report.error).toContain("permission denied for schema cmp_ulm");
			},
		);
	});

	it("keeps ambiguous_outcome when the SQL start connection drops after dispatch", async () => {
		let startAttempts = 0;
		await withCliServer(
			(req, res) => {
				if (req.method === "POST" && req.url === "/public/api/sql/queries/") {
					startAttempts++;
					req.socket.destroy();
					return;
				}
				res.statusCode = 404;
				res.end();
			},
			async (url) => {
				const failure = await dssFailure(
					["sql", "query", "DELETE FROM t", "--connection", "CONN"],
					{ env: cliEnv(url) },
				);
				expect(startAttempts).toBe(1);
				expect(JSON.parse(failure.stdout)).toMatchObject({
					code: "ambiguous_outcome",
					retryable: false,
				});
			},
		);
	});

	for (const [errorType, message] of [
		["java.sql.SQLRecoverableException", "Closed Connection"],
		["java.sql.SQLTimeoutException", "Query execution was interrupted"],
		["org.postgresql.util.PSQLException", "An I/O error occurred while sending to the backend."],
		["java.sql.SQLException", "No more data to read from socket"],
		["java.sql.SQLException", "Network is unreachable"],
		["org.postgresql.util.PSQLException", "java.net.SocketException: Connection reset"],
		[
			"net.snowflake.client.jdbc.SnowflakeSQLException",
			"JDBC driver encountered communication error.",
		],
	] as const) {
		it(`keeps ambiguous_outcome for a lost database connection (${errorType}: ${message})`, async () => {
			await withCliServer(
				(req, res) => {
					if (req.method === "POST" && req.url === "/public/api/sql/queries/") {
						sendJson(res, { errorType, message }, 500);
						return;
					}
					res.statusCode = 404;
					res.end();
				},
				async (url) => {
					const failure = await dssFailure(
						["sql", "query", "DELETE FROM t", "--connection", "CONN"],
						{ env: cliEnv(url) },
					);
					expect(JSON.parse(failure.stdout)).toMatchObject({ code: "ambiguous_outcome" });
				},
			);
		});
	}

	it("retries a SQL service outage and returns the successful query result", async () => {
		let startAttempts = 0;
		let startBody: Record<string, unknown> | undefined;
		await withCliServer(
			async (req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				if (req.method === "POST" && url.pathname === "/public/api/sql/queries/") {
					startAttempts++;
					startBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					if (startAttempts === 1) {
						sendJson(res, { message: "SQL service unavailable" }, 503);
						return;
					}
					sendJson(res, { queryId: "q-retried", hasResults: true, schema: [] });
					return;
				}
				if (req.method === "GET" && url.pathname === "/public/api/sql/queries/q-retried/stream") {
					sendJson(res, [[1]]);
					return;
				}
				if (
					req.method === "GET" &&
					url.pathname === "/public/api/sql/queries/q-retried/finish-streaming"
				) {
					res.statusCode = 200;
					res.end("");
					return;
				}
				res.statusCode = 404;
				res.end("not found");
			},
			async (url) => {
				const { stdout } = await dss(
					["sql", "query", "SELECT 1", "--connection", "CONN", "--start-retries", "2"],
					{ env: cliEnv(url) },
				);
				expect(JSON.parse(stdout)).toMatchObject({ queryId: "q-retried", rows: [[1]] });
				expect(startAttempts).toBe(2);
				expect(startBody).toEqual({
					query: "SELECT 1",
					connection: "CONN",
					projectKey: "TEST",
					type: "sql",
				});
			},
		);
	});

	it("keeps a persistent SQL service outage ambiguous after exactly two starts", async () => {
		const requests: string[] = [];
		const message = "SQL service unavailable";
		await withCliServer(
			(req, res) => {
				requests.push(`${req.method} ${req.url}`);
				sendJson(res, { message }, 503);
			},
			async (url) => {
				const failure = await dssFailure(
					["sql", "query", "SELECT 1", "--connection", "CONN", "--start-retries", "2"],
					{ env: cliEnv(url) },
				);
				expect(failure.code).toBe(2);
				expect(failure.stderr).toBe("");
				expect(JSON.parse(failure.stdout)).toMatchObject({
					code: "ambiguous_outcome",
					retryable: false,
					status: 503,
					details: { dssMessage: message, retry: { enabled: true, attempts: 2, maxAttempts: 2 } },
				});
			},
		);
		expect(requests).toEqual(["POST /public/api/sql/queries/", "POST /public/api/sql/queries/"]);
	});

	it("rejects invalid --start-retries before querying", async () => {
		const failure = await dssFailure(
			["sql", "query", "SELECT 1", "--connection", "CONN", "--start-retries", "0"],
			{ env: cliEnv("http://127.0.0.1:1") },
		);
		expect(failure.code).toBe(1);
		expect(failure.stderr).toBe("");
		expect(failure.stdout).toContain("--start-retries must be a positive integer");
	});

	it.each([
		[["--request-timeout", "-1"], "--request-timeout"],
		[["--request-timeout=0"], "--request-timeout"],
		[["--request-timeout=1.5"], "--request-timeout"],
		[["--request-timeout=2147483648"], "--request-timeout"],
		[["--retries=-1"], "--retries"],
		[["--retries=0.5"], "--retries"],
		[["--preview=9007199254740992"], "--preview"],
		[["--start-retries=9007199254740992"], "--start-retries"],
		[["--connection= "], "--connection"],
		[["--dataset= "], "--dataset"],
		[["--database= "], "--database"],
		[["--output="], "--output"],
		[["--output-file="], "--output-file"],
		[["--output=a.json", "--output-file=b.json"], "not both"],
	] as const)(
		"rejects invalid SQL invocation %j before planning or starting a query",
		async (flags, name) => {
			const requests: string[] = [];
			await withCliServer(
				(req, res) => {
					requests.push(`${req.method} ${req.url}`);
					res.end();
				},
				async (url) => {
					const opts = { env: cliEnv(url) };
					const args = ["sql", "query", "SELECT 1", "--connection", "sqlite_mem", ...flags];
					const run = await dssFailure(args, opts);
					const plan = await dssFailure([...args, "--plan"], opts);
					expect(run.code).toBe(1);
					expect(JSON.parse(run.stdout).error).toContain(name);
					expect(plan).toEqual(run);
					expect(requests).toEqual([]);
				},
			);
		},
	);

	it("validates SQL preview and start retry numbers the same way for planning and execution", async () => {
		const requests: string[] = [];
		let startBody: unknown;
		const previewServer = sqlPreviewServer("q-parity", [[1]]);
		await withCliServer(
			async (req, res) => {
				requests.push(`${req.method} ${req.url}`);
				if (req.method === "POST") startBody = JSON.parse(await readBody(req));
				previewServer(req, res);
			},
			async (url) => {
				const opts = { env: cliEnv(url) };
				const args = [
					"sql",
					"query",
					"SELECT 1",
					"--connection",
					"sqlite_mem",
					"--project-key",
					"TEST",
				];
				for (const [flags, message] of [
					[["--preview=-1"], "--preview must be a non-negative integer"],
					[["--preview=1.5"], "--preview must be a non-negative integer"],
					[["--start-retries", "0"], "--start-retries must be a positive integer"],
					[["--start-retries=1.5"], "--start-retries must be a positive integer"],
				] as const) {
					const run = await dssFailure([...args, ...flags], opts);
					const plan = await dssFailure([...args, ...flags, "--plan"], opts);
					expect(run.code).toBe(1);
					expect(JSON.parse(run.stdout).error).toContain(message);
					expect(plan).toEqual(run);
				}

				const valid = [
					...args,
					"--preview=0",
					"--start-retries=1",
					"--request-timeout=5000",
					"--retries=0",
				];
				const plan = await dss([...valid, "--plan"], opts);
				const { payload } = JSON.parse(plan.stdout);
				expect(payload).toEqual({
					query: "SELECT 1",
					connection: "sqlite_mem",
					projectKey: "TEST",
					type: "sql",
				});
				expect(requests).toEqual([]);
				const result = await dss(valid, opts);
				expect(JSON.parse(result.stdout)).toMatchObject({
					queryId: "q-parity",
					rowCount: 1,
					preview: [],
				});
				expect(startBody).toEqual(payload);
				expect(requests).toEqual([
					"POST /public/api/sql/queries/",
					"GET /public/api/sql/queries/q-parity/stream?format=json",
					"GET /public/api/sql/queries/q-parity/finish-streaming",
				]);
			},
		);
	});

	it("shows one clear DSS finish validation error and leaves output files untouched", async () => {
		const dir = mkdtempSync(join(tmpdir(), "dss-cli-sql-finish-"));
		const existing = join(dir, "existing.json");
		const missing = join(dir, "missing.json");
		try {
			writeFileSync(existing, "previous results\n");
			await withCliServer(
				sqlPreviewServer("q-overflow", [[1]], "integer overflow"),
				async (url) => {
					for (const output of [existing, missing]) {
						const failure = await dssFailure(
							["sql", "query", "SELECT 1", "--connection", "sqlite_mem", "--output", output],
							{ env: cliEnv(url) },
						);
						expect(failure.code).toBe(2);
						expect(JSON.parse(failure.stdout)).toMatchObject({
							status: 200,
							category: "dss",
							code: "validation_failed",
							exitCode: 2,
							retryable: false,
							error: "200 HTTP Error: SQL query failed in DSS (q-overflow): integer overflow",
							hint: expect.stringContaining("Fix the query or its inputs"),
						});
						expect(failure.stdout.match(/integer overflow/g)).toHaveLength(1);
					}
				},
			);
			expect(readFileSync(existing, "utf-8")).toBe("previous results\n");
			expect(readFileExists(missing)).toBe(false);
		} finally {
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it("includes a default 5-row preview in the --output summary", async () => {
		const outputPath = join(tmpdir(), `dss-cli-sql-preview-${Date.now()}.json`);
		const rows = [[1], [2], [3], [4], [5], [6], [7]];
		try {
			await withCliServer(sqlPreviewServer("q-preview", rows), async (url) => {
				const { stdout } = await dss(
					["sql", "query", "SELECT id FROM orders", "--connection", "CONN", "--output", outputPath],
					{ env: cliEnv(url) },
				);
				const result = JSON.parse(stdout) as { rowCount: number; preview: number[][] };
				expect(result.rowCount).toBe(7);
				expect(result.preview).toEqual([[1], [2], [3], [4], [5]]);
				// The file keeps every row; the preview is only the stdout summary.
				expect(
					(JSON.parse(readFileSync(outputPath, "utf-8")) as { rows: number[][] }).rows,
				).toEqual(rows);
			});
		} finally {
			rmSync(outputPath, { force: true });
		}
	});

	it("honors --preview N for the preview row count", async () => {
		const outputPath = join(tmpdir(), `dss-cli-sql-preview-n-${Date.now()}.json`);
		const rows = [[1], [2], [3], [4]];
		try {
			await withCliServer(sqlPreviewServer("q-preview-n", rows), async (url) => {
				const { stdout } = await dss(
					[
						"sql",
						"query",
						"SELECT id FROM orders",
						"--connection",
						"CONN",
						"--output",
						outputPath,
						"--preview",
						"2",
					],
					{ env: cliEnv(url) },
				);
				const result = JSON.parse(stdout) as { rowCount: number; preview: number[][] };
				expect(result.rowCount).toBe(4);
				expect(result.preview).toEqual([[1], [2]]);
			});
		} finally {
			rmSync(outputPath, { force: true });
		}
	});

	it("treats --preview 0 as an explicit empty preview", async () => {
		const outputPath = join(tmpdir(), `dss-cli-sql-preview-zero-${Date.now()}.json`);
		const rows = [[1], [2]];
		try {
			await withCliServer(sqlPreviewServer("q-preview-zero", rows), async (url) => {
				const { stdout } = await dss(
					[
						"sql",
						"query",
						"SELECT id FROM orders",
						"--connection",
						"CONN",
						"--output",
						outputPath,
						"--preview",
						"0",
					],
					{ env: cliEnv(url) },
				);
				const result = JSON.parse(stdout) as { rowCount: number; preview: number[][] };
				expect(result.rowCount).toBe(2);
				expect(result.preview).toEqual([]);
			});
		} finally {
			rmSync(outputPath, { force: true });
		}
	});

	it("bounds SQL stdout with --preview and emits truncation metadata", async () => {
		const rows = [[1], [2], [3], [4]];
		await withCliServer(sqlPreviewServer("q-stdout-preview", rows), async (url) => {
			const { stdout, stderr } = await dss(
				["sql", "query", "SELECT 1", "--connection", "CONN", "--preview", "2"],
				{ env: cliEnv(url) },
			);
			expect(JSON.parse(stdout)).toMatchObject({
				queryId: "q-stdout-preview",
				rowCount: 4,
				preview: [[1], [2]],
				truncated: true,
			});
			const warning = JSON.parse(stderr) as { warnings: Array<Record<string, unknown>> };
			expect(warning.warnings).toContainEqual(
				expect.objectContaining({
					code: "sql_preview_truncated",
					rowCount: 4,
					previewRows: 2,
				}),
			);
		});
	});

	it("rejects a non-integer --preview value before querying", async () => {
		const outputPath = join(tmpdir(), `dss-cli-sql-preview-bad-${Date.now()}.json`);
		const failure = await dssFailure(
			[
				"sql",
				"query",
				"SELECT 1",
				"--connection",
				"CONN",
				"--output",
				outputPath,
				"--preview",
				"abc",
			],
			{ env: cliEnv("http://127.0.0.1:1") },
		);
		expect(failure.code).toBe(1);
		expect(failure.stderr).toBe("");
		expect(failure.stdout).toContain("non-negative integer");
		// Validation runs before the query, so no output file is created.
		expect(readFileExists(outputPath)).toBe(false);
	});

	it("rejects a negative --preview value", async () => {
		const outputPath = join(tmpdir(), `dss-cli-sql-preview-neg-${Date.now()}.json`);
		const failure = await dssFailure(
			[
				"sql",
				"query",
				"SELECT 1",
				"--connection",
				"CONN",
				"--output",
				outputPath,
				"--preview",
				"-1",
			],
			{ env: cliEnv("http://127.0.0.1:1") },
		);
		expect(failure.code).toBe(1);
		expect(failure.stderr).toBe("");
		expect(failure.stdout).toContain("non-negative integer");
	});

	it("supports SQL from stdin without losing double quotes", async () => {
		let capturedBody: Record<string, unknown> | undefined;
		await withCliServer(
			async (req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				if (req.method === "POST" && url.pathname === "/public/api/sql/queries/") {
					capturedBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					sendJson(res, { queryId: "q-stdin", hasResults: true, schema: [] });
					return;
				}
				if (req.method === "GET" && url.pathname === "/public/api/sql/queries/q-stdin/stream") {
					res.statusCode = 200;
					res.setHeader("Content-Type", "application/json");
					res.end("[]");
					return;
				}
				if (
					req.method === "GET" &&
					url.pathname === "/public/api/sql/queries/q-stdin/finish-streaming"
				) {
					res.statusCode = 200;
					res.end("");
					return;
				}
				res.statusCode = 404;
				res.end("not found");
			},
			async (url) => {
				const { stdout } = await dssWithInput(
					["sql", "query", "--stdin", "--connection", "CONN"],
					'SELECT * FROM "prod-icmc-dg-ilab-db".workbook LIMIT 5',
					{ env: cliEnv(url) },
				);
				expect(JSON.parse(stdout)).toEqual({
					queryId: "q-stdin",
					schema: [],
					columns: [],
					rows: [],
				});
			},
		);
		expect(capturedBody?.query).toBe('SELECT * FROM "prod-icmc-dg-ilab-db".workbook LIMIT 5');
	});

	it("strips a UTF-8 BOM from stdin SQL input", async () => {
		let capturedBody: Record<string, unknown> | undefined;
		await withCliServer(
			async (req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				if (req.method === "POST" && url.pathname === "/public/api/sql/queries/") {
					capturedBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					sendJson(res, { queryId: "q-stdin-bom", hasResults: true, schema: [] });
					return;
				}
				if (req.method === "GET" && url.pathname === "/public/api/sql/queries/q-stdin-bom/stream") {
					res.statusCode = 200;
					res.setHeader("Content-Type", "application/json");
					res.end("[]");
					return;
				}
				if (
					req.method === "GET" &&
					url.pathname === "/public/api/sql/queries/q-stdin-bom/finish-streaming"
				) {
					res.statusCode = 200;
					res.end("");
					return;
				}
				res.statusCode = 404;
				res.end("not found");
			},
			async (url) => {
				await dssWithInput(
					["sql", "query", "--stdin", "--connection", "CONN"],
					'\ufeffSELECT * FROM "prod-icmc-dg-ilab-db".workbook LIMIT 5',
					{ env: cliEnv(url) },
				);
			},
		);
		expect(capturedBody?.query).toBe('SELECT * FROM "prod-icmc-dg-ilab-db".workbook LIMIT 5');
	});

	it("requires exactly one SQL execution target", async () => {
		const failure = await dssFailure(["sql", "query", "SELECT 1"], {
			env: cliEnv("http://127.0.0.1:1"),
		});
		expect(failure.code).toBe(1);
		expect(failure.stderr).toBe("");
		expect(failure.stdout).toContain("Pass exactly one of --connection or --dataset");
	});

	it("emits compact JSON by default and rejects the removed --json flag", async () => {
		await withCliServer(
			(req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				expect(req.method).toBe("GET");
				expect(url.pathname).toBe("/public/api/projects/");
				sendJson(res, [
					{ projectKey: "P1", name: "One" },
					{ projectKey: "P2", name: "Two" },
				]);
			},
			async (url) => {
				const implicitJson = await dss(["project", "list"], { env: cliEnv(url) });
				expect(JSON.parse(implicitJson.stdout)).toEqual([
					{ projectKey: "P1", name: "One" },
					{ projectKey: "P2", name: "Two" },
				]);
				expect(implicitJson.stdout).toBe(
					'[{"projectKey":"P1","name":"One"},{"projectKey":"P2","name":"Two"}]\n',
				);
				expect(implicitJson.stderr).toBe("");
			},
		);

		const failure = await dssFailure(["project", "list", "--json"], {
			env: cliEnv("http://127.0.0.1:1"),
		});
		expect(failure.code).toBe(1);
		expect(failure.stderr).toBe("");
		const report = JSON.parse(failure.stdout) as Record<string, unknown>;
		expect(report).toMatchObject({
			error: "Unknown flag: --json",
			code: "unknown_flag",
			category: "usage",
			exitCode: 1,
		});
	});

	it("projects only the requested top-level fields with --fields", async () => {
		await withCliServer(
			(req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				expect(url.pathname).toBe("/public/api/projects/");
				sendJson(res, [
					{ projectKey: "P1", name: "One", projectStatus: "Sandbox", tags: ["a"] },
					{ projectKey: "P2", name: "Two", projectStatus: "Production", tags: [] },
				]);
			},
			async (url) => {
				const projected = await dss(["project", "list", "--fields", "projectKey,name"], {
					env: cliEnv(url),
				});
				expect(JSON.parse(projected.stdout)).toEqual([
					{ projectKey: "P1", name: "One" },
					{ projectKey: "P2", name: "Two" },
				]);
			},
		);

		await withCliServer(
			(_req, res) => {
				sendJson(res, [{ projectKey: "P1", name: "One" }]);
			},
			async (url) => {
				const projected = await dss(["project", "list", "--fields", "name, missingField"], {
					env: cliEnv(url),
				});
				expect(JSON.parse(projected.stdout)).toEqual([{ name: "One", missingField: null }]);
			},
		);

		await withCliServer(
			(_req, res) => {
				sendJson(res, [{ name: "P1", formatParams: { separator: "\t", charset: "utf8" } }]);
			},
			async (url) => {
				const projected = await dss(
					["project", "list", "--fields", "name,formatParams.separator,formatParams.missing"],
					{ env: cliEnv(url) },
				);
				expect(JSON.parse(projected.stdout)).toEqual([
					{ name: "P1", "formatParams.separator": "\t", "formatParams.missing": null },
				]);
			},
		);
	});

	it("rejects removed output format flags", async () => {
		const longFailure = await dssFailure(["project", "list", "--format", "table"]);
		expect(longFailure.code).toBe(1);
		expect(longFailure.stderr).toBe("");
		expect(longFailure.stdout).toContain("Unknown flag: --format");

		const shortFailure = await dssFailure(["-f", "table"]);
		expect(shortFailure.code).toBe(1);
		expect(shortFailure.stderr).toBe("");
		expect(shortFailure.stdout).toContain("Unknown flag: -f");
	});

	it("doctor reports connectivity and default project access as JSON", async () => {
		await withCliServer(
			(req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				expect(req.method).toBe("GET");
				if (url.pathname === "/public/api/projects/") {
					sendJson(res, [{ projectKey: "TEST", name: "Test Project" }]);
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/") {
					sendJson(res, { projectKey: "TEST", name: "Test Project" });
					return;
				}
				res.statusCode = 404;
				res.end("unexpected request");
			},
			async (url) => {
				const { stdout, stderr } = await dss(["doctor", "--project-key", "TEST"], {
					env: cliEnv(url),
				});
				expect(stderr).toBe("");
				const result = JSON.parse(stdout) as {
					ok: boolean;
					checks: Array<{ name: string; ok: boolean }>;
					context: Record<string, unknown>;
					permissions?: unknown;
				};
				expect(result.ok).toBe(true);
				expect(result.context.hasUrl).toBe(true);
				expect(result.context.hasApiKey).toBe(true);
				expect(result.context.projectKey).toBe("TEST");
				expect(result.permissions).toBeUndefined();
				expect(result.checks.map((check) => [check.name, check.ok])).toEqual([
					["credentials_present", true],
					["connectivity", true],
					["default_project", true],
				]);
			},
		);
	});

	it("doctor capabilities report permissions, fixtures, and environment", async () => {
		await withCliServer(
			(req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				expect(req.method).toBe("GET");
				if (url.pathname === "/public/api/projects/") {
					sendJson(res, [{ projectKey: "TEST", name: "Test Project" }]);
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/") {
					sendJson(res, { projectKey: "TEST", name: "Test Project" });
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/variables/") {
					res.statusCode = 500;
					res.end("temporary variable probe failure");
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/datasets/") {
					sendJson(res, [{ name: "orders", type: "Filesystem" }]);
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/recipes/") {
					sendJson(res, [{ name: "prepare_orders", type: "python" }]);
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/scenarios/") {
					sendJson(res, [{ id: "daily_build", name: "Daily build" }]);
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/flow/zones") {
					sendJson(res, [{ id: "zone_a", name: "Zone A" }]);
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/managedfolders/") {
					sendJson(res, [{ id: "folder_a", name: "Folder A", type: "Filesystem" }]);
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/jobs/") {
					sendJson(res, []);
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/jupyter-notebooks/") {
					sendJson(res, [{ name: "analysis", projectKey: "TEST", language: "python" }]);
					return;
				}
				if (url.pathname === "/public/api/connections/get-names/") {
					sendJson(res, ["filesystem_managed"]);
					return;
				}
				res.statusCode = 404;
				res.end(`unexpected request ${url.pathname}`);
			},
			async (url) => {
				const { stdout, stderr } = await dss(
					["doctor", "--project-key", "TEST", "--capabilities"],
					{
						env: {
							...cliEnv(url),
							RUN_DATAIKU_INTEGRATION_MUTATING: "1",
							RUN_DATAIKU_INTEGRATION_VARIABLES: "true",
							RUN_DATAIKU_ADMIN_MUTATING: "1",
							RUN_DATAIKU_SQL_LIVE: "true",
						},
					},
				);
				expect(stderr).toBe("");
				const result = JSON.parse(stdout) as {
					ok: boolean;
					permissions: Record<string, string>;
					permissionDetails?: Record<string, unknown>;
					fixtures: Record<string, string | null>;
					environment: {
						projectKey?: string;
						integrationFlags: Record<string, boolean>;
					};
				};
				expect(result.ok).toBe(true);
				expect(result.permissions.canListProjects).toBe("yes");
				expect(result.permissions.canReadProject).toBe("yes");
				expect(result.permissions.canMutateProject).toBe("unknown");
				expect(result.permissionDetails?.canMutateProject).toBeDefined();
				expect(result.permissions.canCreateFolder).toBe("unknown");
				expect(result.permissionDetails?.canCreateFolder).toMatchObject({
					reason: "mutation capability was not verified because doctor capabilities are read-only",
					readAction: "folders.list",
					readStatus: "yes",
				});
				expect(result.permissions.canRunJobs).toBe("unknown");
				expect(result.permissions.canCreateScenario).toBe("unknown");
				expect(result.permissions.canSaveJupyter).toBe("unknown");
				expect(result.permissions.canMutateConnection).toBe("unknown");
				expect(result.fixtures).toEqual({
					defaultDataset: "orders",
					defaultRecipe: "prepare_orders",
					defaultScenario: "daily_build",
					defaultFlowZone: "zone_a",
					defaultManagedFolder: "folder_a",
					defaultJupyterNotebook: "analysis",
				});
				expect(result.environment.projectKey).toBe("TEST");
				expect(result.environment.integrationFlags.mutating).toBe(true);
				expect(result.environment.integrationFlags.variables).toBe(true);
				expect(result.environment.integrationFlags.adminMutating).toBe(true);
				expect(result.environment.integrationFlags.sqlLive).toBe(true);
				expect(result.environment.integrationFlags.bundles).toBe(false);
			},
		);
	});

	it("doctor capabilities fast mode omits fixture discovery", async () => {
		let datasetFixtureRequested = false;
		await withCliServer(
			(req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				expect(req.method).toBe("GET");
				if (url.pathname === "/public/api/projects/") {
					sendJson(res, [{ projectKey: "TEST", name: "Test Project" }]);
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/") {
					sendJson(res, { projectKey: "TEST", name: "Test Project" });
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/variables/") {
					sendJson(res, { standard: {}, local: {} });
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/managedfolders/") {
					sendJson(res, []);
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/jobs/") {
					sendJson(res, []);
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/scenarios/") {
					sendJson(res, []);
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/jupyter-notebooks/") {
					sendJson(res, []);
					return;
				}
				if (url.pathname === "/public/api/connections/get-names/") {
					sendJson(res, []);
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/datasets/") {
					datasetFixtureRequested = true;
				}
				res.statusCode = 404;
				res.end(`unexpected request ${url.pathname}`);
			},
			async (url) => {
				const { stdout, stderr } = await dss(
					["doctor", "--project-key", "TEST", "--capabilities", "--fast"],
					{
						env: cliEnv(url),
					},
				);
				expect(stderr).toBe("");
				const result = JSON.parse(stdout) as Record<string, unknown>;
				expect(result.permissions).toBeDefined();
				expect(result.fixtures).toBeUndefined();
				expect(datasetFixtureRequested).toBe(false);
			},
		);
	});

	it("doctor reports an intercepting proxy's page as unknown permissions, not denied ones", async () => {
		await withCliServer(
			(_req, res) => {
				// Every GET is answered by a proxy's browser-authentication page.
				res.statusCode = 403;
				res.setHeader("Content-Type", "text/html");
				res.end(
					"<!DOCTYPE html><html><head><title>Internet Security by Zscaler</title></head><body></body></html>",
				);
			},
			async (url) => {
				const failure = await dssFailure(
					["doctor", "--project-key", "TEST", "--capabilities", "--fast"],
					{ env: cliEnv(url) },
				);
				expect(failure.code).toBe(2);
				const result = JSON.parse(failure.stdout) as {
					ok: boolean;
					checks: Array<{ name: string; ok: boolean; details?: Record<string, unknown> }>;
					permissions: Record<string, string>;
				};
				expect(result.ok).toBe(false);
				const connectivity = result.checks.find((check) => check.name === "connectivity");
				expect(connectivity?.details?.category).toBe("unexpected_response");
				// The requests never reached DSS, so no permission was evaluated.
				for (const [permission, status] of Object.entries(result.permissions)) {
					expect(status, permission).toBe("unknown");
				}
			},
		);
	});

	it("fixtures discovers safe defaults and rejected candidates", async () => {
		await withCliServer(
			(req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				expect(req.method).toBe("GET");
				if (url.pathname === "/public/api/projects/TEST/datasets/") {
					sendJson(res, [
						{ name: "warehouse", type: "BigQuery" },
						{ name: "orders", type: "Filesystem" },
					]);
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/recipes/") {
					sendJson(res, [{ name: "prepare_orders", type: "python" }]);
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/scenarios/") {
					sendJson(res, [{ id: "daily_build", name: "Daily build" }]);
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/flow/zones") {
					sendJson(res, [{ id: "zone_a", name: "Zone A" }]);
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/managedfolders/") {
					sendJson(res, [
						{ id: "folder_remote", name: "Remote", type: "S3" },
						{ id: "folder_safe", name: "Safe", type: "Inline" },
					]);
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/jupyter-notebooks/") {
					sendJson(res, [
						{ name: "_system", projectKey: "TEST", language: "python" },
						{ name: "analysis", projectKey: "TEST", language: "python" },
					]);
					return;
				}
				res.statusCode = 404;
				res.end(`unexpected request ${url.pathname}`);
			},
			async (url) => {
				const { stdout, stderr } = await dss(["fixtures", "--project-key", "TEST"], {
					env: cliEnv(url),
				});
				expect(stderr).toBe("");
				const result = JSON.parse(stdout) as {
					projectKey: string;
					allowTypes: string[];
					fixtures: Record<string, string | null>;
					safeDataset: { name?: string; type?: string } | null;
					safeManagedFolder: { id?: string; type?: string } | null;
					safeJupyterNotebook: { name?: string } | null;
					unsafe: Record<string, Array<Record<string, unknown>>>;
				};
				expect(result.projectKey).toBe("TEST");
				expect(result.allowTypes).toEqual(["Filesystem", "Inline"]);
				expect(result.fixtures).toEqual({
					defaultDataset: "warehouse",
					defaultRecipe: "prepare_orders",
					defaultScenario: "daily_build",
					defaultFlowZone: "zone_a",
					defaultManagedFolder: "folder_remote",
					defaultJupyterNotebook: "_system",
				});
				expect(result.safeDataset).toMatchObject({ name: "orders", type: "Filesystem" });
				expect(result.safeManagedFolder).toMatchObject({ id: "folder_safe", type: "Inline" });
				expect(result.safeJupyterNotebook).toMatchObject({ name: "analysis" });
				expect(result.unsafe.datasets).toEqual([
					{
						name: "warehouse",
						type: "BigQuery",
						reason: "type=BigQuery",
					},
				]);
				expect(result.unsafe.managedFolders).toEqual([
					{
						id: "folder_remote",
						name: "Remote",
						type: "S3",
						reason: "type=S3",
					},
				]);
				expect(result.unsafe.jupyterNotebooks).toEqual([
					{
						name: "_system",
						reason: "name starts with _",
					},
				]);
			},
		);
	});

	it("fixtures honors the allow-types filter", async () => {
		await withCliServer(
			(req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				expect(req.method).toBe("GET");
				if (url.pathname === "/public/api/projects/TEST/datasets/") {
					sendJson(res, [{ name: "warehouse", type: "BigQuery" }]);
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/recipes/") {
					sendJson(res, []);
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/scenarios/") {
					sendJson(res, []);
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/flow/zones") {
					sendJson(res, []);
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/managedfolders/") {
					sendJson(res, [{ id: "folder_safe", name: "Safe", type: "Filesystem" }]);
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/jupyter-notebooks/") {
					sendJson(res, [{ name: "analysis", projectKey: "TEST", language: "python" }]);
					return;
				}
				res.statusCode = 404;
				res.end(`unexpected request ${url.pathname}`);
			},
			async (url) => {
				const result = JSON.parse(
					(
						await dss(["fixtures", "--project-key", "TEST", "--allow-types", "BigQuery"], {
							env: cliEnv(url),
						})
					).stdout,
				) as {
					allowTypes: string[];
					safeDataset: { name?: string } | null;
					safeManagedFolder: { id?: string } | null;
					unsafe: { managedFolders?: Array<Record<string, unknown>> };
				};
				expect(result.allowTypes).toEqual(["BigQuery"]);
				expect(result.safeDataset).toMatchObject({ name: "warehouse" });
				expect(result.safeManagedFolder).toBeNull();
				expect(result.unsafe.managedFolders).toEqual([
					{ id: "folder_safe", name: "Safe", type: "Filesystem", reason: "type=Filesystem" },
				]);
			},
		);
	});

	it("fixtures returns null when no safe candidate exists", async () => {
		await withCliServer(
			(req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				expect(req.method).toBe("GET");
				if (url.pathname === "/public/api/projects/TEST/datasets/") {
					sendJson(res, [{ name: "warehouse", type: "BigQuery" }]);
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/recipes/") {
					sendJson(res, []);
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/scenarios/") {
					sendJson(res, []);
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/flow/zones") {
					sendJson(res, []);
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/managedfolders/") {
					sendJson(res, [{ id: "folder_remote", name: "Remote", type: "S3" }]);
					return;
				}
				if (url.pathname === "/public/api/projects/TEST/jupyter-notebooks/") {
					sendJson(res, [{ name: "_system", projectKey: "TEST", language: "python" }]);
					return;
				}
				res.statusCode = 404;
				res.end(`unexpected request ${url.pathname}`);
			},
			async (url) => {
				const result = JSON.parse(
					(await dss(["fixtures", "--project-key", "TEST"], { env: cliEnv(url) })).stdout,
				) as {
					safeDataset: unknown;
					safeManagedFolder: unknown;
					safeJupyterNotebook: unknown;
				};
				expect(result.safeDataset).toBeNull();
				expect(result.safeManagedFolder).toBeNull();
				expect(result.safeJupyterNotebook).toBeNull();
			},
		);
	});

	it("doctor returns JSON and nonzero exit for missing credentials", async () => {
		const failure = await dssFailure(["doctor"], {
			env: {
				PATH: process.env.PATH,
				HOME: process.env.HOME,
				DATAIKU_URL: " ",
				DATAIKU_API_KEY: " ",
			},
		});
		expect(failure.code).toBe(2);
		expect(failure.stderr).toBe("");
		const result = JSON.parse(failure.stdout) as {
			ok: boolean;
			checks: Array<{ name: string; ok: boolean }>;
			context: Record<string, unknown>;
		};
		expect(result.ok).toBe(false);
		expect(result.context.hasUrl).toBe(false);
		expect(result.context.hasApiKey).toBe(false);
		expect(result.checks).toEqual([
			expect.objectContaining({ name: "credentials_present", ok: false }),
		]);
	});

	it("uses distinct exit codes for API and transient errors", async () => {
		await withCliServer(
			(req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				if (req.method === "GET" && url.pathname === "/public/api/projects/TEST/datasets/missing") {
					res.statusCode = 404;
					res.end("dataset not found");
					return;
				}
				if (
					req.method === "DELETE" &&
					url.pathname === "/public/api/projects/TEST/datasets/transient"
				) {
					res.statusCode = 503;
					res.end("service unavailable");
					return;
				}
				res.statusCode = 404;
				res.end("not found");
			},
			async (url) => {
				const apiError = await dssFailure(["dataset", "get", "missing"], { env: cliEnv(url) });
				expect(apiError.code).toBe(2);
				expect(apiError.stderr).toBe("");
				expect(apiError.stdout).toContain('"code":"not_found"');

				const transientError = await dssFailure(["dataset", "delete", "transient"], {
					env: cliEnv(url),
				});
				expect(transientError.code).toBe(3);
				expect(transientError.stderr).toBe("");
				expect(transientError.stdout).toContain('"code":"transient"');
			},
		);
	});

	it("explains unavailable Business Apps API root 404s", async () => {
		await withCliServer(
			(req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				expect(req.method).toBe("GET");
				expect(url.pathname).toBe("/public/api/business-apps/");
				res.statusCode = 404;
				res.statusMessage = "Not Found";
				res.end("Not Found: /dip/publicapi/business-apps/");
			},
			async (url) => {
				const failure = await dssFailure(["business-app", "list"], { env: cliEnv(url) });
				expect(failure.code).toBe(2);
				expect(failure.stderr).toBe("");
				const report = JSON.parse(failure.stdout) as Record<string, unknown>;
				expect(report.code).toBe("not_found");
				const hint = String(report.hint);
				expect(hint).toContain("Business Apps API is not available");
				expect(hint).toContain("classic app commands");
				expect(hint).not.toContain("projectKey and object identifiers");
				expect(report.error).toBe("404 Not Found: Not Found: /dip/publicapi/business-apps/");
			},
		);
	});

	it("emits HTTP request JSONL traces with --verbose", async () => {
		await withCliServer(
			(req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				expect(req.method).toBe("GET");
				expect(url.pathname).toBe("/public/api/projects/");
				sendJson(res, []);
			},
			async (url) => {
				const { stderr } = await dss(["project", "list", "--verbose"], { env: cliEnv(url) });
				const events = stderr
					.trim()
					.split("\n")
					.map((line) => JSON.parse(line) as Record<string, unknown>);
				expect(events).toContainEqual(expect.objectContaining({ type: "trace", phase: "request" }));
				expect(events).toContainEqual(
					expect.objectContaining({ type: "trace", phase: "response", status: 200 }),
				);
			},
		);
	});
});
