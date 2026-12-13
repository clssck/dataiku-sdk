import { describe, expect, it, } from "bun:test";
import type { IncomingMessage, ServerResponse, } from "./_harness.js";
import {
	cliEnv,
	dssFailure,
	dssWithInput,
	execProcessLogLine,
	join,
	readBody,
	rmSync,
	sendJson,
	shortProcessLogLine,
	tmpdir,
	withCliServer,
	writeFileSync,
} from "./_harness.js";

describe("code run command", () => {
	// Markers must match buildCodeRunScript in src/resources/scenarios.ts.
	const OUT_START = "<<<DSS_CODE_RUN_OUTPUT_b7e3a1>>>";
	const OUT_END = "<<<DSS_CODE_RUN_OUTPUT_END_b7e3a1>>>";

	type CodeRunCapture = {
		created: boolean;
		deleted: boolean;
		requests?: string[];
		createBody?: Record<string, unknown>;
		script?: string;
	};

	function processLog(outputLines: string[],): string {
		return [
			"[2026/06/01-11:30:11.894] [Exec-1] [INFO] [dip.scenario.custompython]  - start scenario",
			execProcessLogLine(OUT_START,),
			...outputLines.map(execProcessLogLine,),
			execProcessLogLine(OUT_END,),
			"[2026/06/01-11:30:12.000] [wrapper-stderr-3] [INFO] [dku.utils]  - done",
		].join("\n",);
	}

	function codeRunServer(
		opts: {
			outcome: string;
			log: string;
			neverFinish?: boolean;
			cancelled?: boolean;
			failPoll?: boolean;
			refuseCreate?: boolean;
			failUpload?: boolean;
			runError?: { status: number; body: unknown; };
			failDelete?: boolean;
		},
		capture: CodeRunCapture,
	) {
		return async (req: IncomingMessage, res: ServerResponse,): Promise<void> => {
			const url = new URL(req.url ?? "/", "http://localhost",);
			const p = url.pathname;
			capture.requests?.push(`${req.method} ${p}`,);
			if (req.method === "POST" && p === "/public/api/projects/TEST/scenarios/") {
				capture.created = true;
				capture.createBody = JSON.parse(await readBody(req,),) as Record<string, unknown>;
				if (opts.refuseCreate) {
					sendJson(res, { message: "scenario exists", }, 409,);
					return;
				}
				sendJson(res, { id: "scn", },);
				return;
			}
			if (req.method === "PUT" && p.endsWith("/payload",)) {
				capture.script = (JSON.parse(await readBody(req,),) as { script?: string; }).script;
				if (opts.failUpload) {
					sendJson(res, { message: "upload gateway error", }, 502,);
					return;
				}
				sendJson(res, {},);
				return;
			}
			if (req.method === "POST" && p.endsWith("/run/",)) {
				if (opts.runError) {
					sendJson(res, opts.runError.body, opts.runError.status,);
					return;
				}
				sendJson(res, { trigger: { id: "manual", }, runId: "trig-1", cancelled: opts.cancelled, },);
				return;
			}
			if (req.method === "GET" && p.endsWith("/get-run-for-trigger",)) {
				if (opts.failPoll) {
					sendJson(res, { message: "status unavailable", }, 403,);
					return;
				}
				const scenarioRun = opts.neverFinish
					? { runId: "run-1", }
					: { runId: "run-1", result: { outcome: opts.outcome, }, };
				sendJson(res, { scenarioRun, },);
				return;
			}
			if (req.method === "GET" && p.endsWith("/log",)) {
				res.statusCode = 200;
				res.setHeader("Content-Type", "text/plain",);
				res.end(opts.log,);
				return;
			}
			if (req.method === "DELETE" && /\/scenarios\/[^/]+$/.test(p,)) {
				capture.deleted = true;
				if (opts.failDelete) {
					res.statusCode = 500;
					res.end(`{"message":"delete boom"}`,);
					return;
				}
				res.statusCode = 204;
				res.end();
				return;
			}
			res.statusCode = 404;
			res.end(`unexpected ${req.method} ${p}`,);
		};
	}

	it("returns the script's clean output without DSS noise and deletes the scenario", async () => {
		const capture: CodeRunCapture = { created: false, deleted: false, };
		const log = processLog(["line one", "MARKER_OUT",],);
		await withCliServer(codeRunServer({ outcome: "SUCCESS", log, }, capture,), async (url,) => {
			const { stdout, } = await dssWithInput(["code", "run", "--stdin",], "print('hi')\n", {
				env: cliEnv(url,),
			},);
			const r = JSON.parse(stdout,) as {
				outcome: string;
				success: boolean;
				runId: string;
				output: string;
				log?: string;
			};
			expect(r.outcome,).toBe("SUCCESS",);
			expect(r.success,).toBe(true,);
			expect(r.runId,).toBe("run-1",);
			expect(r,).toMatchObject({
				scenarioId: capture.createBody?.id,
				triggerRunId: "trig-1",
				cleanup: { status: "deleted", },
			},);
			expect(r.output,).toBe("line one\nMARKER_OUT",);
			expect(r.output,).not.toContain("[process]",);
			expect(r.log,).toBeUndefined();
		},);
		expect(capture.created,).toBe(true,);
		expect(capture.script,).toContain("base64",);
		expect(capture.deleted,).toBe(true,);
	});

	it("includes the full DSS log with --full-log", async () => {
		const capture: CodeRunCapture = { created: false, deleted: false, };
		await withCliServer(
			codeRunServer({ outcome: "SUCCESS", log: processLog(["only line",],), }, capture,),
			async (url,) => {
				const { stdout, } = await dssWithInput(
					["code", "run", "--stdin", "--full-log",],
					"print(1)\n",
					{ env: cliEnv(url,), },
				);
				const r = JSON.parse(stdout,) as { output: string; log?: string; };
				expect(r.output,).toBe("only line",);
				expect(r.log,).toContain("dip.scenario.custompython",);
			},
		);
	});

	it("caps code-run log retrieval with --max-log-bytes", async () => {
		const capture: CodeRunCapture = { created: false, deleted: false, };
		const log = processLog(["first", "second", "third",],);
		await withCliServer(
			codeRunServer({ outcome: "SUCCESS", log, }, capture,),
			async (url,) => {
				const { stdout, stderr, } = await dssWithInput(
					["code", "run", "--stdin", "--full-log", "--max-log-bytes", "64",],
					"print(1)\n",
					{ env: cliEnv(url,), },
				);
				const r = JSON.parse(stdout,) as { log: string; logTruncated: boolean; maxLogBytes: number; };
				expect(Buffer.byteLength(r.log, "utf-8",),).toBeLessThanOrEqual(64,);
				expect(r.logTruncated,).toBe(true,);
				expect(r.maxLogBytes,).toBe(64,);
				expect(r,).toMatchObject({ output: "", outputTruncated: true, },);
				expect(JSON.parse(stderr,).warnings,).toMatchObject([{
					code: "code_run_output_truncated",
					maxLogBytes: 64,
				},],);
			},
		);
	});

	it("falls back to the raw log when output markers are absent", async () => {
		const capture: CodeRunCapture = { created: false, deleted: false, };
		await withCliServer(
			codeRunServer({ outcome: "SUCCESS", log: "no markers here\n", }, capture,),
			async (url,) => {
				const { stdout, } = await dssWithInput(["code", "run", "--stdin",], "print(1)\n", {
					env: cliEnv(url,),
				},);
				const r = JSON.parse(stdout,) as { output: string; log?: string; };
				expect(r.output,).toBe("",);
				expect(r.log,).toContain("no markers here",);
			},
		);
	});

	it("exits 4 with the captured traceback when the script run fails", async () => {
		const capture: CodeRunCapture = { created: false, deleted: false, };
		const scriptPath = join(tmpdir(), `dss-coderun-fail-${Date.now()}.py`,);
		writeFileSync(scriptPath, "raise ValueError('boom')\n",);
		const log = processLog(["Traceback (most recent call last):", "ValueError: boom",],);
		try {
			await withCliServer(codeRunServer({ outcome: "FAILED", log, }, capture,), async (url,) => {
				const failure = await dssFailure(["code", "run", "--file", scriptPath,], {
					env: cliEnv(url,),
				},);
				expect(failure.code,).toBe(4,);
				expect(failure.stderr,).toBe("",);
				expect(failure.stdout,).toContain("long_running_failure",);
				expect(failure.stdout,).toContain("ValueError: boom",);
			},);
		} finally {
			rmSync(scriptPath, { force: true, },);
		}
		expect(capture.deleted,).toBe(true,);
	});

	it("bounds failed --full-log result details", async () => {
		const capture: CodeRunCapture = { created: false, deleted: false, };
		const scriptPath = join(tmpdir(), `dss-coderun-large-fail-${Date.now()}.py`,);
		const hugeLine = "X".repeat(100_000,);
		writeFileSync(scriptPath, "raise RuntimeError('large')\n",);
		try {
			await withCliServer(
				codeRunServer({ outcome: "FAILED", log: processLog([hugeLine,],), }, capture,),
				async (url,) => {
					const failure = await dssFailure([
						"code",
						"run",
						"--file",
						scriptPath,
						"--full-log",
						"--max-log-bytes",
						"200000",
					], { env: cliEnv(url,), },);
					expect(failure.code,).toBe(4,);
					const report = JSON.parse(failure.stdout,) as {
						details: {
							resultTruncated: boolean;
							resultBytes: number;
							resultPreview: string;
						};
					};
					expect(typeof report.details.resultBytes,).toBe("number",);
					expect(report.details,).toMatchObject({
						resultTruncated: true,
						result: {
							scenarioId: capture.createBody?.id,
							triggerRunId: "trig-1",
							runId: "run-1",
							cleanup: { status: "deleted", },
						},
						resultPreview: expect.any(String,),
					},);
					expect(Buffer.byteLength(failure.stdout, "utf8",),).toBeLessThan(70_000,);
					expect(failure.stdout,).not.toContain(hugeLine,);
				},
			);
		} finally {
			rmSync(scriptPath, { force: true, },);
		}
		expect(capture.deleted,).toBe(true,);
	});

	it("maps --env to an explicit code-env selection", async () => {
		const capture: CodeRunCapture = { created: false, deleted: false, };
		await withCliServer(
			codeRunServer({ outcome: "SUCCESS", log: processLog(["x",],), }, capture,),
			async (url,) => {
				await dssWithInput(["code", "run", "--stdin", "--env", "py39_pandas",], "print(1)\n", {
					env: cliEnv(url,),
				},);
			},
		);
		const params = (capture.createBody?.params ?? {}) as {
			envSelection?: { envMode?: string; envName?: string; };
		};
		expect(params.envSelection,).toEqual({ envMode: "EXPLICIT_ENV", envName: "py39_pandas", },);
	});

	it("leaves the scenario in place with --keep", async () => {
		const capture: CodeRunCapture = { created: false, deleted: false, };
		await withCliServer(
			codeRunServer({ outcome: "SUCCESS", log: processLog(["x",],), }, capture,),
			async (url,) => {
				const { stdout, stderr, } = await dssWithInput(
					["code", "run", "--stdin", "--keep",],
					"print(1)\n",
					{ env: cliEnv(url,), },
				);
				expect(stderr,).toBe("",);
				const r = JSON.parse(stdout,) as { cleanup?: { status: string; }; };
				expect(r.cleanup,).toEqual({ status: "kept", },);
				expect(r,).toMatchObject({ scenarioId: capture.createBody?.id, runId: "run-1", },);
			},
		);
		expect(capture.created,).toBe(true,);
		expect(capture.deleted,).toBe(false,);
	});

	it("requires a Python source", async () => {
		const failure = await dssFailure(["code", "run",], { env: cliEnv("http://127.0.0.1:1",), },);
		expect(failure.code,).toBe(1,);
		expect(failure.stderr,).toBe("",);
		expect(failure.stdout,).toContain("Python source is required",);
	});

	it("keeps a timed-out run addressable instead of deleting a still-running scenario", async () => {
		const capture: CodeRunCapture = { created: false, deleted: false, };
		const scriptPath = join(tmpdir(), `dss-coderun-timeout-${Date.now()}.py`,);
		writeFileSync(scriptPath, "print(1)\n",);
		try {
			await withCliServer(
				codeRunServer({ outcome: "SUCCESS", log: "", neverFinish: true, }, capture,),
				async (url,) => {
					const failure = await dssFailure(
						["code", "run", "--file", scriptPath, "--timeout", "2000",],
						{ env: cliEnv(url,), },
					);
					expect(failure.code,).toBe(4,);
					expect(failure.stderr,).toBe("",);
					expect(failure.stdout,).toContain("TIMEOUT",);
					// Timeout evidence survives into the failure report details.
					expect(failure.stdout,).toContain('"timedOut":true',);
					expect(failure.stdout,).toContain('"timeoutMs":2000',);
					const { error, details, } = JSON.parse(failure.stdout,);
					expect(error,).toContain("before retrying",);
					expect(details.result,).toMatchObject({
						triggerRunId: "trig-1",
						scenarioId: capture.createBody?.id,
						runId: "run-1",
						cleanup: { status: "kept", },
					},);
					expect(details.result.next[0],).toEqual([
						"dss",
						"scenario",
						"get-run",
						capture.createBody?.id,
						"run-1",
					],);
				},
			);
		} finally {
			rmSync(scriptPath, { force: true, },);
		}
		expect(capture.deleted,).toBe(false,);
	});

	it("returns a trigger lookup, not a fake run ID, when the wait budget is zero", async () => {
		const capture: CodeRunCapture = { created: false, deleted: false, };
		const scriptPath = join(tmpdir(), `dss-coderun-zero-${Date.now()}.py`,);
		writeFileSync(scriptPath, "print(1)\n",);
		try {
			await withCliServer(codeRunServer({ outcome: "SUCCESS", log: "", }, capture,), async (url,) => {
				const failure = await dssFailure([
					"code",
					"run",
					"--file",
					scriptPath,
					"--timeout",
					"0",
					"--project-key",
					"TEST",
				], { env: cliEnv(url,), },);
				expect(failure.code,).toBe(4,);
				const result = JSON.parse(failure.stdout,).details.result;
				expect(result,).toMatchObject({
					outcome: "TIMEOUT",
					timedOut: true,
					timeoutMs: 0,
					pollCount: 0,
					scenarioId: capture.createBody?.id,
					triggerRunId: "trig-1",
					cleanup: { status: "kept", },
					next: [[
						"dss",
						"scenario",
						"get-run-for-trigger",
						capture.createBody?.id,
						"trig-1",
						"--project-key",
						"TEST",
					],],
				},);
				expect(result,).not.toHaveProperty("runId",);
			},);
		} finally {
			rmSync(scriptPath, { force: true, },);
		}
		expect(capture.deleted,).toBe(false,);
	});

	it("only deletes an owned, resolved scenario after cancellation or request errors", async () => {
		const scriptPath = join(tmpdir(), `dss-coderun-identity-${Date.now()}.py`,);
		writeFileSync(scriptPath, "print(1)\n",);
		try {
			for (const condition of ["refuseCreate", "cancelled", "failPoll",] as const) {
				const capture: CodeRunCapture = { created: false, deleted: false, };
				const server = codeRunServer({ outcome: "SUCCESS", log: "", [condition]: true, }, capture,);
				await withCliServer(server, async (url,) => {
					const failure = await dssFailure(["code", "run", "--file", scriptPath,], {
						env: cliEnv(url,),
					},);
					const { details, } = JSON.parse(failure.stdout,);
					if (condition === "cancelled") {
						expect(failure.code,).toBe(4,);
						expect(details.result,).toMatchObject({
							cancelled: true,
							triggerRunId: "trig-1",
							outcome: "CANCELLED",
							cleanup: { status: "deleted", },
						},);
						expect(details.result,).not.toHaveProperty("runId",);
					} else {
						expect(failure.code,).toBe(2,);
						expect(details.scenarioId,).toBe(capture.createBody?.id,);
						if (condition === "failPoll") {
							expect(details,).toMatchObject({ triggerRunId: "trig-1", cleanup: { status: "kept", }, },);
						}
					}
				},);
				expect(capture.deleted,).toBe(condition === "cancelled",);
			}
		} finally {
			rmSync(scriptPath, { force: true, },);
		}
	});

	it.each(["delete", "keep", "failed delete",] as const,)(
		"handles an ambiguous upload before submission: %s",
		async (cleanup,) => {
			const capture: CodeRunCapture = { created: false, deleted: false, requests: [], };
			const server = codeRunServer({
				outcome: "SUCCESS",
				log: "",
				failUpload: true,
				failDelete: cleanup === "failed delete",
			}, capture,);
			const scriptPath = join(tmpdir(), `dss-coderun-upload-${crypto.randomUUID()}.py`,);
			writeFileSync(scriptPath, "print(1)\n",);
			try {
				await withCliServer(server, async (url,) => {
					const args = ["code", "run", "--file", scriptPath,];
					if (cleanup === "keep") args.push("--keep",);
					const failure = await dssFailure(args, { env: cliEnv(url,), },);
					const scenarioId = capture.createBody?.id;
					if (typeof scenarioId !== "string" || !scenarioId) {
						throw new Error("Missing scenario ID in the creation request",);
					}
					const base = `/public/api/projects/TEST/scenarios/${scenarioId}`;
					expect(capture.requests,).toEqual([
						"POST /public/api/projects/TEST/scenarios/",
						`PUT ${base}/payload`,
						...(cleanup === "keep" ? [] : [`DELETE ${base}`,]),
					],);
					expect(failure.code,).toBe(2,);
					const error = JSON.parse(failure.stdout,);
					expect(error,).toMatchObject({
						status: 502,
						code: "ambiguous_outcome",
						retryable: false,
						details: { dssMessage: "upload gateway error", },
					},);
					if (cleanup === "keep") {
						expect(error.details,).toMatchObject({ scenarioId, cleanup: { status: "kept", }, },);
					}
					if (cleanup === "failed delete") {
						expect(JSON.parse(failure.stderr,),).toMatchObject({
							type: "warning",
							warnings: [{
								type: "code_run_cleanup_failed",
								scenarioId,
								error: expect.stringContaining("delete boom",),
							},],
						},);
					} else {
						expect(failure.stderr,).toBe("",);
					}
				},);
			} finally {
				rmSync(scriptPath, { force: true, },);
			}
		},
	);

	it.each(
		[
			[502, { message: "gateway error", }, "ambiguous_outcome",],
			[500, { message: "run boom", }, "ambiguous_outcome",],
			[200, {}, "unexpected_response",],
			[200, null, "unexpected_response",],
		] as const,
	)("retains the scenario after an uncertain fire (%d %j)", async (status, body, code,) => {
		const capture: CodeRunCapture = { created: false, deleted: false, };
		const scriptPath = join(tmpdir(), `dss-coderun-unknown-${crypto.randomUUID()}.py`,);
		writeFileSync(scriptPath, "print(1)\n",);
		try {
			await withCliServer(
				codeRunServer({ outcome: "SUCCESS", log: "", runError: { status, body, }, }, capture,),
				async (url,) => {
					const failure = await dssFailure(["code", "run", "--file", scriptPath,], {
						env: cliEnv(url,),
					},);
					expect(failure.code,).toBe(2,);
					expect(JSON.parse(failure.stdout,),).toMatchObject({
						code,
						retryable: false,
						details: { scenarioId: capture.createBody?.id, cleanup: { status: "kept", }, },
					},);
				},
			);
		} finally {
			rmSync(scriptPath, { force: true, },);
		}
		expect(capture.created,).toBe(true,);
		expect(capture.deleted,).toBe(false,);
	},);

	const runError = { status: 403, body: { message: "run refused", }, };

	it("cleans up the scenario when DSS refuses the run", async () => {
		const capture: CodeRunCapture = { created: false, deleted: false, };
		const scriptPath = join(tmpdir(), `dss-coderun-midfail-${Date.now()}.py`,);
		writeFileSync(scriptPath, "print(1)\n",);
		try {
			await withCliServer(
				codeRunServer({ outcome: "SUCCESS", log: "", runError, }, capture,),
				async (url,) => {
					const failure = await dssFailure(["code", "run", "--file", scriptPath,], {
						env: cliEnv(url,),
					},);
					expect(failure.code,).toBe(2,);
					expect(JSON.parse(failure.stdout,),).toMatchObject({ status: 403, },);
					expect(failure.stderr,).toBe("",);
				},
			);
		} finally {
			rmSync(scriptPath, { force: true, },);
		}
		expect(capture.created,).toBe(true,);
		expect(capture.deleted,).toBe(true,);
	});

	it("extracts clean output across CRLF logs and user-printed marker lines", async () => {
		const capture: CodeRunCapture = { created: false, deleted: false, };
		const log = [
			"[t] [E] [INFO] [dip.scenario]  - start",
			shortProcessLogLine(OUT_START,),
			shortProcessLogLine("real output",),
			shortProcessLogLine(OUT_END,),
			shortProcessLogLine("after fake end",),
			shortProcessLogLine(OUT_END,),
			"[t] [W] [INFO] [dku.utils]  - done",
		].join("\r\n",);
		await withCliServer(codeRunServer({ outcome: "SUCCESS", log, }, capture,), async (url,) => {
			const { stdout, } = await dssWithInput(["code", "run", "--stdin",], "print(1)\n", {
				env: cliEnv(url,),
			},);
			const r = JSON.parse(stdout,) as { output: string; };
			expect(r.output,).toBe(`real output\n${OUT_END}\nafter fake end`,);
		},);
	});

	it("keeps the captured output when the scenario log exceeds the read cap", async () => {
		const capture: CodeRunCapture = { created: false, deleted: false, };
		// ~1.5 MiB of DSS start-up noise precedes the markers, which sit at the end of the log.
		const noise = Array.from(
			{ length: 12_000, },
			(_, i,) =>
				`[2026/06/01-11:30:11.894] [Exec-1] [INFO] [dip.scenario]  - noise ${i} ${"n".repeat(100,)}`,
		);
		const log = [...noise, processLog(["kept line one", "kept line two",],),].join("\n",);
		expect(Buffer.byteLength(log, "utf-8",),).toBeGreaterThan(1_048_576,);
		await withCliServer(codeRunServer({ outcome: "SUCCESS", log, }, capture,), async (url,) => {
			const { stdout, stderr, } = await dssWithInput(["code", "run", "--stdin",], "print(1)\n", {
				env: cliEnv(url,),
			},);
			const r = JSON.parse(stdout,) as { output: string; log?: string; logTruncated: boolean; };
			expect(r.logTruncated,).toBe(true,);
			expect(r.output,).toBe("kept line one\nkept line two",);
			expect(r.log,).toBeUndefined();
			expect(r,).not.toHaveProperty("outputTruncated",);
			expect(stderr,).toBe("",);
		},);
	});

	it("bounds the captured output inside the generated wrapper", async () => {
		const capture: CodeRunCapture = { created: false, deleted: false, };
		await withCliServer(
			codeRunServer({ outcome: "SUCCESS", log: processLog(["x",],), }, capture,),
			async (url,) => {
				await dssWithInput(
					["code", "run", "--stdin", "--max-log-bytes", "4096",],
					"print(1)\n",
					{ env: cliEnv(url,), },
				);
			},
		);
		// 4096 / 4 bytes of script output budget.
		expect(capture.script,).toContain("len(_dku_bytes) - 1024",);
		expect(capture.script,).toContain("DSS_CODE_RUN_OUTPUT_TRUNCATED_b7e3a1",);
	});

	it("reports truncated script output with a warning and keeps the tail", async () => {
		const capture: CodeRunCapture = { created: false, deleted: false, };
		const log = [
			"[t] [E] [INFO] [dip.scenario]  - start",
			shortProcessLogLine(OUT_START,),
			shortProcessLogLine("tail A",),
			shortProcessLogLine("tail B",),
			shortProcessLogLine(OUT_END,),
			shortProcessLogLine("<<<DSS_CODE_RUN_OUTPUT_TRUNCATED_b7e3a1:2048>>>",),
			"[t] [W] [INFO] [dku.utils]  - done",
		].join("\n",);
		await withCliServer(codeRunServer({ outcome: "SUCCESS", log, }, capture,), async (url,) => {
			const { stdout, stderr, } = await dssWithInput(["code", "run", "--stdin",], "print(1)\n", {
				env: cliEnv(url,),
			},);
			const r = JSON.parse(stdout,) as {
				output: string;
				outputTruncated?: boolean;
				outputOmittedBytes?: number;
			};
			expect(r.output,).toBe("tail A\ntail B",);
			expect(r.outputTruncated,).toBe(true,);
			expect(r.outputOmittedBytes,).toBe(2048,);
			const warning = JSON.parse(stderr.trim(),) as {
				warnings: Array<{ code: string; omittedBytes?: number; }>;
			};
			expect(warning.warnings[0]?.code,).toBe("code_run_output_truncated",);
			expect(warning.warnings[0]?.omittedBytes,).toBe(2048,);
		},);
	});

	it("returns the surviving output and a warning when the log cap cut the START marker", async () => {
		const capture: CodeRunCapture = { created: false, deleted: false, };
		const lines = Array.from({ length: 40, }, (_, i,) => shortProcessLogLine(`row ${i}`,),);
		const log = [
			"[t] [E] [INFO] [dip.scenario]  - start",
			shortProcessLogLine(OUT_START,),
			...lines,
			shortProcessLogLine(OUT_END,),
		].join("\n",);
		await withCliServer(codeRunServer({ outcome: "SUCCESS", log, }, capture,), async (url,) => {
			const { stdout, stderr, } = await dssWithInput(
				["code", "run", "--stdin", "--max-log-bytes", "600",],
				"print(1)\n",
				{ env: cliEnv(url,), },
			);
			const r = JSON.parse(stdout,) as { output: string; logTruncated: boolean; };
			expect(r.logTruncated,).toBe(true,);
			expect(r.output,).toContain("row 39",);
			expect(r.output,).not.toContain("row 0\n",);
			const warning = JSON.parse(stderr.trim(),) as { warnings: Array<{ code: string; }>; };
			expect(warning.warnings[0]?.code,).toBe("code_run_output_truncated",);
		},);
	});

	it("keeps printed lines containing CR, U+2028 and U+2029", async () => {
		const capture: CodeRunCapture = { created: false, deleted: false, };
		const log = processLog([
			"progress 10%\rprogress 100%",
			"before\u2028after",
			"para\u2029graph",
			"last",
		],);
		await withCliServer(codeRunServer({ outcome: "SUCCESS", log, }, capture,), async (url,) => {
			const { stdout, } = await dssWithInput(["code", "run", "--stdin",], "print(1)\n", {
				env: cliEnv(url,),
			},);
			const r = JSON.parse(stdout,) as { output: string; };
			expect(r.output,).toBe(
				"progress 10%\rprogress 100%\nbefore\u2028after\npara\u2029graph\nlast",
			);
		},);
	});

	it("rejects negative and fractional --timeout before any DSS request", async () => {
		let requests = 0;
		await withCliServer((
			_req,
			_res,
		) => {
			requests += 1;
		}, async (url,) => {
			for (const bad of ["-2000", "-1", "1.5", "0.5",]) {
				const scriptPath = join(tmpdir(), `dss-coderun-badtimeout-${Date.now()}.py`,);
				writeFileSync(scriptPath, "print(1)\n",);
				try {
					const failure = await dssFailure(["code", "run", "--file", scriptPath, "--timeout", bad,], {
						env: cliEnv(url,),
					},);
					expect(failure.code,).toBe(1,);
					expect(failure.stderr,).toBe("",);
					const report = JSON.parse(failure.stdout,) as Record<string, unknown>;
					expect(report,).toMatchObject({
						code: "invalid_flag_value",
						category: "usage",
						exitCode: 1,
					},);
					expect(String(report.error,),).toContain("--timeout",);
					expect(String(report.error,),).toContain(bad,);
				} finally {
					rmSync(scriptPath, { force: true, },);
				}
			}
		},);
		expect(requests,).toBe(0,);
	});

	it("rejects negative and fractional --max-log-bytes before any DSS request", async () => {
		let requests = 0;
		await withCliServer((
			_req,
			_res,
		) => {
			requests += 1;
		}, async (url,) => {
			for (const bad of ["-1", "1.5", "0.25",]) {
				const scriptPath = join(tmpdir(), `dss-coderun-badbytes-${Date.now()}.py`,);
				writeFileSync(scriptPath, "print(1)\n",);
				try {
					const failure = await dssFailure(
						["code", "run", "--file", scriptPath, "--max-log-bytes", bad,],
						{ env: cliEnv(url,), },
					);
					expect(failure.code,).toBe(1,);
					expect(failure.stderr,).toBe("",);
					const report = JSON.parse(failure.stdout,) as Record<string, unknown>;
					expect(report,).toMatchObject({
						code: "invalid_flag_value",
						category: "usage",
						exitCode: 1,
					},);
					expect(String(report.error,),).toContain("--max-log-bytes",);
					expect(String(report.error,),).toContain(bad,);
				} finally {
					rmSync(scriptPath, { force: true, },);
				}
			}
		},);
		expect(requests,).toBe(0,);
	});

	it("reports a failed scenario cleanup instead of swallowing it", async () => {
		const capture: CodeRunCapture = { created: false, deleted: false, };
		await withCliServer(
			codeRunServer({ outcome: "SUCCESS", log: processLog(["x",],), failDelete: true, }, capture,),
			async (url,) => {
				const { stdout, stderr, } = await dssWithInput(["code", "run", "--stdin",], "print(1)\n", {
					env: cliEnv(url,),
				},);
				const r = JSON.parse(stdout,) as {
					cleanup?: { status: string; error?: string; };
				};
				expect(r.cleanup?.status,).toBe("failed",);
				expect(r.cleanup?.error,).toContain("delete boom",);
				const warning = JSON.parse(stderr.trim(),) as {
					type: string;
					warnings: Array<{ type: string; scenarioId?: string; }>;
				};
				expect(warning.type,).toBe("warning",);
				expect(warning.warnings[0]?.type,).toBe("code_run_cleanup_failed",);
				expect(warning.warnings[0]?.scenarioId,).toBeString();
			},
		);
		expect(capture.deleted,).toBe(true,);
	});

	it("reports cleanup failure even when DSS refuses the run", async () => {
		const capture: CodeRunCapture = { created: false, deleted: false, };
		const scriptPath = join(tmpdir(), `dss-coderun-bothfail-${Date.now()}.py`,);
		writeFileSync(scriptPath, "print(1)\n",);
		try {
			await withCliServer(
				codeRunServer({ outcome: "SUCCESS", log: "", runError, failDelete: true, }, capture,),
				async (url,) => {
					const failure = await dssFailure(["code", "run", "--file", scriptPath,], {
						env: cliEnv(url,),
					},);
					expect(failure.code,).toBe(2,);
					expect(JSON.parse(failure.stdout,),).toMatchObject({ status: 403, },);
					// The cleanup failure stays observable on stderr.
					const warning = JSON.parse(failure.stderr.trim(),) as {
						type: string;
						warnings: Array<{ type: string; scenarioId?: string; error?: string; }>;
					};
					expect(warning.type,).toBe("warning",);
					expect(warning.warnings[0]?.type,).toBe("code_run_cleanup_failed",);
					expect(warning.warnings[0]?.scenarioId,).toBeString();
				},
			);
		} finally {
			rmSync(scriptPath, { force: true, },);
		}
		expect(capture.deleted,).toBe(true,);
	});

	it("rejects positional args and conflicting sources", async () => {
		const f1 = await dssFailure(["code", "run", "extra.py",], {
			env: cliEnv("http://127.0.0.1:1",),
		},);
		expect(f1.code,).toBe(1,);
		expect(f1.stderr,).toBe("",);
		expect(f1.stdout,).toContain("no positional arguments",);
		const f2 = await dssFailure(["code", "run", "--file", "x.py", "--stdin",], {
			env: cliEnv("http://127.0.0.1:1",),
		},);
		expect(f2.code,).toBe(1,);
		expect(f2.stderr,).toBe("",);
		expect(f2.stdout,).toContain("exactly one",);
	});
});
