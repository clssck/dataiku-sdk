import { describe, expect, it, } from "bun:test";
import { mkdtempSync, } from "node:fs";
import { commandUsage, } from "../../src/cli/syntax.js";
import {
	cliEnv,
	dss,
	dssFailure,
	join,
	readBody,
	readFileSync,
	rmSync,
	sendJson,
	tmpdir,
	withCliServer,
	writeFileSync,
} from "./_harness.js";

describe("CLI planned command coverage", () => {
	it("fails recipe create without --output", async () => {
		const failure = await dssFailure([
			"recipe",
			"create",
			"--type",
			"python",
			"--input",
			"source_ds",
		], {
			env: cliEnv("http://127.0.0.1:1",),
		},);

		expect(failure.code,).toBe(1,);
		expect(failure.stderr,).toBe("",);
		const report = JSON.parse(failure.stdout,) as { error: string; };
		expect(report.error,).toBe(
			`--output or --output-folder is required. Usage: ${commandUsage("recipe", "create",)}`,
		);
	});

	it("dataset clone plans the target creation without contacting DSS", async () => {
		const { stdout, stderr, } = await dss([
			"dataset",
			"clone",
			"source_ds",
			"target_ds",
			"--path",
			"/dataiku/TEST/target_ds",
			"--plan",
			"--project-key",
			"TEST",
		], { env: cliEnv("http://127.0.0.1:1",), },);

		expect(stderr,).toBe("",);
		expect(JSON.parse(stdout,),).toMatchObject({
			plan: true,
			resource: "dataset",
			action: "clone",
			method: "POST",
			endpoint: "/public/api/projects/TEST/datasets/",
			source: "source_ds",
			target: "target_ds",
			payload: {
				sourceDataset: "source_ds",
				targetDataset: "target_ds",
				path: "/dataiku/TEST/target_ds",
				allowSamePath: false,
				projectKey: "TEST",
			},
		},);
	});

	it("dataset rename plans the actual rename action and both names", async () => {
		const { stdout, stderr, } = await dss([
			"dataset",
			"rename",
			"source_ds",
			"target_ds",
			"--plan",
			"--project-key",
			"TEST",
		], { env: cliEnv("http://127.0.0.1:1",), },);

		expect(stderr,).toBe("",);
		expect(JSON.parse(stdout,),).toMatchObject({
			plan: true,
			resource: "dataset",
			action: "rename",
			method: "POST",
			endpoint: "/public/api/projects/TEST/actions/renameDataset",
			oldName: "source_ds",
			newName: "target_ds",
			payload: { oldName: "source_ds", newName: "target_ds", },
		},);
	});

	it("recipe input edit plans expose the dataset, role, and update operation", async () => {
		for (
			const [action, operation,] of [
				["add-input", "append",],
				["remove-input", "remove",],
			] as const
		) {
			const { stdout, stderr, } = await dss([
				"recipe",
				action,
				"compute_orders",
				"lookup",
				"--role",
				"reference",
				"--plan",
				"--project-key",
				"TEST",
			], { env: cliEnv("http://127.0.0.1:1",), },);

			expect(stderr,).toBe("",);
			expect(JSON.parse(stdout,),).toMatchObject({
				plan: true,
				resource: "recipe",
				action,
				method: "PUT",
				endpoint: "/public/api/projects/TEST/recipes/compute_orders",
				recipe: "compute_orders",
				dataset: "lookup",
				role: "reference",
				payload: { operation, dataset: "lookup", role: "reference", projectKey: "TEST", },
			},);
		}
	});

	it("recipe clone plans the target and rewrites without contacting DSS", async () => {
		const { stdout, stderr, } = await dss([
			"recipe",
			"clone",
			"source_recipe",
			"--name",
			"target_recipe",
			"--replace-input",
			"old_input=new_input",
			"--replace-output",
			"old_output=new_output",
			"--plan",
			"--project-key",
			"TEST",
		], { env: cliEnv("http://127.0.0.1:1",), },);

		expect(stderr,).toBe("",);
		expect(JSON.parse(stdout,),).toMatchObject({
			plan: true,
			resource: "recipe",
			action: "clone",
			method: "POST",
			endpoint: "/public/api/projects/TEST/recipes/",
			source: "source_recipe",
			target: "target_recipe",
			payload: {
				sourceRecipe: "source_recipe",
				targetRecipe: "target_recipe",
				inputRewrites: { old_input: "new_input", },
				outputRewrites: { old_output: "new_output", },
				copyOutputSettings: false,
				projectKey: "TEST",
			},
		},);
	});

	it("recipe create dry-run expands repeated and comma-separated inputs", async () => {
		const { stdout, stderr, } = await dss([
			"recipe",
			"create",
			"--type",
			"python",
			"--input",
			"source_a",
			"--input",
			"source_b,source_c",
			"--output",
			"target_ds",
			"--dry-run",
		], {
			env: cliEnv("http://127.0.0.1:1",),
		},);

		expect(stderr,).toBe("",);
		const result = JSON.parse(stdout,) as { payload: { inputDatasets: string[]; }; };
		expect(result.payload.inputDatasets,).toEqual(["source_a", "source_b", "source_c",],);
	});

	it("recipe create plan expands repeated and comma-separated inputs", async () => {
		const { stdout, stderr, } = await dss([
			"recipe",
			"create",
			"--type",
			"python",
			"--input",
			"source_a",
			"--input",
			"source_b,source_c",
			"--output",
			"target_ds",
			"--plan",
		], {
			env: cliEnv("http://127.0.0.1:1",),
		},);

		expect(stderr,).toBe("",);
		const result = JSON.parse(stdout,) as {
			payload: { recipePrototype: { inputs: { main: { items: Array<{ ref: string; }>; }; }; }; };
		};
		expect(result.payload.recipePrototype.inputs.main.items.map((item,) => item.ref,),).toEqual([
			"source_a",
			"source_b",
			"source_c",
		],);
	});

	it("recipe clone dry-run accepts from/to and input/output rewrites", async () => {
		await withCliServer((req, res,) => {
			const url = new URL(req.url ?? "/", "http://localhost",);
			expect(req.method,).toBe("GET",);
			expect(url.pathname,).toBe("/public/api/projects/TEST/recipes/source_recipe",);
			expect(url.searchParams.get("includePayload",),).toBe("true",);
			sendJson(res, {
				recipe: {
					name: "source_recipe",
					type: "python",
					inputs: { main: { items: [{ ref: "old_input", },], }, },
					outputs: { main: { items: [{ ref: "old_output", },], }, },
				},
				payload: "dataiku.Dataset('old_input').get_dataframe()\n",
			},);
		}, async (url,) => {
			const { stdout, stderr, } = await dss([
				"recipe",
				"clone",
				"--from",
				"source_recipe",
				"--to",
				"target_recipe",
				"--replace-input",
				"old_input=new_input",
				"--replace-output",
				"old_output=new_output",
				"--dry-run",
			], { env: cliEnv(url,), },);

			expect(stderr,).toBe("",);
			const result = JSON.parse(stdout,) as {
				inputRewrites: Record<string, string>;
				outputRewrites: Record<string, string>;
				source: string;
				target: string;
			};
			expect(result.source,).toBe("source_recipe",);
			expect(result.target,).toBe("target_recipe",);
			expect(result.inputRewrites,).toEqual({ old_input: "new_input", },);
			expect(result.outputRewrites,).toEqual({ old_output: "new_output", },);
		},);
	});

	it("recipe clone rejects one storage override for multiple copied outputs", async () => {
		await withCliServer((req, res,) => {
			const url = new URL(req.url ?? "/", "http://localhost",);
			expect(req.method,).toBe("GET",);
			expect(url.pathname,).toBe("/public/api/projects/TEST/recipes/source_recipe",);
			sendJson(res, {
				recipe: {
					name: "source_recipe",
					type: "python",
					outputs: {
						main: {
							items: [
								{ ref: "old_output_a", },
								{ ref: "old_output_b", },
							],
						},
					},
				},
				payload: "",
			},);
		}, async (url,) => {
			const failure = await dssFailure([
				"recipe",
				"clone",
				"source_recipe",
				"--to",
				"target_recipe",
				"--replace-output",
				"old_output_a=new_output_a",
				"--replace-output",
				"old_output_b=new_output_b",
				"--copy-output-settings",
				"--path",
				"/dataiku/TEST/reused",
				"--dry-run",
			], { env: cliEnv(url,), },);

			expect(failure.code,).toBe(1,);
			expect(failure.stderr,).toBe("",);
			expect(failure.stdout,).toContain("Cannot reuse --path or --metastore-table",);
		},);
	});

	it("dataset clone dry-run preserves settings with storage overrides", async () => {
		await withCliServer((req, res,) => {
			const url = new URL(req.url ?? "/", "http://localhost",);
			expect(req.method,).toBe("GET",);
			expect(url.pathname,).toBe("/public/api/projects/TEST/datasets/source_ds",);
			sendJson(res, {
				name: "source_ds",
				id: "read-only-id",
				type: "S3",
				managed: true,
				params: {
					connection: "s3_conn",
					path: "/dataiku/TEST/source_ds",
					metastoreTableName: "source_ds",
					internalState: "server-managed",
				},
				formatType: "csv",
				formatParams: { separator: "\t", parseHeaderRow: true, },
				schema: { columns: [{ name: "id", type: "bigint", },], },
				versionTag: { versionNumber: 3, },
			},);
		}, async (url,) => {
			const { stdout, stderr, } = await dss([
				"dataset",
				"clone",
				"source_ds",
				"target_ds",
				"--path",
				"/dataiku/TEST/target_ds",
				"--metastore-table",
				"target_ds",
				"--dry-run",
				"--fields",
				"next",
			], { env: cliEnv(url,), },);

			expect(stderr,).toBe("",);
			const result = JSON.parse(stdout,) as {
				next: {
					id?: string;
					versionTag?: unknown;
					name: string;
					params: {
						connection: string;
						path: string;
						metastoreTableName: string;
						internalState?: unknown;
					};
					schema: unknown;
				};
			};
			expect(result.next.name,).toBe("target_ds",);
			expect(result.next.params.connection,).toBe("s3_conn",);
			expect(result.next.params.path,).toBe("/dataiku/TEST/target_ds",);
			expect(result.next.params.metastoreTableName,).toBe("target_ds",);
			expect(result.next.params.internalState,).toBeUndefined();
			expect(result.next.schema,).toEqual({ columns: [{ name: "id", type: "bigint", },], },);
			expect(result.next.id,).toBeUndefined();
			expect(result.next.versionTag,).toBeUndefined();
		},);
	});

	it("dataset source returns compact backing storage details", async () => {
		await withCliServer((req, res,) => {
			const url = new URL(req.url ?? "/", "http://localhost",);
			expect(req.method,).toBe("GET",);
			expect(url.pathname,).toBe("/public/api/projects/TEST/datasets/source_ds",);
			sendJson(res, {
				name: "source_ds",
				type: "PostgreSQL",
				projectKey: "TEST",
				managed: false,
				params: {
					connection: "warehouse",
					catalog: "prod",
					schema: "public",
					table: "orders",
				},
				formatType: "csv",
			},);
		}, async (url,) => {
			const { stdout, stderr, } = await dss(["dataset", "source", "source_ds",], {
				env: cliEnv(url,),
			},);
			expect(stderr,).toBe("",);
			expect(JSON.parse(stdout,),).toMatchObject({
				resource: "dataset",
				name: "source_ds",
				connection: "warehouse",
				catalog: "prod",
				schema: "public",
				table: "orders",
			},);
		},);
	});
	it("dataset source reports UploadedFiles upload storage", async () => {
		await withCliServer((req, res,) => {
			const url = new URL(req.url ?? "/", "http://localhost",);
			expect(req.method,).toBe("GET",);
			expect(url.pathname,).toBe("/public/api/projects/TEST/datasets/uploads",);
			sendJson(res, {
				name: "uploads",
				type: "UploadedFiles",
				projectKey: "TEST",
				managed: false,
				params: { uploadConnection: "dataiku-managed-storage", },
			},);
		}, async (url,) => {
			const { stdout, stderr, } = await dss(["dataset", "source", "uploads",], {
				env: cliEnv(url,),
			},);
			expect(stderr,).toBe("",);
			expect(JSON.parse(stdout,),).toMatchObject({
				resource: "dataset",
				name: "uploads",
				connection: "dataiku-managed-storage",
			},);
		},);
	});

	it("dataset clone refuses to reuse managed storage paths by default", async () => {
		await withCliServer((_req, res,) => {
			sendJson(res, {
				name: "source_ds",
				type: "S3",
				managed: true,
				params: { connection: "s3_conn", path: "/dataiku/TEST/source_ds", },
			},);
		}, async (url,) => {
			const failure = await dssFailure([
				"dataset",
				"clone",
				"source_ds",
				"target_ds",
				"--dry-run",
			], { env: cliEnv(url,), },);
			expect(failure.code,).toBe(1,);
			expect(failure.stderr,).toBe("",);
			expect(JSON.parse(failure.stdout,),).toMatchObject({ code: "validation_failed", exitCode: 1, },);
			expect(failure.stdout,).toContain("Refusing to clone managed dataset",);
		},);
	});

	it("flow-zone summary and find expose compact object membership", async () => {
		await withCliServer((req, res,) => {
			const url = new URL(req.url ?? "/", "http://localhost",);
			expect(req.method,).toBe("GET",);
			expect(url.pathname,).toBe("/public/api/projects/TEST/flow/zones",);
			sendJson(res, [
				{
					id: "zone-1",
					name: "Raw",
					items: [{ objectType: "DATASET", objectId: "orders", },],
				},
				{
					id: "zone-2",
					name: "Recipes",
					items: [{ objectType: "RECIPE", objectId: "compute_orders", },],
				},
			],);
		}, async (url,) => {
			const summary = JSON.parse(
				(await dss(["flow-zone", "list", "--summary", "--object", "RECIPE:compute_orders",], {
					env: cliEnv(url,),
				},)).stdout,
			) as Array<{ id: string; itemCount: number; containsMatchingObject: boolean; }>;
			expect<unknown>(summary,).toEqual([
				{ id: "zone-1", name: "Raw", itemCount: 1, containsMatchingObject: false, },
				{ id: "zone-2", name: "Recipes", itemCount: 1, containsMatchingObject: true, },
			],);

			const found = JSON.parse(
				(await dss(["flow-zone", "find", "--recipe", "compute_orders",], { env: cliEnv(url,), },))
					.stdout,
			) as Array<{ id: string; containsMatchingObject: boolean; }>;
			expect<unknown>(found,).toEqual([{
				id: "zone-2",
				name: "Recipes",
				itemCount: 1,
				containsMatchingObject: true,
			},],);

			const foundByName = JSON.parse(
				(await dss(["flow-zone", "find", "Recipes",], { env: cliEnv(url,), },)).stdout,
			) as Array<{ id: string; items: unknown[]; }>;
			expect<unknown>(foundByName,).toEqual([{
				id: "zone-2",
				name: "Recipes",
				itemCount: 1,
				items: [{ objectType: "RECIPE", objectId: "compute_orders", },],
			},],);
		},);
	});

	it("job list filters and summary normalize progress and warnings", async () => {
		await withCliServer((req, res,) => {
			const url = new URL(req.url ?? "/", "http://localhost",);
			if (req.method === "GET" && url.pathname === "/public/api/projects/TEST/jobs/") {
				sendJson(res, [
					{
						baseStatus: {
							def: { id: "job-1", type: "DATASET_BUILD", outputs: [{ id: "target_ds", },], },
							state: "DONE",
						},
					},
					{
						baseStatus: {
							def: { id: "job-2", type: "DATASET_BUILD", outputs: [{ id: "other_ds", },], },
							state: "FAILED",
						},
					},
				],);
				return;
			}
			if (req.method === "GET" && url.pathname === "/public/api/projects/TEST/jobs/job-1/") {
				sendJson(res, {
					baseStatus: {
						def: { id: "job-1", type: "DATASET_BUILD", outputs: [{ id: "target_ds", },], },
						state: "DONE",
						startTime: 1000,
						endTime: 61_000,
						warningCount: 7,
					},
					activities: [{ warningCount: 2, },],
				},);
				return;
			}
			if (req.method === "GET" && url.pathname === "/public/api/projects/TEST/jobs/job-1/log/") {
				res.statusCode = 200;
				res.setHeader("Content-Type", "text/plain",);
				res.end([
					"WARN first warning",
					"Scanned 10, written 5",
					"5 rows successfully written",
					"Done! completed",
				].join("\n",),);
				return;
			}
			res.statusCode = 404;
			res.end(`unexpected ${req.method} ${url.pathname}`,);
		}, async (url,) => {
			const list = JSON.parse(
				(await dss(["job", "list", "--state", "DONE", "--output", "target_ds", "--latest",], {
					env: cliEnv(url,),
				},)).stdout,
			) as unknown[];
			expect(list,).toHaveLength(1,);

			const summary = JSON.parse(
				(await dss(["job", "summary", "job-1", "--max-log-lines", "10",], { env: cliEnv(url,), },))
					.stdout,
			) as {
				durationMs: number;
				warnings: {
					dssSummaryWarningCount: number;
					activityWarningCount: number;
					logWarnLineCount: number;
				};
				doneLine: string;
				progress: { counters: { written: number; }; rowsPerMinute: number; };
			};
			expect(summary.durationMs,).toBe(60_000,);
			expect(summary.warnings,).toMatchObject({
				dssSummaryWarningCount: 7,
				activityWarningCount: 2,
				logWarnLineCount: 1,
			},);
			expect(summary.progress.counters.written,).toBe(5,);
			expect(summary.progress.rowsPerMinute,).toBe(5,);
			expect(summary.doneLine,).toBe("Done! completed",);
		},);
	});
	it("uses replace mode for variable set without fetching existing values", async () => {
		let sawGet = false;
		let capturedBody: Record<string, unknown> | undefined;

		await withCliServer(async (req, res,) => {
			const url = new URL(req.url ?? "/", "http://localhost",);
			if (req.method === "GET" && url.pathname === "/public/api/projects/TEST/variables/") {
				sawGet = true;
				sendJson(res, { standard: { stale: true, }, local: {}, },);
				return;
			}

			if (req.method === "PUT" && url.pathname === "/public/api/projects/TEST/variables/") {
				capturedBody = JSON.parse(await readBody(req,),) as Record<string, unknown>;
				sendJson(res, { ok: true, }, 204,);
				return;
			}

			res.statusCode = 404;
			res.end("not found",);
		}, async (url,) => {
			const { stdout, stderr, } = await dss([
				"variable",
				"set",
				"--standard",
				'{"fresh":true}',
				"--local",
				'{"note":"set"}',
				"--replace",
			], { env: cliEnv(url,), },);

			expect(stderr,).toBe("",);
			expect(stdout,).toBe('{"standard":{"fresh":true},"local":{"note":"set"}}\n',);
		},);

		expect(sawGet,).toBe(false,);
		expect(capturedBody,).toEqual({
			standard: { fresh: true, },
			local: { note: "set", },
		},);
	});

	it("redacts project-variable values in plans and dry-runs while preserving their shape", async () => {
		const currentSecret = "CURRENT_VARIABLE_SECRET_781";
		const inputSecret = "INPUT_VARIABLE_SECRET_294";
		let requestCount = 0;

		await withCliServer((req, res,) => {
			requestCount++;
			const url = new URL(req.url ?? "/", "http://localhost",);
			if (req.method === "GET" && url.pathname === "/public/api/projects/TEST/variables/") {
				sendJson(res, {
					standard: { existing: currentSecret, },
					local: { debug: false, },
				},);
				return;
			}
			res.statusCode = 500;
			res.end("variable preview must not write",);
		}, async (url,) => {
			const standard = JSON.stringify({ credentialAlias: inputSecret, enabled: true, },);
			const local = JSON.stringify({ region: "EU", },);
			const dryRunOutput = (
				await dss([
					"variable",
					"set",
					"--standard",
					standard,
					"--local",
					local,
					"--dry-run",
				], { env: cliEnv(url,), },)
			).stdout;
			expect(dryRunOutput,).not.toContain(currentSecret,);
			expect(dryRunOutput,).not.toContain(inputSecret,);
			expect(JSON.parse(dryRunOutput,),).toMatchObject({
				dryRun: true,
				resource: "variable",
				action: "set",
				current: {
					standard: { existing: "[redacted]", },
					local: { debug: "[redacted]", },
				},
				next: {
					standard: {
						existing: "[redacted]",
						credentialAlias: "[redacted]",
						enabled: "[redacted]",
					},
					local: { debug: "[redacted]", region: "[redacted]", },
				},
			},);

			const planOutput = (
				await dss([
					"variable",
					"set",
					"--standard",
					standard,
					"--local",
					local,
					"--plan",
				], { env: cliEnv(url,), },)
			).stdout;
			expect(planOutput,).not.toContain(inputSecret,);
			expect(JSON.parse(planOutput,),).toMatchObject({
				plan: true,
				resource: "variable",
				action: "set",
				payload: {
					standard: { credentialAlias: "[redacted]", enabled: "[redacted]", },
					local: { region: "[redacted]", },
					replace: false,
				},
			},);
		},);

		expect(requestCount,).toBe(1,);
	});

	it("resolves folder names before calling folder commands", async () => {
		await withCliServer((req, res,) => {
			const url = new URL(req.url ?? "/", "http://localhost",);
			if (req.method === "GET" && url.pathname === "/public/api/projects/ALT/managedfolders/") {
				sendJson(res, [{ id: "fld-123", name: "Named folder", },],);
				return;
			}

			if (
				req.method === "GET"
				&& url.pathname === "/public/api/projects/ALT/managedfolders/fld-123/contents/"
			) {
				sendJson(res, { items: [{ path: "sub/file.txt", size: 12, },], },);
				return;
			}

			res.statusCode = 404;
			res.end("not found",);
		}, async (url,) => {
			const { stdout, stderr, } = await dss([
				"folder",
				"contents",
				"Named folder",
				"--project-key",
				"ALT",
			], { env: cliEnv(url,), },);

			expect(stderr,).toBe("",);
			expect(JSON.parse(stdout,),).toEqual([{ path: "sub/file.txt", size: 12, },],);
		},);
	});

	it("adds folder target context to transient contents failures", async () => {
		await withCliServer((req, res,) => {
			const url = new URL(req.url ?? "/", "http://localhost",);
			if (req.method === "GET" && url.pathname === "/public/api/projects/TEST/managedfolders/") {
				sendJson(res, [{ id: "fld-123", name: "Named folder", },],);
				return;
			}
			if (
				req.method === "GET"
				&& url.pathname === "/public/api/projects/TEST/managedfolders/fld-123/contents/"
			) {
				res.setHeader("X-Request-Id", "req-123",);
				sendJson(res, { message: "temporary gateway failure", }, 503,);
				return;
			}
			res.statusCode = 404;
			res.end("not found",);
		}, async (url,) => {
			const failure = await dssFailure([
				"folder",
				"contents",
				"Named folder",
				"--retries",
				"1",
			], { env: cliEnv(url,), },);
			expect(failure.code,).toBe(3,);
			expect(failure.stderr,).toBe("",);
			expect(JSON.parse(failure.stdout,),).toMatchObject({
				requestId: "req-123",
				details: { target: "folder:fld-123", elapsedMs: expect.any(Number,), },
			},);
		},);
	});

	it("adds folder target context when contents resolution is transient", async () => {
		await withCliServer((req, res,) => {
			const url = new URL(req.url ?? "/", "http://localhost",);
			if (req.method === "GET" && url.pathname === "/public/api/projects/TEST/managedfolders/") {
				sendJson(res, { message: "gateway timeout", requestId: "req-list", }, 503,);
				return;
			}
			res.statusCode = 404;
			res.end("not found",);
		}, async (url,) => {
			const failure = await dssFailure([
				"folder",
				"contents",
				"Named folder",
				"--retries",
				"1",
			], { env: cliEnv(url,), },);
			expect(failure.code,).toBe(3,);
			expect(failure.stderr,).toBe("",);
			expect(JSON.parse(failure.stdout,),).toMatchObject({
				requestId: "req-list",
				error: "503 Service Unavailable: gateway timeout",
				details: { target: "folder:Named folder", },
			},);
		},);
	});

	it("downloads recipe code to a file and prints the file path", async () => {
		const outputPath = join(tmpdir(), `dss-cli-recipe-code-${Date.now()}.py`,);

		try {
			await withCliServer((req, res,) => {
				const url = new URL(req.url ?? "/", "http://localhost",);
				expect(req.method,).toBe("GET",);
				expect(url.pathname,).toBe("/public/api/projects/TEST/recipes/sample_recipe",);
				expect(url.searchParams.get("includePayload",),).toBe("true",);
				sendJson(res, {
					recipe: { type: "python", },
					payload: "print('hello from recipe')\n",
				},);
			}, async (url,) => {
				const { stdout, stderr, } = await dss([
					"recipe",
					"download-code",
					"sample_recipe",
					"--output",
					outputPath,
				], { env: cliEnv(url,), },);

				expect(stderr,).toBe("",);
				expect(JSON.parse(stdout,),).toBe(outputPath,);
			},);

			expect(readFileSync(outputPath, "utf-8",),).toBe("print('hello from recipe')\n",);
		} finally {
			rmSync(outputPath, { force: true, },);
		}
	});

	it("shows a line-based diff for modified local recipe code", async () => {
		const filePath = join(tmpdir(), `dss-cli-recipe-diff-${Date.now()}.py`,);
		writeFileSync(filePath, "print('remote')\nprint('local')\n", "utf-8",);

		try {
			await withCliServer((req, res,) => {
				const url = new URL(req.url ?? "/", "http://localhost",);
				expect(req.method,).toBe("GET",);
				expect(url.pathname,).toBe("/public/api/projects/TEST/recipes/sample_recipe",);
				expect(url.searchParams.get("includePayload",),).toBe("true",);
				sendJson(res, {
					recipe: { type: "python", },
					payload: "print('remote')\nprint('server')\n",
				},);
			}, async (url,) => {
				const { stdout, stderr, } = await dss([
					"recipe",
					"diff",
					"sample_recipe",
					"--file",
					filePath,
				], { env: cliEnv(url,), },);

				expect(stderr,).toBe("",);
				const diff = JSON.parse(stdout,) as string;
				expect(diff,).toContain("--- remote:sample_recipe",);
				expect(diff,).toContain(`+++ local:${filePath}`,);
				expect(diff,).toContain("@@ line 2 @@",);
				expect(diff,).toContain("- print('server')",);
				expect(diff,).toContain("+ print('local')",);
			},);
		} finally {
			rmSync(filePath, { force: true, },);
		}
	});

	it("plans the required containerExecConfigName query on saved-model external-metadata-put", async () => {
		// Live DSS 15 rejects the PUT without the parameter (400). The plan must
		// carry the same default (NONE) as execute, with an explicit override
		// passthrough, so plan and execute cannot diverge.
		const body = JSON.stringify({ targetColumnName: "churn_flag", },);
		const planned = JSON.parse(
			(await dss([
				"saved-model",
				"external-metadata-put",
				"SM1",
				"v1",
				"--data",
				body,
				"--plan",
				"--project-key",
				"TEST",
			], { env: cliEnv("http://127.0.0.1:1",), },)).stdout,
		) as Record<string, unknown>;
		expect(planned,).toMatchObject({
			plan: true,
			method: "PUT",
			endpoint:
				"/public/api/projects/TEST/savedmodels/SM1/versions/v1/external-ml/metadata?containerExecConfigName=NONE",
			payload: { targetColumnName: "churn_flag", },
		},);

		const overridden = JSON.parse(
			(await dss([
				"saved-model",
				"external-metadata-put",
				"SM1",
				"v1",
				"--data",
				body,
				"--container-exec-config",
				"my config",
				"--plan",
				"--project-key",
				"TEST",
			], { env: cliEnv("http://127.0.0.1:1",), },)).stdout,
		) as Record<string, unknown>;
		expect(overridden["endpoint"],).toBe(
			"/public/api/projects/TEST/savedmodels/SM1/versions/v1/external-ml/metadata?containerExecConfigName=my%20config",
		);
	});

	it("plans evaluate-version sampling as a parsed samplingParam object", async () => {
		// Plan/execute parity: the plan must carry the same parsed
		// samplingParam object the execute path sends, not the raw JSON string.
		const planned = JSON.parse(
			(await dss([
				"saved-model",
				"evaluate-version",
				"SM1",
				"v1",
				"--dataset",
				"PROJ.ds",
				"--sampling",
				'{"samplingMethod":"HEAD_SEQUENTIAL","maxRecords":24}',
				"--plan",
				"--project-key",
				"PROJ",
			], { env: cliEnv("http://127.0.0.1:1",), },)).stdout,
		) as Record<string, unknown>;
		expect(planned,).toMatchObject({
			plan: true,
			method: "POST",
			endpoint:
				"/public/api/projects/PROJ/savedmodels/SM1/versions/v1/external-ml/actions/evaluate?useOptimalThreshold=true&skipExpensiveReports=true",
			payload: {
				datasetRef: "PROJ.ds",
				containerExecConfigName: "NONE",
				samplingParam: { samplingMethod: "HEAD_SEQUENTIAL", maxRecords: 24, },
			},
		},);
	});

	it("plans the external-caller NONE container default on both mlflow import paths", async () => {
		const archive = JSON.parse(
			(await dss([
				"saved-model",
				"import-mlflow-version",
				"SM1",
				"v1",
				"--archive",
				"/tmp/model.zip",
				"--code-env",
				"py",
				"--plan",
				"--project-key",
				"PROJ",
			], { env: cliEnv("http://127.0.0.1:1",), },)).stdout,
		) as Record<string, unknown>;
		expect(archive["payload"],).toMatchObject({
			source: { kind: "local-archive", archive: "/tmp/model.zip", },
			codeEnvName: "py",
			containerExecConfigName: "NONE",
		},);

		const folder = JSON.parse(
			(await dss([
				"saved-model",
				"import-mlflow-version-from-folder",
				"SM1",
				"v2",
				"--folder",
				"PROJ.FID",
				"--path",
				"/model",
				"--container-exec-config",
				"INHERIT",
				"--plan",
				"--project-key",
				"PROJ",
			], { env: cliEnv("http://127.0.0.1:1",), },)).stdout,
		) as Record<string, unknown>;
		expect(folder["payload"],).toMatchObject({
			source: { kind: "managed-folder", folderRef: "PROJ.FID", path: "/model", },
			containerExecConfigName: "INHERIT",
		},);
	});

	it("redacts credentials at any depth in user and connection plans", async () => {
		const user = JSON.stringify({
			login: "probe",
			password: "PW_TOP",
			secrets: [{ name: "s", value: "SECRET_NESTED", },],
			nested: { password: "PW_NESTED", },
			displayName: "Probe",
		},);
		const connection = JSON.stringify({
			name: "conn",
			type: "PostgreSQL",
			password: "CONN_TOP",
			credentials: { token: "CONN_NESTED", },
			params: { host: "db", password: "CONN_PARAM", },
		},);
		const secrets = [
			"PW_TOP",
			"SECRET_NESTED",
			"PW_NESTED",
			"CONN_TOP",
			"CONN_NESTED",
			"CONN_PARAM",
		];
		for (
			const argv of [
				["user", "create", "--data", user,],
				["user", "update", "probe", "--data", user,],
				["connection", "create", "--data", connection,],
				["connection", "update", "conn", "--data", connection,],
			]
		) {
			const { stdout, } = await dss([...argv, "--plan",], { env: cliEnv("http://127.0.0.1:1",), },);
			for (const secret of secrets) {
				expect(stdout, `${argv[0]} ${argv[1]} plan must not print ${secret}`,).not.toContain(secret,);
			}
			const plan = JSON.parse(stdout,) as { payload: Record<string, unknown>; };
			if (argv[0] === "user") {
				expect(plan.payload,).toMatchObject({ login: "probe", displayName: "Probe", },);
			} else {
				expect(plan.payload,).toMatchObject({ name: "conn", type: "PostgreSQL", },);
			}
		}
	});

	it("plans flow-zone organize from --file with the execution parser, never as an exact request", async () => {
		const dir = mkdtempSync(join(tmpdir(), "dss-organize-plan-",),);
		const requests: string[] = [];
		try {
			const file = join(dir, "zones.json",);
			writeFileSync(file, JSON.stringify({ zones: [{ name: "Raw", datasets: ["orders",], },], },),);
			await withCliServer((req, res,) => {
				requests.push(`${req.method} ${req.url}`,);
				sendJson(res, {},);
			}, async (url,) => {
				const env = cliEnv(url,);
				const { stdout, } = await dss([
					"flow-zone",
					"organize",
					"--file",
					file,
					"--sync",
					"--plan",
					"--project-key",
					"TEST",
				], { env, },);
				expect(JSON.parse(stdout,),).toMatchObject({
					plan: true,
					exact: false,
					reason: expect.stringContaining("depends on live DSS state",),
					payload: {
						zones: [{ name: "Raw", items: [{ objectType: "DATASET", objectId: "orders", },], },],
					},
				},);

				const invalid = await dssFailure([
					"flow-zone",
					"organize",
					"--data",
					'{"zones":"nope"}',
					"--plan",
					"--project-key",
					"TEST",
				], { env, },);
				expect(invalid.code,).toBe(1,);
				expect(JSON.parse(invalid.stdout,),).toMatchObject({ code: "validation_failed", },);

				const unreadable = await dssFailure([
					"flow-zone",
					"organize",
					"--file",
					join(dir, "missing.json",),
					"--plan",
					"--project-key",
					"TEST",
				], { env, },);
				expect(unreadable.code,).toBe(1,);
				expect(JSON.parse(unreadable.stdout,),).toMatchObject({ code: "validation_failed", },);
			},);
			expect(requests,).toEqual([],);
		} finally {
			rmSync(dir, { recursive: true, force: true, },);
		}
	});
});
