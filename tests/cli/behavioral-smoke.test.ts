import { describe, expect, it } from "bun:test";
import {
	cliEnv,
	dss,
	dssFailure,
	join,
	mkdirSync,
	readBody,
	readFileSync,
	realpathSync,
	rmSync,
	sendJson,
	statSync,
	tmpdir,
	withCliServer,
	writeFileSync,
} from "./_harness.js";

type CliWarningEvent = {
	type: "warning";
	warnings: Array<Record<string, unknown>>;
};

function parseCliWarningEvents(stderr: string): CliWarningEvent[] {
	return stderr
		.split(/\r?\n/u)
		.filter((line) => line.length > 0)
		.map((line) => JSON.parse(line) as { type?: unknown; warnings?: unknown })
		.filter(
			(event): event is CliWarningEvent =>
				event.type === "warning" && Array.isArray(event.warnings),
		);
}

describe("CLI command behavioral smoke coverage", () => {
	it("smokes project, flow-zone, and dataset command gaps", async () => {
		const datasetOut = join(tmpdir(), `dss-cli-dataset-download-${Date.now()}.csv`);
		let flowZoneUpdateBody: Record<string, unknown> | undefined;
		try {
			await withCliServer(
				async (req, res) => {
					const url = new URL(req.url ?? "/", "http://localhost");
					if (req.method === "GET" && url.pathname === "/public/api/projects/TEST/flow/graph/") {
						sendJson(res, { nodes: [], links: [] });
						return;
					}
					if (
						req.method === "GET" &&
						url.pathname === "/public/api/projects/TEST/flow/zones/zone-1/graph"
					) {
						sendJson(res, { zoneId: "zone-1", nodes: [] });
						return;
					}
					if (
						req.method === "GET" &&
						url.pathname === "/public/api/projects/TEST/flow/zones/zone-1"
					) {
						sendJson(res, {
							id: "zone-1",
							name: (flowZoneUpdateBody?.name as string | undefined) ?? "Zone 1",
							color: (flowZoneUpdateBody?.color as string | undefined) ?? "#2ab1ac",
							items: [],
						});
						return;
					}
					if (
						req.method === "PUT" &&
						url.pathname === "/public/api/projects/TEST/flow/zones/zone-1"
					) {
						flowZoneUpdateBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
						sendJson(res, { ok: true }, 204);
						return;
					}
					if (
						req.method === "DELETE" &&
						url.pathname === "/public/api/projects/TEST/flow/zones/zone-1"
					) {
						res.statusCode = 204;
						res.end();
						return;
					}
					if (
						req.method === "GET" &&
						url.pathname === "/public/api/projects/TEST/datasets/orders"
					) {
						sendJson(res, { name: "orders", type: "Filesystem", projectKey: "TEST" });
						return;
					}
					if (
						req.method === "GET" &&
						url.pathname === "/public/api/projects/TEST/datasets/orders/schema"
					) {
						sendJson(res, { columns: [{ name: "order_id", type: "string" }] });
						return;
					}
					if (
						req.method === "GET" &&
						url.pathname === "/public/api/projects/TEST/datasets/orders/data/"
					) {
						res.statusCode = 200;
						res.setHeader("Content-Type", "text/plain");
						res.end("order_id\nA1\n");
						return;
					}
					if (
						req.method === "GET" &&
						url.pathname === "/public/api/projects/TEST/datasets/orders/metadata"
					) {
						sendJson(res, { tags: ["agent-tested"] });
						return;
					}
					res.statusCode = 404;
					res.end(`unexpected ${req.method} ${url.pathname}`);
				},
				async (url) => {
					expect(JSON.parse((await dss(["project", "flow"], { env: cliEnv(url) })).stdout)).toEqual(
						{
							nodes: [],
							links: [],
						},
					);
					expect(
						JSON.parse((await dss(["flow-zone", "graph", "zone-1"], { env: cliEnv(url) })).stdout),
					).toEqual({ zoneId: "zone-1", nodes: [] });
					expect(
						JSON.parse(
							(
								await dss(["flow-zone", "update", "zone-1", "--name", "Zone 2"], {
									env: cliEnv(url),
								})
							).stdout,
						),
					).toHaveProperty("name", "Zone 2");
					expect(flowZoneUpdateBody).toMatchObject({ id: "zone-1", name: "Zone 2" });
					expect(
						JSON.parse((await dss(["flow-zone", "delete", "zone-1"], { env: cliEnv(url) })).stdout),
					).toEqual({ deleted: "zone-1", resource: "flow-zone" });
					expect(
						JSON.parse((await dss(["dataset", "get", "orders"], { env: cliEnv(url) })).stdout),
					).toHaveProperty("name", "orders");
					expect(
						JSON.parse((await dss(["dataset", "schema", "orders"], { env: cliEnv(url) })).stdout),
					).toEqual({ columns: [{ name: "order_id", type: "string" }] });
					expect(
						JSON.parse(
							(
								await dss(["dataset", "preview", "orders", "--max-rows", "1"], {
									env: cliEnv(url),
								})
							).stdout,
						),
					).toEqual({
						columns: [{ name: "order_id" }],
						rows: [["A1"]],
						rowCount: 1,
						truncated: false,
						limit: 1,
					});
					expect(
						JSON.parse((await dss(["dataset", "metadata", "orders"], { env: cliEnv(url) })).stdout),
					).toEqual({ tags: ["agent-tested"] });
					expect(
						JSON.parse(
							(
								await dss(["dataset", "download", "orders", "--output", datasetOut], {
									env: cliEnv(url),
								})
							).stdout,
						),
					).toMatchObject({ path: datasetOut, truncated: false });
					expect(readFileSync(datasetOut, "utf-8")).toBe("order_id\nA1\n");
				},
			);
		} finally {
			rmSync(datasetOut, { force: true });
		}
	}, 30_000);

	it("warns when dataset download writes to the current directory by default", async () => {
		const downloadDir = join(tmpdir(), `dss-cli-dataset-default-output-${Date.now()}`);
		mkdirSync(downloadDir, { recursive: true });
		const expectedPath = join(realpathSync(downloadDir), "orders.csv.gz");
		try {
			await withCliServer(
				(req, res) => {
					const url = new URL(req.url ?? "/", "http://localhost");
					expect(req.method).toBe("GET");
					expect(url.pathname).toBe("/public/api/projects/TEST/datasets/orders/data/");
					expect(url.searchParams.get("format")).toBe("tsv-excel-header");
					expect(url.searchParams.get("limit")).toBe("100001");
					res.statusCode = 200;
					res.setHeader("Content-Type", "text/plain");
					res.end("order_id\nA1\n");
				},
				async (url) => {
					const { stdout, stderr } = await dss(["dataset", "download", "orders"], {
						cwd: downloadDir,
						env: cliEnv(url),
					});
					expect(JSON.parse(stdout)).toMatchObject({
						path: expectedPath,
						rows: 1,
						truncated: false,
					});
					const warningEvents = parseCliWarningEvents(stderr);
					expect(warningEvents).toHaveLength(1);
					expect(warningEvents[0].warnings).toContainEqual(
						expect.objectContaining({
							code: "dataset_download_default_location",
							path: expectedPath,
						}),
					);
				},
			);
		} finally {
			rmSync(downloadDir, { force: true, recursive: true });
		}
	});

	it("does not warn about the default dataset download location when output is provided", async () => {
		const downloadDir = join(tmpdir(), `dss-cli-dataset-explicit-output-${Date.now()}`);
		mkdirSync(downloadDir, { recursive: true });
		const outputPath = join(downloadDir, "orders.csv");
		try {
			await withCliServer(
				(req, res) => {
					const url = new URL(req.url ?? "/", "http://localhost");
					expect(req.method).toBe("GET");
					expect(url.pathname).toBe("/public/api/projects/TEST/datasets/orders/data/");
					expect(url.searchParams.get("format")).toBe("tsv-excel-header");
					expect(url.searchParams.get("limit")).toBe("100001");
					res.statusCode = 200;
					res.setHeader("Content-Type", "text/plain");
					res.end("order_id\nA1\n");
				},
				async (url) => {
					const { stdout, stderr } = await dss(
						["dataset", "download", "orders", "--output", outputPath],
						{
							env: cliEnv(url),
						},
					);
					expect(JSON.parse(stdout)).toMatchObject({
						path: outputPath,
						rows: 1,
						truncated: false,
					});
					const warningCodes = parseCliWarningEvents(stderr)
						.flatMap((event) => event.warnings)
						.map((warning) => warning.code);
					expect(warningCodes).not.toContain("dataset_download_default_location");
				},
			);
		} finally {
			rmSync(downloadDir, { force: true, recursive: true });
		}
	});

	it("smokes dataset, recipe, job, scenario, and connection command gaps", async () => {
		const recipeOut = join(tmpdir(), `dss-cli-recipe-download-${Date.now()}.json`);
		let datasetCreateBody: Record<string, unknown> | undefined;
		let recipeCreateBody: Record<string, unknown> | undefined;
		let recipeUpdateBody: Record<string, unknown> | undefined;
		let scenarioCreateBody: Record<string, unknown> | undefined;
		let scenarioUpdateBody: Record<string, unknown> | undefined;
		const scenarioRunRequests: string[] = [];
		let scenarioDefinition: Record<string, unknown> = {
			id: "scenario-1",
			name: "Scenario 1",
			params: { steps: [] },
		};
		try {
			await withCliServer(
				async (req, res) => {
					const url = new URL(req.url ?? "/", "http://localhost");
					if (req.method === "POST" && url.pathname === "/public/api/projects/TEST/datasets/") {
						datasetCreateBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
						sendJson(res, { name: "new_orders", type: "Filesystem" });
						return;
					}
					if (req.method === "POST" && url.pathname === "/public/api/projects/TEST/recipes/") {
						recipeCreateBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
						// Documented creation receipt: the final unique recipe name.
						sendJson(res, { name: "compute_orders" });
						return;
					}
					if (
						req.method === "GET" &&
						url.pathname === "/public/api/projects/TEST/recipes/compute_orders"
					) {
						// Persist writes so the post-update read-back sees what DSS stored.
						sendJson(
							res,
							recipeUpdateBody ?? {
								recipe: { name: "compute_orders", type: "python", params: { old: true } },
							},
						);
						return;
					}
					if (
						req.method === "PUT" &&
						url.pathname === "/public/api/projects/TEST/recipes/compute_orders"
					) {
						recipeUpdateBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
						sendJson(res, { ok: true });
						return;
					}
					if (
						req.method === "DELETE" &&
						url.pathname === "/public/api/projects/TEST/recipes/compute_orders"
					) {
						res.statusCode = 204;
						res.end();
						return;
					}
					if (req.method === "GET" && url.pathname === "/public/api/projects/TEST/jobs/job-1/") {
						sendJson(res, {
							baseStatus: {
								def: { id: "job-1", type: "NON_RECURSIVE_FORCED_BUILD" },
								state: "DONE",
							},
						});
						return;
					}
					if (
						req.method === "POST" &&
						url.pathname === "/public/api/projects/TEST/jobs/job-1/abort/"
					) {
						sendJson(res, { ok: true }, 204);
						return;
					}
					if (req.method === "GET" && url.pathname === "/public/api/connections/get-names/") {
						sendJson(res, ["filesystem_managed"]);
						return;
					}
					if (
						req.method === "GET" &&
						url.pathname === "/public/api/projects/TEST/scenarios/scenario-1/"
					) {
						sendJson(res, scenarioDefinition);
						return;
					}
					if (req.method === "POST" && url.pathname === "/public/api/projects/TEST/scenarios/") {
						scenarioCreateBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
						sendJson(res, { ok: true }, 204);
						return;
					}
					if (
						req.method === "PUT" &&
						url.pathname === "/public/api/projects/TEST/scenarios/scenario-1/"
					) {
						scenarioUpdateBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
						scenarioDefinition = scenarioUpdateBody;
						sendJson(res, { ok: true }, 204);
						return;
					}
					if (
						req.method === "POST" &&
						url.pathname === "/public/api/projects/TEST/scenarios/scenario-1/run/"
					) {
						scenarioRunRequests.push(`${req.method} ${url.pathname}`);
						sendJson(res, { trigger: { id: "manual" }, runId: "run-1" });
						return;
					}
					if (
						req.method === "GET" &&
						url.pathname === "/public/api/projects/TEST/scenarios/scenario-1/get-run-for-trigger"
					) {
						scenarioRunRequests.push(`${req.method} ${url.pathname}${url.search}`);
						sendJson(res, {
							scenarioRun: { runId: "run-1", result: { outcome: "SUCCESS" } },
						});
						return;
					}
					if (
						req.method === "GET" &&
						url.pathname === "/public/api/projects/TEST/scenarios/scenario-1/light/"
					) {
						scenarioRunRequests.push(`${req.method} ${url.pathname}`);
						sendJson(res, {
							id: "scenario-1",
							running: false,
							lastRun: { runId: "run-1", outcome: "SUCCESS" },
						});
						return;
					}
					if (
						req.method === "DELETE" &&
						url.pathname === "/public/api/projects/TEST/scenarios/scenario-1/"
					) {
						res.statusCode = 204;
						res.end();
						return;
					}
					res.statusCode = 404;
					res.end(`unexpected ${req.method} ${url.pathname}`);
				},
				async (url) => {
					expect(
						JSON.parse(
							(
								await dss(
									[
										"dataset",
										"create",
										"--name",
										"new_orders",
										"--connection",
										"filesystem_managed",
										"--type",
										"Filesystem",
									],
									{ env: cliEnv(url) },
								)
							).stdout,
						),
					).toEqual({ created: "new_orders", resource: "dataset" });
					expect(datasetCreateBody).toMatchObject({
						name: "new_orders",
						type: "Filesystem",
						projectKey: "TEST",
					});

					expect(
						JSON.parse(
							(
								await dss(
									[
										"recipe",
										"create",
										"--type",
										"python",
										"--name",
										"compute_orders",
										"--input",
										"orders",
										"--output",
										"orders_out",
									],
									{ env: cliEnv(url) },
								)
							).stdout,
						),
					).toMatchObject({ recipeName: "compute_orders", type: "python" });
					expect(recipeCreateBody?.recipePrototype).toMatchObject({
						name: "compute_orders",
						type: "python",
						projectKey: "TEST",
					});

					expect(
						JSON.parse(
							(
								await dss(
									[
										"recipe",
										"update",
										"compute_orders",
										"--data",
										'{"recipe":{"params":{"new":true}}}',
									],
									{ env: cliEnv(url) },
								)
							).stdout,
						),
					).toEqual({ updated: "compute_orders", resource: "recipe" });
					expect((recipeUpdateBody?.recipe as Record<string, unknown>)?.params).toEqual({
						old: true,
						new: true,
					});

					expect(
						JSON.parse(
							(
								await dss(["recipe", "download", "compute_orders", "--output", recipeOut], {
									env: cliEnv(url),
								})
							).stdout,
						),
					).toBe(recipeOut);
					expect(JSON.parse(readFileSync(recipeOut, "utf-8"))).toHaveProperty(
						"recipe.name",
						"compute_orders",
					);

					expect(
						JSON.parse(
							(await dss(["recipe", "delete", "compute_orders"], { env: cliEnv(url) })).stdout,
						),
					).toEqual({ deleted: "compute_orders", resource: "recipe" });
					expect(
						JSON.parse((await dss(["job", "get", "job-1", "--full"], { env: cliEnv(url) })).stdout),
					).toHaveProperty("baseStatus.state", "DONE");
					expect(
						JSON.parse((await dss(["job", "get", "job-1"], { env: cliEnv(url) })).stdout),
					).toHaveProperty("state", "DONE");
					expect(
						JSON.parse((await dss(["job", "abort", "job-1"], { env: cliEnv(url) })).stdout),
					).toEqual({ aborted: "job-1", resource: "job" });
					expect(
						JSON.parse((await dss(["connection", "list"], { env: cliEnv(url) })).stdout),
					).toEqual(["filesystem_managed"]);

					expect(
						JSON.parse(
							(await dss(["connection", "list", "--type", "Filesystem"], { env: cliEnv(url) }))
								.stdout,
						),
					).toEqual(["filesystem_managed"]);
					expect(
						JSON.parse((await dss(["scenario", "get", "scenario-1"], { env: cliEnv(url) })).stdout),
					).toHaveProperty("id", "scenario-1");
					expect(
						JSON.parse(
							(await dss(["scenario", "create", "scenario-1", "Scenario 1"], { env: cliEnv(url) }))
								.stdout,
						),
					).toEqual({ created: "scenario-1", name: "Scenario 1", resource: "scenario" });
					// DSS keeps triggers and reporters at the top level, not under params.
					expect(scenarioCreateBody).toEqual({
						id: "scenario-1",
						name: "Scenario 1",
						projectKey: "TEST",
						type: "step_based",
						params: { steps: [] },
						triggers: [],
						reporters: [],
					});
					const scenarioUpdate = JSON.parse(
						(
							await dss(["scenario", "update", "scenario-1", "--data", '{"active":false}'], {
								env: cliEnv(url),
							})
						).stdout,
					) as Record<string, unknown>;
					expect(scenarioUpdate).toMatchObject({
						updated: "scenario-1",
						resource: "scenario",
						verified: true,
						changed: true,
					});
					expect(scenarioUpdate.changes).toEqual([
						{
							path: "active",
							before: undefined,
							after: false,
						},
					]);
					expect(scenarioUpdateBody).toMatchObject({ id: "scenario-1", active: false });
					expect(
						JSON.parse((await dss(["scenario", "run", "scenario-1"], { env: cliEnv(url) })).stdout),
					).toMatchObject({ triggerId: "manual", triggerRunId: "run-1", cancelled: false });
					expect(
						JSON.parse(
							(await dss(["scenario", "status", "scenario-1"], { env: cliEnv(url) })).stdout,
						),
					).toHaveProperty("lastRun.outcome", "SUCCESS");
					expect(
						JSON.parse(
							(
								await dss(["scenario", "run-and-wait", "scenario-1", "--timeout", "1000"], {
									env: cliEnv(url),
								})
							).stdout,
						),
					).toMatchObject({
						scenarioId: "scenario-1",
						runId: "run-1",
						success: true,
					});
					expect(scenarioRunRequests).toEqual([
						"POST /public/api/projects/TEST/scenarios/scenario-1/run/",
						"GET /public/api/projects/TEST/scenarios/scenario-1/light/",
						"POST /public/api/projects/TEST/scenarios/scenario-1/run/",
						"GET /public/api/projects/TEST/scenarios/scenario-1/get-run-for-trigger?triggerId=manual&triggerRunId=run-1",
					]);
					expect(
						JSON.parse(
							(await dss(["scenario", "delete", "scenario-1"], { env: cliEnv(url) })).stdout,
						),
					).toEqual({ deleted: "scenario-1", resource: "scenario" });
				},
			);
		} finally {
			rmSync(recipeOut, { force: true });
		}
	}, 45_000);

	it("smokes folder, code-env, and notebook command gaps", async () => {
		const uploadPath = join(tmpdir(), `dss-cli-folder-upload-${Date.now()}.txt`);
		const downloadPath = join(tmpdir(), `dss-cli-folder-download-${Date.now()}.txt`);
		const jupyterContent = {
			metadata: {},
			nbformat: 4,
			nbformat_minor: 5,
			cells: [
				{
					cell_type: "code",
					source: ["print(1)"],
					outputs: [{ text: "old" }],
					execution_count: 1,
				},
			],
		};
		const sqlContent = {
			connection: "filesystem_managed",
			cells: [{ id: "cell-1", type: "QUERY", code: "SELECT 1" }],
		};
		let codeEnvDefinitionBody: Record<string, unknown> | undefined;
		let savedJupyterBody: Record<string, unknown> | undefined;
		let clearOutputsRequested = false;
		let savedSqlBody: Record<string, unknown> | undefined;
		let clearSqlHistoryBody: Record<string, unknown> | undefined;
		try {
			writeFileSync(uploadPath, "upload body\n");
			await withCliServer(
				async (req, res) => {
					const url = new URL(req.url ?? "/", "http://localhost");
					if (
						req.method === "GET" &&
						url.pathname === "/public/api/projects/TEST/managedfolders/"
					) {
						sendJson(res, [{ id: "folder-1", name: "Folder 1", type: "Filesystem" }]);
						return;
					}
					if (
						req.method === "GET" &&
						url.pathname === "/public/api/projects/TEST/managedfolders/folder-1"
					) {
						sendJson(res, { id: "folder-1", name: "Folder 1", type: "Filesystem" });
						return;
					}
					if (
						req.method === "GET" &&
						url.pathname ===
							"/public/api/projects/TEST/managedfolders/folder-1/contents/%2Fremote.txt"
					) {
						res.statusCode = 200;
						res.setHeader("Content-Type", "text/plain");
						res.end("download body\n");
						return;
					}
					if (
						req.method === "POST" &&
						url.pathname ===
							"/public/api/projects/TEST/managedfolders/folder-1/contents/%2Fremote.txt"
					) {
						res.statusCode = 204;
						res.end();
						return;
					}
					if (
						req.method === "DELETE" &&
						url.pathname ===
							"/public/api/projects/TEST/managedfolders/folder-1/contents/%2Fremote.txt"
					) {
						res.statusCode = 204;
						res.end();
						return;
					}
					if (
						req.method === "GET" &&
						url.pathname === "/public/api/admin/code-envs/PYTHON/default_v1/"
					) {
						sendJson(res, {
							envName: "default_v1",
							envLang: "PYTHON",
							desc: { pythonInterpreter: "PYTHON311" },
							specPackageList: "openpyxl==3.1.5\npolars",
							actualPackageList: "openpyxl==3.1.5\npolars==1.40.1",
						});
						return;
					}
					if (
						req.method === "GET" &&
						url.pathname === "/public/api/admin/code-envs/PYTHON/default_v1"
					) {
						sendJson(res, { envName: "default_v1", envLang: "PYTHON", specPackageList: "polars" });
						return;
					}
					if (
						req.method === "PUT" &&
						url.pathname === "/public/api/admin/code-envs/PYTHON/default_v1"
					) {
						codeEnvDefinitionBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
						sendJson(res, { updated: true });
						return;
					}
					if (req.method === "GET" && url.pathname === "/public/api/admin/code-envs/usages") {
						sendJson(res, [{ envName: "default_v1", envLang: "PYTHON", usages: [] }]);
						return;
					}
					if (
						req.method === "GET" &&
						url.pathname === "/public/api/admin/code-envs/PYTHON/default_v1/usages"
					) {
						sendJson(res, [{ projectKey: "TEST" }]);
						return;
					}
					if (
						req.method === "GET" &&
						url.pathname === "/public/api/projects/TEST/jupyter-notebooks/notebook-1"
					) {
						sendJson(res, jupyterContent);
						return;
					}
					if (
						req.method === "PUT" &&
						url.pathname === "/public/api/projects/TEST/jupyter-notebooks/notebook-1"
					) {
						savedJupyterBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
						sendJson(res, { ok: true }, 204);
						return;
					}
					if (
						req.method === "DELETE" &&
						url.pathname === "/public/api/projects/TEST/jupyter-notebooks/notebook-1/outputs"
					) {
						clearOutputsRequested = true;
						res.statusCode = 204;
						res.end();
						return;
					}
					if (
						req.method === "DELETE" &&
						url.pathname === "/public/api/projects/TEST/jupyter-notebooks/notebook-1"
					) {
						res.statusCode = 204;
						res.end();
						return;
					}
					if (
						req.method === "GET" &&
						url.pathname === "/public/api/projects/TEST/jupyter-notebooks/notebook-1/sessions"
					) {
						sendJson(res, [{ sessionId: "session-1", notebookName: "notebook-1" }]);
						return;
					}
					if (
						req.method === "DELETE" &&
						url.pathname ===
							"/public/api/projects/TEST/jupyter-notebooks/notebook-1/sessions/session-1"
					) {
						res.statusCode = 204;
						res.end();
						return;
					}
					if (
						req.method === "GET" &&
						url.pathname === "/public/api/projects/TEST/sql-notebooks/sql-1"
					) {
						sendJson(res, sqlContent);
						return;
					}
					if (
						req.method === "PUT" &&
						url.pathname === "/public/api/projects/TEST/sql-notebooks/sql-1"
					) {
						savedSqlBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
						sendJson(res, { ok: true }, 204);
						return;
					}
					if (
						req.method === "DELETE" &&
						url.pathname === "/public/api/projects/TEST/sql-notebooks/sql-1"
					) {
						res.statusCode = 204;
						res.end();
						return;
					}
					if (
						req.method === "GET" &&
						url.pathname === "/public/api/projects/TEST/sql-notebooks/sql-1/history"
					) {
						sendJson(res, { "cell-1": [{ startedOn: 1 }] });
						return;
					}
					if (
						req.method === "POST" &&
						url.pathname === "/public/api/projects/TEST/sql-notebooks/sql-1/history/clear"
					) {
						clearSqlHistoryBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
						sendJson(res, { ok: true }, 204);
						return;
					}
					res.statusCode = 404;
					res.end(`unexpected ${req.method} ${url.pathname}`);
				},
				async (url) => {
					expect(
						JSON.parse((await dss(["folder", "get", "folder-1"], { env: cliEnv(url) })).stdout),
					).toHaveProperty("id", "folder-1");
					expect(
						JSON.parse(
							(
								await dss(["folder", "download", "folder-1", "/remote.txt", downloadPath], {
									env: cliEnv(url),
								})
							).stdout,
						),
					).toBe(downloadPath);
					expect(readFileSync(downloadPath, "utf-8")).toBe("download body\n");
					expect(
						JSON.parse(
							(
								await dss(["folder", "upload", "folder-1", "/remote.txt", uploadPath], {
									env: cliEnv(url),
								})
							).stdout,
						),
					).toEqual({
						uploaded: "/remote.txt",
						folder: "folder-1",
						localPath: uploadPath,
						resource: "folder",
					});
					expect(
						JSON.parse(
							(
								await dss(["folder", "delete-file", "folder-1", "/remote.txt"], {
									env: cliEnv(url),
								})
							).stdout,
						),
					).toEqual({ deleted: "/remote.txt", folder: "folder-1", resource: "folder" });

					expect(
						JSON.parse(
							(await dss(["code-env", "get", "PYTHON", "default_v1"], { env: cliEnv(url) })).stdout,
						),
					).toMatchObject({
						envName: "default_v1",
						envLang: "PYTHON",
						requestedPackages: ["openpyxl==3.1.5", "polars"],
					});
					expect(
						JSON.parse(
							(
								await dss(["code-env", "get-definition", "PYTHON", "default_v1"], {
									env: cliEnv(url),
								})
							).stdout,
						),
					).toHaveProperty("specPackageList", "polars");
					expect(
						JSON.parse(
							(
								await dss(
									[
										"code-env",
										"set-definition",
										"PYTHON",
										"default_v1",
										"--data",
										'{"envName":"default_v1","envLang":"PYTHON","specPackageList":"polars"}',
									],
									{ env: cliEnv(url) },
								)
							).stdout,
						),
					).toEqual({ updated: true });
					expect(codeEnvDefinitionBody).toHaveProperty("specPackageList", "polars");
					expect(
						JSON.parse((await dss(["code-env", "usages"], { env: cliEnv(url) })).stdout),
					).toEqual([{ envName: "default_v1", envLang: "PYTHON", usages: [] }]);
					expect(
						JSON.parse(
							(await dss(["code-env", "usages", "PYTHON", "default_v1"], { env: cliEnv(url) }))
								.stdout,
						),
					).toEqual([{ projectKey: "TEST" }]);

					expect(
						JSON.parse(
							(await dss(["notebook", "get-jupyter", "notebook-1"], { env: cliEnv(url) })).stdout,
						),
					).toHaveProperty("nbformat", 4);
					const saveJupyterResult = JSON.parse(
						(
							await dss(
								[
									"notebook",
									"save-jupyter",
									"notebook-1",
									"--data",
									JSON.stringify(jupyterContent),
								],
								{ env: cliEnv(url) },
							)
						).stdout,
					) as { saved?: string; resource?: string; created?: boolean; hash?: string };
					expect(saveJupyterResult.saved).toBe("notebook-1");
					expect(saveJupyterResult.resource).toBe("jupyter-notebook");
					// The notebook already existed in the mock, so the save updated it.
					expect(saveJupyterResult.created).toBe(false);
					expect(saveJupyterResult.hash).toMatch(/^[0-9a-f]{64}$/);
					expect(savedJupyterBody).toHaveProperty("nbformat", 4);
					expect(
						JSON.parse(
							(await dss(["notebook", "clear-jupyter-outputs", "notebook-1"], { env: cliEnv(url) }))
								.stdout,
						),
					).toEqual({ cleared: "notebook-1", resource: "jupyter-notebook" });
					// The clear is the official single DELETE of the outputs endpoint.
					expect(clearOutputsRequested).toBe(true);
					expect(
						JSON.parse(
							(await dss(["notebook", "sessions-jupyter", "notebook-1"], { env: cliEnv(url) }))
								.stdout,
						),
					).toEqual([{ sessionId: "session-1", notebookName: "notebook-1" }]);
					expect(
						JSON.parse(
							(
								await dss(["notebook", "unload-jupyter", "notebook-1", "session-1"], {
									env: cliEnv(url),
								})
							).stdout,
						),
					).toEqual({
						unloaded: "notebook-1",
						sessionId: "session-1",
						resource: "jupyter-notebook",
					});
					expect(
						JSON.parse(
							(await dss(["notebook", "delete-jupyter", "notebook-1"], { env: cliEnv(url) }))
								.stdout,
						),
					).toEqual({ deleted: "notebook-1", resource: "jupyter-notebook" });

					expect(
						JSON.parse((await dss(["notebook", "get-sql", "sql-1"], { env: cliEnv(url) })).stdout),
					).toHaveProperty("connection", "filesystem_managed");
					const saveSqlResult = JSON.parse(
						(
							await dss(["notebook", "save-sql", "sql-1", "--data", JSON.stringify(sqlContent)], {
								env: cliEnv(url),
							})
						).stdout,
					) as {
						saved?: string;
						requested?: string;
						resource?: string;
						created?: boolean;
						hash?: string;
					};
					expect(saveSqlResult.saved).toBe("sql-1");
					// The notebook already existed, so update keeps the same persisted id.
					expect(saveSqlResult.requested).toBe("sql-1");
					expect(saveSqlResult.resource).toBe("sql-notebook");
					expect(saveSqlResult.created).toBe(false);
					expect(saveSqlResult.hash).toMatch(/^[0-9a-f]{64}$/);
					expect(savedSqlBody).toHaveProperty("connection", "filesystem_managed");
					expect(
						JSON.parse(
							(await dss(["notebook", "history-sql", "sql-1"], { env: cliEnv(url) })).stdout,
						),
					).toHaveProperty("cell-1", [{ startedOn: 1 }]);
					// The request parameters are not a next state, so the preview is not a state diff.
					expect(
						JSON.parse(
							(
								await dss(
									[
										"notebook",
										"clear-sql-history",
										"sql-1",
										"--cell-id",
										"cell-1",
										"--retain",
										"2",
										"--dry-run",
									],
									{ env: cliEnv(url) },
								)
							).stdout,
						),
					).toMatchObject({
						dryRun: true,
						current: { "cell-1": [{ startedOn: 1 }] },
						request: { cellId: "cell-1", numRunsToRetain: 2 },
					});
					expect(
						JSON.parse(
							(
								await dss(
									[
										"notebook",
										"clear-sql-history",
										"sql-1",
										"--cell-id",
										"cell-1",
										"--retain",
										"2",
									],
									{ env: cliEnv(url) },
								)
							).stdout,
						),
					).toEqual({ cleared: "sql-1", resource: "sql-notebook" });
					expect(clearSqlHistoryBody).toEqual({ cellId: "cell-1", numRunsToRetain: 2 });
					expect(
						JSON.parse(
							(await dss(["notebook", "delete-sql", "sql-1"], { env: cliEnv(url) })).stdout,
						),
					).toEqual({ deleted: "sql-1", resource: "sql-notebook" });
				},
			);
		} finally {
			rmSync(uploadPath, { force: true });
			rmSync(downloadPath, { force: true });
		}
	}, 45_000);

	it("smokes wiki, dashboard, and insight commands", async () => {
		let wikiUpdateBody: Record<string, unknown> | undefined;
		let dashboardCreateBody: Record<string, unknown> | undefined;
		let dashboardUpdateBody: Record<string, unknown> | undefined;
		let dashboardCreateRequests = 0;
		let dashboardUpdateRequests = 0;
		let dashboardExportBody: Record<string, unknown> | undefined;
		const dashboardExportPath = join(tmpdir(), `dss-cli-dashboard-export-${Date.now()}.pdf`);
		let dashboardName = "Dashboard 1";
		let dashboardListed = true;
		const validDashboardPages = [
			{
				id: "overview",
				grid: {
					tiles: [
						{
							tileType: "INSIGHT",
							insightId: "dashboard-insight",
							targetInsightId: "dashboard-insight",
						},
						{
							tileType: "TEXT",
							insightId: null,
							targetInsightId: null,
						},
					],
				},
			},
		];
		let insightName = "Insight 1";
		let insightCreateBody: Record<string, unknown> | undefined;
		let insightUpdateBody: Record<string, unknown> | undefined;

		await withCliServer(
			async (req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				if (req.method === "GET" && url.pathname === "/public/api/projects/TEST/wiki/") {
					sendJson(res, { projectKey: "TEST", taxonomy: [{ id: "article-1", children: [] }] });
					return;
				}
				if (req.method === "GET" && url.pathname === "/public/api/projects/TEST/wiki/article-1") {
					sendJson(res, {
						article: { id: "article-1", name: "Article 1", projectKey: "TEST" },
						payload: "old",
					});
					return;
				}
				if (req.method === "POST" && url.pathname === "/public/api/projects/TEST/wiki/") {
					const body = JSON.parse(await readBody(req)) as Record<string, unknown>;
					sendJson(res, { article: { id: "article-2", name: body.name, projectKey: "TEST" } });
					return;
				}
				if (req.method === "GET" && url.pathname === "/public/api/projects/TEST/wiki/article-2") {
					sendJson(res, {
						article: { id: "article-2", name: "Created", projectKey: "TEST" },
						payload: "created",
					});
					return;
				}
				if (req.method === "PUT" && url.pathname === "/public/api/projects/TEST/wiki/article-1") {
					wikiUpdateBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					sendJson(res, wikiUpdateBody);
					return;
				}
				if (req.method === "PUT" && url.pathname === "/public/api/projects/TEST/wiki/article-2") {
					const body = JSON.parse(await readBody(req)) as Record<string, unknown>;
					sendJson(res, body);
					return;
				}
				if (
					req.method === "DELETE" &&
					url.pathname === "/public/api/projects/TEST/wiki/article-1"
				) {
					res.statusCode = 204;
					res.end();
					return;
				}
				if (req.method === "GET" && url.pathname === "/public/api/projects/TEST/dashboards/") {
					sendJson(res, [{ id: "dash-1", name: "Dashboard 1", projectKey: "TEST", listed: true }]);
					return;
				}
				if (
					req.method === "GET" &&
					url.pathname === "/public/api/projects/TEST/dashboards/dash-1/"
				) {
					sendJson(res, {
						id: "dash-1",
						name: dashboardName,
						projectKey: "TEST",
						listed: dashboardListed,
						pages: validDashboardPages,
					});
					return;
				}
				if (req.method === "POST" && url.pathname === "/public/api/projects/TEST/dashboards/") {
					dashboardCreateRequests += 1;
					dashboardCreateBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					sendJson(res, { id: "dash-2" });
					return;
				}
				if (
					req.method === "GET" &&
					url.pathname === "/public/api/projects/TEST/dashboards/dash-2/"
				) {
					sendJson(res, {
						id: "dash-2",
						name: "Created dashboard",
						projectKey: "TEST",
						listed: false,
						pages: validDashboardPages,
					});
					return;
				}
				if (
					req.method === "PUT" &&
					url.pathname === "/public/api/projects/TEST/dashboards/dash-1/"
				) {
					dashboardUpdateRequests += 1;
					dashboardUpdateBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					dashboardName = dashboardUpdateBody.name as string;
					dashboardListed = dashboardUpdateBody.listed as boolean;
					sendJson(res, {
						name: dashboardName,
						listed: dashboardListed,
						pages: dashboardUpdateBody.pages,
					});
					return;
				}
				if (
					req.method === "POST" &&
					url.pathname === "/public/api/projects/TEST/dashboards/dash-1/actions/export"
				) {
					dashboardExportBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					res.statusCode = 200;
					if (dashboardExportBody.paperSize === "HTML") {
						res.setHeader("content-type", "text/html");
						res.end("<html>renderer unavailable</html>");
					} else {
						res.setHeader("content-type", "application/pdf");
						res.end("%PDF-1.7\nrendered dashboard\n%%EOF");
					}
					return;
				}
				if (
					req.method === "DELETE" &&
					url.pathname === "/public/api/projects/TEST/dashboards/dash-1/"
				) {
					res.statusCode = 204;
					res.end();
					return;
				}
				if (
					req.method === "GET" &&
					url.pathname === "/public/api/projects/TEST/insights/dashboard-insight/"
				) {
					sendJson(res, {
						id: "dashboard-insight",
						name: "Orders table",
						type: "dataset_table",
						projectKey: "TEST",
						params: { datasetSmartName: "OTHER.orders" },
					});
					return;
				}
				if (
					req.method === "GET" &&
					url.pathname === "/public/api/projects/TEST/insights/stale-dataset/"
				) {
					sendJson(res, {
						id: "stale-dataset",
						name: "Missing table",
						type: "dataset_table",
						projectKey: "TEST",
						params: { datasetSmartName: "missing_dataset" },
					});
					return;
				}
				if (
					req.method === "GET" &&
					url.pathname === "/public/api/projects/TEST/insights/missing-insight/"
				) {
					sendJson(res, { message: "missing" }, 404);
					return;
				}
				if (
					req.method === "GET" &&
					url.pathname === "/public/api/projects/OTHER/datasets/orders/"
				) {
					sendJson(res, { name: "orders", projectKey: "OTHER", type: "UploadedFiles" });
					return;
				}
				if (
					req.method === "GET" &&
					url.pathname === "/public/api/projects/TEST/datasets/missing_dataset/"
				) {
					sendJson(res, { message: "missing" }, 404);
					return;
				}
				if (req.method === "GET" && url.pathname === "/public/api/projects/TEST/insights/") {
					sendJson(res, [
						{ id: "insight-1", name: insightName, type: "chart", projectKey: "TEST" },
					]);
					return;
				}
				if (
					req.method === "GET" &&
					url.pathname === "/public/api/projects/TEST/insights/insight-1/"
				) {
					sendJson(res, {
						id: "insight-1",
						name: insightName,
						type: "chart",
						projectKey: "TEST",
						params: {},
					});
					return;
				}
				if (req.method === "POST" && url.pathname === "/public/api/projects/TEST/insights/") {
					insightCreateBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					sendJson(res, { id: "insight-2" });
					return;
				}
				if (
					req.method === "GET" &&
					url.pathname === "/public/api/projects/TEST/insights/insight-2/"
				) {
					sendJson(res, {
						id: "insight-2",
						name: "Created insight",
						type: "chart",
						projectKey: "TEST",
						params: {},
					});
					return;
				}
				if (
					req.method === "POST" &&
					url.pathname === "/public/api/projects/TEST/insights/insight-1/"
				) {
					insightUpdateBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					const insight = insightUpdateBody.insight as { name?: string };
					insightName = insight.name ?? insightName;
					sendJson(res, { id: "insight-1" });
					return;
				}
				if (
					req.method === "DELETE" &&
					url.pathname === "/public/api/projects/TEST/insights/insight-1/"
				) {
					res.statusCode = 204;
					res.end();
					return;
				}
				res.statusCode = 404;
				res.end(`unexpected ${req.method} ${url.pathname}`);
			},
			async (url) => {
				expect(
					JSON.parse((await dss(["wiki", "settings"], { env: cliEnv(url) })).stdout),
				).toHaveProperty("projectKey", "TEST");
				expect(JSON.parse((await dss(["wiki", "list"], { env: cliEnv(url) })).stdout)).toHaveLength(
					1,
				);
				expect(
					JSON.parse((await dss(["wiki", "get", "article-1"], { env: cliEnv(url) })).stdout),
				).toHaveProperty("payload", "old");

				const wikiCreateDryRun = JSON.parse(
					(
						await dss(
							["wiki", "create", "--name", "Dry run", "--content", "preview", "--dry-run"],
							{
								env: cliEnv(url),
							},
						)
					).stdout,
				) as Record<string, unknown>;
				expect(wikiCreateDryRun).toMatchObject({
					dryRun: true,
					action: "create",
					resource: "wiki",
					name: "Dry run",
					payload: { name: "Dry run", content: "preview" },
				});
				expect(
					JSON.parse(
						(
							await dss(["wiki", "create", "--name", "Created", "--content", "created"], {
								env: cliEnv(url),
							})
						).stdout,
					),
				).toHaveProperty("article.id", "article-2");

				const wikiUpdateDryRun = JSON.parse(
					(
						await dss(
							[
								"wiki",
								"update",
								"article-1",
								"--name",
								"Dry Updated",
								"--content",
								"dry",
								"--dry-run",
							],
							{
								env: cliEnv(url),
							},
						)
					).stdout,
				) as { changes?: unknown[] };
				expect(wikiUpdateDryRun.changes).toEqual(
					expect.arrayContaining([
						{ path: "payload", before: "old", after: "dry" },
						expect.objectContaining({ path: "article.name", after: "Dry Updated" }),
					]),
				);
				expect(
					JSON.parse(
						(
							await dss(["wiki", "update", "article-1", "--name", "Updated", "--content", "new"], {
								env: cliEnv(url),
							})
						).stdout,
					),
				).toHaveProperty("payload", "new");
				expect(wikiUpdateBody?.article).toMatchObject({ id: "article-1", name: "Updated" });

				const wikiDeleteDryRun = JSON.parse(
					(await dss(["wiki", "delete", "article-1", "--dry-run"], { env: cliEnv(url) })).stdout,
				) as Record<string, unknown>;
				expect(wikiDeleteDryRun).toMatchObject({
					dryRun: true,
					action: "delete",
					resource: "wiki",
					article: "article-1",
				});
				expect(
					JSON.parse((await dss(["wiki", "delete", "article-1"], { env: cliEnv(url) })).stdout),
				).toEqual({ deleted: "article-1", resource: "wiki" });

				expect(
					JSON.parse((await dss(["dashboard", "list"], { env: cliEnv(url) })).stdout),
				).toHaveLength(1);
				expect(
					JSON.parse((await dss(["dashboard", "get", "dash-1"], { env: cliEnv(url) })).stdout),
				).toHaveProperty("name", "Dashboard 1");

				const dashboardExport = JSON.parse(
					(
						await dss(
							[
								"dashboard",
								"export",
								"dash-1",
								"--output",
								dashboardExportPath,
								"--paper-size",
								"CustomSize",
								"--orientation",
								"landscape",
								"--slide-index",
								"0",
							],
							{ env: cliEnv(url) },
						)
					).stdout,
				) as Record<string, unknown>;
				expect(dashboardExport).toMatchObject({
					path: dashboardExportPath,
					contentType: "application/pdf",
					dashboardId: "dash-1",
					paperSize: "CustomSize",
					orientation: "LANDSCAPE",
					fileType: "PDF",
					slideIndex: 0,
				});
				expect(dashboardExportBody).toEqual({
					paperSize: "CustomSize",
					orientation: "LANDSCAPE",
					fileType: "PDF",
					slideIndex: 0,
				});
				expect(readFileSync(dashboardExportPath, "utf8")).toContain("rendered dashboard");
				rmSync(dashboardExportPath, { force: true });

				const invalidExport = await dssFailure(
					[
						"dashboard",
						"export",
						"dash-1",
						"--output",
						dashboardExportPath,
						"--paper-size",
						"HTML",
					],
					{ env: cliEnv(url) },
				);
				expect(invalidExport.code).toBe(1);
				expect(invalidExport.stderr).toBe("");
				expect(invalidExport.stdout).toContain("DSS dashboard export did not return a PDF.");
				expect(() => statSync(dashboardExportPath)).toThrow();

				const dashboardCreateDryRun = JSON.parse(
					(
						await dss(
							["dashboard", "create", "--name", "Dry dashboard", "--listed", "true", "--dry-run"],
							{ env: cliEnv(url) },
						)
					).stdout,
				) as Record<string, unknown>;
				expect(dashboardCreateDryRun).toMatchObject({
					dryRun: true,
					action: "create",
					resource: "dashboard",
					name: "Dry dashboard",
					payload: { pages: [], name: "Dry dashboard", listed: true },
				});
				const missingInsightPages = [
					{
						grid: {
							tiles: [
								{
									tileType: "INSIGHT",
									insightId: "missing-insight",
									targetInsightId: "missing-insight",
								},
							],
						},
					},
				];
				const missingInsightCreate = await dssFailure(
					[
						"dashboard",
						"create",
						"--data",
						JSON.stringify({ name: "Broken insight dashboard", pages: missingInsightPages }),
					],
					{ env: cliEnv(url) },
				);
				expect(missingInsightCreate.code).toBe(1);
				expect(missingInsightCreate.stderr).toBe("");
				expect(missingInsightCreate.stdout).toContain(
					"Dashboard references missing insight missing-insight.",
				);
				expect(dashboardCreateRequests).toBe(0);

				const missingDatasetPages = [
					{
						grid: {
							tiles: [
								{
									tileType: "INSIGHT",
									insightId: "stale-dataset",
									targetInsightId: "stale-dataset",
								},
							],
						},
					},
				];
				const missingDatasetCreate = await dssFailure(
					[
						"dashboard",
						"create",
						"--data",
						JSON.stringify({ name: "Broken dataset dashboard", pages: missingDatasetPages }),
					],
					{ env: cliEnv(url) },
				);
				expect(missingDatasetCreate.code).toBe(1);
				expect(missingDatasetCreate.stderr).toBe("");
				expect(missingDatasetCreate.stdout).toContain(
					"Dashboard insight references missing dataset missing_dataset.",
				);
				expect(dashboardCreateRequests).toBe(0);

				expect(
					JSON.parse(
						(
							await dss(
								[
									"dashboard",
									"create",
									"--data",
									JSON.stringify({ name: "Created dashboard", pages: validDashboardPages }),
									"--listed",
									"false",
								],
								{ env: cliEnv(url) },
							)
						).stdout,
					),
				).toMatchObject({ id: "dash-2", name: "Created dashboard", listed: false });
				expect(dashboardCreateBody).toEqual({
					pages: validDashboardPages,
					name: "Created dashboard",
					listed: false,
				});
				expect(dashboardCreateRequests).toBe(1);

				const missingInsightUpdate = await dssFailure(
					[
						"dashboard",
						"update",
						"dash-1",
						"--data",
						JSON.stringify({ pages: missingInsightPages }),
					],
					{ env: cliEnv(url) },
				);
				expect(missingInsightUpdate.code).toBe(1);
				expect(missingInsightUpdate.stderr).toBe("");
				expect(missingInsightUpdate.stdout).toContain(
					"Dashboard references missing insight missing-insight.",
				);
				expect(dashboardUpdateRequests).toBe(0);

				const missingDatasetUpdate = await dssFailure(
					[
						"dashboard",
						"update",
						"dash-1",
						"--data",
						JSON.stringify({ pages: missingDatasetPages }),
					],
					{ env: cliEnv(url) },
				);
				expect(missingDatasetUpdate.code).toBe(1);
				expect(missingDatasetUpdate.stderr).toBe("");
				expect(missingDatasetUpdate.stdout).toContain(
					"Dashboard insight references missing dataset missing_dataset.",
				);
				expect(dashboardUpdateRequests).toBe(0);

				const mismatchedInsightPages = [
					{
						grid: {
							tiles: [
								{
									tileType: "INSIGHT",
									insightId: "dashboard-insight",
									targetInsightId: "different-insight",
								},
							],
						},
					},
				];
				const mismatchedInsightUpdate = await dssFailure(
					[
						"dashboard",
						"update",
						"dash-1",
						"--data",
						JSON.stringify({ pages: mismatchedInsightPages }),
					],
					{ env: cliEnv(url) },
				);
				expect(mismatchedInsightUpdate.code).toBe(1);
				expect(mismatchedInsightUpdate.stderr).toBe("");
				expect(mismatchedInsightUpdate.stdout).toContain(
					"has mismatched insightId and targetInsightId.",
				);
				expect(dashboardUpdateRequests).toBe(0);

				const dashboardUpdateDryRun = JSON.parse(
					(
						await dss(["dashboard", "update", "dash-1", "--listed", "false", "--dry-run"], {
							env: cliEnv(url),
						})
					).stdout,
				) as { changes?: unknown[] };
				expect(dashboardUpdateDryRun.changes).toEqual([
					{
						path: "listed",
						before: true,
						after: false,
					},
				]);
				expect(
					JSON.parse(
						(
							await dss(
								[
									"dashboard",
									"update",
									"dash-1",
									"--name",
									"Updated dashboard",
									"--listed",
									"false",
								],
								{ env: cliEnv(url) },
							)
						).stdout,
					),
				).toMatchObject({ name: "Updated dashboard", listed: false });
				expect(dashboardUpdateBody).toMatchObject({
					id: "dash-1",
					name: "Updated dashboard",
					listed: false,
				});
				expect(dashboardUpdateRequests).toBe(1);

				const dashboardDeleteDryRun = JSON.parse(
					(await dss(["dashboard", "delete", "dash-1", "--dry-run"], { env: cliEnv(url) })).stdout,
				) as Record<string, unknown>;
				expect(dashboardDeleteDryRun).toMatchObject({
					dryRun: true,
					action: "delete",
					resource: "dashboard",
					id: "dash-1",
				});
				expect(
					JSON.parse((await dss(["dashboard", "delete", "dash-1"], { env: cliEnv(url) })).stdout),
				).toEqual({ deleted: "dash-1", resource: "dashboard" });

				expect(
					JSON.parse((await dss(["insight", "list"], { env: cliEnv(url) })).stdout),
				).toHaveLength(1);
				expect(
					JSON.parse((await dss(["insight", "get", "insight-1"], { env: cliEnv(url) })).stdout),
				).toHaveProperty("type", "chart");
				const chartParams = { datasetSmartName: "orders", def: { type: "grouped_columns" } };
				const insightCreateDryRun = JSON.parse(
					(
						await dss(
							[
								"insight",
								"create",
								"--name",
								"Dry insight",
								"--type",
								"chart",
								"--params",
								JSON.stringify(chartParams),
								"--dry-run",
							],
							{
								env: cliEnv(url),
							},
						)
					).stdout,
				) as { payload?: { name?: string; type?: string } };
				expect(insightCreateDryRun.payload).toMatchObject({
					name: "Dry insight",
					type: "chart",
					params: chartParams,
				});
				expect(
					JSON.parse(
						(
							await dss(
								[
									"insight",
									"create",
									"--name",
									"Created insight",
									"--type",
									"chart",
									"--params",
									JSON.stringify(chartParams),
								],
								{
									env: cliEnv(url),
								},
							)
						).stdout,
					),
				).toHaveProperty("id", "insight-2");
				expect(insightCreateBody?.insightPrototype).toMatchObject({
					name: "Created insight",
					type: "chart",
					params: chartParams,
				});

				const insightUpdateDryRun = JSON.parse(
					(
						await dss(
							["insight", "update", "insight-1", "--name", "Dry insight update", "--dry-run"],
							{
								env: cliEnv(url),
							},
						)
					).stdout,
				) as { changes?: unknown[] };
				expect(insightUpdateDryRun.changes).toEqual([
					{ path: "name", before: "Insight 1", after: "Dry insight update" },
				]);
				expect(
					JSON.parse(
						(
							await dss(["insight", "update", "insight-1", "--name", "Updated insight"], {
								env: cliEnv(url),
							})
						).stdout,
					),
				).toHaveProperty("name", "Updated insight");
				expect(insightUpdateBody?.insight).toMatchObject({
					id: "insight-1",
					name: "Updated insight",
				});

				const insightDeleteDryRun = JSON.parse(
					(await dss(["insight", "delete", "insight-1", "--dry-run"], { env: cliEnv(url) })).stdout,
				) as Record<string, unknown>;
				expect(insightDeleteDryRun).toMatchObject({
					dryRun: true,
					action: "delete",
					resource: "insight",
					id: "insight-1",
				});
				expect(
					JSON.parse((await dss(["insight", "delete", "insight-1"], { env: cliEnv(url) })).stdout),
				).toEqual({ deleted: "insight-1", resource: "insight" });
			},
		);
	}, 45_000);

	it("smokes data quality commands", async () => {
		let ruleName = "Has rows";
		let createRuleBody: Record<string, unknown> | undefined;
		let updateRuleBody: Record<string, unknown> | undefined;

		await withCliServer(
			async (req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				if (
					req.method === "GET" &&
					url.pathname === "/public/api/projects/TEST/datasets/orders/data-quality/rules"
				) {
					sendJson(res, {
						monitor: {},
						displayedState: {},
						checks: [{ id: "rule-1", displayName: ruleName, type: "RecordCountInRangeRule" }],
					});
					return;
				}
				if (
					req.method === "GET" &&
					url.pathname ===
						"/public/api/projects/TEST/datasets/orders/data-quality/status-by-partition" &&
					!url.searchParams.has("includeAllPartitions")
				) {
					sendJson(res, { outcome: "SUCCESS", enabled: true });
					return;
				}
				if (
					req.method === "POST" &&
					url.pathname === "/public/api/projects/TEST/datasets/orders/data-quality/rules"
				) {
					createRuleBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					sendJson(res, { ...createRuleBody, id: "rule-2" });
					return;
				}
				if (
					req.method === "PUT" &&
					url.pathname === "/public/api/projects/TEST/datasets/orders/data-quality/rules/rule-1"
				) {
					updateRuleBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					ruleName =
						typeof updateRuleBody.displayName === "string" ? updateRuleBody.displayName : ruleName;
					res.statusCode = 204;
					res.end();
					return;
				}
				if (
					req.method === "DELETE" &&
					url.pathname === "/public/api/projects/TEST/datasets/orders/data-quality/rules/rule-1"
				) {
					expect(url.searchParams.get("ruleId")).toBe("rule-1");
					res.statusCode = 204;
					res.end();
					return;
				}
				if (
					req.method === "GET" &&
					url.pathname ===
						"/public/api/projects/TEST/datasets/orders/data-quality/status-by-partition"
				) {
					sendJson(res, { NP: { status: "OK" } });
					return;
				}
				if (
					req.method === "GET" &&
					url.pathname ===
						"/public/api/projects/TEST/datasets/orders/data-quality/last-rules-result"
				) {
					sendJson(res, [{ id: "rule-1", outcome: "OK" }]);
					return;
				}
				if (
					req.method === "GET" &&
					url.pathname === "/public/api/projects/TEST/datasets/orders/data-quality/rules-history"
				) {
					sendJson(res, [{ id: "rule-1", outcome: "OK" }]);
					return;
				}
				if (
					req.method === "GET" &&
					url.pathname === "/public/api/projects/TEST/data-quality/status"
				) {
					expect(url.searchParams.get("onlyMonitored")).toBe("false");
					sendJson(res, { orders: { outcome: "SUCCESS" } });
					return;
				}
				if (
					req.method === "GET" &&
					url.pathname === "/public/api/projects/TEST/data-quality/timeline"
				) {
					expect(url.searchParams.get("minTimestamp")).toBe("1714521600000");
					sendJson(res, [{ day: "2026-05-01", currentOutcome: "SUCCESS" }]);
					return;
				}
				if (
					req.method === "POST" &&
					url.pathname ===
						"/public/api/projects/TEST/datasets/orders/data-quality/actions/compute-rules"
				) {
					sendJson(res, { jobId: "job-1" });
					return;
				}
				if (req.method === "GET" && url.pathname === "/public/api/futures/job-1") {
					sendJson(res, {
						jobId: "job-1",
						hasResult: true,
						alive: false,
						result: { outcome: "SUCCESS" },
					});
					return;
				}
				if (req.method === "DELETE" && url.pathname === "/public/api/futures/job-1") {
					res.statusCode = 204;
					res.end();
					return;
				}
				res.statusCode = 404;
				res.end(`unexpected ${req.method} ${url.pathname}`);
			},
			async (url) => {
				expect(
					JSON.parse((await dss(["data-quality", "rules", "orders"], { env: cliEnv(url) })).stdout),
				).toHaveLength(1);
				expect(
					JSON.parse(
						(await dss(["data-quality", "get-rule", "orders", "rule-1"], { env: cliEnv(url) }))
							.stdout,
					),
				).toHaveProperty("displayName", "Has rows");

				expect(
					JSON.parse(
						(await dss(["data-quality", "status", "orders"], { env: cliEnv(url) })).stdout,
					),
				).toHaveProperty("outcome", "SUCCESS");

				const createDryRun = JSON.parse(
					(
						await dss(
							[
								"data-quality",
								"create-rule",
								"orders",
								"--data",
								'{"type":"RecordCountInRangeRule","displayName":"New rule"}',
								"--dry-run",
							],
							{ env: cliEnv(url) },
						)
					).stdout,
				) as Record<string, unknown>;
				expect(createDryRun).toMatchObject({
					dryRun: true,
					action: "create-rule",
					dataset: "orders",
				});
				expect(
					JSON.parse(
						(
							await dss(
								[
									"data-quality",
									"create-rule",
									"orders",
									"--data",
									'{"type":"RecordCountInRangeRule","displayName":"New rule"}',
								],
								{ env: cliEnv(url) },
							)
						).stdout,
					),
				).toHaveProperty("id", "rule-2");
				expect(createRuleBody).toMatchObject({
					type: "RecordCountInRangeRule",
					displayName: "New rule",
				});

				const updateDryRun = JSON.parse(
					(
						await dss(
							[
								"data-quality",
								"update-rule",
								"orders",
								"rule-1",
								"--data",
								'{"displayName":"Dry rule"}',
								"--dry-run",
							],
							{ env: cliEnv(url) },
						)
					).stdout,
				) as { changes?: unknown[]; current?: unknown; next?: unknown };
				expect(updateDryRun.changes).toEqual([
					{
						path: "displayName",
						before: "Has rows",
						after: "Dry rule",
					},
				]);
				expect(updateDryRun).not.toHaveProperty("current");
				expect(updateDryRun).not.toHaveProperty("next");
				expect(
					JSON.parse(
						(
							await dss(
								[
									"data-quality",
									"update-rule",
									"orders",
									"rule-1",
									"--data",
									'{"displayName":"Updated rule"}',
								],
								{ env: cliEnv(url) },
							)
						).stdout,
					),
				).toHaveProperty("displayName", "Updated rule");
				expect(updateRuleBody).toMatchObject({ id: "rule-1", displayName: "Updated rule" });

				const deleteDryRun = JSON.parse(
					(
						await dss(["data-quality", "delete-rule", "orders", "rule-1", "--dry-run"], {
							env: cliEnv(url),
						})
					).stdout,
				) as Record<string, unknown>;
				expect(deleteDryRun).toMatchObject({
					dryRun: true,
					action: "delete-rule",
					ruleId: "rule-1",
				});
				expect(
					JSON.parse(
						(await dss(["data-quality", "delete-rule", "orders", "rule-1"], { env: cliEnv(url) }))
							.stdout,
					),
				).toEqual({ deleted: "rule-1", dataset: "orders", resource: "data-quality" });

				expect(
					JSON.parse(
						(
							await dss(
								["data-quality", "status-by-partition", "orders", "--include-all-partitions"],
								{
									env: cliEnv(url),
								},
							)
						).stdout,
					),
				).toHaveProperty("NP.status", "OK");
				expect(
					JSON.parse(
						(await dss(["data-quality", "last-results", "orders"], { env: cliEnv(url) })).stdout,
					),
				).toHaveLength(1);
				expect(
					JSON.parse(
						(await dss(["data-quality", "history", "orders"], { env: cliEnv(url) })).stdout,
					),
				).toHaveLength(1);
				expect(
					JSON.parse(
						(
							await dss(["data-quality", "project-status", "--only-monitored", "false"], {
								env: cliEnv(url),
							})
						).stdout,
					),
				).toHaveProperty("orders.outcome", "SUCCESS");
				expect(
					JSON.parse(
						(
							await dss(["data-quality", "project-timeline", "--min-timestamp", "1714521600000"], {
								env: cliEnv(url),
							})
						).stdout,
					),
				).toHaveLength(1);
				expect(
					JSON.parse(
						(await dss(["data-quality", "compute", "orders", "--dry-run"], { env: cliEnv(url) }))
							.stdout,
					),
				).toMatchObject({ dryRun: true, action: "compute", dataset: "orders" });
				expect(
					JSON.parse(
						(await dss(["data-quality", "compute", "orders"], { env: cliEnv(url) })).stdout,
					),
				).toHaveProperty("jobId", "job-1");
				expect(
					JSON.parse(
						(
							await dss(["data-quality", "compute", "orders", "--wait", "--poll-interval", "1"], {
								env: cliEnv(url),
							})
						).stdout,
					),
				).toMatchObject({ futureId: "job-1", success: true, result: { outcome: "SUCCESS" } });
				expect(
					JSON.parse((await dss(["future", "peek", "job-1"], { env: cliEnv(url) })).stdout),
				).toHaveProperty("result.outcome", "SUCCESS");
				expect(
					JSON.parse(
						(await dss(["future", "wait", "job-1", "--poll-interval", "1"], { env: cliEnv(url) }))
							.stdout,
					),
				).toHaveProperty("success", true);
				expect(
					JSON.parse(
						(await dss(["future", "abort", "job-1", "--dry-run"], { env: cliEnv(url) })).stdout,
					),
				).toMatchObject({
					plannedAndDryRun: true,
					action: "abort",
					resource: "future",
					id: "job-1",
				});
				expect(
					JSON.parse((await dss(["future", "abort", "job-1"], { env: cliEnv(url) })).stdout),
				).toEqual({ aborted: "job-1", resource: "future" });
			},
		);
	}, 30_000);
});
