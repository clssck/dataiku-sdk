import { expect, it } from "bun:test";
import { mkdtempSync, rmdirSync } from "node:fs";
import { dss, join, readBody, sendJson, tmpdir, withCliServer } from "./_harness.js";

// Discovery examples are literal argv, not shell programs. Preserve spaces and
// JSON inside quotes without evaluating shell substitutions or operators.
function exampleArgv(example: string): string[] {
	const words = example.match(/(?:[^\s'"]|'[^']*'|"[^"]*")+/g);
	if (words?.shift() !== "dss") throw new Error(`Not a dss example: ${example}`);
	return words.map((word) =>
		word.replace(/'([^']*)'|"([^"]*)"/g, (_, single, double) => single ?? double),
	);
}

it("runs the discovered dataset-table and dashboard examples in the same project", async () => {
	const project = "/public/api/projects/ANALYTICS";
	const insightPath = `${project}/insights/`;
	const dashboardPath = `${project}/dashboards/`;
	const datasetPath = `${project}/datasets/orders/`;
	const insightId = "orders-table-8Yq";
	const dashboardId = "orders-board-2Ns";
	const requests: string[] = [];
	let insight: Record<string, unknown> | undefined;
	let dashboard: Record<string, unknown> | undefined;
	const configDir = mkdtempSync(join(tmpdir(), "dss-dashboard-examples-"));
	try {
		await withCliServer(
			async (req, res) => {
				const request = `${req.method} ${req.url}`;
				requests.push(request);
				switch (request) {
					case `GET ${insightPath}`:
						sendJson(res, insight ? [insight] : []);
						return;
					case `POST ${insightPath}`: {
						const { insightPrototype } = JSON.parse(await readBody(req)) as {
							insightPrototype: Record<string, unknown>;
						};
						insight = { ...insightPrototype, id: insightId };
						sendJson(res, { id: insightId });
						return;
					}
					case `GET ${insightPath}${insightId}/`:
						if (insight) {
							sendJson(res, insight);
							return;
						}
						break;
					case `GET ${datasetPath}`:
						sendJson(res, { name: "orders" });
						return;
					case `GET ${dashboardPath}`:
						sendJson(res, dashboard ? [dashboard] : []);
						return;
					case `POST ${dashboardPath}`:
						dashboard = { ...JSON.parse(await readBody(req)), id: dashboardId };
						sendJson(res, { id: dashboardId });
						return;
					case `GET ${dashboardPath}${dashboardId}/`:
						if (dashboard) {
							sendJson(res, dashboard);
							return;
						}
						break;
				}
				sendJson(res, { message: `Unexpected request: ${request}` }, 404);
			},
			async (url) => {
				const env = { DATAIKU_DISABLE_ENV: "1", DSS_CONFIG_DIR: configDir };
				async function run<T = Record<string, unknown>>(args: string[]): Promise<T> {
					const { stdout } = await dss([...args, "--url", url, "--api-key", "test-key"], { env });
					return JSON.parse(stdout) as T;
				}

				const registry = await run<Record<string, string[]>>([
					"commands",
					"run",
					"--fields",
					"insight.create.examples,insight.get.examples,dashboard.create.examples,dashboard.get.examples",
				]);
				const preview = exampleArgv(registry["insight.create.examples"][0]);
				const params = { datasetSmartName: "orders" };
				expect(await run(preview)).toMatchObject({
					dryRun: true,
					payload: { type: "dataset_table", params, listed: true },
				});
				expect(requests).toEqual([`GET ${insightPath}`]);

				const createInsight = preview.filter((arg) => arg !== "--dry-run");
				const { created: id } = await run<{ created: string }>(createInsight);
				expect(id).toBe(insightId);
				const readback = await run(
					exampleArgv(registry["insight.get.examples"][0].replace("INSIGHT_ID", id)),
				);
				expect(readback).toEqual({ id, type: "dataset_table", params });
				expect(insight).toMatchObject({ projectKey: "ANALYTICS" });

				const createDashboard = exampleArgv(
					registry["dashboard.create.examples"][0].replace("INSIGHT_ID", id),
				);
				const pages = [
					{
						id: "page1",
						grid: {
							tiles: [
								{
									tileType: "INSIGHT",
									insightId: id,
									insightType: readback.type,
									box: { left: 0, top: 0, width: 6, height: 6 },
								},
							],
						},
					},
				];
				const countBeforePlan = requests.length;
				expect(await run([...createDashboard, "--plan"])).toMatchObject({
					method: "POST",
					endpoint: dashboardPath,
					payload: { pages, listed: true },
				});
				expect(requests).toHaveLength(countBeforePlan);

				const { created: board } = await run<{ created: string }>(createDashboard);
				expect(board).toBe(dashboardId);
				expect(requests.slice(countBeforePlan)).toContain(`GET ${datasetPath}`);
				expect(
					await run(
						exampleArgv(registry["dashboard.get.examples"][0].replace("DASHBOARD_ID", board)),
					),
				).toEqual({ id: board, pages });

				const countBeforeReuse = requests.length;
				expect(await run([...createInsight, "--if-not-exists"])).toMatchObject({
					skipped: id,
					reason: "exists",
				});
				expect(await run([...createDashboard, "--if-not-exists"])).toMatchObject({
					skipped: board,
					reason: "exists",
				});
				expect(requests.slice(countBeforeReuse)).toEqual([
					`GET ${insightPath}`,
					`GET ${dashboardPath}`,
				]);
			},
		);
	} finally {
		rmdirSync(configDir);
	}
});
