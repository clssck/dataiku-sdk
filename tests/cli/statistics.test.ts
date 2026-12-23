import { describe, expect, it } from "bun:test";
import type { IncomingMessage, ServerResponse } from "node:http";
import { cliEnv, dss, dssFailure, readBody, sendJson, withCliServer } from "./_harness.js";

const WORKSHEET = "/public/api/projects/TEST/datasets/sales/statistics/worksheets/ws1";
const RUN_CARD = `${WORKSHEET}/actions/run-card`;
const FUTURE = "/public/api/futures/job-1";
const CORRELATION = {
	type: "correlation_matrix",
	columns: [
		{ name: "age", type: "CONTINUOUS" },
		{ name: "income", type: "CONTINUOUS" },
	],
	metric: "PEARSON",
	heatmapParams: {},
};
const RESULT = { type: "correlation_matrix", scores: [1, 0.88, 1], partialErrors: [] };
const STARTED = { hasResult: false, alive: true, aborted: false, unknown: false, jobId: "job-1" };

/** DSS answers for one run-card future; `future` answers each GET of the future in turn. */
function runCardServer(
	future: Array<{ status: number; body: unknown }>,
	requests: string[],
): (req: IncomingMessage, res: ServerResponse) => Promise<void> {
	let futureReads = 0;
	return async (req, res) => {
		const url = new URL(req.url ?? "/", "http://localhost");
		requests.push(`${req.method ?? ""} ${url.pathname}${url.search}`);
		if (req.method === "POST" && url.pathname === RUN_CARD) {
			expect(JSON.parse(await readBody(req))).toEqual(CORRELATION);
			sendJson(res, STARTED);
			return;
		}
		if (req.method === "GET" && url.pathname === FUTURE) {
			const answer = future[Math.min(futureReads, future.length - 1)];
			futureReads += 1;
			sendJson(res, answer.body, answer.status);
			return;
		}
		sendJson(res, { message: `unexpected ${req.method ?? ""} ${url.pathname}` }, 404);
	};
}

const runCardArgv = [
	"statistics",
	"run-card",
	"sales",
	"ws1",
	"--data",
	JSON.stringify(CORRELATION),
];

describe("CLI statistics run-card futures", () => {
	it("--wait returns the computed card result", async () => {
		const requests: string[] = [];
		await withCliServer(
			runCardServer(
				[{ status: 200, body: { hasResult: true, alive: false, result: RESULT } }],
				requests,
			),
			async (url) => {
				const out = JSON.parse(
					(await dss([...runCardArgv, "--wait", "--timeout", "10000"], { env: cliEnv(url) }))
						.stdout,
				) as Record<string, unknown>;
				expect(out).toMatchObject({
					futureId: "job-1",
					state: "DONE",
					success: true,
					result: RESULT,
				});
			},
		);
		expect(requests).toEqual([`POST ${RUN_CARD}`, `GET ${FUTURE}?peek=false`]);
	});

	it("without --wait returns the pending future with a next argv that waits for it", async () => {
		const requests: string[] = [];
		await withCliServer(
			runCardServer(
				[{ status: 200, body: { hasResult: true, alive: false, result: RESULT } }],
				requests,
			),
			async (url) => {
				const started = JSON.parse((await dss(runCardArgv, { env: cliEnv(url) })).stdout) as {
					jobId: string;
					next: string[][];
				};
				expect(started).toMatchObject({ ...STARTED, next: [["dss", "future", "wait", "job-1"]] });
				const [dssWord, ...nextArgv] = started.next[0];
				expect(dssWord).toBe("dss");
				const waited = JSON.parse((await dss(nextArgv, { env: cliEnv(url) })).stdout);
				expect(waited).toMatchObject({ state: "DONE", success: true, result: RESULT });
			},
		);
		expect(requests).toEqual([`POST ${RUN_CARD}`, `GET ${FUTURE}?peek=false`]);
	});

	it("reports the DSS error of a card DSS cannot return, reading the consumed future once", async () => {
		const requests: string[] = [];
		await withCliServer(
			runCardServer(
				[
					{
						status: 500,
						body: {
							errorType: "com.dataiku.dip.utils.NullChecker$UnexpectedNullValue",
							message:
								"Unexpected null property: heatmapParams (com.dataiku.dip.eda.worksheets.cards.CorrelationMatrixCard)",
						},
					},
					{
						status: 400,
						body: {
							errorType: "java.lang.IllegalArgumentException",
							message: "No future by that id",
						},
					},
				],
				requests,
			),
			async (url) => {
				const failure = await dssFailure([...runCardArgv, "--wait", "--timeout", "10000"], {
					env: cliEnv(url),
				});
				expect(failure.code).toBe(2);
				const error = JSON.parse(failure.stdout) as Record<string, unknown>;
				expect(error).toMatchObject({
					code: "validation_failed",
					retryable: false,
					error: expect.stringContaining("heatmapParams"),
				});
				expect(String(error.error)).not.toContain("No future");
			},
		);
		expect(requests).toEqual([`POST ${RUN_CARD}`, `GET ${FUTURE}?peek=false`]);
	});

	it("rejects a malformed --timeout before starting the computation", async () => {
		const requests: string[] = [];
		await withCliServer(runCardServer([], requests), async (url) => {
			const failure = await dssFailure([...runCardArgv, "--wait", "--timeout", "soon"], {
				env: cliEnv(url),
			});
			expect(failure.code).toBe(1);
		});
		expect(requests).toEqual([]);
	});
});

describe("CLI statistics worksheet root card", () => {
	const card = {
		type: "univariate_header",
		xColumns: [{ name: "age", type: "CONTINUOUS" }],
		showSummary: true,
	};
	const definition = {
		name: "Stats",
		dataSpec: {
			inputDatasetSmartName: "sales",
			datasetSelection: {
				partitionSelectionMethod: "ALL",
				maxRecords: 30000,
				samplingMethod: "FULL",
			},
		},
		rootCard: card,
	};

	it("plans and sends a non-root card wrapped in worksheet_root", async () => {
		const posted: unknown[] = [];
		await withCliServer(
			async (req, res) => {
				posted.push(JSON.parse(await readBody(req)));
				sendJson(res, { id: "ws1" });
			},
			async (url) => {
				const argv = [
					"statistics",
					"create-worksheet",
					"sales",
					"--data",
					JSON.stringify(definition),
				];
				const wrapped = { ...definition, rootCard: { type: "worksheet_root", cards: [card] } };
				for (const preview of ["--plan", "--dry-run"]) {
					const plan = JSON.parse((await dss([...argv, preview], { env: cliEnv(url) })).stdout);
					expect(plan, preview).toMatchObject({ method: "POST", payload: wrapped });
				}
				expect(posted).toEqual([]);
				await dss(argv, { env: cliEnv(url) });
				expect(posted).toEqual([wrapped]);
			},
		);
	});
});

describe("CLI insight create charts", () => {
	it("rejects a chart without params.def.type before any request, and plans the documented chart example", async () => {
		const requests: string[] = [];
		await withCliServer(
			(req, res) => {
				requests.push(`${req.method ?? ""} ${req.url ?? ""}`);
				sendJson(res, []);
			},
			async (url) => {
				const env = cliEnv(url);
				const chartWithoutDef = [
					"insight",
					"create",
					"--name",
					"Broken chart",
					"--type",
					"chart",
					"--params",
					'{"datasetSmartName":"orders"}',
				];
				for (const mode of [[], ["--dry-run"], ["--plan"]]) {
					const failure = await dssFailure([...chartWithoutDef, ...mode], { env });
					expect(failure.code, mode.join(" ")).toBe(1);
					expect(JSON.parse(failure.stdout)).toMatchObject({
						code: "validation_failed",
						hint: expect.stringContaining("genericDimension0"),
					});
				}
				expect(requests).toEqual([]);

				const registry = JSON.parse(
					(await dss(["commands", "run", "--fields", "insight.create.examplePayload"], { env }))
						.stdout,
				) as Record<string, { type: string; params: { def: { type: string } } }>;
				const chart = registry["insight.create.examplePayload"];
				expect(chart).toMatchObject({
					type: "chart",
					params: { def: { type: "grouped_columns" } },
				});
				for (const def of [chart.params.def, { ...chart.params.def, type: "pie" }]) {
					const prototype = { ...chart, params: { ...chart.params, def } };
					const plan = JSON.parse(
						(
							await dss(["insight", "create", "--data", JSON.stringify(prototype), "--plan"], {
								env,
							})
						).stdout,
					);
					expect(plan, def.type).toMatchObject({ payload: { insightPrototype: prototype } });
				}
				expect(requests).toEqual([]);
			},
		);
	});
});
