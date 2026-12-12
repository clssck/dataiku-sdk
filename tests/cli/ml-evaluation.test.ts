import { describe, expect, it, } from "bun:test";
import { stableHash, } from "../../src/utils/stable-hash.js";
import {
	type CliFailure,
	dss,
	dssFailure,
	type IncomingMessage,
	readBody,
	sendJson,
	type ServerResponse,
	withCliServer,
} from "./_harness.js";

const ROOT = "/public/api/projects/TEAM/models/lab/AN/TASK";
const EVALUATE = ["ml-task", "evaluate", "AN", "TASK", "--project-key", "TEAM",];
const TRAIN = ["ml-task", "train", "AN", "TASK", "--project-key", "TEAM",];
const BINARY = "BINARY_CLASSIFICATION";
const detailsPath = (id: string,) => `${ROOT}/models/${encodeURIComponent(id,)}/details`;

type CliResult = Record<string, unknown> & {
	candidates?: Array<
		Record<string, unknown> & {
			id: string;
			auc?: number;
			aucSource?: string;
			notes?: string[];
			split?: unknown;
		}
	>;
	next?: string[][];
	optionalNext?: string[][];
};

async function mockMl(
	handle: (req: IncomingMessage, res: ServerResponse,) => void | Promise<void>,
	check: (cli: {
		run: (args: string[],) => Promise<CliResult>;
		fail: (args: string[],) => Promise<CliFailure>;
		calls: string[];
	},) => Promise<void>,
): Promise<void> {
	const calls: string[] = [];
	await withCliServer((req, res,) => {
		calls.push(`${req.method} ${req.url}`,);
		return handle(req, res,);
	}, async url => {
		const auth = ["--url", url, "--api-key", "test-key",];
		const opts = { env: { ...process.env, DATAIKU_DISABLE_ENV: "1", DSS_PRETTY: undefined, }, };
		await check({
			run: async args => JSON.parse((await dss([...args, ...auth,], opts,)).stdout,),
			fail: args => dssFailure([...args, ...auth,], opts,),
			calls,
		},);
	},);
}

const splitDesc = { trainRows: 308, testRows: 132, };

const binary = { predictionType: BINARY, splitDesc, };

describe("ml-task evaluate", () => {
	it("reads only distinct requested full IDs and compares DSS version shapes, keeping AUC zero", async () => {
		const inputNames = Array.from(
			{ length: 25, },
			(_, i,) => `column_${String(i,).padStart(2, "0",)}`,
		);
		const per_feature = Object.fromEntries(inputNames.map(name => [name, { role: "INPUT", },],),);
		const modern = {
			coreParams: { target_variable: "churned", prediction_type: BINARY, },
			modeling: { algorithm: "LOGISTIC_REGRESSION", },
			preprocessing: {
				per_feature: {
					...per_feature,
					churned: { role: "TARGET", },
					member_id: { role: "REJECT", },
					unrecognized: { role: "__proto__", },
				},
			},
			splitDesc,
			perf: {
				globalMetrics: { testSize: 132, testWeight: 132, targetStd: [0.4,], },
				tiMetrics: { auc: 0, },
				auc: 0.9,
			},
		};
		const older = {
			...binary,
			algorithm: "RANDOM_FOREST_CLASSIFICATION",
			preprocessing: { targetVariable: "churned", perFeature: { member_id: { role: "REJECT", }, }, },
			perf: { tiMetrics: { auc: "0.99", }, auc: 0.83, },
		};
		const modernId = "model/z";
		const olderId = "model a";
		await mockMl((req, res,) => {
			if (req.url === detailsPath(modernId,)) sendJson(res, modern,);
			else if (req.url === detailsPath(olderId,)) sendJson(res, older,);
			else sendJson(res, { message: "Unexpected read", }, 404,);
		}, async ({ run, calls, },) => {
			const value = await run([...EVALUATE, "--model-ids", `${modernId}, ${olderId}, ${modernId}`,],);
			expect(value,).toEqual({
				analysisId: "AN",
				mlTaskId: "TASK",
				total: 2,
				candidates: [
					{
						id: modernId,
						algorithm: "LOGISTIC_REGRESSION",
						predictionType: BINARY,
						target: "churned",
						features: {
							INPUT: { count: 25, names: inputNames.slice(0, 20,), truncated: true, },
							TARGET: { count: 1, names: ["churned",], },
							REJECT: { count: 1, names: ["member_id",], },
							UNKNOWN: { count: 1, names: ["unrecognized",], },
						},
						split: { ...splitDesc, heldOut: true, },
						auc: 0,
						aucSource: "perf.tiMetrics.auc",
					},
					{
						id: olderId,
						algorithm: "RANDOM_FOREST_CLASSIFICATION",
						predictionType: BINARY,
						target: "churned",
						features: { REJECT: { count: 1, names: ["member_id",], }, },
						split: { ...splitDesc, heldOut: true, },
						auc: 0.83,
						aucSource: "perf.auc",
					},
				],
				optionalNext: [[
					"dss",
					"ml-task",
					"model-details",
					"AN",
					"TASK",
					modernId,
					"--project-key",
					"TEAM",
				],],
			},);
			expect(calls.sort(),).toEqual([
				`GET ${detailsPath(olderId,)}`,
				`GET ${detailsPath(modernId,)}`,
			],);
		},);
	});

	it("does not present invalid or inapplicable AUC as held-out", async () => {
		const models = {
			"missing-split": { predictionType: BINARY, perf: { auc: 0.9, }, },
			"invalid-split": {
				predictionType: BINARY,
				splitDesc: { trainRows: "30", testRows: 1.5, },
				perf: { auc: 0.9, },
			},
			"empty-test": { ...binary, splitDesc: { trainRows: 308, testRows: 0, }, perf: { auc: 0.9, }, },
			"single-row": { ...binary, splitDesc: { trainRows: 308, testRows: 1, }, perf: { auc: 0.9, }, },
			"single-class": {
				...binary,
				perf: {
					globalMetrics: { testSize: 132, testWeight: 132, targetStd: [0,], },
					tiMetrics: { auc: 0.5, },
				},
			},
			"missing-auc": { ...binary, perf: { tiMetrics: { auc: null, }, auc: -1, }, },
			"no-scored-weight": {
				...binary,
				perf: { globalMetrics: { testSize: 132, testWeight: 0, }, auc: 0.9, },
			},
			regression: { ...binary, predictionType: "REGRESSION", perf: { auc: 0.9, }, },
			"unknown-type": { splitDesc, perf: { auc: 0.9, }, },
			failed: { ...binary, trainInfo: { state: "FAILED", }, perf: { auc: 0.9, }, },
		};
		await mockMl((req, res,) => {
			const id = req.url?.split("/",).at(-2,) as keyof typeof models;
			sendJson(res, models[id],);
		}, async ({ run, },) => {
			const { candidates = [], } = await run([
				...EVALUATE,
				"--model-ids",
				Object.keys(models,).join(",",),
			],);
			expect(candidates.map(item => item.id,),).toEqual(Object.keys(models,),);
			for (const item of candidates) {
				expect(item.auc, item.id,).toBeUndefined();
				expect(item.aucSource, item.id,).toBeUndefined();
				expect(item.notes?.join(" ",), item.id,).toMatch(/AUC/,);
			}
			expect(candidates[0].split,).toBeUndefined();
			expect(candidates[1].split,).toEqual({ heldOut: false, },);
			expect(candidates[2].split,).toEqual({ trainRows: 308, testRows: 0, heldOut: false, },);
		},);
	});

	it("caps unfiltered reads, preserving DSS order regardless of completion order", async () => {
		const ids = ["M12", "M3", ...Array.from({ length: 10, }, (_, i,) => `ID${i}`,),];
		let active = 0;
		let maxActive = 0;
		await mockMl(async (req, res,) => {
			if (req.url === `${ROOT}/status`) {
				sendJson(res, { fullModelIds: ids.map(id => ({ id, }),), },);
				return;
			}
			maxActive = Math.max(maxActive, ++active,);
			// Separate loopback connections must overlap to exercise the network concurrency limit.
			await Bun.sleep(req.url === detailsPath(ids[0],) ? 35 : 5,);
			active--;
			sendJson(res, binary,);
		}, async ({ run, calls, },) => {
			const value = await run(EVALUATE,);
			expect(value.total,).toBe(ids.length,);
			expect(value.omitted,).toBe(2,);
			const selected = ids.slice(0, 10,);
			expect(value.candidates?.map(item => item.id,),).toEqual(selected,);
			expect(calls[0],).toBe(`GET ${ROOT}/status`,);
			expect(calls.slice(1,).sort(),).toEqual(selected.map(id => `GET ${detailsPath(id,)}`,).sort(),);
			expect(maxActive,).toBeLessThanOrEqual(3,);
		},);
	});

	it("rejects empty, oversized and invalid explicit lists without making a request", async () => {
		await mockMl((_req, res,) => sendJson(res, {}, 404,), async ({ fail, calls, },) => {
			for (const ids of [", ,", Array.from({ length: 11, }, (_, i,) => `M${i}`,).join(",",),]) {
				const value = await fail([...EVALUATE, "--model-ids", ids,],);
				expect(value.code,).toBe(1,);
				expect(value.stderr + value.stdout,).toContain("--model-ids requires 1 to 10",);
			}
			const invalid = await fail([...EVALUATE, "--model-ids", "valid,.",],);
			expect(invalid.code,).toBe(1,);
			expect(invalid.stderr + invalid.stdout,).toContain(
				"URL normalization would target a different resource",
			);
			expect(calls,).toEqual([],);
		},);
	});
});

it("summarizes editable settings without modifying get-settings", async () => {
	const raw = {
		taskType: "PREDICTION",
		coreParams: { prediction_type: BINARY, target_variable: "churned", },
		preprocessing: { per_feature: { zip: { role: "INPUT", }, id: { role: "REJECT", }, }, },
		modeling: {
			metrics: { evaluationMetric: "AUC", },
			logistic_regression: { enabled: true, },
			random_forest_classification: { enabled: false, },
		},
		splitParams: {
			ttPolicy: "SPLIT_SINGLE_DATASET",
			ssdSplitMode: "RANDOM",
			ssdTrainingRatio: 0.8,
			ssdSeed: 0,
			kfold: false,
		},
	};
	await mockMl((_req, res,) => sendJson(res, raw,), async ({ run, calls, },) => {
		const value = await run(["ml-task", "settings-summary", "AN", "TASK", "--project-key", "TEAM",],);
		expect(value,).toMatchObject({
			taskType: "PREDICTION",
			predictionType: BINARY,
			target: "churned",
			metric: "AUC",
			features: { INPUT: { count: 1, names: ["zip",], }, REJECT: { count: 1, names: ["id",], }, },
			algorithms: { enabled: ["logistic_regression",], disabled: 1, },
			split: {
				policy: "SPLIT_SINGLE_DATASET",
				mode: "RANDOM",
				trainRatio: 0.8,
				seed: 0,
				kfold: false,
			},
		},);
		expect(value.next,).toBeUndefined();
		expect(value.hint,).toContain("preprocessing.per_feature.COLUMN.role",);
		expect(value.hint,).toContain("modeling.ALGORITHM.enabled",);
		expect(value.optionalNext,).toEqual([[
			"dss",
			"ml-task",
			"get-settings",
			"AN",
			"TASK",
			"--project-key",
			"TEAM",
		],],);
		expect(await run(value.optionalNext![0].slice(1,),),).toEqual(raw,);
		expect(calls,).toEqual([`GET ${ROOT}/settings`, `GET ${ROOT}/settings`,],);
	},);
});

it("plans the settings replacement without printing it or contacting DSS", async () => {
	const settings = {
		preprocessing: { per_feature: { customer_id: { role: "REJECT", }, }, },
		customCode: "private-transform",
	};
	const argv = [
		"ml-task",
		"set-settings",
		"AN/1",
		"T 1",
		"--project-key",
		"TEAM",
		"--data",
		JSON.stringify(settings,),
	];
	let posted: unknown;
	await mockMl(async (req, res,) => {
		posted = JSON.parse(await readBody(req,),);
		sendJson(res, { ok: true, },);
	}, async ({ run, fail, calls, },) => {
		const plan = await run([...argv, "--plan",],);
		const endpoint = "/public/api/projects/TEAM/models/lab/AN%2F1/T%201/settings";
		expect(plan,).toMatchObject({
			method: "POST",
			endpoint,
			analysisId: "AN/1",
			mlTaskId: "T 1",
			payload: { settings: "<omitted>", settingsHash: stableHash(settings,), },
		},);
		expect(JSON.stringify(plan,),).not.toContain("private-transform",);
		expect((await fail([...argv.slice(0, -1,), "[]", "--plan",],)).code,).toBe(1,);
		expect((await fail([...argv.slice(0, 3,), "..", ...argv.slice(4,), "--plan",],)).code,).not.toBe(
			0,
		);
		expect(calls,).toEqual([],);
		await run(argv,);
		expect(calls,).toEqual([`POST ${endpoint}`,],);
		expect(posted,).toEqual(settings,);
	},);
});

describe("ml-task train evaluation handoff", () => {
	it("passes only current-session IDs to evaluate, even with s10 before s1", async () => {
		const sessionIds = Array.from({ length: 11, }, (_, i,) => `A-TEAM-AN-TASK-s1-pp1-m${i}`,);
		const stale = "A-TEAM-AN-TASK-s10-pp1-m0";
		const taskIds = [stale, ...sessionIds,];
		await mockMl((req, res,) => {
			if (req.url === `${ROOT}/train`) sendJson(res, { sessionId: "s1", },);
			else if (req.url === `${ROOT}/status`) {
				sendJson(res, { training: false, fullModelIds: taskIds.map(id => ({ id, }),), },);
			} else sendJson(res, binary,);
		}, async ({ run, calls, },) => {
			const completed = await run([...TRAIN, "--wait",],);
			expect(completed.trainedModelIds,).toEqual(taskIds,);
			const firstTen = sessionIds.slice(0, 10,);
			expect(completed.next,).toEqual([[
				"dss",
				"ml-task",
				"evaluate",
				"AN",
				"TASK",
				"--model-ids",
				firstTen.join(",",),
				"--project-key",
				"TEAM",
			],],);
			expect(completed.hint,).toContain("1 more",);
			const evaluated = await run(completed.next![0].slice(1,),);
			expect(evaluated.candidates?.map(item => item.id,),).toEqual(firstTen,);
			expect(calls.slice(0, 2,),).toEqual([`POST ${ROOT}/train`, `GET ${ROOT}/status`,],);
			expect(calls.slice(2,).sort(),).toEqual(firstTen.map(id => `GET ${detailsPath(id,)}`,).sort(),);
		},);
	});

	it("keeps opaque IDs but emits no next for preview, no wait, no new models, rejection or timeout", async () => {
		let running = false;
		let reject = false;
		let ids = ["opaque-model",];
		await mockMl((req, res,) => {
			if (req.url === `${ROOT}/train`) {
				sendJson(
					res,
					reject ? { message: "Training failed", } : { sessionId: "s1", },
					reject ? 400 : 200,
				);
			} else sendJson(res, { training: running, fullModelIds: ids.map(id => ({ id, }),), },);
		}, async ({ run, fail, calls, },) => {
			expect((await run([...TRAIN, "--wait", "--dry-run",],)).next,).toBeUndefined();
			const planned = await dss([...TRAIN, "--wait", "--plan",], {
				env: { DATAIKU_DISABLE_ENV: "1", },
			},);
			expect(planned.stdout,).not.toContain('"next"',);
			expect(calls,).toEqual([],);
			expect(await run(TRAIN,),).toEqual({ sessionId: "s1", },);
			expect((await run([...TRAIN, "--wait",],)).next?.[0],).toContain("opaque-model",);
			ids = [];
			expect(await run([...TRAIN, "--wait",],),).toEqual({ sessionId: "s1", trainedModelIds: [], },);
			ids = ["A-TEAM-AN-TASK-s10-pp1-m0",];
			expect(await run([...TRAIN, "--wait",],),).toEqual({ sessionId: "s1", trainedModelIds: ids, },);
			running = true;
			const waited = await fail([...TRAIN, "--wait", "--timeout", "0",],);
			expect(waited.code,).toBe(4,);
			expect(waited.stderr + waited.stdout,).toContain('"timedOut":true',);
			expect(waited.stderr + waited.stdout,).not.toContain('"next"',);
			reject = true;
			const rejected = await fail([...TRAIN, "--wait",],);
			expect(rejected.code,).not.toBe(0,);
			expect(rejected.stderr + rejected.stdout,).not.toContain('"next"',);
		},);
	});
});
