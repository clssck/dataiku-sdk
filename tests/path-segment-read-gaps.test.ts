import { describe, expect, it, } from "bun:test";
import { createServer, type IncomingMessage, type ServerResponse, } from "node:http";
import { type AddressInfo, } from "node:net";
import { DataikuClient, } from "../src/client.js";
import { ClientValidationError, } from "../src/errors.js";
import { cliEnv, dss, dssFailure, sendJson, withCliServer, } from "./cli/_harness.js";

const DOT_SEGMENTS = [".", "..",] as const;
const MESSAGE = /must not be \\*"\.\\*" or \\*"\.\.\\*"/;

async function withSdk(
	run: (client: DataikuClient, seen: string[],) => Promise<void>,
): Promise<void> {
	const seen: string[] = [];
	const server = createServer((req: IncomingMessage, res: ServerResponse,) => {
		seen.push(`${req.method ?? ""} ${req.url ?? ""}`,);
		res.setHeader("Content-Type", "application/json",);
		res.end(JSON.stringify(req.url?.endsWith("/data-quality/status",) ? "OK" : {},),);
	},);
	const listening = Promise.withResolvers<void>();
	server.listen(0, "127.0.0.1", () => listening.resolve(),);
	await listening.promise;
	const { port, } = server.address() as AddressInfo;
	try {
		await run(
			new DataikuClient({
				url: `http://127.0.0.1:${port}`,
				apiKey: "k",
				projectKey: "TEST",
				retryMaxAttempts: 1,
			},),
			seen,
		);
	} finally {
		const closed = Promise.withResolvers<void>();
		server.close(() => closed.resolve(),);
		server.closeAllConnections();
		await closed.promise;
	}
}

/**
 * `(client, bad)` calls with `bad` in the saved-model/task/dataset identifier,
 * then in the project key, for each consumer of the shared path builders.
 */
type Call = (client: DataikuClient, bad: string,) => unknown;

const SAVED_MODEL_ID: Record<string, Call> = {
	get: (c, bad,) => c.savedModels.get(bad,),
	updateSettings: (c, bad,) => c.savedModels.updateSettings(bad, {},),
	listVersions: (c, bad,) => c.savedModels.listVersions(bad,),
	versionDetails: (c, bad,) => c.savedModels.versionDetails(bad, "1",),
	versionSnippet: (c, bad,) => c.savedModels.versionSnippet(bad, "1",),
	setActiveVersion: (c, bad,) => c.savedModels.setActiveVersion(bad, "1",),
	deleteVersions: (c, bad,) => c.savedModels.deleteVersions(["1",], undefined, bad,),
	externalMetadataGet: (c, bad,) => c.savedModels.externalMetadataGet(bad, "1",),
	version: (c, bad,) => c.savedModels.version(bad, "1",),
};

const SAVED_MODEL_KEY: Record<string, Call> = {
	get: (c, bad,) => c.savedModels.get("sm", bad,),
	listVersions: (c, bad,) => c.savedModels.listVersions("sm", bad,),
	versionDetails: (c, bad,) => c.savedModels.versionDetails("sm", "1", bad,),
	setActiveVersion: (c, bad,) => c.savedModels.setActiveVersion("sm", "1", bad,),
	deleteVersions: (c, bad,) => c.savedModels.deleteVersions(["1",], undefined, "sm", bad,),
};

const TASK_IDS: Record<string, Call> = {
	"status/analysis": (c, bad,) => c.mlTasks.status(bad, "t",),
	"status/task": (c, bad,) => c.mlTasks.status("a", bad,),
	"getSettings/analysis": (c, bad,) => c.mlTasks.getSettings(bad, "t",),
	"listTrainedModels/task": (c, bad,) => c.mlTasks.listTrainedModels("a", bad,),
	"trainedModelDetails/analysis": (c, bad,) => c.mlTasks.trainedModelDetails(bad, "t", "m",),
	"reguess/analysis": (c, bad,) => c.mlTasks.reguess(bad, "t",),
	"delete/task": (c, bad,) => c.mlTasks.delete("a", bad,),
	"modelsSnippets/analysis": (c, bad,) => c.mlTasks.modelsSnippets(bad, "t",),
	"modelsSnippets/task": (c, bad,) => c.mlTasks.modelsSnippets("a", bad,),
	"model/analysis": (c, bad,) => c.mlTasks.model(bad, "t", "m",),
	"train/analysis": (c, bad,) => c.mlTasks.train({ analysisId: bad, mlTaskId: "t", },),
	"deployToFlow/task": (c, bad,) =>
		c.mlTasks.deployToFlow({
			analysisId: "a",
			mlTaskId: bad,
			modelId: "m",
			trainDatasetRef: "d",
			modelName: "n",
		},),
};

const TASK_KEY: Record<string, Call> = {
	status: (c, bad,) => c.mlTasks.status("a", "t", bad,),
	getSettings: (c, bad,) => c.mlTasks.getSettings("a", "t", bad,),
	modelsSnippets: (c, bad,) => c.mlTasks.modelsSnippets("a", "t", { projectKey: bad, },),
	train: (c, bad,) => c.mlTasks.train({ analysisId: "a", mlTaskId: "t", projectKey: bad, },),
};

const DQ_DATASET: Record<string, Call> = {
	rules: (c, bad,) => c.dataQuality.rules(bad,),
	status: (c, bad,) => c.dataQuality.status(bad,),
	currentStatus: (c, bad,) => c.dataQuality.currentStatus(bad,),
	statusByPartition: (c, bad,) => c.dataQuality.statusByPartition(bad,),
	lastResults: (c, bad,) => c.dataQuality.lastResults(bad,),
	createRule: (c, bad,) => c.dataQuality.createRule(bad, { config: {}, },),
	deleteRule: (c, bad,) => c.dataQuality.deleteRule(bad, "r",),
};

const DQ_KEY: Record<string, Call> = {
	rules: (c, bad,) => c.dataQuality.rules("ds", bad,),
	currentStatus: (c, bad,) => c.dataQuality.currentStatus("ds", bad,),
	statusByPartition: (c, bad,) => c.dataQuality.statusByPartition("ds", { projectKey: bad, },),
};

function refusalCases(): Array<[string, Call,]> {
	return [SAVED_MODEL_ID, SAVED_MODEL_KEY, TASK_IDS, TASK_KEY, DQ_DATASET, DQ_KEY,].flatMap((
		group,
	) => Object.entries(group,),);
}

describe("dot-segment identifiers on the shared path builders (SDK)", () => {
	it("refuses '.' and '..' in every identifier and project key before any request", async () => {
		await withSdk(async (client, seen,) => {
			const cases = refusalCases();
			for (const [name, call,] of cases) {
				for (const bad of DOT_SEGMENTS) {
					const error = await (async () => call(client, bad,))().catch((e: unknown,) => e,);
					expect(error, `${name} ${bad}`,).toBeInstanceOf(ClientValidationError,);
					expect((error as Error).message, `${name} ${bad}`,).toMatch(MESSAGE,);
				}
			}
			expect(cases.length,).toBeGreaterThanOrEqual(40,);
			expect(seen,).toEqual([],);
		},);
	});

	it("refuses a dot-segment default project key", async () => {
		const client = new DataikuClient({ url: "http://127.0.0.1:1", apiKey: "k", projectKey: "..", },);
		for (
			const call of [
				() => client.dataQuality.currentStatus("ds",),
				() => client.dataQuality.rules("ds",),
				() => client.mlTasks.modelsSnippets("a", "t",),
				() => client.mlTasks.status("a", "t",),
				() => client.savedModels.get("sm",),
				() => client.savedModels.deleteVersions(["1",], undefined, "sm",),
			]
		) {
			expect(await call().catch((e: unknown,) => e,),).toBeInstanceOf(ClientValidationError,);
		}
	});

	it("keeps dotted names and normal encoding on the same routes", async () => {
		await withSdk(async (client, seen,) => {
			await client.dataQuality.currentStatus("my.ds...v2", "P.K",);
			await client.dataQuality.currentStatus(".hidden", "a b",);
			await client.dataQuality.rules("ds.1", "P.K",);
			await client.mlTasks.modelsSnippets("a.b", "..t", { projectKey: "P/K", },);
			await client.mlTasks.status("a.b", "...", "P.K",);
			await client.savedModels.get("sm.1", "P.K",);
			await client.savedModels.versionDetails("..sm", "1", "P/K",);
			await client.savedModels.setActiveVersion("sm .1", "v", "P.K",);
			await client.savedModels.deleteVersions(["1",], undefined, "sm.1", "P.K",);
			expect(seen,).toEqual([
				"GET /public/api/projects/P.K/datasets/my.ds...v2/data-quality/status",
				"GET /public/api/projects/a%20b/datasets/.hidden/data-quality/status",
				"GET /public/api/projects/P.K/datasets/ds.1/data-quality/rules",
				"GET /public/api/projects/P%2FK/models/lab/a.b/..t/models-snippets",
				"GET /public/api/projects/P.K/models/lab/a.b/.../status",
				"GET /public/api/projects/P.K/savedmodels/sm.1",
				"GET /public/api/projects/P%2FK/savedmodels/..sm/versions/1/details",
				"POST /public/api/projects/P.K/savedmodels/sm%20.1/versions/v/actions/setActive",
				"POST /public/api/projects/P.K/savedmodels/sm.1/actions/delete-versions",
			],);
		},);
	});
});

/** The CLI operations that changed: both new reads and the delete-versions preview/plan. */
const REFUSED = (bad: string,): string[][] => [
	["data-quality", "current-status", bad,],
	["data-quality", "current-status", "ds", "--project-key", bad,],
	["ml-task", "models-snippets", bad, "T",],
	["ml-task", "models-snippets", "A", bad,],
	["ml-task", "models-snippets", "A", "T", "--project-key", bad,],
	["saved-model", "delete-versions", bad, "1",],
	["saved-model", "delete-versions", bad, "1", "--dry-run",],
	["saved-model", "delete-versions", bad, "1", "--plan",],
	["saved-model", "delete-versions", "SM", "1", "--project-key", bad,],
	["saved-model", "delete-versions", "SM", "1", "--dry-run", "--project-key", bad,],
	["saved-model", "delete-versions", "SM", "1", "--plan", "--project-key", bad,],
];

describe("dot-segment identifiers on the changed CLI operations", () => {
	it("fails every dot-segment identifier and project key with zero requests", async () => {
		const seen: string[] = [];
		await withCliServer((req, res,) => {
			seen.push(req.url ?? "",);
			sendJson(res, {},);
		}, async (url,) => {
			const env = cliEnv(url,);
			for (const bad of DOT_SEGMENTS) {
				for (const args of REFUSED(bad,)) {
					const failed = await dssFailure(args, { env, },);
					expect(failed.code, args.join(" ",),).toBe(1,);
					expect(failed.stdout + failed.stderr, args.join(" ",),).toMatch(/must not be/,);
				}
			}
		},);
		expect(seen,).toEqual([],);
	});

	it("refuses a dot-segment project key from the environment for delete-versions dry-run and plan", async () => {
		await withCliServer(() => {}, async (url,) => {
			const env = { ...cliEnv(url,), DATAIKU_PROJECT_KEY: "..", };
			for (const flag of ["--dry-run", "--plan",]) {
				const failed = await dssFailure(["saved-model", "delete-versions", "SM", "1", flag,], {
					env,
				},);
				expect(failed.stdout + failed.stderr, flag,).toMatch(/must not be/,);
			}
		},);
	});

	it("still plans, previews and applies dotted names with normal encoding", async () => {
		const seen: string[] = [];
		await withCliServer((req, res,) => {
			seen.push(`${req.method ?? ""} ${req.url ?? ""}`,);
			sendJson(res, req.url?.endsWith("/data-quality/status",) ? "OK" : {},);
		}, async (url,) => {
			const env = cliEnv(url,);
			const plan = (await dss(
				["saved-model", "delete-versions", "sm.1", "v1,v2", "--plan", "--project-key", "P.K",],
				{ env, },
			)).stdout;
			expect(plan,).toContain("/public/api/projects/P.K/savedmodels/sm.1/actions/delete-versions",);
			const dry = (await dss(
				["saved-model", "delete-versions", "sm.1", "v1", "--dry-run", "--project-key", "P.K",],
				{ env, },
			)).stdout;
			expect(dry,).toContain('"dryRun":true',);
			expect(
				JSON.parse(
					(await dss(["data-quality", "current-status", "my.ds", "--project-key", "P.K",], { env, },))
						.stdout,
				),
			).toBe("OK",);
			await dss(["ml-task", "models-snippets", "a.b", "..t", "--project-key", "P.K",], { env, },);
		},);
		expect(seen,).toEqual([
			"GET /public/api/projects/P.K/datasets/my.ds/data-quality/status",
			"GET /public/api/projects/P.K/models/lab/a.b/..t/models-snippets",
		],);
	});
});
