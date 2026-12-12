import { describe, expect, it, } from "bun:test";
import { setImmediate as yieldTurn, } from "node:timers/promises";
import { DataikuClient, } from "../src/client.js";
import type {
	ProjectDoctorCheckId,
	ProjectDoctorResult,
} from "../src/resources/project-doctor.js";
import { cliEnv, dss, dssFailure, sendJson, withCliServer, } from "./cli/_harness.js";

const PK = "HEALTH";
const ROOT = `/public/api/projects/${PK}`;
const RUN_ID = "2026-10-19-05-01-02-143";
const START = Date.UTC(2026, 9, 19, 5, 1, 2,);
const OLD = Date.UTC(2026, 9, 19,);
const NEW = Date.UTC(2026, 10, 4,);
const PRIVATE = "secret sentinel from a DSS payload";

interface Reply {
	status?: number;
	body: unknown;
}

type Routes = Record<string, Reply>;

const ok = (body: unknown,): Reply => ({ body, });
const fail = (status: number,): Reply => ({ status, body: { message: PRIVATE, }, });

function base(): Routes {
	return {
		"/": ok({ projectKey: PK, name: "Project health test", projectAppType: null, },),
		"/recipes/": ok([],),
		"/datasets/": ok([],),
		"/scenarios/": ok([],),
		"/managedfolders/": ok([],),
		"/savedmodels/": ok([],),
		"/evaluationstores/": ok([],),
		"/streamingendpoints/": ok([],),
	};
}

function bindings(refs: string[],) {
	return { main: { items: refs.map((ref,) => ({ ref, deps: [], }),), }, };
}

function recipe(name: string, type: string, inputs: string[], outputs: string[],) {
	return { name, type, inputs: bindings(inputs,), outputs: bindings(outputs,), };
}

function withFixtures(
	routes: Routes,
	run: (url: string, requests: string[],) => Promise<void>,
): Promise<void> {
	const requests: string[] = [];
	return withCliServer((req, res,) => {
		const path = req.url ?? "";
		requests.push(`${req.method} ${path}`,);
		const key = path.startsWith(`${ROOT}/`,) ? path.slice(ROOT.length,) : "";
		const reply = req.method === "GET" ? routes[key] : undefined;
		if (!reply) return sendJson(res, { message: "Unexpected fixture request", }, 404,);
		sendJson(res, reply.body, reply.status ?? 200,);
	}, (url,) => run(url, requests,),);
}

function client(url: string, projectKey = PK,): DataikuClient {
	return new DataikuClient({ url, apiKey: "test-key", projectKey, },);
}

function check(result: ProjectDoctorResult, id: ProjectDoctorCheckId,) {
	const found = result.checks.find((current,) => current.id === id,);
	if (!found) throw new Error(`Missing ${id} health check`,);
	return found;
}

function issueFixture(): Routes {
	const broken = recipe(
		"join_orders",
		"join",
		["deleted_orders", "SHARED.stores",],
		["joined_orders",],
	);
	const prepare = recipe("prepare_orders", "shaker", ["uploaded_orders",], ["report",],);
	const code = recipe("prepare_files", "python", ["ready_folder",], ["report",],);
	return {
		...base(),
		"/": ok({ projectKey: PK, projectAppType: "APP_TEMPLATE", },),
		"/recipes/": ok([{ name: broken.name, type: broken.type, }, prepare, code,],),
		"/recipes/join_orders": ok({ recipe: broken, payload: PRIVATE, },),
		"/recipes/join_orders/schema-update": fail(404,),
		"/recipes/prepare_orders": ok({ recipe: prepare, payload: PRIVATE, },),
		"/recipes/prepare_orders/schema-update": ok({
			totalIncompatibilities: 1,
			computables: [{
				type: "DATASET",
				datasetName: "report",
				previousSchemaWasEmpty: false,
				incompatibilities: [PRIVATE,],
				newSchema: { columns: [{ name: "total", type: "double", },], },
			},],
		},),
		"/datasets/": ok([
			{ name: "uploaded_orders", type: "UploadedFiles", managed: false, params: { path: PRIVATE, }, },
			{ name: "joined_orders", managed: true, },
			{ name: "report", managed: true, },
		],),
		"/datasets/?foreign=true": ok([{ projectKey: "SHARED", name: "stores", managed: false, },],),
		"/managedfolders/": ok([{ id: "ready_folder", name: "Ready uploads", },],),
		"/scenarios/": ok([{ id: "nightly", name: "Nightly build", active: true, },],),
		"/scenarios/nightly/": ok({
			id: "nightly",
			type: "step_based",
			params: {
				steps: [{
					id: "build",
					type: "build_flowitem",
					params: {
						builds: [
							{ type: "DATASET", itemId: "deleted_target", },
							{ type: "MANAGED_FOLDER", itemId: "ready_folder", },
						],
					},
				},],
			},
		},),
		"/scenarios/nightly/get-last-runs/?limit=5": ok([{
			runId: RUN_ID,
			start: START,
			end: START + 10_000,
			result: { outcome: "FAILED", thrown: PRIVATE, },
		},],),
		[`/scenarios/nightly/${RUN_ID}/`]: ok({
			scenarioRun: { runId: RUN_ID, result: { outcome: "FAILED", }, },
			stepRuns: [],
		},),
		"/app-manifest": ok({
			homepageSections: [{
				tiles: [
					{ type: "SCENARIO_RUN", scenarioId: "deleted_scenario", },
					{ type: "DOWNLOAD_MANAGED_FOLDER_FILE", folderId: "ready_folder", itemPath: "result.json", },
					{ type: "PROJECT_VARIABLES_EDIT", params: [{ name: "region", },], },
				],
			},],
		},),
		"/variables/": ok({ standard: { region: PRIVATE, }, local: {}, },),
		"/savedmodels/": ok([{ id: "scoring", activeVersion: "stable", },],),
		"/savedmodels/scoring/versions": ok([
			{ id: "candidate", active: false, createdOn: NEW, trainingInfo: PRIVATE, },
			{ id: "stable", active: true, createdOn: OLD, },
		],),
	};
}

function assertIssues(report: ProjectDoctorResult,): void {
	expect(report.projectKey,).toBe(PK,);
	expect(report.status,).toBe("issues",);
	expect(report.summary,).toMatchObject({
		checks: 6,
		issues: 6,
		errorCount: 5,
		warningCount: 2,
		issueCount: 7,
	},);
	expect(check(report, "recipes",),).toMatchObject({
		status: "issues",
		complete: true,
		total: 3,
		checked: 3,
		issues: [{
			code: "recipe_input_missing",
			object: { type: "recipe", id: "join_orders", },
			evidence: { ref: "deleted_orders", },
		},],
	},);
	expect(check(report, "datasets",).issues.map((issue,) => issue.object.id,),).toEqual([
		"deleted_orders",
		"deleted_target",
	],);
	expect(check(report, "scenarios",).issues,).toMatchObject([{
		code: "scenario_last_run_failed",
		object: { type: "scenario", id: "nightly", },
		evidence: { runId: RUN_ID, start: START, outcome: "FAILED", },
		next: [
			["dss", "scenario", "get-run", "nightly", RUN_ID, `--project-key=${PK}`,],
			["dss", "scenario", "log", "nightly", RUN_ID, `--project-key=${PK}`,],
		],
	},],);
	expect(check(report, "apps",).issues,).toMatchObject([{
		code: "app_reference_missing",
		evidence: { dssCode: "MISSING_SCENARIO", kind: "scenario", value: "deleted_scenario", },
	},],);
	expect(check(report, "models",).issues,).toMatchObject([{
		code: "model_stale",
		object: { type: "saved_model", id: "scoring", },
		evidence: {
			activeVersion: "stable",
			activeCreatedOn: OLD,
			newerVersion: "candidate",
			newerCreatedOn: NEW,
		},
	},],);
	expect(check(report, "schemas",),).toMatchObject({
		status: "issues",
		complete: false,
		issues: [{
			code: "schema_out_of_date",
			object: { type: "recipe", id: "prepare_orders", },
			evidence: { outputs: [{ dataset: "report", incompatibilityCount: 1, },], },
		},],
		unverified: [{ reason: "not_found", httpStatus: 404, object: { id: "join_orders", }, },],
	},);
	expect(JSON.stringify(report,),).not.toContain(PRIVATE,);
}

describe("project doctor", () => {
	it("reports all six evidence-backed findings from DSS without treating a folder or shared dataset as missing", async () => {
		await withFixtures(issueFixture(), async (url, requests,) => {
			assertIssues(await client(url,).projects.doctor(),);
			expect(requests.every((request,) => request.startsWith(`GET ${ROOT}/`,),),).toBe(true,);
			expect(requests,).not.toContain(`GET ${ROOT}/recipes/prepare_files/schema-update`,);
			expect(requests,).not.toContain(`GET ${ROOT}/recipes/join_orders?includePayload=true`,);
		},);
	});

	it("runs through the CLI against the chosen project and emits usable next argv", async () => {
		await withFixtures(issueFixture(), async (url, requests,) => {
			const env = cliEnv(url,);
			const { stdout, } = await dss(["project", "doctor", "--project-key", PK,], { env, },);
			const result = JSON.parse(stdout,) as ProjectDoctorResult;
			assertIssues(result,);
			for (const category of result.checks) {
				const issue = category.issues[0];
				const args = issue.next[0].slice(1,);
				if (category.id === "apps") {
					const failure = await dssFailure(args, { env, },);
					expect(failure.stderr + failure.stdout,).toContain("MISSING_SCENARIO",);
				} else {
					const next = await dss(args, { env, },);
					const outcome: unknown = JSON.parse(next.stdout,);
					if (category.id === "schemas") {
						expect(outcome,).toMatchObject({ dryRun: true, pending: ["report",], },);
					}
				}
			}
			expect(requests.every((request,) => request.startsWith(`GET ${ROOT}/`,),),).toBe(true,);
		},);
	}, 15_000,);

	it("finds a failed run behind an active retry even when the DSS finished filter hides it", async () => {
		const routes = issueFixture();
		const failed = { runId: RUN_ID, result: { outcome: "FAILED", }, };
		const running = { runId: "retry", end: 0, };
		routes["/scenarios/nightly/get-last-runs/?limit=1&onlyFinishedRuns=true"] = ok([],);
		const history = "/scenarios/nightly/get-last-runs/?limit=5";
		routes[history] = ok([running, { result: { outcome: "ABORTED", }, }, failed,],);
		await withFixtures(routes, async url => {
			const projects = client(url,).projects;
			expect(check(await projects.doctor(), "scenarios",).issues,).toMatchObject([{
				code: "scenario_last_run_failed",
				evidence: { runId: RUN_ID, },
			},],);
			routes[history] = ok([{ result: { outcome: "SUCCESS", }, }, failed,],);
			expect(check(await projects.doctor(), "scenarios",).status,).toBe("ok",);
			routes[history] = ok(
				Array.from({ length: 5, }, (_, i,) => ({ runId: `retry-${i}`, end: 0, }),),
			);
			expect(check(await projects.doctor(), "scenarios",),).toMatchObject({
				status: "partial",
				unverified: [{ reason: "cap_reached", },],
			},);
		},);
	});

	it("keeps forbidden, not-found, malformed and ambiguous results separate from missing objects", async () => {
		await withFixtures({
			...base(),
			"/": ok({ projectKey: PK, projectAppType: "APP_INSTANCE", },),
			"/recipes/": ok([
				recipe("python_code", "python", ["untyped_ref",], [],),
				recipe("sync_orders", "sync", ["OTHER.maybe_shared", "maybe_local",], [],),
			],),
			"/datasets/": fail(403,),
			"/datasets/?foreign=true": ok([],),
			"/scenarios/": fail(403,),
			"/managedfolders/": fail(404,),
			"/app-manifest": ok({
				homepageSections: [{
					tiles: [
						{ type: "SCENARIO_RUN", scenarioId: "may_be_hidden", },
						{ type: "DOWNLOAD_MANAGED_FOLDER_FILE", folderId: "opaque", itemPath: "result.json", },
					],
				},],
			},),
			"/savedmodels/": ok([{ id: "maybe_stale", },],),
			"/savedmodels/maybe_stale/versions": ok([
				{ id: "old", active: true, createdOn: OLD, },
				{ id: "new", active: false, },
			],),
			"/recipes/sync_orders/schema-update": ok({ computables: null, },),
		}, async (url,) => {
			const result = await client(url,).projects.doctor();
			expect(result.status,).toBe("partial",);
			expect(result.summary.issueCount,).toBe(0,);
			expect(check(result, "datasets",),).toMatchObject({
				status: "unavailable",
				unverified: expect.arrayContaining([
					expect.objectContaining({ reason: "forbidden", httpStatus: 403, },),
				],),
			},);
			expect(check(result, "scenarios",),).toMatchObject({
				status: "unavailable",
				unverified: [{ reason: "forbidden", httpStatus: 403, },],
			},);
			expect(check(result, "apps",),).toMatchObject({
				status: "partial",
				unverified: [
					{ reason: "forbidden", httpStatus: 403, },
					{ reason: "not_found", httpStatus: 404, },
				],
			},);
			expect(check(result, "models",),).toMatchObject({
				status: "partial",
				unverified: [{ reason: "no_evidence", },],
			},);
			expect(check(result, "schemas",),).toMatchObject({
				status: "partial",
				unverified: [{ reason: "unexpected_response", },],
			},);
			expect(check(result, "recipes",).unverified,).toMatchObject([
				{ object: { id: "python_code", }, },
				{ reason: "lookup_incomplete", },
				{ reason: "forbidden", httpStatus: 403, },
			],);
			expect(JSON.stringify(result,),).not.toContain(PRIVATE,);
		},);
	});

	it("compares DSS training dates when only version rows identify the active model", async () => {
		await withFixtures({
			...base(),
			"/savedmodels/": ok([{ id: "churn", activeVersion: null, },],),
			"/savedmodels/churn/versions": ok([
				{ id: "initial", active: true, trainDate: OLD, },
				{ id: "retrained", active: false, trainDate: NEW, },
			],),
		}, async (url,) => {
			const result = await client(url,).projects.doctor();
			expect(check(result, "models",).issues,).toMatchObject([{
				code: "model_stale",
				evidence: { activeVersion: "initial", newerVersion: "retrained", },
			},],);
		},);
	});

	it("recognizes a valid empty app and a current model even when the archived version appears first", async () => {
		await withFixtures({
			...base(),
			"/": ok({ projectKey: PK, projectAppType: "APP_TEMPLATE", },),
			"/app-manifest": ok({ homepageSections: [], },),
			"/savedmodels/": ok([{ id: "recent", },],),
			"/savedmodels/recent/versions": ok([
				{ id: "archived", active: false, createdOn: OLD, },
				{ id: "current", active: true, createdOn: NEW, },
			],),
		}, async (url,) => {
			const result = await client(url, "OTHER",).projects.doctor(PK,);
			expect(result.status,).toBe("ok",);
			expect(check(result, "models",),).toMatchObject({ status: "ok", checked: 1, issues: [], },);
			expect(check(result, "apps",),).toMatchObject({ status: "ok", checked: 1, issues: [], },);
		},);
	});

	it("reports missing download paths and empty variable editor bindings as well as malformed target IDs", async () => {
		await withFixtures({
			...base(),
			"/": ok({ projectKey: PK, projectAppType: "APP_TEMPLATE", },),
			"/managedfolders/": ok([{ id: "valid_folder", name: "Managed folder", },],),
			"/app-manifest": ok({
				homepageSections: [{
					tiles: [
						{ type: "SCENARIO_RUN", },
						{
							type: "DOWNLOAD_MANAGED_FOLDER_FILE",
							folderId: ["valid_folder",],
							itemPath: "result.json",
						},
						{ type: "DOWNLOAD_MANAGED_FOLDER_FILE", folderId: "valid_folder", },
						{ type: "PROJECT_VARIABLES_EDIT", params: [], },
					],
				},],
			},),
		}, async (url,) => {
			const apps = check(await client(url,).projects.doctor(), "apps",);
			expect(apps.status,).toBe("issues",);
			expect(apps.issues.map(({ code, evidence, },) => [code, evidence.path,],),).toEqual([
				["app_reference_invalid", '$["homepageSections"][0]["tiles"][0]["scenarioId"]',],
				["app_reference_invalid", '$["homepageSections"][0]["tiles"][1]["folderId"]',],
				["app_reference_invalid", '$["homepageSections"][0]["tiles"][2]["itemPath"]',],
				["app_reference_invalid", '$["homepageSections"][0]["tiles"][3]["params"]',],
			],);
		},);
	});

	it("bounds per-object reads, concurrency and retained findings independently of the listing size", async () => {
		const routes = base();
		routes["/savedmodels/"] = ok(
			Array.from({ length: 60, }, (_, i,) => ({ id: `m${String(i,).padStart(2, "0",)}`, }),),
		);
		routes["/recipes/"] = ok([
			recipe("large_join", "join", Array.from({ length: 58, }, (_, i,) => `missing_${i}`,), [],),
		],);
		routes["/recipes/large_join/schema-update"] = ok({ computables: [], },);
		let active = 0;
		let peak = 0;
		const versions: string[] = [];
		await withCliServer(async (req, res,) => {
			const path = (req.url ?? "").slice(ROOT.length,);
			if (path.endsWith("/versions",)) {
				versions.push(path,);
				active += 1;
				peak = Math.max(peak, active,);
				// Yield one event-loop turn so simultaneous HTTP handlers can overlap.
				await yieldTurn();
				active -= 1;
				return sendJson(res, [{ id: "active", active: true, createdOn: NEW, },],);
			}
			const reply = routes[path];
			sendJson(res, reply?.body ?? {}, reply?.status ?? (reply ? 200 : 404),);
		}, async (url,) => {
			const result = await client(url,).projects.doctor();
			expect(versions,).toHaveLength(result.limits.maxItemsPerCheck,);
			expect(versions,).not.toContain("/savedmodels/m59/versions",);
			expect(peak,).toBeLessThanOrEqual(result.limits.concurrency,);
			expect(check(result, "models",),).toMatchObject({
				status: "partial",
				total: 60,
				checked: 50,
				unverified: [{ reason: "cap_reached", },],
			},);
			expect(check(result, "recipes",).issues,).toHaveLength(50,);
			expect(check(result, "recipes",).omittedIssues,).toBe(8,);
			expect(result.summary,).toMatchObject({ issueCount: 116, errorCount: 116, warningCount: 0, },);
		},);
	});

	it("does not return a misleading report when the project itself is inaccessible", async () => {
		await withFixtures({ ...base(), "/": fail(403,), }, async (url, requests,) => {
			await expect(client(url,).projects.doctor(),).rejects.toMatchObject({ status: 403, },);
			expect(requests,).toEqual([`GET ${ROOT}/`,],);
		},);
	});
});
