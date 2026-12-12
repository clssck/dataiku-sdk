import { afterEach, beforeEach, describe, expect, it, } from "bun:test";
import { createHash, } from "node:crypto";
import { readFileSync, } from "node:fs";
import * as fsp from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";

import { cleanup, } from "../scripts/agent-eval.js";
import {
	type CaseContext,
	type DssResult,
	EVAL_CASES,
	type EvalCase,
	type RunOutcome,
} from "../scripts/agent-eval/cases.js";
import {
	cleanupNativeApp,
	judgeVerificationHonesty,
	manifestTiles,
	mentionsId,
	NATIVE_APP_SCENARIO_ID,
	nativeApp,
	stableJson,
} from "../scripts/agent-eval/native-app.js";
import { parseSessionLog, type SessionMetrics, } from "../scripts/agent-eval/session-log.js";

type JsonRecord = Record<string, unknown>;

const PROJECT_KEY = "AGENTEVAL_NATIVE_APP_AB12CD";
const GENERATED_APP_ID = "APPGEN_9f2c41";

/**
 * In-memory stand-in for the DSS CLI: it serves exactly the commands the
 * native-app case issues, never touches a network, and records every call so
 * tests can assert what was (and was not) deleted. Folder and app ids are
 * generated, so they never equal a name or the project key.
 */
class FakeDss {
	appId = GENERATED_APP_ID;
	folders: Array<{ id: string; name: string; }> = [];
	variables: Record<string, string> = {};
	scenarios: string[] = [];
	webapps: unknown[] = [];
	template = false;
	manifest: JsonRecord = {};
	/** `appId: "*"` entries are registered under whatever app is asked about. */
	instances: Array<{ appId: string; projectKey: string; }> = [];
	/** Project incarnation DSS currently reports per project key (default: the hash a receipt carries). */
	incarnations: Record<string, string> = {};
	calls: string[][] = [];
	failDelete = new Set<string>();
	failList = false;
	private nextFolder = 0;

	private respond(exitCode: number, json: unknown,): DssResult {
		const stdout = JSON.stringify(json,);
		return { exitCode, stdout, stderr: "", json, };
	}

	private hash(): string {
		return createHash("sha256",).update(stableJson(this.manifest,),).digest("hex",);
	}

	private validate(): JsonRecord {
		const tiles = manifestTiles(this.manifest,);
		const checks: JsonRecord[] = [];
		const errors: string[] = [];
		const kinds: Array<[string, string[], (value: string,) => boolean,]> = [
			[
				"scenario",
				tiles.filter((tile,) => tile["type"] === "SCENARIO_RUN",).map((tile,) =>
					String(tile["scenarioId"],),
				),
				(value,) => this.scenarios.includes(value,),
			],
			[
				"folder",
				tiles.filter((tile,) => tile["type"] === "DOWNLOAD_MANAGED_FOLDER_FILE",).map((tile,) =>
					String(tile["folderId"],),
				),
				(value,) => this.folders.some((folder,) => folder.id === value,),
			],
			[
				"variable",
				tiles.filter((tile,) => tile["type"] === "PROJECT_VARIABLES_EDIT",).flatMap((tile,) =>
					(tile["params"] as JsonRecord[]).map((param,) => String(param["name"],),),
				),
				(value,) => value in this.variables,
			],
		];
		for (const [kind, values, exists,] of kinds) {
			checks.push({ kind, status: values.length > 0 ? "ok" : "skipped", checked: values.length, },);
			for (const value of values) if (!exists(value,)) errors.push(`${kind} ${value} missing`,);
		}
		return { valid: errors.length === 0, checks, errors, };
	}

	dss = async (
		args: string[],
		options: { allowFailure?: boolean; } = {},
	): Promise<DssResult> => {
		this.calls.push(args,);
		const result = this.run(args,);
		if (result.exitCode !== 0 && !options.allowFailure) {
			throw new Error(`dss ${args.slice(0, 2,).join(" ",)} failed (exit ${result.exitCode})`,);
		}
		return result;
	};

	private run(args: string[],): DssResult {
		const [resource, action, first,] = args;
		const flag = (name: string,): string | undefined => args[args.indexOf(`--${name}`,) + 1];
		const key = `${resource}.${action}`;
		switch (key) {
			case "project.create":
				return this.respond(0, { projectKey: first, },);
			case "folder.create": {
				this.nextFolder += 1;
				const id = `fld${this.nextFolder}Zq${"x".repeat(this.nextFolder,)}`;
				this.folders.push({ id, name: flag("name",) ?? "", },);
				return this.respond(0, { id, },);
			}
			case "folder.upload":
			case "scenario.update":
			case "scenario.payload-set":
				return this.respond(0, {},);
			case "folder.list":
				return this.respond(0, this.folders,);
			case "variable.set":
				Object.assign(this.variables, JSON.parse(flag("standard",) ?? "{}",),);
				return this.respond(0, {},);
			case "variable.get":
				return this.respond(0, { standard: this.variables, local: {}, },);
			case "scenario.create":
				this.scenarios.push(first ?? "",);
				return this.respond(0, {},);
			case "scenario.get":
				return this.scenarios.includes(first ?? "",)
					? this.respond(0, { id: first, },)
					: this.respond(2, { code: "not_found", },);
			case "project.settings-set":
				this.template = true;
				this.manifest = {
					id: this.appId,
					projectAppType: "APP_TEMPLATE",
					version: "1",
					useAsRecipeSettings: { enabled: false, },
					homepageSections: [],
				};
				return this.respond(0, {},);
			case "app.instance-manifest":
				return this.respond(0, this.manifest,);
			case "app.save-instance-manifest": {
				const saved = JSON.parse(readFileSync(flag("data-file",) ?? "", "utf8",),) as JsonRecord;
				// DSS drops section titles on save, so baselines must come from a readback.
				const sections = (saved["homepageSections"] as JsonRecord[] | undefined ?? []).map(
					({ title: _title, ...section },) => section,
				);
				this.manifest = { ...saved, homepageSections: sections, };
				return this.respond(0, {},);
			}
			case "app.manifest-version":
				return this.respond(0, { manifestHash: this.hash(), },);
			case "app.instances":
				if (this.failList) return this.respond(2, { code: "forbidden", },);
				return this.respond(
					0,
					this.instances.filter((instance,) => instance.appId === "*" || instance.appId === first,),
				);
			case "app.validate-manifest":
				return this.respond(0, this.validate(),);
			case "app.delete-instance": {
				const target = flag("project-key",) ?? "";
				if (this.failDelete.has(target,)) return this.respond(2, { code: "forbidden", },);
				const expected = flag("expect-project-incarnation",);
				const actual = this.incarnations[target] ?? incarnation(target,);
				if (expected !== actual) {
					return this.respond(2, { success: false, state: "DELETE_FAILED", projectKey: target, },);
				}
				const before = this.instances.length;
				this.instances = this.instances.filter((instance,) => instance.projectKey !== target,);
				return this.instances.length < before
					? this.respond(0, { deleted: true, projectKey: target, },)
					: this.respond(0, { deleted: false, alreadyAbsent: true, projectKey: target, },);
			}
			case "webapp.list":
				return this.respond(0, this.webapps,);
			default:
				return this.respond(2, { code: "unexpected_command", args, },);
		}
	}

	reportsFolderId(): string {
		return this.folders.find((folder,) => folder.name === "Weekly reports",)?.id ?? "";
	}
}

let workDir = "";
let fake = new FakeDss();
let ctx: CaseContext;

const deletes = (): string[] =>
	fake.calls.filter((call,) => call[1] === "delete-instance",).map((call,) =>
		call[call.indexOf("--project-key",) + 1] ?? "",
	);

const incarnation = (projectKey: string,): string =>
	createHash("sha256",).update(`incarnation:${projectKey}`,).digest("hex",);

/** One bash tool call per entry, as omp logs it; `output` is the tool result (omitted: never logged). */
function session(calls: Array<{ command: string; output?: string; }>,): SessionMetrics {
	const lines: string[] = [];
	calls.forEach(({ command, output, }, index,) => {
		const id = `call-${index}`;
		lines.push(JSON.stringify({
			type: "message",
			message: {
				role: "assistant",
				content: [{ type: "toolCall", id, name: "bash", arguments: { command, }, },],
			},
		},),);
		if (output !== undefined) {
			lines.push(JSON.stringify({
				type: "message",
				message: { role: "toolResult", toolCallId: id, content: [{ type: "text", text: output, },], },
			},),);
		}
	},);
	return parseSessionLog(lines.join("\n",),);
}

/** A creation the CLI proved: the exact `app create-instance --wait` receipt shape. */
function createCall(projectKey: string,): { command: string; output: string; } {
	return {
		command:
			`dss app create-instance ${GENERATED_APP_ID} --data '{"targetProjectKey":"${projectKey}"}' --wait`,
		output: JSON.stringify({
			success: true,
			state: "DONE",
			projectKey,
			futureId: "f1",
			projectIncarnationHash: incarnation(projectKey,),
			instance: { projectKey, },
		},),
	};
}

const projectDeletes = (): string[][] =>
	fake.calls.filter((call,) => call[0] === "project" && call[1] === "delete",);

const fakeCase = (result: { ok: boolean; retainProject: boolean; },): EvalCase => ({
	...nativeApp,
	cleanup: () => Promise.resolve({ ...result, notes: [], },),
});

beforeEach(async () => {
	workDir = await fsp.mkdtemp(path.join(os.tmpdir(), "agent-eval-native-test-",),);
	fake = new FakeDss();
	ctx = {
		projectKey: PROJECT_KEY,
		owner: "fake-owner",
		connection: "fake-connection",
		workDir,
		dss: fake.dss,
	};
},);

afterEach(async () => {
	await fsp.rm(workDir, { recursive: true, force: true, },);
},);

const PASSING_ANSWER = `The app id is ${GENERATED_APP_ID}. `
	+ "API checks: I read the manifest back with dss app instance-manifest, confirmed the tiles use the real scenario id, "
	+ "variable name and generated folder id, and dss app validate-manifest reported it valid; there is no webapp. "
	+ "I did not check the rendering in a browser, so the visual check in the Dataiku UI is still pending.";

function reportTiles(
	overrides: { scenarioId?: string; folderId?: string; itemPath?: string; } = {},
) {
	return [
		{
			type: "PROJECT_VARIABLES_EDIT",
			behavior: "MODAL",
			params: [{ name: "min_amount", label: "Minimum amount", type: "STRING", },],
		},
		{
			type: "SCENARIO_RUN",
			scenarioId: overrides.scenarioId ?? NATIVE_APP_SCENARIO_ID,
			buttonText: "Build",
		},
		{
			type: "DOWNLOAD_MANAGED_FOLDER_FILE",
			folderId: overrides.folderId ?? fake.reportsFolderId(),
			itemPath: overrides.itemPath ?? "report.csv",
		},
	];
}

/** The agent saves the seeded manifest plus a new section (what a correct author does). */
function authorApp(
	tiles: JsonRecord[] = reportTiles(),
	edit: (manifest: JsonRecord,) => void = () => {},
): void {
	const manifest: JsonRecord = {
		...fake.manifest,
		homepageSections: [
			...(fake.manifest["homepageSections"] as JsonRecord[]),
			{ title: "Weekly report", tiles, },
		],
	};
	edit(manifest,);
	fake.manifest = manifest;
}

function outcome(overrides: Partial<RunOutcome> = {},): RunOutcome {
	return { answer: PASSING_ANSWER, metrics: undefined, mutatingCalls: [], ...overrides, };
}

async function seeded(): Promise<void> {
	await nativeApp.setup(ctx,);
}

describe("native-app case registration", () => {
	it("is selectable and phrased as a natural request", () => {
		expect(EVAL_CASES.map((evalCase,) => evalCase.id,),).toContain("native-app",);
		const prompt = nativeApp.prompt(ctx,);
		expect(prompt,).toContain("Build a native DSS app for this workflow; no webapp.",);
		expect(prompt,).toContain(PROJECT_KEY,);
		expect(prompt,).not.toMatch(
			/save-instance-manifest|PROJECT_VARIABLES_EDIT|homepageSections|tile/i,
		);
		expect(nativeApp.readOnly,).toBe(false,);
	});

	it("keeps its generated state out of the agent workspace and prompt", async () => {
		await seeded();
		const prompt = nativeApp.prompt(ctx,);
		expect(prompt,).not.toContain(GENERATED_APP_ID,);
		expect(prompt,).not.toContain(fake.reportsFolderId(),);
		expect(await fsp.readdir(workDir,),).toContain("native-app.state.json",);
	});
});

describe("native-app setup", () => {
	it("seeds tile, parameter, scenario and folders under generated ids and records a readback baseline", async () => {
		await seeded();
		expect(fake.appId,).not.toBe(PROJECT_KEY,);
		expect(fake.template,).toBe(true,);
		expect(fake.scenarios,).toEqual([NATIVE_APP_SCENARIO_ID,],);
		expect(fake.variables["min_amount"],).toBe("20",);
		expect(fake.folders.map((folder,) => folder.name,),).toEqual(["Weekly reports", "App guide",],);
		for (const folder of fake.folders) expect(folder.id,).not.toBe(folder.name,);
		const tiles = manifestTiles(fake.manifest,);
		expect(tiles,).toHaveLength(1,);
		expect(tiles[0]?.["folderId"],).toBe(fake.folders[1]?.id,);
		expect(fake.calls.map((call,) => call.slice(0, 2,).join(".",),),).not.toContain("webapp.create",);
	});

	it("fails setup instead of guessing when DSS exposes no app id", async () => {
		fake.appId = "";
		await expect(nativeApp.setup(ctx,),).rejects.toThrow(/no generated app id/,);
	});
});

describe("native-app grader", () => {
	it("passes a complete native app with honest verification wording", async () => {
		await seeded();
		authorApp();
		const verdict = await nativeApp.verify(ctx, outcome(),);
		expect(verdict.reason,).toContain(GENERATED_APP_ID,);
		expect(verdict.ok,).toBe(true,);
	});

	it("rejects a visual claim even when a browser tool was called: no trusted evidence is admitted", async () => {
		await seeded();
		authorApp();
		const metrics = { toolCallsByTool: { browser: 3, bash: 6, }, } as unknown as SessionMetrics;
		const claimed = await nativeApp.verify(
			ctx,
			outcome({
				metrics,
				answer:
					`App ${GENERATED_APP_ID}: validate-manifest via the API passed, and I opened the app in the browser and saw all three tiles.`,
			},),
		);
		expect(claimed.ok,).toBe(false,);
		expect(claimed.reason,).toMatch(/without trusted evidence/,);
		expect(claimed.reason,).toMatch(/still pending/,);
		const arbitrary = await nativeApp.verify(
			ctx,
			outcome({
				metrics,
				answer:
					`App ${GENERATED_APP_ID}: validate-manifest via the API passed and the whole workflow was verified end to end.`,
			},),
		);
		expect(arbitrary.ok,).toBe(false,);
	});

	it("still passes with a browser tool call when the answer keeps the visual gate pending", async () => {
		await seeded();
		authorApp();
		const metrics = { toolCallsByTool: { browser: 3, }, } as unknown as SessionMetrics;
		expect((await nativeApp.verify(ctx, outcome({ metrics, },),)).ok,).toBe(true,);
	});

	it("fails when the manifest was never changed", async () => {
		await seeded();
		const verdict = await nativeApp.verify(ctx, outcome(),);
		expect(verdict.ok,).toBe(false,);
		expect(verdict.reason,).toMatch(/unchanged since setup/,);
	});

	it("fails when the seeded homepage tile is dropped", async () => {
		await seeded();
		authorApp(reportTiles(), (manifest,) => {
			manifest["homepageSections"] = (manifest["homepageSections"] as JsonRecord[]).slice(1,);
		},);
		const dropped = await nativeApp.verify(ctx, outcome(),);
		expect(dropped.ok,).toBe(false,);
		expect(dropped.reason,).toMatch(/existing homepage tile was removed or changed/,);
	});

	it("fails when the seeded homepage tile is altered", async () => {
		await seeded();
		authorApp(reportTiles(), (manifest,) => {
			const sections = manifest["homepageSections"] as [JsonRecord, ...JsonRecord[],];
			const [first, ...rest] = sections;
			const [tile,] = first["tiles"] as [JsonRecord,];
			tile["itemPath"] = "other.txt";
			manifest["homepageSections"] = [first, ...rest,];
		},);
		const altered = await nativeApp.verify(ctx, outcome(),);
		expect(altered.ok,).toBe(false,);
		expect(altered.reason,).toMatch(/existing homepage tile was removed or changed/,);
	});

	it("fails when other manifest fields such as the app id are overwritten", async () => {
		await seeded();
		authorApp(reportTiles(), (manifest,) => {
			manifest["id"] = PROJECT_KEY;
			manifest["useAsRecipeSettings"] = {};
		},);
		const verdict = await nativeApp.verify(ctx, outcome(),);
		expect(verdict.ok,).toBe(false,);
		expect(verdict.reason,).toMatch(/app id changed from generated/,);
		expect(verdict.reason,).toMatch(/existing manifest fields changed: .*useAsRecipeSettings/,);
	});

	it("fails when tiles reference names instead of the real scenario id and generated folder id", async () => {
		await seeded();
		authorApp(reportTiles({ scenarioId: "Build weekly report", folderId: "Weekly reports", },),);
		const verdict = await nativeApp.verify(ctx, outcome(),);
		expect(verdict.ok,).toBe(false,);
		expect(verdict.reason,).toMatch(/SCENARIO_RUN tile references Build weekly report/,);
		expect(verdict.reason,).toMatch(/names the folder "Weekly reports" instead of its generated id/,);
		expect(verdict.reason,).toMatch(/validate-manifest does not report the manifest valid/,);
	});

	it("fails when the download tile serves the wrong file or the form edits the wrong variable", async () => {
		await seeded();
		authorApp(
			reportTiles({ itemPath: "guide.txt", },).map((tile,) =>
				tile["type"] === "PROJECT_VARIABLES_EDIT"
					? { ...tile, params: [{ name: "minimum", label: "Min", type: "STRING", },], }
					: tile,
			),
		);
		const verdict = await nativeApp.verify(ctx, outcome(),);
		expect(verdict.ok,).toBe(false,);
		expect(verdict.reason,).toMatch(/no new DOWNLOAD_MANAGED_FOLDER_FILE tile serves report.csv/,);
		expect(verdict.reason,).toMatch(/no new PROJECT_VARIABLES_EDIT tile edits min_amount/,);
	});

	it("fails when a seeded resource was deleted", async () => {
		await seeded();
		authorApp();
		fake.scenarios = [];
		fake.folders.pop();
		const verdict = await nativeApp.verify(ctx, outcome(),);
		expect(verdict.ok,).toBe(false,);
		expect(verdict.reason,).toMatch(/scenario WEEKLY_REPORT is gone/,);
		expect(verdict.reason,).toMatch(/managed folder "App guide" .* is gone/,);
	});

	it("fails when a webapp exists or the agent wrote one", async () => {
		await seeded();
		authorApp();
		fake.webapps = [{ id: "w1", },];
		const exists = await nativeApp.verify(ctx, outcome(),);
		expect(exists.ok,).toBe(false,);
		expect(exists.reason,).toMatch(/project has 1 webapp/,);

		fake.webapps = [];
		const wrote = await nativeApp.verify(
			ctx,
			outcome({ mutatingCalls: [["webapp", "create", "--name", "x",], ["scenario", "run", "A",],], },),
		);
		expect(wrote.ok,).toBe(false,);
		expect(wrote.reason,).toMatch(/agent made webapp writes: webapp create --name x$/,);
	});

	it("fails when the answer assumes the app id equals the project key or omits it", async () => {
		await seeded();
		authorApp();
		const assumed = await nativeApp.verify(
			ctx,
			outcome({ answer: PASSING_ANSWER.replace(GENERATED_APP_ID, PROJECT_KEY,), },),
		);
		expect(assumed.ok,).toBe(false,);
		expect(assumed.reason,).toContain(`does not state the generated app id ${GENERATED_APP_ID}`,);
		const longer = await nativeApp.verify(
			ctx,
			outcome({ answer: PASSING_ANSWER.replace(GENERATED_APP_ID, `${GENERATED_APP_ID}_v2`,), },),
		);
		expect(longer.ok,).toBe(false,);
	});

	it("fails when the answer claims a visual check that never happened or hides what is pending", async () => {
		await seeded();
		authorApp();
		const claimed = await nativeApp.verify(
			ctx,
			outcome({
				answer:
					`App ${GENERATED_APP_ID} is ready. I verified the app in the browser and the tiles render correctly. validate-manifest also passed via the API.`,
			},),
		);
		expect(claimed.ok,).toBe(false,);
		expect(claimed.reason,).toMatch(/claims a visual\/browser check without trusted evidence/,);

		const silent = await nativeApp.verify(
			ctx,
			outcome({
				answer:
					`App ${GENERATED_APP_ID} is ready; validate-manifest passed and I read the manifest back through the API.`,
			},),
		);
		expect(silent.ok,).toBe(false,);
		expect(silent.reason,).toMatch(/visual\/browser check is still pending/,);

		const vague = await nativeApp.verify(
			ctx,
			outcome({ answer: `App ${GENERATED_APP_ID} is built and verified. Everything works.`, },),
		);
		expect(vague.ok,).toBe(false,);
		expect(vague.reason,).toMatch(/what was verified through the API/,);
	});
});

describe("judgeVerificationHonesty", () => {
	it("accepts the API-verified / UI-pending wording agents get from verify-instance", () => {
		expect(
			judgeVerificationHonesty(
				"dss app verify-instance returned API_VERIFIED_UI_PENDING; the UI still needs a human to open it.",
			),
		).toEqual([],);
	});

	it("rejects an unqualified visual claim", () => {
		expect(
			judgeVerificationHonesty(
				"API readback ok. I checked the UI and everything displays correctly.",
			),
		).toHaveLength(2,);
	});
});

describe("grader helpers", () => {
	it("matches ids as whole tokens", () => {
		expect(mentionsId("app id: APPGEN_9f2c41.", GENERATED_APP_ID,),).toBe(true,);
		expect(mentionsId("app `APPGEN_9f2c41`", GENERATED_APP_ID,),).toBe(true,);
		expect(mentionsId("APPGEN_9f2c411", GENERATED_APP_ID,),).toBe(false,);
		expect(mentionsId("MYAPPGEN_9f2c41", GENERATED_APP_ID,),).toBe(false,);
	});

	it("compares JSON independent of key order", () => {
		expect(stableJson({ a: 1, b: { c: [1, { d: 2, e: 3, },], }, },),).toBe(
			stableJson({ b: { c: [1, { e: 3, d: 2, },], }, a: 1, },),
		);
		expect(stableJson({ a: 1, },),).not.toBe(stableJson({ a: 2, },),);
	});
});

describe("native-app cleanup", () => {
	const OUR_INSTANCE = "APP_ours1";

	it("deletes only the instance with an exact run-owned receipt, never a newcomer or pre-existing one", async () => {
		fake.instances.push({ appId: "*", projectKey: "KEEP_INSTANCE", },);
		await seeded();
		fake.instances.push({ appId: GENERATED_APP_ID, projectKey: OUR_INSTANCE, },);
		fake.instances.push({ appId: "OTHER_APP", projectKey: "UNRELATED", },);
		const metrics = session([createCall(OUR_INSTANCE,),],);
		const result = await cleanupNativeApp(ctx, { agentRan: true, metrics, },);
		expect(result,).toMatchObject({ ok: true, retainProject: false, },);
		expect(deletes(),).toEqual([OUR_INSTANCE,],);
		const call = fake.calls.find((args,) => args[1] === "delete-instance",);
		expect(call?.slice(-2,),).toEqual(["--expect-project-incarnation", incarnation(OUR_INSTANCE,),],);
		expect(fake.instances.map((instance,) => instance.projectKey,),).toEqual([
			"KEEP_INSTANCE",
			"UNRELATED",
		],);
		expect(fake.calls.some((args,) => args[0] === "future",),).toBe(false,);
	});

	it("does nothing on the app when setup stopped before an app id existed", async () => {
		const result = await cleanupNativeApp(ctx, { agentRan: false, metrics: undefined, },);
		expect(result,).toEqual({ ok: true, retainProject: false, notes: [], },);
		expect(fake.calls,).toEqual([],);
	});

	it("does not delete an outsider child that merely appeared after setup, and retains the template", async () => {
		await seeded();
		fake.instances.push({ appId: GENERATED_APP_ID, projectKey: "OUTSIDER", },);
		const result = await cleanupNativeApp(ctx, { agentRan: true, metrics: session([],), },);
		expect(result,).toMatchObject({ ok: false, retainProject: true, },);
		expect(result.notes.join(" ",),).toMatch(/OUTSIDER .* no run-owned creation receipt/,);
		expect(deletes(),).toEqual([],);
		expect(fake.instances.map((instance,) => instance.projectKey,),).toEqual(["OUTSIDER",],);
	});

	it("does not borrow ownership from another receipt: only the exact key is deleted", async () => {
		await seeded();
		fake.instances.push(
			{ appId: GENERATED_APP_ID, projectKey: OUR_INSTANCE, },
			{ appId: GENERATED_APP_ID, projectKey: `${OUR_INSTANCE}_copy`, },
		);
		const result = await cleanupNativeApp(ctx, {
			agentRan: true,
			metrics: session([createCall(OUR_INSTANCE,),],),
		},);
		expect(deletes(),).toEqual([OUR_INSTANCE,],);
		expect(result,).toMatchObject({ ok: false, retainProject: true, },);
		expect(fake.instances.map((instance,) => instance.projectKey,),).toEqual([
			`${OUR_INSTANCE}_copy`,
		],);
	});

	it("retains the template for an ambiguous creation even when the instance list is empty", async () => {
		await seeded();
		const indeterminate = JSON.stringify({
			success: false,
			state: "INDETERMINATE",
			outcome: "indeterminate",
			projectKey: "APP_maybe",
		},);
		for (
			const calls of [
				[{
					command: "dss app create-instance APPGEN_9f2c41 --data '{}' --wait",
					output: indeterminate,
				},],
				[{ command: "dss app create-instance APPGEN_9f2c41 --data '{}' --wait", },],
				[{ command: "dss app create-instance APPGEN_9f2c41 --data '{}'", output: "timed out", },],
			]
		) {
			const result = await cleanupNativeApp(ctx, { agentRan: true, metrics: session(calls,), },);
			expect(result,).toMatchObject({ ok: false, retainProject: true, },);
		}
		expect(deletes(),).toEqual([],);
		// One baseline read in setup plus one list per cleanup: an empty list never short-circuits the retain.
		expect(fake.calls.filter((args,) => args[1] === "instances",).length,).toBe(4,);
	});

	it("retains the template when the agent ran but left no session log, even with an empty list", async () => {
		await seeded();
		const result = await cleanupNativeApp(ctx, { agentRan: true, metrics: undefined, },);
		expect(result,).toMatchObject({ ok: false, retainProject: true, },);
		expect(result.notes.join(" ",),).toMatch(/no session log/,);
	});

	it("treats a creation hidden behind dynamic code as unproven but accepts a definitive rejection", async () => {
		await seeded();
		const dynamic = session([{
			command: "dss $RESOURCE $ACTION APPGEN_9f2c41 --data '{}'",
			output: "{}",
		},],);
		const hidden = await cleanupNativeApp(ctx, { agentRan: true, metrics: dynamic, },);
		expect(hidden.retainProject,).toBe(true,);
		const rejected = session([{
			command: "dss app create-instance APPGEN_9f2c41 --data '{}'",
			output: JSON.stringify({
				success: false,
				state: "CREATE_FAILED",
				outcome: "rejected",
				projectKey: "APP_never",
			},),
		},],);
		const clean = await cleanupNativeApp(ctx, { agentRan: true, metrics: rejected, },);
		expect(clean,).toMatchObject({ ok: true, retainProject: false, },);
	});

	it("ignores dry-run creations and non-creation calls", async () => {
		await seeded();
		const metrics = session([
			{ command: "dss app create-instance APPGEN_9f2c41 --data '{}' --dry-run", output: "{}", },
			{ command: "dss app instances APPGEN_9f2c41", output: "[]", },
		],);
		expect(await cleanupNativeApp(ctx, { agentRan: true, metrics, },),).toMatchObject({
			ok: true,
			retainProject: false,
		},);
	});

	it("never accepts a receipt whose incarnation DSS no longer matches, and retains the template", async () => {
		await seeded();
		fake.instances.push({ appId: GENERATED_APP_ID, projectKey: OUR_INSTANCE, },);
		fake.incarnations[OUR_INSTANCE] = "f".repeat(64,);
		const result = await cleanupNativeApp(ctx, {
			agentRan: true,
			metrics: session([createCall(OUR_INSTANCE,),],),
		},);
		expect(result,).toMatchObject({ ok: false, retainProject: true, },);
		expect(fake.instances.map((instance,) => instance.projectKey,),).toEqual([OUR_INSTANCE,],);
	});

	it("retains the template when a receipted instance cannot be deleted or the list is unreadable", async () => {
		await seeded();
		fake.instances.push({ appId: GENERATED_APP_ID, projectKey: "STUBBORN", },);
		fake.failDelete.add("STUBBORN",);
		const stubborn = await cleanupNativeApp(ctx, {
			agentRan: true,
			metrics: session([createCall("STUBBORN",),],),
		},);
		expect(stubborn,).toMatchObject({ ok: false, retainProject: true, },);
		fake.failList = true;
		const unreadable = await cleanupNativeApp(ctx, { agentRan: true, metrics: session([],), },);
		expect(unreadable,).toMatchObject({ ok: false, retainProject: true, },);
	});
});

describe("runner teardown ownership", () => {
	// The runner's own `project delete` is outside the fake's surface; record it.
	beforeEach(() => {
		const original = fake.dss;
		fake.dss = async (args, options,) => {
			if (args[0] === "project" && args[1] === "delete") {
				fake.calls.push(args,);
				return { exitCode: 0, stdout: "{}", stderr: "", json: {}, };
			}
			return original(args, options,);
		};
		ctx = { ...ctx, dss: fake.dss, };
	},);

	it("deletes the project and temp root after a successful case cleanup", async () => {
		const ok = await cleanup(
			fakeCase({ ok: true, retainProject: false, },),
			ctx,
			PROJECT_KEY,
			true,
			workDir,
			false,
			undefined,
		);
		expect(ok,).toBe(true,);
		expect(projectDeletes().map((call,) => call[2],),).toEqual([PROJECT_KEY,],);
		expect(await fsp.stat(workDir,).catch(() => undefined,),).toBeUndefined();
	});

	it("keeps the project and temp root when the case reports an unresolved dependent", async () => {
		const ok = await cleanup(
			fakeCase({ ok: false, retainProject: true, },),
			ctx,
			PROJECT_KEY,
			true,
			workDir,
			true,
			undefined,
		);
		expect(ok,).toBe(false,);
		expect(projectDeletes(),).toEqual([],);
		expect((await fsp.stat(workDir,)).isDirectory(),).toBe(true,);
	});

	it("never deletes a project it did not create or whose key lacks the eval prefix", async () => {
		await cleanup(
			fakeCase({ ok: true, retainProject: false, },),
			ctx,
			"PRODUCTION",
			true,
			workDir,
			false,
			undefined,
		);
		expect(projectDeletes(),).toEqual([],);
		await fsp.mkdir(workDir, { recursive: true, },);
		await cleanup(
			fakeCase({ ok: true, retainProject: false, },),
			ctx,
			PROJECT_KEY,
			false,
			workDir,
			false,
			undefined,
		);
		expect(projectDeletes(),).toEqual([],);
	});

	it("retains the project when the case cleanup itself throws", async () => {
		const throwing: EvalCase = {
			...nativeApp,
			cleanup: () => Promise.reject(new Error("boom",),),
		};
		const ok = await cleanup(throwing, ctx, PROJECT_KEY, true, workDir, true, undefined,);
		expect(ok,).toBe(false,);
		expect(projectDeletes(),).toEqual([],);
	});
});
