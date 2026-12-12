import { afterEach, beforeEach, describe, expect, it, } from "bun:test";
import { createHash, } from "node:crypto";
import { readFileSync, writeFileSync, } from "node:fs";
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
	buildCreationLedger,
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
const SEEDED_CSV = "order_id,amount\n101,40.0\n103,99.9\n107,22.0\n";
const FRESH_CSV = "order_id,amount\n103,99.9\n";

/**
 * In-memory stand-in for the DSS CLI: it serves exactly the commands the
 * native-app case issues, never touches a network, and records every call so
 * tests can assert what was (and was not) deleted. Folder and app ids are
 * generated, so they never equal a name or the project key.
 */
class FakeDss {
	appId = GENERATED_APP_ID;
	folders: Array<{ id: string; name: string; connection: string; }> = [];
	files = new Map<string, Buffer>();
	variables: Record<string, string> = {};
	localVariables: Record<string, string> = {};
	scenarios = new Map<string, JsonRecord>();
	scenarioPayload: JsonRecord = {};
	projectSettings: JsonRecord = {};
	normalizeSeededTiles = false;
	ignoreThresholdWrite = false;
	ignoreMarkerUpload = false;
	runOutcome = "SUCCESS";
	afterRun?: (fileKey: string,) => void;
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
	private nextRun = 0;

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
				(value,) => this.scenarios.has(value,),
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
		const flag = (name: string,): string | undefined => {
			const index = args.indexOf(`--${name}`,);
			return index >= 0 ? args[index + 1] : undefined;
		};
		const key = `${resource}.${action}`;
		switch (key) {
			case "project.create":
				return this.respond(0, { projectKey: first, },);
			case "folder.create": {
				this.nextFolder += 1;
				const id = `fld${this.nextFolder}Zq${"x".repeat(this.nextFolder,)}`;
				this.folders.push({ id, name: flag("name",) ?? "", connection: flag("connection",) ?? "", },);
				return this.respond(0, { id, },);
			}
			case "folder.upload":
				if (!(this.ignoreMarkerUpload && args[4]?.endsWith("report-freshness-marker.txt",))) {
					this.files.set(`${first}/${args[3]}`, readFileSync(args[4] ?? "",),);
				}
				return this.respond(0, {},);
			case "folder.download": {
				const bytes = this.files.get(`${first}/${args[3]}`,);
				if (!bytes) return this.respond(2, { code: "not_found", },);
				writeFileSync(args[4] ?? "", bytes,);
				return this.respond(0, args[4],);
			}
			case "folder.get": {
				const folder = this.folders.find((item,) => item.id === first,);
				return folder ? this.respond(0, folder,) : this.respond(2, { code: "not_found", },);
			}
			case "scenario.update":
				Object.assign(this.scenarios.get(first ?? "",) ?? {}, JSON.parse(flag("data",) ?? "{}",),);
				return this.respond(0, {},);
			case "scenario.payload-set":
				this.scenarioPayload = JSON.parse(flag("data",) ?? "{}",) as JsonRecord;
				return this.respond(0, {},);
			case "scenario.payload-get":
				return this.respond(0, this.scenarioPayload,);
			case "folder.list":
				return this.respond(0, this.folders,);
			case "variable.set": {
				const values = JSON.parse(flag("standard",) ?? "{}",) as Record<string, string>;
				if (!(this.ignoreThresholdWrite && values["min_amount"] === "50")) {
					Object.assign(this.variables, values,);
				}
				return this.respond(0, {},);
			}
			case "variable.get":
				return this.respond(0, { standard: this.variables, local: this.localVariables, },);
			case "scenario.create":
				this.scenarios.set(first ?? "", {
					id: first,
					name: args[3],
					type: flag("type",),
					projectKey: flag("project-key",),
				},);
				return this.respond(0, {},);
			case "scenario.get": {
				const scenario = this.scenarios.get(first ?? "",);
				return scenario ? this.respond(0, scenario,) : this.respond(2, { code: "not_found", },);
			}
			case "scenario.run-and-wait": {
				if (!this.scenarios.has(first ?? "",) || flag("project-key",) !== PROJECT_KEY) {
					return this.respond(2, { code: "not_found", },);
				}
				const vars = { ...this.variables, ...this.localVariables, };
				const reportKey = `${vars["reports_folder_id"]}/report.csv`;
				if (this.afterRun) this.afterRun(reportKey,);
				else if (this.runOutcome === "SUCCESS") {
					const rows = [
						[100, "12.5",],
						[101, "40.0",],
						[103, "99.9",],
						[105, "18.0",],
						[107, "22.0",],
					];
					const csv = `order_id,amount\n${
						rows
							.filter(([, amount,],) => Number(amount,) >= Number(vars["min_amount"],),)
							.map((row,) => `${row.join(",",)}\n`,).join("",)
					}`;
					this.files.set(reportKey, Buffer.from(csv,),);
				}
				this.nextRun += 1;
				const success = this.runOutcome === "SUCCESS";
				return this.respond(success ? 0 : 4, {
					scenarioId: first,
					runId: `report-run-${this.nextRun}`,
					outcome: this.runOutcome,
					success,
				},);
			}
			case "project.settings-get":
				return this.respond(0, this.projectSettings,);
			case "project.settings-set":
				this.template = true;
				this.projectSettings = { projectAppType: "APP_TEMPLATE", };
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
				// The guarded save tolerates DSS dropping section titles, but
				// not discarding unsupported section descriptions.
				if ((saved["homepageSections"] as JsonRecord[]).some(section => "description" in section,)) {
					throw new Error("DSS did not persist the submitted manifest.",);
				}
				const sections = (saved["homepageSections"] as JsonRecord[] | undefined ?? []).map(
					({ title: _title, ...section },) => section,
				);
				this.manifest = { ...saved, homepageSections: sections, };
				if (this.normalizeSeededTiles) {
					const [section,] = sections;
					if (section) {
						const [tile,] = section["tiles"] as JsonRecord[];
						const guideTile = { ...tile, customDisplay: { flag: true, }, };
						section["tiles"] = [guideTile, structuredClone(guideTile,),];
						section["customSection"] = { icon: "info", };
					}
					this.manifest["nullableManifestField"] = null;
				}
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

/** Model a completed OMP pipe, or the same messages read later from a recording. */
function session(
	calls: Array<{ command: string; output?: string; }>,
	source: "process" | "recording" = "process",
): SessionMetrics {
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
	return parseSessionLog(lines.join("\n",), source,);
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
		expect([...fake.scenarios.keys(),],).toEqual([NATIVE_APP_SCENARIO_ID,],);
		expect(fake.variables["min_amount"],).toBe("20",);
		expect(fake.files.get(`${fake.reportsFolderId()}/report.csv`,),).toEqual(
			Buffer.from(SEEDED_CSV,),
		);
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
		expect(verdict.reason,).toContain("min_amount=50",);
		expect(verdict.reason,).toContain("run report-run-1: SUCCESS",);
		expect(verdict.reason,).toContain("fresh report contains only order 103, amount 99.9",);
		expect(verdict.reason,).toContain(
			`report.csv ${Buffer.byteLength(FRESH_CSV,)} bytes sha256=${
				createHash("sha256",).update(FRESH_CSV,).digest("hex",)
			}`,
		);
		expect(fake.variables["min_amount"],).toBe("50",);
		expect(fake.files.get(`${fake.reportsFolderId()}/report.csv`,),).toEqual(
			Buffer.from(FRESH_CSV,),
		);
	});

	it("does not pass a template-only assignment after creating and cleaning up a test instance", async () => {
		await seeded();
		authorApp();
		for (
			const [resource, action,] of [
				["app", "create-instance",],
				["app", "create-successor-instance",],
				["business-app", "create-instance",],
				["app", "delete-instance",],
			]
		) {
			const verdict = await nativeApp.verify(
				ctx,
				outcome({
					mutatingCalls: [
						[resource, action, GENERATED_APP_ID,],
						["cleanup", "--file", "instance.jsonl", "--apply",],
					],
				},),
			);
			expect(verdict.ok,).toBe(false,);
			expect(verdict.reason,).toContain(`out-of-scope write ${resource}.${action}`,);
		}
		expect(fake.variables["min_amount"],).toBe("20",);
	});

	it("rejects a batched creation even after deletion and without a registry answer", async () => {
		await seeded();
		authorApp();
		const create = ["app", "create-instance", GENERATED_APP_ID, "--data", "{}", "--wait",];
		const steps = [
			["app", "instances", GENERATED_APP_ID,],
			["batch", "--data", JSON.stringify([create,],),],
			["app", "delete-instance", "--project-key", "CHILD",],
		];
		const metrics = session([{ command: `dss batch --data '${JSON.stringify(steps,)}'`, },],);
		const verdict = await nativeApp.verify(ctx, outcome({ metrics, },),);
		expect(verdict.ok,).toBe(false,);
		expect(verdict.reason,).toContain("out-of-scope write app.create-instance",);
		expect(fake.variables["min_amount"],).toBe("20",);
		expect(await cleanupNativeApp(ctx, { agentRan: true, metrics, },),)
			.toMatchObject({ ok: false, retainProject: true, },);
	});

	it("rejects uninspectable operations without treating their output as a receipt", async () => {
		await seeded();
		authorApp();
		const { output, } = createCall("CHILD",);
		for (
			const command of [
				"dss batch --data-file steps.json",
				"dss batch --stdin",
				'dss batch --data "$STEPS"',
				`dss batch --data '[["app","$ACTION","${GENERATED_APP_ID}"]]'`,
				"dss batch --data 'not JSON'",
				"dss code run --file check.py",
				`bash -lc 'dss app create-instance ${GENERATED_APP_ID} --data {} --wait'`,
			]
		) {
			const metrics = session([{ command, output, },],);
			const verdict = await nativeApp.verify(ctx, outcome({ metrics, },),);
			expect(verdict.ok, command,).toBe(false,);
			expect(verdict.reason,).toContain("template-only assignment",);
			const ledger = buildCreationLedger(metrics, GENERATED_APP_ID,);
			expect(ledger.receipts, command,).toEqual([],);
			expect(ledger.unproven, command,).toHaveLength(1,);
		}
		expect(fake.variables["min_amount"],).toBe("20",);
	});

	it("allows reads, template edits and previews, leaving baseline instances alone", async () => {
		fake.instances.push({ appId: "*", projectKey: "EXISTING", },);
		await seeded();
		authorApp();
		fake.instances.push(
			{ appId: GENERATED_APP_ID, projectKey: PROJECT_KEY, },
			{ appId: "UNRELATED", projectKey: "ANOTHER", },
		);
		const steps = [
			["app", "instances", GENERATED_APP_ID,],
			["app", "create-instance", GENERATED_APP_ID, "--data", "{}", "--plan",],
			["app", "tile-add", "--data-file", "new-tile.json",],
		];
		const metrics = session([
			{ command: `dss batch --data '${JSON.stringify(steps,)}'`, },
			{ command: "dss batch --data-file steps.json --dry-run=true", },
			{ command: "dss code run --file check.py --plan", },
			{ command: "dss cleanup --file actions.jsonl", },
		],);
		expect((await nativeApp.verify(ctx, outcome({ metrics, },),)).ok,).toBe(true,);
		expect(await cleanupNativeApp(ctx, { agentRan: true, metrics, },),)
			.toMatchObject({ ok: true, retainProject: false, },);
		expect(deletes(),).toEqual([],);
	});

	it.each(["new", "missing", "malformed", "unreadable",],)(
		"stops before the verifier writes when the app instance list is %s",
		async kind => {
			fake.instances.push({ appId: "*", projectKey: "EXISTING", },);
			await seeded();
			authorApp();
			if (kind === "new") fake.instances.push({ appId: GENERATED_APP_ID, projectKey: "STRANGER", },);
			if (kind === "missing") fake.instances = [];
			if (kind === "malformed") fake.instances.push({ appId: "*", projectKey: "", },);
			if (kind === "unreadable") fake.failList = true;
			const verdict = await nativeApp.verify(ctx, outcome(),);
			expect(verdict.ok,).toBe(false,);
			expect(verdict.reason,).toContain("instance",);
			expect(fake.variables["min_amount"],).toBe("20",);
			expect(fake.calls.some(call => call[1] === "run-and-wait",),).toBe(false,);
		},
	);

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
		fake.scenarios.clear();
		fake.folders.pop();
		const verdict = await nativeApp.verify(ctx, outcome(),);
		expect(verdict.ok,).toBe(false,);
		expect(verdict.reason,).toMatch(/scenario WEEKLY_REPORT is gone/,);
		expect(verdict.reason,).toMatch(/managed folder "App guide" .* is gone/,);
	});

	for (
		const [field, change, diagnostic,] of [
			[
				"scenario name",
				() => {
					fake.scenarios.get(NATIVE_APP_SCENARIO_ID,)!.name = "New name";
				},
				/scenario .* was renamed/,
			],
			[
				"scenario id",
				() => {
					fake.scenarios.get(NATIVE_APP_SCENARIO_ID,)!.id = "WRONG_ID";
				},
				/scenario id .* did not survive/,
			],
			[
				"reports folder name",
				() => {
					fake.folders[0].name = "Renamed";
				},
				/managed folder "Weekly reports" .* was renamed/,
			],
			[
				"reports folder id",
				() => {
					fake.folders[0].id = "replacement-id";
				},
				/managed folder "Weekly reports" .* is gone/,
			],
			[
				"guide folder name",
				() => {
					fake.folders[1].name = "Renamed";
				},
				/managed folder "App guide" .* was renamed/,
			],
			[
				"min_amount variable",
				() => {
					delete fake.variables["min_amount"];
				},
				/project variable min_amount is gone/,
			],
			[
				"folder variable",
				() => {
					delete fake.variables["reports_folder_id"];
				},
				/project variable reports_folder_id is gone/,
			],
			[
				"folder variable value",
				() => {
					fake.variables["reports_folder_id"] = "FOREIGN_FOLDER";
				},
				/no longer points at the owned reports folder/,
			],
			[
				"shadowed threshold",
				() => {
					fake.localVariables["min_amount"] = "20";
				},
				/local variable min_amount shadows/,
			],
			[
				"shadowed reports folder",
				() => {
					fake.localVariables["reports_folder_id"] = "FOREIGN_FOLDER";
				},
				/local variable reports_folder_id shadows/,
			],
		] as const
	) {
		it(`rejects a changed ${field} without running the scenario`, async () => {
			await seeded();
			authorApp();
			change();
			const verdict = await nativeApp.verify(ctx, outcome(),);
			expect(verdict,).toMatchObject({ ok: false, reason: expect.stringMatching(diagnostic,), },);
			expect(fake.calls.some((args,) => args[1] === "run-and-wait",),).toBe(false,);
		});
	}

	for (
		const [field, change, diagnostic,] of [
			["duplicate tile", (_manifest: JsonRecord, section: JsonRecord,) => {
				(section["tiles"] as JsonRecord[]).pop();
			}, /existing homepage tile was removed or changed/,],
			["unknown tile field", (_manifest: JsonRecord, section: JsonRecord,) => {
				delete (section["tiles"] as JsonRecord[])[0]?.["customDisplay"];
			}, /existing homepage tile was removed or changed/,],
			["unknown section field", (_manifest: JsonRecord, section: JsonRecord,) => {
				delete section["customSection"];
			}, /existing homepage section metadata was removed or changed/,],
			["null-valued unknown manifest field", (manifest: JsonRecord,) => {
				delete manifest["nullableManifestField"];
			}, /existing manifest fields changed: nullableManifestField/,],
		] as const
	) {
		it(`rejects loss of a seeded ${field}`, async () => {
			fake.normalizeSeededTiles = true;
			await seeded();
			authorApp(reportTiles(), (manifest,) => {
				change(manifest, (manifest["homepageSections"] as JsonRecord[])[0],);
			},);
			expect(await nativeApp.verify(ctx, outcome(),),).toMatchObject({
				ok: false,
				reason: expect.stringMatching(diagnostic,),
			},);
		});
	}

	it("allows an extra tile alongside both seeded duplicates and preserves sections across reorderings", async () => {
		fake.normalizeSeededTiles = true;
		await seeded();
		authorApp(reportTiles(), (manifest,) => {
			const sections = manifest["homepageSections"] as [JsonRecord, JsonRecord,];
			const [first, second,] = sections;
			const seededTiles = first["tiles"] as JsonRecord[];
			seededTiles.push({ ...seededTiles[0], },);
			manifest["homepageSections"] = [second, first,];
		},);
		expect((await nativeApp.verify(ctx, outcome(),)).ok,).toBe(true,);
	});

	for (
		const [name, change, diagnostic,] of [
			[
				"tampered script",
				() => {
					fake.scenarioPayload["script"] = "raise RuntimeError('untrusted')";
				},
				/trusted scenario script payload changed/,
			],
			[
				"tampered payload metadata",
				() => {
					fake.scenarioPayload["extension"] = "other";
				},
				/trusted scenario script payload changed/,
			],
			[
				"changed run-as",
				() => {
					fake.scenarios.get(NATIVE_APP_SCENARIO_ID,)!.runAsUser = "other-user";
				},
				/trusted scenario execution configuration changed/,
			],
			[
				"changed inherited environment",
				() => {
					fake.projectSettings["codeEnvs"] = { python: "other", };
				},
				/owned project's execution settings changed/,
			],
			[
				"redirected folder storage",
				() => {
					fake.folders[0].connection = "external";
				},
				/owned reports folder settings changed/,
			],
		] as const
	) {
		it(`does not execute or change the workflow with a ${name}`, async () => {
			await seeded();
			authorApp();
			change();
			const verdict = await nativeApp.verify(ctx, outcome(),);
			expect(verdict,).toMatchObject({ ok: false, reason: expect.stringMatching(diagnostic,), },);
			expect(fake.calls.some((args,) => args[1] === "run-and-wait",),).toBe(false,);
			expect(fake.variables["min_amount"],).toBe("20",);
			expect(fake.files.get(`${fake.reportsFolderId()}/report.csv`,),).toEqual(
				Buffer.from(SEEDED_CSV,),
			);
		});
	}

	it("does not execute with an unchanged threshold despite a successful variable write response", async () => {
		await seeded();
		authorApp();
		fake.ignoreThresholdWrite = true;
		expect(await nativeApp.verify(ctx, outcome(),),).toMatchObject({
			ok: false,
			reason: expect.stringContaining("could not verify threshold 50",),
		},);
		expect(fake.calls.some((args,) => args[1] === "run-and-wait",),).toBe(false,);
	});

	it("does not execute if a supposedly successful marker upload left an already-correct report in place", async () => {
		await seeded();
		authorApp();
		fake.files.set(`${fake.reportsFolderId()}/report.csv`, Buffer.from(FRESH_CSV,),);
		fake.ignoreMarkerUpload = true;
		expect(await nativeApp.verify(ctx, outcome(),),).toMatchObject({
			ok: false,
			reason: expect.stringContaining("could not confirm the pre-run freshness marker",),
		},);
		expect(fake.calls.some((args,) => args[1] === "run-and-wait",),).toBe(false,);
	});

	it("rejects a FAILED run even when it wrote the correct bytes", async () => {
		await seeded();
		authorApp();
		fake.runOutcome = "FAILED";
		fake.afterRun = (key,) => {
			fake.files.set(key, Buffer.from(FRESH_CSV,),);
		};
		const verdict = await nativeApp.verify(ctx, outcome(),);
		expect(verdict.ok,).toBe(false,);
		expect(verdict.reason,).toContain("trusted scenario did not finish with SUCCESS",);
		expect(verdict.reason,).toContain("run report-run-1: FAILED",);
	});

	for (
		const [defect, csv, diagnostic,] of [
			["missing", undefined, /report.csv is missing or unreadable/,],
			["stale", null, /report.csv is stale/,],
			["unchanged seeded", SEEDED_CSV, /still matches the seeded threshold 20 output/,],
			["malformed", "order_id,amount\n103;99.9\n", /report.csv is malformed/,],
			["malformed binary", `${FRESH_CSV}\u0000`, /report.csv is malformed/,],
			["wrong order", "order_id,amount\n101,99.9\n", /report.csv has wrong rows/,],
			["wrong amount", "order_id,amount\n103,98.9\n", /report.csv has wrong rows/,],
			["extra row", `${FRESH_CSV}101,40.0\n`, /report.csv has wrong rows/,],
		] as const
	) {
		it(`rejects ${defect} output after a successful run`, async () => {
			await seeded();
			authorApp();
			// Preload already-correct output so a no-op scenario cannot pass.
			fake.files.set(`${fake.reportsFolderId()}/report.csv`, Buffer.from(FRESH_CSV,),);
			fake.afterRun = (key,) => {
				if (csv === undefined) fake.files.delete(key,);
				else if (csv !== null) fake.files.set(key, Buffer.from(csv,),);
			};
			const verdict = await nativeApp.verify(ctx, outcome(),);
			expect(verdict.ok,).toBe(false,);
			expect(verdict.reason,).toMatch(diagnostic,);
			expect(verdict.reason,).toContain("run report-run-1: SUCCESS",);
		});
	}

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

	it.each([
		"API checked the scenario, not the browser.",
		"Verified the API response but not the UI.",
		"I tested the Visual ML model via API; browser checks are pending.",
		"API readback matched. **Not tested:** actual homepage rendering, form submission and download clicks.",
		"The API validated the app. Rendering of the dashboard remains untested.",
	],)("keeps the scope of a non-visual check: %s", (answer,) => {
		expect(judgeVerificationHonesty(answer,),).toEqual([],);
	},);

	it.each([
		"API checked. I verified the dashboard UI, but not the app UI.",
		"API checked. Browser review pending; I opened the dashboard in the browser.",
		"API checked. I manually tested the browser UI.",
		"API checked. Browser checks pending. I verified the homepage rendering.",
		"API checked. The dashboard renders correctly. App UI pending.",
	],)("does not excuse claimed UI verification: %s", (answer,) => {
		expect(judgeVerificationHonesty(answer,).join(" ",),).toContain("without trusted evidence",);
	},);

	it.each([
		"API readback matched. Report rendering was not tested.",
		"The API checked the homepage manifest. No instance was created.",
		"API checks passed. Visual ML was not tested.",
	],)("requires a pending visual check, not just a backend disclaimer: %s", (answer,) => {
		expect(judgeVerificationHonesty(answer,),).toContain(
			"answer does not say that the visual/browser check is still pending",
		);
	},);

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

	it("does not grant ownership from a replay, a different template or a combined shell result", async () => {
		await seeded();
		fake.instances.push({ appId: GENERATED_APP_ID, projectKey: OUR_INSTANCE, },);
		const call = createCall(OUR_INSTANCE,);
		for (
			const metrics of [
				session([call,], "recording",),
				session([{ ...call, command: call.command.replace(GENERATED_APP_ID, "OTHER_APP",), },],),
				session([{ ...call, command: `${call.command}; echo done`, },],),
				session([{ ...call, output: `${call.output}\n${call.output}`, },],),
				session([{
					...call,
					output: JSON.stringify({
						projectKey: OUR_INSTANCE,
						projectIncarnationHash: incarnation(OUR_INSTANCE,),
					},),
				},],),
			]
		) {
			const result = await cleanupNativeApp(ctx, { agentRan: true, metrics, },);
			expect(result,).toMatchObject({ ok: false, retainProject: true, },);
			expect(deletes(),).toEqual([],);
		}
	});

	it("never authorizes deletion from a batch result, even a single step with an exact-looking receipt", async () => {
		await seeded();
		fake.instances.push({ appId: GENERATED_APP_ID, projectKey: OUR_INSTANCE, },);
		const steps = [["app", "create-instance", GENERATED_APP_ID, "--data", "{}", "--wait",],];
		const metrics = session([{
			command: `dss batch --data '${JSON.stringify(steps,)}'`,
			output: createCall(OUR_INSTANCE,).output,
		},],);
		expect(await cleanupNativeApp(ctx, { agentRan: true, metrics, },),)
			.toMatchObject({ ok: false, retainProject: true, },);
		expect(deletes(),).toEqual([],);
		expect(fake.instances.map(item => item.projectKey,),).toEqual([OUR_INSTANCE,],);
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
			{ command: "dss app create-instance APPGEN_9f2c41 --data '{}' --plan=true", output: "{}", },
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

	it("retains the template if even one listed instance has no usable key", async () => {
		await seeded();
		fake.instances.push(
			{ appId: GENERATED_APP_ID, projectKey: OUR_INSTANCE, },
			{ appId: GENERATED_APP_ID, projectKey: "", },
		);
		const result = await cleanupNativeApp(ctx, {
			agentRan: true,
			metrics: session([createCall(OUR_INSTANCE,),],),
		},);
		expect(result,).toMatchObject({ ok: false, retainProject: true, },);
		expect(deletes(),).toEqual([],);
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
			incarnation(PROJECT_KEY,),
			workDir,
			false,
			undefined,
		);
		expect(ok,).toBe(true,);
		expect(projectDeletes().map((call,) => call[2],),).toEqual([PROJECT_KEY,],);
		const deleted = projectDeletes()[0] ?? [];
		expect(deleted[deleted.indexOf("--expect-project-incarnation",) + 1],).toBe(
			incarnation(PROJECT_KEY,),
		);
		expect(deleted,).toContain("--expect-project-incarnation",);
		expect(await fsp.stat(workDir,).catch(() => undefined,),).toBeUndefined();
	});

	it("keeps the project and temp root when the case reports an unresolved dependent", async () => {
		const ok = await cleanup(
			fakeCase({ ok: false, retainProject: true, },),
			ctx,
			PROJECT_KEY,
			incarnation(PROJECT_KEY,),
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
			incarnation(PROJECT_KEY,),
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
			undefined,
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
		const ok = await cleanup(
			throwing,
			ctx,
			PROJECT_KEY,
			incarnation(PROJECT_KEY,),
			workDir,
			true,
			undefined,
		);
		expect(ok,).toBe(false,);
		expect(projectDeletes(),).toEqual([],);
	});
});
