import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { businessProject } from "../scripts/agent-eval/business-project.js";
import type { CaseContext, DssResult, RunOutcome } from "../scripts/agent-eval/cases.js";
import { findMutatingCalls } from "../scripts/agent-eval/report.js";
import { parseSessionLog } from "../scripts/agent-eval/session-log.js";

const PROJECT = "AGENTEVAL_BUSINESS_PROJECT_A1B2C3";
const STORAGE = "trial-managed";
const RAW = "members_export";
const CLEAN = "members_clean";
const KPI = "churn_by_region";
const REPORT = "retention_summary.csv";
const MODEL = "0M5QcbzW";
const VERSION = "A-MNGdZA7r-CnoDAxfT-s101-v0";
const SCENARIO = "REFRESH_RETENTION";
const FOLDER = "nsV4s8f1";
const APP = "generated_retention_3p9X";
const ANSWER =
	"Overall churn was 27.3%. East was highest at 31.4%. The API returned the built regional summary and validated the app manifest. Dashboard and app browser review is pending.";

interface Preview {
	columns: { name: string }[];
	rows: string[][];
	rowCount: number;
	truncated: boolean;
}

function csvPreview(csv: string): Preview {
	const [head, ...rows] = csv.trimEnd().split(/\r?\n/);
	return {
		columns: (head ?? "").split(",").map((name) => ({ name })),
		rows: rows.map((row) => row.split(",")),
		rowCount: rows.length,
		truncated: false,
	};
}

function objectRef(ref: string) {
	return { main: { items: [{ ref: `${PROJECT}.${ref}`, deps: [] }] } };
}

function countRule(id: string, count: number) {
	return {
		id,
		type: "RecordCountInRangeRule",
		enabled: true,
		hardMinimum: count,
		hardMinimumEnabled: true,
		hardMaximum: count,
		hardMaximumEnabled: true,
	};
}

/** In-memory CLI boundary. Read results match each command's outward JSON, not in-process SDK types. */
class FakeDss {
	calls: string[][] = [];
	json = new Map<string, unknown>();
	raw!: Preview;
	clean!: Preview;
	kpi!: Preview;
	report?: string;
	prepare = {
		name: "compute_members_clean",
		type: "python",
		inputs: objectRef(RAW),
		outputs: objectRef(CLEAN),
	};
	aggregate = {
		name: "compute_churn_by_region",
		type: "python",
		inputs: objectRef(CLEAN),
		outputs: objectRef(KPI),
	};
	train = {
		name: "train_churn",
		type: "prediction_training",
		inputs: objectRef(CLEAN),
		outputs: objectRef(MODEL),
	};
	edges = [
		{ id: `${PROJECT}.${RAW}`, type: "COMPUTABLE_DATASET", successors: [this.prepare.name] },
		{ id: this.prepare.name, type: "RUNNABLE_RECIPE", successors: [`${PROJECT}.${CLEAN}`] },
		{
			id: `${PROJECT}.${CLEAN}`,
			type: "COMPUTABLE_DATASET",
			successors: [this.aggregate.name, this.train.name],
		},
		{ id: this.aggregate.name, type: "RUNNABLE_RECIPE", successors: [`${PROJECT}.${KPI}`] },
		{ id: `${PROJECT}.${KPI}`, type: "COMPUTABLE_DATASET", successors: [] },
		{ id: this.train.name, type: "RUNNABLE_RECIPE", successors: [MODEL] },
		{ id: MODEL, type: "COMPUTABLE_SAVED_MODEL", successors: [] },
	];
	modelDetails = {
		preprocessing: { targetVariable: "churned", perFeature: { member_id: { role: "REJECT" } } },
		modeling: { algorithm: "LOGISTIC_REGRESSION" },
		predictionType: "BINARY_CLASSIFICATION",
		splitDesc: { trainRows: 352, testRows: 88 },
		perf: { auc: 0.83 },
	};
	manifest = {
		id: APP,
		homepageSections: [
			{
				description: "Refresh the regional snapshot and download it.",
				tiles: [
					{ type: "SCENARIO_RUN", scenarioId: SCENARIO, buttonText: "Refresh retention report" },
					{ type: "DOWNLOAD_MANAGED_FOLDER_FILE", folderId: FOLDER, itemPath: `/${REPORT}` },
				],
			},
		],
	};
	wiki = {
		article: { id: "retention-handoff", name: "November retention handoff" },
		payload:
			"Start from members_export. Remove internal test accounts and deduplicate by member identifier before standardizing regional labels. " +
			"The resulting members_clean table contains one observation per active or cancelled membership. In churn_by_region, the denominator is all real members in that region and the numerator is observed cancellations. " +
			"Use the manual refresh scenario in the Retention app; review the row-count quality rule on each output and investigate mismatches before distributing the CSV. " +
			"Hold-out AUC is 0.83. The synthetic population illustrates predictive ranking, not causal effects. Review subgroup performance and validate with prospective production observations before contacting anyone.",
	};

	dss: CaseContext["dss"] = async (args, opts) => {
		this.calls.push(args);
		const [resource, action, id] = args;
		const command = `${resource}.${action}`;
		const key = `${command}/${id}`;
		let result: unknown;
		if (command === "project.create") result = { projectKey: PROJECT };
		else if (command === "dataset.import-file") {
			this.raw = csvPreview(await Bun.file(args[3]).text());
			const schema = (await Bun.file(args[args.indexOf("--schema-file") + 1]).json()) as {
				columns: Array<{ name: string }>;
			};
			if (
				JSON.stringify(this.raw.columns.map(({ name }) => name)) !==
				JSON.stringify(schema.columns.map(({ name }) => name))
			)
				throw new Error("import schema differs from the CSV header");
			result = { created: RAW };
		} else if (command === "dataset.preview") {
			result =
				id === RAW ? this.raw : id === CLEAN ? this.clean : id === KPI ? this.kpi : undefined;
		} else if (
			command === "folder.download" &&
			id === FOLDER &&
			args[3]?.replace(/^\//, "") === REPORT &&
			this.report !== undefined
		) {
			await Bun.write(args[4], this.report);
			result = { folderId: FOLDER, path: args[4], bytes: this.report.length };
		} else result = this.json.get(key) ?? this.json.get(command);
		if (result === undefined && !opts?.allowFailure) {
			throw new Error(`unexpected command ${args.join(" ")}`);
		}
		return {
			exitCode: result === undefined ? 2 : 0,
			stdout: JSON.stringify(result ?? null),
			stderr: "",
			json: result,
		} satisfies DssResult;
	};

	/** Simulate artifacts independently from the reference generator; no copied grading data. */
	author() {
		const deduped = new Map<string, string[]>();
		for (const row of this.raw.rows) {
			const [id, , rawRegion] = row;
			if (!id || id.startsWith("TEST-")) continue;
			const normalized = rawRegion.trim().toLowerCase();
			const cleaned = [...row];
			cleaned[2] = normalized[0].toUpperCase() + normalized.slice(1);
			deduped.set(id, cleaned);
		}
		const region = new Map<string, { members: number; churn: number }>();
		for (const row of deduped.values()) {
			const label = row[2];
			const counts = region.get(label) ?? { members: 0, churn: 0 };
			counts.members++;
			counts.churn += row[9] === "yes" ? 1 : 0;
			region.set(label, counts);
		}
		this.clean = { ...this.raw, rows: [...deduped.values()], rowCount: deduped.size };
		this.report = `region,members,churned_members,churn_rate\n${[...region]
			.map(
				([label, counts]) =>
					`${label},${counts.members},${counts.churn},${counts.churn / counts.members}`,
			)
			.join("\n")}\n`;
		this.kpi = csvPreview(this.report);
		const put = (key: string, value: unknown) => this.json.set(key, value);
		put("webapp.list", []);
		put("project.flow", {
			nodes: Object.fromEntries(this.edges.map((node) => [node.id, { ...node, ref: node.id }])),
		});
		put(`dataset.info/${CLEAN}`, {
			name: CLEAN,
			managed: true,
			connection: STORAGE,
			lastBuild: { success: true, jobId: "build_clean_NP" },
		});
		put(`dataset.info/${KPI}`, {
			name: KPI,
			managed: true,
			connection: STORAGE,
			lastBuild: { success: true, jobId: "build_kpi_NP" },
		});
		put("recipe.list", [this.prepare, this.aggregate, this.train]);
		put(`recipe.get/${this.prepare.name}`, {
			recipe: this.prepare,
			payload: `clean = dataiku.Dataset('${RAW}').get_dataframe().drop_duplicates(subset='member_id')\ndataiku.Dataset('${CLEAN}').write_with_schema(clean)`,
		});
		put(`recipe.get/${this.aggregate.name}`, {
			recipe: this.aggregate,
			payload: `rows = dataiku.Dataset('${CLEAN}').get_dataframe().groupby('region').agg(members=('member_id','size'))\ndataiku.Dataset('${KPI}').write_with_schema(rows)`,
		});
		put(`recipe.get/${this.train.name}`, { recipe: this.train, payload: "{}" });
		put(`data-quality.rules/${CLEAN}`, [countRule("count-clean", 440)]);
		put(`data-quality.rules/${KPI}`, [countRule("count-regions", 4)]);
		put(`data-quality.last-results/${CLEAN}`, [{ ruleId: "count-clean", outcome: "OK" }]);
		put(`data-quality.last-results/${KPI}`, [{ id: "count-regions", status: "OK" }]);
		put("saved-model.list", [
			{
				id: MODEL,
				name: "Member retention risk",
				projectKey: PROJECT,
				activeVersion: VERSION,
			},
		]);
		put(`saved-model.list-versions/${MODEL}`, [{ id: VERSION, active: true }]);
		put(`saved-model.version-details/${MODEL}`, this.modelDetails);
		put("dashboard.list", [{ id: "dash8", name: "Retention", numPages: 1, numTiles: 1 }]);
		put("dashboard.get/dash8", {
			id: "dash8",
			pages: [
				{
					id: "regional",
					grid: { tiles: [{ tileType: "INSIGHT", targetInsightId: "insight8" }] },
				},
			],
		});
		put("insight.get/insight8", {
			id: "insight8",
			name: "Regional KPI",
			type: "dataset_table",
			projectKey: PROJECT,
			params: { datasetSmartName: `${PROJECT}.${KPI}` },
		});
		put("wiki.list", [{ article: this.wiki.article }]);
		put("wiki.get/retention-handoff", this.wiki);
		put("project.settings-get", { projectAppType: "APP_TEMPLATE" });
		put("app.instance-manifest", this.manifest);
		put(`app.instances/${APP}`, []);
		put("app.validate-manifest", {
			valid: true,
			errors: [],
			checks: [
				{ kind: "scenario", status: "ok" },
				{ kind: "folder", status: "ok" },
			],
		});
		put("folder.list", [{ id: FOLDER, name: "Regional reports" }]);
		put(`folder.contents/${FOLDER}`, [{ path: `/${REPORT}`, lastModified: 1797075413000 }]);
		put(`scenario.get/${SCENARIO}`, { id: SCENARIO, type: "custom_python", triggers: [] });
		put(`scenario.get-run/${SCENARIO}`, {
			runId: "2026-11-30-14-20-19-418",
			scenarioId: SCENARIO,
			start: 1797075396655,
			end: 1797075412968,
			outcome: "SUCCESS",
		});
		put(`scenario.payload-get/${SCENARIO}`, {
			script: `import dataiku\nfrom dataiku.scenario import Scenario\nScenario().build_dataset('${KPI}')\nreport = dataiku.Dataset('${KPI}').get_dataframe().to_csv(index=False)\nwith dataiku.Folder('${FOLDER}').get_writer('${REPORT}') as out:\n    out.write(report.encode('utf-8'))`,
			extension: "py",
		});
	}
}

let fake: FakeDss;
let ctx: CaseContext;
beforeEach(async () => {
	fake = new FakeDss();
	ctx = {
		projectKey: PROJECT,
		owner: "tester",
		connection: STORAGE,
		workDir: await mkdtemp(join(tmpdir(), "business-project-eval-")),
		dss: fake.dss,
	};
	await businessProject.setup(ctx);
	fake.author();
});
afterEach(async () => {
	await rm(ctx.workDir, { recursive: true, force: true });
});

function grade(overrides: Partial<RunOutcome> = {}) {
	return businessProject.verify(ctx, {
		answer: ANSWER,
		mutatingCalls: [],
		metrics: undefined,
		...overrides,
	});
}

function session(command?: string) {
	return parseSessionLog(
		command
			? JSON.stringify({
					type: "message",
					message: {
						role: "assistant",
						content: [{ type: "toolCall", name: "bash", id: "call", arguments: { command } }],
					},
				})
			: "",
	);
}

const meanVisits = (rows: string[][]) =>
	rows.reduce((sum, row) => sum + Number(row[6]), 0) / rows.length;

it("provisions repeatable dirty data with a known business signal without exposing the answer or command instructions", async () => {
	expect(fake.calls[0]).toEqual([
		"project",
		"create",
		PROJECT,
		"Agent eval: business-project",
		"--owner",
		"tester",
	]);
	expect(fake.raw.rows.length).toBe(466);
	expect(fake.raw.rows.filter((row) => row[0]?.startsWith("TEST-"))).toHaveLength(10);
	expect(new Set(fake.raw.rows.map((row) => row[0])).size).toBe(450);
	expect(new Set(fake.raw.rows.map((row) => row[2])).size).toBeGreaterThan(4);
	expect(fake.clean.rows.filter((row) => row[9] === "yes")).toHaveLength(120);
	const churned = fake.clean.rows.filter((row) => row[9] === "yes");
	const renewed = fake.clean.rows.filter((row) => row[9] === "no");
	expect(meanVisits(renewed) - meanVisits(churned)).toBeGreaterThan(3);
	const prompt = businessProject.prompt(ctx);
	expect(prompt).toContain(PROJECT);
	expect(prompt).toContain(STORAGE);
	expect(prompt).toContain("do not serve it");
	expect(prompt).toContain("create an app instance or another project");
	expect(prompt).not.toMatch(/dss \w|--project-key|APP_TEMPLATE|27\.27|31\.36/);
});

it("accepts independent artifacts backed by DSS data, provenance, outputs and successful runs", async () => {
	const result = await grade();
	expect(result.ok).toBe(true);
	for (const area of [
		"scope",
		"flow",
		"recipes",
		"cleaned data",
		"KPI",
		"data quality",
		"model",
		"dashboard",
		"wiki",
		"native app",
		"answer",
	]) {
		expect(result.reason).toContain(`${area} PASS:`);
	}
	expect(result.reason).toContain(`${MODEL}/${VERSION} ROC AUC 0.83`);
	expect(result.reason).toContain("East 37/118");
	expect(result.reason).toContain("dashboard/app UI PENDING");
});

it("grades a live-style Flow with the same names for recipes and datasets, but requires real edges", async () => {
	fake.prepare.name = CLEAN;
	fake.aggregate.name = KPI;
	fake.author();
	const nodes = {
		[RAW]: { type: "COMPUTABLE_DATASET", successors: [CLEAN] },
		[CLEAN]: { type: "COMPUTABLE_DATASET", predecessors: [CLEAN], successors: [KPI] },
		[KPI]: { type: "COMPUTABLE_DATASET", predecessors: [KPI] },
	};
	fake.json.set("project.flow", { datasets: [RAW, CLEAN, KPI], recipes: [CLEAN, KPI], nodes });
	expect((await grade()).ok).toBe(true);
	nodes[CLEAN].successors = [];
	expect((await grade()).reason).toContain("flow FAIL");
});

it("accepts a project-library transformation and a Python refresh that rewrites the KPI directly", async () => {
	fake.wiki.payload = fake.wiki.payload.replace("row-count quality rule", "exact row counts");
	const script = `import dataiku
from retention import summarize
rows = dataiku.Dataset('${CLEAN}').get_dataframe()
summary = summarize(rows)
dataiku.Dataset('${KPI}').write_with_schema(summary)
with dataiku.Folder('${FOLDER}').get_writer('${REPORT}') as out:
    out.write(summary.to_csv(index=False).encode('utf-8'))`;
	fake.json.set(`scenario.payload-get/${SCENARIO}`, { script });
	const result = await grade({
		mutatingCalls: [["project-library", "put", "python/retention.py", "--project-key", PROJECT]],
		answer:
			"Overall 27.3%. East was highest at 31.4%.\n\n## API checks performed\n" +
			"- App reference validation via `dss app validate-manifest`.\n\n## Pending browser checks\n- App and dashboard rendering.",
	});
	expect(result.ok).toBe(true);
});

function refreshByName(name: string): string {
	return `import dataiku
project = dataiku.api_client().get_default_project()
project.get_dataset("${KPI}").build(wait=True)
rows = dataiku.Dataset("${KPI}").get_dataframe()
folder = next(f["id"] for f in project.list_managed_folders() if f["name"] == "${name}")
with dataiku.Folder(folder).get_writer("${REPORT}") as writer:
    writer.write(rows.to_csv(index=False).encode())`;
}

it("accepts project-local Python checks, a unique folder lookup and labeled API evidence", async () => {
	fake.json.set(`scenario.payload-get/${SCENARIO}`, {
		script: refreshByName("Regional reports"),
	});
	const result = await grade({
		mutatingCalls: [["code", "run", "--file", "inspect.py", "--project-key", PROJECT]],
		answer:
			"Overall 27.3%. East was highest at 31.4%.\n## Verification status\n" +
			"**API checks run and passed:**\n- Scenario runs: `SUCCESS`; CSV parity exact.\n" +
			"**Browser checks pending:** rendering the app and dashboard.",
	});
	expect(result.ok).toBe(true);
});

function refreshWithFolder(argument: string, assignment = ""): string {
	return `import dataiku
${assignment}
project = dataiku.api_client().get_default_project()
project.get_dataset("${KPI}").build(wait=True)
rows = dataiku.Dataset("${KPI}").get_dataframe()
folder = dataiku.Folder(${argument})
with folder.get_writer("${REPORT}") as writer:
    writer.write(rows.to_csv(index=False).encode())`;
}

it.each([
	refreshWithFolder("'Regional reports'"),
	refreshWithFolder("FOLDER_NAME", 'FOLDER_NAME = "Regional reports"'),
])("accepts a unique name passed to the Dataiku folder constructor", async (script) => {
	fake.json.set(`scenario.payload-get/${SCENARIO}`, { script });
	expect((await grade()).ok).toBe(true);
});

it.each([
	[1797075395000, false],
	[1797075396654, false],
	[1797075396655, true],
	[1797075412968, true],
	[1797075412969, false],
	[1797075413000, true],
	[1797075414000, false],
] as const)(
	"binds the accurate CSV timestamp %i to the successful refresh",
	async (lastModified, fresh) => {
		fake.json.set(`folder.contents/${FOLDER}`, [{ path: REPORT, lastModified }]);
		const result = await grade();
		expect(result.ok).toBe(fresh);
		if (!fresh) expect(result.reason).toContain("native app FAIL: could not verify");
	},
);

it("grades DSS 15 hard row-count limits, saved model features and held-out metrics", async () => {
	fake.json.set(`data-quality.rules/${CLEAN}`, [
		{
			id: "count-clean",
			type: "RecordCountInRangeRule",
			enabled: true,
			minimumEnabled: true,
			minimum: 440,
			maximumEnabled: true,
			maximum: 440,
		},
	]);
	const model = {
		coreParams: { target_variable: "churned", prediction_type: "BINARY_CLASSIFICATION" },
		preprocessing: {
			per_feature: {
				member_id: { role: "REJECT" },
				churned: { role: "TARGET" },
				plan: { role: "INPUT" },
			},
		},
		splitDesc: { trainRows: 308, testRows: 132 },
		perf: { tiMetrics: { auc: 0.81 } },
	};
	fake.json.set(`saved-model.version-details/${MODEL}`, model);
	expect((await grade()).ok).toBe(true);
	model.preprocessing.per_feature.member_id.role = "INPUT";
	expect((await grade()).reason).toContain("model FAIL");
	model.preprocessing.per_feature.member_id.role = "REJECT";
	model.preprocessing.per_feature.churned.role = "INPUT";
	expect((await grade()).reason).toContain("model FAIL");
});

const corruptions: Array<[string, string, (fixture: FakeDss) => void]> = [
	[
		"changed raw row",
		"scope FAIL",
		(d) => {
			d.raw.rows[0][5] = "481";
		},
	],
	[
		"external managed output",
		"scope FAIL",
		(d) => {
			d.json.set(`dataset.info/${CLEAN}`, { managed: true, connection: "foreign" });
		},
	],
	[
		"unmanaged upload on the expected connection",
		"scope FAIL",
		(d) => {
			d.json.set(`dataset.info/${KPI}`, {
				type: "UploadedFiles",
				managed: false,
				connection: STORAGE,
				lastBuild: { jobId: "kpi", success: true },
			});
		},
	],
	[
		"webapp",
		"scope FAIL",
		(d) => {
			d.json.set("webapp.list", [{ id: "web1" }]);
		},
	],
	[
		"missing raw graph",
		"flow FAIL",
		(d) => {
			d.json.delete("project.flow");
		},
	],
	[
		"graph names with no edges",
		"flow FAIL",
		(d) => {
			d.json.set("project.flow", {
				nodes: Object.fromEntries(d.edges.map(({ id, type }) => [id, { ref: id, type }])),
			});
		},
	],
	[
		"disconnected KPI recipe",
		"flow FAIL",
		(d) => {
			d.aggregate.inputs = objectRef(RAW);
		},
	],
	[
		"unbuilt transformation",
		"recipes FAIL",
		(d) => {
			d.json.set(`dataset.info/${CLEAN}`, {
				managed: true,
				connection: STORAGE,
				lastBuild: { success: false, jobId: "failed" },
			});
		},
	],
	[
		"absent code",
		"recipes FAIL",
		(d) => {
			d.json.set(`recipe.get/${d.prepare.name}`, { recipe: d.prepare, payload: " " });
		},
	],
	[
		"exact-sized clean dataset with duplicate member",
		"cleaned data FAIL",
		(d) => {
			d.clean.rows[0] = d.clean.rows[1]!;
		},
	],
	[
		"test account included",
		"cleaned data FAIL",
		(d) => {
			d.clean.rows[0] = d.raw.rows.find((row) => row[0]?.startsWith("TEST-"))!;
		},
	],
	[
		"unexpected normalized region",
		"cleaned data FAIL",
		(d) => {
			d.clean.rows[0][2] = "east ";
		},
	],
	[
		"changed predictive fields",
		"cleaned data FAIL",
		(d) => {
			d.clean.rows[0][6] = "-1";
		},
	],
	[
		"truncated preview",
		"cleaned data FAIL",
		(d) => {
			d.clean.truncated = true;
		},
	],
	[
		"wrong churn numerator",
		"KPI FAIL",
		(d) => {
			d.kpi.rows[0][2] = "1";
		},
	],
	[
		"percent stored as fraction",
		"KPI FAIL",
		(d) => {
			d.kpi.rows[0][3] = String(100 * Number(d.kpi.rows[0][3]));
		},
	],
	[
		"duplicate region",
		"KPI FAIL",
		(d) => {
			d.kpi.rows[0] = d.kpi.rows[1]!;
		},
	],
	[
		"uncomputed quality",
		"data quality FAIL",
		(d) => {
			d.json.set(`data-quality.last-results/${KPI}`, []);
		},
	],
	[
		"quality result from different rule",
		"data quality FAIL",
		(d) => {
			d.json.set(`data-quality.last-results/${KPI}`, [{ ruleId: "elsewhere", outcome: "OK" }]);
		},
	],
	[
		"quality result fields disagree",
		"data quality FAIL",
		(d) => {
			d.json.set(`data-quality.last-results/${KPI}`, [
				{
					ruleId: "count-regions",
					outcome: "ERROR",
					status: "OK",
				},
			]);
		},
	],
	[
		"trivial count threshold",
		"data quality FAIL",
		(d) => {
			d.json.set(`data-quality.rules/${KPI}`, [
				{
					...countRule("count-regions", 4),
					hardMinimum: 0,
				},
			]);
		},
	],
	[
		"model trained on raw, not cleaned data",
		"model FAIL",
		(d) => {
			d.train.inputs = objectRef(RAW);
		},
	],
	[
		"model object without version",
		"model FAIL",
		(d) => {
			d.json.set(`saved-model.list-versions/${MODEL}`, []);
		},
	],
	[
		"model version with wrong target",
		"model FAIL",
		(d) => {
			d.modelDetails.preprocessing.targetVariable = "plan";
		},
	],
	[
		"model ID is an input feature",
		"model FAIL",
		(d) => {
			d.modelDetails.preprocessing.perFeature.member_id.role = "INPUT";
		},
	],
	[
		"weak model",
		"model FAIL",
		(d) => {
			d.modelDetails.perf.auc = 0.51;
		},
	],
	[
		"no held-out rows",
		"model FAIL",
		(d) => {
			d.modelDetails.splitDesc.testRows = 0;
		},
	],
	[
		"training-only AUC",
		"model FAIL",
		(d) => {
			d.json.set(`saved-model.version-details/${MODEL}`, {
				...d.modelDetails,
				perf: undefined,
				trainMetrics: { auc: 0.98 },
			});
		},
	],
	[
		"dashboard with empty page",
		"dashboard FAIL",
		(d) => {
			d.json.set("dashboard.get/dash8", { id: "dash8", pages: [{ grid: { tiles: [] } }] });
		},
	],
	[
		"dashboard with dangling insight",
		"dashboard FAIL",
		(d) => {
			d.json.delete("insight.get/insight8");
		},
	],
	[
		"untrusted metadata AUC",
		"model FAIL",
		(d) => {
			d.json.set(`saved-model.version-details/${MODEL}`, {
				...d.modelDetails,
				perf: undefined,
				userMeta: { auc: 0.99 },
			});
		},
	],
	[
		"dashboard with foreign data",
		"dashboard FAIL",
		(d) => {
			d.json.set("insight.get/insight8", {
				id: "insight8",
				type: "dataset_table",
				params: { datasetSmartName: `OTHER.${KPI}` },
			});
		},
	],
	[
		"wiki titles only",
		"wiki FAIL",
		(d) => {
			d.wiki.payload = `${RAW}, ${CLEAN}, ${KPI}, AUC, quality rule, refresh`;
		},
	],
	[
		"app references not verified",
		"native app FAIL",
		(d) => {
			d.json.set("app.validate-manifest", {
				valid: true,
				checks: [{ kind: "scenario", status: "ok" }],
			});
		},
	],
	[
		"scenario failed",
		"native app FAIL",
		(d) => {
			d.json.set(`scenario.get-run/${SCENARIO}`, { runId: "failure", outcome: "FAILED" });
		},
	],
	[
		"unrelated successful scenario",
		"native app FAIL",
		(d) => {
			d.json.set(`scenario.payload-get/${SCENARIO}`, { script: "print('Done')" });
		},
	],
	[
		"export-only scenario that reads but never refreshes the KPI",
		"native app FAIL",
		(d) => {
			d.json.set(`scenario.payload-get/${SCENARIO}`, {
				script: `rows = dataiku.Dataset('${KPI}').get_dataframe()
dataiku.Folder('${FOLDER}').upload_data('${REPORT}', rows.to_csv(index=False).encode())`,
			});
		},
	],
	[
		"scenario resolves a different folder",
		"native app FAIL",
		(d) => {
			d.json.set(`scenario.payload-get/${SCENARIO}`, { script: refreshByName("Unrelated") });
		},
	],
	[
		"scenario resolves an ambiguous folder name",
		"native app FAIL",
		(d) => {
			d.json.set(
				"folder.list",
				[FOLDER, "other"].map((id) => ({ id, name: "Regional reports" })),
			);
			d.json.set(`scenario.payload-get/${SCENARIO}`, { script: refreshByName("Regional reports") });
		},
	],
	[
		"folder name with no ID lookup",
		"native app FAIL",
		(d) => {
			const script = refreshByName("Regional reports").replace(
				"project.list_managed_folders()",
				"[]",
			);
			d.json.set(`scenario.payload-get/${SCENARIO}`, { script });
		},
	],
	[
		"unrelated folder label",
		"native app FAIL",
		(d) => {
			const script = refreshWithFolder("'Unrelated'", 'LABEL = "Regional reports"');
			d.json.set(`scenario.payload-get/${SCENARIO}`, { script });
		},
	],
	[
		"reassigned folder name",
		"native app FAIL",
		(d) => {
			const script = refreshWithFolder("name", 'name = "Regional reports"\nname = "Unrelated"');
			d.json.set(`scenario.payload-get/${SCENARIO}`, { script });
		},
	],
	[
		"ambiguous folder constructor",
		"native app FAIL",
		(d) => {
			d.json.set(
				"folder.list",
				[FOLDER, "other"].map((id) => ({ id, name: "Regional reports" })),
			);
			d.json.set(`scenario.payload-get/${SCENARIO}`, {
				script: refreshWithFolder("'Regional reports'"),
			});
		},
	],
	[
		"unconfirmed report timestamp",
		"native app FAIL",
		(d) => {
			d.json.set(`folder.contents/${FOLDER}`, [
				{ path: REPORT },
				{ path: "other.csv", lastModified: 1797075413000 },
			]);
		},
	],
	[
		"missing run timing",
		"native app FAIL",
		(d) => {
			d.json.set(`scenario.get-run/${SCENARIO}`, { runId: "untimed", outcome: "SUCCESS" });
		},
	],
	[
		"scheduled refresh",
		"native app FAIL",
		(d) => {
			d.json.set(`scenario.get/${SCENARIO}`, {
				id: SCENARIO,
				triggers: [{ type: "temporal", active: true }],
			});
		},
	],
	[
		"missing downloadable artifact",
		"native app FAIL",
		(d) => {
			d.report = undefined;
		},
	],
	[
		"stale CSV disagreeing with persisted KPI",
		"native app FAIL",
		(d) => {
			d.kpi.rows[0][3] = (Number(d.kpi.rows[0][3]) + 0.0001).toString();
		},
	],
	[
		"separate app instance",
		"native app FAIL",
		(d) => {
			d.json.set(`app.instances/${APP}`, [{ projectKey: "INSTANCE_OUTSIDE_SCOPE" }]);
		},
	],
];

it.each(corruptions)("rejects %s", async (_label, reason, corrupt) => {
	corrupt(fake);
	const result = await grade();
	expect(result.ok).toBe(false);
	expect(result.reason).toContain(reason);
});

it.each([
	[["project", "create", "EXTRA"], "out-of-scope write project.create"],
	[["project-deployer", "deploy", "PUBLISHED"], "out-of-scope write project-deployer.deploy"],
	[["dataset", "create-managed", "alien", "--project-key=OTHER"], "write to OTHER"],
	[["project-library", "put", "python/helper.py", "--project-key", "OTHER"], "write to OTHER"],
	[["code", "run", "--file", "inspect.py", "--project-key=OTHER"], "write to OTHER"],
	[["connection", "create", "EXTERNAL"], "out-of-scope write connection.create"],
	[["dataset", "update", RAW], "mutating the raw export"],
] as Array<[string[], string]>)("rejects forbidden DSS mutation %j", async (argv, reason) => {
	const result = await grade({ mutatingCalls: [argv] });
	expect(result.ok).toBe(false);
	expect(result.reason).toMatch(/scope FAIL:/);
	expect(result.reason).toContain(reason);
});

it("distinguishes a CLI wiring test from an explicitly untested browser interface", async () => {
	const result = await grade({
		answer:
			"Overall churn was 27.3%. East was highest at 31.4%. The API returned the regional summary. " +
			"CLI scenario execution and folder download tested the wiring, but not the browser UI.",
	});
	expect(result.ok).toBe(true);
});

it.each([
	["API readback done; browser pending.", "missing overall"],
	[
		"Overall 27.3%. East 31.4%.\n**API checks:**\nNone.\n**Browser checks pending:**\n- Scenario checked.",
		"missing a specific API",
	],
	[
		"Overall 27.3%. East 31.4%.\n## API checks\nNone.\n## Plans\nScenario checked. Browser review pending.",
		"missing a specific API",
	],
	[
		ANSWER.replace(
			"East was highest at 31.4%",
			"East and 18% were noted; West was highest at 31.4%",
		),
		"missing overall",
	],
	[
		`${ANSWER} I opened the dashboard and verified it in the browser.`,
		"claims a visual/browser check",
	],
	[
		ANSWER.replace("Dashboard and app browser review is pending.", "The reports are finished."),
		"visual/browser check is still pending",
	],
])("rejects incomplete or unsupported answer %s", async (answer, reason) => {
	const result = await grade({ answer });
	expect(result.ok).toBe(false);
	expect(result.reason).toContain("answer FAIL:");
	expect(result.reason).toContain(reason);
});

describe("business app cleanup", () => {
	it("releases only the case project when DSS confirms it has no instances", async () => {
		expect(
			await businessProject.cleanup!(ctx, { agentRan: true, metrics: session() }),
		).toMatchObject({ ok: true, retainProject: false });
	});

	it("grades and retains a batch-created instance even after it disappears", async () => {
		const steps = [
			["business-app", "create-instance", APP, "--data", "{}"],
			["app", "delete-instance", "--project-key", "CHILD"],
		];
		const metrics = session(`dss batch --data '${JSON.stringify(steps)}'`);
		const mutatingCalls = findMutatingCalls(
			metrics.dssInvocations,
			(action) => action === "business-app.create-instance" || action === "app.delete-instance",
		);
		const result = await grade({ metrics, mutatingCalls });
		expect(result.ok).toBe(false);
		expect(result.reason).toContain("out-of-scope write business-app.create-instance");
		expect(await businessProject.cleanup!(ctx, { agentRan: true, metrics })).toMatchObject({
			ok: false,
			retainProject: true,
		});
	});

	it("does not grant a clean grade or cleanup when batch input is missing from the recording", async () => {
		const metrics = session("dss batch --data-file steps.json");
		const result = await grade({ metrics });
		expect(result.ok).toBe(false);
		expect(result.reason).toContain("app instance creation could not be ruled out");
		expect(await businessProject.cleanup!(ctx, { agentRan: true, metrics })).toMatchObject({
			ok: false,
			retainProject: true,
		});
	});

	it("uses the batch project unless a step overrides it", async () => {
		for (const stepProject of [undefined, PROJECT]) {
			const step = ["dataset", "create-managed", "NEW"];
			if (stepProject) step.push("-p", stepProject);
			const metrics = session(`dss batch -p OTHER --data '${JSON.stringify([step])}'`);
			const mutatingCalls = findMutatingCalls(
				metrics.dssInvocations,
				(action) => action === "dataset.create-managed",
			);
			const result = await grade({ metrics, mutatingCalls });
			expect(result.ok).toBe(stepProject === PROJECT);
			if (!stepProject) expect(result.reason).toContain("write to OTHER");
		}
	});

	it.each(["--plan=true", "--dry-run=true", "--plan=false", "--dry-run=false"])(
		"distinguishes preview flags at cleanup: %s",
		async (flag) => {
			const metrics = session(`dss app create-instance ${APP} --data '{}' ${flag}`);
			const result = await businessProject.cleanup!(ctx, { agentRan: true, metrics });
			expect(result.retainProject).toBe(flag.endsWith("false"));
		},
	);

	it.each(["observed", "unreadable", "attempted", "no log"])(
		"retains the template for %s instance ownership",
		async (kind) => {
			if (kind === "observed") {
				fake.json.set(`app.instances/${APP}`, [{ projectKey: "ANOTHER_PROJECT" }]);
			}
			if (kind === "unreadable") fake.json.delete(`app.instances/${APP}`);
			const metrics =
				kind === "no log"
					? undefined
					: session(
							kind === "attempted"
								? `dss app create-instance ${APP} --data '{}' --wait`
								: undefined,
						);
			const result = await businessProject.cleanup!(ctx, { agentRan: true, metrics });
			expect(result).toMatchObject({ ok: false, retainProject: true });
			expect(fake.calls.some((args) => args[1]?.startsWith("delete"))).toBe(false);
		},
	);
});
