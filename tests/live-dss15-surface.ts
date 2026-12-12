import { expect, } from "bun:test";
import path from "node:path";
import type { EnvironmentReport, } from "../src/resources/environment.js";
import type { ModelEvaluationListItem, } from "../src/resources/model-evaluation-stores.js";
import type { ProjectDoctorResult, } from "../src/resources/project-doctor.js";
import { LiveCapabilityError, LiveCommandError, type LiveContext, } from "./live-context.js";
import { withChildProject, } from "./live-project-surface.js";

/**
 * DSS 15 surface added for the release: file imports into UploadedFiles
 * datasets, the current data quality status, feature groups, model snippets,
 * project-local model and evaluation comparisons, `project doctor`,
 * `environment report`, and the read-only instance-admin and global-tag
 * commands. Every mutation runs in a disposable child project or on an exact
 * run-owned object of the root project. Shared instance state (general
 * settings, global variables, license, audit trail, global tag categories) is
 * only ever previewed with offline `--plan`, and that case always ends
 * blocked: a plan is never counted as a live pass.
 */

type JsonRecord = Record<string, unknown>;

const FIXTURES = path.join(import.meta.dir, "fixtures", "import-file",);

/** A small UTF-8 CSV: quoted separators, escaped quotes, non-ASCII text, an empty last cell. */
const IMPORT_CSV = [
	"city,amount,note",
	`"Zürich, CH",12.5,"said ""hi"""`,
	"Oslo,7,plain",
	"Kraków,3.25,",
	"",
].join("\n",);

const DOCTOR_CHECKS: ProjectDoctorResult["checks"][number]["id"][] = [
	"apps",
	"datasets",
	"models",
	"recipes",
	"scenarios",
	"schemas",
];
const DOCTOR_CHECK_STATUSES = ["ok", "issues", "partial", "unavailable", "not_applicable",];
const ENVIRONMENT_SECTIONS = [
	"version",
	"identity",
	"permissions",
	"connections",
	"codeEnvs",
	"compute",
	"license",
	"project",
] as const;
const ENVIRONMENT_SECTION_STATUSES = [
	"available",
	"partial",
	"permission_denied",
	"not_available",
	"not_found",
	"unknown",
	"error",
	"skipped",
];
/** The only fields `connection admin-list` may print: no params, no credentials. */
const ADMIN_CONNECTION_FIELDS = {
	name: true,
	type: true,
	usableBy: true,
	credentialsMode: true,
	allowWrite: true,
	allowManagedDatasets: true,
	allowManagedFolders: true,
	maxActivities: true,
	allowedGroups: true,
	malformed: true,
};

/** Why the shared-admin write case never executes; reported as its blocked reason. */
const ADMIN_WRITES_NOT_EXECUTED =
	"Not executed: instance general settings, global variables, the license, the audit trail and global tag categories/tags are shared beyond the disposable lab, so this suite never writes them. Only offline --plan previews ran; they are not live passes.";

/** A value planted in privileged write previews; it must never appear in their output. */
const PLAN_SENTINEL = "SDK_LIVE_PLAN_SENTINEL_VALUE";

interface ImportResult {
	imported: string;
	format: string;
	rows: number | null;
	columns: Array<{ name: string; type: string; }>;
	schemaSource: string;
}

interface Preview {
	columns: Array<{ name: string; }>;
	rows: string[][];
}

interface Comparison {
	id?: string;
	displayName?: string;
	comparedModels?: Array<{ refId?: string; }>;
}

function asRecord(value: unknown,): JsonRecord | undefined {
	return value !== null && typeof value === "object" && !Array.isArray(value,)
		? value as JsonRecord
		: undefined;
}

function requireValue<T,>(value: T | undefined | null, label: string,): T {
	if (value === undefined || value === null || value === "") throw new Error(`${label} is missing`,);
	return value;
}

/** The CLI error envelope of a failed command, or undefined for any other failure. */
function errorEnvelope(error: unknown,): JsonRecord | undefined {
	return error instanceof LiveCommandError ? asRecord(error.result,) : undefined;
}

/** Run a command that must fail; returns the CLI error envelope. */
async function expectCommandFailure(command: Promise<unknown>,): Promise<JsonRecord> {
	try {
		await command;
	} catch (error) {
		const envelope = errorEnvelope(error,);
		if (envelope) return envelope;
		throw error;
	}
	throw new Error("The command succeeded but was expected to be refused",);
}

/**
 * A denied or unsupported read becomes an explicit capability result.
 * Never surface an admin response body in live errors or audit output.
 */
async function capable<T,>(label: string, run: () => Promise<T>,): Promise<T> {
	try {
		return await run();
	} catch (error) {
		if (!(error instanceof LiveCommandError)) throw error;
		const status = errorEnvelope(error,)?.["status"];
		const answer = typeof status === "number" ? `HTTP ${status}` : `CLI exit ${error.exitCode}`;
		if (status === 401 || status === 403) {
			throw new LiveCapabilityError(`${label} needs a privilege this API key lacks (${answer})`,);
		}
		if (status === 404 || status === 405 || status === 501) {
			throw new LiveCapabilityError(
				`${label} is not served by this DSS instance (${answer})`,
				"unsupported",
			);
		}
		// oxlint-disable-next-line eslint/preserve-caught-error -- The cause may contain raw administrator data.
		throw new Error(`${label} failed (${answer}); response withheld`,);
	}
}

function firstFixtureDataset(ctx: LiveContext,): string {
	const dataset = Object.keys(ctx.fixtures.datasets,)[0];
	if (!dataset) throw new LiveCapabilityError("the lab has no baseline dataset",);
	return dataset;
}

function schemaColumns(dataset: JsonRecord,): Array<{ name?: string; type?: string; }> {
	const schema = asRecord(dataset["schema"],);
	const columns = Array.isArray(schema?.["columns"],) ? schema["columns"] : [];
	return columns.map(column => {
		const record = asRecord(column,) ?? {};
		return {
			name: record["name"] as string | undefined,
			type: record["type"] as string | undefined,
		};
	},);
}

function columnValues(preview: Preview, name: string,): string[] {
	const index = preview.columns.findIndex(column => column.name === name,);
	if (index < 0) throw new Error(`preview has no column ${name}`,);
	return preview.rows.map(row => row[index],);
}

async function fixtureEventIds(): Promise<string[]> {
	const text = await Bun.file(path.join(FIXTURES, "purchase_events.jsonl",),).text();
	return text.trim().split("\n",).map(line =>
		(JSON.parse(line,) as { event_id: string; }).event_id,
	);
}

/**
 * Import one file into a new dataset and verify it through independent reads:
 * the stored schema equals the reported columns and a preview returns them.
 */
async function importAndRead(
	ctx: LiveContext,
	projectKey: string,
	name: string,
	file: string,
	format: string,
): Promise<{ result: ImportResult; preview: Preview; }> {
	let result: ImportResult;
	try {
		result = await ctx.run<ImportResult>(
			["dataset", "import-file", name, file, "--format", format,],
			{ projectKey, },
		);
	} catch (error) {
		const envelope = errorEnvelope(error,);
		if (envelope?.["code"] !== "ambiguous_outcome") throw error;
		const failedStage = asRecord(envelope["details"],)?.["failedStage"];
		const stage = typeof failedStage === "string" ? failedStage : "unknown";
		// Inspection only after a staged failure: do not replay uploads or
		// adopt a partial dataset. The bound disposable project owns cleanup.
		const present = (await datasetNames(ctx, projectKey,)).includes(name,);
		throw new Error(
			`import-file ${format} failed at ${stage}; ${name} is ${
				present ? "listed" : "not listed"
			} in ${projectKey}; import was not retried`,
			{ cause: error, },
		);
	}
	expect(result.imported,).toBe(name,);
	expect(result.format,).toBe(format,);
	expect(result.columns.length,).toBeGreaterThan(0,);
	const stored = await ctx.run<JsonRecord>(["dataset", "get", name,], { projectKey, },);
	expect(schemaColumns(stored,),).toEqual(result.columns,);
	const preview = await ctx.run<Preview>(["dataset", "preview", name, "--max-rows", "50",], {
		projectKey,
	},);
	expect(preview.columns.map(column => column.name,),).toEqual(
		result.columns.map(column => column.name,),
	);
	return { result, preview, };
}

async function datasetNames(ctx: LiveContext, projectKey: string,): Promise<string[]> {
	const datasets = await ctx.run<Array<{ name?: string; }>>(["dataset", "list",], { projectKey, },);
	return datasets.map(dataset => dataset.name ?? "",);
}

async function exerciseDatasetImport(ctx: LiveContext,): Promise<void> {
	await ctx.check("core.dataset.import-file", [
		"dataset.import-file",
		"dataset.get",
		"dataset.preview",
		"dataset.list",
	], async () => {
		await withChildProject(ctx, "importfile", async key => {
			const csv = await ctx.writeFile(`import_${ctx.iteration}.csv`, IMPORT_CSV,);
			const parquet = path.join(FIXTURES, "purchase_events.parquet",);
			const eventIds = await fixtureEventIds();
			expect(eventIds.length,).toBe(8,);

			// A dry run validates locally and checks the name, and creates nothing.
			const planned = await ctx.run<JsonRecord>([
				"dataset",
				"import-file",
				"imp_parquet",
				parquet,
				"--format",
				"parquet",
				"--dry-run",
			], { projectKey: key, },);
			expect(planned["dryRun"],).toBe(true,);
			expect(planned["rows"],).toBe(8,);
			expect(await datasetNames(ctx, key,),).not.toContain("imp_parquet",);

			// Text: CSV with quoted separators and non-ASCII text; JSON Lines with nested items.
			const fromCsv = await importAndRead(ctx, key, "imp_csv", csv, "csv",);
			expect(fromCsv.result.rows,).toBe(3,);
			expect(columnValues(fromCsv.preview, "city",),).toEqual(["Zürich, CH", "Oslo", "Kraków",],);
			expect(columnValues(fromCsv.preview, "note",)[0],).toBe(`said "hi"`,);
			const fromJsonl = await importAndRead(
				ctx,
				key,
				"imp_jsonl",
				path.join(FIXTURES, "purchase_events.jsonl",),
				"jsonl",
			);
			expect(fromJsonl.result.rows,).toBe(8,);

			// Binary: Parquet decoded locally; XLSX uploaded as is and detected by DSS.
			const fromParquet = await importAndRead(ctx, key, "imp_parquet", parquet, "parquet",);
			expect(fromParquet.result.rows,).toBe(8,);
			const fromXlsx = await importAndRead(
				ctx,
				key,
				"imp_xlsx",
				path.join(FIXTURES, "purchase_events.xlsx",),
				"xlsx",
			);
			expect(fromXlsx.result.schemaSource,).toBe("detected",);
			expect(fromXlsx.result.columns.map(column => column.name,),).toContain("line_item_count",);
			for (const imported of [fromJsonl, fromParquet, fromXlsx,]) {
				expect(columnValues(imported.preview, "event_id",),).toEqual(eventIds,);
				expect(columnValues(imported.preview, "customer_name",)[0],).toBe("Zoë Ångström",);
			}

			// An existing name is refused and the stored dataset is left as it was.
			const refused = await expectCommandFailure(
				ctx.run(["dataset", "import-file", "imp_csv", csv, "--format", "csv",], {
					projectKey: key,
				},),
			);
			expect(String(refused["error"],),).toMatch(/already exists/,);
			const unchanged = await ctx.run<Preview>(["dataset", "preview", "imp_csv",], {
				projectKey: key,
			},);
			expect(unchanged.rows.length,).toBe(3,);
		},);
	},);
}

async function exerciseCurrentStatus(ctx: LiveContext,): Promise<void> {
	await ctx.check("core.data-quality.current-status", ["data-quality.current-status",], async () => {
		// Core setup computes the seeded in-range rule on the first baseline dataset.
		const dataset = firstFixtureDataset(ctx,);
		const status = await capable(
			"Current data quality status",
			() => ctx.run<string>(["data-quality", "current-status", dataset,],),
		);
		expect(status,).toBe("OK",);
	}, { required: false, },);
}

async function exerciseFeatureGroups(ctx: LiveContext,): Promise<void> {
	await ctx.check("infrastructure.feature-store.feature-groups", [
		"feature-store.list-feature-groups",
	], async () => {
		const groups = await capable(
			"The feature store",
			() =>
				ctx.run<Array<{ projectKey: string; name: string; }>>([
					"feature-store",
					"list-feature-groups",
				],),
		);
		expect(Array.isArray(groups,),).toBe(true,);
		// An empty list is valid; never repurpose another project's dataset to
		// manufacture a feature group.
		for (const { projectKey, name, } of groups) {
			expect(typeof projectKey === "string" && projectKey.length > 0,).toBe(true,);
			expect(typeof name === "string" && name.length > 0,).toBe(true,);
		}
	}, { required: false, },);
}

async function exerciseProjectDoctor(ctx: LiveContext,): Promise<void> {
	await ctx.check("core.project.doctor", ["project.doctor",], async () => {
		const report = await ctx.run<ProjectDoctorResult>([
			"project",
			"doctor",
			"--project-key",
			ctx.projectKey,
		],);
		expect(report.projectKey,).toBe(ctx.projectKey,);
		expect(report.checks.map(check => check.id,).sort(),).toEqual(DOCTOR_CHECKS,);
		expect(report.summary.checks,).toBe(report.checks.length,);
		for (const check of report.checks) {
			expect(DOCTOR_CHECK_STATUSES,).toContain(check.status,);
			expect(Number.isInteger(check.checked,),).toBe(true,);
			for (const issue of check.issues) {
				expect(["error", "warning",],).toContain(issue.severity,);
				expect(issue.next.every(argv => argv[0] === "dss",),).toBe(true,);
			}
		}
		// The lab owns this project: its dataset and recipe lists must be readable.
		const byId = new Map(report.checks.map(check => [check.id, check,],),);
		expect(byId.get("datasets",)?.status,).not.toBe("unavailable",);
		expect(byId.get("recipes",)?.status,).not.toBe("unavailable",);
		expect(byId.get("recipes",)?.total,).toBeGreaterThanOrEqual(
			Object.keys(ctx.fixtures.recipes,).length,
		);
	},);
}

async function exerciseEnvironmentReport(ctx: LiveContext,): Promise<void> {
	await ctx.check("core.environment.report", ["environment.report",], async () => {
		const verify = (report: EnvironmentReport, source: EnvironmentReport["projectKeySource"],) => {
			expect(report.readOnly,).toBe(true,);
			expect(report.projectKey,).toBe(ctx.projectKey,);
			expect(report.projectKeySource,).toBe(source,);
			for (const name of ENVIRONMENT_SECTIONS) {
				const section = report[name];
				expect(ENVIRONMENT_SECTION_STATUSES,).toContain(section.status,);
				for (const probe of section.sources) expect(probe.method,).toBe("GET",);
			}
			expect(report.project.data?.projectKey,).toBe(ctx.projectKey,);
			expect(report.permissions.data?.checks["readProject"],).toBe("granted",);
			expect(Object.values(report.summary,).reduce((a, b,) => a + b, 0,),).toBe(
				ENVIRONMENT_SECTIONS.length,
			);
		};
		verify(
			await ctx.run<EnvironmentReport>(["environment", "report", "--project-key", ctx.projectKey,],),
			"argument",
		);
		// Without the flag the report follows the configured default project.
		verify(await ctx.run<EnvironmentReport>(["environment", "report",],), "client_default",);
	},);
}

async function exerciseModelSnippets(ctx: LiveContext,): Promise<void> {
	await ctx.check("ml.task.models-snippets", ["ml-task.models-snippets",], async () => {
		const { analysisId, mlTaskId, trainedModelId: modelId, } = ctx.fixtures.ml ?? {};
		if (!analysisId || !mlTaskId || !modelId) {
			throw new LiveCapabilityError(
				"ML setup must provide a retained Visual ML analysis, task and trained model",
			);
		}
		const task = [analysisId, mlTaskId,];
		const all = await capable(
			"Visual ML model snippets",
			() => ctx.run<JsonRecord>(["ml-task", "models-snippets", ...task,],),
		);
		expect(Object.keys(all,),).toContain(modelId,);
		const one = await ctx.run<JsonRecord>([
			"ml-task",
			"models-snippets",
			...task,
			"--model-ids",
			modelId,
		],);
		expect(Object.keys(one,),).toEqual([modelId,],);
		expect(asRecord(one[modelId],),).toBeDefined();
		expect(one[modelId],).toEqual(all[modelId],);
	}, { required: false, },);
}

type ComparisonResource = "model-comparison" | "evaluation-comparison";

/**
 * Use a fresh exact marker in the bound root project so stored comparison
 * references remain project-local. Reconcile a lost create receipt by that
 * exact name, never by prefix or by guessing a generated id.
 */
async function comparisonLifecycle(
	ctx: LiveContext,
	resource: ComparisonResource,
	typeFlag: readonly [string, string,],
	refs: string[],
): Promise<void> {
	const name = `live_cmp_${ctx.runId}_${ctx.iteration}_${crypto.randomUUID()}`;
	const renamed = `${name}_renamed`;
	const list = () => ctx.run<Comparison[]>([resource, "list",],);
	const ownsName = (item: Comparison,) => item.displayName === name || item.displayName === renamed;
	const initial = await capable(`The ${resource} API`, list,);
	expect(initial.some(ownsName,),).toBe(false,);
	const named = async () => (await list()).filter(ownsName,);
	const create = [
		resource,
		"create",
		"--name",
		name,
		`--${typeFlag[0]}`,
		typeFlag[1],
		"--compared",
		refs.join(",",),
	];
	const preview = await ctx.run<JsonRecord>([...create, "--dry-run",],);
	expect(preview["plannedAndDryRun"],).toBe(true,);
	expect(preview["method"],).toBe("POST",);
	expect(await named(),).toEqual([],);

	let id: string | undefined;
	let deleteAttempted = false;
	try {
		try {
			const created = await ctx.run<{ created?: string; }>(create,);
			id = requireValue(created.created, `${resource} created id`,);
		} catch (error) {
			const status = errorEnvelope(error,)?.["status"];
			if (status === 401 || status === 403 || status === 501) throw error;
			const matches = await named();
			if (matches.length === 1) id = matches[0]?.id;
			if (matches.length !== 1 || !id) {
				throw new Error(
					`${resource} create failed; exact marker ${name} has ${matches.length} matches with no unique proven id; POST was not retried`,
					{ cause: error, },
				);
			}
			throw error;
		}
		const get = () => ctx.run<Comparison>([resource, "get", id!,],);
		const got = await get();
		expect(got.displayName,).toBe(name,);
		expect((got.comparedModels ?? []).map(ref => ref.refId,),).toEqual(refs,);
		expect((await named()).map(item => item.id,),).toEqual([id,],);

		await ctx.run([
			resource,
			"update",
			id,
			"--data",
			JSON.stringify({ ...got, displayName: renamed, },),
		],);
		const reread = await get();
		expect(reread.displayName,).toBe(renamed,);
		expect((reread.comparedModels ?? []).map(ref => ref.refId,),).toEqual(refs,);

		const deletion = await ctx.run<JsonRecord>([resource, "delete", id, "--dry-run",],);
		expect(deletion["method"],).toBe("DELETE",);
		expect((await get()).displayName,).toBe(renamed,);
		deleteAttempted = true;
		try {
			const deleted = await ctx.run<{ deleted: string; }>([resource, "delete", id,],);
			expect(deleted.deleted,).toBe(id,);
		} catch (error) {
			const matches = await named();
			throw new Error(
				`${resource} delete failed for ${id}; exact marker ${name} ${
					matches.some(item => item.id === id,) ? "still listed" : "not listed"
				}; DELETE was not retried`,
				{ cause: error, },
			);
		}
		expect((await list()).some(item => item.id === id || ownsName(item,),),).toBe(false,);
	} catch (error) {
		if (id !== undefined && !deleteAttempted) {
			try {
				const matches = await named();
				if (matches.length !== 1 || matches[0]?.id !== id) {
					throw new Error(
						`Cannot verify sole owned ${resource} ${id} with marker ${name}; cleanup not executed`,
						{ cause: error, },
					);
				}
				await ctx.run([resource, "delete", id,],);
			} catch (cleanupError) {
				throw new AggregateError(
					[error, cleanupError,],
					`${resource} case failed and could not confirm cleanup of ${id} (marker ${name})`,
					{ cause: cleanupError, },
				);
			}
		}
		throw error;
	}
}

/** Full id of an existing evaluation in the retained, run-owned store. */
async function retainedEvaluationRef(ctx: LiveContext,): Promise<string> {
	const storeId = ctx.fixtures.ml?.evaluationStoreId;
	if (!storeId) {
		throw new LiveCapabilityError(
			"Select ml.mes.retained-evaluation to provision a project-local evaluation",
		);
	}
	const evaluations = await ctx.run<ModelEvaluationListItem[]>([
		"model-evaluation-store",
		"list-evaluations",
		storeId,
	],);
	const prefix = `ME-${ctx.projectKey}-${storeId}-`;
	for (const item of evaluations) {
		const ref = item.ref;
		if (ref?.projectKey !== undefined && ref.projectKey !== ctx.projectKey) continue;
		if (ref?.id !== undefined && ref.id !== storeId) continue;
		const id = ref?.fullId ?? ref?.evaluationId ?? item.evaluationId ?? item.id;
		if (!id || (id.startsWith("ME-",) && !id.startsWith(prefix,))) continue;
		if (id !== prefix) return id.startsWith(prefix,) ? id : `${prefix}${id}`;
	}
	throw new LiveCapabilityError("The retained store has no readable local evaluation id",);
}

const comparisonActions = (resource: ComparisonResource,) =>
	["list", "create", "get", "update", "delete",].map(action => `${resource}.${action}`,);

async function exerciseComparisons(ctx: LiveContext,): Promise<void> {
	await ctx.check(
		"ml.model-comparison.lifecycle",
		comparisonActions("model-comparison",),
		async () => {
			const { savedModelId, savedModelVersionId, } = ctx.fixtures.ml ?? {};
			if (!savedModelId || !savedModelVersionId) {
				throw new LiveCapabilityError("ML setup must provide a retained saved model and version",);
			}
			await comparisonLifecycle(
				ctx,
				"model-comparison",
				["prediction-type", "BINARY_CLASSIFICATION",],
				[`S-${ctx.projectKey}-${savedModelId}-${savedModelVersionId}`,],
			);
		},
		{ required: false, },
	);
	await ctx.check(
		"ml.evaluation-comparison.lifecycle",
		comparisonActions("evaluation-comparison",),
		async () => {
			await comparisonLifecycle(
				ctx,
				"evaluation-comparison",
				["model-task-type", "BINARY_CLASSIFICATION",],
				[await retainedEvaluationRef(ctx,),],
			);
		},
		{ required: false, },
	);
}

async function exerciseAdminConnectionList(ctx: LiveContext,): Promise<void> {
	await ctx.check("infrastructure.connection.admin-list", ["connection.admin-list",], async () => {
		const connections = await capable(
			"connection admin-list",
			() => ctx.run<JsonRecord[]>(["connection", "admin-list",],),
		);
		expect(connections.some(connection => connection["name"] === ctx.connection,),).toBe(true,);
		for (const connection of connections) {
			expect(typeof connection["name"],).toBe("string",);
			expect(Object.keys(connection,).every(field => Object.hasOwn(ADMIN_CONNECTION_FIELDS, field,),),)
				.toBe(true,);
		}
	}, { required: false, },);
}

async function exerciseAdminReads(ctx: LiveContext,): Promise<void> {
	const read = <T,>(action: string, ...args: string[]) =>
		capable(`admin ${action}`, () => ctx.run<T>(["admin", action, ...args,],),);
	const settingsReads = ["get-license-status", "get-general-settings", "get-variables",];
	await ctx.check(
		"infrastructure.admin.safe-reads",
		settingsReads.map(action => `admin.${action}`,),
		async () => {
			for (const action of settingsReads) {
				const metadata = asRecord(await read(action,),);
				expect(Boolean(metadata,),).toBe(true,);
				if (action !== "get-license-status") continue;
				const features = asRecord(metadata?.["features"],);
				if (!features) continue;
				const report = await ctx.run<EnvironmentReport>(["environment", "report",],);
				for (
					const key of [
						"dssLicensed",
						"sparkAllowed",
						"businessAppsAllowed",
						"advancedScenarioStepsAllowed",
					] as const
				) {
					if (typeof features[key] === "boolean") {
						expect(report.license.data?.features[key],).toBe(features[key],);
					}
				}
			}
		},
		{ required: false, },
	);
	await ctx.check(
		"infrastructure.admin.log-tail",
		["admin.list-logs", "admin.get-log",],
		async () => {
			const logs = await read<Array<{ name?: string; }>>("list-logs",);
			const log = ["backend.log", "frontend.log",].find(name =>
				logs.some(entry => entry.name === name,),
			);
			if (!log) {
				throw new LiveCapabilityError(
					"Neither known platform log (backend.log or frontend.log) was listed; no log content fetched",
				);
			}
			const tail = await read<JsonRecord>("get-log", log, "--format", "text", "--max-lines", "5",);
			const text = tail["text"];
			expect(tail["name"] === log,).toBe(true,);
			expect(typeof text,).toBe("string",);
			const lines = tail["linesShown"];
			expect(typeof lines === "number" && lines >= 0 && lines <= 5,).toBe(true,);
			expect(typeof text === "string" && (text === "" || text.split("\n",).length <= 5),).toBe(true,);
		},
		{ required: false, },
	);
	await ctx.check("infrastructure.admin.metrics", ["admin.get-internal-metrics",], async () => {
		const result = await read("get-internal-metrics",);
		expect(Boolean(asRecord(result,),),).toBe(true,);
	}, { required: false, },);
	await ctx.check("infrastructure.admin.prometheus", ["admin.get-prometheus-metrics",], async () => {
		const result = await read("get-prometheus-metrics", "--verbosity", "minimal",);
		expect(typeof result,).toBe("string",);
	}, { required: false, },);
	await ctx.check("infrastructure.admin.llm-cost", ["admin.get-llm-cost-counters",], async () => {
		const result = await read<JsonRecord>("get-llm-cost-counters",);
		expect(Array.isArray(result["counters"],),).toBe(true,);
	}, { required: false, },);
}

async function exerciseGlobalTagReads(ctx: LiveContext,): Promise<void> {
	const categories = () =>
		capable(
			"global-tag list",
			() =>
				ctx.run<Array<{ name?: string; globalTags?: Array<{ name?: string; }>; }>>([
					"global-tag",
					"list",
				],),
		);
	await ctx.check("infrastructure.global-tag.reads", ["global-tag.list",], async () => {
		const listed = await categories();
		expect(Array.isArray(listed,),).toBe(true,);
		expect(listed.every(category => typeof category.name === "string" && category.name.length > 0,),)
			.toBe(true,);
	}, { required: false, },);
	await ctx.check("infrastructure.global-tag.category", ["global-tag.get",], async () => {
		const name = (await categories()).find(category => Boolean(category.name,),)?.name;
		if (!name) {
			throw new LiveCapabilityError(
				"No readable global tag categories; this suite never creates shared tags",
			);
		}
		const category = await capable(
			"global-tag get",
			() => ctx.run<JsonRecord>(["global-tag", "get", name,],),
		);
		expect(category["name"] === name,).toBe(true,);
	}, { required: false, },);
	await ctx.check("infrastructure.global-tag.tag", ["global-tag.get-tag",], async () => {
		const category = (await categories()).find(item =>
			item.name && item.globalTags?.some(tag => Boolean(tag.name,),),
		);
		const name = category?.name;
		const tagName = category?.globalTags?.find(tag => Boolean(tag.name,),)?.name;
		if (!name || !tagName) {
			throw new LiveCapabilityError(
				"No readable global tag category with a tag; this suite never creates shared tags",
			);
		}
		const tag = await capable(
			"global-tag get-tag",
			() => ctx.run<JsonRecord>(["global-tag", "get-tag", name, tagName,],),
		);
		expect(tag["name"] === tagName,).toBe(true,);
	}, { required: false, },);
}

/** Offline previews of every shared-admin write; each argv carries `--plan`. */
function adminWritePlans(runId: string,): Array<{ argv: string[]; method: string; }> {
	const category = `live_plan_${runId}`;
	const secret = JSON.stringify({ live_plan_probe: PLAN_SENTINEL, },);
	return [
		{ argv: ["admin", "save-general-settings", "--data", secret,], method: "", },
		{ argv: ["admin", "save-variables", "--data", secret,], method: "PUT", },
		{ argv: ["admin", "set-license", "--data", secret,], method: "POST", },
		{ argv: ["admin", "add-audit-event", "live-plan", "--data", secret,], method: "POST", },
		{
			argv: ["global-tag", "create", "--data", JSON.stringify({ name: category, },),],
			method: "POST",
		},
		{
			argv: [
				"global-tag",
				"update",
				category,
				"--data",
				JSON.stringify({ appliesTo: ["PROJECT",], },),
			],
			method: "PUT",
		},
		{
			argv: ["global-tag", "create-tag", category, "--data", JSON.stringify({ name: "plan", },),],
			method: "POST",
		},
		{
			argv: [
				"global-tag",
				"update-tag",
				category,
				"plan",
				"--data",
				JSON.stringify({ color: "#0f6d82", },),
			],
			method: "PUT",
		},
		{
			argv: ["global-tag", "delete-tag", category, "plan", "--deletion-mode", "KEEP",],
			method: "DELETE",
		},
		{ argv: ["global-tag", "delete", category, "--deletion-mode", "KEEP",], method: "DELETE", },
	].map(plan => ({ ...plan, argv: [...plan.argv, "--plan",], }),);
}

async function exerciseAdminWritePlans(ctx: LiveContext,): Promise<void> {
	const plans = adminWritePlans(ctx.runId,);
	await ctx.check(
		"infrastructure.admin.write-plans",
		plans.map(plan => `${plan.argv[0]}.${plan.argv[1]}`,),
		async () => {
			for (const plan of plans) {
				const result = await ctx.run<JsonRecord>(plan.argv,);
				expect(result["plan"],).toBe(true,);
				expect(result["resource"],).toBe(plan.argv[0],);
				expect(result["action"],).toBe(plan.argv[1],);
				if (plan.method) expect(result["method"],).toBe(plan.method,);
				// Previews keep payload structure only: a planted value never prints.
				expect(JSON.stringify(result,),).not.toContain(PLAN_SENTINEL,);
			}
			throw new LiveCapabilityError(ADMIN_WRITES_NOT_EXECUTED,);
		},
		{ required: false, },
	);
}

/**
 * Exercise the DSS 15 release surface. Run phase only; every case self-gates
 * on selection inside ctx.check and on its profile here, so unselected cases
 * never provision anything.
 */
export async function exerciseDss15Surface(ctx: LiveContext,): Promise<void> {
	if (ctx.phase !== "run") return;
	await exerciseDatasetImport(ctx,);
	await exerciseCurrentStatus(ctx,);
	await exerciseProjectDoctor(ctx,);
	await exerciseEnvironmentReport(ctx,);
	if (ctx.profiles.includes("ml",)) {
		await exerciseModelSnippets(ctx,);
		await exerciseComparisons(ctx,);
	}
	if (ctx.profiles.includes("infrastructure",)) {
		await exerciseFeatureGroups(ctx,);
		await exerciseAdminConnectionList(ctx,);
		await exerciseAdminReads(ctx,);
		await exerciseGlobalTagReads(ctx,);
		await exerciseAdminWritePlans(ctx,);
	}
}
