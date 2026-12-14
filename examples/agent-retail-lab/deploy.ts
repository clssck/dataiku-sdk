#!/usr/bin/env bun
/**
 * Deploy the Agent Retail Lab example project to a DSS instance with the installed `dss` CLI.
 *
 *   bun examples/agent-retail-lab/deploy.ts [--project-key KEY] [--plan]
 *
 * Steps: check the archive, the target key and the managed connection; ensure the
 * `agent_retail_polars` code env; import the archive; build every managed dataset and
 * folder and train every saved model; run the project's scenarios; compute data quality;
 * verify with `dss project doctor`, the saved model versions and a non-empty check on every
 * managed dataset.
 *
 * --plan runs only the read-only checks and prints every write step, validating each
 * write command with the CLI's own --plan. Nothing that changes DSS is sent.
 *
 * Output never echoes raw CLI results: only selected fields, with URLs and email
 * addresses redacted from error messages.
 */
import * as fs from "node:fs";
import * as path from "node:path";
import { parseArgs, } from "node:util";

const ARCHIVE = path.join(import.meta.dir, "agent-retail-lab.zip",);
const CONNECTION = "dataiku-managed-storage";
const CODE_ENV = "agent_retail_polars";
const PYTHON_INTERPRETER = "PYTHON311";
const POLARS_SPEC = "polars==1.39.3";
const BUILD_SCENARIO = "arl_deploy_build_all";
const SCENARIOS = ["sci_ml_refresh", "py_customer_quality_gate", "retail_reporting_refresh",];
const WAIT_MS = String(60 * 60 * 1000,);
const PROJECT_KEY_PATTERN = /^[A-Z][A-Z0-9_]*$/;
const USAGE = "Usage: bun examples/agent-retail-lab/deploy.ts [--project-key KEY] [--plan]";

type CliResult = { exitCode: number; json: unknown; };
type CliFailure = {
	code?: string;
	outcome?: string;
	error?: string;
	hint?: string;
	failure?: { message?: string; };
};
type ArchiveReport = {
	valid?: boolean;
	memberCount?: number;
	sizeBytes?: number;
	sourceProjectKey?: string;
	issues?: { severity?: string; code?: string; }[];
};
type CodeEnv = { requestedPackages?: string[]; installedPackages?: string[]; };
type Dataset = { name: string; managed?: boolean; metricsChecks?: { checks?: unknown[]; }; };
type SavedModel = { id: string; name?: string; versionsCount?: number; };
type DoctorReport = {
	status?: string;
	summary?: { ok?: number; checks?: number; };
	checks?: { id?: string; status?: string; }[];
};
type FlowItem = { type: "DATASET" | "MANAGED_FOLDER" | "SAVED_MODEL"; itemId: string; };

class DeployError extends Error {}

function print(line: string,): void {
	process.stdout.write(`${line}\n`,);
}

function parseOptions(): { projectKey: string; plan: boolean; } {
	try {
		const { values, } = parseArgs({
			args: process.argv.slice(2,),
			options: {
				"project-key": { type: "string", default: "AGENT_RETAIL_LAB", },
				plan: { type: "boolean", default: false, },
				help: { type: "boolean", short: "h", default: false, },
			},
			strict: true,
			allowPositionals: false,
		},);
		if (values.help) {
			print(USAGE,);
			process.exit(0,);
		}
		const projectKey = values["project-key"];
		if (!PROJECT_KEY_PATTERN.test(projectKey,)) {
			throw new Error(`invalid --project-key ${projectKey}: use A-Z, 0-9 and _ only`,);
		}
		return { projectKey, plan: values.plan, };
	} catch (error) {
		process.stderr.write(`${(error as Error).message}\n${USAGE}\n`,);
		process.exit(2,);
	}
}

function redact(text: string,): string {
	return text
		.replace(/\bhttps?:\/\/[^\s"'<>)]+/gi, "<url>",)
		.replace(/[\w.%+-]+@[\w-]+(?:\.[\w-]+)+/g, "<email>",);
}

function describeFailure(argv: string[], result: CliResult,): string {
	const body = (result.json ?? {}) as CliFailure;
	const parts = [
		`dss ${argv.slice(0, 3,).join(" ",)} exited ${result.exitCode}`,
		body.code ? `code=${body.code}` : "",
		body.outcome ? `outcome=${body.outcome}` : "",
		body.error ?? "",
		body.failure?.message ?? "",
		body.hint ? `hint: ${body.hint}` : "",
	];
	return redact(parts.filter(Boolean,).join("; ",),);
}

async function dss(argv: string[],): Promise<CliResult> {
	let proc;
	try {
		proc = Bun.spawn(["dss", ...argv,], { stdout: "pipe", stderr: "pipe", stdin: "ignore", },);
	} catch {
		throw new DeployError(
			"the `dss` CLI is not on PATH; install it with `npm install --global dataiku-sdk`",
		);
	}
	// stderr carries JSONL diagnostics; it is drained but never printed.
	const [stdout, , exitCode,] = await Promise.all([
		new Response(proc.stdout,).text(),
		new Response(proc.stderr,).text(),
		proc.exited,
	],);
	let json: unknown = null;
	try {
		json = stdout.trim() ? JSON.parse(stdout,) : null;
	} catch {
		json = null;
	}
	return { exitCode, json, };
}

/** Run a dss command that must succeed; returns its parsed stdout. */
async function must<T,>(argv: string[],): Promise<T> {
	const result = await dss(argv,);
	if (result.exitCode !== 0) throw new DeployError(describeFailure(argv, result,),);
	return result.json as T;
}

/** Validate a write command locally with the CLI's --plan (no DSS request). */
async function validatePlan(argv: string[],): Promise<void> {
	await must<unknown>([...argv, "--plan",],);
}

let stepNumber = 0;
function step(title: string,): void {
	stepNumber += 1;
	print(`\n[${stepNumber}] ${title}`,);
}
function info(message: string,): void {
	print(`    ${message}`,);
}
function showCommand(argv: string[], note = "",): void {
	const shown = argv
		.map((arg,) => (arg === ARCHIVE ? path.relative(process.cwd(), ARCHIVE,) : arg),)
		.map((arg,) => (/^[\w@%+=:,./-]+$/.test(arg,) ? arg : `'${arg.replaceAll("'", "'\\''",)}'`),);
	info(`${note}dss ${shown.join(" ",)}`,);
}

async function inspectArchive(): Promise<void> {
	step("Checking the project archive",);
	if (!fs.existsSync(ARCHIVE,)) throw new DeployError(`archive not found: ${ARCHIVE}`,);
	const report = await must<ArchiveReport>(["project", "inspect-archive", ARCHIVE,],);
	const errors = (report.issues ?? []).filter((issue,) => issue.severity === "error",);
	if (report.valid !== true || errors.length > 0) {
		const codes = errors.map((issue,) => issue.code ?? "unknown",).join(", ",);
		throw new DeployError(`archive is not importable: ${codes || "invalid archive"}`,);
	}
	info(
		`ok: ${report.memberCount ?? 0} members, ${report.sizeBytes ?? 0} bytes, `
			+ `source key ${report.sourceProjectKey ?? "unknown"}`,
	);
}

async function checkProjectKeyFree(projectKey: string,): Promise<void> {
	step(`Checking that project ${projectKey} does not exist yet`,);
	const projects = await must<{ projectKey: string; }[]>(["project", "list",],);
	if (projects.some((project,) => project.projectKey === projectKey,)) {
		throw new DeployError(
			`project ${projectKey} already exists; pass --project-key with a new key`,
		);
	}
	info("ok: key is free",);
}

async function checkConnection(): Promise<void> {
	step(`Checking managed connection ${CONNECTION}`,);
	const argv = ["connection", "info", CONNECTION,];
	// The connection details are instance-specific: only the exit status is used.
	const result = await dss(argv,);
	if (result.exitCode !== 0) {
		throw new DeployError(
			`connection ${CONNECTION} is missing or not readable (${describeFailure(argv, result,)}). `
				+ "The lab's managed datasets and folder live on it; use a DSS trial that provides it.",
		);
	}
	info(`ok: ${CONNECTION} is available`,);
}

const createEnvArgv = [
	"code-env",
	"create",
	"PYTHON",
	CODE_ENV,
	"--deployment-mode",
	"DESIGN_MANAGED",
	"--python-interpreter",
	PYTHON_INTERPRETER,
	"--params",
	JSON.stringify({ installCorePackages: true, },),
];
const updatePackagesArgv = ["code-env", "update-packages", "PYTHON", CODE_ENV,];

async function ensureCodeEnv(plan: boolean,): Promise<void> {
	step(`Ensuring Python code env ${CODE_ENV} with polars`,);
	const envs = await must<{ envName: string; }[]>(["code-env", "list", "--lang", "PYTHON",],);
	const exists = envs.some((env,) => env.envName === CODE_ENV,);
	// set-packages replaces the requested list, so an existing env keeps its other packages.
	let packages: string[] | null = [POLARS_SPEC,];
	if (exists) {
		const env = await must<CodeEnv>(["code-env", "get", "PYTHON", CODE_ENV,],);
		const requested = env.requestedPackages ?? [];
		packages = requested.some((spec,) => /^polars\b/i.test(spec.trim(),),)
			? null
			: [...requested, POLARS_SPEC,];
		info(packages ? "exists without polars: will add it" : "exists with polars: reusing it",);
	} else {
		info("missing: will create it",);
	}
	const setPackagesArgv = [
		"code-env",
		"set-packages",
		"PYTHON",
		CODE_ENV,
		"--packages",
		(packages ?? [POLARS_SPEC,]).join("\n",),
	];

	if (plan) {
		await validatePlan(createEnvArgv,);
		showCommand(createEnvArgv, exists ? "(only when missing) " : "",);
		for (const argv of [setPackagesArgv, updatePackagesArgv,]) {
			await validatePlan(argv,);
			showCommand(argv, packages ? "" : "(only when polars is missing) ",);
		}
		return;
	}

	if (!exists) {
		info("creating (this can take a few minutes)",);
		await must<unknown>(createEnvArgv,);
	}
	if (packages) {
		await must<unknown>(setPackagesArgv,);
		info("installing packages",);
		await must<unknown>(updatePackagesArgv,);
	}
	const env = await must<CodeEnv>(["code-env", "get", "PYTHON", CODE_ENV,],);
	const installed = (env.installedPackages ?? []).find((spec,) => /^polars==/i.test(spec,),);
	if (!installed) throw new DeployError(`code env ${CODE_ENV} has no installed polars package`,);
	info(`ok: ${installed}`,);
}

async function importProject(projectKey: string, plan: boolean,): Promise<void> {
	step(`Importing the archive as ${projectKey}`,);
	const argv = ["project", "import", ARCHIVE, "--target-project-key", projectKey,];
	if (plan) {
		await validatePlan(argv,);
		showCommand(argv,);
		return;
	}
	const result = await must<{ usedProjectKey?: string; }>(argv,);
	if (result.usedProjectKey !== projectKey) {
		throw new DeployError(
			`DSS imported the project as ${result.usedProjectKey ?? "an unknown key"}, not ${projectKey}`,
		);
	}
	info(`ok: imported ${projectKey}`,);
}

async function listDatasets(projectKey: string,): Promise<Dataset[]> {
	return must<Dataset[]>([
		"dataset",
		"list",
		"--full",
		"--limit",
		"10000",
		"--project-key",
		projectKey,
	],);
}

function buildScenarioBody(items: FlowItem[],): string {
	return JSON.stringify({
		description:
			"Temporary deploy scenario: builds every managed dataset and folder and trains every saved model. Deleted after the run.",
		params: {
			steps: [{
				id: "build_all",
				type: "build_flowitem",
				name: "Build all managed outputs",
				enabled: true,
				runConditionType: "RUN_IF_STATUS_MATCH",
				runConditionStatuses: ["SUCCESS", "WARNING",],
				params: {
					builds: items.map((item,) => ({ ...item, partitionsSpec: "", }),),
					jobType: "RECURSIVE_BUILD",
					autoUpdateSchemaBeforeEachRecipeRun: false,
					stopAtFlowZoneBoundary: false,
					handleWarningsAs: "WARNING",
					proceedOnFailure: false,
				},
			},],
		},
	},);
}

function scenarioOutcome(json: unknown,): string | undefined {
	if (!json || typeof json !== "object") return undefined;
	if ("outcome" in json && typeof json.outcome === "string") return json.outcome;
	if ("details" in json) return scenarioOutcome(json.details,);
	return "result" in json ? scenarioOutcome(json.result,) : undefined;
}

function runScenarioArgv(projectKey: string, scenarioId: string,): string[] {
	return [
		"scenario",
		"run-and-wait",
		scenarioId,
		"--timeout",
		WAIT_MS,
		"--project-key",
		projectKey,
	];
}

async function runScenario(projectKey: string, scenarioId: string,): Promise<void> {
	const argv = runScenarioArgv(projectKey, scenarioId,);
	const started = Date.now();
	const result = await dss(argv,);
	// A WARNING run exits 4 with the wait result (and its outcome) under `details.result`.
	const outcome = scenarioOutcome(result.json,) ?? (result.exitCode === 0 ? "SUCCESS" : "FAILED");
	const accepted = (result.exitCode === 0 && outcome === "SUCCESS")
		|| ((result.exitCode === 0 || result.exitCode === 4) && outcome === "WARNING");
	if (!accepted) {
		throw new DeployError(
			`scenario ${scenarioId} did not succeed: ${describeFailure(argv, result,)}`,
		);
	}
	info(`${scenarioId}: ${outcome} (${Math.round((Date.now() - started) / 1000,)}s)`,);
}

async function buildFlow(projectKey: string, plan: boolean,): Promise<void> {
	step("Building every managed dataset and folder and training the saved models (one job)",);
	const createArgv = (body: string,) => [
		"scenario",
		"create",
		BUILD_SCENARIO,
		"Deploy: build all managed outputs",
		"--type",
		"step_based",
		"--data",
		body,
		"--project-key",
		projectKey,
	];
	const deleteArgv = [
		"scenario",
		"delete",
		BUILD_SCENARIO,
		"--if-exists",
		"--project-key",
		projectKey,
	];
	if (plan) {
		info("after import: list managed datasets, folders and saved models, then run one temporary",);
		info("scenario whose recursive build step targets all of them, and delete it",);
		await validatePlan(createArgv(buildScenarioBody([{ type: "DATASET", itemId: "orders", },],),),);
		showCommand(createArgv("<build step targeting every managed item>",),);
		for (const argv of [runScenarioArgv(projectKey, BUILD_SCENARIO,), deleteArgv,]) {
			await validatePlan(argv,);
			showCommand(argv,);
		}
		return;
	}
	const datasets = (await listDatasets(projectKey,)).filter((dataset,) => dataset.managed === true,);
	const folders = await must<{ id: string; }[]>(["folder", "list", "--project-key", projectKey,],);
	const models = await must<SavedModel[]>(["saved-model", "list", "--project-key", projectKey,],);
	// Saved models rebuild only when targeted explicitly, so each one is a build target.
	const items: FlowItem[] = [
		...datasets.map((dataset,): FlowItem => ({ type: "DATASET", itemId: dataset.name, }),),
		...folders.map((folder,): FlowItem => ({ type: "MANAGED_FOLDER", itemId: folder.id, }),),
		...models.map((model,): FlowItem => ({ type: "SAVED_MODEL", itemId: model.id, }),),
	];
	info(
		`${datasets.length} managed datasets, ${folders.length} managed folder(s), ${models.length} saved model(s)`,
	);
	await must<unknown>(createArgv(buildScenarioBody(items,),),);
	try {
		await runScenario(projectKey, BUILD_SCENARIO,);
	} finally {
		await must<unknown>(deleteArgv,);
	}
}

async function runProjectScenarios(projectKey: string, plan: boolean,): Promise<void> {
	step("Running the project scenarios (ML refresh and gate, customer quality gate, reporting)",);
	for (const scenarioId of SCENARIOS) {
		if (plan) {
			const argv = runScenarioArgv(projectKey, scenarioId,);
			await validatePlan(argv,);
			showCommand(argv,);
		} else {
			await runScenario(projectKey, scenarioId,);
		}
	}
}

async function computeDataQuality(projectKey: string, plan: boolean,): Promise<void> {
	step("Computing data quality rules",);
	const computeArgv = (dataset: string,) => [
		"data-quality",
		"compute",
		dataset,
		"--wait",
		"--timeout",
		WAIT_MS,
		"--project-key",
		projectKey,
	];
	if (plan) {
		await validatePlan(computeArgv("orders",),);
		showCommand(computeArgv("<dataset>",), "for each dataset with rules: ",);
		return;
	}
	const withRules = (await listDatasets(projectKey,))
		.filter((dataset,) => (dataset.metricsChecks?.checks?.length ?? 0) > 0,)
		.map((dataset,) => dataset.name,);
	for (const name of withRules) await must<unknown>(computeArgv(name,),);
	const statuses = await must<Record<string, string>>([
		"data-quality",
		"project-status",
		"--only-monitored",
		"false",
		"--project-key",
		projectKey,
	],);
	const counts = new Map<string, number>();
	const failing: string[] = [];
	for (const name of withRules) {
		const status = statuses[name] ?? "NOT_COMPUTED";
		counts.set(status, (counts.get(status,) ?? 0) + 1,);
		if (status === "WARNING") info(`warning: ${name} has data quality warnings`,);
		else if (status !== "OK") failing.push(`${name}=${status}`,);
	}
	const summary = [...counts,].map(([status, count,],) => `${status} ${count}`,).join(", ",);
	info(`${withRules.length} datasets with rules: ${summary}`,);
	if (failing.length) throw new DeployError(`data quality failed: ${failing.join(", ",)}`,);
}

async function verify(projectKey: string, plan: boolean,): Promise<void> {
	step("Verifying project health, models and built data",);
	const doctorArgv = ["project", "doctor", "--project-key", projectKey,];
	const previewArgv = (dataset: string,) => [
		"dataset",
		"preview",
		dataset,
		"--limit",
		"1",
		"--project-key",
		projectKey,
	];
	if (plan) {
		showCommand(doctorArgv,);
		showCommand(["saved-model", "list", "--project-key", projectKey,],);
		showCommand(previewArgv("<dataset>",), "for each managed dataset: ",);
		return;
	}
	const doctor = await must<DoctorReport>(doctorArgv,);
	if (doctor.status !== "ok") {
		const issues = (doctor.checks ?? [])
			.filter((check,) => check.status !== "ok" && check.status !== "notApplicable",)
			.map((check,) => `${check.id ?? "?"}=${check.status ?? "?"}`,);
		throw new DeployError(
			`project doctor reports ${doctor.status ?? "no status"}: ${issues.join(", ",)}`,
		);
	}
	info(`doctor: ok (${doctor.summary?.ok ?? 0}/${doctor.summary?.checks ?? 0} checks)`,);

	const untrained =
		(await must<SavedModel[]>(["saved-model", "list", "--project-key", projectKey,],))
			.filter((model,) => (model.versionsCount ?? 0) < 1,)
			.map((model,) => model.name ?? model.id,);
	if (untrained.length) {
		throw new DeployError(`saved models without a version: ${untrained.join(", ",)}`,);
	}
	info("saved models: every model has a trained version",);

	const queue = (await listDatasets(projectKey,))
		.filter((dataset,) => dataset.managed === true,)
		.map((dataset,) => dataset.name,);
	const total = queue.length;
	const empty: string[] = [];
	const worker = async () => {
		for (let name = queue.shift(); name !== undefined; name = queue.shift()) {
			const { exitCode, json, } = await dss(previewArgv(name,),);
			const rows =
				json && typeof json === "object" && "rowCount" in json && typeof json.rowCount === "number"
					? json.rowCount
					: 0;
			if (exitCode !== 0 || rows < 1) empty.push(name,);
		}
	};
	await Promise.all(Array.from({ length: 4, }, worker,),);
	if (empty.length) {
		throw new DeployError(`managed datasets without rows: ${empty.sort().join(", ",)}`,);
	}
	info(`all ${total} managed datasets are built and non-empty`,);
}

async function main(): Promise<void> {
	const { projectKey, plan, } = parseOptions();
	print(`Agent Retail Lab deploy → project ${projectKey}${plan ? " (plan only: no writes)" : ""}`,);
	await inspectArchive();
	await checkProjectKeyFree(projectKey,);
	await checkConnection();
	await ensureCodeEnv(plan,);
	await importProject(projectKey, plan,);
	await buildFlow(projectKey, plan,);
	await runProjectScenarios(projectKey, plan,);
	await computeDataQuality(projectKey, plan,);
	await verify(projectKey, plan,);
	print(
		plan
			? "\nPlan complete. Run again without --plan to deploy."
			: `\nDone: ${projectKey} is deployed and verified. To remove it, see "Deploy" in the README.`,
	);
}

try {
	await main();
} catch (error) {
	const message = error instanceof DeployError ? error.message : redact(String(error,),);
	process.stderr.write(`\nDeploy failed: ${message}\n`,);
	process.exit(1,);
}
