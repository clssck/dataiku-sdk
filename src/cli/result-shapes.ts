/**
 * Compact default results of the large read commands (`job get`,
 * `dataset info`, `dataset get`, `project get`, `scenario get-run`,
 * `scenario last-runs`), plus the single dispatch point for compacting
 * command results (`shapeCommandResult`).
 *
 * The SDK resources keep returning the raw DSS objects; only the CLI compacts.
 * `--full` returns the DSS object unchanged, and `--fields` projects DSS paths
 * out of it (exactly like the compact `*.list` shapes in list-output.ts).
 *
 * Imports no schema graph: the discovery schemas below are plain data.
 */
import { isRecord, } from "../utils/records.js";
import { replaceSecrets, } from "../utils/secret-sanitize.js";
import { formatUnifiedDiff, } from "../utils/unified-diff.js";
import { diagnosticText, } from "./helpers/diagnosis-output.js";
import { shapeListResult, } from "./list-output.js";
import { DATASET_GET_DROPPED_KEYS, PROJECT_GET_DROPPED_KEYS, } from "./read-shapes.js";

type Item = Record<string, unknown>;

function record(value: unknown,): Item {
	return isRecord(value,) ? value : {};
}

function nonEmptyString(value: unknown,): string | undefined {
	return typeof value === "string" && value.length > 0 ? value : undefined;
}

/** Drop `undefined` members so absent optional fields are omitted, never null. */
function defined(fields: Item,): Item {
	return Object.fromEntries(Object.entries(fields,).filter(([, value,],) => value !== undefined,),);
}

/** `{ type, message }` of a DSS error object (`error`, `firstFailure`); undefined when empty. */
function errorSummary(value: unknown,): Item | undefined {
	if (!isRecord(value,)) return undefined;
	const shaped = defined({
		type: nonEmptyString(value["errorType"],),
		message: nonEmptyString(value["detailedMessage"],) ?? nonEmptyString(value["message"],),
	},);
	return Object.keys(shaped,).length > 0 ? shaped : undefined;
}

/**
 * Output id/project of a job output across DSS shapes: `targetDataset` +
 * `targetDatasetProjectKey`, `targetManagedFolder`, `targetSavedModel`, ...
 * and the plain `{ id, projectKey }` form.
 */
function outputTarget(output: Item,): { id: unknown; projectKey: unknown; } {
	const targetKey = Object.keys(output,).find((key,) =>
		/^target[A-Z]/.test(key,) && !key.endsWith("ProjectKey",) && key !== "targetPartition"
		&& typeof output[key] === "string",
	);
	return {
		id: targetKey === undefined ? output["id"] : output[targetKey],
		projectKey: targetKey === undefined ? output["projectKey"] : output[`${targetKey}ProjectKey`],
	};
}

function shapeJobOutput(output: unknown, jobProjectKey: unknown,): Item {
	const fields = record(output,);
	const { id, projectKey, } = outputTarget(fields,);
	const partition = fields["targetPartition"] ?? fields["partition"];
	return defined({
		type: fields["type"],
		id,
		projectKey: typeof projectKey === "string" && projectKey !== jobProjectKey
			? projectKey
			: undefined,
		partition: typeof partition === "string" && partition !== "NP" ? partition : undefined,
	},);
}

function shapeJobActivity(activity: unknown,): Item {
	const fields = record(activity,);
	return defined({
		id: fields["activityId"],
		recipe: fields["recipeName"],
		recipeType: fields["recipeType"],
		state: fields["state"],
		totalTime: fields["totalTime"],
		warnings: record(fields["warnings"],)["totalCount"],
		error: errorSummary(fields["firstFailure"],),
		message: nonEmptyString(fields["message"],),
	},);
}

/** `job get`: state, outputs, progress, and the failure; never the log tail. */
function shapeJobGet(result: unknown,): unknown {
	if (!isRecord(result,)) return result;
	const base = record(result["baseStatus"],);
	const def = record(base["def"],);
	const activities = record(base["activities"],);
	return defined({
		id: def["id"],
		name: def["name"],
		type: def["type"],
		state: base["state"],
		initiator: nonEmptyString(def["initiator"],)
			?? nonEmptyString(record(result["initiator"],)["login"],),
		triggeredFrom: def["triggeredFrom"],
		startTime: base["jobStartTime"],
		endTime: base["jobEndTime"],
		outputs: Array.isArray(def["outputs"],)
			? def["outputs"].map((output,) => shapeJobOutput(output, def["projectKey"],),)
			: undefined,
		progress: result["globalState"],
		error: errorSummary(result["error"],),
		activities: Object.values(activities,).map(shapeJobActivity,),
	},);
}

/** Extra column keys worth keeping when set (DSS sends most as ""/defaults). */
const COLUMN_EXTRA_KEYS = ["meaning", "comment",] as const;

function shapeColumn(column: unknown,): Item {
	const fields = record(column,);
	const shaped: Item = { name: fields["name"], type: fields["type"], };
	for (const key of COLUMN_EXTRA_KEYS) {
		const value = nonEmptyString(fields[key],);
		if (value !== undefined) shaped[key] = value;
	}
	return shaped;
}

function shapeLastBuild(value: unknown,): Item | undefined {
	if (!isRecord(value,)) return undefined;
	const shaped = defined({
		jobId: value["jobId"],
		success: value["buildSuccess"],
		startTime: value["buildStartTime"],
		endTime: value["buildEndTime"],
	},);
	return Object.keys(shaped,).length > 0 ? shaped : undefined;
}

/** `dataset info`: what the dataset is, its schema, flow neighbours, and freshness. */
function shapeDatasetInfo(result: unknown,): unknown {
	if (!isRecord(result,)) return result;
	const dataset = record(result["dataset"],);
	const params = record(dataset["params"],);
	const columns = record(dataset["schema"],)["columns"];
	const tags = dataset["tags"];
	const quality = record(result["dataQualityStatus"],);
	const versioning = record(result["versioning"],);
	const timeline = record(result["timeline"],);
	return defined({
		name: result["name"] ?? dataset["name"],
		type: result["type"] ?? dataset["type"],
		managed: dataset["managed"],
		connection: params["connection"] ?? params["uploadConnection"],
		formatType: dataset["formatType"],
		partitioned: result["partitioned"],
		schema: Array.isArray(columns,) ? columns.map(shapeColumn,) : undefined,
		recipes: Array.isArray(result["recipes"],)
			? result["recipes"].map((recipe,) => record(recipe,)["name"],)
			: undefined,
		buildable: result["buildable"],
		upstreamBuildable: result["upstreamBuildable"],
		downstreamBuildable: result["downstreamBuildable"],
		tags: Array.isArray(tags,) && tags.length > 0 ? tags : undefined,
		dataQuality: Object.keys(quality,).length > 0 && quality["numberItems"] !== 0
			? result["dataQualityStatus"]
			: undefined,
		lastBuild: shapeLastBuild(result["lastBuild"],),
		lastModifiedOn: versioning["lastModifiedOn"] ?? timeline["lastModifiedOn"],
		lastModifiedBy: record(versioning["lastModifiedBy"] ?? timeline["lastModifiedBy"],)["login"],
	},);
}

/**
 * Recursively remove empty strings, arrays and objects (including objects that
 * become empty). `false`, `0` and `null` are kept. Array positions are
 * preserved: an element that empties out stays as its empty value.
 */
function pruneEmpty(value: unknown,): unknown {
	if (typeof value === "string") return value.length === 0 ? undefined : value;
	if (Array.isArray(value,)) {
		if (value.length === 0) return undefined;
		return value.map((item,) =>
			pruneEmpty(item,) ?? (typeof item === "string" ? "" : Array.isArray(item,) ? [] : {}),
		);
	}
	if (isRecord(value,)) {
		const pruned: Item = {};
		for (const [key, member,] of Object.entries(value,)) {
			const kept = pruneEmpty(member,);
			if (kept !== undefined) pruned[key] = kept;
		}
		return Object.keys(pruned,).length === 0 ? undefined : pruned;
	}
	return value;
}

function withoutKeys(source: Item, keys: readonly string[],): Item {
	return Object.fromEntries(Object.entries(source,).filter(([key,],) => !keys.includes(key,),),);
}

/** `dataset get`: the settings object minus metadata and empty/default noise. */
function shapeDatasetGet(result: unknown,): unknown {
	if (!isRecord(result,)) return result;
	const settings = withoutKeys(result, DATASET_GET_DROPPED_KEYS,);
	const formatParams = settings["formatParams"];
	if (isRecord(formatParams,)) {
		settings["formatParams"] = withoutKeys(formatParams, ["hiveSeparators",],);
	}
	return pruneEmpty(settings,) ?? {};
}

const PERMISSION_KEY = /^can[A-Z]/;

/**
 * `project get`: as `dataset get`, with the boolean permission flags
 * (`can*`, `isProjectAdmin`) collapsed to the denied ones. Absent from the
 * list means granted, so nothing is lost.
 */
function shapeProjectGet(result: unknown,): unknown {
	if (!isRecord(result,)) return result;
	const settings = withoutKeys(result, PROJECT_GET_DROPPED_KEYS,);
	const deniedPermissions: string[] = [];
	for (const [key, value,] of Object.entries(settings,)) {
		if (typeof value !== "boolean" || !(PERMISSION_KEY.test(key,) || key === "isProjectAdmin")) {
			continue;
		}
		if (!value) deniedPermissions.push(key,);
		delete settings[key];
	}
	const pruned = record(pruneEmpty(settings,),);
	return { ...pruned, deniedPermissions, };
}

/** Scenario/step/job outcomes that count as a failure worth diagnosing. */
const FAILED_OUTCOMES: Record<string, true> = { FAILED: true, ABORTED: true, };

function isFailedOutcome(value: unknown,): boolean {
	return typeof value === "string" && FAILED_OUTCOMES[value] === true;
}

/** Message of a DSS `thrown` exception object (`{ clazz, message, ... }`). */
function thrownMessage(value: unknown,): string | undefined {
	const thrown = record(value,);
	return nonEmptyString(thrown["message"],) ?? nonEmptyString(thrown["detailedMessage"],);
}

function reportItems(stepRun: Item, type: string,): Item[] {
	const items = stepRun["additionalReportItems"];
	return Array.isArray(items,)
		? items.filter((item,): item is Item => isRecord(item,) && item["type"] === type,)
		: [];
}

const NESTED_ERROR_CHARS = 600;
const NESTED_ERROR_SCAN_CHARS = 32_000;
const ANSI_ESCAPE = /\u001b\[[0-?]*[ -/]*[@-~]/g;
const EXCEPTION_LINE =
	/^\s*((?:[A-Za-z_]\w{0,80}\.){0,8}(?:[A-Za-z_]\w{0,80})?(?:Error|Exception|Exit|Interrupt|Fault)):[ \t]*(\S.*)$/;
const SQL_COLUMN_CAUSE = /\bno such column:\s*[A-Za-z_][\w.]{0,199}(?=[\s'"`),.;]|$)/i;

/** Notebook export errors embed the cell, environment, and traceback. Keep only a bounded cause. */
function nestedError(
	thrown: unknown,
	secrets: readonly string[],
): { errorType?: string; message: string; } | undefined {
	const raw = thrownMessage(thrown,);
	if (!raw) return undefined;
	const clean = (text: string,) => diagnosticText(text, secrets,);
	const excerpt = raw.slice(0, NESTED_ERROR_SCAN_CHARS,).replace(ANSI_ESCAPE, "",);
	let lastException: { errorType: string; message: string; } | undefined;
	const lines = excerpt.split(/\r?\n/,);
	// A partial final line could cut a credential (or change the error). Do not use it.
	if (raw.length > NESTED_ERROR_SCAN_CHARS) lines.pop();
	for (const line of lines) {
		const match = EXCEPTION_LINE.exec(line,);
		if (!match) continue;
		const errorType = clean(match[1].slice(match[1].lastIndexOf(".",) + 1,),);
		const reason = clean(match[2],);
		const cause = SQL_COLUMN_CAUSE.exec(reason,);
		if (cause) return { errorType, message: `${errorType}: ${cause[0]}`, };
		const message = `${errorType}: ${reason}`;
		if (message.length <= NESTED_ERROR_CHARS) lastException = { errorType, message, };
	}
	if (lastException) return lastException;
	if (raw.length > NESTED_ERROR_CHARS || /[\r\n]/.test(excerpt.trim(),)) return undefined;
	const message = clean(excerpt.trim(),);
	return message !== "" && message.length <= NESTED_ERROR_CHARS ? { message, } : undefined;
}

interface ChildRunReference {
	scenarioId: string;
	projectKey: string;
	runId?: string;
	failure?: ScenarioFailure;
}

/** Restrict both auto-reads and suggested commands to safe, nonsecret identifiers. */
function nestedId(value: unknown, secrets: readonly string[],): string | undefined {
	return isCommandSafeId(value,) && value.trim() === value
			&& replaceSecrets(value, secrets,) === value
		? value
		: undefined;
}

const CHILD_LOG_LINES = 200;
const CHILD_LOG_LINE_CHARS = 4_096;
const CHILD_LOG_EXECUTION = /^[\dT Z:.[\],/+-]{10,45} INFO \[Child\] Executing: \//;
const CHILD_RUN_SCRIPT =
	/\/scenarios\/([^/]+)\/([^/]+)\/(\d{4}(?:-\d{2}){5}-\d{3})\/[A-Za-z0-9_.-]+\/script\.py$/;

/** Some DSS 15 reports identify the run only in a platform-generated child execution line. */
function loggedChildRunId(item: Item, projectKey: string, scenarioId: string,): string | undefined {
	const lines = record(item["logTail"],)["lines"];
	// A partial scan cannot establish that the run ID is unique.
	if (!Array.isArray(lines,) || lines.length > CHILD_LOG_LINES) return undefined;
	let runId: string | undefined;
	for (const line of lines) {
		if (typeof line !== "string" || line.length > CHILD_LOG_LINE_CHARS) return undefined;
		if (!CHILD_LOG_EXECUTION.test(line,)) continue;
		const text = line.trimEnd();
		const path = text.slice(text.lastIndexOf(" ",) + 1,);
		if (!path.startsWith("/",) || /[\s"'\\]|\/\.{1,2}\//.test(path,)) continue;
		const match = CHILD_RUN_SCRIPT.exec(path,);
		if (!match || match[1] !== projectKey || match[2] !== scenarioId) continue;
		if (runId && runId !== match[3]) return undefined;
		runId = match[3];
	}
	return runId;
}

function childRunReference(
	item: Item,
	target: Item,
	runProjectKey: unknown,
	secrets: readonly string[],
): ChildRunReference | undefined {
	const scenarioId = nestedId(target["scenarioId"], secrets,);
	const projectKey = nestedId(target["projectKey"] ?? runProjectKey, secrets,);
	if (!scenarioId || !projectKey) return undefined;
	const ids = [item["runId"], item["scenarioRunId"], target["runId"],].filter(
		(id,) => id !== undefined,
	);
	const runId = ids.length > 0
		? ids.every((id,) => id === ids[0],) ? nestedId(ids[0], secrets,) : undefined
		: target["projectKey"] === projectKey && projectKey === runProjectKey
		? nestedId(loggedChildRunId(item, projectKey, scenarioId,), secrets,)
		: undefined;
	return { scenarioId, projectKey, ...(runId ? { runId, } : {}), };
}

function nestedStepFailure(
	fields: Item,
	projectKey: unknown,
	secrets: readonly string[],
	runThrown: unknown,
): ScenarioFailure | undefined {
	const step = record(fields["step"],);
	const params = record(step["params"],);
	const children = reportItems(fields, "SCENARIO_DONE",).filter((item,) =>
		isFailedOutcome(item["outcome"],),
	);
	if (children.length > 0 || step["type"] === "run_scenario") {
		const item = children.length === 1 ? children[0] : undefined;
		const target = item ? record(item["target"],) : params;
		const compatible = !item || (target["type"] === "SCENARIO"
			&& (params["scenarioId"] === undefined || params["scenarioId"] === target["scenarioId"])
			&& (params["projectKey"] === undefined
				|| params["projectKey"] === (target["projectKey"] ?? projectKey)));
		const childRun = children.length <= 1 && compatible
			? childRunReference(item ?? {}, target, projectKey, secrets,)
			: undefined;
		return {
			...(nestedError(item?.["thrown"], secrets,) ?? nestedError(runThrown, secrets,)),
			...(childRun ? { childRun, } : {}),
		};
	}
	const notebooks = reportItems(fields, "CREATED_JUPYTER_EXPORT",).filter((item,) =>
		isFailedOutcome(item["outcome"],) && record(item["target"],)["type"] === "JUPYTER_NOTEBOOK",
	);
	if (notebooks.length === 0 && step["type"] !== "create_jupyter_export") return undefined;
	const item = notebooks.length === 1 ? notebooks[0] : undefined;
	const target = item ? record(item["target"],) : params;
	const notebookProjectKey = nestedId(target["projectKey"] ?? projectKey, secrets,);
	const notebook = notebooks.length <= 1
			&& (target["projectKey"] === undefined || notebookProjectKey)
		? nestedId(target["notebookId"], secrets,)
		: undefined;
	return {
		...(nestedError(item?.["thrown"], secrets,) ?? nestedError(runThrown, secrets,)),
		...(notebook ? { notebook, } : {}),
		...(notebookProjectKey && notebookProjectKey !== projectKey ? { notebookProjectKey, } : {}),
	};
}

/**
 * One `stepRuns[]` entry: the step identity and outcome, the datasets it built
 * (`BUILT_DATASET` report items) and the jobs it ran (`JOB_EXECUTED`, with the
 * thrown message). The job log tail DSS embeds in the report is dropped.
 */
function shapeScenarioStep(stepRun: unknown, runProjectKey: unknown,): Item {
	const fields = record(stepRun,);
	const step = record(fields["step"],);
	const result = record(fields["result"],);
	const datasets = reportItems(fields, "BUILT_DATASET",).map((item,) => {
		const target = record(item["target"],);
		const partition = target["partition"];
		return defined({
			dataset: target["datasetName"],
			projectKey: typeof target["projectKey"] === "string" && target["projectKey"] !== runProjectKey
				? target["projectKey"]
				: undefined,
			partition: typeof partition === "string" && partition !== "NP" ? partition : undefined,
			outcome: item["outcome"],
		},);
	},);
	const rawItems = fields["additionalReportItems"];
	const nested = step["type"] === "run_scenario" || step["type"] === "create_jupyter_export"
		|| (Array.isArray(rawItems,) && rawItems.some((item,) => {
			const kind = record(item,)["type"];
			return kind === "SCENARIO_DONE" || kind === "CREATED_JUPYTER_EXPORT";
		},));
	const jobs = reportItems(fields, "JOB_EXECUTED",).map((item,) =>
		defined({
			jobId: item["jobId"],
			outcome: item["outcome"],
			// A job on a notebook step can repeat the entire cell and traceback.
			message: nested ? undefined : thrownMessage(item["thrown"],),
		},),
	);
	return defined({
		id: step["id"],
		name: step["name"],
		type: step["type"],
		outcome: result["outcome"],
		message: nested ? undefined : thrownMessage(result["thrown"],),
		datasets: datasets.length > 0 ? datasets : undefined,
		jobs: jobs.length > 0 ? jobs : undefined,
	},);
}

/**
 * First failure of a shaped run: the failed step, its failed job and dataset,
 * and the most specific message (job, then step, then scenario).
 */
function firstScenarioFailure(
	steps: Item[],
	rawSteps: unknown[],
	runThrown: unknown,
	projectKey: unknown,
	secrets: readonly string[],
	briefErrors: boolean,
): ScenarioFailure | undefined {
	for (const [index, step,] of steps.entries()) {
		const jobs = (step["jobs"] as Item[] | undefined) ?? [];
		const job = jobs.find((entry,) => isFailedOutcome(entry["outcome"],),);
		if (!isFailedOutcome(step["outcome"],) && !job) continue;
		const datasets = (step["datasets"] as Item[] | undefined) ?? [];
		const dataset = datasets.find((entry,) => isFailedOutcome(entry["outcome"],),);
		const fields = record(rawSteps[index],);
		const stepThrown = record(fields["result"],)["thrown"];
		const nested = nestedStepFailure(
			fields,
			projectKey,
			secrets,
			stepThrown ?? runThrown,
		);
		// Nested reports identify the failing object. Keep accompanying job IDs in
		// steps, but don't diagnose them as an unrelated recipe failure.
		if (nested) return defined({ stepId: nestedId(step["id"], secrets,), ...nested, },);
		const jobMessage = nonEmptyString(job?.["message"],);
		const error = briefErrors
			? nestedError(jobMessage ? { message: jobMessage, } : stepThrown ?? runThrown, secrets,)
			: { message: jobMessage ?? nonEmptyString(step["message"],) ?? thrownMessage(runThrown,), };
		return defined({
			stepId: briefErrors ? nestedId(step["id"], secrets,) : step["id"],
			jobId: briefErrors ? nestedId(job?.["jobId"], secrets,) : job?.["jobId"],
			dataset: briefErrors ? nestedId(dataset?.["dataset"], secrets,) : dataset?.["dataset"],
			datasetProjectKey: briefErrors
				? nestedId(dataset?.["projectKey"], secrets,)
				: dataset?.["projectKey"],
			...error,
		},);
	}
	if (briefErrors) return nestedError(runThrown, secrets,);
	const message = thrownMessage(runThrown,);
	return message === undefined ? undefined : { message, };
}

function projectKeyArgs(projectKey: unknown,): string[] {
	return typeof projectKey === "string" && projectKey.length > 0
		? ["--project-key", projectKey,]
		: [];
}

/** Inputs of a failed recipe a diagnosis looks at (schemas inlined or named in `next`). */
export const DIAGNOSIS_INPUT_LIMIT = 3;

/**
 * The failed activity of a job: the recipe that failed and the datasets it
 * read, plus what was read from them for the diagnosis.
 */
export interface FailedActivity {
	recipe: string;
	inputs: string[];
	inputsReported?: boolean;
	/** Additional job evidence when the scenario report only names a generic failure. */
	errorMessage?: string;
	/** The recipe payload (code, or the JSON of a visual recipe) when it was read and is small enough to inline. */
	payload?: string | object;
	/** Columns (`{ name, type }`) by input name, for the inputs read and small enough to inline. */
	inputSchemas?: Record<string, unknown[]>;
}

/** Targeted evidence reads needed before editing, or a log when diagnosis is incomplete. */
function failureNextSteps(
	failure: ScenarioFailure,
	scenarioId: unknown,
	runId: unknown,
	projectKey: unknown,
	activity: FailedActivity | undefined,
): Pick<ScenarioRunDiagnosis, "next" | "optionalNext"> {
	const pk = isCommandSafeId(projectKey,) ? projectKeyArgs(projectKey,) : [];
	const inlined = activity?.inputSchemas ?? {};
	const inspect = activity
		? [
			...(activity.payload === undefined && isCommandSafeId(activity.recipe,)
				? [["dss", "recipe", "cat", activity.recipe, ...pk,],]
				: []),
			...activity.inputs.slice(0, DIAGNOSIS_INPUT_LIMIT,).filter((input,) =>
				isCommandSafeId(input,) && !Object.hasOwn(inlined, input,),
			).map((input,) => ["dss", "dataset", "schema", input, ...pk,],),
		]
		: [];
	const log = isCommandSafeId(failure["jobId"],)
		? ["dss", "job", "log", failure["jobId"], "--errors-only", ...pk,]
		: isCommandSafeId(scenarioId,) && isCommandSafeId(runId,)
		? [
			"dss",
			"scenario",
			"log",
			scenarioId,
			runId,
			...(isCommandSafeId(failure["stepId"],) ? ["--step-id", failure["stepId"],] : []),
			...pk,
		]
		: undefined;
	if (failure.childRun) {
		const child = failure.childRun;
		const childPk = projectKeyArgs(child.projectKey,);
		inspect.push(
			child.runId
				? ["dss", "scenario", "get-run", child.scenarioId, child.runId, ...childPk,]
				: ["dss", "scenario", "last-runs", child.scenarioId, "--limit", "5", ...childPk,],
		);
	}
	if (failure.notebook && (failure.notebookProjectKey || isCommandSafeId(projectKey,))) {
		const notebookPk = projectKeyArgs(failure.notebookProjectKey ?? projectKey,);
		inspect.push(["dss", "notebook", "get-jupyter", failure.notebook, ...notebookPk,],);
		if (log && hasUsefulScenarioFailureMessage(failure["message"],)) {
			return { next: inspect, optionalNext: [log,], };
		}
	}
	const complete = activity?.payload !== undefined && activity.inputsReported !== false
		&& activity.inputs.length <= DIAGNOSIS_INPUT_LIMIT
		&& activity.inputs.every((name,) => Object.hasOwn(inlined, name,),)
		&& hasUsefulScenarioFailureMessage(failure["message"],);
	if (complete) return log ? { optionalNext: [log,], } : {};
	if (log) inspect.push(log,);
	return inspect.length > 0 ? { next: inspect, } : {};
}

/** Generic job status text does not explain why a run failed. */
export function hasUsefulScenarioFailureMessage(value: unknown,): boolean {
	if (typeof value !== "string") return false;
	const message = value.trim();
	return message.length > 0
		&& !/^(?:failed|error|unknown error|(?:job|step|scenario|build|recipe)(?: run)? (?:has )?failed)[.!]?$/i
			.test(message,);
}

/** Scenario identity of a run object (`scenarioRun` or a last-runs item). */
export function runScenarioIdentity(run: Item,): { scenarioId: unknown; projectKey: unknown; } {
	const scenario = record(run["scenario"],);
	const target = record(record(run["result"],)["target"],);
	return {
		scenarioId: scenario["id"] ?? target["scenarioId"],
		projectKey: scenario["projectKey"] ?? target["projectKey"],
	};
}

function runTrigger(run: Item,): Item | undefined {
	const trigger = record(record(run["trigger"],)["trigger"],);
	const shaped = defined({
		type: nonEmptyString(trigger["type"],),
		name: nonEmptyString(trigger["name"],),
	},);
	return Object.keys(shaped,).length > 0 ? shaped : undefined;
}

const COMMAND_SAFE_ID = /^[A-Za-z0-9_][A-Za-z0-9_.-]*$/;

/**
 * Whether a server-derived identifier (recipe, scenario, project, job or future id) may be
 * written into suggested command text. Whitespace, quotes, shell metacharacters, control
 * characters, and a leading `-` (read as a flag) all fail.
 */
export function isCommandSafeId(value: unknown,): value is string {
	return typeof value === "string" && value.length <= 256 && COMMAND_SAFE_ID.test(value,);
}

interface ScenarioFailure extends Item {
	notebook?: string;
	notebookProjectKey?: string;
	childRun?: ChildRunReference;
}

export interface ScenarioRunDiagnosis {
	failure?: ScenarioFailure;
	next?: string[][];
	optionalNext?: string[][];
	hint?: string;
}

export interface ScenarioRunContext {
	scenarioId?: string;
	projectKey?: string;
	runId?: string;
	secrets?: readonly string[];
	/** A child review uses a bounded error summary even for ordinary step failures. */
	briefErrors?: boolean;
}

/**
 * Failure diagnosis of a raw `scenario get-run` report: the first failure
 * (`{ stepId, jobId, dataset, message }`) and the next command(s) to run as
 * argv arrays. With the failed recipe known, `failure` also names it and its
 * inputs and carries the payload and input columns that were read, and `hint`
 * names the edit-and-rerun commands, so the agent neither fetches them nor
 * looks up the write commands. Empty when the run did not fail.
 */
export function scenarioRunDiagnosis(
	details: unknown,
	activity?: FailedActivity,
	context?: ScenarioRunContext,
): ScenarioRunDiagnosis {
	const fields = record(details,);
	const run = record(fields["scenarioRun"],);
	const result = record(run["result"],);
	const identity = runScenarioIdentity(run,);
	const scenarioId = context?.scenarioId ?? identity.scenarioId;
	const projectKey = context?.projectKey ?? identity.projectKey;
	const nestedProjectKey = projectKey ?? record(run["trigger"],)["projectKey"];
	const runId = context?.runId ?? run["runId"];
	const rawSteps: unknown[] = Array.isArray(fields["stepRuns"],) ? fields["stepRuns"] : [];
	const steps = rawSteps.map((stepRun,) => shapeScenarioStep(stepRun, projectKey,),);
	const failed = isFailedOutcome(result["outcome"],)
		|| steps.some((step,) => isFailedOutcome(step["outcome"],),);
	if (!failed) return {};
	const failure = firstScenarioFailure(
		steps,
		rawSteps,
		result["thrown"],
		nestedProjectKey,
		context?.secrets ?? [],
		context?.briefErrors ?? false,
	) ?? {};
	if (!activity) {
		return {
			failure,
			...failureNextSteps(
				failure,
				scenarioId,
				runId,
				failure.notebook ? nestedProjectKey : projectKey,
				undefined,
			),
		};
	}
	const located = defined({
		...failure,
		message: hasUsefulScenarioFailureMessage(failure["message"],)
			? failure["message"]
			: activity.errorMessage ?? failure["message"],
		recipe: activity.recipe,
		inputs: activity.inputs,
		payload: activity.payload,
		inputSchemas: activity.inputSchemas,
	},);
	const continuation = failureNextSteps(located, scenarioId, runId, projectKey, activity,);
	const pkSafe = typeof projectKey !== "string" || projectKey === "" || isCommandSafeId(projectKey,);
	// Server-reported names are placed in command text an agent may execute: omit the text, keep `failure` and `next`.
	if (!isCommandSafeId(activity.recipe,) || !pkSafe) {
		return { failure: located, ...continuation, };
	}
	const pk = projectKeyArgs(projectKey,).join(" ",);
	const suffix = pk === "" ? "" : ` ${pk}`;
	const rerun = isCommandSafeId(scenarioId,)
		? `; rerun: dss scenario run-and-wait ${scenarioId}${suffix}`
		: "";
	const hint = `To fix: dss recipe set-payload ${activity.recipe} --old TEXT --new TEXT${suffix}`
		+ `${rerun}.`;
	return { failure: located, ...continuation, hint, };
}

/**
 * `scenario get-run`: run identity, outcome, timing, trigger, per-step
 * datasets/jobs, the first failure, and next-step argv. Never the trigger
 * auth context, run-as user, API key metadata, or job log tails.
 */
function shapeScenarioGetRun(result: unknown,): unknown {
	if (!isRecord(result,) || !isRecord(result["scenarioRun"],)) return result;
	const run = result["scenarioRun"];
	const runResult = record(run["result"],);
	const { scenarioId, projectKey, } = runScenarioIdentity(run,);
	const start = typeof run["start"] === "number" ? run["start"] : undefined;
	const end = typeof run["end"] === "number" ? run["end"] : undefined;
	const steps = Array.isArray(result["stepRuns"],)
		? result["stepRuns"].map((stepRun,) => shapeScenarioStep(stepRun, projectKey,),)
		: [];
	const { failure, next, } = scenarioRunDiagnosis(result,);
	return defined({
		runId: run["runId"],
		scenarioId,
		projectKey,
		outcome: runResult["outcome"],
		start,
		end,
		durationMs: start !== undefined && end !== undefined && end >= start ? end - start : undefined,
		trigger: runTrigger(run,),
		steps,
		failure,
		next,
	},);
}

/**
 * One `scenario last-runs` item: identity, outcome, timing, trigger, failure
 * message, and for a failed run the `scenario get-run` argv that shows why.
 */
function shapeScenarioRunSummary(item: unknown,): unknown {
	if (!isRecord(item,)) return item;
	const result = record(item["result"],);
	const message = thrownMessage(result["thrown"],);
	const { scenarioId, projectKey, } = runScenarioIdentity(item,);
	const next = isFailedOutcome(result["outcome"],) && isCommandSafeId(scenarioId,)
			&& isCommandSafeId(item["runId"],)
			&& (typeof projectKey !== "string" || isCommandSafeId(projectKey,))
		? [[
			"dss",
			"scenario",
			"get-run",
			scenarioId,
			item["runId"],
			...(typeof projectKey === "string" ? ["--project-key", projectKey,] : []),
		],]
		: undefined;
	// DSS lists an in-progress run with `end: 0` and no result outcome.
	const running = result["outcome"] === undefined && item["end"] === 0;
	return defined({
		runId: item["runId"],
		outcome: running ? "RUNNING" : result["outcome"],
		start: item["start"] ?? result["start"],
		end: item["end"] ?? result["end"],
		trigger: runTrigger(item,),
		failure: message === undefined ? undefined : { message, },
		next,
	},);
}

/** `scenario last-runs`: one small object per run, newest first as DSS returns them. */
function shapeScenarioLastRuns(result: unknown,): unknown {
	return Array.isArray(result,) ? result.map(shapeScenarioRunSummary,) : result;
}

/** Compact read shapers by `resource.action`. */
const READ_SHAPERS: Record<string, (result: unknown,) => unknown> = {
	"job.get": shapeJobGet,
	"dataset.info": shapeDatasetInfo,
	"dataset.get": shapeDatasetGet,
	"project.get": shapeProjectGet,
	"scenario.get-run": shapeScenarioGetRun,
	"scenario.last-runs": shapeScenarioLastRuns,
	"scenario.runs-by-date": shapeScenarioLastRuns,
};

const MAX_DRY_RUN_CHANGES = 50;
/** Longest compact JSON (characters) of a changed value printed as is. */
const DRY_RUN_VALUE_CHARS = 300;
const DRY_RUN_DIFF_LINES = 60;

type Difference = [path: string, before: unknown, after: unknown,];

/**
 * Leaf differences of two JSON values in encounter order: objects by key
 * (`current` keys, then keys only in `next`), arrays of equal length by index;
 * arrays of different length and values of different types are one difference.
 * An absent key (or `undefined`) is `undefined`. Keeps the first
 * MAX_DRY_RUN_CHANGES entries and counts the rest.
 */
function collectDifferences(
	before: unknown,
	after: unknown,
	path: string,
	state: { count: number; kept: Difference[]; },
): void {
	if (Array.isArray(before,) && Array.isArray(after,) && before.length === after.length) {
		for (let index = 0; index < before.length; index++) {
			collectDifferences(
				before[index],
				after[index],
				path === "" ? `${index}` : `${path}.${index}`,
				state,
			);
		}
		return;
	}
	if (isRecord(before,) && isRecord(after,)) {
		for (const key of Object.keys(before,)) {
			collectDifferences(before[key], after[key], path === "" ? key : `${path}.${key}`, state,);
		}
		for (const key of Object.keys(after,)) {
			if (Object.hasOwn(before, key,)) continue;
			collectDifferences(undefined, after[key], path === "" ? key : `${path}.${key}`, state,);
		}
		return;
	}
	if (before === after) return;
	state.count++;
	if (state.kept.length < MAX_DRY_RUN_CHANGES) state.kept.push([path, before, after,],);
}

/**
 * One reported difference `{ path, before?, after? }` (the same key names as
 * `scenario update`'s `changes`; an absent side is omitted). For a value whose
 * compact JSON exceeds DRY_RUN_VALUE_CHARS it gives `beforeBytes`/`afterBytes`
 * instead (and, for multi-line strings, a unified line diff) so a big payload
 * never prints twice.
 */
function describeDifference([path, before, after,]: Difference,): Item {
	const beforeJson = before === undefined ? undefined : JSON.stringify(before,);
	const afterJson = after === undefined ? undefined : JSON.stringify(after,);
	if (
		(beforeJson?.length ?? 0) <= DRY_RUN_VALUE_CHARS
		&& (afterJson?.length ?? 0) <= DRY_RUN_VALUE_CHARS
	) {
		return {
			path,
			...(before === undefined ? {} : { before, }),
			...(after === undefined ? {} : { after, }),
		};
	}
	const beforeBytes = beforeJson === undefined
		? undefined
		: Buffer.byteLength(typeof before === "string" ? before : beforeJson,);
	const afterBytes = afterJson === undefined
		? undefined
		: Buffer.byteLength(typeof after === "string" ? after : afterJson,);
	const sizes = {
		...(beforeBytes === undefined ? {} : { beforeBytes, }),
		...(afterBytes === undefined ? {} : { afterBytes, }),
	};
	if (
		typeof before === "string" && typeof after === "string"
		&& (before.includes("\n",) || after.includes("\n",))
	) {
		return {
			path,
			...sizes,
			diff: formatUnifiedDiff(before, after, path, DRY_RUN_DIFF_LINES,).diff,
		};
	}
	return { path, ...sizes, };
}

/**
 * A dry-run result that carries both `current` and `next` reports their
 * difference instead (`changes`, `changeCount`, `changesTruncated`), in place
 * of the two members; every other member is kept. A handler that already
 * reports its own `changes`/`changeCount` (scenario update) keeps them and
 * just loses the two copies.
 */
function describeDryRunChange(result: unknown,): unknown {
	if (!isRecord(result,) || result["dryRun"] !== true) return result;
	const { current, next, } = result;
	if (
		typeof current !== "object" || current === null || typeof next !== "object" || next === null
	) {
		return result;
	}
	const ownChanges = Object.hasOwn(result, "changes",) || Object.hasOwn(result, "changeCount",);
	const state: { count: number; kept: Difference[]; } = { count: 0, kept: [], };
	if (!ownChanges) collectDifferences(current, next, "", state,);
	const described: Item = {};
	for (const [key, value,] of Object.entries(result,)) {
		if (key === "next") continue;
		if (key !== "current") {
			described[key] = value;
		} else if (!ownChanges) {
			described["changes"] = state.kept.map(describeDifference,);
			described["changeCount"] = state.count;
			if (state.count > state.kept.length) described["changesTruncated"] = true;
		}
	}
	return described;
}

/**
 * Compact a command result for agents: `*.list` items (filter, cap, compact
 * fields), the large read commands, and the difference a dry-run reports in
 * place of its `current` and `next` copies. `--full` and `--fields` bypass
 * all of it so the DSS object (or a projection of it) is returned.
 */
export function shapeCommandResult(
	resource: string,
	action: string,
	result: unknown,
	flags: Record<string, string | boolean>,
): unknown {
	const raw = flags["full"] === true || typeof flags["fields"] === "string";
	const described = raw ? result : describeDryRunChange(result,);
	if (action === "list") return shapeListResult(resource, described, flags,);
	const shaper = READ_SHAPERS[`${resource}.${action}`];
	if (!shaper || raw) return described;
	return shaper(described,);
}
