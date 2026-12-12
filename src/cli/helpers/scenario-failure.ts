/**
 * Failure location of a scenario run: the failed job's recipe, its code and the
 * columns of its first inputs, read only when the run failed. Shared by
 * `scenario get-run` / `run-and-wait` and `project diagnose`; whatever cannot be
 * read stays a command in `next` and a gap the caller may report.
 */
import type { DataikuClient, } from "../../client.js";
import { ClientValidationError, DataikuError, } from "../../errors.js";
import { asRecord, } from "../../utils/records.js";
import {
	DIAGNOSIS_INPUT_LIMIT,
	type FailedActivity,
	type ScenarioRunDiagnosis,
	scenarioRunDiagnosis,
} from "../result-shapes.js";
import { recipePayloadValue, } from "./recipe.js";

/** Why a diagnosis fact is absent: refused, missing, over a bound, not named by DSS, or unexplained. */
export type EvidenceGapReason = "denied" | "not_found" | "limit" | "not_reported" | "unknown";
export interface EvidenceGap {
	fact: "job" | "recipe" | "payload" | "inputSchema";
	name?: string;
	reason: EvidenceGapReason;
}

/** Largest recipe payload (characters) and widest input schema (columns) a diagnosis inlines. */
export interface FailureEvidenceLimits {
	payloadChars: number;
	schemaColumns: number;
	columnTextChars?: number;
}

export const GET_RUN_EVIDENCE_LIMITS: FailureEvidenceLimits = {
	payloadChars: 12_000,
	schemaColumns: 100,
};

type Read<T,> = { value: T; gap?: never; } | { value?: never; gap: EvidenceGapReason; };

/** A read error as a gap reason; only the classification, never server text. */
export function evidenceGapReason(error: unknown,): EvidenceGapReason {
	if (error instanceof DataikuError) {
		if (error.status === 401 || error.status === 403 || error.category === "forbidden") {
			return "denied";
		}
		if (error.category === "not_found") return "not_found";
		return "unknown";
	}
	return error instanceof ClientValidationError ? "not_reported" : "unknown";
}

async function read<T,>(run: () => Promise<T>,): Promise<Read<T>> {
	try {
		return { value: await run(), };
	} catch (error) {
		return { gap: evidenceGapReason(error,), };
	}
}

/**
 * The recipe a failed job was running and the datasets it read, from one
 * `job get` (its FAILED activity). A gap when the job cannot be read or names
 * no failed recipe: the diagnosis then stays job-level.
 */
async function failedActivity(
	c: DataikuClient,
	jobId: string,
	projectKey: string | undefined,
): Promise<Read<FailedActivity>> {
	const job = await read(() => c.jobs.get(jobId, projectKey,),);
	if (job.gap) return job;
	const activities = asRecord(asRecord(asRecord(job.value,)?.["baseStatus"],)?.["activities"],)
		?? {};
	for (const key in activities) {
		if (!Object.hasOwn(activities, key,)) continue;
		const activity = asRecord(activities[key],);
		if (activity?.["state"] !== "FAILED" || typeof activity["recipeName"] !== "string") continue;
		const rawSources = activity["sources"];
		const sources = Array.isArray(rawSources,) ? rawSources : [];
		const inputs = new Set<string>();
		for (const value of sources) {
			const source = asRecord(value,);
			const id = source?.["id"];
			if (typeof id !== "string") continue;
			const kind = source?.["type"];
			if (kind !== undefined && kind !== "DATASET" && kind !== "DATASET_PARTITION") continue;
			const dot = id.indexOf(".",);
			inputs.add(dot > 0 && id.slice(0, dot,) === projectKey ? id.slice(dot + 1,) : id,);
		}
		const error = asRecord(activity["firstFailure"],);
		const errorMessage = error?.["detailedMessage"] ?? error?.["message"];
		return {
			value: {
				recipe: activity["recipeName"],
				inputs: [...inputs,],
				inputsReported: Array.isArray(rawSources,),
				...(typeof errorMessage === "string" ? { errorMessage, } : {}),
			},
		};
	}
	return { gap: "not_reported", };
}

async function diagnosisPayload(
	c: DataikuClient,
	recipe: string,
	projectKey: string | undefined,
	maxChars: number,
): Promise<Read<string | object>> {
	if (recipe === "." || recipe === "..") return { gap: "not_reported", };
	const text = await read(() => c.recipes.getPayload(recipe, { projectKey, },),);
	if (text.gap) return text;
	return text.value.length <= maxChars
		? { value: recipePayloadValue(text.value,), }
		: { gap: "limit", };
}

async function diagnosisInputSchema(
	c: DataikuClient,
	input: string,
	projectKey: string | undefined,
	limits: FailureEvidenceLimits,
): Promise<Read<unknown[]>> {
	if (input === "." || input === "..") return { gap: "not_reported", };
	const schema = await read(() => c.datasets.schema(input, projectKey,),);
	if (schema.gap) return schema;
	const columns = schema.value?.columns;
	if (!Array.isArray(columns,)) return { gap: "not_reported", };
	if (columns.length > limits.schemaColumns) return { gap: "limit", };
	for (const column of columns) {
		if (typeof column?.name !== "string" || typeof column?.type !== "string") {
			return { gap: "not_reported", };
		}
		const { name, type, } = column;
		const maxText = limits.columnTextChars;
		if (maxText !== undefined && (name.length > maxText || type.length > maxText)) {
			return { gap: "limit", };
		}
	}
	return { value: columns.map(({ name, type, },) => ({ name, type, }),), };
}

/**
 * The failed recipe's payload and the columns of its first inputs, fetched in
 * parallel. Whatever cannot be read, or is too large to inline, is left out
 * (it stays a command in `next`) and reported as a gap.
 */
async function withFailureEvidence(
	c: DataikuClient,
	activity: FailedActivity,
	projectKey: string | undefined,
	limits: FailureEvidenceLimits,
	gaps: EvidenceGap[],
): Promise<FailedActivity> {
	const inputs = activity.inputs.slice(0, DIAGNOSIS_INPUT_LIMIT,);
	const [payload, ...schemas] = await Promise.all([
		diagnosisPayload(c, activity.recipe, projectKey, limits.payloadChars,),
		...inputs.map((input,) => diagnosisInputSchema(c, input, projectKey, limits,),),
	],);
	if (payload.gap) gaps.push({ fact: "payload", name: activity.recipe, reason: payload.gap, },);
	if (activity.inputsReported === false) {
		gaps.push({ fact: "inputSchema", reason: "not_reported", },);
	}
	const inputSchemas: [string, unknown[],][] = [];
	schemas.forEach((schema, index,) => {
		if (schema.gap) gaps.push({ fact: "inputSchema", name: inputs[index], reason: schema.gap, },);
		else inputSchemas.push([inputs[index], schema.value,],);
	},);
	return {
		...activity,
		...(payload.gap ? {} : { payload: payload.value, }),
		...(inputSchemas.length > 0 ? { inputSchemas: Object.fromEntries(inputSchemas,), } : {}),
	};
}

export interface LocatedFailure {
	diagnosis: ScenarioRunDiagnosis;
	/** Facts the diagnosis could not establish, and why. Empty when nothing failed or all was read. */
	gaps: EvidenceGap[];
}

/**
 * Diagnosis of a raw run report, located at the failed recipe when its job
 * names one, with that recipe's code and input columns. Extra reads happen only
 * when the run failed at a job.
 */
export async function locateRunFailure(
	c: DataikuClient,
	details: unknown,
	context: { projectKey?: string; scenarioId?: string; runId?: string; },
	limits: FailureEvidenceLimits = GET_RUN_EVIDENCE_LIMITS,
): Promise<LocatedFailure> {
	const plain = scenarioRunDiagnosis(details, undefined, context,);
	const jobId = plain.failure?.["jobId"];
	if (typeof jobId !== "string" || jobId === "." || jobId === "..") {
		return { diagnosis: plain, gaps: [], };
	}
	const runProject = asRecord(asRecord(asRecord(details,)?.["scenarioRun"],)?.["trigger"],)
		?.["projectKey"];
	const pk = context.projectKey ?? (typeof runProject === "string" ? runProject : undefined);
	const activity = await failedActivity(c, jobId, pk,);
	if (activity.gap) {
		return {
			diagnosis: plain,
			gaps: [{
				fact: activity.gap === "not_reported" ? "recipe" : "job",
				name: jobId,
				reason: activity.gap,
			},],
		};
	}
	const gaps: EvidenceGap[] = [];
	const located = await withFailureEvidence(c, activity.value, pk, limits, gaps,);
	return { diagnosis: scenarioRunDiagnosis(details, located, context,), gaps, };
}
