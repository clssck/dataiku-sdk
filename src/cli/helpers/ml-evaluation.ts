import type { DataikuClient, } from "../../client.js";
import { requirePathSegment, } from "../../resources/base.js";
import type {
	MlTaskSettings,
	MlTaskTrainResult,
	MlTrainedModelDetails,
} from "../../resources/ml-tasks.js";
import { asRecord, } from "../../utils/records.js";

type Json = Record<string, unknown>;

/** Most candidates `ml-task evaluate` reads in one call. */
export const ML_EVALUATE_CANDIDATE_LIMIT = 10;
/** Feature names listed per role; `count` stays exact. */
const ML_FEATURE_NAME_LIMIT = 20;
/** Model detail reads in flight at once. */
const DETAILS_CONCURRENCY = 3;

const FEATURE_ROLES: Record<string, true> = {
	INPUT: true,
	REJECT: true,
	TARGET: true,
	WEIGHT: true,
	TIME: true,
	TIMESERIES_IDENTIFIER: true,
	TREATMENT: true,
};

interface FeatureRoleSummary {
	count: number;
	/** Sorted; at most {@link ML_FEATURE_NAME_LIMIT}. */
	names: string[];
	truncated?: true;
}

interface MlCandidateSummary {
	id: string;
	trainState?: string;
	algorithm?: string;
	predictionType?: string;
	target?: string;
	features?: Record<string, FeatureRoleSummary>;
	split?: { trainRows?: number; testRows?: number; heldOut: boolean; };
	/** Held-out AUC: set only with classification, a train/test split with rows on both sides, and a value in [0, 1]. */
	auc?: number;
	aucSource?: "perf.tiMetrics.auc" | "perf.auc";
	/** Why a metric is absent or should not be trusted. */
	notes?: string[];
}

interface MlEvaluation {
	analysisId: string;
	mlTaskId: string;
	/** Models known to the task (explicit ids: the ids asked for). */
	total: number;
	candidates: MlCandidateSummary[];
	/** Trained models not read because of {@link ML_EVALUATE_CANDIDATE_LIMIT}. */
	omitted?: number;
	hint?: string;
	optionalNext?: string[][];
}

interface MlSettingsSummary {
	analysisId: string;
	mlTaskId: string;
	taskType?: string;
	predictionType?: string;
	backendType?: string;
	target?: string;
	guessPolicy?: string;
	metric?: string;
	features: Record<string, FeatureRoleSummary>;
	split?: Json;
	algorithms: { enabled: string[]; disabled: number; };
	hint: string;
	optionalNext: string[][];
}

function text(value: unknown,): string | undefined {
	return typeof value === "string" && value.trim().length > 0 ? value : undefined;
}

function rowCount(value: unknown,): number | undefined {
	return typeof value === "number" && Number.isSafeInteger(value,) && value >= 0 ? value : undefined;
}

function finite(value: unknown,): number | undefined {
	return typeof value === "number" && Number.isFinite(value,) ? value : undefined;
}

/** Feature names grouped by DSS role (`INPUT`, `REJECT`, `TARGET`, ...), bounded per role. */
function featureRoles(perFeature: Json,): Record<string, FeatureRoleSummary> {
	const byRole: Record<string, FeatureRoleSummary> = {};
	for (const name in perFeature) {
		if (!Object.hasOwn(perFeature, name,)) continue;
		const rawRole = text(asRecord(perFeature[name],)?.role,);
		const role = rawRole && Object.hasOwn(FEATURE_ROLES, rawRole,) ? rawRole : "UNKNOWN";
		const group = byRole[role] ??= { count: 0, names: [], };
		group.count++;
		if (group.names.length < ML_FEATURE_NAME_LIMIT) group.names.push(name,);
		else group.truncated = true;
	}
	for (const group of Object.values(byRole,)) group.names.sort();
	return byRole;
}

function validAuc(value: unknown,): number | undefined {
	const auc = finite(value,);
	return auc !== undefined && auc >= 0 && auc <= 1 ? auc : undefined;
}

/** One trained model's comparable evidence, from its DSS details only: nothing is inferred. */
function summarizeCandidate(id: string, details: MlTrainedModelDetails,): MlCandidateSummary {
	const model = asRecord(details,) ?? {};
	const core = asRecord(model.coreParams,);
	const preprocessing = asRecord(model.preprocessing,);
	const perFeature = asRecord(preprocessing?.per_feature,) ?? asRecord(preprocessing?.perFeature,);
	const predictionType = text(core?.prediction_type,) ?? text(model.predictionType,)
		?? text(core?.predictionType,);
	const target = text(core?.target_variable,) ?? text(preprocessing?.target_variable,)
		?? text(preprocessing?.targetVariable,) ?? text(core?.targetVariable,)
		?? text(model.targetVariable,);
	const trainState = text(asRecord(model.trainInfo,)?.state,) ?? text(model.trainState,);
	const splitDesc = asRecord(model.splitDesc,);
	const trainRows = rowCount(splitDesc?.trainRows,);
	const testRows = rowCount(splitDesc?.testRows,);
	const heldOut = trainRows !== undefined && trainRows > 0 && testRows !== undefined && testRows > 0;
	const perf = asRecord(model.perf,);
	const globalMetrics = asRecord(perf?.globalMetrics,);
	const testSize = rowCount(globalMetrics?.testSize,);
	// A bare targetStd describes the held-out target only when the metric
	// sample matches the test split. Never use a training-wide target statistic.
	const testTargetStd = globalMetrics?.testTargetStd
		?? (testSize === testRows && testSize !== undefined ? globalMetrics?.targetStd : undefined);
	const constantTestTarget = testTargetStd === 0
		|| (Array.isArray(testTargetStd,) && testTargetStd.length === 1 && testTargetStd[0] === 0);
	const notes: string[] = [];

	if (trainState !== undefined && trainState !== "DONE" && trainState !== "SUCCESS") {
		notes.push(`Training state ${trainState}; AUC not reported.`,);
	}
	if (target !== undefined && asRecord(perFeature?.[target],)?.role === "INPUT") {
		notes.push("Target is an INPUT feature (leakage); AUC not reported.",);
	}
	if (predictionType !== "BINARY_CLASSIFICATION" && predictionType !== "MULTICLASS") {
		notes.push(
			predictionType === undefined
				? "Unknown prediction type; AUC not reported."
				: "AUC does not apply to this prediction type.",
		);
	}
	if (!heldOut) {
		notes.push("No evidence of a nonempty train/test split; AUC not reported.",);
	} else if (testSize === 0 || globalMetrics?.testWeight === 0) {
		notes.push("DSS reports no scored test rows or no test weight; AUC not reported.",);
	} else if (
		testRows === 1 || testSize === 1
		|| (predictionType === "BINARY_CLASSIFICATION" && constantTestTarget)
	) {
		notes.push("Test evidence shows only one class; AUC requires at least two classes.",);
	}

	let auc: number | undefined;
	let aucSource: MlCandidateSummary["aucSource"];
	if (notes.length === 0) {
		const tiAuc = validAuc(asRecord(perf?.tiMetrics,)?.auc,);
		auc = tiAuc ?? validAuc(perf?.auc,);
		aucSource = tiAuc !== undefined
			? "perf.tiMetrics.auc"
			: auc !== undefined
			? "perf.auc"
			: undefined;
		if (auc === undefined) {
			notes.push("DSS did not return a valid AUC.",);
		}
	}

	return {
		id,
		trainState,
		algorithm: text(asRecord(model.modeling,)?.algorithm,) ?? text(model.algorithm,),
		predictionType,
		target,
		features: perFeature ? featureRoles(perFeature,) : undefined,
		split: splitDesc ? { trainRows, testRows, heldOut, } : undefined,
		auc,
		aucSource,
		notes: notes.length > 0 ? notes : undefined,
	};
}

/** `items` through `fn` with at most `limit` calls in flight; results keep input order. */
async function mapBounded<T, R,>(
	items: readonly T[],
	limit: number,
	fn: (item: T,) => Promise<R>,
): Promise<R[]> {
	const results: R[] = [];
	let next = 0;
	const worker = async () => {
		while (next < items.length) {
			const index = next++;
			results[index] = await fn(items[index],);
		}
	};
	await Promise.all(Array.from({ length: Math.min(limit, items.length,), }, worker,),);
	return results;
}

/**
 * Read-only comparison of an ML task's trained models. Explicit `modelIds`
 * (at most {@link ML_EVALUATE_CANDIDATE_LIMIT}) are the only models read;
 * otherwise read up to the limit in DSS status order.
 */
export async function evaluateMlTask(
	client: DataikuClient,
	analysisId: string,
	mlTaskId: string,
	opts: { modelIds?: string[]; projectKey: string; },
): Promise<MlEvaluation> {
	const ids = opts.modelIds
		?? [...new Set(await client.mlTasks.listTrainedModels(analysisId, mlTaskId, opts.projectKey,),),];
	const selected = ids.length > ML_EVALUATE_CANDIDATE_LIMIT
		? ids.slice(0, ML_EVALUATE_CANDIDATE_LIMIT,)
		: ids;
	for (const id of selected) requirePathSegment(id, "modelId",);
	const candidates = await mapBounded(
		selected,
		DETAILS_CONCURRENCY,
		async (id,) =>
			summarizeCandidate(
				id,
				await client.mlTasks.trainedModelDetails(analysisId, mlTaskId, id, opts.projectKey,),
			),
	);
	const omitted = ids.length - selected.length;
	return {
		analysisId,
		mlTaskId,
		total: ids.length,
		candidates,
		omitted: omitted || undefined,
		hint: omitted > 0
			? `Showing the first ${selected.length} models in DSS order; pass --model-ids to compare others.`
			: undefined,
		optionalNext: selected.length === 0
			? undefined
			: [[
				"dss",
				"ml-task",
				"model-details",
				analysisId,
				mlTaskId,
				selected[0],
				"--project-key",
				opts.projectKey,
			],],
	};
}

function enabledAlgorithms(algorithms: Json | undefined,): MlSettingsSummary["algorithms"] {
	const enabled: string[] = [];
	let disabled = 0;
	for (const [key, value,] of Object.entries(algorithms ?? {},)) {
		const flag = asRecord(value,)?.enabled;
		if (flag === true) enabled.push(key,);
		else if (flag === false) disabled++;
	}
	return { enabled: enabled.sort(), disabled, };
}

function splitSummary(splitParams: Json | undefined,): Json | undefined {
	if (!splitParams) return undefined;
	const kfold = typeof splitParams.kfold === "boolean" ? splitParams.kfold : undefined;
	const ratio = finite(splitParams.ssdTrainingRatio,);
	const summary = {
		policy: text(splitParams.ttPolicy,) ?? text(splitParams.tt_policy,),
		mode: text(splitParams.ssdSplitMode,),
		trainRatio: kfold !== true && ratio !== undefined && ratio > 0 && ratio < 1 ? ratio : undefined,
		kfold,
		folds: kfold === true ? rowCount(splitParams.nFolds,) : undefined,
		seed: finite(splitParams.ssdSeed,) ?? finite(splitParams.ssdRandomSeed,),
		column: text(splitParams.ssdColumn,),
		testDataset: text(splitParams.efsdDatasetSmartName,),
	};
	return Object.values(summary,).some(value => value !== undefined,) ? summary : undefined;
}

/** The decisions an ML task's settings encode, compactly; `get-settings` stays the full object. */
export function summarizeMlTaskSettings(
	settings: MlTaskSettings,
	analysisId: string,
	mlTaskId: string,
	projectKey: string,
): MlSettingsSummary {
	const raw = asRecord(settings,) ?? {};
	const core = asRecord(raw.coreParams,);
	const preprocessing = asRecord(raw.preprocessing,);
	const snakeFeatures = asRecord(preprocessing?.per_feature,);
	const perFeature = snakeFeatures ?? asRecord(preprocessing?.perFeature,);
	const modeling = asRecord(raw.modeling,);
	const nestedAlgorithms = asRecord(modeling?.algorithms,);
	const rootAlgorithms = asRecord(raw.algorithms,);
	const algorithmPath = nestedAlgorithms
		? "modeling.algorithms"
		: rootAlgorithms
		? "algorithms"
		: "modeling";
	const featurePath = snakeFeatures || !perFeature
		? "preprocessing.per_feature"
		: "preprocessing.perFeature";
	return {
		analysisId,
		mlTaskId,
		taskType: text(raw.taskType,),
		predictionType: text(raw.predictionType,) ?? text(core?.prediction_type,),
		backendType: text(raw.backendType,),
		target: text(raw.targetVariable,) ?? text(core?.target_variable,)
			?? text(preprocessing?.target_variable,) ?? text(preprocessing?.targetVariable,),
		guessPolicy: text(raw.guessPolicy,),
		metric: text(asRecord(modeling?.metrics,)?.evaluationMetric,),
		features: perFeature ? featureRoles(perFeature,) : {},
		split: splitSummary(asRecord(raw.splitParams,),),
		algorithms: enabledAlgorithms(nestedAlgorithms ?? rootAlgorithms ?? modeling,),
		hint:
			`For edits, get-settings --output settings.json, change ${featurePath}.COLUMN.role (INPUT or REJECT), ${algorithmPath}.ALGORITHM.enabled, or splitParams in that file, then set-settings with --data-file settings.json.`,
		optionalNext: [[
			"dss",
			"ml-task",
			"get-settings",
			analysisId,
			mlTaskId,
			"--project-key",
			projectKey,
		],],
	};
}

function sessionOf(id: string,): string | undefined {
	return /^A-.+-(s\d+)-pp\d+-m\d+$/.exec(id,)?.[1];
}

/** Attach the evaluation call without changing the existing training result fields. */
export function withTrainEvaluation(
	result: MlTaskTrainResult,
	analysisId: string,
	mlTaskId: string,
	projectKey: string,
): MlTaskTrainResult {
	if (
		result.timedOut === true || result.success === false || !Array.isArray(result.trainedModelIds,)
	) {
		return result;
	}
	let ids = [
		...new Set(
			result.trainedModelIds.filter((id,): id is string =>
				typeof id === "string" && id.length > 0 && id === id.trim()
				&& id !== "." && id !== ".." && !id.includes(",",),
			),
		),
	];
	// The SDK returns IDs for the whole task. Select the completed session when
	// DSS returns structured full model IDs; older/opaque forms are kept as sent.
	if (/^s\d+$/.test(result.sessionId,)) {
		if (ids.some(id => sessionOf(id,) !== undefined,)) {
			ids = ids.filter(id => sessionOf(id,) === result.sessionId,);
		}
	}
	if (ids.length === 0) return result;
	const selected = ids.slice(0, ML_EVALUATE_CANDIDATE_LIMIT,);
	return {
		...result,
		next: [[
			"dss",
			"ml-task",
			"evaluate",
			analysisId,
			mlTaskId,
			"--model-ids",
			selected.join(",",),
			"--project-key",
			projectKey,
		],],
		...(ids.length > selected.length
			? {
				hint: `Evaluate includes ${selected.length} model IDs; ${
					ids.length - selected.length
				} more in trainedModelIds.`,
			}
			: {}),
	};
}
