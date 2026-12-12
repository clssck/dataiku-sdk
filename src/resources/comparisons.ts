import { ClientValidationError, unexpectedResponseError, } from "../errors.js";
import { isRecord, } from "../utils/records.js";
import {
	BaseResource,
	requireArrayResponse,
	requireNonEmpty,
	requireObject,
	requirePathSegment,
} from "./base.js";

/**
 * Model and evaluation comparisons (DSS 15 REST "Model Comparisons" and
 * "Evaluation Comparisons"). The REST page renders both Update routes as the
 * bare collection (`PUT …/modelcomparisons/`); the official Python client
 * (`DSSModelComparisonSettings.save` / `DSSEvaluationComparisonSettings.save`)
 * PUTs to the item route `…/{comparisonId}`, which this SDK follows.
 */

/** One compared item: a full saved-model version, lab model, or evaluation id. */
export interface ComparedModelRef extends Record<string, unknown> {
	refId: string;
}

export interface ComparisonDefinition extends Record<string, unknown> {
	projectKey?: string;
	id?: string;
	displayName?: string;
	comparedModels?: ComparedModelRef[];
}

export interface ModelComparison extends ComparisonDefinition {
	predictionType?: string;
}

export interface EvaluationComparison extends ComparisonDefinition {
	modelTaskType?: string;
}

/** DSS create response: the generated id plus a confirmation message. */
export interface ComparisonCreateResult extends Record<string, unknown> {
	id: string;
	msg?: string;
}

/** DSS update confirmation. */
export interface ComparisonMessage extends Record<string, unknown> {
	msg?: string;
}

interface ComparisonCreateCommon {
	displayName: string;
	/** Full ids to compare (e.g. `S-PROJECT-SMID-VERSION`); each becomes `{ refId }`. */
	comparedModels?: string[];
	projectKey?: string;
}

export interface ModelComparisonCreateOptions extends ComparisonCreateCommon {
	/** BINARY_CLASSIFICATION, REGRESSION, MULTICLASS, TIMESERIES_FORECAST, CAUSAL_BINARY_CLASSIFICATION, CAUSAL_REGRESSION. */
	predictionType: string;
}

export interface EvaluationComparisonCreateOptions extends ComparisonCreateCommon {
	/** BINARY_CLASSIFICATION, REGRESSION, MULTICLASS, TIMESERIES_FORECAST, CAUSAL_BINARY_CLASSIFICATION, CAUSAL_REGRESSION, LLM, AGENT. */
	modelTaskType: string;
}

/** `{ refId }` entries from full ids; rejects empty ids instead of sending them. */
export function comparedModelRefs(ids: string[],): ComparedModelRef[] {
	if (!Array.isArray(ids,)) {
		throw new ClientValidationError("comparedModels must be an array of ids.", "validation_failed",);
	}
	return ids.map((id, index,) => ({ refId: requireNonEmpty(id, `comparedModels[${index}]`,), }),);
}

/** The POST body shared by both comparison kinds; `typeFields` carries the kind's type field(s). */
function comparisonCreateBody(
	opts: ComparisonCreateCommon,
	projectKey: string,
	typeFields: Record<string, string>,
): Record<string, unknown> {
	return {
		projectKey,
		displayName: requireNonEmpty(opts.displayName, "displayName",),
		...typeFields,
		...(opts.comparedModels !== undefined
			? { comparedModels: comparedModelRefs(opts.comparedModels,), }
			: {}),
	};
}

/** Exact POST body `ModelComparisonsResource.create` sends. */
export function modelComparisonCreateBody(
	opts: ModelComparisonCreateOptions,
	projectKey: string,
): Record<string, unknown> {
	return comparisonCreateBody(opts, projectKey, {
		predictionType: requireNonEmpty(opts.predictionType, "predictionType",),
	},);
}

/**
 * Exact POST body `EvaluationComparisonsResource.create` sends. The type is
 * sent as both `modelTaskType` (REST page body) and `predictionType` (what the
 * official Python client's `create_evaluation_comparison` sends).
 */
export function evaluationComparisonCreateBody(
	opts: EvaluationComparisonCreateOptions,
	projectKey: string,
): Record<string, unknown> {
	const modelTaskType = requireNonEmpty(opts.modelTaskType, "modelTaskType",);
	return comparisonCreateBody(opts, projectKey, { modelTaskType, predictionType: modelTaskType, },);
}

/**
 * The PUT body for a comparison: the caller's full definition pinned to the
 * route's comparison id and project. A body naming another id or project is
 * rejected rather than silently retargeted.
 */
export function comparisonUpdateBody(
	comparisonId: string,
	projectKey: string,
	definition: unknown,
): Record<string, unknown> {
	const body = requireObject(definition, "definition",);
	if (body.id !== undefined && body.id !== comparisonId) {
		throw new ClientValidationError(
			`definition.id ${JSON.stringify(body.id,)} does not match comparison id ${
				JSON.stringify(comparisonId,)
			}.`,
			"validation_failed",
		);
	}
	if (body.projectKey !== undefined && body.projectKey !== projectKey) {
		throw new ClientValidationError(
			`definition.projectKey ${JSON.stringify(body.projectKey,)} does not match project ${
				JSON.stringify(projectKey,)
			}.`,
			"validation_failed",
		);
	}
	return { ...body, projectKey, id: comparisonId, };
}

abstract class ComparisonsResourceBase<T extends ComparisonDefinition,> extends BaseResource {
	/** URL segment under the project: `modelcomparisons` or `evaluationcomparisons`. */
	protected abstract readonly segment: string;
	protected abstract readonly idName: string;

	/** Get a comparison definition. */
	async get(comparisonId: string, projectKey?: string,): Promise<T> {
		return this.client.get<T>(this.itemPath(comparisonId, projectKey,),);
	}

	/**
	 * Replace a comparison definition (read it with `get`, edit, send it back).
	 * The body is pinned to `comparisonId` and the project.
	 */
	async update(
		comparisonId: string,
		definition: T,
		projectKey?: string,
	): Promise<ComparisonMessage> {
		const pk = this.resolveProjectKey(projectKey,);
		const text = await this.client.putText(
			this.itemPath(comparisonId, pk,),
			comparisonUpdateBody(comparisonId, pk, definition,),
		);
		// DSS 15.3 calls both model and evaluation updates "model comparison".
		// Only the exact receipt for this project and item counts as success.
		const expected = `Updated model comparison ${pk}.${comparisonId}`;
		if (text.trim() === expected) return { msg: expected, };
		let receipt: unknown;
		try {
			receipt = JSON.parse(text,);
		} catch {
			throw unexpectedResponseError("Unexpected comparison update acknowledgement.",);
		}
		if (!isRecord(receipt,) || (receipt.msg !== undefined && typeof receipt.msg !== "string")) {
			throw unexpectedResponseError("Invalid comparison update receipt.",);
		}
		return receipt;
	}

	/** Delete a comparison. Compared models and evaluations are not deleted. */
	async delete(comparisonId: string, projectKey?: string,): Promise<void> {
		await this.client.del(this.itemPath(comparisonId, projectKey,),);
	}

	protected collectionPath(projectKey?: string,): string {
		const project = encodeURIComponent(
			requirePathSegment(this.resolveProjectKey(projectKey,), "projectKey",),
		);
		return `/public/api/projects/${project}/${this.segment}/`;
	}

	protected itemPath(comparisonId: string, projectKey?: string,): string {
		const id = encodeURIComponent(requirePathSegment(comparisonId, this.idName,),);
		return `${this.collectionPath(projectKey,)}${id}`;
	}
}

export class ModelComparisonsResource extends ComparisonsResourceBase<ModelComparison> {
	protected readonly segment = "modelcomparisons";
	protected readonly idName = "modelComparisonId";

	/** List model comparisons in a project. */
	async list(projectKey?: string,): Promise<ModelComparison[]> {
		return requireArrayResponse<ModelComparison>(
			await this.client.get(this.collectionPath(projectKey,),),
			"model comparison list",
		);
	}

	/** Create a model comparison; DSS returns the generated id. */
	async create(opts: ModelComparisonCreateOptions,): Promise<ComparisonCreateResult> {
		const projectKey = this.resolveProjectKey(opts.projectKey,);
		return this.client.post<ComparisonCreateResult>(
			this.collectionPath(projectKey,),
			modelComparisonCreateBody(opts, projectKey,),
		);
	}
}

export class EvaluationComparisonsResource extends ComparisonsResourceBase<EvaluationComparison> {
	protected readonly segment = "evaluationcomparisons";
	protected readonly idName = "evaluationComparisonId";

	/**
	 * List evaluation comparisons in a project. `modelTaskTypes` filters by
	 * type; without it DSS returns every type except AGENT.
	 */
	async list(projectKey?: string, modelTaskTypes?: string[],): Promise<EvaluationComparison[]> {
		return requireArrayResponse<EvaluationComparison>(
			await this.client.get(
				`${this.collectionPath(projectKey,)}${evaluationComparisonListQuery(modelTaskTypes,)}`,
			),
			"evaluation comparison list",
		);
	}

	/** Create an evaluation comparison; DSS returns the generated id. */
	async create(opts: EvaluationComparisonCreateOptions,): Promise<ComparisonCreateResult> {
		const projectKey = this.resolveProjectKey(opts.projectKey,);
		return this.client.post<ComparisonCreateResult>(
			this.collectionPath(projectKey,),
			evaluationComparisonCreateBody(opts, projectKey,),
		);
	}
}

/** `?modelTaskTypes=A&modelTaskTypes=B`, or empty when no filter is supplied. */
export function evaluationComparisonListQuery(modelTaskTypes?: string[],): string {
	if (modelTaskTypes === undefined) return "";
	if (!Array.isArray(modelTaskTypes,) || modelTaskTypes.length === 0) {
		throw new ClientValidationError(
			"modelTaskTypes must be a non-empty array when supplied.",
			"validation_failed",
		);
	}
	const query = new URLSearchParams();
	modelTaskTypes.forEach((type, index,) =>
		query.append("modelTaskTypes", requireNonEmpty(type, `modelTaskTypes[${index}]`,),),
	);
	return `?${query.toString()}`;
}
