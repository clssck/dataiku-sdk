import { ClientValidationError, unexpectedResponseError, } from "../errors.js";
import {
	computeNextPollDelayMs,
	isRequestDeadlineError,
	pollRequestOptions,
	validateWaitBudgetMs,
} from "../utils/polling.js";
import {
	BaseResource,
	requireArrayResponse,
	requireNonEmpty,
	requireObject,
	requirePathSegment,
} from "./base.js";
import { TrainedModel, } from "./trained-model.js";

const TRAIN_POLL_INTERVAL_MS = 5_000;
const TRAIN_DEFAULT_TIMEOUT_MS = 120_000;

export type MlTaskType = "PREDICTION" | "CLUSTERING";

/** ML task definition; time series forecasting is PREDICTION with predictionType TIMESERIES_FORECAST. */
export interface MlTaskCreateFields {
	taskType: MlTaskType;
	targetVariable?: string;
	predictionType?: string;
	/** Forecasting tasks: the parsed-date time column. */
	timeVariable?: string;
	/** Forecasting tasks: columns identifying each series of a multi-series dataset. */
	timeseriesIdentifiers?: string[];
	backendType?: string;
	guessPolicy?: string;
	projectKey?: string;
}

export interface MlTaskCreateOptions extends MlTaskCreateFields {
	analysisId: string;
}

export interface MlTaskCreateForDatasetOptions extends MlTaskCreateFields {
	inputDataset: string;
}

export interface MlTaskListItem extends Record<string, unknown> {
	analysisId?: string;
	mlTaskId?: string;
	analysisName?: string;
	mlTaskName?: string;
	taskType?: string;
	inputDataset?: string;
}

export interface MlTaskReguessOptions {
	predictionType?: string;
	targetVariable?: string;
	timeVariable?: string;
	timeseriesIdentifiers?: string[];
	/** Re-guess every setting after the core change, not just the impacted ones. */
	fullReguess?: boolean;
}

export interface MlTaskCreateResult extends Record<string, unknown> {
	analysisId?: string;
	mlTaskId?: string;
}

export interface MlTaskFullModelId extends Record<string, unknown> {
	id?: string;
	fullModelId?: {
		sessionId?: string;
		[key: string]: unknown;
	};
}

export interface MlTaskStatus extends Record<string, unknown> {
	guessing?: boolean;
	training?: boolean;
	fullModelIds?: MlTaskFullModelId[];
}

export interface MlTaskSettings extends Record<string, unknown> {
	taskType?: MlTaskType;
	predictionType?: string;
}

export interface MlTaskActionResult extends Record<string, unknown> {
	message?: string;
}

/** Options of {@link MlTasksResource.modelsSnippets}. */
export interface MlTaskModelsSnippetsOptions {
	/** Full model ids to summarize (from `listTrainedModels`); omit for every trained model. */
	modelIds?: string[];
	projectKey?: string;
}

/** Snippet of each requested trained model, keyed by full model id. */
export type MlTaskModelsSnippets = Record<string, Record<string, unknown>>;

export interface MlTaskTrainOptions {
	analysisId: string;
	mlTaskId: string;
	sessionName?: string;
	sessionDescription?: string;
	runQueue?: boolean;
	wait?: boolean;
	/**
	 * Deadline in milliseconds for the whole `wait` phase after DSS has
	 * accepted the training request. Validated before any request is sent:
	 * an invalid deadline must not start training work on the server.
	 * `timeoutMs: 0` disables waiting (single status check). Requires `wait`.
	 */
	timeoutMs?: number;
	/**
	 * Fixed poll interval in milliseconds for the training status loop.
	 * When omitted the loop backs off adaptively (doubles every 3 polls, capped).
	 * Requires `wait`.
	 */
	pollIntervalMs?: number;
	projectKey?: string;
}

export interface MlTaskTrainingSession extends Record<string, unknown> {
	sessionId: string;
}

export interface MlTaskTrainCompletedResult extends Record<string, unknown> {
	sessionId: string;
	trainedModelIds: string[];
}

/** Result returned when the training wait budget was exhausted. */
export interface MlTaskTrainTimedOutResult extends Record<string, unknown> {
	sessionId: string;
	trainedModelIds: string[];
	timedOut: true;
	success: false;
	state: "RUNNING";
	elapsedMs: number;
	pollCount: number;
}

export type MlTaskTrainResult =
	| MlTaskTrainingSession
	| MlTaskTrainCompletedResult
	| MlTaskTrainTimedOutResult;

export interface MlTrainedModelDetails extends Record<string, unknown> {
	id?: string;
	algorithm?: string;
	predictionType?: string;
}

export interface MlTaskDeployOptions {
	analysisId: string;
	mlTaskId: string;
	modelId: string;
	trainDatasetRef: string;
	testDatasetRef?: string;
	modelName: string;
	redoOptimization?: boolean;
	projectKey?: string;
}

export interface MlTaskDeployResult extends Record<string, unknown> {
	savedModelId?: string;
	trainRecipeName?: string;
}

function delay(ms: number,): Promise<void> {
	const { promise, resolve, } = Promise.withResolvers<void>();
	setTimeout(resolve, ms,);
	return promise;
}

function modelIdsFromStatus(status: MlTaskStatus,): string[] {
	if (!Array.isArray(status.fullModelIds,)) return [];
	const modelIds: string[] = [];
	for (const model of status.fullModelIds) {
		if (typeof model?.id === "string" && model.id.length > 0) modelIds.push(model.id,);
	}
	return modelIds;
}

/** Query of POST .../guess; repeated `timeseriesIdentifiers` as dataikuapi sends a list (pure; shared with `--plan`). */
export function mlTaskReguessQuery(opts: MlTaskReguessOptions,): URLSearchParams {
	const query = new URLSearchParams();
	if (opts.predictionType !== undefined) query.set("predictionType", opts.predictionType,);
	if (opts.targetVariable !== undefined) query.set("targetVariable", opts.targetVariable,);
	if (opts.timeVariable !== undefined) query.set("timeVariable", opts.timeVariable,);
	for (const id of opts.timeseriesIdentifiers ?? []) query.append("timeseriesIdentifiers", id,);
	if (opts.fullReguess !== undefined) query.set("fullReguess", String(opts.fullReguess,),);
	return query;
}

/**
 * Task-creation body shared by `create` (existing analysis) and
 * `createForDataset` (new analysis), with dataikuapi's defaults (pure; shared
 * with `--plan`).
 */
export function mlTaskCreateBody(opts: MlTaskCreateFields,): Record<string, unknown> {
	if (opts.taskType !== "PREDICTION" && opts.taskType !== "CLUSTERING") {
		throw new ClientValidationError(
			"taskType must be PREDICTION or CLUSTERING.",
			"invalid_enum",
		);
	}
	if (
		opts.taskType === "PREDICTION"
		&& (typeof opts.targetVariable !== "string" || opts.targetVariable.trim().length === 0)
	) {
		throw new ClientValidationError(
			"targetVariable is required for PREDICTION ML tasks.",
			"missing_required_arg",
		);
	}
	const forecast = opts.predictionType === "TIMESERIES_FORECAST";
	if (forecast && (typeof opts.timeVariable !== "string" || opts.timeVariable.trim().length === 0)) {
		throw new ClientValidationError(
			"timeVariable is required for TIMESERIES_FORECAST ML tasks.",
			"missing_required_arg",
		);
	}
	const backendType = opts.backendType ?? "PY_MEMORY";
	const guessPolicy = opts.guessPolicy
		?? (opts.taskType === "CLUSTERING" ? "KMEANS" : forecast ? "TIMESERIES_DEFAULT" : "DEFAULT");
	requireNonEmpty(backendType, "backendType",);
	requireNonEmpty(guessPolicy, "guessPolicy",);
	if (opts.targetVariable !== undefined) requireNonEmpty(opts.targetVariable, "targetVariable",);
	if (opts.predictionType !== undefined) requireNonEmpty(opts.predictionType, "predictionType",);
	return {
		taskType: opts.taskType,
		...(opts.targetVariable !== undefined ? { targetVariable: opts.targetVariable, } : {}),
		...(opts.predictionType !== undefined ? { predictionType: opts.predictionType, } : {}),
		...(opts.timeVariable !== undefined ? { timeVariable: opts.timeVariable, } : {}),
		...(opts.timeseriesIdentifiers !== undefined
			? { timeseriesIdentifiers: opts.timeseriesIdentifiers, }
			: {}),
		backendType,
		guessPolicy,
	};
}

/**
 * Validate a training request and build the POST .../train body (pure; shared
 * with the CLI's --dry-run and --plan). Every check runs before any request:
 * session fields, the wait options (`pollIntervalMs`/`timeoutMs` require
 * `wait`), and both task path segments, so invalid input never starts
 * training work on the server.
 */
export function mlTaskTrainBody(opts: MlTaskTrainOptions,): Record<string, unknown> {
	if (opts.sessionName !== undefined) requireNonEmpty(opts.sessionName, "sessionName",);
	if (opts.sessionDescription !== undefined) {
		requireNonEmpty(opts.sessionDescription, "sessionDescription",);
	}
	const explicitIntervalMs = opts.pollIntervalMs;
	if (explicitIntervalMs !== undefined && opts.wait !== true) {
		throw new ClientValidationError(
			"pollIntervalMs requires wait: true.",
			"validation_failed",
		);
	}
	if (
		explicitIntervalMs !== undefined
		&& (!Number.isFinite(explicitIntervalMs,) || explicitIntervalMs <= 0)
	) {
		throw new ClientValidationError(
			"pollIntervalMs must be a finite positive number.",
			"validation_failed",
		);
	}
	if (opts.timeoutMs !== undefined && opts.wait !== true) {
		throw new ClientValidationError("timeoutMs requires wait: true.", "validation_failed",);
	}
	validateWaitBudgetMs(opts.timeoutMs,);
	requirePathSegment(opts.analysisId, "analysisId",);
	requirePathSegment(opts.mlTaskId, "mlTaskId",);
	return {
		sessionName: opts.sessionName,
		sessionDescription: opts.sessionDescription,
		runQueue: opts.runQueue ?? false,
	};
}

export class MlTasksResource extends BaseResource {
	/** Create a prediction or clustering task in an existing visual analysis. */
	async create(opts: MlTaskCreateOptions,): Promise<MlTaskCreateResult> {
		const analysisId = encodeURIComponent(requireNonEmpty(opts.analysisId, "analysisId",),);
		return this.client.post<MlTaskCreateResult>(
			`/public/api/projects/${this.enc(opts.projectKey,)}/lab/${analysisId}/models/`,
			mlTaskCreateBody(opts,),
		);
	}

	/** Get the current guessing, training, and trained-model status of a task. */
	async status(analysisId: string, mlTaskId: string, projectKey?: string,): Promise<MlTaskStatus> {
		return this.client.get<MlTaskStatus>(
			`${this.taskPath(analysisId, mlTaskId, projectKey,)}/status`,
		);
	}

	/** Get the editable settings of an ML task. */
	async getSettings(
		analysisId: string,
		mlTaskId: string,
		projectKey?: string,
	): Promise<MlTaskSettings> {
		return this.client.get<MlTaskSettings>(
			`${this.taskPath(analysisId, mlTaskId, projectKey,)}/settings`,
		);
	}

	/** Save the full settings object of an ML task. */
	async saveSettings(
		analysisId: string,
		mlTaskId: string,
		settings: MlTaskSettings,
		projectKey?: string,
	): Promise<MlTaskActionResult | undefined> {
		if (settings === null || typeof settings !== "object" || Array.isArray(settings,)) {
			throw new ClientValidationError("settings must be an object.", "validation_failed",);
		}
		return this.client.post<MlTaskActionResult | undefined>(
			`${this.taskPath(analysisId, mlTaskId, projectKey,)}/settings`,
			settings,
		);
	}

	/**
	 * Start training, optionally waiting for the task to finish.
	 *
	 * `timeoutMs` is validated BEFORE the training POST: an invalid deadline
	 * never reaches the server, so bad input cannot start training work. Once
	 * DSS has accepted the training request, the deadline scopes only the
	 * wait phase — each status poll is issued with the remaining budget as a
	 * total request deadline, so a hung status request cannot outlast it.
	 *
	 * When the budget is exhausted the returned result keeps the documented
	 * success shape plus `timedOut: true` and `success: false` instead of
	 * throwing, so a caller can distinguish "still training" from "finished".
	 */
	async train(opts: MlTaskTrainOptions,): Promise<MlTaskTrainResult> {
		// Validation (session fields, wait options, task ids) happens before any
		// network request: malformed input must not start training work.
		const body = mlTaskTrainBody(opts,);
		const explicitIntervalMs = opts.pollIntervalMs;
		const taskPath = this.taskPath(opts.analysisId, opts.mlTaskId, opts.projectKey,);
		const session = await this.client.post<MlTaskTrainingSession>(`${taskPath}/train`, body,);
		if (opts.wait !== true) return session;

		const deadlineMs = opts.timeoutMs ?? TRAIN_DEFAULT_TIMEOUT_MS;
		const baseIntervalMs = Math.max(1, explicitIntervalMs ?? TRAIN_POLL_INTERVAL_MS,);
		const adaptiveEnabled = explicitIntervalMs === undefined;
		const startedAt = Date.now();
		let pollCount = 0;
		let lastStatus: MlTaskStatus | undefined;

		while (true) {
			const elapsedBeforeMs = Date.now() - startedAt;
			// The first observation always happens, even when the budget is
			// already spent. A later poll is never started after the deadline:
			// the loop reports the structured timeout from the last observed
			// status instead of issuing a request the budget cannot cover.
			if (lastStatus !== undefined && elapsedBeforeMs >= deadlineMs) {
				return {
					sessionId: session.sessionId,
					trainedModelIds: modelIdsFromStatus(lastStatus,),
					timedOut: true,
					success: false,
					state: "RUNNING",
					elapsedMs: elapsedBeforeMs,
					pollCount,
				};
			}
			pollCount += 1;
			// Requests issued while budget remains are bounded by the remaining
			// time; a spent budget still issues exactly one transport attempt
			// (no retries, client requestTimeoutMs cap) so the first observation
			// reaches the server instead of failing before any attempt.
			const remainingMs = deadlineMs - elapsedBeforeMs;
			let status: MlTaskStatus;
			try {
				status = await this.client.get<MlTaskStatus>(
					`${this.taskPath(opts.analysisId, opts.mlTaskId, opts.projectKey,)}/status`,
					pollRequestOptions(remainingMs,),
				);
			} catch (error) {
				// The poll budget ran out: report the structured timeout instead
				// of letting the transport deadline error escape the loop.
				if (!isRequestDeadlineError(error, startedAt + deadlineMs,)) throw error;
				return {
					sessionId: session.sessionId,
					trainedModelIds: [],
					timedOut: true,
					success: false,
					state: "RUNNING",
					elapsedMs: Date.now() - startedAt,
					pollCount,
				};
			}
			lastStatus = status;
			const elapsedMs = Date.now() - startedAt;

			if (status.training !== false) {
				// Deadline reached: the guard at the top of the loop reports the
				// timeout from this status without issuing another request.
				if (elapsedMs >= deadlineMs) continue;
				const nextDelayMs = computeNextPollDelayMs({
					pollCount,
					baseIntervalMs,
					adaptiveEnabled,
				},);
				await delay(Math.min(nextDelayMs, deadlineMs - elapsedMs,),);
				continue;
			}

			return {
				sessionId: session.sessionId,
				trainedModelIds: modelIdsFromStatus(status,),
			};
		}
	}

	/** List identifiers for every trained model currently present on the task. */
	async listTrainedModels(
		analysisId: string,
		mlTaskId: string,
		projectKey?: string,
	): Promise<string[]> {
		return modelIdsFromStatus(await this.status(analysisId, mlTaskId, projectKey,),);
	}

	/** Get full details for a trained model. */
	async trainedModelDetails(
		analysisId: string,
		mlTaskId: string,
		modelId: string,
		projectKey?: string,
	): Promise<MlTrainedModelDetails> {
		const id = encodeURIComponent(requireNonEmpty(modelId, "modelId",),);
		return this.client.get<MlTrainedModelDetails>(
			`${this.taskPath(analysisId, mlTaskId, projectKey,)}/models/${id}/details`,
		);
	}

	/**
	 * Quick summaries (snippets) of trained models, keyed by full model id.
	 *
	 * DSS reads the optional id filter from a JSON body on a GET
	 * (`GET .../models-snippets` with `{"modelsIds": [...]}`), which `fetch`
	 * cannot send, so this goes through {@link DataikuClient.getWithBody}: one
	 * attempt, no redirect following. Without `modelIds` every trained model
	 * of the task is returned.
	 */
	async modelsSnippets(
		analysisId: string,
		mlTaskId: string,
		opts: MlTaskModelsSnippetsOptions = {},
	): Promise<MlTaskModelsSnippets> {
		const body: { modelsIds?: string[]; } = {};
		if (opts.modelIds !== undefined) {
			if (!Array.isArray(opts.modelIds,) || opts.modelIds.length === 0) {
				throw new ClientValidationError(
					"modelIds must be a non-empty array of model ids; omit it to get every model.",
					"validation_failed",
				);
			}
			body.modelsIds = opts.modelIds.map((id, index,) => requireNonEmpty(id, `modelIds[${index}]`,),);
		}
		const raw = await this.client.getWithBody(
			`${this.taskPath(analysisId, mlTaskId, opts.projectKey,)}/models-snippets`,
			body,
		);
		if (raw === null || typeof raw !== "object" || Array.isArray(raw,)) {
			throw unexpectedResponseError("mlTasks.modelsSnippets: DSS did not return an object.",);
		}
		return raw as MlTaskModelsSnippets;
	}

	/** Deploy a trained model to the Flow as a saved model and training recipe. */
	async deployToFlow(opts: MlTaskDeployOptions,): Promise<MlTaskDeployResult> {
		const modelId = encodeURIComponent(requireNonEmpty(opts.modelId, "modelId",),);
		const trainDatasetRef = requireNonEmpty(opts.trainDatasetRef, "trainDatasetRef",);
		const modelName = requireNonEmpty(opts.modelName, "modelName",);
		if (opts.testDatasetRef !== undefined) {
			requireNonEmpty(opts.testDatasetRef, "testDatasetRef",);
		}
		return this.client.post<MlTaskDeployResult>(
			`${
				this.taskPath(opts.analysisId, opts.mlTaskId, opts.projectKey,)
			}/models/${modelId}/actions/deployToFlow`,
			{
				trainDatasetRef,
				testDatasetRef: opts.testDatasetRef,
				modelName,
				redoOptimization: opts.redoOptimization ?? true,
			},
		);
	}

	/** Delete an ML task and its trained models. */
	async delete(analysisId: string, mlTaskId: string, projectKey?: string,): Promise<void> {
		await this.client.del(`${this.taskPath(analysisId, mlTaskId, projectKey,)}/`,);
	}

	/** Every ML task of the project, with its visual analysis (GET /models/lab/). */
	async list(projectKey?: string,): Promise<MlTaskListItem[]> {
		const res = await this.client.get<{ mlTasks?: MlTaskListItem[]; }>(
			`/public/api/projects/${this.enc(projectKey,)}/models/lab/`,
		);
		return requireArrayResponse<MlTaskListItem>(res.mlTasks, "mlTasks.list",);
	}

	/**
	 * Create a new visual analysis on `inputDataset` with one ML task
	 * (POST /models/lab/). Returns `{analysisId, mlTaskId}`; DSS guesses the
	 * settings asynchronously (watch `status().guessing`).
	 */
	async createForDataset(opts: MlTaskCreateForDatasetOptions,): Promise<MlTaskCreateResult> {
		return this.client.post<MlTaskCreateResult>(
			`/public/api/projects/${this.enc(opts.projectKey,)}/models/lab/`,
			{
				inputDataset: requireNonEmpty(opts.inputDataset, "inputDataset",),
				...mlTaskCreateBody(opts,),
			},
		);
	}

	/**
	 * Re-guess the task settings: all of them, or (prediction tasks) after
	 * setting a new prediction type, target, time variable, or series
	 * identifiers — only the impacted settings unless `fullReguess`.
	 */
	async reguess(
		analysisId: string,
		mlTaskId: string,
		opts: MlTaskReguessOptions = {},
		projectKey?: string,
	): Promise<void> {
		const query = mlTaskReguessQuery(opts,);
		await this.client.post(
			`${this.taskPath(analysisId, mlTaskId, projectKey,)}/guess${query.size > 0 ? `?${query}` : ""}`,
		);
	}

	/**
	 * Time series forecasting tasks: change the forecasting parameters
	 * (`forecastHorizon`, `validationHorizons`, `timestepParams`,
	 * `updateAlgorithmSettings`) and re-guess the impacted algorithm settings.
	 */
	async reguessForecasting(
		analysisId: string,
		mlTaskId: string,
		params: Record<string, unknown>,
		projectKey?: string,
	): Promise<void> {
		await this.client.post(
			`${this.taskPath(analysisId, mlTaskId, projectKey,)}/reguess-with-forecasting-params`,
			requireObject(params, "params",),
		);
	}

	/**
	 * One trained lab model as a {@link TrainedModel}: diagnostics
	 * (subpopulation analyses, partial dependencies, timeseries residuals and
	 * per-series results), documentation, scoring exports, user metadata.
	 */
	model(analysisId: string, mlTaskId: string, modelId: string, projectKey?: string,): TrainedModel {
		const id = encodeURIComponent(requireNonEmpty(modelId, "modelId",),);
		return new TrainedModel(
			this.client,
			`${this.taskPath(analysisId, mlTaskId, projectKey,)}/models/${id}`,
		);
	}

	/** GET a generated lab model documentation (docx) by the `exportId` of its finished future. */
	async downloadModelDocumentation(exportId: string, projectKey?: string,): Promise<Response> {
		return this.client.stream(
			`/public/api/projects/${this.enc(projectKey,)}/models/lab/documentations/${
				encodeURIComponent(requireNonEmpty(exportId, "exportId",),)
			}`,
		);
	}

	private taskPath(analysisId: string, mlTaskId: string, projectKey?: string,): string {
		const analysis = encodeURIComponent(requirePathSegment(analysisId, "analysisId",),);
		const task = encodeURIComponent(requirePathSegment(mlTaskId, "mlTaskId",),);
		const project = encodeURIComponent(
			requirePathSegment(this.resolveProjectKey(projectKey,), "projectKey",),
		);
		return `/public/api/projects/${project}/models/lab/${analysis}/${task}`;
	}
}
