import { basename, } from "node:path";
import type { UploadFormPart, } from "../client.js";
import { ClientValidationError, } from "../errors.js";
import { savedModelIncarnationHash, } from "../utils/saved-model-incarnation.js";
import {
	BaseResource,
	requireArrayResponse,
	requireNonEmpty,
	requireNonEmptyArray,
	requireObject,
	requirePathSegment,
} from "./base.js";
import { type ScoringJarOptions, TrainedModel, } from "./trained-model.js";

export interface SavedModelListItem extends Record<string, unknown> {
	id?: string;
	name?: string;
	projectKey?: string;
	activeVersion?: string;
	/** Number of versions, counted from the versions list when DSS reports 0. */
	versionsCount?: number;
}

export interface SavedModel extends Record<string, unknown> {
	id?: string;
	name?: string;
	projectKey?: string;
	activeVersion?: string;
	creationTag?: Record<string, unknown>;
}

/** Identity-bound create result used only for delayed cleanup recording. */
export interface SavedModelCleanupReceipt extends SavedModel {
	id: string;
	name: string;
	projectKey: string;
	savedModelIncarnationHash: string;
}

export interface SavedModelVersionListItem extends Record<string, unknown> {
	id?: string;
	active?: boolean;
	createdOn?: number;
}

export interface SavedModelVersionDetails extends Record<string, unknown> {
	id?: string;
	algorithm?: string;
	predictionType?: string;
}
export interface SavedModelActionResult extends Record<string, unknown> {
	message?: string;
}

/**
 * Body of POST /projects/{pkey}/savedmodels/ (official Python client
 * `create_mlflow_model` / `create_external_model`; the REST reference's
 * `/savedmodels/create-external` path returns 405 on DSS 15.0.1).
 * `savedModelType` is only "MLFLOW_PYFUNC" or "PROXY_MODEL"; `proxyModelConfiguration`
 * carries the protocol settings for PROXY_MODEL creation (sagemaker, azure-ml,
 * vertex-ai, databricks — per the official Python client `create_external_model`).
 */
export interface SavedModelCreateRequest extends Record<string, unknown> {
	savedModelType: "MLFLOW_PYFUNC" | "PROXY_MODEL";
	name: string;
	predictionType?: "BINARY_CLASSIFICATION" | "MULTICLASS" | "REGRESSION" | null;
	/** PROXY_MODEL only: e.g. { protocol: "sagemaker", region: "eu-west-1" }. */
	proxyModelConfiguration?: Record<string, unknown>;
}

/** Full saved-model settings document as returned by GET, sent back by PUT. */
export type SavedModelSettings = Record<string, unknown>;

/** Body of POST .../actions/delete-versions (official Python client, see docs note below). */
export interface SavedModelDeleteVersionsRequest extends Record<string, unknown> {
	versions: string[];
	removeIntermediate: boolean;
}

/** Query options for MLflow version import (POST .../versions/{versionId}). */
export interface SavedModelVersionImportOptions extends Record<string, unknown> {
	codeEnvName?: string;
	containerExecConfigName?: string;
	setActive?: boolean;
	binaryClassificationThreshold?: number;
}

/** Body of POST .../external-ml/actions/evaluate. */
export interface ExternalModelVersionEvaluateRequest extends Record<string, unknown> {
	datasetRef: string;
	containerExecConfigName?: string;
	samplingParam?: Record<string, unknown> | null;
}

/** Query flags for .../external-ml/actions/evaluate. */
export interface ExternalModelVersionEvaluateOptions extends Record<string, unknown> {
	useOptimalThreshold?: boolean;
	skipExpensiveReports?: boolean;
}

/** Saved models whose versions are counted in parallel by {@link SavedModelsResource.list}. */
const VERSION_COUNT_CONCURRENCY = 4;

/**
 * The project saved-model list (GET /savedmodels/) answers `versionsCount: 0`,
 * `createdOn: 0` and `lastModifiedOn: 0` for models that have versions and
 * timestamps (seen on DSS 15). Placeholder timestamps are dropped; the
 * creation and modification times are in `get`'s creationTag and versionTag.
 */
function withoutPlaceholderTimestamps(item: SavedModelListItem,): SavedModelListItem {
	const listed = { ...item, };
	if (listed.createdOn === 0) delete listed.createdOn;
	if (listed.lastModifiedOn === 0) delete listed.lastModifiedOn;
	return listed;
}

function boolQuery(value: boolean | undefined,): string {
	return value === undefined ? "true" : String(value,);
}

function numberQuery(value: number | undefined, fallback: number,): string {
	return String(value ?? fallback,);
}

function cleanupReceiptError(
	message: string,
	details: Record<string, unknown>,
	cause?: unknown,
): ClientValidationError {
	return new ClientValidationError(
		message,
		"ambiguous_outcome",
		"The create may have succeeded, but its identity was not proven. Do not retry or delete the reported model; inspect the requested project manually.",
		{ mutationMayHaveSucceeded: true, cleanupRecorded: false, ...details, },
		cause === undefined ? undefined : { cause, },
	);
}

export class SavedModelsResource extends BaseResource {
	/**
	 * List saved models in a project. DSS's list reports `versionsCount: 0`
	 * even for trained models, so a zero count is replaced by the length of
	 * the model's versions list; placeholder `createdOn`/`lastModifiedOn` zeros
	 * are omitted (see `get`'s creationTag and versionTag).
	 */
	async list(projectKey?: string,): Promise<SavedModelListItem[]> {
		const listed = requireArrayResponse<SavedModelListItem>(
			await this.client.get(`/public/api/projects/${this.enc(projectKey,)}/savedmodels/`,),
			"saved model list",
		).map(withoutPlaceholderTimestamps,);
		for (let offset = 0; offset < listed.length; offset += VERSION_COUNT_CONCURRENCY) {
			await Promise.all(
				listed.slice(offset, offset + VERSION_COUNT_CONCURRENCY,).map(async (item,) => {
					if (item.versionsCount !== 0 || typeof item.id !== "string") return;
					const versions = await this.listVersions(
						item.id,
						typeof item.projectKey === "string" ? item.projectKey : projectKey,
					);
					item.versionsCount = requireArrayResponse(versions, "saved model versions",).length;
				},),
			);
		}
		return listed;
	}

	/**
	 * Create a saved model for storing and managing MLflow or external
	 * (proxy) models. POST /projects/{pkey}/savedmodels/ (the official Python
	 * client's collection-root creation endpoint; `/create-external` 405s).
	 */
	async createExternal(
		request: SavedModelCreateRequest,
		projectKey?: string,
	): Promise<SavedModel> {
		const body = requireObject(request, "request",);
		if (typeof body.name !== "string" || body.name.trim().length === 0) {
			throw new ClientValidationError(
				"request.name must be a non-empty string.",
				"validation_failed",
			);
		}
		if (body.savedModelType !== "MLFLOW_PYFUNC" && body.savedModelType !== "PROXY_MODEL") {
			throw new ClientValidationError(
				'request.savedModelType must be "MLFLOW_PYFUNC" or "PROXY_MODEL".',
				"validation_failed",
			);
		}
		return this.client.post<SavedModel>(
			`/public/api/projects/${this.enc(projectKey,)}/savedmodels/`,
			body,
		);
	}

	/**
	 * Create a saved model and prove the cleanup target from collection deltas
	 * and immutable metadata. This conservative path is reserved for callers
	 * that persist a delayed delete; ordinary creates keep the single-POST API.
	 */
	async createExternalForCleanup(
		request: SavedModelCreateRequest,
		projectKey?: string,
	): Promise<SavedModelCleanupReceipt> {
		const body = requireObject(request, "request",) as SavedModelCreateRequest;
		if (typeof body.name !== "string" || body.name.trim().length === 0) {
			throw new ClientValidationError(
				"request.name must be a non-empty string.",
				"validation_failed",
			);
		}
		if (body.savedModelType !== "MLFLOW_PYFUNC" && body.savedModelType !== "PROXY_MODEL") {
			throw new ClientValidationError(
				'request.savedModelType must be "MLFLOW_PYFUNC" or "PROXY_MODEL".',
				"validation_failed",
			);
		}
		const requestedProject = this.resolveProjectKey(projectKey,);
		const collectionPath = `/public/api/projects/${encodeURIComponent(requestedProject,)}/savedmodels/`;
		const snapshot = async (): Promise<Map<string, Record<string, unknown>>> => {
			const listed = requireArrayResponse<unknown>(
				await this.client.get<unknown>(collectionPath,),
				"saved model cleanup snapshot",
			);
			const models = new Map<string, Record<string, unknown>>();
			for (const [index, item,] of listed.entries()) {
				const model = requireObject(item, `saved model cleanup snapshot item ${index + 1}`,);
				const id = requirePathSegment(model["id"], `saved model cleanup snapshot item ${index + 1} id`,);
				if (models.has(id,)) {
					throw new ClientValidationError(
						`Saved model cleanup snapshot returned duplicate id ${id}.`,
						"validation_failed",
					);
				}
				const listedProject = model["projectKey"];
				if (listedProject !== undefined && listedProject !== requestedProject) {
					throw new ClientValidationError(
						"Saved model cleanup snapshot returned an object from a different project.",
						"validation_failed",
					);
				}
				models.set(id, model,);
			}
			return models;
		};

		// The before-snapshot must complete before the POST: after mutation, every
		// missing or contradictory proof is an ambiguous outcome, never a receipt.
		const before = await snapshot();
		const created = await this.client.post<SavedModel>(collectionPath, body,);
		try {
			const receipt = requireObject(created, "saved model create response",);
			const id = requirePathSegment(receipt["id"], "saved model create response id",);
			const returnedProject = receipt["projectKey"];
			if (returnedProject !== undefined && returnedProject !== requestedProject) {
				throw new ClientValidationError(
					"Saved model create response named a different project.",
					"validation_failed",
				);
			}
			const returnedName = receipt["name"];
			if (returnedName !== undefined && returnedName !== body.name) {
				throw new ClientValidationError(
					"Saved model create response named a different model.",
					"validation_failed",
				);
			}
			if (before.has(id,)) {
				throw new ClientValidationError(
					"Saved model create response selected an id that existed before the create.",
					"validation_failed",
				);
			}

			const after = await snapshot();
			const newIds = [...after.keys()].filter((candidate,) => !before.has(candidate,));
			if (newIds.length !== 1 || newIds[0] !== id) {
				throw new ClientValidationError(
					"Saved model create response did not identify the single newly listed model.",
					"validation_failed",
				);
			}
			const current = await this.get(id, requestedProject,);
			if (current.name !== body.name) {
				throw new ClientValidationError(
					"Newly listed saved model does not have the requested name.",
					"validation_failed",
				);
			}
			if (
				current.savedModelType !== undefined
				&& current.savedModelType !== body.savedModelType
			) {
				throw new ClientValidationError(
					"Newly listed saved model does not have the requested type.",
					"validation_failed",
				);
			}
			const incarnation = savedModelIncarnationHash(requestedProject, id, current,);
			if (incarnation === undefined) {
				throw new ClientValidationError(
					"Newly listed saved model has no immutable creationTag identity.",
					"validation_failed",
				);
			}
			return {
				...created,
				id,
				name: body.name,
				projectKey: requestedProject,
				savedModelIncarnationHash: incarnation,
			};
		} catch (error) {
			if (error instanceof ClientValidationError && error.code === "ambiguous_outcome") {
				throw error;
			}
			throw cleanupReceiptError(
				"Saved model was created, but DSS did not provide a cleanup-safe identity.",
				{ projectKey: requestedProject, name: body.name, },
				error,
			);
		}
	}

	/**
	 * Get saved-model settings and metadata.
	 * GET /projects/{pkey}/savedmodels/{savedModelId}
	 */
	async get(savedModelId: string, projectKey?: string,): Promise<SavedModel> {
		return this.client.get<SavedModel>(this.savedModelPath(savedModelId, projectKey,),);
	}

	/**
	 * Save the full settings document of a saved model. The body must be the
	 * complete settings document as returned by {@link get} (GET-then-PUT
	 * workflow), per the official Python client's DSSSavedModelSettings.save().
	 */
	async updateSettings(
		savedModelId: string,
		settings: SavedModelSettings,
		projectKey?: string,
	): Promise<void> {
		requireObject(settings, "settings",);
		await this.client.putVoid(this.savedModelPath(savedModelId, projectKey,), settings,);
	}

	/** List all versions of a saved model. */
	async listVersions(
		savedModelId: string,
		projectKey?: string,
	): Promise<SavedModelVersionListItem[]> {
		return this.client.get<SavedModelVersionListItem[]>(
			`${this.savedModelPath(savedModelId, projectKey,)}/versions`,
		);
	}

	/** Get full details for one saved-model version. */
	async versionDetails(
		savedModelId: string,
		versionId: string,
		projectKey?: string,
	): Promise<SavedModelVersionDetails> {
		const version = encodeURIComponent(requireNonEmpty(versionId, "versionId",),);
		return this.client.get<SavedModelVersionDetails>(
			`${this.savedModelPath(savedModelId, projectKey,)}/versions/${version}/details`,
		);
	}

	/** Get the short snippet (summary) for one saved-model version. */
	async versionSnippet(
		savedModelId: string,
		versionId: string,
		projectKey?: string,
	): Promise<Record<string, unknown>> {
		const version = encodeURIComponent(requireNonEmpty(versionId, "versionId",),);
		return this.client.get<Record<string, unknown>>(
			`${this.savedModelPath(savedModelId, projectKey,)}/versions/${version}/snippet`,
		);
	}

	/** Make one saved-model version active. */
	async setActiveVersion(
		savedModelId: string,
		versionId: string,
		projectKey?: string,
	): Promise<SavedModelActionResult | undefined> {
		const version = encodeURIComponent(requireNonEmpty(versionId, "versionId",),);
		return this.client.post<SavedModelActionResult | undefined>(
			`${this.savedModelPath(savedModelId, projectKey,)}/versions/${version}/actions/setActive`,
			{},
		);
	}

	/**
	 * Delete one or more versions of a saved model.
	 *
	 * Transport note: the DSS 15 REST reference documents this action as GET
	 * `/projects/{pkey}/savedmodels/{savedModelId}/delete-versions{?versions}{?removeIntermediate}`,
	 * but the official Python client (dataikuapi/dss/savedmodel.py,
	 * DSSSavedModel.delete_versions, verified against dataiku-api-client-python
	 * master) performs `POST .../actions/delete-versions` with a JSON body
	 * `{versions, removeIntermediate}`. The REST doc is erroneous; this SDK
	 * follows the official client. The request is destructive and must never be
	 * retried automatically: retryMaxAttempts is pinned to 1 regardless of the
	 * client-level retry configuration.
	 */
	async deleteVersions(
		versions: string[],
		options?: { removeIntermediate?: boolean; },
		savedModelId?: string,
		projectKey?: string,
	): Promise<void> {
		const id = requireNonEmpty(savedModelId ?? "", "savedModelId",);
		const versionList = requireNonEmptyArray(versions, "versions",);
		for (const version of versionList) requireNonEmpty(version, "versions[]",);
		const body: SavedModelDeleteVersionsRequest = {
			versions: versionList,
			removeIntermediate: options?.removeIntermediate ?? true,
		};
		await this.client.post<SavedModelActionResult | undefined>(
			`${this.savedModelPath(id, projectKey,)}/actions/delete-versions`,
			body,
			// Mutating action: a retried attempt could double-delete after a lost
			// response. One attempt only, explicitly overriding any future default.
			{ retryMaxAttempts: 1, },
		);
	}

	/**
	 * Import a new MLflow version from a local MLflow model archive
	 * (zip) uploaded as multipart/form-data.
	 * POST /projects/{pkey}/savedmodels/{savedModelId}/versions/{versionId}
	 * with query codeEnvName, containerExecConfigName, setActive,
	 * binaryClassificationThreshold.
	 */
	async importMlflowVersion(
		archivePath: string,
		versionId: string,
		options?: SavedModelVersionImportOptions,
		savedModelId?: string,
		projectKey?: string,
	): Promise<Record<string, unknown> | undefined> {
		const id = requireNonEmpty(savedModelId ?? "", "savedModelId",);
		const version = encodeURIComponent(requireNonEmpty(versionId, "versionId",),);
		const archive = requireNonEmpty(archivePath, "archivePath",);
		const exists = await Bun.file(archive,).exists();
		if (!exists) {
			throw new ClientValidationError(
				`MLflow archive file not found: ${archive}.`,
				"validation_failed",
			);
		}
		const query = this.mlflowImportQuery(options,);
		const parts: UploadFormPart[] = [
			{ name: "file", blob: Bun.file(archive,), fileName: basename(archive,), },
		];
		return this.client.uploadForm<Record<string, unknown>>(
			`${this.savedModelPath(id, projectKey,)}/versions/${version}`,
			parts,
			query,
		);
	}

	/**
	 * Import a new MLflow version from a path inside a managed folder. The
	 * server-side backend mandates a multipart request, so the part set is the
	 * same as the archive upload with a zero-byte "file" part, and the model
	 * location is carried by the folderRef (PROJECT_KEY.FOLDER_ID) and path
	 * query parameters — matching the official Python client, which sends
	 * `files={"file": (None, None)}`.
	 */
	async importMlflowVersionFromFolder(
		folderRef: string,
		folderPath: string,
		versionId: string,
		options?: SavedModelVersionImportOptions,
		savedModelId?: string,
		projectKey?: string,
	): Promise<Record<string, unknown> | undefined> {
		const id = requireNonEmpty(savedModelId ?? "", "savedModelId",);
		const version = encodeURIComponent(requireNonEmpty(versionId, "versionId",),);
		const ref = requireNonEmpty(folderRef, "folderRef",);
		const path = requireNonEmpty(folderPath, "folderPath",);
		const query = this.mlflowImportQuery(options,);
		query.set("folderRef", ref,);
		query.set("path", path,);
		// Match the official client exactly: files={"file": (None, None)} — a
		// filename-less, zero-length field part (a Blob part would carry a
		// `filename=` parameter, which the endpoint rejects).
		const parts: UploadFormPart[] = [{ name: "file", },];
		return this.client.uploadForm<Record<string, unknown>>(
			`${this.savedModelPath(id, projectKey,)}/versions/${version}`,
			parts,
			query,
		);
	}

	/**
	 * Get the external-ml metadata of a saved-model version (MLflow or proxy
	 * model). Opaque server document; no strict schema is enforced.
	 */
	async externalMetadataGet(
		savedModelId: string,
		versionId: string,
		projectKey?: string,
	): Promise<Record<string, unknown>> {
		const version = encodeURIComponent(requireNonEmpty(versionId, "versionId",),);
		return this.client.get<Record<string, unknown>>(
			`${this.savedModelPath(savedModelId, projectKey,)}/versions/${version}/external-ml/metadata`,
		);
	}

	/**
	 * PUT the external-ml metadata of a saved-model version. The body must be
	 * the full metadata document as returned by {@link externalMetadataGet}
	 * (GET-then-PUT). DSS requires the containerExecConfigName query parameter
	 * on this endpoint (live: 400 "Required request parameter
	 * 'containerExecConfigName' not present" without it); for an external API
	 * caller the container exec config resolves as LOCAL-CONFIG -> NONE, so an
	 * omitted option sends NONE rather than dropping the parameter.
	 */
	async externalMetadataPut(
		savedModelId: string,
		versionId: string,
		metadata: Record<string, unknown>,
		options?: { containerExecConfigName?: string; },
		projectKey?: string,
	): Promise<void> {
		const version = encodeURIComponent(requireNonEmpty(versionId, "versionId",),);
		requireObject(metadata, "metadata",);
		const containerExecConfigName = options?.containerExecConfigName ?? "NONE";
		const suffix = `?containerExecConfigName=${encodeURIComponent(containerExecConfigName,)}`;
		await this.client.putVoid(
			`${
				this.savedModelPath(savedModelId, projectKey,)
			}/versions/${version}/external-ml/metadata${suffix}`,
			metadata,
		);
	}

	/**
	 * Evaluate the performance of an external/MLflow model version on a
	 * dataset. POST .../external-ml/actions/evaluate with
	 * useOptimalThreshold/skipExpensiveReports as query parameters and the
	 * dataset/container/sampling payload in the JSON body.
	 */
	async evaluateVersion(
		request: ExternalModelVersionEvaluateRequest,
		options?: ExternalModelVersionEvaluateOptions,
		savedModelId?: string,
		versionId?: string,
		projectKey?: string,
	): Promise<void> {
		const id = requireNonEmpty(savedModelId ?? "", "savedModelId",);
		const version = encodeURIComponent(requireNonEmpty(versionId ?? "", "versionId",),);
		const requestBody = requireObject(request, "request",);
		if (typeof requestBody.datasetRef !== "string" || requestBody.datasetRef.trim().length === 0) {
			throw new ClientValidationError(
				"request.datasetRef must be a non-empty string.",
				"validation_failed",
			);
		}
		// DSS 15 official external-caller semantics: the container exec config
		// resolves as LOCAL-CONFIG -> NONE, so an omitted value sends NONE
		// rather than being left out; an explicit value (including INHERIT)
		// passes through unchanged. The caller's request object is never
		// mutated — the default is applied to a copy.
		const body = {
			...requestBody,
			containerExecConfigName: requestBody.containerExecConfigName ?? "NONE",
		};
		const useOptimal = boolQuery(options?.useOptimalThreshold,);
		const skipExpensive = boolQuery(options?.skipExpensiveReports,);
		await this.client.post<SavedModelActionResult | undefined>(
			`${this.savedModelPath(id, projectKey,)}/versions/${version}/external-ml/actions/evaluate`
				+ `?useOptimalThreshold=${useOptimal}&skipExpensiveReports=${skipExpensive}`,
			body,
		);
	}

	/**
	 * GET the scoring JAR of a version as a binary stream. Caller is
	 * responsible for consuming the response body (e.g. writeResponseToFile);
	 * the stream is read under the client body deadline.
	 */
	async downloadScoringJar(
		options: ScoringJarOptions | undefined,
		savedModelId: string,
		versionId: string,
		projectKey?: string,
	): Promise<Response> {
		return this.version(savedModelId, versionId, projectKey,).downloadScoringJar(options,);
	}

	/** GET the scoring PMML of a version as a binary/XML stream. */
	async downloadScoringPmml(
		savedModelId: string,
		versionId: string,
		projectKey?: string,
	): Promise<Response> {
		return this.version(savedModelId, versionId, projectKey,).downloadScoringPmml();
	}

	/**
	 * Update the user metadata of a model version. The body must only be the
	 * "userMeta" field of a previously-retrieved version-details object.
	 */
	async setUserMeta(
		savedModelId: string,
		versionId: string,
		userMeta: Record<string, unknown>,
		projectKey?: string,
	): Promise<void> {
		await this.version(savedModelId, versionId, projectKey,).setUserMeta(userMeta,);
	}

	/**
	 * One saved-model version as a {@link TrainedModel}: diagnostics
	 * (subpopulation analyses, partial dependencies, timeseries residuals and
	 * per-series results), documentation, scoring exports, user metadata.
	 */
	version(savedModelId: string, versionId: string, projectKey?: string,): TrainedModel {
		const version = encodeURIComponent(requireNonEmpty(versionId, "versionId",),);
		return new TrainedModel(
			this.client,
			`${this.savedModelPath(savedModelId, projectKey,)}/versions/${version}`,
		);
	}

	/** GET a generated saved-model version documentation (docx) by the `exportId` of its finished future. */
	async downloadDocumentation(exportId: string, projectKey?: string,): Promise<Response> {
		return this.client.stream(
			`/public/api/projects/${this.enc(projectKey,)}/savedmodels/documentations/${
				encodeURIComponent(requireNonEmpty(exportId, "exportId",),)
			}`,
		);
	}

	/** Delete a saved model and all of its versions. */
	async delete(savedModelId: string, projectKey?: string,): Promise<void> {
		await this.client.del(this.savedModelPath(savedModelId, projectKey,),);
	}

	private mlflowImportQuery(
		options: SavedModelVersionImportOptions | undefined,
	): URLSearchParams {
		// DSS 15 official semantics: both import endpoints resolve the
		// container exec config as LOCAL-CONFIG, i.e. NONE for an external
		// caller, and DSS validates the parameter's presence (400 when
		// omitted) — so an omitted option sends NONE. An explicit option
		// (including INHERIT) passes through unchanged.
		const query = new URLSearchParams();
		query.set("codeEnvName", options?.codeEnvName ?? "INHERIT",);
		query.set(
			"containerExecConfigName",
			options?.containerExecConfigName ?? "NONE",
		);
		query.set("setActive", boolQuery(options?.setActive,),);
		query.set(
			"binaryClassificationThreshold",
			numberQuery(options?.binaryClassificationThreshold, 0.5,),
		);
		return query;
	}

	private savedModelPath(savedModelId: string, projectKey?: string,): string {
		const id = encodeURIComponent(requirePathSegment(savedModelId, "savedModelId",),);
		const project = encodeURIComponent(
			requirePathSegment(this.resolveProjectKey(projectKey,), "projectKey",),
		);
		return `/public/api/projects/${project}/savedmodels/${id}`;
	}
}
