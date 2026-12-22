import { resolve, } from "node:path";
import {
	ClientValidationError,
	DataikuError,
	nonJsonResponseBody,
	unexpectedResponseError,
} from "../errors.js";
import type {
	BuildMode,
	JobWaitResult,
	ProjectMetadata,
	RecipeCreateOptions,
	RecipeCreateResult,
	RecipeSchemaUpdateComputable,
	RecipeSchemaUpdates,
	RecipeSummary,
	RecipeUpdateSchemaResult,
} from "../schemas.js";
import {
	ProjectMetadataSchema,
	RecipeSchemaUpdatesSchema,
	RecipeSummaryArraySchema,
} from "../schemas.js";
import { deepMerge, } from "../utils/deep-merge.js";
import { asRecord, } from "../utils/records.js";
import { writeResponseToFile, } from "../utils/response-file.js";
import { sanitizeFileName, } from "../utils/sanitize.js";
import { BaseResource, } from "./base.js";
import type { JobBuildTarget, JobBuildTargetType, JobLogFilter, JobLogSummary, } from "./jobs.js";
import {
	applyGroupingPayload,
	applyPivotPayload,
	applySplitPayload,
	asString,
	buildRecipeCreateRequest,
	type GroupingPayloadConfig,
	type JoinKeyPair,
	type JoinType,
	type PivotPayloadConfig,
	recipeInputItems,
	recipeOutputSchemaIsComputable,
	schemaUpdateComputableId,
	schemaUpdateIsPending,
} from "./recipe-create.js";
import {
	recipeHasCodePayload,
	recipeMainOutputCount,
	type RecipePayloadIssue,
	recipePayloadIssues,
} from "./recipe-payload-checks.js";

/**
 * The error for a recipe without payload text. Visual recipes such as sync
 * keep their settings in the recipe definition, not in a payload.
 */
function missingPayloadError(recipeName: string, recipeType: unknown,): ClientValidationError {
	if (recipeHasCodePayload(recipeType,)) {
		return new ClientValidationError(
			`Recipe "${recipeName}" has no code payload.`,
			"validation_failed",
		);
	}
	return new ClientValidationError(
		`Recipe "${recipeName}" is a visual ${
			String(recipeType,)
		} recipe with an empty payload: its settings are in the recipe definition (recipe.params), not in a payload.`,
		"validation_failed",
		`Read the settings with dss recipe get ${recipeName}; change them with dss recipe update ${recipeName} --data '{"recipe":{"params":{...}}}'.`,
		{ recipeType, },
	);
}

/** What `create` hands to the configuration steps that run once the recipe exists. */
interface CreatedRecipeContext {
	createdDatasets: string[];
	fuzzyDistance?: string;
	fuzzyKeys?: JoinKeyPair[];
	fuzzyThreshold: number;
	grouping?: GroupingPayloadConfig;
	inputDatasets?: string[];
	inputs: Record<string, unknown>;
	joinKeys?: JoinKeyPair[];
	normalizedJoinType?: JoinType;
	opts: RecipeCreateOptions;
	outputCount: number;
	outputFolder?: string;
	outputs: Record<string, unknown>;
	pivot?: PivotPayloadConfig;
	pk: string;
	prepareStepList: Record<string, unknown>[];
	temporaryOutputDataset?: string;
	type: string;
	usedOutputProvisioningFallback: boolean;
}

// ---------------------------------------------------------------------------
// Helpers: type narrowing
// ---------------------------------------------------------------------------

function parseRecipePayload(payload: string | undefined,): Record<string, unknown> {
	if (!payload) return {};
	let parsed: unknown;
	try {
		parsed = JSON.parse(payload,);
	} catch {
		throw new DataikuError(200, "Invalid JSON response", nonJsonResponseBody(payload,),);
	}
	return asRecord(parsed,) ?? {};
}

function recipeVirtualInputs(
	payload: Record<string, unknown>,
	inputCount: number,
): Record<string, unknown>[] {
	const current = Array.isArray(payload.virtualInputs,) ? payload.virtualInputs : [];
	const virtualInputs: Record<string, unknown>[] = [];
	for (let i = 0; i < inputCount; i++) {
		virtualInputs.push({
			preFilter: {},
			outputColumnsSelectionMode: "AUTO_NON_CONFLICTING",
			computedColumns: [],
			...asRecord(current[i],),
			index: i,
		},);
	}
	return virtualInputs;
}

export interface RecipeRunOutput extends JobBuildTarget {
	ref: string;
	role: string;
}

export interface RecipeGraphReference {
	ref: string;
	role: string;
	type?: JobBuildTargetType;
	exists: boolean;
	id?: string;
}

export interface RecipeGraphValidationResult {
	valid: boolean;
	recipeName: string;
	projectKey: string;
	inputs: RecipeGraphReference[];
	outputs: RecipeGraphReference[];
	missingInputs: RecipeGraphReference[];
	missingOutputs: RecipeGraphReference[];
	ambiguousOutputs: string[];
	warnings: string[];
}

export interface RecipeRunOptions {
	buildMode?: BuildMode;
	includeLogs?: boolean;
	maxLogLines?: number;
	partition?: string;
	pollIntervalMs?: number;
	projectKey?: string;
	wait?: boolean;
	timeoutMs?: number;
	logFilter?: JobLogFilter;
	summary?: boolean;
}

export type RecipeRunResult =
	& { logSummary?: JobLogSummary; recipeName: string; outputs: RecipeRunOutput[]; }
	& ({ jobId: string; } | JobWaitResult);

export interface RecipeCloneOptions {
	projectKey?: string;
	name: string;
	outputDataset?: string;
	outputRewrites?: Record<string, string>;
	inputRewrites?: Record<string, string>;
	payloadRewrites?: Record<string, string>;
	payloadTextRewrites?: Record<string, string>;
	copyOutputSettings?: boolean;
	outputPath?: string;
	metastoreTableName?: string;
	recipeType?: string;
}

export interface RecipeCloneResult {
	sourceRecipeName: string;
	recipeName: string;
	projectKey: string;
	outputRewrites: Record<string, string>;
	inputRewrites: Record<string, string>;
	payloadRewrites: Record<string, string>;
	payloadTextRewrites: Record<string, string>;
	copiedOutputDatasets: string[];
}

/**
 * Validate an update patch against the current recipe document and return the
 * document to PUT. `recipe` is deep-merged, except `recipe.params.envSelection`,
 * which the patch replaces wholesale so no stale `envName` survives an
 * EXPLICIT_ENV to INHERIT switch. `envSelection` outside `recipe.params` is
 * rejected: neither DSS nor the CLI reads it there. Top-level keys other than
 * `recipe` and `payload` are rejected too: DSS drops them without an error.
 */
export function buildRecipeUpdate(
	current: Record<string, unknown>,
	data: Record<string, unknown>,
): Record<string, unknown> {
	const currentRecipe = asRecord(current.recipe,) ?? {};
	const recipePatch = asRecord(data.recipe,) ?? {};
	const misplacedEnvSelection = [
		...("envSelection" in data ? ["envSelection",] : []),
		...("envSelection" in recipePatch ? ["recipe.envSelection",] : []),
	];
	if (misplacedEnvSelection.length > 0) {
		throw new ClientValidationError(
			`envSelection at ${
				misplacedEnvSelection.join(" and ",)
			} is ignored; it only applies under recipe.params. Example: {"recipe":{"params":{"envSelection":{"envMode":"EXPLICIT_ENV","envName":"py311_env"}}}}`,
			"validation_failed",
		);
	}
	// Keys outside the recipe document (`recipe`, `payload`, or another key the
	// current document has): DSS drops them on PUT without an error, so
	// `{"description":...}` would report success and store nothing.
	const misplacedRecipeFields = Object.keys(data,).filter((key,) =>
		key !== "recipe" && key !== "payload" && !Object.hasOwn(current, key,),
	);
	if (misplacedRecipeFields.length > 0) {
		const nested = JSON.stringify({
			recipe: Object.fromEntries(misplacedRecipeFields.map((key,) => [key, data[key],],),),
		},);
		throw new ClientValidationError(
			`Top-level field(s) ${
				misplacedRecipeFields.join(", ",)
			} are not part of the recipe document (only "recipe" and "payload" are); DSS would drop them. Recipe definition fields must be nested under "recipe". Example: ${
				nested.length <= 200
					? nested
					: `{"recipe":{${misplacedRecipeFields.map((key,) => `"${key}":...`,).join(",",)}}}`
			}`,
			"validation_failed",
			'Nothing was written. Move the fields under "recipe" (or put the code/visual settings in "payload").',
			{ fields: misplacedRecipeFields, },
		);
	}
	const mergedRecipe = deepMerge(currentRecipe, recipePatch,);
	const paramsPatch = asRecord(recipePatch.params,);
	if (paramsPatch && "envSelection" in paramsPatch) {
		mergedRecipe.params = {
			...asRecord(mergedRecipe.params,),
			envSelection: paramsPatch.envSelection,
		};
	}
	return { ...current, ...data, recipe: mergedRecipe, };
}

function normalizeRecipeOutputType(value: unknown,): JobBuildTargetType | undefined {
	if (typeof value !== "string") return undefined;
	const normalized = value.trim().toUpperCase().replace(/-/g, "_",);
	if (normalized === "DATASET") return "DATASET";
	if (normalized === "MANAGED_FOLDER" || normalized === "FOLDER") return "MANAGED_FOLDER";
	if (normalized === "MODEL_EVALUATION_STORE") return "MODEL_EVALUATION_STORE";
	return undefined;
}

function recipeOutputItems(
	recipe: Record<string, unknown>,
): Array<{ ref: string; role: string; type?: JobBuildTargetType; }> {
	const outputs = asRecord(recipe.outputs,);
	if (!outputs) return [];
	const result: Array<{ ref: string; role: string; type?: JobBuildTargetType; }> = [];
	const seen = new Set<string>();
	for (const [role, roleValue,] of Object.entries(outputs,)) {
		const items = asRecord(roleValue,)?.items;
		if (!Array.isArray(items,)) continue;
		for (const itemValue of items) {
			const item = asRecord(itemValue,);
			const ref = asString(item?.ref,);
			if (!ref) continue;
			const seenKey = ref;
			if (seen.has(seenKey,)) continue;
			seen.add(seenKey,);
			// The evaluation recipe's "evaluationStore" role targets a model
			// evaluation store even when the item carries no explicit type
			// (recipe.py EvaluationRecipeCreator.with_output_evaluation_store);
			// the store is a valid job target (run object_type_map).
			const type = normalizeRecipeOutputType(item?.type ?? item?.targetType ?? item?.objectType,)
				?? (role === "evaluationStore" ? "MODEL_EVALUATION_STORE" as const : undefined);
			result.push({
				ref,
				role,
				...(type ? { type, } : {}),
			},);
		}
	}
	return result;
}

function rewriteRefs(value: unknown, rewrites: Record<string, string>,): unknown {
	if (Object.keys(rewrites,).length === 0) return value;
	if (Array.isArray(value,)) return value.map((item,) => rewriteRefs(item, rewrites,),);
	const record = asRecord(value,);
	if (!record) return value;
	const next: Record<string, unknown> = {};
	for (const [key, item,] of Object.entries(record,)) {
		if (key === "ref" && typeof item === "string" && rewrites[item]) {
			next[key] = rewrites[item];
		} else {
			next[key] = rewriteRefs(item, rewrites,);
		}
	}
	return next;
}

function escapedRegExp(value: string,): string {
	return value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&",);
}

function isSqlRecipeType(recipeType: unknown,): boolean {
	return typeof recipeType === "string" && recipeType.toLowerCase().includes("sql",);
}

function escapeQuotedIdentifier(identifier: string, quote: string,): string {
	if (quote === '"') return identifier.replace(/"/g, '""',);
	if (quote === "`") return identifier.replace(/`/g, "``",);
	return identifier;
}

function escapeBracketIdentifier(identifier: string,): string {
	return identifier.replace(/\]/g, "]]",);
}

function rewriteSqlTableReferences(
	payload: string,
	rewrites: Record<string, string>,
): string {
	const bareIdentifierPattern = /^[A-Za-z_][A-Za-z0-9_$]*(?:\.[A-Za-z_][A-Za-z0-9_$]*)*$/;
	let next = payload;
	for (const [from, to,] of Object.entries(rewrites,)) {
		if (!from) continue;
		const escaped = escapedRegExp(from,);
		const pattern = new RegExp(
			String
				.raw`\b(FROM|JOIN)(\s+)(?:(["\`])${escaped}\3|(\[)${escaped}\]|${escaped})(?![A-Za-z0-9_.])`,
			"gi",
		);
		next = next.replace(
			pattern,
			(
				_match: string,
				keyword: string,
				space: string,
				quote: string | undefined,
				bracket: string | undefined,
			) => {
				if (quote) {
					const escapedTo = escapeQuotedIdentifier(to, quote,);
					return `${keyword}${space}${quote}${escapedTo}${quote}`;
				}
				if (bracket) {
					const escapedTo = escapeBracketIdentifier(to,);
					return `${keyword}${space}[${escapedTo}]`;
				}
				if (!bareIdentifierPattern.test(to,)) {
					throw new ClientValidationError(
						`Unsafe SQL rewrite target for ${from}: ${to}`,
						"validation_failed",
					);
				}
				return `${keyword}${space}${to}`;
			},
		);
	}
	return next;
}

function rewritePayloadText(
	payload: string,
	rewrites: Record<string, string>,
): string {
	const entries = Object
		.entries(rewrites,)
		.filter(([from,],) => from.length > 0,)
		.sort(([left,], [right,],) => right.length - left.length,);
	if (entries.length === 0) return payload;
	const replacements = new Map(entries,);
	const alternatives = entries
		.map(([from,],) => escapedRegExp(from,),)
		.join("|",);
	const pattern = new RegExp(
		String.raw`(?<![A-Za-z0-9_$])(${alternatives})(?![A-Za-z0-9_$])`,
		"g",
	);
	return payload.replace(pattern, (match: string,) => replacements.get(match,) ?? match,);
}

function rewritePayload(
	payload: string | undefined,
	rewrites: Record<string, string>,
	payloadTextRewrites: Record<string, string> = {},
	recipeType?: unknown,
): string | undefined {
	if (
		payload === undefined
		|| (Object.keys(rewrites,).length === 0 && Object.keys(payloadTextRewrites,).length === 0)
	) {
		return payload;
	}
	let next = payload;
	for (const [from, to,] of Object.entries(rewrites,)) {
		if (!from) continue;
		const escaped = escapedRegExp(from,);
		next = next.replace(
			new RegExp(`\\bdataiku\\.(Dataset|Folder)\\(\\s*(['"])${escaped}\\2\\s*\\)`, "g",),
			(_match, kind: string, quote: string,) => `dataiku.${kind}(${quote}${to}${quote})`,
		);
	}
	if (isSqlRecipeType(recipeType,)) {
		next = rewriteSqlTableReferences(next, rewrites,);
	}
	next = rewritePayloadText(next, payloadTextRewrites,);
	return next;
}

function cloneRecipeDefinition(
	recipe: Record<string, unknown>,
	targetName: string,
	projectKey: string,
	rewrites: Record<string, string>,
): Record<string, unknown> {
	const cloned = rewriteRefs(structuredClone(recipe,), rewrites,) as Record<string, unknown>;
	delete cloned.versionTag;
	delete cloned.neverBuilt;
	cloned.name = targetName;
	cloned.projectKey = projectKey;
	return cloned;
}

function inferRecipeCodeExtension(recipeType: unknown,): string {
	const normalized = typeof recipeType === "string" ? recipeType.trim().toLowerCase() : "";
	if (!normalized) return ".txt";
	if (normalized.includes("python",) || normalized.includes("pyspark",)) return ".py";
	if (normalized.includes("sql",)) return ".sql";
	if (normalized === "r" || normalized === "sparkr" || normalized.startsWith("r_",)) return ".R";
	if (normalized.includes("scala",)) return ".scala";
	if (normalized.includes("shell",)) return ".sh";
	return ".txt";
}

// ---------------------------------------------------------------------------
// Helpers: retry predicate
// ---------------------------------------------------------------------------

function shouldRetryRecipeCreateWithOutputProvisioning(error: unknown,): error is DataikuError {
	if (!(error instanceof DataikuError)) return false;
	if (
		error.category !== "validation"
		&& error.category !== "not_found"
		&& error.category !== "unknown"
	) {
		return false;
	}
	const detail = `${error.statusText}\n${error.body}`.toLowerCase();
	const mentionsMissingDataset = detail.includes("dataset",)
		&& (detail.includes("not found",)
			|| detail.includes("does not exist",)
			|| detail.includes("unknown",));
	return mentionsMissingDataset;
}

// ---------------------------------------------------------------------------
// Resource
// ---------------------------------------------------------------------------

// DSS renames some recipe types server-side (e.g. prediction_scoring becomes
// "score_<inputDataset>") and documents the creation response as the final
// unique name: Body {"name": "recipe1"} ("Returns the final unique name of the
// recipe"). The response name is the contract — falling back to the requested
// name would mask a missing/invalid receipt, so a body without it is an error.
function requireRecipeName(created: Record<string, unknown> | undefined,): string {
	const name = asString(created?.["name"],);
	if (!name) {
		throw unexpectedResponseError(
			'DSS create-recipe response did not include the final recipe name (documented body: {"name": ...}).',
		);
	}
	return name;
}

export class RecipesResource extends BaseResource {
	/** List all recipes in a project. */
	async list(projectKey?: string,): Promise<RecipeSummary[]> {
		const enc = this.enc(projectKey,);
		const raw = await this.client.get(`/public/api/projects/${enc}/recipes/`,);
		return this.client.safeParse(RecipeSummaryArraySchema, raw, "recipes.list",);
	}

	/** Get recipe metadata (label, tags, description, custom fields). */
	async metadata(
		recipeName: string,
		opts?: { projectKey?: string; },
	): Promise<ProjectMetadata> {
		const enc = this.enc(opts?.projectKey,);
		const rnEnc = encodeURIComponent(recipeName,);
		const raw = await this.client.get(
			`/public/api/projects/${enc}/recipes/${rnEnc}/metadata`,
		);
		return this.client.safeParse(ProjectMetadataSchema, raw, "recipes.metadata",);
	}

	/**
	 * Replace recipe metadata with the supplied full object.
	 *
	 * DSS PUT semantics replace the whole metadata object: pass a metadata
	 * object obtained from {@link metadata}, edit it, and send it back — fields
	 * absent from the payload are removed from the recipe.
	 */
	async setMetadata(
		recipeName: string,
		metadata: ProjectMetadata,
		opts?: { projectKey?: string; },
	): Promise<void> {
		const enc = this.enc(opts?.projectKey,);
		const rnEnc = encodeURIComponent(recipeName,);
		await this.client.putVoid(
			`/public/api/projects/${enc}/recipes/${rnEnc}/metadata`,
			metadata,
		);
	}

	/**
	 * Get a recipe definition (and optionally its payload).
	 * Returns the raw API response shape: `{ recipe, payload }`.
	 */
	async get(
		recipeName: string,
		opts?: {
			includePayload?: boolean;
			payloadMaxLines?: number;
			projectKey?: string;
		},
	): Promise<{ recipe: Record<string, unknown>; payload?: string; }> {
		const enc = this.enc(opts?.projectKey,);
		const rnEnc = encodeURIComponent(recipeName,);
		const params = new URLSearchParams();
		if (opts?.includePayload) params.set("includePayload", "true",);
		// oxlint-disable-next-line eqeqeq -- intentional null check
		if (opts?.payloadMaxLines != null) params.set("payloadMaxLines", String(opts.payloadMaxLines,),);
		const qs = params.toString();
		const url = `/public/api/projects/${enc}/recipes/${rnEnc}${qs ? `?${qs}` : ""}`;
		const result = await this.client.get<{ recipe: Record<string, unknown>; payload?: string; }>(
			url,
		);
		const recipe = asRecord(result?.recipe,);
		if (!result || !recipe) {
			throw new DataikuError(
				404,
				"Not Found",
				`Recipe "${recipeName}" not found in project "${
					this.resolveProjectKey(opts?.projectKey,)
				}" (DSS returned empty response).`,
			);
		}
		return opts?.includePayload ? { ...result, recipe, } : { recipe, };
	}

	/** Validate declared recipe graph references before running/building. */
	async validateGraph(
		recipeName: string,
		opts?: { projectKey?: string; },
	): Promise<RecipeGraphValidationResult> {
		const pk = this.resolveProjectKey(opts?.projectKey,);
		const { recipe, } = await this.get(recipeName, { projectKey: pk, },);
		const inputItems = recipeInputItems(recipe,);
		const outputItems = recipeOutputItems(recipe,);
		const [datasets, folders, stores,] = await Promise.all([
			this.client.datasets.list(pk,),
			this.client.folders.list(pk,),
			this.client.modelEvaluationStores.list(pk,),
		],);
		const datasetNames = new Set(datasets.map((dataset,) => dataset.name,),);
		const storeIds = new Set(stores.map((store,) => store.id,),);
		const folderIdByRef = new Map<string, string>();
		for (const folder of folders) {
			folderIdByRef.set(folder.id, folder.id,);
			if (folder.name) folderIdByRef.set(folder.name, folder.id,);
		}

		const resolveReference = (
			item: { ref: string; role: string; type?: JobBuildTargetType; },
			requireExplicitOutputType: boolean,
		): RecipeGraphReference => {
			const folderId = folderIdByRef.get(item.ref,);
			const isDataset = datasetNames.has(item.ref,);
			if (item.type === "DATASET") {
				return { ref: item.ref, role: item.role, type: "DATASET", exists: isDataset, id: item.ref, };
			}
			if (item.type === "MODEL_EVALUATION_STORE") {
				return {
					ref: item.ref,
					role: item.role,
					type: "MODEL_EVALUATION_STORE",
					exists: storeIds.has(item.ref,),
					id: item.ref,
				};
			}
			if (item.type === "MANAGED_FOLDER") {
				return {
					ref: item.ref,
					role: item.role,
					type: "MANAGED_FOLDER",
					exists: folderId !== undefined,
					id: folderId ?? item.ref,
				};
			}
			if (isDataset && (!folderId || !requireExplicitOutputType)) {
				return { ref: item.ref, role: item.role, type: "DATASET", exists: true, id: item.ref, };
			}
			if (folderId && !isDataset) {
				return { ref: item.ref, role: item.role, type: "MANAGED_FOLDER", exists: true, id: folderId, };
			}
			return { ref: item.ref, role: item.role, exists: false, };
		};

		const inputs = inputItems.map((item,) => resolveReference(item, false,),);
		const outputs = outputItems.map((item,) => resolveReference(item, true,),);
		const ambiguousOutputs = outputItems
			.filter((item,) => !item.type && datasetNames.has(item.ref,) && folderIdByRef.has(item.ref,),)
			.map((item,) => item.ref,);
		const missingInputs = inputs.filter((item,) => !item.exists,);
		const missingOutputs = outputs.filter((item,) => !item.exists,);
		const warnings: string[] = [];
		if (outputItems.length === 0) warnings.push("Recipe has no declared outputs to build.",);
		for (const ref of ambiguousOutputs) {
			warnings.push(
				`Output "${ref}" matches both a dataset and a managed folder; declare an explicit output type.`,
			);
		}
		for (const output of outputs) {
			if (!output.exists) {
				warnings.push(`Declared output "${output.ref}" was not found in project "${pk}".`,);
			}
		}
		for (const input of missingInputs) {
			warnings.push(`Declared input "${input.ref}" was not found in project "${pk}".`,);
		}

		return {
			valid: missingInputs.length === 0
				&& missingOutputs.length === 0
				&& ambiguousOutputs.length === 0
				&& outputItems.length > 0,
			recipeName,
			projectKey: pk,
			inputs,
			outputs,
			missingInputs,
			missingOutputs,
			ambiguousOutputs,
			warnings,
		};
	}

	/** Resolve recipe outputs to job-build targets. */
	async resolveRunOutputs(
		recipeName: string,
		opts?: { partition?: string; projectKey?: string; },
	): Promise<RecipeRunOutput[]> {
		const pk = this.resolveProjectKey(opts?.projectKey,);
		const { recipe, } = await this.get(recipeName, { projectKey: pk, },);
		const outputItems = recipeOutputItems(recipe,);
		if (outputItems.length === 0) {
			throw new ClientValidationError(
				`Recipe "${recipeName}" has no output items to build.`,
				"validation_failed",
			);
		}

		const [datasets, folders,] = await Promise.all([
			this.client.datasets.list(pk,),
			this.client.folders.list(pk,),
		],);
		const datasetNames = new Set(datasets.map((dataset,) => dataset.name,),);
		const folderIdByRef = new Map<string, string>();
		for (const folder of folders) {
			folderIdByRef.set(folder.id, folder.id,);
			if (folder.name) folderIdByRef.set(folder.name, folder.id,);
		}

		return outputItems.map((item,) => {
			if (item.type === "DATASET") {
				return {
					ref: item.ref,
					role: item.role,
					id: item.ref,
					type: "DATASET",
					projectKey: pk,
					partition: opts?.partition,
				};
			}

			if (item.type === "MODEL_EVALUATION_STORE") {
				// The store id is the target id; evaluation builds into the store
				// exactly like the official client (recipe.run maps
				// COMPUTABLE_MODEL_EVALUATION_STORE -> MODEL_EVALUATION_STORE).
				return {
					ref: item.ref,
					role: item.role,
					id: item.ref,
					type: "MODEL_EVALUATION_STORE",
					projectKey: pk,
					partition: opts?.partition,
				};
			}

			const folderId = folderIdByRef.get(item.ref,);
			if (item.type === "MANAGED_FOLDER") {
				return {
					ref: item.ref,
					role: item.role,
					id: folderId ?? item.ref,
					type: "MANAGED_FOLDER",
					projectKey: pk,
					partition: opts?.partition,
				};
			}

			const isDataset = datasetNames.has(item.ref,);
			if (isDataset && folderId) {
				throw new ClientValidationError(
					`Recipe "${recipeName}" output "${item.ref}" matches both a dataset and a managed folder. Add an explicit output type to the recipe definition or build the target directly with --target-type.`,
					"validation_failed",
				);
			}
			if (folderId) {
				return {
					ref: item.ref,
					role: item.role,
					id: folderId,
					type: "MANAGED_FOLDER",
					projectKey: pk,
					partition: opts?.partition,
				};
			}
			if (isDataset) {
				return {
					ref: item.ref,
					role: item.role,
					id: item.ref,
					type: "DATASET",
					projectKey: pk,
					partition: opts?.partition,
				};
			}
			throw new ClientValidationError(
				`Recipe "${recipeName}" output "${item.ref}" was not found as a dataset or managed folder in project "${pk}".`,
				"validation_failed",
			);
		},);
	}

	/** Run a recipe by building its resolved outputs. */
	async run(recipeName: string, opts?: RecipeRunOptions,): Promise<RecipeRunResult> {
		const pk = this.resolveProjectKey(opts?.projectKey,);
		const outputs = await this.resolveRunOutputs(recipeName, {
			partition: opts?.partition,
			projectKey: pk,
		},);
		const shouldWait = opts?.wait === true
			|| opts?.includeLogs === true
			|| opts?.summary === true
			|| opts?.timeoutMs !== undefined
			|| opts?.pollIntervalMs !== undefined;

		if (shouldWait) {
			const waitResult = await this.client.jobs.buildAndWaitOutputs(outputs, {
				buildMode: opts?.buildMode,
				includeLogs: opts?.includeLogs,
				maxLogLines: opts?.maxLogLines,
				logFilter: opts?.logFilter,
				pollIntervalMs: opts?.pollIntervalMs,
				projectKey: pk,
				timeoutMs: opts?.timeoutMs,
				summary: opts?.summary,
			},);
			return { recipeName, outputs, ...waitResult, };
		}

		const started = await this.client.jobs.buildOutputs(outputs, {
			buildMode: opts?.buildMode,
			projectKey: pk,
		},);
		return { recipeName, outputs, ...started, };
	}

	/** Create a recipe, with optional output dataset provisioning and join configuration. */
	async create(opts: RecipeCreateOptions,): Promise<RecipeCreateResult> {
		const pk = this.resolveProjectKey(opts.projectKey,);
		const enc = encodeURIComponent(pk,);

		const {
			creationSettings,
			fuzzyDistance,
			fuzzyKeys,
			fuzzyThreshold,
			grouping,
			inputDatasets,
			inputs,
			joinKeys,
			normalizedJoinType,
			outputFolder,
			outputs,
			pivot,
			prepareSteps: prepareStepList,
			rawConnection,
			recipePrototype,
			temporaryOutputDataset,
			type,
		} = buildRecipeCreateRequest(opts, pk,);
		const outputCount = recipeMainOutputCount({ outputs, },) ?? 1;
		// DSS answers a split (or any multi-output) create whose outputs do not
		// exist yet with a bare 404 "Dataiku instance not found": create the
		// outputs first.
		const outputsNeededFirst = type === "split" || outputCount > 1;

		const createRecipe = () =>
			this.client.post<Record<string, unknown>>(`/public/api/projects/${enc}/recipes/`, {
				recipePrototype,
				creationSettings,
			},);

		const createdDatasets: string[] = [];
		let usedOutputProvisioningFallback = false;

		// Missing outputs are created through POST /datasets/managed, like the DSS UI
		// and dataikuapi's new_managed_dataset: DSS picks the dataset type, storage
		// path, and format from the connection (an S3 connection yields an S3
		// dataset under the connection's naming rule), so the client never guesses
		// type-specific params.
		const provisionOutputDatasets = async (): Promise<void> => {
			const existingDs = await this.client.get<
				Array<{ name: string; params?: { connection?: string; }; managed?: boolean; }>
			>(`/public/api/projects/${enc}/datasets/`,);

			let outputConnection = asString(rawConnection,);
			if (!outputConnection) {
				const managedDs = existingDs.find((d,) => d.managed && d.params?.connection,);
				if (managedDs?.params?.connection) {
					outputConnection = managedDs.params.connection;
				}
			}

			const existingNames = new Set([...existingDs.map((d,) => d.name,), ...createdDatasets,],);
			const outputRoles = outputs as Record<string, { items?: Array<{ ref?: string; }>; }>;
			if (!outputConnection) {
				const missing = Object.values(outputRoles,).flatMap((role,) =>
					(role.items ?? []).flatMap((item,) =>
						item.ref && !existingNames.has(item.ref,) ? [item.ref,] : [],
					),
				);
				if (outputsNeededFirst && missing.length > 0) {
					throw new ClientValidationError(
						`Output datasets ${
							missing.join(", ",)
						} do not exist and no managed dataset in the project names a connection to create them on.`,
						"missing_required_flag",
						"Pass --output-connection CONN (dss connection list), or create the outputs first with dss dataset create-managed.",
						{ missingOutputs: missing, },
					);
				}
				return;
			}
			for (const role of Object.values(outputRoles,)) {
				for (const item of role.items ?? []) {
					if (!item.ref || existingNames.has(item.ref,)) continue;
					await this.client.datasets.createManaged(
						{ name: item.ref, connection: outputConnection, },
						pk,
					);
					existingNames.add(item.ref,);
					createdDatasets.push(item.ref,);
				}
			}
		};
		let finalRecipeName!: string;

		// Datasets this call provisioned must not outlive a failed create: the
		// failure is rethrown unchanged, with the rollback outcome in `details`.
		// A failure can be ambiguous (timeout, 5xx after DSS committed, a body
		// without the name), so a dataset some recipe already writes is kept:
		// deleting it would break that recipe. DSS may rename the recipe, so the
		// check reads the flow graph rather than the requested recipe name. Graph
		// IDs can be disambiguated (a recipe named like its output), so names come
		// from each node's DSS object ID.
		const rollbackProvisionedDatasets = async (error: unknown,): Promise<never> => {
			if (createdDatasets.length === 0) throw error;
			const deleted: string[] = [];
			const failed: Array<{ name: string; error: string; }> = [];
			const kept: Array<{ name: string; reason: string; }> = [];
			let producers: Map<string, string> | undefined;
			try {
				const { graph, } = await this.client.projects.flowTopology(pk,);
				const recipeObjectIds = new Map<string, string>();
				for (const node of graph.nodes) {
					if (node.kind === "recipe" && node.objectId !== undefined) {
						recipeObjectIds.set(node.id, node.objectId,);
					}
				}
				producers = new Map();
				for (const edge of graph.edges) {
					if (edge.relation === "writes") {
						producers.set(edge.to, recipeObjectIds.get(edge.from,) ?? edge.from,);
					}
				}
			} catch (graphError) {
				const reason = `could not read the flow graph to check for a recipe writing it (${
					graphError instanceof Error ? graphError.message : String(graphError,)
				})`;
				for (const name of createdDatasets) kept.push({ name, reason, },);
			}
			for (const name of createdDatasets) {
				if (!producers) break;
				const producer = producers.get(name,);
				if (producer !== undefined) {
					kept.push({ name, reason: `written by recipe ${producer}`, },);
					continue;
				}
				try {
					await this.client.del(`/public/api/projects/${enc}/datasets/${encodeURIComponent(name,)}`,);
					deleted.push(name,);
				} catch (deleteError) {
					failed.push({
						name,
						error: deleteError instanceof Error ? deleteError.message : String(deleteError,),
					},);
				}
			}
			if (error instanceof DataikuError || error instanceof ClientValidationError) {
				error.details = {
					...error.details,
					createdDatasetsDeleted: deleted,
					createdDatasetsNotDeleted: failed,
					...(kept.length > 0 ? { createdDatasetsKept: kept, } : {}),
				};
			}
			throw error;
		};

		try {
			try {
				if (rawConnection || outputsNeededFirst) await provisionOutputDatasets();
				finalRecipeName = requireRecipeName(await createRecipe(),);
			} catch (error) {
				if (!shouldRetryRecipeCreateWithOutputProvisioning(error,)) {
					throw error;
				}
				usedOutputProvisioningFallback = true;
				await provisionOutputDatasets();
				finalRecipeName = requireRecipeName(await createRecipe(),);
			}
		} catch (error) {
			await rollbackProvisionedDatasets(error,);
		}

		// A failure while configuring the new recipe must not leave a half-made
		// recipe whose outputs block a retry ("Output ... is already used"): the
		// recipe this call created is deleted, then the datasets it provisioned.
		try {
			return await this.configureCreatedRecipe(finalRecipeName, {
				createdDatasets,
				fuzzyDistance,
				fuzzyKeys,
				fuzzyThreshold,
				grouping,
				inputDatasets,
				inputs,
				joinKeys,
				normalizedJoinType,
				opts,
				outputCount,
				outputFolder,
				outputs,
				pivot,
				pk,
				prepareStepList,
				temporaryOutputDataset,
				type,
				usedOutputProvisioningFallback,
			},);
		} catch (error) {
			let recipeDeleted = false;
			let recipeDeleteError: string | undefined;
			try {
				await this.delete(finalRecipeName, pk,);
				recipeDeleted = true;
			} catch (deleteError) {
				recipeDeleteError = deleteError instanceof Error ? deleteError.message : String(deleteError,);
			}
			if (error instanceof DataikuError || error instanceof ClientValidationError) {
				error.details = {
					...error.details,
					createdRecipe: finalRecipeName,
					createdRecipeDeleted: recipeDeleted,
					...(recipeDeleteError ? { createdRecipeDeleteError: recipeDeleteError, } : {}),
				};
			}
			if (createdDatasets.length === 0) throw error;
			return rollbackProvisionedDatasets(error,);
		}
	}

	/** Configure a just-created recipe from the create options (payload settings, folder output, schema). */
	private async configureCreatedRecipe(
		finalRecipeName: string,
		ctx: CreatedRecipeContext,
	): Promise<RecipeCreateResult> {
		const {
			createdDatasets,
			fuzzyDistance,
			fuzzyKeys,
			fuzzyThreshold,
			grouping,
			inputDatasets,
			inputs,
			joinKeys,
			normalizedJoinType,
			opts,
			outputCount,
			outputFolder,
			outputs,
			pivot,
			pk,
			prepareStepList,
			temporaryOutputDataset,
			type,
			usedOutputProvisioningFallback,
		} = ctx;
		const enc = encodeURIComponent(pk,);

		// For join recipes: configure join conditions after creation
		let joinConfigured = false;
		if (type === "join" && joinKeys?.length) {
			const rnEnc = encodeURIComponent(finalRecipeName,);
			const full = await this.client.get<{
				recipe: Record<string, unknown>;
				payload?: string;
			}>(`/public/api/projects/${enc}/recipes/${rnEnc}`,);
			const joinPayload = parseRecipePayload(full.payload,);
			const inputCount = recipeInputItems({ inputs, },).length || inputDatasets?.length || 2;
			const joinType = normalizedJoinType ?? "LEFT";

			joinPayload.virtualInputs = recipeVirtualInputs(joinPayload, inputCount,);
			joinPayload.joins = Array.from({ length: Math.max(0, inputCount - 1,), }, (_, index,) => {
				const table2 = index + 1;
				return {
					table1: 0,
					table2,
					conditionsMode: "AND",
					type: joinType,
					outerJoinOnTheLeft: joinType === "LEFT",
					on: joinKeys.map((key,) => ({
						column1: { name: key.left, table: 0, },
						column2: { name: key.right, table: table2, },
						type: "EQ",
					}),),
				};
			},);

			await this.client.put(`/public/api/projects/${enc}/recipes/${rnEnc}`, {
				...full,
				recipe: {
					...full.recipe,
					inputs,
					outputs,
				},
				payload: JSON.stringify(joinPayload,),
			},);
			joinConfigured = true;
		}

		if (type === "fuzzyjoin" && fuzzyKeys?.length) {
			const rnEnc = encodeURIComponent(finalRecipeName,);
			const full = await this.client.get<{
				recipe: Record<string, unknown>;
				payload?: string;
			}>(`/public/api/projects/${enc}/recipes/${rnEnc}`,);
			const fuzzyPayload = parseRecipePayload(full.payload,);
			const inputCount = recipeInputItems({ inputs, },).length || inputDatasets?.length || 2;
			const joinType = normalizedJoinType ?? "LEFT";

			fuzzyPayload.virtualInputs = recipeVirtualInputs(fuzzyPayload, inputCount,);
			fuzzyPayload.joins = Array.from({ length: Math.max(0, inputCount - 1,), }, (_, index,) => {
				const table2 = index + 1;
				return {
					table1: 0,
					table2,
					conditionsMode: "AND",
					type: joinType,
					on: fuzzyKeys.map((key,) => ({
						column1: { name: key.left, table: 0, },
						column2: { name: key.right, table: table2, },
						type: "EQ",
						fuzzyMatchDesc: {
							distanceType: fuzzyDistance ?? "LEVENSHTEIN",
							threshold: fuzzyThreshold,
						},
						...(opts.fuzzyNormalize === true
							? {
								normaliseDesc: {
									caseInsensitive: true,
									normaliseText: true,
									unicodeCasting: true,
								},
							}
							: {}),
					}),),
				};
			},);

			await this.client.put(`/public/api/projects/${enc}/recipes/${rnEnc}`, {
				...full,
				recipe: {
					...full.recipe,
					inputs,
					outputs,
				},
				payload: JSON.stringify(fuzzyPayload,),
			},);
			joinConfigured = true;
		}

		// Grouping keys/aggregates, pivot settings and prepare steps edit the
		// payload DSS created; pivot and split payloads always need fixing up
		// (DSS creates them without a value limit or a split mode).
		let payloadConfigured = false;
		let payloadIssues: RecipePayloadIssue[] | undefined;
		if (grouping || prepareStepList.length > 0 || type === "pivot" || type === "split") {
			const rnEnc = encodeURIComponent(finalRecipeName,);
			const full = await this.client.get<{ recipe: Record<string, unknown>; payload?: string; }>(
				`/public/api/projects/${enc}/recipes/${rnEnc}`,
			);
			const created = parseRecipePayload(full.payload,);
			const configured = grouping
				? applyGroupingPayload(created, grouping,)
				: type === "pivot"
				? applyPivotPayload(created, pivot,)
				: type === "split"
				? applySplitPayload(created, outputCount,)
				: {
					...created,
					steps: [...(Array.isArray(created.steps,) ? created.steps : []), ...prepareStepList,],
				};
			const configuredPayload = JSON.stringify(configured,);
			await this.client.put(`/public/api/projects/${enc}/recipes/${rnEnc}`, {
				...full,
				payload: configuredPayload,
			},);
			payloadConfigured = grouping !== undefined || prepareStepList.length > 0 || pivot !== undefined;
			if (type === "pivot" || type === "split") {
				payloadIssues = recipePayloadIssues(type, configuredPayload, { outputs, },);
			}
		}

		// DSS creates a shell recipe with no pipes, so its stdin is empty and its
		// stdout is discarded: pipe the sole input and output dataset. It also
		// creates it with autoInferSchema false, and with an output that has no
		// schema the run then ends DONE having written no columns: infer the
		// schema from stdout in that case.
		let shellParams: Record<string, string | boolean> | undefined;
		const shellInputRefs = type === "shell"
			? recipeInputItems({ inputs, },).map((item,) => item.ref,)
			: [];
		const shellOutputRefs = type === "shell" && !outputFolder
			? recipeOutputItems({ outputs, },).map((item,) => item.ref,)
			: [];
		if (shellInputRefs.length === 1 || shellOutputRefs.length === 1) {
			const rnEnc = encodeURIComponent(finalRecipeName,);
			const full = await this.client.get<{ recipe: Record<string, unknown>; payload?: string; }>(
				`/public/api/projects/${enc}/recipes/${rnEnc}`,
			);
			const params = asRecord(full.recipe.params,) ?? {};
			const pipeIn = shellInputRefs.length === 1 && !params.pipeIn ? shellInputRefs[0] : undefined;
			const pipeOut = shellOutputRefs.length === 1 && !params.pipeOut
				? shellOutputRefs[0]
				: undefined;
			const set: Record<string, string | boolean> = {
				...(pipeIn ? { pipeIn, } : {}),
				...(pipeOut ? { pipeOut, } : {}),
			};
			if (pipeOut && params.autoInferSchema !== true) {
				try {
					const schema = await this.client.datasets.schema(pipeOut, pk,);
					if (schema.columns.length === 0) set.autoInferSchema = true;
				} catch (error) {
					if (!(error instanceof DataikuError)) throw error;
				}
			}
			if (Object.keys(set,).length > 0) {
				await this.client.put(`/public/api/projects/${enc}/recipes/${rnEnc}`, {
					...full,
					recipe: { ...full.recipe, params: { ...params, ...set, }, },
				},);
				shellParams = set;
			}
		}

		let temporaryOutputDatasetDeleted: boolean | undefined;
		if (outputFolder) {
			await this.update(finalRecipeName, {
				recipe: {
					outputs: {
						main: {
							items: [{ ref: outputFolder, appendMode: false, },],
						},
					},
				},
			}, pk,);

			if (temporaryOutputDataset) {
				try {
					await this.client.del(
						`/public/api/projects/${enc}/datasets/${encodeURIComponent(temporaryOutputDataset,)}`,
					);
					temporaryOutputDatasetDeleted = true;
					const createdIndex = createdDatasets.indexOf(temporaryOutputDataset,);
					if (createdIndex !== -1) createdDatasets.splice(createdIndex, 1,);
				} catch {
					temporaryOutputDatasetDeleted = false;
				}
			}
		}

		// DSS computes visual-recipe output schemas only when asked (the UI asks on
		// save; dataikuapi exposes compute_schema_updates). Without this, a join or
		// grouping output keeps an empty schema and its build "succeeds" with no
		// columns. Only outputs this call created, or whose schema is still empty,
		// are written: an existing schema is never replaced implicitly.
		let outputSchemaUpdated: string[] | undefined;
		let outputSchemaUpdateError: string | undefined;
		// DSS derives pivot output columns from the pivoted values it reads at
		// build time (schemaComputation ONLY_IF_NO_METADATA); before a first
		// build, schema-update answers 500 "Modality lists stored in output
		// schema are not up-to-date".
		const outputSchemaComputedAtBuild = type === "pivot";
		if (!outputFolder && !outputSchemaComputedAtBuild && recipeOutputSchemaIsComputable(type,)) {
			try {
				const created = new Set(createdDatasets,);
				const { updated, } = await this.applySchemaUpdates(
					finalRecipeName,
					await this.computeSchemaUpdates(finalRecipeName, pk,),
					pk,
					(computable,) =>
						computable.previousSchemaWasEmpty === true
						|| created.has(schemaUpdateComputableId(computable,),),
				);
				if (updated.length > 0) outputSchemaUpdated = updated;
			} catch (error) {
				if (!(error instanceof DataikuError)) throw error;
				outputSchemaUpdateError = error.message.split("\n",)[0];
			}
		}

		return {
			...(opts.name && opts.name !== finalRecipeName ? { requestedName: opts.name, } : {}),
			recipeName: finalRecipeName,
			type,
			createdDatasets,
			joinConfigured,
			...(payloadConfigured ? { payloadConfigured, } : {}),
			...(shellParams ? { shellParams, } : {}),
			outputProvisioningFallbackUsed: usedOutputProvisioningFallback,
			...(outputSchemaUpdated ? { outputSchemaUpdated, } : {}),
			...(outputSchemaUpdateError ? { outputSchemaUpdateError, } : {}),
			...(outputSchemaComputedAtBuild && !outputFolder ? { outputSchemaComputedAtBuild, } : {}),
			...(payloadIssues
				? {
					buildable: payloadIssues.length === 0,
					...(payloadIssues.length > 0 ? { payloadIssues, } : {}),
				}
				: {}),
			...(fuzzyKeys?.length ? { fuzzyDistanceType: fuzzyDistance ?? "LEVENSHTEIN", } : {}),
			...(outputFolder ? { outputFolder, } : {}),
			...(temporaryOutputDataset ? { temporaryOutputDataset, } : {}),
			...(temporaryOutputDatasetDeleted !== undefined ? { temporaryOutputDatasetDeleted, } : {}),
		};
	}

	/**
	 * Compute the output schemas DSS derives from the recipe's current settings
	 * (GET /recipes/{name}/schema-update, dataikuapi `compute_schema_updates`).
	 * DSS rejects code recipes, whose code sets the schema at run time.
	 */
	async computeSchemaUpdates(
		recipeName: string,
		projectKey?: string,
	): Promise<RecipeSchemaUpdates> {
		const raw = await this.client.get(
			`/public/api/projects/${this.enc(projectKey,)}/recipes/${
				encodeURIComponent(recipeName,)
			}/schema-update`,
		);
		return this.client.safeParse(RecipeSchemaUpdatesSchema, raw, "recipes.computeSchemaUpdates",);
	}

	/**
	 * Write each pending computed schema accepted by `select` through
	 * actions/updateOutputSchema. Pending outputs `select` rejects are reported,
	 * not written.
	 */
	private async applySchemaUpdates(
		recipeName: string,
		updates: RecipeSchemaUpdates,
		projectKey: string | undefined,
		select: (computable: RecipeSchemaUpdateComputable,) => boolean,
	): Promise<
		{ updated: string[]; pending: string[]; unchanged: string[]; datasetsNeedingAction: unknown[]; }
	> {
		const endpoint = `/public/api/projects/${this.enc(projectKey,)}/recipes/${
			encodeURIComponent(recipeName,)
		}/actions/updateOutputSchema`;
		const updated: string[] = [];
		const pending: string[] = [];
		const unchanged: string[] = [];
		const datasetsNeedingAction: unknown[] = [];
		for (const computable of updates.computables) {
			const computableId = schemaUpdateComputableId(computable,);
			if (!schemaUpdateIsPending(computable,)) {
				unchanged.push(computableId,);
				continue;
			}
			if (!select(computable,)) {
				pending.push(computableId,);
				continue;
			}
			const applied = await this.client.post<{ datasetsNeedingAction?: unknown[]; } | undefined>(
				endpoint,
				{ computableType: computable.type, computableId, newSchema: computable.newSchema, },
			);
			updated.push(computableId,);
			if (applied?.datasetsNeedingAction?.length) {
				datasetsNeedingAction.push(...applied.datasetsNeedingAction,);
			}
		}
		return { updated, pending, unchanged, datasetsNeedingAction, };
	}

	/**
	 * Replace each output schema that differs from the DSS-computed one
	 * (dataikuapi `compute_schema_updates().apply()`, the UI's "Update schema").
	 * With `derivedOutputs`, only outputs whose schema is empty or listed there
	 * are written: callers pass the outputs whose schema matched the computed
	 * one before an edit, so DSS-derived schemas follow the edit while
	 * hand-edited ones are left alone. `dryRun` writes nothing. Skipped
	 * differing outputs are listed under `pending`. Code recipes are rejected
	 * before the schema computation: DSS cannot compute their output schema.
	 */
	async updateSchema(
		recipeName: string,
		opts?: { projectKey?: string; derivedOutputs?: string[]; dryRun?: boolean; },
	): Promise<RecipeUpdateSchemaResult> {
		const { recipe, } = await this.get(recipeName, { projectKey: opts?.projectKey, },);
		const recipeType = typeof recipe.type === "string" ? recipe.type : "";
		if (!recipeOutputSchemaIsComputable(recipeType,)) {
			throw new ClientValidationError(
				`DSS cannot compute output schemas for ${recipeType} recipes: the code sets the schema when it runs. Build the recipe, or set columns with dss dataset refresh-schema.`,
				"validation_failed",
			);
		}
		const updates = await this.computeSchemaUpdates(recipeName, opts?.projectKey,);
		const derived = opts?.derivedOutputs ? new Set(opts.derivedOutputs,) : undefined;
		const applied = await this.applySchemaUpdates(
			recipeName,
			updates,
			opts?.projectKey,
			(computable,) =>
				opts?.dryRun !== true
				&& (derived === undefined || computable.previousSchemaWasEmpty === true
					|| derived.has(schemaUpdateComputableId(computable,),)),
		);
		return {
			recipeName,
			updated: applied.updated,
			pending: applied.pending,
			unchanged: applied.unchanged,
			totalIncompatibilities: updates.totalIncompatibilities ?? 0,
			computables: updates.computables,
			...(applied.datasetsNeedingAction.length > 0
				? { datasetsNeedingAction: applied.datasetsNeedingAction, }
				: {}),
		};
	}

	/**
	 * Update a recipe by merging the patch into the current definition.
	 * The `recipe` sub-object is deep-merged to preserve nested fields, except
	 * `recipe.params.envSelection`: when the patch provides it, the whole object
	 * is replaced (not merged), so switching EXPLICIT_ENV to INHERIT cannot leave
	 * a stale `envName` behind. `envSelection` outside `recipe.params` is rejected.
	 * Returns the document sent, to compare with a readback.
	 */
	async update(
		recipeName: string,
		data: Record<string, unknown>,
		projectKey?: string,
	): Promise<Record<string, unknown>> {
		const enc = this.enc(projectKey,);
		const rnEnc = encodeURIComponent(recipeName,);
		const current = await this.client.get<Record<string, unknown>>(
			`/public/api/projects/${enc}/recipes/${rnEnc}`,
		);
		if (!asRecord(current.recipe,)) {
			throw new ClientValidationError(
				`Recipe "${recipeName}" was not found or returned an empty definition.`,
				"validation_failed",
			);
		}
		const merged = buildRecipeUpdate(current, data,);
		await this.client.put<Record<string, unknown>>(
			`/public/api/projects/${enc}/recipes/${rnEnc}`,
			merged,
		);
		return merged;
	}

	/** Replace a full recipe API document. */
	async replace(
		recipeName: string,
		document: Record<string, unknown>,
		projectKey?: string,
	): Promise<void> {
		const enc = this.enc(projectKey,);
		const rnEnc = encodeURIComponent(recipeName,);
		await this.client.put<Record<string, unknown>>(
			`/public/api/projects/${enc}/recipes/${rnEnc}`,
			document,
		);
	}

	/** Clone recipe graph/settings and optionally clone a dataset output. */
	async clone(sourceName: string, opts: RecipeCloneOptions,): Promise<RecipeCloneResult> {
		const pk = this.resolveProjectKey(opts.projectKey,);
		const source = await this.get(sourceName, { includePayload: true, projectKey: pk, },);
		const outputRewrites: Record<string, string> = {};
		if (opts.outputRewrites) Object.assign(outputRewrites, opts.outputRewrites,);
		if (opts.outputDataset !== undefined) {
			const outputs = recipeOutputItems(source.recipe,).filter((item,) =>
				item.type !== "MANAGED_FOLDER",
			);
			if (outputs.length !== 1 && Object.keys(outputRewrites,).length === 0) {
				throw new ClientValidationError(
					`Recipe "${sourceName}" has ${outputs.length} dataset outputs; pass explicit outputRewrites instead of outputDataset.`,
					"validation_failed",
				);
			}
			if (outputs[0]) outputRewrites[outputs[0].ref] = opts.outputDataset;
		}
		const inputRewrites: Record<string, string> = {};
		if (opts.inputRewrites) Object.assign(inputRewrites, opts.inputRewrites,);
		const graphRewrites: Record<string, string> = { ...inputRewrites, ...outputRewrites, };
		const payloadRewrites: Record<string, string> = { ...graphRewrites, };
		if (opts.payloadRewrites) Object.assign(payloadRewrites, opts.payloadRewrites,);
		if (
			opts.copyOutputSettings === true
			&& Object.keys(outputRewrites,).length > 1
			&& (opts.outputPath !== undefined || opts.metastoreTableName !== undefined)
		) {
			throw new ClientValidationError(
				"Cannot reuse --path or --metastore-table for multiple cloned output datasets; pass per-output settings in a separate step.",
				"validation_failed",
			);
		}
		const payloadTextRewrites: Record<string, string> = {};
		if (opts.payloadTextRewrites) Object.assign(payloadTextRewrites, opts.payloadTextRewrites,);
		const recipe = cloneRecipeDefinition(source.recipe, opts.name, pk, graphRewrites,);
		const payload = rewritePayload(
			source.payload,
			payloadRewrites,
			payloadTextRewrites,
			opts.recipeType ?? source.recipe.type,
		);
		const copiedOutputDatasets: string[] = [];
		if (opts.copyOutputSettings) {
			for (const [from, to,] of Object.entries(outputRewrites,)) {
				await this.client.datasets.clone(from, to, {
					projectKey: pk,
					path: opts.outputPath,
					metastoreTableName: opts.metastoreTableName,
				},);
				copiedOutputDatasets.push(to,);
			}
		}
		const rnEnc = encodeURIComponent(opts.name,);
		await this.client.post<Record<string, unknown>>(
			`/public/api/projects/${encodeURIComponent(pk,)}/recipes/`,
			{
				recipePrototype: recipe,
				creationSettings: payload !== undefined ? { script: payload, } : {},
			},
		);
		await this.client.put<Record<string, unknown>>(
			`/public/api/projects/${encodeURIComponent(pk,)}/recipes/${rnEnc}`,
			{ recipe, ...(payload !== undefined ? { payload, } : {}), },
		);
		return {
			sourceRecipeName: sourceName,
			recipeName: opts.name,
			projectKey: pk,
			outputRewrites,
			inputRewrites,
			payloadRewrites,
			payloadTextRewrites,
			copiedOutputDatasets,
		};
	}

	/**
		* Download a recipe code payload to a local file.

		* Returns the path to the written file.
		*/
	async downloadCode(
		recipeName: string,
		opts?: { outputPath?: string; projectKey?: string; },
	): Promise<string> {
		const result = await this.get(recipeName, {
			includePayload: true,
			projectKey: opts?.projectKey,
		},);
		if (!result.payload) throw missingPayloadError(recipeName, result.recipe.type,);
		const safeRecipeName = sanitizeFileName(recipeName, "recipe",);
		const filePath = opts?.outputPath ?? resolve(
			process.cwd(),
			`${safeRecipeName}${inferRecipeCodeExtension(result.recipe.type,)}`,
		);
		await writeResponseToFile(filePath, new Response(result.payload,), "preserve",);
		return filePath;
	}

	/** Get only the code payload of a recipe as a raw string. */
	async getPayload(
		recipeName: string,
		opts?: { projectKey?: string; },
	): Promise<string> {
		const result = await this.get(recipeName, {
			includePayload: true,
			projectKey: opts?.projectKey,
		},);
		if (!result.payload) throw missingPayloadError(recipeName, result.recipe.type,);
		return result.payload;
	}

	/** Replace only the code payload of a recipe. */
	async setPayload(
		recipeName: string,
		payload: string,
		opts?: { projectKey?: string; },
	): Promise<void> {
		const current = await this.get(recipeName, {
			includePayload: true,
			projectKey: opts?.projectKey,
		},);
		const enc = this.enc(opts?.projectKey,);
		const rnEnc = encodeURIComponent(recipeName,);
		await this.client.put(`/public/api/projects/${enc}/recipes/${rnEnc}`, {
			...current,
			payload,
		},);
	}

	/** Delete a recipe. */
	async delete(recipeName: string, projectKey?: string,): Promise<void> {
		const enc = this.enc(projectKey,);
		const rnEnc = encodeURIComponent(recipeName,);
		await this.client.del(`/public/api/projects/${enc}/recipes/${rnEnc}`,);
	}

	/**
	 * Download a recipe definition as a JSON file.
	 * Returns the path to the written file.
	 */
	async download(
		recipeName: string,
		opts?: { outputPath?: string; projectKey?: string; },
	): Promise<string> {
		const enc = this.enc(opts?.projectKey,);
		const rnEnc = encodeURIComponent(recipeName,);
		const recipe = await this.client.get<Record<string, unknown>>(
			`/public/api/projects/${enc}/recipes/${rnEnc}`,
		);
		const safeRecipeName = sanitizeFileName(recipeName, "recipe",);
		const filePath = opts?.outputPath ?? resolve(process.cwd(), `${safeRecipeName}.json`,);
		await writeResponseToFile(
			filePath,
			new Response(JSON.stringify(recipe, null, 2,),),
			"preserve",
		);
		return filePath;
	}
}
