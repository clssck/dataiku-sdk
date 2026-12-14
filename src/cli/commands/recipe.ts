import { join, } from "node:path";
import type { DataikuClient, } from "../../client.js";
import { ClientValidationError, DataikuError, } from "../../errors.js";
import {
	FUZZY_DISTANCE_OPTIONS,
	recipeCreateWarnings,
	recipeOutputSchemaIsComputable,
	schemaUpdateComputableId,
	schemaUpdateIsPending,
} from "../../resources/recipe-create.js";
import {
	canonicalRecipeType,
	type DroppedRecipeField,
	droppedRecipeFields,
	DSS_RECIPE_TYPES,
	jsonObjectPayload,
	newRecipeIssues,
	RECIPE_PAYLOAD_SHAPES,
	recipeDefinitionIssues,
	recipeIssuesError,
	type RecipePayloadIssue,
	recipePayloadIssues,
} from "../../resources/recipe-payload-checks.js";
import { buildRecipeUpdate, } from "../../resources/recipes.js";
import type { BuildMode, } from "../../schemas.js";
import { asRecord, } from "../../utils/records.js";
import {
	jobLogFilterFromFlag,
	jsonInput,
	maxLogLinesFromFlags,
	normalizeLineEndings,
	num,
	readTextFile,
	recipeInputDatasetsFromFlags,
	requiredJsonInput,
	requiredStringFlag,
	rewritePairsFromFlags,
	sha256Hex,
	splitCsvFlag,
	stableHash,
} from "../coerce.js";
import { executionMode, } from "../flags.js";
import { moveCreatedItemsToZone, resolveFlowZoneIdFromFlags, } from "../helpers/flow-zone.js";
import { warnIfBuiltDatasetHasNoColumns, withWaitResume, } from "../helpers/job.js";
import {
	ensureRecipeBackupDir,
	readRecipeBackup,
	recipeBackupDocument,
	recipeBackupPath,
	recipeCodeEnv,
	recipeGraph,
	recipeInputItemRef,
	recipePayloadValue,
	recipeRoleInputItems,
	recipeRunShouldWait,
	writeRecipeBackup,
} from "../helpers/recipe.js";
import { encodedProjectEndpoint, enqueueCliWarning, readIfExists, skipResult, } from "../output.js";
import { isCommandSafeId, } from "../result-shapes.js";
import { commandUsage, withUsage, } from "../syntax.js";
import type { CommandMeta, } from "../types.js";
import { requireArgs, UsageError, } from "../usage.js";

/** Read a local recipe file before any DSS request, mapping read failures to usage validation. */
async function readRecipeFile(filePath: string, flagName: string,): Promise<string> {
	try {
		return await readTextFile(filePath,);
	} catch (error) {
		const reason = error instanceof Error ? error.message : String(error,);
		throw new UsageError(
			`Could not read ${flagName} ${filePath}: ${reason}.`,
			"not_found",
			"Verify the file path and that it is readable.",
		);
	}
}

/** Read a set-payload backup file before any DSS request, mapping read failures to usage validation. */
function readRecipeBackupFile(backupPath: string,): Record<string, unknown> {
	try {
		return readRecipeBackup(backupPath,);
	} catch (error) {
		const reason = error instanceof Error ? error.message : String(error,);
		throw new UsageError(
			`Could not read --backup ${backupPath}: ${reason}.`,
			"not_found",
			"Verify the backup file path and that it is readable.",
		);
	}
}

/** One exact text replacement in the current payload (`set-payload --old/--new`). */
interface RecipePayloadEdit {
	old: string;
	new: string;
	all: boolean;
}

/**
 * The `set-payload --old/--new` edit, validated before any DSS request; undefined
 * when `--file` is the source. Shared by the handler and `--plan`.
 */
export function recipePayloadEditFromFlags(
	f: Record<string, string | boolean>,
): RecipePayloadEdit | undefined {
	const file = f["file"];
	const oldText = f["old"];
	const newText = f["new"];
	if (typeof file === "string" && file.length > 0) {
		if (oldText !== undefined || newText !== undefined || f["all"] === true) {
			throw new UsageError(
				"--file replaces the whole payload and --old/--new/--all edit the current one: pass one or the other.",
				"conflicting_input_sources",
			);
		}
		return undefined;
	}
	if (typeof oldText !== "string" || typeof newText !== "string") {
		throw new UsageError(
			`--file is required, or --old with --new to edit the current payload. Usage: ${
				commandUsage("recipe", "set-payload",)
			}`,
			"missing_required_flag",
		);
	}
	if (oldText.length === 0) throw new UsageError("--old must not be empty.", "invalid_flag_value",);
	if (oldText === newText) {
		throw new UsageError("--old and --new are identical: nothing to change.", "invalid_flag_value",);
	}
	return { old: oldText, new: newText, all: f["all"] === true, };
}

/** Resolve the `set-payload` input: the edit, or the content of `--file`. */
async function recipePayloadSource(
	f: Record<string, string | boolean>,
): Promise<RecipePayloadEdit | { file: string; content: string; }> {
	const edit = recipePayloadEditFromFlags(f,);
	if (edit) return edit;
	const file = f["file"] as string;
	return { file, content: await readRecipeFile(file, "--file",), };
}

function countOccurrences(text: string, needle: string,): number {
	let count = 0;
	for (
		let index = text.indexOf(needle,);
		index !== -1;
		index = text.indexOf(needle, index + needle.length,)
	) count++;
	return count;
}

/**
 * Replace exact text in a recipe payload. The text must occur once unless
 * `all` is set, so an edit never lands somewhere the caller did not look. A
 * payload stored with CRLF line endings also matches multi-line text given with LF.
 */
function replacePayloadText(
	recipeName: string,
	payload: string,
	edit: { old: string; new: string; all: boolean; },
): { content: string; origin: { replacements: number; }; } {
	let oldText = edit.old;
	let newText = edit.new;
	let replacements = countOccurrences(payload, oldText,);
	if (replacements === 0 && payload.includes("\r\n",) && oldText.includes("\n",)) {
		oldText = normalizeLineEndings(oldText,).replaceAll("\n", "\r\n",);
		newText = normalizeLineEndings(newText,).replaceAll("\n", "\r\n",);
		replacements = countOccurrences(payload, oldText,);
	}
	if (replacements === 0) {
		throw new UsageError(
			`--old text does not occur in the payload of recipe ${recipeName}.`,
			"not_found",
			"Copy the exact text, indentation included, from `dss recipe cat`.",
		);
	}
	if (replacements > 1 && !edit.all) {
		throw new UsageError(
			`--old text occurs ${replacements} times in the payload of recipe ${recipeName}.`,
			"validation_failed",
			"Extend --old with surrounding text until it is unique, or pass --all to replace every occurrence.",
		);
	}
	// A replacer function keeps `$&`-style sequences in the new text literal.
	return { content: payload.replaceAll(oldText, () => newText,), origin: { replacements, }, };
}

/**
 * DSS does not recompute visual-recipe output schemas when the recipe is
 * saved, and a build against a stale or empty output schema "succeeds" with
 * the wrong columns. Around a payload write: outputs whose schema matched the
 * DSS-computed one before the write (DSS-derived) or is empty get the newly
 * computed schema; outputs whose schema had been hand-edited are left alone
 * and reported in a warning.
 */
async function writeKeepingDerivedOutputSchemas(
	c: DataikuClient,
	recipeName: string,
	recipeType: unknown,
	projectKey: string | undefined,
	write: () => Promise<void>,
): Promise<{ outputSchemaUpdated?: string[]; outputSchemaComputedAtBuild?: boolean; }> {
	if (typeof recipeType !== "string" || !recipeOutputSchemaIsComputable(recipeType,)) {
		await write();
		return {};
	}
	if (recipeType === "pivot") {
		// Pivot output columns come from the pivoted values read at build time:
		// DSS refuses to compute them from the settings alone.
		await write();
		return { outputSchemaComputedAtBuild: true, };
	}
	const derivedOutputs = await c.recipes.computeSchemaUpdates(recipeName, projectKey,).then(
		(before,) =>
			before.computables.filter((computable,) => !schemaUpdateIsPending(computable,),).map(
				schemaUpdateComputableId,
			),
		// Unknown before-state: only empty schemas are safe to fill.
		(error: unknown,) => {
			if (error instanceof DataikuError) return [];
			throw error;
		},
	);
	await write();
	try {
		const result = await c.recipes.updateSchema(recipeName, { projectKey, derivedOutputs, },);
		if (result.pending.length > 0) {
			enqueueCliWarning({
				code: "recipe_output_schema_outdated",
				recipe: recipeName,
				outputs: result.pending,
				hint:
					`These outputs have an edited schema that differs from the DSS-computed one. Run dss recipe update-schema ${recipeName} to replace it, or build with --auto-update-schema.`,
			},);
		}
		return result.updated.length > 0 ? { outputSchemaUpdated: result.updated, } : {};
	} catch (error) {
		if (!(error instanceof DataikuError)) throw error;
		enqueueCliWarning({
			code: "recipe_output_schema_not_computed",
			recipe: recipeName,
			error: error.message.split("\n",)[0],
			hint: `Fix the recipe settings, then run dss recipe update-schema ${recipeName}.`,
		},);
		return {};
	}
}

/**
 * Payload and definition fields a write would introduce that DSS ignores or
 * fails on at build time (DSS stores visual payloads verbatim, so the write
 * itself never reports them). Issues the current recipe already has do not
 * block an unrelated edit. Throws before any write unless `force`.
 */
function checkedRecipeIssues(
	recipeName: string,
	next: { recipe: Record<string, unknown>; payload?: string; },
	current: { recipe: Record<string, unknown>; payload?: string; },
	force: boolean,
): RecipePayloadIssue[] {
	const issues = newRecipeIssues(recipeIssues(next,), recipeIssues(current,),);
	if (issues.length > 0 && !force) throw recipeIssuesError(recipeName, issues,);
	return issues;
}

function recipeIssues(
	recipe: { recipe: Record<string, unknown>; payload?: string; },
): RecipePayloadIssue[] {
	return [
		...recipePayloadIssues(
			typeof recipe.recipe.type === "string" ? recipe.recipe.type : "",
			recipe.payload,
			recipe.recipe,
		),
		...recipeDefinitionIssues(recipe.recipe,),
	];
}

/** Server-maintained recipe fields a write is expected to change. */
const READBACK_IGNORED_PATHS: ReadonlySet<string> = new Set([
	"recipe.versionTag",
	"recipe.creationTag",
],);

/**
 * Read the recipe back after a write and report the sent definition fields,
 * top-level document fields (DSS keeps only `recipe` and `payload`), and JSON
 * payload fields DSS dropped or changed: DSS discards unknown fields without an error.
 */
async function recipeFieldsDropped(
	c: DataikuClient,
	recipeName: string,
	projectKey: string | undefined,
	sent: Record<string, unknown>,
): Promise<Array<Pick<DroppedRecipeField, "path" | "change"> & { sent?: unknown; }>> {
	const stored = await c.recipes.get(recipeName, { projectKey, includePayload: true, },);
	const sentPayload = jsonObjectPayload(sent.payload,);
	const storedPayload = jsonObjectPayload(stored.payload,);
	const sentTopLevel = Object.fromEntries(
		Object.entries(sent,).filter(([key,],) => key !== "recipe" && key !== "payload",),
	);
	const dropped = [
		...droppedRecipeFields(sentTopLevel, stored,),
		...droppedRecipeFields(sent.recipe, stored.recipe, READBACK_IGNORED_PATHS, "recipe",),
		...(sentPayload
			? droppedRecipeFields(sentPayload, storedPayload ?? {}, new Set(), "payload",)
			: []),
	].map(({ path, change, sent: value, },) => {
		const text = JSON.stringify(value,);
		return { path, change, ...(text !== undefined && text.length <= 200 ? { sent: value, } : {}), };
	},);
	if (dropped.length > 0) {
		enqueueCliWarning({
			code: "recipe_fields_dropped",
			recipe: recipeName,
			fields: dropped.slice(0, 20,).map(({ path, change, },) => ({ path, change, }),),
			hint:
				"DSS did not keep these fields as sent: check their names and shapes (`dss recipe list-types` lists the per-type fields), then write them again.",
		},);
	}
	return dropped;
}

function formatLineDiff(
	remoteName: string,
	localPath: string,
	remoteContent: string,
	localContent: string,
): string {
	// Line-ending differences are not content differences: compare and split on
	// CRLF-normalized text, mirroring assert-unchanged's normalized payload hash.
	const normalizedLocal = normalizeLineEndings(localContent,);
	const normalizedRemote = normalizeLineEndings(remoteContent,);
	if (normalizedLocal === normalizedRemote) {
		return "No differences.";
	}

	const localLines = normalizedLocal.split("\n",);
	const remoteLines = normalizedRemote.split("\n",);
	const lines: string[] = [`--- remote:${remoteName}`, `+++ local:${localPath}`, "",];
	const maxLen = Math.max(localLines.length, remoteLines.length,);

	for (let i = 0; i < maxLen; i++) {
		const remoteLine = remoteLines[i];
		const localLine = localLines[i];
		if (remoteLine === localLine) continue;

		if (remoteLine !== undefined && localLine !== undefined) {
			lines.push(`@@ line ${String(i + 1,)} @@`,);
			lines.push(`- ${remoteLine}`,);
			lines.push(`+ ${localLine}`,);
			continue;
		}

		if (remoteLine !== undefined) {
			lines.push(`- ${remoteLine}`,);
			continue;
		}

		lines.push(`+ ${localLine}`,);
	}

	return lines.join("\n",);
}

const PREPARE_STEP_FLAGS: Record<string, string> = {
	"rename": "rename",
	"fill-empty": "fillEmpty",
	"formula": "formula",
	"filter": "filter",
	"drop-columns": "dropColumns",
	"keep-columns": "keepColumns",
};

/** Queue the stderr warnings for `recipe create` options (also used by `--plan` and `--dry-run`). */
export function enqueueRecipeCreateWarnings(
	options: Parameters<typeof recipeCreateWarnings>[0],
): void {
	for (const warning of recipeCreateWarnings(options,)) enqueueCliWarning(warning,);
}

/**
 * Why a shell recipe's run left `output` without columns: stdout is not piped
 * to it (pipeOut), or it is but autoInferSchema is off and the output has no
 * schema (DSS's default for a new shell recipe). Undefined for other recipes.
 */
function shellEmptyOutputHint(
	recipeName: string,
	output: string,
	recipe: Record<string, unknown> | undefined,
): string | undefined {
	if (recipe?.type !== "shell") return undefined;
	const params = asRecord(recipe.params,) ?? {};
	const commandSafe = isCommandSafeId(recipeName,) && isCommandSafeId(output,);
	if (params.pipeOut !== output) {
		const piped = typeof params.pipeOut === "string" && params.pipeOut !== "";
		return `The run succeeded but ${output} has no columns: shell recipe ${recipeName} does not pipe its stdout to it (recipe.params.pipeOut is ${
			piped ? `"${String(params.pipeOut,)}"` : "unset"
		}).${
			commandSafe && !piped
				? ` Set it: dss recipe update ${recipeName} --data '{"recipe":{"params":{"pipeOut":"${output}"}}}', then run again.`
				: ""
		}`;
	}
	if (params.autoInferSchema === true) return undefined;
	return `The run succeeded but ${output} has no columns: shell recipe ${recipeName} has autoInferSchema false and ${output} has no schema, so DSS wrote no data.${
		commandSafe
			? ` Infer it from stdout: dss recipe update ${recipeName} --data '{"recipe":{"params":{"autoInferSchema":true}}}' (or set the ${output} schema), then run again.`
			: " Set recipe.params.autoInferSchema to true (or set the output schema), then run again."
	}`;
}

/**
 * `recipe create --build`: build every output of the new recipe in one job and
 * wait, recursively so the outputs of recipes created just before are built
 * too. The recipe exists by now, so a build that cannot be started or followed
 * is reported in the result (`success: false`, `error`) rather than thrown.
 */
async function buildCreatedOutputs(
	c: DataikuClient,
	outputs: string[],
	timeoutMs: number | undefined,
	projectKey: string | undefined,
) {
	try {
		const result = withWaitResume(
			await c.jobs.buildAndWaitOutputs(
				outputs.map((id,) => ({ id, type: "DATASET" as const, }),),
				{ buildMode: "RECURSIVE_BUILD", summary: true, timeoutMs, projectKey, },
			),
			projectKey,
		);
		for (const output of outputs) {
			await warnIfBuiltDatasetHasNoColumns(c, output, "DATASET", result.success, projectKey,);
		}
		return outputs.length > 1 ? { ...result, outputs, } : result;
	} catch (error) {
		if (!(error instanceof DataikuError || error instanceof ClientValidationError)) throw error;
		return { success: false, error: error.message.split("\n",)[0], };
	}
}

/** Maps `recipe create` flags to SDK options; shared by the handler and `--plan`. */
export function recipeCreateOptionsFromFlags(f: Record<string, string | boolean>,) {
	const type = f["type"] as string;
	if (!type) {
		throw new UsageError(
			`--type is required. Usage: ${commandUsage("recipe", "create",)}`,
		);
	}
	// Unknown types fail before any request (and before --dry-run/--if-not-exists reads).
	canonicalRecipeType(type,);
	const [outputDataset, ...extraOutputDatasets] = typeof f["output"] === "string"
		? splitCsvFlag(f["output"],)
		: [];
	const outputFolder = f["output-folder"] as string | undefined;
	if (outputDataset && outputFolder) {
		throw new UsageError("--output and --output-folder are mutually exclusive.",);
	}
	if (!outputDataset && !outputFolder) {
		throw new UsageError(
			`--output or --output-folder is required. Usage: ${commandUsage("recipe", "create",)}`,
		);
	}
	if (outputFolder && !f["output-connection"]) {
		throw new UsageError("--output-connection is required when using --output-folder.",);
	}
	if (f["build"] === true && !outputDataset) {
		throw new UsageError(
			"--build builds the --output dataset; it does not apply to --output-folder.",
		);
	}
	if (f["build"] !== true && f["timeout"] !== undefined) {
		throw new UsageError("--timeout is the wait limit of --build; pass --build.",);
	}
	const name = f["name"] as string | undefined;
	const pk = f["project-key"] as string | undefined;
	const inputDatasets = recipeInputDatasetsFromFlags(f,);
	const joinColumns = splitCsvFlag(f["join-on"],);
	const fuzzyColumns = splitCsvFlag(f["fuzzy-on"],);
	const rawFuzzyDistance = f["fuzzy-distance"];
	let fuzzyDistance: string | undefined;
	if (typeof rawFuzzyDistance === "string") {
		const normalized = rawFuzzyDistance.trim().toUpperCase();
		if (!(FUZZY_DISTANCE_OPTIONS as readonly string[]).includes(normalized,)) {
			throw new UsageError(
				`--fuzzy-distance must be one of ${FUZZY_DISTANCE_OPTIONS.join(", ",)}.`,
				"invalid_enum",
				"DSS stores DAMERAU_LEVENSHTEIN as LEVENSHTEIN (its only edit distance, labeled Damerau-Levenshtein in the UI).",
			);
		}
		fuzzyDistance = normalized;
	}
	const fuzzyThreshold = num(f["fuzzy-threshold"], "--fuzzy-threshold",);
	// Prepare option groups run in the order their flags were typed (object keys keep first-use order).
	const stepOrder = Object.keys(f,).flatMap((flag,) => {
		const kind = Object.hasOwn(PREPARE_STEP_FLAGS, flag,) ? PREPARE_STEP_FLAGS[flag] : undefined;
		return kind ? [kind,] : [];
	},);
	const payload = {
		type,
		name,
		inputDatasets,
		outputDataset,
		...(extraOutputDatasets.length > 0 ? { extraOutputDatasets, } : {}),
		outputFolder,
		outputConnection: f["output-connection"] as string | undefined,
		...(joinColumns.length > 0 ? { joinOn: joinColumns, } : {}),
		...(typeof f["join-type"] === "string" ? { joinType: f["join-type"], } : {}),
		...(fuzzyColumns.length > 0 ? { fuzzyOn: fuzzyColumns, } : {}),
		...(fuzzyDistance ? { fuzzyDistance, } : {}),
		...(fuzzyThreshold !== undefined ? { fuzzyThreshold, } : {}),
		fuzzyNormalize: f["normalize"] === true,
		...csvOption("groupBy", f["group-by"],),
		...csvOption("pivotOn", f["pivot-on"],),
		...(typeof f["pivot-values"] === "string" ? { pivotValues: f["pivot-values"], } : {}),
		...csvOption("aggregate", f["aggregate"],),
		...(typeof f["order-by"] === "string" ? { orderBy: f["order-by"], } : {}),
		...csvOption("rename", f["rename"],),
		...csvOption("fillEmpty", f["fill-empty"],),
		...(typeof f["formula"] === "string" ? { formula: f["formula"], } : {}),
		...(typeof f["filter"] === "string" ? { filter: f["filter"], } : {}),
		...csvOption("dropColumns", f["drop-columns"],),
		...csvOption("keepColumns", f["keep-columns"],),
		...(stepOrder.length > 0 ? { stepOrder, } : {}),
		projectKey: pk,
	};
	return payload;
}

function csvOption<K extends string,>(
	key: K,
	value: string | boolean | undefined,
): Partial<Record<K, string[]>> {
	const items = splitCsvFlag(value,);
	return items.length > 0 ? { [key]: items, } as Partial<Record<K, string[]>> : {};
}

/** Recipe types and payload field shapes: static, so `list-types` never needs DSS or credentials. */
function listRecipeTypes() {
	return {
		types: ["prepare", ...DSS_RECIPE_TYPES,],
		pluginTypes: "CustomCode_<pluginRecipeId>",
		payloadShapes: RECIPE_PAYLOAD_SHAPES,
	};
}

export const recipeCommands: Record<string, CommandMeta> = withUsage("recipe", {
	list: {
		handler: (c, _a, f,) => c.recipes.list(f["project-key"] as string | undefined,),
		description: "List all recipes in a project.",
		examples: ["dss recipe list",],
	},
	"list-types": {
		handler: async () => listRecipeTypes(),
		localHandler: async () => listRecipeTypes(),
		description:
			"List the recipe types recipe create accepts (no DSS request) and the payload fields DSS reads for window, topn, grouping, pivot, split, join/fuzzyjoin and shell.",
		examples: ["dss recipe list-types",],
	},
	metadata: {
		handler: (c, a, f,) => {
			requireArgs(a, 1, commandUsage("recipe", "metadata",),);
			return c.recipes.metadata(a[0], {
				projectKey: f["project-key"] as string | undefined,
			},);
		},
		description: "Get recipe metadata (label, description, tags, custom fields).",
		examples: ["dss recipe metadata compute_orders",],
	},
	"metadata-set": {
		handler: async (c, a, f,) => {
			const usage = commandUsage("recipe", "metadata-set",);
			requireArgs(a, 1, usage,);
			const metadata = requiredJsonInput(
				f,
				"--data, --data-file, or --stdin is required (full metadata object).",
			);
			const pk = f["project-key"] as string | undefined;
			if (executionMode(f,).dryRun) {
				return {
					dryRun: true,
					action: "metadata-set",
					resource: "recipe",
					name: a[0],
					next: metadata,
				};
			}
			await c.recipes.setMetadata(a[0], metadata, { projectKey: pk, },);
			return { updated: a[0], resource: "recipe", };
		},
		description:
			"Replace recipe metadata with a full object obtained from a previous metadata GET. Fields absent from the payload are removed.",
		examples: [
			'dss recipe metadata-set compute_orders --data \'{"label":"Orders"}\' --dry-run',
		],
	},
	get: {
		handler: (c, a, f,) => {
			requireArgs(a, 1, commandUsage("recipe", "get",),);
			return c.recipes.get(a[0], {
				includePayload: f["include-payload"] === true && f["no-payload"] !== true,
				projectKey: f["project-key"] as string | undefined,
			},);
		},
		description: "Get compact recipe settings unless --include-payload is set.",
		examples: [
			"dss recipe get compute_orders",
			"dss recipe get compute_orders --no-payload",
			"dss recipe get compute_orders --include-payload",
		],
	},
	"validate-graph": {
		handler: (c, a, f,) => {
			requireArgs(a, 1, commandUsage("recipe", "validate-graph",),);
			return c.recipes.validateGraph(a[0], {
				projectKey: f["project-key"] as string | undefined,
			},);
		},
		description: "Validate declared recipe input/output graph references before building.",
		examples: ["dss recipe validate-graph compute_orders",],
	},
	run: {
		handler: async (c, a, f,) => {
			requireArgs(a, 1, commandUsage("recipe", "run",),);
			const pk = f["project-key"] as string | undefined;
			const wait = recipeRunShouldWait(f,);
			const options = {
				buildMode: f["build-mode"] as BuildMode | undefined,
				includeLogs: f["include-logs"] === true,
				logFilter: jobLogFilterFromFlag(f["log-filter"],),
				maxLogLines: maxLogLinesFromFlags(f,),
				partition: f["partition"] as string | undefined,
				pollIntervalMs: num(f["poll-interval"], "--poll-interval",),
				projectKey: pk,
				timeoutMs: num(f["timeout"], "--timeout",),
				summary: f["summary"] === true,
				wait,
			};
			if (executionMode(f,).dryRun) {
				const outputs = await c.recipes.resolveRunOutputs(a[0], {
					partition: options.partition,
					projectKey: pk,
				},);
				return {
					dryRun: true,
					action: "run",
					resource: "recipe",
					recipe: a[0],
					outputs,
					...options,
					endpoint: encodedProjectEndpoint(c, pk, "/jobs/",),
					method: "POST",
				};
			}
			const result = await c.recipes.run(a[0], options,);
			if ("success" in result) {
				// Read the recipe only when an output came out empty, once.
				let definition: Promise<Record<string, unknown> | undefined> | undefined;
				for (const output of result.outputs) {
					await warnIfBuiltDatasetHasNoColumns(
						c,
						output.id,
						output.type ?? "DATASET",
						result.success,
						output.projectKey ?? pk,
						async () => {
							definition ??= c.recipes.get(a[0], { projectKey: pk, },).then(
								(stored,) => stored.recipe,
								(error: unknown,) => {
									if (error instanceof DataikuError) return undefined;
									throw error;
								},
							);
							return shellEmptyOutputHint(a[0], output.id, await definition,);
						},
					);
				}
			}
			return result;
		},
		description:
			"Run a recipe by resolving its outputs and submitting the correct dataset or managed-folder build job. --timeout defaults to 120000 ms and --poll-interval to 2000 ms. --summary adds logSummary; log `lines` only when the job did not succeed.",
		examples: [
			"dss recipe run compute_orders --wait",
			"dss recipe run compute_exports --include-logs --log-filter stdout --summary --timeout 600000",
			"dss recipe run compute_exports --dry-run",
		],
	},
	delete: {
		handler: async (c, a, f,) => {
			requireArgs(a, 1, commandUsage("recipe", "delete",),);
			const pk = f["project-key"] as string | undefined;
			if (executionMode(f,).dryRun || f["if-exists"] === true) {
				const current = await readIfExists(() =>
					c.recipes.get(a[0], { projectKey: pk, includePayload: true, },),
				);
				if (!current) return skipResult("recipe", a[0], "missing",);
				if (executionMode(f,).dryRun) {
					return { dryRun: true, action: "delete", resource: "recipe", name: a[0], current, };
				}
			}
			await c.recipes.delete(a[0], pk,);
			return { deleted: a[0], resource: "recipe", };
		},
		description: "Delete a recipe.",
		examples: ["dss recipe delete compute_orders", "dss recipe delete compute_orders --if-exists",],
	},
	download: {
		handler: (c, a, f,) => {
			requireArgs(a, 1, commandUsage("recipe", "download",),);
			return c.recipes.download(a[0], {
				outputPath: f["output"] as string | undefined,
				projectKey: f["project-key"] as string | undefined,
			},);
		},
		description: "Download recipe definition as JSON.",
		examples: [
			"dss recipe download compute_orders",
			"dss recipe download compute_orders -o recipe.json",
		],
	},
	"download-code": {
		handler: (c, a, f,) => {
			requireArgs(a, 1, commandUsage("recipe", "download-code",),);
			return c.recipes.downloadCode(a[0], {
				outputPath: f["output"] as string | undefined,
				projectKey: f["project-key"] as string | undefined,
			},);
		},
		description: "Download the code payload of a recipe.",
		examples: [
			"dss recipe download-code compute_orders",
			"dss recipe download-code compute_orders -o code.py",
		],
	},
	create: {
		handler: async (c, _a, f,) => {
			const payload = recipeCreateOptionsFromFlags(f,);
			enqueueRecipeCreateWarnings(payload,);
			const name = payload.name;
			const pk = payload.projectKey;
			const buildTimeoutMs = num(f["timeout"], "--timeout",);
			const outputDatasets = payload.outputDataset
				? [payload.outputDataset, ...(payload.extraOutputDatasets ?? []),]
				: [];
			const buildPreview = f["build"] === true
				? {
					build: {
						...(outputDatasets.length > 1
							? { targets: outputDatasets, }
							: { target: payload.outputDataset, }),
						buildMode: "RECURSIVE_BUILD",
						wait: true,
					},
				}
				: {};
			const zoneId = await resolveFlowZoneIdFromFlags(c, f, pk,);
			const zoneMove = zoneId && name
				? [{ objectId: name, objectType: "RECIPE" as const, },]
				: undefined;
			if ((f["if-not-exists"] === true || executionMode(f,).dryRun) && name) {
				const list = await c.recipes.list(pk,);
				const existing = list.find((r,) => r.name === name,);
				if (existing && f["if-not-exists"] === true && !executionMode(f,).dryRun) {
					return skipResult("recipe", name, "exists", { current: existing, },);
				}
				if (executionMode(f,).dryRun) {
					return {
						dryRun: true,
						action: "create",
						resource: "recipe",
						name,
						payload,
						...(zoneId ? { zoneId, zoneMove, } : {}),
						...buildPreview,
						...(existing ? { current: existing, } : {}),
					};
				}
			}
			if (executionMode(f,).dryRun) {
				return {
					dryRun: true,
					action: "create",
					resource: "recipe",
					payload,
					...(zoneId ? { zoneId, zoneMove, } : {}),
					...buildPreview,
				};
			}
			const created = await c.recipes.create(payload,);
			const createdName = created.recipeName;
			const moved = await moveCreatedItemsToZone(c, f, [{
				objectId: createdName,
				objectType: "RECIPE",
			},], pk,);
			if (created.requestedName) {
				// DSS appends _N when the requested name is taken; any other difference is DSS naming
				// the recipe itself. The public API has no recipe rename.
				const suffix = createdName.startsWith(`${created.requestedName}_`,)
					? createdName.slice(created.requestedName.length + 1,)
					: "";
				const nameTaken = /^\d+$/.test(suffix,);
				enqueueCliWarning({
					code: "recipe_renamed",
					requestedName: created.requestedName,
					recipe: createdName,
					reason: nameTaken ? "name_taken" : "dss_chose_name",
					...(isCommandSafeId(createdName,)
						? {
							hint: nameTaken
								? `A recipe named ${created.requestedName} already exists; use ${createdName} in follow-up commands.`
								: `DSS ignored the requested name; use ${createdName} in follow-up commands.`,
						}
						: {}),
				},);
			}
			if (created.outputSchemaUpdateError) {
				enqueueCliWarning({
					code: "recipe_output_schema_not_computed",
					recipe: createdName,
					error: created.outputSchemaUpdateError,
					...(isCommandSafeId(createdName,)
						? { hint: `Fix the recipe settings, then run dss recipe update-schema ${createdName}.`, }
						: {}),
				},);
			}
			if (created.buildable === false) {
				enqueueCliWarning({
					code: "recipe_not_buildable",
					recipe: createdName,
					issues: created.payloadIssues,
					...(isCommandSafeId(createdName,)
						? {
							hint:
								`The recipe was created, but a build would fail: set the listed payload fields with dss recipe set-payload ${createdName} (dss commands run --fields recipe.set-payload shows the shapes).`,
						}
						: {}),
				},);
			}
			// A visual recipe whose payload came from flags is ready to run: build it now with
			// --build, else point at the build (recursive, so outputs of recipes created just
			// before are built too). A multi-output recipe (split) builds all its outputs in
			// one job: `recipe run` does that.
			const result = { created: createdName, resource: "recipe", ...created, ...moved, };
			if (outputDatasets.length === 0) return result;
			const projectArgv = pk ? ["--project-key", pk,] : [];
			const buildArgv = outputDatasets.length > 1
				? [
					"dss",
					"recipe",
					"run",
					createdName,
					"--build-mode",
					"RECURSIVE_BUILD",
					"--wait",
					"--summary",
					...projectArgv,
				]
				: [
					"dss",
					"job",
					"build-and-wait",
					outputDatasets[0],
					"--build-mode",
					"RECURSIVE_BUILD",
					"--summary",
					...projectArgv,
				];
			if (f["build"] === true) {
				const build = await buildCreatedOutputs(c, outputDatasets, buildTimeoutMs, pk,);
				return { ...result, build, ...("error" in build ? { next: [buildArgv,], } : {}), };
			}
			return created.buildable !== false
					&& (created.payloadConfigured || created.joinConfigured || created.buildable === true)
				? { ...result, next: [buildArgv,], }
				: result;
		},
		description:
			"Create a recipe (types: recipe list-types); missing outputs become managed datasets on --output-connection. Join, grouping (keys plus given aggregates only), pivot and prepare payloads come from flags; split takes --output A,B. --build builds every output in one job and waits; else `next` is the build. buildable:false lists payloadIssues.",
		examples: [
			"dss recipe create --type python --input raw_orders,lookup --output orders_clean",
			"dss recipe create --type grouping --input orders --output orders_by_cat --group-by category --aggregate amount:sum+avg,name:first --order-by day --build",
			"dss recipe create --type pivot --input orders --output orders_wide --pivot-on category --group-by region --aggregate amount:sum --pivot-values TOP_N:10",
			"dss recipe create --type split --input orders --output orders_a,orders_b",
		],
	},
	clone: {
		handler: async (c, a, f,) => {
			const usage = commandUsage("recipe", "clone",);
			const fromFlag = typeof f["from"] === "string" ? f["from"].trim() : "";
			const sourceName = a[0] ?? fromFlag;
			if (!sourceName) {
				throw new UsageError(`Source recipe is required. Usage: ${usage}`, "missing_required_flag",);
			}
			if (a[0] && fromFlag && a[0] !== fromFlag) {
				throw new UsageError(
					"Positional source and --from must match when both are provided.",
					"invalid_enum",
				);
			}
			const pk = f["project-key"] as string | undefined;
			const toFlag = typeof f["to"] === "string" ? f["to"].trim() : "";
			const nameFlag = typeof f["name"] === "string" ? f["name"].trim() : "";
			const name = toFlag || nameFlag;
			if (!name) {
				throw new UsageError(`--name or --to is required. Usage: ${usage}`, "missing_required_flag",);
			}
			const inputRewrites = rewritePairsFromFlags(f, "replace-input",);
			const outputRewrites = rewritePairsFromFlags(f, "replace-output",);
			const payloadTextRewrites = rewritePairsFromFlags(f, "replace-payload-text",);
			const opts = {
				projectKey: pk,
				name,
				outputDataset: f["output"] as string | undefined,
				outputRewrites,
				inputRewrites,
				payloadTextRewrites,
				copyOutputSettings: f["copy-output-settings"] === true,
				outputPath: f["path"] as string | undefined,
				metastoreTableName: f["metastore-table"] as string | undefined,
			};
			const source = await c.recipes.get(sourceName, { includePayload: true, projectKey: pk, },);
			const outputItems = Object.values(
				(source.recipe.outputs ?? {}) as Record<
					string,
					{ items?: Array<{ ref?: string; type?: string; }>; }
				>,
			).flatMap((role,) => role.items ?? [],).filter((item,) => typeof item.ref === "string",);
			const plannedOutputRewrites = { ...outputRewrites, };
			if (opts.outputDataset !== undefined && outputItems.length === 1) {
				plannedOutputRewrites[outputItems[0].ref!] = opts.outputDataset;
			}
			if (
				opts.copyOutputSettings === true
				&& Object.keys(plannedOutputRewrites,).length > 1
				&& (opts.outputPath !== undefined || opts.metastoreTableName !== undefined)
			) {
				throw new UsageError(
					"Cannot reuse --path or --metastore-table for multiple cloned output datasets.",
					"invalid_enum",
				);
			}
			const zoneId = await resolveFlowZoneIdFromFlags(c, f, pk,);
			if (executionMode(f,).dryRun) {
				return {
					dryRun: true,
					action: "clone",
					resource: "recipe",
					source: sourceName,
					target: name,
					inputRewrites,
					outputRewrites: plannedOutputRewrites,
					copyOutputSettings: opts.copyOutputSettings,
					payloadTextRewrites,
					current: source,
					...(zoneId ? { zoneId, zoneMove: [{ objectId: name, objectType: "RECIPE", },], } : {}),
				};
			}
			const cloned = await c.recipes.clone(sourceName, opts,).catch((error: unknown,) => {
				if (
					!opts.copyOutputSettings
					&& error instanceof Error
					&& /need to create output dataset/i.test(error.message,)
				) {
					throw new UsageError(
						`Clone output dataset does not exist. Pass --copy-output-settings to clone the source output settings, or create the output dataset first. Usage: ${usage}`,
						"missing_required_flag",
					);
				}
				throw error;
			},);
			const moved = await moveCreatedItemsToZone(
				c,
				f,
				[{ objectId: name, objectType: "RECIPE", },],
				pk,
			);
			return { ...cloned, resource: "recipe", ...moved, };
		},
		description: "Clone a recipe graph/settings/payload into a separate experiment recipe.",
		examples: [
			"dss recipe clone compute_orders --name compute_orders_opt --output orders_opt --copy-output-settings --dry-run",
			"dss recipe clone compute_orders --name compute_orders_opt --output orders_opt --zone Experiments",
		],
	},
	diff: {
		handler: async (c, a, f,) => {
			requireArgs(a, 1, commandUsage("recipe", "diff",),);
			const filePath = f["file"] as string | undefined;
			if (!filePath) {
				throw new UsageError(`--file is required. Usage: ${commandUsage("recipe", "diff",)}`,);
			}
			// Read and validate the local file before any DSS request.
			const localContent = await readRecipeFile(filePath, "--file",);
			const result = await c.recipes.get(a[0], {
				includePayload: true,
				projectKey: f["project-key"] as string | undefined,
			},);
			if (!result.payload) {
				throw new ClientValidationError(
					`Recipe "${a[0]}" has no code payload to diff.`,
					"validation_failed",
				);
			}
			return formatLineDiff(a[0], filePath, result.payload, localContent,);
		},
		description: "Show differences between local file and remote recipe code.",
		examples: ["dss recipe diff compute_orders --file code.py",],
	},

	update: {
		handler: async (c, a, f,) => {
			requireArgs(a, 1, commandUsage("recipe", "update",),);
			const data = jsonInput(f,);
			if (!data) {
				throw new UsageError(
					`--data, --data-file, or --stdin is required. Usage: ${commandUsage("recipe", "update",)}`,
				);
			}
			const pk = f["project-key"] as string | undefined;
			const current = await c.recipes.get(a[0], { projectKey: pk, includePayload: true, },);
			const next = buildRecipeUpdate(current, data,);
			const payloadIssues = checkedRecipeIssues(
				a[0],
				{
					recipe: asRecord(next.recipe,) ?? {},
					payload: typeof next.payload === "string" ? next.payload : undefined,
				},
				current,
				f["force"] === true,
			);
			const issuesField = payloadIssues.length > 0 ? { payloadIssues, } : {};
			if (executionMode(f,).dryRun) {
				return {
					dryRun: true,
					action: "update",
					resource: "recipe",
					name: a[0],
					current,
					next,
					...issuesField,
				};
			}
			const sent = await c.recipes.update(a[0], data, pk,);
			const droppedFields = await recipeFieldsDropped(c, a[0], pk, sent,);
			return {
				updated: a[0],
				resource: "recipe",
				...issuesField,
				...(droppedFields.length > 0 ? { droppedFields, } : {}),
			};
		},
		description:
			"Update recipe settings via JSON merge. Nest definition fields under a top-level recipe key; top-level keys other than recipe and payload are rejected (DSS drops them). recipe.params.envSelection, when present, replaces the existing envSelection object (include envMode; no stale envName is kept). Fields DSS would ignore fail first unless --force; fields DSS dropped on write: droppedFields.",
		examples: [
			"dss recipe update compute_orders --data-file settings.json --dry-run",
			'dss recipe update compute_orders --data \'{"recipe":{"params":{"envSelection":{"envMode":"EXPLICIT_ENV","envName":"py311_env"}}}}\'',
			'dss recipe update compute_orders --data \'{"recipe":{"params":{"envSelection":{"envMode":"INHERIT"}}}}\'',
			"cat settings.json | dss recipe update compute_orders --stdin",
		],
	},
	"add-input": {
		handler: async (c, a, f,) => {
			requireArgs(
				a,
				2,
				commandUsage("recipe", "add-input",),
			);
			const role = (f["role"] as string | undefined) ?? "main";
			const pk = f["project-key"] as string | undefined;
			const { recipe, } = await c.recipes.get(a[0], { projectKey: pk, },);
			const items = recipeRoleInputItems(recipe, role,);
			const present = items.some((item,) => recipeInputItemRef(item,) === a[1],);
			if (present) {
				if (f["if-not-exists"] === true) {
					return skipResult("recipe", a[0], "exists", { dataset: a[1], role, },);
				}
				throw new UsageError(
					`Dataset "${a[1]}" is already a "${role}" input of recipe "${a[0]}".`,
					"validation_failed",
				);
			}
			const nextItems = [...items, { ref: a[1], deps: [], },];
			const inputs = nextItems.map(recipeInputItemRef,).filter((ref,): ref is string =>
				Boolean(ref,),
			);
			if (executionMode(f,).dryRun) {
				return {
					dryRun: true,
					action: "add-input",
					resource: "recipe",
					recipe: a[0],
					dataset: a[1],
					role,
					inputs,
				};
			}
			await c.recipes.update(
				a[0],
				{ recipe: { inputs: { [role]: { items: nextItems, }, }, }, },
				pk,
			);
			return { updated: a[0], resource: "recipe", action: "add-input", role, dataset: a[1], inputs, };
		},
		description:
			"Add a dataset as a recipe input by appending one item to the current inputs (no need to resend the whole list).",
		examples: [
			"dss recipe add-input compute_orders extra_lookup",
			"dss recipe add-input compute_orders extra_lookup --if-not-exists --dry-run",
		],
	},
	"remove-input": {
		handler: async (c, a, f,) => {
			requireArgs(
				a,
				2,
				commandUsage("recipe", "remove-input",),
			);
			const role = (f["role"] as string | undefined) ?? "main";
			const pk = f["project-key"] as string | undefined;
			const { recipe, } = await c.recipes.get(a[0], { projectKey: pk, },);
			const items = recipeRoleInputItems(recipe, role,);
			const present = items.some((item,) => recipeInputItemRef(item,) === a[1],);
			if (!present) {
				if (f["if-exists"] === true) {
					return skipResult("recipe", a[0], "missing", { dataset: a[1], role, },);
				}
				throw new UsageError(
					`Dataset "${a[1]}" is not a "${role}" input of recipe "${a[0]}".`,
					"validation_failed",
				);
			}
			const nextItems = items.filter((item,) => recipeInputItemRef(item,) !== a[1],);
			const inputs = nextItems.map(recipeInputItemRef,).filter((ref,): ref is string =>
				Boolean(ref,),
			);
			if (executionMode(f,).dryRun) {
				return {
					dryRun: true,
					action: "remove-input",
					resource: "recipe",
					recipe: a[0],
					dataset: a[1],
					role,
					inputs,
				};
			}
			await c.recipes.update(
				a[0],
				{ recipe: { inputs: { [role]: { items: nextItems, }, }, }, },
				pk,
			);
			return {
				updated: a[0],
				resource: "recipe",
				action: "remove-input",
				role,
				dataset: a[1],
				inputs,
			};
		},
		description:
			"Remove a dataset from a recipe's inputs by dropping one item from the current inputs.",
		examples: [
			"dss recipe remove-input compute_orders stale_lookup",
			"dss recipe remove-input compute_orders stale_lookup --if-exists --dry-run",
		],
	},
	"get-payload": {
		handler: async (c, a, f,) => {
			requireArgs(a, 1, commandUsage("recipe", "get-payload",),);
			const payload = await c.recipes.getPayload(a[0], {
				projectKey: f["project-key"] as string | undefined,
			},);
			if (typeof f["output"] === "string") {
				await Bun.write(f["output"], payload,);
				return f["output"];
			}
			return recipePayloadValue(payload,);
		},
		description:
			"Print the recipe payload: JSON of visual recipes as JSON, code as a string. --output writes the exact bytes for editing and set-payload.",
		examples: [
			"dss recipe get-payload compute_orders",
			"dss recipe get-payload compute_orders -o code.py",
		],
	},
	cat: {
		handler: async (c, a, f,) => {
			requireArgs(a, 1, commandUsage("recipe", "cat",),);
			return recipePayloadValue(
				await c.recipes.getPayload(a[0], { projectKey: f["project-key"] as string | undefined, },),
			);
		},
		description: "Print the recipe payload: JSON of visual recipes as JSON, code as a string.",
		examples: ["dss recipe cat compute_orders",],
	},
	"set-payload": {
		handler: async (c, a, f,) => {
			requireArgs(a, 1, commandUsage("recipe", "set-payload",),);
			const source = await recipePayloadSource(f,);
			const pk = f["project-key"] as string | undefined;
			const shouldBackup = f["no-backup"] !== true;
			const backupDir = shouldBackup
				? (f["backup-dir"] as string | undefined) ?? join(process.cwd(), ".dss-backups", "recipes",)
				: undefined;
			const backupPath = backupDir ? recipeBackupPath(a[0], backupDir,) : undefined;
			const current = await c.recipes.get(a[0], {
				projectKey: pk,
				includePayload: true,
			},);
			// The new payload and what produced it: the uploaded file, or the number of replacements made.
			const { content, origin, } = "file" in source
				? { content: source.content, origin: { file: source.file, }, }
				: replacePayloadText(a[0], current.payload ?? "", source,);
			const payloadIssues = checkedRecipeIssues(
				a[0],
				{ recipe: current.recipe, payload: content, },
				current,
				f["force"] === true,
			);
			const issuesField = payloadIssues.length > 0 ? { payloadIssues, } : {};
			if (executionMode(f,).dryRun) {
				return {
					dryRun: true,
					action: "set-payload",
					resource: "recipe",
					name: a[0],
					...origin,
					current,
					next: { ...current, payload: content, },
					...(backupPath ? { backupPath, } : {}),
					...issuesField,
				};
			}
			if (backupDir && backupPath) {
				ensureRecipeBackupDir(backupDir,);
				writeRecipeBackup(
					backupPath,
					`${JSON.stringify(recipeBackupDocument(a[0], pk, current,), null, 2,)}\n`,
				);
			}
			const next = { ...current, payload: content, };
			const schema = await writeKeepingDerivedOutputSchemas(
				c,
				a[0],
				current.recipe.type,
				pk,
				() => c.recipes.replace(a[0], next, pk,),
			);
			// DSS keeps visual payloads verbatim today; the readback proves it for JSON payloads.
			const droppedFields = jsonObjectPayload(content,)
				? await recipeFieldsDropped(c, a[0], pk, next,)
				: [];
			return {
				updated: a[0],
				resource: "recipe",
				...origin,
				backupCreated: backupPath !== undefined,
				...(backupPath ? { backupPath, } : {}),
				...schema,
				...issuesField,
				...(droppedFields.length > 0 ? { droppedFields, } : {}),
			};
		},
		description:
			"Replace recipe code from --file, or edit it in one call: --old TEXT --new TEXT (must occur once; --all: every occurrence). Backs up the recipe. Visual and SQL query recipes: outputs with an empty or DSS-computed schema get the computed schema (outputSchemaUpdated); hand-edited ones are kept (warning). Visual fields DSS ignores fail unless --force.",
		examples: [
			"dss recipe set-payload compute_orders --old amount_euro --new amount_eur",
			"dss recipe set-payload compute_orders --file code.py --dry-run",
		],
	},
	"update-schema": {
		handler: async (c, a, f,) => {
			requireArgs(a, 1, commandUsage("recipe", "update-schema",),);
			const dryRun = executionMode(f,).dryRun;
			const result = await c.recipes.updateSchema(a[0], {
				projectKey: f["project-key"] as string | undefined,
				dryRun,
			},);
			return dryRun
				? { dryRun: true, action: "update-schema", resource: "recipe", name: a[0], ...result, }
				: result;
		},
		description:
			"Propagate schema changes: write the output schemas DSS computes from a visual or SQL query recipe (the UI's Update schema; dataikuapi compute_schema_updates().apply()) to every output whose schema differs. --dry-run lists them under pending. Code recipes are rejected: their code sets the schema when it runs.",
		examples: [
			"dss recipe update-schema compute_orders_joined --dry-run",
			"dss recipe update-schema compute_orders_joined",
		],
	},
	restore: {
		handler: async (c, a, f,) => {
			const usage = commandUsage("recipe", "restore",);
			requireArgs(a, 1, usage,);
			const backupPath = requiredStringFlag(f, "backup", usage,);
			const backup = readRecipeBackupFile(backupPath,);
			const payload = typeof backup.payload === "string" ? backup.payload : "";
			const pk = f["project-key"] as string | undefined;
			const current = await c.recipes.get(a[0], { includePayload: true, projectKey: pk, },);
			const backupRecipe =
				backup.recipe && typeof backup.recipe === "object" && !Array.isArray(backup.recipe,)
					? backup.recipe as Record<string, unknown>
					: undefined;
			const restoredRecipe = backupRecipe
				? { ...backupRecipe, name: a[0], ...(pk ? { projectKey: pk, } : {}), }
				: undefined;
			const next = f["payload-only"] === true || !restoredRecipe
				? { ...current, payload, }
				: { ...current, recipe: restoredRecipe, payload, };
			if (executionMode(f,).dryRun) {
				return {
					dryRun: true,
					action: "restore",
					resource: "recipe",
					name: a[0],
					backupPath,
					current,
					next,
				};
			}
			await c.recipes.replace(a[0], next, pk,);
			return {
				restored: a[0],
				resource: "recipe",
				backupPath,
				payloadOnly: f["payload-only"] === true,
			};
		},
		description: "Restore a recipe from a set-payload backup.",
		examples: [
			"dss recipe restore compute_orders --backup .dss-backups/recipes/backup.recipe-backup.json --dry-run",
		],
	},
	"assert-unchanged": {
		handler: async (c, a, f,) => {
			const usage = commandUsage("recipe", "assert-unchanged",);
			requireArgs(a, 1, usage,);
			const backupPath = requiredStringFlag(f, "since", usage,);
			const backup = readRecipeBackupFile(backupPath,);
			const current = await c.recipes.get(a[0], {
				includePayload: true,
				projectKey: f["project-key"] as string | undefined,
			},);
			const payloadHash = sha256Hex(current.payload ?? "",);
			const normalizedPayloadHash = sha256Hex(normalizeLineEndings(current.payload ?? "",),);
			const expectedPayloadHash = typeof backup.payloadHash === "string"
				? backup.payloadHash
				: undefined;
			const expectedNormalizedPayloadHash = typeof backup.normalizedPayloadHash === "string"
				? backup.normalizedPayloadHash
				: typeof backup.payload === "string"
				? sha256Hex(normalizeLineEndings(backup.payload,),)
				: undefined;
			const checks = [
				{
					name: "payload",
					expected: expectedPayloadHash,
					actual: payloadHash,
					unchanged: expectedPayloadHash === payloadHash
						|| (
							expectedNormalizedPayloadHash !== undefined
							&& expectedNormalizedPayloadHash === normalizedPayloadHash
						),
					normalizedExpected: expectedNormalizedPayloadHash,
					normalizedActual: normalizedPayloadHash,
				},
				{
					name: "graph",
					expected: backup.graphHash,
					actual: stableHash(recipeGraph(current.recipe,),),
					unchanged: backup.graphHash === stableHash(recipeGraph(current.recipe,),),
				},
				{
					name: "codeEnv",
					expected: backup.codeEnvHash,
					actual: stableHash(recipeCodeEnv(current.recipe,),),
					unchanged: backup.codeEnvHash === stableHash(recipeCodeEnv(current.recipe,),),
				},
			].filter((check,) => typeof check.expected === "string",);
			const failures = checks.filter((check,) => !check.unchanged,);
			return {
				unchanged: failures.length === 0,
				resource: "recipe",
				name: a[0],
				backupPath,
				checks,
				failures,
			};
		},
		description: "Compare current recipe payload, graph, and code env against a backup.",
		examples: [
			"dss recipe assert-unchanged compute_orders --since .dss-backups/recipes/backup.recipe-backup.json",
		],
	},
},);
