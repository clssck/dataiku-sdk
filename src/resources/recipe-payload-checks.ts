import { ClientValidationError, } from "../errors.js";
import { asRecord, } from "../utils/records.js";

/*
 * Pure, schema-free recipe checks shared by `recipe create`, `set-payload`,
 * `update` and their `--plan`/`--dry-run` previews: the recipe types DSS
 * knows, the payload fields DSS silently ignores, and the fields a write
 * dropped on readback.
 */

/**
 * Recipe types DSS 15 creates (`recipe.type`), from the DSS UI recipe-type
 * registry. `prepare` is accepted as the shaker alias; plugin recipes are
 * `CustomCode_<id>`.
 */
export const DSS_RECIPE_TYPES = [
	"sync",
	"shaker",
	"grouping",
	"window",
	"join",
	"fuzzyjoin",
	"geojoin",
	"vstack",
	"split",
	"sort",
	"topn",
	"distinct",
	"pivot",
	"sampling",
	"upsert",
	"generate_features",
	"extract_failed_rows",
	"export",
	"download",
	"merge_folder",
	"list_folder_contents",
	"list_access",
	"update",
	"csync",
	"python",
	"r",
	"julia",
	"shell",
	"sql_query",
	"sql_script",
	"hive",
	"impala",
	"pig",
	"pyspark",
	"sparkr",
	"spark_scala",
	"spark_sql_query",
	"streaming_spark_scala",
	"cpython",
	"ksql",
	"prediction_training",
	"prediction_scoring",
	"clustering_training",
	"clustering_scoring",
	"clustering_cluster",
	"evaluation",
	"standalone_evaluation",
	"eda_pca",
	"eda_stats",
	"eda_univariate",
	"labeling",
	"prompt",
	"nlp_llm_user_provided_classification",
	"nlp_llm_model_provided_classification",
	"nlp_llm_summarization",
	"nlp_llm_finetuning",
	"nlp_llm_rag_embedding",
	"nlp_llm_evaluation",
	"nlp_agent_evaluation",
	"embed_documents",
	"extract_content",
	"extract_fields",
	"agentmgmt_topicmodeling_train",
	"agentmgmt_topicmodeling_assign",
	"agentmgmt_conversation_reassembler",
	"agentmgmt_conversation_business_kpi",
	"agentmgmt_tool_inference",
] as const;

const KNOWN_TYPES: ReadonlySet<string> = new Set(DSS_RECIPE_TYPES,);

/** Recipe types whose payload is code (script or query); the others keep JSON settings or none. */
const CODE_PAYLOAD_TYPES: Record<string, true> = {
	python: true,
	r: true,
	julia: true,
	shell: true,
	sql_query: true,
	sql_script: true,
	hive: true,
	impala: true,
	pig: true,
	pyspark: true,
	sparkr: true,
	spark_scala: true,
	spark_sql_query: true,
	streaming_spark_scala: true,
	cpython: true,
	ksql: true,
};

/** Whether a recipe of this type stores code in its payload (plugin `CustomCode_*` recipes do). */
export function recipeHasCodePayload(type: unknown,): boolean {
	return typeof type !== "string" || CODE_PAYLOAD_TYPES[type] === true
		|| type.startsWith("CustomCode_",)
		|| !KNOWN_TYPES.has(type,);
}

/** Names agents reach for that are not DSS recipe types, with the types that do the job. */
const TYPE_SYNONYMS: Record<string, string[]> = {
	filter: ["sampling", "shaker",],
	sample: ["sampling",],
	merge: ["vstack", "join",],
	stack: ["vstack",],
	union: ["vstack",],
	append: ["vstack",],
	group: ["grouping",],
	groupby: ["grouping",],
	aggregate: ["grouping",],
	dedup: ["distinct",],
	deduplicate: ["distinct",],
	top: ["topn",],
	copy: ["sync",],
	stats: ["eda_stats",],
	score: ["prediction_scoring",],
	scoring: ["prediction_scoring",],
	train: ["prediction_training",],
	sql: ["sql_query", "sql_script",],
	sparksql: ["spark_sql_query",],
	bash: ["shell",],
	llm: ["prompt",],
	pushtoeditable: ["update",],
	geo: ["geojoin",],
};

function compact(value: string,): string {
	return value.toLowerCase().replace(/[^a-z0-9]/g, "",);
}

function editDistance(a: string, b: string,): number {
	const previous = Array.from({ length: b.length + 1, }, (_, index,) => index,);
	for (let i = 1; i <= a.length; i++) {
		let diagonal = previous[0];
		previous[0] = i;
		for (let j = 1; j <= b.length; j++) {
			const above = previous[j];
			previous[j] = Math.min(
				previous[j] + 1,
				previous[j - 1] + 1,
				diagonal + (a[i - 1] === b[j - 1] ? 0 : 1),
			);
			diagonal = above;
		}
	}
	return previous[b.length];
}

/** DSS recipe types close to an unknown one: same letters, a known synonym, or a near spelling. */
export function recipeTypeSuggestions(type: string,): string[] {
	const key = compact(type,);
	const suggestions = new Set<string>();
	if (key === "prepare") suggestions.add("prepare",);
	for (const known of DSS_RECIPE_TYPES) {
		if (compact(known,) === key) suggestions.add(known,);
	}
	for (const synonym of TYPE_SYNONYMS[key] ?? []) suggestions.add(synonym,);
	if (suggestions.size === 0 && key.length >= 3) {
		const ranked = DSS_RECIPE_TYPES
			.map((known,) => ({ known, distance: editDistance(key, compact(known,),), }),)
			.filter(({ distance, },) => distance <= Math.max(1, Math.floor(key.length / 4,),),)
			.sort((left, right,) => left.distance - right.distance,);
		for (const { known, } of ranked.slice(0, 3,)) suggestions.add(known,);
	}
	return [...suggestions,];
}

/**
 * The recipe type as DSS names it (`prepare` becomes `shaker`), or a
 * validation error listing close types before any request is sent.
 */
export function canonicalRecipeType(type: string,): string {
	const trimmed = type.trim();
	if (trimmed === "prepare") return "shaker";
	if (KNOWN_TYPES.has(trimmed,) || /^CustomCode_.+/.test(trimmed,)) return trimmed;
	const suggestions = recipeTypeSuggestions(trimmed,);
	throw new ClientValidationError(
		`Unknown recipe type "${trimmed}".${
			suggestions.length > 0 ? ` Did you mean ${suggestions.join(" or ",)}?` : ""
		}`,
		"invalid_enum",
		"Valid types are listed under validRecipeTypes; plugin recipes are CustomCode_<id>. Run `dss recipe list-types` for the types and their payload fields.",
		{
			type: trimmed,
			...(suggestions.length > 0 ? { suggestions, } : {}),
			validRecipeTypes: ["prepare", ...DSS_RECIPE_TYPES,],
		},
	);
}

/**
 * Payload fields DSS reads for the visual types whose fields agents most often
 * get wrong (DSS stores any payload verbatim and ignores unknown fields), plus
 * the shell recipe's definition params. Verified by builds on DSS 15.3.
 */
export const RECIPE_PAYLOAD_SHAPES: Record<string, Record<string, string>> = {
	window: {
		"windows[]":
			'{"enablePartitioning":true,"partitioningColumns":["cat"],"enableOrdering":true,"orders":[{"column":"amount","desc":true}]} (not "partitioning")',
		"values[]":
			'{"column":"amount","sum":true} boolean aggregate flags (sum, avg, min, max, count, lag, lead, ...)',
		"rank, denseRank, rowNumber, cumeDist, ntile": "booleans for ranking columns",
	},
	topn: {
		keys: '["cat"]: column names as strings',
		orders: '[{"column":"amount","desc":true}]',
		"firstRows, lastRows": "rows kept from the top and the bottom of each group",
	},
	grouping: {
		keys: '[{"column":"cat"}]: objects, unlike topn',
		"values[]": '{"column":"amount","sum":true} boolean aggregate flags',
		globalCount: "boolean: add the per-group row count",
	},
	pivot: {
		"pivots[0].keyColumns": '["cat"]: the column(s) whose values become output columns',
		"pivots[0].valueColumns":
			'[{"column":"amount","sum":true}] boolean aggregate flags (no "aggregation")',
		"pivots[0].valueLimit":
			"NO_LIMIT | TOP_N (topnLimit N) | AT_LEAST_N_OCC (minOccLimit N) | EXPLICIT (explicitValues)",
		"pivots[0].explicitValues":
			'[["a"],["b"]]: one tuple of strings per value, one string per key column',
		"pivots[0].globalCount": "boolean: add a row count per pivoted value",
		explicitIdentifiers: '["region"]: row key columns, with identifierColumnsSelection "EXPLICIT"',
		output: "columns are computed at build (the first build writes the schema)",
	},
	split: {
		mode: "RANDOM | RANDOM_COLUMNS | VALUES | FILTERS | CENTILE | RANGE (required)",
		"randomSplits[]": '{"outputIndex":0,"share":70}: percent of rows to an output (RANDOM)',
		"valueSplits[]": '{"outputIndex":0,"value":"a"} with "column" (VALUES)',
		"filterSplits[]":
			'{"outputIndex":0,"filter":{"enabled":true,"expression":"amount > 10"}} (FILTERS)',
		column: "the split column for VALUES and RANGE",
		defaultOutputIndex: "output for the remaining rows; -1 drops them",
		outputs: "recipe outputs main.items, in outputIndex order (create: --output A,B)",
	},
	"join, fuzzyjoin": {
		"joins[].on[]":
			'{"column1":{"name":"cat","table":0},"column2":{"name":"cat_name","table":1},"type":"EQ"}',
		"joins[].on[].fuzzyMatchDesc":
			'{"distanceType":"LEVENSHTEIN","threshold":1}: EXACT | LEVENSHTEIN (Damerau-Levenshtein) | HAMMING | JACCARD | COSINE | EUCLIDEAN',
		"joins[].type": "LEFT | INNER | RIGHT | FULL",
	},
	shell: {
		"recipe.params.pipeIn": "input dataset name piped to stdin (not pipeInput)",
		"recipe.params.pipeOut": "output dataset name written from stdout (not pipeOutput)",
		"recipe.params.expectHeaders, sendHeaders": "booleans: header line on stdout / stdin",
		payload: "the shell script",
	},
};

// ---------------------------------------------------------------------------
// Payload field checks
// ---------------------------------------------------------------------------

/** One field DSS would ignore or reject at build time. */
export interface RecipePayloadIssue {
	/** JSON path in the payload (or `recipe.` path in the definition). */
	path: string;
	code: "ignored_field" | "invalid_value" | "missing_field" | "wrong_shape";
	message: string;
}

export const PIVOT_VALUE_LIMITS = ["NO_LIMIT", "TOP_N", "AT_LEAST_N_OCC", "EXPLICIT",] as const;
export const SPLIT_MODES = [
	"RANDOM",
	"RANDOM_COLUMNS",
	"VALUES",
	"FILTERS",
	"CENTILE",
	"RANGE",
] as const;
/** fuzzyMatchDesc.distanceType values; LEVENSHTEIN is DSS's Damerau-Levenshtein. */
export const FUZZY_DISTANCE_TYPES = [
	"EXACT",
	"LEVENSHTEIN",
	"HAMMING",
	"JACCARD",
	"COSINE",
	"EUCLIDEAN",
	"GEO",
] as const;

const SPLIT_MODE_LISTS: Record<string, string> = {
	RANDOM: "randomSplits",
	RANDOM_COLUMNS: "randomColumnsSplits",
	VALUES: "valueSplits",
	FILTERS: "filterSplits",
	CENTILE: "centileSplits",
	RANGE: "rangeSplits",
};

/** Keys agents use for an aggregate name instead of DSS's boolean aggregate flags. */
const AGGREGATE_NAME_KEYS = [
	"aggregation",
	"aggregations",
	"aggregate",
	"aggregates",
	"function",
	"agg",
];

function records(value: unknown,): Array<Record<string, unknown> | undefined> {
	return Array.isArray(value,) ? value.map((item,) => asRecord(item,),) : [];
}

function isStringList(value: unknown,): value is string[] {
	return Array.isArray(value,)
		&& value.every((item,) => typeof item === "string" && item.length > 0,);
}

function has(record: Record<string, unknown>, key: string,): boolean {
	return Object.hasOwn(record, key,);
}

function checkAggregateEntry(
	entry: Record<string, unknown> | undefined,
	path: string,
	issues: RecipePayloadIssue[],
): void {
	if (!entry) {
		issues.push({
			path,
			code: "wrong_shape",
			message: 'Each entry is an object: {"column":"amount","sum":true}.',
		},);
		return;
	}
	for (const key of AGGREGATE_NAME_KEYS) {
		if (has(entry, key,)) {
			issues.push({
				path: `${path}.${key}`,
				code: "ignored_field",
				message:
					`DSS ignores "${key}": set each aggregate as a boolean flag on the entry, e.g. {"column":"amount","sum":true,"avg":true}.`,
			},);
		}
	}
}

function checkOrders(value: unknown, path: string, issues: RecipePayloadIssue[],): void {
	if (value === undefined) return;
	if (!Array.isArray(value,)) {
		issues.push({
			path,
			code: "wrong_shape",
			message: 'orders is a list: [{"column":"amount","desc":true}].',
		},);
		return;
	}
	value.forEach((item, index,) => {
		const order = asRecord(item,);
		const itemPath = `${path}[${index}]`;
		if (!order || typeof order.column !== "string") {
			issues.push({
				path: itemPath,
				code: "wrong_shape",
				message: 'Each order is {"column":"amount","desc":true} (desc false or omitted: ascending).',
			},);
			return;
		}
		for (const key of ["order", "direction", "ascending", "asc",]) {
			if (has(order, key,) && !has(order, "desc",)) {
				issues.push({
					path: `${itemPath}.${key}`,
					code: "ignored_field",
					message: `DSS ignores "${key}": the sort direction is "desc": true|false.`,
				},);
			}
		}
	},);
}

function checkWindow(payload: Record<string, unknown>, issues: RecipePayloadIssue[],): void {
	for (const key of ["partitioningColumns", "partitioning", "orders",]) {
		if (has(payload, key,)) {
			issues.push({
				path: key,
				code: "ignored_field",
				message: `DSS ignores a top-level "${key}": it belongs on each window, e.g. windows[0].${
					key === "orders" ? "orders" : "partitioningColumns"
				}.`,
			},);
		}
	}
	records(payload.windows,).forEach((window, index,) => {
		if (!window) return;
		const path = `windows[${index}]`;
		const columns = window.partitioningColumns;
		const hasColumns = Array.isArray(columns,) && columns.length > 0;
		for (const key of ["partitioning", "partitionBy", "partitionColumns",]) {
			if (has(window, key,) && !hasColumns) {
				issues.push({
					path: `${path}.${key}`,
					code: "ignored_field",
					message:
						`DSS ignores "${key}": partition with "partitioningColumns": ["col"] (column names) and "enablePartitioning": true.`,
				},);
			}
		}
		if (columns !== undefined && !isStringList(columns,)) {
			issues.push({
				path: `${path}.partitioningColumns`,
				code: "wrong_shape",
				message: 'partitioningColumns lists column names as strings: ["cat"].',
			},);
		}
		checkOrders(window.orders, `${path}.orders`, issues,);
	},);
	records(payload.values,).forEach((entry, index,) =>
		checkAggregateEntry(entry, `values[${index}]`, issues,),
	);
}

function checkTopN(payload: Record<string, unknown>, issues: RecipePayloadIssue[],): void {
	if (payload.keys !== undefined && !isStringList(payload.keys,)) {
		issues.push({
			path: "keys",
			code: "wrong_shape",
			message: 'topn keys are column names as strings: "keys": ["cat"] (not {"column": ...} objects).',
		},);
	}
	checkOrders(payload.orders, "orders", issues,);
	for (const key of ["n", "limit", "topN", "top",]) {
		if (has(payload, key,)) {
			issues.push({
				path: key,
				code: "ignored_field",
				message: `DSS ignores "${key}": the row counts are "firstRows" (top) and "lastRows" (bottom).`,
			},);
		}
	}
}

function checkGrouping(payload: Record<string, unknown>, issues: RecipePayloadIssue[],): void {
	if (Array.isArray(payload.keys,)) {
		payload.keys.forEach((key, index,) => {
			if (typeof asRecord(key,)?.column !== "string") {
				issues.push({
					path: `keys[${index}]`,
					code: "wrong_shape",
					message: 'grouping keys are objects: "keys": [{"column":"cat"}].',
				},);
			}
		},);
	}
	records(payload.values,).forEach((entry, index,) =>
		checkAggregateEntry(entry, `values[${index}]`, issues,),
	);
}

function checkPivot(payload: Record<string, unknown>, issues: RecipePayloadIssue[],): void {
	for (const key of AGGREGATE_NAME_KEYS) {
		if (has(payload, key,)) {
			issues.push({
				path: key,
				code: "ignored_field",
				message:
					`DSS ignores a pivot "${key}": set aggregates on pivots[0].valueColumns entries as boolean flags, e.g. {"column":"amount","sum":true}.`,
			},);
		}
	}
	const pivots = records(payload.pivots,);
	if (pivots.length === 0) {
		issues.push({
			path: "pivots",
			code: "missing_field",
			message: "A pivot needs pivots[0] with keyColumns, valueColumns and valueLimit.",
		},);
	}
	pivots.forEach((pivot, index,) => {
		const path = `pivots[${index}]`;
		if (!pivot) {
			issues.push({ path, code: "wrong_shape", message: "Each pivot is an object.", },);
			return;
		}
		for (const key of AGGREGATE_NAME_KEYS) {
			if (has(pivot, key,)) {
				issues.push({
					path: `${path}.${key}`,
					code: "ignored_field",
					message:
						`DSS ignores "${key}": set aggregates on valueColumns entries as boolean flags, e.g. {"column":"amount","sum":true}.`,
				},);
			}
		}
		const keyColumns = pivot.keyColumns;
		if (!isStringList(keyColumns,) || keyColumns.length === 0) {
			issues.push({
				path: `${path}.keyColumns`,
				code: "missing_field",
				message:
					'keyColumns names the column(s) whose values become output columns: "keyColumns": ["cat"].',
			},);
		}
		const limit = pivot.valueLimit;
		if (limit === undefined) {
			issues.push({
				path: `${path}.valueLimit`,
				code: "missing_field",
				message:
					`valueLimit is required (the build fails "Unexpected value limit on modality collection"): one of ${
						PIVOT_VALUE_LIMITS.join(", ",)
					}.`,
			},);
		} else if (!(PIVOT_VALUE_LIMITS as readonly unknown[]).includes(limit,)) {
			issues.push({
				path: `${path}.valueLimit`,
				code: "invalid_value",
				message: `valueLimit must be one of ${PIVOT_VALUE_LIMITS.join(", ",)}.`,
			},);
		}
		if (limit === "TOP_N" && !(typeof pivot.topnLimit === "number" && pivot.topnLimit >= 1)) {
			issues.push({
				path: `${path}.topnLimit`,
				code: "invalid_value",
				message: "TOP_N keeps the topnLimit most frequent values: set topnLimit >= 1.",
			},);
		}
		if (
			limit === "AT_LEAST_N_OCC"
			&& !(typeof pivot.minOccLimit === "number" && pivot.minOccLimit >= 1)
		) {
			issues.push({
				path: `${path}.minOccLimit`,
				code: "invalid_value",
				message:
					"AT_LEAST_N_OCC keeps values occurring at least minOccLimit times: set minOccLimit >= 1.",
			},);
		}
		if (limit === "EXPLICIT") {
			const values = pivot.explicitValues;
			const width = Array.isArray(keyColumns,) ? keyColumns.length : 1;
			const valid = Array.isArray(values,) && values.length > 0
				&& values.every((tuple,) =>
					Array.isArray(tuple,) && tuple.length === width
					&& tuple.every((item,) => typeof item === "string",),
				);
			if (!valid) {
				issues.push({
					path: `${path}.explicitValues`,
					code: "wrong_shape",
					message:
						`EXPLICIT needs explicitValues as a list of value tuples, one string per key column: [["a"],["b"]] for one key column.`,
				},);
			}
		}
		if (pivot.valueColumns !== undefined && !Array.isArray(pivot.valueColumns,)) {
			issues.push({
				path: `${path}.valueColumns`,
				code: "wrong_shape",
				message: 'valueColumns is a list: [{"column":"amount","sum":true}].',
			},);
		}
		records(pivot.valueColumns,).forEach((entry, valueIndex,) => {
			const entryPath = `${path}.valueColumns[${valueIndex}]`;
			checkAggregateEntry(entry, entryPath, issues,);
			if (!entry) return;
			const flagged = Object.values(entry,).some((value,) => value === true,)
				|| typeof entry.customAggr === "string";
			if (typeof entry.column !== "string" || !flagged) {
				issues.push({
					path: entryPath,
					code: "wrong_shape",
					message:
						'Each value column names a column and at least one aggregate flag: {"column":"amount","sum":true}.',
				},);
			}
		},);
	},);
}

function checkSplit(
	payload: Record<string, unknown>,
	outputCount: number | undefined,
	issues: RecipePayloadIssue[],
): void {
	const mode = payload.mode;
	if (mode === undefined) {
		issues.push({
			path: "mode",
			code: "missing_field",
			message: `mode is required (the build fails "Splitting mode is not implemented"): one of ${
				SPLIT_MODES.join(", ",)
			}${has(payload, "splitMode",) ? '; DSS reads "mode", not "splitMode"' : ""}.`,
		},);
		return;
	}
	if (typeof mode !== "string" || SPLIT_MODE_LISTS[mode] === undefined) {
		issues.push({
			path: "mode",
			code: "invalid_value",
			message: `mode must be one of ${SPLIT_MODES.join(", ",)}.`,
		},);
		return;
	}
	if ((mode === "VALUES" || mode === "RANGE") && typeof payload.column !== "string") {
		issues.push({
			path: "column",
			code: "missing_field",
			message: `${mode} splits on one column: set "column".`,
		},);
	}
	if (outputCount === undefined) return;
	const list = SPLIT_MODE_LISTS[mode];
	records(payload[list],).forEach((split, index,) => {
		const outputIndex = split?.outputIndex;
		if (typeof outputIndex === "number" && outputIndex >= outputCount) {
			issues.push({
				path: `${list}[${index}].outputIndex`,
				code: "invalid_value",
				message: `outputIndex ${outputIndex} has no output: the recipe has ${outputCount} (indexes 0..${
					outputCount - 1
				}).`,
			},);
		}
	},);
	const fallback = payload.defaultOutputIndex;
	if (typeof fallback === "number" && fallback >= outputCount) {
		issues.push({
			path: "defaultOutputIndex",
			code: "invalid_value",
			message: `defaultOutputIndex ${fallback} has no output: use 0..${
				outputCount - 1
			}, or -1 to drop the remaining rows.`,
		},);
	}
}

function checkJoinConditions(
	payload: Record<string, unknown>,
	issues: RecipePayloadIssue[],
): void {
	records(payload.joins,).forEach((join, index,) => {
		records(join?.on,).forEach((condition, conditionIndex,) => {
			const path = `joins[${index}].on[${conditionIndex}]`;
			if (!condition) return;
			if (!asRecord(condition.column1,) || !asRecord(condition.column2,)) {
				issues.push({
					path,
					code: "wrong_shape",
					message:
						'Each condition is {"column1":{"name":"cat","table":0},"column2":{"name":"cat_name","table":1},"type":"EQ"}.',
				},);
			}
			const distance = asRecord(condition.fuzzyMatchDesc,)?.distanceType;
			if (
				distance !== undefined
				&& !(FUZZY_DISTANCE_TYPES as readonly unknown[]).includes(distance,)
			) {
				issues.push({
					path: `${path}.fuzzyMatchDesc.distanceType`,
					code: "invalid_value",
					message: `distanceType must be one of ${
						FUZZY_DISTANCE_TYPES.join(", ",)
					} (LEVENSHTEIN is Damerau-Levenshtein).`,
				},);
			}
		},);
	},);
}

/** A payload that is a JSON object (visual recipes), else undefined (code, empty, or invalid JSON). */
export function jsonObjectPayload(payload: unknown,): Record<string, unknown> | undefined {
	if (typeof payload !== "string" || !/^\s*\{/.test(payload,)) return undefined;
	try {
		return asRecord(JSON.parse(payload,),);
	} catch {
		return undefined;
	}
}

/** Number of items in the recipe's `main` output role, when the definition is known. */
export function recipeMainOutputCount(
	recipe: Record<string, unknown> | undefined,
): number | undefined {
	const items = asRecord(asRecord(recipe?.outputs,)?.main,)?.items;
	return Array.isArray(items,) ? items.length : undefined;
}

/**
 * Fields of a visual-recipe payload that DSS stores but ignores or fails on at
 * build time (DSS saves payloads verbatim, so a write never reports them).
 * Code payloads and types without known shapes return no issues.
 */
export function recipePayloadIssues(
	type: string,
	payload: string | undefined,
	recipe?: Record<string, unknown>,
): RecipePayloadIssue[] {
	const parsed = jsonObjectPayload(payload,);
	if (!parsed) return [];
	const issues: RecipePayloadIssue[] = [];
	switch (type) {
		case "window":
			checkWindow(parsed, issues,);
			break;
		case "topn":
			checkTopN(parsed, issues,);
			break;
		case "grouping":
			checkGrouping(parsed, issues,);
			break;
		case "pivot":
			checkPivot(parsed, issues,);
			break;
		case "split":
			checkSplit(parsed, recipeMainOutputCount(recipe,), issues,);
			break;
		case "join":
		case "fuzzyjoin":
			checkJoinConditions(parsed, issues,);
			break;
	}
	return issues;
}

/** Recipe-definition fields DSS drops or ignores (shell pipes name datasets as pipeIn/pipeOut). */
export function recipeDefinitionIssues(recipe: Record<string, unknown>,): RecipePayloadIssue[] {
	const issues: RecipePayloadIssue[] = [];
	const params = asRecord(recipe.params,);
	if (recipe.type === "shell" && params) {
		const pipes: Array<[string, string,]> = [
			["pipeInput", "pipeIn",],
			["pipeOutput", "pipeOut",],
			["stdin", "pipeIn",],
			["stdout", "pipeOut",],
		];
		for (const [wrong, right,] of pipes) {
			if (has(params, wrong,)) {
				issues.push({
					path: `recipe.params.${wrong}`,
					code: "ignored_field",
					message:
						`DSS drops "${wrong}": the shell pipes are "${right}", the name of the input (pipeIn) or output (pipeOut) dataset.`,
				},);
			}
		}
		for (const [key, role,] of [["pipeIn", "inputs",], ["pipeOut", "outputs",],] as const) {
			const value = params[key];
			if (value === undefined || value === null || value === "") continue;
			const refs = Object.values(asRecord(recipe[role],) ?? {},).flatMap((entry,) =>
				records(asRecord(entry,)?.items,).map((item,) => item?.ref,),
			);
			if (typeof value !== "string" || !refs.includes(value,)) {
				issues.push({
					path: `recipe.params.${key}`,
					code: "invalid_value",
					message: `${key} names one of the recipe ${role} datasets${
						refs.length > 0 ? ` (${refs.filter((ref,) => typeof ref === "string",).join(", ",)})` : ""
					}.`,
				},);
			}
		}
	}
	return issues;
}

/** Issues in `next` that `current` did not already have, so an unrelated edit is not blocked. */
export function newRecipeIssues(
	next: RecipePayloadIssue[],
	current: RecipePayloadIssue[],
): RecipePayloadIssue[] {
	const seen = new Set(current.map((issue,) => `${issue.code}\0${issue.path}`,),);
	return next.filter((issue,) => !seen.has(`${issue.code}\0${issue.path}`,),);
}

/** The error a write raises for payload issues before anything is sent. */
export function recipeIssuesError(
	recipeName: string,
	issues: RecipePayloadIssue[],
): ClientValidationError {
	const first = issues[0];
	return new ClientValidationError(
		`Recipe ${recipeName}: ${issues.length} field(s) DSS would ignore or fail on at build; first ${first.path}: ${first.message}`,
		"validation_failed",
		"Fix the listed fields (dss recipe list-types shows the per-type shapes), or pass --force to write anyway.",
		{ issues, },
	);
}

// ---------------------------------------------------------------------------
// Readback comparison
// ---------------------------------------------------------------------------

/** A field the write sent that the stored object lacks or holds differently. */
export interface DroppedRecipeField {
	path: string;
	change: "dropped" | "changed";
	sent: unknown;
	stored?: unknown;
}

function isEmptyValue(value: unknown,): boolean {
	if (value === null || value === undefined) return true;
	if (Array.isArray(value,)) return value.length === 0;
	const record = asRecord(value,);
	return record !== undefined && Object.keys(record,).length === 0;
}

function joinPath(parent: string, key: string | number,): string {
	if (typeof key === "number") return `${parent}[${key}]`;
	return parent ? `${parent}.${key}` : key;
}

/**
 * Fields of `sent` that `stored` dropped or changed, deepest first-difference
 * paths only. Null and empty values the server omits are not reported, nor
 * are `ignore`d top-level paths (server-maintained version tags).
 */
export function droppedRecipeFields(
	sent: unknown,
	stored: unknown,
	ignore: ReadonlySet<string> = new Set(),
	path = "",
): DroppedRecipeField[] {
	if (ignore.has(path,)) return [];
	const sentRecord = asRecord(sent,);
	if (sentRecord && !Array.isArray(sent,)) {
		const storedRecord = asRecord(stored,);
		if (!storedRecord || Array.isArray(stored,)) {
			return isEmptyValue(sent,) ? [] : [{ path, change: "changed", sent, stored, },];
		}
		return Object.entries(sentRecord,).flatMap(([key, value,],) => {
			const childPath = joinPath(path, key,);
			if (ignore.has(childPath,)) return [];
			if (!Object.hasOwn(storedRecord, key,)) {
				return isEmptyValue(value,)
					? []
					: [{ path: childPath, change: "dropped" as const, sent: value, },];
			}
			return droppedRecipeFields(value, storedRecord[key], ignore, childPath,);
		},);
	}
	if (Array.isArray(sent,)) {
		if (!Array.isArray(stored,) || stored.length !== sent.length) {
			return isEmptyValue(sent,) && isEmptyValue(stored,)
				? []
				: [{ path, change: "changed", sent, stored, },];
		}
		return sent.flatMap((item, index,) =>
			droppedRecipeFields(item, stored[index], ignore, joinPath(path, index,),),
		);
	}
	if (sent === null || sent === undefined) return [];
	return Object.is(sent, stored,) ? [] : [{ path, change: "changed", sent, stored, },];
}
