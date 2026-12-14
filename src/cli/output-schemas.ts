/**
 * Canonical discovery output schemas, keyed by `resource.action`.
 *
 * TypeBox definitions from `packages/types` plus the inline literal schemas
 * that exist only on the CLI side (code-env log envelope, code.run outcome,
 * project-library payloads, notebook saves, sql.query handoff envelope).
 * `scripts/generate-action-output-schemas.mjs` serializes this map into
 * `src/generated/action-output-schemas.json`; discovery (src/cli/contract.ts)
 * reads that generated JSON as plain data, so the TypeBox schema graph never
 * loads on the discovery path. SDK validation keeps using the TypeBox schema
 * objects from `packages/types` directly.
 *
 * Imported by the generator and the discovery parity test only.
 */
import type { AppManifestConcurrencyControl, } from "../resources/applications.js";
import { compactListOutputSchemas, } from "./list-shapes.js";
import {
	compactReadOutputSchemas,
	DATASET_GET_DROPPED_KEYS,
	PROJECT_GET_DROPPED_KEYS,
} from "./read-shapes.js";

const PROJECT_LIBRARY_ITEM_OUTPUT_SCHEMA: Record<string, unknown> = {
	type: "object",
	additionalProperties: false,
	required: ["name",],
	properties: {
		name: { type: "string", },
		path: { type: "string", },
		size: { type: "integer", minimum: 0, },
		mimeType: { type: "string", },
		hasData: { type: "boolean", },
		lastModified: { type: "number", },
		children: { type: "array", items: { type: "object", additionalProperties: true, }, },
	},
};

/** Source formats of `dataset import-file`; a test keeps this equal to `IMPORT_FORMATS` in the resource. */
const IMPORT_FILE_FORMATS = ["csv", "tsv", "csv-semicolon", "json", "jsonl", "xlsx", "parquet",];

/** `dataset import-file`: the stored columns, name and DSS type only. */
const IMPORT_FILE_COLUMNS_OUTPUT_SCHEMA: Record<string, unknown> = {
	type: "array",
	items: {
		type: "object",
		additionalProperties: false,
		required: ["name", "type",],
		properties: { name: { type: "string", }, type: { type: "string", }, },
	},
};

/** Guarded saves and positional tile edits carry the same verification receipt. */
const MANIFEST_SAVE_OUTPUT_SCHEMA = {
	type: "object",
	required: [
		"projectKey",
		"projectAppType",
		"outcome",
		"changed",
		"dryRun",
		"persisted",
		"beforeHash",
		"desiredHash",
		"afterHash",
		"omittedFields",
		"normalizedFields",
		"concurrencyControl",
		"differences",
		"putAttempts",
		"verification",
	],
	properties: {
		projectKey: { type: "string", },
		projectAppType: { type: ["string", "null",], },
		outcome: { enum: ["dry-run", "unchanged", "persisted", "indeterminate",], },
		changed: { type: "boolean", },
		dryRun: { type: "boolean", },
		persisted: { type: ["boolean", "null",], },
		beforeHash: { type: "string", },
		desiredHash: { type: "string", },
		afterHash: { type: ["string", "null",], },
		omittedFields: { type: "array", items: { type: "string", }, },
		normalizedFields: { type: "array", items: { type: "string", }, },
		concurrencyControl: {
			const: "client-side-non-atomic-stale-read-check" satisfies AppManifestConcurrencyControl,
		},
		differences: { type: "array", items: { type: "object", required: ["path", "kind",], }, },
		putAttempts: { enum: [0, 1,], },
		verification: {
			type: "object",
			required: ["appId", "verified", "checks",],
			properties: {
				appId: { type: ["string", "null",], },
				verified: { type: ["boolean", "null",], },
				checks: {
					type: "array",
					items: {
						type: "object",
						required: ["kind", "status", "checked", "malformed", "missing",],
						properties: {
							kind: { enum: ["scenario", "folder", "variable",], },
							status: { enum: ["ok", "failed", "skipped",], },
							checked: { type: "integer", minimum: 0, },
							malformed: { type: "integer", minimum: 0, },
							missing: { type: "integer", minimum: 0, },
						},
					},
				},
			},
		},
	},
};

const TILE_OUTPUT_SCHEMA = {
	type: "object",
	required: [...MANIFEST_SAVE_OUTPUT_SCHEMA.required, "operation", "location", "tileType",],
	properties: {
		...MANIFEST_SAVE_OUTPUT_SCHEMA.properties,
		operation: { enum: ["add", "update", "move", "remove",], },
		location: { type: "object", required: ["section", "index",], },
		tileType: { type: ["string", "null",], },
		sectionCreated: { type: "boolean", },
	},
};

const ML_FEATURE_ROLES = {
	type: "object",
	additionalProperties: {
		type: "object",
		required: ["count", "names",],
		properties: {
			count: { type: "integer", minimum: 0, },
			names: { type: "array", items: { type: "string", }, maxItems: 20, },
			truncated: { const: true, },
		},
	},
};

const ML_TASK_FIELDS = {
	analysisId: { type: "string", },
	mlTaskId: { type: "string", },
	hint: { type: "string", },
	optionalNext: { type: "array", items: { type: "array", items: { type: "string", }, }, },
};

const ENVIRONMENT_SECTIONS = [
	"version",
	"identity",
	"permissions",
	"connections",
	"codeEnvs",
	"compute",
	"license",
	"project",
];

/**
 * `recipe get-payload` and `recipe cat` print the payload text as a string (code recipes, empty
 * payloads, `--output` path), or the parsed JSON when a visual recipe's payload is an object or array.
 */
const RECIPE_PAYLOAD_OUTPUT_SCHEMA: Record<string, unknown> = {
	anyOf: [
		{ type: "string", },
		{ type: "object", additionalProperties: true, },
		{ type: "array", items: true, },
	],
};

const NOTEBOOK_SAVE_OUTPUT_SCHEMA: Record<string, unknown> = {
	type: "object",
	additionalProperties: false,
	required: ["saved", "resource", "created", "hash",],
	properties: {
		saved: { type: "string", },
		resource: { enum: ["jupyter-notebook", "sql-notebook",], },
		created: { type: "boolean", },
		hash: { type: "string", pattern: "^[a-f0-9]{64}$", },
	},
};

/**
 * `notebook.save-sql` adds `requested`: on create DSS allocates the persisted
 * id (`saved`), while the requested handle only becomes the display name.
 */
const NOTEBOOK_SAVE_SQL_OUTPUT_SCHEMA: Record<string, unknown> = {
	...NOTEBOOK_SAVE_OUTPUT_SCHEMA,
	required: ["saved", "requested", "resource", "created", "hash",],
	properties: {
		...(NOTEBOOK_SAVE_OUTPUT_SCHEMA["properties"] as Record<string, unknown>),
		requested: { type: "string", },
	},
};

/**
 * Discovery schema of a compact settings object (`dataset get`, `project get`):
 * the SDK TypeBox schema minus the keys the CLI drops, with only the
 * identifiers that survive pruning required. SDK validation keeps the
 * unmodified TypeBox schema.
 */
function settingsOutputSchema(
	schema: Record<string, unknown>,
	droppedKeys: readonly string[],
	extraProperties: Record<string, unknown> = {},
): Record<string, unknown> {
	const properties = Object.fromEntries(
		Object.entries(schema["properties"] as Record<string, unknown>,).filter(([key,],) =>
			!droppedKeys.includes(key,),
		),
	);
	const required = (schema["required"] as string[] | undefined ?? []).filter((key,) =>
		!droppedKeys.includes(key,),
	);
	return {
		...schema,
		properties: { ...properties, ...extraProperties, },
		required: [...required, ...Object.keys(extraProperties,),],
	};
}

let commandOutputSchemas: Record<string, Record<string, unknown>> | undefined;
/**
 * Canonical TypeBox-derived output schemas, keyed by `resource.action`. This is
 * the single source of truth for `src/generated/action-output-schemas.json`,
 * which discovery reads as plain data so no TypeBox schema graph loads on the
 * discovery path. Regenerate with
 * `bun scripts/generate-action-output-schemas.mjs`; `bun run verify` fails when
 * the generated file is stale. SDK validation keeps using the TypeBox schema
 * objects from `packages/types` directly and never depends on the generated file.
 */
export function typeBoxCommandOutputSchemas(): Record<string, Record<string, unknown>> {
	if (commandOutputSchemas) return commandOutputSchemas;
	const {
		CodeEnvDetailsSchema,
		CodeEnvLogSummaryArraySchema,
		CodeEnvUsageArraySchema,
		CodeEnvVersionForProjectSchema,
		DataQualityCurrentStatusSchema,
		DatasetDetailsSchema,
		DatasetSchemaSchema,
		FlowZoneArraySchema,
		FlowZoneSchema,
		JobMonitorAggregateSchema,
		JobWaitResultSchema,
		JupyterNotebookContentSchema,
		JupyterNotebookSummaryArraySchema,
		NotebookSessionArraySchema,
		ProjectDetailsSchema,
		ProjectMetadataSchema,
		ScenarioDetailsSchema,
		ScenarioStatusSchema,
		SqlNotebookContentSchema,
		SqlNotebookHistorySchema,
		SqlNotebookSummaryArraySchema,
		SqlQueryResponseSchema,
	} = require("../schemas.js",) as typeof import("../schemas.js");
	return commandOutputSchemas = {
		"code-env.get": CodeEnvDetailsSchema,
		"code-env.list-logs": CodeEnvLogSummaryArraySchema,
		"code-env.get-log": {
			oneOf: [
				{
					type: "object",
					required: ["log", "bytes", "truncated", "tailed", "envLang", "envName", "logName",],
					properties: {
						log: { type: "string", },
						bytes: { type: "integer", minimum: 0, },
						truncated: { type: "boolean", },
						tailed: { type: "boolean", },
						envLang: { enum: ["PYTHON", "R",], },
						envName: { type: "string", },
						logName: { type: "string", },
					},
				},
				{
					type: "object",
					required: ["path", "bytes", "truncated", "tailed", "envLang", "envName", "logName",],
					properties: {
						path: { type: "string", },
						bytes: { type: "integer", minimum: 0, },
						truncated: { type: "boolean", },
						tailed: { type: "boolean", },
						envLang: { enum: ["PYTHON", "R",], },
						envName: { type: "string", },
						logName: { type: "string", },
					},
				},
			],
		},
		"code-env.version": CodeEnvVersionForProjectSchema,
		"code-env.usages": CodeEnvUsageArraySchema,
		"code.run": {
			type: "object",
			additionalProperties: false,
			required: [
				"outcome",
				"success",
				"scenarioId",
				"triggerId",
				"triggerRunId",
				"elapsedMs",
				"pollCount",
				"output",
				"logTruncated",
				"maxLogBytes",
				"cleanup",
			],
			properties: {
				outcome: { type: "string", },
				success: { type: "boolean", },
				scenarioId: { type: "string", },
				triggerId: { type: "string", },
				triggerRunId: { type: "string", },
				runId: { type: "string", },
				cancelled: { const: true, },
				next: { type: "array", items: { type: "array", items: { type: "string", }, }, },
				elapsedMs: { type: "number", minimum: 0, },
				pollCount: { type: "integer", minimum: 0, },
				output: { type: "string", },
				outputTruncated: { const: true, },
				outputOmittedBytes: { type: "integer", minimum: 0, },
				log: { type: "string", },
				logTruncated: { type: "boolean", },
				maxLogBytes: { type: "integer", minimum: 0, },
				timedOut: { const: true, },
				timeoutMs: { type: "integer", minimum: 0, },
				cleanup: {
					type: "object",
					additionalProperties: false,
					required: ["status",],
					properties: {
						status: { enum: ["deleted", "kept", "failed",], },
						error: { type: "string", },
					},
				},
			},
		},
		"notebook.list-jupyter": JupyterNotebookSummaryArraySchema,
		"notebook.get-jupyter": JupyterNotebookContentSchema,
		"notebook.sessions-jupyter": NotebookSessionArraySchema,
		"notebook.list-sql": SqlNotebookSummaryArraySchema,
		"notebook.get-sql": SqlNotebookContentSchema,
		"notebook.history-sql": SqlNotebookHistorySchema,
		"notebook.save-jupyter": NOTEBOOK_SAVE_OUTPUT_SCHEMA,
		"notebook.save-sql": NOTEBOOK_SAVE_SQL_OUTPUT_SCHEMA,
		"project-library.list": { type: "array", items: PROJECT_LIBRARY_ITEM_OUTPUT_SCHEMA, },
		"project-library.get-bytes": {
			type: "object",
			additionalProperties: false,
			required: ["path", "bytes", "sha256",],
			properties: {
				path: { type: "string", },
				bytes: { type: "integer", minimum: 0, },
				sha256: { type: "string", pattern: "^[a-f0-9]{64}$", },
			},
		},
		"project-library.put": {
			type: "object",
			additionalProperties: false,
			required: ["updated", "bytes", "sha256",],
			properties: {
				updated: { type: "string", },
				bytes: { type: "integer", minimum: 0, },
				sha256: { type: "string", pattern: "^[a-f0-9]{64}$", },
				beforeSha256: { type: "string", pattern: "^[a-f0-9]{64}$", },
			},
		},
		"project-library.diff": {
			type: "object",
			additionalProperties: false,
			required: [
				"path",
				"unchanged",
				"added",
				"removed",
				"diff",
				"diffTruncated",
				"localSha256",
				"localBytes",
				"maxLines",
			],
			properties: {
				path: { type: "string", },
				unchanged: { type: "boolean", },
				added: { type: "integer", minimum: 0, },
				removed: { type: "integer", minimum: 0, },
				diff: { type: "string", },
				diffTruncated: { type: "boolean", },
				binary: { type: "boolean", },
				remoteAbsent: { type: "boolean", },
				remoteSha256: { type: "string", pattern: "^[a-f0-9]{64}$", },
				remoteBytes: { type: "integer", minimum: 0, },
				localSha256: { type: "string", pattern: "^[a-f0-9]{64}$", },
				localBytes: { type: "integer", minimum: 0, },
				maxLines: { type: "integer", minimum: 0, },
			},
		},
		"app.manifest-snapshot": {
			type: "object",
			required: [
				"projectKey",
				"projectAppType",
				"appId",
				"version",
				"versionNotes",
				"manifestHash",
				"manifest",
			],
			properties: {
				projectKey: { type: "string", },
				projectAppType: { type: ["string", "null",], },
				appId: { type: ["string", "null",], },
				version: { type: ["string", "null",], },
				versionNotes: { type: ["string", "null",], },
				manifestHash: { type: "string", pattern: "^[a-f0-9]{64}$", },
				manifest: { type: "object", },
			},
		},
		"app.save-instance-manifest": MANIFEST_SAVE_OUTPUT_SCHEMA,
		"ml-task.settings-summary": {
			type: "object",
			required: ["analysisId", "mlTaskId", "features", "algorithms", "hint", "optionalNext",],
			properties: {
				...ML_TASK_FIELDS,
				taskType: { type: "string", },
				predictionType: { type: "string", },
				backendType: { type: "string", },
				target: { type: "string", },
				guessPolicy: { type: "string", },
				metric: { type: "string", },
				features: ML_FEATURE_ROLES,
				split: { type: "object", },
				algorithms: {
					type: "object",
					required: ["enabled", "disabled",],
					properties: {
						enabled: { type: "array", items: { type: "string", }, },
						disabled: { type: "integer", minimum: 0, },
					},
				},
			},
		},
		"ml-task.evaluate": {
			type: "object",
			required: ["analysisId", "mlTaskId", "total", "candidates",],
			properties: {
				...ML_TASK_FIELDS,
				total: { type: "integer", minimum: 0, },
				omitted: { type: "integer", minimum: 1, },
				candidates: {
					type: "array",
					maxItems: 10,
					items: {
						type: "object",
						required: ["id",],
						properties: {
							id: { type: "string", },
							trainState: { type: "string", },
							algorithm: { type: "string", },
							predictionType: { type: "string", },
							target: { type: "string", },
							features: ML_FEATURE_ROLES,
							split: {
								type: "object",
								required: ["heldOut",],
								properties: {
									heldOut: { type: "boolean", },
									trainRows: { type: "integer", minimum: 0, },
									testRows: { type: "integer", minimum: 0, },
								},
							},
							auc: { type: "number", minimum: 0, maximum: 1, },
							aucSource: { enum: ["perf.tiMetrics.auc", "perf.auc",], },
							notes: { type: "array", items: { type: "string", }, },
						},
					},
				},
			},
		},
		"app.tile-add": TILE_OUTPUT_SCHEMA,
		"app.tile-update": TILE_OUTPUT_SCHEMA,
		"app.tile-move": TILE_OUTPUT_SCHEMA,
		"app.tile-remove": TILE_OUTPUT_SCHEMA,
		"environment.report": {
			type: "object",
			required: [
				"readOnly",
				"generatedAt",
				"projectKey",
				"projectKeySource",
				"summary",
				...ENVIRONMENT_SECTIONS,
				"nextActions",
			],
			properties: {
				readOnly: { const: true, },
				generatedAt: { type: "string", },
				projectKey: { type: ["string", "null",], },
				projectKeySource: { enum: ["argument", "client_default", null,], },
				summary: { type: "object", },
				...Object.fromEntries(ENVIRONMENT_SECTIONS.map(name => [name, {
					type: "object",
					required: ["status", "sources", "nextActions",],
					properties: {
						status: {
							enum: [
								"available",
								"partial",
								"permission_denied",
								"not_available",
								"not_found",
								"unknown",
								"error",
								"skipped",
							],
						},
						sources: {
							type: "array",
							items: { type: "object", required: ["method", "path", "outcome",], },
						},
						data: { type: name === "codeEnvs" ? "array" : "object", },
						truncated: { type: "boolean", },
						nextActions: { type: "array", items: { type: "string", }, },
					},
				},],),),
				nextActions: { type: "array", items: { type: "string", }, },
			},
		},
		"project.doctor": {
			type: "object",
			required: ["projectKey", "status", "summary", "checks", "limits",],
			properties: {
				projectKey: { type: "string", },
				status: { enum: ["ok", "issues", "partial", "unavailable",], },
				summary: { type: "object", required: ["issueCount", "errorCount", "warningCount",], },
				checks: {
					type: "array",
					items: {
						type: "object",
						required: ["id", "status", "complete", "total", "checked", "issues", "unverified",],
						properties: {
							id: { enum: ["recipes", "datasets", "scenarios", "apps", "models", "schemas",], },
							status: { enum: ["ok", "issues", "partial", "unavailable", "not_applicable",], },
							complete: { type: "boolean", },
							issues: {
								type: "array",
								items: {
									type: "object",
									required: ["code", "severity", "object", "message", "evidence", "next",],
									properties: {
										next: { type: "array", items: { type: "array", items: { type: "string", }, }, },
									},
								},
							},
							unverified: { type: "array", items: { type: "object", required: ["reason",], }, },
						},
					},
				},
				limits: { type: "object", },
			},
		},
		"project.get": settingsOutputSchema(ProjectDetailsSchema, PROJECT_GET_DROPPED_KEYS, {
			deniedPermissions: {
				type: "array",
				items: { type: "string", },
				description: "Permission flags DSS reports as false; absent flags are granted.",
			},
		},),
		"project.metadata": ProjectMetadataSchema,
		"data-quality.current-status": DataQualityCurrentStatusSchema,
		"connection.admin-list": {
			type: "array",
			items: {
				type: "object",
				additionalProperties: false,
				required: ["name",],
				properties: {
					name: { type: "string", },
					type: { type: "string", },
					usableBy: { type: "string", },
					credentialsMode: { type: "string", },
					allowWrite: { type: "boolean", },
					allowManagedDatasets: { type: "boolean", },
					allowManagedFolders: { type: "boolean", },
					maxActivities: { type: "number", },
					allowedGroups: { type: "array", items: { type: "string", }, },
					malformed: { const: true, },
				},
			},
		},
		"dataset.get": settingsOutputSchema(DatasetDetailsSchema, DATASET_GET_DROPPED_KEYS,),
		"dataset.schema": DatasetSchemaSchema,
		"dataset.import-file": {
			anyOf: [
				{
					type: "object",
					additionalProperties: false,
					required: [
						"imported",
						"resource",
						"projectKey",
						"fileName",
						"format",
						"formatInferred",
						"normalized",
						"sourceBytes",
						"bytes",
						"rows",
						"columns",
						"schemaSource",
						"bomRemoved",
						"stages",
					],
					properties: {
						imported: { type: "string", },
						resource: { const: "dataset", },
						projectKey: { type: "string", },
						fileName: { type: "string", },
						format: { enum: IMPORT_FILE_FORMATS, },
						formatInferred: { type: "boolean", },
						normalized: { type: "boolean", },
						sourceBytes: { type: "integer", minimum: 0, },
						bytes: { type: "integer", minimum: 0, },
						rows: { type: ["integer", "null",], minimum: 0, },
						columns: IMPORT_FILE_COLUMNS_OUTPUT_SCHEMA,
						schemaSource: { enum: ["header", "explicit", "inferred", "detected",], },
						bomRemoved: { type: "boolean", },
						stages: { type: "array", items: { type: "string", }, },
					},
				},
				{
					type: "object",
					additionalProperties: false,
					required: [
						"dryRun",
						"action",
						"resource",
						"name",
						"projectKey",
						"fileName",
						"format",
						"formatInferred",
						"normalized",
						"sourceBytes",
						"bytes",
						"rows",
						"columns",
						"schemaSource",
						"bomRemoved",
						"plannedStages",
					],
					properties: {
						dryRun: { const: true, },
						action: { const: "import-file", },
						resource: { const: "dataset", },
						name: { type: "string", },
						projectKey: { type: "string", },
						fileName: { type: "string", },
						format: { enum: IMPORT_FILE_FORMATS, },
						formatInferred: { type: "boolean", },
						normalized: { type: "boolean", },
						sourceBytes: { type: "integer", minimum: 0, },
						bytes: { type: "integer", minimum: 0, },
						rows: { type: ["integer", "null",], minimum: 0, },
						columns: {
							anyOf: [IMPORT_FILE_COLUMNS_OUTPUT_SCHEMA, { type: "null", },],
						},
						schemaSource: { enum: ["header", "explicit", "inferred", "detected",], },
						bomRemoved: { type: "boolean", },
						plannedStages: { type: "array", items: { type: "string", }, },
					},
				},
				{
					type: "object",
					additionalProperties: false,
					required: [
						"imported",
						"resource",
						"projectKey",
						"mode",
						"fileName",
						"bytes",
						"formatType",
						"formatParams",
						"formatSource",
						"rows",
						"rowsExact",
						"columns",
						"schemaSource",
						"stages",
					],
					properties: {
						imported: { type: "string", },
						resource: { const: "dataset", },
						projectKey: { type: "string", },
						mode: { const: "native", },
						fileName: { type: "string", },
						bytes: { type: "integer", minimum: 0, },
						formatType: { type: "string", },
						formatParams: { type: "object", additionalProperties: true, },
						formatSource: { enum: ["detected", "explicit",], },
						rows: { type: "integer", minimum: 0, },
						rowsExact: { type: "boolean", },
						columns: IMPORT_FILE_COLUMNS_OUTPUT_SCHEMA,
						schemaSource: { const: "detected", },
						stages: { type: "array", items: { type: "string", }, },
					},
				},
				{
					type: "object",
					additionalProperties: false,
					required: [
						"dryRun",
						"action",
						"resource",
						"name",
						"projectKey",
						"mode",
						"fileName",
						"bytes",
						"formatType",
						"formatParams",
						"plannedStages",
					],
					properties: {
						dryRun: { const: true, },
						action: { const: "import-file", },
						resource: { const: "dataset", },
						name: { type: "string", },
						projectKey: { type: "string", },
						mode: { const: "native", },
						fileName: { type: "string", },
						bytes: { type: "integer", minimum: 0, },
						formatType: { type: ["string", "null",], },
						formatParams: {
							anyOf: [{ type: "object", additionalProperties: true, }, { type: "null", },],
						},
						plannedStages: { type: "array", items: { type: "string", }, },
					},
				},
			],
		},
		"job.wait": JobWaitResultSchema,
		"job.monitor": { anyOf: [JobWaitResultSchema, JobMonitorAggregateSchema,], },
		"scenario.get": ScenarioDetailsSchema,
		"scenario.status": ScenarioStatusSchema,
		"flow-zone.list": FlowZoneArraySchema,
		"flow-zone.get": FlowZoneSchema,
		"sql.query": {
			anyOf: [
				SqlQueryResponseSchema,
				{
					type: "object",
					required: ["queryId", "rowCount", "preview",],
					additionalProperties: true,
					properties: {
						queryId: { type: "string", },
						rowCount: { type: "number", },
						preview: { type: "array", items: true, },
						truncated: { type: "boolean", },
						outputPath: { type: "string", },
						written: { type: "string", },
					},
				},
			],
		},
		"recipe.get-payload": RECIPE_PAYLOAD_OUTPUT_SCHEMA,
		"recipe.cat": RECIPE_PAYLOAD_OUTPUT_SCHEMA,
		// `*.list` and the four large reads default to compact shapes; `--full`
		// returns the DSS objects.
		...compactListOutputSchemas(),
		...compactReadOutputSchemas(),
	};
}
