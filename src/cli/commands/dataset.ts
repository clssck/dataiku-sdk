import { DataikuError, } from "../../errors.js";
import {
	assertDatasetTypeCreatable,
	buildDatasetCreateBody,
} from "../../resources/dataset-create.js";
import {
	assertImportDatasetName,
	IMPORT_STAGES,
	importCollisionError,
	importStageError,
	importStagesFor,
	loadImportInput,
	readImportSchemaFile,
} from "../../resources/dataset-file-import.js";
import {
	inspectNativeImportInput,
	KNOWN_DSS_FORMAT_TYPES,
} from "../../resources/dataset-native-import.js";
import type { DatasetDataSelection, } from "../../resources/datasets.js";
import { deepMerge, } from "../../utils/deep-merge.js";
import { isRecord, } from "../../utils/records.js";
import { compareStrings, stableHash, } from "../../utils/stable-hash.js";
import { jsonInput, num, schemaColumnsInput, splitCsvFlag, unknownJsonInput, } from "../coerce.js";
import { executionMode, } from "../flags.js";
import {
	datasetSourceSummary,
	datasetSqlSourceFromFlags,
	nativeImportFromFlags,
} from "../helpers/dataset.js";
import { moveCreatedItemsToZone, resolveFlowZoneIdFromFlags, } from "../helpers/flow-zone.js";
import { enqueueCliWarning, readIfExists, skipResult, } from "../output.js";
import { commandUsage, withUsage, } from "../syntax.js";
import type { CommandMeta, } from "../types.js";
import { requireArgs, UsageError, } from "../usage.js";

// ---------------------------------------------------------------------------
// Assertions: deterministic schema comparison
// ---------------------------------------------------------------------------

export interface DatasetSchemaDifference {
	/** Path from the schema root in dot/bracket notation, e.g. `columns[2].type`. */
	path: string;
	kind: "added" | "removed" | "changed";
	/** SHA-256 of the deterministic JSON rendering of the expected subtree. */
	expectedHash?: string;
	/** SHA-256 of the deterministic JSON rendering of the actual subtree. */
	actualHash?: string;
}

export interface DatasetSchemaComparison {
	equal: boolean;
	expectedHash: string;
	actualHash: string;
	differences: DatasetSchemaDifference[];
	totalDifferences: number;
	differencesTruncated: boolean;
}

const MAX_SCHEMA_DIFFERENCES = 50;

function appendSchemaPath(parent: string, key: string,): string {
	return /^[A-Za-z_$][A-Za-z0-9_$]*$/.test(key,)
		? (parent ? `${parent}.${key}` : key)
		: `${parent}[${JSON.stringify(key,)}]`;
}

function collectSchemaDifferences(
	expected: unknown,
	actual: unknown,
	path: string,
	acc: { items: DatasetSchemaDifference[]; total: number; },
): void {
	// Hash equality is the deterministic equivalence test: structurally equal
	// subtrees (any key order) match exactly and are never descended into.
	if (stableHash(expected,) === stableHash(actual,)) return;

	if (isRecord(expected,) && isRecord(actual,)) {
		const keys = [...new Set([...Object.keys(expected,), ...Object.keys(actual,),],),].sort(
			compareStrings,
		);
		for (const key of keys) {
			const nextPath = appendSchemaPath(path, key,);
			const hasExpected = key in expected;
			const hasActual = key in actual;
			if (hasExpected && hasActual) {
				collectSchemaDifferences(expected[key], actual[key], nextPath, acc,);
				continue;
			}
			acc.total += 1;
			if (acc.items.length < MAX_SCHEMA_DIFFERENCES) {
				acc.items.push({
					path: nextPath,
					kind: hasActual ? "added" : "removed",
					...(hasActual
						? { actualHash: stableHash(actual[key],), }
						: { expectedHash: stableHash(expected[key],), }),
				},);
			}
		}
		return;
	}

	if (Array.isArray(expected,) && Array.isArray(actual,)) {
		const shared = Math.min(expected.length, actual.length,);
		for (let i = 0; i < shared; i++) {
			collectSchemaDifferences(expected[i], actual[i], `${path}[${i}]`, acc,);
		}
		for (let i = shared; i < expected.length; i++) {
			acc.total += 1;
			if (acc.items.length < MAX_SCHEMA_DIFFERENCES) {
				acc.items.push({
					path: `${path}[${i}]`,
					kind: "removed",
					expectedHash: stableHash(expected[i],),
				},);
			}
		}
		for (let i = shared; i < actual.length; i++) {
			acc.total += 1;
			if (acc.items.length < MAX_SCHEMA_DIFFERENCES) {
				acc.items.push({
					path: `${path}[${i}]`,
					kind: "added",
					actualHash: stableHash(actual[i],),
				},);
			}
		}
		return;
	}

	acc.total += 1;
	if (acc.items.length < MAX_SCHEMA_DIFFERENCES) {
		acc.items.push({
			path: path || "$",
			kind: "changed",
			expectedHash: stableHash(expected,),
			actualHash: stableHash(actual,),
		},);
	}
}

/**
 * Compare two schema values deterministically — object key order never matters
 * — and report each structural difference as a concise per-path entry carrying
 * subtree hashes instead of subtree values.
 */
export function compareDatasetSchemas(
	expected: unknown,
	actual: unknown,
): DatasetSchemaComparison {
	const acc = { items: [], total: 0, } as {
		items: DatasetSchemaDifference[];
		total: number;
	};
	collectSchemaDifferences(expected, actual, "", acc,);
	return {
		equal: acc.items.length === 0,
		expectedHash: stableHash(expected,),
		actualHash: stableHash(actual,),
		differences: acc.items,
		totalDifferences: acc.total,
		differencesTruncated: acc.items.length < acc.total,
	};
}

/** `--columns` / `--partitions` read selection (served by the POST variant of the data endpoint). */
function dataSelectionFromFlags(f: Record<string, string | boolean>,): DatasetDataSelection {
	const columns = splitCsvFlag(f["columns"],);
	return {
		...(columns.length > 0 ? { columns, } : {}),
		...(typeof f["partitions"] === "string" ? { partitions: f["partitions"], } : {}),
	};
}

export const datasetCommands: Record<string, CommandMeta> = withUsage("dataset", {
	list: {
		handler: (c, _a, f,) => c.datasets.list(f["project-key"] as string | undefined,),
		description: "List all datasets in a project.",
		examples: ["dss dataset list", "dss dataset list --project-key MYPROJ",],
	},
	rename: {
		handler: async (c, a, f,) => {
			requireArgs(a, 2, commandUsage("dataset", "rename",),);
			await c.datasets.rename(a[0], a[1], f["project-key"] as string | undefined,);
			return { renamed: a[0], to: a[1], };
		},
		description: "Rename a dataset (updates downstream flow references).",
		examples: ["dss dataset rename old_ds new_ds",],
	},
	"list-partitions": {
		handler: (c, a, f,) => {
			requireArgs(a, 1, commandUsage("dataset", "list-partitions",),);
			return c.datasets.listPartitions(a[0], f["project-key"] as string | undefined,);
		},
		description: "List the partitions of a partitioned dataset.",
		examples: ["dss dataset list-partitions events",],
	},
	clear: {
		handler: async (c, a, f,) => {
			requireArgs(a, 1, commandUsage("dataset", "clear",),);
			const partitions = f["partitions"] as string | undefined;
			await c.datasets.clear(a[0], partitions, f["project-key"] as string | undefined,);
			return { cleared: a[0], partitions: partitions ?? "ALL", };
		},
		description: "Clear a dataset's data (all, or a partition spec); keeps the dataset.",
		examples: ["dss dataset clear staging", "dss dataset clear events --partitions 2024-01",],
	},
	get: {
		handler: (c, a, f,) => {
			requireArgs(a, 1, commandUsage("dataset", "get",),);
			return c.datasets.get(a[0], f["project-key"] as string | undefined,);
		},
		description:
			"Get the settings for a dataset (compact by default: empty values and metrics/version metadata are dropped, structure kept for get-edit-update; --full returns the raw DSS object).",
		examples: ["dss dataset get orders", "dss dataset get orders --project-key MYPROJ",],
	},
	schema: {
		handler: (c, a, f,) => {
			requireArgs(a, 1, commandUsage("dataset", "schema",),);
			return c.datasets.schema(a[0], f["project-key"] as string | undefined,);
		},
		description: "Show the column schema of a dataset.",
		examples: ["dss dataset schema orders",],
	},
	source: {
		handler: async (c, a, f,) => {
			requireArgs(a, 1, commandUsage("dataset", "source",),);
			return datasetSourceSummary(
				await c.datasets.get(a[0], f["project-key"] as string | undefined,),
			);
		},
		description: "Show backing connection, catalog/schema/table, path, and format for a dataset.",
		examples: ["dss dataset source orders",],
	},
	files: {
		handler: (c, a, f,) => {
			requireArgs(a, 1, commandUsage("dataset", "files",),);
			return c.datasets.listUploadedFiles(a[0], f["project-key"] as string | undefined,);
		},
		description: "List files stored by an UploadedFiles dataset.",
		examples: ["dss dataset files uploaded_input",],
	},
	"upload-file": {
		handler: (c, a, f,) => {
			const usage = commandUsage("dataset", "upload-file",);
			requireArgs(a, 2, usage,);
			const fileName = f["file-name"] as string | undefined;
			if (!fileName || fileName.trim() === "") {
				throw new UsageError(`--file-name is required. Usage: ${usage}`,);
			}
			return c.datasets.uploadDatasetFile(a[0], a[1], {
				fileName,
				projectKey: f["project-key"] as string | undefined,
			},);
		},
		description: "Add one new file to an UploadedFiles dataset and verify the stored byte length.",
		examples: [
			"dss dataset upload-file uploaded_input ./input.csv --file-name input.csv",
		],
	},
	"refresh-schema": {
		handler: async (c, a, f,) => {
			const usage = commandUsage("dataset", "refresh-schema",);
			requireArgs(a, 1, usage,);
			const columns = schemaColumnsInput(f, usage,);
			const pk = f["project-key"] as string | undefined;
			if (executionMode(f,).dryRun) {
				const current = await c.datasets.schema(a[0], pk,);
				return {
					dryRun: true,
					action: "refresh-schema",
					resource: "dataset",
					name: a[0],
					current,
					next: { columns, },
				};
			}
			await c.datasets.updateSchema(a[0], columns, pk,);
			return { updated: a[0], resource: "dataset", schema: { columns, }, };
		},
		description: "Replace a dataset schema through the DSS schema endpoint.",
		examples: [
			`dss dataset refresh-schema orders --data '{"columns":[{"name":"id","type":"bigint"}]}' --dry-run`,
		],
	},
	"validate-build": {
		handler: (c, a, f,) => {
			requireArgs(a, 1, commandUsage("dataset", "validate-build",),);
			return c.datasets.validateBuildSettings(a[0], f["project-key"] as string | undefined,);
		},
		description: "Check common dataset settings that can make file-backed builds fail.",
		examples: ["dss dataset validate-build orders",],
	},
	preview: {
		handler: async (c, a, f,) => {
			const previewUsage = commandUsage("dataset", "preview",);
			requireArgs(a, 1, previewUsage,);
			const requestedRows = num(f["max-rows"], "--max-rows",);
			if (
				requestedRows !== undefined && (!Number.isSafeInteger(requestedRows,) || requestedRows <= 0)
			) {
				throw new UsageError(
					`--max-rows must be a positive integer (got "${
						String(f["max-rows"],)
					}"). Usage: ${previewUsage}`,
					"validation_failed",
				);
			}
			// Agents ask for "all rows" with a large number; serve the 500-row public
			// maximum instead of failing, and let the truncation warning say if more exist.
			const maxRows = requestedRows === undefined ? undefined : Math.min(requestedRows, 500,);
			const result = await c.datasets.preview(a[0], {
				maxRows,
				projectKey: f["project-key"] as string | undefined,
				timeoutMs: num(f["timeout"], "--timeout",),
				...dataSelectionFromFlags(f,),
			},);
			if (result.truncated) {
				enqueueCliWarning({
					code: "dataset_preview_truncated",
					message: `Preview of '${
						a[0]
					}' stopped at the ${result.limit}-row cap; the dataset has more rows. ${
						result.limit >= 500
							? "The preview cap of 500 rows is the public maximum; use `dss dataset download` for more rows."
							: "Re-run with --max-rows N (up to 500) for more rows."
					}`,
					dataset: a[0],
					rows: result.rowCount,
					limit: result.limit,
				},);
			}
			return result;
		},
		description:
			"Preview rows (--limit and --rows alias --max-rows, cap 500). Narrow with --columns COLS and --partitions SPEC. Returns { columns, rows, rowCount, truncated, limit }; dataset_preview_truncated warns when more rows exist.",
		examples: [
			"dss dataset preview orders",
			"dss dataset preview orders --limit 5 --columns id,amount",
		],
	},
	"assert-count": {
		handler: async (c, a, f,) => {
			const assertUsage = commandUsage("dataset", "assert-count",);
			requireArgs(a, 1, assertUsage,);
			const expected = num(f["expected"], "--expected",);
			if (expected === undefined || !Number.isSafeInteger(expected,) || expected < 0) {
				throw new UsageError(
					`--expected must be a non-negative integer (got "${String(f["expected"],)}"). `
						+ `Usage: ${assertUsage}`,
					"validation_failed",
				);
			}
			const result = await c.datasets.assertRowCount(
				a[0],
				expected,
				f["project-key"] as string | undefined,
			);
			return { ...result, dataset: a[0], };
		},
		description:
			"Stream the dataset and assert it holds exactly --expected rows, probing at most N+1 rows. Returns { satisfied, expected, count, exact }; a mismatch exits 4 with assertion_failed.",
		examples: ["dss dataset assert-count orders --expected 1000",],
	},
	"assert-schema": {
		handler: async (c, a, f,) => {
			const assertUsage = commandUsage("dataset", "assert-schema",);
			requireArgs(a, 1, assertUsage,);
			const expected = unknownJsonInput(f,);
			if (expected === undefined) {
				throw new UsageError(
					`--data, --data-file, or --stdin is required. Usage: ${assertUsage}`,
				);
			}
			const actual = await c.datasets.getSchemaObject(
				a[0],
				f["project-key"] as string | undefined,
			);
			const comparison = compareDatasetSchemas(expected, actual,);
			return {
				satisfied: comparison.equal,
				dataset: a[0],
				expectedHash: comparison.expectedHash,
				actualHash: comparison.actualHash,
				totalDifferences: comparison.totalDifferences,
				...(comparison.differencesTruncated ? { differencesTruncated: true, } : {}),
				differences: comparison.differences,
			};
		},
		description:
			"Assert the dataset's full schema equals the expected schema object; reports concise per-path differences with sha256 subtree hashes. A mismatch exits 4 with assertion_failed.",
		examples: [
			`dss dataset assert-schema orders --data-file expected-schema.json`,
			`dss dataset assert-schema orders --data '{"columns":[]}'`,
		],
	},
	metadata: {
		handler: (c, a, f,) => {
			requireArgs(a, 1, commandUsage("dataset", "metadata",),);
			return c.datasets.metadata(a[0], f["project-key"] as string | undefined,);
		},
		description: "Get dataset-level metadata.",
		examples: ["dss dataset metadata orders",],
	},
	"sync-hive-metastore": {
		handler: async (c, a, f,) => {
			await c.datasets.synchronizeHiveMetastore(a[0], f["project-key"] as string | undefined,);
			return { synchronized: a[0], resource: "dataset", };
		},
		description:
			"Create or update the Hive table of an HDFS dataset to match its schema (Hive metastore sync). HDFS datasets only.",
		examples: ["dss dataset sync-hive-metastore web_logs",],
	},
	"update-from-hive": {
		handler: async (c, a, f,) => {
			await c.datasets.updateFromHive(a[0], f["project-key"] as string | undefined,);
			return { updated: a[0], resource: "dataset", };
		},
		description:
			"Update an HDFS dataset's path, schema, partitioning, and format from its Hive metastore table. HDFS datasets only.",
		examples: ["dss dataset update-from-hive web_logs --plan",],
	},
	"metadata-set": {
		handler: async (c, a, f,) => {
			const usage = commandUsage("dataset", "metadata-set",);
			requireArgs(a, 1, usage,);
			// Validated identically for live, --plan, and --dry-run: the JSON
			// input replaces the server metadata object verbatim (faithful PUT;
			// no client-side merge).
			const metadata = jsonInput(f,);
			if (metadata === undefined) {
				throw new UsageError(
					`--data, --data-file, or --stdin is required. Usage: ${usage}`,
				);
			}
			const pk = f["project-key"] as string | undefined;
			const merge = f["merge"] === true;
			if (merge && (metadata === null || typeof metadata !== "object" || Array.isArray(metadata,))) {
				throw new UsageError("--merge needs a JSON object.", "validation_failed",);
			}
			// --merge: the given top-level keys replace the current ones; the rest
			// (checklists, custom, tags DSS requires) is sent back as read.
			const next = merge
				? { ...await c.datasets.metadata(a[0], pk,), ...metadata, }
				: metadata;
			if (executionMode(f,).dryRun) {
				// Without --merge, zero HTTP: the replacement JSON is validated and
				// echoed as-is (faithful replace means the PUT body is exactly this object).
				return {
					dryRun: true,
					action: "metadata-set",
					resource: "dataset",
					name: a[0],
					...(merge ? { merge, } : {}),
					next,
				};
			}
			try {
				const updated = await c.datasets.updateMetadata(a[0], next, pk,);
				return { updated: a[0], resource: "dataset", metadata: updated, };
			} catch (error) {
				// DSS rejects a partial object ("checklists are missing"): point at --merge.
				if (!merge && error instanceof DataikuError && error.status === 400) {
					error.retryHint =
						"metadata-set replaces the whole object. Pass --merge to change only the given fields, or send the full object from dss dataset metadata with your edits.";
				}
				throw error;
			}
		},
		description:
			"Replace dataset-level metadata with the given JSON object (faithful PUT: GET, edit, PUT full object). --merge sends the current metadata with the given top-level fields replaced (e.g. only description).",
		examples: [
			`dss dataset metadata-set orders --data '{"label":"Orders","tags":["prod"]}' --dry-run`,
			`dss dataset metadata-set orders --data '{"description":"Cleaned orders"}' --merge`,
			'echo \'{"label":"Orders"}\' | dss dataset metadata-set orders --stdin',
		],
	},
	create: {
		handler: async (c, _a, f,) => {
			const pk = f["project-key"] as string | undefined;
			const name = f["name"] as string | undefined;
			const connection = f["connection"] as string | undefined;
			const dsType = f["type"] as string | undefined;
			if (!name || !dsType) {
				throw new UsageError(
					`--name and --type are required. Usage: ${commandUsage("dataset", "create",)}`,
				);
			}
			assertDatasetTypeCreatable(dsType,);
			if (!connection && dsType.toLowerCase() !== "uploadedfiles") {
				throw new UsageError("--connection is required unless --type is UploadedFiles.",);
			}
			const sqlSource = datasetSqlSourceFromFlags(f, dsType,);
			const hasSqlSource = sqlSource.table !== undefined || sqlSource.query !== undefined;
			const payload = {
				datasetName: name,
				connection,
				dsType,
				projectKey: pk,
				...sqlSource,
			};
			const zoneId = await resolveFlowZoneIdFromFlags(c, f, pk,);
			if (f["if-not-exists"] === true || executionMode(f,).dryRun) {
				const list = await c.datasets.list(pk,);
				const existing = list.find((d,) => d.name === name,);
				if (existing && f["if-not-exists"] === true && !executionMode(f,).dryRun) {
					return skipResult("dataset", name, "exists", { current: existing, },);
				}
				if (executionMode(f,).dryRun) {
					return {
						dryRun: true,
						action: "create",
						resource: "dataset",
						name,
						payload,
						...(hasSqlSource
							? {
								request: {
									method: "POST",
									endpoint: `/public/api/projects/${
										encodeURIComponent(c.resolveProjectKey(pk,),)
									}/datasets/`,
									body: buildDatasetCreateBody({
										...payload,
										projectKey: c.resolveProjectKey(pk,),
									},),
								},
								schemaDetection:
									"After the POST, DSS detects the schema (POST /actions/testAndDetectSettings/externalSQL) and it is stored (PUT /schema).",
							}
							: {}),
						...(existing ? { current: existing, } : {}),
						...(zoneId ? { zoneId, zoneMove: [{ objectId: name, objectType: "DATASET", },], } : {}),
					};
				}
			}
			await c.datasets.create(payload,);
			const detection = hasSqlSource ? await c.datasets.detectSqlSchema(name, pk,) : undefined;
			if (detection && !detection.detected) {
				enqueueCliWarning({
					code: "dataset_schema_not_detected",
					dataset: name,
					error: detection.error,
					hint:
						`The dataset was kept without columns. Fix the connection, table, or query, then set the columns with dss dataset refresh-schema ${name}.`,
				},);
			}
			const moved = await moveCreatedItemsToZone(
				c,
				f,
				[{ objectId: name, objectType: "DATASET", },],
				pk,
			);
			return {
				created: name,
				resource: "dataset",
				...(detection
					? {
						schemaDetected: detection.detected,
						columns: detection.columns,
						...(detection.error !== undefined ? { schemaError: detection.error, } : {}),
					}
					: {}),
				...moved,
			};
		},
		description: "For managed outputs use create-managed. SQL: --table or --query infers schema.",
		examples: [
			"dss dataset create --name uploads --type UploadedFiles",
			"dss dataset create --name sales --type Snowflake --connection sf --table SALES --schema PUBLIC",
			"dss dataset create --name big --type PostgreSQL --connection pg --query-file big.sql --dry-run",
		],
	},
	"create-managed": {
		handler: async (c, _a, f,) => {
			const usage = commandUsage("dataset", "create-managed",);
			const name = f["name"] as string | undefined;
			if (!name || name.trim() === "") {
				throw new UsageError(`--name is required. Usage: ${usage}`,);
			}
			const connection = f["connection"] as string | undefined;
			if (!connection || connection.trim() === "") {
				throw new UsageError(`--connection is required. Usage: ${usage}`,);
			}
			const pk = f["project-key"] as string | undefined;
			// Server-derived settings only: no fabricated defaults are merged in.
			const payload: Record<string, unknown> = {
				name,
				connection,
				...(typeof f["type-option-id"] === "string" ? { typeOptionId: f["type-option-id"], } : {}),
				...(typeof f["format-option-id"] === "string"
					? { formatOptionId: f["format-option-id"], }
					: {}),
				...(typeof f["copy-partitioning-from"] === "string"
					? {
						copyPartitioningFrom: {
							ref: f["copy-partitioning-from"],
							...(f["partitioning-folder"] === true ? { type: "FOLDER" as const, } : {}),
						},
					}
					: {}),
			};
			if (executionMode(f,).dryRun) {
				return { dryRun: true, action: "create-managed", resource: "dataset", ...payload, };
			}
			const created = await c.datasets.createManaged({
				name,
				connection,
				...(typeof f["type-option-id"] === "string" ? { typeOptionId: f["type-option-id"], } : {}),
				...(typeof f["format-option-id"] === "string"
					? { formatOptionId: f["format-option-id"], }
					: {}),
				...(typeof f["copy-partitioning-from"] === "string"
					? {
						copyPartitioningFrom: {
							ref: f["copy-partitioning-from"],
							...(f["partitioning-folder"] === true ? { type: "FOLDER" as const, } : {}),
						},
					}
					: {}),
			}, pk,);
			return {
				created: created.datasetName,
				resource: "dataset",
				managed: true,
				projectKey: created.projectKey,
				creationSettings: created.creationSettings,
			};
		},
		description:
			"Create a managed dataset via the dedicated endpoint: DSS derives storage/format details; you pick name, connection, and optional type/format/partitioning options.",
		examples: [
			"dss dataset create-managed --name orders_copy --connection filesystem_managed",
			"dss dataset create-managed --name events_parquet --connection s3_conn --format-option-id PARQUET_HIVE --dry-run",
			"dss dataset create-managed --name partitioned --connection s3_conn --copy-partitioning-from raw_events",
		],
	},
	"import-file": {
		handler: async (c, a, f,) => {
			requireArgs(a, 2, commandUsage("dataset", "import-file",),);
			const [name, localPath,] = a;
			const pk = f["project-key"] as string | undefined;
			const schemaFile = f["schema-file"] as string | undefined;
			const requestedFormat = f["format"] as string | undefined;
			assertImportDatasetName(name,);
			const native = nativeImportFromFlags(f, localPath,);
			if (native) {
				if (executionMode(f,).dryRun) {
					const input = inspectNativeImportInput(localPath, name, native,);
					const projectKey = c.resolveProjectKey(pk,);
					try {
						const existing = (await c.datasets.list(projectKey,)).find((d,) => d.name === name,);
						if (existing) throw importCollisionError(name, projectKey,);
					} catch (error) {
						throw importStageError(
							error,
							"check",
							["validate",],
							false,
							name,
							projectKey,
							IMPORT_STAGES,
							undefined,
							true,
						);
					}
					return {
						dryRun: true,
						action: "import-file",
						resource: "dataset",
						name,
						projectKey,
						mode: "native",
						fileName: input.fileName,
						bytes: input.bytes,
						formatType: input.formatType ?? null,
						formatParams: input.formatParams ?? null,
						plannedStages: [...IMPORT_STAGES,],
					};
				}
				const imported = await c.datasets.importFileNative(name, localPath, {
					projectKey: pk,
					...native,
				},);
				if (imported.rows === 0) {
					enqueueCliWarning({
						code: "dataset_import_no_rows",
						message:
							`DSS reads no rows from '${name}' with format ${imported.formatType}. If the file holds data, set the format: dss dataset update ${name} --data '{"formatParams":{...}}' (XML: rootPath; Excel: sheets), or delete it and rerun import-file with --format-type/--format-params.`,
						dataset: name,
						formatType: imported.formatType,
					},);
				}
				const { datasetName: nativeName, ...nativeRest } = imported;
				return { imported: nativeName, resource: "dataset", ...nativeRest, };
			}
			const columns = schemaFile === undefined ? undefined : readImportSchemaFile(schemaFile, name,);
			if (executionMode(f,).dryRun) {
				// Same local validation and name check as the real run; nothing is written.
				const input = await loadImportInput(localPath, name, requestedFormat, columns,);
				const projectKey = c.resolveProjectKey(pk,);
				try {
					const existing = (await c.datasets.list(projectKey,)).find((d,) => d.name === name,);
					if (existing) throw importCollisionError(name, projectKey,);
				} catch (error) {
					throw importStageError(
						error,
						"check",
						["validate",],
						false,
						name,
						projectKey,
						importStagesFor(input.format,),
					);
				}
				return {
					dryRun: true,
					action: "import-file",
					resource: "dataset",
					name,
					projectKey,
					fileName: input.fileName,
					format: input.format,
					formatInferred: input.inferred,
					normalized: input.normalized,
					sourceBytes: input.sourceBytes,
					bytes: input.payload!.byteLength,
					rows: input.rows,
					columns: input.columns?.map(({ name: column, type, },) => ({ name: column, type, }),) ?? null,
					schemaSource: input.schemaSource,
					bomRemoved: input.bomRemoved,
					plannedStages: importStagesFor(input.format,),
				};
			}
			const result = await c.datasets.importFile(name, localPath, {
				projectKey: pk,
				format: requestedFormat,
				columns,
			},);
			const { datasetName, ...rest } = result;
			return { imported: datasetName, resource: "dataset", ...rest, };
		},
		description:
			"New UploadedFiles dataset from a local file; refuses existing names. Canonical (--format, or .csv/.tsv/.tab/.json/.jsonl/.ndjson/.xlsx/.parquet): decoded locally. Native (--native, other files): uploaded as is, DSS detects format and schema, rows are read back. Errors name failedStage.",
		examples: [
			"dss dataset import-file customers ./customers.csv",
			"dss dataset import-file events ./events.jsonl --schema-file ./events.schema.json --project-key MYPROJ",
			"dss dataset import-file orders ./export.txt --format csv-semicolon",
			"dss dataset import-file budget ./budget.xlsx --native --sheet Q3",
			'dss dataset import-file stock ./stock.txt --format-type fixed --format-params \'{"offsets":"0,5,15"}\'',
		],
	},
	info: {
		handler: (c, a, f,) => {
			requireArgs(a, 1, commandUsage("dataset", "info",),);
			return c.datasets.info(a[0], f["project-key"] as string | undefined,);
		},
		description:
			"Get dataset info: type, connection, format, schema columns, flow recipes, buildability, data quality, and last modification (compact by default; --full returns the raw DSS info object).",
		examples: ["dss dataset info orders", "dss dataset info orders --project-key MYPROJ",],
	},
	"column-lineage": {
		handler: (c, a, f,) => {
			const usage = commandUsage("dataset", "column-lineage",);
			requireArgs(a, 2, usage,);
			const maxDatasetCount = num(f["max-dataset-count"], "--max-dataset-count",);
			if (
				maxDatasetCount !== undefined
				&& (!Number.isSafeInteger(maxDatasetCount,) || maxDatasetCount <= 0)
			) {
				throw new UsageError(
					`--max-dataset-count must be a positive integer (got "${String(f["max-dataset-count"],)}"). `
						+ `Usage: ${usage}`,
					"validation_failed",
				);
			}
			return c.datasets.getColumnLineage(a[0], a[1], {
				maxDatasetCount,
				projectKey: f["project-key"] as string | undefined,
			},);
		},
		description:
			"Get the full column lineage (auto-computed and manual) of a column; includes local and foreign project relations.",
		examples: [
			"dss dataset column-lineage orders customer_id",
			"dss dataset column-lineage orders customer_id --max-dataset-count 2000",
		],
	},
	download: {
		handler: async (c, a, f,) => {
			requireArgs(a, 1, commandUsage("dataset", "download",),);
			const result = await c.datasets.download(a[0], {
				outputPath: f["output"] as string | undefined,
				projectKey: f["project-key"] as string | undefined,
				limit: num(f["limit"], "--limit",),
				rawData: f["raw-data"] === true,
				...dataSelectionFromFlags(f,),
			},);
			if (result.truncated) {
				enqueueCliWarning({
					code: "dataset_download_truncated",
					message:
						`Download of '${a[0]}' stopped at the ${result.limit}-row cap; the dataset has more rows. `
						+ "Re-run with --limit N for more, or read inside a recipe (get_dataframe) for the full data.",
					dataset: a[0],
					rows: result.rows,
					limit: result.limit,
					path: result.path,
				},);
			}
			if (!f["output"]) {
				enqueueCliWarning({
					code: "dataset_download_default_location",
					message:
						`No --output was given, so '${
							a[0]
						}' was written to '${result.path}' in the current directory. `
						+ "Pass --output PATH to control the destination and avoid writing into your working tree.",
					dataset: a[0],
					path: result.path,
				},);
			}
			return result;
		},
		description:
			"Download up to --limit rows (default 100k) as CSV and return { path, rows, truncated, limit }; --columns COLS and --partitions SPEC narrow the read. Formula-like cells are neutralized for spreadsheets; --raw-data preserves exact bytes.",
		examples: [
			"dss dataset download orders",
			"dss dataset download orders --output ./data/",
			"dss dataset download orders --raw-data",
		],
	},
	clone: {
		handler: async (c, a, f,) => {
			const usage = commandUsage("dataset", "clone",);
			requireArgs(a, 2, usage,);
			const pk = f["project-key"] as string | undefined;
			const opts = {
				projectKey: pk,
				path: f["path"] as string | undefined,
				table: f["table"] as string | undefined,
				metastoreTableName: f["metastore-table"] as string | undefined,
				allowSamePath: f["allow-same-path"] === true,
			};
			const current = await c.datasets.get(a[0], pk,);
			const { buildDatasetCloneSettings, } = await import("../../resources/datasets.js");
			const next = buildDatasetCloneSettings(current, a[1], pk ?? c.resolveProjectKey(pk,), opts,);
			const zoneId = await resolveFlowZoneIdFromFlags(c, f, pk,);
			if (executionMode(f,).dryRun) {
				return {
					dryRun: true,
					action: "clone",
					resource: "dataset",
					source: a[0],
					target: a[1],
					current,
					next,
					...(zoneId ? { zoneId, zoneMove: [{ objectId: a[1], objectType: "DATASET", },], } : {}),
				};
			}
			const cloned = await c.datasets.clone(a[0], a[1], opts,);
			const moved = await moveCreatedItemsToZone(
				c,
				f,
				[{ objectId: a[1], objectType: "DATASET", },],
				pk,
			);
			return { ...cloned, resource: "dataset", ...moved, };
		},
		description: "Clone dataset settings into a new dataset, with storage/table overrides.",
		examples: [
			"dss dataset clone source_ds experiment_ds --path /dataiku/TEST/experiment_ds --dry-run",
			"dss dataset clone source_ds experiment_ds --allow-same-path",
		],
	},
	delete: {
		handler: async (c, a, f,) => {
			requireArgs(a, 1, commandUsage("dataset", "delete",),);
			const pk = f["project-key"] as string | undefined;
			if (executionMode(f,).dryRun || f["if-exists"] === true) {
				const current = await readIfExists(() => c.datasets.get(a[0], pk,),);
				if (!current) return skipResult("dataset", a[0], "missing",);
				if (executionMode(f,).dryRun) {
					return { dryRun: true, action: "delete", resource: "dataset", name: a[0], current, };
				}
			}
			await c.datasets.delete(a[0], pk,);
			return { deleted: a[0], resource: "dataset", };
		},
		description: "Delete a dataset.",
		examples: ["dss dataset delete orders", "dss dataset delete orders --if-exists",],
	},
	update: {
		handler: async (c, a, f,) => {
			requireArgs(a, 1, commandUsage("dataset", "update",),);
			const data = jsonInput(f,);
			if (!data) {
				throw new UsageError(
					`--data, --data-file, or --stdin is required. Usage: ${commandUsage("dataset", "update",)}`,
				);
			}
			const pk = f["project-key"] as string | undefined;
			if (executionMode(f,).dryRun) {
				const current = await c.datasets.get(a[0], pk,);
				const next = deepMerge(current, data,);
				const formatType = data["formatType"];
				if (
					typeof formatType === "string"
					&& !(KNOWN_DSS_FORMAT_TYPES as readonly string[]).includes(formatType,)
				) {
					enqueueCliWarning({
						code: "dataset_update_unknown_format_type",
						message: `formatType "${formatType}" is not a built-in DSS format (${
							KNOWN_DSS_FORMAT_TYPES.join(", ",)
						}); unless a plugin provides it, the update will fail and be written back.`,
						dataset: a[0],
						formatType,
					},);
				}
				return { dryRun: true, action: "update", resource: "dataset", name: a[0], current, next, };
			}
			await c.datasets.update(a[0], data, pk,);
			return { updated: a[0], resource: "dataset", };
		},
		description:
			"Update dataset settings via JSON merge; an unknown formatType is reverted and fails.",
		examples: [
			'dss dataset update orders --data \'{"tags":["production"]}\' --dry-run',
			"echo '{\"tags\":[]}' | dss dataset update orders --stdin",
		],
	},
},);
