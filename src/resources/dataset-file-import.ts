import * as fs from "node:fs";
import * as path from "node:path";
import { ClientValidationError, DataikuError, } from "../errors.js";
import {
	IMPORT_STAGES,
	type ImportColumn,
	type ImportStage,
	importStageDetails,
	invalidInput,
	LOCAL_SCHEMA_STAGES,
} from "./dataset-import-common.js";
import { analyzeDelimited, DELIMITED_SEPARATORS, } from "./dataset-import-delimited.js";
import { analyzeJsonImport, } from "./dataset-import-json.js";
import { analyzeParquetImport, inspectParquet, } from "./dataset-import-parquet.js";
import { inspectXlsx, } from "./dataset-import-xlsx.js";

export {
	IMPORT_COLUMN_TYPES,
	IMPORT_STAGES,
	type ImportColumn,
	type ImportStage,
} from "./dataset-import-common.js";
export { parseImportSchema, readImportSchemaFile, } from "./dataset-import-delimited.js";

/** Formats `dataset import-file` reads. */
export const IMPORT_FORMATS = [
	"csv",
	"tsv",
	"csv-semicolon",
	"json",
	"jsonl",
	"xlsx",
	"parquet",
] as const;
export type ImportFormat = typeof IMPORT_FORMATS[number];

/** File extensions that select a format when `--format` is absent. */
const EXTENSION_FORMATS: Readonly<Record<string, ImportFormat>> = {
	".csv": "csv",
	".tsv": "tsv",
	".tab": "tsv",
	".json": "json",
	".jsonl": "jsonl",
	".ndjson": "jsonl",
	".xlsx": "xlsx",
	".parquet": "parquet",
};

const MIB = 1024 * 1024;

/** Largest input file per format, checked against the file's size before it is read. */
export const IMPORT_MAX_BYTES: Readonly<Record<ImportFormat, number>> = {
	csv: 64 * MIB,
	tsv: 64 * MIB,
	"csv-semicolon": 64 * MIB,
	json: 32 * MIB,
	jsonl: 32 * MIB,
	xlsx: 32 * MIB,
	parquet: 32 * MIB,
};

/** DSS dataset names: letters, digits, and underscores. */
const DATASET_NAME_PATTERN = /^[A-Za-z0-9_]+$/;

/** Reject names DSS cannot store before anything is sent. */
export function assertImportDatasetName(datasetName: string,): void {
	if (!DATASET_NAME_PATTERN.test(datasetName,)) {
		throw invalidInput(
			`Dataset name "${datasetName}" is invalid: use only letters, digits, and underscores.`,
			datasetName,
		);
	}
}

/**
 * The format to import: `--format` (case-insensitive; `ndjson` means `jsonl`),
 * else the file extension when it names exactly one supported format. Other
 * extensions (`.txt`, `.xls`, ...) never guess.
 */
export function resolveImportFormat(
	localPath: string,
	requested: string | undefined,
	datasetName: string,
): { format: ImportFormat; inferred: boolean; } {
	if (requested !== undefined) {
		const lowered = requested.toLowerCase();
		const name = lowered === "ndjson" ? "jsonl" : lowered;
		const format = IMPORT_FORMATS.find((candidate,) => candidate === name,);
		if (!format) {
			throw invalidInput(
				`Unsupported import format "${requested}"; expected one of ${IMPORT_FORMATS.join(", ",)}.`,
				datasetName,
				"--format names the local decoders. For any other format drop --format and pass --native (DSS detects the format), optionally with --format-type and --format-params.",
			);
		}
		return { format, inferred: false, };
	}
	const extension = path.extname(localPath,).toLowerCase();
	const format = EXTENSION_FORMATS[extension];
	if (!format) {
		throw invalidInput(
			extension === ""
				? "The file has no extension, so its format cannot be inferred."
				: `The extension "${extension}" does not identify a supported format.`,
			datasetName,
			`Pass --format with one of ${
				IMPORT_FORMATS.join(", ",)
			}, or import the file natively (dss dataset import-file NAME FILE --native; SDK: datasets.importFileNative) and let DSS detect its format (XLS, Avro, XML, fixed width, gzip, and more).`,
		);
	}
	return { format, inferred: true, };
}

const DELIMITED: ReadonlySet<string> = new Set(Object.keys(DELIMITED_SEPARATORS,),);

/** The ordered stages a format runs. */
export function importStagesFor(format: ImportFormat,): readonly ImportStage[] {
	return format === "xlsx" ? IMPORT_STAGES : LOCAL_SCHEMA_STAGES;
}

/** The DSS format an imported dataset is pinned to (XLSX: detected by DSS instead). */
export function importStoredFormat(
	format: ImportFormat,
): { formatType: string; formatParams: Record<string, unknown>; } | undefined {
	if (format === "xlsx") return undefined;
	const separator = format === "tsv" ? "\t" : format === "csv-semicolon" ? ";" : ",";
	return {
		formatType: "csv",
		formatParams: {
			style: "excel",
			charset: "utf8",
			separator,
			quoteChar: '"',
			escapeChar: "\\",
			parseHeaderRow: true,
			// Nested object and array cells are JSON text, not DSS's default notation.
			...(DELIMITED.has(format,) ? {} : { arrayMapFormat: "json", }),
		},
	};
}

/** Name of the uploaded file inside the new UploadedFiles dataset. */
export function importUploadName(datasetName: string, format: ImportFormat,): string {
	return `${datasetName}.${format === "tsv" ? "tsv" : format === "xlsx" ? "xlsx" : "csv"}`;
}

/** Local facts about a validated file import; never carries cell values. */
export interface ImportInput {
	format: ImportFormat;
	/** Whether the format came from the extension rather than `--format`. */
	inferred: boolean;
	fileName: string;
	/** The exact bytes that get uploaded; absent when only the file's metadata was inspected. */
	payload: Uint8Array | undefined;
	sourceBytes: number;
	/** Columns to store; absent for XLSX, whose schema DSS detects. */
	columns: ImportColumn[] | undefined;
	schemaSource: "header" | "explicit" | "inferred" | "detected";
	/** Data rows; `null` when DSS parses the file (XLSX). */
	rows: number | null;
	bomRemoved: boolean;
	/** Whether the uploaded bytes are a canonical CSV rebuilt from the source (JSON, JSON Lines, Parquet). */
	normalized: boolean;
	/** Whether cell values were checked (false for a Parquet plan, which stops at the file's metadata). */
	valuesChecked: boolean;
}

function readFailure(
	error: unknown,
	localPath: string,
	datasetName: string,
): ClientValidationError {
	if (error instanceof ClientValidationError) return error;
	const code = error instanceof Error && "code" in error && typeof error.code === "string"
		? error.code
		: "read failed";
	return invalidInput(`Cannot read file ${localPath}: ${code}.`, datasetName,);
}

function assertRegularFileWithinCap(
	localPath: string,
	stat: fs.Stats,
	format: ImportFormat,
	datasetName: string,
): void {
	if (!stat.isFile()) throw invalidInput(`${localPath} is not a regular file.`, datasetName,);
	const cap = IMPORT_MAX_BYTES[format];
	if (stat.size > cap) {
		throw invalidInput(
			`${format} file is ${stat.size} bytes; dataset import-file accepts at most ${cap} bytes for this format.`,
			datasetName,
			"Split the file, or load larger tables through a connection-backed dataset or a recipe.",
		);
	}
}

function assertStableRead(bytes: Uint8Array, stat: fs.Stats, datasetName: string,): void {
	if (bytes.byteLength !== stat.size) {
		throw invalidInput(
			"File changed while it was being read.",
			datasetName,
			"Retry once the file is stable.",
		);
	}
}

/** Validation errors name the stage list of the resolved format (XLSX has `detect`). */
function withFormatStages(error: unknown, format: ImportFormat, datasetName: string,): unknown {
	if (
		error instanceof ClientValidationError && error.details?.failedStage === "validate"
		&& format === "xlsx"
	) {
		error.details = {
			...error.details,
			...importStageDetails(datasetName, undefined, "validate", [], false, IMPORT_STAGES,),
		};
	}
	return error;
}

function checkOptions(
	format: ImportFormat,
	explicitColumns: readonly ImportColumn[] | undefined,
	datasetName: string,
): void {
	if (format === "xlsx" && explicitColumns) {
		throw invalidInput(
			"--schema-file does not apply to xlsx: DSS detects the worksheet's columns and types.",
			datasetName,
			"Drop --schema-file, or convert the sheet to CSV to control column types.",
		);
	}
}

function analyzeBytes(
	bytes: Uint8Array,
	format: ImportFormat,
	inferred: boolean,
	datasetName: string,
	explicitColumns: readonly ImportColumn[] | undefined,
): ImportInput | Promise<ImportInput> {
	const base = { format, inferred, sourceBytes: bytes.byteLength, };
	const fileName = importUploadName(datasetName, format,);
	if (format === "csv" || format === "tsv" || format === "csv-semicolon") {
		const analysis = analyzeDelimited(
			bytes,
			format,
			datasetName,
			explicitColumns,
			inferred,
		);
		return {
			...base,
			fileName,
			payload: analysis.payload,
			columns: analysis.columns,
			schemaSource: analysis.schemaSource,
			rows: analysis.rows,
			bomRemoved: analysis.bomRemoved,
			normalized: false,
			valuesChecked: true,
		};
	}
	if (format === "json" || format === "jsonl") {
		const analysis = analyzeJsonImport(bytes, format, datasetName, explicitColumns,);
		return {
			...base,
			fileName,
			payload: analysis.payload,
			columns: analysis.columns,
			schemaSource: analysis.schemaSource,
			rows: analysis.rows,
			bomRemoved: analysis.bomRemoved,
			normalized: true,
			valuesChecked: true,
		};
	}
	if (format === "xlsx") {
		inspectXlsx(bytes, datasetName,);
		return {
			...base,
			fileName,
			payload: bytes,
			columns: undefined,
			schemaSource: "detected",
			rows: null,
			bomRemoved: false,
			normalized: false,
			valuesChecked: false,
		};
	}
	return analyzeParquetImport(bytes, datasetName, explicitColumns,).then((analysis,) => ({
		...base,
		fileName,
		payload: analysis.payload,
		columns: analysis.columns,
		schemaSource: analysis.schemaSource,
		rows: analysis.rows,
		bomRemoved: false,
		normalized: true,
		valuesChecked: true,
	}),);
}

/**
 * Read (size-capped before allocation) and validate the local file
 * synchronously, for plans. A Parquet file is checked down to its metadata
 * (footer, caps, codecs, column types), not its data pages, because decoding
 * is asynchronous; `valuesChecked` is `false` then and `payload` is absent.
 */
export function inspectImportInput(
	localPath: string,
	datasetName: string,
	requestedFormat: string | undefined,
	explicitColumns?: readonly ImportColumn[],
): ImportInput {
	const { format, inferred, } = resolveImportFormat(localPath, requestedFormat, datasetName,);
	try {
		checkOptions(format, explicitColumns, datasetName,);
		const stat = fs.statSync(localPath,);
		assertRegularFileWithinCap(localPath, stat, format, datasetName,);
		const bytes = fs.readFileSync(localPath,);
		assertStableRead(bytes, stat, datasetName,);
		if (format === "parquet") {
			const inspection = inspectParquet(bytes, datasetName, explicitColumns,);
			return {
				format,
				inferred,
				fileName: importUploadName(datasetName, format,),
				payload: undefined,
				sourceBytes: bytes.byteLength,
				columns: inspection.columns,
				schemaSource: explicitColumns ? "explicit" : "inferred",
				rows: inspection.rows,
				bomRemoved: false,
				normalized: true,
				valuesChecked: false,
			};
		}
		return analyzeBytes(bytes, format, inferred, datasetName, explicitColumns,) as ImportInput;
	} catch (error) {
		throw withFormatStages(readFailure(error, localPath, datasetName,), format, datasetName,);
	}
}

/** Read (size-capped before allocation) and fully validate the local file (SDK, dry run). */
export async function loadImportInput(
	localPath: string,
	datasetName: string,
	requestedFormat: string | undefined,
	explicitColumns?: readonly ImportColumn[],
): Promise<ImportInput> {
	const { format, inferred, } = resolveImportFormat(localPath, requestedFormat, datasetName,);
	try {
		checkOptions(format, explicitColumns, datasetName,);
		const stat = await fs.promises.stat(localPath,);
		assertRegularFileWithinCap(localPath, stat, format, datasetName,);
		const bytes = await fs.promises.readFile(localPath,);
		assertStableRead(bytes, stat, datasetName,);
		return await analyzeBytes(bytes, format, inferred, datasetName, explicitColumns,);
	} catch (error) {
		throw withFormatStages(readFailure(error, localPath, datasetName,), format, datasetName,);
	}
}

/** The refusal for a dataset name that is taken: import-file only creates new datasets. */
export function importCollisionError(
	datasetName: string,
	projectKey: string,
): ClientValidationError {
	return new ClientValidationError(
		`Dataset ${datasetName} already exists in project ${projectKey}; import-file only creates new datasets.`,
		"validation_failed",
		"Choose a new dataset name. An existing dataset is never modified by import-file.",
	);
}

/** A failed non-GET request whose effect on DSS is unknown (transport failure or 5xx). */
function isIndeterminateMutation(error: unknown,): boolean {
	if (!(error instanceof DataikuError) || error.definiteFailure) return false;
	const method = error.retry?.method.toUpperCase();
	if (!method || method === "GET" || method === "HEAD") return false;
	return error.status === 0 || error.status >= 500;
}

/**
 * What to do after a stage failed once the dataset exists. Every write that was
 * confirmed stays confirmed: no hint repeats an upload or a schema write that
 * already succeeded, and a rerun of import-file is only advised after the
 * dataset is deleted.
 */
function recoveryHint(
	stage: ImportStage,
	datasetName: string,
	remaining: readonly ImportStage[],
	formatSettings: Record<string, unknown> | undefined,
	native: boolean,
): string {
	const rerun = `or delete it (dss dataset delete ${datasetName}) and rerun import-file`;
	const left = remaining.join(", ",);
	if (native && stage === "detect") {
		return `The upload is confirmed; DSS could not read the file with the detected or requested format. Delete the dataset (dss dataset delete ${datasetName}) and rerun import-file --native with --format-type and --format-params (XML: --root-path; Excel: --sheet), or set the format in place with dss dataset update ${datasetName} --data '{"formatType":...,"formatParams":{...}}' and store its schema with dss dataset refresh-schema.`;
	}
	if (native && stage === "verify") {
		return `Every write was confirmed, but the read-back failed: inspect dss dataset get ${datasetName} and dss dataset preview ${datasetName}. Fix the format with dss dataset update ${datasetName}, or delete it (dss dataset delete ${datasetName}) and rerun import-file --native with --format-type and --format-params.`;
	}
	switch (stage) {
		case "create":
			return `Check whether the dataset exists (dss dataset get ${datasetName}); if it does, delete it (dss dataset delete ${datasetName}) before rerunning import-file, which refuses an existing name.`;
		case "upload":
			return `The upload may or may not have landed: inspect dss dataset files ${datasetName}. DSS cannot replace an uploaded file, so unless the dataset is already correct delete it (dss dataset delete ${datasetName}) and rerun import-file.`;
		case "detect":
			return `The upload is confirmed; do not upload again. Inspect dss dataset get ${datasetName}, then set its format and schema in DSS, ${rerun}. Remaining: ${left}.`;
		case "schema":
			return `The upload is confirmed; do not upload again. Remaining stages: ${left}. Store the schema (dss dataset refresh-schema ${datasetName} --data-file SCHEMA.json) and pin the format (dss dataset update ${datasetName} --data '{"formatType":...}', see details.formatSettings), ${rerun}.`;
		case "format":
			return `The upload and schema are confirmed; do not upload or write the schema again. Remaining stages: ${left}. Pin the format with dss dataset update ${datasetName} --data JSON using details.formatSettings${
				formatSettings ? "" : " (the format DSS detected)"
			}, ${rerun}.`;
		case "verify":
			return `Every write was confirmed; only the read-back check failed. Inspect dss dataset get ${datasetName} and dss dataset files ${datasetName}; nothing needs repeating unless the stored settings are wrong (then ${
				rerun.replace("or ", "",)
			}).`;
		default:
			return `Inspect dss dataset get ${datasetName}, ${rerun}.`;
	}
}

/**
 * Attach stage progress to a failure. While no dataset can exist yet, the
 * original error is kept (its classification and retry advice stay valid).
 * Once a create may have happened, the failure becomes `ambiguous_outcome`:
 * a mutation is never replayed or rolled back here, and a rerun would refuse
 * the now-existing dataset.
 */
export function importStageError(
	error: unknown,
	stage: ImportStage,
	completed: readonly ImportStage[],
	createdBefore: boolean,
	datasetName: string,
	projectKey: string,
	stages: readonly ImportStage[],
	formatSettings?: Record<string, unknown>,
	native = false,
): Error {
	const datasetCreated: boolean | "unknown" = stage === "create"
		? isIndeterminateMutation(error,) ? "unknown" : false
		: createdBefore;
	const details = importStageDetails(
		datasetName,
		projectKey,
		stage,
		completed,
		datasetCreated,
		stages,
	);
	if (datasetCreated === false) {
		if (error instanceof DataikuError || error instanceof ClientValidationError) {
			error.details = { ...error.details, ...details, };
			return error;
		}
		return new ClientValidationError(
			`dataset import-file failed at stage ${stage}: ${
				error instanceof Error ? error.message : String(error,)
			}`,
			"internal_error",
			undefined,
			details,
			{ cause: error, },
		);
	}
	const known = error instanceof DataikuError || error instanceof ClientValidationError;
	const reason = error instanceof DataikuError
		? error.safeMessage
		: error instanceof Error
		? error.message
		: String(error,);
	const where = datasetCreated === true ? "was created" : "may have been created";
	return new ClientValidationError(
		`dataset import-file stopped at stage ${stage}; dataset ${datasetName} ${where} in project ${projectKey} (${reason}).`,
		"ambiguous_outcome",
		recoveryHint(stage, datasetName, details.remainingStages, formatSettings, native,),
		{
			...(known ? error.details : undefined),
			...details,
			...(formatSettings ? { formatSettings, } : {}),
		},
		{ cause: error, },
	);
}
