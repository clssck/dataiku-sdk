import * as fs from "node:fs";
import * as nodePath from "node:path";
import { ClientValidationError, DataikuError, } from "../errors.js";
import {
	DatasetDetailsSchema,
	DatasetSchemaSchema,
	DatasetSummaryArraySchema,
} from "../schemas.js";
import { deepMerge, } from "../utils/deep-merge.js";
import { isRecord, } from "../utils/records.js";
import { writeResponseToFile, } from "../utils/response-file.js";
import { sanitizeFileName, } from "../utils/sanitize.js";
import { BaseResource, } from "./base.js";
import { resolveAdminManagedStorageConnection, } from "./connections.js";
import { buildDatasetCreateBody, } from "./dataset-create.js";
import {
	assertImportDatasetName,
	IMPORT_STAGES,
	importCollisionError,
	type ImportColumn,
	type ImportFormat,
	type ImportStage,
	importStageError,
	importStagesFor,
	importStoredFormat,
	loadImportInput,
} from "./dataset-file-import.js";
import {
	inspectNativeImportInput,
	KNOWN_DSS_FORMAT_TYPES,
	NATIVE_IMPORT_COUNT_CAP,
	type NativeImportOptions,
} from "./dataset-native-import.js";
import { dssTask, } from "./futures.js";

import type {
	DatasetCreateOptions,
	DatasetDetails,
	DatasetSchema,
	DatasetSummary,
} from "../schemas.js";

/** Column and partition selection for dataset data reads (POST /data body). */
export interface DatasetDataSelection {
	/** Only these columns, in this order. */
	columns?: string[];
	/** DSS partition spec, e.g. `2026-01` or `2026-01,2026-02`. */
	partitions?: string;
}

export interface DatasetBuildValidationResult {
	valid: boolean;
	datasetName: string;
	projectKey: string;
	type: string | null;
	path: string | null;
	formatType: string | null;
	warnings: string[];
	validationScope: "configuration";
	materializationChecked: false;
	note: string;
}

export interface DatasetSchemaColumnInput {
	name: string;
	type: string;
	comment?: string;
}

/** Options for creating a managed dataset through the dedicated endpoint. */
export interface DatasetManagedCreateOptions {
	/** Name of the new dataset (unique in the project). */
	name: string;
	/** Connection where the dataset is stored. */
	connection: string;
	/** When the connection accepts several dataset types, the type to use. */
	typeOptionId?: string;
	/** Optional identifier of a file format option (e.g. CSV_EXCEL_GZIP, PARQUET_HIVE). */
	formatOptionId?: string;
	/**
	 * Partitioning option id. Use {@link DatasetManagedCreateOptions.copyPartitioningFrom}
	 * to build one from an existing dataset or folder reference.
	 */
	partitioningOptionId?: string;
	/**
	 * Copy partitioning from an existing dataset or folder instead of passing a
	 * raw `partitioningOptionId`. `type` defaults to `DATASET` and may be
	 * `FOLDER`.
	 */
	copyPartitioningFrom?: { ref: string; type?: "DATASET" | "FOLDER"; };
}

/** Result of creating a managed dataset (the endpoint answers 204 with no body). */
export interface DatasetManagedCreateResult {
	datasetName: string;
	projectKey: string;
	creationSettings: Record<string, unknown>;
}

/** Outcome of {@link DatasetsResource.detectSqlSchema}. */
export interface DatasetSqlSchemaDetection {
	/** True when DSS suggested a schema and it was stored on the dataset. */
	detected: boolean;
	/** Stored columns (empty when detection failed). */
	columns: Array<{ name: string; type: string; }>;
	/** Why detection failed. */
	error?: string;
}

export interface DatasetCloneOptions {
	projectKey?: string;
	path?: string;
	table?: string;
	metastoreTableName?: string;
	overrides?: Record<string, unknown>;
	allowSamePath?: boolean;
}

export interface DatasetCloneResult {
	source: string;
	target: string;
	projectKey: string;
	created: Record<string, unknown>;
	settings: Record<string, unknown>;
}
export interface UploadedFileMetadata {
	filename: string;
	path?: string;
	length?: number;
	mime?: string;
	weird?: boolean;
	[key: string]: unknown;
}

export interface UploadDatasetFileOptions {
	projectKey?: string;
	fileName: string;
}

export interface UploadDatasetFileResult {
	datasetName: string;
	projectKey: string;
	fileName: string;
	bytes: number;
	after: UploadedFileMetadata;
}

export interface ImportDatasetFileOptions {
	projectKey?: string;
	/**
	 * Source format: `csv`, `tsv`, `csv-semicolon`, `json`, `jsonl` (`ndjson`),
	 * `xlsx`, or `parquet`. Absent: inferred from the file extension when it
	 * names exactly one of them.
	 */
	format?: string;
	/**
	 * Explicit column types. Delimited text: header order. JSON, JSON Lines, and
	 * Parquet: every column once, in the order to store. Not accepted for `xlsx`.
	 */
	columns?: ImportColumn[];
}

export interface ImportDatasetFileResult {
	datasetName: string;
	projectKey: string;
	/** Name of the uploaded file inside the new UploadedFiles dataset. */
	fileName: string;
	/** Source format that was read. */
	format: ImportFormat;
	/** Whether `format` came from the file extension. */
	formatInferred: boolean;
	/** Whether the uploaded bytes are a canonical CSV rebuilt from the source (JSON, JSON Lines, Parquet). */
	normalized: boolean;
	/** Size of the local file. */
	sourceBytes: number;
	/** Bytes uploaded (a leading UTF-8 BOM removed; a rebuilt CSV for normalized formats). */
	bytes: number;
	/** Data rows counted locally; `null` for `xlsx`, whose cells DSS parses. */
	rows: number | null;
	columns: Array<{ name: string; type: string; }>;
	schemaSource: "header" | "explicit" | "inferred" | "detected";
	bomRemoved: boolean;
	stages: ImportStage[];
}

export interface NativeImportDatasetFileOptions extends NativeImportOptions {
	projectKey?: string;
}

export interface NativeImportDatasetFileResult {
	datasetName: string;
	projectKey: string;
	mode: "native";
	/** Name of the uploaded file: the local file's own name. */
	fileName: string;
	/** Bytes uploaded: the local file, unchanged. */
	bytes: number;
	/** The format DSS stored and reads the file with. */
	formatType: string;
	formatParams: Record<string, unknown>;
	/** `detected`: DSS chose the format; `explicit`: the options forced the type or parameters. */
	formatSource: "detected" | "explicit";
	/** Rows DSS read back after the import; a lower bound when `rowsExact` is false. */
	rows: number;
	rowsExact: boolean;
	columns: Array<{ name: string; type: string; }>;
	schemaSource: "detected";
	stages: ImportStage[];
}

/** What DSS's format detection (`testAndDetectSettings/fsLike`) reported. */
interface FormatDetection {
	ok: boolean;
	type: string | undefined;
	params: Record<string, unknown> | undefined;
	columns: DatasetSchemaColumnInput[];
	errorMessage: string | undefined;
}

/** DSS could not read the uploaded file: with the format it chose, or with the requested one. */
function detectionFailure(
	detection: FormatDetection,
	fileName: string,
	requestedType: string | undefined,
): ClientValidationError {
	const as = requestedType !== undefined
		? `as ${requestedType}`
		: detection.type !== undefined
		? `(it detected ${detection.type})`
		: "in any format it detects";
	const reason = detection.errorMessage !== undefined
		? `: ${detection.errorMessage}`
		: detection.ok && detection.columns.length === 0
		? ": it found no columns"
		: "";
	return new ClientValidationError(
		`DSS could not read ${fileName} ${as}${reason}.`,
		"validation_failed",
		undefined,
		{
			...(detection.type !== undefined ? { detectedFormatType: detection.type, } : {}),
			...(requestedType !== undefined ? { requestedFormatType: requestedType, } : {}),
		},
	);
}
// ---------------------------------------------------------------------------
// Helpers: TSV → CSV streaming conversion
// ---------------------------------------------------------------------------

/**
 * Decoded-byte budgets for the streaming TSV parser. Each budget fails closed
 * — the response is cancelled and any partial download removed — so a dataset
 * holding one oversized field, an unterminated quoted row, or a huge response
 * can never accumulate unbounded memory or CPU before row limits apply.
 */
const TSV_MAX_FIELD_BYTES = 16 * 1024 * 1024; // 16 MiB per decoded field
const TSV_MAX_ROW_BYTES = 64 * 1024 * 1024; // 64 MiB per decoded row
const TSV_MAX_RESPONSE_BYTES = 16 * 1024 * 1024 * 1024; // 16 GiB per decoded response

interface TsvLimits {
	maxFieldBytes: number;
	maxRowBytes: number;
	maxResponseBytes: number;
}

function formatLimitBytes(bytes: number,): string {
	if (bytes >= 1024 * 1024 * 1024) return `${bytes / (1024 * 1024 * 1024)} GiB`;
	if (bytes >= 1024 * 1024) return `${bytes / (1024 * 1024)} MiB`;
	return `${bytes} B`;
}

const TSV_ERROR_COLUMN_NAME_MAX = 40;

/**
 * Describe the column whose cell is being read when a field/row budget trips:
 * the header name once the header row has been parsed, otherwise the 0-based
 * column index. Error summaries are bounded (~200 chars), so the name is
 * shortened to keep the `--columns` hint inside the visible message.
 */
function describeTsvColumn(state: TsvStreamState,): string {
	const index = state.currentRow.length;
	const name = state.header?.[index];
	if (name === undefined) return `column index ${index}`;
	const shown = name.length > TSV_ERROR_COLUMN_NAME_MAX
		? `${name.slice(0, TSV_ERROR_COLUMN_NAME_MAX,)}...`
		: name;
	return `column "${shown}"`;
}

/**
 * A client-side size budget, not a DSS or transport failure: retrying the same
 * read cannot succeed, so this is a non-retryable input error whose fix is a
 * narrower selection (--columns).
 */
function tsvLimitError(
	what: "field" | "row" | "response",
	limit: number,
	state: TsvStreamState,
): ClientValidationError {
	const exceeded = `Dataset TSV ${what} exceeded ${formatLimitBytes(limit,)}`;
	const cellLimit = formatLimitBytes(state.limits.maxFieldBytes,);
	let message: string;
	if (what === "field") {
		message = `${exceeded} in ${
			describeTsvColumn(state,)
		} (a single cell is limited to ${cellLimit}); exclude it with --columns.`;
	} else if (what === "row") {
		message = `${exceeded} (a single cell is limited to ${cellLimit}); reached in ${
			describeTsvColumn(state,)
		}. Exclude large columns with --columns.`;
	} else {
		message = `${exceeded}; streaming was aborted to guard against unbounded memory use.`;
	}
	return new ClientValidationError(
		message,
		"validation_failed",
		what === "response"
			? "Narrow the read with --columns, --partitions, or a lower row limit."
			: "Select fewer columns with --columns so the oversized cell is not read.",
	);
}

/** Characters that evaluate a spreadsheet cell as a formula. */
const FORMULA_SIGILS = "=+-@";

/**
 * True when the first effective character of `field` — the first character
 * that is not leading whitespace/control — is a spreadsheet formula sigil.
 * Spreadsheet applications evaluate such cells even when CSV-quoted, so an
 * untrusted dataset producer could plant formulas that execute on open.
 */
function hasFormulaPrefix(field: string,): boolean {
	for (let i = 0; i < field.length; i++) {
		const code = field.charCodeAt(i,);
		if (code <= 0x20 || (code >= 0x7f && code <= 0x9f)) continue;
		return FORMULA_SIGILS.includes(field[i],);
	}
	return false;
}

/**
 * Escape one TSV field for CSV output. In spreadsheet-safe mode (the default
 * for dataset downloads) a field whose first effective character is a formula
 * sigil gets a leading apostrophe so spreadsheet importers show text instead
 * of executing it; `rawData: true` (CLI `--raw-data`) preserves exact bytes.
 */
function csvEscape(field: string, spreadsheetSafe: boolean,): string {
	if (spreadsheetSafe && hasFormulaPrefix(field,)) {
		field = `'${field}`;
	}
	if (
		field.includes(",",)
		|| field.includes('"',)
		|| field.includes("\n",)
		|| field.includes("\r",)
		|| field.includes("\t",)
	) {
		return `"${field.replace(/"/g, '""',)}"`;
	}
	return field;
}

interface TsvStreamState {
	currentField: string;
	currentRow: string[];
	/** First non-blank row (the TSV header), used to name columns in limit errors. */
	header: string[] | undefined;
	inQuotes: boolean;
	pendingQuoteInQuotes: boolean;
	fieldBytes: number;
	rowBytes: number;
	responseBytes: number;
	limits: TsvLimits;
}

function createTsvStreamState(
	limits: TsvLimits = {
		maxFieldBytes: TSV_MAX_FIELD_BYTES,
		maxRowBytes: TSV_MAX_ROW_BYTES,
		maxResponseBytes: TSV_MAX_RESPONSE_BYTES,
	},
): TsvStreamState {
	return {
		currentField: "",
		currentRow: [],
		header: undefined,
		inQuotes: false,
		pendingQuoteInQuotes: false,
		fieldBytes: 0,
		rowBytes: 0,
		responseBytes: 0,
		limits,
	};
}

/** Append decoded field data, bounding field/row bytes and failing closed. */
function appendFieldText(state: TsvStreamState, text: string,): void {
	if (text.length === 0) return;
	const bytes = Buffer.byteLength(text, "utf-8",);
	state.fieldBytes += bytes;
	state.rowBytes += bytes;
	if (state.fieldBytes > state.limits.maxFieldBytes) {
		throw tsvLimitError("field", state.limits.maxFieldBytes, state,);
	}
	if (state.rowBytes > state.limits.maxRowBytes) {
		throw tsvLimitError("row", state.limits.maxRowBytes, state,);
	}
	state.currentField += text;
}

/** Close a field at a tab/newline delimiter and reset the field byte count. */
function endField(state: TsvStreamState,): void {
	state.currentRow.push(state.currentField,);
	state.currentField = "";
	state.fieldBytes = 0;
	state.rowBytes += 1; // count the delimiter byte
}

/** Hand a completed row to `onRow`, remembering the first non-blank row as the header. */
function emitRow(state: TsvStreamState, onRow: (row: string[],) => void,): void {
	const row = state.currentRow;
	state.currentRow = [];
	state.rowBytes = 0;
	if (state.header === undefined && !isBlankRow(row,)) state.header = row;
	onRow(row,);
}

function consumeTsvChunk(
	text: string,
	state: TsvStreamState,
	onRow: (row: string[],) => void,
): void {
	// Response budget: bound total decoded bytes regardless of row structure.
	state.responseBytes += Buffer.byteLength(text, "utf-8",);
	if (state.responseBytes > state.limits.maxResponseBytes) {
		throw tsvLimitError("response", state.limits.maxResponseBytes, state,);
	}

	let i = 0;

	if (state.pendingQuoteInQuotes) {
		state.pendingQuoteInQuotes = false;
		const first = text[0];
		if (first === '"') {
			appendFieldText(state, '"',);
			i = 1;
		} else if (first === "\t" || first === "\n" || first === "\r") {
			state.inQuotes = false;
		} else if (first !== undefined) {
			// Ambiguous terminal quote from previous chunk; keep it as data.
			appendFieldText(state, '"',);
		}
	}

	while (i < text.length) {
		if (state.inQuotes) {
			const quoteIdx = text.indexOf('"', i,);
			if (quoteIdx === -1) {
				appendFieldText(state, text.slice(i,),);
				break;
			}
			if (quoteIdx > i) appendFieldText(state, text.slice(i, quoteIdx,),);
			const next = text[quoteIdx + 1];
			if (next === '"') {
				appendFieldText(state, '"',);
				i = quoteIdx + 2;
				continue;
			}
			if (next === undefined) {
				state.pendingQuoteInQuotes = true;
				break;
			}
			if (next === "\t" || next === "\n" || next === "\r") {
				state.inQuotes = false;
				i = quoteIdx + 1;
				continue;
			}
			// Quote in the middle of quoted field text — keep it literal.
			appendFieldText(state, '"',);
			i = quoteIdx + 1;
			continue;
		}

		// Scan ahead in whole runs to the next structural character, so field
		// data is appended in slices instead of one character at a time.
		let special = -1;
		for (let j = i; j < text.length; j++) {
			const ch = text[j];
			if (ch === '"' || ch === "\t" || ch === "\n" || ch === "\r") {
				special = j;
				break;
			}
		}
		const runEnd = special === -1 ? text.length : special;
		if (runEnd > i) {
			appendFieldText(state, text.slice(i, runEnd,),);
			i = runEnd;
		}
		if (special === -1) break;
		const ch = text[special];
		if (ch === '"') {
			if (state.currentField.length === 0) {
				state.inQuotes = true;
			} else {
				// Quote in the middle of unquoted field text — keep it literal.
				appendFieldText(state, '"',);
			}
			i = special + 1;
			continue;
		}
		if (ch === "\t") {
			endField(state,);
			i = special + 1;
			continue;
		}
		if (ch === "\n") {
			endField(state,);
			i = special + 1;
			emitRow(state, onRow,);
			continue;
		}
		// "\r" — carriage return: skipped, as in the original parser.
		i = special + 1;
	}
}

function flushTsvStream(state: TsvStreamState, onRow: (row: string[],) => void,): void {
	if (state.pendingQuoteInQuotes) {
		appendFieldText(state, '"',);
		state.pendingQuoteInQuotes = false;
	}
	if (state.currentField.length === 0 && state.currentRow.length === 0) return;
	state.currentRow.push(state.currentField,);
	state.currentField = "";
	state.fieldBytes = 0;
	emitRow(state, onRow,);
}

function rowToCsv(row: string[], spreadsheetSafe: boolean,): string {
	return row.map((field,) => csvEscape(field, spreadsheetSafe,),).join(",",);
}

function isBlankRow(row: string[],): boolean {
	return row.length === 1 && row[0].length === 0;
}

/**
 * Compare streamed TSV header columns against a known dataset schema.
 * Returns an array of warning strings (empty if all columns match).
 */
export function validateStreamColumns(
	headerRow: string[],
	expectedColumns: { name: string; }[],
): string[] {
	const warnings: string[] = [];
	const headerSet = new Set(headerRow,);
	const expectedSet = new Set(expectedColumns.map((c,) => c.name,),);

	for (const col of expectedColumns) {
		if (!headerSet.has(col.name,)) {
			warnings.push(`Missing expected column: "${col.name}"`,);
		}
	}
	for (const col of headerRow) {
		if (!expectedSet.has(col,)) {
			warnings.push(`Unexpected column in stream: "${col}"`,);
		}
	}
	return warnings;
}

function buildStreamTimeoutError(timeoutMs: number, action: string,): DataikuError {
	return new DataikuError(
		0,
		"Request Timeout",
		`Dataset ${action} timed out after ${timeoutMs}ms while waiting for rows.`,
	);
}

async function readChunkWithTimeout(
	reader: ReadableStreamDefaultReader<Uint8Array>,
	remainingMs: number,
	timeoutMs: number,
	action: string,
): Promise<Bun.ReadableStreamDefaultReadResult<Uint8Array>> {
	const { promise, resolve, reject, } = Promise.withResolvers<
		Bun.ReadableStreamDefaultReadResult<Uint8Array>
	>();
	const timer = setTimeout(() => {
		void reader.cancel(buildStreamTimeoutError(timeoutMs, action,),).catch(() => {},);
		reject(buildStreamTimeoutError(timeoutMs, action,),);
	}, remainingMs,);
	reader.read().then(
		(result,) => {
			clearTimeout(timer,);
			resolve(result,);
		},
		(error,) => {
			clearTimeout(timer,);
			reject(error,);
		},
	);
	return promise;
}

async function collectPreviewRows(
	body: ReadableStream<Uint8Array>,
	maxDataRows: number,
	timeoutMs: number,
	onHeader?: (headerRow: string[],) => void,
): Promise<{ columns: string[]; rows: string[][]; truncated: boolean; }> {
	const state = createTsvStreamState();
	const decoder = new TextDecoder("utf-8", { ignoreBOM: true, },);
	let columns: string[] | undefined;
	const rows: string[][] = [];
	let done = false;
	let truncated = false;
	const startedAt = Date.now();
	const reader = body.getReader();

	let columnCount = 0;
	const handleRow = (row: string[],): void => {
		if (done) return;
		if (columns === undefined) {
			if (isBlankRow(row,)) return;
			columns = row;
			columnCount = row.length;
			onHeader?.(row,);
			return;
		}
		if (isBlankRow(row,) && columnCount !== 1) return;
		if (rows.length >= maxDataRows) {
			truncated = true;
			done = true;
			return;
		}
		rows.push(row,);
	};

	try {
		while (true) {
			if (done) {
				void reader.cancel().catch(() => {},);
				break;
			}
			const remainingMs = timeoutMs - (Date.now() - startedAt);
			if (remainingMs <= 0) throw buildStreamTimeoutError(timeoutMs, "preview",);
			const result = await readChunkWithTimeout(reader, remainingMs, timeoutMs, "preview",);
			if (result.done) break;
			consumeTsvChunk(decoder.decode(result.value, { stream: true, },), state, handleRow,);
		}

		if (!done) {
			const tail = decoder.decode();
			if (tail !== "") consumeTsvChunk(tail, state, handleRow,);
			flushTsvStream(state, handleRow,);
		}

		return { columns: columns ?? [], rows, truncated, };
	} catch (error) {
		// Fail closed on TSV byte-limit overflow: cancel the response instead
		// of retaining partial decoded data.
		void reader.cancel().catch(() => {},);
		throw error;
	} finally {
		reader.releaseLock();
	}
}

/**
 * Count data rows in a streamed TSV response (header row excluded), stopping
 * as soon as `stopAfter` rows have been seen so a mismatched dataset is never
 * fully scanned. Returns the exact count when the stream ends before the cap,
 * or `stopAfter` — a lower bound — once the cap is reached.
 */
async function collectTsvRowCount(
	body: ReadableStream<Uint8Array>,
	stopAfter: number,
	timeoutMs: number,
): Promise<{ count: number; bounded: boolean; }> {
	const state = createTsvStreamState();
	const decoder = new TextDecoder("utf-8", { ignoreBOM: true, },);
	let headerSeen = false;
	let count = 0;
	let bounded = false;
	const startedAt = Date.now();
	const reader = body.getReader();

	let columnCount = 0;
	const handleRow = (row: string[],): void => {
		if (bounded) return;
		if (!headerSeen) {
			if (isBlankRow(row,)) return;
			headerSeen = true;
			columnCount = row.length;
			return;
		}
		// An empty line is structurally invalid in a multi-column TSV (blank
		// rows are tolerated and skipped), but for single-column datasets an
		// empty line is a real data row carrying an empty string value and
		// must be counted. The stream parser only emits rows for real line
		// terminators, so the synthetic trailing newline never produces one.
		if (isBlankRow(row,) && columnCount !== 1) return;
		count += 1;
		if (count >= stopAfter) bounded = true;
	};

	try {
		while (true) {
			if (bounded) {
				void reader.cancel().catch(() => {},);
				break;
			}
			const remainingMs = timeoutMs - (Date.now() - startedAt);
			if (remainingMs <= 0) {
				throw buildStreamTimeoutError(timeoutMs, "row count assertion",);
			}
			const result = await readChunkWithTimeout(
				reader,
				remainingMs,
				timeoutMs,
				"row count assertion",
			);
			if (result.done) break;
			consumeTsvChunk(decoder.decode(result.value, { stream: true, },), state, handleRow,);
		}

		if (!bounded) {
			const tail = decoder.decode();
			if (tail !== "") consumeTsvChunk(tail, state, handleRow,);
			flushTsvStream(state, handleRow,);
		}

		return { count, bounded, };
	} catch (error) {
		// Fail closed on TSV byte-limit overflow: cancel the response instead
		// of continuing to consume unbounded decoded data.
		void reader.cancel().catch(() => {},);
		throw error;
	} finally {
		reader.releaseLock();
	}
}

/**
 * Encoded CSV bytes accumulated before one stream push. Rows are joined into
 * batch-sized chunks so large downloads do not pay per-row stream overhead; a
 * single escaped row may exceed the budget (rows are never split), and the
 * batch is always flushed at EOF so trailing rows are never dropped.
 */
const CSV_BATCH_BYTES = 64 * 1024;

function tsvToCsvTransform(
	maxDataRows: number,
	stats: { rows: number; truncated: boolean; },
	onHeader?: (headerRow: string[],) => void,
	spreadsheetSafe = true,
): TransformStream<Uint8Array, Uint8Array<ArrayBuffer>> {
	type Target = TransformStreamDefaultController<Uint8Array<ArrayBuffer>>;
	const state = createTsvStreamState();
	const decoder = new TextDecoder("utf-8", { ignoreBOM: true, },);
	const encoder = new TextEncoder();
	const maxRows = Math.max(1, maxDataRows,);
	let headerSeen = false;
	let done = false;

	// Bounded CSV output batching: emitted rows accumulate here and are joined
	// into a single enqueue once the batch reaches CSV_BATCH_BYTES, so memory
	// stays bounded by the batch budget plus one escaped row (the join briefly
	// holds a second copy of the batch) while per-row chunk overhead disappears.
	let batchLines: string[] = [];
	let batchBytes = 0;
	const flushBatch = (target: Target,): void => {
		if (batchLines.length === 0) return;
		const csv = batchLines.join("",);
		batchLines = [];
		batchBytes = 0;
		target.enqueue(encoder.encode(csv,),);
	};
	const queueLine = (target: Target, line: string,): void => {
		batchLines.push(line,);
		batchBytes += Buffer.byteLength(line,);
		if (batchBytes >= CSV_BATCH_BYTES) flushBatch(target,);
	};

	let columnCount = 0;
	const handleRow = (row: string[], push: (line: string,) => void,): void => {
		if (done) return;
		if (!headerSeen) {
			if (isBlankRow(row,)) return;
			headerSeen = true;
			columnCount = row.length;
			onHeader?.(row,);
			push(`${rowToCsv(row, spreadsheetSafe,)}\n`,);
			return;
		}
		if (isBlankRow(row,) && columnCount !== 1) return;
		if (stats.rows >= maxRows) {
			stats.truncated = true;
			done = true;
			return;
		}
		push(`${rowToCsv(row, spreadsheetSafe,)}\n`,);
		stats.rows += 1;
	};

	// A byte-limit overflow throws out of transform/flush: the stream errors,
	// which cancels the response and makes download() remove the partial file.
	return new TransformStream<Uint8Array, Uint8Array<ArrayBuffer>>({
		transform(chunk, controller,) {
			consumeTsvChunk(
				decoder.decode(chunk, { stream: true, },),
				state,
				(row,) => handleRow(row, (line,) => queueLine(controller, line,),),
			);
			if (done) {
				// Truncation reached: emit the batch queued so far, end the output,
				// and cancel the rest of the response.
				flushBatch(controller,);
				controller.terminate();
			}
		},
		flush(controller,) {
			const tail = decoder.decode();
			if (tail !== "") {
				consumeTsvChunk(
					tail,
					state,
					(row,) => handleRow(row, (line,) => queueLine(controller, line,),),
				);
			}
			flushTsvStream(state, (row,) => handleRow(row, (line,) => queueLine(controller, line,),),);
			// Emit the trailing partial batch; without this the last rows of a
			// download (below the batch budget) would be silently dropped.
			flushBatch(controller,);
		},
	},);
}

// ---------------------------------------------------------------------------
// Helpers: dataset creation
// ---------------------------------------------------------------------------

const DEFAULT_DATABASE_DATASET_TYPE = "Snowflake";
const DEFAULT_FILESYSTEM_DATASET_TYPE = "Filesystem";

function shouldRetryWithConnectionInferredType(error: unknown,): error is DataikuError {
	if (!(error instanceof DataikuError)) return false;
	if (error.category !== "validation" && error.category !== "unknown") return false;
	const detail = `${error.statusText ?? ""}\n${error.body ?? ""}`.toLowerCase();
	return (
		detail.includes("connection",)
		|| detail.includes("dataset type",)
		|| detail.includes("invalid type",)
		|| detail.includes("illegal argument",)
	);
}
function isMissingUploadedFilesTargetConnection(error: unknown,): error is DataikuError {
	if (!(error instanceof DataikuError)) return false;
	const detail = error.body.toLowerCase();
	return (
		detail.includes("without a target connection",)
		|| detail.includes("target connection is required",)
	);
}

const DATASET_CLONE_PARAM_KEYS = [
	"connection",
	"uploadConnection",
	"path",
	"table",
	"schema",
	"catalog",
	"folderSmartId",
	"metastoreTableName",
	"mode",
] as const;

function cloneDatasetParams(params: DatasetDetails["params"],): Record<string, unknown> {
	const sourceParams = params && typeof params === "object" && !Array.isArray(params,)
		? params as Record<string, unknown>
		: {};
	const cloned: Record<string, unknown> = {};
	for (const key of DATASET_CLONE_PARAM_KEYS) {
		const value = sourceParams[key];
		if (value !== undefined) cloned[key] = value;
	}
	return cloned;
}

/** Explain an empty detection result from the first error DSS put in the response body. */
function describeSqlDetectionFailure(raw: unknown,): string {
	if (!isRecord(raw,)) return "DSS returned no schema detection result.";
	for (const [key, value,] of Object.entries(raw,)) {
		if (!key.endsWith("Error",)) continue;
		if (typeof value === "string" && value !== "") return value;
		if (isRecord(value,)) {
			const message = value["detailedMessage"] ?? value["message"];
			if (typeof message === "string" && message !== "") return message;
		}
	}
	const failedChecks = Object.entries(raw,)
		.filter(([key, value,],) => key.endsWith("OK",) && value === false,)
		.map(([key,],) => key,);
	return failedChecks.length > 0
		? `DSS detected no columns (failed checks: ${failedChecks.join(", ",)}).`
		: "DSS detected no columns.";
}
function parseUploadedFiles(raw: unknown, datasetName: string,): UploadedFileMetadata[] {
	if (!Array.isArray(raw,)) {
		throw new ClientValidationError(
			`DSS returned an invalid uploaded-files list for dataset ${datasetName}.`,
			"validation_failed",
			"Expected an array from the UploadedFiles dataset file endpoint.",
		);
	}
	return raw.map((item, index,) => {
		if (
			!item
			|| typeof item !== "object"
			|| Array.isArray(item,)
			|| typeof (item as Record<string, unknown>).filename !== "string"
			|| (item as Record<string, unknown>).filename === ""
		) {
			throw new ClientValidationError(
				`DSS returned invalid metadata for uploaded file ${String(index,)} in dataset ${datasetName}.`,
				"validation_failed",
				"Expected every uploaded file to include a non-empty filename.",
			);
		}
		return item as UploadedFileMetadata;
	},);
}

export function buildDatasetCloneSettings(
	source: DatasetDetails,
	targetName: string,
	projectKey: string,
	opts: DatasetCloneOptions,
): Record<string, unknown> {
	const params = {
		...cloneDatasetParams(source.params,),
		...(opts.path !== undefined ? { path: opts.path, } : {}),
		...(opts.table !== undefined ? { table: opts.table, mode: "table", } : {}),
		...(opts.metastoreTableName !== undefined
			? { metastoreTableName: opts.metastoreTableName, }
			: {}),
	};
	const cloned: Record<string, unknown> = {
		name: targetName,
		projectKey,
		...(source.type !== undefined ? { type: source.type, } : {}),
		...(source.managed !== undefined ? { managed: source.managed, } : {}),
		...(Object.keys(params,).length > 0 ? { params, } : {}),
		...(source.formatType !== undefined ? { formatType: source.formatType, } : {}),
		...(source.formatParams !== undefined ? { formatParams: source.formatParams, } : {}),
		...(source.schema !== undefined ? { schema: source.schema, } : {}),
	};
	const settings = opts.overrides ? deepMerge(cloned, opts.overrides,) : cloned;
	const settingsParams =
		settings.params && typeof settings.params === "object" && !Array.isArray(settings.params,)
			? settings.params as Record<string, unknown>
			: {};
	const sourcePath = typeof source.params?.path === "string" ? source.params.path : undefined;
	if (
		opts.allowSamePath !== true
		&& source.managed === true
		&& sourcePath !== undefined
		&& settingsParams.path === sourcePath
	) {
		throw new ClientValidationError(
			`Refusing to clone managed dataset "${source.name}" with the same storage path. Pass a new path or allowSamePath: true.`,
			"validation_failed",
		);
	}
	return settings;
}

// ---------------------------------------------------------------------------
// Resource
// ---------------------------------------------------------------------------

export class DatasetsResource extends BaseResource {
	/** List all datasets in a project. */
	async list(projectKey?: string,): Promise<DatasetSummary[]> {
		const raw = await this.client.get(
			`/public/api/projects/${this.enc(projectKey,)}/datasets/`,
		);
		return this.client.safeParse(DatasetSummaryArraySchema, raw, "datasets.list",);
	}

	/** Get full dataset details. */
	async get(datasetName: string, projectKey?: string,): Promise<DatasetDetails> {
		const dsEnc = encodeURIComponent(datasetName,);
		const raw = await this.client.get(
			`/public/api/projects/${this.enc(projectKey,)}/datasets/${dsEnc}`,
		);
		return this.client.safeParse(DatasetDetailsSchema, raw, "datasets.get",);
	}

	/** Get dataset schema (column names and types). */
	async schema(datasetName: string, projectKey?: string,): Promise<DatasetSchema> {
		const dsEnc = encodeURIComponent(datasetName,);
		const raw = await this.client.get(
			`/public/api/projects/${this.enc(projectKey,)}/datasets/${dsEnc}/schema`,
		);
		return this.client.safeParse(DatasetSchemaSchema, raw, "datasets.schema",);
	}

	/** Replace dataset schema columns directly through the schema endpoint. */
	async updateSchema(
		datasetName: string,
		columns: DatasetSchemaColumnInput[],
		projectKey?: string,
	): Promise<void> {
		const dsEnc = encodeURIComponent(datasetName,);
		await this.client.put<Record<string, unknown>>(
			`/public/api/projects/${this.enc(projectKey,)}/datasets/${dsEnc}/schema`,
			{ columns, },
		);
	}

	/**
	 * Detect the schema of a SQL dataset (table or query mode) with DSS and
	 * store it: `POST /actions/testAndDetectSettings/externalSQL` (what
	 * dataikuapi's `autodetect_settings` calls), then `PUT /schema` with the
	 * suggested schema. DSS reports connection, table, and query problems in the
	 * response body (HTTP 200), so a failed detection is returned with
	 * `detected: false` and the reason instead of thrown.
	 */
	async detectSqlSchema(
		datasetName: string,
		projectKey?: string,
	): Promise<DatasetSqlSchemaDetection> {
		const base = `/public/api/projects/${this.enc(projectKey,)}/datasets/${
			encodeURIComponent(datasetName,)
		}`;
		try {
			const raw = await this.client.post(
				`${base}/actions/testAndDetectSettings/externalSQL`,
			);
			const detection = isRecord(raw,) ? raw["schemaDetection"] : undefined;
			const newSchema = isRecord(detection,) ? detection["newSchema"] : undefined;
			const rawColumns = isRecord(newSchema,) && Array.isArray(newSchema["columns"],)
				? newSchema["columns"]
				: [];
			const columns = rawColumns.flatMap((column: unknown,) =>
				isRecord(column,) && typeof column["name"] === "string"
					&& typeof column["type"] === "string"
					? [{ name: column["name"], type: column["type"], },]
					: [],
			);
			if (!isRecord(newSchema,) || columns.length === 0) {
				return { detected: false, columns: [], error: describeSqlDetectionFailure(raw,), };
			}
			await this.client.put(`${base}/schema`, newSchema,);
			return { detected: true, columns, };
		} catch (error) {
			if (error instanceof DataikuError) {
				return { detected: false, columns: [], error: error.message.split("\n",)[0] ?? "", };
			}
			throw error;
		}
	}

	/**
	 * Get the raw dataset schema object exactly as the DSS schema endpoint
	 * returns it, without schema validation — used for deterministic comparison.
	 */
	async getSchemaObject(datasetName: string, projectKey?: string,): Promise<unknown> {
		const dsEnc = encodeURIComponent(datasetName,);
		return this.client.get(
			`/public/api/projects/${this.enc(projectKey,)}/datasets/${dsEnc}/schema`,
		);
	}

	/**
	 * TSV data stream of at most `limit` rows. A column or partition selection
	 * uses the documented POST variant of the data endpoint (body `columns`,
	 * `partitions`, `format`, `sampling`); otherwise the GET endpoint. Both carry
	 * a client-generated `readSessionId` for {@link verifyStreamComplete}.
	 */
	private async dataStream(
		datasetName: string,
		limit: number,
		projectKey: string | undefined,
		selection: DatasetDataSelection | undefined,
	): Promise<{ res: Response; readSessionId: string; }> {
		const readSessionId = crypto.randomUUID();
		const path = `/public/api/projects/${this.enc(projectKey,)}/datasets/${
			encodeURIComponent(datasetName,)
		}/data/`;
		if (!selection?.columns?.length && !selection?.partitions) {
			const res = await this.client.stream(
				`${path}?format=tsv-excel-header&limit=${limit}&readSessionId=${readSessionId}`,
			);
			return { res, readSessionId, };
		}
		const res = await this.client.postStream(path, {
			format: "tsv-excel-header",
			...(selection.columns?.length ? { columns: selection.columns, } : {}),
			...(selection.partitions ? { partitions: selection.partitions, } : {}),
			sampling: { samplingMethod: "HEAD_SEQUENTIAL", maxRecords: limit, },
			readSessionId,
		},);
		return { res, readSessionId, };
	}

	/**
	 * A data stream that ended normally may still be incomplete: DSS sends 200
	 * headers before reading the data, so a server-side read failure only cuts
	 * the body short. As dataikuapi does, ask DSS whether the read session
	 * finished; it answers non-2xx (DataikuError) when it did not. Only called
	 * after the body was read to its end — a stream the client cancelled at
	 * its row cap is not complete by design.
	 */
	private async verifyStreamComplete(
		datasetName: string,
		projectKey: string | undefined,
		readSessionId: string,
	): Promise<void> {
		await this.client.getTextLimited(
			`/public/api/projects/${this.enc(projectKey,)}/datasets/${
				encodeURIComponent(datasetName,)
			}/finish-streaming/?readSessionId=${readSessionId}`,
			64 * 1024,
		);
	}

	/**
	 * Preview dataset rows as structured data: column names plus row arrays,
	 * mirroring the sql query shape ({ columns, rows, rowCount }). Streams TSV
	 * from the API and returns up to `maxRows` data rows.
	 *
	 * If `validateColumns` is provided, the first TSV row (header) is checked
	 * against the column names. Mismatches emit a warning via onValidationWarning.
	 *
	 * The stream is byte-bounded (16 MiB per field, 64 MiB per row, 16 GiB per
	 * response): an oversized field or unterminated quoted row aborts the
	 * preview, cancels the response, and fails with a DataikuError.
	 */
	async preview(
		datasetName: string,
		opts?: {
			maxRows?: number;
			projectKey?: string;
			validateColumns?: { name: string; }[];
			timeoutMs?: number;
		} & DatasetDataSelection,
	): Promise<{
		columns: Array<{ name: string; }>;
		rows: string[][];
		rowCount: number;
		truncated: boolean;
		limit: number;
	}> {
		const maxRows = Math.max(1, Math.min(opts?.maxRows ?? 50, 500,),);
		const timeoutMs = Math.max(1, opts?.timeoutMs ?? this.client.getRequestTimeoutMs(),);
		// Probe one row past the cap so callers learn whether the dataset holds
		// more rows than requested without materializing the full dataset.
		const { res, readSessionId, } = await this.dataStream(
			datasetName,
			maxRows + 1,
			opts?.projectKey,
			opts,
		);
		const onHeader = opts?.validateColumns
			? (headerRow: string[],) => {
				const warnings = validateStreamColumns(headerRow, opts.validateColumns!,);
				if (warnings.length > 0) {
					this.client.warn(`datasets.preview(${datasetName})`, warnings,);
				}
			}
			: undefined;
		if (!res.body) {
			return { columns: [], rows: [], rowCount: 0, truncated: false, limit: maxRows, };
		}
		const { columns, rows, truncated, } = await collectPreviewRows(
			res.body,
			maxRows,
			timeoutMs,
			onHeader,
		);
		if (!truncated) await this.verifyStreamComplete(datasetName, opts?.projectKey, readSessionId,);
		return {
			columns: columns.map((name,) => ({ name, }),),
			rows,
			rowCount: rows.length,
			truncated,
			limit: maxRows,
		};
	}

	/**
	 * Count dataset rows by streaming the TSV data endpoint and stopping as soon
	 * as `expected + 1` rows have been seen, so a mismatched dataset is never
	 * fully scanned. Returns the observed count together with `exact` (false when
	 * the probe cap was reached, i.e. the count is a lower bound) and whether the
	 * count satisfies the assertion.
	 *
	 * Streaming is byte-bounded (16 MiB per field, 64 MiB per row, 16 GiB per
	 * response); oversized fields abort the count, cancel the response, and
	 * fail with a DataikuError.
	 */
	async assertRowCount(
		datasetName: string,
		expected: number,
		projectKey?: string,
	): Promise<{ expected: number; count: number; exact: boolean; satisfied: boolean; }> {
		if (!Number.isSafeInteger(expected,) || expected < 0) {
			throw new ClientValidationError(
				"expected row count must be a non-negative safe integer",
				"validation_failed",
			);
		}
		const target = expected;
		const probe = target + 1;
		const timeoutMs = Math.max(1, this.client.getRequestTimeoutMs(),);
		const { res, readSessionId, } = await this.dataStream(datasetName, probe, projectKey, undefined,);
		if (!res.body) {
			return { expected: target, count: 0, exact: true, satisfied: target === 0, };
		}
		const { count, bounded, } = await collectTsvRowCount(
			res.body,
			probe,
			timeoutMs,
		);
		if (!bounded) await this.verifyStreamComplete(datasetName, projectKey, readSessionId,);
		return { expected: target, count, exact: !bounded, satisfied: !bounded && count === target, };
	}

	/** Get dataset metadata (tags, custom fields, checklists). */
	async metadata(datasetName: string, projectKey?: string,): Promise<Record<string, unknown>> {
		const dsEnc = encodeURIComponent(datasetName,);
		return this.client.get<Record<string, unknown>>(
			`/public/api/projects/${this.enc(projectKey,)}/datasets/${dsEnc}/metadata`,
		);
	}

	/**
	 * Replace dataset metadata with the given object (faithful PUT per the DSS
	 * API contract: the caller GETs the metadata, edits it, and PUTs the full
	 * object back — no partial merge is applied client-side). `label`,
	 * `description`, `tags`, and `custom` are the documented writable fields;
	 * any additional server-provided metadata fields present in the object are
	 * preserved verbatim.
	 */
	async updateMetadata(
		datasetName: string,
		metadata: Record<string, unknown>,
		projectKey?: string,
	): Promise<Record<string, unknown>> {
		if (metadata === null || Array.isArray(metadata,)) {
			throw new ClientValidationError("metadata must be a JSON object.",);
		}
		const dsEnc = encodeURIComponent(datasetName,);
		return this.client.put<Record<string, unknown>>(
			`/public/api/projects/${this.enc(projectKey,)}/datasets/${dsEnc}/metadata`,
			metadata,
		);
	}

	/**
	 * Create or update the Hive table of an HDFS dataset so it matches the
	 * dataset schema (POST /actions/synchronizeHiveMetastore).
	 */
	async synchronizeHiveMetastore(datasetName: string, projectKey?: string,): Promise<void> {
		await this.client.post(
			`/public/api/projects/${this.enc(projectKey,)}/datasets/${
				encodeURIComponent(datasetName,)
			}/actions/synchronizeHiveMetastore`,
		);
	}

	/**
	 * Update an HDFS dataset (path, schema, partitioning, format) from its
	 * Hive table (POST /actions/updateFromHive).
	 */
	async updateFromHive(datasetName: string, projectKey?: string,): Promise<void> {
		await this.client.post(
			`/public/api/projects/${this.enc(projectKey,)}/datasets/${
				encodeURIComponent(datasetName,)
			}/actions/updateFromHive`,
		);
	}

	/**
	 * Create a managed dataset through the dedicated
	 * `POST /projects/{projectKey}/datasets/managed` endpoint. DSS handles the
	 * format/storage details: you select the name, the connection, and optional
	 * type/format/partitioning options. The endpoint answers `204` with no
	 * body; the returned settings echo what was sent.
	 */
	async createManaged(
		opts: DatasetManagedCreateOptions,
		projectKey?: string,
	): Promise<DatasetManagedCreateResult> {
		const name = typeof opts.name === "string" ? opts.name.trim() : "";
		if (name === "") {
			throw new ClientValidationError("name must be a non-empty dataset name.",);
		}
		const connection = typeof opts.connection === "string" ? opts.connection.trim() : "";
		if (connection === "") {
			throw new ClientValidationError("connection must be a non-empty connection name.",);
		}
		if (opts.partitioningOptionId !== undefined && opts.copyPartitioningFrom !== undefined) {
			throw new ClientValidationError(
				"Pass either partitioningOptionId or copyPartitioningFrom, not both.",
			);
		}
		if (
			opts.copyPartitioningFrom !== undefined
			&& (typeof opts.copyPartitioningFrom.ref !== "string"
				|| opts.copyPartitioningFrom.ref.trim() === "")
		) {
			throw new ClientValidationError(
				"copyPartitioningFrom.ref must be a non-empty dataset or folder name.",
			);
		}

		const pk = this.resolveProjectKey(projectKey,);
		const creationSettings: Record<string, unknown> = { connectionId: connection, };
		if (opts.typeOptionId !== undefined) creationSettings.typeOptionId = opts.typeOptionId;
		if (
			opts.formatOptionId !== undefined || opts.partitioningOptionId !== undefined
			|| opts.copyPartitioningFrom !== undefined
		) {
			const specificSettings: Record<string, unknown> = {};
			if (opts.formatOptionId !== undefined) {
				specificSettings.formatOptionId = opts.formatOptionId;
			}
			if (opts.partitioningOptionId !== undefined) {
				specificSettings.partitioningOptionId = opts.partitioningOptionId;
			} else if (opts.copyPartitioningFrom !== undefined) {
				const code = opts.copyPartitioningFrom.type === "FOLDER" ? "folder" : "dataset";
				specificSettings.partitioningOptionId = `copy:${code}:${opts.copyPartitioningFrom.ref.trim()}`;
			}
			creationSettings.specificSettings = specificSettings;
		}

		await this.client.post(
			`/public/api/projects/${encodeURIComponent(pk,)}/datasets/managed`,
			{ name, creationSettings, },
		);
		return { datasetName: name, projectKey: pk, creationSettings, };
	}

	/**
	 * Get the full info object for a dataset (type, parameters, last build
	 * information, schema, etc.). The server returns a complex opaque object;
	 * it is surfaced without validation.
	 */
	async info(datasetName: string, projectKey?: string,): Promise<Record<string, unknown>> {
		const dsEnc = encodeURIComponent(datasetName,);
		return this.client.get<Record<string, unknown>>(
			`/public/api/projects/${this.enc(projectKey,)}/datasets/${dsEnc}/info`,
		);
	}

	/**
	 * Get the full column lineage (auto-computed and manual) of a column in
	 * this dataset. Relations with datasets from both local and foreign
	 * projects are included.
	 *
	 * Route per the official Python client:
	 * `GET /projects/{projectKey}/datasets/{datasetName}/column-lineage`
	 * with query `columnName` (required) and `maxDatasetCount` (optional,
	 * positive integer — the docs page renders a merged project-scoped path,
	 * but DSS's own client and route registry use this per-dataset form).
	 */
	async getColumnLineage(
		datasetName: string,
		column: string,
		opts: { maxDatasetCount?: number; projectKey?: string; } = {},
	): Promise<unknown> {
		const trimmed = typeof column === "string" ? column.trim() : "";
		if (trimmed === "") {
			throw new ClientValidationError("column must be a non-empty column name.",);
		}
		const maxDatasetCount = opts.maxDatasetCount;
		if (
			maxDatasetCount !== undefined
			&& (!Number.isSafeInteger(maxDatasetCount,) || maxDatasetCount <= 0)
		) {
			throw new ClientValidationError(
				"maxDatasetCount must be a positive integer.",
			);
		}
		const dsEnc = encodeURIComponent(datasetName,);
		const params: string[] = [`columnName=${encodeURIComponent(trimmed,)}`,];
		if (maxDatasetCount !== undefined) {
			params.push(`maxDatasetCount=${encodeURIComponent(String(maxDatasetCount,),)}`,);
		}
		return this.client.get(
			`/public/api/projects/${this.enc(opts?.projectKey,)}/datasets/${dsEnc}/column-lineage?${
				params.join("&",)
			}`,
		);
	}

	/**
	 * Download dataset rows as a gzipped (or .csv) file, capped at `limit` rows
	 * (default 100k). Returns the written path, the number of data rows written,
	 * whether the dataset had more rows than the cap (truncated), and the limit
	 * used — so callers can detect truncation instead of silently getting a sample.
	 *
	 * Exported cells are spreadsheet-safe by default: headers/values whose
	 * first effective character is a spreadsheet formula sigil (`=`, `+`, `-`,
	 * `@`, including leading whitespace/control variants) are neutralized with
	 * a leading apostrophe so the file never executes formulas on open. Pass
	 * `rawData: true` to preserve exact bytes.
	 *
	 * Streaming is byte-bounded (16 MiB per field, 64 MiB per row, 16 GiB per
	 * response); on overflow the response is cancelled, the error is thrown,
	 * and the destination is left untouched (a previous file there survives).
	 */
	async download(
		datasetName: string,
		opts?: {
			outputPath?: string;
			projectKey?: string;
			validateColumns?: { name: string; }[];
			limit?: number;
			/** Preserve exact cell bytes (no spreadsheet-safe formula neutralization), default false. */
			rawData?: boolean;
		} & DatasetDataSelection,
	): Promise<{ path: string; rows: number; truncated: boolean; limit: number; }> {
		const limit = Math.max(1, opts?.limit ?? 100_000,);
		const { res, readSessionId, } = await this.dataStream(
			datasetName,
			limit + 1,
			opts?.projectKey,
			opts,
		);

		const safeDatasetName = sanitizeFileName(datasetName, "dataset",);
		const filePath = opts?.outputPath?.endsWith(".gz",) || opts?.outputPath?.endsWith(".csv",)
			? nodePath.resolve(opts.outputPath,)
			: nodePath.resolve(opts?.outputPath ?? process.cwd(), `${safeDatasetName}.csv.gz`,);

		const onHeader = opts?.validateColumns
			? (headerRow: string[],) => {
				const warnings = validateStreamColumns(headerRow, opts.validateColumns!,);
				if (warnings.length > 0) {
					this.client.warn(`datasets.download(${datasetName})`, warnings,);
				}
			}
			: undefined;

		const shouldGzip = filePath.endsWith(".gz",);
		const stats = { rows: 0, truncated: false, };
		let csv = res.body!.pipeThrough(
			tsvToCsvTransform(limit, stats, onHeader, opts?.rawData !== true,),
		);
		if (shouldGzip) csv = csv.pipeThrough(new CompressionStream("gzip",),);

		// Stage next to the destination so a failed or incomplete export never
		// touches a previous file at the destination, and readers never see a
		// partial one. writeResponseToFile is the shared FileHandle-based writer
		// (Bun.write(Bun.file(fd), response) can end the process on Windows).
		const stagedPath = nodePath.join(
			nodePath.dirname(filePath,),
			`.${nodePath.basename(filePath,)}.download-${crypto.randomUUID()}`,
		);
		try {
			await writeResponseToFile(stagedPath, new Response(csv,), "preserve",);
			if (!stats.truncated) {
				await this.verifyStreamComplete(datasetName, opts?.projectKey, readSessionId,);
			}
			await fs.promises.rename(stagedPath, filePath,);
		} finally {
			await fs.promises.rm(stagedPath, { force: true, },);
		}

		return { path: filePath, rows: stats.rows, truncated: stats.truncated, limit, };
	}

	/**
	 * Create a new dataset.
	 *
	 * If `dsType` is not provided, a default is inferred from whether `table`
	 * is specified. On failure, the method retries once using a type inferred
	 * from existing datasets on the same connection.
	 */
	async create(opts: DatasetCreateOptions,): Promise<Record<string, unknown>> {
		const pk = this.resolveProjectKey(opts.projectKey,);
		const enc = encodeURIComponent(pk,);

		const explicitType = opts.dsType;
		let dsType = explicitType
			?? (opts.table || opts.query ? DEFAULT_DATABASE_DATASET_TYPE : DEFAULT_FILESYSTEM_DATASET_TYPE);

		let body = buildDatasetCreateBody({
			projectKey: pk,
			datasetName: opts.datasetName,
			connection: opts.connection,
			dsType,
			table: opts.table,
			dbSchema: opts.dbSchema,
			catalog: opts.catalog,
			query: opts.query,
			formatType: opts.formatType,
			formatParams: opts.formatParams,
			managed: opts.managed,
		},);

		try {
			return await this.client.post<Record<string, unknown>>(
				`/public/api/projects/${enc}/datasets/`,
				body,
			);
		} catch (error) {
			if (
				explicitType?.toLowerCase() === "uploadedfiles"
				&& !opts.connection
				&& isMissingUploadedFilesTargetConnection(error,)
			) {
				let uploadConnection = await resolveAdminManagedStorageConnection(
					this.client,
					"allowManagedDatasets",
					"filesystem_managed",
				);
				if (!uploadConnection) {
					const existing = await this.list(pk,);
					uploadConnection = [
						...new Set(
							existing
								.filter((dataset,) => dataset.managed === true,)
								.map((dataset,) => dataset.params?.connection,)
								.filter((connection,): connection is string =>
									typeof connection === "string" && connection.length > 0,
								),
						),
					].sort()[0];
				}
				if (!uploadConnection) throw error;

				body = buildDatasetCreateBody({
					projectKey: pk,
					datasetName: opts.datasetName,
					connection: uploadConnection,
					dsType,
					table: opts.table,
					dbSchema: opts.dbSchema,
					catalog: opts.catalog,
					query: opts.query,
					formatType: opts.formatType,
					formatParams: opts.formatParams,
					managed: opts.managed,
				},);
				return this.client.post<Record<string, unknown>>(
					`/public/api/projects/${enc}/datasets/`,
					body,
				);
			}

			if (explicitType || !shouldRetryWithConnectionInferredType(error,)) {
				throw error;
			}

			// Infer type from existing datasets on the same connection.
			const existing = await this.client.get<
				Array<{ type?: string; params?: { connection?: string; }; }>
			>(`/public/api/projects/${enc}/datasets/`,);

			const inferredType = existing.find(
				(d,) => d.params?.connection === opts.connection && d.type,
			)?.type;

			if (!inferredType || inferredType === dsType) {
				throw error;
			}

			dsType = inferredType;
			body = buildDatasetCreateBody({
				projectKey: pk,
				datasetName: opts.datasetName,
				connection: opts.connection,
				dsType,
				table: opts.table,
				dbSchema: opts.dbSchema,
				catalog: opts.catalog,
				query: opts.query,
				formatType: opts.formatType,
				formatParams: opts.formatParams,
				managed: opts.managed,
			},);

			return this.client.post<Record<string, unknown>>(
				`/public/api/projects/${enc}/datasets/`,
				body,
			);
		}
	}

	/** Validate common build blockers before running a dataset build. */
	async validateBuildSettings(
		datasetName: string,
		projectKey?: string,
	): Promise<DatasetBuildValidationResult> {
		const pk = this.resolveProjectKey(projectKey,);
		const details = await this.get(datasetName, pk,);
		const params = details.params ?? {};
		const type = details.type ?? null;
		const path = typeof params.path === "string" && params.path.trim().length > 0
			? params.path
			: null;
		const table = typeof params.table === "string" && params.table.trim().length > 0
			? params.table
			: null;
		const normalizedType = (type ?? "").toLowerCase();
		const uploadedFiles = normalizedType.includes("uploaded",);
		const fileBacked = !table
			&& (normalizedType.includes("filesystem",)
				|| normalizedType.includes("uploaded",)
				|| normalizedType.includes("s3",)
				|| path !== null);
		const formatType = details.formatType ?? null;
		const warnings: string[] = [];

		if (fileBacked && !uploadedFiles && !path) {
			warnings.push("File-backed dataset has no writable storage path configured.",);
		}
		if (fileBacked && !formatType) {
			warnings.push("File-backed dataset has no formatType configured.",);
		}

		return {
			valid: warnings.length === 0,
			datasetName,
			projectKey: pk,
			type,
			path,
			formatType,
			warnings,
			validationScope: "configuration",
			materializationChecked: false,
			note:
				"Validates build configuration only; it does not verify storage file existence or materialized data.",
		};
	}
	/** List files stored by an UploadedFiles dataset. */
	async listUploadedFiles(
		datasetName: string,
		projectKey?: string,
	): Promise<UploadedFileMetadata[]> {
		const raw = await this.client.get(
			`/public/api/projects/${this.enc(projectKey,)}/datasets/${
				encodeURIComponent(datasetName,)
			}/uploaded/files`,
		);
		return parseUploadedFiles(raw, datasetName,);
	}

	/** Add a new file to an UploadedFiles dataset and verify its byte length. */
	async uploadDatasetFile(
		datasetName: string,
		localPath: string,
		opts: UploadDatasetFileOptions,
	): Promise<UploadDatasetFileResult> {
		const fileName = opts.fileName.trim();
		if (fileName === "") {
			throw new ClientValidationError("fileName must be a non-empty uploaded filename.",);
		}
		const localFile = await fs.promises.stat(localPath,);
		if (!localFile.isFile()) {
			throw new ClientValidationError(`${localPath} is not a regular file.`,);
		}

		const projectKey = this.resolveProjectKey(opts.projectKey,);
		const details = await this.get(datasetName, projectKey,);
		if (details.type?.toLowerCase() !== "uploadedfiles") {
			throw new ClientValidationError(
				`Dataset ${datasetName} is ${details.type ?? "an unknown type"}, not UploadedFiles.`,
				"validation_failed",
				"Use dataset upload-file only with an UploadedFiles dataset.",
			);
		}

		const existing = (await this.listUploadedFiles(datasetName, projectKey,))
			.filter((file,) => file.filename === fileName,);
		if (existing.length !== 0) {
			throw new ClientValidationError(
				`Uploaded file ${fileName} already exists in dataset ${datasetName}.`,
				"validation_failed",
				"DSS 14.7's public API can add uploaded files but cannot replace or delete them. Use a new filename or import a successor project archive containing the replacement.",
			);
		}

		const endpoint = `/public/api/projects/${encodeURIComponent(projectKey,)}/datasets/${
			encodeURIComponent(datasetName,)
		}/uploaded/files`;
		await this.client.upload(endpoint, localPath, fileName,);

		const afterMatches = (await this.listUploadedFiles(datasetName, projectKey,))
			.filter((file,) => file.filename === fileName,);
		const after = afterMatches[0];
		if (
			afterMatches.length !== 1
			|| after === undefined
			|| after.length !== localFile.size
		) {
			throw new ClientValidationError(
				`DSS did not verify upload of ${fileName} to dataset ${datasetName}.`,
				"ambiguous_outcome",
				"The upload returned successfully, but the uploaded-files listing did not show exactly one target with the local byte length. Inspect the dataset before retrying.",
				{
					expectedBytes: localFile.size,
					matchingFiles: afterMatches,
				},
			);
		}

		return {
			datasetName,
			projectKey,
			fileName,
			bytes: localFile.size,
			after,
		};
	}

	/**
	 * Create a new UploadedFiles dataset from one local file: validate it
	 * locally, check the name is free, create the dataset, upload, store the
	 * schema, pin the format, and verify the result. CSV, TSV, and
	 * semicolon-delimited files upload as they are; JSON, JSON Lines, and Parquet
	 * are decoded locally and uploaded as a canonical CSV (see the format
	 * modules for the exact representation); an XLSX workbook uploads as is and
	 * DSS detects its format and schema. An existing dataset is never touched. No
	 * mutation is replayed or rolled back after an ambiguous response; a failure
	 * reports the last confirmed and the failed stage in `details`.
	 */
	async importFile(
		datasetName: string,
		localPath: string,
		opts: ImportDatasetFileOptions = {},
	): Promise<ImportDatasetFileResult> {
		const projectKey = this.resolveProjectKey(opts.projectKey,);
		assertImportDatasetName(datasetName,);
		const input = await loadImportInput(localPath, datasetName, opts.format, opts.columns,);
		const payload = input.payload!;
		const stages = importStagesFor(input.format,);
		const completed: ImportStage[] = ["validate",];
		let stage: ImportStage = "check";
		let created = false;
		const fileName = input.fileName;
		const dsEnc = encodeURIComponent(datasetName,);
		const base = `/public/api/projects/${encodeURIComponent(projectKey,)}/datasets/${dsEnc}`;
		let columns = input.columns?.map(({ name, type, },) => ({ name, type, }),) ?? [];
		let format = importStoredFormat(input.format,);
		try {
			const existing = (await this.list(projectKey,)).find((dataset,) =>
				dataset.name === datasetName,
			);
			if (existing) throw importCollisionError(datasetName, projectKey,);
			completed.push("check",);
			stage = "create";
			await this.create({ datasetName, dsType: "UploadedFiles", projectKey, },);
			created = true;
			completed.push("create",);
			stage = "upload";
			await this.client.uploadBytes(`${base}/uploaded/files`, payload, fileName,);
			const stored = await this.listUploadedFiles(datasetName, projectKey,);
			if (
				stored.length !== 1 || stored[0].filename !== fileName
				|| stored[0].length !== payload.byteLength
			) {
				throw new ClientValidationError(
					`DSS did not verify upload of ${fileName} to dataset ${datasetName}.`,
					"validation_failed",
					undefined,
					{ expectedBytes: payload.byteLength, storedFiles: stored.length, },
				);
			}
			completed.push("upload",);
			let schemaColumns: DatasetSchemaColumnInput[] = input.columns ?? [];
			if (input.format === "xlsx") {
				stage = "detect";
				const detected = await this.detectUploadedFormat(datasetName, projectKey,);
				format = { formatType: detected.formatType, formatParams: detected.formatParams, };
				schemaColumns = detected.columns;
				columns = detected.columns.map(({ name, type, },) => ({ name, type, }),);
				completed.push("detect",);
			}
			stage = "schema";
			await this.updateSchema(datasetName, schemaColumns, projectKey,);
			completed.push("schema",);
			stage = "format";
			await this.update(datasetName, format!, projectKey,);
			completed.push("format",);
			stage = "verify";
			const details = await this.get(datasetName, projectKey,);
			const storedColumns = details.schema?.columns ?? [];
			const storedParams = details.formatParams ?? {};
			if (
				details.type?.toLowerCase() !== "uploadedfiles"
				|| details.formatType !== format!.formatType
				|| (input.format !== "xlsx"
					&& Object.entries(format!.formatParams,).some(([key, value,],) =>
						key !== "escapeChar" && key !== "style" && key !== "charset"
						&& Reflect.get(storedParams, key,) !== value,
					))
				|| storedColumns.length !== columns.length
				|| storedColumns.some((column, index,) =>
					column.name !== columns[index].name || column.type !== columns[index].type,
				)
			) {
				throw new ClientValidationError(
					`DSS did not store the expected schema or format for dataset ${datasetName}.`,
					"validation_failed",
				);
			}
			completed.push("verify",);
		} catch (error) {
			throw importStageError(
				error,
				stage,
				completed,
				created,
				datasetName,
				projectKey,
				stages,
				format ? { ...format, } : undefined,
			);
		}
		return {
			datasetName,
			projectKey,
			fileName,
			format: input.format,
			formatInferred: input.inferred,
			normalized: input.normalized,
			sourceBytes: input.sourceBytes,
			bytes: payload.byteLength,
			rows: input.rows,
			columns,
			schemaSource: input.schemaSource,
			bomRemoved: input.bomRemoved,
			stages: [...stages,],
		};
	}

	/**
	 * Create a new UploadedFiles dataset holding one local file exactly as it
	 * is, and let DSS read it: upload the file under its own name, detect the
	 * format and schema (`POST /actions/testAndDetectSettings/fsLike`, what
	 * dataikuapi's `autodetect_settings` calls), and, when the options force a
	 * format type or parameters (`sheet`, `rootPath`, `formatParams`), store
	 * them over the detected parameters of the same type and detect the schema
	 * again under them. Then store the schema and format, read the settings
	 * back, and count the rows DSS reads (up to {@link NATIVE_IMPORT_COUNT_CAP}).
	 * Parquet and ORC files are refused before any request: DSS reads them only
	 * from HDFS. As with {@link importFile}, an existing dataset is never
	 * touched, no mutation is replayed or rolled back, and a failure reports the
	 * last confirmed and the failed stage in `details`.
	 */
	async importFileNative(
		datasetName: string,
		localPath: string,
		opts: NativeImportDatasetFileOptions = {},
	): Promise<NativeImportDatasetFileResult> {
		const projectKey = this.resolveProjectKey(opts.projectKey,);
		assertImportDatasetName(datasetName,);
		const input = inspectNativeImportInput(localPath, datasetName, opts,);
		const stages = IMPORT_STAGES;
		const completed: ImportStage[] = ["validate",];
		let stage: ImportStage = "check";
		let created = false;
		const base = `/public/api/projects/${encodeURIComponent(projectKey,)}/datasets/${
			encodeURIComponent(datasetName,)
		}`;
		let format: { formatType: string; formatParams: Record<string, unknown>; } | undefined;
		let columns: Array<{ name: string; type: string; }> = [];
		let rows = 0;
		let rowsExact = true;
		try {
			const existing = (await this.list(projectKey,)).find((dataset,) =>
				dataset.name === datasetName,
			);
			if (existing) throw importCollisionError(datasetName, projectKey,);
			completed.push("check",);
			stage = "create";
			await this.create({ datasetName, dsType: "UploadedFiles", projectKey, },);
			created = true;
			completed.push("create",);
			stage = "upload";
			await this.client.upload(`${base}/uploaded/files`, localPath, input.fileName,);
			const stored = await this.listUploadedFiles(datasetName, projectKey,);
			if (
				stored.length !== 1 || stored[0].filename !== input.fileName
				|| stored[0].length !== input.bytes
			) {
				throw new ClientValidationError(
					`DSS did not verify upload of ${input.fileName} to dataset ${datasetName}.`,
					"validation_failed",
					undefined,
					{ expectedBytes: input.bytes, storedFiles: stored.length, },
				);
			}
			completed.push("upload",);
			stage = "detect";
			let detection = await this.detectFileFormat(datasetName, projectKey, true,);
			if (input.formatParams !== undefined) {
				const type = input.formatType ?? (detection.ok ? detection.type : undefined);
				if (type === undefined) throw detectionFailure(detection, input.fileName, undefined,);
				const formatParams = {
					...(detection.ok && detection.type === type ? detection.params : undefined),
					...input.formatParams,
				};
				await this.update(datasetName, { formatType: type, formatParams, }, projectKey,);
				detection = await this.detectFileFormat(datasetName, projectKey, false,);
				if (detection.ok && detection.type !== type) {
					throw new ClientValidationError(
						`DSS read ${input.fileName} as format "${detection.type}" instead of the requested "${type}".`,
						"validation_failed",
					);
				}
				if (!detection.ok) throw detectionFailure(detection, input.fileName, type,);
			}
			if (
				!detection.ok || detection.type === undefined || detection.params === undefined
				|| detection.columns.length === 0
			) {
				throw detectionFailure(detection, input.fileName, input.formatType,);
			}
			format = { formatType: detection.type, formatParams: detection.params, };
			columns = detection.columns.map(({ name, type, },) => ({ name, type, }),);
			const schemaColumns = detection.columns;
			completed.push("detect",);
			stage = "schema";
			await this.updateSchema(datasetName, schemaColumns, projectKey,);
			completed.push("schema",);
			stage = "format";
			await this.update(datasetName, format, projectKey,);
			completed.push("format",);
			stage = "verify";
			const details = await this.get(datasetName, projectKey,);
			const storedColumns = details.schema?.columns ?? [];
			const storedParams: Record<string, unknown> = isRecord(details.formatParams,)
				? details.formatParams
				: {};
			if (
				details.type?.toLowerCase() !== "uploadedfiles"
				|| details.formatType !== format.formatType
				|| !isRecord(details.formatParams,)
				|| Object.entries(input.formatParams ?? {},).some(([key, value,],) =>
					JSON.stringify(storedParams[key],) !== JSON.stringify(value,),
				)
				|| storedColumns.length !== columns.length
				|| storedColumns.some((column, index,) =>
					column.name !== columns[index].name || column.type !== columns[index].type,
				)
			) {
				throw new ClientValidationError(
					`DSS did not store the expected schema or format for dataset ${datasetName}.`,
					"validation_failed",
				);
			}
			const { res, readSessionId, } = await this.dataStream(
				datasetName,
				NATIVE_IMPORT_COUNT_CAP + 1,
				projectKey,
				undefined,
			);
			if (res.body) {
				const counted = await collectTsvRowCount(
					res.body,
					NATIVE_IMPORT_COUNT_CAP + 1,
					Math.max(1, this.client.getRequestTimeoutMs(),),
				);
				rows = counted.count;
				rowsExact = !counted.bounded;
				if (rowsExact) await this.verifyStreamComplete(datasetName, projectKey, readSessionId,);
			}
			completed.push("verify",);
		} catch (error) {
			throw importStageError(
				error,
				stage,
				completed,
				created,
				datasetName,
				projectKey,
				stages,
				format ? { ...format, } : undefined,
				true,
			);
		}
		return {
			datasetName,
			projectKey,
			mode: "native",
			fileName: input.fileName,
			bytes: input.bytes,
			formatType: format.formatType,
			formatParams: format.formatParams,
			formatSource: input.formatParams === undefined ? "detected" : "explicit",
			rows,
			rowsExact,
			columns,
			schemaSource: "detected",
			stages: [...stages,],
		};
	}

	/**
	 * Ask DSS to read an UploadedFiles dataset's files
	 * (`POST /actions/testAndDetectSettings/fsLike`) and wait for the future.
	 * `detectPossibleFormats: true` lets DSS choose the format; `false` keeps
	 * the stored format and detects only the schema under it.
	 */
	private async detectFileFormat(
		datasetName: string,
		projectKey: string,
		detectPossibleFormats: boolean,
	): Promise<FormatDetection> {
		const endpoint = `/public/api/projects/${encodeURIComponent(projectKey,)}/datasets/${
			encodeURIComponent(datasetName,)
		}/actions/testAndDetectSettings/fsLike`;
		const task = dssTask(
			await this.client.post(endpoint, { detectPossibleFormats, inferStorageTypes: true, },),
			"Format detection",
		);
		const settled = await this.client.futures.waitTask(task, { timeoutMs: 120_000, },);
		if ("success" in settled && settled.success === false) {
			throw new ClientValidationError(
				`DSS format detection did not finish (state ${String(settled.state,)}).`,
				"validation_failed",
			);
		}
		const result = settled.result;
		const format = isRecord(result,) ? result["format"] : undefined;
		const detection = isRecord(format,) ? format["schemaDetection"] : undefined;
		const newSchema = isRecord(detection,) ? detection["newSchema"] : undefined;
		const rawColumns = isRecord(newSchema,) ? newSchema["columns"] : undefined;
		const columns = Array.isArray(rawColumns,)
				&& rawColumns.every((column,) =>
					isRecord(column,) && typeof column["name"] === "string"
					&& typeof column["type"] === "string",
				)
			? rawColumns as DatasetSchemaColumnInput[]
			: [];
		return {
			ok: isRecord(format,) && format["ok"] === true,
			type: isRecord(format,) && typeof format["type"] === "string" ? format["type"] : undefined,
			params: isRecord(format,) && isRecord(format["params"],) ? format["params"] : undefined,
			columns,
			errorMessage: isRecord(format,) && typeof format["errorMessage"] === "string"
				? format["errorMessage"]
				: undefined,
		};
	}

	/**
	 * Detect the format and schema of an uploaded workbook. Anything but a
	 * usable Excel detection is refused.
	 */
	private async detectUploadedFormat(
		datasetName: string,
		projectKey: string,
	): Promise<{
		formatType: string;
		formatParams: Record<string, unknown>;
		columns: DatasetSchemaColumnInput[];
	}> {
		const detection = await this.detectFileFormat(datasetName, projectKey, true,);
		if (
			!detection.ok || detection.type === undefined || detection.params === undefined
			|| detection.columns.length === 0
		) {
			throw new ClientValidationError(
				"DSS could not detect a format and schema for the uploaded workbook.",
				"validation_failed",
			);
		}
		if (detection.type !== "excel") {
			throw new ClientValidationError(
				`DSS detected the uploaded workbook as format "${detection.type}", not excel.`,
				"validation_failed",
			);
		}
		return {
			formatType: detection.type,
			formatParams: detection.params,
			columns: detection.columns,
		};
	}

	/** Clone dataset settings, preserving connection/storage, format, and schema fields. */
	async clone(
		sourceName: string,
		targetName: string,
		opts: DatasetCloneOptions = {},
	): Promise<DatasetCloneResult> {
		const pk = this.resolveProjectKey(opts.projectKey,);
		const settings = buildDatasetCloneSettings(
			await this.get(sourceName, pk,),
			targetName,
			pk,
			opts,
		);
		const created = await this.client.post<Record<string, unknown>>(
			`/public/api/projects/${encodeURIComponent(pk,)}/datasets/`,
			settings,
		);
		return { source: sourceName, target: targetName, projectKey: pk, created, settings, };
	}

	/**
	 * Update a dataset by deep-merging a patch into the current definition.
	 * A patch that sets `formatType` is read back: DSS stores an unknown format
	 * type without `formatParams` (and the dataset then fails at its first
	 * read), so in that case the previous settings are written back and the
	 * update fails with the known format types.
	 */
	async update(
		datasetName: string,
		data: Record<string, unknown>,
		projectKey?: string,
	): Promise<void> {
		const dsEnc = encodeURIComponent(datasetName,);
		const pkEnc = this.enc(projectKey,);
		const endpoint = `/public/api/projects/${pkEnc}/datasets/${dsEnc}`;
		const current = await this.client.get<Record<string, unknown>>(endpoint,);
		const merged = deepMerge(current, data,);
		await this.client.put<Record<string, unknown>>(endpoint, merged,);
		const formatType = data["formatType"];
		if (typeof formatType !== "string") return;
		const after = await this.client.get<Record<string, unknown>>(endpoint,);
		if (after["formatType"] === formatType && isRecord(after["formatParams"],)) return;
		const knownFormatTypes = [...KNOWN_DSS_FORMAT_TYPES,];
		const hint = `Use a formatType DSS knows (built in: ${
			knownFormatTypes.join(", ",)
		}; plugins can add more) with a formatParams object. To copy working settings, read formatType and formatParams from a dataset DSS detected (dss dataset get OTHER) or let dss dataset import-file --native detect them.`;
		let restored = true;
		try {
			await this.client.put<Record<string, unknown>>(endpoint, current,);
		} catch {
			restored = false;
		}
		throw new ClientValidationError(
			`DSS does not recognize formatType "${formatType}" for dataset ${datasetName}: it stored no format parameters. ${
				restored
					? "The previous settings were written back."
					: `Writing the previous settings back failed, so the dataset keeps the unusable format; set a valid one with dss dataset update ${datasetName}.`
			}`,
			"validation_failed",
			hint,
			{ datasetName, formatType, knownFormatTypes, restored, },
		);
	}

	/** Delete a dataset. */
	async delete(datasetName: string, projectKey?: string,): Promise<void> {
		const dsEnc = encodeURIComponent(datasetName,);
		await this.client.del(`/public/api/projects/${this.enc(projectKey,)}/datasets/${dsEnc}`,);
	}

	/** List all partitions of a partitioned dataset. */
	async listPartitions(datasetName: string, projectKey?: string,): Promise<string[]> {
		const dsEnc = encodeURIComponent(datasetName,);
		return this.client.get<string[]>(
			`/public/api/projects/${this.enc(projectKey,)}/datasets/${dsEnc}/partitions`,
		);
	}

	/** Clear a dataset's data. Omit `partitions` to clear the whole dataset. */
	async clear(datasetName: string, partitions?: string, projectKey?: string,): Promise<void> {
		const dsEnc = encodeURIComponent(datasetName,);
		const query = partitions ? `?partitions=${encodeURIComponent(partitions,)}` : "";
		await this.client.del(
			`/public/api/projects/${this.enc(projectKey,)}/datasets/${dsEnc}/data${query}`,
		);
	}

	/** Rename a dataset, updating downstream flow references. */
	async rename(oldName: string, newName: string, projectKey?: string,): Promise<void> {
		await this.client.postText(
			`/public/api/projects/${this.enc(projectKey,)}/actions/renameDataset`,
			{ oldName, newName, },
		);
	}
}
