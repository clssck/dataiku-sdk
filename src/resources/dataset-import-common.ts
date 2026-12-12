import { ClientValidationError, } from "../errors.js";

/** Most columns a JSON, JSON Lines, or Parquet import may produce (one per top-level key or field). */
export const MAX_DERIVED_COLUMNS = 4096;

/** Most records a JSON, JSON Lines, or Parquet import may produce. */
export const MAX_DERIVED_RECORDS = 500_000;

/** Most cells (records x columns) a derived table may hold in memory. */
export const MAX_DERIVED_CELLS = 20_000_000;

/** Deepest nesting of one cell value (objects and arrays inside objects and arrays). */
export const MAX_NESTING_DEPTH = 64;

/** Largest canonical CSV built from JSON, JSON Lines, or Parquet input. */
export const NORMALIZED_MAX_BYTES = 128 * 1024 * 1024;

/** Every stage `dataset import-file` can run, in order; `detect` runs only for XLSX. */
export const IMPORT_STAGES = [
	"validate",
	"check",
	"create",
	"upload",
	"detect",
	"schema",
	"format",
	"verify",
] as const;
export type ImportStage = typeof IMPORT_STAGES[number];

/** Stages of every format but XLSX (no DSS-side detection). */
export const LOCAL_SCHEMA_STAGES: readonly ImportStage[] = IMPORT_STAGES.filter((stage,) =>
	stage !== "detect",
);

/** DSS storage types accepted in an explicit import schema. */
export const IMPORT_COLUMN_TYPES = [
	"string",
	"tinyint",
	"smallint",
	"int",
	"bigint",
	"float",
	"double",
	"boolean",
	"date",
	"dateonly",
	"datetimenotz",
	"geopoint",
	"geometry",
	"array",
	"map",
	"object",
] as const;

export const COLUMN_TYPES: ReadonlySet<string> = new Set(IMPORT_COLUMN_TYPES,);

export interface ImportColumn {
	name: string;
	type: string;
	comment?: string;
	[key: string]: unknown;
}

export type ImportStageDetails = {
	datasetName: string;
	projectKey?: string;
	failedStage: ImportStage;
	lastConfirmedStage: ImportStage | null;
	completedStages: ImportStage[];
	remainingStages: ImportStage[];
	/** Whether the dataset exists because of this import: `unknown` after an indeterminate create. */
	datasetCreated: boolean | "unknown";
};

export function importStageDetails(
	datasetName: string,
	projectKey: string | undefined,
	failedStage: ImportStage,
	completed: readonly ImportStage[],
	datasetCreated: boolean | "unknown",
	stages: readonly ImportStage[],
): ImportStageDetails {
	return {
		datasetName,
		...(projectKey ? { projectKey, } : {}),
		failedStage,
		lastConfirmedStage: completed.at(-1,) ?? null,
		completedStages: [...completed,],
		remainingStages: stages.slice(stages.indexOf(failedStage,),),
		datasetCreated,
	};
}

/**
 * A local-input refusal raised before anything is sent. Messages name lines,
 * records, and columns, never cell values; the entry points rewrite the stage
 * details for the resolved format's stage list.
 */
export function invalidInput(
	message: string,
	datasetName: string,
	hint?: string,
	extra?: Record<string, unknown>,
): ClientValidationError {
	return new ClientValidationError(message, "validation_failed", hint, {
		...importStageDetails(datasetName, undefined, "validate", [], false, LOCAL_SCHEMA_STAGES,),
		...extra,
	},);
}

export function errnoCode(error: unknown,): string {
	return error instanceof Error && "code" in error && typeof error.code === "string"
		? error.code
		: "read failed";
}

const INTEGER_PATTERN = /^[+-]?\d+$/;
const DECIMAL_PATTERN = /^[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?$/;
const BOOLEAN_PATTERN = /^(?:true|false)$/i;
const INTEGER_RANGES: Readonly<Record<string, readonly [bigint, bigint,]>> = {
	tinyint: [-(2n ** 7n), 2n ** 7n - 1n,],
	smallint: [-(2n ** 15n), 2n ** 15n - 1n,],
	int: [-(2n ** 31n), 2n ** 31n - 1n,],
	bigint: [-(2n ** 63n), 2n ** 63n - 1n,],
};

/**
 * Date text forms a DSS CSV dataset reads back (confirmed live on DSS 15): `date`
 * is ISO 8601 with `Z` or a `+hhmm` offset, `datetimenotz` separates date and
 * time with a space (an ISO `T` reads as empty), `dateonly` is `YYYY-MM-DD`.
 */
const DATE_PATTERN = /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,3})?(?:Z|[+-]\d{4})$/;
const DATETIME_NOTZ_PATTERN = /^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d(?:\.\d{1,3})?$/;
const DATEONLY_PATTERN = /^\d{4}-\d\d-\d\d$/;

/** Whether a non-empty cell parses as the column's storage type; other types accept anything. */
export function cellMatchesType(value: string, type: string,): boolean {
	if (type === "date") return DATE_PATTERN.test(value,);
	if (type === "datetimenotz") return DATETIME_NOTZ_PATTERN.test(value,);
	if (type === "dateonly") return DATEONLY_PATTERN.test(value,);
	const range = INTEGER_RANGES[type];
	if (range) {
		if (!INTEGER_PATTERN.test(value,)) return false;
		const parsed = BigInt(value,);
		return parsed >= range[0] && parsed <= range[1];
	}
	if (type === "float" || type === "double") return DECIMAL_PATTERN.test(value,);
	if (type === "boolean") return BOOLEAN_PATTERN.test(value,);
	return true;
}

export const MAX_REPORTED_ISSUES = 20;

/** A cell that does not fit its column type: where it is, never what it holds. */
export interface CellIssue {
	/** Physical line for delimited text; 1-based record number for derived tables. */
	line?: number;
	record?: number;
	column: string;
	expectedType: string;
}

/** A JSON number kept as its source text, so `1.0` and 20-digit integers survive. */
export class RawNumber {
	constructor(readonly source: string,) {}
}

/** Shape of a derived cell: absent (null), scalar text, or JSON text of a nested value. */
export const CELL_NULL = 0;
export const CELL_SCALAR = 1;
export const CELL_OBJECT = 2;
export const CELL_ARRAY = 3;

export interface DerivedColumn {
	name: string;
	type: string;
	/** Canonical text of each row's cell; `null` is an absent value. */
	texts: Array<string | null>;
	/** `CELL_*` shape of each row's cell. */
	shapes: Uint8Array;
}

/** A table derived from JSON, JSON Lines, or Parquet, column-major. */
export interface DerivedTable {
	columns: DerivedColumn[];
	rows: number;
}

/** Shape of a decoded value. */
export function cellShape(value: unknown,): number {
	if (value === null || value === undefined) return CELL_NULL;
	if (Array.isArray(value,) || (ArrayBuffer.isView(value,) && !(value instanceof DataView))) {
		return CELL_ARRAY;
	}
	if (
		typeof value === "object" && !(value instanceof RawNumber) && !(value instanceof Date)
		&& !(value instanceof Uint8Array)
	) {
		return CELL_OBJECT;
	}
	return CELL_SCALAR;
}

/**
 * Compact JSON text of a decoded nested value. Numbers keep their source text
 * (`RawNumber`) or digits (`bigint`); anything JSON cannot carry (NaN,
 * Infinity, binary, over-deep nesting) is refused rather than altered.
 */
export function toJsonText(
	value: unknown,
	datasetName: string,
	columnName: string,
	depth = 0,
): string {
	if (depth > MAX_NESTING_DEPTH) {
		throw invalidInput(
			`Column "${columnName}" nests values more than ${MAX_NESTING_DEPTH} levels deep.`,
			datasetName,
		);
	}
	if (value === null || value === undefined) return "null";
	if (typeof value === "string") return JSON.stringify(value,);
	if (typeof value === "boolean") return value ? "true" : "false";
	if (typeof value === "bigint") return value.toString();
	if (value instanceof RawNumber) return value.source;
	if (typeof value === "number") {
		if (!Number.isFinite(value,)) {
			throw invalidInput(
				`Column "${columnName}" holds a NaN or infinite number inside a nested value, which JSON cannot carry.`,
				datasetName,
				"Replace it with null in the source, or flatten the column.",
			);
		}
		return String(value,);
	}
	if (value instanceof Date) return JSON.stringify(value.toISOString(),);
	if (Array.isArray(value,) || (ArrayBuffer.isView(value,) && !(value instanceof Uint8Array))) {
		const items = Array.from(
			value as ArrayLike<unknown>,
			(item,) => toJsonText(item, datasetName, columnName, depth + 1,),
		);
		return `[${items.join(",",)}]`;
	}
	if (typeof value === "object" && !(value instanceof Uint8Array)) {
		const entries = Object.keys(value,).map((key,) =>
			`${JSON.stringify(key,)}:${
				toJsonText((value as Record<string, unknown>)[key], datasetName, columnName, depth + 1,)
			}`,
		);
		return `{${entries.join(",",)}}`;
	}
	throw invalidInput(
		`Column "${columnName}" holds binary data inside a nested value, which JSON cannot carry.`,
		datasetName,
	);
}

function cellFits(text: string, shape: number, type: string,): boolean {
	if (type === "object" || type === "map") return shape === CELL_OBJECT;
	if (type === "array") return shape === CELL_ARRAY;
	if (shape !== CELL_SCALAR) return type === "string";
	return cellMatchesType(text, type,);
}

/**
 * Pair the derived column names with an explicit schema: it must name exactly
 * the derived columns (any order) and then fixes their order and types. Without
 * one, the inferred types and discovery order stand. Returns the stored
 * columns and, per stored column, its index in the derived table.
 */
export function resolveColumnOrder(
	derived: ReadonlyArray<{ name: string; type: string; }>,
	datasetName: string,
	sourceLabel: string,
	explicitColumns: readonly ImportColumn[] | undefined,
): { columns: ImportColumn[]; order: number[]; } {
	if (!explicitColumns) {
		return {
			columns: derived.map(({ name, type, },) => ({ name, type, }),),
			order: derived.map((_, index,) => index,),
		};
	}
	const byName = new Map(derived.map((column, index,) => [column.name, index,],),);
	const declared = new Set(explicitColumns.map((column,) => column.name,),);
	if (declared.size !== explicitColumns.length) {
		throw invalidInput("The schema lists a column more than once.", datasetName,);
	}
	const missing = derived.filter((column,) => !declared.has(column.name,),).map((column,) =>
		column.name,
	);
	const extra = explicitColumns.filter((column,) => !byName.has(column.name,),).map((column,) =>
		column.name,
	);
	if (missing.length > 0 || extra.length > 0) {
		const parts = [
			...(missing.length > 0
				? [`not in the schema: ${JSON.stringify(missing.slice(0, 10,),)}`,]
				: []),
			...(extra.length > 0 ? [`not in the data: ${JSON.stringify(extra.slice(0, 10,),)}`,] : []),
		];
		throw invalidInput(
			`Schema columns do not match the ${sourceLabel} columns; ${parts.join("; ",)}.`,
			datasetName,
			"List every column of the data exactly once; the schema order becomes the column order.",
		);
	}
	return {
		columns: explicitColumns.map((column,) => ({ ...column, }),),
		order: explicitColumns.map((column,) => byName.get(column.name,)!,),
	};
}

/**
 * Every present cell must fit its stored column type: numbers and booleans
 * parse, nested values sit in `object`/`map`/`array` (or `string`) columns, and
 * `date`/`datetimenotz`/`dateonly` values use a text form DSS reads back (see {@link cellMatchesType}). Errors
 * name records and columns, never values.
 */
export function verifyDerivedCells(
	table: DerivedTable,
	columns: readonly ImportColumn[],
	order: readonly number[],
	datasetName: string,
	sourceLabel: string,
): void {
	const issues: CellIssue[] = [];
	let issueCount = 0;
	order.forEach((source, position,) => {
		const { name, type, } = columns[position];
		const { texts, shapes, } = table.columns[source];
		for (let row = 0; row < table.rows; row++) {
			const text = texts[row];
			if (text === null || cellFits(text, shapes[row], type,)) continue;
			issueCount++;
			if (issues.length < MAX_REPORTED_ISSUES) {
				issues.push({ record: row + 1, column: name, expectedType: type, },);
			}
		}
	},);
	if (issueCount === 0) return;
	const first = issues[0];
	throw invalidInput(
		`${issueCount} ${sourceLabel} value(s) do not fit their column type; first: record ${first.record}, column "${first.column}" (${first.expectedType}).`,
		datasetName,
		"Declare those columns with a fitting type in --schema-file: string keeps any value's exact text; date is ISO 8601 with Z or +hhmm and at most milliseconds, datetimenotz is 'YYYY-MM-DD HH:MM:SS[.fff]' (an ISO T reads as empty in DSS), dateonly is YYYY-MM-DD; object, map, and array take nested values.",
		{ invalidCells: issues, invalidCellCount: issueCount, },
	);
}

const NEEDS_QUOTES = /[",\r\n]/;

function csvField(text: string,): string {
	return NEEDS_QUOTES.test(text,) ? `"${text.replaceAll('"', '""',)}"` : text;
}

/**
 * Canonical CSV of a derived table: UTF-8, comma separator, LF line ends, a
 * header row, fields quoted (inner quotes doubled) when they hold a comma,
 * quote, CR, or LF. An absent value is an empty field; an empty string is `""`.
 */
export function writeCanonicalCsv(
	table: DerivedTable,
	columns: readonly ImportColumn[],
	order: readonly number[],
	datasetName: string,
): Uint8Array {
	const header = `${columns.map((column,) => csvField(column.name,),).join(",",)}\n`;
	const parts: string[] = [header,];
	let length = header.length;
	const lone = order.length === 1;
	for (let row = 0; row < table.rows; row++) {
		for (let position = 0; position < order.length; position++) {
			const text = table.columns[order[position]].texts[row];
			// A blank line would read as no record at all, so a lone column never writes an empty field.
			const field = text === null ? (lone ? '""' : "") : text === "" ? '""' : csvField(text,);
			if (position > 0) parts.push(",",);
			parts.push(field,);
			length += field.length + 1;
		}
		parts.push("\n",);
		// UTF-16 length never exceeds the UTF-8 byte length of the same text; the final check is exact.
		if (length > NORMALIZED_MAX_BYTES) break;
	}
	const payload = length > NORMALIZED_MAX_BYTES ? undefined : new TextEncoder().encode(
		parts.join("",),
	);
	if (!payload || payload.byteLength > NORMALIZED_MAX_BYTES) {
		throw invalidInput(
			`The canonical CSV built from this file exceeds ${NORMALIZED_MAX_BYTES} bytes.`,
			datasetName,
			"Split the file, or load larger tables through a connection-backed dataset or a recipe.",
		);
	}
	return payload;
}

/** Check derived column names: non-empty, unique, and within the column cap. */
export function assertDerivedColumnNames(
	names: readonly string[],
	datasetName: string,
	sourceLabel: string,
): void {
	if (names.length === 0) {
		throw invalidInput(`${sourceLabel} has no columns.`, datasetName,);
	}
	if (names.length > MAX_DERIVED_COLUMNS) {
		throw invalidInput(
			`${sourceLabel} has ${names.length} columns; import-file accepts at most ${MAX_DERIVED_COLUMNS}.`,
			datasetName,
			"Records whose keys are data (one key per id, date, ...) belong in a map column: nest them under one key.",
		);
	}
	const seen = new Set<string>();
	names.forEach((name, index,) => {
		if (name.trim() === "") {
			throw invalidInput(`${sourceLabel} column ${index + 1} has an empty name.`, datasetName,);
		}
		if (seen.has(name,)) {
			throw invalidInput(`${sourceLabel} repeats column "${name}".`, datasetName,);
		}
		seen.add(name,);
	},);
}
