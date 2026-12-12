import {
	assertDerivedColumnNames,
	CELL_ARRAY,
	CELL_NULL,
	CELL_OBJECT,
	cellShape,
	type DerivedColumn,
	type DerivedTable,
	type ImportColumn,
	invalidInput,
	MAX_DERIVED_CELLS,
	MAX_DERIVED_COLUMNS,
	MAX_DERIVED_RECORDS,
	RawNumber,
	resolveColumnOrder,
	toJsonText,
	verifyDerivedCells,
	writeCanonicalCsv,
} from "./dataset-import-common.js";

export type JsonFormat = "json" | "jsonl";

const KIND_STRING = 1;
const KIND_INTEGER = 2;
const KIND_DECIMAL = 4;
const KIND_BOOLEAN = 8;
const KIND_OBJECT = 16;
const KIND_ARRAY = 32;
const KIND_WIDE_INTEGER = 64;
const KIND_HUGE_INTEGER = 128;

const INT64_MIN = -(2n ** 63n);
const INT64_MAX = 2n ** 63n - 1n;
const INTEGER_SOURCE = /^-?\d+$/;

let sourceTextSupported: boolean | undefined;

/** `JSON.parse` must hand reviver callbacks the number's source text; refuse to import without it. */
function assertSourceTextSupport(datasetName: string,): void {
	if (sourceTextSupported === undefined) {
		let seen: string | undefined;
		try {
			JSON.parse("12345678901234567890", (_key, value, context?: { source?: string; },) => {
				seen = context?.source;
				return value;
			},);
		} catch {
			seen = undefined;
		}
		sourceTextSupported = seen === "12345678901234567890";
	}
	if (!sourceTextSupported) {
		throw invalidInput(
			"This runtime's JSON.parse does not expose number source text, so exact numbers cannot be preserved.",
			datasetName,
			"Upgrade Bun to 1.4.3 or newer.",
		);
	}
}

/** Parse JSON keeping every number as its source text; a failure never echoes the content. */
function parseJson(text: string, datasetName: string, where: string, hint?: string,): unknown {
	try {
		return JSON.parse(
			text,
			(_key, value, context?: { source?: string; },) =>
				typeof value === "number" ? new RawNumber(context?.source ?? String(value,),) : value,
		);
	} catch (error) {
		throw invalidInput(
			error instanceof RangeError
				? `${where} nests values too deeply.`
				: `${where} is not valid JSON.`,
			datasetName,
			error instanceof RangeError ? undefined : hint,
		);
	}
}

function plainObject(value: unknown,): value is Record<string, unknown> {
	return cellShape(value,) === CELL_OBJECT;
}

/** Records of a JSON array of objects (`json`) or of one JSON object per line (`jsonl`). */
function readRecords(
	text: string,
	format: JsonFormat,
	datasetName: string,
): Array<Record<string, unknown>> {
	const records: Array<Record<string, unknown>> = [];
	if (format === "json") {
		const parsed = parseJson(
			text,
			datasetName,
			"JSON file",
			"If the file holds one record per line, pass --format jsonl.",
		);
		if (!Array.isArray(parsed,)) {
			throw invalidInput(
				"JSON file must be a top-level array of objects.",
				datasetName,
				plainObject(parsed,)
					? "A wrapped document (an object holding the array) is not unwrapped; extract the array, or pass --format jsonl for one object per line."
					: undefined,
			);
		}
		if (parsed.length > MAX_DERIVED_RECORDS) {
			throw invalidInput(
				`JSON file has ${parsed.length} records; import-file accepts at most ${MAX_DERIVED_RECORDS}.`,
				datasetName,
				"Split the file, or load larger tables through a connection-backed dataset or a recipe.",
			);
		}
		parsed.forEach((item: unknown, index,) => {
			if (!plainObject(item,)) {
				throw invalidInput(`JSON record ${index + 1} is not an object.`, datasetName,);
			}
			records.push(item,);
		},);
		return records;
	}
	const lines = text.split("\n",);
	if (lines.length > MAX_DERIVED_RECORDS + 1) {
		throw invalidInput(
			`JSON Lines file has more than ${MAX_DERIVED_RECORDS} lines; import-file accepts at most ${MAX_DERIVED_RECORDS} records.`,
			datasetName,
			"Split the file, or load larger tables through a connection-backed dataset or a recipe.",
		);
	}
	lines.forEach((raw, index,) => {
		const line = raw.endsWith("\r",) ? raw.slice(0, -1,) : raw;
		if (line.trim() === "") return;
		const parsed = parseJson(line, datasetName, `JSON Lines line ${index + 1}`,);
		if (!plainObject(parsed,)) {
			throw invalidInput(
				`JSON Lines line ${index + 1} is not an object.`,
				datasetName,
				"Each line must hold one JSON object; a pretty-printed array belongs to --format json.",
			);
		}
		records.push(parsed,);
	},);
	return records;
}

/** DSS storage type for a column given the value kinds seen in it. */
function inferType(kinds: number,): string {
	const scalar = kinds & (KIND_STRING | KIND_INTEGER | KIND_DECIMAL | KIND_BOOLEAN);
	const nested = kinds & (KIND_OBJECT | KIND_ARRAY);
	if (nested === 0 && scalar === 0) return "string";
	if (scalar === 0 && nested === KIND_OBJECT) return "object";
	if (scalar === 0 && nested === KIND_ARRAY) return "array";
	if (nested !== 0) return "string";
	if (scalar === KIND_BOOLEAN) return "boolean";
	if (scalar === KIND_INTEGER) return kinds & KIND_HUGE_INTEGER ? "string" : "bigint";
	if (scalar === KIND_DECIMAL) return "double";
	if (scalar === (KIND_INTEGER | KIND_DECIMAL)) {
		return kinds & (KIND_WIDE_INTEGER | KIND_HUGE_INTEGER) ? "string" : "double";
	}
	return "string";
}

/** Local facts about a validated JSON or JSON Lines import; never carries values. */
export interface DerivedAnalysis {
	columns: ImportColumn[];
	schemaSource: "inferred" | "explicit";
	rows: number;
	/** The canonical CSV that gets uploaded. */
	payload: Uint8Array;
	bomRemoved: boolean;
}

function buildTable(
	records: ReadonlyArray<Record<string, unknown>>,
	datasetName: string,
): { table: DerivedTable; kinds: number[]; } {
	const rows = records.length;
	const index = new Map<string, number>();
	const columns: DerivedColumn[] = [];
	const kinds: number[] = [];
	records.forEach((record, row,) => {
		for (const key of Object.keys(record,)) {
			let position = index.get(key,);
			if (position === undefined) {
				if (columns.length >= MAX_DERIVED_COLUMNS) {
					throw invalidInput(
						`JSON records have more than ${MAX_DERIVED_COLUMNS} distinct keys; import-file accepts at most ${MAX_DERIVED_COLUMNS} columns.`,
						datasetName,
						"Records whose keys are data (one key per id, date, ...) belong in a map column: nest them under one key.",
					);
				}
				if ((columns.length + 1) * rows > MAX_DERIVED_CELLS) {
					throw invalidInput(
						`The JSON table would exceed ${MAX_DERIVED_CELLS} cells (records x distinct keys).`,
						datasetName,
						"Split the file, or flatten sparse keys into a map column.",
					);
				}
				position = columns.length;
				index.set(key, position,);
				columns.push({
					name: key,
					type: "string",
					texts: Array.from({ length: rows, }, () => null as string | null,),
					shapes: new Uint8Array(rows,),
				},);
				kinds.push(0,);
			}
			const value = record[key];
			const shape = cellShape(value,);
			if (shape === CELL_NULL) continue;
			const column = columns[position];
			column.shapes[row] = shape;
			if (shape === CELL_ARRAY) {
				column.texts[row] = toJsonText(value, datasetName, key,);
				kinds[position] |= KIND_ARRAY;
			} else if (shape === CELL_OBJECT) {
				column.texts[row] = toJsonText(value, datasetName, key,);
				kinds[position] |= KIND_OBJECT;
			} else if (typeof value === "string") {
				column.texts[row] = value;
				kinds[position] |= KIND_STRING;
			} else if (typeof value === "boolean") {
				column.texts[row] = value ? "true" : "false";
				kinds[position] |= KIND_BOOLEAN;
			} else {
				const source = (value as RawNumber).source;
				column.texts[row] = source;
				if (INTEGER_SOURCE.test(source,)) {
					kinds[position] |= KIND_INTEGER;
					if (source.length > 15) {
						kinds[position] |= KIND_WIDE_INTEGER;
						const big = BigInt(source,);
						if (big < INT64_MIN || big > INT64_MAX) kinds[position] |= KIND_HUGE_INTEGER;
					}
				} else {
					kinds[position] |= KIND_DECIMAL;
				}
			}
		}
	},);
	return { table: { columns, rows, }, kinds, };
}

/**
 * Validate a JSON (array of objects) or JSON Lines (one object per line)
 * import locally and normalize it to a canonical CSV.
 *
 * Columns are the union of the records' keys in first-seen order. A key a record
 * lacks and an explicit `null` both become an empty cell. Strings, booleans,
 * and numbers keep their exact text (numbers their JSON source text); a nested
 * object or array becomes its compact JSON text in an `object` or `array`
 * column, which the stored format reads back as JSON (`arrayMapFormat: json`).
 * Types are inferred from the values: all-integer columns are `bigint`,
 * numeric mixes `double`, booleans `boolean`, any other mix `string`; wide
 * integers that `double` cannot hold exactly stay `string`. JSON has no date
 * type, so date-looking strings stay `string` unless the schema file says
 * otherwise.
 */
export function analyzeJsonImport(
	bytes: Uint8Array,
	format: JsonFormat,
	datasetName: string,
	explicitColumns?: readonly ImportColumn[],
): DerivedAnalysis {
	assertSourceTextSupport(datasetName,);
	const bomRemoved = bytes.length >= 3 && bytes[0] === 0xEF && bytes[1] === 0xBB
		&& bytes[2] === 0xBF;
	let text: string;
	try {
		text = new TextDecoder("utf-8", { fatal: true, },).decode(
			bomRemoved ? bytes.subarray(3,) : bytes,
		);
	} catch {
		throw invalidInput(
			"JSON file is not valid UTF-8.",
			datasetName,
			"Re-encode the file as UTF-8.",
		);
	}
	const label = format === "json" ? "JSON" : "JSON Lines";
	const records = readRecords(text, format, datasetName,);
	if (records.length === 0) {
		throw invalidInput(`${label} file has no records.`, datasetName,);
	}
	const { table, kinds, } = buildTable(records, datasetName,);
	assertDerivedColumnNames(table.columns.map((column,) => column.name,), datasetName, label,);
	table.columns.forEach((column, position,) => {
		column.type = inferType(kinds[position],);
	},);
	const { columns, order, } = resolveColumnOrder(
		table.columns,
		datasetName,
		label,
		explicitColumns,
	);
	verifyDerivedCells(table, columns, order, datasetName, label,);
	return {
		columns,
		schemaSource: explicitColumns ? "explicit" : "inferred",
		rows: table.rows,
		payload: writeCanonicalCsv(table, columns, order, datasetName,),
		bomRemoved,
	};
}
