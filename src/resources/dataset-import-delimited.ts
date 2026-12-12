import * as fs from "node:fs";
import { isRecord, } from "../utils/records.js";
import {
	cellMatchesType,
	COLUMN_TYPES,
	errnoCode,
	IMPORT_COLUMN_TYPES,
	type ImportColumn,
	invalidInput,
	MAX_REPORTED_ISSUES,
} from "./dataset-import-common.js";

/**
 * Explicit import schema: `{ columns: [...] }` or a bare column array (the
 * `dataset schema` output shape works). Each column needs a `name` and a DSS
 * `type`; other column fields (comment, meaning, maxLength) pass through. A
 * rejected type is never echoed, only the accepted list.
 */
export function parseImportSchema(
	input: unknown,
	datasetName: string,
	source = "schema",
): ImportColumn[] {
	const columns: unknown = Array.isArray(input,)
		? input
		: isRecord(input,)
		? input.columns
		: undefined;
	if (!Array.isArray(columns,)) {
		throw invalidInput(
			`${source} must be a JSON array of columns or an object with a "columns" array.`,
			datasetName,
		);
	}
	return columns.map((column: unknown, index,): ImportColumn => {
		if (!isRecord(column,)) {
			throw invalidInput(`${source} column ${index + 1} must be an object.`, datasetName,);
		}
		const { name, type, comment, } = column;
		if (typeof name !== "string" || name.trim() === "") {
			throw invalidInput(
				`${source} column ${index + 1} needs a non-empty string "name".`,
				datasetName,
			);
		}
		if (typeof type !== "string" || !COLUMN_TYPES.has(type,)) {
			throw invalidInput(
				`${source} column ${index + 1} has a missing or unsupported "type"; expected one of ${
					IMPORT_COLUMN_TYPES.join(", ",)
				}.`,
				datasetName,
			);
		}
		if (comment !== undefined && typeof comment !== "string") {
			throw invalidInput(`${source} column ${index + 1} has a non-string "comment".`, datasetName,);
		}
		return { ...column, name, type, };
	},);
}

/** Read and parse a `--schema-file`; the file content is never echoed. */
export function readImportSchemaFile(schemaPath: string, datasetName: string,): ImportColumn[] {
	let text: string;
	try {
		text = fs.readFileSync(schemaPath, "utf-8",);
	} catch (error) {
		throw invalidInput(
			`Cannot read schema file ${schemaPath}: ${errnoCode(error,)}.`,
			datasetName,
		);
	}
	let parsed: unknown;
	try {
		parsed = JSON.parse(text,);
	} catch {
		throw invalidInput(`Schema file ${schemaPath} is not valid JSON.`, datasetName,);
	}
	return parseImportSchema(parsed, datasetName, `Schema file ${schemaPath}`,);
}

/** Separator characters of the delimited-text formats, by character code. */
export const DELIMITED_SEPARATORS = {
	csv: 44,
	tsv: 9,
	"csv-semicolon": 59,
} as const;

export type DelimitedFormat = keyof typeof DELIMITED_SEPARATORS;

const LABELS: Record<DelimitedFormat, string> = {
	csv: "CSV",
	tsv: "TSV",
	"csv-semicolon": "Semicolon-delimited",
};

interface CellIssue {
	line: number;
	column: string;
	expectedType: string;
}

function countNewlines(text: string, start: number, end: number,): number {
	let count = 0;
	for (let index = text.indexOf("\n", start,); index !== -1 && index < end;) {
		count++;
		index = text.indexOf("\n", index + 1,);
	}
	return count;
}

/**
 * RFC 4180 records (one separator character, `"` quoting with `""` escapes, LF
 * or CRLF terminators; quoted fields may span lines). `onRecord` receives each
 * record with the physical line it starts on. A final line terminator ends the
 * last record instead of starting an empty one.
 */
function forEachRecord(
	text: string,
	separator: number,
	label: string,
	datasetName: string,
	onRecord: (fields: string[], line: number,) => void,
): void {
	const length = text.length;
	let index = 0;
	let line = 1;
	let recordLine = 1;
	let fields: string[] = [];
	let fieldPending = false;
	while (index < length) {
		const code = text.charCodeAt(index,);
		if (code === 34 && !fieldPending) {
			// Quoted field: collect up to the closing quote, unescaping "".
			const startLine = line;
			let value = "";
			let cursor = index + 1;
			for (;;) {
				const close = text.indexOf('"', cursor,);
				if (close === -1) {
					throw invalidInput(
						`${label} has an unterminated quoted field starting on line ${startLine}.`,
						datasetName,
					);
				}
				line += countNewlines(text, cursor, close,);
				value += text.slice(cursor, close,);
				if (text.charCodeAt(close + 1,) === 34) {
					value += '"';
					cursor = close + 2;
					continue;
				}
				index = close + 1;
				break;
			}
			const next = text.charCodeAt(index,);
			if (index < length && next !== separator && next !== 10 && next !== 13) {
				throw invalidInput(
					`${label} line ${line} has characters after a closing quote; quote the whole field and double inner quotes.`,
					datasetName,
				);
			}
			fields.push(value,);
			fieldPending = true;
			continue;
		}
		if (code === separator) {
			if (!fieldPending) fields.push("",);
			fieldPending = false;
			index++;
			continue;
		}
		if (code === 10 || code === 13) {
			if (code === 13) {
				if (text.charCodeAt(index + 1,) !== 10) {
					throw invalidInput(
						`${label} line ${line} ends with a bare carriage return; use LF or CRLF line endings.`,
						datasetName,
					);
				}
				index++;
			}
			index++;
			if (!fieldPending) fields.push("",);
			onRecord(fields, recordLine,);
			fields = [];
			fieldPending = false;
			line++;
			recordLine = line;
			continue;
		}
		let end = index;
		while (end < length) {
			const c = text.charCodeAt(end,);
			if (c === separator || c === 10 || c === 13) break;
			end++;
		}
		fields.push(text.slice(index, end,),);
		fieldPending = true;
		index = end;
	}
	if (fields.length > 0 || fieldPending) {
		if (!fieldPending) fields.push("",);
		onRecord(fields, recordLine,);
	}
}

function validateHeader(
	header: string[],
	label: string,
	datasetName: string,
	explicitColumns: readonly ImportColumn[] | undefined,
): readonly ImportColumn[] {
	const seen = new Set<string>();
	header.forEach((name, index,) => {
		if (name.trim() === "") {
			throw invalidInput(`${label} header column ${index + 1} is empty.`, datasetName,);
		}
		if (seen.has(name,)) {
			throw invalidInput(`${label} header repeats column "${name}".`, datasetName,);
		}
		seen.add(name,);
	},);
	if (!explicitColumns) return header.map((name,) => ({ name, type: "string", }),);
	if (explicitColumns.length !== header.length) {
		throw invalidInput(
			`Schema has ${explicitColumns.length} column(s); the ${label} header has ${header.length}.`,
			datasetName,
			"List every header column, in header order.",
		);
	}
	explicitColumns.forEach((column, index,) => {
		if (column.name !== header[index]) {
			throw invalidInput(
				`Schema column ${index + 1} is "${column.name}" but the ${label} header has "${
					header[index]
				}".`,
				datasetName,
				"List every header column, in header order.",
			);
		}
	},);
	return explicitColumns;
}

/** Local facts about a validated delimited-text import; never carries cell values. */
export interface DelimitedAnalysis {
	columns: ImportColumn[];
	schemaSource: "header" | "explicit";
	/** Data records after the header row. */
	rows: number;
	/** The exact bytes that get uploaded: the file without a leading UTF-8 BOM. */
	payload: Uint8Array;
	bomRemoved: boolean;
}

/**
 * Validate a delimited-text import locally: strict UTF-8 (a leading BOM is
 * dropped from the upload), a header row of unique non-empty names, every
 * record with the header's field count, and, with an explicit schema, the
 * header names in order plus numeric and boolean cells that parse as their
 * column type. Errors name lines and columns, never cell values.
 */
export function analyzeDelimited(
	bytes: Uint8Array,
	format: DelimitedFormat,
	datasetName: string,
	explicitColumns?: readonly ImportColumn[],
	inferred = false,
): DelimitedAnalysis {
	const label = LABELS[format];
	const bomRemoved = bytes.length >= 3 && bytes[0] === 0xEF && bytes[1] === 0xBB
		&& bytes[2] === 0xBF;
	const payload = bomRemoved ? bytes.subarray(3,) : bytes;
	let text: string;
	try {
		text = new TextDecoder("utf-8", { fatal: true, },).decode(payload,);
	} catch {
		throw invalidInput(
			`${label} file is not valid UTF-8.`,
			datasetName,
			"Re-encode the file as UTF-8.",
		);
	}
	let header: string[] | undefined;
	let columns: readonly ImportColumn[] = [];
	let rows = 0;
	const issues: CellIssue[] = [];
	let issueCount = 0;
	forEachRecord(text, DELIMITED_SEPARATORS[format], label, datasetName, (fields, line,) => {
		if (!header) {
			header = fields;
			columns = validateHeader(fields, label, datasetName, explicitColumns,);
			if (inferred && format === "csv" && fields.length === 1) {
				const other = /\t/.test(fields[0],) ? "tsv" : /;/.test(fields[0],) ? "csv-semicolon" : "";
				if (other !== "") {
					throw invalidInput(
						`The header of this .csv file has one column but contains a ${
							other === "tsv" ? "tab" : "semicolon"
						}; its delimiter is ambiguous.`,
						datasetName,
						`Pass --format ${other} if the file is ${
							other === "tsv" ? "tab" : "semicolon"
						}-delimited, or --format csv if the header really is one column.`,
					);
				}
			}
			return;
		}
		rows++;
		if (fields.length !== header.length) {
			throw invalidInput(
				`${label} line ${line} has ${fields.length} field(s); the header has ${header.length}.`,
				datasetName,
			);
		}
		if (!explicitColumns) return;
		for (let index = 0; index < fields.length; index++) {
			const value = fields[index];
			const column = columns[index];
			if (value === "" || cellMatchesType(value, column.type,)) continue;
			issueCount++;
			if (issues.length < MAX_REPORTED_ISSUES) {
				issues.push({ line, column: column.name, expectedType: column.type, },);
			}
		}
	},);
	if (!header) {
		throw invalidInput(`${label} file is empty; a header row is required.`, datasetName,);
	}
	if (issueCount > 0) {
		const first = issues[0];
		throw invalidInput(
			`${issueCount} ${label} cell(s) do not parse as their schema type; first: line ${first.line}, column "${first.column}" (${first.expectedType}).`,
			datasetName,
			"Fix the cells or declare those columns as string in the schema file. Empty cells are allowed (null). Dates: date is ISO 8601 with Z or +hhmm, datetimenotz is 'YYYY-MM-DD HH:MM:SS[.fff]', dateonly is YYYY-MM-DD.",
			{ invalidCells: issues, invalidCellCount: issueCount, },
		);
	}
	return {
		columns: columns.map((column,) => ({ ...column, }),),
		schemaSource: explicitColumns ? "explicit" : "header",
		rows,
		payload,
		bomRemoved,
	};
}
