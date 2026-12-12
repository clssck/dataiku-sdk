import {
	type Compressors,
	type FileMetaData,
	parquetMetadata,
	type ParquetParsers,
	parquetReadObjects,
	parquetSchema,
	type SchemaElement,
	type SchemaTree,
} from "hyparquet";
import * as zlib from "node:zlib";
import {
	assertDerivedColumnNames,
	CELL_NULL,
	CELL_OBJECT,
	CELL_SCALAR,
	cellShape,
	type DerivedColumn,
	type DerivedTable,
	type ImportColumn,
	invalidInput,
	MAX_DERIVED_CELLS,
	MAX_DERIVED_COLUMNS,
	MAX_DERIVED_RECORDS,
	resolveColumnOrder,
	toJsonText,
	verifyDerivedCells,
	writeCanonicalCsv,
} from "./dataset-import-common.js";
import type { DerivedAnalysis, } from "./dataset-import-json.js";

/** Largest total uncompressed column data (per the file's own metadata) a Parquet import decodes. */
export const PARQUET_MAX_UNCOMPRESSED_BYTES = 256 * 1024 * 1024;

/** A decoded timestamp: nanoseconds since the epoch, formatted once the column's zone handling is known. */
class ParquetTimestamp {
	constructor(readonly nanos: bigint,) {}
}

/** A decoded calendar date: days since the epoch. */
class ParquetDate {
	constructor(readonly days: number,) {}
}

const PARSERS: Partial<ParquetParsers> = {
	timestampFromMilliseconds: (millis,) => new ParquetTimestamp(millis * 1_000_000n,),
	timestampFromMicroseconds: (micros,) => new ParquetTimestamp(micros * 1_000n,),
	timestampFromNanoseconds: (nanos,) => new ParquetTimestamp(nanos,),
	dateFromDays: (days,) => new ParquetDate(days,),
	// JSON-annotated columns keep their exact text (numbers are not re-rendered).
	jsonFromBytes: (bytes,) => bytes && new TextDecoder("utf-8", { ignoreBOM: true, },).decode(bytes,),
};

function buildCompressors(): Compressors {
	const compressors: Compressors = {
		GZIP: (input, length,) => zlib.gunzipSync(input, { maxOutputLength: length, },),
		BROTLI: (input, length,) => zlib.brotliDecompressSync(input, { maxOutputLength: length, },),
	};
	if (typeof zlib.zstdDecompressSync === "function") {
		compressors.ZSTD = (input, length,) =>
			zlib.zstdDecompressSync(input, { maxOutputLength: length, },);
	}
	return compressors;
}

const COMPRESSORS = buildCompressors();
const SUPPORTED_CODECS: ReadonlySet<string> = new Set([
	"UNCOMPRESSED",
	"SNAPPY",
	...Object.keys(COMPRESSORS,),
],);

const SUB_MILLISECOND = /\.\d{4,}/;

/** How a Parquet leaf renders as canonical text. */
type LeafKind =
	| "string"
	| "binary"
	| "boolean"
	| "integer"
	| "unsigned64"
	| "float32"
	| "float64"
	| "decimal"
	| "date"
	| "timestamp"
	| "float16";

interface ColumnPlan {
	name: string;
	type: string;
	nested: boolean;
	kind: LeafKind | undefined;
	scale: number;
	adjustedToUtc: boolean;
	/** Whether a nested value holds unannotated BYTE_ARRAY leaves that need UTF-8 decoding. */
	binaryLeaf: boolean;
	/** Whether every timestamp leaf under this nested column is zone-less (rendered without `Z`). */
	zoneless: boolean;
}

function unsupported(name: string, what: string, datasetName: string,): Error {
	return invalidInput(
		`Parquet column "${name}" uses ${what}, which import-file cannot decode.`,
		datasetName,
		"Cast the column to a string, number, or timestamp when writing the Parquet file.",
	);
}

/** Leaf conversion kind and DSS type of one Parquet primitive column. */
function leafPlan(
	element: SchemaElement,
	name: string,
	datasetName: string,
): { kind: LeafKind; type: string; scale: number; adjustedToUtc: boolean; } {
	const { type, converted_type: ctype, logical_type: ltype, } = element;
	const plain = { scale: 0, adjustedToUtc: true, };
	const gate = ltype?.type;
	if (
		gate === "GEOMETRY" || gate === "GEOGRAPHY" || gate === "VARIANT" || gate === "FILE"
		|| gate === "BSON" || gate === "INTERVAL" || gate === "TIME" || ctype === "BSON"
		|| ctype === "INTERVAL" || ctype === "TIME_MILLIS" || ctype === "TIME_MICROS"
	) {
		throw unsupported(name, `the ${gate ?? ctype} type`, datasetName,);
	}
	if (ctype === "DECIMAL" || gate === "DECIMAL") {
		const precision = ltype?.type === "DECIMAL" ? ltype.precision : element.precision ?? 0;
		const scale = ltype?.type === "DECIMAL" ? ltype.scale : element.scale ?? 0;
		if (precision > 15) {
			throw unsupported(
				name,
				`DECIMAL(${precision},${scale}), more than the 15 digits that decode exactly`,
				datasetName,
			);
		}
		return { kind: "decimal", type: scale === 0 ? "bigint" : "double", scale, adjustedToUtc: true, };
	}
	if (ctype === "DATE" || gate === "DATE") {
		return { kind: "date", type: "dateonly", ...plain, };
	}
	if (ltype?.type === "TIMESTAMP") {
		const adjusted = ltype.isAdjustedToUTC;
		return {
			kind: "timestamp",
			type: adjusted ? "date" : "datetimenotz",
			scale: 0,
			adjustedToUtc: adjusted,
		};
	}
	if (ctype === "TIMESTAMP_MILLIS" || ctype === "TIMESTAMP_MICROS" || (!ctype && type === "INT96")) {
		return { kind: "timestamp", type: "date", ...plain, };
	}
	if (ltype?.type === "FLOAT16") return { kind: "float16", type: "float", ...plain, };
	if (ltype?.type === "INTEGER") {
		const { bitWidth, isSigned, } = ltype;
		if (!isSigned && bitWidth === 64) return { kind: "unsigned64", type: "bigint", ...plain, };
		const widened = isSigned ? bitWidth : bitWidth * 2;
		const stored = widened <= 8
			? "tinyint"
			: widened <= 16
			? "smallint"
			: widened <= 32
			? "int"
			: "bigint";
		return { kind: "integer", type: stored, ...plain, };
	}
	switch (ctype) {
		case "INT_8":
			return { kind: "integer", type: "tinyint", ...plain, };
		case "INT_16":
		case "UINT_8":
			return { kind: "integer", type: "smallint", ...plain, };
		case "INT_32":
		case "UINT_16":
			return { kind: "integer", type: "int", ...plain, };
		case "INT_64":
		case "UINT_32":
			return { kind: "integer", type: "bigint", ...plain, };
		case "UINT_64":
			return { kind: "unsigned64", type: "bigint", ...plain, };
		default:
			break;
	}
	switch (type) {
		case "BOOLEAN":
			return { kind: "boolean", type: "boolean", ...plain, };
		case "INT32":
			return { kind: "integer", type: "int", ...plain, };
		case "INT64":
			return { kind: "integer", type: "bigint", ...plain, };
		case "FLOAT":
			return { kind: "float32", type: "float", ...plain, };
		case "DOUBLE":
			return { kind: "float64", type: "double", ...plain, };
		case "BYTE_ARRAY":
			return ctype === "UTF8" || ctype === "ENUM" || ctype === "JSON" || gate === "STRING"
					|| gate === "ENUM" || gate === "JSON"
				? { kind: "string", type: "string", ...plain, }
				: { kind: "binary", type: "string", ...plain, };
		case "FIXED_LEN_BYTE_ARRAY":
			if (gate === "UUID") return { kind: "string", type: "string", ...plain, };
			throw unsupported(name, "a fixed-length binary type", datasetName,);
		default:
			throw unsupported(name, "an unrecognized physical type", datasetName,);
	}
}

/** Every primitive leaf under a schema node. */
function leaves(node: SchemaTree,): SchemaTree[] {
	return node.children.length === 0 ? [node,] : node.children.flatMap(leaves,);
}

function planColumn(node: SchemaTree, datasetName: string,): ColumnPlan {
	const { element, } = node;
	const name = element.name;
	const base = { name, binaryLeaf: false, zoneless: false, scale: 0, adjustedToUtc: true, };
	if (node.children.length === 0 && element.repetition_type !== "REPEATED") {
		const leaf = leafPlan(element, name, datasetName,);
		return { ...base, nested: false, ...leaf, };
	}
	const found = leaves(node,).map((leaf,) => ({
		leaf,
		plan: leafPlan(leaf.element, name, datasetName,),
	}),);
	const timestamps = found.filter(({ plan, },) => plan.kind === "timestamp",);
	const isMap = element.converted_type === "MAP" || element.logical_type?.type === "MAP";
	const isList = element.repetition_type === "REPEATED" || element.converted_type === "LIST"
		|| element.logical_type?.type === "LIST";
	return {
		...base,
		nested: true,
		kind: undefined,
		type: isMap ? "map" : isList ? "array" : "object",
		binaryLeaf: found.some(({ plan, },) => plan.kind === "binary",),
		zoneless: timestamps.length > 0 && timestamps.every(({ plan, },) => !plan.adjustedToUtc,),
	};
}

function floorDiv(num: bigint, den: bigint,): bigint {
	const quotient = num / den;
	return num % den !== 0n && (num < 0n) !== (den < 0n) ? quotient - 1n : quotient;
}

/**
 * Timestamp text for a cell. A zone-less top-level value separates date and
 * time with a space, the only `datetimenotz` form DSS reads back; nested values
 * (JSON text) keep ISO 8601.
 */
function timestampText(
	nanos: bigint,
	zoneless: boolean,
	spaced: boolean,
	name: string,
	datasetName: string,
): string {
	const millis = floorDiv(nanos, 1_000_000n,);
	const date = new Date(Number(millis,),);
	if (Number.isNaN(date.getTime(),)) {
		throw invalidInput(
			`Parquet column "${name}" holds a timestamp outside the supported range.`,
			datasetName,
		);
	}
	const subMillis = nanos - millis * 1_000_000n;
	const fraction = subMillis === 0n
		? ""
		: subMillis.toString().padStart(6, "0",).replace(/0+$/, "",);
	const iso = date.toISOString();
	const text = `${iso.slice(0, -1,)}${fraction}${zoneless ? "" : "Z"}`;
	return zoneless && spaced ? text.replace("T", " ",) : text;
}

function dateText(days: number, name: string, datasetName: string,): string {
	const date = new Date(days * 86_400_000,);
	if (Number.isNaN(date.getTime(),)) {
		throw invalidInput(
			`Parquet column "${name}" holds a date outside the supported range.`,
			datasetName,
		);
	}
	return date.toISOString().slice(0, 10,);
}

/** Shortest decimal text that reads back as the same 32-bit float. */
function float32Text(value: number,): string {
	if (!Number.isFinite(value,)) return String(value,);
	for (let precision = 1; precision < 9; precision++) {
		const candidate = value.toPrecision(precision,);
		if (Math.fround(Number(candidate,),) === value) return String(Number(candidate,),);
	}
	return String(value,);
}

const STRICT_UTF8 = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true, },);

function binaryText(bytes: Uint8Array, name: string, datasetName: string,): string {
	try {
		return STRICT_UTF8.decode(bytes,);
	} catch {
		throw invalidInput(
			`Parquet column "${name}" holds binary data that is not valid UTF-8 text.`,
			datasetName,
			"Store the column as a UTF-8 string, or drop it before importing.",
		);
	}
}

/** Nested value with timestamps, dates, and unannotated binary turned into JSON-ready scalars. */
function nestedValue(value: unknown, plan: ColumnPlan, datasetName: string,): unknown {
	if (value instanceof ParquetTimestamp) {
		return timestampText(value.nanos, plan.zoneless, false, plan.name, datasetName,);
	}
	if (value instanceof ParquetDate) return dateText(value.days, plan.name, datasetName,);
	if (value instanceof Uint8Array) return binaryText(value, plan.name, datasetName,);
	if (Array.isArray(value,) || (ArrayBuffer.isView(value,) && !(value instanceof DataView))) {
		return Array.from(value as ArrayLike<unknown>, (item,) => nestedValue(item, plan, datasetName,),);
	}
	if (cellShape(value,) === CELL_OBJECT) {
		const out: Record<string, unknown> = {};
		for (const key of Object.keys(value as object,)) {
			out[key] = nestedValue((value as Record<string, unknown>)[key], plan, datasetName,);
		}
		return out;
	}
	return value;
}

function scalarText(value: unknown, plan: ColumnPlan, datasetName: string,): string {
	switch (plan.kind) {
		case "boolean":
			return value ? "true" : "false";
		case "float32":
			return float32Text(Number(value,),);
		case "float16":
		case "float64":
			return String(value,);
		case "decimal":
			return plan.scale === 0 ? String(value,) : Number(value,).toFixed(plan.scale,);
		case "date":
			return dateText((value as ParquetDate).days, plan.name, datasetName,);
		case "timestamp":
			return timestampText(
				(value as ParquetTimestamp).nanos,
				!plan.adjustedToUtc,
				true,
				plan.name,
				datasetName,
			);
		case "binary":
			return binaryText(value as Uint8Array, plan.name, datasetName,);
		default:
			// Read with `utf8: false`, ENUM (and logical-only JSON) text arrives as raw bytes.
			return value instanceof Uint8Array
				? binaryText(value, plan.name, datasetName,)
				: String(value,);
	}
}

const INT64_MAX = 2n ** 63n - 1n;

function decodeFailure(error: unknown, datasetName: string,): Error {
	const reason = error instanceof Error ? error.message.slice(0, 160,) : "unreadable";
	return invalidInput(
		`Parquet file could not be decoded: ${reason}.`,
		datasetName,
		"The file may be truncated, encrypted, or use a feature import-file does not read.",
	);
}

/** Parquet's own metadata, checked against the import caps; no column data is read. */
function readMetadata(bytes: Uint8Array, datasetName: string,): FileMetaData {
	let metadata: FileMetaData;
	try {
		const copy = bytes.byteOffset === 0 && bytes.byteLength === bytes.buffer.byteLength
			? bytes.buffer
			: bytes.slice().buffer;
		metadata = parquetMetadata(copy as ArrayBuffer,);
	} catch (error) {
		throw decodeFailure(error, datasetName,);
	}
	const rows = Number(metadata.num_rows,);
	if (rows === 0) throw invalidInput("Parquet file has no rows.", datasetName,);
	if (rows > MAX_DERIVED_RECORDS) {
		throw invalidInput(
			`Parquet file has ${rows} rows; import-file accepts at most ${MAX_DERIVED_RECORDS}.`,
			datasetName,
			"Split the file, or load larger tables through a connection-backed dataset or a recipe.",
		);
	}
	let uncompressed = 0n;
	for (const group of metadata.row_groups) {
		for (const column of group.columns) {
			const meta = column.meta_data;
			if (!meta) continue;
			uncompressed += meta.total_uncompressed_size;
			if (!SUPPORTED_CODECS.has(meta.codec,)) {
				throw invalidInput(
					`Parquet file uses the ${meta.codec} compression codec, which import-file cannot decode.`,
					datasetName,
					`Rewrite the file with ${[...SUPPORTED_CODECS,].join(", ",)} compression.`,
				);
			}
		}
	}
	if (uncompressed > BigInt(PARQUET_MAX_UNCOMPRESSED_BYTES,)) {
		throw invalidInput(
			`Parquet file holds ${uncompressed} bytes of column data; import-file decodes at most ${PARQUET_MAX_UNCOMPRESSED_BYTES}.`,
			datasetName,
			"Split the file, or load larger tables through a connection-backed dataset or a recipe.",
		);
	}
	return metadata;
}

function planColumns(metadata: FileMetaData, datasetName: string,): ColumnPlan[] {
	const root = parquetSchema(metadata,);
	assertDerivedColumnNames(
		root.children.map((child,) => child.element.name,),
		datasetName,
		"Parquet file",
	);
	if (root.children.length > MAX_DERIVED_COLUMNS) {
		throw invalidInput(`Parquet file has too many columns.`, datasetName,);
	}
	const rows = Number(metadata.num_rows,);
	if (rows * root.children.length > MAX_DERIVED_CELLS) {
		throw invalidInput(
			`The Parquet table would exceed ${MAX_DERIVED_CELLS} cells (rows x columns).`,
			datasetName,
			"Split the file, or load larger tables through a connection-backed dataset or a recipe.",
		);
	}
	return root.children.map((child,) => planColumn(child, datasetName,),);
}

/** What the file's own metadata settles: columns, types, and row count (no data pages read). */
export interface ParquetInspection {
	columns: ImportColumn[];
	rows: number;
}

/**
 * Validate a Parquet file's metadata synchronously: footer, row and size caps,
 * compression codecs, column names, and that every column type can be decoded
 * exactly. Column data is not read, so value-level checks wait for
 * {@link analyzeParquetImport}.
 */
export function inspectParquet(
	bytes: Uint8Array,
	datasetName: string,
	explicitColumns?: readonly ImportColumn[],
): ParquetInspection {
	const metadata = readMetadata(bytes, datasetName,);
	const plans = planColumns(metadata, datasetName,);
	const { columns, } = resolveColumnOrder(plans, datasetName, "Parquet", explicitColumns,);
	return { columns, rows: Number(metadata.num_rows,), };
}

/**
 * Decode a Parquet file locally and normalize it to a canonical CSV.
 *
 * Column types come from the Parquet schema (INT8..INT64 to `tinyint`..`bigint`,
 * FLOAT/DOUBLE to `float`/`double`, BOOLEAN, strings, DECIMAL up to 15 digits,
 * DATE to `dateonly`, UTC-adjusted timestamps to `date` and zone-less ones to
 * `datetimenotz`); LIST columns become `array`, MAP `map`, STRUCT `object`, each
 * cell the compact JSON text of the value. A timestamp with sub-millisecond
 * digits keeps them as text and makes its column `string` (DSS date columns
 * hold milliseconds); unsigned 64-bit values beyond the signed range likewise.
 * Unsupported types (TIME, INTERVAL, geospatial, VARIANT, BSON, fixed-length
 * binary, DECIMAL over 15 digits, non-UTF-8 binary) and the LZ4/LZO codecs are
 * refused before anything is sent.
 */
export async function analyzeParquetImport(
	bytes: Uint8Array,
	datasetName: string,
	explicitColumns?: readonly ImportColumn[],
): Promise<DerivedAnalysis> {
	const metadata = readMetadata(bytes, datasetName,);
	const plans = planColumns(metadata, datasetName,);
	const rowCount = Number(metadata.num_rows,);
	let rows: Array<Record<string, unknown>>;
	try {
		const copy = bytes.byteOffset === 0 && bytes.byteLength === bytes.buffer.byteLength
			? bytes.buffer
			: bytes.slice().buffer;
		rows = await parquetReadObjects({
			file: copy as ArrayBuffer,
			metadata,
			utf8: false,
			geoparquet: false,
			compressors: COMPRESSORS,
			parsers: PARSERS,
		},);
	} catch (error) {
		throw decodeFailure(error, datasetName,);
	}
	if (rows.length !== rowCount) {
		throw invalidInput(
			"Parquet file decoded to a different row count than its metadata states.",
			datasetName,
		);
	}
	const columns: DerivedColumn[] = plans.map((plan,) => ({
		name: plan.name,
		type: plan.type,
		texts: Array.from({ length: rowCount, }, () => null as string | null,),
		shapes: new Uint8Array(rowCount,),
	}),);
	plans.forEach((plan, position,) => {
		const column = columns[position];
		for (let row = 0; row < rowCount; row++) {
			const value = rows[row][plan.name];
			const shape = cellShape(value,);
			if (shape === CELL_NULL) continue;
			column.shapes[row] = plan.nested ? shape : CELL_SCALAR;
			if (plan.nested) {
				const prepared = nestedValue(value, plan, datasetName,);
				column.texts[row] = toJsonText(prepared, datasetName, plan.name,);
			} else {
				column.texts[row] = scalarText(value, plan, datasetName,);
			}
		}
		if (
			plan.kind === "unsigned64"
			&& rows.some((r,) => typeof r[plan.name] === "bigint" && (r[plan.name] as bigint) > INT64_MAX,)
		) {
			column.type = "string";
		}
		if (
			(column.type === "date" || column.type === "datetimenotz")
			&& column.texts.some((text,) => text !== null && SUB_MILLISECOND.test(text,),)
		) {
			column.type = "string";
		}
	},);
	const table: DerivedTable = { columns, rows: rowCount, };
	const resolved = resolveColumnOrder(columns, datasetName, "Parquet", explicitColumns,);
	verifyDerivedCells(table, resolved.columns, resolved.order, datasetName, "Parquet",);
	return {
		columns: resolved.columns,
		schemaSource: explicitColumns ? "explicit" : "inferred",
		rows: rowCount,
		payload: writeCanonicalCsv(table, resolved.columns, resolved.order, datasetName,),
		bomRemoved: false,
	};
}
