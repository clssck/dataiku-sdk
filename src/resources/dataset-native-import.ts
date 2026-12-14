import * as fs from "node:fs";
import * as path from "node:path";
import { ClientValidationError, } from "../errors.js";
import { isRecord, } from "../utils/records.js";
import { IMPORT_STAGES, importStageDetails, } from "./dataset-import-common.js";

/**
 * `formatType` values DSS 15 stores format parameters for (checked live: an
 * unknown value such as `fixedWidth` is stored without `formatParams`). Plugins
 * can add more, so this list names the known values; it is not the full set.
 */
export const KNOWN_DSS_FORMAT_TYPES = [
	"csv",
	"fixed",
	"excel",
	"json",
	"xml",
	"avro",
	"parquet",
	"delta",
	"rcfile",
	"sequencefile",
	"html",
	"line",
	"geojson",
	"shapefile",
	"sas",
	"syslog",
] as const;

/** Formats DSS reads only from HDFS datasets; an UploadedFiles dataset cannot hold them. */
const HDFS_ONLY_FORMAT_TYPES: ReadonlySet<string> = new Set([
	"parquet",
	"delta",
	"rcfile",
	"sequencefile",
],);

/** Write-only formats: DSS cannot read data back from them. */
const WRITE_ONLY_FORMAT_TYPES: ReadonlySet<string> = new Set(["html",],);

/** `--format-type` values a native import accepts. */
export const NATIVE_IMPORT_FORMAT_TYPES: readonly string[] = KNOWN_DSS_FORMAT_TYPES.filter((
	type,
) => !HDFS_ONLY_FORMAT_TYPES.has(type,) && !WRITE_ONLY_FORMAT_TYPES.has(type,),);

/** Extensions the canonical import reads; any other file is imported natively by default. */
export const CANONICAL_IMPORT_EXTENSIONS: ReadonlySet<string> = new Set([
	".csv",
	".tsv",
	".tab",
	".json",
	".jsonl",
	".ndjson",
	".xlsx",
	".parquet",
],);

/** Most rows the post-import read counts; past it `rowsExact` is false. */
export const NATIVE_IMPORT_COUNT_CAP = 1_000_000;

/** What the caller asks of DSS's detection; every field optional. */
export interface NativeImportOptions {
	/** DSS `formatType` to use instead of the detected one (e.g. `fixed`, `xml`, `excel`). */
	formatType?: string;
	/** DSS `formatParams` merged over the detected parameters of the same type. */
	formatParams?: Record<string, unknown>;
	/** Excel: the worksheet to read (implies `formatType: excel`). */
	sheet?: string;
	/** XML: the path of the elements that are records, e.g. `/root/items/item` (implies `formatType: xml`). */
	rootPath?: string;
}

/** Local facts about a native import; nothing of the file's content beyond its signature. */
export interface NativeImportInput {
	/** Name of the uploaded file: the local file's own name, so DSS sees its extension (`.gz`, `.xlsx`, ...). */
	fileName: string;
	bytes: number;
	/** The format type to force, when the options name one. */
	formatType: string | undefined;
	/** Parameters merged over DSS's (sheet and root path included); `undefined` without overrides. */
	formatParams: Record<string, unknown> | undefined;
}

/** A refusal before anything is sent, with the native stage list in `details`. */
export function nativeInvalid(
	message: string,
	datasetName: string,
	hint?: string,
	extra?: Record<string, unknown>,
): ClientValidationError {
	return new ClientValidationError(message, "validation_failed", hint, {
		...importStageDetails(datasetName, undefined, "validate", [], false, IMPORT_STAGES,),
		...extra,
	},);
}

/** Whether any option asks for the native import. */
export function hasNativeImportOptions(opts: NativeImportOptions,): boolean {
	return opts.formatType !== undefined || opts.formatParams !== undefined
		|| opts.sheet !== undefined || opts.rootPath !== undefined;
}

/** Whether a file without `--format` or `--native` is imported natively: its extension is not a canonical one. */
export function defaultsToNativeImport(localPath: string,): boolean {
	return !CANONICAL_IMPORT_EXTENSIONS.has(path.extname(localPath,).toLowerCase(),);
}

const PARQUET_HINT =
	"Import it with --format parquet instead (no --native and no native options): the CLI decodes Parquet locally and uploads a CSV. To keep Parquet files as they are, use an HDFS dataset.";

/** The forced type and merged parameters the options describe, after checking they agree. */
function resolveOverrides(
	opts: NativeImportOptions,
	datasetName: string,
): { formatType: string | undefined; formatParams: Record<string, unknown> | undefined; } {
	if (opts.formatParams !== undefined && !isRecord(opts.formatParams,)) {
		throw nativeInvalid("--format-params must be a JSON object.", datasetName,);
	}
	if (opts.sheet !== undefined && opts.rootPath !== undefined) {
		throw nativeInvalid(
			"--sheet selects an Excel worksheet and --root-path XML records; pass only one.",
			datasetName,
		);
	}
	const implied = opts.sheet !== undefined
		? "excel"
		: opts.rootPath !== undefined
		? "xml"
		: undefined;
	const formatType = opts.formatType ?? implied;
	if (formatType !== undefined) {
		if (HDFS_ONLY_FORMAT_TYPES.has(formatType,)) {
			throw nativeInvalid(
				`Format type ${formatType} is not supported on non-HDFS datasets, and an UploadedFiles dataset is not HDFS.`,
				datasetName,
				formatType === "parquet" ? PARQUET_HINT : "Load the file into an HDFS dataset instead.",
			);
		}
		if (!NATIVE_IMPORT_FORMAT_TYPES.includes(formatType,)) {
			throw nativeInvalid(
				`Unknown --format-type "${formatType}"; expected one of ${
					NATIVE_IMPORT_FORMAT_TYPES.join(", ",)
				}.`,
				datasetName,
				"Omit --format-type to let DSS detect the format. A plugin format can be set afterwards with dss dataset update NAME --data '{\"formatType\":...}'.",
			);
		}
	}
	if (implied !== undefined && formatType !== implied) {
		throw nativeInvalid(
			`${
				opts.sheet !== undefined ? "--sheet" : "--root-path"
			} applies to ${implied}, not --format-type ${formatType}.`,
			datasetName,
		);
	}
	for (
		const [flag, value,] of [["--sheet", opts.sheet,], ["--root-path", opts.rootPath,],] as const
	) {
		if (value !== undefined && value.trim() === "") {
			throw nativeInvalid(`${flag} must not be empty.`, datasetName,);
		}
	}
	if (!hasNativeImportOptions(opts,)) return { formatType: undefined, formatParams: undefined, };
	return {
		formatType,
		formatParams: {
			...opts.formatParams,
			// DSS's own selector for one sheet by name: `*` + the exact sheet name.
			...(opts.sheet !== undefined
				? { sheetSelectionMode: "NAMES", sheets: `*${opts.sheet}`, }
				: {}),
			...(opts.rootPath !== undefined ? { rootPath: opts.rootPath, } : {}),
		},
	};
}

/** Read the first and last four bytes of the file, enough for the Parquet and ORC signatures. */
function readSignature(localPath: string, size: number,): { head: Buffer; tail: Buffer; } {
	const fd = fs.openSync(localPath, "r",);
	try {
		const head = Buffer.alloc(Math.min(4, size,),);
		fs.readSync(fd, head, 0, head.length, 0,);
		const tail = Buffer.alloc(Math.min(4, size,),);
		fs.readSync(fd, tail, 0, tail.length, size - tail.length,);
		return { head, tail, };
	} finally {
		fs.closeSync(fd,);
	}
}

/**
 * Check a native import before any request: options that agree, a non-empty
 * regular file, and not a Parquet or ORC file (DSS reads those only from HDFS,
 * so an UploadedFiles dataset holding one would be unreadable). The file's
 * content is otherwise DSS's to read.
 */
export function inspectNativeImportInput(
	localPath: string,
	datasetName: string,
	opts: NativeImportOptions,
): NativeImportInput {
	const overrides = resolveOverrides(opts, datasetName,);
	let stat: fs.Stats;
	let signature: { head: Buffer; tail: Buffer; };
	try {
		stat = fs.statSync(localPath,);
		if (!stat.isFile()) throw nativeInvalid(`${localPath} is not a regular file.`, datasetName,);
		if (stat.size === 0) {
			throw nativeInvalid(`${localPath} is empty; DSS has nothing to detect.`, datasetName,);
		}
		signature = readSignature(localPath, stat.size,);
	} catch (error) {
		if (error instanceof ClientValidationError) throw error;
		const code = error instanceof Error && "code" in error && typeof error.code === "string"
			? error.code
			: "read failed";
		throw nativeInvalid(`Cannot read file ${localPath}: ${code}.`, datasetName,);
	}
	const isParquet = path.extname(localPath,).toLowerCase() === ".parquet"
		|| (signature.head.toString("latin1",) === "PAR1"
			&& signature.tail.toString("latin1",) === "PAR1");
	if (isParquet) {
		throw nativeInvalid(
			"Parquet is not supported on non-HDFS datasets, and an UploadedFiles dataset is not HDFS.",
			datasetName,
			PARQUET_HINT,
		);
	}
	// ORC starts with "ORC" and its postscript ends with "ORC" before the final length byte.
	if (
		signature.head.subarray(0, 3,).toString("latin1",) === "ORC"
		&& signature.tail.subarray(0, 3,).toString("latin1",) === "ORC"
	) {
		throw nativeInvalid(
			"ORC files are not readable from an UploadedFiles dataset.",
			datasetName,
			"Convert the file to CSV, Parquet, or Avro and import that.",
		);
	}
	return {
		fileName: path.basename(localPath,),
		bytes: stat.size,
		formatType: overrides.formatType,
		formatParams: overrides.formatParams,
	};
}
