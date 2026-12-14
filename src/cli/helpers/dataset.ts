import { assertSqlDatasetSource, } from "../../resources/dataset-create.js";
import {
	defaultsToNativeImport,
	hasNativeImportOptions,
	type NativeImportOptions,
} from "../../resources/dataset-native-import.js";
import type { DatasetDetails, } from "../../schemas.js";
import { json, readInputText, stripUtf8Bom, } from "../coerce.js";
import { UsageError, } from "../usage.js";

/**
 * How `dataset import-file` reads the file. `--format` selects the canonical
 * import (local decoders); `--native` or any native option (`--format-type`,
 * `--format-params`, `--sheet`, `--root-path`) selects the native import;
 * without either, a file whose extension is not a canonical one (.csv, .tsv,
 * .tab, .json, .jsonl, .ndjson, .xlsx, .parquet) is imported natively.
 * Returns the native options, or `undefined` for the canonical import.
 */
export function nativeImportFromFlags(
	flags: Record<string, string | boolean>,
	localPath: string,
): NativeImportOptions | undefined {
	const text = (flag: string,): string | undefined => {
		const value = flags[flag];
		if (value === undefined) return undefined;
		if (typeof value !== "string") {
			throw new UsageError(`--${flag} requires a value.`, "missing_required_flag",);
		}
		return value;
	};
	const formatType = text("format-type",);
	const formatParams = json(flags["format-params"], "--format-params",);
	const sheet = text("sheet",);
	const rootPath = text("root-path",);
	const options: NativeImportOptions = {
		...(formatType !== undefined ? { formatType, } : {}),
		...(formatParams !== undefined ? { formatParams, } : {}),
		...(sheet !== undefined ? { sheet, } : {}),
		...(rootPath !== undefined ? { rootPath, } : {}),
	};
	const requested = flags["native"] === true || hasNativeImportOptions(options,);
	if (flags["format"] !== undefined) {
		if (requested) {
			throw new UsageError(
				"--format selects the canonical import (local decoders); it cannot be combined with --native, --format-type, --format-params, --sheet, or --root-path.",
				"validation_failed",
			);
		}
		return undefined;
	}
	if (!requested && !defaultsToNativeImport(localPath,)) return undefined;
	if (flags["schema-file"] !== undefined) {
		throw new UsageError(
			"--schema-file applies to the canonical import; a native import stores the schema DSS detects.",
			"validation_failed",
			"Pass --format (csv, tsv, csv-semicolon, json, jsonl, parquet) to type columns locally, or import natively and change types afterwards with dss dataset refresh-schema.",
		);
	}
	return options;
}

export interface DatasetSqlSourceFlags {
	table?: string;
	dbSchema?: string;
	catalog?: string;
	query?: string;
}

/**
 * The SQL source of `dataset create` (`--table [--schema S] [--catalog C]` or
 * `--query SQL`/`--query-file PATH`), validated against the dataset type.
 * Empty when no SQL flag is given.
 */
export function datasetSqlSourceFromFlags(
	flags: Record<string, string | boolean>,
	dsType: string,
): DatasetSqlSourceFlags {
	const text = (flag: string,): string | undefined => {
		const value = flags[flag];
		if (value === undefined) return undefined;
		if (typeof value !== "string") {
			throw new UsageError(`--${flag} requires a value.`, "missing_required_flag",);
		}
		return value;
	};
	if (flags["query"] !== undefined && flags["query-file"] !== undefined) {
		throw new UsageError(
			"Conflicting input sources: --query, --query-file. Provide exactly one.",
			"conflicting_input_sources",
			undefined,
			{ sources: ["query", "query-file",], },
		);
	}
	const queryFile = text("query-file",);
	const inline = text("query",);
	const source: DatasetSqlSourceFlags = {
		...(text("table",) !== undefined ? { table: text("table",)!, } : {}),
		...(text("schema",) !== undefined ? { dbSchema: text("schema",)!, } : {}),
		...(text("catalog",) !== undefined ? { catalog: text("catalog",)!, } : {}),
		...(queryFile !== undefined
			? { query: stripUtf8Bom(readInputText(queryFile, "--query-file",),), }
			: inline !== undefined
			? { query: inline, }
			: {}),
	};
	assertSqlDatasetSource(dsType, source,);
	return source;
}

export function datasetSourceSummary(details: DatasetDetails,): Record<string, unknown> {
	const params = details.params ?? {};
	return {
		resource: "dataset",
		name: details.name,
		projectKey: details.projectKey,
		type: details.type,
		managed: details.managed,
		connection: params.connection ?? params.uploadConnection,
		catalog: params.catalog,
		schema: params.schema,
		table: params.table,
		path: params.path,
		folderSmartId: params.folderSmartId,
		formatType: details.formatType,
	};
}
