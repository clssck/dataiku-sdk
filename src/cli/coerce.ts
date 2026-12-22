import { readFileSync, } from "node:fs";
import { readFile, } from "node:fs/promises";
import type { JobBuildTargetType, JobLogFilter, } from "../resources/jobs.js";
import { credentialValues, } from "../utils/secret-sanitize.js";
import { registerCliOutputSecrets, } from "./output.js";
import { UsageError, } from "./usage.js";

function safeValuePreview(value: string,): string {
	return value.length <= 32 ? value : `${value.slice(0, 32,)}…`;
}

export function num(v: string | boolean | undefined, flagName?: string,): number | undefined {
	if (v === undefined || v === false) return undefined;
	if (typeof v !== "string") {
		throw new UsageError(
			`${flagName ?? "Numeric flag"} requires a value.`,
			"invalid_flag_value",
			undefined,
			flagName ? { flag: flagName, } : {},
		);
	}
	if (v.trim().length === 0) {
		throw new UsageError(
			`Invalid numeric value for ${flagName ?? "flag"}.`,
			"invalid_flag_value",
			undefined,
			flagName ? { flag: flagName, } : {},
		);
	}
	const n = Number(v,);
	if (!Number.isFinite(n,)) {
		throw new UsageError(
			`Invalid numeric value for ${flagName ?? "flag"}: ${safeValuePreview(v,)}.`,
			"invalid_flag_value",
			undefined,
			{
				...(flagName ? { flag: flagName, } : {}),
				value: safeValuePreview(v,),
			},
		);
	}
	return n;
}

export function numFlag(
	flags: Record<string, string | boolean>,
	flagNames: string[],
): number | undefined {
	const flagName = flagNames.find(
		(name,) => flags[name] !== undefined && flags[name] !== false,
	);
	if (flagName === undefined) return undefined;
	return num(flags[flagName], `--${flagName}`,);
}

export function jobBuildTargetType(v: string | boolean | undefined,): JobBuildTargetType {
	if (v === undefined) return "DATASET";
	if (typeof v !== "string") {
		throw new UsageError(
			"Invalid job target type. Use dataset or managed-folder.",
			"invalid_enum",
		);
	}
	const normalized = v.trim().toUpperCase().replace(/-/g, "_",);
	if (normalized === "DATASET" || normalized === "MANAGED_FOLDER") return normalized;
	throw new UsageError(
		"Invalid job target type. Use dataset or managed-folder.",
		"invalid_enum",
	);
}

export function jobBuildTargetTypeFromFlags(
	flags: Record<string, string | boolean>,
): JobBuildTargetType {
	return jobBuildTargetType(flags["target-type"] ?? flags["type"],);
}

export function maxLogLinesFromFlags(flags: Record<string, string | boolean>,): number | undefined {
	return numFlag(flags, ["max-log-lines", "max-lines",],);
}

export function jobLogFilterFromFlag(v: string | boolean | undefined,): JobLogFilter | undefined {
	if (v === undefined) return undefined;
	if (typeof v !== "string") {
		throw new UsageError(
			"Invalid --log-filter value. Use stdout, stderr, user, or errors.",
			"invalid_enum",
		);
	}
	const normalized = v.trim().toLowerCase();
	if (
		normalized === "stdout" || normalized === "stderr" || normalized === "user"
		|| normalized === "errors"
	) {
		return normalized;
	}
	throw new UsageError(
		"Invalid --log-filter value. Use stdout, stderr, user, or errors.",
		"invalid_enum",
	);
}

export { sha256Hex, stableHash, stableJson, } from "../utils/stable-hash.js";

export function normalizeLineEndings(value: string,): string {
	return value.replace(/\r\n/g, "\n",);
}

export function splitCsvFlag(v: string | boolean | undefined,): string[] {
	if (typeof v !== "string") return [];
	return v.split(",",).map((item,) => item.trim(),).filter((item,) => item.length > 0,);
}

export function recipeInputDatasetsFromFlags(
	flags: Record<string, string | boolean>,
): string[] | undefined {
	const inputs = splitCsvFlag(flags["input"],);
	return inputs.length > 0 ? inputs : undefined;
}

export function rewritePairsFromFlags(
	flags: Record<string, string | boolean>,
	flagName: string,
): Record<string, string> {
	const rewrites: Record<string, string> = {};
	for (const spec of splitCsvFlag(flags[flagName],)) {
		const idx = spec.indexOf("=",);
		if (idx <= 0 || idx === spec.length - 1) {
			throw new UsageError(`--${flagName} values must use FROM=TO.`, "invalid_enum",);
		}
		const from = spec.slice(0, idx,).trim();
		const to = spec.slice(idx + 1,).trim();
		if (!from || !to) throw new UsageError(`--${flagName} values must use FROM=TO.`, "invalid_enum",);
		rewrites[from] = to;
	}
	return rewrites;
}

export function requiredStringFlag(
	flags: Record<string, string | boolean>,
	name: string,
	usage: string,
): string {
	const value = flags[name];
	if (typeof value !== "string" || value.trim().length === 0) {
		throw new UsageError(`--${name} is required. Usage: ${usage}`, "missing_required_flag",);
	}
	return value.trim();
}

/**
 * A value flag given as an empty string (an unset shell variable) is a mistake,
 * not a request to blank the field: fail before any request or plan.
 */
export function rejectEmptyFlagValues(
	flags: Record<string, string | boolean>,
	names: readonly string[],
): void {
	for (const name of names) {
		const value = flags[name];
		if (typeof value === "string" && value.trim().length === 0) {
			throw new UsageError(
				`--${name} must not be empty; omit it to leave the value unchanged.`,
				"invalid_flag_value",
			);
		}
	}
}

/**
 * The bytes to write or compare must be named explicitly. Falling back to stdin
 * when no source flag is given would write an empty file wherever stdin is closed.
 */
export function requireContentSource(
	flags: Record<string, string | boolean>,
	usage: string,
): void {
	if (
		typeof flags["content"] !== "string" && typeof flags["file"] !== "string"
		&& flags["stdin"] !== true
	) {
		throw new UsageError(
			`One of --content, --file, or --stdin is required. Usage: ${usage}`,
			"missing_required_flag",
		);
	}
}

export function optionalStringField(
	record: Record<string, unknown>,
	keys: string[],
): string | undefined {
	for (const key of keys) {
		const value = record[key];
		if (typeof value === "string" && value.trim().length > 0) return value.trim();
	}
	return undefined;
}

export function requiredStringArray(value: unknown, source: string,): string[] {
	if (!Array.isArray(value,)) {
		throw new UsageError(`${source} must be an array of strings.`, "validation_failed",);
	}
	return value.map((item, index,) => {
		if (typeof item !== "string" || item.trim().length === 0) {
			throw new UsageError(`${source}[${index}] must be a non-empty string.`, "validation_failed",);
		}
		return item.trim();
	},);
}

export function finiteNumberField(
	record: Record<string, unknown>,
	key: string,
	source: string,
): number {
	const value = record[key];
	if (typeof value !== "number" || !Number.isFinite(value,)) {
		throw new UsageError(`${source}.${key} must be a finite number.`, "validation_failed",);
	}
	return value;
}

export function stripUtf8Bom(text: string,): string {
	return text.charCodeAt(0,) === 0xfeff ? text.slice(1,) : text;
}

export function parseJsonValue(text: string, source: string,): unknown {
	try {
		return JSON.parse(stripUtf8Bom(text,),) as unknown;
	} catch (error) {
		const message = error instanceof Error ? error.message : String(error,);
		throw new UsageError(`Invalid JSON in ${source}: ${message}`, "validation_failed",);
	}
}

export function expectJsonObject(value: unknown, source: string,): Record<string, unknown> {
	if (value && typeof value === "object" && !Array.isArray(value,)) {
		return value as Record<string, unknown>;
	}
	throw new UsageError(`Expected JSON object in ${source}.`, "validation_failed",);
}

export function parseJsonObject(text: string, source: string,): Record<string, unknown> {
	return expectJsonObject(parseJsonValue(text, source,), source,);
}

export function json(
	v: string | boolean | undefined,
	source = "JSON flag",
): Record<string, unknown> | undefined {
	if (v === undefined || v === false) return undefined;
	if (typeof v !== "string" || v.trim().length === 0) {
		throw new UsageError(`${source} requires a JSON value.`, "invalid_flag_value",);
	}
	return parseJsonObject(v, source,);
}

export function readStdinText(): string {
	return readFileSync(0, "utf-8",);
}

const JSON_SOURCE_FLAGS = ["stdin", "data-file", "data",] as const;
const TEXT_SOURCE_FLAGS = ["content", "file",] as const;

function selectSingleSource(
	flags: Record<string, string | boolean>,
	sourceFlags: readonly string[],
): string | undefined {
	const provided = sourceFlags.filter((name,) => {
		const value = flags[name];
		if (value === undefined || value === false) return false;
		return name === "stdin" ? parseBooleanOption(value, "--stdin",) === true : true;
	},);
	if (provided.length > 1) {
		throw new UsageError(
			`Conflicting input sources: ${
				provided.map((name,) => `--${name}`,).join(" or ",)
			}. Provide exactly one.`,
			"conflicting_input_sources",
			undefined,
			{ sources: provided, },
		);
	}
	return provided[0];
}

export function readInputText(path: string, flag: string,): string {
	return readInputBytes(path, flag,).toString("utf-8",);
}

function readInputBytes(path: string, flag: string,): Buffer {
	try {
		return readFileSync(path,);
	} catch (error) {
		const cause = (error as NodeJS.ErrnoException).code;
		throw new UsageError(
			`Could not read ${flag} file: ${path}`,
			"validation_failed",
			"Verify that the path names an existing, readable file.",
			{ flag, path, ...(cause ? { cause, } : {}), },
		);
	}
}

/**
 * Async UTF-8 read of a user-supplied path (BOM kept, like `readFileSync`).
 * Stays on node:fs: Bun 1.4.3 `Bun.file(path)` reads of a missing path ended the
 * process on Windows CI instead of rejecting with ENOENT.
 */
export async function readTextFile(path: string,): Promise<string> {
	return readFile(path, "utf-8",);
}

/**
 * Credential values seen in this process's JSON inputs. DSS error text can
 * echo the request payload, so error reports redact these.
 */
const jsonInputCredentials: string[] = [];

export function seenJsonInputCredentials(): readonly string[] {
	return jsonInputCredentials;
}

function parseJsonSource(text: string, source: string, kind: "object" | "any",): unknown {
	const value = kind === "object" ? parseJsonObject(text, source,) : parseJsonValue(text, source,);
	const credentials = credentialValues(value,);
	jsonInputCredentials.push(...credentials,);
	registerCliOutputSecrets(credentials,);
	return value;
}

/**
 * Resolves JSON from --stdin/--data-file/--data (exactly one) and, when
 * `inlineFlag` names a value flag, from that flag too; mixing sources conflicts.
 */
function resolveJsonSourceText(
	flags: Record<string, string | boolean>,
	kind: "object" | "any",
	inlineFlag?: string,
): unknown {
	const source = selectSingleSource(
		flags,
		inlineFlag === undefined ? JSON_SOURCE_FLAGS : [inlineFlag, ...JSON_SOURCE_FLAGS,],
	);
	if (source === undefined) return undefined;
	if (source === "stdin") return parseJsonSource(readStdinText(), "stdin", kind,);
	if (source === inlineFlag) {
		const inlineValue = flags[source];
		if (typeof inlineValue !== "string" || inlineValue.trim().length === 0) {
			throw new UsageError(`--${source} requires a JSON value.`, "invalid_flag_value",);
		}
		return parseJsonSource(inlineValue, `--${source}`, kind,);
	}
	if (source === "data-file") {
		const fileValue = flags["data-file"];
		if (typeof fileValue === "string") {
			return parseJsonSource(readInputText(fileValue, "--data-file",), fileValue, kind,);
		}
	}
	const dataValue = flags["data"];
	if (typeof dataValue === "string") return parseJsonSource(dataValue, "--data", kind,);
	throw new UsageError("JSON input source is present but has no value.", "invalid_flag_value",);
}

/**
 * A JSON object from the inline `--<name>` flag or, alternatively, from
 * --data/--data-file/--stdin; supplying more than one source is a conflict.
 */
export function jsonFlagOrInput(
	flags: Record<string, string | boolean>,
	name: string,
): Record<string, unknown> | undefined {
	return resolveJsonSourceText(flags, "object", name,) as Record<string, unknown> | undefined;
}

export function jsonInput(
	flags: Record<string, string | boolean>,
): Record<string, unknown> | undefined {
	return resolveJsonSourceText(flags, "object",) as Record<string, unknown> | undefined;
}

export function unknownJsonInput(flags: Record<string, string | boolean>,): unknown {
	return resolveJsonSourceText(flags, "any",);
}

export function schemaColumnsInput(flags: Record<string, string | boolean>, usage: string,): Array<{
	comment?: string;
	name: string;
	type: string;
}> {
	const input = unknownJsonInput(flags,);
	if (input === undefined) {
		throw new UsageError(`--data, --data-file, or --stdin is required. Usage: ${usage}`,);
	}
	const columns = Array.isArray(input,)
		? input
		: input && typeof input === "object" && Array.isArray((input as { columns?: unknown; }).columns,)
		? (input as { columns: unknown[]; }).columns
		: undefined;
	if (!columns) {
		throw new UsageError(
			"Schema input must be an array of columns or an object with a columns array.",
		);
	}
	return columns.map((column, index,) => {
		if (!column || typeof column !== "object" || Array.isArray(column,)) {
			throw new UsageError(`Schema column at index ${index} must be an object.`,);
		}
		const record = column as Record<string, unknown>;
		if (typeof record.name !== "string" || record.name.length === 0) {
			throw new UsageError(`Schema column at index ${index} is missing string field "name".`,);
		}
		if (typeof record.type !== "string" || record.type.length === 0) {
			throw new UsageError(`Schema column "${record.name}" is missing string field "type".`,);
		}
		return {
			...record,
			name: record.name,
			type: record.type,
			...(typeof record.comment === "string" ? { comment: record.comment, } : {}),
		};
	},);
}

export function textInput(flags: Record<string, string | boolean>,): string | undefined {
	const source = selectSingleSource(flags, TEXT_SOURCE_FLAGS,);
	if (source === undefined) return undefined;
	if (source === "file") {
		const fileValue = flags["file"];
		if (typeof fileValue === "string") return readInputText(fileValue, "--file",);
	}
	const contentValue = flags["content"];
	if (typeof contentValue === "string") return contentValue;
	throw new UsageError("Text input source is present but has no value.", "invalid_flag_value",);
}

/**
 * Static-file payload from `--content` (UTF-8 text) or `--file` (raw bytes),
 * base64-encoded exactly once: DSS base64-decodes the insight `payload` field.
 */
export function base64PayloadInput(flags: Record<string, string | boolean>,): string | undefined {
	const source = selectSingleSource(flags, TEXT_SOURCE_FLAGS,);
	if (source === undefined) return undefined;
	if (source === "file") {
		const fileValue = flags["file"];
		if (typeof fileValue === "string") {
			return readInputBytes(fileValue, "--file",).toString("base64",);
		}
	}
	const contentValue = flags["content"];
	if (typeof contentValue === "string") {
		return Buffer.from(contentValue, "utf-8",).toString("base64",);
	}
	throw new UsageError("Text input source is present but has no value.", "invalid_flag_value",);
}

export function requiredJsonInput(
	flags: Record<string, string | boolean>,
	message: string,
): Record<string, unknown> {
	const data = jsonInput(flags,);
	if (data === undefined) throw new UsageError(message,);
	return data;
}

export function parseBooleanOption(
	value: string | boolean | undefined,
	flagName: string,
): boolean | undefined {
	if (value === undefined) return undefined;
	if (typeof value === "boolean") return value;
	const normalized = value.trim().toLowerCase();
	if (["1", "true", "yes", "y", "on",].includes(normalized,)) return true;
	if (["0", "false", "no", "n", "off",].includes(normalized,)) return false;
	throw new UsageError(`${flagName} must be true or false.`, "invalid_enum",);
}

export function stringField(
	record: Record<string, unknown>,
	fields: string[],
): string | undefined {
	for (const field of fields) {
		const value = record[field];
		if (typeof value === "string" && value.length > 0) return value;
	}
	return undefined;
}

export function resultRecord(result: unknown,): Record<string, unknown> {
	return result !== null && typeof result === "object" && !Array.isArray(result,)
		? result as Record<string, unknown>
		: {};
}
