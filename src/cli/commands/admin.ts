import { DataikuError, } from "../../errors.js";
import {
	type AdminLogContent,
	PROMETHEUS_VERBOSITIES,
	type PrometheusVerbosity,
} from "../../resources/admin.js";
import { deepMerge, } from "../../utils/deep-merge.js";
import { isRecord, } from "../../utils/records.js";
import {
	credentialValues,
	isCredentialKey,
	redactAnySchemeUrlUserinfo,
	redactLogText,
	replaceSecrets,
	sanitizeErrorSecrets,
	sanitizeSecrets,
	SECRET_REDACTED,
} from "../../utils/secret-sanitize.js";
import { stableJson, } from "../../utils/stable-hash.js";
import { num, requiredJsonInput, splitCsvFlag, } from "../coerce.js";
import { executionMode, } from "../flags.js";
import { enqueueCliWarning, } from "../output.js";
import { resolveCredentials, } from "../runtime.js";
import { commandUsage, withUsage, } from "../syntax.js";
import type { CommandMeta, } from "../types.js";
import { requireArgs, UsageError, } from "../usage.js";

const RESOURCE = "admin";

const GENERAL_SETTINGS_ENDPOINT = "/public/api/admin/general-settings";
const VARIABLES_ENDPOINT = "/public/api/admin/variables/";
const LICENSE_ENDPOINT = "/public/api/admin/licensing/license";
const AUDIT_ENDPOINT = "/public/api/admin/audit/custom/";

const LICENSE_OMITTED = "<omitted; license content is sensitive>";

/** The offline request shape of an admin write; mirrors the fields `commandPlanShape` returns. */
export interface AdminPlanShape {
	endpoint?: string;
	exact?: boolean;
	identifiers?: Record<string, unknown>;
	method?: string;
	payload?: unknown;
	reason?: string;
	requests?: unknown;
}

/**
 * Keep the structure of an admin payload (general settings, variables, license
 * file, audit parameters) and replace every scalar value: none of them can be
 * told apart from a secret by key name alone.
 */
export function sanitizeAdminPayload<T,>(value: T,): T {
	if (Array.isArray(value,)) return value.map((item,) => sanitizeAdminPayload(item,),) as T;
	if (isRecord(value,)) {
		const out: Record<string, unknown> = {};
		for (const [key, item,] of Object.entries(value,)) out[key] = sanitizeAdminPayload(item,);
		return out as T;
	}
	return (value === null || value === undefined ? value : SECRET_REDACTED) as T;
}

/** Output of the settings/variables reads: values under credential-like keys and URL userinfo are redacted. */
export function sanitizeAdminRead<T,>(value: T,): T {
	return sanitizeSecrets(value, {
		sensitiveKeys: {},
		isSensitiveKey: isCredentialKey,
		anyUrlScheme: true,
	},);
}

/**
 * Diagnostic readouts (metrics, counters): a string under a credential-like key
 * (at any depth below it) and URL userinfo in any string are redacted; numbers,
 * booleans, ids, and every other string are kept as measurements.
 */
export function sanitizeDiagnosticJson<T,>(value: T,): T {
	const walk = (node: unknown, credential: boolean,): unknown => {
		if (typeof node === "string") {
			return credential && node.length > 0 ? SECRET_REDACTED : redactAnySchemeUrlUserinfo(node,);
		}
		if (Array.isArray(node,)) return node.map((item,) => walk(item, credential,),);
		if (isRecord(node,)) {
			const out: Record<string, unknown> = {};
			for (const [key, item,] of Object.entries(node,)) {
				out[key] = walk(item, credential || isCredentialKey(key,),);
			}
			return out;
		}
		return node;
	};
	return walk(value, false,) as T;
}

const PROMETHEUS_LABEL_PAIR = /([A-Za-z_][A-Za-z0-9_]*)="((?:[^"\\]|\\.)*)"/g;
const PROMETHEUS_SERIES = /^([^{\s#][^{\s]*)\{(.*)\}(\s+\S.*)$/;

/**
 * Prometheus text: values of credential-named labels and URL userinfo are
 * redacted; metric names, other labels, and samples pass through unchanged.
 */
export function sanitizePrometheusText(text: string,): string {
	return text.split("\n",).map((line,) => {
		const series = PROMETHEUS_SERIES.exec(line,);
		const cleaned = series
			? `${series[1]}{${
				series[2].replace(
					PROMETHEUS_LABEL_PAIR,
					(pair, key: string, value: string,) =>
						value.length > 0 && isCredentialKey(key,) ? `${key}="${SECRET_REDACTED}"` : pair,
				)
			}}${series[3]}`
			: line;
		return redactAnySchemeUrlUserinfo(cleaned,);
	},).join("\n",);
}

/** The API key this command runs with (flag, env, or saved), resolved like every command does. */
function ownApiKeys(flags: Record<string, string | boolean>,): string[] {
	try {
		const { apiKey, } = resolveCredentials(flags,);
		return apiKey ? [apiKey,] : [];
	} catch {
		return [];
	}
}

/** Replace the caller's own API key wherever DSS echoed it in a read (any string, any depth). */
function redactOwnKey<T,>(value: T, flags: Record<string, string | boolean>,): T {
	const secrets = ownApiKeys(flags,);
	if (typeof value === "string") return replaceSecrets(value, secrets,) as T;
	return sanitizeSecrets(value, { sensitiveKeys: {}, secrets, },);
}

/**
 * A platform log envelope: values under credential-like keys (any depth), the
 * caller's own API key, URL userinfo of any scheme, and credential assignments
 * in every line are redacted; sizes, dates, and ordinary lines are kept.
 */
function sanitizeLogEnvelope(log: AdminLogContent, secrets: string[],): AdminLogContent {
	const clean = sanitizeSecrets(log, {
		sensitiveKeys: {},
		isSensitiveKey: isCredentialKey,
		anyUrlScheme: true,
		secrets,
	},);
	const lines = clean.tail?.lines;
	if (!Array.isArray(lines,) || !clean.tail) return clean;
	return {
		...clean,
		tail: {
			...clean.tail,
			lines: lines.map((line,) => typeof line === "string" ? redactLogText(line,) : line,),
		},
	};
}

const LICENSE_RESPONSE_SUPPRESSED = "(response detail suppressed: it can echo the license)";

/**
 * A failed license install keeps DSS's status, request id, and retry metadata
 * (so permission and server-fault semantics survive) but drops the response
 * body: a rejected license can be echoed back in any form, which no value
 * scrubbing can cover reliably.
 */
function withoutResponseDetail(error: unknown,): unknown {
	if (!(error instanceof DataikuError)) return error;
	return new DataikuError(
		error.status,
		error.statusText,
		LICENSE_RESPONSE_SUPPRESSED,
		error.retry,
		error.requestId,
	);
}

/** The license file content; a JSON parse error never quotes it. */
function licenseInput(
	flags: Record<string, string | boolean>,
	usage: string,
): Record<string, unknown> {
	try {
		return payloadInput(flags, "the license file content", usage,);
	} catch (error) {
		if (error instanceof UsageError && error.message.startsWith("Invalid JSON",)) {
			throw new UsageError(
				"The license input is not valid JSON (parser detail suppressed: it can quote the license).",
				"validation_failed",
			);
		}
		throw error;
	}
}

function scrubbed(error: unknown, secrets: string[],): unknown {
	return sanitizeErrorSecrets(error, { sensitiveKeys: {}, secrets, },);
}

/**
 * Read commands print `[redacted]` for credentials. Writing that placeholder
 * back would overwrite the stored value with the literal marker.
 */
function rejectRedactedPlaceholder(value: unknown, source: string,): void {
	if (value === SECRET_REDACTED) {
		throw new UsageError(
			`${source} contains the ${SECRET_REDACTED} placeholder that read commands print instead of a credential.`,
			"validation_failed",
			"Omit unchanged fields (the command merges into the stored values) or supply the real value.",
		);
	}
	if (Array.isArray(value,)) {
		for (const item of value) rejectRedactedPlaceholder(item, source,);
	} else if (isRecord(value,)) {
		for (const item of Object.values(value,)) rejectRedactedPlaceholder(item, source,);
	}
}

/** Dot paths whose value differs between two objects; values stay out of the result. */
function changedPaths(before: unknown, after: unknown, prefix = "",): string[] {
	if (isRecord(before,) && isRecord(after,)) {
		return [...new Set([...Object.keys(before,), ...Object.keys(after,),],),].flatMap((key,) =>
			changedPaths(before[key], after[key], prefix ? `${prefix}.${key}` : key,),
		);
	}
	return stableJson(before,) === stableJson(after,) ? [] : [prefix,];
}

function nameArg(args: string[], what: string, usage: string,): string {
	requireArgs(args, 1, usage,);
	const value = args[0];
	if (value.trim().length === 0) {
		throw new UsageError(
			`${what} must be a non-empty string.\nUsage: ${usage}`,
			"validation_failed",
		);
	}
	if (value === "." || value === "..") {
		throw new UsageError(`${what} must not be "." or "..".\nUsage: ${usage}`, "validation_failed",);
	}
	return value;
}

function payloadInput(
	flags: Record<string, string | boolean>,
	what: string,
	usage: string,
): Record<string, unknown> {
	return requiredJsonInput(
		flags,
		`--data, --data-file, or --stdin is required (${what}). Usage: ${usage}`,
	);
}

function maxLinesFlag(flags: Record<string, string | boolean>,): number | undefined {
	const value = num(flags["max-lines"], "--max-lines",);
	if (value === undefined) return undefined;
	if (!Number.isInteger(value,) || value < 0) {
		throw new UsageError(
			"--max-lines must be a non-negative integer (0 = all).",
			"invalid_flag_value",
		);
	}
	return value === 0 ? undefined : value;
}

type LogFormat = "json" | "text";

function logFormat(flags: Record<string, string | boolean>,): LogFormat {
	const value = flags["format"];
	if (value === undefined) return "json";
	if (value === "json" || value === "text") return value;
	throw new UsageError("--format must be json or text.", "invalid_enum",);
}

function prometheusVerbosity(
	flags: Record<string, string | boolean>,
): PrometheusVerbosity | undefined {
	const value = flags["verbosity"];
	if (value === undefined) return undefined;
	const upper = typeof value === "string" ? value.toUpperCase() : "";
	if ((PROMETHEUS_VERBOSITIES as readonly string[]).includes(upper,)) {
		return upper as PrometheusVerbosity;
	}
	throw new UsageError(
		`--verbosity must be one of ${PROMETHEUS_VERBOSITIES.join(", ",).toLowerCase()}.`,
		"invalid_enum",
	);
}

function variableUnsetKeys(flags: Record<string, string | boolean>,): string[] {
	const raw = flags["unset"];
	if (raw === undefined) return [];
	const keys = splitCsvFlag(raw,);
	if (keys.length === 0) {
		throw new UsageError(
			"--unset requires one or more variable names (comma-separated).",
			"invalid_flag_value",
		);
	}
	return keys;
}

function variablesMode(flags: Record<string, string | boolean>,): "merge" | "replace" {
	const replace = flags["replace"] === true;
	if (replace && flags["unset"] !== undefined) {
		throw new UsageError(
			"--unset cannot be combined with --replace: --replace already drops every variable the body omits.",
			"conflicting_input_sources",
		);
	}
	return replace ? "replace" : "merge";
}

/** Next global variables and the names that were added, changed, or removed. */
function variablesDiff(
	current: Record<string, unknown>,
	patch: Record<string, unknown>,
	mode: "merge" | "replace",
	unset: string[],
): { next: Record<string, unknown>; added: string[]; changed: string[]; removed: string[]; } {
	const next: Record<string, unknown> = mode === "replace"
		? { ...patch, }
		: { ...current, ...patch, };
	for (const key of unset) delete next[key];
	const keys = Object.keys(next,);
	return {
		next,
		added: keys.filter((key,) => !Object.hasOwn(current, key,),),
		changed: keys.filter((key,) =>
			Object.hasOwn(current, key,) && stableJson(current[key],) !== stableJson(next[key],),
		),
		removed: Object.keys(current,).filter((key,) => !Object.hasOwn(next, key,),),
	};
}

/**
 * Offline request shape of an admin write, shared by `--plan`. Values never
 * appear: payloads keep their structure with every scalar redacted, and the
 * license file is not echoed at all.
 */
export function adminPlanShape(
	action: string,
	args: string[],
	flags: Record<string, string | boolean>,
): AdminPlanShape {
	const usage = commandUsage(RESOURCE, action,);
	switch (action) {
		case "save-general-settings": {
			const patch = payloadInput(flags, "settings to merge", usage,);
			if (Object.keys(patch,).length === 0) {
				throw new UsageError(`The settings patch is empty. Usage: ${usage}`, "validation_failed",);
			}
			rejectRedactedPlaceholder(patch, "The settings patch",);
			return {
				exact: false,
				reason:
					"A fresh GET supplies the current settings, the patch is merged into them, and the merged object is PUT back; no PUT is sent when nothing changes.",
				endpoint: GENERAL_SETTINGS_ENDPOINT,
				requests: [
					{ method: "GET", endpoint: GENERAL_SETTINGS_ENDPOINT, purpose: "read current settings", },
					{
						method: "PUT",
						endpoint: GENERAL_SETTINGS_ENDPOINT,
						payload: "<omitted; merged settings may include credentials>",
						redactedFields: ["payload",],
					},
				],
				payload: sanitizeAdminPayload(patch,),
			};
		}
		case "save-variables": {
			const patch = payloadInput(flags, "variables", usage,);
			rejectRedactedPlaceholder(patch, "The variables body",);
			const mode = variablesMode(flags,);
			const unset = variableUnsetKeys(flags,);
			if (mode === "merge" && Object.keys(patch,).length === 0 && unset.length === 0) {
				throw new UsageError(
					`Nothing to change: give variables in the body or names in --unset. Usage: ${usage}`,
					"validation_failed",
				);
			}
			if (mode === "replace") {
				return {
					exact: false,
					reason:
						"A fresh GET reports which variables the replacement drops; the PUT then overwrites every global variable with the body.",
					method: "PUT",
					endpoint: VARIABLES_ENDPOINT,
					payload: sanitizeAdminPayload(patch,),
				};
			}
			return {
				exact: false,
				reason:
					"A fresh GET supplies the current variables, the body is merged into them (minus --unset names), and the full object is PUT back; no PUT is sent when nothing changes.",
				method: "PUT",
				endpoint: VARIABLES_ENDPOINT,
				payload: sanitizeAdminPayload(patch,),
				...(unset.length > 0 ? { identifiers: { unset, }, } : {}),
			};
		}
		case "set-license": {
			licenseInput(flags, usage,);
			return {
				method: "POST",
				endpoint: LICENSE_ENDPOINT,
				payload: LICENSE_OMITTED,
			};
		}
		case "add-audit-event": {
			const type = nameArg(args, "customMsgType", usage,);
			const params = payloadInput(flags, "customMsgParams", usage,);
			return {
				method: "POST",
				endpoint: `${AUDIT_ENDPOINT}${encodeURIComponent(type,)}`,
				identifiers: { customMsgType: type, },
				payload: sanitizeAdminPayload(params,),
			};
		}
		default:
			return {
				exact: false,
				reason: `No offline request shape is defined for ${RESOURCE}.${action}.`,
			};
	}
}

export const adminCommands: Record<string, CommandMeta> = withUsage(RESOURCE, {
	"get-general-settings": {
		handler: async (c, _a, f,) =>
			redactOwnKey(sanitizeAdminRead(await c.admin.getGeneralSettings(),), f,),
		description:
			"Get the instance general settings (admin). Values under credential-like keys (password, secret, token, api key, ...) and URL userinfo are redacted in output.",
		examples: ["dss admin get-general-settings",],
	},
	"save-general-settings": {
		handler: async (c, _a, f,) => {
			const usage = commandUsage(RESOURCE, "save-general-settings",);
			const patch = payloadInput(f, "settings to merge", usage,);
			if (Object.keys(patch,).length === 0) {
				throw new UsageError(`The settings patch is empty. Usage: ${usage}`, "validation_failed",);
			}
			rejectRedactedPlaceholder(patch, "The settings patch",);
			const secrets = credentialValues(patch,);
			const current = await c.admin.getGeneralSettings();
			const next = deepMerge(current, patch,);
			const changed = changedPaths(current, next,);
			if (executionMode(f,).dryRun) {
				return {
					dryRun: true,
					action: "save-general-settings",
					resource: RESOURCE,
					method: "PUT",
					endpoint: GENERAL_SETTINGS_ENDPOINT,
					changed,
					note: "Values are never printed; apply merges the patch into the current settings.",
				};
			}
			if (changed.length === 0) return { unchanged: true, changed, };
			try {
				await c.admin.saveGeneralSettings(next,);
			} catch (error) {
				throw scrubbed(error, [...secrets, ...credentialValues(next,),],);
			}
			return { updated: "general-settings", changed, };
		},
		description:
			"Merge supplied fields into the instance general settings (GET-merge-PUT, admin); other settings are kept and no PUT is sent when nothing changes. Output and --dry-run list changed paths only, never values. Never paste a [redacted] placeholder back: omit unchanged credentials.",
		examples: [
			`dss admin save-general-settings --data '{"ldapSettings":{"enabled":false}}' --dry-run`,
		],
	},
	"list-logs": {
		handler: async (c, _a, f,) => redactOwnKey(await c.admin.listLogs(), f,),
		description:
			"List the DSS platform log files (name, totalSize, lastModified; admin). Job logs are not listed: use `dss job log`.",
		examples: ["dss admin list-logs",],
	},
	"get-log": {
		handler: async (c, a, f,) => {
			const usage = commandUsage(RESOURCE, "get-log",);
			const name = nameArg(a, "log name", usage,);
			const format = logFormat(f,);
			const maxLines = maxLinesFlag(f,);
			const log = sanitizeLogEnvelope(await c.admin.getLog(name,), ownApiKeys(f,),);
			const lines = Array.isArray(log.tail?.lines,) ? log.tail.lines : [];
			const shown = maxLines === undefined ? lines : lines.slice(-maxLines,);
			if (log.truncated === true || shown.length < lines.length) {
				enqueueCliWarning({
					code: "log_truncated",
					reason: shown.length < lines.length ? "max_lines" : "dss_tail_limit",
					linesShown: shown.length,
					totalSize: log.totalSize,
					hint:
						"DSS returns at most the last 1,000 lines of a platform log; earlier lines are only available on the DSS host.",
				},);
			}
			if (format === "text") {
				return {
					name: log.name ?? name,
					totalSize: log.totalSize,
					lastModified: log.lastModified,
					linesShown: shown.length,
					truncated: log.truncated === true || shown.length < lines.length,
					text: shown.join("\n",),
				};
			}
			return maxLines === undefined || !log.tail
				? log
				: { ...log, tail: { ...log.tail, lines: shown, }, linesShown: shown.length, };
		},
		description:
			"Get a DSS platform log tail (admin, last 1,000 lines max). --format json (default): DSS envelope; text: {name, linesShown, truncated, text}. --max-lines N keeps the last N. Credential pairs and URL userinfo are redacted.",
		examples: [
			"dss admin get-log backend.log --max-lines 50",
			"dss admin get-log backend.log --format text",
		],
		validate: (a, f,) => {
			nameArg(a, "log name", commandUsage(RESOURCE, "get-log",),);
			logFormat(f,);
			maxLinesFlag(f,);
		},
	},
	"add-audit-event": {
		handler: async (c, a, f,) => {
			const usage = commandUsage(RESOURCE, "add-audit-event",);
			const type = nameArg(a, "customMsgType", usage,);
			const params = payloadInput(f, "customMsgParams", usage,);
			if (executionMode(f,).dryRun) {
				return {
					dryRun: true,
					action: "add-audit-event",
					resource: RESOURCE,
					method: "POST",
					endpoint: `${AUDIT_ENDPOINT}${encodeURIComponent(type,)}`,
					customMsgType: type,
					payload: sanitizeAdminPayload(params,),
				};
			}
			try {
				await c.admin.logCustomAuditEvent(type, params,);
			} catch (error) {
				throw scrubbed(error, credentialValues(params,),);
			}
			return { logged: type, };
		},
		description:
			"Append an entry to the DSS audit trail (requires run-safe-code privilege). TYPE is the customMsgType; the JSON body becomes customMsgParams. Not idempotent: every call adds an entry. --dry-run and --plan redact payload values.",
		examples: [
			`dss admin add-audit-event release-approved --data '{"ticket":"OPS-1"}' --dry-run`,
		],
		validate: (a,) => {
			nameArg(a, "customMsgType", commandUsage(RESOURCE, "add-audit-event",),);
		},
	},
	"get-variables": {
		handler: async (c, _a, f,) =>
			redactOwnKey(sanitizeAdminRead(await c.admin.getGlobalVariables(),), f,),
		description:
			"Get the instance (global) variables (admin). Values under credential-like keys are redacted in output.",
		examples: ["dss admin get-variables",],
	},
	"save-variables": {
		handler: async (c, _a, f,) => {
			const usage = commandUsage(RESOURCE, "save-variables",);
			const patch = payloadInput(f, "variables", usage,);
			rejectRedactedPlaceholder(patch, "The variables body",);
			const mode = variablesMode(f,);
			const unset = variableUnsetKeys(f,);
			if (mode === "merge" && Object.keys(patch,).length === 0 && unset.length === 0) {
				throw new UsageError(
					`Nothing to change: give variables in the body or names in --unset. Usage: ${usage}`,
					"validation_failed",
				);
			}
			const secrets = credentialValues(patch,);
			const current = await c.admin.getGlobalVariables();
			const { next, added, changed, removed, } = variablesDiff(current, patch, mode, unset,);
			if (executionMode(f,).dryRun) {
				return {
					dryRun: true,
					action: "save-variables",
					resource: RESOURCE,
					method: "PUT",
					endpoint: VARIABLES_ENDPOINT,
					mode,
					added,
					changed,
					removed,
					note: "Names only; values are never printed.",
				};
			}
			if (added.length + changed.length + removed.length === 0) {
				return { unchanged: true, mode, added, changed, removed, };
			}
			try {
				await c.admin.saveGlobalVariables(next,);
			} catch (error) {
				throw scrubbed(error, [...secrets, ...credentialValues(next,),],);
			}
			return { updated: "variables", mode, added, changed, removed, };
		},
		description:
			"Save the instance (global) variables (admin). Default merges the body into the current variables (GET-merge-PUT; --unset a,b removes names); --replace overwrites every variable with the body, dropping those it omits (including redacted ones). Output lists variable names only. Never paste a [redacted] placeholder back.",
		examples: [
			`dss admin save-variables --data '{"env":"staging"}' --dry-run`,
			"dss admin save-variables --data '{}' --unset old_flag",
		],
		validate: (_a, f,) => {
			variablesMode(f,);
			variableUnsetKeys(f,);
		},
	},
	"get-license-status": {
		handler: async (c, _a, f,) =>
			redactOwnKey(sanitizeAdminRead(await c.admin.getLicenseStatus(),), f,),
		description:
			"Get the DSS license status (admin): kind, expiry, licensed profiles and limits, feature scope.",
		examples: ["dss admin get-license-status",],
	},
	"set-license": {
		handler: async (c, _a, f,) => {
			const usage = commandUsage(RESOURCE, "set-license",);
			const license = licenseInput(f, usage,);
			if (executionMode(f,).dryRun) {
				return {
					dryRun: true,
					action: "set-license",
					resource: RESOURCE,
					method: "POST",
					endpoint: LICENSE_ENDPOINT,
					payload: LICENSE_OMITTED,
				};
			}
			try {
				await c.admin.setLicense(license,);
			} catch (error) {
				throw withoutResponseDetail(error,);
			}
			return { updated: "license", };
		},
		description:
			"Install a DSS license (admin) from the content of the license file given as --data, --data-file, or --stdin. The license is never echoed in plans, dry runs, output, or errors. Replaces the current license: there is no public route to restore the previous one.",
		examples: ["dss admin set-license --data-file ./license.json --dry-run",],
	},
	"get-internal-metrics": {
		handler: async (c, _a, f,) =>
			redactOwnKey(sanitizeDiagnosticJson(await c.admin.getInternalMetrics(),), f,),
		description:
			"Get the DSS internal metrics as JSON (admin): counters, gauges, histograms, meters, timers. Credential-like strings and URL userinfo are redacted; numbers are kept.",
		examples: ["dss admin get-internal-metrics",],
	},
	"get-prometheus-metrics": {
		handler: async (c, _a, f,) =>
			redactOwnKey(
				sanitizePrometheusText(
					await c.admin.getPrometheusMetrics({
						name: f["name"] as string | undefined,
						verbosity: prometheusVerbosity(f,),
					},),
				),
				f,
			),
		description:
			"Get DSS metrics in Prometheus text format (admin), as a string. Credential-named label values and URL userinfo are redacted; names and samples kept. --name regex filters; --verbosity default|full|minimal.",
		examples: ["dss admin get-prometheus-metrics --verbosity minimal --name 'dku.*'",],
		validate: (_a, f,) => {
			prometheusVerbosity(f,);
			const name = f["name"];
			if (name !== undefined && (typeof name !== "string" || name.trim().length === 0)) {
				throw new UsageError("--name must be a non-empty regex.", "invalid_flag_value",);
			}
		},
	},
	"get-llm-cost-counters": {
		handler: async (c, _a, f,) =>
			redactOwnKey(sanitizeDiagnosticJson(await c.admin.getLlmCostLimitingCounters(),), f,),
		description:
			"Get the LLM cost-limiting counters (admin): per quota the accrued cost and allowed/blocked query counts. Credential-like strings and URL userinfo are redacted; numbers are kept.",
		examples: ["dss admin get-llm-cost-counters",],
	},
},);
