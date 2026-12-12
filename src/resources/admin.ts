import { ClientValidationError, unexpectedResponseError, } from "../errors.js";
import { isRecord, } from "../utils/records.js";
import { redactLogText, } from "../utils/secret-sanitize.js";
import { BaseResource, requireNonEmpty, requireObject, } from "./base.js";

/**
 * Routes of the DSS 15 "DSS administration", "Internal Metrics" and LLM
 * cost-limiting sections. Logs and global variables carry the trailing slash
 * the official Python client sends (`/admin/logs/`, `/admin/variables/`).
 */
const GENERAL_SETTINGS_PATH = "/public/api/admin/general-settings";
const LOGS_PATH = "/public/api/admin/logs/";
const AUDIT_CUSTOM_PATH = "/public/api/admin/audit/custom/";
const GLOBAL_VARIABLES_PATH = "/public/api/admin/variables/";
const LICENSE_STATUS_PATH = "/public/api/admin/licensing/status";
const LICENSE_PATH = "/public/api/admin/licensing/license";
const INTERNAL_METRICS_PATH = "/public/api/internal-metrics";
const PROMETHEUS_METRICS_PATH = "/public/api/metrics-prometheus";
const LLM_COST_LIMITING_COUNTERS_PATH = "/public/api/admin/llm-cost-limiting/counters";

/** Verbosity levels `GET /metrics-prometheus` accepts. */
export const PROMETHEUS_VERBOSITIES = ["DEFAULT", "FULL", "MINIMAL",] as const;
export type PrometheusVerbosity = (typeof PROMETHEUS_VERBOSITIES)[number];

export interface PrometheusMetricsOptions {
	/** Regex DSS applies to metric names. */
	name?: string;
	verbosity?: PrometheusVerbosity;
}

/** One DSS platform log file (`GET /admin/logs`). Job logs are not listed. */
export interface AdminLogFile extends Record<string, unknown> {
	name?: string;
	totalSize?: number;
	lastModified?: number;
}

/** Tail of a DSS platform log (`GET /admin/logs/{name}`), at most the last 1,000 lines. */
export interface AdminLogContent extends Record<string, unknown> {
	name?: string;
	totalSize?: number;
	lastModified?: number;
	tail?: {
		totalLines?: number;
		lines?: string[];
		status?: number[];
		maxLevel?: number;
		maxLevelFirstLine?: number;
		[key: string]: unknown;
	};
	linesShown?: number;
	tailSize?: number;
	truncated?: boolean;
}

export interface LlmCostLimitingCounter extends Record<string, unknown> {
	id?: string;
	name?: string;
	accruedCost?: number;
	allowedQueries?: number;
	blockedQueries?: number;
}

export interface LlmCostLimitingCounters extends Record<string, unknown> {
	counters: LlmCostLimitingCounter[];
}

function objectResponse(value: unknown, operation: string,): Record<string, unknown> {
	if (!isRecord(value,)) {
		throw unexpectedResponseError(`${operation}: DSS did not return a JSON object.`,);
	}
	return value;
}

/**
 * A single path segment. `.` and `..` are refused because URL normalization
 * would resolve them to a different admin route instead of a named item.
 */
function pathSegment(value: unknown, name: string,): string {
	const segment = requireNonEmpty(value, name,);
	if (segment === "." || segment === "..") {
		throw new ClientValidationError(`${name} must not be "." or "..".`, "validation_failed",);
	}
	return encodeURIComponent(segment,);
}

/**
 * Parse license file content. The error never quotes the input: a parser
 * message would echo part of the license.
 */
function licenseObject(license: unknown,): Record<string, unknown> {
	let value = license;
	if (typeof license === "string") {
		try {
			value = JSON.parse(license.charCodeAt(0,) === 0xfeff ? license.slice(1,) : license,);
		} catch {
			throw new ClientValidationError(
				"license must be the JSON content of a DSS license file (it did not parse as JSON).",
				"validation_failed",
			);
		}
	}
	if (!isRecord(value,)) {
		throw new ClientValidationError(
			"license must be a JSON object (the content of a DSS license file).",
			"validation_failed",
		);
	}
	return value;
}

/**
 * Instance administration (admin API key): general settings, platform logs,
 * custom audit entries, global variables, licensing, internal metrics, and
 * LLM cost-limiting counters. Responses are returned as DSS sends them, except
 * that credential-like `"key":"value"` pairs and URL userinfo in platform log
 * lines are redacted, as for job logs.
 */
export class AdminResource extends BaseResource {
	/** `GET /admin/general-settings`: the whole instance settings object. */
	async getGeneralSettings(): Promise<Record<string, unknown>> {
		return objectResponse(await this.client.get(GENERAL_SETTINGS_PATH,), "admin.getGeneralSettings",);
	}

	/**
	 * `PUT /admin/general-settings`. DSS replaces the whole settings object:
	 * pass an object obtained from {@link getGeneralSettings}, modified.
	 */
	async saveGeneralSettings(settings: Record<string, unknown>,): Promise<void> {
		await this.client.putVoid(GENERAL_SETTINGS_PATH, requireObject(settings, "settings",),);
	}

	/** `GET /admin/logs`: platform log files (not job logs). */
	async listLogs(): Promise<AdminLogFile[]> {
		const raw = await this.client.get(LOGS_PATH,);
		if (Array.isArray(raw,)) return raw as AdminLogFile[];
		if (isRecord(raw,) && Array.isArray(raw["logs"],)) return raw["logs"] as AdminLogFile[];
		throw unexpectedResponseError("admin.listLogs: DSS did not return a logs array.",);
	}

	/** `GET /admin/logs/{name}`: the tail (last 1,000 lines) of one platform log. */
	async getLog(name: string,): Promise<AdminLogContent> {
		const raw = objectResponse(
			await this.client.get(`${LOGS_PATH}${pathSegment(name, "log name",)}`,),
			"admin.getLog",
		) as AdminLogContent;
		const lines = raw.tail?.lines;
		if (!Array.isArray(lines,)) return raw;
		return {
			...raw,
			tail: {
				...raw.tail,
				lines: lines.map((line,) => typeof line === "string" ? redactLogText(line,) : line,),
			},
		};
	}

	/**
	 * `POST /admin/audit/custom/{customMsgType}`: append an audit-trail entry
	 * whose `customMsgParams` is `params`.
	 */
	async logCustomAuditEvent(
		customMsgType: string,
		params: Record<string, unknown> = {},
	): Promise<void> {
		await this.client.postText(
			`${AUDIT_CUSTOM_PATH}${pathSegment(customMsgType, "customMsgType",)}`,
			requireObject(params, "params",),
		);
	}

	/** `GET /admin/variables`: the instance (global) variables. */
	async getGlobalVariables(): Promise<Record<string, unknown>> {
		return objectResponse(await this.client.get(GLOBAL_VARIABLES_PATH,), "admin.getGlobalVariables",);
	}

	/** `PUT /admin/variables`: replaces every global variable with `variables`. */
	async saveGlobalVariables(variables: Record<string, unknown>,): Promise<void> {
		await this.client.putVoid(GLOBAL_VARIABLES_PATH, requireObject(variables, "variables",),);
	}

	/** `GET /admin/licensing/status`: license kind, expiry, limits, and feature scope. */
	async getLicenseStatus(): Promise<Record<string, unknown>> {
		return objectResponse(await this.client.get(LICENSE_STATUS_PATH,), "admin.getLicenseStatus",);
	}

	/**
	 * `POST /admin/licensing/license`: install a license. `license` is the
	 * license file content (JSON text) or its parsed object, sent as the body.
	 */
	async setLicense(license: string | Record<string, unknown>,): Promise<void> {
		await this.client.postText(LICENSE_PATH, licenseObject(license,),);
	}

	/** `GET /internal-metrics`: counters, gauges, histograms, meters, timers. */
	async getInternalMetrics(): Promise<Record<string, unknown>> {
		return objectResponse(await this.client.get(INTERNAL_METRICS_PATH,), "admin.getInternalMetrics",);
	}

	/** `GET /metrics-prometheus`: the internal metrics in Prometheus text format. */
	async getPrometheusMetrics(options: PrometheusMetricsOptions = {},): Promise<string> {
		const query = new URLSearchParams();
		if (options.name !== undefined) query.set("name", requireNonEmpty(options.name, "name",),);
		if (options.verbosity !== undefined) {
			if (!(PROMETHEUS_VERBOSITIES as readonly string[]).includes(options.verbosity,)) {
				throw new ClientValidationError(
					`verbosity must be one of ${PROMETHEUS_VERBOSITIES.join(", ",)}.`,
					"invalid_enum",
				);
			}
			query.set("verbosity", options.verbosity,);
		}
		const queryText = query.toString();
		const suffix = queryText === "" ? "" : `?${queryText}`;
		return this.client.getText(`${PROMETHEUS_METRICS_PATH}${suffix}`,);
	}

	/** `GET /admin/llm-cost-limiting/counters`: accrued cost and query counts per quota. */
	async getLlmCostLimitingCounters(): Promise<LlmCostLimitingCounters> {
		const raw = objectResponse(
			await this.client.get(LLM_COST_LIMITING_COUNTERS_PATH,),
			"admin.getLlmCostLimitingCounters",
		);
		if (!Array.isArray(raw["counters"],)) {
			throw unexpectedResponseError(
				"admin.getLlmCostLimitingCounters: DSS did not return a counters array.",
			);
		}
		return raw as LlmCostLimitingCounters;
	}
}
