import { redactAnySchemeUrlUserinfo, } from "./utils/secret-sanitize.js";

export type DataikuErrorCategory =
	| "not_found"
	| "forbidden"
	| "validation"
	| "transient"
	| "unexpected_response"
	| "unknown";

export type StableErrorCode =
	| "usage_error"
	| "unknown_flag"
	| "missing_required_arg"
	| "missing_required_flag"
	| "invalid_flag_value"
	| "conflicting_input_sources"
	| "invalid_enum"
	| "not_found"
	| "permission_denied"
	| "target_absence_unverifiable"
	| "validation_failed"
	| "transient"
	| "long_running_failure"
	| "command_result_failure"
	| "assertion_failed"
	| "ambiguous_outcome"
	| "unexpected_response"
	| "internal_error";

export function dataikuErrorCode(category: DataikuErrorCategory,): StableErrorCode {
	switch (category) {
		case "not_found":
			return "not_found";
		case "forbidden":
			return "permission_denied";
		case "validation":
			return "validation_failed";
		case "transient":
			return "transient";
		case "unexpected_response":
			return "unexpected_response";
		case "unknown":
			return "internal_error";
	}
}

export interface DataikuErrorTaxonomy {
	category: DataikuErrorCategory;
	retryable: boolean;
	retryHint: string;
}

export interface DataikuRetryMetadata {
	method: string;
	enabled: boolean;
	maxAttempts: number;
	attempts: number;
	retries: number;
	delaysMs: number[];
	timedOut: boolean;
}
export interface DataikuErrorTrustedMetadata {
	target?: string;
	elapsedMs?: number;
	/** Set by the transport when the retained response body is only a bounded prefix. */
	bodyTruncated?: boolean;
	/**
	 * Set by a resource that recognized DSS's answer as a definite failure of the
	 * whole operation: nothing took effect, so a non-idempotent mutation is not
	 * ambiguous.
	 */
	definiteFailure?: boolean;
}

const CANONICAL_STATUS_TEXT: Record<number, string> = {
	301: "Moved Permanently",
	302: "Found",
	303: "See Other",
	307: "Temporary Redirect",
	308: "Permanent Redirect",
	400: "Bad Request",
	401: "Unauthorized",
	403: "Forbidden",
	404: "Not Found",
	405: "Method Not Allowed",
	406: "Not Acceptable",
	408: "Request Timeout",
	409: "Conflict",
	410: "Gone",
	412: "Precondition Failed",
	413: "Payload Too Large",
	415: "Unsupported Media Type",
	416: "Range Not Satisfiable",
	418: "I'm a Teapot",
	422: "Unprocessable Entity",
	425: "Too Early",
	426: "Upgrade Required",
	429: "Too Many Requests",
	451: "Unavailable For Legal Reasons",
	500: "Internal Server Error",
	501: "Not Implemented",
	502: "Bad Gateway",
	503: "Service Unavailable",
	504: "Gateway Timeout",
};

export function canonicalStatusText(status: number,): string {
	return CANONICAL_STATUS_TEXT[status] ?? (status === 0 ? "Network Error" : "HTTP Error");
}

export class ClientValidationError extends Error {
	readonly code: StableErrorCode;
	readonly hint?: string;
	details?: Record<string, unknown>;

	constructor(
		message: string,
		code: StableErrorCode = "validation_failed",
		hint?: string,
		details?: Record<string, unknown>,
		options?: ErrorOptions,
	) {
		super(message, options,);
		this.name = "ClientValidationError";
		this.code = code;
		this.hint = hint;
		this.details = details;
	}
}

/**
 * Message prefix the client stamps on a 2xx body that is not JSON. The
 * classifier recognizes exactly this prefix, so the parse-failure path and the
 * taxonomy stay in sync as one contract.
 */
export const NON_JSON_RESPONSE_MARKER = "Expected JSON response body but got non-JSON content";

/** Body text for a 2xx response that should have been JSON; truncated to keep envelopes bounded. */
export function nonJsonResponseBody(text: string,): string {
	return `${NON_JSON_RESPONSE_MARKER}: ${text.length > 300 ? `${text.slice(0, 300,)}…` : text}`;
}

/** Prefix for a 2xx DSS response that lacks something the API documents (a body, an id, a job id). */
export const UNEXPECTED_RESPONSE_MARKER = "Unexpected DSS response";

/**
 * The one representation of a malformed 2xx DSS response: a DataikuError whose
 * body carries {@link UNEXPECTED_RESPONSE_MARKER}, classified `unexpected_response`.
 */
export function unexpectedResponseError(detail: string, status = 200,): DataikuError {
	return new DataikuError(
		status,
		"Unexpected Response",
		`${UNEXPECTED_RESPONSE_MARKER}: ${detail}`,
	);
}

/**
 * Prefix the client stamps on a 3xx answer to a non-GET request. The client
 * does not follow such redirects: the runtime would replay a POST as a GET (or
 * forward the body to another origin), so the mutation would never happen.
 */
export const REDIRECT_NOT_FOLLOWED_MARKER = "DSS URL redirects";
const REDIRECT_NOT_FOLLOWED_HINT =
	"The DSS URL answered with an HTTP redirect, so the request was not applied. Set DATAIKU_URL / --url to the final DSS URL (details.redirectOrigin names the redirect target when known), then retry.";

/**
 * The one representation of a refused redirect: classified `unexpected_response`,
 * non-retryable. `redirectOrigin` is scheme://host[:port] only, never a path,
 * query, or userinfo.
 */
export function redirectNotFollowedError(
	status: number,
	method: string,
	redirectOrigin: string | undefined,
	retry?: DataikuRetryMetadata,
	requestId?: string,
): DataikuError {
	const error = new DataikuError(
		status,
		canonicalStatusText(status,),
		`${REDIRECT_NOT_FOLLOWED_MARKER}${
			redirectOrigin ? ` to ${redirectOrigin}` : ""
		}; the ${method} request was not followed and was not applied.`,
		retry,
		requestId,
	);
	if (redirectOrigin) error.details = { redirectOrigin, };
	return error;
}

/** Hint for a DSS answer that definitively failed the request (e.g. the database rejected the SQL). */
const DEFINITE_FAILURE_HINT =
	"DSS reported that the request failed (for SQL: syntax error, missing object, or missing privileges of the connection's role). Fix the request or grants; do not retry unchanged.";
/** Prefix for a SQL query failure reported by DSS on a 2xx finish-streaming response. */
export const SQL_QUERY_FAILED_MARKER = "SQL query failed in DSS";
/** statusText of a DataikuError raised when a response exceeds a client-side byte budget. */
export const RESPONSE_TOO_LARGE_STATUS_TEXT = "Response Too Large";
const RESPONSE_TOO_LARGE_HINT =
	"The response exceeded a client-side size limit; retrying returns the same body. Narrow the request (fewer rows or columns, --preview, --output PATH) instead.";

const TLS_CERTIFICATE_HINT =
	"TLS certificate verification failed. Trust the DSS/corporate CA with --ca-cert PATH or NODE_EXTRA_CA_CERTS, or save it for every process and directory with `dss auth login --ca-cert PATH` (a project .env applies only when dss runs in that directory); use --insecure only for temporary troubleshooting.";
/** Generic permission hint; the CLI names the project when the request was project-scoped. */
export const FORBIDDEN_HINT =
	"Check API key validity and project permissions for the requested action.";
/** Generic 404 hint; the CLI names the resource and project when it knows them. */
export const NOT_FOUND_HINT =
	"Verify projectKey and object identifiers (dataset/recipe/scenario/folder IDs).";
const BUSINESS_APPS_API_UNAVAILABLE_HINT =
	"Business Apps API is not available on this DSS instance. Use classic app commands or check DSS version/feature availability.";
const MAX_ERROR_SUMMARY_LENGTH = 200;
/** Hint for an intermediary's 401/403 page; see {@link isIntermediaryAuthPage}. */
const INTERMEDIARY_PAGE_HINT =
	"An intermediary (corporate proxy, SSO gateway, or firewall) answered with an HTML page instead of the DSS API, so this is not an API-key or DSS-permission refusal. Ask the network team to exempt the DSS host from browser authentication and interception for API clients, or use a network path that reaches DSS directly; do not retry unchanged.";

function isHtmlResponseBody(body: string,): boolean {
	const lowerTrimmed = body.trimStart().slice(0, 500,).toLowerCase();
	return lowerTrimmed.startsWith("<",)
		|| lowerTrimmed.includes("<!doctype html",)
		|| lowerTrimmed.includes("<html",)
		|| lowerTrimmed.includes("<body",)
		|| lowerTrimmed.includes("<title",);
}

/**
 * DSS answers 401/403 with a JSON error document (NotAuthenticatedException,
 * UnauthorizedException). An HTML page under those statuses was served by an
 * intermediary that intercepted the request (corporate proxy, SSO gateway,
 * firewall), not by DSS: it says nothing about the API key or DSS permissions.
 */
function isIntermediaryAuthPage(status: number, body: string,): boolean {
	return (status === 401 || status === 403) && isHtmlResponseBody(body,);
}

function stripServerFilesystemPaths(text: string,): string {
	return text
		.replace(/\b[A-Za-z]:\\[^\s"'`<>),\]}]+/g, "[server path]",)
		.replace(
			/(^|[\s("'`[{])\/(?=[^\s"'`<>),\]}]*\/)(?!(?:public|dip|api|backend|auth|login|projects?|datasets?|recipes?|scenarios?|folders?)(?:\/|$))[^\s"'`<>),\]}]+/g,
			"$1[server path]",
		);
}

function decodeHtmlEntities(text: string,): string {
	return text
		.replace(/&nbsp;/gi, " ",)
		.replace(/&amp;/gi, "&",)
		.replace(/&lt;/gi, "<",)
		.replace(/&gt;/gi, ">",)
		.replace(/&quot;/gi, '"',)
		.replace(/&#39;/g, "'",)
		.replace(/&apos;/gi, "'",);
}

function firstHtmlTextLine(body: string,): string | undefined {
	const text = decodeHtmlEntities(
		body
			.replace(/<script\b[^>]*>[\s\S]*?<\/script>/gi, " ",)
			.replace(/<style\b[^>]*>[\s\S]*?<\/style>/gi, " ",)
			.replace(/<[^>]+>/g, "\n",),
	);
	for (const match of text.matchAll(/[^\n]+/g,)) {
		const line = match[0].trim();
		if (line.length > 0) return line;
	}
	return undefined;
}

function conciseErrorSummary(text: string,): string {
	const sanitized = redactAnySchemeUrlUserinfo(stripServerFilesystemPaths(text,),);
	return sanitized.length > MAX_ERROR_SUMMARY_LENGTH
		? `${sanitized.slice(0, MAX_ERROR_SUMMARY_LENGTH,)}…`
		: sanitized;
}

function summarizeHtmlErrorBody(body: string, source: string,): string {
	const textLine = firstHtmlTextLine(body,);
	if (!textLine) return `HTML error page from ${source}`;
	return `HTML error page from ${source}: ${conciseErrorSummary(textLine,)}`;
}

function summarizeErrorText(text: string,): string {
	if (isHtmlResponseBody(text,)) return summarizeHtmlErrorBody(text, "DSS",);
	return conciseErrorSummary(text,);
}

function isCertificateTrustFailure(lowerBody: string,): boolean {
	return lowerBody.includes("unable to verify the first certificate",)
		|| lowerBody.includes("unable to get local issuer certificate",)
		|| lowerBody.includes("unable to verify leaf signature",)
		|| lowerBody.includes("self-signed certificate",)
		|| lowerBody.includes("self signed certificate",)
		|| lowerBody.includes("depth_zero_self_signed_cert",)
		|| lowerBody.includes("certificate has expired",)
		|| lowerBody.includes("cert_has_expired",)
		|| lowerBody.includes("self_signed_cert_in_chain",)
		|| lowerBody.includes("unable_to_verify_leaf_signature",)
		|| lowerBody.includes("err_tls_cert_altname_invalid",)
		|| (lowerBody.includes("certificate",) && lowerBody.includes("verify",));
}

function hasDelimitedPath(body: string, path: string,): boolean {
	let index = body.indexOf(path,);
	while (index !== -1) {
		const after = body[index + path.length];
		if (
			after === undefined || after === "\n" || after === "\r" || after === " " || after === "\t"
			|| after === '"' || after === "'" || after === "`" || after === "}" || after === ")"
			|| after === "]"
		) return true;
		index = body.indexOf(path, index + path.length,);
	}
	return false;
}

function isBusinessAppsApiRootNotFound(lowerBody: string,): boolean {
	return hasDelimitedPath(lowerBody, "/public/api/business-apps/",)
		|| hasDelimitedPath(lowerBody, "/dip/publicapi/business-apps/",)
		|| hasDelimitedPath(lowerBody, "/publicapi/business-apps/",);
}

export function classifyDataikuError(status: number, body: string,): DataikuErrorTaxonomy {
	const lowerBody = body.toLowerCase();

	if (status === 0) {
		if (isCertificateTrustFailure(lowerBody,)) {
			return {
				category: "validation",
				retryable: false,
				retryHint: TLS_CERTIFICATE_HINT,
			};
		}
		// The same URL fails the same way on every attempt: nothing listens on
		// the port, the host name does not resolve, or the URL is malformed.
		if (
			/\b(?:connectionrefused|econnrefused|enotfound|err_invalid_url|bad port)\b/.test(lowerBody,)
		) {
			return {
				category: "validation",
				retryable: false,
				retryHint:
					"DSS is not reachable at this URL. Check --url / DATAIKU_URL (scheme, host, port) and that DSS is running; do not retry unchanged.",
			};
		}

		return {
			category: "transient",
			retryable: true,
			retryHint: "Network/transport failure. Retry with backoff and verify DSS URL reachability.",
		};
	}

	// A 2xx response carrying a non-JSON body is a response-contract violation,
	// not a transport fault: HTTP succeeded, but an intermediary (proxy, SSO or
	// login page, HTML gateway) answered in place of the DSS API. Only the client's
	// own parse-failure marker produces this prefix.
	if (
		status >= 200 && status < 300
		&& (lowerBody.startsWith(NON_JSON_RESPONSE_MARKER.toLowerCase(),)
			|| lowerBody.startsWith(UNEXPECTED_RESPONSE_MARKER.toLowerCase(),))
	) {
		return {
			category: "unexpected_response",
			retryable: false,
			retryHint:
				"DSS returned a non-JSON response to a JSON API request (typically a proxy, gateway, or login page). Verify the DSS URL and that no intermediary serves HTML; do not retry unchanged.",
		};
	}

	if (isIntermediaryAuthPage(status, body,)) {
		return { category: "unexpected_response", retryable: false, retryHint: INTERMEDIARY_PAGE_HINT, };
	}

	if (
		status >= 300 && status < 400
		&& lowerBody.startsWith(REDIRECT_NOT_FOLLOWED_MARKER.toLowerCase(),)
	) {
		return {
			category: "unexpected_response",
			retryable: false,
			retryHint: REDIRECT_NOT_FOLLOWED_HINT,
		};
	}

	// finish-streaming answers 2xx with the server-side failure text when the
	// query itself failed (bad SQL, missing column, permissions on the source).
	if (
		status >= 200 && status < 300 && lowerBody.startsWith(SQL_QUERY_FAILED_MARKER.toLowerCase(),)
	) {
		return {
			category: "validation",
			retryable: false,
			retryHint: "The SQL query failed in DSS. Fix the query or its inputs; do not retry unchanged.",
		};
	}

	const isSqlInputConnectionMismatch = (status === 400 || status >= 500)
		&& lowerBody.includes("s3 dataset",)
		&& lowerBody.includes("athena connection",);
	if (isSqlInputConnectionMismatch) {
		return {
			category: "validation",
			retryable: false,
			retryHint:
				"SQL recipes require SQL/Athena-backed input datasets. Use a SQL-compatible input, associate the S3 dataset with Athena, or create a Python recipe for file/S3 inputs.",
		};
	}

	const isLicenseDenied = status >= 400
		&& lowerBody.includes("license does not allow",);
	if (isLicenseDenied) {
		return {
			category: "forbidden",
			retryable: false,
			retryHint:
				"DSS license or enabled features do not allow this operation. Contact a DSS administrator; do not retry unchanged.",
		};
	}

	const isMissingDatasetRootPath = status === 500
		&& lowerBody.includes("root path of the dataset",)
		&& lowerBody.includes("does not exist",);
	if (isMissingDatasetRootPath) {
		return {
			category: "validation",
			retryable: false,
			retryHint:
				"Dataset files are missing on storage: the dataset was never built. Build it first (dss job build-and-wait DATASET --build-mode RECURSIVE_BUILD), then preview, download, or create the recipe that reads it.",
		};
	}

	// DSS declining to compute a recipe's output schema from its settings is
	// the same answer on every attempt (e.g. a pivot before its first build).
	const isSchemaComputationRefused = status >= 500
		&& (lowerBody.includes("recipeschemacomputer$dontwanttocompute",)
			|| lowerBody.includes("modality lists stored in output schema",));
	if (isSchemaComputationRefused) {
		return {
			category: "validation",
			retryable: false,
			retryHint:
				"DSS will not compute this output schema from the recipe settings; retrying cannot help. Pivot outputs get their columns from the data: build the recipe (dss recipe run NAME --wait), which writes the schema. Otherwise fix the recipe settings first.",
		};
	}

	const isReadDirectoryAsFile = status >= 500
		&& lowerBody.includes("cannot read directory as file",);
	if (isReadDirectoryAsFile) {
		return {
			category: "validation",
			retryable: false,
			retryHint:
				"The path refers to a directory, not a file. List its contents instead of reading it as a file; do not retry unchanged.",
		};
	}

	const apostropheNormalizedBody = lowerBody.replace(/\\u0027|\u2019/g, "'",);
	const isServerObjectMissingContraction = status >= 500
		&& apostropheNormalizedBody.includes("doesn't exist",);
	if (isServerObjectMissingContraction) {
		return {
			category: "not_found",
			retryable: false,
			retryHint: "Requested object was not found. Verify the identifier before retrying.",
		};
	}

	const hasServerMissingObjectToken = lowerBody.includes("package",)
		|| lowerBody.includes("directory",);
	const hasServerMissingObjectLanguage = lowerBody.includes("does not exist",)
		|| lowerBody.includes("not found",);
	const isServerFilesystemNotFoundLike = status >= 500
		&& (lowerBody.includes("not a file",)
			|| (hasServerMissingObjectToken && hasServerMissingObjectLanguage));
	const isServerNotFoundLike = status >= 500
		&& (lowerBody.includes("not found",) || lowerBody.includes("does not exist",))
		&& ["dataset", "recipe", "scenario", "project", "folder",].some((token,) =>
			lowerBody.includes(token,),
		);
	if (isServerFilesystemNotFoundLike || isServerNotFoundLike) {
		return {
			category: "not_found",
			retryable: false,
			retryHint:
				"Requested object was not found. Verify projectKey and object identifiers before retrying.",
		};
	}

	// A parse failure is definitive even when the JDBC driver reports HTTP 500.
	// Classify it before the transport decides whether to reissue the statement.
	if (
		status >= 400 && (lowerBody.includes("sqlsyntaxerrorexception",)
			|| lowerBody.includes("sql syntax error",)
			|| lowerBody.includes("sql compilation error",)
			|| (lowerBody.includes("sqlite_error",) && lowerBody.includes("syntax error",)))
	) {
		return {
			category: "validation",
			retryable: false,
			retryHint: "The SQL engine rejected the statement. Check its syntax before retrying.",
		};
	}

	const isSqlEngineValidation = status >= 400
		&& (lowerBody.includes("column_not_found",)
			|| lowerBody.includes("table_not_found",)
			|| lowerBody.includes("no_such_table",)
			|| lowerBody.includes("no such column",)
			|| lowerBody.includes("no such table",)
			|| lowerBody.includes("column does not exist",));
	if (isSqlEngineValidation) {
		return {
			category: "validation",
			retryable: false,
			retryHint:
				"Athena/SQL engine rejected the query: check column names, table names, and schema with dss dataset schema or dss connection tables. Do not retry unchanged SQL.",
		};
	}

	const isServerValidationLike = status >= 500
		&& (lowerBody.includes("invalid",)
			|| lowerBody.includes("validation",)
			|| lowerBody.includes("bad request",)
			|| lowerBody.includes("illegal argument",));
	if (isServerValidationLike) {
		return {
			category: "validation",
			retryable: false,
			retryHint: "Request appears invalid for this endpoint. Fix parameters/payload before retrying.",
		};
	}

	const isServerPermissionLike = status >= 500
		&& (lowerBody.includes("not allowed to access",)
			|| lowerBody.includes("access denied",)
			|| (lowerBody.includes("permission",)
				&& (lowerBody.includes("cannot use",) || lowerBody.includes("not allowed",))));
	if (isServerPermissionLike) {
		return { category: "forbidden", retryable: false, retryHint: FORBIDDEN_HINT, };
	}

	if (status === 404) {
		if (isBusinessAppsApiRootNotFound(lowerBody,)) {
			return {
				category: "not_found",
				retryable: false,
				retryHint: BUSINESS_APPS_API_UNAVAILABLE_HINT,
			};
		}

		const isHtmlGatewayResponse = isHtmlResponseBody(body,);
		return {
			category: "not_found",
			retryable: false,
			retryHint: isHtmlGatewayResponse
				? "Resource was not found (gateway returned HTML). Verify DSS URL, projectKey, and object identifiers."
				: NOT_FOUND_HINT,
		};
	}

	if (status === 401 || status === 403) {
		return { category: "forbidden", retryable: false, retryHint: FORBIDDEN_HINT, };
	}

	if (status === 400 || status === 409 || status === 422) {
		return {
			category: "validation",
			retryable: false,
			retryHint: "Fix request parameters/payload and try again (same request will likely fail).",
		};
	}

	if (status === 408 || status === 425 || status === 429 || (status >= 500 && status <= 599)) {
		return {
			category: "transient",
			retryable: true,
			retryHint:
				"Retry with exponential backoff. If it persists, check DSS availability and upstream proxies.",
		};
	}

	// Any remaining HTTP error status is an API-contract mismatch: the endpoint,
	// resource, or DSS feature/version does not support this request. It is
	// non-retryable — retrying unchanged cannot succeed.
	if (status >= 400) {
		return {
			category: "unexpected_response",
			retryable: false,
			retryHint:
				"The DSS API rejected the request with an unrecognized HTTP status. Verify the endpoint, resource, and DSS feature/version availability; do not retry unchanged.",
		};
	}

	return {
		category: "unknown",
		retryable: false,
		retryHint: "Inspect the response details and DSS logs to determine whether retry is appropriate.",
	};
}

export class DataikuError extends Error {
	public category: DataikuErrorCategory;
	public retryable: boolean;
	public retryHint: string;
	public retry?: DataikuRetryMetadata;
	public requestId?: string;
	public readonly trustedTarget?: string;
	public readonly trustedElapsedMs?: number;
	public readonly bodyTruncated?: boolean;
	/** DSS definitively failed the whole operation; see `DataikuErrorTrustedMetadata.definiteFailure`. */
	public readonly definiteFailure?: boolean;
	/** Client-side outcome context (e.g. rollback of partial mutations), surfaced in CLI `details`. */
	public details?: Record<string, unknown>;

	constructor(
		public status: number,
		public statusText: string,
		public body: string,
		retry?: DataikuRetryMetadata,
		requestId?: string,
		trustedMetadata?: DataikuErrorTrustedMetadata,
	) {
		const details = DataikuError.buildDetails(status, body,);
		super(details.message,);
		this.name = "DataikuError";
		const definite = trustedMetadata?.definiteFailure === true;
		// A client-side byte budget tripped: the same request returns the same
		// oversized body, so retrying cannot help (it is not a transport fault).
		const overBudget = statusText === RESPONSE_TOO_LARGE_STATUS_TEXT;
		// A definite DSS refusal is not a transport/server fault: replaying it
		// unchanged cannot succeed. Keep a more specific forbidden/not_found class.
		const reclassify = overBudget || definite
				&& (details.category === "transient" || details.category === "unknown"
					|| details.category === "unexpected_response");
		this.category = reclassify ? "validation" : details.category;
		this.retryable = reclassify ? false : details.retryable;
		this.retryHint = overBudget
			? RESPONSE_TOO_LARGE_HINT
			: reclassify
			? DEFINITE_FAILURE_HINT
			: details.retryHint;
		this.retry = retry;
		this.requestId = requestId;
		this.trustedTarget = trustedMetadata?.target;
		this.trustedElapsedMs = trustedMetadata?.elapsedMs;
		this.bodyTruncated = trustedMetadata?.bodyTruncated === true ? true : undefined;
		this.definiteFailure = definite ? true : undefined;
	}
	/** Status line only: never echoes response body text. */
	public get safeMessage(): string {
		return `${this.status} ${canonicalStatusText(this.status,)}`;
	}

	/** The DSS message part of `message` (HTML summarized, server paths stripped, bounded). */
	public get summary(): string {
		return this.message.slice(this.safeMessage.length + 2,);
	}

	private static extractSummary(status: number, body: string,): string {
		if (isIntermediaryAuthPage(status, body,)) {
			return summarizeHtmlErrorBody(body, "an intermediary, not DSS",);
		}
		try {
			const parsed = JSON.parse(body,);
			if (parsed.message) return summarizeErrorText(String(parsed.message,),);
		} catch {
			// not JSON — use raw body
		}
		if (!body) return "(empty response body)";
		return summarizeErrorText(body,);
	}

	/**
	 * One line: status plus the DSS message. Category, retryability, hint, and
	 * retry metadata are structured fields on the error, not message prose.
	 */
	private static buildDetails(
		status: number,
		body: string,
	): { message: string; } & DataikuErrorTaxonomy {
		return {
			...classifyDataikuError(status, body,),
			message: `${status} ${canonicalStatusText(status,)}: ${
				DataikuError.extractSummary(status, body,).replace(/\s+/g, " ",).trim()
			}`,
		};
	}
}

/**
 * The Java exception class DSS named in a JSON error body (`errorType`). Its
 * presence proves DSS itself handled the request, unlike a proxy or transport
 * failure.
 */
export function dssErrorType(error: DataikuError,): string | undefined {
	let parsed: unknown;
	try {
		parsed = JSON.parse(error.body,);
	} catch {
		return undefined;
	}
	if (!parsed || typeof parsed !== "object" || Array.isArray(parsed,)) return undefined;
	const type = (parsed as Record<string, unknown>).errorType;
	return typeof type === "string" && type.trim() !== "" ? type : undefined;
}

/**
 * The same DSS answer reclassified as a definite failure of the whole
 * operation (not retryable, never an ambiguous mutation), with a hint naming
 * the recovery.
 */
export function definiteDssFailure(error: DataikuError, retryHint: string,): DataikuError {
	const failure = new DataikuError(
		error.status,
		error.statusText,
		error.body,
		error.retry,
		error.requestId,
		{
			target: error.trustedTarget,
			elapsedMs: error.trustedElapsedMs,
			bodyTruncated: error.bodyTruncated,
			definiteFailure: true,
		},
	);
	failure.retryHint = retryHint;
	if (error.details) failure.details = error.details;
	return failure;
}
