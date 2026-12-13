import {
	ClientValidationError,
	DataikuError,
	nonJsonResponseBody,
	RESPONSE_TOO_LARGE_STATUS_TEXT,
	SQL_QUERY_FAILED_MARKER,
	unexpectedResponseError,
} from "../errors.js";
import type { SqlQueryResponse, SqlQueryResult, } from "../schemas.js";
import { asRecord, } from "../utils/records.js";
import { BaseResource, } from "./base.js";

const UNSUPPORTED_SQL_DATASET_CONNECTION_DETAIL = "neither of sql nor hdfs type";
/**
 * Cap on the finish-streaming status text behind the client's response body
 * limit: the payload is a short status message, so any larger body is a
 * misbehaving endpoint and must not be buffered further.
 */
const MAX_SQL_FINISH_TEXT_BYTES = 1024 * 1024;

// Cleanup after losing the result stream must not spend another full query timeout.
const SQL_CLEANUP_TIMEOUT_MS = 5_000;

type SqlQueryOptions = {
	query: string;
	connection?: string;
	datasetFullName?: string;
	database?: string;
	preQueries?: string[];
	postQueries?: string[];
	type?: string;
	projectKey?: string;
	/**
	 * Opt in to transient retries while starting the query. The SQL may execute
	 * more than once when DSS accepts a request but loses its response.
	 */
	retryMaxAttempts?: number;
};

function isUnsupportedSqlDatasetConnectionError(error: unknown,): error is DataikuError {
	return error instanceof DataikuError
		&& (error.status === 400 || error.status === 500)
		&& error.body.toLowerCase().includes(UNSUPPORTED_SQL_DATASET_CONNECTION_DETAIL,)
		&& isDefiniteSqlRejection(error, UNSUPPORTED_SQL_DATASET_CONNECTION_DETAIL,);
}

function buildUnsupportedSqlDatasetConnectionMessage(datasetFullName?: string,): string {
	const subject = datasetFullName
		? `Dataset "${datasetFullName}" uses a connection that DSS does not support for direct SQL queries.`
		: "This query uses a connection that DSS does not support for direct SQL queries.";
	return `${subject} Use --connection with a SQL-compatible connection instead.`;
}

function asString(value: unknown,): string | undefined {
	if (typeof value !== "string") return undefined;
	const trimmed = value.trim();
	return trimmed.length > 0 ? trimmed : undefined;
}

const SQL_REJECTION_CODE =
	/\b(?:SQLITE_ERROR|SYNTAX_ERROR|(?:COLUMN|TABLE|SCHEMA|CATALOG|FUNCTION|TYPE)_NOT_FOUND|TYPE_MISMATCH|ACCESS_DENIED|PERMISSION_DENIED)\b/;
const SQL_REJECTION_TEXT =
	/\b(?:sql (?:syntax|compilation) error|syntax error (?:at or near|near)|no such (?:column|table|function)|(?:column|table|relation|function) (?:"[^"\r\n]+"|'[^'\r\n]+'|[\w.]+)(?:\([^)\r\n]*\))? does not exist|permission denied for (?:schema|table|relation|function))\b/i;
const SQL_REJECTION_TYPE =
	/\bSQL(?:SyntaxError|IntegrityConstraintViolation|Data|InvalidAuthorizationSpec)Exception\b/;

function isSqlRejectionDetail(detail: string,): boolean {
	return detail.toLowerCase().includes(UNSUPPORTED_SQL_DATASET_CONNECTION_DETAIL,)
		|| SQL_REJECTION_CODE.test(detail,)
		|| SQL_REJECTION_TEXT.test(detail,)
		|| SQL_REJECTION_TYPE.test(detail,);
}

function firstSqlRejectionDetail(
	record: Record<string, unknown>,
	fields: string[],
): string | undefined {
	for (const field of fields) {
		const detail = asString(record[field],);
		if (detail && isSqlRejectionDetail(detail,)) return detail;
	}
	return undefined;
}

function sqlErrorDetailFromBody(body: string,): string | undefined {
	const trimmed = body.trim();
	if (!trimmed) return undefined;
	try {
		const parsed = JSON.parse(trimmed,) as unknown;
		if (parsed && typeof parsed === "object" && !Array.isArray(parsed,)) {
			const record = parsed as Record<string, unknown>;
			const nested = asRecord(record.details,) ?? asRecord(record.error,);
			return (nested
				? firstSqlRejectionDetail(nested, ["message", "errorMessage", "error", "reason", "cause",],)
				: undefined)
				?? firstSqlRejectionDetail(record, [
					"message",
					"detailedMessage",
					"errorMessage",
					"error",
					"reason",
					"cause",
				],);
		}
	} catch {
		// Check plain-text DSS/driver responses below.
	}

	return isSqlRejectionDetail(trimmed,) ? trimmed.slice(0, 500,) : undefined;
}

/**
 * JDBC/driver failures that mean the connection to the database broke or timed
 * out mid-statement: a DML statement may already have committed, so these stay
 * an unknown outcome even though they are SQL/JDBC-flavored.
 */
const SQL_CONNECTION_LOSS_TYPE = /transient|recoverable|timeout/i;
const SQL_CONNECTION_LOSS_TEXT =
	/i\/o error|communications? (?:link|error|failure)|connection (?:reset|closed|refused|lost|abort)|broken pipe|timed out|(?:SQL(?:Transient\w*|Recoverable|Timeout)|Socket(?:Timeout)?)Exception/i;
// Match a driver failure, not a bare identifier like "network" or "socket" in the SQL.
const SQL_NETWORK_FAILURE =
	/\b(?:socket|network) (?:error|failure|timeout|reset|closed|unreachable|is unreachable)|network adapter could not establish|no more data to read from socket/i;

/**
 * Whether DSS answered with a definite refusal of the statement, as opposed to
 * an unknown outcome (transport reset, timeout, bare gateway error). DSS runs the
 * statement before answering the start POST. Require evidence of rejection
 * (a driver diagnostic or a DSS permission/not-found answer), not just SQL
 * vocabulary. HTTP throttling/gateway failures and database connection loss
 * don't confirm whether the statement ran.
 */
function isDefiniteSqlRejection(error: DataikuError, sqlDetail: string | undefined,): boolean {
	if (error.status < 400) return false;
	if (
		error.status === 408 || error.status === 425 || error.status === 429
		|| (error.status >= 502 && error.status <= 504)
	) return false;
	let errorType: unknown;
	try {
		errorType = asRecord(JSON.parse(error.body,) as unknown,)?.errorType;
	} catch {
		errorType = undefined;
	}
	if (typeof errorType === "string" && SQL_CONNECTION_LOSS_TYPE.test(errorType,)) return false;
	if (SQL_CONNECTION_LOSS_TEXT.test(error.body,) || SQL_NETWORK_FAILURE.test(error.body,)) {
		return false;
	}
	if (sqlDetail) return true;
	if (error.category === "forbidden" || error.category === "not_found") return true;
	return typeof errorType === "string" && SQL_REJECTION_TYPE.test(errorType,);
}

function withSqlErrorContext(error: unknown,): never {
	// Client-side stream errors and the 2xx finish status already carry their
	// own classification and message. Only enrich HTTP rejections.
	if (error instanceof DataikuError && error.status >= 400) {
		const detail = sqlErrorDetailFromBody(error.body,);
		if (isDefiniteSqlRejection(error, detail,)) {
			let body = error.body;
			if (detail) {
				try {
					const parsed = JSON.parse(error.body,) as unknown;
					if (parsed && typeof parsed === "object" && !Array.isArray(parsed,)) {
						body = JSON.stringify({
							...(parsed as Record<string, unknown>),
							message: `SQL query failed: ${detail}`,
							sqlError: detail,
						},);
					} else {
						body = `SQL query failed: ${error.body}`;
					}
				} catch {
					body = `SQL query failed: ${error.body}`;
				}
			}
			throw new DataikuError(
				error.status,
				error.statusText,
				body,
				error.retry,
				error.requestId,
				{
					target: error.trustedTarget,
					elapsedMs: error.trustedElapsedMs,
					bodyTruncated: error.bodyTruncated,
					definiteFailure: true,
				},
			);
		}
	}
	throw error;
}

function splitDatasetIdentifier(
	datasetFullName: string,
	fallbackProjectKey?: string,
): { datasetName: string; projectKey?: string; } {
	const trimmed = datasetFullName.trim();
	const dotIndex = trimmed.indexOf(".",);
	if (dotIndex <= 0) {
		return { datasetName: trimmed, projectKey: fallbackProjectKey, };
	}
	return {
		projectKey: trimmed.slice(0, dotIndex,),
		datasetName: trimmed.slice(dotIndex + 1,),
	};
}

export class SqlResource extends BaseResource {
	private resolveOptionalProjectKey(projectKey?: string,): string | undefined {
		try {
			return this.resolveProjectKey(projectKey,);
		} catch {
			return undefined;
		}
	}

	/**
	 * Start a SQL query and return the queryId + schema.
	 * Specify either `connection` (run against a DB connection)
	 * or `datasetFullName` (run against a dataset's connection).
	 */
	async startQuery(opts: SqlQueryOptions,): Promise<SqlQueryResult> {
		const { retryMaxAttempts, ...queryOpts } = opts;
		const result = await this.client.post<SqlQueryResult>(
			"/public/api/sql/queries/",
			{
				...queryOpts,
				projectKey: queryOpts.projectKey ?? this.resolveOptionalProjectKey(queryOpts.projectKey,),
				type: queryOpts.type ?? "sql",
			},
			retryMaxAttempts === undefined ? undefined : {
				retryMaxAttempts,
				isDefiniteFailure: (error,) =>
					isDefiniteSqlRejection(error, sqlErrorDetailFromBody(error.body,),),
			},
		);
		if (typeof result?.queryId !== "string" || !result.queryId.trim()) {
			throw unexpectedResponseError("SQL start did not return a query ID.",);
		}
		return result;
	}

	/**
	 * Stream results of a started query as parsed JSON (array of arrays).
	 *
	 * The result body is buffered under the client's response body limit
	 * (default 50 MiB, `maxResponseBodyBytes`) and the request deadline. A
	 * response exceeding the limit is cancelled and rejected instead of being
	 * parsed — otherwise a collaborator-controlled result set (or a stalled
	 * stream) could exhaust client memory or hang unbounded.
	 */
	async streamResults(queryId: string,): Promise<unknown[][]> {
		const id = encodeURIComponent(queryId,);
		const maxBytes = this.client.getMaxResponseBodyBytes();
		const { text, truncated, } = await this.client.getTextLimited(
			`/public/api/sql/queries/${id}/stream?format=json`,
			maxBytes,
		);
		if (truncated) {
			throw new DataikuError(
				0,
				RESPONSE_TOO_LARGE_STATUS_TEXT,
				`SQL stream results exceeded the ${maxBytes}-byte response limit and were not parsed.`,
			);
		}
		let rows: unknown;
		try {
			rows = JSON.parse(text,);
		} catch {
			throw new DataikuError(200, "Invalid JSON response", nonJsonResponseBody(text,),);
		}
		if (!Array.isArray(rows,) || !rows.every(Array.isArray,)) {
			throw unexpectedResponseError("Expected SQL stream results as an array of rows.",);
		}
		return rows;
	}

	/**
	 * Verify that a query finished successfully server-side.
	 * Throws on failure.
	 */
	async finishStreaming(queryId: string,): Promise<void> {
		await this.finishStreamingOnce(queryId,);
	}

	private async finishStreamingOnce(queryId: string, timeoutMs?: number,): Promise<void> {
		const id = encodeURIComponent(queryId,);
		const maxBytes = Math.min(this.client.getMaxResponseBodyBytes(), MAX_SQL_FINISH_TEXT_BYTES,);
		const { text, truncated, } = await this.client.getTextLimited(
			`/public/api/sql/queries/${id}/finish-streaming`,
			maxBytes,
			{ noRetry: true, timeoutMs, },
		);
		if (truncated) {
			throw new DataikuError(
				0,
				RESPONSE_TOO_LARGE_STATUS_TEXT,
				`SQL finish-streaming response exceeded the ${maxBytes}-byte response limit.`,
			);
		}
		if (text.length > 0) {
			throw new DataikuError(
				200,
				"SQL Query Failed",
				`${SQL_QUERY_FAILED_MARKER} (${queryId}): ${text}`,
			);
		}
	}

	private async resolveDatasetQueryFallback(
		opts: SqlQueryOptions,
	): Promise<SqlQueryOptions | null> {
		const datasetFullName = opts.datasetFullName;
		if (!datasetFullName) return null;

		const identifier = splitDatasetIdentifier(datasetFullName, opts.projectKey,);
		const projectKey = identifier.projectKey
			? identifier.projectKey
			: this.resolveProjectKey(opts.projectKey,);
		const dsEnc = encodeURIComponent(identifier.datasetName,);
		const raw = await this.client.get<Record<string, unknown>>(
			`/public/api/projects/${encodeURIComponent(projectKey,)}/datasets/${dsEnc}`,
		);
		const params = asRecord(raw.params,);
		const connection = asString(params?.connection,);
		if (!connection) return null;
		return {
			...opts,
			connection,
			datasetFullName: undefined,
			database: opts.database ?? asString(params?.schema,) ?? asString(params?.catalog,),
			projectKey,
		};
	}

	private async startQueryWithDatasetFallback(queryOpts: SqlQueryOptions,): Promise<SqlQueryResult> {
		try {
			return await this.startQuery(queryOpts,);
		} catch (error) {
			if (!isUnsupportedSqlDatasetConnectionError(error,)) withSqlErrorContext(error,);
			const retryOpts = await this.resolveDatasetQueryFallback(queryOpts,);
			if (!retryOpts) {
				throw new ClientValidationError(
					buildUnsupportedSqlDatasetConnectionMessage(queryOpts.datasetFullName,),
				);
			}
			try {
				return await this.startQuery(retryOpts,);
			} catch (retryError) {
				withSqlErrorContext(retryError,);
			}
		}
	}

	/**
	 * Execute a SQL query end-to-end: start, stream all rows, verify, return combined result.
	 * This is the primary method most callers want.
	 */
	async query(opts: SqlQueryOptions,): Promise<SqlQueryResponse> {
		const { queryId, schema, } = await this.startQueryWithDatasetFallback(opts,);
		let rows: unknown[][];
		try {
			rows = await this.streamResults(queryId,);
		} catch (error) {
			try {
				await this.finishStreamingOnce(queryId, SQL_CLEANUP_TIMEOUT_MS,);
			} catch {
				// Cleanup is best effort; never replace the original stream error.
			}
			withSqlErrorContext(error,);
		}
		try {
			await this.finishStreaming(queryId,);
		} catch (error) {
			withSqlErrorContext(error,);
		}
		return { queryId, schema, columns: schema, rows, };
	}
}
