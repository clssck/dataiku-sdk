import type { DataikuClient, } from "../client.js";
import { DataikuError, type StableErrorCode, } from "../errors.js";
import { isRecord, } from "../utils/records.js";
import { writeResponseToFile, } from "../utils/response-file.js";
import { seenJsonInputCredentials, } from "./coerce.js";
import { stdoutJsonMode, } from "./env.js";
import { sanitizePreviewResult, } from "./preview-sanitize.js";

let outputFieldProjection: string[] | undefined;

export function setOutputFieldProjection(fields: string[] | undefined,): void {
	outputFieldProjection = fields;
}

/**
 * Non-fatal diagnostics queued during a command and flushed to stderr as one
 * JSON envelope, so agents get a loud, machine-parseable signal (e.g. truncated
 * exports) without polluting the stdout result contract.
 */
let pendingCliWarnings: Record<string, unknown>[] = [];

export function enqueueCliWarning(warning: Record<string, unknown>,): void {
	pendingCliWarnings.push(warning,);
}

/** Emit queued warnings as one JSONL warning event on stderr. Idempotent. */
export function flushCliWarnings(): void {
	if (pendingCliWarnings.length === 0) return;
	const warnings = pendingCliWarnings;
	pendingCliWarnings = [];
	process.stderr.write(`${JSON.stringify({ type: "warning", warnings, },)}\n`,);
}

interface ResolvedFieldPath {
	found: boolean;
	value: unknown;
}

function resolveFieldPath(source: Record<string, unknown>, field: string,): ResolvedFieldPath {
	let current: unknown = source;
	for (const segment of field.split(".",)) {
		if (current === null || typeof current !== "object" || Array.isArray(current,)) {
			return { found: false, value: null, };
		}
		const record = current as Record<string, unknown>;
		if (!Object.prototype.hasOwnProperty.call(record, segment,)) {
			return { found: false, value: null, };
		}
		current = record[segment];
	}
	return { found: true, value: current ?? null, };
}

/**
 * Keys available at the deepest parent object a dotted field actually reaches.
 * A miss like `recipe.params` is ambiguous — the path may be unsupported or the
 * key may merely be absent — so listing sibling keys under the resolved parent
 * (`recipe.type`, `recipe.name`, ...) shows nested paths work and points at
 * real alternatives; a plain top-level miss keeps listing top-level keys.
 */
function availableFieldsFor(
	records: Array<Record<string, unknown>>,
	field: string,
): string[] {
	const segments = field.split(".",);
	const parentPath = segments.slice(0, -1,).join(".",);
	const keys = new Set<string>();
	for (const record of records) {
		const parent = parentPath === ""
			? record
			: resolveFieldPath(record, parentPath,).value;
		if (parent === null || typeof parent !== "object" || Array.isArray(parent,)) continue;
		for (const key of Object.keys(parent,)) {
			keys.add(parentPath === "" ? key : `${parentPath}.${key}`,);
		}
	}
	return [...keys,].sort();
}

export function pickResultFields(item: unknown, fields: string[],): unknown {
	if (!item || typeof item !== "object" || Array.isArray(item,)) return item;
	const source = item as Record<string, unknown>;
	const picked: Record<string, unknown> = {};
	for (const field of fields) picked[field] = resolveFieldPath(source, field,).value;
	return picked;
}

function projectionRecords(result: unknown,): Array<Record<string, unknown>> {
	const items = Array.isArray(result,) ? result : [result,];
	return items.filter((item,) =>
		item !== null && typeof item === "object" && !Array.isArray(item,),
	) as Array<Record<string, unknown>>;
}

function warnUnknownProjectionFields(
	result: unknown,
	fields: string[],
	availableFieldNames?: () => string[],
): void {
	const records = projectionRecords(result,);
	if (records.length === 0) return;
	const unknownFields = fields.filter((field,) =>
		!records.some((record,) => resolveFieldPath(record, field,).found,),
	);
	if (unknownFields.length === 0) return;
	const explicitNames = availableFieldNames?.();
	const availableFields = explicitNames
		?? [...new Set(unknownFields.flatMap((field,) => availableFieldsFor(records, field,),),),].sort();
	enqueueCliWarning({
		code: "field_projection_missing",
		fields: unknownFields,
		availableFields,
		hint: "Use fields from the command's schemas.output contract or an unprojected result.",
	},);
}

/**
 * Project the top-level fields callers asked for via --fields. Arrays are mapped
 * element-wise; scalars and string results pass through untouched. Requested keys
 * that are absent become null so every row keeps a stable, predictable shape.
 */
export function projectResultFields(
	result: unknown,
	fields: string[],
	availableFieldNames?: () => string[],
): unknown {
	warnUnknownProjectionFields(result, fields, availableFieldNames,);
	if (Array.isArray(result,)) return result.map((item,) => pickResultFields(item, fields,),);
	return pickResultFields(result, fields,);
}

/**
 * Longest stdout line, in UTF-8 bytes, that the default layout produces. Agent
 * shells cut lines at 768 bytes; this leaves a margin below that.
 */
export const STDOUT_LINE_BUDGET_BYTES = 760;

/**
 * Append `node`, whose compact JSON is `compact`, as lines: on one line when it
 * fits the remaining budget at its position, otherwise one child per line with
 * one space of indent per level. A subtree that fits is stringified once and
 * never descended, so the cost stays close to a plain `JSON.stringify`.
 */
function wrapNode(
	node: unknown,
	compact: string,
	depth: number,
	head: string,
	trailer: string,
	out: string[],
): void {
	const indent = " ".repeat(depth,);
	const remaining = STDOUT_LINE_BUDGET_BYTES - depth - Buffer.byteLength(head,) - trailer.length;
	const entries = typeof node !== "object" || node === null
		? undefined
		: Array.isArray(node,)
		? node.map((child,) => ["", child,] as const,)
		: Object.entries(node,).map(([key, child,],) => [`${JSON.stringify(key,)}:`, child,] as const,);
	if (
		entries === undefined || entries.length === 0
		// A string is never shorter in UTF-8 bytes than in UTF-16 units.
		|| (compact.length <= remaining && Buffer.byteLength(compact,) <= remaining)
	) {
		out.push(`${indent}${head}${compact}${trailer}\n`,);
		return;
	}
	const [open, close,] = Array.isArray(node,) ? ["[", "]",] : ["{", "}",];
	out.push(`${indent}${head}${open}\n`,);
	const last = entries.length - 1;
	for (const [index, [childHead, child,],] of entries.entries()) {
		wrapNode(child, JSON.stringify(child,), depth + 1, childHead, index === last ? "" : ",", out,);
	}
	out.push(`${indent}${close}${trailer}\n`,);
}

/**
 * One JSON value plus newline for stdout. `DSS_PRETTY` selects the layout (see
 * `stdoutJsonMode`):
 * - default: compact on one line when it fits `STDOUT_LINE_BUDGET_BYTES`, else
 *   line-wrapped: an array/object that does not fit its line is split one child per
 *   line (one space of indent per level), children that fit stay compact;
 * - `DSS_PRETTY=1`: 2-space indented;
 * - `DSS_PRETTY=0`: always one compact line.
 * Every layout parses back to `JSON.parse(JSON.stringify(value))`.
 */
export function stdoutJson(value: unknown,): string {
	const mode = stdoutJsonMode();
	if (mode === "pretty") return `${JSON.stringify(value, null, 2,)}\n`;
	const compact = JSON.stringify(value,) as string | undefined;
	if (
		mode === "compact" || compact === undefined
		|| (compact.length <= STDOUT_LINE_BUDGET_BYTES
			&& Buffer.byteLength(compact,) <= STDOUT_LINE_BUDGET_BYTES)
	) {
		return `${compact}\n`;
	}
	// Re-parsing applies toJSON, undefined and non-finite handling exactly once.
	const out: string[] = [];
	wrapNode(JSON.parse(compact,), compact, 0, "", "", out,);
	return out.join("",);
}

/**
 * Write the result to `--output PATH` instead of stdout; stdout then carries
 * `{ path, bytes }`. Set only for commands that do not declare `--output`
 * themselves: those handlers own the flag and write their own files.
 * Preview files are owner-only; ordinary result files preserve prior modes.
 */
let outputFilePath: string | undefined;
let previewOutput = false;

export function setOutputFile(path: string | undefined,): void {
	outputFilePath = path;
}

/** Mark the command's result as a plan/dry-run before it reaches either output sink. */
export function setPreviewOutput(preview: boolean,): void {
	previewOutput = preview;
}

export function outputFileActive(): boolean {
	return outputFilePath !== undefined;
}

function isPreviewEnvelope(value: unknown,): boolean {
	return isRecord(value,)
		&& (value["plan"] === true || value["dryRun"] === true || value["plannedAndDryRun"] === true);
}

function containsPreviewEnvelope(value: unknown,): boolean {
	if (isPreviewEnvelope(value,)) return true;
	if (Array.isArray(value,)) return value.some(containsPreviewEnvelope,);
	return isRecord(value,) && Object.values(value,).some(containsPreviewEnvelope,);
}

function sanitizeNestedPreviewEnvelopes(value: unknown, secrets: readonly string[],): unknown {
	if (isPreviewEnvelope(value,)) return sanitizePreviewResult(value, secrets,);
	if (Array.isArray(value,)) {
		return value.map((item,) => sanitizeNestedPreviewEnvelopes(item, secrets,),);
	}
	if (!isRecord(value,)) return value;
	return Object.fromEntries(
		Object.entries(value,).map(([key, item,],) => [
			key,
			sanitizeNestedPreviewEnvelopes(item, secrets,),
		],),
	);
}

/** Apply the active command's preview policy to any value before JSON serialization. */
export function sanitizeCommandOutput(result: unknown,): unknown {
	const hasNestedPreview = containsPreviewEnvelope(result,);
	const secrets = seenJsonInputCredentials();
	return previewOutput
		? sanitizePreviewResult(result, secrets,)
		: hasNestedPreview
		? sanitizeNestedPreviewEnvelopes(result, secrets,)
		: result;
}

export async function writeCommandResult(result: unknown,): Promise<void> {
	const hasNestedPreview = containsPreviewEnvelope(result,);
	const sanitized = sanitizeCommandOutput(result,);
	const projected = outputFieldProjection
		? projectResultFields(sanitized, outputFieldProjection,)
		: sanitized;
	flushCliWarnings();
	const text = stdoutJson(projected ?? { ok: true, },);
	if (outputFilePath === undefined) {
		process.stdout.write(text,);
		return;
	}
	const bytes = await writeResponseToFile(
		outputFilePath,
		new Response(text,),
		previewOutput || hasNestedPreview ? "private" : "preserve",
	);
	process.stdout.write(stdoutJson({ path: outputFilePath, bytes, },),);
}

export function addTransientTargetContext(
	error: unknown,
	target: string,
	elapsedMs: number,
): never {
	if (error instanceof DataikuError && error.category === "transient") {
		throw new DataikuError(
			error.status,
			error.statusText,
			error.body,
			error.retry,
			error.requestId,
			{ target, elapsedMs, bodyTruncated: error.bodyTruncated, },
		);
	}
	throw error;
}

export function isFailedWaitResult(result: unknown,): boolean {
	if (result === null || typeof result !== "object" || Array.isArray(result,)) return false;
	const record = result as Record<string, unknown>;
	if (record.success !== false) return false;
	if (typeof record.elapsedMs !== "number" || typeof record.pollCount !== "number") return false;
	// Job/future wait results name the terminal state as a string; macro wait
	// results identify themselves by their runnable identity fields with the
	// poll state attached as an object (or omitted entirely).
	if (typeof record.state === "string" || typeof record.outcome === "string") return true;
	return typeof record.runnableType === "string" && typeof record.runId === "string";
}

export function isAssertionFailureResult(result: unknown,): boolean {
	if (result === null || typeof result !== "object" || Array.isArray(result,)) return false;
	const record = result as Record<string, unknown>;
	return record.unchanged === false || record.satisfied === false;
}

function isNestedAssertionFailureResult(result: unknown,): boolean {
	if (result === null || typeof result !== "object" || Array.isArray(result,)) return false;
	const steps = (result as Record<string, unknown>).steps;
	if (!Array.isArray(steps,)) return false;
	for (const step of steps) {
		if (step === null || typeof step !== "object" || Array.isArray(step,)) continue;
		const stepRecord = step as Record<string, unknown>;
		if (stepRecord.ok !== false) continue;
		const error = stepRecord.error;
		return error !== null
			&& typeof error === "object"
			&& !Array.isArray(error,)
			&& (error as Record<string, unknown>).code === "assertion_failed";
	}
	return false;
}

/**
 * The failed build of a `recipe create --build` result: the recipe was created
 * and its `build` (a job wait result, or `{ success: false, error }` when the
 * build could not be started or followed) did not succeed.
 */
function failedCreatedBuild(result: unknown,): Record<string, unknown> | undefined {
	if (!isRecord(result,) || typeof result["created"] !== "string") return undefined;
	const build = result["build"];
	return isRecord(build,) && build["success"] === false ? build : undefined;
}

export function commandFailureExitCode(result: unknown,): number | undefined {
	if (
		isFailedWaitResult(result,) || isAssertionFailureResult(result,)
		|| failedCreatedBuild(result,) !== undefined
	) return 4;
	return undefined;
}

/**
 * Stable error code for a command-level failure report. A failed synchronous
 * assertion (exit 4) is a distinct outcome from a failed long-running remote
 * operation (also exit 4), so agents must never see `long_running_failure`
 * for a result that finished synchronously with `unchanged: false` or
 * `satisfied: false`.
 */
export function commandFailureCode(result: unknown, exitCode: number,): StableErrorCode {
	if (isAssertionFailureResult(result,) || isNestedAssertionFailureResult(result,)) {
		return "assertion_failed";
	}
	if (isFailedWaitResult(result,)) return "long_running_failure";
	return exitCode === 4 ? "long_running_failure" : "command_result_failure";
}

export class CommandResultFailure extends Error {
	readonly result: unknown;
	readonly exitCode: number;
	readonly code: StableErrorCode;

	constructor(result: unknown, exitCode: number, code?: StableErrorCode,) {
		super(commandFailureMessage(result,),);
		this.name = "CommandResultFailure";
		this.result = result;
		this.exitCode = exitCode;
		this.code = code ?? commandFailureCode(result, exitCode,);
	}
}

export function commandFailureMessage(result: unknown,): string {
	const build = failedCreatedBuild(result,);
	if (build) {
		const reason = isFailedWaitResult(build,)
			? commandFailureMessage(build,)
			: typeof build["error"] === "string"
			? build["error"]
			: "the build could not be started.";
		return `The recipe was created, but the build of its output failed: ${reason}`;
	}
	if (isFailedWaitResult(result,)) {
		const record = result as Record<string, unknown>;
		const failure = record.failure;
		if (failure !== null && typeof failure === "object" && !Array.isArray(failure,)) {
			const message = (failure as Record<string, unknown>).message;
			if (typeof message === "string" && message.length > 0) return message;
		}
		if (
			record.timedOut === true && typeof record.jobId === "string"
			&& typeof record.progress === "object" && typeof record.state === "string"
			&& typeof record.elapsedMs === "number"
		) {
			// A job wait result: the timeout only stopped polling, the DSS job is
			// still running (and was not cancelled).
			const resume = typeof record.resume === "string" ? ` Resume with: ${record.resume}` : "";
			return `Timed out waiting for job ${record.jobId} after ${record.elapsedMs}ms (last known state: ${record.state}); the job is still running in DSS and was not cancelled.${resume}`;
		}
		if (record.timedOut === true) {
			if (typeof record.scenarioId === "string") {
				const kept = isRecord(record.cleanup,) && record.cleanup.status === "kept";
				return `Timed out waiting for scenario ${record.scenarioId} after ${
					String(record.elapsedMs,)
				}ms. The CLI did not cancel it; work may still be running in DSS. Check \`next\` before retrying.${
					kept ? " The temporary scenario was kept. Delete it after confirming completion." : ""
				}`;
			}
			const known = typeof record.state === "string"
				? record.state
				: typeof record.outcome === "string"
				? record.outcome
				: undefined;
			const elapsed = typeof record.elapsedMs === "number" ? ` after ${record.elapsedMs}ms` : "";
			const after = record.cancelled === false
				? "the operation was not cancelled and may still be running in DSS."
				: record.cleanup !== undefined
				? "the client stopped waiting; cleanup does not confirm cancellation."
				: "the client stopped waiting; the operation may still be running in DSS.";
			return `Timed out waiting${elapsed}${known ? ` (last known state: ${known})` : ""}; ${after}`;
		}
		const state = typeof record.state === "string"
			? record.state
			: typeof record.outcome === "string"
			? record.outcome
			: undefined;
		return `Command completed with failed long-running result${state ? `: ${state}` : ""}.`;
	}
	if (isAssertionFailureResult(result,)) {
		const record = result as Record<string, unknown>;
		return record.unchanged === false
			? "Command completed with failed assertion result."
			: "Command completed with unsatisfied assertion result.";
	}
	if (isNestedAssertionFailureResult(result,)) {
		return "Command completed with nested failed assertion result.";
	}
	return "Command completed with failed result.";
}

export function isNotFoundError(error: unknown,): boolean {
	if (error instanceof DataikuError) return error.category === "not_found";
	if (error instanceof Error) return /not found|does not exist|unknown/i.test(error.message,);
	return false;
}

export async function readIfExists<T,>(reader: () => Promise<T>,): Promise<T | undefined> {
	try {
		return await reader();
	} catch (error) {
		if (isNotFoundError(error,)) return undefined;
		throw error;
	}
}

export function skipResult(
	resource: string,
	id: string,
	reason: "exists" | "missing",
	extra: Record<string, unknown> = {},
): Record<string, unknown> {
	return { skipped: id, reason, resource, ...extra, };
}

export function planResult(
	resource: string,
	action: string,
	options: {
		asyncKind: string;
		endpoint?: string;
		exact?: boolean;
		exitCodesOnFailure: Record<string, number>;
		identifiers?: Record<string, unknown>;
		idempotency: string;
		method?: string;
		payload?: unknown;
		localWrites?: unknown;
		plannedAndDryRun?: boolean;
		reason?: string;
		requests?: unknown;
		wait?: unknown;
	},
): Record<string, unknown> {
	return {
		plan: true,
		action,
		resource,
		...(options.plannedAndDryRun ? { plannedAndDryRun: true, } : {}),
		...(options.exact !== undefined ? { exact: options.exact, } : {}),
		...(options.reason !== undefined ? { reason: options.reason, } : {}),
		...options.identifiers,
		...(options.method ? { method: options.method, } : {}),
		...(options.endpoint ? { endpoint: options.endpoint, } : {}),
		...(options.payload !== undefined ? { payload: options.payload, } : {}),
		...(options.localWrites !== undefined ? { localWrites: options.localWrites, } : {}),
		...(options.requests !== undefined ? { requests: options.requests, } : {}),
		...(options.wait !== undefined ? { wait: options.wait, } : {}),
		idempotency: options.idempotency,
		async: options.asyncKind,
		exitCodesOnFailure: options.exitCodesOnFailure,
	};
}

export function encodedProjectEndpoint(
	client: DataikuClient,
	projectKey: string | undefined,
	suffix: string,
): string {
	return `/public/api/projects/${
		encodeURIComponent(client.resolveProjectKey(projectKey,),)
	}${suffix}`;
}

export function encodedProjectEndpointForPlan(projectKey: string, suffix: string,): string {
	return `/public/api/projects/${encodeURIComponent(projectKey,)}${suffix}`;
}
