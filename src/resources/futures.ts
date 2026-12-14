import {
	DataikuError,
	definiteDssFailure,
	dssErrorType,
	unexpectedResponseError,
} from "../errors.js";
import type { FutureState, FutureWaitResult, } from "../schemas.js";
import { FutureStateSchema, FutureWaitResultSchema, } from "../schemas.js";
import {
	computeNextPollDelayMs,
	DEFAULT_POLL_INTERVAL_MS,
	DEFAULT_TIMEOUT_MS,
	isRequestDeadlineError,
	pollRequestOptions,
} from "../utils/polling.js";
import { BaseResource, } from "./base.js";

export interface FutureWaitOptions {
	pollIntervalMs?: number;
	timeoutMs?: number;
}

/**
 * A DSS long task as started (dataikuapi `DSSFuture.from_resp`): `jobId`
 * addresses a running task in `futures.wait`; a task DSS finished inline comes
 * back without one, as its final state (`hasResult`, `result`).
 */
export interface DssTask {
	jobId?: string;
	hasResult?: boolean;
	result?: unknown;
	[key: string]: unknown;
}

/** Validate a task-start response: an object whose `jobId`, when present, is a string. */
export function dssTask(raw: unknown, operation: string,): DssTask {
	if (!raw || typeof raw !== "object" || Array.isArray(raw,)) {
		throw unexpectedResponseError(`${operation} returned no task state.`,);
	}
	const state: DssTask = { ...raw, };
	if (state.jobId !== undefined && typeof state.jobId !== "string") {
		throw unexpectedResponseError(`${operation} returned a non-string jobId.`,);
	}
	return state;
}

/**
 * A failed consuming read (`peek=false`) that DSS itself answered: DSS has
 * already removed a finished future, so a replay only reports "No future by
 * that id" and hides the real error (e.g. a statistics card missing a field).
 */
const CONSUMED_FUTURE_HINT =
	"DSS failed while returning this future's result and has discarded the future; reading it again cannot succeed. Fix the request that started the task (the error names the problem, e.g. a missing card field) and start it again.";
/** DSS answers 400 for a future id it does not hold. */
const UNKNOWN_FUTURE_HINT =
	"DSS holds no future with this id: its result was already retrieved (future get/wait consume it; future peek does not), it expired, or the id is wrong. Start the task again for a new id.";

function sleep(ms: number,): Promise<void> {
	return new Promise((resolve,) => setTimeout(resolve, ms,),);
}

function isFinished(state: FutureState,): boolean {
	return state.hasResult === true
		|| state.aborted === true
		|| state.alive === false
		|| state.unknown === true;
}

function waitState(state: FutureState,): string {
	if (state.hasResult === true) return "DONE";
	if (state.aborted === true) return "ABORTED";
	if (state.unknown === true) return "UNKNOWN";
	if (state.alive === false) return "FAILED";
	return "RUNNING";
}

/** An HTTP error DSS itself produced (a JSON body naming a Java errorType), not a proxy or transport fault. */
function isDssAnswer(error: DataikuError,): boolean {
	return error.status >= 400 && dssErrorType(error,) !== undefined;
}

export class FuturesResource extends BaseResource {
	/**
	 * Long tasks in progress (GET /futures/): the caller's own by default,
	 * every user's with `allUsers`, running scenarios too with `withScenarios`.
	 * `scenariosOnly` lists running scenarios and nothing else, like dataikuapi's
	 * `list_running_scenarios` (`withScenarios=true&withNotScenarios=false`).
	 */
	async list(
		opts: { allUsers?: boolean; withScenarios?: boolean; scenariosOnly?: boolean; } = {},
	): Promise<FutureState[]> {
		const query = new URLSearchParams({
			allUsers: String(opts.allUsers === true,),
			withScenarios: String(opts.withScenarios === true || opts.scenariosOnly === true,),
		},);
		if (opts.scenariosOnly === true) query.set("withNotScenarios", "false",);
		return this.client.get<FutureState[]>(`/public/api/futures/?${query}`,);
	}

	/** Wait for a started task; a task DSS already finished inline is returned as is. */
	async waitTask(task: DssTask, opts: FutureWaitOptions = {},): Promise<FutureWaitResult | DssTask> {
		if (task.jobId === undefined) return task;
		return this.wait(task.jobId, {
			pollIntervalMs: opts.pollIntervalMs,
			timeoutMs: opts.timeoutMs,
		},);
	}

	async get(
		futureId: string,
		opts: { timeoutMs?: number; noRetry?: boolean; } = {},
	): Promise<FutureState> {
		return this.state(futureId, {
			peek: false,
			timeoutMs: opts.timeoutMs,
			noRetry: opts.noRetry,
		},);
	}

	async peek(futureId: string,): Promise<FutureState> {
		return this.state(futureId, { peek: true, },);
	}

	async state(
		futureId: string,
		opts: { peek?: boolean; timeoutMs?: number; noRetry?: boolean; } = {},
	): Promise<FutureState> {
		const params = new URLSearchParams();
		const consuming = opts.peek !== true;
		params.set("peek", String(!consuming,),);
		let raw: unknown;
		try {
			raw = await this.client.get(
				`/public/api/futures/${encodeURIComponent(futureId,)}?${params.toString()}`,
				{
					timeoutMs: opts.timeoutMs,
					noRetry: opts.noRetry,
					...(consuming ? { isDefiniteFailure: isDssAnswer, } : {}),
				},
			);
		} catch (error) {
			if (!(error instanceof DataikuError)) throw error;
			if (error.status === 400) throw definiteDssFailure(error, UNKNOWN_FUTURE_HINT,);
			if (consuming && isDssAnswer(error,)) throw definiteDssFailure(error, CONSUMED_FUTURE_HINT,);
			throw error;
		}
		return this.client.safeParse(FutureStateSchema, raw, "futures.state",);
	}

	async abort(futureId: string,): Promise<void> {
		await this.client.del(`/public/api/futures/${encodeURIComponent(futureId,)}`,);
	}

	async wait(futureId: string, opts: FutureWaitOptions = {},): Promise<FutureWaitResult> {
		// Adaptive backoff is the default; an explicit pollIntervalMs is an
		// exact contract the caller chose, so it is never adapted.
		const explicitIntervalMs = opts.pollIntervalMs;
		const baseIntervalMs = Math.max(
			1,
			explicitIntervalMs ?? DEFAULT_POLL_INTERVAL_MS,
		);
		const adaptiveEnabled = explicitIntervalMs === undefined;
		// A caller's budget is never rounded up to a whole poll interval: a 5ms
		// wait must answer in about 5ms. One state observation always happens
		// regardless, because the poll precedes the deadline check.
		const timeoutMs = Math.max(0, opts.timeoutMs ?? DEFAULT_TIMEOUT_MS,);
		const startedAt = Date.now();
		let pollCount = 0;
		let lastState: FutureState | undefined;
		// The structured timeout carries the last observed state; with no
		// observation yet it is a RUNNING task with no result.
		const timedOutResult = (elapsedMs: number,): FutureWaitResult =>
			this.client.safeParse(
				FutureWaitResultSchema,
				{
					futureId,
					jobId: lastState?.jobId,
					state: lastState ? waitState(lastState,) : "RUNNING",
					elapsedMs,
					pollCount,
					success: false,
					timedOut: true,
					hasResult: lastState?.hasResult === true,
					alive: lastState?.alive,
					aborted: lastState?.aborted,
					unknown: lastState?.unknown,
				},
				"futures.wait",
			);

		while (true) {
			const elapsedBeforeMs = Date.now() - startedAt;
			// The first observation always happens, even when the budget is
			// already spent. A later poll is never started after the deadline:
			// the loop reports the structured timeout from the last observed
			// state instead of issuing a request the budget cannot cover.
			if (lastState !== undefined && elapsedBeforeMs >= timeoutMs) {
				return timedOutResult(elapsedBeforeMs,);
			}
			pollCount += 1;
			// Requests issued while budget remains are bounded by the remaining
			// time; a spent budget still issues exactly one transport attempt
			// (no retries, client requestTimeoutMs cap) so the first observation
			// reaches the server instead of failing before any attempt.
			const remainingMs = timeoutMs - elapsedBeforeMs;
			let state: FutureState;
			try {
				state = await this.get(futureId, pollRequestOptions(remainingMs,),);
			} catch (error) {
				// The poll budget ran out mid-request: report the structured
				// timeout instead of letting the transport deadline error escape.
				if (!isRequestDeadlineError(error, startedAt + timeoutMs,)) throw error;
				return timedOutResult(Date.now() - startedAt,);
			}
			lastState = state;
			const elapsedMs = Date.now() - startedAt;
			const status = waitState(state,);

			if (isFinished(state,)) {
				const result = {
					futureId,
					jobId: state.jobId,
					state: status,
					elapsedMs,
					pollCount,
					success: state.hasResult === true,
					hasResult: state.hasResult === true,
					alive: state.alive,
					aborted: state.aborted,
					unknown: state.unknown,
					...(state.result !== undefined ? { result: state.result, } : {}),
				};
				return this.client.safeParse(FutureWaitResultSchema, result, "futures.wait",);
			}

			// Deadline reached: the guard at the top of the loop reports the
			// timeout from this observation without issuing another request.
			if (elapsedMs >= timeoutMs) continue;

			// Only the remaining budget is slept: a longer sleep would report an
			// elapsed time the caller never authorized.
			const nextDelayMs = computeNextPollDelayMs({
				pollCount,
				baseIntervalMs,
				adaptiveEnabled,
			},);
			await sleep(Math.min(nextDelayMs, timeoutMs - elapsedMs,),);
		}
	}
}
