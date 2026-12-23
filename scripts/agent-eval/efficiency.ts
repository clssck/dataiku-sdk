import { readFileSync } from "node:fs";
import * as path from "node:path";
import { parseArgs } from "node:util";

import { asRecord } from "../../src/utils/records.js";
import {
	commandArgs,
	dssActionOf,
	parseSessionLog,
	type SessionMetrics,
	type SessionToolCall,
	type SessionToolResult,
} from "./session-log.js";
import { countProxyTokens, TOKEN_PROXY } from "./text-tokens.js";

interface Coverage {
	/** Sum of the observations, not an estimate of the missing observations. */
	observed: number;
	observations: number;
	missing: number;
}

const USAGE_FIELDS = {
	uncachedInput: "input",
	generated: "output",
	cacheRead: "cacheRead",
	cacheWrite: "cacheWrite",
	costUsd: "cost",
} as const;
type Usage = Record<keyof typeof USAGE_FIELDS, Coverage>;

interface ToolText {
	encoding: typeof TOKEN_PROXY;
	/** One count per recorded result; excludes media, tool framing, and context replay. */
	all: number;
	/** Entire result of a call identified as running DSS, including any shell/other output in that call. */
	dssCallResults: number;
	nonDssCallResults: number;
	docs: number;
	unattributed: number;
}

interface Timing {
	/** Union of observed assistant request wall intervals. Not server processing or reasoning time. */
	modelWallMs: Coverage;
	/** Union of post-request to DSS result wall intervals, excluding observed model intervals. */
	dssWaitWallMs: Coverage;
	/** Other waits, excluding observed model and DSS intervals. */
	otherToolWaitWallMs: Coverage;
	/** Observed time to first streamed token, includes transit, queueing and pre-token work. */
	firstTokenWallMs: Coverage;
	/** OMP does not report elapsed hidden reasoning or server process time. */
	serverReasoningMs: null;
}

interface EvidenceMark {
	case: string;
	run?: string;
	milestone: string;
	/** 1-based position of the assistant message before the cited result arrived. */
	turn: number;
	/** Exact substring of a recorded tool result; never emitted. */
	quote: string;
}

export interface EvidenceAnnotations {
	version: 1;
	required: Record<string, string[]>;
	marks: EvidenceMark[];
}

interface Evidence {
	status: "unknown" | "incomplete" | "sufficient";
	required: string[];
	reached: { milestone: string; afterTurn: number; source: "observed" | "annotated" }[];
	rejectedAnnotations: number;
	sufficientAfterTurn: number | null;
	/** All subsequent assistant turns except the final answer. */
	investigationTurnsAfterEvidence: number | null;
}

interface Scope {
	projectKey?: string;
	connection?: string;
}

interface ScoreInput {
	caseId: string;
	success: boolean | null;
	metrics: SessionMetrics | undefined;
	runId?: string;
	expected?: Scope;
	annotations?: EvidenceAnnotations;
}

export interface CaseEfficiency {
	caseId: string;
	success: boolean | null;
	turns: number | null;
	discoveryTurns: number | null;
	recoveryTurns: number | null;
	runId?: string;
	finalAnswerTurn: number | null;
	toolResultTokens: ToolText | null;
	provider: Usage;
	timing: Timing | null;
	evidence: Evidence;
}

const EMPTY_TOOL_TEXT: ToolText = {
	encoding: TOKEN_PROXY,
	all: 0,
	dssCallResults: 0,
	nonDssCallResults: 0,
	docs: 0,
	unattributed: 0,
};

const EMPTY_COVERAGE: Coverage = { observed: 0, observations: 0, missing: 0 };
const TIMING_FIELDS = [
	"modelWallMs",
	"dssWaitWallMs",
	"otherToolWaitWallMs",
	"firstTokenWallMs",
] as const;
const TOOL_TEXT_FIELDS = [
	"all",
	"dssCallResults",
	"nonDssCallResults",
	"docs",
	"unattributed",
] as const;

function emptyTiming(): Timing {
	return {
		modelWallMs: { ...EMPTY_COVERAGE },
		dssWaitWallMs: { ...EMPTY_COVERAGE },
		otherToolWaitWallMs: { ...EMPTY_COVERAGE },
		firstTokenWallMs: { ...EMPTY_COVERAGE },
		serverReasoningMs: null,
	};
}

function emptyUsage(): Usage {
	return {
		uncachedInput: { ...EMPTY_COVERAGE },
		generated: { ...EMPTY_COVERAGE },
		cacheRead: { ...EMPTY_COVERAGE },
		cacheWrite: { ...EMPTY_COVERAGE },
		costUsd: { ...EMPTY_COVERAGE },
	};
}

function observe(coverage: Coverage, value: number | undefined): void {
	if (value === undefined) coverage.missing++;
	else {
		coverage.observations++;
		coverage.observed += value;
	}
}

/** A doc lookup is identifiable only by the tool/arguments, not by text it returned. */
function isDocs(call: SessionToolCall): boolean {
	const target = call.name === "bash" ? call.input : call.path;
	return (
		target !== undefined &&
		/(?:skill:\/\/|help:\/\/|(?:^|[\s"'/])(?:\.omp\/skills\/|docs\/)|\.md(?=[:\s"',;)}]|$))/i.test(
			target,
		)
	);
}

function isDssDiscovery(argv: string[]): boolean {
	const separator = argv.indexOf("--");
	return (
		dssActionOf(argv) === "agent.contract" ||
		argv[0] === "commands" ||
		argv.some(
			(word, index) =>
				(separator < 0 || index < separator) && /^(?:--help(?:=true)?|-h)$/.test(word),
		)
	);
}

function isDiscovery(call: SessionToolCall): boolean {
	if (call.invocations.length > 0) {
		return call.invocations.some(isDssDiscovery);
	}
	return isDocs(call) || /^(?:find|glob|grep|web_search)$/.test(call.name);
}

interface Edge {
	time: number;
	lane: number;
	delta: number;
}

function timeSession(steps: SessionMetrics["steps"]): Timing {
	const timing = emptyTiming();
	const edges: Edge[] = [];
	function interval(lane: number, start: number | undefined, end: number | undefined): void {
		const field = timing[TIMING_FIELDS[lane]];
		if (start === undefined || end === undefined || !Number.isFinite(end) || end < start) {
			field.missing++;
			return;
		}
		field.observations++;
		edges.push({ time: start, lane, delta: 1 }, { time: end, lane, delta: -1 });
	}
	for (const turn of steps) {
		let start = turn.startedAtMs;
		let end = turn.completedAtMs;
		const duration = turn.durationMs;
		if (duration !== undefined) {
			if (end === undefined && start !== undefined) end = start + duration;
			else if (start === undefined && end !== undefined && duration <= end) start = end - duration;
		}
		interval(0, start, end);
		const ttft = turn.firstTokenMs;
		const firstTokenAt = ttft === undefined || start === undefined ? undefined : start + ttft;
		interval(
			3,
			start,
			firstTokenAt !== undefined && (end === undefined || firstTokenAt <= end)
				? firstTokenAt
				: undefined,
		);
		for (const call of turn.calls) {
			// No dedicated dispatch event in a recording. This is post-response wait,
			// not execution duration, and counts only the result's tail if it ran early.
			const resultAt = call.resultAtMs;
			const waitEnd =
				resultAt !== undefined &&
				end !== undefined &&
				start !== undefined &&
				resultAt >= start &&
				resultAt < end
					? end
					: resultAt;
			interval(call.invocations.length > 0 ? 1 : 2, end, waitEnd);
		}
	}
	// Assign each observed wall slice once (request > DSS wait > other wait).
	// TTFT is a separate overlapping observation, not an additive component.
	const active = [0, 0, 0, 0];
	edges.sort((a, b) => a.time - b.time);
	let previous = edges[0]?.time ?? 0;
	for (const { time, lane, delta } of edges) {
		const elapsed = time - previous;
		if (active[0] > 0) timing.modelWallMs.observed += elapsed;
		else if (active[1] > 0) timing.dssWaitWallMs.observed += elapsed;
		else if (active[2] > 0) timing.otherToolWaitWallMs.observed += elapsed;
		if (active[3] > 0) timing.firstTokenWallMs.observed += elapsed;
		active[lane] += delta;
		previous = time;
	}
	return timing;
}

const FAILURE = ["failure-recipe", "missing-column", "input-schema"] as const;
const AUTO_MILESTONES: Record<string, readonly string[]> = {
	"project-review": [
		...FAILURE,
		"managed-connection",
		"dss-version",
		"compute-status",
		"license-status",
	],
	"scenario-fix": [...FAILURE, "scenario-success", "revenue-rows"],
	"build-flow": ["revenue-rows"],
	"data-question": ["orders-rows", "customers-rows"],
};
const MAX_EVIDENCE_TEXT = 256_000;
const IDENTIFIER = /^[a-z\d][a-z\d._-]{0,99}$/i;
const validId = (id: unknown): id is string => typeof id === "string" && IDENTIFIER.test(id);
const EXPECTED_RECIPE = "python_revenue_by_country";
const EXPECTED_INPUT = "orders_joined";
const BROKEN_COLUMN = /\bamount_euro\b/;
const OBSERVED_STATUS = [
	"available",
	"partial",
	"permission_denied",
	"not_available",
	"not_found",
	"unknown",
	"error",
	"enabled",
	"disabled",
	"unavailable",
	"not_reported",
] as readonly string[];
const COLUMN_ERROR =
	/(?:keyerror|column|not found|not in|missing)[^\n]{0,256}\bamount_euro\b|\bamount_euro\b[^\n]{0,256}(?:not found|not in|missing)/i;

/** For evidence only, not for mutation detection or cleanup receipts. */
const LITERAL_DSS = /^dss(?:[ \t]|$)/;
const CONTROL_SYNTAX = /[\n\r;&|<>`$()\\#]/;
const UNSAFE_OPTION =
	/^--(?:output|plan|dry-run|version|url|api-key|host|server|instance|profile|config|config-dir|env)(?:=|$)/;

function literalEvidenceCommand(input: string): boolean {
	// A terminal head with no file operand can only shorten the output. We
	// still require the complete JSON value, never a recovered fragment.
	const command = input
		.replace(/\|[ \t]*head[ \t]+-(?:[nc][ \t]*)?[1-9]\d*$/, "")
		.trimEnd()
		.replace(/[ \t]+2>&1$/, "");
	return LITERAL_DSS.test(command) && !CONTROL_SYNTAX.test(command);
}

function evidenceArgv(argv: string[]): boolean {
	if (isDssDiscovery(argv)) return false;
	const separator = argv.indexOf("--");
	return !argv.some(
		(word, index) => (separator < 0 || index < separator) && UNSAFE_OPTION.test(word),
	);
}

function standaloneDss(result: SessionToolResult): string[] | undefined {
	const call = result.call;
	if (
		call?.name !== "bash" ||
		call.invocations.length !== 1 ||
		result.text.length > MAX_EVIDENCE_TEXT
	)
		return;
	const input = call.input.trim();
	const argv = call.invocations[0];
	if (literalEvidenceCommand(input) && evidenceArgv(argv)) return argv;
}

// Permit only alternating literal DSS calls and inert, distinct echo separators.
// Never infer which invocation emitted a result without matching its exact boundary.
function* evidenceOutputs(result: SessionToolResult): Generator<[string[], string]> {
	const call = result.call;
	if (call?.name !== "bash") return;
	if (call.invocations.length === 1) {
		const argv = standaloneDss(result);
		if (argv && !result.failed) yield [argv, result.text];
		return;
	}
	if (call.invocations.length < 2 || call.invocations.length > 16 || call.input.length > 16_000) {
		return;
	}
	const segments = call.input.trim().split(/[ \t]*;[ \t]*/);
	if (segments.length !== call.invocations.length * 2 - 1) return;
	const boundaries: string[] = [];
	for (const [index, segment] of segments.entries()) {
		if (index % 2 === 0) {
			if (!literalEvidenceCommand(segment)) return;
			continue;
		}
		const fixed = /^echo[ \t]+(["']?)(([-=]{3})(?:[a-z\d][a-z\d ._:-]{0,62}\3)?)\1$/i.exec(segment);
		const boundary = /^echo[ \t]+(?:"EXIT=\$\?"|EXIT=\$\?)$/.test(segment)
			? "\nEXIT=0\n"
			: fixed && `\n${fixed[2]}\n`;
		if (!boundary || boundaries.includes(boundary)) return;
		boundaries.push(boundary);
	}
	const output = result.text.slice(0, MAX_EVIDENCE_TEXT);
	const ends = boundaries.map((boundary) => output.indexOf(boundary));
	if (
		ends.some(
			(end, index) =>
				end >= 0 &&
				(output.indexOf(boundaries[index], end + 1) >= 0 ||
					(index > 0 && (ends[index - 1] < 0 || ends[index - 1] >= end))),
		)
	)
		return;
	let start = 0;
	for (const [index, argv] of call.invocations.entries()) {
		const last = index === boundaries.length;
		const end = last ? output.length : ends[index];
		if (end < start || (last && (result.failed || output.length < result.text.length))) return;
		if (evidenceArgv(argv)) yield [argv, output.slice(start, end)];
		if (!last) start = end + boundaries[index].length - 1;
	}
}

function structuredJson(text: string): unknown {
	try {
		// OMP appends this notice on longer shell calls. Strip only that known
		// framing, never extract plausible-looking JSON from an opaque result.
		return JSON.parse(
			text.replace(
				/(?:\r?\n){2}(?:\[took \d+(?:\.\d+)?s\]|Wall time: \d+(?:\.\d+)? seconds?)\s*$/,
				"",
			),
		) as unknown;
	} catch {
		return undefined;
	}
}

function isProjectScoped(value: unknown, projectFlag: unknown, expected?: string): boolean {
	if (!expected) return false;
	const reported = asRecord(value)?.["projectKey"];
	if (reported !== undefined && reported !== expected) return false;
	return projectFlag === expected || (projectFlag === undefined && reported === expected);
}

function columnIndex(columns: unknown[], name: string): number {
	return columns.findIndex((column) => column === name || asRecord(column)?.["name"] === name);
}

function hasColumn(columns: unknown, name: string): boolean {
	return Array.isArray(columns) && columnIndex(columns, name) !== -1;
}

function hasManagedConnection(value: unknown, connection?: string): boolean {
	const dataset = asRecord(value);
	if (
		!dataset ||
		!["orders_prep", "orders_joined", "revenue_by_country"].includes(String(dataset["name"]))
	)
		return false;
	const params = asRecord(dataset["params"]);
	const observed = dataset["connection"] ?? params?.["connection"] ?? params?.["uploadConnection"];
	return (
		dataset["managed"] === true &&
		typeof observed === "string" &&
		observed.length > 0 &&
		(connection === undefined || observed === connection)
	);
}

const REVENUE: Record<string, Record<string, number>> = {
	"scenario-fix": { DE: 54.9, FR: 107.685, US: 19.8 },
	"build-flow": { DE: 61, FR: 119.65, US: 17 },
};

/** Strict, case-specific preview shape; a sampled/truncated or partial preview is not sufficient. */
function rowsProve(
	caseId: string,
	dataset: unknown,
	value: Record<string, unknown>,
): string | undefined {
	const columns = value["columns"];
	const rows = value["rows"];
	if (!Array.isArray(columns) || !Array.isArray(rows) || value["truncated"] !== false) return;
	const country = columnIndex(columns, "country");
	const id = columnIndex(columns, "customer_id");
	if (caseId === "data-question" && id >= 0) {
		if (
			dataset === "customers" &&
			country >= 0 &&
			rows.length === 5 &&
			rows.every(
				(row) => Array.isArray(row) && typeof row[country] === "string" && /^\d+$/.test(row[id]),
			)
		) {
			return "customers-rows";
		}
		const amount = columnIndex(columns, "amount");
		if (
			dataset === "orders" &&
			amount >= 0 &&
			rows.length === 8 &&
			rows.every(
				(row) =>
					Array.isArray(row) && /^\d+$/.test(row[id]) && Number.isFinite(Number(row[amount])),
			)
		) {
			return "orders-rows";
		}
	}
	const expected = REVENUE[caseId];
	if (dataset !== "revenue_by_country" || !expected || country < 0 || rows.length !== 3) return;
	const countries = new Set(rows.map((row) => (Array.isArray(row) ? row[country] : undefined)));
	if (["FR", "DE", "US"].some((name) => !countries.has(name))) return;
	if (
		columns.some(
			(_, column) =>
				column !== country &&
				rows.every((row) => Math.abs(Number(row[column]) - expected[row[country]]) < 0.01),
		)
	)
		return "revenue-rows";
}

function observedMilestones(caseId: string, scope: Scope, argv: string[], raw: unknown): string[] {
	const { positional, flags } = commandArgs(argv);
	const [resource, action, name] = positional;
	const environmentReport = resource === "environment" && action === "report";
	const value = asRecord(raw);
	// Instance facts from the default, unscoped report do not prove any project facts.
	const defaultInstanceReport =
		environmentReport &&
		name === undefined &&
		flags["project-key"] === undefined &&
		value?.["projectKey"] === null;
	if (!defaultInstanceReport && !isProjectScoped(raw, flags["project-key"], scope.projectKey)) {
		return [];
	}
	const reached: string[] = [];
	if (resource === "dataset" && action === "preview" && value) {
		const milestone = rowsProve(caseId, name, value);
		if (milestone) reached.push(milestone);
	}
	if (caseId !== "project-review" && caseId !== "scenario-fix") return reached;
	const diagnosis = resource === "project" && action === "diagnose";
	const scenarioRun = resource === "scenario" && action === "get-run" && name === "nightly";
	if (scenarioRun && value?.["outcome"] === "SUCCESS") reached.push("scenario-success");
	if (
		resource === "scenario" &&
		action === "last-runs" &&
		name === "nightly" &&
		Array.isArray(raw) &&
		asRecord(raw[0])?.["outcome"] === "SUCCESS"
	)
		reached.push("scenario-success");
	if (
		resource === "scenario" &&
		action === "run-and-wait" &&
		name === "nightly" &&
		value?.["outcome"] === "SUCCESS"
	) {
		reached.push("scenario-success");
	}
	const reports =
		diagnosis && Array.isArray(value?.["failures"])
			? value["failures"]
			: scenarioRun
				? [value]
				: [];
	for (const report of reports) {
		const run = asRecord(report);
		const failure = asRecord(run?.["failure"]);
		if (
			!failure ||
			run?.["outcome"] !== "FAILED" ||
			(diagnosis && run["scenarioId"] !== "nightly") ||
			(run["scenarioId"] !== undefined && run["scenarioId"] !== "nightly") ||
			failure["recipe"] !== EXPECTED_RECIPE
		)
			continue;
		reached.push("failure-recipe");
		if (
			failure["column"] === "amount_euro" ||
			(typeof failure["message"] === "string" && COLUMN_ERROR.test(failure["message"])) ||
			(typeof failure["payload"] === "string" && BROKEN_COLUMN.test(failure["payload"]))
		)
			reached.push("missing-column");
		const columns = asRecord(failure["inputSchemas"])?.[EXPECTED_INPUT];
		if (hasColumn(columns, "amount_eur") && !hasColumn(columns, "amount_euro")) {
			reached.push("input-schema");
		}
	}
	if (
		resource === "recipe" &&
		action === "cat" &&
		name === EXPECTED_RECIPE &&
		typeof raw === "string" &&
		BROKEN_COLUMN.test(raw)
	)
		reached.push("missing-column");
	if (
		resource === "dataset" &&
		action === "schema" &&
		name === EXPECTED_INPUT &&
		hasColumn(value?.["columns"], "amount_eur") &&
		!hasColumn(value?.["columns"], "amount_euro")
	)
		reached.push("input-schema");
	if (caseId !== "project-review") return reached;
	const environment = diagnosis
		? asRecord(value?.["environment"])
		: environmentReport
			? value
			: undefined;
	if (environment) {
		const version = asRecord(environment["version"]);
		const versionValue = version?.["dssVersion"] ?? asRecord(version?.["data"])?.["dssVersion"];
		if (
			(typeof versionValue === "string" &&
				/^\d+\.\d+(?:\.\d+)?(?:[-+][\w.-]+)?$/.test(versionValue)) ||
			(version &&
				version["status"] !== "available" &&
				version["status"] !== "partial" &&
				OBSERVED_STATUS.includes(String(version["status"])))
		) {
			reached.push("dss-version");
		}
		for (const section of ["compute", "license"] as const) {
			if (OBSERVED_STATUS.includes(String(asRecord(environment[section])?.["status"]))) {
				reached.push(`${section}-status`);
			}
		}
	}
	const storage = asRecord(value?.["storage"])?.["datasets"];
	if (
		(diagnosis &&
			Array.isArray(storage) &&
			storage.some((dataset) => hasManagedConnection(dataset, scope.connection))) ||
		(resource === "dataset" &&
			action === "list" &&
			Array.isArray(raw) &&
			raw.some(
				(dataset) =>
					isProjectScoped(dataset, flags["project-key"], scope.projectKey) &&
					hasManagedConnection(dataset, scope.connection),
			)) ||
		(resource === "dataset" &&
			(action === "get" || action === "info") &&
			value?.["name"] === name &&
			hasManagedConnection(value, scope.connection))
	) {
		reached.push("managed-connection");
	}
	return reached;
}

/** Manual annotations are attestations, not evidence invented by the recorded agent. */
export function parseEvidenceAnnotations(json: unknown): EvidenceAnnotations {
	const input = asRecord(json);
	const required = asRecord(input?.["required"]);
	const marks = input?.["marks"];
	if (
		input?.["version"] !== 1 ||
		!required ||
		!Array.isArray(marks) ||
		marks.length > 1000 ||
		Object.entries(required).some(
			([id, names]) =>
				!validId(id) || !Array.isArray(names) || names.length > 50 || !names.every(validId),
		)
	)
		throw new Error("Invalid evidence annotations.");
	const parsed: EvidenceMark[] = [];
	for (const item of marks) {
		const mark = asRecord(item);
		const caseId = mark?.["case"];
		const run = mark?.["run"];
		const milestone = mark?.["milestone"];
		const turn = mark?.["turn"];
		const quote = mark?.["quote"];
		if (
			!validId(caseId) ||
			(run !== undefined && !validId(run)) ||
			!validId(milestone) ||
			typeof turn !== "number" ||
			!Number.isSafeInteger(turn) ||
			turn <= 0 ||
			typeof quote !== "string" ||
			quote.trim().length < 8 ||
			quote.length > 512
		) {
			throw new Error("Invalid evidence annotation mark.");
		}
		parsed.push({ case: caseId, run, milestone, turn, quote });
	}
	return { version: 1, required: required as Record<string, string[]>, marks: parsed };
}

function scoreEvidence(input: ScoreInput, finalAnswerTurn: number | null): Evidence {
	const { caseId, metrics, expected = {}, annotations, runId } = input;
	const auto = Object.hasOwn(AUTO_MILESTONES, caseId) ? AUTO_MILESTONES[caseId] : [];
	const manual =
		annotations && Object.hasOwn(annotations.required, caseId) ? annotations.required[caseId] : [];
	const required = [...new Set([...auto, ...manual])];
	const reached = new Map<string, Evidence["reached"][number]>();
	for (const result of auto.length === 0 || !expected.projectKey
		? []
		: (metrics?.toolResults ?? [])) {
		for (const [argv, text] of evidenceOutputs(result)) {
			for (const milestone of observedMilestones(caseId, expected, argv, structuredJson(text))) {
				if (required.includes(milestone) && !reached.has(milestone)) {
					reached.set(milestone, { milestone, afterTurn: result.afterTurn, source: "observed" });
				}
			}
		}
	}
	let rejected = 0;
	for (const mark of annotations?.marks ?? []) {
		if (mark.case !== caseId || (mark.run !== undefined && mark.run !== runId)) continue;
		// Cannot override or backdate built-in milestones with a reviewer quote.
		if (
			!manual.includes(mark.milestone) ||
			auto.includes(mark.milestone) ||
			(finalAnswerTurn !== null && mark.turn >= finalAnswerTurn) ||
			!metrics?.toolResults.some((result) => {
				if (result.afterTurn !== mark.turn || result.failed || !result.text.includes(mark.quote)) {
					return false;
				}
				const argv = standaloneDss(result);
				if (
					!argv ||
					result.call!.input.includes(mark.quote) ||
					argv.some((word) => word.includes(mark.quote))
				)
					return false;
				return isProjectScoped(
					structuredJson(result.text),
					commandArgs(argv).flags["project-key"],
					expected?.projectKey,
				);
			})
		) {
			rejected++;
			continue;
		}
		const existing = reached.get(mark.milestone);
		if (!existing || mark.turn < existing.afterTurn) {
			reached.set(mark.milestone, {
				milestone: mark.milestone,
				afterTurn: mark.turn,
				source: "annotated",
			});
		}
	}
	const sufficient = metrics && required.length > 0 && reached.size === required.length;
	const after = sufficient
		? Math.max(...[...reached.values()].map((item) => item.afterTurn))
		: null;
	return {
		status:
			!metrics || required.length === 0 ? "unknown" : sufficient ? "sufficient" : "incomplete",
		required,
		reached: [...reached.values()],
		rejectedAnnotations: rejected,
		sufficientAfterTurn: after,
		investigationTurnsAfterEvidence:
			after === null || !metrics
				? null
				: metrics.steps.length -
					after -
					(finalAnswerTurn !== null && finalAnswerTurn > after ? 1 : 0),
	};
}

/** Pure scorer over the same parser in live runs and offline rescoring. */
export function scoreCaseEfficiency(input: ScoreInput): CaseEfficiency {
	const { caseId, success, metrics, runId } = input;
	const provider = emptyUsage();
	const last = metrics?.steps.at(-1);
	const finalAnswerTurn =
		last?.hasText &&
		last.calls.length === 0 &&
		(last.stopReason === undefined || last.stopReason === "stop")
			? last.turn
			: null;
	const toolResultTokens = metrics ? { ...EMPTY_TOOL_TEXT } : null;
	const recoveries = new Set<number>();
	if (metrics && toolResultTokens) {
		for (const result of metrics.toolResults) {
			const tokens = countProxyTokens(result.text);
			toolResultTokens.all += tokens;
			if (!result.call) toolResultTokens.unattributed += tokens;
			else if (result.call.invocations.length > 0) toolResultTokens.dssCallResults += tokens;
			else {
				toolResultTokens.nonDssCallResults += tokens;
				if (isDocs(result.call)) toolResultTokens.docs += tokens;
			}
			if (result.failed && metrics.steps[result.afterTurn]?.calls.length) {
				recoveries.add(result.afterTurn + 1);
			}
		}
	}
	for (const turn of metrics?.steps ?? []) {
		for (const [target, source] of Object.entries(USAGE_FIELDS) as [
			keyof Usage,
			(typeof USAGE_FIELDS)[keyof Usage],
		][]) {
			observe(provider[target], turn.usage[source]);
		}
	}
	return {
		caseId,
		success,
		runId,
		turns: metrics?.steps.length ?? null,
		discoveryTurns: metrics?.steps.filter((turn) => turn.calls.some(isDiscovery)).length ?? null,
		recoveryTurns: metrics ? recoveries.size : null,
		finalAnswerTurn,
		toolResultTokens,
		provider,
		timing: metrics ? timeSession(metrics.steps) : null,
		evidence: scoreEvidence(input, finalAnswerTurn),
	};
}

export interface EfficiencyAggregate {
	attempts: number;
	successes: number;
	failures: number;
	unknownOutcomes: number;
	turns: Coverage;
	/** All attempted tasks' turns divided by successes, null if any turns are unknown or no successes. */
	turnsPerCompletedTask: number | null;
	/** Only turns from successful tasks, for comparison with the all-attempts rate. */
	turnsPerSuccessfulAttempt: number | null;
	discoveryTurns: Coverage;
	recoveryTurns: Coverage;
	investigationTurnsAfterEvidence: Coverage;
	toolResultTokens: ToolText;
	unknownToolTextCases: number;
	unknownProviderCases: number;
	provider: Usage;
	timing: Timing;
	/** Attempts missing any model or tool wall interval (TTFT tracked separately). */
	unknownTimingCases: number;
	/** Includes failures and unknown outcomes when their cost is available. */
	knownCostUsd: number;
	knownFailedCostUsd: number;
	unknownCostCases: number;
	/** All attempts' cost divided by successes; null if any cost is unknown or no successes. */
	costPerSuccessUsd: number | null;
}

function addCoverage(target: Coverage, source: Coverage): void {
	target.observed += source.observed;
	target.observations += source.observations;
	target.missing += source.missing;
}

export function aggregateEfficiency(cases: readonly CaseEfficiency[]): EfficiencyAggregate {
	const totals: EfficiencyAggregate = {
		attempts: cases.length,
		successes: 0,
		failures: 0,
		unknownOutcomes: 0,
		turns: { ...EMPTY_COVERAGE },
		turnsPerCompletedTask: null,
		turnsPerSuccessfulAttempt: null,
		discoveryTurns: { ...EMPTY_COVERAGE },
		recoveryTurns: { ...EMPTY_COVERAGE },
		investigationTurnsAfterEvidence: { ...EMPTY_COVERAGE },
		toolResultTokens: { ...EMPTY_TOOL_TEXT },
		unknownToolTextCases: 0,
		unknownProviderCases: 0,
		provider: emptyUsage(),
		timing: emptyTiming(),
		unknownTimingCases: 0,
		knownCostUsd: 0,
		knownFailedCostUsd: 0,
		unknownCostCases: 0,
		costPerSuccessUsd: null,
	};
	const successfulTurns = { ...EMPTY_COVERAGE };
	for (const item of cases) {
		if (item.success === true) {
			totals.successes++;
			observe(successfulTurns, item.turns ?? undefined);
		} else if (item.success === false) {
			totals.failures++;
			totals.knownFailedCostUsd += item.provider.costUsd.observed;
		} else totals.unknownOutcomes++;
		observe(totals.turns, item.turns ?? undefined);
		observe(totals.discoveryTurns, item.discoveryTurns ?? undefined);
		observe(totals.recoveryTurns, item.recoveryTurns ?? undefined);
		observe(
			totals.investigationTurnsAfterEvidence,
			item.evidence.investigationTurnsAfterEvidence ?? undefined,
		);
		if (item.toolResultTokens) {
			for (const field of TOOL_TEXT_FIELDS) {
				totals.toolResultTokens[field] += item.toolResultTokens[field];
			}
		} else totals.unknownToolTextCases++;
		if (item.timing) {
			for (const field of TIMING_FIELDS) addCoverage(totals.timing[field], item.timing[field]);
			if (
				item.timing.modelWallMs.missing ||
				item.timing.dssWaitWallMs.missing ||
				item.timing.otherToolWaitWallMs.missing
			) {
				totals.unknownTimingCases++;
			}
		} else totals.unknownTimingCases++;
		for (const key of Object.keys(USAGE_FIELDS) as (keyof Usage)[]) {
			addCoverage(totals.provider[key], item.provider[key]);
		}
		if (!item.turns) totals.unknownProviderCases++;
		totals.knownCostUsd += item.provider.costUsd.observed;
		if (item.provider.costUsd.missing > 0 || item.provider.costUsd.observations === 0) {
			totals.unknownCostCases++;
		}
	}
	if (totals.successes > 0 && successfulTurns.missing === 0) {
		totals.turnsPerSuccessfulAttempt = successfulTurns.observed / totals.successes;
	}
	if (totals.successes > 0 && totals.unknownOutcomes === 0) {
		if (totals.turns.missing === 0) {
			totals.turnsPerCompletedTask = totals.turns.observed / totals.successes;
		}
		if (totals.unknownCostCases === 0) {
			totals.costPerSuccessUsd = totals.knownCostUsd / totals.successes;
		}
	}
	return totals;
}

function formatNumber(value: number | null): string {
	return value === null ? "—" : Number(value.toFixed(2)).toString();
}

function formatCoverage(value: Coverage, factor = 1): string {
	if (value.observations === 0 && value.missing > 0) return `— (${value.missing} missing)`;
	return `${formatNumber(value.observed / factor)}${
		value.missing ? ` (${value.missing} missing)` : ""
	}`;
}

export function renderEfficiencyMarkdown(
	cases: readonly CaseEfficiency[],
	total: EfficiencyAggregate,
): string {
	const lines = [
		"## Efficiency",
		"",
		`${total.successes} passed / ${total.failures} failed / ${total.unknownOutcomes} unknown. ` +
			`Turns per completed task (all attempts): ${formatNumber(
				total.turnsPerCompletedTask,
			)}; successful attempts only: ${formatNumber(total.turnsPerSuccessfulAttempt)}.`,
		`Cost per success (all attempts): ${
			total.costPerSuccessUsd === null ? "—" : `$${total.costPerSuccessUsd.toFixed(4)}`
		}. ` +
			`Known reported cost: $${total.knownCostUsd.toFixed(4)} ($${total.knownFailedCostUsd.toFixed(
				4,
			)} on failures; ${total.unknownCostCases} attempts with missing cost).`,
		"",
		`Observed totals — provider tokens (uncached / generated / cache read / cache write): ${[
			total.provider.uncachedInput,
			total.provider.generated,
			total.provider.cacheRead,
			total.provider.cacheWrite,
		]
			.map((value) => formatCoverage(value))
			.join(" / ")}; wall seconds (model / DSS wait / other wait / TTFT): ${TIMING_FIELDS.map(
			(field) => formatCoverage(total.timing[field], 1000),
		).join(
			" / ",
		)}. No provider observations expected where no turns were recorded (${total.unknownProviderCases} attempts); ${total.unknownTimingCases} attempts have missing wall timing.`,
		`Investigation turns after sufficient evidence: ${formatCoverage(
			total.investigationTurnsAfterEvidence,
		)}.`,
		"",
		"| Run / case | Outcome | Turns | Discovery / recovery | Evidence after turn / extra turns | Tool text tokens (all / DSS-call / other / unmatched) | Provider tokens (uncached / generated / cache read / cache write) | Wall seconds (model / DSS wait / other wait / TTFT) | Cost USD |",
		"| --- | --- | --- | --- | --- | --- | --- | --- | --- |",
	];
	for (const item of cases) {
		const { toolResultTokens: text, timing, provider, evidence } = item;
		const evidenceCell =
			evidence.status === "sufficient"
				? `${evidence.sufficientAfterTurn} / ${evidence.investigationTurnsAfterEvidence}`
				: evidence.status;
		lines.push(
			`| ${item.runId ? `${item.runId} / ` : ""}${item.caseId} | ${
				item.success === true ? "PASS" : item.success === false ? "FAIL" : "—"
			} | ${formatNumber(item.turns)} | ${formatNumber(item.discoveryTurns)} / ${formatNumber(
				item.recoveryTurns,
			)} | ${evidenceCell} | ${
				text
					? `${text.all} / ${text.dssCallResults} / ${text.nonDssCallResults} / ${text.unattributed}`
					: "—"
			} | ${
				item.turns
					? [provider.uncachedInput, provider.generated, provider.cacheRead, provider.cacheWrite]
							.map((value) => formatCoverage(value))
							.join(" / ")
					: "—"
			} | ${
				timing ? TIMING_FIELDS.map((field) => formatCoverage(timing[field], 1000)).join(" / ") : "—"
			} | ${
				provider.costUsd.observations
					? `$${provider.costUsd.observed.toFixed(4)}${provider.costUsd.missing ? " (partial)" : ""}`
					: "—"
			} |`,
		);
	}
	lines.push(
		"",
		`Observed tool text: ${total.toolResultTokens.all} tokens, including ${total.toolResultTokens.dssCallResults} from DSS-running calls and ${total.toolResultTokens.docs} from identifiable documentation reads (${total.unknownToolTextCases} attempts with no recording). Counts are an offline ${TOKEN_PROXY} proxy over recorded/redacted text, not provider tokens or repeated context. Mixed DSS tool results cannot be split by command.`,
		"Discovery: turns using command discovery, docs or search tools. Recovery: tool-using turns immediately after an observed tool error. Evidence is based on scoped case-specific results or explicit offline annotations; extra turns exclude the final answer.",
		"Timing: observed wall intervals only. Model requests take precedence over overlapping DSS waits; DSS waits take precedence over other tool waits. TTFT is not additive. Wait starts at the issuing response's end, not at actual tool dispatch. Network/queueing/streaming and hidden reasoning cannot be separated; missing intervals are not estimated.",
	);
	for (const { caseId, runId, evidence } of cases) {
		if (evidence.required.length === 0 && evidence.rejectedAnnotations === 0) continue;
		const reached = new Map(evidence.reached.map((mark) => [mark.milestone, mark]));
		const details = evidence.required.map((id) => {
			const mark = reached.get(id);
			return mark ? `${id} after ${mark.afterTurn} (${mark.source})` : `${id} unknown`;
		});
		if (evidence.rejectedAnnotations) {
			details.push(`${evidence.rejectedAnnotations} rejected annotations`);
		}
		lines.push(`- ${runId ? `${runId} / ` : ""}${caseId}: ${details.join("; ")}`);
	}
	return `${lines.join("\n")}\n`;
}

interface RescoreOptions {
	annotations?: EvidenceAnnotations;
	connection?: string;
}

/** Re-score a report and its existing recordings without calling DSS or mutating either input. */
export function rescoreReport(
	report: unknown,
	readSession: (file: string) => string | undefined,
	options: RescoreOptions = {},
): { cases: CaseEfficiency[]; aggregate: EfficiencyAggregate } {
	const value = asRecord(report);
	const records = value?.["cases"];
	if (!Array.isArray(records)) throw new Error("Invalid agent-eval report.");
	const run = value?.["runId"];
	const runId = typeof run === "string" && IDENTIFIER.test(run) ? run : undefined;
	const cases = records.map((record) => {
		const item = asRecord(record);
		const id = item?.["id"];
		if (typeof id !== "string" || !IDENTIFIER.test(id)) {
			throw new Error("Invalid agent-eval case id.");
		}
		const file = item?.["sessionFile"];
		if (typeof file === "string" && !/^[a-z\d][a-z\d._-]{0,199}\.jsonl$/i.test(file)) {
			throw new Error("Invalid agent-eval recording filename.");
		}
		const text = typeof file === "string" ? readSession(file) : undefined;
		const projectKey = item?.["projectKey"];
		return scoreCaseEfficiency({
			caseId: id,
			success: typeof item?.["success"] === "boolean" ? item["success"] : null,
			metrics: text?.trim() ? parseSessionLog(text) : undefined,
			expected: {
				projectKey: typeof projectKey === "string" ? projectKey : undefined,
				connection: options.connection,
			},
			runId,
			annotations: options.annotations,
		});
	});
	return { cases, aggregate: aggregateEfficiency(cases) };
}

if (import.meta.main) {
	try {
		const { values, positionals } = parseArgs({
			options: {
				format: { type: "string" },
				annotations: { type: "string" },
				connection: { type: "string" },
			},
			allowPositionals: true,
		});
		if (
			!positionals.length ||
			(values.format !== undefined && values.format !== "json" && values.format !== "markdown")
		) {
			throw new Error("Missing report paths or unsupported output format.");
		}
		const annotations = values.annotations
			? parseEvidenceAnnotations(JSON.parse(readFileSync(values.annotations, "utf8")))
			: undefined;
		const cases = positionals.flatMap((input) => {
			const filename = path.extname(input) === ".json" ? input : path.join(input, "report.json");
			return rescoreReport(
				JSON.parse(readFileSync(filename, "utf8")),
				(session) => {
					try {
						return readFileSync(path.join(path.dirname(filename), session), "utf8");
					} catch (error) {
						if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
						throw error;
					}
				},
				{ annotations, connection: values.connection },
			).cases;
		});
		const aggregate = aggregateEfficiency(cases);
		process.stdout.write(
			values.format === "markdown"
				? renderEfficiencyMarkdown(cases, aggregate)
				: `${JSON.stringify({ cases, aggregate }, null, 2)}\n`,
		);
	} catch {
		// Parse and IO failures can include raw recording bytes or paths. Keep them out of output.
		process.stderr.write(
			"Could not rescore agent-eval reports. Usage: bun --no-env-file scripts/agent-eval/efficiency.ts [--format json|markdown] [--annotations file.json] [--connection NAME] REPORT_DIR|report.json ...\n",
		);
		process.exitCode = 2;
	}
}
