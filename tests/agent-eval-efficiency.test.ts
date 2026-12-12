import { describe, expect, it, } from "bun:test";

import {
	aggregateEfficiency,
	parseEvidenceAnnotations,
	renderEfficiencyMarkdown,
	rescoreReport,
	scoreCaseEfficiency,
} from "../scripts/agent-eval/efficiency.js";
import { parseSessionLog, } from "../scripts/agent-eval/session-log.js";

const scope = { projectKey: "P1", connection: "dss-managed", };
const call = (id: string, command: string,) => ({
	type: "toolCall",
	name: "bash",
	id,
	arguments: { command, },
});
const text = (value: string,) => ({ type: "text", text: value, });
const assistant = (content: unknown[], fields: Record<string, unknown> = {},) => ({
	role: "assistant",
	content,
	...fields,
});
const result = (toolCallId: string, value: string, fields: Record<string, unknown> = {},) => ({
	role: "toolResult",
	toolCallId,
	content: [text(value,),],
	...fields,
});
const log = (...messages: unknown[]) =>
	messages.map(message => JSON.stringify({ type: "message", message, },),).join("\n",);
const preview = (id: string, dataset: string,) =>
	call(id, `dss dataset preview ${dataset} --project-key P1`,);
const peer = (id: string, success?: boolean,) => ({
	id,
	success,
	projectKey: "P1",
	sessionFile: `${id}.session.jsonl`,
});
const recording = (...costs: number[]) =>
	log(...costs.map(total => assistant([], { usage: { cost: { total, }, }, },),),);
const score = (caseId: string, ...messages: unknown[]) => scoreCaseEfficiency({
	caseId,
	metrics: parseSessionLog(log(...messages,),),
	success: true,
	expected: scope,
},);

const FAILURE = {
	scenarioId: "nightly",
	outcome: "FAILED",
	failure: {
		recipe: "python_revenue_by_country",
		message: "KeyError: 'amount_euro'",
		inputSchemas: { orders_joined: [{ name: "amount_eur", type: "double", },], },
	},
};
const DIAGNOSE = {
	projectKey: "P1",
	failures: [FAILURE,],
	storage: { datasets: [{ name: "orders_joined", managed: true, connection: "dss-managed", },], },
	environment: {
		version: { dssVersion: "15.0.1", status: "available", },
		compute: { status: "permission_denied", },
		license: { status: "not_available", },
	},
};

const DIAGNOSE_CALL = "dss project diagnose --project-key P1";
const ANSWER = assistant([text("Answer",),], { stopReason: "stop", },);

describe("agent eval efficiency", () => {
	it("counts tool text only once, including local jq, grep, docs, and literal reserved-token strings", () => {
		const item = score(
			"data-question",
			assistant([
				call("dss", "dss dataset preview orders --project-key P1 | jq .rows",),
				call("jq", "jq .rows data.json",),
				{
					type: "toolCall",
					name: "read",
					id: "doc",
					arguments: { path: ".omp/skills/dataiku-dss/SKILL.md:1-5", },
				},
				{
					type: "toolCall",
					name: "grep",
					id: "search",
					arguments: { path: "data.json", pattern: "fake.md", },
				},
			], {
				usage: { input: 20, output: 4, cacheRead: 120, cacheWrite: 10, cost: { total: 0.02, }, },
			},),
			result("dss", "hello world",),
			result("doc", "documentation",),
			result("jq", "", {
				content: [text("hello world",), text("<|endoftext|>",), {
					type: "image",
					data: "must not count",
				},],
			},),
			result("search", "foo",),
			result("unmatched", "", { content: "bar", toolName: "eval", },),
			ANSWER,
		);
		expect(item.toolResultTokens,).toEqual({
			encoding: "o200k_base",
			all: 15,
			dssCallResults: 2,
			nonDssCallResults: 12,
			docs: 1,
			unattributed: 1,
		},);
		expect(item.turns,).toBe(2,);
		expect(item.discoveryTurns,).toBe(1,);
		expect(item.provider,).toMatchObject({
			uncachedInput: { observed: 20, observations: 1, missing: 1, },
			generated: { observed: 4, missing: 1, },
			cacheRead: { observed: 120, missing: 1, },
			cacheWrite: { observed: 10, missing: 1, },
		},);
	});

	it("unions tool intervals across concurrent calls and separates wall time from hidden reasoning", () => {
		const item = score(
			"scenario-fix",
			assistant([
				call("a", "dss scenario get-run nightly",),
				call("b", "dss environment report",),
				call("c", "jq . file.json",),
				call("missing", "dss project get",),
			], { timestamp: 1000, completedAt: 1100, duration: 123, ttft: 20, },),
			result("b", "{}", { timestamp: 1350, },),
			result("c", "{}", { timestamp: 1500, },),
			assistant([call("early", "dss job get job1",),], { timestamp: 1300, duration: 100, ttft: 50, },),
			result("early", "{}", { timestamp: 1350, },),
			result("a", "{}", { timestamp: 1450, },),
			assistant([], { completedAt: "1970-01-01T00:00:01.600Z", duration: 50, },),
			assistant([], { timestamp: 1700, },),
			assistant([], { timestamp: 1900, completedAt: 1850, },),
		);
		expect(item.timing,).toEqual({
			modelWallMs: { observed: 250, observations: 3, missing: 2, },
			dssWaitWallMs: { observed: 250, observations: 3, missing: 1, },
			otherToolWaitWallMs: { observed: 50, observations: 1, missing: 0, },
			firstTokenWallMs: { observed: 70, observations: 2, missing: 3, },
			serverReasoningMs: null,
		},);
	});

	it("keeps missing timing unknown and does not infer a request interval from the outer recording clock", () => {
		const item = scoreCaseEfficiency({
			caseId: "project-review",
			success: false,
			metrics: parseSessionLog([
				JSON.stringify({
					type: "message",
					timestamp: "2026-01-01T00:00:01Z",
					message: assistant([call("d", DIAGNOSE_CALL,),],),
				},),
				JSON.stringify({
					type: "message",
					timestamp: "2026-01-01T00:00:08Z",
					message: result("d", "{}",),
				},),
			].join("\n",),),
		},);
		expect(item.timing?.modelWallMs,).toEqual({ observed: 0, observations: 0, missing: 1, },);
		expect(item.timing?.dssWaitWallMs,).toEqual({ observed: 0, observations: 0, missing: 1, },);
		expect(renderEfficiencyMarkdown([item,], aggregateEfficiency([item,],),),).toContain(
			"— (1 missing) / — (1 missing)",
		);
	});

	it("attributes help/contract discovery and recovery using tool results, once per turn", () => {
		const item = score(
			"project-review",
			assistant([call("help1", "dss recipe --help",), call("help2", "dss recipe set-payload -h",),],),
			result("help1", "help",),
			result("help2", "help",),
			assistant([call("registry", "dss agent contract --fields commands.actions.project",),],),
			result("registry", "contract",),
			assistant([call("flag", "dss recipe cat -- --help",), call("local", "jq . missing.json",),],),
			result("flag", '{"type":"error","error":"not found","code":"not_found","exitCode":2}',),
			result("local", "missing", { isError: true, },),
			assistant([call("retry", DIAGNOSE_CALL,),],),
			result("retry", "bad", { isError: true, },),
			ANSWER,
		);
		expect(item.discoveryTurns,).toBe(2,);
		expect(item.recoveryTurns,).toBe(1,);
		expect(item.finalAnswerTurn,).toBe(5,);
	});

	it("recognizes sufficient scoped review evidence and excludes the final answer turn", () => {
		const item = score(
			"project-review",
			assistant([call("diagnose", DIAGNOSE_CALL,),],),
			result("diagnose", `${JSON.stringify(DIAGNOSE,)}\n\n[took 4.12s]`,),
			assistant([call("extra", "dss project doctor --project-key P1",),],),
			result("extra", "{}",),
			ANSWER,
		);
		expect(item.evidence,).toMatchObject({
			status: "sufficient",
			sufficientAfterTurn: 1,
			investigationTurnsAfterEvidence: 1,
		},);
		expect(item.evidence.reached.map(mark => mark.milestone,),).toEqual([
			"failure-recipe",
			"missing-column",
			"input-schema",
			"dss-version",
			"compute-status",
			"license-status",
			"managed-connection",
		],);
	});

	it("combines the old scoped scenario, schema, dataset and environment commands", () => {
		const item = score(
			"project-review",
			assistant([call("run", "dss scenario get-run nightly --project-key P1",),],),
			result(
				"run",
				JSON.stringify({ ...FAILURE, failure: { ...FAILURE.failure, inputSchemas: {}, }, },),
			),
			assistant([
				call("schema", "dss dataset schema orders_joined --project-key P1",),
				call("get", "dss dataset get orders_joined --project-key P1",),
			],),
			result("schema", '{"columns":[{"name":"amount_eur","type":"double"}]}',),
			result("get", '{"name":"orders_joined","managed":true,"params":{"connection":"dss-managed"}}',),
			assistant([call("env", "dss environment report --project-key P1",),],),
			result(
				"env",
				'{"projectKey":"P1","version":{"status":"unknown"},"compute":{"status":"permission_denied"},"license":{"status":"permission_denied"}}',
			),
			ANSWER,
		);
		expect(item.evidence,).toMatchObject({
			status: "sufficient",
			sufficientAfterTurn: 3,
			investigationTurnsAfterEvidence: 0,
		},);
	});

	it("matches exact staged shell boundaries and preserves complete outputs before a truncated tail", () => {
		const item = score(
			"project-review",
			assistant([call("env", 'dss doctor; echo "EXIT=$?"; dss environment report',),],),
			result(
				"env",
				`{"healthy":true}\nEXIT=0\n${
					JSON.stringify({ projectKey: null, ...DIAGNOSE.environment, },)
				}\n\nWall time: 2.83 seconds`,
			),
			assistant([
				call(
					"lists",
					'dss project doctor --project-key P1; echo "---DATASETS---"; dss dataset list --project-key P1; echo "---RECIPES---"; dss recipe list --project-key P1',
				),
			],),
			result(
				"lists",
				`{}\n---DATASETS---\n${JSON.stringify(DIAGNOSE.storage.datasets,)}\n---RECIPES---\n[{`,
			),
			assistant([
				call(
					"run",
					'dss scenario get-run nightly RUN --project-key P1; echo "---LOG---"; dss scenario log nightly RUN --project-key P1',
				),
			],),
			result("run", `${JSON.stringify(FAILURE,)}\n---LOG---\n[truncated incomplete log`, {
				isError: true,
			},),
			assistant([call("follow-up", "dss project doctor --project-key P1",),],),
			ANSWER,
		);
		expect(item.evidence,).toMatchObject({
			status: "sufficient",
			sufficientAfterTurn: 3,
			investigationTurnsAfterEvidence: 1,
			reached: [
				{ milestone: "dss-version", afterTurn: 1, },
				{ milestone: "compute-status", afterTurn: 1, },
				{ milestone: "license-status", afterTurn: 1, },
				{ milestone: "managed-connection", afterTurn: 2, },
				{ milestone: "failure-recipe", afterTurn: 3, },
				{ milestone: "missing-column", afterTurn: 3, },
				{ milestone: "input-schema", afterTurn: 3, },
			],
		},);
	});

	it("accepts complete scoped JSON through a terminal head, but never a fragment or file operand", () => {
		const full = JSON.stringify(DIAGNOSE,);
		const versionAndReport =
			`dss --version 2>&1 | head -30; echo "---"; ${DIAGNOSE_CALL} 2>&1 | head -200`;
		for (
			const [command, output, expected,] of [
				[versionAndReport, `{}\n---\n${full}\n\nWall time: 4.12 seconds`, "sufficient",],
				[`${DIAGNOSE_CALL} | head -n 50`, full, "sufficient",],
				[versionAndReport, `{}\n---\n${full.slice(0, -1,)}`, "incomplete",],
				[`${DIAGNOSE_CALL} | head -40 other.json`, full, "incomplete",],
				[`${DIAGNOSE_CALL} | jq . | head -n 2`, full, "incomplete",],
				[`${DIAGNOSE_CALL} | head -30; echo 'other'`, full, "incomplete",],
			] as const
		) {
			const item = score(
				"project-review",
				assistant([call("r", command,),],),
				result("r", output,),
				ANSWER,
			);
			expect(item.evidence.status, command,).toBe(expected,);
		}
	});

	it("rejects duplicated, missing and out-of-order boundaries, and a different env target", () => {
		const environment = JSON.stringify({ projectKey: null, ...DIAGNOSE.environment, },);
		const diagnose = JSON.stringify(DIAGNOSE,);
		const command =
			`${DIAGNOSE_CALL}; echo "---ONE---"; dss project doctor; echo "---TWO---"; dss environment report`;
		for (
			const [input, output,] of [
				[command, `${diagnose}\n---TWO---\n{}\n---ONE---\n${environment}`,],
				[command, `${diagnose}\n---ONE---\n{}\n---ONE---\n---TWO---\n${environment}`,],
				[command, `${diagnose}\n${environment}`,],
				['dss doctor; echo "EXIT=$?"; dss environment report', `{}\nEXIT=1\n${environment}`,],
				["dss environment report --url https://other.example", environment,],
				["dss environment report --project-key OTHER", environment,],
				["dss environment report", JSON.stringify({ projectKey: "OTHER", ...DIAGNOSE.environment, },),],
				[`dss project doctor; echo '${diagnose}'; ${DIAGNOSE_CALL}`, diagnose,],
			] as const
		) {
			const item = score(
				"project-review",
				assistant([call("d", input,),],),
				result("d", output,),
				ANSWER,
			);
			expect(item.evidence.reached,).toEqual([],);
		}
	});

	it("does not assume evidence from wrong objects, wrong project, help, pipes, or opaque output", () => {
		const cases = [
			[`${DIAGNOSE_CALL} --help`, JSON.stringify(DIAGNOSE,),],
			[`${DIAGNOSE_CALL} | jq .`, JSON.stringify(DIAGNOSE,),],
			[`${DIAGNOSE_CALL}\necho 'string'`, JSON.stringify(DIAGNOSE,),],
			[DIAGNOSE_CALL, `prefix ${JSON.stringify(DIAGNOSE,)}`,],
			[DIAGNOSE_CALL, JSON.stringify({ ...DIAGNOSE, projectKey: "OTHER", },),],
		];
		for (const [command, output,] of cases) {
			const item = score(
				"project-review",
				assistant([call("d", command,),],),
				result("d", output,),
				ANSWER,
			);
			expect(item.evidence.status,).toBe("incomplete",);
			expect(item.evidence.reached,).toEqual([],);
		}
		const wrong = {
			...DIAGNOSE,
			failures: [{ ...FAILURE, failure: { ...FAILURE.failure, recipe: "other_recipe", }, },],
			storage: { datasets: [{ name: "orders_joined", managed: true, connection: "unrelated", },], },
			environment: {
				...DIAGNOSE.environment,
				version: { status: "available", },
				compute: { status: "skipped", },
			},
		};
		const item = score(
			"project-review",
			assistant([call("d", DIAGNOSE_CALL,),],),
			result("d", JSON.stringify(wrong,),),
			ANSWER,
		);
		expect(item.evidence.reached.map(mark => mark.milestone,),).toEqual(["license-status",],);
	});

	it("accepts reviewer attestations for an unmapped case without printing quotes, and rejects fabricated milestones", () => {
		const quote = "private result receipt";
		const marks = [
			{ case: "business-project", milestone: "verified-dataset", turn: 1, quote, }, // Echo, not a DSS result.
			{ case: "business-project", milestone: "verified-dataset", turn: 2, quote: "echoed_field", }, // In argv.
			{ case: "business-project", milestone: "imagined", turn: 2, quote, },
			{ case: "business-project", milestone: "verified-dataset", turn: 3, quote, }, // Final answer.
			{ case: "business-project", milestone: "verified-dataset", turn: 2, quote, run: "r1", },
		];
		const annotations = parseEvidenceAnnotations({
			version: 1,
			required: { "business-project": ["verified-dataset",], },
			marks,
		},);
		const metrics = parseSessionLog(log(
			assistant([call("echo", `echo '${quote}'`,),],),
			result("echo", quote,),
			assistant([
				call("authoritative", "dss dataset get orders --project-key P1 --fields echoed_field",),
			],),
			result("authoritative", JSON.stringify({ echoed_field: quote, },),),
			ANSWER,
		),);
		const item = scoreCaseEfficiency({
			caseId: "business-project",
			runId: "r1",
			metrics,
			success: true,
			annotations,
			expected: scope,
		},);
		expect(item.evidence,).toEqual({
			status: "sufficient",
			required: ["verified-dataset",],
			reached: [{ milestone: "verified-dataset", afterTurn: 2, source: "annotated", },],
			rejectedAnnotations: 4,
			sufficientAfterTurn: 2,
			investigationTurnsAfterEvidence: 0,
		},);
		expect(JSON.stringify(item,),).not.toContain(quote,);
		expect(renderEfficiencyMarkdown([item,], aggregateEfficiency([item,],),),).not.toContain(quote,);
	});

	it("does not let annotations override automatic milestones", () => {
		const metrics = parseSessionLog(
			log(
				assistant([call("d", DIAGNOSE_CALL,),],),
				result("d", '{"projectKey":"P1","status":"healthy"}',),
				ANSWER,
			),
		);
		const annotations = parseEvidenceAnnotations({
			version: 1,
			required: { "project-review": ["failure-recipe",], },
			marks: [
				{ case: "project-review", milestone: "failure-recipe", turn: 1, quote: '"status":"healthy"', },
			],
		},);
		const item = scoreCaseEfficiency({
			caseId: "project-review",
			success: false,
			metrics,
			expected: scope,
			annotations,
		},);
		expect(item.evidence,).toMatchObject({
			status: "incomplete",
			reached: [],
			rejectedAnnotations: 1,
		},);
	});

	it("requires an untruncated preview of the requested datasets and expected revenue rows", () => {
		const revenue = {
			columns: [{ name: "country", }, { name: "sum", },],
			rows: [["FR", "119.65",], ["DE", "61",], ["US", "17",],],
		};
		const item = score(
			"build-flow",
			assistant([preview("wrong", "customers",), preview("short", "revenue_by_country",),],),
			result("wrong", JSON.stringify({ ...revenue, truncated: false, },),),
			result("short", JSON.stringify({ ...revenue, truncated: true, },),),
			assistant([preview("right", "revenue_by_country",),],),
			result("right", JSON.stringify({ ...revenue, truncated: false, },),),
			ANSWER,
		);
		expect(item.evidence,).toMatchObject({
			status: "sufficient",
			sufficientAfterTurn: 2,
			investigationTurnsAfterEvidence: 0,
		},);
	});

	it("rescoring aggregates attempts, failures and missing costs without altering legacy reports", () => {
		const older = { runId: "one", cases: [peer("project-review", true,),], };
		const other = { runId: "two", cases: [peer("scenario-fix", false,),], };
		const snapshot = JSON.stringify([older, other,],);
		const [pass,] = rescoreReport(older, () => recording(0.125,),).cases;
		const [fail,] = rescoreReport(other, () => recording(0.25, 0.125,),).cases;
		expect(fail?.runId,).toBe("two",);
		expect(aggregateEfficiency([pass, fail,],),).toMatchObject({
			attempts: 2,
			successes: 1,
			failures: 1,
			turnsPerCompletedTask: 3,
			turnsPerSuccessfulAttempt: 1,
			costPerSuccessUsd: 0.5,
			knownFailedCostUsd: 0.375,
			unknownCostCases: 0,
		},);
		expect(aggregateEfficiency([fail,],),).toMatchObject({
			successes: 0,
			costPerSuccessUsd: null,
			turnsPerCompletedTask: null,
			knownFailedCostUsd: 0.375,
		},);
		const { aggregate, } = rescoreReport({
			cases: [peer("missing",), peer("scenario-fix", false,),],
		}, name => name.startsWith("scenario-fix",) ? log(assistant([],),) : undefined,);
		expect(aggregate,).toMatchObject({
			unknownOutcomes: 1,
			unknownCostCases: 2,
			unknownTimingCases: 2,
			unknownToolTextCases: 1,
			costPerSuccessUsd: null,
		},);
		expect(JSON.stringify([older, other,],),).toBe(snapshot,);
	});
});
