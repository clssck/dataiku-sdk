import { describe, expect, it, } from "bun:test";
import { cliEnv, dss, dssFailure, sendJson, withCliServer, } from "./_harness.js";

const ROOT = "/public/api/projects/TEST/scenarios";
const PARENT = "PARENT_CONTROL";
const CHILD = "NESTED_NOTEBOOK";
const PARENT_RUN = "2026-12-12-21-40-58-123";
const CHILD_RUN = "2026-12-12-21-41-09-456";
const PARENT_PATH = `${ROOT}/${PARENT}/${PARENT_RUN}/`;
const CHILD_PATH = `${ROOT}/${CHILD}/${CHILD_RUN}/`;
const SECRET = "loopback-only-test-key";
const INTERNAL = "private-cell-source-and-environment";
const LOG_SECRET = "private-run-directory";
const FAILED = { outcome: "FAILED", };
const CAUSE = {
	errorType: "OperationalError",
	message: "OperationalError: no such column: no_such_n",
};
const parentLog = [
	"dss",
	"scenario",
	"log",
	PARENT,
	PARENT_RUN,
	"--step-id",
	"launch",
	"--project-key",
	"TEST",
];
const childLookup = ["dss", "scenario", "get-run", CHILD, CHILD_RUN, "--project-key", "TEST",];
const childHistory = [
	"dss",
	"scenario",
	"last-runs",
	CHILD,
	"--limit",
	"5",
	"--project-key",
	"TEST",
];

const scriptPath = (runId: string, project = "TEST", scenario = CHILD,) =>
	`/data/${LOG_SECRET}/scenarios/${project}/${scenario}/${runId}/runner/script.py`;
const executing = (runId = CHILD_RUN, project = "TEST", scenario = CHILD,) =>
	`2026-12-12 21:41:09,456  INFO [Child] Executing: /usr/bin/python : /usr/bin/python -u ${
		scriptPath(runId, project, scenario,)
	}`;
const target = { type: "SCENARIO", projectKey: "TEST", scenarioId: CHILD, };

function parentReport(item: Record<string, unknown> = {}, result = FAILED,) {
	return {
		scenarioRun: { runId: PARENT_RUN, scenario: { id: PARENT, projectKey: "TEST", }, result, },
		stepRuns: [{
			step: {
				id: "launch",
				type: "run_scenario",
				params: { projectKey: "TEST", scenarioId: CHILD, },
			},
			result,
			additionalReportItems: [{
				type: "SCENARIO_DONE",
				target,
				outcome: result.outcome,
				logTail: { lines: [executing(), `  File "${scriptPath(CHILD_RUN,)}", line 3, in <module>`,], },
				...item,
			},],
		},],
	};
}

const notebookError =
	`Notebook execution failed\n${`cell and output: ${INTERNAL}\n`.repeat(240,)}\n`
	+ `\u001b[31mOperationalError\u001b[39m: no such column: no_such_n\n`
	+ `DatabaseError: Execution failed on sql 'SELECT no_such_n /* ${SECRET} */': no such column: no_such_n\n`;

function childReport(message = notebookError,) {
	return {
		scenarioRun: { runId: CHILD_RUN, scenario: { id: CHILD, projectKey: "TEST", }, result: FAILED, },
		stepRuns: [{
			step: { id: "notebook", type: "create_jupyter_export", params: { notebookId: "TrialChecks", }, },
			result: { ...FAILED, thrown: { message, }, },
			additionalReportItems: [{
				type: "CREATED_JUPYTER_EXPORT",
				target: { type: "JUPYTER_NOTEBOOK", projectKey: "TEST", notebookId: "TrialChecks", },
				outcome: "FAILED",
				thrown: { clazz: "java.io.IOException", message, stack: INTERNAL, },
				logTail: { lines: [INTERNAL,], },
			},],
		},],
	};
}

interface Response {
	body: unknown;
	status?: number;
}

function scenarioServer(
	responses: Record<string, Response>,
	run: (env: NodeJS.ProcessEnv, requests: string[],) => Promise<void>,
) {
	const requests: string[] = [];
	return withCliServer((req, res,) => {
		const request = `${req.method} ${req.url}`;
		requests.push(request,);
		const response = responses[request];
		sendJson(
			res,
			response?.body ?? { message: `token=${LOG_SECRET}`, },
			response?.status ?? (response ? 200 : 404),
		);
	}, (url,) => run({ ...cliEnv(url,), DATAIKU_API_KEY: SECRET, }, requests,),);
}

const project = ["--project-key", "TEST",];
const getParent = ["scenario", "get-run", PARENT, PARENT_RUN, ...project,];
const getChild = ["scenario", "get-run", CHILD, CHILD_RUN, ...project,];

describe("nested scenario and notebook failures", () => {
	it("reads the exact child from the DSS 15 report and shows only the notebook cause", async () => {
		await scenarioServer({
			[`GET ${PARENT_PATH}`]: { body: parentReport(), },
			[`GET ${CHILD_PATH}`]: { body: childReport(), },
		}, async (env, requests,) => {
			const { stdout, } = await dss(getParent, { env, },);
			expect(JSON.parse(stdout,),).toMatchObject({
				failure: {
					stepId: "launch",
					...CAUSE,
					childRun: {
						scenarioId: CHILD,
						projectKey: "TEST",
						runId: CHILD_RUN,
						failure: { stepId: "notebook", notebook: "TrialChecks", ...CAUSE, },
					},
				},
				next: [["dss", "notebook", "get-jupyter", "TrialChecks", ...project,],],
			},);
			for (const hidden of [INTERNAL, LOG_SECRET, SECRET, "Traceback", "logTail",]) {
				expect(stdout,).not.toContain(hidden,);
			}
			expect(requests,).toEqual([`GET ${PARENT_PATH}`, `GET ${CHILD_PATH}`,],);
			requests.length = 0;
			const direct = await dss(getChild, { env, },);
			expect(JSON.parse(direct.stdout,).failure,).toMatchObject({
				notebook: "TrialChecks",
				...CAUSE,
			},);
			expect(direct.stdout,).not.toContain(INTERNAL,);
			expect(requests,).toEqual([`GET ${CHILD_PATH}`,],);
		},);
	});

	it("redacts the batch client's key in child details and failed wait results", async () => {
		const fire = `${ROOT}/${PARENT}/run/`;
		const poll = `${ROOT}/${PARENT}/get-run-for-trigger?triggerId=manual&triggerRunId=fire`;
		await scenarioServer({
			[`POST ${fire}`]: { body: { trigger: { id: "manual", }, runId: "fire", }, },
			[`GET ${poll}`]: { body: { scenarioRun: parentReport().scenarioRun, }, },
			[`GET ${PARENT_PATH}`]: { body: parentReport(), },
			[`GET ${CHILD_PATH}`]: { body: childReport(`ValueError: refused ${SECRET}`,), },
		}, async (env, requests,) => {
			const steps = [
				["scenario", "get-run", PARENT, PARENT_RUN,],
				["scenario", "run", PARENT, "--wait",],
			];
			const { stdout, stderr, code, } = await dssFailure([
				"batch",
				"--url",
				String(env.DATAIKU_URL,),
				"--api-key",
				` ${SECRET} `,
				...project,
				"--data",
				JSON.stringify(steps,),
			], { env: { ...env, DATAIKU_API_KEY: "unused-env-key", }, },);
			expect(code,).toBe(4,);
			const [read, wait,] = JSON.parse(stdout,).steps;
			for (const result of [read.result, wait.error.details.result,]) {
				expect(result.failure.childRun.failure.message,).toBe("ValueError: refused [redacted]",);
			}
			expect(stdout + stderr,).not.toContain(SECRET,);
			expect(requests.filter((request,) => request === `POST ${fire}`,),).toHaveLength(1,);
		},);
	});

	for (const command of [["run-and-wait", PARENT,], ["run", PARENT, "--wait",],]) {
		it(`preserves the failed exit code and surfaces the child cause for ${command[0]}`, async () => {
			const fire = `${ROOT}/${PARENT}/run/`;
			const poll = `${ROOT}/${PARENT}/get-run-for-trigger?triggerId=manual&triggerRunId=fire`;
			await scenarioServer({
				[`POST ${fire}`]: { body: { trigger: { id: "manual", }, runId: "fire", }, },
				[`GET ${poll}`]: { body: { scenarioRun: parentReport().scenarioRun, }, },
				[`GET ${PARENT_PATH}`]: { body: parentReport(), },
				[`GET ${CHILD_PATH}`]: { body: childReport(), },
			}, async (env, requests,) => {
				const { code, stdout, } = await dssFailure(["scenario", ...command, ...project,], { env, },);
				expect(code,).toBe(4,);
				expect(JSON.parse(stdout,).details.result,).toMatchObject({
					runId: PARENT_RUN,
					failure: { ...CAUSE, childRun: { runId: CHILD_RUN, }, },
				},);
				expect(requests,).toEqual([
					`POST ${fire}`,
					`GET ${poll}`,
					`GET ${PARENT_PATH}`,
					`GET ${PARENT_PATH}`,
					`GET ${CHILD_PATH}`,
				],);
			},);
		});
	}

	it.each(
		[
			["missing", {},],
			["printed path", { lines: [`not a DSS execution: ${scriptPath(CHILD_RUN,)}`,], },],
			["unrelated target", { lines: [executing(CHILD_RUN, "OTHER",),], },],
			["ambiguous logs", { lines: [executing(), executing("2026-12-12-21-41-09-789",),], },],
			["too many lines", { lines: [executing(), ...Array<string>(200,).fill("noise",),], },],
			["overlong line", { lines: [executing(), "x".repeat(4_097,),], },],
		] as const,
	)("does not guess a child run from %s", async (_kind, logTail,) => {
		await scenarioServer(
			{ [`GET ${PARENT_PATH}`]: { body: parentReport({ logTail, },), }, },
			async (env, requests,) => {
				const { stdout, } = await dss(getParent, { env, },);
				const output = JSON.parse(stdout,);
				expect(output.failure.childRun,).toEqual({ scenarioId: CHILD, projectKey: "TEST", },);
				expect(output.next,).toEqual([childHistory, parentLog,],);
				expect(stdout,).not.toContain(LOG_SECRET,);
				expect(requests,).toEqual([`GET ${PARENT_PATH}`,],);
			},
		);
	},);

	it.each(
		[
			["unsafe run id", { runId: "../intrusion", }, [childHistory, parentLog,],],
			["conflicting exact ids", { runId: CHILD_RUN, scenarioRunId: "different-run", }, [
				childHistory,
				parentLog,
			],],
			["unsafe scenario", { target: { ...target, scenarioId: "--remote", }, }, [parentLog,],],
			["ambiguous target", { target: { ...target, scenarioId: "OTHER", }, runId: CHILD_RUN, }, [
				parentLog,
			],],
			["wrong project", { target: { ...target, projectKey: "OTHER", }, runId: CHILD_RUN, }, [
				parentLog,
			],],
		] as const,
	)("does not fetch a reference with %s", async (_kind, item, next,) => {
		await scenarioServer(
			{ [`GET ${PARENT_PATH}`]: { body: parentReport(item,), }, },
			async (env, requests,) => {
				const { stdout, } = await dss(getParent, { env, },);
				expect(JSON.parse(stdout,).next,).toEqual(next,);
				expect(requests,).toEqual([`GET ${PARENT_PATH}`,],);
			},
		);
	},);

	it("does not fetch a correctly identified but cross-project child", async () => {
		const foreign = parentReport({ target: { ...target, projectKey: "OTHER", }, runId: CHILD_RUN, },);
		foreign.stepRuns[0].step.params.projectKey = "OTHER";
		await scenarioServer({ [`GET ${PARENT_PATH}`]: { body: foreign, }, }, async (env, requests,) => {
			const { stdout, } = await dss(getParent, { env, },);
			expect(JSON.parse(stdout,).next,).toEqual([
				["dss", "scenario", "get-run", CHILD, CHILD_RUN, "--project-key", "OTHER",],
				parentLog,
			],);
			expect(requests,).toEqual([`GET ${PARENT_PATH}`,],);
		},);
	});

	it("does not let a report override the client's default project for child reads", async () => {
		const foreign = parentReport({ target: { ...target, projectKey: "OTHER", }, runId: CHILD_RUN, },);
		foreign.scenarioRun.scenario.projectKey = "OTHER";
		foreign.stepRuns[0].step.params.projectKey = "OTHER";
		await scenarioServer({ [`GET ${PARENT_PATH}`]: { body: foreign, }, }, async (env, requests,) => {
			const { stdout, } = await dss(["scenario", "get-run", PARENT, PARENT_RUN,], { env, },);
			expect(JSON.parse(stdout,).failure.childRun,).toEqual({
				projectKey: "OTHER",
				scenarioId: CHILD,
				runId: CHILD_RUN,
			},);
			expect(requests,).toEqual([`GET ${PARENT_PATH}`,],);
		},);
	});

	it("does not follow a same-project child when the parent reports a different project", async () => {
		const parent = parentReport({ runId: CHILD_RUN, },);
		parent.scenarioRun.scenario.projectKey = "OTHER";
		await scenarioServer({ [`GET ${PARENT_PATH}`]: { body: parent, }, }, async (env, requests,) => {
			const { stdout, } = await dss(getParent, { env, },);
			expect(JSON.parse(stdout,).next,).toEqual([childLookup, parentLog,],);
			expect(requests,).toEqual([`GET ${PARENT_PATH}`,],);
		},);
	});

	it.each([403, 404, 503,],)("leaves exact child followup after one HTTP %d", async (status,) => {
		await scenarioServer({
			[`GET ${PARENT_PATH}`]: { body: parentReport(), },
			[`GET ${CHILD_PATH}`]: { body: { message: `Forbidden API key ${SECRET}`, }, status, },
		}, async (env, requests,) => {
			const { stdout, } = await dss(getParent, { env, },);
			expect(JSON.parse(stdout,).next,).toEqual([childLookup, parentLog,],);
			expect(stdout,).not.toContain(SECRET,);
			expect(requests,).toEqual([`GET ${PARENT_PATH}`, `GET ${CHILD_PATH}`,],);
		},);
	},);

	it("does not trust a mismatched child response or diagnose a successful parent", async () => {
		const wrong = childReport();
		wrong.scenarioRun.scenario.id = "UNRELATED";
		await scenarioServer({
			[`GET ${PARENT_PATH}`]: { body: parentReport(), },
			[`GET ${CHILD_PATH}`]: { body: wrong, },
		}, async (env, requests,) => {
			const { stdout, } = await dss(getParent, { env, },);
			expect(JSON.parse(stdout,).next,).toEqual([childLookup, parentLog,],);
			expect(stdout,).not.toContain("no_such_n",);
			expect(requests,).toEqual([`GET ${PARENT_PATH}`, `GET ${CHILD_PATH}`,],);
		},);
		await scenarioServer({
			[`GET ${PARENT_PATH}`]: {
				body: parentReport({ outcome: "FAILED", }, { outcome: "SUCCESS", },),
			},
		}, async (env, requests,) => {
			const { stdout, } = await dss(getParent, { env, },);
			expect(JSON.parse(stdout,),).not.toHaveProperty("failure",);
			expect(requests,).toEqual([`GET ${PARENT_PATH}`,],);
		},);
	});

	it("follows a structured exact id but does not walk a grandchild chain", async () => {
		const child = parentReport({ runId: "grandchild-run", },);
		child.scenarioRun.scenario.id = CHILD;
		child.scenarioRun.runId = CHILD_RUN;
		await scenarioServer({
			[`GET ${PARENT_PATH}`]: { body: parentReport({ runId: CHILD_RUN, logTail: undefined, },), },
			[`GET ${CHILD_PATH}`]: { body: child, },
		}, async (env, requests,) => {
			const { stdout, } = await dss(getParent, { env, },);
			expect(JSON.parse(stdout,).next[0],).toEqual([
				"dss",
				"scenario",
				"get-run",
				CHILD,
				"grandchild-run",
				...project,
			],);
			expect(requests,).toEqual([`GET ${PARENT_PATH}`, `GET ${CHILD_PATH}`,],);
		},);
	});

	it("keeps the notebook cause when a companion job repeats private cell output", async () => {
		const path = scriptPath(CHILD_RUN,);
		const child = childReport(`ValueError: retain me ${SECRET} ${path}`,);
		const [step,] = child.stepRuns;
		const mixed = {
			...child,
			scenarioRun: {
				...child.scenarioRun,
				trigger: { trigger: { name: `scheduled ${SECRET}`, type: "manual", }, },
			},
			stepRuns: [{
				...step,
				step: { ...step.step, name: `export ${SECRET}`, },
				additionalReportItems: [
					...step.additionalReportItems,
					{
						type: "JOB_EXECUTED",
						jobId: "job-1",
						outcome: "FAILED",
						thrown: { message: `ValueError: ${SECRET}\n${INTERNAL.repeat(500,)}`, },
					},
				],
			},],
		};
		const fire = `${ROOT}/${CHILD}/run/`;
		const poll = `${ROOT}/${CHILD}/get-run-for-trigger?triggerId=manual&triggerRunId=fire`;
		await scenarioServer({
			[`GET ${PARENT_PATH}`]: { body: parentReport(), },
			[`GET ${CHILD_PATH}`]: { body: mixed, },
			[`POST ${fire}`]: { body: { trigger: { id: "manual", }, runId: "fire", }, },
			[`GET ${poll}`]: { body: { scenarioRun: mixed.scenarioRun, }, },
		}, async (env, requests,) => {
			const direct = await dss(getChild, { env, },);
			const parent = await dss(getParent, { env, },);
			const waited = await dssFailure(["scenario", "run-and-wait", CHILD, ...project,], { env, },);
			expect(waited.code,).toBe(4,);
			expect(JSON.parse(direct.stdout,),).toMatchObject({
				trigger: { name: "scheduled [redacted]", },
				steps: [{ name: "export [redacted]", jobs: [{ jobId: "job-1", outcome: "FAILED", },], },],
				failure: { notebook: "TrialChecks", },
			},);
			for (const { stdout, stderr, } of [direct, parent, waited,]) {
				const value = JSON.parse(stdout,);
				const result = value.details?.result ?? value;
				expect(result.failure.message,).toBe("ValueError: retain me [redacted] [redacted]",);
				for (const hidden of [SECRET, INTERNAL, LOG_SECRET, "logTail",]) {
					expect(stdout + stderr,).not.toContain(hidden,);
				}
			}
			expect(requests.some((request,) => request.includes("/jobs/",),),).toBe(false,);
		},);
	});

	it("keeps a plain Exception from a notebook traceback in the direct and parent reports", async () => {
		const message =
			`Notebook execution failed\nTraceback (most recent call last):\n${INTERNAL}\nException: missing input`;
		await scenarioServer({
			[`GET ${PARENT_PATH}`]: { body: parentReport(), },
			[`GET ${CHILD_PATH}`]: { body: childReport(message,), },
		}, async (env,) => {
			for (const args of [getChild, getParent,]) {
				const { stdout, } = await dss(args, { env, },);
				expect(JSON.parse(stdout,).failure.message,).toBe("Exception: missing input",);
				expect(stdout,).not.toContain(INTERNAL,);
			}
		},);
	});

	it.each([
		`/storage/${LOG_SECRET} DIR/scenarios/TEST/${CHILD}/${CHILD_RUN}/runner/script.py`,
		`C:\\Storage\\${LOG_SECRET}\\scenarios\\TEST\\${CHILD}\\${CHILD_RUN}\\runner\\script.py`,
	],)("removes the entire runner path in a diagnostic: %s", async (path,) => {
		const prefix = "ValueError: source https://example.invalid/path and runner";
		const message = `${prefix} ${path} (permission denied)`;
		await scenarioServer(
			{ [`GET ${CHILD_PATH}`]: { body: childReport(message,), }, },
			async (env,) => {
				const { stdout, stderr, } = await dss(getChild, { env, },);
				expect(JSON.parse(stdout,).failure.message,).toBe(
					`${prefix} [redacted] (permission denied)`,
				);
				expect(stdout + stderr,).not.toContain(LOG_SECRET,);
				const raw = await dss([...getChild, "--full",], { env, },);
				expect(JSON.parse(raw.stdout,).stepRuns[0].result.thrown.message,).toBe(message,);
			},
		);
	},);

	it("redacts brief exceptions and discards long notebook dumps without a recognized cause", async () => {
		const message =
			`ValueError: refused ${SECRET}, password='secret-value', url=https://user:pass@example.com/`;
		await scenarioServer(
			{ [`GET ${CHILD_PATH}`]: { body: childReport(message,), }, },
			async (env,) => {
				const { stdout, } = await dss(getChild, { env, },);
				expect(JSON.parse(stdout,).failure.message,).toContain("ValueError: refused [redacted]",);
				for (const hidden of [SECRET, "secret-value", "user:pass", INTERNAL,]) {
					expect(stdout,).not.toContain(hidden,);
				}
			},
		);
		const oversized = `${INTERNAL.repeat(2_000,)}\nOperationalError: no such column: out_of_bound`;
		await scenarioServer(
			{ [`GET ${CHILD_PATH}`]: { body: childReport(oversized,), }, },
			async (env,) => {
				const { stdout, } = await dss(getChild, { env, },);
				const output = JSON.parse(stdout,);
				expect(output.failure,).not.toHaveProperty("message",);
				expect(output.next[0],).toEqual([
					"dss",
					"notebook",
					"get-jupyter",
					"TrialChecks",
					...project,
				],);
				expect(stdout.length,).toBeLessThan(2_000,);
				expect(stdout,).not.toContain(INTERNAL,);
			},
		);
	});
});
