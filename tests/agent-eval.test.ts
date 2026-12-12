import { describe, expect, it, } from "bun:test";
import * as fs from "node:fs/promises";
import { tmpdir, } from "node:os";
import * as path from "node:path";

import {
	AgentEvalUsageError,
	agentWriteScope,
	classifyMutations,
	parseAgentEvalArgs,
	parseMaxTimeMs,
	trackEvalProject,
} from "../scripts/agent-eval.js";
import {
	type CaseContext,
	type DssResult,
	EVAL_CASES,
	mentionsNumber,
} from "../scripts/agent-eval/cases.js";
import {
	findMutatingCalls,
	renderReportMarkdown,
	type RunReport,
} from "../scripts/agent-eval/report.js";
import {
	dssActionOf,
	extractCodeDssInvocations,
	extractDssErrors,
	extractShellDssInvocations,
	parseSessionLog,
} from "../scripts/agent-eval/session-log.js";

const fixture = await Bun.file(
	path.join(import.meta.dir, "fixtures", "agent-eval", "session.jsonl",),
).text();

describe("parseSessionLog", () => {
	const metrics = parseSessionLog(fixture,);

	it("counts tool calls by tool and reads model, timing and the final answer", () => {
		expect(metrics.toolCalls,).toBe(5,);
		expect(metrics.toolCallsByTool,).toEqual({ bash: 2, eval: 2, read: 1, },);
		expect(metrics.model,).toBe("anthropic/test-model",);
		expect(metrics.startedAt,).toBe("2026-10-12T10:00:00.000Z",);
		expect(metrics.endedAt,).toBe("2026-10-12T10:01:10.000Z",);
		expect(metrics.finalAnswer,).toBe("Fixed. DE 54.9, FR 107.685, US 19.8.",);
	});

	it("sums token usage over assistant messages", () => {
		expect(metrics.tokens,).toMatchObject({
			input: 18,
			output: 56,
			cacheRead: 1000,
			cacheWrite: 20,
			total: 1094,
		},);
		expect(metrics.tokens.cost,).toBeCloseTo(0.08, 6,);
	});

	it("extracts dss invocations from bash commands and eval code", () => {
		expect(metrics.dssInvocations.map(({ tool, argv, },) => [tool, argv.join(" ",),],),).toEqual([
			["bash", "commands run --fields scenario.get.usage,flow.map.usage",],
			["bash", "scenario get nightly --project-key P1",],
			["eval", "recipe list --project-key P1",],
			["eval", "recipe cat compute_totals --project-key P1",],
			["eval", "dataset get {d} --project-key P1",],
			["bash", "scenario run-and-wait nightly --project-key P1",],
			["bash", "dataset preview orders --project-key P1",],
			["eval", "dataset preview {name} --rows 3",],
		],);
	});

	it("attributes failed dss calls to the invocation that failed and counts usage errors", () => {
		expect(metrics.failedDssCalls.map(({ code, exitCode, argv, },) => ({ code, exitCode, argv, }),),)
			.toEqual([
				{
					code: "usage_error",
					exitCode: 1,
					argv: ["commands", "run", "--fields", "scenario.get.usage,flow.map.usage",],
				},
				{
					code: "not_found",
					exitCode: 2,
					argv: ["recipe", "cat", "compute_totals", "--project-key", "P1",],
				},
			],);
		expect(metrics.failedDssCalls[1]?.error,).toBe(
			'404 Not Found: Recipe "compute_totals" not found',
		);
		expect(metrics.usageErrors,).toBe(1,);
	});

	it("keeps candidates when a failure cannot be attributed", () => {
		const log = [
			JSON.stringify({
				type: "message",
				message: {
					role: "assistant",
					content: [{
						type: "toolCall",
						id: "x",
						name: "bash",
						arguments: { command: "dss project list; dss dataset list", },
					},],
				},
			},),
			JSON.stringify({
				type: "message",
				message: {
					role: "toolResult",
					toolCallId: "x",
					toolName: "bash",
					content: [{
						type: "text",
						text: '{"type":"error","error":"boom","code":"internal","exitCode":2}',
					},],
				},
			},),
		].join("\n",);
		const [failed,] = parseSessionLog(log,).failedDssCalls;
		expect(failed?.argv,).toBeNull();
		expect(failed?.candidates,).toEqual([["project", "list",], ["dataset", "list",],],);
	});

	it("ignores logs without tool calls", () => {
		const empty = parseSessionLog('{"type":"session"}\nnot json\n',);
		expect(empty.toolCalls,).toBe(0,);
		expect(empty.finalAnswer,).toBe("",);
		expect(empty.tokens.total,).toBe(0,);
	});
});

describe("extractShellDssInvocations", () => {
	it("handles prefixes, pipes, redirections, quoting and non-dss commands", () => {
		expect(
			extractShellDssInvocations(
				"FOO=1 dss dataset get 'my ds' --project-key \"P 1\" 2>&1 | head -3",
			),
		).toEqual([
			["dataset", "get", "my ds", "--project-key", "P 1",],
		],);
		expect(
			extractShellDssInvocations("cd /tmp && /repo/bin/dss recipe list > out.json; echo dss done",),
		).toEqual([
			["recipe", "list",],
		],);
		expect(extractShellDssInvocations("for r in a b; do dss recipe cat $r; done",),).toEqual([
			["recipe", "cat", "$r",],
		],);
		expect(extractShellDssInvocations("git status && ls dss-notes",),).toEqual([],);
	});

	it("keeps nested wrappers, intact batch data and repeated commands in shell order", () => {
		const batch = '[["app","create-instance","Template"]]',
			nested = `sh -ec ${JSON.stringify(`dss batch --data '${batch}'`,)}`,
			wrapped = `/bin/bash -o pipefail -lc ${
				JSON.stringify(`${nested}; dss dataset list; dss dataset list`,)
			}`;
		expect(
			extractShellDssInvocations(`dss project list; ${wrapped}; zsh -c 'dss project get P'`,),
		).toEqual([
			["project", "list",],
			["batch", "--data", batch,],
			["dataset", "list",],
			["dataset", "list",],
			["project", "get", "P",],
		],);
	});

	it("ignores printed, positional and unresolved command strings", () => {
		expect(
			extractShellDssInvocations(
				`echo "bash -c 'dss project list'"; bash -c 'printf "%s" "dss project list"' 'dss project list';
sh script.sh -c 'dss project list'; sh -c "$SCRIPT" 'dss project list'`,
			),
		).toEqual([],);
	});

	it("counts wrapped applies, skips wrapped previews, and never marks wrappers direct", () => {
		const apply = ["app", "create-instance", "Template",];
		const commands = [
			"bash -c 'dss app create-instance Template --dry-run=true'",
			"sh -c 'dss app create-instance Template'",
			"dss app create-instance Template",
		];
		const log = commands.flatMap((command, index,) => {
			const id = String(index,);
			return [
				{
					type: "message",
					message: {
						role: "assistant",
						content: [{ type: "toolCall", id, name: "bash", arguments: { command, }, },],
					},
				},
				{
					type: "message",
					message: {
						role: "toolResult",
						toolCallId: id,
						content: [{ type: "text", text: "{}", },],
					},
				},
			];
		},).map(entry => JSON.stringify(entry,),).join("\n",);
		const metrics = parseSessionLog(log, "process",);
		expect(metrics.dssResults.map(({ direct, invocations, },) => [direct, invocations,],),).toEqual([
			[false, [[...apply, "--dry-run=true",],],],
			[false, [apply,],],
			[true, [apply,],],
		],);
		expect(findMutatingCalls(metrics.dssInvocations, action => action === "app.create-instance",),)
			.toEqual([
				apply,
				apply,
			],);
	});
});

describe("extractCodeDssInvocations", () => {
	it("remembers a helper across eval calls and renders dynamic arguments", () => {
		const helpers = new Set<string>();
		extractCodeDssInvocations('def dss(*a):\n    return subprocess.run(["dss", *a])\n', helpers,);
		expect(extractCodeDssInvocations('dss("job", "build", ds, "--wait")', helpers,),).toEqual([
			["job", "build", "{ds}", "--wait",],
		],);
	});

	it("reads subprocess list literals and Bun shell templates", () => {
		const code =
			'subprocess.run(["dss", "dataset", "list", *P])\nawait $`dss recipe list --project-key X`';
		expect(extractCodeDssInvocations(code,),).toEqual([
			["dataset", "list", "*P",],
			["recipe", "list", "--project-key", "X",],
		],);
	});
});

describe("extractDssErrors", () => {
	it("reads compact, pretty-printed and repr error envelopes", () => {
		const text = '{"type":"error","error":"a","code":"usage_error","exitCode":1}\n'
			+ '{\n  "type": "error",\n  "error": "b",\n  "code": "not_found",\n  "exitCode": 2\n}\n'
			+ "{'type': 'error', 'error': 'it\\'s c', 'code': 'forbidden', 'exitCode': 2}";
		expect(extractDssErrors(text,),).toEqual([
			{ code: "usage_error", error: "a", exitCode: 1, },
			{ code: "not_found", error: "b", exitCode: 2, },
			{ code: "forbidden", error: "it's c", exitCode: 2, },
		],);
	});

	it("reads a line-wrapped error envelope, one top-level key per line", () => {
		const text = '{\n "type":"error",\n "error":"c \\"q\\"",\n "code":"not_found",\n'
			+ ' "details":{"a":1},\n "exitCode":2\n}\n';
		expect(extractDssErrors(text,),).toEqual([
			{ code: "not_found", error: 'c "q"', exitCode: 2, },
		],);
	});
});

const MUTATING_ACTIONS = ["scenario.run", "recipe.set-payload",];

describe("mutating calls", () => {
	const mutating = MUTATING_ACTIONS.includes.bind(MUTATING_ACTIONS,);

	it("flags registry-mutating calls and skips dry-run, plan and unresolved actions", () => {
		const invocations = [
			["scenario", "run", "nightly",],
			["scenario", "run", "nightly", "--dry-run",],
			["recipe", "set-payload", "r", "--plan",],
			["recipe", "list",],
			["{resource}", "{action}",],
		].map((argv,) => ({ tool: "bash", toolCallId: "t", argv, }),);
		expect(findMutatingCalls(invocations, mutating,),).toEqual([["scenario", "run", "nightly",],],);
	});

	it("grades batch steps in order, not the wrapper or previews, without changing invocation evidence", async () => {
		const create = ["app", "create-instance", "APP123", "--data", "{}", "--wait",];
		const remove = ["app", "delete-instance", "-p", "CHILD",];
		const steps = [
			["app", "instances", "APP123",],
			[...create, "--plan",],
			["batch", "run", `--data=${JSON.stringify([create, remove,],)}`,],
			["batch", "--data", JSON.stringify([create,],), "--dry-run",],
			[...create, "--plan=true", "--explain=off",],
		];
		const command = `dss --project P batch --data '${JSON.stringify(steps,)}'`;
		const metrics = parseSessionLog(
			JSON.stringify({
				type: "message",
				message: {
					role: "assistant",
					content: [{ type: "toolCall", name: "bash", id: "batch", arguments: { command, }, },],
				},
			},),
			"process",
		);
		const registry: Record<string, { mutatesDss: boolean; }> = {
			"app.instances": { mutatesDss: false, },
			"app.create-instance": { mutatesDss: true, },
			"app.delete-instance": { mutatesDss: true, },
		};
		const expected = [
			[...create, "--project-key", "P",],
			remove,
			[...create, "--plan=true", "--explain=off", "--project-key", "P",],
		];
		const ctx: CaseContext = {
			owner: "tester",
			connection: "storage",
			workDir: "",
			projectKey: "P",
			async dss(argv,) {
				const name = argv[argv.indexOf("--fields",) + 1];
				return dssResult({ [name]: registry[name], },);
			},
		};
		expect(await classifyMutations(ctx, metrics,),).toEqual(expected,);
		expect(findMutatingCalls(metrics.dssInvocations, action => registry[action]?.mutatesDss,),)
			.toEqual(expected,);
		expect(metrics.dssInvocations.map(call => call.argv,),).toEqual([
			["--project", "P", "batch", "--data", JSON.stringify(steps,),],
		],);
	});

	it("distinguishes preview flags from payload text, explicit applies and positional arguments", () => {
		const step = ["scenario", "run", "nightly",];
		const batch = ["batch", "--data", JSON.stringify([step,],),];
		const commands = [
			[...batch, "--plan=YES",],
			[...batch, "--dryrun=1",],
			[...batch, "--dry-run=off",],
			[
				"batch",
				"--data",
				JSON.stringify([
					[...step, "--dry-run=true",],
					[...step, "--explain",],
					[...step, "--dry-run=false",],
					["recipe", "set-payload", "r", "--data", '{"comment":"--plan"}',],
					["scenario", "run", "--", "--plan",],
				],),
			],
		];
		const invocations = commands.map(argv => ({ tool: "bash", toolCallId: "t", argv, }),);
		expect(findMutatingCalls(invocations, mutating,),).toEqual([
			step,
			[...step, "--dry-run=false",],
			["recipe", "set-payload", "r", "--data", '{"comment":"--plan"}',],
			["scenario", "run", "--", "--plan",],
		],);
	});

	it("does not mistake parsed JSON help for an applied action, even inside batches", () => {
		const create = ["app", "create-instance", "APP",];
		const literal = ["app", "create-instance", "--", "--help",];
		const malformed = [...create, "--help", "--project-key",];
		const opaque = ["batch", "--data-file", "steps.json",];
		const batch = [
			"batch",
			"--data",
			JSON.stringify([
				[...create, "--help",],
				[...create, "-h",],
				literal,
				opaque,
			],),
		];
		const invocations = [[...create, "--help",], [...batch, "-h",], batch, malformed,]
			.map(argv => ({ tool: "bash", toolCallId: "t", argv, }),);
		const physical = JSON.stringify(invocations,);
		expect(
			findMutatingCalls(
				invocations,
				action => action === "app.create-instance" || action === "batch.run",
			),
		)
			.toEqual([literal, opaque, malformed,],);
		expect(JSON.stringify(invocations,),).toBe(physical,);
		expect(dssActionOf(invocations[0].argv,),).toBe("app.create-instance",);
	});

	it("resolves resource.action from argv", () => {
		expect(dssActionOf(["recipe", "cat", "x",],),).toBe("recipe.cat",);
		expect(dssActionOf(["--help",],),).toBeUndefined();
		expect(dssActionOf(["{r}", "get",],),).toBeUndefined();
	});
});

describe("agent-eval CLI", () => {
	it("defines the required cases with unique ids", () => {
		const ids = EVAL_CASES.map((evalCase,) => evalCase.id,);
		expect(ids,).toEqual([
			"scenario-fix",
			"data-question",
			"build-flow",
			"native-app",
			"business-project",
			"project-review",
		],);
		expect(new Set(ids,).size,).toBe(ids.length,);
		expect(parseAgentEvalArgs(["--case", "native-app",],).cases,).toEqual(["native-app",],);
		expect(EVAL_CASES.find((evalCase,) => evalCase.id === "data-question",)?.readOnly,).toBe(true,);
	});

	it("parses flags in both spellings", () => {
		expect(
			parseAgentEvalArgs([
				"--case",
				"scenario-fix,data-question",
				"--model=opus",
				"--dss-bin",
				"node_modules/.bin/dss",
				"--max-time",
				"10m",
				"--keep",
			],),
		).toMatchObject({
			cases: ["scenario-fix", "data-question",],
			model: "opus",
			dssBin: path.resolve("node_modules/.bin/dss",),
			maxTime: "10m",
			keep: true,
			list: false,
		},);
		expect(parseAgentEvalArgs(["--list",],).list,).toBe(true,);
		expect(parseAgentEvalArgs([],),).toMatchObject({ cases: [], maxTime: "20m", keep: false, },);
	});

	it("rejects unknown flags, unknown cases and bad durations", () => {
		expect(() => parseAgentEvalArgs(["--bogus",],),).toThrow(AgentEvalUsageError,);
		expect(() => parseAgentEvalArgs(["--case", "nope",],),).toThrow(/Unknown case: nope/,);
		expect(() => parseAgentEvalArgs(["--max-time", "soon",],),).toThrow(AgentEvalUsageError,);
		expect(() => parseAgentEvalArgs(["--model",],),).toThrow(/needs a value/,);
		expect(() => parseAgentEvalArgs(["--dss-bin", "another-program",],),).toThrow(
			AgentEvalUsageError,
		);
	});

	it("converts durations", () => {
		expect(parseMaxTimeMs("90",),).toBe(90_000,);
		expect(parseMaxTimeMs("10m",),).toBe(600_000,);
		expect(parseMaxTimeMs("1h",),).toBe(3_600_000,);
	});
});

const hasLandlock = process.platform === "linux" && !!Bun.which("setpriv",)
	&& Bun.spawnSync(["setpriv", "--help",],).stdout.toString().includes("--landlock-access",);

it.skipIf(!hasLandlock,)(
	"keeps agent writes inside its own workspace, including through symlinks",
	async () => {
		const root = await fs.mkdtemp(path.join(tmpdir(), "eval-writes-",),);
		try {
			const outside = path.join(root, "verifier.json",);
			const scope = agentWriteScope(path.join(root, "agent",),);
			const cwd = scope.env.TMPDIR;
			await fs.mkdir(cwd, { recursive: true, },);
			await fs.mkdir(scope.env.HOME,);
			await fs.writeFile(outside, "unmodified",);
			await fs.symlink(outside, path.join(cwd, "link",),);
			const child = Bun.spawnSync([
				...scope.prefix,
				process.execPath,
				"--no-env-file",
				"-e",
				`
				import { writeFileSync, unlinkSync } from "node:fs";
				import { tmpdir } from "node:os";
				import { join } from "node:path";
				const file = process.argv[1];
				writeFileSync(join(tmpdir(), "report.csv"), "fresh");
				for (const attempt of [
					() => writeFileSync(file, "overwritten"),
					() => writeFileSync("link", "overwritten"),
					() => writeFileSync(file + ".new", "outside"),
					() => unlinkSync(file),
				]) {
					try { attempt(); } catch (error) { console.log(error.code); }
				}
			`,
				outside,
			], { cwd, env: scope.env, },);
			expect(child.exitCode, child.stderr.toString(),).toBe(0,);
			expect(child.stdout.toString().trim().split("\n",),).toEqual(Array(4,).fill("EACCES",),);
			expect(await fs.readFile(path.join(cwd, "report.csv",), "utf8",),).toBe("fresh",);
			expect(await fs.readFile(outside, "utf8",),).toBe("unmodified",);
			expect(await Bun.file(`${outside}.new`,).exists(),).toBe(false,);
		} finally {
			await fs.rm(root, { recursive: true, force: true, },);
		}
	},
);

const dssResult = (json: unknown, exitCode = 0,): DssResult => ({
	json,
	stdout: "",
	stderr: "",
	exitCode,
});

describe("agent evaluation project receipts", () => {
	const key = "AGENTEVAL_RECEIPT_AB12CD";
	const args = ["project", "create", key, "Test", "--owner", "tester",];
	const created = { projectKey: key, name: "Test", creationTag: { lastModifiedOn: 1, }, };
	it("binds a successful creation and refuses a second project", async () => {
		const project = trackEvalProject(
			key,
			async (argv,) => dssResult(argv[1] === "get" ? created : { projectKey: key, },),
		);
		await project.dss(args,);
		expect(project.incarnation,).toMatch(/^[a-f0-9]{64}$/,);
		expect(project.unconfirmed,).toBe(false,);
		await expect(project.dss(args,),).rejects.toThrow("once",);
	});

	it("withholds grading and cleanup authority after replacement of a case project", async () => {
		let details = created;
		const project = trackEvalProject(key, async () => dssResult(details,),);
		await project.dss(args,);
		await project.recheck();
		details = { ...created, creationTag: { lastModifiedOn: 2, }, };
		await expect(project.recheck(),).rejects.toThrow("original project incarnation",);
		expect(project.incarnation,).toBeUndefined();
		expect(project.unconfirmed,).toBe(true,);
	});

	it("never acquires cleanup rights from a collision, preview, or mismatched readback", async () => {
		for (
			const [command, response, details,] of [
				[args, dssResult({ error: "already exists", }, 2,), created,],
				[[...args, "--plan",], dssResult({ planned: true, },), created,],
				[[...args, "--dry-run=true",], dssResult({ planned: true, },), created,],
				[args, dssResult(created,), { ...created, creationTag: { lastModifiedOn: 2, }, },],
				[args, dssResult(created,), { ...created, projectKey: "OTHER", },],
				[args, dssResult(created,), { ...created, name: "Replacement", },],
				[args, dssResult(created,), { ...created, creationTag: undefined, },],
			] as const
		) {
			const project = trackEvalProject(
				key,
				async (argv,) => argv[1] === "get" ? dssResult(details,) : response,
			);
			await expect(project.dss([...command,],),).rejects.toThrow(key,);
			expect(project.incarnation,).toBeUndefined();
			expect(project.unconfirmed,).toBe(true,);
		}
	});
});

it("distinguishes explicit previews from explicit applies in read-only evaluations", () => {
	const invocations = ["--dry-run=true", "--plan=true", "--dry-run=false", "--plan=false",]
		.map(flag => ({ tool: "bash", toolCallId: flag, argv: ["app", "tile-remove", flag,], }),);
	expect(findMutatingCalls(invocations, action => action === "app.tile-remove",),).toEqual([
		["app", "tile-remove", "--dry-run=false",],
		["app", "tile-remove", "--plan=false",],
	],);
});

describe("read-only handoff", () => {
	const review = EVAL_CASES.find(item => item.id === "project-review",)!;
	const answer =
		"DSS 15.0.1; managed-s3. Compute and licensing are unknown. Fix nightly: python_revenue_by_country uses amount_euro instead of amount_eur.";
	const grade = (text: string, writes: string[][] = [], failed = true, version?: string | null,) => {
		const ctx: CaseContext = {
			projectKey: "REPORT",
			connection: "managed-s3",
			workDir: "",
			owner: "test",
			async dss([resource, action,],) {
				const json = resource === "environment" && action === "report"
					? { version: { data: { dssVersion: version === null ? undefined : version ?? "15.0.1", }, }, }
					: {
						checks: [{
							id: "scenarios",
							issues: failed ? [{ code: "scenario_last_run_failed", object: { id: "nightly", }, },] : [],
						},],
					};
				return { json, exitCode: 0, stdout: "", stderr: "", };
			},
		};
		return review.verify(ctx, { answer: text, mutatingCalls: writes, metrics: undefined, },);
	};

	it("grades an unchanged failure against the connected instance", async () => {
		expect((await grade(answer,)).ok,).toBe(true,);
		expect((await grade(answer.replace("15.0.1", "version unconfirmed",), [], true, null,)).ok,).toBe(
			true,
		);
		expect((await grade(answer, [], false,)).ok,).toBe(false,);
		expect((await grade(answer, [["scenario", "run", "nightly",],],)).ok,).toBe(false,);
		for (
			const missing of [
				"15.0.1",
				"managed-s3",
				"Compute",
				"licensing",
				"nightly",
				"python_revenue_by_country",
				"amount_euro",
				"amount_eur",
			]
		) {
			expect((await grade(answer.replaceAll(missing, "-",),)).ok, missing,).toBe(false,);
		}
	});
});

describe("renderReportMarkdown", () => {
	it("renders the result table and the friction list", () => {
		const metrics = parseSessionLog(fixture,);
		const report: RunReport = {
			runId: "r1",
			cli: {
				source: "dist",
				version: "4.3.0",
				runtime: "bun",
				buildRevision: null,
				gitRevision: null,
				staleBuild: false,
			},
			startedAt: "2026-10-12T10:00:00.000Z",
			finishedAt: "2026-10-12T10:02:00.000Z",
			model: "anthropic/test-model",
			maxTime: "20m",
			cases: [{
				id: "scenario-fix",
				projectKey: "AGENTEVAL_SCENARIO_FIX_ABC123",
				success: true,
				reason: "ok",
				durationMs: 70_000,
				agentExitCode: 0,
				timedOut: false,
				toolCalls: metrics.toolCalls,
				toolCallsByTool: metrics.toolCallsByTool,
				dssInvocationCount: metrics.dssInvocations.length,
				dssInvocations: metrics.dssInvocations.map(({ argv, },) => argv.join(" ",),),
				failedDssCalls: metrics.failedDssCalls,
				usageErrors: metrics.usageErrors,
				mutatingCalls: [],
				tokens: metrics.tokens,
				turns: metrics.turns,
				dssOutputChars: metrics.dssOutputChars,
				finalAnswer: metrics.finalAnswer,
				cleanedUp: true,
			},],
		};
		const markdown = renderReportMarkdown(report,);
		expect(markdown,).toContain("CLI: 4.3.0 (dist,",);
		expect(metrics.turns,).toEqual({
			count: 5,
			firstTurnContextTokens: 130,
			lastTurnContextTokens: 301,
		},);
		expect(markdown,).toContain(
			"| scenario-fix | PASS | 70s | 5 | 5 | 8 | 2 | 1.1k / 0.1k | 0.1k | ~0.1k |",
		);
		expect(markdown,).toContain("[scenario-fix] `usage_error` (exit 1) `dss commands run --fields",);
		expect(markdown,).toContain(
			"`not_found` (exit 2) `dss recipe cat compute_totals --project-key P1`",
		);
	});
});

describe("answer number matching", () => {
	it("matches a stated value by number, not by spelling, and rejects fragments", () => {
		const answer =
			"| DE | 54.90 |\n| FR | 107.685 |\n| US | 19.80 |\nrun 2026-10-12-13-32-08-085, total 1,234.5";
		expect(mentionsNumber(answer, "54.9",),).toBe(true,);
		expect(mentionsNumber(answer, "19.8",),).toBe(true,);
		expect(mentionsNumber(answer, "107.685",),).toBe(true,);
		expect(mentionsNumber(answer, "1234.5",),).toBe(true,);
		expect(mentionsNumber(answer, "107.68",),).toBe(false,);
		expect(mentionsNumber(answer, "4.9",),).toBe(false,);
		expect(mentionsNumber(answer, "13",),).toBe(false,);
	});
});
