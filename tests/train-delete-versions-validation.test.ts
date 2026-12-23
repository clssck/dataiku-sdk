import { describe, expect, it, setDefaultTimeout } from "bun:test";
import { cliEnv, dss, dssFailure, readBody, sendJson, withCliServer } from "./cli/_harness.js";

// Each case spawns real CLI processes against the local mock.
setDefaultTimeout(60_000);

type Seen = { method: string; url: string; body: string };

/** Local mock DSS: records every request; fake credentials, `DATAIKU_DISABLE_ENV=1` via the harness. */
async function withRecorder(
	run: (env: NodeJS.ProcessEnv, seen: Seen[]) => Promise<void>,
): Promise<Seen[]> {
	const seen: Seen[] = [];
	await withCliServer(
		async (req, res) => {
			seen.push({ method: req.method ?? "", url: req.url ?? "", body: await readBody(req) });
			sendJson(
				res,
				req.url?.endsWith("/status")
					? { training: false, fullModelIds: [{ id: "m1" }] }
					: {
							sessionId: "s1",
						},
			);
		},
		async (url) => {
			// The child gets only the mock URL and fake credentials from cliEnv; the
			// parent's DATAIKU_DISABLE_ENV=1 must not also hide those explicit variables.
			await run({ ...cliEnv(url), DATAIKU_DISABLE_ENV: undefined }, seen);
		},
	);
	return seen;
}

const MODES = [[], ["--dry-run"], ["--plan"]] as const;
const modeName = (mode: readonly string[]) => mode[0] ?? "apply";

describe("saved-model delete-versions version list", () => {
	const INVALID = [",", ",,", " , ", "  ", ",,,"];

	it("refuses a blank or comma-only list in apply, --dry-run and --plan with zero requests", async () => {
		const seen = await withRecorder(async (env) => {
			await Promise.all(
				MODES.flatMap((mode) =>
					INVALID.map(async (versions) => {
						const label = `${modeName(mode)} ${JSON.stringify(versions)}`;
						const failed = await dssFailure(
							["saved-model", "delete-versions", "SM", versions, ...mode],
							{ env },
						);
						expect(failed.code, label).toBe(1);
						expect(failed.stdout + failed.stderr, label).toMatch(/at least one version id|Usage:/);
					}),
				),
			);
		});
		expect(seen).toEqual([]);
	});

	it("refuses an invalid --remove-intermediate and a missing list in every mode with zero requests", async () => {
		const seen = await withRecorder(async (env) => {
			for (const mode of MODES) {
				expect(
					(
						await dssFailure(
							[
								"saved-model",
								"delete-versions",
								"SM",
								"v1",
								"--remove-intermediate",
								"maybe",
								...mode,
							],
							{ env },
						)
					).code,
					modeName(mode),
				).toBe(1);
				expect(
					(await dssFailure(["saved-model", "delete-versions", "SM", ...mode], { env })).code,
					modeName(mode),
				).toBe(1);
			}
		});
		expect(seen).toEqual([]);
	});

	it("keeps valid lists identical across preview, plan and apply (empty items dropped)", async () => {
		const seen = await withRecorder(async (env) => {
			const dry = JSON.parse(
				(
					await dss(
						[
							"saved-model",
							"delete-versions",
							"SM",
							"v1,, v2 ,v3,",
							"--remove-intermediate",
							"false",
							"--dry-run",
						],
						{ env },
					)
				).stdout,
			);
			expect(dry.payload).toEqual({ versions: ["v1", "v2", "v3"], removeIntermediate: false });
			const plan = (
				await dss(
					[
						"saved-model",
						"delete-versions",
						"SM",
						"v1,, v2 ,v3,",
						"--remove-intermediate",
						"false",
						"--plan",
					],
					{ env },
				)
			).stdout;
			expect(plan).toContain('"versions":["v1","v2","v3"]');
			expect(plan).toContain('"removeIntermediate":false');
			expect(plan).toContain("/public/api/projects/TEST/savedmodels/SM/actions/delete-versions");
			await dss(
				["saved-model", "delete-versions", "SM", "v1,, v2 ,v3,", "--remove-intermediate", "false"],
				{ env },
			);
		});
		expect(seen.map((s) => `${s.method} ${s.url}`)).toEqual([
			"POST /public/api/projects/TEST/savedmodels/SM/actions/delete-versions",
		]);
		expect(JSON.parse(seen[0].body)).toEqual({
			versions: ["v1", "v2", "v3"],
			removeIntermediate: false,
		});
	});
});

describe("ml-task train target and wait options", () => {
	const BAD_TARGETS: string[][] = [
		[".", "T"],
		["..", "T"],
		["A", "."],
		["A", ".."],
		["A", "T", "--project-key", ".."],
		["A", "T", "--project-key", "."],
	];
	const BAD_OPTIONS: string[][] = [
		["--timeout", "1000"],
		["--poll-interval", "100"],
		["--wait", "--timeout", "-1"],
		["--wait", "--timeout", "abc"],
		["--wait", "--poll-interval", "0"],
		["--wait", "--poll-interval", "-5"],
		["--session-name", ""],
		["--session-name", "  "],
	];

	it("refuses bad targets in apply, --dry-run and --plan with zero requests", async () => {
		const seen = await withRecorder(async (env) => {
			await Promise.all(
				MODES.flatMap((mode) =>
					BAD_TARGETS.map(async (target) => {
						const label = `${modeName(mode)} ${target.join(" ")}`;
						const failed = await dssFailure(["ml-task", "train", ...target, ...mode], { env });
						expect(failed.code, label).toBe(1);
						expect(failed.stdout + failed.stderr, label).toMatch(/must not be/);
					}),
				),
			);
		});
		expect(seen).toEqual([]);
	});

	it("refuses invalid wait and session options identically in every mode with zero requests", async () => {
		const seen = await withRecorder(async (env) => {
			await Promise.all(
				MODES.flatMap((mode) =>
					BAD_OPTIONS.map(async (options) => {
						const label = `${modeName(mode)} ${JSON.stringify(options)}`;
						const failed = await dssFailure(["ml-task", "train", "A", "T", ...options, ...mode], {
							env,
						});
						expect(failed.code, label).toBe(1);
					}),
				),
			);
		});
		expect(seen).toEqual([]);
	});

	it("refuses a dot-segment project key from the environment for dry-run and plan", async () => {
		const seen = await withRecorder(async (env) => {
			for (const flag of ["--dry-run", "--plan"]) {
				const failed = await dssFailure(["ml-task", "train", "A", "T", flag], {
					env: { ...env, DATAIKU_PROJECT_KEY: ".." },
				});
				expect(failed.stdout + failed.stderr, flag).toMatch(/must not be/);
			}
		});
		expect(seen).toEqual([]);
	});

	it("accepts valid targets and wait options in every mode and sends the previewed request", async () => {
		const args = [
			"ml-task",
			"train",
			"a.b",
			"t 1",
			"--session-name",
			" baseline ",
			"--wait",
			"--timeout",
			"0",
			"--poll-interval",
			"50",
		];
		const seen = await withRecorder(async (env) => {
			const dry = JSON.parse((await dss([...args, "--dry-run"], { env })).stdout);
			expect(dry).toMatchObject({
				dryRun: true,
				analysisId: "a.b",
				mlTaskId: "t 1",
				sessionName: "baseline",
				wait: true,
				timeoutMs: 0,
				pollIntervalMs: 50,
			});
			const plan = (await dss([...args, "--plan"], { env })).stdout;
			expect(plan).toContain("/public/api/projects/TEST/models/lab/a.b/t%201/train");
			expect(plan).toContain('"sessionName":"baseline"');
			expect(plan).toContain('"runQueue":false');
			const applied = JSON.parse((await dss(args, { env })).stdout);
			expect(applied).toEqual({
				sessionId: "s1",
				trainedModelIds: ["m1"],
				next: [
					[
						"dss",
						"ml-task",
						"evaluate",
						"a.b",
						"t 1",
						"--model-ids",
						"m1",
						"--project-key",
						"TEST",
					],
				],
			});
		});
		expect(seen.map((s) => `${s.method} ${s.url}`)).toEqual([
			"POST /public/api/projects/TEST/models/lab/a.b/t%201/train",
			"GET /public/api/projects/TEST/models/lab/a.b/t%201/status",
		]);
		expect(JSON.parse(seen[0].body)).toEqual({ sessionName: "baseline", runQueue: false });
	});

	it("accepts a plain train without wait options in every mode", async () => {
		const seen = await withRecorder(async (env) => {
			expect(
				JSON.parse((await dss(["ml-task", "train", "A", "T", "--dry-run"], { env })).stdout),
			).toMatchObject({ dryRun: true, wait: false });
			expect((await dss(["ml-task", "train", "A", "T", "--plan"], { env })).stdout).toContain(
				"/models/lab/A/T/train",
			);
			expect(JSON.parse((await dss(["ml-task", "train", "A", "T"], { env })).stdout)).toEqual({
				sessionId: "s1",
			});
		});
		expect(seen.map((s) => `${s.method} ${s.url}`)).toEqual([
			"POST /public/api/projects/TEST/models/lab/A/T/train",
		]);
	});
});
