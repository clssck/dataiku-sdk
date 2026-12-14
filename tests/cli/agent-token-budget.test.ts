import { describe, expect, it, } from "bun:test";
import { readdirSync, } from "node:fs";
import { AGENTS, } from "../../src/skill.js";
import {
	dss,
	dssFailure,
	join,
	mkdirSync,
	readFileSync,
	rmSync,
	SDK_ROOT,
	tmpdir,
	writeFileSync,
} from "./_harness.js";
import { assertAgentEncodingPinned, measureAgentText, } from "./_token-metrics.js";

interface TokenBudget {
	baseline: number;
	maxTokens: number;
}

const TOKEN_BUDGETS = {
	// +86 tokens: the "follow `next`/`hint` before exploring" rule and the failed-scenario path.
	// Live agent traces showed most cost is extra turns, not output size; guidance that removes a
	// turn is worth far more than its tokens (each turn re-reads the agent's ~17k-token context).
	// +25 tokens: the Notifications reference row (scenario mail alerts, messaging channels, test reports).
	// +19 tokens: compact discovery entries (non-default facts only) and dry-run `changes`.
	// +13 tokens: the Visual recipes reference link (recipe types, payload fields) and data quality rules.
	skill: { baseline: 947, maxTokens: 960, },
	// Intentional contract expansion: the 113-action resource surface (plugin,
	// saved-model, user, data-collection, connection, project-folder, scenario,
	// dataset, recipe, project, llm, knowledge-bank, group, macro additions)
	// grew `commands.actions` from 3_015 to 3_410 o200k tokens. All prose
	// sections are byte-identical to the pre-expansion contract; the delta is
	// action-name arrays only. Budget raised accordingly, same ~6% margin.
	// agentContractVersion 3 adds `commands.globalFlags` (listed once instead of in
	// every entry), the --contains search command, and the list-shape note.
	// The flow and mlflow resources plus ML diagnostics, Project Deployer, and
	// smaller DSS 15 gap actions add 220 tokens of action names.
	// agentContract 8: the scoped-discovery hint describes compact RESOURCE.ACTION entries and --full.
	agentContract: { baseline: 4_126, maxTokens: 4_350, },
	// Five DSS 15 resources and their actions add names to both discovery summaries.
	commandsRunDefault: { baseline: 2_019, maxTokens: 2_125, },
	registryExportStdout: { baseline: 17, maxTokens: 40, },
	// A bare resource lists usage/description/sideEffect per action (was 15_718 as full entries).
	// +145 tokens: `dataset import-file` (usage, description, three examples).
	datasetResource: { baseline: 1_759, maxTokens: 1_850, },
	// RESOURCE.ACTION is compact (usage, description, examples, informative side-effect facts,
	// payload contract); --full is the complete registry entry that used to be the default
	// (1_077 before sync-hive-metastore, update-from-hive, --columns/--partitions, SQL datasets).
	datasetCreate: { baseline: 221, maxTokens: 250, },
	datasetCreateFull: { baseline: 1_182, maxTokens: 1_250, },
	// The three-entry lookup before a write (get-payload, set-payload, run-and-wait): 2_256 full, 3_176 pretty.
	// +22 tokens: set-payload's `--old TEXT --new TEXT [--all]` edit, which replaces a
	// get-payload / local edit / set-payload round trip (three turns or more) with one call.
	compactEntries: { baseline: 500, maxTokens: 520, },
	// A single write entry: set-payload is 833 tokens as the full entry, 1_163 pretty.
	recipeSetPayload: { baseline: 208, maxTokens: 215, },
	datasetCreateUsage: { baseline: 77, maxTokens: 90, },
	datasetCreateDescription: { baseline: 11, maxTokens: 24, },
	scopedBootstrap: { baseline: 302, maxTokens: 330, },
	actionSummary: { baseline: 2_087, maxTokens: 2_195, },
	fourFieldProjection: { baseline: 392, maxTokens: 420, },
	// Error envelopes no longer repeat `ok:false` or echo `resource`/`action` (was 92 / 71 / 242).
	fieldsUsageFailure: { baseline: 87, maxTokens: 105, },
	// The usage line in the hint replaces a ~850-token `commands run --fields` round trip.
	unknownFlag: { baseline: 59, maxTokens: 75, },
	// The expanded validResources array now exceeds the 760-byte line cap; the
	// error retains every recovery choice, with one JSON string per wrapped line.
	unknownResourceRecovery: { baseline: 409, maxTokens: 430, },
	doctorFailure: { baseline: 105, maxTokens: 130, },
	batchFailure: { baseline: 188, maxTokens: 220, },
	cleanupFailure: { baseline: 99, maxTokens: 130, },
} satisfies Record<string, TokenBudget>;

/**
 * Token size of the full registry when `commands run` printed it directly to
 * stdout. Default discovery now stays far below this; the registry itself is
 * only reachable through `--output PATH`.
 */
const LEGACY_FULL_REGISTRY_TOKENS = 219_638;

function expectWithinBudget(name: string, text: string, budget: TokenBudget,): number {
	const metrics = measureAgentText(text,);
	expect(
		metrics.tokens,
		`${name} uses ${metrics.tokens.toLocaleString()} ${metrics.encoding} tokens; baseline ${budget.baseline.toLocaleString()}, budget ${budget.maxTokens.toLocaleString()}, ${metrics.utf8Bytes.toLocaleString()} UTF-8 bytes`,
	).toBeLessThanOrEqual(budget.maxTokens,);
	return metrics.tokens;
}

describe("agent-facing token budgets", () => {
	it("bounds every on-demand skill reference", () => {
		// Measured after discovery routing and App sharing guidance updates; retain 5% headroom.
		// authentication, coding, troubleshooting: raised for the subprocess CA / connection
		// identity, visual recipe payload, output schema, Inline dataset, and error envelope guidance;
		// coding again for the grouping/prepare flags, troubleshooting for flow propagate-schema.
		// discovery and troubleshooting: compact get defaults and the 100-line `job log` tail.
		// troubleshooting again: one line for the compact `scenario get-run` failure/next fields.
		// discovery: wrapped stdout, compact action entries and `--full`, dry-run `changes`,
		// `--output` on any command, JSON recipe payloads;
		// mutations: the facts an entry lists are the non-default ones.
		// coding, troubleshooting, mutations: the one-call recipe edit (`set-payload --old/--new`),
		// `recipe create --build`, and the code and input columns a failed `scenario get-run` carries.
		// troubleshooting: the `dataset import-file` line (command, formats, schema file, stage errors).
		const baselines = {
			authentication: 504,
			discovery: 802,
			mutations: 556,
			"app-development": 1_553,
			"app-setup": 667,
			"app-testing": 731,
			dashboards: 686,
			"visual-ml": 636,
			notifications: 1_239,
			"app-releases": 872,
			"flow-maps": 159,
			coding: 418,
			troubleshooting: 1_328,
			// recipe list-types, payload checks, pivot/split/fuzzy create flags.
			"visual-recipes": 472,
		};
		const bundle = join(SDK_ROOT, "skills", "dataiku-dss",);
		const references = readdirSync(join(bundle, "references",),).filter(name =>
			name.endsWith(".md",),
		);
		expect(references.sort(),).toEqual(Object.keys(baselines,).map(name => `${name}.md`,).sort(),);
		const entrypoint = readFileSync(join(bundle, "SKILL.md",), "utf8",);
		const links = [...entrypoint.matchAll(/\]\(references\/([^)]+\.md)\)/g,),].map(match =>
			match[1],
		);
		expect(links.sort(),).toEqual(references,);
		for (const [name, baseline,] of Object.entries(baselines,)) {
			const text = readFileSync(
				join(SDK_ROOT, "skills", "dataiku-dss", "references", `${name}.md`,),
				"utf8",
			);
			expectWithinBudget(name, text, { baseline, maxTokens: Math.ceil(baseline * 1.05,), },);
		}
	});

	it.skipIf(!process.env.DSS_TOKENIZER_MODULE,)(
		"bounds discovery across native model encodings",
		async () => {
			// Optional development-only OMP binding; an explicitly configured broken module must fail.
			const native = await import(process.env.DSS_TOKENIZER_MODULE!) as {
				countTokens(text: string, encoding: string,): number;
			};
			const encodings = [
				"O200kBase",
				"Cl100kBase",
				"ClaudeV3",
				"ClaudeV47",
				"ClaudeV5",
				"ClaudeV5Sonnet",
				"Qwen3",
				"DeepSeekV3",
				"KimiK2",
				"Glm5",
			];
			// Measured 2026-09-09 after the 113-action expansion and canonical command renames; raw text only.
			// Claude counters are ctok reconstructions; the newer variants share vocabulary.
			const cases = [
				{
					args: ["agent", "contract",],
					baseline: [3408, 3289, 4044, 5680, 5680, 5680, 3298, 3714, 3223, 3289,],
				},
				{
					// The baselines measure the complete entry; the compact default is budgeted with o200k above.
					args: ["commands", "run", "--fields", "dataset.create", "--full",],
					baseline: [1059, 1015, 1194, 1771, 1771, 1771, 1019, 1118, 1005, 1015,],
				},
				{
					args: [
						"commands",
						"run",
						"--fields",
						"dataset.create.usage,dataset.create.description,dataset.create.flags,dataset.create.examples",
					],
					baseline: [356, 347, 405, 640, 640, 640, 348, 385, 345, 347,],
				},
			];
			for (const { args, baseline, } of cases) {
				const { stdout, } = await dss(args,);
				expect(native.countTokens(stdout, "O200kBase",),).toBe(
					measureAgentText(stdout, "reference",).tokens,
				);
				for (const [index, encoding,] of encodings.entries()) {
					const tokens = native.countTokens(stdout, encoding,);
					const maximum = Math.ceil(baseline[index] * 1.1,);
					expect(
						Number.isSafeInteger(tokens,) && tokens > 0,
						`${encoding} must return a valid native count`,
					).toBe(true,);
					expect(
						tokens,
						`${args.join(" ",)} uses ${tokens} ${encoding} tokens; baseline ${
							baseline[index]
						}, budget ${maximum}`,
					).toBeLessThanOrEqual(maximum,);
				}
			}
		},
	);
	it("pins the loaded tokenizer to the exact o200k_base model", () => {
		const fingerprint = assertAgentEncodingPinned();
		expect(fingerprint.encoding,).toBe("o200k_base",);
	});

	it("preserves reserved-token validation with either counting backend", () => {
		for (const token of ["<|endoftext|>", "<|endofprompt|>",]) {
			expect(() => measureAgentText(token,),).toThrow();
			expect(() => measureAgentText(token, "reference",),).toThrow();
		}
	});

	it("rejects an incompatible configured counter instead of silently falling back", async () => {
		const directory = join(tmpdir(), `dss-token-counter-${crypto.randomUUID()}`,);
		mkdirSync(directory, { recursive: true, },);
		const modulePath = join(directory, "counter.mjs",);
		writeFileSync(modulePath, "export function countTokens() { return 0; }",);
		try {
			const exits: number[] = [];
			for (const configured of ["", modulePath,]) {
				const child = Bun.spawn([
					process.execPath,
					"--no-env-file",
					"-e",
					"const m = await import(process.argv[1]); if (m.measureAgentText('hello world').tokens !== 2) process.exitCode = 2;",
					join(SDK_ROOT, "tests", "cli", "_token-metrics.ts",),
				], {
					env: { ...process.env, DSS_TOKENIZER_MODULE: configured, },
					stdout: "pipe",
					stderr: "pipe",
				},);
				const [exit,] = await Promise.all([
					child.exited,
					new Response(child.stdout,).text(),
					new Response(child.stderr,).text(),
				],);
				exits.push(exit,);
			}
			expect(exits,).toEqual([0, 1,],);
		} finally {
			rmSync(directory, { recursive: true, force: true, },);
		}
	});

	it("bounds bootstrap and scoped discovery output with a pinned tokenizer", async () => {
		const [
			agentContract,
			commandsRunDefault,
			datasetResource,
			datasetCreate,
			datasetCreateFull,
			compactEntries,
			recipeSetPayload,
			usage,
			description,
			scopedBootstrap,
			actionSummary,
			fourFieldProjection,
		] = await Promise.all([
			dss(["agent", "contract",],),
			dss(["commands", "run",],),
			dss(["commands", "run", "--fields", "dataset",],),
			dss(["commands", "run", "--fields", "dataset.create",],),
			dss(["commands", "run", "--fields", "dataset.create", "--full",],),
			dss([
				"commands",
				"run",
				"--fields",
				"recipe.get-payload,recipe.set-payload,scenario.run-and-wait",
			],),
			dss(["commands", "run", "--fields", "recipe.set-payload",],),
			dss(["commands", "run", "--fields", "dataset.create.usage",],),
			dss(["commands", "run", "--fields", "dataset.create.description",],),
			dss([
				"agent",
				"contract",
				"--fields",
				"protocol,agentContractVersion,cli,stdio,planning,compatibility",
			],),
			dss(["agent", "contract", "--fields", "commands.actions",],),
			dss([
				"commands",
				"run",
				"--fields",
				"dataset.create.usage,dataset.create.description,dataset.create.flags,dataset.create.examples",
			],),
		],);
		const skill = AGENTS.omp?.content();
		expect(skill,).toBeDefined();

		expectWithinBudget("installed skill", skill, TOKEN_BUDGETS.skill,);
		expectWithinBudget("agent contract", agentContract.stdout, TOKEN_BUDGETS.agentContract,);
		const defaultTokens = expectWithinBudget(
			"commands run default action summary",
			commandsRunDefault.stdout,
			TOKEN_BUDGETS.commandsRunDefault,
		);
		expectWithinBudget(
			"dataset resource registry",
			datasetResource.stdout,
			TOKEN_BUDGETS.datasetResource,
		);
		const actionTokens = expectWithinBudget(
			"dataset.create registry entry",
			datasetCreate.stdout,
			TOKEN_BUDGETS.datasetCreate,
		);
		expectWithinBudget(
			"dataset.create full registry entry",
			datasetCreateFull.stdout,
			TOKEN_BUDGETS.datasetCreateFull,
		);
		expectWithinBudget(
			"recipe.get-payload, recipe.set-payload, scenario.run-and-wait entries",
			compactEntries.stdout,
			TOKEN_BUDGETS.compactEntries,
		);
		expectWithinBudget(
			"recipe.set-payload registry entry",
			recipeSetPayload.stdout,
			TOKEN_BUDGETS.recipeSetPayload,
		);
		expectWithinBudget(
			"dataset.create usage projection",
			usage.stdout,
			TOKEN_BUDGETS.datasetCreateUsage,
		);
		expectWithinBudget(
			"dataset.create description projection",
			description.stdout,
			TOKEN_BUDGETS.datasetCreateDescription,
		);
		expectWithinBudget(
			"scoped agent-contract bootstrap",
			scopedBootstrap.stdout,
			TOKEN_BUDGETS.scopedBootstrap,
		);
		const bootstrap = JSON.parse(scopedBootstrap.stdout,) as Record<string, unknown>;
		expect(Object.keys(bootstrap,).sort(),).toEqual([
			"agentContractVersion",
			"cli",
			"compatibility",
			"planning",
			"protocol",
			"stdio",
		],);
		expectWithinBudget(
			"resource/action summary",
			actionSummary.stdout,
			TOKEN_BUDGETS.actionSummary,
		);
		const actionIndex = JSON.parse(actionSummary.stdout,) as {
			"commands.actions"?: Record<string, string[]>;
		};
		expect(actionIndex["commands.actions"]?.dataset,).toContain("create",);
		expectWithinBudget(
			"recommended four-field projection",
			fourFieldProjection.stdout,
			TOKEN_BUDGETS.fourFieldProjection,
		);
		const projected = JSON.parse(fourFieldProjection.stdout,) as Record<string, unknown>;
		expect(Object.keys(projected,).sort(),).toEqual([
			"dataset.create.description",
			"dataset.create.examples",
			"dataset.create.flags",
			"dataset.create.usage",
		],);

		// The intended action-scoped lookup must stay below 1% of the legacy
		// full-registry size that `commands run` used to print to stdout.
		expect(defaultTokens * 100,).toBeLessThan(LEGACY_FULL_REGISTRY_TOKENS,);
		expect(actionTokens * 100,).toBeLessThan(LEGACY_FULL_REGISTRY_TOKENS,);
		expect(
			Math.max(...datasetCreate.stdout.trimEnd().split("\n",).map(line => Buffer.byteLength(line,),),),
		)
			.toBeLessThanOrEqual(760,);
		const scoped = JSON.parse(datasetCreate.stdout,) as Record<string, Record<string, unknown>>;
		expect(scoped["dataset.create"],).toMatchObject({
			usage: expect.any(String,),
			description: expect.any(String,),
			examples: expect.any(Array,),
			sideEffect: "write",
		},);
		expect(scoped["dataset.create"],).not.toHaveProperty("flags",);
		const full = JSON.parse(datasetCreateFull.stdout,) as Record<string, Record<string, unknown>>;
		expect(full["dataset.create"],).toMatchObject({ flags: expect.any(Array,), },);
	});

	it("keeps the full registry export on disk and off stdout", async () => {
		const exportDir = join(tmpdir(), `dss-token-budget-registry-${Date.now()}`,);
		mkdirSync(exportDir, { recursive: true, },);
		const exportPath = join(exportDir, "registry.json",);
		try {
			const { stdout, stderr, } = await dss(["commands", "run", "--output", exportPath,],);
			expect(stderr,).toBe("",);
			expect(JSON.parse(stdout,),).toEqual({ path: exportPath, },);
			// Temporary directory paths have platform-specific, unbounded prefixes; budget the JSON envelope.
			const normalizedStdout = stdout.replace(exportPath, "registry.json",);
			expectWithinBudget(
				"--output export stdout",
				normalizedStdout,
				TOKEN_BUDGETS.registryExportStdout,
			);

			const fileText = readFileSync(exportPath, "utf-8",);
			const fileTokens = measureAgentText(fileText,).tokens;
			expect(fileTokens, "exported registry must remain a full registry",).toBeGreaterThan(100_000,);
			expect(fileText.trim(),).not.toContain("\n",);
			// The registry only travels over stdout as the file path: stdout must
			// stay hundreds of times smaller than the exported bytes.
			expect(measureAgentText(stdout,).tokens * 1_000,).toBeLessThan(fileTokens,);
		} finally {
			rmSync(exportDir, { recursive: true, force: true, },);
		}
	});

	/**
	 * `recipe create` builds join, fuzzy-join, grouping, pivot, and prepare
	 * payloads from flags, so its usage line carries every builder flag: one line
	 * replaces hand-written payload JSON. `--build [--timeout MS]` adds the build
	 * that otherwise takes a second call; the pivot value-limit forms and every
	 * fuzzy distance DSS stores keep agents from guessing enum values.
	 */
	const LONG_USAGE_BUDGETS: Record<string, number> = { "recipe.create": 280, };

	it("keeps every command description concise without dropping recovery context", async () => {
		const exportDir = join(tmpdir(), `dss-token-budget-registry-desc-${Date.now()}`,);
		mkdirSync(exportDir, { recursive: true, },);
		const registryPath = join(exportDir, "registry.json",);
		try {
			const { stderr, } = await dss(["commands", "run", "--output", registryPath,],);
			expect(stderr,).toBe("",);
			const registry = JSON.parse(readFileSync(registryPath, "utf-8",),) as Record<
				string,
				Record<string, { description?: string; usage?: string; examples?: string[]; }>
			>;

			for (const [resource, actions,] of Object.entries(registry,)) {
				for (const [action, entry,] of Object.entries(actions,)) {
					const key = `${resource}.${action}`;
					const descriptionTokens = measureAgentText(entry.description ?? "",).tokens;
					const usageTokens = measureAgentText(entry.usage ?? "",).tokens;
					const exampleTokens = measureAgentText(JSON.stringify(entry.examples ?? [],),).tokens;
					expect(descriptionTokens, `${key} description is too terse`,).toBeGreaterThanOrEqual(4,);
					expect(descriptionTokens, `${key} description is too verbose`,).toBeLessThanOrEqual(80,);
					expect(usageTokens, `${key} usage is too verbose`,).toBeLessThanOrEqual(
						LONG_USAGE_BUDGETS[key] ?? 160,
					);
					expect(exampleTokens, `${key} examples are too verbose`,).toBeLessThanOrEqual(120,);
				}
			}
		} finally {
			rmSync(exportDir, { recursive: true, force: true, },);
		}
	});

	it("keeps usage failures and stdout failure reports compact", async () => {
		// An empty or comma-only projection must fail usage, never dump the registry.
		for (const fields of ["", ",,",]) {
			const failure = await dssFailure(["commands", "run", "--fields", fields,],);
			expect(failure.code, `--fields ${JSON.stringify(fields,)} must be a usage error`,).toBe(1,);
			expect(failure.stderr,).toBe("",);
			expectWithinBudget(
				`empty/comma-only projection failure (--fields ${JSON.stringify(fields,)})`,
				failure.stdout,
				TOKEN_BUDGETS.fieldsUsageFailure,
			);
			expect(JSON.parse(failure.stdout,) as Record<string, unknown>,).toMatchObject({
				type: "error",
				code: "usage_error",
				exitCode: 1,
			},);
		}

		// Unknown flags stay terse; unknown resources recover with valid options.
		const unknownFlag = await dssFailure(["dataset", "list", "--bogus-flag",],);
		expect(unknownFlag.code,).toBe(1,);
		expect(unknownFlag.stderr,).toBe("",);
		expectWithinBudget("unknown-flag error", unknownFlag.stdout, TOKEN_BUDGETS.unknownFlag,);
		expect(JSON.parse(unknownFlag.stdout,) as Record<string, unknown>,).toMatchObject({
			code: "unknown_flag",
			exitCode: 1,
		},);

		const unknownResource = await dssFailure(["datsaet", "list",],);
		expect(unknownResource.code,).toBe(1,);
		expect(unknownResource.stderr,).toBe("",);
		expectWithinBudget(
			"unknown-resource recovery error",
			unknownResource.stdout,
			TOKEN_BUDGETS.unknownResourceRecovery,
		);
		const recovery = JSON.parse(unknownResource.stdout,) as {
			details?: { validResources?: string[]; };
		};
		expect(Array.isArray(recovery.details?.validResources,),).toBe(true,);

		// doctor, batch, and cleanup failure reports stay single JSON values on
		// stdout with stderr empty, per the agent-contract stdio metadata.
		const doctorConfigDir = join(tmpdir(), `dss-token-budget-config-${Date.now()}`,);
		mkdirSync(doctorConfigDir, { recursive: true, },);
		try {
			const doctor = await dssFailure(["doctor",], {
				env: {
					PATH: process.env.PATH,
					HOME: process.env.HOME,
					DSS_CONFIG_DIR: doctorConfigDir,
					DATAIKU_URL: " ",
					DATAIKU_API_KEY: " ",
				},
			},);
			expect(doctor.code,).toBe(2,);
			expect(doctor.stderr,).toBe("",);
			expectWithinBudget("doctor failure report", doctor.stdout, TOKEN_BUDGETS.doctorFailure,);
			expect(JSON.parse(doctor.stdout,) as { ok: boolean; },).toMatchObject({ ok: false, },);
		} finally {
			rmSync(doctorConfigDir, { recursive: true, force: true, },);
		}

		const batch = await dssFailure([
			"batch",
			"run",
			"--data",
			'[["commands","run","--fields",""]]',
		],);
		expect(batch.code,).toBe(1,);
		expect(batch.stderr,).toBe("",);
		expectWithinBudget("batch failure report", batch.stdout, TOKEN_BUDGETS.batchFailure,);
		expect(JSON.parse(batch.stdout,) as { ok: boolean; steps: unknown[]; },).toMatchObject({
			ok: false,
		},);

		const ledgerPath = join(tmpdir(), `dss-token-budget-ledger-${Date.now()}.json`,);
		try {
			writeFileSync(
				ledgerPath,
				`${
					JSON.stringify({
						ts: "2026-08-13T00:00:00.000Z",
						resource: "dataset",
						action: "create",
						name: "nope",
						dssUrl: "https://other.example.com/",
						cleanup: { argv: ["dataset", "delete", "nope",], },
					},)
				}\n`,
			);
			const cleanup = await dssFailure(
				["cleanup", "run", "--file", ledgerPath, "--apply",],
				{
					env: {
						PATH: process.env.PATH,
						HOME: process.env.HOME,
						DATAIKU_URL: "http://127.0.0.1:1",
						DATAIKU_API_KEY: "test-key",
					},
				},
			);
			expect(cleanup.code,).toBe(2,);
			expect(cleanup.stderr,).toBe("",);
			expectWithinBudget("cleanup failure report", cleanup.stdout, TOKEN_BUDGETS.cleanupFailure,);
			expect(
				JSON.parse(cleanup.stdout,) as { applied: boolean; bindingError?: unknown; },
			).toMatchObject({ applied: false, },);
		} finally {
			rmSync(ledgerPath, { force: true, },);
		}
	});
});
