import { describe, expect, it, } from "bun:test";
import { commands, } from "../../src/cli/commands/index.js";
import { dss, dssFailure, } from "./_harness.js";

describe("CLI agent-only command surface", () => {
	it("dss with no args emits a JSON usage envelope pointing at commands run", async () => {
		const failure = await dssFailure([],);
		expect(failure.code,).toBe(1,);
		expect(failure.stderr,).toBe("",);
		const report = JSON.parse(failure.stdout,) as Record<string, unknown>;
		expect(report,).toMatchObject({
			error: expect.any(String,),
			code: "usage_error",
			category: "usage",
			exitCode: 1,
			hint:
				"List actions with `dss RESOURCE --help`; get usage and examples with `dss commands run --fields RESOURCE.ACTION`.",
		},);
		expect((report.details as Record<string, unknown>).command,).toBe("dss commands run",);
	});

	it("lists resources, then just the requested actions or compact command in JSON", async () => {
		const root = await dss(["--help",],);
		expect(root.stderr,).toBe("",);
		expect(JSON.parse(root.stdout,),).toMatchObject({
			resources: expect.arrayContaining(["app", "ml-task", "project",],),
			hint: expect.stringContaining("RESOURCE --help",),
		},);
		const app = await dss(["app", "--help",],);
		expect(app.stderr,).toBe("",);
		expect(JSON.parse(app.stdout,),).toEqual({
			resource: "app",
			actions: Object.keys(commands.app,).sort(),
			hint: "dss app ACTION --help",
		},);
		const command = JSON.parse((await dss(["--help", "dataset", "preview",],)).stdout,);
		expect(command.usage,).toContain("--limit N",);
		expect(command.examples,).toContain("dss dataset preview orders --limit 5 --columns id,amount",);
		expect(command.sideEffect,).toBe("read",);
		expect(command,).not.toHaveProperty("flags",);
	});

	it("corrects known concepts without guessing unrelated resources or running them", async () => {
		for (
			const [resource, action, desired,] of [
				["variable", "list", "variable.get",],
				["project", "variables", "variable.get",],
				["folder", "list-contents", "folder.contents",],
				["dataset", "last-build", "dataset.info",],
			]
		) {
			const failure = await dssFailure([resource, action,],);
			const fix = `dss ${desired.replace(".", " ",)}`;
			expect(failure.code,).toBe(1,);
			expect(JSON.parse(failure.stdout,),).toMatchObject({
				code: "usage_error",
				hint: expect.stringContaining(fix,),
				details: { suggestions: [fix,], },
			},);
			const fields = `${resource}.${action}.usage`;
			const discovery = await dssFailure(["commands", "run", "--fields", fields,],);
			expect(JSON.parse(discovery.stdout,).details.suggestions,).toEqual([`${desired}.usage`,],);
		}
	});

	it("--version and version command emit JSON", async () => {
		for (const args of [["--version",], ["version",], ["version", "run",],]) {
			const { stdout, stderr, } = await dss(args,);
			expect(stderr,).toBe("",);
			const version = JSON.parse(stdout,) as Record<string, unknown>;
			expect(version.version,).toEqual(expect.any(String,),);
			expect(version,).toHaveProperty("gitRevision",);
		}
	});

	it("commands run --fields prints scoped machine-readable registry metadata", async () => {
		const { stdout, stderr, } = await dss(
			[
				"commands",
				"run",
				"--fields",
				"version.run,auth,auth.login,dataset.list,agent.contract,recipe.get-payload",
				"--full",
			],
		);
		expect(stderr,).toBe("",);
		const registry = JSON.parse(stdout,) as Record<string, Record<string, unknown>>;
		expect(registry["version.run"],).toMatchObject({
			resource: "version",
			action: "run",
			usage: "dss version",
			requiresAuth: false,
			outputShape: "object",
		},);
		// A bare resource lists its actions, not their full entries.
		expect(registry.auth,).toEqual({
			login: {
				usage: expect.stringMatching(/^dss auth login /,),
				description: expect.any(String,),
				sideEffect: "auth",
			},
		},);
		expect(registry["auth.login"],).toMatchObject({
			resource: "auth",
			action: "login",
			requiredFlags: ["url", "api-key",],
			outputShape: "object",
		},);
		expect(registry["dataset.list"],).toMatchObject({
			resource: "dataset",
			action: "list",
		},);
		expect(registry["agent.contract"],).toMatchObject({
			resource: "agent",
			action: "contract",
			requiresAuth: false,
			agentContractVersion: 8,
		},);
		expect(registry["recipe.get-payload"],).toHaveProperty("unsafeOutputs",);
	});

	it("agent contract prints the versioned agent protocol", async () => {
		const { stdout, stderr, } = await dss(["agent", "contract",],);
		expect(stderr,).toBe("",);
		const contract = JSON.parse(stdout,) as Record<string, unknown>;
		expect(contract,).toMatchObject({
			protocol: "dataiku-sdk-agent",
			agentContractVersion: 8,
		},);
		expect(contract,).toHaveProperty("commands.actions.agent",);
		expect(contract,).toHaveProperty("schemas.agentContract",);
		expect(contract,).toHaveProperty("schemas.traceEvent",);
	});
	it("keeps global recovery fields for missing scoped discovery metadata", async () => {
		const summary = await dss(["commands", "run",],);
		const scoped = await dss(["commands", "run", "--fields", "dataset.create.noSuchField",],);
		expect(JSON.parse(scoped.stdout,),).toEqual({ "dataset.create.noSuchField": null, },);
		const event = JSON.parse(scoped.stderr,) as { warnings: Array<Record<string, unknown>>; };
		expect(event.warnings,).toContainEqual(expect.objectContaining({
			code: "field_projection_missing",
			fields: ["dataset.create.noSuchField",],
			availableFields: Object.keys(JSON.parse(summary.stdout,) as Record<string, unknown>,).sort(),
		},),);
	});
	it("warns when --fields names are absent instead of silently returning null", async () => {
		const { stdout, stderr, } = await dss([
			"version",
			"--fields",
			"version,capabilities",
		],);
		expect(JSON.parse(stdout,),).toMatchObject({
			version: expect.any(String,),
			capabilities: null,
		},);
		const event = JSON.parse(stderr,) as {
			type: string;
			warnings: Array<Record<string, unknown>>;
		};
		expect(event.type,).toBe("warning",);
		expect(event.warnings,).toContainEqual(expect.objectContaining({
			code: "field_projection_missing",
			fields: ["capabilities",],
			availableFields: expect.arrayContaining(["version", "runtime",],),
		},),);
	});

	it("--report-json is rejected as an unknown flag", async () => {
		const failure = await dssFailure(["commands", "run", "--report-json",],);
		expect(failure.code,).toBe(1,);
		expect(failure.stderr,).toBe("",);
		const report = JSON.parse(failure.stdout,) as Record<string, unknown>;
		expect(report,).toMatchObject({
			error: "Unknown flag: --report-json",
			code: "unknown_flag",
			category: "usage",
			exitCode: 1,
		},);
	});

	it("DSS_REPORT_JSON no longer changes success or failure output", async () => {
		const success = await dss(["commands", "run",], {
			env: {
				...process.env,
				DSS_REPORT_JSON: "1",
				DATAIKU_URL: "",
				DATAIKU_API_KEY: "",
				DATAIKU_PROJECT_KEY: "",
				DATAIKU_DISABLE_ENV: "1",
			},
		},);
		expect(success.stderr,).toBe("",);
		expect(JSON.parse(success.stdout,),).toHaveProperty("commands",);

		const failure = await dssFailure(["project", "list",], {
			env: {
				...process.env,
				DSS_REPORT_JSON: "1",
				DATAIKU_URL: "",
				DATAIKU_API_KEY: "",
				DATAIKU_PROJECT_KEY: "",
				DATAIKU_DISABLE_ENV: "1",
			},
		},);
		expect(failure.code,).toBe(1,);
		expect(failure.stderr,).toBe("",);
		const report = JSON.parse(failure.stdout,) as Record<string, unknown>;
		expect(report,).toMatchObject({
			code: "missing_required_flag",
			exitCode: 1,
		},);
	});

	it("unknown resource and action envelopes include valid options", async () => {
		const unknownResource = await dssFailure(["not-a-resource",],);
		expect(unknownResource.code,).toBe(1,);
		expect(unknownResource.stderr,).toBe("",);
		const resourceReport = JSON.parse(unknownResource.stdout,) as Record<string, unknown>;
		expect(resourceReport,).toMatchObject({
			error: expect.any(String,),
			code: "usage_error",
			category: "usage",
			exitCode: 1,
		},);
		expect((resourceReport.details as Record<string, unknown>).validResources,).toEqual(
			expect.arrayContaining(["project", "commands", "install-skill",],),
		);

		const unknownAction = await dssFailure(["project", "not-an-action",],);
		expect(unknownAction.code,).toBe(1,);
		expect(unknownAction.stderr,).toBe("",);
		const actionReport = JSON.parse(unknownAction.stdout,) as Record<string, unknown>;
		expect(actionReport,).toMatchObject({
			error: expect.any(String,),
			code: "usage_error",
			category: "usage",
			exitCode: 1,
		},);
		expect((actionReport.details as Record<string, unknown>).validActions,).toEqual(
			expect.arrayContaining(["list", "get",],),
		);

		const specialRunAction = await dssFailure(["version", "bogus",],);
		expect(specialRunAction.code,).toBe(1,);
		expect(specialRunAction.stderr,).toBe("",);
		const specialReport = JSON.parse(specialRunAction.stdout,) as Record<string, unknown>;
		expect(specialReport,).toMatchObject({
			error: expect.any(String,),
			code: "usage_error",
			category: "usage",
			exitCode: 1,
		},);
		expect((specialReport.details as Record<string, unknown>).validActions,).toEqual(["run",],);
	});
});

describe("CLI command registry discovery", () => {
	it("registry exposes flags and recipe actions instead of help text", async () => {
		const { stdout, stderr, } = await dss(
			[
				"commands",
				"run",
				"--fields",
				"agent.contract,project.list,recipe.get-payload,recipe.set-payload",
				"--full",
			],
		);
		expect(stderr,).toBe("",);
		const registry = JSON.parse(stdout,) as Record<
			string,
			{
				flags?: Array<{ name: string; kind: string; }>;
				action?: string;
				agentContractVersion?: number;
			}
		>;
		// Global flags are listed once in the agent contract, not in every entry.
		const projectFlags = registry["project.list"].flags?.map((flag,) => flag.name,) ?? [];
		expect(projectFlags,).not.toContain("verbose",);
		expect(projectFlags,).not.toContain("help",);
		expect(projectFlags,).not.toContain("report-json",);
		expect(projectFlags,).not.toContain("json",);
		expect(projectFlags,).not.toContain("raw",);
		const contract = JSON.parse(
			(await dss(["agent", "contract", "--fields", "commands.globalFlags",],)).stdout,
		) as { "commands.globalFlags": Array<{ name: string; }>; };
		expect(contract["commands.globalFlags"].map((flag,) => flag.name,),).toEqual(
			expect.arrayContaining(["verbose", "fields", "url", "api-key",],),
		);
		expect(registry["recipe.get-payload"].action,).toBe("get-payload",);
		expect(registry["recipe.set-payload"].action,).toBe("set-payload",);
		expect(registry["agent.contract"].agentContractVersion,).toBe(8,);
	});
});

describe("CLI command registry short flags", () => {
	it("registry exposes supported short-alias-backed flags without help metadata", async () => {
		const { stdout, stderr, } = await dss(["commands", "run", "--fields", "project.get", "--full",],);
		expect(stderr,).toBe("",);
		const registry = JSON.parse(stdout,) as Record<string, { flags?: Array<{ name: string; }>; }>;
		const projectFlags = registry["project.get"].flags?.map((flag,) => flag.name,) ?? [];
		expect(projectFlags,).toContain("project-key",);
		expect(projectFlags,).not.toContain("help",);
	});
});

describe("CLI registry required-input usage accuracy", () => {
	it("marks handler-required payload/file/SQL inputs as required in usage", () => {
		const registry = commands as unknown as Record<
			string,
			Record<string, { usage: string; }>
		>;
		// Each handler unconditionally requires its payload/file/SQL input (requireArgs /
		// explicit validation), so the registry usage must advertise it as a required
		// "(...)" group rather than an optional "[...]" group.
		const expectedRequired = [
			["code-env", "set-definition", "(--data JSON|--data-file PATH|--stdin)",],
			["code-env", "set-packages", "(--packages PKGS|--package PKG|--file PATH)",],
			[
				"dashboard",
				"update",
				"(--name NAME|--listed true|false|--data JSON|--data-file PATH|--stdin)",
			],
			["dataset", "refresh-schema", "(--data JSON | --data-file PATH | --stdin)",],
			["dataset", "update", "(--data '{...}' | --data-file PATH | --stdin)",],
			["folder", "update", "(--data JSON | --data-file PATH | --stdin)",],
			[
				"insight",
				"update",
				"(--name NAME|--listed true|false|--params JSON|--content TEXT|--file PATH|--content-type MIME|--data JSON|--data-file PATH|--stdin)",
			],
			["notebook", "save-jupyter", "(--data '{...}' | --data-file PATH | --stdin)",],
			["notebook", "save-sql", "(--data '{...}' | --data-file PATH | --stdin)",],
			["recipe", "clone", "(source|--from SOURCE)",],
			["recipe", "update", "(--data '{...}' | --data-file PATH | --stdin)",],
			["scenario", "update", "(--data '{...}' | --data-file PATH | --stdin)",],
			["sql", "query", "(SQL | --sql QUERY | --sql-file PATH | --sql - | --stdin)",],
			[
				"wiki",
				"update",
				"(--name NAME | --content TEXT | --file PATH | --data JSON | --data-file PATH | --stdin)",
			],
		];
		for (const [resource, action, requiredGroup,] of expectedRequired) {
			const usage = registry[resource]?.[action]?.usage ?? "";
			expect(usage, `${resource} ${action} must advertise required input group`,).toContain(
				requiredGroup,
			);
		}
	});

	it("dashboard raw-data example includes the required name", async () => {
		const { stdout, } = await dss([
			"commands",
			"run",
			"--fields",
			"dashboard.create.structuredExamples",
		],);
		const registry = JSON.parse(stdout,) as {
			"dashboard.create.structuredExamples"?: Array<{ payload?: Record<string, unknown>; }>;
		};
		const examples = registry["dashboard.create.structuredExamples"] ?? [];
		const payload = examples.find((example,) => example.payload,)?.payload;
		expect(payload,).toMatchObject({
			name: "Orders dashboard",
			pages: [{
				grid: {
					tiles: [{ tileType: "INSIGHT", insightType: "dataset_table", insightId: "INSIGHT_ID", },],
				},
			},],
		},);
	});

	it("never advertises an optional payload group for a handler-required payload", () => {
		const registry = commands as unknown as Record<
			string,
			Record<string, { usage: string; }>
		>;
		// Commands whose payload/file group is genuinely optional (handler accepts an
		// absent payload); everything else must not bracket-mark a payload input.
		const optionalPayload = new Set([
			"project create",
			"project duplicate",
			"project export",
			"project import",
			"streaming-endpoint create",
			"continuous-activity start",
			"meaning create",
			"messaging-channel create",
			"wiki create",
			"dashboard create",
			"insight create",
			"code-env create",
			"saved-model create-external",
			"macro run",
			"macro run-and-wait",
			// Run parameters and the extra create fields are optional.
			"scenario run",
			"scenario run-and-wait",
			"scenario create",
			// Without --data DSS runs every check configured on the dataset.
			"metrics dataset-run-checks",
		],);
		const payloadTokens =
			/--data\b|--stdin\b|--file(?!-)\b|--content\b|--sql\b|\[SQL\b|--packages\b|--package\b|--params\b/;
		for (const [resource, actions,] of Object.entries(registry,)) {
			for (const [action, meta,] of Object.entries(actions,)) {
				if (/validate/.test(action,)) continue; // validation commands are out of audit scope
				if (optionalPayload.has(`${resource} ${action}`,)) continue;
				const bracketed = meta.usage.match(/\[[^\]]*\]/g,) ?? [];
				const offending = bracketed.filter((group,) => payloadTokens.test(group,),);
				expect(
					offending,
					`${resource} ${action} marks a handler-required payload optional: ${offending.join(" ",)}`,
				).toEqual([],);
			}
		}
	});
});
