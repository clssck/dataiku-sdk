import { afterAll, beforeAll, describe, expect, it, } from "bun:test";
import { mkdtemp, readFile, rm, } from "node:fs/promises";
import {
	localValidationCases,
	readOnlyCommandCases,
	registryExpectationsForReadOnlyCase,
} from "../integration-matrix.js";
import { dss, dssFailure, join, tmpdir, withCliServer, } from "./_harness.js";

type CommandMeta = Record<string, unknown> & { flags?: Array<{ name: string; }>; };

let dir: string;
beforeAll(async () => {
	dir = await mkdtemp(join(tmpdir(), "dss-offline-",),);
},);
afterAll(async () => {
	await rm(dir, { recursive: true, force: true, },);
},);

// Neither the developer's environment nor a saved DSS profile should supply credentials.
function offlineOptions() {
	return { cwd: dir, env: { DATAIKU_DISABLE_ENV: "1", DSS_CONFIG_DIR: dir, }, };
}

describe("CLI discoverability", () => {
	let registry: Record<string, Record<string, CommandMeta>>;
	beforeAll(async () => {
		const outputPath = join(dir, "commands.json",);
		const { stdout, stderr, } = await dss(
			["commands", "run", "--output", outputPath,],
			offlineOptions(),
		);
		expect(stderr, "commands run --output stderr",).toBe("",);
		expect(stdout.trim().length, "commands run --output stdout",).toBeGreaterThan(0,);
		expect(JSON.parse(stdout,),).toEqual({ path: outputPath, },);
		registry = JSON.parse(await readFile(outputPath, "utf-8",),);
	}, 60_000,);

	it("prints a registry for every command without resolving DSS resources", () => {
		expect(Object.keys(registry,).length,).toBeGreaterThan(0,);
		for (const [resource, actions,] of Object.entries(registry,)) {
			for (const [action, meta,] of Object.entries(actions,)) {
				const flagNames = meta.flags?.map((flag,) => flag.name,) ?? [];
				expect(flagNames, `${resource} ${action} flags`,).not.toContain("help",);
				expect(flagNames, `${resource} ${action} flags`,).not.toContain("report-json",);
			}
		}
	});

	it("aligns read-only matrix expectations with registry metadata", () => {
		for (const entry of readOnlyCommandCases) {
			const meta = registry[entry.resource]?.[entry.action];
			const expected = registryExpectationsForReadOnlyCase(entry,);
			expect(meta, `${entry.id} registry entry`,).toBeDefined();
			expect(meta?.outputShape, `${entry.id} outputShape`,).toBe(expected.outputShape,);
			expect(meta?.sideEffect, `${entry.id} sideEffect`,).toBe(expected.sideEffect,);
			expect(meta?.destructive, `${entry.id} destructive`,).toBe(expected.destructive,);
			expect(meta?.mutatesDss, `${entry.id} mutatesDss`,).toBe(expected.mutatesDss,);
			expect(meta?.async, `${entry.id} async`,).toBe(expected.async,);
			expect(meta?.dryRun, `${entry.id} dryRun`,).toBe(expected.dryRun,);
			expect(meta?.exitCodes, `${entry.id} exitCodes`,).toEqual(expected.exitCodes,);
			expect(Array.isArray(meta?.requiredFlags,), `${entry.id} requiredFlags`,).toBe(true,);
			expect(Array.isArray(meta?.optionalFlags,), `${entry.id} optionalFlags`,).toBe(true,);
		}
	});
});

describe("CLI local validation", () => {
	for (const scenario of localValidationCases) {
		it(`locally rejects ${scenario.id}`, async () => {
			let requests = 0;
			await withCliServer((_req, res,) => {
				requests++;
				res.writeHead(500,).end("Local validation should not contact DSS",);
			}, async (url,) => {
				// Flow-zone dispatch requires a configured client before validating its handler arguments.
				const result = await dssFailure([
					...scenario.args,
					"--url",
					url,
					"--api-key",
					"test-key",
					"--project-key",
					"TEST",
				], offlineOptions(),);
				expect(result.code, `${scenario.id} exit code`,).toBe(scenario.expectedCode,);
				expect(result.stdout, scenario.id,).toContain(scenario.expectedMessage,);
				expect(result.stderr, scenario.id,).toBe("",);
			},);
			expect(requests, `${scenario.id} DSS requests`,).toBe(0,);
		});
	}
});
