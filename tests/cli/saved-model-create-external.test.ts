import { describe, expect, it, } from "bun:test";
import { savedModelCreateExternalBody, } from "../../src/cli/commands/saved-model.js";
import { savedModelIncarnationHash, } from "../../src/utils/saved-model-incarnation.js";
import {
	cliEnv,
	dss,
	dssFailure,
	join,
	mkdirSync,
	readBody,
	readFileSync,
	rmSync,
	sendJson,
	tmpdir,
	withCliServer,
	writeFileSync,
} from "./_harness.js";

const CONFIG = { protocol: "sagemaker", region: "eu-west-1", endpoint: { name: "ep", }, };
const CONFIG_JSON = JSON.stringify(CONFIG,);
const BASE = [
	"saved-model",
	"create-external",
	"Proxy",
	"--type",
	"PROXY_MODEL",
	"--project-key",
	"TEST",
];
const EXPECTED_PAYLOAD = {
	savedModelType: "PROXY_MODEL",
	name: "Proxy",
	proxyModelConfiguration: CONFIG,
};

type Mode = "plan" | "dry-run" | "apply";
const MODES: Mode[] = ["plan", "dry-run", "apply",];

function modeArgs(mode: Mode,): string[] {
	return mode === "apply" ? [] : [`--${mode}`,];
}

/** Runs the command in one mode and returns the payload that mode would send. */
async function payloadFor(mode: Mode, args: string[],): Promise<unknown> {
	const requests: Array<{ method: string; path: string; body: unknown; }> = [];
	let payload: unknown;
	await withCliServer(async (req, res,) => {
		requests.push({
			method: req.method ?? "",
			path: req.url ?? "",
			body: JSON.parse(await readBody(req,),),
		},);
		sendJson(res, { id: "SM1", },);
	}, async (url,) => {
		const { stdout, } = await dss([...BASE, ...args, ...modeArgs(mode,),], { env: cliEnv(url,), },);
		const result = JSON.parse(stdout,) as Record<string, unknown>;
		payload = mode === "apply" ? requests[0]?.body : result["payload"];
		expect(requests.length,).toBe(mode === "apply" ? 1 : 0,);
		if (mode === "apply") {
			expect(requests[0],).toMatchObject({
				method: "POST",
				path: "/public/api/projects/TEST/savedmodels/",
			},);
		}
	},);
	return payload;
}

async function failureFor(mode: Mode, args: string[], base = BASE,): Promise<string> {
	// Unreachable server: a validation error must surface before any request.
	const failure = await dssFailure([...base, ...args, ...modeArgs(mode,),], {
		env: cliEnv("http://127.0.0.1:1",),
	},);
	expect(failure.code,).toBe(1,);
	const report: { error: string; } = JSON.parse(failure.stdout,);
	return report.error;
}

describe("saved-model create-external --configuration", () => {
	it("sends an inline --configuration object in plan, dry-run and apply", async () => {
		for (const mode of MODES) {
			expect(await payloadFor(mode, ["--configuration", CONFIG_JSON,],),).toEqual(
				EXPECTED_PAYLOAD,
			);
		}
	});

	it("keeps --data as the alternate input in every mode", async () => {
		for (const mode of MODES) {
			expect(await payloadFor(mode, ["--data", CONFIG_JSON,],),).toEqual(EXPECTED_PAYLOAD,);
		}
	});

	it("includes prediction-type and omits the configuration for MLFLOW_PYFUNC", async () => {
		const args = ["--prediction-type", "REGRESSION",];
		const planned = await dss([
			"saved-model",
			"create-external",
			"Flow",
			"--type",
			"MLFLOW_PYFUNC",
			...args,
			"--plan",
			"--project-key",
			"TEST",
		], { env: cliEnv("http://127.0.0.1:1",), },);
		const report: { payload: unknown; } = JSON.parse(planned.stdout,);
		expect(report.payload,).toEqual({
			savedModelType: "MLFLOW_PYFUNC",
			name: "Flow",
			predictionType: "REGRESSION",
		},);
	});

	const cases: Array<[string[], string,]> = [
		[["--configuration", "[1,2]",], "Expected JSON object in --configuration.",],
		[["--configuration", "null",], "Expected JSON object in --configuration.",],
		[["--configuration", "7",], "Expected JSON object in --configuration.",],
		[["--configuration", '"text"',], "Expected JSON object in --configuration.",],
		[["--configuration", "{nope",], "Invalid JSON in --configuration",],
		[["--configuration", "",], "--configuration requires a JSON value.",],
		[["--data", "[1]",], "Expected JSON object in --data.",],
		[["--data", "{nope",], "Invalid JSON in --data",],
		[["--configuration", CONFIG_JSON, "--data", CONFIG_JSON,], "Conflicting input sources",],
	];
	for (const [args, message,] of cases) {
		it(`rejects ${args.join(" ",)} identically in every mode`, async () => {
			for (const mode of MODES) {
				expect(await failureFor(mode, args,), `${mode} ${args.join(" ",)}`,).toContain(message,);
			}
		});
	}

	it("requires a PROXY_MODEL configuration and a valid --type in every mode", async () => {
		for (const mode of MODES) {
			expect(await failureFor(mode, [],),).toContain("--configuration JSON is required",);
			expect(
				await failureFor(
					mode,
					[],
					["saved-model", "create-external", "Proxy", "--type", "BOGUS", "--project-key", "TEST",],
				),
			).toContain("--type must be MLFLOW_PYFUNC or PROXY_MODEL.",);
			expect(
				await failureFor(mode, ["--configuration", CONFIG_JSON, "--prediction-type", "NOPE",],),
			).toContain("--prediction-type must be",);
		}
	});

	it("forwards a __proto__ key as plain data without polluting Object.prototype", () => {
		const body = savedModelCreateExternalBody("Proxy", {
			type: "PROXY_MODEL",
			configuration: '{"__proto__":{"polluted":true},"region":"eu-west-1"}',
		},);
		const config = body.proxyModelConfiguration as Record<string, unknown>;
		expect(Object.hasOwn(config, "__proto__",),).toBe(true,);
		expect(Object.getPrototypeOf(config,),).toBe(Object.prototype,);
		expect(({} as Record<string, unknown>)["polluted"],).toBeUndefined();
		expect(config["region"],).toBe("eu-west-1",);
	});
});

describe("saved-model identity-bound cleanup", () => {
	const CURRENT = {
		id: "SM1",
		name: "Proxy",
		projectKey: "TEST",
		creationTag: { lastModifiedOn: 1_700_000_000_000, versionNumber: 1, },
	};
	const CURRENT_HASH = savedModelIncarnationHash("TEST", "SM1", CURRENT,);
	if (CURRENT_HASH === undefined) throw new Error("CURRENT must have saved-model identity",);

	it("records a verified incarnation-bound cleanup entry", async () => {
		const dir = join(tmpdir(), `dss-saved-model-record-${Date.now()}`,);
		mkdirSync(dir, { recursive: true, },);
		const ledger = join(dir, "cleanup.jsonl",);
		let collectionReads = 0;
		try {
			await withCliServer(async (req, res,) => {
				if (req.method === "GET" && req.url === "/public/api/projects/TEST/savedmodels/") {
					collectionReads++;
					sendJson(res, collectionReads === 1 ? [] : [{ id: "SM1", name: "Proxy", },],);
					return;
				}
				if (req.method === "POST") {
					await readBody(req,);
					sendJson(res, { id: "SM1", projectKey: "TEST", },);
					return;
				}
				if (req.method === "GET" && req.url === "/public/api/projects/TEST/savedmodels/SM1") {
					sendJson(res, CURRENT,);
					return;
				}
				res.statusCode = 500;
				res.end("unexpected request",);
			}, async (url,) => {
				await dss([
					...BASE,
					"--configuration",
					CONFIG_JSON,
					"--record-cleanup",
					ledger,
				], { env: cliEnv(url,), },);
			},);
			const entry = JSON.parse(readFileSync(ledger, "utf-8",),) as {
				projectKey: string;
				cleanup: { argv: string[]; };
			};
			expect(entry.projectKey,).toBe("TEST",);
			expect(entry.cleanup.argv,).toEqual([
				"saved-model",
				"delete",
				"SM1",
				"--if-exists",
				"--expect-saved-model-incarnation",
				CURRENT_HASH,
				"--project-key",
				"TEST",
			],);
		} finally {
			rmSync(dir, { recursive: true, force: true, },);
		}
	});

	it("refuses deletion when the saved-model incarnation changed", async () => {
		const requests: string[] = [];
		await withCliServer((req, res,) => {
			requests.push(`${req.method ?? ""} ${req.url ?? ""}`,);
			sendJson(res, {
				...CURRENT,
				creationTag: { lastModifiedOn: 1_800_000_000_000, versionNumber: 1, },
			},);
		}, async (url,) => {
			const failure = await dssFailure([
				"saved-model",
				"delete",
				"SM1",
				"--if-exists",
				"--expect-saved-model-incarnation",
				CURRENT_HASH,
				"--project-key",
				"TEST",
			], { env: cliEnv(url,), },);
			expect(failure.code,).toBe(1,);
			expect(failure.stdout,).toContain("not the incarnation recorded for cleanup",);
		},);
		expect(requests,).toEqual([
			"GET /public/api/projects/TEST/savedmodels/SM1",
		],);
	});

	it("deletes the model when its recorded incarnation still matches", async () => {
		const requests: string[] = [];
		await withCliServer((req, res,) => {
			requests.push(`${req.method ?? ""} ${req.url ?? ""}`,);
			if (req.method === "GET") {
				sendJson(res, CURRENT,);
				return;
			}
			res.statusCode = 204;
			res.end();
		}, async (url,) => {
			await dss([
				"saved-model",
				"delete",
				"SM1",
				"--if-exists",
				"--expect-saved-model-incarnation",
				CURRENT_HASH,
				"--project-key",
				"TEST",
			], { env: cliEnv(url,), },);
		},);
		expect(requests,).toEqual([
			"GET /public/api/projects/TEST/savedmodels/SM1",
			"DELETE /public/api/projects/TEST/savedmodels/SM1",
		],);
	});

	it("refuses a legacy unbound saved-model ledger before any DSS request", async () => {
		const dir = join(tmpdir(), `dss-saved-model-cleanup-${Date.now()}`,);
		mkdirSync(dir, { recursive: true, },);
		const ledger = join(dir, "cleanup.jsonl",);
		const requests: string[] = [];
		try {
			await withCliServer((req, res,) => {
				requests.push(`${req.method ?? ""} ${req.url ?? ""}`,);
				res.statusCode = 500;
				res.end("cleanup must not start",);
			}, async (url,) => {
				writeFileSync(ledger, `${JSON.stringify({
					ts: "2026-12-22T00:00:00.000Z",
					action: "create-external",
					resource: "saved-model",
					id: "VICTIM",
					projectKey: "TEST",
					dssUrl: url,
					cleanup: {
						argv: [
							"saved-model",
							"delete",
							"VICTIM",
							"--if-exists",
							"--project-key",
							"TEST",
						],
					},
				},)}\n`,);
				const failure = await dssFailure(["cleanup", "--file", ledger, "--apply",], {
					env: cliEnv(url,),
				},);
				expect(failure.code,).toBe(2,);
				const report = JSON.parse(failure.stdout,) as {
					lifecycleError: Record<string, unknown>;
				};
				expect(report.lifecycleError,).toMatchObject({
					resource: "saved-model",
					action: "delete",
					reason: "missing",
				},);
			},);
			expect(requests,).toEqual([],);
		} finally {
			rmSync(dir, { recursive: true, force: true, },);
		}
	});
});
