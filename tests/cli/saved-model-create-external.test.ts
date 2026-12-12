import { describe, expect, it, } from "bun:test";
import { savedModelCreateExternalBody, } from "../../src/cli/commands/saved-model.js";
import { cliEnv, dss, dssFailure, readBody, sendJson, withCliServer, } from "./_harness.js";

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
