import { describe, expect, it, } from "bun:test";
import { chmodSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync, } from "node:fs";
import { join, } from "node:path";
import { cliEnv, dss, dssFailure, sendJson, tmpdir, withCliServer, } from "./_harness.js";

const API_KEY = "reflected-api-key-7f1f6b9e";
const JSON_SECRET = "submitted-password-4d9240d1";
const DSN = "postgresql://dbuser:dbpass@db.invalid/app";

function reflectedEnv(url: string,): NodeJS.ProcessEnv {
	return { ...cliEnv(url,), DATAIKU_API_KEY: API_KEY, };
}

describe("final CLI secret boundary", () => {
	it("scrubs a reflected bearer key from stdout and private generic output files", async () => {
		await withCliServer((req, res,) => {
			expect(req.headers.authorization,).toBe(`Bearer ${API_KEY}`,);
			sendJson(res, [
				{ projectKey: API_KEY, name: "Ordinary project", },
				{ projectKey: "SAFE", name: DSN, },
			],);
		}, async (url,) => {
			const printed = await dss(["project", "list",], { env: reflectedEnv(url,), },);
			expect(printed.stdout + printed.stderr,).not.toContain(API_KEY,);
			expect(JSON.parse(printed.stdout,),).toEqual([
				{ projectKey: "[redacted]", name: "Ordinary project", },
				{ projectKey: "SAFE", name: "postgresql://[redacted]@db.invalid/app", },
			],);

			const directory = mkdtempSync(join(tmpdir(), "dss-secret-output-",),);
			const output = join(directory, "projects.json",);
			try {
				writeFileSync(output, "stale", { mode: 0o644, },);
				chmodSync(output, 0o644,);
				const receipt = await dss(["project", "list", "--output", output,], {
					env: reflectedEnv(url,),
				},);
				const fileText = readFileSync(output, "utf8",);
				expect(fileText + receipt.stdout + receipt.stderr,).not.toContain(API_KEY,);
				expect(JSON.parse(fileText,),).toEqual(JSON.parse(printed.stdout,),);
				if (process.platform !== "win32") {
					expect(statSync(output,).mode & 0o777,).toBe(0o600,);
				}
			} finally {
				rmSync(directory, { recursive: true, force: true, },);
			}
		},);
	});

	it("scrubs API and JSON credentials from schema-valid success fields", async () => {
		await withCliServer((req, res,) => {
			expect(req.method,).toBe("POST",);
			expect(req.headers.authorization,).toBe(`Bearer ${API_KEY}`,);
			sendJson(res, {
				projectKey: API_KEY,
				echoedPassword: JSON_SECRET,
				endpoint: DSN,
				status: "created",
				[API_KEY]: "secret object key",
			},);
		}, async (url,) => {
			const result = await dss([
				"project",
				"create",
				"NEW_PROJECT",
				"New Project",
				"--owner",
				"owner",
				"--data",
				JSON.stringify({ dbPassword: JSON_SECRET, region: "us-east", },),
			], { env: reflectedEnv(url,), },);
			const text = result.stdout + result.stderr;
			expect(text,).not.toContain(API_KEY,);
			expect(text,).not.toContain(JSON_SECRET,);
			const parsed = JSON.parse(result.stdout,) as Record<string, unknown>;
			expect(parsed,).toMatchObject({
				projectKey: "[redacted]",
				echoedPassword: "[redacted]",
				endpoint: "postgresql://[redacted]@db.invalid/app",
				status: "created",
				"[redacted]": "secret object key",
			},);
		},);
	});

	it("scrubs reflected credentials from error request identifiers", async () => {
		await withCliServer((req, res,) => {
			expect(req.headers.authorization,).toBe(`Bearer ${API_KEY}`,);
			sendJson(res, { message: "request rejected", requestId: API_KEY, }, 400,);
		}, async (url,) => {
			const failure = await dssFailure(["project", "list",], { env: reflectedEnv(url,), },);
			expect(failure.stdout + failure.stderr,).not.toContain(API_KEY,);
			expect(JSON.parse(failure.stdout,),).toMatchObject({
				category: "dss",
				status: 400,
				requestId: "[redacted]",
				retryable: false,
			},);
		},);
	});
});
