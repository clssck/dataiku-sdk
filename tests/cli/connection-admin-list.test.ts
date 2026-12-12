import { describe, expect, it, } from "bun:test";
import { mkdtempSync, readFileSync, rmSync, } from "node:fs";
import { tmpdir, } from "node:os";
import { join, } from "node:path";
import { summarizeAdminConnections, } from "../../src/cli/commands/connection.js";
import { cliEnv, dss, dssFailure, readBody, sendJson, withCliServer, } from "./_harness.js";

const SECRETS = [
	"PW-s3cret",
	"AKIA-KEYID",
	"tok-abc123",
	"sk-live-777",
	"pk-PEM-BODY",
	"user@host-secret",
];

/** Admin dictionary as DSS returns it: credentials in params and in stray top-level keys. */
const dictionary = {
	"warehouse": {
		name: "warehouse",
		type: "PostgreSQL",
		usableBy: "ALLOWED",
		allowedGroups: ["analysts", "etl", 7, null,],
		credentialsMode: "GLOBAL",
		allowWrite: true,
		allowManagedDatasets: true,
		allowManagedFolders: false,
		maxActivities: 4,
		params: { host: "db.internal", user: "user@host-secret", password: SECRETS[0], },
	},
	"lake": {
		type: "EC2",
		credentialsMode: "PER_USER",
		params: { accessKey: SECRETS[1], secretKey: SECRETS[2], },
		apiKey: SECRETS[3],
		privateKey: SECRETS[4],
	},
	"weird-types": {
		type: { password: SECRETS[0], },
		usableBy: 12,
		allowWrite: "yes",
		allowManagedFolders: null,
		maxActivities: "many",
		allowedGroups: "analysts",
		params: { password: SECRETS[0], },
	},
	"null-entry": null,
	"string-entry": SECRETS[2],
	"array-entry": [SECRETS[3],],
};

function noSecrets(text: string,): void {
	for (const secret of SECRETS) expect(text,).not.toContain(secret,);
}

describe("summarizeAdminConnections", () => {
	const summary = summarizeAdminConnections(dictionary,);

	it("reports a name-sorted, allowlisted non-secret summary per connection", () => {
		expect(summary.map((entry,) => entry.name,),).toEqual([
			"array-entry",
			"lake",
			"null-entry",
			"string-entry",
			"warehouse",
			"weird-types",
		],);
		expect(summary.find((entry,) => entry.name === "warehouse",),).toEqual({
			name: "warehouse",
			type: "PostgreSQL",
			usableBy: "ALLOWED",
			credentialsMode: "GLOBAL",
			allowWrite: true,
			allowManagedDatasets: true,
			allowManagedFolders: false,
			maxActivities: 4,
			allowedGroups: ["analysts", "etl",],
		},);
		expect(summary.find((entry,) => entry.name === "lake",),).toEqual({
			name: "lake",
			type: "EC2",
			credentialsMode: "PER_USER",
		},);
	});

	it("drops wrongly typed fields and flags non-object entries without echoing them", () => {
		expect(summary.find((entry,) => entry.name === "weird-types",),).toEqual({
			name: "weird-types",
		},);
		for (const name of ["null-entry", "string-entry", "array-entry",]) {
			expect(summary.find((entry,) => entry.name === name,),).toEqual({ name, malformed: true, },);
		}
		noSecrets(JSON.stringify(summary,),);
	});

	it("never reads params or any key outside the allowlist", () => {
		const keys = new Set(summary.flatMap((entry,) => Object.keys(entry,),),);
		expect([...keys,].sort(),).toEqual([
			"allowManagedDatasets",
			"allowManagedFolders",
			"allowWrite",
			"allowedGroups",
			"credentialsMode",
			"malformed",
			"maxActivities",
			"name",
			"type",
			"usableBy",
		],);
	});

	it("bounds string and group sizes", () => {
		const [entry,] = summarizeAdminConnections({
			big: {
				type: "x".repeat(5_000,),
				allowedGroups: Array.from({ length: 500, }, (_, i,) => `g${i}${"y".repeat(500,)}`,),
			},
		},);
		expect(entry.type?.length,).toBe(200,);
		expect(entry.allowedGroups,).toHaveLength(50,);
		expect(entry.allowedGroups?.every((group,) => group.length <= 200,),).toBe(true,);
	});

	it("returns an empty list for an empty dictionary", () => {
		expect(summarizeAdminConnections({},),).toEqual([],);
	});
});

describe("dss connection admin-list", () => {
	it("makes exactly one admin request and prints only the summary, also via --fields and --output", async () => {
		const seen: string[] = [];
		const dir = mkdtempSync(join(tmpdir(), "dss-admin-list-",),);
		try {
			await withCliServer(async (req, res,) => {
				seen.push(`${req.method} ${req.url} ${await readBody(req,)}`.trim(),);
				sendJson(res, dictionary,);
			}, async (url,) => {
				const env = cliEnv(url,);
				const full = (await dss(["connection", "admin-list",], { env, },)).stdout;
				noSecrets(full,);
				expect((JSON.parse(full,) as Array<{ name: string; }>).map((entry,) => entry.name,),)
					.toContain("warehouse",);

				const fields = (await dss(
					["connection", "admin-list", "--fields", "name,type,params,password",],
					{ env, },
				)).stdout;
				noSecrets(fields,);
				expect(fields,).not.toContain("db.internal",);

				const outPath = join(dir, "out.json",);
				const written = await dss(["connection", "admin-list", "--output", outPath,], { env, },);
				noSecrets(written.stdout + written.stderr + readFileSync(outPath, "utf-8",),);

				// A read has no dry-run mode: the flag is refused before any request.
				const dry = await dssFailure(["connection", "admin-list", "--dry-run",], { env, },);
				expect(dry.code,).toBe(1,);
				noSecrets(dry.stdout + dry.stderr,);
			},);
		} finally {
			rmSync(dir, { recursive: true, force: true, },);
		}
		expect(new Set(seen,),).toEqual(new Set(["GET /public/api/admin/connections",],),);
		expect(seen.every((line,) => !line.includes("/info",) && !line.includes("test",),),).toBe(true,);
	});

	it("fails clearly, leaking nothing, when DSS answers a non-object payload", async () => {
		for (const payload of [[{ password: SECRETS[0], },], null, SECRETS[1],]) {
			await withCliServer((_req, res,) => sendJson(res, payload,), async (url,) => {
				const failed = await dssFailure(["connection", "admin-list",], { env: cliEnv(url,), },);
				expect(failed.code,).not.toBe(0,);
				expect(failed.stdout + failed.stderr,).toContain("did not return an object",);
				noSecrets(failed.stdout + failed.stderr,);
			},);
		}
	});

	it("passes a 403 through and sends no further request", async () => {
		const seen: string[] = [];
		await withCliServer((req, res,) => {
			seen.push(req.url ?? "",);
			sendJson(res, { message: "Admin required", }, 403,);
		}, async (url,) => {
			const failed = await dssFailure(["connection", "admin-list",], { env: cliEnv(url,), },);
			expect(failed.stdout + failed.stderr,).toContain("403",);
		},);
		expect(seen,).toEqual(["/public/api/admin/connections",],);
	});
});
