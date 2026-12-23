import { describe, expect, it } from "bun:test";
import { mkdtempSync, readFileSync } from "node:fs";
import { commands } from "../../src/cli/commands/index.js";
import { buildMutationPlan } from "../../src/cli/plans.js";
import { writeProjectArchive } from "./_archive-fixtures.js";
import {
	cliEnv,
	dss,
	dssFailure,
	join,
	rmSync,
	sendJson,
	tmpdir,
	withCliServer,
} from "./_harness.js";

function plan(
	resource: string,
	action: string,
	args: string[],
	flags: Record<string, string | boolean>,
): Record<string, unknown> {
	return buildMutationPlan(resource, action, commands[resource][action], args, flags);
}

describe("CLI routes that follow the DSS 15 REST page", () => {
	it("plans user external-users/groups on /admin/external-* with the Python-client filters", () => {
		expect(plan("user", "external-users", [], {})).toMatchObject({
			method: "GET",
			endpoint: "/public/api/admin/external-users",
		});
		expect(
			plan("user", "external-users", [], {
				"user-source-type": "ldap",
				login: "a b",
				email: "a@example.test",
				"group-name": "analysts",
			}).endpoint,
		).toBe(
			"/public/api/admin/external-users?userSourceType=LDAP&login=a+b&email=a%40example.test&groupName=analysts",
		);
		expect(plan("user", "external-groups", [], { "user-source-type": "AZURE_AD" })).toMatchObject({
			method: "GET",
			endpoint: "/public/api/admin/external-groups?userSourceType=AZURE_AD",
		});
	});

	it("rejects an invalid or blank external source filter before any request", () => {
		expect(() => plan("user", "external-users", [], { "user-source-type": "SAML" })).toThrow(
			"LDAP, AZURE_AD or CUSTOM",
		);
		expect(() => plan("user", "external-groups", [], { "user-source-type": true })).toThrow(
			"requires a non-empty value",
		);
		expect(() => plan("user", "external-users", [], { email: " " })).toThrow(
			"requires a non-empty value",
		);
	});

	it("user external-users repeats the read on the pre-15 route only after a 404", async () => {
		const requests: string[] = [];
		await withCliServer(
			(req, res) => {
				requests.push(`${req.method ?? ""} ${req.url ?? ""}`);
				if (req.url?.startsWith("/public/api/admin/users/actions/external-users")) {
					sendJson(res, { hasResult: true, alive: false, result: [] });
					return;
				}
				res.statusCode = 404;
				res.end("not found");
			},
			async (url) => {
				const { stdout } = await dss(["user", "external-users", "--user-source-type", "LDAP"], {
					env: cliEnv(url),
				});
				expect(JSON.parse(stdout)).toMatchObject({ hasResult: true, result: [] });
			},
		);
		expect(requests).toEqual([
			"GET /public/api/admin/external-users?userSourceType=LDAP",
			"GET /public/api/admin/users/actions/external-users?userSourceType=LDAP",
		]);
	});

	it("user external-groups --dry-run names the current route and never calls DSS", async () => {
		const requests: string[] = [];
		await withCliServer(
			(req, res) => {
				requests.push(req.url ?? "");
				res.statusCode = 500;
				res.end("must not be reached");
			},
			async (url) => {
				const { stdout } = await dss(["user", "external-groups", "--dry-run"], {
					env: cliEnv(url),
				});
				expect(JSON.parse(stdout)).toMatchObject({
					dryRun: true,
					method: "GET",
					endpoint: "/public/api/admin/external-groups",
				});
			},
		);
		expect(requests).toEqual([]);
	});

	it("metrics dataset-get/history select a partition and default to NP", async () => {
		const requests: string[] = [];
		await withCliServer(
			(req, res) => {
				requests.push(`${req.method ?? ""} ${req.url ?? ""}`);
				sendJson(res, { metrics: [], values: [] });
			},
			async (url) => {
				const env = cliEnv(url);
				await dss(["metrics", "dataset-get", "events", "--partition", "2026-01-01|EU"], { env });
				await dss(["metrics", "dataset-get", "events"], { env });
				await dss(["metrics", "dataset-get", "events", "--partition", ""], { env });
				await dss(
					["metrics", "dataset-history", "events", "records:COUNT_RECORDS", "--partition", "ALL"],
					{
						env,
					},
				);
				await dss(["metrics", "dataset-history", "events", "records:COUNT_RECORDS"], { env });
				await dss(
					["metrics", "dataset-history", "events", "records:COUNT_RECORDS", "--partition="],
					{
						env,
					},
				);
			},
		);
		expect(requests).toEqual([
			"GET /public/api/projects/TEST/datasets/events/metrics/last/2026-01-01%7CEU",
			"GET /public/api/projects/TEST/datasets/events/metrics/last/NP",
			"GET /public/api/projects/TEST/datasets/events/metrics/last/NP",
			"GET /public/api/projects/TEST/datasets/events/metrics/history/ALL?metricLookup=records%3ACOUNT_RECORDS",
			"GET /public/api/projects/TEST/datasets/events/metrics/history/NP?metricLookup=records%3ACOUNT_RECORDS",
			"GET /public/api/projects/TEST/datasets/events/metrics/history/NP?metricLookup=records%3ACOUNT_RECORDS",
		]);
	});

	it("metrics rejects blank and dot-segment partitions without contacting DSS", async () => {
		const requests: string[] = [];
		await withCliServer(
			(req, res) => {
				requests.push(req.url ?? "");
				sendJson(res, {});
			},
			async (url) => {
				const env = cliEnv(url);
				for (const args of [
					["dataset-get", "events"],
					["dataset-history", "events", "count"],
				]) {
					for (const partition of [" ", ".", ".."]) {
						const failure = await dssFailure(["metrics", ...args, "--partition", partition], {
							env,
						});
						expect(failure.code).toBe(1);
						expect(JSON.parse(failure.stdout)).toMatchObject({ category: "usage" });
					}
				}
			},
		);
		expect(requests).toEqual([]);
	});

	it("project export keeps POST by default and uses the documented GET with --method GET", async () => {
		const dir = mkdtempSync(join(tmpdir(), "dss-export-drift-"));
		try {
			const fixture = join(dir, "fixture.zip");
			await writeProjectArchive(fixture, "SRC");
			const bytes = readFileSync(fixture);
			const requests: string[] = [];
			await withCliServer(
				(req, res) => {
					requests.push(`${req.method ?? ""} ${req.url ?? ""}`);
					res.statusCode = 200;
					res.setHeader("Content-Type", "application/zip");
					res.end(bytes);
				},
				async (url) => {
					const env = cliEnv(url);
					await dss(["project", "export", "SRC", "--output", join(dir, "post.zip")], { env });
					await dss(
						[
							"project",
							"export",
							"SRC",
							"--output",
							join(dir, "get.zip"),
							"--method",
							"get",
							"--data",
							'{"exportUploads":false,"exportManagedFS":true}',
						],
						{ env },
					);
					for (const [method, data] of [
						["PUT", undefined],
						["GET", '{"exportGitRepository":true}'],
					] as const) {
						const failure = await dssFailure(
							[
								"project",
								"export",
								"SRC",
								"--output",
								join(dir, "never.zip"),
								"--method",
								method,
								...(data ? ["--data", data] : []),
							],
							{ env },
						);
						expect(failure.code).toBe(1);
					}
				},
			);
			expect(requests).toEqual([
				"POST /public/api/projects/SRC/export",
				"GET /public/api/projects/SRC/export?exportUploads=false&exportManaged=true",
			]);
			expect(readFileSync(join(dir, "get.zip")).equals(bytes)).toBe(true);
		} finally {
			rmSync(dir, { recursive: true, force: true });
		}
	});
});
