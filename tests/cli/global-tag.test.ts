import { describe, expect, it } from "bun:test";
import { buildCommandRegistry } from "../../src/cli/contract.js";
import {
	cliEnv,
	dss,
	dssFailure,
	dssWithInput,
	readBody,
	sendJson,
	withCliServer,
} from "./_harness.js";

const BASE = "/public/api/admin/global-tag-categories";

function hermetic(url: string): NodeJS.ProcessEnv {
	// Explicit URL and fake key: the repo .env never supplies credentials.
	return cliEnv(url);
}

async function json(argv: string[], url: string): Promise<Record<string, unknown>> {
	return JSON.parse((await dss(argv, { env: hermetic(url) })).stdout) as Record<string, unknown>;
}

async function failure(argv: string[], url: string): Promise<Record<string, unknown>> {
	const result = await dssFailure(argv, { env: hermetic(url) });
	return JSON.parse(result.stdout) as Record<string, unknown>;
}

describe("dss global-tag registry contract", () => {
	const actions = buildCommandRegistry()["global-tag"];

	it("registers the nine admin actions with correct side effects and cleanup-ledger support on the creates only", () => {
		expect(Object.keys(actions).sort()).toEqual([
			"create",
			"create-tag",
			"delete",
			"delete-tag",
			"get",
			"get-tag",
			"list",
			"update",
			"update-tag",
		]);
		for (const name of ["list", "get", "get-tag"]) {
			expect(actions[name].sideEffect, name).toBe("read");
		}
		for (const name of Object.keys(actions).filter((n) => !/^(list|get)/.test(n))) {
			expect(actions[name].sideEffect, name).toBe("write");
			expect(
				actions[name].flags.some((f) => f.name === "record-cleanup"),
				name,
			).toBe(name.startsWith("create"));
			expect(actions[name].requiresProject, name).toBe(false);
		}
		expect(actions["delete"].destructive).toBe("destructive");
		expect(actions["delete-tag"].destructive).toBe("destructive");
		expect(actions["delete-tag"].flags.find((f) => f.name === "deletion-mode")).toMatchObject({
			enumValues: ["KEEP", "REMOVE", "REASSIGN"],
		});
	});
});

describe("dss global-tag --plan / --dry-run never send a request", () => {
	const cases: Array<{
		argv: string[];
		expected: Record<string, unknown>;
	}> = [
		{
			argv: [
				"create",
				"--data",
				'{"name":"department","globalTags":[{"name":"sales"}],"appliesTo":["PROJECT"]}',
			],
			expected: {
				method: "POST",
				endpoint: BASE,
				categoryName: "department",
				payload: {
					name: "department",
					globalTags: [{ name: "sales" }],
					appliesTo: ["PROJECT"],
				},
			},
		},
		{
			argv: ["update", "dept/x", "--data", '{"name":"bu"}'],
			expected: { method: "PUT", endpoint: `${BASE}/dept%2Fx`, payload: { name: "bu" } },
		},
		{
			argv: ["delete", "dept"],
			expected: { method: "DELETE", endpoint: `${BASE}/dept`, categoryName: "dept" },
		},
		{
			argv: ["delete", "dept", "--deletion-mode", "REASSIGN", "--reassign-to", "a b"],
			expected: {
				method: "DELETE",
				endpoint: `${BASE}/dept?deletionMode=REASSIGN&reassignTo=a%20b`,
				deletionMode: "REASSIGN",
				reassignTo: "a b",
			},
		},
		{
			argv: ["create-tag", "dept", "--data", '{"name":"eng","color":"#0f6d82"}'],
			expected: {
				method: "POST",
				endpoint: `${BASE}/dept/tags`,
				categoryName: "dept",
				tagName: "eng",
				payload: { name: "eng", color: "#0f6d82" },
			},
		},
		{
			argv: ["update-tag", "dept", "eng", "--data", '{"color":"#119911"}'],
			expected: {
				method: "PUT",
				endpoint: `${BASE}/dept/tags/eng`,
				payload: { color: "#119911" },
			},
		},
		{
			argv: ["delete-tag", "dept", "eng", "--deletion-mode", "REMOVE"],
			expected: {
				method: "DELETE",
				endpoint: `${BASE}/dept/tags/eng?deletionMode=REMOVE`,
				tagName: "eng",
				deletionMode: "REMOVE",
			},
		},
	];

	it("previews the exact request for every write, under both --plan and --dry-run", async () => {
		const requests: string[] = [];
		await withCliServer(
			(req, res) => {
				requests.push(`${req.method ?? ""} ${req.url ?? ""}`);
				sendJson(res, {});
			},
			async (url) => {
				const jobs = cases.flatMap(({ argv, expected }) =>
					["--plan", "--dry-run"].map((mode) => async () => {
						const plan = await json(["global-tag", ...argv, mode], url);
						expect(plan, `${argv.join(" ")} ${mode}`).toMatchObject({
							plan: true,
							resource: "global-tag",
							action: argv[0],
							async: "none",
							...expected,
						});
						expect(plan.plannedAndDryRun === true, mode).toBe(mode === "--dry-run");
					}),
				);
				let next = 0;
				await Promise.all(
					Array.from({ length: 6 }, async () => {
						while (next < jobs.length) await jobs[next++]();
					}),
				);
			},
		);
		expect(requests).toEqual([]);
	}, 120_000);

	it("rejects invalid bodies and options in the preview, before any request", async () => {
		const requests: string[] = [];
		await withCliServer(
			(req, res) => {
				requests.push(`${req.method ?? ""} ${req.url ?? ""}`);
				sendJson(res, {});
			},
			async (url) => {
				const bad: Array<[string[], RegExp]> = [
					[["create", "--data", "{}"], /body\.name/],
					[["create", "--data", "[1]"], /object|JSON/i],
					[["create", "--data", "{nope"], /JSON/i],
					[["create"], /--data(,| or) .*--stdin/],
					[["update", "dept", "--data", "{}"], /at least one property/],
					[["create-tag", "dept", "--data", '{"color":"#000"}'], /body\.name/],
					[["update-tag", "dept", "eng", "--data", "{}"], /at least one property/],
					[["delete", "dept", "--deletion-mode", "keep"], /deletionMode must be one of/],
					[["delete", "dept", "--deletion-mode", "REASSIGN"], /requires reassignTo/],
					[
						["delete", "dept", "--deletion-mode", "REASSIGN", "--reassign-to", "dept"],
						/another category/,
					],
					[["delete", "dept", "--reassign-to", "x"], /only valid with deletionMode REASSIGN/],
					[
						["delete-tag", "dept", "eng", "--deletion-mode", "KEEP", "--reassign-to", "x"],
						/only valid/,
					],
					[["delete-tag", "dept", "eng", "--deletion-mode", "DROP"], /deletionMode must be one of/],
					[["delete-tag", "dept", "  "], /tagName/],
				];
				const jobs = bad.flatMap(([argv, message]) =>
					[[], ["--plan"], ["--dry-run"]].map((mode) => async () => {
						const report = await failure(["global-tag", ...argv, ...mode], url);
						expect(
							String(report.error ?? report.message),
							`${argv.join(" ")} ${mode.join(" ")}`,
						).toMatch(message);
					}),
				);
				let next = 0;
				await Promise.all(
					Array.from({ length: 6 }, async () => {
						while (next < jobs.length) await jobs[next++]();
					}),
				);
			},
		);
		expect(requests).toEqual([]);
	}, 120_000);

	it("rejects empty identifiers of read actions before any request", async () => {
		const requests: string[] = [];
		await withCliServer(
			(req, res) => {
				requests.push(`${req.method ?? ""} ${req.url ?? ""}`);
				sendJson(res, {});
			},
			async (url) => {
				expect(String((await failure(["global-tag", "get", ""], url)).error)).toMatch(
					/categoryName/,
				);
				expect(String((await failure(["global-tag", "get-tag", "dept", " "], url)).error)).toMatch(
					/tagName/,
				);
			},
		);
		expect(requests).toEqual([]);
	});

	it("rejects --plan on read actions", async () => {
		await withCliServer(
			(_req, res) => sendJson(res, {}),
			async (url) => {
				const report = await failure(["global-tag", "get-tag", "dept", "eng", "--plan"], url);
				expect(String(report.error ?? report.message)).toMatch(/--plan is only supported/);
			},
		);
	});
});

describe("dss global-tag live handlers against a local DSS", () => {
	it("creates a category and a tag, updates, and returns an acknowledgement for empty PUT replies", async () => {
		const seen: Array<{ method: string; url: string; body: string }> = [];
		await withCliServer(
			async (req, res) => {
				const body = await readBody(req);
				seen.push({ method: req.method ?? "", url: req.url ?? "", body });
				if (req.method === "PUT") {
					res.statusCode = 200;
					res.end();
					return;
				}
				sendJson(res, JSON.parse(body || "{}"));
			},
			async (url) => {
				expect(await json(["global-tag", "create", "--data", '{"name":"d"}'], url)).toEqual({
					name: "d",
				});
				expect(
					await json(
						["global-tag", "create-tag", "d", "--data", '{"name":"t","color":"#000000"}'],
						url,
					),
				).toEqual({ name: "t", color: "#000000" });
				expect(await json(["global-tag", "update", "d", "--data", '{"name":"e"}'], url)).toEqual({
					updated: "d",
					resource: "global-tag",
					kind: "category",
				});
				const stdinOut = await dssWithInput(
					["global-tag", "update-tag", "d", "t", "--stdin"],
					'{"color":"#ffffff"}',
					{ env: hermetic(url) },
				);
				expect(JSON.parse(stdinOut.stdout)).toEqual({
					updated: "t",
					category: "d",
					resource: "global-tag",
					kind: "tag",
				});
			},
		);
		expect(seen.map((s) => [s.method, s.url, s.body])).toEqual([
			["POST", BASE, '{"name":"d"}'],
			["POST", `${BASE}/d/tags`, '{"name":"t","color":"#000000"}'],
			["PUT", `${BASE}/d`, '{"name":"e"}'],
			["PUT", `${BASE}/d/tags/t`, '{"color":"#ffffff"}'],
		]);
	});

	it("delete forwards the validated query and --if-exists skips a missing target without deleting", async () => {
		const seen: string[] = [];
		await withCliServer(
			(req, res) => {
				seen.push(`${req.method ?? ""} ${req.url ?? ""}`);
				if (req.url?.includes("/missing")) {
					res.statusCode = 404;
					res.setHeader("Content-Type", "application/json");
					res.end(JSON.stringify({ message: "not found" }));
					return;
				}
				if (req.method === "GET") return sendJson(res, { name: "x" });
				res.statusCode = 200;
				res.end();
			},
			async (url) => {
				expect(
					await json(
						[
							"global-tag",
							"delete",
							"dept",
							"--deletion-mode",
							"REASSIGN",
							"--reassign-to",
							"other",
						],
						url,
					),
				).toEqual({ deleted: "dept", deletionMode: "REASSIGN", reassignTo: "other" });
				expect(await json(["global-tag", "delete-tag", "dept", "eng", "--if-exists"], url)).toEqual(
					{ deleted: "eng", category: "dept" },
				);
				expect(await json(["global-tag", "delete", "missing", "--if-exists"], url)).toMatchObject({
					skipped: "missing",
					reason: "missing",
					kind: "category",
				});
				expect(
					await json(["global-tag", "delete-tag", "dept", "missing", "--if-exists"], url),
				).toMatchObject({ skipped: "missing", reason: "missing", kind: "tag", category: "dept" });
			},
		);
		expect(seen).toEqual([
			`DELETE ${BASE}/dept?deletionMode=REASSIGN&reassignTo=other`,
			`GET ${BASE}/dept/tags/eng`,
			`DELETE ${BASE}/dept/tags/eng`,
			`GET ${BASE}/missing`,
			`GET ${BASE}/dept/tags/missing`,
		]);
	});

	it("a failed delete without --if-exists reports the DSS error", async () => {
		await withCliServer(
			(_req, res) => {
				res.statusCode = 404;
				res.setHeader("Content-Type", "application/json");
				res.end(JSON.stringify({ message: "Unknown category" }));
			},
			async (url) => {
				const report = await failure(["global-tag", "delete", "gone"], url);
				expect(report.code).toBeDefined();
				expect(JSON.stringify(report)).toContain("Unknown category");
			},
		);
	});
});
