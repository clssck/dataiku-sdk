import { describe, expect, it } from "bun:test";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { cliEnv, dss, dssFailure, readBody, sendJson, withCliServer } from "./_harness.js";

type Sent = { method: string; path: string; body?: unknown };

async function recorded(
	respond: (sent: Sent) => unknown,
	run: (env: NodeJS.ProcessEnv, sent: Sent[]) => Promise<void>,
): Promise<void> {
	const sent: Sent[] = [];
	await withCliServer(
		async (req, res) => {
			const text = await readBody(req);
			const entry: Sent = {
				method: req.method ?? "GET",
				path: req.url ?? "",
				...(text.length > 0 ? { body: JSON.parse(text) } : {}),
			};
			sent.push(entry);
			sendJson(res, respond(entry));
		},
		async (url) => run(cliEnv(url), sent),
	);
}

const RESOURCES = [
	{
		resource: "model-comparison",
		segment: "modelcomparisons",
		typeFlag: "--prediction-type",
		typeField: "predictionType",
	},
	{
		resource: "evaluation-comparison",
		segment: "evaluationcomparisons",
		typeFlag: "--model-task-type",
		typeField: "modelTaskType",
	},
] as const;

describe.each(RESOURCES)("$resource CLI", ({ resource, segment, typeFlag, typeField }) => {
	const base = `/public/api/projects/P%20K/${segment}/`;

	it("--plan and --dry-run preview create/update/delete without a write, with the exact body", async () => {
		const dir = mkdtempSync(join(tmpdir(), "cmp-cli-"));
		try {
			const file = join(dir, "def.json");
			writeFileSync(
				file,
				JSON.stringify({ displayName: "renamed", comparedModels: [{ refId: "S-P-SM-V1" }] }),
			);
			await recorded(
				(sent) => (sent.method === "GET" ? { id: "c1" } : {}),
				async (env, sent) => {
					const createArgs = [
						resource,
						"create",
						"--name",
						"Cmp",
						typeFlag,
						"BINARY_CLASSIFICATION",
						"--compared",
						"S-P-SM-V1,S-P-SM-V2",
						"--project-key",
						"P K",
					];
					const planned = JSON.parse((await dss([...createArgs, "--plan"], { env })).stdout);
					expect(planned).toMatchObject({
						plan: true,
						method: "POST",
						endpoint: base,
						payload: {
							projectKey: "P K",
							displayName: "Cmp",
							[typeField]: "BINARY_CLASSIFICATION",
							comparedModels: [{ refId: "S-P-SM-V1" }, { refId: "S-P-SM-V2" }],
						},
					});
					const dry = JSON.parse((await dss([...createArgs, "--dry-run"], { env })).stdout);
					expect(dry.payload).toEqual(planned.payload);
					expect(dry).toMatchObject({ plan: true, plannedAndDryRun: true, method: "POST" });

					const updateArgs = [
						resource,
						"update",
						"c/1",
						"--data-file",
						file,
						"--project-key",
						"P K",
					];
					const updatePlan = JSON.parse((await dss([...updateArgs, "--plan"], { env })).stdout);
					expect(updatePlan).toMatchObject({
						method: "PUT",
						endpoint: `${base}c%2F1`,
						id: "c/1",
						payload: {
							displayName: "renamed",
							comparedModels: [{ refId: "S-P-SM-V1" }],
							id: "c/1",
							projectKey: "P K",
						},
					});
					const updateDry = JSON.parse((await dss([...updateArgs, "--dry-run"], { env })).stdout);
					expect(updateDry.payload).toEqual(updatePlan.payload);

					const deletePlan = JSON.parse(
						(await dss([resource, "delete", "c/1", "--project-key", "P K", "--plan"], { env }))
							.stdout,
					);
					expect(deletePlan).toMatchObject({ method: "DELETE", endpoint: `${base}c%2F1` });
					expect(sent).toEqual([]);

					// --dry-run delete reads the current object, never deletes it.
					const deleteDry = JSON.parse(
						(await dss([resource, "delete", "c/1", "--project-key", "P K", "--dry-run"], { env }))
							.stdout,
					);
					expect(deleteDry).toMatchObject({ plannedAndDryRun: true, method: "DELETE" });
					expect(sent.map((s) => s.method)).toEqual(["GET"]);
				},
			);
		} finally {
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it("accepts only plain-text update receipts for the requested comparison", async () => {
		const message = "Updated model comparison P.c1";
		const replies = [message, `${message}2`, "<html>Sign in</html>"];
		const requests: string[] = [];
		await withCliServer(
			async (req, res) => {
				await readBody(req);
				requests.push(`${req.method} ${req.url}`);
				res.end(replies.shift());
			},
			async (url) => {
				const env = cliEnv(url);
				const update = [
					resource,
					"update",
					"c1",
					"--project-key",
					"P",
					"--data",
					'{"displayName":"new"}',
				];
				expect(JSON.parse((await dss(update, { env })).stdout)).toEqual({
					updated: "c1",
					resource,
					msg: message,
				});
				for (let i = 0; i < 2; i++) {
					const failure = await dssFailure(update, { env });
					expect(JSON.parse(failure.stdout).code).toBe("unexpected_response");
				}
				expect(requests).toEqual(Array(3).fill(`PUT /public/api/projects/P/${segment}/c1`));
			},
		);
	});

	it("executes create/get/update/delete against the item routes and reports ids", async () => {
		const dir = mkdtempSync(join(tmpdir(), "cmp-cli-"));
		try {
			const file = join(dir, "def.json");
			writeFileSync(file, JSON.stringify({ id: "new1", displayName: "renamed" }));
			await recorded(
				(sent) => {
					if (sent.method === "POST") return { id: "new1", msg: "Created" };
					if (sent.method === "PUT") return { msg: "Updated" };
					return { id: "new1", displayName: "Cmp" };
				},
				async (env, sent) => {
					const created = JSON.parse(
						(
							await dss(
								[
									resource,
									"create",
									"--name",
									"Cmp",
									typeFlag,
									"REGRESSION",
									"--project-key",
									"P K",
								],
								{ env },
							)
						).stdout,
					);
					expect(created).toMatchObject({ created: "new1", resource, id: "new1" });
					const got = JSON.parse(
						(await dss([resource, "get", "new1", "--project-key", "P K"], { env })).stdout,
					);
					expect(got).toMatchObject({ id: "new1" });
					const updated = JSON.parse(
						(
							await dss([resource, "update", "new1", "--data-file", file, "--project-key", "P K"], {
								env,
							})
						).stdout,
					);
					expect(updated).toMatchObject({ updated: "new1", resource, msg: "Updated" });
					const deleted = JSON.parse(
						(await dss([resource, "delete", "new1", "--project-key", "P K"], { env })).stdout,
					);
					expect(deleted).toEqual({ deleted: "new1", resource });
					expect(sent.map((s) => `${s.method} ${s.path}`)).toEqual([
						`POST ${base}`,
						`GET ${base}new1`,
						`PUT ${base}new1`,
						`DELETE ${base}new1`,
					]);
					expect(sent[0].body).toEqual({
						projectKey: "P K",
						displayName: "Cmp",
						[typeField]: "REGRESSION",
						...(resource === "evaluation-comparison" ? { predictionType: "REGRESSION" } : {}),
					});
					expect(sent[2].body).toEqual({
						id: "new1",
						displayName: "renamed",
						projectKey: "P K",
					});
				},
			);
		} finally {
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it("delete --if-exists skips a missing comparison without issuing DELETE", async () => {
		const sent: Sent[] = [];
		await withCliServer(
			(req, res) => {
				sent.push({ method: req.method ?? "", path: req.url ?? "" });
				sendJson(res, { message: "not found" }, 404);
			},
			async (url) => {
				const out = JSON.parse(
					(
						await dss([resource, "delete", "gone", "--if-exists", "--project-key", "P K"], {
							env: cliEnv(url),
						})
					).stdout,
				);
				expect(out).toMatchObject({ skipped: "gone", reason: "missing", resource });
				expect(sent.map((s) => s.method)).toEqual(["GET"]);
			},
		);
	});

	it("rejects invalid inputs without contacting DSS", async () => {
		await recorded(
			() => ({}),
			async (env, sent) => {
				const fail = async (args: string[]) => {
					const failure = await dssFailure([resource, ...args, "--project-key", "P K"], { env });
					expect(failure.code).not.toBe(0);
					return failure.stderr + failure.stdout;
				};
				expect(await fail(["create", "--name", "n"])).toMatch(new RegExp(typeFlag.slice(2)));
				expect(await fail(["create", typeFlag, "REGRESSION"])).toMatch(/--name/);
				expect(await fail(["create", "--name", "n", typeFlag, "A,B"])).toMatch(/exactly one type/);
				expect(
					await fail(["create", "--name", "n", typeFlag, "REGRESSION", "--compared", ""]),
				).toMatch(/compared/);
				expect(await fail(["update", "c1"])).toMatch(/--data/);
				expect(await fail(["update", "c1", "--data", '{"id":"c2"}'])).toMatch(/does not match/);
				expect(await fail(["update", "c1", "--data", '{"projectKey":"OTHER"}'])).toMatch(
					/does not match/,
				);
				expect(await fail(["update", "c1", "--data", "[1]"])).toMatch(/object/);
				expect(await fail(["update", "c1", "--data", '{"id":"c2"}', "--plan"])).toMatch(
					/does not match/,
				);
				expect(await fail(["get"])).toMatch(/get/);
				expect(await fail(["delete"])).toMatch(/delete/);
				expect(sent).toEqual([]);
			},
		);
	});
});

describe("evaluation-comparison list", () => {
	it("filters by repeated model task types and rejects an empty filter", async () => {
		await recorded(
			() => [],
			async (env, sent) => {
				await dss(["evaluation-comparison", "list", "--project-key", "P"], { env });
				await dss(
					["evaluation-comparison", "list", "--model-task-type", "LLM,AGENT", "--project-key", "P"],
					{ env },
				);
				expect(sent.map((s) => s.path)).toEqual([
					"/public/api/projects/P/evaluationcomparisons/",
					"/public/api/projects/P/evaluationcomparisons/?modelTaskTypes=LLM&modelTaskTypes=AGENT",
				]);
				const failure = await dssFailure(
					["evaluation-comparison", "list", "--model-task-type", "", "--project-key", "P"],
					{ env },
				);
				expect(failure.code).not.toBe(0);
				expect(sent).toHaveLength(2);
			},
		);
	});
});

describe("model-comparison list", () => {
	it("lists the project's model comparisons", async () => {
		await recorded(
			() => [{ id: "mc1", displayName: "A" }],
			async (env, sent) => {
				const out = JSON.parse(
					(await dss(["model-comparison", "list", "--project-key", "P"], { env })).stdout,
				);
				expect(out).toEqual([{ id: "mc1", displayName: "A" }]);
				expect(sent.map((s) => s.path)).toEqual(["/public/api/projects/P/modelcomparisons/"]);
			},
		);
	});
});
